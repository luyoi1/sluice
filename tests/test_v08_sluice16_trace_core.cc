/*
 * Comprehensive C++ test suite for SLUICE_1.6 TraceRing:
 * - Validation & disabled zero-overhead / zero-alloc (--require-measured)
 * - Enabled hot-path zero-alloc (--require-measured)
 * - Four-primitive wait/wake attribution (Engine, ByteGate, ResourceLane, OrderedCommitter)
 * - All 11 cancel_source 1-to-N causal chains (including OP_CANCEL_UNBLOCK)
 * - Overflow drop-newest accounting, monotonic event_seq, dynamic mask toggle
 * - wake_fn SLC_ERR_WOULD_DEADLOCK guard
 * - Concurrent drain_trace SLC_ERR_BUSY (or serialized cleanly) & MPSC stress
 * - POSIX fork() child returns SLC_ERR_FORK_POISONED without corrupting parent ring
 */

#include <sluice/sluice_c.h>

extern "C" uint64_t sluice_test_malloc_calls() noexcept;
extern "C" int sluice_test_alloc_interpose_active() noexcept;

#include <atomic>
#include <chrono>
#include <cstdint>
#include <cstdio>
#include <cstdlib>
#include <cstring>
#include <thread>
#include <vector>

#if !defined(_WIN32)
#include <sys/wait.h>
#include <unistd.h>
#endif

#define TR_CHECK(cond)                                                          \
    do {                                                                        \
        if (!(cond)) {                                                          \
            std::fprintf(stderr, "test_v08_sluice16_trace_core FAILED %s:%d: %s\n", \
                         __FILE__, __LINE__, #cond);                            \
            std::abort();                                                       \
        }                                                                       \
    } while (0)

namespace {

std::vector<slc_trace_event_t> drain_all(slc_engine_t eng,
                                         uint64_t* out_dropped = nullptr,
                                         uint32_t* out_last_flags = nullptr) {
    std::vector<slc_trace_event_t> all;
    slc_trace_event_t buf[128];
    uint64_t dropped = 0u;
    uint32_t flags = 0u;
    for (;;) {
        size_t n = 0u;
        slc_err_t rc = slc_engine_drain_trace(eng, buf, 128u, &n, &dropped, &flags);
        TR_CHECK(rc == SLC_OK);
        for (size_t i = 0; i < n; ++i) {
            if (!all.empty()) {
                TR_CHECK(buf[i].event_seq > all.back().event_seq);
            }
            all.push_back(buf[i]);
        }
        if ((flags & SLC_TRACE_DRAIN_FLAG_MORE) == 0u) {
            break;
        }
    }
    if (out_dropped != nullptr) {
        *out_dropped = dropped;
    }
    if (out_last_flags != nullptr) {
        *out_last_flags = flags;
    }
    return all;
}

slc_engine_t make_engine(uint32_t threads, uint32_t ring_cap, uint32_t init_mask) {
    slc_engine_options_t opts{};
    TR_CHECK(slc_engine_options_init(&opts, sizeof(opts)) == SLC_OK);
    opts.compute_threads = threads;
    opts.trace_ring_capacity = ring_cap;
    opts.trace_init_mask = init_mask;
    slc_engine_t eng = nullptr;
    TR_CHECK(slc_engine_create(&opts, &eng) == SLC_OK);
    return eng;
}

void noop_work(uint32_t, void*, void*) {}

void gate_cb(void* ctx, slc_err_t ec, slc_lease_token_t lease) {
    auto* pair = static_cast<std::pair<slc_err_t, slc_lease_token_t>*>(ctx);
    pair->first = ec;
    pair->second = lease;
}

void lane_done_cb(void* ctx, slc_err_t op_ec, slc_err_t leaf_rc) {
    auto* pair = static_cast<std::pair<slc_err_t, slc_err_t>*>(ctx);
    pair->first = op_ec;
    pair->second = leaf_rc;
}

slc_err_t lane_leaf_ok(uint32_t, void*, void*) { return SLC_OK; }

slc_err_t comm_sink_ok(uint64_t, void*, void*) { return SLC_OK; }

slc_err_t comm_sink_fail(uint64_t, void*, void*) { return SLC_ERR_INTERNAL; }

void test_validation_and_disabled() {
    slc_engine_options_t opts{};
    TR_CHECK(slc_engine_options_init(&opts, sizeof(opts)) == SLC_OK);
    opts.compute_threads = 1u;

    /* Invalid configs */
    slc_engine_t eng = nullptr;
    opts.trace_ring_capacity = 0u;
    opts.trace_init_mask = SLC_TRACE_MASK_ENGINE;
    TR_CHECK(slc_engine_create(&opts, &eng) == SLC_ERR_INVALID_ARG);

    opts.trace_ring_capacity = 32u; /* < min 64 */
    opts.trace_init_mask = 0u;
    TR_CHECK(slc_engine_create(&opts, &eng) == SLC_ERR_INVALID_ARG);

    opts.trace_ring_capacity = 100u; /* non-power-of-two */
    TR_CHECK(slc_engine_create(&opts, &eng) == SLC_ERR_INVALID_ARG);

    opts.trace_ring_capacity = (1u << 21); /* > max 1<<20 */
    TR_CHECK(slc_engine_create(&opts, &eng) == SLC_ERR_INVALID_ARG);

    opts.trace_ring_capacity = 64u;
    opts.trace_init_mask = (1u << 30); /* unknown bit */
    TR_CHECK(slc_engine_create(&opts, &eng) == SLC_ERR_INVALID_ARG);

    /* Disabled engine (ring_cap == 0) */
    eng = make_engine(2u, 0u, 0u);
    uint32_t mask = 99u;
    TR_CHECK(slc_engine_get_trace_mask(eng, &mask) == SLC_OK && mask == 0u);
    TR_CHECK(slc_engine_set_trace_mask(eng, SLC_TRACE_MASK_NONE) == SLC_OK);
    TR_CHECK(slc_engine_set_trace_mask(eng, SLC_TRACE_MASK_ALL) == SLC_ERR_INVALID_ARG);
    TR_CHECK(slc_engine_set_trace_mask(nullptr, 0u) == SLC_ERR_INVALID_ARG);
    TR_CHECK(slc_engine_get_trace_mask(nullptr, &mask) == SLC_ERR_INVALID_ARG);
    TR_CHECK(slc_engine_get_trace_mask(eng, nullptr) == SLC_ERR_INVALID_ARG);

    size_t cnt = 123u;
    uint64_t dropped = 456u;
    uint32_t flags = 789u;
    TR_CHECK(slc_engine_drain_trace(eng, nullptr, 0u, &cnt, &dropped, &flags) == SLC_OK);
    TR_CHECK(cnt == 0u && dropped == 0u && flags == 0u);
    TR_CHECK(slc_engine_drain_trace(eng, nullptr, 1u, &cnt, &dropped, &flags) == SLC_ERR_INVALID_ARG);
    TR_CHECK(slc_engine_drain_trace(eng, nullptr, 0u, nullptr, &dropped, &flags) == SLC_ERR_INVALID_ARG);
    TR_CHECK(slc_engine_destroy(eng, 5000u) == SLC_OK);
}

void test_four_primitives_and_cancel_sources() {
    slc_engine_t eng = make_engine(2u, 4096u, SLC_TRACE_MASK_ALL);

    /* 1. Engine task + skipped cancelled task */
    slc_group_t grp_skip = nullptr;
    TR_CHECK(slc_group_create(eng, SLC_LANE_FAST, 0u, &grp_skip) == SLC_OK);
    TR_CHECK(slc_group_request_cancel(grp_skip, 0u, SLC_ERR_CANCELLED) == SLC_OK);
    TR_CHECK(slc_group_destroy(grp_skip) == SLC_OK);

    slc_group_t grp1 = nullptr;
    TR_CHECK(slc_group_create(eng, SLC_LANE_FAST, 0u, &grp1) == SLC_OK);
    TR_CHECK(slc_group_submit(grp1, 0u, SLC_PRIO_P1_COMPUTE, nullptr, 0u,
                              &noop_work, nullptr, nullptr) == SLC_OK);
    TR_CHECK(slc_group_seal(grp1) == SLC_OK);
    TR_CHECK(slc_group_wait_sync(grp1, nullptr, nullptr) == SLC_OK);
    TR_CHECK(slc_group_destroy(grp1) == SLC_OK);

    /* 2. ByteGate: FAST_GRANT, GATE_BUDGET, OP_CANCEL_API -> OP_CANCEL_UNBLOCK */
    slc_gate_t gate = nullptr;
    TR_CHECK(slc_gate_create(eng, 100, 0, false, &gate) == SLC_OK);
    slc_lease_token_t hold = 0u;
    TR_CHECK(slc_gate_acquire_sync(gate, nullptr, 0u, SLC_LANE_FAST, 100, &hold) == SLC_OK);

    std::pair<slc_err_t, slc_lease_token_t> cb_a{SLC_OK, 0u}, cb_b{SLC_OK, 0u};
    slc_op_storage_t st_a{}, st_b{};
    slc_op_t op_a = nullptr, op_b = nullptr;
    slc_lease_token_t la = 0u, lb = 0u;
    slc_op_attrs_t attrs{};
    TR_CHECK(slc_op_attrs_init(&attrs, sizeof(attrs)) == SLC_OK);
    attrs.trace_id = 0xAA01u;
    /* Queue A (100B, blocks on hold) and B (0B? No, 50B behind A in FIFO!) */
    TR_CHECK(slc_gate_acquire_async_ex(gate, nullptr, 1u, SLC_LANE_FAST, 100, &attrs,
                                       &st_a, &gate_cb, &cb_a, &la, &op_a) == SLC_PENDING);
    attrs.trace_id = 0xBB02u;
    TR_CHECK(slc_gate_acquire_async_ex(gate, nullptr, 2u, SLC_LANE_FAST, 0, &attrs,
                                       &st_b, &gate_cb, &cb_b, &lb, &op_b) == SLC_PENDING);
    /* Cancel A -> unlocks B via OP_CANCEL_UNBLOCK with SAME cause_id! */
    TR_CHECK(slc_op_cancel(op_a));
    TR_CHECK(cb_a.first == SLC_ERR_CANCELLED);
    TR_CHECK(cb_b.first == SLC_OK && cb_b.second != 0u);
    TR_CHECK(slc_gate_release(gate, cb_b.second) == SLC_OK);

    /* Shrink budget eviction (GATE_BUDGET_SHRINK) */
    std::pair<slc_err_t, slc_lease_token_t> cb_evict{SLC_OK, 0u};
    slc_op_storage_t st_ev{};
    slc_op_t op_ev = nullptr;
    attrs.trace_id = 0xEE03u;
    TR_CHECK(slc_gate_acquire_async_ex(gate, nullptr, 3u, SLC_LANE_FAST, 80, &attrs,
                                       &st_ev, &gate_cb, &cb_evict, &la, &op_ev) == SLC_PENDING);
    TR_CHECK(slc_gate_set_budget(gate, 50, 0) == SLC_OK);
    TR_CHECK(cb_evict.first == SLC_ERR_OVER_BUDGET);

    /* Lazy deadline expiry (OP_DEADLINE_LAZY) */
    TR_CHECK(slc_gate_set_budget(gate, 100, 0) == SLC_OK);
    std::pair<slc_err_t, slc_lease_token_t> cb_lazy{SLC_OK, 0u};
    slc_op_storage_t st_lazy{};
    slc_op_t op_lazy = nullptr;
    attrs.trace_id = 0xD104u;
    attrs.queue_deadline_ms = 20u;
    TR_CHECK(slc_gate_acquire_async_ex(gate, nullptr, 4u, SLC_LANE_FAST, 50, &attrs,
                                       &st_lazy, &gate_cb, &cb_lazy, &la, &op_lazy) == SLC_PENDING);
    std::this_thread::sleep_for(std::chrono::milliseconds(40));
    TR_CHECK(slc_gate_release(gate, hold) == SLC_OK);
    TR_CHECK(cb_lazy.first == SLC_ERR_DEADLINE_EXCEEDED);
    TR_CHECK(slc_gate_destroy(gate) == SLC_OK);

    /* Active deadline expiry (OP_DEADLINE_ACTIVE) */
    slc_gate_options_t gopts{};
    TR_CHECK(slc_gate_options_init(&gopts, sizeof(gopts)) == SLC_OK);
    gopts.total_bytes = 100;
    gopts.deadline_mode = SLC_DEADLINE_MODE_ACTIVE;
    slc_gate_t agate = nullptr;
    TR_CHECK(slc_gate_create_ex(eng, &gopts, &agate) == SLC_OK);
    TR_CHECK(slc_gate_acquire_sync(agate, nullptr, 0u, SLC_LANE_FAST, 100, &hold) == SLC_OK);
    std::atomic<int> active_done{0};
    auto active_cb = [](void* ctx, slc_err_t ec, slc_lease_token_t) {
        TR_CHECK(ec == SLC_ERR_DEADLINE_EXCEEDED);
        static_cast<std::atomic<int>*>(ctx)->store(1, std::memory_order_release);
    };
    slc_op_storage_t st_act{};
    slc_op_t op_act = nullptr;
    attrs.trace_id = 0xD205u;
    attrs.queue_deadline_ms = 25u;
    TR_CHECK(slc_gate_acquire_async_ex(agate, nullptr, 5u, SLC_LANE_FAST, 50, &attrs,
                                       &st_act, +active_cb, &active_done, &la, &op_act) == SLC_PENDING);
    const auto dl = std::chrono::steady_clock::now() + std::chrono::seconds(2);
    while (active_done.load(std::memory_order_acquire) == 0 && std::chrono::steady_clock::now() < dl) {
        std::this_thread::sleep_for(std::chrono::milliseconds(5));
    }
    TR_CHECK(active_done.load(std::memory_order_acquire) == 1);
    TR_CHECK(slc_gate_release(agate, hold) == SLC_OK);
    TR_CHECK(slc_gate_destroy(agate) == SLC_OK);

    /* 3. ResourceLane (Token + Legacy): FAST_GRANT(TOKEN_MODE), LANE_PERMIT, STARTED/FINISHED */
    slc_lane_options_t lopts{};
    TR_CHECK(slc_lane_options_init(&lopts, sizeof(lopts)) == SLC_OK);
    lopts.capacity_k = 1u;
    lopts.flags = SLC_LANE_FLAG_PERMIT_TOKEN;
    slc_lane_t tlane = nullptr;
    TR_CHECK(slc_lane_create_ex(eng, &lopts, &tlane) == SLC_OK);
    slc_lane_permit_t perm{};
    TR_CHECK(slc_lane_try_acquire_permit(tlane, nullptr, 0u, SLC_LANE_FAST, &perm) == SLC_OK);
    TR_CHECK(slc_lane_release_permit(tlane, perm.token) == SLC_OK);
    TR_CHECK(slc_lane_destroy(tlane) == SLC_OK);

    slc_lane_t lane = nullptr;
    TR_CHECK(slc_lane_create(eng, 1u, 0u, nullptr, &lane) == SLC_OK);
    slc_err_t leaf_rc = SLC_OK;
    TR_CHECK(slc_lane_run_sync(lane, nullptr, 0u, SLC_LANE_FAST, &lane_leaf_ok, nullptr, &leaf_rc) == SLC_OK);

    /* GROUP_CANCEL_API, GROUP_REPORT_ERROR, GROUP_SOFT_DEADLINE, GROUP_POLL_CALLBACK, GROUP_DESTROY_CLEANUP */
    slc_gate_t cgate = nullptr;
    TR_CHECK(slc_gate_create(eng, 10, 0, false, &cgate) == SLC_OK);
    TR_CHECK(slc_gate_acquire_sync(cgate, nullptr, 0u, SLC_LANE_FAST, 10, &hold) == SLC_OK);
    attrs.queue_deadline_ms = 0u;
    attrs.trace_id = 0xC100u;

    auto test_grp_cancel_src = [&](auto trigger_fn, uint8_t expected_src) {
        (void)expected_src;
        slc_group_t g = nullptr;
        TR_CHECK(slc_group_create(eng, SLC_LANE_FAST, 0u, &g) == SLC_OK);
        std::pair<slc_err_t, slc_lease_token_t> cb{SLC_OK, 0u};
        slc_op_storage_t st{};
        slc_op_t op = nullptr;
        TR_CHECK(slc_gate_acquire_async_ex(cgate, g, 1u, SLC_LANE_FAST, 10, &attrs,
                                           &st, &gate_cb, &cb, &la, &op) == SLC_PENDING);
        trigger_fn(g);
        TR_CHECK(slc_group_destroy(g) == SLC_OK);
    };

    test_grp_cancel_src([](slc_group_t g) {
        TR_CHECK(slc_group_request_cancel(g, 0u, SLC_ERR_CANCELLED) == SLC_OK);
    }, SLC_CANCEL_SRC_GROUP_CANCEL_API);

    test_grp_cancel_src([](slc_group_t g) {
        TR_CHECK(slc_group_report_error(g, 0u, SLC_ERR_INTERNAL) == SLC_OK);
    }, SLC_CANCEL_SRC_GROUP_REPORT_ERROR);

    test_grp_cancel_src([](slc_group_t g) {
        std::atomic<bool> release_task{false};
        auto waiter_work = [](uint32_t, void*, void* ctx) {
            auto* flag = static_cast<std::atomic<bool>*>(ctx);
            while (!flag->load(std::memory_order_acquire)) {
                std::this_thread::sleep_for(std::chrono::milliseconds(1));
            }
        };
        TR_CHECK(slc_group_submit(g, 0u, SLC_PRIO_P1_COMPUTE, nullptr, 0u,
                                  +waiter_work, &release_task, nullptr) == SLC_OK);
        auto poll_abort = [](void* ctx) -> slc_err_t {
            static_cast<std::atomic<bool>*>(ctx)->store(true, std::memory_order_release);
            return SLC_ERR_CANCELLED;
        };
        TR_CHECK(slc_group_wait_sync(g, +poll_abort, &release_task) == SLC_OK);
    }, SLC_CANCEL_SRC_GROUP_POLL_CALLBACK);

    /* GROUP_SOFT_DEADLINE */
    {
        slc_group_t g = nullptr;
        TR_CHECK(slc_group_create(eng, SLC_LANE_FAST, 25u, &g) == SLC_OK);
        std::atomic<int> gd{0};
        auto gcb = [](void* ctx, slc_err_t ec, slc_lease_token_t) {
            TR_CHECK(ec == SLC_ERR_TIMEOUT);
            static_cast<std::atomic<int>*>(ctx)->store(1, std::memory_order_release);
        };
        slc_op_storage_t st{};
        slc_op_t op = nullptr;
        TR_CHECK(slc_gate_acquire_async_ex(cgate, g, 1u, SLC_LANE_FAST, 10, &attrs,
                                           &st, +gcb, &gd, &la, &op) == SLC_PENDING);
        const auto dl2 = std::chrono::steady_clock::now() + std::chrono::seconds(2);
        while (gd.load(std::memory_order_acquire) == 0 && std::chrono::steady_clock::now() < dl2) {
            std::this_thread::sleep_for(std::chrono::milliseconds(5));
        }
        TR_CHECK(gd.load(std::memory_order_acquire) == 1);
        TR_CHECK(slc_group_destroy(g) == SLC_OK);
    }

    /* GROUP_DESTROY_CLEANUP */
    {
        slc_group_t g = nullptr;
        TR_CHECK(slc_group_create(eng, SLC_LANE_FAST, 0u, &g) == SLC_OK);
        std::pair<slc_err_t, slc_lease_token_t> cb{SLC_OK, 0u};
        slc_op_storage_t st{};
        slc_op_t op = nullptr;
        TR_CHECK(slc_gate_acquire_async_ex(cgate, g, 1u, SLC_LANE_FAST, 10, &attrs,
                                           &st, &gate_cb, &cb, &la, &op) == SLC_PENDING);
        TR_CHECK(slc_group_destroy(g) == SLC_OK);
        TR_CHECK(cb.first == SLC_ERR_CANCELLED);
    }

    /* OrderedCommitter: REORDER_GAP, WINDOW, COMMITTER_SINK_ERROR */
    {
        slc_committer_options_t copts{};
        TR_CHECK(slc_committer_options_init(&copts, sizeof(copts)) == SLC_OK);
        copts.total_items = 4u;
        copts.max_reorder_window = 2u;
        copts.drain_mode = SLC_COMMITTER_DRAIN_MANUAL_PULL;
        copts.sink_fn = &comm_sink_ok;
        slc_committer_t comm = nullptr;
        TR_CHECK(slc_committer_create_ex(eng, &copts, &comm) == SLC_OK);
        /* Out-of-order submit -> COMMITTER_REORDER_GAP */
        TR_CHECK(slc_committer_try_submit(comm, 1u, nullptr) == SLC_OK);
        /* Background submit ord 2 waits on COMMITTER_WINDOW until ord 0,1 drain */
        std::atomic<bool> waiter_done{false};
        std::thread submitter([&]() {
            TR_CHECK(slc_committer_submit(comm, 2u, nullptr) == SLC_OK);
            waiter_done.store(true, std::memory_order_release);
        });
        std::this_thread::sleep_for(std::chrono::milliseconds(15));
        TR_CHECK(slc_committer_try_submit(comm, 0u, nullptr) == SLC_OK);
        uint32_t dr = 0u;
        TR_CHECK(slc_committer_drain_ready(comm, 4u, &dr) == SLC_OK);
        submitter.join();
        TR_CHECK(waiter_done.load(std::memory_order_acquire));
        TR_CHECK(slc_committer_try_submit(comm, 3u, nullptr) == SLC_OK);
        TR_CHECK(slc_committer_drain_ready(comm, 4u, &dr) == SLC_OK);
        TR_CHECK(slc_committer_destroy(comm) == SLC_OK);
    }
    {
        slc_committer_options_t copts{};
        TR_CHECK(slc_committer_options_init(&copts, sizeof(copts)) == SLC_OK);
        copts.total_items = 2u;
        copts.max_reorder_window = 2u;
        copts.drain_mode = SLC_COMMITTER_DRAIN_MANUAL_PULL;
        copts.sink_fn = &comm_sink_fail;
        slc_committer_t comm = nullptr;
        TR_CHECK(slc_committer_create_ex(eng, &copts, &comm) == SLC_OK);
        TR_CHECK(slc_committer_try_submit(comm, 1u, nullptr) == SLC_OK);
        TR_CHECK(slc_committer_try_submit(comm, 0u, nullptr) == SLC_OK);
        uint32_t dr = 0u;
        TR_CHECK(slc_committer_drain_ready(comm, 2u, &dr) == SLC_ERR_INTERNAL);
        TR_CHECK(slc_committer_destroy(comm) == SLC_OK);
    }

    /* ENGINE_CLOSING on queued op */
    std::pair<slc_err_t, slc_lease_token_t> cb_close{SLC_OK, 0u};
    slc_op_storage_t st_close{};
    slc_op_t op_close = nullptr;
    TR_CHECK(slc_gate_acquire_async_ex(cgate, nullptr, 9u, SLC_LANE_FAST, 10, &attrs,
                                       &st_close, &gate_cb, &cb_close, &la, &op_close) == SLC_PENDING);
    TR_CHECK(slc_engine_request_close(eng) == SLC_OK);
    TR_CHECK(cb_close.first == SLC_ERR_ENGINE_CLOSING);

    TR_CHECK(slc_gate_release(cgate, hold) == SLC_OK);
    TR_CHECK(slc_gate_destroy(cgate) == SLC_OK);
    TR_CHECK(slc_lane_destroy(lane) == SLC_OK);

    uint64_t dropped = 0u;
    const auto evs = drain_all(eng, &dropped);
    TR_CHECK(dropped == 0u);

    bool saw_op_unblock = false;
    bool saw_reorder_gap = false;
    bool saw_comm_window = false;
    bool saw_token_fast = false;
    bool saw_lane_start = false;
    bool saw_lane_finish = false;
    bool saw_cancel_src[12]{};
    uint64_t op_cancel_cause = 0u;

    for (const auto& e : evs) {
        if (e.kind == SLC_TRACE_EV_CANCEL_TRIGGER && e.cancel_source <= 11u) {
            saw_cancel_src[e.cancel_source] = true;
            if (e.cancel_source == SLC_CANCEL_SRC_OP_CANCEL_API && op_cancel_cause == 0u) {
                op_cancel_cause = e.cause_id;
            }
        }
        if (e.kind == SLC_TRACE_EV_WOKEN && e.wake_reason == SLC_WAKE_REASON_OP_CANCEL_UNBLOCK &&
            e.trace_id == 0xBB02u && e.cause_id == op_cancel_cause && op_cancel_cause != 0u) {
            saw_op_unblock = true;
        }
        if (e.kind == SLC_TRACE_EV_WAITING && e.wait_reason == SLC_WAIT_REASON_COMMITTER_REORDER_GAP) {
            saw_reorder_gap = true;
        }
        if (e.kind == SLC_TRACE_EV_WAITING && e.wait_reason == SLC_WAIT_REASON_COMMITTER_WINDOW) {
            saw_comm_window = true;
        }
        if (e.kind == SLC_TRACE_EV_FAST_GRANT && (e.flags & SLC_TRACE_FLAG_TOKEN_MODE) != 0u) {
            saw_token_fast = true;
        }
        if (e.primitive == SLC_TRACE_PRIM_LANE && e.kind == SLC_TRACE_EV_STARTED) {
            saw_lane_start = true;
        }
        if (e.primitive == SLC_TRACE_PRIM_LANE && e.kind == SLC_TRACE_EV_FINISHED) {
            saw_lane_finish = true;
        }
    }

    TR_CHECK(saw_op_unblock);
    TR_CHECK(saw_reorder_gap);
    TR_CHECK(saw_comm_window);
    TR_CHECK(saw_token_fast);
    TR_CHECK(saw_lane_start);
    TR_CHECK(saw_lane_finish);
    for (int s = 1; s <= 11; ++s) {
        if (!saw_cancel_src[s]) {
            std::fprintf(stderr, "Missing CANCEL_TRIGGER for cancel_source=%d\n", s);
            std::abort();
        }
    }

    TR_CHECK(slc_engine_destroy(eng, 5000u) == SLC_OK);
    (void)&lane_done_cb;
}

void test_overflow_and_dynamic_toggle() {
    slc_engine_t eng = make_engine(1u, 64u, SLC_TRACE_MASK_FAST_PATH);
    slc_gate_t gate = nullptr;
    TR_CHECK(slc_gate_create(eng, 1000, 0, false, &gate) == SLC_OK);

    /* Emit 120 FAST_GRANT events into a 64-slot ring -> 56 dropped */
    for (int i = 0; i < 120; ++i) {
        slc_lease_token_t l = 0u;
        TR_CHECK(slc_gate_try_acquire(gate, nullptr, static_cast<uint32_t>(i),
                                      SLC_LANE_FAST, 1, &l) == SLC_OK);
        TR_CHECK(slc_gate_release(gate, l) == SLC_OK);
    }

    uint64_t dropped = 0u;
    const auto evs = drain_all(eng, &dropped);
    TR_CHECK(evs.size() == 64u);
    TR_CHECK(dropped == 56u);

    /* Dynamic toggle OFF -> 0 new events */
    TR_CHECK(slc_engine_set_trace_mask(eng, SLC_TRACE_MASK_NONE) == SLC_OK);
    for (int i = 0; i < 16; ++i) {
        slc_lease_token_t l = 0u;
        TR_CHECK(slc_gate_try_acquire(gate, nullptr, 0u, SLC_LANE_FAST, 1, &l) == SLC_OK);
        TR_CHECK(slc_gate_release(gate, l) == SLC_OK);
    }
    const auto evs2 = drain_all(eng, &dropped);
    TR_CHECK(evs2.empty());
    TR_CHECK(dropped == 56u);

    TR_CHECK(slc_gate_destroy(gate) == SLC_OK);
    TR_CHECK(slc_engine_destroy(eng, 5000u) == SLC_OK);
}

void test_wake_fn_guard() {
    slc_engine_t eng = make_engine(1u, 64u, SLC_TRACE_MASK_WAIT_DIAG);
    struct WakeCtx {
        slc_engine_t eng;
        std::atomic<int> checked{0};
    } wctx{eng};

    auto wake_fn = [](void* raw) {
        auto* c = static_cast<WakeCtx*>(raw);
        uint32_t m = 0u;
        size_t n = 0u;
        TR_CHECK(slc_engine_set_trace_mask(c->eng, 0u) == SLC_ERR_WOULD_DEADLOCK);
        TR_CHECK(slc_engine_get_trace_mask(c->eng, &m) == SLC_ERR_WOULD_DEADLOCK);
        TR_CHECK(slc_engine_drain_trace(c->eng, nullptr, 0u, &n, nullptr, nullptr) ==
                 SLC_ERR_WOULD_DEADLOCK);
        c->checked.store(1, std::memory_order_release);
    };

    slc_cq_options_t copts{};
    TR_CHECK(slc_cq_options_init(&copts, sizeof(copts)) == SLC_OK);
    copts.wake_fn = +wake_fn;
    copts.wake_ctx = &wctx;
    slc_cq_t cq = nullptr;
    TR_CHECK(slc_cq_create(&copts, &cq) == SLC_OK);

    slc_cq_node_t node{};
    TR_CHECK(slc_cq_node_init(&node, sizeof(node)) == SLC_OK);
    TR_CHECK(slc_cq_post(cq, &node, nullptr, 1u, SLC_OK) == SLC_OK);
    TR_CHECK(wctx.checked.load(std::memory_order_acquire) == 1);

    slc_cq_event_t cev{};
    uint32_t cflags = 0u;
    TR_CHECK(slc_cq_drain(cq, &cev, 1u, &cflags) == 1u);
    TR_CHECK(slc_cq_destroy(cq) == SLC_OK);
    TR_CHECK(slc_engine_destroy(eng, 5000u) == SLC_OK);
}

void test_zero_alloc(bool require_measured) {
    const bool active = sluice_test_alloc_interpose_active() != 0;
    if (require_measured) {
        TR_CHECK(active);
    }

    for (uint32_t cap : {0u, 1024u}) {
        const uint32_t mask = (cap == 0u) ? 0u : SLC_TRACE_MASK_ALL;
        slc_engine_t eng = make_engine(2u, cap, mask);
        slc_gate_t gate = nullptr;
        TR_CHECK(slc_gate_create(eng, 1024, 0, false, &gate) == SLC_OK);
        slc_task_node_t tnode{};
        TR_CHECK(slc_task_node_init(&tnode, sizeof(tnode)) == SLC_OK);

        /* Warm up both Engine workers (cold Darwin TLV init) and main-thread TLS before measuring */
        {
            (void)slc_thread_context_flags();
            std::atomic<int> ready{0};
            std::atomic<bool> go{false};
            struct BarrierCtx { std::atomic<int>* r; std::atomic<bool>* g; } bctx{&ready, &go};
            auto barrier_fn = [](uint32_t, void*, void* raw) {
                auto* b = static_cast<BarrierCtx*>(raw);
                b->r->fetch_add(1, std::memory_order_release);
                while (!b->g->load(std::memory_order_acquire)) {
                    std::this_thread::yield();
                }
            };
            slc_group_t wg = nullptr;
            TR_CHECK(slc_group_create(eng, SLC_LANE_FAST, 0u, &wg) == SLC_OK);
            TR_CHECK(slc_group_submit(wg, 0u, SLC_PRIO_P1_COMPUTE, nullptr, 0u,
                                      +barrier_fn, &bctx, nullptr) == SLC_OK);
            TR_CHECK(slc_group_submit(wg, 1u, SLC_PRIO_P1_COMPUTE, nullptr, 0u,
                                      +barrier_fn, &bctx, nullptr) == SLC_OK);
            while (ready.load(std::memory_order_acquire) < 2) {
                std::this_thread::yield();
            }
            go.store(true, std::memory_order_release);
            TR_CHECK(slc_group_seal(wg) == SLC_OK);
            TR_CHECK(slc_group_wait_sync(wg, nullptr, nullptr) == SLC_OK);
            TR_CHECK(slc_group_destroy(wg) == SLC_OK);
            if (cap > 0u) {
                (void)drain_all(eng);
            }
        }

        const uint64_t m0 = sluice_test_malloc_calls();
        for (int i = 0; i < 64; ++i) {
            slc_lease_token_t l = 0u;
            TR_CHECK(slc_gate_try_acquire(gate, nullptr, static_cast<uint32_t>(i),
                                          SLC_LANE_FAST, 16, &l) == SLC_OK);
            TR_CHECK(slc_gate_release(gate, l) == SLC_OK);
        }
        const uint64_t m_gate = sluice_test_malloc_calls();
        TR_CHECK(slc_engine_post_node(eng, &tnode, SLC_PRIO_P1_COMPUTE, SLC_LANE_FAST,
                                      &noop_work, nullptr, nullptr) == SLC_OK);
        const uint64_t m_post = sluice_test_malloc_calls();
        if (cap > 0u) {
            slc_trace_event_t buf[64];
            size_t n = 0u;
            TR_CHECK(slc_engine_drain_trace(eng, buf, 64u, &n, nullptr, nullptr) == SLC_OK);
        }
        const uint64_t m1 = sluice_test_malloc_calls();
        if (active && m1 != m0) {
            std::fprintf(stderr, "ALLOC LEAK cap=%u m0=%llu m_gate=%llu m_post=%llu m1=%llu\n",
                         cap, (unsigned long long)m0, (unsigned long long)m_gate,
                         (unsigned long long)m_post, (unsigned long long)m1);
            TR_CHECK(m1 == m0);
        }

        TR_CHECK(slc_gate_destroy(gate) == SLC_OK);
        TR_CHECK(slc_engine_destroy(eng, 5000u) == SLC_OK);
    }
}

void test_mpsc_concurrent_stress() {
    slc_engine_t eng = make_engine(4u, 4096u, SLC_TRACE_MASK_ALL);
    slc_gate_t gate = nullptr;
    TR_CHECK(slc_gate_create(eng, 100000, 0, false, &gate) == SLC_OK);

    std::atomic<bool> stop{false};
    std::atomic<size_t> emitted_ok{0u};
    std::vector<std::thread> producers;
    for (int t = 0; t < 4; ++t) {
        producers.emplace_back([&, t]() {
            size_t local_ok = 0u;
            for (int i = 0; i < 1000; ++i) {
                slc_lease_token_t l = 0u;
                if (slc_gate_try_acquire(gate, nullptr, static_cast<uint32_t>(t * 1000 + i),
                                         SLC_LANE_FAST, 1, &l) == SLC_OK) {
                    ++local_ok;
                    (void)slc_gate_release(gate, l);
                }
            }
            emitted_ok.fetch_add(local_ok, std::memory_order_relaxed);
        });
    }

    std::atomic<uint64_t> last_seq{0u};
    std::atomic<size_t> total_drained{0u};
    std::thread drainer([&]() {
        slc_trace_event_t buf[64];
        while (!stop.load(std::memory_order_acquire)) {
            size_t n = 0u;
            uint64_t dropped = 0u;
            uint32_t flags = 0u;
            slc_err_t rc = slc_engine_drain_trace(eng, buf, 64u, &n, &dropped, &flags);
            TR_CHECK(rc == SLC_OK || rc == SLC_ERR_BUSY);
            if (rc == SLC_ERR_BUSY) {
                std::this_thread::yield();
                continue;
            }
            for (size_t i = 0; i < n; ++i) {
                const uint64_t prev = last_seq.load(std::memory_order_relaxed);
                TR_CHECK(buf[i].event_seq > prev);
                last_seq.store(buf[i].event_seq, std::memory_order_relaxed);
            }
            total_drained.fetch_add(n, std::memory_order_relaxed);
            if (n == 0u) {
                std::this_thread::yield();
            }
        }
    });

    for (auto& th : producers) {
        th.join();
    }
    stop.store(true, std::memory_order_release);
    drainer.join();

    uint64_t dropped = 0u;
    const auto tail = drain_all(eng, &dropped);
    if (!tail.empty()) {
        TR_CHECK(tail.front().event_seq > last_seq.load(std::memory_order_relaxed));
    }
    const size_t total = total_drained.load() + tail.size();
    TR_CHECK(emitted_ok.load() > 0u);
    TR_CHECK(total + static_cast<size_t>(dropped) == emitted_ok.load());

    TR_CHECK(slc_gate_destroy(gate) == SLC_OK);
    TR_CHECK(slc_engine_destroy(eng, 5000u) == SLC_OK);
}

#if !defined(_WIN32)
void test_fork_poisoned() {
    slc_engine_t eng = make_engine(1u, 64u, SLC_TRACE_MASK_ALL);
    const pid_t pid = fork();
    TR_CHECK(pid >= 0);
    if (pid == 0) {
        uint32_t m = 0u;
        size_t n = 0u;
        if (slc_engine_set_trace_mask(eng, 0u) != SLC_ERR_FORK_POISONED) _exit(2);
        if (slc_engine_get_trace_mask(eng, &m) != SLC_ERR_FORK_POISONED) _exit(3);
        if (slc_engine_drain_trace(eng, nullptr, 0u, &n, nullptr, nullptr) !=
            SLC_ERR_FORK_POISONED) _exit(4);
        _exit(0);
    }
    int status = 0;
    TR_CHECK(waitpid(pid, &status, 0) == pid);
    TR_CHECK(WIFEXITED(status) && WEXITSTATUS(status) == 0);
    uint32_t m = 0u;
    TR_CHECK(slc_engine_get_trace_mask(eng, &m) == SLC_OK && m == SLC_TRACE_MASK_ALL);
    TR_CHECK(slc_engine_destroy(eng, 5000u) == SLC_OK);
}
#endif

} // namespace

int main(int argc, char** argv) {
    bool require_measured = false;
    for (int i = 1; i < argc; ++i) {
        if (std::strcmp(argv[i], "--require-measured") == 0) {
            require_measured = true;
        }
    }

    test_validation_and_disabled();
    test_four_primitives_and_cancel_sources();
    test_overflow_and_dynamic_toggle();
    test_wake_fn_guard();
    test_zero_alloc(require_measured);
    test_mpsc_concurrent_stress();
#if !defined(_WIN32)
    test_fork_poisoned();
#endif

    std::printf("test_v08_sluice16_trace_core passed (alloc_interpose=%d, zero_alloc=%s)\n",
                sluice_test_alloc_interpose_active(),
                sluice_test_alloc_interpose_active() ? "MEASURED" : "SKIP");
    return 0;
}
