#include <sluice/sluice_c.h>

#include <atomic>
#include <chrono>
#include <cstdint>
#include <cstdio>
#include <cstdlib>
#include <cstring>
#include <thread>
#include <unordered_map>
#include <vector>

#define T_CHECK(expr)                                                                         \
    do {                                                                                      \
        if (!(expr)) {                                                                        \
            std::fprintf(stderr, "test_v08_core_vuln_fixes FAILED at line %d: %s\n",          \
                         __LINE__, #expr);                                                    \
            std::abort();                                                                     \
        }                                                                                     \
    } while (0)

namespace {

void check_engine_and_op_attrs_padding_zero() {
    /* Verify slc_engine_options_init zeroes every byte including implicit struct padding. */
    {
        slc_engine_options_t actual;
        std::memset(&actual, 0xAA, sizeof(actual));
        T_CHECK(slc_engine_options_init(&actual, sizeof(actual)) == SLC_OK);

        slc_engine_options_t expected;
        std::memset(&expected, 0x00, sizeof(expected));
        expected.struct_size = static_cast<uint32_t>(sizeof(expected));
        expected.abi_version = SLC_ABI_VERSION_1_7;
        expected.fast_slow_weight_ratio = 3u;
        expected.aging_threshold_seq = 64u;

        T_CHECK(std::memcmp(&actual, &expected, sizeof(actual)) == 0);
    }

    /* Verify smaller v1.0 prefix initialization also clears padding bytes. */
    {
        constexpr size_t kV10Size = offsetof(slc_engine_options_t, trace_ring_capacity);
        alignas(slc_engine_options_t) unsigned char buf[sizeof(slc_engine_options_t)];
        std::memset(buf, 0xAA, sizeof(buf));
        auto* opts = reinterpret_cast<slc_engine_options_t*>(buf);
        T_CHECK(slc_engine_options_init(opts, kV10Size) == SLC_OK);

        unsigned char expected[sizeof(slc_engine_options_t)];
        std::memset(expected, 0x00, kV10Size);
        std::memset(expected + kV10Size, 0xAA, sizeof(expected) - kV10Size);
        auto* exp_opts = reinterpret_cast<slc_engine_options_t*>(expected);
        exp_opts->struct_size = static_cast<uint32_t>(kV10Size);
        exp_opts->abi_version = SLC_ABI_VERSION_1;
        exp_opts->fast_slow_weight_ratio = 3u;
        exp_opts->aging_threshold_seq = 64u;

        T_CHECK(std::memcmp(buf, expected, sizeof(buf)) == 0);
    }

    /* Verify slc_op_attrs_init zeroes every byte including padding. */
    {
        slc_op_attrs_t actual;
        std::memset(&actual, 0xAA, sizeof(actual));
        T_CHECK(slc_op_attrs_init(&actual, sizeof(actual)) == SLC_OK);

        slc_op_attrs_t expected;
        std::memset(&expected, 0x00, sizeof(expected));
        expected.struct_size = static_cast<uint32_t>(sizeof(expected));
        expected.abi_version = SLC_ABI_VERSION_1_6;
        expected.priority_key = SLC_LANE_PRIO_DEFAULT;

        T_CHECK(std::memcmp(&actual, &expected, sizeof(actual)) == 0);
    }

    std::printf("[PASS] check_engine_and_op_attrs_padding_zero\n");
}

void check_cq_post_unaligned_node_rejected() {
    slc_cq_options_t cq_opts{};
    T_CHECK(slc_cq_options_init(&cq_opts, sizeof(cq_opts)) == SLC_OK);
    slc_cq_t cq = nullptr;
    T_CHECK(slc_cq_create(&cq_opts, &cq) == SLC_OK);

    alignas(16) unsigned char raw_buf[sizeof(slc_cq_node_t) + 16];
    std::memset(raw_buf, 0, sizeof(raw_buf));
    for (size_t off : {size_t{1}, size_t{2}, size_t{3}, size_t{4}, size_t{7}}) {
        auto* unaligned = reinterpret_cast<slc_cq_node_t*>(raw_buf + off);
        T_CHECK(slc_cq_node_init(unaligned, sizeof(slc_cq_node_t)) == SLC_ERR_INVALID_ARG);
        T_CHECK(slc_cq_post(cq, unaligned, nullptr, 0x1234u, SLC_OK) == SLC_ERR_INVALID_ARG);
    }
    T_CHECK(slc_cq_post(cq, nullptr, nullptr, 0u, SLC_OK) == SLC_ERR_INVALID_ARG);

    /* Positive control: aligned node still posts and drains cleanly. */
    alignas(slc_cq_node_t) slc_cq_node_t aligned_node;
    T_CHECK(slc_cq_node_init(&aligned_node, sizeof(aligned_node)) == SLC_OK);
    T_CHECK(slc_cq_post(cq, &aligned_node, nullptr, 0xCAFEu, SLC_OK) == SLC_OK);
    slc_cq_event_t ev{};
    uint32_t out_flags = 0u;
    T_CHECK(slc_cq_drain(cq, &ev, 1u, &out_flags) == 1u);
    T_CHECK(ev.user_tag == 0xCAFEu);

    T_CHECK(slc_cq_close(cq) == SLC_OK);
    T_CHECK(slc_cq_destroy(cq) == SLC_OK);
    std::printf("[PASS] check_cq_post_unaligned_node_rejected\n");
}

struct CommitterSinkCtx {
    uint64_t fail_ord = UINT64_MAX;
};

slc_err_t committer_test_sink64(uint64_t ord, void* /*art*/, void* ctx) {
    auto* sc = static_cast<CommitterSinkCtx*>(ctx);
    if (ord == sc->fail_ord) {
        return SLC_ERR_INTERNAL;
    }
    return SLC_OK;
}

void check_committer_stats_terminal_snapshot_no_tear() {
    slc_engine_options_t eopts{};
    T_CHECK(slc_engine_options_init(&eopts, sizeof(eopts)) == SLC_OK);
    eopts.compute_threads = 2u;
    slc_engine_t eng = nullptr;
    T_CHECK(slc_engine_create(&eopts, &eng) == SLC_OK);

    /* Path A: Sink failure at ordinal kFailOrd -> done==1 implies failed==1 && next_commit_ord_64==kFailOrd */
    constexpr uint64_t kFailOrd = 64u;
    for (int round = 0; round < 120; ++round) {
        CommitterSinkCtx sctx{};
        sctx.fail_ord = kFailOrd;

        slc_committer_options_t copts{};
        T_CHECK(slc_committer_options_init(&copts, sizeof(copts)) == SLC_OK);
        copts.total_items = 0u; /* unbounded */
        copts.max_reorder_window = 32u;
        copts.drain_mode = SLC_COMMITTER_DRAIN_ENGINE_P0;
        copts.sink_fn = &committer_test_sink64;
        copts.sink_ctx = &sctx;

        slc_committer_t comm = nullptr;
        T_CHECK(slc_committer_create_ex(eng, &copts, &comm) == SLC_OK);

        std::atomic<bool> stop{false};
        std::atomic<uint64_t> done_obs{0u};
        std::thread reader([&]() {
            slc_committer_stats_t st{};
            st.struct_size = static_cast<uint32_t>(sizeof(st));
            st.abi_version = SLC_ABI_VERSION_1_5;
            while (!stop.load(std::memory_order_acquire)) {
                const slc_err_t rc = slc_committer_get_stats(comm, &st);
                T_CHECK(rc == SLC_OK);
                if (st.done == 1u) {
                    T_CHECK(st.failed == 1u);
                    T_CHECK(st.next_commit_ord_64 == kFailOrd);
                    T_CHECK(st.buffered_items == 0u);
                    done_obs.fetch_add(1u, std::memory_order_relaxed);
                }
            }
        });

        for (uint64_t i = 0u; i <= kFailOrd + 8u; ++i) {
            const slc_err_t rc = slc_committer_try_submit(comm, i, nullptr);
            if (rc == SLC_ERR_BUSY) {
                --i;
                std::this_thread::yield();
                continue;
            }
            if (rc != SLC_OK) {
                T_CHECK(rc == SLC_ERR_INTERNAL);
                break;
            }
        }
        uint32_t err_ord = 0u;
        slc_err_t err = SLC_OK;
        T_CHECK(slc_committer_wait_all(comm, &err_ord, &err) == SLC_ERR_INTERNAL);
        T_CHECK(err_ord == static_cast<uint32_t>(kFailOrd));
        T_CHECK(err == SLC_ERR_INTERNAL);

        /* Give reader a moment to observe terminal done==1. */
        while (done_obs.load(std::memory_order_relaxed) == 0u) {
            std::this_thread::yield();
        }
        stop.store(true, std::memory_order_release);
        reader.join();
        T_CHECK(slc_committer_destroy(comm) == SLC_OK);
    }

    /* Path B: Concurrent finish(N) -> finished==1 implies total_items_64==N (never 0) */
    constexpr uint64_t kTotalItems = 16u;
    for (int round = 0; round < 200; ++round) {
        CommitterSinkCtx sctx{};
        slc_committer_options_t copts{};
        T_CHECK(slc_committer_options_init(&copts, sizeof(copts)) == SLC_OK);
        copts.total_items = 0u;
        copts.max_reorder_window = 32u;
        copts.drain_mode = SLC_COMMITTER_DRAIN_ENGINE_P0;
        copts.sink_fn = &committer_test_sink64;
        copts.sink_ctx = &sctx;

        slc_committer_t comm = nullptr;
        T_CHECK(slc_committer_create_ex(eng, &copts, &comm) == SLC_OK);

        std::atomic<bool> stop{false};
        std::atomic<uint64_t> finished_obs{0u};
        std::thread reader([&]() {
            slc_committer_stats_t st{};
            st.struct_size = static_cast<uint32_t>(sizeof(st));
            st.abi_version = SLC_ABI_VERSION_1_5;
            while (!stop.load(std::memory_order_acquire)) {
                const slc_err_t rc = slc_committer_get_stats(comm, &st);
                T_CHECK(rc == SLC_OK);
                if (st.finished == 1u) {
                    T_CHECK(st.total_items_64 == kTotalItems);
                    finished_obs.fetch_add(1u, std::memory_order_relaxed);
                }
                if (st.done == 1u) {
                    T_CHECK(st.finished == 1u);
                    T_CHECK(st.total_items_64 == kTotalItems);
                    T_CHECK(st.next_commit_ord_64 == kTotalItems);
                    T_CHECK(st.failed == 0u);
                }
            }
        });

        for (uint64_t i = 0u; i < kTotalItems; ++i) {
            T_CHECK(slc_committer_try_submit(comm, i, nullptr) == SLC_OK);
        }
        T_CHECK(slc_committer_finish(comm, kTotalItems) == SLC_OK);
        T_CHECK(slc_committer_wait_all(comm, nullptr, nullptr) == SLC_OK);
        while (finished_obs.load(std::memory_order_relaxed) == 0u) {
            std::this_thread::yield();
        }
        stop.store(true, std::memory_order_release);
        reader.join();
        T_CHECK(slc_committer_destroy(comm) == SLC_OK);
    }

    T_CHECK(slc_engine_destroy(eng, 5000u) == SLC_OK);
    std::printf("[PASS] check_committer_stats_terminal_snapshot_no_tear\n");
}

struct GateWaitResult {
    std::atomic<int> done{0};
    std::atomic<slc_err_t> rc{SLC_OK};
    std::atomic<slc_lease_token_t> lease{0u};
};

void on_gate_done(void* ctx, slc_err_t rc, slc_lease_token_t lease) {
    auto* r = static_cast<GateWaitResult*>(ctx);
    r->lease.store(lease, std::memory_order_relaxed);
    r->rc.store(rc, std::memory_order_relaxed);
    r->done.store(1, std::memory_order_release);
}

void verify_trace_cancel_pairing(slc_engine_t eng) {
    std::vector<slc_trace_event_t> events(4096u);
    size_t out_n = 0u;
    uint64_t dropped = 0u;
    uint32_t flags = 0u;
    T_CHECK(slc_engine_drain_trace(eng, events.data(), events.size(),
                                   &out_n, &dropped, &flags) == SLC_OK);
    T_CHECK(dropped == 0u);

    std::unordered_map<uint64_t, uint8_t> trigger_src;
    for (size_t i = 0u; i < out_n; ++i) {
        const auto& ev = events[i];
        if (ev.kind == SLC_TRACE_EV_CANCEL_TRIGGER && ev.cause_id != 0u) {
            trigger_src[ev.cause_id] = ev.cancel_source;
        }
    }
    for (size_t i = 0u; i < out_n; ++i) {
        const auto& ev = events[i];
        if (ev.kind == SLC_TRACE_EV_CANCELLED && ev.cause_id != 0u) {
            auto it = trigger_src.find(ev.cause_id);
            if (it != trigger_src.end()) {
                T_CHECK(ev.cancel_source == it->second);
            }
            /* Every cancellation in [6..9] after request_cancel(10, TIMEOUT) MUST report TIMEOUT. */
            if (ev.ordinal >= 6u && ev.ordinal <= 9u) {
                T_CHECK(ev.status_code == SLC_ERR_TIMEOUT);
            }
        }
    }
}

void check_group_cancel_reason_and_diag_consistency() {
    slc_engine_options_t eopts{};
    T_CHECK(slc_engine_options_init(&eopts, sizeof(eopts)) == SLC_OK);
    eopts.compute_threads = 2u;
    eopts.trace_ring_capacity = 4096u;
    eopts.trace_init_mask = SLC_TRACE_MASK_ALL;
    slc_engine_t eng = nullptr;
    T_CHECK(slc_engine_create(&eopts, &eng) == SLC_OK);

    slc_gate_t gate = nullptr;
    T_CHECK(slc_gate_create(eng, 100, 0, false, &gate) == SLC_OK);

    for (int iter = 0; iter < 120; ++iter) {
        slc_group_t grp = nullptr;
        T_CHECK(slc_group_create(eng, SLC_LANE_FAST, 0u, &grp) == SLC_OK);

        /* Hold full gate capacity so ordinals 6..9 queue inside ByteGate. */
        slc_lease_token_t held = 0u;
        T_CHECK(slc_gate_try_acquire(gate, nullptr, 0u, SLC_LANE_FAST, 100, &held) == SLC_OK);

        slc_op_storage_t storage[4]{};
        slc_op_t ops[4]{};
        GateWaitResult res[4];
        for (int i = 0; i < 4; ++i) {
            const uint32_t ord = static_cast<uint32_t>(6 + i);
            slc_lease_token_t imm = 0u;
            const slc_err_t ar = slc_gate_acquire_async(
                gate, grp, ord, SLC_LANE_FAST, 50, &storage[i],
                &on_gate_done, &res[i], &imm, &ops[i]);
            T_CHECK(ar == SLC_PENDING);
        }

        /* Step 1: establish winning external term_reason_ = SLC_ERR_TIMEOUT at ordinal 10. */
        T_CHECK(slc_group_request_cancel(grp, 10u, SLC_ERR_TIMEOUT) == SLC_OK);

        /* Step 2: race ByteGate::release() (lazy drain) against group report_error(5, INTERNAL). */
        std::atomic<bool> go{false};
        std::thread t_rel([&]() {
            while (!go.load(std::memory_order_acquire)) {
                std::this_thread::yield();
            }
            T_CHECK(slc_gate_release(gate, held) == SLC_OK);
        });
        std::thread t_err([&]() {
            while (!go.load(std::memory_order_acquire)) {
                std::this_thread::yield();
            }
            T_CHECK(slc_group_report_error(grp, 5u, SLC_ERR_INTERNAL) == SLC_OK);
        });
        go.store(true, std::memory_order_release);
        t_rel.join();
        t_err.join();

        for (int i = 0; i < 4; ++i) {
            while (res[i].done.load(std::memory_order_acquire) == 0) {
                std::this_thread::yield();
            }
            const slc_err_t rc = res[i].rc.load(std::memory_order_relaxed);
            if (rc == SLC_OK) {
                /* Op raced ahead and acquired via release before report_error tightened watermark. */
                T_CHECK(slc_gate_release(gate, res[i].lease.load(std::memory_order_relaxed)) == SLC_OK);
            } else {
                /* Must be SLC_ERR_TIMEOUT (never split into SLC_ERR_CANCELLED). */
                T_CHECK(rc == SLC_ERR_TIMEOUT);
            }
        }

        verify_trace_cancel_pairing(eng);
        T_CHECK(slc_group_destroy(grp) == SLC_OK);
    }

    /* Deterministic check: with gate still held, report_error(5, INTERNAL) MUST eagerly cancel
     * queued ops [6..9] with SLC_ERR_TIMEOUT (matching winning term_reason_). */
    {
        slc_group_t grp = nullptr;
        T_CHECK(slc_group_create(eng, SLC_LANE_FAST, 0u, &grp) == SLC_OK);
        slc_lease_token_t held = 0u;
        T_CHECK(slc_gate_try_acquire(gate, nullptr, 0u, SLC_LANE_FAST, 100, &held) == SLC_OK);

        slc_op_storage_t storage[4]{};
        slc_op_t ops[4]{};
        GateWaitResult res[4];
        for (int i = 0; i < 4; ++i) {
            slc_lease_token_t imm = 0u;
            const slc_err_t ar = slc_gate_acquire_async(
                gate, grp, static_cast<uint32_t>(6 + i), SLC_LANE_FAST, 50,
                &storage[i], &on_gate_done, &res[i], &imm, &ops[i]);
            T_CHECK(ar == SLC_PENDING);
        }
        T_CHECK(slc_group_request_cancel(grp, 10u, SLC_ERR_TIMEOUT) == SLC_OK);
        T_CHECK(slc_group_report_error(grp, 5u, SLC_ERR_INTERNAL) == SLC_OK);

        for (int i = 0; i < 4; ++i) {
            while (res[i].done.load(std::memory_order_acquire) == 0) {
                std::this_thread::yield();
            }
            T_CHECK(res[i].rc.load(std::memory_order_relaxed) == SLC_ERR_TIMEOUT);
        }
        T_CHECK(slc_gate_release(gate, held) == SLC_OK);
        verify_trace_cancel_pairing(eng);
        T_CHECK(slc_group_destroy(grp) == SLC_OK);
    }

    T_CHECK(slc_gate_destroy(gate) == SLC_OK);
    T_CHECK(slc_engine_destroy(eng, 5000u) == SLC_OK);
    std::printf("[PASS] check_group_cancel_reason_and_diag_consistency\n");
}

struct CountedArtifact {
    std::atomic<uint64_t>* destroyed_count = nullptr;
    uint64_t ord = 0u;
};

void destroy_counted_artifact(void* ptr) {
    auto* art = static_cast<CountedArtifact*>(ptr);
    if (art != nullptr) {
        art->destroyed_count->fetch_add(1u, std::memory_order_relaxed);
        delete art;
    }
}

slc_err_t manual_pull_noop_sink64(uint64_t /*ord*/, void* /*art*/, void* /*ctx*/) {
    return SLC_OK;
}

void check_manual_pull_rearm_close_race() {
    constexpr int kIterations = 250;
    constexpr uint64_t kItemsPerIter = 16u;

    for (int iter = 0; iter < kIterations; ++iter) {
        slc_engine_options_t eopts{};
        T_CHECK(slc_engine_options_init(&eopts, sizeof(eopts)) == SLC_OK);
        eopts.compute_threads = 2u;
        slc_engine_t eng = nullptr;
        T_CHECK(slc_engine_create(&eopts, &eng) == SLC_OK);

        slc_cq_options_t cq_opts{};
        T_CHECK(slc_cq_options_init(&cq_opts, sizeof(cq_opts)) == SLC_OK);
        slc_cq_t cq = nullptr;
        T_CHECK(slc_cq_create(&cq_opts, &cq) == SLC_OK);

        alignas(slc_cq_node_t) slc_cq_node_t ready_node{};
        T_CHECK(slc_cq_node_init(&ready_node, sizeof(ready_node)) == SLC_OK);
        alignas(slc_cq_node_t) slc_cq_node_t done_node{};
        T_CHECK(slc_cq_node_init(&done_node, sizeof(done_node)) == SLC_OK);

        slc_committer_options_t copts{};
        T_CHECK(slc_committer_options_init(&copts, sizeof(copts)) == SLC_OK);
        copts.total_items = 0u; /* unbounded */
        copts.max_reorder_window = 32u;
        copts.drain_mode = SLC_COMMITTER_DRAIN_MANUAL_PULL;
        copts.sink_fn = &manual_pull_noop_sink64;
        copts.destroy_artifact = &destroy_counted_artifact;
        copts.ready_cq_or_null = cq;
        copts.ready_node_or_null = &ready_node;
        copts.ready_user_tag = 0x52454144ULL;

        slc_committer_t comm = nullptr;
        T_CHECK(slc_committer_create_ex(eng, &copts, &comm) == SLC_OK);
        T_CHECK(slc_committer_notify_on_done(comm, cq, &done_node, nullptr, 0x444F4E45ULL) == SLC_OK);

        std::atomic<uint64_t> submitted{0u};
        std::atomic<uint64_t> destroyed{0u};

        /* Submit out-of-order pairs first so ready_node re-arms repeatedly with max_items = 1. */
        for (uint64_t base = 0u; base < kItemsPerIter; base += 2u) {
            if (base + 1u < kItemsPerIter) {
                auto* a1 = new CountedArtifact{&destroyed, base + 1u};
                if (slc_committer_try_submit(comm, base + 1u, a1) == SLC_OK) {
                    submitted.fetch_add(1u, std::memory_order_relaxed);
                } else {
                    delete a1;
                }
            }
            auto* a0 = new CountedArtifact{&destroyed, base};
            if (slc_committer_try_submit(comm, base, a0) == SLC_OK) {
                submitted.fetch_add(1u, std::memory_order_relaxed);
            } else {
                delete a0;
            }
        }

        std::atomic<bool> stop_drain{false};
        std::atomic<bool> saw_done_event{false};

        std::thread drainer([&]() {
            slc_cq_event_t evs[8]{};
            while (!stop_drain.load(std::memory_order_acquire)) {
                uint32_t out_flags = 0u;
                const uint32_t n = slc_cq_drain(cq, evs, 8u, &out_flags);
                for (uint32_t i = 0u; i < n; ++i) {
                    if (evs[i].kind == SLC_CQ_EVENT_COMMITTER_DONE) {
                        saw_done_event.store(true, std::memory_order_release);
                    }
                }
                uint32_t drained = 0u;
                const slc_err_t drc = slc_committer_drain_ready(comm, 1u, &drained);
                if (drc == SLC_ERR_ENGINE_CLOSING || drc == SLC_ERR_INTERNAL) {
                    break;
                }
                if (drained == 0u && n == 0u) {
                    std::this_thread::yield();
                }
            }
        });

        /* Vary when close hits relative to the drainer's max_items=1 re-arm loop. */
        if ((iter & 1) == 0) {
            for (int spin = 0; spin < (iter % 16); ++spin) {
                std::this_thread::yield();
            }
        }
        T_CHECK(slc_engine_request_close(eng) == SLC_OK);

        uint32_t err_ord = 0u;
        slc_err_t err = SLC_OK;
        const slc_err_t wrc = slc_committer_wait_all(comm, &err_ord, &err);
        T_CHECK(wrc == SLC_ERR_ENGINE_CLOSING);
        T_CHECK(err == SLC_ERR_ENGINE_CLOSING);

        stop_drain.store(true, std::memory_order_release);
        drainer.join();

        /* Drain remaining CQ events and verify COMMITTER_DONE was delivered. */
        slc_cq_event_t evs[16]{};
        for (int tries = 0; tries < 64 && !saw_done_event.load(std::memory_order_acquire); ++tries) {
            uint32_t out_flags = 0u;
            const uint32_t n = slc_cq_drain(cq, evs, 16u, &out_flags);
            for (uint32_t i = 0u; i < n; ++i) {
                if (evs[i].kind == SLC_CQ_EVENT_COMMITTER_DONE) {
                    T_CHECK(evs[i].user_tag == 0x444F4E45ULL);
                    T_CHECK(evs[i].op_ec == SLC_ERR_ENGINE_CLOSING);
                    saw_done_event.store(true, std::memory_order_release);
                }
            }
            if (!saw_done_event.load(std::memory_order_acquire)) {
                std::this_thread::yield();
            }
        }
        T_CHECK(saw_done_event.load(std::memory_order_acquire));

        T_CHECK(slc_committer_destroy(comm) == SLC_OK);
        /* Drain any remaining READY event after destroy before closing CQ. */
        for (int tries = 0; tries < 4; ++tries) {
            uint32_t out_flags = 0u;
            if (slc_cq_drain(cq, evs, 16u, &out_flags) == 0u) {
                break;
            }
        }
        T_CHECK(slc_cq_close(cq) == SLC_OK);
        T_CHECK(slc_cq_destroy(cq) == SLC_OK);
        T_CHECK(slc_engine_destroy(eng, 5000u) == SLC_OK);

        T_CHECK(destroyed.load(std::memory_order_relaxed) ==
                submitted.load(std::memory_order_relaxed));
    }

    std::printf("[PASS] check_manual_pull_rearm_close_race (%d iterations)\n", kIterations);
}

} // namespace

int main() {
    check_engine_and_op_attrs_padding_zero();
    check_cq_post_unaligned_node_rejected();
    check_committer_stats_terminal_snapshot_no_tear();
    check_group_cancel_reason_and_diag_consistency();
    check_manual_pull_rearm_close_race();
    std::printf("[PASS] test_v08_core_vuln_fixes ALL OK\n");
    return 0;
}
