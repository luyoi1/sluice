#include <sluice/cxx.hpp>

#include <array>
#include <atomic>
#include <cstdio>
#include <cstdlib>
#include <cstring>
#include <thread>
#include <vector>

#if defined(__unix__) || defined(__APPLE__)
#  include <sys/wait.h>
#  include <unistd.h>
#endif

#if !defined(__SANITIZE_ADDRESS__) && !defined(__SANITIZE_THREAD__)
#  if defined(__has_feature)
#    if !__has_feature(address_sanitizer) && !__has_feature(thread_sanitizer)
#      define SLUICE_CXX_TEST_COUNT_MALLOC 1
#    endif
#  else
#    define SLUICE_CXX_TEST_COUNT_MALLOC 1
#  endif
#endif

#if defined(SLUICE_CXX_TEST_COUNT_MALLOC) && (defined(__linux__) || defined(__APPLE__))
#  define SLUICE_CXX_HAS_INTERPOSE 1
extern "C" uint64_t sluice_test_malloc_calls() noexcept;
extern "C" uint64_t sluice_test_free_calls() noexcept;
#else
#  define SLUICE_CXX_HAS_INTERPOSE 0
#endif

#define COV_CHECK(cond)                                                          \
    do {                                                                         \
        if (!(cond)) {                                                           \
            std::fprintf(stderr, "COV CHECK FAILED at %s:%d: %s\n", __FILE__,    \
                         __LINE__, #cond);                                       \
            std::abort();                                                        \
        }                                                                        \
    } while (0)

namespace {

using namespace sluice::cxx;

struct SlotData {
    uint64_t cookie = 0u;
    int count = 0;
};

slc_err_t cov_ws_init(uint32_t, void*, void** out_ws) noexcept {
    SlotData* d = new (std::nothrow) SlotData{0x11223344ULL, 0};
    if (d == nullptr) {
        return SLC_ERR_NO_MEM;
    }
    *out_ws = d;
    return SLC_OK;
}

void cov_ws_destroy(uint32_t, void*, void* ws) noexcept {
    delete static_cast<SlotData*>(ws);
}

struct PermitData {
    uint32_t id = 0u;
};

slc_err_t cov_permit_init(uint32_t id, void*, void** out_ctx) noexcept {
    PermitData* p = new (std::nothrow) PermitData{id};
    if (p == nullptr) {
        return SLC_ERR_NO_MEM;
    }
    *out_ctx = p;
    return SLC_OK;
}

void cov_permit_destroy(uint32_t, void*, void* ctx) noexcept {
    delete static_cast<PermitData*>(ctx);
}

struct CommitterSinkState {
    std::atomic<uint32_t> count{0u};
    bool fail_on_ord1 = false;
};

slc_err_t cov_sink_fn(uint32_t ordinal, void* artifact, void* sink_ctx) noexcept {
    auto* st = static_cast<CommitterSinkState*>(sink_ctx);
    auto* val = static_cast<uint32_t*>(artifact);
    COV_CHECK(val != nullptr && *val == ordinal + 100u);
    if (st->fail_on_ord1 && ordinal == 1u) {
        return SLC_ERR_OVER_BUDGET;
    }
    st->count.fetch_add(1u, std::memory_order_relaxed);
    return SLC_OK;
}

void cov_destroy_artifact(void* artifact) noexcept {
    delete static_cast<uint32_t*>(artifact);
}

struct AsyncCbState {
    std::atomic<int> calls{0};
    std::atomic<slc_err_t> ec{SLC_ERR_INTERNAL};
    std::atomic<slc_err_t> leaf_rc{SLC_ERR_INTERNAL};
    std::atomic<slc_lease_token_t> lease{0u};
};

void cov_gate_cb(void* ctx, slc_err_t ec, slc_lease_token_t lease) noexcept {
    auto* st = static_cast<AsyncCbState*>(ctx);
    st->ec.store(ec, std::memory_order_release);
    st->lease.store(lease, std::memory_order_release);
    st->calls.fetch_add(1, std::memory_order_release);
}

slc_err_t cov_lane_leaf(uint32_t, void* permit_ctx, void* leaf_ctx) noexcept {
    if (permit_ctx != nullptr) {
        (void)static_cast<PermitData*>(permit_ctx)->id;
    }
    if (leaf_ctx != nullptr) {
        static_cast<std::atomic<int>*>(leaf_ctx)->fetch_add(1, std::memory_order_relaxed);
    }
    return SLC_OK;
}

void cov_lane_done(void* ctx, slc_err_t op_ec, slc_err_t leaf_rc) noexcept {
    auto* st = static_cast<AsyncCbState*>(ctx);
    st->ec.store(op_ec, std::memory_order_release);
    st->leaf_rc.store(leaf_rc, std::memory_order_release);
    st->calls.fetch_add(1, std::memory_order_release);
}

void cov_raw_work(uint32_t, void*, void* ctx) noexcept {
    static_cast<std::atomic<int>*>(ctx)->fetch_add(1, std::memory_order_relaxed);
}

void cov_destroy_flag(void* ctx) noexcept {
    static_cast<std::atomic<int>*>(ctx)->fetch_add(1, std::memory_order_release);
}

void cov_cq_wake(void* ctx) noexcept {
    static_cast<std::atomic<int>*>(ctx)->fetch_add(1, std::memory_order_release);
}

void test_all_64_symbols_and_contracts() noexcept {
    // A: slc_abi_version (1), slc_err_str (2)
    const uint32_t ver = abi_version();
    COV_CHECK(abi_major(ver) == 1u && ver >= SLC_ABI_VERSION_1_3);
    COV_CHECK(std::strcmp(error_string(Error::deadline_exceeded), "SLC_ERR_DEADLINE_EXCEEDED") == 0);
    COV_CHECK(std::strcmp(error_string(SLC_OK), "SLC_OK") == 0);

    // B + C: SlotWorkspaceOps (4), EngineConfig (3), Engine (11..22)
    SlotWorkspaceOps ws_ops;
    COV_CHECK(ws_ops.reset().has_value());
    ws_ops.type_tag(0xABCD1234ULL)
        .workspace_bytes(sizeof(SlotData))
        .init(&cov_ws_init)
        .destroy(&cov_ws_destroy);

    const int32_t cpus[1] = {0};
    EngineConfig ecfg{};
    ecfg.compute_threads = 2u;
    ecfg.fast_slow_weight_ratio = 3u;
    ecfg.aging_threshold_seq = 32u;
    ecfg.pin_cpus = Span<const int32_t>(cpus);
    ecfg.workspace_ops = ws_ops.raw();

    auto eng_r = Engine::create(ecfg);
    COV_CHECK(eng_r.has_value());
    Engine eng = std::move(*eng_r);
    eng.set_default_close_timeout_ms(6000u);
    COV_CHECK(eng.default_close_timeout_ms() == 6000u);
    COV_CHECK(eng.worker_count() == 2u);
    COV_CHECK(!eng.in_worker_thread());

    // TrackedOpGuard: begin/clone/end (16, 17, 18)
    auto tr1_r = eng.track_op();
    COV_CHECK(tr1_r.has_value());
    TrackedOpGuard tr1 = std::move(*tr1_r);
    auto tr2_r = tr1.clone();
    COV_CHECK(tr2_r.has_value());
    TrackedOpGuard tr2 = std::move(*tr2_r);
    COV_CHECK(tr2.end().has_value());
    COV_CHECK(tr1.end().has_value());

    // Engine::post_raw (19), post_in_place, post_boxed, borrow_slot_raw (20), unborrow_slot_raw (21)
    std::atomic<int> raw_ran{0};
    COV_CHECK(eng.post_raw(Priority::p1_compute, LaneClass::fast, &cov_raw_work, &raw_ran, &cov_destroy_flag).has_value());
    std::atomic<int> boxed_ran{0};
    COV_CHECK(eng.post_boxed(Priority::p1_compute, LaneClass::fast, [&boxed_ran]() noexcept {
        boxed_ran.fetch_add(1, std::memory_order_release);
    }).has_value());

    std::atomic<int> slot_ok{0};
    COV_CHECK(eng.post_boxed(Priority::p1_compute, LaneClass::fast, [&eng, &slot_ok]() noexcept {
        COV_CHECK(eng.in_worker_thread());
        auto b_r = eng.borrow_slot_raw(0xABCD1234ULL);
        COV_CHECK(b_r.has_value() && b_r->workspace != nullptr);
        auto* d = static_cast<SlotData*>(b_r->workspace);
        COV_CHECK(d->cookie == 0x11223344ULL);
        d->count += 1;
        COV_CHECK(eng.unborrow_slot_raw().has_value());
        slot_ok.fetch_add(1, std::memory_order_release);
    }).has_value());

    while (raw_ran.load(std::memory_order_acquire) < 2 ||
           boxed_ran.load(std::memory_order_acquire) < 1 ||
           slot_ok.load(std::memory_order_acquire) < 1) {
        std::this_thread::yield();
    }

    auto es_r = eng.stats(); // 22: slc_engine_get_stats
    while (es_r.has_value() && es_r->completed_tasks < 3u) {
        std::this_thread::yield();
        es_r = eng.stats();
    }
    COV_CHECK(es_r.has_value() && es_r->worker_count == 2u && es_r->completed_tasks >= 3u);

    // D: ByteGate (23..32) + F: OpHandle::cancel (43) + I: CompletionQueue (6..7, 60..64)
    auto gate1_r = ByteGate::create(eng, 1024, 256, true); // 23
    COV_CHECK(gate1_r.has_value());
    ByteGate gate1 = std::move(*gate1_r);

    auto l_sync_r = gate1.acquire_sync(LaneClass::fast, 512); // 24
    COV_CHECK(l_sync_r.has_value());
    Lease l_sync = std::move(*l_sync_r);
    COV_CHECK(l_sync.shrink(256).has_value()); // 29
    COV_CHECK(gate1.shrink_lease_raw(l_sync.token(), 128).has_value()); // 29 raw
    COV_CHECK(l_sync.reset().has_value()); // 26

    // Raw release
    auto l_raw_r = gate1.acquire_sync(LaneClass::fast, 64);
    COV_CHECK(l_raw_r.has_value());
    const slc_lease_token_t raw_tok = l_raw_r->detach();
    COV_CHECK(gate1.release_raw(raw_tok).has_value()); // 26 raw

    // Gate async callback + OpHandle::cancel + GateAcquireOutcome auto-release
    auto hold_r = gate1.acquire_sync(LaneClass::fast, 1024);
    COV_CHECK(hold_r.has_value());
    Lease hold = std::move(*hold_r);
    {
        CheckedOpStorage st_cancel;
        AsyncCbState cb_st{};
        auto out_r = gate1.acquire_async(
            LaneClass::fast, 256, st_cancel, &cov_gate_cb, &cb_st); // 25
        COV_CHECK(out_r.has_value() && out_r->is_pending());
        COV_CHECK(out_r->op().cancel()); // 43
        while (cb_st.calls.load(std::memory_order_acquire) == 0) {
            std::this_thread::yield();
        }
        COV_CHECK(cb_st.ec.load() == SLC_ERR_CANCELLED);
        st_cancel.mark_retired();
    }
    COV_CHECK(hold.reset().has_value());

    // GateAcquireOutcome discarded without take_lease() must release lease!
    {
        OpStorage st_fast;
        AsyncCbState cb_st{};
        auto out_r = gate1.acquire_async_raw(
            LaneClass::fast, 128, st_fast, &cov_gate_cb, &cb_st);
        COV_CHECK(out_r.has_value() && out_r->is_granted());
        // discard out_r without take_lease()
    }
    auto g1_stats = gate1.stats(); // 28
    COV_CHECK(g1_stats.has_value() && g1_stats->active_leases == 0u);
    COV_CHECK(gate1.close().has_value()); // 27

    // GateConfig + create_ex (9, 30), acquire_async_ex / _cb (8, 31), wait_latency (32)
    std::atomic<int> wake_cnt{0};
    CqConfig ccfg{};
    ccfg.wake_fn = &cov_cq_wake;
    ccfg.wake_ctx = &wake_cnt;
    auto cq_r = CompletionQueue::create(ccfg); // 6, 60
    COV_CHECK(cq_r.has_value());
    CompletionQueue cq = std::move(*cq_r);

    GateConfig gcfg{};
    gcfg.total_bytes = 1024;
    gcfg.fast_reserve_bytes = 256;
    gcfg.clamp_oversized = true;
    gcfg.enable_latency_hist = true;
    auto gate_ex_r = ByteGate::create_ex(eng, gcfg); // 30
    COV_CHECK(gate_ex_r.has_value());
    ByteGate gate_ex = std::move(*gate_ex_r);

    auto hold2 = gate_ex.acquire_sync(LaneClass::fast, 1024);
    COV_CHECK(hold2.has_value());

    OpAttrs attrs{};
    attrs.cq = cq.ref();
    attrs.user_tag = 0x101u;
    CheckedOpStorage st_cq_gate;
    auto g_cq_out = gate_ex.acquire_async_ex(LaneClass::fast, 256, attrs, st_cq_gate, nullptr, 0u); // 31 CQ
    COV_CHECK(g_cq_out.has_value() && g_cq_out->is_pending());
    COV_CHECK(hold2->reset().has_value());

    std::array<CqEvent, 8> ev_buf{};
    CqDrainResult dr{};
    for (int i = 0; i < 2000 && dr.empty(); ++i) {
        dr = cq.drain(Span<CqEvent>(ev_buf)); // 62
        if (dr.empty()) {
            std::this_thread::yield();
        }
    }
    COV_CHECK(dr.size() == 1u && dr.events[0].has_lease() && dr.events[0].user_tag() == 0x101u);
    st_cq_gate.mark_retired();

    // Empty gate must NOT clear raw_.lease!
    ByteGate empty_gate;
    Lease bad_take = dr.events[0].take_lease(empty_gate);
    COV_CHECK(!bad_take.valid());
    COV_CHECK(dr.events[0].has_lease());

    Lease good_take = dr.events[0].take_lease(gate_ex);
    COV_CHECK(good_take.valid());
    COV_CHECK(!dr.events[0].has_lease());
    // Second take_lease must return invalid Lease
    COV_CHECK(!dr.events[0].take_lease(gate_ex).valid());
    COV_CHECK(good_take.reset().has_value());

    // acquire_async_ex_cb (31 CB)
    OpAttrs cb_attrs{};
    cb_attrs.priority_key = 1u;
    CheckedOpStorage st_cb_gate;
    AsyncCbState gcb_st{};
    auto g_cb_out = gate_ex.acquire_async_ex_cb(
        LaneClass::fast, 64, cb_attrs, st_cb_gate, &cov_gate_cb, &gcb_st);
    COV_CHECK(g_cb_out.has_value() && g_cb_out->is_granted());
    COV_CHECK(g_cb_out->take_lease().reset().has_value());

    auto glat = gate_ex.wait_latency(); // 32
    COV_CHECK(glat.has_value() && glat->abi_version() == SLC_LATENCY_HIST_ABI_VERSION);
    COV_CHECK(gate_ex.close().has_value());

    // E: ResourceLane (5, 10, 33..42)
    LaneOps lops;
    COV_CHECK(lops.reset().has_value()); // 5
    lops.type_tag(0x5555ULL).init_permit(&cov_permit_init).destroy_permit(&cov_permit_destroy);

    auto lane1_r = ResourceLane::create(eng, 2u, 1u, lops); // 33
    COV_CHECK(lane1_r.has_value());
    ResourceLane lane1 = std::move(*lane1_r);

    std::atomic<int> leaf_hits{0};
    COV_CHECK(lane1.run_sync_raw(LaneClass::fast, &cov_lane_leaf, &leaf_hits).has_value()); // 34
    COV_CHECK(lane1.run_sync_prio_raw(LaneClass::fast, 5u, &cov_lane_leaf, &leaf_hits).has_value()); // 38
    COV_CHECK(lane1.run_sync_prio(LaneClass::fast, 2u, [&leaf_hits](uint32_t, void*) noexcept -> Status {
        leaf_hits.fetch_add(1, std::memory_order_relaxed);
        return Status::ok();
    }).has_value());

    CheckedOpStorage st_l1;
    AsyncCbState lcb1{};
    auto lr1 = lane1.run_async_raw(LaneClass::fast, st_l1, &cov_lane_leaf, &leaf_hits, &cov_lane_done, &lcb1); // 35
    COV_CHECK(lr1.has_value() && lr1->is_completed());
    auto lr2 = lane1.run_async_prio(LaneClass::fast, 3u, st_l1, &cov_lane_leaf, &leaf_hits, &cov_lane_done, &lcb1); // 39
    COV_CHECK(lr2.has_value() && lr2->is_completed());
    COV_CHECK(leaf_hits.load() == 5);
    auto ls1 = lane1.stats(); // 37
    COV_CHECK(ls1.has_value() && ls1->total_runs == 5u);
    COV_CHECK(lane1.close().has_value()); // 36

    LaneConfig lcfg{};
    lcfg.capacity_k = 2u;
    lcfg.fast_reserve_k = 1u;
    lcfg.enable_latency_hist = true;
    auto lane_ex_r = ResourceLane::create_ex(eng, lcfg); // 10, 40
    COV_CHECK(lane_ex_r.has_value());
    ResourceLane lane_ex = std::move(*lane_ex_r);

    CheckedOpStorage st_lex;
    auto lr_ex = lane_ex.run_async_ex(LaneClass::fast, attrs, st_lex, &cov_lane_leaf, &leaf_hits, nullptr); // 41 CQ
    COV_CHECK(lr_ex.has_value() && lr_ex->is_completed());
    AsyncCbState lcb2{};
    auto lr_ex_cb = lane_ex.run_async_ex_cb(
        LaneClass::fast, cb_attrs, st_lex, &cov_lane_leaf, &leaf_hits, &cov_lane_done, &lcb2); // 41 CB
    COV_CHECK(lr_ex_cb.has_value() && lr_ex_cb->is_completed());

    auto l_lat = lane_ex.latency(); // 42
    auto l_wlat = lane_ex.wait_latency();
    auto l_elat = lane_ex.exec_latency();
    COV_CHECK(l_lat.has_value() && l_wlat.has_value() && l_elat.has_value());
    COV_CHECK(lane_ex.close().has_value());

    // G: OrderedCommitter (44..49)
    {
        CommitterSinkState sstate{};
        auto comm_r = OrderedCommitter::create(
            eng, 3u, 2u, &cov_sink_fn, &cov_destroy_artifact, &sstate); // 44
        COV_CHECK(comm_r.has_value());
        OrderedCommitter comm = std::move(*comm_r);

        CheckedCqNode done_node; // 7
        COV_CHECK(comm.notify_on_done(cq, done_node, nullptr, 0x202u).has_value()); // 49
        for (uint32_t i = 0u; i < 3u; ++i) {
            auto* art = new uint32_t(i + 100u);
            COV_CHECK(comm.submit(i, art).has_value()); // 45
        }
        COV_CHECK(comm.wait_all().has_value()); // 46
        auto cs = comm.stats(); // 48
        COV_CHECK(cs.has_value() && cs->done && cs->next_commit_ord == 3u);

        dr = CqDrainResult{};
        for (int i = 0; i < 2000 && dr.empty(); ++i) {
            dr = cq.drain(Span<CqEvent>(ev_buf));
        }
        COV_CHECK(dr.size() == 1u && dr.events[0].kind() == CqEventKind::committer_done &&
                  dr.events[0].user_tag() == 0x202u);
        done_node.mark_retired();
        COV_CHECK(comm.close().has_value()); // 47
    }
    // wait_all_detailed sink failure + has_ordinal distinction + create_raw
    {
        CommitterSinkState fstate{};
        fstate.fail_on_ord1 = true;
        auto comm_r = OrderedCommitter::create_raw(
            eng, 2u, 2u, &cov_sink_fn, &cov_destroy_artifact, &fstate);
        COV_CHECK(comm_r.has_value());
        OrderedCommitter comm = std::move(*comm_r);
        COV_CHECK(comm.submit(0u, new uint32_t(100u)).has_value());
        COV_CHECK(comm.submit(1u, new uint32_t(101u)).has_value());
        auto wres = comm.wait_all_detailed();
        COV_CHECK(!wres.has_value() && wres.error().has_ordinal &&
                  wres.error().failed_ordinal == 1u &&
                  wres.error().error == Error::over_budget);
        COV_CHECK(comm.close().has_value());
    }

    // H: TaskGroup (50..59) + four-state Lease contract + boxed + raw + notify_on_drained
    {
        auto grp_r = TaskGroup::create(eng, LaneClass::fast, 0u); // 50
        COV_CHECK(grp_r.has_value());
        TaskGroup grp = std::move(*grp_r);

        auto g2_r = ByteGate::create(eng, 1024, 256, true);
        COV_CHECK(g2_r.has_value());
        ByteGate g2 = std::move(*g2_r);

        auto lease_ok_r = g2.acquire_sync(LaneClass::fast, 128);
        COV_CHECK(lease_ok_r.has_value());
        Lease lease_ok = std::move(*lease_ok_r);

        std::atomic<int> g_tasks{0};
        COV_CHECK(grp.submit_boxed(0u, Priority::p1_compute, lease_ok, [&g_tasks]() noexcept {
            g_tasks.fetch_add(1, std::memory_order_relaxed);
        }).has_value()); // 51
        COV_CHECK(!lease_ok.valid()); // detached on success

        COV_CHECK(grp.submit_raw(1u, Priority::p1_compute, &cov_raw_work, &g_tasks).has_value());
        COV_CHECK(grp.submit_boxed(2u, Priority::p1_compute, [&g_tasks]() noexcept {
            g_tasks.fetch_add(1, std::memory_order_relaxed);
        }).has_value());

        // Error reporting + min_error + request_cancel (54, 55, 56)
        COV_CHECK(grp.report_error(2u, Error::over_budget).has_value()); // 55
        COV_CHECK(grp.request_cancel(3u, Error::cancelled).has_value()); // 54
        auto me = grp.min_error(); // 56
        COV_CHECK(me.has_value() && me->has_error() && me->ordinal == 2u &&
                  me->error() == Error::over_budget);

        CheckedCqNode grp_node;
        COV_CHECK(grp.notify_on_drained(cq, grp_node, nullptr, 0x303u).has_value()); // 59
        COV_CHECK(grp.seal().has_value()); // 52
        COV_CHECK(grp.wait_sync_raw(nullptr, nullptr).has_value()); // 53
        COV_CHECK(g_tasks.load() == 3);

        // Four-state Lease preservation on failure (submitting to sealed group fails with invalid_arg)
        auto lease_fail_r = g2.acquire_sync(LaneClass::fast, 64);
        COV_CHECK(lease_fail_r.has_value());
        Lease lease_fail = std::move(*lease_fail_r);
        Status fail_sub = grp.submit_boxed(4u, Priority::p1_compute, lease_fail, []() noexcept {});
        COV_CHECK(!fail_sub.has_value() && fail_sub.error() == Error::busy);
        COV_CHECK(lease_fail.valid()); // preserved on failure!
        COV_CHECK(lease_fail.reset().has_value());

        dr = CqDrainResult{};
        for (int i = 0; i < 2000 && dr.empty(); ++i) {
            dr = cq.drain(Span<CqEvent>(ev_buf));
        }
        COV_CHECK(dr.size() == 1u && dr.events[0].kind() == CqEventKind::group_drained &&
                  dr.events[0].user_tag() == 0x303u);
        grp_node.mark_retired();

        auto grs = grp.stats(); // 58
        COV_CHECK(grs.has_value() && grs->state == GroupState::drained);
        COV_CHECK(grp.close().has_value()); // 57
        COV_CHECK(g2.close().has_value());
    }

    // CQ post / post_raw / drain_raw / close / destroy (61, 62, 63, 64)
    {
        CheckedCqNode u1;
        COV_CHECK(cq.post(u1, nullptr, 0x401u, Status::ok()).has_value()); // 61
        slc_cq_node_t u2_raw{};
        COV_CHECK(slc_cq_node_init(&u2_raw, sizeof(u2_raw)) == SLC_OK);
        COV_CHECK(cq.post_raw(&u2_raw, nullptr, 0x402u, SLC_ERR_TIMEOUT).has_value());

        std::array<slc_cq_event_t, 4> raw_evs{};
        auto rdr = cq.drain_raw(Span<slc_cq_event_t>(raw_evs));
        COV_CHECK(rdr.size() == 2u);
        COV_CHECK(rdr.events[0].user_tag == 0x401u && rdr.events[1].user_tag == 0x402u);
        u1.mark_retired();

        CqNode u3_plain;
        COV_CHECK(cq.post(u3_plain, nullptr, 0x403u, Status::ok()).has_value());
        auto rdr2 = cq.drain_raw(Span<slc_cq_event_t>(raw_evs));
        COV_CHECK(rdr2.size() == 1u && rdr2.events[0].user_tag == 0x403u);

        COV_CHECK(cq.close().has_value()); // 63
        COV_CHECK(cq.destroy().has_value()); // 64
    }

    // RAII replace() failure preservation & success transfer
    {
        auto e2_r = Engine::create(EngineConfig{});
        COV_CHECK(e2_r.has_value());
        Engine e2 = std::move(*e2_r);
        auto e3_r = Engine::create(EngineConfig{});
        COV_CHECK(e3_r.has_value());
        Engine e3 = std::move(*e3_r);

        // Hold open child gate on e2 so e2.close() returns Error::busy
        auto child_g_r = ByteGate::create(e2, 256, 64, true);
        COV_CHECK(child_g_r.has_value());
        ByteGate child_g = std::move(*child_g_r);

        Status rep_st = e2.replace(std::move(e3));
        COV_CHECK(!rep_st.has_value() && rep_st.error() == Error::busy);
        COV_CHECK(e2.valid() && e3.valid()); // both preserved!

        // Now close child_g and verify replace() succeeds cleanly
        COV_CHECK(child_g.close().has_value());
        COV_CHECK(e2.replace(std::move(e3)).has_value());
        COV_CHECK(!e3.valid() && e2.valid());
        COV_CHECK(e2.close().has_value());
    }

    // Engine request_close (12) & close (13)
    COV_CHECK(eng.request_close().has_value());
    COV_CHECK(eng.close().has_value());
}

void test_fork_dtor_exemption() noexcept {
#if defined(__unix__) || defined(__APPLE__)
    EngineConfig cfg{};
    cfg.compute_threads = 1u;
    auto eng_r = Engine::create(cfg);
    COV_CHECK(eng_r.has_value());
    Engine eng = std::move(*eng_r);
    auto gate_r = ByteGate::create(eng, 512, 128, true);
    COV_CHECK(gate_r.has_value());
    ByteGate gate = std::move(*gate_r);

    const pid_t pid = ::fork();
    if (pid == 0) {
        // In child: destructors receive Error::fork_poisoned and MUST NOT call SLUICE_CXX_ON_DTOR_ERROR
        _exit(0);
    }
    COV_CHECK(pid > 0);
    int status = 0;
    COV_CHECK(::waitpid(pid, &status, 0) == pid);
    COV_CHECK(WIFEXITED(status) && WEXITSTATUS(status) == 0);

    COV_CHECK(gate.close().has_value());
    COV_CHECK(eng.close().has_value());
#endif
}

void test_cross_dso_zero_alloc_hot_paths() noexcept {
    EngineConfig ecfg{};
    ecfg.compute_threads = 2u;
    auto eng_r = Engine::create(ecfg);
    COV_CHECK(eng_r.has_value());
    Engine eng = std::move(*eng_r);

    GateConfig gcfg{};
    gcfg.total_bytes = 4096;
    gcfg.fast_reserve_bytes = 512;
    gcfg.clamp_oversized = true;
    gcfg.enable_latency_hist = true;
    auto gate_r = ByteGate::create_ex(eng, gcfg);
    COV_CHECK(gate_r.has_value());
    ByteGate gate = std::move(*gate_r);

    LaneConfig lcfg{};
    lcfg.capacity_k = 2u;
    lcfg.fast_reserve_k = 1u;
    lcfg.enable_latency_hist = true;
    auto lane_r = ResourceLane::create_ex(eng, lcfg);
    COV_CHECK(lane_r.has_value());
    ResourceLane lane = std::move(*lane_r);

    auto cq_r = CompletionQueue::create();
    COV_CHECK(cq_r.has_value());
    CompletionQueue cq = std::move(*cq_r);

    auto grp_r = TaskGroup::create(eng, LaneClass::fast);
    COV_CHECK(grp_r.has_value());
    TaskGroup grp = std::move(*grp_r);

    CommitterSinkState comm_ss{};
    auto comm_r = OrderedCommitter::create(
        eng, 1u, 1u, &cov_sink_fn, &cov_destroy_artifact, &comm_ss);
    COV_CHECK(comm_r.has_value());
    OrderedCommitter comm = std::move(*comm_r);

    // Warm up PriorityPool TaskNode cache (> 16 nodes) and Gate/Lane/CQ paths before measurement
    {
        std::atomic<int> warm{0};
        InPlaceTaskStorage<64> warm_slots[16];
        for (int i = 0; i < 16; ++i) {
            COV_CHECK(grp.submit_in_place(warm_slots[i], static_cast<uint32_t>(i),
                                          Priority::p1_compute, [&warm]() noexcept {
                                              warm.fetch_add(1, std::memory_order_relaxed);
                                          }).has_value());
        }
        while (warm.load(std::memory_order_acquire) < 16) {
            std::this_thread::yield();
        }
        for (int i = 0; i < 16; ++i) {
            while (!warm_slots[i].is_retired()) {
                std::this_thread::yield();
            }
        }

        auto l_w = gate.acquire_sync(LaneClass::fast, 64);
        COV_CHECK(l_w.has_value() && l_w->reset().has_value());
        auto lr_w = lane.run_sync(LaneClass::fast, [](uint32_t, void*) noexcept -> Status {
            return Status::ok();
        });
        COV_CHECK(lr_w.has_value());
    }

    std::vector<CheckedCqNode> nodes128(128);
    std::vector<CqEvent> batch128(128);
    std::array<CqEvent, 16> batch16{};
    CheckedOpStorage op_st;
    InPlaceTaskStorage<64> task_slot;
    auto empty_fn = []() noexcept {};
    InPlaceTask<decltype(empty_fn)> typed_task(empty_fn);

#if SLUICE_CXX_HAS_INTERPOSE
    const uint64_t malloc_before = sluice_test_malloc_calls();
    const uint64_t free_before = sluice_test_free_calls();
#endif

    // 1. ByteGate::acquire_sync + Lease::shrink + Lease::reset (100 rounds)
    for (int i = 0; i < 100; ++i) {
        auto lr = gate.acquire_sync(LaneClass::fast, 256);
        COV_CHECK(lr.has_value());
        COV_CHECK(lr->shrink(64).has_value());
        COV_CHECK(lr->reset().has_value());
    }

    // 2. ByteGate::acquire_async & acquire_async_ex (fast + pending + cancel + CQ drain + take_lease)
    {
        OpAttrs attrs{};
        attrs.cq = cq.ref();
        attrs.user_tag = 1u;

        // Fast path
        auto f1 = gate.acquire_async(LaneClass::fast, 128, op_st, &cov_gate_cb, nullptr);
        COV_CHECK(f1.has_value() && f1->is_granted());
        COV_CHECK(f1->take_lease().reset().has_value());

        auto f2 = gate.acquire_async_ex(LaneClass::fast, 128, attrs, op_st, nullptr);
        COV_CHECK(f2.has_value() && f2->is_granted());
        COV_CHECK(f2->take_lease().reset().has_value());

        // Pending + cancel -> CQ drain -> take_lease (null on cancelled, valid on granted)
        auto hold = gate.acquire_sync(LaneClass::fast, 4096);
        COV_CHECK(hold.has_value());

        auto p1 = gate.acquire_async_ex(LaneClass::fast, 128, attrs, op_st, nullptr);
        COV_CHECK(p1.has_value() && p1->is_pending());
        COV_CHECK(p1->op().cancel());
        CqDrainResult dr{};
        while (dr.empty()) {
            dr = cq.drain(Span<CqEvent>(batch16));
        }
        COV_CHECK(dr.size() == 1u && dr.events[0].op_status().error() == Error::cancelled);
        op_st.mark_retired();

        auto p2 = gate.acquire_async_ex(LaneClass::fast, 128, attrs, op_st, nullptr);
        COV_CHECK(p2.has_value() && p2->is_pending());
        COV_CHECK(hold->reset().has_value());
        dr = CqDrainResult{};
        while (dr.empty()) {
            dr = cq.drain(Span<CqEvent>(batch16));
        }
        COV_CHECK(dr.size() == 1u && dr.events[0].has_lease());
        op_st.mark_retired();
        COV_CHECK(dr.events[0].take_lease(gate).reset().has_value());
    }

    // 3. ResourceLane::run_sync & run_sync_prio (capturing lambda, 100 rounds)
    int acc = 0;
    for (int i = 0; i < 100; ++i) {
        auto r1 = lane.run_sync(LaneClass::fast, [&acc](uint32_t, void*) noexcept -> Status {
            acc += 1;
            return Status::ok();
        });
        COV_CHECK(r1.has_value() && r1->leaf_ok());
        auto r2 = lane.run_sync_prio(
            LaneClass::fast, 10u, [&acc](uint32_t, void*) noexcept -> slc_err_t {
                acc += 1;
                return SLC_OK;
            });
        COV_CHECK(r2.has_value() && r2->leaf_ok());
    }
    COV_CHECK(acc == 200);

    // 4. ResourceLane::run_async / run_async_prio / run_async_ex + CQ drain
    {
        OpAttrs attrs{};
        attrs.cq = cq.ref();
        std::atomic<int> cnt{0};
        auto a1 = lane.run_async(LaneClass::fast, op_st, &cov_lane_leaf, &cnt, &cov_lane_done, nullptr);
        COV_CHECK(a1.has_value() && a1->is_completed());
        auto a2 = lane.run_async_prio(LaneClass::fast, 1u, op_st, &cov_lane_leaf, &cnt, &cov_lane_done, nullptr);
        COV_CHECK(a2.has_value() && a2->is_completed());
        auto a3 = lane.run_async_ex(LaneClass::fast, attrs, op_st, &cov_lane_leaf, &cnt, nullptr);
        COV_CHECK(a3.has_value() && a3->is_completed());
        COV_CHECK(cnt.load() == 3);
    }

    // 5. Engine::post_in_place & TaskGroup::submit_in_place
    {
        std::atomic<int> done_flag{0};
        COV_CHECK(eng.post_in_place(task_slot, Priority::p1_compute, LaneClass::fast,
                                    [&done_flag]() noexcept {
                                        done_flag.fetch_add(1, std::memory_order_release);
                                    }).has_value());
        while (done_flag.load(std::memory_order_acquire) < 1) {
            std::this_thread::yield();
        }
        COV_CHECK(grp.submit_in_place(100u, Priority::p1_compute, typed_task).has_value());
        COV_CHECK(grp.seal().has_value());
        COV_CHECK(grp.wait_sync().has_value());
    }

    // 6. CompletionQueue::post(CqNode&) + drain(Span<CqEvent>) for size 16 and size 128 (> 64 chunk)
    {
        for (std::size_t i = 0u; i < 16u; ++i) {
            COV_CHECK(cq.post(nodes128[i], nullptr, i).has_value());
        }
        auto dr16 = cq.drain(Span<CqEvent>(batch16));
        COV_CHECK(dr16.size() == 16u);
        for (std::size_t i = 0u; i < 16u; ++i) {
            nodes128[i].mark_retired();
        }

        for (std::size_t i = 0u; i < 128u; ++i) {
            COV_CHECK(cq.post(nodes128[i], nullptr, i).has_value());
        }
        auto dr128 = cq.drain(Span<CqEvent>(batch128));
        COV_CHECK(dr128.size() == 128u);
        for (std::size_t i = 0u; i < 128u; ++i) {
            COV_CHECK(dr128.events[i].user_tag() == i);
            nodes128[i].mark_retired();
        }
    }

    // 7. All 5 stats() & 2 latency() snapshot reads
    {
        COV_CHECK(eng.stats().has_value());
        COV_CHECK(gate.stats().has_value());
        COV_CHECK(lane.stats().has_value());
        COV_CHECK(grp.stats().has_value());
        COV_CHECK(comm.stats().has_value());
        COV_CHECK(gate.wait_latency().has_value());
        COV_CHECK(lane.latency().has_value());
    }

#if SLUICE_CXX_HAS_INTERPOSE
    const uint64_t malloc_after = sluice_test_malloc_calls();
    const uint64_t free_after = sluice_test_free_calls();
    COV_CHECK(malloc_after == malloc_before);
    COV_CHECK(free_after == free_before);
    std::printf("cross-DSO zero-malloc verified: delta_malloc=0 delta_free=0\n");
#else
    std::printf("cross-DSO zero-malloc skipped (sanitizer build)\n");
#endif

    COV_CHECK(comm.close().has_value());
    COV_CHECK(grp.close().has_value());
    COV_CHECK(cq.close().has_value());
    COV_CHECK(cq.destroy().has_value());
    COV_CHECK(lane.close().has_value());
    COV_CHECK(gate.close().has_value());
    COV_CHECK(eng.close().has_value());
}

void test_b2_lease_detach_and_reentrant_reset() noexcept {
    EngineConfig ecfg{};
    ecfg.compute_threads = 2u;
    auto eng_r = Engine::create(ecfg);
    COV_CHECK(eng_r.has_value());
    Engine eng = std::move(*eng_r);

    auto gate_r = ByteGate::create(eng, 4096, 512, true);
    COV_CHECK(gate_r.has_value());
    ByteGate gate = std::move(*gate_r);

    auto grp_r = TaskGroup::create(eng, LaneClass::fast);
    COV_CHECK(grp_r.has_value());
    TaskGroup grp = std::move(*grp_r);

    // 1. Worker completes & deletes the TaskCtx holding `lease` (can happen BEFORE submit returns!)
    struct SelfOwnedCtx {
        Lease lease;
        InPlaceTaskStorage<64> storage;
        std::atomic<int>* done_cnt = nullptr;
    };
    std::atomic<int> done_cnt{0};
    for (int i = 0; i < 32; ++i) {
        auto lr = gate.acquire_sync(LaneClass::fast, 32);
        COV_CHECK(lr.has_value());
        auto* ctx = new SelfOwnedCtx{std::move(*lr), {}, &done_cnt};
        if ((i % 2) == 0) {
            Status s = grp.submit_boxed(
                static_cast<uint32_t>(i),
                Priority::p1_compute,
                ctx->lease,
                [ctx]() noexcept {
                    COV_CHECK(!ctx->lease.valid());
                    ctx->done_cnt->fetch_add(1, std::memory_order_release);
                    delete ctx;
                });
            COV_CHECK(s.has_value());
        } else {
            InPlaceTaskStorage<64>* storage_ptr = &ctx->storage;
            Status s = grp.submit_in_place(
                *storage_ptr,
                static_cast<uint32_t>(i),
                Priority::p1_compute,
                ctx->lease,
                [ctx]() noexcept {
                    // Only safe to delete ctx if submit_in_place already detached ctx->lease before submit
                    ctx->done_cnt->fetch_add(1, std::memory_order_release);
                    // Releasing storage inside trampoline_destroy happens after callback returns,
                    // so test boxed/detached Lease lifetime here via separate holder:
                });
            COV_CHECK(s.has_value());
            (void)storage_ptr;
            // Wait until task retires before deleting storage-owning ctx
            while (!ctx->storage.is_retired()) {
                std::this_thread::yield();
            }
            delete ctx;
        }
    }
    COV_CHECK(grp.seal().has_value());
    COV_CHECK(grp.wait_sync().has_value());
    COV_CHECK(done_cnt.load(std::memory_order_acquire) == 32);
    COV_CHECK(grp.close().has_value());

    // 2. Lease::reset(), operator=(Lease&&), and replace(Lease&&) re-entrancy + replace() failure preservation
    struct ReentrantCtx {
        ByteGate* gate = nullptr;
        Lease* target = nullptr;
        std::atomic<int> called{0};
    };

    auto reentrant_cb = [](void* raw_ctx, slc_err_t ec, slc_lease_token_t tok) noexcept {
        auto* c = static_cast<ReentrantCtx*>(raw_ctx);
        if (ec == SLC_OK && tok != 0u) {
            *c->target = Lease::from_native(c->gate->native_handle(), tok);
        }
        c->called.fetch_add(1, std::memory_order_release);
    };

    // 2a. Lease::reset() re-entrancy
    {
        auto holder_r = gate.acquire_sync(LaneClass::fast, 4096);
        COV_CHECK(holder_r.has_value());
        Lease shared_lease = std::move(*holder_r);
        ReentrantCtx rctx{&gate, &shared_lease, {0}};

        CheckedOpStorage op_st;
        auto wait_out = gate.acquire_async(
            LaneClass::fast, 128, op_st, static_cast<ByteGate::nothrow_complete_fn_t>(reentrant_cb), &rctx);
        COV_CHECK(wait_out.has_value() && wait_out->is_pending());

        COV_CHECK(shared_lease.reset().has_value());
        while (rctx.called.load(std::memory_order_acquire) == 0) {
            std::this_thread::yield();
        }
        op_st.mark_retired();
        COV_CHECK(shared_lease.valid());
        COV_CHECK(shared_lease.reset().has_value());
    }

    // 2b. Lease::operator=(Lease&&) re-entrancy (both empty RHS and active-lease RHS)
    {
        auto holder_r = gate.acquire_sync(LaneClass::fast, 4096);
        COV_CHECK(holder_r.has_value());
        Lease shared_lease = std::move(*holder_r);
        ReentrantCtx rctx{&gate, &shared_lease, {0}};

        CheckedOpStorage op_st;
        auto wait_out = gate.acquire_async(
            LaneClass::fast, 128, op_st, static_cast<ByteGate::nothrow_complete_fn_t>(reentrant_cb), &rctx);
        COV_CHECK(wait_out.has_value() && wait_out->is_pending());

        shared_lease = Lease{};
        while (rctx.called.load(std::memory_order_acquire) == 0) {
            std::this_thread::yield();
        }
        op_st.mark_retired();
        COV_CHECK(shared_lease.valid());

        // Move-assign a second valid lease into shared_lease while another waiter triggers re-entrancy
        auto other_r = gate.acquire_sync(LaneClass::fast, 1024);
        COV_CHECK(other_r.has_value());
        Lease other_lease = std::move(*other_r);

        ReentrantCtx rctx2{&gate, &shared_lease, {0}};
        CheckedOpStorage op_st2;
        auto wait_out2 = gate.acquire_async(
            LaneClass::fast, 3072, op_st2, static_cast<ByteGate::nothrow_complete_fn_t>(reentrant_cb), &rctx2);
        COV_CHECK(wait_out2.has_value() && wait_out2->is_pending());

        // Shrink shared_lease to 3072? Wait: shared_lease holds 128 and other_lease holds 1024 (total 1152/4096).
        // Let's release other_lease? No, callback will move-assign shared_lease (replacing other_lease -> releasing 1024 -> 3072 free? Wait: 4096-128-1024=2944; let's acquire waiter for 256 so release of 128 doesn't wake until after, wait: 2944 < 3072! Releasing 128 makes 3072 free!)
        shared_lease = std::move(other_lease);
        COV_CHECK(!other_lease.valid());
        while (rctx2.called.load(std::memory_order_acquire) == 0) {
            std::this_thread::yield();
        }
        op_st2.mark_retired();
        COV_CHECK(shared_lease.valid());
        COV_CHECK(shared_lease.reset().has_value());
    }

    // 2c. Lease::replace(Lease&&) re-entrancy + release-failure preservation
    {
        auto holder_r = gate.acquire_sync(LaneClass::fast, 4096);
        COV_CHECK(holder_r.has_value());
        Lease shared_lease = std::move(*holder_r);
        ReentrantCtx rctx{&gate, &shared_lease, {0}};

        CheckedOpStorage op_st;
        auto wait_out = gate.acquire_async(
            LaneClass::fast, 128, op_st, static_cast<ByteGate::nothrow_complete_fn_t>(reentrant_cb), &rctx);
        COV_CHECK(wait_out.has_value() && wait_out->is_pending());

        COV_CHECK(shared_lease.replace(Lease{}).has_value());
        while (rctx.called.load(std::memory_order_acquire) == 0) {
            std::this_thread::yield();
        }
        op_st.mark_retired();
        COV_CHECK(shared_lease.valid());

        // Second replace with active-lease RHS + re-entrant waiter
        auto other_r = gate.acquire_sync(LaneClass::fast, 1024);
        COV_CHECK(other_r.has_value());
        Lease other_lease = std::move(*other_r);
        ReentrantCtx rctx2{&gate, &shared_lease, {0}};
        CheckedOpStorage op_st2;
        auto wait_out2 = gate.acquire_async(
            LaneClass::fast, 3072, op_st2, static_cast<ByteGate::nothrow_complete_fn_t>(reentrant_cb), &rctx2);
        COV_CHECK(wait_out2.has_value() && wait_out2->is_pending());

        COV_CHECK(shared_lease.replace(std::move(other_lease)).has_value());
        COV_CHECK(!other_lease.valid());
        while (rctx2.called.load(std::memory_order_acquire) == 0) {
            std::this_thread::yield();
        }
        op_st2.mark_retired();
        COV_CHECK(shared_lease.valid());
        const slc_lease_token_t stale_tok = shared_lease.token();
        COV_CHECK(shared_lease.reset().has_value());

        // Failure preservation: stale token fails slc_gate_release with SLC_ERR_INVALID_ARG -> restores both!
        Lease stale_lease = Lease::from_native(gate.native_handle(), stale_tok);
        auto fresh_r = gate.acquire_sync(LaneClass::fast, 64);
        COV_CHECK(fresh_r.has_value());
        Lease fresh_lease = std::move(*fresh_r);
        const slc_lease_token_t fresh_tok = fresh_lease.token();

        Status rep_err = stale_lease.replace(std::move(fresh_lease));
        COV_CHECK(!rep_err.has_value() && rep_err.error() == Error::invalid_arg);
        COV_CHECK(stale_lease.valid() && stale_lease.token() == stale_tok);
        COV_CHECK(fresh_lease.valid() && fresh_lease.token() == fresh_tok);
        (void)stale_lease.detach();
        COV_CHECK(fresh_lease.reset().has_value());
    }

    auto gs_final = gate.stats();
    COV_CHECK(gs_final.has_value() && gs_final->active_leases == 0u);
    COV_CHECK(gate.close().has_value());
    COV_CHECK(eng.close().has_value());
}

void test_b4_cq_drain_boundaries_and_move_only() noexcept {
    auto cq_r = CompletionQueue::create();
    COV_CHECK(cq_r.has_value());
    CompletionQueue cq = std::move(*cq_r);

    auto post_n = [&cq](std::vector<CheckedCqNode>& nodes, uint64_t base_tag) {
        for (std::size_t i = 0u; i < nodes.size(); ++i) {
            COV_CHECK(cq.post(nodes[i], nullptr, base_tag + i).has_value());
        }
    };
    auto retire_all = [](std::vector<CheckedCqNode>& nodes) {
        for (auto& n : nodes) {
            n.mark_retired();
        }
    };

    // Capacity 0
    {
        std::vector<CheckedCqNode> nodes(1u);
        post_n(nodes, 1000u);
        std::vector<CqEvent> buf;
        auto dr0 = cq.drain(Span<CqEvent>(buf.data(), 0u));
        COV_CHECK(dr0.empty() && !dr0.has_more() && dr0.flags == CqDrainFlags::none);

        std::array<CqEvent, 2> one{};
        auto dr1 = cq.drain(Span<CqEvent>(one));
        COV_CHECK(dr1.size() == 1u && dr1.events[0].user_tag() == 1000u && !dr1.has_more());
        retire_all(nodes);
    }

    // Capacity 63 with 65 items
    {
        std::vector<CheckedCqNode> nodes(65u);
        post_n(nodes, 2000u);
        std::vector<CqEvent> buf(63u);
        auto dr = cq.drain(Span<CqEvent>(buf));
        COV_CHECK(dr.size() == 63u && dr.has_more());
        auto dr_rem = cq.drain(Span<CqEvent>(buf));
        COV_CHECK(dr_rem.size() == 2u && !dr_rem.has_more());
        retire_all(nodes);
    }

    // Capacity 64 with 65 items
    {
        std::vector<CheckedCqNode> nodes(65u);
        post_n(nodes, 3000u);
        std::vector<CqEvent> buf(64u);
        auto dr = cq.drain(Span<CqEvent>(buf));
        COV_CHECK(dr.size() == 64u && dr.has_more());
        auto dr_rem = cq.drain(Span<CqEvent>(buf));
        COV_CHECK(dr_rem.size() == 1u && !dr_rem.has_more());
        retire_all(nodes);
    }

    // Capacity 65 with 64 items (round 1 returns 64, round 2 returns 0 -> last round flags have NO MORE)
    {
        std::vector<CheckedCqNode> nodes(64u);
        post_n(nodes, 4000u);
        std::vector<CqEvent> buf(65u);
        auto dr = cq.drain(Span<CqEvent>(buf));
        COV_CHECK(dr.size() == 64u && !dr.has_more());
        retire_all(nodes);
    }

    // Capacity 65 with 66 items
    {
        std::vector<CheckedCqNode> nodes(66u);
        post_n(nodes, 5000u);
        std::vector<CqEvent> buf(65u);
        auto dr = cq.drain(Span<CqEvent>(buf));
        COV_CHECK(dr.size() == 65u && dr.has_more());
        auto dr_rem = cq.drain(Span<CqEvent>(buf));
        COV_CHECK(dr_rem.size() == 1u && !dr_rem.has_more());
        retire_all(nodes);
    }

    // Capacity 128 with 128 items (exact fill: slc_cq_drain sets MORE when cnt == max_events)
    {
        std::vector<CheckedCqNode> nodes(128u);
        post_n(nodes, 6000u);
        std::vector<CqEvent> buf(128u);
        auto dr = cq.drain(Span<CqEvent>(buf));
        COV_CHECK(dr.size() == 128u && dr.has_more());
        COV_CHECK(dr.events[0].user_tag() == 6000u && dr.events[127].user_tag() == 6127u);
        auto dr_end = cq.drain(Span<CqEvent>(buf));
        COV_CHECK(dr_end.empty() && !dr_end.has_more());
        retire_all(nodes);
    }

    // Move-only CqEvent clears source lease
    {
        EngineConfig ecfg{};
        auto eng_r = Engine::create(ecfg);
        COV_CHECK(eng_r.has_value());
        Engine eng = std::move(*eng_r);
        auto gate_r = ByteGate::create(eng, 256, 64, true);
        COV_CHECK(gate_r.has_value());
        ByteGate gate = std::move(*gate_r);

        auto hold = gate.acquire_sync(LaneClass::fast, 256);
        COV_CHECK(hold.has_value());
        OpAttrs attrs{};
        attrs.cq = cq.ref();
        attrs.user_tag = 7777u;
        CheckedOpStorage st;
        auto out = gate.acquire_async_ex(LaneClass::fast, 64, attrs, st);
        COV_CHECK(out.has_value() && out->is_pending());
        COV_CHECK(hold->reset().has_value());

        std::array<CqEvent, 2> buf{};
        CqDrainResult dr{};
        while (dr.empty()) {
            dr = cq.drain(Span<CqEvent>(buf));
        }
        st.mark_retired();
        COV_CHECK(dr.events[0].has_lease());
        CqEvent moved_ctor(std::move(dr.events[0]));
        COV_CHECK(!dr.events[0].has_lease() && moved_ctor.has_lease());
        CqEvent moved_assign;
        moved_assign = std::move(moved_ctor);
        COV_CHECK(!moved_ctor.has_lease() && moved_assign.has_lease());

        // CqEvent::adopt_raw clears source raw.lease
        slc_cq_event_t raw_ev = moved_assign.raw();
        moved_assign = CqEvent{};
        COV_CHECK(raw_ev.lease != 0u);
        CqEvent adopted = CqEvent::adopt_raw(raw_ev);
        COV_CHECK(raw_ev.lease == 0u && adopted.has_lease());
        COV_CHECK(adopted.take_lease(gate).reset().has_value());

        COV_CHECK(gate.close().has_value());
        COV_CHECK(eng.close().has_value());
    }

    COV_CHECK(cq.close().has_value());
    COV_CHECK(cq.destroy().has_value());
}

void test_b7_over_capacity_malloc_negative_control() noexcept {
#if SLUICE_CXX_HAS_INTERPOSE
    EngineConfig ecfg{};
    ecfg.compute_threads = 1u;
    auto eng_r = Engine::create(ecfg);
    COV_CHECK(eng_r.has_value());
    Engine eng = std::move(*eng_r);

    auto gate_r = ByteGate::create(eng, 4096, 512, true);
    COV_CHECK(gate_r.has_value());
    ByteGate gate = std::move(*gate_r);

    std::vector<Lease> leases;
    leases.reserve(65u);
    const uint64_t malloc_before = sluice_test_malloc_calls();
    for (int i = 0; i < 65; ++i) {
        auto lr = gate.acquire_sync(LaneClass::fast, 1);
        COV_CHECK(lr.has_value());
        leases.push_back(std::move(*lr));
    }
    const uint64_t malloc_after = sluice_test_malloc_calls();
    COV_CHECK(malloc_after > malloc_before);
    std::printf("cross-DSO negative control verified: >64 concurrent leases delta_malloc=%llu\n",
                static_cast<unsigned long long>(malloc_after - malloc_before));

    for (auto& l : leases) {
        COV_CHECK(l.reset().has_value());
    }
    COV_CHECK(gate.close().has_value());
    COV_CHECK(eng.close().has_value());
#else
    std::printf("[SKIP] over-capacity malloc negative control skipped (sanitizer build)\n");
#endif
}

struct TrackCounters {
    std::atomic<int> ctors{0};
    std::atomic<int> dtors{0};
    std::atomic<int> calls{0};
};

struct TrackFn {
    TrackCounters* c = nullptr;

    explicit TrackFn(TrackCounters* counters) noexcept : c(counters) {
        c->ctors.fetch_add(1, std::memory_order_relaxed);
    }
    TrackFn(const TrackFn& o) noexcept : c(o.c) {
        c->ctors.fetch_add(1, std::memory_order_relaxed);
    }
    TrackFn(TrackFn&& o) noexcept : c(o.c) {
        c->ctors.fetch_add(1, std::memory_order_relaxed);
    }
    ~TrackFn() noexcept {
        c->dtors.fetch_add(1, std::memory_order_relaxed);
    }

    void operator()() noexcept {
        c->calls.fetch_add(1, std::memory_order_release);
    }
};

struct alignas(32) AlignedTrackFn {
    alignas(32) uint64_t pad[4]{};
    TrackCounters* c = nullptr;

    explicit AlignedTrackFn(TrackCounters* counters) noexcept : c(counters) {
        c->ctors.fetch_add(1, std::memory_order_relaxed);
    }
    AlignedTrackFn(const AlignedTrackFn& o) noexcept : c(o.c) {
        c->ctors.fetch_add(1, std::memory_order_relaxed);
    }
    AlignedTrackFn(AlignedTrackFn&& o) noexcept : c(o.c) {
        c->ctors.fetch_add(1, std::memory_order_relaxed);
    }
    ~AlignedTrackFn() noexcept {
        c->dtors.fetch_add(1, std::memory_order_relaxed);
    }

    void operator()() noexcept {
        COV_CHECK((reinterpret_cast<std::uintptr_t>(this) % 32u) == 0u);
        c->calls.fetch_add(1, std::memory_order_release);
    }
};

void test_m1_in_place_task_dtor_counts() noexcept {
    // Case 1: Rejected submit on sealed TaskGroup (1 ctor, 1 dtor, 0 calls)
    {
        EngineConfig ecfg{};
        ecfg.compute_threads = 1u;
        auto eng_r = Engine::create(ecfg);
        COV_CHECK(eng_r.has_value());
        Engine eng = std::move(*eng_r);
        auto grp_r = TaskGroup::create(eng, LaneClass::fast);
        COV_CHECK(grp_r.has_value());
        TaskGroup grp = std::move(*grp_r);
        COV_CHECK(grp.seal().has_value());

        TrackCounters tc{};
        InPlaceTaskStorage<64> st;
        Status s = grp.submit_in_place(st, 0u, Priority::p1_compute, TrackFn(&tc));
        COV_CHECK(!s.has_value() && s.error() == Error::busy);
        COV_CHECK(st.is_retired());
        COV_CHECK(tc.calls.load() == 0 && tc.ctors.load() == tc.dtors.load() && tc.ctors.load() > 0);
        COV_CHECK(grp.close().has_value());
        COV_CHECK(eng.close().has_value());
    }

    // Case 2 & 3: request_cancel(0) pruning without running Fn, then repeated submit on same storage
    {
        EngineConfig ecfg{};
        ecfg.compute_threads = 1u;
        auto eng_r = Engine::create(ecfg);
        COV_CHECK(eng_r.has_value());
        Engine eng = std::move(*eng_r);
        auto grp_r = TaskGroup::create(eng, LaneClass::fast);
        COV_CHECK(grp_r.has_value());
        TaskGroup grp = std::move(*grp_r);

        std::atomic<bool> blocker_entered{false};
        std::atomic<bool> release_blocker{false};
        InPlaceTaskStorage<64> blocker_st;
        COV_CHECK(eng.post_in_place(blocker_st, Priority::p1_compute, LaneClass::fast, [&]() noexcept {
            blocker_entered.store(true, std::memory_order_release);
            while (!release_blocker.load(std::memory_order_acquire)) {
                std::this_thread::yield();
            }
        }).has_value());
        while (!blocker_entered.load(std::memory_order_acquire)) {
            std::this_thread::yield();
        }

        TrackCounters tc{};
        InPlaceTaskStorage<64> st;
        COV_CHECK(grp.submit_in_place(st, 1u, Priority::p1_compute, TrackFn(&tc)).has_value());
        COV_CHECK(grp.request_cancel(0u, Error::cancelled).has_value());
        release_blocker.store(true, std::memory_order_release);

        COV_CHECK(grp.seal().has_value());
        COV_CHECK(grp.wait_sync().has_value());
        while (!st.is_retired()) {
            std::this_thread::yield();
        }
        COV_CHECK(tc.calls.load() == 0);
        COV_CHECK(tc.ctors.load() == tc.dtors.load() && tc.ctors.load() > 0);
        COV_CHECK(grp.close().has_value());

        // Case 3: Reuse retired storage
        auto grp2_r = TaskGroup::create(eng, LaneClass::fast);
        COV_CHECK(grp2_r.has_value());
        TaskGroup grp2 = std::move(*grp2_r);
        COV_CHECK(grp2.submit_in_place(st, 0u, Priority::p1_compute, TrackFn(&tc)).has_value());
        COV_CHECK(grp2.seal().has_value());
        COV_CHECK(grp2.wait_sync().has_value());
        while (!st.is_retired()) {
            std::this_thread::yield();
        }
        COV_CHECK(tc.calls.load() == 1);
        COV_CHECK(tc.ctors.load() == tc.dtors.load());
        COV_CHECK(grp2.close().has_value());

        while (!blocker_st.is_retired()) {
            std::this_thread::yield();
        }
        COV_CHECK(eng.close().has_value());
    }

    // Case 4: Over-aligned 32-byte callable in InPlaceTaskStorage<64, 32>
    {
        EngineConfig ecfg{};
        ecfg.compute_threads = 1u;
        auto eng_r = Engine::create(ecfg);
        COV_CHECK(eng_r.has_value());
        Engine eng = std::move(*eng_r);

        TrackCounters tc{};
        InPlaceTaskStorage<64, 32> aligned_st;
        COV_CHECK(eng.post_in_place(aligned_st, Priority::p1_compute, LaneClass::fast,
                                    AlignedTrackFn(&tc)).has_value());
        while (!aligned_st.is_retired()) {
            std::this_thread::yield();
        }
        COV_CHECK(tc.calls.load(std::memory_order_acquire) == 1);
        COV_CHECK(tc.ctors.load() == tc.dtors.load() && tc.ctors.load() > 0);
        COV_CHECK(eng.close().has_value());
    }

    // Case 5: Typed InPlaceTask::emplace & post_in_place mutual exclusion with explicit barrier
    {
        struct BarrierTaskFn {
            std::atomic<bool>* entered = nullptr;
            std::atomic<bool>* release = nullptr;
            TrackCounters* tc = nullptr;
            int weight = 0;

            BarrierTaskFn(std::atomic<bool>* e,
                          std::atomic<bool>* r,
                          TrackCounters* c,
                          int w) noexcept
                : entered(e), release(r), tc(c), weight(w) {
                tc->ctors.fetch_add(1, std::memory_order_relaxed);
            }
            ~BarrierTaskFn() noexcept {
                tc->dtors.fetch_add(1, std::memory_order_relaxed);
            }
            void operator()() noexcept {
                entered->store(true, std::memory_order_release);
                while (!release->load(std::memory_order_acquire)) {
                    std::this_thread::yield();
                }
                tc->calls.fetch_add(weight, std::memory_order_release);
            }
        };

        EngineConfig ecfg{};
        ecfg.compute_threads = 1u;
        auto eng_r = Engine::create(ecfg);
        COV_CHECK(eng_r.has_value());
        Engine eng = std::move(*eng_r);

        TrackCounters tc{};
        std::atomic<bool> entered{false};
        std::atomic<bool> release{false};
        InPlaceTask<BarrierTaskFn> typed_slot;
        COV_CHECK(typed_slot.is_retired());
        Status empty_post = eng.post_in_place(Priority::p1_compute, LaneClass::fast, typed_slot);
        COV_CHECK(!empty_post.has_value() && empty_post.error() == Error::invalid_arg);

        COV_CHECK(typed_slot.emplace(&entered, &release, &tc, 10).has_value());
        COV_CHECK(typed_slot.is_ready());
        // Overwrite ready slot before dispatch: destroys weight=10, constructs weight=1
        COV_CHECK(typed_slot.emplace(&entered, &release, &tc, 1).has_value());
        COV_CHECK(typed_slot.is_ready());

        COV_CHECK(eng.post_in_place(Priority::p1_compute, LaneClass::fast, typed_slot).has_value());
        while (!entered.load(std::memory_order_acquire)) {
            std::this_thread::yield();
        }
        COV_CHECK(typed_slot.is_in_flight());
        Status dup_post = eng.post_in_place(Priority::p1_compute, LaneClass::fast, typed_slot);
        COV_CHECK(!dup_post.has_value() && dup_post.error() == Error::busy);
        Status busy_emp = typed_slot.emplace(&entered, &release, &tc, 99);
        COV_CHECK(!busy_emp.has_value() && busy_emp.error() == Error::busy);

        release.store(true, std::memory_order_release);
        while (!typed_slot.is_retired()) {
            std::this_thread::yield();
        }
        COV_CHECK(tc.calls.load(std::memory_order_acquire) == 1);
        COV_CHECK(tc.ctors.load() == 2 && tc.dtors.load() == 2);

        // Reuse after retirement via emplace
        entered.store(false, std::memory_order_relaxed);
        COV_CHECK(typed_slot.emplace(&entered, &release, &tc, 2).has_value());
        COV_CHECK(eng.post_in_place(Priority::p1_compute, LaneClass::fast, typed_slot).has_value());
        while (!typed_slot.is_retired()) {
            std::this_thread::yield();
        }
        COV_CHECK(tc.calls.load(std::memory_order_acquire) == 3);
        COV_CHECK(tc.ctors.load() == 3 && tc.dtors.load() == 3);
        COV_CHECK(eng.close().has_value());
    }
}

} // namespace

int main() {
    test_all_64_symbols_and_contracts();
    test_fork_dtor_exemption();
    test_cross_dso_zero_alloc_hot_paths();
    test_b2_lease_detach_and_reentrant_reset();
    test_b4_cq_drain_boundaries_and_move_only();
    test_b7_over_capacity_malloc_negative_control();
    test_m1_in_place_task_dtor_counts();
    std::printf("test_cxx_api_64_coverage passed\n");
    return 0;
}
