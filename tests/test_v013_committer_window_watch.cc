/*
 * Comprehensive C++17 (-fno-exceptions -fno-rtti -DSLUICE_CXX_FORBID_HEAP_ALLOC=1) test suite
 * for SLUICE_1.8 OrderedCommitter one-shot producer window-entry watch (Issue #39):
 *   1. Exact Issue #39 repro: ENGINE_P0, W=2, total=3, 1 worker, frozen sink 0 & sink 1 latches
 *      (producer wakes strictly AFTER frontier advances 0->1 while sink 1 is still frozen,
 *       retries try_submit(2) -> SLC_OK, releases sink 1 -> commits 0, 1, 2 exactly once).
 *   2. Progress just before arming -> WindowWatchStatus::in_window (SLC_OK, 0 CQ events).
 *   3. Gap immediately after committed head -> watch fires when gap fills and advances frontier.
 *   4. Target multiple advances away -> does not fire early; fires strictly when target enters window.
 *   5. Fatal sink error retires armed watch with exact error code.
 *   6. finish(N) excluding target retires armed watch with Error::invalid_arg; finish(N) including
 *      target keeps watch armed until advance.
 *   7. Engine close (request_close) and explicit committer destroy retire armed watch with
 *      Error::engine_closing cleanly (0 dangling CQ bindings).
 *   8. disarm_window_watch() before fire (true, immediate node reuse) & after fire (false, event popped).
 *   9. wake_fn re-entry rejected with SLC_ERR_WOULD_DEADLOCK.
 *  10. Cross-DSO zero-allocation verification (0 malloc calls on watch/fire/disarm hot paths).
 */

#include <sluice/cxx.hpp>

extern "C" uint64_t sluice_test_malloc_calls() noexcept;
extern "C" int sluice_test_alloc_interpose_active() noexcept;

#include <atomic>
#include <chrono>
#include <cstdint>
#include <cstdio>
#include <cstdlib>
#include <thread>

namespace {

using namespace sluice::cxx;

#define W18_CHECK(cond)                                                          \
    do {                                                                         \
        if (!(cond)) {                                                           \
            std::fprintf(stderr, "test_v013_committer_window_watch FAILED %s:%d: %s\n", \
                         __FILE__, __LINE__, #cond);                             \
            std::abort();                                                        \
        }                                                                        \
    } while (0)

struct SpinLatch {
    std::atomic<bool> flag{false};
    void signal() noexcept { flag.store(true, std::memory_order_release); }
    void wait() const noexcept {
        while (!flag.load(std::memory_order_acquire)) {
            std::this_thread::yield();
        }
    }
};

CqEvent wait_one_cq_event(CompletionQueue& cq) noexcept {
    CqEvent ev{};
    const auto deadline = std::chrono::steady_clock::now() + std::chrono::seconds(5);
    while (std::chrono::steady_clock::now() < deadline) {
        auto res = cq.drain(Span<CqEvent>(&ev, 1u));
        if (res.events.size() == 1u) {
            return ev;
        }
        std::this_thread::yield();
    }
    std::fprintf(stderr, "Timed out waiting for CQ event\n");
    std::abort();
}

void test_issue39_exact_repro_frozen_sinks() noexcept {
    struct Ctx {
        SpinLatch sink0_entered;
        SpinLatch sink0_release;
        SpinLatch sink1_entered;
        SpinLatch sink1_release;
        std::atomic<uint32_t> count{0u};
        uint64_t seen[3]{99u, 99u, 99u};
    };

    for (int round = 0; round < 5; ++round) {
        EngineConfig ecfg{};
        ecfg.compute_threads = 1u;
        auto eng_r = Engine::create(ecfg);
        W18_CHECK(eng_r.has_value());
        Engine eng = std::move(*eng_r);

        auto cq_r = CompletionQueue::create();
        W18_CHECK(cq_r.has_value());
        CompletionQueue cq = std::move(*cq_r);

        CqNode watch_node{};

        Ctx ctx{};
        CommitterConfig ccfg{};
        ccfg.total_items = 3u;
        ccfg.max_reorder_window = 2u;
        ccfg.drain_mode = CommitterDrainMode::engine_p0;

        auto sink_fn = +[](uint64_t ord, void*, void* raw_ctx) noexcept -> slc_err_t {
            auto* c = static_cast<Ctx*>(raw_ctx);
            const uint32_t idx = c->count.fetch_add(1u, std::memory_order_acq_rel);
            W18_CHECK(idx < 3u);
            c->seen[idx] = ord;
            if (ord == 0u) {
                c->sink0_entered.signal();
                c->sink0_release.wait();
            } else if (ord == 1u) {
                c->sink1_entered.signal();
                c->sink1_release.wait();
            }
            return SLC_OK;
        };

        auto comm_r = StreamingOrderedCommitter::create_raw(eng, ccfg, sink_fn, nullptr, &ctx);
        W18_CHECK(comm_r.has_value());
        StreamingOrderedCommitter comm = std::move(*comm_r);

        // Submit 1 then 0 -> sink 0 enters and freezes; frontier=0, buffered=1.
        W18_CHECK(comm.try_submit(1u, nullptr).has_value());
        W18_CHECK(comm.try_submit(0u, nullptr).has_value());
        ctx.sink0_entered.wait();

        // Trying 2 returns BUSY even though buffered==1 < W=2.
        const Status s2_early = comm.try_submit(2u, nullptr);
        W18_CHECK(!s2_early && s2_early.error() == Error::busy);

        // Arm window watch for target 2.
        auto w_r = comm.watch_window(2u, cq, watch_node, &ctx, 200u);
        W18_CHECK(w_r.has_value() && *w_r == WindowWatchStatus::armed);

        // Release sink 0; sink 1 enters and freezes on sink1_release.
        // Watch MUST fire as soon as frontier advances 0->1, BEFORE sink 1 exits!
        ctx.sink0_release.signal();
        ctx.sink1_entered.wait();

        const CqEvent ev = wait_one_cq_event(cq);
        W18_CHECK(ev.kind() == CqEventKind::committer_window);
        W18_CHECK(ev.raw_op_ec() == SLC_OK);
        W18_CHECK(ev.user_ctx() == &ctx);
        W18_CHECK(ev.user_tag() == 200u);

        // While sink 1 is STILL frozen, retrying try_submit(2) MUST succeed!
        W18_CHECK(comm.try_submit(2u, nullptr).has_value());

        // Release sink 1 -> commits 1 then 2 cleanly.
        ctx.sink1_release.signal();
        W18_CHECK(comm.wait_all().has_value());
        W18_CHECK(ctx.count.load(std::memory_order_acquire) == 3u);
        W18_CHECK(ctx.seen[0] == 0u && ctx.seen[1] == 1u && ctx.seen[2] == 2u);

        W18_CHECK(comm.close().has_value());
        W18_CHECK(cq.close().has_value());
        W18_CHECK(cq.destroy().has_value());
        W18_CHECK(eng.close().has_value());
    }
}

void test_gap_and_multi_advance_and_immediate_fast_path() noexcept {
    struct Ctx {
        std::atomic<uint64_t> committed{0u};
    };

    EngineConfig ecfg{};
    ecfg.compute_threads = 1u;
    auto eng = *Engine::create(ecfg);
    auto cq = *CompletionQueue::create();
    CqNode node{};

    Ctx ctx{};
    CommitterConfig ccfg{};
    ccfg.total_items = 0u; // unbounded
    ccfg.max_reorder_window = 2u;
    ccfg.drain_mode = CommitterDrainMode::engine_p0;
    auto sink_fn = +[](uint64_t ord, void*, void* raw_ctx) noexcept -> slc_err_t {
        auto* c = static_cast<Ctx*>(raw_ctx);
        W18_CHECK(ord == c->committed.load(std::memory_order_relaxed));
        c->committed.fetch_add(1u, std::memory_order_release);
        return SLC_OK;
    };
    auto comm = *StreamingOrderedCommitter::create_raw(eng, ccfg, sink_fn, nullptr, &ctx);

    // 1) Immediate fast path: target 1 is already inside [0, 2) -> in_window, 0 CQ events.
    auto w0 = comm.watch_window(1u, cq, node, nullptr, 1u);
    W18_CHECK(w0.has_value() && *w0 == WindowWatchStatus::in_window);
    CqEvent dummy{};
    W18_CHECK(cq.drain(Span<CqEvent>(&dummy, 1u)).events.empty());

    // 2) Gap right after head: submit 1 (gap at 0), watch target 4 (multiple advances away: needs frontier >= 3).
    W18_CHECK(comm.try_submit(1u, nullptr).has_value());
    auto w4 = comm.watch_window(4u, cq, node, nullptr, 404u);
    W18_CHECK(w4.has_value() && *w4 == WindowWatchStatus::armed);

    // Fill gap 0 -> advances 0 & 1 -> frontier becomes 2. Target 4 still out of [2, 4)!
    W18_CHECK(comm.try_submit(0u, nullptr).has_value());
    while (ctx.committed.load(std::memory_order_acquire) < 2u) {
        std::this_thread::yield();
    }
    W18_CHECK(cq.drain(Span<CqEvent>(&dummy, 1u)).events.empty());

    // Submit 2 -> advances frontier to 3 -> target 4 enters [3, 5) -> fires!
    W18_CHECK(comm.try_submit(2u, nullptr).has_value());
    const CqEvent ev = wait_one_cq_event(cq);
    W18_CHECK(ev.kind() == CqEventKind::committer_window);
    W18_CHECK(ev.raw_op_ec() == SLC_OK && ev.user_tag() == 404u);

    // Now target 4 and 3 are in window: submit 4 then 3, finish(5), wait_all.
    W18_CHECK(comm.try_submit(4u, nullptr).has_value());
    W18_CHECK(comm.try_submit(3u, nullptr).has_value());
    W18_CHECK(comm.finish(5u).has_value());
    W18_CHECK(comm.wait_all().has_value());
    W18_CHECK(ctx.committed.load(std::memory_order_acquire) == 5u);

    W18_CHECK(comm.close().has_value());
    W18_CHECK(cq.close().has_value());
    W18_CHECK(cq.destroy().has_value());
    W18_CHECK(eng.close().has_value());
}

void test_failure_finish_shutdown_destroy_and_disarm() noexcept {
    // A) Fatal sink error retires armed watch with exact sink error code.
    {
        EngineConfig ecfg{};
        ecfg.compute_threads = 1u;
        auto eng = *Engine::create(ecfg);
        auto cq = *CompletionQueue::create();
        CqNode node{};

        CommitterConfig ccfg{};
        ccfg.total_items = 0u;
        ccfg.max_reorder_window = 2u;
        ccfg.drain_mode = CommitterDrainMode::engine_p0;
        auto fail_sink = +[](uint64_t, void*, void*) noexcept -> slc_err_t {
            return SLC_ERR_OVER_BUDGET;
        };
        auto comm = *StreamingOrderedCommitter::create_raw(eng, ccfg, fail_sink);

        auto wr = comm.watch_window(3u, cq, node, nullptr, 11u);
        W18_CHECK(wr.has_value() && *wr == WindowWatchStatus::armed);

        W18_CHECK(comm.try_submit(0u, nullptr).has_value());
        const CqEvent ev = wait_one_cq_event(cq);
        W18_CHECK(ev.kind() == CqEventKind::committer_window);
        W18_CHECK(ev.raw_op_ec() == SLC_ERR_OVER_BUDGET && ev.user_tag() == 11u);

        // Post-failure watch returns cached error synchronously without arming.
        auto wr2 = comm.watch_window(3u, cq, node, nullptr, 12u);
        W18_CHECK(!wr2 && wr2.error() == Error::over_budget);

        W18_CHECK(comm.close().has_value());
        W18_CHECK(cq.close().has_value());
        W18_CHECK(cq.destroy().has_value());
        W18_CHECK(eng.close().has_value());
    }

    // B) finish() including target keeps watch armed; finish() excluding target retires with INVALID_ARG.
    {
        EngineConfig ecfg{};
        ecfg.compute_threads = 1u;
        auto eng = *Engine::create(ecfg);
        auto cq = *CompletionQueue::create();
        CqNode node{};

        CommitterConfig ccfg{};
        ccfg.total_items = 0u;
        ccfg.max_reorder_window = 1u;
        ccfg.drain_mode = CommitterDrainMode::manual_pull;
        auto ok_sink = +[](uint64_t, void*, void*) noexcept -> slc_err_t { return SLC_OK; };
        auto comm = *StreamingOrderedCommitter::create_raw(eng, ccfg, ok_sink);

        auto wr = comm.watch_window(1u, cq, node, nullptr, 21u);
        W18_CHECK(wr.has_value() && *wr == WindowWatchStatus::armed);
        // finish(2) INCLUDES target 1 -> watch stays armed (0 CQ events).
        W18_CHECK(comm.finish(2u).has_value());
        CqEvent ev{};
        W18_CHECK(cq.drain(Span<CqEvent>(&ev, 1u)).events.empty());
        // Submit 0 & drain 1 -> frontier becomes 1 -> watch fires SLC_OK!
        W18_CHECK(comm.try_submit(0u, nullptr).has_value());
        W18_CHECK(comm.drain_ready(1u).status.has_value());
        ev = wait_one_cq_event(cq);
        W18_CHECK(ev.kind() == CqEventKind::committer_window && ev.raw_op_ec() == SLC_OK && ev.user_tag() == 21u);
        // After finish(2), watching target >= 2 rejects immediately with INVALID_ARG.
        auto wr_oob = comm.watch_window(2u, cq, node, nullptr, 22u);
        W18_CHECK(!wr_oob && wr_oob.error() == Error::invalid_arg);

        W18_CHECK(comm.close().has_value());
        W18_CHECK(cq.close().has_value());
        W18_CHECK(cq.destroy().has_value());
        W18_CHECK(eng.close().has_value());
    }

    // C) Engine request_close retires armed watch with SLC_ERR_ENGINE_CLOSING.
    {
        EngineConfig ecfg{};
        ecfg.compute_threads = 1u;
        auto eng = *Engine::create(ecfg);
        auto cq = *CompletionQueue::create();
        CqNode node{};

        CommitterConfig ccfg{};
        ccfg.total_items = 0u;
        ccfg.max_reorder_window = 2u;
        ccfg.drain_mode = CommitterDrainMode::engine_p0;
        auto ok_sink = +[](uint64_t, void*, void*) noexcept -> slc_err_t { return SLC_OK; };
        auto comm = *StreamingOrderedCommitter::create_raw(eng, ccfg, ok_sink);

        auto wr = comm.watch_window(5u, cq, node, nullptr, 31u);
        W18_CHECK(wr.has_value() && *wr == WindowWatchStatus::armed);
        W18_CHECK(eng.request_close().has_value());

        const CqEvent ev = wait_one_cq_event(cq);
        W18_CHECK(ev.kind() == CqEventKind::committer_window);
        W18_CHECK(ev.raw_op_ec() == SLC_ERR_ENGINE_CLOSING && ev.user_tag() == 31u);

        W18_CHECK(comm.close().has_value());
        W18_CHECK(cq.close().has_value());
        W18_CHECK(cq.destroy().has_value());
        W18_CHECK(eng.close().has_value());
    }

    // D) Explicit committer destroy() retires armed watch with SLC_ERR_ENGINE_CLOSING.
    {
        EngineConfig ecfg{};
        ecfg.compute_threads = 1u;
        auto eng = *Engine::create(ecfg);
        auto cq = *CompletionQueue::create();
        CqNode node{};

        CommitterConfig ccfg{};
        ccfg.total_items = 0u;
        ccfg.max_reorder_window = 2u;
        ccfg.drain_mode = CommitterDrainMode::engine_p0;
        auto ok_sink = +[](uint64_t, void*, void*) noexcept -> slc_err_t { return SLC_OK; };
        auto comm = *StreamingOrderedCommitter::create_raw(eng, ccfg, ok_sink);

        auto wr = comm.watch_window(5u, cq, node, nullptr, 41u);
        W18_CHECK(wr.has_value() && *wr == WindowWatchStatus::armed);
        W18_CHECK(comm.close().has_value());

        const CqEvent ev = wait_one_cq_event(cq);
        W18_CHECK(ev.kind() == CqEventKind::committer_window);
        W18_CHECK(ev.raw_op_ec() == SLC_ERR_ENGINE_CLOSING && ev.user_tag() == 41u);

        W18_CHECK(cq.close().has_value());
        W18_CHECK(cq.destroy().has_value());
        W18_CHECK(eng.close().has_value());
    }
}

void test_wake_fn_reentry_and_zero_alloc() noexcept {
    struct WakeCtx {
        slc_committer_t comm = nullptr;
        slc_cq_t cq = nullptr;
        slc_cq_node_t* node = nullptr;
        std::atomic<slc_err_t> watch_rc{SLC_OK};
        std::atomic<slc_err_t> disarm_rc{SLC_OK};
    };

    EngineConfig ecfg{};
    ecfg.compute_threads = 1u;
    auto eng = *Engine::create(ecfg);

    WakeCtx wctx{};
    CqConfig cqcfg{};
    cqcfg.wake_fn = +[](void* raw) noexcept {
        auto* wc = static_cast<WakeCtx*>(raw);
        if (wc->comm != nullptr) {
            bool disarmed = false;
            wc->watch_rc.store(
                slc_committer_watch_window(wc->comm, 5u, wc->cq, wc->node, nullptr, 1u),
                std::memory_order_release);
            wc->disarm_rc.store(
                slc_committer_disarm_window_watch(wc->comm, &disarmed),
                std::memory_order_release);
        }
    };
    cqcfg.wake_ctx = &wctx;
    auto cq = *CompletionQueue::create(cqcfg);

    CqNode watch_node{};
    CqNode wake_probe_node{};

    CommitterConfig ccfg{};
    ccfg.total_items = 0u;
    ccfg.max_reorder_window = 2u;
    ccfg.drain_mode = CommitterDrainMode::manual_pull;
    auto ok_sink = +[](uint64_t, void*, void*) noexcept -> slc_err_t { return SLC_OK; };
    auto comm = *StreamingOrderedCommitter::create_raw(eng, ccfg, ok_sink);

    wctx.comm = comm.native_handle();
    wctx.cq = cq.native_handle();
    wctx.node = wake_probe_node.raw();

    // Trigger wake_fn via cq.post -> verify watch/disarm inside wake_fn fail with WOULD_DEADLOCK.
    CqNode user_node{};
    W18_CHECK(cq.post(user_node, nullptr, 1u).has_value());
    W18_CHECK(wctx.watch_rc.load(std::memory_order_acquire) == SLC_ERR_WOULD_DEADLOCK);
    W18_CHECK(wctx.disarm_rc.load(std::memory_order_acquire) == SLC_ERR_WOULD_DEADLOCK);
    (void)wait_one_cq_event(cq);

    // Disable wake probe and verify zero heap allocations across steady-state watch/disarm/fire.
    wctx.comm = nullptr;
    const uint64_t before = sluice_test_malloc_calls();
    for (uint64_t i = 0u; i < 64u; ++i) {
        auto wr = comm.watch_window(i + 5u, cq, watch_node, nullptr, i);
        W18_CHECK(wr.has_value() && *wr == WindowWatchStatus::armed);
        auto dr = comm.disarm_window_watch();
        W18_CHECK(dr.has_value() && *dr);

        auto wr2 = comm.watch_window(i + 2u, cq, watch_node, nullptr, i + 1000u);
        W18_CHECK(wr2.has_value() && *wr2 == WindowWatchStatus::armed);
        W18_CHECK(comm.try_submit(i, nullptr).has_value());
        W18_CHECK(comm.drain_ready(1u).status.has_value());
        const CqEvent ev = wait_one_cq_event(cq);
        W18_CHECK(ev.kind() == CqEventKind::committer_window && ev.raw_op_ec() == SLC_OK);
    }
    const uint64_t after = sluice_test_malloc_calls();
    if (sluice_test_alloc_interpose_active()) {
        W18_CHECK(after == before);
    }

    W18_CHECK(comm.close().has_value());
    W18_CHECK(cq.close().has_value());
    W18_CHECK(cq.destroy().has_value());
    W18_CHECK(eng.close().has_value());
}

void test_checked_node_disarm_and_precedence() {
    EngineConfig ecfg{};
    ecfg.compute_threads = 2u;
    auto eng = *Engine::create(ecfg);

    CqConfig cqcfg{};
    auto cq = *CompletionQueue::create(cqcfg);

    CommitterConfig ccfg{};
    ccfg.total_items = 0u;
    ccfg.max_reorder_window = 2u;
    ccfg.drain_mode = CommitterDrainMode::manual_pull;
    auto ok_sink = +[](uint64_t, void*, void*) noexcept -> slc_err_t { return SLC_OK; };
    auto comm = *StreamingOrderedCommitter::create_raw(eng, ccfg, ok_sink);

    // 1. CheckedCqNode: arm -> disarm_window_watch(checked) -> immediate reuse -> scope exit (B2).
    {
        CheckedCqNode checked{};
        auto w1 = comm.watch_window(3u, cq, checked, nullptr, 101u);
        W18_CHECK(w1.has_value() && *w1 == WindowWatchStatus::armed);
        W18_CHECK(checked.is_in_flight());

        // Immediate-in-window check with a distinct idle node takes precedence over BUSY (N4).
        CheckedCqNode probe{};
        auto fast = comm.watch_window(1u, cq, probe, nullptr, 102u);
        W18_CHECK(fast.has_value() && *fast == WindowWatchStatus::in_window);
        W18_CHECK(!probe.is_in_flight());

        // Second *pending* watch with a distinct node returns Error::busy.
        auto busy = comm.watch_window(4u, cq, probe, nullptr, 103u);
        W18_CHECK(!busy.has_value() && busy.error() == Error::busy);
        W18_CHECK(!probe.is_in_flight());

        // Disarming an idle probe CheckedCqNode MUST return false without disarming `checked`.
        auto d_probe = comm.disarm_window_watch(probe);
        W18_CHECK(d_probe.has_value() && !*d_probe);
        W18_CHECK(!probe.is_in_flight());
        W18_CHECK(checked.is_in_flight());

        // Checked disarm clears checked.is_in_flight() so reuse and destruction succeed cleanly.
        auto d1 = comm.disarm_window_watch(checked);
        W18_CHECK(d1.has_value() && *d1);
        W18_CHECK(!checked.is_in_flight());

        // Immediate reuse of the same CheckedCqNode after disarm, then arm -> fire -> retire.
        auto w2 = comm.watch_window(2u, cq, checked, nullptr, 104u);
        W18_CHECK(w2.has_value() && *w2 == WindowWatchStatus::armed);
        W18_CHECK(checked.is_in_flight());
        W18_CHECK(comm.try_submit(0u, nullptr).has_value());
        W18_CHECK(comm.drain_ready(1u).status.has_value());

        // Already fired -> disarm reports false and leaves CheckedCqNode in-flight until CQ drain.
        auto d2 = comm.disarm_window_watch(checked);
        W18_CHECK(d2.has_value() && !*d2);
        W18_CHECK(checked.is_in_flight());

        const CqEvent ev = wait_one_cq_event(cq);
        W18_CHECK(ev.kind() == CqEventKind::committer_window && ev.raw_op_ec() == SLC_OK &&
                  ev.user_tag() == 104u);
        checked.mark_retired();
        W18_CHECK(!checked.is_in_flight());
    }

    // 2. Serialized two-node lifecycle through retirement (B1 contract).
    {
        CheckedCqNode node_a{};
        CheckedCqNode node_b{};
        // next_commit_ord=1, W=2 -> window [1, 3); ordinal 3 is out-of-window.
        auto wa = comm.watch_window(3u, cq, node_a, nullptr, 201u);
        W18_CHECK(wa.has_value() && *wa == WindowWatchStatus::armed);
        W18_CHECK(comm.try_submit(1u, nullptr).has_value());
        W18_CHECK(comm.drain_ready(1u).status.has_value());
        // Retire node_a via CQ drain BEFORE arming node_b.
        const CqEvent eva = wait_one_cq_event(cq);
        W18_CHECK(eva.kind() == CqEventKind::committer_window && eva.user_tag() == 201u);
        node_a.mark_retired();

        auto wb = comm.watch_window(4u, cq, node_b, nullptr, 202u);
        W18_CHECK(wb.has_value() && *wb == WindowWatchStatus::armed);
        auto db = comm.disarm_window_watch(node_b);
        W18_CHECK(db.has_value() && *db);
        W18_CHECK(!node_b.is_in_flight());
    }

    W18_CHECK(comm.close().has_value());
    W18_CHECK(cq.close().has_value());
    W18_CHECK(cq.destroy().has_value());
    W18_CHECK(eng.close().has_value());
}

} // namespace

int main() {
    test_issue39_exact_repro_frozen_sinks();
    test_gap_and_multi_advance_and_immediate_fast_path();
    test_failure_finish_shutdown_destroy_and_disarm();
    test_wake_fn_reentry_and_zero_alloc();
    test_checked_node_disarm_and_precedence();
    std::printf("test_v013_committer_window_watch PASSED\n");
    return 0;
}
