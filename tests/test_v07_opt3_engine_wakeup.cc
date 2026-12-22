#include <sluice/sluice_c.h>

#include <atomic>
#include <chrono>
#include <condition_variable>
#include <cstdint>
#include <cstdio>
#include <cstdlib>
#include <mutex>
#include <thread>
#include <vector>

#if !defined(_WIN32)
#include <sys/resource.h>
#endif

namespace {

#define REQ(cond)                                                                      \
    do {                                                                               \
        if (!(cond)) {                                                                 \
            std::fprintf(stderr, "FAIL %s:%d: %s\n", __FILE__, __LINE__, #cond);       \
            std::abort();                                                              \
        }                                                                              \
    } while (0)

#define REQ_OK(expr)                                                                   \
    do {                                                                               \
        const slc_err_t _rc = (expr);                                                  \
        if (_rc != SLC_OK) {                                                           \
            std::fprintf(stderr, "FAIL %s:%d: %s returned %d\n", __FILE__, __LINE__,   \
                         #expr, static_cast<int>(_rc));                                \
            std::abort();                                                              \
        }                                                                              \
    } while (0)

slc_engine_t make_engine(uint32_t threads) {
    slc_engine_options_t opts{};
    opts.struct_size = static_cast<uint32_t>(sizeof(opts));
    opts.abi_version = SLC_ABI_VERSION_1;
    opts.compute_threads = threads;
    slc_engine_t eng = nullptr;
    REQ_OK(slc_engine_create(&opts, &eng));
    REQ(eng != nullptr);
    return eng;
}

slc_engine_stats_t get_stats(slc_engine_t eng) {
    slc_engine_stats_t st{};
    st.struct_size = static_cast<uint32_t>(sizeof(st));
    st.abi_version = SLC_ENGINE_STATS_ABI_VERSION;
    REQ_OK(slc_engine_get_stats(eng, &st));
    return st;
}

void wait_completed(slc_engine_t eng, uint64_t target, int timeout_ms = 5000) {
    const auto deadline =
        std::chrono::steady_clock::now() + std::chrono::milliseconds(timeout_ms);
    for (;;) {
        const auto st = get_stats(eng);
        if (st.completed_tasks >= target && st.active_tasks == 0u) {
            return;
        }
        REQ(std::chrono::steady_clock::now() < deadline);
        std::this_thread::yield();
    }
}

/* --------------------------------------------------------------------------
 * Test 1: Phase 1 Quiesce TrackedOpGuard + concurrent post_node(COMPLETION_DRAIN)
 * Directly hammers the off-lock work_cv_.notify_one() vs destroy() Phase 2
 * delete-this UAF window with active_notifiers_ fence.
 * -------------------------------------------------------------------------- */
struct DrainTaskCtx {
    slc_engine_t          eng;
    std::atomic<uint32_t>* ran;
};

void drain_task_fn(uint32_t, void*, void* raw) {
    auto* ctx = static_cast<DrainTaskCtx*>(raw);
    ctx->ran->fetch_add(1u, std::memory_order_relaxed);
    /* Release TrackedOpGuard inside worker callback so destroy() Phase 1 Quiesce
     * can immediately complete and race with the producer's off-lock notify_one(). */
    REQ_OK(slc_engine_track_op_end(ctx->eng));
}

void test_quiesce_tracked_op_chaos() {
    constexpr int kRounds = 250;
    constexpr int kProducers = 3;

    for (int round = 0; round < kRounds; ++round) {
        const uint32_t workers = static_cast<uint32_t>((round % 3) + 1);
        slc_engine_t eng = make_engine(workers);

        std::atomic<uint32_t> ran{0u};
        std::vector<slc_task_node_t> nodes(kProducers);
        std::vector<DrainTaskCtx> ctxs(kProducers);
        for (int i = 0; i < kProducers; ++i) {
            REQ_OK(slc_task_node_init(&nodes[i], sizeof(slc_task_node_t)));
            ctxs[i] = DrainTaskCtx{eng, &ran};
            /* Hold TrackedOpGuard BEFORE destroy() starts */
            REQ_OK(slc_engine_track_op_begin(eng));
        }

        std::atomic<bool> go{false};
        std::vector<std::thread> prod_threads;
        prod_threads.reserve(kProducers);
        for (int i = 0; i < kProducers; ++i) {
            prod_threads.emplace_back([&, i]() {
                while (!go.load(std::memory_order_acquire)) {
                    std::this_thread::yield();
                }
                const slc_priority_t prio = static_cast<slc_priority_t>(
                    SLC_PRIO_P0_EGRESS | SLC_PRIO_FLAG_COMPLETION_DRAIN);
                const slc_err_t rc = slc_engine_post_node(
                    eng, &nodes[i], prio, SLC_LANE_FAST, &drain_task_fn, &ctxs[i], nullptr);
                REQ_OK(rc);
            });
        }

        go.store(true, std::memory_order_release);
        /* Destroy immediately races with producers calling post_node(COMPLETION_DRAIN)
         * and off-lock work_cv_.notify_one()! */
        REQ_OK(slc_engine_destroy(eng, 5000u));

        for (auto& t : prod_threads) {
            t.join();
        }
        REQ(ran.load(std::memory_order_acquire) == static_cast<uint32_t>(kProducers));
    }
    std::printf("[PASS] test_quiesce_tracked_op_chaos (%d rounds)\n", kRounds);
}

/* --------------------------------------------------------------------------
 * Test 2: Zero Lost Wakeups + Single-Lock Fusion + Overflow Delete Stress
 * Exercises W in {1, 2, 4}, multi-producer bursts (1..1536 > kMaxCachedNodes=1024),
 * both post() and post_node(), with idle gaps forcing repeated IDLE_SLEEP <-> wake.
 * -------------------------------------------------------------------------- */
void inc_counter_fn(uint32_t, void*, void* raw) {
    static_cast<std::atomic<uint64_t>*>(raw)->fetch_add(1u, std::memory_order_relaxed);
}

void test_zero_lost_wakeups_and_overflow() {
    const uint32_t worker_counts[] = {1u, 2u, 4u};
    for (uint32_t w : worker_counts) {
        slc_engine_t eng = make_engine(w);
        std::atomic<uint64_t> done{0u};
        uint64_t expected_total = 0u;

        /* Phase A: 40 small intermittent bursts (1..8 tasks) to hammer idle/pending gating */
        for (int b = 0; b < 40; ++b) {
            const uint32_t batch = static_cast<uint32_t>((b % 8) + 1);
            for (uint32_t i = 0; i < batch; ++i) {
                REQ_OK(slc_engine_post(eng, SLC_PRIO_P1_COMPUTE, SLC_LANE_FAST,
                                       &inc_counter_fn, &done, nullptr));
            }
            expected_total += batch;
            wait_completed(eng, expected_total);
            REQ(done.load(std::memory_order_acquire) == expected_total);
        }

        /* Phase B: Multi-producer large burst > kMaxCachedNodes (1024) to force
         * cache-miss slow path + overflow_to_delete (both mid-drain and at empty-queue). */
        constexpr int kProds = 4;
        constexpr uint32_t kPerProd = 400u; /* 1600 > 1024 */
        std::vector<std::thread> prods;
        prods.reserve(kProds);
        for (int p = 0; p < kProds; ++p) {
            prods.emplace_back([&]() {
                for (uint32_t i = 0; i < kPerProd; ++i) {
                    const slc_priority_t prio =
                        (i % 5u == 0u) ? SLC_PRIO_P0_EGRESS
                                       : ((i % 2u == 0u) ? SLC_PRIO_P1_COMPUTE : SLC_PRIO_P2_INGRESS);
                    const slc_lane_class_t lane =
                        (i % 3u == 0u) ? SLC_LANE_SLOW : SLC_LANE_FAST;
                    REQ_OK(slc_engine_post(eng, prio, lane, &inc_counter_fn, &done, nullptr));
                }
            });
        }
        for (auto& t : prods) {
            t.join();
        }
        expected_total += static_cast<uint64_t>(kProds) * kPerProd;
        wait_completed(eng, expected_total);
        REQ(done.load(std::memory_order_acquire) == expected_total);

        /* Phase C: Multi-producer post_node() burst */
        constexpr uint32_t kNodesPerProd = 256u;
        std::vector<slc_task_node_t> nodes(kProds * kNodesPerProd);
        for (auto& n : nodes) {
            REQ_OK(slc_task_node_init(&n, sizeof(slc_task_node_t)));
        }
        prods.clear();
        for (int p = 0; p < kProds; ++p) {
            prods.emplace_back([&, p]() {
                const size_t base = static_cast<size_t>(p) * kNodesPerProd;
                for (uint32_t i = 0; i < kNodesPerProd; ++i) {
                    REQ_OK(slc_engine_post_node(eng, &nodes[base + i],
                                                SLC_PRIO_P1_COMPUTE, SLC_LANE_FAST,
                                                &inc_counter_fn, &done, nullptr));
                }
            });
        }
        for (auto& t : prods) {
            t.join();
        }
        expected_total += static_cast<uint64_t>(kProds) * kNodesPerProd;
        wait_completed(eng, expected_total);
        REQ(done.load(std::memory_order_acquire) == expected_total);

        const auto st = get_stats(eng);
        REQ(st.queued_p0 == 0u);
        REQ(st.queued_p1_fast == 0u);
        REQ(st.queued_p1_slow == 0u);
        REQ(st.queued_p2_fast == 0u);
        REQ(st.queued_p2_slow == 0u);
        REQ(st.active_tasks == 0u);
        REQ(st.completed_tasks == expected_total);

        REQ_OK(slc_engine_destroy(eng, 5000u));
    }
    std::printf("[PASS] test_zero_lost_wakeups_and_overflow\n");
}

/* --------------------------------------------------------------------------
 * Test 3: Exact 1-Queue Stat Accounting across all 5 queues
 * -------------------------------------------------------------------------- */
struct BarrierCtx {
    std::mutex              mu;
    std::condition_variable cv;
    uint32_t                arrived = 0;
    bool                    release = false;
};

void barrier_fn(uint32_t, void*, void* raw) {
    auto* b = static_cast<BarrierCtx*>(raw);
    std::unique_lock<std::mutex> lk(b->mu);
    ++b->arrived;
    b->cv.notify_all();
    b->cv.wait(lk, [&]() { return b->release; });
}

void test_exact_queue_stats() {
    constexpr uint32_t kWorkers = 2u;
    slc_engine_t eng = make_engine(kWorkers);
    BarrierCtx b{};
    for (uint32_t i = 0; i < kWorkers; ++i) {
        REQ_OK(slc_engine_post(eng, SLC_PRIO_P1_COMPUTE, SLC_LANE_FAST, &barrier_fn, &b, nullptr));
    }
    {
        std::unique_lock<std::mutex> lk(b.mu);
        b.cv.wait(lk, [&]() { return b.arrived == kWorkers; });
    }

    std::atomic<uint64_t> done{0u};
    for (int i = 0; i < 1; ++i) {
        REQ_OK(slc_engine_post(eng, SLC_PRIO_P0_EGRESS, SLC_LANE_FAST, &inc_counter_fn, &done, nullptr));
    }
    for (int i = 0; i < 2; ++i) {
        REQ_OK(slc_engine_post(eng, SLC_PRIO_P1_COMPUTE, SLC_LANE_FAST, &inc_counter_fn, &done, nullptr));
    }
    for (int i = 0; i < 3; ++i) {
        REQ_OK(slc_engine_post(eng, SLC_PRIO_P1_COMPUTE, SLC_LANE_SLOW, &inc_counter_fn, &done, nullptr));
    }
    for (int i = 0; i < 4; ++i) {
        REQ_OK(slc_engine_post(eng, SLC_PRIO_P2_INGRESS, SLC_LANE_FAST, &inc_counter_fn, &done, nullptr));
    }
    for (int i = 0; i < 5; ++i) {
        REQ_OK(slc_engine_post(eng, SLC_PRIO_P2_INGRESS, SLC_LANE_SLOW, &inc_counter_fn, &done, nullptr));
    }

    const auto mid = get_stats(eng);
    REQ(mid.queued_p0 == 1u);
    REQ(mid.queued_p1_fast == 2u);
    REQ(mid.queued_p1_slow == 3u);
    REQ(mid.queued_p2_fast == 4u);
    REQ(mid.queued_p2_slow == 5u);
    REQ(mid.active_tasks == kWorkers + 15u);

    {
        std::lock_guard<std::mutex> lk(b.mu);
        b.release = true;
    }
    b.cv.notify_all();

    wait_completed(eng, kWorkers + 15u);
    REQ(done.load(std::memory_order_acquire) == 15u);
    const auto end = get_stats(eng);
    REQ(end.queued_p0 == 0u);
    REQ(end.queued_p1_fast == 0u);
    REQ(end.queued_p1_slow == 0u);
    REQ(end.queued_p2_fast == 0u);
    REQ(end.queued_p2_slow == 0u);
    REQ(end.active_tasks == 0u);
    REQ(end.completed_tasks == kWorkers + 15u);

    REQ_OK(slc_engine_destroy(eng, 5000u));
    std::printf("[PASS] test_exact_queue_stats\n");
}

/* --------------------------------------------------------------------------
 * Test 4: Group (grp != nullptr) Drained Ordering + Overflow Delete
 * Verifies --active_tasks_ happens-before grp->finish_task() Drained signal.
 * -------------------------------------------------------------------------- */
void test_group_drained_ordering() {
    slc_engine_t eng = make_engine(2u);
    slc_group_t grp = nullptr;
    REQ_OK(slc_group_create(eng, SLC_LANE_FAST, 0u, &grp));

    std::atomic<uint64_t> done{0u};
    constexpr uint32_t kTasks = 1200u; /* > kMaxCachedNodes=1024 */
    for (uint32_t i = 0; i < kTasks; ++i) {
        REQ_OK(slc_group_submit(grp, i, SLC_PRIO_P1_COMPUTE, nullptr, 0u,
                                &inc_counter_fn, &done, nullptr));
    }
    REQ_OK(slc_group_seal(grp));
    REQ_OK(slc_group_wait_sync(grp, nullptr, nullptr));
    REQ(done.load(std::memory_order_acquire) == kTasks);

    /* Immediately after Drained, active_tasks must already be 0! */
    const auto st = get_stats(eng);
    REQ(st.active_tasks == 0u);
    REQ(st.completed_tasks == kTasks);

    REQ_OK(slc_group_destroy(grp));
    REQ_OK(slc_engine_destroy(eng, 5000u));
    std::printf("[PASS] test_group_drained_ordering\n");
}

/* --------------------------------------------------------------------------
 * Test 5: Idle Worker Zero Busy-Wait Verification (pure blocking work_cv_.wait)
 * -------------------------------------------------------------------------- */
void test_idle_zero_busy_wait() {
#if !defined(_WIN32)
    slc_engine_t eng = make_engine(4u);
    std::atomic<uint64_t> done{0u};
    for (int i = 0; i < 16; ++i) {
        REQ_OK(slc_engine_post(eng, SLC_PRIO_P1_COMPUTE, SLC_LANE_FAST,
                               &inc_counter_fn, &done, nullptr));
    }
    wait_completed(eng, 16u);
    /* Give workers a moment to enter work_cv_.wait(mu_) */
    std::this_thread::sleep_for(std::chrono::milliseconds(10));

    struct rusage ru0{};
    struct rusage ru1{};
    REQ(getrusage(RUSAGE_SELF, &ru0) == 0);
    std::this_thread::sleep_for(std::chrono::milliseconds(100));
    REQ(getrusage(RUSAGE_SELF, &ru1) == 0);

    const auto to_us = [](const struct timeval& tv) -> int64_t {
        return static_cast<int64_t>(tv.tv_sec) * 1000000LL + static_cast<int64_t>(tv.tv_usec);
    };
    const int64_t cpu_us = (to_us(ru1.ru_utime) - to_us(ru0.ru_utime)) +
                           (to_us(ru1.ru_stime) - to_us(ru0.ru_stime));
    /* 4 spinning workers for 100ms would burn ~400,000 us; pure blocking should burn < 15,000 us
     * (generous bound for TSan/ASan instrumentation overhead). */
    REQ(cpu_us < 15000LL);

    REQ_OK(slc_engine_destroy(eng, 5000u));
    std::printf("[PASS] test_idle_zero_busy_wait (idle_cpu=%lld us over 100ms x 4w)\n",
                static_cast<long long>(cpu_us));
#else
    std::printf("[SKIP] test_idle_zero_busy_wait (skipped on Win32)\n");
#endif
}

/* --------------------------------------------------------------------------
 * Test 6: Deterministic TaskNode cache overflow (>kMaxCachedNodes=1024)
 *         verifying off-lock overflow_to_delete and defer_sleep_for_delete
 * -------------------------------------------------------------------------- */
struct GateBarrierCtx {
    std::atomic<bool> entered{false};
    std::atomic<bool> release{false};
};

void gate_barrier_fn(uint32_t, void*, void* arg) noexcept {
    auto* ctx = static_cast<GateBarrierCtx*>(arg);
    ctx->entered.store(true, std::memory_order_release);
    while (!ctx->release.load(std::memory_order_acquire)) {
        std::this_thread::yield();
    }
}

void test_node_cache_overflow_delete_offlock() {
    slc_engine_t eng = make_engine(1u);
    GateBarrierCtx gate;
    REQ_OK(slc_engine_post(eng, SLC_PRIO_P1_COMPUTE, SLC_LANE_FAST,
                           &gate_barrier_fn, &gate, nullptr));
    while (!gate.entered.load(std::memory_order_acquire)) {
        std::this_thread::yield();
    }
    constexpr uint64_t kBacklog = 1060u; /* > kMaxCachedNodes (1024) */
    std::atomic<uint64_t> done{0u};
    for (uint64_t i = 0; i < kBacklog; ++i) {
        REQ_OK(slc_engine_post(eng, SLC_PRIO_P1_COMPUTE, SLC_LANE_FAST,
                               &inc_counter_fn, &done, nullptr));
    }
    gate.release.store(true, std::memory_order_release);
    wait_completed(eng, kBacklog + 1u);
    REQ(done.load(std::memory_order_acquire) == kBacklog);
    REQ_OK(slc_engine_destroy(eng, 5000u));
    std::printf("[PASS] test_node_cache_overflow_delete_offlock (backlog=%llu)\n",
                static_cast<unsigned long long>(kBacklog));
}

/* --------------------------------------------------------------------------
 * Test 7: Group wait_sync -> immediate slc_engine_destroy(eng, 0) ordering
 * Verifies off-lock stat_active_tasks_.fetch_sub(seq_cst) happens-before
 * grp->finish_task() Drained signal, and deferred prev_pooled nodes are
 * recycled cleanly on worker exit without leaks or SLC_ERR_BUSY.
 * -------------------------------------------------------------------------- */
void test_group_wait_sync_then_zero_timeout_destroy() {
    constexpr int kRounds = 150;
    for (int round = 0; round < kRounds; ++round) {
        const uint32_t workers = static_cast<uint32_t>((round % 4) + 1);
        slc_engine_t eng = make_engine(workers);
        slc_group_t grp = nullptr;
        REQ_OK(slc_group_create(eng, SLC_LANE_FAST, 0u, &grp));

        const uint32_t ntasks = static_cast<uint32_t>((round % 16) + 1);
        std::atomic<uint64_t> done{0u};
        for (uint32_t i = 0; i < ntasks; ++i) {
            REQ_OK(slc_group_submit(grp, i, SLC_PRIO_P1_COMPUTE, nullptr, 0u,
                                    &inc_counter_fn, &done, nullptr));
        }
        REQ_OK(slc_group_seal(grp));
        REQ_OK(slc_group_wait_sync(grp, nullptr, nullptr));
        REQ(done.load(std::memory_order_acquire) == ntasks);

        const auto st = get_stats(eng);
        REQ(st.active_tasks == 0u);
        REQ(st.completed_tasks == ntasks);

        REQ_OK(slc_group_destroy(grp));
        /* Must succeed immediately with quiesce_timeout_ms == 0 */
        REQ_OK(slc_engine_destroy(eng, 0u));
    }
    std::printf("[PASS] test_group_wait_sync_then_zero_timeout_destroy (%d rounds)\n", kRounds);
}

/* --------------------------------------------------------------------------
 * Test 8: Off-lock grouped completion racing with request_close / mixed
 *         grouped + ungrouped concurrent stat_completed_tasks_ updates
 * -------------------------------------------------------------------------- */
void test_grouped_offlock_quiesce_and_mixed_stats() {
    constexpr int kRounds = 60;
    for (int round = 0; round < kRounds; ++round) {
        const uint32_t workers = static_cast<uint32_t>((round % 3) + 2);
        slc_engine_t eng = make_engine(workers);
        slc_group_t grp = nullptr;
        REQ_OK(slc_group_create(eng, SLC_LANE_FAST, 0u, &grp));

        constexpr uint32_t kGrouped = 128u;
        constexpr uint32_t kUngrouped = 128u;
        std::atomic<uint64_t> done_grp{0u};
        std::atomic<uint64_t> done_ungrp{0u};

        for (uint32_t i = 0; i < kGrouped; ++i) {
            REQ_OK(slc_group_submit(grp, i, SLC_PRIO_P1_COMPUTE, nullptr, 0u,
                                    &inc_counter_fn, &done_grp, nullptr));
            REQ_OK(slc_engine_post(eng, SLC_PRIO_P1_COMPUTE, SLC_LANE_FAST,
                                   &inc_counter_fn, &done_ungrp, nullptr));
        }
        REQ_OK(slc_group_seal(grp));
        if ((round % 2) == 0) {
            /* Exercise atomic_closing_ == true path on off-lock grouped completions */
            REQ_OK(slc_engine_request_close(eng));
        }
        REQ_OK(slc_group_wait_sync(grp, nullptr, nullptr));
        REQ_OK(slc_group_destroy(grp));

        wait_completed(eng, kGrouped + kUngrouped);
        const auto st = get_stats(eng);
        REQ(st.active_tasks == 0u);
        REQ(st.completed_tasks == kGrouped + kUngrouped);
        REQ(done_ungrp.load(std::memory_order_acquire) == kUngrouped);
        if ((round % 2) != 0) {
            REQ(done_grp.load(std::memory_order_acquire) == kGrouped);
        }
        REQ_OK(slc_engine_destroy(eng, 5000u));
    }
    std::printf("[PASS] test_grouped_offlock_quiesce_and_mixed_stats (%d rounds)\n", kRounds);
}

/* --------------------------------------------------------------------------
 * Test 9: Soft-deadline fast path & expired slow path in GroupCore::try_begin_task
 * Verifies:
 *   (a) Non-expired deadline uses lock-free cancel_snapshot_ fast path
 *   (b) Expired deadline enters locked check_deadline_locked() slow path and
 *       promotes SLC_ERR_TIMEOUT over an earlier SLC_ERR_CANCELLED reason.
 * -------------------------------------------------------------------------- */
void test_group_try_begin_task_soft_deadline() {
    /* (a) Non-expired soft deadline + cancel watermark fast path */
    {
        slc_engine_t eng = make_engine(1u);
        slc_group_t grp = nullptr;
        REQ_OK(slc_group_create(eng, SLC_LANE_FAST, 60000u, &grp));

        GateBarrierCtx gate;
        REQ_OK(slc_group_submit(grp, 0u, SLC_PRIO_P1_COMPUTE, nullptr, 0u,
                                &gate_barrier_fn, &gate, nullptr));
        while (!gate.entered.load(std::memory_order_acquire)) {
            std::this_thread::yield();
        }

        std::atomic<uint64_t> ran{0u};
        for (uint32_t ord = 1u; ord <= 10u; ++ord) {
            REQ_OK(slc_group_submit(grp, ord, SLC_PRIO_P1_COMPUTE, nullptr, 0u,
                                    &inc_counter_fn, &ran, nullptr));
        }
        REQ_OK(slc_group_request_cancel(grp, 6u, SLC_ERR_CANCELLED));
        gate.release.store(true, std::memory_order_release);

        REQ_OK(slc_group_seal(grp));
        REQ_OK(slc_group_wait_sync(grp, nullptr, nullptr));
        /* Ordinals 1..5 run; ordinals 6..10 skipped by lock-free cancel_snapshot_ */
        REQ(ran.load(std::memory_order_acquire) == 5u);

        uint32_t err_ord = 0u;
        slc_err_t err_code = SLC_OK;
        REQ_OK(slc_group_min_error(grp, &err_ord, &err_code));
        REQ(err_code == SLC_ERR_CANCELLED);
        REQ(err_ord == 6u);

        REQ_OK(slc_group_destroy(grp));
        REQ_OK(slc_engine_destroy(eng, 0u));
    }

    /* (b) Expired soft deadline promotes SLC_ERR_TIMEOUT over earlier SLC_ERR_CANCELLED */
    {
        slc_engine_t eng = make_engine(1u);
        slc_group_t grp = nullptr;
        REQ_OK(slc_group_create(eng, SLC_LANE_FAST, 30u, &grp));

        GateBarrierCtx gate;
        REQ_OK(slc_group_submit(grp, 0u, SLC_PRIO_P1_COMPUTE, nullptr, 0u,
                                &gate_barrier_fn, &gate, nullptr));
        while (!gate.entered.load(std::memory_order_acquire)) {
            std::this_thread::yield();
        }

        std::atomic<uint64_t> ran{0u};
        REQ_OK(slc_group_submit(grp, 1u, SLC_PRIO_P1_COMPUTE, nullptr, 0u,
                                &inc_counter_fn, &ran, nullptr));
        REQ_OK(slc_group_submit(grp, 6u, SLC_PRIO_P1_COMPUTE, nullptr, 0u,
                                &inc_counter_fn, &ran, nullptr));
        /* Earlier partial cancel at ordinal 5 before deadline expires */
        REQ_OK(slc_group_request_cancel(grp, 5u, SLC_ERR_CANCELLED));

        /* Wait until soft deadline expires before releasing ordinal 0 */
        std::this_thread::sleep_for(std::chrono::milliseconds(60));
        gate.release.store(true, std::memory_order_release);

        REQ_OK(slc_group_seal(grp));
        REQ_OK(slc_group_wait_sync(grp, nullptr, nullptr));
        /* Ordinal 1 must also be skipped because expired deadline promotes cancel from ordinal 0 */
        REQ(ran.load(std::memory_order_acquire) == 0u);

        uint32_t err_ord = 999u;
        slc_err_t err_code = SLC_OK;
        REQ_OK(slc_group_min_error(grp, &err_ord, &err_code));
        REQ(err_code == SLC_ERR_TIMEOUT);
        REQ(err_ord == 0u);

        REQ_OK(slc_group_destroy(grp));
        REQ_OK(slc_engine_destroy(eng, 0u));
    }
    std::printf("[PASS] test_group_try_begin_task_soft_deadline\n");
}

/* --------------------------------------------------------------------------
 * Test 10: Grouped task cache-overflow node recycling (>kMaxCachedNodes=1024)
 * Exercises deferred prev_pooled recycling into free_nodes_ and off-lock
 * overflow_to_delete + defer_sleep_for_delete on the grouped path.
 * -------------------------------------------------------------------------- */
void test_grouped_node_cache_overflow_recycle() {
    slc_engine_t eng = make_engine(1u);
    slc_group_t grp = nullptr;
    REQ_OK(slc_group_create(eng, SLC_LANE_FAST, 0u, &grp));

    GateBarrierCtx gate;
    REQ_OK(slc_group_submit(grp, 0u, SLC_PRIO_P1_COMPUTE, nullptr, 0u,
                            &gate_barrier_fn, &gate, nullptr));
    while (!gate.entered.load(std::memory_order_acquire)) {
        std::this_thread::yield();
    }

    constexpr uint32_t kBacklog = 1060u; /* > kMaxCachedNodes (1024) */
    std::atomic<uint64_t> done{0u};
    for (uint32_t i = 1u; i <= kBacklog; ++i) {
        REQ_OK(slc_group_submit(grp, i, SLC_PRIO_P1_COMPUTE, nullptr, 0u,
                                &inc_counter_fn, &done, nullptr));
    }
    gate.release.store(true, std::memory_order_release);

    REQ_OK(slc_group_seal(grp));
    REQ_OK(slc_group_wait_sync(grp, nullptr, nullptr));
    REQ(done.load(std::memory_order_acquire) == kBacklog);

    const auto st = get_stats(eng);
    REQ(st.active_tasks == 0u);
    REQ(st.completed_tasks == static_cast<uint64_t>(kBacklog) + 1u);

    REQ_OK(slc_group_destroy(grp));
    REQ_OK(slc_engine_destroy(eng, 0u));
    std::printf("[PASS] test_grouped_node_cache_overflow_recycle (backlog=%u)\n", kBacklog);
}

} // namespace

int main() {
    test_quiesce_tracked_op_chaos();
    test_zero_lost_wakeups_and_overflow();
    test_exact_queue_stats();
    test_group_drained_ordering();
    test_idle_zero_busy_wait();
    test_node_cache_overflow_delete_offlock();
    test_group_wait_sync_then_zero_timeout_destroy();
    test_grouped_offlock_quiesce_and_mixed_stats();
    test_group_try_begin_task_soft_deadline();
    test_grouped_node_cache_overflow_recycle();
    std::printf("ALL test_v07_opt3_engine_wakeup PASSED\n");
    return 0;
}
