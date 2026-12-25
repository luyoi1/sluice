/*
 * C++17 (-fno-exceptions -fno-rtti, SLUICE_CXX_FORBID_HEAP_ALLOC=1) unit & zero-alloc test
 * for SLUICE_1.9 (v1.1.0) C++ wrappers:
 *   - OrderedCommitter::watch_window_ex / cancel_window_watch / complete_batch (0 heap alloc)
 *   - CompletionQueue::close_and_quiesce
 *   - GateConfig::max_cancel_groups / LaneConfig::max_cancel_groups
 *   - Engine::post_batch (all-intrusive 0 heap alloc)
 */

#include <sluice/cxx.hpp>

#include <atomic>
#include <chrono>
#include <cstdint>
#include <cstdio>
#include <cstdlib>
#include <thread>

extern "C" {
uint64_t sluice_test_malloc_calls() noexcept;
uint64_t sluice_test_free_calls() noexcept;
}

using namespace sluice::cxx;

#define CXX19_CHECK(cond)                                                     \
    do {                                                                      \
        if (!(cond)) {                                                        \
            std::fprintf(stderr, "test_v110_cxx_sluice_1_9 FAILED %s:%d: %s\n", \
                         __FILE__, __LINE__, #cond);                          \
            std::abort();                                                     \
        }                                                                     \
    } while (0)

static slc_err_t cxx_sink64(uint64_t ord, void* /*art*/, void* ctx) noexcept {
    auto* next_ord = static_cast<uint64_t*>(ctx);
    CXX19_CHECK(ord == *next_ord);
    ++(*next_ord);
    return SLC_OK;
}

static void cxx_batch_work(uint32_t /*slot_id*/, void* /*slot_ws*/, void* ctx) noexcept {
    static_cast<std::atomic<uint32_t>*>(ctx)->fetch_add(1u, std::memory_order_release);
}

static void test_committer_cxx_zero_alloc(Engine& eng) noexcept {
    auto cq_r = CompletionQueue::create();
    CXX19_CHECK(cq_r.has_value());
    auto cq = std::move(*cq_r);

    uint64_t committed = 0u;
    CommitterConfig cfg{};
    cfg.total_items = 0u;
    cfg.max_reorder_window = 4u;
    cfg.drain_mode = CommitterDrainMode::manual_pull;
    cfg.max_window_watches = 0u; // default 16 inline slots (0 extra heap alloc)

    auto comm_r = OrderedCommitter::create_ex(eng, cfg, &cxx_sink64, nullptr, &committed);
    CXX19_CHECK(comm_r.has_value());
    auto comm = std::move(*comm_r);

    CqNode nodes[4];

    /* Warm up main-thread TLS (Darwin lazy TLV allocates once on first access). */
    (void)slc_thread_context_flags();

    /* Hot-path zero heap allocation verification for watch_window_ex + cancel + complete_batch */
    const uint64_t m0 = sluice_test_malloc_calls();
    const uint64_t f0 = sluice_test_free_calls();
    auto w0 = comm.watch_window_ex(4u, cq, nodes[0], nullptr, 10u);
    CXX19_CHECK(w0.has_value() && !w0->ready_now && w0->token != 0u);
    auto w1 = comm.watch_window_ex(kCommitterWatchNextAdvance, cq, nodes[1], nullptr, 20u);
    CXX19_CHECK(w1.has_value() && !w1->ready_now && w1->token != 0u);
    auto w2 = comm.watch_window_ex(5u, cq, nodes[2], nullptr, 30u);
    CXX19_CHECK(w2.has_value() && !w2->ready_now && w2->token != 0u);

    auto c2 = comm.cancel_window_watch(w2->token);
    CXX19_CHECK(c2.has_value() && *c2 == true);
    /* Stale cancel is idempotent false */
    auto c2_again = comm.cancel_window_watch(w2->token);
    CXX19_CHECK(c2_again.has_value() && *c2_again == false);

    slc_committer_batch_item_t batch[4] = {
        {3u, nullptr},
        {2u, nullptr},
        {1u, nullptr},
        {0u, nullptr},
    };
    std::size_t submitted = 0u;
    CXX19_CHECK(comm.complete_batch(Span<const slc_committer_batch_item_t>(batch, 4u), submitted).has_value());
    CXX19_CHECK(submitted == 4u);

    auto dr = comm.drain_ready(1u);
    CXX19_CHECK(dr.status.has_value() && dr.drained == 1u);

    CqEvent evs[4];
    auto cq_res = cq.drain(Span<CqEvent>(evs, 4u));
    CXX19_CHECK(cq_res.size() == 2u);
    CXX19_CHECK(sluice_test_malloc_calls() == m0);
    CXX19_CHECK(sluice_test_free_calls() == f0);

    /* Drain remaining 3 items, finish, and quiesce CQ */
    auto dr2 = comm.drain_ready(4u);
    CXX19_CHECK(dr2.status.has_value() && dr2.drained == 3u && committed == 4u);
    CXX19_CHECK(comm.finish(4u).has_value());
    CXX19_CHECK(comm.close().has_value());

    uint64_t active = 99u;
    CXX19_CHECK(cq.close_and_quiesce(&active).has_value());
    CXX19_CHECK(active == 0u);
    CXX19_CHECK(cq.destroy().has_value());

    /* Heap-allocated watch slots (> 16) */
    CommitterConfig cfg_big{};
    cfg_big.total_items = 0u;
    cfg_big.max_reorder_window = 2u;
    cfg_big.drain_mode = CommitterDrainMode::manual_pull;
    cfg_big.max_window_watches = 32u;
    auto comm_big_r = OrderedCommitter::create_ex(eng, cfg_big, &cxx_sink64, nullptr, &committed);
    CXX19_CHECK(comm_big_r.has_value());
    CXX19_CHECK(comm_big_r->close().has_value());
}

static void test_gate_lane_max_cancel_groups(Engine& eng) noexcept {
    GateConfig gcfg{};
    gcfg.total_bytes = 8192;
    gcfg.max_cancel_groups = 64u;
    auto gate_r = ByteGate::create_ex(eng, gcfg);
    CXX19_CHECK(gate_r.has_value());
    CXX19_CHECK(gate_r->close().has_value());

    LaneConfig lcfg{};
    lcfg.capacity_k = 2u;
    lcfg.max_cancel_groups = 64u;
    auto lane_r = ResourceLane::create_ex(eng, lcfg);
    CXX19_CHECK(lane_r.has_value());
    CXX19_CHECK(lane_r->close().has_value());
}

static void test_engine_post_batch_zero_alloc(Engine& eng) noexcept {
    slc_task_node_t nodes[8];
    for (int i = 0; i < 8; ++i) {
        CXX19_CHECK(slc_task_node_init(&nodes[i], sizeof(nodes[i])) == SLC_OK);
    }
    std::atomic<uint32_t> done{0u};
    slc_engine_batch_item_t items[8]{};
    for (int i = 0; i < 8; ++i) {
        items[i].node_or_null = &nodes[i];
        items[i].fn = &cxx_batch_work;
        items[i].task_ctx = &done;
        items[i].prio = SLC_PRIO_P1_COMPUTE;
        items[i].lane_cls = SLC_LANE_FAST;
    }

    const uint64_t m0 = sluice_test_malloc_calls();
    const uint64_t f0 = sluice_test_free_calls();
    std::size_t submitted = 0u;
    CXX19_CHECK(eng.post_batch(Span<const slc_engine_batch_item_t>(items, 8u), submitted).has_value());
    CXX19_CHECK(submitted == 8u);
    CXX19_CHECK(sluice_test_malloc_calls() == m0);
    CXX19_CHECK(sluice_test_free_calls() == f0);

    while (done.load(std::memory_order_acquire) < 8u) {
    }
}

/*
 * Regression for O(1) active-list + boundary-pruned take_triggered_watches_locked():
 * Register 4096 watches, cancel 0..4094 leaving only high slot 4095 active at target=9999,
 * then execute 10,000 submit+drain commits and verify O(1) parity vs max_window_watches=16.
 */
static CqNode g_watch_nodes_4096[4096];
static slc_window_watch_token_t g_watch_tokens_4096[4096];

static int64_t bench_high_slot_watches(Engine& eng, uint32_t max_watches) noexcept {
    constexpr uint64_t kTotalCommits = 10000u;
    constexpr uint64_t kTargetOrd = 9999u;
    constexpr uint32_t kWindow = 4u;

    auto cq_r = CompletionQueue::create();
    CXX19_CHECK(cq_r.has_value());
    auto cq = std::move(*cq_r);

    uint64_t committed = 0u;
    CommitterConfig cfg{};
    cfg.total_items = 0u;
    cfg.max_reorder_window = kWindow;
    cfg.drain_mode = CommitterDrainMode::manual_pull;
    cfg.max_window_watches = max_watches;

    auto comm_r = OrderedCommitter::create_ex(eng, cfg, &cxx_sink64, nullptr, &committed);
    CXX19_CHECK(comm_r.has_value());
    auto comm = std::move(*comm_r);

    /* Occupy all slots 0..max_watches-1, then cancel 0..max_watches-2 leaving ONLY the highest slot active */
    for (uint32_t i = 0u; i < max_watches; ++i) {
        auto w = comm.watch_window_ex(kTargetOrd, cq, g_watch_nodes_4096[i], nullptr,
                                      static_cast<uint64_t>(i + 1u));
        CXX19_CHECK(w.has_value() && !w->ready_now && w->token != 0u);
        g_watch_tokens_4096[i] = w->token;
    }
    for (uint32_t i = 0u; i + 1u < max_watches; ++i) {
        auto c = comm.cancel_window_watch(g_watch_tokens_4096[i]);
        CXX19_CHECK(c.has_value() && *c == true);
    }

    const auto t0 = std::chrono::steady_clock::now();
    for (uint64_t ord = 0u; ord < kTotalCommits; ++ord) {
        CXX19_CHECK(comm.try_submit(ord, nullptr).has_value());
        auto dr = comm.drain_ready(1u);
        CXX19_CHECK(dr.status.has_value() && dr.drained == 1u);
    }
    const auto t1 = std::chrono::steady_clock::now();

    CXX19_CHECK(committed == kTotalCommits);

    /* The lone high-slot watch at target=9999 must have fired exactly once */
    CqEvent evs[4];
    auto cq_res = cq.drain(Span<CqEvent>(evs, 4u));
    CXX19_CHECK(cq_res.size() == 1u);
    CXX19_CHECK(evs[0].kind() == CqEventKind::committer_window);
    CXX19_CHECK(evs[0].ok());
    CXX19_CHECK(evs[0].user_tag() == static_cast<uint64_t>(max_watches));

    CXX19_CHECK(comm.finish(kTotalCommits).has_value());
    CXX19_CHECK(comm.close().has_value());
    uint64_t active = 99u;
    CXX19_CHECK(cq.close_and_quiesce(&active).has_value());
    CXX19_CHECK(active == 0u);
    CXX19_CHECK(cq.destroy().has_value());

    return std::chrono::duration_cast<std::chrono::nanoseconds>(t1 - t0).count();
}

static void test_committer_4096_watch_perf_regression(Engine& eng) noexcept {
    /* Warmup + measure 16 vs 4096 */
    (void)bench_high_slot_watches(eng, 16u);
    const int64_t ns_16 = bench_high_slot_watches(eng, 16u);
    const int64_t ns_4096 = bench_high_slot_watches(eng, 4096u);
    std::printf("[v1.1.1] 10k commits high-slot watch: cap=16 -> %.2f ms, cap=4096 -> %.2f ms (ratio=%.2fx)\n",
                static_cast<double>(ns_16) / 1e6,
                static_cast<double>(ns_4096) / 1e6,
                (ns_16 > 0) ? (static_cast<double>(ns_4096) / static_cast<double>(ns_16)) : 1.0);
    /* O(4096) linear scan would be >50x-200x slower; O(1) active-list pruning stays same order of magnitude. */
    const int64_t budget_ns = (ns_16 * 12 > 500000000LL) ? (ns_16 * 12) : 500000000LL;
    CXX19_CHECK(ns_4096 <= budget_ns);
}

/*
 * Lock-free tracked_state_ / pending_timer_state_ + EngineCore::destroy() Phase 1 Quiesce chaos test:
 * 4 threads anchor Phase 1 Quiesce via track_op_begin(), then race track_op_begin/clone/end and
 * slc_timer_arm_op/cancel against concurrent slc_engine_destroy() across multiple rounds.
 */
static void chaos_timer_cb(void* ctx, slc_err_t /*ec*/, uint64_t /*tag*/) noexcept {
    static_cast<std::atomic<int>*>(ctx)->store(1, std::memory_order_release);
}

static void test_lockfree_quiesce_chaos() noexcept {
    constexpr int kRounds = 20;
    constexpr int kChaosThreads = 4;

    for (int round = 0; round < kRounds; ++round) {
        slc_engine_options_t eopts{};
        CXX19_CHECK(slc_engine_options_init(&eopts, sizeof(eopts)) == SLC_OK);
        eopts.compute_threads = 2u;
        slc_engine_t eng = nullptr;
        CXX19_CHECK(slc_engine_create(&eopts, &eng) == SLC_OK);

        std::atomic<int> anchored{0};
        std::atomic<bool> go_destroy{false};
        std::atomic<slc_err_t> destroy_rc{SLC_ERR_INTERNAL};

        std::thread workers[kChaosThreads];
        for (int tid = 0; tid < kChaosThreads; ++tid) {
            workers[tid] = std::thread([eng, tid, &anchored, &go_destroy]() noexcept {
                /* Pin Phase 1 Quiesce so eng remains valid until this thread releases its anchor. */
                CXX19_CHECK(slc_engine_track_op_begin(eng) == SLC_OK);
                anchored.fetch_add(1, std::memory_order_release);
                while (!go_destroy.load(std::memory_order_acquire)) {
                    std::this_thread::yield();
                }

                if ((tid & 1) == 0) {
                    /* Hammer lock-free track_op_begin / track_op_clone / track_op_end */
                    for (int iter = 0; iter < 512; ++iter) {
                        const slc_err_t brc = slc_engine_track_op_begin(eng);
                        if (brc == SLC_OK) {
                            if ((iter & 3) == 0) {
                                CXX19_CHECK(slc_engine_track_op_clone(eng) == SLC_OK);
                                CXX19_CHECK(slc_engine_track_op_end(eng) == SLC_OK);
                            }
                            CXX19_CHECK(slc_engine_track_op_end(eng) == SLC_OK);
                        } else {
                            CXX19_CHECK(brc == SLC_ERR_ENGINE_CLOSING);
                            /* Clone while anchor is still held MUST still succeed! */
                            CXX19_CHECK(slc_engine_track_op_clone(eng) == SLC_OK);
                            CXX19_CHECK(slc_engine_track_op_end(eng) == SLC_OK);
                            break;
                        }
                    }
                } else {
                    /* Hammer lock-free timer_arm_op + on_timer_op_retired / cancel */
                    for (int iter = 0; iter < 128; ++iter) {
                        slc_op_storage_t st{};
                        slc_op_t op = nullptr;
                        std::atomic<int> fired{0};
                        const uint64_t delay_ms = ((iter & 1) == 0) ? 0u : 60000u;
                        const slc_err_t trc = slc_timer_arm_op(
                            eng, delay_ms, SLC_TIMER_ARM_RELATIVE_MS, nullptr,
                            &st, &chaos_timer_cb, &fired, &op);
                        if (trc == SLC_PENDING) {
                            if (delay_ms > 0u) {
                                if (!slc_op_cancel(op)) {
                                    while (fired.load(std::memory_order_acquire) == 0) {
                                        std::this_thread::yield();
                                    }
                                }
                            } else {
                                while (fired.load(std::memory_order_acquire) == 0) {
                                    std::this_thread::yield();
                                }
                            }
                        } else {
                            if (trc != SLC_ERR_ENGINE_CLOSING) {
                                std::fprintf(stderr,
                                             "test_v110_cxx_sluice_1_9 FAILED %s:%d: expected "
                                             "SLC_ERR_ENGINE_CLOSING, got trc=%d (&st=%p, mod8=%zu)\n",
                                             __FILE__, __LINE__, static_cast<int>(trc),
                                             static_cast<const void*>(&st),
                                             static_cast<std::size_t>(
                                                 reinterpret_cast<std::uintptr_t>(&st) % 8u));
                                std::abort();
                            }
                            break;
                        }
                    }
                }

                /* Release anchor; last thread wakes destroyer out of Phase 1 Quiesce. */
                CXX19_CHECK(slc_engine_track_op_end(eng) == SLC_OK);
            });
        }

        while (anchored.load(std::memory_order_acquire) < kChaosThreads) {
            std::this_thread::yield();
        }
        std::thread destroyer([eng, &destroy_rc]() noexcept {
            destroy_rc.store(slc_engine_destroy(eng, 10000u), std::memory_order_release);
        });
        go_destroy.store(true, std::memory_order_release);

        for (int tid = 0; tid < kChaosThreads; ++tid) {
            workers[tid].join();
        }
        destroyer.join();
        CXX19_CHECK(destroy_rc.load(std::memory_order_acquire) == SLC_OK);
    }
    std::printf("[v1.1.1] lock-free track_op/timer_arm_op + destroy Phase 1 Quiesce chaos (%d rounds) PASSED\n",
                kRounds);
}

int main() {
    EngineConfig ecfg{};
    ecfg.compute_threads = 2u;
    auto eng_r = Engine::create(ecfg);
    CXX19_CHECK(eng_r.has_value());
    auto eng = std::move(*eng_r);

    test_committer_cxx_zero_alloc(eng);
    test_gate_lane_max_cancel_groups(eng);
    test_engine_post_batch_zero_alloc(eng);
    test_committer_4096_watch_perf_regression(eng);

    CXX19_CHECK(eng.request_close().has_value());
    CXX19_CHECK(eng.close().has_value());

    test_lockfree_quiesce_chaos();

    std::printf("test_v110_cxx_sluice_1_9 PASSED\n");
    return 0;
}
