// High-concurrency ASan + UBSan + TSan chaos suite for v0.5.0 Wave A (Issue #23)
// Covers all 8+ scenarios from CXX_CORO_SPEC.md §10.4 #6 plus R3 patches A1-A9 / F1-F7.

#include <atomic>
#include <chrono>
#include <cstdint>
#include <cstdio>
#include <cstdlib>
#include <thread>
#include <vector>

// Inject optional synchronization barrier hooks before including coro.hpp!
namespace sluice_coro_chaos_hooks {
inline std::atomic<bool> g_enable_sync_wait_barrier{false};
inline std::atomic<int>  g_sync_wait_entered_hook{0};
inline std::atomic<int>  g_sync_wait_release_hook{0};

inline std::atomic<bool> g_enable_launch_barrier{false};
inline std::atomic<int>  g_launch_entered_hook{0};
inline std::atomic<int>  g_launch_release_hook{0};

inline std::atomic<bool> g_enable_pruned_b_barrier{false};
inline std::atomic<int>  g_pruned_b_entered{0};
inline std::atomic<int>  g_pruned_b_release{0};
inline std::atomic<int>  g_pruned_a_released{0};
inline std::atomic<int>  g_pruned_b_hit_prev_one{0};
inline std::atomic<int>  g_op_armed_count{0};

inline void after_sync_wait_done() noexcept {
    if (g_enable_sync_wait_barrier.load(std::memory_order_acquire)) {
        g_sync_wait_entered_hook.fetch_add(1, std::memory_order_release);
        while (g_sync_wait_release_hook.load(std::memory_order_acquire) == 0) {
            std::this_thread::yield();
        }
    }
}

inline void after_launch_resume() noexcept {
    if (g_enable_launch_barrier.load(std::memory_order_acquire)) {
        g_launch_entered_hook.fetch_add(1, std::memory_order_release);
        while (g_launch_release_hook.load(std::memory_order_acquire) == 0) {
            std::this_thread::yield();
        }
    }
}

inline void before_pruned_b_release() noexcept {
    if (g_enable_pruned_b_barrier.load(std::memory_order_acquire)) {
        g_pruned_b_entered.fetch_add(1, std::memory_order_release);
        while (g_pruned_b_release.load(std::memory_order_acquire) == 0) {
            std::this_thread::yield();
        }
    }
}

inline void on_pruned_a_release() noexcept {
    g_pruned_a_released.fetch_add(1, std::memory_order_release);
}

inline void after_pruned_b_release(uint32_t prev) noexcept {
    if (prev == 1u) {
        g_pruned_b_hit_prev_one.fetch_add(1, std::memory_order_release);
    }
}

inline void after_op_armed() noexcept {
    g_op_armed_count.fetch_add(1, std::memory_order_release);
}
} // namespace sluice_coro_chaos_hooks

#define SLUICE_CORO_TEST_AFTER_SYNC_WAIT_DONE() ::sluice_coro_chaos_hooks::after_sync_wait_done()
#define SLUICE_CORO_TEST_AFTER_LAUNCH_RESUME()  ::sluice_coro_chaos_hooks::after_launch_resume()
#define SLUICE_CORO_TEST_BEFORE_PRUNED_B_RELEASE() ::sluice_coro_chaos_hooks::before_pruned_b_release()
#define SLUICE_CORO_TEST_ON_PRUNED_A_RELEASE() ::sluice_coro_chaos_hooks::on_pruned_a_release()
#define SLUICE_CORO_TEST_AFTER_PRUNED_B_RELEASE(prev_val) \
    ::sluice_coro_chaos_hooks::after_pruned_b_release(prev_val)
#define SLUICE_CORO_TEST_AFTER_OP_ARMED() ::sluice_coro_chaos_hooks::after_op_armed()

#include <sluice/cxx/coro.hpp>

using namespace sluice::cxx;
using namespace sluice::cxx::coro;

#define CHECK(cond)                                                               \
    do {                                                                          \
        if (!(cond)) {                                                            \
            std::fprintf(stderr, "CHAOS CHECK FAILED %s:%d: %s\n",                \
                         __FILE__, __LINE__, #cond);                              \
            std::abort();                                                         \
        }                                                                         \
    } while (0)

namespace {

#if defined(__SANITIZE_THREAD__) || defined(__SANITIZE_ADDRESS__)
constexpr int kScale = 1;
#else
constexpr int kScale = 2;
#endif

// ============================================================================
// Scenario 1: CancelSource vs ByteGate::release race (Engine + CQ)
// ============================================================================
static void scenario_1_cancel_vs_release() {
    auto eng_r = Engine::create({.compute_threads = 3});
    CHECK(eng_r.has_value());
    Engine eng = std::move(*eng_r);

    auto gate_r = ByteGate::create_ex(eng, {.total_bytes = 256, .prealloc_lease_slots = 64});
    CHECK(gate_r.has_value());
    ByteGate gate = std::move(*gate_r);

    CoroCqDispatcher disp;
    CHECK(disp.init().has_value());

    const int iters = 120 * kScale;
    for (int i = 0; i < iters; ++i) {
        auto blocker = gate.try_acquire(LaneClass::fast, 256);
        CHECK(blocker.has_value());
        CancelSource cs;
        const bool use_cq = (i & 1) != 0;

        auto coro_fn = [&]() -> ExpectedTask<int, Error> {
            if (use_cq) {
                auto l = co_await coro::acquire(gate, LaneClass::fast, 128, disp, OpAttrs{}, cs.token());
                co_return l.has_value() ? 1 : 0;
            } else {
                auto l = co_await coro::acquire(
                    gate, LaneClass::fast, 128, EngineScheduler(eng), OpAttrs{}, cs.token());
                co_return l.has_value() ? 1 : 0;
            }
        };
        auto coro = coro_fn();

        std::thread racer([&]() {
            if ((i & 2) != 0) {
                (void)cs.request_cancel(Error::cancelled);
                (void)blocker->reset();
            } else {
                (void)blocker->reset();
                (void)cs.request_cancel(Error::cancelled);
            }
        });

        auto res = use_cq ? coro::sync_wait(eng, std::move(coro), disp)
                          : coro::sync_wait(eng, std::move(coro));
        racer.join();
        CHECK(res.has_value() && (*res == 0 || *res == 1));
    }

    CHECK(disp.shutdown().has_value());
}

// ============================================================================
// Scenario 2a-2f: CoroCqDispatcher chaos (deferred, external poke, cleanup_rec_,
//                 reentrant shutdown busy, fast-path closing reject, 65-event MORE)
// ============================================================================
static void scenario_2_cq_dispatcher_chaos() {
    auto eng_r = Engine::create({.compute_threads = 3});
    CHECK(eng_r.has_value());
    Engine eng = std::move(*eng_r);

    auto gate_r = ByteGate::create_ex(eng, {.total_bytes = 256, .prealloc_lease_slots = 64});
    CHECK(gate_r.has_value());
    ByteGate gate = std::move(*gate_r);

    // 2a & 2b: External CQ + late poke_node_ reclaim + concurrent deferred enqueue
    for (int i = 0; i < 40 * kScale; ++i) {
        CompletionQueue ext_cq = std::move(*CompletionQueue::create(CqConfig{}));
        CoroCqDispatcher disp;
        CHECK(disp.bind_external(ext_cq.ref()).has_value());

        std::atomic<int> done{0};
        CoroCqRecord rec{};
        rec.dispatch_fn = [](CoroCqRecord*, const slc_cq_event_t*) noexcept {};

        // Acquire a user ref on producer thread, push deferred while consumer drains & shuts down
        CHECK(disp.try_acquire_user());
        std::thread prod([&]() {
            disp.enqueue_deferred(&rec);
            disp.release_user();
            done.store(1, std::memory_order_release);
        });

        while (done.load(std::memory_order_acquire) == 0) {
            (void)disp.drain_once();
            std::this_thread::yield();
        }
        prod.join();
        CHECK(disp.shutdown().has_value());
        CHECK(ext_cq.close().has_value());
        CHECK(ext_cq.destroy().has_value());
    }

    // 2c: Multi-child pruned cleanup_rec_ borrowing parent_cq_usage_ + A3 barrier!
    {
        auto eng1 = std::move(*Engine::create({.compute_threads = 1}));
        CoroCqDispatcher disp;
        CHECK(disp.init().has_value());
        for (int iter = 0; iter < 15 * kScale; ++iter) {
            auto grp = std::move(*TaskGroup::create(eng1, LaneClass::fast));

            auto make_canceller = [&]() -> StatusTask {
                // On 1-worker engine, sleep briefly so children 1..3 are queued, then prune >= 1!
                std::this_thread::sleep_for(std::chrono::milliseconds(2));
                (void)grp.request_cancel(1u, Error::cancelled);
                co_return Status::ok();
            };
            auto make_child = [&]() -> StatusTask {
                co_return Status::ok();
            };

            // P2-M4: Dedicated A3 deterministic barrier on first 4 iterations (2 WhenAllAwaiter +
            // 2 CoroScope). Hold eng1's sole worker busy so child 0 stays queued in `grp`, let
            // parent suspend (remaining_ == 2), then cancel from external thread so pruned
            // launch_destroy_ctx pauses at before_pruned_b_release() while CQ consumer runs
            // cleanup A (2 -> 1). Releasing Unit B then deterministically hits global final 1 -> 0!
            const bool use_a3_barrier = (iter < 4);
            const bool use_scope_path = (iter == 2 || iter == 3);
            std::atomic<bool> a3_watchdog_expired{false};
            if (use_a3_barrier) {
                sluice_coro_chaos_hooks::g_pruned_b_entered.store(0, std::memory_order_relaxed);
                sluice_coro_chaos_hooks::g_pruned_b_release.store(0, std::memory_order_relaxed);
                sluice_coro_chaos_hooks::g_pruned_a_released.store(0, std::memory_order_relaxed);
                sluice_coro_chaos_hooks::g_pruned_b_hit_prev_one.store(0, std::memory_order_relaxed);
                sluice_coro_chaos_hooks::g_enable_pruned_b_barrier.store(true, std::memory_order_release);

                std::atomic<int> worker_pinned{0};
                std::atomic<int> release_worker{0};
                TaskNode pin_node;
                struct PinCtx {
                    std::atomic<int>* pinned;
                    std::atomic<int>* release;
                } pin_ctx{&worker_pinned, &release_worker};
                auto pin_fn = +[](uint32_t, void*, void* c) noexcept {
                    auto* pc = static_cast<PinCtx*>(c);
                    pc->pinned->store(1, std::memory_order_release);
                    while (pc->release->load(std::memory_order_acquire) == 0) {
                        std::this_thread::yield();
                    }
                };
                const slc_err_t pin_rc = slc_engine_post_node(
                    eng1.native_handle(),
                    pin_node.raw(),
                    to_raw_priority(Priority::p1_compute, PriorityFlags::scoped_slot),
                    static_cast<slc_lane_class_t>(LaneClass::fast),
                    pin_fn,
                    &pin_ctx,
                    nullptr);
                CHECK(pin_rc == SLC_OK);
                while (worker_pinned.load(std::memory_order_acquire) == 0) {
                    std::this_thread::yield();
                }

                std::atomic<int> parent_launching{0};
                std::thread canceller([&]() {
                    while (parent_launching.load(std::memory_order_acquire) == 0) {
                        std::this_thread::yield();
                    }
                    // Give parent coroutine time to enter await_suspend() and decrement initiator unit
                    // (remaining_: 3 -> 2) before pruning child 0!
                    std::this_thread::sleep_for(std::chrono::milliseconds(15));
                    // Cancel group while child 0 is guaranteed queued, then unpin eng1's sole
                    // worker so it dequeues & prunes child 0 -> hits before_pruned_b_release()!
                    (void)grp.request_cancel(0u, Error::cancelled);
                    release_worker.store(1, std::memory_order_release);
                });

                std::thread unblocker([&]() {
                    const auto deadline =
                        std::chrono::steady_clock::now() + std::chrono::seconds(5);
                    while (sluice_coro_chaos_hooks::g_pruned_b_entered.load(std::memory_order_acquire) < 1 ||
                           sluice_coro_chaos_hooks::g_pruned_a_released.load(std::memory_order_acquire) < 1) {
                        if (std::chrono::steady_clock::now() > deadline) {
                            a3_watchdog_expired.store(true, std::memory_order_release);
                            break;
                        }
                        std::this_thread::yield();
                    }
                    std::this_thread::sleep_for(std::chrono::milliseconds(5));
                    sluice_coro_chaos_hooks::g_pruned_b_release.store(1, std::memory_order_release);
                });

                auto a3_root_fn = [&]() -> StatusTask {
                    if (use_scope_path) {
                        ScopeSlot<Status> slots[1];
                        CoroScope<Status> scope(Span<ScopeSlot<Status>>(slots, 1u),
                                                disp,
                                                EngineScheduler(eng1, Priority::p1_compute, LaneClass::fast),
                                                GroupPolicy::collect_all,
                                                CancelToken{},
                                                &grp);
                        CHECK(scope.spawn(0u, make_child()).has_value());
                        parent_launching.store(1, std::memory_order_release);
                        const Status jst = co_await scope.join();
                        CHECK(!jst && jst.error() == Error::cancelled);
                        CHECK(!slots[0].result().has_value() && slots[0].result().error() == Error::cancelled);
                    } else {
                        parent_launching.store(1, std::memory_order_release);
                        auto tup = co_await coro::when_all(
                            grp, Priority::p1_compute, disp, make_child());
                        CHECK(!std::get<0>(tup).has_value() && std::get<0>(tup).error() == Error::cancelled);
                    }
                    CHECK(grp.seal().has_value());
                    const Status drain_st = co_await coro::wait_drained(grp, disp);
                    CHECK(!drain_st && drain_st.error() == Error::cancelled);
                    co_return Status::ok();
                };
                auto a3_root = a3_root_fn();
                CHECK(coro::sync_wait(eng1, std::move(a3_root), disp).has_value());
                release_worker.store(1, std::memory_order_release);
                sluice_coro_chaos_hooks::g_enable_pruned_b_barrier.store(false, std::memory_order_release);
                canceller.join();
                unblocker.join();
                CHECK(!a3_watchdog_expired.load(std::memory_order_acquire));
                CHECK(sluice_coro_chaos_hooks::g_pruned_a_released.load(std::memory_order_acquire) >= 1);
                CHECK(sluice_coro_chaos_hooks::g_pruned_b_hit_prev_one.load(std::memory_order_acquire) >= 1);
                continue;
            }

            auto root_fn = [&]() -> StatusTask {
                auto tup = co_await coro::when_all(
                    grp, Priority::p1_compute, disp,
                    make_canceller(), make_child(), make_child(), make_child());
                CHECK(std::get<0>(tup).has_value());
                CHECK(!std::get<1>(tup).has_value() && std::get<1>(tup).error() == Error::cancelled);
                CHECK(!std::get<2>(tup).has_value() && std::get<2>(tup).error() == Error::cancelled);
                CHECK(!std::get<3>(tup).has_value() && std::get<3>(tup).error() == Error::cancelled);
                CHECK(grp.seal().has_value());
                const Status drain_st = co_await coro::wait_drained(grp, disp);
                CHECK(!drain_st && drain_st.error() == Error::cancelled);
                co_return Status::ok();
            };
            auto root = root_fn();

            CHECK(coro::sync_wait(eng1, std::move(root), disp).has_value());
        }
        CHECK(disp.shutdown().has_value());
    }

    // 2d: Reentrant try_shutdown()/shutdown() inside drain_once() returns Error::busy;
    //     begin_shutdown() succeeds and outer loop finishes shutdown cleanly!
    {
        CoroCqDispatcher disp;
        CHECK(disp.init().has_value());
        auto grp = std::move(*TaskGroup::create(eng, LaneClass::fast));
        CHECK(grp.seal().has_value());

        auto root_fn = [&]() -> StatusTask {
            Status dst = co_await coro::wait_drained(grp, disp);
            co_await coro::unwrap(std::move(dst));
            CHECK(disp.in_drain());
            CHECK(!disp.is_quiesced());
            Status ts = disp.try_shutdown();
            CHECK(!ts && ts.error() == Error::busy);
            Status sh = disp.shutdown();
            CHECK(!sh && sh.error() == Error::busy);
            disp.begin_shutdown();
            co_return Status::ok();
        };
        auto root = root_fn();
        CHECK(coro::sync_wait(eng, std::move(root), disp).has_value());
        CHECK(disp.shutdown().has_value());
    }

    // 2e: begin_shutdown() rejects fast-path Gate acquire with Error::engine_closing
    {
        CoroCqDispatcher disp;
        CHECK(disp.init().has_value());
        disp.begin_shutdown();
        auto root_fn = [&]() -> StatusTask {
            auto r = co_await coro::acquire(gate, LaneClass::fast, 32, disp);
            CHECK(!r.has_value() && r.error() == Error::engine_closing);
            co_return Status::ok();
        };
        auto root = root_fn();
        CHECK(coro::sync_wait(std::move(root)).has_value());
        CHECK(disp.shutdown().has_value());
    }

    // 2f: 65 pre-enqueued CQ events with 0 further producers -> SLC_CQ_FLAG_MORE drains all 65 without sleeping
    {
        CompletionQueue ext_cq = std::move(*CompletionQueue::create(CqConfig{}));
        std::atomic<int> seen{0};
        CoroCqDispatcher disp;
        CHECK(disp.bind_external(
                  ext_cq.ref(),
                  nullptr,
                  nullptr,
                  [](void* ctx, const slc_cq_event_t*) noexcept {
                      static_cast<std::atomic<int>*>(ctx)->fetch_add(1, std::memory_order_relaxed);
                  },
                  &seen)
                  .has_value());
        CqNode nodes[65];
        for (int i = 0; i < 65; ++i) {
            CHECK(slc_cq_post(ext_cq.native_handle(), nodes[i].raw(), nullptr,
                              static_cast<uint64_t>(i), SLC_OK) == SLC_OK);
        }
        // shutdown() must drain all 65 (batch 64 + MORE + batch 1) without sleeping or hanging!
        CHECK(disp.shutdown().has_value());
        CHECK(seen.load(std::memory_order_acquire) == 65);
        CHECK(ext_cq.close().has_value());
        CHECK(ext_cq.destroy().has_value());
    }
}

// ============================================================================
// Scenario 3: CancelSource vs ACTIVE queue_deadline_ms timer 3-way race
// ============================================================================
static void scenario_3_cancel_vs_active_deadline() {
    auto eng_r = Engine::create({.compute_threads = 2});
    CHECK(eng_r.has_value());
    Engine eng = std::move(*eng_r);

    auto gate_r = ByteGate::create_ex(
        eng, {.total_bytes = 256, .deadline_mode = DeadlineMode::active, .prealloc_lease_slots = 32});
    CHECK(gate_r.has_value());
    ByteGate gate = std::move(*gate_r);

    const int iters = 30 * kScale;
    for (int i = 0; i < iters; ++i) {
        auto blocker = gate.try_acquire(LaneClass::fast, 256);
        CHECK(blocker.has_value());
        CancelSource cs;

        OpAttrs attrs{};
        attrs.queue_deadline_ms = 2u;

        auto coro_fn = [&]() -> Task<Error> {
            auto r = co_await coro::acquire(
                gate, LaneClass::fast, 128, EngineScheduler(eng), attrs, cs.token());
            if (r.has_value()) {
                co_return Error::internal; // unexpected if still blocked, unless released
            }
            co_return r.error();
        };
        auto coro = coro_fn();

        std::thread racer([&]() {
            if ((i % 3) == 0) {
                std::this_thread::sleep_for(std::chrono::milliseconds(1));
                (void)cs.request_cancel(Error::cancelled);
            } else if ((i % 3) == 1) {
                std::this_thread::sleep_for(std::chrono::milliseconds(2));
                (void)blocker->reset();
            }
        });

        const Error res = coro::sync_wait(eng, std::move(coro));
        racer.join();
        CHECK(res == Error::deadline_exceeded || res == Error::cancelled || res == Error::internal);
    }
}

// ============================================================================
// Scenario 4: Engine::request_close() vs suspended coroutines + TrackedOpGuard
// ============================================================================
static void scenario_4_engine_close_vs_suspended() {
    for (int iter = 0; iter < 10 * kScale; ++iter) {
        auto eng = std::move(*Engine::create({.compute_threads = 2}));
        auto gate = std::move(*ByteGate::create_ex(eng, {.total_bytes = 256, .prealloc_lease_slots = 16}));
        auto blocker = gate.try_acquire(LaneClass::fast, 256);
        CHECK(blocker.has_value());

        std::atomic<int> launched{0};
        auto coro_fn = [&]() -> StatusTask {
            launched.store(1, std::memory_order_release);
            auto r = co_await coro::acquire(gate, LaneClass::fast, 128, EngineScheduler(eng));
            co_return r.has_value() ? Status::ok() : Status(r.error());
        };
        auto coro = coro_fn();

        std::thread closer([&]() {
            while (launched.load(std::memory_order_acquire) == 0) {
                std::this_thread::yield();
            }
            std::this_thread::sleep_for(std::chrono::milliseconds(1));
            (void)eng.request_close();
            (void)blocker->reset();
        });

        Status st = coro::sync_wait(eng, std::move(coro));
        closer.join();
        CHECK(st.has_value() || st.error() == Error::engine_closing);
    }
}

// ============================================================================
// Scenario 5a-5e: when_all / CoroScope (fn->destroy_ctx barrier, pruned Lease,
//                 OOM fail_fast, 5-path single-destroy including A1, StatusTask error)
// ============================================================================
struct DestroyTracker {
    std::atomic<int>* count = nullptr;
    DestroyTracker(std::atomic<int>* c) noexcept : count(c) {}
    DestroyTracker(DestroyTracker&& o) noexcept : count(std::exchange(o.count, nullptr)) {}
    DestroyTracker(const DestroyTracker&) = delete;
    ~DestroyTracker() noexcept {
        if (count != nullptr) {
            count->fetch_add(1, std::memory_order_acq_rel);
        }
    }
};

static void scenario_5_when_all_and_scope() {
    auto eng = std::move(*Engine::create({.compute_threads = 3}));
    auto gate = std::move(*ByteGate::create_ex(eng, {.total_bytes = 256, .prealloc_lease_slots = 32}));

    // 5a: fn->destroy_ctx barrier with immediate co_return (B01)
    {
        auto grp = std::move(*TaskGroup::create(eng, LaneClass::fast));
        sluice_coro_chaos_hooks::g_launch_entered_hook.store(0, std::memory_order_relaxed);
        sluice_coro_chaos_hooks::g_launch_release_hook.store(0, std::memory_order_relaxed);
        sluice_coro_chaos_hooks::g_enable_launch_barrier.store(true, std::memory_order_release);

        std::thread unblocker([&]() {
            while (sluice_coro_chaos_hooks::g_launch_entered_hook.load(std::memory_order_acquire) < 2) {
                std::this_thread::yield();
            }
            // Child frames already finished and destroyed; parent MUST still be alive waiting for Unit B!
            std::this_thread::sleep_for(std::chrono::milliseconds(5));
            sluice_coro_chaos_hooks::g_launch_release_hook.store(1, std::memory_order_release);
        });

        auto root_fn = [&]() -> StatusTask {
            auto make_fast = []() -> ExpectedTask<int, Error> { co_return 7; };
            auto tup = co_await coro::when_all(
                grp, Priority::p1_compute, EngineScheduler(eng), make_fast(), make_fast());
            CHECK(std::get<0>(tup).has_value() && *std::get<0>(tup) == 7);
            CHECK(std::get<1>(tup).has_value() && *std::get<1>(tup) == 7);
            co_return Status::ok();
        };
        auto root = root_fn();
        CHECK(coro::sync_wait(eng, std::move(root)).has_value());
        sluice_coro_chaos_hooks::g_enable_launch_barrier.store(false, std::memory_order_release);
        unblocker.join();
        CHECK(grp.seal().has_value());
        CHECK(grp.wait_sync().has_value());
    }

    // 5b: Pruned child holding unique Lease parameter must release it out-of-callback so sibling proceeds!
    {
        auto grp = std::move(*TaskGroup::create(eng, LaneClass::fast));
        auto unique_lease = gate.try_acquire(LaneClass::fast, 256);
        CHECK(unique_lease.has_value());
        // Cancel from ordinal 1 so child 1 (holding unique_lease!) gets pruned, while child 0 runs and waits for gate!
        CHECK(grp.request_cancel(1u, Error::cancelled).has_value());

        auto child0_waiter = [&]() -> StatusTask {
            auto l_res = co_await coro::acquire(gate, LaneClass::fast, 256, EngineScheduler(eng));
            Lease l = co_await coro::unwrap(std::move(l_res));
            CHECK(l.valid());
            co_return Status::ok();
        };
        auto child1_pruned = [](Lease held) -> StatusTask {
            (void)held;
            co_return Status::ok();
        };

        auto root_fn = [&]() -> StatusTask {
            auto tup = co_await coro::when_all(
                grp, Priority::p1_compute, EngineScheduler(eng),
                child0_waiter(), child1_pruned(std::move(*unique_lease)));
            CHECK(std::get<0>(tup).has_value());
            CHECK(!std::get<1>(tup).has_value() && std::get<1>(tup).error() == Error::cancelled);
            co_return Status::ok();
        };
        auto root = root_fn();
        CHECK(coro::sync_wait(eng, std::move(root)).has_value());
        CHECK(grp.seal().has_value());
        CHECK(grp.wait_sync().has_value());
    }

    // 5c & 5d: 5-path exact single-destroy verification (including A1 sealed-group reject + OOM fail_fast + StatusTask err)
    {
        std::atomic<int> dtors{0};
        auto make_tracked = [](DestroyTracker tr, bool fail_err) -> StatusTask {
            (void)tr;
            if (fail_err) {
                co_return Error::over_budget;
            }
            co_return Status::ok();
        };

        // Path 1: Normal + StatusTask returning business error (B07-R2-01)
        {
            auto root_fn = [&]() -> StatusTask {
                auto tup = co_await coro::when_all(
                    EngineScheduler(eng),
                    make_tracked(DestroyTracker(&dtors), false),
                    make_tracked(DestroyTracker(&dtors), true));
                CHECK(std::get<0>(tup).has_value());
                CHECK(!std::get<1>(tup).has_value() && std::get<1>(tup).error() == Error::over_budget);
                co_return Status::ok();
            };
            auto root = root_fn();
            CHECK(coro::sync_wait(eng, std::move(root)).has_value());
            CHECK(dtors.load(std::memory_order_acquire) == 2);
        }

        // Path 2: A1 regression — valid CoroScope + sealed group + resource-holding child frame!
        {
            auto grp = std::move(*TaskGroup::create(eng, LaneClass::fast));
            CHECK(grp.seal().has_value());
            std::atomic<int> a1_dtors{0};
            auto root_fn = [&]() -> StatusTask {
                ScopeSlot<Status> slots[1];
                CoroScope<Status> scope(Span<ScopeSlot<Status>>(slots, 1u),
                                        EngineScheduler(eng),
                                        GroupPolicy::fail_fast,
                                        CancelToken{},
                                        &grp);
                Status sp = scope.spawn(0u, make_tracked(DestroyTracker(&a1_dtors), false));
                CHECK(!sp);
                // A1: child frame holding DestroyTracker MUST have been destroyed exactly once on rejection!
                CHECK(a1_dtors.load(std::memory_order_acquire) == 1);
                (void)co_await scope.join();
                co_return Status::ok();
            };
            auto root = root_fn();
            CHECK(coro::sync_wait(eng, std::move(root)).has_value());
            CHECK(a1_dtors.load(std::memory_order_acquire) == 1);
            CHECK(grp.wait_sync().has_value());
        }

        // Path 3 (P2-M4): OOM child triggers fail_fast cancelling a GUARANTEED-ARMED (T3) sibling!
        {
            using OneSlotPool = CoroFramePool<2048u, 1u>;
            OneSlotPool p1;
            auto make_one = [](std::allocator_arg_t, OneSlotPool&) -> StatusTask {
                co_return Status::ok();
            };
            auto dummy_hold = make_one(std::allocator_arg, p1);
            auto oom_child = make_one(std::allocator_arg, p1);
            CHECK(oom_child.alloc_failed());

            auto blocker = gate.try_acquire(LaneClass::fast, 256);
            CHECK(blocker.has_value());

            auto waiter_child = [&]() -> StatusTask {
                const CoroEnv& env = co_await coro::current_env();
                auto l = co_await coro::acquire(
                    gate, LaneClass::fast, 128, EngineScheduler(eng), OpAttrs{}, env.cancel);
                co_return l.has_value() ? Status::ok() : Status(l.error());
            };

            const int armed_before =
                sluice_coro_chaos_hooks::g_op_armed_count.load(std::memory_order_acquire);
            auto root_fn = [&]() -> StatusTask {
                ScopeSlot<Status> slots[2];
                CoroScope<Status> scope(
                    Span<ScopeSlot<Status>>(slots, 2u), EngineScheduler(eng), GroupPolicy::fail_fast);
                CHECK(scope.spawn(0u, waiter_child()).has_value());
                // P2-M4: Wait until sibling 0 actually completes T3 (SLC_PENDING + Armed) before OOM spawn!
                const auto deadline =
                    std::chrono::steady_clock::now() + std::chrono::seconds(5);
                while (sluice_coro_chaos_hooks::g_op_armed_count.load(std::memory_order_acquire) <=
                       armed_before) {
                    CHECK(std::chrono::steady_clock::now() < deadline);
                    std::this_thread::yield();
                }
                const Status sp_oom = scope.spawn(1u, std::move(oom_child));
                CHECK(!sp_oom && sp_oom.error() == Error::no_mem);
                const Status jst = co_await scope.join();
                CHECK(!jst && jst.error() == Error::no_mem);
                CHECK(!slots[0].result().has_value() && slots[0].result().error() == Error::cancelled);
                CHECK(!slots[1].result().has_value() && slots[1].result().error() == Error::no_mem);
                co_return Status::ok();
            };
            auto root = root_fn();
            CHECK(coro::sync_wait(eng, std::move(root)).has_value());
            (void)coro::sync_wait(std::move(dummy_hold));
        }
    }
}

// ============================================================================
// Scenario 6a & 6b: CancelCallbackNode self-unregister + B03-R2-01 handoff
// ============================================================================
static void scenario_6_cancel_callback_node() {
    // 6a: Self-unregister inside callback, keep node alive, then unregister/destroy after return
    {
        CancelSource cs;
        CancelCallbackNode node;
        int cb_ran = 0;
        struct Ctx {
            CancelCallbackNode* node;
            int* ran;
        } ctx{&node, &cb_ran};
        CHECK(node.try_register(
            cs.token(),
            [](void* p) noexcept {
                auto* c = static_cast<Ctx*>(p);
                ++(*c->ran);
                c->node->unregister(); // Same-thread branch C: must not deadlock, must not clear source_!
                c->node->unregister(); // Repeat self-unregister: still no deadlock!
            },
            &ctx));
        CHECK(cs.request_cancel());
        CHECK(cb_ran == 1);
        // After callback returns: branch B clears source_ cleanly (0 permanent wait)
        node.unregister();
        node.unregister();
    }

    // 6b-1: Cross-thread concurrent unregister + immediate heap free (ASan+TSan)
    for (int i = 0; i < 80 * kScale; ++i) {
        CancelSource cs;
        auto* heap_node = new CancelCallbackNode();
        auto* heap_ctx = new std::atomic<int>(0);
        CHECK(heap_node->try_register(
            cs.token(),
            [](void* p) noexcept {
                static_cast<std::atomic<int>*>(p)->fetch_add(1, std::memory_order_relaxed);
            },
            heap_ctx));

        std::thread t1([&]() { (void)cs.request_cancel(); });
        std::thread t2([&]() {
            heap_node->unregister();
            delete heap_node;
            delete heap_ctx;
        });
        t1.join();
        t2.join();
    }

    // 6b-2 (B03-R2-01): Self-unregister inside callback, hand off (node, ctx) via release/acquire
    // to another thread BEFORE fn(ctx) returns -> other thread MUST wait until fn(ctx) exits!
    for (int i = 0; i < 40 * kScale; ++i) {
        CancelSource cs;
        struct SharedPayload {
            CancelCallbackNode node{};
            std::atomic<int>   handed_off{0};
            std::atomic<int>   still_in_cb{0};
            std::atomic<int>   touched_after_handoff{0};
            int                canary = 0x5A5A5A5A;
        };
        auto* payload = new SharedPayload();

        std::thread destroyer([&]() {
            while (payload->handed_off.load(std::memory_order_acquire) == 0) {
                std::this_thread::yield();
            }
            // Must block in unregister() until callback exits (still_in_cb == 0)!
            payload->node.unregister();
            CHECK(payload->still_in_cb.load(std::memory_order_acquire) == 0);
            CHECK(payload->touched_after_handoff.load(std::memory_order_acquire) == 1);
            payload->canary = 0;
            delete payload;
        });

        CHECK(payload->node.try_register(
            cs.token(),
            [](void* p) noexcept {
                auto* pl = static_cast<SharedPayload*>(p);
                pl->still_in_cb.store(1, std::memory_order_release);
                pl->node.unregister(); // Same-thread self-unregister: keeps source_ intact!
                pl->handed_off.store(1, std::memory_order_release);
                // Keep using `pl` after handoff while destroyer tries to unregister & delete!
                std::this_thread::sleep_for(std::chrono::microseconds(200));
                CHECK(pl->canary == 0x5A5A5A5A);
                pl->touched_after_handoff.store(1, std::memory_order_release);
                pl->still_in_cb.store(0, std::memory_order_release);
            },
            payload));

        CHECK(cs.request_cancel());
        destroyer.join();
    }

    // 6c (P1-M-01): CancelCallbackNode self-destructs (is_dtor=true) inside its own cancel callback!
    // Uses heap allocation so ASan/TSan immediately catches any UAF after delete inside callback
    // or during subsequent ~CancelSource() / sibling unlinking.
    for (int i = 0; i < 40 * kScale; ++i) {
        CancelCallbackNode sibling_before;
        CancelCallbackNode sibling_after;
        int before_hits = 0;
        int self_hits = 0;
        int after_hits = 0;
        {
            CancelSource cs;
            CHECK(sibling_before.try_register(
                cs.token(),
                [](void* p) noexcept { ++(*static_cast<int*>(p)); },
                &before_hits));

            struct SelfDeleteCtx {
                CancelCallbackNode* node;
                int* hits;
            };
            auto* heap_node = new CancelCallbackNode();
            SelfDeleteCtx sctx{heap_node, &self_hits};
            CHECK(heap_node->try_register(
                cs.token(),
                [](void* p) noexcept {
                    auto* c = static_cast<SelfDeleteCtx*>(p);
                    ++(*c->hits);
                    // Directly invoke ~CancelCallbackNode() (is_dtor=true) and free memory!
                    delete c->node;
                    c->node = nullptr;
                },
                &sctx));

            CHECK(sibling_after.try_register(
                cs.token(),
                [](void* p) noexcept { ++(*static_cast<int*>(p)); },
                &after_hits));

            CHECK(cs.request_cancel());
            CHECK(!cs.request_cancel()); // Second cancel is a no-op
            CHECK(before_hits == 1 && self_hits == 1 && after_hits == 1);
            CHECK(sctx.node == nullptr);
        } // ~CancelSource() runs here -> MUST NOT touch deleted heap_node!
        // Sibling destructors run after ~CancelSource() -> MUST NOT double-unlink or UAF!
    }
}

// ============================================================================
// Scenario 7: OpAwaiterBase T0a / T0b / T1b / T2b concurrent early cancel + sync return
// ============================================================================
static void scenario_7_t1b_t2b_races() {
    auto eng = std::move(*Engine::create({.compute_threads = 2}));
    auto gate = std::move(*ByteGate::create_ex(eng, {.total_bytes = 512, .prealloc_lease_slots = 32}));

    for (int i = 0; i < 100 * kScale; ++i) {
        CancelSource cs;
        std::thread canceller([&]() { (void)cs.request_cancel(Error::cancelled); });
        // try_fast_path=false forces entering await_suspend where T1b/T4/T2b/T5 race with sync grant!
        auto root_fn = [&]() -> ExpectedTask<int, Error> {
            auto r = co_await coro::acquire(
                gate, LaneClass::fast, 64, EngineScheduler(eng), OpAttrs{}, cs.token(), 0u, {}, false);
            if (r.has_value()) {
                CHECK(r->valid());
                co_return 1;
            }
            CHECK(r.error() == Error::cancelled);
            co_return 0;
        };
        auto root = root_fn();
        auto res = coro::sync_wait(eng, std::move(root));
        canceller.join();
        CHECK(res.has_value() && (*res == 0 || *res == 1));
    }
}

// ============================================================================
// Scenario 8: sync_wait done.store(1) -> notifier_retired.store(1) barrier (B02 + P1-m1)
// ============================================================================
static void scenario_8_sync_wait_retired_barrier() {
    auto eng = std::move(*Engine::create({.compute_threads = 2}));
    CoroCqDispatcher disp;
    CHECK(disp.init().has_value());

    for (int i = 0; i < 10 * kScale; ++i) {
        const bool use_cq = (i % 2 == 1);
        sluice_coro_chaos_hooks::g_sync_wait_entered_hook.store(0, std::memory_order_relaxed);
        sluice_coro_chaos_hooks::g_sync_wait_release_hook.store(0, std::memory_order_relaxed);
        sluice_coro_chaos_hooks::g_enable_sync_wait_barrier.store(true, std::memory_order_release);
        std::atomic<int> waiter_returned{0};
        std::atomic<bool> observed_waiter_blocked{false};

        std::thread unblocker([&]() {
            const auto deadline =
                std::chrono::steady_clock::now() + std::chrono::seconds(5);
            while (sluice_coro_chaos_hooks::g_sync_wait_entered_hook.load(std::memory_order_acquire) == 0) {
                CHECK(std::chrono::steady_clock::now() < deadline);
                std::this_thread::yield();
            }
            // Wait 5ms while sig.done == 1 and sig.notifier_retired == 0.
            // P1-m1: Explicitly assert waiter has NOT returned before hook releases!
            std::this_thread::sleep_for(std::chrono::milliseconds(5));
            observed_waiter_blocked.store(
                waiter_returned.load(std::memory_order_acquire) == 0, std::memory_order_release);
            sluice_coro_chaos_hooks::g_sync_wait_release_hook.store(1, std::memory_order_release);
        });

        auto root_fn = [&]() -> ExpectedTask<int, Error> {
            Status sst = co_await coro::schedule_on(eng);
            co_await coro::unwrap(std::move(sst));
            co_return 555;
        };
        auto root = root_fn();

        auto res = use_cq ? coro::sync_wait(eng, std::move(root), disp)
                          : coro::sync_wait(eng, std::move(root));
        waiter_returned.store(1, std::memory_order_release);
        sluice_coro_chaos_hooks::g_enable_sync_wait_barrier.store(false, std::memory_order_release);
        unblocker.join();
        CHECK(observed_waiter_blocked.load(std::memory_order_acquire));
        CHECK(res.has_value() && *res == 555);
    }

    // P1-B3 TSan/ASan stress: outer CancelCallbackNode outliving inner CancelSource after cancel
    for (int i = 0; i < 20 * kScale; ++i) {
        CancelCallbackNode outer_node;
        std::atomic<int> hits{0};
        {
            CancelSource inner_src;
            CHECK(outer_node.try_register(
                inner_src.token(),
                [](void* p) noexcept {
                    static_cast<std::atomic<int>*>(p)->fetch_add(1, std::memory_order_relaxed);
                },
                &hits));
            CHECK(inner_src.request_cancel());
            CHECK(hits.load(std::memory_order_acquire) == 1);
        }
    }

    CHECK(disp.shutdown().has_value());
}

// ============================================================================
// Scenario 9: CoroScope concurrent spawn() vs join() / spawn() barrier stress (P1-B-01)
// ============================================================================
static void scenario_9_scope_spawn_join_races() {
    auto eng = std::move(*Engine::create({.compute_threads = 2}));

    struct ChildDtorTracker {
        std::atomic<int>* dtor_cnt = nullptr;
        explicit ChildDtorTracker(std::atomic<int>* c) noexcept : dtor_cnt(c) {}
        ChildDtorTracker(const ChildDtorTracker&) = delete;
        ChildDtorTracker& operator=(const ChildDtorTracker&) = delete;
        ChildDtorTracker(ChildDtorTracker&& o) noexcept : dtor_cnt(std::exchange(o.dtor_cnt, nullptr)) {}
        ~ChildDtorTracker() noexcept {
            if (dtor_cnt != nullptr) {
                dtor_cnt->fetch_add(1, std::memory_order_acq_rel);
            }
        }
    };

    auto make_child = [](ChildDtorTracker trk, std::atomic<int>* ran, int val) -> ExpectedTask<int, Error> {
        (void)trk;
        ran->fetch_add(1, std::memory_order_acq_rel);
        co_return val;
    };

    // 9a: 0 initial children — barrier-synchronized concurrent spawn() vs join()
    for (int i = 0; i < 60 * kScale; ++i) {
        ScopeSlot<Expected<int, Error>> slots[1];
        CoroScope<Expected<int, Error>> scope(
            Span<ScopeSlot<Expected<int, Error>>>(slots, 1u), EngineScheduler(eng));

        std::atomic<int> ready{0};
        std::atomic<int> child_ran{0};
        std::atomic<int> child_dtor{0};
        Status spawn_st = Status::ok();
        Status join_st = Status::ok();

        std::thread t_spawn([&]() {
            auto task = make_child(ChildDtorTracker(&child_dtor), &child_ran, 101);
            ready.fetch_add(1, std::memory_order_acq_rel);
            while (ready.load(std::memory_order_acquire) < 2) {
                std::this_thread::yield();
            }
            spawn_st = scope.spawn(0u, std::move(task));
        });

        std::thread t_join([&]() {
            ready.fetch_add(1, std::memory_order_acq_rel);
            while (ready.load(std::memory_order_acquire) < 2) {
                std::this_thread::yield();
            }
            join_st = coro::sync_wait(
                eng,
                [](CoroScope<Expected<int, Error>>& sc) -> StatusTask {
                    const Status j = co_await sc.join();
                    co_return j;
                }(scope));
        });

        t_spawn.join();
        t_join.join();

        CHECK(join_st.has_value());
        CHECK(child_dtor.load(std::memory_order_acquire) == 1);
        if (spawn_st.has_value()) {
            CHECK(scope.spawned_count() == 1u);
            CHECK(child_ran.load(std::memory_order_acquire) == 1);
            CHECK(slots[0].occupied() && slots[0].result().has_value() && *slots[0].result() == 101);
        } else {
            CHECK(spawn_st.error() == Error::overloaded);
            CHECK(scope.spawned_count() == 0u);
            CHECK(child_ran.load(std::memory_order_acquire) == 0);
            CHECK(!slots[0].occupied());
        }
    }

    // 9b: 1 initial child already spawned — concurrent 2nd spawn() vs join()
    for (int i = 0; i < 60 * kScale; ++i) {
        ScopeSlot<Expected<int, Error>> slots[2];
        CoroScope<Expected<int, Error>> scope(
            Span<ScopeSlot<Expected<int, Error>>>(slots, 2u), EngineScheduler(eng));

        std::atomic<int> c0_ran{0}, c0_dtor{0};
        std::atomic<int> c1_ran{0}, c1_dtor{0};
        CHECK(scope.spawn(0u, make_child(ChildDtorTracker(&c0_dtor), &c0_ran, 11)).has_value());

        std::atomic<int> ready{0};
        Status spawn1_st = Status::ok();
        Status join_st = Status::ok();

        std::thread t_spawn([&]() {
            auto task = make_child(ChildDtorTracker(&c1_dtor), &c1_ran, 22);
            ready.fetch_add(1, std::memory_order_acq_rel);
            while (ready.load(std::memory_order_acquire) < 2) {
                std::this_thread::yield();
            }
            spawn1_st = scope.spawn(1u, std::move(task));
        });

        std::thread t_join([&]() {
            ready.fetch_add(1, std::memory_order_acq_rel);
            while (ready.load(std::memory_order_acquire) < 2) {
                std::this_thread::yield();
            }
            join_st = coro::sync_wait(
                eng,
                [](CoroScope<Expected<int, Error>>& sc) -> StatusTask {
                    const Status j = co_await sc.join();
                    co_return j;
                }(scope));
        });

        t_spawn.join();
        t_join.join();

        CHECK(join_st.has_value());
        CHECK(c0_ran.load(std::memory_order_acquire) == 1);
        CHECK(c0_dtor.load(std::memory_order_acquire) == 1);
        CHECK(c1_dtor.load(std::memory_order_acquire) == 1);
        CHECK(slots[0].occupied() && slots[0].result().has_value() && *slots[0].result() == 11);
        if (spawn1_st.has_value()) {
            CHECK(scope.spawned_count() == 2u);
            CHECK(c1_ran.load(std::memory_order_acquire) == 1);
            CHECK(slots[1].occupied() && slots[1].result().has_value() && *slots[1].result() == 22);
        } else {
            CHECK(spawn1_st.error() == Error::overloaded);
            CHECK(scope.spawned_count() == 1u);
            CHECK(c1_ran.load(std::memory_order_acquire) == 0);
            CHECK(!slots[1].occupied());
        }
    }

    // 9c: 2 concurrent spawn() threads + 1 join() thread on 2-slot scope (zero slot clobbering)
    for (int i = 0; i < 40 * kScale; ++i) {
        ScopeSlot<Expected<int, Error>> slots[2];
        CoroScope<Expected<int, Error>> scope(
            Span<ScopeSlot<Expected<int, Error>>>(slots, 2u), EngineScheduler(eng));

        std::atomic<int> ready{0};
        std::atomic<int> ran_a{0}, dtor_a{0};
        std::atomic<int> ran_b{0}, dtor_b{0};
        Status st_a = Status::ok();
        Status st_b = Status::ok();
        Status join_st = Status::ok();

        std::thread t_a([&]() {
            auto task = make_child(ChildDtorTracker(&dtor_a), &ran_a, 100);
            ready.fetch_add(1, std::memory_order_acq_rel);
            while (ready.load(std::memory_order_acquire) < 3) {
                std::this_thread::yield();
            }
            st_a = scope.spawn(0u, std::move(task));
        });
        std::thread t_b([&]() {
            auto task = make_child(ChildDtorTracker(&dtor_b), &ran_b, 200);
            ready.fetch_add(1, std::memory_order_acq_rel);
            while (ready.load(std::memory_order_acquire) < 3) {
                std::this_thread::yield();
            }
            st_b = scope.spawn(1u, std::move(task));
        });
        std::thread t_j([&]() {
            ready.fetch_add(1, std::memory_order_acq_rel);
            while (ready.load(std::memory_order_acquire) < 3) {
                std::this_thread::yield();
            }
            join_st = coro::sync_wait(
                eng,
                [](CoroScope<Expected<int, Error>>& sc) -> StatusTask {
                    const Status j = co_await sc.join();
                    co_return j;
                }(scope));
        });

        t_a.join();
        t_b.join();
        t_j.join();

        CHECK(join_st.has_value());
        CHECK(dtor_a.load(std::memory_order_acquire) == 1);
        CHECK(dtor_b.load(std::memory_order_acquire) == 1);
        const std::size_t expected_cnt =
            (st_a.has_value() ? 1u : 0u) + (st_b.has_value() ? 1u : 0u);
        CHECK(scope.spawned_count() == expected_cnt);
        if (!st_a) {
            CHECK(st_a.error() == Error::overloaded);
            CHECK(ran_a.load(std::memory_order_acquire) == 0);
        } else {
            CHECK(ran_a.load(std::memory_order_acquire) == 1);
        }
        if (!st_b) {
            CHECK(st_b.error() == Error::overloaded);
            CHECK(ran_b.load(std::memory_order_acquire) == 0);
        } else {
            CHECK(ran_b.load(std::memory_order_acquire) == 1);
        }
        int sum = 0;
        for (std::size_t s = 0u; s < expected_cnt; ++s) {
            CHECK(slots[s].occupied() && slots[s].result().has_value());
            sum += *slots[s].result();
        }
        CHECK(sum == (st_a.has_value() ? 100 : 0) + (st_b.has_value() ? 200 : 0));
    }

    // 9d: Concurrent failing grouped spawn (sealed group submit rollback) vs join()
    for (int i = 0; i < 40 * kScale; ++i) {
        auto grp = std::move(*TaskGroup::create(eng, LaneClass::fast));
        CHECK(grp.seal().has_value());
        ScopeSlot<Expected<int, Error>> slots[1];
        CoroScope<Expected<int, Error>> scope(
            Span<ScopeSlot<Expected<int, Error>>>(slots, 1u),
            EngineScheduler(eng),
            GroupPolicy::fail_fast,
            CancelToken{},
            &grp);

        std::atomic<int> ready{0};
        std::atomic<int> ran{0}, dtor{0};
        Status sp_st = Status::ok();
        Status join_st = Status::ok();

        std::thread t_s([&]() {
            auto task = make_child(ChildDtorTracker(&dtor), &ran, 77);
            ready.fetch_add(1, std::memory_order_acq_rel);
            while (ready.load(std::memory_order_acquire) < 2) {
                std::this_thread::yield();
            }
            sp_st = scope.spawn(0u, std::move(task));
        });
        std::thread t_j([&]() {
            ready.fetch_add(1, std::memory_order_acq_rel);
            while (ready.load(std::memory_order_acquire) < 2) {
                std::this_thread::yield();
            }
            join_st = coro::sync_wait(
                eng,
                [](CoroScope<Expected<int, Error>>& sc) -> StatusTask {
                    const Status j = co_await sc.join();
                    co_return j;
                }(scope));
        });

        t_s.join();
        t_j.join();

        CHECK(dtor.load(std::memory_order_acquire) == 1);
        CHECK(ran.load(std::memory_order_acquire) == 0);
        CHECK(!sp_st);
        if (scope.spawned_count() == 1u) {
            CHECK(!join_st && join_st.error() == sp_st.error());
        } else {
            CHECK(sp_st.error() == Error::overloaded);
            CHECK(join_st.has_value());
        }
        CHECK(grp.wait_sync().has_value());
    }
}

} // namespace

int main() {
    scenario_1_cancel_vs_release();
    std::printf("[chaos] scenario 1 (cancel vs release) passed\n");

    scenario_2_cq_dispatcher_chaos();
    std::printf("[chaos] scenario 2 (CQ dispatcher 2a-2f + A3) passed\n");

    scenario_3_cancel_vs_active_deadline();
    std::printf("[chaos] scenario 3 (cancel vs ACTIVE deadline) passed\n");

    scenario_4_engine_close_vs_suspended();
    std::printf("[chaos] scenario 4 (engine close vs suspended) passed\n");

    scenario_5_when_all_and_scope();
    std::printf("[chaos] scenario 5 (when_all/CoroScope 5a-5d + A1) passed\n");

    scenario_6_cancel_callback_node();
    std::printf("[chaos] scenario 6 (CancelCallbackNode 6a/6b/6c + B03-R2-01 + P1-M-01) passed\n");

    scenario_7_t1b_t2b_races();
    std::printf("[chaos] scenario 7 (T1b/T2b early cancel races) passed\n");

    scenario_8_sync_wait_retired_barrier();
    std::printf("[chaos] scenario 8 (sync_wait notifier_retired barrier) passed\n");

    scenario_9_scope_spawn_join_races();
    std::printf("[chaos] scenario 9 (CoroScope concurrent spawn vs join P1-B-01) passed\n");

    std::printf("test_v05_coro_chaos ALL 9 SCENARIOS PASSED\n");
    return 0;
}
