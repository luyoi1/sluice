// Track 6C (v0.9.0 / SLUICE_1.7) tests:
// First-class C++17/20 Timer, CqStats, Engine latency histograms,
// native sleep_for/with_timeout (Engine & Timer backends), and execution::schedule_after/schedule_at.
// Verified in BOTH:
//   -std=c++20 -fno-exceptions -fno-rtti -DSLUICE_CXX_FORBID_HEAP_ALLOC=1 -Wall -Wextra -Werror
//   and exceptions-enabled mode.

#include <atomic>
#include <cstdint>
#include <cstdio>
#include <cstdlib>
#include <new>
#include <thread>
#include <type_traits>
#include <utility>

#define SLUICE_CXX_ON_DTOR_ERROR(handle_name, err) \
    std::fprintf(stderr, "DTOR ERROR [%s]: %s (%d)\n", \
                 (handle_name), sluice::cxx::error_string(err), sluice::cxx::to_raw(err))

#include <sluice/cxx/coro.hpp>
#include <sluice/execution.hpp>

using namespace sluice::cxx;
using namespace sluice::cxx::coro;
namespace ex = sluice::execution;

#define CHECK(cond)                                                               \
    do {                                                                          \
        if (!(cond)) {                                                            \
            std::fprintf(stderr, "CHECK FAILED %s:%d: %s\n",                      \
                         __FILE__, __LINE__, #cond);                              \
            std::abort();                                                         \
        }                                                                         \
    } while (0)

#if !defined(__SANITIZE_ADDRESS__) && !defined(__SANITIZE_THREAD__)
#  if defined(__has_feature)
#    if !__has_feature(address_sanitizer) && !__has_feature(thread_sanitizer)
#      define SLUICE_TEST_COUNT_NEW 1
#    endif
#  else
#    define SLUICE_TEST_COUNT_NEW 1
#  endif
#endif

#if defined(SLUICE_TEST_COUNT_NEW)
namespace {

std::atomic<uint64_t> g_alloc_count{0u};
std::atomic<uint8_t>  g_track_alloc{0u};

} // namespace

void* operator new(std::size_t sz) {
    if (g_track_alloc.load(std::memory_order_relaxed) != 0u) {
        g_alloc_count.fetch_add(1u, std::memory_order_relaxed);
    }
    void* p = std::malloc(sz ? sz : 1u);
    if (!p) {
        std::abort();
    }
    return p;
}

void operator delete(void* p) noexcept {
    std::free(p);
}

void operator delete(void* p, std::size_t) noexcept {
    std::free(p);
}
#endif

namespace {

struct AllocScope {
    AllocScope() noexcept {
#if defined(SLUICE_TEST_COUNT_NEW)
        g_alloc_count.store(0u, std::memory_order_relaxed);
        g_track_alloc.store(1u, std::memory_order_release);
#endif
    }
    ~AllocScope() noexcept {
#if defined(SLUICE_TEST_COUNT_NEW)
        g_track_alloc.store(0u, std::memory_order_release);
#endif
    }
    [[nodiscard]] uint64_t count() const noexcept {
#if defined(SLUICE_TEST_COUNT_NEW)
        return g_alloc_count.load(std::memory_order_acquire);
#else
        return 0u;
#endif
    }
};

using TestPool = CoroFramePool<8192u, 64u>;

struct DoneFlag {
    std::atomic<bool> done{false};
    void signal() noexcept { done.store(true, std::memory_order_release); }
    void wait() const noexcept {
        while (!done.load(std::memory_order_acquire)) {
            std::this_thread::yield();
        }
    }
};

template <typename T>
struct SyncResultBox {
    std::atomic<bool> done{false};
    T value{};
    void complete(T v) noexcept {
        value = std::move(v);
        done.store(true, std::memory_order_release);
    }
    void wait() const noexcept {
        while (!done.load(std::memory_order_acquire)) {
            std::this_thread::yield();
        }
    }
};

void wait_atomic_true(const std::atomic<bool>& flag) noexcept {
    while (!flag.load(std::memory_order_acquire)) {
        std::this_thread::yield();
    }
}

void wait_ns(uint64_t ns) noexcept {
    const uint64_t start = monotonic_now_ns();
    while (monotonic_now_ns() - start < ns) {
        std::this_thread::yield();
    }
}

struct AsyncWorkerTask {
    TaskNode node{};
    DoneFlag done{};
    void (*fn)(void*) noexcept = nullptr;
    void* user = nullptr;

    template <typename F>
    void launch(Engine& eng, F& f) noexcept {
        user = &f;
        fn = [](void* p) noexcept { (*static_cast<F*>(p))(); };
        auto work = [](uint32_t, void*, void* p) noexcept {
            auto* self = static_cast<AsyncWorkerTask*>(p);
            self->fn(self->user);
        };
        auto dtor = [](void* p) noexcept {
            static_cast<AsyncWorkerTask*>(p)->done.signal();
        };
        CHECK(eng.post_node_raw(
            node, Priority::p1_compute, LaneClass::fast, work, this, dtor).has_value());
    }

    void wait() const noexcept { done.wait(); }
};

template <typename F>
void run_on_worker_sync(Engine& eng, F&& f) noexcept {
    auto fn = std::forward<F>(f);
    AsyncWorkerTask task;
    task.launch(eng, fn);
    task.wait();
}

void pump_raw_cq_until_count(CompletionQueue& cq,
                             CqEventKind expected_kind,
                             std::size_t target_count,
                             uint64_t* out_last_tag,
                             slc_err_t* out_last_ec) noexcept {
    CqEvent buf[16]{};
    std::size_t seen = 0u;
    while (seen < target_count) {
        const CqDrainResult r = cq.drain(Span<CqEvent>(buf, 16u));
        for (std::size_t i = 0u; i < r.size(); ++i) {
            CHECK(buf[i].kind() == expected_kind);
            if (out_last_tag != nullptr) {
                *out_last_tag = buf[i].user_tag();
            }
            if (out_last_ec != nullptr) {
                *out_last_ec = buf[i].raw_op_ec();
            }
            ++seen;
        }
        if (r.empty()) {
            std::this_thread::yield();
        }
    }
}

// ============================================================================
// 1. monotonic_now_ns()
// ============================================================================
void test_monotonic_now_ns() noexcept {
    const uint64_t t0 = monotonic_now_ns();
    CHECK(t0 > 0u);
    wait_ns(2'000'000ULL);
    const uint64_t t1 = monotonic_now_ns();
    CHECK(t1 >= t0);
    CHECK((t1 - t0) >= 1'000'000ULL);
    std::printf("  [PASS] test_monotonic_now_ns\n");
}

// ============================================================================
// 2. RAII Timer (callback, arm_after_ms, arm_at_ns, cancel, re-arm in cb, move, replace, close_and_destroy)
// ============================================================================
struct RearmState {
    Timer* timer = nullptr;
    std::atomic<uint32_t> fires{0u};
    std::atomic<uint32_t> ctx_flags{0u};
    std::atomic<uint64_t> last_tag{0u};
    std::atomic<int32_t> rearm_rc{SLC_OK};
    DoneFlag done{};
};

void rearm_timer_cb(void* ctx, slc_err_t ec, uint64_t tag) noexcept {
    auto* st = static_cast<RearmState*>(ctx);
    CHECK(ec == SLC_OK);
    st->ctx_flags.store(slc_thread_context_flags(), std::memory_order_release);
    st->last_tag.store(tag, std::memory_order_release);
    const uint32_t n = st->fires.fetch_add(1u, std::memory_order_acq_rel) + 1u;
    if (n < 3u) {
        const uint64_t next_ns = monotonic_now_ns() + 2'000'000ULL;
        const Status s = st->timer->arm_at_ns(next_ns, ctx, tag + 1u);
        st->rearm_rc.store(s.raw_code(), std::memory_order_release);
    } else {
        st->done.signal();
    }
}

void test_timer_callback_and_rearm() noexcept {
    EngineConfig cfg{};
    cfg.compute_threads = 2u;
    auto eng_r = Engine::create(cfg);
    CHECK(eng_r.has_value());
    Engine& eng = *eng_r;

    // Basic callback + cancel + double cancel + close_and_destroy
    std::atomic<uint32_t> cancelled_cb_fires{0u};
    auto cb_noop = [](void* ctx, slc_err_t, uint64_t) noexcept {
        static_cast<std::atomic<uint32_t>*>(ctx)->fetch_add(1u, std::memory_order_relaxed);
    };
    auto t_r = Timer::create_callback(eng, cb_noop);
    CHECK(t_r.has_value());
    Timer t = std::move(*t_r);
    CHECK(t.valid());
    CHECK(t.mode() == TimerMode::callback);
    CHECK(t.ref().valid());
    CHECK(t.ref() == static_cast<TimerRef>(t));

    // Arm far in the future and cancel -> was_armed == true
    CHECK(t.arm_after_ms(60'000u, &cancelled_cb_fires, 42u).has_value());
    auto c1 = t.cancel_ex();
    CHECK(c1.has_value() && *c1 == true);
    // Cancelling again -> was_armed == false
    auto c2 = t.cancel_ex();
    CHECK(c2.has_value() && *c2 == false);
    CHECK(cancelled_cb_fires.load(std::memory_order_acquire) == 0u);

    // Move ctor & replace()
    auto t2_r = Timer::create_callback(eng, cb_noop);
    CHECK(t2_r.has_value());
    Timer t_moved(std::move(*t2_r));
    CHECK(t_moved.valid() && !t2_r->valid());
    CHECK(t.replace(std::move(t_moved)).has_value());
    CHECK(t.valid() && !t_moved.valid());
    CHECK(t.close_and_destroy().has_value());
    CHECK(!t.valid());

    // Re-arming from inside callback (zero heap allocations)
    RearmState rs{};
    auto rt_r = Timer::create_callback(eng, &rearm_timer_cb);
    CHECK(rt_r.has_value());
    Timer rt = std::move(*rt_r);
    rs.timer = &rt;

    {
        AllocScope alloc;
        CHECK(rt.arm_after_ms(2u, &rs, 100u).has_value());
        rs.done.wait();
        CHECK(alloc.count() == 0u);
    }
    CHECK(rs.fires.load(std::memory_order_acquire) == 3u);
    CHECK(rs.last_tag.load(std::memory_order_acquire) == 102u);
    CHECK(rs.rearm_rc.load(std::memory_order_acquire) == SLC_OK);
    const uint32_t fl = rs.ctx_flags.load(std::memory_order_acquire);
    CHECK((fl & SLC_THREAD_CTX_IN_TIMER) != 0u);
    CHECK((fl & SLC_THREAD_CTX_IN_CALLBACK) != 0u);
    CHECK(rt.close_and_destroy().has_value());

    // Deadlock guard: close_and_destroy() / destroy() from worker must return would_deadlock
    auto wt_r = Timer::create_callback(eng, cb_noop);
    CHECK(wt_r.has_value());
    Timer wt = std::move(*wt_r);
    std::atomic<int32_t> rc_close{SLC_OK};
    std::atomic<int32_t> rc_destroy{SLC_OK};
    run_on_worker_sync(eng, [&wt, &rc_close, &rc_destroy]() noexcept {
        rc_close.store(wt.close_and_destroy().raw_code(), std::memory_order_release);
        rc_destroy.store(wt.destroy().raw_code(), std::memory_order_release);
    });
    CHECK(rc_close.load(std::memory_order_acquire) == SLC_ERR_WOULD_DEADLOCK);
    CHECK(rc_destroy.load(std::memory_order_acquire) == SLC_ERR_WOULD_DEADLOCK);
    CHECK(wt.valid());
    CHECK(wt.close_and_destroy().has_value());

    std::printf("  [PASS] test_timer_callback_and_rearm\n");
}

// ============================================================================
// 3. CQ-mode Timer + CompletionQueue::stats() / CqRef::stats()
// ============================================================================
void test_timer_cq_mode_and_cq_stats() noexcept {
    EngineConfig cfg{};
    cfg.compute_threads = 2u;
    auto eng_r = Engine::create(cfg);
    CHECK(eng_r.has_value());
    Engine& eng = *eng_r;

    auto cq_r = CompletionQueue::create();
    CHECK(cq_r.has_value());
    CompletionQueue& cq = *cq_r;

    auto s0 = cq.stats();
    CHECK(s0.has_value());
    CHECK(s0->abi_version == SLC_ABI_VERSION_1_7);
    CHECK(!s0->closed);
    CHECK(s0->dropped_events == 0u);
    CHECK(s0->posted_events == 0u);
    CHECK(s0->popped_events == 0u);

    auto t_r = Timer::create_cq(eng, cq.ref());
    CHECK(t_r.has_value());
    Timer t = std::move(*t_r);
    CHECK(t.mode() == TimerMode::cq);

    // CQ-mode Timer must be rejected by TimerBackendTraits<Timer> (coro mode required)
    {
        sluice::cxx::detail::TimerCoroDispatchSlot slot{};
        uint8_t h = 0u;
        auto noop = [](void*, slc_err_t) noexcept {};
        const slc_err_t bad_rc = TimerBackendTraits<Timer>::arm(t, 10u, slot, noop, nullptr, h);
        CHECK(bad_rc == SLC_ERR_INVALID_ARG);
    }

    // Arm CQ timer (relative ms) -> wait -> check stats -> drain
    CHECK(t.arm_after_ms(3u, nullptr, 777u).has_value());
    uint64_t last_tag = 0u;
    slc_err_t last_ec = SLC_ERR_INTERNAL;
    pump_raw_cq_until_count(cq, CqEventKind::timer, 1u, &last_tag, &last_ec);
    CHECK(last_tag == 777u);
    CHECK(last_ec == SLC_OK);

    auto s1 = cq.ref().stats();
    CHECK(s1.has_value());
    CHECK(s1->posted_events >= 1u);
    CHECK(s1->popped_events >= 1u);
    CHECK(s1->pending_events == 0u);
    CHECK(s1->dropped_events == 0u);
    CHECK(!s1->closed);

    // Arm CQ timer (absolute ns) & cancel -> no extra event posted
    CHECK(t.arm_at_ns(monotonic_now_ns() + 60'000'000'000ULL, nullptr, 888u).has_value());
    auto cancelled = t.cancel_ex();
    CHECK(cancelled.has_value() && *cancelled == true);

    CHECK(t.close_and_destroy().has_value());
    CHECK(cq.close().has_value());
    auto s2 = cq.stats();
    CHECK(s2.has_value());
    CHECK(s2->closed);
    CHECK(cq.destroy().has_value());

    std::printf("  [PASS] test_timer_cq_mode_and_cq_stats\n");
}

// ============================================================================
// 4. EngineConfig::enable_latency_hist & Engine::latency() / EngineRef::latency()
// ============================================================================
void test_engine_latency_hist() noexcept {
    // 4a. Disabled by default -> returns zeroed histograms with SLC_OK
    {
        EngineConfig cfg{};
        cfg.compute_threads = 2u;
        CHECK(!cfg.enable_latency_hist);
        auto eng_r = Engine::create(cfg);
        CHECK(eng_r.has_value());
        Engine& eng = *eng_r;

        run_on_worker_sync(eng, []() noexcept {});

        auto lat = eng.latency();
        CHECK(lat.has_value());
        CHECK(lat->queue_wait.total_samples() == 0u);
        CHECK(lat->exec.total_samples() == 0u);
    }

    // 4b. Opt-in enabled -> records queue-wait & exec samples
    {
        EngineConfig cfg{};
        cfg.compute_threads = 2u;
        cfg.enable_latency_hist = true;
        auto eng_r = Engine::create(cfg);
        CHECK(eng_r.has_value());
        Engine& eng = *eng_r;

        constexpr uint32_t kTasks = 8u;
        for (uint32_t i = 0u; i < kTasks; ++i) {
            run_on_worker_sync(eng, []() noexcept { wait_ns(100'000ULL); });
        }

        const auto lat = eng.latency();
        CHECK(lat.has_value());
        const EngineLatencyStats& stats = *lat;
        CHECK(stats.queue_wait.total_samples() >= kTasks);
        CHECK(stats.exec.total_samples() >= kTasks);

        const auto lat_ref = eng.ref().latency();
        CHECK(lat_ref.has_value());
        CHECK(lat_ref->queue_wait.total_samples() >= kTasks);

        const auto qw = eng.queue_wait_latency();
        const auto ex_h = eng.exec_latency();
        CHECK(qw.has_value() && qw->total_samples() >= kTasks);
        CHECK(ex_h.has_value() && ex_h->total_samples() >= kTasks);
    }

    std::printf("  [PASS] test_engine_latency_hist\n");
}

// ============================================================================
// 5. Native C++20 sleep_for (Engine & Timer backends, zero heap alloc)
// ============================================================================
struct SleepOutcome {
    Status status = Status::ok();
    uint32_t resume_ctx = 0u;
    uint64_t elapsed_ns = 0u;
};

Task<SleepOutcome> coro_sleep_engine(std::allocator_arg_t, TestPool&,
                                     EngineScheduler sched,
                                     uint64_t ms) noexcept {
    const uint64_t t0 = monotonic_now_ns();
    const Status st = co_await sleep_for(sched, DurationMs::from_ms(ms));
    co_return SleepOutcome{st, slc_thread_context_flags(), monotonic_now_ns() - t0};
}

Task<SleepOutcome> coro_sleep_engine_cq(std::allocator_arg_t, TestPool&,
                                        CoroCqDispatcher& cq,
                                        Engine& eng,
                                        uint64_t ms) noexcept {
    const uint64_t t0 = monotonic_now_ns();
    const Status st = co_await sleep_for(cq, eng, DurationMs::from_ms(ms));
    co_return SleepOutcome{st, slc_thread_context_flags(), monotonic_now_ns() - t0};
}

Task<SleepOutcome> coro_sleep_timer_engine(std::allocator_arg_t, TestPool&,
                                           Timer& timer,
                                           EngineScheduler sched,
                                           uint64_t ms) noexcept {
    const uint64_t t0 = monotonic_now_ns();
    const Status st = co_await sleep_for(timer, DurationMs::from_ms(ms), sched);
    co_return SleepOutcome{st, slc_thread_context_flags(), monotonic_now_ns() - t0};
}

Task<SleepOutcome> coro_sleep_timer_cq(std::allocator_arg_t, TestPool&,
                                       Timer& timer,
                                       CoroCqDispatcher& cq,
                                       uint64_t ms) noexcept {
    const uint64_t t0 = monotonic_now_ns();
    const Status st = co_await sleep_for(timer, DurationMs::from_ms(ms), cq);
    co_return SleepOutcome{st, slc_thread_context_flags(), monotonic_now_ns() - t0};
}

Task<SleepOutcome> coro_sleep_cancel_engine(std::allocator_arg_t, TestPool&,
                                            EngineScheduler sched,
                                            CancelToken cancel,
                                            std::atomic<bool>* started) noexcept {
    started->store(true, std::memory_order_release);
    const uint64_t t0 = monotonic_now_ns();
    const Status st = co_await sleep_for(sched, DurationMs::from_ms(30'000u), cancel);
    co_return SleepOutcome{st, slc_thread_context_flags(), monotonic_now_ns() - t0};
}

Task<SleepOutcome> coro_sleep_cancel_timer(std::allocator_arg_t, TestPool&,
                                           Timer& timer,
                                           EngineScheduler sched,
                                           CancelToken cancel,
                                           std::atomic<bool>* started) noexcept {
    started->store(true, std::memory_order_release);
    const uint64_t t0 = monotonic_now_ns();
    const Status st = co_await sleep_for(timer, DurationMs::from_ms(30'000u), sched, cancel);
    co_return SleepOutcome{st, slc_thread_context_flags(), monotonic_now_ns() - t0};
}

void warmup_engine_timer_op(Engine& eng) noexcept {
    DoneFlag done{};
    OpStorage op_st{};
    slc_op_t op = nullptr;
    auto cb = [](void* ctx, slc_err_t, uint64_t) noexcept {
        static_cast<DoneFlag*>(ctx)->signal();
    };
    const slc_err_t rc = slc_timer_arm_op(
        eng.native_handle(), 1u, SLC_TIMER_ARM_RELATIVE_MS, nullptr, op_st.raw(), cb, &done, &op);
    CHECK(rc == SLC_PENDING);
    done.wait();
}

void test_coro_sleep_for_engine_and_timer() noexcept {
    EngineConfig cfg{};
    cfg.compute_threads = 2u;
    auto eng_r = Engine::create(cfg);
    CHECK(eng_r.has_value());
    Engine& eng = *eng_r;
    const EngineScheduler sched(eng);

    warmup_engine_timer_op(eng);

    CoroCqDispatcher cq_disp;
    CHECK(cq_disp.init().has_value());

    auto timer_r = Timer::create_coro(eng);
    CHECK(timer_r.has_value());
    Timer coro_timer = std::move(*timer_r);
    CHECK(coro_timer.mode() == TimerMode::coro);

    static TestPool pool;

    // 5a. EngineScheduler sleep_for -> resumed on worker thread, never slc-timer, 0 alloc
    {
        AllocScope alloc;
        const SleepOutcome out = coro::sync_wait(
            coro_sleep_engine(std::allocator_arg, pool, sched, 5u));
        CHECK(alloc.count() == 0u);
        CHECK(out.status.has_value());
        CHECK((out.resume_ctx & SLC_THREAD_CTX_IN_WORKER) != 0u);
        CHECK((out.resume_ctx & SLC_THREAD_CTX_IN_TIMER) == 0u);
        CHECK((out.resume_ctx & SLC_THREAD_CTX_IN_CALLBACK) == 0u);
        CHECK(out.elapsed_ns >= 2'000'000ULL);
    }

    // 5b. CoroCqDispatcher + Engine sleep_for -> resumed on CQ consumer thread, 0 alloc
    {
        AllocScope alloc;
        const SleepOutcome out = coro::sync_wait(
            coro_sleep_engine_cq(std::allocator_arg, pool, cq_disp, eng, 5u), cq_disp);
        CHECK(alloc.count() == 0u);
        CHECK(out.status.has_value());
        CHECK((out.resume_ctx & SLC_THREAD_CTX_IN_TIMER) == 0u);
        CHECK((out.resume_ctx & SLC_THREAD_CTX_IN_CALLBACK) == 0u);
        CHECK(out.elapsed_ns >= 2'000'000ULL);
    }

    // 5c. Timer backend + EngineScheduler -> resumed on worker thread, 0 alloc
    {
        AllocScope alloc;
        const SleepOutcome out = coro::sync_wait(
            coro_sleep_timer_engine(std::allocator_arg, pool, coro_timer, sched, 5u));
        CHECK(alloc.count() == 0u);
        CHECK(out.status.has_value());
        CHECK((out.resume_ctx & SLC_THREAD_CTX_IN_WORKER) != 0u);
        CHECK((out.resume_ctx & SLC_THREAD_CTX_IN_TIMER) == 0u);
    }

    // 5d. Timer backend + CoroCqDispatcher -> resumed on CQ consumer thread, 0 alloc
    {
        AllocScope alloc;
        const SleepOutcome out = coro::sync_wait(
            coro_sleep_timer_cq(std::allocator_arg, pool, coro_timer, cq_disp, 5u), cq_disp);
        CHECK(alloc.count() == 0u);
        CHECK(out.status.has_value());
        CHECK((out.resume_ctx & SLC_THREAD_CTX_IN_TIMER) == 0u);
    }

    // 5e. Mid-flight cancel of Engine sleep_for (canceller runs on Engine worker, zero thread spawn!)
    {
        CancelSource cs;
        std::atomic<bool> started{false};
        auto cfn = [&cs, &started]() noexcept {
            wait_atomic_true(started);
            wait_ns(3'000'000ULL);
            (void)cs.request_cancel(Error::cancelled);
        };
        AsyncWorkerTask ctask;
        AllocScope alloc;
        ctask.launch(eng, cfn);
        const SleepOutcome out = coro::sync_wait(
            coro_sleep_cancel_engine(std::allocator_arg, pool, sched, cs.token(), &started));
        ctask.wait();
        CHECK(alloc.count() == 0u);
        CHECK(!out.status.has_value());
        CHECK(out.status.error() == Error::cancelled);
        CHECK(out.elapsed_ns < 5'000'000'000ULL);
    }

    // 5f. Mid-flight cancel of Timer sleep_for
    {
        CancelSource cs;
        std::atomic<bool> started{false};
        auto cfn = [&cs, &started]() noexcept {
            wait_atomic_true(started);
            wait_ns(3'000'000ULL);
            (void)cs.request_cancel(Error::cancelled);
        };
        AsyncWorkerTask ctask;
        AllocScope alloc;
        ctask.launch(eng, cfn);
        const SleepOutcome out = coro::sync_wait(
            coro_sleep_cancel_timer(
                std::allocator_arg, pool, coro_timer, sched, cs.token(), &started));
        ctask.wait();
        CHECK(alloc.count() == 0u);
        CHECK(!out.status.has_value());
        CHECK(out.status.error() == Error::cancelled);
        CHECK(out.elapsed_ns < 5'000'000'000ULL);
    }

    CHECK(coro_timer.close_and_destroy().has_value());
    CHECK(cq_disp.shutdown().has_value());

    std::printf("  [PASS] test_coro_sleep_for_engine_and_timer\n");
}

// ============================================================================
// 6. Native C++20 with_timeout (Engine & Timer backends, zero heap alloc)
// ============================================================================
Task<Expected<int, Error>> fast_child(std::allocator_arg_t, TestPool&, int val) noexcept {
    co_return Expected<int, Error>(val);
}

Task<Expected<int, Error>> slow_cancelable_child(std::allocator_arg_t, TestPool&,
                                                 EngineScheduler sched) noexcept {
    const Status st = co_await sleep_for(sched, DurationMs::from_ms(30'000u));
    if (!st) {
        co_return st.error();
    }
    co_return Expected<int, Error>(99);
}

Task<WhenAllSlotResult<Expected<int, Error>>> coro_with_timeout_engine_ok(
    std::allocator_arg_t, TestPool& pool, EngineScheduler sched) noexcept {
    co_return co_await with_timeout(
        sched, DurationMs::from_ms(10'000u), fast_child(std::allocator_arg, pool, 42));
}

Task<WhenAllSlotResult<Expected<int, Error>>> coro_with_timeout_engine_expire(
    std::allocator_arg_t, TestPool& pool, EngineScheduler sched) noexcept {
    co_return co_await with_timeout(
        sched, DurationMs::from_ms(15u), slow_cancelable_child(std::allocator_arg, pool, sched));
}

Task<WhenAllSlotResult<Expected<int, Error>>> coro_with_timeout_engine_cq_expire(
    std::allocator_arg_t, TestPool& pool, CoroCqDispatcher& cq, EngineScheduler sched) noexcept {
    co_return co_await with_timeout(
        cq, sched, DurationMs::from_ms(15u), slow_cancelable_child(std::allocator_arg, pool, sched));
}

Task<WhenAllSlotResult<Expected<int, Error>>> coro_with_timeout_timer_ok(
    std::allocator_arg_t, TestPool& pool, Timer& timer, EngineScheduler sched) noexcept {
    co_return co_await with_timeout(
        timer, DurationMs::from_ms(10'000u), sched, fast_child(std::allocator_arg, pool, 73));
}

Task<WhenAllSlotResult<Expected<int, Error>>> coro_with_timeout_timer_expire(
    std::allocator_arg_t, TestPool& pool, Timer& timer, EngineScheduler sched) noexcept {
    co_return co_await with_timeout(
        timer, DurationMs::from_ms(15u), sched, slow_cancelable_child(std::allocator_arg, pool, sched));
}

void test_coro_with_timeout_engine_and_timer() noexcept {
    EngineConfig cfg{};
    cfg.compute_threads = 2u;
    auto eng_r = Engine::create(cfg);
    CHECK(eng_r.has_value());
    Engine& eng = *eng_r;
    const EngineScheduler sched(eng);

    warmup_engine_timer_op(eng);

    CoroCqDispatcher cq_disp;
    CHECK(cq_disp.init().has_value());

    auto timer_r = Timer::create_coro(eng);
    CHECK(timer_r.has_value());
    Timer coro_timer = std::move(*timer_r);

    static TestPool pool;

    // 6a. Engine backend: child finishes before timeout
    {
        AllocScope alloc;
        auto res = coro::sync_wait(
            coro_with_timeout_engine_ok(std::allocator_arg, pool, sched));
        CHECK(alloc.count() == 0u);
        CHECK(res.has_value());
        CHECK(*res == 42);
    }

    // 6b. Engine backend: timeout expires and cancels child
    {
        AllocScope alloc;
        auto res = coro::sync_wait(
            coro_with_timeout_engine_expire(std::allocator_arg, pool, sched));
        CHECK(alloc.count() == 0u);
        CHECK(!res.has_value());
        CHECK(res.error() == Error::timeout);
    }

    // 6c. Engine backend + CoroCqDispatcher: timeout expires
    {
        AllocScope alloc;
        auto res = coro::sync_wait(
            coro_with_timeout_engine_cq_expire(std::allocator_arg, pool, cq_disp, sched), cq_disp);
        CHECK(alloc.count() == 0u);
        CHECK(!res.has_value());
        CHECK(res.error() == Error::timeout);
    }

    // 6d. Timer backend: child finishes before timeout
    {
        AllocScope alloc;
        auto res = coro::sync_wait(
            coro_with_timeout_timer_ok(std::allocator_arg, pool, coro_timer, sched));
        CHECK(alloc.count() == 0u);
        CHECK(res.has_value());
        CHECK(*res == 73);
    }

    // 6e. Timer backend: timeout expires and cancels child
    {
        AllocScope alloc;
        auto res = coro::sync_wait(
            coro_with_timeout_timer_expire(std::allocator_arg, pool, coro_timer, sched));
        CHECK(alloc.count() == 0u);
        CHECK(!res.has_value());
        CHECK(res.error() == Error::timeout);
    }

    CHECK(coro_timer.close_and_destroy().has_value());
    CHECK(cq_disp.shutdown().has_value());

    std::printf("  [PASS] test_coro_with_timeout_engine_and_timer\n");
}

// ============================================================================
// 7. execution::schedule_after / schedule_at (zero heap alloc)
// ============================================================================
void test_execution_schedule_after_and_at() noexcept {
    EngineConfig cfg{};
    cfg.compute_threads = 2u;
    auto eng_r = Engine::create(cfg);
    CHECK(eng_r.has_value());
    Engine& eng = *eng_r;

    warmup_engine_timer_op(eng);

    // 7a. Default resume_on_engine = true -> runs on worker thread, 0 alloc
    {
        std::atomic<uint32_t> ctx_flags{0u};
        AllocScope alloc;
        auto r = ex::sync_wait(
            ex::schedule_after(eng, 5u) |
            ex::then([&ctx_flags]() noexcept -> int {
                ctx_flags.store(slc_thread_context_flags(), std::memory_order_release);
                return 123;
            }));
        CHECK(alloc.count() == 0u);
        CHECK(r.has_value() && *r == 123);
        const uint32_t fl = ctx_flags.load(std::memory_order_acquire);
        CHECK((fl & SLC_THREAD_CTX_IN_WORKER) != 0u);
        CHECK((fl & SLC_THREAD_CTX_IN_TIMER) == 0u);
        CHECK((fl & SLC_THREAD_CTX_IN_CALLBACK) == 0u);
    }

    // 7b. Inline callback mode (resume_on_engine = false) -> runs on slc-timer, 0 alloc
    {
        std::atomic<uint32_t> ctx_flags{0u};
        ex::TimerScheduleOpts opts{};
        opts.resume_on_engine = false;
        AllocScope alloc;
        auto r = ex::sync_wait(
            ex::schedule_after(eng.ref(), 5u, opts) |
            ex::then([&ctx_flags]() noexcept -> int {
                ctx_flags.store(slc_thread_context_flags(), std::memory_order_release);
                return 456;
            }));
        CHECK(alloc.count() == 0u);
        CHECK(r.has_value() && *r == 456);
        const uint32_t fl = ctx_flags.load(std::memory_order_acquire);
        CHECK((fl & SLC_THREAD_CTX_IN_TIMER) != 0u);
        CHECK((fl & SLC_THREAD_CTX_IN_CALLBACK) != 0u);
    }

    // 7c. schedule_at with absolute monotonic ns deadline, 0 alloc
    {
        const uint64_t target_ns = monotonic_now_ns() + 5'000'000ULL;
        AllocScope alloc;
        auto r = ex::sync_wait(
            ex::schedule_at(eng, target_ns) |
            ex::then([]() noexcept -> int { return 789; }));
        CHECK(alloc.count() == 0u);
        CHECK(r.has_value() && *r == 789);
    }

    // 7d. Reject CQ in attrs (mutually exclusive with callback mode)
    {
        auto cq_r = CompletionQueue::create();
        CHECK(cq_r.has_value());
        ex::TimerScheduleOpts bad_opts{};
        bad_opts.attrs.cq = cq_r->ref();
        auto r = ex::sync_wait(ex::schedule_after(eng, 5u, bad_opts));
        CHECK(!r.has_value() && r.error() == Error::invalid_arg);
        CHECK(cq_r->close().has_value());
        CHECK(cq_r->destroy().has_value());
    }

    // 7e. Deadlock guard: sync_wait(schedule_after(...)) inside worker returns would_deadlock
    {
        std::atomic<int32_t> worker_rc{SLC_OK};
        run_on_worker_sync(eng, [&eng, &worker_rc]() noexcept {
            const Status s = ex::sync_wait(ex::schedule_after(eng, 5u));
            worker_rc.store(s.raw_code(), std::memory_order_release);
        });
        CHECK(worker_rc.load(std::memory_order_acquire) == SLC_ERR_WOULD_DEADLOCK);
    }

    std::printf("  [PASS] test_execution_schedule_after_and_at\n");
}

} // namespace

int main() {
    std::printf("=== test_v09_cxx_timer_coro ===\n");
    test_monotonic_now_ns();
    test_timer_callback_and_rearm();
    test_timer_cq_mode_and_cq_stats();
    test_engine_latency_hist();
    test_coro_sleep_for_engine_and_timer();
    test_coro_with_timeout_engine_and_timer();
    test_execution_schedule_after_and_at();
    std::printf("=== ALL PASSED ===\n");
    return 0;
}
