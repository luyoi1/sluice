// v1.1.0 modules/coro_ext Wave 4B test suite:
//   - combinators.hpp: with_timeout, when_any (dual-branch quiesce, cancel cascade, 0-alloc)
//   - stream_ops.hpp:  take, filter, transform, batch (lazy zero-heap pull adapters)
// Compiled in both no-exceptions/no-RTTI/forbid-heap-alloc and _exc parity modes.

#include <atomic>
#include <cstdint>
#include <cstdio>
#include <cstdlib>
#include <memory>
#include <new>
#include <thread>
#include <type_traits>
#include <utility>

#define SLUICE_CXX_ON_DTOR_ERROR(handle_name, err) \
    std::fprintf(stderr, "DTOR ERROR [%s]: %s (%d)\n", \
                 (handle_name), sluice::cxx::error_string(err), sluice::cxx::to_raw(err))

#include <sluice/coro_ext.hpp>

using namespace sluice::cxx;
using namespace sluice::cxx::coro;
using namespace sluice::coro_ext;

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

inline void* aligned_alloc_raw(std::size_t align, std::size_t sz) noexcept {
    const std::size_t actual_sz = sz ? sz : 1u;
#if defined(_WIN32)
    return _aligned_malloc(actual_sz, align);
#else
    void* p = nullptr;
    const std::size_t eff_align = (align < sizeof(void*)) ? sizeof(void*) : align;
    if (posix_memalign(&p, eff_align, actual_sz) != 0) {
        return nullptr;
    }
    return p;
#endif
}

inline void aligned_free_raw(void* p) noexcept {
#if defined(_WIN32)
    _aligned_free(p);
#else
    std::free(p);
#endif
}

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

void operator delete(void* p) noexcept { std::free(p); }
void operator delete(void* p, std::size_t) noexcept { std::free(p); }

#if defined(__cpp_aligned_new) && (__cpp_aligned_new >= 201606L)
void* operator new(std::size_t sz, std::align_val_t align) {
    if (g_track_alloc.load(std::memory_order_relaxed) != 0u) {
        g_alloc_count.fetch_add(1u, std::memory_order_relaxed);
    }
    void* p = aligned_alloc_raw(static_cast<std::size_t>(align), sz);
    if (!p) {
        std::abort();
    }
    return p;
}

void* operator new(std::size_t sz, std::align_val_t align, const std::nothrow_t&) noexcept {
    if (g_track_alloc.load(std::memory_order_relaxed) != 0u) {
        g_alloc_count.fetch_add(1u, std::memory_order_relaxed);
    }
    return aligned_alloc_raw(static_cast<std::size_t>(align), sz);
}

void operator delete(void* p, std::align_val_t) noexcept { aligned_free_raw(p); }
void operator delete(void* p, std::size_t, std::align_val_t) noexcept { aligned_free_raw(p); }
void operator delete(void* p, std::align_val_t, const std::nothrow_t&) noexcept {
    aligned_free_raw(p);
}
#endif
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

using TestPool = CoroFramePool<131072u, 24u>;

Engine make_engine(uint32_t workers = 4u) {
    EngineConfig cfg{};
    cfg.compute_threads = workers;
    auto res = Engine::create(cfg);
    CHECK(res.has_value());
    return std::move(*res);
}

Task<int> delayed_value(std::allocator_arg_t,
                        TestPool&,
                        EngineScheduler sched,
                        uint64_t delay_ms,
                        int value,
                        std::atomic<bool>& exited,
                        std::atomic<bool>& saw_cancel) noexcept {
    const auto& env = co_await current_env();
    const Status st = co_await sleep_for(sched, delay_ms, env.cancel);
    if (!st) {
        saw_cancel.store(true, std::memory_order_release);
        exited.store(true, std::memory_order_release);
        co_return -1;
    }
    exited.store(true, std::memory_order_release);
    co_return value;
}

Task<void> delayed_void(std::allocator_arg_t,
                        TestPool&,
                        EngineScheduler sched,
                        uint64_t delay_ms,
                        std::atomic<bool>& exited,
                        std::atomic<bool>& saw_cancel) noexcept {
    const auto& env = co_await current_env();
    const Status st = co_await sleep_for(sched, delay_ms, env.cancel);
    if (!st) {
        saw_cancel.store(true, std::memory_order_release);
    }
    exited.store(true, std::memory_order_release);
    co_return;
}

Task<void> timer_warmup_coro(std::allocator_arg_t, TestPool&, EngineScheduler sched) noexcept {
    (void)co_await sleep_for(sched, 1u);
    co_return;
}

void warmup_engine_timer(Engine& eng, TestPool& pool) {
    EngineScheduler sched{eng.native_handle()};
    sync_wait(timer_warmup_coro(std::allocator_arg, pool, sched));
}

// ============================================================================
// 1. with_timeout tests
// ============================================================================

void test_with_timeout_win_and_expire() {
    auto pool = std::make_unique<TestPool>();
    auto eng = make_engine(4u);
    warmup_engine_timer(eng, *pool);
    EngineScheduler sched{eng.native_handle()};

    auto driver = [&](std::allocator_arg_t, TestPool&) -> Task<Status> {
        // 1a. Task<int> wins before timeout
        {
            std::atomic<bool> exited{false};
            std::atomic<bool> saw_cancel{false};
            auto res = co_await sluice::coro_ext::with_timeout(
                delayed_value(std::allocator_arg, *pool, sched, 2u, 42,
                              exited, saw_cancel),
                eng.ref(),
                500u);
            CHECK(res.has_value() && *res == 42);
            CHECK(exited.load(std::memory_order_acquire));
            CHECK(!saw_cancel.load(std::memory_order_acquire));
        }

        // 1b. Task<void> wins before timeout
        {
            std::atomic<bool> exited{false};
            std::atomic<bool> saw_cancel{false};
            const Status res = co_await sluice::coro_ext::with_timeout(
                delayed_void(std::allocator_arg, *pool, sched, 2u,
                             exited, saw_cancel),
                eng.ref(),
                500u);
            CHECK(res);
            CHECK(exited.load(std::memory_order_acquire));
            CHECK(!saw_cancel.load(std::memory_order_acquire));
        }

        // 1c. Timer wins -> cancels child and STRICTLY waits for child quiesce (no UAF)
        {
            std::atomic<bool> exited{false};
            std::atomic<bool> saw_cancel{false};
            auto res = co_await sluice::coro_ext::with_timeout(
                delayed_value(std::allocator_arg, *pool, sched, 5000u, 99,
                              exited, saw_cancel),
                eng.ref(),
                10u);
            CHECK(!res.has_value() && res.error() == Error::timeout);
            // Quiesce invariant: child MUST have already exited before caller resumed!
            CHECK(exited.load(std::memory_order_acquire));
            CHECK(saw_cancel.load(std::memory_order_acquire));
        }

        // 1d. Zero timeout expires immediately without launching child
        {
            std::atomic<bool> exited{false};
            std::atomic<bool> saw_cancel{false};
            auto res = co_await sluice::coro_ext::with_timeout(
                delayed_value(std::allocator_arg, *pool, sched, 1u, 7,
                              exited, saw_cancel),
                eng.ref(),
                0u);
            CHECK(!res.has_value() && res.error() == Error::timeout);
            CHECK(!exited.load(std::memory_order_acquire));
        }

        co_return Status::ok();
    };

    AllocScope alloc;
    const Status st = sync_wait(driver(std::allocator_arg, *pool));
    CHECK(st);
    CHECK(alloc.count() == 0u);
    CHECK(pool->in_use() == 0u);
    std::printf("  [PASS] test_with_timeout_win_and_expire\n");
}

void test_with_timeout_cq_dispatcher() {
    auto pool = std::make_unique<TestPool>();
    auto eng = make_engine(2u);
    warmup_engine_timer(eng, *pool);
    EngineScheduler sched{eng.native_handle()};

    CoroCqDispatcher disp;
    CHECK(disp.init().has_value());

    auto driver = [&](std::allocator_arg_t, TestPool&) -> Task<Status> {
        std::atomic<bool> exited{false};
        std::atomic<bool> saw_cancel{false};
        auto res = co_await sluice::coro_ext::with_timeout(
            delayed_value(std::allocator_arg, *pool, sched, 5000u, 11,
                          exited, saw_cancel),
            disp,
            eng.ref(),
            10u);
        CHECK(!res.has_value() && res.error() == Error::timeout);
        CHECK(exited.load(std::memory_order_acquire));
        CHECK(saw_cancel.load(std::memory_order_acquire));
        co_return Status::ok();
    };

    AllocScope alloc;
    const Status st = sync_wait(driver(std::allocator_arg, *pool), disp);
    CHECK(st);
    CHECK(alloc.count() == 0u);
    CHECK(pool->in_use() == 0u);
    CHECK(disp.shutdown().has_value());
    std::printf("  [PASS] test_with_timeout_cq_dispatcher\n");
}

// ============================================================================
// 2. when_any tests
// ============================================================================

void test_when_any_race_and_quiesce() {
    auto pool = std::make_unique<TestPool>();
    auto eng = make_engine(4u);
    warmup_engine_timer(eng, *pool);
    EngineScheduler sched{eng.native_handle()};

    auto driver = [&](std::allocator_arg_t, TestPool&) -> Task<Status> {
        // 2a. Branch A wins, cancels B, waits for B quiesce
        {
            std::atomic<bool> a_exited{false}, a_cancel{false};
            std::atomic<bool> b_exited{false}, b_cancel{false};
            auto res = co_await sluice::coro_ext::when_any(
                delayed_value(std::allocator_arg, *pool, sched, 2u, 101,
                              a_exited, a_cancel),
                delayed_value(std::allocator_arg, *pool, sched, 5000u, 202,
                              b_exited, b_cancel),
                sched);
            CHECK(res.has_winner() && res.is<0u>());
            CHECK(res.get<0u>() == 101);
            CHECK(a_exited.load(std::memory_order_acquire));
            CHECK(b_exited.load(std::memory_order_acquire));
            CHECK(b_cancel.load(std::memory_order_acquire));
        }

        // 2b. Branch B (Task<void>) wins against slow Branch A (Task<int>)
        {
            std::atomic<bool> a_exited{false}, a_cancel{false};
            std::atomic<bool> b_exited{false}, b_cancel{false};
            auto res = co_await sluice::coro_ext::when_any(
                delayed_value(std::allocator_arg, *pool, sched, 5000u, 303,
                              a_exited, a_cancel),
                delayed_void(std::allocator_arg, *pool, sched, 2u,
                             b_exited, b_cancel),
                sched);
            CHECK(res.has_winner() && res.is<1u>());
            CHECK(res.get<1u>());
            CHECK(a_exited.load(std::memory_order_acquire));
            CHECK(a_cancel.load(std::memory_order_acquire));
            CHECK(b_exited.load(std::memory_order_acquire));
        }

        // 2c. Ambient parent cancel cancels both branches and quiesces both
        {
            CancelSource cs;
            std::atomic<bool> a_exited{false}, a_cancel{false};
            std::atomic<bool> b_exited{false}, b_cancel{false};
            (void)cs.request_cancel(Error::cancelled);
            auto res = co_await sluice::coro_ext::when_any(
                delayed_value(std::allocator_arg, *pool, sched, 5000u, 1,
                              a_exited, a_cancel),
                delayed_value(std::allocator_arg, *pool, sched, 5000u, 2,
                              b_exited, b_cancel),
                sched,
                cs.token());
            CHECK(!res.has_winner());
            CHECK(res.error() == Error::cancelled);
            CHECK(!a_exited.load(std::memory_order_acquire));
            CHECK(!b_exited.load(std::memory_order_acquire));
        }

        co_return Status::ok();
    };

    AllocScope alloc;
    const Status st = sync_wait(driver(std::allocator_arg, *pool));
    CHECK(st);
    CHECK(alloc.count() == 0u);
    CHECK(pool->in_use() == 0u);
    std::printf("  [PASS] test_when_any_race_and_quiesce\n");
}

// ============================================================================
// 3. stream_ops.hpp tests (take / filter / transform / batch)
// ============================================================================

AsyncGenerator<int> iota_gen(std::allocator_arg_t, TestPool&, int start, int count) noexcept {
    for (int i = 0; i < count; ++i) {
        co_yield start + i;
    }
}

AsyncGenerator<int> failing_gen(std::allocator_arg_t, TestPool&, int good_count) noexcept {
    for (int i = 0; i < good_count; ++i) {
        co_yield i + 1;
    }
    co_await fail(Error::overloaded);
}

void test_stream_ops_composed_zero_alloc() {
    auto pool = std::make_unique<TestPool>();

    auto driver = [&](std::allocator_arg_t, TestPool&) -> Task<Status> {
        // Pipeline: iota(1..20) -> filter(even) -> transform(x * 10) -> take(5)
        // Expected: 20, 40, 60, 80, 100
        auto gen = iota_gen(std::allocator_arg, *pool, 1, 20);
        auto evens = filter(gen, [](int x) noexcept { return (x % 2) == 0; });
        auto scaled = transform(evens, [](int x) noexcept -> uint64_t {
            return static_cast<uint64_t>(x) * 10u;
        });
        auto top5 = take(scaled, 5u);

        uint64_t expected[5] = {20u, 40u, 60u, 80u, 100u};
        std::size_t idx = 0u;
        for (;;) {
            auto r = co_await top5.next();
            if (r.is_end()) {
                break;
            }
            CHECK(r.has_item());
            CHECK(idx < 5u);
            CHECK(r.value() == expected[idx]);
            ++idx;
        }
        CHECK(idx == 5u);
        CHECK(top5.remaining() == 0u);

        // take(0) immediately ends without pulling
        auto gen0 = iota_gen(std::allocator_arg, *pool, 1, 5);
        auto t0 = take(gen0, 0u);
        auto r0 = co_await t0.next();
        CHECK(r0.is_end());

        // NB-6: Verify noexcept propagation on TransformStream / TakeStream and
        // non-throwing contract on FilterStream under both -fno-exceptions and _exc builds.
        {
            struct ThrowingMap {
                int operator()(int x) const { return x + 1; }
            };
            struct NothrowMap {
                int operator()(int x) const noexcept { return x + 1; }
            };
            auto g_chk = iota_gen(std::allocator_arg, *pool, 1, 3);
            auto tr_nt = transform(g_chk, NothrowMap{});
            auto tk_nt = take(tr_nt, 2u);
            static_assert(noexcept(tr_nt.next().await_resume()));
            static_assert(noexcept(tk_nt.next().await_resume()));

            auto tr_th = transform(g_chk, ThrowingMap{});
            auto tk_th = take(tr_th, 2u);
            static_assert(!noexcept(tr_th.next().await_resume()));
            static_assert(!noexcept(tk_th.next().await_resume()));
            static_assert(noexcept(evens.next().await_resume()));
            (void)tk_nt;
            (void)tk_th;
        }

        co_return Status::ok();
    };

    AllocScope alloc;
    const Status st = sync_wait(driver(std::allocator_arg, *pool));
    CHECK(st);
    CHECK(alloc.count() == 0u);
    CHECK(pool->in_use() == 0u);
    std::printf("  [PASS] test_stream_ops_composed_zero_alloc\n");
}

void test_stream_ops_batch_and_error() {
    auto pool = std::make_unique<TestPool>();

    auto driver = [&](std::allocator_arg_t, TestPool&) -> Task<Status> {
        // 3a. Full batches + trailing partial batch
        {
            auto gen = iota_gen(std::allocator_arg, *pool, 10, 7); // 10..16
            int buf[3]{};
            auto bs = batch(gen, Span<int>(buf, 3u));

            auto b1 = co_await bs.next();
            CHECK(b1.has_item() && b1.value().size() == 3u);
            CHECK(b1.value()[0] == 10 && b1.value()[1] == 11 && b1.value()[2] == 12);

            auto b2 = co_await bs.next();
            CHECK(b2.has_item() && b2.value().size() == 3u);
            CHECK(b2.value()[0] == 13 && b2.value()[1] == 14 && b2.value()[2] == 15);

            auto b3 = co_await bs.next();
            CHECK(b3.has_item() && b3.value().size() == 1u);
            CHECK(b3.value()[0] == 16);

            auto b4 = co_await bs.next();
            CHECK(b4.is_end());
        }

        // 3b. Error after partial batch: deliver partial batch first, then error on next pull
        {
            auto gen = failing_gen(std::allocator_arg, *pool, 2); // yields 1, 2 then Error::overloaded
            int buf[4]{};
            auto bs = batch(gen, Span<int>(buf, 4u));

            auto b1 = co_await bs.next();
            CHECK(b1.has_item() && b1.value().size() == 2u);
            CHECK(b1.value()[0] == 1 && b1.value()[1] == 2);

            auto b2 = co_await bs.next();
            CHECK(b2.is_error() && b2.error() == Error::overloaded);

            auto b3 = co_await bs.next();
            CHECK(b3.is_end());
        }

        // 3c. One-shot co_await batch(gen, buf) + empty span returns invalid_arg
        {
            auto gen = iota_gen(std::allocator_arg, *pool, 1, 5);
            int buf[2]{};
            auto b1 = co_await batch(gen, Span<int>(buf, 2u));
            CHECK(b1.has_item() && b1.value().size() == 2u);
            CHECK(b1.value()[0] == 1 && b1.value()[1] == 2);

            auto bad = co_await batch(gen, Span<int>{});
            CHECK(bad.is_error() && bad.error() == Error::invalid_arg);
        }

        co_return Status::ok();
    };

    AllocScope alloc;
    const Status st = sync_wait(driver(std::allocator_arg, *pool));
    CHECK(st);
    CHECK(alloc.count() == 0u);
    CHECK(pool->in_use() == 0u);
    std::printf("  [PASS] test_stream_ops_batch_and_error\n");
}

void test_stream_ops_async_channel_suspension() {
    auto pool = std::make_unique<TestPool>();
    auto eng = make_engine(2u);
    EngineScheduler sched{eng.native_handle()};
    AsyncChannel<int, 4u> ch;

    std::thread producer([&]() {
        for (int i = 1; i <= 10; ++i) {
            while (!ch.try_send(int{i})) {
                std::this_thread::yield();
            }
        }
        ch.close();
    });

    auto driver = [&](std::allocator_arg_t, TestPool&) -> Task<Status> {
        auto gen = from_channel(std::allocator_arg, *pool, ch, sched);
        auto odds = filter(gen, [](int x) noexcept { return (x % 2) != 0; });
        int buf[2]{};
        auto bs = batch(odds, Span<int>(buf, 2u));

        int total = 0;
        int batches = 0;
        for (;;) {
            auto r = co_await bs.next();
            if (r.is_end()) {
                break;
            }
            CHECK(r.has_item());
            ++batches;
            for (std::size_t i = 0u; i < r.value().size(); ++i) {
                total += r.value()[i];
            }
        }
        // Odds in 1..10: 1 + 3 + 5 + 7 + 9 = 25 across 3 batches (2, 2, 1)
        CHECK(total == 25);
        CHECK(batches == 3);
        co_return Status::ok();
    };

    const Status st = sync_wait(driver(std::allocator_arg, *pool));
    producer.join();
    CHECK(st);
    CHECK(pool->in_use() == 0u);
    std::printf("  [PASS] test_stream_ops_async_channel_suspension\n");
}

// Regression for RB-4: direct `co_await batch(stream, span)` MUST propagate CoroEnv
// (both EnvResumeTarget and ambient env.cancel) into the upstream AsyncGenerator.
AsyncGenerator<int> env_channel_gen(std::allocator_arg_t,
                                    TestPool&,
                                    AsyncChannel<int, 4u>& ch) noexcept {
    for (;;) {
        auto r = co_await ch.recv(); // relies strictly on CoroEnv (EnvResumeTarget + env.cancel)
        if (!r) {
            if (r.error() == Error::engine_closing) {
                co_return;
            }
            co_await fail(r.error());
        }
        co_yield std::move(*r);
    }
}

void test_stream_ops_batch_direct_co_await_env_cancel() {
    auto pool = std::make_unique<TestPool>();
    auto eng = make_engine(2u);
    warmup_engine_timer(eng, *pool);
    EngineScheduler sched{eng.native_handle()};

    // 1. Direct `co_await batch(gen, buf)` uses CoroEnv::engine_sched (EnvResumeTarget)
    {
        AsyncChannel<int, 4u> ch;
        CHECK(ch.try_send(10));
        CHECK(ch.try_send(20));

        std::atomic<bool> ok{false};
        auto child = [&](std::allocator_arg_t, TestPool&) -> Task<void> {
            auto gen = env_channel_gen(std::allocator_arg, *pool, ch);
            int buf[2]{};
            auto res = co_await batch(gen, Span<int>(buf, 2u));
            CHECK(res.has_item() && res.value().size() == 2u);
            CHECK(res.value()[0] == 10 && res.value()[1] == 20);
            ok.store(true, std::memory_order_release);
            co_return;
        };

        auto driver = [&](std::allocator_arg_t, TestPool&) -> Task<Status> {
            AsyncScope scope(sched);
            CHECK(scope.spawn(child(std::allocator_arg, *pool)));
            co_return co_await scope.join();
        };

        CHECK(sync_wait(driver(std::allocator_arg, *pool)));
        CHECK(ok.load(std::memory_order_acquire));
        CHECK(pool->in_use() == 0u);
    }

    // 2. Direct `co_await batch(gen, buf)` observes CoroEnv::cancel when suspended on empty channel
    {
        AsyncChannel<int, 4u> ch;
        std::atomic<bool> saw_cancelled{false};

        auto child = [&](std::allocator_arg_t, TestPool&) -> Task<void> {
            auto gen = env_channel_gen(std::allocator_arg, *pool, ch);
            int buf[2]{};
            auto res = co_await batch(gen, Span<int>(buf, 2u));
            CHECK(res.is_error() && res.error() == Error::cancelled);
            saw_cancelled.store(true, std::memory_order_release);
            co_return;
        };

        auto driver = [&](std::allocator_arg_t, TestPool&) -> Task<Status> {
            AsyncScope scope(sched);
            CHECK(scope.spawn(child(std::allocator_arg, *pool)));
            // Child is now suspended in ch.recv() via EnvResumeTarget inside `co_await batch(...)`.
            CHECK(scope.request_stop(Error::cancelled));
            co_return co_await scope.join();
        };

        AllocScope alloc;
        CHECK(sync_wait(driver(std::allocator_arg, *pool)));
        CHECK(alloc.count() == 0u);
        CHECK(saw_cancelled.load(std::memory_order_acquire));
        CHECK(pool->in_use() == 0u);
    }

    std::printf("  [PASS] test_stream_ops_batch_direct_co_await_env_cancel\n");
}

} // namespace

int main() {
    std::printf("=== test_v110_coro_combinators ===\n");
    test_with_timeout_win_and_expire();
    test_with_timeout_cq_dispatcher();
    test_when_any_race_and_quiesce();
    test_stream_ops_composed_zero_alloc();
    test_stream_ops_batch_and_error();
    test_stream_ops_async_channel_suspension();
    test_stream_ops_batch_direct_co_await_env_cancel();
    std::printf("ALL test_v110_coro_combinators PASSED\n");
    return 0;
}
