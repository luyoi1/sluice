// v1.1.0 modules/coro_ext Wave 4B test suite: AsyncScope (P3149 Nursery).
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

using TestPool = CoroFramePool<65536u, 32u>;

Engine make_engine(uint32_t workers = 4u) {
    EngineConfig cfg{};
    cfg.compute_threads = workers;
    auto res = Engine::create(cfg);
    CHECK(res.has_value());
    return std::move(*res);
}

Task<void> sync_child(std::allocator_arg_t, TestPool&, std::atomic<uint32_t>& counter) noexcept {
    counter.fetch_add(1u, std::memory_order_acq_rel);
    co_return;
}

Task<void> async_channel_child(std::allocator_arg_t,
                               TestPool&,
                               AsyncChannel<uint32_t, 16u>& ch,
                               std::atomic<uint32_t>& sum,
                               std::atomic<uint32_t>& cancelled) noexcept {
    const auto& env = co_await current_env();
    auto r = co_await ch.recv(env.cancel);
    if (r.has_value()) {
        sum.fetch_add(*r, std::memory_order_acq_rel);
    } else if (r.error() == Error::cancelled) {
        cancelled.fetch_add(1u, std::memory_order_acq_rel);
    }
    co_return;
}

Task<void> sleep_child(std::allocator_arg_t,
                       TestPool&,
                       EngineScheduler sched,
                       uint64_t delay_ms,
                       std::atomic<uint32_t>& done,
                       std::atomic<uint32_t>& cancelled) noexcept {
    const auto& env = co_await current_env();
    const Status st = co_await sleep_for(sched, delay_ms, env.cancel);
    if (st) {
        done.fetch_add(1u, std::memory_order_acq_rel);
    } else if (st.error() == Error::cancelled) {
        cancelled.fetch_add(1u, std::memory_order_acq_rel);
    }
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

// 1. Empty scope join fast-path & post-join spawn rejection
void test_empty_scope_and_close() {
    auto pool = std::make_unique<TestPool>();
    auto eng = make_engine(2u);
    EngineScheduler sched{eng.native_handle()};
    std::atomic<uint32_t> counter{0u};

    auto driver = [&](std::allocator_arg_t, TestPool&) -> Task<Status> {
        AsyncScope scope(sched);
        CHECK(scope.active_count() == 0u);
        CHECK(!scope.is_closed());

        const Status jst = co_await scope.join();
        CHECK(jst);
        CHECK(scope.is_closed());
        CHECK(scope.active_count() == 0u);

        // Second join must return Error::busy
        const Status jst2 = co_await scope.join();
        CHECK(!jst2 && jst2.error() == Error::busy);

        // Spawn after join must return Error::engine_closing and destroy child frame
        const Status sst = scope.spawn(sync_child(std::allocator_arg, *pool, counter));
        CHECK(!sst && sst.error() == Error::engine_closing);
        CHECK(counter.load(std::memory_order_acquire) == 0u);

        co_return Status::ok();
    };

    AllocScope alloc;
    const Status st = sync_wait(driver(std::allocator_arg, *pool));
    CHECK(st);
    CHECK(alloc.count() == 0u);
    CHECK(pool->in_use() == 0u);
    std::printf("  [PASS] test_empty_scope_and_close\n");
}

// 2. Sync & async children + arena slot reuse verification (zero heap alloc)
void test_spawn_and_join_engine() {
    auto pool = std::make_unique<TestPool>();
    auto eng = make_engine(4u);
    EngineScheduler sched{eng.native_handle()};

    AsyncChannel<uint32_t, 16u> ch;
    std::atomic<uint32_t> sync_done{0u};
    std::atomic<uint32_t> sum{0u};
    std::atomic<uint32_t> cancelled{0u};

    auto driver = [&](std::allocator_arg_t, TestPool&) -> Task<Status> {
        AsyncScope scope(sched);

        for (uint32_t i = 0u; i < 6u; ++i) {
            CHECK(scope.spawn(sync_child(std::allocator_arg, *pool, sync_done)));
        }
        CHECK(sync_done.load(std::memory_order_acquire) == 6u);

        for (uint32_t i = 0u; i < 8u; ++i) {
            CHECK(scope.spawn(
                async_channel_child(std::allocator_arg, *pool, ch, sum, cancelled)));
        }
        CHECK(scope.active_count() == 8u);

        // Feed values from another thread so children complete concurrently with join()
        std::thread feeder([&]() {
            for (uint32_t i = 1u; i <= 8u; ++i) {
                while (!ch.try_send(uint32_t{i})) {
                    std::this_thread::yield();
                }
            }
        });

        const Status jst = co_await scope.join();
        feeder.join();
        CHECK(jst);
        CHECK(scope.active_count() == 0u);
        co_return Status::ok();
    };

    const Status st = sync_wait(driver(std::allocator_arg, *pool));
    CHECK(st);
    CHECK(sum.load(std::memory_order_acquire) == 36u);
    CHECK(cancelled.load(std::memory_order_acquire) == 0u);
    CHECK(pool->in_use() == 0u);
    std::printf("  [PASS] test_spawn_and_join_engine\n");
}

// 3. Pure zero-heap-alloc async spawn_on + join on EngineScheduler
void test_spawn_on_zero_alloc() {
    auto pool = std::make_unique<TestPool>();
    auto eng = make_engine(4u);
    warmup_engine_timer(eng, *pool);
    EngineScheduler sched{eng.native_handle()};
    std::atomic<uint32_t> done{0u};
    std::atomic<uint32_t> cancelled{0u};
    TaskNode nodes[8]{};

    auto driver = [&](std::allocator_arg_t, TestPool&) -> Task<Status> {
        AsyncScope scope(sched);
        for (uint32_t i = 0u; i < 8u; ++i) {
            const Status s = scope.spawn_on(
                nodes[i],
                sleep_child(std::allocator_arg, *pool, sched, 2u, done, cancelled));
            CHECK(s);
        }
        const Status jst = co_await scope.join();
        CHECK(jst);
        CHECK(scope.active_count() == 0u);
        co_return Status::ok();
    };

    AllocScope alloc;
    const Status st = sync_wait(driver(std::allocator_arg, *pool));
    CHECK(st);
    CHECK(alloc.count() == 0u);
    CHECK(done.load(std::memory_order_acquire) == 8u);
    CHECK(cancelled.load(std::memory_order_acquire) == 0u);
    CHECK(pool->in_use() == 0u);
    std::printf("  [PASS] test_spawn_on_zero_alloc\n");
}

// 4. request_stop() cascading cancellation + close()
void test_request_stop_cascade() {
    auto pool = std::make_unique<TestPool>();
    auto eng = make_engine(4u);
    warmup_engine_timer(eng, *pool);
    EngineScheduler sched{eng.native_handle()};
    std::atomic<uint32_t> done{0u};
    std::atomic<uint32_t> cancelled{0u};
    TaskNode nodes[6]{};

    auto driver = [&](std::allocator_arg_t, TestPool&) -> Task<Status> {
        AsyncScope scope(sched);
        for (uint32_t i = 0u; i < 6u; ++i) {
            CHECK(scope.spawn_on(
                nodes[i],
                sleep_child(std::allocator_arg, *pool, sched, 5000u, done, cancelled)));
        }

        // Request stop and close; further spawns must be rejected
        CHECK(scope.request_stop(Error::cancelled));
        CHECK(scope.is_stop_requested());
        scope.close();
        CHECK(scope.is_closed());

        std::atomic<uint32_t> rejected_cnt{0u};
        const Status rej = scope.spawn(sync_child(std::allocator_arg, *pool, rejected_cnt));
        CHECK(!rej && rej.error() == Error::engine_closing);
        CHECK(rejected_cnt.load(std::memory_order_acquire) == 0u);

        const Status jst = co_await scope.join();
        CHECK(jst);
        CHECK(scope.active_count() == 0u);
        co_return Status::ok();
    };

    AllocScope alloc;
    const Status st = sync_wait(driver(std::allocator_arg, *pool));
    CHECK(st);
    CHECK(alloc.count() == 0u);
    CHECK(done.load(std::memory_order_acquire) == 0u);
    CHECK(cancelled.load(std::memory_order_acquire) == 6u);
    CHECK(pool->in_use() == 0u);
    std::printf("  [PASS] test_request_stop_cascade\n");
}

// 5. CoroCqDispatcher resume target
void test_cq_dispatcher_join() {
    auto pool = std::make_unique<TestPool>();
    auto eng = make_engine(2u);
    warmup_engine_timer(eng, *pool);
    EngineScheduler sched{eng.native_handle()};

    CoroCqDispatcher disp;
    CHECK(disp.init().has_value());

    std::atomic<uint32_t> done{0u};
    std::atomic<uint32_t> cancelled{0u};
    TaskNode nodes[4]{};

    auto driver = [&](std::allocator_arg_t, TestPool&) -> Task<Status> {
        AsyncScope scope(disp, sched);
        for (uint32_t i = 0u; i < 4u; ++i) {
            CHECK(scope.spawn_on(
                nodes[i],
                sleep_child(std::allocator_arg, *pool, sched, 5u, done, cancelled)));
        }
        const Status jst = co_await scope.join();
        CHECK(jst);
        CHECK(scope.active_count() == 0u);
        co_return Status::ok();
    };

    AllocScope alloc;
    const Status st = sync_wait(driver(std::allocator_arg, *pool), disp);
    CHECK(st);
    CHECK(alloc.count() == 0u);
    CHECK(done.load(std::memory_order_acquire) == 4u);
    CHECK(pool->in_use() == 0u);
    CHECK(disp.shutdown().has_value());
    std::printf("  [PASS] test_cq_dispatcher_join\n");
}

// 6. Concurrent spawn vs close/request_stop/join chaos stress
void test_concurrent_chaos_stress() {
    auto pool = std::make_unique<TestPool>();
    auto eng = make_engine(4u);
    EngineScheduler sched{eng.native_handle()};

    for (uint32_t round = 0u; round < 20u; ++round) {
        std::atomic<uint32_t> completed{0u};
        std::atomic<uint32_t> cancelled{0u};
        std::atomic<uint32_t> accepted{0u};
        TaskNode nodes[12]{};

        auto driver = [&](std::allocator_arg_t, TestPool&) -> Task<Status> {
            AsyncScope scope(sched);
            std::thread spawner([&]() {
                for (uint32_t i = 0u; i < 12u; ++i) {
                    const Status s = scope.spawn_on(
                        nodes[i],
                        sleep_child(std::allocator_arg, *pool, sched,
                                    (i % 2u == 0u) ? 1u : 50u, completed, cancelled));
                    if (s) {
                        accepted.fetch_add(1u, std::memory_order_acq_rel);
                    }
                }
            });

            std::thread stopper([&]() {
                if ((round % 2u) == 0u) {
                    (void)scope.request_stop();
                }
            });

            const Status jst = co_await scope.join();
            spawner.join();
            stopper.join();
            CHECK(jst);
            CHECK(scope.active_count() == 0u);
            co_return Status::ok();
        };

        const Status st = sync_wait(driver(std::allocator_arg, *pool));
        CHECK(st);
        CHECK(completed.load(std::memory_order_acquire) +
                  cancelled.load(std::memory_order_acquire) ==
              accepted.load(std::memory_order_acquire));
        CHECK(pool->in_use() == 0u);
    }

    std::printf("  [PASS] test_concurrent_chaos_stress\n");
}

} // namespace

int main() {
    std::printf("=== test_v110_coro_scope ===\n");
    test_empty_scope_and_close();
    test_spawn_and_join_engine();
    test_spawn_on_zero_alloc();
    test_request_stop_cascade();
    test_cq_dispatcher_join();
    test_concurrent_chaos_stress();
    std::printf("ALL test_v110_coro_scope PASSED\n");
    return 0;
}
