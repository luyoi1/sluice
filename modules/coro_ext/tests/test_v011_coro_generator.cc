// v0.11.0 modules/coro_ext test suite: AsyncGenerator, PullResult, iterator, pipelines.
// Compiled in both no-exceptions/no-RTTI/forbid-heap-alloc and _exc parity modes.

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

void operator delete(void* p) noexcept {
    std::free(p);
}

void operator delete(void* p, std::size_t) noexcept {
    std::free(p);
}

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

void operator delete(void* p, std::align_val_t) noexcept {
    aligned_free_raw(p);
}

void operator delete(void* p, std::size_t, std::align_val_t) noexcept {
    aligned_free_raw(p);
}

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

// Mandatory >= 64 KiB/slot for -O0 ASan/UBSan builds.
using TestPool = CoroFramePool<65536u, 32u>;
using OomPool  = CoroFramePool<65536u, 1u>;
static TestPool g_pool;
static OomPool  g_oom_pool;

// ============================================================================
// 1. Core Pull Stream, Lazy Start, Empty EOF, Move-Only Lease Yield
// ============================================================================
AsyncGenerator<int> gen_empty(std::allocator_arg_t, TestPool&, bool* started) noexcept {
    *started = true;
    co_return;
}

AsyncGenerator<int> gen_range(std::allocator_arg_t, TestPool&, int n) noexcept {
    for (int i = 0; i < n; ++i) {
        co_yield i;
    }
}

AsyncGenerator<LeasedItem<int>> gen_leased_items(
    std::allocator_arg_t, TestPool&, ByteGate& gate, int n) noexcept {
    for (int i = 0; i < n; ++i) {
        auto l = gate.try_acquire(LaneClass::fast, 10);
        if (!l) {
            co_await fail(l.error());
        }
        LeasedItem<int> leased{i, std::move(*l)};
        co_yield std::move(leased);
    }
}

Task<int> test_core_driver(std::allocator_arg_t, TestPool&, ByteGate& gate) noexcept {
    bool started = false;
    auto g_empty = gen_empty(std::allocator_arg, g_pool, &started);
    CHECK(!started); // lazy start

    auto r0 = co_await g_empty.next();
    CHECK(started);
    CHECK(r0.is_end());
    auto r1 = co_await g_empty.next(); // idempotent post-EOF
    CHECK(r1.is_end());

    // Move-only Lease yield (0 leaks)
    int sum = 0;
    auto g_lease = gen_leased_items(std::allocator_arg, g_pool, gate, 5);
    for (;;) {
        auto item = co_await g_lease.next();
        if (item.is_end()) {
            break;
        }
        CHECK(item.has_item());
        sum += item.value().value;
        // Lease releases as `item` goes out of scope.
    }
    auto gs = gate.stats();
    CHECK(gs.has_value());
    CHECK(gs->used_bytes == 0);
    CHECK(gs->active_leases == 0u);
    co_return sum;
}

void test_core_pull_stream(Engine& eng) noexcept {
    auto gate_r = ByteGate::create(eng, 100, 100, false);
    CHECK(gate_r.has_value());
    ByteGate& gate = *gate_r;

    // Warmup
    CHECK(coro::sync_wait(test_core_driver(std::allocator_arg, g_pool, gate)) == 10);

    AllocScope alloc;
    const int sum = coro::sync_wait(test_core_driver(std::allocator_arg, g_pool, gate));
    CHECK(alloc.count() == 0u);
    CHECK(sum == 10);
    CHECK(g_pool.in_use() == 0u);

    std::printf("  [PASS] test_core_pull_stream\n");
}

// ============================================================================
// 2. Symmetric Transfer Stack Depth (100,000 yields in O(1) stack)
// ============================================================================
#if defined(__GNUC__) && !defined(__clang__) && (defined(__SANITIZE_ADDRESS__) || defined(__SANITIZE_THREAD__))
// GCC disables sibling-call tail optimization on C++20 coroutine symmetric transfer
// when sanitizer epilogues are emitted, overflowing the 8 MB stack at 100k depth.
constexpr int kSymTransferCount = 2'000;
#else
constexpr int kSymTransferCount = 100'000;
#endif

Task<uint64_t> test_100k_driver(std::allocator_arg_t, TestPool&) noexcept {
    auto g = gen_range(std::allocator_arg, g_pool, kSymTransferCount);
    uint64_t sum = 0u;
    for (;;) {
        auto r = co_await g.next();
        if (r.is_end()) {
            break;
        }
        CHECK(r.has_item());
        sum += static_cast<uint64_t>(r.value());
    }
    co_return sum;
}

void test_symmetric_transfer_100k() noexcept {
    constexpr uint64_t kExpected =
        (static_cast<uint64_t>(kSymTransferCount) *
         static_cast<uint64_t>(kSymTransferCount - 1)) / 2u;
    AllocScope alloc;
    const uint64_t got = coro::sync_wait(test_100k_driver(std::allocator_arg, g_pool));
    CHECK(alloc.count() == 0u);
    CHECK(got == kExpected);
    CHECK(g_pool.in_use() == 0u);

    std::printf("  [PASS] test_symmetric_transfer_100k\n");
}

// ============================================================================
// 3. Error Propagation (unwrap / fail / unexpected) + Early Break Unwind
// ============================================================================
AsyncGenerator<int> gen_unwrap_err(
    std::allocator_arg_t, TestPool&, ByteGate& gate) noexcept {
    auto lease = co_await coro::unwrap(gate.try_acquire(LaneClass::fast, 25));
    co_yield 1;
    Expected<int, Error> bad(unexpect, Error::overloaded);
    const int x = co_await coro::unwrap(std::move(bad));
    (void)lease;
    co_yield x;
}

AsyncGenerator<int> gen_fail_tag(
    std::allocator_arg_t, TestPool&, ByteGate& gate) noexcept {
    auto lease = co_await coro::unwrap(gate.try_acquire(LaneClass::fast, 20));
    co_yield 2;
    (void)lease;
    co_await fail(Error::timeout);
}

AsyncGenerator<int> gen_unexpected_yield(
    std::allocator_arg_t, TestPool&, ByteGate& gate) noexcept {
    auto lease = co_await coro::unwrap(gate.try_acquire(LaneClass::fast, 15));
    co_yield 3;
    (void)lease;
    co_yield unexpected(Error::busy);
}

AsyncGenerator<int> gen_early_break_lease(
    std::allocator_arg_t, TestPool&, ByteGate& gate, int total) noexcept {
    auto lease = co_await coro::unwrap(gate.try_acquire(LaneClass::fast, 30));
    (void)lease;
    for (int i = 0; i < total; ++i) {
        co_yield i;
    }
}

Task<void> test_errors_and_unwind_driver(
    std::allocator_arg_t, TestPool&, ByteGate& gate) noexcept {
    // 3a. unwrap short-circuit releases Lease immediately on error
    {
        auto g = gen_unwrap_err(std::allocator_arg, g_pool, gate);
        auto r1 = co_await g.next();
        CHECK(r1.has_item() && r1.value() == 1);
        auto s_mid = gate.stats();
        CHECK(s_mid.has_value() && s_mid->used_bytes == 25);

        auto r2 = co_await g.next();
        CHECK(r2.is_error() && r2.error() == Error::overloaded);
        auto s_after = gate.stats();
        CHECK(s_after.has_value() && s_after->used_bytes == 0);
    }

    // 3b. co_await fail(err)
    {
        auto g = gen_fail_tag(std::allocator_arg, g_pool, gate);
        auto r1 = co_await g.next();
        CHECK(r1.has_item() && r1.value() == 2);
        auto r2 = co_await g.next();
        CHECK(r2.is_error() && r2.error() == Error::timeout);
        auto s_after = gate.stats();
        CHECK(s_after.has_value() && s_after->used_bytes == 0);
    }

    // 3c. co_yield unexpected(err)
    {
        auto g = gen_unexpected_yield(std::allocator_arg, g_pool, gate);
        auto r1 = co_await g.next();
        CHECK(r1.has_item() && r1.value() == 3);
        auto r2 = co_await g.next();
        CHECK(r2.is_error() && r2.error() == Error::busy);
        auto s_after = gate.stats();
        CHECK(s_after.has_value() && s_after->used_bytes == 0);
    }

    // 3d. Early break after 3/100 items -> ~AsyncGenerator unwinds Lease & returns pool slot
    {
        auto g = gen_early_break_lease(std::allocator_arg, g_pool, gate, 100);
        int seen = 0;
        for (int i = 0; i < 3; ++i) {
            auto r = co_await g.next();
            CHECK(r.has_item() && r.value() == i);
            ++seen;
        }
        CHECK(seen == 3);
        auto s_mid = gate.stats();
        CHECK(s_mid.has_value() && s_mid->used_bytes == 30);
    }
    auto s_final = gate.stats();
    CHECK(s_final.has_value() && s_final->used_bytes == 0);
    co_return;
}

void test_errors_and_unwind(Engine& eng) noexcept {
    auto gate_r = ByteGate::create(eng, 100, 100, false);
    CHECK(gate_r.has_value());
    ByteGate& gate = *gate_r;

    AllocScope alloc;
    coro::sync_wait(test_errors_and_unwind_driver(std::allocator_arg, g_pool, gate));
    CHECK(alloc.count() == 0u);
    CHECK(g_pool.in_use() == 0u);

    std::printf("  [PASS] test_errors_and_unwind\n");
}

// ============================================================================
// 4. Pool Exhaustion (OOM) -> Error::no_mem (0 heap fallback)
// ============================================================================
// Defeat Clang/GCC CoroElide (HALO) at -O3 so g1 deterministically consumes the sole pool slot.
#if defined(__GNUC__) || defined(__clang__)
__attribute__((noinline))
#elif defined(_MSC_VER)
__declspec(noinline)
#endif
AsyncGenerator<int> gen_oom(std::allocator_arg_t, OomPool&) noexcept {
    co_yield 1;
}

using GenOomFn = AsyncGenerator<int> (*)(std::allocator_arg_t, OomPool&) noexcept;
GenOomFn volatile g_gen_oom_fn = &gen_oom;

Task<void> test_oom_driver(std::allocator_arg_t, TestPool&) noexcept {
    const GenOomFn call_gen_oom = g_gen_oom_fn;
    auto g1 = call_gen_oom(std::allocator_arg, g_oom_pool);
    CHECK(g1.valid() && !g1.alloc_failed());
    CHECK(g_oom_pool.in_use() == 1u);

    auto g2 = call_gen_oom(std::allocator_arg, g_oom_pool);
    CHECK(g2.alloc_failed());
    auto r = co_await g2.next();
    CHECK(r.is_error());
    CHECK(r.error() == Error::no_mem);

    g1.close();
    CHECK(g_oom_pool.in_use() == 0u);
    co_return;
}

void test_pool_oom() noexcept {
    AllocScope alloc;
    coro::sync_wait(test_oom_driver(std::allocator_arg, g_pool));
    CHECK(alloc.count() == 0u);
    CHECK(g_oom_pool.in_use() == 0u);
    CHECK(g_pool.in_use() == 0u);

    std::printf("  [PASS] test_pool_oom\n");
}

// ============================================================================
// 5. Async Iterator (begin / ++it / end / status)
// ============================================================================
AsyncGenerator<int> gen_err_pair(std::allocator_arg_t, TestPool&) noexcept {
    co_yield 10;
    co_yield 20;
    co_await fail(Error::cancelled);
}

Task<void> test_iterator_driver(std::allocator_arg_t, TestPool&) noexcept {
    // EOF path
    {
        auto g = gen_range(std::allocator_arg, g_pool, 6);
        int sum = 0;
        auto it = co_await g.begin();
        for (; it != g.end(); co_await ++it) {
            sum += *it;
        }
        CHECK(it.status().has_value());
        CHECK(sum == 15);
    }

    // Error path
    {
        auto g = gen_err_pair(std::allocator_arg, g_pool);
        int sum = 0;
        auto it = co_await g.begin();
        for (; it != g.end(); co_await ++it) {
            sum += *it;
        }
        CHECK(!it.status().has_value());
        CHECK(it.status().error() == Error::cancelled);
        CHECK(sum == 30);
    }
    co_return;
}

void test_async_iterator() noexcept {
    AllocScope alloc;
    coro::sync_wait(test_iterator_driver(std::allocator_arg, g_pool));
    CHECK(alloc.count() == 0u);
    CHECK(g_pool.in_use() == 0u);

    std::printf("  [PASS] test_async_iterator\n");
}

// ============================================================================
// 6. CoroEnv Cancellation Propagation + Multi-Stage Pipeline (Engine <-> CQ)
// ============================================================================
AsyncGenerator<int> gen_wait_on_channel(
    std::allocator_arg_t, TestPool&, AsyncChannel<int, 2u>& ch, EngineScheduler sched) noexcept {
    for (;;) {
        auto r = co_await ch.recv(sched);
        if (!r) {
            co_await fail(r.error());
        }
        co_yield *r;
    }
}

Task<Expected<int, Error>> child_cancel_gen(
    std::allocator_arg_t, TestPool&, AsyncChannel<int, 2u>& ch, EngineScheduler sched) noexcept {
    auto g = gen_wait_on_channel(std::allocator_arg, g_pool, ch, sched);
    auto r = co_await g.next();
    if (r.is_error()) {
        co_return r.error();
    }
    co_return Expected<int, Error>(r.has_item() ? r.value() : -1);
}

Task<Expected<int, Error>> test_env_timeout_gen(
    std::allocator_arg_t, TestPool&, AsyncChannel<int, 2u>& ch, EngineScheduler sched) noexcept {
    co_return co_await with_timeout(
        sched,
        DurationMs::from_ms(15u),
        child_cancel_gen(std::allocator_arg, g_pool, ch, sched));
}

Task<Expected<int, Error>> test_pipeline_consumer(
    std::allocator_arg_t, TestPool&,
    AsyncChannel<LeasedItem<int>, 4u>& ch,
    CoroCqDispatcher& cq,
    ByteGate& gate) noexcept {
    auto downstream = from_channel(std::allocator_arg, g_pool, ch, cq);
    int sum = 0;
    for (;;) {
        auto item = co_await downstream.next();
        if (item.is_end()) {
            break;
        }
        if (item.is_error()) {
            co_return item.error();
        }
        sum += item.value().value;
        // Lease automatically released at end of iteration.
    }
    auto gs = gate.stats();
    CHECK(gs.has_value());
    CHECK(gs->used_bytes == 0);
    CHECK(gs->active_leases == 0u);
    co_return Expected<int, Error>(sum);
}

AsyncGenerator<LeasedItem<int>> gen_leased_items_async(
    std::allocator_arg_t, TestPool&, ByteGate& gate, EngineScheduler sched, int n) noexcept {
    for (int i = 0; i < n; ++i) {
        auto l = co_await coro::acquire(gate, LaneClass::fast, 10, sched);
        if (!l) {
            co_await fail(l.error());
        }
        LeasedItem<int> leased{i, std::move(*l)};
        co_yield std::move(leased);
    }
}

void test_cancel_and_pipeline(Engine& eng, CoroCqDispatcher& cq) noexcept {
    const EngineScheduler sched(eng);

    // 6a. with_timeout propagates CoroEnv::cancel into inner generator co_await ch.recv()
    {
        AsyncChannel<int, 2u> ch;
        auto r = coro::sync_wait(
            test_env_timeout_gen(std::allocator_arg, g_pool, ch, sched));
        CHECK(!r.has_value());
        CHECK(r.error() == Error::timeout);
    }

    // 6b. Multi-stage pipeline with real ByteGate backpressure (total 64B, 10B/item, 20 items):
    // AsyncGenerator -> to_channel(Engine) -> AsyncChannel<LeasedItem<int>, 4>
    // -> from_channel(CQ) -> consumer(CQ), zero alloc!
    auto gate_r = ByteGate::create(eng, 64, 64, false);
    CHECK(gate_r.has_value());
    ByteGate& gate = *gate_r;

    auto run_pipeline = [&]() noexcept -> int {
        AsyncChannel<LeasedItem<int>, 4u> ch;
        auto producer_fn = [&]() noexcept {
            auto src = gen_leased_items_async(std::allocator_arg, g_pool, gate, sched, 20);
            const Status st = coro::sync_wait(
                to_channel(std::allocator_arg, g_pool, std::move(src), ch, sched, true));
            CHECK(st.has_value());
        };
        std::thread prod_thr(producer_fn);
        auto res = coro::sync_wait(
            test_pipeline_consumer(std::allocator_arg, g_pool, ch, cq, gate), cq);
        prod_thr.join();
        CHECK(res.has_value());
        return *res;
    };

    // Warmup
    CHECK(run_pipeline() == 190);

    // Steady-state cross-thread pipeline run
    const int sum = run_pipeline();
    CHECK(sum == 190);

    // Zero-alloc single-threaded generator -> to_channel -> ch -> from_channel -> consumer

    {
        AsyncChannel<LeasedItem<int>, 4u> ch;
        auto src = gen_leased_items(std::allocator_arg, g_pool, gate, 4);
        AllocScope single_alloc;
        const Status st = coro::sync_wait(
            to_channel(std::allocator_arg, g_pool, std::move(src), ch, sched, true));
        CHECK(st.has_value());
        auto res = coro::sync_wait(
            test_pipeline_consumer(std::allocator_arg, g_pool, ch, cq, gate), cq);
        CHECK(single_alloc.count() == 0u);
        CHECK(res.has_value());
        CHECK(*res == 6);
    }

    CHECK(g_pool.in_use() == 0u);
    std::printf("  [PASS] test_cancel_and_pipeline\n");
}

// ============================================================================
// 7. Regression (#73-1): from_channel must re-read current_env() across co_yield
//    so destroying consumer A's CancelSource before consumer B pulls next()
//    does not dereference a dangling CancelSource*.
// ============================================================================
Task<Expected<int, Error>> pull_one_from_gen(
    std::allocator_arg_t, TestPool&, AsyncGenerator<int>& gen) noexcept {
    auto item = co_await gen.next();
    if (item.has_item()) {
        co_return Expected<int, Error>(std::move(item).value());
    }
    if (item.is_error()) {
        co_return Expected<int, Error>(unexpect, item.error());
    }
    co_return Expected<int, Error>(unexpect, Error::engine_closing);
}

Task<Expected<int, Error>> pull_one_with_cancel(
    std::allocator_arg_t, TestPool&, AsyncGenerator<int>& gen, CancelSource& cs) noexcept {
    co_return co_await coro::with_cancel(
        cs, pull_one_from_gen(std::allocator_arg, g_pool, gen));
}

void test_from_channel_consumer_env_switch(Engine& eng) noexcept {
    const EngineScheduler sched(eng);
    AsyncChannel<int, 4u> ch;
    CHECK(ch.try_send(101).has_value());
    CHECK(ch.try_send(202).has_value());

    AsyncGenerator<int> gen = from_channel(std::allocator_arg, g_pool, ch, sched);

    // Consumer A has its own CancelSource in a nested scope, pulls item 1,
    // then destroys its CancelSource completely.
    {
        CancelSource cs_a;
        auto r1 = coro::sync_wait(
            pull_one_with_cancel(std::allocator_arg, g_pool, gen, cs_a));
        CHECK(r1.has_value());
        CHECK(*r1 == 101);
    } // cs_a destroyed here!

    // Consumer B pulls item 2 under a brand-new CancelSource (must not touch cs_a).
    {
        CancelSource cs_b;
        auto r2 = coro::sync_wait(
            pull_one_with_cancel(std::allocator_arg, g_pool, gen, cs_b));
        CHECK(r2.has_value());
        CHECK(*r2 == 202);

        // Now cancel cs_b and pull from empty channel: must observe cs_b's cancellation!
        (void)cs_b.request_cancel(Error::cancelled);
        auto r3 = coro::sync_wait(
            pull_one_with_cancel(std::allocator_arg, g_pool, gen, cs_b));
        CHECK(!r3.has_value());
        CHECK(r3.error() == Error::cancelled);
    }

    gen.close();
    CHECK(g_pool.in_use() == 0u);
    std::printf("  [PASS] test_from_channel_consumer_env_switch\n");
}

} // namespace

int main() {
    EngineConfig cfg{};
    cfg.compute_threads = 2u;
    auto eng_r = Engine::create(cfg);
    CHECK(eng_r.has_value());
    Engine& eng = *eng_r;

    CoroCqDispatcher cq;
    CHECK(cq.init().has_value());

    test_core_pull_stream(eng);
    test_symmetric_transfer_100k();
    test_errors_and_unwind(eng);
    test_pool_oom();
    test_async_iterator();
    test_cancel_and_pipeline(eng, cq);
    test_from_channel_consumer_env_switch(eng);

    CHECK(cq.shutdown().has_value());
    CHECK(g_pool.in_use() == 0u);
    std::printf("ALL test_v011_coro_generator PASSED\n");
    return 0;
}
