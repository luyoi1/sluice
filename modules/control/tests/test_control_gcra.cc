// Unit & zero-alloc verification for GcraRateLimiter (Sluice::control).

#include <sluice/control/gcra.hpp>

#include <atomic>
#include <cstddef>
#include <cstdint>
#include <cstdio>
#include <cstdlib>
#include <limits>
#include <new>
#include <thread>
#include <utility>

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

using sluice::control::GcraConfig;
using sluice::control::GcraDecision;
using sluice::control::GcraRateLimiter;
using sluice::cxx::Error;

void test_validation() noexcept {
    CHECK(!GcraRateLimiter::validate(GcraConfig{0u, 1'000'000'000u, 1u}));
    CHECK(!GcraRateLimiter::validate(GcraConfig{10u, 0u, 1u}));
    CHECK(!GcraRateLimiter::validate(GcraConfig{10u, 1'000'000'000u, 0u}));

    // Overflowing burst_units * period_ns / rate_units must be rejected cleanly.
    const uint64_t umax = (std::numeric_limits<uint64_t>::max)();
    CHECK(!GcraRateLimiter::validate(GcraConfig{1u, umax, 2u}));

    auto bad = GcraRateLimiter::create(GcraConfig{0u, 1000u, 1u});
    CHECK(!bad.has_value());
    CHECK(bad.error() == Error::invalid_arg);

    GcraRateLimiter uninit;
    CHECK(!uninit.valid());
    const GcraDecision d = uninit.try_acquire(1000u, 1u);
    CHECK(!d.allowed);
}

void test_burst_and_pacing() noexcept {
    // 10 units / 1s => 100ms per unit, burst = 3 (300ms tolerance).
    auto res = GcraRateLimiter::create(GcraConfig{10u, 1'000'000'000u, 3u});
    CHECK(res.has_value());
    GcraRateLimiter lim = std::move(*res);
    CHECK(lim.emission_interval_ns() == 100'000'000u);
    CHECK(lim.burst_tolerance_ns() == 300'000'000u);

    // Deliberately start with tiny now_ns < burst_tolerance_ns (tat == 0).
    const uint64_t t0 = 1000u;

    {
        AllocScope alloc;
        const GcraDecision d0 = lim.try_acquire(t0, 0u);
        CHECK(d0.allowed);
        CHECK(d0.retry_after_ns == 0u);
        CHECK(d0.remaining_burst_units == 3u);

        const GcraDecision d1 = lim.try_acquire(t0, 1u);
        CHECK(d1.allowed);
        CHECK(d1.retry_after_ns == 0u);
        CHECK(d1.remaining_burst_units == 2u);

        const GcraDecision d2 = lim.try_acquire(t0, 1u);
        CHECK(d2.allowed);
        CHECK(d2.remaining_burst_units == 1u);

        const GcraDecision d3 = lim.try_acquire(t0, 1u);
        CHECK(d3.allowed);
        CHECK(d3.remaining_burst_units == 0u);

        const GcraDecision d4 = lim.try_acquire(t0, 1u);
        CHECK(!d4.allowed);
        CHECK(!d4.exceeds_burst);
        CHECK(d4.retry_after_ns == 100'000'000u);
        CHECK(d4.remaining_burst_units == 0u);

        // Just 1 ns early must still reject.
        const GcraDecision d5 = lim.try_acquire(t0 + 99'999'999u, 1u);
        CHECK(!d5.allowed);
        CHECK(d5.retry_after_ns == 1u);

        // Exact emission instant must allow.
        const GcraDecision d6 = lim.try_acquire(t0 + 100'000'000u, 1u);
        CHECK(d6.allowed);
        CHECK(d6.retry_after_ns == 0u);

        // Idle for 10s restores full burst.
        const GcraDecision d7 = lim.try_acquire(t0 + 10'000'000'000u, 3u);
        CHECK(d7.allowed);
        CHECK(d7.remaining_burst_units == 0u);

        // Backward clock jitter must not underflow.
        const GcraDecision d8 = lim.try_acquire(t0 + 5'000'000'000u, 1u);
        CHECK(!d8.allowed);
        CHECK(d8.retry_after_ns > 0u);

        const sluice::control::GcraStats gs = lim.stats(t0 + 5'000'000'000u);
        CHECK(gs.rate_units == 10u);
        CHECK(gs.period_ns == 1'000'000'000u);
        CHECK(gs.burst_units == 3u);
        CHECK(gs.emission_interval_ns == 100'000'000u);
        CHECK(gs.burst_tolerance_ns == 300'000'000u);
        CHECK(gs.debt_ns > 0u);
        CHECK(gs.remaining_burst_units == 0u);

        CHECK(alloc.count() == 0u);
    }
}

void test_exceeds_burst_and_u128_precision() noexcept {
    // 100 MiB/s with 4 MiB burst.
    constexpr uint64_t kMiB = 1024ULL * 1024ULL;
    auto res = GcraRateLimiter::create(GcraConfig{100ULL * kMiB, 1'000'000'000u, 4ULL * kMiB});
    CHECK(res.has_value());
    GcraRateLimiter lim = std::move(*res);

    // Oversized single request fails cleanly without poisoning TAT.
    const GcraDecision over = lim.try_acquire(1'000'000u, 5ULL * kMiB);
    CHECK(!over.allowed);
    CHECK(over.exceeds_burst);
    CHECK(over.retry_after_ns == (std::numeric_limits<uint64_t>::max)());
    CHECK(lim.tat_ns() == 0u);

    // Valid full-burst request immediately succeeds.
    const GcraDecision ok = lim.try_acquire(1'000'000u, 4ULL * kMiB);
    CHECK(ok.allowed);
    CHECK(!ok.exceeds_burst);
    CHECK(ok.remaining_burst_units == 0u);

    // Large 128-bit intermediate product: cost * period_ns > UINT64_MAX.
    auto big_res = GcraRateLimiter::create(
        GcraConfig{1'000'000'000'000ULL, 1'000'000'000ULL, 100'000'000'000ULL});
    CHECK(big_res.has_value());
    GcraRateLimiter big = std::move(*big_res);
    const GcraDecision bd = big.try_acquire(10'000'000'000ULL, 100'000'000'000ULL);
    CHECK(bd.allowed);
    const GcraDecision bd2 = big.try_acquire(10'000'000'000ULL, 1u);
    CHECK(!bd2.allowed);

    // Timestamp near UINT64_MAX must saturate instead of wrapping.
    const uint64_t near_max = (std::numeric_limits<uint64_t>::max)() - 10u;
    const GcraDecision sat = lim.try_acquire(near_max, kMiB);
    CHECK(!sat.allowed);
    CHECK(sat.retry_after_ns == (std::numeric_limits<uint64_t>::max)());

    // Non-dividing burst == 1 must still allow cost == 1.
    auto nd_res = GcraRateLimiter::create(GcraConfig{3u, 10u, 1u});
    CHECK(nd_res.has_value());
    GcraRateLimiter nd = std::move(*nd_res);
    CHECK(nd.try_acquire(100u, 1u).allowed);
    CHECK(!nd.try_acquire(100u, 1u).allowed);
    CHECK(nd.try_acquire(104u, 1u).allowed);
}

void test_concurrent_admission() noexcept {
    constexpr uint64_t kBurst = 200u;
    auto res = GcraRateLimiter::create(GcraConfig{1000u, 1'000'000'000u, kBurst});
    CHECK(res.has_value());
    GcraRateLimiter lim = std::move(*res);

    static constexpr uint64_t kFixedNow = 5'000'000'000u;
    std::atomic<uint64_t> admitted{0u};
    std::atomic<uint64_t> rejected{0u};
    std::thread threads[4];

    for (int t = 0; t < 4; ++t) {
        threads[t] = std::thread([&lim, &admitted, &rejected]() noexcept {
            for (int i = 0; i < 200; ++i) {
                if (lim.try_acquire(kFixedNow, 1u).allowed) {
                    admitted.fetch_add(1u, std::memory_order_relaxed);
                } else {
                    rejected.fetch_add(1u, std::memory_order_relaxed);
                }
            }
        });
    }
    for (int t = 0; t < 4; ++t) {
        threads[t].join();
    }
    CHECK(admitted.load(std::memory_order_relaxed) == kBurst);
    CHECK(rejected.load(std::memory_order_relaxed) == 800u - kBurst);
}

void test_sub_ns_burst_rounding() noexcept {
    // rate=5, period=2, burst=3 => P/R = 0.4 ns/unit.
    // Previously ceil(3*2/5)=2 ns and ceil(2*2/5)=1 ns allowed two cost=2 acquires (4 > 3)!
    auto r1 = GcraRateLimiter::create(GcraConfig{5u, 2u, 3u});
    CHECK(r1.has_value());
    GcraRateLimiter lim1 = std::move(*r1);
    CHECK(lim1.try_acquire(100u, 2u).allowed);
    const GcraDecision d_over = lim1.try_acquire(100u, 2u);
    CHECK(!d_over.allowed);
    CHECK(!d_over.exceeds_burst);
    CHECK(d_over.retry_after_ns > 0u);

    // Full-burst single acquire from idle must still succeed, then block further instantaneous acquires.
    lim1.reset();
    CHECK(lim1.try_acquire(200u, 3u).allowed);
    CHECK(!lim1.try_acquire(200u, 1u).allowed);

    // rate=1000, period=100, burst=11 => P/R = 0.1 ns/unit.
    // Two cost=10 acquires at the same instant would total 20 > 11 and must be rejected.
    auto r2 = GcraRateLimiter::create(GcraConfig{1000u, 100u, 11u});
    CHECK(r2.has_value());
    GcraRateLimiter lim2 = std::move(*r2);
    CHECK(lim2.try_acquire(500u, 10u).allowed);
    CHECK(!lim2.try_acquire(500u, 10u).allowed);
}

} // namespace

int main() {
    test_validation();
    test_burst_and_pacing();
    test_exceeds_burst_and_u128_precision();
    test_sub_ns_burst_rounding();
    test_concurrent_admission();
    std::printf("PASS: test_control_gcra\n");
    return 0;
}
