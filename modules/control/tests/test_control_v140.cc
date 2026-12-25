// Unit, concurrency, RAII cancel-safety, and zero-alloc tests for
// v1.4.0 CircuitBreaker additions: slow-call tripping & HalfOpen warmup ramp (Sluice::control).

#include <sluice/control.hpp>

#include <atomic>
#include <cstddef>
#include <cstdint>
#include <cstdio>
#include <cstdlib>
#include <new>
#include <thread>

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

struct ZeroAllocScope {
    ZeroAllocScope() noexcept {
#if defined(SLUICE_TEST_COUNT_NEW)
        g_alloc_count.store(0u, std::memory_order_relaxed);
        g_track_alloc.store(1u, std::memory_order_release);
#endif
    }
    ~ZeroAllocScope() noexcept {
#if defined(SLUICE_TEST_COUNT_NEW)
        g_track_alloc.store(0u, std::memory_order_release);
        CHECK(g_alloc_count.load(std::memory_order_acquire) == 0u);
#endif
    }
};

using namespace sluice::control;

void test_v140_validation_and_warmup_math() noexcept {
    // Warmup cap formula checks
    CHECK(detail::compute_half_open_warmup_cap(4u, 0u, 0u) == 4u);
    CHECK(detail::compute_half_open_warmup_cap(1u, 3u, 0u) == 1u);
    CHECK(detail::compute_half_open_warmup_cap(4u, 3u, 0u) == 1u);
    CHECK(detail::compute_half_open_warmup_cap(4u, 3u, 1u) == 2u);
    CHECK(detail::compute_half_open_warmup_cap(4u, 3u, 2u) == 3u);
    CHECK(detail::compute_half_open_warmup_cap(4u, 3u, 3u) == 4u);
    CHECK(detail::compute_half_open_warmup_cap(4u, 3u, 99u) == 4u);

    CircuitBreakerConfig bad{};
    bad.slow_call_duration_ns = 10'000'000u;
    bad.slow_call_rate_permille = 1001u;
    CHECK(!CircuitBreaker::validate(bad));

    bad.slow_call_duration_ns = 0u;
    bad.slow_call_rate_permille = 500u;
    CHECK(!CircuitBreaker::validate(bad));

    bad.slow_call_duration_ns = 0u;
    bad.slow_call_rate_permille = 0u;
    bad.half_open_warmup_probes = CircuitBreaker::kMaxHalfOpenProbes + 1u;
    CHECK(!CircuitBreaker::validate(bad));

    // Observability-only slow call duration (rate_permille == 0) is valid.
    CircuitBreakerConfig obs{};
    obs.slow_call_duration_ns = 5'000'000u;
    obs.slow_call_rate_permille = 0u;
    CHECK(CircuitBreaker::validate(obs));
}

void test_slow_call_tripping_and_window_expiry() noexcept {
    CircuitBreakerConfig cfg{};
    cfg.bucket_duration_ns = 100u;
    cfg.bucket_count = 4u;
    cfg.min_requests = 4u;
    cfg.failure_rate_permille = 500u;
    cfg.open_duration_ns = 1000u;
    cfg.max_half_open_probes = 3u;
    cfg.half_open_success_threshold = 2u;
    cfg.slow_call_duration_ns = 50u;
    cfg.slow_call_rate_permille = 500u;

    CircuitBreaker cb;
    CHECK(cb.init(cfg).has_value());

    ZeroAllocScope no_alloc;

    // 3 slow calls < min_requests (4): must stay Closed.
    for (int i = 0; i < 3; ++i) {
        auto p = cb.try_enter(100u);
        CHECK(p.allowed());
        p.record_success_with_duration(60u, 100u);
    }
    CHECK(cb.state() == BreakerState::closed);
    CHECK(cb.stats().slow_calls_recorded == 3u);
    CHECK(cb.stats().slow_call_trips == 0u);

    // Advance past sliding window (4 * 100ns = 400ns) -> old slow calls expire.
    for (int i = 0; i < 3; ++i) {
        auto p = cb.try_enter(600u);
        CHECK(p.allowed());
        p.record_success_with_duration(10u, 600u); // fast
    }
    {
        auto p = cb.try_enter(600u);
        CHECK(p.allowed());
        p.record_success_with_duration(50u, 600u); // exactly threshold => slow (1/4 = 25% < 50%)
    }
    CHECK(cb.state() == BreakerState::closed);
    CHECK(cb.stats().slow_calls_recorded == 4u);

    // Next window at t=1200: 2 fast + 2 slow => 50% >= 500 permille => Open!
    for (int i = 0; i < 2; ++i) {
        auto p = cb.try_enter(1200u);
        CHECK(p.allowed());
        p.record_success_with_duration(20u, 1200u);
    }
    {
        auto p = cb.try_enter(1200u);
        CHECK(p.allowed());
        p.record_success_with_duration(80u, 1200u);
        CHECK(cb.state() == BreakerState::closed);
    }
    {
        auto p = cb.try_enter(1200u);
        CHECK(p.allowed());
        p.record_success_with_duration(90u, 1200u);
    }
    CHECK(cb.state() == BreakerState::open);
    const auto st = cb.stats();
    CHECK(st.transitions_to_open == 1u);
    CHECK(st.slow_call_trips == 1u);
    CHECK(st.slow_calls_recorded == 6u);
    CHECK(st.open_gen == 1u);

    // HalfOpen slow probe re-opens the breaker.
    auto probe_slow = cb.try_enter(2200u);
    CHECK(probe_slow.allowed());
    CHECK(probe_slow.is_half_open_probe());
    probe_slow.record_success_with_duration(100u, 2250u);
    CHECK(cb.state() == BreakerState::open);
    const auto st2 = cb.stats();
    CHECK(st2.open_gen == 2u);
    CHECK(st2.slow_call_trips == 2u);
    CHECK(st2.probes_failed == 1u);

    // Recover with 2 fast probes at t=3250.
    auto p1 = cb.try_enter(3250u);
    CHECK(p1.allowed());
    p1.record_success_with_duration(10u, 3260u);
    CHECK(cb.state() == BreakerState::half_open);

    auto p2 = cb.try_enter(3260u);
    CHECK(p2.allowed());
    p2.record_success_with_duration(10u, 3270u);
    CHECK(cb.state() == BreakerState::closed);
    CHECK(cb.stats().transitions_to_closed == 1u);
}

void test_half_open_warmup_ramp() noexcept {
    CircuitBreakerConfig cfg{};
    cfg.bucket_duration_ns = 100u;
    cfg.bucket_count = 4u;
    cfg.min_requests = 2u;
    cfg.failure_rate_permille = 500u;
    cfg.open_duration_ns = 1000u;
    cfg.max_half_open_probes = 4u;
    cfg.half_open_success_threshold = 4u;
    cfg.half_open_warmup_probes = 3u;

    CircuitBreaker cb;
    CHECK(cb.init(cfg).has_value());

    ZeroAllocScope no_alloc;

    cb.force_open(100u);
    CHECK(cb.state() == BreakerState::open);
    CHECK(cb.stats().current_warmup_cap == 0u);

    // Open -> HalfOpen at t=1100: initial warmup cap == 1.
    auto p1 = cb.try_enter(1100u);
    CHECK(p1.allowed());
    CHECK(p1.is_half_open_probe());
    CHECK(cb.state() == BreakerState::half_open);
    CHECK(cb.stats().current_warmup_cap == 1u);
    CHECK(cb.stats().half_open_inflight == 1u);

    // 2nd concurrent probe must be rejected while succ_cnt == 0.
    auto rej1 = cb.try_enter(1101u);
    CHECK(!rej1.allowed());
    CHECK(cb.stats().rejected_half_open_full == 1u);

    // Neutral abort frees slot without advancing warmup ramp.
    p1.release_neutral();
    CHECK(cb.stats().half_open_inflight == 0u);
    CHECK(cb.stats().current_warmup_cap == 1u);

    // Re-enter and record 1st success -> warmup cap ramps 1 -> 2.
    auto p1b = cb.try_enter(1102u);
    CHECK(p1b.allowed());
    p1b.record_success(1103u);
    CHECK(cb.state() == BreakerState::half_open);
    CHECK(cb.stats().current_warmup_cap == 2u);

    // Now 2 concurrent probes are admitted, 3rd rejected.
    auto p2a = cb.try_enter(1104u);
    auto p2b = cb.try_enter(1105u);
    auto rej2 = cb.try_enter(1106u);
    CHECK(p2a.allowed());
    CHECK(p2b.allowed());
    CHECK(!rej2.allowed());
    CHECK(cb.stats().half_open_inflight == 2u);

    // 2nd success -> warmup cap ramps 2 -> 3.
    p2a.record_success(1107u);
    CHECK(cb.stats().current_warmup_cap == 3u);
    CHECK(cb.stats().half_open_inflight == 1u);

    auto p3a = cb.try_enter(1108u);
    auto p3b = cb.try_enter(1109u);
    auto rej3 = cb.try_enter(1110u);
    CHECK(p3a.allowed());
    CHECK(p3b.allowed());
    CHECK(!rej3.allowed());
    CHECK(cb.stats().half_open_inflight == 3u);

    // Failure re-opens breaker and resets warmup ramp on next HalfOpen.
    p3a.record_failure(1111u);
    CHECK(cb.state() == BreakerState::open);
    // Stale permits from previous gen safely drop/finish without affecting new gen.
    p2b.release_neutral();
    p3b.record_success(1112u);

    auto next_p1 = cb.try_enter(2111u);
    CHECK(next_p1.allowed());
    CHECK(cb.state() == BreakerState::half_open);
    CHECK(cb.stats().current_warmup_cap == 1u);
    CHECK(!cb.try_enter(2112u).allowed());

    // Drive 4 consecutive successes -> Closed.
    next_p1.record_success(2113u);
    for (int i = 0; i < 3; ++i) {
        auto pn = cb.try_enter(2120u + static_cast<uint64_t>(i));
        CHECK(pn.allowed());
        pn.record_success(2120u + static_cast<uint64_t>(i));
    }
    CHECK(cb.state() == BreakerState::closed);
    CHECK(cb.stats().current_warmup_cap == 0u);
}

void test_concurrent_slow_and_warmup() noexcept {
    CircuitBreakerConfig cfg{};
    cfg.bucket_duration_ns = 1'000'000u;
    cfg.bucket_count = 8u;
    cfg.min_requests = 8u;
    cfg.failure_rate_permille = 500u;
    cfg.open_duration_ns = 500'000u;
    cfg.max_half_open_probes = 4u;
    cfg.half_open_success_threshold = 4u;
    cfg.slow_call_duration_ns = 100u;
    cfg.slow_call_rate_permille = 500u;
    cfg.half_open_warmup_probes = 3u;

    CircuitBreaker cb;
    CHECK(cb.init(cfg).has_value());

    std::atomic<bool> start{false};
    constexpr int kThreads = 4;
    std::thread threads[kThreads];

    for (int t = 0; t < kThreads; ++t) {
        threads[t] = std::thread([&cb, &start, t]() {
            while (!start.load(std::memory_order_acquire)) {
            }
            uint64_t ts = 10'000'000u + static_cast<uint64_t>(t) * 1000u;
            for (int i = 0; i < 2000; ++i) {
                ts += 100'000u;
                auto p = cb.try_enter(ts);
                if (!p.allowed()) {
                    continue;
                }
                const int mode = (i + t) % 5;
                if (mode == 0) {
                    p.record_success_with_duration(150u, ts); // slow
                } else if (mode == 1) {
                    p.record_failure_with_duration(20u, ts);
                } else if (mode == 2) {
                    p.release_neutral();
                } else {
                    p.record_success_with_duration(20u, ts); // fast
                }
            }
        });
    }
    start.store(true, std::memory_order_release);
    for (int t = 0; t < kThreads; ++t) {
        threads[t].join();
    }

    const auto st = cb.stats();
    CHECK(st.half_open_inflight == 0u);
    CHECK(st.slow_calls_recorded > 0u);
}

} // namespace

int main() {
    test_v140_validation_and_warmup_math();
    test_slow_call_tripping_and_window_expiry();
    test_half_open_warmup_ramp();
    test_concurrent_slow_and_warmup();
    std::printf("PASS: test_control_v140\n");
    return 0;
}
