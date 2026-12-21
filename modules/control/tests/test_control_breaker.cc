// Unit, concurrency, RAII cancel-safety, and zero-alloc tests for
// CircuitBreaker and RetryBudget (Sluice::control).

#include <sluice/control/circuit_breaker.hpp>
#include <sluice/control/retry_budget.hpp>

#include <atomic>
#include <cstddef>
#include <cstdint>
#include <cstdio>
#include <cstdlib>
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

using namespace sluice::control;
using sluice::cxx::Error;

void test_breaker_validation_and_trip() noexcept {
    CircuitBreakerConfig bad{};
    bad.bucket_count = 0u;
    CHECK(!CircuitBreaker::validate(bad));
    bad.bucket_count = 17u;
    CHECK(!CircuitBreaker::validate(bad));
    bad.bucket_count = 4u;
    bad.max_half_open_probes = 0u;
    CHECK(!CircuitBreaker::validate(bad));

    CircuitBreakerConfig cfg{};
    cfg.bucket_duration_ns = 100u;
    cfg.bucket_count = 4u;
    cfg.min_requests = 4u;
    cfg.failure_rate_permille = 500u;
    cfg.open_duration_ns = 1000u;
    cfg.max_half_open_probes = 2u;
    cfg.half_open_success_threshold = 2u;

    CircuitBreaker cb;
    CHECK(cb.init(cfg).has_value());
    CHECK(cb.state() == BreakerState::closed);

    {
        AllocScope alloc;
        // 3 failures < min_requests (4): must stay Closed.
        for (int i = 0; i < 3; ++i) {
            auto p = cb.try_enter(100u);
            CHECK(p.allowed());
            CHECK(!p.is_half_open_probe());
            p.record_failure(100u);
        }
        CHECK(cb.state() == BreakerState::closed);

        // Old bucket expires after bucket_count * bucket_duration_ns (400 ns).
        auto p_ok = cb.try_enter(600u);
        CHECK(p_ok.allowed());
        p_ok.record_failure(600u);
        CHECK(cb.state() == BreakerState::closed);

        // 2 successes + 2 failures at t=1200 => 50% >= 500 permille => Open!
        for (int i = 0; i < 2; ++i) {
            auto p = cb.try_enter(1200u);
            CHECK(p.allowed());
            p.record_success(1200u);
        }
        {
            auto p = cb.try_enter(1200u);
            CHECK(p.allowed());
            p.record_failure(1200u);
            CHECK(cb.state() == BreakerState::closed);
        }
        {
            auto p = cb.try_enter(1200u);
            CHECK(p.allowed());
            p.record_failure(1200u);
        }
        CHECK(cb.state() == BreakerState::open);
        const auto s1 = cb.stats();
        CHECK(s1.open_gen == 1u);
        CHECK(s1.transitions_to_open == 1u);

        // Rejected while Open before open_until_ns (1200 + 1000 = 2200).
        CHECK(!cb.try_enter(2199u).allowed());
        CHECK(cb.stats().rejected_open == 1u);

        // Lazy transition to HalfOpen at exact open_until_ns (2200).
        auto pr1 = cb.try_enter(2200u);
        CHECK(pr1.allowed());
        CHECK(pr1.is_half_open_probe());
        CHECK(cb.state() == BreakerState::half_open);

        auto pr2 = cb.try_enter(2200u);
        CHECK(pr2.allowed());
        CHECK(pr2.is_half_open_probe());

        // 3rd probe rejected (max_half_open_probes == 2).
        CHECK(!cb.try_enter(2200u).allowed());
        CHECK(cb.stats().rejected_half_open_full == 1u);

        // Move-assign & RAII drop release probe slot without wedging HalfOpen!
        {
            BreakerPermit moved(std::move(pr1));
            CHECK(!pr1.allowed());
            CHECK(moved.allowed());
            // Destroyed while armed => auto release_neutral().
        }
        CHECK(cb.stats().half_open_inflight == 1u);
        CHECK(cb.stats().probes_aborted == 1u);

        // Freed slot can be acquired again!
        auto pr3 = cb.try_enter(2205u);
        CHECK(pr3.allowed());
        CHECK(cb.stats().half_open_inflight == 2u);

        // Explicit release_neutral() frees slot cleanly.
        pr3.release_neutral();
        CHECK(cb.stats().half_open_inflight == 1u);
        CHECK(cb.stats().probes_aborted == 2u);

        // One more probe completes 2 consecutive successes -> Closed!
        auto pr4 = cb.try_enter(2210u);
        CHECK(pr4.allowed());
        pr2.record_success(2210u);
        CHECK(cb.state() == BreakerState::half_open);
        pr4.record_success(2210u);
        CHECK(cb.state() == BreakerState::closed);

        const auto s2 = cb.stats();
        CHECK(s2.half_open_inflight == 0u);
        CHECK(s2.transitions_to_closed == 1u);
        CHECK(s2.probes_succeeded == 2u);
        CHECK(alloc.count() == 0u);
    }
}

void test_breaker_stale_probe_aba() noexcept {
    CircuitBreakerConfig cfg{};
    cfg.bucket_duration_ns = 100u;
    cfg.bucket_count = 2u;
    cfg.min_requests = 1u;
    cfg.failure_rate_permille = 1000u;
    cfg.open_duration_ns = 500u;
    cfg.max_half_open_probes = 2u;
    cfg.half_open_success_threshold = 1u;

    CircuitBreaker cb;
    CHECK(cb.init(cfg).has_value());

    // Enter Closed (gen=0) and keep a stale permit alive across Open/HalfOpen.
    auto stale_closed = cb.try_enter(100u);
    CHECK(stale_closed.allowed());

    cb.force_open(100u);
    CHECK(cb.stats().open_gen == 1u);

    // Enter HalfOpen (gen=1) with two probes.
    auto p1 = cb.try_enter(600u);
    auto p2 = cb.try_enter(600u);
    CHECK(p1.allowed() && p2.allowed());
    CHECK(p1.generation() == 1u && p2.generation() == 1u);

    // p1 fails -> reopens with gen=2!
    p1.record_failure(600u);
    CHECK(cb.state() == BreakerState::open);
    CHECK(cb.stats().open_gen == 2u);

    // Stale p2 (gen=1) succeeding MUST NOT close the newly reopened breaker (gen=2).
    p2.record_success(600u);
    CHECK(cb.state() == BreakerState::open);
    CHECK(cb.stats().open_gen == 2u);

    // Advance into gen=2 HalfOpen and succeed -> Closed!
    auto p3 = cb.try_enter(1100u);
    CHECK(p3.allowed());
    CHECK(p3.generation() == 2u);
    p3.record_success(1100u);
    CHECK(cb.state() == BreakerState::closed);

    // Stale Closed permit (gen=0) failing MUST NOT reopen gen=2 Closed breaker.
    stale_closed.record_failure(1100u);
    CHECK(cb.state() == BreakerState::closed);
    CHECK(cb.stats().open_gen == 2u);
}

void test_breaker_concurrent_stress() noexcept {
    CircuitBreakerConfig cfg{};
    cfg.bucket_duration_ns = 10'000u;
    cfg.bucket_count = 4u;
    cfg.min_requests = 4u;
    cfg.failure_rate_permille = 500u;
    cfg.open_duration_ns = 50'000u;
    cfg.max_half_open_probes = 3u;
    cfg.half_open_success_threshold = 2u;

    CircuitBreaker cb;
    CHECK(cb.init(cfg).has_value());

    std::atomic<uint64_t> max_inflight{0u};
    std::thread threads[4];
    for (int t = 0; t < 4; ++t) {
        threads[t] = std::thread([&cb, &max_inflight, t]() noexcept {
            for (uint64_t i = 0u; i < 400u; ++i) {
                const uint64_t now = 1000u + i * 2500u;
                BreakerPermit p = cb.try_enter(now);
                const auto st = cb.stats();
                uint64_t cur_max = max_inflight.load(std::memory_order_relaxed);
                while (st.half_open_inflight > cur_max &&
                       !max_inflight.compare_exchange_weak(
                           cur_max, st.half_open_inflight, std::memory_order_relaxed)) {
                }
                CHECK(st.half_open_inflight <= 3u);
                if (!p.allowed()) {
                    continue;
                }
                const uint64_t sel = (i + static_cast<uint64_t>(t)) % 5u;
                if (sel == 0u) {
                    // Drop while armed -> auto release_neutral()
                } else if (sel == 1u) {
                    p.record_failure(now);
                } else if (sel == 2u) {
                    p.release_neutral();
                } else {
                    p.record_success(now);
                }
            }
        });
    }
    for (int t = 0; t < 4; ++t) {
        threads[t].join();
    }
    CHECK(cb.stats().half_open_inflight == 0u);
    CHECK(max_inflight.load(std::memory_order_relaxed) <= 3u);
}

void test_retry_budget() noexcept {
    RetryBudgetConfig bad{};
    bad.deposit_per_request = 0u;
    CHECK(RetryBudget::create(bad).error() == Error::invalid_arg);

    RetryBudgetConfig cfg{};
    cfg.deposit_per_request = 1u;
    cfg.cost_per_retry = 5u;
    cfg.max_tokens = 15u;
    cfg.initial_tokens = 0u;
    cfg.min_retries_per_period = 2u;
    cfg.min_retries_period_ns = 1'000'000'000u;
    cfg.min_retries_burst = 1u;

    auto res = RetryBudget::create(cfg);
    CHECK(res.has_value());
    RetryBudget rb = std::move(*res);

    {
        AllocScope alloc;
        // Deposit 20 normal requests => capped at max_tokens = 15 (3 retries).
        for (int i = 0; i < 20; ++i) {
            rb.deposit_request();
        }
        CHECK(rb.tokens() == 15u);

        CHECK(rb.try_consume_retry(1000u));
        CHECK(rb.try_consume_retry(1000u));
        CHECK(rb.try_consume_retry(1000u));
        CHECK(rb.tokens() == 0u);

        // Bank empty -> GCRA low-QPS floor allows 1 burst retry.
        CHECK(rb.try_consume_retry(1000u));
        // Floor now exhausted -> reject immediately.
        CHECK(!rb.try_consume_retry(1000u));
        // After 500 ms (1/2 period of 2/s), floor refills 1 retry.
        CHECK(rb.try_consume_retry(500'001'000u));
        CHECK(!rb.try_consume_retry(500'001'000u));

        const auto st = rb.stats();
        CHECK(st.deposits == 20u);
        CHECK(st.retries_allowed_budget == 3u);
        CHECK(st.retries_allowed_floor == 2u);
        CHECK(st.retries_rejected == 2u);
        CHECK(alloc.count() == 0u);
    }

    rb.reset();
    CHECK(rb.tokens() == 0u);
    CHECK(rb.stats().deposits == 0u);

    // Without floor: strict ratio cap only.
    cfg.min_retries_per_period = 0u;
    auto strict_res = RetryBudget::create(cfg);
    CHECK(strict_res.has_value());
    RetryBudget strict = std::move(*strict_res);
    CHECK(!strict.try_consume_retry(1000u));
    for (int i = 0; i < 5; ++i) {
        strict.deposit_request();
    }
    CHECK(strict.try_consume_retry(1000u));
    CHECK(!strict.try_consume_retry(1000u));
}

void test_breaker_cross_gen_and_reset_isolation() noexcept {
    // 1) validate() rejects unreachable min_requests > bucket_count * 1,048,575.
    CircuitBreakerConfig cap_cfg{};
    cap_cfg.bucket_count = 2u;
    cap_cfg.min_requests = 2u * 1'048'575u;
    CHECK(CircuitBreaker::validate(cap_cfg));
    cap_cfg.min_requests = 2u * 1'048'575u + 1u;
    CHECK(!CircuitBreaker::validate(cap_cfg));

    // 2) reset() monotonically advances open_gen so pre-reset permits cannot affect post-reset state.
    CircuitBreakerConfig cfg{};
    cfg.bucket_duration_ns = 100u;
    cfg.bucket_count = 2u;
    cfg.min_requests = 2u;
    cfg.failure_rate_permille = 500u;
    cfg.open_duration_ns = 500u;
    cfg.max_half_open_probes = 2u;
    cfg.half_open_success_threshold = 1u;

    CircuitBreaker cb;
    CHECK(cb.init(cfg).has_value());
    auto pre_reset_closed = cb.try_enter(100u);
    CHECK(pre_reset_closed.allowed());
    CHECK(pre_reset_closed.generation() == 0u);

    cb.reset();
    CHECK(cb.state() == BreakerState::closed);
    CHECK(cb.stats().open_gen == 1u);

    // Pre-reset Closed permit failing MUST NOT pollute gen=1 buckets or trip gen=1.
    pre_reset_closed.record_failure(100u);
    auto post_reset_1 = cb.try_enter(100u);
    CHECK(post_reset_1.allowed());
    CHECK(post_reset_1.generation() == 1u);
    post_reset_1.record_failure(100u);
    // Only 1 failure in gen=1 (< min_requests=2): must remain Closed!
    CHECK(cb.state() == BreakerState::closed);
    CHECK(cb.stats().open_gen == 1u);

    // 3) Stale HalfOpen probe from gen=2 MUST NOT wipe gen=3's live Closed buckets.
    cb.force_open(200u); // open_gen = 2
    auto stale_ho = cb.try_enter(700u);
    CHECK(stale_ho.allowed() && stale_ho.is_half_open_probe() && stale_ho.generation() == 2u);
    auto ho_fail = cb.try_enter(700u);
    CHECK(ho_fail.allowed() && ho_fail.is_half_open_probe());
    ho_fail.record_failure(700u); // reopens to gen=3
    CHECK(cb.state() == BreakerState::open);
    CHECK(cb.stats().open_gen == 3u);

    auto ho_ok = cb.try_enter(1200u);
    CHECK(ho_ok.allowed() && ho_ok.generation() == 3u);
    ho_ok.record_success(1200u); // Closed at gen=3
    CHECK(cb.state() == BreakerState::closed);

    // Record 1 failure in gen=3 at t=1300.
    auto g3_f1 = cb.try_enter(1300u);
    CHECK(g3_f1.allowed());
    g3_f1.record_failure(1300u);
    CHECK(cb.state() == BreakerState::closed);

    // Stale HalfOpen probe (gen=2) completes now; MUST NOT clear gen=3's bucket!
    stale_ho.record_success(1300u);
    CHECK(cb.state() == BreakerState::closed);

    // Second failure in gen=3 at t=1300 must see the first failure and trip immediately!
    auto g3_f2 = cb.try_enter(1300u);
    CHECK(g3_f2.allowed());
    g3_f2.record_failure(1300u);
    CHECK(cb.state() == BreakerState::open);
    CHECK(cb.stats().open_gen == 4u);

    // 4) Out-of-order stale time-slice outcome MUST NOT overwrite a newer bucket in the same slot.
    cb.reset(); // Closed at gen=5
    auto late_p = cb.try_enter(100u); // abs_bucket = 1, slot = 1
    CHECK(late_p.allowed());

    // Advance to abs_bucket = 3 (same slot 1, bucket_count = 2) and record 1 failure.
    auto cur_p1 = cb.try_enter(300u);
    CHECK(cur_p1.allowed());
    cur_p1.record_failure(300u);
    CHECK(cb.state() == BreakerState::closed);

    // Late outcome from abs_bucket = 1 (older time slice) arrives; must NOT overwrite abs_bucket = 3.
    late_p.record_success(100u);

    // Second failure at abs_bucket = 3 must still see the first failure and trip!
    auto cur_p2 = cb.try_enter(300u);
    CHECK(cur_p2.allowed());
    cur_p2.record_failure(300u);
    CHECK(cb.state() == BreakerState::open);
}

} // namespace

int main() {
    test_breaker_validation_and_trip();
    test_breaker_stale_probe_aba();
    test_breaker_concurrent_stress();
    test_breaker_cross_gen_and_reset_isolation();
    test_retry_budget();
    std::printf("PASS: test_control_breaker\n");
    return 0;
}
