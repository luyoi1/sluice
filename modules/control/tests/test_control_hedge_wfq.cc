// Unit, concurrency, property & zero-alloc verification for
// BackoffPolicy, HedgeController, and WeightedFairQuota<MaxTenants> (Sluice::control).

#include <sluice/control.hpp>
#include <sluice/control/fair_quota.hpp>
#include <sluice/control/hedge.hpp>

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

using sluice::control::BackoffConfig;
using sluice::control::BackoffPolicy;
using sluice::control::FairQuotaConfig;
using sluice::control::HedgeConfig;
using sluice::control::HedgeController;
using sluice::control::HedgeStats;
using sluice::control::JitterMode;
using sluice::control::TenantQuotaConfig;
using sluice::control::TenantQuotaStats;
using sluice::control::WeightedFairQuota;
using sluice::cxx::Error;

// ---------------------------------------------------------------------------
// 1. BackoffPolicy: Full, Equal, Decorrelated Jitter + determinism + overflow
// ---------------------------------------------------------------------------
void test_backoff_policy() noexcept {
    AllocScope alloc;

    CHECK(!BackoffPolicy::validate(BackoffConfig{0u, 1000u, JitterMode::full, 1u}));
    CHECK(!BackoffPolicy::validate(BackoffConfig{2000u, 1000u, JitterMode::full, 1u}));
    CHECK(BackoffPolicy::validate(BackoffConfig{1000u, 1000u, JitterMode::decorrelated, 1u}));

    auto bad = BackoffPolicy::create(BackoffConfig{0u, 100u, JitterMode::equal, 42u});
    CHECK(!bad.has_value());
    CHECK(bad.error() == Error::invalid_arg);

    BackoffPolicy uninit;
    CHECK(!uninit.valid());
    CHECK(uninit.next_delay_ns(0u) == 0u);

    // Determinism with identical seed & divergence with different seed.
    auto p1 = BackoffPolicy::create(BackoffConfig{1'000'000ULL, 100'000'000ULL, JitterMode::full, 12345ULL});
    auto p2 = BackoffPolicy::create(BackoffConfig{1'000'000ULL, 100'000'000ULL, JitterMode::full, 12345ULL});
    auto p3 = BackoffPolicy::create(BackoffConfig{1'000'000ULL, 100'000'000ULL, JitterMode::full, 54321ULL});
    CHECK(p1.has_value() && p2.has_value() && p3.has_value());

    bool saw_diff = false;
    for (uint32_t a = 0u; a < 20u; ++a) {
        const uint64_t d1 = p1->next_delay_ns(a);
        const uint64_t d2 = p2->next_delay_ns(a);
        const uint64_t d3 = p3->next_delay_ns(a);
        CHECK(d1 == d2);
        CHECK(d1 <= 100'000'000ULL);
        if (d1 != d3) {
            saw_diff = true;
        }
    }
    CHECK(saw_diff);

    // Full jitter bounds: [0, min(cap, base * 2^attempt)].
    {
        auto pf = BackoffPolicy::create(BackoffConfig{1000ULL, 16000ULL, JitterMode::full, 0xA1ULL});
        CHECK(pf.has_value());
        for (uint32_t a = 0u; a < 10u; ++a) {
            const uint64_t expected_cap = (a >= 4u) ? 16000ULL : (1000ULL << a);
            for (int k = 0; k < 200; ++k) {
                const uint64_t d = pf->next_delay_ns(a);
                CHECK(d <= expected_cap);
            }
        }
        // Extreme attempt values must not cause shift UB.
        CHECK(pf->next_delay_ns(63u) <= 16000ULL);
        CHECK(pf->next_delay_ns(1000u) <= 16000ULL);
        CHECK(pf->next_delay_ns((std::numeric_limits<uint32_t>::max)()) <= 16000ULL);
    }

    // Equal jitter bounds: [cap_i / 2, cap_i].
    {
        auto pe = BackoffPolicy::create(BackoffConfig{1000ULL, 16000ULL, JitterMode::equal, 0xB2ULL});
        CHECK(pe.has_value());
        for (uint32_t a = 0u; a < 10u; ++a) {
            const uint64_t expected_cap = (a >= 4u) ? 16000ULL : (1000ULL << a);
            const uint64_t half = expected_cap >> 1u;
            for (int k = 0; k < 200; ++k) {
                const uint64_t d = pe->next_delay_ns(a);
                CHECK(d >= half);
                CHECK(d <= expected_cap);
            }
        }
    }

    // Decorrelated jitter bounds: [base, min(cap, clamp(prev, base, cap) * 3)].
    {
        constexpr uint64_t kBase = 1'000'000ULL;
        constexpr uint64_t kCap = 50'000'000ULL;
        auto pd = BackoffPolicy::create(BackoffConfig{kBase, kCap, JitterMode::decorrelated, 0xC3ULL});
        CHECK(pd.has_value());
        uint64_t prev = 0u;
        for (uint32_t step = 0u; step < 500u; ++step) {
            const uint64_t clamped_prev = (prev < kBase) ? kBase : ((prev > kCap) ? kCap : prev);
            const uint64_t hi = (clamped_prev > (kCap / 3u)) ? kCap : (clamped_prev * 3u);
            const uint64_t d = pd->next_delay_ns(step, prev);
            CHECK(d >= kBase);
            CHECK(d <= hi);
            CHECK(d <= kCap);
            prev = d;
        }
    }

    // UINT64_MAX cap must not overflow.
    {
        const uint64_t umax = (std::numeric_limits<uint64_t>::max)();
        auto pm = BackoffPolicy::create(BackoffConfig{1u, umax, JitterMode::decorrelated, 0xD4ULL});
        CHECK(pm.has_value());
        const uint64_t d = pm->next_delay_ns(10u, umax);
        CHECK(d >= 1u);
    }

    CHECK(alloc.count() == 0u);
}

// ---------------------------------------------------------------------------
// 2. HedgeController: ratio cap, low-QPS GCRA floor, concurrency & zero-alloc
// ---------------------------------------------------------------------------
void test_hedge_controller() noexcept {
    const double qnan = std::numeric_limits<double>::quiet_NaN();
    const double pinf = std::numeric_limits<double>::infinity();

    CHECK(!HedgeController::validate(HedgeConfig{10'000'000ULL, 0u, 0.05, 1u, 10'000'000'000ULL}));
    CHECK(!HedgeController::validate(HedgeConfig{10'000'000ULL, 1u, 0.0, 1u, 10'000'000'000ULL}));
    CHECK(!HedgeController::validate(HedgeConfig{10'000'000ULL, 1u, -0.1, 1u, 10'000'000'000ULL}));
    CHECK(!HedgeController::validate(HedgeConfig{10'000'000ULL, 1u, 1.01, 1u, 10'000'000'000ULL}));
    CHECK(!HedgeController::validate(HedgeConfig{10'000'000ULL, 1u, qnan, 1u, 10'000'000'000ULL}));
    CHECK(!HedgeController::validate(HedgeConfig{10'000'000ULL, 1u, pinf, 1u, 10'000'000'000ULL}));
    CHECK(!HedgeController::validate(HedgeConfig{10'000'000ULL, 1u, 0.05, 1u, 0u}));

    {
        AllocScope alloc;

        // 5% hedge ratio, floor = 2 hedges per 10s window.
        HedgeConfig cfg{};
        cfg.hedge_delay_ns = 10'000'000ULL;
        cfg.max_hedges_per_req = 1u;
        cfg.max_hedge_ratio = 0.05;
        cfg.min_hedges_per_window = 2u;
        cfg.window_ns = 10'000'000'000ULL;

        auto res = HedgeController::create(cfg);
        CHECK(res.has_value());
        HedgeController hc = std::move(*res);
        CHECK(hc.hedge_delay_ns() == 10'000'000ULL);
        CHECK(hc.max_hedges_per_req() == 1u);

        uint64_t now = 10'000'000'000ULL;
        // Zero primary traffic: floor allows exactly 2 hedges in the window, 3rd rejected.
        CHECK(hc.try_acquire_hedge(now));
        CHECK(hc.try_acquire_hedge(now));
        CHECK(!hc.try_acquire_hedge(now));

        // After 10s window passes, floor refills.
        now += 10'000'000'000ULL;
        CHECK(hc.try_acquire_hedge(now));

        // High-QPS ratio cap: 1000 primary requests at 5% = 50 budgeted hedges.
        hc.reset();
        now = 50'000'000'000ULL;
        for (int i = 0; i < 1000; ++i) {
            hc.record_primary(now);
        }
        uint64_t allowed = 0u;
        for (int i = 0; i < 100; ++i) {
            if (hc.try_acquire_hedge(now)) {
                ++allowed;
            }
        }
        // 50 from ratio budget + 2 from floor = 52 exactly.
        CHECK(allowed == 52u);
        const HedgeStats st = hc.stats();
        CHECK(st.primary_recorded == 1000u);
        CHECK(st.hedges_allowed_budget == 50u);
        CHECK(st.hedges_allowed_floor == 2u);
        CHECK(st.hedges_rejected == 48u);

        CHECK(alloc.count() == 0u);
    }

    // Multi-threaded lock-free stress (4 threads, 0 data race under TSan).
    {
        HedgeConfig cfg{};
        cfg.max_hedge_ratio = 0.10;
        cfg.min_hedges_per_window = 0u;
        cfg.window_ns = 1'000'000'000ULL;
        auto res = HedgeController::create(cfg);
        CHECK(res.has_value());
        HedgeController hc = std::move(*res);

        // Pre-deposit 1000 primary requests -> exactly 100 hedges available (10%).
        for (int i = 0; i < 1000; ++i) {
            hc.record_primary(1'000'000ULL);
        }

        std::atomic<uint64_t> acquired{0u};
        std::thread threads[4];
        for (int t = 0; t < 4; ++t) {
            threads[t] = std::thread([&hc, &acquired]() noexcept {
                for (int i = 0; i < 100; ++i) {
                    if (hc.try_acquire_hedge(1'000'000ULL)) {
                        acquired.fetch_add(1u, std::memory_order_relaxed);
                    }
                }
            });
        }
        for (int t = 0; t < 4; ++t) {
            threads[t].join();
        }
        CHECK(acquired.load(std::memory_order_relaxed) == 100u);
        const HedgeStats st = hc.stats();
        CHECK(st.hedges_allowed_budget == 100u);
        CHECK(st.hedges_rejected == 300u);
    }
}

// ---------------------------------------------------------------------------
// 3. WeightedFairQuota<MaxTenants>: work-conserving, non-work-conserving,
//    guaranteed protection, fractional refill, saturation & zero-alloc
// ---------------------------------------------------------------------------
void test_weighted_fair_quota() noexcept {
    AllocScope alloc;

    using Quota16 = WeightedFairQuota<16u>;

    CHECK(!Quota16::validate(FairQuotaConfig{0u, 100u, true}));
    CHECK(!Quota16::validate(FairQuotaConfig{100u, 0u, true}));
    CHECK(Quota16::validate(FairQuotaConfig{1000u, 1000u, true}));

    // 3a) Work-Conserving mode: idle borrowing + guaranteed/fair share non-starvation.
    {
        auto res = Quota16::create(FairQuotaConfig{1000u, 1000u, true});
        CHECK(res.has_value());
        Quota16 wfq = std::move(*res);

        // Tenant 0: weight 1, guaranteed 200/s, burst 500.
        // Tenant 1: weight 3, guaranteed 0/s, burst 600.
        // Unreserved = 800/s -> T0 gets 200 + 200 = 400/s, T1 gets 0 + 600 = 600/s.
        CHECK(wfq.configure_tenant(0u, TenantQuotaConfig{1u, 200u, 500u}).has_value());
        CHECK(wfq.configure_tenant(1u, TenantQuotaConfig{3u, 0u, 600u}).has_value());
        CHECK(wfq.active_tenants() == 2u);
        CHECK(wfq.total_weight() == 4u);
        CHECK(wfq.total_guaranteed_units_per_sec() == 200u);

        // Overcommitting guaranteed capacity beyond total_units_per_sec must fail cleanly.
        CHECK(!wfq.configure_tenant(2u, TenantQuotaConfig{1u, 801u, 100u}).has_value());
        CHECK(!wfq.configure_tenant(16u, TenantQuotaConfig{1u, 0u, 100u}).has_value());
        CHECK(!wfq.configure_tenant(2u, TenantQuotaConfig{0u, 0u, 100u}).has_value());
        CHECK(!wfq.configure_tenant(2u, TenantQuotaConfig{1u, 0u, 0u}).has_value());

        CHECK(wfq.stats(0u).effective_rate_per_sec == 400u);
        CHECK(wfq.stats(1u).effective_rate_per_sec == 600u);

        const uint64_t t0 = 1'000'000'000ULL;
        // Tenant 1 is active while Tenant 0 is idle: T1 can consume its 600 + borrow 400 = 1000!
        CHECK(wfq.try_acquire(1u, 900u, t0));
        CHECK(wfq.stats(1u).borrowed_units == 300u);
        CHECK(wfq.stats(1u).acquired_units == 900u);

        // Further 200 exceeds remaining shared pool (100) -> rejected.
        CHECK(!wfq.try_acquire(1u, 200u, t0));
        CHECK(wfq.stats(1u).rejected_requests == 1u);

        // Tenant 0 wakes up at t0: its own guaranteed+fair bucket (500) is NOT starved!
        CHECK(wfq.try_acquire(0u, 500u, t0));
        CHECK(wfq.stats(0u).borrowed_units == 0u);
        CHECK(wfq.stats(0u).acquired_units == 500u);

        // After 1 second (t0 + 1s): T0 refills by 400, T1 refills by 600.
        const uint64_t t1 = t0 + 1'000'000'000ULL;
        CHECK(wfq.stats(0u, t1).available_units == 400u);
        CHECK(wfq.stats(1u, t1).available_units == 600u);
        CHECK(wfq.try_acquire(0u, 400u, t1));
        CHECK(wfq.try_acquire(1u, 600u, t1));
        CHECK(!wfq.try_acquire(0u, 1u, t1));
        CHECK(!wfq.try_acquire(1u, 1u, t1));

        // Remove tenant 1 -> tenant 0 now gets 100% (1000/s) effective rate!
        CHECK(wfq.remove_tenant(1u).has_value());
        CHECK(!wfq.remove_tenant(1u).has_value());
        CHECK(!wfq.try_acquire(1u, 1u, t1));
        CHECK(wfq.stats(0u).effective_rate_per_sec == 1000u);
    }

    // 3b) Non-Work-Conserving mode: strict isolation (no borrowing from idle peers).
    {
        auto res = Quota16::create(FairQuotaConfig{1000u, 1000u, false});
        CHECK(res.has_value());
        Quota16 wfq = std::move(*res);

        CHECK(wfq.configure_tenant(0u, TenantQuotaConfig{1u, 0u, 250u}).has_value());
        CHECK(wfq.configure_tenant(1u, TenantQuotaConfig{3u, 0u, 750u}).has_value());

        const uint64_t t0 = 10'000'000'000ULL;
        // Even though Tenant 1 is completely idle, Tenant 0 is strictly capped at its own 250 burst.
        CHECK(wfq.try_acquire(0u, 250u, t0));
        CHECK(!wfq.try_acquire(0u, 1u, t0));
        CHECK(wfq.stats(0u).borrowed_units == 0u);
        CHECK(wfq.stats(0u).rejected_requests == 1u);

        // Fractional nanosecond refill accuracy: 1000 steps of 1 ms at 250 units/s = exact 250 units!
        uint64_t t = t0;
        uint64_t admitted = 0u;
        for (int ms = 1; ms <= 1000; ++ms) {
            t += 1'000'000ULL; // 1 ms -> 0.25 units/step
            if (wfq.try_acquire(0u, 1u, t)) {
                ++admitted;
            }
        }
        CHECK(admitted == 250u);

        // Backward clock jitter must not underflow or mint spurious tokens.
        CHECK(!wfq.try_acquire(0u, 1u, t - 500'000'000ULL));

        // Huge timestamp jump must saturate cleanly at max_burst_units.
        const uint64_t umax = (std::numeric_limits<uint64_t>::max)();
        CHECK(wfq.try_acquire(0u, 250u, umax));
        CHECK(!wfq.try_acquire(0u, 1u, umax));
    }

    // 3c) MaxTenants == 1024 compile-time upper bound smoke check (zero heap allocation).
    {
        WeightedFairQuota<1024u> big;
        CHECK(big.init(FairQuotaConfig{102400u, 102400u, true}).has_value());
        CHECK(big.configure_tenant(0u, TenantQuotaConfig{1u, 100u, 100u}).has_value());
        CHECK(big.configure_tenant(1023u, TenantQuotaConfig{1u, 100u, 100u}).has_value());
        CHECK(big.try_acquire(1023u, 50u, 1000u));
        const TenantQuotaStats st = big.stats(1023u);
        CHECK(st.registered);
        CHECK(st.acquired_units == 50u);
    }

    // 3d) RB-3 regression: work-conserving mode must strictly conserve aggregate rate
    //     at <= total_units_per_sec in steady state (no (2 - 1/N) over-admission).
    {
        auto res = Quota16::create(FairQuotaConfig{1000u, 1000u, true});
        CHECK(res.has_value());
        Quota16 wfq = std::move(*res);

        for (uint32_t i = 0u; i < 10u; ++i) {
            CHECK(wfq.configure_tenant(i, TenantQuotaConfig{1u, 0u, 100u}).has_value());
        }

        uint64_t t = 1'000'000'000ULL;
        // Initial burst at t0: T0 borrows 1000 (100 own + 900 borrowed), then T1..T9
        // claim their own protected 100 each -> shared_debt_ records exact 900 deficit.
        CHECK(wfq.try_acquire(0u, 1000u, t));
        CHECK(wfq.shared_debt() == 0u);
        for (uint32_t i = 1u; i < 10u; ++i) {
            CHECK(wfq.try_acquire(i, 100u, t));
        }
        CHECK(wfq.shared_debt() == 900u);

        // Over 20 steady-state seconds with all 10 tenants active:
        // T0 must NOT be able to borrow again; aggregate admission per second == exact 1000.
        uint64_t steady_total = 0u;
        for (uint64_t sec = 1u; sec <= 20u; ++sec) {
            t += 1'000'000'000ULL;
            CHECK(!wfq.try_acquire(0u, 1000u, t));
            CHECK(!wfq.try_acquire(0u, 200u, t));
            uint64_t sec_admitted = 0u;
            for (uint32_t i = 0u; i < 10u; ++i) {
                CHECK(wfq.try_acquire(i, 100u, t));
                sec_admitted += 100u;
            }
            // No further borrowing allowed in this second.
            CHECK(!wfq.try_acquire(0u, 1u, t));
            CHECK(sec_admitted == 1000u);
            CHECK(wfq.shared_debt() == 900u);
            steady_total += sec_admitted;
        }
        CHECK(steady_total == 20u * 1000u);

        // Peers T1..T9 go idle across 1000 x 1ms sub-second steps:
        // accrued 1000 units pays off the 900 debt exactly and leaves 100 in shared pool.
        for (int ms = 1; ms <= 1000; ++ms) {
            t += 1'000'000ULL;
            if (ms == 1000) {
                CHECK(wfq.try_acquire(0u, 100u, t));
            } else {
                // Probe without borrowing (cost=0 is a no-op; check debt shrinks monotonically).
                CHECK(!wfq.try_acquire(0u, 500u, t));
            }
        }
        CHECK(wfq.shared_debt() == 0u);

        // Next second with peers still idle: debt is 0, so T0 can borrow full 1000 again!
        t += 1'000'000'000ULL;
        CHECK(wfq.try_acquire(0u, 1000u, t));
        CHECK(wfq.shared_debt() == 0u);

        // reset() clears shared_debt_.
        CHECK(wfq.try_acquire(1u, 100u, t));
        CHECK(wfq.shared_debt() == 100u);
        wfq.reset();
        CHECK(wfq.shared_debt() == 0u);
    }

    CHECK(alloc.count() == 0u);
}

} // namespace

int main() {
    test_backoff_policy();
    test_hedge_controller();
    test_weighted_fair_quota();
    std::printf("PASS: test_control_hedge_wfq\n");
    return 0;
}
