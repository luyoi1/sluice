// Deterministic stability-invariant & seeded PRNG property test suite for Sluice::control:
//   - HistogramDelta (resets, relaxed-atomic skew, UINT64_MAX saturation, NaN/Inf/monotonicity)
//   - AimdPolicy & GradientPolicy (step bounds, [min, max] clamping, adversarial spikes, NaN/Inf)
//   - CircuitBreaker (cooldowns, consecutive healthy recovery, 512/1024+ open epoch wraparound,
//     8192/16384+ idle time-slice jumps, UINT64_MAX saturation, shadow-model FSM fuzzing)
//   - GcraRateLimiter (rate conservation, exact retry_after_ns, large timestamp jumps, 128-bit math)
//   - RetryBudget (ratio cap, GCRA floor bound, saturating deposits, accounting conservation)
//   - AdaptiveLaneController & AdaptiveGateController (cooldown + backward-clock jitter + bounds)

#include <sluice/control.hpp>
#include <sluice/cxx/engine.hpp>
#include <sluice/cxx/gate.hpp>
#include <sluice/cxx/lane.hpp>

#include <array>
#include <atomic>
#include <cmath>
#include <cstddef>
#include <cstdint>
#include <cstdio>
#include <cstdlib>
#include <limits>
#include <new>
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

// Deterministic SplitMix64 PRNG (portable, zero heap allocations, no <random> dependency).
struct SeededRng {
    uint64_t state = 0x51C0FFEE12345678ULL;

    explicit constexpr SeededRng(uint64_t seed) noexcept : state(seed) {}

    [[nodiscard]] uint64_t next_u64() noexcept {
        uint64_t z = (state += 0x9E3779B97F4A7C15ULL);
        z = (z ^ (z >> 30u)) * 0xBF58476D1CE4E5B9ULL;
        z = (z ^ (z >> 27u)) * 0x94D049BB133111EBULL;
        return z ^ (z >> 31u);
    }

    [[nodiscard]] uint64_t range_u64(uint64_t lo, uint64_t hi) noexcept {
        if (lo >= hi) {
            return lo;
        }
        const uint64_t span = hi - lo;
        if (span == (std::numeric_limits<uint64_t>::max)()) {
            return next_u64();
        }
        return lo + (next_u64() % (span + 1u));
    }

    [[nodiscard]] uint32_t range_u32(uint32_t lo, uint32_t hi) noexcept {
        return static_cast<uint32_t>(range_u64(lo, hi));
    }

    [[nodiscard]] double unit_double() noexcept {
        return static_cast<double>(next_u64() >> 11u) * (1.0 / 9007199254740992.0);
    }

    [[nodiscard]] bool chance_pct(uint32_t pct) noexcept {
        return range_u32(0u, 99u) < pct;
    }
};

using namespace sluice::control;
using namespace sluice::cxx;
namespace cdetail = sluice::control::detail;

[[nodiscard]] slc_latency_hist_t make_raw_hist() noexcept {
    slc_latency_hist_t h{};
    h.struct_size = static_cast<uint32_t>(sizeof(h));
    h.abi_version = SLC_LATENCY_HIST_ABI_VERSION;
    return h;
}

// ---------------------------------------------------------------------------
// 1. HistogramDelta: counter resets, relaxed skew, saturation, NaN/Inf safety
// ---------------------------------------------------------------------------
void prop_histogram_delta() noexcept {
    AllocScope alloc;
    SeededRng rng(0xA11CE001ULL);
    const uint64_t umax = (std::numeric_limits<uint64_t>::max)();
    const double qnan = std::numeric_limits<double>::quiet_NaN();
    const double pinf = std::numeric_limits<double>::infinity();
    const double ninf = -std::numeric_limits<double>::infinity();

    // 1a) Explicit edge cases: NaN/Inf quantiles, overflow bucket 23 without peak, saturation.
    {
        slc_latency_hist_t prev = make_raw_hist();
        slc_latency_hist_t cur = make_raw_hist();
        cur.buckets[23] = umax;
        cur.buckets[0] = 100u;
        cur.sum_us = umax;
        cur.max_us = 1000u; // <= kOverflowBucketLowerUs
        const HistogramDelta d = HistogramDelta::diff(prev, cur);
        CHECK(d.count == umax);
        CHECK(std::isfinite(d.mean_us()) && d.mean_us() >= 0.0);

        // Must never return NaN, Inf, or UINT64_MAX (~1.84e19) when max_us <= 2^22.
        const double probes[] = {ninf, -1.0, 0.0, 0.5, 0.99, 1.0, 2.0, pinf, qnan};
        for (double p : probes) {
            const double v = d.quantile_us(p);
            CHECK(std::isfinite(v));
            CHECK(v >= 0.0);
            CHECK(v <= static_cast<double>(HistogramDelta::kOverflowBucketLowerUs));
        }
    }

    // 1b) Malformed HistogramDelta (count > 0 with empty buckets) must still be finite & 0.
    {
        HistogramDelta malformed{};
        malformed.count = 42u;
        CHECK(malformed.quantile_us(0.5) == 0.0);
        CHECK(malformed.quantile_us(1.0) == 0.0);
        CHECK(malformed.quantile_us(qnan) == 0.0);
    }

    // 1c) 5,000 seeded PRNG trials covering resets, partial skew, overflow, and combine().
    static constexpr double kMonoPs[] = {0.0, 0.01, 0.10, 0.25, 0.50, 0.75, 0.90, 0.95, 0.99, 1.0};
    for (int trial = 0; trial < 5000; ++trial) {
        slc_latency_hist_t prev = make_raw_hist();
        slc_latency_hist_t cur = make_raw_hist();
        const uint32_t mode = rng.range_u32(0u, 4u);
        for (std::size_t i = 0u; i < HistogramDelta::kBuckets; ++i) {
            if (mode == 0u) {
                // Normal monotonic growth
                prev.buckets[i] = rng.range_u64(0u, 10000u);
                cur.buckets[i] = prev.buckets[i] + (rng.chance_pct(40u) ? rng.range_u64(0u, 5000u) : 0u);
            } else if (mode == 1u) {
                // Full or partial counter reset (cur < prev)
                prev.buckets[i] = rng.range_u64(100u, 100000u);
                cur.buckets[i] = rng.range_u64(0u, prev.buckets[i]);
            } else if (mode == 2u) {
                // Relaxed-atomic mixed skew (some buckets grow, some regress)
                prev.buckets[i] = rng.range_u64(0u, 100000u);
                cur.buckets[i] = rng.range_u64(0u, 100000u);
            } else if (mode == 3u) {
                // Near-UINT64_MAX saturation
                prev.buckets[i] = rng.chance_pct(50u) ? (umax - rng.range_u64(0u, 100u)) : 0u;
                cur.buckets[i] = rng.chance_pct(50u) ? umax : rng.range_u64(0u, umax);
            } else {
                // Sparse single-bucket or overflow-heavy
                prev.buckets[i] = 0u;
                cur.buckets[i] = (i == 23u || rng.chance_pct(10u)) ? rng.range_u64(0u, 1000000u) : 0u;
            }
        }
        prev.sum_us = rng.next_u64();
        cur.sum_us = rng.next_u64();
        prev.max_us = rng.chance_pct(50u) ? rng.range_u64(0u, 10'000'000u) : rng.next_u64();
        cur.max_us = rng.chance_pct(50u) ? rng.range_u64(0u, 20'000'000u) : rng.next_u64();

        const HistogramDelta d = HistogramDelta::diff(prev, cur);

        // Count consistency: exact saturating sum of delta buckets.
        uint64_t expected_count = 0u;
        for (std::size_t i = 0u; i < HistogramDelta::kBuckets; ++i) {
            CHECK(d.buckets[i] == cdetail::sat_sub_u64(cur.buckets[i], prev.buckets[i]));
            expected_count = cdetail::sat_add_u64(expected_count, d.buckets[i]);
        }
        CHECK(d.count == expected_count);

        if (d.count == 0u) {
            CHECK(d.empty());
            CHECK(d.sum_us == 0u);
            CHECK(d.max_us == 0u);
            CHECK(d.mean_us() == 0.0);
            CHECK(d.quantile_us(0.5) == 0.0);
            CHECK(d.quantile_us(qnan) == 0.0);
        } else {
            CHECK(!d.empty());
            CHECK(std::isfinite(d.mean_us()) && d.mean_us() >= 0.0);

            // Quantiles must be finite, non-negative, and monotonic in p.
            double prev_q = -1.0;
            for (double p : kMonoPs) {
                const double q = d.quantile_us(p);
                CHECK(std::isfinite(q));
                CHECK(q >= 0.0);
                if (prev_q >= 0.0) {
                    CHECK(q + 1e-6 >= prev_q);
                }
                prev_q = q;
            }
            // Out-of-range / NaN / Inf p values must always produce finite non-negative outputs.
            CHECK(std::isfinite(d.quantile_us(qnan)) && d.quantile_us(qnan) >= 0.0);
            CHECK(std::isfinite(d.quantile_us(pinf)) && d.quantile_us(pinf) >= 0.0);
            CHECK(std::isfinite(d.quantile_us(ninf)) && d.quantile_us(ninf) >= 0.0);
            CHECK(d.quantile_us(ninf) == d.quantile_us(0.0));
            CHECK(d.quantile_us(pinf) == d.quantile_us(1.0));
        }

        // combine() commutativity & saturation safety.
        const HistogramDelta comb = HistogramDelta::combine(d, d);
        CHECK(comb.count >= d.count);
        CHECK(comb.max_us == d.max_us);
        CHECK(std::isfinite(comb.mean_us()) && comb.mean_us() >= 0.0);
        CHECK(std::isfinite(comb.p99_us()) && comb.p99_us() >= 0.0);
    }

    CHECK(alloc.count() == 0u);
}

// ---------------------------------------------------------------------------
// 2. AimdPolicy & GradientPolicy: step bounds, clamping, NaN/Inf/spike safety
// ---------------------------------------------------------------------------
void prop_aimd_and_gradient_policies() noexcept {
    AllocScope alloc;
    SeededRng rng(0xB0B00002ULL);
    const uint64_t umax = (std::numeric_limits<uint64_t>::max)();
    const double qnan = std::numeric_limits<double>::quiet_NaN();
    const double pinf = std::numeric_limits<double>::infinity();
    const double ninf = -std::numeric_limits<double>::infinity();
    const double dmax = (std::numeric_limits<double>::max)();

    // 2a) AimdPolicy: 10,000 seeded PRNG trials checking exact step-size & clamping invariants.
    for (int trial = 0; trial < 10000; ++trial) {
        AimdConfig cfg{};
        cfg.target_latency_us = 1.0 + rng.unit_double() * 100000.0;
        cfg.min_utilization = rng.unit_double();
        cfg.min_samples = rng.range_u64(0u, 32u);
        cfg.step_up = rng.chance_pct(15u) ? (umax / 2u) : rng.range_u64(1u, 64u);
        cfg.backoff_num = rng.range_u64(1u, 99u);
        cfg.backoff_den = cfg.backoff_num + rng.range_u64(1u, 100u);
        cfg.overload_threshold = rng.range_u64(0u, 5u);
        cfg.backoff_on_deadline_expired = rng.chance_pct(75u);

        AimdPolicy pol;
        CHECK(pol.init(cfg).has_value());

        PolicySample ps{};
        if (rng.chance_pct(10u)) {
            ps.min_limit = umax - rng.range_u64(0u, 1000u);
            ps.max_limit = umax;
        } else {
            ps.min_limit = rng.range_u64(1u, 500u);
            ps.max_limit = ps.min_limit + rng.range_u64(0u, 5000u);
        }
        ps.current_limit = rng.chance_pct(80u)
                               ? rng.range_u64(ps.min_limit, ps.max_limit)
                               : rng.next_u64(); // adversarial out-of-range current_limit
        ps.sample_count = rng.range_u64(0u, 64u);
        ps.delta_overloaded = rng.chance_pct(25u) ? rng.range_u64(1u, 10u) : 0u;
        ps.delta_deadline_expired = rng.chance_pct(20u) ? rng.range_u64(1u, 5u) : 0u;

        const uint32_t lat_mode = rng.range_u32(0u, 6u);
        if (lat_mode == 0u) ps.observed_latency_us = 0.0;
        else if (lat_mode == 1u) ps.observed_latency_us = cfg.target_latency_us * rng.unit_double();
        else if (lat_mode == 2u) ps.observed_latency_us = cfg.target_latency_us * (1.01 + rng.unit_double() * 20.0);
        else if (lat_mode == 3u) ps.observed_latency_us = qnan;
        else if (lat_mode == 4u) ps.observed_latency_us = pinf;
        else if (lat_mode == 5u) ps.observed_latency_us = ninf;
        else ps.observed_latency_us = dmax;

        ps.utilization = rng.chance_pct(10u) ? qnan : (rng.unit_double() * 1.5);

        const uint64_t cur = cdetail::clamp_u64(ps.current_limit, ps.min_limit, ps.max_limit);
        const uint64_t next = pol.compute(ps);

        // Strict [min, max] clamping.
        CHECK(next >= ps.min_limit);
        CHECK(next <= ps.max_limit);

        // Strict upward step bound.
        CHECK(next <= cdetail::sat_add_u64(cur, cfg.step_up));

        // Strict downward step bound.
        const uint64_t ratio_dec = cdetail::mul_ratio_floor_sat(cur, cfg.backoff_num, cfg.backoff_den);
        uint64_t min_expected = ratio_dec;
        if (min_expected == cur && cur > ps.min_limit) {
            min_expected = cur - 1u;
        }
        min_expected = cdetail::clamp_u64(min_expected, ps.min_limit, ps.max_limit);
        CHECK(next >= min_expected);

        // Never increase under overload, deadline expiry, high latency, NaN latency, or idle util.
        const bool bad_signal =
            (ps.sample_count >= cfg.min_samples && ps.observed_latency_us > cfg.target_latency_us) ||
            (cfg.overload_threshold > 0u && ps.delta_overloaded >= cfg.overload_threshold) ||
            (cfg.backoff_on_deadline_expired && ps.delta_deadline_expired > 0u);
        if (bad_signal) {
            CHECK(next <= cur);
        }
        if (std::isnan(ps.observed_latency_us) || ps.observed_latency_us < 0.0 ||
            std::isnan(ps.utilization) || ps.utilization < cfg.min_utilization) {
            CHECK(next <= cur);
        }
    }

    // 2b) GradientPolicy: targeted NaN, negative, +Inf, DBL_MAX, and UINT64_MAX edge cases.
    {
        GradientConfig cfg{};
        cfg.ewma_short_alpha = 0.25;
        cfg.ewma_long_alpha = 0.05;
        cfg.long_rtt_drift = 1.01;
        cfg.smoothing = 0.5;
        cfg.min_gradient = 0.5;
        cfg.tolerance = 1.0;
        cfg.queue_headroom_scale = 2.0;
        cfg.min_samples = 4u;
        GradientPolicy pol;
        CHECK(pol.init(cfg).has_value());

        PolicySample ps{};
        ps.min_limit = 4u;
        ps.max_limit = 64u;
        ps.current_limit = 32u;
        ps.sample_count = 10u;
        ps.utilization = 1.0;
        ps.observed_latency_us = 200.0;
        CHECK(pol.compute(ps) == 32u); // anchor at 200 us

        // NaN and negative latency must NOT corrupt EWMAs to 1.0 us or increase limit.
        ps.observed_latency_us = qnan;
        CHECK(pol.compute(ps) == 32u);
        CHECK(std::fabs(pol.short_rtt_us() - 200.0) < 1e-9);
        CHECK(std::fabs(pol.long_rtt_us() - 200.0) < 1e-9);

        ps.observed_latency_us = -50.0;
        CHECK(pol.compute(ps) == 32u);
        CHECK(std::fabs(pol.short_rtt_us() - 200.0) < 1e-9);

        ps.observed_latency_us = ninf;
        CHECK(pol.compute(ps) == 32u);

        // +Inf latency spike must back off cleanly (NEVER treat +Inf as 1.0 us fast!).
        ps.observed_latency_us = pinf;
        const uint64_t after_inf = pol.compute(ps);
        CHECK(after_inf < 32u);
        CHECK(after_inf >= ps.min_limit);
        CHECK(std::isfinite(pol.short_rtt_us()) && pol.short_rtt_us() >= 1.0);
        CHECK(std::isfinite(pol.long_rtt_us()) && pol.long_rtt_us() >= 1.0);

        // Extreme tolerance + DBL_MAX latency must never produce NaN or float-to-int UB.
        GradientConfig ext_cfg = cfg;
        ext_cfg.tolerance = 1.0e300;
        ext_cfg.long_rtt_drift = 1.0e300;
        GradientPolicy ext_pol;
        CHECK(ext_pol.init(ext_cfg).has_value());
        PolicySample big{};
        big.min_limit = umax - 100u;
        big.max_limit = umax;
        big.current_limit = umax - 50u;
        big.sample_count = 16u;
        big.utilization = 1.0;
        big.observed_latency_us = dmax;
        const uint64_t r1 = ext_pol.compute(big);
        CHECK(r1 >= big.min_limit && r1 <= big.max_limit);
        big.current_limit = r1;
        const uint64_t r2 = ext_pol.compute(big);
        CHECK(r2 >= big.min_limit && r2 <= big.max_limit);
        CHECK(std::isfinite(ext_pol.short_rtt_us()) && ext_pol.short_rtt_us() >= 1.0);
        CHECK(std::isfinite(ext_pol.long_rtt_us()) && ext_pol.long_rtt_us() >= 1.0);
    }

    // 2c) GradientPolicy: 10,000 seeded PRNG multi-step trajectories with shocks & spikes.
    for (int seq = 0; seq < 200; ++seq) {
        GradientConfig cfg{};
        cfg.ewma_short_alpha = 0.05 + rng.unit_double() * 0.95;
        cfg.ewma_long_alpha = 0.005 + rng.unit_double() * (cfg.ewma_short_alpha - 0.005);
        cfg.long_rtt_drift = 1.0 + rng.unit_double() * 0.05;
        cfg.smoothing = 0.05 + rng.unit_double() * 0.95;
        cfg.min_gradient = 0.1 + rng.unit_double() * 0.9;
        cfg.tolerance = 1.0 + rng.unit_double() * 1.5;
        cfg.queue_headroom_scale = rng.unit_double() * 3.0;
        cfg.min_samples = rng.range_u64(1u, 16u);
        cfg.min_utilization = rng.unit_double();
        cfg.backoff_on_deadline_expired = rng.chance_pct(80u);

        GradientPolicy pol;
        CHECK(pol.init(cfg).has_value());

        const bool huge_range = rng.chance_pct(15u);
        const uint64_t min_lim = huge_range ? (umax - 10000u) : rng.range_u64(1u, 100u);
        const uint64_t max_lim = huge_range ? umax : (min_lim + rng.range_u64(0u, 2000u));
        uint64_t cur = rng.range_u64(min_lim, max_lim);

        for (int step = 0; step < 50; ++step) {
            PolicySample ps{};
            ps.min_limit = min_lim;
            ps.max_limit = max_lim;
            ps.current_limit = cur;
            ps.sample_count = rng.range_u64(0u, 32u);
            ps.utilization = rng.chance_pct(5u) ? qnan : (rng.unit_double() * 1.5);
            ps.delta_overloaded = rng.chance_pct(15u) ? rng.range_u64(1u, 5u) : 0u;
            ps.delta_deadline_expired = rng.chance_pct(15u) ? rng.range_u64(1u, 5u) : 0u;

            const uint32_t lm = rng.range_u32(0u, 8u);
            if (lm == 0u) ps.observed_latency_us = 0.0;
            else if (lm == 1u) ps.observed_latency_us = 100.0;
            else if (lm == 2u) ps.observed_latency_us = 10000.0;
            else if (lm == 3u) ps.observed_latency_us = 1.0e9;
            else if (lm == 4u) ps.observed_latency_us = dmax;
            else if (lm == 5u) ps.observed_latency_us = pinf;
            else if (lm == 6u) ps.observed_latency_us = qnan;
            else if (lm == 7u) ps.observed_latency_us = -10.0;
            else ps.observed_latency_us = ninf;

            const uint64_t next = pol.compute(ps);
            CHECK(next >= min_lim && next <= max_lim);
            if (pol.initialized()) {
                CHECK(std::isfinite(pol.short_rtt_us()) && pol.short_rtt_us() >= 1.0);
                CHECK(std::isfinite(pol.long_rtt_us()) && pol.long_rtt_us() >= 1.0);
            }
            if (cfg.backoff_on_deadline_expired && ps.delta_deadline_expired > 0u) {
                CHECK(next <= cur);
            }
            cur = next;
        }
    }

    // 2d) Step-input stability: sustained 10x spike drives limit down; recovery climbs smoothly.
    {
        GradientConfig cfg{};
        cfg.ewma_short_alpha = 0.3;
        cfg.ewma_long_alpha = 0.05;
        cfg.long_rtt_drift = 1.002;
        cfg.smoothing = 0.25;
        cfg.min_gradient = 0.5;
        cfg.tolerance = 1.05;
        cfg.queue_headroom_scale = 0.5;
        cfg.min_samples = 4u;
        GradientPolicy pol;
        CHECK(pol.init(cfg).has_value());

        PolicySample ps{};
        ps.min_limit = 4u;
        ps.max_limit = 128u;
        ps.sample_count = 16u;
        ps.utilization = 0.9;
        uint64_t lim = 64u;
        ps.current_limit = lim;
        ps.observed_latency_us = 100.0;
        lim = pol.compute(ps);
        CHECK(lim == 64u);

        // Sustained 10x spike -> must monotonically step down (no upward bounce during shock!).
        ps.observed_latency_us = 1000.0;
        for (int i = 0; i < 12; ++i) {
            ps.current_limit = lim;
            const uint64_t nxt = pol.compute(ps);
            CHECK(nxt <= lim);
            CHECK(nxt >= ps.min_limit);
            lim = nxt;
        }
        CHECK(lim < 40u);

        // Sustained recovery back to 100 us -> must climb smoothly back up without exceeding max.
        const uint64_t trough = lim;
        ps.observed_latency_us = 100.0;
        for (int i = 0; i < 30; ++i) {
            ps.current_limit = lim;
            const uint64_t nxt = pol.compute(ps);
            CHECK(nxt >= ps.min_limit && nxt <= ps.max_limit);
            lim = nxt;
        }
        CHECK(lim > trough);
    }

    CHECK(alloc.count() == 0u);
}

// ---------------------------------------------------------------------------
// 3. CircuitBreaker: cooldown, consecutive healthy recovery, wraparound & FSM
// ---------------------------------------------------------------------------
void prop_circuit_breaker_wraparound_and_recovery() noexcept {
    AllocScope alloc;

    // 3a) Cooldown enforcement & consecutive healthy recovery window (anti-flapping).
    {
        CircuitBreakerConfig cfg{};
        cfg.bucket_duration_ns = 100u;
        cfg.bucket_count = 4u;
        cfg.min_requests = 4u;
        cfg.failure_rate_permille = 500u;
        cfg.open_duration_ns = 1000u;
        cfg.max_half_open_probes = 3u;
        cfg.half_open_success_threshold = 5u;

        CircuitBreaker cb;
        CHECK(cb.init(cfg).has_value());

        uint64_t t = 10'000u;
        cb.force_open(t);
        CHECK(cb.state() == BreakerState::open);

        // Every timestamp strictly below open_until (t + 1000) MUST reject (including backward t).
        CHECK(!cb.try_enter(0u).allowed());
        CHECK(!cb.try_enter(t - 1u).allowed());
        CHECK(!cb.try_enter(t).allowed());
        CHECK(!cb.try_enter(t + 500u).allowed());
        CHECK(!cb.try_enter(t + 999u).allowed());
        CHECK(cb.state() == BreakerState::open);

        // Transition to HalfOpen at exact open_until = t + 1000.
        t += 1000u;
        // 4 consecutive probe successes (< threshold 5) MUST remain HalfOpen!
        for (uint32_t i = 0u; i < 4u; ++i) {
            auto p = cb.try_enter(t);
            CHECK(p.allowed() && p.is_half_open_probe());
            p.record_success(t);
            CHECK(cb.state() == BreakerState::half_open);
            CHECK(cb.stats().half_open_inflight == 0u);
        }
        // Neutral abort must NOT close or reopen.
        {
            auto p = cb.try_enter(t);
            CHECK(p.allowed() && p.is_half_open_probe());
            p.release_neutral();
            CHECK(cb.state() == BreakerState::half_open);
        }
        // A single probe failure at 4/5 immediately reopens with a fresh 1000ns cooldown!
        {
            auto p = cb.try_enter(t);
            CHECK(p.allowed() && p.is_half_open_probe());
            p.record_failure(t);
            CHECK(cb.state() == BreakerState::open);
        }
        // Must enforce full fresh cooldown [t, t + 1000).
        CHECK(!cb.try_enter(t + 999u).allowed());
        t += 1000u;

        // Fresh recovery requires ALL 5 consecutive successes again (no carryover from prior gen!).
        for (uint32_t i = 0u; i < 4u; ++i) {
            auto p = cb.try_enter(t);
            CHECK(p.allowed() && p.is_half_open_probe());
            p.record_success(t);
            CHECK(cb.state() == BreakerState::half_open);
        }
        {
            auto p = cb.try_enter(t);
            CHECK(p.allowed() && p.is_half_open_probe());
            p.record_success(t);
            CHECK(cb.state() == BreakerState::closed);
            CHECK(cb.stats().half_open_inflight == 0u);
        }
    }

    // 3b) Regression: 512 / 600 / 1024 / 1500 consecutive Open transitions (10-bit gen_tag wraparound).
    for (uint32_t num_opens : {512u, 600u, 1024u, 1500u}) {
        CircuitBreakerConfig cfg{};
        cfg.bucket_duration_ns = 100u;
        cfg.bucket_count = 4u;
        cfg.min_requests = 4u;
        cfg.failure_rate_permille = 500u;
        cfg.open_duration_ns = 100u;
        cfg.max_half_open_probes = 2u;
        cfg.half_open_success_threshold = 1u;

        CircuitBreaker cb;
        CHECK(cb.init(cfg).has_value());

        // Populate Closed(0) buckets with successes (not enough failures to trip).
        uint64_t t = 1000u;
        for (int i = 0; i < 10; ++i) {
            auto p = cb.try_enter(t);
            CHECK(p.allowed());
            p.record_success(t);
        }

        // Simulate a long outage with `num_opens` consecutive opens (mix of force_open and failed probes).
        for (uint32_t k = 0u; k < num_opens; ++k) {
            if ((k & 1u) == 0u || cb.state() == BreakerState::closed) {
                cb.force_open(t);
                t += 100u;
            } else {
                auto pr = cb.try_enter(t);
                CHECK(pr.allowed() && pr.is_half_open_probe());
                pr.record_failure(t);
                t += 100u;
            }
        }
        CHECK(cb.state() == BreakerState::open);
        CHECK(cb.stats().open_gen == num_opens);

        // Recover to Closed(num_opens).
        auto rec = cb.try_enter(t);
        CHECK(rec.allowed() && rec.is_half_open_probe());
        rec.record_success(t);
        CHECK(cb.state() == BreakerState::closed);

        // Now verify exact bucket recording & tripping after recovery:
        // 3 failures < min_requests(4) must stay Closed (no stale pre-outage successes/failures!).
        for (int i = 0; i < 3; ++i) {
            auto p = cb.try_enter(t);
            CHECK(p.allowed());
            p.record_failure(t);
            CHECK(cb.state() == BreakerState::closed);
        }
        // 4th failure reaches min_requests(4) at 100% -> MUST trip Open immediately!
        {
            auto p = cb.try_enter(t);
            CHECK(p.allowed());
            p.record_failure(t);
        }
        CHECK(cb.state() == BreakerState::open);
        CHECK(cb.stats().open_gen == num_opens + 1u);
    }

    // 3b-ii) Regression: 1023 force_open() + reset() wraps open_gen to 1024 (g_tag == 0)
    //        and must still wipe stale Closed(0) bucket counts cleanly.
    {
        CircuitBreakerConfig cfg{};
        cfg.bucket_duration_ns = 100u;
        cfg.bucket_count = 4u;
        cfg.min_requests = 4u;
        cfg.failure_rate_permille = 500u;
        cfg.open_duration_ns = 100u;
        cfg.max_half_open_probes = 2u;
        cfg.half_open_success_threshold = 1u;

        CircuitBreaker cb;
        CHECK(cb.init(cfg).has_value());

        for (int i = 0; i < 10; ++i) {
            auto p = cb.try_enter(1000u);
            CHECK(p.allowed());
            p.record_success(1000u);
        }
        for (uint32_t k = 0u; k < 1023u; ++k) {
            cb.force_open(1000u + k);
        }
        cb.reset();
        CHECK(cb.state() == BreakerState::closed);
        CHECK(cb.stats().open_gen == 1024u);

        for (int i = 0; i < 3; ++i) {
            auto p = cb.try_enter(1000u);
            CHECK(p.allowed());
            p.record_failure(1000u);
            CHECK(cb.state() == BreakerState::closed);
        }
        {
            auto p = cb.try_enter(1000u);
            CHECK(p.allowed());
            p.record_failure(1000u);
        }
        CHECK(cb.state() == BreakerState::open);
        CHECK(cb.stats().open_gen == 1025u);
    }

    // 3c) Regression: idle time-slice jumps across 14-bit time_tag half-space & exact wraparound.
    for (uint64_t jump_buckets : {8192ULL, 9000ULL, 16383ULL, 16384ULL, 32768ULL, 1'000'000ULL}) {
        CircuitBreakerConfig cfg{};
        cfg.bucket_duration_ns = 100u;
        cfg.bucket_count = 8u;
        cfg.min_requests = 4u;
        cfg.failure_rate_permille = 500u;
        cfg.open_duration_ns = 500u;
        cfg.max_half_open_probes = 2u;
        cfg.half_open_success_threshold = 1u;

        CircuitBreaker cb;
        CHECK(cb.init(cfg).has_value());

        // Populate bucket 0 with 10 successes at abs_bucket = 0.
        for (int i = 0; i < 10; ++i) {
            auto p = cb.try_enter(0u);
            CHECK(p.allowed());
            p.record_success(0u);
        }
        CHECK(cb.state() == BreakerState::closed);

        // Jump forward by `jump_buckets` slices!
        const uint64_t t_after = jump_buckets * cfg.bucket_duration_ns;
        // 3 failures < min_requests(4) stays Closed.
        for (int i = 0; i < 3; ++i) {
            auto p = cb.try_enter(t_after);
            CHECK(p.allowed());
            p.record_failure(t_after);
            CHECK(cb.state() == BreakerState::closed);
        }
        // 4th failure MUST trip (neither wedged by half-space wrap nor diluted by old 10 successes!).
        {
            auto p = cb.try_enter(t_after);
            CHECK(p.allowed());
            p.record_failure(t_after);
        }
        CHECK(cb.state() == BreakerState::open);
    }

    // 3d) UINT64_MAX timestamp saturation (open_until_ns must saturate, never wrap to small ts).
    {
        CircuitBreakerConfig cfg{};
        cfg.bucket_duration_ns = 100u;
        cfg.bucket_count = 4u;
        cfg.min_requests = 1u;
        cfg.failure_rate_permille = 500u;
        cfg.open_duration_ns = 5000u;
        cfg.max_half_open_probes = 1u;
        cfg.half_open_success_threshold = 1u;

        CircuitBreaker cb;
        CHECK(cb.init(cfg).has_value());
        const uint64_t umax = (std::numeric_limits<uint64_t>::max)();
        cb.force_open(umax - 10u);
        CHECK(cb.state() == BreakerState::open);
        CHECK(!cb.try_enter(0u).allowed());
        CHECK(!cb.try_enter(1000u).allowed());
        CHECK(!cb.try_enter(umax - 1u).allowed());
        auto p = cb.try_enter(umax);
        CHECK(p.allowed() && p.is_half_open_probe());
        p.record_success(umax);
        CHECK(cb.state() == BreakerState::closed);
    }

    // 3e) Seeded 15,000-step randomized FSM shadow-model test.
    {
        SeededRng rng(0xCB00F511ULL);
        CircuitBreakerConfig cfg{};
        cfg.bucket_duration_ns = 100u;
        cfg.bucket_count = 4u;
        cfg.min_requests = 4u;
        cfg.failure_rate_permille = 500u;
        cfg.open_duration_ns = 500u;
        cfg.max_half_open_probes = 3u;
        cfg.half_open_success_threshold = 2u;

        CircuitBreaker cb;
        CHECK(cb.init(cfg).has_value());

        static constexpr std::size_t kPoolSize = 8u;
        std::array<BreakerPermit, kPoolSize> pool{};
        uint64_t now_ns = 1000u;
        uint64_t prev_gen = 0u;

        for (int step = 0; step < 15000; ++step) {
            const uint32_t act = rng.range_u32(0u, 99u);
            if (act < 10u) {
                // Advance time (sometimes small, sometimes large idle jump)
                const uint64_t dt = rng.chance_pct(10u)
                                        ? rng.range_u64(500'000u, 5'000'000u)
                                        : rng.range_u64(0u, 800u);
                now_ns = cdetail::sat_add_u64(now_ns, dt);
            } else if (act < 45u) {
                // Acquire permit into a random slot (auto-releases any prior armed permit in slot!)
                const std::size_t slot = rng.range_u32(0u, static_cast<uint32_t>(kPoolSize - 1u));
                const uint64_t query_ts = rng.chance_pct(5u) ? cdetail::sat_sub_u64(now_ns, 50u) : now_ns;
                pool[slot] = cb.try_enter(query_ts);
            } else if (act < 70u) {
                // Record success on a random slot
                const std::size_t slot = rng.range_u32(0u, static_cast<uint32_t>(kPoolSize - 1u));
                pool[slot].record_success(now_ns);
            } else if (act < 90u) {
                // Record failure on a random slot
                const std::size_t slot = rng.range_u32(0u, static_cast<uint32_t>(kPoolSize - 1u));
                pool[slot].record_failure(now_ns);
            } else if (act < 97u) {
                // Release neutral
                const std::size_t slot = rng.range_u32(0u, static_cast<uint32_t>(kPoolSize - 1u));
                pool[slot].release_neutral();
            } else {
                // Force open
                cb.force_open(now_ns);
            }

            const CircuitBreakerStats st = cb.stats();
            // Universal invariants at EVERY step:
            CHECK(st.open_gen >= prev_gen);
            prev_gen = st.open_gen;
            CHECK(st.half_open_inflight <= cfg.max_half_open_probes);
            if (st.state != BreakerState::half_open) {
                CHECK(st.half_open_inflight == 0u);
            } else {
                uint32_t live_current_ho = 0u;
                for (const auto& p : pool) {
                    if (p.allowed() && p.is_half_open_probe() && p.generation() == st.open_gen) {
                        ++live_current_ho;
                    }
                }
                CHECK(st.half_open_inflight == live_current_ho);
            }
        }
        // Release all permits -> inflight MUST return to 0.
        for (auto& p : pool) {
            p.release_neutral();
        }
        CHECK(cb.stats().half_open_inflight == 0u);
    }

    CHECK(alloc.count() == 0u);
}

// ---------------------------------------------------------------------------
// 4. GcraRateLimiter: rate conservation, exact retry_after_ns, large jumps
// ---------------------------------------------------------------------------
void prop_gcra_rate_limiter() noexcept {
    AllocScope alloc;
    SeededRng rng(0x6C4A0004ULL);
    const uint64_t umax = (std::numeric_limits<uint64_t>::max)();

    // 4a) 200 random rate configs x 60 monotonic steps = 12,000 trials.
    for (int trial = 0; trial < 200; ++trial) {
        GcraConfig cfg{};
        const uint32_t shape = rng.range_u32(0u, 3u);
        if (shape == 0u) {
            // Standard dividing rates
            cfg.rate_units = rng.range_u64(1u, 1000u);
            cfg.period_ns = cfg.rate_units * rng.range_u64(1u, 10000u);
            cfg.burst_units = rng.range_u64(1u, 64u);
        } else if (shape == 1u) {
            // Sub-ns / non-dividing fractional rates
            cfg.rate_units = rng.range_u64(3u, 500u);
            cfg.period_ns = rng.range_u64(1u, 1000u);
            cfg.burst_units = rng.range_u64(1u, 32u);
        } else if (shape == 2u) {
            // Large 128-bit intermediate product rates (MiB/s - GiB/s)
            cfg.rate_units = rng.range_u64(1'000'000u, 1'000'000'000u);
            cfg.period_ns = 1'000'000'000u;
            cfg.burst_units = rng.range_u64(1000u, 10'000'000u);
        } else {
            // Tiny burst = 1 edge case
            cfg.rate_units = rng.range_u64(1u, 50u);
            cfg.period_ns = rng.range_u64(1u, 5000u);
            cfg.burst_units = 1u;
        }
        CHECK(GcraRateLimiter::validate(cfg));
        auto lim_res = GcraRateLimiter::create(cfg);
        CHECK(lim_res.has_value());
        GcraRateLimiter lim = std::move(*lim_res);

        const uint64_t t0 = rng.range_u64(0u, 1'000'000u);
        uint64_t now = t0;
        uint64_t admitted_units = 0u;
        uint64_t last_reject_cost = 0u;
        uint64_t last_retry_after = 0u;
        uint64_t last_reject_now = 0u;
        bool check_exact_retry = false;

        for (int step = 0; step < 60; ++step) {
            if (check_exact_retry && last_retry_after > 0u &&
                last_retry_after < (umax - last_reject_now) &&
                (last_reject_now + last_retry_after) <= (umax - lim.burst_tolerance_ns() - 100u)) {
                // Verify exact retry_after_ns boundary: -1ns still rejects, exact instant admits!
                const uint64_t exact_t = last_reject_now + last_retry_after;
                if (last_retry_after > 1u) {
                    const GcraDecision early = lim.try_acquire(exact_t - 1u, last_reject_cost);
                    CHECK(!early.allowed);
                    CHECK(!early.exceeds_burst);
                    CHECK(early.retry_after_ns == 1u);
                }
                const GcraDecision on_time = lim.try_acquire(exact_t, last_reject_cost);
                CHECK(on_time.allowed);
                CHECK(on_time.retry_after_ns == 0u);
                CHECK(on_time.remaining_burst_units <= cfg.burst_units);
                admitted_units = cdetail::sat_add_u64(admitted_units, last_reject_cost);
                now = exact_t;
                check_exact_retry = false;
                continue;
            }

            const uint64_t dt = rng.chance_pct(20u)
                                    ? rng.range_u64(0u, cfg.period_ns * 2u)
                                    : rng.range_u64(0u, lim.emission_interval_ns() * 2u);
            now = cdetail::sat_add_u64(now, dt);
            if (now > (umax - lim.burst_tolerance_ns() - 1000u)) {
                break;
            }

            const uint64_t cost = rng.chance_pct(10u)
                                      ? (cfg.burst_units + rng.range_u64(1u, 10u))
                                      : rng.range_u64(0u, cfg.burst_units);
            const uint64_t tat_before = lim.tat_ns();
            const GcraDecision d = lim.try_acquire(now, cost);

            CHECK(d.remaining_burst_units <= cfg.burst_units);
            if (cost == 0u) {
                CHECK(d.allowed);
                CHECK(d.retry_after_ns == 0u);
                CHECK(!d.exceeds_burst);
                CHECK(lim.tat_ns() == tat_before);
            } else if (cost > cfg.burst_units) {
                CHECK(!d.allowed);
                CHECK(d.exceeds_burst);
                CHECK(d.retry_after_ns == umax);
                CHECK(lim.tat_ns() == tat_before);
            } else if (d.allowed) {
                CHECK(d.retry_after_ns == 0u);
                CHECK(!d.exceeds_burst);
                admitted_units = cdetail::sat_add_u64(admitted_units, cost);
            } else {
                CHECK(!d.exceeds_burst);
                CHECK(d.retry_after_ns > 0u);
                CHECK(lim.tat_ns() == tat_before);
                last_reject_cost = cost;
                last_retry_after = d.retry_after_ns;
                last_reject_now = now;
                check_exact_retry = rng.chance_pct(50u);
            }

            // Conservation / rate bound over [t0, now]:
            // admitted_units <= burst_units + ceil((now - t0) * rate_units / period_ns)
            const uint64_t elapsed = now - t0;
            const auto max_replenished = cdetail::mul_div_ceil_u128(elapsed, cfg.rate_units, cfg.period_ns);
            if (max_replenished.ok) {
                const uint64_t upper_bound = cdetail::sat_add_u64(cfg.burst_units, max_replenished.value);
                CHECK(admitted_units <= upper_bound);
            }

            const GcraStats st = lim.stats(now);
            CHECK(st.remaining_burst_units <= cfg.burst_units);
            if (st.tat_ns > now) {
                CHECK(st.debt_ns == st.tat_ns - now);
            } else {
                CHECK(st.debt_ns == 0u);
            }
        }
    }

    // 4b) Extreme timestamp jumps & saturation near UINT64_MAX.
    {
        auto lim_res = GcraRateLimiter::create(GcraConfig{10u, 1'000'000'000u, 5u});
        CHECK(lim_res.has_value());
        GcraRateLimiter lim = std::move(*lim_res);

        CHECK(lim.try_acquire(0u, 5u).allowed);
        CHECK(!lim.try_acquire(0u, 1u).allowed);

        // Huge jump forward to 10^18 ns -> restores full burst cleanly.
        const uint64_t big_t = 1'000'000'000'000'000'000ULL;
        const GcraDecision d1 = lim.try_acquire(big_t, 5u);
        CHECK(d1.allowed && d1.remaining_burst_units == 0u);

        // Backward jump to 0 -> rejected without underflow.
        const GcraDecision d_back = lim.try_acquire(0u, 1u);
        CHECK(!d_back.allowed && d_back.retry_after_ns > 0u);

        // Near UINT64_MAX where base + cost_ns would overflow -> rejected with retry_after_ns == UINT64_MAX.
        const GcraDecision d_sat = lim.try_acquire(umax - 10u, 1u);
        CHECK(!d_sat.allowed && d_sat.retry_after_ns == umax);
        CHECK(!d_sat.exceeds_burst);
    }

    CHECK(alloc.count() == 0u);
}

// ---------------------------------------------------------------------------
// 5. RetryBudget: ratio cap, floor bound, saturating deposits, conservation
// ---------------------------------------------------------------------------
void prop_retry_budget() noexcept {
    AllocScope alloc;
    SeededRng rng(0x5E74B005ULL);
    const uint64_t umax = (std::numeric_limits<uint64_t>::max)();

    // 5a) 150 random configs x 100 steps = 15,000 trials (both strict ratio and floor-enabled).
    for (int trial = 0; trial < 150; ++trial) {
        const bool with_floor = (trial % 2) == 1;
        RetryBudgetConfig cfg{};
        cfg.deposit_per_request = rng.range_u64(1u, 10u);
        cfg.cost_per_retry = rng.range_u64(1u, 20u);
        cfg.max_tokens = cfg.cost_per_retry * rng.range_u64(1u, 50u);
        cfg.initial_tokens = rng.range_u64(0u, cfg.max_tokens * 2u); // test clamping to max_tokens
        if (with_floor) {
            cfg.min_retries_per_period = rng.range_u64(1u, 20u);
            cfg.min_retries_period_ns = rng.range_u64(1000u, 1'000'000u);
            cfg.min_retries_burst = rng.range_u64(1u, 5u);
        } else {
            cfg.min_retries_per_period = 0u;
        }

        auto rb_res = RetryBudget::create(cfg);
        CHECK(rb_res.has_value());
        RetryBudget rb = std::move(*rb_res);
        const uint64_t eff_init = (cfg.initial_tokens > cfg.max_tokens) ? cfg.max_tokens : cfg.initial_tokens;
        CHECK(rb.tokens() == eff_init);

        const uint64_t t0 = 10'000u;
        uint64_t now = t0;
        uint64_t retry_attempts = 0u;
        uint64_t deposit_calls = 0u;

        for (int step = 0; step < 100; ++step) {
            if (rng.chance_pct(45u)) {
                rb.deposit_request();
                ++deposit_calls;
            } else {
                now = cdetail::sat_add_u64(now, rng.range_u64(0u, 200'000u));
                (void)rb.try_consume_retry(now);
                ++retry_attempts;
            }
            CHECK(rb.tokens() <= cfg.max_tokens);
        }

        const RetryBudgetStats st = rb.stats();
        CHECK(st.tokens <= cfg.max_tokens);
        CHECK(st.deposits == deposit_calls);
        CHECK(st.retries_allowed_budget + st.retries_allowed_floor + st.retries_rejected == retry_attempts);

        // Ratio invariant on budget-admitted retries:
        // retries_allowed_budget * cost_per_retry <= eff_init + deposits * deposit_per_request
        const uint64_t total_earned =
            cdetail::sat_add_u64(eff_init, cdetail::mul_ratio_floor_sat(st.deposits, cfg.deposit_per_request, 1u));
        const uint64_t total_spent =
            cdetail::mul_ratio_floor_sat(st.retries_allowed_budget, cfg.cost_per_retry, 1u);
        CHECK(total_spent <= total_earned);

        if (!with_floor) {
            CHECK(st.retries_allowed_floor == 0u);
        } else {
            const uint64_t elapsed = now - t0;
            const auto floor_refill =
                cdetail::mul_div_ceil_u128(elapsed, cfg.min_retries_per_period, cfg.min_retries_period_ns);
            if (floor_refill.ok) {
                CHECK(st.retries_allowed_floor <= cdetail::sat_add_u64(cfg.min_retries_burst, floor_refill.value));
            }
        }
    }

    // 5b) Saturating deposits near UINT64_MAX must never wrap token count.
    {
        RetryBudgetConfig cfg{};
        cfg.deposit_per_request = umax / 2u + 7u;
        cfg.cost_per_retry = 10u;
        cfg.max_tokens = umax - 5u;
        cfg.initial_tokens = umax;
        cfg.min_retries_per_period = 0u;
        auto rb_res = RetryBudget::create(cfg);
        CHECK(rb_res.has_value());
        RetryBudget rb = std::move(*rb_res);
        CHECK(rb.tokens() == cfg.max_tokens);
        rb.deposit_request();
        CHECK(rb.tokens() == cfg.max_tokens);
        CHECK(rb.try_consume_retry(100u));
        CHECK(rb.tokens() == cfg.max_tokens - 10u);
        rb.deposit_request();
        CHECK(rb.tokens() == cfg.max_tokens);
    }

    CHECK(alloc.count() == 0u);
}

// ---------------------------------------------------------------------------
// 6. Live AdaptiveLaneController & AdaptiveGateController cooldown & bounds
// ---------------------------------------------------------------------------
void prop_adaptive_controllers_cooldown_and_bounds() noexcept {
    EngineConfig ecfg{};
    ecfg.compute_threads = 2u;
    ecfg.enable_latency_hist = true;
    auto eng_res = Engine::create(ecfg);
    CHECK(eng_res.has_value());
    Engine eng = std::move(*eng_res);

    LaneConfig lcfg{};
    lcfg.capacity_k = 16u;
    lcfg.fast_reserve_k = 4u;
    lcfg.enable_latency_hist = true;
    auto lane_res = TokenResourceLane::create_ex(eng, lcfg);
    CHECK(lane_res.has_value());
    TokenResourceLane lane = std::move(*lane_res);

    GateConfig gcfg{};
    gcfg.total_bytes = 64 * 1024;
    gcfg.fast_reserve_bytes = 16 * 1024;
    gcfg.clamp_oversized = false;
    gcfg.enable_latency_hist = true;
    auto gate_res = ByteGate::create_ex(eng, gcfg);
    CHECK(gate_res.has_value());
    ByteGate gate = std::move(*gate_res);

    AdaptiveLaneConfig acfg{};
    acfg.min_limit = 2u;
    acfg.max_limit = 16u;
    acfg.fast_reserve_num = 1u;
    acfg.fast_reserve_den = 3u;
    acfg.min_interval_ns = 10'000u;
    acfg.signal = LatencySignal::p95_us;
    AdaptiveLaneController<GradientPolicy> lctrl;
    CHECK(lctrl.init(lane.ref(), acfg, GradientPolicy{}).has_value());

    AdaptiveGateConfig agcfg{};
    agcfg.min_budget_bytes = 16 * 1024;
    agcfg.max_budget_bytes = 128 * 1024;
    agcfg.fast_reserve_num = 1;
    agcfg.fast_reserve_den = 4;
    agcfg.min_interval_ns = 10'000u;
    agcfg.signal = LatencySignal::p99_us;
    agcfg.include_wait_latency = true;
    AdaptiveGateController<AimdPolicy> gctrl;
    CHECK(gctrl.init(gate.ref(), agcfg, AimdPolicy{}).has_value());

    {
        AllocScope alloc;
        // First step at t = 100'000 succeeds (not throttled).
        auto ls0 = lctrl.step(100'000u);
        auto gs0 = gctrl.step(100'000u);
        CHECK(ls0.has_value() && !ls0->throttled);
        CHECK(gs0.has_value() && !gs0->throttled);

        // Backward clock jitter (t < 100'000) MUST be throttled (never bypass min_interval_ns!).
        for (uint64_t bad_t : {0ULL, 50'000ULL, 99'999ULL, 100'000ULL, 109'999ULL}) {
            auto lt = lctrl.step(bad_t);
            auto gt = gctrl.step(bad_t);
            CHECK(lt.has_value() && lt->throttled && !lt->applied);
            CHECK(gt.has_value() && gt->throttled && !gt->applied);
            CHECK(lt->new_limit == ls0->new_limit);
            CHECK(gt->new_budget_bytes == gs0->new_budget_bytes);
        }

        // Exact cooldown boundary (100'000 + 10'000) unthrottles and preserves all bounds.
        auto ls1 = lctrl.step(110'000u);
        auto gs1 = gctrl.step(110'000u);
        CHECK(ls1.has_value() && !ls1->throttled);
        CHECK(gs1.has_value() && !gs1->throttled);
        CHECK(ls1->new_limit >= acfg.min_limit && ls1->new_limit <= acfg.max_limit);
        CHECK(ls1->new_fast_reserve <= ls1->new_limit);
        CHECK(gs1->new_budget_bytes >= agcfg.min_budget_bytes &&
              gs1->new_budget_bytes <= agcfg.max_budget_bytes);
        CHECK(gs1->new_fast_reserve_bytes >= 0 &&
              gs1->new_fast_reserve_bytes <= gs1->new_budget_bytes);

        CHECK(lctrl.stats().total_steps == 2u);
        CHECK(lctrl.stats().total_throttled == 5u);
        CHECK(gctrl.stats().total_steps == 2u);
        CHECK(gctrl.stats().total_throttled == 5u);
        CHECK(alloc.count() == 0u);
    }
}

} // namespace

int main() {
    prop_histogram_delta();
    prop_aimd_and_gradient_policies();
    prop_circuit_breaker_wraparound_and_recovery();
    prop_gcra_rate_limiter();
    prop_retry_budget();
    prop_adaptive_controllers_cooldown_and_bounds();
    std::printf("PASS: test_control_properties\n");
    return 0;
}
