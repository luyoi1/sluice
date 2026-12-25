#ifndef SLUICE_CONTROL_HEDGE_HPP
#define SLUICE_CONTROL_HEDGE_HPP

#include <sluice/control/detail.hpp>
#include <sluice/control/histogram_delta.hpp>
#include <sluice/control/retry_budget.hpp>
#include <sluice/cxx/expected.hpp>

#include <atomic>
#include <cmath>
#include <cstdint>
#include <limits>
#include <utility>

namespace sluice {
namespace control {

enum class JitterMode : uint8_t {
    full = 0u,
    equal = 1u,
    decorrelated = 2u
};

struct BackoffConfig {
    uint64_t base_ns = 1'000'000ULL;        ///< Base backoff delay (default 1 ms, > 0).
    uint64_t cap_ns = 1'000'000'000ULL;     ///< Maximum backoff delay (default 1 s, >= base_ns).
    JitterMode mode = JitterMode::decorrelated;
    uint64_t seed = 0x9E3779B97F4A7C15ULL;  ///< Per-instance SplitMix64 seed.
};

/**
 * Zero-allocation exponential backoff calculator with Full, Equal, and Decorrelated Jitter.
 *
 * Uses a private per-instance SplitMix64 PRNG (no global state, no std::random_device,
 * no <random> header dependency).
 */
class BackoffPolicy {
public:
    constexpr BackoffPolicy() noexcept = default;

    [[nodiscard]] static constexpr bool validate(const BackoffConfig& cfg) noexcept {
        return cfg.base_ns > 0u && cfg.cap_ns >= cfg.base_ns;
    }

    [[nodiscard]] static sluice::cxx::Expected<BackoffPolicy, sluice::cxx::Error>
    create(const BackoffConfig& cfg = {}) noexcept {
        BackoffPolicy policy;
        const auto st = policy.init(cfg);
        if (!st) {
            return st.error();
        }
        return policy;
    }

    [[nodiscard]] sluice::cxx::Status init(const BackoffConfig& cfg = {}) noexcept {
        if (!validate(cfg)) {
            return sluice::cxx::Error::invalid_arg;
        }
        cfg_ = cfg;
        rng_state_ = cfg.seed;
        valid_ = true;
        return sluice::cxx::Status::ok();
    }

    void reset() noexcept {
        rng_state_ = cfg_.seed;
    }

    void reset(uint64_t seed) noexcept {
        cfg_.seed = seed;
        rng_state_ = seed;
    }

    [[nodiscard]] bool valid() const noexcept { return valid_; }
    [[nodiscard]] explicit operator bool() const noexcept { return valid_; }
    [[nodiscard]] const BackoffConfig& config() const noexcept { return cfg_; }

    /**
     * Computes the next jittered backoff delay in nanoseconds for 0-based `attempt`.
     * For `JitterMode::decorrelated`, pass the previous delay in `prev_delay_ns` (0 on first call).
     */
    [[nodiscard]] uint64_t next_delay_ns(uint32_t attempt, uint64_t prev_delay_ns = 0u) noexcept {
        if (!valid_) {
            return 0u;
        }
        switch (cfg_.mode) {
            case JitterMode::full: {
                const uint64_t cap = exp_cap_ns(attempt);
                return uniform_inclusive(0u, cap);
            }
            case JitterMode::equal: {
                const uint64_t cap = exp_cap_ns(attempt);
                const uint64_t half = cap >> 1u;
                return half + uniform_inclusive(0u, cap - half);
            }
            case JitterMode::decorrelated: {
                const uint64_t prev = detail::clamp_u64(prev_delay_ns, cfg_.base_ns, cfg_.cap_ns);
                const uint64_t hi_raw = (prev > (cfg_.cap_ns / 3u)) ? cfg_.cap_ns : (prev * 3u);
                const uint64_t hi = (hi_raw < cfg_.base_ns) ? cfg_.base_ns : hi_raw;
                return uniform_inclusive(cfg_.base_ns, hi);
            }
        }
        return cfg_.base_ns;
    }

private:
    [[nodiscard]] uint64_t exp_cap_ns(uint32_t attempt) const noexcept {
        if (attempt >= 63u) {
            return cfg_.cap_ns;
        }
        if (cfg_.base_ns > (cfg_.cap_ns >> attempt)) {
            return cfg_.cap_ns;
        }
        return cfg_.base_ns << attempt;
    }

    [[nodiscard]] uint64_t next_u64() noexcept {
        uint64_t z = (rng_state_ += 0x9E3779B97F4A7C15ULL);
        z = (z ^ (z >> 30u)) * 0xBF58476D1CE4E5B9ULL;
        z = (z ^ (z >> 27u)) * 0x94D049BB133111EBULL;
        return z ^ (z >> 31u);
    }

    [[nodiscard]] uint64_t uniform_inclusive(uint64_t lo, uint64_t hi) noexcept {
        if (lo >= hi) {
            return lo;
        }
        const uint64_t span = hi - lo;
        if (span == (std::numeric_limits<uint64_t>::max)()) {
            return next_u64();
        }
        return lo + (next_u64() % (span + 1u));
    }

    BackoffConfig cfg_{};
    uint64_t rng_state_ = 0x9E3779B97F4A7C15ULL;
    bool valid_ = false;
};

struct HedgeConfig {
    uint64_t hedge_delay_ns = 10'000'000ULL;      ///< Delay before firing a hedged request (default 10 ms).
    uint32_t max_hedges_per_req = 1u;             ///< Max extra hedge copies per primary request (>= 1).
    double max_hedge_ratio = 0.05;                ///< Max hedge/primary traffic ratio in (0.0, 1.0] (default 5%).
    uint64_t min_hedges_per_window = 1u;          ///< Low-QPS GCRA floor hedges per window (0 = disabled).
    uint64_t window_ns = 10'000'000'000ULL;       ///< Floor window duration (default 10 s, > 0).
};

struct HedgeStats {
    uint64_t primary_recorded = 0u;
    uint64_t hedges_allowed_budget = 0u;
    uint64_t hedges_allowed_floor = 0u;
    uint64_t hedges_rejected = 0u;
    uint64_t current_tokens = 0u;
    uint64_t hedge_delay_ns = 0u;
    uint32_t max_hedges_per_req = 0u;
};

/**
 * Lock-free, zero-allocation budgeted hedge controller.
 *
 * Embeds a `RetryBudget` token bank + GCRA low-QPS floor to cap extra hedged traffic
 * (default <= 5% of primary traffic) and prevent retry/hedge amplification storms.
 */
class HedgeController {
public:
    static constexpr uint64_t kTokenScale = 1'000'000ULL;
    static constexpr uint64_t kMaxBankedHedges = 100ULL;

    constexpr HedgeController() noexcept = default;
    HedgeController(const HedgeController&) = delete;
    HedgeController& operator=(const HedgeController&) = delete;

    HedgeController(HedgeController&& other) noexcept
        : budget_(std::move(other.budget_)),
          cfg_(other.cfg_),
          valid_(other.valid_) {
        other.valid_ = false;
    }

    HedgeController& operator=(HedgeController&& other) noexcept {
        if (this != &other) {
            budget_ = std::move(other.budget_);
            cfg_ = other.cfg_;
            valid_ = other.valid_;
            other.valid_ = false;
        }
        return *this;
    }

    ~HedgeController() noexcept = default;

    [[nodiscard]] static bool validate(const HedgeConfig& cfg) noexcept {
        return cfg.max_hedges_per_req > 0u &&
               cfg.window_ns > 0u &&
               std::isfinite(cfg.max_hedge_ratio) &&
               cfg.max_hedge_ratio > 0.0 &&
               cfg.max_hedge_ratio <= 1.0;
    }

    [[nodiscard]] static sluice::cxx::Expected<HedgeController, sluice::cxx::Error>
    create(const HedgeConfig& cfg = {}) noexcept {
        HedgeController ctrl;
        const auto st = ctrl.init(cfg);
        if (!st) {
            return st.error();
        }
        return ctrl;
    }

    [[nodiscard]] sluice::cxx::Status init(const HedgeConfig& cfg = {}) noexcept {
        if (!validate(cfg)) {
            return sluice::cxx::Error::invalid_arg;
        }
        const double scaled = cfg.max_hedge_ratio * static_cast<double>(kTokenScale);
        uint64_t deposit = static_cast<uint64_t>(scaled);
        if (deposit == 0u) {
            deposit = 1u;
        } else if (deposit > kTokenScale) {
            deposit = kTokenScale;
        }

        RetryBudgetConfig rb{};
        rb.deposit_per_request = deposit;
        rb.cost_per_retry = kTokenScale;
        rb.max_tokens = kMaxBankedHedges * kTokenScale;
        rb.initial_tokens = 0u;
        rb.min_retries_per_period = cfg.min_hedges_per_window;
        rb.min_retries_period_ns = cfg.window_ns;
        rb.min_retries_burst = (cfg.min_hedges_per_window > 0u) ? cfg.min_hedges_per_window : 1u;

        const auto st = budget_.init(rb);
        if (!st) {
            return st;
        }
        cfg_ = cfg;
        valid_ = true;
        return sluice::cxx::Status::ok();
    }

    void reset() noexcept {
        if (valid_) {
            budget_.reset();
        }
    }

    [[nodiscard]] bool valid() const noexcept { return valid_; }
    [[nodiscard]] explicit operator bool() const noexcept { return valid_; }
    [[nodiscard]] const HedgeConfig& config() const noexcept { return cfg_; }
    [[nodiscard]] uint64_t hedge_delay_ns() const noexcept { return cfg_.hedge_delay_ns; }
    [[nodiscard]] uint32_t max_hedges_per_req() const noexcept { return cfg_.max_hedges_per_req; }

    /// Records a primary (non-hedged) request, depositing hedge ratio tokens.
    void record_primary(uint64_t now_ns) noexcept {
        static_cast<void>(now_ns);
        if (!valid_) {
            return;
        }
        budget_.deposit_request();
    }

    /// Convenience overload reading slc_monotonic_now_ns().
    void record_primary_now() noexcept {
        record_primary(detail::monotonic_now_ns());
    }

    /// Attempts to acquire budget for one hedged request at monotonic timestamp `now_ns`.
    [[nodiscard]] bool try_acquire_hedge(uint64_t now_ns) noexcept {
        if (!valid_) {
            return false;
        }
        return budget_.try_consume_retry(now_ns);
    }

    /// Convenience overload reading slc_monotonic_now_ns().
    [[nodiscard]] bool try_acquire_hedge_now() noexcept {
        return try_acquire_hedge(detail::monotonic_now_ns());
    }

    [[nodiscard]] HedgeStats stats() const noexcept {
        HedgeStats out{};
        if (!valid_) {
            return out;
        }
        const RetryBudgetStats rs = budget_.stats();
        out.primary_recorded = rs.deposits;
        out.hedges_allowed_budget = rs.retries_allowed_budget;
        out.hedges_allowed_floor = rs.retries_allowed_floor;
        out.hedges_rejected = rs.retries_rejected;
        out.current_tokens = rs.tokens;
        out.hedge_delay_ns = cfg_.hedge_delay_ns;
        out.max_hedges_per_req = cfg_.max_hedges_per_req;
        return out;
    }

private:
    RetryBudget budget_{};
    HedgeConfig cfg_{};
    bool valid_ = false;
};

struct AdaptiveHedgeConfig {
    HedgeConfig base{};
    uint64_t    min_hedge_delay_ns = 1'000'000ULL;    ///< Lower clamp (default 1 ms, > 0).
    uint64_t    max_hedge_delay_ns = 500'000'000ULL;  ///< Upper clamp (default 500 ms, >= min).
    double      ewma_alpha = 0.25;                    ///< Smoothing alpha in (0.0, 1.0].
    uint64_t    min_samples = 8u;                     ///< Min histogram samples before updating.
};

/**
 * Dynamic P95-driven hedge controller wrapping `HedgeController`.
 *
 * Updates `hedge_delay_ns` from either `HistogramDelta` P95 or any duck-typed
 * `HdrHistogram` (zero header coupling to `Sluice::telemetry`).
 */
class AdaptiveHedgeController {
public:
    AdaptiveHedgeController() noexcept = default;
    AdaptiveHedgeController(const AdaptiveHedgeController&) = delete;
    AdaptiveHedgeController& operator=(const AdaptiveHedgeController&) = delete;

    AdaptiveHedgeController(AdaptiveHedgeController&& other) noexcept
        : ctrl_(std::move(other.ctrl_)),
          cfg_(other.cfg_),
          dynamic_delay_ns_(other.dynamic_delay_ns_.load(std::memory_order_relaxed)),
          valid_(other.valid_) {
        other.valid_ = false;
    }

    AdaptiveHedgeController& operator=(AdaptiveHedgeController&& other) noexcept {
        if (this != &other) {
            ctrl_ = std::move(other.ctrl_);
            cfg_ = other.cfg_;
            dynamic_delay_ns_.store(
                other.dynamic_delay_ns_.load(std::memory_order_relaxed),
                std::memory_order_relaxed);
            valid_ = other.valid_;
            other.valid_ = false;
        }
        return *this;
    }

    [[nodiscard]] static bool validate(const AdaptiveHedgeConfig& cfg) noexcept {
        return HedgeController::validate(cfg.base) &&
               cfg.min_hedge_delay_ns > 0u &&
               cfg.max_hedge_delay_ns >= cfg.min_hedge_delay_ns &&
               std::isfinite(cfg.ewma_alpha) &&
               cfg.ewma_alpha > 0.0 &&
               cfg.ewma_alpha <= 1.0;
    }

    [[nodiscard]] static sluice::cxx::Expected<AdaptiveHedgeController, sluice::cxx::Error>
    create(const AdaptiveHedgeConfig& cfg = {}) noexcept {
        AdaptiveHedgeController ctrl;
        const auto st = ctrl.init(cfg);
        if (!st) {
            return st.error();
        }
        return ctrl;
    }

    [[nodiscard]] sluice::cxx::Status init(const AdaptiveHedgeConfig& cfg = {}) noexcept {
        if (!validate(cfg)) {
            return sluice::cxx::Error::invalid_arg;
        }
        const auto st = ctrl_.init(cfg.base);
        if (!st) {
            return st;
        }
        cfg_ = cfg;
        const uint64_t init_ns = detail::clamp_u64(
            cfg.base.hedge_delay_ns, cfg.min_hedge_delay_ns, cfg.max_hedge_delay_ns);
        dynamic_delay_ns_.store(init_ns, std::memory_order_release);
        valid_ = true;
        return sluice::cxx::Status::ok();
    }

    void reset() noexcept {
        ctrl_.reset();
        const uint64_t init_ns = detail::clamp_u64(
            cfg_.base.hedge_delay_ns, cfg_.min_hedge_delay_ns, cfg_.max_hedge_delay_ns);
        dynamic_delay_ns_.store(init_ns, std::memory_order_release);
    }

    [[nodiscard]] bool valid() const noexcept { return valid_; }
    [[nodiscard]] explicit operator bool() const noexcept { return valid_; }
    [[nodiscard]] uint64_t hedge_delay_ns() const noexcept {
        return dynamic_delay_ns_.load(std::memory_order_acquire);
    }
    [[nodiscard]] uint32_t max_hedges_per_req() const noexcept {
        return ctrl_.max_hedges_per_req();
    }

    void record_primary(uint64_t now_ns) noexcept { ctrl_.record_primary(now_ns); }
    void record_primary_now() noexcept { ctrl_.record_primary_now(); }

    [[nodiscard]] bool try_acquire_hedge(uint64_t now_ns) noexcept {
        return ctrl_.try_acquire_hedge(now_ns);
    }
    [[nodiscard]] bool try_acquire_hedge_now() noexcept {
        return ctrl_.try_acquire_hedge_now();
    }

    uint64_t update_p95_ns(uint64_t p95_ns) noexcept {
        if (!valid_) {
            return 0u;
        }
        const uint64_t clamped = detail::clamp_u64(
            p95_ns, cfg_.min_hedge_delay_ns, cfg_.max_hedge_delay_ns);
        const uint64_t cur = dynamic_delay_ns_.load(std::memory_order_acquire);
        const double smoothed =
            (1.0 - cfg_.ewma_alpha) * static_cast<double>(cur) +
            cfg_.ewma_alpha * static_cast<double>(clamped);
        const uint64_t next = detail::clamp_u64(
            static_cast<uint64_t>(smoothed + 0.5),
            cfg_.min_hedge_delay_ns,
            cfg_.max_hedge_delay_ns);
        dynamic_delay_ns_.store(next, std::memory_order_release);
        return next;
    }

    uint64_t update_from_delta(const HistogramDelta& delta) noexcept {
        if (!valid_ || delta.count < cfg_.min_samples) {
            return hedge_delay_ns();
        }
        const double p95_us = delta.p95_us();
        if (!std::isfinite(p95_us) || p95_us <= 0.0) {
            return hedge_delay_ns();
        }
        const double p95_ns_d = p95_us * 1000.0;
        const uint64_t p95_ns =
            (p95_ns_d >= static_cast<double>(cfg_.max_hedge_delay_ns))
                ? cfg_.max_hedge_delay_ns
                : static_cast<uint64_t>(p95_ns_d + 0.5);
        return update_p95_ns(p95_ns);
    }

    template <typename HdrHistT>
    uint64_t update_from_hdr(const HdrHistT& hdr) noexcept {
        if (!valid_ || hdr.count() < cfg_.min_samples) {
            return hedge_delay_ns();
        }
        return update_p95_ns(hdr.percentile(0.95));
    }

    [[nodiscard]] HedgeStats stats() const noexcept {
        HedgeStats s = ctrl_.stats();
        s.hedge_delay_ns = hedge_delay_ns();
        return s;
    }

private:
    HedgeController       ctrl_{};
    AdaptiveHedgeConfig   cfg_{};
    std::atomic<uint64_t> dynamic_delay_ns_{10'000'000ULL};
    bool                  valid_ = false;
};

} // namespace control
} // namespace sluice

#endif // SLUICE_CONTROL_HEDGE_HPP
