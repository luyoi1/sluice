#ifndef SLUICE_CONTROL_HEDGE_HPP
#define SLUICE_CONTROL_HEDGE_HPP

#include <sluice/control/detail.hpp>
#include <sluice/control/retry_budget.hpp>
#include <sluice/cxx/expected.hpp>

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

} // namespace control
} // namespace sluice

#endif // SLUICE_CONTROL_HEDGE_HPP
