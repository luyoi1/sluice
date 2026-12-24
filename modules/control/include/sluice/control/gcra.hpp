#ifndef SLUICE_CONTROL_GCRA_HPP
#define SLUICE_CONTROL_GCRA_HPP

#include <sluice/control/detail.hpp>
#include <sluice/cxx/expected.hpp>

#include <atomic>
#include <cstdint>
#include <limits>

namespace sluice {
namespace control {

struct GcraConfig {
    uint64_t rate_units = 0u;   ///< Permitted units per period_ns (must be > 0).
    uint64_t period_ns = 0u;    ///< Rate period in nanoseconds (must be > 0).
    uint64_t burst_units = 0u;  ///< Maximum burst capacity in units (must be > 0).
};

struct GcraDecision {
    bool allowed = false;
    uint64_t retry_after_ns = 0u;
    uint64_t remaining_burst_units = 0u;
    bool exceeds_burst = false;
};

struct GcraStats {
    uint64_t rate_units = 0u;
    uint64_t period_ns = 0u;
    uint64_t burst_units = 0u;
    uint64_t emission_interval_ns = 0u;
    uint64_t burst_tolerance_ns = 0u;
    uint64_t tat_ns = 0u;
    uint64_t debt_ns = 0u;
    uint64_t remaining_burst_units = 0u;
};

/**
 * Lock-free, zero-allocation Generic Cell Rate Algorithm (GCRA) rate limiter.
 *
 * Logical mutable state is a single 8-byte atomic Theoretical Arrival Time (TAT),
 * padded to a cache line to prevent false sharing between adjacent limiters.
 * Zero background refill threads; supports injectable monotonic nanosecond clocks.
 */
class GcraRateLimiter {
public:
    static_assert(std::atomic<uint64_t>::is_always_lock_free,
                  "GcraRateLimiter requires lock-free 64-bit atomics");
    static_assert(sizeof(std::atomic<uint64_t>) == 8u,
                  "GcraRateLimiter TAT must be 8 bytes");

    constexpr GcraRateLimiter() noexcept = default;
    GcraRateLimiter(const GcraRateLimiter&) = delete;
    GcraRateLimiter& operator=(const GcraRateLimiter&) = delete;

    GcraRateLimiter(GcraRateLimiter&& other) noexcept
        : tat_ns_(other.tat_ns_.load(std::memory_order_relaxed)),
          rate_units_(other.rate_units_),
          period_ns_(other.period_ns_),
          burst_units_(other.burst_units_),
          burst_tolerance_ns_(other.burst_tolerance_ns_),
          burst_tolerance_floor_ns_(other.burst_tolerance_floor_ns_),
          emission_interval_ns_(other.emission_interval_ns_),
          valid_(other.valid_) {
        other.valid_ = false;
    }

    GcraRateLimiter& operator=(GcraRateLimiter&& other) noexcept {
        if (this != &other) {
            tat_ns_.store(other.tat_ns_.load(std::memory_order_relaxed),
                          std::memory_order_relaxed);
            rate_units_ = other.rate_units_;
            period_ns_ = other.period_ns_;
            burst_units_ = other.burst_units_;
            burst_tolerance_ns_ = other.burst_tolerance_ns_;
            burst_tolerance_floor_ns_ = other.burst_tolerance_floor_ns_;
            emission_interval_ns_ = other.emission_interval_ns_;
            valid_ = other.valid_;
            other.valid_ = false;
        }
        return *this;
    }

    ~GcraRateLimiter() noexcept = default;

    [[nodiscard]] static bool validate(const GcraConfig& cfg) noexcept {
        if (cfg.rate_units == 0u || cfg.period_ns == 0u || cfg.burst_units == 0u) {
            return false;
        }
        const auto ei = detail::mul_div_ceil_u128(1u, cfg.period_ns, cfg.rate_units);
        const auto bt = detail::mul_div_ceil_u128(cfg.burst_units, cfg.period_ns, cfg.rate_units);
        return ei.ok && bt.ok && bt.value > 0u;
    }

    [[nodiscard]] static sluice::cxx::Expected<GcraRateLimiter, sluice::cxx::Error>
    create(const GcraConfig& cfg) noexcept {
        GcraRateLimiter lim;
        const auto st = lim.init(cfg);
        if (!st) {
            return st.error();
        }
        return lim;
    }

    [[nodiscard]] sluice::cxx::Status init(const GcraConfig& cfg) noexcept {
        if (cfg.rate_units == 0u || cfg.period_ns == 0u || cfg.burst_units == 0u) {
            return sluice::cxx::Error::invalid_arg;
        }
        const auto ei = detail::mul_div_ceil_u128(1u, cfg.period_ns, cfg.rate_units);
        const auto bt_ceil = detail::mul_div_ceil_u128(cfg.burst_units, cfg.period_ns, cfg.rate_units);
        const auto bt_floor = detail::mul_div_floor_u128(cfg.burst_units, cfg.period_ns, cfg.rate_units);
        if (!ei.ok || !bt_ceil.ok || !bt_floor.ok || bt_ceil.value == 0u) {
            return sluice::cxx::Error::invalid_arg;
        }
        rate_units_ = cfg.rate_units;
        period_ns_ = cfg.period_ns;
        burst_units_ = cfg.burst_units;
        emission_interval_ns_ = ei.value;
        burst_tolerance_ns_ = bt_ceil.value;
        burst_tolerance_floor_ns_ = bt_floor.value;
        tat_ns_.store(0u, std::memory_order_relaxed);
        valid_ = true;
        return sluice::cxx::Status::ok();
    }

    void reset(uint64_t tat_ns = 0u) noexcept {
        tat_ns_.store(tat_ns, std::memory_order_release);
    }

    [[nodiscard]] bool valid() const noexcept { return valid_; }
    [[nodiscard]] explicit operator bool() const noexcept { return valid_; }
    [[nodiscard]] uint64_t rate_units() const noexcept { return rate_units_; }
    [[nodiscard]] uint64_t period_ns() const noexcept { return period_ns_; }
    [[nodiscard]] uint64_t burst_units() const noexcept { return burst_units_; }
    [[nodiscard]] uint64_t emission_interval_ns() const noexcept { return emission_interval_ns_; }
    [[nodiscard]] uint64_t burst_tolerance_ns() const noexcept { return burst_tolerance_ns_; }
    [[nodiscard]] uint64_t tat_ns() const noexcept {
        return tat_ns_.load(std::memory_order_relaxed);
    }

    /**
     * Attempts to admit `cost` units at monotonic timestamp `now_ns`.
     * Never blocks; returns GcraDecision{allowed, retry_after_ns, remaining_burst_units, exceeds_burst}.
     */
    [[nodiscard]] GcraDecision try_acquire(uint64_t now_ns, uint64_t cost = 1u) noexcept {
        if (!valid_) {
            return GcraDecision{false, 0u, 0u, false};
        }
        if (cost == 0u) {
            const uint64_t tat = tat_ns_.load(std::memory_order_relaxed);
            return GcraDecision{true, 0u, remaining_units_at(tat, now_ns), false};
        }
        if (cost > burst_units_) {
            const uint64_t tat = tat_ns_.load(std::memory_order_relaxed);
            return GcraDecision{
                false,
                (std::numeric_limits<uint64_t>::max)(),
                remaining_units_at(tat, now_ns),
                true
            };
        }
        const auto cost_res = detail::mul_div_ceil_u128(cost, period_ns_, rate_units_);
        if (!cost_res.ok || cost_res.value > burst_tolerance_ns_) {
            const uint64_t tat = tat_ns_.load(std::memory_order_relaxed);
            return GcraDecision{
                false,
                (std::numeric_limits<uint64_t>::max)(),
                remaining_units_at(tat, now_ns),
                true
            };
        }
        const uint64_t cost_ns = cost_res.value;
        const uint64_t max_v = (std::numeric_limits<uint64_t>::max)();

        uint64_t tat = tat_ns_.load(std::memory_order_relaxed);
        for (;;) {
            const uint64_t base = (tat > now_ns) ? tat : now_ns;
            if (cost_ns > (max_v - base)) {
                return GcraDecision{false, max_v, 0u, false};
            }
            const uint64_t new_tat = base + cost_ns;
            // Enforce floor(burst_units * period_ns / rate_units) for stacked debt so
            // independent ceil() rounding of cost and burst_tolerance_ns_ can never
            // admit instantaneous bursts exceeding burst_units_. A single request with
            // cost <= burst_units_ from idle (tat <= now_ns) is always permitted.
            const uint64_t allow_at = (cost_ns <= burst_tolerance_floor_ns_)
                                          ? ((new_tat > burst_tolerance_floor_ns_)
                                                 ? (new_tat - burst_tolerance_floor_ns_)
                                                 : 0u)
                                          : tat;
            if (now_ns < allow_at) {
                return GcraDecision{
                    false,
                    allow_at - now_ns,
                    remaining_units_at(tat, now_ns),
                    false
                };
            }
            if (tat_ns_.compare_exchange_weak(
                    tat, new_tat, std::memory_order_acq_rel, std::memory_order_relaxed)) {
                return GcraDecision{true, 0u, remaining_units_at(new_tat, now_ns), false};
            }
        }
    }

    /// Convenience overload reading slc_monotonic_now_ns().
    [[nodiscard]] GcraDecision try_acquire_now(uint64_t cost = 1u) noexcept {
        return try_acquire(detail::monotonic_now_ns(), cost);
    }

    /// Read-only point-in-time snapshot at monotonic timestamp `now_ns` (zero hot-path overhead).
    [[nodiscard]] GcraStats stats(uint64_t now_ns) const noexcept {
        GcraStats out{};
        if (!valid_) {
            return out;
        }
        const uint64_t tat = tat_ns_.load(std::memory_order_relaxed);
        out.rate_units = rate_units_;
        out.period_ns = period_ns_;
        out.burst_units = burst_units_;
        out.emission_interval_ns = emission_interval_ns_;
        out.burst_tolerance_ns = burst_tolerance_ns_;
        out.tat_ns = tat;
        out.debt_ns = (tat > now_ns) ? (tat - now_ns) : 0u;
        out.remaining_burst_units = remaining_units_at(tat, now_ns);
        return out;
    }

    /// Convenience snapshot overload reading slc_monotonic_now_ns().
    [[nodiscard]] GcraStats stats_now() const noexcept {
        return stats(detail::monotonic_now_ns());
    }

private:
    [[nodiscard]] uint64_t remaining_units_at(uint64_t tat, uint64_t now_ns) const noexcept {
        if (tat <= now_ns) {
            return burst_units_;
        }
        const uint64_t debt_ns = tat - now_ns;
        if (debt_ns >= burst_tolerance_floor_ns_) {
            return 0u;
        }
        const uint64_t rem_ns = burst_tolerance_floor_ns_ - debt_ns;
        const auto res = detail::mul_div_floor_u128(rem_ns, rate_units_, period_ns_);
        if (!res.ok) {
            return burst_units_;
        }
        return (res.value > burst_units_) ? burst_units_ : res.value;
    }

    alignas(detail::kCacheLineBytes) std::atomic<uint64_t> tat_ns_{0u};
    uint64_t rate_units_ = 0u;
    uint64_t period_ns_ = 0u;
    uint64_t burst_units_ = 0u;
    uint64_t burst_tolerance_ns_ = 0u;
    uint64_t burst_tolerance_floor_ns_ = 0u;
    uint64_t emission_interval_ns_ = 0u;
    bool valid_ = false;
};

} // namespace control
} // namespace sluice

#endif // SLUICE_CONTROL_GCRA_HPP
