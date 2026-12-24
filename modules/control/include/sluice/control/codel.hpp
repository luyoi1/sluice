#ifndef SLUICE_CONTROL_CODEL_HPP
#define SLUICE_CONTROL_CODEL_HPP

#include <sluice/control/detail.hpp>
#include <sluice/cxx/expected.hpp>

#include <cstdint>
#include <limits>

namespace sluice {
namespace control {

struct CodelConfig {
    uint64_t target_ns = 5'000'000ULL;      ///< Standing queue sojourn target (default 5 ms, > 0).
    uint64_t interval_ns = 100'000'000ULL;  ///< Observation interval (default 100 ms, >= target_ns).
    bool enable_adaptive_lifo = true;       ///< Recommend LIFO dequeue when sojourn >= target_ns.
};

enum class ShedAction : uint8_t {
    accept = 0u,
    shed = 1u,
    prefer_lifo = 2u
};

struct CodelDecision {
    ShedAction action = ShedAction::accept;
    bool dropping = false;
    uint32_t drop_count = 0u;
    uint64_t min_sojourn_ns = 0u;
};

struct CodelStats {
    bool dropping = false;
    uint32_t drop_count = 0u;
    uint32_t last_count = 0u;
    uint64_t min_sojourn_ns = 0u;
    uint64_t total_dequeued = 0u;
    uint64_t total_accepted = 0u;
    uint64_t total_shed = 0u;
    uint64_t total_prefer_lifo = 0u;
    uint64_t drop_state_entries = 0u;
    uint64_t drop_state_exits = 0u;
};

namespace detail {

/// Pure integer floor(sqrt(n)) via Newton-Raphson iteration.
/// Zero floating-point / std::sqrt dependency; exact for all uint64_t inputs.
[[nodiscard]] constexpr uint64_t isqrt_u64(uint64_t n) noexcept {
    if (n <= 1u) {
        return n;
    }
    unsigned bits = 0u;
    for (uint64_t tmp = n; tmp != 0u; tmp >>= 1u) {
        ++bits;
    }
    // Initial estimate x = 2^ceil(bits / 2) >= floor(sqrt(n)), so Newton steps
    // are monotonically non-increasing and never overflow uint64_t.
    uint64_t x = uint64_t{1u} << ((bits + 1u) >> 1u);
    uint64_t next = (x + (n / x)) >> 1u;
    while (next < x) {
        x = next;
        next = (x + (n / x)) >> 1u;
    }
    return x;
}

} // namespace detail

/**
 * Pure, zero-allocation RFC 8289 CoDel (Controlled Delay) queue sojourn load shedder
 * with optional adaptive LIFO signaling.
 *
 * Uses strictly integer fixed-point Newton-Raphson `isqrt_u64` for the `interval / sqrt(count)`
 * control law (zero FPU / `std::sqrt` dependency, deterministic monotonic-clock state machine).
 * Single-writer / caller-synchronized state machine with zero hidden threads or global state.
 */
class CodelShedder {
public:
    constexpr CodelShedder() noexcept = default;

    [[nodiscard]] static constexpr bool validate(const CodelConfig& cfg) noexcept {
        return cfg.target_ns > 0u &&
               cfg.interval_ns > 0u &&
               cfg.target_ns <= cfg.interval_ns;
    }

    [[nodiscard]] static sluice::cxx::Expected<CodelShedder, sluice::cxx::Error>
    create(const CodelConfig& cfg = {}) noexcept {
        CodelShedder shedder;
        const auto st = shedder.init(cfg);
        if (!st) {
            return st.error();
        }
        return shedder;
    }

    [[nodiscard]] sluice::cxx::Status init(const CodelConfig& cfg = {}) noexcept {
        if (!validate(cfg)) {
            return sluice::cxx::Error::invalid_arg;
        }
        cfg_ = cfg;
        valid_ = true;
        reset();
        return sluice::cxx::Status::ok();
    }

    void reset() noexcept {
        first_above_time_ns_ = 0u;
        drop_next_ns_ = 0u;
        last_now_ns_ = 0u;
        min_sojourn_ns_ = 0u;
        drop_count_ = 0u;
        last_count_ = 0u;
        dropping_ = false;
        has_first_above_ = false;
        has_drop_next_ = false;
        has_last_now_ = false;
        total_dequeued_ = 0u;
        total_accepted_ = 0u;
        total_shed_ = 0u;
        total_prefer_lifo_ = 0u;
        drop_state_entries_ = 0u;
        drop_state_exits_ = 0u;
    }

    [[nodiscard]] bool valid() const noexcept { return valid_; }
    [[nodiscard]] explicit operator bool() const noexcept { return valid_; }
    [[nodiscard]] const CodelConfig& config() const noexcept { return cfg_; }
    [[nodiscard]] bool is_dropping() const noexcept { return dropping_; }

    /**
     * Evaluates a dequeued item's queue sojourn time (`sojourn_ns`) at monotonic timestamp `now_ns`.
     * Returns whether to accept (FIFO), prefer LIFO ordering, or shed the item.
     */
    [[nodiscard]] CodelDecision on_dequeue(uint64_t sojourn_ns, uint64_t now_ns) noexcept {
        if (!valid_) {
            return CodelDecision{ShedAction::accept, false, 0u, 0u};
        }

        // Enforce monotonic time to guard against backward clock jitter.
        if (has_last_now_ && now_ns < last_now_ns_) {
            now_ns = last_now_ns_;
        } else {
            last_now_ns_ = now_ns;
            has_last_now_ = true;
        }

        ++total_dequeued_;

        // RFC 8289 §4.2: determine ok_to_drop based on sojourn vs target over interval.
        bool ok_to_drop = false;
        if (sojourn_ns < cfg_.target_ns) {
            first_above_time_ns_ = 0u;
            has_first_above_ = false;
            min_sojourn_ns_ = sojourn_ns;
        } else {
            if (!has_first_above_) {
                first_above_time_ns_ = detail::sat_add_u64(now_ns, cfg_.interval_ns);
                has_first_above_ = true;
                min_sojourn_ns_ = sojourn_ns;
            } else {
                if (sojourn_ns < min_sojourn_ns_) {
                    min_sojourn_ns_ = sojourn_ns;
                }
                if (now_ns >= first_above_time_ns_) {
                    ok_to_drop = true;
                }
            }
        }

        // RFC 8289 §4.3: dropping state machine + adaptive LIFO recommendation.
        ShedAction action = ShedAction::accept;
        if (dropping_) {
            if (!ok_to_drop) {
                dropping_ = false;
                ++drop_state_exits_;
                action = ShedAction::accept;
            } else if (now_ns >= drop_next_ns_) {
                const uint32_t max_u32 = (std::numeric_limits<uint32_t>::max)();
                if (drop_count_ < max_u32) {
                    ++drop_count_;
                }
                // Re-anchor to now_ns if a large idle gap elapsed past drop_next_ns_
                // so a single pause cannot trigger a burst of back-to-back sheds.
                const uint64_t base_ns =
                    (now_ns > drop_next_ns_ && (now_ns - drop_next_ns_) >= cfg_.interval_ns)
                        ? now_ns
                        : drop_next_ns_;
                drop_next_ns_ = control_law(base_ns, drop_count_);
                action = ShedAction::shed;
            } else {
                action = cfg_.enable_adaptive_lifo ? ShedAction::prefer_lifo : ShedAction::accept;
            }
        } else {
            if (ok_to_drop) {
                dropping_ = true;
                ++drop_state_entries_;
                const uint32_t delta =
                    (drop_count_ > last_count_) ? (drop_count_ - last_count_) : 1u;
                const uint64_t umax = (std::numeric_limits<uint64_t>::max)();
                const uint64_t recent_window_ns =
                    (cfg_.interval_ns <= (umax / 16u)) ? (cfg_.interval_ns * 16u) : umax;
                if (has_drop_next_ &&
                    delta > 1u &&
                    detail::sat_sub_u64(now_ns, drop_next_ns_) < recent_window_ns) {
                    drop_count_ = delta;
                } else {
                    drop_count_ = 1u;
                }
                last_count_ = drop_count_;
                drop_next_ns_ = control_law(now_ns, drop_count_);
                has_drop_next_ = true;
                action = ShedAction::shed;
            } else if (has_first_above_ && cfg_.enable_adaptive_lifo) {
                action = ShedAction::prefer_lifo;
            } else {
                action = ShedAction::accept;
            }
        }

        if (action == ShedAction::shed) {
            ++total_shed_;
        } else if (action == ShedAction::prefer_lifo) {
            ++total_prefer_lifo_;
        } else {
            ++total_accepted_;
        }

        return CodelDecision{action, dropping_, drop_count_, min_sojourn_ns_};
    }

    /// Convenience overload reading slc_monotonic_now_ns().
    [[nodiscard]] CodelDecision on_dequeue_now(uint64_t sojourn_ns) noexcept {
        return on_dequeue(sojourn_ns, detail::monotonic_now_ns());
    }

    [[nodiscard]] CodelStats stats() const noexcept {
        CodelStats out{};
        out.dropping = dropping_;
        out.drop_count = drop_count_;
        out.last_count = last_count_;
        out.min_sojourn_ns = min_sojourn_ns_;
        out.total_dequeued = total_dequeued_;
        out.total_accepted = total_accepted_;
        out.total_shed = total_shed_;
        out.total_prefer_lifo = total_prefer_lifo_;
        out.drop_state_entries = drop_state_entries_;
        out.drop_state_exits = drop_state_exits_;
        return out;
    }

private:
    /// Computes `t_ns + floor(interval_ns / sqrt(count))` using Q16.16 integer Newton `isqrt_u64`.
    [[nodiscard]] uint64_t control_law(uint64_t t_ns, uint32_t count) const noexcept {
        const uint64_t c = (count == 0u) ? 1u : static_cast<uint64_t>(count);
        // sqrt(c * 2^32) = sqrt(c) * 2^16 fits in uint64_t without overflow for all uint32_t c.
        const uint64_t sqrt_q16 = detail::isqrt_u64(c << 32u);
        const uint64_t step_ns =
            detail::mul_ratio_floor_sat(cfg_.interval_ns, uint64_t{1u} << 16u, sqrt_q16);
        return detail::sat_add_u64(t_ns, step_ns);
    }

    CodelConfig cfg_{};
    uint64_t first_above_time_ns_ = 0u;
    uint64_t drop_next_ns_ = 0u;
    uint64_t last_now_ns_ = 0u;
    uint64_t min_sojourn_ns_ = 0u;
    uint32_t drop_count_ = 0u;
    uint32_t last_count_ = 0u;
    bool dropping_ = false;
    bool has_first_above_ = false;
    bool has_drop_next_ = false;
    bool has_last_now_ = false;
    bool valid_ = false;
    uint64_t total_dequeued_ = 0u;
    uint64_t total_accepted_ = 0u;
    uint64_t total_shed_ = 0u;
    uint64_t total_prefer_lifo_ = 0u;
    uint64_t drop_state_entries_ = 0u;
    uint64_t drop_state_exits_ = 0u;
};

} // namespace control
} // namespace sluice

#endif // SLUICE_CONTROL_CODEL_HPP
