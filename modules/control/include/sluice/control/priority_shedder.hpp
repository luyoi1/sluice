#ifndef SLUICE_CONTROL_PRIORITY_SHEDDER_HPP
#define SLUICE_CONTROL_PRIORITY_SHEDDER_HPP

#include <sluice/control/codel.hpp>
#include <sluice/control/detail.hpp>
#include <sluice/cxx/expected.hpp>

#include <array>
#include <cstddef>
#include <cstdint>

namespace sluice {
namespace control {

struct PriorityLoadShedderConfig {
    uint8_t  num_levels = 4u;              ///< Criticality tiers in [1, 8]. 0 = highest criticality.
    uint64_t target_ns = 5'000'000ULL;     ///< Base sojourn target for highest-criticality level 0 (> 0).
    uint64_t interval_ns = 100'000'000ULL; ///< Base CoDel observation interval (>= target_ns).
    bool     enable_adaptive_lifo = true;  ///< Recommend LIFO when sojourn >= level target.
};

struct PriorityShedderStats {
    uint64_t total_dequeued = 0u;
    uint64_t total_accepted = 0u;
    uint64_t total_shed = 0u;
    uint64_t total_prefer_lifo = 0u;
    std::array<uint64_t, 8> shed_by_level{};
};

/**
 * Zero-allocation 1-to-8 criticality-tier CoDel stepped load shedder.
 *
 * Level 0 is the highest-criticality traffic (protected longest, full `target_ns` & `interval_ns`).
 * Higher numeric levels (1 .. num_levels - 1) have progressively tighter CoDel targets
 * (`target_ns / (level + 1)` and `interval_ns / (level + 1)`), so low-criticality load is
 * shed first before high-criticality traffic experiences standing queue collapse.
 */
class PriorityLoadShedder {
public:
    static constexpr uint8_t kMinLevels = 1u;
    static constexpr uint8_t kMaxLevels = 8u;

    constexpr PriorityLoadShedder() noexcept = default;

    [[nodiscard]] static constexpr bool validate(const PriorityLoadShedderConfig& cfg) noexcept {
        return cfg.num_levels >= kMinLevels &&
               cfg.num_levels <= kMaxLevels &&
               cfg.target_ns > 0u &&
               cfg.interval_ns >= cfg.target_ns;
    }

    [[nodiscard]] static sluice::cxx::Expected<PriorityLoadShedder, sluice::cxx::Error>
    create(const PriorityLoadShedderConfig& cfg = {}) noexcept {
        PriorityLoadShedder s;
        const auto st = s.init(cfg);
        if (!st) {
            return st.error();
        }
        return s;
    }

    [[nodiscard]] sluice::cxx::Status init(const PriorityLoadShedderConfig& cfg = {}) noexcept {
        if (!validate(cfg)) {
            return sluice::cxx::Error::invalid_arg;
        }
        cfg_ = cfg;
        for (uint8_t lvl = 0u; lvl < cfg.num_levels; ++lvl) {
            const uint64_t div = static_cast<uint64_t>(lvl) + 1u;
            CodelConfig lc{};
            lc.target_ns = (cfg.target_ns / div > 0u) ? (cfg.target_ns / div) : 1u;
            lc.interval_ns = (cfg.interval_ns / div >= lc.target_ns)
                                 ? (cfg.interval_ns / div)
                                 : lc.target_ns;
            lc.enable_adaptive_lifo = cfg.enable_adaptive_lifo;
            const auto st = levels_[lvl].init(lc);
            if (!st) {
                return st;
            }
        }
        valid_ = true;
        return sluice::cxx::Status::ok();
    }

    void reset() noexcept {
        if (!valid_) {
            return;
        }
        for (uint8_t lvl = 0u; lvl < cfg_.num_levels; ++lvl) {
            levels_[lvl].reset();
        }
    }

    [[nodiscard]] bool valid() const noexcept { return valid_; }
    [[nodiscard]] uint8_t num_levels() const noexcept { return cfg_.num_levels; }
    [[nodiscard]] const PriorityLoadShedderConfig& config() const noexcept { return cfg_; }

    /// Evaluates a dequeued request at `priority` (clamped to [0, num_levels - 1]).
    [[nodiscard]] CodelDecision on_dequeue(
        uint8_t priority, uint64_t sojourn_ns, uint64_t now_ns) noexcept {
        if (!valid_) {
            return CodelDecision{ShedAction::accept, false, 0u, 0u};
        }
        const uint8_t idx = (priority < cfg_.num_levels)
                                ? priority
                                : static_cast<uint8_t>(cfg_.num_levels - 1u);
        const CodelDecision decision = levels_[idx].on_dequeue(sojourn_ns, now_ns);
        // Header-only opt-in USDT hook: USDT-enabled targets must include
        // <sluice/telemetry/module_usdt.hpp> before this header consistently
        // across all TUs to preserve ODR.
#ifdef SLUICE_CONTROL_USDT_CODEL_SHED
        if (decision.action == ShedAction::shed) {
            SLUICE_CONTROL_USDT_CODEL_SHED(idx, sojourn_ns, decision.drop_count);
        }
#endif
        return decision;
    }

    [[nodiscard]] CodelDecision on_dequeue_now(uint8_t priority, uint64_t sojourn_ns) noexcept {
        return on_dequeue(priority, sojourn_ns, detail::monotonic_now_ns());
    }

    [[nodiscard]] PriorityShedderStats stats() const noexcept {
        PriorityShedderStats out{};
        if (!valid_) {
            return out;
        }
        for (uint8_t lvl = 0u; lvl < cfg_.num_levels; ++lvl) {
            const CodelStats cs = levels_[lvl].stats();
            out.total_dequeued += cs.total_dequeued;
            out.total_accepted += cs.total_accepted;
            out.total_shed += cs.total_shed;
            out.total_prefer_lifo += cs.total_prefer_lifo;
            out.shed_by_level[lvl] = cs.total_shed;
        }
        return out;
    }

private:
    PriorityLoadShedderConfig   cfg_{};
    std::array<CodelShedder, 8> levels_{};
    bool                        valid_ = false;
};

} // namespace control
} // namespace sluice

#endif // SLUICE_CONTROL_PRIORITY_SHEDDER_HPP
