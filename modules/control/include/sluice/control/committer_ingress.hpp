#ifndef SLUICE_CONTROL_COMMITTER_INGRESS_HPP
#define SLUICE_CONTROL_COMMITTER_INGRESS_HPP

#include <sluice/control/detail.hpp>
#include <sluice/cxx/expected.hpp>
#include <sluice/cxx/gate.hpp>
#include <sluice/cxx/lane.hpp>
#include <sluice/sluice_c.h>

#include <cstdint>

namespace sluice {
namespace control {

struct CommitterIngressConfig {
    uint64_t fast_reserve_min = 0u;              ///< Minimum recommended fast_reserve_bytes.
    uint64_t fast_reserve_max = 0u;              ///< Maximum recommended fast_reserve_bytes (>= min).
    uint64_t stall_threshold_ns = 50'000'000ULL; ///< next_commit_ord stall threshold (default 50 ms, > 0).
    uint32_t window_high_water_permille = 750u;  ///< Window occupancy high-water mark in (0, 1000].
    uint32_t min_slow_scale_permille = 100u;     ///< Floor for slow_budget_scale_permille in [0, 1000].
};

struct CommitterIngressDecision {
    uint32_t slow_budget_scale_permille = 1000u; ///< [min_slow_scale_permille, 1000] scale for slow lane/gate.
    uint64_t recommended_fast_reserve_bytes = 0u;///< Dynamic fast_reserve_bytes recommendation.
    bool     hol_stalled = false;                ///< True when next_commit_ord stalled >= stall_threshold_ns.
    uint64_t stall_ns = 0u;                      ///< Elapsed stall duration on current next_commit_ord.
    uint32_t window_occupancy_permille = 0u;     ///< Current pending/window occupancy in [0, 1000].
};

/**
 * Zero-allocation, caller-driven HOL self-healing ingress controller for OrderedCommitter.
 *
 * Samples `slc_committer_stats_t` (window occupancy + `next_commit_ord_64` stall duration)
 * and outputs a slow-path budget scaling factor (`slow_budget_scale_permille`) and dynamic
 * `fast_reserve_bytes` recommendation to protect fast-path progress when a slow ordinal
 * causes Head-of-Line blocking in the reorder window.
 */
class CommitterIngressController {
public:
    constexpr CommitterIngressController() noexcept = default;

    [[nodiscard]] static constexpr bool validate(const CommitterIngressConfig& cfg) noexcept {
        return cfg.fast_reserve_max >= cfg.fast_reserve_min &&
               cfg.stall_threshold_ns > 0u &&
               cfg.window_high_water_permille > 0u &&
               cfg.window_high_water_permille <= 1000u &&
               cfg.min_slow_scale_permille <= 1000u;
    }

    [[nodiscard]] static sluice::cxx::Expected<CommitterIngressController, sluice::cxx::Error>
    create(const CommitterIngressConfig& cfg = {}) noexcept {
        CommitterIngressController ctrl;
        const auto st = ctrl.init(cfg);
        if (!st) {
            return st.error();
        }
        return ctrl;
    }

    [[nodiscard]] sluice::cxx::Status init(const CommitterIngressConfig& cfg = {}) noexcept {
        if (!validate(cfg)) {
            return sluice::cxx::Error::invalid_arg;
        }
        cfg_ = cfg;
        valid_ = true;
        reset();
        return sluice::cxx::Status::ok();
    }

    void reset() noexcept {
        last_commit_ord_ = 0u;
        ord_since_ns_ = 0u;
        last_now_ns_ = 0u;
        initialized_ = false;
    }

    [[nodiscard]] bool valid() const noexcept { return valid_; }
    [[nodiscard]] const CommitterIngressConfig& config() const noexcept { return cfg_; }

    /// Evaluates raw committer counters (usable directly from C++, Python `_control_ext`, or tests).
    [[nodiscard]] CommitterIngressDecision evaluate_raw(
        uint64_t pending_count,
        uint64_t max_reorder_window,
        uint64_t next_commit_ord,
        uint64_t now_ns) noexcept {
        CommitterIngressDecision out{};
        out.recommended_fast_reserve_bytes = cfg_.fast_reserve_min;
        if (!valid_) {
            return out;
        }

        if (initialized_ && now_ns < last_now_ns_) {
            now_ns = last_now_ns_;
        }
        last_now_ns_ = now_ns;

        if (!initialized_) {
            last_commit_ord_ = next_commit_ord;
            ord_since_ns_ = now_ns;
            initialized_ = true;
        } else if (next_commit_ord != last_commit_ord_ || pending_count == 0u) {
            last_commit_ord_ = next_commit_ord;
            ord_since_ns_ = now_ns;
        }

        const uint64_t stall_ns =
            (pending_count > 0u) ? detail::sat_sub_u64(now_ns, ord_since_ns_) : 0u;
        const uint32_t occ_permille =
            (max_reorder_window > 0u)
                ? static_cast<uint32_t>(
                      detail::clamp_u64(
                          detail::mul_ratio_floor_sat(pending_count, 1000u, max_reorder_window),
                          0u, 1000u))
                : 0u;

        const bool hol_stalled = (pending_count > 0u) && (stall_ns >= cfg_.stall_threshold_ns);

        // Compute severity in [0, 1000] from both window pressure and HOL stall duration.
        uint32_t pressure_permille = 0u;
        if (occ_permille >= cfg_.window_high_water_permille) {
            const uint32_t span = 1000u - cfg_.window_high_water_permille;
            pressure_permille =
                (span > 0u)
                    ? static_cast<uint32_t>(
                          detail::clamp_u64(
                              detail::mul_ratio_floor_sat(
                                  static_cast<uint64_t>(occ_permille - cfg_.window_high_water_permille),
                                  1000u,
                                  static_cast<uint64_t>(span)),
                              0u, 1000u))
                    : 1000u;
        }
        if (hol_stalled) {
            const uint32_t stall_sev = static_cast<uint32_t>(
                detail::clamp_u64(
                    detail::mul_ratio_floor_sat(stall_ns, 500u, cfg_.stall_threshold_ns),
                    500u, 1000u));
            if (stall_sev > pressure_permille) {
                pressure_permille = stall_sev;
            }
        }

        const uint32_t scale_span = 1000u - cfg_.min_slow_scale_permille;
        const uint32_t reduction = static_cast<uint32_t>(
            detail::mul_ratio_floor_sat(
                static_cast<uint64_t>(scale_span),
                static_cast<uint64_t>(pressure_permille),
                1000u));
        out.slow_budget_scale_permille = 1000u - reduction;

        const uint64_t reserve_span = cfg_.fast_reserve_max - cfg_.fast_reserve_min;
        out.recommended_fast_reserve_bytes =
            cfg_.fast_reserve_min +
            detail::mul_ratio_floor_sat(reserve_span, static_cast<uint64_t>(pressure_permille), 1000u);
        out.hol_stalled = hol_stalled;
        out.stall_ns = stall_ns;
        out.window_occupancy_permille = occ_permille;
        return out;
    }

    /// Evaluates directly from a live C99 `slc_committer_t`.
    [[nodiscard]] sluice::cxx::Expected<CommitterIngressDecision, sluice::cxx::Error>
    evaluate(slc_committer_t committer, uint64_t now_ns) noexcept {
        if (!valid_ || committer == nullptr) {
            return sluice::cxx::Error::invalid_arg;
        }
        slc_committer_stats_t st{};
        st.struct_size = sizeof(st);
        const slc_err_t rc = slc_committer_get_stats(committer, &st);
        if (rc != SLC_OK) {
            return sluice::cxx::from_raw_error(rc);
        }
        return evaluate_raw(
            static_cast<uint64_t>(st.buffered_items),
            static_cast<uint64_t>(st.window_size),
            st.next_commit_ord_64,
            now_ns);
    }

    /// Evaluates and directly applies dynamic budget & fast_reserve to a ByteGate.
    [[nodiscard]] sluice::cxx::Expected<CommitterIngressDecision, sluice::cxx::Error>
    evaluate_and_apply(slc_committer_t committer,
                       sluice::cxx::GateRef gate,
                       int64_t base_budget_bytes,
                       int64_t min_budget_bytes,
                       uint64_t now_ns) noexcept {
        if (!gate.valid() || base_budget_bytes <= 0 || min_budget_bytes <= 0 ||
            min_budget_bytes > base_budget_bytes) {
            return sluice::cxx::Error::invalid_arg;
        }
        const auto ctx_st = detail::check_actuator_thread_context();
        if (!ctx_st) {
            return ctx_st.error();
        }
        auto dec = evaluate(committer, now_ns);
        if (!dec) {
            return dec.error();
        }
        const int64_t scaled_budget = detail::clamp_i64(
            static_cast<int64_t>(detail::mul_ratio_floor_sat(
                static_cast<uint64_t>(base_budget_bytes),
                static_cast<uint64_t>(dec->slow_budget_scale_permille),
                1000u)),
            min_budget_bytes,
            base_budget_bytes);
        const int64_t fast_res = detail::clamp_i64(
            static_cast<int64_t>(dec->recommended_fast_reserve_bytes),
            0,
            scaled_budget);
        const auto act = gate.set_budget(scaled_budget, fast_res);
        if (!act) {
            return act.error();
        }
        return dec;
    }

    /// Evaluates and directly applies dynamic concurrency limit to a ResourceLane.
    [[nodiscard]] sluice::cxx::Expected<CommitterIngressDecision, sluice::cxx::Error>
    evaluate_and_apply(slc_committer_t committer,
                       sluice::cxx::LaneRef lane,
                       uint32_t base_limit,
                       uint32_t min_limit,
                       uint32_t fast_reserve,
                       uint64_t now_ns) noexcept {
        if (!lane.valid() || base_limit == 0u || min_limit == 0u || min_limit > base_limit) {
            return sluice::cxx::Error::invalid_arg;
        }
        const auto ctx_st = detail::check_actuator_thread_context();
        if (!ctx_st) {
            return ctx_st.error();
        }
        auto dec = evaluate(committer, now_ns);
        if (!dec) {
            return dec.error();
        }
        const uint32_t scaled_limit = static_cast<uint32_t>(detail::clamp_u64(
            detail::mul_ratio_floor_sat(
                static_cast<uint64_t>(base_limit),
                static_cast<uint64_t>(dec->slow_budget_scale_permille),
                1000u),
            static_cast<uint64_t>(min_limit),
            static_cast<uint64_t>(base_limit)));
        const uint32_t eff_reserve = (fast_reserve <= scaled_limit) ? fast_reserve : scaled_limit;
        const auto act = lane.set_limit(scaled_limit, eff_reserve);
        if (!act) {
            return act.error();
        }
        return dec;
    }

private:
    CommitterIngressConfig cfg_{};
    uint64_t last_commit_ord_ = 0u;
    uint64_t ord_since_ns_ = 0u;
    uint64_t last_now_ns_ = 0u;
    bool     initialized_ = false;
    bool     valid_ = false;
};

} // namespace control
} // namespace sluice

#endif // SLUICE_CONTROL_COMMITTER_INGRESS_HPP
