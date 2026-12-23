#ifndef SLUICE_CONTROL_ADAPTIVE_HPP
#define SLUICE_CONTROL_ADAPTIVE_HPP

#include <sluice/control/detail.hpp>
#include <sluice/control/histogram_delta.hpp>
#include <sluice/cxx/engine.hpp>
#include <sluice/cxx/expected.hpp>
#include <sluice/cxx/gate.hpp>
#include <sluice/cxx/lane.hpp>

#include <cmath>
#include <cstdint>
#include <limits>

namespace sluice {
namespace control {

enum class LatencySignal : uint8_t {
    mean_us = 0u,
    p50_us  = 1u,
    p90_us  = 2u,
    p95_us  = 3u,
    p99_us  = 4u,
};

[[nodiscard]] inline double extract_latency_signal(
    const HistogramDelta& delta, LatencySignal signal) noexcept {
    switch (signal) {
    case LatencySignal::mean_us: return delta.mean_us();
    case LatencySignal::p50_us:  return delta.p50_us();
    case LatencySignal::p90_us:  return delta.p90_us();
    case LatencySignal::p95_us:  return delta.p95_us();
    case LatencySignal::p99_us:  return delta.p99_us();
    }
    return delta.p99_us();
}

struct PolicySample {
    double observed_latency_us = 0.0;
    uint64_t sample_count = 0u;
    double utilization = 0.0;
    uint64_t delta_overloaded = 0u;
    uint64_t delta_deadline_expired = 0u;
    uint64_t current_limit = 1u;
    uint64_t min_limit = 1u;
    uint64_t max_limit = 1u;
};

// ---------------------------------------------------------------------------
// AimdPolicy: Additive Increase / Multiplicative Decrease with idle guard
// ---------------------------------------------------------------------------

struct AimdConfig {
    double target_latency_us = 5000.0;    ///< Target SLA latency in microseconds (> 0).
    double min_utilization = 0.5;         ///< Idle-runaway guard in [0.0, 1.0].
    uint64_t min_samples = 16u;           ///< Minimum delta samples before latency-driven step.
    uint64_t step_up = 1u;                ///< Additive increase per healthy step (>= 1).
    uint64_t backoff_num = 9u;            ///< Multiplicative decrease numerator (> 0).
    uint64_t backoff_den = 10u;           ///< Multiplicative decrease denominator (> backoff_num).
    uint64_t overload_threshold = 1u;     ///< Back off when delta_overloaded >= threshold (0 disables).
    bool backoff_on_deadline_expired = true;
};

class AimdPolicy {
public:
    AimdPolicy() noexcept = default;
    explicit AimdPolicy(const AimdConfig& cfg) noexcept : cfg_(cfg) {}

    [[nodiscard]] static bool validate(const AimdConfig& cfg) noexcept {
        return std::isfinite(cfg.target_latency_us) &&
               cfg.target_latency_us > 0.0 &&
               std::isfinite(cfg.min_utilization) &&
               cfg.min_utilization >= 0.0 &&
               cfg.min_utilization <= 1.0 &&
               cfg.step_up >= 1u &&
               cfg.backoff_num > 0u &&
               cfg.backoff_den > cfg.backoff_num;
    }

    [[nodiscard]] sluice::cxx::Status init(const AimdConfig& cfg) noexcept {
        if (!validate(cfg)) {
            return sluice::cxx::Error::invalid_arg;
        }
        cfg_ = cfg;
        return sluice::cxx::Status::ok();
    }

    void reset() noexcept {}

    [[nodiscard]] const AimdConfig& config() const noexcept { return cfg_; }

    [[nodiscard]] uint64_t compute(const PolicySample& s) noexcept {
        const uint64_t eff_max = (s.max_limit >= s.min_limit) ? s.max_limit : s.min_limit;
        const uint64_t cur = detail::clamp_u64(s.current_limit, s.min_limit, eff_max);
        const bool latency_high =
            (s.sample_count >= cfg_.min_samples) &&
            (s.observed_latency_us > cfg_.target_latency_us);
        const bool overloaded =
            (cfg_.overload_threshold > 0u) &&
            (s.delta_overloaded >= cfg_.overload_threshold);
        const bool expired =
            cfg_.backoff_on_deadline_expired && (s.delta_deadline_expired > 0u);

        if (latency_high || overloaded || expired) {
            uint64_t dec = detail::mul_ratio_floor_sat(cur, cfg_.backoff_num, cfg_.backoff_den);
            if (dec == cur && cur > s.min_limit) {
                dec = cur - 1u;
            }
            return detail::clamp_u64(dec, s.min_limit, eff_max);
        }

        if (s.sample_count >= cfg_.min_samples &&
            s.observed_latency_us >= 0.0 &&
            s.observed_latency_us <= cfg_.target_latency_us &&
            s.utilization >= cfg_.min_utilization &&
            s.delta_overloaded == 0u &&
            s.delta_deadline_expired == 0u) {
            return detail::clamp_u64(
                detail::sat_add_u64(cur, cfg_.step_up), s.min_limit, eff_max);
        }

        return cur;
    }

private:
    AimdConfig cfg_{};
};

// ---------------------------------------------------------------------------
// GradientPolicy: Vegas / Gradient2 hybrid using continuous RTT & Little's Law
// ---------------------------------------------------------------------------

struct GradientConfig {
    double ewma_short_alpha = 0.25;       ///< Fast RTT EWMA alpha in (0, 1].
    double ewma_long_alpha = 0.05;        ///< Slow baseline RTT EWMA alpha in (0, ewma_short_alpha].
    double long_rtt_drift = 1.005;        ///< Upward baseline drift factor (>= 1.0) per step.
    double smoothing = 0.2;               ///< Limit smoothing alpha in (0, 1].
    double min_gradient = 0.5;            ///< Minimum long/short gradient clamp in (0, 1].
    double tolerance = 1.0;               ///< Allowed latency ratio before shedding (>= 1.0).
    double queue_headroom_scale = 1.0;    ///< Little's Law headroom multiplier on sqrt(limit) (>= 0).
    uint64_t min_samples = 8u;            ///< Minimum delta samples before updating EWMAs.
    double min_utilization = 0.0;         ///< Optional idle-runaway guard in [0.0, 1.0].
    bool backoff_on_deadline_expired = true;
};

class GradientPolicy {
public:
    GradientPolicy() noexcept = default;
    explicit GradientPolicy(const GradientConfig& cfg) noexcept : cfg_(cfg) {}

    [[nodiscard]] static bool validate(const GradientConfig& cfg) noexcept {
        return std::isfinite(cfg.ewma_short_alpha) && cfg.ewma_short_alpha > 0.0 && cfg.ewma_short_alpha <= 1.0 &&
               std::isfinite(cfg.ewma_long_alpha) && cfg.ewma_long_alpha > 0.0 && cfg.ewma_long_alpha <= cfg.ewma_short_alpha &&
               std::isfinite(cfg.long_rtt_drift) && cfg.long_rtt_drift >= 1.0 &&
               std::isfinite(cfg.smoothing) && cfg.smoothing > 0.0 && cfg.smoothing <= 1.0 &&
               std::isfinite(cfg.min_gradient) && cfg.min_gradient > 0.0 && cfg.min_gradient <= 1.0 &&
               std::isfinite(cfg.tolerance) && cfg.tolerance >= 1.0 &&
               std::isfinite(cfg.queue_headroom_scale) && cfg.queue_headroom_scale >= 0.0 &&
               std::isfinite(cfg.min_utilization) && cfg.min_utilization >= 0.0 && cfg.min_utilization <= 1.0;
    }

    [[nodiscard]] sluice::cxx::Status init(const GradientConfig& cfg) noexcept {
        if (!validate(cfg)) {
            return sluice::cxx::Error::invalid_arg;
        }
        cfg_ = cfg;
        reset();
        return sluice::cxx::Status::ok();
    }

    void reset() noexcept {
        short_rtt_us_ = 0.0;
        long_rtt_us_ = 0.0;
        smoothed_limit_ = 0.0;
        initialized_ = false;
    }

    [[nodiscard]] const GradientConfig& config() const noexcept { return cfg_; }
    [[nodiscard]] double short_rtt_us() const noexcept { return short_rtt_us_; }
    [[nodiscard]] double long_rtt_us() const noexcept { return long_rtt_us_; }
    [[nodiscard]] bool initialized() const noexcept { return initialized_; }

    [[nodiscard]] uint64_t compute(const PolicySample& s) noexcept {
        const uint64_t eff_max = (s.max_limit >= s.min_limit) ? s.max_limit : s.min_limit;
        const uint64_t cur = detail::clamp_u64(s.current_limit, s.min_limit, eff_max);
        const double cur_d = static_cast<double>(cur);
        const double min_d = static_cast<double>(s.min_limit);
        const double max_d = static_cast<double>(eff_max);

        const bool invalid_latency =
            std::isnan(s.observed_latency_us) || (s.observed_latency_us < 0.0);
        if (s.sample_count < cfg_.min_samples || invalid_latency) {
            if (cfg_.backoff_on_deadline_expired && s.delta_deadline_expired > 0u) {
                const double base = initialized_ ? detail::clamp_double(smoothed_limit_, min_d, cur_d) : cur_d;
                const double reduced = detail::clamp_double(base * cfg_.min_gradient, min_d, max_d);
                if (initialized_) {
                    smoothed_limit_ = reduced;
                }
                return round_to_limit(reduced, s.min_limit, cur);
            }
            return cur;
        }

        // Clamp valid non-negative latency (including +Inf spikes) into a finite positive range
        // well above uint64_t microsecond spans so EWMA/drift arithmetic never overflows to Inf/NaN.
        constexpr double kMaxSafeRttUs = 1.0e18;
        const double rtt = detail::clamp_double(s.observed_latency_us, 1.0, kMaxSafeRttUs);

        if (!initialized_) {
            short_rtt_us_ = rtt;
            long_rtt_us_ = rtt;
            smoothed_limit_ = cur_d;
            initialized_ = true;
            return cur;
        }

        const double next_short =
            (1.0 - cfg_.ewma_short_alpha) * short_rtt_us_ + cfg_.ewma_short_alpha * rtt;
        short_rtt_us_ = detail::clamp_double(next_short, 1.0, kMaxSafeRttUs);

        if (short_rtt_us_ < long_rtt_us_) {
            const double next_long =
                (1.0 - cfg_.ewma_long_alpha) * long_rtt_us_ + cfg_.ewma_long_alpha * short_rtt_us_;
            long_rtt_us_ = detail::clamp_double(next_long, 1.0, kMaxSafeRttUs);
        } else {
            const double drifted = long_rtt_us_ * cfg_.long_rtt_drift;
            long_rtt_us_ = (!std::isfinite(drifted) || drifted > short_rtt_us_)
                               ? short_rtt_us_
                               : detail::clamp_double(drifted, 1.0, short_rtt_us_);
        }

        const bool deadline_backoff =
            cfg_.backoff_on_deadline_expired && s.delta_deadline_expired > 0u;
        // Divide before multiplying by tolerance so extreme tolerance never triggers Inf/Inf -> NaN.
        const double ratio = long_rtt_us_ / short_rtt_us_;
        double gradient = detail::clamp_double(
            ratio * cfg_.tolerance,
            cfg_.min_gradient,
            1.0);
        if (deadline_backoff) {
            if (gradient > cfg_.min_gradient) {
                gradient = cfg_.min_gradient;
            }
        }

        double target = cur_d;
        if (deadline_backoff) {
            // Do not add positive headroom under deadline expiration pressure.
            target = cur_d * gradient;
        } else if (gradient < 1.0) {
            const double headroom = cfg_.queue_headroom_scale * std::sqrt(cur_d);
            target = cur_d * gradient + headroom;
        } else if (s.utilization >= cfg_.min_utilization && s.delta_overloaded == 0u) {
            const double headroom = cfg_.queue_headroom_scale * std::sqrt(cur_d);
            target = cur_d + headroom;
        }
        target = detail::clamp_double(target, min_d, max_d);

        double anchor = detail::clamp_double(smoothed_limit_, min_d, max_d);
        if (deadline_backoff && anchor > cur_d) {
            anchor = cur_d;
        }
        smoothed_limit_ = detail::clamp_double(
            (1.0 - cfg_.smoothing) * anchor + cfg_.smoothing * target, min_d, max_d);

        return round_to_limit(smoothed_limit_, s.min_limit, deadline_backoff ? cur : eff_max);
    }

private:
    [[nodiscard]] static uint64_t round_to_limit(
        double val, uint64_t lo, uint64_t hi) noexcept {
        if (!std::isfinite(val) || val <= 0.0) {
            return lo;
        }
        // 2^64 (18446744073709551616.0) is the exact IEEE-754 double threshold where uint64_t
        // conversion overflows; below it max double is 2^64 - 2048, so (val + 0.5) stays < 2^64.
        if (val >= 18446744073709551616.0) {
            return hi;
        }
        return detail::clamp_u64(static_cast<uint64_t>(val + 0.5), lo, hi);
    }
    GradientConfig cfg_{};
    double short_rtt_us_ = 0.0;
    double long_rtt_us_ = 0.0;
    double smoothed_limit_ = 0.0;
    bool initialized_ = false;
};

struct AdaptiveControllerStats {
    uint64_t current_limit = 0u;
    uint64_t prev_limit = 0u;
    uint64_t min_limit = 0u;
    uint64_t max_limit = 0u;
    uint64_t fast_reserve = 0u;
    double   observed_latency_us = 0.0;
    uint64_t delta_samples = 0u;
    uint64_t delta_overloaded = 0u;
    uint64_t delta_deadline_expired = 0u;
    uint64_t total_steps = 0u;
    uint64_t total_applied = 0u;
    uint64_t total_increases = 0u;
    uint64_t total_decreases = 0u;
    uint64_t total_throttled = 0u;
};

// ---------------------------------------------------------------------------
// AdaptiveLaneController: closed-loop actuator for ResourceLane::set_limit()
// ---------------------------------------------------------------------------

struct AdaptiveLaneConfig {
    uint32_t min_limit = 1u;              ///< Hard lower bound (>= 1).
    uint32_t max_limit = 0u;              ///< Hard upper bound (>= min_limit, <= capacity_k).
    uint32_t fast_reserve_num = 0u;       ///< fast_reserve = min(limit, limit * num / den).
    uint32_t fast_reserve_den = 1u;       ///< Must be >= 1 and >= fast_reserve_num.
    uint64_t min_interval_ns = 0u;        ///< Optional minimum interval between control steps.
    LatencySignal signal = LatencySignal::p99_us;
    bool use_wait_latency = false;        ///< Combine lane wait_latency + exec_latency.
    sluice::cxx::EngineRef engine{};      ///< Optional EngineRef source (requires enable_latency_hist).
    bool use_engine_latency = false;      ///< When true and engine valid, read engine.latency().
};

struct AdaptiveLaneStep {
    bool applied = false;
    bool throttled = false;
    uint32_t prev_limit = 0u;
    uint32_t new_limit = 0u;
    uint32_t new_fast_reserve = 0u;
    double observed_latency_us = 0.0;
    uint64_t delta_samples = 0u;
    uint64_t delta_overloaded = 0u;
    uint64_t delta_deadline_expired = 0u;
};

template <typename Policy = AimdPolicy>
class AdaptiveLaneController {
public:
    AdaptiveLaneController() noexcept = default;

    [[nodiscard]] static sluice::cxx::Expected<AdaptiveLaneController, sluice::cxx::Error>
    create(sluice::cxx::LaneRef lane,
           const AdaptiveLaneConfig& cfg,
           const Policy& policy = Policy{}) noexcept {
        AdaptiveLaneController ctrl;
        const auto st = ctrl.init(lane, cfg, policy);
        if (!st) {
            return st.error();
        }
        return ctrl;
    }

    [[nodiscard]] static sluice::cxx::Expected<AdaptiveLaneController, sluice::cxx::Error>
    create(sluice::cxx::TokenLaneRef lane,
           const AdaptiveLaneConfig& cfg,
           const Policy& policy = Policy{}) noexcept {
        return create(sluice::cxx::LaneRef::from_native(lane.native_handle()), cfg, policy);
    }

    [[nodiscard]] sluice::cxx::Status init(
        sluice::cxx::TokenLaneRef lane,
        const AdaptiveLaneConfig& cfg,
        const Policy& policy = Policy{}) noexcept {
        return init(sluice::cxx::LaneRef::from_native(lane.native_handle()), cfg, policy);
    }

    [[nodiscard]] sluice::cxx::Status init(
        sluice::cxx::LaneRef lane,
        const AdaptiveLaneConfig& cfg,
        const Policy& policy = Policy{}) noexcept {
        if (!lane.valid() ||
            cfg.min_limit == 0u ||
            cfg.max_limit < cfg.min_limit ||
            cfg.fast_reserve_den == 0u ||
            cfg.fast_reserve_num > cfg.fast_reserve_den) {
            return sluice::cxx::Error::invalid_arg;
        }
        if (cfg.use_engine_latency && !cfg.engine.valid()) {
            return sluice::cxx::Error::invalid_arg;
        }
        const auto st_res = lane.stats();
        if (!st_res) {
            return st_res.error();
        }
        if (cfg.max_limit > st_res->capacity_k) {
            return sluice::cxx::Error::invalid_arg;
        }
        sluice::cxx::LatencyHist init_exec_hist{};
        sluice::cxx::LatencyHist init_wait_hist{};
        if (cfg.use_engine_latency) {
            const auto eng_lat = cfg.engine.latency();
            if (!eng_lat) {
                return eng_lat.error();
            }
            init_exec_hist = eng_lat->exec;
            init_wait_hist = eng_lat->queue_wait;
        } else {
            const auto lane_lat = lane.latency();
            if (!lane_lat) {
                return lane_lat.error();
            }
            init_exec_hist = lane_lat->exec;
            init_wait_hist = lane_lat->wait;
        }

        lane_ = lane;
        cfg_ = cfg;
        policy_ = policy;
        prev_overloaded_ = st_res->total_overloaded;
        prev_deadline_expired_ = st_res->total_deadline_expired;
        prev_exec_hist_ = init_exec_hist;
        prev_wait_hist_ = init_wait_hist;
        last_step_ns_ = 0u;
        has_stepped_ = false;
        stats_ = AdaptiveControllerStats{};
        stats_.current_limit = (st_res->active_limit_k > 0u) ? st_res->active_limit_k : st_res->capacity_k;
        stats_.prev_limit = stats_.current_limit;
        stats_.min_limit = cfg.min_limit;
        stats_.max_limit = cfg.max_limit;
        stats_.fast_reserve = st_res->fast_reserve_k;
        valid_ = true;
        return sluice::cxx::Status::ok();
    }

    void reset() noexcept {
        policy_.reset();
        has_stepped_ = false;
        last_step_ns_ = 0u;
        stats_.delta_samples = 0u;
        stats_.delta_overloaded = 0u;
        stats_.delta_deadline_expired = 0u;
        stats_.observed_latency_us = 0.0;
        stats_.total_steps = 0u;
        stats_.total_applied = 0u;
        stats_.total_increases = 0u;
        stats_.total_decreases = 0u;
        stats_.total_throttled = 0u;
    }

    [[nodiscard]] bool valid() const noexcept { return valid_; }
    [[nodiscard]] const AdaptiveLaneConfig& config() const noexcept { return cfg_; }
    [[nodiscard]] const Policy& policy() const noexcept { return policy_; }
    [[nodiscard]] Policy& policy() noexcept { return policy_; }
    /// Returns cumulative controller statistics.
    /// Synchronization: not internally locked; must be called serialized with `step()` / `reset()`
    /// (same control thread or external lock, matching AdaptiveLaneController's single-owner model).
    [[nodiscard]] AdaptiveControllerStats stats() const noexcept { return stats_; }

    /// Caller-driven closed-loop control step. Never spawns hidden threads.
    /// Rejects illegal calls from wake_fn or TimerHeap threads with Error::would_deadlock.
    [[nodiscard]] sluice::cxx::Expected<AdaptiveLaneStep, sluice::cxx::Error>
    step(uint64_t now_ns) noexcept {
        if (!valid_) {
            return sluice::cxx::Error::invalid_arg;
        }
        const auto ctx_st = detail::check_actuator_thread_context();
        if (!ctx_st) {
            return ctx_st.error();
        }
        if (has_stepped_ &&
            cfg_.min_interval_ns > 0u &&
            (now_ns < last_step_ns_ || (now_ns - last_step_ns_) < cfg_.min_interval_ns)) {
            ++stats_.total_throttled;
            AdaptiveLaneStep out{};
            out.prev_limit = static_cast<uint32_t>(stats_.current_limit);
            out.new_limit = static_cast<uint32_t>(stats_.current_limit);
            out.new_fast_reserve = static_cast<uint32_t>(stats_.fast_reserve);
            out.observed_latency_us = stats_.observed_latency_us;
            out.throttled = true;
            return out;
        }

        const auto st_res = lane_.stats();
        if (!st_res) {
            return st_res.error();
        }
        const sluice::cxx::LaneStats& ls = *st_res;

        sluice::cxx::LatencyHist cur_exec{};
        sluice::cxx::LatencyHist cur_wait{};
        if (cfg_.use_engine_latency) {
            const auto eng_lat = cfg_.engine.latency();
            if (!eng_lat) {
                return eng_lat.error();
            }
            cur_exec = eng_lat->exec;
            cur_wait = eng_lat->queue_wait;
        } else {
            const auto lane_lat = lane_.latency();
            if (!lane_lat) {
                return lane_lat.error();
            }
            cur_exec = lane_lat->exec;
            cur_wait = lane_lat->wait;
        }

        const HistogramDelta exec_delta = HistogramDelta::diff(prev_exec_hist_, cur_exec);
        HistogramDelta sig_delta = exec_delta;
        if (cfg_.use_wait_latency) {
            const HistogramDelta wait_delta = HistogramDelta::diff(prev_wait_hist_, cur_wait);
            sig_delta = HistogramDelta::combine(wait_delta, exec_delta);
        }

        const uint64_t d_overload = detail::sat_sub_u64(ls.total_overloaded, prev_overloaded_);
        const uint64_t d_expired =
            detail::sat_sub_u64(ls.total_deadline_expired, prev_deadline_expired_);

        prev_exec_hist_ = cur_exec;
        prev_wait_hist_ = cur_wait;
        prev_overloaded_ = ls.total_overloaded;
        prev_deadline_expired_ = ls.total_deadline_expired;
        last_step_ns_ = now_ns;
        has_stepped_ = true;

        const uint32_t eff_max =
            (cfg_.max_limit <= ls.capacity_k) ? cfg_.max_limit : ls.capacity_k;
        const uint32_t eff_min = (cfg_.min_limit <= eff_max) ? cfg_.min_limit : eff_max;
        const uint32_t cur_limit = (ls.active_limit_k > 0u) ? ls.active_limit_k : ls.capacity_k;
        const double inflight = static_cast<double>(ls.active_permits) +
                                static_cast<double>(ls.queued_fast) +
                                static_cast<double>(ls.queued_slow);
        const double util = (cur_limit > 0u) ? (inflight / static_cast<double>(cur_limit)) : 0.0;
        const double obs_us = extract_latency_signal(sig_delta, cfg_.signal);

        PolicySample ps{};
        ps.observed_latency_us = obs_us;
        ps.sample_count = sig_delta.count;
        ps.utilization = util;
        ps.delta_overloaded = d_overload;
        ps.delta_deadline_expired = d_expired;
        ps.current_limit = cur_limit;
        ps.min_limit = eff_min;
        ps.max_limit = eff_max;

        const uint32_t new_limit = static_cast<uint32_t>(
            detail::clamp_u64(policy_.compute(ps), eff_min, eff_max));
        uint32_t new_reserve = static_cast<uint32_t>(
            detail::mul_ratio_floor_sat(new_limit, cfg_.fast_reserve_num, cfg_.fast_reserve_den));
        if (new_reserve > new_limit) {
            new_reserve = new_limit;
        }

        AdaptiveLaneStep out{};
        out.prev_limit = cur_limit;
        out.new_limit = new_limit;
        out.new_fast_reserve = new_reserve;
        out.observed_latency_us = obs_us;
        out.delta_samples = sig_delta.count;
        out.delta_overloaded = d_overload;
        out.delta_deadline_expired = d_expired;

        if (new_limit != ls.active_limit_k || new_reserve != ls.fast_reserve_k) {
            const auto set_st = lane_.set_limit(new_limit, new_reserve);
            if (!set_st) {
                return set_st.error();
            }
            out.applied = true;
            ++stats_.total_applied;
            if (new_limit > cur_limit) {
                ++stats_.total_increases;
            } else if (new_limit < cur_limit) {
                ++stats_.total_decreases;
            }
        }
        ++stats_.total_steps;
        stats_.prev_limit = cur_limit;
        stats_.current_limit = new_limit;
        stats_.min_limit = eff_min;
        stats_.max_limit = eff_max;
        stats_.fast_reserve = new_reserve;
        stats_.observed_latency_us = obs_us;
        stats_.delta_samples = sig_delta.count;
        stats_.delta_overloaded = d_overload;
        stats_.delta_deadline_expired = d_expired;
        return out;
    }

    [[nodiscard]] sluice::cxx::Expected<AdaptiveLaneStep, sluice::cxx::Error>
    step_now() noexcept {
        return step(detail::monotonic_now_ns());
    }

private:
    sluice::cxx::LaneRef lane_{};
    AdaptiveLaneConfig cfg_{};
    Policy policy_{};
    sluice::cxx::LatencyHist prev_exec_hist_{};
    sluice::cxx::LatencyHist prev_wait_hist_{};
    uint64_t prev_overloaded_ = 0u;
    uint64_t prev_deadline_expired_ = 0u;
    uint64_t last_step_ns_ = 0u;
    AdaptiveControllerStats stats_{};
    bool has_stepped_ = false;
    bool valid_ = false;
};

// ---------------------------------------------------------------------------
// AdaptiveGateController: closed-loop actuator for ByteGate::set_budget()
// ---------------------------------------------------------------------------

struct AdaptiveGateConfig {
    /// Hard lower bound in bytes (REQUIRED > 0; MUST be >= max expected request bytes
    /// to prevent SLC_ERR_OVER_BUDGET eviction storms when !clamp_oversized).
    int64_t min_budget_bytes = 0;
    int64_t max_budget_bytes = 0;         ///< Hard upper bound (>= min_budget_bytes).
    int64_t fast_reserve_num = 0;         ///< fast_reserve = min(budget, budget * num / den).
    int64_t fast_reserve_den = 1;         ///< Must be >= 1 and >= fast_reserve_num.
    uint64_t min_interval_ns = 0u;        ///< Optional minimum interval between steps.
    LatencySignal signal = LatencySignal::p99_us;
    bool include_wait_latency = true;     ///< Read ByteGate::wait_latency().
    sluice::cxx::EngineRef engine{};      ///< Optional SLUICE_1.7 Engine::latency() source.
    bool use_engine_exec_latency = true;  ///< When engine valid, combine engine.exec_latency().
};

struct AdaptiveGateStep {
    bool applied = false;
    bool throttled = false;
    int64_t prev_budget_bytes = 0;
    int64_t new_budget_bytes = 0;
    int64_t new_fast_reserve_bytes = 0;
    double observed_latency_us = 0.0;
    uint64_t delta_samples = 0u;
    uint64_t delta_overloaded = 0u;
    uint64_t delta_deadline_expired = 0u;
};

template <typename Policy = AimdPolicy>
class AdaptiveGateController {
public:
    AdaptiveGateController() noexcept = default;

    [[nodiscard]] static sluice::cxx::Expected<AdaptiveGateController, sluice::cxx::Error>
    create(sluice::cxx::GateRef gate,
           const AdaptiveGateConfig& cfg,
           const Policy& policy = Policy{}) noexcept {
        AdaptiveGateController ctrl;
        const auto st = ctrl.init(gate, cfg, policy);
        if (!st) {
            return st.error();
        }
        return ctrl;
    }

    [[nodiscard]] sluice::cxx::Status init(
        sluice::cxx::GateRef gate,
        const AdaptiveGateConfig& cfg,
        const Policy& policy = Policy{}) noexcept {
        if (!gate.valid() ||
            cfg.min_budget_bytes <= 0 ||
            cfg.max_budget_bytes < cfg.min_budget_bytes ||
            cfg.fast_reserve_den <= 0 ||
            cfg.fast_reserve_num < 0 ||
            cfg.fast_reserve_num > cfg.fast_reserve_den) {
            return sluice::cxx::Error::invalid_arg;
        }
        if (!cfg.include_wait_latency &&
            !(cfg.engine.valid() && cfg.use_engine_exec_latency)) {
            return sluice::cxx::Error::invalid_arg;
        }

        const auto st_res = gate.stats();
        if (!st_res) {
            return st_res.error();
        }

        sluice::cxx::LatencyHist init_wait_hist{};
        sluice::cxx::LatencyHist init_engine_exec_hist{};
        if (cfg.include_wait_latency) {
            const auto wl = gate.wait_latency();
            if (!wl) {
                return wl.error();
            }
            init_wait_hist = *wl;
        }
        if (cfg.engine.valid() && cfg.use_engine_exec_latency) {
            const auto el = cfg.engine.exec_latency();
            if (!el) {
                return el.error();
            }
            init_engine_exec_hist = *el;
        }

        gate_ = gate;
        cfg_ = cfg;
        policy_ = policy;
        prev_overloaded_ = st_res->total_overloaded;
        prev_deadline_expired_ = st_res->total_deadline_expired;
        prev_wait_hist_ = init_wait_hist;
        prev_engine_exec_hist_ = init_engine_exec_hist;
        last_step_ns_ = 0u;
        has_stepped_ = false;
        stats_ = AdaptiveControllerStats{};
        stats_.current_limit = (st_res->total_bytes > 0) ? static_cast<uint64_t>(st_res->total_bytes) : 0u;
        stats_.prev_limit = stats_.current_limit;
        stats_.min_limit = static_cast<uint64_t>(cfg.min_budget_bytes);
        stats_.max_limit = static_cast<uint64_t>(cfg.max_budget_bytes);
        stats_.fast_reserve =
            (st_res->fast_reserve_bytes > 0) ? static_cast<uint64_t>(st_res->fast_reserve_bytes) : 0u;
        valid_ = true;
        return sluice::cxx::Status::ok();
    }

    void reset() noexcept {
        policy_.reset();
        has_stepped_ = false;
        last_step_ns_ = 0u;
        stats_.delta_samples = 0u;
        stats_.delta_overloaded = 0u;
        stats_.delta_deadline_expired = 0u;
        stats_.observed_latency_us = 0.0;
        stats_.total_steps = 0u;
        stats_.total_applied = 0u;
        stats_.total_increases = 0u;
        stats_.total_decreases = 0u;
        stats_.total_throttled = 0u;
    }

    [[nodiscard]] bool valid() const noexcept { return valid_; }
    [[nodiscard]] const AdaptiveGateConfig& config() const noexcept { return cfg_; }
    [[nodiscard]] const Policy& policy() const noexcept { return policy_; }
    [[nodiscard]] Policy& policy() noexcept { return policy_; }
    /// Returns cumulative controller statistics.
    /// Synchronization: not internally locked; must be called serialized with `step()` / `reset()`
    /// (same control thread or external lock, matching AdaptiveGateController's single-owner model).
    [[nodiscard]] AdaptiveControllerStats stats() const noexcept { return stats_; }

    /// Caller-driven closed-loop control step. Never spawns hidden threads.
    /// Rejects illegal calls from wake_fn or TimerHeap threads with Error::would_deadlock.
    [[nodiscard]] sluice::cxx::Expected<AdaptiveGateStep, sluice::cxx::Error>
    step(uint64_t now_ns) noexcept {
        if (!valid_) {
            return sluice::cxx::Error::invalid_arg;
        }
        const auto ctx_st = detail::check_actuator_thread_context();
        if (!ctx_st) {
            return ctx_st.error();
        }
        if (has_stepped_ &&
            cfg_.min_interval_ns > 0u &&
            (now_ns < last_step_ns_ || (now_ns - last_step_ns_) < cfg_.min_interval_ns)) {
            ++stats_.total_throttled;
            AdaptiveGateStep out{};
            out.prev_budget_bytes = static_cast<int64_t>(stats_.current_limit);
            out.new_budget_bytes = static_cast<int64_t>(stats_.current_limit);
            out.new_fast_reserve_bytes = static_cast<int64_t>(stats_.fast_reserve);
            out.observed_latency_us = stats_.observed_latency_us;
            out.throttled = true;
            return out;
        }

        const auto st_res = gate_.stats();
        if (!st_res) {
            return st_res.error();
        }
        const sluice::cxx::GateStats& gs = *st_res;

        HistogramDelta sig_delta{};
        sluice::cxx::LatencyHist cur_wait{};
        sluice::cxx::LatencyHist cur_exec{};

        if (cfg_.include_wait_latency) {
            const auto wl = gate_.wait_latency();
            if (!wl) {
                return wl.error();
            }
            cur_wait = *wl;
            sig_delta = HistogramDelta::diff(prev_wait_hist_, cur_wait);
        }
        if (cfg_.engine.valid() && cfg_.use_engine_exec_latency) {
            const auto el = cfg_.engine.exec_latency();
            if (!el) {
                return el.error();
            }
            cur_exec = *el;
            const HistogramDelta exec_delta =
                HistogramDelta::diff(prev_engine_exec_hist_, cur_exec);
            sig_delta = cfg_.include_wait_latency
                            ? HistogramDelta::combine(sig_delta, exec_delta)
                            : exec_delta;
        }

        const uint64_t d_overload = detail::sat_sub_u64(gs.total_overloaded, prev_overloaded_);
        const uint64_t d_expired =
            detail::sat_sub_u64(gs.total_deadline_expired, prev_deadline_expired_);

        if (cfg_.include_wait_latency) {
            prev_wait_hist_ = cur_wait;
        }
        if (cfg_.engine.valid() && cfg_.use_engine_exec_latency) {
            prev_engine_exec_hist_ = cur_exec;
        }
        prev_overloaded_ = gs.total_overloaded;
        prev_deadline_expired_ = gs.total_deadline_expired;
        last_step_ns_ = now_ns;
        has_stepped_ = true;

        const uint64_t cur_budget_u =
            (gs.total_bytes > 0) ? static_cast<uint64_t>(gs.total_bytes)
                                 : static_cast<uint64_t>(cfg_.min_budget_bytes);
        const double inflight_bytes =
            static_cast<double>(gs.used_bytes > 0 ? gs.used_bytes : 0) +
            static_cast<double>(gs.queued_bytes > 0 ? gs.queued_bytes : 0);
        const double util =
            (gs.total_bytes > 0) ? (inflight_bytes / static_cast<double>(gs.total_bytes)) : 0.0;
        const double obs_us = extract_latency_signal(sig_delta, cfg_.signal);

        PolicySample ps{};
        ps.observed_latency_us = obs_us;
        ps.sample_count = sig_delta.count;
        ps.utilization = util;
        ps.delta_overloaded = d_overload;
        ps.delta_deadline_expired = d_expired;
        ps.current_limit = cur_budget_u;
        ps.min_limit = static_cast<uint64_t>(cfg_.min_budget_bytes);
        ps.max_limit = static_cast<uint64_t>(cfg_.max_budget_bytes);

        const uint64_t raw_next = detail::clamp_u64(
            policy_.compute(ps),
            static_cast<uint64_t>(cfg_.min_budget_bytes),
            static_cast<uint64_t>(cfg_.max_budget_bytes));
        const int64_t new_budget = detail::clamp_i64(
            static_cast<int64_t>(raw_next), cfg_.min_budget_bytes, cfg_.max_budget_bytes);

        const uint64_t raw_reserve = detail::mul_ratio_floor_sat(
            static_cast<uint64_t>(new_budget),
            static_cast<uint64_t>(cfg_.fast_reserve_num),
            static_cast<uint64_t>(cfg_.fast_reserve_den));
        int64_t new_reserve = (raw_reserve > static_cast<uint64_t>(new_budget))
                                  ? new_budget
                                  : static_cast<int64_t>(raw_reserve);

        AdaptiveGateStep out{};
        out.prev_budget_bytes = gs.total_bytes;
        out.new_budget_bytes = new_budget;
        out.new_fast_reserve_bytes = new_reserve;
        out.observed_latency_us = obs_us;
        out.delta_samples = sig_delta.count;
        out.delta_overloaded = d_overload;
        out.delta_deadline_expired = d_expired;

        if (new_budget != gs.total_bytes || new_reserve != gs.fast_reserve_bytes) {
            const auto set_st = gate_.set_budget(new_budget, new_reserve);
            if (!set_st) {
                return set_st.error();
            }
            out.applied = true;
            ++stats_.total_applied;
            if (new_budget > gs.total_bytes) {
                ++stats_.total_increases;
            } else if (new_budget < gs.total_bytes) {
                ++stats_.total_decreases;
            }
        }
        ++stats_.total_steps;
        stats_.prev_limit = (gs.total_bytes > 0) ? static_cast<uint64_t>(gs.total_bytes) : 0u;
        stats_.current_limit = static_cast<uint64_t>(new_budget);
        stats_.min_limit = static_cast<uint64_t>(cfg_.min_budget_bytes);
        stats_.max_limit = static_cast<uint64_t>(cfg_.max_budget_bytes);
        stats_.fast_reserve = static_cast<uint64_t>(new_reserve);
        stats_.observed_latency_us = obs_us;
        stats_.delta_samples = sig_delta.count;
        stats_.delta_overloaded = d_overload;
        stats_.delta_deadline_expired = d_expired;
        return out;
    }

    [[nodiscard]] sluice::cxx::Expected<AdaptiveGateStep, sluice::cxx::Error>
    step_now() noexcept {
        return step(detail::monotonic_now_ns());
    }

private:
    sluice::cxx::GateRef gate_{};
    AdaptiveGateConfig cfg_{};
    Policy policy_{};
    sluice::cxx::LatencyHist prev_wait_hist_{};
    sluice::cxx::LatencyHist prev_engine_exec_hist_{};
    uint64_t prev_overloaded_ = 0u;
    uint64_t prev_deadline_expired_ = 0u;
    uint64_t last_step_ns_ = 0u;
    AdaptiveControllerStats stats_{};
    bool has_stepped_ = false;
    bool valid_ = false;
};

} // namespace control
} // namespace sluice

#endif // SLUICE_CONTROL_ADAPTIVE_HPP
