#ifndef SLUICE_TELEMETRY_MODULE_SNAPSHOTS_HPP
#define SLUICE_TELEMETRY_MODULE_SNAPSHOTS_HPP

#include <cmath>
#include <cstdint>
#include <limits>
#include <type_traits>
#include <utility>

namespace sluice {
namespace telemetry {

namespace detail {

inline int64_t clamp_u64_to_i64(uint64_t v) noexcept {
    constexpr uint64_t kMaxI64 = static_cast<uint64_t>((std::numeric_limits<int64_t>::max)());
    return (v >= kMaxI64) ? (std::numeric_limits<int64_t>::max)() : static_cast<int64_t>(v);
}

inline int64_t rounded_nonnegative_i64(double v) noexcept {
    if (!std::isfinite(v) || !(v > 0.0)) {
        return 0;
    }
    // Largest IEEE-754 double strictly below 2^63 (0x1p63) is 2^63 - 1024 = 9223372036854774784.0.
    // Clamping at or above this threshold guarantees (v + 0.5) < 2^63 with zero float-to-int UB.
    if (v >= 9223372036854774784.0) {
        return (std::numeric_limits<int64_t>::max)();
    }
    const double rounded = v + 0.5;
    if (!(rounded < 9223372036854775808.0)) {
        return (std::numeric_limits<int64_t>::max)();
    }
    return static_cast<int64_t>(rounded);
}

inline int64_t us_to_nonnegative_ns_i64(double us) noexcept {
    if (!std::isfinite(us) || !(us > 0.0)) {
        return 0;
    }
    if (us >= 9223372036854774.0) {
        return (std::numeric_limits<int64_t>::max)();
    }
    return rounded_nonnegative_i64(us * 1000.0);
}

} // namespace detail

// Plain POD snapshots decoupling Sluice::telemetry from optional runtime modules
// (Sluice::micro, Sluice::net, Sluice::control). Zero header or link dependencies on those modules.

struct MicroPoolSnapshot {
    uint32_t worker_count = 0u;
    uint32_t deque_capacity = 0u;
    uint32_t inbox_capacity = 0u;
    uint32_t parked_workers = 0u;
    uint32_t active_searchers = 0u;
    bool closing = false;
    uint64_t tasks_executed = 0u;
    uint64_t steals_succeeded = 0u;
    uint64_t lifo_hits = 0u;
    uint64_t parks = 0u;
    uint64_t wakeups = 0u;
    uint64_t tasks_pushed = 0u;
    uint64_t batch_posts = 0u;
    uint64_t post_overloaded = 0u;
    uint64_t external_help_executed = 0u;
};

struct ShardedByteCacheSnapshot {
    uint32_t shard_count = 0u;
    int64_t total_backing_bytes = 0;
    int64_t total_cached_idle = 0;
    uint64_t active_direct_leases = 0u;
    uint64_t fast_hits = 0u;
    uint64_t core_refills = 0u;
    uint64_t core_shrinks = 0u;
    uint64_t core_bypasses = 0u;
    uint64_t peer_reclaims = 0u;
    uint64_t remote_returns = 0u;
    uint64_t refill_fallbacks = 0u;
};

struct NetLoopSnapshot {
    uint32_t slot_capacity = 0u;
    uint32_t active_fds = 0u;
    uint32_t active_ops = 0u;
    uint32_t inflight_external_refs = 0u;
    uint64_t kevent_polls = 0u;
    uint64_t kevent_events_dispatched = 0u;
    uint64_t wake_triggers = 0u;
    uint64_t wake_events_received = 0u;
    uint64_t bytes_read = 0u;
    uint64_t bytes_written = 0u;
    uint64_t read_throttles = 0u;
    uint64_t read_resumes = 0u;
    uint64_t ops_cancelled = 0u;
    uint64_t stale_event_drops = 0u;
    uint64_t cq_events_drained = 0u;
    uint64_t resume_nodes_drained = 0u;
};

struct CircuitBreakerSnapshot {
    uint8_t state = 0u; // 0=closed, 1=open, 2=half_open
    uint32_t half_open_inflight = 0u;
    uint64_t open_gen = 0u;
    uint64_t transitions_to_open = 0u;
    uint64_t transitions_to_closed = 0u;
    uint64_t rejected_open = 0u;
    uint64_t rejected_half_open_full = 0u;
    uint64_t probes_succeeded = 0u;
    uint64_t probes_failed = 0u;
    uint64_t probes_aborted = 0u;
};

struct RetryBudgetSnapshot {
    uint64_t tokens = 0u;
    uint64_t deposits = 0u;
    uint64_t retries_allowed_budget = 0u;
    uint64_t retries_allowed_floor = 0u;
    uint64_t retries_rejected = 0u;
};

struct GcraRateLimiterSnapshot {
    uint64_t rate_units = 0u;
    uint64_t period_ns = 0u;
    uint64_t burst_units = 0u;
    uint64_t emission_interval_ns = 0u;
    uint64_t burst_tolerance_ns = 0u;
    uint64_t tat_ns = 0u;
    uint64_t debt_ns = 0u;
    uint64_t remaining_burst_units = 0u;
};

struct AdaptiveControllerSnapshot {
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

namespace snapshot_detail {

#define SLUICE_TELEMETRY_HAS_FIELD(TraitName, FieldName)                                     \
    template <typename T, typename = void>                                                   \
    struct TraitName : std::false_type {};                                                   \
    template <typename T>                                                                    \
    struct TraitName<T, std::void_t<decltype(std::declval<const T&>().FieldName)>>           \
        : std::true_type {}

SLUICE_TELEMETRY_HAS_FIELD(has_tasks_pushed, tasks_pushed);
SLUICE_TELEMETRY_HAS_FIELD(has_batch_posts, batch_posts);
SLUICE_TELEMETRY_HAS_FIELD(has_post_overloaded, post_overloaded);
SLUICE_TELEMETRY_HAS_FIELD(has_external_help_executed, external_help_executed);
SLUICE_TELEMETRY_HAS_FIELD(has_refill_fallbacks, refill_fallbacks);

SLUICE_TELEMETRY_HAS_FIELD(has_slot_capacity, slot_capacity);
SLUICE_TELEMETRY_HAS_FIELD(has_inflight_external_refs, inflight_external_refs);
SLUICE_TELEMETRY_HAS_FIELD(has_kevent_events_dispatched, kevent_events_dispatched);
SLUICE_TELEMETRY_HAS_FIELD(has_wake_triggers, wake_triggers);
SLUICE_TELEMETRY_HAS_FIELD(has_wake_events_received, wake_events_received);
SLUICE_TELEMETRY_HAS_FIELD(has_bytes_read, bytes_read);
SLUICE_TELEMETRY_HAS_FIELD(has_bytes_written, bytes_written);
SLUICE_TELEMETRY_HAS_FIELD(has_read_throttles, read_throttles);
SLUICE_TELEMETRY_HAS_FIELD(has_read_resumes, read_resumes);
SLUICE_TELEMETRY_HAS_FIELD(has_ops_cancelled, ops_cancelled);
SLUICE_TELEMETRY_HAS_FIELD(has_stale_event_drops, stale_event_drops);
SLUICE_TELEMETRY_HAS_FIELD(has_cq_events_drained, cq_events_drained);
SLUICE_TELEMETRY_HAS_FIELD(has_resume_nodes_drained, resume_nodes_drained);

SLUICE_TELEMETRY_HAS_FIELD(has_half_open_inflight, half_open_inflight);
SLUICE_TELEMETRY_HAS_FIELD(has_open_gen, open_gen);
SLUICE_TELEMETRY_HAS_FIELD(has_transitions_to_open, transitions_to_open);
SLUICE_TELEMETRY_HAS_FIELD(has_transitions_to_closed, transitions_to_closed);
SLUICE_TELEMETRY_HAS_FIELD(has_rejected_open, rejected_open);
SLUICE_TELEMETRY_HAS_FIELD(has_rejected_half_open_full, rejected_half_open_full);
SLUICE_TELEMETRY_HAS_FIELD(has_probes_succeeded, probes_succeeded);
SLUICE_TELEMETRY_HAS_FIELD(has_probes_failed, probes_failed);
SLUICE_TELEMETRY_HAS_FIELD(has_probes_aborted, probes_aborted);

SLUICE_TELEMETRY_HAS_FIELD(has_deposits, deposits);
SLUICE_TELEMETRY_HAS_FIELD(has_retries_allowed_budget, retries_allowed_budget);
SLUICE_TELEMETRY_HAS_FIELD(has_retries_allowed_floor, retries_allowed_floor);
SLUICE_TELEMETRY_HAS_FIELD(has_retries_rejected, retries_rejected);

SLUICE_TELEMETRY_HAS_FIELD(has_period_ns, period_ns);
SLUICE_TELEMETRY_HAS_FIELD(has_burst_units, burst_units);
SLUICE_TELEMETRY_HAS_FIELD(has_emission_interval_ns, emission_interval_ns);
SLUICE_TELEMETRY_HAS_FIELD(has_burst_tolerance_ns, burst_tolerance_ns);
SLUICE_TELEMETRY_HAS_FIELD(has_tat_ns, tat_ns);
SLUICE_TELEMETRY_HAS_FIELD(has_debt_ns, debt_ns);
SLUICE_TELEMETRY_HAS_FIELD(has_remaining_burst_units, remaining_burst_units);

SLUICE_TELEMETRY_HAS_FIELD(has_current_limit, current_limit);
SLUICE_TELEMETRY_HAS_FIELD(has_new_limit, new_limit);
SLUICE_TELEMETRY_HAS_FIELD(has_new_budget_bytes, new_budget_bytes);
SLUICE_TELEMETRY_HAS_FIELD(has_prev_limit, prev_limit);
SLUICE_TELEMETRY_HAS_FIELD(has_prev_budget_bytes, prev_budget_bytes);
SLUICE_TELEMETRY_HAS_FIELD(has_min_limit, min_limit);
SLUICE_TELEMETRY_HAS_FIELD(has_max_limit, max_limit);
SLUICE_TELEMETRY_HAS_FIELD(has_fast_reserve, fast_reserve);
SLUICE_TELEMETRY_HAS_FIELD(has_new_fast_reserve, new_fast_reserve);
SLUICE_TELEMETRY_HAS_FIELD(has_new_fast_reserve_bytes, new_fast_reserve_bytes);
SLUICE_TELEMETRY_HAS_FIELD(has_observed_latency_us, observed_latency_us);
SLUICE_TELEMETRY_HAS_FIELD(has_delta_samples, delta_samples);
SLUICE_TELEMETRY_HAS_FIELD(has_delta_overloaded, delta_overloaded);
SLUICE_TELEMETRY_HAS_FIELD(has_delta_deadline_expired, delta_deadline_expired);
SLUICE_TELEMETRY_HAS_FIELD(has_total_steps, total_steps);
SLUICE_TELEMETRY_HAS_FIELD(has_total_applied, total_applied);
SLUICE_TELEMETRY_HAS_FIELD(has_total_increases, total_increases);
SLUICE_TELEMETRY_HAS_FIELD(has_total_decreases, total_decreases);
SLUICE_TELEMETRY_HAS_FIELD(has_total_throttled, total_throttled);

#undef SLUICE_TELEMETRY_HAS_FIELD

} // namespace snapshot_detail

// C++17 SFINAE duck-typed converters: accept POD snapshots directly, v0.11/v0.12/v0.13
// module stats structs, or custom user structs exposing matching fields.

template <typename StatsT>
inline MicroPoolSnapshot to_micro_pool_snapshot(const StatsT& s) noexcept {
    if constexpr (std::is_same_v<std::decay_t<StatsT>, MicroPoolSnapshot>) {
        return s;
    } else {
        MicroPoolSnapshot out{};
        out.worker_count = static_cast<uint32_t>(s.worker_count);
        out.deque_capacity = static_cast<uint32_t>(s.deque_capacity);
        out.inbox_capacity = static_cast<uint32_t>(s.inbox_capacity);
        out.parked_workers = static_cast<uint32_t>(s.parked_workers);
        out.active_searchers = static_cast<uint32_t>(s.active_searchers);
        out.closing = static_cast<bool>(s.closing);
        out.tasks_executed = static_cast<uint64_t>(s.tasks_executed);
        out.steals_succeeded = static_cast<uint64_t>(s.steals_succeeded);
        out.lifo_hits = static_cast<uint64_t>(s.lifo_hits);
        out.parks = static_cast<uint64_t>(s.parks);
        out.wakeups = static_cast<uint64_t>(s.wakeups);
        if constexpr (snapshot_detail::has_tasks_pushed<StatsT>::value) {
            out.tasks_pushed = static_cast<uint64_t>(s.tasks_pushed);
        }
        if constexpr (snapshot_detail::has_batch_posts<StatsT>::value) {
            out.batch_posts = static_cast<uint64_t>(s.batch_posts);
        }
        if constexpr (snapshot_detail::has_post_overloaded<StatsT>::value) {
            out.post_overloaded = static_cast<uint64_t>(s.post_overloaded);
        }
        if constexpr (snapshot_detail::has_external_help_executed<StatsT>::value) {
            out.external_help_executed = static_cast<uint64_t>(s.external_help_executed);
        }
        return out;
    }
}

template <typename StatsT>
inline ShardedByteCacheSnapshot to_sharded_byte_cache_snapshot(const StatsT& s) noexcept {
    if constexpr (std::is_same_v<std::decay_t<StatsT>, ShardedByteCacheSnapshot>) {
        return s;
    } else {
        ShardedByteCacheSnapshot out{};
        out.shard_count = static_cast<uint32_t>(s.shard_count);
        out.total_backing_bytes = static_cast<int64_t>(s.total_backing_bytes);
        out.total_cached_idle = static_cast<int64_t>(s.total_cached_idle);
        out.active_direct_leases = static_cast<uint64_t>(s.active_direct_leases);
        out.fast_hits = static_cast<uint64_t>(s.fast_hits);
        out.core_refills = static_cast<uint64_t>(s.core_refills);
        out.core_shrinks = static_cast<uint64_t>(s.core_shrinks);
        out.core_bypasses = static_cast<uint64_t>(s.core_bypasses);
        out.peer_reclaims = static_cast<uint64_t>(s.peer_reclaims);
        out.remote_returns = static_cast<uint64_t>(s.remote_returns);
        if constexpr (snapshot_detail::has_refill_fallbacks<StatsT>::value) {
            out.refill_fallbacks = static_cast<uint64_t>(s.refill_fallbacks);
        }
        return out;
    }
}

template <typename StatsT>
inline NetLoopSnapshot to_net_loop_snapshot(const StatsT& s) noexcept {
    if constexpr (std::is_same_v<std::decay_t<StatsT>, NetLoopSnapshot>) {
        return s;
    } else {
        NetLoopSnapshot out{};
        if constexpr (snapshot_detail::has_slot_capacity<StatsT>::value) {
            out.slot_capacity = static_cast<uint32_t>(s.slot_capacity);
        }
        out.active_fds = static_cast<uint32_t>(s.active_fds);
        out.active_ops = static_cast<uint32_t>(s.active_ops);
        if constexpr (snapshot_detail::has_inflight_external_refs<StatsT>::value) {
            out.inflight_external_refs = static_cast<uint32_t>(s.inflight_external_refs);
        }
        out.kevent_polls = static_cast<uint64_t>(s.kevent_polls);
        if constexpr (snapshot_detail::has_kevent_events_dispatched<StatsT>::value) {
            out.kevent_events_dispatched = static_cast<uint64_t>(s.kevent_events_dispatched);
        }
        if constexpr (snapshot_detail::has_wake_triggers<StatsT>::value) {
            out.wake_triggers = static_cast<uint64_t>(s.wake_triggers);
        }
        if constexpr (snapshot_detail::has_wake_events_received<StatsT>::value) {
            out.wake_events_received = static_cast<uint64_t>(s.wake_events_received);
        }
        if constexpr (snapshot_detail::has_bytes_read<StatsT>::value) {
            out.bytes_read = static_cast<uint64_t>(s.bytes_read);
        }
        if constexpr (snapshot_detail::has_bytes_written<StatsT>::value) {
            out.bytes_written = static_cast<uint64_t>(s.bytes_written);
        }
        if constexpr (snapshot_detail::has_read_throttles<StatsT>::value) {
            out.read_throttles = static_cast<uint64_t>(s.read_throttles);
        }
        if constexpr (snapshot_detail::has_read_resumes<StatsT>::value) {
            out.read_resumes = static_cast<uint64_t>(s.read_resumes);
        }
        if constexpr (snapshot_detail::has_ops_cancelled<StatsT>::value) {
            out.ops_cancelled = static_cast<uint64_t>(s.ops_cancelled);
        }
        if constexpr (snapshot_detail::has_stale_event_drops<StatsT>::value) {
            out.stale_event_drops = static_cast<uint64_t>(s.stale_event_drops);
        }
        if constexpr (snapshot_detail::has_cq_events_drained<StatsT>::value) {
            out.cq_events_drained = static_cast<uint64_t>(s.cq_events_drained);
        }
        if constexpr (snapshot_detail::has_resume_nodes_drained<StatsT>::value) {
            out.resume_nodes_drained = static_cast<uint64_t>(s.resume_nodes_drained);
        }
        return out;
    }
}

template <typename StatsT>
inline CircuitBreakerSnapshot to_circuit_breaker_snapshot(const StatsT& s) noexcept {
    if constexpr (std::is_same_v<std::decay_t<StatsT>, CircuitBreakerSnapshot>) {
        return s;
    } else {
        CircuitBreakerSnapshot out{};
        out.state = static_cast<uint8_t>(s.state);
        if constexpr (snapshot_detail::has_half_open_inflight<StatsT>::value) {
            out.half_open_inflight = static_cast<uint32_t>(s.half_open_inflight);
        }
        if constexpr (snapshot_detail::has_open_gen<StatsT>::value) {
            out.open_gen = static_cast<uint64_t>(s.open_gen);
        }
        if constexpr (snapshot_detail::has_transitions_to_open<StatsT>::value) {
            out.transitions_to_open = static_cast<uint64_t>(s.transitions_to_open);
        }
        if constexpr (snapshot_detail::has_transitions_to_closed<StatsT>::value) {
            out.transitions_to_closed = static_cast<uint64_t>(s.transitions_to_closed);
        }
        if constexpr (snapshot_detail::has_rejected_open<StatsT>::value) {
            out.rejected_open = static_cast<uint64_t>(s.rejected_open);
        }
        if constexpr (snapshot_detail::has_rejected_half_open_full<StatsT>::value) {
            out.rejected_half_open_full = static_cast<uint64_t>(s.rejected_half_open_full);
        }
        if constexpr (snapshot_detail::has_probes_succeeded<StatsT>::value) {
            out.probes_succeeded = static_cast<uint64_t>(s.probes_succeeded);
        }
        if constexpr (snapshot_detail::has_probes_failed<StatsT>::value) {
            out.probes_failed = static_cast<uint64_t>(s.probes_failed);
        }
        if constexpr (snapshot_detail::has_probes_aborted<StatsT>::value) {
            out.probes_aborted = static_cast<uint64_t>(s.probes_aborted);
        }
        return out;
    }
}

template <typename StatsT>
inline RetryBudgetSnapshot to_retry_budget_snapshot(const StatsT& s) noexcept {
    if constexpr (std::is_same_v<std::decay_t<StatsT>, RetryBudgetSnapshot>) {
        return s;
    } else {
        RetryBudgetSnapshot out{};
        out.tokens = static_cast<uint64_t>(s.tokens);
        if constexpr (snapshot_detail::has_deposits<StatsT>::value) {
            out.deposits = static_cast<uint64_t>(s.deposits);
        }
        if constexpr (snapshot_detail::has_retries_allowed_budget<StatsT>::value) {
            out.retries_allowed_budget = static_cast<uint64_t>(s.retries_allowed_budget);
        }
        if constexpr (snapshot_detail::has_retries_allowed_floor<StatsT>::value) {
            out.retries_allowed_floor = static_cast<uint64_t>(s.retries_allowed_floor);
        }
        if constexpr (snapshot_detail::has_retries_rejected<StatsT>::value) {
            out.retries_rejected = static_cast<uint64_t>(s.retries_rejected);
        }
        return out;
    }
}

template <typename StatsT>
inline GcraRateLimiterSnapshot to_gcra_rate_limiter_snapshot(const StatsT& s) noexcept {
    if constexpr (std::is_same_v<std::decay_t<StatsT>, GcraRateLimiterSnapshot>) {
        return s;
    } else {
        GcraRateLimiterSnapshot out{};
        out.rate_units = static_cast<uint64_t>(s.rate_units);
        if constexpr (snapshot_detail::has_period_ns<StatsT>::value) {
            out.period_ns = static_cast<uint64_t>(s.period_ns);
        }
        if constexpr (snapshot_detail::has_burst_units<StatsT>::value) {
            out.burst_units = static_cast<uint64_t>(s.burst_units);
        }
        if constexpr (snapshot_detail::has_emission_interval_ns<StatsT>::value) {
            out.emission_interval_ns = static_cast<uint64_t>(s.emission_interval_ns);
        }
        if constexpr (snapshot_detail::has_burst_tolerance_ns<StatsT>::value) {
            out.burst_tolerance_ns = static_cast<uint64_t>(s.burst_tolerance_ns);
        }
        if constexpr (snapshot_detail::has_tat_ns<StatsT>::value) {
            out.tat_ns = static_cast<uint64_t>(s.tat_ns);
        }
        if constexpr (snapshot_detail::has_debt_ns<StatsT>::value) {
            out.debt_ns = static_cast<uint64_t>(s.debt_ns);
        }
        if constexpr (snapshot_detail::has_remaining_burst_units<StatsT>::value) {
            out.remaining_burst_units = static_cast<uint64_t>(s.remaining_burst_units);
        }
        return out;
    }
}

template <typename StatsT>
inline AdaptiveControllerSnapshot to_adaptive_controller_snapshot(const StatsT& s) noexcept {
    if constexpr (std::is_same_v<std::decay_t<StatsT>, AdaptiveControllerSnapshot>) {
        return s;
    } else {
        AdaptiveControllerSnapshot out{};
        if constexpr (snapshot_detail::has_current_limit<StatsT>::value) {
            out.current_limit = static_cast<uint64_t>(s.current_limit);
        } else if constexpr (snapshot_detail::has_new_limit<StatsT>::value) {
            out.current_limit = static_cast<uint64_t>(s.new_limit);
        } else if constexpr (snapshot_detail::has_new_budget_bytes<StatsT>::value) {
            out.current_limit = (s.new_budget_bytes > 0) ? static_cast<uint64_t>(s.new_budget_bytes) : 0u;
        }
        if constexpr (snapshot_detail::has_prev_limit<StatsT>::value) {
            out.prev_limit = static_cast<uint64_t>(s.prev_limit);
        } else if constexpr (snapshot_detail::has_prev_budget_bytes<StatsT>::value) {
            out.prev_limit = (s.prev_budget_bytes > 0) ? static_cast<uint64_t>(s.prev_budget_bytes) : 0u;
        }
        if constexpr (snapshot_detail::has_min_limit<StatsT>::value) {
            out.min_limit = static_cast<uint64_t>(s.min_limit);
        }
        if constexpr (snapshot_detail::has_max_limit<StatsT>::value) {
            out.max_limit = static_cast<uint64_t>(s.max_limit);
        }
        if constexpr (snapshot_detail::has_fast_reserve<StatsT>::value) {
            out.fast_reserve = static_cast<uint64_t>(s.fast_reserve);
        } else if constexpr (snapshot_detail::has_new_fast_reserve<StatsT>::value) {
            out.fast_reserve = static_cast<uint64_t>(s.new_fast_reserve);
        } else if constexpr (snapshot_detail::has_new_fast_reserve_bytes<StatsT>::value) {
            out.fast_reserve = (s.new_fast_reserve_bytes > 0)
                                   ? static_cast<uint64_t>(s.new_fast_reserve_bytes)
                                   : 0u;
        }
        if constexpr (snapshot_detail::has_observed_latency_us<StatsT>::value) {
            out.observed_latency_us = static_cast<double>(s.observed_latency_us);
        }
        if constexpr (snapshot_detail::has_delta_samples<StatsT>::value) {
            out.delta_samples = static_cast<uint64_t>(s.delta_samples);
        }
        if constexpr (snapshot_detail::has_delta_overloaded<StatsT>::value) {
            out.delta_overloaded = static_cast<uint64_t>(s.delta_overloaded);
        }
        if constexpr (snapshot_detail::has_delta_deadline_expired<StatsT>::value) {
            out.delta_deadline_expired = static_cast<uint64_t>(s.delta_deadline_expired);
        }
        if constexpr (snapshot_detail::has_total_steps<StatsT>::value) {
            out.total_steps = static_cast<uint64_t>(s.total_steps);
        }
        if constexpr (snapshot_detail::has_total_applied<StatsT>::value) {
            out.total_applied = static_cast<uint64_t>(s.total_applied);
        }
        if constexpr (snapshot_detail::has_total_increases<StatsT>::value) {
            out.total_increases = static_cast<uint64_t>(s.total_increases);
        }
        if constexpr (snapshot_detail::has_total_decreases<StatsT>::value) {
            out.total_decreases = static_cast<uint64_t>(s.total_decreases);
        }
        if constexpr (snapshot_detail::has_total_throttled<StatsT>::value) {
            out.total_throttled = static_cast<uint64_t>(s.total_throttled);
        }
        return out;
    }
}

} // namespace telemetry
} // namespace sluice

#endif // SLUICE_TELEMETRY_MODULE_SNAPSHOTS_HPP
