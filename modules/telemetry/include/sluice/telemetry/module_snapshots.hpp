#ifndef SLUICE_TELEMETRY_MODULE_SNAPSHOTS_HPP
#define SLUICE_TELEMETRY_MODULE_SNAPSHOTS_HPP

#include <array>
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

struct WeightedFairQuotaSnapshot {
    uint64_t total_units_per_sec = 0u;
    uint64_t shared_burst_units = 0u;
    uint32_t registered_tenants = 0u;
    bool     work_conserving = true;
    uint64_t total_acquired_units = 0u;
    uint64_t total_borrowed_units = 0u;
    uint64_t total_rejected_requests = 0u;

    template <typename StatsT>
    static WeightedFairQuotaSnapshot from_stats(const StatsT& s) noexcept;
};

struct TenantConcurrencyQuotaSnapshot {
    bool     registered = false;
    uint64_t max_inflight = 0u;
    uint64_t max_bytes = 0u;
    uint64_t current_inflight = 0u;
    uint64_t current_bytes = 0u;
    uint64_t rejected_requests = 0u;

    template <typename StatsT>
    static TenantConcurrencyQuotaSnapshot from_stats(const StatsT& s) noexcept;
};

struct PriorityLoadShedderSnapshot {
    uint64_t total_dequeued = 0u;
    uint64_t total_accepted = 0u;
    uint64_t total_shed = 0u;
    uint64_t total_prefer_lifo = 0u;
    std::array<uint64_t, 8> shed_by_level{};

    template <typename StatsT>
    static PriorityLoadShedderSnapshot from_stats(const StatsT& s) noexcept;
};

struct CommitterIngressSnapshot {
    uint32_t slow_budget_scale_permille = 1000u;
    uint64_t recommended_fast_reserve_bytes = 0u;
    bool     hol_stalled = false;
    uint64_t stall_ns = 0u;
    uint32_t window_occupancy_permille = 0u;

    template <typename StatsT>
    static CommitterIngressSnapshot from_stats(const StatsT& s) noexcept;
};

struct ShmSlabPoolSnapshot {
    uint32_t pool_id = 0u;
    uint32_t slot_bytes = 0u;
    uint32_t slot_count = 0u;
    uint32_t active_slots = 0u;
    uint64_t epoch = 0u;
    uint64_t alloc_count = 0u;
    uint64_t release_count = 0u;
    uint64_t reclaim_count = 0u;

    template <typename StatsT>
    static ShmSlabPoolSnapshot from_stats(const StatsT& s) noexcept;
};

struct TaskGroupSnapshot {
    uint32_t group_id = 0u;
    uint32_t active_tasks = 0u;
    uint64_t completed_tasks = 0u;
    uint64_t cancelled_tasks = 0u;
    bool     cancelled = false;
    bool     has_error = false;

    template <typename StatsT>
    static TaskGroupSnapshot from_stats(const StatsT& s) noexcept;
};

struct CodelShedderSnapshot {
    bool     dropping = false;
    uint32_t drop_count = 0u;
    uint64_t min_sojourn_ns = 0u;
    uint64_t total_dequeued = 0u;
    uint64_t total_accepted = 0u;
    uint64_t total_shed = 0u;
    uint64_t total_lifo_preferred = 0u;
    uint64_t drop_transitions = 0u;

    template <typename StatsT>
    static CodelShedderSnapshot from_stats(const StatsT& s) noexcept;
};

struct HedgeControllerSnapshot {
    uint64_t primary_recorded = 0u;
    uint64_t hedges_allowed = 0u;
    uint64_t hedges_rejected = 0u;
    uint64_t tokens_available = 0u;
    uint64_t active_window_hedges = 0u;

    template <typename StatsT>
    static HedgeControllerSnapshot from_stats(const StatsT& s) noexcept;
};

struct IpcRingSnapshot {
    uint64_t data_capacity = 0u;
    uint64_t write_pos = 0u;
    uint64_t read_pos = 0u;
    uint64_t used_bytes = 0u;
    uint64_t frames_committed = 0u;
    uint64_t bytes_committed = 0u;
    uint64_t frames_consumed = 0u;
    uint64_t bytes_consumed = 0u;
    uint64_t epoch = 0u;
    bool     producer_closed = false;
    bool     consumer_closed = false;

    template <typename StatsT>
    static IpcRingSnapshot from_stats(const StatsT& s) noexcept;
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

// CodelShedder stats traits (zero-coupling duck typing)
SLUICE_TELEMETRY_HAS_FIELD(has_dropping, dropping);
SLUICE_TELEMETRY_HAS_FIELD(has_drop_count, drop_count);
SLUICE_TELEMETRY_HAS_FIELD(has_min_sojourn_ns, min_sojourn_ns);
SLUICE_TELEMETRY_HAS_FIELD(has_total_dequeued, total_dequeued);
SLUICE_TELEMETRY_HAS_FIELD(has_dequeued, dequeued);
SLUICE_TELEMETRY_HAS_FIELD(has_total_accepted, total_accepted);
SLUICE_TELEMETRY_HAS_FIELD(has_accepted, accepted);
SLUICE_TELEMETRY_HAS_FIELD(has_total_shed, total_shed);
SLUICE_TELEMETRY_HAS_FIELD(has_shed, shed);
SLUICE_TELEMETRY_HAS_FIELD(has_total_dropped, total_dropped);
SLUICE_TELEMETRY_HAS_FIELD(has_total_lifo_preferred, total_lifo_preferred);
SLUICE_TELEMETRY_HAS_FIELD(has_total_prefer_lifo, total_prefer_lifo);
SLUICE_TELEMETRY_HAS_FIELD(has_lifo_preferred, lifo_preferred);
SLUICE_TELEMETRY_HAS_FIELD(has_drop_transitions, drop_transitions);
SLUICE_TELEMETRY_HAS_FIELD(has_drop_state_entries, drop_state_entries);

// HedgeController stats traits
SLUICE_TELEMETRY_HAS_FIELD(has_primary_recorded, primary_recorded);
SLUICE_TELEMETRY_HAS_FIELD(has_total_primaries, total_primaries);
SLUICE_TELEMETRY_HAS_FIELD(has_primaries, primaries);
SLUICE_TELEMETRY_HAS_FIELD(has_hedges_allowed, hedges_allowed);
SLUICE_TELEMETRY_HAS_FIELD(has_total_hedges_allowed, total_hedges_allowed);
SLUICE_TELEMETRY_HAS_FIELD(has_hedges_allowed_budget, hedges_allowed_budget);
SLUICE_TELEMETRY_HAS_FIELD(has_hedges_allowed_floor, hedges_allowed_floor);
SLUICE_TELEMETRY_HAS_FIELD(has_hedges_rejected, hedges_rejected);
SLUICE_TELEMETRY_HAS_FIELD(has_total_hedges_rejected, total_hedges_rejected);
SLUICE_TELEMETRY_HAS_FIELD(has_tokens_available, tokens_available);
SLUICE_TELEMETRY_HAS_FIELD(has_current_tokens, current_tokens);
SLUICE_TELEMETRY_HAS_FIELD(has_tokens, tokens);
SLUICE_TELEMETRY_HAS_FIELD(has_active_window_hedges, active_window_hedges);

// IpcRing (ShmRing::Stats / IpcStats) traits
SLUICE_TELEMETRY_HAS_FIELD(has_data_capacity, data_capacity);
SLUICE_TELEMETRY_HAS_FIELD(has_write_pos, write_pos);
SLUICE_TELEMETRY_HAS_FIELD(has_read_pos, read_pos);
SLUICE_TELEMETRY_HAS_FIELD(has_used_bytes, used_bytes);
SLUICE_TELEMETRY_HAS_FIELD(has_frames_committed, frames_committed);
SLUICE_TELEMETRY_HAS_FIELD(has_bytes_committed, bytes_committed);
SLUICE_TELEMETRY_HAS_FIELD(has_frames_consumed, frames_consumed);
SLUICE_TELEMETRY_HAS_FIELD(has_bytes_consumed, bytes_consumed);
SLUICE_TELEMETRY_HAS_FIELD(has_epoch, epoch);
SLUICE_TELEMETRY_HAS_FIELD(has_producer_closed, producer_closed);
SLUICE_TELEMETRY_HAS_FIELD(has_consumer_closed, consumer_closed);

// WeightedFairQuota stats traits
SLUICE_TELEMETRY_HAS_FIELD(has_total_units_per_sec, total_units_per_sec);
SLUICE_TELEMETRY_HAS_FIELD(has_shared_burst_units, shared_burst_units);
SLUICE_TELEMETRY_HAS_FIELD(has_registered_tenants, registered_tenants);
SLUICE_TELEMETRY_HAS_FIELD(has_work_conserving, work_conserving);
SLUICE_TELEMETRY_HAS_FIELD(has_total_acquired_units, total_acquired_units);
SLUICE_TELEMETRY_HAS_FIELD(has_total_borrowed_units, total_borrowed_units);
SLUICE_TELEMETRY_HAS_FIELD(has_total_rejected_requests, total_rejected_requests);

// TenantConcurrencyQuota stats traits
SLUICE_TELEMETRY_HAS_FIELD(has_registered, registered);
SLUICE_TELEMETRY_HAS_FIELD(has_max_inflight, max_inflight);
SLUICE_TELEMETRY_HAS_FIELD(has_max_bytes, max_bytes);
SLUICE_TELEMETRY_HAS_FIELD(has_current_inflight, current_inflight);
SLUICE_TELEMETRY_HAS_FIELD(has_current_bytes, current_bytes);
SLUICE_TELEMETRY_HAS_FIELD(has_rejected_requests, rejected_requests);

// PriorityLoadShedder stats traits
SLUICE_TELEMETRY_HAS_FIELD(has_shed_by_level, shed_by_level);

// CommitterIngress stats traits
SLUICE_TELEMETRY_HAS_FIELD(has_slow_budget_scale_permille, slow_budget_scale_permille);
SLUICE_TELEMETRY_HAS_FIELD(has_recommended_fast_reserve_bytes, recommended_fast_reserve_bytes);
SLUICE_TELEMETRY_HAS_FIELD(has_hol_stalled, hol_stalled);
SLUICE_TELEMETRY_HAS_FIELD(has_stall_ns, stall_ns);
SLUICE_TELEMETRY_HAS_FIELD(has_window_occupancy_permille, window_occupancy_permille);

// ShmSlabPool stats traits
SLUICE_TELEMETRY_HAS_FIELD(has_pool_id, pool_id);
SLUICE_TELEMETRY_HAS_FIELD(has_slot_bytes, slot_bytes);
SLUICE_TELEMETRY_HAS_FIELD(has_slot_count, slot_count);
SLUICE_TELEMETRY_HAS_FIELD(has_active_slots, active_slots);
SLUICE_TELEMETRY_HAS_FIELD(has_alloc_count, alloc_count);
SLUICE_TELEMETRY_HAS_FIELD(has_release_count, release_count);
SLUICE_TELEMETRY_HAS_FIELD(has_reclaim_count, reclaim_count);

// TaskGroup stats traits (handles TaskGroupSnapshot, duck-typed structs, and slc_group_stats_t)
SLUICE_TELEMETRY_HAS_FIELD(has_group_id, group_id);
SLUICE_TELEMETRY_HAS_FIELD(has_active_tasks, active_tasks);
SLUICE_TELEMETRY_HAS_FIELD(has_active_tickets, active_tickets);
SLUICE_TELEMETRY_HAS_FIELD(has_completed_tasks, completed_tasks);
SLUICE_TELEMETRY_HAS_FIELD(has_cancelled_tasks, cancelled_tasks);
SLUICE_TELEMETRY_HAS_FIELD(has_skipped_cancelled_tasks, skipped_cancelled_tasks);
SLUICE_TELEMETRY_HAS_FIELD(has_cancelled, cancelled);
SLUICE_TELEMETRY_HAS_FIELD(has_cancel_active, cancel_active);
SLUICE_TELEMETRY_HAS_FIELD(has_has_error, has_error);
SLUICE_TELEMETRY_HAS_FIELD(has_has_task_err, has_task_err);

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

template <typename StatsT>
inline CodelShedderSnapshot to_codel_shedder_snapshot(const StatsT& s) noexcept {
    if constexpr (std::is_same_v<std::decay_t<StatsT>, CodelShedderSnapshot>) {
        return s;
    } else {
        CodelShedderSnapshot out{};
        if constexpr (snapshot_detail::has_dropping<StatsT>::value) {
            out.dropping = static_cast<bool>(s.dropping);
        }
        if constexpr (snapshot_detail::has_drop_count<StatsT>::value) {
            out.drop_count = static_cast<uint32_t>(s.drop_count);
        }
        if constexpr (snapshot_detail::has_min_sojourn_ns<StatsT>::value) {
            out.min_sojourn_ns = static_cast<uint64_t>(s.min_sojourn_ns);
        }
        if constexpr (snapshot_detail::has_total_dequeued<StatsT>::value) {
            out.total_dequeued = static_cast<uint64_t>(s.total_dequeued);
        } else if constexpr (snapshot_detail::has_dequeued<StatsT>::value) {
            out.total_dequeued = static_cast<uint64_t>(s.dequeued);
        }
        if constexpr (snapshot_detail::has_total_accepted<StatsT>::value) {
            out.total_accepted = static_cast<uint64_t>(s.total_accepted);
        } else if constexpr (snapshot_detail::has_accepted<StatsT>::value) {
            out.total_accepted = static_cast<uint64_t>(s.accepted);
        }
        if constexpr (snapshot_detail::has_total_shed<StatsT>::value) {
            out.total_shed = static_cast<uint64_t>(s.total_shed);
        } else if constexpr (snapshot_detail::has_shed<StatsT>::value) {
            out.total_shed = static_cast<uint64_t>(s.shed);
        } else if constexpr (snapshot_detail::has_total_dropped<StatsT>::value) {
            out.total_shed = static_cast<uint64_t>(s.total_dropped);
        }
        if constexpr (snapshot_detail::has_total_lifo_preferred<StatsT>::value) {
            out.total_lifo_preferred = static_cast<uint64_t>(s.total_lifo_preferred);
        } else if constexpr (snapshot_detail::has_total_prefer_lifo<StatsT>::value) {
            out.total_lifo_preferred = static_cast<uint64_t>(s.total_prefer_lifo);
        } else if constexpr (snapshot_detail::has_lifo_preferred<StatsT>::value) {
            out.total_lifo_preferred = static_cast<uint64_t>(s.lifo_preferred);
        }
        if constexpr (snapshot_detail::has_drop_transitions<StatsT>::value) {
            out.drop_transitions = static_cast<uint64_t>(s.drop_transitions);
        } else if constexpr (snapshot_detail::has_drop_state_entries<StatsT>::value) {
            out.drop_transitions = static_cast<uint64_t>(s.drop_state_entries);
        }
        return out;
    }
}

template <typename StatsT>
inline HedgeControllerSnapshot to_hedge_controller_snapshot(const StatsT& s) noexcept {
    if constexpr (std::is_same_v<std::decay_t<StatsT>, HedgeControllerSnapshot>) {
        return s;
    } else {
        HedgeControllerSnapshot out{};
        if constexpr (snapshot_detail::has_primary_recorded<StatsT>::value) {
            out.primary_recorded = static_cast<uint64_t>(s.primary_recorded);
        } else if constexpr (snapshot_detail::has_total_primaries<StatsT>::value) {
            out.primary_recorded = static_cast<uint64_t>(s.total_primaries);
        } else if constexpr (snapshot_detail::has_primaries<StatsT>::value) {
            out.primary_recorded = static_cast<uint64_t>(s.primaries);
        }
        if constexpr (snapshot_detail::has_hedges_allowed<StatsT>::value) {
            out.hedges_allowed = static_cast<uint64_t>(s.hedges_allowed);
        } else if constexpr (snapshot_detail::has_total_hedges_allowed<StatsT>::value) {
            out.hedges_allowed = static_cast<uint64_t>(s.total_hedges_allowed);
        } else {
            uint64_t allowed = 0u;
            if constexpr (snapshot_detail::has_hedges_allowed_budget<StatsT>::value) {
                allowed += static_cast<uint64_t>(s.hedges_allowed_budget);
            }
            if constexpr (snapshot_detail::has_hedges_allowed_floor<StatsT>::value) {
                allowed += static_cast<uint64_t>(s.hedges_allowed_floor);
            }
            out.hedges_allowed = allowed;
        }
        if constexpr (snapshot_detail::has_hedges_rejected<StatsT>::value) {
            out.hedges_rejected = static_cast<uint64_t>(s.hedges_rejected);
        } else if constexpr (snapshot_detail::has_total_hedges_rejected<StatsT>::value) {
            out.hedges_rejected = static_cast<uint64_t>(s.total_hedges_rejected);
        }
        if constexpr (snapshot_detail::has_tokens_available<StatsT>::value) {
            out.tokens_available = static_cast<uint64_t>(s.tokens_available);
        } else if constexpr (snapshot_detail::has_current_tokens<StatsT>::value) {
            out.tokens_available = static_cast<uint64_t>(s.current_tokens);
        } else if constexpr (snapshot_detail::has_tokens<StatsT>::value) {
            out.tokens_available = static_cast<uint64_t>(s.tokens);
        }
        if constexpr (snapshot_detail::has_active_window_hedges<StatsT>::value) {
            out.active_window_hedges = static_cast<uint64_t>(s.active_window_hedges);
        }
        return out;
    }
}

template <typename StatsT>
inline IpcRingSnapshot to_ipc_ring_snapshot(const StatsT& s) noexcept {
    if constexpr (std::is_same_v<std::decay_t<StatsT>, IpcRingSnapshot>) {
        return s;
    } else {
        IpcRingSnapshot out{};
        if constexpr (snapshot_detail::has_data_capacity<StatsT>::value) {
            out.data_capacity = static_cast<uint64_t>(s.data_capacity);
        }
        if constexpr (snapshot_detail::has_write_pos<StatsT>::value) {
            out.write_pos = static_cast<uint64_t>(s.write_pos);
        }
        if constexpr (snapshot_detail::has_read_pos<StatsT>::value) {
            out.read_pos = static_cast<uint64_t>(s.read_pos);
        }
        if constexpr (snapshot_detail::has_used_bytes<StatsT>::value) {
            out.used_bytes = static_cast<uint64_t>(s.used_bytes);
        }
        if constexpr (snapshot_detail::has_frames_committed<StatsT>::value) {
            out.frames_committed = static_cast<uint64_t>(s.frames_committed);
        }
        if constexpr (snapshot_detail::has_bytes_committed<StatsT>::value) {
            out.bytes_committed = static_cast<uint64_t>(s.bytes_committed);
        }
        if constexpr (snapshot_detail::has_frames_consumed<StatsT>::value) {
            out.frames_consumed = static_cast<uint64_t>(s.frames_consumed);
        }
        if constexpr (snapshot_detail::has_bytes_consumed<StatsT>::value) {
            out.bytes_consumed = static_cast<uint64_t>(s.bytes_consumed);
        }
        if constexpr (snapshot_detail::has_epoch<StatsT>::value) {
            out.epoch = static_cast<uint64_t>(s.epoch);
        }
        if constexpr (snapshot_detail::has_producer_closed<StatsT>::value) {
            out.producer_closed = static_cast<bool>(s.producer_closed);
        }
        if constexpr (snapshot_detail::has_consumer_closed<StatsT>::value) {
            out.consumer_closed = static_cast<bool>(s.consumer_closed);
        }
        return out;
    }
}

template <typename StatsT>
inline CodelShedderSnapshot CodelShedderSnapshot::from_stats(const StatsT& s) noexcept {
    return to_codel_shedder_snapshot(s);
}

template <typename StatsT>
inline HedgeControllerSnapshot HedgeControllerSnapshot::from_stats(const StatsT& s) noexcept {
    return to_hedge_controller_snapshot(s);
}

template <typename StatsT>
inline IpcRingSnapshot IpcRingSnapshot::from_stats(const StatsT& s) noexcept {
    return to_ipc_ring_snapshot(s);
}

template <typename StatsT>
inline WeightedFairQuotaSnapshot to_weighted_fair_quota_snapshot(const StatsT& s) noexcept {
    if constexpr (std::is_same_v<std::decay_t<StatsT>, WeightedFairQuotaSnapshot>) {
        return s;
    } else {
        WeightedFairQuotaSnapshot out{};
        if constexpr (snapshot_detail::has_total_units_per_sec<StatsT>::value) {
            out.total_units_per_sec = static_cast<uint64_t>(s.total_units_per_sec);
        }
        if constexpr (snapshot_detail::has_shared_burst_units<StatsT>::value) {
            out.shared_burst_units = static_cast<uint64_t>(s.shared_burst_units);
        }
        if constexpr (snapshot_detail::has_registered_tenants<StatsT>::value) {
            out.registered_tenants = static_cast<uint32_t>(s.registered_tenants);
        }
        if constexpr (snapshot_detail::has_work_conserving<StatsT>::value) {
            out.work_conserving = static_cast<bool>(s.work_conserving);
        }
        if constexpr (snapshot_detail::has_total_acquired_units<StatsT>::value) {
            out.total_acquired_units = static_cast<uint64_t>(s.total_acquired_units);
        }
        if constexpr (snapshot_detail::has_total_borrowed_units<StatsT>::value) {
            out.total_borrowed_units = static_cast<uint64_t>(s.total_borrowed_units);
        }
        if constexpr (snapshot_detail::has_total_rejected_requests<StatsT>::value) {
            out.total_rejected_requests = static_cast<uint64_t>(s.total_rejected_requests);
        }
        return out;
    }
}

template <typename StatsT>
inline TenantConcurrencyQuotaSnapshot to_tenant_concurrency_quota_snapshot(const StatsT& s) noexcept {
    if constexpr (std::is_same_v<std::decay_t<StatsT>, TenantConcurrencyQuotaSnapshot>) {
        return s;
    } else {
        TenantConcurrencyQuotaSnapshot out{};
        if constexpr (snapshot_detail::has_registered<StatsT>::value) {
            out.registered = static_cast<bool>(s.registered);
        }
        if constexpr (snapshot_detail::has_max_inflight<StatsT>::value) {
            out.max_inflight = static_cast<uint64_t>(s.max_inflight);
        }
        if constexpr (snapshot_detail::has_max_bytes<StatsT>::value) {
            out.max_bytes = static_cast<uint64_t>(s.max_bytes);
        }
        if constexpr (snapshot_detail::has_current_inflight<StatsT>::value) {
            out.current_inflight = static_cast<uint64_t>(s.current_inflight);
        }
        if constexpr (snapshot_detail::has_current_bytes<StatsT>::value) {
            out.current_bytes = static_cast<uint64_t>(s.current_bytes);
        }
        if constexpr (snapshot_detail::has_rejected_requests<StatsT>::value) {
            out.rejected_requests = static_cast<uint64_t>(s.rejected_requests);
        }
        return out;
    }
}

template <typename StatsT>
inline PriorityLoadShedderSnapshot to_priority_load_shedder_snapshot(const StatsT& s) noexcept {
    if constexpr (std::is_same_v<std::decay_t<StatsT>, PriorityLoadShedderSnapshot>) {
        return s;
    } else {
        PriorityLoadShedderSnapshot out{};
        if constexpr (snapshot_detail::has_total_dequeued<StatsT>::value) {
            out.total_dequeued = static_cast<uint64_t>(s.total_dequeued);
        }
        if constexpr (snapshot_detail::has_total_accepted<StatsT>::value) {
            out.total_accepted = static_cast<uint64_t>(s.total_accepted);
        }
        if constexpr (snapshot_detail::has_total_shed<StatsT>::value) {
            out.total_shed = static_cast<uint64_t>(s.total_shed);
        }
        if constexpr (snapshot_detail::has_total_prefer_lifo<StatsT>::value) {
            out.total_prefer_lifo = static_cast<uint64_t>(s.total_prefer_lifo);
        } else if constexpr (snapshot_detail::has_total_lifo_preferred<StatsT>::value) {
            out.total_prefer_lifo = static_cast<uint64_t>(s.total_lifo_preferred);
        }
        if constexpr (snapshot_detail::has_shed_by_level<StatsT>::value) {
            for (std::size_t i = 0u; i < 8u; ++i) {
                out.shed_by_level[i] = static_cast<uint64_t>(s.shed_by_level[i]);
            }
        }
        return out;
    }
}

template <typename StatsT>
inline CommitterIngressSnapshot to_committer_ingress_snapshot(const StatsT& s) noexcept {
    if constexpr (std::is_same_v<std::decay_t<StatsT>, CommitterIngressSnapshot>) {
        return s;
    } else {
        CommitterIngressSnapshot out{};
        if constexpr (snapshot_detail::has_slow_budget_scale_permille<StatsT>::value) {
            out.slow_budget_scale_permille = static_cast<uint32_t>(s.slow_budget_scale_permille);
        }
        if constexpr (snapshot_detail::has_recommended_fast_reserve_bytes<StatsT>::value) {
            out.recommended_fast_reserve_bytes = static_cast<uint64_t>(s.recommended_fast_reserve_bytes);
        }
        if constexpr (snapshot_detail::has_hol_stalled<StatsT>::value) {
            out.hol_stalled = static_cast<bool>(s.hol_stalled);
        }
        if constexpr (snapshot_detail::has_stall_ns<StatsT>::value) {
            out.stall_ns = static_cast<uint64_t>(s.stall_ns);
        }
        if constexpr (snapshot_detail::has_window_occupancy_permille<StatsT>::value) {
            out.window_occupancy_permille = static_cast<uint32_t>(s.window_occupancy_permille);
        }
        return out;
    }
}

template <typename StatsT>
inline ShmSlabPoolSnapshot to_shm_slab_pool_snapshot(const StatsT& s) noexcept {
    if constexpr (std::is_same_v<std::decay_t<StatsT>, ShmSlabPoolSnapshot>) {
        return s;
    } else {
        ShmSlabPoolSnapshot out{};
        if constexpr (snapshot_detail::has_pool_id<StatsT>::value) {
            out.pool_id = static_cast<uint32_t>(s.pool_id);
        }
        if constexpr (snapshot_detail::has_slot_bytes<StatsT>::value) {
            out.slot_bytes = static_cast<uint32_t>(s.slot_bytes);
        }
        if constexpr (snapshot_detail::has_slot_count<StatsT>::value) {
            out.slot_count = static_cast<uint32_t>(s.slot_count);
        }
        if constexpr (snapshot_detail::has_active_slots<StatsT>::value) {
            out.active_slots = static_cast<uint32_t>(s.active_slots);
        }
        if constexpr (snapshot_detail::has_epoch<StatsT>::value) {
            out.epoch = static_cast<uint64_t>(s.epoch);
        }
        if constexpr (snapshot_detail::has_alloc_count<StatsT>::value) {
            out.alloc_count = static_cast<uint64_t>(s.alloc_count);
        }
        if constexpr (snapshot_detail::has_release_count<StatsT>::value) {
            out.release_count = static_cast<uint64_t>(s.release_count);
        }
        if constexpr (snapshot_detail::has_reclaim_count<StatsT>::value) {
            out.reclaim_count = static_cast<uint64_t>(s.reclaim_count);
        }
        return out;
    }
}

template <typename StatsT>
inline TaskGroupSnapshot to_task_group_snapshot(const StatsT& s) noexcept {
    if constexpr (std::is_same_v<std::decay_t<StatsT>, TaskGroupSnapshot>) {
        return s;
    } else {
        TaskGroupSnapshot out{};
        if constexpr (snapshot_detail::has_group_id<StatsT>::value) {
            out.group_id = static_cast<uint32_t>(s.group_id);
        }
        if constexpr (snapshot_detail::has_active_tasks<StatsT>::value) {
            out.active_tasks = static_cast<uint32_t>(s.active_tasks);
        } else if constexpr (snapshot_detail::has_active_tickets<StatsT>::value) {
            const uint64_t tickets = static_cast<uint64_t>(s.active_tickets);
            constexpr uint64_t kMaxU32 = static_cast<uint64_t>((std::numeric_limits<uint32_t>::max)());
            out.active_tasks = (tickets > kMaxU32)
                                   ? (std::numeric_limits<uint32_t>::max)()
                                   : static_cast<uint32_t>(tickets);
        }
        if constexpr (snapshot_detail::has_completed_tasks<StatsT>::value) {
            out.completed_tasks = static_cast<uint64_t>(s.completed_tasks);
        }
        if constexpr (snapshot_detail::has_cancelled_tasks<StatsT>::value) {
            out.cancelled_tasks = static_cast<uint64_t>(s.cancelled_tasks);
        } else if constexpr (snapshot_detail::has_skipped_cancelled_tasks<StatsT>::value) {
            out.cancelled_tasks = static_cast<uint64_t>(s.skipped_cancelled_tasks);
        }
        if constexpr (snapshot_detail::has_cancelled<StatsT>::value) {
            out.cancelled = static_cast<bool>(s.cancelled);
        } else if constexpr (snapshot_detail::has_cancel_active<StatsT>::value) {
            out.cancelled = static_cast<bool>(s.cancel_active);
        }
        if constexpr (snapshot_detail::has_has_error<StatsT>::value) {
            out.has_error = static_cast<bool>(s.has_error);
        } else if constexpr (snapshot_detail::has_has_task_err<StatsT>::value) {
            out.has_error = static_cast<bool>(s.has_task_err);
        }
        return out;
    }
}

template <typename StatsT>
inline WeightedFairQuotaSnapshot WeightedFairQuotaSnapshot::from_stats(const StatsT& s) noexcept {
    return to_weighted_fair_quota_snapshot(s);
}

template <typename StatsT>
inline TenantConcurrencyQuotaSnapshot TenantConcurrencyQuotaSnapshot::from_stats(const StatsT& s) noexcept {
    return to_tenant_concurrency_quota_snapshot(s);
}

template <typename StatsT>
inline PriorityLoadShedderSnapshot PriorityLoadShedderSnapshot::from_stats(const StatsT& s) noexcept {
    return to_priority_load_shedder_snapshot(s);
}

template <typename StatsT>
inline CommitterIngressSnapshot CommitterIngressSnapshot::from_stats(const StatsT& s) noexcept {
    return to_committer_ingress_snapshot(s);
}

template <typename StatsT>
inline ShmSlabPoolSnapshot ShmSlabPoolSnapshot::from_stats(const StatsT& s) noexcept {
    return to_shm_slab_pool_snapshot(s);
}

template <typename StatsT>
inline TaskGroupSnapshot TaskGroupSnapshot::from_stats(const StatsT& s) noexcept {
    return to_task_group_snapshot(s);
}

} // namespace telemetry
} // namespace sluice

#endif // SLUICE_TELEMETRY_MODULE_SNAPSHOTS_HPP
