#ifndef SLUICE_TELEMETRY_MODULE_SNAPSHOTS_HPP
#define SLUICE_TELEMETRY_MODULE_SNAPSHOTS_HPP

#include <cstdint>
#include <type_traits>
#include <utility>

namespace sluice {
namespace telemetry {

// Plain POD snapshots decoupling Sluice::telemetry from optional runtime modules
// (Sluice::micro, Sluice::net). Zero header or link dependencies on those modules.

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

#undef SLUICE_TELEMETRY_HAS_FIELD

} // namespace snapshot_detail

// C++17 SFINAE duck-typed converters: accept POD snapshots directly, v0.11/v0.12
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

} // namespace telemetry
} // namespace sluice

#endif // SLUICE_TELEMETRY_MODULE_SNAPSHOTS_HPP
