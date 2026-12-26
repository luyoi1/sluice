#ifndef SLUICE_TELEMETRY_PFTRACE_HPP
#define SLUICE_TELEMETRY_PFTRACE_HPP

#include <sluice/sluice_c.h>
#include <sluice/telemetry/module_snapshots.hpp>
#include <sluice/telemetry/wire.hpp>

#include <algorithm>
#include <array>
#include <cstddef>
#include <cstdint>
#include <map>
#include <set>
#include <string>
#include <string_view>
#include <tuple>
#include <utility>
#include <vector>

namespace sluice {
namespace telemetry {

namespace pftrace_detail {

inline constexpr uint32_t kTrustedSeqId = 1u;
inline constexpr uint32_t kClockMonotonic = 3u;
inline constexpr uint32_t kSeqIncrementalStateCleared = 1u;
inline constexpr uint32_t kSeqNeedsIncrementalState = 2u;
inline constexpr std::size_t kFlowChunkSize = 1024u;

inline constexpr uint64_t kProcUuid = (uint64_t{1} << 60u) | uint64_t{1};

inline constexpr uint8_t kVirtualPrimMicroPool      = 128u;
inline constexpr uint8_t kVirtualPrimByteCache      = 129u;
inline constexpr uint8_t kVirtualPrimNetLoop        = 130u;
inline constexpr uint8_t kVirtualPrimCircuitBreaker = 131u;
inline constexpr uint8_t kVirtualPrimRetryBudget    = 132u;
inline constexpr uint8_t kVirtualPrimGcraLimiter    = 133u;
inline constexpr uint8_t kVirtualPrimAdaptiveCtrl   = 134u;
inline constexpr uint8_t kVirtualPrimCodel          = 135u;
inline constexpr uint8_t kVirtualPrimHedge          = 136u;
inline constexpr uint8_t kVirtualPrimIpcRing        = 137u;
inline constexpr uint8_t kVirtualPrimWfq              = 138u;
inline constexpr uint8_t kVirtualPrimTenantQuota      = 139u;
inline constexpr uint8_t kVirtualPrimPriorityShedder  = 140u;
inline constexpr uint8_t kVirtualPrimCommitterIngress = 141u;
inline constexpr uint8_t kVirtualPrimShmSlabPool      = 142u;
inline constexpr uint8_t kVirtualPrimTaskGroup        = 143u;

inline uint64_t mix64(uint64_t v) noexcept {
    v = (v ^ (v >> 30u)) * 0xBF58476D1CE4E5B9ULL;
    v = (v ^ (v >> 27u)) * 0x94D049BB133111EBULL;
    return v ^ (v >> 31u);
}

inline uint64_t safe_prim_u64(uint8_t prim) noexcept {
    return (prim > 0u) ? static_cast<uint64_t>(prim) : uint64_t{0xFF};
}

inline uint64_t prim_uuid(uint8_t prim, uint32_t obj_id) noexcept {
    return (uint64_t{2} << 60u) | (safe_prim_u64(prim) << 40u) | static_cast<uint64_t>(obj_id);
}

// 4-bit tag (3) | 8-bit prim | 32-bit obj_id | 20-bit lane_idx (1,048,576 collision-free lanes).
// For lane_idx >= 2^20, spill into disjoint tag 6 with a 60-bit SplitMix64 hash.
inline uint64_t lane_uuid(uint8_t prim, uint32_t obj_id, uint32_t lane_idx) noexcept {
    if (lane_idx < (uint32_t{1u} << 20u)) {
        return (uint64_t{3} << 60u) | (safe_prim_u64(prim) << 52u) |
               (static_cast<uint64_t>(obj_id) << 20u) | static_cast<uint64_t>(lane_idx);
    }
    const uint64_t h = mix64((safe_prim_u64(prim) << 32u) ^ static_cast<uint64_t>(obj_id)) ^
                       mix64(static_cast<uint64_t>(lane_idx) + 0x9E3779B97F4A7C15ULL);
    return (uint64_t{6} << 60u) | (h & ((uint64_t{1u} << 60u) - 1u));
}

inline uint64_t marker_uuid(uint8_t prim, uint32_t obj_id) noexcept {
    return (uint64_t{4} << 60u) | (safe_prim_u64(prim) << 40u) | static_cast<uint64_t>(obj_id);
}

inline uint64_t counter_uuid(uint8_t prim, uint32_t obj_id, uint32_t counter_idx) noexcept {
    if (counter_idx < (uint32_t{1u} << 20u)) {
        return (uint64_t{5} << 60u) | (safe_prim_u64(prim) << 52u) |
               (static_cast<uint64_t>(obj_id) << 20u) | static_cast<uint64_t>(counter_idx);
    }
    const uint64_t h = mix64((safe_prim_u64(prim) << 32u) ^ static_cast<uint64_t>(obj_id)) ^
                       mix64(static_cast<uint64_t>(counter_idx) + 0x517CC1B727220A95ULL);
    return (uint64_t{7} << 60u) | (h & ((uint64_t{1u} << 60u) - 1u));
}

// Positive 31-bit logical ThreadDescriptor.tid.
// Known primitives map injectively into [1..22] << 26 | obj_id for obj_id < 2^26 (zero LSB aliasing);
// higher obj_id or unknown primitives hash into disjoint range [0x78000001, 0x7FFFFFFF].
inline uint32_t logical_tid(uint8_t prim, uint32_t obj_id) noexcept {
    uint32_t compact = 0u;
    switch (prim) {
        case SLC_TRACE_PRIM_ENGINE:        compact = 1u; break;
        case SLC_TRACE_PRIM_GATE:          compact = 2u; break;
        case SLC_TRACE_PRIM_LANE:          compact = 3u; break;
        case SLC_TRACE_PRIM_COMMITTER:     compact = 4u; break;
        case SLC_TRACE_PRIM_GROUP:         compact = 5u; break;
        case SLC_TRACE_PRIM_TIMER:         compact = 6u; break;
        case kVirtualPrimMicroPool:        compact = 7u; break;
        case kVirtualPrimByteCache:        compact = 8u; break;
        case kVirtualPrimNetLoop:          compact = 9u; break;
        case kVirtualPrimCircuitBreaker:   compact = 10u; break;
        case kVirtualPrimRetryBudget:      compact = 11u; break;
        case kVirtualPrimGcraLimiter:      compact = 12u; break;
        case kVirtualPrimAdaptiveCtrl:     compact = 13u; break;
        case kVirtualPrimCodel:            compact = 14u; break;
        case kVirtualPrimHedge:            compact = 15u; break;
        case kVirtualPrimIpcRing:          compact = 16u; break;
        case kVirtualPrimWfq:              compact = 17u; break;
        case kVirtualPrimTenantQuota:      compact = 18u; break;
        case kVirtualPrimPriorityShedder:  compact = 19u; break;
        case kVirtualPrimCommitterIngress: compact = 20u; break;
        case kVirtualPrimShmSlabPool:      compact = 21u; break;
        case kVirtualPrimTaskGroup:        compact = 22u; break;
        default:                           compact = 0u; break;
    }
    if (compact != 0u && obj_id < (uint32_t{1u} << 26u)) {
        return (compact << 26u) | obj_id;
    }
    const uint64_t h = mix64((safe_prim_u64(prim) << 32u) | static_cast<uint64_t>(obj_id));
    uint32_t lo = static_cast<uint32_t>(h & 0x07FFFFFFu);
    if (lo == 0u) {
        lo = 1u;
    }
    return 0x78000000u | lo;
}

// Fixed-capacity, zero-heap-allocation 4-way set-associative UUID deduplication cache.
// Guarantees strict O(1) memory and O(1) lookup/insert for PftraceStreamWriter.
// Sentinel 0 is unused because all TrackDescriptor UUIDs have non-zero top nibble.
template <std::size_t NumSets, std::size_t Ways = 4u>
class FixedUuidCache {
public:
    static_assert((NumSets & (NumSets - 1u)) == 0u && NumSets > 0u,
                  "NumSets must be a power of two");
    static_assert(Ways >= 1u && Ways <= 255u, "Ways must be in [1, 255]");

    static constexpr std::size_t kCapacity = NumSets * Ways;

    void clear() noexcept {
        slots_.fill(0u);
        evict_cursor_.fill(0u);
    }

    bool contains(uint64_t key) const noexcept {
        if (key == 0u) {
            return false;
        }
        const std::size_t set_idx = static_cast<std::size_t>(mix64(key)) & (NumSets - 1u);
        const std::size_t base = set_idx * Ways;
        for (std::size_t w = 0u; w < Ways; ++w) {
            if (slots_[base + w] == key) {
                return true;
            }
        }
        return false;
    }

    std::size_t occupied() const noexcept {
        std::size_t n = 0u;
        for (uint64_t s : slots_) {
            if (s != 0u) {
                ++n;
            }
        }
        return n;
    }

    // Returns true if `key` was not present in the cache (caller should emit descriptor).
    bool insert(uint64_t key) noexcept {
        if (key == 0u) {
            return true;
        }
        const std::size_t set_idx = static_cast<std::size_t>(mix64(key)) & (NumSets - 1u);
        const std::size_t base = set_idx * Ways;
        for (std::size_t w = 0u; w < Ways; ++w) {
            if (slots_[base + w] == key) {
                return false;
            }
        }
        for (std::size_t w = 0u; w < Ways; ++w) {
            if (slots_[base + w] == 0u) {
                slots_[base + w] = key;
                return true;
            }
        }
        const uint8_t victim = evict_cursor_[set_idx];
        evict_cursor_[set_idx] = static_cast<uint8_t>((victim + 1u) % Ways);
        slots_[base + victim] = key;
        return true;
    }

private:
    std::array<uint64_t, NumSets * Ways> slots_{};
    std::array<uint8_t, NumSets> evict_cursor_{};
};

inline std::string_view prim_name(uint8_t prim) noexcept {
    switch (prim) {
        case SLC_TRACE_PRIM_ENGINE:      return "Engine";
        case SLC_TRACE_PRIM_GATE:        return "ByteGate";
        case SLC_TRACE_PRIM_LANE:        return "ResourceLane";
        case SLC_TRACE_PRIM_COMMITTER:   return "OrderedCommitter";
        case SLC_TRACE_PRIM_GROUP:       return "TaskGroup";
        case SLC_TRACE_PRIM_TIMER:       return "TimerHeap";
        case kVirtualPrimMicroPool:      return "MicroPool";
        case kVirtualPrimByteCache:      return "ShardedByteCache";
        case kVirtualPrimNetLoop:        return "NetLoop";
        case kVirtualPrimCircuitBreaker: return "CircuitBreaker";
        case kVirtualPrimRetryBudget:    return "RetryBudget";
        case kVirtualPrimGcraLimiter:    return "GcraRateLimiter";
        case kVirtualPrimAdaptiveCtrl:   return "AdaptiveController";
        case kVirtualPrimCodel:            return "CodelShedder";
        case kVirtualPrimHedge:            return "HedgeController";
        case kVirtualPrimIpcRing:          return "IpcShmRing";
        case kVirtualPrimWfq:              return "WeightedFairQuota";
        case kVirtualPrimTenantQuota:      return "TenantConcurrencyQuota";
        case kVirtualPrimPriorityShedder:  return "PriorityLoadShedder";
        case kVirtualPrimCommitterIngress: return "CommitterIngress";
        case kVirtualPrimShmSlabPool:      return "ShmSlabPool";
        case kVirtualPrimTaskGroup:        return "TaskGroupSnapshot";
        default:                           return "Unknown";
    }
}

inline std::string_view kind_name(uint8_t kind) noexcept {
    switch (kind) {
        case SLC_TRACE_EV_ENQUEUED:       return "ENQUEUED";
        case SLC_TRACE_EV_RUNNABLE:       return "RUNNABLE";
        case SLC_TRACE_EV_STARTED:        return "STARTED";
        case SLC_TRACE_EV_FINISHED:       return "FINISHED";
        case SLC_TRACE_EV_WAITING:        return "WAITING";
        case SLC_TRACE_EV_WOKEN:          return "WOKEN";
        case SLC_TRACE_EV_CANCEL_TRIGGER: return "CANCEL_TRIGGER";
        case SLC_TRACE_EV_CANCELLED:      return "CANCELLED";
        case SLC_TRACE_EV_FAST_GRANT:     return "FAST_GRANT";
        default:                          return "UNKNOWN";
    }
}

inline std::string_view wait_reason_name(uint8_t wr) noexcept {
    switch (wr) {
        case SLC_WAIT_REASON_NONE:                  return "NONE";
        case SLC_WAIT_REASON_ENGINE_QUEUE:          return "ENGINE_QUEUE";
        case SLC_WAIT_REASON_GATE_BUDGET:           return "GATE_BUDGET";
        case SLC_WAIT_REASON_GATE_FIFO_OR_THROTTLE: return "GATE_FIFO_OR_THROTTLE";
        case SLC_WAIT_REASON_LANE_PERMIT:           return "LANE_PERMIT";
        case SLC_WAIT_REASON_LANE_FIFO_OR_THROTTLE: return "LANE_FIFO_OR_THROTTLE";
        case SLC_WAIT_REASON_COMMITTER_WINDOW:      return "COMMITTER_WINDOW";
        case SLC_WAIT_REASON_COMMITTER_REORDER_GAP: return "COMMITTER_REORDER_GAP";
        default:                                    return "UNKNOWN";
    }
}

inline std::string_view wake_reason_name(uint8_t wkr) noexcept {
    switch (wkr) {
        case SLC_WAKE_REASON_NONE:                  return "NONE";
        case SLC_WAKE_REASON_WORKER_DEQUEUE:        return "WORKER_DEQUEUE";
        case SLC_WAKE_REASON_GATE_RELEASE:          return "GATE_RELEASE";
        case SLC_WAKE_REASON_GATE_SHRINK_OR_RESIZE: return "GATE_SHRINK_OR_RESIZE";
        case SLC_WAKE_REASON_GATE_SET_BUDGET:       return "GATE_SET_BUDGET";
        case SLC_WAKE_REASON_LANE_RELEASE:          return "LANE_RELEASE";
        case SLC_WAKE_REASON_LANE_SET_LIMIT:        return "LANE_SET_LIMIT";
        case SLC_WAKE_REASON_COMMITTER_ADVANCE:     return "COMMITTER_ADVANCE";
        case SLC_WAKE_REASON_OP_CANCEL_UNBLOCK:     return "OP_CANCEL_UNBLOCK";
        default:                                    return "UNKNOWN";
    }
}

inline std::string_view cancel_source_name(uint8_t cs) noexcept {
    switch (cs) {
        case SLC_CANCEL_SRC_NONE:                  return "NONE";
        case SLC_CANCEL_SRC_OP_CANCEL_API:         return "OP_CANCEL_API";
        case SLC_CANCEL_SRC_GROUP_CANCEL_API:      return "GROUP_CANCEL_API";
        case SLC_CANCEL_SRC_GROUP_REPORT_ERROR:    return "GROUP_REPORT_ERROR";
        case SLC_CANCEL_SRC_GROUP_SOFT_DEADLINE:   return "GROUP_SOFT_DEADLINE";
        case SLC_CANCEL_SRC_GROUP_POLL_CALLBACK:   return "GROUP_POLL_CALLBACK";
        case SLC_CANCEL_SRC_OP_DEADLINE_ACTIVE:    return "OP_DEADLINE_ACTIVE";
        case SLC_CANCEL_SRC_OP_DEADLINE_LAZY:      return "OP_DEADLINE_LAZY";
        case SLC_CANCEL_SRC_GATE_BUDGET_SHRINK:    return "GATE_BUDGET_SHRINK";
        case SLC_CANCEL_SRC_ENGINE_CLOSING:        return "ENGINE_CLOSING";
        case SLC_CANCEL_SRC_COMMITTER_SINK_ERROR:  return "COMMITTER_SINK_ERROR";
        case SLC_CANCEL_SRC_GROUP_DESTROY_CLEANUP: return "GROUP_DESTROY_CLEANUP";
        default:                                   return "UNKNOWN";
    }
}

inline uint64_t exact_ordinal64(const slc_trace_event_t& ev) noexcept {
    return (ev.flags & SLC_TRACE_FLAG_ORD64_IN_TRACE_ID) != 0u
        ? ev.trace_id
        : static_cast<uint64_t>(ev.ordinal);
}

inline std::string prim_label(uint8_t prim, uint32_t obj_id) {
    std::string out(prim_name(prim));
    out.push_back('#');
    out.append(std::to_string(obj_id));
    return out;
}

inline void emit_process_descriptor(WireWriter& trace, uint64_t ts_ns,
                                    const char* process_name = "sluice") {
    const std::string_view pname =
        (process_name != nullptr) ? std::string_view(process_name) : std::string_view("sluice");
    WireWriter proc;
    proc.write_int32(1u, 1);
    proc.write_string(6u, pname);

    WireWriter td;
    td.write_uint64(1u, kProcUuid);
    td.write_string(2u, "Sluice Runtime");
    td.write_message(3u, proc);

    WireWriter pkt;
    pkt.write_uint64(8u, ts_ns);
    pkt.write_uint32(10u, kTrustedSeqId);
    pkt.write_uint32(58u, kClockMonotonic);
    pkt.write_message(60u, td);
    trace.write_trace_packet(pkt);
}

inline void emit_prim_descriptor(WireWriter& trace, uint64_t ts_ns, uint8_t prim, uint32_t obj_id) {
    const uint64_t puuid = prim_uuid(prim, obj_id);
    const std::string label = prim_label(prim, obj_id);

    WireWriter th;
    th.write_int32(1u, 1);
    th.write_int32(2u, static_cast<int32_t>(logical_tid(prim, obj_id)));
    th.write_string(5u, label);

    WireWriter td;
    td.write_uint64(1u, puuid);
    td.write_string(2u, label);
    td.write_message(4u, th);
    td.write_uint64(5u, kProcUuid);

    WireWriter pkt;
    pkt.write_uint64(8u, ts_ns);
    pkt.write_uint32(10u, kTrustedSeqId);
    pkt.write_uint32(58u, kClockMonotonic);
    pkt.write_message(60u, td);
    trace.write_trace_packet(pkt);
}

inline void emit_child_track_descriptor(WireWriter& trace, uint64_t ts_ns,
                                        uint64_t uuid, uint64_t parent, std::string_view name) {
    WireWriter td;
    td.write_uint64(1u, uuid);
    td.write_string(2u, name);
    td.write_uint64(5u, parent);

    WireWriter pkt;
    pkt.write_uint64(8u, ts_ns);
    pkt.write_uint32(10u, kTrustedSeqId);
    pkt.write_uint32(58u, kClockMonotonic);
    pkt.write_message(60u, td);
    trace.write_trace_packet(pkt);
}

// CounterDescriptor unit enum values:
//   1 = UNIT_TIME_NS, 2 = UNIT_COUNT, 3 = UNIT_SIZE_BYTES
inline void emit_counter_track_descriptor(WireWriter& trace, uint64_t ts_ns,
                                          uint64_t uuid, uint64_t parent,
                                          std::string_view name, uint32_t unit,
                                          std::string_view unit_name = {}) {
    WireWriter cdesc;
    cdesc.write_uint32(3u, unit);
    cdesc.write_bool(5u, false); // is_incremental = false (absolute gauge sample)
    if (!unit_name.empty()) {
        cdesc.write_string(6u, unit_name);
    }

    WireWriter td;
    td.write_uint64(1u, uuid);
    td.write_string(2u, name);
    td.write_uint64(5u, parent);
    td.write_message(8u, cdesc);

    WireWriter pkt;
    pkt.write_uint64(8u, ts_ns);
    pkt.write_uint32(10u, kTrustedSeqId);
    pkt.write_uint32(58u, kClockMonotonic);
    pkt.write_message(60u, td);
    trace.write_trace_packet(pkt);
}

} // namespace pftrace_detail

// Zero-buffer O(1)-memory streaming Perfetto .pftrace writer.
// Uses inline TrackEvent names/categories and linear flow chains (`flow_ids=[cause_id]`
// without `terminating_flow_ids`) so causal links never prematurely terminate in streaming mode.
// Host/observer-thread utility only; never invoke inside wake_fn or timer callbacks.
class PftraceStreamWriter {
public:
    explicit PftraceStreamWriter(const char* process_name = "sluice")
        : process_name_(process_name != nullptr ? process_name : "sluice") {}

    void reset() {
        out_.clear();
        seen_prims_.clear();
        seen_counters_.clear();
        header_emitted_ = false;
        last_ts_ns_ = 0u;
    }

    void record_trace_event(const slc_trace_event_t& ev) {
        const uint64_t ts = ensure_header_and_prim(ev.ts_ns, ev.primitive, ev.obj_id);
        const uint64_t muuid = pftrace_detail::marker_uuid(ev.primitive, ev.obj_id);

        WireWriter te;
        te.write_string(22u, pftrace_detail::prim_name(ev.primitive));
        append_inline_uint(te, "ticket", ev.ticket_id);
        append_inline_uint(te, "ord", pftrace_detail::exact_ordinal64(ev));
        append_inline_uint(te, "group", static_cast<uint64_t>(ev.group_id));
        append_inline_int(te, "status", static_cast<int64_t>(ev.status_code));
        if (ev.wait_reason != SLC_WAIT_REASON_NONE) {
            append_inline_str(te, "wait_reason", pftrace_detail::wait_reason_name(ev.wait_reason));
        }
        if (ev.wake_reason != SLC_WAKE_REASON_NONE) {
            append_inline_str(te, "wake_reason", pftrace_detail::wake_reason_name(ev.wake_reason));
        }
        if (ev.cancel_source != SLC_CANCEL_SRC_NONE) {
            append_inline_str(te, "cancel_source", pftrace_detail::cancel_source_name(ev.cancel_source));
        }
        if (ev.cause_id != 0u) {
            append_inline_uint(te, "cause_id", ev.cause_id);
        }
        te.write_uint32(9u, 3u); // TYPE_INSTANT
        te.write_uint64(11u, muuid);
        te.write_string(23u, pftrace_detail::kind_name(ev.kind));
        // Streaming mode: emit flow_ids=[cause_id] on trigger and victims (no terminating_flow_ids)
        if (ev.cause_id != 0u &&
            (ev.kind == SLC_TRACE_EV_CANCEL_TRIGGER || ev.kind == SLC_TRACE_EV_CANCELLED)) {
            te.write_fixed64(47u, ev.cause_id);
        }

        WireWriter pkt;
        pkt.write_uint64(8u, ts);
        pkt.write_uint32(10u, pftrace_detail::kTrustedSeqId);
        pkt.write_message(11u, te);
        pkt.write_uint32(58u, pftrace_detail::kClockMonotonic);
        out_.write_trace_packet(pkt);
    }

    void record_gate_stats(uint64_t ts_ns, uint32_t obj_id, const slc_gate_stats_t& s) {
        const uint64_t ts = ensure_header_and_prim(ts_ns, SLC_TRACE_PRIM_GATE, obj_id);
        const uint64_t queued_total =
            (s.queued_slow > (UINT64_MAX - s.queued_fast)) ? UINT64_MAX : (s.queued_fast + s.queued_slow);
        emit_counter(ts, SLC_TRACE_PRIM_GATE, obj_id, 1u, "used_bytes", 3u, s.used_bytes);
        emit_counter(ts, SLC_TRACE_PRIM_GATE, obj_id, 2u, "used_slow_bytes", 3u, s.used_slow_bytes);
        emit_counter(ts, SLC_TRACE_PRIM_GATE, obj_id, 3u, "queued_bytes", 3u, s.queued_bytes);
        emit_counter(ts, SLC_TRACE_PRIM_GATE, obj_id, 4u, "active_leases", 2u,
                     detail::clamp_u64_to_i64(s.active_leases));
        emit_counter(ts, SLC_TRACE_PRIM_GATE, obj_id, 5u, "queued_waiters", 2u,
                     detail::clamp_u64_to_i64(queued_total));
    }

    void record_lane_stats(uint64_t ts_ns, uint32_t obj_id, const slc_lane_stats_t& s) {
        const uint64_t ts = ensure_header_and_prim(ts_ns, SLC_TRACE_PRIM_LANE, obj_id);
        const uint64_t queued_total =
            (s.queued_slow > (UINT64_MAX - s.queued_fast)) ? UINT64_MAX : (s.queued_fast + s.queued_slow);
        emit_counter(ts, SLC_TRACE_PRIM_LANE, obj_id, 1u, "active_permits", 2u,
                     static_cast<int64_t>(s.active_permits));
        emit_counter(ts, SLC_TRACE_PRIM_LANE, obj_id, 2u, "active_limit_k", 2u,
                     static_cast<int64_t>(s.active_limit_k));
        emit_counter(ts, SLC_TRACE_PRIM_LANE, obj_id, 3u, "queued_waiters", 2u,
                     detail::clamp_u64_to_i64(queued_total));
    }

    template <typename StatsT>
    void record_micro_pool_stats(uint64_t ts_ns, uint32_t obj_id, const StatsT& stats) {
        const MicroPoolSnapshot s = to_micro_pool_snapshot(stats);
        const uint64_t ts = ensure_header_and_prim(ts_ns, pftrace_detail::kVirtualPrimMicroPool, obj_id);
        emit_counter(ts, pftrace_detail::kVirtualPrimMicroPool, obj_id, 1u, "parked_workers", 2u,
                     static_cast<int64_t>(s.parked_workers));
        emit_counter(ts, pftrace_detail::kVirtualPrimMicroPool, obj_id, 2u, "active_searchers", 2u,
                     static_cast<int64_t>(s.active_searchers));
        emit_counter(ts, pftrace_detail::kVirtualPrimMicroPool, obj_id, 3u, "tasks_executed", 2u,
                     detail::clamp_u64_to_i64(s.tasks_executed));
        emit_counter(ts, pftrace_detail::kVirtualPrimMicroPool, obj_id, 4u, "steals_succeeded", 2u,
                     detail::clamp_u64_to_i64(s.steals_succeeded));
    }

    template <typename StatsT>
    void record_sharded_byte_cache_stats(uint64_t ts_ns, uint32_t obj_id, const StatsT& stats) {
        const ShardedByteCacheSnapshot s = to_sharded_byte_cache_snapshot(stats);
        const uint64_t ts = ensure_header_and_prim(ts_ns, pftrace_detail::kVirtualPrimByteCache, obj_id);
        emit_counter(ts, pftrace_detail::kVirtualPrimByteCache, obj_id, 1u, "total_backing_bytes", 3u,
                     s.total_backing_bytes);
        emit_counter(ts, pftrace_detail::kVirtualPrimByteCache, obj_id, 2u, "total_cached_idle", 3u,
                     s.total_cached_idle);
        emit_counter(ts, pftrace_detail::kVirtualPrimByteCache, obj_id, 3u, "fast_hits", 2u,
                     detail::clamp_u64_to_i64(s.fast_hits));
    }

    template <typename StatsT>
    void record_net_loop_stats(uint64_t ts_ns, uint32_t obj_id, const StatsT& stats) {
        const NetLoopSnapshot s = to_net_loop_snapshot(stats);
        const uint64_t ts = ensure_header_and_prim(ts_ns, pftrace_detail::kVirtualPrimNetLoop, obj_id);
        emit_counter(ts, pftrace_detail::kVirtualPrimNetLoop, obj_id, 1u, "active_fds", 2u,
                     static_cast<int64_t>(s.active_fds));
        emit_counter(ts, pftrace_detail::kVirtualPrimNetLoop, obj_id, 2u, "active_ops", 2u,
                     static_cast<int64_t>(s.active_ops));
        emit_counter(ts, pftrace_detail::kVirtualPrimNetLoop, obj_id, 3u, "read_throttles", 2u,
                     detail::clamp_u64_to_i64(s.read_throttles));
        emit_counter(ts, pftrace_detail::kVirtualPrimNetLoop, obj_id, 4u, "bytes_read", 3u,
                     detail::clamp_u64_to_i64(s.bytes_read));
        emit_counter(ts, pftrace_detail::kVirtualPrimNetLoop, obj_id, 5u, "bytes_written", 3u,
                     detail::clamp_u64_to_i64(s.bytes_written));
    }

    template <typename StatsT>
    void record_circuit_breaker_stats(uint64_t ts_ns, uint32_t obj_id, const StatsT& stats) {
        const CircuitBreakerSnapshot s = to_circuit_breaker_snapshot(stats);
        const uint64_t ts = ensure_header_and_prim(ts_ns, pftrace_detail::kVirtualPrimCircuitBreaker, obj_id);
        emit_counter(ts, pftrace_detail::kVirtualPrimCircuitBreaker, obj_id, 1u, "state", 2u,
                     static_cast<int64_t>(s.state));
        emit_counter(ts, pftrace_detail::kVirtualPrimCircuitBreaker, obj_id, 2u, "half_open_inflight", 2u,
                     static_cast<int64_t>(s.half_open_inflight));
        emit_counter(ts, pftrace_detail::kVirtualPrimCircuitBreaker, obj_id, 3u, "rejected_open", 2u,
                     detail::clamp_u64_to_i64(s.rejected_open));
        emit_counter(ts, pftrace_detail::kVirtualPrimCircuitBreaker, obj_id, 4u, "transitions_to_open", 2u,
                     detail::clamp_u64_to_i64(s.transitions_to_open));
    }

    template <typename StatsT>
    void record_retry_budget_stats(uint64_t ts_ns, uint32_t obj_id, const StatsT& stats) {
        const RetryBudgetSnapshot s = to_retry_budget_snapshot(stats);
        const uint64_t ts = ensure_header_and_prim(ts_ns, pftrace_detail::kVirtualPrimRetryBudget, obj_id);
        emit_counter(ts, pftrace_detail::kVirtualPrimRetryBudget, obj_id, 1u, "tokens", 2u,
                     detail::clamp_u64_to_i64(s.tokens));
        emit_counter(ts, pftrace_detail::kVirtualPrimRetryBudget, obj_id, 2u, "retries_allowed_budget", 2u,
                     detail::clamp_u64_to_i64(s.retries_allowed_budget));
        emit_counter(ts, pftrace_detail::kVirtualPrimRetryBudget, obj_id, 3u, "retries_rejected", 2u,
                     detail::clamp_u64_to_i64(s.retries_rejected));
    }

    template <typename StatsT>
    void record_gcra_rate_limiter_stats(uint64_t ts_ns, uint32_t obj_id, const StatsT& stats) {
        const GcraRateLimiterSnapshot s = to_gcra_rate_limiter_snapshot(stats);
        const uint64_t ts = ensure_header_and_prim(ts_ns, pftrace_detail::kVirtualPrimGcraLimiter, obj_id);
        emit_counter(ts, pftrace_detail::kVirtualPrimGcraLimiter, obj_id, 1u, "remaining_burst_units", 2u,
                     detail::clamp_u64_to_i64(s.remaining_burst_units));
        emit_counter(ts, pftrace_detail::kVirtualPrimGcraLimiter, obj_id, 2u, "debt_ns", 1u,
                     detail::clamp_u64_to_i64(s.debt_ns));
    }

    template <typename StatsT>
    void record_adaptive_controller_stats(uint64_t ts_ns, uint32_t obj_id, const StatsT& stats) {
        const AdaptiveControllerSnapshot s = to_adaptive_controller_snapshot(stats);
        const uint64_t ts = ensure_header_and_prim(ts_ns, pftrace_detail::kVirtualPrimAdaptiveCtrl, obj_id);
        emit_counter(ts, pftrace_detail::kVirtualPrimAdaptiveCtrl, obj_id, 1u, "current_limit", 2u,
                     detail::clamp_u64_to_i64(s.current_limit));
        emit_counter(ts, pftrace_detail::kVirtualPrimAdaptiveCtrl, obj_id, 2u, "fast_reserve", 2u,
                     detail::clamp_u64_to_i64(s.fast_reserve));
        emit_counter(ts, pftrace_detail::kVirtualPrimAdaptiveCtrl, obj_id, 3u, "observed_latency_ns", 1u,
                     detail::us_to_nonnegative_ns_i64(s.observed_latency_us));
        emit_counter(ts, pftrace_detail::kVirtualPrimAdaptiveCtrl, obj_id, 4u, "total_applied", 2u,
                     detail::clamp_u64_to_i64(s.total_applied));
    }

    template <typename StatsT>
    void record_codel_shedder_stats(uint64_t ts_ns, uint32_t obj_id, const StatsT& stats) {
        const CodelShedderSnapshot s = to_codel_shedder_snapshot(stats);
        const uint64_t ts = ensure_header_and_prim(ts_ns, pftrace_detail::kVirtualPrimCodel, obj_id);
        emit_counter(ts, pftrace_detail::kVirtualPrimCodel, obj_id, 1u, "dropping", 2u,
                     static_cast<int64_t>(s.dropping ? 1 : 0));
        emit_counter(ts, pftrace_detail::kVirtualPrimCodel, obj_id, 2u, "drop_count", 2u,
                     static_cast<int64_t>(s.drop_count));
        emit_counter(ts, pftrace_detail::kVirtualPrimCodel, obj_id, 3u, "min_sojourn_ns", 1u,
                     detail::clamp_u64_to_i64(s.min_sojourn_ns));
        emit_counter(ts, pftrace_detail::kVirtualPrimCodel, obj_id, 4u, "total_shed", 2u,
                     detail::clamp_u64_to_i64(s.total_shed));
        emit_counter(ts, pftrace_detail::kVirtualPrimCodel, obj_id, 5u, "total_lifo_preferred", 2u,
                     detail::clamp_u64_to_i64(s.total_lifo_preferred));
        emit_counter(ts, pftrace_detail::kVirtualPrimCodel, obj_id, 6u, "drop_transitions", 2u,
                     detail::clamp_u64_to_i64(s.drop_transitions));
    }

    template <typename StatsT>
    void record_hedge_controller_stats(uint64_t ts_ns, uint32_t obj_id, const StatsT& stats) {
        const HedgeControllerSnapshot s = to_hedge_controller_snapshot(stats);
        const uint64_t ts = ensure_header_and_prim(ts_ns, pftrace_detail::kVirtualPrimHedge, obj_id);
        emit_counter(ts, pftrace_detail::kVirtualPrimHedge, obj_id, 1u, "primary_recorded", 2u,
                     detail::clamp_u64_to_i64(s.primary_recorded));
        emit_counter(ts, pftrace_detail::kVirtualPrimHedge, obj_id, 2u, "hedges_allowed", 2u,
                     detail::clamp_u64_to_i64(s.hedges_allowed));
        emit_counter(ts, pftrace_detail::kVirtualPrimHedge, obj_id, 3u, "hedges_rejected", 2u,
                     detail::clamp_u64_to_i64(s.hedges_rejected));
        emit_counter(ts, pftrace_detail::kVirtualPrimHedge, obj_id, 4u, "tokens_available", 2u,
                     detail::clamp_u64_to_i64(s.tokens_available));
        emit_counter(ts, pftrace_detail::kVirtualPrimHedge, obj_id, 5u, "active_window_hedges", 2u,
                     detail::clamp_u64_to_i64(s.active_window_hedges));
    }

    template <typename StatsT>
    void record_ipc_ring_stats(uint64_t ts_ns, uint32_t obj_id, const StatsT& stats) {
        const IpcRingSnapshot s = to_ipc_ring_snapshot(stats);
        const uint64_t ts = ensure_header_and_prim(ts_ns, pftrace_detail::kVirtualPrimIpcRing, obj_id);
        emit_counter(ts, pftrace_detail::kVirtualPrimIpcRing, obj_id, 1u, "used_bytes", 3u,
                     detail::clamp_u64_to_i64(s.used_bytes));
        emit_counter(ts, pftrace_detail::kVirtualPrimIpcRing, obj_id, 2u, "data_capacity", 3u,
                     detail::clamp_u64_to_i64(s.data_capacity));
        emit_counter(ts, pftrace_detail::kVirtualPrimIpcRing, obj_id, 3u, "frames_committed", 2u,
                     detail::clamp_u64_to_i64(s.frames_committed));
        emit_counter(ts, pftrace_detail::kVirtualPrimIpcRing, obj_id, 4u, "frames_consumed", 2u,
                     detail::clamp_u64_to_i64(s.frames_consumed));
        emit_counter(ts, pftrace_detail::kVirtualPrimIpcRing, obj_id, 5u, "epoch", 2u,
                     detail::clamp_u64_to_i64(s.epoch));
    }

    template <typename StatsT>
    void record_weighted_fair_quota_stats(uint64_t ts_ns, uint32_t obj_id, const StatsT& stats) {
        const WeightedFairQuotaSnapshot s = to_weighted_fair_quota_snapshot(stats);
        const uint64_t ts = ensure_header_and_prim(ts_ns, pftrace_detail::kVirtualPrimWfq, obj_id);
        emit_counter(ts, pftrace_detail::kVirtualPrimWfq, obj_id, 1u, "registered_tenants", 2u,
                     static_cast<int64_t>(s.registered_tenants));
        emit_counter(ts, pftrace_detail::kVirtualPrimWfq, obj_id, 2u, "total_acquired_units", 2u,
                     detail::clamp_u64_to_i64(s.total_acquired_units));
        emit_counter(ts, pftrace_detail::kVirtualPrimWfq, obj_id, 3u, "total_borrowed_units", 2u,
                     detail::clamp_u64_to_i64(s.total_borrowed_units));
        emit_counter(ts, pftrace_detail::kVirtualPrimWfq, obj_id, 4u, "total_rejected_requests", 2u,
                     detail::clamp_u64_to_i64(s.total_rejected_requests));
    }

    template <typename StatsT>
    void record_tenant_concurrency_quota_stats(uint64_t ts_ns, uint32_t obj_id, const StatsT& stats) {
        const TenantConcurrencyQuotaSnapshot s = to_tenant_concurrency_quota_snapshot(stats);
        const uint64_t ts = ensure_header_and_prim(ts_ns, pftrace_detail::kVirtualPrimTenantQuota, obj_id);
        emit_counter(ts, pftrace_detail::kVirtualPrimTenantQuota, obj_id, 1u, "current_inflight", 2u,
                     detail::clamp_u64_to_i64(s.current_inflight));
        emit_counter(ts, pftrace_detail::kVirtualPrimTenantQuota, obj_id, 2u, "max_inflight", 2u,
                     detail::clamp_u64_to_i64(s.max_inflight));
        emit_counter(ts, pftrace_detail::kVirtualPrimTenantQuota, obj_id, 3u, "current_bytes", 3u,
                     detail::clamp_u64_to_i64(s.current_bytes));
        emit_counter(ts, pftrace_detail::kVirtualPrimTenantQuota, obj_id, 4u, "max_bytes", 3u,
                     detail::clamp_u64_to_i64(s.max_bytes));
        emit_counter(ts, pftrace_detail::kVirtualPrimTenantQuota, obj_id, 5u, "rejected_requests", 2u,
                     detail::clamp_u64_to_i64(s.rejected_requests));
    }

    template <typename StatsT>
    void record_priority_load_shedder_stats(uint64_t ts_ns, uint32_t obj_id, const StatsT& stats) {
        const PriorityLoadShedderSnapshot s = to_priority_load_shedder_snapshot(stats);
        const uint64_t ts = ensure_header_and_prim(ts_ns, pftrace_detail::kVirtualPrimPriorityShedder, obj_id);
        emit_counter(ts, pftrace_detail::kVirtualPrimPriorityShedder, obj_id, 1u, "total_dequeued", 2u,
                     detail::clamp_u64_to_i64(s.total_dequeued));
        emit_counter(ts, pftrace_detail::kVirtualPrimPriorityShedder, obj_id, 2u, "total_accepted", 2u,
                     detail::clamp_u64_to_i64(s.total_accepted));
        emit_counter(ts, pftrace_detail::kVirtualPrimPriorityShedder, obj_id, 3u, "total_shed", 2u,
                     detail::clamp_u64_to_i64(s.total_shed));
        emit_counter(ts, pftrace_detail::kVirtualPrimPriorityShedder, obj_id, 4u, "total_prefer_lifo", 2u,
                     detail::clamp_u64_to_i64(s.total_prefer_lifo));
    }

    template <typename StatsT>
    void record_committer_ingress_stats(uint64_t ts_ns, uint32_t obj_id, const StatsT& stats) {
        const CommitterIngressSnapshot s = to_committer_ingress_snapshot(stats);
        const uint64_t ts = ensure_header_and_prim(ts_ns, pftrace_detail::kVirtualPrimCommitterIngress, obj_id);
        emit_counter(ts, pftrace_detail::kVirtualPrimCommitterIngress, obj_id, 1u, "slow_budget_scale_permille", 2u,
                     static_cast<int64_t>(s.slow_budget_scale_permille));
        emit_counter(ts, pftrace_detail::kVirtualPrimCommitterIngress, obj_id, 2u, "recommended_fast_reserve_bytes", 3u,
                     detail::clamp_u64_to_i64(s.recommended_fast_reserve_bytes));
        emit_counter(ts, pftrace_detail::kVirtualPrimCommitterIngress, obj_id, 3u, "hol_stalled", 2u,
                     static_cast<int64_t>(s.hol_stalled ? 1 : 0));
        emit_counter(ts, pftrace_detail::kVirtualPrimCommitterIngress, obj_id, 4u, "stall_ns", 1u,
                     detail::clamp_u64_to_i64(s.stall_ns));
        emit_counter(ts, pftrace_detail::kVirtualPrimCommitterIngress, obj_id, 5u, "window_occupancy_permille", 2u,
                     static_cast<int64_t>(s.window_occupancy_permille));
    }

    template <typename StatsT>
    void record_shm_slab_pool_stats(uint64_t ts_ns, uint32_t obj_id, const StatsT& stats) {
        const ShmSlabPoolSnapshot s = to_shm_slab_pool_snapshot(stats);
        const uint64_t ts = ensure_header_and_prim(ts_ns, pftrace_detail::kVirtualPrimShmSlabPool, obj_id);
        emit_counter(ts, pftrace_detail::kVirtualPrimShmSlabPool, obj_id, 1u, "active_slots", 2u,
                     static_cast<int64_t>(s.active_slots));
        emit_counter(ts, pftrace_detail::kVirtualPrimShmSlabPool, obj_id, 2u, "slot_count", 2u,
                     static_cast<int64_t>(s.slot_count));
        emit_counter(ts, pftrace_detail::kVirtualPrimShmSlabPool, obj_id, 3u, "alloc_count", 2u,
                     detail::clamp_u64_to_i64(s.alloc_count));
        emit_counter(ts, pftrace_detail::kVirtualPrimShmSlabPool, obj_id, 4u, "release_count", 2u,
                     detail::clamp_u64_to_i64(s.release_count));
        emit_counter(ts, pftrace_detail::kVirtualPrimShmSlabPool, obj_id, 5u, "reclaim_count", 2u,
                     detail::clamp_u64_to_i64(s.reclaim_count));
    }

    template <typename StatsT>
    void record_task_group_stats(uint64_t ts_ns, uint32_t obj_id, const StatsT& stats) {
        const TaskGroupSnapshot s = to_task_group_snapshot(stats);
        const uint64_t ts = ensure_header_and_prim(ts_ns, pftrace_detail::kVirtualPrimTaskGroup, obj_id);
        emit_counter(ts, pftrace_detail::kVirtualPrimTaskGroup, obj_id, 1u, "active_tasks", 2u,
                     static_cast<int64_t>(s.active_tasks));
        emit_counter(ts, pftrace_detail::kVirtualPrimTaskGroup, obj_id, 2u, "completed_tasks", 2u,
                     detail::clamp_u64_to_i64(s.completed_tasks));
        emit_counter(ts, pftrace_detail::kVirtualPrimTaskGroup, obj_id, 3u, "cancelled_tasks", 2u,
                     detail::clamp_u64_to_i64(s.cancelled_tasks));
        emit_counter(ts, pftrace_detail::kVirtualPrimTaskGroup, obj_id, 4u, "cancelled", 2u,
                     static_cast<int64_t>(s.cancelled ? 1 : 0));
        emit_counter(ts, pftrace_detail::kVirtualPrimTaskGroup, obj_id, 5u, "has_error", 2u,
                     static_cast<int64_t>(s.has_error ? 1 : 0));
    }

    const std::string& data() const noexcept { return out_.data(); }
    std::string take() noexcept { return out_.take(); }

private:
    uint64_t ensure_header_and_prim(uint64_t ts_ns, uint8_t prim, uint32_t obj_id) {
        const uint64_t mono_ts = (ts_ns >= last_ts_ns_) ? ts_ns : last_ts_ns_;
        last_ts_ns_ = mono_ts;
        if (!header_emitted_) {
            header_emitted_ = true;
            WireWriter pkt0;
            pkt0.write_uint64(8u, mono_ts);
            pkt0.write_uint32(10u, pftrace_detail::kTrustedSeqId);
            pkt0.write_uint32(13u, pftrace_detail::kSeqIncrementalStateCleared);
            pkt0.write_uint32(58u, pftrace_detail::kClockMonotonic);
            out_.write_trace_packet(pkt0);
            pftrace_detail::emit_process_descriptor(out_, mono_ts, process_name_.c_str());
        }
        const uint64_t puuid = pftrace_detail::prim_uuid(prim, obj_id);
        if (seen_prims_.insert(puuid)) {
            pftrace_detail::emit_prim_descriptor(out_, mono_ts, prim, obj_id);
            pftrace_detail::emit_child_track_descriptor(
                out_, mono_ts, pftrace_detail::marker_uuid(prim, obj_id),
                puuid, "Events");
        }
        return mono_ts;
    }

    void emit_counter(uint64_t ts_ns, uint8_t prim, uint32_t obj_id,
                      uint32_t cidx, std::string_view name, uint32_t unit, int64_t value) {
        const uint64_t cuuid = pftrace_detail::counter_uuid(prim, obj_id, cidx);
        if (seen_counters_.insert(cuuid)) {
            pftrace_detail::emit_counter_track_descriptor(
                out_, ts_ns, cuuid, pftrace_detail::prim_uuid(prim, obj_id), name, unit);
        }
        WireWriter te;
        te.write_uint32(9u, 4u); // TYPE_COUNTER
        te.write_uint64(11u, cuuid);
        te.write_int64(30u, value);

        WireWriter pkt;
        pkt.write_uint64(8u, ts_ns);
        pkt.write_uint32(10u, pftrace_detail::kTrustedSeqId);
        pkt.write_message(11u, te);
        pkt.write_uint32(58u, pftrace_detail::kClockMonotonic);
        out_.write_trace_packet(pkt);
    }

    static void append_inline_uint(WireWriter& te, std::string_view k, uint64_t v) {
        WireWriter a;
        a.write_string(10u, k);
        a.write_uint64(3u, v);
        te.write_message(4u, a);
    }

    static void append_inline_int(WireWriter& te, std::string_view k, int64_t v) {
        WireWriter a;
        a.write_string(10u, k);
        a.write_int64(4u, v);
        te.write_message(4u, a);
    }

    static void append_inline_str(WireWriter& te, std::string_view k, std::string_view v) {
        WireWriter a;
        a.write_string(10u, k);
        a.write_string(6u, v);
        te.write_message(4u, a);
    }

    WireWriter out_;
    std::string process_name_{"sluice"};
    pftrace_detail::FixedUuidCache<64u, 4u> seen_prims_;    // 256-slot O(1) cache
    pftrace_detail::FixedUuidCache<128u, 4u> seen_counters_; // 512-slot O(1) cache
    bool header_emitted_ = false;
    uint64_t last_ts_ns_ = 0u;
};

// Batch/offline Perfetto .pftrace builder with full parity to tools/sluice_trace_analyze.py:
// - InternedData table on packet #0 (sequence_flags = SEQ_INCREMENTAL_STATE_CLEARED)
// - Strict LIFO greedy interval-graph lane packing per (primitive, obj_id)
// - 1-to-N cause_id cancellation stars via unique per-edge flow_ids / terminating_flow_ids
// - Monotonic non-decreasing TracePacket timestamps (zero-duration END stays paired with BEGIN)
// - Direct Gate/Lane utilization counter snapshots
class PftraceBuilder {
public:
    explicit PftraceBuilder(const char* process_name = "sluice")
        : process_name_(process_name != nullptr ? process_name : "sluice") {}

    void clear() {
        events_.clear();
        counter_samples_.clear();
    }

    void add_event(const slc_trace_event_t& ev) {
        events_.push_back(ev);
    }

    void add_events(const slc_trace_event_t* data, std::size_t count) {
        if (data != nullptr && count > 0u) {
            events_.insert(events_.end(), data, data + count);
        }
    }

    void record_gate_stats(uint64_t ts_ns, uint32_t obj_id, const slc_gate_stats_t& s) {
        const uint64_t queued_total =
            (s.queued_slow > (UINT64_MAX - s.queued_fast)) ? UINT64_MAX : (s.queued_fast + s.queued_slow);
        counter_samples_.push_back({ts_ns, SLC_TRACE_PRIM_GATE, obj_id, 1u, "used_bytes", 3u, s.used_bytes});
        counter_samples_.push_back({ts_ns, SLC_TRACE_PRIM_GATE, obj_id, 2u, "used_slow_bytes", 3u, s.used_slow_bytes});
        counter_samples_.push_back({ts_ns, SLC_TRACE_PRIM_GATE, obj_id, 3u, "queued_bytes", 3u, s.queued_bytes});
        counter_samples_.push_back({ts_ns, SLC_TRACE_PRIM_GATE, obj_id, 4u, "active_leases", 2u,
                                    detail::clamp_u64_to_i64(s.active_leases)});
        counter_samples_.push_back({ts_ns, SLC_TRACE_PRIM_GATE, obj_id, 5u, "queued_waiters", 2u,
                                    detail::clamp_u64_to_i64(queued_total)});
    }

    void record_lane_stats(uint64_t ts_ns, uint32_t obj_id, const slc_lane_stats_t& s) {
        const uint64_t queued_total =
            (s.queued_slow > (UINT64_MAX - s.queued_fast)) ? UINT64_MAX : (s.queued_fast + s.queued_slow);
        counter_samples_.push_back({ts_ns, SLC_TRACE_PRIM_LANE, obj_id, 1u, "active_permits", 2u,
                                    static_cast<int64_t>(s.active_permits)});
        counter_samples_.push_back({ts_ns, SLC_TRACE_PRIM_LANE, obj_id, 2u, "active_limit_k", 2u,
                                    static_cast<int64_t>(s.active_limit_k)});
        counter_samples_.push_back({ts_ns, SLC_TRACE_PRIM_LANE, obj_id, 3u, "queued_waiters", 2u,
                                    detail::clamp_u64_to_i64(queued_total)});
    }

    template <typename StatsT>
    void record_micro_pool_stats(uint64_t ts_ns, uint32_t obj_id, const StatsT& stats) {
        const MicroPoolSnapshot s = to_micro_pool_snapshot(stats);
        counter_samples_.push_back({ts_ns, pftrace_detail::kVirtualPrimMicroPool, obj_id, 1u, "parked_workers", 2u,
                                    static_cast<int64_t>(s.parked_workers)});
        counter_samples_.push_back({ts_ns, pftrace_detail::kVirtualPrimMicroPool, obj_id, 2u, "active_searchers", 2u,
                                    static_cast<int64_t>(s.active_searchers)});
        counter_samples_.push_back({ts_ns, pftrace_detail::kVirtualPrimMicroPool, obj_id, 3u, "tasks_executed", 2u,
                                    detail::clamp_u64_to_i64(s.tasks_executed)});
        counter_samples_.push_back({ts_ns, pftrace_detail::kVirtualPrimMicroPool, obj_id, 4u, "steals_succeeded", 2u,
                                    detail::clamp_u64_to_i64(s.steals_succeeded)});
    }

    template <typename StatsT>
    void record_sharded_byte_cache_stats(uint64_t ts_ns, uint32_t obj_id, const StatsT& stats) {
        const ShardedByteCacheSnapshot s = to_sharded_byte_cache_snapshot(stats);
        counter_samples_.push_back({ts_ns, pftrace_detail::kVirtualPrimByteCache, obj_id, 1u, "total_backing_bytes", 3u,
                                    s.total_backing_bytes});
        counter_samples_.push_back({ts_ns, pftrace_detail::kVirtualPrimByteCache, obj_id, 2u, "total_cached_idle", 3u,
                                    s.total_cached_idle});
        counter_samples_.push_back({ts_ns, pftrace_detail::kVirtualPrimByteCache, obj_id, 3u, "fast_hits", 2u,
                                    detail::clamp_u64_to_i64(s.fast_hits)});
    }

    template <typename StatsT>
    void record_net_loop_stats(uint64_t ts_ns, uint32_t obj_id, const StatsT& stats) {
        const NetLoopSnapshot s = to_net_loop_snapshot(stats);
        counter_samples_.push_back({ts_ns, pftrace_detail::kVirtualPrimNetLoop, obj_id, 1u, "active_fds", 2u,
                                    static_cast<int64_t>(s.active_fds)});
        counter_samples_.push_back({ts_ns, pftrace_detail::kVirtualPrimNetLoop, obj_id, 2u, "active_ops", 2u,
                                    static_cast<int64_t>(s.active_ops)});
        counter_samples_.push_back({ts_ns, pftrace_detail::kVirtualPrimNetLoop, obj_id, 3u, "read_throttles", 2u,
                                    detail::clamp_u64_to_i64(s.read_throttles)});
        counter_samples_.push_back({ts_ns, pftrace_detail::kVirtualPrimNetLoop, obj_id, 4u, "bytes_read", 3u,
                                    detail::clamp_u64_to_i64(s.bytes_read)});
        counter_samples_.push_back({ts_ns, pftrace_detail::kVirtualPrimNetLoop, obj_id, 5u, "bytes_written", 3u,
                                    detail::clamp_u64_to_i64(s.bytes_written)});
    }

    template <typename StatsT>
    void record_circuit_breaker_stats(uint64_t ts_ns, uint32_t obj_id, const StatsT& stats) {
        const CircuitBreakerSnapshot s = to_circuit_breaker_snapshot(stats);
        counter_samples_.push_back({ts_ns, pftrace_detail::kVirtualPrimCircuitBreaker, obj_id, 1u, "state", 2u,
                                    static_cast<int64_t>(s.state)});
        counter_samples_.push_back({ts_ns, pftrace_detail::kVirtualPrimCircuitBreaker, obj_id, 2u, "half_open_inflight", 2u,
                                    static_cast<int64_t>(s.half_open_inflight)});
        counter_samples_.push_back({ts_ns, pftrace_detail::kVirtualPrimCircuitBreaker, obj_id, 3u, "rejected_open", 2u,
                                    detail::clamp_u64_to_i64(s.rejected_open)});
        counter_samples_.push_back({ts_ns, pftrace_detail::kVirtualPrimCircuitBreaker, obj_id, 4u, "transitions_to_open", 2u,
                                    detail::clamp_u64_to_i64(s.transitions_to_open)});
    }

    template <typename StatsT>
    void record_retry_budget_stats(uint64_t ts_ns, uint32_t obj_id, const StatsT& stats) {
        const RetryBudgetSnapshot s = to_retry_budget_snapshot(stats);
        counter_samples_.push_back({ts_ns, pftrace_detail::kVirtualPrimRetryBudget, obj_id, 1u, "tokens", 2u,
                                    detail::clamp_u64_to_i64(s.tokens)});
        counter_samples_.push_back({ts_ns, pftrace_detail::kVirtualPrimRetryBudget, obj_id, 2u, "retries_allowed_budget", 2u,
                                    detail::clamp_u64_to_i64(s.retries_allowed_budget)});
        counter_samples_.push_back({ts_ns, pftrace_detail::kVirtualPrimRetryBudget, obj_id, 3u, "retries_rejected", 2u,
                                    detail::clamp_u64_to_i64(s.retries_rejected)});
    }

    template <typename StatsT>
    void record_gcra_rate_limiter_stats(uint64_t ts_ns, uint32_t obj_id, const StatsT& stats) {
        const GcraRateLimiterSnapshot s = to_gcra_rate_limiter_snapshot(stats);
        counter_samples_.push_back({ts_ns, pftrace_detail::kVirtualPrimGcraLimiter, obj_id, 1u, "remaining_burst_units", 2u,
                                    detail::clamp_u64_to_i64(s.remaining_burst_units)});
        counter_samples_.push_back({ts_ns, pftrace_detail::kVirtualPrimGcraLimiter, obj_id, 2u, "debt_ns", 1u,
                                    detail::clamp_u64_to_i64(s.debt_ns)});
    }

    template <typename StatsT>
    void record_adaptive_controller_stats(uint64_t ts_ns, uint32_t obj_id, const StatsT& stats) {
        const AdaptiveControllerSnapshot s = to_adaptive_controller_snapshot(stats);
        counter_samples_.push_back({ts_ns, pftrace_detail::kVirtualPrimAdaptiveCtrl, obj_id, 1u, "current_limit", 2u,
                                    detail::clamp_u64_to_i64(s.current_limit)});
        counter_samples_.push_back({ts_ns, pftrace_detail::kVirtualPrimAdaptiveCtrl, obj_id, 2u, "fast_reserve", 2u,
                                    detail::clamp_u64_to_i64(s.fast_reserve)});
        counter_samples_.push_back({ts_ns, pftrace_detail::kVirtualPrimAdaptiveCtrl, obj_id, 3u, "observed_latency_ns", 1u,
                                    detail::us_to_nonnegative_ns_i64(s.observed_latency_us)});
        counter_samples_.push_back({ts_ns, pftrace_detail::kVirtualPrimAdaptiveCtrl, obj_id, 4u, "total_applied", 2u,
                                    detail::clamp_u64_to_i64(s.total_applied)});
    }

    template <typename StatsT>
    void record_codel_shedder_stats(uint64_t ts_ns, uint32_t obj_id, const StatsT& stats) {
        const CodelShedderSnapshot s = to_codel_shedder_snapshot(stats);
        counter_samples_.push_back({ts_ns, pftrace_detail::kVirtualPrimCodel, obj_id, 1u, "dropping", 2u,
                                    static_cast<int64_t>(s.dropping ? 1 : 0)});
        counter_samples_.push_back({ts_ns, pftrace_detail::kVirtualPrimCodel, obj_id, 2u, "drop_count", 2u,
                                    static_cast<int64_t>(s.drop_count)});
        counter_samples_.push_back({ts_ns, pftrace_detail::kVirtualPrimCodel, obj_id, 3u, "min_sojourn_ns", 1u,
                                    detail::clamp_u64_to_i64(s.min_sojourn_ns)});
        counter_samples_.push_back({ts_ns, pftrace_detail::kVirtualPrimCodel, obj_id, 4u, "total_shed", 2u,
                                    detail::clamp_u64_to_i64(s.total_shed)});
        counter_samples_.push_back({ts_ns, pftrace_detail::kVirtualPrimCodel, obj_id, 5u, "total_lifo_preferred", 2u,
                                    detail::clamp_u64_to_i64(s.total_lifo_preferred)});
        counter_samples_.push_back({ts_ns, pftrace_detail::kVirtualPrimCodel, obj_id, 6u, "drop_transitions", 2u,
                                    detail::clamp_u64_to_i64(s.drop_transitions)});
    }

    template <typename StatsT>
    void record_hedge_controller_stats(uint64_t ts_ns, uint32_t obj_id, const StatsT& stats) {
        const HedgeControllerSnapshot s = to_hedge_controller_snapshot(stats);
        counter_samples_.push_back({ts_ns, pftrace_detail::kVirtualPrimHedge, obj_id, 1u, "primary_recorded", 2u,
                                    detail::clamp_u64_to_i64(s.primary_recorded)});
        counter_samples_.push_back({ts_ns, pftrace_detail::kVirtualPrimHedge, obj_id, 2u, "hedges_allowed", 2u,
                                    detail::clamp_u64_to_i64(s.hedges_allowed)});
        counter_samples_.push_back({ts_ns, pftrace_detail::kVirtualPrimHedge, obj_id, 3u, "hedges_rejected", 2u,
                                    detail::clamp_u64_to_i64(s.hedges_rejected)});
        counter_samples_.push_back({ts_ns, pftrace_detail::kVirtualPrimHedge, obj_id, 4u, "tokens_available", 2u,
                                    detail::clamp_u64_to_i64(s.tokens_available)});
        counter_samples_.push_back({ts_ns, pftrace_detail::kVirtualPrimHedge, obj_id, 5u, "active_window_hedges", 2u,
                                    detail::clamp_u64_to_i64(s.active_window_hedges)});
    }

    template <typename StatsT>
    void record_ipc_ring_stats(uint64_t ts_ns, uint32_t obj_id, const StatsT& stats) {
        const IpcRingSnapshot s = to_ipc_ring_snapshot(stats);
        counter_samples_.push_back({ts_ns, pftrace_detail::kVirtualPrimIpcRing, obj_id, 1u, "used_bytes", 3u,
                                    detail::clamp_u64_to_i64(s.used_bytes)});
        counter_samples_.push_back({ts_ns, pftrace_detail::kVirtualPrimIpcRing, obj_id, 2u, "data_capacity", 3u,
                                    detail::clamp_u64_to_i64(s.data_capacity)});
        counter_samples_.push_back({ts_ns, pftrace_detail::kVirtualPrimIpcRing, obj_id, 3u, "frames_committed", 2u,
                                    detail::clamp_u64_to_i64(s.frames_committed)});
        counter_samples_.push_back({ts_ns, pftrace_detail::kVirtualPrimIpcRing, obj_id, 4u, "frames_consumed", 2u,
                                    detail::clamp_u64_to_i64(s.frames_consumed)});
        counter_samples_.push_back({ts_ns, pftrace_detail::kVirtualPrimIpcRing, obj_id, 5u, "epoch", 2u,
                                    detail::clamp_u64_to_i64(s.epoch)});
    }

    template <typename StatsT>
    void record_weighted_fair_quota_stats(uint64_t ts_ns, uint32_t obj_id, const StatsT& stats) {
        const WeightedFairQuotaSnapshot s = to_weighted_fair_quota_snapshot(stats);
        counter_samples_.push_back({ts_ns, pftrace_detail::kVirtualPrimWfq, obj_id, 1u, "registered_tenants", 2u,
                                    static_cast<int64_t>(s.registered_tenants)});
        counter_samples_.push_back({ts_ns, pftrace_detail::kVirtualPrimWfq, obj_id, 2u, "total_acquired_units", 2u,
                                    detail::clamp_u64_to_i64(s.total_acquired_units)});
        counter_samples_.push_back({ts_ns, pftrace_detail::kVirtualPrimWfq, obj_id, 3u, "total_borrowed_units", 2u,
                                    detail::clamp_u64_to_i64(s.total_borrowed_units)});
        counter_samples_.push_back({ts_ns, pftrace_detail::kVirtualPrimWfq, obj_id, 4u, "total_rejected_requests", 2u,
                                    detail::clamp_u64_to_i64(s.total_rejected_requests)});
    }

    template <typename StatsT>
    void record_tenant_concurrency_quota_stats(uint64_t ts_ns, uint32_t obj_id, const StatsT& stats) {
        const TenantConcurrencyQuotaSnapshot s = to_tenant_concurrency_quota_snapshot(stats);
        counter_samples_.push_back({ts_ns, pftrace_detail::kVirtualPrimTenantQuota, obj_id, 1u, "current_inflight", 2u,
                                    detail::clamp_u64_to_i64(s.current_inflight)});
        counter_samples_.push_back({ts_ns, pftrace_detail::kVirtualPrimTenantQuota, obj_id, 2u, "max_inflight", 2u,
                                    detail::clamp_u64_to_i64(s.max_inflight)});
        counter_samples_.push_back({ts_ns, pftrace_detail::kVirtualPrimTenantQuota, obj_id, 3u, "current_bytes", 3u,
                                    detail::clamp_u64_to_i64(s.current_bytes)});
        counter_samples_.push_back({ts_ns, pftrace_detail::kVirtualPrimTenantQuota, obj_id, 4u, "max_bytes", 3u,
                                    detail::clamp_u64_to_i64(s.max_bytes)});
        counter_samples_.push_back({ts_ns, pftrace_detail::kVirtualPrimTenantQuota, obj_id, 5u, "rejected_requests", 2u,
                                    detail::clamp_u64_to_i64(s.rejected_requests)});
    }

    template <typename StatsT>
    void record_priority_load_shedder_stats(uint64_t ts_ns, uint32_t obj_id, const StatsT& stats) {
        const PriorityLoadShedderSnapshot s = to_priority_load_shedder_snapshot(stats);
        counter_samples_.push_back({ts_ns, pftrace_detail::kVirtualPrimPriorityShedder, obj_id, 1u, "total_dequeued", 2u,
                                    detail::clamp_u64_to_i64(s.total_dequeued)});
        counter_samples_.push_back({ts_ns, pftrace_detail::kVirtualPrimPriorityShedder, obj_id, 2u, "total_accepted", 2u,
                                    detail::clamp_u64_to_i64(s.total_accepted)});
        counter_samples_.push_back({ts_ns, pftrace_detail::kVirtualPrimPriorityShedder, obj_id, 3u, "total_shed", 2u,
                                    detail::clamp_u64_to_i64(s.total_shed)});
        counter_samples_.push_back({ts_ns, pftrace_detail::kVirtualPrimPriorityShedder, obj_id, 4u, "total_prefer_lifo", 2u,
                                    detail::clamp_u64_to_i64(s.total_prefer_lifo)});
    }

    template <typename StatsT>
    void record_committer_ingress_stats(uint64_t ts_ns, uint32_t obj_id, const StatsT& stats) {
        const CommitterIngressSnapshot s = to_committer_ingress_snapshot(stats);
        counter_samples_.push_back({ts_ns, pftrace_detail::kVirtualPrimCommitterIngress, obj_id, 1u, "slow_budget_scale_permille", 2u,
                                    static_cast<int64_t>(s.slow_budget_scale_permille)});
        counter_samples_.push_back({ts_ns, pftrace_detail::kVirtualPrimCommitterIngress, obj_id, 2u, "recommended_fast_reserve_bytes", 3u,
                                    detail::clamp_u64_to_i64(s.recommended_fast_reserve_bytes)});
        counter_samples_.push_back({ts_ns, pftrace_detail::kVirtualPrimCommitterIngress, obj_id, 3u, "hol_stalled", 2u,
                                    static_cast<int64_t>(s.hol_stalled ? 1 : 0)});
        counter_samples_.push_back({ts_ns, pftrace_detail::kVirtualPrimCommitterIngress, obj_id, 4u, "stall_ns", 1u,
                                    detail::clamp_u64_to_i64(s.stall_ns)});
        counter_samples_.push_back({ts_ns, pftrace_detail::kVirtualPrimCommitterIngress, obj_id, 5u, "window_occupancy_permille", 2u,
                                    static_cast<int64_t>(s.window_occupancy_permille)});
    }

    template <typename StatsT>
    void record_shm_slab_pool_stats(uint64_t ts_ns, uint32_t obj_id, const StatsT& stats) {
        const ShmSlabPoolSnapshot s = to_shm_slab_pool_snapshot(stats);
        counter_samples_.push_back({ts_ns, pftrace_detail::kVirtualPrimShmSlabPool, obj_id, 1u, "active_slots", 2u,
                                    static_cast<int64_t>(s.active_slots)});
        counter_samples_.push_back({ts_ns, pftrace_detail::kVirtualPrimShmSlabPool, obj_id, 2u, "slot_count", 2u,
                                    static_cast<int64_t>(s.slot_count)});
        counter_samples_.push_back({ts_ns, pftrace_detail::kVirtualPrimShmSlabPool, obj_id, 3u, "alloc_count", 2u,
                                    detail::clamp_u64_to_i64(s.alloc_count)});
        counter_samples_.push_back({ts_ns, pftrace_detail::kVirtualPrimShmSlabPool, obj_id, 4u, "release_count", 2u,
                                    detail::clamp_u64_to_i64(s.release_count)});
        counter_samples_.push_back({ts_ns, pftrace_detail::kVirtualPrimShmSlabPool, obj_id, 5u, "reclaim_count", 2u,
                                    detail::clamp_u64_to_i64(s.reclaim_count)});
    }

    template <typename StatsT>
    void record_task_group_stats(uint64_t ts_ns, uint32_t obj_id, const StatsT& stats) {
        const TaskGroupSnapshot s = to_task_group_snapshot(stats);
        counter_samples_.push_back({ts_ns, pftrace_detail::kVirtualPrimTaskGroup, obj_id, 1u, "active_tasks", 2u,
                                    static_cast<int64_t>(s.active_tasks)});
        counter_samples_.push_back({ts_ns, pftrace_detail::kVirtualPrimTaskGroup, obj_id, 2u, "completed_tasks", 2u,
                                    detail::clamp_u64_to_i64(s.completed_tasks)});
        counter_samples_.push_back({ts_ns, pftrace_detail::kVirtualPrimTaskGroup, obj_id, 3u, "cancelled_tasks", 2u,
                                    detail::clamp_u64_to_i64(s.cancelled_tasks)});
        counter_samples_.push_back({ts_ns, pftrace_detail::kVirtualPrimTaskGroup, obj_id, 4u, "cancelled", 2u,
                                    static_cast<int64_t>(s.cancelled ? 1 : 0)});
        counter_samples_.push_back({ts_ns, pftrace_detail::kVirtualPrimTaskGroup, obj_id, 5u, "has_error", 2u,
                                    static_cast<int64_t>(s.has_error ? 1 : 0)});
    }

    std::string build() const {
        struct Span {
            std::string_view stage;
            uint8_t prim;
            uint32_t obj_id;
            uint64_t ticket;
            uint64_t ord;
            uint32_t group_id;
            uint64_t cause_id;
            uint64_t start_ts_ns;
            uint64_t end_ts_ns;
            slc_err_t status;
            uint8_t wait_reason;
            uint8_t wake_reason;
            uint8_t cancel_source;
            bool cancelled;
        };

        struct ScheduledPkt {
            uint64_t ts_ns;
            uint32_t order;
            uint64_t tie;
            std::string pkt;
        };

        // Sort raw events by monotonic event_seq (preferred), then ts_ns, then index
        std::vector<std::size_t> order_idx(events_.size());
        bool has_any_seq = false;
        for (std::size_t i = 0u; i < events_.size(); ++i) {
            order_idx[i] = i;
            if (events_[i].event_seq > 0u) {
                has_any_seq = true;
            }
        }
        std::sort(order_idx.begin(), order_idx.end(), [&](std::size_t a, std::size_t b) {
            const auto& ea = events_[a];
            const auto& eb = events_[b];
            if (has_any_seq) {
                const int ga = (ea.event_seq > 0u) ? 0 : 1;
                const int gb = (eb.event_seq > 0u) ? 0 : 1;
                if (ga != gb) return ga < gb;
                if (ea.event_seq != eb.event_seq) return ea.event_seq < eb.event_seq;
            }
            if (ea.ts_ns != eb.ts_ns) return ea.ts_ns < eb.ts_ns;
            return a < b;
        });

        uint64_t base_ts_ns = UINT64_MAX;
        for (const auto& ev : events_) {
            if (ev.ts_ns < base_ts_ns) base_ts_ns = ev.ts_ns;
        }
        for (const auto& cs : counter_samples_) {
            if (cs.ts_ns < base_ts_ns) base_ts_ns = cs.ts_ns;
        }
        if (base_ts_ns == UINT64_MAX) {
            base_ts_ns = 0u;
        }

        // Pair events into 5-stage spans + markers
        std::vector<Span> spans;
        std::vector<slc_trace_event_t> markers;
        std::map<std::pair<uint32_t, uint64_t>, slc_trace_event_t> gate_wait_open;
        std::map<std::pair<uint32_t, uint64_t>, slc_trace_event_t> lane_wait_open;
        std::map<std::pair<uint32_t, uint64_t>, slc_trace_event_t> queue_open;
        std::map<std::tuple<uint8_t, uint32_t, uint64_t>, slc_trace_event_t> exec_open;
        std::map<std::pair<uint32_t, uint64_t>, slc_trace_event_t> commit_reorder_open;
        std::map<std::pair<uint32_t, uint64_t>, slc_trace_event_t> commit_window_open;

        auto make_span = [](std::string_view stage, const slc_trace_event_t& st,
                            const slc_trace_event_t& en) -> Span {
            const uint64_t end_ts = (en.ts_ns >= st.ts_ns) ? en.ts_ns : st.ts_ns;
            return Span{
                stage,
                st.primitive,
                st.obj_id,
                st.ticket_id,
                pftrace_detail::exact_ordinal64(st),
                (st.group_id != 0u) ? st.group_id : en.group_id,
                (en.cause_id != 0u) ? en.cause_id : st.cause_id,
                st.ts_ns,
                end_ts,
                en.status_code,
                st.wait_reason,
                en.wake_reason,
                en.cancel_source,
                (en.kind == SLC_TRACE_EV_CANCELLED) || (en.status_code < 0)
            };
        };

        for (std::size_t idx : order_idx) {
            const auto& ev = events_[idx];
            if (ev.kind == SLC_TRACE_EV_FAST_GRANT || ev.kind == SLC_TRACE_EV_CANCEL_TRIGGER) {
                markers.push_back(ev);
                continue;
            }
            if (ev.kind == SLC_TRACE_EV_CANCELLED) {
                markers.push_back(ev);
            }

            const auto key = std::make_pair(ev.obj_id, ev.ticket_id);
            const auto ekey = std::make_tuple(ev.primitive, ev.obj_id, ev.ticket_id);
            const uint64_t ord64 = pftrace_detail::exact_ordinal64(ev);

            if (ev.primitive == SLC_TRACE_PRIM_GATE) {
                if (ev.kind == SLC_TRACE_EV_WAITING && ev.ticket_id != 0u &&
                    (ev.wait_reason == SLC_WAIT_REASON_GATE_BUDGET ||
                     ev.wait_reason == SLC_WAIT_REASON_GATE_FIFO_OR_THROTTLE)) {
                    gate_wait_open[key] = ev;
                } else if (ev.kind == SLC_TRACE_EV_WOKEN || ev.kind == SLC_TRACE_EV_CANCELLED) {
                    auto it = gate_wait_open.find(key);
                    if (it != gate_wait_open.end()) {
                        spans.push_back(make_span("GateWait", it->second, ev));
                        gate_wait_open.erase(it);
                    }
                }
            } else if (ev.primitive == SLC_TRACE_PRIM_LANE) {
                if (ev.kind == SLC_TRACE_EV_WAITING && ev.ticket_id != 0u &&
                    (ev.wait_reason == SLC_WAIT_REASON_LANE_PERMIT ||
                     ev.wait_reason == SLC_WAIT_REASON_LANE_FIFO_OR_THROTTLE)) {
                    lane_wait_open[key] = ev;
                } else if (ev.kind == SLC_TRACE_EV_WOKEN || ev.kind == SLC_TRACE_EV_CANCELLED) {
                    auto it = lane_wait_open.find(key);
                    if (it != lane_wait_open.end()) {
                        spans.push_back(make_span("LaneWait", it->second, ev));
                        lane_wait_open.erase(it);
                    }
                } else if (ev.kind == SLC_TRACE_EV_STARTED && ev.ticket_id != 0u) {
                    exec_open[ekey] = ev;
                } else if (ev.kind == SLC_TRACE_EV_FINISHED && ev.ticket_id != 0u &&
                           (ev.flags & SLC_TRACE_FLAG_SKIPPED_CANCELLED) == 0u) {
                    auto it = exec_open.find(ekey);
                    if (it != exec_open.end()) {
                        spans.push_back(make_span("Exec", it->second, ev));
                        exec_open.erase(it);
                    }
                }
            } else if (ev.primitive == SLC_TRACE_PRIM_ENGINE) {
                if (ev.kind == SLC_TRACE_EV_ENQUEUED && ev.ticket_id != 0u &&
                    (ev.wait_reason == SLC_WAIT_REASON_NONE ||
                     ev.wait_reason == SLC_WAIT_REASON_ENGINE_QUEUE)) {
                    queue_open[key] = ev;
                } else if (ev.kind == SLC_TRACE_EV_RUNNABLE && ev.ticket_id != 0u) {
                    auto it = queue_open.find(key);
                    if (it != queue_open.end()) {
                        spans.push_back(make_span("QueueWait", it->second, ev));
                        queue_open.erase(it);
                    }
                } else if (ev.kind == SLC_TRACE_EV_STARTED && ev.ticket_id != 0u) {
                    exec_open[ekey] = ev;
                } else if (ev.kind == SLC_TRACE_EV_FINISHED && ev.ticket_id != 0u &&
                           (ev.flags & SLC_TRACE_FLAG_SKIPPED_CANCELLED) == 0u) {
                    auto it = exec_open.find(ekey);
                    if (it != exec_open.end()) {
                        spans.push_back(make_span("Exec", it->second, ev));
                        exec_open.erase(it);
                    }
                }
            } else if (ev.primitive == SLC_TRACE_PRIM_COMMITTER) {
                const auto rkey = std::make_pair(ev.obj_id, ord64);
                if (ev.kind == SLC_TRACE_EV_WAITING &&
                    ev.wait_reason == SLC_WAIT_REASON_COMMITTER_REORDER_GAP) {
                    commit_reorder_open[rkey] = ev;
                } else if (ev.kind == SLC_TRACE_EV_WAITING && ev.ticket_id != 0u &&
                           ev.wait_reason == SLC_WAIT_REASON_COMMITTER_WINDOW) {
                    commit_window_open[key] = ev;
                } else if (ev.kind == SLC_TRACE_EV_WOKEN && ev.ticket_id != 0u) {
                    auto it = commit_window_open.find(key);
                    if (it != commit_window_open.end()) {
                        spans.push_back(make_span("CommitWindow", it->second, ev));
                        commit_window_open.erase(it);
                    }
                } else if (ev.kind == SLC_TRACE_EV_STARTED) {
                    auto it = commit_reorder_open.find(rkey);
                    if (it != commit_reorder_open.end()) {
                        spans.push_back(make_span("CommitReorder", it->second, ev));
                        commit_reorder_open.erase(it);
                    }
                    if (ev.ticket_id != 0u) {
                        exec_open[ekey] = ev;
                    }
                } else if (ev.kind == SLC_TRACE_EV_FINISHED && ev.ticket_id != 0u &&
                           (ev.flags & SLC_TRACE_FLAG_SKIPPED_CANCELLED) == 0u) {
                    auto it = exec_open.find(ekey);
                    if (it != exec_open.end()) {
                        spans.push_back(make_span("Exec", it->second, ev));
                        exec_open.erase(it);
                    }
                } else if (ev.kind == SLC_TRACE_EV_CANCELLED) {
                    bool matched_win = false;
                    if (ev.ticket_id != 0u) {
                        auto it = commit_window_open.find(key);
                        if (it != commit_window_open.end()) {
                            spans.push_back(make_span("CommitWindow", it->second, ev));
                            commit_window_open.erase(it);
                            matched_win = true;
                        }
                    }
                    if (!matched_win) {
                        auto it = commit_reorder_open.find(rkey);
                        if (it != commit_reorder_open.end()) {
                            spans.push_back(make_span("CommitReorder", it->second, ev));
                            commit_reorder_open.erase(it);
                        }
                    }
                }
            } else {
                if (ev.kind == SLC_TRACE_EV_STARTED && ev.ticket_id != 0u) {
                    exec_open[ekey] = ev;
                } else if (ev.kind == SLC_TRACE_EV_FINISHED && ev.ticket_id != 0u &&
                           (ev.flags & SLC_TRACE_FLAG_SKIPPED_CANCELLED) == 0u) {
                    auto it = exec_open.find(ekey);
                    if (it != exec_open.end()) {
                        spans.push_back(make_span("Exec", it->second, ev));
                        exec_open.erase(it);
                    }
                }
            }
        }

        // Interning tables
        std::map<std::string, uint64_t> cat_iids;
        std::map<std::string, uint64_t> name_iids;
        std::map<std::string, uint32_t> ann_name_iids;
        auto intern_u64 = [](std::map<std::string, uint64_t>& tbl, std::string_view s) -> uint64_t {
            std::string key(s);
            auto it = tbl.find(key);
            if (it != tbl.end()) return it->second;
            const uint64_t id = static_cast<uint64_t>(tbl.size()) + 1u;
            tbl.emplace(std::move(key), id);
            return id;
        };
        auto intern_u32 = [](std::map<std::string, uint32_t>& tbl, std::string_view s) -> uint32_t {
            std::string key(s);
            auto it = tbl.find(key);
            if (it != tbl.end()) return it->second;
            const uint32_t id = static_cast<uint32_t>(tbl.size()) + 1u;
            tbl.emplace(std::move(key), id);
            return id;
        };

        auto add_ann_u64 = [&](WireWriter& te, std::string_view k, uint64_t v) {
            WireWriter a;
            a.write_uint64(1u, intern_u32(ann_name_iids, k));
            a.write_uint64(3u, v);
            te.write_message(4u, a);
        };
        auto add_ann_i64 = [&](WireWriter& te, std::string_view k, int64_t v) {
            WireWriter a;
            a.write_uint64(1u, intern_u32(ann_name_iids, k));
            a.write_int64(4u, v);
            te.write_message(4u, a);
        };
        auto add_ann_str = [&](WireWriter& te, std::string_view k, std::string_view v) {
            WireWriter a;
            a.write_uint64(1u, intern_u32(ann_name_iids, k));
            a.write_string(6u, v);
            te.write_message(4u, a);
        };
        auto add_ann_bool = [&](WireWriter& te, std::string_view k, bool v) {
            WireWriter a;
            a.write_uint64(1u, intern_u32(ann_name_iids, k));
            a.write_bool(2u, v);
            te.write_message(4u, a);
        };

        auto make_pkt = [&](uint64_t ts_ns, const WireWriter& te) -> std::string {
            WireWriter pkt;
            pkt.write_uint64(8u, ts_ns);
            pkt.write_uint32(10u, pftrace_detail::kTrustedSeqId);
            pkt.write_message(11u, te);
            pkt.write_uint32(13u, pftrace_detail::kSeqNeedsIncrementalState);
            pkt.write_uint32(58u, pftrace_detail::kClockMonotonic);
            return pkt.take();
        };

        // Collect all active (prim, obj_id)
        std::set<std::pair<uint8_t, uint32_t>> prim_keys;
        std::map<std::pair<uint8_t, uint32_t>, std::vector<const Span*>> spans_by_prim;
        for (const auto& s : spans) {
            auto pk = std::make_pair(s.prim, s.obj_id);
            prim_keys.insert(pk);
            spans_by_prim[pk].push_back(&s);
        }
        for (const auto& m : markers) {
            prim_keys.insert(std::make_pair(m.primitive, m.obj_id));
        }
        for (const auto& cs : counter_samples_) {
            prim_keys.insert(std::make_pair(cs.prim, cs.obj_id));
        }

        WireWriter td_stream;
        pftrace_detail::emit_process_descriptor(td_stream, base_ts_ns, process_name_.c_str());

        std::vector<ScheduledPkt> scheduled;
        uint64_t tie = 0u;
        auto schedule = [&](uint64_t ts_ns, uint32_t order, std::string pkt) {
            scheduled.push_back({ts_ns >= base_ts_ns ? ts_ns : base_ts_ns, order, ++tie, std::move(pkt)});
        };

        // Strict LIFO greedy interval-graph lane packing per primitive
        for (const auto& pk : prim_keys) {
            const uint8_t prim = pk.first;
            const uint32_t obj_id = pk.second;
            const uint64_t puuid = pftrace_detail::prim_uuid(prim, obj_id);

            pftrace_detail::emit_prim_descriptor(td_stream, base_ts_ns, prim, obj_id);
            pftrace_detail::emit_child_track_descriptor(
                td_stream, base_ts_ns, pftrace_detail::marker_uuid(prim, obj_id), puuid, "Events");

            auto it = spans_by_prim.find(pk);
            if (it == spans_by_prim.end()) {
                continue;
            }
            auto& ps = it->second;
            std::sort(ps.begin(), ps.end(), [](const Span* a, const Span* b) {
                if (a->start_ts_ns != b->start_ts_ns) return a->start_ts_ns < b->start_ts_ns;
                return a->end_ts_ns < b->end_ts_ns;
            });

            std::vector<uint64_t> lane_ends;
            std::vector<std::set<std::string_view>> lane_stages;
            std::vector<std::pair<uint32_t, const Span*>> assigned;
            assigned.reserve(ps.size());

            for (const Span* s : ps) {
                std::size_t chosen = lane_ends.size();
                for (std::size_t li = 0u; li < lane_ends.size(); ++li) {
                    if (lane_ends[li] <= s->start_ts_ns) {
                        chosen = li;
                        break;
                    }
                }
                if (chosen == lane_ends.size()) {
                    lane_ends.push_back(s->end_ts_ns);
                    lane_stages.emplace_back();
                } else {
                    lane_ends[chosen] = s->end_ts_ns;
                }
                lane_stages[chosen].insert(s->stage);
                assigned.emplace_back(static_cast<uint32_t>(chosen), s);
            }

            for (std::size_t li = 0u; li < lane_ends.size(); ++li) {
                std::string lname;
                if (lane_stages[li].size() == 1u) {
                    lname.append(*lane_stages[li].begin());
                } else {
                    lname.append("Slices");
                }
                lname.append("[lane ");
                lname.append(std::to_string(li));
                lname.push_back(']');
                pftrace_detail::emit_child_track_descriptor(
                    td_stream, base_ts_ns,
                    pftrace_detail::lane_uuid(prim, obj_id, static_cast<uint32_t>(li)),
                    puuid, lname);
            }

            for (const auto& pair_ls : assigned) {
                const uint32_t li = pair_ls.first;
                const Span& s = *pair_ls.second;
                const uint64_t luuid = pftrace_detail::lane_uuid(prim, obj_id, li);

                WireWriter te_beg;
                te_beg.write_uint64(3u, intern_u64(cat_iids, pftrace_detail::prim_name(prim)));
                add_ann_u64(te_beg, "ticket", s.ticket);
                add_ann_u64(te_beg, "ord", s.ord);
                add_ann_u64(te_beg, "group", static_cast<uint64_t>(s.group_id));
                add_ann_i64(te_beg, "status", static_cast<int64_t>(s.status));
                if (s.wait_reason != SLC_WAIT_REASON_NONE) {
                    add_ann_str(te_beg, "wait_reason", pftrace_detail::wait_reason_name(s.wait_reason));
                }
                if (s.wake_reason != SLC_WAKE_REASON_NONE) {
                    add_ann_str(te_beg, "wake_reason", pftrace_detail::wake_reason_name(s.wake_reason));
                }
                if (s.cancel_source != SLC_CANCEL_SRC_NONE) {
                    add_ann_str(te_beg, "cancel_source", pftrace_detail::cancel_source_name(s.cancel_source));
                }
                if (s.cause_id != 0u) {
                    add_ann_u64(te_beg, "cause_id", s.cause_id);
                }
                if (s.cancelled) {
                    add_ann_bool(te_beg, "cancelled", true);
                }
                te_beg.write_uint32(9u, 1u); // SLICE_BEGIN
                te_beg.write_uint64(10u, intern_u64(name_iids, s.stage));
                te_beg.write_uint64(11u, luuid);
                schedule(s.start_ts_ns, 3u, make_pkt(s.start_ts_ns, te_beg));

                WireWriter te_end;
                te_end.write_uint32(9u, 2u); // SLICE_END
                te_end.write_uint64(11u, luuid);
                const uint32_t end_order = (s.end_ts_ns == s.start_ts_ns) ? 3u : 0u;
                schedule(s.end_ts_ns, end_order, make_pkt(s.end_ts_ns, te_end));
            }
        }

        // Emit explicit counter tracks & samples
        std::set<uint64_t> emitted_counters;
        for (const auto& cs : counter_samples_) {
            const uint64_t cuuid = pftrace_detail::counter_uuid(cs.prim, cs.obj_id, cs.counter_idx);
            if (emitted_counters.insert(cuuid).second) {
                pftrace_detail::emit_counter_track_descriptor(
                    td_stream, base_ts_ns, cuuid,
                    pftrace_detail::prim_uuid(cs.prim, cs.obj_id), cs.name, cs.unit);
            }
            WireWriter te;
            te.write_uint32(9u, 4u); // TYPE_COUNTER
            te.write_uint64(11u, cuuid);
            te.write_int64(30u, cs.value);
            schedule(cs.ts_ns, 1u, make_pkt(cs.ts_ns, te));
        }

        // Group markers for 1-to-N cause_id cancellation fan-out
        std::map<uint64_t, slc_trace_event_t> triggers_by_cause;
        std::map<uint64_t, std::vector<slc_trace_event_t>> victims_by_cause;
        std::vector<slc_trace_event_t> other_markers;

        for (const auto& m : markers) {
            if (m.kind == SLC_TRACE_EV_CANCEL_TRIGGER) {
                if (m.cause_id != 0u && triggers_by_cause.find(m.cause_id) == triggers_by_cause.end()) {
                    triggers_by_cause[m.cause_id] = m;
                } else {
                    other_markers.push_back(m);
                }
            } else if (m.kind == SLC_TRACE_EV_CANCELLED && m.cause_id != 0u) {
                victims_by_cause[m.cause_id].push_back(m);
            } else {
                other_markers.push_back(m);
            }
        }

        for (const auto& m : other_markers) {
            WireWriter te;
            te.write_uint64(3u, intern_u64(cat_iids, pftrace_detail::prim_name(m.primitive)));
            add_ann_u64(te, "ticket", m.ticket_id);
            add_ann_u64(te, "ord", pftrace_detail::exact_ordinal64(m));
            add_ann_u64(te, "group", static_cast<uint64_t>(m.group_id));
            add_ann_i64(te, "status", static_cast<int64_t>(m.status_code));
            if (m.cancel_source != SLC_CANCEL_SRC_NONE) {
                add_ann_str(te, "cancel_source", pftrace_detail::cancel_source_name(m.cancel_source));
            }
            te.write_uint32(9u, 3u); // INSTANT
            te.write_uint64(10u, intern_u64(name_iids, pftrace_detail::kind_name(m.kind)));
            te.write_uint64(11u, pftrace_detail::marker_uuid(m.primitive, m.obj_id));
            schedule(m.ts_ns, 2u, make_pkt(m.ts_ns, te));
        }

        std::set<uint64_t> all_causes;
        for (const auto& kv : triggers_by_cause) all_causes.insert(kv.first);
        for (const auto& kv : victims_by_cause) all_causes.insert(kv.first);

        // Monotonic per-edge flow IDs avoid bit-truncation collisions for arbitrary 64-bit cause_id
        // and large fan-out victim counts.
        uint64_t next_edge_id = 1u;

        for (uint64_t cause : all_causes) {
            auto& victims = victims_by_cause[cause];
            std::sort(victims.begin(), victims.end(),
                      [](const slc_trace_event_t& a, const slc_trace_event_t& b) {
                          if (a.ts_ns != b.ts_ns) return a.ts_ns < b.ts_ns;
                          if (a.ticket_id != b.ticket_id) return a.ticket_id < b.ticket_id;
                          return pftrace_detail::exact_ordinal64(a) < pftrace_detail::exact_ordinal64(b);
                      });

            slc_trace_event_t tr{};
            bool synthetic = false;
            auto tit = triggers_by_cause.find(cause);
            if (tit != triggers_by_cause.end()) {
                tr = tit->second;
            } else {
                synthetic = true;
                tr.primitive = victims.front().primitive;
                tr.obj_id = victims.front().obj_id;
                tr.ts_ns = victims.front().ts_ns;
                tr.cause_id = cause;
            }
            const uint64_t tr_ts = (tr.ts_ns >= base_ts_ns) ? tr.ts_ns : base_ts_ns;
            const uint64_t tr_muuid = pftrace_detail::marker_uuid(tr.primitive, tr.obj_id);

            std::vector<uint64_t> edge_ids;
            edge_ids.reserve(victims.size());
            for (std::size_t vi = 0u; vi < victims.size(); ++vi) {
                edge_ids.push_back(next_edge_id++);
            }

            if (edge_ids.empty()) {
                WireWriter te;
                te.write_uint64(3u, intern_u64(cat_iids, pftrace_detail::prim_name(tr.primitive)));
                add_ann_u64(te, "cause_id", cause);
                add_ann_u64(te, "ticket", tr.ticket_id);
                add_ann_u64(te, "ord", pftrace_detail::exact_ordinal64(tr));
                add_ann_u64(te, "group", static_cast<uint64_t>(tr.group_id));
                add_ann_i64(te, "status", static_cast<int64_t>(tr.status_code));
                if (tr.cancel_source != SLC_CANCEL_SRC_NONE) {
                    add_ann_str(te, "cancel_source", pftrace_detail::cancel_source_name(tr.cancel_source));
                }
                te.write_uint32(9u, 3u);
                te.write_uint64(10u, intern_u64(name_iids, "CANCEL_TRIGGER"));
                te.write_uint64(11u, tr_muuid);
                schedule(tr_ts, 2u, make_pkt(tr_ts, te));
            } else {
                for (std::size_t off = 0u; off < edge_ids.size(); off += pftrace_detail::kFlowChunkSize) {
                    const std::size_t end = std::min(off + pftrace_detail::kFlowChunkSize, edge_ids.size());
                    WireWriter te;
                    te.write_uint64(3u, intern_u64(cat_iids, pftrace_detail::prim_name(tr.primitive)));
                    add_ann_u64(te, "cause_id", cause);
                    add_ann_u64(te, "victim_count", static_cast<uint64_t>(victims.size()));
                    add_ann_u64(te, "ticket", tr.ticket_id);
                    add_ann_u64(te, "ord", pftrace_detail::exact_ordinal64(tr));
                    add_ann_u64(te, "group", static_cast<uint64_t>(tr.group_id));
                    add_ann_i64(te, "status", static_cast<int64_t>(tr.status_code));
                    if (synthetic) {
                        add_ann_bool(te, "synthetic_root", true);
                        add_ann_str(te, "cancel_source", "UNKNOWN_DROPPED");
                    } else if (tr.cancel_source != SLC_CANCEL_SRC_NONE) {
                        add_ann_str(te, "cancel_source", pftrace_detail::cancel_source_name(tr.cancel_source));
                    }
                    if (off > 0u) {
                        add_ann_u64(te, "flow_chunk_offset", static_cast<uint64_t>(off));
                    }
                    te.write_uint32(9u, 3u);
                    te.write_uint64(10u, intern_u64(name_iids, "CANCEL_TRIGGER"));
                    te.write_uint64(11u, tr_muuid);
                    for (std::size_t k = off; k < end; ++k) {
                        te.write_fixed64(47u, edge_ids[k]); // flow_ids (unpacked fixed64)
                    }
                    schedule(tr_ts, 2u, make_pkt(tr_ts, te));
                }

                for (std::size_t vi = 0u; vi < victims.size(); ++vi) {
                    const auto& v = victims[vi];
                    const uint64_t v_ts = (v.ts_ns >= tr_ts) ? v.ts_ns : tr_ts;
                    WireWriter te;
                    te.write_uint64(3u, intern_u64(cat_iids, pftrace_detail::prim_name(v.primitive)));
                    add_ann_u64(te, "cause_id", cause);
                    add_ann_u64(te, "ticket", v.ticket_id);
                    add_ann_u64(te, "ord", pftrace_detail::exact_ordinal64(v));
                    add_ann_u64(te, "group", static_cast<uint64_t>(v.group_id));
                    add_ann_i64(te, "status", static_cast<int64_t>(v.status_code));
                    if (v.cancel_source != SLC_CANCEL_SRC_NONE) {
                        add_ann_str(te, "cancel_source", pftrace_detail::cancel_source_name(v.cancel_source));
                    }
                    te.write_uint32(9u, 3u);
                    te.write_uint64(10u, intern_u64(name_iids, "CANCELLED"));
                    te.write_uint64(11u, pftrace_detail::marker_uuid(v.primitive, v.obj_id));
                    te.write_fixed64(48u, edge_ids[vi]); // terminating_flow_ids (unpacked fixed64)
                    schedule(v_ts, 2u, make_pkt(v_ts, te));
                }
            }
        }

        std::sort(scheduled.begin(), scheduled.end(),
                  [](const ScheduledPkt& a, const ScheduledPkt& b) {
                      if (a.ts_ns != b.ts_ns) return a.ts_ns < b.ts_ns;
                      if (a.order != b.order) return a.order < b.order;
                      return a.tie < b.tie;
                  });

        // Build InternedData packet #0
        WireWriter interned;
        auto write_interned_u64 = [&](uint32_t field, const std::map<std::string, uint64_t>& tbl) {
            std::vector<std::pair<uint64_t, const std::string*>> items;
            items.reserve(tbl.size());
            for (const auto& kv : tbl) items.emplace_back(kv.second, &kv.first);
            std::sort(items.begin(), items.end());
            for (const auto& it : items) {
                WireWriter e;
                e.write_uint64(1u, it.first);
                e.write_string(2u, *it.second);
                interned.write_message(field, e);
            }
        };
        write_interned_u64(1u, cat_iids);
        write_interned_u64(2u, name_iids);
        {
            std::vector<std::pair<uint32_t, const std::string*>> items;
            items.reserve(ann_name_iids.size());
            for (const auto& kv : ann_name_iids) items.emplace_back(kv.second, &kv.first);
            std::sort(items.begin(), items.end());
            for (const auto& it : items) {
                WireWriter e;
                e.write_uint32(1u, it.first);
                e.write_string(2u, *it.second);
                interned.write_message(3u, e);
            }
        }

        WireWriter out(td_stream.size() + scheduled.size() * 64u + 256u);
        WireWriter pkt0;
        pkt0.write_uint64(8u, base_ts_ns);
        pkt0.write_uint32(10u, pftrace_detail::kTrustedSeqId);
        if (!interned.empty()) {
            pkt0.write_message(12u, interned);
        }
        pkt0.write_uint32(13u, pftrace_detail::kSeqIncrementalStateCleared);
        pkt0.write_uint32(58u, pftrace_detail::kClockMonotonic);
        out.write_trace_packet(pkt0);

        out.write_raw(td_stream.data().data(), td_stream.size());
        for (const auto& sp : scheduled) {
            out.write_message(1u, sp.pkt);
        }
        return out.take();
    }

private:
    struct CounterSample {
        uint64_t ts_ns;
        uint8_t prim;
        uint32_t obj_id;
        uint32_t counter_idx;
        std::string_view name;
        uint32_t unit;
        int64_t value;
    };

    std::string process_name_{"sluice"};
    std::vector<slc_trace_event_t> events_;
    std::vector<CounterSample> counter_samples_;
};

} // namespace telemetry
} // namespace sluice

#endif // SLUICE_TELEMETRY_PFTRACE_HPP
