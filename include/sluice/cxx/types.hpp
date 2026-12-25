#ifndef SLUICE_CXX_TYPES_HPP
#define SLUICE_CXX_TYPES_HPP

#include <sluice/cxx/error.hpp>
#include <sluice/cxx/expected.hpp>
#include <sluice/cxx/span.hpp>

#include <cstddef>
#include <cstdint>
#include <type_traits>

namespace sluice {
namespace cxx {

[[nodiscard]] inline uint32_t abi_version() noexcept {
    return slc_abi_version();
}

[[nodiscard]] constexpr uint32_t abi_major(uint32_t ver) noexcept {
    return SLC_ABI_MAJOR(ver);
}

enum class Priority : slc_priority_t {
    p0_egress  = SLC_PRIO_P0_EGRESS,
    p1_compute = SLC_PRIO_P1_COMPUTE,
    p2_ingress = SLC_PRIO_P2_INGRESS,
};

enum class PriorityFlags : slc_priority_t {
    none             = 0u,
    scoped_slot      = SLC_PRIO_FLAG_SCOPED_SLOT,
    completion_drain = SLC_PRIO_FLAG_COMPLETION_DRAIN,
};

[[nodiscard]] constexpr PriorityFlags operator|(PriorityFlags lhs, PriorityFlags rhs) noexcept {
    return static_cast<PriorityFlags>(
        static_cast<slc_priority_t>(lhs) | static_cast<slc_priority_t>(rhs));
}

[[nodiscard]] constexpr PriorityFlags operator&(PriorityFlags lhs, PriorityFlags rhs) noexcept {
    return static_cast<PriorityFlags>(
        static_cast<slc_priority_t>(lhs) & static_cast<slc_priority_t>(rhs));
}

constexpr PriorityFlags& operator|=(PriorityFlags& lhs, PriorityFlags rhs) noexcept {
    lhs = lhs | rhs;
    return lhs;
}

[[nodiscard]] constexpr slc_priority_t to_raw_priority(
    Priority p, PriorityFlags flags = PriorityFlags::none) noexcept {
    return static_cast<slc_priority_t>(
        static_cast<slc_priority_t>(p) | static_cast<slc_priority_t>(flags));
}

enum class LaneClass : slc_lane_class_t {
    fast = SLC_LANE_FAST,
    slow = SLC_LANE_SLOW,
};

enum class DeadlineMode : uint32_t {
    lazy   = SLC_DEADLINE_MODE_LAZY,
    active = SLC_DEADLINE_MODE_ACTIVE,
};

enum class GroupState : uint32_t {
    open    = SLC_GROUP_STATE_OPEN,
    sealed  = SLC_GROUP_STATE_SEALED,
    drained = SLC_GROUP_STATE_DRAINED,
};

enum class CqEventKind : uint32_t {
    gate             = SLC_CQ_EVENT_GATE,
    lane             = SLC_CQ_EVENT_LANE,
    user_node        = SLC_CQ_EVENT_USER_NODE,
    group_drained    = SLC_CQ_EVENT_GROUP_DRAINED,
    committer_done   = SLC_CQ_EVENT_COMMITTER_DONE,
    lane_permit      = SLC_CQ_EVENT_LANE_PERMIT,
    committer_ready  = SLC_CQ_EVENT_COMMITTER_READY,
#if defined(SLC_ABI_VERSION_1_7)
    timer            = SLC_CQ_EVENT_TIMER,
#endif
#if defined(SLC_ABI_VERSION_1_8)
    committer_window = SLC_CQ_EVENT_COMMITTER_WINDOW,
#endif
};

#if defined(SLC_ABI_VERSION_1_8)
enum class WindowWatchStatus : uint8_t {
    in_window = 0u, /* SLC_OK: target ordinal is already inside the logical reorder window */
    armed     = 1u, /* SLC_PENDING: one-shot CQ watch armed; SLC_CQ_EVENT_COMMITTER_WINDOW will fire unless disarmed */
};
#endif

enum class CommitterDrainMode : uint32_t {
    engine_p0   = SLC_COMMITTER_DRAIN_ENGINE_P0,
    manual_pull = SLC_COMMITTER_DRAIN_MANUAL_PULL,
};

/**
 * Four-state return value for SLUICE_1.5 MANUAL_PULL streaming commit sinks.
 * Eliminates raw magic integer 2 (SLC_COMMIT_OWNERSHIP_TAKEN) misuse.
 */
struct CommitPullResult {
    constexpr CommitPullResult() noexcept = default;
    constexpr explicit CommitPullResult(slc_err_t raw) noexcept : raw_(raw) {}

    [[nodiscard]] static constexpr CommitPullResult ok() noexcept {
        return CommitPullResult(SLC_OK);
    }

    [[nodiscard]] static constexpr CommitPullResult ownership_taken() noexcept {
        return CommitPullResult(SLC_COMMIT_OWNERSHIP_TAKEN);
    }

    [[nodiscard]] static constexpr CommitPullResult busy() noexcept {
        return CommitPullResult(SLC_ERR_BUSY);
    }

    [[nodiscard]] static constexpr CommitPullResult error(Error err) noexcept {
        return CommitPullResult(to_raw(err));
    }

    [[nodiscard]] constexpr slc_err_t raw_code() const noexcept { return raw_; }
    [[nodiscard]] constexpr bool is_ok() const noexcept { return raw_ == SLC_OK; }
    [[nodiscard]] constexpr bool is_ownership_taken() const noexcept {
        return raw_ == SLC_COMMIT_OWNERSHIP_TAKEN;
    }
    [[nodiscard]] constexpr bool is_busy() const noexcept { return raw_ == SLC_ERR_BUSY; }
    [[nodiscard]] constexpr bool is_error() const noexcept {
        return !is_ok() && !is_ownership_taken() && !is_busy();
    }

private:
    slc_err_t raw_ = SLC_OK;
};

enum class ThreadContextFlags : uint32_t {
    none            = 0u,
    in_worker       = SLC_THREAD_CTX_IN_WORKER,
    in_callback     = SLC_THREAD_CTX_IN_CALLBACK,
    in_timer        = SLC_THREAD_CTX_IN_TIMER,
    in_wake_fn      = SLC_THREAD_CTX_IN_WAKE_FN,
    in_committer_cb = SLC_THREAD_CTX_IN_COMMITTER_CB,
};

[[nodiscard]] constexpr ThreadContextFlags operator|(
    ThreadContextFlags lhs, ThreadContextFlags rhs) noexcept {
    return static_cast<ThreadContextFlags>(
        static_cast<uint32_t>(lhs) | static_cast<uint32_t>(rhs));
}

[[nodiscard]] constexpr ThreadContextFlags operator&(
    ThreadContextFlags lhs, ThreadContextFlags rhs) noexcept {
    return static_cast<ThreadContextFlags>(
        static_cast<uint32_t>(lhs) & static_cast<uint32_t>(rhs));
}

constexpr ThreadContextFlags& operator|=(
    ThreadContextFlags& lhs, ThreadContextFlags rhs) noexcept {
    lhs = lhs | rhs;
    return lhs;
}

[[nodiscard]] constexpr bool has_flag(
    ThreadContextFlags value, ThreadContextFlags flag) noexcept {
    return (static_cast<uint32_t>(value) & static_cast<uint32_t>(flag)) != 0u;
}

/// @SLUICE_1.5 read-only query of current thread's Sluice execution context.
[[nodiscard]] inline ThreadContextFlags current_thread_context() noexcept {
    return static_cast<ThreadContextFlags>(slc_thread_context_flags());
}

enum class CqDrainFlags : uint32_t {
    none            = 0u,
    more            = SLC_CQ_FLAG_MORE,
    transient_empty = SLC_CQ_FLAG_TRANSIENT_EMPTY,
};

[[nodiscard]] constexpr CqDrainFlags operator|(CqDrainFlags lhs, CqDrainFlags rhs) noexcept {
    return static_cast<CqDrainFlags>(static_cast<uint32_t>(lhs) | static_cast<uint32_t>(rhs));
}

[[nodiscard]] constexpr CqDrainFlags operator&(CqDrainFlags lhs, CqDrainFlags rhs) noexcept {
    return static_cast<CqDrainFlags>(static_cast<uint32_t>(lhs) & static_cast<uint32_t>(rhs));
}

constexpr CqDrainFlags& operator|=(CqDrainFlags& lhs, CqDrainFlags rhs) noexcept {
    lhs = lhs | rhs;
    return lhs;
}

[[nodiscard]] constexpr bool has_flag(CqDrainFlags value, CqDrainFlags flag) noexcept {
    return (static_cast<uint32_t>(value) & static_cast<uint32_t>(flag)) != 0u;
}

/// @SLUICE_1.6 TraceRing category bitmask.
enum class TraceMask : uint32_t {
    none      = SLC_TRACE_MASK_NONE,
    engine    = SLC_TRACE_MASK_ENGINE,
    gate      = SLC_TRACE_MASK_GATE,
    lane      = SLC_TRACE_MASK_LANE,
    committer = SLC_TRACE_MASK_COMMITTER,
    cancel    = SLC_TRACE_MASK_CANCEL,
    fast_path = SLC_TRACE_MASK_FAST_PATH,
    wait_diag = SLC_TRACE_MASK_WAIT_DIAG,
    all       = SLC_TRACE_MASK_ALL,
};

[[nodiscard]] constexpr TraceMask operator|(TraceMask lhs, TraceMask rhs) noexcept {
    return static_cast<TraceMask>(static_cast<uint32_t>(lhs) | static_cast<uint32_t>(rhs));
}

[[nodiscard]] constexpr TraceMask operator&(TraceMask lhs, TraceMask rhs) noexcept {
    return static_cast<TraceMask>(static_cast<uint32_t>(lhs) & static_cast<uint32_t>(rhs));
}

constexpr TraceMask& operator|=(TraceMask& lhs, TraceMask rhs) noexcept {
    lhs = lhs | rhs;
    return lhs;
}

[[nodiscard]] constexpr bool has_flag(TraceMask value, TraceMask flag) noexcept {
    return (static_cast<uint32_t>(value) & static_cast<uint32_t>(flag)) != 0u;
}

/// @SLUICE_1.6 TraceRing event kind.
enum class TraceEventKind : uint8_t {
    enqueued       = SLC_TRACE_EV_ENQUEUED,
    runnable       = SLC_TRACE_EV_RUNNABLE,
    started        = SLC_TRACE_EV_STARTED,
    finished       = SLC_TRACE_EV_FINISHED,
    waiting        = SLC_TRACE_EV_WAITING,
    woken          = SLC_TRACE_EV_WOKEN,
    cancel_trigger = SLC_TRACE_EV_CANCEL_TRIGGER,
    cancelled      = SLC_TRACE_EV_CANCELLED,
    fast_grant     = SLC_TRACE_EV_FAST_GRANT,
};

/// @SLUICE_1.6 TraceRing primitive identifier.
enum class TracePrimitive : uint8_t {
    engine    = SLC_TRACE_PRIM_ENGINE,
    gate      = SLC_TRACE_PRIM_GATE,
    lane      = SLC_TRACE_PRIM_LANE,
    committer = SLC_TRACE_PRIM_COMMITTER,
    group     = SLC_TRACE_PRIM_GROUP,
    timer     = SLC_TRACE_PRIM_TIMER,
};

/// @SLUICE_1.6 TraceRing wait reason.
enum class WaitReason : uint8_t {
    none                  = SLC_WAIT_REASON_NONE,
    engine_queue          = SLC_WAIT_REASON_ENGINE_QUEUE,
    gate_budget           = SLC_WAIT_REASON_GATE_BUDGET,
    gate_fifo_or_throttle = SLC_WAIT_REASON_GATE_FIFO_OR_THROTTLE,
    lane_permit           = SLC_WAIT_REASON_LANE_PERMIT,
    lane_fifo_or_throttle = SLC_WAIT_REASON_LANE_FIFO_OR_THROTTLE,
    committer_window      = SLC_WAIT_REASON_COMMITTER_WINDOW,
    committer_reorder_gap = SLC_WAIT_REASON_COMMITTER_REORDER_GAP,
};

/// @SLUICE_1.6 TraceRing wake reason.
enum class WakeReason : uint8_t {
    none                  = SLC_WAKE_REASON_NONE,
    worker_dequeue        = SLC_WAKE_REASON_WORKER_DEQUEUE,
    gate_release          = SLC_WAKE_REASON_GATE_RELEASE,
    gate_shrink_or_resize = SLC_WAKE_REASON_GATE_SHRINK_OR_RESIZE,
    gate_set_budget       = SLC_WAKE_REASON_GATE_SET_BUDGET,
    lane_release          = SLC_WAKE_REASON_LANE_RELEASE,
    lane_set_limit        = SLC_WAKE_REASON_LANE_SET_LIMIT,
    committer_advance     = SLC_WAKE_REASON_COMMITTER_ADVANCE,
    op_cancel_unblock     = SLC_WAKE_REASON_OP_CANCEL_UNBLOCK,
};

/// @SLUICE_1.6 TraceRing cancellation / eviction / timeout source.
enum class TraceCancelSource : uint8_t {
    none                  = SLC_CANCEL_SRC_NONE,
    op_cancel_api         = SLC_CANCEL_SRC_OP_CANCEL_API,
    group_cancel_api      = SLC_CANCEL_SRC_GROUP_CANCEL_API,
    group_report_error    = SLC_CANCEL_SRC_GROUP_REPORT_ERROR,
    group_soft_deadline   = SLC_CANCEL_SRC_GROUP_SOFT_DEADLINE,
    group_poll_callback   = SLC_CANCEL_SRC_GROUP_POLL_CALLBACK,
    op_deadline_active    = SLC_CANCEL_SRC_OP_DEADLINE_ACTIVE,
    op_deadline_lazy      = SLC_CANCEL_SRC_OP_DEADLINE_LAZY,
    gate_budget_shrink    = SLC_CANCEL_SRC_GATE_BUDGET_SHRINK,
    engine_closing        = SLC_CANCEL_SRC_ENGINE_CLOSING,
    committer_sink_error  = SLC_CANCEL_SRC_COMMITTER_SINK_ERROR,
    group_destroy_cleanup = SLC_CANCEL_SRC_GROUP_DESTROY_CLEANUP,
};

/// @SLUICE_1.6 TraceRing drain output flags.
enum class TraceDrainFlags : uint32_t {
    none          = 0u,
    more          = SLC_TRACE_DRAIN_FLAG_MORE,
    transient_gap = SLC_TRACE_DRAIN_FLAG_TRANSIENT_GAP,
#if defined(SLC_TRACE_DRAIN_FLAG_OVERWRITTEN)
    overwritten   = SLC_TRACE_DRAIN_FLAG_OVERWRITTEN,
#endif
};

[[nodiscard]] constexpr TraceDrainFlags operator|(TraceDrainFlags lhs, TraceDrainFlags rhs) noexcept {
    return static_cast<TraceDrainFlags>(static_cast<uint32_t>(lhs) | static_cast<uint32_t>(rhs));
}

[[nodiscard]] constexpr TraceDrainFlags operator&(TraceDrainFlags lhs, TraceDrainFlags rhs) noexcept {
    return static_cast<TraceDrainFlags>(static_cast<uint32_t>(lhs) & static_cast<uint32_t>(rhs));
}

constexpr TraceDrainFlags& operator|=(TraceDrainFlags& lhs, TraceDrainFlags rhs) noexcept {
    lhs = lhs | rhs;
    return lhs;
}

[[nodiscard]] constexpr bool has_flag(TraceDrainFlags value, TraceDrainFlags flag) noexcept {
    return (static_cast<uint32_t>(value) & static_cast<uint32_t>(flag)) != 0u;
}

/// @SLUICE_1.6 TraceRing per-event flags.
enum class TraceEventFlags : uint8_t {
    none              = 0u,
    ord64_in_trace_id = SLC_TRACE_FLAG_ORD64_IN_TRACE_ID,
    ordinal_saturated = SLC_TRACE_FLAG_ORDINAL_SATURATED,
    fast_path         = SLC_TRACE_FLAG_FAST_PATH,
    token_mode        = SLC_TRACE_FLAG_TOKEN_MODE,
    sync_waiter       = SLC_TRACE_FLAG_SYNC_WAITER,
    skipped_cancelled = SLC_TRACE_FLAG_SKIPPED_CANCELLED,
};

[[nodiscard]] constexpr TraceEventFlags operator|(TraceEventFlags lhs, TraceEventFlags rhs) noexcept {
    return static_cast<TraceEventFlags>(
        static_cast<uint8_t>(lhs) | static_cast<uint8_t>(rhs));
}

[[nodiscard]] constexpr TraceEventFlags operator&(TraceEventFlags lhs, TraceEventFlags rhs) noexcept {
    return static_cast<TraceEventFlags>(
        static_cast<uint8_t>(lhs) & static_cast<uint8_t>(rhs));
}

constexpr TraceEventFlags& operator|=(TraceEventFlags& lhs, TraceEventFlags rhs) noexcept {
    lhs = lhs | rhs;
    return lhs;
}

[[nodiscard]] constexpr bool has_flag(TraceEventFlags value, TraceEventFlags flag) noexcept {
    return (static_cast<uint8_t>(value) & static_cast<uint8_t>(flag)) != 0u;
}

[[nodiscard]] constexpr const char* trace_event_kind_name(TraceEventKind kind) noexcept {
    switch (kind) {
    case TraceEventKind::enqueued:       return "enqueued";
    case TraceEventKind::runnable:       return "runnable";
    case TraceEventKind::started:        return "started";
    case TraceEventKind::finished:       return "finished";
    case TraceEventKind::waiting:        return "waiting";
    case TraceEventKind::woken:          return "woken";
    case TraceEventKind::cancel_trigger: return "cancel_trigger";
    case TraceEventKind::cancelled:      return "cancelled";
    case TraceEventKind::fast_grant:     return "fast_grant";
    }
    return "unknown";
}

[[nodiscard]] constexpr const char* trace_primitive_name(TracePrimitive prim) noexcept {
    switch (prim) {
    case TracePrimitive::engine:    return "engine";
    case TracePrimitive::gate:      return "gate";
    case TracePrimitive::lane:      return "lane";
    case TracePrimitive::committer: return "committer";
    case TracePrimitive::group:     return "group";
    case TracePrimitive::timer:     return "timer";
    }
    return "unknown";
}

[[nodiscard]] constexpr const char* wait_reason_name(WaitReason reason) noexcept {
    switch (reason) {
    case WaitReason::none:                  return "none";
    case WaitReason::engine_queue:          return "engine_queue";
    case WaitReason::gate_budget:           return "gate_budget";
    case WaitReason::gate_fifo_or_throttle: return "gate_fifo_or_throttle";
    case WaitReason::lane_permit:           return "lane_permit";
    case WaitReason::lane_fifo_or_throttle: return "lane_fifo_or_throttle";
    case WaitReason::committer_window:      return "committer_window";
    case WaitReason::committer_reorder_gap: return "committer_reorder_gap";
    }
    return "unknown";
}

[[nodiscard]] constexpr const char* wake_reason_name(WakeReason reason) noexcept {
    switch (reason) {
    case WakeReason::none:                  return "none";
    case WakeReason::worker_dequeue:        return "worker_dequeue";
    case WakeReason::gate_release:          return "gate_release";
    case WakeReason::gate_shrink_or_resize: return "gate_shrink_or_resize";
    case WakeReason::gate_set_budget:       return "gate_set_budget";
    case WakeReason::lane_release:          return "lane_release";
    case WakeReason::lane_set_limit:        return "lane_set_limit";
    case WakeReason::committer_advance:     return "committer_advance";
    case WakeReason::op_cancel_unblock:     return "op_cancel_unblock";
    }
    return "unknown";
}

[[nodiscard]] constexpr const char* trace_cancel_source_name(TraceCancelSource src) noexcept {
    switch (src) {
    case TraceCancelSource::none:                  return "none";
    case TraceCancelSource::op_cancel_api:         return "op_cancel_api";
    case TraceCancelSource::group_cancel_api:      return "group_cancel_api";
    case TraceCancelSource::group_report_error:    return "group_report_error";
    case TraceCancelSource::group_soft_deadline:   return "group_soft_deadline";
    case TraceCancelSource::group_poll_callback:   return "group_poll_callback";
    case TraceCancelSource::op_deadline_active:    return "op_deadline_active";
    case TraceCancelSource::op_deadline_lazy:      return "op_deadline_lazy";
    case TraceCancelSource::gate_budget_shrink:    return "gate_budget_shrink";
    case TraceCancelSource::engine_closing:        return "engine_closing";
    case TraceCancelSource::committer_sink_error:  return "committer_sink_error";
    case TraceCancelSource::group_destroy_cleanup: return "group_destroy_cleanup";
    }
    return "unknown";
}

/**
 * Pointer-sized trivially copyable non-owning typed view over slc_trace_event_t.
 */
class TraceEventView {
public:
    constexpr TraceEventView() noexcept = default;
    constexpr explicit TraceEventView(const slc_trace_event_t* ev) noexcept : ev_(ev) {}
    constexpr TraceEventView(const slc_trace_event_t& ev) noexcept : ev_(&ev) {}

    [[nodiscard]] static constexpr TraceEventView from_raw(const slc_trace_event_t* ev) noexcept {
        return TraceEventView(ev);
    }

    [[nodiscard]] constexpr bool valid() const noexcept { return ev_ != nullptr; }
    [[nodiscard]] constexpr explicit operator bool() const noexcept { return ev_ != nullptr; }
    [[nodiscard]] constexpr const slc_trace_event_t* raw() const noexcept { return ev_; }

    [[nodiscard]] constexpr uint64_t event_seq() const noexcept { return ev_ ? ev_->event_seq : 0u; }
    [[nodiscard]] constexpr uint64_t ts_ns() const noexcept { return ev_ ? ev_->ts_ns : 0u; }
    [[nodiscard]] constexpr uint64_t ticket_id() const noexcept { return ev_ ? ev_->ticket_id : 0u; }
    [[nodiscard]] constexpr uint64_t cause_id() const noexcept { return ev_ ? ev_->cause_id : 0u; }
    [[nodiscard]] constexpr uint64_t trace_id() const noexcept { return ev_ ? ev_->trace_id : 0u; }
    [[nodiscard]] constexpr uint32_t obj_id() const noexcept { return ev_ ? ev_->obj_id : 0u; }
    [[nodiscard]] constexpr uint32_t group_id() const noexcept { return ev_ ? ev_->group_id : 0u; }
    [[nodiscard]] constexpr uint32_t ordinal() const noexcept { return ev_ ? ev_->ordinal : 0u; }

    [[nodiscard]] constexpr uint64_t exact_ordinal64() const noexcept {
        if (!ev_) {
            return 0u;
        }
        return has_flag(TraceEventFlags::ord64_in_trace_id)
                   ? ev_->trace_id
                   : static_cast<uint64_t>(ev_->ordinal);
    }

    [[nodiscard]] constexpr slc_err_t status_code() const noexcept {
        return ev_ ? ev_->status_code : SLC_OK;
    }

    [[nodiscard]] constexpr Status status() const noexcept {
        return ev_ ? status_from_raw(ev_->status_code) : Status::ok();
    }

    [[nodiscard]] constexpr TraceEventKind kind() const noexcept {
        return ev_ ? static_cast<TraceEventKind>(ev_->kind) : TraceEventKind{0u};
    }

    [[nodiscard]] constexpr TracePrimitive primitive() const noexcept {
        return ev_ ? static_cast<TracePrimitive>(ev_->primitive) : TracePrimitive{0u};
    }

    [[nodiscard]] constexpr WaitReason wait_reason() const noexcept {
        return ev_ ? static_cast<WaitReason>(ev_->wait_reason) : WaitReason::none;
    }

    [[nodiscard]] constexpr WakeReason wake_reason() const noexcept {
        return ev_ ? static_cast<WakeReason>(ev_->wake_reason) : WakeReason::none;
    }

    [[nodiscard]] constexpr TraceCancelSource cancel_source() const noexcept {
        return ev_ ? static_cast<TraceCancelSource>(ev_->cancel_source) : TraceCancelSource::none;
    }

    [[nodiscard]] constexpr TraceEventFlags flags() const noexcept {
        return ev_ ? static_cast<TraceEventFlags>(ev_->flags) : TraceEventFlags::none;
    }

    [[nodiscard]] constexpr bool has_flag(TraceEventFlags flag) const noexcept {
        return ::sluice::cxx::has_flag(flags(), flag);
    }

    [[nodiscard]] constexpr bool has_lane_class() const noexcept {
        return ev_ != nullptr && ev_->lane_cls != 0xFFu;
    }

    [[nodiscard]] constexpr LaneClass lane_class() const noexcept {
        return ev_ ? static_cast<LaneClass>(ev_->lane_cls) : LaneClass::fast;
    }

    [[nodiscard]] constexpr bool has_priority() const noexcept {
        return ev_ != nullptr && ev_->prio != 0xFFu;
    }

    [[nodiscard]] constexpr Priority priority() const noexcept {
        return ev_ ? static_cast<Priority>(ev_->prio) : Priority::p0_egress;
    }

    [[nodiscard]] constexpr const char* kind_name() const noexcept {
        return ev_ ? trace_event_kind_name(kind()) : "unknown";
    }

    [[nodiscard]] constexpr const char* primitive_name() const noexcept {
        return ev_ ? trace_primitive_name(primitive()) : "unknown";
    }

    [[nodiscard]] constexpr const char* wait_reason_name() const noexcept {
        return ev_ ? ::sluice::cxx::wait_reason_name(wait_reason()) : "unknown";
    }

    [[nodiscard]] constexpr const char* wake_reason_name() const noexcept {
        return ev_ ? ::sluice::cxx::wake_reason_name(wake_reason()) : "unknown";
    }

    [[nodiscard]] constexpr const char* cancel_source_name() const noexcept {
        return ev_ ? trace_cancel_source_name(cancel_source()) : "unknown";
    }

private:
    const slc_trace_event_t* ev_ = nullptr;
};

static_assert(sizeof(TraceEventView) == sizeof(const slc_trace_event_t*),
              "TraceEventView must be pointer-sized");
static_assert(std::is_trivially_copyable_v<TraceEventView>,
              "TraceEventView must be trivially copyable");

[[nodiscard]] constexpr uint32_t trace_kind_bit(TraceEventKind kind) noexcept {
    const uint32_t v = static_cast<uint32_t>(kind);
    return (v < 32u) ? (uint32_t{1u} << v) : 0u;
}

[[nodiscard]] constexpr uint32_t trace_primitive_bit(TracePrimitive prim) noexcept {
    const uint32_t v = static_cast<uint32_t>(prim);
    return (v < 32u) ? (uint32_t{1u} << v) : 0u;
}

/// @SLUICE_1.6 Zero-allocation aggregate predicate over TraceEventView.
struct TraceFilter {
    uint64_t ticket_id = 0u;
    uint64_t cause_id = 0u;
    uint64_t trace_id = 0u;
    uint32_t obj_id = 0u;
    uint32_t group_id = 0u;
    uint32_t kind_mask = 0u;
    uint32_t primitive_mask = 0u;
    bool errors_only = false;

    [[nodiscard]] constexpr bool matches(TraceEventView ev) const noexcept {
        if (!ev.valid()) {
            return false;
        }
        if (ticket_id != 0u && ev.ticket_id() != ticket_id) {
            return false;
        }
        if (cause_id != 0u && ev.cause_id() != cause_id) {
            return false;
        }
        if (trace_id != 0u && ev.trace_id() != trace_id) {
            return false;
        }
        if (obj_id != 0u && ev.obj_id() != obj_id) {
            return false;
        }
        if (group_id != 0u && ev.group_id() != group_id) {
            return false;
        }
        if (kind_mask != 0u && (kind_mask & trace_kind_bit(ev.kind())) == 0u) {
            return false;
        }
        if (primitive_mask != 0u && (primitive_mask & trace_primitive_bit(ev.primitive())) == 0u) {
            return false;
        }
        if (errors_only && ev.status_code() >= 0) {
            return false;
        }
        return true;
    }
};

/// @SLUICE_1.6 Result summary of Engine::drain_trace.
struct TraceDrainResult {
    std::size_t count = 0u;
    uint64_t dropped_total = 0u;
    TraceDrainFlags flags = TraceDrainFlags::none;

    [[nodiscard]] constexpr bool has_more() const noexcept {
        return has_flag(flags, TraceDrainFlags::more);
    }

    [[nodiscard]] constexpr bool has_transient_gap() const noexcept {
        return has_flag(flags, TraceDrainFlags::transient_gap);
    }
};

inline constexpr uint64_t kDefaultLanePriority = SLC_LANE_PRIO_DEFAULT;
inline constexpr std::size_t kLatencyBuckets = SLC_LATENCY_BUCKETS;

struct MinError {
    uint32_t ordinal = 0u;
    Status status = Status::ok();

    [[nodiscard]] constexpr bool has_error() const noexcept { return !status.has_value(); }
    [[nodiscard]] constexpr Error error() const noexcept { return status.error(); }
};

#if defined(SLC_ABI_VERSION_1_7)
/// @SLUICE_1.7 Lock-free CompletionQueue observation snapshot.
struct CqStats {
    uint32_t abi_version = 0u;
    bool closed = false;
    uint64_t active_bindings = 0u;
    uint64_t pending_events = 0u;
    uint64_t posted_events = 0u;
    uint64_t popped_events = 0u;
    uint64_t dropped_events = 0u;
    uint64_t wake_count = 0u;
    uint64_t transient_empty_count = 0u;
};
#endif

/**
 * 8-byte trivially copyable non-owning view of slc_cq_t.
 */
class CqRef {
public:
    constexpr CqRef() noexcept = default;
    constexpr CqRef(std::nullptr_t) noexcept {}

    [[nodiscard]] static constexpr CqRef from_native(slc_cq_t h) noexcept {
        return CqRef(h);
    }

    [[nodiscard]] constexpr slc_cq_t native_handle() const noexcept { return handle_; }
    [[nodiscard]] constexpr bool valid() const noexcept { return handle_ != nullptr; }
    [[nodiscard]] constexpr explicit operator bool() const noexcept { return handle_ != nullptr; }

#if defined(SLC_ABI_VERSION_1_7)
    /// @SLUICE_1.7 Lock-free CompletionQueue observation snapshot.
    [[nodiscard]] Expected<CqStats, Error> stats() const noexcept {
        slc_cq_stats_t raw{};
        raw.struct_size = static_cast<uint32_t>(sizeof(raw));
        raw.abi_version = SLC_CQ_STATS_ABI_VERSION;
        const slc_err_t rc = slc_cq_get_stats(handle_, &raw);
        if (rc != SLC_OK) {
            return from_raw_error(rc);
        }
        CqStats out{};
        out.abi_version = raw.abi_version;
        out.closed = raw.closed != 0u;
        out.active_bindings = raw.active_bindings;
        out.pending_events = raw.pending_events;
        out.posted_events = raw.posted_events;
        out.popped_events = raw.popped_events;
        out.dropped_events = raw.dropped_events;
        out.wake_count = raw.wake_count;
        out.transient_empty_count = raw.transient_empty_count;
        return out;
    }
#endif

private:
    constexpr explicit CqRef(slc_cq_t h) noexcept : handle_(h) {}

    slc_cq_t handle_ = nullptr;
};

[[nodiscard]] constexpr bool operator==(CqRef lhs, CqRef rhs) noexcept {
    return lhs.native_handle() == rhs.native_handle();
}

[[nodiscard]] constexpr bool operator!=(CqRef lhs, CqRef rhs) noexcept {
    return !(lhs == rhs);
}

static_assert(sizeof(CqRef) == sizeof(slc_cq_t), "CqRef must be pointer-sized");
static_assert(std::is_trivially_copyable_v<CqRef>, "CqRef must be trivially copyable");

/**
 * 8-byte trivially copyable non-owning view of slc_group_t exposing only callback-safe SLUICE_1.0 ops.
 * Note: "callback-safe" excludes CompletionQueue wake_fn, which MUST NOT re-enter ANY Sluice API.
 */
class GroupRef {
public:
    constexpr GroupRef() noexcept = default;
    constexpr GroupRef(std::nullptr_t) noexcept {}

    [[nodiscard]] static constexpr GroupRef from_native(slc_group_t h) noexcept {
        return GroupRef(h);
    }

    [[nodiscard]] constexpr slc_group_t native_handle() const noexcept { return handle_; }
    [[nodiscard]] constexpr bool valid() const noexcept { return handle_ != nullptr; }
    [[nodiscard]] constexpr explicit operator bool() const noexcept { return handle_ != nullptr; }

    [[nodiscard]] Status seal() const noexcept {
        return status_from_raw(slc_group_seal(handle_));
    }

    [[nodiscard]] Status request_cancel(uint32_t from_ordinal,
                                        Error reason = Error::cancelled) const noexcept {
        return status_from_raw(slc_group_request_cancel(handle_, from_ordinal, to_raw(reason)));
    }

    [[nodiscard]] Status report_error(uint32_t failing_ordinal, Error err) const noexcept {
        return status_from_raw(slc_group_report_error(handle_, failing_ordinal, to_raw(err)));
    }

    [[nodiscard]] Expected<MinError, Error> min_error() const noexcept {
        uint32_t ord = 0u;
        slc_err_t err = SLC_OK;
        const slc_err_t rc = slc_group_min_error(handle_, &ord, &err);
        if (rc != SLC_OK) {
            return from_raw_error(rc);
        }
        return MinError{ord, status_from_raw(err)};
    }

private:
    constexpr explicit GroupRef(slc_group_t h) noexcept : handle_(h) {}

    slc_group_t handle_ = nullptr;
};

[[nodiscard]] constexpr bool operator==(GroupRef lhs, GroupRef rhs) noexcept {
    return lhs.native_handle() == rhs.native_handle();
}

[[nodiscard]] constexpr bool operator!=(GroupRef lhs, GroupRef rhs) noexcept {
    return !(lhs == rhs);
}

static_assert(sizeof(GroupRef) == sizeof(slc_group_t), "GroupRef must be pointer-sized");
static_assert(std::is_trivially_copyable_v<GroupRef>, "GroupRef must be trivially copyable");

namespace detail {

#if defined(__STDCPP_DEFAULT_NEW_ALIGNMENT__)
inline constexpr std::size_t kDefaultNewAlignment = __STDCPP_DEFAULT_NEW_ALIGNMENT__;
#else
inline constexpr std::size_t kDefaultNewAlignment = alignof(std::max_align_t);
#endif

#if defined(__cpp_aligned_new)
inline constexpr bool kHasAlignedNew = true;
#else
inline constexpr bool kHasAlignedNew = false;
#endif

template <typename T>
inline constexpr bool is_valid_typed_object_v =
    !std::is_void_v<T> && !std::is_reference_v<T> &&
    !std::is_const_v<T> && !std::is_volatile_v<T> && !std::is_array_v<T>;

template <typename T, bool ValidObj = is_valid_typed_object_v<T>>
struct is_aligned_for_global_new_impl : std::false_type {};

template <typename T>
struct is_aligned_for_global_new_impl<T, true>
    : std::bool_constant<kHasAlignedNew || (alignof(T) <= kDefaultNewAlignment)> {};

template <typename T>
inline constexpr bool is_aligned_for_global_new_v =
    is_aligned_for_global_new_impl<T>::value;

// GCC 14 + UBSan (-O1 -fsanitize=address,undefined, C++17/20) rejects `F != nullptr`
// on function-pointer NTTPs as a non-constant expression. Compare the specialization
// std::integral_constant<decltype(F), F> against std::integral_constant<decltype(F), nullptr>
// via std::is_same_v instead; IsFnPtr partial specialization ensures non-function-pointer
// NTTPs (e.g., int, object pointer, std::nullptr_t) cleanly yield false without hard errors.
template <typename FnPtr,
          FnPtr F,
          bool IsFnPtr = std::is_pointer_v<FnPtr> &&
                         std::is_function_v<std::remove_pointer_t<FnPtr>>>
struct is_nonnull_fn_nttp_impl : std::false_type {};

template <typename FnPtr, FnPtr F>
struct is_nonnull_fn_nttp_impl<FnPtr, F, true>
    : std::bool_constant<!std::is_same_v<
          std::integral_constant<FnPtr, F>,
          std::integral_constant<FnPtr, nullptr>>> {};

template <auto F>
inline constexpr bool is_nonnull_fn_nttp_v =
    is_nonnull_fn_nttp_impl<decltype(F), F>::value;

template <typename Ret, typename Fn, typename... Args>
struct is_nothrow_invocable_exact_impl {
    template <typename F>
    static auto test(int) -> std::bool_constant<
        std::is_nothrow_invocable_v<F, Args...> &&
        std::is_same_v<std::invoke_result_t<F, Args...>, Ret>>;

    template <typename>
    static std::false_type test(...);

    static constexpr bool value = decltype(test<Fn>(0))::value;
};

template <typename Ret, typename Fn, typename... Args>
inline constexpr bool is_nothrow_invocable_exact_v =
    is_nothrow_invocable_exact_impl<Ret, Fn, Args...>::value;

template <typename Fn, typename T, bool Valid = is_valid_typed_object_v<T>>
struct is_nothrow_typed_sink_ref_impl : std::false_type {};

template <typename Fn, typename T>
struct is_nothrow_typed_sink_ref_impl<Fn, T, true>
    : std::disjunction<
          is_nothrow_invocable_exact_impl<Status, Fn&, uint32_t, T&>,
          is_nothrow_invocable_exact_impl<slc_err_t, Fn&, uint32_t, T&>> {};

template <typename Fn, typename T, bool Valid = is_valid_typed_object_v<T>>
struct is_nothrow_typed_sink_ptr_impl : std::false_type {};

template <typename Fn, typename T>
struct is_nothrow_typed_sink_ptr_impl<Fn, T, true>
    : std::disjunction<
          is_nothrow_invocable_exact_impl<Status, Fn&, uint32_t, T*>,
          is_nothrow_invocable_exact_impl<slc_err_t, Fn&, uint32_t, T*>> {};

template <typename Fn, typename T>
struct is_nothrow_typed_sink_impl
    : std::disjunction<
          is_nothrow_typed_sink_ref_impl<Fn, T>,
          is_nothrow_typed_sink_ptr_impl<Fn, T>> {};

template <typename Fn, typename T, typename Ctx, bool Valid = is_valid_typed_object_v<T>>
struct is_nothrow_typed_sink_ref_ctx_impl : std::false_type {};

template <typename Fn, typename T, typename Ctx>
struct is_nothrow_typed_sink_ref_ctx_impl<Fn, T, Ctx, true>
    : std::disjunction<
          is_nothrow_invocable_exact_impl<Status, Fn&, uint32_t, T&, Ctx*>,
          is_nothrow_invocable_exact_impl<slc_err_t, Fn&, uint32_t, T&, Ctx*>> {};

template <typename Fn, typename T, typename Ctx, bool Valid = is_valid_typed_object_v<T>>
struct is_nothrow_typed_sink_ptr_ctx_impl : std::false_type {};

template <typename Fn, typename T, typename Ctx>
struct is_nothrow_typed_sink_ptr_ctx_impl<Fn, T, Ctx, true>
    : std::disjunction<
          is_nothrow_invocable_exact_impl<Status, Fn&, uint32_t, T*, Ctx*>,
          is_nothrow_invocable_exact_impl<slc_err_t, Fn&, uint32_t, T*, Ctx*>> {};

template <typename Fn, typename T, typename Ctx>
struct is_nothrow_typed_sink_ctx_impl
    : std::disjunction<
          is_nothrow_typed_sink_ref_ctx_impl<Fn, T, Ctx>,
          is_nothrow_typed_sink_ptr_ctx_impl<Fn, T, Ctx>> {};

// R2-M1: Exact 64-bit ordinal probe preventing implicit uint64_t -> uint32_t (or other arithmetic)
// narrowing in SLUICE_1.5 streaming sink traits; zero runtime overhead (unevaluated context only).
struct ExactUint64Arg {
    operator uint64_t() const noexcept;
    template <typename U,
              std::enable_if_t<std::is_arithmetic_v<U> && !std::is_same_v<U, uint64_t>, int> = 0>
    operator U() const = delete;
};

template <typename Ret, typename Fn, typename... RestArgs>
struct is_nothrow_streaming_invocable_exact_impl
    : std::conjunction<
          is_nothrow_invocable_exact_impl<Ret, Fn, uint64_t, RestArgs...>,
          is_nothrow_invocable_exact_impl<Ret, Fn, ExactUint64Arg, RestArgs...>> {};

// SLUICE_1.5 64-bit streaming committer sink traits (returning CommitPullResult, Status, or slc_err_t)
template <typename Fn, typename T, bool Valid = is_valid_typed_object_v<T>>
struct is_nothrow_streaming_sink_ref_impl : std::false_type {};

template <typename Fn, typename T>
struct is_nothrow_streaming_sink_ref_impl<Fn, T, true>
    : std::disjunction<
          is_nothrow_streaming_invocable_exact_impl<CommitPullResult, Fn&, T&>,
          is_nothrow_streaming_invocable_exact_impl<Status, Fn&, T&>,
          is_nothrow_streaming_invocable_exact_impl<slc_err_t, Fn&, T&>> {};

template <typename Fn, typename T, bool Valid = is_valid_typed_object_v<T>>
struct is_nothrow_streaming_sink_ptr_impl : std::false_type {};

template <typename Fn, typename T>
struct is_nothrow_streaming_sink_ptr_impl<Fn, T, true>
    : std::disjunction<
          is_nothrow_streaming_invocable_exact_impl<CommitPullResult, Fn&, T*>,
          is_nothrow_streaming_invocable_exact_impl<Status, Fn&, T*>,
          is_nothrow_streaming_invocable_exact_impl<slc_err_t, Fn&, T*>> {};

template <typename Fn, typename T>
struct is_nothrow_streaming_sink_impl
    : std::disjunction<
          is_nothrow_streaming_sink_ref_impl<Fn, T>,
          is_nothrow_streaming_sink_ptr_impl<Fn, T>> {};

template <typename Fn, typename T, typename Ctx, bool Valid = is_valid_typed_object_v<T>>
struct is_nothrow_streaming_sink_ref_ctx_impl : std::false_type {};

template <typename Fn, typename T, typename Ctx>
struct is_nothrow_streaming_sink_ref_ctx_impl<Fn, T, Ctx, true>
    : std::disjunction<
          is_nothrow_streaming_invocable_exact_impl<CommitPullResult, Fn&, T&, Ctx*>,
          is_nothrow_streaming_invocable_exact_impl<Status, Fn&, T&, Ctx*>,
          is_nothrow_streaming_invocable_exact_impl<slc_err_t, Fn&, T&, Ctx*>> {};

template <typename Fn, typename T, typename Ctx, bool Valid = is_valid_typed_object_v<T>>
struct is_nothrow_streaming_sink_ptr_ctx_impl : std::false_type {};

template <typename Fn, typename T, typename Ctx>
struct is_nothrow_streaming_sink_ptr_ctx_impl<Fn, T, Ctx, true>
    : std::disjunction<
          is_nothrow_streaming_invocable_exact_impl<CommitPullResult, Fn&, T*, Ctx*>,
          is_nothrow_streaming_invocable_exact_impl<Status, Fn&, T*, Ctx*>,
          is_nothrow_streaming_invocable_exact_impl<slc_err_t, Fn&, T*, Ctx*>> {};

template <typename Fn, typename T, typename Ctx>
struct is_nothrow_streaming_sink_ctx_impl
    : std::disjunction<
          is_nothrow_streaming_sink_ref_ctx_impl<Fn, T, Ctx>,
          is_nothrow_streaming_sink_ptr_ctx_impl<Fn, T, Ctx>> {};

template <typename T>
inline constexpr bool is_borrowable_slot_object_v =
    !std::is_void_v<T> && !std::is_reference_v<T> && !std::is_function_v<T>;

template <typename Fn, typename T, typename = void>
struct is_nothrow_slot_callable_impl : std::false_type {};

template <typename Fn, typename T>
struct is_nothrow_slot_callable_impl<
    Fn, T,
    std::enable_if_t<is_borrowable_slot_object_v<T>, std::void_t<T&>>>
    : std::disjunction<
          is_nothrow_invocable_exact_impl<void, Fn&, uint32_t, T&>,
          is_nothrow_invocable_exact_impl<Status, Fn&, uint32_t, T&>> {};

template <typename Fn, typename PermitT, bool Valid = is_valid_typed_object_v<PermitT>>
struct is_nothrow_typed_leaf_callable_impl : std::false_type {};

template <typename Fn, typename PermitT>
struct is_nothrow_typed_leaf_callable_impl<Fn, PermitT, true>
    : std::disjunction<
          is_nothrow_invocable_exact_impl<Status, Fn&, uint32_t, PermitT&>,
          is_nothrow_invocable_exact_impl<slc_err_t, Fn&, uint32_t, PermitT&>> {};

template <typename Fn, typename PermitT, typename LeafCtx, bool Valid = is_valid_typed_object_v<PermitT>>
struct is_nothrow_typed_leaf_ctx_impl : std::false_type {};

template <typename Fn, typename PermitT, typename LeafCtx>
struct is_nothrow_typed_leaf_ctx_impl<Fn, PermitT, LeafCtx, true>
    : std::disjunction<
          is_nothrow_invocable_exact_impl<Status, Fn&, uint32_t, PermitT&, LeafCtx*>,
          is_nothrow_invocable_exact_impl<slc_err_t, Fn&, uint32_t, PermitT&, LeafCtx*>> {};

template <typename Fn, typename T, bool Valid = is_valid_typed_object_v<T>>
struct is_nothrow_typed_init_impl : std::false_type {};

template <typename Fn, typename T>
struct is_nothrow_typed_init_impl<Fn, T, true>
    : std::disjunction<
          is_nothrow_invocable_exact_impl<Status, Fn&, uint32_t, T&>,
          is_nothrow_invocable_exact_impl<slc_err_t, Fn&, uint32_t, T&>> {};

template <typename Fn, typename T, typename Ctx, bool Valid = is_valid_typed_object_v<T>>
struct is_nothrow_typed_init_ctx_impl : std::false_type {};

template <typename Fn, typename T, typename Ctx>
struct is_nothrow_typed_init_ctx_impl<Fn, T, Ctx, true>
    : std::disjunction<
          is_nothrow_invocable_exact_impl<Status, Fn&, uint32_t, T&, Ctx*>,
          is_nothrow_invocable_exact_impl<slc_err_t, Fn&, uint32_t, T&, Ctx*>> {};

template <typename Fn, typename T, typename Ctx, bool Valid = is_valid_typed_object_v<T>>
struct is_nothrow_typed_hook_impl : std::false_type {};

template <typename Fn, typename T, typename Ctx>
struct is_nothrow_typed_hook_impl<Fn, T, Ctx, true>
    : std::bool_constant<
          is_nothrow_invocable_exact_v<void, Fn&, uint32_t, T&> ||
          is_nothrow_invocable_exact_v<void, Fn&, uint32_t, T&, void*> ||
          (!std::is_void_v<Ctx> && is_nothrow_invocable_exact_v<void, Fn&, uint32_t, T&, Ctx*>)> {};

} // namespace detail

/// @SLUICE_1.6 Zero-allocation trace event visitor over a drained span.
template <typename Fn>
inline std::size_t for_each_trace_event(Span<const slc_trace_event_t> events,
                                        const TraceFilter& filter,
                                        Fn&& fn) noexcept {
    static_assert(detail::is_nothrow_invocable_exact_v<void, Fn&, TraceEventView>,
                  "for_each_trace_event callback must be noexcept and return void(TraceEventView)");
    std::size_t matched = 0u;
    for (const slc_trace_event_t& raw : events) {
        const TraceEventView view(raw);
        if (filter.matches(view)) {
            fn(view);
            ++matched;
        }
    }
    return matched;
}

/// @SLUICE_1.6 Zero-allocation copy of matching trace events from src into dst.
[[nodiscard]] inline std::size_t copy_matching_trace_events(
    Span<const slc_trace_event_t> src,
    Span<slc_trace_event_t> dst,
    const TraceFilter& filter) noexcept {
    std::size_t written = 0u;
    for (const slc_trace_event_t& raw : src) {
        if (written >= dst.size()) {
            break;
        }
        if (filter.matches(TraceEventView(raw))) {
            dst[written++] = raw;
        }
    }
    return written;
}

template <typename T, typename = void>
struct slot_type_tag {
    static constexpr uint64_t value = 0u;
};

template <typename PermitT, typename = void>
struct permit_type_tag {
    static constexpr uint64_t value = 0u;
};

template <typename Fn>
inline constexpr bool is_nothrow_nullary_work_v =
    detail::is_nothrow_invocable_exact_v<void, std::decay_t<Fn>&>;

template <typename Fn>
inline constexpr bool is_nothrow_slot_work_v =
    detail::is_nothrow_invocable_exact_v<void, std::decay_t<Fn>&, uint32_t, void*>;

template <typename Fn>
inline constexpr bool is_nothrow_work_callable_v =
    std::is_nothrow_destructible_v<std::decay_t<Fn>> &&
    (is_nothrow_nullary_work_v<Fn> || is_nothrow_slot_work_v<Fn>);

template <typename Fn>
inline constexpr bool is_nothrow_leaf_callable_v =
    detail::is_nothrow_invocable_exact_v<Status, Fn&, uint32_t, void*> ||
    detail::is_nothrow_invocable_exact_v<slc_err_t, Fn&, uint32_t, void*>;

template <typename Fn>
inline constexpr bool is_nothrow_poll_callable_v =
    detail::is_nothrow_invocable_exact_v<Status, Fn&> ||
    detail::is_nothrow_invocable_exact_v<slc_err_t, Fn&>;

template <typename Fn, typename T>
inline constexpr bool is_nothrow_slot_callable_v =
    detail::is_nothrow_slot_callable_impl<Fn, T>::value;

// TypedOrderedCommitter / ValueOrderedCommitter sink callables (noexcept, returning Status or slc_err_t)
template <typename Fn, typename T>
inline constexpr bool is_nothrow_typed_sink_ref_v =
    detail::is_nothrow_typed_sink_ref_impl<Fn, T>::value;

template <typename Fn, typename T>
inline constexpr bool is_nothrow_typed_sink_ptr_v =
    detail::is_nothrow_typed_sink_ptr_impl<Fn, T>::value;

template <typename Fn, typename T>
inline constexpr bool is_nothrow_typed_sink_v =
    detail::is_nothrow_typed_sink_impl<Fn, T>::value;

// TypedStreamingCommitter 64-bit sink callables (noexcept, returning CommitPullResult, Status, or slc_err_t)
template <typename Fn, typename T>
inline constexpr bool is_nothrow_streaming_sink_ref_v =
    detail::is_nothrow_streaming_sink_ref_impl<Fn, T>::value;

template <typename Fn, typename T>
inline constexpr bool is_nothrow_streaming_sink_ptr_v =
    detail::is_nothrow_streaming_sink_ptr_impl<Fn, T>::value;

template <typename Fn, typename T>
inline constexpr bool is_nothrow_streaming_sink_v =
    detail::is_nothrow_streaming_sink_impl<Fn, T>::value;

template <typename Fn, typename PermitT>
inline constexpr bool is_nothrow_typed_leaf_callable_v =
    detail::is_nothrow_typed_leaf_callable_impl<Fn, PermitT>::value;

namespace detail {

template <typename Fn, typename T, typename Ctx>
inline constexpr bool is_nothrow_typed_sink_ref_ctx_v =
    is_nothrow_typed_sink_ref_ctx_impl<Fn, T, Ctx>::value;

template <typename Fn, typename T, typename Ctx>
inline constexpr bool is_nothrow_typed_sink_ptr_ctx_v =
    is_nothrow_typed_sink_ptr_ctx_impl<Fn, T, Ctx>::value;

template <typename Fn, typename T, typename Ctx>
inline constexpr bool is_nothrow_typed_sink_ctx_v =
    is_nothrow_typed_sink_ctx_impl<Fn, T, Ctx>::value;

template <typename Fn, typename T, typename Ctx>
inline constexpr bool is_nothrow_streaming_sink_ctx_v =
    is_nothrow_streaming_sink_ctx_impl<Fn, T, Ctx>::value;

template <typename Fn, typename PermitT, typename LeafCtx>
inline constexpr bool is_nothrow_typed_leaf_ctx_v =
    is_nothrow_typed_leaf_ctx_impl<Fn, PermitT, LeafCtx>::value;

template <typename Fn, typename T>
inline constexpr bool is_nothrow_typed_init_v =
    is_nothrow_typed_init_impl<Fn, T>::value;

template <typename Fn, typename T, typename Ctx>
inline constexpr bool is_nothrow_typed_init_ctx_v =
    is_nothrow_typed_init_ctx_impl<Fn, T, Ctx>::value;

template <typename Fn, typename T, typename Ctx>
inline constexpr bool is_nothrow_typed_hook_v =
    is_nothrow_typed_hook_impl<Fn, T, Ctx>::value;

} // namespace detail

#if SLUICE_CXX_HAS_CONCEPTS
template <typename Fn>
concept NothrowWorkCallable = is_nothrow_work_callable_v<Fn>;

template <typename Fn>
concept NothrowLeafCallable = is_nothrow_leaf_callable_v<Fn>;

template <typename Fn>
concept NothrowPollCallable = is_nothrow_poll_callable_v<Fn>;

template <typename Fn, typename T>
concept NothrowSlotCallable = is_nothrow_slot_callable_v<Fn, T>;

template <typename Fn, typename T>
concept NothrowTypedSink = is_nothrow_typed_sink_v<Fn, T>;

template <typename Fn, typename T>
concept NothrowStreamingSink = is_nothrow_streaming_sink_v<Fn, T>;

template <typename Fn, typename T>
concept NothrowValueSink = is_nothrow_typed_sink_ref_v<Fn, T>;

template <typename Fn, typename PermitT>
concept NothrowTypedLeafCallable = is_nothrow_typed_leaf_callable_v<Fn, PermitT>;
#endif

} // namespace cxx
} // namespace sluice

#endif // SLUICE_CXX_TYPES_HPP
