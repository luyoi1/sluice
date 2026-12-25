#ifndef SLUICE_CXX_CONFIG_HPP
#define SLUICE_CXX_CONFIG_HPP

#include <sluice/cxx/types.hpp>

#include <cassert>
#include <cstddef>
#include <cstdint>
#include <cstring>
#include <new>
#include <type_traits>
#include <utility>

namespace sluice {
namespace cxx {

/**
 * Aggregate configuration for Engine::create (SLUICE_1.0).
 */
struct EngineConfig {
    uint32_t compute_threads = 0u;
    std::size_t worker_stack_bytes = 0u;
    uint32_t fast_slow_weight_ratio = 3u;
    uint32_t aging_threshold_seq = 64u;
    Span<const int32_t> pin_cpus{};
    const slc_slot_workspace_ops_t* workspace_ops = nullptr;
    /// @SLUICE_1.6 trace ring tail extensions (0 = disabled, zero allocation).
    uint32_t trace_ring_capacity = 0u;
    TraceMask trace_init_mask = TraceMask::none;
    /// @SLUICE_1.7 opt-in queue-wait and task-exec latency histograms (0 overhead when false).
    bool enable_latency_hist = false;
    /// @SLUICE_1.10 flight-recorder overwrite-oldest mode for trace ring (requires trace_ring_capacity > 0).
    bool trace_overwrite_oldest = false;

    [[nodiscard]] Status to_raw(slc_engine_options_t& out) const noexcept {
        if (pin_cpus.size() > static_cast<std::size_t>(UINT32_MAX)) {
            return Error::invalid_arg;
        }
        const slc_err_t rc = slc_engine_options_init(&out, sizeof(out));
        if (rc != SLC_OK) {
            return from_raw_error(rc);
        }
        out.compute_threads = compute_threads;
        out.worker_stack_bytes = worker_stack_bytes;
        out.fast_slow_weight_ratio = fast_slow_weight_ratio;
        out.aging_threshold_seq = aging_threshold_seq;
        out.pin_cpu_ids = pin_cpus.empty() ? nullptr : pin_cpus.data();
        out.pin_cpu_count = pin_cpus.empty() ? 0u : static_cast<uint32_t>(pin_cpus.size());
        out.workspace_ops = workspace_ops;
        out.trace_ring_capacity = trace_ring_capacity;
        out.trace_init_mask = static_cast<uint32_t>(trace_init_mask);
#if defined(SLC_ABI_VERSION_1_7)
        out.flags = enable_latency_hist ? SLC_FLAG_LATENCY_HIST : 0u;
#  if defined(SLC_FLAG_TRACE_OVERWRITE_OLDEST)
        if (trace_overwrite_oldest) {
            out.flags |= SLC_FLAG_TRACE_OVERWRITE_OLDEST;
        }
#  endif
        out.reserved0 = 0u;
#endif
        return Status::ok();
    }
};

static_assert(std::is_aggregate_v<EngineConfig>, "EngineConfig must remain an aggregate");

/**
 * Aggregate configuration for ByteGate::create_ex (SLUICE_1.3).
 */
struct GateConfig {
    int64_t total_bytes = 0;
    int64_t fast_reserve_bytes = 0;
    bool clamp_oversized = false;
    uint32_t max_waiters_total = 0u;
    uint32_t max_waiters_slow = 0u;
    DeadlineMode deadline_mode = DeadlineMode::lazy;
    int64_t max_queued_bytes = 0;
    bool enable_latency_hist = false;
    uint32_t prealloc_lease_slots = 0u;
    /// @SLUICE_1.9 exact preallocated cancel-group capacity (0 = default; [1, 1u << 20]).
    uint32_t max_cancel_groups = 0u;

    [[nodiscard]] Status to_raw(slc_gate_options_t& out) const noexcept {
        const slc_err_t rc = slc_gate_options_init(&out, sizeof(out));
        if (rc != SLC_OK) {
            return from_raw_error(rc);
        }
        out.total_bytes = total_bytes;
        out.fast_reserve_bytes = fast_reserve_bytes;
        out.clamp_oversized = clamp_oversized ? 1u : 0u;
        out.max_waiters_total = max_waiters_total;
        out.max_waiters_slow = max_waiters_slow;
        out.deadline_mode = static_cast<uint32_t>(deadline_mode);
        out.max_queued_bytes = max_queued_bytes;
        out.flags = enable_latency_hist ? SLC_FLAG_LATENCY_HIST : 0u;
        out.prealloc_lease_slots = prealloc_lease_slots;
#if defined(SLC_ABI_VERSION_1_9)
        out.max_cancel_groups = max_cancel_groups;
#endif
        return Status::ok();
    }
};

static_assert(std::is_aggregate_v<GateConfig>, "GateConfig must remain an aggregate");

/**
 * Aggregate configuration for ResourceLane::create_ex (SLUICE_1.3).
 */
struct LaneConfig {
    uint32_t capacity_k = 0u;
    uint32_t fast_reserve_k = 0u;
    const slc_lane_ops_t* ops = nullptr;
    uint32_t max_waiters_total = 0u;
    uint32_t max_waiters_slow = 0u;
    DeadlineMode deadline_mode = DeadlineMode::lazy;
    bool enable_latency_hist = false;
    /// @SLUICE_1.9 exact preallocated cancel-group capacity (0 = default; [1, 1u << 20]).
    uint32_t max_cancel_groups = 0u;

    [[nodiscard]] Status to_raw(slc_lane_options_t& out) const noexcept {
        const slc_err_t rc = slc_lane_options_init(&out, sizeof(out));
        if (rc != SLC_OK) {
            return from_raw_error(rc);
        }
        out.capacity_k = capacity_k;
        out.fast_reserve_k = fast_reserve_k;
        out.ops = ops;
        out.max_waiters_total = max_waiters_total;
        out.max_waiters_slow = max_waiters_slow;
        out.deadline_mode = static_cast<uint32_t>(deadline_mode);
        out.flags = enable_latency_hist ? SLC_FLAG_LATENCY_HIST : 0u;
#if defined(SLC_ABI_VERSION_1_9)
        out.max_cancel_groups = max_cancel_groups;
#endif
        return Status::ok();
    }
};

static_assert(std::is_aggregate_v<LaneConfig>, "LaneConfig must remain an aggregate");

/**
 * Aggregate configuration for CompletionQueue::create (SLUICE_1.3).
 */
struct CqConfig {
    using nothrow_wake_fn_t = void (*)(void*) noexcept;

    nothrow_wake_fn_t wake_fn = nullptr;
    void* wake_ctx = nullptr;
    uint32_t flags = 0u;
    slc_cq_wake_fn_t raw_wake_fn = nullptr;

    CqConfig& set_wake_fn_raw(slc_cq_wake_fn_t fn, void* ctx = nullptr) noexcept {
        wake_fn = nullptr;
        raw_wake_fn = fn;
        wake_ctx = ctx;
        return *this;
    }

    [[nodiscard]] Status to_raw(slc_cq_options_t& out) const noexcept {
        const slc_err_t rc = slc_cq_options_init(&out, sizeof(out));
        if (rc != SLC_OK) {
            return from_raw_error(rc);
        }
        out.wake_fn = (wake_fn != nullptr)
                          ? reinterpret_cast<slc_cq_wake_fn_t>(wake_fn)
                          : raw_wake_fn;
        out.wake_ctx = wake_ctx;
        out.flags = flags;
        return Status::ok();
    }
};

static_assert(std::is_aggregate_v<CqConfig>, "CqConfig must remain an aggregate");

/**
 * Aggregate attributes for *_async_ex operations (SLUICE_1.3).
 */
struct OpAttrs {
    uint64_t priority_key = kDefaultLanePriority;
    uint64_t queue_deadline_ms = 0u;
    CqRef cq{};
    uint64_t user_tag = 0u;
    /// @SLUICE_1.6 caller correlation trace ID (0 = none).
    uint64_t trace_id = 0u;

    [[nodiscard]] Status to_raw(slc_op_attrs_t& out) const noexcept {
        const slc_err_t rc = slc_op_attrs_init(&out, sizeof(out));
        if (rc != SLC_OK) {
            return from_raw_error(rc);
        }
        out.priority_key = priority_key;
        out.queue_deadline_ms = queue_deadline_ms;
        out.cq_or_null = cq.native_handle();
        out.user_tag = user_tag;
        out.trace_id = trace_id;
        return Status::ok();
    }
};

static_assert(std::is_aggregate_v<OpAttrs>, "OpAttrs must remain an aggregate");

/**
 * Aggregate configuration for OrderedCommitter::create_ex / StreamingOrderedCommitter /
 * TypedStreamingCommitter (SLUICE_1.5).
 * Note (M4): `drain_mode` defaults to `CommitterDrainMode::engine_p0`.
 * `CommitPullResult::ownership_taken()` (SLC_COMMIT_OWNERSHIP_TAKEN) is ONLY honored in
 * `CommitterDrainMode::manual_pull`; under `engine_p0`, L0 still invokes the destroy callback.
 */
struct CommitterConfig {
    uint64_t total_items = 0u;
    uint32_t max_reorder_window = 0u;
    CommitterDrainMode drain_mode = CommitterDrainMode::engine_p0;
    CqRef ready_cq{};
    slc_cq_node_t* ready_node = nullptr;
    void* ready_user_ctx = nullptr;
    uint64_t ready_user_tag = 0u;
    uint32_t flags = 0u;
    /// @SLUICE_1.9 multi-slot window watch capacity (0 = default 16 inline slots; [1, 4096]).
    uint32_t max_window_watches = 0u;

    [[nodiscard]] Status to_raw(slc_committer_options_t& out) const noexcept {
        const slc_err_t rc = slc_committer_options_init(&out, sizeof(out));
        if (rc != SLC_OK) {
            return from_raw_error(rc);
        }
        out.total_items = total_items;
        out.max_reorder_window = max_reorder_window;
        out.drain_mode = static_cast<uint32_t>(drain_mode);
        out.ready_cq_or_null = ready_cq.native_handle();
        out.ready_node_or_null = ready_node;
        out.ready_user_ctx = ready_user_ctx;
        out.ready_user_tag = ready_user_tag;
        out.flags = flags;
#if defined(SLC_ABI_VERSION_1_9)
        out.max_window_watches = max_window_watches;
#endif
        return Status::ok();
    }
};

static_assert(std::is_aggregate_v<CommitterConfig>, "CommitterConfig must remain an aggregate");

class SlotWorkspaceOps;
class LaneOps;

template <typename T, typename Ctx = void>
class TypedSlotWorkspaceOps;

template <typename PermitT>
class TypedLaneOps;

namespace detail {

template <typename T>
inline constexpr bool is_valid_typed_ws_v =
    std::conjunction<
        std::bool_constant<is_valid_typed_object_v<T>>,
        std::is_nothrow_destructible<T>,
        std::is_nothrow_default_constructible<T>,
        is_aligned_for_global_new_impl<T>>::value;

template <typename PermitT>
inline constexpr bool is_valid_typed_permit_base_v =
    std::conjunction<
        std::bool_constant<is_valid_typed_object_v<PermitT>>,
        std::is_nothrow_destructible<PermitT>,
        is_aligned_for_global_new_impl<PermitT>>::value;

template <auto InitFn, typename T, typename Ctx>
inline slc_err_t invoke_typed_init(uint32_t id, T& obj, Ctx* ctx) noexcept {
    using Fn = decltype(InitFn);
    if constexpr (is_nothrow_invocable_exact_v<Status, Fn&, uint32_t, T&>) {
        (void)ctx;
        return InitFn(static_cast<uint32_t&&>(id), obj).raw_code();
    } else if constexpr (is_nothrow_invocable_exact_v<slc_err_t, Fn&, uint32_t, T&>) {
        (void)ctx;
        return InitFn(static_cast<uint32_t&&>(id), obj);
    } else if constexpr (is_nothrow_invocable_exact_v<Status, Fn&, uint32_t, T&, Ctx*>) {
        return InitFn(static_cast<uint32_t&&>(id), obj, static_cast<Ctx*>(ctx)).raw_code();
    } else {
        return InitFn(static_cast<uint32_t&&>(id), obj, static_cast<Ctx*>(ctx));
    }
}

template <typename T>
inline void typed_ws_destroy_trampoline(uint32_t slot_id, void* user_ctx, void* workspace) noexcept {
    (void)slot_id;
    (void)user_ctx;
    if (workspace != nullptr) {
        ::delete static_cast<T*>(workspace);
    }
}

template <typename T>
inline slc_err_t typed_ws_init_default_trampoline(
    uint32_t slot_id, void* user_ctx, void** out_workspace) noexcept {
    (void)slot_id;
    (void)user_ctx;
    if (out_workspace == nullptr) {
        return SLC_ERR_INVALID_ARG;
    }
    *out_workspace = nullptr;
    T* p = ::new (std::nothrow) T();
    if (p == nullptr) {
        return SLC_ERR_NO_MEM;
    }
    assert((reinterpret_cast<std::uintptr_t>(p) % alignof(T)) == 0u);
    *out_workspace = p;
    return SLC_OK;
}

template <typename T, auto InitFn, typename Ctx>
inline slc_err_t typed_ws_init_fn_trampoline(
    uint32_t slot_id, void* user_ctx, void** out_workspace) noexcept {
    if (out_workspace == nullptr) {
        return SLC_ERR_INVALID_ARG;
    }
    *out_workspace = nullptr;
    T* p = ::new (std::nothrow) T();
    if (p == nullptr) {
        return SLC_ERR_NO_MEM;
    }
    const slc_err_t rc = invoke_typed_init<InitFn>(slot_id, *p, static_cast<Ctx*>(user_ctx));
    if (rc != SLC_OK) {
        ::delete p;
        return (rc < 0) ? rc : SLC_ERR_INTERNAL;
    }
    assert((reinterpret_cast<std::uintptr_t>(p) % alignof(T)) == 0u);
    *out_workspace = p;
    return SLC_OK;
}

template <typename PermitT>
inline void typed_permit_destroy_trampoline(
    uint32_t permit_id, void* user_ctx, void* permit_ctx) noexcept {
    (void)permit_id;
    (void)user_ctx;
    if (permit_ctx != nullptr) {
        ::delete static_cast<PermitT*>(permit_ctx);
    }
}

template <typename PermitT>
inline slc_err_t typed_permit_init_default_trampoline(
    uint32_t permit_id, void* user_ctx, void** out_permit_ctx) noexcept {
    (void)permit_id;
    (void)user_ctx;
    if (out_permit_ctx == nullptr) {
        return SLC_ERR_INVALID_ARG;
    }
    *out_permit_ctx = nullptr;
    PermitT* p = ::new (std::nothrow) PermitT();
    if (p == nullptr) {
        return SLC_ERR_NO_MEM;
    }
    assert((reinterpret_cast<std::uintptr_t>(p) % alignof(PermitT)) == 0u);
    *out_permit_ctx = p;
    return SLC_OK;
}

template <typename PermitT>
inline slc_err_t typed_permit_init_with_id_trampoline(
    uint32_t permit_id, void* user_ctx, void** out_permit_ctx) noexcept {
    (void)user_ctx;
    if (out_permit_ctx == nullptr) {
        return SLC_ERR_INVALID_ARG;
    }
    *out_permit_ctx = nullptr;
    PermitT* p = ::new (std::nothrow) PermitT(static_cast<uint32_t&&>(permit_id));
    if (p == nullptr) {
        return SLC_ERR_NO_MEM;
    }
    assert((reinterpret_cast<std::uintptr_t>(p) % alignof(PermitT)) == 0u);
    *out_permit_ctx = p;
    return SLC_OK;
}

template <typename PermitT, typename Ctx>
inline slc_err_t typed_permit_init_ctor_trampoline(
    uint32_t permit_id, void* user_ctx, void** out_permit_ctx) noexcept {
    if (out_permit_ctx == nullptr) {
        return SLC_ERR_INVALID_ARG;
    }
    *out_permit_ctx = nullptr;
    Ctx* ctx = static_cast<Ctx*>(user_ctx);
    PermitT* p = ::new (std::nothrow) PermitT(static_cast<uint32_t&&>(permit_id), static_cast<Ctx*&&>(ctx));
    if (p == nullptr) {
        return SLC_ERR_NO_MEM;
    }
    assert((reinterpret_cast<std::uintptr_t>(p) % alignof(PermitT)) == 0u);
    *out_permit_ctx = p;
    return SLC_OK;
}

template <typename PermitT, auto InitFn, typename Ctx>
inline slc_err_t typed_permit_init_fn_trampoline(
    uint32_t permit_id, void* user_ctx, void** out_permit_ctx) noexcept {
    if (out_permit_ctx == nullptr) {
        return SLC_ERR_INVALID_ARG;
    }
    *out_permit_ctx = nullptr;
    PermitT* p = ::new (std::nothrow) PermitT();
    if (p == nullptr) {
        return SLC_ERR_NO_MEM;
    }
    const slc_err_t rc = invoke_typed_init<InitFn>(permit_id, *p, static_cast<Ctx*>(user_ctx));
    if (rc != SLC_OK) {
        ::delete p;
        return (rc < 0) ? rc : SLC_ERR_INTERNAL;
    }
    assert((reinterpret_cast<std::uintptr_t>(p) % alignof(PermitT)) == 0u);
    *out_permit_ctx = p;
    return SLC_OK;
}

} // namespace detail

/**
 * Non-template wrapper for slc_slot_workspace_ops_t (SLUICE_1.0).
 * Reserved non-template name for Phase 2 static factory extension.
 */
class SlotWorkspaceOps {
public:
    using init_fn_t = slc_err_t (*)(uint32_t slot_id, void* user_ctx, void** out_workspace) noexcept;
    using destroy_fn_t = void (*)(uint32_t slot_id, void* user_ctx, void* workspace) noexcept;
    using task_hook_fn_t = void (*)(uint32_t slot_id, void* user_ctx, void* workspace) noexcept;

    using raw_init_fn_t = slc_err_t (*)(uint32_t slot_id, void* user_ctx, void** out_workspace);
    using raw_destroy_fn_t = void (*)(uint32_t slot_id, void* user_ctx, void* workspace);
    using raw_task_hook_fn_t = void (*)(uint32_t slot_id, void* user_ctx, void* workspace);

    SlotWorkspaceOps() noexcept {
        const slc_err_t rc = slc_slot_workspace_ops_init(&raw_, sizeof(raw_));
        assert(rc == SLC_OK && "slc_slot_workspace_ops_init failed");
        (void)rc;
    }

    template <typename T,
              std::enable_if_t<detail::is_valid_typed_ws_v<T> &&
                               (slot_type_tag<T>::value != 0u),
                               int> = 0>
#if SLUICE_CXX_HAS_CONCEPTS
        requires detail::is_valid_typed_ws_v<T> && (slot_type_tag<T>::value != 0u)
#endif
    [[nodiscard]] static TypedSlotWorkspaceOps<T> for_type() noexcept;

    template <typename T,
              std::enable_if_t<detail::is_valid_typed_ws_v<T>, int> = 0>
#if SLUICE_CXX_HAS_CONCEPTS
        requires detail::is_valid_typed_ws_v<T>
#endif
    [[nodiscard]] static TypedSlotWorkspaceOps<T> for_type(uint64_t tag) noexcept;

    template <typename T,
              auto InitFn,
              std::enable_if_t<detail::is_valid_typed_ws_v<T> &&
                               detail::is_nonnull_fn_nttp_v<InitFn> &&
                               detail::is_nothrow_typed_init_v<decltype(InitFn), T>,
                               int> = 0>
#if SLUICE_CXX_HAS_CONCEPTS
        requires (detail::is_valid_typed_ws_v<T> &&
                  detail::is_nonnull_fn_nttp_v<InitFn> &&
                  detail::is_nothrow_typed_init_v<decltype(InitFn), T>)
#endif
    [[nodiscard]] static TypedSlotWorkspaceOps<T> for_type_init(
        uint64_t tag = slot_type_tag<T>::value) noexcept;

    template <typename T,
              auto InitFn,
              typename Ctx,
              std::enable_if_t<detail::is_valid_typed_ws_v<T> &&
                               detail::is_nonnull_fn_nttp_v<InitFn> &&
                               detail::is_nothrow_typed_init_ctx_v<decltype(InitFn), T, Ctx>,
                               int> = 0>
#if SLUICE_CXX_HAS_CONCEPTS
        requires (detail::is_valid_typed_ws_v<T> &&
                  detail::is_nonnull_fn_nttp_v<InitFn> &&
                  detail::is_nothrow_typed_init_ctx_v<decltype(InitFn), T, Ctx>)
#endif
    [[nodiscard]] static TypedSlotWorkspaceOps<T, Ctx> for_type_init(
        Ctx* ctx, uint64_t tag = slot_type_tag<T>::value) noexcept;

    [[nodiscard]] Status reset() noexcept {
        return status_from_raw(slc_slot_workspace_ops_init(&raw_, sizeof(raw_)));
    }

    SlotWorkspaceOps& type_tag(uint64_t tag) noexcept {
        raw_.type_tag = tag;
        return *this;
    }

    SlotWorkspaceOps& workspace_bytes(std::size_t bytes) noexcept {
        raw_.workspace_bytes = bytes;
        return *this;
    }

    SlotWorkspaceOps& user_ctx(void* ctx) noexcept {
        raw_.user_ctx = ctx;
        return *this;
    }

    SlotWorkspaceOps& init(init_fn_t fn) noexcept {
        raw_.init = reinterpret_cast<raw_init_fn_t>(fn);
        return *this;
    }

    SlotWorkspaceOps& destroy(destroy_fn_t fn) noexcept {
        raw_.destroy = reinterpret_cast<raw_destroy_fn_t>(fn);
        return *this;
    }

    SlotWorkspaceOps& on_task_enter(task_hook_fn_t fn) noexcept {
        raw_.on_task_enter = reinterpret_cast<raw_task_hook_fn_t>(fn);
        return *this;
    }

    SlotWorkspaceOps& on_task_leave(task_hook_fn_t fn) noexcept {
        raw_.on_task_leave = reinterpret_cast<raw_task_hook_fn_t>(fn);
        return *this;
    }

    /// Raw C pointer setters: caller guarantees callback is noexcept.
    SlotWorkspaceOps& init_raw(raw_init_fn_t fn) noexcept {
        raw_.init = fn;
        return *this;
    }

    SlotWorkspaceOps& destroy_raw(raw_destroy_fn_t fn) noexcept {
        raw_.destroy = fn;
        return *this;
    }

    SlotWorkspaceOps& on_task_enter_raw(raw_task_hook_fn_t fn) noexcept {
        raw_.on_task_enter = fn;
        return *this;
    }

    SlotWorkspaceOps& on_task_leave_raw(raw_task_hook_fn_t fn) noexcept {
        raw_.on_task_leave = fn;
        return *this;
    }

    [[nodiscard]] const slc_slot_workspace_ops_t* raw() const noexcept { return &raw_; }
    [[nodiscard]] slc_slot_workspace_ops_t* raw() noexcept { return &raw_; }

private:
    slc_slot_workspace_ops_t raw_{};
};

/**
 * Type-bound SlotWorkspaceOps<T, Ctx> (SLUICE_1.0).
 * Note: The ops table itself need only outlive Engine::create(...); any Ctx*
 * used by task hooks/destroy MUST outlive actual native slc_engine_destroy() == SLC_OK.
 */
template <typename T, typename Ctx>
class TypedSlotWorkspaceOps {
    static_assert(detail::is_valid_typed_ws_v<T>,
                  "TypedSlotWorkspaceOps requires an unqualified, nothrow default-constructible "
                  "and nothrow destructible object type T aligned for global new");

public:
    template <auto HookFn,
              std::enable_if_t<detail::is_nonnull_fn_nttp_v<HookFn> &&
                               detail::is_nothrow_typed_hook_v<decltype(HookFn), T, Ctx>,
                               int> = 0>
#if SLUICE_CXX_HAS_CONCEPTS
        requires (detail::is_nonnull_fn_nttp_v<HookFn> &&
                  detail::is_nothrow_typed_hook_v<decltype(HookFn), T, Ctx>)
#endif
    TypedSlotWorkspaceOps& on_task_enter() & noexcept {
        ops_.on_task_enter(&TypedSlotWorkspaceOps::template hook_trampoline<HookFn>);
        return *this;
    }

    template <auto HookFn,
              std::enable_if_t<detail::is_nonnull_fn_nttp_v<HookFn> &&
                               detail::is_nothrow_typed_hook_v<decltype(HookFn), T, Ctx>,
                               int> = 0>
#if SLUICE_CXX_HAS_CONCEPTS
        requires (detail::is_nonnull_fn_nttp_v<HookFn> &&
                  detail::is_nothrow_typed_hook_v<decltype(HookFn), T, Ctx>)
#endif
    [[nodiscard]] TypedSlotWorkspaceOps on_task_enter() && noexcept {
        ops_.on_task_enter(&TypedSlotWorkspaceOps::template hook_trampoline<HookFn>);
        return *this;
    }

    template <auto HookFn,
              std::enable_if_t<detail::is_nonnull_fn_nttp_v<HookFn> &&
                               detail::is_nothrow_typed_hook_v<decltype(HookFn), T, Ctx>,
                               int> = 0>
#if SLUICE_CXX_HAS_CONCEPTS
        requires (detail::is_nonnull_fn_nttp_v<HookFn> &&
                  detail::is_nothrow_typed_hook_v<decltype(HookFn), T, Ctx>)
#endif
    TypedSlotWorkspaceOps& on_task_leave() & noexcept {
        ops_.on_task_leave(&TypedSlotWorkspaceOps::template hook_trampoline<HookFn>);
        return *this;
    }

    template <auto HookFn,
              std::enable_if_t<detail::is_nonnull_fn_nttp_v<HookFn> &&
                               detail::is_nothrow_typed_hook_v<decltype(HookFn), T, Ctx>,
                               int> = 0>
#if SLUICE_CXX_HAS_CONCEPTS
        requires (detail::is_nonnull_fn_nttp_v<HookFn> &&
                  detail::is_nothrow_typed_hook_v<decltype(HookFn), T, Ctx>)
#endif
    [[nodiscard]] TypedSlotWorkspaceOps on_task_leave() && noexcept {
        ops_.on_task_leave(&TypedSlotWorkspaceOps::template hook_trampoline<HookFn>);
        return *this;
    }

    [[nodiscard]] const slc_slot_workspace_ops_t* raw() const & noexcept { return ops_.raw(); }
    const slc_slot_workspace_ops_t* raw() const && = delete;

    [[nodiscard]] const SlotWorkspaceOps& ops() const & noexcept { return ops_; }
    const SlotWorkspaceOps& ops() const && = delete;

    [[nodiscard]] uint64_t type_tag() const noexcept { return ops_.raw()->type_tag; }

private:
    friend class SlotWorkspaceOps;

    template <auto HookFn>
    static void hook_trampoline(uint32_t slot_id, void* user_ctx, void* workspace) noexcept {
        if (workspace == nullptr) {
            return;
        }
        assert((reinterpret_cast<std::uintptr_t>(workspace) % alignof(T)) == 0u);
        T& ws = *static_cast<T*>(workspace);
        using Fn = decltype(HookFn);
        if constexpr (detail::is_nothrow_invocable_exact_v<void, Fn&, uint32_t, T&>) {
            (void)user_ctx;
            HookFn(static_cast<uint32_t&&>(slot_id), ws);
        } else if constexpr (!std::is_void_v<Ctx> &&
                             detail::is_nothrow_invocable_exact_v<void, Fn&, uint32_t, T&, Ctx*>) {
            HookFn(static_cast<uint32_t&&>(slot_id), ws, static_cast<Ctx*>(user_ctx));
        } else {
            HookFn(static_cast<uint32_t&&>(slot_id), ws, static_cast<void*>(user_ctx));
        }
    }

    explicit TypedSlotWorkspaceOps(const SlotWorkspaceOps& ops) noexcept : ops_(ops) {}

    SlotWorkspaceOps ops_{};
};

template <typename T,
          std::enable_if_t<detail::is_valid_typed_ws_v<T> &&
                           (slot_type_tag<T>::value != 0u),
                           int>>
#if SLUICE_CXX_HAS_CONCEPTS
    requires detail::is_valid_typed_ws_v<T> && (slot_type_tag<T>::value != 0u)
#endif
inline TypedSlotWorkspaceOps<T> SlotWorkspaceOps::for_type() noexcept {
    return for_type<T>(slot_type_tag<T>::value);
}

template <typename T,
          std::enable_if_t<detail::is_valid_typed_ws_v<T>, int>>
#if SLUICE_CXX_HAS_CONCEPTS
    requires detail::is_valid_typed_ws_v<T>
#endif
inline TypedSlotWorkspaceOps<T> SlotWorkspaceOps::for_type(uint64_t tag) noexcept {
    assert(tag != 0u && "SlotWorkspaceOps::for_type requires non-zero type_tag");
    SlotWorkspaceOps ops;
    ops.type_tag(tag)
        .workspace_bytes(sizeof(T))
        .init(&detail::typed_ws_init_default_trampoline<T>)
        .destroy(&detail::typed_ws_destroy_trampoline<T>);
    return TypedSlotWorkspaceOps<T>(ops);
}

template <typename T,
          auto InitFn,
          std::enable_if_t<detail::is_valid_typed_ws_v<T> &&
                           detail::is_nonnull_fn_nttp_v<InitFn> &&
                           detail::is_nothrow_typed_init_v<decltype(InitFn), T>,
                           int>>
#if SLUICE_CXX_HAS_CONCEPTS
    requires (detail::is_valid_typed_ws_v<T> &&
              detail::is_nonnull_fn_nttp_v<InitFn> &&
              detail::is_nothrow_typed_init_v<decltype(InitFn), T>)
#endif
inline TypedSlotWorkspaceOps<T> SlotWorkspaceOps::for_type_init(uint64_t tag) noexcept {
    assert(tag != 0u && "SlotWorkspaceOps::for_type_init requires non-zero type_tag");
    SlotWorkspaceOps ops;
    ops.type_tag(tag)
        .workspace_bytes(sizeof(T))
        .init(&detail::typed_ws_init_fn_trampoline<T, InitFn, void>)
        .destroy(&detail::typed_ws_destroy_trampoline<T>);
    return TypedSlotWorkspaceOps<T>(ops);
}

template <typename T,
          auto InitFn,
          typename Ctx,
          std::enable_if_t<detail::is_valid_typed_ws_v<T> &&
                           detail::is_nonnull_fn_nttp_v<InitFn> &&
                           detail::is_nothrow_typed_init_ctx_v<decltype(InitFn), T, Ctx>,
                           int>>
#if SLUICE_CXX_HAS_CONCEPTS
    requires (detail::is_valid_typed_ws_v<T> &&
              detail::is_nonnull_fn_nttp_v<InitFn> &&
              detail::is_nothrow_typed_init_ctx_v<decltype(InitFn), T, Ctx>)
#endif
inline TypedSlotWorkspaceOps<T, Ctx> SlotWorkspaceOps::for_type_init(
    Ctx* ctx, uint64_t tag) noexcept {
    assert(tag != 0u && "SlotWorkspaceOps::for_type_init requires non-zero type_tag");
    SlotWorkspaceOps ops;
    ops.type_tag(tag)
        .workspace_bytes(sizeof(T))
        .user_ctx(const_cast<void*>(static_cast<const void*>(ctx)))
        .init(&detail::typed_ws_init_fn_trampoline<T, InitFn, Ctx>)
        .destroy(&detail::typed_ws_destroy_trampoline<T>);
    return TypedSlotWorkspaceOps<T, Ctx>(ops);
}

/**
 * Non-template wrapper for slc_lane_ops_t (SLUICE_1.0).
 * Reserved non-template name for Phase 2 static factory extension.
 */
class LaneOps {
public:
    using init_permit_fn_t = slc_err_t (*)(uint32_t permit_id, void* user_ctx, void** out_permit_ctx) noexcept;
    using destroy_permit_fn_t = void (*)(uint32_t permit_id, void* user_ctx, void* permit_ctx) noexcept;

    using raw_init_permit_fn_t = slc_err_t (*)(uint32_t permit_id, void* user_ctx, void** out_permit_ctx);
    using raw_destroy_permit_fn_t = void (*)(uint32_t permit_id, void* user_ctx, void* permit_ctx);

    LaneOps() noexcept {
        const slc_err_t rc = slc_lane_ops_init(&raw_, sizeof(raw_));
        assert(rc == SLC_OK && "slc_lane_ops_init failed");
        (void)rc;
    }

    template <typename PermitT,
              std::enable_if_t<detail::is_valid_typed_permit_base_v<PermitT> &&
                               std::is_nothrow_default_constructible_v<PermitT>,
                               int> = 0>
#if SLUICE_CXX_HAS_CONCEPTS
        requires detail::is_valid_typed_permit_base_v<PermitT> &&
                 std::is_nothrow_default_constructible_v<PermitT>
#endif
    [[nodiscard]] static TypedLaneOps<PermitT> for_permit(
        uint64_t tag = permit_type_tag<PermitT>::value) noexcept;

    template <typename PermitT,
              std::enable_if_t<detail::is_valid_typed_permit_base_v<PermitT> &&
                               std::is_nothrow_constructible_v<PermitT, uint32_t>,
                               int> = 0>
#if SLUICE_CXX_HAS_CONCEPTS
        requires detail::is_valid_typed_permit_base_v<PermitT> &&
                 std::is_nothrow_constructible_v<PermitT, uint32_t>
#endif
    [[nodiscard]] static TypedLaneOps<PermitT> for_permit_with_id(
        uint64_t tag = permit_type_tag<PermitT>::value) noexcept;

    template <typename PermitT,
              typename Ctx,
              std::enable_if_t<detail::is_valid_typed_permit_base_v<PermitT> &&
                               std::is_nothrow_constructible_v<PermitT, uint32_t, Ctx*>,
                               int> = 0>
#if SLUICE_CXX_HAS_CONCEPTS
        requires detail::is_valid_typed_permit_base_v<PermitT> &&
                 std::is_nothrow_constructible_v<PermitT, uint32_t, Ctx*>
#endif
    [[nodiscard]] static TypedLaneOps<PermitT> for_permit_ctor(
        Ctx* ctx, uint64_t tag = permit_type_tag<PermitT>::value) noexcept;

    template <typename PermitT,
              auto InitFn,
              std::enable_if_t<detail::is_valid_typed_permit_base_v<PermitT> &&
                               std::is_nothrow_default_constructible_v<PermitT> &&
                               detail::is_nonnull_fn_nttp_v<InitFn> &&
                               detail::is_nothrow_typed_init_v<decltype(InitFn), PermitT>,
                               int> = 0>
#if SLUICE_CXX_HAS_CONCEPTS
        requires (detail::is_valid_typed_permit_base_v<PermitT> &&
                  std::is_nothrow_default_constructible_v<PermitT> &&
                  detail::is_nonnull_fn_nttp_v<InitFn> &&
                  detail::is_nothrow_typed_init_v<decltype(InitFn), PermitT>)
#endif
    [[nodiscard]] static TypedLaneOps<PermitT> for_permit_init(
        uint64_t tag = permit_type_tag<PermitT>::value) noexcept;

    template <typename PermitT,
              auto InitFn,
              typename Ctx,
              std::enable_if_t<detail::is_valid_typed_permit_base_v<PermitT> &&
                               std::is_nothrow_default_constructible_v<PermitT> &&
                               detail::is_nonnull_fn_nttp_v<InitFn> &&
                               detail::is_nothrow_typed_init_ctx_v<decltype(InitFn), PermitT, Ctx>,
                               int> = 0>
#if SLUICE_CXX_HAS_CONCEPTS
        requires (detail::is_valid_typed_permit_base_v<PermitT> &&
                  std::is_nothrow_default_constructible_v<PermitT> &&
                  detail::is_nonnull_fn_nttp_v<InitFn> &&
                  detail::is_nothrow_typed_init_ctx_v<decltype(InitFn), PermitT, Ctx>)
#endif
    [[nodiscard]] static TypedLaneOps<PermitT> for_permit_init(
        Ctx* ctx, uint64_t tag = permit_type_tag<PermitT>::value) noexcept;

    [[nodiscard]] Status reset() noexcept {
        return status_from_raw(slc_lane_ops_init(&raw_, sizeof(raw_)));
    }

    LaneOps& type_tag(uint64_t tag) noexcept {
        raw_.type_tag = tag;
        return *this;
    }

    LaneOps& user_ctx(void* ctx) noexcept {
        raw_.user_ctx = ctx;
        return *this;
    }

    LaneOps& init_permit(init_permit_fn_t fn) noexcept {
        raw_.init_permit = reinterpret_cast<raw_init_permit_fn_t>(fn);
        return *this;
    }

    LaneOps& destroy_permit(destroy_permit_fn_t fn) noexcept {
        raw_.destroy_permit = reinterpret_cast<raw_destroy_permit_fn_t>(fn);
        return *this;
    }

    /// Raw C pointer setters: caller guarantees callback is noexcept.
    LaneOps& init_permit_raw(raw_init_permit_fn_t fn) noexcept {
        raw_.init_permit = fn;
        return *this;
    }

    LaneOps& destroy_permit_raw(raw_destroy_permit_fn_t fn) noexcept {
        raw_.destroy_permit = fn;
        return *this;
    }

    [[nodiscard]] const slc_lane_ops_t* raw() const noexcept { return &raw_; }
    [[nodiscard]] slc_lane_ops_t* raw() noexcept { return &raw_; }

private:
    slc_lane_ops_t raw_{};
};

/**
 * Type-bound LaneOps<PermitT> (SLUICE_1.0).
 * Note: The ops table itself need only outlive ResourceLane/TypedResourceLane::create[_ex];
 * any Ctx* used by PermitT or destroy callbacks MUST outlive actual native slc_lane_destroy() == SLC_OK.
 */
template <typename PermitT>
class TypedLaneOps {
    static_assert(detail::is_valid_typed_permit_base_v<PermitT>,
                  "TypedLaneOps requires an unqualified, nothrow destructible object type "
                  "PermitT aligned for global new");

public:
    [[nodiscard]] const slc_lane_ops_t* raw() const & noexcept { return ops_.raw(); }
    const slc_lane_ops_t* raw() const && = delete;

    [[nodiscard]] const LaneOps& ops() const & noexcept { return ops_; }
    const LaneOps& ops() const && = delete;

    [[nodiscard]] uint64_t type_tag() const noexcept { return ops_.raw()->type_tag; }

private:
    friend class LaneOps;

    explicit TypedLaneOps(const LaneOps& ops) noexcept : ops_(ops) {}

    LaneOps ops_{};
};

template <typename PermitT,
          std::enable_if_t<detail::is_valid_typed_permit_base_v<PermitT> &&
                           std::is_nothrow_default_constructible_v<PermitT>,
                           int>>
#if SLUICE_CXX_HAS_CONCEPTS
    requires detail::is_valid_typed_permit_base_v<PermitT> &&
             std::is_nothrow_default_constructible_v<PermitT>
#endif
inline TypedLaneOps<PermitT> LaneOps::for_permit(uint64_t tag) noexcept {
    LaneOps ops;
    ops.type_tag(tag)
        .init_permit(&detail::typed_permit_init_default_trampoline<PermitT>)
        .destroy_permit(&detail::typed_permit_destroy_trampoline<PermitT>);
    return TypedLaneOps<PermitT>(ops);
}

template <typename PermitT,
          std::enable_if_t<detail::is_valid_typed_permit_base_v<PermitT> &&
                           std::is_nothrow_constructible_v<PermitT, uint32_t>,
                           int>>
#if SLUICE_CXX_HAS_CONCEPTS
    requires detail::is_valid_typed_permit_base_v<PermitT> &&
             std::is_nothrow_constructible_v<PermitT, uint32_t>
#endif
inline TypedLaneOps<PermitT> LaneOps::for_permit_with_id(uint64_t tag) noexcept {
    LaneOps ops;
    ops.type_tag(tag)
        .init_permit(&detail::typed_permit_init_with_id_trampoline<PermitT>)
        .destroy_permit(&detail::typed_permit_destroy_trampoline<PermitT>);
    return TypedLaneOps<PermitT>(ops);
}

template <typename PermitT,
          typename Ctx,
          std::enable_if_t<detail::is_valid_typed_permit_base_v<PermitT> &&
                           std::is_nothrow_constructible_v<PermitT, uint32_t, Ctx*>,
                           int>>
#if SLUICE_CXX_HAS_CONCEPTS
    requires detail::is_valid_typed_permit_base_v<PermitT> &&
             std::is_nothrow_constructible_v<PermitT, uint32_t, Ctx*>
#endif
inline TypedLaneOps<PermitT> LaneOps::for_permit_ctor(Ctx* ctx, uint64_t tag) noexcept {
    LaneOps ops;
    ops.type_tag(tag)
        .user_ctx(const_cast<void*>(static_cast<const void*>(ctx)))
        .init_permit(&detail::typed_permit_init_ctor_trampoline<PermitT, Ctx>)
        .destroy_permit(&detail::typed_permit_destroy_trampoline<PermitT>);
    return TypedLaneOps<PermitT>(ops);
}

template <typename PermitT,
          auto InitFn,
          std::enable_if_t<detail::is_valid_typed_permit_base_v<PermitT> &&
                           std::is_nothrow_default_constructible_v<PermitT> &&
                           detail::is_nonnull_fn_nttp_v<InitFn> &&
                           detail::is_nothrow_typed_init_v<decltype(InitFn), PermitT>,
                           int>>
#if SLUICE_CXX_HAS_CONCEPTS
    requires (detail::is_valid_typed_permit_base_v<PermitT> &&
              std::is_nothrow_default_constructible_v<PermitT> &&
              detail::is_nonnull_fn_nttp_v<InitFn> &&
              detail::is_nothrow_typed_init_v<decltype(InitFn), PermitT>)
#endif
inline TypedLaneOps<PermitT> LaneOps::for_permit_init(uint64_t tag) noexcept {
    LaneOps ops;
    ops.type_tag(tag)
        .init_permit(&detail::typed_permit_init_fn_trampoline<PermitT, InitFn, void>)
        .destroy_permit(&detail::typed_permit_destroy_trampoline<PermitT>);
    return TypedLaneOps<PermitT>(ops);
}

template <typename PermitT,
          auto InitFn,
          typename Ctx,
          std::enable_if_t<detail::is_valid_typed_permit_base_v<PermitT> &&
                           std::is_nothrow_default_constructible_v<PermitT> &&
                           detail::is_nonnull_fn_nttp_v<InitFn> &&
                           detail::is_nothrow_typed_init_ctx_v<decltype(InitFn), PermitT, Ctx>,
                           int>>
#if SLUICE_CXX_HAS_CONCEPTS
    requires (detail::is_valid_typed_permit_base_v<PermitT> &&
              std::is_nothrow_default_constructible_v<PermitT> &&
              detail::is_nonnull_fn_nttp_v<InitFn> &&
              detail::is_nothrow_typed_init_ctx_v<decltype(InitFn), PermitT, Ctx>)
#endif
inline TypedLaneOps<PermitT> LaneOps::for_permit_init(Ctx* ctx, uint64_t tag) noexcept {
    LaneOps ops;
    ops.type_tag(tag)
        .user_ctx(const_cast<void*>(static_cast<const void*>(ctx)))
        .init_permit(&detail::typed_permit_init_fn_trampoline<PermitT, InitFn, Ctx>)
        .destroy_permit(&detail::typed_permit_destroy_trampoline<PermitT>);
    return TypedLaneOps<PermitT>(ops);
}

/**
 * Value-initialized latency histogram snapshot wrapper (0 C calls on construction).
 */
class LatencyHist {
public:
    LatencyHist() noexcept {
        std::memset(&raw_, 0, sizeof(raw_));
        raw_.struct_size = static_cast<uint32_t>(sizeof(raw_));
        raw_.abi_version = SLC_LATENCY_HIST_ABI_VERSION;
    }

    [[nodiscard]] uint32_t abi_version() const noexcept { return raw_.abi_version; }
    [[nodiscard]] uint64_t total_samples() const noexcept { return raw_.total_samples; }
    [[nodiscard]] uint64_t sum_us() const noexcept { return raw_.sum_us; }
    [[nodiscard]] uint64_t max_us() const noexcept { return raw_.max_us; }

    [[nodiscard]] Span<const uint64_t, kLatencyBuckets> buckets() const noexcept {
        return Span<const uint64_t, kLatencyBuckets>(raw_.buckets, kLatencyBuckets);
    }

    [[nodiscard]] uint64_t bucket(std::size_t idx) const noexcept {
        return (idx < kLatencyBuckets) ? raw_.buckets[idx] : 0u;
    }

    [[nodiscard]] const slc_latency_hist_t* raw() const noexcept { return &raw_; }
    [[nodiscard]] slc_latency_hist_t* raw() noexcept { return &raw_; }

private:
    slc_latency_hist_t raw_{};
};

} // namespace cxx
} // namespace sluice

#endif // SLUICE_CXX_CONFIG_HPP
