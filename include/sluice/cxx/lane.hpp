#ifndef SLUICE_CXX_LANE_HPP
#define SLUICE_CXX_LANE_HPP

#include <sluice/cxx/config.hpp>
#include <sluice/cxx/engine.hpp>
#include <sluice/cxx/op.hpp>

#include <cassert>
#include <cstddef>
#include <cstdint>
#include <memory>
#include <type_traits>
#include <utility>

namespace sluice {
namespace cxx {

struct LaneSyncResult {
    slc_err_t raw_leaf_rc = SLC_OK;

    [[nodiscard]] constexpr bool leaf_ok() const noexcept { return raw_leaf_rc == SLC_OK; }
    [[nodiscard]] constexpr Status leaf_status() const noexcept {
        return status_from_raw(raw_leaf_rc);
    }
    [[nodiscard]] constexpr Error leaf_error() const noexcept {
        return from_raw_error(raw_leaf_rc);
    }
};

/**
 * Trivially copyable discriminated outcome of ResourceLane::run_async*.
 */
class LaneRunOutcome {
public:
    [[nodiscard]] static constexpr LaneRunOutcome make_completed(slc_err_t leaf_rc) noexcept {
        return LaneRunOutcome(true, leaf_rc, OpHandle{});
    }

    [[nodiscard]] static constexpr LaneRunOutcome make_pending(OpHandle op) noexcept {
        return LaneRunOutcome(false, SLC_OK, op);
    }

    [[nodiscard]] constexpr bool is_completed() const noexcept { return completed_; }
    [[nodiscard]] constexpr bool is_pending() const noexcept { return !completed_; }

    [[nodiscard]] constexpr LaneSyncResult result() const noexcept {
        assert(completed_ && "LaneRunOutcome::result called when pending");
        return LaneSyncResult{leaf_rc_};
    }

    [[nodiscard]] constexpr OpHandle op() const noexcept {
        assert(!completed_ && "LaneRunOutcome::op called when completed");
        return op_;
    }

private:
    constexpr LaneRunOutcome(bool completed, slc_err_t leaf_rc, OpHandle op) noexcept
        : completed_(completed), leaf_rc_(leaf_rc), op_(op) {}

    bool completed_ = false;
    slc_err_t leaf_rc_ = SLC_OK;
    OpHandle op_{};
};

static_assert(std::is_trivially_copyable_v<LaneRunOutcome>,
              "LaneRunOutcome must be trivially copyable");

struct LaneStats {
    uint32_t abi_version = 0u;
    uint32_t capacity_k = 0u;
    uint32_t fast_reserve_k = 0u;
    uint32_t active_permits = 0u;
    uint64_t queued_fast = 0u;
    uint64_t queued_slow = 0u;
    uint64_t total_runs = 0u;
    uint64_t total_cancellations = 0u;
    uint64_t total_overloaded = 0u;
    uint64_t total_deadline_expired = 0u;
    uint32_t active_limit_k = 0u;
};

struct LaneLatency {
    LatencyHist wait{};
    LatencyHist exec{};
};

/// UNCHECKED type conversion for raw void* permit_ctx (e.g. untyped ResourceLane callbacks).
/// Caller GUARANTEES that permit_ctx actually points to a live PermitT object.
/// Rejects ONLY nullptr or addresses misaligned for alignof(PermitT).
/// For any non-null, properly aligned address, this function does NOT verify the runtime
/// object type or type_tag and NEVER reads prefix memory before permit_ctx.
template <typename PermitT>
[[nodiscard]] inline PermitT* permit_cast_unchecked(void* permit_ctx) noexcept {
    static_assert(!std::is_void_v<PermitT> && !std::is_reference_v<PermitT> && !std::is_array_v<PermitT>,
                  "permit_cast_unchecked requires a non-void, non-reference, non-array object type");
    if (permit_ctx == nullptr) {
        return nullptr;
    }
    if ((reinterpret_cast<std::uintptr_t>(permit_ctx) % alignof(PermitT)) != 0u) {
        return nullptr;
    }
    return static_cast<PermitT*>(permit_ctx);
}

namespace detail {

template <typename PermitT, typename LeafFn>
struct TypedLeafBridge {
    LeafFn& fn;
};

template <typename PermitT, typename LeafFn>
slc_err_t typed_lane_leaf_trampoline(
    uint32_t permit_id, void* permit_ctx, void* leaf_ctx) noexcept {
    PermitT* const p = permit_cast_unchecked<PermitT>(permit_ctx);
    if (p == nullptr) {
        return SLC_ERR_TYPE_MISMATCH;
    }
    auto* const bridge = static_cast<TypedLeafBridge<PermitT, LeafFn>*>(leaf_ctx);
    if constexpr (is_nothrow_invocable_exact_v<Status, LeafFn&, uint32_t, PermitT&>) {
        return bridge->fn(static_cast<uint32_t&&>(permit_id), *p).raw_code();
    } else {
        return bridge->fn(static_cast<uint32_t&&>(permit_id), *p);
    }
}

template <typename PermitT, auto LeafFn, typename LeafCtx = void>
slc_err_t typed_lane_async_leaf_trampoline(
    uint32_t permit_id, void* permit_ctx, void* leaf_ctx) noexcept {
    PermitT* const p = permit_cast_unchecked<PermitT>(permit_ctx);
    if (p == nullptr) {
        return SLC_ERR_TYPE_MISMATCH;
    }
    using Fn = decltype(LeafFn);
    if constexpr (is_nothrow_typed_leaf_callable_v<Fn, PermitT>) {
        (void)leaf_ctx;
        if constexpr (is_nothrow_invocable_exact_v<Status, Fn&, uint32_t, PermitT&>) {
            return LeafFn(static_cast<uint32_t&&>(permit_id), *p).raw_code();
        } else {
            return LeafFn(static_cast<uint32_t&&>(permit_id), *p);
        }
    } else {
        auto* const typed_ctx = static_cast<LeafCtx*>(leaf_ctx);
        if constexpr (is_nothrow_invocable_exact_v<Status, Fn&, uint32_t, PermitT&, LeafCtx*>) {
            return LeafFn(static_cast<uint32_t&&>(permit_id), *p, static_cast<LeafCtx*>(typed_ctx)).raw_code();
        } else {
            return LeafFn(static_cast<uint32_t&&>(permit_id), *p, static_cast<LeafCtx*>(typed_ctx));
        }
    }
}

} // namespace detail

/**
 * 8-byte trivially copyable non-owning view of slc_lane_t exposing only callback-safe ops
 * (excludes Class A destroy/ownership and Class B run_sync/run_sync_prio; also excludes CompletionQueue wake_fn).
 * Caller MUST ensure the originating ResourceLane outlives all LaneRef views.
 */
class LaneRef {
public:
    using nothrow_leaf_fn_t = slc_err_t (*)(uint32_t permit_id, void* permit_ctx, void* leaf_ctx) noexcept;
    using nothrow_done_fn_t = void (*)(void* user_ctx, slc_err_t op_ec, slc_err_t leaf_rc) noexcept;

    constexpr LaneRef() noexcept = default;
    constexpr LaneRef(std::nullptr_t) noexcept {}

    [[nodiscard]] static constexpr LaneRef from_native(slc_lane_t h) noexcept {
        return LaneRef(h);
    }

    [[nodiscard]] constexpr slc_lane_t native_handle() const noexcept { return handle_; }
    [[nodiscard]] constexpr bool valid() const noexcept { return handle_ != nullptr; }
    [[nodiscard]] constexpr explicit operator bool() const noexcept { return handle_ != nullptr; }

    [[nodiscard]] Expected<LaneRunOutcome, Error> run_async(
        LaneClass cls,
        OpStorage& storage,
        nothrow_leaf_fn_t leaf_fn,
        void* leaf_ctx,
        nothrow_done_fn_t done_cb,
        void* done_ctx = nullptr,
        uint32_t ordinal = 0u,
        GroupRef group = {}) const noexcept {
        return run_async_raw(
            cls,
            storage,
            reinterpret_cast<slc_lane_leaf_fn_t>(leaf_fn),
            leaf_ctx,
            reinterpret_cast<slc_lane_done_fn_t>(done_cb),
            done_ctx,
            ordinal,
            group);
    }

    [[nodiscard]] Expected<LaneRunOutcome, Error> run_async(
        LaneClass cls,
        CheckedOpStorage& storage,
        nothrow_leaf_fn_t leaf_fn,
        void* leaf_ctx,
        nothrow_done_fn_t done_cb,
        void* done_ctx = nullptr,
        uint32_t ordinal = 0u,
        GroupRef group = {}) const noexcept {
        return run_async_raw(
            cls,
            storage,
            reinterpret_cast<slc_lane_leaf_fn_t>(leaf_fn),
            leaf_ctx,
            reinterpret_cast<slc_lane_done_fn_t>(done_cb),
            done_ctx,
            ordinal,
            group);
    }

    /// Raw C callback entry: caller guarantees leaf_fn and done_cb are noexcept.
    [[nodiscard]] Expected<LaneRunOutcome, Error> run_async_raw(
        LaneClass cls,
        OpStorage& storage,
        slc_lane_leaf_fn_t leaf_fn,
        void* leaf_ctx,
        slc_lane_done_fn_t done_cb,
        void* done_ctx = nullptr,
        uint32_t ordinal = 0u,
        GroupRef group = {}) const noexcept {
        slc_err_t leaf_rc = SLC_OK;
        slc_op_t op = nullptr;
        const slc_err_t rc = slc_lane_run_async(
            handle_,
            group.native_handle(),
            ordinal,
            static_cast<slc_lane_class_t>(cls),
            storage.raw(),
            leaf_fn,
            leaf_ctx,
            done_cb,
            done_ctx,
            &leaf_rc,
            &op);
        return finish_run_outcome(rc, leaf_rc, op);
    }

    [[nodiscard]] Expected<LaneRunOutcome, Error> run_async_raw(
        LaneClass cls,
        CheckedOpStorage& storage,
        slc_lane_leaf_fn_t leaf_fn,
        void* leaf_ctx,
        slc_lane_done_fn_t done_cb,
        void* done_ctx = nullptr,
        uint32_t ordinal = 0u,
        GroupRef group = {}) const noexcept {
        storage.debug_arm();
        auto res = run_async_raw(
            cls, storage.storage(), leaf_fn, leaf_ctx, done_cb, done_ctx, ordinal, group);
        if (!res.has_value() || res->is_completed()) {
            storage.debug_disarm();
        }
        return res;
    }

    [[nodiscard]] Expected<LaneRunOutcome, Error> run_async_prio(
        LaneClass cls,
        uint64_t priority_key,
        OpStorage& storage,
        nothrow_leaf_fn_t leaf_fn,
        void* leaf_ctx,
        nothrow_done_fn_t done_cb,
        void* done_ctx = nullptr,
        uint32_t ordinal = 0u,
        GroupRef group = {}) const noexcept {
        return run_async_prio_raw(
            cls,
            priority_key,
            storage,
            reinterpret_cast<slc_lane_leaf_fn_t>(leaf_fn),
            leaf_ctx,
            reinterpret_cast<slc_lane_done_fn_t>(done_cb),
            done_ctx,
            ordinal,
            group);
    }

    [[nodiscard]] Expected<LaneRunOutcome, Error> run_async_prio(
        LaneClass cls,
        uint64_t priority_key,
        CheckedOpStorage& storage,
        nothrow_leaf_fn_t leaf_fn,
        void* leaf_ctx,
        nothrow_done_fn_t done_cb,
        void* done_ctx = nullptr,
        uint32_t ordinal = 0u,
        GroupRef group = {}) const noexcept {
        return run_async_prio_raw(
            cls,
            priority_key,
            storage,
            reinterpret_cast<slc_lane_leaf_fn_t>(leaf_fn),
            leaf_ctx,
            reinterpret_cast<slc_lane_done_fn_t>(done_cb),
            done_ctx,
            ordinal,
            group);
    }

    /// Raw C callback entry: caller guarantees leaf_fn and done_cb are noexcept.
    [[nodiscard]] Expected<LaneRunOutcome, Error> run_async_prio_raw(
        LaneClass cls,
        uint64_t priority_key,
        OpStorage& storage,
        slc_lane_leaf_fn_t leaf_fn,
        void* leaf_ctx,
        slc_lane_done_fn_t done_cb,
        void* done_ctx = nullptr,
        uint32_t ordinal = 0u,
        GroupRef group = {}) const noexcept {
        slc_err_t leaf_rc = SLC_OK;
        slc_op_t op = nullptr;
        const slc_err_t rc = slc_lane_run_async_prio(
            handle_,
            group.native_handle(),
            ordinal,
            static_cast<slc_lane_class_t>(cls),
            priority_key,
            storage.raw(),
            leaf_fn,
            leaf_ctx,
            done_cb,
            done_ctx,
            &leaf_rc,
            &op);
        return finish_run_outcome(rc, leaf_rc, op);
    }

    [[nodiscard]] Expected<LaneRunOutcome, Error> run_async_prio_raw(
        LaneClass cls,
        uint64_t priority_key,
        CheckedOpStorage& storage,
        slc_lane_leaf_fn_t leaf_fn,
        void* leaf_ctx,
        slc_lane_done_fn_t done_cb,
        void* done_ctx = nullptr,
        uint32_t ordinal = 0u,
        GroupRef group = {}) const noexcept {
        storage.debug_arm();
        auto res = run_async_prio_raw(
            cls, priority_key, storage.storage(), leaf_fn, leaf_ctx, done_cb, done_ctx, ordinal, group);
        if (!res.has_value() || res->is_completed()) {
            storage.debug_disarm();
        }
        return res;
    }

    [[nodiscard]] Expected<LaneRunOutcome, Error> run_async_ex(
        LaneClass cls,
        const OpAttrs& attrs,
        OpStorage& storage,
        nothrow_leaf_fn_t leaf_fn,
        void* leaf_ctx = nullptr,
        void* cq_user_ctx = nullptr,
        uint32_t ordinal = 0u,
        GroupRef group = {}) const noexcept {
        return run_async_ex_raw(
            cls,
            attrs,
            storage,
            reinterpret_cast<slc_lane_leaf_fn_t>(leaf_fn),
            leaf_ctx,
            cq_user_ctx,
            ordinal,
            group);
    }

    [[nodiscard]] Expected<LaneRunOutcome, Error> run_async_ex(
        LaneClass cls,
        const OpAttrs& attrs,
        CheckedOpStorage& storage,
        nothrow_leaf_fn_t leaf_fn,
        void* leaf_ctx = nullptr,
        void* cq_user_ctx = nullptr,
        uint32_t ordinal = 0u,
        GroupRef group = {}) const noexcept {
        return run_async_ex_raw(
            cls,
            attrs,
            storage,
            reinterpret_cast<slc_lane_leaf_fn_t>(leaf_fn),
            leaf_ctx,
            cq_user_ctx,
            ordinal,
            group);
    }

    /// Raw C callback entry: caller guarantees leaf_fn is noexcept.
    [[nodiscard]] Expected<LaneRunOutcome, Error> run_async_ex_raw(
        LaneClass cls,
        const OpAttrs& attrs,
        OpStorage& storage,
        slc_lane_leaf_fn_t leaf_fn,
        void* leaf_ctx = nullptr,
        void* cq_user_ctx = nullptr,
        uint32_t ordinal = 0u,
        GroupRef group = {}) const noexcept {
        slc_op_attrs_t raw_attrs{};
        const Status st = attrs.to_raw(raw_attrs);
        if (!st) {
            return st.error();
        }
        slc_err_t leaf_rc = SLC_OK;
        slc_op_t op = nullptr;
        const slc_err_t rc = slc_lane_run_async_ex(
            handle_,
            group.native_handle(),
            ordinal,
            static_cast<slc_lane_class_t>(cls),
            &raw_attrs,
            storage.raw(),
            leaf_fn,
            leaf_ctx,
            nullptr,
            cq_user_ctx,
            &leaf_rc,
            &op);
        return finish_run_outcome(rc, leaf_rc, op);
    }

    [[nodiscard]] Expected<LaneRunOutcome, Error> run_async_ex_raw(
        LaneClass cls,
        const OpAttrs& attrs,
        CheckedOpStorage& storage,
        slc_lane_leaf_fn_t leaf_fn,
        void* leaf_ctx = nullptr,
        void* cq_user_ctx = nullptr,
        uint32_t ordinal = 0u,
        GroupRef group = {}) const noexcept {
        slc_op_attrs_t raw_attrs{};
        const Status st = attrs.to_raw(raw_attrs);
        if (!st) {
            return st.error();
        }
        storage.debug_arm();
        slc_err_t leaf_rc = SLC_OK;
        slc_op_t op = nullptr;
        const slc_err_t rc = slc_lane_run_async_ex(
            handle_,
            group.native_handle(),
            ordinal,
            static_cast<slc_lane_class_t>(cls),
            &raw_attrs,
            storage.raw(),
            leaf_fn,
            leaf_ctx,
            nullptr,
            cq_user_ctx,
            &leaf_rc,
            &op);
        if (rc != SLC_PENDING) {
            storage.debug_disarm();
        }
        return finish_run_outcome(rc, leaf_rc, op);
    }

    [[nodiscard]] Expected<LaneRunOutcome, Error> run_async_ex_cb(
        LaneClass cls,
        const OpAttrs& attrs,
        OpStorage& storage,
        nothrow_leaf_fn_t leaf_fn,
        void* leaf_ctx,
        nothrow_done_fn_t done_cb,
        void* done_ctx = nullptr,
        uint32_t ordinal = 0u,
        GroupRef group = {}) const noexcept {
        return run_async_ex_cb_raw(
            cls,
            attrs,
            storage,
            reinterpret_cast<slc_lane_leaf_fn_t>(leaf_fn),
            leaf_ctx,
            reinterpret_cast<slc_lane_done_fn_t>(done_cb),
            done_ctx,
            ordinal,
            group);
    }

    [[nodiscard]] Expected<LaneRunOutcome, Error> run_async_ex_cb(
        LaneClass cls,
        const OpAttrs& attrs,
        CheckedOpStorage& storage,
        nothrow_leaf_fn_t leaf_fn,
        void* leaf_ctx,
        nothrow_done_fn_t done_cb,
        void* done_ctx = nullptr,
        uint32_t ordinal = 0u,
        GroupRef group = {}) const noexcept {
        return run_async_ex_cb_raw(
            cls,
            attrs,
            storage,
            reinterpret_cast<slc_lane_leaf_fn_t>(leaf_fn),
            leaf_ctx,
            reinterpret_cast<slc_lane_done_fn_t>(done_cb),
            done_ctx,
            ordinal,
            group);
    }

    /// Raw C callback entry: caller guarantees leaf_fn and done_cb are noexcept.
    [[nodiscard]] Expected<LaneRunOutcome, Error> run_async_ex_cb_raw(
        LaneClass cls,
        const OpAttrs& attrs,
        OpStorage& storage,
        slc_lane_leaf_fn_t leaf_fn,
        void* leaf_ctx,
        slc_lane_done_fn_t done_cb,
        void* done_ctx = nullptr,
        uint32_t ordinal = 0u,
        GroupRef group = {}) const noexcept {
        slc_op_attrs_t raw_attrs{};
        const Status st = attrs.to_raw(raw_attrs);
        if (!st) {
            return st.error();
        }
        slc_err_t leaf_rc = SLC_OK;
        slc_op_t op = nullptr;
        const slc_err_t rc = slc_lane_run_async_ex(
            handle_,
            group.native_handle(),
            ordinal,
            static_cast<slc_lane_class_t>(cls),
            &raw_attrs,
            storage.raw(),
            leaf_fn,
            leaf_ctx,
            done_cb,
            done_ctx,
            &leaf_rc,
            &op);
        return finish_run_outcome(rc, leaf_rc, op);
    }

    [[nodiscard]] Expected<LaneRunOutcome, Error> run_async_ex_cb_raw(
        LaneClass cls,
        const OpAttrs& attrs,
        CheckedOpStorage& storage,
        slc_lane_leaf_fn_t leaf_fn,
        void* leaf_ctx,
        slc_lane_done_fn_t done_cb,
        void* done_ctx = nullptr,
        uint32_t ordinal = 0u,
        GroupRef group = {}) const noexcept {
        slc_op_attrs_t raw_attrs{};
        const Status st = attrs.to_raw(raw_attrs);
        if (!st) {
            return st.error();
        }
        storage.debug_arm();
        slc_err_t leaf_rc = SLC_OK;
        slc_op_t op = nullptr;
        const slc_err_t rc = slc_lane_run_async_ex(
            handle_,
            group.native_handle(),
            ordinal,
            static_cast<slc_lane_class_t>(cls),
            &raw_attrs,
            storage.raw(),
            leaf_fn,
            leaf_ctx,
            done_cb,
            done_ctx,
            &leaf_rc,
            &op);
        if (rc != SLC_PENDING) {
            storage.debug_disarm();
        }
        return finish_run_outcome(rc, leaf_rc, op);
    }

    /// @SLUICE_1.5 dynamic soft concurrency limit within fixed capacity_k.
    [[nodiscard]] Status set_limit(
        uint32_t new_active_limit, uint32_t new_fast_reserve_k) const noexcept {
        return status_from_raw(
            slc_lane_set_limit(handle_, new_active_limit, new_fast_reserve_k));
    }

    [[nodiscard]] Expected<LaneStats, Error> stats() const noexcept {
        slc_lane_stats_t raw{};
        raw.struct_size = static_cast<uint32_t>(sizeof(raw));
        raw.abi_version = SLC_LANE_STATS_ABI_VERSION;
        const slc_err_t rc = slc_lane_get_stats(handle_, &raw);
        if (rc != SLC_OK) {
            return from_raw_error(rc);
        }
        LaneStats out{};
        out.abi_version = raw.abi_version;
        out.capacity_k = raw.capacity_k;
        out.fast_reserve_k = raw.fast_reserve_k;
        out.active_permits = raw.active_permits;
        out.queued_fast = raw.queued_fast;
        out.queued_slow = raw.queued_slow;
        out.total_runs = raw.total_runs;
        out.total_cancellations = raw.total_cancellations;
        out.total_overloaded =
            (raw.abi_version >= SLC_ABI_VERSION_1_3) ? raw.total_overloaded : 0u;
        out.total_deadline_expired =
            (raw.abi_version >= SLC_ABI_VERSION_1_3) ? raw.total_deadline_expired : 0u;
        out.active_limit_k =
            (raw.abi_version >= SLC_ABI_VERSION_1_5) ? raw.active_limit_k : raw.capacity_k;
        return out;
    }

    [[nodiscard]] Expected<LaneLatency, Error> latency() const noexcept {
        LaneLatency out{};
        const slc_err_t rc = slc_lane_get_latency(handle_, out.wait.raw(), out.exec.raw());
        if (rc != SLC_OK) {
            return from_raw_error(rc);
        }
        return out;
    }

    [[nodiscard]] Expected<LatencyHist, Error> wait_latency() const noexcept {
        LatencyHist out{};
        const slc_err_t rc = slc_lane_get_latency(handle_, out.raw(), nullptr);
        if (rc != SLC_OK) {
            return from_raw_error(rc);
        }
        return out;
    }

    [[nodiscard]] Expected<LatencyHist, Error> exec_latency() const noexcept {
        LatencyHist out{};
        const slc_err_t rc = slc_lane_get_latency(handle_, nullptr, out.raw());
        if (rc != SLC_OK) {
            return from_raw_error(rc);
        }
        return out;
    }

private:
    constexpr explicit LaneRef(slc_lane_t h) noexcept : handle_(h) {}

    [[nodiscard]] static Expected<LaneRunOutcome, Error> finish_run_outcome(
        slc_err_t rc, slc_err_t leaf_rc, slc_op_t op) noexcept {
        if (rc == SLC_OK) {
            return LaneRunOutcome::make_completed(leaf_rc);
        }
        if (rc == SLC_PENDING) {
            return LaneRunOutcome::make_pending(OpHandle::from_native(op));
        }
        return from_raw_error(rc);
    }

    slc_lane_t handle_ = nullptr;
};

[[nodiscard]] constexpr bool operator==(LaneRef lhs, LaneRef rhs) noexcept {
    return lhs.native_handle() == rhs.native_handle();
}

[[nodiscard]] constexpr bool operator!=(LaneRef lhs, LaneRef rhs) noexcept {
    return !(lhs == rhs);
}

static_assert(sizeof(LaneRef) == sizeof(slc_lane_t), "LaneRef must be pointer-sized");
static_assert(std::is_trivially_copyable_v<LaneRef>, "LaneRef must be trivially copyable");

/**
 * 8-byte trivially copyable typed non-owning view of slc_lane_t (bound to PermitT).
 * Excludes Class A destroy/ownership, Class B run_sync/run_sync_prio, and CompletionQueue wake_fn.
 */
template <typename PermitT>
class TypedLaneRef {
    static_assert(detail::is_valid_typed_object_v<PermitT>,
                  "TypedLaneRef requires an unqualified non-void, non-reference, non-array object type PermitT");

public:
    using nothrow_done_fn_t = LaneRef::nothrow_done_fn_t;

    constexpr TypedLaneRef() noexcept = default;
    constexpr TypedLaneRef(std::nullptr_t) noexcept {}

    [[nodiscard]] static constexpr TypedLaneRef from_native_unchecked(slc_lane_t h) noexcept {
        return TypedLaneRef(LaneRef::from_native(h));
    }

    [[nodiscard]] constexpr LaneRef untyped() const noexcept { return untyped_; }
    [[nodiscard]] constexpr slc_lane_t native_handle() const noexcept { return untyped_.native_handle(); }
    [[nodiscard]] constexpr bool valid() const noexcept { return untyped_.valid(); }
    [[nodiscard]] constexpr explicit operator bool() const noexcept { return untyped_.valid(); }

    /// @SLUICE_1.5 dynamic soft concurrency limit within fixed capacity_k.
    [[nodiscard]] Status set_limit(
        uint32_t new_active_limit, uint32_t new_fast_reserve_k) const noexcept {
        return untyped_.set_limit(new_active_limit, new_fast_reserve_k);
    }

    [[nodiscard]] Expected<LaneStats, Error> stats() const noexcept {
        return untyped_.stats();
    }

    [[nodiscard]] Expected<LaneLatency, Error> latency() const noexcept {
        return untyped_.latency();
    }

    [[nodiscard]] Expected<LatencyHist, Error> wait_latency() const noexcept {
        return untyped_.wait_latency();
    }

    [[nodiscard]] Expected<LatencyHist, Error> exec_latency() const noexcept {
        return untyped_.exec_latency();
    }

    // @SLUICE_1.0: run_async (2-arg LeafFn)
    template <auto LeafFn,
              std::enable_if_t<detail::is_nonnull_fn_nttp_v<LeafFn> &&
                               is_nothrow_typed_leaf_callable_v<decltype(LeafFn), PermitT>,
                               int> = 0>
#if SLUICE_CXX_HAS_CONCEPTS
        requires (detail::is_nonnull_fn_nttp_v<LeafFn> &&
                  NothrowTypedLeafCallable<decltype(LeafFn), PermitT>)
#endif
    [[nodiscard]] Expected<LaneRunOutcome, Error> run_async(
        LaneClass cls,
        OpStorage& storage,
        nothrow_done_fn_t done_cb,
        void* done_ctx = nullptr,
        uint32_t ordinal = 0u,
        GroupRef group = {}) const noexcept {
        return untyped_.run_async_raw(
            cls,
            storage,
            &detail::typed_lane_async_leaf_trampoline<PermitT, LeafFn>,
            nullptr,
            reinterpret_cast<slc_lane_done_fn_t>(done_cb),
            done_ctx,
            ordinal,
            group);
    }

    template <auto LeafFn,
              std::enable_if_t<detail::is_nonnull_fn_nttp_v<LeafFn> &&
                               is_nothrow_typed_leaf_callable_v<decltype(LeafFn), PermitT>,
                               int> = 0>
#if SLUICE_CXX_HAS_CONCEPTS
        requires (detail::is_nonnull_fn_nttp_v<LeafFn> &&
                  NothrowTypedLeafCallable<decltype(LeafFn), PermitT>)
#endif
    [[nodiscard]] Expected<LaneRunOutcome, Error> run_async(
        LaneClass cls,
        CheckedOpStorage& storage,
        nothrow_done_fn_t done_cb,
        void* done_ctx = nullptr,
        uint32_t ordinal = 0u,
        GroupRef group = {}) const noexcept {
        return untyped_.run_async_raw(
            cls,
            storage,
            &detail::typed_lane_async_leaf_trampoline<PermitT, LeafFn>,
            nullptr,
            reinterpret_cast<slc_lane_done_fn_t>(done_cb),
            done_ctx,
            ordinal,
            group);
    }

    // @SLUICE_1.0: run_async (3-arg LeafFn with LeafCtx*)
    template <auto LeafFn,
              typename LeafCtx = void,
              std::enable_if_t<detail::is_nonnull_fn_nttp_v<LeafFn> &&
                               detail::is_nothrow_typed_leaf_ctx_v<decltype(LeafFn), PermitT, LeafCtx>,
                               int> = 0>
#if SLUICE_CXX_HAS_CONCEPTS
        requires (detail::is_nonnull_fn_nttp_v<LeafFn> &&
                  detail::is_nothrow_typed_leaf_ctx_v<decltype(LeafFn), PermitT, LeafCtx>)
#endif
    [[nodiscard]] Expected<LaneRunOutcome, Error> run_async(
        LaneClass cls,
        OpStorage& storage,
        LeafCtx* leaf_ctx,
        nothrow_done_fn_t done_cb,
        void* done_ctx = nullptr,
        uint32_t ordinal = 0u,
        GroupRef group = {}) const noexcept {
        return untyped_.run_async_raw(
            cls,
            storage,
            &detail::typed_lane_async_leaf_trampoline<PermitT, LeafFn, LeafCtx>,
            const_cast<void*>(static_cast<const void*>(leaf_ctx)),
            reinterpret_cast<slc_lane_done_fn_t>(done_cb),
            done_ctx,
            ordinal,
            group);
    }

    template <auto LeafFn,
              typename LeafCtx = void,
              std::enable_if_t<detail::is_nonnull_fn_nttp_v<LeafFn> &&
                               detail::is_nothrow_typed_leaf_ctx_v<decltype(LeafFn), PermitT, LeafCtx>,
                               int> = 0>
#if SLUICE_CXX_HAS_CONCEPTS
        requires (detail::is_nonnull_fn_nttp_v<LeafFn> &&
                  detail::is_nothrow_typed_leaf_ctx_v<decltype(LeafFn), PermitT, LeafCtx>)
#endif
    [[nodiscard]] Expected<LaneRunOutcome, Error> run_async(
        LaneClass cls,
        CheckedOpStorage& storage,
        LeafCtx* leaf_ctx,
        nothrow_done_fn_t done_cb,
        void* done_ctx = nullptr,
        uint32_t ordinal = 0u,
        GroupRef group = {}) const noexcept {
        return untyped_.run_async_raw(
            cls,
            storage,
            &detail::typed_lane_async_leaf_trampoline<PermitT, LeafFn, LeafCtx>,
            const_cast<void*>(static_cast<const void*>(leaf_ctx)),
            reinterpret_cast<slc_lane_done_fn_t>(done_cb),
            done_ctx,
            ordinal,
            group);
    }

    // @SLUICE_1.2: run_async_prio (2-arg LeafFn)
    template <auto LeafFn,
              std::enable_if_t<detail::is_nonnull_fn_nttp_v<LeafFn> &&
                               is_nothrow_typed_leaf_callable_v<decltype(LeafFn), PermitT>,
                               int> = 0>
#if SLUICE_CXX_HAS_CONCEPTS
        requires (detail::is_nonnull_fn_nttp_v<LeafFn> &&
                  NothrowTypedLeafCallable<decltype(LeafFn), PermitT>)
#endif
    [[nodiscard]] Expected<LaneRunOutcome, Error> run_async_prio(
        LaneClass cls,
        uint64_t priority_key,
        OpStorage& storage,
        nothrow_done_fn_t done_cb,
        void* done_ctx = nullptr,
        uint32_t ordinal = 0u,
        GroupRef group = {}) const noexcept {
        return untyped_.run_async_prio_raw(
            cls,
            priority_key,
            storage,
            &detail::typed_lane_async_leaf_trampoline<PermitT, LeafFn>,
            nullptr,
            reinterpret_cast<slc_lane_done_fn_t>(done_cb),
            done_ctx,
            ordinal,
            group);
    }

    template <auto LeafFn,
              std::enable_if_t<detail::is_nonnull_fn_nttp_v<LeafFn> &&
                               is_nothrow_typed_leaf_callable_v<decltype(LeafFn), PermitT>,
                               int> = 0>
#if SLUICE_CXX_HAS_CONCEPTS
        requires (detail::is_nonnull_fn_nttp_v<LeafFn> &&
                  NothrowTypedLeafCallable<decltype(LeafFn), PermitT>)
#endif
    [[nodiscard]] Expected<LaneRunOutcome, Error> run_async_prio(
        LaneClass cls,
        uint64_t priority_key,
        CheckedOpStorage& storage,
        nothrow_done_fn_t done_cb,
        void* done_ctx = nullptr,
        uint32_t ordinal = 0u,
        GroupRef group = {}) const noexcept {
        return untyped_.run_async_prio_raw(
            cls,
            priority_key,
            storage,
            &detail::typed_lane_async_leaf_trampoline<PermitT, LeafFn>,
            nullptr,
            reinterpret_cast<slc_lane_done_fn_t>(done_cb),
            done_ctx,
            ordinal,
            group);
    }

    // @SLUICE_1.2: run_async_prio (3-arg LeafFn with LeafCtx*)
    template <auto LeafFn,
              typename LeafCtx = void,
              std::enable_if_t<detail::is_nonnull_fn_nttp_v<LeafFn> &&
                               detail::is_nothrow_typed_leaf_ctx_v<decltype(LeafFn), PermitT, LeafCtx>,
                               int> = 0>
#if SLUICE_CXX_HAS_CONCEPTS
        requires (detail::is_nonnull_fn_nttp_v<LeafFn> &&
                  detail::is_nothrow_typed_leaf_ctx_v<decltype(LeafFn), PermitT, LeafCtx>)
#endif
    [[nodiscard]] Expected<LaneRunOutcome, Error> run_async_prio(
        LaneClass cls,
        uint64_t priority_key,
        OpStorage& storage,
        LeafCtx* leaf_ctx,
        nothrow_done_fn_t done_cb,
        void* done_ctx = nullptr,
        uint32_t ordinal = 0u,
        GroupRef group = {}) const noexcept {
        return untyped_.run_async_prio_raw(
            cls,
            priority_key,
            storage,
            &detail::typed_lane_async_leaf_trampoline<PermitT, LeafFn, LeafCtx>,
            const_cast<void*>(static_cast<const void*>(leaf_ctx)),
            reinterpret_cast<slc_lane_done_fn_t>(done_cb),
            done_ctx,
            ordinal,
            group);
    }

    template <auto LeafFn,
              typename LeafCtx = void,
              std::enable_if_t<detail::is_nonnull_fn_nttp_v<LeafFn> &&
                               detail::is_nothrow_typed_leaf_ctx_v<decltype(LeafFn), PermitT, LeafCtx>,
                               int> = 0>
#if SLUICE_CXX_HAS_CONCEPTS
        requires (detail::is_nonnull_fn_nttp_v<LeafFn> &&
                  detail::is_nothrow_typed_leaf_ctx_v<decltype(LeafFn), PermitT, LeafCtx>)
#endif
    [[nodiscard]] Expected<LaneRunOutcome, Error> run_async_prio(
        LaneClass cls,
        uint64_t priority_key,
        CheckedOpStorage& storage,
        LeafCtx* leaf_ctx,
        nothrow_done_fn_t done_cb,
        void* done_ctx = nullptr,
        uint32_t ordinal = 0u,
        GroupRef group = {}) const noexcept {
        return untyped_.run_async_prio_raw(
            cls,
            priority_key,
            storage,
            &detail::typed_lane_async_leaf_trampoline<PermitT, LeafFn, LeafCtx>,
            const_cast<void*>(static_cast<const void*>(leaf_ctx)),
            reinterpret_cast<slc_lane_done_fn_t>(done_cb),
            done_ctx,
            ordinal,
            group);
    }

    // @SLUICE_1.3: run_async_ex (2-arg LeafFn)
    template <auto LeafFn,
              std::enable_if_t<detail::is_nonnull_fn_nttp_v<LeafFn> &&
                               is_nothrow_typed_leaf_callable_v<decltype(LeafFn), PermitT>,
                               int> = 0>
#if SLUICE_CXX_HAS_CONCEPTS
        requires (detail::is_nonnull_fn_nttp_v<LeafFn> &&
                  NothrowTypedLeafCallable<decltype(LeafFn), PermitT>)
#endif
    [[nodiscard]] Expected<LaneRunOutcome, Error> run_async_ex(
        LaneClass cls,
        const OpAttrs& attrs,
        OpStorage& storage,
        void* cq_user_ctx = nullptr,
        uint32_t ordinal = 0u,
        GroupRef group = {}) const noexcept {
        return untyped_.run_async_ex_raw(
            cls,
            attrs,
            storage,
            &detail::typed_lane_async_leaf_trampoline<PermitT, LeafFn>,
            nullptr,
            cq_user_ctx,
            ordinal,
            group);
    }

    template <auto LeafFn,
              std::enable_if_t<detail::is_nonnull_fn_nttp_v<LeafFn> &&
                               is_nothrow_typed_leaf_callable_v<decltype(LeafFn), PermitT>,
                               int> = 0>
#if SLUICE_CXX_HAS_CONCEPTS
        requires (detail::is_nonnull_fn_nttp_v<LeafFn> &&
                  NothrowTypedLeafCallable<decltype(LeafFn), PermitT>)
#endif
    [[nodiscard]] Expected<LaneRunOutcome, Error> run_async_ex(
        LaneClass cls,
        const OpAttrs& attrs,
        CheckedOpStorage& storage,
        void* cq_user_ctx = nullptr,
        uint32_t ordinal = 0u,
        GroupRef group = {}) const noexcept {
        return untyped_.run_async_ex_raw(
            cls,
            attrs,
            storage,
            &detail::typed_lane_async_leaf_trampoline<PermitT, LeafFn>,
            nullptr,
            cq_user_ctx,
            ordinal,
            group);
    }

    // @SLUICE_1.3: run_async_ex (3-arg LeafFn with LeafCtx*)
    template <auto LeafFn,
              typename LeafCtx = void,
              std::enable_if_t<detail::is_nonnull_fn_nttp_v<LeafFn> &&
                               detail::is_nothrow_typed_leaf_ctx_v<decltype(LeafFn), PermitT, LeafCtx>,
                               int> = 0>
#if SLUICE_CXX_HAS_CONCEPTS
        requires (detail::is_nonnull_fn_nttp_v<LeafFn> &&
                  detail::is_nothrow_typed_leaf_ctx_v<decltype(LeafFn), PermitT, LeafCtx>)
#endif
    [[nodiscard]] Expected<LaneRunOutcome, Error> run_async_ex(
        LaneClass cls,
        const OpAttrs& attrs,
        OpStorage& storage,
        LeafCtx* leaf_ctx,
        void* cq_user_ctx = nullptr,
        uint32_t ordinal = 0u,
        GroupRef group = {}) const noexcept {
        return untyped_.run_async_ex_raw(
            cls,
            attrs,
            storage,
            &detail::typed_lane_async_leaf_trampoline<PermitT, LeafFn, LeafCtx>,
            const_cast<void*>(static_cast<const void*>(leaf_ctx)),
            cq_user_ctx,
            ordinal,
            group);
    }

    template <auto LeafFn,
              typename LeafCtx = void,
              std::enable_if_t<detail::is_nonnull_fn_nttp_v<LeafFn> &&
                               detail::is_nothrow_typed_leaf_ctx_v<decltype(LeafFn), PermitT, LeafCtx>,
                               int> = 0>
#if SLUICE_CXX_HAS_CONCEPTS
        requires (detail::is_nonnull_fn_nttp_v<LeafFn> &&
                  detail::is_nothrow_typed_leaf_ctx_v<decltype(LeafFn), PermitT, LeafCtx>)
#endif
    [[nodiscard]] Expected<LaneRunOutcome, Error> run_async_ex(
        LaneClass cls,
        const OpAttrs& attrs,
        CheckedOpStorage& storage,
        LeafCtx* leaf_ctx,
        void* cq_user_ctx = nullptr,
        uint32_t ordinal = 0u,
        GroupRef group = {}) const noexcept {
        return untyped_.run_async_ex_raw(
            cls,
            attrs,
            storage,
            &detail::typed_lane_async_leaf_trampoline<PermitT, LeafFn, LeafCtx>,
            const_cast<void*>(static_cast<const void*>(leaf_ctx)),
            cq_user_ctx,
            ordinal,
            group);
    }

    // @SLUICE_1.3: run_async_ex_cb (2-arg LeafFn)
    template <auto LeafFn,
              std::enable_if_t<detail::is_nonnull_fn_nttp_v<LeafFn> &&
                               is_nothrow_typed_leaf_callable_v<decltype(LeafFn), PermitT>,
                               int> = 0>
#if SLUICE_CXX_HAS_CONCEPTS
        requires (detail::is_nonnull_fn_nttp_v<LeafFn> &&
                  NothrowTypedLeafCallable<decltype(LeafFn), PermitT>)
#endif
    [[nodiscard]] Expected<LaneRunOutcome, Error> run_async_ex_cb(
        LaneClass cls,
        const OpAttrs& attrs,
        OpStorage& storage,
        nothrow_done_fn_t done_cb,
        void* done_ctx = nullptr,
        uint32_t ordinal = 0u,
        GroupRef group = {}) const noexcept {
        return untyped_.run_async_ex_cb_raw(
            cls,
            attrs,
            storage,
            &detail::typed_lane_async_leaf_trampoline<PermitT, LeafFn>,
            nullptr,
            reinterpret_cast<slc_lane_done_fn_t>(done_cb),
            done_ctx,
            ordinal,
            group);
    }

    template <auto LeafFn,
              std::enable_if_t<detail::is_nonnull_fn_nttp_v<LeafFn> &&
                               is_nothrow_typed_leaf_callable_v<decltype(LeafFn), PermitT>,
                               int> = 0>
#if SLUICE_CXX_HAS_CONCEPTS
        requires (detail::is_nonnull_fn_nttp_v<LeafFn> &&
                  NothrowTypedLeafCallable<decltype(LeafFn), PermitT>)
#endif
    [[nodiscard]] Expected<LaneRunOutcome, Error> run_async_ex_cb(
        LaneClass cls,
        const OpAttrs& attrs,
        CheckedOpStorage& storage,
        nothrow_done_fn_t done_cb,
        void* done_ctx = nullptr,
        uint32_t ordinal = 0u,
        GroupRef group = {}) const noexcept {
        return untyped_.run_async_ex_cb_raw(
            cls,
            attrs,
            storage,
            &detail::typed_lane_async_leaf_trampoline<PermitT, LeafFn>,
            nullptr,
            reinterpret_cast<slc_lane_done_fn_t>(done_cb),
            done_ctx,
            ordinal,
            group);
    }

    // @SLUICE_1.3: run_async_ex_cb (3-arg LeafFn with LeafCtx*)
    template <auto LeafFn,
              typename LeafCtx = void,
              std::enable_if_t<detail::is_nonnull_fn_nttp_v<LeafFn> &&
                               detail::is_nothrow_typed_leaf_ctx_v<decltype(LeafFn), PermitT, LeafCtx>,
                               int> = 0>
#if SLUICE_CXX_HAS_CONCEPTS
        requires (detail::is_nonnull_fn_nttp_v<LeafFn> &&
                  detail::is_nothrow_typed_leaf_ctx_v<decltype(LeafFn), PermitT, LeafCtx>)
#endif
    [[nodiscard]] Expected<LaneRunOutcome, Error> run_async_ex_cb(
        LaneClass cls,
        const OpAttrs& attrs,
        OpStorage& storage,
        LeafCtx* leaf_ctx,
        nothrow_done_fn_t done_cb,
        void* done_ctx = nullptr,
        uint32_t ordinal = 0u,
        GroupRef group = {}) const noexcept {
        return untyped_.run_async_ex_cb_raw(
            cls,
            attrs,
            storage,
            &detail::typed_lane_async_leaf_trampoline<PermitT, LeafFn, LeafCtx>,
            const_cast<void*>(static_cast<const void*>(leaf_ctx)),
            reinterpret_cast<slc_lane_done_fn_t>(done_cb),
            done_ctx,
            ordinal,
            group);
    }

    template <auto LeafFn,
              typename LeafCtx = void,
              std::enable_if_t<detail::is_nonnull_fn_nttp_v<LeafFn> &&
                               detail::is_nothrow_typed_leaf_ctx_v<decltype(LeafFn), PermitT, LeafCtx>,
                               int> = 0>
#if SLUICE_CXX_HAS_CONCEPTS
        requires (detail::is_nonnull_fn_nttp_v<LeafFn> &&
                  detail::is_nothrow_typed_leaf_ctx_v<decltype(LeafFn), PermitT, LeafCtx>)
#endif
    [[nodiscard]] Expected<LaneRunOutcome, Error> run_async_ex_cb(
        LaneClass cls,
        const OpAttrs& attrs,
        CheckedOpStorage& storage,
        LeafCtx* leaf_ctx,
        nothrow_done_fn_t done_cb,
        void* done_ctx = nullptr,
        uint32_t ordinal = 0u,
        GroupRef group = {}) const noexcept {
        return untyped_.run_async_ex_cb_raw(
            cls,
            attrs,
            storage,
            &detail::typed_lane_async_leaf_trampoline<PermitT, LeafFn, LeafCtx>,
            const_cast<void*>(static_cast<const void*>(leaf_ctx)),
            reinterpret_cast<slc_lane_done_fn_t>(done_cb),
            done_ctx,
            ordinal,
            group);
    }

private:
    constexpr explicit TypedLaneRef(LaneRef r) noexcept : untyped_(r) {}

    LaneRef untyped_{};
};

template <typename PermitT>
[[nodiscard]] constexpr bool operator==(TypedLaneRef<PermitT> lhs, TypedLaneRef<PermitT> rhs) noexcept {
    return lhs.native_handle() == rhs.native_handle();
}

template <typename PermitT>
[[nodiscard]] constexpr bool operator!=(TypedLaneRef<PermitT> lhs, TypedLaneRef<PermitT> rhs) noexcept {
    return !(lhs == rhs);
}

static_assert(sizeof(TypedLaneRef<int>) == sizeof(slc_lane_t),
              "TypedLaneRef must be pointer-sized");
static_assert(std::is_trivially_copyable_v<TypedLaneRef<int>>,
              "TypedLaneRef must be trivially copyable");

/**
 * RAII owner for slc_lane_t (requires C exclusive-ownership and non-callback thread on destroy).
 */
class ResourceLane {
public:
    using nothrow_leaf_fn_t = slc_err_t (*)(uint32_t permit_id, void* permit_ctx, void* leaf_ctx) noexcept;
    using nothrow_done_fn_t = void (*)(void* user_ctx, slc_err_t op_ec, slc_err_t leaf_rc) noexcept;

    ResourceLane() noexcept = default;
    ResourceLane(const ResourceLane&) = delete;
    ResourceLane& operator=(const ResourceLane&) = delete;

    ResourceLane(ResourceLane&& other) noexcept : handle_(other.handle_) {
        other.handle_ = nullptr;
    }

    ResourceLane& operator=(ResourceLane&& other) noexcept {
        if (this != &other) {
            if (handle_ != nullptr) {
                const slc_err_t rc = slc_lane_destroy(handle_);
                if (rc != SLC_OK && rc != SLC_ERR_FORK_POISONED) {
                    detail::fatal_dtor_error("ResourceLane::operator=", from_raw_error(rc));
                }
                handle_ = nullptr;
            }
            handle_ = other.handle_;
            other.handle_ = nullptr;
        }
        return *this;
    }

    ~ResourceLane() noexcept {
        if (handle_ != nullptr) {
            const slc_err_t rc = slc_lane_destroy(handle_);
            if (rc != SLC_OK && rc != SLC_ERR_FORK_POISONED) {
                detail::fatal_dtor_error("ResourceLane", from_raw_error(rc));
            }
            handle_ = nullptr;
        }
    }

    [[nodiscard]] static Expected<ResourceLane, Error> create(
        Engine& eng,
        uint32_t capacity_k,
        uint32_t fast_reserve_k,
        const slc_lane_ops_t* ops = nullptr) noexcept {
        slc_lane_t h = nullptr;
        const slc_err_t rc = slc_lane_create(
            eng.native_handle(), capacity_k, fast_reserve_k, ops, &h);
        if (rc != SLC_OK) {
            return from_raw_error(rc);
        }
        return ResourceLane(h);
    }

    [[nodiscard]] static Expected<ResourceLane, Error> create(
        Engine& eng,
        uint32_t capacity_k,
        uint32_t fast_reserve_k,
        const LaneOps& ops) noexcept {
        return create(eng, capacity_k, fast_reserve_k, ops.raw());
    }

    [[nodiscard]] static Expected<ResourceLane, Error> create_ex(
        Engine& eng, const LaneConfig& cfg) noexcept {
        slc_lane_options_t raw_opts{};
        const Status st = cfg.to_raw(raw_opts);
        if (!st) {
            return st.error();
        }
        slc_lane_t h = nullptr;
        const slc_err_t rc = slc_lane_create_ex(eng.native_handle(), &raw_opts, &h);
        if (rc != SLC_OK) {
            return from_raw_error(rc);
        }
        return ResourceLane(h);
    }

    [[nodiscard]] static Expected<ResourceLane, Error> create_ex(
        Engine& eng, const LaneConfig& cfg, const LaneOps& ops) noexcept {
        if (cfg.ops != nullptr) {
            return Error::invalid_arg;
        }
        LaneConfig copy = cfg;
        copy.ops = ops.raw();
        return create_ex(eng, copy);
    }

    [[nodiscard]] static ResourceLane from_native(slc_lane_t h) noexcept {
        return ResourceLane(h);
    }

    [[nodiscard]] Expected<LaneSyncResult, Error> run_sync_raw(
        LaneClass cls,
        slc_lane_leaf_fn_t leaf_fn,
        void* leaf_ctx = nullptr,
        uint32_t ordinal = 0u,
        GroupRef group = {}) noexcept {
        slc_err_t leaf_rc = SLC_OK;
        const slc_err_t op_ec = slc_lane_run_sync(
            handle_,
            group.native_handle(),
            ordinal,
            static_cast<slc_lane_class_t>(cls),
            leaf_fn,
            leaf_ctx,
            &leaf_rc);
        if (op_ec != SLC_OK) {
            return from_raw_error(op_ec);
        }
        return LaneSyncResult{leaf_rc};
    }

    template <typename LeafFn>
#if SLUICE_CXX_HAS_CONCEPTS
        requires NothrowLeafCallable<LeafFn>
#endif
    [[nodiscard]] Expected<LaneSyncResult, Error> run_sync(
        LaneClass cls,
        LeafFn&& leaf_fn,
        uint32_t ordinal = 0u,
        GroupRef group = {}) noexcept {
        static_assert(is_nothrow_leaf_callable_v<LeafFn>,
                      "ResourceLane::run_sync leaf callable must be noexcept and return Status or slc_err_t");
        struct LeafBridge {
            LeafFn& fn;
        } bridge{leaf_fn};
        return run_sync_raw(
            cls,
            &ResourceLane::leaf_trampoline<LeafBridge, LeafFn>,
            &bridge,
            ordinal,
            group);
    }

    [[nodiscard]] Expected<LaneSyncResult, Error> run_sync_prio_raw(
        LaneClass cls,
        uint64_t priority_key,
        slc_lane_leaf_fn_t leaf_fn,
        void* leaf_ctx = nullptr,
        uint32_t ordinal = 0u,
        GroupRef group = {}) noexcept {
        slc_err_t leaf_rc = SLC_OK;
        const slc_err_t op_ec = slc_lane_run_sync_prio(
            handle_,
            group.native_handle(),
            ordinal,
            static_cast<slc_lane_class_t>(cls),
            priority_key,
            leaf_fn,
            leaf_ctx,
            &leaf_rc);
        if (op_ec != SLC_OK) {
            return from_raw_error(op_ec);
        }
        return LaneSyncResult{leaf_rc};
    }

    template <typename LeafFn>
#if SLUICE_CXX_HAS_CONCEPTS
        requires NothrowLeafCallable<LeafFn>
#endif
    [[nodiscard]] Expected<LaneSyncResult, Error> run_sync_prio(
        LaneClass cls,
        uint64_t priority_key,
        LeafFn&& leaf_fn,
        uint32_t ordinal = 0u,
        GroupRef group = {}) noexcept {
        static_assert(is_nothrow_leaf_callable_v<LeafFn>,
                      "ResourceLane::run_sync_prio leaf callable must be noexcept and return Status or slc_err_t");
        struct LeafBridge {
            LeafFn& fn;
        } bridge{leaf_fn};
        return run_sync_prio_raw(
            cls,
            priority_key,
            &ResourceLane::leaf_trampoline<LeafBridge, LeafFn>,
            &bridge,
            ordinal,
            group);
    }

    [[nodiscard]] Expected<LaneRunOutcome, Error> run_async(
        LaneClass cls,
        OpStorage& storage,
        nothrow_leaf_fn_t leaf_fn,
        void* leaf_ctx,
        nothrow_done_fn_t done_cb,
        void* done_ctx = nullptr,
        uint32_t ordinal = 0u,
        GroupRef group = {}) noexcept {
        return ref().run_async(cls, storage, leaf_fn, leaf_ctx, done_cb, done_ctx, ordinal, group);
    }

    [[nodiscard]] Expected<LaneRunOutcome, Error> run_async(
        LaneClass cls,
        CheckedOpStorage& storage,
        nothrow_leaf_fn_t leaf_fn,
        void* leaf_ctx,
        nothrow_done_fn_t done_cb,
        void* done_ctx = nullptr,
        uint32_t ordinal = 0u,
        GroupRef group = {}) noexcept {
        return ref().run_async(cls, storage, leaf_fn, leaf_ctx, done_cb, done_ctx, ordinal, group);
    }

    /// Raw C callback entry: caller guarantees leaf_fn and done_cb are noexcept.
    [[nodiscard]] Expected<LaneRunOutcome, Error> run_async_raw(
        LaneClass cls,
        OpStorage& storage,
        slc_lane_leaf_fn_t leaf_fn,
        void* leaf_ctx,
        slc_lane_done_fn_t done_cb,
        void* done_ctx = nullptr,
        uint32_t ordinal = 0u,
        GroupRef group = {}) noexcept {
        return ref().run_async_raw(cls, storage, leaf_fn, leaf_ctx, done_cb, done_ctx, ordinal, group);
    }

    [[nodiscard]] Expected<LaneRunOutcome, Error> run_async_raw(
        LaneClass cls,
        CheckedOpStorage& storage,
        slc_lane_leaf_fn_t leaf_fn,
        void* leaf_ctx,
        slc_lane_done_fn_t done_cb,
        void* done_ctx = nullptr,
        uint32_t ordinal = 0u,
        GroupRef group = {}) noexcept {
        return ref().run_async_raw(cls, storage, leaf_fn, leaf_ctx, done_cb, done_ctx, ordinal, group);
    }

    [[nodiscard]] Expected<LaneRunOutcome, Error> run_async_prio(
        LaneClass cls,
        uint64_t priority_key,
        OpStorage& storage,
        nothrow_leaf_fn_t leaf_fn,
        void* leaf_ctx,
        nothrow_done_fn_t done_cb,
        void* done_ctx = nullptr,
        uint32_t ordinal = 0u,
        GroupRef group = {}) noexcept {
        return ref().run_async_prio(
            cls, priority_key, storage, leaf_fn, leaf_ctx, done_cb, done_ctx, ordinal, group);
    }

    [[nodiscard]] Expected<LaneRunOutcome, Error> run_async_prio(
        LaneClass cls,
        uint64_t priority_key,
        CheckedOpStorage& storage,
        nothrow_leaf_fn_t leaf_fn,
        void* leaf_ctx,
        nothrow_done_fn_t done_cb,
        void* done_ctx = nullptr,
        uint32_t ordinal = 0u,
        GroupRef group = {}) noexcept {
        return ref().run_async_prio(
            cls, priority_key, storage, leaf_fn, leaf_ctx, done_cb, done_ctx, ordinal, group);
    }

    /// Raw C callback entry: caller guarantees leaf_fn and done_cb are noexcept.
    [[nodiscard]] Expected<LaneRunOutcome, Error> run_async_prio_raw(
        LaneClass cls,
        uint64_t priority_key,
        OpStorage& storage,
        slc_lane_leaf_fn_t leaf_fn,
        void* leaf_ctx,
        slc_lane_done_fn_t done_cb,
        void* done_ctx = nullptr,
        uint32_t ordinal = 0u,
        GroupRef group = {}) noexcept {
        return ref().run_async_prio_raw(
            cls, priority_key, storage, leaf_fn, leaf_ctx, done_cb, done_ctx, ordinal, group);
    }

    [[nodiscard]] Expected<LaneRunOutcome, Error> run_async_prio_raw(
        LaneClass cls,
        uint64_t priority_key,
        CheckedOpStorage& storage,
        slc_lane_leaf_fn_t leaf_fn,
        void* leaf_ctx,
        slc_lane_done_fn_t done_cb,
        void* done_ctx = nullptr,
        uint32_t ordinal = 0u,
        GroupRef group = {}) noexcept {
        return ref().run_async_prio_raw(
            cls, priority_key, storage, leaf_fn, leaf_ctx, done_cb, done_ctx, ordinal, group);
    }

    [[nodiscard]] Expected<LaneRunOutcome, Error> run_async_ex(
        LaneClass cls,
        const OpAttrs& attrs,
        OpStorage& storage,
        nothrow_leaf_fn_t leaf_fn,
        void* leaf_ctx = nullptr,
        void* cq_user_ctx = nullptr,
        uint32_t ordinal = 0u,
        GroupRef group = {}) noexcept {
        return ref().run_async_ex(cls, attrs, storage, leaf_fn, leaf_ctx, cq_user_ctx, ordinal, group);
    }

    [[nodiscard]] Expected<LaneRunOutcome, Error> run_async_ex(
        LaneClass cls,
        const OpAttrs& attrs,
        CheckedOpStorage& storage,
        nothrow_leaf_fn_t leaf_fn,
        void* leaf_ctx = nullptr,
        void* cq_user_ctx = nullptr,
        uint32_t ordinal = 0u,
        GroupRef group = {}) noexcept {
        return ref().run_async_ex(cls, attrs, storage, leaf_fn, leaf_ctx, cq_user_ctx, ordinal, group);
    }

    /// Raw C callback entry: caller guarantees leaf_fn is noexcept.
    [[nodiscard]] Expected<LaneRunOutcome, Error> run_async_ex_raw(
        LaneClass cls,
        const OpAttrs& attrs,
        OpStorage& storage,
        slc_lane_leaf_fn_t leaf_fn,
        void* leaf_ctx = nullptr,
        void* cq_user_ctx = nullptr,
        uint32_t ordinal = 0u,
        GroupRef group = {}) noexcept {
        return ref().run_async_ex_raw(
            cls, attrs, storage, leaf_fn, leaf_ctx, cq_user_ctx, ordinal, group);
    }

    [[nodiscard]] Expected<LaneRunOutcome, Error> run_async_ex_raw(
        LaneClass cls,
        const OpAttrs& attrs,
        CheckedOpStorage& storage,
        slc_lane_leaf_fn_t leaf_fn,
        void* leaf_ctx = nullptr,
        void* cq_user_ctx = nullptr,
        uint32_t ordinal = 0u,
        GroupRef group = {}) noexcept {
        return ref().run_async_ex_raw(
            cls, attrs, storage, leaf_fn, leaf_ctx, cq_user_ctx, ordinal, group);
    }

    [[nodiscard]] Expected<LaneRunOutcome, Error> run_async_ex_cb(
        LaneClass cls,
        const OpAttrs& attrs,
        OpStorage& storage,
        nothrow_leaf_fn_t leaf_fn,
        void* leaf_ctx,
        nothrow_done_fn_t done_cb,
        void* done_ctx = nullptr,
        uint32_t ordinal = 0u,
        GroupRef group = {}) noexcept {
        return ref().run_async_ex_cb(
            cls, attrs, storage, leaf_fn, leaf_ctx, done_cb, done_ctx, ordinal, group);
    }

    [[nodiscard]] Expected<LaneRunOutcome, Error> run_async_ex_cb(
        LaneClass cls,
        const OpAttrs& attrs,
        CheckedOpStorage& storage,
        nothrow_leaf_fn_t leaf_fn,
        void* leaf_ctx,
        nothrow_done_fn_t done_cb,
        void* done_ctx = nullptr,
        uint32_t ordinal = 0u,
        GroupRef group = {}) noexcept {
        return ref().run_async_ex_cb(
            cls, attrs, storage, leaf_fn, leaf_ctx, done_cb, done_ctx, ordinal, group);
    }

    /// Raw C callback entry: caller guarantees leaf_fn and done_cb are noexcept.
    [[nodiscard]] Expected<LaneRunOutcome, Error> run_async_ex_cb_raw(
        LaneClass cls,
        const OpAttrs& attrs,
        OpStorage& storage,
        slc_lane_leaf_fn_t leaf_fn,
        void* leaf_ctx,
        slc_lane_done_fn_t done_cb,
        void* done_ctx = nullptr,
        uint32_t ordinal = 0u,
        GroupRef group = {}) noexcept {
        return ref().run_async_ex_cb_raw(
            cls, attrs, storage, leaf_fn, leaf_ctx, done_cb, done_ctx, ordinal, group);
    }

    [[nodiscard]] Expected<LaneRunOutcome, Error> run_async_ex_cb_raw(
        LaneClass cls,
        const OpAttrs& attrs,
        CheckedOpStorage& storage,
        slc_lane_leaf_fn_t leaf_fn,
        void* leaf_ctx,
        slc_lane_done_fn_t done_cb,
        void* done_ctx = nullptr,
        uint32_t ordinal = 0u,
        GroupRef group = {}) noexcept {
        return ref().run_async_ex_cb_raw(
            cls, attrs, storage, leaf_fn, leaf_ctx, done_cb, done_ctx, ordinal, group);
    }

    /// @SLUICE_1.5 dynamic soft concurrency limit within fixed capacity_k.
    [[nodiscard]] Status set_limit(
        uint32_t new_active_limit, uint32_t new_fast_reserve_k) noexcept {
        return ref().set_limit(new_active_limit, new_fast_reserve_k);
    }

    [[nodiscard]] Expected<LaneStats, Error> stats() const noexcept {
        return ref().stats();
    }

    [[nodiscard]] Expected<LaneLatency, Error> latency() const noexcept {
        return ref().latency();
    }

    [[nodiscard]] Expected<LatencyHist, Error> wait_latency() const noexcept {
        return ref().wait_latency();
    }

    [[nodiscard]] Expected<LatencyHist, Error> exec_latency() const noexcept {
        return ref().exec_latency();
    }

    [[nodiscard]] Status close() noexcept {
        if (handle_ == nullptr) {
            return Status::ok();
        }
        const slc_err_t rc = slc_lane_destroy(handle_);
        if (rc == SLC_OK) {
            handle_ = nullptr;
        }
        return status_from_raw(rc);
    }

    /// Replaces the owned handle; on failure, preserves ownership of both handles.
    [[nodiscard]] Status replace(ResourceLane&& other) noexcept {
        if (this == &other) {
            return Status::ok();
        }
        if (handle_ != nullptr) {
            const Status st = close();
            if (!st) {
                return st;
            }
        }
        handle_ = other.handle_;
        other.handle_ = nullptr;
        return Status::ok();
    }

    /// Returns a non-owning callback-safe LaneRef.
    /// Caller MUST first bind and retain the factory Expected<ResourceLane, Error> or moved-out
    /// ResourceLane owner in a named variable before calling ref(), and keep the owner alive
    /// across all derived LaneRef lifetimes (e.g. `ResourceLane::create(...)->ref()` is a
    /// temporary dangling anti-pattern: Expected::operator-> yields an lvalue whose temporary
    /// owner is destroyed at the semicolon).
    [[nodiscard]] LaneRef ref() const & noexcept { return LaneRef::from_native(handle_); }
    LaneRef ref() const && = delete;

    [[nodiscard]] operator LaneRef() const & noexcept { return ref(); }
    operator LaneRef() const && = delete;

    [[nodiscard]] bool valid() const noexcept { return handle_ != nullptr; }
    [[nodiscard]] explicit operator bool() const noexcept { return handle_ != nullptr; }
    [[nodiscard]] slc_lane_t native_handle() const noexcept { return handle_; }

    slc_lane_t release() noexcept {
        const slc_lane_t tmp = handle_;
        handle_ = nullptr;
        return tmp;
    }

private:
    explicit ResourceLane(slc_lane_t h) noexcept : handle_(h) {}

    template <typename Bridge, typename LeafFn>
    static slc_err_t leaf_trampoline(
        uint32_t permit_id, void* permit_ctx, void* leaf_ctx) noexcept {
        auto* bridge = static_cast<Bridge*>(leaf_ctx);
        if constexpr (detail::is_nothrow_invocable_exact_v<Status, LeafFn&, uint32_t, void*>) {
            return bridge->fn(static_cast<uint32_t&&>(permit_id), static_cast<void*>(permit_ctx)).raw_code();
        } else {
            return bridge->fn(static_cast<uint32_t&&>(permit_id), static_cast<void*>(permit_ctx));
        }
    }

    slc_lane_t handle_ = nullptr;
};

static_assert(sizeof(ResourceLane) == sizeof(slc_lane_t), "ResourceLane must be pointer-sized");

/**
 * Type-safe RAII owner for slc_lane_t bound to PermitT via TypedLaneOps<PermitT>.
 * Fixed 8B layout; adopts only handles created by a matching TypedLaneOps<PermitT> factory.
 */
template <typename PermitT>
class TypedResourceLane {
    static_assert(detail::is_valid_typed_object_v<PermitT>,
                  "TypedResourceLane requires an unqualified non-void, non-reference, non-array object type PermitT");

public:
    using nothrow_done_fn_t = LaneRef::nothrow_done_fn_t;

    TypedResourceLane() noexcept = default;
    TypedResourceLane(const TypedResourceLane&) = delete;
    TypedResourceLane& operator=(const TypedResourceLane&) = delete;
    TypedResourceLane(TypedResourceLane&&) noexcept = default;
    TypedResourceLane& operator=(TypedResourceLane&&) noexcept = default;
    ~TypedResourceLane() noexcept = default;

    [[nodiscard]] static Expected<TypedResourceLane, Error> create(
        Engine& eng,
        uint32_t capacity_k,
        uint32_t fast_reserve_k,
        const TypedLaneOps<PermitT>& ops) noexcept {
        auto r = ResourceLane::create(eng, capacity_k, fast_reserve_k, ops.ops());
        if (!r) {
            return r.error();
        }
        return TypedResourceLane(std::move(*r));
    }

    [[nodiscard]] static Expected<TypedResourceLane, Error> create_ex(
        Engine& eng, const LaneConfig& cfg, const TypedLaneOps<PermitT>& ops) noexcept {
        auto r = ResourceLane::create_ex(eng, cfg, ops.ops());
        if (!r) {
            return r.error();
        }
        return TypedResourceLane(std::move(*r));
    }

    /// Adopts an existing native handle ONLY if created by a matching TypedLaneOps<PermitT> factory.
    [[nodiscard]] static TypedResourceLane adopt_native_unchecked(slc_lane_t h) noexcept {
        return TypedResourceLane(ResourceLane::from_native(h));
    }

    template <typename LeafFn,
              std::enable_if_t<is_nothrow_typed_leaf_callable_v<LeafFn, PermitT>, int> = 0>
#if SLUICE_CXX_HAS_CONCEPTS
        requires NothrowTypedLeafCallable<LeafFn, PermitT>
#endif
    [[nodiscard]] Expected<LaneSyncResult, Error> run_sync(
        LaneClass cls,
        LeafFn&& leaf_fn,
        uint32_t ordinal = 0u,
        GroupRef group = {}) noexcept {
        detail::TypedLeafBridge<PermitT, LeafFn> bridge{leaf_fn};
        return lane_.run_sync_raw(
            cls,
            &detail::typed_lane_leaf_trampoline<PermitT, LeafFn>,
            &bridge,
            ordinal,
            group);
    }

    template <typename LeafFn,
              std::enable_if_t<is_nothrow_typed_leaf_callable_v<LeafFn, PermitT>, int> = 0>
#if SLUICE_CXX_HAS_CONCEPTS
        requires NothrowTypedLeafCallable<LeafFn, PermitT>
#endif
    [[nodiscard]] Expected<LaneSyncResult, Error> run_sync_prio(
        LaneClass cls,
        uint64_t priority_key,
        LeafFn&& leaf_fn,
        uint32_t ordinal = 0u,
        GroupRef group = {}) noexcept {
        detail::TypedLeafBridge<PermitT, LeafFn> bridge{leaf_fn};
        return lane_.run_sync_prio_raw(
            cls,
            priority_key,
            &detail::typed_lane_leaf_trampoline<PermitT, LeafFn>,
            &bridge,
            ordinal,
            group);
    }

    // Async delegation to TypedLaneRef<PermitT>
    template <auto LeafFn,
              std::enable_if_t<detail::is_nonnull_fn_nttp_v<LeafFn> &&
                               is_nothrow_typed_leaf_callable_v<decltype(LeafFn), PermitT>,
                               int> = 0>
#if SLUICE_CXX_HAS_CONCEPTS
        requires (detail::is_nonnull_fn_nttp_v<LeafFn> &&
                  NothrowTypedLeafCallable<decltype(LeafFn), PermitT>)
#endif
    [[nodiscard]] Expected<LaneRunOutcome, Error> run_async(
        LaneClass cls,
        OpStorage& storage,
        nothrow_done_fn_t done_cb,
        void* done_ctx = nullptr,
        uint32_t ordinal = 0u,
        GroupRef group = {}) noexcept {
        return ref().template run_async<LeafFn>(cls, storage, done_cb, done_ctx, ordinal, group);
    }

    template <auto LeafFn,
              std::enable_if_t<detail::is_nonnull_fn_nttp_v<LeafFn> &&
                               is_nothrow_typed_leaf_callable_v<decltype(LeafFn), PermitT>,
                               int> = 0>
#if SLUICE_CXX_HAS_CONCEPTS
        requires (detail::is_nonnull_fn_nttp_v<LeafFn> &&
                  NothrowTypedLeafCallable<decltype(LeafFn), PermitT>)
#endif
    [[nodiscard]] Expected<LaneRunOutcome, Error> run_async(
        LaneClass cls,
        CheckedOpStorage& storage,
        nothrow_done_fn_t done_cb,
        void* done_ctx = nullptr,
        uint32_t ordinal = 0u,
        GroupRef group = {}) noexcept {
        return ref().template run_async<LeafFn>(cls, storage, done_cb, done_ctx, ordinal, group);
    }

    template <auto LeafFn,
              typename LeafCtx = void,
              std::enable_if_t<detail::is_nonnull_fn_nttp_v<LeafFn> &&
                               detail::is_nothrow_typed_leaf_ctx_v<decltype(LeafFn), PermitT, LeafCtx>,
                               int> = 0>
#if SLUICE_CXX_HAS_CONCEPTS
        requires (detail::is_nonnull_fn_nttp_v<LeafFn> &&
                  detail::is_nothrow_typed_leaf_ctx_v<decltype(LeafFn), PermitT, LeafCtx>)
#endif
    [[nodiscard]] Expected<LaneRunOutcome, Error> run_async(
        LaneClass cls,
        OpStorage& storage,
        LeafCtx* leaf_ctx,
        nothrow_done_fn_t done_cb,
        void* done_ctx = nullptr,
        uint32_t ordinal = 0u,
        GroupRef group = {}) noexcept {
        return ref().template run_async<LeafFn, LeafCtx>(
            cls, storage, leaf_ctx, done_cb, done_ctx, ordinal, group);
    }

    template <auto LeafFn,
              typename LeafCtx = void,
              std::enable_if_t<detail::is_nonnull_fn_nttp_v<LeafFn> &&
                               detail::is_nothrow_typed_leaf_ctx_v<decltype(LeafFn), PermitT, LeafCtx>,
                               int> = 0>
#if SLUICE_CXX_HAS_CONCEPTS
        requires (detail::is_nonnull_fn_nttp_v<LeafFn> &&
                  detail::is_nothrow_typed_leaf_ctx_v<decltype(LeafFn), PermitT, LeafCtx>)
#endif
    [[nodiscard]] Expected<LaneRunOutcome, Error> run_async(
        LaneClass cls,
        CheckedOpStorage& storage,
        LeafCtx* leaf_ctx,
        nothrow_done_fn_t done_cb,
        void* done_ctx = nullptr,
        uint32_t ordinal = 0u,
        GroupRef group = {}) noexcept {
        return ref().template run_async<LeafFn, LeafCtx>(
            cls, storage, leaf_ctx, done_cb, done_ctx, ordinal, group);
    }

    template <auto LeafFn,
              std::enable_if_t<detail::is_nonnull_fn_nttp_v<LeafFn> &&
                               is_nothrow_typed_leaf_callable_v<decltype(LeafFn), PermitT>,
                               int> = 0>
#if SLUICE_CXX_HAS_CONCEPTS
        requires (detail::is_nonnull_fn_nttp_v<LeafFn> &&
                  NothrowTypedLeafCallable<decltype(LeafFn), PermitT>)
#endif
    [[nodiscard]] Expected<LaneRunOutcome, Error> run_async_prio(
        LaneClass cls,
        uint64_t priority_key,
        OpStorage& storage,
        nothrow_done_fn_t done_cb,
        void* done_ctx = nullptr,
        uint32_t ordinal = 0u,
        GroupRef group = {}) noexcept {
        return ref().template run_async_prio<LeafFn>(
            cls, priority_key, storage, done_cb, done_ctx, ordinal, group);
    }

    template <auto LeafFn,
              std::enable_if_t<detail::is_nonnull_fn_nttp_v<LeafFn> &&
                               is_nothrow_typed_leaf_callable_v<decltype(LeafFn), PermitT>,
                               int> = 0>
#if SLUICE_CXX_HAS_CONCEPTS
        requires (detail::is_nonnull_fn_nttp_v<LeafFn> &&
                  NothrowTypedLeafCallable<decltype(LeafFn), PermitT>)
#endif
    [[nodiscard]] Expected<LaneRunOutcome, Error> run_async_prio(
        LaneClass cls,
        uint64_t priority_key,
        CheckedOpStorage& storage,
        nothrow_done_fn_t done_cb,
        void* done_ctx = nullptr,
        uint32_t ordinal = 0u,
        GroupRef group = {}) noexcept {
        return ref().template run_async_prio<LeafFn>(
            cls, priority_key, storage, done_cb, done_ctx, ordinal, group);
    }

    template <auto LeafFn,
              typename LeafCtx = void,
              std::enable_if_t<detail::is_nonnull_fn_nttp_v<LeafFn> &&
                               detail::is_nothrow_typed_leaf_ctx_v<decltype(LeafFn), PermitT, LeafCtx>,
                               int> = 0>
#if SLUICE_CXX_HAS_CONCEPTS
        requires (detail::is_nonnull_fn_nttp_v<LeafFn> &&
                  detail::is_nothrow_typed_leaf_ctx_v<decltype(LeafFn), PermitT, LeafCtx>)
#endif
    [[nodiscard]] Expected<LaneRunOutcome, Error> run_async_prio(
        LaneClass cls,
        uint64_t priority_key,
        OpStorage& storage,
        LeafCtx* leaf_ctx,
        nothrow_done_fn_t done_cb,
        void* done_ctx = nullptr,
        uint32_t ordinal = 0u,
        GroupRef group = {}) noexcept {
        return ref().template run_async_prio<LeafFn, LeafCtx>(
            cls, priority_key, storage, leaf_ctx, done_cb, done_ctx, ordinal, group);
    }

    template <auto LeafFn,
              typename LeafCtx = void,
              std::enable_if_t<detail::is_nonnull_fn_nttp_v<LeafFn> &&
                               detail::is_nothrow_typed_leaf_ctx_v<decltype(LeafFn), PermitT, LeafCtx>,
                               int> = 0>
#if SLUICE_CXX_HAS_CONCEPTS
        requires (detail::is_nonnull_fn_nttp_v<LeafFn> &&
                  detail::is_nothrow_typed_leaf_ctx_v<decltype(LeafFn), PermitT, LeafCtx>)
#endif
    [[nodiscard]] Expected<LaneRunOutcome, Error> run_async_prio(
        LaneClass cls,
        uint64_t priority_key,
        CheckedOpStorage& storage,
        LeafCtx* leaf_ctx,
        nothrow_done_fn_t done_cb,
        void* done_ctx = nullptr,
        uint32_t ordinal = 0u,
        GroupRef group = {}) noexcept {
        return ref().template run_async_prio<LeafFn, LeafCtx>(
            cls, priority_key, storage, leaf_ctx, done_cb, done_ctx, ordinal, group);
    }

    template <auto LeafFn,
              std::enable_if_t<detail::is_nonnull_fn_nttp_v<LeafFn> &&
                               is_nothrow_typed_leaf_callable_v<decltype(LeafFn), PermitT>,
                               int> = 0>
#if SLUICE_CXX_HAS_CONCEPTS
        requires (detail::is_nonnull_fn_nttp_v<LeafFn> &&
                  NothrowTypedLeafCallable<decltype(LeafFn), PermitT>)
#endif
    [[nodiscard]] Expected<LaneRunOutcome, Error> run_async_ex(
        LaneClass cls,
        const OpAttrs& attrs,
        OpStorage& storage,
        void* cq_user_ctx = nullptr,
        uint32_t ordinal = 0u,
        GroupRef group = {}) noexcept {
        return ref().template run_async_ex<LeafFn>(
            cls, attrs, storage, cq_user_ctx, ordinal, group);
    }

    template <auto LeafFn,
              std::enable_if_t<detail::is_nonnull_fn_nttp_v<LeafFn> &&
                               is_nothrow_typed_leaf_callable_v<decltype(LeafFn), PermitT>,
                               int> = 0>
#if SLUICE_CXX_HAS_CONCEPTS
        requires (detail::is_nonnull_fn_nttp_v<LeafFn> &&
                  NothrowTypedLeafCallable<decltype(LeafFn), PermitT>)
#endif
    [[nodiscard]] Expected<LaneRunOutcome, Error> run_async_ex(
        LaneClass cls,
        const OpAttrs& attrs,
        CheckedOpStorage& storage,
        void* cq_user_ctx = nullptr,
        uint32_t ordinal = 0u,
        GroupRef group = {}) noexcept {
        return ref().template run_async_ex<LeafFn>(
            cls, attrs, storage, cq_user_ctx, ordinal, group);
    }

    template <auto LeafFn,
              typename LeafCtx = void,
              std::enable_if_t<detail::is_nonnull_fn_nttp_v<LeafFn> &&
                               detail::is_nothrow_typed_leaf_ctx_v<decltype(LeafFn), PermitT, LeafCtx>,
                               int> = 0>
#if SLUICE_CXX_HAS_CONCEPTS
        requires (detail::is_nonnull_fn_nttp_v<LeafFn> &&
                  detail::is_nothrow_typed_leaf_ctx_v<decltype(LeafFn), PermitT, LeafCtx>)
#endif
    [[nodiscard]] Expected<LaneRunOutcome, Error> run_async_ex(
        LaneClass cls,
        const OpAttrs& attrs,
        OpStorage& storage,
        LeafCtx* leaf_ctx,
        void* cq_user_ctx = nullptr,
        uint32_t ordinal = 0u,
        GroupRef group = {}) noexcept {
        return ref().template run_async_ex<LeafFn, LeafCtx>(
            cls, attrs, storage, leaf_ctx, cq_user_ctx, ordinal, group);
    }

    template <auto LeafFn,
              typename LeafCtx = void,
              std::enable_if_t<detail::is_nonnull_fn_nttp_v<LeafFn> &&
                               detail::is_nothrow_typed_leaf_ctx_v<decltype(LeafFn), PermitT, LeafCtx>,
                               int> = 0>
#if SLUICE_CXX_HAS_CONCEPTS
        requires (detail::is_nonnull_fn_nttp_v<LeafFn> &&
                  detail::is_nothrow_typed_leaf_ctx_v<decltype(LeafFn), PermitT, LeafCtx>)
#endif
    [[nodiscard]] Expected<LaneRunOutcome, Error> run_async_ex(
        LaneClass cls,
        const OpAttrs& attrs,
        CheckedOpStorage& storage,
        LeafCtx* leaf_ctx,
        void* cq_user_ctx = nullptr,
        uint32_t ordinal = 0u,
        GroupRef group = {}) noexcept {
        return ref().template run_async_ex<LeafFn, LeafCtx>(
            cls, attrs, storage, leaf_ctx, cq_user_ctx, ordinal, group);
    }

    template <auto LeafFn,
              std::enable_if_t<detail::is_nonnull_fn_nttp_v<LeafFn> &&
                               is_nothrow_typed_leaf_callable_v<decltype(LeafFn), PermitT>,
                               int> = 0>
#if SLUICE_CXX_HAS_CONCEPTS
        requires (detail::is_nonnull_fn_nttp_v<LeafFn> &&
                  NothrowTypedLeafCallable<decltype(LeafFn), PermitT>)
#endif
    [[nodiscard]] Expected<LaneRunOutcome, Error> run_async_ex_cb(
        LaneClass cls,
        const OpAttrs& attrs,
        OpStorage& storage,
        nothrow_done_fn_t done_cb,
        void* done_ctx = nullptr,
        uint32_t ordinal = 0u,
        GroupRef group = {}) noexcept {
        return ref().template run_async_ex_cb<LeafFn>(
            cls, attrs, storage, done_cb, done_ctx, ordinal, group);
    }

    template <auto LeafFn,
              std::enable_if_t<detail::is_nonnull_fn_nttp_v<LeafFn> &&
                               is_nothrow_typed_leaf_callable_v<decltype(LeafFn), PermitT>,
                               int> = 0>
#if SLUICE_CXX_HAS_CONCEPTS
        requires (detail::is_nonnull_fn_nttp_v<LeafFn> &&
                  NothrowTypedLeafCallable<decltype(LeafFn), PermitT>)
#endif
    [[nodiscard]] Expected<LaneRunOutcome, Error> run_async_ex_cb(
        LaneClass cls,
        const OpAttrs& attrs,
        CheckedOpStorage& storage,
        nothrow_done_fn_t done_cb,
        void* done_ctx = nullptr,
        uint32_t ordinal = 0u,
        GroupRef group = {}) noexcept {
        return ref().template run_async_ex_cb<LeafFn>(
            cls, attrs, storage, done_cb, done_ctx, ordinal, group);
    }

    template <auto LeafFn,
              typename LeafCtx = void,
              std::enable_if_t<detail::is_nonnull_fn_nttp_v<LeafFn> &&
                               detail::is_nothrow_typed_leaf_ctx_v<decltype(LeafFn), PermitT, LeafCtx>,
                               int> = 0>
#if SLUICE_CXX_HAS_CONCEPTS
        requires (detail::is_nonnull_fn_nttp_v<LeafFn> &&
                  detail::is_nothrow_typed_leaf_ctx_v<decltype(LeafFn), PermitT, LeafCtx>)
#endif
    [[nodiscard]] Expected<LaneRunOutcome, Error> run_async_ex_cb(
        LaneClass cls,
        const OpAttrs& attrs,
        OpStorage& storage,
        LeafCtx* leaf_ctx,
        nothrow_done_fn_t done_cb,
        void* done_ctx = nullptr,
        uint32_t ordinal = 0u,
        GroupRef group = {}) noexcept {
        return ref().template run_async_ex_cb<LeafFn, LeafCtx>(
            cls, attrs, storage, leaf_ctx, done_cb, done_ctx, ordinal, group);
    }

    template <auto LeafFn,
              typename LeafCtx = void,
              std::enable_if_t<detail::is_nonnull_fn_nttp_v<LeafFn> &&
                               detail::is_nothrow_typed_leaf_ctx_v<decltype(LeafFn), PermitT, LeafCtx>,
                               int> = 0>
#if SLUICE_CXX_HAS_CONCEPTS
        requires (detail::is_nonnull_fn_nttp_v<LeafFn> &&
                  detail::is_nothrow_typed_leaf_ctx_v<decltype(LeafFn), PermitT, LeafCtx>)
#endif
    [[nodiscard]] Expected<LaneRunOutcome, Error> run_async_ex_cb(
        LaneClass cls,
        const OpAttrs& attrs,
        CheckedOpStorage& storage,
        LeafCtx* leaf_ctx,
        nothrow_done_fn_t done_cb,
        void* done_ctx = nullptr,
        uint32_t ordinal = 0u,
        GroupRef group = {}) noexcept {
        return ref().template run_async_ex_cb<LeafFn, LeafCtx>(
            cls, attrs, storage, leaf_ctx, done_cb, done_ctx, ordinal, group);
    }

    /// @SLUICE_1.5 dynamic soft concurrency limit within fixed capacity_k.
    [[nodiscard]] Status set_limit(
        uint32_t new_active_limit, uint32_t new_fast_reserve_k) noexcept {
        return ref().set_limit(new_active_limit, new_fast_reserve_k);
    }

    [[nodiscard]] Expected<LaneStats, Error> stats() const noexcept { return ref().stats(); }
    [[nodiscard]] Expected<LaneLatency, Error> latency() const noexcept { return ref().latency(); }
    [[nodiscard]] Expected<LatencyHist, Error> wait_latency() const noexcept { return ref().wait_latency(); }
    [[nodiscard]] Expected<LatencyHist, Error> exec_latency() const noexcept { return ref().exec_latency(); }

    [[nodiscard]] Status close() noexcept { return lane_.close(); }
    [[nodiscard]] Status replace(TypedResourceLane&& other) noexcept {
        return lane_.replace(std::move(other.lane_));
    }

    /// Returns a non-owning callback-safe TypedLaneRef<PermitT>.
    /// Caller MUST first bind and retain the factory Expected<TypedResourceLane, Error> or
    /// moved-out TypedResourceLane owner in a named variable before calling ref() / untyped_ref(),
    /// and keep the owner alive across all derived view lifetimes
    /// (e.g. `TypedResourceLane<T>::create(...)->ref()` is a temporary dangling anti-pattern:
    /// Expected::operator-> yields an lvalue whose temporary owner is destroyed at the semicolon).
    [[nodiscard]] TypedLaneRef<PermitT> ref() const & noexcept {
        return TypedLaneRef<PermitT>::from_native_unchecked(lane_.native_handle());
    }
    TypedLaneRef<PermitT> ref() const && = delete;

    [[nodiscard]] operator TypedLaneRef<PermitT>() const & noexcept { return ref(); }
    operator TypedLaneRef<PermitT>() const && = delete;

    [[nodiscard]] LaneRef untyped_ref() const & noexcept { return lane_.ref(); }
    LaneRef untyped_ref() const && = delete;

    [[nodiscard]] bool valid() const noexcept { return lane_.valid(); }
    [[nodiscard]] explicit operator bool() const noexcept { return lane_.valid(); }
    [[nodiscard]] slc_lane_t native_handle() const noexcept { return lane_.native_handle(); }
    slc_lane_t release() noexcept { return lane_.release(); }

private:
    explicit TypedResourceLane(ResourceLane&& lane) noexcept : lane_(std::move(lane)) {}

    ResourceLane lane_{};
};

static_assert(sizeof(TypedResourceLane<int>) == sizeof(slc_lane_t),
              "TypedResourceLane must be pointer-sized");

// ============================================================================
// SLUICE_1.4 Dedicated Token-Mode ResourceLane Wrappers
// ============================================================================

/**
 * 32-byte (on 64-bit) move-only RAII owner for an acquired Token-Mode ResourceLane permit.
 * Borrowing accessors (permit_ctx / permit_ctx_unchecked / raw) are strictly lvalue-qualified
 * to prevent dangling pointers from temporary PermitGuard rvalues.
 */
class PermitGuard {
public:
    constexpr PermitGuard() noexcept = default;
    PermitGuard(const PermitGuard&) = delete;
    PermitGuard& operator=(const PermitGuard&) = delete;

    PermitGuard(PermitGuard&& other) noexcept
        : lane_(other.lane_), permit_(other.permit_) {
        other.lane_ = nullptr;
        other.permit_ = {};
    }

    PermitGuard& operator=(PermitGuard&& other) noexcept {
        if (this != &other) {
            const slc_lane_t old_lane = lane_;
            const slc_permit_token_t old_tok = permit_.token;
            const bool had_old = valid();
            lane_ = other.lane_;
            permit_ = other.permit_;
            other.lane_ = nullptr;
            other.permit_ = {};
            if (had_old) {
                const slc_err_t rc = slc_lane_release_permit(old_lane, old_tok);
                if (rc != SLC_OK && rc != SLC_ERR_FORK_POISONED) {
                    detail::fatal_dtor_error("PermitGuard::operator=", from_raw_error(rc));
                }
            }
        }
        return *this;
    }

    ~PermitGuard() noexcept {
        if (valid()) {
            const slc_lane_t l = lane_;
            const slc_permit_token_t tok = permit_.token;
            lane_ = nullptr;
            permit_ = {};
            const slc_err_t rc = slc_lane_release_permit(l, tok);
            if (rc != SLC_OK && rc != SLC_ERR_FORK_POISONED) {
                detail::fatal_dtor_error("PermitGuard", from_raw_error(rc));
            }
        }
    }

    [[nodiscard]] static PermitGuard from_native(slc_lane_t lane,
                                                 const slc_lane_permit_t& permit) noexcept {
        if (lane == nullptr || permit.token == 0u) {
            return PermitGuard{};
        }
        return PermitGuard(lane, permit);
    }

    [[nodiscard]] bool valid() const noexcept {
        return lane_ != nullptr && permit_.token != 0u;
    }

    [[nodiscard]] explicit operator bool() const noexcept { return valid(); }
    [[nodiscard]] slc_lane_t lane() const noexcept { return lane_; }
    [[nodiscard]] slc_permit_token_t token() const noexcept { return permit_.token; }
    [[nodiscard]] uint32_t permit_id() const noexcept { return permit_.permit_id; }

    [[nodiscard]] void* permit_ctx() const & noexcept { return permit_.permit_ctx; }
    void* permit_ctx() const && = delete;

    template <typename PermitT>
    [[nodiscard]] PermitT* permit_ctx_unchecked() const & noexcept {
        return permit_cast_unchecked<PermitT>(permit_.permit_ctx);
    }
    template <typename PermitT>
    PermitT* permit_ctx_unchecked() const && = delete;

    [[nodiscard]] const slc_lane_permit_t& raw() const & noexcept { return permit_; }
    const slc_lane_permit_t& raw() const && = delete;

    [[nodiscard]] Status reset() noexcept {
        if (!valid()) {
            return Status::ok();
        }
        const slc_lane_t l = lane_;
        const slc_permit_token_t tok = permit_.token;
        lane_ = nullptr;
        permit_ = {};
        return status_from_raw(slc_lane_release_permit(l, tok));
    }

    [[nodiscard]] Status replace(PermitGuard&& other) noexcept {
        if (this == &other) {
            return Status::ok();
        }
        const slc_lane_t old_lane = lane_;
        const slc_lane_permit_t old_permit = permit_;
        const bool had_old = valid();
        const slc_lane_t new_lane = other.lane_;
        const slc_lane_permit_t new_permit = other.permit_;
        lane_ = new_lane;
        permit_ = new_permit;
        other.lane_ = nullptr;
        other.permit_ = {};
        if (had_old) {
            const slc_err_t rc = slc_lane_release_permit(old_lane, old_permit.token);
            if (rc != SLC_OK) {
                if (rc != SLC_ERR_FORK_POISONED &&
                    lane_ == new_lane && permit_.token == new_permit.token) {
                    lane_ = old_lane;
                    permit_ = old_permit;
                    other.lane_ = new_lane;
                    other.permit_ = new_permit;
                }
                return from_raw_error(rc);
            }
        }
        return Status::ok();
    }

    slc_lane_permit_t detach() noexcept {
        const slc_lane_permit_t out = permit_;
        lane_ = nullptr;
        permit_ = {};
        return out;
    }

private:
    constexpr PermitGuard(slc_lane_t lane, const slc_lane_permit_t& permit) noexcept
        : lane_(lane), permit_(permit) {}

    slc_lane_t lane_ = nullptr;
    slc_lane_permit_t permit_{};
};

static_assert(sizeof(PermitGuard) == 32u || sizeof(void*) != 8u,
              "PermitGuard must be 32 bytes on 64-bit platforms");

/**
 * 32-byte (on 64-bit) move-only typed RAII owner for a Token-Mode ResourceLane permit.
 * Borrowing accessors (get / operator* / operator->) are strictly lvalue-qualified.
 */
template <typename PermitT>
class TypedPermitGuard {
    static_assert(detail::is_valid_typed_object_v<PermitT>,
                  "TypedPermitGuard requires an unqualified non-void, non-reference, non-array object type");

public:
    constexpr TypedPermitGuard() noexcept = default;
    TypedPermitGuard(const TypedPermitGuard&) = delete;
    TypedPermitGuard& operator=(const TypedPermitGuard&) = delete;
    TypedPermitGuard(TypedPermitGuard&&) noexcept = default;
    TypedPermitGuard& operator=(TypedPermitGuard&&) noexcept = default;
    ~TypedPermitGuard() noexcept = default;

    [[nodiscard]] static TypedPermitGuard adopt_native_unchecked(
        slc_lane_t lane, const slc_lane_permit_t& permit) noexcept {
        if (lane == nullptr || permit.token == 0u ||
            permit_cast_unchecked<PermitT>(permit.permit_ctx) == nullptr) {
            return TypedPermitGuard{};
        }
        return TypedPermitGuard(PermitGuard::from_native(lane, permit));
    }

    [[nodiscard]] bool valid() const noexcept { return guard_.valid(); }
    [[nodiscard]] explicit operator bool() const noexcept { return guard_.valid(); }
    [[nodiscard]] slc_lane_t lane() const noexcept { return guard_.lane(); }
    [[nodiscard]] slc_permit_token_t token() const noexcept { return guard_.token(); }
    [[nodiscard]] uint32_t permit_id() const noexcept { return guard_.permit_id(); }

    [[nodiscard]] PermitT* get() const & noexcept {
        return guard_.template permit_ctx_unchecked<PermitT>();
    }
    PermitT* get() const && = delete;

    [[nodiscard]] PermitT& operator*() const & noexcept {
        PermitT* const p = get();
        assert(p != nullptr && "TypedPermitGuard::operator* on empty guard");
        return *p;
    }
    PermitT& operator*() const && = delete;

    [[nodiscard]] PermitT* operator->() const & noexcept {
        PermitT* const p = get();
        assert(p != nullptr && "TypedPermitGuard::operator-> on empty guard");
        return p;
    }
    PermitT* operator->() const && = delete;

    [[nodiscard]] Status reset() noexcept { return guard_.reset(); }
    [[nodiscard]] Status replace(TypedPermitGuard&& other) noexcept {
        return guard_.replace(std::move(other.guard_));
    }
    slc_lane_permit_t detach() noexcept { return guard_.detach(); }

    [[nodiscard]] PermitGuard untyped() && noexcept {
        return std::move(guard_);
    }

private:
    explicit TypedPermitGuard(PermitGuard&& g) noexcept : guard_(std::move(g)) {}

    PermitGuard guard_{};
};

static_assert(sizeof(TypedPermitGuard<int>) == 32u || sizeof(void*) != 8u,
              "TypedPermitGuard must be 32 bytes on 64-bit platforms");

/**
 * Move-only discriminated outcome of TokenLaneRef::acquire_permit_async.
 * Borrowing permit() is strictly lvalue-qualified to prevent dangling rvalue chains.
 */
class PermitAcquireOutcome {
public:
    PermitAcquireOutcome(const PermitAcquireOutcome&) = delete;
    PermitAcquireOutcome& operator=(const PermitAcquireOutcome&) = delete;
    PermitAcquireOutcome(PermitAcquireOutcome&&) noexcept = default;
    PermitAcquireOutcome& operator=(PermitAcquireOutcome&&) noexcept = default;

    [[nodiscard]] static PermitAcquireOutcome make_granted(PermitGuard&& permit) noexcept {
        return PermitAcquireOutcome(std::move(permit));
    }

    [[nodiscard]] static PermitAcquireOutcome make_pending(OpHandle op) noexcept {
        return PermitAcquireOutcome(op);
    }

    [[nodiscard]] bool is_granted() const noexcept { return granted_; }
    [[nodiscard]] bool is_pending() const noexcept { return !granted_; }

    [[nodiscard]] PermitGuard take_permit() noexcept {
        assert(granted_ && "PermitAcquireOutcome::take_permit called when pending");
        return std::move(permit_);
    }

    [[nodiscard]] PermitGuard& permit() & noexcept {
        assert(granted_ && "PermitAcquireOutcome::permit called when pending");
        return permit_;
    }

    [[nodiscard]] const PermitGuard& permit() const & noexcept {
        assert(granted_ && "PermitAcquireOutcome::permit called when pending");
        return permit_;
    }

    PermitGuard& permit() && = delete;
    const PermitGuard& permit() const && = delete;

    [[nodiscard]] OpHandle op() const noexcept {
        assert(!granted_ && "PermitAcquireOutcome::op called when granted");
        return op_;
    }

private:
    explicit PermitAcquireOutcome(PermitGuard&& permit) noexcept
        : permit_(std::move(permit)), granted_(true) {}

    explicit PermitAcquireOutcome(OpHandle op) noexcept
        : op_(op), granted_(false) {}

    PermitGuard permit_{};
    OpHandle op_{};
    bool granted_ = false;
};

template <typename PermitT>
class TypedPermitAcquireOutcome {
    static_assert(detail::is_valid_typed_object_v<PermitT>,
                  "TypedPermitAcquireOutcome requires an unqualified non-void, non-reference, non-array object type");

public:
    TypedPermitAcquireOutcome(const TypedPermitAcquireOutcome&) = delete;
    TypedPermitAcquireOutcome& operator=(const TypedPermitAcquireOutcome&) = delete;
    TypedPermitAcquireOutcome(TypedPermitAcquireOutcome&&) noexcept = default;
    TypedPermitAcquireOutcome& operator=(TypedPermitAcquireOutcome&&) noexcept = default;

    [[nodiscard]] static TypedPermitAcquireOutcome make_granted(
        TypedPermitGuard<PermitT>&& permit) noexcept {
        return TypedPermitAcquireOutcome(std::move(permit));
    }

    [[nodiscard]] static TypedPermitAcquireOutcome make_pending(OpHandle op) noexcept {
        return TypedPermitAcquireOutcome(op);
    }

    [[nodiscard]] bool is_granted() const noexcept { return granted_; }
    [[nodiscard]] bool is_pending() const noexcept { return !granted_; }

    [[nodiscard]] TypedPermitGuard<PermitT> take_permit() noexcept {
        assert(granted_ && "TypedPermitAcquireOutcome::take_permit called when pending");
        return std::move(permit_);
    }

    [[nodiscard]] TypedPermitGuard<PermitT>& permit() & noexcept {
        assert(granted_ && "TypedPermitAcquireOutcome::permit called when pending");
        return permit_;
    }

    [[nodiscard]] const TypedPermitGuard<PermitT>& permit() const & noexcept {
        assert(granted_ && "TypedPermitAcquireOutcome::permit called when pending");
        return permit_;
    }

    TypedPermitGuard<PermitT>& permit() && = delete;
    const TypedPermitGuard<PermitT>& permit() const && = delete;

    [[nodiscard]] OpHandle op() const noexcept {
        assert(!granted_ && "TypedPermitAcquireOutcome::op called when granted");
        return op_;
    }

private:
    explicit TypedPermitAcquireOutcome(TypedPermitGuard<PermitT>&& permit) noexcept
        : permit_(std::move(permit)), granted_(true) {}

    explicit TypedPermitAcquireOutcome(OpHandle op) noexcept
        : op_(op), granted_(false) {}

    TypedPermitGuard<PermitT> permit_{};
    OpHandle op_{};
    bool granted_ = false;
};

namespace detail {

template <>
struct is_rvalue_arrow_disabled<PermitGuard> : std::true_type {};

template <typename PermitT>
struct is_rvalue_arrow_disabled<TypedPermitGuard<PermitT>> : std::true_type {};

template <>
struct is_rvalue_arrow_disabled<PermitAcquireOutcome> : std::true_type {};

template <typename PermitT>
struct is_rvalue_arrow_disabled<TypedPermitAcquireOutcome<PermitT>> : std::true_type {};

} // namespace detail

/**
 * 8-byte trivially copyable non-owning view of a Token-Mode slc_lane_t (SLUICE_1.4).
 * Exposes only Token-Mode Class C operations (excludes wake_fn, run_sync*, run_async*, close/destroy).
 */
class TokenLaneRef {
public:
    constexpr TokenLaneRef() noexcept = default;
    constexpr TokenLaneRef(std::nullptr_t) noexcept {}

    [[nodiscard]] static constexpr TokenLaneRef from_native(slc_lane_t h) noexcept {
        return TokenLaneRef(h);
    }

    [[nodiscard]] constexpr slc_lane_t native_handle() const noexcept { return handle_; }
    [[nodiscard]] constexpr bool valid() const noexcept { return handle_ != nullptr; }
    [[nodiscard]] constexpr explicit operator bool() const noexcept { return handle_ != nullptr; }

    [[nodiscard]] Expected<PermitGuard, Error> try_acquire_permit(
        LaneClass cls,
        uint32_t ordinal = 0u,
        GroupRef group = {}) const noexcept {
        slc_lane_permit_t p{};
        const slc_err_t rc = slc_lane_try_acquire_permit(
            handle_, group.native_handle(), ordinal, static_cast<slc_lane_class_t>(cls), &p);
        if (rc != SLC_OK) {
            return from_raw_error(rc);
        }
        return PermitGuard::from_native(handle_, p);
    }

    [[nodiscard]] Expected<slc_lane_permit_t, Error> try_acquire_permit_raw(
        LaneClass cls,
        uint32_t ordinal = 0u,
        GroupRef group = {}) const noexcept {
        slc_lane_permit_t p{};
        const slc_err_t rc = slc_lane_try_acquire_permit(
            handle_, group.native_handle(), ordinal, static_cast<slc_lane_class_t>(cls), &p);
        if (rc != SLC_OK) {
            return from_raw_error(rc);
        }
        return p;
    }

    [[nodiscard]] Expected<PermitAcquireOutcome, Error> acquire_permit_async(
        LaneClass cls,
        const OpAttrs& attrs,
        OpStorage& storage,
        void* cq_ctx = nullptr,
        uint32_t ordinal = 0u,
        GroupRef group = {}) const noexcept {
        if (!attrs.cq.valid()) {
            return Error::invalid_arg;
        }
        slc_op_attrs_t raw_attrs{};
        const Status st = attrs.to_raw(raw_attrs);
        if (!st) {
            return st.error();
        }
        slc_lane_permit_t p{};
        slc_op_t op = nullptr;
        const slc_err_t rc = slc_lane_acquire_permit_async(
            handle_,
            group.native_handle(),
            ordinal,
            static_cast<slc_lane_class_t>(cls),
            &raw_attrs,
            storage.raw(),
            cq_ctx,
            &p,
            &op);
        if (rc == SLC_OK) {
            return PermitAcquireOutcome::make_granted(PermitGuard::from_native(handle_, p));
        }
        if (rc == SLC_PENDING) {
            return PermitAcquireOutcome::make_pending(OpHandle::from_native(op));
        }
        return from_raw_error(rc);
    }

    [[nodiscard]] Expected<PermitAcquireOutcome, Error> acquire_permit_async(
        LaneClass cls,
        const OpAttrs& attrs,
        CheckedOpStorage& storage,
        void* cq_ctx = nullptr,
        uint32_t ordinal = 0u,
        GroupRef group = {}) const noexcept {
        if (!attrs.cq.valid()) {
            return Error::invalid_arg;
        }
        storage.debug_arm();
        auto res = acquire_permit_async(cls, attrs, storage.storage(), cq_ctx, ordinal, group);
        if (!res.has_value() || res->is_granted()) {
            storage.debug_disarm();
        }
        return res;
    }

    [[nodiscard]] Status release_permit_raw(slc_permit_token_t token) const noexcept {
        return status_from_raw(slc_lane_release_permit(handle_, token));
    }

    /// @SLUICE_1.5 dynamic soft concurrency limit within fixed capacity_k.
    [[nodiscard]] Status set_limit(
        uint32_t new_active_limit, uint32_t new_fast_reserve_k) const noexcept {
        return status_from_raw(
            slc_lane_set_limit(handle_, new_active_limit, new_fast_reserve_k));
    }

#if defined(SLC_ABI_VERSION_1_10)
    /// @SLUICE_1.10 batched Token-Mode permit release under a single lock acquisition.
    [[nodiscard]] Status release_permit_batch(Span<const slc_permit_token_t> tokens,
                                              std::size_t& out_released) const noexcept {
        out_released = 0u;
        return status_from_raw(
            slc_lane_release_permit_batch(handle_, tokens.data(), tokens.size(), &out_released));
    }

    /// @SLUICE_1.10 convenience overload of `release_permit_batch(tokens, out_released)`.
    [[nodiscard]] Expected<std::size_t, Error> release_permit_batch(
        Span<const slc_permit_token_t> tokens) const noexcept {
        std::size_t released = 0u;
        const Status st = release_permit_batch(tokens, released);
        if (!st) {
            return st.error();
        }
        return released;
    }
#endif

    [[nodiscard]] Expected<LaneStats, Error> stats() const noexcept {
        return LaneRef::from_native(handle_).stats();
    }

    [[nodiscard]] Expected<LaneLatency, Error> latency() const noexcept {
        return LaneRef::from_native(handle_).latency();
    }

    [[nodiscard]] Expected<LatencyHist, Error> wait_latency() const noexcept {
        return LaneRef::from_native(handle_).wait_latency();
    }

    [[nodiscard]] Expected<LatencyHist, Error> exec_latency() const noexcept {
        return LaneRef::from_native(handle_).exec_latency();
    }

private:
    constexpr explicit TokenLaneRef(slc_lane_t h) noexcept : handle_(h) {}

    slc_lane_t handle_ = nullptr;
};

[[nodiscard]] constexpr bool operator==(TokenLaneRef lhs, TokenLaneRef rhs) noexcept {
    return lhs.native_handle() == rhs.native_handle();
}

[[nodiscard]] constexpr bool operator!=(TokenLaneRef lhs, TokenLaneRef rhs) noexcept {
    return !(lhs == rhs);
}

static_assert(sizeof(TokenLaneRef) == sizeof(slc_lane_t), "TokenLaneRef must be pointer-sized");
static_assert(std::is_trivially_copyable_v<TokenLaneRef>, "TokenLaneRef must be trivially copyable");

/**
 * 8-byte trivially copyable typed view of a Token-Mode slc_lane_t (SLUICE_1.4).
 */
template <typename PermitT>
class TypedTokenLaneRef {
    static_assert(detail::is_valid_typed_object_v<PermitT>,
                  "TypedTokenLaneRef requires an unqualified non-void, non-reference, non-array object type");

public:
    constexpr TypedTokenLaneRef() noexcept = default;
    constexpr TypedTokenLaneRef(std::nullptr_t) noexcept {}

    [[nodiscard]] static constexpr TypedTokenLaneRef from_native_unchecked(slc_lane_t h) noexcept {
        return TypedTokenLaneRef(TokenLaneRef::from_native(h));
    }

    [[nodiscard]] constexpr slc_lane_t native_handle() const noexcept {
        return untyped_.native_handle();
    }
    [[nodiscard]] constexpr bool valid() const noexcept { return untyped_.valid(); }
    [[nodiscard]] constexpr explicit operator bool() const noexcept { return untyped_.valid(); }
    [[nodiscard]] constexpr TokenLaneRef untyped() const noexcept { return untyped_; }

    [[nodiscard]] Expected<TypedPermitGuard<PermitT>, Error> try_acquire_permit(
        LaneClass cls,
        uint32_t ordinal = 0u,
        GroupRef group = {}) const noexcept {
        auto raw_res = untyped_.try_acquire_permit_raw(cls, ordinal, group);
        if (!raw_res) {
            return raw_res.error();
        }
        auto guard = TypedPermitGuard<PermitT>::adopt_native_unchecked(
            untyped_.native_handle(), *raw_res);
        if (!guard.valid()) {
            (void)untyped_.release_permit_raw(raw_res->token);
            return Error::type_mismatch;
        }
        return guard;
    }

    [[nodiscard]] Expected<TypedPermitAcquireOutcome<PermitT>, Error> acquire_permit_async(
        LaneClass cls,
        const OpAttrs& attrs,
        OpStorage& storage,
        void* cq_ctx = nullptr,
        uint32_t ordinal = 0u,
        GroupRef group = {}) const noexcept {
        auto res = untyped_.acquire_permit_async(cls, attrs, storage, cq_ctx, ordinal, group);
        if (!res) {
            return res.error();
        }
        if (res->is_pending()) {
            return TypedPermitAcquireOutcome<PermitT>::make_pending(res->op());
        }
        PermitGuard untyped_guard = res->take_permit();
        const slc_lane_t l = untyped_guard.lane();
        const slc_lane_permit_t raw_p = untyped_guard.detach();
        auto typed_guard = TypedPermitGuard<PermitT>::adopt_native_unchecked(l, raw_p);
        if (!typed_guard.valid()) {
            (void)slc_lane_release_permit(l, raw_p.token);
            return Error::type_mismatch;
        }
        return TypedPermitAcquireOutcome<PermitT>::make_granted(std::move(typed_guard));
    }

    [[nodiscard]] Expected<TypedPermitAcquireOutcome<PermitT>, Error> acquire_permit_async(
        LaneClass cls,
        const OpAttrs& attrs,
        CheckedOpStorage& storage,
        void* cq_ctx = nullptr,
        uint32_t ordinal = 0u,
        GroupRef group = {}) const noexcept {
        auto res = untyped_.acquire_permit_async(cls, attrs, storage, cq_ctx, ordinal, group);
        if (!res) {
            return res.error();
        }
        if (res->is_pending()) {
            return TypedPermitAcquireOutcome<PermitT>::make_pending(res->op());
        }
        PermitGuard untyped_guard = res->take_permit();
        const slc_lane_t l = untyped_guard.lane();
        const slc_lane_permit_t raw_p = untyped_guard.detach();
        auto typed_guard = TypedPermitGuard<PermitT>::adopt_native_unchecked(l, raw_p);
        if (!typed_guard.valid()) {
            (void)slc_lane_release_permit(l, raw_p.token);
            return Error::type_mismatch;
        }
        return TypedPermitAcquireOutcome<PermitT>::make_granted(std::move(typed_guard));
    }

    /// @SLUICE_1.5 dynamic soft concurrency limit within fixed capacity_k.
    [[nodiscard]] Status set_limit(
        uint32_t new_active_limit, uint32_t new_fast_reserve_k) const noexcept {
        return untyped_.set_limit(new_active_limit, new_fast_reserve_k);
    }

#if defined(SLC_ABI_VERSION_1_10)
    /// @SLUICE_1.10 batched Token-Mode permit release under a single lock acquisition.
    [[nodiscard]] Status release_permit_batch(Span<const slc_permit_token_t> tokens,
                                              std::size_t& out_released) const noexcept {
        return untyped_.release_permit_batch(tokens, out_released);
    }

    [[nodiscard]] Expected<std::size_t, Error> release_permit_batch(
        Span<const slc_permit_token_t> tokens) const noexcept {
        return untyped_.release_permit_batch(tokens);
    }
#endif

    [[nodiscard]] Expected<LaneStats, Error> stats() const noexcept { return untyped_.stats(); }
    [[nodiscard]] Expected<LaneLatency, Error> latency() const noexcept { return untyped_.latency(); }
    [[nodiscard]] Expected<LatencyHist, Error> wait_latency() const noexcept {
        return untyped_.wait_latency();
    }
    [[nodiscard]] Expected<LatencyHist, Error> exec_latency() const noexcept {
        return untyped_.exec_latency();
    }

private:
    constexpr explicit TypedTokenLaneRef(TokenLaneRef r) noexcept : untyped_(r) {}

    TokenLaneRef untyped_{};
};

template <typename PermitT>
[[nodiscard]] constexpr bool operator==(TypedTokenLaneRef<PermitT> lhs,
                                        TypedTokenLaneRef<PermitT> rhs) noexcept {
    return lhs.native_handle() == rhs.native_handle();
}

template <typename PermitT>
[[nodiscard]] constexpr bool operator!=(TypedTokenLaneRef<PermitT> lhs,
                                        TypedTokenLaneRef<PermitT> rhs) noexcept {
    return !(lhs == rhs);
}

static_assert(sizeof(TypedTokenLaneRef<int>) == sizeof(slc_lane_t),
              "TypedTokenLaneRef must be pointer-sized");
static_assert(std::is_trivially_copyable_v<TypedTokenLaneRef<int>>,
              "TypedTokenLaneRef must be trivially copyable");

/**
 * 8-byte RAII owner for a dedicated Token-Mode slc_lane_t (SLUICE_1.4).
 * Internally sets SLC_LANE_FLAG_PERMIT_TOKEN; LaneConfig itself never exposes permit_token_mode.
 */
class TokenResourceLane {
public:
    TokenResourceLane() noexcept = default;
    TokenResourceLane(const TokenResourceLane&) = delete;
    TokenResourceLane& operator=(const TokenResourceLane&) = delete;

    TokenResourceLane(TokenResourceLane&& other) noexcept : handle_(other.handle_) {
        other.handle_ = nullptr;
    }

    TokenResourceLane& operator=(TokenResourceLane&& other) noexcept {
        if (this != &other) {
            if (handle_ != nullptr) {
                const slc_err_t rc = slc_lane_destroy(handle_);
                if (rc != SLC_OK && rc != SLC_ERR_FORK_POISONED) {
                    detail::fatal_dtor_error("TokenResourceLane::operator=", from_raw_error(rc));
                }
                handle_ = nullptr;
            }
            handle_ = other.handle_;
            other.handle_ = nullptr;
        }
        return *this;
    }

    ~TokenResourceLane() noexcept {
        if (handle_ != nullptr) {
            const slc_err_t rc = slc_lane_destroy(handle_);
            if (rc != SLC_OK && rc != SLC_ERR_FORK_POISONED) {
                detail::fatal_dtor_error("TokenResourceLane", from_raw_error(rc));
            }
            handle_ = nullptr;
        }
    }

    [[nodiscard]] static Expected<TokenResourceLane, Error> create_ex(
        Engine& eng, const LaneConfig& cfg) noexcept {
        slc_lane_options_t raw_opts{};
        const Status st = cfg.to_raw(raw_opts);
        if (!st) {
            return st.error();
        }
        raw_opts.flags |= SLC_LANE_FLAG_PERMIT_TOKEN;
        slc_lane_t h = nullptr;
        const slc_err_t rc = slc_lane_create_ex(eng.native_handle(), &raw_opts, &h);
        if (rc != SLC_OK) {
            return from_raw_error(rc);
        }
        return TokenResourceLane(h);
    }

    [[nodiscard]] static Expected<TokenResourceLane, Error> create_ex(
        Engine& eng, const LaneConfig& cfg, const LaneOps& ops) noexcept {
        if (cfg.ops != nullptr) {
            return Error::invalid_arg;
        }
        LaneConfig copy = cfg;
        copy.ops = ops.raw();
        return create_ex(eng, copy);
    }

    [[nodiscard]] static TokenResourceLane from_native(slc_lane_t h) noexcept {
        return TokenResourceLane(h);
    }

    [[nodiscard]] Expected<PermitGuard, Error> try_acquire_permit(
        LaneClass cls, uint32_t ordinal = 0u, GroupRef group = {}) const noexcept {
        return ref().try_acquire_permit(cls, ordinal, group);
    }

    [[nodiscard]] Expected<slc_lane_permit_t, Error> try_acquire_permit_raw(
        LaneClass cls, uint32_t ordinal = 0u, GroupRef group = {}) const noexcept {
        return ref().try_acquire_permit_raw(cls, ordinal, group);
    }

    [[nodiscard]] Expected<PermitAcquireOutcome, Error> acquire_permit_async(
        LaneClass cls, const OpAttrs& attrs, OpStorage& storage,
        void* cq_ctx = nullptr, uint32_t ordinal = 0u, GroupRef group = {}) const noexcept {
        return ref().acquire_permit_async(cls, attrs, storage, cq_ctx, ordinal, group);
    }

    [[nodiscard]] Expected<PermitAcquireOutcome, Error> acquire_permit_async(
        LaneClass cls, const OpAttrs& attrs, CheckedOpStorage& storage,
        void* cq_ctx = nullptr, uint32_t ordinal = 0u, GroupRef group = {}) const noexcept {
        return ref().acquire_permit_async(cls, attrs, storage, cq_ctx, ordinal, group);
    }

    [[nodiscard]] Status release_permit_raw(slc_permit_token_t token) const noexcept {
        return ref().release_permit_raw(token);
    }

    /// @SLUICE_1.5 dynamic soft concurrency limit within fixed capacity_k.
    [[nodiscard]] Status set_limit(
        uint32_t new_active_limit, uint32_t new_fast_reserve_k) noexcept {
        return ref().set_limit(new_active_limit, new_fast_reserve_k);
    }

#if defined(SLC_ABI_VERSION_1_10)
    /// @SLUICE_1.10 batched Token-Mode permit release under a single lock acquisition.
    [[nodiscard]] Status release_permit_batch(Span<const slc_permit_token_t> tokens,
                                              std::size_t& out_released) noexcept {
        return ref().release_permit_batch(tokens, out_released);
    }

    [[nodiscard]] Expected<std::size_t, Error> release_permit_batch(
        Span<const slc_permit_token_t> tokens) noexcept {
        return ref().release_permit_batch(tokens);
    }
#endif

    [[nodiscard]] Expected<LaneStats, Error> stats() const noexcept { return ref().stats(); }
    [[nodiscard]] Expected<LaneLatency, Error> latency() const noexcept { return ref().latency(); }
    [[nodiscard]] Expected<LatencyHist, Error> wait_latency() const noexcept {
        return ref().wait_latency();
    }
    [[nodiscard]] Expected<LatencyHist, Error> exec_latency() const noexcept {
        return ref().exec_latency();
    }

    [[nodiscard]] Status close() noexcept {
        if (handle_ == nullptr) {
            return Status::ok();
        }
        const slc_err_t rc = slc_lane_destroy(handle_);
        if (rc == SLC_OK) {
            handle_ = nullptr;
        }
        return status_from_raw(rc);
    }

    [[nodiscard]] Status replace(TokenResourceLane&& other) noexcept {
        if (this == &other) {
            return Status::ok();
        }
        if (handle_ != nullptr) {
            const Status st = close();
            if (!st) {
                return st;
            }
        }
        handle_ = other.handle_;
        other.handle_ = nullptr;
        return Status::ok();
    }

    [[nodiscard]] TokenLaneRef ref() const & noexcept { return TokenLaneRef::from_native(handle_); }
    TokenLaneRef ref() const && = delete;

    [[nodiscard]] operator TokenLaneRef() const & noexcept { return ref(); }
    operator TokenLaneRef() const && = delete;

    [[nodiscard]] bool valid() const noexcept { return handle_ != nullptr; }
    [[nodiscard]] explicit operator bool() const noexcept { return handle_ != nullptr; }
    [[nodiscard]] slc_lane_t native_handle() const noexcept { return handle_; }

    slc_lane_t release() noexcept {
        const slc_lane_t tmp = handle_;
        handle_ = nullptr;
        return tmp;
    }

private:
    explicit TokenResourceLane(slc_lane_t h) noexcept : handle_(h) {}

    slc_lane_t handle_ = nullptr;
};

static_assert(sizeof(TokenResourceLane) == sizeof(slc_lane_t),
              "TokenResourceLane must be pointer-sized");

/**
 * 8-byte typed RAII owner for a dedicated Token-Mode slc_lane_t (SLUICE_1.4).
 */
template <typename PermitT>
class TypedTokenResourceLane {
    static_assert(detail::is_valid_typed_object_v<PermitT>,
                  "TypedTokenResourceLane requires an unqualified non-void, non-reference, non-array object type");

public:
    TypedTokenResourceLane() noexcept = default;
    TypedTokenResourceLane(const TypedTokenResourceLane&) = delete;
    TypedTokenResourceLane& operator=(const TypedTokenResourceLane&) = delete;
    TypedTokenResourceLane(TypedTokenResourceLane&&) noexcept = default;
    TypedTokenResourceLane& operator=(TypedTokenResourceLane&&) noexcept = default;
    ~TypedTokenResourceLane() noexcept = default;

    [[nodiscard]] static Expected<TypedTokenResourceLane, Error> create_ex(
        Engine& eng, const LaneConfig& cfg, const TypedLaneOps<PermitT>& ops) noexcept {
        if (cfg.ops != nullptr) {
            return Error::invalid_arg;
        }
        auto lane = TokenResourceLane::create_ex(eng, cfg, ops.ops());
        if (!lane) {
            return lane.error();
        }
        return TypedTokenResourceLane(std::move(*lane));
    }

    [[nodiscard]] static TypedTokenResourceLane from_native_unchecked(slc_lane_t h) noexcept {
        return TypedTokenResourceLane(TokenResourceLane::from_native(h));
    }

    [[nodiscard]] Expected<TypedPermitGuard<PermitT>, Error> try_acquire_permit(
        LaneClass cls, uint32_t ordinal = 0u, GroupRef group = {}) const noexcept {
        return ref().try_acquire_permit(cls, ordinal, group);
    }

    [[nodiscard]] Expected<TypedPermitAcquireOutcome<PermitT>, Error> acquire_permit_async(
        LaneClass cls, const OpAttrs& attrs, OpStorage& storage,
        void* cq_ctx = nullptr, uint32_t ordinal = 0u, GroupRef group = {}) const noexcept {
        return ref().acquire_permit_async(cls, attrs, storage, cq_ctx, ordinal, group);
    }

    [[nodiscard]] Expected<TypedPermitAcquireOutcome<PermitT>, Error> acquire_permit_async(
        LaneClass cls, const OpAttrs& attrs, CheckedOpStorage& storage,
        void* cq_ctx = nullptr, uint32_t ordinal = 0u, GroupRef group = {}) const noexcept {
        return ref().acquire_permit_async(cls, attrs, storage, cq_ctx, ordinal, group);
    }

    /// @SLUICE_1.5 dynamic soft concurrency limit within fixed capacity_k.
    [[nodiscard]] Status set_limit(
        uint32_t new_active_limit, uint32_t new_fast_reserve_k) noexcept {
        return ref().set_limit(new_active_limit, new_fast_reserve_k);
    }

#if defined(SLC_ABI_VERSION_1_10)
    /// @SLUICE_1.10 batched Token-Mode permit release under a single lock acquisition.
    [[nodiscard]] Status release_permit_batch(Span<const slc_permit_token_t> tokens,
                                              std::size_t& out_released) noexcept {
        return ref().release_permit_batch(tokens, out_released);
    }

    [[nodiscard]] Expected<std::size_t, Error> release_permit_batch(
        Span<const slc_permit_token_t> tokens) noexcept {
        return ref().release_permit_batch(tokens);
    }
#endif

    [[nodiscard]] Expected<LaneStats, Error> stats() const noexcept { return ref().stats(); }
    [[nodiscard]] Expected<LaneLatency, Error> latency() const noexcept { return ref().latency(); }
    [[nodiscard]] Expected<LatencyHist, Error> wait_latency() const noexcept {
        return ref().wait_latency();
    }
    [[nodiscard]] Expected<LatencyHist, Error> exec_latency() const noexcept {
        return ref().exec_latency();
    }

    [[nodiscard]] Status close() noexcept { return lane_.close(); }
    [[nodiscard]] Status replace(TypedTokenResourceLane&& other) noexcept {
        return lane_.replace(std::move(other.lane_));
    }

    [[nodiscard]] TypedTokenLaneRef<PermitT> ref() const & noexcept {
        return TypedTokenLaneRef<PermitT>::from_native_unchecked(lane_.native_handle());
    }
    TypedTokenLaneRef<PermitT> ref() const && = delete;

    [[nodiscard]] operator TypedTokenLaneRef<PermitT>() const & noexcept { return ref(); }
    operator TypedTokenLaneRef<PermitT>() const && = delete;

    [[nodiscard]] TokenLaneRef untyped_ref() const & noexcept { return lane_.ref(); }
    TokenLaneRef untyped_ref() const && = delete;

    [[nodiscard]] bool valid() const noexcept { return lane_.valid(); }
    [[nodiscard]] explicit operator bool() const noexcept { return lane_.valid(); }
    [[nodiscard]] slc_lane_t native_handle() const noexcept { return lane_.native_handle(); }
    slc_lane_t release() noexcept { return lane_.release(); }

private:
    explicit TypedTokenResourceLane(TokenResourceLane&& lane) noexcept : lane_(std::move(lane)) {}

    TokenResourceLane lane_{};
};

static_assert(sizeof(TypedTokenResourceLane<int>) == sizeof(slc_lane_t),
              "TypedTokenResourceLane must be pointer-sized");

} // namespace cxx
} // namespace sluice

#endif // SLUICE_CXX_LANE_HPP
