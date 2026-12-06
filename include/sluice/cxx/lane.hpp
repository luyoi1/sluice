#ifndef SLUICE_CXX_LANE_HPP
#define SLUICE_CXX_LANE_HPP

#include <sluice/cxx/config.hpp>
#include <sluice/cxx/engine.hpp>
#include <sluice/cxx/op.hpp>

#include <cassert>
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
};

struct LaneLatency {
    LatencyHist wait{};
    LatencyHist exec{};
};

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
        GroupRef group = {}) noexcept {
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
        GroupRef group = {}) noexcept {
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
        GroupRef group = {}) noexcept {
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
        GroupRef group = {}) noexcept {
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
        GroupRef group = {}) noexcept {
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
        GroupRef group = {}) noexcept {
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
        GroupRef group = {}) noexcept {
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
        GroupRef group = {}) noexcept {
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
        GroupRef group = {}) noexcept {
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
        GroupRef group = {}) noexcept {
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
        GroupRef group = {}) noexcept {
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
        GroupRef group = {}) noexcept {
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
        GroupRef group = {}) noexcept {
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
        GroupRef group = {}) noexcept {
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
        GroupRef group = {}) noexcept {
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
        out.total_overloaded = raw.total_overloaded;
        out.total_deadline_expired = raw.total_deadline_expired;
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

    template <typename Bridge, typename LeafFn>
    static slc_err_t leaf_trampoline(
        uint32_t permit_id, void* permit_ctx, void* leaf_ctx) noexcept {
        auto* bridge = static_cast<Bridge*>(leaf_ctx);
        if constexpr (detail::is_nothrow_invocable_exact_v<Status, LeafFn&, uint32_t, void*>) {
            return bridge->fn(permit_id, permit_ctx).raw_code();
        } else {
            return bridge->fn(permit_id, permit_ctx);
        }
    }

    slc_lane_t handle_ = nullptr;
};

static_assert(sizeof(ResourceLane) == sizeof(slc_lane_t), "ResourceLane must be pointer-sized");

} // namespace cxx
} // namespace sluice

#endif // SLUICE_CXX_LANE_HPP
