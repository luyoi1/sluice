#ifndef SLUICE_CXX_GATE_HPP
#define SLUICE_CXX_GATE_HPP

#include <sluice/cxx/config.hpp>
#include <sluice/cxx/engine.hpp>
#include <sluice/cxx/op.hpp>

#include <cassert>
#include <cstddef>
#include <cstdint>
#include <utility>

namespace sluice {
namespace cxx {

/**
 * 16-byte move-only RAII owner for an acquired ByteGate lease token.
 */
class Lease {
public:
    constexpr Lease() noexcept = default;
    Lease(const Lease&) = delete;
    Lease& operator=(const Lease&) = delete;

    Lease(Lease&& other) noexcept : gate_(other.gate_), token_(other.token_) {
        other.gate_ = nullptr;
        other.token_ = 0u;
    }

    Lease& operator=(Lease&& other) noexcept {
        if (this != &other) {
            const slc_gate_t old_gate = gate_;
            const slc_lease_token_t old_tok = token_;
            const bool had_old = valid();
            gate_ = other.gate_;
            token_ = other.token_;
            other.gate_ = nullptr;
            other.token_ = 0u;
            if (had_old) {
                const slc_err_t rc = slc_gate_release(old_gate, old_tok);
                if (rc != SLC_OK && rc != SLC_ERR_FORK_POISONED) {
                    detail::fatal_dtor_error("Lease::operator=", from_raw_error(rc));
                }
            }
        }
        return *this;
    }

    ~Lease() noexcept {
        if (valid()) {
            const slc_gate_t g = gate_;
            const slc_lease_token_t tok = token_;
            gate_ = nullptr;
            token_ = 0u;
            const slc_err_t rc = slc_gate_release(g, tok);
            if (rc != SLC_OK && rc != SLC_ERR_FORK_POISONED) {
                detail::fatal_dtor_error("Lease", from_raw_error(rc));
            }
        }
    }

    [[nodiscard]] static Lease from_native(slc_gate_t gate, slc_lease_token_t token) noexcept {
        if (gate == nullptr || token == 0u) {
            return Lease{};
        }
        return Lease(gate, token);
    }

    [[nodiscard]] bool valid() const noexcept {
        return gate_ != nullptr && token_ != 0u;
    }

    [[nodiscard]] explicit operator bool() const noexcept { return valid(); }
    [[nodiscard]] slc_gate_t gate() const noexcept { return gate_; }
    [[nodiscard]] slc_lease_token_t token() const noexcept { return token_; }

    [[nodiscard]] Status reset() noexcept {
        if (!valid()) {
            return Status::ok();
        }
        const slc_gate_t g = gate_;
        const slc_lease_token_t tok = token_;
        gate_ = nullptr;
        token_ = 0u;
        return status_from_raw(slc_gate_release(g, tok));
    }

    /// Replaces this lease after releasing any active lease; on non-fork_poisoned
    /// release failure where old token was not consumed and target was not overwritten
    /// by a synchronous callback, restores both leases.
    [[nodiscard]] Status replace(Lease&& other) noexcept {
        if (this == &other) {
            return Status::ok();
        }
        const slc_gate_t old_gate = gate_;
        const slc_lease_token_t old_tok = token_;
        const bool had_old = valid();
        const slc_gate_t new_gate = other.gate_;
        const slc_lease_token_t new_tok = other.token_;
        gate_ = new_gate;
        token_ = new_tok;
        other.gate_ = nullptr;
        other.token_ = 0u;
        if (had_old) {
            const slc_err_t rc = slc_gate_release(old_gate, old_tok);
            if (rc != SLC_OK) {
                if (rc != SLC_ERR_FORK_POISONED &&
                    gate_ == new_gate && token_ == new_tok) {
                    gate_ = old_gate;
                    token_ = old_tok;
                    other.gate_ = new_gate;
                    other.token_ = new_tok;
                }
                return from_raw_error(rc);
            }
        }
        return Status::ok();
    }

    slc_lease_token_t detach() noexcept {
        const slc_lease_token_t tok = token_;
        gate_ = nullptr;
        token_ = 0u;
        return tok;
    }

    [[nodiscard]] Status shrink(int64_t new_bytes) noexcept {
        if (!valid()) {
            return Error::invalid_arg;
        }
        return status_from_raw(slc_gate_shrink_lease(gate_, token_, new_bytes));
    }

    /// @SLUICE_1.5 atomic in-place lease resize keeping current lane class (SLC_LANE_KEEP).
    [[nodiscard]] Status try_resize(int64_t new_bytes) noexcept {
        if (!valid()) {
            return Error::invalid_arg;
        }
        return status_from_raw(
            slc_gate_try_resize_lease(gate_, token_, SLC_LANE_KEEP, new_bytes));
    }

    /// @SLUICE_1.5 atomic in-place lease resize with optional FAST<->SLOW migration.
    [[nodiscard]] Status try_resize(LaneClass new_cls, int64_t new_bytes) noexcept {
        if (!valid()) {
            return Error::invalid_arg;
        }
        return status_from_raw(slc_gate_try_resize_lease(
            gate_, token_, static_cast<slc_lane_class_t>(new_cls), new_bytes));
    }

private:
    constexpr Lease(slc_gate_t gate, slc_lease_token_t token) noexcept
        : gate_(gate), token_(token) {}

    slc_gate_t gate_ = nullptr;
    slc_lease_token_t token_ = 0u;
};

static_assert(sizeof(Lease) == 16u, "Lease must be 16 bytes");

/**
 * Discriminated outcome of ByteGate::acquire_async* (either granted Lease or pending OpHandle).
 */
class GateAcquireOutcome {
public:
    GateAcquireOutcome(const GateAcquireOutcome&) = delete;
    GateAcquireOutcome& operator=(const GateAcquireOutcome&) = delete;
    GateAcquireOutcome(GateAcquireOutcome&&) noexcept = default;
    GateAcquireOutcome& operator=(GateAcquireOutcome&&) noexcept = default;

    [[nodiscard]] static GateAcquireOutcome make_granted(Lease&& lease) noexcept {
        return GateAcquireOutcome(std::move(lease));
    }

    [[nodiscard]] static GateAcquireOutcome make_pending(OpHandle op) noexcept {
        return GateAcquireOutcome(op);
    }

    [[nodiscard]] bool is_granted() const noexcept { return granted_; }
    [[nodiscard]] bool is_pending() const noexcept { return !granted_; }

    [[nodiscard]] Lease take_lease() noexcept {
        assert(granted_ && "GateAcquireOutcome::take_lease called when pending");
        return std::move(lease_);
    }

    [[nodiscard]] Lease& lease() noexcept {
        assert(granted_ && "GateAcquireOutcome::lease called when pending");
        return lease_;
    }

    [[nodiscard]] const Lease& lease() const noexcept {
        assert(granted_ && "GateAcquireOutcome::lease called when pending");
        return lease_;
    }

    [[nodiscard]] OpHandle op() const noexcept {
        assert(!granted_ && "GateAcquireOutcome::op called when granted");
        return op_;
    }

private:
    explicit GateAcquireOutcome(Lease&& lease) noexcept
        : lease_(std::move(lease)), granted_(true) {}

    explicit GateAcquireOutcome(OpHandle op) noexcept
        : op_(op), granted_(false) {}

    Lease lease_{};
    OpHandle op_{};
    bool granted_ = false;
};

struct GateStats {
    uint32_t abi_version = 0u;
    int64_t total_bytes = 0;
    int64_t fast_reserve_bytes = 0;
    int64_t used_bytes = 0;
    uint64_t active_leases = 0u;
    uint64_t queued_fast = 0u;
    uint64_t queued_slow = 0u;
    uint64_t total_grants = 0u;
    uint64_t total_cancellations = 0u;
    uint64_t fast_skips_observed = 0u;
    int64_t used_slow_bytes = 0;
    int64_t queued_bytes = 0;
    uint64_t total_overloaded = 0u;
    uint64_t total_deadline_expired = 0u;
};

/**
 * 8-byte trivially copyable non-owning view of slc_gate_t exposing only callback-safe ops
 * (excludes Class A destroy/ownership and Class B acquire_sync; also excludes CompletionQueue wake_fn).
 * Caller MUST ensure the originating ByteGate outlives all GateRef views and any derived Lease.
 */
class GateRef {
public:
    using nothrow_complete_fn_t = void (*)(void* user_ctx, slc_err_t ec, slc_lease_token_t lease) noexcept;

    constexpr GateRef() noexcept = default;
    constexpr GateRef(std::nullptr_t) noexcept {}

    [[nodiscard]] static constexpr GateRef from_native(slc_gate_t h) noexcept {
        return GateRef(h);
    }

    [[nodiscard]] constexpr slc_gate_t native_handle() const noexcept { return handle_; }
    [[nodiscard]] constexpr bool valid() const noexcept { return handle_ != nullptr; }
    [[nodiscard]] constexpr explicit operator bool() const noexcept { return handle_ != nullptr; }

    /// @SLUICE_1.4 strictly zero-wait (try_lock), zero-allocation, zero-callback probe (Class C; forbidden in wake_fn).
    [[nodiscard]] Expected<Lease, Error> try_acquire(
        LaneClass cls,
        int64_t est_bytes,
        uint32_t ordinal = 0u,
        GroupRef group = {}) const noexcept {
        slc_lease_token_t tok = 0u;
        const slc_err_t rc = slc_gate_try_acquire(
            handle_,
            group.native_handle(),
            ordinal,
            static_cast<slc_lane_class_t>(cls),
            est_bytes,
            &tok);
        if (rc != SLC_OK) {
            return from_raw_error(rc);
        }
        return Lease::from_native(handle_, tok);
    }

    [[nodiscard]] Expected<slc_lease_token_t, Error> try_acquire_raw(
        LaneClass cls,
        int64_t est_bytes,
        uint32_t ordinal = 0u,
        GroupRef group = {}) const noexcept {
        slc_lease_token_t tok = 0u;
        const slc_err_t rc = slc_gate_try_acquire(
            handle_,
            group.native_handle(),
            ordinal,
            static_cast<slc_lane_class_t>(cls),
            est_bytes,
            &tok);
        if (rc != SLC_OK) {
            return from_raw_error(rc);
        }
        return tok;
    }

    [[nodiscard]] Expected<GateAcquireOutcome, Error> acquire_async(
        LaneClass cls,
        int64_t est_bytes,
        OpStorage& storage,
        nothrow_complete_fn_t cb,
        void* cb_ctx = nullptr,
        uint32_t ordinal = 0u,
        GroupRef group = {}) const noexcept {
        return acquire_async_raw(
            cls,
            est_bytes,
            storage,
            reinterpret_cast<slc_gate_complete_fn_t>(cb),
            cb_ctx,
            ordinal,
            group);
    }

    [[nodiscard]] Expected<GateAcquireOutcome, Error> acquire_async(
        LaneClass cls,
        int64_t est_bytes,
        CheckedOpStorage& storage,
        nothrow_complete_fn_t cb,
        void* cb_ctx = nullptr,
        uint32_t ordinal = 0u,
        GroupRef group = {}) const noexcept {
        return acquire_async_raw(
            cls,
            est_bytes,
            storage,
            reinterpret_cast<slc_gate_complete_fn_t>(cb),
            cb_ctx,
            ordinal,
            group);
    }

    /// Raw C callback entry: caller guarantees cb is noexcept.
    [[nodiscard]] Expected<GateAcquireOutcome, Error> acquire_async_raw(
        LaneClass cls,
        int64_t est_bytes,
        OpStorage& storage,
        slc_gate_complete_fn_t cb,
        void* cb_ctx = nullptr,
        uint32_t ordinal = 0u,
        GroupRef group = {}) const noexcept {
        const slc_gate_t h = handle_;
        slc_lease_token_t tok = 0u;
        slc_op_t op = nullptr;
        const slc_err_t rc = slc_gate_acquire_async(
            h,
            group.native_handle(),
            ordinal,
            static_cast<slc_lane_class_t>(cls),
            est_bytes,
            storage.raw(),
            cb,
            cb_ctx,
            &tok,
            &op);
        return finish_acquire_outcome(h, rc, tok, op);
    }

    [[nodiscard]] Expected<GateAcquireOutcome, Error> acquire_async_raw(
        LaneClass cls,
        int64_t est_bytes,
        CheckedOpStorage& storage,
        slc_gate_complete_fn_t cb,
        void* cb_ctx = nullptr,
        uint32_t ordinal = 0u,
        GroupRef group = {}) const noexcept {
        storage.debug_arm();
        auto res = acquire_async_raw(cls, est_bytes, storage.storage(), cb, cb_ctx, ordinal, group);
        if (!res.has_value() || res->is_granted()) {
            storage.debug_disarm();
        }
        return res;
    }

    [[nodiscard]] Expected<GateAcquireOutcome, Error> acquire_async_ex(
        LaneClass cls,
        int64_t est_bytes,
        const OpAttrs& attrs,
        OpStorage& storage,
        void* cq_user_ctx = nullptr,
        uint32_t ordinal = 0u,
        GroupRef group = {}) const noexcept {
        slc_op_attrs_t raw_attrs{};
        const Status st = attrs.to_raw(raw_attrs);
        if (!st) {
            return st.error();
        }
        const slc_gate_t h = handle_;
        slc_lease_token_t tok = 0u;
        slc_op_t op = nullptr;
        const slc_err_t rc = slc_gate_acquire_async_ex(
            h,
            group.native_handle(),
            ordinal,
            static_cast<slc_lane_class_t>(cls),
            est_bytes,
            &raw_attrs,
            storage.raw(),
            nullptr,
            cq_user_ctx,
            &tok,
            &op);
        return finish_acquire_outcome(h, rc, tok, op);
    }

    [[nodiscard]] Expected<GateAcquireOutcome, Error> acquire_async_ex(
        LaneClass cls,
        int64_t est_bytes,
        const OpAttrs& attrs,
        CheckedOpStorage& storage,
        void* cq_user_ctx = nullptr,
        uint32_t ordinal = 0u,
        GroupRef group = {}) const noexcept {
        slc_op_attrs_t raw_attrs{};
        const Status st = attrs.to_raw(raw_attrs);
        if (!st) {
            return st.error();
        }
        const slc_gate_t h = handle_;
        storage.debug_arm();
        slc_lease_token_t tok = 0u;
        slc_op_t op = nullptr;
        const slc_err_t rc = slc_gate_acquire_async_ex(
            h,
            group.native_handle(),
            ordinal,
            static_cast<slc_lane_class_t>(cls),
            est_bytes,
            &raw_attrs,
            storage.raw(),
            nullptr,
            cq_user_ctx,
            &tok,
            &op);
        if (rc != SLC_PENDING) {
            storage.debug_disarm();
        }
        return finish_acquire_outcome(h, rc, tok, op);
    }

    [[nodiscard]] Expected<GateAcquireOutcome, Error> acquire_async_ex_cb(
        LaneClass cls,
        int64_t est_bytes,
        const OpAttrs& attrs,
        OpStorage& storage,
        nothrow_complete_fn_t cb,
        void* cb_ctx = nullptr,
        uint32_t ordinal = 0u,
        GroupRef group = {}) const noexcept {
        return acquire_async_ex_cb_raw(
            cls,
            est_bytes,
            attrs,
            storage,
            reinterpret_cast<slc_gate_complete_fn_t>(cb),
            cb_ctx,
            ordinal,
            group);
    }

    [[nodiscard]] Expected<GateAcquireOutcome, Error> acquire_async_ex_cb(
        LaneClass cls,
        int64_t est_bytes,
        const OpAttrs& attrs,
        CheckedOpStorage& storage,
        nothrow_complete_fn_t cb,
        void* cb_ctx = nullptr,
        uint32_t ordinal = 0u,
        GroupRef group = {}) const noexcept {
        return acquire_async_ex_cb_raw(
            cls,
            est_bytes,
            attrs,
            storage,
            reinterpret_cast<slc_gate_complete_fn_t>(cb),
            cb_ctx,
            ordinal,
            group);
    }

    /// Raw C callback entry: caller guarantees cb is noexcept.
    [[nodiscard]] Expected<GateAcquireOutcome, Error> acquire_async_ex_cb_raw(
        LaneClass cls,
        int64_t est_bytes,
        const OpAttrs& attrs,
        OpStorage& storage,
        slc_gate_complete_fn_t cb,
        void* cb_ctx = nullptr,
        uint32_t ordinal = 0u,
        GroupRef group = {}) const noexcept {
        slc_op_attrs_t raw_attrs{};
        const Status st = attrs.to_raw(raw_attrs);
        if (!st) {
            return st.error();
        }
        const slc_gate_t h = handle_;
        slc_lease_token_t tok = 0u;
        slc_op_t op = nullptr;
        const slc_err_t rc = slc_gate_acquire_async_ex(
            h,
            group.native_handle(),
            ordinal,
            static_cast<slc_lane_class_t>(cls),
            est_bytes,
            &raw_attrs,
            storage.raw(),
            cb,
            cb_ctx,
            &tok,
            &op);
        return finish_acquire_outcome(h, rc, tok, op);
    }

    [[nodiscard]] Expected<GateAcquireOutcome, Error> acquire_async_ex_cb_raw(
        LaneClass cls,
        int64_t est_bytes,
        const OpAttrs& attrs,
        CheckedOpStorage& storage,
        slc_gate_complete_fn_t cb,
        void* cb_ctx = nullptr,
        uint32_t ordinal = 0u,
        GroupRef group = {}) const noexcept {
        slc_op_attrs_t raw_attrs{};
        const Status st = attrs.to_raw(raw_attrs);
        if (!st) {
            return st.error();
        }
        const slc_gate_t h = handle_;
        storage.debug_arm();
        slc_lease_token_t tok = 0u;
        slc_op_t op = nullptr;
        const slc_err_t rc = slc_gate_acquire_async_ex(
            h,
            group.native_handle(),
            ordinal,
            static_cast<slc_lane_class_t>(cls),
            est_bytes,
            &raw_attrs,
            storage.raw(),
            cb,
            cb_ctx,
            &tok,
            &op);
        if (rc != SLC_PENDING) {
            storage.debug_disarm();
        }
        return finish_acquire_outcome(h, rc, tok, op);
    }

    [[nodiscard]] Status release_raw(slc_lease_token_t lease) const noexcept {
        return status_from_raw(slc_gate_release(handle_, lease));
    }

    [[nodiscard]] Status shrink_lease_raw(slc_lease_token_t lease, int64_t new_bytes) const noexcept {
        return status_from_raw(slc_gate_shrink_lease(handle_, lease, new_bytes));
    }

    /// @SLUICE_1.5 atomic in-place lease resize keeping current lane class (SLC_LANE_KEEP).
    [[nodiscard]] Status try_resize_lease_raw(
        slc_lease_token_t lease, int64_t new_bytes) const noexcept {
        return status_from_raw(
            slc_gate_try_resize_lease(handle_, lease, SLC_LANE_KEEP, new_bytes));
    }

    /// @SLUICE_1.5 atomic in-place lease resize with explicit lane class.
    [[nodiscard]] Status try_resize_lease_raw(
        slc_lease_token_t lease, LaneClass new_cls, int64_t new_bytes) const noexcept {
        return status_from_raw(slc_gate_try_resize_lease(
            handle_, lease, static_cast<slc_lane_class_t>(new_cls), new_bytes));
    }

    /// @SLUICE_1.5 dynamic runtime ByteGate budget reconfiguration.
    [[nodiscard]] Status set_budget(
        int64_t new_total_bytes, int64_t new_fast_reserve_bytes) const noexcept {
        return status_from_raw(
            slc_gate_set_budget(handle_, new_total_bytes, new_fast_reserve_bytes));
    }

#if defined(SLC_ABI_VERSION_1_10)
    /// @SLUICE_1.10 batched lease release under a single lock acquisition (preserves exact prefix count on partial error).
    [[nodiscard]] Status release_batch(Span<const slc_lease_token_t> leases,
                                       std::size_t& out_released) const noexcept {
        out_released = 0u;
        return status_from_raw(
            slc_gate_release_batch(handle_, leases.data(), leases.size(), &out_released));
    }

    /// @SLUICE_1.10 convenience overload of `release_batch(leases, out_released)`.
    /// @warning On partial failure, returns only the `Error` without the released prefix count;
    ///          use the two-argument overload when reclaiming unsubmitted tail leases.
    [[nodiscard]] Expected<std::size_t, Error> release_batch(
        Span<const slc_lease_token_t> leases) const noexcept {
        std::size_t released = 0u;
        const Status st = release_batch(leases, released);
        if (!st) {
            return st.error();
        }
        return released;
    }
#endif

    [[nodiscard]] Expected<GateStats, Error> stats() const noexcept {
        slc_gate_stats_t raw{};
        raw.struct_size = static_cast<uint32_t>(sizeof(raw));
        raw.abi_version = SLC_GATE_STATS_ABI_VERSION;
        const slc_err_t rc = slc_gate_get_stats(handle_, &raw);
        if (rc != SLC_OK) {
            return from_raw_error(rc);
        }
        GateStats out{};
        out.abi_version = raw.abi_version;
        out.total_bytes = raw.total_bytes;
        out.fast_reserve_bytes = raw.fast_reserve_bytes;
        out.used_bytes = raw.used_bytes;
        out.active_leases = raw.active_leases;
        out.queued_fast = raw.queued_fast;
        out.queued_slow = raw.queued_slow;
        out.total_grants = raw.total_grants;
        out.total_cancellations = raw.total_cancellations;
        out.fast_skips_observed = raw.fast_skips_observed;
        out.used_slow_bytes = raw.used_slow_bytes;
        out.queued_bytes = raw.queued_bytes;
        out.total_overloaded = raw.total_overloaded;
        out.total_deadline_expired = raw.total_deadline_expired;
        return out;
    }

    [[nodiscard]] Expected<LatencyHist, Error> wait_latency() const noexcept {
        LatencyHist hist{};
        const slc_err_t rc = slc_gate_get_latency(handle_, hist.raw());
        if (rc != SLC_OK) {
            return from_raw_error(rc);
        }
        return hist;
    }

private:
    constexpr explicit GateRef(slc_gate_t h) noexcept : handle_(h) {}

    [[nodiscard]] static Expected<GateAcquireOutcome, Error> finish_acquire_outcome(
        slc_gate_t h, slc_err_t rc, slc_lease_token_t tok, slc_op_t op) noexcept {
        if (rc == SLC_OK) {
            return GateAcquireOutcome::make_granted(Lease::from_native(h, tok));
        }
        if (rc == SLC_PENDING) {
            return GateAcquireOutcome::make_pending(OpHandle::from_native(op));
        }
        return from_raw_error(rc);
    }

    slc_gate_t handle_ = nullptr;
};

[[nodiscard]] constexpr bool operator==(GateRef lhs, GateRef rhs) noexcept {
    return lhs.native_handle() == rhs.native_handle();
}

[[nodiscard]] constexpr bool operator!=(GateRef lhs, GateRef rhs) noexcept {
    return !(lhs == rhs);
}

static_assert(sizeof(GateRef) == sizeof(slc_gate_t), "GateRef must be pointer-sized");
static_assert(std::is_trivially_copyable_v<GateRef>, "GateRef must be trivially copyable");

/**
 * RAII owner for slc_gate_t (requires C exclusive-ownership and non-callback thread on destroy).
 */
class ByteGate {
public:
    using nothrow_complete_fn_t = GateRef::nothrow_complete_fn_t;

    ByteGate() noexcept = default;
    ByteGate(const ByteGate&) = delete;
    ByteGate& operator=(const ByteGate&) = delete;

    ByteGate(ByteGate&& other) noexcept : handle_(other.handle_) {
        other.handle_ = nullptr;
    }

    ByteGate& operator=(ByteGate&& other) noexcept {
        if (this != &other) {
            if (handle_ != nullptr) {
                const slc_err_t rc = slc_gate_destroy(handle_);
                if (rc != SLC_OK && rc != SLC_ERR_FORK_POISONED) {
                    detail::fatal_dtor_error("ByteGate::operator=", from_raw_error(rc));
                }
                handle_ = nullptr;
            }
            handle_ = other.handle_;
            other.handle_ = nullptr;
        }
        return *this;
    }

    ~ByteGate() noexcept {
        if (handle_ != nullptr) {
            const slc_err_t rc = slc_gate_destroy(handle_);
            if (rc != SLC_OK && rc != SLC_ERR_FORK_POISONED) {
                detail::fatal_dtor_error("ByteGate", from_raw_error(rc));
            }
            handle_ = nullptr;
        }
    }

    [[nodiscard]] static Expected<ByteGate, Error> create(
        Engine& eng,
        int64_t total_bytes,
        int64_t fast_reserve_bytes,
        bool clamp_oversized = true) noexcept {
        slc_gate_t h = nullptr;
        const slc_err_t rc = slc_gate_create(
            eng.native_handle(), total_bytes, fast_reserve_bytes, clamp_oversized, &h);
        if (rc != SLC_OK) {
            return from_raw_error(rc);
        }
        return ByteGate(h);
    }

    [[nodiscard]] static Expected<ByteGate, Error> create_ex(
        Engine& eng, const GateConfig& cfg) noexcept {
        slc_gate_options_t raw_opts{};
        const Status st = cfg.to_raw(raw_opts);
        if (!st) {
            return st.error();
        }
        slc_gate_t h = nullptr;
        const slc_err_t rc = slc_gate_create_ex(eng.native_handle(), &raw_opts, &h);
        if (rc != SLC_OK) {
            return from_raw_error(rc);
        }
        return ByteGate(h);
    }

    [[nodiscard]] static ByteGate from_native(slc_gate_t h) noexcept {
        return ByteGate(h);
    }

    [[nodiscard]] Expected<Lease, Error> acquire_sync(
        LaneClass cls,
        int64_t est_bytes,
        uint32_t ordinal = 0u,
        GroupRef group = {}) noexcept {
        slc_lease_token_t tok = 0u;
        const slc_err_t rc = slc_gate_acquire_sync(
            handle_,
            group.native_handle(),
            ordinal,
            static_cast<slc_lane_class_t>(cls),
            est_bytes,
            &tok);
        if (rc != SLC_OK) {
            return from_raw_error(rc);
        }
        return Lease::from_native(handle_, tok);
    }

    /// @SLUICE_1.4 strictly zero-wait (try_lock), zero-allocation, zero-callback probe.
    [[nodiscard]] Expected<Lease, Error> try_acquire(
        LaneClass cls,
        int64_t est_bytes,
        uint32_t ordinal = 0u,
        GroupRef group = {}) const noexcept {
        return ref().try_acquire(cls, est_bytes, ordinal, group);
    }

    [[nodiscard]] Expected<slc_lease_token_t, Error> try_acquire_raw(
        LaneClass cls,
        int64_t est_bytes,
        uint32_t ordinal = 0u,
        GroupRef group = {}) const noexcept {
        return ref().try_acquire_raw(cls, est_bytes, ordinal, group);
    }

    [[nodiscard]] Expected<GateAcquireOutcome, Error> acquire_async(
        LaneClass cls,
        int64_t est_bytes,
        OpStorage& storage,
        nothrow_complete_fn_t cb,
        void* cb_ctx = nullptr,
        uint32_t ordinal = 0u,
        GroupRef group = {}) noexcept {
        return ref().acquire_async(cls, est_bytes, storage, cb, cb_ctx, ordinal, group);
    }

    [[nodiscard]] Expected<GateAcquireOutcome, Error> acquire_async(
        LaneClass cls,
        int64_t est_bytes,
        CheckedOpStorage& storage,
        nothrow_complete_fn_t cb,
        void* cb_ctx = nullptr,
        uint32_t ordinal = 0u,
        GroupRef group = {}) noexcept {
        return ref().acquire_async(cls, est_bytes, storage, cb, cb_ctx, ordinal, group);
    }

    /// Raw C callback entry: caller guarantees cb is noexcept.
    [[nodiscard]] Expected<GateAcquireOutcome, Error> acquire_async_raw(
        LaneClass cls,
        int64_t est_bytes,
        OpStorage& storage,
        slc_gate_complete_fn_t cb,
        void* cb_ctx = nullptr,
        uint32_t ordinal = 0u,
        GroupRef group = {}) noexcept {
        return ref().acquire_async_raw(cls, est_bytes, storage, cb, cb_ctx, ordinal, group);
    }

    [[nodiscard]] Expected<GateAcquireOutcome, Error> acquire_async_raw(
        LaneClass cls,
        int64_t est_bytes,
        CheckedOpStorage& storage,
        slc_gate_complete_fn_t cb,
        void* cb_ctx = nullptr,
        uint32_t ordinal = 0u,
        GroupRef group = {}) noexcept {
        return ref().acquire_async_raw(cls, est_bytes, storage, cb, cb_ctx, ordinal, group);
    }

    [[nodiscard]] Expected<GateAcquireOutcome, Error> acquire_async_ex(
        LaneClass cls,
        int64_t est_bytes,
        const OpAttrs& attrs,
        OpStorage& storage,
        void* cq_user_ctx = nullptr,
        uint32_t ordinal = 0u,
        GroupRef group = {}) noexcept {
        return ref().acquire_async_ex(cls, est_bytes, attrs, storage, cq_user_ctx, ordinal, group);
    }

    [[nodiscard]] Expected<GateAcquireOutcome, Error> acquire_async_ex(
        LaneClass cls,
        int64_t est_bytes,
        const OpAttrs& attrs,
        CheckedOpStorage& storage,
        void* cq_user_ctx = nullptr,
        uint32_t ordinal = 0u,
        GroupRef group = {}) noexcept {
        return ref().acquire_async_ex(cls, est_bytes, attrs, storage, cq_user_ctx, ordinal, group);
    }

    [[nodiscard]] Expected<GateAcquireOutcome, Error> acquire_async_ex_cb(
        LaneClass cls,
        int64_t est_bytes,
        const OpAttrs& attrs,
        OpStorage& storage,
        nothrow_complete_fn_t cb,
        void* cb_ctx = nullptr,
        uint32_t ordinal = 0u,
        GroupRef group = {}) noexcept {
        return ref().acquire_async_ex_cb(cls, est_bytes, attrs, storage, cb, cb_ctx, ordinal, group);
    }

    [[nodiscard]] Expected<GateAcquireOutcome, Error> acquire_async_ex_cb(
        LaneClass cls,
        int64_t est_bytes,
        const OpAttrs& attrs,
        CheckedOpStorage& storage,
        nothrow_complete_fn_t cb,
        void* cb_ctx = nullptr,
        uint32_t ordinal = 0u,
        GroupRef group = {}) noexcept {
        return ref().acquire_async_ex_cb(cls, est_bytes, attrs, storage, cb, cb_ctx, ordinal, group);
    }

    /// Raw C callback entry: caller guarantees cb is noexcept.
    [[nodiscard]] Expected<GateAcquireOutcome, Error> acquire_async_ex_cb_raw(
        LaneClass cls,
        int64_t est_bytes,
        const OpAttrs& attrs,
        OpStorage& storage,
        slc_gate_complete_fn_t cb,
        void* cb_ctx = nullptr,
        uint32_t ordinal = 0u,
        GroupRef group = {}) noexcept {
        return ref().acquire_async_ex_cb_raw(cls, est_bytes, attrs, storage, cb, cb_ctx, ordinal, group);
    }

    [[nodiscard]] Expected<GateAcquireOutcome, Error> acquire_async_ex_cb_raw(
        LaneClass cls,
        int64_t est_bytes,
        const OpAttrs& attrs,
        CheckedOpStorage& storage,
        slc_gate_complete_fn_t cb,
        void* cb_ctx = nullptr,
        uint32_t ordinal = 0u,
        GroupRef group = {}) noexcept {
        return ref().acquire_async_ex_cb_raw(cls, est_bytes, attrs, storage, cb, cb_ctx, ordinal, group);
    }

    [[nodiscard]] Status release_raw(slc_lease_token_t lease) noexcept {
        return ref().release_raw(lease);
    }

    [[nodiscard]] Status shrink_lease_raw(slc_lease_token_t lease, int64_t new_bytes) noexcept {
        return ref().shrink_lease_raw(lease, new_bytes);
    }

    /// @SLUICE_1.5 atomic in-place lease resize keeping current lane class (SLC_LANE_KEEP).
    [[nodiscard]] Status try_resize_lease_raw(
        slc_lease_token_t lease, int64_t new_bytes) noexcept {
        return ref().try_resize_lease_raw(lease, new_bytes);
    }

    /// @SLUICE_1.5 atomic in-place lease resize with explicit lane class.
    [[nodiscard]] Status try_resize_lease_raw(
        slc_lease_token_t lease, LaneClass new_cls, int64_t new_bytes) noexcept {
        return ref().try_resize_lease_raw(lease, new_cls, new_bytes);
    }

    /// @SLUICE_1.5 dynamic runtime ByteGate budget reconfiguration.
    [[nodiscard]] Status set_budget(
        int64_t new_total_bytes, int64_t new_fast_reserve_bytes) noexcept {
        return ref().set_budget(new_total_bytes, new_fast_reserve_bytes);
    }

#if defined(SLC_ABI_VERSION_1_10)
    /// @SLUICE_1.10 batched lease release under a single lock acquisition.
    [[nodiscard]] Status release_batch(Span<const slc_lease_token_t> leases,
                                       std::size_t& out_released) noexcept {
        return ref().release_batch(leases, out_released);
    }

    [[nodiscard]] Expected<std::size_t, Error> release_batch(
        Span<const slc_lease_token_t> leases) noexcept {
        return ref().release_batch(leases);
    }
#endif

    [[nodiscard]] Expected<GateStats, Error> stats() const noexcept {
        return ref().stats();
    }

    [[nodiscard]] Expected<LatencyHist, Error> wait_latency() const noexcept {
        return ref().wait_latency();
    }

    [[nodiscard]] Status close() noexcept {
        if (handle_ == nullptr) {
            return Status::ok();
        }
        const slc_err_t rc = slc_gate_destroy(handle_);
        if (rc == SLC_OK) {
            handle_ = nullptr;
        }
        return status_from_raw(rc);
    }

    /// Replaces the owned handle; on failure, preserves ownership of both handles.
    [[nodiscard]] Status replace(ByteGate&& other) noexcept {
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

    /// Returns a non-owning callback-safe GateRef.
    /// Caller MUST first bind and retain the factory Expected<ByteGate, Error> or moved-out
    /// ByteGate owner in a named variable before calling ref(), and keep the owner alive across
    /// all derived GateRef/Lease lifetimes (e.g. `ByteGate::create(...)->ref()` is a temporary
    /// dangling anti-pattern: Expected::operator-> yields an lvalue whose temporary owner
    /// is destroyed at the semicolon).
    [[nodiscard]] GateRef ref() const & noexcept { return GateRef::from_native(handle_); }
    GateRef ref() const && = delete;

    [[nodiscard]] operator GateRef() const & noexcept { return ref(); }
    operator GateRef() const && = delete;

    [[nodiscard]] bool valid() const noexcept { return handle_ != nullptr; }
    [[nodiscard]] explicit operator bool() const noexcept { return handle_ != nullptr; }
    [[nodiscard]] slc_gate_t native_handle() const noexcept { return handle_; }

    slc_gate_t release() noexcept {
        const slc_gate_t tmp = handle_;
        handle_ = nullptr;
        return tmp;
    }

private:
    explicit ByteGate(slc_gate_t h) noexcept : handle_(h) {}

    slc_gate_t handle_ = nullptr;
};

static_assert(sizeof(ByteGate) == sizeof(slc_gate_t), "ByteGate must be pointer-sized");

} // namespace cxx
} // namespace sluice

#endif // SLUICE_CXX_GATE_HPP
