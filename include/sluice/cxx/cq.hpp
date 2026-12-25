#ifndef SLUICE_CXX_CQ_HPP
#define SLUICE_CXX_CQ_HPP

#include <sluice/cxx/config.hpp>
#include <sluice/cxx/gate.hpp>
#include <sluice/cxx/lane.hpp>

#include <atomic>
#include <cassert>
#include <cstddef>
#include <cstdint>
#include <type_traits>
#include <utility>

namespace sluice {
namespace cxx {

class CompletionQueue;
class TaskGroup;
class OrderedCommitter;

/**
 * Non-movable pinned inline node (invariant 48B across Debug and Release) for CQ notifications and user posts.
 * Per C contract, once its event is drained from the CQ, the node is idle and directly reusable.
 */
class CqNode {
public:
    CqNode() noexcept {
        const slc_err_t rc = slc_cq_node_init(&raw_, sizeof(raw_));
        assert(rc == SLC_OK && "slc_cq_node_init failed");
        (void)rc;
    }

    CqNode(const CqNode&) = delete;
    CqNode& operator=(const CqNode&) = delete;
    CqNode(CqNode&&) = delete;
    CqNode& operator=(CqNode&&) = delete;
    ~CqNode() noexcept = default;

    [[nodiscard]] slc_cq_node_t* raw() noexcept { return &raw_; }
    [[nodiscard]] const slc_cq_node_t* raw() const noexcept { return &raw_; }

private:
    slc_cq_node_t raw_{};
};

static_assert(sizeof(CqNode) == 48u, "CqNode must always be 48 bytes");
static_assert(alignof(CqNode) == 8u, "CqNode must be 8-byte aligned");

/**
 * Separate checked CqNode wrapper with invariant layout across Debug and Release.
 * Caller identifies the retired node via user_ctx/user_tag after drain() and invokes mark_retired().
 */
class CheckedCqNode {
public:
    CheckedCqNode() noexcept = default;
    CheckedCqNode(const CheckedCqNode&) = delete;
    CheckedCqNode& operator=(const CheckedCqNode&) = delete;
    CheckedCqNode(CheckedCqNode&&) = delete;
    CheckedCqNode& operator=(CheckedCqNode&&) = delete;

    ~CheckedCqNode() noexcept {
        if (in_flight_.load(std::memory_order_acquire) != 0u) {
            detail::fatal_dtor_error("CheckedCqNode", Error::busy);
        }
    }

    void mark_retired() noexcept {
        in_flight_.store(0u, std::memory_order_release);
    }

    [[nodiscard]] bool is_in_flight() const noexcept {
        return in_flight_.load(std::memory_order_acquire) != 0u;
    }

    [[nodiscard]] CqNode& node() noexcept { return node_; }
    [[nodiscard]] const CqNode& node() const noexcept { return node_; }
    [[nodiscard]] slc_cq_node_t* raw() noexcept { return node_.raw(); }
    [[nodiscard]] const slc_cq_node_t* raw() const noexcept { return node_.raw(); }

private:
    friend class CompletionQueue;
    friend class TaskGroup;
    friend class OrderedCommitter;

    void debug_arm() noexcept {
        const uint8_t prev = in_flight_.exchange(1u, std::memory_order_acq_rel);
        assert(prev == 0u && "CheckedCqNode reused while still in-flight");
        if (prev != 0u) {
            detail::fatal_dtor_error("CheckedCqNode::reuse", Error::busy);
        }
    }

    void debug_disarm() noexcept {
        in_flight_.store(0u, std::memory_order_release);
    }

    CqNode node_{};
    std::atomic<uint8_t> in_flight_{0u};
};

/**
 * 40-byte standard-layout move-only CompletionQueue event wrapper enforcing single-consumer
 * one-shot lease ownership (move clears source raw_.lease; copyable records stay on slc_cq_event_t / drain_raw).
 */
class CqEvent {
public:
    constexpr CqEvent() noexcept = default;

    [[nodiscard]] static constexpr CqEvent adopt_raw(slc_cq_event_t& raw) noexcept {
        CqEvent ev(raw);
        raw.lease = 0u;
        return ev;
    }

    CqEvent(const CqEvent&) = delete;
    CqEvent& operator=(const CqEvent&) = delete;

    constexpr CqEvent(CqEvent&& other) noexcept : raw_(other.raw_) {
        other.raw_.lease = 0u;
    }

    constexpr CqEvent& operator=(CqEvent&& other) noexcept {
        if (this != &other) {
            raw_ = other.raw_;
            other.raw_.lease = 0u;
        }
        return *this;
    }

    ~CqEvent() noexcept = default;

    [[nodiscard]] constexpr CqEventKind kind() const noexcept {
        return static_cast<CqEventKind>(raw_.kind);
    }

    [[nodiscard]] constexpr bool ok() const noexcept { return raw_.op_ec == SLC_OK; }

    [[nodiscard]] constexpr Status op_status() const noexcept {
        return status_from_raw(raw_.op_ec);
    }

    [[nodiscard]] constexpr slc_err_t raw_op_ec() const noexcept { return raw_.op_ec; }

    [[nodiscard]] constexpr Status leaf_status() const noexcept {
        if (raw_.kind == SLC_CQ_EVENT_LANE_PERMIT) {
            return Status::ok();
        }
        return status_from_raw(raw_.leaf_rc);
    }

    /// Raw leaf_rc field from slc_cq_event_t. Note: for CqEventKind::lane_permit,
    /// this field carries the low 32 bits of permit_ctx rather than a leaf error code;
    /// use leaf_status() (which returns Status::ok() for lane_permit) or extract_permit*().
    [[nodiscard]] constexpr slc_err_t raw_leaf_rc() const noexcept { return raw_.leaf_rc; }

    [[nodiscard]] constexpr bool has_lease() const noexcept {
        return raw_.kind == SLC_CQ_EVENT_GATE && raw_.op_ec == SLC_OK && raw_.lease != 0u;
    }

    [[nodiscard]] constexpr slc_lease_token_t raw_lease() const noexcept { return raw_.lease; }

    /// Transfers lease ownership once. Caller MUST pass the originating ByteGate (not runtime-checked
    /// because slc_cq_event_t does not store the source gate) and must dispose unconsumed leases
    /// before overwriting this CqEvent / reusing the Span<CqEvent> buffer.
    [[nodiscard]] Lease take_lease(slc_gate_t gate) noexcept {
        if (raw_.kind != SLC_CQ_EVENT_GATE || raw_.op_ec != SLC_OK ||
            raw_.lease == 0u || gate == nullptr) {
            return Lease{};
        }
        const slc_lease_token_t tok = raw_.lease;
        raw_.lease = 0u;
        return Lease::from_native(gate, tok);
    }

    [[nodiscard]] Lease take_lease(ByteGate& gate) noexcept {
        return take_lease(gate.native_handle());
    }

    /// Transfers lease ownership once. Empty GateRef does NOT clear raw_.lease.
    /// Non-empty GateRef MUST refer to the originating ByteGate (not runtime-checked
    /// because slc_cq_event_t does not store gate identity), and that ByteGate MUST
    /// outlive the returned Lease.
    [[nodiscard]] Lease take_lease(GateRef gate) noexcept {
        return take_lease(gate.native_handle());
    }

    [[nodiscard]] constexpr bool has_permit() const noexcept {
        return raw_.kind == SLC_CQ_EVENT_LANE_PERMIT && raw_.op_ec == SLC_OK && raw_.lease != 0u;
    }

    /// Repeatable, non-consuming, non-authenticating C99 decoder (0 exported symbols).
    [[nodiscard]] Status extract_permit_raw(slc_lane_permit_t& out) const noexcept {
        return status_from_raw(slc_cq_event_extract_permit(&raw_, &out));
    }

    /// Untyped permit extraction (no type cast). Does NOT clear raw_.lease on failure.
    [[nodiscard]] PermitGuard take_permit(slc_lane_t lane) noexcept {
        if (lane == nullptr || !has_permit()) {
            return PermitGuard{};
        }
        slc_lane_permit_t p{};
        if (slc_cq_event_extract_permit(&raw_, &p) != SLC_OK) {
            return PermitGuard{};
        }
        raw_.lease = 0u;
        return PermitGuard::from_native(lane, p);
    }

    [[nodiscard]] PermitGuard take_permit(TokenResourceLane& lane) noexcept {
        return take_permit(lane.native_handle());
    }

    [[nodiscard]] PermitGuard take_permit(const TokenResourceLane& lane) noexcept {
        return take_permit(lane.native_handle());
    }

    PermitGuard take_permit(const TokenResourceLane&&) = delete;

    [[nodiscard]] PermitGuard take_permit(TokenLaneRef lane) noexcept {
        return take_permit(lane.native_handle());
    }

    /// UNCHECKED typed permit extraction: slc_cq_event_t carries neither source slc_lane_t nor
    /// runtime type_tag; caller MUST route by user_ctx()/user_tag() to the originating lane.
    /// Rejects null lane, non-permit/error/consumed events, or null/misaligned permit_ctx
    /// WITHOUT clearing raw_.lease.
    template <typename PermitT>
    [[nodiscard]] TypedPermitGuard<PermitT> take_permit_unchecked(
        TypedTokenLaneRef<PermitT> lane) noexcept {
        const slc_lane_t h = lane.native_handle();
        if (h == nullptr || !has_permit()) {
            return TypedPermitGuard<PermitT>{};
        }
        slc_lane_permit_t p{};
        if (slc_cq_event_extract_permit(&raw_, &p) != SLC_OK) {
            return TypedPermitGuard<PermitT>{};
        }
        if (permit_cast_unchecked<PermitT>(p.permit_ctx) == nullptr) {
            return TypedPermitGuard<PermitT>{};
        }
        raw_.lease = 0u;
        return TypedPermitGuard<PermitT>::adopt_native_unchecked(h, p);
    }

    template <typename PermitT>
    [[nodiscard]] TypedPermitGuard<PermitT> take_permit_unchecked(
        TypedTokenResourceLane<PermitT>& lane) noexcept {
        return take_permit_unchecked(lane.ref());
    }

    template <typename PermitT>
    [[nodiscard]] TypedPermitGuard<PermitT> take_permit_unchecked(
        const TypedTokenResourceLane<PermitT>& lane) noexcept {
        return take_permit_unchecked(lane.ref());
    }

    template <typename PermitT>
    TypedPermitGuard<PermitT> take_permit_unchecked(
        const TypedTokenResourceLane<PermitT>&&) = delete;

    [[nodiscard]] constexpr void* user_ctx() const noexcept { return raw_.user_ctx; }

    template <typename T>
    [[nodiscard]] constexpr T* user_ctx_as() const noexcept {
        return static_cast<T*>(raw_.user_ctx);
    }

    [[nodiscard]] constexpr uint64_t user_tag() const noexcept { return raw_.user_tag; }

    [[nodiscard]] constexpr const slc_cq_event_t& raw() const noexcept { return raw_; }
    [[nodiscard]] constexpr slc_cq_event_t& raw() noexcept { return raw_; }

private:
    friend class CompletionQueue;

    constexpr explicit CqEvent(const slc_cq_event_t& ev) noexcept : raw_(ev) {}

    slc_cq_event_t raw_{};
};

static_assert(sizeof(CqEvent) == 40u, "CqEvent must be 40 bytes");
static_assert(alignof(CqEvent) == alignof(slc_cq_event_t),
              "CqEvent alignment must match slc_cq_event_t");
static_assert(std::is_standard_layout_v<CqEvent>, "CqEvent must be standard layout");
static_assert(!std::is_copy_constructible_v<CqEvent>, "CqEvent must be move-only");
static_assert(!std::is_copy_assignable_v<CqEvent>, "CqEvent must be move-only");
static_assert(std::is_nothrow_move_constructible_v<CqEvent>, "CqEvent must be nothrow movable");
static_assert(std::is_nothrow_move_assignable_v<CqEvent>, "CqEvent must be nothrow movable");
static_assert(std::is_trivially_destructible_v<CqEvent>, "CqEvent must be trivially destructible");

struct CqDrainResult {
    Span<CqEvent> events{};
    CqDrainFlags flags = CqDrainFlags::none;

    [[nodiscard]] constexpr bool empty() const noexcept { return events.empty(); }
    [[nodiscard]] constexpr std::size_t size() const noexcept { return events.size(); }
    [[nodiscard]] constexpr bool has_more() const noexcept {
        return has_flag(flags, CqDrainFlags::more);
    }
    [[nodiscard]] constexpr bool transient_empty() const noexcept {
        return has_flag(flags, CqDrainFlags::transient_empty);
    }
};

struct CqRawDrainResult {
    Span<slc_cq_event_t> events{};
    CqDrainFlags flags = CqDrainFlags::none;

    [[nodiscard]] constexpr bool empty() const noexcept { return events.empty(); }
    [[nodiscard]] constexpr std::size_t size() const noexcept { return events.size(); }
    [[nodiscard]] constexpr bool has_more() const noexcept {
        return has_flag(flags, CqDrainFlags::more);
    }
    [[nodiscard]] constexpr bool transient_empty() const noexcept {
        return has_flag(flags, CqDrainFlags::transient_empty);
    }
};

struct CqDrainDestroyResult {
    std::size_t drained_events = 0u;
    std::size_t unconsumed_resource_events = 0u;
    Status status = Status::ok();
};

/**
 * RAII owner for slc_cq_t (SLUICE_1.3), separating close() from destroy().
 * Destroy requires C exclusive-ownership and non-callback thread preconditions.
 */
class CompletionQueue {
public:
    CompletionQueue() noexcept = default;
    CompletionQueue(const CompletionQueue&) = delete;
    CompletionQueue& operator=(const CompletionQueue&) = delete;

    CompletionQueue(CompletionQueue&& other) noexcept : handle_(other.handle_) {
        other.handle_ = nullptr;
    }

    CompletionQueue& operator=(CompletionQueue&& other) noexcept {
        if (this != &other) {
            if (handle_ != nullptr) {
                const slc_err_t rc = slc_cq_destroy(handle_);
                if (rc != SLC_OK && rc != SLC_ERR_FORK_POISONED) {
                    detail::fatal_dtor_error("CompletionQueue::operator=", from_raw_error(rc));
                }
                handle_ = nullptr;
            }
            handle_ = other.handle_;
            other.handle_ = nullptr;
        }
        return *this;
    }

    ~CompletionQueue() noexcept {
        if (handle_ != nullptr) {
            const slc_err_t rc = slc_cq_destroy(handle_);
            if (rc != SLC_OK && rc != SLC_ERR_FORK_POISONED) {
                detail::fatal_dtor_error("CompletionQueue", from_raw_error(rc));
            }
            handle_ = nullptr;
        }
    }

    [[nodiscard]] static Expected<CompletionQueue, Error> create() noexcept {
        slc_cq_t h = nullptr;
        const slc_err_t rc = slc_cq_create(nullptr, &h);
        if (rc != SLC_OK) {
            return from_raw_error(rc);
        }
        return CompletionQueue(h);
    }

    [[nodiscard]] static Expected<CompletionQueue, Error> create(const CqConfig& cfg) noexcept {
        slc_cq_options_t raw_opts{};
        const Status st = cfg.to_raw(raw_opts);
        if (!st) {
            return st.error();
        }
        slc_cq_t h = nullptr;
        const slc_err_t rc = slc_cq_create(&raw_opts, &h);
        if (rc != SLC_OK) {
            return from_raw_error(rc);
        }
        return CompletionQueue(h);
    }

    [[nodiscard]] static CompletionQueue from_native(slc_cq_t h) noexcept {
        return CompletionQueue(h);
    }

    [[nodiscard]] Status post(CqNode& node,
                              void* user_ctx = nullptr,
                              uint64_t user_tag = 0u,
                              Status op_status = Status::ok()) noexcept {
        return post_raw(node.raw(), user_ctx, user_tag, op_status.raw_code());
    }

    [[nodiscard]] Status post(CheckedCqNode& node,
                              void* user_ctx = nullptr,
                              uint64_t user_tag = 0u,
                              Status op_status = Status::ok()) noexcept {
        node.debug_arm();
        const slc_err_t rc = slc_cq_post(
            handle_, node.raw(), user_ctx, user_tag, op_status.raw_code());
        if (rc != SLC_OK) {
            node.debug_disarm();
        }
        return status_from_raw(rc);
    }

    [[nodiscard]] Status post_raw(slc_cq_node_t* node,
                                  void* user_ctx = nullptr,
                                  uint64_t user_tag = 0u,
                                  slc_err_t op_ec = SLC_OK) noexcept {
        return status_from_raw(slc_cq_post(handle_, node, user_ctx, user_tag, op_ec));
    }

    /// Drains up to out.size() events using 64-item stack chunks; returns ONLY the last round's flags.
    [[nodiscard]] CqDrainResult drain(Span<CqEvent> out) noexcept {
        if (handle_ == nullptr || out.empty()) {
            return CqDrainResult{out.first(0u), CqDrainFlags::none};
        }
        slc_cq_event_t buf[64]{};
        std::size_t total = 0u;
        uint32_t fl = 0u;
        while (total < out.size()) {
            const std::size_t rem = out.size() - total;
            const std::size_t chunk = (rem < 64u) ? rem : 64u;
            fl = 0u;
            const std::size_t n = slc_cq_drain(handle_, buf, chunk, &fl);
            for (std::size_t i = 0u; i < n; ++i) {
                out[total + i] = CqEvent(buf[i]);
            }
            total += n;
            if ((fl & SLC_CQ_FLAG_MORE) == 0u || n == 0u) {
                break;
            }
        }
        return CqDrainResult{out.first(total), static_cast<CqDrainFlags>(fl)};
    }

    [[nodiscard]] CqRawDrainResult drain_raw(Span<slc_cq_event_t> out) noexcept {
        if (handle_ == nullptr || out.empty()) {
            return CqRawDrainResult{out.first(0u), CqDrainFlags::none};
        }
        uint32_t fl = 0u;
        const std::size_t n = slc_cq_drain(handle_, out.data(), out.size(), &fl);
        return CqRawDrainResult{out.first(n), static_cast<CqDrainFlags>(fl)};
    }

    [[nodiscard]] Status close() noexcept {
        if (handle_ == nullptr) {
            return Status::ok();
        }
        return status_from_raw(slc_cq_close(handle_));
    }

#if defined(SLC_ABI_VERSION_1_9)
    /// @SLUICE_1.9 Atomically closes the CQ and performs an exact non-blocking quiesce check.
    [[nodiscard]] Status close_and_quiesce(uint64_t* out_active_bindings = nullptr) noexcept {
        if (handle_ == nullptr) {
            if (out_active_bindings != nullptr) {
                *out_active_bindings = 0u;
            }
            return Status::ok();
        }
        return status_from_raw(slc_cq_close_and_quiesce(handle_, out_active_bindings));
    }
#endif

    [[nodiscard]] Status destroy() noexcept {
        if (handle_ == nullptr) {
            return Status::ok();
        }
        const slc_err_t rc = slc_cq_destroy(handle_);
        if (rc == SLC_OK) {
            handle_ = nullptr;
        }
        return status_from_raw(rc);
    }

    /**
     * Closes the CQ, drains all remaining events through on_event, counts any GATE/LANE_PERMIT
     * OK events whose lease/permit remained unconsumed, and destroys the CQ.
     * Single-arg overload returns Error::busy immediately if external bindings remain after drain.
     * Rejects worker/callback/timer threads with Error::would_deadlock without closing the CQ.
     */
    template <typename Handler>
    [[nodiscard]] CqDrainDestroyResult drain_and_destroy(Handler&& on_event) noexcept {
        static_assert(
            detail::is_nothrow_invocable_exact_v<void, std::remove_reference_t<Handler>&, CqEvent&>,
            "CompletionQueue::drain_and_destroy handler must be noexcept and callable as void(CqEvent&)");
        return drain_and_destroy(
            std::forward<Handler>(on_event), []() noexcept -> bool { return false; });
    }

    template <typename Handler, typename RetryFn>
    [[nodiscard]] CqDrainDestroyResult drain_and_destroy(Handler&& on_event,
                                                         RetryFn&& on_busy_retry) noexcept {
        static_assert(
            detail::is_nothrow_invocable_exact_v<void, std::remove_reference_t<Handler>&, CqEvent&>,
            "CompletionQueue::drain_and_destroy handler must be noexcept and callable as void(CqEvent&)");
        static_assert(
            detail::is_nothrow_invocable_exact_v<bool, std::remove_reference_t<RetryFn>&>,
            "CompletionQueue::drain_and_destroy on_busy_retry must be noexcept and callable as bool()");
        CqDrainDestroyResult out{};
        if (handle_ == nullptr) {
            return out;
        }
        constexpr uint32_t kForbiddenFlags =
            SLC_THREAD_CTX_IN_WORKER | SLC_THREAD_CTX_IN_CALLBACK | SLC_THREAD_CTX_IN_TIMER;
        if ((slc_thread_context_flags() & kForbiddenFlags) != 0u) {
            out.status = Error::would_deadlock;
            return out;
        }
        const Status cst = close();
        if (!cst) {
            out.status = cst;
            return out;
        }
        CqEvent buf[64]{};
        auto drain_until_quiesced = [&]() noexcept -> bool {
            bool saw_activity = false;
            for (;;) {
                const CqDrainResult r = drain(Span<CqEvent>(buf, 64u));
                if (!r.empty()) {
                    saw_activity = true;
                }
                for (std::size_t i = 0u; i < r.size(); ++i) {
                    CqEvent& ev = r.events[i];
                    on_event(ev);
                    ++out.drained_events;
                    if (ev.has_lease() || ev.has_permit()) {
                        ++out.unconsumed_resource_events;
                    }
                }
                if (r.has_more()) {
                    continue;
                }
                if (r.transient_empty() && r.empty()) {
                    saw_activity = true;
                    continue;
                }
                break;
            }
            return saw_activity;
        };

        for (;;) {
            (void)drain_until_quiesced();
            const Status dst = destroy();
            if (dst.has_value()) {
                out.status = Status::ok();
                return out;
            }
            if (dst.error() != Error::busy) {
                out.status = dst;
                return out;
            }
            if (drain_until_quiesced()) {
                continue;
            }
            if (!on_busy_retry()) {
                out.status = dst;
                return out;
            }
        }
    }

    /// Replaces the owned handle; on failure, preserves ownership of both handles.
    [[nodiscard]] Status replace(CompletionQueue&& other) noexcept {
        if (this == &other) {
            return Status::ok();
        }
        if (handle_ != nullptr) {
            const Status st = destroy();
            if (!st) {
                return st;
            }
        }
        handle_ = other.handle_;
        other.handle_ = nullptr;
        return Status::ok();
    }

#if defined(SLC_ABI_VERSION_1_7)
    /// @SLUICE_1.7 Lock-free CompletionQueue observation snapshot.
    [[nodiscard]] Expected<CqStats, Error> stats() const noexcept {
        return ref().stats();
    }
#endif

    [[nodiscard]] CqRef ref() const noexcept { return CqRef::from_native(handle_); }
    [[nodiscard]] operator CqRef() const noexcept { return ref(); }

    [[nodiscard]] bool valid() const noexcept { return handle_ != nullptr; }
    [[nodiscard]] explicit operator bool() const noexcept { return handle_ != nullptr; }
    [[nodiscard]] slc_cq_t native_handle() const noexcept { return handle_; }

    slc_cq_t release() noexcept {
        const slc_cq_t tmp = handle_;
        handle_ = nullptr;
        return tmp;
    }

private:
    explicit CompletionQueue(slc_cq_t h) noexcept : handle_(h) {}

    slc_cq_t handle_ = nullptr;
};

static_assert(sizeof(CompletionQueue) == sizeof(slc_cq_t),
              "CompletionQueue must be pointer-sized");

/**
 * Pinned (non-copyable, non-movable) scope guard that invokes
 * CompletionQueue::drain_and_destroy(handler_) on scope exit unless dismissed or closed early.
 */
template <typename Handler>
class ScopedCqCloser {
    static_assert(!std::is_reference_v<Handler>,
                  "ScopedCqCloser stores its handler by value; pass a non-reference Handler type");
    static_assert(detail::is_nothrow_invocable_exact_v<void, Handler&, CqEvent&>,
                  "ScopedCqCloser handler must be noexcept and callable as void(CqEvent&)");

public:
    explicit ScopedCqCloser(CompletionQueue& cq, Handler handler) noexcept
        : cq_(cq), handler_(std::move(handler)) {}

    ScopedCqCloser(const ScopedCqCloser&) = delete;
    ScopedCqCloser& operator=(const ScopedCqCloser&) = delete;
    ScopedCqCloser(ScopedCqCloser&&) = delete;
    ScopedCqCloser& operator=(ScopedCqCloser&&) = delete;

    ~ScopedCqCloser() noexcept {
        if (active_ && cq_.valid()) {
            constexpr uint32_t kForbiddenFlags =
                SLC_THREAD_CTX_IN_WORKER | SLC_THREAD_CTX_IN_CALLBACK | SLC_THREAD_CTX_IN_TIMER;
            if ((slc_thread_context_flags() & kForbiddenFlags) != 0u) {
                detail::fatal_dtor_error("ScopedCqCloser", Error::would_deadlock);
            }
            const CqDrainDestroyResult res = cq_.drain_and_destroy(handler_);
            active_ = false;
            if (!res.status && res.status.error() != Error::fork_poisoned) {
                detail::fatal_dtor_error("ScopedCqCloser", res.status.error());
            }
        }
    }

    [[nodiscard]] CqDrainDestroyResult close_now() noexcept {
        active_ = false;
        return cq_.drain_and_destroy(handler_);
    }

    void dismiss() noexcept { active_ = false; }

    [[nodiscard]] bool active() const noexcept { return active_; }
    [[nodiscard]] CompletionQueue& cq() noexcept { return cq_; }
    [[nodiscard]] const CompletionQueue& cq() const noexcept { return cq_; }

private:
    CompletionQueue& cq_;
    Handler handler_;
    bool active_ = true;
};

template <typename Handler>
ScopedCqCloser(CompletionQueue&, Handler) -> ScopedCqCloser<std::decay_t<Handler>>;

} // namespace cxx
} // namespace sluice

#endif // SLUICE_CXX_CQ_HPP
