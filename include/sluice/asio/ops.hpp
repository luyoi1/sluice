#ifndef SLUICE_ASIO_OPS_HPP
#define SLUICE_ASIO_OPS_HPP

#include <sluice/asio/cq_bridge.hpp>
#include <sluice/cxx/committer.hpp>
#include <sluice/cxx/group.hpp>

namespace sluice {
namespace asio {

// ============================================================================
// SLUICE_1.3 / 1.4 Options & Public Operations
// ============================================================================

struct AcquireExOptions {
    ::sluice::cxx::GroupRef group{};
    uint32_t ordinal = 0u;
    uint64_t queue_deadline_ms = 0u;
    uint64_t user_tag = 0u;
    slc_engine_t target_engine = nullptr;
    bool assume_external_executor = false;
    OpControlAllocator op_pool{};
};
static_assert(std::is_aggregate_v<AcquireExOptions>, "AcquireExOptions must remain an aggregate");

struct LaneExOptions {
    ::sluice::cxx::GroupRef group{};
    uint32_t ordinal = 0u;
    uint64_t priority_key = SLC_LANE_PRIO_DEFAULT;
    uint64_t queue_deadline_ms = 0u;
    uint64_t user_tag = 0u;
    slc_engine_t target_engine = nullptr;
    bool assume_external_executor = false;
    OpControlAllocator op_pool{};
};
static_assert(std::is_aggregate_v<LaneExOptions>, "LaneExOptions must remain an aggregate");

struct PermitAcquireOptions {
    ::sluice::cxx::GroupRef group{};
    uint32_t ordinal = 0u;
    uint64_t priority_key = SLC_LANE_PRIO_DEFAULT;
    uint64_t queue_deadline_ms = 0u;
    uint64_t user_tag = 0u;
    slc_engine_t target_engine = nullptr;
    bool assume_external_executor = false;
    OpControlAllocator op_pool{};
};
static_assert(std::is_aggregate_v<PermitAcquireOptions>, "PermitAcquireOptions must remain an aggregate");

namespace detail {

template <typename BridgeEx>
struct CqBridgeAccess {
    using Bridge = basic_cq_asio_bridge<BridgeEx>;
    using State = typename Bridge::BridgeState;
    using Phase = typename Bridge::BridgePhase;

    struct AdmitGuard {
        std::shared_ptr<State> st;
        bool active = false;

        AdmitGuard() noexcept = default;
        explicit AdmitGuard(std::shared_ptr<State> s) noexcept : st(std::move(s)), active(true) {}
        AdmitGuard(const AdmitGuard&) = delete;
        AdmitGuard& operator=(const AdmitGuard&) = delete;
        AdmitGuard(AdmitGuard&& o) noexcept : st(std::move(o.st)), active(o.active) { o.active = false; }
        AdmitGuard& operator=(AdmitGuard&& o) noexcept {
            if (this != &o) {
                if (active && st) {
                    st->admitting_calls_.fetch_sub(1u, std::memory_order_seq_cst);
                }
                st = std::move(o.st);
                active = o.active;
                o.active = false;
            }
            return *this;
        }
        ~AdmitGuard() noexcept {
            if (active && st) {
                st->admitting_calls_.fetch_sub(1u, std::memory_order_seq_cst);
            }
        }
    };

    static slc_err_t validate_op_dispatch_bridge(const Bridge& bridge) noexcept {
        return validate_op_dispatch_state(bridge.state_);
    }

    static slc_err_t validate_op_dispatch_state(const std::shared_ptr<State>& st) noexcept {
        if (!st || st->mode_ != CqBridgeMode::op_dispatch) {
            return SLC_ERR_INVALID_ARG;
        }
        return SLC_OK;
    }

    static std::shared_ptr<State> get_state(Bridge& bridge) noexcept {
        return bridge.state_;
    }

    // Steps 0..4 of op_dispatch admission: checks mode, degraded/stalled, phase==kOpen, arms timer synchronously.
    static slc_err_t begin_admit_and_arm(std::shared_ptr<State>& st, AdmitGuard& out_guard, slc_cq_t& out_cq) noexcept {
        if (!st || st->mode_ != CqBridgeMode::op_dispatch) {
            return SLC_ERR_INVALID_ARG;
        }
        if (st->heartbeat_degraded_.load(std::memory_order_acquire) ||
            st->pump_stalled_.load(std::memory_order_acquire)) {
            return SLC_ERR_NO_MEM;
        }
        st->admitting_calls_.fetch_add(1u, std::memory_order_seq_cst);
        out_guard = AdmitGuard(st);
        if (st->load_phase(std::memory_order_seq_cst) != Phase::kOpen) {
            return SLC_ERR_ENGINE_CLOSING;
        }
        auto strand_opt = st->copy_strand();
        if (!strand_opt.has_value()) {
            return SLC_ERR_ENGINE_CLOSING;
        }
        {
            std::lock_guard<std::mutex> lk(st->timer_mu_);
            if (!st->timer_armed_) {
                try {
                    st->arm_timer_once_locked(*strand_opt, /*is_initial_arm=*/true);
                } catch (...) {
                    return SLC_ERR_NO_MEM;
                }
            }
        }
        out_cq = st->cq_.load(std::memory_order_acquire);
        return SLC_OK;
    }

    static void inc_bound(const std::shared_ptr<State>& st) noexcept {
        if (st) {
            st->bound_ops_.fetch_add(1u, std::memory_order_seq_cst);
        }
    }

    static void dec_bound(const std::shared_ptr<State>& st) noexcept {
        if (st) {
            st->bound_ops_.fetch_sub(1u, std::memory_order_seq_cst);
        }
    }
};

// Shared executor preflight for non-coroutine 1.3/1.4 initiations.
template <typename Handler, typename RunFn>
void preflight_ex_and_run(Handler&& handler,
                          slc_engine_t explicit_engine,
                          bool assume_external,
                          RunFn&& run_fn) {
    auto assoc_ex = ::asio::get_associated_executor(handler, ::asio::system_executor{});
    using FinalEx = std::decay_t<decltype(assoc_ex)>;
    const ClassifiedDomain dom =
        classify_executor_domain(assoc_ex, explicit_engine, assume_external);
    if (dom.rc != SLC_OK) {
        throw ::asio::system_error(
            ::sluice::asio::make_error_code(dom.rc),
            "sluice::asio: executor domain rejected");
    }
    if (dom.is_sluice) {
        using VerifiedEx = std::decay_t<decltype(make_tracked_ex(
            std::move(assoc_ex), std::declval<slc_engine_t>(), std::declval<bool*>()))>;
        if constexpr (!std::is_nothrow_move_constructible_v<FinalEx> ||
                      !std::is_nothrow_move_constructible_v<VerifiedEx>) {
            throw ::asio::system_error(
                ::sluice::asio::make_error_code(SLC_ERR_INVALID_ARG),
                "sluice::asio: executor must be nothrow movable");
        } else {
            const slc_err_t trc = slc_engine_track_op_begin(dom.engine);
            if (trc != SLC_OK) {
                throw ::asio::system_error(
                    ::sluice::asio::make_error_code(trc),
                    "sluice::asio: target engine rejected initiation");
            }
            TrackedOpGuard guard(dom.engine);
#if defined(SLUICE_ENABLE_TEST_HOOKS)
            if (auto hook = test_before_clone_hook().load(std::memory_order_acquire)) {
                hook();
            }
#endif
            bool cloned = false;
            VerifiedEx tex = make_tracked_ex(std::move(assoc_ex), dom.engine, &cloned);
            if (!verify_tracked_sluice_work(tex, dom.engine, cloned)) {
                guard.reset();
                throw ::asio::system_error(
                    ::sluice::asio::make_error_code(SLC_ERR_ENGINE_CLOSING),
                    "sluice::asio: target engine rejected tracked work clone");
            }
            std::forward<RunFn>(run_fn)(
                std::forward<Handler>(handler), std::move(tex), std::move(guard));
        }
    } else {
        using VerifiedEx = std::decay_t<decltype(::sluice::asio::detail::prefer_tracked_or_identity(std::move(assoc_ex)))>;
        if constexpr (!std::is_nothrow_move_constructible_v<FinalEx> ||
                      !std::is_nothrow_move_constructible_v<VerifiedEx>) {
            throw ::asio::system_error(
                ::sluice::asio::make_error_code(SLC_ERR_INVALID_ARG),
                "sluice::asio: executor must be nothrow movable");
        } else {
            VerifiedEx tex = ::sluice::asio::detail::prefer_tracked_or_identity(std::move(assoc_ex));
            std::forward<RunFn>(run_fn)(
                std::forward<Handler>(handler), std::move(tex), TrackedOpGuard{});
        }
    }
}

// --- async_acquire_ex (callback path, @SLUICE_1.3) ---
template <typename LeaseT, typename Handler, typename TrackedEx>
void run_acquire_ex_cb(Handler&& handler,
                       TrackedEx tracked_ex,
                       TrackedOpGuard op_guard,
                       slc_gate_t g,
                       slc_lane_class_t cls,
                       int64_t est_bytes,
                       AcquireExOptions opts) {
    using HandlerT = std::decay_t<Handler>;
    using HandlerAlloc = ::asio::associated_allocator_t<HandlerT>;

    struct AsyncAcquireExOp : OpControlBase<AsyncAcquireExOp, HandlerT, TrackedEx, HandlerAlloc> {
        using Base [[maybe_unused]] = OpControlBase<AsyncAcquireExOp, HandlerT, TrackedEx, HandlerAlloc>;
        slc_gate_t gate = nullptr;
        slc_err_t res_ec = SLC_OK;
        slc_lease_token_t res_tok = 0u;

        AsyncAcquireExOp(typename Base::PayloadHandle pl, typename Base::PostExType pex,
                         typename Base::CancSlot s, OpControlAllocator pa, slc_gate_t gt)
            noexcept(std::is_nothrow_move_constructible_v<typename Base::PostExType>)
            : Base(std::move(pl), std::move(pex), std::move(s), pa), gate(gt) {}

        auto make_handoff_dispatch() noexcept {
            const slc_err_t ec = res_ec;
            const slc_lease_token_t tok = res_tok;
            res_tok = 0u;
            LeaseT lease{};
            if constexpr (std::is_same_v<LeaseT, ::sluice::cxx::Lease>) {
                if (ec == SLC_OK && tok != 0u) {
                    lease = ::sluice::cxx::Lease::from_native(gate, tok);
                }
            } else {
                lease = LeaseGuard((ec == SLC_OK && tok != 0u) ? gate : nullptr,
                                   (ec == SLC_OK) ? tok : 0u);
            }
            const std::error_code std_ec =
                (ec == SLC_OK) ? std::error_code{} : ::sluice::asio::make_error_code(ec);
            return [std_ec, lease = std::move(lease)](HandlerT&& h) mutable {
                std::move(h)(std_ec, std::move(lease));
            };
        }

        void discard_handoff_result() noexcept {
            if (res_ec == SLC_OK && res_tok != 0u && gate != nullptr) {
                (void)slc_gate_release(gate, res_tok);
                res_tok = 0u;
            }
        }

        void deliver_from_handoff() noexcept {
            post_completion_from_handoff(this);
        }
    };

    auto post_ex = pre_resolve_post_ex(tracked_ex);
    auto slot = ::asio::get_associated_cancellation_slot(handler);
    auto h_alloc = ::asio::get_associated_allocator(handler);
    auto pl = PayloadOwner<HandlerT, TrackedEx, HandlerAlloc>::create(
        std::forward<Handler>(handler), std::move(tracked_ex), std::move(op_guard), h_alloc);
    auto init_ref = create_control<AsyncAcquireExOp>(
        opts.op_pool, std::move(pl), std::move(post_ex), std::move(slot), opts.op_pool, g);
    if (!init_ref.ptr) {
        auto direct_ref = create_control<AsyncAcquireExOp>(
            OpControlAllocator{}, std::move(pl), std::move(post_ex), std::move(slot), OpControlAllocator{}, g);
        post_completion_immediate(std::move(direct_ref),
                                  [](HandlerT&& h) mutable {
                                      std::move(h)(::sluice::asio::make_error_code(SLC_ERR_NO_MEM), LeaseT{});
                                  });
        return;
    }
    AsyncAcquireExOp* op_box = init_ref.ptr;
    arm_cancel_slot(op_box);

    auto make_lease = [](slc_gate_t gt, slc_err_t ec, slc_lease_token_t tok) noexcept -> LeaseT {
        if constexpr (std::is_same_v<LeaseT, ::sluice::cxx::Lease>) {
            return (ec == SLC_OK && tok != 0u)
                ? ::sluice::cxx::Lease::from_native(gt, tok)
                : ::sluice::cxx::Lease{};
        } else {
            return LeaseGuard((ec == SLC_OK && tok != 0u) ? gt : nullptr,
                              (ec == SLC_OK) ? tok : 0u);
        }
    };

    auto on_done = [](void* ctx, slc_err_t ec, slc_lease_token_t tok) noexcept {
#if defined(SLUICE_ENABLE_TEST_HOOKS)
        ScopedTestL0DoneCb l0_scope{};
#endif
        auto* op = static_cast<AsyncAcquireExOp*>(ctx);
        op->res_ec = ec;
        op->res_tok = tok;
        complete_from_l0(op);
    };

    slc_op_attrs_t raw_attrs{};
    (void)slc_op_attrs_init(&raw_attrs, sizeof(raw_attrs));
    raw_attrs.queue_deadline_ms = opts.queue_deadline_ms;
    raw_attrs.user_tag = opts.user_tag;
    raw_attrs.cq_or_null = nullptr;

    slc_lease_token_t lease_if_ok = 0u;
    slc_op_t op_handle = nullptr;
    const slc_err_t rc = slc_gate_acquire_async_ex(
        g, opts.group.native_handle(), opts.ordinal, cls, est_bytes,
        &raw_attrs, &op_box->storage, on_done, op_box,
        &lease_if_ok, &op_handle);
    LeaseT fast_lease = make_lease(g, rc, lease_if_ok);
    const std::error_code fast_ec =
        (rc == SLC_OK) ? std::error_code{} : ::sluice::asio::make_error_code(rc);
    finish_async_init(op_box, init_ref, rc, op_handle,
                      [fast_ec, lease = std::move(fast_lease)](HandlerT&& h) mutable {
                          std::move(h)(fast_ec, std::move(lease));
                      });
}

template <typename LeaseT>
struct AcquireExInitiation {
    slc_gate_t g;
    slc_lane_class_t cls;
    int64_t est_bytes;
    AcquireExOptions opts;

    template <typename Handler>
    void operator()(Handler&& handler) const & {
        if (!opts.op_pool.is_valid()) {
            throw ::asio::system_error(
                ::sluice::asio::make_error_code(SLC_ERR_INVALID_ARG),
                "sluice::asio: invalid OpControlAllocator");
        }
        preflight_ex_and_run(
            std::forward<Handler>(handler),
            opts.target_engine,
            opts.assume_external_executor,
            [this](auto&& h, auto&& tex, TrackedOpGuard guard) {
                run_acquire_ex_cb<LeaseT>(
                    std::forward<decltype(h)>(h), std::move(tex), std::move(guard),
                    g, cls, est_bytes, opts);
            });
    }
};

template <typename VerifiedEx, typename LeaseT = ::sluice::cxx::Lease>
struct OneShotAcquireExInitiation {
    slc_gate_t g;
    slc_lane_class_t cls;
    int64_t est_bytes;
    AcquireExOptions opts;
    TrackedOpGuard pre_guard;
    VerifiedEx pre_tracked_ex;

    OneShotAcquireExInitiation(slc_gate_t gt, slc_lane_class_t c, int64_t bytes,
                               AcquireExOptions o, TrackedOpGuard guard, VerifiedEx tex)
        : g(gt), cls(c), est_bytes(bytes), opts(o),
          pre_guard(std::move(guard)), pre_tracked_ex(std::move(tex)) {}

    OneShotAcquireExInitiation(const OneShotAcquireExInitiation&) = delete;
    OneShotAcquireExInitiation& operator=(const OneShotAcquireExInitiation&) = delete;
    OneShotAcquireExInitiation(OneShotAcquireExInitiation&&) = default;
    OneShotAcquireExInitiation& operator=(OneShotAcquireExInitiation&&) = default;

    template <typename Handler>
    void operator()(Handler&& handler) && {
        run_acquire_ex_cb<LeaseT>(
            std::forward<Handler>(handler), std::move(pre_tracked_ex), std::move(pre_guard),
            g, cls, est_bytes, opts);
    }
};

// --- async_acquire_ex (CQ bridge path, @SLUICE_1.3, 0 @SLUICE_1.4) ---
template <typename BridgeEx, typename Handler, typename TrackedEx>
void run_acquire_ex_cq(Handler&& handler,
                       TrackedEx tracked_ex,
                       TrackedOpGuard op_guard,
                       slc_gate_t g,
                       std::shared_ptr<typename CqBridgeAccess<BridgeEx>::State> bst,
                       slc_lane_class_t cls,
                       int64_t est_bytes,
                       AcquireExOptions opts) {
    using HandlerT = std::decay_t<Handler>;
    using HandlerAlloc = ::asio::associated_allocator_t<HandlerT>;
    using Access = CqBridgeAccess<BridgeEx>;
    using BridgeState = typename Access::State;

    struct AsyncAcquireCqOp : CqOpHeader,
                              OpControlBase<AsyncAcquireCqOp, HandlerT, TrackedEx, HandlerAlloc> {
        using Base [[maybe_unused]] = OpControlBase<AsyncAcquireCqOp, HandlerT, TrackedEx, HandlerAlloc>;
        slc_gate_t gate = nullptr;
        std::shared_ptr<BridgeState> bridge_st;
        slc_err_t res_ec = SLC_OK;
        slc_lease_token_t res_tok = 0u;

        AsyncAcquireCqOp(typename Base::PayloadHandle pl, typename Base::PostExType pex,
                         typename Base::CancSlot s, OpControlAllocator pa, slc_gate_t gt,
                         std::shared_ptr<BridgeState> bst)
            noexcept(std::is_nothrow_move_constructible_v<typename Base::PostExType>)
            : Base(std::move(pl), std::move(pex), std::move(s), pa), gate(gt), bridge_st(std::move(bst)) {
            this->complete_fn = &AsyncAcquireCqOp::on_cq_event;
        }

        auto make_handoff_dispatch() noexcept {
            const slc_err_t ec = res_ec;
            const slc_lease_token_t tok = res_tok;
            res_tok = 0u;
            ::sluice::cxx::Lease lease{};
            if (ec == SLC_OK && tok != 0u) {
                lease = ::sluice::cxx::Lease::from_native(gate, tok);
            }
            const std::error_code std_ec =
                (ec == SLC_OK) ? std::error_code{} : ::sluice::asio::make_error_code(ec);
            return [std_ec, lease = std::move(lease)](HandlerT&& h) mutable {
                std::move(h)(std_ec, std::move(lease));
            };
        }

        void discard_handoff_result() noexcept {
            if (res_ec == SLC_OK && res_tok != 0u && gate != nullptr) {
                (void)slc_gate_release(gate, res_tok);
                res_tok = 0u;
            }
        }

        void deliver_from_handoff() noexcept {
            post_completion_from_handoff(this);
        }

        static void on_cq_event(CqOpHeader* hdr, const slc_cq_event_t& ev) noexcept {
            auto* op = static_cast<AsyncAcquireCqOp*>(hdr);
            Access::dec_bound(op->bridge_st);
            op->res_ec = ev.op_ec;
            op->res_tok = ev.lease;
            complete_from_l0(op);
        }
    };

    auto post_ex = pre_resolve_post_ex(tracked_ex);
    auto slot = ::asio::get_associated_cancellation_slot(handler);
    auto h_alloc = ::asio::get_associated_allocator(handler);
    auto pl = PayloadOwner<HandlerT, TrackedEx, HandlerAlloc>::create(
        std::forward<Handler>(handler), std::move(tracked_ex), std::move(op_guard), h_alloc);

    auto deliver_early_err = [&](slc_err_t rc) {
        auto direct_ref = create_control<AsyncAcquireCqOp>(
            OpControlAllocator{}, std::move(pl), std::move(post_ex), std::move(slot), OpControlAllocator{}, g, nullptr);
        const std::error_code ec = ::sluice::asio::make_error_code(rc);
        post_completion_immediate(std::move(direct_ref),
                                  [ec](HandlerT&& h) mutable {
                                      std::move(h)(ec, ::sluice::cxx::Lease{});
                                  });
    };

    auto init_ref = create_control<AsyncAcquireCqOp>(
        opts.op_pool, std::move(pl), std::move(post_ex), std::move(slot), opts.op_pool, g, bst);
    if (!init_ref.ptr) {
        deliver_early_err(SLC_ERR_NO_MEM);
        return;
    }

    typename Access::AdmitGuard admit_guard;
    slc_cq_t cq_h = nullptr;
    const slc_err_t admit_rc = Access::begin_admit_and_arm(bst, admit_guard, cq_h);
    if (admit_rc != SLC_OK) {
        const std::error_code ec = ::sluice::asio::make_error_code(admit_rc);
        post_completion_immediate(std::move(init_ref),
                                  [ec](HandlerT&& h) mutable {
                                      std::move(h)(ec, ::sluice::cxx::Lease{});
                                  });
        return;
    }

    AsyncAcquireCqOp* op_box = init_ref.ptr;
    arm_cancel_slot(op_box);

    slc_op_attrs_t raw_attrs{};
    (void)slc_op_attrs_init(&raw_attrs, sizeof(raw_attrs));
    raw_attrs.queue_deadline_ms = opts.queue_deadline_ms;
    raw_attrs.user_tag = opts.user_tag;
    raw_attrs.cq_or_null = cq_h;

    Access::inc_bound(bst);
    slc_lease_token_t lease_if_ok = 0u;
    slc_op_t op_handle = nullptr;
    const slc_err_t rc = slc_gate_acquire_async_ex(
        g, opts.group.native_handle(), opts.ordinal, cls, est_bytes,
        &raw_attrs, &op_box->storage, nullptr, static_cast<CqOpHeader*>(op_box),
        &lease_if_ok, &op_handle);
    if (rc != SLC_PENDING) {
        Access::dec_bound(bst);
    }
    ::sluice::cxx::Lease fast_lease{};
    if (rc == SLC_OK && lease_if_ok != 0u) {
        fast_lease = ::sluice::cxx::Lease::from_native(g, lease_if_ok);
    }
    const std::error_code fast_ec =
        (rc == SLC_OK) ? std::error_code{} : ::sluice::asio::make_error_code(rc);
    finish_async_init(op_box, init_ref, rc, op_handle,
                      [fast_ec, lease = std::move(fast_lease)](HandlerT&& h) mutable {
                          std::move(h)(fast_ec, std::move(lease));
                      });
}

template <typename BridgeEx>
struct AcquireExCqInitiation {
    using StatePtr = std::shared_ptr<typename CqBridgeAccess<BridgeEx>::State>;
    slc_gate_t g;
    StatePtr bridge_st;
    slc_lane_class_t cls;
    int64_t est_bytes;
    AcquireExOptions opts;

    template <typename Handler>
    void operator()(Handler&& handler) const & {
        if (!opts.op_pool.is_valid() ||
            CqBridgeAccess<BridgeEx>::validate_op_dispatch_state(bridge_st) != SLC_OK) {
            throw ::asio::system_error(
                ::sluice::asio::make_error_code(SLC_ERR_INVALID_ARG),
                "sluice::asio: invalid OpControlAllocator or bridge mode");
        }
        preflight_ex_and_run(
            std::forward<Handler>(handler),
            opts.target_engine,
            opts.assume_external_executor,
            [this](auto&& h, auto&& tex, TrackedOpGuard guard) {
                run_acquire_ex_cq<BridgeEx>(
                    std::forward<decltype(h)>(h), std::move(tex), std::move(guard),
                    g, bridge_st, cls, est_bytes, opts);
            });
    }
};

template <typename BridgeEx, typename VerifiedEx>
struct OneShotAcquireExCqInitiation {
    using StatePtr = std::shared_ptr<typename CqBridgeAccess<BridgeEx>::State>;
    slc_gate_t g;
    StatePtr bridge_st;
    slc_lane_class_t cls;
    int64_t est_bytes;
    AcquireExOptions opts;
    TrackedOpGuard pre_guard;
    VerifiedEx pre_tracked_ex;

    OneShotAcquireExCqInitiation(slc_gate_t gt, StatePtr bst,
                                 slc_lane_class_t c, int64_t bytes, AcquireExOptions o,
                                 TrackedOpGuard guard, VerifiedEx tex)
        : g(gt), bridge_st(std::move(bst)), cls(c), est_bytes(bytes), opts(o),
          pre_guard(std::move(guard)), pre_tracked_ex(std::move(tex)) {}

    OneShotAcquireExCqInitiation(const OneShotAcquireExCqInitiation&) = delete;
    OneShotAcquireExCqInitiation& operator=(const OneShotAcquireExCqInitiation&) = delete;
    OneShotAcquireExCqInitiation(OneShotAcquireExCqInitiation&&) = default;
    OneShotAcquireExCqInitiation& operator=(OneShotAcquireExCqInitiation&&) = default;

    template <typename Handler>
    void operator()(Handler&& handler) && {
        run_acquire_ex_cq<BridgeEx>(
            std::forward<Handler>(handler), std::move(pre_tracked_ex), std::move(pre_guard),
            g, std::move(bridge_st), cls, est_bytes, opts);
    }
};

// --- async_with_permit_ex (@SLUICE_1.3, 0 @SLUICE_1.4) ---
template <typename DecayFn, typename Handler, typename TrackedEx>
void run_lane_ex(Handler&& handler,
                 TrackedEx tracked_ex,
                 TrackedOpGuard op_guard,
                 slc_lane_t l,
                 slc_lane_class_t cls,
                 LaneExOptions opts,
                 DecayFn fn) {
    using HandlerT = std::decay_t<Handler>;
    using HandlerAlloc = ::asio::associated_allocator_t<HandlerT>;

    struct AsyncLaneExOp : OpControlBase<AsyncLaneExOp, HandlerT, TrackedEx, HandlerAlloc> {
        using Base [[maybe_unused]] = OpControlBase<AsyncLaneExOp, HandlerT, TrackedEx, HandlerAlloc>;
        std::optional<DecayFn> leaf;
        slc_err_t res_op_ec = SLC_OK;
        slc_err_t res_leaf_rc = SLC_OK;

        AsyncLaneExOp(typename Base::PayloadHandle pl, typename Base::PostExType pex,
                      typename Base::CancSlot s, OpControlAllocator pa, DecayFn&& lf)
            : Base(std::move(pl), std::move(pex), std::move(s), pa),
              leaf(std::in_place, std::move(lf)) {}

        void reset_leaf() noexcept {
            leaf.reset();
        }

        auto make_handoff_dispatch() noexcept {
            const slc_err_t op_ec = res_op_ec;
            const slc_err_t leaf_rc = res_leaf_rc;
            const std::error_code std_ec =
                (op_ec == SLC_OK) ? std::error_code{} : ::sluice::asio::make_error_code(op_ec);
            return [std_ec, leaf_rc](HandlerT&& h) mutable {
                std::move(h)(std_ec, leaf_rc);
            };
        }

        void deliver_from_handoff() noexcept {
            post_completion_from_handoff(this);
        }
    };

    auto post_ex = pre_resolve_post_ex(tracked_ex);
    auto slot = ::asio::get_associated_cancellation_slot(handler);
    auto h_alloc = ::asio::get_associated_allocator(handler);
    auto pl = PayloadOwner<HandlerT, TrackedEx, HandlerAlloc>::create(
        std::forward<Handler>(handler), std::move(tracked_ex), std::move(op_guard), h_alloc);
    auto init_ref = create_control<AsyncLaneExOp>(
        opts.op_pool, std::move(pl), std::move(post_ex), std::move(slot), opts.op_pool, std::move(fn));
    if (!init_ref.ptr) {
        auto direct_ref = create_control<AsyncLaneExOp>(
            OpControlAllocator{}, std::move(pl), std::move(post_ex), std::move(slot), OpControlAllocator{}, std::move(fn));
        direct_ref.ptr->leaf.reset();
        post_completion_immediate(std::move(direct_ref),
                                  [](HandlerT&& h) mutable {
                                      std::move(h)(::sluice::asio::make_error_code(SLC_ERR_NO_MEM), SLC_OK);
                                  });
        return;
    }
    AsyncLaneExOp* op_box = init_ref.ptr;
    arm_cancel_slot(op_box);

    auto leaf_trampoline = [](uint32_t permit_id, void* permit_ctx, void* ctx) noexcept -> slc_err_t {
        auto* b = static_cast<AsyncLaneExOp*>(ctx);
        using LeafRet = typename std::invoke_result<DecayFn&, uint32_t, void*>::type;
        if constexpr (std::is_void_v<LeafRet>) {
            (*b->leaf)(permit_id, permit_ctx);
            return SLC_OK;
        } else if constexpr (std::is_same_v<LeafRet, ::sluice::cxx::Status>) {
            ::sluice::cxx::Status st = (*b->leaf)(permit_id, permit_ctx);
            return st.has_value() ? SLC_OK : ::sluice::cxx::to_raw(st.error());
        } else {
            return (*b->leaf)(permit_id, permit_ctx);
        }
    };

    // Integ-B01: NEVER call leaf.reset() inside L0 done_cb; defer to completion handler.
    auto on_done = [](void* ctx, slc_err_t op_ec, slc_err_t leaf_rc) noexcept {
#if defined(SLUICE_ENABLE_TEST_HOOKS)
        ScopedTestL0DoneCb l0_scope{};
#endif
        auto* op = static_cast<AsyncLaneExOp*>(ctx);
        op->res_op_ec = op_ec;
        op->res_leaf_rc = leaf_rc;
        complete_from_l0(op);
    };

    slc_op_attrs_t raw_attrs{};
    (void)slc_op_attrs_init(&raw_attrs, sizeof(raw_attrs));
    raw_attrs.priority_key = opts.priority_key;
    raw_attrs.queue_deadline_ms = opts.queue_deadline_ms;
    raw_attrs.user_tag = opts.user_tag;
    raw_attrs.cq_or_null = nullptr;

    slc_err_t leaf_rc_if_ok = SLC_OK;
    slc_op_t op_handle = nullptr;
    const slc_err_t rc = slc_lane_run_async_ex(
        l, opts.group.native_handle(), opts.ordinal, cls,
        &raw_attrs, &op_box->storage, leaf_trampoline, op_box, on_done, op_box,
        &leaf_rc_if_ok, &op_handle);
    const slc_err_t fast_leaf_rc = (rc == SLC_OK) ? leaf_rc_if_ok : SLC_OK;
    const std::error_code fast_ec =
        (rc == SLC_OK) ? std::error_code{} : ::sluice::asio::make_error_code(rc);
    finish_async_init(op_box, init_ref, rc, op_handle,
                      [fast_ec, fast_leaf_rc](HandlerT&& h) mutable {
                          std::move(h)(fast_ec, fast_leaf_rc);
                      });
}

template <typename DecayFn>
struct LaneExInitiation {
    slc_lane_t l;
    slc_lane_class_t cls;
    LaneExOptions opts;
    DecayFn fn;

    template <typename Handler>
    void operator()(Handler&& handler) const & {
        if (!opts.op_pool.is_valid()) {
            throw ::asio::system_error(
                ::sluice::asio::make_error_code(SLC_ERR_INVALID_ARG),
                "sluice::asio: invalid OpControlAllocator");
        }
        preflight_ex_and_run(
            std::forward<Handler>(handler),
            opts.target_engine,
            opts.assume_external_executor,
            [this](auto&& h, auto&& tex, TrackedOpGuard guard) {
                run_lane_ex<DecayFn>(
                    std::forward<decltype(h)>(h), std::move(tex), std::move(guard),
                    l, cls, opts, DecayFn(fn));
            });
    }

    template <typename Handler>
    void operator()(Handler&& handler) && {
        if (!opts.op_pool.is_valid()) {
            throw ::asio::system_error(
                ::sluice::asio::make_error_code(SLC_ERR_INVALID_ARG),
                "sluice::asio: invalid OpControlAllocator");
        }
        preflight_ex_and_run(
            std::forward<Handler>(handler),
            opts.target_engine,
            opts.assume_external_executor,
            [this](auto&& h, auto&& tex, TrackedOpGuard guard) {
                run_lane_ex<DecayFn>(
                    std::forward<decltype(h)>(h), std::move(tex), std::move(guard),
                    l, cls, opts, std::move(fn));
            });
    }
};

template <typename DecayFn, typename VerifiedEx>
struct OneShotLaneExInitiation {
    slc_lane_t l;
    slc_lane_class_t cls;
    LaneExOptions opts;
    DecayFn fn;
    TrackedOpGuard pre_guard;
    VerifiedEx pre_tracked_ex;

    OneShotLaneExInitiation(slc_lane_t ln, slc_lane_class_t c, LaneExOptions o,
                            DecayFn f, TrackedOpGuard guard, VerifiedEx tex)
        : l(ln), cls(c), opts(o), fn(std::move(f)),
          pre_guard(std::move(guard)), pre_tracked_ex(std::move(tex)) {}

    OneShotLaneExInitiation(const OneShotLaneExInitiation&) = delete;
    OneShotLaneExInitiation& operator=(const OneShotLaneExInitiation&) = delete;
    OneShotLaneExInitiation(OneShotLaneExInitiation&&) = default;
    OneShotLaneExInitiation& operator=(OneShotLaneExInitiation&&) = default;

    template <typename Handler>
    void operator()(Handler&& handler) && {
        run_lane_ex<DecayFn>(
            std::forward<Handler>(handler), std::move(pre_tracked_ex), std::move(pre_guard),
            l, cls, opts, std::move(fn));
    }
};

// --- async_acquire_permit (@SLUICE_1.4, CQ-only, untyped & typed with TYPE_MISMATCH leak guard) ---
template <typename GuardT>
struct PermitGuardTraits {
    static std::pair<std::error_code, GuardT> adopt(slc_lane_t lane_h, slc_err_t op_ec,
                                                    const slc_lane_permit_t& raw_p) noexcept {
        if (op_ec != SLC_OK) {
            return {::sluice::asio::make_error_code(op_ec), GuardT{}};
        }
        if (raw_p.token == 0u) {
            return {::sluice::asio::make_error_code(SLC_ERR_INTERNAL), GuardT{}};
        }
        if constexpr (std::is_same_v<GuardT, ::sluice::cxx::PermitGuard>) {
            return {std::error_code{}, ::sluice::cxx::PermitGuard::from_native(lane_h, raw_p)};
        } else {
            GuardT guard = GuardT::adopt_native_unchecked(lane_h, raw_p);
            if (!guard.valid()) {
                (void)slc_lane_release_permit(lane_h, raw_p.token);
                return {::sluice::asio::make_error_code(SLC_ERR_TYPE_MISMATCH), GuardT{}};
            }
            return {std::error_code{}, std::move(guard)};
        }
    }
};

template <typename GuardT, typename BridgeEx, typename Handler, typename TrackedEx>
void run_acquire_permit(Handler&& handler,
                        TrackedEx tracked_ex,
                        TrackedOpGuard op_guard,
                        slc_lane_t lane_h,
                        std::shared_ptr<typename CqBridgeAccess<BridgeEx>::State> bst,
                        slc_lane_class_t cls,
                        PermitAcquireOptions opts) {
    using HandlerT = std::decay_t<Handler>;
    using HandlerAlloc = ::asio::associated_allocator_t<HandlerT>;
    using Access = CqBridgeAccess<BridgeEx>;
    using BridgeState = typename Access::State;

    struct AsyncPermitOp : CqOpHeader,
                           OpControlBase<AsyncPermitOp, HandlerT, TrackedEx, HandlerAlloc> {
        using Base [[maybe_unused]] = OpControlBase<AsyncPermitOp, HandlerT, TrackedEx, HandlerAlloc>;
        slc_lane_t lane = nullptr;
        std::shared_ptr<BridgeState> bridge_st;
        slc_err_t res_ec = SLC_OK;
        slc_lane_permit_t res_permit{};

        AsyncPermitOp(typename Base::PayloadHandle pl, typename Base::PostExType pex,
                      typename Base::CancSlot s, OpControlAllocator pa, slc_lane_t ln,
                      std::shared_ptr<BridgeState> bst)
            noexcept(std::is_nothrow_move_constructible_v<typename Base::PostExType>)
            : Base(std::move(pl), std::move(pex), std::move(s), pa), lane(ln), bridge_st(std::move(bst)) {
            this->complete_fn = &AsyncPermitOp::on_cq_event;
        }

        auto make_handoff_dispatch() noexcept {
            const slc_err_t ec = res_ec;
            const slc_lane_permit_t raw_p = res_permit;
            res_permit.token = 0u;
            auto adopted = PermitGuardTraits<GuardT>::adopt(lane, ec, raw_p);
            return [std_ec = adopted.first, guard = std::move(adopted.second)](HandlerT&& h) mutable {
                std::move(h)(std_ec, std::move(guard));
            };
        }

        void discard_handoff_result() noexcept {
            if (res_ec == SLC_OK && res_permit.token != 0u && lane != nullptr) {
                (void)slc_lane_release_permit(lane, res_permit.token);
                res_permit.token = 0u;
            }
        }

        void deliver_from_handoff() noexcept {
            post_completion_from_handoff(this);
        }

        static void on_cq_event(CqOpHeader* hdr, const slc_cq_event_t& ev) noexcept {
            auto* op = static_cast<AsyncPermitOp*>(hdr);
            Access::dec_bound(op->bridge_st);
            slc_lane_permit_t raw_p{};
            slc_err_t eff_ec = ev.op_ec;
            if (eff_ec == SLC_OK) {
                const slc_err_t ext_rc = slc_cq_event_extract_permit(&ev, &raw_p);
                if (ext_rc != SLC_OK) {
                    eff_ec = ext_rc;
                }
            }
            op->res_ec = eff_ec;
            op->res_permit = raw_p;
            complete_from_l0(op);
        }
    };

    auto post_ex = pre_resolve_post_ex(tracked_ex);
    auto slot = ::asio::get_associated_cancellation_slot(handler);
    auto h_alloc = ::asio::get_associated_allocator(handler);
    auto pl = PayloadOwner<HandlerT, TrackedEx, HandlerAlloc>::create(
        std::forward<Handler>(handler), std::move(tracked_ex), std::move(op_guard), h_alloc);

    auto init_ref = create_control<AsyncPermitOp>(
        opts.op_pool, std::move(pl), std::move(post_ex), std::move(slot), opts.op_pool, lane_h, bst);
    if (!init_ref.ptr) {
        auto direct_ref = create_control<AsyncPermitOp>(
            OpControlAllocator{}, std::move(pl), std::move(post_ex), std::move(slot), OpControlAllocator{}, lane_h, nullptr);
        post_completion_immediate(std::move(direct_ref),
                                  [](HandlerT&& h) mutable {
                                      std::move(h)(::sluice::asio::make_error_code(SLC_ERR_NO_MEM), GuardT{});
                                  });
        return;
    }

    typename Access::AdmitGuard admit_guard;
    slc_cq_t cq_h = nullptr;
    const slc_err_t admit_rc = Access::begin_admit_and_arm(bst, admit_guard, cq_h);
    if (admit_rc != SLC_OK) {
        const std::error_code ec = ::sluice::asio::make_error_code(admit_rc);
        post_completion_immediate(std::move(init_ref),
                                  [ec](HandlerT&& h) mutable {
                                      std::move(h)(ec, GuardT{});
                                  });
        return;
    }

    AsyncPermitOp* op_box = init_ref.ptr;
    arm_cancel_slot(op_box);

    slc_op_attrs_t raw_attrs{};
    (void)slc_op_attrs_init(&raw_attrs, sizeof(raw_attrs));
    raw_attrs.priority_key = opts.priority_key;
    raw_attrs.queue_deadline_ms = opts.queue_deadline_ms;
    raw_attrs.user_tag = opts.user_tag;
    raw_attrs.cq_or_null = cq_h;

    Access::inc_bound(bst);
    slc_lane_permit_t permit_if_ok{};
    slc_op_t op_handle = nullptr;
    const slc_err_t rc = slc_lane_acquire_permit_async(
        lane_h, opts.group.native_handle(), opts.ordinal, cls,
        &raw_attrs, &op_box->storage, static_cast<CqOpHeader*>(op_box),
        &permit_if_ok, &op_handle);
    if (rc != SLC_PENDING) {
        Access::dec_bound(bst);
    }
    auto fast_adopted = (rc == SLC_PENDING)
        ? std::pair<std::error_code, GuardT>{std::error_code{}, GuardT{}}
        : PermitGuardTraits<GuardT>::adopt(lane_h, rc, permit_if_ok);
    finish_async_init(op_box, init_ref, rc, op_handle,
                      [fast_ec = fast_adopted.first, guard = std::move(fast_adopted.second)](HandlerT&& h) mutable {
                          std::move(h)(fast_ec, std::move(guard));
                      });
}

template <typename GuardT, typename BridgeEx>
struct PermitInitiation {
    using StatePtr = std::shared_ptr<typename CqBridgeAccess<BridgeEx>::State>;
    slc_lane_t lane_h;
    StatePtr bridge_st;
    slc_lane_class_t cls;
    PermitAcquireOptions opts;

    template <typename Handler>
    void operator()(Handler&& handler) const & {
        if (!opts.op_pool.is_valid() ||
            CqBridgeAccess<BridgeEx>::validate_op_dispatch_state(bridge_st) != SLC_OK) {
            throw ::asio::system_error(
                ::sluice::asio::make_error_code(SLC_ERR_INVALID_ARG),
                "sluice::asio: invalid OpControlAllocator or bridge mode");
        }
        preflight_ex_and_run(
            std::forward<Handler>(handler),
            opts.target_engine,
            opts.assume_external_executor,
            [this](auto&& h, auto&& tex, TrackedOpGuard guard) {
                run_acquire_permit<GuardT, BridgeEx>(
                    std::forward<decltype(h)>(h), std::move(tex), std::move(guard),
                    lane_h, bridge_st, cls, opts);
            });
    }
};

template <typename GuardT, typename BridgeEx, typename VerifiedEx>
struct OneShotPermitInitiation {
    using StatePtr = std::shared_ptr<typename CqBridgeAccess<BridgeEx>::State>;
    slc_lane_t lane_h;
    StatePtr bridge_st;
    slc_lane_class_t cls;
    PermitAcquireOptions opts;
    TrackedOpGuard pre_guard;
    VerifiedEx pre_tracked_ex;

    OneShotPermitInitiation(slc_lane_t ln, StatePtr bst,
                            slc_lane_class_t c, PermitAcquireOptions o,
                            TrackedOpGuard guard, VerifiedEx tex)
        : lane_h(ln), bridge_st(std::move(bst)), cls(c), opts(o),
          pre_guard(std::move(guard)), pre_tracked_ex(std::move(tex)) {}

    OneShotPermitInitiation(const OneShotPermitInitiation&) = delete;
    OneShotPermitInitiation& operator=(const OneShotPermitInitiation&) = delete;
    OneShotPermitInitiation(OneShotPermitInitiation&&) = default;
    OneShotPermitInitiation& operator=(OneShotPermitInitiation&&) = default;

    template <typename Handler>
    void operator()(Handler&& handler) && {
        run_acquire_permit<GuardT, BridgeEx>(
            std::forward<Handler>(handler), std::move(pre_tracked_ex), std::move(pre_guard),
            lane_h, std::move(bridge_st), cls, opts);
    }
};

} // namespace detail

// --- 1. try_acquire (@SLUICE_1.4) ---
[[nodiscard]] inline ::sluice::cxx::Expected<::sluice::cxx::Lease, ::sluice::cxx::Error>
try_acquire(::sluice::cxx::GateRef gate,
            ::sluice::cxx::LaneClass cls,
            int64_t est_bytes,
            uint32_t ordinal = 0u,
            ::sluice::cxx::GroupRef group = {}) noexcept {
    return gate.try_acquire(cls, est_bytes, ordinal, group);
}

[[nodiscard]] inline ::sluice::cxx::Expected<::sluice::cxx::Lease, ::sluice::cxx::Error>
try_acquire(const ::sluice::cxx::ByteGate& gate,
            ::sluice::cxx::LaneClass cls,
            int64_t est_bytes,
            uint32_t ordinal = 0u,
            ::sluice::cxx::GroupRef group = {}) noexcept {
    return gate.try_acquire(cls, est_bytes, ordinal, group);
}

::sluice::cxx::Expected<::sluice::cxx::Lease, ::sluice::cxx::Error>
try_acquire(const ::sluice::cxx::ByteGate&&,
            ::sluice::cxx::LaneClass,
            int64_t,
            uint32_t = 0u,
            ::sluice::cxx::GroupRef = {}) = delete;

[[nodiscard]] inline slc_err_t try_acquire(::sluice::ByteGate& gate,
                                           ::sluice::TaskGroup* grp_or_null,
                                           uint32_t ordinal,
                                           slc_lane_class_t cls,
                                           int64_t est_bytes,
                                           ::sluice::LeaseGuard& out_lease) noexcept {
    // Integ-B-01: Strictly zero-wait probe. Never release an existing lease inside try_acquire;
    // reject non-empty out_lease immediately with SLC_ERR_INVALID_ARG without side effects.
    if (out_lease) {
        return SLC_ERR_INVALID_ARG;
    }
    slc_lease_token_t tok = 0u;
    const slc_err_t rc = slc_gate_try_acquire(
        gate.native_handle(),
        grp_or_null != nullptr ? grp_or_null->native_handle() : nullptr,
        ordinal, cls, est_bytes, &tok);
    if (rc == SLC_OK && tok != 0u) {
        out_lease = ::sluice::LeaseGuard(gate.native_handle(), tok);
    }
    return rc;
}

// --- 2. async_acquire_ex (callback path, @SLUICE_1.3) ---
template <typename CompletionToken>
auto async_acquire_ex(::sluice::cxx::GateRef gate,
                      ::sluice::cxx::LaneClass cls,
                      int64_t est_bytes,
                      const AcquireExOptions& opts,
                      CompletionToken&& token) {
    using Sig = void(std::error_code, ::sluice::cxx::Lease);
    const slc_lane_class_t raw_cls = static_cast<slc_lane_class_t>(cls);
#if defined(ASIO_HAS_CO_AWAIT)
    using InitRet = decltype(::asio::async_initiate<CompletionToken, Sig>(
        std::declval<detail::AcquireExInitiation<::sluice::cxx::Lease>>(), token));
    if constexpr (detail::is_asio_awaitable<InitRet>::value) {
        const slc_err_t pre_rc = opts.op_pool.is_valid() ? SLC_OK : SLC_ERR_INVALID_ARG;
        const slc_gate_t gh = gate.native_handle();
        auto make_os = [gh, raw_cls, est_bytes, opts](detail::TrackedOpGuard g, auto tex) {
            using VEx = std::decay_t<decltype(tex)>;
            return detail::OneShotAcquireExInitiation<VEx, ::sluice::cxx::Lease>(
                gh, raw_cls, est_bytes, opts, std::move(g), std::move(tex));
        };
        return detail::awaitable_ex_coro<InitRet, Sig>(
            pre_rc, opts.target_engine, opts.assume_external_executor,
            detail::NoBoundExecutorTag{}, std::move(make_os),
            std::forward<CompletionToken>(token));
    } else {
        return ::asio::async_initiate<CompletionToken, Sig>(
            detail::AcquireExInitiation<::sluice::cxx::Lease>{
                gate.native_handle(), raw_cls, est_bytes, opts},
            token);
    }
#else
    return ::asio::async_initiate<CompletionToken, Sig>(
        detail::AcquireExInitiation<::sluice::cxx::Lease>{
            gate.native_handle(), raw_cls, est_bytes, opts},
        token);
#endif
}

template <typename CompletionToken>
auto async_acquire_ex(const ::sluice::cxx::ByteGate& gate,
                      ::sluice::cxx::LaneClass cls,
                      int64_t est_bytes,
                      const AcquireExOptions& opts,
                      CompletionToken&& token) {
    return async_acquire_ex(gate.ref(), cls, est_bytes, opts, std::forward<CompletionToken>(token));
}

template <typename CompletionToken>
auto async_acquire_ex(const ::sluice::cxx::ByteGate&&,
                      ::sluice::cxx::LaneClass,
                      int64_t,
                      const AcquireExOptions&,
                      CompletionToken&&) = delete;

// --- 3. async_acquire_ex (CQ bridge path, @SLUICE_1.3, 0 @SLUICE_1.4) ---
template <typename BridgeEx, typename CompletionToken>
auto async_acquire_ex(::sluice::cxx::GateRef gate,
                      basic_cq_asio_bridge<BridgeEx>& bridge,
                      ::sluice::cxx::LaneClass cls,
                      int64_t est_bytes,
                      const AcquireExOptions& opts,
                      CompletionToken&& token) {
    using Sig = void(std::error_code, ::sluice::cxx::Lease);
    const slc_lane_class_t raw_cls = static_cast<slc_lane_class_t>(cls);
    auto bst = detail::CqBridgeAccess<BridgeEx>::get_state(bridge);
#if defined(ASIO_HAS_CO_AWAIT)
    using InitRet = decltype(::asio::async_initiate<CompletionToken, Sig>(
        std::declval<detail::AcquireExCqInitiation<BridgeEx>>(), token));
    if constexpr (detail::is_asio_awaitable<InitRet>::value) {
        slc_err_t pre_rc = opts.op_pool.is_valid() ? SLC_OK : SLC_ERR_INVALID_ARG;
        if (pre_rc == SLC_OK) {
            pre_rc = detail::CqBridgeAccess<BridgeEx>::validate_op_dispatch_state(bst);
        }
        const slc_gate_t gh = gate.native_handle();
        auto make_os = [gh, bst = std::move(bst), raw_cls, est_bytes, opts](
                           detail::TrackedOpGuard g, auto tex) mutable {
            using VEx = std::decay_t<decltype(tex)>;
            return detail::OneShotAcquireExCqInitiation<BridgeEx, VEx>(
                gh, std::move(bst), raw_cls, est_bytes, opts, std::move(g), std::move(tex));
        };
        return detail::awaitable_ex_coro<InitRet, Sig>(
            pre_rc, opts.target_engine, opts.assume_external_executor,
            detail::NoBoundExecutorTag{}, std::move(make_os),
            std::forward<CompletionToken>(token));
    } else {
        return ::asio::async_initiate<CompletionToken, Sig>(
            detail::AcquireExCqInitiation<BridgeEx>{
                gate.native_handle(), std::move(bst), raw_cls, est_bytes, opts},
            token);
    }
#else
    return ::asio::async_initiate<CompletionToken, Sig>(
        detail::AcquireExCqInitiation<BridgeEx>{
            gate.native_handle(), std::move(bst), raw_cls, est_bytes, opts},
        token);
#endif
}

template <typename BridgeEx, typename CompletionToken>
auto async_acquire_ex(const ::sluice::cxx::ByteGate& gate,
                      basic_cq_asio_bridge<BridgeEx>& bridge,
                      ::sluice::cxx::LaneClass cls,
                      int64_t est_bytes,
                      const AcquireExOptions& opts,
                      CompletionToken&& token) {
    return async_acquire_ex(
        gate.ref(), bridge, cls, est_bytes, opts, std::forward<CompletionToken>(token));
}

template <typename BridgeEx, typename CompletionToken>
auto async_acquire_ex(const ::sluice::cxx::ByteGate&&,
                      basic_cq_asio_bridge<BridgeEx>&,
                      ::sluice::cxx::LaneClass,
                      int64_t,
                      const AcquireExOptions&,
                      CompletionToken&&) = delete;

// --- 4. async_acquire_ex (legacy sluice::ByteGate&, @SLUICE_1.3) ---
template <typename CompletionToken>
auto async_acquire_ex(::sluice::ByteGate& gate,
                      slc_lane_class_t cls,
                      int64_t est_bytes,
                      const AcquireExOptions& opts,
                      CompletionToken&& token) {
    using Sig = void(std::error_code, ::sluice::LeaseGuard);
#if defined(ASIO_HAS_CO_AWAIT)
    using InitRet = decltype(::asio::async_initiate<CompletionToken, Sig>(
        std::declval<detail::AcquireExInitiation<::sluice::LeaseGuard>>(), token));
    if constexpr (detail::is_asio_awaitable<InitRet>::value) {
        const slc_err_t pre_rc = opts.op_pool.is_valid() ? SLC_OK : SLC_ERR_INVALID_ARG;
        const slc_gate_t gh = gate.native_handle();
        auto make_os = [gh, cls, est_bytes, opts](detail::TrackedOpGuard g, auto tex) {
            using VEx = std::decay_t<decltype(tex)>;
            return detail::OneShotAcquireExInitiation<VEx, ::sluice::LeaseGuard>(
                gh, cls, est_bytes, opts, std::move(g), std::move(tex));
        };
        return detail::awaitable_ex_coro<InitRet, Sig>(
            pre_rc, opts.target_engine, opts.assume_external_executor,
            detail::NoBoundExecutorTag{}, std::move(make_os),
            std::forward<CompletionToken>(token));
    } else {
        return ::asio::async_initiate<CompletionToken, Sig>(
            detail::AcquireExInitiation<::sluice::LeaseGuard>{
                gate.native_handle(), cls, est_bytes, opts},
            token);
    }
#else
    return ::asio::async_initiate<CompletionToken, Sig>(
        detail::AcquireExInitiation<::sluice::LeaseGuard>{
            gate.native_handle(), cls, est_bytes, opts},
        token);
#endif
}

// --- 5. async_with_permit_ex (@SLUICE_1.3, 0 @SLUICE_1.4) ---
template <typename SyncLeafFn, typename CompletionToken>
auto async_with_permit_ex(::sluice::cxx::LaneRef lane,
                          ::sluice::cxx::LaneClass cls,
                          const LaneExOptions& opts,
                          SyncLeafFn&& leaf_fn,
                          CompletionToken&& token) {
    using DecayFn = std::decay_t<SyncLeafFn>;
    static_assert(std::is_nothrow_invocable_v<DecayFn&, uint32_t, void*>,
                  "SyncLeafFn must be nothrow invocable with (uint32_t permit_id, void* permit_ctx)");
    using LeafRet = typename std::invoke_result<DecayFn&, uint32_t, void*>::type;
    static_assert(std::is_void_v<LeafRet> ||
                      std::is_same_v<LeafRet, slc_err_t> ||
                      std::is_same_v<LeafRet, ::sluice::cxx::Status>,
                  "SyncLeafFn must return void, slc_err_t, or sluice::cxx::Status");
    using Sig = void(std::error_code, slc_err_t);
    const slc_lane_class_t raw_cls = static_cast<slc_lane_class_t>(cls);
#if defined(ASIO_HAS_CO_AWAIT)
    using InitRet = decltype(::asio::async_initiate<CompletionToken, Sig>(
        std::declval<detail::LaneExInitiation<DecayFn>>(), token));
    if constexpr (detail::is_asio_awaitable<InitRet>::value) {
        const slc_err_t pre_rc = opts.op_pool.is_valid() ? SLC_OK : SLC_ERR_INVALID_ARG;
        const slc_lane_t lh = lane.native_handle();
        auto make_os = [lh, raw_cls, opts, fn = DecayFn(std::forward<SyncLeafFn>(leaf_fn))](
                           detail::TrackedOpGuard g, auto tex) mutable {
            using VEx = std::decay_t<decltype(tex)>;
            return detail::OneShotLaneExInitiation<DecayFn, VEx>(
                lh, raw_cls, opts, std::move(fn), std::move(g), std::move(tex));
        };
        return detail::awaitable_ex_coro<InitRet, Sig>(
            pre_rc, opts.target_engine, opts.assume_external_executor,
            detail::NoBoundExecutorTag{}, std::move(make_os),
            std::forward<CompletionToken>(token));
    } else {
        return ::asio::async_initiate<CompletionToken, Sig>(
            detail::LaneExInitiation<DecayFn>{
                lane.native_handle(), raw_cls, opts, std::forward<SyncLeafFn>(leaf_fn)},
            token);
    }
#else
    return ::asio::async_initiate<CompletionToken, Sig>(
        detail::LaneExInitiation<DecayFn>{
            lane.native_handle(), raw_cls, opts, std::forward<SyncLeafFn>(leaf_fn)},
        token);
#endif
}

template <typename SyncLeafFn, typename CompletionToken>
auto async_with_permit_ex(const ::sluice::cxx::ResourceLane& lane,
                          ::sluice::cxx::LaneClass cls,
                          const LaneExOptions& opts,
                          SyncLeafFn&& leaf_fn,
                          CompletionToken&& token) {
    return async_with_permit_ex(
        lane.ref(), cls, opts, std::forward<SyncLeafFn>(leaf_fn),
        std::forward<CompletionToken>(token));
}

template <typename SyncLeafFn, typename CompletionToken>
auto async_with_permit_ex(const ::sluice::cxx::ResourceLane&&,
                          ::sluice::cxx::LaneClass,
                          const LaneExOptions&,
                          SyncLeafFn&&,
                          CompletionToken&&) = delete;

template <typename SyncLeafFn, typename CompletionToken>
auto async_with_permit_ex(::sluice::ResourceLane& lane,
                          slc_lane_class_t cls,
                          const LaneExOptions& opts,
                          SyncLeafFn&& leaf_fn,
                          CompletionToken&& token) {
    return async_with_permit_ex(
        ::sluice::cxx::LaneRef::from_native(lane.native_handle()),
        static_cast<::sluice::cxx::LaneClass>(cls),
        opts,
        std::forward<SyncLeafFn>(leaf_fn),
        std::forward<CompletionToken>(token));
}

// --- 6. try_acquire_permit & async_acquire_permit (@SLUICE_1.4) ---
[[nodiscard]] inline ::sluice::cxx::Expected<::sluice::cxx::PermitGuard, ::sluice::cxx::Error>
try_acquire_permit(::sluice::cxx::TokenLaneRef lane,
                   ::sluice::cxx::LaneClass cls,
                   uint32_t ordinal = 0u,
                   ::sluice::cxx::GroupRef group = {}) noexcept {
    return lane.try_acquire_permit(cls, ordinal, group);
}

[[nodiscard]] inline ::sluice::cxx::Expected<::sluice::cxx::PermitGuard, ::sluice::cxx::Error>
try_acquire_permit(const ::sluice::cxx::TokenResourceLane& lane,
                   ::sluice::cxx::LaneClass cls,
                   uint32_t ordinal = 0u,
                   ::sluice::cxx::GroupRef group = {}) noexcept {
    return lane.try_acquire_permit(cls, ordinal, group);
}

::sluice::cxx::Expected<::sluice::cxx::PermitGuard, ::sluice::cxx::Error>
try_acquire_permit(const ::sluice::cxx::TokenResourceLane&&,
                   ::sluice::cxx::LaneClass,
                   uint32_t = 0u,
                   ::sluice::cxx::GroupRef = {}) = delete;

template <typename PermitT>
[[nodiscard]] inline ::sluice::cxx::Expected<::sluice::cxx::TypedPermitGuard<PermitT>, ::sluice::cxx::Error>
try_acquire_permit(::sluice::cxx::TypedTokenLaneRef<PermitT> lane,
                   ::sluice::cxx::LaneClass cls,
                   uint32_t ordinal = 0u,
                   ::sluice::cxx::GroupRef group = {}) noexcept {
    return lane.try_acquire_permit(cls, ordinal, group);
}

template <typename PermitT>
[[nodiscard]] inline ::sluice::cxx::Expected<::sluice::cxx::TypedPermitGuard<PermitT>, ::sluice::cxx::Error>
try_acquire_permit(const ::sluice::cxx::TypedTokenResourceLane<PermitT>& lane,
                   ::sluice::cxx::LaneClass cls,
                   uint32_t ordinal = 0u,
                   ::sluice::cxx::GroupRef group = {}) noexcept {
    return lane.try_acquire_permit(cls, ordinal, group);
}

template <typename PermitT>
auto try_acquire_permit(const ::sluice::cxx::TypedTokenResourceLane<PermitT>&&,
                        ::sluice::cxx::LaneClass,
                        uint32_t = 0u,
                        ::sluice::cxx::GroupRef = {}) = delete;

template <typename BridgeEx, typename CompletionToken>
auto async_acquire_permit(::sluice::cxx::TokenLaneRef lane,
                          basic_cq_asio_bridge<BridgeEx>& bridge,
                          ::sluice::cxx::LaneClass cls,
                          const PermitAcquireOptions& opts,
                          CompletionToken&& token) {
    using GuardT = ::sluice::cxx::PermitGuard;
    using Sig = void(std::error_code, GuardT);
    const slc_lane_class_t raw_cls = static_cast<slc_lane_class_t>(cls);
    auto bst = detail::CqBridgeAccess<BridgeEx>::get_state(bridge);
#if defined(ASIO_HAS_CO_AWAIT)
    using InitRet = decltype(::asio::async_initiate<CompletionToken, Sig>(
        std::declval<detail::PermitInitiation<GuardT, BridgeEx>>(), token));
    if constexpr (detail::is_asio_awaitable<InitRet>::value) {
        slc_err_t pre_rc = opts.op_pool.is_valid() ? SLC_OK : SLC_ERR_INVALID_ARG;
        if (pre_rc == SLC_OK) {
            pre_rc = detail::CqBridgeAccess<BridgeEx>::validate_op_dispatch_state(bst);
        }
        const slc_lane_t lh = lane.native_handle();
        auto make_os = [lh, bst = std::move(bst), raw_cls, opts](
                           detail::TrackedOpGuard g, auto tex) mutable {
            using VEx = std::decay_t<decltype(tex)>;
            return detail::OneShotPermitInitiation<GuardT, BridgeEx, VEx>(
                lh, std::move(bst), raw_cls, opts, std::move(g), std::move(tex));
        };
        return detail::awaitable_ex_coro<InitRet, Sig>(
            pre_rc, opts.target_engine, opts.assume_external_executor,
            detail::NoBoundExecutorTag{}, std::move(make_os),
            std::forward<CompletionToken>(token));
    } else {
        return ::asio::async_initiate<CompletionToken, Sig>(
            detail::PermitInitiation<GuardT, BridgeEx>{
                lane.native_handle(), std::move(bst), raw_cls, opts},
            token);
    }
#else
    return ::asio::async_initiate<CompletionToken, Sig>(
        detail::PermitInitiation<GuardT, BridgeEx>{
            lane.native_handle(), std::move(bst), raw_cls, opts},
        token);
#endif
}

template <typename BridgeEx, typename CompletionToken>
auto async_acquire_permit(const ::sluice::cxx::TokenResourceLane& lane,
                          basic_cq_asio_bridge<BridgeEx>& bridge,
                          ::sluice::cxx::LaneClass cls,
                          const PermitAcquireOptions& opts,
                          CompletionToken&& token) {
    return async_acquire_permit(
        lane.ref(), bridge, cls, opts, std::forward<CompletionToken>(token));
}

template <typename BridgeEx, typename CompletionToken>
auto async_acquire_permit(const ::sluice::cxx::TokenResourceLane&&,
                          basic_cq_asio_bridge<BridgeEx>&,
                          ::sluice::cxx::LaneClass,
                          const PermitAcquireOptions&,
                          CompletionToken&&) = delete;

template <typename PermitT, typename BridgeEx, typename CompletionToken>
auto async_acquire_permit(::sluice::cxx::TypedTokenLaneRef<PermitT> lane,
                          basic_cq_asio_bridge<BridgeEx>& bridge,
                          ::sluice::cxx::LaneClass cls,
                          const PermitAcquireOptions& opts,
                          CompletionToken&& token) {
    using GuardT = ::sluice::cxx::TypedPermitGuard<PermitT>;
    using Sig = void(std::error_code, GuardT);
    const slc_lane_class_t raw_cls = static_cast<slc_lane_class_t>(cls);
    auto bst = detail::CqBridgeAccess<BridgeEx>::get_state(bridge);
#if defined(ASIO_HAS_CO_AWAIT)
    using InitRet = decltype(::asio::async_initiate<CompletionToken, Sig>(
        std::declval<detail::PermitInitiation<GuardT, BridgeEx>>(), token));
    if constexpr (detail::is_asio_awaitable<InitRet>::value) {
        slc_err_t pre_rc = opts.op_pool.is_valid() ? SLC_OK : SLC_ERR_INVALID_ARG;
        if (pre_rc == SLC_OK) {
            pre_rc = detail::CqBridgeAccess<BridgeEx>::validate_op_dispatch_state(bst);
        }
        const slc_lane_t lh = lane.native_handle();
        auto make_os = [lh, bst = std::move(bst), raw_cls, opts](
                           detail::TrackedOpGuard g, auto tex) mutable {
            using VEx = std::decay_t<decltype(tex)>;
            return detail::OneShotPermitInitiation<GuardT, BridgeEx, VEx>(
                lh, std::move(bst), raw_cls, opts, std::move(g), std::move(tex));
        };
        return detail::awaitable_ex_coro<InitRet, Sig>(
            pre_rc, opts.target_engine, opts.assume_external_executor,
            detail::NoBoundExecutorTag{}, std::move(make_os),
            std::forward<CompletionToken>(token));
    } else {
        return ::asio::async_initiate<CompletionToken, Sig>(
            detail::PermitInitiation<GuardT, BridgeEx>{
                lane.native_handle(), std::move(bst), raw_cls, opts},
            token);
    }
#else
    return ::asio::async_initiate<CompletionToken, Sig>(
        detail::PermitInitiation<GuardT, BridgeEx>{
            lane.native_handle(), std::move(bst), raw_cls, opts},
        token);
#endif
}

template <typename PermitT, typename BridgeEx, typename CompletionToken>
auto async_acquire_permit(const ::sluice::cxx::TypedTokenResourceLane<PermitT>& lane,
                          basic_cq_asio_bridge<BridgeEx>& bridge,
                          ::sluice::cxx::LaneClass cls,
                          const PermitAcquireOptions& opts,
                          CompletionToken&& token) {
    return async_acquire_permit(
        lane.ref(), bridge, cls, opts, std::forward<CompletionToken>(token));
}

template <typename PermitT, typename BridgeEx, typename CompletionToken>
auto async_acquire_permit(const ::sluice::cxx::TypedTokenResourceLane<PermitT>&&,
                          basic_cq_asio_bridge<BridgeEx>&,
                          ::sluice::cxx::LaneClass,
                          const PermitAcquireOptions&,
                          CompletionToken&&) = delete;


} // namespace asio
} // namespace sluice

#endif // SLUICE_ASIO_OPS_HPP
