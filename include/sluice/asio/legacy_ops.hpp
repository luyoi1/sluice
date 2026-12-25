#ifndef SLUICE_ASIO_LEGACY_OPS_HPP
#define SLUICE_ASIO_LEGACY_OPS_HPP

#include <sluice/asio/executor.hpp>
#include <sluice/cxx/gate.hpp>
#include <sluice/cxx/lane.hpp>

namespace sluice {
namespace asio {
namespace detail {

// ============================================================================
// SLUICE_1.0 legacy async_acquire & async_with_permit initiations
// ============================================================================

template <typename Handler, typename TrackedEx>
void run_acquire_1_0(Handler&& handler, TrackedEx tracked_ex, TrackedOpGuard op_guard,
                     slc_gate_t g, slc_group_t grp, uint32_t ord,
                     slc_lane_class_t c, int64_t bytes) {
    using HandlerT = typename std::decay<Handler>::type;
    using HandlerAlloc = ::asio::associated_allocator_t<HandlerT>;

    struct AsyncAcquireOp : OpControlBase<AsyncAcquireOp, HandlerT, TrackedEx, HandlerAlloc> {
        using Base [[maybe_unused]] = OpControlBase<AsyncAcquireOp, HandlerT, TrackedEx, HandlerAlloc>;
        slc_gate_t gate = nullptr;
        slc_err_t res_ec = SLC_OK;
        slc_lease_token_t res_tok = 0u;

        AsyncAcquireOp(typename Base::PayloadHandle pl, typename Base::PostExType pex,
                       typename Base::CancSlot s, slc_gate_t gt)
            noexcept(std::is_nothrow_move_constructible_v<typename Base::PostExType>)
            : Base(std::move(pl), std::move(pex), std::move(s), OpControlAllocator{}), gate(gt) {}

        auto make_handoff_dispatch() noexcept {
            const slc_err_t ec = res_ec;
            const slc_lease_token_t tok = res_tok;
            res_tok = 0u;
            LeaseGuard lease((ec == SLC_OK && tok != 0u) ? gate : nullptr,
                             (ec == SLC_OK) ? tok : 0u);
            return [ec, lease = std::move(lease)](HandlerT&& h) mutable {
                std::move(h)(ec, std::move(lease));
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
    auto init_ref = create_control<AsyncAcquireOp>(
        OpControlAllocator{}, std::move(pl), std::move(post_ex), std::move(slot), g);
    AsyncAcquireOp* op_box = init_ref.ptr;
    arm_cancel_slot(op_box);

    auto on_done = [](void* ctx, slc_err_t ec, slc_lease_token_t tok) noexcept {
#if defined(SLUICE_ENABLE_TEST_HOOKS)
        ScopedTestL0DoneCb l0_scope{};
#endif
        auto* op = static_cast<AsyncAcquireOp*>(ctx);
        op->res_ec = ec;
        op->res_tok = tok;
        complete_from_l0(op);
    };

    slc_lease_token_t lease_if_ok = 0;
    slc_op_t op_handle = nullptr;
    slc_err_t rc = slc_gate_acquire_async(g, grp, ord, c, bytes,
                                          &op_box->storage, on_done, op_box,
                                          &lease_if_ok, &op_handle);
    LeaseGuard fast_lease(
        (rc == SLC_OK && lease_if_ok != 0) ? g : nullptr,
        (rc == SLC_OK) ? lease_if_ok : 0);
    finish_async_init(op_box, init_ref, rc, op_handle,
                      [rc, lease = std::move(fast_lease)](HandlerT&& h) mutable {
                          std::move(h)(rc, std::move(lease));
                      });
}

struct AcquireInitiation {
    using executor_type = ::asio::system_executor;

    executor_type get_executor() const noexcept {
        return ::asio::system_executor{};
    }

    template <typename Handler>
    void operator()(Handler&& handler, slc_gate_t g, slc_group_t grp, uint32_t ord,
                    slc_lane_class_t c, int64_t bytes) const {
        auto assoc_ex = ::asio::get_associated_executor(handler, ::asio::system_executor{});
        slc_engine_t target_eng = query_sluice_engine(assoc_ex);
        TrackedOpGuard op_guard;
        if (target_eng != nullptr) {
            const slc_err_t track_rc = slc_engine_track_op_begin(target_eng);
            if (track_rc != SLC_OK) {
                throw ::asio::system_error(
                    ::sluice::asio::make_error_code(track_rc),
                    "sluice::asio target engine rejected initiation");
            }
            op_guard = TrackedOpGuard(target_eng);
        }
#if defined(SLUICE_ENABLE_TEST_HOOKS)
        if (target_eng != nullptr) {
            if (auto hook = test_before_clone_hook().load(std::memory_order_acquire)) {
                hook();
            }
        }
#endif
        bool cloned = false;
        auto tracked_ex = make_tracked_ex(std::move(assoc_ex), target_eng, &cloned);
        if (!verify_tracked_sluice_work(tracked_ex, target_eng, cloned)) {
            op_guard.reset();
            throw ::asio::system_error(
                ::sluice::asio::make_error_code(SLC_ERR_ENGINE_CLOSING),
                "sluice::asio target engine rejected tracked work clone");
        }
        run_acquire_1_0(std::forward<Handler>(handler), std::move(tracked_ex),
                        std::move(op_guard), g, grp, ord, c, bytes);
    }
};

// Move-only one-shot initiation for 1.0 awaitable_acquire_coro (0 make_shared, conditional noexcept).
struct OneShotAcquireInitiation {
    using executor_type = ::asio::system_executor;

    TrackedOpGuard pre_guard;

    explicit OneShotAcquireInitiation(TrackedOpGuard g) noexcept : pre_guard(std::move(g)) {}
    OneShotAcquireInitiation(const OneShotAcquireInitiation&) = delete;
    OneShotAcquireInitiation& operator=(const OneShotAcquireInitiation&) = delete;
    OneShotAcquireInitiation(OneShotAcquireInitiation&&) = default;
    OneShotAcquireInitiation& operator=(OneShotAcquireInitiation&&) = default;

    executor_type get_executor() const noexcept {
        return ::asio::system_executor{};
    }

    template <typename Handler>
    void operator()(Handler&& handler, slc_gate_t g, slc_group_t grp, uint32_t ord,
                    slc_lane_class_t c, int64_t bytes) && {
        auto assoc_ex = ::asio::get_associated_executor(handler, ::asio::system_executor{});
        slc_engine_t target_eng = query_sluice_engine(assoc_ex);
        TrackedOpGuard op_guard = std::move(pre_guard);
        if (op_guard.engine == nullptr && target_eng != nullptr) {
            const slc_err_t track_rc = slc_engine_track_op_begin(target_eng);
            if (track_rc != SLC_OK) {
                throw ::asio::system_error(
                    ::sluice::asio::make_error_code(track_rc),
                    "sluice::asio target engine rejected initiation");
            }
            op_guard = TrackedOpGuard(target_eng);
        }
#if defined(SLUICE_ENABLE_TEST_HOOKS)
        if (target_eng != nullptr) {
            if (auto hook = test_before_clone_hook().load(std::memory_order_acquire)) {
                hook();
            }
        }
#endif
        bool cloned = false;
        auto tracked_ex = make_tracked_ex(std::move(assoc_ex), target_eng, &cloned);
        if (!verify_tracked_sluice_work(tracked_ex, target_eng, cloned)) {
            op_guard.reset();
            throw ::asio::system_error(
                ::sluice::asio::make_error_code(SLC_ERR_ENGINE_CLOSING),
                "sluice::asio target engine rejected tracked work clone");
        }
        run_acquire_1_0(std::forward<Handler>(handler), std::move(tracked_ex),
                        std::move(op_guard), g, grp, ord, c, bytes);
    }
};

template <typename DecayFn, typename Handler, typename TrackedEx>
void run_lane_1_0(Handler&& handler, TrackedEx tracked_ex, TrackedOpGuard op_guard,
                  slc_lane_t l, slc_group_t grp, uint32_t ord,
                  slc_lane_class_t c, DecayFn fn) {
    using HandlerT = typename std::decay<Handler>::type;
    using HandlerAlloc = ::asio::associated_allocator_t<HandlerT>;

    struct AsyncLaneOp : OpControlBase<AsyncLaneOp, HandlerT, TrackedEx, HandlerAlloc> {
        using Base [[maybe_unused]] = OpControlBase<AsyncLaneOp, HandlerT, TrackedEx, HandlerAlloc>;
        std::optional<DecayFn> leaf;
        slc_err_t res_op_ec = SLC_OK;
        slc_err_t res_leaf_rc = SLC_OK;

        AsyncLaneOp(typename Base::PayloadHandle pl, typename Base::PostExType pex,
                    typename Base::CancSlot s, DecayFn&& lf)
            : Base(std::move(pl), std::move(pex), std::move(s), OpControlAllocator{}),
              leaf(std::in_place, std::move(lf)) {}

        void reset_leaf() noexcept {
            leaf.reset();
        }

        auto make_handoff_dispatch() noexcept {
            const slc_err_t op_ec = res_op_ec;
            const slc_err_t leaf_rc = res_leaf_rc;
            return [op_ec, leaf_rc](HandlerT&& h) mutable {
                std::move(h)(op_ec, leaf_rc);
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
    auto init_ref = create_control<AsyncLaneOp>(
        OpControlAllocator{}, std::move(pl), std::move(post_ex), std::move(slot), std::move(fn));
    AsyncLaneOp* op_box = init_ref.ptr;
    arm_cancel_slot(op_box);

    auto leaf_trampoline = [](uint32_t permit_id, void* permit_ctx, void* ctx) noexcept -> slc_err_t {
        auto* b = static_cast<AsyncLaneOp*>(ctx);
        if constexpr (std::is_void<typename std::invoke_result<DecayFn&, uint32_t, void*>::type>::value) {
            (*b->leaf)(permit_id, permit_ctx);
            return SLC_OK;
        } else {
            return (*b->leaf)(permit_id, permit_ctx);
        }
    };

    // P1-B02: NEVER call leaf.reset() or user allocator inside L0 done_cb; defer to completion handler.
    auto on_done = [](void* ctx, slc_err_t op_ec, slc_err_t leaf_rc) noexcept {
#if defined(SLUICE_ENABLE_TEST_HOOKS)
        ScopedTestL0DoneCb l0_scope{};
#endif
        auto* op = static_cast<AsyncLaneOp*>(ctx);
        op->res_op_ec = op_ec;
        op->res_leaf_rc = leaf_rc;
        complete_from_l0(op);
    };

    slc_err_t leaf_rc_if_ok = SLC_OK;
    slc_op_t op_handle = nullptr;
    slc_err_t rc = slc_lane_run_async(l, grp, ord, c, &op_box->storage,
                                      leaf_trampoline, op_box, on_done, op_box,
                                      &leaf_rc_if_ok, &op_handle);
    const slc_err_t fast_leaf_rc = (rc == SLC_OK) ? leaf_rc_if_ok : SLC_OK;
    finish_async_init(op_box, init_ref, rc, op_handle,
                      [rc, fast_leaf_rc](HandlerT&& h) mutable {
                          std::move(h)(rc, fast_leaf_rc);
                      });
}

template <typename DecayFn>
struct LaneInitiation {
    using executor_type = ::asio::system_executor;

    executor_type get_executor() const noexcept {
        return ::asio::system_executor{};
    }

    template <typename Handler>
    void operator()(Handler&& handler, slc_lane_t l, slc_group_t grp, uint32_t ord,
                    slc_lane_class_t c, DecayFn fn) const {
        auto assoc_ex = ::asio::get_associated_executor(handler, ::asio::system_executor{});
        slc_engine_t target_eng = query_sluice_engine(assoc_ex);
        TrackedOpGuard op_guard;
        if (target_eng != nullptr) {
            const slc_err_t track_rc = slc_engine_track_op_begin(target_eng);
            if (track_rc != SLC_OK) {
                throw ::asio::system_error(
                    ::sluice::asio::make_error_code(track_rc),
                    "sluice::asio target engine rejected initiation");
            }
            op_guard = TrackedOpGuard(target_eng);
        }
#if defined(SLUICE_ENABLE_TEST_HOOKS)
        if (target_eng != nullptr) {
            if (auto hook = test_before_clone_hook().load(std::memory_order_acquire)) {
                hook();
            }
        }
#endif
        bool cloned = false;
        auto tracked_ex = make_tracked_ex(std::move(assoc_ex), target_eng, &cloned);
        if (!verify_tracked_sluice_work(tracked_ex, target_eng, cloned)) {
            op_guard.reset();
            throw ::asio::system_error(
                ::sluice::asio::make_error_code(SLC_ERR_ENGINE_CLOSING),
                "sluice::asio target engine rejected tracked work clone");
        }
        run_lane_1_0<DecayFn>(std::forward<Handler>(handler), std::move(tracked_ex),
                              std::move(op_guard), l, grp, ord, c, std::move(fn));
    }
};

template <typename DecayFn>
struct OneShotLaneInitiation {
    using executor_type = ::asio::system_executor;

    TrackedOpGuard pre_guard;

    explicit OneShotLaneInitiation(TrackedOpGuard g) noexcept : pre_guard(std::move(g)) {}
    OneShotLaneInitiation(const OneShotLaneInitiation&) = delete;
    OneShotLaneInitiation& operator=(const OneShotLaneInitiation&) = delete;
    OneShotLaneInitiation(OneShotLaneInitiation&&) = default;
    OneShotLaneInitiation& operator=(OneShotLaneInitiation&&) = default;

    executor_type get_executor() const noexcept {
        return ::asio::system_executor{};
    }

    template <typename Handler>
    void operator()(Handler&& handler, slc_lane_t l, slc_group_t grp, uint32_t ord,
                    slc_lane_class_t c, DecayFn fn) && {
        auto assoc_ex = ::asio::get_associated_executor(handler, ::asio::system_executor{});
        slc_engine_t target_eng = query_sluice_engine(assoc_ex);
        TrackedOpGuard op_guard = std::move(pre_guard);
        if (op_guard.engine == nullptr && target_eng != nullptr) {
            const slc_err_t track_rc = slc_engine_track_op_begin(target_eng);
            if (track_rc != SLC_OK) {
                throw ::asio::system_error(
                    ::sluice::asio::make_error_code(track_rc),
                    "sluice::asio target engine rejected initiation");
            }
            op_guard = TrackedOpGuard(target_eng);
        }
#if defined(SLUICE_ENABLE_TEST_HOOKS)
        if (target_eng != nullptr) {
            if (auto hook = test_before_clone_hook().load(std::memory_order_acquire)) {
                hook();
            }
        }
#endif
        bool cloned = false;
        auto tracked_ex = make_tracked_ex(std::move(assoc_ex), target_eng, &cloned);
        if (!verify_tracked_sluice_work(tracked_ex, target_eng, cloned)) {
            op_guard.reset();
            throw ::asio::system_error(
                ::sluice::asio::make_error_code(SLC_ERR_ENGINE_CLOSING),
                "sluice::asio target engine rejected tracked work clone");
        }
        run_lane_1_0<DecayFn>(std::forward<Handler>(handler), std::move(tracked_ex),
                              std::move(op_guard), l, grp, ord, c, std::move(fn));
    }
};

#if defined(ASIO_HAS_CO_AWAIT)
template <typename T>
struct is_asio_awaitable : std::false_type {};

template <typename T, typename Ex>
struct is_asio_awaitable<::asio::awaitable<T, Ex>> : std::true_type {};

template <typename T>
struct awaitable_traits;

template <typename T, typename Ex>
struct awaitable_traits<::asio::awaitable<T, Ex>> {
    using value_type = T;
    using executor_type = Ex;
};

template <typename T, typename ExpectedSig, typename = void>
struct is_deferred_with_sig : std::false_type {};

template <typename T, typename ExpectedSig>
struct is_deferred_with_sig<
    T, ExpectedSig,
    typename std::enable_if<::asio::is_deferred<T>::value>::type>
    : std::is_same<::asio::completion_signature_of_t<T>, ExpectedSig> {};

#if SLUICE_ASIO_HAS_LEGACY_DEFERRED_ADAPTER
template <typename T>
struct is_awaitable_handler : std::false_type {};

template <typename Sig, typename Ex, typename Enable>
struct is_awaitable_handler<::asio::detail::awaitable_async_op_handler<Sig, Ex, Enable>>
    : std::true_type {};

template <typename Handler3>
struct DeferredExceptAdapter {
    std::shared_ptr<std::optional<Handler3>> shared_h;

    using executor_type = ::asio::associated_executor_t<Handler3, ::asio::system_executor>;
    using allocator_type = ::asio::associated_allocator_t<Handler3>;
    using cancellation_slot_type = ::asio::associated_cancellation_slot_t<Handler3>;

    executor_type get_executor() const noexcept {
        return ::asio::get_associated_executor(**shared_h, ::asio::system_executor{});
    }

    allocator_type get_allocator() const noexcept {
        return ::asio::get_associated_allocator(**shared_h);
    }

    cancellation_slot_type get_cancellation_slot() const noexcept {
        return ::asio::get_associated_cancellation_slot(**shared_h);
    }

    template <typename... Args>
    void operator()(Args&&... args) {
        struct ResetGuard {
            std::shared_ptr<std::optional<Handler3>> ptr;
            ~ResetGuard() noexcept {
                if (ptr) {
                    ptr->reset();
                }
            }
        } guard{std::move(shared_h)};
        std::move(**guard.ptr)(std::exception_ptr{}, std::forward<Args>(args)...);
    }
};

template <typename InnerDeferred, typename Arg0, typename Arg1>
class DeferredSluiceOp {
public:
    explicit DeferredSluiceOp(InnerDeferred inner)
        : inner_(std::move(inner)) {}

    ::asio::detail::async_operation_probe_result
    operator()(::asio::detail::async_operation_probe) const noexcept {
        return {};
    }

    ::asio::detail::completion_signature_probe_result<void(std::exception_ptr, Arg0, Arg1)>
    operator()(::asio::detail::completion_signature_probe) const noexcept {
        return {};
    }

    template <typename CompletionToken,
              typename TokT = typename std::decay<CompletionToken>::type,
              typename = typename std::enable_if<
                  !std::is_same<TokT, ::asio::detail::async_operation_probe>::value &&
                  !std::is_same<TokT, ::asio::detail::completion_signature_probe>::value &&
                  !::asio::is_deferred<TokT>::value &&
                  std::is_invocable<TokT&&, std::exception_ptr, Arg0, Arg1>::value>::type>
    void operator()(CompletionToken&& tok) && {
        invoke_with_except_adapter(
            [this](auto adapter) {
                std::move(inner_)(std::move(adapter));
            },
            std::forward<CompletionToken>(tok));
    }

    template <typename CompletionToken,
              typename TokT = typename std::decay<CompletionToken>::type,
              typename = typename std::enable_if<
                  !std::is_same<TokT, ::asio::detail::async_operation_probe>::value &&
                  !std::is_same<TokT, ::asio::detail::completion_signature_probe>::value &&
                  (::asio::is_deferred<TokT>::value ||
                   !std::is_invocable<TokT&&, std::exception_ptr, Arg0, Arg1>::value)>::type>
    auto operator()(CompletionToken&& tok) &&
        -> decltype(std::declval<InnerDeferred&&>()(std::forward<CompletionToken>(tok))) {
        return std::move(inner_)(std::forward<CompletionToken>(tok));
    }

    template <typename CompletionToken,
              typename Dummy = InnerDeferred,
              typename TokT = typename std::decay<CompletionToken>::type,
              typename = typename std::enable_if<
                  std::is_copy_constructible<Dummy>::value &&
                  !std::is_same<TokT, ::asio::detail::async_operation_probe>::value &&
                  !std::is_same<TokT, ::asio::detail::completion_signature_probe>::value &&
                  !::asio::is_deferred<TokT>::value &&
                  std::is_invocable<TokT&&, std::exception_ptr, Arg0, Arg1>::value>::type>
    void operator()(CompletionToken&& tok) const & {
        invoke_with_except_adapter(
            [this](auto adapter) {
                inner_(std::move(adapter));
            },
            std::forward<CompletionToken>(tok));
    }

    template <typename CompletionToken,
              typename Dummy = InnerDeferred,
              typename TokT = typename std::decay<CompletionToken>::type,
              typename = typename std::enable_if<
                  std::is_copy_constructible<Dummy>::value &&
                  !std::is_same<TokT, ::asio::detail::async_operation_probe>::value &&
                  !std::is_same<TokT, ::asio::detail::completion_signature_probe>::value &&
                  (::asio::is_deferred<TokT>::value ||
                   !std::is_invocable<TokT&&, std::exception_ptr, Arg0, Arg1>::value)>::type>
    auto operator()(CompletionToken&& tok) const &
        -> decltype(std::declval<const Dummy&>()(std::forward<CompletionToken>(tok))) {
        return inner_(std::forward<CompletionToken>(tok));
    }

private:
    template <typename CallInnerFn, typename CompletionToken>
    static void invoke_with_except_adapter(CallInnerFn&& call_inner,
                                           CompletionToken&& tok) {
        using TokT = typename std::decay<CompletionToken>::type;
        if constexpr (is_awaitable_handler<TokT>::value) {
            // P1-M05: allocate adapter shell inside try BEFORE moving tok so bad_alloc
            // is routed through the awaitable handler's exception_ptr channel.
            std::shared_ptr<std::optional<TokT>> shared_h;
            try {
                shared_h = std::make_shared<std::optional<TokT>>();
            } catch (...) {
                std::forward<CompletionToken>(tok)(std::current_exception(), Arg0{}, Arg1{});
                return;
            }
            shared_h->emplace(std::forward<CompletionToken>(tok));
            try {
                std::forward<CallInnerFn>(call_inner)(
                    DeferredExceptAdapter<TokT>{shared_h});
            } catch (...) {
                if (*shared_h) {
                    struct ResetGuard {
                        std::shared_ptr<std::optional<TokT>> ptr;
                        ~ResetGuard() noexcept {
                            if (ptr) {
                                ptr->reset();
                            }
                        }
                    } guard{std::move(shared_h)};
                    std::move(**guard.ptr)(std::current_exception(), Arg0{}, Arg1{});
                }
            }
        } else {
            auto shared_h = std::make_shared<std::optional<TokT>>();
            shared_h->emplace(std::forward<CompletionToken>(tok));
            std::forward<CallInnerFn>(call_inner)(
                DeferredExceptAdapter<TokT>{shared_h});
        }
    }

    InnerDeferred inner_;
};
#endif // SLUICE_ASIO_HAS_LEGACY_DEFERRED_ADAPTER

// GCC 12.2 P0 fix: construct awaitable in a non-coroutine IIFE BEFORE co_await so no
// non-trivially-destructible temporary (e.g. OneShot*Initiation) lives across a co_await full-expression.
template <typename InitRet, typename Token>
InitRet awaitable_acquire_coro(slc_gate_t g, slc_group_t grp, uint32_t ord,
                               slc_lane_class_t c, int64_t bytes, Token tok) {
    auto [has_bound, target_eng] = extract_token_sluice_engine(tok);
    if (!has_bound) {
        auto cur_ex = co_await ::asio::this_coro::executor;
        target_eng = query_sluice_engine(cur_ex);
    }
    TrackedOpGuard pre_guard;
    if (target_eng != nullptr) {
        const slc_err_t track_rc = slc_engine_track_op_begin(target_eng);
        if (track_rc != SLC_OK) {
            throw ::asio::system_error(
                ::sluice::asio::make_error_code(track_rc),
                "sluice::asio target engine rejected initiation");
        }
        pre_guard = TrackedOpGuard(target_eng);
    }
    auto aw = [&]() {
        return ::asio::async_initiate<Token, void(slc_err_t, LeaseGuard)>(
            OneShotAcquireInitiation{std::move(pre_guard)}, tok, g, grp, ord, c, bytes);
    }();
    if constexpr (std::is_void<typename awaitable_traits<InitRet>::value_type>::value) {
        co_await std::move(aw);
        co_return;
    } else {
        auto res = co_await std::move(aw);
        co_return std::move(res);
    }
}

template <typename InitRet, typename DecayFn, typename Token>
InitRet awaitable_lane_coro(slc_lane_t l, slc_group_t grp, uint32_t ord,
                            slc_lane_class_t c, DecayFn fn, Token tok) {
    auto [has_bound, target_eng] = extract_token_sluice_engine(tok);
    if (!has_bound) {
        auto cur_ex = co_await ::asio::this_coro::executor;
        target_eng = query_sluice_engine(cur_ex);
    }
    TrackedOpGuard pre_guard;
    if (target_eng != nullptr) {
        const slc_err_t track_rc = slc_engine_track_op_begin(target_eng);
        if (track_rc != SLC_OK) {
            throw ::asio::system_error(
                ::sluice::asio::make_error_code(track_rc),
                "sluice::asio target engine rejected initiation");
        }
        pre_guard = TrackedOpGuard(target_eng);
    }
    auto aw = [&]() {
        return ::asio::async_initiate<Token, void(slc_err_t, slc_err_t)>(
            OneShotLaneInitiation<DecayFn>{std::move(pre_guard)}, tok, l, grp, ord, c, std::move(fn));
    }();
    if constexpr (std::is_void<typename awaitable_traits<InitRet>::value_type>::value) {
        co_await std::move(aw);
        co_return;
    } else {
        auto res = co_await std::move(aw);
        co_return std::move(res);
    }
}
#endif // ASIO_HAS_CO_AWAIT

} // namespace detail

/*
 * Legacy SLUICE_1.0 async initiation hooks (100% source & binary compatible).
 */
template <typename CompletionToken>
auto async_acquire(ByteGate& gate, TaskGroup* grp_or_null, uint32_t ordinal,
                   slc_lane_class_t cls, int64_t est_bytes, CompletionToken&& token) {
    slc_group_t grp_h = grp_or_null != nullptr ? grp_or_null->native_handle() : nullptr;
#if defined(ASIO_HAS_CO_AWAIT)
    using TokenT = typename std::decay<CompletionToken>::type;
    using InitRet = decltype(::asio::async_initiate<CompletionToken, void(slc_err_t, LeaseGuard)>(
        std::declval<detail::AcquireInitiation>(), token,
        gate.native_handle(), grp_h, ordinal, cls, est_bytes));
    if constexpr (detail::is_asio_awaitable<InitRet>::value) {
        return detail::awaitable_acquire_coro<InitRet, TokenT>(
            gate.native_handle(), grp_h, ordinal, cls, est_bytes,
            std::forward<CompletionToken>(token));
#if SLUICE_ASIO_HAS_LEGACY_DEFERRED_ADAPTER
    } else if constexpr (detail::is_deferred_with_sig<InitRet, void(slc_err_t, LeaseGuard)>::value) {
        auto inner = ::asio::async_initiate<CompletionToken, void(slc_err_t, LeaseGuard)>(
            detail::AcquireInitiation{},
            token,
            gate.native_handle(), grp_h, ordinal, cls, est_bytes);
        return detail::DeferredSluiceOp<decltype(inner), slc_err_t, LeaseGuard>(
            std::move(inner));
#endif
    } else {
        return ::asio::async_initiate<CompletionToken, void(slc_err_t, LeaseGuard)>(
            detail::AcquireInitiation{},
            token,
            gate.native_handle(), grp_h, ordinal, cls, est_bytes);
    }
#else
    return ::asio::async_initiate<CompletionToken, void(slc_err_t, LeaseGuard)>(
        detail::AcquireInitiation{},
        token,
        gate.native_handle(), grp_h, ordinal, cls, est_bytes);
#endif
}

template <typename SyncLeafFn, typename CompletionToken>
auto async_with_permit(ResourceLane& lane, TaskGroup* grp_or_null, uint32_t ordinal,
                       slc_lane_class_t cls, SyncLeafFn&& leaf_fn, CompletionToken&& token) {
    using DecayFn = typename std::decay<SyncLeafFn>::type;
    static_assert(std::is_nothrow_invocable<DecayFn&, uint32_t, void*>::value,
                  "SyncLeafFn must be nothrow invocable with (uint32_t permit_id, void* permit_ctx)");
    using LeafRet = typename std::invoke_result<DecayFn&, uint32_t, void*>::type;
    static_assert(std::is_void<LeafRet>::value || std::is_same<LeafRet, slc_err_t>::value,
                  "SyncLeafFn must return void or slc_err_t (sync leaf closure only)");
    slc_group_t grp_h = grp_or_null != nullptr ? grp_or_null->native_handle() : nullptr;
#if defined(ASIO_HAS_CO_AWAIT)
    using TokenT = typename std::decay<CompletionToken>::type;
    using InitRet = decltype(::asio::async_initiate<CompletionToken, void(slc_err_t, slc_err_t)>(
        std::declval<detail::LaneInitiation<DecayFn>>(), token,
        lane.native_handle(), grp_h, ordinal, cls, std::forward<SyncLeafFn>(leaf_fn)));
    if constexpr (detail::is_asio_awaitable<InitRet>::value) {
        return detail::awaitable_lane_coro<InitRet, DecayFn, TokenT>(
            lane.native_handle(), grp_h, ordinal, cls,
            std::forward<SyncLeafFn>(leaf_fn), std::forward<CompletionToken>(token));
#if SLUICE_ASIO_HAS_LEGACY_DEFERRED_ADAPTER
    } else if constexpr (detail::is_deferred_with_sig<InitRet, void(slc_err_t, slc_err_t)>::value) {
        auto inner = ::asio::async_initiate<CompletionToken, void(slc_err_t, slc_err_t)>(
            detail::LaneInitiation<DecayFn>{},
            token,
            lane.native_handle(), grp_h, ordinal, cls, std::forward<SyncLeafFn>(leaf_fn));
        return detail::DeferredSluiceOp<decltype(inner), slc_err_t, slc_err_t>(
            std::move(inner));
#endif
    } else {
        return ::asio::async_initiate<CompletionToken, void(slc_err_t, slc_err_t)>(
            detail::LaneInitiation<DecayFn>{},
            token,
            lane.native_handle(), grp_h, ordinal, cls, std::forward<SyncLeafFn>(leaf_fn));
    }
#else
    return ::asio::async_initiate<CompletionToken, void(slc_err_t, slc_err_t)>(
        detail::LaneInitiation<DecayFn>{},
        token,
        lane.native_handle(), grp_h, ordinal, cls, std::forward<SyncLeafFn>(leaf_fn));
#endif
}


} // namespace asio
} // namespace sluice

#endif // SLUICE_ASIO_LEGACY_OPS_HPP
