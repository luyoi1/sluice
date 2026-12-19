#ifndef SLUICE_CORO_EXT_CHANNEL_HPP
#define SLUICE_CORO_EXT_CHANNEL_HPP

#include <atomic>
#include <cassert>
#include <coroutine>
#include <cstddef>
#include <cstdint>
#include <memory>
#include <new>
#include <type_traits>
#include <utility>

#include <sluice/coro_ext/detail.hpp>
#include <sluice/cxx/coro.hpp>

namespace sluice {
namespace coro_ext {

// Tag indicating resume target should be inherited from CoroEnv
// (prefers CoroEnv::cq_disp when non-null, else CoroEnv::engine_sched).
struct EnvResumeTarget {};

template <typename T, std::size_t Capacity>
class AsyncChannel;

namespace detail {

enum class WaiterState : uint8_t {
    idle           = 0u,
    queued         = 1u,
    claimed_peer   = 2u,
    claimed_cancel = 3u,
};

struct ChannelWaiterBase {
    using DispatchFn = void (*)(ChannelWaiterBase* self) noexcept;

    ChannelWaiterBase*   prev        = nullptr;
    ChannelWaiterBase*   next        = nullptr;
    DispatchFn           dispatch_fn = nullptr;
    void*                item_slot   = nullptr;
    void*                owner       = nullptr;
    std::atomic<uint8_t> state{static_cast<uint8_t>(WaiterState::idle)};
    bool                 in_queue    = false;
    slc_err_t            result_ec   = SLC_OK;
};

template <typename T>
struct ChannelAccess {
    template <std::size_t Cap>
    static void enqueue_send_locked(AsyncChannel<T, Cap>& ch, ChannelWaiterBase* w) noexcept {
        ch.enqueue_send_locked(w);
    }
    template <std::size_t Cap>
    static void enqueue_recv_locked(AsyncChannel<T, Cap>& ch, ChannelWaiterBase* w) noexcept {
        ch.enqueue_recv_locked(w);
    }
    template <std::size_t Cap>
    static void unlink_waiter_locked(AsyncChannel<T, Cap>& ch, ChannelWaiterBase* w) noexcept {
        ch.unlink_waiter_locked(w);
    }
    template <std::size_t Cap>
    static bool try_send_locked(AsyncChannel<T, Cap>& ch,
                                SlotStorage<T>& src,
                                ChannelWaiterBase*& out_wake,
                                slc_err_t& out_ec) noexcept {
        return ch.try_send_locked(src, out_wake, out_ec);
    }
    template <std::size_t Cap>
    static bool try_recv_locked(AsyncChannel<T, Cap>& ch,
                                SlotStorage<T>& dst,
                                ChannelWaiterBase*& out_wake,
                                slc_err_t& out_ec) noexcept {
        return ch.try_recv_locked(dst, out_wake, out_ec);
    }
    template <std::size_t Cap>
    static std::atomic_flag& lock_of(AsyncChannel<T, Cap>& ch) noexcept {
        return ch.lock_;
    }
    template <std::size_t Cap>
    static std::atomic<uint32_t>& active_waiters_of(AsyncChannel<T, Cap>& ch) noexcept {
        return ch.active_waiters_;
    }
};

template <typename Owner, typename ResumeTarget>
struct ChannelTargetState;

template <typename Owner>
struct ChannelTargetState<Owner, ::sluice::cxx::coro::EngineScheduler> {
    ::sluice::cxx::coro::EngineScheduler sched{};
    ::sluice::cxx::TrackedOpGuard        tracked{};
    ::sluice::cxx::TaskNode              resume_node{};

    explicit ChannelTargetState(::sluice::cxx::coro::EngineScheduler s) noexcept : sched(s) {}

    void bind_env(const ::sluice::cxx::coro::CoroEnv*) noexcept {}

    [[nodiscard]] bool acquire_ready_guard(slc_err_t&) noexcept { return true; }

    [[nodiscard]] bool target_valid() const noexcept { return sched.valid(); }

    [[nodiscard]] slc_err_t begin_suspend_guard() noexcept {
        auto g = ::sluice::cxx::TrackedOpGuard::begin(sched.engine);
        if (!g) {
            return ::sluice::cxx::to_raw(g.error());
        }
        tracked = std::move(*g);
        return SLC_OK;
    }

    void release_guard() noexcept {
        (void)tracked.end();
    }

    void dispatch_resume(Owner*, std::coroutine_handle<> coro) noexcept {
        const slc_engine_t eng = tracked.release();
        post_engine_resume(eng, resume_node, sched, coro);
    }
};

template <typename Owner>
struct ChannelTargetState<Owner, ::sluice::cxx::coro::CoroCqDispatcher*> {
    ::sluice::cxx::coro::CoroCqDispatcher* cq_disp = nullptr;
    CqUsageGuard                           cq_usage{};
    OwnedCqRecord<Owner>                   cq_rec{};

    explicit ChannelTargetState(::sluice::cxx::coro::CoroCqDispatcher* d) noexcept : cq_disp(d) {}

    void bind_env(const ::sluice::cxx::coro::CoroEnv*) noexcept {}

    [[nodiscard]] bool acquire_ready_guard(slc_err_t& out_ec) noexcept {
        // B04-R2-02: Acquire CQ user guard BEFORE valid() probe.
        if (!cq_usage.acquire(cq_disp)) {
            out_ec = (cq_disp == nullptr) ? SLC_ERR_INVALID_ARG : SLC_ERR_ENGINE_CLOSING;
            return false;
        }
        return true;
    }

    [[nodiscard]] bool target_valid() const noexcept {
        return cq_disp != nullptr && cq_disp->valid();
    }

    [[nodiscard]] slc_err_t begin_suspend_guard() noexcept {
        return cq_usage.active() ? SLC_OK : SLC_ERR_ENGINE_CLOSING;
    }

    void release_guard() noexcept {
        cq_usage.release();
    }

    static void deferred_resume_dispatch(::sluice::cxx::coro::CoroCqRecord* rec,
                                         const slc_cq_event_t*) noexcept {
        auto* self = static_cast<OwnedCqRecord<Owner>*>(rec)->owner;
        const std::coroutine_handle<> h = self->coro_;
        // B04-R2-05: Release CQ guard before resuming coroutine.
        self->target_.cq_usage.release();
        h.resume();
    }

    void dispatch_resume(Owner* owner, std::coroutine_handle<>) noexcept {
        cq_rec.owner = owner;
        cq_rec.dispatch_fn = &ChannelTargetState::deferred_resume_dispatch;
        cq_disp->enqueue_deferred(&cq_rec);
    }
};

template <typename Owner>
struct ChannelTargetState<Owner, EnvResumeTarget> {
    ::sluice::cxx::coro::EngineScheduler   sched{};
    ::sluice::cxx::coro::CoroCqDispatcher* cq_disp    = nullptr;
    ::sluice::cxx::TrackedOpGuard          tracked{};
    CqUsageGuard                           cq_usage{};
    ::sluice::cxx::TaskNode                resume_node{};
    OwnedCqRecord<Owner>                   cq_rec{};
    bool                                   use_cq     = false;
    bool                                   has_target = false;

    explicit ChannelTargetState(EnvResumeTarget) noexcept {}

    void bind_env(const ::sluice::cxx::coro::CoroEnv* env) noexcept {
        if (env == nullptr) {
            return;
        }
        if (env->cq_disp != nullptr) {
            cq_disp = env->cq_disp;
            use_cq = true;
            has_target = true;
        } else if (env->engine_sched != nullptr) {
            sched = *env->engine_sched;
            use_cq = false;
            has_target = true;
        }
    }

    [[nodiscard]] bool acquire_ready_guard(slc_err_t& out_ec) noexcept {
        if (!has_target) {
            out_ec = SLC_ERR_INVALID_ARG;
            return false;
        }
        if (use_cq) {
            if (!cq_usage.acquire(cq_disp)) {
                out_ec = (cq_disp == nullptr) ? SLC_ERR_INVALID_ARG : SLC_ERR_ENGINE_CLOSING;
                return false;
            }
        }
        return true;
    }

    [[nodiscard]] bool target_valid() const noexcept {
        if (!has_target) {
            return false;
        }
        return use_cq ? (cq_disp != nullptr && cq_disp->valid()) : sched.valid();
    }

    [[nodiscard]] slc_err_t begin_suspend_guard() noexcept {
        if (use_cq) {
            return cq_usage.active() ? SLC_OK : SLC_ERR_ENGINE_CLOSING;
        }
        auto g = ::sluice::cxx::TrackedOpGuard::begin(sched.engine);
        if (!g) {
            return ::sluice::cxx::to_raw(g.error());
        }
        tracked = std::move(*g);
        return SLC_OK;
    }

    void release_guard() noexcept {
        if (use_cq) {
            cq_usage.release();
        } else {
            (void)tracked.end();
        }
    }

    static void deferred_resume_dispatch(::sluice::cxx::coro::CoroCqRecord* rec,
                                         const slc_cq_event_t*) noexcept {
        auto* self = static_cast<OwnedCqRecord<Owner>*>(rec)->owner;
        const std::coroutine_handle<> h = self->coro_;
        // B04-R2-05: Release CQ guard before resuming coroutine.
        self->target_.cq_usage.release();
        h.resume();
    }

    void dispatch_resume(Owner* owner, std::coroutine_handle<> coro) noexcept {
        if (use_cq) {
            cq_rec.owner = owner;
            cq_rec.dispatch_fn = &ChannelTargetState::deferred_resume_dispatch;
            cq_disp->enqueue_deferred(&cq_rec);
        } else {
            const slc_engine_t eng = tracked.release();
            post_engine_resume(eng, resume_node, sched, coro);
        }
    }
};

template <typename T, std::size_t Capacity, typename ResumeTarget, bool IsSend>
class [[nodiscard]] ChannelAwaiter : public ::sluice::cxx::coro::detail::EnvAwareTag {
    using Self = ChannelAwaiter<T, Capacity, ResumeTarget, IsSend>;
    using Access = ChannelAccess<T>;
    using TargetState = ChannelTargetState<Self, ResumeTarget>;

    static_assert(std::is_same_v<ResumeTarget, ::sluice::cxx::coro::EngineScheduler> ||
                      std::is_same_v<ResumeTarget, ::sluice::cxx::coro::CoroCqDispatcher*> ||
                      std::is_same_v<ResumeTarget, EnvResumeTarget>,
                  "ChannelAwaiter requires EngineScheduler, CoroCqDispatcher*, or EnvResumeTarget");

    friend struct ChannelTargetState<Self, ResumeTarget>;

public:
    ChannelAwaiter(AsyncChannel<T, Capacity>* ch,
                   ResumeTarget target,
                   ::sluice::cxx::coro::CancelToken cancel) noexcept
        : channel_(ch), target_(target), cancel_(cancel) {
        static_assert(!IsSend, "Recv constructor used for SendAwaiter");
    }

    ChannelAwaiter(AsyncChannel<T, Capacity>* ch,
                   ResumeTarget target,
                   T&& item,
                   ::sluice::cxx::coro::CancelToken cancel) noexcept
        : channel_(ch), target_(target), cancel_(cancel) {
        static_assert(IsSend, "Send constructor used for RecvAwaiter");
        slot_.emplace(std::move(item));
    }

    template <bool Copy = std::is_nothrow_copy_constructible_v<T>,
              std::enable_if_t<IsSend && Copy, int> = 0>
    ChannelAwaiter(AsyncChannel<T, Capacity>* ch,
                   ResumeTarget target,
                   const T& item,
                   ::sluice::cxx::coro::CancelToken cancel) noexcept
        : channel_(ch), target_(target), cancel_(cancel) {
        slot_.emplace(item);
    }

    ChannelAwaiter(const ChannelAwaiter&) = delete;
    ChannelAwaiter& operator=(const ChannelAwaiter&) = delete;
    ChannelAwaiter(ChannelAwaiter&&) = delete;
    ChannelAwaiter& operator=(ChannelAwaiter&&) = delete;

    ~ChannelAwaiter() noexcept {
        if (waiter_.state.load(std::memory_order_acquire) ==
            static_cast<uint8_t>(WaiterState::queued)) {
            ::sluice::cxx::detail::fatal_dtor_error("ChannelAwaiter", ::sluice::cxx::Error::busy);
        }
        cancel_reg_.unregister();
        if (active_counted_) {
            active_counted_ = false;
            Access::active_waiters_of(*channel_).fetch_sub(1u, std::memory_order_acq_rel);
        }
    }

    void bind_parent_env(const ::sluice::cxx::coro::CoroEnv* env) noexcept {
        if (env != nullptr && !cancel_.valid() && env->cancel.valid()) {
            cancel_ = env->cancel;
        }
        target_.bind_env(env);
    }

    [[nodiscard]] bool await_ready() noexcept {
        if (channel_ == nullptr) {
            result_ec_ = SLC_ERR_INVALID_ARG;
            return true;
        }
        slc_err_t guard_ec = SLC_OK;
        if (!target_.acquire_ready_guard(guard_ec)) {
            result_ec_ = guard_ec;
            return true;
        }
        if (!target_.target_valid()) {
            target_.release_guard();
            result_ec_ = SLC_ERR_INVALID_ARG;
            return true;
        }
        if (cancel_.valid() && cancel_.is_cancelled()) {
            target_.release_guard();
            result_ec_ = ::sluice::cxx::to_raw(cancel_.reason());
            return true;
        }

        ChannelWaiterBase* peer_to_wake = nullptr;
        slc_err_t op_ec = SLC_OK;
        bool done = false;
        {
            SpinLockGuard lk(Access::lock_of(*channel_));
            if constexpr (IsSend) {
                done = Access::try_send_locked(*channel_, slot_, peer_to_wake, op_ec);
            } else {
                done = Access::try_recv_locked(*channel_, slot_, peer_to_wake, op_ec);
            }
        }
        if (done) {
            if (peer_to_wake != nullptr) {
                peer_to_wake->dispatch_fn(peer_to_wake);
            }
            target_.release_guard();
            result_ec_ = op_ec;
            return true;
        }
        return false;
    }

    [[nodiscard]] bool await_suspend(std::coroutine_handle<> caller) noexcept {
        // Step S1: Acquire target guard (Engine TrackedOpGuard; CQ reuses await_ready guard).
        const slc_err_t g_ec = target_.begin_suspend_guard();
        if (g_ec != SLC_OK) {
            target_.release_guard();
            result_ec_ = g_ec;
            return false;
        }

        // Step S2: Initialize waiter state & increment channel active_waiters_.
        coro_ = caller;
        waiter_.prev = nullptr;
        waiter_.next = nullptr;
        waiter_.dispatch_fn = &Self::waiter_dispatch_trampoline;
        waiter_.item_slot = &slot_;
        waiter_.owner = this;
        waiter_.state.store(static_cast<uint8_t>(WaiterState::idle), std::memory_order_relaxed);
        waiter_.in_queue = false;
        waiter_.result_ec = SLC_OK;
        Access::active_waiters_of(*channel_).fetch_add(1u, std::memory_order_acq_rel);
        active_counted_ = true;

        // Step S3: Register cancel callback strictly outside channel_->lock_.
        if (cancel_.valid()) {
            if (!cancel_reg_.try_register(cancel_, &Self::on_cancel_trampoline, this)) {
                result_ec_ = ::sluice::cxx::to_raw(cancel_.reason());
                active_counted_ = false;
                Access::active_waiters_of(*channel_).fetch_sub(1u, std::memory_order_acq_rel);
                target_.release_guard();
                return false;
            }
        }

        // Step S4: Re-check fast path and transition idle -> queued under channel_->lock_.
        ChannelWaiterBase* peer_to_wake = nullptr;
        slc_err_t op_ec = SLC_OK;
        bool done = false;
        bool cancel_won_early = false;
        {
            SpinLockGuard lk(Access::lock_of(*channel_));
            if constexpr (IsSend) {
                done = Access::try_send_locked(*channel_, slot_, peer_to_wake, op_ec);
            } else {
                done = Access::try_recv_locked(*channel_, slot_, peer_to_wake, op_ec);
            }
            if (done) {
                waiter_.state.store(static_cast<uint8_t>(WaiterState::claimed_peer),
                                    std::memory_order_release);
            } else {
                uint8_t expected = static_cast<uint8_t>(WaiterState::idle);
                if (!waiter_.state.compare_exchange_strong(
                        expected,
                        static_cast<uint8_t>(WaiterState::queued),
                        std::memory_order_acq_rel,
                        std::memory_order_acquire)) {
                    cancel_won_early = true;
                } else {
                    if constexpr (IsSend) {
                        Access::enqueue_send_locked(*channel_, &waiter_);
                    } else {
                        Access::enqueue_recv_locked(*channel_, &waiter_);
                    }
                }
            }
        }

        if (done) {
            if (peer_to_wake != nullptr) {
                peer_to_wake->dispatch_fn(peer_to_wake);
            }
            cancel_reg_.unregister();
            active_counted_ = false;
            Access::active_waiters_of(*channel_).fetch_sub(1u, std::memory_order_acq_rel);
            target_.release_guard();
            result_ec_ = op_ec;
            return false;
        }
        if (cancel_won_early) {
            cancel_reg_.unregister();
            active_counted_ = false;
            Access::active_waiters_of(*channel_).fetch_sub(1u, std::memory_order_acq_rel);
            target_.release_guard();
            result_ec_ = ::sluice::cxx::to_raw(cancel_.reason());
            return false;
        }

        // Suspended: NEVER touch `this` or `channel_` after unlock.
        return true;
    }

    [[nodiscard]] auto await_resume() noexcept {
        cancel_reg_.unregister();
        if (active_counted_) {
            active_counted_ = false;
            Access::active_waiters_of(*channel_).fetch_sub(1u, std::memory_order_acq_rel);
        }
        const slc_err_t ec = result_ec_;
        if constexpr (IsSend) {
            return (ec == SLC_OK) ? ::sluice::cxx::Status::ok()
                                  : ::sluice::cxx::Status(::sluice::cxx::from_raw_error(ec));
        } else {
            if (ec == SLC_OK) {
                return ::sluice::cxx::Expected<T, ::sluice::cxx::Error>(
                    ::sluice::cxx::in_place, slot_.take());
            }
            return ::sluice::cxx::Expected<T, ::sluice::cxx::Error>(
                ::sluice::cxx::unexpect, ::sluice::cxx::from_raw_error(ec));
        }
    }

private:
    static void waiter_dispatch_trampoline(ChannelWaiterBase* base) noexcept {
        auto* self = static_cast<Self*>(base->owner);
        self->result_ec_ = base->result_ec;
        self->target_.dispatch_resume(self, self->coro_);
    }

    static void on_cancel_trampoline(void* ctx) noexcept {
        static_cast<Self*>(ctx)->on_cancel();
    }

    void on_cancel() noexcept {
        uint8_t cur = waiter_.state.load(std::memory_order_acquire);
        for (;;) {
            if (cur == static_cast<uint8_t>(WaiterState::idle)) {
                if (waiter_.state.compare_exchange_weak(
                        cur,
                        static_cast<uint8_t>(WaiterState::claimed_cancel),
                        std::memory_order_acq_rel,
                        std::memory_order_acquire)) {
                    return;
                }
            } else if (cur == static_cast<uint8_t>(WaiterState::queued)) {
                break;
            } else {
                return;
            }
        }

        bool won = false;
        {
            SpinLockGuard lk(Access::lock_of(*channel_));
            if (waiter_.in_queue &&
                waiter_.state.load(std::memory_order_acquire) ==
                    static_cast<uint8_t>(WaiterState::queued)) {
                waiter_.state.store(static_cast<uint8_t>(WaiterState::claimed_cancel),
                                    std::memory_order_release);
                Access::unlink_waiter_locked(*channel_, &waiter_);
                waiter_.result_ec = ::sluice::cxx::to_raw(cancel_.reason());
                won = true;
            }
        }
        if (won) {
            waiter_.dispatch_fn(&waiter_);
        }
    }

    AsyncChannel<T, Capacity>*          channel_ = nullptr;
    TargetState                         target_;
    ::sluice::cxx::coro::CancelToken    cancel_{};
    SlotStorage<T>                      slot_{};
    ChannelWaiterBase                   waiter_{};
    ::sluice::cxx::coro::CancelCallbackNode cancel_reg_{};
    std::coroutine_handle<>             coro_{};
    slc_err_t                           result_ec_ = SLC_OK;
    bool                                active_counted_ = false;
};

template <typename T,
          std::size_t Capacity,
          typename Backend,
          typename ResumeTarget,
          bool IsSend>
class [[nodiscard]] TimedChannelAwaiter : public ::sluice::cxx::coro::detail::EnvAwareTag {
    using Self = TimedChannelAwaiter<T, Capacity, Backend, ResumeTarget, IsSend>;
    using Access = ChannelAccess<T>;
    using TargetState = ChannelTargetState<Self, ResumeTarget>;
    using StorageT = typename ::sluice::cxx::coro::TimerBackendTraits<Backend>::storage_type;
    using HandleT  = typename ::sluice::cxx::coro::TimerBackendTraits<Backend>::handle_type;

    static_assert(alignof(StorageT) <= ::sluice::cxx::coro::kMaxFrameAlignment,
                  "TimerBackendTraits::storage_type alignment exceeds kMaxFrameAlignment (64B)");
    static_assert(std::is_same_v<ResumeTarget, ::sluice::cxx::coro::EngineScheduler> ||
                      std::is_same_v<ResumeTarget, ::sluice::cxx::coro::CoroCqDispatcher*> ||
                      std::is_same_v<ResumeTarget, EnvResumeTarget>,
                  "TimedChannelAwaiter requires EngineScheduler, CoroCqDispatcher*, or EnvResumeTarget");

    friend struct ChannelTargetState<Self, ResumeTarget>;

public:
    using BackendParamT = std::conditional_t<
        std::is_same_v<Backend, ::sluice::cxx::EngineRef>,
        ::sluice::cxx::EngineRef,
        Backend&>;

    TimedChannelAwaiter(AsyncChannel<T, Capacity>* ch,
                        BackendParamT backend,
                        uint64_t delay_ms,
                        ResumeTarget target,
                        ::sluice::cxx::coro::CancelToken cancel) noexcept
        : channel_(ch), backend_(backend), delay_ms_(delay_ms), target_(target),
          parent_cancel_(cancel) {
        static_assert(!IsSend, "Recv constructor used for Send TimedChannelAwaiter");
    }

    TimedChannelAwaiter(AsyncChannel<T, Capacity>* ch,
                        BackendParamT backend,
                        uint64_t delay_ms,
                        ResumeTarget target,
                        T&& item,
                        ::sluice::cxx::coro::CancelToken cancel) noexcept
        : channel_(ch), backend_(backend), delay_ms_(delay_ms), target_(target),
          parent_cancel_(cancel) {
        static_assert(IsSend, "Send constructor used for Recv TimedChannelAwaiter");
        slot_.emplace(std::move(item));
    }

    template <bool Copy = std::is_nothrow_copy_constructible_v<T>,
              std::enable_if_t<IsSend && Copy, int> = 0>
    TimedChannelAwaiter(AsyncChannel<T, Capacity>* ch,
                        BackendParamT backend,
                        uint64_t delay_ms,
                        ResumeTarget target,
                        const T& item,
                        ::sluice::cxx::coro::CancelToken cancel) noexcept
        : channel_(ch), backend_(backend), delay_ms_(delay_ms), target_(target),
          parent_cancel_(cancel) {
        slot_.emplace(item);
    }

    TimedChannelAwaiter(const TimedChannelAwaiter&) = delete;
    TimedChannelAwaiter& operator=(const TimedChannelAwaiter&) = delete;
    TimedChannelAwaiter(TimedChannelAwaiter&&) = delete;
    TimedChannelAwaiter& operator=(TimedChannelAwaiter&&) = delete;

    ~TimedChannelAwaiter() noexcept {
        if (suspend_entered_ && remaining_.load(std::memory_order_acquire) != 0u) {
            ::sluice::cxx::detail::fatal_dtor_error(
                "TimedChannelAwaiter", ::sluice::cxx::Error::busy);
        }
        // C-2 FIX: Unregister external cancel links BEFORE local_waiter_reg_.
        parent_link_.unregister();
        env_link_.unregister();
        local_waiter_reg_.unregister();
        if (active_counted_) {
            active_counted_ = false;
            Access::active_waiters_of(*channel_).fetch_sub(1u, std::memory_order_acq_rel);
        }
    }

    void bind_parent_env(const ::sluice::cxx::coro::CoroEnv* env) noexcept {
        if (env != nullptr && env->cancel.valid()) {
            env_cancel_ = env->cancel;
        }
        target_.bind_env(env);
    }

    [[nodiscard]] bool await_ready() noexcept {
        if (channel_ == nullptr || !backend_.valid()) {
            result_ec_ = SLC_ERR_INVALID_ARG;
            return true;
        }
        slc_err_t guard_ec = SLC_OK;
        if (!target_.acquire_ready_guard(guard_ec)) {
            result_ec_ = guard_ec;
            return true;
        }
        if (!target_.target_valid()) {
            target_.release_guard();
            result_ec_ = SLC_ERR_INVALID_ARG;
            return true;
        }
        if (parent_cancel_.valid() && parent_cancel_.is_cancelled()) {
            target_.release_guard();
            result_ec_ = ::sluice::cxx::to_raw(parent_cancel_.reason());
            return true;
        }
        if (env_cancel_.valid() && env_cancel_.is_cancelled()) {
            target_.release_guard();
            result_ec_ = ::sluice::cxx::to_raw(env_cancel_.reason());
            return true;
        }

        // Fast path MUST run BEFORE checking delay_ms_ == 0u.
        ChannelWaiterBase* peer_to_wake = nullptr;
        slc_err_t op_ec = SLC_OK;
        bool done = false;
        {
            SpinLockGuard lk(Access::lock_of(*channel_));
            if constexpr (IsSend) {
                done = Access::try_send_locked(*channel_, slot_, peer_to_wake, op_ec);
            } else {
                done = Access::try_recv_locked(*channel_, slot_, peer_to_wake, op_ec);
            }
        }
        if (done) {
            if (peer_to_wake != nullptr) {
                peer_to_wake->dispatch_fn(peer_to_wake);
            }
            target_.release_guard();
            result_ec_ = op_ec;
            return true;
        }
        if (delay_ms_ == 0u) {
            target_.release_guard();
            result_ec_ = SLC_ERR_TIMEOUT;
            return true;
        }
        return false;
    }

    [[nodiscard]] bool await_suspend(std::coroutine_handle<> caller) noexcept {
        // Step 1: Acquire target guard.
        const slc_err_t g_ec = target_.begin_suspend_guard();
        if (g_ec != SLC_OK) {
            target_.release_guard();
            result_ec_ = g_ec;
            return false;
        }

        // Step 2: Initialize 3-unit state (Unit #1 initiator, Unit #2 timer, Unit #3 waiter).
        coro_ = caller;
        waiter_.prev = nullptr;
        waiter_.next = nullptr;
        waiter_.dispatch_fn = &Self::waiter_dispatch_trampoline;
        waiter_.item_slot = &slot_;
        waiter_.owner = this;
        waiter_.state.store(static_cast<uint8_t>(WaiterState::idle), std::memory_order_relaxed);
        waiter_.in_queue = false;
        waiter_.result_ec = SLC_OK;

        remaining_.store(3u, std::memory_order_relaxed);
        timer_armed_.store(0u, std::memory_order_relaxed);
        waiter_done_.store(0u, std::memory_order_relaxed);
        timer_cancel_claimed_.store(0u, std::memory_order_relaxed);
        Access::active_waiters_of(*channel_).fetch_add(1u, std::memory_order_acq_rel);
        active_counted_ = true;
        suspend_entered_ = true;

        // Step 3: Forward external cancellations into local_cancel_.
        if (parent_cancel_.valid()) {
            if (!parent_link_.try_register(parent_cancel_, &Self::on_parent_cancel, this)) {
                (void)local_cancel_.request_cancel(parent_cancel_.reason());
            }
        }
        if (env_cancel_.valid()) {
            if (!env_link_.try_register(env_cancel_, &Self::on_env_cancel, this)) {
                (void)local_cancel_.request_cancel(env_cancel_.reason());
            }
        }

        // Step 4: Register local waiter cancel callback outside channel_->lock_.
        if (!local_waiter_reg_.try_register(
                local_cancel_.token(), &Self::on_local_cancel_trampoline, this)) {
            result_ec_ = ::sluice::cxx::to_raw(local_cancel_.reason());
            cleanup_early_exit();
            return false;
        }

        // Step 5: Enqueue waiter (or finish immediately on fast path / closed / early cancel).
        ChannelWaiterBase* peer_to_wake = nullptr;
        slc_err_t op_ec = SLC_OK;
        bool done = false;
        bool cancel_won_early = false;
        {
            SpinLockGuard lk(Access::lock_of(*channel_));
            if constexpr (IsSend) {
                done = Access::try_send_locked(*channel_, slot_, peer_to_wake, op_ec);
            } else {
                done = Access::try_recv_locked(*channel_, slot_, peer_to_wake, op_ec);
            }
            if (done) {
                waiter_.state.store(static_cast<uint8_t>(WaiterState::claimed_peer),
                                    std::memory_order_release);
            } else {
                uint8_t expected = static_cast<uint8_t>(WaiterState::idle);
                if (!waiter_.state.compare_exchange_strong(
                        expected,
                        static_cast<uint8_t>(WaiterState::queued),
                        std::memory_order_acq_rel,
                        std::memory_order_acquire)) {
                    cancel_won_early = true;
                } else {
                    if constexpr (IsSend) {
                        Access::enqueue_send_locked(*channel_, &waiter_);
                    } else {
                        Access::enqueue_recv_locked(*channel_, &waiter_);
                    }
                }
            }
        }

        if (done) {
            if (peer_to_wake != nullptr) {
                peer_to_wake->dispatch_fn(peer_to_wake);
            }
            result_ec_ = op_ec;
            cleanup_early_exit();
            return false;
        }
        if (cancel_won_early) {
            result_ec_ = ::sluice::cxx::to_raw(local_cancel_.reason());
            cleanup_early_exit();
            return false;
        }

        // Step 6: Arm timer outside channel_->lock_.
        const slc_err_t arm_rc = ::sluice::cxx::coro::TimerBackendTraits<Backend>::arm(
            *backend_.get(),
            delay_ms_,
            timer_storage_,
            &Self::on_timer_cb,
            this,
            timer_handle_);
        if (arm_rc != SLC_OK) {
            // Prevent waiter_dispatch_fn from cancelling an unarmed timer handle.
            (void)timer_cancel_claimed_.exchange(1u, std::memory_order_acq_rel);
            (void)local_cancel_.request_cancel(::sluice::cxx::from_raw_error(arm_rc));
            // Drop Unit #2 (timer op never started); initiator still holds Unit #1.
            (void)remaining_.fetch_sub(1u, std::memory_order_acq_rel);
        } else {
            timer_armed_.store(1u, std::memory_order_seq_cst);
            if (waiter_done_.load(std::memory_order_seq_cst) != 0u) {
                cancel_timer_once();
            }
        }

        // Step 7: Drop initiator Unit #1.
        const uint32_t prev = remaining_.fetch_sub(1u, std::memory_order_acq_rel);
        if (prev == 1u) {
            // C-2 FIX: Release target guard when returning false (no suspend).
            target_.release_guard();
            return false;
        }
        // Suspended: NEVER touch `this` or `channel_` after returning true.
        return true;
    }

    [[nodiscard]] auto await_resume() noexcept {
        // C-2 FIX: Unregister external cancel links FIRST (blocks until they exit local_cancel_),
        // THEN local_waiter_reg_, THEN decrement channel_->active_waiters_.
        parent_link_.unregister();
        env_link_.unregister();
        local_waiter_reg_.unregister();
        if (active_counted_) {
            active_counted_ = false;
            Access::active_waiters_of(*channel_).fetch_sub(1u, std::memory_order_acq_rel);
        }
        suspend_entered_ = false;
        const slc_err_t ec = result_ec_;
        if constexpr (IsSend) {
            return (ec == SLC_OK) ? ::sluice::cxx::Status::ok()
                                  : ::sluice::cxx::Status(::sluice::cxx::from_raw_error(ec));
        } else {
            if (ec == SLC_OK) {
                return ::sluice::cxx::Expected<T, ::sluice::cxx::Error>(
                    ::sluice::cxx::in_place, slot_.take());
            }
            return ::sluice::cxx::Expected<T, ::sluice::cxx::Error>(
                ::sluice::cxx::unexpect, ::sluice::cxx::from_raw_error(ec));
        }
    }

private:
    void cleanup_early_exit() noexcept {
        // C-2 FIX: Exact unregister order + release target guard on return false.
        parent_link_.unregister();
        env_link_.unregister();
        local_waiter_reg_.unregister();
        active_counted_ = false;
        Access::active_waiters_of(*channel_).fetch_sub(1u, std::memory_order_acq_rel);
        remaining_.store(0u, std::memory_order_release);
        suspend_entered_ = false;
        target_.release_guard();
    }

    void release_unit_and_maybe_resume() noexcept {
        const uint32_t prev = remaining_.fetch_sub(1u, std::memory_order_acq_rel);
        if (prev == 1u) {
            target_.dispatch_resume(this, coro_);
        }
    }

    void cancel_timer_once() noexcept {
        if (timer_cancel_claimed_.exchange(1u, std::memory_order_acq_rel) == 0u) {
            if (::sluice::cxx::coro::TimerBackendTraits<Backend>::cancel(
                    *backend_.get(), timer_handle_)) {
                release_unit_and_maybe_resume();
            }
        }
    }

    static void on_timer_cb(void* ctx, slc_err_t /*ec*/) noexcept {
        auto* self = static_cast<Self*>(ctx);
        // C-1 FIX: Claim timer_cancel_claimed_ BEFORE request_cancel so a synchronous
        // on_cancel -> waiter_dispatch_fn NEVER re-enters TimerBackendTraits::cancel()
        // from inside SLC_THREAD_CTX_IN_TIMER or double-drops Unit #2.
        (void)self->timer_cancel_claimed_.exchange(1u, std::memory_order_acq_rel);
        (void)self->local_cancel_.request_cancel(::sluice::cxx::Error::timeout);
        self->release_unit_and_maybe_resume();
    }

    static void on_parent_cancel(void* ctx) noexcept {
        auto* self = static_cast<Self*>(ctx);
        (void)self->local_cancel_.request_cancel(self->parent_cancel_.reason());
    }

    static void on_env_cancel(void* ctx) noexcept {
        auto* self = static_cast<Self*>(ctx);
        (void)self->local_cancel_.request_cancel(self->env_cancel_.reason());
    }

    static void waiter_dispatch_trampoline(ChannelWaiterBase* base) noexcept {
        auto* self = static_cast<Self*>(base->owner);
        // Single-writer: waiter_ has been unlinked and await_resume cannot run until remaining_==0.
        self->result_ec_ = base->result_ec;
        self->waiter_done_.store(1u, std::memory_order_seq_cst);
        if (self->timer_armed_.load(std::memory_order_seq_cst) != 0u) {
            self->cancel_timer_once();
        }
        self->release_unit_and_maybe_resume();
    }

    static void on_local_cancel_trampoline(void* ctx) noexcept {
        static_cast<Self*>(ctx)->on_local_cancel();
    }

    void on_local_cancel() noexcept {
        uint8_t cur = waiter_.state.load(std::memory_order_acquire);
        for (;;) {
            if (cur == static_cast<uint8_t>(WaiterState::idle)) {
                if (waiter_.state.compare_exchange_weak(
                        cur,
                        static_cast<uint8_t>(WaiterState::claimed_cancel),
                        std::memory_order_acq_rel,
                        std::memory_order_acquire)) {
                    return;
                }
            } else if (cur == static_cast<uint8_t>(WaiterState::queued)) {
                break;
            } else {
                return;
            }
        }

        bool won = false;
        {
            SpinLockGuard lk(Access::lock_of(*channel_));
            if (waiter_.in_queue &&
                waiter_.state.load(std::memory_order_acquire) ==
                    static_cast<uint8_t>(WaiterState::queued)) {
                waiter_.state.store(static_cast<uint8_t>(WaiterState::claimed_cancel),
                                    std::memory_order_release);
                Access::unlink_waiter_locked(*channel_, &waiter_);
                waiter_.result_ec = ::sluice::cxx::to_raw(local_cancel_.reason());
                won = true;
            }
        }
        if (won) {
            waiter_.dispatch_fn(&waiter_);
        }
    }

    AsyncChannel<T, Capacity>*              channel_ = nullptr;
    ExtTimerBackendHolder<Backend>          backend_;
    uint64_t                                delay_ms_ = 0u;
    TargetState                             target_;
    ::sluice::cxx::coro::CancelToken        parent_cancel_{};
    ::sluice::cxx::coro::CancelToken        env_cancel_{};
    ::sluice::cxx::coro::CancelSource       local_cancel_{};
    ::sluice::cxx::coro::CancelCallbackNode parent_link_{};
    ::sluice::cxx::coro::CancelCallbackNode env_link_{};
    ::sluice::cxx::coro::CancelCallbackNode local_waiter_reg_{};
    ChannelWaiterBase                       waiter_{};
    SlotStorage<T>                          slot_{};
    StorageT                                timer_storage_{};
    HandleT                                 timer_handle_{};
    std::coroutine_handle<>                 coro_{};
    std::atomic<uint32_t>                   remaining_{0u};
    std::atomic<uint8_t>                    timer_armed_{0u};
    std::atomic<uint8_t>                    waiter_done_{0u};
    std::atomic<uint8_t>                    timer_cancel_claimed_{0u};
    slc_err_t                               result_ec_ = SLC_OK;
    bool                                    active_counted_ = false;
    bool                                    suspend_entered_ = false;
};

template <typename U>
inline constexpr bool kIsChannelTargetType =
    std::is_same_v<std::decay_t<U>, ::sluice::cxx::coro::EngineScheduler> ||
    std::is_same_v<std::decay_t<U>, ::sluice::cxx::coro::CoroCqDispatcher> ||
    std::is_same_v<std::decay_t<U>, ::sluice::cxx::coro::CoroCqDispatcher*> ||
    std::is_same_v<std::decay_t<U>, EnvResumeTarget>;

} // namespace detail

template <typename T, std::size_t Capacity>
class AsyncChannel {
    static_assert(Capacity >= 1u, "AsyncChannel Capacity must be >= 1");
    static_assert(!std::is_void_v<T> && !std::is_reference_v<T> &&
                      !std::is_const_v<T> && !std::is_volatile_v<T>,
                  "AsyncChannel requires an unqualified object type T");
    static_assert(std::is_nothrow_move_constructible_v<T>,
                  "AsyncChannel requires nothrow move-constructible T");
    static_assert(std::is_nothrow_destructible_v<T>,
                  "AsyncChannel requires nothrow destructible T");
    static_assert(alignof(T) <= ::sluice::cxx::coro::kMaxFrameAlignment,
                  "AsyncChannel T alignment exceeds kMaxFrameAlignment (64B)");

    friend struct detail::ChannelAccess<T>;

public:
    using value_type = T;
    static constexpr std::size_t kCapacity = Capacity;

    AsyncChannel() noexcept = default;
    AsyncChannel(const AsyncChannel&) = delete;
    AsyncChannel& operator=(const AsyncChannel&) = delete;
    AsyncChannel(AsyncChannel&&) = delete;
    AsyncChannel& operator=(AsyncChannel&&) = delete;

    ~AsyncChannel() noexcept {
        if (send_head_ != nullptr || recv_head_ != nullptr ||
            active_waiters_.load(std::memory_order_acquire) != 0u) {
            ::sluice::cxx::detail::fatal_dtor_error("AsyncChannel", ::sluice::cxx::Error::busy);
        }
        for (std::size_t i = 0u; i < Capacity; ++i) {
            ring_[i].reset();
        }
    }

    // --- Non-blocking operations ---

    [[nodiscard]] ::sluice::cxx::Status try_send(T&& item) noexcept {
        detail::ChannelWaiterBase* wake = nullptr;
        {
            detail::SpinLockGuard lk(lock_);
            if (closed_) {
                return ::sluice::cxx::Status(::sluice::cxx::Error::engine_closing);
            }
            if (recv_head_ != nullptr) {
                detail::ChannelWaiterBase* const rw = pop_front_locked(recv_head_, recv_tail_);
                auto* const dst = static_cast<detail::SlotStorage<T>*>(rw->item_slot);
                dst->emplace(std::move(item));
                rw->result_ec = SLC_OK;
                rw->state.store(static_cast<uint8_t>(detail::WaiterState::claimed_peer),
                                std::memory_order_release);
                wake = rw;
            } else if (count_ < Capacity) {
                ring_[tail_].emplace(std::move(item));
                tail_ = (tail_ + 1u) % Capacity;
                ++count_;
            } else {
                // Full: do NOT move from `item`.
                return ::sluice::cxx::Status(::sluice::cxx::Error::busy);
            }
        }
        if (wake != nullptr) {
            wake->dispatch_fn(wake);
        }
        return ::sluice::cxx::Status::ok();
    }

    template <bool Copy = std::is_nothrow_copy_constructible_v<T>,
              std::enable_if_t<Copy, int> = 0>
    [[nodiscard]] ::sluice::cxx::Status try_send(const T& item) noexcept {
        detail::ChannelWaiterBase* wake = nullptr;
        {
            detail::SpinLockGuard lk(lock_);
            if (closed_) {
                return ::sluice::cxx::Status(::sluice::cxx::Error::engine_closing);
            }
            if (recv_head_ != nullptr) {
                detail::ChannelWaiterBase* const rw = pop_front_locked(recv_head_, recv_tail_);
                auto* const dst = static_cast<detail::SlotStorage<T>*>(rw->item_slot);
                dst->emplace(item);
                rw->result_ec = SLC_OK;
                rw->state.store(static_cast<uint8_t>(detail::WaiterState::claimed_peer),
                                std::memory_order_release);
                wake = rw;
            } else if (count_ < Capacity) {
                ring_[tail_].emplace(item);
                tail_ = (tail_ + 1u) % Capacity;
                ++count_;
            } else {
                return ::sluice::cxx::Status(::sluice::cxx::Error::busy);
            }
        }
        if (wake != nullptr) {
            wake->dispatch_fn(wake);
        }
        return ::sluice::cxx::Status::ok();
    }

    [[nodiscard]] ::sluice::cxx::Expected<T, ::sluice::cxx::Error> try_recv() noexcept {
        detail::SlotStorage<T> out{};
        detail::ChannelWaiterBase* wake = nullptr;
        slc_err_t ec = SLC_OK;
        bool ok = false;
        {
            detail::SpinLockGuard lk(lock_);
            ok = try_recv_locked(out, wake, ec);
        }
        if (wake != nullptr) {
            wake->dispatch_fn(wake);
        }
        if (ok && ec == SLC_OK) {
            return ::sluice::cxx::Expected<T, ::sluice::cxx::Error>(
                ::sluice::cxx::in_place, out.take());
        }
        if (!ok) {
            return ::sluice::cxx::Expected<T, ::sluice::cxx::Error>(
                ::sluice::cxx::unexpect, ::sluice::cxx::Error::busy);
        }
        return ::sluice::cxx::Expected<T, ::sluice::cxx::Error>(
            ::sluice::cxx::unexpect, ::sluice::cxx::from_raw_error(ec));
    }

    // --- Async send ---

    [[nodiscard]] auto send(::sluice::cxx::coro::EngineScheduler sched,
                            T&& item,
                            ::sluice::cxx::coro::CancelToken cancel = {}) noexcept {
        return detail::ChannelAwaiter<T, Capacity, ::sluice::cxx::coro::EngineScheduler, true>(
            this, sched, std::move(item), cancel);
    }

    template <bool Copy = std::is_nothrow_copy_constructible_v<T>,
              std::enable_if_t<Copy, int> = 0>
    [[nodiscard]] auto send(::sluice::cxx::coro::EngineScheduler sched,
                            const T& item,
                            ::sluice::cxx::coro::CancelToken cancel = {}) noexcept {
        return detail::ChannelAwaiter<T, Capacity, ::sluice::cxx::coro::EngineScheduler, true>(
            this, sched, item, cancel);
    }

    [[nodiscard]] auto send(::sluice::cxx::coro::CoroCqDispatcher& cq_disp,
                            T&& item,
                            ::sluice::cxx::coro::CancelToken cancel = {}) noexcept {
        return detail::ChannelAwaiter<T, Capacity, ::sluice::cxx::coro::CoroCqDispatcher*, true>(
            this, &cq_disp, std::move(item), cancel);
    }

    template <bool Copy = std::is_nothrow_copy_constructible_v<T>,
              std::enable_if_t<Copy, int> = 0>
    [[nodiscard]] auto send(::sluice::cxx::coro::CoroCqDispatcher& cq_disp,
                            const T& item,
                            ::sluice::cxx::coro::CancelToken cancel = {}) noexcept {
        return detail::ChannelAwaiter<T, Capacity, ::sluice::cxx::coro::CoroCqDispatcher*, true>(
            this, &cq_disp, item, cancel);
    }

    [[nodiscard]] auto send(EnvResumeTarget target,
                            T&& item,
                            ::sluice::cxx::coro::CancelToken cancel = {}) noexcept {
        return detail::ChannelAwaiter<T, Capacity, EnvResumeTarget, true>(
            this, target, std::move(item), cancel);
    }

    template <bool Copy = std::is_nothrow_copy_constructible_v<T>,
              std::enable_if_t<Copy, int> = 0>
    [[nodiscard]] auto send(EnvResumeTarget target,
                            const T& item,
                            ::sluice::cxx::coro::CancelToken cancel = {}) noexcept {
        return detail::ChannelAwaiter<T, Capacity, EnvResumeTarget, true>(
            this, target, item, cancel);
    }

    template <typename U,
              std::enable_if_t<!detail::kIsChannelTargetType<U> &&
                                   std::is_nothrow_constructible_v<T, U&&> &&
                                   !std::is_same_v<std::decay_t<U>, ::sluice::cxx::coro::CancelToken>,
                               int> = 0>
    [[nodiscard]] auto send(U&& item,
                            ::sluice::cxx::coro::CancelToken cancel = {}) noexcept {
        return detail::ChannelAwaiter<T, Capacity, EnvResumeTarget, true>(
            this, EnvResumeTarget{}, T(std::forward<U>(item)), cancel);
    }

    // --- Async recv ---

    [[nodiscard]] auto recv(::sluice::cxx::coro::EngineScheduler sched,
                            ::sluice::cxx::coro::CancelToken cancel = {}) noexcept {
        return detail::ChannelAwaiter<T, Capacity, ::sluice::cxx::coro::EngineScheduler, false>(
            this, sched, cancel);
    }

    [[nodiscard]] auto recv(::sluice::cxx::coro::CoroCqDispatcher& cq_disp,
                            ::sluice::cxx::coro::CancelToken cancel = {}) noexcept {
        return detail::ChannelAwaiter<T, Capacity, ::sluice::cxx::coro::CoroCqDispatcher*, false>(
            this, &cq_disp, cancel);
    }

    [[nodiscard]] auto recv(EnvResumeTarget target,
                            ::sluice::cxx::coro::CancelToken cancel = {}) noexcept {
        return detail::ChannelAwaiter<T, Capacity, EnvResumeTarget, false>(this, target, cancel);
    }

    [[nodiscard]] auto recv(::sluice::cxx::coro::CancelToken cancel = {}) noexcept {
        return detail::ChannelAwaiter<T, Capacity, EnvResumeTarget, false>(
            this, EnvResumeTarget{}, cancel);
    }

    // --- Zero-extra-frame timed send_for / recv_for ---

#if SLUICE_CXX_HAS_V17_TIMER
    [[nodiscard]] auto send_for(::sluice::cxx::coro::EngineScheduler sched,
                                uint64_t delay_ms,
                                T&& item,
                                ::sluice::cxx::coro::CancelToken cancel = {}) noexcept {
        return detail::TimedChannelAwaiter<
            T, Capacity, ::sluice::cxx::EngineRef, ::sluice::cxx::coro::EngineScheduler, true>(
            this, ::sluice::cxx::EngineRef::from_native(sched.engine), delay_ms, sched,
            std::move(item), cancel);
    }

    template <bool Copy = std::is_nothrow_copy_constructible_v<T>,
              std::enable_if_t<Copy, int> = 0>
    [[nodiscard]] auto send_for(::sluice::cxx::coro::EngineScheduler sched,
                                uint64_t delay_ms,
                                const T& item,
                                ::sluice::cxx::coro::CancelToken cancel = {}) noexcept {
        return detail::TimedChannelAwaiter<
            T, Capacity, ::sluice::cxx::EngineRef, ::sluice::cxx::coro::EngineScheduler, true>(
            this, ::sluice::cxx::EngineRef::from_native(sched.engine), delay_ms, sched,
            item, cancel);
    }

    [[nodiscard]] auto send_for(::sluice::cxx::coro::EngineScheduler sched,
                                ::sluice::cxx::coro::DurationMs delay,
                                T&& item,
                                ::sluice::cxx::coro::CancelToken cancel = {}) noexcept {
        return send_for(sched, delay.ms, std::move(item), cancel);
    }

    template <bool Copy = std::is_nothrow_copy_constructible_v<T>,
              std::enable_if_t<Copy, int> = 0>
    [[nodiscard]] auto send_for(::sluice::cxx::coro::EngineScheduler sched,
                                ::sluice::cxx::coro::DurationMs delay,
                                const T& item,
                                ::sluice::cxx::coro::CancelToken cancel = {}) noexcept {
        return send_for(sched, delay.ms, item, cancel);
    }

    [[nodiscard]] auto recv_for(::sluice::cxx::coro::EngineScheduler sched,
                                uint64_t delay_ms,
                                ::sluice::cxx::coro::CancelToken cancel = {}) noexcept {
        return detail::TimedChannelAwaiter<
            T, Capacity, ::sluice::cxx::EngineRef, ::sluice::cxx::coro::EngineScheduler, false>(
            this, ::sluice::cxx::EngineRef::from_native(sched.engine), delay_ms, sched, cancel);
    }

    [[nodiscard]] auto recv_for(::sluice::cxx::coro::EngineScheduler sched,
                                ::sluice::cxx::coro::DurationMs delay,
                                ::sluice::cxx::coro::CancelToken cancel = {}) noexcept {
        return recv_for(sched, delay.ms, cancel);
    }
#endif // SLUICE_CXX_HAS_V17_TIMER

    template <typename Backend,
              std::enable_if_t<!std::is_same_v<std::decay_t<Backend>,
                                               ::sluice::cxx::coro::EngineScheduler>,
                               int> = 0>
    [[nodiscard]] auto send_for(Backend& backend,
                                uint64_t delay_ms,
                                ::sluice::cxx::coro::EngineScheduler sched,
                                T&& item,
                                ::sluice::cxx::coro::CancelToken cancel = {}) noexcept {
        return detail::TimedChannelAwaiter<
            T, Capacity, Backend, ::sluice::cxx::coro::EngineScheduler, true>(
            this, backend, delay_ms, sched, std::move(item), cancel);
    }

    template <typename Backend,
              bool Copy = std::is_nothrow_copy_constructible_v<T>,
              std::enable_if_t<!std::is_same_v<std::decay_t<Backend>,
                                               ::sluice::cxx::coro::EngineScheduler> &&
                                   Copy,
                               int> = 0>
    [[nodiscard]] auto send_for(Backend& backend,
                                uint64_t delay_ms,
                                ::sluice::cxx::coro::EngineScheduler sched,
                                const T& item,
                                ::sluice::cxx::coro::CancelToken cancel = {}) noexcept {
        return detail::TimedChannelAwaiter<
            T, Capacity, Backend, ::sluice::cxx::coro::EngineScheduler, true>(
            this, backend, delay_ms, sched, item, cancel);
    }

    template <typename Backend,
              std::enable_if_t<!std::is_same_v<std::decay_t<Backend>,
                                               ::sluice::cxx::coro::EngineScheduler>,
                               int> = 0>
    [[nodiscard]] auto send_for(Backend& backend,
                                ::sluice::cxx::coro::DurationMs delay,
                                ::sluice::cxx::coro::EngineScheduler sched,
                                T&& item,
                                ::sluice::cxx::coro::CancelToken cancel = {}) noexcept {
        return send_for(backend, delay.ms, sched, std::move(item), cancel);
    }

    template <typename Backend,
              bool Copy = std::is_nothrow_copy_constructible_v<T>,
              std::enable_if_t<!std::is_same_v<std::decay_t<Backend>,
                                               ::sluice::cxx::coro::EngineScheduler> &&
                                   Copy,
                               int> = 0>
    [[nodiscard]] auto send_for(Backend& backend,
                                ::sluice::cxx::coro::DurationMs delay,
                                ::sluice::cxx::coro::EngineScheduler sched,
                                const T& item,
                                ::sluice::cxx::coro::CancelToken cancel = {}) noexcept {
        return send_for(backend, delay.ms, sched, item, cancel);
    }

    template <typename Backend>
    [[nodiscard]] auto send_for(Backend& backend,
                                uint64_t delay_ms,
                                ::sluice::cxx::coro::CoroCqDispatcher& cq_disp,
                                T&& item,
                                ::sluice::cxx::coro::CancelToken cancel = {}) noexcept {
        return detail::TimedChannelAwaiter<
            T, Capacity, Backend, ::sluice::cxx::coro::CoroCqDispatcher*, true>(
            this, backend, delay_ms, &cq_disp, std::move(item), cancel);
    }

    template <typename Backend,
              bool Copy = std::is_nothrow_copy_constructible_v<T>,
              std::enable_if_t<Copy, int> = 0>
    [[nodiscard]] auto send_for(Backend& backend,
                                uint64_t delay_ms,
                                ::sluice::cxx::coro::CoroCqDispatcher& cq_disp,
                                const T& item,
                                ::sluice::cxx::coro::CancelToken cancel = {}) noexcept {
        return detail::TimedChannelAwaiter<
            T, Capacity, Backend, ::sluice::cxx::coro::CoroCqDispatcher*, true>(
            this, backend, delay_ms, &cq_disp, item, cancel);
    }

    template <typename Backend>
    [[nodiscard]] auto send_for(Backend& backend,
                                ::sluice::cxx::coro::DurationMs delay,
                                ::sluice::cxx::coro::CoroCqDispatcher& cq_disp,
                                T&& item,
                                ::sluice::cxx::coro::CancelToken cancel = {}) noexcept {
        return send_for(backend, delay.ms, cq_disp, std::move(item), cancel);
    }

    template <typename Backend,
              bool Copy = std::is_nothrow_copy_constructible_v<T>,
              std::enable_if_t<Copy, int> = 0>
    [[nodiscard]] auto send_for(Backend& backend,
                                ::sluice::cxx::coro::DurationMs delay,
                                ::sluice::cxx::coro::CoroCqDispatcher& cq_disp,
                                const T& item,
                                ::sluice::cxx::coro::CancelToken cancel = {}) noexcept {
        return send_for(backend, delay.ms, cq_disp, item, cancel);
    }

    template <typename Backend>
    [[nodiscard]] auto recv_for(Backend& backend,
                                uint64_t delay_ms,
                                ::sluice::cxx::coro::EngineScheduler sched,
                                ::sluice::cxx::coro::CancelToken cancel = {}) noexcept {
        return detail::TimedChannelAwaiter<
            T, Capacity, Backend, ::sluice::cxx::coro::EngineScheduler, false>(
            this, backend, delay_ms, sched, cancel);
    }

    template <typename Backend>
    [[nodiscard]] auto recv_for(Backend& backend,
                                ::sluice::cxx::coro::DurationMs delay,
                                ::sluice::cxx::coro::EngineScheduler sched,
                                ::sluice::cxx::coro::CancelToken cancel = {}) noexcept {
        return recv_for(backend, delay.ms, sched, cancel);
    }

    template <typename Backend>
    [[nodiscard]] auto recv_for(Backend& backend,
                                uint64_t delay_ms,
                                ::sluice::cxx::coro::CoroCqDispatcher& cq_disp,
                                ::sluice::cxx::coro::CancelToken cancel = {}) noexcept {
        return detail::TimedChannelAwaiter<
            T, Capacity, Backend, ::sluice::cxx::coro::CoroCqDispatcher*, false>(
            this, backend, delay_ms, &cq_disp, cancel);
    }

    template <typename Backend>
    [[nodiscard]] auto recv_for(Backend& backend,
                                ::sluice::cxx::coro::DurationMs delay,
                                ::sluice::cxx::coro::CoroCqDispatcher& cq_disp,
                                ::sluice::cxx::coro::CancelToken cancel = {}) noexcept {
        return recv_for(backend, delay.ms, cq_disp, cancel);
    }

    // --- Close & inspection ---

    void close() noexcept {
        detail::ChannelWaiterBase* send_list = nullptr;
        detail::ChannelWaiterBase* recv_list = nullptr;
        {
            detail::SpinLockGuard lk(lock_);
            if (closed_) {
                return;
            }
            closed_ = true;
            send_list = send_head_;
            recv_list = recv_head_;
            send_head_ = nullptr;
            send_tail_ = nullptr;
            recv_head_ = nullptr;
            recv_tail_ = nullptr;
            mark_closing_list_locked(send_list);
            mark_closing_list_locked(recv_list);
        }
        dispatch_detached_list(send_list);
        dispatch_detached_list(recv_list);
    }

    [[nodiscard]] bool is_closed() const noexcept {
        detail::SpinLockGuard lk(lock_);
        return closed_;
    }

    [[nodiscard]] std::size_t size() const noexcept {
        detail::SpinLockGuard lk(lock_);
        return count_;
    }

    [[nodiscard]] bool empty() const noexcept {
        detail::SpinLockGuard lk(lock_);
        return count_ == 0u;
    }

    [[nodiscard]] bool full() const noexcept {
        detail::SpinLockGuard lk(lock_);
        return count_ == Capacity;
    }

    [[nodiscard]] static constexpr std::size_t capacity() noexcept {
        return Capacity;
    }

private:
    static void mark_closing_list_locked(detail::ChannelWaiterBase* list) noexcept {
        for (detail::ChannelWaiterBase* w = list; w != nullptr; w = w->next) {
            w->prev = nullptr;
            w->in_queue = false;
            w->result_ec = SLC_ERR_ENGINE_CLOSING;
            w->state.store(static_cast<uint8_t>(detail::WaiterState::claimed_peer),
                           std::memory_order_release);
        }
    }

    static void dispatch_detached_list(detail::ChannelWaiterBase* list) noexcept {
        while (list != nullptr) {
            // Must read `next` strictly before dispatch_fn (waiter frame may be destroyed after).
            detail::ChannelWaiterBase* const next = list->next;
            list->next = nullptr;
            list->dispatch_fn(list);
            list = next;
        }
    }

    static detail::ChannelWaiterBase* pop_front_locked(detail::ChannelWaiterBase*& head,
                                                       detail::ChannelWaiterBase*& tail) noexcept {
        detail::ChannelWaiterBase* const w = head;
        head = w->next;
        if (head != nullptr) {
            head->prev = nullptr;
        } else {
            tail = nullptr;
        }
        w->prev = nullptr;
        w->next = nullptr;
        w->in_queue = false;
        return w;
    }

    void enqueue_send_locked(detail::ChannelWaiterBase* w) noexcept {
        assert(count_ == Capacity && !closed_ && recv_head_ == nullptr);
        w->prev = send_tail_;
        w->next = nullptr;
        if (send_tail_ != nullptr) {
            send_tail_->next = w;
        } else {
            send_head_ = w;
        }
        send_tail_ = w;
        w->in_queue = true;
    }

    void enqueue_recv_locked(detail::ChannelWaiterBase* w) noexcept {
        assert(count_ == 0u && !closed_ && send_head_ == nullptr);
        w->prev = recv_tail_;
        w->next = nullptr;
        if (recv_tail_ != nullptr) {
            recv_tail_->next = w;
        } else {
            recv_head_ = w;
        }
        recv_tail_ = w;
        w->in_queue = true;
    }

    void unlink_waiter_locked(detail::ChannelWaiterBase* w) noexcept {
        if (!w->in_queue) {
            return;
        }
        if (w->prev != nullptr) {
            w->prev->next = w->next;
        } else if (send_head_ == w) {
            send_head_ = w->next;
        } else if (recv_head_ == w) {
            recv_head_ = w->next;
        }

        if (w->next != nullptr) {
            w->next->prev = w->prev;
        } else if (send_tail_ == w) {
            send_tail_ = w->prev;
        } else if (recv_tail_ == w) {
            recv_tail_ = w->prev;
        }

        w->prev = nullptr;
        w->next = nullptr;
        w->in_queue = false;
    }

    bool try_send_locked(detail::SlotStorage<T>& src,
                         detail::ChannelWaiterBase*& out_wake,
                         slc_err_t& out_ec) noexcept {
        out_wake = nullptr;
        if (closed_) {
            out_ec = SLC_ERR_ENGINE_CLOSING;
            return true;
        }
        if (recv_head_ != nullptr) {
            detail::ChannelWaiterBase* const rw = pop_front_locked(recv_head_, recv_tail_);
            auto* const dst = static_cast<detail::SlotStorage<T>*>(rw->item_slot);
            dst->emplace(src.take());
            rw->result_ec = SLC_OK;
            rw->state.store(static_cast<uint8_t>(detail::WaiterState::claimed_peer),
                            std::memory_order_release);
            out_wake = rw;
            out_ec = SLC_OK;
            return true;
        }
        if (count_ < Capacity) {
            ring_[tail_].emplace(src.take());
            tail_ = (tail_ + 1u) % Capacity;
            ++count_;
            out_ec = SLC_OK;
            return true;
        }
        return false;
    }

    bool try_recv_locked(detail::SlotStorage<T>& dst,
                         detail::ChannelWaiterBase*& out_wake,
                         slc_err_t& out_ec) noexcept {
        out_wake = nullptr;
        if (count_ > 0u) {
            dst.emplace(ring_[head_].take());
            head_ = (head_ + 1u) % Capacity;
            --count_;
            if (send_head_ != nullptr) {
                detail::ChannelWaiterBase* const sw = pop_front_locked(send_head_, send_tail_);
                auto* const src = static_cast<detail::SlotStorage<T>*>(sw->item_slot);
                ring_[tail_].emplace(src->take());
                tail_ = (tail_ + 1u) % Capacity;
                ++count_;
                sw->result_ec = SLC_OK;
                sw->state.store(static_cast<uint8_t>(detail::WaiterState::claimed_peer),
                                std::memory_order_release);
                out_wake = sw;
            }
            out_ec = SLC_OK;
            return true;
        }
        if (closed_) {
            out_ec = SLC_ERR_ENGINE_CLOSING;
            return true;
        }
        return false;
    }

    detail::SlotStorage<T>    ring_[Capacity]{};
    std::size_t               head_ = 0u;
    std::size_t               tail_ = 0u;
    std::size_t               count_ = 0u;
    bool                      closed_ = false;
    detail::ChannelWaiterBase* send_head_ = nullptr;
    detail::ChannelWaiterBase* send_tail_ = nullptr;
    detail::ChannelWaiterBase* recv_head_ = nullptr;
    detail::ChannelWaiterBase* recv_tail_ = nullptr;
    mutable std::atomic_flag  lock_ = ATOMIC_FLAG_INIT;
    std::atomic<uint32_t>     active_waiters_{0u};
};

// ============================================================================
// ByteGate-coupled AsyncChannel: LeasedItem<T> & GateAsyncChannel
// ============================================================================

template <typename T>
struct LeasedItem {
    T                    value;
    ::sluice::cxx::Lease lease;
};

struct FixedItemBytes {
    int64_t bytes = 1;
    template <typename T>
    [[nodiscard]] constexpr int64_t operator()(const T&) const noexcept {
        return bytes;
    }
};

namespace detail {

template <typename T, typename InnerAwaiter>
class [[nodiscard]] GateRecvAwaiter : public ::sluice::cxx::coro::detail::EnvAwareTag {
public:
    template <typename Ch, typename Target>
    GateRecvAwaiter(Ch* ch, Target target, ::sluice::cxx::coro::CancelToken cancel) noexcept
        : inner_(ch, target, cancel) {}

    GateRecvAwaiter(const GateRecvAwaiter&) = delete;
    GateRecvAwaiter& operator=(const GateRecvAwaiter&) = delete;
    GateRecvAwaiter(GateRecvAwaiter&&) = delete;
    GateRecvAwaiter& operator=(GateRecvAwaiter&&) = delete;

    void bind_parent_env(const ::sluice::cxx::coro::CoroEnv* env) noexcept {
        inner_.bind_parent_env(env);
    }

    [[nodiscard]] bool await_ready() noexcept { return inner_.await_ready(); }
    [[nodiscard]] bool await_suspend(std::coroutine_handle<> h) noexcept {
        return inner_.await_suspend(h);
    }
    [[nodiscard]] ::sluice::cxx::Expected<T, ::sluice::cxx::Error> await_resume() noexcept {
        auto res = inner_.await_resume();
        if (!res) {
            return ::sluice::cxx::Expected<T, ::sluice::cxx::Error>(
                ::sluice::cxx::unexpect, res.error());
        }
        T val(std::move(res->value));
        // res->lease releases automatically on scope exit.
        return ::sluice::cxx::Expected<T, ::sluice::cxx::Error>(
            ::sluice::cxx::in_place, std::move(val));
    }

private:
    InnerAwaiter inner_;
};

} // namespace detail

template <typename T, std::size_t Capacity, typename SizeFn = FixedItemBytes>
class GateAsyncChannel {
    static_assert(std::is_nothrow_invocable_r_v<int64_t, const SizeFn&, const T&>,
                  "GateAsyncChannel SizeFn must be noexcept invocable as (const T&) -> int64_t");

public:
    using value_type = T;
    using leased_type = LeasedItem<T>;
    using channel_type = AsyncChannel<LeasedItem<T>, Capacity>;
    static constexpr std::size_t kCapacity = Capacity;

    explicit GateAsyncChannel(::sluice::cxx::GateRef gate,
                              ::sluice::cxx::LaneClass lane_cls = ::sluice::cxx::LaneClass::fast,
                              SizeFn size_fn = {}) noexcept
        : gate_(gate), lane_cls_(lane_cls), size_fn_(std::move(size_fn)) {}

    explicit GateAsyncChannel(::sluice::cxx::ByteGate& gate,
                              ::sluice::cxx::LaneClass lane_cls = ::sluice::cxx::LaneClass::fast,
                              SizeFn size_fn = {}) noexcept
        : gate_(gate.ref()), lane_cls_(lane_cls), size_fn_(std::move(size_fn)) {}

    GateAsyncChannel(const GateAsyncChannel&) = delete;
    GateAsyncChannel& operator=(const GateAsyncChannel&) = delete;
    GateAsyncChannel(GateAsyncChannel&&) = delete;
    GateAsyncChannel& operator=(GateAsyncChannel&&) = delete;

    [[nodiscard]] ::sluice::cxx::Status try_send(
        T&& item,
        uint32_t ordinal = 0u,
        ::sluice::cxx::GroupRef group = {}) noexcept {
        if (ch_.is_closed()) {
            return ::sluice::cxx::Status(::sluice::cxx::Error::engine_closing);
        }
        const int64_t bytes = size_fn_(item);
        auto lease_res = gate_.try_acquire(lane_cls_, bytes, ordinal, group);
        if (!lease_res) {
            return ::sluice::cxx::Status(lease_res.error());
        }
        LeasedItem<T> leased{std::move(item), std::move(*lease_res)};
        const ::sluice::cxx::Status st = ch_.try_send(std::move(leased));
        if (!st) {
            // AsyncChannel::try_send guarantees `leased` is untouched on failure.
            if constexpr (std::is_nothrow_move_assignable_v<T>) {
                item = std::move(leased.value);
            }
            return st;
        }
        return ::sluice::cxx::Status::ok();
    }

    template <typename Arena>
    [[nodiscard]] ::sluice::cxx::coro::Task<::sluice::cxx::Status> send(
        std::allocator_arg_t,
        Arena& arena,
        ::sluice::cxx::coro::EngineScheduler target,
        T&& item,
        ::sluice::cxx::OpAttrs attrs = {},
        ::sluice::cxx::coro::CancelToken cancel = {},
        uint32_t ordinal = 0u,
        ::sluice::cxx::GroupRef group = {}) noexcept {
        return send_coro_engine(
            std::allocator_arg, arena, target, std::move(item), attrs, cancel, ordinal, group);
    }

    template <typename Arena>
    [[nodiscard]] ::sluice::cxx::coro::Task<::sluice::cxx::Status> send(
        std::allocator_arg_t,
        Arena& arena,
        ::sluice::cxx::coro::CoroCqDispatcher& cq_disp,
        T&& item,
        ::sluice::cxx::OpAttrs attrs = {},
        ::sluice::cxx::coro::CancelToken cancel = {},
        uint32_t ordinal = 0u,
        ::sluice::cxx::GroupRef group = {}) noexcept {
        return send_coro_cq(
            std::allocator_arg, arena, &cq_disp, std::move(item), attrs, cancel, ordinal, group);
    }

#if SLUICE_CXX_CORO_DEFAULT_HEAP_ENABLED
    [[nodiscard]] ::sluice::cxx::coro::Task<::sluice::cxx::Status> send(
        ::sluice::cxx::coro::EngineScheduler target,
        T&& item,
        ::sluice::cxx::OpAttrs attrs = {},
        ::sluice::cxx::coro::CancelToken cancel = {},
        uint32_t ordinal = 0u,
        ::sluice::cxx::GroupRef group = {}) {
        return send_coro_engine_heap(target, std::move(item), attrs, cancel, ordinal, group);
    }

    [[nodiscard]] ::sluice::cxx::coro::Task<::sluice::cxx::Status> send(
        ::sluice::cxx::coro::CoroCqDispatcher& cq_disp,
        T&& item,
        ::sluice::cxx::OpAttrs attrs = {},
        ::sluice::cxx::coro::CancelToken cancel = {},
        uint32_t ordinal = 0u,
        ::sluice::cxx::GroupRef group = {}) {
        return send_coro_cq_heap(&cq_disp, std::move(item), attrs, cancel, ordinal, group);
    }
#endif

    [[nodiscard]] ::sluice::cxx::Expected<LeasedItem<T>, ::sluice::cxx::Error>
    try_recv_leased() noexcept {
        return ch_.try_recv();
    }

    [[nodiscard]] auto recv_leased(::sluice::cxx::coro::EngineScheduler sched,
                                   ::sluice::cxx::coro::CancelToken cancel = {}) noexcept {
        return ch_.recv(sched, cancel);
    }

    [[nodiscard]] auto recv_leased(::sluice::cxx::coro::CoroCqDispatcher& cq_disp,
                                   ::sluice::cxx::coro::CancelToken cancel = {}) noexcept {
        return ch_.recv(cq_disp, cancel);
    }

    [[nodiscard]] auto recv_leased(EnvResumeTarget target,
                                   ::sluice::cxx::coro::CancelToken cancel = {}) noexcept {
        return ch_.recv(target, cancel);
    }

    [[nodiscard]] auto recv_leased(::sluice::cxx::coro::CancelToken cancel = {}) noexcept {
        return ch_.recv(cancel);
    }

    [[nodiscard]] ::sluice::cxx::Expected<T, ::sluice::cxx::Error> try_recv() noexcept {
        auto res = ch_.try_recv();
        if (!res) {
            return ::sluice::cxx::Expected<T, ::sluice::cxx::Error>(
                ::sluice::cxx::unexpect, res.error());
        }
        T val(std::move(res->value));
        return ::sluice::cxx::Expected<T, ::sluice::cxx::Error>(
            ::sluice::cxx::in_place, std::move(val));
    }

    [[nodiscard]] auto recv(::sluice::cxx::coro::EngineScheduler sched,
                            ::sluice::cxx::coro::CancelToken cancel = {}) noexcept {
        using Inner = detail::ChannelAwaiter<
            LeasedItem<T>, Capacity, ::sluice::cxx::coro::EngineScheduler, false>;
        return detail::GateRecvAwaiter<T, Inner>(&ch_, sched, cancel);
    }

    [[nodiscard]] auto recv(::sluice::cxx::coro::CoroCqDispatcher& cq_disp,
                            ::sluice::cxx::coro::CancelToken cancel = {}) noexcept {
        using Inner = detail::ChannelAwaiter<
            LeasedItem<T>, Capacity, ::sluice::cxx::coro::CoroCqDispatcher*, false>;
        return detail::GateRecvAwaiter<T, Inner>(&ch_, &cq_disp, cancel);
    }

    [[nodiscard]] auto recv(EnvResumeTarget target,
                            ::sluice::cxx::coro::CancelToken cancel = {}) noexcept {
        using Inner = detail::ChannelAwaiter<LeasedItem<T>, Capacity, EnvResumeTarget, false>;
        return detail::GateRecvAwaiter<T, Inner>(&ch_, target, cancel);
    }

    [[nodiscard]] auto recv(::sluice::cxx::coro::CancelToken cancel = {}) noexcept {
        using Inner = detail::ChannelAwaiter<LeasedItem<T>, Capacity, EnvResumeTarget, false>;
        return detail::GateRecvAwaiter<T, Inner>(&ch_, EnvResumeTarget{}, cancel);
    }

    void close() noexcept { ch_.close(); }
    [[nodiscard]] bool is_closed() const noexcept { return ch_.is_closed(); }
    [[nodiscard]] std::size_t size() const noexcept { return ch_.size(); }
    [[nodiscard]] bool empty() const noexcept { return ch_.empty(); }
    [[nodiscard]] bool full() const noexcept { return ch_.full(); }
    [[nodiscard]] static constexpr std::size_t capacity() noexcept { return Capacity; }

    [[nodiscard]] channel_type& channel() noexcept { return ch_; }
    [[nodiscard]] const channel_type& channel() const noexcept { return ch_; }
    [[nodiscard]] ::sluice::cxx::GateRef gate() const noexcept { return gate_; }

private:
    template <typename Arena>
    ::sluice::cxx::coro::Task<::sluice::cxx::Status> send_coro_engine(
        std::allocator_arg_t,
        Arena&,
        ::sluice::cxx::coro::EngineScheduler target,
        T item,
        ::sluice::cxx::OpAttrs attrs,
        ::sluice::cxx::coro::CancelToken cancel,
        uint32_t ordinal,
        ::sluice::cxx::GroupRef group) noexcept {
        const auto& env = co_await ::sluice::cxx::coro::current_env();
        const auto eff_cancel = cancel.valid() ? cancel : env.cancel;
        if (ch_.is_closed()) {
            co_return ::sluice::cxx::Status(::sluice::cxx::Error::engine_closing);
        }
        auto lease_res = co_await ::sluice::cxx::coro::acquire(
            gate_, lane_cls_, size_fn_(item), target, attrs, eff_cancel, ordinal, group);
        if (!lease_res) {
            co_return ::sluice::cxx::Status(lease_res.error());
        }
        co_return co_await ch_.send(
            target, LeasedItem<T>{std::move(item), std::move(*lease_res)}, eff_cancel);
    }

    template <typename Arena>
    ::sluice::cxx::coro::Task<::sluice::cxx::Status> send_coro_cq(
        std::allocator_arg_t,
        Arena&,
        ::sluice::cxx::coro::CoroCqDispatcher* cq_disp,
        T item,
        ::sluice::cxx::OpAttrs attrs,
        ::sluice::cxx::coro::CancelToken cancel,
        uint32_t ordinal,
        ::sluice::cxx::GroupRef group) noexcept {
        const auto& env = co_await ::sluice::cxx::coro::current_env();
        const auto eff_cancel = cancel.valid() ? cancel : env.cancel;
        if (cq_disp == nullptr) {
            co_return ::sluice::cxx::Status(::sluice::cxx::Error::invalid_arg);
        }
        if (ch_.is_closed()) {
            co_return ::sluice::cxx::Status(::sluice::cxx::Error::engine_closing);
        }
        // Erratum C3: coro::acquire takes CoroCqDispatcher& by reference.
        auto lease_res = co_await ::sluice::cxx::coro::acquire(
            gate_, lane_cls_, size_fn_(item), *cq_disp, attrs, eff_cancel, ordinal, group);
        if (!lease_res) {
            co_return ::sluice::cxx::Status(lease_res.error());
        }
        co_return co_await ch_.send(
            *cq_disp, LeasedItem<T>{std::move(item), std::move(*lease_res)}, eff_cancel);
    }

#if SLUICE_CXX_CORO_DEFAULT_HEAP_ENABLED
    ::sluice::cxx::coro::Task<::sluice::cxx::Status> send_coro_engine_heap(
        ::sluice::cxx::coro::EngineScheduler target,
        T item,
        ::sluice::cxx::OpAttrs attrs,
        ::sluice::cxx::coro::CancelToken cancel,
        uint32_t ordinal,
        ::sluice::cxx::GroupRef group) {
        const auto& env = co_await ::sluice::cxx::coro::current_env();
        const auto eff_cancel = cancel.valid() ? cancel : env.cancel;
        if (ch_.is_closed()) {
            co_return ::sluice::cxx::Status(::sluice::cxx::Error::engine_closing);
        }
        auto lease_res = co_await ::sluice::cxx::coro::acquire(
            gate_, lane_cls_, size_fn_(item), target, attrs, eff_cancel, ordinal, group);
        if (!lease_res) {
            co_return ::sluice::cxx::Status(lease_res.error());
        }
        co_return co_await ch_.send(
            target, LeasedItem<T>{std::move(item), std::move(*lease_res)}, eff_cancel);
    }

    ::sluice::cxx::coro::Task<::sluice::cxx::Status> send_coro_cq_heap(
        ::sluice::cxx::coro::CoroCqDispatcher* cq_disp,
        T item,
        ::sluice::cxx::OpAttrs attrs,
        ::sluice::cxx::coro::CancelToken cancel,
        uint32_t ordinal,
        ::sluice::cxx::GroupRef group) {
        const auto& env = co_await ::sluice::cxx::coro::current_env();
        const auto eff_cancel = cancel.valid() ? cancel : env.cancel;
        if (cq_disp == nullptr) {
            co_return ::sluice::cxx::Status(::sluice::cxx::Error::invalid_arg);
        }
        if (ch_.is_closed()) {
            co_return ::sluice::cxx::Status(::sluice::cxx::Error::engine_closing);
        }
        // Erratum C3: coro::acquire takes CoroCqDispatcher& by reference.
        auto lease_res = co_await ::sluice::cxx::coro::acquire(
            gate_, lane_cls_, size_fn_(item), *cq_disp, attrs, eff_cancel, ordinal, group);
        if (!lease_res) {
            co_return ::sluice::cxx::Status(lease_res.error());
        }
        co_return co_await ch_.send(
            *cq_disp, LeasedItem<T>{std::move(item), std::move(*lease_res)}, eff_cancel);
    }
#endif

    channel_type             ch_{};
    ::sluice::cxx::GateRef   gate_{};
    ::sluice::cxx::LaneClass lane_cls_ = ::sluice::cxx::LaneClass::fast;
    SizeFn                   size_fn_{};
};

} // namespace coro_ext
} // namespace sluice

#endif // SLUICE_CORO_EXT_CHANNEL_HPP
