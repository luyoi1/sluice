#ifndef SLUICE_CORO_EXT_WATCH_HPP
#define SLUICE_CORO_EXT_WATCH_HPP

#include <atomic>
#include <cassert>
#include <coroutine>
#include <cstddef>
#include <cstdint>
#include <new>
#include <type_traits>
#include <utility>

#include <sluice/coro_ext/detail.hpp>
#include <sluice/cxx/coro.hpp>

namespace sluice {
namespace coro_ext {

template <typename T>
class Watch;

template <typename T>
class WatchReceiver;

template <typename T>
class WatchReadGuard;

namespace detail {

template <typename T>
struct WatchAccess {
    static void enqueue_waiter_locked(const Watch<T>& w, IntrusiveWaiterBase* waiter) noexcept {
        w.enqueue_waiter_locked(waiter);
    }
    static void unlink_waiter_locked(const Watch<T>& w, IntrusiveWaiterBase* waiter) noexcept {
        w.unlink_waiter_locked(waiter);
    }
    static std::atomic_flag& waiter_lock_of(const Watch<T>& w) noexcept {
        return w.waiter_lock_;
    }
    static std::atomic<uint32_t>& active_waiters_of(const Watch<T>& w) noexcept {
        return w.active_waiters_;
    }
    static uint64_t version_relaxed(const Watch<T>& w) noexcept {
        return w.version_.load(std::memory_order_acquire);
    }
    static bool closed_relaxed(const Watch<T>& w) noexcept {
        return w.closed_.load(std::memory_order_acquire);
    }
    static const Watch<T>* watch_of(const WatchReceiver<T>& rx) noexcept {
        return rx.watch_;
    }
    static uint64_t seen_of(const WatchReceiver<T>& rx) noexcept {
        return rx.seen_version_;
    }
    static void set_seen(WatchReceiver<T>& rx, uint64_t ver) noexcept {
        rx.seen_version_ = ver;
    }
    static void unlock_shared(const Watch<T>& w) noexcept {
        w.rw_lock_.unlock_shared();
    }
    static const T& value_ref(const Watch<T>& w) noexcept {
        return w.value_.get();
    }
    static bool try_poll_changed_locked(const Watch<T>& w,
                                        uint64_t seen,
                                        uint64_t& out_ver,
                                        slc_err_t& out_ec) noexcept {
        const uint64_t cur = w.version_.load(std::memory_order_acquire);
        // Final-update-before-close: ALWAYS observe newer version even when closed_.
        if (cur != seen) {
            out_ver = cur;
            out_ec = SLC_OK;
            return true;
        }
        if (w.closed_.load(std::memory_order_acquire)) {
            out_ver = seen;
            out_ec = SLC_ERR_ENGINE_CLOSING;
            return true;
        }
        return false;
    }
    static SelectArmStatus try_select_arm_changed_locked(const Watch<T>& w,
                                                         uint64_t seen,
                                                         uint64_t& out_ver,
                                                         IntrusiveWaiterBase* waiter,
                                                         std::atomic<uint32_t>* winner,
                                                         uint32_t branch_idx,
                                                         slc_err_t& out_ec) noexcept {
        if (winner->load(std::memory_order_acquire) != kSelectUnclaimed) {
            return SelectArmStatus::aborted_lost;
        }
        const uint64_t cur = w.version_.load(std::memory_order_acquire);
        const bool is_closed = w.closed_.load(std::memory_order_acquire);
        if (cur != seen || is_closed) {
            uint32_t exp = kSelectUnclaimed;
            if (!winner->compare_exchange_strong(
                    exp, branch_idx, std::memory_order_acq_rel, std::memory_order_acquire)) {
                return SelectArmStatus::aborted_lost;
            }
            if (cur != seen) {
                out_ver = cur;
                out_ec = SLC_OK;
            } else {
                out_ver = seen;
                out_ec = SLC_ERR_ENGINE_CLOSING;
            }
            return SelectArmStatus::completed_won;
        }
        waiter->select_winner = winner;
        waiter->select_branch = branch_idx;
        waiter->batch_accept_fn = nullptr;
        waiter->item_slot = &out_ver;
        waiter->item_is_raw = false;
        waiter->state.store(static_cast<uint8_t>(WaiterState::queued),
                            std::memory_order_release);
        w.enqueue_waiter_locked(waiter);
        return SelectArmStatus::armed;
    }
};

template <typename T, typename ResumeTarget>
class [[nodiscard]] WatchChangedAwaiter : public ::sluice::cxx::coro::detail::EnvAwareTag {
    using Self = WatchChangedAwaiter<T, ResumeTarget>;
    using Access = WatchAccess<T>;
    using TargetState = ChannelTargetState<Self, ResumeTarget>;

    static_assert(std::is_same_v<ResumeTarget, ::sluice::cxx::coro::EngineScheduler> ||
                      std::is_same_v<ResumeTarget, ::sluice::cxx::coro::CoroCqDispatcher*> ||
                      std::is_same_v<ResumeTarget, EnvResumeTarget>,
                  "WatchChangedAwaiter requires EngineScheduler, CoroCqDispatcher*, or EnvResumeTarget");

    friend struct ChannelTargetState<Self, ResumeTarget>;

public:
    WatchChangedAwaiter(WatchReceiver<T>* rx,
                        ResumeTarget target,
                        ::sluice::cxx::coro::CancelToken cancel) noexcept
        : rx_(rx),
          watch_(rx != nullptr ? Access::watch_of(*rx) : nullptr),
          seen_version_(rx != nullptr ? Access::seen_of(*rx) : 0u),
          target_(target),
          cancel_(cancel) {}

    WatchChangedAwaiter(const WatchChangedAwaiter&) = delete;
    WatchChangedAwaiter& operator=(const WatchChangedAwaiter&) = delete;
    WatchChangedAwaiter(WatchChangedAwaiter&&) = delete;
    WatchChangedAwaiter& operator=(WatchChangedAwaiter&&) = delete;

    ~WatchChangedAwaiter() noexcept {
        if (waiter_.state.load(std::memory_order_acquire) ==
            static_cast<uint8_t>(WaiterState::queued)) {
            ::sluice::cxx::detail::fatal_dtor_error(
                "WatchChangedAwaiter", ::sluice::cxx::Error::busy);
        }
        cancel_reg_.unregister();
        if (active_counted_) {
            active_counted_ = false;
            Access::active_waiters_of(*watch_).fetch_sub(1u, std::memory_order_acq_rel);
        }
    }

    void bind_parent_env(const ::sluice::cxx::coro::CoroEnv* env) noexcept {
        if (env != nullptr && !cancel_.valid() && env->cancel.valid()) {
            cancel_ = env->cancel;
        }
        target_.bind_env(env);
    }

    [[nodiscard]] bool await_ready() noexcept {
        if (rx_ == nullptr || watch_ == nullptr) {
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

        slc_err_t op_ec = SLC_OK;
        uint64_t new_ver = seen_version_;
        bool done = false;
        {
            SpinLockGuard lk(Access::waiter_lock_of(*watch_));
            done = Access::try_poll_changed_locked(*watch_, seen_version_, new_ver, op_ec);
        }
        if (done) {
            observed_version_ = new_ver;
            result_ec_ = op_ec;
            target_.release_guard();
            return true;
        }
        return false;
    }

    [[nodiscard]] bool await_suspend(std::coroutine_handle<> caller) noexcept {
        const slc_err_t g_ec = target_.begin_suspend_guard();
        if (g_ec != SLC_OK) {
            target_.release_guard();
            result_ec_ = g_ec;
            return false;
        }

        coro_ = caller;
        observed_version_ = seen_version_;
        waiter_.prev = nullptr;
        waiter_.next = nullptr;
        waiter_.dispatch_fn = &Self::waiter_dispatch_trampoline;
        waiter_.batch_accept_fn = nullptr;
        waiter_.item_slot = &observed_version_;
        waiter_.owner = this;
        waiter_.select_winner = nullptr;
        waiter_.select_branch = 0u;
        waiter_.state.store(static_cast<uint8_t>(WaiterState::idle), std::memory_order_relaxed);
        waiter_.in_queue = false;
        waiter_.item_is_raw = false;
        waiter_.result_ec = SLC_OK;
        Access::active_waiters_of(*watch_).fetch_add(1u, std::memory_order_acq_rel);
        active_counted_ = true;

        if (cancel_.valid()) {
            if (!cancel_reg_.try_register(cancel_, &Self::on_cancel_trampoline, this)) {
                result_ec_ = ::sluice::cxx::to_raw(cancel_.reason());
                active_counted_ = false;
                Access::active_waiters_of(*watch_).fetch_sub(1u, std::memory_order_acq_rel);
                target_.release_guard();
                return false;
            }
        }

        slc_err_t op_ec = SLC_OK;
        uint64_t new_ver = seen_version_;
        bool done = false;
        bool cancel_won_early = false;
        {
            SpinLockGuard lk(Access::waiter_lock_of(*watch_));
            uint8_t expected = static_cast<uint8_t>(WaiterState::idle);
            if (!waiter_.state.compare_exchange_strong(
                    expected,
                    static_cast<uint8_t>(WaiterState::queued),
                    std::memory_order_acq_rel,
                    std::memory_order_acquire)) {
                // Cancel callback already transitioned idle -> claimed_cancel;
                // never advance Watch version or overwrite terminal state.
                cancel_won_early = true;
            } else {
                done = Access::try_poll_changed_locked(*watch_, seen_version_, new_ver, op_ec);
                if (done) {
                    waiter_.state.store(static_cast<uint8_t>(WaiterState::claimed_peer),
                                        std::memory_order_release);
                } else {
                    Access::enqueue_waiter_locked(*watch_, &waiter_);
                }
            }
        }

        if (done) {
            observed_version_ = new_ver;
            cancel_reg_.unregister();
            active_counted_ = false;
            Access::active_waiters_of(*watch_).fetch_sub(1u, std::memory_order_acq_rel);
            target_.release_guard();
            result_ec_ = op_ec;
            return false;
        }
        if (cancel_won_early) {
            cancel_reg_.unregister();
            active_counted_ = false;
            Access::active_waiters_of(*watch_).fetch_sub(1u, std::memory_order_acq_rel);
            target_.release_guard();
            result_ec_ = ::sluice::cxx::to_raw(cancel_.reason());
            return false;
        }

        return true;
    }

    [[nodiscard]] ::sluice::cxx::Status await_resume() noexcept {
        cancel_reg_.unregister();
        if (active_counted_) {
            active_counted_ = false;
            Access::active_waiters_of(*watch_).fetch_sub(1u, std::memory_order_acq_rel);
        }
        const slc_err_t ec = result_ec_;
        if (ec == SLC_OK) {
            if (rx_ != nullptr) {
                Access::set_seen(*rx_, observed_version_);
            }
            return ::sluice::cxx::Status::ok();
        }
        return ::sluice::cxx::Status(::sluice::cxx::from_raw_error(ec));
    }

private:
    static void waiter_dispatch_trampoline(IntrusiveWaiterBase* base) noexcept {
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
            SpinLockGuard lk(Access::waiter_lock_of(*watch_));
            if (waiter_.in_queue &&
                waiter_.state.load(std::memory_order_acquire) ==
                    static_cast<uint8_t>(WaiterState::queued)) {
                waiter_.state.store(static_cast<uint8_t>(WaiterState::claimed_cancel),
                                    std::memory_order_release);
                Access::unlink_waiter_locked(*watch_, &waiter_);
                waiter_.result_ec = ::sluice::cxx::to_raw(cancel_.reason());
                won = true;
            }
        }
        if (won) {
            waiter_.dispatch_fn(&waiter_);
        }
    }

    WatchReceiver<T>*                       rx_ = nullptr;
    const Watch<T>*                         watch_ = nullptr;
    uint64_t                                seen_version_ = 0u;
    uint64_t                                observed_version_ = 0u;
    TargetState                             target_;
    ::sluice::cxx::coro::CancelToken        cancel_{};
    IntrusiveWaiterBase                     waiter_{};
    ::sluice::cxx::coro::CancelCallbackNode cancel_reg_{};
    std::coroutine_handle<>                 coro_{};
    slc_err_t                               result_ec_ = SLC_OK;
    bool                                    active_counted_ = false;
};

} // namespace detail

// Non-movable RAII shared-read guard holding Watch<T>::rw_lock_ in shared mode.
// MUST NOT be held across a `co_await` suspension point.
template <typename T>
class [[nodiscard]] WatchReadGuard {
    friend class Watch<T>;
    friend class WatchReceiver<T>;

    WatchReadGuard(const Watch<T>* w, uint64_t ver) noexcept : watch_(w), version_(ver) {}

public:
    WatchReadGuard(const WatchReadGuard&) = delete;
    WatchReadGuard& operator=(const WatchReadGuard&) = delete;
    WatchReadGuard(WatchReadGuard&&) = delete;
    WatchReadGuard& operator=(WatchReadGuard&&) = delete;

    ~WatchReadGuard() noexcept {
        if (watch_ != nullptr) {
            detail::WatchAccess<T>::unlock_shared(*watch_);
        }
    }

    [[nodiscard]] const T& operator*() const noexcept {
        return detail::WatchAccess<T>::value_ref(*watch_);
    }
    [[nodiscard]] const T* operator->() const noexcept {
        return &detail::WatchAccess<T>::value_ref(*watch_);
    }
    [[nodiscard]] uint64_t version() const noexcept {
        return version_;
    }

private:
    const Watch<T>* watch_   = nullptr;
    uint64_t        version_ = 0u;
};

template <typename T>
class Watch {
    static_assert(!std::is_void_v<T> && !std::is_reference_v<T> &&
                      !std::is_const_v<T> && !std::is_volatile_v<T>,
                  "Watch requires an unqualified object type T");
    static_assert(std::is_nothrow_move_constructible_v<T>,
                  "Watch requires nothrow move-constructible T");
    static_assert(std::is_nothrow_destructible_v<T>,
                  "Watch requires nothrow destructible T");
    static_assert(alignof(T) <= ::sluice::cxx::coro::kMaxFrameAlignment,
                  "Watch T alignment exceeds kMaxFrameAlignment (64B)");

    friend struct detail::WatchAccess<T>;
    friend class WatchReceiver<T>;

public:
    using value_type = T;

    explicit Watch(T&& initial) noexcept {
        value_.emplace(std::move(initial));
    }

    template <bool Copy = std::is_nothrow_copy_constructible_v<T>,
              std::enable_if_t<Copy, int> = 0>
    explicit Watch(const T& initial) noexcept {
        value_.emplace(initial);
    }

    template <typename... Args,
              std::enable_if_t<std::is_nothrow_constructible_v<T, Args&&...>, int> = 0>
    explicit Watch(std::in_place_t, Args&&... args) noexcept {
        value_.emplace(std::forward<Args>(args)...);
    }

    template <typename... Args,
              std::enable_if_t<std::is_nothrow_constructible_v<T, Args&&...>, int> = 0>
    explicit Watch(::sluice::cxx::in_place_t, Args&&... args) noexcept {
        value_.emplace(std::forward<Args>(args)...);
    }

    Watch(const Watch&) = delete;
    Watch& operator=(const Watch&) = delete;
    Watch(Watch&&) = delete;
    Watch& operator=(Watch&&) = delete;

    ~Watch() noexcept {
        if (waiter_head_ != nullptr ||
            active_waiters_.load(std::memory_order_acquire) != 0u) {
            ::sluice::cxx::detail::fatal_dtor_error("Watch", ::sluice::cxx::Error::busy);
        }
        value_.reset();
    }

    // --- Writer operations (thread-safe MPMC, strict lock order: rw_lock_ -> waiter_lock_) ---

    [[nodiscard]] ::sluice::cxx::Status send(T&& val) noexcept {
        detail::IntrusiveWaiterBase* detached = nullptr;
        {
            detail::RwWriteLockGuard rwk(rw_lock_);
            detail::SpinLockGuard lk(waiter_lock_);
            if (closed_.load(std::memory_order_relaxed)) {
                // Do NOT move from `val` when closed.
                return ::sluice::cxx::Status(::sluice::cxx::Error::engine_closing);
            }
            value_.reset();
            value_.emplace(std::move(val));
            detached = bump_version_and_detach_locked();
        }
        detail::dispatch_detached_list(detached);
        return ::sluice::cxx::Status::ok();
    }

    template <bool Copy = std::is_nothrow_copy_constructible_v<T>,
              std::enable_if_t<Copy, int> = 0>
    [[nodiscard]] ::sluice::cxx::Status send(const T& val) noexcept {
        detail::IntrusiveWaiterBase* detached = nullptr;
        {
            detail::RwWriteLockGuard rwk(rw_lock_);
            detail::SpinLockGuard lk(waiter_lock_);
            if (closed_.load(std::memory_order_relaxed)) {
                return ::sluice::cxx::Status(::sluice::cxx::Error::engine_closing);
            }
            value_.reset();
            value_.emplace(val);
            detached = bump_version_and_detach_locked();
        }
        detail::dispatch_detached_list(detached);
        return ::sluice::cxx::Status::ok();
    }

    // In-place mutation: `fn(T&) noexcept -> void` (always notifies) or `-> bool` (notifies iff true).
    // `fn` MUST NOT re-enter this Watch.
    template <typename Fn>
    [[nodiscard]] ::sluice::cxx::Status modify(Fn&& fn) noexcept {
        static_assert(std::is_nothrow_invocable_v<Fn&&, T&>,
                      "Watch::modify callback must be noexcept invocable with T&");
        using Ret = std::invoke_result_t<Fn&&, T&>;
        static_assert(std::is_void_v<Ret> || std::is_same_v<Ret, bool>,
                      "Watch::modify callback must return void or bool");

        detail::IntrusiveWaiterBase* detached = nullptr;
        {
            detail::RwWriteLockGuard rwk(rw_lock_);
            detail::SpinLockGuard lk(waiter_lock_);
            if (closed_.load(std::memory_order_relaxed)) {
                return ::sluice::cxx::Status(::sluice::cxx::Error::engine_closing);
            }
            bool notify = true;
            if constexpr (std::is_void_v<Ret>) {
                std::forward<Fn>(fn)(value_.get());
            } else {
                notify = std::forward<Fn>(fn)(value_.get());
            }
            if (notify) {
                detached = bump_version_and_detach_locked();
            }
        }
        detail::dispatch_detached_list(detached);
        return ::sluice::cxx::Status::ok();
    }

    void close() noexcept {
        detail::IntrusiveWaiterBase* detached = nullptr;
        {
            detail::SpinLockGuard lk(waiter_lock_);
            if (closed_.load(std::memory_order_relaxed)) {
                return;
            }
            closed_.store(true, std::memory_order_release);
            detached = waiter_head_;
            waiter_head_ = nullptr;
            waiter_tail_ = nullptr;
            for (detail::IntrusiveWaiterBase* w = detached; w != nullptr; w = w->next) {
                w->prev = nullptr;
                w->in_queue = false;
                if (detail::try_claim_waiter_locked(w)) {
                    w->result_ec = SLC_ERR_ENGINE_CLOSING;
                    w->state.store(static_cast<uint8_t>(detail::WaiterState::claimed_peer),
                                   std::memory_order_release);
                } else {
                    w->result_ec = SLC_ERR_CANCELLED;
                    w->state.store(static_cast<uint8_t>(detail::WaiterState::claimed_cancel),
                                   std::memory_order_release);
                }
            }
        }
        detail::dispatch_detached_list(detached);
    }

    // --- Subscriber creation (16B value handle, zero heap alloc) ---

    [[nodiscard]] WatchReceiver<T> subscribe() const noexcept {
        return WatchReceiver<T>(this, version_.load(std::memory_order_acquire));
    }

    [[nodiscard]] WatchReceiver<T> subscribe_initial() const noexcept {
        return WatchReceiver<T>(this, 0u);
    }

    // --- Direct read / inspection ---

    [[nodiscard]] WatchReadGuard<T> borrow() const noexcept {
        rw_lock_.lock_shared();
        const uint64_t ver = version_.load(std::memory_order_acquire);
        return WatchReadGuard<T>(this, ver);
    }

    template <bool Copy = std::is_nothrow_copy_constructible_v<T>,
              std::enable_if_t<Copy, int> = 0>
    [[nodiscard]] T get() const noexcept {
        detail::RwReadLockGuard rwk(rw_lock_);
        return value_.get();
    }

    [[nodiscard]] uint64_t version() const noexcept {
        return version_.load(std::memory_order_acquire);
    }

    [[nodiscard]] bool is_closed() const noexcept {
        return closed_.load(std::memory_order_acquire);
    }

    [[nodiscard]] uint32_t active_waiters() const noexcept {
        return active_waiters_.load(std::memory_order_acquire);
    }

private:
    detail::IntrusiveWaiterBase* bump_version_and_detach_locked() noexcept {
        const uint64_t new_ver = version_.load(std::memory_order_relaxed) + 1u;
        version_.store(new_ver, std::memory_order_release);
        detail::IntrusiveWaiterBase* const list = waiter_head_;
        waiter_head_ = nullptr;
        waiter_tail_ = nullptr;
        for (detail::IntrusiveWaiterBase* w = list; w != nullptr; w = w->next) {
            w->prev = nullptr;
            w->in_queue = false;
            if (detail::try_claim_waiter_locked(w)) {
                if (w->item_slot != nullptr) {
                    *static_cast<uint64_t*>(w->item_slot) = new_ver;
                }
                w->result_ec = SLC_OK;
                w->state.store(static_cast<uint8_t>(detail::WaiterState::claimed_peer),
                               std::memory_order_release);
            } else {
                w->result_ec = SLC_ERR_CANCELLED;
                w->state.store(static_cast<uint8_t>(detail::WaiterState::claimed_cancel),
                               std::memory_order_release);
            }
        }
        return list;
    }

    void enqueue_waiter_locked(detail::IntrusiveWaiterBase* w) const noexcept {
        w->prev = waiter_tail_;
        w->next = nullptr;
        if (waiter_tail_ != nullptr) {
            waiter_tail_->next = w;
        } else {
            waiter_head_ = w;
        }
        waiter_tail_ = w;
        w->in_queue = true;
    }

    void unlink_waiter_locked(detail::IntrusiveWaiterBase* w) const noexcept {
        if (!w->in_queue) {
            return;
        }
        if (w->prev != nullptr) {
            w->prev->next = w->next;
        } else if (waiter_head_ == w) {
            waiter_head_ = w->next;
        }

        if (w->next != nullptr) {
            w->next->prev = w->prev;
        } else if (waiter_tail_ == w) {
            waiter_tail_ = w->prev;
        }

        w->prev = nullptr;
        w->next = nullptr;
        w->in_queue = false;
    }

    detail::SlotStorage<T>               value_{};
    mutable detail::RwSpinLock           rw_lock_{};
    mutable std::atomic_flag             waiter_lock_ = ATOMIC_FLAG_INIT;
    std::atomic<bool>                    closed_{false};
    mutable std::atomic<uint32_t>        active_waiters_{0u};
    std::atomic<uint64_t>                version_{1u};
    mutable detail::IntrusiveWaiterBase* waiter_head_ = nullptr;
    mutable detail::IntrusiveWaiterBase* waiter_tail_ = nullptr;
};

template <typename T>
class WatchReceiver {
    friend struct detail::WatchAccess<T>;
    friend class Watch<T>;

    constexpr WatchReceiver(const Watch<T>* w, uint64_t seen) noexcept
        : watch_(w), seen_version_(seen) {}

public:
    using value_type = T;

    constexpr WatchReceiver() noexcept = default;
    constexpr WatchReceiver(const WatchReceiver&) noexcept = default;
    constexpr WatchReceiver& operator=(const WatchReceiver&) noexcept = default;

    [[nodiscard]] constexpr bool valid() const noexcept { return watch_ != nullptr; }
    [[nodiscard]] constexpr explicit operator bool() const noexcept { return valid(); }
    [[nodiscard]] constexpr uint64_t seen_version() const noexcept { return seen_version_; }

    // Non-blocking change check: true if version != seen_version, false if unchanged,
    // unexpect(Error::engine_closing) if unchanged AND closed.
    [[nodiscard]] ::sluice::cxx::Expected<bool, ::sluice::cxx::Error>
    has_changed() const noexcept {
        if (watch_ == nullptr) {
            return ::sluice::cxx::Expected<bool, ::sluice::cxx::Error>(
                ::sluice::cxx::unexpect, ::sluice::cxx::Error::invalid_arg);
        }
        detail::SpinLockGuard lk(watch_->waiter_lock_);
        if (watch_->version_.load(std::memory_order_acquire) != seen_version_) {
            return ::sluice::cxx::Expected<bool, ::sluice::cxx::Error>(
                ::sluice::cxx::in_place, true);
        }
        if (watch_->closed_.load(std::memory_order_acquire)) {
            return ::sluice::cxx::Expected<bool, ::sluice::cxx::Error>(
                ::sluice::cxx::unexpect, ::sluice::cxx::Error::engine_closing);
        }
        return ::sluice::cxx::Expected<bool, ::sluice::cxx::Error>(
            ::sluice::cxx::in_place, false);
    }

    void mark_seen() noexcept {
        if (watch_ != nullptr) {
            seen_version_ = watch_->version();
        }
    }

    void mark_changed() noexcept {
        seen_version_ = 0u;
    }

    [[nodiscard]] WatchReadGuard<T> borrow() const noexcept {
        assert(watch_ != nullptr && "WatchReceiver::borrow on invalid receiver");
        return watch_->borrow();
    }

    [[nodiscard]] WatchReadGuard<T> borrow_and_update() noexcept {
        assert(watch_ != nullptr && "WatchReceiver::borrow_and_update on invalid receiver");
        watch_->rw_lock_.lock_shared();
        const uint64_t ver = watch_->version_.load(std::memory_order_acquire);
        seen_version_ = ver;
        return WatchReadGuard<T>(watch_, ver);
    }

    template <bool Copy = std::is_nothrow_copy_constructible_v<T>,
              std::enable_if_t<Copy, int> = 0>
    [[nodiscard]] T get() const noexcept {
        assert(watch_ != nullptr && "WatchReceiver::get on invalid receiver");
        return watch_->get();
    }

    template <bool Copy = std::is_nothrow_copy_constructible_v<T>,
              std::enable_if_t<Copy, int> = 0>
    [[nodiscard]] T get_and_update() noexcept {
        assert(watch_ != nullptr && "WatchReceiver::get_and_update on invalid receiver");
        detail::RwReadLockGuard rwk(watch_->rw_lock_);
        seen_version_ = watch_->version_.load(std::memory_order_acquire);
        return watch_->value_.get();
    }

    // --- Async changed() awaiters ---

    [[nodiscard]] auto changed(::sluice::cxx::coro::EngineScheduler sched,
                               ::sluice::cxx::coro::CancelToken cancel = {}) noexcept {
        return detail::WatchChangedAwaiter<T, ::sluice::cxx::coro::EngineScheduler>(
            this, sched, cancel);
    }

    [[nodiscard]] auto changed(::sluice::cxx::coro::CoroCqDispatcher& cq_disp,
                               ::sluice::cxx::coro::CancelToken cancel = {}) noexcept {
        return detail::WatchChangedAwaiter<T, ::sluice::cxx::coro::CoroCqDispatcher*>(
            this, &cq_disp, cancel);
    }

    [[nodiscard]] auto changed(EnvResumeTarget target,
                               ::sluice::cxx::coro::CancelToken cancel = {}) noexcept {
        return detail::WatchChangedAwaiter<T, EnvResumeTarget>(this, target, cancel);
    }

    [[nodiscard]] auto changed(::sluice::cxx::coro::CancelToken cancel = {}) noexcept {
        return detail::WatchChangedAwaiter<T, EnvResumeTarget>(this, EnvResumeTarget{}, cancel);
    }

private:
    const Watch<T>* watch_        = nullptr;
    uint64_t        seen_version_ = 0u;
};

static_assert(sizeof(WatchReceiver<int>) == 16u || sizeof(void*) != 8u,
              "WatchReceiver must be 16B on 64-bit platforms");

} // namespace coro_ext
} // namespace sluice

#endif // SLUICE_CORO_EXT_WATCH_HPP
