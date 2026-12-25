#ifndef SLUICE_CORO_EXT_ONESHOT_HPP
#define SLUICE_CORO_EXT_ONESHOT_HPP

// Zero-heap single-producer / single-consumer Oneshot<T> for v1.4.0 (`V14-T4B`),
// with ambient cancellation and native `SelectBranchTraits<OneshotRecvBranch<T>>` support.

#include <atomic>
#include <coroutine>
#include <cstdint>
#include <new>
#include <type_traits>
#include <utility>

#include <sluice/coro_ext/detail.hpp>
#include <sluice/coro_ext/select.hpp>
#include <sluice/cxx/coro.hpp>
#include <sluice/cxx/expected.hpp>

namespace sluice {
namespace coro_ext {

template <typename T>
class Oneshot {
public:
    static_assert(std::is_nothrow_move_constructible_v<T> &&
                      std::is_nothrow_destructible_v<T>,
                  "Oneshot<T> requires nothrow movable and destructible T");

    Oneshot() noexcept = default;
    Oneshot(const Oneshot&) = delete;
    Oneshot& operator=(const Oneshot&) = delete;

    ~Oneshot() noexcept {
        close();
        while (active_waiters_.load(std::memory_order_acquire) != 0u) {
            detail::cpu_relax();
        }
        if (has_value_) {
            std::launder(reinterpret_cast<T*>(storage_))->~T();
            has_value_ = false;
        }
    }

    /// Sends a single value into the oneshot. Returns false if already sent or closed.
    bool try_send(T&& val) noexcept {
        void (*cb)(void*) noexcept = nullptr;
        void* ctx = nullptr;
        {
            detail::SpinLockGuard lk(lock_);
            if (sent_ || closed_) {
                return false;
            }
            ::new (static_cast<void*>(storage_)) T(std::move(val));
            has_value_ = true;
            sent_ = true;
            cb = waiter_cb_;
            ctx = waiter_ctx_;
            waiter_cb_ = nullptr;
            waiter_ctx_ = nullptr;
        }
        if (cb != nullptr) {
            cb(ctx);
        }
        return true;
    }

    /// Closes the oneshot without a value (receiver observes Error::engine_closing).
    void close() noexcept {
        void (*cb)(void*) noexcept = nullptr;
        void* ctx = nullptr;
        {
            detail::SpinLockGuard lk(lock_);
            if (closed_) {
                return;
            }
            closed_ = true;
            cb = waiter_cb_;
            ctx = waiter_ctx_;
            waiter_cb_ = nullptr;
            waiter_ctx_ = nullptr;
        }
        if (cb != nullptr) {
            cb(ctx);
        }
    }

    [[nodiscard]] bool try_take(T& out, slc_err_t& out_ec) noexcept {
        detail::SpinLockGuard lk(lock_);
        if (has_value_) {
            auto* p = std::launder(reinterpret_cast<T*>(storage_));
            out = std::move(*p);
            p->~T();
            has_value_ = false;
            out_ec = SLC_OK;
            return true;
        }
        if (closed_ || sent_) {
            out_ec = SLC_ERR_ENGINE_CLOSING;
            return true;
        }
        return false;
    }

    class [[nodiscard]] RecvAwaiter : public ::sluice::cxx::coro::detail::EnvAwareTag {
    public:
        RecvAwaiter(Oneshot* ch, ::sluice::cxx::coro::CancelToken cancel) noexcept
            : ch_(ch), cancel_(cancel) {}

        RecvAwaiter(const RecvAwaiter&) = delete;
        RecvAwaiter& operator=(const RecvAwaiter&) = delete;
        ~RecvAwaiter() noexcept {
            cancel_link_.unregister();
            release_active_waiter();
        }

        void bind_parent_env(const ::sluice::cxx::coro::CoroEnv* env) noexcept {
            if (env != nullptr) {
                if (!cancel_.valid() && env->cancel.valid()) {
                    cancel_ = env->cancel;
                }
                if (env->engine_sched != nullptr && env->engine_sched->valid()) {
                    sched_ = *env->engine_sched;
                }
            }
        }

        [[nodiscard]] bool await_ready() noexcept {
            if (cancel_.valid() && cancel_.is_cancelled()) {
                ec_ = ::sluice::cxx::to_raw(cancel_.reason());
                return true;
            }
            if (ch_ == nullptr) {
                ec_ = SLC_ERR_INVALID_ARG;
                return true;
            }
            return ch_->try_take(val_, ec_);
        }

        [[nodiscard]] bool await_suspend(std::coroutine_handle<> caller) noexcept {
            coro_ = caller;
            waiter_state_.store(kWaiterIdle, std::memory_order_relaxed);
            Oneshot* const ch = ch_;
            ch->active_waiters_.fetch_add(1u, std::memory_order_acq_rel);
            active_counted_ = true;

            // Register cancellation strictly BEFORE publishing waiter_ctx_ under lock_.
            if (cancel_.valid()) {
                if (!cancel_link_.try_register(cancel_, &on_cancel, this)) {
                    ec_ = ::sluice::cxx::to_raw(cancel_.reason());
                    release_active_waiter();
                    return false;
                }
            }

            bool suspend = false;
            {
                detail::SpinLockGuard lk(ch->lock_);
                uint8_t exp = kWaiterIdle;
                if (waiter_state_.load(std::memory_order_acquire) == kWaiterCancelledEarly) {
                    ec_ = ::sluice::cxx::to_raw(cancel_.reason());
                } else if (ch->has_value_) {
                    auto* p = std::launder(reinterpret_cast<T*>(ch->storage_));
                    val_ = std::move(*p);
                    p->~T();
                    ch->has_value_ = false;
                    ec_ = SLC_OK;
                    waiter_state_.store(kWaiterClaimed, std::memory_order_release);
                } else if (ch->closed_ || ch->sent_) {
                    ec_ = SLC_ERR_ENGINE_CLOSING;
                    waiter_state_.store(kWaiterClaimed, std::memory_order_release);
                } else if (waiter_state_.compare_exchange_strong(
                               exp, kWaiterQueued,
                               std::memory_order_acq_rel, std::memory_order_acquire)) {
                    ch->waiter_cb_ = &on_ready;
                    ch->waiter_ctx_ = this;
                    suspend = true;
                } else {
                    ec_ = ::sluice::cxx::to_raw(cancel_.reason());
                }
            }

            if (!suspend) {
                cancel_link_.unregister();
                release_active_waiter();
                return false;
            }
            // Suspended: NEVER touch `this` after releasing `ch->lock_`.
            return true;
        }

        [[nodiscard]] ::sluice::cxx::Expected<T, ::sluice::cxx::Error> await_resume() noexcept {
            cancel_link_.unregister();
            release_active_waiter();
            if (ec_ == SLC_OK) {
                return std::move(val_);
            }
            return ::sluice::cxx::from_raw_error(ec_);
        }

    private:
        static constexpr uint8_t kWaiterIdle           = 0u;
        static constexpr uint8_t kWaiterQueued         = 1u;
        static constexpr uint8_t kWaiterClaimed        = 2u;
        static constexpr uint8_t kWaiterCancelledEarly = 3u;

        void release_active_waiter() noexcept {
            if (active_counted_) {
                active_counted_ = false;
                ch_->active_waiters_.fetch_sub(1u, std::memory_order_acq_rel);
            }
        }

        static void dispatch_resume(RecvAwaiter* self) noexcept {
            auto h = self->coro_;
            auto sched = self->sched_;
            if (sched.valid()) {
                const slc_priority_t raw_prio = ::sluice::cxx::to_raw_priority(
                    sched.priority, sched.flags | ::sluice::cxx::PriorityFlags::scoped_slot);
                if (slc_engine_post_node(
                        sched.engine,
                        self->resume_node_.raw(),
                        raw_prio,
                        static_cast<slc_lane_class_t>(sched.lane_class),
                        &detail::resume_coro_trampoline,
                        h.address(),
                        nullptr) >= 0) {
                    return;
                }
            }
            h.resume();
        }

        static void on_ready(void* raw) noexcept {
            auto* self = static_cast<RecvAwaiter*>(raw);
            uint8_t exp = kWaiterQueued;
            if (!self->waiter_state_.compare_exchange_strong(
                    exp, kWaiterClaimed, std::memory_order_acq_rel, std::memory_order_acquire)) {
                return;
            }
            (void)self->ch_->try_take(self->val_, self->ec_);
            dispatch_resume(self);
        }

        static void on_cancel(void* raw) noexcept {
            auto* self = static_cast<RecvAwaiter*>(raw);
            Oneshot* const ch = self->ch_;
            bool won_queued = false;
            {
                detail::SpinLockGuard lk(ch->lock_);
                uint8_t cur = self->waiter_state_.load(std::memory_order_acquire);
                if (cur == kWaiterIdle) {
                    (void)self->waiter_state_.compare_exchange_strong(
                        cur, kWaiterCancelledEarly,
                        std::memory_order_acq_rel, std::memory_order_acquire);
                } else if (cur == kWaiterQueued && ch->waiter_ctx_ == self) {
                    if (self->waiter_state_.compare_exchange_strong(
                            cur, kWaiterClaimed,
                            std::memory_order_acq_rel, std::memory_order_acquire)) {
                        ch->waiter_cb_ = nullptr;
                        ch->waiter_ctx_ = nullptr;
                        won_queued = true;
                    }
                }
            }
            if (won_queued) {
                self->ec_ = ::sluice::cxx::to_raw(self->cancel_.reason());
                dispatch_resume(self);
            }
        }

        Oneshot*                                ch_ = nullptr;
        bool                                    active_counted_ = false;
        ::sluice::cxx::coro::CancelToken        cancel_{};
        ::sluice::cxx::coro::CancelCallbackNode cancel_link_{};
        ::sluice::cxx::coro::EngineScheduler    sched_{};
        ::sluice::cxx::TaskNode                 resume_node_{};
        std::coroutine_handle<>                 coro_{};
        std::atomic<uint8_t>                    waiter_state_{kWaiterIdle};
        T                                       val_{};
        slc_err_t                               ec_ = SLC_OK;
    };

    [[nodiscard]] RecvAwaiter recv(::sluice::cxx::coro::CancelToken cancel = {}) noexcept {
        return RecvAwaiter(this, cancel);
    }

private:
    template <typename U>
    friend struct OneshotSelectAccess;

    mutable std::atomic_flag lock_ = ATOMIC_FLAG_INIT;
    alignas(T) unsigned char storage_[sizeof(T)]{};
    bool has_value_ = false;
    bool sent_ = false;
    bool closed_ = false;
    void (*waiter_cb_)(void*) noexcept = nullptr;
    void* waiter_ctx_ = nullptr;
    std::atomic<uint32_t> active_waiters_{0u};
};

template <typename T>
struct OneshotRecvBranch {
    Oneshot<T>* ch = nullptr;
};

template <typename T>
[[nodiscard]] inline OneshotRecvBranch<T> oneshot_recv(Oneshot<T>& ch) noexcept {
    return OneshotRecvBranch<T>{&ch};
}

template <typename T>
struct OneshotSelectAccess {
    static std::atomic_flag& lock_of(Oneshot<T>& ch) noexcept { return ch.lock_; }
    static std::atomic<uint32_t>& active_waiters_of(Oneshot<T>& ch) noexcept {
        return ch.active_waiters_;
    }
    static bool arm_locked(Oneshot<T>& ch, void (*cb)(void*) noexcept, void* ctx) noexcept {
        if (ch.has_value_ || ch.closed_ || ch.sent_) {
            return false;
        }
        ch.waiter_cb_ = cb;
        ch.waiter_ctx_ = ctx;
        return true;
    }
    static bool cancel_locked(Oneshot<T>& ch, void* ctx) noexcept {
        if (ch.waiter_ctx_ == ctx) {
            ch.waiter_cb_ = nullptr;
            ch.waiter_ctx_ = nullptr;
            return true;
        }
        return false;
    }
};

template <typename T>
struct SelectBranchTraits<OneshotRecvBranch<T>> {
    using Branch = OneshotRecvBranch<T>;
    using result_type = ::sluice::cxx::Expected<T, ::sluice::cxx::Error>;
    static constexpr bool kIsDefaultBranch = false;

    struct state_type {
        Oneshot<T>*          ch = nullptr;
        SelectContext        ctx{};
        T                    val{};
        slc_err_t            ec = SLC_OK;
        std::atomic<uint8_t> claimed{0u};
        bool                 active_counted = false;
    };

    static void on_ready(void* raw) noexcept {
        auto* st = static_cast<state_type*>(raw);
        uint8_t exp = 0u;
        if (!st->claimed.compare_exchange_strong(
                exp, 1u, std::memory_order_acq_rel, std::memory_order_acquire)) {
            return;
        }
        if (st->ctx.try_claim_win()) {
            (void)st->ch->try_take(st->val, st->ec);
            st->ctx.notify_won();
        } else {
            st->ctx.notify_lost();
        }
    }

    static bool validate(const Branch& b, slc_err_t& out_ec) noexcept {
        if (b.ch == nullptr) {
            out_ec = SLC_ERR_INVALID_ARG;
            return false;
        }
        return true;
    }

    static bool try_poll_ready(Branch& b, state_type& st) noexcept {
        st.ch = b.ch;
        return b.ch->try_take(st.val, st.ec);
    }

    static SelectArmStatus arm(Branch& b, state_type& st, SelectContext ctx) noexcept {
        st.ch = b.ch;
        st.ctx = ctx;
        st.claimed.store(0u, std::memory_order_relaxed);
        st.active_counted = false;
        if (ctx.is_already_claimed()) {
            return SelectArmStatus::aborted_lost;
        }
        OneshotSelectAccess<T>::active_waiters_of(*b.ch).fetch_add(1u, std::memory_order_acq_rel);
        st.active_counted = true;
        {
            detail::SpinLockGuard lk(OneshotSelectAccess<T>::lock_of(*b.ch));
            if (OneshotSelectAccess<T>::arm_locked(*b.ch, &on_ready, &st)) {
                return SelectArmStatus::armed;
            }
        }
        if (ctx.try_claim_win()) {
            (void)b.ch->try_take(st.val, st.ec);
            st.active_counted = false;
            OneshotSelectAccess<T>::active_waiters_of(*b.ch).fetch_sub(
                1u, std::memory_order_acq_rel);
            return SelectArmStatus::completed_won;
        }
        st.active_counted = false;
        OneshotSelectAccess<T>::active_waiters_of(*b.ch).fetch_sub(1u, std::memory_order_acq_rel);
        return SelectArmStatus::aborted_lost;
    }

    static bool try_cancel(Branch& b, state_type& st) noexcept {
        detail::SpinLockGuard lk(OneshotSelectAccess<T>::lock_of(*b.ch));
        if (OneshotSelectAccess<T>::cancel_locked(*b.ch, &st)) {
            uint8_t exp = 0u;
            return st.claimed.compare_exchange_strong(
                exp, 2u, std::memory_order_acq_rel, std::memory_order_acquire);
        }
        return false;
    }

    static void retire(Branch& b, state_type& st) noexcept {
        if (st.active_counted) {
            st.active_counted = false;
            OneshotSelectAccess<T>::active_waiters_of(*b.ch).fetch_sub(
                1u, std::memory_order_acq_rel);
        }
    }

    static result_type take_result(state_type& st) noexcept {
        if (st.ec == SLC_OK) {
            return std::move(st.val);
        }
        return ::sluice::cxx::from_raw_error(st.ec);
    }
};

} // namespace coro_ext
} // namespace sluice

#endif // SLUICE_CORO_EXT_ONESHOT_HPP
