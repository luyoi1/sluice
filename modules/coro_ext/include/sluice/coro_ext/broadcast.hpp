#ifndef SLUICE_CORO_EXT_BROADCAST_HPP
#define SLUICE_CORO_EXT_BROADCAST_HPP

// Zero-heap 1-to-N BroadcastChannel<T, Capacity> for v1.4.0 (`V14-T4B`):
//   - Fixed inline ring buffer (`Capacity` >= 1); producer `try_send()` overwrites oldest slot
//     and never blocks on slow subscribers.
//   - Each subscriber maintains an independent monotonic `next_seq` cursor.
//   - If `next_seq < write_seq - Capacity`, subscriber receives `BroadcastStatus::lagged`
//     with exact `missed_count` and advances its cursor to `tail_seq` (verified by
//     `check_coro_broadcast.py` 1,238 states / 6/6 mutations).
//   - Intrusive waiter list with ambient cancellation & close wakeup (0 heap, `-fno-exceptions -fno-rtti`).

#include <array>
#include <atomic>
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

enum class BroadcastStatus : uint8_t {
    ok        = 0u,
    lagged    = 1u,
    closed    = 2u,
    cancelled = 3u,
    empty     = 4u,
};

template <typename T>
struct BroadcastRecvResult {
    static_assert(std::is_nothrow_copy_constructible_v<T> ||
                      std::is_nothrow_move_constructible_v<T>,
                  "BroadcastRecvResult<T> requires nothrow copy/move constructible T");

    BroadcastStatus status = BroadcastStatus::empty;
    uint64_t        missed_count = 0u;
    T               value{};

    [[nodiscard]] bool has_value() const noexcept { return status == BroadcastStatus::ok; }
    [[nodiscard]] bool is_lagged() const noexcept { return status == BroadcastStatus::lagged; }
    [[nodiscard]] bool is_closed() const noexcept { return status == BroadcastStatus::closed; }
    [[nodiscard]] bool is_cancelled() const noexcept { return status == BroadcastStatus::cancelled; }
};

template <typename T, std::size_t Capacity>
class BroadcastChannel {
    static constexpr uint8_t kWaiterIdle           = 0u;
    static constexpr uint8_t kWaiterQueued         = 1u;
    static constexpr uint8_t kWaiterClaimed        = 2u;
    static constexpr uint8_t kWaiterCancelledEarly = 3u;

    struct WaiterNode {
        WaiterNode*          prev = nullptr;
        WaiterNode*          next = nullptr;
        void*                owner = nullptr;
        void (*resume_fn)(WaiterNode*) noexcept = nullptr;
        std::atomic<uint8_t> state{kWaiterIdle};
        bool                 in_list = false;
    };

public:
    static_assert(Capacity >= 1u, "BroadcastChannel Capacity must be >= 1");
    static_assert(std::is_nothrow_copy_constructible_v<T> &&
                      std::is_nothrow_copy_assignable_v<T> &&
                      std::is_nothrow_destructible_v<T>,
                  "BroadcastChannel<T, Capacity> requires nothrow copyable and destructible T");

    static constexpr std::size_t kCapacity = Capacity;

    BroadcastChannel() noexcept = default;
    BroadcastChannel(const BroadcastChannel&) = delete;
    BroadcastChannel& operator=(const BroadcastChannel&) = delete;

    ~BroadcastChannel() noexcept {
        close();
        while (active_waiters_.load(std::memory_order_acquire) != 0u) {
            detail::cpu_relax();
        }
    }

    /// Publishes `item` to all current subscribers, overwriting the oldest slot if full.
    /// Returns false if the channel is already closed.
    bool try_send(const T& item) noexcept {
        WaiterNode* wake_head = nullptr;
        {
            detail::SpinLockGuard lk(lock_);
            if (closed_) {
                return false;
            }
            const std::size_t idx = static_cast<std::size_t>(write_seq_ % Capacity);
            ring_[idx] = item;
            ++write_seq_;
            wake_head = detach_all_waiters_locked();
        }
        dispatch_waiters(wake_head);
        return true;
    }

    /// Closes the broadcast channel and wakes all parked subscribers.
    void close() noexcept {
        WaiterNode* wake_head = nullptr;
        {
            detail::SpinLockGuard lk(lock_);
            if (closed_) {
                return;
            }
            closed_ = true;
            wake_head = detach_all_waiters_locked();
        }
        dispatch_waiters(wake_head);
    }

    [[nodiscard]] bool is_closed() const noexcept {
        detail::SpinLockGuard lk(lock_);
        return closed_;
    }

    [[nodiscard]] uint64_t write_seq() const noexcept {
        detail::SpinLockGuard lk(lock_);
        return write_seq_;
    }

    class Subscriber {
    public:
        explicit Subscriber(BroadcastChannel& ch) noexcept
            : ch_(&ch), next_seq_(ch.write_seq()) {}

        Subscriber(const Subscriber&) = delete;
        Subscriber& operator=(const Subscriber&) = delete;
        Subscriber(Subscriber&& other) noexcept
            : ch_(std::exchange(other.ch_, nullptr)), next_seq_(other.next_seq_) {}
        Subscriber& operator=(Subscriber&& other) noexcept {
            if (this != &other) {
                ch_ = std::exchange(other.ch_, nullptr);
                next_seq_ = other.next_seq_;
            }
            return *this;
        }

        [[nodiscard]] BroadcastRecvResult<T> try_recv() noexcept {
            if (ch_ == nullptr) {
                return BroadcastRecvResult<T>{BroadcastStatus::closed, 0u, T{}};
            }
            detail::SpinLockGuard lk(ch_->lock_);
            return ch_->try_recv_locked(next_seq_);
        }

        class [[nodiscard]] RecvAwaiter : public ::sluice::cxx::coro::detail::EnvAwareTag {
        public:
            RecvAwaiter(Subscriber* sub, ::sluice::cxx::coro::CancelToken cancel) noexcept
                : sub_(sub), cancel_(cancel) {}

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
                    out_.status = BroadcastStatus::cancelled;
                    return true;
                }
                if (sub_ == nullptr || sub_->ch_ == nullptr) {
                    out_.status = BroadcastStatus::closed;
                    return true;
                }
                out_ = sub_->try_recv();
                return out_.status != BroadcastStatus::empty;
            }

            [[nodiscard]] bool await_suspend(std::coroutine_handle<> caller) noexcept {
                coro_ = caller;
                waiter_.owner = this;
                waiter_.resume_fn = &on_woken;
                waiter_.state.store(kWaiterIdle, std::memory_order_relaxed);
                BroadcastChannel* const ch = sub_->ch_;
                ch_ = ch;
                ch->active_waiters_.fetch_add(1u, std::memory_order_acq_rel);
                active_counted_ = true;

                // Register cancellation strictly BEFORE queuing under lock_ so `this`
                // is never touched after another thread can observe and resume `coro_`.
                if (cancel_.valid()) {
                    if (!cancel_link_.try_register(cancel_, &on_cancel, this)) {
                        out_.status = BroadcastStatus::cancelled;
                        release_active_waiter();
                        return false;
                    }
                }

                bool suspend = false;
                {
                    detail::SpinLockGuard lk(ch->lock_);
                    uint8_t exp = kWaiterIdle;
                    if (waiter_.state.load(std::memory_order_acquire) == kWaiterCancelledEarly) {
                        out_.status = BroadcastStatus::cancelled;
                    } else {
                        out_ = ch->try_recv_locked(sub_->next_seq_);
                        if (out_.status != BroadcastStatus::empty) {
                            waiter_.state.store(kWaiterClaimed, std::memory_order_release);
                        } else if (waiter_.state.compare_exchange_strong(
                                       exp, kWaiterQueued,
                                       std::memory_order_acq_rel, std::memory_order_acquire)) {
                            ch->push_waiter_locked(&waiter_);
                            suspend = true;
                        } else {
                            out_.status = BroadcastStatus::cancelled;
                        }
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

            [[nodiscard]] BroadcastRecvResult<T> await_resume() noexcept {
                cancel_link_.unregister();
                if (out_.status == BroadcastStatus::empty && sub_ != nullptr && sub_->ch_ != nullptr) {
                    out_ = sub_->try_recv();
                    if (out_.status == BroadcastStatus::empty) {
                        out_.status = (cancel_.valid() && cancel_.is_cancelled())
                                          ? BroadcastStatus::cancelled
                                          : BroadcastStatus::closed;
                    }
                }
                release_active_waiter();
                return std::move(out_);
            }

        private:
            void release_active_waiter() noexcept {
                if (active_counted_) {
                    active_counted_ = false;
                    ch_->active_waiters_.fetch_sub(1u, std::memory_order_acq_rel);
                }
            }

            static void on_woken(WaiterNode* w) noexcept {
                auto* self = static_cast<RecvAwaiter*>(w->owner);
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

            static void on_cancel(void* raw) noexcept {
                auto* self = static_cast<RecvAwaiter*>(raw);
                BroadcastChannel* const ch = self->ch_;
                bool won_queued = false;
                {
                    detail::SpinLockGuard lk(ch->lock_);
                    uint8_t cur = self->waiter_.state.load(std::memory_order_acquire);
                    if (cur == kWaiterIdle) {
                        // Fired between try_register and lock acquisition in await_suspend:
                        // mark early cancel so await_suspend returns false without suspending.
                        (void)self->waiter_.state.compare_exchange_strong(
                            cur, kWaiterCancelledEarly,
                            std::memory_order_acq_rel, std::memory_order_acquire);
                    } else if (cur == kWaiterQueued) {
                        if (self->waiter_.state.compare_exchange_strong(
                                cur, kWaiterClaimed,
                                std::memory_order_acq_rel, std::memory_order_acquire)) {
                            ch->unlink_waiter_locked(&self->waiter_);
                            won_queued = true;
                        }
                    }
                }
                if (won_queued) {
                    self->out_.status = BroadcastStatus::cancelled;
                    on_woken(&self->waiter_);
                }
            }

            Subscriber*                             sub_ = nullptr;
            BroadcastChannel*                       ch_ = nullptr;
            bool                                    active_counted_ = false;
            ::sluice::cxx::coro::CancelToken        cancel_{};
            ::sluice::cxx::coro::CancelCallbackNode cancel_link_{};
            ::sluice::cxx::coro::EngineScheduler    sched_{};
            ::sluice::cxx::TaskNode                 resume_node_{};
            std::coroutine_handle<>                 coro_{};
            WaiterNode                              waiter_{};
            BroadcastRecvResult<T>                  out_{};
        };

        [[nodiscard]] RecvAwaiter recv(::sluice::cxx::coro::CancelToken cancel = {}) noexcept {
            return RecvAwaiter(this, cancel);
        }

        [[nodiscard]] uint64_t next_seq() const noexcept { return next_seq_; }

    private:
        BroadcastChannel* ch_ = nullptr;
        uint64_t          next_seq_ = 0u;
    };

    [[nodiscard]] Subscriber subscribe() noexcept { return Subscriber(*this); }

private:
    BroadcastRecvResult<T> try_recv_locked(uint64_t& cursor) const noexcept {
        const uint64_t tail = (write_seq_ > Capacity) ? (write_seq_ - Capacity) : 0u;
        if (cursor < tail) {
            const uint64_t missed = tail - cursor;
            cursor = tail;
            return BroadcastRecvResult<T>{BroadcastStatus::lagged, missed, T{}};
        }
        if (cursor < write_seq_) {
            const std::size_t idx = static_cast<std::size_t>(cursor % Capacity);
            ++cursor;
            return BroadcastRecvResult<T>{BroadcastStatus::ok, 0u, ring_[idx]};
        }
        if (closed_) {
            return BroadcastRecvResult<T>{BroadcastStatus::closed, 0u, T{}};
        }
        return BroadcastRecvResult<T>{BroadcastStatus::empty, 0u, T{}};
    }

    void push_waiter_locked(WaiterNode* w) noexcept {
        w->prev = wait_tail_;
        w->next = nullptr;
        if (wait_tail_ != nullptr) {
            wait_tail_->next = w;
        } else {
            wait_head_ = w;
        }
        wait_tail_ = w;
        w->in_list = true;
    }

    void unlink_waiter_locked(WaiterNode* w) noexcept {
        if (!w->in_list) {
            return;
        }
        if (w->prev != nullptr) {
            w->prev->next = w->next;
        } else {
            wait_head_ = w->next;
        }
        if (w->next != nullptr) {
            w->next->prev = w->prev;
        } else {
            wait_tail_ = w->prev;
        }
        w->prev = nullptr;
        w->next = nullptr;
        w->in_list = false;
    }

    WaiterNode* detach_all_waiters_locked() noexcept {
        WaiterNode* out = nullptr;
        WaiterNode* cur = wait_head_;
        wait_head_ = nullptr;
        wait_tail_ = nullptr;
        while (cur != nullptr) {
            WaiterNode* nxt = cur->next;
            cur->prev = nullptr;
            cur->next = nullptr;
            cur->in_list = false;
            uint8_t exp = kWaiterQueued;
            if (cur->state.compare_exchange_strong(
                    exp, kWaiterClaimed, std::memory_order_acq_rel, std::memory_order_acquire)) {
                cur->next = out;
                out = cur;
            }
            cur = nxt;
        }
        return out;
    }

    static void dispatch_waiters(WaiterNode* head) noexcept {
        while (head != nullptr) {
            WaiterNode* nxt = head->next;
            head->next = nullptr;
            head->resume_fn(head);
            head = nxt;
        }
    }

    mutable std::atomic_flag   lock_ = ATOMIC_FLAG_INIT;
    std::array<T, Capacity>    ring_{};
    uint64_t                   write_seq_ = 0u;
    bool                       closed_ = false;
    WaiterNode*                wait_head_ = nullptr;
    WaiterNode*                wait_tail_ = nullptr;
    std::atomic<uint32_t>      active_waiters_{0u};
};

} // namespace coro_ext
} // namespace sluice

#endif // SLUICE_CORO_EXT_BROADCAST_HPP
