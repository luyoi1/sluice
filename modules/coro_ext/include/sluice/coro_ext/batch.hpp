#ifndef SLUICE_CORO_EXT_BATCH_HPP
#define SLUICE_CORO_EXT_BATCH_HPP

#include <atomic>
#include <cassert>
#include <coroutine>
#include <cstddef>
#include <cstdint>
#include <new>
#include <type_traits>
#include <utility>

#include <sluice/coro_ext/channel.hpp>
#include <sluice/coro_ext/detail.hpp>
#include <sluice/cxx/coro.hpp>

namespace sluice {
namespace coro_ext {

enum class BatchStopReason : uint8_t {
    full      = 0u, // Collected requested capacity K (or K == 0)
    timeout   = 1u, // Window deadline expired with [0 .. K-1] items
    closed    = 2u, // Channel closed with [0 .. K-1] items drained
    cancelled = 3u, // CancelToken fired with [0 .. K-1] items drained
    error     = 4u, // Target/backend/arg error
};

struct BatchResult {
    std::size_t          count  = 0u;
    BatchStopReason      reason = BatchStopReason::full;
    ::sluice::cxx::Error err    = ::sluice::cxx::Error::internal;

    [[nodiscard]] constexpr bool empty() const noexcept        { return count == 0u; }
    [[nodiscard]] constexpr bool is_full() const noexcept      { return reason == BatchStopReason::full; }
    [[nodiscard]] constexpr bool timed_out() const noexcept    { return reason == BatchStopReason::timeout; }
    [[nodiscard]] constexpr bool is_closed() const noexcept    { return reason == BatchStopReason::closed; }
    [[nodiscard]] constexpr bool is_cancelled() const noexcept { return reason == BatchStopReason::cancelled; }
    [[nodiscard]] constexpr bool has_error() const noexcept {
        return reason == BatchStopReason::closed ||
               reason == BatchStopReason::cancelled ||
               reason == BatchStopReason::error ||
               (reason == BatchStopReason::timeout && count == 0u);
    }
    [[nodiscard]] constexpr ::sluice::cxx::Status status() const noexcept {
        return has_error() ? ::sluice::cxx::Status(err) : ::sluice::cxx::Status::ok();
    }
};

// Zero-alloc inline batch container supporting non-default-constructible & move-only T
// (e.g., LeasedItem<Payload> from GateAsyncChannel).
template <typename T, std::size_t MaxK>
class InlineBatch {
    static_assert(MaxK >= 1u, "InlineBatch MaxK must be >= 1");
    static_assert(!std::is_void_v<T> && !std::is_reference_v<T> &&
                      !std::is_const_v<T> && !std::is_volatile_v<T>,
                  "InlineBatch requires an unqualified object type T");
    static_assert(std::is_nothrow_move_constructible_v<T> && std::is_nothrow_destructible_v<T>,
                  "InlineBatch requires nothrow move-constructible and destructible T");
    static_assert(alignof(T) <= ::sluice::cxx::coro::kMaxFrameAlignment,
                  "InlineBatch T alignment exceeds kMaxFrameAlignment (64B)");

public:
    using value_type = T;
    static constexpr std::size_t kMaxCapacity = MaxK;

    InlineBatch() noexcept = default;
    InlineBatch(const InlineBatch&) = delete;
    InlineBatch& operator=(const InlineBatch&) = delete;
    InlineBatch(InlineBatch&&) = delete;
    InlineBatch& operator=(InlineBatch&&) = delete;

    ~InlineBatch() noexcept { clear(); }

    template <typename... Args,
              std::enable_if_t<std::is_nothrow_constructible_v<T, Args&&...>, int> = 0>
    void emplace_back(Args&&... args) noexcept {
        assert(count_ < MaxK && "InlineBatch::emplace_back on full batch");
        slots_[count_].emplace(std::forward<Args>(args)...);
        ++count_;
    }

    void clear() noexcept {
        while (count_ > 0u) {
            --count_;
            slots_[count_].reset();
        }
    }

    [[nodiscard]] std::size_t size() const noexcept { return count_; }
    [[nodiscard]] static constexpr std::size_t capacity() noexcept { return MaxK; }
    [[nodiscard]] bool empty() const noexcept { return count_ == 0u; }
    [[nodiscard]] bool full() const noexcept { return count_ == MaxK; }

    [[nodiscard]] T& operator[](std::size_t i) & noexcept {
        assert(i < count_ && "InlineBatch index out of range");
        return slots_[i].get();
    }
    [[nodiscard]] const T& operator[](std::size_t i) const& noexcept {
        assert(i < count_ && "InlineBatch index out of range");
        return slots_[i].get();
    }

    [[nodiscard]] T take_at(std::size_t i) noexcept {
        assert(i < count_ && "InlineBatch::take_at index out of range");
        T val(slots_[i].take());
        for (std::size_t j = i; j + 1u < count_; ++j) {
            slots_[j].emplace(slots_[j + 1u].take());
        }
        --count_;
        return val;
    }

private:
    detail::SlotStorage<T> slots_[MaxK]{};
    std::size_t            count_ = 0u;
};

namespace detail {

[[nodiscard]] inline BatchResult make_batch_result(slc_err_t ec, std::size_t count) noexcept {
    if (ec == SLC_OK) {
        return BatchResult{count, BatchStopReason::full, ::sluice::cxx::Error::internal};
    }
    if (ec == SLC_ERR_TIMEOUT) {
        return BatchResult{count, BatchStopReason::timeout, ::sluice::cxx::Error::timeout};
    }
    if (ec == SLC_ERR_ENGINE_CLOSING) {
        return BatchResult{count, BatchStopReason::closed, ::sluice::cxx::Error::engine_closing};
    }
    if (ec == SLC_ERR_CANCELLED) {
        return BatchResult{count, BatchStopReason::cancelled, ::sluice::cxx::Error::cancelled};
    }
    return BatchResult{count, BatchStopReason::error, ::sluice::cxx::from_raw_error(ec)};
}

template <typename T>
struct SpanBatchSink {
    static_assert(std::is_nothrow_move_assignable_v<T>,
                  "batch_channel_recv(Span<T>) requires nothrow move-assignable T; "
                  "use InlineBatch<T, MaxK> for move-only/non-assignable T");

    T*          data     = nullptr;
    std::size_t capacity = 0u;
    std::size_t count    = 0u;

    SpanBatchSink(T* p, std::size_t cap) noexcept : data(p), capacity(cap) {}

    [[nodiscard]] std::size_t size() const noexcept { return count; }
    [[nodiscard]] bool full() const noexcept { return count >= capacity; }

    void push_move(T&& v) noexcept {
        assert(count < capacity);
        data[count++] = std::move(v);
    }

    bool accept_raw(void* item_ptr, bool is_copy) noexcept {
        if (is_copy) {
            if constexpr (std::is_nothrow_copy_assignable_v<T>) {
                assert(count < capacity);
                data[count++] = *static_cast<const T*>(item_ptr);
            } else if constexpr (std::is_nothrow_copy_constructible_v<T>) {
                T tmp(*static_cast<const T*>(item_ptr));
                push_move(std::move(tmp));
            } else {
                assert(false && "copy path reached for non-copyable T");
            }
        } else {
            push_move(std::move(*static_cast<T*>(item_ptr)));
        }
        return full();
    }
};

template <typename T, std::size_t MaxK>
struct InlineBatchSink {
    InlineBatch<T, MaxK>* batch = nullptr;

    explicit InlineBatchSink(InlineBatch<T, MaxK>* b) noexcept : batch(b) {}

    [[nodiscard]] std::size_t size() const noexcept { return batch != nullptr ? batch->size() : 0u; }
    [[nodiscard]] bool full() const noexcept { return batch == nullptr || batch->full(); }

    void push_move(T&& v) noexcept {
        batch->emplace_back(std::move(v));
    }

    bool accept_raw(void* item_ptr, bool is_copy) noexcept {
        if (is_copy) {
            if constexpr (std::is_nothrow_copy_constructible_v<T>) {
                batch->emplace_back(*static_cast<const T*>(item_ptr));
            } else {
                assert(false && "copy path reached for non-copyable T");
            }
        } else {
            push_move(std::move(*static_cast<T*>(item_ptr)));
        }
        return full();
    }
};

template <typename T,
          std::size_t Capacity,
          typename Sink,
          typename Backend,
          typename ResumeTarget>
class [[nodiscard]] BatchRecvAwaiter : public ::sluice::cxx::coro::detail::EnvAwareTag {
    using Self = BatchRecvAwaiter<T, Capacity, Sink, Backend, ResumeTarget>;
    using Access = ChannelAccess<T>;
    using TargetState = ChannelTargetState<Self, ResumeTarget>;
    using StorageT = typename ::sluice::cxx::coro::TimerBackendTraits<Backend>::storage_type;
    using HandleT  = typename ::sluice::cxx::coro::TimerBackendTraits<Backend>::handle_type;

    static_assert(alignof(StorageT) <= ::sluice::cxx::coro::kMaxFrameAlignment,
                  "TimerBackendTraits::storage_type alignment exceeds kMaxFrameAlignment (64B)");
    static_assert(std::is_same_v<ResumeTarget, ::sluice::cxx::coro::EngineScheduler> ||
                      std::is_same_v<ResumeTarget, ::sluice::cxx::coro::CoroCqDispatcher*> ||
                      std::is_same_v<ResumeTarget, EnvResumeTarget>,
                  "BatchRecvAwaiter requires EngineScheduler, CoroCqDispatcher*, or EnvResumeTarget");

    friend struct ChannelTargetState<Self, ResumeTarget>;

public:
    using BackendParamT = std::conditional_t<
        std::is_same_v<Backend, ::sluice::cxx::EngineRef>,
        ::sluice::cxx::EngineRef,
        Backend&>;

    BatchRecvAwaiter(AsyncChannel<T, Capacity>* ch,
                     Sink sink,
                     BackendParamT backend,
                     uint64_t delay_ms,
                     ResumeTarget target,
                     ::sluice::cxx::coro::CancelToken cancel) noexcept
        : channel_(ch),
          sink_(sink),
          initial_count_(sink.size()),
          backend_(backend),
          delay_ms_(delay_ms),
          target_(target),
          parent_cancel_(cancel) {}

    BatchRecvAwaiter(const BatchRecvAwaiter&) = delete;
    BatchRecvAwaiter& operator=(const BatchRecvAwaiter&) = delete;
    BatchRecvAwaiter(BatchRecvAwaiter&&) = delete;
    BatchRecvAwaiter& operator=(BatchRecvAwaiter&&) = delete;

    ~BatchRecvAwaiter() noexcept {
        if (suspend_entered_ && remaining_.load(std::memory_order_acquire) != 0u) {
            ::sluice::cxx::detail::fatal_dtor_error(
                "BatchRecvAwaiter", ::sluice::cxx::Error::busy);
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
        if (sink_.full()) {
            result_ec_ = SLC_OK;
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

        // Single-lock bulk drain fast path BEFORE checking delay_ms_ == 0u.
        IntrusiveWaiterBase* wake_head = nullptr;
        IntrusiveWaiterBase* wake_tail = nullptr;
        slc_err_t op_ec = SLC_OK;
        {
            SpinLockGuard lk(Access::lock_of(*channel_));
            (void)Access::try_recv_batch_locked(*channel_, sink_, wake_head, wake_tail, op_ec);
        }
        dispatch_detached_list(wake_head);

        if (sink_.full()) {
            target_.release_guard();
            result_ec_ = SLC_OK;
            return true;
        }
        if (op_ec == SLC_ERR_ENGINE_CLOSING) {
            target_.release_guard();
            result_ec_ = SLC_ERR_ENGINE_CLOSING;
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
        const slc_err_t g_ec = target_.begin_suspend_guard();
        if (g_ec != SLC_OK) {
            target_.release_guard();
            result_ec_ = g_ec;
            return false;
        }

        coro_ = caller;
        waiter_.prev = nullptr;
        waiter_.next = nullptr;
        waiter_.dispatch_fn = &Self::waiter_dispatch_trampoline;
        waiter_.batch_accept_fn = &Self::batch_accept_trampoline;
        waiter_.item_slot = nullptr;
        waiter_.owner = this;
        waiter_.select_winner = nullptr;
        waiter_.select_branch = 0u;
        waiter_.state.store(static_cast<uint8_t>(WaiterState::idle), std::memory_order_relaxed);
        waiter_.in_queue = false;
        waiter_.item_is_raw = false;
        waiter_.result_ec = SLC_OK;

        remaining_.store(3u, std::memory_order_relaxed);
        timer_armed_.store(0u, std::memory_order_relaxed);
        waiter_done_.store(0u, std::memory_order_relaxed);
        timer_cancel_claimed_.store(0u, std::memory_order_relaxed);
        Access::active_waiters_of(*channel_).fetch_add(1u, std::memory_order_acq_rel);
        active_counted_ = true;
        suspend_entered_ = true;

        // Register external cancels strictly outside channel_->lock_.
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
        if (!local_waiter_reg_.try_register(
                local_cancel_.token(), &Self::on_local_cancel_trampoline, this)) {
            result_ec_ = ::sluice::cxx::to_raw(local_cancel_.reason());
            cleanup_early_exit();
            return false;
        }

        // Re-drain under channel_->lock_ and transition idle -> queued as persistent batch waiter.
        IntrusiveWaiterBase* wake_head = nullptr;
        IntrusiveWaiterBase* wake_tail = nullptr;
        slc_err_t op_ec = SLC_OK;
        bool done = false;
        bool cancel_won_early = false;
        {
            SpinLockGuard lk(Access::lock_of(*channel_));
            uint8_t expected = static_cast<uint8_t>(WaiterState::idle);
            if (!waiter_.state.compare_exchange_strong(
                    expected,
                    static_cast<uint8_t>(WaiterState::queued),
                    std::memory_order_acq_rel,
                    std::memory_order_acquire)) {
                // Cancel callback already transitioned idle -> claimed_cancel;
                // never drain channel data or overwrite terminal state.
                cancel_won_early = true;
            } else {
                (void)Access::try_recv_batch_locked(*channel_, sink_, wake_head, wake_tail, op_ec);
                if (sink_.full() || op_ec == SLC_ERR_ENGINE_CLOSING) {
                    done = true;
                    op_ec = sink_.full() ? SLC_OK : SLC_ERR_ENGINE_CLOSING;
                    waiter_.state.store(static_cast<uint8_t>(WaiterState::claimed_peer),
                                        std::memory_order_release);
                } else {
                    Access::enqueue_recv_locked(*channel_, &waiter_);
                }
            }
        }
        dispatch_detached_list(wake_head);

        if (done) {
            result_ec_ = op_ec;
            cleanup_early_exit();
            return false;
        }
        if (cancel_won_early) {
            result_ec_ = ::sluice::cxx::to_raw(local_cancel_.reason());
            cleanup_early_exit();
            return false;
        }

        // Arm at most one timer outside channel_->lock_.
        const slc_err_t arm_rc = ::sluice::cxx::coro::TimerBackendTraits<Backend>::arm(
            *backend_.get(),
            delay_ms_,
            timer_storage_,
            &Self::on_timer_cb,
            this,
            timer_handle_);
        if (arm_rc != SLC_OK) {
            (void)timer_cancel_claimed_.exchange(1u, std::memory_order_acq_rel);
            (void)local_cancel_.request_cancel(::sluice::cxx::from_raw_error(arm_rc));
            (void)remaining_.fetch_sub(1u, std::memory_order_acq_rel);
        } else {
            timer_armed_.store(1u, std::memory_order_seq_cst);
            if (waiter_done_.load(std::memory_order_seq_cst) != 0u) {
                cancel_timer_once();
            }
        }

        const uint32_t prev = remaining_.fetch_sub(1u, std::memory_order_acq_rel);
        if (prev == 1u) {
            target_.release_guard();
            return false;
        }
        return true;
    }

    [[nodiscard]] BatchResult await_resume() noexcept {
        // C-2 FIX: Reverse unregister order.
        parent_link_.unregister();
        env_link_.unregister();
        local_waiter_reg_.unregister();
        if (active_counted_) {
            active_counted_ = false;
            Access::active_waiters_of(*channel_).fetch_sub(1u, std::memory_order_acq_rel);
        }
        suspend_entered_ = false;
        const std::size_t added = sink_.size() - initial_count_;
        return make_batch_result(result_ec_, added);
    }

private:
    void cleanup_early_exit() noexcept {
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

    static bool batch_accept_trampoline(IntrusiveWaiterBase* base,
                                        void* item_ptr,
                                        bool is_copy) noexcept {
        auto* self = static_cast<Self*>(base->owner);
        return self->sink_.accept_raw(item_ptr, is_copy);
    }

    static void on_timer_cb(void* ctx, slc_err_t ec) noexcept {
        auto* self = static_cast<Self*>(ctx);
        // C-1 FIX: Claim timer_cancel_claimed_ BEFORE request_cancel.
        (void)self->timer_cancel_claimed_.exchange(1u, std::memory_order_acq_rel);
        const ::sluice::cxx::Error reason =
            (ec == SLC_OK) ? ::sluice::cxx::Error::timeout
                           : ::sluice::cxx::from_raw_error(ec);
        (void)self->local_cancel_.request_cancel(reason);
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

    static void waiter_dispatch_trampoline(IntrusiveWaiterBase* base) noexcept {
        auto* self = static_cast<Self*>(base->owner);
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
    Sink                                    sink_;
    std::size_t                             initial_count_ = 0u;
    ExtTimerBackendHolder<Backend>          backend_;
    uint64_t                                delay_ms_ = 0u;
    TargetState                             target_;
    ::sluice::cxx::coro::CancelToken        parent_cancel_{};
    ::sluice::cxx::coro::CancelToken        env_cancel_{};
    ::sluice::cxx::coro::CancelSource       local_cancel_{};
    ::sluice::cxx::coro::CancelCallbackNode parent_link_{};
    ::sluice::cxx::coro::CancelCallbackNode env_link_{};
    ::sluice::cxx::coro::CancelCallbackNode local_waiter_reg_{};
    IntrusiveWaiterBase                     waiter_{};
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

[[nodiscard]] inline BatchResult first_item_error_to_batch_result(::sluice::cxx::Error err) noexcept {
    if (err == ::sluice::cxx::Error::engine_closing) {
        return BatchResult{0u, BatchStopReason::closed, err};
    }
    if (err == ::sluice::cxx::Error::cancelled) {
        return BatchResult{0u, BatchStopReason::cancelled, err};
    }
    if (err == ::sluice::cxx::Error::timeout) {
        return BatchResult{0u, BatchStopReason::timeout, err};
    }
    return BatchResult{0u, BatchStopReason::error, err};
}

} // namespace detail

// ============================================================================
// Zero-extra-frame batch_channel_recv Overloads
// ============================================================================

#if SLUICE_CXX_HAS_V17_TIMER
template <typename T, std::size_t Capacity, std::size_t Extent = ::sluice::cxx::dynamic_extent>
[[nodiscard]] auto batch_channel_recv(
    AsyncChannel<T, Capacity>& ch,
    ::sluice::cxx::Span<T, Extent> out,
    ::sluice::cxx::coro::EngineScheduler sched,
    uint64_t max_wait_ms,
    ::sluice::cxx::coro::CancelToken cancel = {}) noexcept {
    return detail::BatchRecvAwaiter<
        T, Capacity, detail::SpanBatchSink<T>,
        ::sluice::cxx::EngineRef, ::sluice::cxx::coro::EngineScheduler>(
        &ch, detail::SpanBatchSink<T>(out.data(), out.size()),
        ::sluice::cxx::EngineRef::from_native(sched.engine), max_wait_ms, sched, cancel);
}

template <typename T, std::size_t Capacity, std::size_t Extent = ::sluice::cxx::dynamic_extent>
[[nodiscard]] auto batch_channel_recv(
    AsyncChannel<T, Capacity>& ch,
    ::sluice::cxx::Span<T, Extent> out,
    ::sluice::cxx::coro::EngineScheduler sched,
    ::sluice::cxx::coro::DurationMs max_wait,
    ::sluice::cxx::coro::CancelToken cancel = {}) noexcept {
    return batch_channel_recv(ch, out, sched, max_wait.ms, cancel);
}

template <typename T, std::size_t Capacity, std::size_t MaxK>
[[nodiscard]] auto batch_channel_recv(
    AsyncChannel<T, Capacity>& ch,
    InlineBatch<T, MaxK>& out,
    ::sluice::cxx::coro::EngineScheduler sched,
    uint64_t max_wait_ms,
    ::sluice::cxx::coro::CancelToken cancel = {}) noexcept {
    return detail::BatchRecvAwaiter<
        T, Capacity, detail::InlineBatchSink<T, MaxK>,
        ::sluice::cxx::EngineRef, ::sluice::cxx::coro::EngineScheduler>(
        &ch, detail::InlineBatchSink<T, MaxK>(&out),
        ::sluice::cxx::EngineRef::from_native(sched.engine), max_wait_ms, sched, cancel);
}

template <typename T, std::size_t Capacity, std::size_t MaxK>
[[nodiscard]] auto batch_channel_recv(
    AsyncChannel<T, Capacity>& ch,
    InlineBatch<T, MaxK>& out,
    ::sluice::cxx::coro::EngineScheduler sched,
    ::sluice::cxx::coro::DurationMs max_wait,
    ::sluice::cxx::coro::CancelToken cancel = {}) noexcept {
    return batch_channel_recv(ch, out, sched, max_wait.ms, cancel);
}
#endif // SLUICE_CXX_HAS_V17_TIMER

// Generic TimerBackend + EngineScheduler
template <typename T, std::size_t Capacity, typename Backend,
          std::size_t Extent = ::sluice::cxx::dynamic_extent>
[[nodiscard]] auto batch_channel_recv(
    AsyncChannel<T, Capacity>& ch,
    ::sluice::cxx::Span<T, Extent> out,
    Backend& backend,
    uint64_t max_wait_ms,
    ::sluice::cxx::coro::EngineScheduler sched,
    ::sluice::cxx::coro::CancelToken cancel = {}) noexcept {
    return detail::BatchRecvAwaiter<
        T, Capacity, detail::SpanBatchSink<T>,
        Backend, ::sluice::cxx::coro::EngineScheduler>(
        &ch, detail::SpanBatchSink<T>(out.data(), out.size()),
        backend, max_wait_ms, sched, cancel);
}

template <typename T, std::size_t Capacity, typename Backend,
          std::size_t Extent = ::sluice::cxx::dynamic_extent>
[[nodiscard]] auto batch_channel_recv(
    AsyncChannel<T, Capacity>& ch,
    ::sluice::cxx::Span<T, Extent> out,
    Backend& backend,
    ::sluice::cxx::coro::DurationMs max_wait,
    ::sluice::cxx::coro::EngineScheduler sched,
    ::sluice::cxx::coro::CancelToken cancel = {}) noexcept {
    return batch_channel_recv(ch, out, backend, max_wait.ms, sched, cancel);
}

template <typename T, std::size_t Capacity, typename Backend, std::size_t MaxK>
[[nodiscard]] auto batch_channel_recv(
    AsyncChannel<T, Capacity>& ch,
    InlineBatch<T, MaxK>& out,
    Backend& backend,
    uint64_t max_wait_ms,
    ::sluice::cxx::coro::EngineScheduler sched,
    ::sluice::cxx::coro::CancelToken cancel = {}) noexcept {
    return detail::BatchRecvAwaiter<
        T, Capacity, detail::InlineBatchSink<T, MaxK>,
        Backend, ::sluice::cxx::coro::EngineScheduler>(
        &ch, detail::InlineBatchSink<T, MaxK>(&out),
        backend, max_wait_ms, sched, cancel);
}

template <typename T, std::size_t Capacity, typename Backend, std::size_t MaxK>
[[nodiscard]] auto batch_channel_recv(
    AsyncChannel<T, Capacity>& ch,
    InlineBatch<T, MaxK>& out,
    Backend& backend,
    ::sluice::cxx::coro::DurationMs max_wait,
    ::sluice::cxx::coro::EngineScheduler sched,
    ::sluice::cxx::coro::CancelToken cancel = {}) noexcept {
    return batch_channel_recv(ch, out, backend, max_wait.ms, sched, cancel);
}

// Generic TimerBackend + CoroCqDispatcher&
template <typename T, std::size_t Capacity, typename Backend,
          std::size_t Extent = ::sluice::cxx::dynamic_extent>
[[nodiscard]] auto batch_channel_recv(
    AsyncChannel<T, Capacity>& ch,
    ::sluice::cxx::Span<T, Extent> out,
    Backend& backend,
    uint64_t max_wait_ms,
    ::sluice::cxx::coro::CoroCqDispatcher& cq_disp,
    ::sluice::cxx::coro::CancelToken cancel = {}) noexcept {
    return detail::BatchRecvAwaiter<
        T, Capacity, detail::SpanBatchSink<T>,
        Backend, ::sluice::cxx::coro::CoroCqDispatcher*>(
        &ch, detail::SpanBatchSink<T>(out.data(), out.size()),
        backend, max_wait_ms, &cq_disp, cancel);
}

template <typename T, std::size_t Capacity, typename Backend,
          std::size_t Extent = ::sluice::cxx::dynamic_extent>
[[nodiscard]] auto batch_channel_recv(
    AsyncChannel<T, Capacity>& ch,
    ::sluice::cxx::Span<T, Extent> out,
    Backend& backend,
    ::sluice::cxx::coro::DurationMs max_wait,
    ::sluice::cxx::coro::CoroCqDispatcher& cq_disp,
    ::sluice::cxx::coro::CancelToken cancel = {}) noexcept {
    return batch_channel_recv(ch, out, backend, max_wait.ms, cq_disp, cancel);
}

template <typename T, std::size_t Capacity, typename Backend, std::size_t MaxK>
[[nodiscard]] auto batch_channel_recv(
    AsyncChannel<T, Capacity>& ch,
    InlineBatch<T, MaxK>& out,
    Backend& backend,
    uint64_t max_wait_ms,
    ::sluice::cxx::coro::CoroCqDispatcher& cq_disp,
    ::sluice::cxx::coro::CancelToken cancel = {}) noexcept {
    return detail::BatchRecvAwaiter<
        T, Capacity, detail::InlineBatchSink<T, MaxK>,
        Backend, ::sluice::cxx::coro::CoroCqDispatcher*>(
        &ch, detail::InlineBatchSink<T, MaxK>(&out),
        backend, max_wait_ms, &cq_disp, cancel);
}

template <typename T, std::size_t Capacity, typename Backend, std::size_t MaxK>
[[nodiscard]] auto batch_channel_recv(
    AsyncChannel<T, Capacity>& ch,
    InlineBatch<T, MaxK>& out,
    Backend& backend,
    ::sluice::cxx::coro::DurationMs max_wait,
    ::sluice::cxx::coro::CoroCqDispatcher& cq_disp,
    ::sluice::cxx::coro::CancelToken cancel = {}) noexcept {
    return batch_channel_recv(ch, out, backend, max_wait.ms, cq_disp, cancel);
}

// Generic TimerBackend + EnvResumeTarget
template <typename T, std::size_t Capacity, typename Backend,
          std::size_t Extent = ::sluice::cxx::dynamic_extent>
[[nodiscard]] auto batch_channel_recv(
    AsyncChannel<T, Capacity>& ch,
    ::sluice::cxx::Span<T, Extent> out,
    Backend& backend,
    uint64_t max_wait_ms,
    EnvResumeTarget target,
    ::sluice::cxx::coro::CancelToken cancel = {}) noexcept {
    return detail::BatchRecvAwaiter<
        T, Capacity, detail::SpanBatchSink<T>, Backend, EnvResumeTarget>(
        &ch, detail::SpanBatchSink<T>(out.data(), out.size()),
        backend, max_wait_ms, target, cancel);
}

template <typename T, std::size_t Capacity, typename Backend, std::size_t MaxK>
[[nodiscard]] auto batch_channel_recv(
    AsyncChannel<T, Capacity>& ch,
    InlineBatch<T, MaxK>& out,
    Backend& backend,
    uint64_t max_wait_ms,
    EnvResumeTarget target,
    ::sluice::cxx::coro::CancelToken cancel = {}) noexcept {
    return detail::BatchRecvAwaiter<
        T, Capacity, detail::InlineBatchSink<T, MaxK>, Backend, EnvResumeTarget>(
        &ch, detail::InlineBatchSink<T, MaxK>(&out),
        backend, max_wait_ms, target, cancel);
}

// ============================================================================
// Convenience Task<BatchResult>: wait for item #1, then coalesce for window
// ============================================================================

template <typename Arena, typename T, std::size_t Capacity, typename Backend,
          std::size_t Extent = ::sluice::cxx::dynamic_extent>
[[nodiscard]] ::sluice::cxx::coro::Task<BatchResult> batch_channel_recv_from_first(
    std::allocator_arg_t, Arena&,
    AsyncChannel<T, Capacity>& ch,
    ::sluice::cxx::Span<T, Extent> out,
    Backend& backend,
    ::sluice::cxx::coro::DurationMs coalesce_window,
    ::sluice::cxx::coro::EngineScheduler sched,
    ::sluice::cxx::coro::CancelToken cancel = {}) noexcept {
    static_assert(std::is_nothrow_move_assignable_v<T>,
                  "batch_channel_recv_from_first(Span<T>) requires nothrow move-assignable T");
    if (out.empty()) {
        co_return BatchResult{0u, BatchStopReason::full, ::sluice::cxx::Error::internal};
    }
    const auto& env = co_await ::sluice::cxx::coro::current_env();
    const auto eff_cancel = cancel.valid() ? cancel : env.cancel;
    auto first = co_await ch.recv(sched, eff_cancel);
    if (!first) {
        co_return detail::first_item_error_to_batch_result(first.error());
    }
    out[0u] = std::move(*first);
    if (out.size() == 1u) {
        co_return BatchResult{1u, BatchStopReason::full, ::sluice::cxx::Error::internal};
    }
    BatchResult rest = co_await batch_channel_recv(
        ch, out.subspan(1u), backend, coalesce_window, sched, eff_cancel);
    rest.count += 1u;
    co_return rest;
}

template <typename Arena, typename T, std::size_t Capacity, typename Backend,
          std::size_t MaxK>
[[nodiscard]] ::sluice::cxx::coro::Task<BatchResult> batch_channel_recv_from_first(
    std::allocator_arg_t, Arena&,
    AsyncChannel<T, Capacity>& ch,
    InlineBatch<T, MaxK>& out,
    Backend& backend,
    ::sluice::cxx::coro::DurationMs coalesce_window,
    ::sluice::cxx::coro::EngineScheduler sched,
    ::sluice::cxx::coro::CancelToken cancel = {}) noexcept {
    if (out.full()) {
        co_return BatchResult{0u, BatchStopReason::full, ::sluice::cxx::Error::internal};
    }
    const auto& env = co_await ::sluice::cxx::coro::current_env();
    const auto eff_cancel = cancel.valid() ? cancel : env.cancel;
    auto first = co_await ch.recv(sched, eff_cancel);
    if (!first) {
        co_return detail::first_item_error_to_batch_result(first.error());
    }
    out.emplace_back(std::move(*first));
    if (out.full()) {
        co_return BatchResult{1u, BatchStopReason::full, ::sluice::cxx::Error::internal};
    }
    BatchResult rest = co_await batch_channel_recv(
        ch, out, backend, coalesce_window, sched, eff_cancel);
    rest.count += 1u;
    co_return rest;
}

template <typename Arena, typename T, std::size_t Capacity, typename Backend,
          std::size_t Extent = ::sluice::cxx::dynamic_extent>
[[nodiscard]] ::sluice::cxx::coro::Task<BatchResult> batch_channel_recv_from_first(
    std::allocator_arg_t, Arena&,
    AsyncChannel<T, Capacity>& ch,
    ::sluice::cxx::Span<T, Extent> out,
    Backend& backend,
    ::sluice::cxx::coro::DurationMs coalesce_window,
    ::sluice::cxx::coro::CoroCqDispatcher& cq_disp,
    ::sluice::cxx::coro::CancelToken cancel = {}) noexcept {
    static_assert(std::is_nothrow_move_assignable_v<T>,
                  "batch_channel_recv_from_first(Span<T>) requires nothrow move-assignable T");
    if (out.empty()) {
        co_return BatchResult{0u, BatchStopReason::full, ::sluice::cxx::Error::internal};
    }
    const auto& env = co_await ::sluice::cxx::coro::current_env();
    const auto eff_cancel = cancel.valid() ? cancel : env.cancel;
    auto first = co_await ch.recv(cq_disp, eff_cancel);
    if (!first) {
        co_return detail::first_item_error_to_batch_result(first.error());
    }
    out[0u] = std::move(*first);
    if (out.size() == 1u) {
        co_return BatchResult{1u, BatchStopReason::full, ::sluice::cxx::Error::internal};
    }
    BatchResult rest = co_await batch_channel_recv(
        ch, out.subspan(1u), backend, coalesce_window, cq_disp, eff_cancel);
    rest.count += 1u;
    co_return rest;
}

template <typename Arena, typename T, std::size_t Capacity, typename Backend,
          std::size_t MaxK>
[[nodiscard]] ::sluice::cxx::coro::Task<BatchResult> batch_channel_recv_from_first(
    std::allocator_arg_t, Arena&,
    AsyncChannel<T, Capacity>& ch,
    InlineBatch<T, MaxK>& out,
    Backend& backend,
    ::sluice::cxx::coro::DurationMs coalesce_window,
    ::sluice::cxx::coro::CoroCqDispatcher& cq_disp,
    ::sluice::cxx::coro::CancelToken cancel = {}) noexcept {
    if (out.full()) {
        co_return BatchResult{0u, BatchStopReason::full, ::sluice::cxx::Error::internal};
    }
    const auto& env = co_await ::sluice::cxx::coro::current_env();
    const auto eff_cancel = cancel.valid() ? cancel : env.cancel;
    auto first = co_await ch.recv(cq_disp, eff_cancel);
    if (!first) {
        co_return detail::first_item_error_to_batch_result(first.error());
    }
    out.emplace_back(std::move(*first));
    if (out.full()) {
        co_return BatchResult{1u, BatchStopReason::full, ::sluice::cxx::Error::internal};
    }
    BatchResult rest = co_await batch_channel_recv(
        ch, out, backend, coalesce_window, cq_disp, eff_cancel);
    rest.count += 1u;
    co_return rest;
}

} // namespace coro_ext
} // namespace sluice

#endif // SLUICE_CORO_EXT_BATCH_HPP
