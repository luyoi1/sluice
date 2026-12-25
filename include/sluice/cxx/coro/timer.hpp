#ifndef SLUICE_CXX_CORO_TIMER_HPP
#define SLUICE_CXX_CORO_TIMER_HPP

#include <sluice/cxx/coro/awaiters.hpp>
#include <sluice/cxx/timer.hpp>

#include <atomic>
#include <cassert>
#include <coroutine>
#include <cstddef>
#include <cstdint>
#include <type_traits>
#include <utility>

namespace sluice {
namespace cxx {
namespace coro {

// ============================================================================
// 11.5 TimerBackendTraits / sleep_for / with_timeout Preview Hook (SLUICE_1.7)
// ============================================================================

#if defined(SLC_ABI_VERSION_1_7)
#  define SLUICE_CXX_HAS_V17_TIMER 1
#else
#  define SLUICE_CXX_HAS_V17_TIMER 0
#endif

struct DurationMs {
    uint64_t ms = 0u;

    [[nodiscard]] static constexpr DurationMs from_ms(uint64_t value) noexcept {
        return DurationMs{value};
    }
    [[nodiscard]] static constexpr DurationMs zero() noexcept {
        return DurationMs{0u};
    }
    [[nodiscard]] constexpr bool operator==(const DurationMs& other) const noexcept {
        return ms == other.ms;
    }
    [[nodiscard]] constexpr bool operator!=(const DurationMs& other) const noexcept {
        return ms != other.ms;
    }
};

// Primary customization point for custom/mock/host-loop timers in v0.8.2 and
// native Engine TimerHeap attachment in v0.9.0 (SLUICE_1.7).
template <typename Backend>
struct TimerBackendTraits;

#if SLUICE_CXX_HAS_CONCEPTS
template <typename Backend>
concept TimerBackend = requires(
    Backend& backend,
    uint64_t delay_ms,
    typename TimerBackendTraits<Backend>::storage_type& storage,
    void (*cb)(void*, slc_err_t) noexcept,
    void* ctx,
    typename TimerBackendTraits<Backend>::handle_type& out_h) {
    { TimerBackendTraits<Backend>::arm(backend, delay_ms, storage, cb, ctx, out_h) } noexcept
        -> std::same_as<slc_err_t>;
    { TimerBackendTraits<Backend>::cancel(backend, out_h) } noexcept -> std::same_as<bool>;
};
#endif

namespace detail {

template <typename Backend>
struct TimerBackendHolder {
    Backend* ptr = nullptr;
    constexpr explicit TimerBackendHolder(Backend& b) noexcept : ptr(&b) {}
    constexpr Backend* get() const noexcept { return ptr; }
    [[nodiscard]] constexpr bool valid() const noexcept { return ptr != nullptr; }
};

template <>
struct TimerBackendHolder<EngineRef> {
    EngineRef val{};
    constexpr explicit TimerBackendHolder(EngineRef b) noexcept : val(b) {}
    constexpr EngineRef* get() noexcept { return &val; }
    [[nodiscard]] constexpr bool valid() const noexcept { return val.valid(); }
};

} // namespace detail

template <typename Backend, typename ResumeTarget>
class [[nodiscard]] SleepAwaiter : public detail::EnvAwareTag {
    static constexpr bool kIsCq = std::is_same_v<ResumeTarget, CoroCqDispatcher*>;
    static constexpr bool kIsEngine = std::is_same_v<ResumeTarget, EngineScheduler>;
    static_assert(kIsCq || kIsEngine,
                  "SleepAwaiter requires EngineScheduler or CoroCqDispatcher* resume target "
                  "(synchronous inline resume inside CancelSource::request_cancel is unsafe)");
    static constexpr int32_t kResultUnset = 1;

    using StorageT = typename TimerBackendTraits<Backend>::storage_type;
    using HandleT  = typename TimerBackendTraits<Backend>::handle_type;
    using BackendParamT = std::conditional_t<std::is_same_v<Backend, EngineRef>, EngineRef, Backend&>;
    static_assert(alignof(StorageT) <= kMaxFrameAlignment,
                  "TimerBackendTraits::storage_type alignment exceeds kMaxFrameAlignment (64B)");

public:
    SleepAwaiter(BackendParamT backend,
                 uint64_t delay_ms,
                 ResumeTarget resume_target,
                 CancelToken cancel) noexcept
        : backend_(backend),
          delay_ms_(delay_ms),
          resume_target_(resume_target),
          cancel_(cancel) {}

    SleepAwaiter(const SleepAwaiter&) = delete;
    SleepAwaiter& operator=(const SleepAwaiter&) = delete;
    SleepAwaiter(SleepAwaiter&&) = delete;
    SleepAwaiter& operator=(SleepAwaiter&&) = delete;

    ~SleepAwaiter() noexcept {
        if (state_refs_.load(std::memory_order_acquire) != 0u) {
            ::sluice::cxx::detail::fatal_dtor_error("SleepAwaiter", Error::busy);
        }
        cancel_reg_.unregister();
    }

    void bind_parent_env(const CoroEnv* env) noexcept {
        if (env != nullptr && !cancel_.valid()) {
            cancel_ = env->cancel;
        }
    }

    [[nodiscard]] bool await_ready() noexcept {
        if (!backend_.valid()) {
            result_ec_.store(SLC_ERR_INVALID_ARG, std::memory_order_release);
            return true;
        }
        if (cancel_.valid() && cancel_.is_cancelled()) {
            result_ec_.store(to_raw(cancel_.reason()), std::memory_order_release);
            return true;
        }
        if (delay_ms_ == 0u) {
            result_ec_.store(SLC_OK, std::memory_order_release);
            return true;
        }
        return false;
    }

    [[nodiscard]] bool await_suspend(std::coroutine_handle<> caller) noexcept {
        caller_ = caller;

        if constexpr (kIsCq) {
            if (!parent_cq_usage_.try_acquire(resume_target_)) {
                result_ec_.store(SLC_ERR_ENGINE_CLOSING, std::memory_order_release);
                return false;
            }
            if (resume_target_ == nullptr || !resume_target_->valid()) {
                parent_cq_usage_.release();
                result_ec_.store(SLC_ERR_INVALID_ARG, std::memory_order_release);
                return false;
            }
        } else if constexpr (kIsEngine) {
            if (!resume_target_.valid()) {
                result_ec_.store(SLC_ERR_INVALID_ARG, std::memory_order_release);
                return false;
            }
            auto g = TrackedOpGuard::begin(resume_target_.engine);
            if (!g) {
                result_ec_.store(to_raw(g.error()), std::memory_order_release);
                return false;
            }
            parent_tracked_ = std::move(*g);
        }

        if (cancel_.valid()) {
            if (!cancel_reg_.try_register(cancel_, &SleepAwaiter::on_cancel_trampoline, this)) {
                result_ec_.store(to_raw(cancel_.reason()), std::memory_order_release);
                release_parent_guard();
                return false;
            }
        }

        if (cancel_requested_.load(std::memory_order_seq_cst) != 0u) {
            cancel_reg_.unregister();
            try_set_result(to_raw(cancel_.reason()));
            release_parent_guard();
            return false;
        }

        state_refs_.store(2u, std::memory_order_release);
        const slc_err_t arm_rc = TimerBackendTraits<Backend>::arm(
            *backend_.get(), delay_ms_, storage_, &SleepAwaiter::on_timer_cb, this, handle_);
        if (arm_rc != SLC_OK) {
            state_refs_.store(0u, std::memory_order_release);
            cancel_reg_.unregister();
            try_set_result(arm_rc);
            release_parent_guard();
            return false;
        }

        arm_done_.store(1u, std::memory_order_seq_cst);
        if (cancel_requested_.load(std::memory_order_seq_cst) != 0u) {
            cancel_timer_once();
        }

        const uint32_t prev = state_refs_.fetch_sub(1u, std::memory_order_acq_rel);
        if (prev == 1u) {
            cancel_reg_.unregister();
            release_parent_guard();
            return false;
        }
        return true;
    }

    [[nodiscard]] Status await_resume() noexcept {
        cancel_reg_.unregister();
        const int32_t ec = result_ec_.load(std::memory_order_acquire);
        return status_from_raw(ec == kResultUnset ? SLC_OK : static_cast<slc_err_t>(ec));
    }

private:
    void try_set_result(int32_t ec) noexcept {
        int32_t expected = kResultUnset;
        (void)result_ec_.compare_exchange_strong(
            expected, ec, std::memory_order_acq_rel, std::memory_order_acquire);
    }

    void release_parent_guard() noexcept {
        if constexpr (kIsCq) {
            parent_cq_usage_.release();
        } else if constexpr (kIsEngine) {
            (void)parent_tracked_.end();
        }
    }

    static void parent_resume_cq_dispatch(CoroCqRecord* rec,
                                          const slc_cq_event_t* /*ev*/) noexcept {
        if constexpr (kIsCq) {
            auto* self = static_cast<detail::OwnedCqRecord<SleepAwaiter>*>(rec)->owner;
            const std::coroutine_handle<> h = self->caller_;
            self->parent_cq_usage_.release();
            h.resume();
        } else {
            (void)rec;
        }
    }

    void release_timer_ref() noexcept {
        const uint32_t prev = state_refs_.fetch_sub(1u, std::memory_order_acq_rel);
        if (prev != 1u) {
            return;
        }
        if constexpr (kIsCq) {
            parent_resume_rec_.owner = this;
            parent_resume_rec_.dispatch_fn = &SleepAwaiter::parent_resume_cq_dispatch;
            resume_target_->enqueue_deferred(&parent_resume_rec_);
        } else if constexpr (kIsEngine) {
            const slc_engine_t eng = parent_tracked_.release();
            const slc_priority_t raw_prio = to_raw_priority(
                resume_target_.priority,
                resume_target_.flags | PriorityFlags::completion_drain | PriorityFlags::scoped_slot);
            const slc_lane_class_t raw_cls =
                static_cast<slc_lane_class_t>(resume_target_.lane_class);
            const slc_err_t post_rc = slc_engine_post_node(
                eng, parent_resume_node_.raw(), raw_prio, raw_cls,
                &detail::resume_coro_trampoline, caller_.address(), nullptr);
            (void)slc_engine_track_op_end(eng);
            if (post_rc != SLC_OK && post_rc != SLC_ERR_FORK_POISONED) {
                ::sluice::cxx::detail::fatal_dtor_error(
                    "coro::sleep_for_resume", from_raw_error(post_rc));
            }
        }
    }

    void cancel_timer_once() noexcept {
        if (cancel_claimed_.exchange(1u, std::memory_order_acq_rel) == 0u) {
            if (TimerBackendTraits<Backend>::cancel(*backend_.get(), handle_)) {
                try_set_result(to_raw(cancel_.valid() ? cancel_.reason() : Error::cancelled));
                release_timer_ref();
            }
        }
    }

    static void on_cancel_trampoline(void* ctx) noexcept {
        auto* self = static_cast<SleepAwaiter*>(ctx);
        self->cancel_requested_.store(1u, std::memory_order_seq_cst);
        if (self->arm_done_.load(std::memory_order_seq_cst) != 0u) {
            self->cancel_timer_once();
        }
    }

    static void on_timer_cb(void* ctx, slc_err_t ec) noexcept {
        auto* self = static_cast<SleepAwaiter*>(ctx);
        self->try_set_result(static_cast<int32_t>(ec));
        self->release_timer_ref();
    }

    detail::TimerBackendHolder<Backend>   backend_;
    uint64_t                              delay_ms_ = 0u;
    ResumeTarget                          resume_target_{};
    CancelToken                           cancel_{};
    StorageT                              storage_{};
    HandleT                               handle_{};
    CancelCallbackNode                    cancel_reg_{};
    TaskNode                              parent_resume_node_{};
    detail::OwnedCqRecord<SleepAwaiter>   parent_resume_rec_{};
    TrackedOpGuard                        parent_tracked_{};
    detail::CoroCqUsageGuard              parent_cq_usage_{};
    std::coroutine_handle<>               caller_{};
    std::atomic<int32_t>                  result_ec_{kResultUnset};
    std::atomic<uint8_t>                  cancel_requested_{0u};
    std::atomic<uint8_t>                  arm_done_{0u};
    std::atomic<uint8_t>                  cancel_claimed_{0u};
    std::atomic<uint32_t>                 state_refs_{0u};
};

template <typename Backend>
#if SLUICE_CXX_HAS_CONCEPTS
    requires TimerBackend<Backend>
#endif
[[nodiscard]] inline SleepAwaiter<Backend, EngineScheduler> sleep_for(
    Backend& backend,
    uint64_t delay_ms,
    EngineScheduler resume_sched,
    CancelToken cancel = {}) noexcept {
    return SleepAwaiter<Backend, EngineScheduler>(backend, delay_ms, resume_sched, cancel);
}

template <typename Backend>
#if SLUICE_CXX_HAS_CONCEPTS
    requires TimerBackend<Backend>
#endif
[[nodiscard]] inline SleepAwaiter<Backend, EngineScheduler> sleep_for(
    Backend& backend,
    DurationMs delay,
    EngineScheduler resume_sched,
    CancelToken cancel = {}) noexcept {
    return sleep_for(backend, delay.ms, resume_sched, cancel);
}

template <typename Backend>
#if SLUICE_CXX_HAS_CONCEPTS
    requires TimerBackend<Backend>
#endif
[[nodiscard]] inline SleepAwaiter<Backend, CoroCqDispatcher*> sleep_for(
    Backend& backend,
    uint64_t delay_ms,
    CoroCqDispatcher& resume_cq_disp,
    CancelToken cancel = {}) noexcept {
    return SleepAwaiter<Backend, CoroCqDispatcher*>(backend, delay_ms, &resume_cq_disp, cancel);
}

template <typename Backend>
#if SLUICE_CXX_HAS_CONCEPTS
    requires TimerBackend<Backend>
#endif
[[nodiscard]] inline SleepAwaiter<Backend, CoroCqDispatcher*> sleep_for(
    Backend& backend,
    DurationMs delay,
    CoroCqDispatcher& resume_cq_disp,
    CancelToken cancel = {}) noexcept {
    return sleep_for(backend, delay.ms, resume_cq_disp, cancel);
}

// 11.6 WithTimeoutAwaiter & with_timeout: Structured race between Task<T> and Backend timer.
template <typename Backend, typename ResumeTarget, typename T>
class [[nodiscard]] WithTimeoutAwaiter : public detail::EnvAwareTag {
    static constexpr bool kIsCq = std::is_same_v<ResumeTarget, CoroCqDispatcher*>;
    using StorageT = typename TimerBackendTraits<Backend>::storage_type;
    using HandleT  = typename TimerBackendTraits<Backend>::handle_type;
    using BackendParamT = std::conditional_t<std::is_same_v<Backend, EngineRef>, EngineRef, Backend&>;
    static_assert(alignof(StorageT) <= kMaxFrameAlignment,
                  "TimerBackendTraits::storage_type alignment exceeds kMaxFrameAlignment (64B)");

public:
    WithTimeoutAwaiter(BackendParamT backend,
                       uint64_t delay_ms,
                       ResumeTarget resume_target,
                       EngineScheduler launch_sched,
                       Task<T>&& task,
                       CancelToken parent_cancel) noexcept
        : backend_(backend),
          delay_ms_(delay_ms),
          resume_target_(resume_target),
          launch_sched_(launch_sched),
          parent_cancel_(parent_cancel),
          task_(std::move(task)) {}

    WithTimeoutAwaiter(const WithTimeoutAwaiter&) = delete;
    WithTimeoutAwaiter& operator=(const WithTimeoutAwaiter&) = delete;
    WithTimeoutAwaiter(WithTimeoutAwaiter&&) = delete;
    WithTimeoutAwaiter& operator=(WithTimeoutAwaiter&&) = delete;

    ~WithTimeoutAwaiter() noexcept {
        if (remaining_.load(std::memory_order_acquire) != 0u) {
            ::sluice::cxx::detail::fatal_dtor_error("WithTimeoutAwaiter", Error::busy);
        }
        env_cancel_reg_.unregister();
        parent_cancel_reg_.unregister();
    }

    void bind_parent_env(const CoroEnv* env) noexcept {
        if (env != nullptr) {
            child_env_ = *env;
            parent_env_cancel_ = env->cancel;
        }
    }

    [[nodiscard]] bool await_ready() noexcept {
        if (!backend_.valid()) {
            abort_task(Error::invalid_arg);
            return true;
        }
        if (detail::TaskAccess::alloc_failed(task_)) {
            abort_task(Error::no_mem);
            return true;
        }
        if (!task_.valid()) {
            abort_task(Error::invalid_arg);
            return true;
        }
        if (parent_cancel_.valid() && parent_cancel_.is_cancelled()) {
            abort_task(parent_cancel_.reason());
            return true;
        }
        if (parent_env_cancel_.valid() && parent_env_cancel_.is_cancelled()) {
            abort_task(parent_env_cancel_.reason());
            return true;
        }
        if (delay_ms_ == 0u) {
            abort_task(Error::timeout);
            return true;
        }
        return false;
    }

    [[nodiscard]] bool await_suspend(std::coroutine_handle<> caller) noexcept {
        caller_ = caller;

        if constexpr (kIsCq) {
            if (!parent_cq_usage_.try_acquire(resume_target_)) {
                abort_task(Error::engine_closing);
                return false;
            }
            if (resume_target_ == nullptr || !resume_target_->valid() || !launch_sched_.valid()) {
                parent_cq_usage_.release();
                abort_task(Error::invalid_arg);
                return false;
            }
        } else {
            if (!launch_sched_.valid()) {
                abort_task(Error::invalid_arg);
                return false;
            }
            auto g = TrackedOpGuard::begin(launch_sched_.engine);
            if (!g) {
                abort_task(g.error());
                return false;
            }
            parent_tracked_ = std::move(*g);
        }

        if (parent_env_cancel_.valid()) {
            if (!env_cancel_reg_.try_register(
                    parent_env_cancel_, &WithTimeoutAwaiter::on_env_cancel, this)) {
                (void)local_cancel_.request_cancel(parent_env_cancel_.reason());
            }
        }
        if (parent_cancel_.valid()) {
            if (!parent_cancel_reg_.try_register(
                    parent_cancel_, &WithTimeoutAwaiter::on_parent_cancel, this)) {
                (void)local_cancel_.request_cancel(parent_cancel_.reason());
            }
        }

        // Initiator ref (1) + timer ref (1) before arming so callback can never hit 0 early.
        remaining_.store(2u, std::memory_order_release);
        const slc_err_t arm_rc = TimerBackendTraits<Backend>::arm(
            *backend_.get(), delay_ms_, timer_storage_, &WithTimeoutAwaiter::on_timer_cb,
            this, timer_handle_);
        if (arm_rc != SLC_OK) {
            remaining_.store(0u, std::memory_order_release);
            env_cancel_reg_.unregister();
            parent_cancel_reg_.unregister();
            release_parent_guard();
            abort_task(from_raw_error(arm_rc));
            return false;
        }

        auto child_h = detail::TaskAccess::release_handle(task_);
        child_env_.group = GroupRef{};
        child_env_.ordinal = 0u;
        child_env_.cancel = local_cancel_.token();
        if constexpr (kIsCq) {
            child_env_.cq_disp = resume_target_;
        }
        child_env_.engine_sched = &launch_sched_;
        child_h.promise().set_env(&child_env_);
        child_h.promise().bind_group_child(
            detail::GroupChildHook{&WithTimeoutAwaiter::child_finish_fn, this});

        remaining_.fetch_add(1u, std::memory_order_acq_rel);
        const slc_priority_t raw_prio = to_raw_priority(
            launch_sched_.priority,
            launch_sched_.flags | PriorityFlags::scoped_slot);
        const slc_lane_class_t raw_cls =
            static_cast<slc_lane_class_t>(launch_sched_.lane_class);
        const slc_err_t post_rc = slc_engine_post_node(
            launch_sched_.engine,
            child_launch_node_.raw(),
            raw_prio,
            raw_cls,
            &detail::resume_coro_trampoline,
            child_h.address(),
            nullptr);
        if (post_rc < 0) {
            child_h.destroy();
            const Error err = from_raw_error(post_rc);
            result_.emplace(unexpect, err);
            child_done_.store(1u, std::memory_order_release);
            cancel_timer_once();
            (void)release_unit_and_maybe_resume_parent();
        }

        const uint32_t prev = remaining_.fetch_sub(1u, std::memory_order_acq_rel);
        if (prev == 1u) {
            env_cancel_reg_.unregister();
            parent_cancel_reg_.unregister();
            release_parent_guard();
            return false;
        }
        return true;
    }

    [[nodiscard]] WhenAllSlotResult<T> await_resume() noexcept {
        env_cancel_reg_.unregister();
        parent_cancel_reg_.unregister();
        if (result_.constructed()) {
            return result_.take();
        }
        return WhenAllSlotResult<T>(unexpect, Error::internal);
    }

private:
    void abort_task(Error err) noexcept {
        if (auto h = detail::TaskAccess::release_handle(task_)) {
            h.destroy();
        }
        result_.emplace(unexpect, err);
    }

    void release_parent_guard() noexcept {
        if constexpr (kIsCq) {
            parent_cq_usage_.release();
        } else {
            (void)parent_tracked_.end();
        }
    }

    static void on_env_cancel(void* ctx) noexcept {
        auto* self = static_cast<WithTimeoutAwaiter*>(ctx);
        (void)self->local_cancel_.request_cancel(self->parent_env_cancel_.reason());
    }

    static void on_parent_cancel(void* ctx) noexcept {
        auto* self = static_cast<WithTimeoutAwaiter*>(ctx);
        (void)self->local_cancel_.request_cancel(self->parent_cancel_.reason());
    }

    static void parent_resume_cq_dispatch(CoroCqRecord* rec,
                                          const slc_cq_event_t* /*ev*/) noexcept {
        if constexpr (kIsCq) {
            auto* self = static_cast<detail::OwnedCqRecord<WithTimeoutAwaiter>*>(rec)->owner;
            const std::coroutine_handle<> h = self->caller_;
            self->parent_cq_usage_.release();
            h.resume();
        } else {
            (void)rec;
        }
    }

    uint32_t release_unit_and_maybe_resume_parent() noexcept {
        const uint32_t prev = remaining_.fetch_sub(1u, std::memory_order_acq_rel);
        if (prev != 1u) {
            return prev;
        }
        if constexpr (kIsCq) {
            parent_resume_rec_.owner = this;
            parent_resume_rec_.dispatch_fn = &WithTimeoutAwaiter::parent_resume_cq_dispatch;
            resume_target_->enqueue_deferred(&parent_resume_rec_);
        } else {
            const slc_engine_t eng = parent_tracked_.release();
            const slc_priority_t raw_prio = to_raw_priority(
                launch_sched_.priority,
                launch_sched_.flags | PriorityFlags::completion_drain | PriorityFlags::scoped_slot);
            const slc_lane_class_t raw_cls =
                static_cast<slc_lane_class_t>(launch_sched_.lane_class);
            const slc_err_t post_rc = slc_engine_post_node(
                eng, parent_resume_node_.raw(), raw_prio, raw_cls,
                &detail::resume_coro_trampoline, caller_.address(), nullptr);
            (void)slc_engine_track_op_end(eng);
            if (post_rc != SLC_OK && post_rc != SLC_ERR_FORK_POISONED) {
                ::sluice::cxx::detail::fatal_dtor_error(
                    "coro::with_timeout_resume", from_raw_error(post_rc));
            }
        }
        return prev;
    }

    void cancel_timer_once() noexcept {
        if (timer_cancel_claimed_.exchange(1u, std::memory_order_acq_rel) == 0u) {
            if (TimerBackendTraits<Backend>::cancel(*backend_.get(), timer_handle_)) {
                (void)release_unit_and_maybe_resume_parent();
            }
        }
    }

    static void on_timer_cb(void* ctx, slc_err_t /*ec*/) noexcept {
        auto* self = static_cast<WithTimeoutAwaiter*>(ctx);
        if (self->child_done_.load(std::memory_order_acquire) == 0u) {
            self->timed_out_.store(1u, std::memory_order_release);
            (void)self->local_cancel_.request_cancel(Error::timeout);
        }
        (void)self->release_unit_and_maybe_resume_parent();
    }

    static std::coroutine_handle<> child_finish_fn(void* ctx,
                                                   std::coroutine_handle<> self_erased) noexcept {
        using HandleType = typename Task<T>::handle_type;
        auto* self = static_cast<WithTimeoutAwaiter*>(ctx);
        HandleType h = HandleType::from_address(self_erased.address());

        if constexpr (std::is_void_v<T>) {
            h.destroy();
            self->result_.emplace(Status::ok());
        } else if constexpr (detail::is_sluice_error_expected_v<T>) {
            T local_res = h.promise().take_result();
            h.destroy();
            if (local_res.has_value()) {
                self->result_.emplace(std::move(local_res));
            } else {
                const Error err = local_res.error();
                const Error mapped =
                    (err == Error::cancelled && self->timed_out_.load(std::memory_order_acquire) != 0u)
                        ? Error::timeout
                        : err;
                self->result_.emplace(unexpect, mapped);
            }
        } else {
            T local_val = h.promise().take_result();
            h.destroy();
            self->result_.emplace(WhenAllSlotResult<T>(in_place, std::move(local_val)));
        }

        self->child_done_.store(1u, std::memory_order_release);
        self->cancel_timer_once();
        (void)self->release_unit_and_maybe_resume_parent();
        return std::noop_coroutine();
    }

    detail::TimerBackendHolder<Backend>         backend_;
    uint64_t                                    delay_ms_ = 0u;
    ResumeTarget                                resume_target_{};
    EngineScheduler                             launch_sched_{};
    CancelToken                                 parent_cancel_{};
    CancelToken                                 parent_env_cancel_{};
    Task<T>                                     task_{};
    detail::SlotStorage<WhenAllSlotResult<T>>   result_{};
    StorageT                                    timer_storage_{};
    HandleT                                     timer_handle_{};
    CoroEnv                                     child_env_{};
    CancelSource                                local_cancel_{};
    CancelCallbackNode                          env_cancel_reg_{};
    CancelCallbackNode                          parent_cancel_reg_{};
    TaskNode                                    child_launch_node_{};
    TaskNode                                    parent_resume_node_{};
    detail::OwnedCqRecord<WithTimeoutAwaiter>   parent_resume_rec_{};
    TrackedOpGuard                              parent_tracked_{};
    detail::CoroCqUsageGuard                    parent_cq_usage_{};
    std::coroutine_handle<>                     caller_{};
    std::atomic<uint8_t>                        child_done_{0u};
    std::atomic<uint8_t>                        timed_out_{0u};
    std::atomic<uint8_t>                        timer_cancel_claimed_{0u};
    std::atomic<uint32_t>                       remaining_{0u};
};

template <typename Backend, typename T>
#if SLUICE_CXX_HAS_CONCEPTS
    requires (TimerBackend<Backend> && RaceableTaskValue<T>)
#endif
[[nodiscard]] inline WithTimeoutAwaiter<Backend, EngineScheduler, T> with_timeout(
    Backend& backend,
    uint64_t delay_ms,
    EngineScheduler sched,
    Task<T>&& task,
    CancelToken parent_cancel = {}) noexcept {
    return WithTimeoutAwaiter<Backend, EngineScheduler, T>(
        backend, delay_ms, sched, sched, std::move(task), parent_cancel);
}

template <typename Backend, typename T>
#if SLUICE_CXX_HAS_CONCEPTS
    requires (TimerBackend<Backend> && RaceableTaskValue<T>)
#endif
[[nodiscard]] inline WithTimeoutAwaiter<Backend, EngineScheduler, T> with_timeout(
    Backend& backend,
    DurationMs delay,
    EngineScheduler sched,
    Task<T>&& task,
    CancelToken parent_cancel = {}) noexcept {
    return with_timeout(backend, delay.ms, sched, std::move(task), parent_cancel);
}

template <typename Backend, typename T>
#if SLUICE_CXX_HAS_CONCEPTS
    requires (TimerBackend<Backend> && RaceableTaskValue<T>)
#endif
[[nodiscard]] inline WithTimeoutAwaiter<Backend, CoroCqDispatcher*, T> with_timeout(
    Backend& backend,
    uint64_t delay_ms,
    CoroCqDispatcher& resume_cq_disp,
    EngineScheduler launch_sched,
    Task<T>&& task,
    CancelToken parent_cancel = {}) noexcept {
    return WithTimeoutAwaiter<Backend, CoroCqDispatcher*, T>(
        backend, delay_ms, &resume_cq_disp, launch_sched, std::move(task), parent_cancel);
}

template <typename Backend, typename T>
#if SLUICE_CXX_HAS_CONCEPTS
    requires (TimerBackend<Backend> && RaceableTaskValue<T>)
#endif
[[nodiscard]] inline WithTimeoutAwaiter<Backend, CoroCqDispatcher*, T> with_timeout(
    Backend& backend,
    DurationMs delay,
    CoroCqDispatcher& resume_cq_disp,
    EngineScheduler launch_sched,
    Task<T>&& task,
    CancelToken parent_cancel = {}) noexcept {
    return with_timeout(
        backend, delay.ms, resume_cq_disp, launch_sched, std::move(task), parent_cancel);
}

#if SLUICE_CXX_HAS_V17_TIMER

// ============================================================================
// 11.7 Native SLUICE_1.7 TimerBackendTraits Specializations & Ergonomic Overloads
// ============================================================================

namespace detail {

struct EngineTimerOpStorage {
    OpStorage op_storage{};
    void (*cb)(void*, slc_err_t) noexcept = nullptr;
    void* ctx = nullptr;

    static void fire_trampoline(void* user_ctx, slc_err_t ec, uint64_t /*user_tag*/) noexcept {
        auto* self = static_cast<EngineTimerOpStorage*>(user_ctx);
        if (self == nullptr) {
            return;
        }
        const auto fn = self->cb;
        void* const c = self->ctx;
        if (fn != nullptr) {
            fn(c, ec);
        }
    }
};

static_assert(alignof(EngineTimerOpStorage) <= kMaxFrameAlignment,
              "EngineTimerOpStorage alignment exceeds kMaxFrameAlignment (64B)");

inline slc_err_t engine_timer_arm_impl(slc_engine_t eng,
                                       uint64_t delay_ms,
                                       EngineTimerOpStorage& storage,
                                       void (*cb)(void*, slc_err_t) noexcept,
                                       void* ctx,
                                       OpHandle& out_h) noexcept {
    out_h = OpHandle{};
    if (eng == nullptr || cb == nullptr) {
        return SLC_ERR_INVALID_ARG;
    }
    storage.cb = cb;
    storage.ctx = ctx;
    slc_op_t raw_op = nullptr;
    const slc_err_t rc = slc_timer_arm_op(
        eng,
        delay_ms,
        SLC_TIMER_ARM_RELATIVE_MS,
        nullptr,
        storage.op_storage.raw(),
        &EngineTimerOpStorage::fire_trampoline,
        &storage,
        &raw_op);
    if (rc == SLC_PENDING) {
        out_h = OpHandle::from_native(raw_op);
        return SLC_OK;
    }
    storage.cb = nullptr;
    storage.ctx = nullptr;
    return rc;
}

inline bool engine_timer_cancel_impl(OpHandle h) noexcept {
    if (h.valid()) {
        (void)h.cancel();
    }
    // slc_op_cancel always delivers the callback (SLC_ERR_CANCELLED or race-winning SLC_OK).
    // Returning false instructs SleepAwaiter/WithTimeoutAwaiter to drop the timer ref in on_timer_cb.
    return false;
}

} // namespace detail

template <>
struct TimerBackendTraits<Engine> {
    using storage_type = detail::EngineTimerOpStorage;
    using handle_type  = OpHandle;

    static slc_err_t arm(Engine& eng,
                         uint64_t delay_ms,
                         storage_type& storage,
                         void (*cb)(void*, slc_err_t) noexcept,
                         void* ctx,
                         handle_type& out_h) noexcept {
        return detail::engine_timer_arm_impl(
            eng.native_handle(), delay_ms, storage, cb, ctx, out_h);
    }

    static bool cancel(Engine& /*eng*/, handle_type h) noexcept {
        return detail::engine_timer_cancel_impl(h);
    }
};

template <>
struct TimerBackendTraits<EngineRef> {
    using storage_type = detail::EngineTimerOpStorage;
    using handle_type  = OpHandle;

    static slc_err_t arm(EngineRef eng,
                         uint64_t delay_ms,
                         storage_type& storage,
                         void (*cb)(void*, slc_err_t) noexcept,
                         void* ctx,
                         handle_type& out_h) noexcept {
        return detail::engine_timer_arm_impl(
            eng.native_handle(), delay_ms, storage, cb, ctx, out_h);
    }

    static bool cancel(EngineRef /*eng*/, handle_type h) noexcept {
        return detail::engine_timer_cancel_impl(h);
    }
};

template <>
struct TimerBackendTraits<Timer> {
    using storage_type = ::sluice::cxx::detail::TimerCoroDispatchSlot;
    using handle_type  = uint8_t;

    static slc_err_t arm(Timer& timer,
                         uint64_t delay_ms,
                         storage_type& storage,
                         void (*cb)(void*, slc_err_t) noexcept,
                         void* ctx,
                         handle_type& out_h) noexcept {
        out_h = 0u;
        if (!timer.valid() || timer.mode() != TimerMode::coro || cb == nullptr) {
            return SLC_ERR_INVALID_ARG;
        }
        storage.cb = cb;
        storage.ctx = ctx;
        const slc_err_t rc = slc_timer_arm_after_ms(
            timer.native_handle(), delay_ms, &storage, 0u);
        if (rc == SLC_OK) {
            out_h = 1u;
            return SLC_OK;
        }
        storage.cb = nullptr;
        storage.ctx = nullptr;
        return rc;
    }

    static bool cancel(Timer& timer, handle_type h) noexcept {
        if (h == 0u || !timer.valid()) {
            return false;
        }
        bool was_armed = false;
        const slc_err_t rc = slc_timer_cancel(timer.native_handle(), &was_armed);
        // TimerCore::cancel suppresses callback iff rc == SLC_OK && was_armed == true.
        return (rc == SLC_OK) && was_armed;
    }
};

// Ergonomic native SLUICE_1.7 sleep_for overloads (zero heap allocation, never resume on slc-timer)
[[nodiscard]] inline SleepAwaiter<EngineRef, EngineScheduler> sleep_for(
    EngineScheduler resume_sched,
    uint64_t delay_ms,
    CancelToken cancel = {}) noexcept {
    return SleepAwaiter<EngineRef, EngineScheduler>(
        EngineRef::from_native(resume_sched.engine), delay_ms, resume_sched, cancel);
}

[[nodiscard]] inline SleepAwaiter<EngineRef, EngineScheduler> sleep_for(
    EngineScheduler resume_sched,
    DurationMs delay,
    CancelToken cancel = {}) noexcept {
    return sleep_for(resume_sched, delay.ms, cancel);
}

[[nodiscard]] inline SleepAwaiter<Engine, CoroCqDispatcher*> sleep_for(
    CoroCqDispatcher& resume_cq_disp,
    Engine& engine,
    uint64_t delay_ms,
    CancelToken cancel = {}) noexcept {
    return SleepAwaiter<Engine, CoroCqDispatcher*>(
        engine, delay_ms, &resume_cq_disp, cancel);
}

[[nodiscard]] inline SleepAwaiter<Engine, CoroCqDispatcher*> sleep_for(
    CoroCqDispatcher& resume_cq_disp,
    Engine& engine,
    DurationMs delay,
    CancelToken cancel = {}) noexcept {
    return sleep_for(resume_cq_disp, engine, delay.ms, cancel);
}

[[nodiscard]] inline SleepAwaiter<EngineRef, CoroCqDispatcher*> sleep_for(
    CoroCqDispatcher& resume_cq_disp,
    EngineRef engine,
    uint64_t delay_ms,
    CancelToken cancel = {}) noexcept {
    return SleepAwaiter<EngineRef, CoroCqDispatcher*>(
        engine, delay_ms, &resume_cq_disp, cancel);
}

[[nodiscard]] inline SleepAwaiter<EngineRef, CoroCqDispatcher*> sleep_for(
    CoroCqDispatcher& resume_cq_disp,
    EngineRef engine,
    DurationMs delay,
    CancelToken cancel = {}) noexcept {
    return sleep_for(resume_cq_disp, engine, delay.ms, cancel);
}

// Ergonomic native SLUICE_1.7 with_timeout overloads (using Engine's slc_timer_arm_op directly)
template <typename T>
#if SLUICE_CXX_HAS_CONCEPTS
    requires RaceableTaskValue<T>
#endif
[[nodiscard]] inline WithTimeoutAwaiter<EngineRef, EngineScheduler, T> with_timeout(
    EngineScheduler sched,
    uint64_t delay_ms,
    Task<T>&& task,
    CancelToken parent_cancel = {}) noexcept {
    return WithTimeoutAwaiter<EngineRef, EngineScheduler, T>(
        EngineRef::from_native(sched.engine), delay_ms, sched, sched, std::move(task), parent_cancel);
}

template <typename T>
#if SLUICE_CXX_HAS_CONCEPTS
    requires RaceableTaskValue<T>
#endif
[[nodiscard]] inline WithTimeoutAwaiter<EngineRef, EngineScheduler, T> with_timeout(
    EngineScheduler sched,
    DurationMs delay,
    Task<T>&& task,
    CancelToken parent_cancel = {}) noexcept {
    return with_timeout(sched, delay.ms, std::move(task), parent_cancel);
}

template <typename T>
#if SLUICE_CXX_HAS_CONCEPTS
    requires RaceableTaskValue<T>
#endif
[[nodiscard]] inline WithTimeoutAwaiter<EngineRef, CoroCqDispatcher*, T> with_timeout(
    CoroCqDispatcher& resume_cq_disp,
    EngineScheduler launch_sched,
    uint64_t delay_ms,
    Task<T>&& task,
    CancelToken parent_cancel = {}) noexcept {
    return WithTimeoutAwaiter<EngineRef, CoroCqDispatcher*, T>(
        EngineRef::from_native(launch_sched.engine),
        delay_ms,
        &resume_cq_disp,
        launch_sched,
        std::move(task),
        parent_cancel);
}

template <typename T>
#if SLUICE_CXX_HAS_CONCEPTS
    requires RaceableTaskValue<T>
#endif
[[nodiscard]] inline WithTimeoutAwaiter<EngineRef, CoroCqDispatcher*, T> with_timeout(
    CoroCqDispatcher& resume_cq_disp,
    EngineScheduler launch_sched,
    DurationMs delay,
    Task<T>&& task,
    CancelToken parent_cancel = {}) noexcept {
    return with_timeout(resume_cq_disp, launch_sched, delay.ms, std::move(task), parent_cancel);
}

#endif // SLUICE_CXX_HAS_V17_TIMER


} // namespace coro
} // namespace cxx
} // namespace sluice

#endif // SLUICE_CXX_CORO_TIMER_HPP
