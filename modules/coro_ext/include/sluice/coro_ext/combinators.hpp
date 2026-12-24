#ifndef SLUICE_CORO_EXT_COMBINATORS_HPP
#define SLUICE_CORO_EXT_COMBINATORS_HPP

#include <atomic>
#include <cassert>
#include <coroutine>
#include <cstddef>
#include <cstdint>
#include <type_traits>
#include <utility>

#include <sluice/coro_ext/detail.hpp>
#include <sluice/coro_ext/select.hpp>
#include <sluice/cxx/coro.hpp>

namespace sluice {
namespace coro_ext {

namespace detail {

template <typename T>
struct CombinatorTimeoutResult {
    using type = ::sluice::cxx::Expected<T, ::sluice::cxx::Error>;
};

template <>
struct CombinatorTimeoutResult<void> {
    using type = ::sluice::cxx::Status;
};

template <typename U>
struct CombinatorTimeoutResult<::sluice::cxx::Expected<U, ::sluice::cxx::Error>> {
    using type = ::sluice::cxx::Expected<U, ::sluice::cxx::Error>;
};

template <typename T>
using CombinatorTimeoutResultT = typename CombinatorTimeoutResult<T>::type;

template <typename T>
struct CombinatorTaskOutcome {
    using type = T;
};

template <>
struct CombinatorTaskOutcome<void> {
    using type = ::sluice::cxx::Status;
};

template <typename T>
using CombinatorTaskOutcomeT = typename CombinatorTaskOutcome<T>::type;

inline constexpr uint8_t kRaceNone      = 0u;
inline constexpr uint8_t kRaceFirst     = 1u;
inline constexpr uint8_t kRaceSecond    = 2u;
inline constexpr uint8_t kRaceCancelled = 3u;

// ============================================================================
// TimeoutAwaiter: Zero-alloc Task<T> vs Timer race with dual-branch quiesce
// ============================================================================

template <typename Backend, typename ResumeTarget, typename T>
class [[nodiscard]] TimeoutAwaiter : public ::sluice::cxx::coro::detail::EnvAwareTag {
    using Self = TimeoutAwaiter<Backend, ResumeTarget, T>;
    using TargetState = ChannelTargetState<Self, ResumeTarget>;
    using StorageT = typename ::sluice::cxx::coro::TimerBackendTraits<Backend>::storage_type;
    using HandleT  = typename ::sluice::cxx::coro::TimerBackendTraits<Backend>::handle_type;
    using ResultT  = CombinatorTimeoutResultT<T>;

    static_assert(alignof(StorageT) <= ::sluice::cxx::coro::kMaxFrameAlignment,
                  "TimerBackendTraits::storage_type alignment exceeds kMaxFrameAlignment (64B)");
    static_assert(std::is_void_v<T> ||
                      (std::is_nothrow_move_constructible_v<T> &&
                       std::is_nothrow_destructible_v<T> &&
                       alignof(std::conditional_t<std::is_void_v<T>, char, T>) <=
                           ::sluice::cxx::coro::kMaxFrameAlignment),
                  "with_timeout requires void or nothrow movable/destructible T (align <= 64B)");

    friend struct ChannelTargetState<Self, ResumeTarget>;

public:
    TimeoutAwaiter(::sluice::cxx::coro::Task<T>&& task,
                   ExtTimerBackendHolder<Backend> backend,
                   uint64_t timeout_ms,
                   ResumeTarget target,
                   ::sluice::cxx::coro::EngineScheduler explicit_launch,
                   bool has_explicit_launch,
                   ::sluice::cxx::coro::CancelToken parent_cancel) noexcept
        : task_(std::move(task)),
          backend_(backend),
          timeout_ms_(timeout_ms),
          target_(target),
          launch_sched_(explicit_launch),
          has_launch_sched_(has_explicit_launch),
          parent_cancel_(parent_cancel) {
        if constexpr (std::is_same_v<Backend, ::sluice::cxx::EngineRef>) {
            if (!has_launch_sched_ && backend_.valid()) {
                launch_sched_ = ::sluice::cxx::coro::EngineScheduler{
                    backend_.get()->native_handle()};
                has_launch_sched_ = launch_sched_.valid();
            }
            if constexpr (std::is_same_v<ResumeTarget, EnvResumeTarget>) {
                if (has_launch_sched_) {
                    fallback_env_.engine_sched = &launch_sched_;
                    target_.bind_env(&fallback_env_);
                }
            }
        }
    }

    TimeoutAwaiter(const TimeoutAwaiter&) = delete;
    TimeoutAwaiter& operator=(const TimeoutAwaiter&) = delete;
    TimeoutAwaiter(TimeoutAwaiter&&) = delete;
    TimeoutAwaiter& operator=(TimeoutAwaiter&&) = delete;

    ~TimeoutAwaiter() noexcept {
        if (suspend_entered_ && remaining_.load(std::memory_order_acquire) != 0u) {
            ::sluice::cxx::detail::fatal_dtor_error(
                "coro_ext::TimeoutAwaiter", ::sluice::cxx::Error::busy);
        }
        parent_link_.unregister();
        env_link_.unregister();
    }

    void bind_parent_env(const ::sluice::cxx::coro::CoroEnv* env) noexcept {
        if (env != nullptr) {
            child_env_ = *env;
            if (env->cancel.valid()) {
                env_cancel_ = env->cancel;
            }
            if (!has_launch_sched_ && env->engine_sched != nullptr && env->engine_sched->valid()) {
                launch_sched_ = *env->engine_sched;
                has_launch_sched_ = true;
            }
            if constexpr (std::is_same_v<Backend, ::sluice::cxx::EngineRef>) {
                if (!backend_.valid() && has_launch_sched_) {
                    backend_ = ExtTimerBackendHolder<::sluice::cxx::EngineRef>(
                        ::sluice::cxx::EngineRef::from_native(launch_sched_.engine));
                }
            }
            if constexpr (std::is_same_v<ResumeTarget, EnvResumeTarget>) {
                if (env->cq_disp != nullptr || env->engine_sched != nullptr) {
                    target_.bind_env(env);
                }
            } else {
                target_.bind_env(env);
            }
        }
    }

    [[nodiscard]] bool await_ready() noexcept {
        const bool oom = ::sluice::cxx::coro::detail::TaskAccess::alloc_failed(task_);
        child_h_ = ::sluice::cxx::coro::detail::TaskAccess::release_handle(task_);
        if (oom) {
            destroy_child_if_valid();
            fail_ec_ = SLC_ERR_NO_MEM;
            winner_.store(kRaceCancelled, std::memory_order_relaxed);
            return true;
        }
        if (child_h_ == nullptr) {
            fail_ec_ = SLC_ERR_INVALID_ARG;
            winner_.store(kRaceCancelled, std::memory_order_relaxed);
            return true;
        }
        if (!backend_.valid() || !has_launch_sched_ || !launch_sched_.valid()) {
            destroy_child_if_valid();
            fail_ec_ = SLC_ERR_INVALID_ARG;
            winner_.store(kRaceCancelled, std::memory_order_relaxed);
            return true;
        }
        if (parent_cancel_.valid() && parent_cancel_.is_cancelled()) {
            destroy_child_if_valid();
            fail_ec_ = ::sluice::cxx::to_raw(parent_cancel_.reason());
            winner_.store(kRaceCancelled, std::memory_order_relaxed);
            return true;
        }
        if (env_cancel_.valid() && env_cancel_.is_cancelled()) {
            destroy_child_if_valid();
            fail_ec_ = ::sluice::cxx::to_raw(env_cancel_.reason());
            winner_.store(kRaceCancelled, std::memory_order_relaxed);
            return true;
        }
        if (timeout_ms_ == 0u) {
            destroy_child_if_valid();
            fail_ec_ = SLC_ERR_TIMEOUT;
            winner_.store(kRaceSecond, std::memory_order_relaxed);
            return true;
        }

        slc_err_t guard_ec = SLC_OK;
        if (!target_.acquire_ready_guard(guard_ec)) {
            destroy_child_if_valid();
            fail_ec_ = guard_ec;
            winner_.store(kRaceCancelled, std::memory_order_relaxed);
            return true;
        }
        if (!target_.target_valid()) {
            target_.release_guard();
            destroy_child_if_valid();
            fail_ec_ = SLC_ERR_INVALID_ARG;
            winner_.store(kRaceCancelled, std::memory_order_relaxed);
            return true;
        }
        return false;
    }

    [[nodiscard]] bool await_suspend(std::coroutine_handle<> caller) noexcept {
        const slc_err_t g_ec = target_.begin_suspend_guard();
        if (g_ec != SLC_OK) {
            target_.release_guard();
            destroy_child_if_valid();
            fail_ec_ = g_ec;
            winner_.store(kRaceCancelled, std::memory_order_relaxed);
            return false;
        }

        coro_ = caller;
        winner_.store(kRaceNone, std::memory_order_relaxed);
        timer_cancel_claimed_.store(0u, std::memory_order_relaxed);
        remaining_.store(1u, std::memory_order_release); // Initiator unit
        suspend_entered_ = true;

        // Step 1: Arm timer strictly BEFORE launching child task so child completion
        // can always safely cancel the timer without a Dekker race window.
        remaining_.fetch_add(1u, std::memory_order_acq_rel);
        const slc_err_t arm_rc = ::sluice::cxx::coro::TimerBackendTraits<Backend>::arm(
            *backend_.get(),
            timeout_ms_,
            timer_storage_,
            &Self::on_timer_cb,
            this,
            timer_handle_);
        if (arm_rc != SLC_OK) {
            timer_cancel_claimed_.store(1u, std::memory_order_release);
            (void)remaining_.fetch_sub(1u, std::memory_order_acq_rel);
            destroy_child_if_valid();
            fail_ec_ = arm_rc;
            winner_.store(kRaceCancelled, std::memory_order_relaxed);
            (void)remaining_.fetch_sub(1u, std::memory_order_acq_rel);
            suspend_entered_ = false;
            target_.release_guard();
            return false;
        }

        // Step 2: Register ambient cancellation links (timer handle is now valid).
        if (parent_cancel_.valid()) {
            if (!parent_link_.try_register(parent_cancel_, &Self::on_parent_cancel, this)) {
                on_ambient_cancel(parent_cancel_.reason());
            }
        }
        if (env_cancel_.valid()) {
            if (!env_link_.try_register(env_cancel_, &Self::on_env_cancel, this)) {
                on_ambient_cancel(env_cancel_.reason());
            }
        }

        // Step 3: Launch child task onto launch_sched_ with child_cancel_ in CoroEnv.
        if (winner_.load(std::memory_order_acquire) != kRaceNone) {
            // Timer or ambient cancel already won before launch; do not start child.
            destroy_child_if_valid();
        } else {
            child_env_.cancel = child_cancel_.token();
            child_env_.engine_sched = &launch_sched_;
            auto h = std::exchange(child_h_, {});
            h.promise().set_env(&child_env_);
            h.promise().bind_group_child(
                ::sluice::cxx::coro::detail::GroupChildHook{&Self::on_child_done, this});

            remaining_.fetch_add(1u, std::memory_order_acq_rel);
            const slc_priority_t raw_prio = ::sluice::cxx::to_raw_priority(
                launch_sched_.priority,
                launch_sched_.flags | ::sluice::cxx::PriorityFlags::scoped_slot);
            const slc_lane_class_t raw_cls =
                static_cast<slc_lane_class_t>(launch_sched_.lane_class);
            const slc_err_t post_rc = slc_engine_post_node(
                launch_sched_.engine,
                launch_node_.raw(),
                raw_prio,
                raw_cls,
                &detail::resume_coro_trampoline,
                h.address(),
                nullptr);
            if (post_rc < 0) {
                h.destroy();
                uint8_t expected = kRaceNone;
                if (winner_.compare_exchange_strong(
                        expected, kRaceCancelled,
                        std::memory_order_acq_rel, std::memory_order_acquire)) {
                    fail_ec_ = post_rc;
                }
                cancel_timer_once();
                (void)remaining_.fetch_sub(1u, std::memory_order_acq_rel);
            }
        }

        // Step 4: Drop Initiator unit.
        const uint32_t prev = remaining_.fetch_sub(1u, std::memory_order_acq_rel);
        if (prev == 1u) {
            parent_link_.unregister();
            env_link_.unregister();
            suspend_entered_ = false;
            target_.release_guard();
            return false;
        }
        // Suspended: NEVER touch `this` after returning true.
        return true;
    }

    [[nodiscard]] ResultT await_resume() noexcept {
        parent_link_.unregister();
        env_link_.unregister();
        suspend_entered_ = false;

        const uint8_t w = winner_.load(std::memory_order_acquire);
        if (w == kRaceFirst) {
            if constexpr (std::is_void_v<T>) {
                return ::sluice::cxx::Status::ok();
            } else if constexpr (::sluice::cxx::coro::detail::is_sluice_error_expected_v<T>) {
                return result_slot_.take();
            } else {
                return ResultT(::sluice::cxx::in_place, result_slot_.take());
            }
        }
        if (w == kRaceSecond) {
            if constexpr (std::is_void_v<T>) {
                return ::sluice::cxx::Status(::sluice::cxx::Error::timeout);
            } else {
                return ResultT(::sluice::cxx::unexpect, ::sluice::cxx::Error::timeout);
            }
        }
        const ::sluice::cxx::Error err = ::sluice::cxx::from_raw_error(
            fail_ec_ != SLC_OK ? fail_ec_ : SLC_ERR_CANCELLED);
        if constexpr (std::is_void_v<T>) {
            return ::sluice::cxx::Status(err);
        } else {
            return ResultT(::sluice::cxx::unexpect, err);
        }
    }

private:
    void destroy_child_if_valid() noexcept {
        if (child_h_ != nullptr) {
            std::exchange(child_h_, {}).destroy();
        }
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

    void on_ambient_cancel(::sluice::cxx::Error reason) noexcept {
        uint8_t expected = kRaceNone;
        if (winner_.compare_exchange_strong(
                expected, kRaceCancelled,
                std::memory_order_acq_rel, std::memory_order_acquire)) {
            fail_ec_ = ::sluice::cxx::to_raw(reason);
        }
        (void)child_cancel_.request_cancel(reason);
        cancel_timer_once();
    }

    static void on_parent_cancel(void* raw) noexcept {
        auto* self = static_cast<Self*>(raw);
        self->on_ambient_cancel(self->parent_cancel_.reason());
    }

    static void on_env_cancel(void* raw) noexcept {
        auto* self = static_cast<Self*>(raw);
        self->on_ambient_cancel(self->env_cancel_.reason());
    }

    static void on_timer_cb(void* raw, slc_err_t ec) noexcept {
        auto* self = static_cast<Self*>(raw);
        // C-1 guard: claim timer_cancel_claimed_ BEFORE winner CAS / child cancel.
        (void)self->timer_cancel_claimed_.exchange(1u, std::memory_order_acq_rel);
        uint8_t expected = kRaceNone;
        if (self->winner_.compare_exchange_strong(
                expected,
                (ec == SLC_OK) ? kRaceSecond : kRaceCancelled,
                std::memory_order_acq_rel,
                std::memory_order_acquire)) {
            if (ec != SLC_OK) {
                self->fail_ec_ = ec;
            }
            (void)self->child_cancel_.request_cancel(
                (ec == SLC_OK) ? ::sluice::cxx::Error::timeout
                               : ::sluice::cxx::from_raw_error(ec));
        }
        self->release_unit_and_maybe_resume();
    }

    static std::coroutine_handle<> on_child_done(void* raw,
                                                 std::coroutine_handle<> self_erased) noexcept {
        using TaskHandleT = typename ::sluice::cxx::coro::Task<T>::handle_type;
        auto* self = static_cast<Self*>(raw);
        TaskHandleT h = TaskHandleT::from_address(self_erased.address());

        if constexpr (std::is_void_v<T>) {
            h.destroy();
            uint8_t expected = kRaceNone;
            if (self->winner_.compare_exchange_strong(
                    expected, kRaceFirst,
                    std::memory_order_acq_rel, std::memory_order_acquire)) {
                self->cancel_timer_once();
            }
        } else {
            T val = h.promise().take_result();
            h.destroy();
            uint8_t expected = kRaceNone;
            if (self->winner_.compare_exchange_strong(
                    expected, kRaceFirst,
                    std::memory_order_acq_rel, std::memory_order_acquire)) {
                self->result_slot_.emplace(std::move(val));
                self->cancel_timer_once();
            }
        }

        self->release_unit_and_maybe_resume();
        return std::noop_coroutine();
    }

    using SlotT = std::conditional_t<std::is_void_v<T>, uint8_t, T>;

    ::sluice::cxx::coro::Task<T>              task_{};
    typename ::sluice::cxx::coro::Task<T>::handle_type child_h_{};
    ExtTimerBackendHolder<Backend>            backend_;
    uint64_t                                  timeout_ms_ = 0u;
    TargetState                               target_;
    ::sluice::cxx::coro::EngineScheduler      launch_sched_{};
    bool                                      has_launch_sched_ = false;
    ::sluice::cxx::coro::CoroEnv              fallback_env_{};
    ::sluice::cxx::coro::CoroEnv              child_env_{};
    ::sluice::cxx::coro::CancelToken          parent_cancel_{};
    ::sluice::cxx::coro::CancelToken          env_cancel_{};
    ::sluice::cxx::coro::CancelSource         child_cancel_{};
    ::sluice::cxx::coro::CancelCallbackNode   parent_link_{};
    ::sluice::cxx::coro::CancelCallbackNode   env_link_{};
    ::sluice::cxx::TaskNode                   launch_node_{};
    StorageT                                  timer_storage_{};
    HandleT                                   timer_handle_{};
    SlotStorage<SlotT>                        result_slot_{};
    std::coroutine_handle<>                   coro_{};
    std::atomic<uint8_t>                      winner_{kRaceNone};
    std::atomic<uint8_t>                      timer_cancel_claimed_{0u};
    std::atomic<uint32_t>                     remaining_{0u};
    slc_err_t                                 fail_ec_ = SLC_OK;
    bool                                      suspend_entered_ = false;
};

// ============================================================================
// WhenAny2Awaiter: Zero-alloc 2-task race with loser cancel & dual quiesce
// ============================================================================

template <typename ResumeTarget, typename T1, typename T2>
class [[nodiscard]] WhenAny2Awaiter : public ::sluice::cxx::coro::detail::EnvAwareTag {
    using Self = WhenAny2Awaiter<ResumeTarget, T1, T2>;
    using TargetState = ChannelTargetState<Self, ResumeTarget>;
    using Out1 = CombinatorTaskOutcomeT<T1>;
    using Out2 = CombinatorTaskOutcomeT<T2>;
    using ResultT = SelectResult<Out1, Out2>;

    static_assert(std::is_void_v<T1> ||
                      (std::is_nothrow_move_constructible_v<T1> &&
                       std::is_nothrow_destructible_v<T1> &&
                       alignof(std::conditional_t<std::is_void_v<T1>, char, T1>) <=
                           ::sluice::cxx::coro::kMaxFrameAlignment),
                  "when_any requires void or nothrow movable/destructible T1 (align <= 64B)");
    static_assert(std::is_void_v<T2> ||
                      (std::is_nothrow_move_constructible_v<T2> &&
                       std::is_nothrow_destructible_v<T2> &&
                       alignof(std::conditional_t<std::is_void_v<T2>, char, T2>) <=
                           ::sluice::cxx::coro::kMaxFrameAlignment),
                  "when_any requires void or nothrow movable/destructible T2 (align <= 64B)");

    friend struct ChannelTargetState<Self, ResumeTarget>;

public:
    WhenAny2Awaiter(::sluice::cxx::coro::Task<T1>&& a,
                    ::sluice::cxx::coro::Task<T2>&& b,
                    ResumeTarget target,
                    ::sluice::cxx::coro::EngineScheduler explicit_launch,
                    bool has_explicit_launch,
                    ::sluice::cxx::coro::CancelToken parent_cancel) noexcept
        : task_a_(std::move(a)),
          task_b_(std::move(b)),
          target_(target),
          launch_sched_(explicit_launch),
          has_launch_sched_(has_explicit_launch),
          parent_cancel_(parent_cancel) {}

    WhenAny2Awaiter(const WhenAny2Awaiter&) = delete;
    WhenAny2Awaiter& operator=(const WhenAny2Awaiter&) = delete;
    WhenAny2Awaiter(WhenAny2Awaiter&&) = delete;
    WhenAny2Awaiter& operator=(WhenAny2Awaiter&&) = delete;

    ~WhenAny2Awaiter() noexcept {
        if (suspend_entered_ && remaining_.load(std::memory_order_acquire) != 0u) {
            ::sluice::cxx::detail::fatal_dtor_error(
                "coro_ext::WhenAny2Awaiter", ::sluice::cxx::Error::busy);
        }
        parent_link_.unregister();
        env_link_.unregister();
    }

    void bind_parent_env(const ::sluice::cxx::coro::CoroEnv* env) noexcept {
        if (env != nullptr) {
            env_a_ = *env;
            env_b_ = *env;
            if (env->cancel.valid()) {
                env_cancel_ = env->cancel;
            }
            if (!has_launch_sched_ && env->engine_sched != nullptr && env->engine_sched->valid()) {
                launch_sched_ = *env->engine_sched;
                has_launch_sched_ = true;
            }
            target_.bind_env(env);
        }
    }

    [[nodiscard]] bool await_ready() noexcept {
        const bool oom_a = ::sluice::cxx::coro::detail::TaskAccess::alloc_failed(task_a_);
        const bool oom_b = ::sluice::cxx::coro::detail::TaskAccess::alloc_failed(task_b_);
        h_a_ = ::sluice::cxx::coro::detail::TaskAccess::release_handle(task_a_);
        h_b_ = ::sluice::cxx::coro::detail::TaskAccess::release_handle(task_b_);

        if (oom_a || oom_b) {
            destroy_unlaunched();
            fail_ec_ = SLC_ERR_NO_MEM;
            winner_.store(kRaceCancelled, std::memory_order_relaxed);
            return true;
        }
        if (h_a_ == nullptr || h_b_ == nullptr) {
            destroy_unlaunched();
            fail_ec_ = SLC_ERR_INVALID_ARG;
            winner_.store(kRaceCancelled, std::memory_order_relaxed);
            return true;
        }
        if (!has_launch_sched_ || !launch_sched_.valid()) {
            destroy_unlaunched();
            fail_ec_ = SLC_ERR_INVALID_ARG;
            winner_.store(kRaceCancelled, std::memory_order_relaxed);
            return true;
        }
        if (parent_cancel_.valid() && parent_cancel_.is_cancelled()) {
            destroy_unlaunched();
            fail_ec_ = ::sluice::cxx::to_raw(parent_cancel_.reason());
            winner_.store(kRaceCancelled, std::memory_order_relaxed);
            return true;
        }
        if (env_cancel_.valid() && env_cancel_.is_cancelled()) {
            destroy_unlaunched();
            fail_ec_ = ::sluice::cxx::to_raw(env_cancel_.reason());
            winner_.store(kRaceCancelled, std::memory_order_relaxed);
            return true;
        }

        slc_err_t guard_ec = SLC_OK;
        if (!target_.acquire_ready_guard(guard_ec)) {
            destroy_unlaunched();
            fail_ec_ = guard_ec;
            winner_.store(kRaceCancelled, std::memory_order_relaxed);
            return true;
        }
        if (!target_.target_valid()) {
            target_.release_guard();
            destroy_unlaunched();
            fail_ec_ = SLC_ERR_INVALID_ARG;
            winner_.store(kRaceCancelled, std::memory_order_relaxed);
            return true;
        }
        return false;
    }

    [[nodiscard]] bool await_suspend(std::coroutine_handle<> caller) noexcept {
        const slc_err_t g_ec = target_.begin_suspend_guard();
        if (g_ec != SLC_OK) {
            target_.release_guard();
            destroy_unlaunched();
            fail_ec_ = g_ec;
            winner_.store(kRaceCancelled, std::memory_order_relaxed);
            return false;
        }

        coro_ = caller;
        winner_.store(kRaceNone, std::memory_order_relaxed);
        remaining_.store(1u, std::memory_order_release); // Initiator unit
        suspend_entered_ = true;

        // Register ambient cancellation before launching children.
        if (parent_cancel_.valid()) {
            if (!parent_link_.try_register(parent_cancel_, &Self::on_parent_cancel, this)) {
                on_ambient_cancel(parent_cancel_.reason());
            }
        }
        if (env_cancel_.valid()) {
            if (!env_link_.try_register(env_cancel_, &Self::on_env_cancel, this)) {
                on_ambient_cancel(env_cancel_.reason());
            }
        }

        const slc_priority_t raw_prio = ::sluice::cxx::to_raw_priority(
            launch_sched_.priority,
            launch_sched_.flags | ::sluice::cxx::PriorityFlags::scoped_slot);
        const slc_lane_class_t raw_cls =
            static_cast<slc_lane_class_t>(launch_sched_.lane_class);

        // Launch branch A
        if (winner_.load(std::memory_order_acquire) != kRaceNone) {
            if (h_a_ != nullptr) {
                std::exchange(h_a_, {}).destroy();
            }
        } else {
            env_a_.cancel = cancel_a_.token();
            env_a_.engine_sched = &launch_sched_;
            auto ha = std::exchange(h_a_, {});
            ha.promise().set_env(&env_a_);
            ha.promise().bind_group_child(
                ::sluice::cxx::coro::detail::GroupChildHook{&Self::on_a_done, this});

            remaining_.fetch_add(1u, std::memory_order_acq_rel);
            const slc_err_t rc = slc_engine_post_node(
                launch_sched_.engine,
                launch_node_a_.raw(),
                raw_prio,
                raw_cls,
                &detail::resume_coro_trampoline,
                ha.address(),
                nullptr);
            if (rc < 0) {
                ha.destroy();
                uint8_t expected = kRaceNone;
                if (winner_.compare_exchange_strong(
                        expected, kRaceCancelled,
                        std::memory_order_acq_rel, std::memory_order_acquire)) {
                    fail_ec_ = rc;
                }
                (void)cancel_b_.request_cancel(::sluice::cxx::Error::cancelled);
                (void)remaining_.fetch_sub(1u, std::memory_order_acq_rel);
            }
        }

        // Launch branch B
        if (winner_.load(std::memory_order_acquire) != kRaceNone) {
            if (h_b_ != nullptr) {
                std::exchange(h_b_, {}).destroy();
            }
        } else {
            env_b_.cancel = cancel_b_.token();
            env_b_.engine_sched = &launch_sched_;
            auto hb = std::exchange(h_b_, {});
            hb.promise().set_env(&env_b_);
            hb.promise().bind_group_child(
                ::sluice::cxx::coro::detail::GroupChildHook{&Self::on_b_done, this});

            remaining_.fetch_add(1u, std::memory_order_acq_rel);
            const slc_err_t rc = slc_engine_post_node(
                launch_sched_.engine,
                launch_node_b_.raw(),
                raw_prio,
                raw_cls,
                &detail::resume_coro_trampoline,
                hb.address(),
                nullptr);
            if (rc < 0) {
                hb.destroy();
                uint8_t expected = kRaceNone;
                if (winner_.compare_exchange_strong(
                        expected, kRaceCancelled,
                        std::memory_order_acq_rel, std::memory_order_acquire)) {
                    fail_ec_ = rc;
                }
                (void)cancel_a_.request_cancel(::sluice::cxx::Error::cancelled);
                (void)remaining_.fetch_sub(1u, std::memory_order_acq_rel);
            }
        }

        // Drop Initiator unit.
        const uint32_t prev = remaining_.fetch_sub(1u, std::memory_order_acq_rel);
        if (prev == 1u) {
            parent_link_.unregister();
            env_link_.unregister();
            suspend_entered_ = false;
            target_.release_guard();
            return false;
        }
        return true;
    }

    [[nodiscard]] ResultT await_resume() noexcept {
        parent_link_.unregister();
        env_link_.unregister();
        suspend_entered_ = false;

        ResultT out{};
        const uint8_t w = winner_.load(std::memory_order_acquire);
        if (w == kRaceFirst) {
            SelectResultAccess::emplace_result<0u>(out, slot_a_.take());
            return out;
        }
        if (w == kRaceSecond) {
            SelectResultAccess::emplace_result<1u>(out, slot_b_.take());
            return out;
        }
        SelectResultAccess::set_error(out, fail_ec_ != SLC_OK ? fail_ec_ : SLC_ERR_CANCELLED);
        return out;
    }

private:
    void destroy_unlaunched() noexcept {
        if (h_a_ != nullptr) {
            std::exchange(h_a_, {}).destroy();
        }
        if (h_b_ != nullptr) {
            std::exchange(h_b_, {}).destroy();
        }
    }

    void release_unit_and_maybe_resume() noexcept {
        const uint32_t prev = remaining_.fetch_sub(1u, std::memory_order_acq_rel);
        if (prev == 1u) {
            target_.dispatch_resume(this, coro_);
        }
    }

    void on_ambient_cancel(::sluice::cxx::Error reason) noexcept {
        uint8_t expected = kRaceNone;
        if (winner_.compare_exchange_strong(
                expected, kRaceCancelled,
                std::memory_order_acq_rel, std::memory_order_acquire)) {
            fail_ec_ = ::sluice::cxx::to_raw(reason);
        }
        (void)cancel_a_.request_cancel(reason);
        (void)cancel_b_.request_cancel(reason);
    }

    static void on_parent_cancel(void* raw) noexcept {
        auto* self = static_cast<Self*>(raw);
        self->on_ambient_cancel(self->parent_cancel_.reason());
    }

    static void on_env_cancel(void* raw) noexcept {
        auto* self = static_cast<Self*>(raw);
        self->on_ambient_cancel(self->env_cancel_.reason());
    }

    static std::coroutine_handle<> on_a_done(void* raw,
                                             std::coroutine_handle<> self_erased) noexcept {
        using HandleA = typename ::sluice::cxx::coro::Task<T1>::handle_type;
        auto* self = static_cast<Self*>(raw);
        HandleA h = HandleA::from_address(self_erased.address());

        if constexpr (std::is_void_v<T1>) {
            h.destroy();
            uint8_t expected = kRaceNone;
            if (self->winner_.compare_exchange_strong(
                    expected, kRaceFirst,
                    std::memory_order_acq_rel, std::memory_order_acquire)) {
                self->slot_a_.emplace(::sluice::cxx::Status::ok());
                (void)self->cancel_b_.request_cancel(::sluice::cxx::Error::cancelled);
            }
        } else {
            T1 val = h.promise().take_result();
            h.destroy();
            uint8_t expected = kRaceNone;
            if (self->winner_.compare_exchange_strong(
                    expected, kRaceFirst,
                    std::memory_order_acq_rel, std::memory_order_acquire)) {
                self->slot_a_.emplace(std::move(val));
                (void)self->cancel_b_.request_cancel(::sluice::cxx::Error::cancelled);
            }
        }

        self->release_unit_and_maybe_resume();
        return std::noop_coroutine();
    }

    static std::coroutine_handle<> on_b_done(void* raw,
                                             std::coroutine_handle<> self_erased) noexcept {
        using HandleB = typename ::sluice::cxx::coro::Task<T2>::handle_type;
        auto* self = static_cast<Self*>(raw);
        HandleB h = HandleB::from_address(self_erased.address());

        if constexpr (std::is_void_v<T2>) {
            h.destroy();
            uint8_t expected = kRaceNone;
            if (self->winner_.compare_exchange_strong(
                    expected, kRaceSecond,
                    std::memory_order_acq_rel, std::memory_order_acquire)) {
                self->slot_b_.emplace(::sluice::cxx::Status::ok());
                (void)self->cancel_a_.request_cancel(::sluice::cxx::Error::cancelled);
            }
        } else {
            T2 val = h.promise().take_result();
            h.destroy();
            uint8_t expected = kRaceNone;
            if (self->winner_.compare_exchange_strong(
                    expected, kRaceSecond,
                    std::memory_order_acq_rel, std::memory_order_acquire)) {
                self->slot_b_.emplace(std::move(val));
                (void)self->cancel_a_.request_cancel(::sluice::cxx::Error::cancelled);
            }
        }

        self->release_unit_and_maybe_resume();
        return std::noop_coroutine();
    }

    ::sluice::cxx::coro::Task<T1>                        task_a_{};
    ::sluice::cxx::coro::Task<T2>                        task_b_{};
    typename ::sluice::cxx::coro::Task<T1>::handle_type  h_a_{};
    typename ::sluice::cxx::coro::Task<T2>::handle_type  h_b_{};
    TargetState                                          target_;
    ::sluice::cxx::coro::EngineScheduler                 launch_sched_{};
    bool                                                 has_launch_sched_ = false;
    ::sluice::cxx::coro::CoroEnv                         env_a_{};
    ::sluice::cxx::coro::CoroEnv                         env_b_{};
    ::sluice::cxx::coro::CancelToken                     parent_cancel_{};
    ::sluice::cxx::coro::CancelToken                     env_cancel_{};
    ::sluice::cxx::coro::CancelSource                    cancel_a_{};
    ::sluice::cxx::coro::CancelSource                    cancel_b_{};
    ::sluice::cxx::coro::CancelCallbackNode              parent_link_{};
    ::sluice::cxx::coro::CancelCallbackNode              env_link_{};
    ::sluice::cxx::TaskNode                              launch_node_a_{};
    ::sluice::cxx::TaskNode                              launch_node_b_{};
    SlotStorage<Out1>                                    slot_a_{};
    SlotStorage<Out2>                                    slot_b_{};
    std::coroutine_handle<>                              coro_{};
    std::atomic<uint8_t>                                 winner_{kRaceNone};
    std::atomic<uint32_t>                                remaining_{0u};
    slc_err_t                                            fail_ec_ = SLC_OK;
    bool                                                 suspend_entered_ = false;
};

} // namespace detail

// ============================================================================
// Public Combinator Entry Points: with_timeout & when_any
// ============================================================================

#if SLUICE_CXX_HAS_V17_TIMER
template <typename T>
[[nodiscard]] inline detail::TimeoutAwaiter<::sluice::cxx::EngineRef, EnvResumeTarget, T>
with_timeout(::sluice::cxx::coro::Task<T>&& task,
             ::sluice::cxx::EngineRef eng,
             uint64_t timeout_ms,
             ::sluice::cxx::coro::CancelToken parent_cancel = {}) noexcept {
    return detail::TimeoutAwaiter<::sluice::cxx::EngineRef, EnvResumeTarget, T>(
        std::move(task),
        detail::ExtTimerBackendHolder<::sluice::cxx::EngineRef>(eng),
        timeout_ms,
        EnvResumeTarget{},
        ::sluice::cxx::coro::EngineScheduler{},
        false,
        parent_cancel);
}

template <typename T>
[[nodiscard]] inline detail::TimeoutAwaiter<::sluice::cxx::EngineRef, EnvResumeTarget, T>
with_timeout(::sluice::cxx::coro::Task<T>&& task,
             ::sluice::cxx::EngineRef eng,
             ::sluice::cxx::coro::DurationMs timeout,
             ::sluice::cxx::coro::CancelToken parent_cancel = {}) noexcept {
    return with_timeout(std::move(task), eng, timeout.ms, parent_cancel);
}

template <typename T>
[[nodiscard]] inline detail::TimeoutAwaiter<
    ::sluice::cxx::EngineRef, ::sluice::cxx::coro::CoroCqDispatcher*, T>
with_timeout(::sluice::cxx::coro::Task<T>&& task,
             ::sluice::cxx::coro::CoroCqDispatcher& disp,
             uint64_t timeout_ms,
             ::sluice::cxx::coro::CancelToken parent_cancel = {}) noexcept {
    return detail::TimeoutAwaiter<
        ::sluice::cxx::EngineRef, ::sluice::cxx::coro::CoroCqDispatcher*, T>(
        std::move(task),
        detail::ExtTimerBackendHolder<::sluice::cxx::EngineRef>(::sluice::cxx::EngineRef{}),
        timeout_ms,
        &disp,
        ::sluice::cxx::coro::EngineScheduler{},
        false,
        parent_cancel);
}

template <typename T>
[[nodiscard]] inline detail::TimeoutAwaiter<
    ::sluice::cxx::EngineRef, ::sluice::cxx::coro::CoroCqDispatcher*, T>
with_timeout(::sluice::cxx::coro::Task<T>&& task,
             ::sluice::cxx::coro::CoroCqDispatcher& disp,
             ::sluice::cxx::coro::DurationMs timeout,
             ::sluice::cxx::coro::CancelToken parent_cancel = {}) noexcept {
    return with_timeout(std::move(task), disp, timeout.ms, parent_cancel);
}

template <typename T>
[[nodiscard]] inline detail::TimeoutAwaiter<
    ::sluice::cxx::EngineRef, ::sluice::cxx::coro::CoroCqDispatcher*, T>
with_timeout(::sluice::cxx::coro::Task<T>&& task,
             ::sluice::cxx::coro::CoroCqDispatcher& disp,
             ::sluice::cxx::EngineRef eng,
             uint64_t timeout_ms,
             ::sluice::cxx::coro::CancelToken parent_cancel = {}) noexcept {
    return detail::TimeoutAwaiter<
        ::sluice::cxx::EngineRef, ::sluice::cxx::coro::CoroCqDispatcher*, T>(
        std::move(task),
        detail::ExtTimerBackendHolder<::sluice::cxx::EngineRef>(eng),
        timeout_ms,
        &disp,
        ::sluice::cxx::coro::EngineScheduler{eng.native_handle()},
        eng.valid(),
        parent_cancel);
}

template <typename T>
[[nodiscard]] inline detail::TimeoutAwaiter<
    ::sluice::cxx::EngineRef, ::sluice::cxx::coro::EngineScheduler, T>
with_timeout(::sluice::cxx::coro::Task<T>&& task,
             ::sluice::cxx::coro::EngineScheduler sched,
             uint64_t timeout_ms,
             ::sluice::cxx::coro::CancelToken parent_cancel = {}) noexcept {
    return detail::TimeoutAwaiter<
        ::sluice::cxx::EngineRef, ::sluice::cxx::coro::EngineScheduler, T>(
        std::move(task),
        detail::ExtTimerBackendHolder<::sluice::cxx::EngineRef>(
            ::sluice::cxx::EngineRef::from_native(sched.engine)),
        timeout_ms,
        sched,
        sched,
        sched.valid(),
        parent_cancel);
}
#endif // SLUICE_CXX_HAS_V17_TIMER

template <typename T1, typename T2>
[[nodiscard]] inline detail::WhenAny2Awaiter<EnvResumeTarget, T1, T2>
when_any(::sluice::cxx::coro::Task<T1>&& a,
         ::sluice::cxx::coro::Task<T2>&& b,
         ::sluice::cxx::coro::CancelToken parent_cancel = {}) noexcept {
    return detail::WhenAny2Awaiter<EnvResumeTarget, T1, T2>(
        std::move(a),
        std::move(b),
        EnvResumeTarget{},
        ::sluice::cxx::coro::EngineScheduler{},
        false,
        parent_cancel);
}

template <typename T1, typename T2>
[[nodiscard]] inline detail::WhenAny2Awaiter<::sluice::cxx::coro::EngineScheduler, T1, T2>
when_any(::sluice::cxx::coro::Task<T1>&& a,
         ::sluice::cxx::coro::Task<T2>&& b,
         ::sluice::cxx::coro::EngineScheduler sched,
         ::sluice::cxx::coro::CancelToken parent_cancel = {}) noexcept {
    return detail::WhenAny2Awaiter<::sluice::cxx::coro::EngineScheduler, T1, T2>(
        std::move(a),
        std::move(b),
        sched,
        sched,
        sched.valid(),
        parent_cancel);
}

template <typename T1, typename T2>
[[nodiscard]] inline detail::WhenAny2Awaiter<::sluice::cxx::coro::CoroCqDispatcher*, T1, T2>
when_any(::sluice::cxx::coro::Task<T1>&& a,
         ::sluice::cxx::coro::Task<T2>&& b,
         ::sluice::cxx::coro::CoroCqDispatcher& disp,
         ::sluice::cxx::coro::EngineScheduler launch_sched,
         ::sluice::cxx::coro::CancelToken parent_cancel = {}) noexcept {
    return detail::WhenAny2Awaiter<::sluice::cxx::coro::CoroCqDispatcher*, T1, T2>(
        std::move(a),
        std::move(b),
        &disp,
        launch_sched,
        launch_sched.valid(),
        parent_cancel);
}

} // namespace coro_ext
} // namespace sluice

#endif // SLUICE_CORO_EXT_COMBINATORS_HPP
