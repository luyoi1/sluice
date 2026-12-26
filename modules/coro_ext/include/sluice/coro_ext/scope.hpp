#ifndef SLUICE_CORO_EXT_SCOPE_HPP
#define SLUICE_CORO_EXT_SCOPE_HPP

#include <atomic>
#include <cassert>
#include <coroutine>
#include <cstddef>
#include <cstdint>
#include <type_traits>
#include <utility>

#include <sluice/coro_ext/detail.hpp>
#include <sluice/cxx/coro.hpp>

// Self-contained opt-in USDT probe for AsyncScope cancellation cascade
// (0 cross-module deps, 0 writable globals, 0 semaphores, include-order independent).
#if defined(SLUICE_ENABLE_USDT) && (SLUICE_ENABLE_USDT) && defined(__linux__) && defined(__has_include)
#  if __has_include(<sys/sdt.h>)
#    include <sys/sdt.h>
#    ifndef SLUICE_CORO_EXT_USDT_ACTIVE
#      define SLUICE_CORO_EXT_USDT_ACTIVE 1
#    endif
#  else
#    ifndef SLUICE_CORO_EXT_USDT_ACTIVE
#      define SLUICE_CORO_EXT_USDT_ACTIVE 0
#    endif
#  endif
#else
#  ifndef SLUICE_CORO_EXT_USDT_ACTIVE
#    define SLUICE_CORO_EXT_USDT_ACTIVE 0
#  endif
#endif

#if SLUICE_CORO_EXT_USDT_ACTIVE
#  ifndef SLUICE_CORO_EXT_USDT_DIAG_PUSH
#    if defined(__clang__)
#      define SLUICE_CORO_EXT_USDT_DIAG_PUSH                                      \
          _Pragma("clang diagnostic push")                                        \
          _Pragma("clang diagnostic ignored \"-Wc++20-extensions\"")              \
          _Pragma("clang diagnostic ignored \"-Wgnu-zero-variadic-macro-arguments\"")
#      define SLUICE_CORO_EXT_USDT_DIAG_POP _Pragma("clang diagnostic pop")
#    else
#      define SLUICE_CORO_EXT_USDT_DIAG_PUSH
#      define SLUICE_CORO_EXT_USDT_DIAG_POP
#    endif
#  endif

#  ifndef SLUICE_CORO_EXT_USDT_SCOPE_CANCEL_CASCADE
#    define SLUICE_CORO_EXT_USDT_SCOPE_CANCEL_CASCADE(active_tasks, reason_code, scope_state) \
        do {                                                                                  \
            SLUICE_CORO_EXT_USDT_DIAG_PUSH                                                    \
            STAP_PROBE3(sluice_coro_ext, scope_cancel_cascade,                                \
                (static_cast<std::uint64_t>(active_tasks)),                                   \
                (static_cast<std::int32_t>(reason_code)),                                     \
                (static_cast<std::uint64_t>(scope_state)));                                   \
            SLUICE_CORO_EXT_USDT_DIAG_POP                                                     \
        } while (0)
#  endif
#else
#  ifndef SLUICE_CORO_EXT_USDT_SCOPE_CANCEL_CASCADE
#    define SLUICE_CORO_EXT_USDT_SCOPE_CANCEL_CASCADE(active_tasks, reason_code, scope_state) \
        do {                                                                                  \
            (void)(static_cast<std::uint64_t>(active_tasks));                                 \
            (void)(static_cast<std::int32_t>(reason_code));                                   \
            (void)(static_cast<std::uint64_t>(scope_state));                                  \
        } while (0)
#  endif
#endif // SLUICE_CORO_EXT_USDT_ACTIVE

namespace sluice {
namespace coro_ext {

// ============================================================================
// AsyncScope: Zero-Allocation Structured Coroutine Scope (P3149 Nursery)
// ============================================================================
//
// Single 64-bit atomic state word:
//   bits [0..61] : active_count (number of live spawned children)
//   bit  62      : kJoiningBit  (a joiner has published joiner_ and is awaiting drain)
//   bit  63      : kClosedBit   (no new spawn() accepted)
//
// Design invariants:
//   1. Zero heap allocation, zero std::mutex, zero hidden background threads.
//   2. Child frames are destroyed via GroupChildDestroyTrampoline strictly BEFORE
//      decrementing active_count, so every child frame is returned to its
//      CoroFrameArena before co_await scope.join() resumes the caller.
//   3. The last exiting child (fetch_sub(1) observes prev_count == 1 && kJoiningBit)
//      wakes the joiner via EnvResumeTarget / EngineScheduler / CoroCqDispatcher
//      (never synchronous inline resume on a child's stack, honoring P2583R3).
//   4. Destroying AsyncScope with active_count != 0 triggers fatal_dtor_error.

class AsyncScope {
    static constexpr uint64_t kCountMask  = (uint64_t{1u} << 62u) - 1u;
    static constexpr uint64_t kJoiningBit = uint64_t{1u} << 62u;
    static constexpr uint64_t kClosedBit  = uint64_t{1u} << 63u;

    struct JoinerBase {
        using DispatchFn = void (*)(JoinerBase* self) noexcept;
        DispatchFn dispatch_fn = nullptr;
        void*      owner = nullptr;
    };

public:
    explicit AsyncScope(::sluice::cxx::coro::CancelToken parent_cancel = {}) noexcept
        : parent_cancel_(parent_cancel) {
        init_common();
    }

    explicit AsyncScope(::sluice::cxx::coro::EngineScheduler sched,
                        ::sluice::cxx::coro::CancelToken parent_cancel = {}) noexcept
        : parent_cancel_(parent_cancel),
          engine_sched_(sched),
          has_sched_(sched.valid()) {
        init_common();
    }

    AsyncScope(::sluice::cxx::coro::CoroCqDispatcher& cq_disp,
               ::sluice::cxx::coro::EngineScheduler launch_sched,
               ::sluice::cxx::coro::CancelToken parent_cancel = {}) noexcept
        : parent_cancel_(parent_cancel),
          engine_sched_(launch_sched),
          cq_disp_(&cq_disp),
          has_sched_(launch_sched.valid()),
          has_cq_(true) {
        init_common();
    }

    AsyncScope(const AsyncScope&) = delete;
    AsyncScope& operator=(const AsyncScope&) = delete;
    AsyncScope(AsyncScope&&) = delete;
    AsyncScope& operator=(AsyncScope&&) = delete;

    ~AsyncScope() noexcept {
        const uint64_t live = state_.load(std::memory_order_acquire) & kCountMask;
        if (live != 0u) {
            ::sluice::cxx::detail::fatal_dtor_error("AsyncScope", ::sluice::cxx::Error::busy);
        }
        parent_cancel_reg_.unregister();
    }

    [[nodiscard]] ::sluice::cxx::coro::CancelToken token() noexcept {
        return cancel_source_.token();
    }

    [[nodiscard]] uint64_t active_count() const noexcept {
        return state_.load(std::memory_order_acquire) & kCountMask;
    }

    [[nodiscard]] bool is_closed() const noexcept {
        return (state_.load(std::memory_order_acquire) & kClosedBit) != 0u;
    }

    [[nodiscard]] bool is_stop_requested() const noexcept {
        return cancel_source_.is_cancelled();
    }

    bool request_stop(::sluice::cxx::Error reason = ::sluice::cxx::Error::cancelled) noexcept {
        const bool first = cancel_source_.request_cancel(reason);
        if (first) {
            const uint64_t st = state_.load(std::memory_order_acquire);
            SLUICE_CORO_EXT_USDT_SCOPE_CANCEL_CASCADE(
                st & kCountMask,
                static_cast<std::int32_t>(::sluice::cxx::to_raw(reason)),
                st);
        }
        return first;
    }

    void close() noexcept {
        (void)state_.fetch_or(kClosedBit, std::memory_order_acq_rel);
    }

    // Spawns a child Task<void> into this scope with zero heap allocation.
    // The child runs eagerly up to its first suspension point (or completion),
    // and its frame is automatically destroyed on completion via
    // GroupChildDestroyTrampoline before active_count is decremented.
    [[nodiscard]] ::sluice::cxx::Status spawn(::sluice::cxx::coro::Task<void>&& child) noexcept {
        const bool oom = ::sluice::cxx::coro::detail::TaskAccess::alloc_failed(child);
        auto child_h = ::sluice::cxx::coro::detail::TaskAccess::release_handle(child);
        if (oom) {
            if (child_h != nullptr) {
                child_h.destroy();
            }
            return ::sluice::cxx::Error::no_mem;
        }
        if (child_h == nullptr) {
            return ::sluice::cxx::Error::invalid_arg;
        }

        // Atomically reserve an active slot if scope is still open.
        uint64_t cur = state_.load(std::memory_order_acquire);
        for (;;) {
            if ((cur & (kClosedBit | kJoiningBit)) != 0u) {
                child_h.destroy();
                return ::sluice::cxx::Error::engine_closing;
            }
            if ((cur & kCountMask) >= kCountMask) {
                child_h.destroy();
                return ::sluice::cxx::Error::overloaded;
            }
            if (state_.compare_exchange_weak(
                    cur, cur + 1u, std::memory_order_acq_rel, std::memory_order_acquire)) {
                break;
            }
        }

        child_h.promise().set_env(&child_env_);
        child_h.promise().bind_group_child(
            ::sluice::cxx::coro::detail::GroupChildHook{&AsyncScope::on_child_done, this});
        child_h.resume();
        return ::sluice::cxx::Status::ok();
    }

    // Spawns a child Task<void> onto the scope's EngineScheduler using a
    // caller-owned TaskNode (zero heap allocation, asynchronous start).
    [[nodiscard]] ::sluice::cxx::Status spawn_on(::sluice::cxx::TaskNode& launch_node,
                                                 ::sluice::cxx::coro::Task<void>&& child) noexcept {
        const bool oom = ::sluice::cxx::coro::detail::TaskAccess::alloc_failed(child);
        auto child_h = ::sluice::cxx::coro::detail::TaskAccess::release_handle(child);
        if (oom) {
            if (child_h != nullptr) {
                child_h.destroy();
            }
            return ::sluice::cxx::Error::no_mem;
        }
        if (child_h == nullptr) {
            return ::sluice::cxx::Error::invalid_arg;
        }
        if (!has_sched_ || !engine_sched_.valid()) {
            child_h.destroy();
            return ::sluice::cxx::Error::invalid_arg;
        }

        uint64_t cur = state_.load(std::memory_order_acquire);
        for (;;) {
            if ((cur & (kClosedBit | kJoiningBit)) != 0u) {
                child_h.destroy();
                return ::sluice::cxx::Error::engine_closing;
            }
            if ((cur & kCountMask) >= kCountMask) {
                child_h.destroy();
                return ::sluice::cxx::Error::overloaded;
            }
            if (state_.compare_exchange_weak(
                    cur, cur + 1u, std::memory_order_acq_rel, std::memory_order_acquire)) {
                break;
            }
        }

        child_h.promise().set_env(&child_env_);
        child_h.promise().bind_group_child(
            ::sluice::cxx::coro::detail::GroupChildHook{&AsyncScope::on_child_done, this});

        const slc_priority_t raw_prio = ::sluice::cxx::to_raw_priority(
            engine_sched_.priority,
            engine_sched_.flags | ::sluice::cxx::PriorityFlags::scoped_slot);
        const slc_lane_class_t raw_cls =
            static_cast<slc_lane_class_t>(engine_sched_.lane_class);
        const slc_err_t rc = slc_engine_post_node(
            engine_sched_.engine,
            launch_node.raw(),
            raw_prio,
            raw_cls,
            &detail::resume_coro_trampoline,
            child_h.address(),
            nullptr);
        if (rc < 0) {
            child_h.destroy();
            decrement_and_maybe_wake();
            return ::sluice::cxx::from_raw_error(rc);
        }
        return ::sluice::cxx::Status::ok();
    }

    template <typename ResumeTarget>
    class [[nodiscard]] JoinAwaiter : public ::sluice::cxx::coro::detail::EnvAwareTag {
        using Self = JoinAwaiter<ResumeTarget>;
        using TargetState = detail::ChannelTargetState<Self, ResumeTarget>;

        friend struct detail::ChannelTargetState<Self, ResumeTarget>;

    public:
        JoinAwaiter(AsyncScope& scope, ResumeTarget target) noexcept
            : scope_(scope), target_(target) {
            joiner_base_.dispatch_fn = &Self::dispatch_trampoline;
            joiner_base_.owner = this;
            if constexpr (std::is_same_v<ResumeTarget, EnvResumeTarget>) {
                // Fall back to scope's configured target if caller has no CoroEnv.
                if (scope_.has_cq_ && scope_.cq_disp_ != nullptr) {
                    scope_env_.cq_disp = scope_.cq_disp_;
                    if (scope_.has_sched_) {
                        scope_env_.engine_sched = &scope_.engine_sched_;
                    }
                    target_.bind_env(&scope_env_);
                } else if (scope_.has_sched_) {
                    scope_env_.engine_sched = &scope_.engine_sched_;
                    target_.bind_env(&scope_env_);
                }
            }
        }

        JoinAwaiter(const JoinAwaiter&) = delete;
        JoinAwaiter& operator=(const JoinAwaiter&) = delete;
        JoinAwaiter(JoinAwaiter&&) = delete;
        JoinAwaiter& operator=(JoinAwaiter&&) = delete;

        ~JoinAwaiter() noexcept {
            if (suspended_) {
                ::sluice::cxx::detail::fatal_dtor_error(
                    "AsyncScope::JoinAwaiter", ::sluice::cxx::Error::busy);
            }
        }

        void bind_parent_env(const ::sluice::cxx::coro::CoroEnv* env) noexcept {
            if constexpr (std::is_same_v<ResumeTarget, EnvResumeTarget>) {
                if (env != nullptr &&
                    (env->cq_disp != nullptr || env->engine_sched != nullptr)) {
                    target_.bind_env(env);
                }
            } else {
                target_.bind_env(env);
            }
        }

        [[nodiscard]] bool await_ready() noexcept {
            // Only one concurrent join() may claim the joiner slot.
            if (scope_.join_claimed_.exchange(1u, std::memory_order_acq_rel) != 0u) {
                err_ = SLC_ERR_BUSY;
                return true;
            }
            claimed_ = true;

            // Fast path: if active_count == 0, atomically close + mark joining and finish inline.
            uint64_t cur = scope_.state_.load(std::memory_order_acquire);
            while ((cur & kCountMask) == 0u) {
                const uint64_t desired = cur | kClosedBit | kJoiningBit;
                if (scope_.state_.compare_exchange_weak(
                        cur, desired, std::memory_order_acq_rel, std::memory_order_acquire)) {
                    scope_.parent_cancel_reg_.unregister();
                    err_ = SLC_OK;
                    return true;
                }
            }

            // Active children remain; validate resume target before suspending.
            slc_err_t guard_ec = SLC_OK;
            if (!target_.acquire_ready_guard(guard_ec)) {
                scope_.join_claimed_.store(0u, std::memory_order_release);
                claimed_ = false;
                err_ = guard_ec;
                return true;
            }
            if (!target_.target_valid()) {
                target_.release_guard();
                scope_.join_claimed_.store(0u, std::memory_order_release);
                claimed_ = false;
                err_ = SLC_ERR_INVALID_ARG;
                return true;
            }
            return false;
        }

        [[nodiscard]] bool await_suspend(std::coroutine_handle<> caller) noexcept {
            const slc_err_t g_ec = target_.begin_suspend_guard();
            if (g_ec != SLC_OK) {
                target_.release_guard();
                scope_.join_claimed_.store(0u, std::memory_order_release);
                claimed_ = false;
                err_ = g_ec;
                return false;
            }

            coro_ = caller;
            scope_.joiner_ = &joiner_base_;
            suspended_ = true;

            // Publish kClosedBit | kJoiningBit with acq_rel so the last child
            // observing kJoiningBit sees scope_.joiner_ and coro_.
            uint64_t cur = scope_.state_.load(std::memory_order_acquire);
            for (;;) {
                const uint64_t desired = cur | kClosedBit | kJoiningBit;
                if (scope_.state_.compare_exchange_weak(
                        cur, desired, std::memory_order_acq_rel, std::memory_order_acquire)) {
                    break;
                }
            }

            if ((cur & kCountMask) == 0u) {
                // All children finished before kJoiningBit became visible.
                scope_.joiner_ = nullptr;
                suspended_ = false;
                target_.release_guard();
                scope_.parent_cancel_reg_.unregister();
                err_ = SLC_OK;
                return false;
            }

            // Suspended: NEVER touch `this` after returning true.
            return true;
        }

        [[nodiscard]] ::sluice::cxx::Status await_resume() noexcept {
            suspended_ = false;
            if (err_ == SLC_OK) {
                scope_.parent_cancel_reg_.unregister();
                return ::sluice::cxx::Status::ok();
            }
            return ::sluice::cxx::from_raw_error(err_);
        }

    private:
        static void dispatch_trampoline(JoinerBase* base) noexcept {
            auto* self = static_cast<Self*>(base->owner);
            self->target_.dispatch_resume(self, self->coro_);
        }

        JoinerBase                  joiner_base_{};
        AsyncScope&                 scope_;
        TargetState                 target_;
        ::sluice::cxx::coro::CoroEnv scope_env_{};
        std::coroutine_handle<>     coro_{};
        slc_err_t                   err_ = SLC_OK;
        bool                        claimed_ = false;
        bool                        suspended_ = false;
    };

    [[nodiscard]] JoinAwaiter<EnvResumeTarget> join() noexcept {
        return JoinAwaiter<EnvResumeTarget>(*this, EnvResumeTarget{});
    }

    [[nodiscard]] JoinAwaiter<::sluice::cxx::coro::EngineScheduler> join(
        ::sluice::cxx::coro::EngineScheduler sched) noexcept {
        return JoinAwaiter<::sluice::cxx::coro::EngineScheduler>(*this, sched);
    }

    [[nodiscard]] JoinAwaiter<::sluice::cxx::coro::CoroCqDispatcher*> join(
        ::sluice::cxx::coro::CoroCqDispatcher& cq_disp) noexcept {
        return JoinAwaiter<::sluice::cxx::coro::CoroCqDispatcher*>(*this, &cq_disp);
    }

private:
    void init_common() noexcept {
        child_env_.cancel = cancel_source_.token();
        if (has_sched_) {
            child_env_.engine_sched = &engine_sched_;
        }
        if (has_cq_) {
            child_env_.cq_disp = cq_disp_;
        }
        if (parent_cancel_.valid()) {
            if (!parent_cancel_reg_.try_register(
                    parent_cancel_, &AsyncScope::on_parent_cancel, this)) {
                const auto reason = parent_cancel_.reason();
                if (cancel_source_.request_cancel(reason)) {
                    const uint64_t st = state_.load(std::memory_order_acquire);
                    SLUICE_CORO_EXT_USDT_SCOPE_CANCEL_CASCADE(
                        st & kCountMask,
                        static_cast<std::int32_t>(::sluice::cxx::to_raw(reason)),
                        st);
                }
            }
        }
    }

    static void on_parent_cancel(void* ctx) noexcept {
        auto* self = static_cast<AsyncScope*>(ctx);
        const auto reason = self->parent_cancel_.reason();
        if (self->cancel_source_.request_cancel(reason)) {
            const uint64_t st = self->state_.load(std::memory_order_acquire);
            SLUICE_CORO_EXT_USDT_SCOPE_CANCEL_CASCADE(
                st & kCountMask,
                static_cast<std::int32_t>(::sluice::cxx::to_raw(reason)),
                st);
        }
    }

    void decrement_and_maybe_wake() noexcept {
        const uint64_t prev = state_.fetch_sub(1u, std::memory_order_acq_rel);
        const uint64_t prev_count = prev & kCountMask;
        assert(prev_count >= 1u && "AsyncScope active_count underflow");
        if (prev_count == 1u && (prev & kJoiningBit) != 0u) {
            JoinerBase* const j = joiner_;
            assert(j != nullptr && j->dispatch_fn != nullptr);
            j->dispatch_fn(j);
        }
    }

    static std::coroutine_handle<> on_child_done(void* scope_ptr,
                                                 std::coroutine_handle<> self_erased) noexcept {
        auto* scope = static_cast<AsyncScope*>(scope_ptr);
        // Destroy child coroutine frame strictly BEFORE decrementing active_count
        // so its arena slot is freed before join() resumes the caller.
        self_erased.destroy();
        scope->decrement_and_maybe_wake();
        return std::noop_coroutine();
    }

    std::atomic<uint64_t>                  state_{0u};
    std::atomic<uint8_t>                   join_claimed_{0u};
    JoinerBase*                            joiner_ = nullptr;
    ::sluice::cxx::coro::CancelSource      cancel_source_{};
    ::sluice::cxx::coro::CancelCallbackNode parent_cancel_reg_{};
    ::sluice::cxx::coro::CancelToken       parent_cancel_{};
    ::sluice::cxx::coro::EngineScheduler   engine_sched_{};
    ::sluice::cxx::coro::CoroCqDispatcher* cq_disp_ = nullptr;
    ::sluice::cxx::coro::CoroEnv           child_env_{};
    bool                                   has_sched_ = false;
    bool                                   has_cq_ = false;
};

} // namespace coro_ext
} // namespace sluice

#endif // SLUICE_CORO_EXT_SCOPE_HPP
