#ifndef SLUICE_CXX_CORO_EXCEPTIONS_HPP
#define SLUICE_CXX_CORO_EXCEPTIONS_HPP

#if (!defined(__cpp_exceptions) && !defined(__EXCEPTIONS) && !defined(_CPPUNWIND)) || \
    (defined(_HAS_EXCEPTIONS) && (_HAS_EXCEPTIONS == 0))
#  error "<sluice/cxx/coro_exceptions.hpp> requires C++ exceptions to be enabled. " \
         "Remove -fno-exceptions (GCC/Clang) or /EHs-c- /D_HAS_EXCEPTIONS=0 (MSVC), " \
         "or use the exception-free ExpectedTask<T, Error> / StatusTask API in <sluice/cxx/coro.hpp>."
#endif

#if !defined(__cpp_impl_coroutine) || (__cpp_impl_coroutine < 201902L)
#  error "<sluice/cxx/coro_exceptions.hpp> requires C++20 coroutines (-std=c++20 / /std:c++20)."
#endif

#include <sluice/cxx/coro.hpp>
#include <sluice/cxx/exceptions.hpp>

#include <cassert>
#include <coroutine>
#include <exception>
#include <type_traits>
#include <utility>

namespace sluice {
namespace cxx {
namespace coro {

template <typename T = void>
class [[nodiscard]] ThrowingTask;

#if SLUICE_CXX_HAS_CONCEPTS
template <typename Factory>
concept ExpectedAwaiterFactory =
    !std::is_void_v<Factory> &&
    std::is_constructible_v<std::decay_t<Factory>, Factory&&> &&
    requires(Factory&& f) {
        { std::forward<Factory>(f)() } -> Awaiter;
        requires detail::is_sluice_error_expected_v<
            std::decay_t<decltype(std::forward<Factory>(f)().await_resume())>>;
    };
#endif

namespace detail {

template <typename T>
struct ThrowingTaskPromise;

template <typename T>
struct ThrowingTaskAwaiter;

struct ThrowingTaskAccess {
    template <typename T>
    [[nodiscard]] static typename ThrowingTask<T>::handle_type release_handle(
        ThrowingTask<T>& task) noexcept;

    template <typename T>
    [[nodiscard]] static bool alloc_failed(const ThrowingTask<T>& task) noexcept;

    template <typename T>
    [[nodiscard]] static bool take_alloc_failed(ThrowingTask<T>& task) noexcept;

    template <typename T>
    static void set_env_if_valid(ThrowingTask<T>& task, const CoroEnv* env) noexcept;
};

[[noreturn]] inline void throw_sluice_error_with_ctx(Error err, const char* ctx) {
    if (ctx != nullptr && ctx[0] != '\0') {
        throw SluiceError(err, ctx);
    }
    throw SluiceError(err);
}

// --- 1. Immediate-consumption throw_on_error tag & awaiter (B08-R2-01 + B09-R2-01) ---

template <typename ExpT>
struct ThrowOnErrorTag {
    ExpT        exp;
    const char* ctx = nullptr;
};

template <typename ExpT>
class ThrowOnErrorAwaiter {
    using DecayExp = std::decay_t<ExpT>;
    using ValueT   = typename DecayExp::value_type;
    static constexpr bool kIsLvalueBorrow = std::is_lvalue_reference_v<ExpT>;

    using LvalueRefT = std::conditional_t<
        std::is_const_v<std::remove_reference_t<ExpT>>,
        std::add_lvalue_reference_t<std::add_const_t<ValueT>>,
        std::add_lvalue_reference_t<ValueT>>;
    using ResumeRetT = std::conditional_t<
        std::is_void_v<ValueT>,
        void,
        std::conditional_t<kIsLvalueBorrow, LvalueRefT, ValueT>>;

public:
    ThrowOnErrorAwaiter(ExpT&& e, const char* ctx) noexcept(
        std::is_nothrow_constructible_v<ExpT, ExpT&&>)
        : exp_(std::forward<ExpT>(e)), ctx_(ctx) {}

    [[nodiscard]] constexpr bool await_ready() const noexcept { return true; }
    constexpr void await_suspend(std::coroutine_handle<>) const noexcept {}

    [[nodiscard]] ResumeRetT await_resume() {
        if (!exp_.has_value()) {
            throw_sluice_error_with_ctx(exp_.error(), ctx_);
        }
        if constexpr (std::is_void_v<ValueT>) {
            return;
        } else if constexpr (kIsLvalueBorrow) {
            return *exp_;
        } else {
            return std::move(*exp_);
        }
    }

private:
    ExpT        exp_;
    const char* ctx_ = nullptr;
};

// --- 2. Savable owning ExpectedTask<T, Error> adapter (B08-R2-01 + B09-R2-01) ---

template <typename T>
struct OrThrowTaskTag {
    Task<Expected<T, Error>> task;
    const char*              ctx = nullptr;

    OrThrowTaskTag(Task<Expected<T, Error>>&& t, const char* c) noexcept
        : task(std::move(t)), ctx(c) {}
    OrThrowTaskTag(const OrThrowTaskTag&) = delete;
    OrThrowTaskTag& operator=(const OrThrowTaskTag&) = delete;
    OrThrowTaskTag(OrThrowTaskTag&&) noexcept = default;
    OrThrowTaskTag& operator=(OrThrowTaskTag&&) noexcept = default;
};

template <typename T>
class OrThrowTaskAwaiter {
public:
    OrThrowTaskAwaiter(Task<Expected<T, Error>>&& task, const char* ctx) noexcept
        : inner_(std::move(task).operator co_await()), ctx_(ctx) {}

    OrThrowTaskAwaiter(const OrThrowTaskAwaiter&) = delete;
    OrThrowTaskAwaiter& operator=(const OrThrowTaskAwaiter&) = delete;

    [[nodiscard]] bool await_ready() const noexcept { return inner_.await_ready(); }

    [[nodiscard]] std::coroutine_handle<> await_suspend(
        std::coroutine_handle<> caller) noexcept {
        return inner_.await_suspend(caller);
    }

    [[nodiscard]] T await_resume() {
        Expected<T, Error> res = inner_.await_resume();
        if (!res.has_value()) {
            throw_sluice_error_with_ctx(res.error(), ctx_);
        }
        if constexpr (std::is_void_v<T>) {
            return;
        } else {
            return std::move(*res);
        }
    }

private:
    TaskAwaiter<Expected<T, Error>> inner_;
    const char*                     ctx_ = nullptr;
};

// --- 3. Savable in-place pinned-awaiter factory adapter (B08-R2-01 + B09-R2-01) ---

template <typename Factory>
struct OrThrowInPlaceTag {
    Factory     factory;
    const char* ctx = nullptr;
};

template <typename AwaiterT>
class OrThrowInPlaceAwaiter {
    using RawRes = decltype(std::declval<AwaiterT&>().await_resume());
    static_assert(is_sluice_error_expected_v<std::decay_t<RawRes>>,
                  "coro::or_throw_with factory must return an awaiter yielding Expected<T, Error> / Status");
    using ValueT = typename std::decay_t<RawRes>::value_type;

public:
    template <typename Factory>
    OrThrowInPlaceAwaiter(Factory&& f, const char* ctx) noexcept(
        noexcept(std::forward<Factory>(f)()))
        : inner_(std::forward<Factory>(f)()), ctx_(ctx) {}

    OrThrowInPlaceAwaiter(const OrThrowInPlaceAwaiter&) = delete;
    OrThrowInPlaceAwaiter& operator=(const OrThrowInPlaceAwaiter&) = delete;
    OrThrowInPlaceAwaiter(OrThrowInPlaceAwaiter&&) = delete;
    OrThrowInPlaceAwaiter& operator=(OrThrowInPlaceAwaiter&&) = delete;

    [[nodiscard]] decltype(auto) await_ready() noexcept(noexcept(inner_.await_ready())) {
        return inner_.await_ready();
    }

    template <typename Handle>
    [[nodiscard]] decltype(auto) await_suspend(Handle h) noexcept(
        noexcept(inner_.await_suspend(h))) {
        return inner_.await_suspend(h);
    }

    [[nodiscard]] ValueT await_resume() {
        auto res = inner_.await_resume();
        if (!res.has_value()) {
            throw_sluice_error_with_ctx(res.error(), ctx_);
        }
        if constexpr (std::is_void_v<ValueT>) {
            return;
        } else {
            return std::move(*res);
        }
    }

private:
    AwaiterT    inner_;
    const char* ctx_ = nullptr;
};

// Trait to detect non-Task pinned awaiters yielding Expected<U, Error> / Status (for = delete guard).
template <typename A, typename = void>
struct IsNonTaskExpectedAwaiter : std::false_type {};

template <typename T>
struct IsTaskType : std::false_type {};

template <typename T>
struct IsTaskType<Task<T>> : std::true_type {};

template <typename A>
struct IsNonTaskExpectedAwaiter<
    A,
    std::void_t<decltype(std::declval<A&>().await_ready()),
                decltype(std::declval<A&>().await_resume())>>
    : std::bool_constant<
          !IsTaskType<std::decay_t<A>>::value &&
          is_sluice_error_expected_v<std::decay_t<decltype(std::declval<A&>().await_resume())>>> {};

template <typename A>
inline constexpr bool is_non_task_expected_awaiter_v = IsNonTaskExpectedAwaiter<A>::value;

// B09: Unified RAII frame consumer shared by ThrowingTaskAwaiter::await_resume() and all sync_wait() overloads.
template <typename T>
inline T consume_throwing_task_frame(
    typename ThrowingTask<T>::handle_type& handle_ref,
    bool oom) {
    auto h = std::exchange(handle_ref, {});
    ScopedCoroDestroy guard(h);
    if (oom) {
        throw SluiceError(Error::no_mem);
    }
    if (h == nullptr) {
        throw SluiceError(Error::invalid_arg);
    }
    if (h.promise().has_exception()) {
        std::exception_ptr ex = h.promise().take_exception();
        guard.h.destroy();
        guard.h = nullptr;
        std::rethrow_exception(std::move(ex));
    }
    if constexpr (std::is_void_v<T>) {
        guard.h.destroy();
        guard.h = nullptr;
        return;
    } else {
        assert(h.promise().has_result() && "ThrowingTask completed without value or exception");
        T out(h.promise().take_result());
        guard.h.destroy();
        guard.h = nullptr;
        return out;
    }
}

template <typename T>
struct ThrowingTaskPromise : TaskPromiseBase {
    static_assert(alignof(T) <= kMaxFrameAlignment,
                  "ThrowingTask<T> return type alignment exceeds kMaxFrameAlignment (64B)");

    ThrowingTaskPromise() noexcept = default;
    ThrowingTaskPromise(const ThrowingTaskPromise&) = delete;
    ThrowingTaskPromise& operator=(const ThrowingTaskPromise&) = delete;

    ~ThrowingTaskPromise() noexcept {
        if (constructed_) {
            std::launder(reinterpret_cast<T*>(storage_))->~T();
            constructed_ = false;
        }
    }

    [[nodiscard]] ThrowingTask<T> get_return_object() noexcept;
    [[nodiscard]] static ThrowingTask<T> get_return_object_on_allocation_failure() noexcept;

    void unhandled_exception() noexcept {
        exc_ = std::current_exception();
    }

    template <typename V = T,
              std::enable_if_t<std::is_constructible_v<T, V&&>, int> = 0>
    void return_value(V&& v) noexcept(std::is_nothrow_constructible_v<T, V&&>) {
        assert(!constructed_ && "ThrowingTaskPromise::return_value called twice");
        ::new (static_cast<void*>(storage_)) T(std::forward<V>(v));
        constructed_ = true;
    }

    [[nodiscard]] bool has_exception() const noexcept { return exc_ != nullptr; }
    [[nodiscard]] bool has_result() const noexcept { return constructed_; }

    [[nodiscard]] std::exception_ptr take_exception() noexcept {
        return std::exchange(exc_, nullptr);
    }

    [[nodiscard]] T take_result() noexcept(std::is_nothrow_move_constructible_v<T>) {
        assert(constructed_ && "ThrowingTaskPromise::take_result called without result");
        return std::move(*std::launder(reinterpret_cast<T*>(storage_)));
    }

    // F6: Explicitly keep TaskPromiseBase::await_transform(CurrentEnvTag) visible!
    using TaskPromiseBase::await_transform;

    template <typename U>
    [[nodiscard]] ThrowingTaskAwaiter<U> await_transform(ThrowingTask<U>&& child) noexcept;

    template <typename U>
    [[nodiscard]] TaskAwaiter<U> await_transform(Task<U>&& child) noexcept {
        TaskAccess::set_env_if_valid(child, this->env());
        return std::move(child).operator co_await();
    }

    template <typename ExpT>
    [[nodiscard]] ThrowOnErrorAwaiter<ExpT> await_transform(
        ThrowOnErrorTag<ExpT>&& tag) noexcept(std::is_nothrow_constructible_v<ExpT, ExpT&&>) {
        return ThrowOnErrorAwaiter<ExpT>(std::forward<ExpT>(tag.exp), tag.ctx);
    }

    template <typename U>
    [[nodiscard]] OrThrowTaskAwaiter<U> await_transform(OrThrowTaskTag<U>&& tag) noexcept {
        TaskAccess::set_env_if_valid(tag.task, this->env());
        return OrThrowTaskAwaiter<U>(std::move(tag.task), tag.ctx);
    }

    template <typename Factory>
    [[nodiscard]] auto await_transform(OrThrowInPlaceTag<Factory>&& tag) noexcept(
        noexcept(std::move(tag.factory)())) {
        using AwaiterT = decltype(std::move(tag.factory)());
        return OrThrowInPlaceAwaiter<AwaiterT>(std::move(tag.factory), tag.ctx);
    }

    template <typename Factory>
    [[nodiscard]] auto await_transform(OrThrowInPlaceTag<Factory>& tag) noexcept(
        noexcept(tag.factory())) {
        using AwaiterT = decltype(tag.factory());
        return OrThrowInPlaceAwaiter<AwaiterT>(tag.factory, tag.ctx);
    }

    template <typename A,
              std::enable_if_t<
                  !std::is_same_v<std::decay_t<A>, CurrentEnvTag>,
                  int> = 0>
#if SLUICE_CXX_HAS_CONCEPTS
        requires Awaitable<A&&, ThrowingTaskPromise<T>>
#endif
    [[nodiscard]] decltype(auto) await_transform(A&& a) noexcept {
        using D = std::remove_reference_t<A>;
        if constexpr (kNeedsImmovableAwaiterProxy<A&&>) {
            return ImmovableAwaiterProxy<D>{std::addressof(a)};
        } else {
            return std::forward<A>(a);
        }
    }

private:
    std::exception_ptr       exc_{};
    alignas(T) unsigned char storage_[sizeof(T)]{};
    bool                     constructed_ = false;
};

template <>
struct ThrowingTaskPromise<void> : TaskPromiseBase {
    ThrowingTaskPromise() noexcept = default;
    ThrowingTaskPromise(const ThrowingTaskPromise&) = delete;
    ThrowingTaskPromise& operator=(const ThrowingTaskPromise&) = delete;

    [[nodiscard]] ThrowingTask<void> get_return_object() noexcept;
    [[nodiscard]] static ThrowingTask<void> get_return_object_on_allocation_failure() noexcept;

    void unhandled_exception() noexcept {
        exc_ = std::current_exception();
    }

    void return_void() noexcept {}

    [[nodiscard]] bool has_exception() const noexcept { return exc_ != nullptr; }

    [[nodiscard]] std::exception_ptr take_exception() noexcept {
        return std::exchange(exc_, nullptr);
    }

    // F6: Explicitly keep TaskPromiseBase::await_transform(CurrentEnvTag) visible!
    using TaskPromiseBase::await_transform;

    template <typename U>
    [[nodiscard]] ThrowingTaskAwaiter<U> await_transform(ThrowingTask<U>&& child) noexcept;

    template <typename U>
    [[nodiscard]] TaskAwaiter<U> await_transform(Task<U>&& child) noexcept {
        TaskAccess::set_env_if_valid(child, this->env());
        return std::move(child).operator co_await();
    }

    template <typename ExpT>
    [[nodiscard]] ThrowOnErrorAwaiter<ExpT> await_transform(
        ThrowOnErrorTag<ExpT>&& tag) noexcept(std::is_nothrow_constructible_v<ExpT, ExpT&&>) {
        return ThrowOnErrorAwaiter<ExpT>(std::forward<ExpT>(tag.exp), tag.ctx);
    }

    template <typename U>
    [[nodiscard]] OrThrowTaskAwaiter<U> await_transform(OrThrowTaskTag<U>&& tag) noexcept {
        TaskAccess::set_env_if_valid(tag.task, this->env());
        return OrThrowTaskAwaiter<U>(std::move(tag.task), tag.ctx);
    }

    template <typename Factory>
    [[nodiscard]] auto await_transform(OrThrowInPlaceTag<Factory>&& tag) noexcept(
        noexcept(std::move(tag.factory)())) {
        using AwaiterT = decltype(std::move(tag.factory)());
        return OrThrowInPlaceAwaiter<AwaiterT>(std::move(tag.factory), tag.ctx);
    }

    template <typename Factory>
    [[nodiscard]] auto await_transform(OrThrowInPlaceTag<Factory>& tag) noexcept(
        noexcept(tag.factory())) {
        using AwaiterT = decltype(tag.factory());
        return OrThrowInPlaceAwaiter<AwaiterT>(tag.factory, tag.ctx);
    }

    template <typename A,
              std::enable_if_t<
                  !std::is_same_v<std::decay_t<A>, CurrentEnvTag>,
                  int> = 0>
#if SLUICE_CXX_HAS_CONCEPTS
        requires Awaitable<A&&, ThrowingTaskPromise<void>>
#endif
    [[nodiscard]] decltype(auto) await_transform(A&& a) noexcept {
        using D = std::remove_reference_t<A>;
        if constexpr (kNeedsImmovableAwaiterProxy<A&&>) {
            return ImmovableAwaiterProxy<D>{std::addressof(a)};
        } else {
            return std::forward<A>(a);
        }
    }

private:
    std::exception_ptr exc_{};
};

} // namespace detail

template <typename T>
class [[nodiscard]] ThrowingTask {
public:
    using value_type   = T;
    using promise_type = detail::ThrowingTaskPromise<T>;
    using handle_type  = std::coroutine_handle<promise_type>;

    constexpr ThrowingTask() noexcept = default;
    ThrowingTask(const ThrowingTask&) = delete;
    ThrowingTask& operator=(const ThrowingTask&) = delete;

    ThrowingTask(ThrowingTask&& other) noexcept
        : handle_(std::exchange(other.handle_, {})),
          oom_(std::exchange(other.oom_, false)) {}

    ThrowingTask& operator=(ThrowingTask&& other) noexcept {
        if (this != &other) {
            destroy_if_owned("ThrowingTask::operator=");
            handle_ = std::exchange(other.handle_, {});
            oom_ = std::exchange(other.oom_, false);
        }
        return *this;
    }

    ~ThrowingTask() noexcept {
        destroy_if_owned("ThrowingTask");
    }

    [[nodiscard]] bool valid() const noexcept { return handle_ != nullptr; }
    [[nodiscard]] explicit operator bool() const noexcept { return valid(); }
    [[nodiscard]] bool alloc_failed() const noexcept { return oom_; }

    [[nodiscard]] detail::ThrowingTaskAwaiter<T> operator co_await() && noexcept;
    auto operator co_await() & = delete;
    auto operator co_await() const& = delete;

private:
    friend struct detail::ThrowingTaskPromise<T>;
    friend struct detail::ThrowingTaskAccess;

    struct OomTag {};
    explicit ThrowingTask(handle_type h) noexcept : handle_(h), oom_(false) {}
    explicit ThrowingTask(OomTag) noexcept : handle_(nullptr), oom_(true) {}

    void destroy_if_owned(const char* where) noexcept {
        if (handle_ != nullptr) {
            if (handle_.promise().lifecycle() == detail::kCoroRunning) {
                ::sluice::cxx::detail::fatal_dtor_error(where, Error::busy);
            }
            handle_.destroy();
            handle_ = nullptr;
        }
    }

    handle_type handle_{};
    bool        oom_ = false;
};

namespace detail {

template <typename T>
struct ThrowingTaskAwaiter {
    using handle_type = typename ThrowingTask<T>::handle_type;

    handle_type handle_{};
    bool        oom_ = false;

    ThrowingTaskAwaiter(handle_type h, bool oom) noexcept : handle_(h), oom_(oom) {}
    ThrowingTaskAwaiter(const ThrowingTaskAwaiter&) = delete;
    ThrowingTaskAwaiter& operator=(const ThrowingTaskAwaiter&) = delete;

    ~ThrowingTaskAwaiter() noexcept {
        if (handle_ != nullptr) {
            if (handle_.promise().lifecycle() == kCoroRunning) {
                ::sluice::cxx::detail::fatal_dtor_error("ThrowingTaskAwaiter", Error::busy);
            }
            handle_.destroy();
            handle_ = nullptr;
        }
    }

    // F7: Treat both OOM and null/moved-from handle as ready so Release never dereferences null.
    [[nodiscard]] bool await_ready() const noexcept {
        return oom_ || handle_ == nullptr;
    }

    [[nodiscard]] std::coroutine_handle<> await_suspend(
        std::coroutine_handle<> caller) noexcept {
        handle_.promise().bind_continuation(caller);
        return handle_;
    }

    [[nodiscard]] T await_resume() {
        return consume_throwing_task_frame<T>(handle_, oom_);
    }
};

template <typename T>
inline typename ThrowingTask<T>::handle_type ThrowingTaskAccess::release_handle(
    ThrowingTask<T>& task) noexcept {
    return std::exchange(task.handle_, {});
}

template <typename T>
inline bool ThrowingTaskAccess::alloc_failed(const ThrowingTask<T>& task) noexcept {
    return task.oom_;
}

template <typename T>
inline bool ThrowingTaskAccess::take_alloc_failed(ThrowingTask<T>& task) noexcept {
    return std::exchange(task.oom_, false);
}

template <typename T>
inline void ThrowingTaskAccess::set_env_if_valid(
    ThrowingTask<T>& task, const CoroEnv* env) noexcept {
    if (task.handle_ != nullptr) {
        task.handle_.promise().set_env(env);
    }
}

template <typename T>
inline ThrowingTask<T> ThrowingTaskPromise<T>::get_return_object() noexcept {
    static_assert(alignof(ThrowingTaskPromise<T>) <= kMaxFrameAlignment,
                  "ThrowingTaskPromise<T> alignment exceeds kMaxFrameAlignment (64B)");
    return ThrowingTask<T>(std::coroutine_handle<ThrowingTaskPromise<T>>::from_promise(*this));
}

template <typename T>
inline ThrowingTask<T> ThrowingTaskPromise<T>::get_return_object_on_allocation_failure() noexcept {
    return ThrowingTask<T>(typename ThrowingTask<T>::OomTag{});
}

template <typename T>
template <typename U>
inline ThrowingTaskAwaiter<U> ThrowingTaskPromise<T>::await_transform(
    ThrowingTask<U>&& child) noexcept {
    ThrowingTaskAccess::set_env_if_valid(child, this->env());
    return std::move(child).operator co_await();
}

inline ThrowingTask<void> ThrowingTaskPromise<void>::get_return_object() noexcept {
    static_assert(alignof(ThrowingTaskPromise<void>) <= kMaxFrameAlignment,
                  "ThrowingTaskPromise<void> alignment exceeds kMaxFrameAlignment (64B)");
    return ThrowingTask<void>(
        std::coroutine_handle<ThrowingTaskPromise<void>>::from_promise(*this));
}

inline ThrowingTask<void>
ThrowingTaskPromise<void>::get_return_object_on_allocation_failure() noexcept {
    return ThrowingTask<void>(ThrowingTask<void>::OomTag{});
}

template <typename U>
inline ThrowingTaskAwaiter<U> ThrowingTaskPromise<void>::await_transform(
    ThrowingTask<U>&& child) noexcept {
    ThrowingTaskAccess::set_env_if_valid(child, this->env());
    return std::move(child).operator co_await();
}

template <typename T, bool UseV15Check = (SLUICE_CXX_SYNC_WAIT_USE_V15_CONTEXT != 0)>
inline T run_sync_wait_throwing(slc_engine_t eng_or_null,
                                ThrowingTask<T>&& task,
                                CoroCqDispatcher* disp_or_null) {
    if (!check_sync_wait_context_dispatch<UseV15Check>(eng_or_null)) {
        throw SluiceError(Error::would_deadlock);
    }
    if (disp_or_null != nullptr) {
        // A6: Reject reentrant sync_wait from inside drain_once() consumer stack.
        if (disp_or_null->in_drain()) {
            throw SluiceError(Error::would_deadlock);
        }
        if (!disp_or_null->valid() || !disp_or_null->has_internal_wake()) {
            throw SluiceError(Error::invalid_arg);
        }
    }
    // P3-03: Consume both oom_ and handle_ consistently with operator co_await() &&.
    const bool oom = ThrowingTaskAccess::take_alloc_failed(task);
    auto h = ThrowingTaskAccess::release_handle(task);
    if (oom || h == nullptr) {
        return consume_throwing_task_frame<T>(h, oom);
    }

    SyncWaitSignal sig{};
    sig.wake_epoch = SyncWaitHelper::wake_epoch_ptr(disp_or_null);
    h.promise().bind_sync_wait(&sig);
    h.resume();

    if (disp_or_null == nullptr) {
        while (sig.done.load(std::memory_order_acquire) == 0u) {
#if SLUICE_CXX_HAS_ATOMIC_WAIT
            sig.done.wait(0u, std::memory_order_acquire);
#else
            cpu_relax();
#endif
        }
    } else {
        auto* const wake_epoch = SyncWaitHelper::wake_epoch_ptr(disp_or_null);
        while (sig.done.load(std::memory_order_acquire) == 0u) {
            const uint32_t epoch = wake_epoch->load(std::memory_order_seq_cst);
            const std::size_t n = disp_or_null->drain_once();
            if (sig.done.load(std::memory_order_seq_cst) != 0u) {
                break;
            }
            if (n == 0u && !disp_or_null->has_more_or_deferred()) {
#if SLUICE_CXX_HAS_LOCKFREE_WAKE_NOTIFY
                wake_epoch->wait(epoch, std::memory_order_seq_cst);
#else
                if (wake_epoch->load(std::memory_order_seq_cst) == epoch) {
                    cpu_relax();
                }
#endif
            }
        }
    }

    while (sig.notifier_retired.load(std::memory_order_acquire) == 0u) {
        cpu_relax();
    }

    return consume_throwing_task_frame<T>(h, false);
}

} // namespace detail

template <typename T>
inline detail::ThrowingTaskAwaiter<T> ThrowingTask<T>::operator co_await() && noexcept {
    const bool was_oom = std::exchange(oom_, false);
    handle_type h = std::exchange(handle_, {});
    return detail::ThrowingTaskAwaiter<T>(h, was_oom);
}

// --- Public throw_on_error / or_throw / or_throw_with factories (B08-R2-01 + B09-R2-01) ---

template <typename T>
[[nodiscard]] constexpr detail::ThrowOnErrorTag<Expected<T, Error>> throw_on_error(
    Expected<T, Error>&& exp, const char* ctx = nullptr) noexcept(
    std::is_nothrow_move_constructible_v<Expected<T, Error>>) {
    return detail::ThrowOnErrorTag<Expected<T, Error>>{std::move(exp), ctx};
}

template <typename T>
[[nodiscard]] constexpr detail::ThrowOnErrorTag<Expected<T, Error>&> throw_on_error(
    Expected<T, Error>& exp, const char* ctx = nullptr) noexcept {
    return detail::ThrowOnErrorTag<Expected<T, Error>&>{exp, ctx};
}

template <typename T>
[[nodiscard]] constexpr detail::ThrowOnErrorTag<const Expected<T, Error>&> throw_on_error(
    const Expected<T, Error>& exp, const char* ctx = nullptr) noexcept {
    return detail::ThrowOnErrorTag<const Expected<T, Error>&>{exp, ctx};
}

template <typename T>
void throw_on_error(const Expected<T, Error>&&, const char* = nullptr) = delete;

// Savable owning ExpectedTask<T, Error> adapter (ctx must outlive await_resume()).
template <typename T>
[[nodiscard]] inline detail::OrThrowTaskTag<T> or_throw(
    ExpectedTask<T, Error>&& task, const char* ctx = nullptr) noexcept {
    return detail::OrThrowTaskTag<T>(std::move(task), ctx);
}

// Savable in-place pinned-awaiter factory adapter (ctx must outlive await_resume()).
template <typename Factory>
#if SLUICE_CXX_HAS_CONCEPTS
    requires ExpectedAwaiterFactory<Factory>
#endif
[[nodiscard]] constexpr detail::OrThrowInPlaceTag<std::decay_t<Factory>> or_throw_with(
    Factory&& make_awaiter, const char* ctx = nullptr) noexcept(
    std::is_nothrow_constructible_v<std::decay_t<Factory>, Factory&&>) {
    return detail::OrThrowInPlaceTag<std::decay_t<Factory>>{
        std::forward<Factory>(make_awaiter), ctx};
}

// Compile-time ban on wrapping non-Task pinned awaiters by rvalue reference.
template <typename PinnedAwaiter,
          std::enable_if_t<detail::is_non_task_expected_awaiter_v<PinnedAwaiter>, int> = 0>
void or_throw(PinnedAwaiter&&, const char* = nullptr) = delete;

// --- 4 sync_wait(ThrowingTask<T>&&, ...) overloads (0 @SLUICE_1.5 creep when macro == 0) ---

template <typename T>
[[nodiscard]] inline T sync_wait(ThrowingTask<T>&& task) {
    return detail::run_sync_wait_throwing<T, (SLUICE_CXX_SYNC_WAIT_USE_V15_CONTEXT != 0)>(
        nullptr, std::move(task), nullptr);
}

template <typename T>
[[nodiscard]] inline T sync_wait(Engine& eng, ThrowingTask<T>&& task) {
    return detail::run_sync_wait_throwing<T, (SLUICE_CXX_SYNC_WAIT_USE_V15_CONTEXT != 0)>(
        eng.native_handle(), std::move(task), nullptr);
}

template <typename T>
[[nodiscard]] inline T sync_wait(ThrowingTask<T>&& task, CoroCqDispatcher& disp) {
    return detail::run_sync_wait_throwing<T, (SLUICE_CXX_SYNC_WAIT_USE_V15_CONTEXT != 0)>(
        nullptr, std::move(task), &disp);
}

template <typename T>
[[nodiscard]] inline T sync_wait(Engine& eng, ThrowingTask<T>&& task, CoroCqDispatcher& disp) {
    return detail::run_sync_wait_throwing<T, (SLUICE_CXX_SYNC_WAIT_USE_V15_CONTEXT != 0)>(
        eng.native_handle(), std::move(task), &disp);
}

// --- Explicit SLUICE_1.5 4 sync_wait_checked(ThrowingTask<T>&&, ...) overloads ---

template <typename T>
[[nodiscard]] inline T sync_wait_checked(ThrowingTask<T>&& task) {
    return detail::run_sync_wait_throwing<T, true>(nullptr, std::move(task), nullptr);
}

template <typename T>
[[nodiscard]] inline T sync_wait_checked(Engine& eng, ThrowingTask<T>&& task) {
    return detail::run_sync_wait_throwing<T, true>(eng.native_handle(), std::move(task), nullptr);
}

template <typename T>
[[nodiscard]] inline T sync_wait_checked(ThrowingTask<T>&& task, CoroCqDispatcher& disp) {
    return detail::run_sync_wait_throwing<T, true>(nullptr, std::move(task), &disp);
}

template <typename T>
[[nodiscard]] inline T sync_wait_checked(Engine& eng, ThrowingTask<T>&& task, CoroCqDispatcher& disp) {
    return detail::run_sync_wait_throwing<T, true>(eng.native_handle(), std::move(task), &disp);
}

} // namespace coro
} // namespace cxx
} // namespace sluice

// B10-R2-01: Symmetric std::coroutine_traits 64B alignment guard for ThrowingTask<T>.
namespace std {

template <typename T, typename... Args>
struct coroutine_traits<::sluice::cxx::coro::ThrowingTask<T>, Args...> {
    using promise_type = typename ::sluice::cxx::coro::ThrowingTask<T>::promise_type;

    static_assert(
        ((::sluice::cxx::coro::detail::coro_param_frame_align_v<Args> <=
          ::sluice::cxx::coro::kMaxFrameAlignment) && ...),
        "sluice::cxx::coro::ThrowingTask coroutine by-value parameter alignment exceeds kMaxFrameAlignment (64B)");
    static_assert(
        alignof(promise_type) <= ::sluice::cxx::coro::kMaxFrameAlignment,
        "sluice::cxx::coro::ThrowingTask promise_type alignment exceeds kMaxFrameAlignment (64B)");
    static_assert(
        ::sluice::cxx::coro::detail::coro_allocator_arena_valid_v<Args...>,
        "sluice::cxx::coro::ThrowingTask custom Arena parameter after std::allocator_arg_t must "
        "be a non-const lvalue reference (Arena&); the Arena must outlive the coroutine frame.");
#if !SLUICE_CXX_CORO_DEFAULT_HEAP_ENABLED
    static_assert(
        ::sluice::cxx::coro::detail::coro_has_allocator_arg_v<Args...>,
        "Default heap allocation for sluice::cxx::coro::ThrowingTask is disabled "
        "(SLUICE_CXX_FORBID_HEAP_ALLOC=1 or aligned-new unavailable); "
        "pass std::allocator_arg, Arena& as coroutine parameters.");
#endif
};

} // namespace std

#endif // SLUICE_CXX_CORO_EXCEPTIONS_HPP
