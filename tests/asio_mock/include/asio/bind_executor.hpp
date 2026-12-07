#ifndef ASIO_BIND_EXECUTOR_HPP
#define ASIO_BIND_EXECUTOR_HPP

#include <asio/associated_allocator.hpp>
#include <asio/associated_cancellation_slot.hpp>
#include <asio/associated_executor.hpp>
#include <asio/async_result.hpp>
#include <asio/execution_context.hpp>
#include <type_traits>
#include <utility>

namespace asio {

template <typename T, typename Executor>
class executor_binder {
public:
    using target_type = T;
    using executor_type = Executor;

    template <typename U>
    executor_binder(const Executor& ex, U&& u)
        : ex_(ex), target_(std::forward<U>(u)) {}

    executor_binder(const executor_binder&) = default;
    executor_binder(executor_binder&&) = default;
    executor_binder& operator=(const executor_binder&) = default;
    executor_binder& operator=(executor_binder&&) = default;

    target_type& get() noexcept { return target_; }
    const target_type& get() const noexcept { return target_; }
    executor_type get_executor() const noexcept { return ex_; }

    template <typename... Args>
    auto operator()(Args&&... args) &
        -> decltype(std::declval<T&>()(std::forward<Args>(args)...)) {
        return target_(std::forward<Args>(args)...);
    }

    template <typename... Args>
    auto operator()(Args&&... args) const &
        -> decltype(std::declval<const T&>()(std::forward<Args>(args)...)) {
        return target_(std::forward<Args>(args)...);
    }

    template <typename... Args>
    auto operator()(Args&&... args) &&
        -> decltype(std::declval<T&&>()(std::forward<Args>(args)...)) {
        return std::move(target_)(std::forward<Args>(args)...);
    }

private:
    Executor ex_;
    T target_;
};

template <typename Executor, typename T,
          typename = std::enable_if_t<!std::is_convertible_v<Executor&, execution_context&>>>
inline executor_binder<std::decay_t<T>, Executor> bind_executor(const Executor& ex, T&& t) {
    return executor_binder<std::decay_t<T>, Executor>(ex, std::forward<T>(t));
}

template <typename ExecutionContext, typename T,
          typename = std::enable_if_t<std::is_convertible_v<ExecutionContext&, execution_context&>>>
inline executor_binder<std::decay_t<T>, typename ExecutionContext::executor_type>
bind_executor(ExecutionContext& ctx, T&& t) {
    return executor_binder<std::decay_t<T>, typename ExecutionContext::executor_type>(
        ctx.get_executor(), std::forward<T>(t));
}

template <typename T, typename Executor, typename FallbackExecutor>
struct associated_executor<executor_binder<T, Executor>, FallbackExecutor> {
    using type = Executor;
    static type get(const executor_binder<T, Executor>& b, const FallbackExecutor& = FallbackExecutor()) noexcept {
        return b.get_executor();
    }
};

template <typename T, typename Executor, typename Allocator>
struct associated_allocator<executor_binder<T, Executor>, Allocator> {
    using type = associated_allocator_t<T, Allocator>;
    static type get(const executor_binder<T, Executor>& b, const Allocator& a = Allocator()) noexcept {
        return get_associated_allocator(b.get(), a);
    }
};

template <typename T, typename Executor, typename CancellationSlot>
struct associated_cancellation_slot<executor_binder<T, Executor>, CancellationSlot> {
    using type = associated_cancellation_slot_t<T, CancellationSlot>;
    static type get(const executor_binder<T, Executor>& b, const CancellationSlot& s = CancellationSlot()) noexcept {
        return get_associated_cancellation_slot(b.get(), s);
    }
};

template <typename T, typename Executor, typename... Signatures>
class async_result<executor_binder<T, Executor>, Signatures...> {
public:
    template <typename Initiation>
    struct init_wrapper {
        Executor ex;
        Initiation init;

        template <typename Handler, typename... Args>
        void operator()(Handler&& h, Args&&... args) && {
            std::move(init)(
                executor_binder<std::decay_t<Handler>, Executor>(ex, std::forward<Handler>(h)),
                std::forward<Args>(args)...);
        }

        template <typename Handler, typename... Args>
        void operator()(Handler&& h, Args&&... args) const & {
            init(
                executor_binder<std::decay_t<Handler>, Executor>(ex, std::forward<Handler>(h)),
                std::forward<Args>(args)...);
        }
    };

    template <typename Initiation, typename RawToken, typename... Args>
    static auto initiate(Initiation&& initiation, RawToken&& token, Args&&... args)
        -> decltype(async_result<std::decay_t<T>, Signatures...>::initiate(
            init_wrapper<std::decay_t<Initiation>>{token.get_executor(), std::forward<Initiation>(initiation)},
            std::move(token.get()),
            std::forward<Args>(args)...)) {
        return async_result<std::decay_t<T>, Signatures...>::initiate(
            init_wrapper<std::decay_t<Initiation>>{token.get_executor(), std::forward<Initiation>(initiation)},
            std::move(token.get()),
            std::forward<Args>(args)...);
    }
};

} // namespace asio

#endif // ASIO_BIND_EXECUTOR_HPP
