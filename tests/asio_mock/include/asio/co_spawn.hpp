#ifndef ASIO_CO_SPAWN_HPP
#define ASIO_CO_SPAWN_HPP

#include <asio/any_io_executor.hpp>
#include <asio/awaitable.hpp>
#include <asio/execution_context.hpp>
#include <asio/post.hpp>
#include <asio/use_future.hpp>
#include <asio/version.hpp>

#if defined(ASIO_HAS_CO_AWAIT)
#include <coroutine>
#include <exception>
#include <future>
#include <memory>
#include <type_traits>
#include <utility>

namespace asio {

struct detached_t {
    constexpr detached_t() noexcept = default;
};

inline constexpr detached_t detached{};

namespace detail {

template <typename T, typename Executor, typename DoneFn>
struct CoSpawnDriver {
    struct promise_type {
        Executor ex_{};
        DoneFn done_;

        explicit promise_type(Executor ex, DoneFn done)
            : ex_(std::move(ex)), done_(std::move(done)) {}

        template <typename First, typename... Rest>
        promise_type(First&&, Executor ex, DoneFn done, Rest&&...)
            : ex_(std::move(ex)), done_(std::move(done)) {}

        CoSpawnDriver get_return_object() noexcept {
            return CoSpawnDriver{std::coroutine_handle<promise_type>::from_promise(*this)};
        }
        std::suspend_always initial_suspend() noexcept { return {}; }
        std::suspend_never final_suspend() noexcept { return {}; }
        void return_void() noexcept {}
        void unhandled_exception() noexcept { std::terminate(); }
    };

    std::coroutine_handle<promise_type> coro;
};

template <typename T, typename Executor, typename DoneFn>
CoSpawnDriver<T, Executor, DoneFn> run_co_spawn(
    awaitable<T, Executor> aw, Executor ex, DoneFn done) {
    (void)ex;
    std::exception_ptr eptr;
    if constexpr (std::is_void_v<T>) {
        try {
            co_await std::move(aw);
        } catch (...) {
            eptr = std::current_exception();
        }
        done(eptr);
    } else {
        std::optional<T> val;
        try {
            val.emplace(co_await std::move(aw));
        } catch (...) {
            eptr = std::current_exception();
        }
        if (eptr) {
            done(eptr, T{});
        } else {
            done(std::exception_ptr{}, std::move(*val));
        }
    }
    co_return;
}

template <typename F, typename = void>
struct is_nullary_invocable : std::false_type {};
template <typename F>
struct is_nullary_invocable<F, std::void_t<decltype(std::declval<F&>()())>> : std::true_type {};

template <typename T>
struct is_use_future_tok : std::false_type {};
template <typename A>
struct is_use_future_tok<use_future_t<A>> : std::true_type {};

} // namespace detail

template <typename Executor, typename T, typename AwaitableEx, typename CompletionToken>
auto co_spawn(const Executor& ex, awaitable<T, AwaitableEx> a, CompletionToken&& token) {
    AwaitableEx coro_ex(ex);
    if constexpr (detail::is_use_future_tok<std::decay_t<CompletionToken>>::value) {
        auto prom = std::make_shared<std::promise<T>>();
        auto fut = prom->get_future();
        auto done = [prom = std::move(prom)](std::exception_ptr eptr, auto&&... vals) mutable {
            if (eptr) {
                prom->set_exception(eptr);
            } else if constexpr (std::is_void_v<T>) {
                prom->set_value();
            } else {
                prom->set_value(std::forward<decltype(vals)>(vals)...);
            }
        };
        auto driver = detail::run_co_spawn<T, AwaitableEx>(std::move(a), coro_ex, std::move(done));
        auto h = driver.coro;
        ::asio::post(ex, [h]() mutable {
            h.resume();
        });
        return fut;
    } else {
        auto done = [tok = std::forward<CompletionToken>(token)](auto&&... args) mutable {
            if constexpr (std::is_same_v<std::decay_t<CompletionToken>, detached_t>) {
                (void)tok;
                (void)sizeof...(args);
            } else {
                std::move(tok)(std::forward<decltype(args)>(args)...);
            }
        };
        auto driver = detail::run_co_spawn<T, AwaitableEx>(std::move(a), coro_ex, std::move(done));
        auto h = driver.coro;
        ::asio::post(ex, [h]() mutable {
            h.resume();
        });
    }
}

template <typename ExecutionContext, typename T, typename AwaitableEx, typename CompletionToken,
          typename = std::enable_if_t<std::is_convertible_v<ExecutionContext&, execution_context&>>>
auto co_spawn(ExecutionContext& ctx, awaitable<T, AwaitableEx> a, CompletionToken&& token) {
    return ::asio::co_spawn(ctx.get_executor(), std::move(a), std::forward<CompletionToken>(token));
}

template <typename Executor, typename F, typename CompletionToken,
          typename = std::enable_if_t<detail::is_nullary_invocable<std::decay_t<F>>::value>>
auto co_spawn(const Executor& ex, F&& f, CompletionToken&& token) {
    using DecayF = std::decay_t<F>;
    using RetAw = decltype(std::declval<DecayF&>()());
    using T = typename RetAw::value_type;
    using AwaitableEx = typename RetAw::executor_type;
    auto wrapper = [](DecayF fn) -> awaitable<T, AwaitableEx> {
        auto aw = fn();
        if constexpr (std::is_void_v<T>) {
            co_await std::move(aw);
            co_return;
        } else {
            auto r = co_await std::move(aw);
            co_return std::move(r);
        }
    };
    return ::asio::co_spawn(ex, wrapper(std::forward<F>(f)), std::forward<CompletionToken>(token));
}

template <typename ExecutionContext, typename F, typename CompletionToken,
          typename = std::enable_if_t<
              std::is_convertible_v<ExecutionContext&, execution_context&> &&
              detail::is_nullary_invocable<std::decay_t<F>>::value>>
auto co_spawn(ExecutionContext& ctx, F&& f, CompletionToken&& token) {
    return ::asio::co_spawn(ctx.get_executor(), std::forward<F>(f), std::forward<CompletionToken>(token));
}

} // namespace asio

#endif // ASIO_HAS_CO_AWAIT

#endif // ASIO_CO_SPAWN_HPP
