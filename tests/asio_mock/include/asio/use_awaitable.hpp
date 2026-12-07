#ifndef ASIO_USE_AWAITABLE_HPP
#define ASIO_USE_AWAITABLE_HPP

#include <asio/async_result.hpp>
#include <asio/awaitable.hpp>
#include <asio/system_error.hpp>
#include <asio/version.hpp>

#if defined(ASIO_HAS_CO_AWAIT)
#include <coroutine>
#include <exception>
#include <memory>
#include <optional>
#include <tuple>
#include <type_traits>
#include <utility>

namespace asio {

template <typename Executor>
struct use_awaitable_t {
    constexpr use_awaitable_t() noexcept = default;
    constexpr use_awaitable_t(const char*, int, const char*) noexcept {}
};

inline constexpr use_awaitable_t<> use_awaitable{};

namespace detail {

template <typename ResultT, typename Executor>
struct AwaitableOpState {
    Executor ex{};
    std::coroutine_handle<> cont{};
    std::optional<ResultT> value{};
    std::exception_ptr ex_ptr{};
};

template <typename Executor>
struct AwaitableOpState<void, Executor> {
    Executor ex{};
    std::coroutine_handle<> cont{};
    std::exception_ptr ex_ptr{};
};

template <typename ResultT, typename Executor>
struct AwaitableOpHandler {
    using executor_type = Executor;
    std::shared_ptr<AwaitableOpState<ResultT, Executor>> st;

    executor_type get_executor() const noexcept { return st->ex; }

    void resume_cont() const {
        auto c = st->cont;
        st->cont = {};
        if (c) {
            c.resume();
        }
    }

    void operator()() {
        resume_cont();
    }

    void operator()(std::error_code ec) {
        if constexpr (std::is_void_v<ResultT>) {
            if (ec) {
                st->ex_ptr = std::make_exception_ptr(system_error(ec));
            }
        } else if constexpr (std::is_constructible_v<ResultT, std::error_code>) {
            st->value.emplace(std::move(ec));
        }
        resume_cont();
    }

    template <typename U, typename = std::enable_if_t<!std::is_same_v<std::decay_t<U>, std::error_code>>>
    void operator()(U&& u) {
        if constexpr (!std::is_void_v<ResultT>) {
            if constexpr (std::is_constructible_v<ResultT, U&&>) {
                st->value.emplace(std::forward<U>(u));
            }
        }
        resume_cont();
    }

    template <typename U>
    void operator()(std::error_code ec, U&& u) {
        if constexpr (!std::is_void_v<ResultT>) {
            if (ec) {
                st->ex_ptr = std::make_exception_ptr(system_error(ec));
            } else if constexpr (std::is_constructible_v<ResultT, U&&>) {
                st->value.emplace(std::forward<U>(u));
            }
        }
        resume_cont();
    }

    template <typename A0, typename A1,
              typename = std::enable_if_t<!std::is_same_v<std::decay_t<A0>, std::error_code>>>
    void operator()(A0&& a0, A1&& a1) {
        if constexpr (!std::is_void_v<ResultT>) {
            if constexpr (std::is_constructible_v<ResultT, A0&&, A1&&>) {
                st->value.emplace(std::forward<A0>(a0), std::forward<A1>(a1));
            }
        }
        resume_cont();
    }
};

template <typename ResultT, typename Executor, typename Initiation, typename... Args>
struct AwaitableOpAwaiter {
    Initiation init;
    std::tuple<Args...> args;
    std::shared_ptr<AwaitableOpState<ResultT, Executor>> state;

    bool await_ready() const noexcept { return false; }

    template <typename Promise>
    void await_suspend(std::coroutine_handle<Promise> h) {
        state = std::make_shared<AwaitableOpState<ResultT, Executor>>();
        state->ex = h.promise().ex_;
        state->cont = h;

        try {
            invoke_init(AwaitableOpHandler<ResultT, Executor>{state}, std::index_sequence_for<Args...>{});
        } catch (...) {
            state->ex_ptr = std::current_exception();
            auto c = state->cont;
            state->cont = {};
            if (c) {
                c.resume();
            }
        }
    }

    ResultT await_resume() {
        if (state->ex_ptr) {
            std::rethrow_exception(state->ex_ptr);
        }
        if constexpr (!std::is_void_v<ResultT>) {
            return std::move(*state->value);
        }
    }

private:
    template <typename H, std::size_t... Idx>
    void invoke_init(H&& h, std::index_sequence<Idx...>) {
        std::move(init)(std::forward<H>(h), std::get<Idx>(std::move(args))...);
    }
};

template <typename Sig>
struct awaitable_sig_result;

template <>
struct awaitable_sig_result<void()> {
    using type = void;
};

template <>
struct awaitable_sig_result<void(std::error_code)> {
    using type = void;
};

template <typename T>
struct awaitable_sig_result<void(T)> {
    using type = std::decay_t<T>;
};

template <typename T>
struct awaitable_sig_result<void(std::error_code, T)> {
    using type = std::decay_t<T>;
};

template <typename A0, typename A1>
struct awaitable_sig_result<void(A0, A1)> {
    using type = std::tuple<std::decay_t<A0>, std::decay_t<A1>>;
};

template <typename ResultT, typename Executor, typename Initiation, typename... Args>
awaitable<ResultT, Executor> make_op_awaitable(Initiation init, Args... args) {
    AwaitableOpAwaiter<ResultT, Executor, Initiation, Args...> aw{
        std::move(init), std::tuple<Args...>(std::move(args)...), {}};
    if constexpr (std::is_void_v<ResultT>) {
        co_await std::move(aw);
        co_return;
    } else {
        auto r = co_await std::move(aw);
        co_return std::move(r);
    }
}

} // namespace detail

template <typename Executor, typename Signature>
class async_result<use_awaitable_t<Executor>, Signature> {
public:
    using result_type = typename detail::awaitable_sig_result<Signature>::type;
    using return_type = awaitable<result_type, Executor>;

    template <typename Initiation, typename RawToken, typename... Args>
    static return_type initiate(Initiation&& initiation, RawToken&&, Args&&... args) {
        return detail::make_op_awaitable<result_type, Executor>(
            std::forward<Initiation>(initiation), std::forward<Args>(args)...);
    }
};

} // namespace asio

#endif // ASIO_HAS_CO_AWAIT

#endif // ASIO_USE_AWAITABLE_HPP
