#ifndef ASIO_AWAITABLE_HPP
#define ASIO_AWAITABLE_HPP

#include <asio/any_io_executor.hpp>
#include <asio/deferred.hpp>
#include <asio/post.hpp>
#include <asio/this_coro.hpp>
#include <asio/version.hpp>

#if defined(ASIO_HAS_CO_AWAIT)
#include <coroutine>
#include <exception>
#include <optional>
#include <type_traits>
#include <utility>

namespace asio {

template <typename Executor = any_io_executor>
struct use_awaitable_t;

template <typename T, typename Executor = any_io_executor>
class awaitable;

namespace detail {

template <typename Executor>
struct awaitable_promise_base {
    Executor ex_{};
    std::coroutine_handle<> continuation_{};
    std::exception_ptr ex_ptr_{};

    std::suspend_always initial_suspend() noexcept { return {}; }

    struct final_awaiter {
        bool await_ready() const noexcept { return false; }
        std::coroutine_handle<> await_suspend(std::coroutine_handle<> h) const noexcept {
            (void)h;
            if (cont) {
                return cont;
            }
            return std::noop_coroutine();
        }
        void await_resume() const noexcept {}
        std::coroutine_handle<> cont{};
    };

    final_awaiter final_suspend() noexcept {
        return final_awaiter{continuation_};
    }

    void unhandled_exception() noexcept {
        ex_ptr_ = std::current_exception();
    }

    struct executor_awaiter {
        Executor ex;
        bool await_ready() const noexcept { return true; }
        void await_suspend(std::coroutine_handle<>) const noexcept {}
        Executor await_resume() const noexcept { return ex; }
    };

    executor_awaiter await_transform(const this_coro::executor_t&) const noexcept {
        return executor_awaiter{ex_};
    }

    template <typename U, typename OtherEx>
    auto await_transform(awaitable<U, OtherEx>&& aw) noexcept {
        return std::move(aw);
    }

    template <typename Sig, typename Init, typename... Args>
    auto await_transform(deferred_async_operation<Sig, Init, Args...>&& op) {
        return std::move(op)(use_awaitable_t<Executor>{});
    }

    template <typename Sig, typename Init, typename... Args>
    auto await_transform(const deferred_async_operation<Sig, Init, Args...>& op) {
        return op(use_awaitable_t<Executor>{});
    }

    template <typename Awaiter,
              typename DecayA = std::decay_t<Awaiter>,
              typename = std::enable_if_t<
                  !std::is_same_v<DecayA, this_coro::executor_t> &&
                  !is_deferred<DecayA>::value>>
    decltype(auto) await_transform(Awaiter&& a) noexcept {
        return std::forward<Awaiter>(a);
    }
};

} // namespace detail

template <typename T, typename Executor>
class awaitable {
public:
    using value_type = T;
    using executor_type = Executor;

    struct promise_type : detail::awaitable_promise_base<Executor> {
        std::optional<T> value_{};

        awaitable get_return_object() noexcept {
            return awaitable(std::coroutine_handle<promise_type>::from_promise(*this));
        }

        template <typename U>
        void return_value(U&& v) {
            value_.emplace(std::forward<U>(v));
        }
    };

    awaitable() noexcept = default;
    explicit awaitable(std::coroutine_handle<promise_type> h) noexcept : coro_(h) {}
    awaitable(const awaitable&) = delete;
    awaitable& operator=(const awaitable&) = delete;

    awaitable(awaitable&& other) noexcept : coro_(other.coro_) {
        other.coro_ = {};
    }

    awaitable& operator=(awaitable&& other) noexcept {
        if (this != &other) {
            if (coro_) {
                coro_.destroy();
            }
            coro_ = other.coro_;
            other.coro_ = {};
        }
        return *this;
    }

    ~awaitable() noexcept {
        if (coro_) {
            coro_.destroy();
        }
    }

    bool valid() const noexcept { return static_cast<bool>(coro_); }

    bool await_ready() const noexcept { return false; }

    template <typename CallerPromise>
    std::coroutine_handle<> await_suspend(std::coroutine_handle<CallerPromise> caller) noexcept {
        coro_.promise().ex_ = caller.promise().ex_;
        coro_.promise().continuation_ = caller;
        return coro_;
    }

    T await_resume() {
        auto& p = coro_.promise();
        if (p.ex_ptr_) {
            std::rethrow_exception(p.ex_ptr_);
        }
        return std::move(*p.value_);
    }

    std::coroutine_handle<promise_type> release_handle() noexcept {
        auto h = coro_;
        coro_ = {};
        return h;
    }

private:
    std::coroutine_handle<promise_type> coro_{};
};

template <typename Executor>
class awaitable<void, Executor> {
public:
    using value_type = void;
    using executor_type = Executor;

    struct promise_type : detail::awaitable_promise_base<Executor> {
        awaitable get_return_object() noexcept {
            return awaitable(std::coroutine_handle<promise_type>::from_promise(*this));
        }

        void return_void() noexcept {}
    };

    awaitable() noexcept = default;
    explicit awaitable(std::coroutine_handle<promise_type> h) noexcept : coro_(h) {}
    awaitable(const awaitable&) = delete;
    awaitable& operator=(const awaitable&) = delete;

    awaitable(awaitable&& other) noexcept : coro_(other.coro_) {
        other.coro_ = {};
    }

    awaitable& operator=(awaitable&& other) noexcept {
        if (this != &other) {
            if (coro_) {
                coro_.destroy();
            }
            coro_ = other.coro_;
            other.coro_ = {};
        }
        return *this;
    }

    ~awaitable() noexcept {
        if (coro_) {
            coro_.destroy();
        }
    }

    bool valid() const noexcept { return static_cast<bool>(coro_); }

    bool await_ready() const noexcept { return false; }

    template <typename CallerPromise>
    std::coroutine_handle<> await_suspend(std::coroutine_handle<CallerPromise> caller) noexcept {
        coro_.promise().ex_ = caller.promise().ex_;
        coro_.promise().continuation_ = caller;
        return coro_;
    }

    void await_resume() {
        auto& p = coro_.promise();
        if (p.ex_ptr_) {
            std::rethrow_exception(p.ex_ptr_);
        }
    }

    std::coroutine_handle<promise_type> release_handle() noexcept {
        auto h = coro_;
        coro_ = {};
        return h;
    }

private:
    std::coroutine_handle<promise_type> coro_{};
};

} // namespace asio

#endif // ASIO_HAS_CO_AWAIT

#endif // ASIO_AWAITABLE_HPP
