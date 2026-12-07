#ifndef ASIO_USE_FUTURE_HPP
#define ASIO_USE_FUTURE_HPP

#include <asio/async_result.hpp>
#include <asio/system_error.hpp>
#include <future>
#include <memory>
#include <tuple>
#include <type_traits>
#include <utility>

namespace asio {

template <typename Allocator = std::allocator<void>>
class use_future_t {
public:
    using allocator_type = Allocator;
    constexpr use_future_t() noexcept = default;
    explicit constexpr use_future_t(const Allocator& a) noexcept : alloc_(a) {}
    allocator_type get_allocator() const noexcept { return alloc_; }
private:
    Allocator alloc_{};
};

inline constexpr use_future_t<> use_future{};

template <typename Allocator>
class async_result<use_future_t<Allocator>, void(std::error_code)> {
public:
    using return_type = std::future<void>;

    template <typename Initiation, typename RawToken, typename... Args>
    static return_type initiate(Initiation&& initiation, RawToken&&, Args&&... args) {
        auto prom = std::make_shared<std::promise<void>>();
        auto fut = prom->get_future();
        std::forward<Initiation>(initiation)(
            [prom](std::error_code ec) mutable {
                if (ec) {
                    prom->set_exception(std::make_exception_ptr(system_error(ec)));
                } else {
                    prom->set_value();
                }
            },
            std::forward<Args>(args)...);
        return fut;
    }
};

template <typename Allocator, typename T>
class async_result<use_future_t<Allocator>, void(std::error_code, T)> {
public:
    using return_type = std::future<T>;

    template <typename Initiation, typename RawToken, typename... Args>
    static return_type initiate(Initiation&& initiation, RawToken&&, Args&&... args) {
        auto prom = std::make_shared<std::promise<T>>();
        auto fut = prom->get_future();
        std::forward<Initiation>(initiation)(
            [prom](std::error_code ec, T val) mutable {
                if (ec) {
                    prom->set_exception(std::make_exception_ptr(system_error(ec)));
                } else {
                    prom->set_value(std::move(val));
                }
            },
            std::forward<Args>(args)...);
        return fut;
    }
};

template <typename Allocator, typename T0, typename T1>
class async_result<use_future_t<Allocator>, void(T0, T1)> {
public:
    using return_type = std::future<std::tuple<T0, T1>>;

    template <typename Initiation, typename RawToken, typename... Args>
    static return_type initiate(Initiation&& initiation, RawToken&&, Args&&... args) {
        auto prom = std::make_shared<std::promise<std::tuple<T0, T1>>>();
        auto fut = prom->get_future();
        std::forward<Initiation>(initiation)(
            [prom](T0 a0, T1 a1) mutable {
                prom->set_value(std::tuple<T0, T1>(std::move(a0), std::move(a1)));
            },
            std::forward<Args>(args)...);
        return fut;
    }
};

} // namespace asio

#endif // ASIO_USE_FUTURE_HPP
