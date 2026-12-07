#ifndef ASIO_THIS_CORO_HPP
#define ASIO_THIS_CORO_HPP

#include <asio/version.hpp>

namespace asio {
namespace this_coro {

struct executor_t {
    constexpr executor_t() noexcept = default;
};

inline constexpr executor_t executor{};

} // namespace this_coro
} // namespace asio

#endif // ASIO_THIS_CORO_HPP
