#ifndef ASIO_REQUIRE_HPP
#define ASIO_REQUIRE_HPP

#include <asio/version.hpp>
#include <type_traits>
#include <utility>

namespace asio {
namespace detail {

template <typename T, typename Property, typename = void>
struct has_member_require : std::false_type {};

template <typename T, typename Property>
struct has_member_require<
    T, Property,
    std::void_t<decltype(std::declval<T>().require(std::declval<Property>()))>>
    : std::true_type {};

struct require_fn {
    template <typename T, typename Property,
              typename = std::enable_if_t<has_member_require<T, Property>::value>>
    constexpr auto operator()(T&& t, Property&& p) const
        noexcept(noexcept(std::forward<T>(t).require(std::forward<Property>(p))))
        -> decltype(std::forward<T>(t).require(std::forward<Property>(p))) {
        return std::forward<T>(t).require(std::forward<Property>(p));
    }
};

} // namespace detail

inline constexpr detail::require_fn require{};

template <typename T, typename Property>
struct can_require : detail::has_member_require<T, Property> {};

template <typename T, typename Property>
inline constexpr bool can_require_v = can_require<T, Property>::value;

} // namespace asio

#endif // ASIO_REQUIRE_HPP
