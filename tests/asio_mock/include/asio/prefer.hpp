#ifndef ASIO_PREFER_HPP
#define ASIO_PREFER_HPP

#include <asio/require.hpp>
#include <type_traits>
#include <utility>

namespace asio {
namespace detail {

template <typename T, typename Property, typename = void>
struct has_member_prefer : std::false_type {};

template <typename T, typename Property>
struct has_member_prefer<
    T, Property,
    std::void_t<decltype(std::declval<T>().prefer(std::declval<Property>()))>>
    : std::true_type {};

template <typename T, typename Property>
constexpr bool prefer_is_noexcept() noexcept {
    if constexpr (has_member_prefer<T, Property>::value) {
        return noexcept(std::declval<T>().prefer(std::declval<Property>()));
    } else if constexpr (has_member_require<T, Property>::value) {
        return noexcept(std::declval<T>().require(std::declval<Property>()));
    } else {
        return std::is_nothrow_constructible_v<std::decay_t<T>, T>;
    }
}

struct prefer_fn {
    template <typename T, typename Property>
    constexpr auto operator()(T&& t, Property&& p) const
        noexcept(prefer_is_noexcept<T, Property>()) {
        if constexpr (has_member_prefer<T, Property>::value) {
            return std::forward<T>(t).prefer(std::forward<Property>(p));
        } else if constexpr (has_member_require<T, Property>::value) {
            return std::forward<T>(t).require(std::forward<Property>(p));
        } else {
            return std::forward<T>(t);
        }
    }
};

} // namespace detail

inline constexpr detail::prefer_fn prefer{};

template <typename T, typename Property>
struct can_prefer : std::true_type {};

template <typename T, typename Property>
inline constexpr bool can_prefer_v = can_prefer<T, Property>::value;

} // namespace asio

#endif // ASIO_PREFER_HPP
