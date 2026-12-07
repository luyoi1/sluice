#ifndef ASIO_QUERY_HPP
#define ASIO_QUERY_HPP

#include <asio/version.hpp>
#include <type_traits>
#include <utility>

namespace asio {
namespace detail {

template <typename T, typename Property, typename = void>
struct has_member_query : std::false_type {};

template <typename T, typename Property>
struct has_member_query<
    T, Property,
    std::void_t<decltype(std::declval<T>().query(std::declval<Property>()))>>
    : std::true_type {};

template <typename T, typename Property, typename = void>
struct has_static_query : std::false_type {};

template <typename T, typename Property>
struct has_static_query<
    T, Property,
    std::void_t<decltype(std::decay_t<T>::query(std::declval<Property>()))>>
    : std::true_type {};

struct query_fn {
    template <typename T, typename Property,
              typename = std::enable_if_t<has_member_query<T, Property>::value>>
    constexpr auto operator()(T&& t, Property&& p) const
        noexcept(noexcept(std::forward<T>(t).query(std::forward<Property>(p))))
        -> decltype(std::forward<T>(t).query(std::forward<Property>(p))) {
        return std::forward<T>(t).query(std::forward<Property>(p));
    }
};

} // namespace detail

inline constexpr detail::query_fn query{};

template <typename T, typename Property>
struct can_query : detail::has_member_query<T, Property> {};

template <typename T, typename Property>
inline constexpr bool can_query_v = can_query<T, Property>::value;

template <typename T, typename Property, typename = void>
struct is_nothrow_query : std::false_type {};

template <typename T, typename Property>
struct is_nothrow_query<T, Property, std::enable_if_t<can_query_v<T, Property>>>
    : std::bool_constant<noexcept(::asio::query(std::declval<T>(), std::declval<Property>()))> {};

template <typename T, typename Property>
inline constexpr bool is_nothrow_query_v = is_nothrow_query<T, Property>::value;

} // namespace asio

#endif // ASIO_QUERY_HPP
