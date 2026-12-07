#ifndef ASIO_ASSOCIATED_ALLOCATOR_HPP
#define ASIO_ASSOCIATED_ALLOCATOR_HPP

#include <asio/version.hpp>
#include <memory>
#include <type_traits>

namespace asio {

template <typename T, typename Allocator = std::allocator<void>>
struct associated_allocator {
private:
    template <typename U, typename = void>
    struct extract_type {
        using type = Allocator;
    };
    template <typename U>
    struct extract_type<U, std::void_t<typename U::allocator_type>> {
        using type = typename U::allocator_type;
    };

    template <typename U, typename = void>
    struct has_get : std::false_type {};
    template <typename U>
    struct has_get<U, std::void_t<typename U::allocator_type,
                                  decltype(std::declval<const U&>().get_allocator())>>
        : std::true_type {};

public:
    using type = typename extract_type<T>::type;

    static type get(const T& t, const Allocator& a = Allocator()) noexcept {
        if constexpr (has_get<T>::value) {
            return t.get_allocator();
        } else {
            (void)t;
            return a;
        }
    }
};

template <typename T, typename Allocator = std::allocator<void>>
using associated_allocator_t = typename associated_allocator<T, Allocator>::type;

template <typename T>
inline associated_allocator_t<T> get_associated_allocator(const T& t) noexcept {
    return associated_allocator<T>::get(t);
}

template <typename T, typename Allocator>
inline associated_allocator_t<T, Allocator> get_associated_allocator(
    const T& t, const Allocator& a) noexcept {
    return associated_allocator<T, Allocator>::get(t, a);
}

} // namespace asio

#endif // ASIO_ASSOCIATED_ALLOCATOR_HPP
