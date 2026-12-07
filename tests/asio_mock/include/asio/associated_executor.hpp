#ifndef ASIO_ASSOCIATED_EXECUTOR_HPP
#define ASIO_ASSOCIATED_EXECUTOR_HPP

#include <asio/system_executor.hpp>
#include <type_traits>

namespace asio {

template <typename T, typename Executor = system_executor>
struct associated_executor {
private:
    template <typename U, typename = void>
    struct extract_type {
        using type = Executor;
    };
    template <typename U>
    struct extract_type<U, std::void_t<typename U::executor_type>> {
        using type = typename U::executor_type;
    };

    template <typename U, typename = void>
    struct has_get : std::false_type {};
    template <typename U>
    struct has_get<U, std::void_t<typename U::executor_type,
                                  decltype(std::declval<const U&>().get_executor())>>
        : std::true_type {};

public:
    using type = typename extract_type<T>::type;

    static type get(const T& t, const Executor& ex = Executor()) noexcept {
        if constexpr (has_get<T>::value) {
            return t.get_executor();
        } else {
            (void)t;
            return ex;
        }
    }
};

template <typename T, typename Executor = system_executor>
using associated_executor_t = typename associated_executor<T, Executor>::type;

template <typename T>
inline associated_executor_t<T> get_associated_executor(const T& t) noexcept {
    return associated_executor<T>::get(t);
}

template <typename T, typename Executor>
inline associated_executor_t<T, Executor> get_associated_executor(
    const T& t, const Executor& ex) noexcept {
    return associated_executor<T, Executor>::get(t, ex);
}

} // namespace asio

#endif // ASIO_ASSOCIATED_EXECUTOR_HPP
