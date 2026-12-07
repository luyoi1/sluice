#ifndef ASIO_ASSOCIATED_CANCELLATION_SLOT_HPP
#define ASIO_ASSOCIATED_CANCELLATION_SLOT_HPP

#include <asio/cancellation_signal.hpp>
#include <type_traits>

namespace asio {

template <typename T, typename CancellationSlot = cancellation_slot>
struct associated_cancellation_slot {
private:
    template <typename U, typename = void>
    struct extract_type {
        using type = CancellationSlot;
    };
    template <typename U>
    struct extract_type<U, std::void_t<typename U::cancellation_slot_type>> {
        using type = typename U::cancellation_slot_type;
    };

    template <typename U, typename = void>
    struct has_get : std::false_type {};
    template <typename U>
    struct has_get<U, std::void_t<typename U::cancellation_slot_type,
                                  decltype(std::declval<const U&>().get_cancellation_slot())>>
        : std::true_type {};

public:
    using type = typename extract_type<T>::type;

    static type get(const T& t, const CancellationSlot& s = CancellationSlot()) noexcept {
        if constexpr (has_get<T>::value) {
            return t.get_cancellation_slot();
        } else {
            (void)t;
            return s;
        }
    }
};

template <typename T, typename CancellationSlot = cancellation_slot>
using associated_cancellation_slot_t = typename associated_cancellation_slot<T, CancellationSlot>::type;

template <typename T>
inline associated_cancellation_slot_t<T> get_associated_cancellation_slot(const T& t) noexcept {
    return associated_cancellation_slot<T>::get(t);
}

template <typename T, typename CancellationSlot>
inline associated_cancellation_slot_t<T, CancellationSlot> get_associated_cancellation_slot(
    const T& t, const CancellationSlot& s) noexcept {
    return associated_cancellation_slot<T, CancellationSlot>::get(t, s);
}

} // namespace asio

#endif // ASIO_ASSOCIATED_CANCELLATION_SLOT_HPP
