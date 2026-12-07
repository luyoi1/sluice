#ifndef ASIO_ASYNC_RESULT_HPP
#define ASIO_ASYNC_RESULT_HPP

#include <asio/version.hpp>
#include <type_traits>
#include <utility>

namespace asio {

template <typename CompletionToken, typename... Signatures>
class async_result {
public:
    using completion_handler_type = std::decay_t<CompletionToken>;
    using return_type = void;

    template <typename Initiation, typename RawCompletionToken, typename... Args>
    static return_type initiate(Initiation&& initiation, RawCompletionToken&& token, Args&&... args) {
        std::forward<Initiation>(initiation)(
            std::forward<RawCompletionToken>(token), std::forward<Args>(args)...);
    }
};

template <typename CompletionToken, typename... Signatures, typename Initiation, typename... Args>
inline auto async_initiate(Initiation&& initiation, CompletionToken& token, Args&&... args)
    -> decltype(async_result<std::decay_t<CompletionToken>, Signatures...>::initiate(
        std::forward<Initiation>(initiation),
        std::forward<CompletionToken>(token),
        std::forward<Args>(args)...)) {
    return async_result<std::decay_t<CompletionToken>, Signatures...>::initiate(
        std::forward<Initiation>(initiation),
        std::forward<CompletionToken>(token),
        std::forward<Args>(args)...);
}

template <typename T, typename = void>
struct completion_signature_of {
    using type = void();
};

template <typename T>
struct completion_signature_of<T, std::void_t<typename T::completion_signature_type>> {
    using type = typename T::completion_signature_type;
};

template <typename T>
using completion_signature_of_t = typename completion_signature_of<std::decay_t<T>>::type;

} // namespace asio

#endif // ASIO_ASYNC_RESULT_HPP
