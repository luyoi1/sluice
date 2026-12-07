#ifndef ASIO_AS_TUPLE_HPP
#define ASIO_AS_TUPLE_HPP

#include <asio/associated_allocator.hpp>
#include <asio/associated_cancellation_slot.hpp>
#include <asio/associated_executor.hpp>
#include <asio/async_result.hpp>
#include <tuple>
#include <type_traits>
#include <utility>

namespace asio {

template <typename CompletionToken>
class as_tuple_t {
public:
    CompletionToken token_;

    template <typename T>
    explicit as_tuple_t(T&& t) : token_(std::forward<T>(t)) {}
};

template <typename CompletionToken>
inline as_tuple_t<std::decay_t<CompletionToken>> as_tuple(CompletionToken&& token) {
    return as_tuple_t<std::decay_t<CompletionToken>>(std::forward<CompletionToken>(token));
}

template <typename Token, typename Executor>
struct associated_executor<as_tuple_t<Token>, Executor> {
    using type = associated_executor_t<Token, Executor>;
    static type get(const as_tuple_t<Token>& t, const Executor& ex = Executor()) noexcept {
        return get_associated_executor(t.token_, ex);
    }
};

template <typename Token, typename Allocator>
struct associated_allocator<as_tuple_t<Token>, Allocator> {
    using type = associated_allocator_t<Token, Allocator>;
    static type get(const as_tuple_t<Token>& t, const Allocator& a = Allocator()) noexcept {
        return get_associated_allocator(t.token_, a);
    }
};

template <typename Token, typename CancellationSlot>
struct associated_cancellation_slot<as_tuple_t<Token>, CancellationSlot> {
    using type = associated_cancellation_slot_t<Token, CancellationSlot>;
    static type get(const as_tuple_t<Token>& t, const CancellationSlot& s = CancellationSlot()) noexcept {
        return get_associated_cancellation_slot(t.token_, s);
    }
};

namespace detail {
template <typename Handler>
struct as_tuple_handler {
    Handler handler_;

    using executor_type = associated_executor_t<Handler>;
    using allocator_type = associated_allocator_t<Handler>;
    using cancellation_slot_type = associated_cancellation_slot_t<Handler>;

    executor_type get_executor() const noexcept { return get_associated_executor(handler_); }
    allocator_type get_allocator() const noexcept { return get_associated_allocator(handler_); }
    cancellation_slot_type get_cancellation_slot() const noexcept { return get_associated_cancellation_slot(handler_); }

    template <typename... Args>
    void operator()(Args&&... args) {
        std::move(handler_)(std::tuple<std::decay_t<Args>...>(std::forward<Args>(args)...));
    }
};

template <typename Sig>
struct as_tuple_signature;

template <typename R, typename... Args>
struct as_tuple_signature<R(Args...)> {
    using type = R(std::tuple<std::decay_t<Args>...>);
};
} // namespace detail

template <typename CompletionToken, typename Signature>
class async_result<as_tuple_t<CompletionToken>, Signature> {
public:
    using tuple_sig = typename detail::as_tuple_signature<Signature>::type;

    template <typename Initiation>
    struct init_wrapper {
        Initiation init;

        template <typename Handler, typename... Args>
        void operator()(Handler&& h, Args&&... args) && {
            std::move(init)(
                detail::as_tuple_handler<std::decay_t<Handler>>{std::forward<Handler>(h)},
                std::forward<Args>(args)...);
        }

        template <typename Handler, typename... Args>
        void operator()(Handler&& h, Args&&... args) const & {
            init(
                detail::as_tuple_handler<std::decay_t<Handler>>{std::forward<Handler>(h)},
                std::forward<Args>(args)...);
        }
    };

    template <typename Initiation, typename RawToken, typename... Args>
    static auto initiate(Initiation&& initiation, RawToken&& token, Args&&... args)
        -> decltype(async_result<std::decay_t<CompletionToken>, tuple_sig>::initiate(
            init_wrapper<std::decay_t<Initiation>>{std::forward<Initiation>(initiation)},
            std::forward<RawToken>(token).token_,
            std::forward<Args>(args)...)) {
        return async_result<std::decay_t<CompletionToken>, tuple_sig>::initiate(
            init_wrapper<std::decay_t<Initiation>>{std::forward<Initiation>(initiation)},
            std::forward<RawToken>(token).token_,
            std::forward<Args>(args)...);
    }
};

} // namespace asio

#endif // ASIO_AS_TUPLE_HPP
