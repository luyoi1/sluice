#ifndef ASIO_REDIRECT_ERROR_HPP
#define ASIO_REDIRECT_ERROR_HPP

#include <asio/associated_allocator.hpp>
#include <asio/associated_cancellation_slot.hpp>
#include <asio/associated_executor.hpp>
#include <asio/async_result.hpp>
#include <asio/system_error.hpp>
#include <type_traits>
#include <utility>

namespace asio {

template <typename CompletionToken>
class redirect_error_t {
public:
    CompletionToken token_;
    std::error_code& ec_;

    template <typename T>
    redirect_error_t(T&& t, std::error_code& ec)
        : token_(std::forward<T>(t)), ec_(ec) {}
};

template <typename CompletionToken>
inline redirect_error_t<std::decay_t<CompletionToken>>
redirect_error(CompletionToken&& token, std::error_code& ec) {
    return redirect_error_t<std::decay_t<CompletionToken>>(std::forward<CompletionToken>(token), ec);
}

template <typename Token, typename Executor>
struct associated_executor<redirect_error_t<Token>, Executor> {
    using type = associated_executor_t<Token, Executor>;
    static type get(const redirect_error_t<Token>& t, const Executor& ex = Executor()) noexcept {
        return get_associated_executor(t.token_, ex);
    }
};

template <typename Token, typename Allocator>
struct associated_allocator<redirect_error_t<Token>, Allocator> {
    using type = associated_allocator_t<Token, Allocator>;
    static type get(const redirect_error_t<Token>& t, const Allocator& a = Allocator()) noexcept {
        return get_associated_allocator(t.token_, a);
    }
};

template <typename Token, typename CancellationSlot>
struct associated_cancellation_slot<redirect_error_t<Token>, CancellationSlot> {
    using type = associated_cancellation_slot_t<Token, CancellationSlot>;
    static type get(const redirect_error_t<Token>& t, const CancellationSlot& s = CancellationSlot()) noexcept {
        return get_associated_cancellation_slot(t.token_, s);
    }
};

namespace detail {
template <typename Handler>
struct redirect_error_handler {
    Handler handler_;
    std::error_code& ec_;

    using executor_type = associated_executor_t<Handler>;
    using allocator_type = associated_allocator_t<Handler>;
    using cancellation_slot_type = associated_cancellation_slot_t<Handler>;

    executor_type get_executor() const noexcept { return get_associated_executor(handler_); }
    allocator_type get_allocator() const noexcept { return get_associated_allocator(handler_); }
    cancellation_slot_type get_cancellation_slot() const noexcept { return get_associated_cancellation_slot(handler_); }

    template <typename... Args>
    void operator()(const std::error_code& ec, Args&&... args) {
        ec_ = ec;
        std::move(handler_)(std::forward<Args>(args)...);
    }
};

template <typename Sig>
struct redirect_error_signature;

template <typename R, typename... Args>
struct redirect_error_signature<R(std::error_code, Args...)> {
    using type = R(Args...);
};

template <typename R, typename... Args>
struct redirect_error_signature<R(const std::error_code&, Args...)> {
    using type = R(Args...);
};
} // namespace detail

template <typename CompletionToken, typename Signature>
class async_result<redirect_error_t<CompletionToken>, Signature> {
public:
    using redirected_sig = typename detail::redirect_error_signature<Signature>::type;

    template <typename Initiation>
    struct init_wrapper {
        std::error_code& ec;
        Initiation init;

        template <typename Handler, typename... Args>
        void operator()(Handler&& h, Args&&... args) && {
            std::move(init)(
                detail::redirect_error_handler<std::decay_t<Handler>>{std::forward<Handler>(h), ec},
                std::forward<Args>(args)...);
        }

        template <typename Handler, typename... Args>
        void operator()(Handler&& h, Args&&... args) const & {
            init(
                detail::redirect_error_handler<std::decay_t<Handler>>{std::forward<Handler>(h), ec},
                std::forward<Args>(args)...);
        }
    };

    template <typename Initiation, typename RawToken, typename... Args>
    static auto initiate(Initiation&& initiation, RawToken&& token, Args&&... args)
        -> decltype(async_result<std::decay_t<CompletionToken>, redirected_sig>::initiate(
            init_wrapper<std::decay_t<Initiation>>{token.ec_, std::forward<Initiation>(initiation)},
            std::forward<RawToken>(token).token_,
            std::forward<Args>(args)...)) {
        return async_result<std::decay_t<CompletionToken>, redirected_sig>::initiate(
            init_wrapper<std::decay_t<Initiation>>{token.ec_, std::forward<Initiation>(initiation)},
            std::forward<RawToken>(token).token_,
            std::forward<Args>(args)...);
    }
};

} // namespace asio

#endif // ASIO_REDIRECT_ERROR_HPP
