#ifndef ASIO_DEFERRED_HPP
#define ASIO_DEFERRED_HPP

#include <asio/async_result.hpp>
#include <tuple>
#include <type_traits>
#include <utility>

namespace asio {

struct deferred_t {
    constexpr deferred_t() noexcept = default;
};

inline constexpr deferred_t deferred{};

template <typename Signature, typename Initiation, typename... Args>
class deferred_async_operation {
public:
    using completion_signature_type = Signature;

    template <typename I, typename... A>
    explicit deferred_async_operation(I&& init, A&&... args)
        : init_(std::forward<I>(init)), args_(std::forward<A>(args)...) {}

    template <typename CompletionToken>
    auto operator()(CompletionToken&& token) && {
        return call_impl(std::move(init_), std::move(args_), std::forward<CompletionToken>(token),
                         std::index_sequence_for<Args...>{});
    }

    template <typename CompletionToken, typename Dummy = Initiation,
              typename = std::enable_if_t<std::is_copy_constructible_v<Dummy>>>
    auto operator()(CompletionToken&& token) const & {
        auto init_copy = init_;
        auto args_copy = args_;
        return call_impl(std::move(init_copy), std::move(args_copy), std::forward<CompletionToken>(token),
                         std::index_sequence_for<Args...>{});
    }

private:
    template <typename I, typename TupleT, typename CompletionToken, std::size_t... Idx>
    static auto call_impl(I&& init, TupleT&& args, CompletionToken&& token, std::index_sequence<Idx...>) {
        using TokT = std::decay_t<CompletionToken>;
        return async_result<TokT, Signature>::initiate(
            std::forward<I>(init),
            std::forward<CompletionToken>(token),
            std::get<Idx>(std::forward<TupleT>(args))...);
    }

    Initiation init_;
    std::tuple<Args...> args_;
};

template <typename T>
struct is_deferred : std::false_type {};

template <typename Sig, typename Init, typename... Args>
struct is_deferred<deferred_async_operation<Sig, Init, Args...>> : std::true_type {};

template <typename Signature>
class async_result<deferred_t, Signature> {
public:
    template <typename Initiation, typename... Args>
    static auto initiate(Initiation&& initiation, deferred_t, Args&&... args) {
        return deferred_async_operation<Signature, std::decay_t<Initiation>, std::decay_t<Args>...>(
            std::forward<Initiation>(initiation), std::forward<Args>(args)...);
    }
};

} // namespace asio

#endif // ASIO_DEFERRED_HPP
