#ifndef ASIO_POST_HPP
#define ASIO_POST_HPP

#include <asio/associated_allocator.hpp>
#include <asio/associated_executor.hpp>
#include <asio/execution.hpp>
#include <asio/execution_context.hpp>
#include <asio/prefer.hpp>
#include <type_traits>
#include <utility>

namespace asio {

template <typename Executor, typename CompletionToken>
inline void post(const Executor& ex, CompletionToken&& token) {
    auto alloc = get_associated_allocator(token);
    auto ex1 = ::asio::prefer(ex, execution::blocking.never);
    auto ex2 = ::asio::prefer(ex1, execution::allocator(alloc));
    ex2.execute(std::forward<CompletionToken>(token));
}

template <typename ExecutionContext, typename CompletionToken,
          typename = std::enable_if_t<std::is_convertible_v<ExecutionContext&, execution_context&>>>
inline void post(ExecutionContext& ctx, CompletionToken&& token) {
    ::asio::post(ctx.get_executor(), std::forward<CompletionToken>(token));
}

template <typename CompletionToken>
inline void post(CompletionToken&& token) {
    auto ex = get_associated_executor(token);
    ::asio::post(ex, std::forward<CompletionToken>(token));
}

} // namespace asio

#endif // ASIO_POST_HPP
