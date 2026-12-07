#ifndef ASIO_EXECUTOR_WORK_GUARD_HPP
#define ASIO_EXECUTOR_WORK_GUARD_HPP

#include <asio/execution.hpp>
#include <asio/prefer.hpp>
#include <optional>
#include <type_traits>
#include <utility>

namespace asio {

template <typename Executor>
class executor_work_guard {
public:
    using executor_type = Executor;
    using tracked_executor_type = std::decay_t<decltype(
        ::asio::prefer(std::declval<const Executor&>(), execution::outstanding_work.tracked))>;

    explicit executor_work_guard(const Executor& ex) noexcept
        : ex_(ex), tracked_(::asio::prefer(ex, execution::outstanding_work.tracked)), owns_(true) {}

    executor_work_guard(const executor_work_guard& other) noexcept
        : ex_(other.ex_), tracked_(other.tracked_), owns_(other.owns_) {}

    executor_work_guard(executor_work_guard&& other) noexcept
        : ex_(std::move(other.ex_)), tracked_(std::move(other.tracked_)), owns_(other.owns_) {
        other.owns_ = false;
    }

    executor_work_guard& operator=(const executor_work_guard&) = delete;

    ~executor_work_guard() noexcept { reset(); }

    executor_type get_executor() const noexcept { return ex_; }
    bool owns_work() const noexcept { return owns_; }

    void reset() noexcept {
        if (owns_) {
            owns_ = false;
            tracked_.reset();
        }
    }

private:
    Executor ex_;
    std::optional<tracked_executor_type> tracked_;
    bool owns_ = false;
};

template <typename Executor>
inline executor_work_guard<Executor> make_work_guard(const Executor& ex) noexcept {
    return executor_work_guard<Executor>(ex);
}

template <typename ExecutionContext,
          typename = std::enable_if_t<std::is_convertible_v<ExecutionContext&, execution_context&>>>
inline executor_work_guard<typename ExecutionContext::executor_type>
make_work_guard(ExecutionContext& ctx) noexcept {
    return executor_work_guard<typename ExecutionContext::executor_type>(ctx.get_executor());
}

} // namespace asio

#endif // ASIO_EXECUTOR_WORK_GUARD_HPP
