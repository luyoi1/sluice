#ifndef SLUICE_EXECUTION_ALGORITHMS_HPP
#define SLUICE_EXECUTION_ALGORITHMS_HPP

// Sluice P2300 sync_wait with Non-Blocking Callback Law Guard & B02 Retirement Barrier.

#include <atomic>
#include <cstdint>
#include <tuple>
#include <type_traits>
#include <utility>

#include <sluice/execution/combinators.hpp>
#include <sluice/execution/core.hpp>
#include <sluice/execution/senders.hpp>

namespace sluice {
namespace execution {

// ============================================================================
// 8. sync_wait with Non-Blocking Callback Law Guard & B02 Retirement Barrier
// ============================================================================

namespace detail {

template <typename ResultT>
struct SyncWaitState {
    SlotStorage<ResultT>   result{};
    std::atomic<uint32_t>  done{0u};
    std::atomic<uint32_t>  notifier_retired{0u};
    std::atomic<uint32_t>* wake_epoch = nullptr;

    void finish() noexcept {
        std::atomic<uint32_t>* const epoch = wake_epoch;
        done.store(1u, std::memory_order_release);
        if (epoch != nullptr) {
            epoch->fetch_add(1u, std::memory_order_seq_cst);
            wake_notify_all_u32(*epoch);
        } else {
            wake_notify_one_u32(done);
        }
        notifier_retired.store(1u, std::memory_order_release);
    }

    void wait_retired() const noexcept {
        while (notifier_retired.load(std::memory_order_acquire) == 0u) {
            cpu_relax();
        }
    }
};

template <typename ResultT>
struct SyncWaitReceiver {
    using receiver_concept = receiver_t;

    SyncWaitState<ResultT>* state = nullptr;

    void set_value() && noexcept {
        if constexpr (std::is_same_v<ResultT, Status>) {
            state->result.emplace(Status::ok());
        } else {
            state->result.emplace(ResultT{});
        }
        state->finish();
    }

    template <typename T>
    void set_value(T&& v) && noexcept {
        state->result.emplace(in_place, std::forward<T>(v));
        state->finish();
    }

    template <typename T0, typename T1, typename... Rest>
    void set_value(T0&& v0, T1&& v1, Rest&&... rest) && noexcept {
        state->result.emplace(
            in_place,
            std::make_tuple(
                std::forward<T0>(v0),
                std::forward<T1>(v1),
                std::forward<Rest>(rest)...));
        state->finish();
    }

    void set_error(Error e) && noexcept {
        if constexpr (std::is_same_v<ResultT, Status>) {
            state->result.emplace(Status(e));
        } else {
            state->result.emplace(unexpect, e);
        }
        state->finish();
    }

    void set_stopped() && noexcept {
        if constexpr (std::is_same_v<ResultT, Status>) {
            state->result.emplace(Status(Error::cancelled));
        } else {
            state->result.emplace(unexpect, Error::cancelled);
        }
        state->finish();
    }
};

[[nodiscard]] inline bool sync_wait_would_deadlock() noexcept {
    const uint32_t flags = slc_thread_context_flags();
    constexpr uint32_t kForbidden =
        SLC_THREAD_CTX_IN_WORKER | SLC_THREAD_CTX_IN_CALLBACK | SLC_THREAD_CTX_IN_TIMER;
    return (flags & kForbidden) != 0u || tls_exec_cq_drain_depth() > 0u;
}

template <typename ResultT>
[[nodiscard]] inline ResultT make_sync_wait_error(Error e) noexcept {
    if constexpr (std::is_same_v<ResultT, Status>) {
        return Status(e);
    } else {
        return ResultT(unexpect, e);
    }
}

} // namespace detail

template <sender S>
[[nodiscard]] inline auto sync_wait(S&& sndr) noexcept
    -> detail::SyncWaitResultOf<std::remove_cvref_t<S>> {
    using ResultT = detail::SyncWaitResultOf<std::remove_cvref_t<S>>;
    if (detail::sync_wait_would_deadlock()) {
        return detail::make_sync_wait_error<ResultT>(Error::would_deadlock);
    }

    detail::SyncWaitState<ResultT> state{};
    auto op = connect(std::forward<S>(sndr), detail::SyncWaitReceiver<ResultT>{&state});
    start(op);

    while (state.done.load(std::memory_order_acquire) == 0u) {
        detail::wait_u32_eq(state.done, 0u);
    }
    state.wait_retired();
    return state.result.take();
}

template <sender S>
[[nodiscard]] inline auto sync_wait(S&& sndr, ExecutionCqDispatcher& cq_disp) noexcept
    -> detail::SyncWaitResultOf<std::remove_cvref_t<S>> {
    using ResultT = detail::SyncWaitResultOf<std::remove_cvref_t<S>>;
    if (detail::sync_wait_would_deadlock()) {
        return detail::make_sync_wait_error<ResultT>(Error::would_deadlock);
    }
    if (!cq_disp.valid()) {
        return detail::make_sync_wait_error<ResultT>(Error::invalid_arg);
    }

    detail::SyncWaitState<ResultT> state{};
    state.wake_epoch = &cq_disp.wake_epoch();
    auto op = connect(std::forward<S>(sndr), detail::SyncWaitReceiver<ResultT>{&state});
    start(op);

    while (state.done.load(std::memory_order_acquire) == 0u) {
        const auto d_exp = cq_disp.drain_once();
        if (!d_exp.has_value()) {
            if (state.done.load(std::memory_order_acquire) != 0u) {
                break;
            }
            detail::cpu_relax();
        }
        if (state.done.load(std::memory_order_acquire) == 0u) {
            detail::cpu_relax();
        }
    }
    state.wait_retired();
    return state.result.take();
}


} // namespace execution
} // namespace sluice

#endif // SLUICE_EXECUTION_ALGORITHMS_HPP
