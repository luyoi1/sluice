#ifndef SLUICE_EXECUTION_CORO_HPP
#define SLUICE_EXECUTION_CORO_HPP

// v1.3.0 Standalone Opt-In Bridge between <sluice/execution.hpp> (P2300 Senders)
// and <sluice/cxx/coro/task.hpp> (C++20 Coroutines).
//
// Kept strictly separate from <sluice/execution.hpp> so <sluice/execution.hpp>
// retains zero <coroutine> dependency.
//
// Strictly header-only, 0-ABI, zero exceptions, zero RTTI, zero heap allocations.
// Bidirectional cancellation propagation:
//   - as_awaitable(sender): CoroEnv::cancel -> inplace_stop_token
//   - from_task(Task<T>):   get_stop_token(get_env(rcvr)) -> CoroEnv::cancel

#include <atomic>
#include <coroutine>
#include <tuple>
#include <type_traits>
#include <utility>

#include <sluice/cxx/coro/task.hpp>
#include <sluice/execution.hpp>

namespace sluice {
namespace execution {

namespace detail {

// --- as_awaitable(sender) ---

template <typename Sndr>
class [[nodiscard]] SenderAwaiter : public ::sluice::cxx::coro::detail::EnvAwareTag {
    using EnvT    = prop<get_stop_token_t, inplace_stop_token>;
    using ResultT = SyncWaitResultOf<Sndr, EnvT>;

    struct BridgeReceiver {
        using receiver_concept = receiver_t;
        SenderAwaiter* aw;

        [[nodiscard]] constexpr EnvT get_env() const noexcept {
            return EnvT{get_stop_token, aw->stop_src_.get_token()};
        }

        void set_value() && noexcept {
            if constexpr (std::is_same_v<ResultT, Status>) {
                aw->result_.emplace(Status::ok());
            } else {
                aw->result_.emplace(ResultT{});
            }
            aw->on_complete();
        }

        template <typename T>
        void set_value(T&& v) && noexcept {
            aw->result_.emplace(in_place, std::forward<T>(v));
            aw->on_complete();
        }

        template <typename T0, typename T1, typename... Rest>
        void set_value(T0&& v0, T1&& v1, Rest&&... rest) && noexcept {
            aw->result_.emplace(
                in_place,
                std::make_tuple(
                    std::forward<T0>(v0),
                    std::forward<T1>(v1),
                    std::forward<Rest>(rest)...));
            aw->on_complete();
        }

        void set_error(Error e) && noexcept {
            if constexpr (std::is_same_v<ResultT, Status>) {
                aw->result_.emplace(Status(e));
            } else {
                aw->result_.emplace(unexpect, e);
            }
            aw->on_complete();
        }

        template <typename E>
            requires (!std::is_same_v<std::remove_cvref_t<E>, Error>)
        void set_error(E&&) && noexcept {
            if constexpr (std::is_same_v<ResultT, Status>) {
                aw->result_.emplace(Status(Error::internal));
            } else {
                aw->result_.emplace(unexpect, Error::internal);
            }
            aw->on_complete();
        }

        void set_stopped() && noexcept {
            if constexpr (std::is_same_v<ResultT, Status>) {
                aw->result_.emplace(Status(Error::cancelled));
            } else {
                aw->result_.emplace(unexpect, Error::cancelled);
            }
            aw->on_complete();
        }
    };

    using OpT = decltype(connect(std::declval<Sndr>(), std::declval<BridgeReceiver>()));

    static void on_coro_cancel(void* ctx) noexcept {
        auto* self = static_cast<SenderAwaiter*>(ctx);
        (void)self->stop_src_.request_stop();
    }

    void on_complete() noexcept {
        // state_: 0 = starting, 1 = suspended (caller waiting), 2 = completed synchronously
        const uint8_t prev = state_.exchange(2u, std::memory_order_acq_rel);
        if (prev == 1u) {
            caller_.resume();
        }
    }

public:
    using result_type = ResultT;

    explicit SenderAwaiter(Sndr&& sndr) noexcept(std::is_nothrow_move_constructible_v<Sndr>)
        : op_(connect(std::move(sndr), BridgeReceiver{this})) {}

    SenderAwaiter(const SenderAwaiter&) = delete;
    SenderAwaiter& operator=(const SenderAwaiter&) = delete;
    SenderAwaiter(SenderAwaiter&&) = delete;
    SenderAwaiter& operator=(SenderAwaiter&&) = delete;

    ~SenderAwaiter() noexcept {
        cancel_node_.unregister();
    }

    void bind_parent_env(const ::sluice::cxx::coro::CoroEnv* env) noexcept {
        parent_env_ = env;
    }

    [[nodiscard]] constexpr bool await_ready() const noexcept { return false; }

    [[nodiscard]] bool await_suspend(std::coroutine_handle<> caller) noexcept {
        caller_ = caller;
        if (parent_env_ != nullptr && parent_env_->cancel.valid()) {
            if (!cancel_node_.try_register(
                    parent_env_->cancel, &SenderAwaiter::on_coro_cancel, this)) {
                (void)stop_src_.request_stop();
            }
        }
        ::sluice::execution::start(op_);
        uint8_t expected = 0u;
        // If on_complete() already set state_ to 2, resume caller immediately without suspending.
        return state_.compare_exchange_strong(
            expected, 1u, std::memory_order_acq_rel, std::memory_order_acquire);
    }

    [[nodiscard]] ResultT await_resume() noexcept {
        cancel_node_.unregister();
        return result_.take();
    }

private:
    const ::sluice::cxx::coro::CoroEnv*  parent_env_ = nullptr;
    std::coroutine_handle<>              caller_{};
    inplace_stop_source                  stop_src_{};
    ::sluice::cxx::coro::CancelCallbackNode cancel_node_{};
    SlotStorage<ResultT>                 result_{};
    std::atomic<uint8_t>                 state_{0u};
    OpT                                  op_;
};

// --- from_task(coro::Task<T>) ---

template <typename T>
struct TaskSenderSigs {
    using type = completion_signatures<set_value_t(T), set_error_t(Error), set_stopped_t()>;
};

template <>
struct TaskSenderSigs<void> {
    using type = completion_signatures<set_value_t(), set_error_t(Error), set_stopped_t()>;
};

template <typename T, typename Rcvr>
class TaskSenderOp {
    using ParentEnv = std::remove_cvref_t<env_of_t<Rcvr>>;
    using ParentST  = stop_token_of_t<ParentEnv>;
    using HandleT   = typename ::sluice::cxx::coro::Task<T>::handle_type;

    struct ForwardStop {
        ::sluice::cxx::coro::CancelSource* src;
        void operator()() const noexcept {
            (void)src->request_cancel(Error::cancelled);
        }
    };

    static std::coroutine_handle<> on_task_finished(
        void* slot_ctx, std::coroutine_handle<> self_erased) noexcept {
        auto* op = static_cast<TaskSenderOp*>(slot_ctx);
        auto h = HandleT::from_address(self_erased.address());
        op->stop_cb_.reset();
        if constexpr (std::is_void_v<T>) {
            h.destroy();
            op->handle_ = {};
            if (op->cancel_src_.is_cancelled()) {
                ::sluice::execution::set_stopped(std::move(op->rcvr_));
            } else {
                ::sluice::execution::set_value(std::move(op->rcvr_));
            }
        } else {
            T val = h.promise().take_result();
            h.destroy();
            op->handle_ = {};
            ::sluice::execution::set_value(std::move(op->rcvr_), std::move(val));
        }
        return std::noop_coroutine();
    }

public:
    using operation_state_concept = operation_state_t;

    TaskSenderOp(::sluice::cxx::coro::Task<T>&& task, Rcvr&& rcvr) noexcept
        : alloc_failed_(::sluice::cxx::coro::detail::TaskAccess::take_alloc_failed(task)),
          handle_(::sluice::cxx::coro::detail::TaskAccess::release_handle(task)),
          rcvr_(std::move(rcvr)) {}

    TaskSenderOp(const TaskSenderOp&) = delete;
    TaskSenderOp& operator=(const TaskSenderOp&) = delete;
    TaskSenderOp(TaskSenderOp&&) = delete;
    TaskSenderOp& operator=(TaskSenderOp&&) = delete;

    ~TaskSenderOp() noexcept {
        stop_cb_.reset();
        if (handle_ != nullptr) {
            handle_.destroy();
            handle_ = {};
        }
    }

    void start() noexcept {
        if (alloc_failed_) {
            ::sluice::execution::set_error(std::move(rcvr_), Error::no_mem);
            return;
        }
        if (handle_ == nullptr) {
            ::sluice::execution::set_error(std::move(rcvr_), Error::invalid_arg);
            return;
        }
        const auto parent_st = get_stop_token(get_env(rcvr_));
        if (parent_st.stop_requested()) {
            handle_.destroy();
            handle_ = {};
            ::sluice::execution::set_stopped(std::move(rcvr_));
            return;
        }
        env_.cancel = cancel_src_.token();
        stop_cb_.emplace(parent_st, ForwardStop{&cancel_src_});
        handle_.promise().set_env(&env_);
        handle_.promise().bind_group_child(
            ::sluice::cxx::coro::detail::GroupChildHook{&TaskSenderOp::on_task_finished, this});
        handle_.resume();
    }

private:
    bool                              alloc_failed_ = false;
    HandleT                           handle_{};
    ::sluice::cxx::coro::CancelSource cancel_src_{};
    ::sluice::cxx::coro::CoroEnv      env_{};
    SLUICE_EXEC_NO_UNIQUE_ADDRESS StopCallbackSlot<ParentST, ForwardStop> stop_cb_{};
    Rcvr                              rcvr_;
};

template <typename T>
class TaskSender {
public:
    using sender_concept = sender_t;

    explicit TaskSender(::sluice::cxx::coro::Task<T>&& task) noexcept
        : task_(std::move(task)) {}

    TaskSender(const TaskSender&) = delete;
    TaskSender& operator=(const TaskSender&) = delete;
    TaskSender(TaskSender&&) noexcept = default;
    TaskSender& operator=(TaskSender&&) noexcept = default;

    [[nodiscard]] static constexpr auto get_completion_signatures() noexcept
        -> typename TaskSenderSigs<T>::type {
        return {};
    }

    template <typename Env>
    [[nodiscard]] static constexpr auto get_completion_signatures(Env&&) noexcept
        -> typename TaskSenderSigs<T>::type {
        return {};
    }

    template <receiver R>
    [[nodiscard]] TaskSenderOp<T, std::remove_cvref_t<R>> connect(R&& r) && noexcept {
        return TaskSenderOp<T, std::remove_cvref_t<R>>(std::move(task_), std::forward<R>(r));
    }

private:
    ::sluice::cxx::coro::Task<T> task_;
};

} // namespace detail

template <sender S>
[[nodiscard]] inline detail::SenderAwaiter<std::remove_cvref_t<S>> as_awaitable(
    S&& sndr) noexcept(std::is_nothrow_constructible_v<std::remove_cvref_t<S>, S&&>) {
    return detail::SenderAwaiter<std::remove_cvref_t<S>>(std::forward<S>(sndr));
}

template <typename T>
[[nodiscard]] inline detail::TaskSender<T> from_task(
    ::sluice::cxx::coro::Task<T>&& task) noexcept {
    return detail::TaskSender<T>(std::move(task));
}

} // namespace execution
} // namespace sluice

#endif // SLUICE_EXECUTION_CORO_HPP
