#ifndef SLUICE_NET_TIMEOUT_HPP
#define SLUICE_NET_TIMEOUT_HPP

#include <sluice/cxx/coro.hpp>
#include <sluice/net/io_op.hpp>
#include <sluice/net/reactor.hpp>
#include <sluice/net/net_loop.hpp>

#include <atomic>
#include <coroutine>
#include <cstdint>
#include <type_traits>
#include <utility>

namespace sluice {
namespace net {

/**
 * Zero-extra-frame timeout wrapper for single Net IO awaiters on T_reactor.
 * Uses IoOpNode::complete_fn hook (Audit Fix N-2) and SLUICE_1.7 TimerBackendTraits.
 * Uses cxx::coro::DurationMs (Erratum N1).
 */
template <typename Backend, typename IoAwaiter>
class [[nodiscard]] NetOpTimeoutAwaiter : public cxx::coro::detail::EnvAwareTag {
    using OpT           = std::remove_cvref_t<IoAwaiter>;
    using ResultT       = typename OpT::result_type;
    using StorageT      = typename cxx::coro::TimerBackendTraits<Backend>::storage_type;
    using HandleT       = typename cxx::coro::TimerBackendTraits<Backend>::handle_type;
    using BackendParamT = std::conditional_t<std::is_same_v<Backend, cxx::EngineRef>,
                                             cxx::EngineRef, Backend&>;

    static_assert(alignof(StorageT) <= cxx::coro::kMaxFrameAlignment,
                  "TimerBackendTraits::storage_type alignment exceeds kMaxFrameAlignment (64B)");

public:
    NetOpTimeoutAwaiter(NetLoop& loop,
                        BackendParamT backend,
                        uint64_t delay_ms,
                        OpT&& op_awaiter,
                        cxx::coro::CancelToken parent_cancel) noexcept
        : loop_(&loop),
          reactor_(&loop.reactor()),
          backend_(backend),
          delay_ms_(delay_ms),
          parent_cancel_(parent_cancel),
          local_cancel_(),
          op_awaiter_(std::move(op_awaiter)) {}

    NetOpTimeoutAwaiter(const NetOpTimeoutAwaiter&) = delete;
    NetOpTimeoutAwaiter& operator=(const NetOpTimeoutAwaiter&) = delete;
    NetOpTimeoutAwaiter(NetOpTimeoutAwaiter&&) = delete;
    NetOpTimeoutAwaiter& operator=(NetOpTimeoutAwaiter&&) = delete;

    ~NetOpTimeoutAwaiter() noexcept {
        if (remaining_.load(std::memory_order_acquire) != 0u) {
            cxx::detail::fatal_dtor_error("NetOpTimeoutAwaiter", cxx::Error::busy);
        }
        env_cancel_reg_.unregister();
        parent_cancel_reg_.unregister();
    }

    void bind_parent_env(const cxx::coro::CoroEnv* env) noexcept {
        if (env != nullptr) {
            parent_env_cancel_ = env->cancel;
        }
    }

    [[nodiscard]] bool await_ready() noexcept {
        if (loop_ == nullptr || !loop_->valid() || !backend_.valid()) {
            result_.emplace(cxx::unexpect, cxx::Error::invalid_arg);
            return true;
        }
        if (loop_->is_fork_poisoned()) {
            result_.emplace(cxx::unexpect, cxx::Error::fork_poisoned);
            return true;
        }
        if (parent_cancel_.valid() && parent_cancel_.is_cancelled()) {
            result_.emplace(cxx::unexpect, parent_cancel_.reason());
            return true;
        }
        if (parent_env_cancel_.valid() && parent_env_cancel_.is_cancelled()) {
            result_.emplace(cxx::unexpect, parent_env_cancel_.reason());
            return true;
        }
        if (delay_ms_ == 0u) {
            result_.emplace(cxx::unexpect, cxx::Error::timeout);
            return true;
        }
        return false;
    }

    [[nodiscard]] bool await_suspend(std::coroutine_handle<> caller) noexcept {
        caller_ = caller;

        if (parent_env_cancel_.valid()) {
            if (!env_cancel_reg_.try_register(
                    parent_env_cancel_, &NetOpTimeoutAwaiter::on_env_cancel, this)) {
                (void)local_cancel_.request_cancel(parent_env_cancel_.reason());
            }
        }
        if (parent_cancel_.valid()) {
            if (!parent_cancel_reg_.try_register(
                    parent_cancel_, &NetOpTimeoutAwaiter::on_parent_cancel, this)) {
                (void)local_cancel_.request_cancel(parent_cancel_.reason());
            }
        }

        op_awaiter_.set_cancel_token(local_cancel_.token());
        if (op_awaiter_.await_ready()) {
            env_cancel_reg_.unregister();
            parent_cancel_reg_.unregister();
            store_mapped_result(op_awaiter_.await_resume());
            return false;
        }

        // N-2: Install completion hook so T_reactor does NOT destroy this awaiter
        // while slc-timer may concurrently invoke on_timer_cb.
        IoOpNode& node = op_awaiter_.op_node();
        node.complete_fn = &NetOpTimeoutAwaiter::on_op_complete;
        node.complete_ctx = this;

        reactor_->retain_external_ref();
        remaining_.store(2u, std::memory_order_release);

        const slc_err_t arm_rc = cxx::coro::TimerBackendTraits<Backend>::arm(
            *backend_.get(), delay_ms_, timer_storage_,
            &NetOpTimeoutAwaiter::on_timer_cb, this, timer_handle_);
        if (arm_rc != SLC_OK) {
            reactor_->release_external_ref();
            remaining_.store(0u, std::memory_order_release);
            node.complete_fn = nullptr;
            node.complete_ctx = nullptr;
            env_cancel_reg_.unregister();
            parent_cancel_reg_.unregister();
            result_.emplace(cxx::unexpect, cxx::from_raw_error(arm_rc));
            return false;
        }

        const bool op_suspended = op_awaiter_.await_suspend(caller_);
        if (!op_suspended) {
            node.complete_fn = nullptr;
            node.complete_ctx = nullptr;
            store_mapped_result(op_awaiter_.await_resume());
            op_done_.store(1u, std::memory_order_release);
            cancel_timer_once();
            const uint32_t prev = remaining_.fetch_sub(1u, std::memory_order_acq_rel);
            if (prev == 1u) {
                env_cancel_reg_.unregister();
                parent_cancel_reg_.unregister();
                return false;
            }
            return true;
        }
        return true;
    }

    [[nodiscard]] ResultT await_resume() noexcept {
        env_cancel_reg_.unregister();
        parent_cancel_reg_.unregister();
        if (result_.constructed()) {
            return result_.take();
        }
        return ResultT(cxx::unexpect, cxx::Error::internal);
    }

private:
    void store_mapped_result(ResultT&& r) noexcept {
        if (!r.has_value() && r.error() == cxx::Error::cancelled &&
            timed_out_.load(std::memory_order_acquire) != 0u) {
            result_.emplace(cxx::unexpect, cxx::Error::timeout);
        } else {
            result_.emplace(std::move(r));
        }
    }

    static void on_env_cancel(void* ctx) noexcept {
        auto* self = static_cast<NetOpTimeoutAwaiter*>(ctx);
        (void)self->local_cancel_.request_cancel(self->parent_env_cancel_.reason());
    }

    static void on_parent_cancel(void* ctx) noexcept {
        auto* self = static_cast<NetOpTimeoutAwaiter*>(ctx);
        (void)self->local_cancel_.request_cancel(self->parent_cancel_.reason());
    }

    void cancel_timer_once() noexcept {
        if (timer_cancel_claimed_.exchange(1u, std::memory_order_acq_rel) == 0u) {
            if (cxx::coro::TimerBackendTraits<Backend>::cancel(*backend_.get(), timer_handle_)) {
                reactor_->release_external_ref();
                (void)remaining_.fetch_sub(1u, std::memory_order_acq_rel);
            }
        }
    }

    static void on_op_complete(IoOpNode* op, void* ctx) noexcept {
        auto* self = static_cast<NetOpTimeoutAwaiter*>(ctx);
        op->complete_fn = nullptr;
        op->complete_ctx = nullptr;
        self->store_mapped_result(self->op_awaiter_.await_resume());
        self->op_done_.store(1u, std::memory_order_release);
        self->cancel_timer_once();
        const uint32_t prev = self->remaining_.fetch_sub(1u, std::memory_order_acq_rel);
        if (prev == 1u) {
            self->caller_.resume();
        }
    }

    static void on_timer_cb(void* ctx, slc_err_t /*ec*/) noexcept {
        auto* self = static_cast<NetOpTimeoutAwaiter*>(ctx);
        Reactor* const r = self->reactor_;
        self->timer_cancel_claimed_.store(1u, std::memory_order_release);
        if (self->op_done_.load(std::memory_order_acquire) == 0u) {
            self->timed_out_.store(1u, std::memory_order_release);
            (void)self->local_cancel_.request_cancel(cxx::Error::timeout);
        }
        const uint32_t prev = self->remaining_.fetch_sub(1u, std::memory_order_acq_rel);
        if (prev == 1u) {
            self->resume_node_.coro = self->caller_;
            r->post_resume(&self->resume_node_);
            // NEVER touch `self` after post_resume()!
        }
        // Final instruction strictly after notify_wake() inside post_resume().
        r->release_external_ref();
    }

    NetLoop*                                      loop_ = nullptr;
    Reactor*                                      reactor_ = nullptr;
    cxx::coro::detail::TimerBackendHolder<Backend> backend_;
    uint64_t                                      delay_ms_ = 0u;
    cxx::coro::CancelToken                        parent_cancel_{};
    cxx::coro::CancelToken                        parent_env_cancel_{};
    cxx::coro::CancelSource                       local_cancel_{};
    OpT                                           op_awaiter_;
    cxx::coro::detail::SlotStorage<ResultT>       result_{};
    StorageT                                      timer_storage_{};
    HandleT                                       timer_handle_{};
    NetResumeNode                                 resume_node_{};
    cxx::coro::CancelCallbackNode                 env_cancel_reg_{};
    cxx::coro::CancelCallbackNode                 parent_cancel_reg_{};
    std::coroutine_handle<>                       caller_{};
    std::atomic<uint8_t>                          op_done_{0u};
    std::atomic<uint8_t>                          timed_out_{0u};
    std::atomic<uint8_t>                          timer_cancel_claimed_{0u};
    std::atomic<uint32_t>                         remaining_{0u};
};

/**
 * Zero-hop Task<T> timeout executed directly on T_reactor via symmetric transfer.
 */
template <typename Backend, typename T>
class [[nodiscard]] NetTaskTimeoutAwaiter : public cxx::coro::detail::EnvAwareTag {
    using ResultT       = cxx::coro::WhenAllSlotResult<T>;
    using StorageT      = typename cxx::coro::TimerBackendTraits<Backend>::storage_type;
    using HandleT       = typename cxx::coro::TimerBackendTraits<Backend>::handle_type;
    using BackendParamT = std::conditional_t<std::is_same_v<Backend, cxx::EngineRef>,
                                             cxx::EngineRef, Backend&>;

    static_assert(alignof(StorageT) <= cxx::coro::kMaxFrameAlignment,
                  "TimerBackendTraits::storage_type alignment exceeds kMaxFrameAlignment (64B)");

public:
    NetTaskTimeoutAwaiter(NetLoop& loop,
                          BackendParamT backend,
                          uint64_t delay_ms,
                          cxx::coro::Task<T>&& task,
                          cxx::coro::CancelToken parent_cancel) noexcept
        : loop_(&loop),
          reactor_(&loop.reactor()),
          backend_(backend),
          delay_ms_(delay_ms),
          parent_cancel_(parent_cancel),
          task_(std::move(task)) {}

    NetTaskTimeoutAwaiter(const NetTaskTimeoutAwaiter&) = delete;
    NetTaskTimeoutAwaiter& operator=(const NetTaskTimeoutAwaiter&) = delete;
    NetTaskTimeoutAwaiter(NetTaskTimeoutAwaiter&&) = delete;
    NetTaskTimeoutAwaiter& operator=(NetTaskTimeoutAwaiter&&) = delete;

    ~NetTaskTimeoutAwaiter() noexcept {
        if (remaining_.load(std::memory_order_acquire) != 0u) {
            cxx::detail::fatal_dtor_error("NetTaskTimeoutAwaiter", cxx::Error::busy);
        }
        if (finished_child_) {
            finished_child_.destroy();
            finished_child_ = {};
        }
        env_cancel_reg_.unregister();
        parent_cancel_reg_.unregister();
    }

    void bind_parent_env(const cxx::coro::CoroEnv* env) noexcept {
        if (env != nullptr) {
            child_env_ = *env;
            parent_env_cancel_ = env->cancel;
        }
    }

    [[nodiscard]] bool await_ready() noexcept {
        if (loop_ == nullptr || !loop_->valid() || !backend_.valid()) {
            abort_task(cxx::Error::invalid_arg);
            return true;
        }
        if (loop_->is_fork_poisoned()) {
            abort_task(cxx::Error::fork_poisoned);
            return true;
        }
        if (cxx::coro::detail::TaskAccess::alloc_failed(task_)) {
            abort_task(cxx::Error::no_mem);
            return true;
        }
        if (!task_.valid()) {
            abort_task(cxx::Error::invalid_arg);
            return true;
        }
        if (parent_cancel_.valid() && parent_cancel_.is_cancelled()) {
            abort_task(parent_cancel_.reason());
            return true;
        }
        if (parent_env_cancel_.valid() && parent_env_cancel_.is_cancelled()) {
            abort_task(parent_env_cancel_.reason());
            return true;
        }
        if (delay_ms_ == 0u) {
            abort_task(cxx::Error::timeout);
            return true;
        }
        return false;
    }

    [[nodiscard]] std::coroutine_handle<> await_suspend(std::coroutine_handle<> caller) noexcept {
        caller_ = caller;

        if (parent_env_cancel_.valid()) {
            if (!env_cancel_reg_.try_register(
                    parent_env_cancel_, &NetTaskTimeoutAwaiter::on_env_cancel, this)) {
                (void)local_cancel_.request_cancel(parent_env_cancel_.reason());
            }
        }
        if (parent_cancel_.valid()) {
            if (!parent_cancel_reg_.try_register(
                    parent_cancel_, &NetTaskTimeoutAwaiter::on_parent_cancel, this)) {
                (void)local_cancel_.request_cancel(parent_cancel_.reason());
            }
        }

        reactor_->retain_external_ref();
        remaining_.store(2u, std::memory_order_release);

        const slc_err_t arm_rc = cxx::coro::TimerBackendTraits<Backend>::arm(
            *backend_.get(), delay_ms_, timer_storage_,
            &NetTaskTimeoutAwaiter::on_timer_cb, this, timer_handle_);
        if (arm_rc != SLC_OK) {
            reactor_->release_external_ref();
            remaining_.store(0u, std::memory_order_release);
            env_cancel_reg_.unregister();
            parent_cancel_reg_.unregister();
            abort_task(cxx::from_raw_error(arm_rc));
            return caller_;
        }

        auto child_h = cxx::coro::detail::TaskAccess::release_handle(task_);
        child_env_.cancel = local_cancel_.token();
        child_env_.cq_disp = &loop_->cq_dispatcher();
        child_h.promise().set_env(&child_env_);
        child_h.promise().bind_group_child(
            cxx::coro::detail::GroupChildHook{&NetTaskTimeoutAwaiter::child_finish_fn, this});

        // Zero-hop symmetric transfer directly on T_reactor!
        return child_h;
    }

    [[nodiscard]] ResultT await_resume() noexcept {
        if (finished_child_) {
            finished_child_.destroy();
            finished_child_ = {};
        }
        env_cancel_reg_.unregister();
        parent_cancel_reg_.unregister();
        if (result_.constructed()) {
            return result_.take();
        }
        return ResultT(cxx::unexpect, cxx::Error::internal);
    }

private:
    void abort_task(cxx::Error err) noexcept {
        if (auto h = cxx::coro::detail::TaskAccess::release_handle(task_)) {
            h.destroy();
        }
        result_.emplace(cxx::unexpect, err);
    }

    static void on_env_cancel(void* ctx) noexcept {
        auto* self = static_cast<NetTaskTimeoutAwaiter*>(ctx);
        (void)self->local_cancel_.request_cancel(self->parent_env_cancel_.reason());
    }

    static void on_parent_cancel(void* ctx) noexcept {
        auto* self = static_cast<NetTaskTimeoutAwaiter*>(ctx);
        (void)self->local_cancel_.request_cancel(self->parent_cancel_.reason());
    }

    void cancel_timer_once() noexcept {
        if (timer_cancel_claimed_.exchange(1u, std::memory_order_acq_rel) == 0u) {
            if (cxx::coro::TimerBackendTraits<Backend>::cancel(*backend_.get(), timer_handle_)) {
                reactor_->release_external_ref();
                (void)remaining_.fetch_sub(1u, std::memory_order_acq_rel);
            }
        }
    }

    static void on_timer_cb(void* ctx, slc_err_t /*ec*/) noexcept {
        auto* self = static_cast<NetTaskTimeoutAwaiter*>(ctx);
        Reactor* const r = self->reactor_;
        self->timer_cancel_claimed_.store(1u, std::memory_order_release);
        if (self->child_done_.load(std::memory_order_acquire) == 0u) {
            self->timed_out_.store(1u, std::memory_order_release);
            (void)self->local_cancel_.request_cancel(cxx::Error::timeout);
        }
        const uint32_t prev = self->remaining_.fetch_sub(1u, std::memory_order_acq_rel);
        if (prev == 1u) {
            self->resume_node_.coro = self->caller_;
            r->post_resume(&self->resume_node_);
            // NEVER touch `self` after post_resume()!
        }
        r->release_external_ref();
    }

    static std::coroutine_handle<> child_finish_fn(
        void* ctx, std::coroutine_handle<> self_erased) noexcept {
        using HandleType = typename cxx::coro::Task<T>::handle_type;
        auto* self = static_cast<NetTaskTimeoutAwaiter*>(ctx);
        HandleType h = HandleType::from_address(self_erased.address());

        // Defer h.destroy() until await_resume() / ~NetTaskTimeoutAwaiter():
        // destroying the child frame inside its own FinalAwaiter::await_suspend
        // triggers a heap-use-after-free on MSVC when returning the transfer handle.
        if constexpr (std::is_void_v<T>) {
            self->result_.emplace(cxx::Status::ok());
        } else if constexpr (cxx::coro::detail::is_sluice_error_expected_v<T>) {
            T local_res = h.promise().take_result();
            if (local_res.has_value()) {
                self->result_.emplace(std::move(local_res));
            } else {
                const cxx::Error err = local_res.error();
                const cxx::Error mapped =
                    (err == cxx::Error::cancelled &&
                     self->timed_out_.load(std::memory_order_acquire) != 0u)
                        ? cxx::Error::timeout
                        : err;
                self->result_.emplace(cxx::unexpect, mapped);
            }
        } else {
            T local_val = h.promise().take_result();
            self->result_.emplace(ResultT(cxx::in_place, std::move(local_val)));
        }

        self->finished_child_ = self_erased;
        self->child_done_.store(1u, std::memory_order_release);
        self->cancel_timer_once();
        const uint32_t prev = self->remaining_.fetch_sub(1u, std::memory_order_acq_rel);
        if (prev == 1u) {
            return self->caller_;
        }
        return std::noop_coroutine();
    }

    NetLoop*                                      loop_ = nullptr;
    Reactor*                                      reactor_ = nullptr;
    cxx::coro::detail::TimerBackendHolder<Backend> backend_;
    uint64_t                                      delay_ms_ = 0u;
    cxx::coro::CancelToken                        parent_cancel_{};
    cxx::coro::CancelToken                        parent_env_cancel_{};
    cxx::coro::Task<T>                            task_{};
    cxx::coro::detail::SlotStorage<ResultT>       result_{};
    StorageT                                      timer_storage_{};
    HandleT                                       timer_handle_{};
    cxx::coro::CoroEnv                            child_env_{};
    cxx::coro::CancelSource                       local_cancel_{};
    NetResumeNode                                 resume_node_{};
    cxx::coro::CancelCallbackNode                 env_cancel_reg_{};
    cxx::coro::CancelCallbackNode                 parent_cancel_reg_{};
    std::coroutine_handle<>                       caller_{};
    std::coroutine_handle<>                       finished_child_{};
    std::atomic<uint8_t>                          child_done_{0u};
    std::atomic<uint8_t>                          timed_out_{0u};
    std::atomic<uint8_t>                          timer_cancel_claimed_{0u};
    std::atomic<uint32_t>                         remaining_{0u};
};

// ============================================================================
// with_timeout Overloads (Erratum N1: cxx::coro::DurationMs)
// ============================================================================

template <typename Backend, typename IoAwaiter>
    requires (cxx::coro::TimerBackend<Backend> && IsNetIoAwaiter<IoAwaiter>)
[[nodiscard]] inline NetOpTimeoutAwaiter<Backend, std::remove_cvref_t<IoAwaiter>> with_timeout(
    NetLoop& loop,
    Backend& timer_backend,
    cxx::coro::DurationMs delay,
    IoAwaiter&& op_awaiter,
    cxx::coro::CancelToken parent_cancel = {}) noexcept {
    return NetOpTimeoutAwaiter<Backend, std::remove_cvref_t<IoAwaiter>>(
        loop, timer_backend, delay.ms, std::move(op_awaiter), parent_cancel);
}

template <typename Backend, typename IoAwaiter>
    requires (cxx::coro::TimerBackend<Backend> && IsNetIoAwaiter<IoAwaiter>)
[[nodiscard]] inline NetOpTimeoutAwaiter<Backend, std::remove_cvref_t<IoAwaiter>> with_timeout(
    NetLoop& loop,
    Backend& timer_backend,
    uint64_t delay_ms,
    IoAwaiter&& op_awaiter,
    cxx::coro::CancelToken parent_cancel = {}) noexcept {
    return NetOpTimeoutAwaiter<Backend, std::remove_cvref_t<IoAwaiter>>(
        loop, timer_backend, delay_ms, std::move(op_awaiter), parent_cancel);
}

template <typename IoAwaiter>
    requires IsNetIoAwaiter<IoAwaiter>
[[nodiscard]] inline NetOpTimeoutAwaiter<cxx::EngineRef, std::remove_cvref_t<IoAwaiter>> with_timeout(
    NetLoop& loop,
    cxx::EngineRef eng_ref,
    cxx::coro::DurationMs delay,
    IoAwaiter&& op_awaiter,
    cxx::coro::CancelToken parent_cancel = {}) noexcept {
    return NetOpTimeoutAwaiter<cxx::EngineRef, std::remove_cvref_t<IoAwaiter>>(
        loop, eng_ref, delay.ms, std::move(op_awaiter), parent_cancel);
}

template <typename IoAwaiter>
    requires IsNetIoAwaiter<IoAwaiter>
[[nodiscard]] inline NetOpTimeoutAwaiter<cxx::EngineRef, std::remove_cvref_t<IoAwaiter>> with_timeout(
    NetLoop& loop,
    cxx::EngineRef eng_ref,
    uint64_t delay_ms,
    IoAwaiter&& op_awaiter,
    cxx::coro::CancelToken parent_cancel = {}) noexcept {
    return NetOpTimeoutAwaiter<cxx::EngineRef, std::remove_cvref_t<IoAwaiter>>(
        loop, eng_ref, delay_ms, std::move(op_awaiter), parent_cancel);
}

template <typename Backend, typename T>
    requires (cxx::coro::TimerBackend<Backend> && cxx::coro::RaceableTaskValue<T>)
[[nodiscard]] inline NetTaskTimeoutAwaiter<Backend, T> with_timeout(
    NetLoop& loop,
    Backend& timer_backend,
    cxx::coro::DurationMs delay,
    cxx::coro::Task<T>&& task,
    cxx::coro::CancelToken parent_cancel = {}) noexcept {
    return NetTaskTimeoutAwaiter<Backend, T>(
        loop, timer_backend, delay.ms, std::move(task), parent_cancel);
}

template <typename Backend, typename T>
    requires (cxx::coro::TimerBackend<Backend> && cxx::coro::RaceableTaskValue<T>)
[[nodiscard]] inline NetTaskTimeoutAwaiter<Backend, T> with_timeout(
    NetLoop& loop,
    Backend& timer_backend,
    uint64_t delay_ms,
    cxx::coro::Task<T>&& task,
    cxx::coro::CancelToken parent_cancel = {}) noexcept {
    return NetTaskTimeoutAwaiter<Backend, T>(
        loop, timer_backend, delay_ms, std::move(task), parent_cancel);
}

template <typename T>
    requires cxx::coro::RaceableTaskValue<T>
[[nodiscard]] inline NetTaskTimeoutAwaiter<cxx::EngineRef, T> with_timeout(
    NetLoop& loop,
    cxx::EngineRef eng_ref,
    cxx::coro::DurationMs delay,
    cxx::coro::Task<T>&& task,
    cxx::coro::CancelToken parent_cancel = {}) noexcept {
    return NetTaskTimeoutAwaiter<cxx::EngineRef, T>(
        loop, eng_ref, delay.ms, std::move(task), parent_cancel);
}

template <typename T>
    requires cxx::coro::RaceableTaskValue<T>
[[nodiscard]] inline NetTaskTimeoutAwaiter<cxx::EngineRef, T> with_timeout(
    NetLoop& loop,
    cxx::EngineRef eng_ref,
    uint64_t delay_ms,
    cxx::coro::Task<T>&& task,
    cxx::coro::CancelToken parent_cancel = {}) noexcept {
    return NetTaskTimeoutAwaiter<cxx::EngineRef, T>(
        loop, eng_ref, delay_ms, std::move(task), parent_cancel);
}

} // namespace net
} // namespace sluice

#endif // SLUICE_NET_TIMEOUT_HPP
