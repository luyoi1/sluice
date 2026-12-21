#ifndef SLUICE_MICRO_CORO_OFFLOAD_HPP
#define SLUICE_MICRO_CORO_OFFLOAD_HPP

#if (defined(_MSVC_LANG) && _MSVC_LANG >= 202002L) || (!defined(_MSVC_LANG) && __cplusplus >= 202002L)

#include <sluice/cxx/coro.hpp>
#include <sluice/cxx/error.hpp>
#include <sluice/cxx/expected.hpp>
#include <sluice/micro/micro_pool.hpp>
#include <sluice/micro/task.hpp>

#include <atomic>
#include <coroutine>
#include <cstddef>
#include <cstdint>
#include <type_traits>
#include <utility>

namespace sluice {
namespace micro {

// Zero-alloc, zero-hidden-thread C++20 awaiter that fans out `count` (1..MaxFanout)
// intrusive MicroTaskNodes to a MicroPool and resumes the caller on its owning
// CoroCqDispatcher (e.g., NetLoop::cq_dispatcher()) via enqueue_deferred().
//
// Safety properties:
// - Uses inline MicroTaskNode (32B, align 8) and CoroCqRecord (align 8) rather than
//   MicroLatch (128B align on Apple Silicon), so alignof <= kMaxFrameAlignment (64B).
// - Calls cq_disp.try_acquire_user() in await_suspend() to pin the dispatcher against
//   premature shutdown while work is in flight, and releases BEFORE h.resume().
// - Cooperative cancel token is forwarded to WorkFn; coroutine stays suspended until
//   every submitted MicroTaskNode completes (preventing frame UAF on timeout/cancel).
template <std::size_t MaxFanout, typename WorkFn>
class [[nodiscard]] MicroBatchOffloadAwaiter
    : public ::sluice::cxx::coro::detail::EnvAwareTag {
    static_assert(MaxFanout >= 1u && MaxFanout <= 64u,
                  "MaxFanout must be in [1, 64]");
    static_assert(std::is_nothrow_invocable_r_v<
                      void, WorkFn&, std::size_t, ::sluice::cxx::coro::CancelToken>,
                  "WorkFn must be noexcept invocable as (std::size_t slice_idx, CancelToken)");
    static_assert(alignof(WorkFn) <= ::sluice::cxx::coro::kMaxFrameAlignment,
                  "WorkFn alignment must not exceed cxx::coro::kMaxFrameAlignment");

    struct SliceCtx {
        MicroBatchOffloadAwaiter* owner = nullptr;
        std::size_t slice_idx = 0u;
    };

    struct OwnedCqRec : ::sluice::cxx::coro::CoroCqRecord {
        MicroBatchOffloadAwaiter* owner = nullptr;
    };

public:
    MicroBatchOffloadAwaiter(MicroPoolRef pool,
                             ::sluice::cxx::coro::CoroCqDispatcher& cq_disp,
                             std::size_t count,
                             WorkFn fn,
                             ::sluice::cxx::coro::CancelToken cancel = {}) noexcept
        : pool_(pool),
          cq_disp_(&cq_disp),
          count_(count),
          fn_(std::move(fn)),
          cancel_(cancel) {}

    MicroBatchOffloadAwaiter(const MicroBatchOffloadAwaiter&) = delete;
    MicroBatchOffloadAwaiter& operator=(const MicroBatchOffloadAwaiter&) = delete;
    MicroBatchOffloadAwaiter(MicroBatchOffloadAwaiter&&) = delete;
    MicroBatchOffloadAwaiter& operator=(MicroBatchOffloadAwaiter&&) = delete;

    ~MicroBatchOffloadAwaiter() noexcept {
        if (remaining_.load(std::memory_order_acquire) != 0u) {
            ::sluice::cxx::detail::fatal_dtor_error(
                "MicroBatchOffloadAwaiter", ::sluice::cxx::Error::busy);
        }
    }

    void bind_parent_env(const ::sluice::cxx::coro::CoroEnv* env) noexcept {
        if (env != nullptr && !cancel_.valid() && env->cancel.valid()) {
            cancel_ = env->cancel;
        }
    }

    [[nodiscard]] bool await_ready() noexcept {
        if (!pool_.valid() || cq_disp_ == nullptr || count_ > MaxFanout) {
            status_ = ::sluice::cxx::Error::invalid_arg;
            return true;
        }
        if (count_ == 0u) {
            status_ = ::sluice::cxx::Status::ok();
            return true;
        }
        if (cancel_.valid() && cancel_.is_cancelled()) {
            status_ = cancel_.reason();
            return true;
        }
        return false;
    }

    [[nodiscard]] bool await_suspend(std::coroutine_handle<> caller) noexcept {
        if (!cq_disp_->try_acquire_user()) {
            status_ = ::sluice::cxx::Error::engine_closing;
            return false;
        }
        coro_ = caller;
        cq_rec_.owner = this;
        cq_rec_.dispatch_fn = &MicroBatchOffloadAwaiter::on_cq_resume;
        remaining_.store(static_cast<uint32_t>(count_), std::memory_order_release);

        for (std::size_t i = 0u; i < count_; ++i) {
            ctxs_[i] = SliceCtx{this, i};
            nodes_[i].fn = &MicroBatchOffloadAwaiter::on_micro_slice;
            nodes_[i].ctx = &ctxs_[i];
            nodes_[i].next.store((i + 1u < count_) ? &nodes_[i + 1u] : nullptr,
                                 std::memory_order_relaxed);
        }

        const ::sluice::cxx::Status st =
            (count_ == 1u)
                ? pool_.post_node(nodes_[0])
                : pool_.post_batch_nodes(&nodes_[0], &nodes_[count_ - 1u], count_);
        if (!st) {
            remaining_.store(0u, std::memory_order_release);
            cq_disp_->release_user();
            status_ = st;
            return false;
        }
        // Suspended: do NOT touch `this` after post_node / post_batch_nodes.
        return true;
    }

    [[nodiscard]] ::sluice::cxx::Status await_resume() const noexcept {
        if (status_.has_value() && cancel_.valid() && cancel_.is_cancelled()) {
            return cancel_.reason();
        }
        return status_;
    }

private:
    static void on_micro_slice(void* raw) noexcept {
        auto* sc = static_cast<SliceCtx*>(raw);
        MicroBatchOffloadAwaiter* const self = sc->owner;
        const std::size_t idx = sc->slice_idx;
        self->fn_(idx, self->cancel_);
        if (self->remaining_.fetch_sub(1u, std::memory_order_acq_rel) == 1u) {
            self->cq_disp_->enqueue_deferred(&self->cq_rec_);
            // Do NOT touch `self` after enqueue_deferred.
        }
    }

    static void on_cq_resume(::sluice::cxx::coro::CoroCqRecord* rec,
                             const slc_cq_event_t*) noexcept {
        auto* self = static_cast<OwnedCqRec*>(rec)->owner;
        const std::coroutine_handle<> h = self->coro_;
        self->cq_disp_->release_user();
        h.resume();
    }

    MicroPoolRef pool_{};
    ::sluice::cxx::coro::CoroCqDispatcher* cq_disp_ = nullptr;
    std::size_t count_ = 0u;
    WorkFn fn_;
    ::sluice::cxx::coro::CancelToken cancel_{};
    std::coroutine_handle<> coro_{};
    ::sluice::cxx::Status status_ = ::sluice::cxx::Status::ok();
    std::atomic<uint32_t> remaining_{0u};
    OwnedCqRec cq_rec_{};
    SliceCtx ctxs_[MaxFanout]{};
    MicroTaskNode nodes_[MaxFanout]{};
};

template <std::size_t MaxFanout, typename WorkFn>
[[nodiscard]] inline MicroBatchOffloadAwaiter<MaxFanout, std::decay_t<WorkFn>>
offload_batch_to_micro(MicroPoolRef pool,
                       ::sluice::cxx::coro::CoroCqDispatcher& cq_disp,
                       std::size_t count,
                       WorkFn&& fn,
                       ::sluice::cxx::coro::CancelToken cancel = {}) noexcept {
    return MicroBatchOffloadAwaiter<MaxFanout, std::decay_t<WorkFn>>(
        pool, cq_disp, count, std::forward<WorkFn>(fn), cancel);
}

} // namespace micro
} // namespace sluice

#endif // __cplusplus >= 202002L

#endif // SLUICE_MICRO_CORO_OFFLOAD_HPP
