#ifndef SLUICE_CORO_EXT_SCOPED_EXT_HPP
#define SLUICE_CORO_EXT_SCOPED_EXT_HPP

// Zero-heap v1.4.0 (`V14-T4B`) structured concurrency extensions over `AsyncScope`:
//   1. `AsyncErrScope`: fail-fast scope that cancels all sibling tasks on the first
//      non-OK `Status` error and captures the first error atomically.
//   2. `BoundedAsyncScope<MaxInflight>`: caps concurrent spawned tasks to `MaxInflight`
//      using an inline `AsyncChannel<uint8_t, MaxInflight>` token pool (0 heap allocs).

#include <atomic>
#include <coroutine>
#include <cstddef>
#include <cstdint>
#include <memory>
#include <utility>

#include <sluice/coro_ext/channel.hpp>
#include <sluice/coro_ext/scope.hpp>
#include <sluice/cxx/coro.hpp>
#include <sluice/cxx/expected.hpp>

namespace sluice {
namespace coro_ext {

/**
 * Fail-fast structured concurrency scope wrapping `AsyncScope`.
 *
 * When any spawned `Task<Status>` finishes with a non-OK error:
 *   - Atomically records the first error (`first_err_`);
 *   - Immediately requests cancellation on the scope's `CancelSource` so all
 *     remaining sibling tasks unwind promptly;
 *   - `join()` awaits full quiesce of all children and returns the first error
 *     (or `Status::ok()` if all succeeded).
 */
class AsyncErrScope {
public:
    explicit AsyncErrScope(::sluice::cxx::coro::EngineScheduler sched) noexcept
        : scope_(sched) {}

    AsyncErrScope(const AsyncErrScope&) = delete;
    AsyncErrScope& operator=(const AsyncErrScope&) = delete;

    [[nodiscard]] ::sluice::cxx::coro::CancelToken token() noexcept {
        return scope_.token();
    }

    void request_stop(::sluice::cxx::Error reason = ::sluice::cxx::Error::cancelled) noexcept {
        record_first_error(::sluice::cxx::to_raw(reason));
        (void)scope_.request_stop(reason);
    }

    template <typename FrameAlloc>
    [[nodiscard]] ::sluice::cxx::Status spawn(
        std::allocator_arg_t,
        FrameAlloc& alloc,
        ::sluice::cxx::coro::Task<::sluice::cxx::Status>&& task) noexcept {
        return scope_.spawn(wrap_child(std::allocator_arg, alloc, this, std::move(task)));
    }

    class [[nodiscard]] ErrJoinAwaiter : public ::sluice::cxx::coro::detail::EnvAwareTag {
    public:
        explicit ErrJoinAwaiter(AsyncErrScope* self) noexcept
            : self_(self), inner_(self->scope_.join()) {}

        ErrJoinAwaiter(const ErrJoinAwaiter&) = delete;
        ErrJoinAwaiter& operator=(const ErrJoinAwaiter&) = delete;

        void bind_parent_env(const ::sluice::cxx::coro::CoroEnv* env) noexcept {
            inner_.bind_parent_env(env);
        }

        [[nodiscard]] bool await_ready() noexcept {
            return inner_.await_ready();
        }

        [[nodiscard]] bool await_suspend(std::coroutine_handle<> caller) noexcept {
            return inner_.await_suspend(caller);
        }

        [[nodiscard]] ::sluice::cxx::Status await_resume() noexcept {
            const ::sluice::cxx::Status join_st = inner_.await_resume();
            if (!join_st) {
                return join_st;
            }
            return self_->first_error();
        }

    private:
        AsyncErrScope*                       self_ = nullptr;
        AsyncScope::JoinAwaiter<EnvResumeTarget> inner_;
    };

    [[nodiscard]] ErrJoinAwaiter join() noexcept {
        return ErrJoinAwaiter(this);
    }

    [[nodiscard]] ::sluice::cxx::Status first_error() const noexcept {
        const slc_err_t ec = first_err_.load(std::memory_order_acquire);
        return (ec == SLC_OK) ? ::sluice::cxx::Status::ok() : ::sluice::cxx::from_raw_error(ec);
    }

private:
    void record_first_error(slc_err_t ec) noexcept {
        if (ec == SLC_OK) {
            return;
        }
        slc_err_t expected = SLC_OK;
        if (first_err_.compare_exchange_strong(
                expected, ec, std::memory_order_acq_rel, std::memory_order_acquire)) {
            (void)scope_.request_stop(::sluice::cxx::from_raw_error(ec));
        }
    }

    template <typename FrameAlloc>
    static ::sluice::cxx::coro::Task<void> wrap_child(
        std::allocator_arg_t,
        FrameAlloc&,
        AsyncErrScope* self,
        ::sluice::cxx::coro::Task<::sluice::cxx::Status> task) noexcept {
        const ::sluice::cxx::Status st = co_await std::move(task);
        if (!st) {
            self->record_first_error(::sluice::cxx::to_raw(st.error()));
        }
        co_return;
    }

    AsyncScope             scope_;
    std::atomic<slc_err_t> first_err_{SLC_OK};
};

/**
 * Zero-heap concurrency-bounded structured scope (`MaxInflight` in [1, 1024]).
 *
 * Uses an inline `AsyncChannel<uint8_t, MaxInflight>` pre-filled with `MaxInflight`
 * permit tokens; `spawn_bounded()` suspends until a permit is available, runs the
 * child inside `AsyncScope`, and releases the permit on child completion.
 */
template <std::size_t MaxInflight>
class BoundedAsyncScope {
public:
    static_assert(MaxInflight >= 1u && MaxInflight <= 1024u,
                  "BoundedAsyncScope MaxInflight must be in [1, 1024]");

    explicit BoundedAsyncScope(::sluice::cxx::coro::EngineScheduler sched) noexcept
        : scope_(sched), sched_(sched) {
        for (std::size_t i = 0u; i < MaxInflight; ++i) {
            (void)permits_.try_send(1u);
        }
    }

    BoundedAsyncScope(const BoundedAsyncScope&) = delete;
    BoundedAsyncScope& operator=(const BoundedAsyncScope&) = delete;

    static constexpr std::size_t max_inflight() noexcept { return MaxInflight; }

    [[nodiscard]] ::sluice::cxx::coro::CancelToken token() noexcept {
        return scope_.token();
    }

    void request_stop(::sluice::cxx::Error reason = ::sluice::cxx::Error::cancelled) noexcept {
        (void)scope_.request_stop(reason);
    }

    template <typename FrameAlloc>
    [[nodiscard]] ::sluice::cxx::coro::Task<::sluice::cxx::Status> spawn_bounded(
        std::allocator_arg_t,
        FrameAlloc& alloc,
        ::sluice::cxx::coro::Task<void> task,
        ::sluice::cxx::coro::CancelToken cancel = {}) noexcept {
        auto tok = co_await permits_.recv(sched_, cancel);
        if (!tok) {
            co_return tok.error();
        }
        const ::sluice::cxx::Status st =
            scope_.spawn(wrap_bounded(std::allocator_arg, alloc, this, std::move(task)));
        if (!st) {
            (void)permits_.try_send(1u);
            co_return st;
        }
        co_return ::sluice::cxx::Status::ok();
    }

    [[nodiscard]] auto join() noexcept { return scope_.join(); }

private:
    template <typename FrameAlloc>
    static ::sluice::cxx::coro::Task<void> wrap_bounded(
        std::allocator_arg_t,
        FrameAlloc&,
        BoundedAsyncScope* self,
        ::sluice::cxx::coro::Task<void> task) noexcept {
        co_await std::move(task);
        (void)self->permits_.try_send(1u);
        co_return;
    }

    AsyncScope                           scope_;
    ::sluice::cxx::coro::EngineScheduler sched_;
    AsyncChannel<uint8_t, MaxInflight>   permits_{};
};

} // namespace coro_ext
} // namespace sluice

#endif // SLUICE_CORO_EXT_SCOPED_EXT_HPP
