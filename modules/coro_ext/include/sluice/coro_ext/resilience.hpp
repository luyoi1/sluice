#ifndef SLUICE_CORO_EXT_RESILIENCE_HPP
#define SLUICE_CORO_EXT_RESILIENCE_HPP

#include <cstdint>
#include <memory>
#include <type_traits>
#include <utility>

#include <sluice/coro_ext/combinators.hpp>
#include <sluice/cxx/coro.hpp>
#include <sluice/cxx/expected.hpp>
#include <sluice/sluice_c.h>

namespace sluice {
namespace coro_ext {

namespace resilience_detail {

template <typename T>
struct IsExpected : std::false_type {};

template <typename V, typename E>
struct IsExpected<::sluice::cxx::Expected<V, E>> : std::true_type {};

template <typename R>
inline bool is_ok_result(const R& r) noexcept {
    if constexpr (std::is_same_v<R, ::sluice::cxx::Status>) {
        return static_cast<bool>(r);
    } else if constexpr (IsExpected<R>::value) {
        return static_cast<bool>(r);
    } else {
        return true;
    }
}

template <typename R>
inline R make_error_result(::sluice::cxx::Error err) noexcept {
    if constexpr (std::is_same_v<R, ::sluice::cxx::Status>) {
        return err;
    } else if constexpr (IsExpected<R>::value) {
        return err;
    } else {
        return R{};
    }
}

inline uint64_t ns_to_ms_ceil(uint64_t ns) noexcept {
    if (ns == 0u) {
        return 0u;
    }
    const uint64_t ms = (ns + 999'999ULL) / 1'000'000ULL;
    return (ms > 0u) ? ms : 1u;
}

template <typename Breaker>
inline constexpr bool kHasTryEnter =
    requires(Breaker& b, uint64_t t) { { b.try_enter(t) }; };

template <typename Breaker>
[[nodiscard]] inline auto acquire_breaker_permit(
    Breaker& breaker, uint64_t start_ns) noexcept {
    if constexpr (kHasTryEnter<Breaker>) {
        return breaker.try_enter(start_ns);
    } else {
        return breaker.try_acquire(start_ns);
    }
}

template <typename Breaker, typename Permit>
inline void record_breaker_outcome(
    Breaker& breaker,
    Permit& permit,
    bool ok,
    uint64_t duration_ns,
    uint64_t end_ns) noexcept {
    if constexpr (kHasTryEnter<Breaker>) {
        (void)breaker;
        if (ok) {
            if constexpr (requires(Permit& p, uint64_t d, uint64_t t) {
                              p.record_success_with_duration(d, t);
                          }) {
                permit.record_success_with_duration(duration_ns, end_ns);
            } else if constexpr (requires(Permit& p, uint64_t t) {
                                     p.record_success(t);
                                 }) {
                (void)duration_ns;
                permit.record_success(end_ns);
            } else {
                (void)permit;
                (void)duration_ns;
                (void)end_ns;
            }
        } else {
            if constexpr (requires(Permit& p, uint64_t d, uint64_t t) {
                              p.record_failure_with_duration(d, t);
                          }) {
                permit.record_failure_with_duration(duration_ns, end_ns);
            } else if constexpr (requires(Permit& p, uint64_t t) {
                                     p.record_failure(t);
                                 }) {
                (void)duration_ns;
                permit.record_failure(end_ns);
            } else {
                (void)permit;
                (void)duration_ns;
                (void)end_ns;
            }
        }
    } else {
        (void)duration_ns;
        if (ok) {
            breaker.on_success(permit, end_ns);
        } else {
            breaker.on_failure(permit, end_ns);
        }
    }
}

template <typename HedgeCtrl>
inline void record_hedge_latency(
    HedgeCtrl& ctrl, uint64_t duration_ns, uint64_t end_ns) noexcept {
    if constexpr (requires(HedgeCtrl& c, uint64_t d, uint64_t t) {
                      c.record_latency(d, t);
                  }) {
        ctrl.record_latency(duration_ns, end_ns);
    } else if constexpr (requires(HedgeCtrl& c, uint64_t d) {
                             c.record_latency(d);
                         }) {
        (void)end_ns;
        ctrl.record_latency(duration_ns);
    } else {
        (void)ctrl;
        (void)duration_ns;
        (void)end_ns;
    }
}

} // namespace resilience_detail

// ============================================================================
// with_circuit_breaker: Duck-typed zero-coupling breaker guard around Task<R>
// ============================================================================
//
// Zero header or CMake coupling to `Sluice::control`. Supports both:
//   1. Native `sluice::control::CircuitBreaker` protocol:
//      `try_enter(now_ns)` -> RAII permit with `allowed()`,
//      `record_success_with_duration(duration_ns, now_ns)` / `record_success(now_ns)`,
//      `record_failure_with_duration(duration_ns, now_ns)` / `record_failure(now_ns)`.
//      If the coroutine is cancelled/destroyed while suspended, `~BreakerPermit()`
//      automatically releases any HalfOpen probe slot neutrally.
//   2. Legacy duck-typed breaker protocol:
//      `try_acquire(now_ns)` -> permit with `allowed()`,
//      `on_success(permit, now_ns)`, `on_failure(permit, now_ns)`.

template <typename FrameAlloc, typename Breaker, typename TaskFactory>
[[nodiscard]] inline auto with_circuit_breaker(
    std::allocator_arg_t,
    FrameAlloc&,
    Breaker& breaker,
    TaskFactory make_task) noexcept
    -> ::sluice::cxx::coro::Task<
        typename std::invoke_result_t<TaskFactory&>::value_type> {
    using ResultT = typename std::invoke_result_t<TaskFactory&>::value_type;

    const uint64_t start_ns = slc_monotonic_now_ns();
    auto permit = resilience_detail::acquire_breaker_permit(breaker, start_ns);
    if (!permit.allowed()) {
        co_return resilience_detail::make_error_result<ResultT>(
            ::sluice::cxx::Error::overloaded);
    }

    auto task = make_task();
    ResultT res = co_await std::move(task);
    const uint64_t end_ns = slc_monotonic_now_ns();
    const uint64_t duration_ns = (end_ns >= start_ns) ? (end_ns - start_ns) : 0u;
    resilience_detail::record_breaker_outcome(
        breaker, permit, resilience_detail::is_ok_result(res), duration_ns, end_ns);
    co_return res;
}

// ============================================================================
// retry_with_backoff: Duck-typed bounded retry loop with jittered backoff
// ============================================================================
//
// Compatible with `sluice::control::BackoffPolicy` (`next_delay_ns(attempt, prev_ns)`).

template <typename FrameAlloc, typename Backoff, typename TimerBackend,
          typename TaskFactory, typename ShouldRetryFn>
[[nodiscard]] inline auto retry_with_backoff(
    std::allocator_arg_t,
    FrameAlloc&,
    Backoff& backoff,
    TimerBackend timer_backend,
    uint32_t max_attempts,
    TaskFactory make_task,
    ShouldRetryFn should_retry,
    ::sluice::cxx::coro::CancelToken cancel = {}) noexcept
    -> ::sluice::cxx::coro::Task<
        typename std::invoke_result_t<TaskFactory&>::value_type> {
    using ResultT = typename std::invoke_result_t<TaskFactory&>::value_type;

    if (max_attempts == 0u) {
        co_return resilience_detail::make_error_result<ResultT>(
            ::sluice::cxx::Error::invalid_arg);
    }

    uint64_t prev_delay_ns = 0u;
    ResultT last_res = resilience_detail::make_error_result<ResultT>(
        ::sluice::cxx::Error::cancelled);

    for (uint32_t attempt = 0u; attempt < max_attempts; ++attempt) {
        if (cancel.valid() && cancel.is_cancelled()) {
            co_return resilience_detail::make_error_result<ResultT>(cancel.reason());
        }

        last_res = co_await make_task();
        if (resilience_detail::is_ok_result(last_res) || !should_retry(last_res)) {
            co_return last_res;
        }

        if (attempt + 1u >= max_attempts) {
            break;
        }
        if (cancel.valid() && cancel.is_cancelled()) {
            co_return resilience_detail::make_error_result<ResultT>(cancel.reason());
        }

        const uint64_t delay_ns = backoff.next_delay_ns(attempt, prev_delay_ns);
        prev_delay_ns = delay_ns;
        const uint64_t delay_ms = resilience_detail::ns_to_ms_ceil(delay_ns);
        if (delay_ms > 0u) {
            const auto sleep_st = co_await ::sluice::cxx::coro::sleep_for(
                timer_backend, delay_ms, cancel);
            if (!sleep_st) {
                co_return resilience_detail::make_error_result<ResultT>(sleep_st.error());
            }
        }
    }

    co_return last_res;
}

// ============================================================================
// hedged: Duck-typed true 2-way hedged race (primary vs delayed backup copy)
// ============================================================================
//
// Compatible with `sluice::control::HedgeController` / `AdaptiveHedgeController`
// (`record_primary(now_ns)`, `try_acquire_hedge(now_ns)`, `hedge_delay_ns()`).
// If the controller additionally exposes `record_latency(duration_ns, end_ns)`
// or `record_latency(duration_ns)`, winning completions report end-to-end
// latency automatically; external cancellations without a winner do not report.
//
// Never cancels primary when `hedge_delay_ns` elapses; if budget rejects the
// backup copy, the backup branch waits silently on cancellation so primary
// finishes uninterrupted with total `make_task()` invocations == 1.

namespace resilience_detail {

template <typename TimerBackend>
inline ::sluice::cxx::coro::EngineScheduler to_engine_sched(const TimerBackend& tb) noexcept {
    if constexpr (std::is_same_v<TimerBackend, ::sluice::cxx::coro::EngineScheduler>) {
        return tb;
    } else {
        return ::sluice::cxx::coro::EngineScheduler{tb.native_handle()};
    }
}

template <typename FrameAlloc, typename ResultT, typename HedgeCtrl,
          typename TimerBackend, typename TaskFactory>
inline ::sluice::cxx::coro::Task<ResultT> hedged_delayed_backup(
    std::allocator_arg_t,
    FrameAlloc&,
    HedgeCtrl* ctrl,
    TimerBackend timer_backend,
    uint64_t delay_ms,
    TaskFactory* make_task) noexcept {
    const auto& env = co_await ::sluice::cxx::coro::current_env();
    const auto st = co_await ::sluice::cxx::coro::sleep_for(
        timer_backend, delay_ms, env.cancel);
    if (!st) {
        co_return make_error_result<ResultT>(st.error());
    }
    if (ctrl->try_acquire_hedge(slc_monotonic_now_ns())) {
        co_return co_await (*make_task)();
    }
    // Budget rejected: wait passively until primary finishes and when_any cancels us.
    (void)co_await select(on_cancel(env.cancel));
    co_return make_error_result<ResultT>(::sluice::cxx::Error::cancelled);
}

#if !defined(SLUICE_CXX_FORBID_HEAP_ALLOC) || !SLUICE_CXX_FORBID_HEAP_ALLOC
template <typename ResultT, typename HedgeCtrl, typename TimerBackend, typename TaskFactory>
inline ::sluice::cxx::coro::Task<ResultT> hedged_delayed_backup_heap(
    HedgeCtrl* ctrl,
    TimerBackend timer_backend,
    uint64_t delay_ms,
    TaskFactory* make_task) noexcept {
    const auto& env = co_await ::sluice::cxx::coro::current_env();
    const auto st = co_await ::sluice::cxx::coro::sleep_for(
        timer_backend, delay_ms, env.cancel);
    if (!st) {
        co_return make_error_result<ResultT>(st.error());
    }
    if (ctrl->try_acquire_hedge(slc_monotonic_now_ns())) {
        co_return co_await (*make_task)();
    }
    (void)co_await select(on_cancel(env.cancel));
    co_return make_error_result<ResultT>(::sluice::cxx::Error::cancelled);
}
#endif

} // namespace resilience_detail

template <typename FrameAlloc, typename HedgeCtrl, typename TimerBackend, typename TaskFactory>
[[nodiscard]] inline auto hedged(
    std::allocator_arg_t,
    FrameAlloc& alloc,
    HedgeCtrl& ctrl,
    TimerBackend timer_backend,
    TaskFactory make_task,
    ::sluice::cxx::coro::CancelToken cancel = {}) noexcept
    -> ::sluice::cxx::coro::Task<
        typename std::invoke_result_t<TaskFactory&>::value_type> {
    using ResultT = typename std::invoke_result_t<TaskFactory&>::value_type;

    if (cancel.valid() && cancel.is_cancelled()) {
        co_return resilience_detail::make_error_result<ResultT>(cancel.reason());
    }

    const uint64_t start_ns = slc_monotonic_now_ns();
    ctrl.record_primary(start_ns);
    const uint64_t delay_ms = resilience_detail::ns_to_ms_ceil(ctrl.hedge_delay_ns());

    if (delay_ms == 0u) {
        ResultT res = co_await make_task();
        const uint64_t end_ns = slc_monotonic_now_ns();
        const uint64_t duration_ns = (end_ns >= start_ns) ? (end_ns - start_ns) : 0u;
        resilience_detail::record_hedge_latency(ctrl, duration_ns, end_ns);
        co_return res;
    }

    const auto sched = resilience_detail::to_engine_sched(timer_backend);
    auto raced = co_await when_any(
        make_task(),
        resilience_detail::hedged_delayed_backup<FrameAlloc, ResultT>(
            std::allocator_arg, alloc, &ctrl, timer_backend, delay_ms, &make_task),
        sched,
        cancel);
    if (!raced.has_winner()) {
        co_return resilience_detail::make_error_result<ResultT>(raced.error());
    }
    const uint64_t end_ns = slc_monotonic_now_ns();
    const uint64_t duration_ns = (end_ns >= start_ns) ? (end_ns - start_ns) : 0u;
    resilience_detail::record_hedge_latency(ctrl, duration_ns, end_ns);
    if (raced.template is<0u>()) {
        co_return std::move(raced).template get<0u>();
    }
    co_return std::move(raced).template get<1u>();
}

#if !defined(SLUICE_CXX_FORBID_HEAP_ALLOC) || !SLUICE_CXX_FORBID_HEAP_ALLOC

template <typename Breaker, typename TaskFactory>
[[nodiscard]] inline auto with_circuit_breaker(
    Breaker& breaker,
    TaskFactory make_task) noexcept
    -> ::sluice::cxx::coro::Task<
        typename std::invoke_result_t<TaskFactory&>::value_type> {
    using ResultT = typename std::invoke_result_t<TaskFactory&>::value_type;

    const uint64_t start_ns = slc_monotonic_now_ns();
    auto permit = resilience_detail::acquire_breaker_permit(breaker, start_ns);
    if (!permit.allowed()) {
        co_return resilience_detail::make_error_result<ResultT>(
            ::sluice::cxx::Error::overloaded);
    }

    auto task = make_task();
    ResultT res = co_await std::move(task);
    const uint64_t end_ns = slc_monotonic_now_ns();
    const uint64_t duration_ns = (end_ns >= start_ns) ? (end_ns - start_ns) : 0u;
    resilience_detail::record_breaker_outcome(
        breaker, permit, resilience_detail::is_ok_result(res), duration_ns, end_ns);
    co_return res;
}

template <typename Backoff, typename TimerBackend, typename TaskFactory, typename ShouldRetryFn>
[[nodiscard]] inline auto retry_with_backoff(
    Backoff& backoff,
    TimerBackend timer_backend,
    uint32_t max_attempts,
    TaskFactory make_task,
    ShouldRetryFn should_retry,
    ::sluice::cxx::coro::CancelToken cancel = {}) noexcept
    -> ::sluice::cxx::coro::Task<
        typename std::invoke_result_t<TaskFactory&>::value_type> {
    using ResultT = typename std::invoke_result_t<TaskFactory&>::value_type;

    if (max_attempts == 0u) {
        co_return resilience_detail::make_error_result<ResultT>(
            ::sluice::cxx::Error::invalid_arg);
    }

    uint64_t prev_delay_ns = 0u;
    ResultT last_res = resilience_detail::make_error_result<ResultT>(
        ::sluice::cxx::Error::cancelled);

    for (uint32_t attempt = 0u; attempt < max_attempts; ++attempt) {
        if (cancel.valid() && cancel.is_cancelled()) {
            co_return resilience_detail::make_error_result<ResultT>(cancel.reason());
        }

        last_res = co_await make_task();
        if (resilience_detail::is_ok_result(last_res) || !should_retry(last_res)) {
            co_return last_res;
        }

        if (attempt + 1u >= max_attempts) {
            break;
        }
        if (cancel.valid() && cancel.is_cancelled()) {
            co_return resilience_detail::make_error_result<ResultT>(cancel.reason());
        }

        const uint64_t delay_ns = backoff.next_delay_ns(attempt, prev_delay_ns);
        prev_delay_ns = delay_ns;
        const uint64_t delay_ms = resilience_detail::ns_to_ms_ceil(delay_ns);
        if (delay_ms > 0u) {
            const auto sleep_st = co_await ::sluice::cxx::coro::sleep_for(
                timer_backend, delay_ms, cancel);
            if (!sleep_st) {
                co_return resilience_detail::make_error_result<ResultT>(sleep_st.error());
            }
        }
    }

    co_return last_res;
}

template <typename HedgeCtrl, typename TimerBackend, typename TaskFactory>
[[nodiscard]] inline auto hedged(
    HedgeCtrl& ctrl,
    TimerBackend timer_backend,
    TaskFactory make_task,
    ::sluice::cxx::coro::CancelToken cancel = {}) noexcept
    -> ::sluice::cxx::coro::Task<
        typename std::invoke_result_t<TaskFactory&>::value_type> {
    using ResultT = typename std::invoke_result_t<TaskFactory&>::value_type;

    if (cancel.valid() && cancel.is_cancelled()) {
        co_return resilience_detail::make_error_result<ResultT>(cancel.reason());
    }

    const uint64_t start_ns = slc_monotonic_now_ns();
    ctrl.record_primary(start_ns);
    const uint64_t delay_ms = resilience_detail::ns_to_ms_ceil(ctrl.hedge_delay_ns());

    if (delay_ms == 0u) {
        ResultT res = co_await make_task();
        const uint64_t end_ns = slc_monotonic_now_ns();
        const uint64_t duration_ns = (end_ns >= start_ns) ? (end_ns - start_ns) : 0u;
        resilience_detail::record_hedge_latency(ctrl, duration_ns, end_ns);
        co_return res;
    }

    const auto sched = resilience_detail::to_engine_sched(timer_backend);
    auto raced = co_await when_any(
        make_task(),
        resilience_detail::hedged_delayed_backup_heap<ResultT>(
            &ctrl, timer_backend, delay_ms, &make_task),
        sched,
        cancel);
    if (!raced.has_winner()) {
        co_return resilience_detail::make_error_result<ResultT>(raced.error());
    }
    const uint64_t end_ns = slc_monotonic_now_ns();
    const uint64_t duration_ns = (end_ns >= start_ns) ? (end_ns - start_ns) : 0u;
    resilience_detail::record_hedge_latency(ctrl, duration_ns, end_ns);
    if (raced.template is<0u>()) {
        co_return std::move(raced).template get<0u>();
    }
    co_return std::move(raced).template get<1u>();
}

#endif // !SLUICE_CXX_FORBID_HEAP_ALLOC

} // namespace coro_ext
} // namespace sluice

#endif // SLUICE_CORO_EXT_RESILIENCE_HPP
