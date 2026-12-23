#ifndef SLUICE_CXX_TIMER_HPP
#define SLUICE_CXX_TIMER_HPP

#include <sluice/cxx/config.hpp>
#include <sluice/cxx/cq.hpp>
#include <sluice/cxx/engine.hpp>
#include <sluice/cxx/op.hpp>

#include <cstddef>
#include <cstdint>
#include <type_traits>
#include <utility>

namespace sluice {
namespace cxx {

#if defined(SLC_ABI_VERSION_1_7)

/**
 * Monotonic clock in nanoseconds matching slc_trace_event_t::ts_ns and Timer::arm_at_ns.
 * Lock-free, zero-alloc, safe inside CompletionQueue wake_fn and after POSIX fork().
 */
[[nodiscard]] inline uint64_t monotonic_now_ns() noexcept {
    return slc_monotonic_now_ns();
}

enum class TimerMode : uint8_t {
    none     = 0u,
    callback = 1u,
    cq       = 2u,
    coro     = 3u,
};

namespace detail {

/**
 * Inline dispatch slot stored inside SleepAwaiter/WithTimeoutAwaiter for
 * TimerBackendTraits<Timer>, avoiding function-pointer-to-integer casts.
 */
struct TimerCoroDispatchSlot {
    using cb_t = void (*)(void*, slc_err_t) noexcept;
    cb_t cb = nullptr;
    void* ctx = nullptr;
};

inline void timer_coro_dispatch_trampoline(void* user_ctx,
                                           slc_err_t ec,
                                           uint64_t /*user_tag*/) noexcept {
    auto* slot = static_cast<TimerCoroDispatchSlot*>(user_ctx);
    if (slot == nullptr) {
        return;
    }
    const TimerCoroDispatchSlot::cb_t fn = slot->cb;
    void* const ctx = slot->ctx;
    if (fn != nullptr) {
        fn(ctx, ec);
    }
}

inline void timer_cpu_relax() noexcept {
#if (defined(__GNUC__) || defined(__clang__)) && (defined(__i386__) || defined(__x86_64__))
    __builtin_ia32_pause();
#elif (defined(__GNUC__) || defined(__clang__)) && defined(__aarch64__)
    __asm__ __volatile__("yield" ::: "memory");
#else
    std::atomic_signal_fence(std::memory_order_seq_cst);
#endif
}

/**
 * Destroys a timer handle, waiting up to 5s with CPU-relax backoff when a
 * callback/coro timer returns transient SLC_ERR_BUSY while slc-timer finishes
 * its post-callback epilogue (--callback_inflight_) on a legal caller thread.
 * CQ timers return SLC_ERR_BUSY immediately because the caller owns CQ draining.
 */
[[nodiscard]] inline slc_err_t destroy_timer_wait_inflight(slc_timer_t h,
                                                           TimerMode mode) noexcept {
    slc_err_t rc = slc_timer_destroy(h);
    if (rc != SLC_ERR_BUSY ||
        (mode != TimerMode::callback && mode != TimerMode::coro)) {
        return rc;
    }
    constexpr uint32_t kForbiddenFlags =
        SLC_THREAD_CTX_IN_WORKER | SLC_THREAD_CTX_IN_CALLBACK | SLC_THREAD_CTX_IN_TIMER;
    if ((slc_thread_context_flags() & kForbiddenFlags) != 0u) {
        return SLC_ERR_WOULD_DEADLOCK;
    }
    constexpr uint64_t kMaxSpinWaitNs = 5'000'000'000ULL;
    const uint64_t deadline_ns = slc_monotonic_now_ns() + kMaxSpinWaitNs;
    uint32_t pause_iters = 1u;
    while (rc == SLC_ERR_BUSY) {
        for (uint32_t i = 0u; i < pause_iters; ++i) {
            timer_cpu_relax();
        }
        if (pause_iters < 512u) {
            pause_iters <<= 1u;
        }
        rc = slc_timer_destroy(h);
        if (rc != SLC_ERR_BUSY || slc_monotonic_now_ns() >= deadline_ns) {
            break;
        }
    }
    return rc;
}

} // namespace detail

/**
 * Aggregate configuration for Timer::create (SLUICE_1.7).
 * Exactly one of callback/raw_callback or cq must be set.
 */
struct TimerConfig {
    using fire_fn_t = void (*)(void* user_ctx, slc_err_t ec, uint64_t user_tag) noexcept;

    fire_fn_t callback = nullptr;
    CqRef cq{};
    slc_timer_fire_fn_t raw_callback = nullptr;
    uint32_t flags = 0u;

    TimerConfig& set_callback_raw(slc_timer_fire_fn_t fn) noexcept {
        callback = nullptr;
        raw_callback = fn;
        return *this;
    }

    [[nodiscard]] Status to_raw(slc_timer_options_t& out) const noexcept {
        const slc_err_t rc = slc_timer_options_init(&out, sizeof(out));
        if (rc != SLC_OK) {
            return from_raw_error(rc);
        }
        out.cb_or_null = (callback != nullptr)
                             ? reinterpret_cast<slc_timer_fire_fn_t>(callback)
                             : raw_callback;
        out.cq_or_null = cq.native_handle();
        out.flags = flags;
        out.reserved0 = 0u;
        return Status::ok();
    }
};

static_assert(std::is_aggregate_v<TimerConfig>, "TimerConfig must remain an aggregate");

/**
 * 8-byte trivially copyable non-owning view of slc_timer_t (SLUICE_1.7).
 */
class TimerRef {
public:
    constexpr TimerRef() noexcept = default;
    constexpr TimerRef(std::nullptr_t) noexcept {}

    [[nodiscard]] static constexpr TimerRef from_native(slc_timer_t h) noexcept {
        return TimerRef(h);
    }

    [[nodiscard]] constexpr slc_timer_t native_handle() const noexcept { return handle_; }
    [[nodiscard]] constexpr bool valid() const noexcept { return handle_ != nullptr; }
    [[nodiscard]] constexpr explicit operator bool() const noexcept { return handle_ != nullptr; }

    [[nodiscard]] Status arm_after_ms(uint64_t delay_ms,
                                      void* user_ctx = nullptr,
                                      uint64_t user_tag = 0u) const noexcept {
        return status_from_raw(slc_timer_arm_after_ms(handle_, delay_ms, user_ctx, user_tag));
    }

    [[nodiscard]] Status arm_at_ns(uint64_t deadline_abs_ns,
                                   void* user_ctx = nullptr,
                                   uint64_t user_tag = 0u) const noexcept {
        return status_from_raw(slc_timer_arm_at_ns(handle_, deadline_abs_ns, user_ctx, user_tag));
    }

    [[nodiscard]] Status cancel(bool* out_was_armed = nullptr) const noexcept {
        return status_from_raw(slc_timer_cancel(handle_, out_was_armed));
    }

    [[nodiscard]] Expected<bool, Error> cancel_ex() const noexcept {
        bool was_armed = false;
        const slc_err_t rc = slc_timer_cancel(handle_, &was_armed);
        if (rc != SLC_OK) {
            return from_raw_error(rc);
        }
        return was_armed;
    }

private:
    constexpr explicit TimerRef(slc_timer_t h) noexcept : handle_(h) {}

    slc_timer_t handle_ = nullptr;
};

[[nodiscard]] constexpr bool operator==(TimerRef lhs, TimerRef rhs) noexcept {
    return lhs.native_handle() == rhs.native_handle();
}

[[nodiscard]] constexpr bool operator!=(TimerRef lhs, TimerRef rhs) noexcept {
    return !(lhs == rhs);
}

static_assert(sizeof(TimerRef) == sizeof(slc_timer_t), "TimerRef must be pointer-sized");
static_assert(std::is_trivially_copyable_v<TimerRef>, "TimerRef must be trivially copyable");

/**
 * Move-only RAII owner for slc_timer_t (SLUICE_1.7), backed by Engine's single TimerHeap.
 * Pre-reserves one TimerHeap slot on create so arm/cancel/fire perform zero heap allocations.
 */
class Timer {
public:
    Timer() noexcept = default;
    Timer(const Timer&) = delete;
    Timer& operator=(const Timer&) = delete;

    Timer(Timer&& other) noexcept : handle_(other.handle_), mode_(other.mode_) {
        other.handle_ = nullptr;
        other.mode_ = TimerMode::none;
    }

    Timer& operator=(Timer&& other) noexcept {
        if (this != &other) {
            if (handle_ != nullptr) {
                const slc_err_t rc = detail::destroy_timer_wait_inflight(handle_, mode_);
                if (rc != SLC_OK && rc != SLC_ERR_FORK_POISONED) {
                    detail::fatal_dtor_error("Timer::operator=", from_raw_error(rc));
                }
                handle_ = nullptr;
                mode_ = TimerMode::none;
            }
            handle_ = other.handle_;
            mode_ = other.mode_;
            other.handle_ = nullptr;
            other.mode_ = TimerMode::none;
        }
        return *this;
    }

    ~Timer() noexcept {
        if (handle_ != nullptr) {
            const slc_err_t rc = detail::destroy_timer_wait_inflight(handle_, mode_);
            if (rc != SLC_OK && rc != SLC_ERR_FORK_POISONED) {
                detail::fatal_dtor_error("Timer", from_raw_error(rc));
            }
            handle_ = nullptr;
            mode_ = TimerMode::none;
        }
    }

    [[nodiscard]] static Expected<Timer, Error> create(EngineRef eng,
                                                       const TimerConfig& cfg) noexcept {
        slc_timer_options_t raw_opts{};
        const Status st = cfg.to_raw(raw_opts);
        if (!st) {
            return st.error();
        }
        slc_timer_t h = nullptr;
        const slc_err_t rc = slc_timer_create(eng.native_handle(), &raw_opts, &h);
        if (rc != SLC_OK) {
            return from_raw_error(rc);
        }
        const TimerMode mode =
            (raw_opts.cq_or_null != nullptr) ? TimerMode::cq : TimerMode::callback;
        return Timer(h, mode);
    }

    [[nodiscard]] static Expected<Timer, Error> create(Engine& eng,
                                                       const TimerConfig& cfg) noexcept {
        return create(eng.ref(), cfg);
    }

    [[nodiscard]] static Expected<Timer, Error> create_callback(
        EngineRef eng, TimerConfig::fire_fn_t cb) noexcept {
        TimerConfig cfg{};
        cfg.callback = cb;
        return create(eng, cfg);
    }

    [[nodiscard]] static Expected<Timer, Error> create_callback(
        Engine& eng, TimerConfig::fire_fn_t cb) noexcept {
        return create_callback(eng.ref(), cb);
    }

    [[nodiscard]] static Expected<Timer, Error> create_callback_raw(
        EngineRef eng, slc_timer_fire_fn_t cb) noexcept {
        TimerConfig cfg{};
        cfg.set_callback_raw(cb);
        return create(eng, cfg);
    }

    [[nodiscard]] static Expected<Timer, Error> create_callback_raw(
        Engine& eng, slc_timer_fire_fn_t cb) noexcept {
        return create_callback_raw(eng.ref(), cb);
    }

    [[nodiscard]] static Expected<Timer, Error> create_cq(EngineRef eng, CqRef cq) noexcept {
        TimerConfig cfg{};
        cfg.cq = cq;
        return create(eng, cfg);
    }

    [[nodiscard]] static Expected<Timer, Error> create_cq(Engine& eng, CqRef cq) noexcept {
        return create_cq(eng.ref(), cq);
    }

    /// Creates a reusable zero-alloc timer pre-bound for C++20 coroutine TimerBackendTraits<Timer>.
    [[nodiscard]] static Expected<Timer, Error> create_coro(EngineRef eng) noexcept {
        TimerConfig cfg{};
        cfg.set_callback_raw(&detail::timer_coro_dispatch_trampoline);
        auto res = create(eng, cfg);
        if (!res) {
            return res.error();
        }
        res->mode_ = TimerMode::coro;
        return res;
    }

    [[nodiscard]] static Expected<Timer, Error> create_coro(Engine& eng) noexcept {
        return create_coro(eng.ref());
    }

    [[nodiscard]] static Timer from_native(slc_timer_t h,
                                           TimerMode mode = TimerMode::none) noexcept {
        return Timer(h, mode);
    }

    [[nodiscard]] Status arm_after_ms(uint64_t delay_ms,
                                      void* user_ctx = nullptr,
                                      uint64_t user_tag = 0u) const noexcept {
        return ref().arm_after_ms(delay_ms, user_ctx, user_tag);
    }

    [[nodiscard]] Status arm_at_ns(uint64_t deadline_abs_ns,
                                   void* user_ctx = nullptr,
                                   uint64_t user_tag = 0u) const noexcept {
        return ref().arm_at_ns(deadline_abs_ns, user_ctx, user_tag);
    }

    [[nodiscard]] Status cancel(bool* out_was_armed = nullptr) const noexcept {
        return ref().cancel(out_was_armed);
    }

    [[nodiscard]] Expected<bool, Error> cancel_ex() const noexcept {
        return ref().cancel_ex();
    }

    /// Destroys the owned timer; preserves handle on failure (e.g. Error::busy or Error::would_deadlock).
    [[nodiscard]] Status destroy() noexcept {
        if (handle_ == nullptr) {
            return Status::ok();
        }
        const slc_err_t rc = slc_timer_destroy(handle_);
        if (rc == SLC_OK) {
            handle_ = nullptr;
            mode_ = TimerMode::none;
        }
        return status_from_raw(rc);
    }

    /// Cancels any armed schedule and destroys the timer handle.
    /// Rejects worker/callback/timer threads with Error::would_deadlock without mutating state.
    [[nodiscard]] Status close_and_destroy() noexcept {
        if (handle_ == nullptr) {
            return Status::ok();
        }
        constexpr uint32_t kForbiddenFlags =
            SLC_THREAD_CTX_IN_WORKER | SLC_THREAD_CTX_IN_CALLBACK | SLC_THREAD_CTX_IN_TIMER;
        if ((slc_thread_context_flags() & kForbiddenFlags) != 0u) {
            return Error::would_deadlock;
        }
        bool was_armed = false;
        const slc_err_t cancel_rc = slc_timer_cancel(handle_, &was_armed);
        if (cancel_rc != SLC_OK && cancel_rc != SLC_ERR_FORK_POISONED) {
            return from_raw_error(cancel_rc);
        }
        const slc_err_t rc = detail::destroy_timer_wait_inflight(handle_, mode_);
        if (rc == SLC_OK) {
            handle_ = nullptr;
            mode_ = TimerMode::none;
        }
        return status_from_raw(rc);
    }

    /// Replaces the owned handle; on failure, preserves ownership of both handles.
    [[nodiscard]] Status replace(Timer&& other) noexcept {
        if (this == &other) {
            return Status::ok();
        }
        if (handle_ != nullptr) {
            const Status st = destroy();
            if (!st) {
                return st;
            }
        }
        handle_ = other.handle_;
        mode_ = other.mode_;
        other.handle_ = nullptr;
        other.mode_ = TimerMode::none;
        return Status::ok();
    }

    [[nodiscard]] TimerRef ref() const noexcept { return TimerRef::from_native(handle_); }
    [[nodiscard]] operator TimerRef() const noexcept { return ref(); }

    [[nodiscard]] TimerMode mode() const noexcept { return mode_; }
    [[nodiscard]] bool valid() const noexcept { return handle_ != nullptr; }
    [[nodiscard]] explicit operator bool() const noexcept { return handle_ != nullptr; }
    [[nodiscard]] slc_timer_t native_handle() const noexcept { return handle_; }

    slc_timer_t release() noexcept {
        const slc_timer_t tmp = handle_;
        handle_ = nullptr;
        mode_ = TimerMode::none;
        return tmp;
    }

private:
    explicit Timer(slc_timer_t h, TimerMode mode) noexcept : handle_(h), mode_(mode) {}

    slc_timer_t handle_ = nullptr;
    TimerMode mode_ = TimerMode::none;
};

#endif // defined(SLC_ABI_VERSION_1_7)

} // namespace cxx
} // namespace sluice

#endif // SLUICE_CXX_TIMER_HPP
