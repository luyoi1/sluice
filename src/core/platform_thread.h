#ifndef SLUICE_CORE_PLATFORM_THREAD_H
#define SLUICE_CORE_PLATFORM_THREAD_H

#include <sluice/sluice_c.h>

#include <cstddef>
#include <cstdint>

#if !defined(_WIN32)
#include <pthread.h>
#endif

namespace sluice {
namespace core {

#if defined(_WIN32)
using PlatformThreadId = uint32_t;
#else
using PlatformThreadId = pthread_t;
#endif

PlatformThreadId platform_current_thread_id() noexcept;
bool platform_thread_id_equal(PlatformThreadId a, PlatformThreadId b) noexcept;
void platform_yield() noexcept;

class Mutex {
public:
    Mutex() noexcept;
    ~Mutex() noexcept;

    Mutex(const Mutex&) = delete;
    Mutex& operator=(const Mutex&) = delete;

    void lock() noexcept;
    bool try_lock() noexcept;
    void unlock() noexcept;

#if defined(_WIN32)
    void* native_handle() noexcept { return &mu_; }
#else
    pthread_mutex_t* native_handle() noexcept { return &mu_; }
#endif

private:
#if defined(_WIN32)
    /* Opaque SRWLOCK storage (avoids leaking <windows.h> into headers). */
    struct WinSrwLockStorage {
        void* ptr;
    };
    WinSrwLockStorage mu_{nullptr};
#else
    pthread_mutex_t mu_{};
#endif
};

class LockGuard {
public:
    explicit LockGuard(Mutex& m) noexcept : m_(m) { m_.lock(); }
    ~LockGuard() noexcept { m_.unlock(); }

    LockGuard(const LockGuard&) = delete;
    LockGuard& operator=(const LockGuard&) = delete;

private:
    Mutex& m_;
};

class UniqueLock {
public:
    explicit UniqueLock(Mutex& m) noexcept : m_(&m) { m_->lock(); }
    ~UniqueLock() noexcept {
        if (m_ != nullptr) {
            m_->unlock();
        }
    }

    UniqueLock(const UniqueLock&) = delete;
    UniqueLock& operator=(const UniqueLock&) = delete;

    void release() noexcept { m_ = nullptr; }

private:
    Mutex* m_ = nullptr;
};

class CondVar {
public:
    CondVar() noexcept;
    ~CondVar() noexcept;

    CondVar(const CondVar&) = delete;
    CondVar& operator=(const CondVar&) = delete;

    void notify_one() noexcept;
    void notify_all() noexcept;
    void wait(Mutex& m) noexcept;

    /*
     * Waits at most one bounded chunk (up to 24h) towards abs_monotonic_ms.
     * Returns true on notification, spurious wakeup, or intermediate chunk timeout
     * (so the caller's predicate loop re-checks its predicate under m before re-waiting).
     * Returns false only when raw_monotonic_now_ms() >= abs_monotonic_ms.
     */
    bool wait_until_ms(Mutex& m, uint64_t abs_monotonic_ms) noexcept;

    /*
     * Nanosecond-resolution variant of wait_until_ms() (native timespec ns on POSIX/Darwin;
     * ceiling milliseconds on Win32).
     */
    bool wait_until_ns(Mutex& m, uint64_t abs_monotonic_ns) noexcept;

    bool wait_until_ns_impl(Mutex& m, uint64_t abs_monotonic_ns,
                            uint64_t max_rel_ns, uint32_t* out_chunks = nullptr) noexcept;

    /*
     * Internal single-chunk wait helper (max_rel_ms caps this call's wait duration;
     * out_chunks is set to 0 if already expired or 1 if a timed wait was issued).
     * Intermediate chunk ETIMEDOUT returns true so the caller re-checks its predicate.
     */
    bool wait_until_ms_impl(Mutex& m, uint64_t abs_monotonic_ms,
                            uint64_t max_rel_ms, uint32_t* out_chunks = nullptr) noexcept;

private:
#if defined(_WIN32)
    /* Opaque CONDITION_VARIABLE storage (avoids leaking <windows.h> into headers). */
    struct WinCondVarStorage {
        void* ptr;
    };
    WinCondVarStorage cv_{nullptr};
#else
    pthread_cond_t cv_{};
#endif
};

/* Unhooked monotonic clock in ms/ns (QPC on Win32, CLOCK_UPTIME_RAW on Darwin, CLOCK_MONOTONIC on Linux). */
uint64_t raw_monotonic_now_ms() noexcept;
uint64_t monotonic_now_ms() noexcept;
uint64_t raw_monotonic_now_ns() noexcept;
uint64_t monotonic_now_ns() noexcept;
uint64_t timer_now_ns() noexcept;
#if defined(SLUICE_ENABLE_TEST_HOOKS)
bool is_monotonic_clock_hooked() noexcept;
bool is_monotonic_clock_ns_hooked() noexcept;
#endif

inline uint64_t ms_to_ns_sat(uint64_t ms) noexcept {
    constexpr uint64_t kNsPerMs = UINT64_C(1000000);
    return (ms > UINT64_MAX / kNsPerMs) ? UINT64_MAX : (ms * kNsPerMs);
}

inline uint64_t to_raw_wait_deadline_ns(uint64_t now_ns, uint64_t deadline_ns) noexcept {
    if (deadline_ns <= now_ns) {
        return raw_monotonic_now_ns();
    }
#if defined(SLUICE_ENABLE_TEST_HOOKS)
    if (is_monotonic_clock_ns_hooked()) {
        uint64_t wait_ns = deadline_ns - now_ns;
        constexpr uint64_t kMaxHookWaitNs = UINT64_C(2000000); /* 2ms */
        if (wait_ns > kMaxHookWaitNs) {
            wait_ns = kMaxHookWaitNs;
        }
        const uint64_t raw_now = raw_monotonic_now_ns();
        return (wait_ns > UINT64_MAX - raw_now) ? UINT64_MAX : (raw_now + wait_ns);
    }
#endif
    return deadline_ns;
}

/* Convert a logical monotonic_now_ms()-based deadline into a raw_monotonic_now_ms() deadline
 * suitable for CondVar::wait_until_ms(). Under Hooks virtual clock, caps each wait chunk to 2ms
 * on the raw clock so callers release their mutex and avoid spinning when virtual time < host uptime. */
inline uint64_t to_raw_wait_deadline_ms(uint64_t now_ms, uint64_t deadline_ms) noexcept {
    if (deadline_ms <= now_ms) {
        return raw_monotonic_now_ms();
    }
#if defined(SLUICE_ENABLE_TEST_HOOKS)
    if (is_monotonic_clock_hooked()) {
        uint64_t wait_ms = deadline_ms - now_ms;
        if (wait_ms > 2u) {
            wait_ms = 2u;
        }
        const uint64_t raw_now = raw_monotonic_now_ms();
        return (wait_ms > UINT64_MAX - raw_now) ? UINT64_MAX : (raw_now + wait_ms);
    }
#endif
    return deadline_ms;
}

struct ThreadConfig {
    size_t      stack_bytes = 0;        /* 0 => default 8 MiB (Win32: reserved stack size, <= UINT_MAX) */
    size_t      guard_bytes = 65536;    /* POSIX: >= 64 KiB page-aligned guard; Win32: ignored (OS manages default stack guard page) */
    int32_t     cpu_pin_id = -1;        /* < 0 => no affinity pin */
    const char* name = nullptr;         /* Truncated to 15 chars on Linux */
};

class PlatformThread {
public:
    PlatformThread() noexcept = default;
    ~PlatformThread() noexcept = default;

    PlatformThread(const PlatformThread&) = delete;
    PlatformThread& operator=(const PlatformThread&) = delete;

    slc_err_t start(void (*entry)(void*) noexcept, void* arg, const ThreadConfig& cfg) noexcept;
    bool join() noexcept;
    bool joinable() const noexcept { return started_ && !joined_; }

private:
#if defined(_WIN32)
    static unsigned __stdcall win32_trampoline(void* raw);
    void* handle_ = nullptr;
#else
    static void* trampoline(void* raw) noexcept;
    pthread_t tid_{};
#endif

    bool started_ = false;
    bool joined_ = false;

    void (*entry_)(void*) noexcept = nullptr;
    void* arg_ = nullptr;
    int32_t cpu_pin_id_ = -1;
    char name_[16]{};
};

} // namespace core
} // namespace sluice

#endif // SLUICE_CORE_PLATFORM_THREAD_H
