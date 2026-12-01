#ifndef SLUICE_CORE_PLATFORM_THREAD_H
#define SLUICE_CORE_PLATFORM_THREAD_H

#include <sluice/sluice_c.h>

#include <cstddef>
#include <cstdint>
#include <pthread.h>

namespace sluice {
namespace core {

class Mutex {
public:
    Mutex() noexcept;
    ~Mutex() noexcept;

    Mutex(const Mutex&) = delete;
    Mutex& operator=(const Mutex&) = delete;

    void lock() noexcept;
    void unlock() noexcept;
    pthread_mutex_t* native_handle() noexcept { return &mu_; }

private:
    pthread_mutex_t mu_{};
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
     * Internal single-chunk wait helper (max_rel_ms caps this call's wait duration;
     * out_chunks is set to 0 if already expired or 1 if a timed wait was issued).
     * Intermediate chunk ETIMEDOUT returns true so the caller re-checks its predicate.
     */
    bool wait_until_ms_impl(Mutex& m, uint64_t abs_monotonic_ms,
                            uint64_t max_rel_ms, uint32_t* out_chunks = nullptr) noexcept;

private:
    pthread_cond_t cv_{};
};

/* Unhooked monotonic clock in ms (CLOCK_UPTIME_RAW on Darwin, CLOCK_MONOTONIC on Linux). */
uint64_t raw_monotonic_now_ms() noexcept;
uint64_t monotonic_now_ms() noexcept;

struct ThreadConfig {
    size_t      stack_bytes = 0;        /* 0 => default 8 MiB */
    size_t      guard_bytes = 65536;    /* >= 64 KiB, page-aligned */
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
    static void* trampoline(void* raw) noexcept;

    pthread_t tid_{};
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
