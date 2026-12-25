#ifndef SLUICE_MICRO_PARKER_H
#define SLUICE_MICRO_PARKER_H

#include <atomic>
#include <cstdint>
#include <cstdio>
#include <cstdlib>
#include <cstring>

#if defined(__APPLE__)
#  include <AvailabilityMacros.h>
#  include <cerrno>
#  include <ctime>
#  include <pthread.h>
#  include <pthread/qos.h>
#  include <sched.h>
#  if defined(__MAC_OS_X_VERSION_MIN_REQUIRED) && __MAC_OS_X_VERSION_MIN_REQUIRED >= 140400
#    include <os/os_sync_wait_on_address.h>
#    define SLUICE_MICRO_USE_DARWIN_WAIT_ON_ADDR 1
#  else
#    define SLUICE_MICRO_USE_DARWIN_WAIT_ON_ADDR 0
#  endif
#elif defined(__linux__)
#  include <cerrno>
#  include <climits>
#  include <ctime>
#  include <linux/futex.h>
#  include <pthread.h>
#  include <sched.h>
#  include <sys/syscall.h>
#  include <unistd.h>
#elif defined(_WIN32)
#  include <windows.h>
#  if defined(_MSC_VER)
#    include <intrin.h>
#  endif
#endif

namespace sluice {
namespace micro {
namespace detail {

static_assert(sizeof(std::atomic<uint32_t>) == sizeof(uint32_t),
              "atomic<uint32_t> must be 4 bytes for OS futex wait");
static_assert(alignof(std::atomic<uint32_t>) == alignof(uint32_t),
              "atomic<uint32_t> must be 4-byte aligned for OS futex wait");

inline void micro_cpu_relax() noexcept {
#if defined(__aarch64__) || defined(__arm64__) || defined(_M_ARM64)
#  if defined(_MSC_VER)
    __isb(_ARM64_BARRIER_SY);
#  else
    // On Apple Silicon and Linux Neoverse/Graviton, `yield` is a 1-cycle NOP;
    // `isb` provides genuine spin-loop backoff without premature futex thrash.
    __asm__ __volatile__("isb" ::: "memory");
#  endif
#elif defined(__x86_64__) || defined(_M_X64) || defined(__i386__) || defined(_M_IX86)
#  if defined(_MSC_VER)
    _mm_pause();
#  else
    __asm__ __volatile__("pause" ::: "memory");
#  endif
#else
    std::atomic_signal_fence(std::memory_order_seq_cst);
#endif
}

inline void micro_thread_yield() noexcept {
#if defined(_WIN32)
    ::SwitchToThread();
#else
    (void)::sched_yield();
#endif
}

inline void micro_set_thread_qos_user_initiated() noexcept {
#if defined(__APPLE__)
    (void)::pthread_set_qos_class_self_np(QOS_CLASS_USER_INITIATED, 0);
#endif
}

inline void micro_set_thread_name(uint32_t worker_idx) noexcept {
#if defined(__linux__) && defined(_GNU_SOURCE)
    char name[16]{};
    (void)std::snprintf(name, sizeof(name), "slc-m%u", worker_idx);
    (void)::pthread_setname_np(::pthread_self(), name);
#elif defined(__APPLE__)
    char name[16]{};
    (void)std::snprintf(name, sizeof(name), "slc-m%u", worker_idx);
    (void)::pthread_setname_np(name);
#else
    (void)worker_idx;
#endif
}

#if defined(__APPLE__) && SLUICE_MICRO_USE_DARWIN_WAIT_ON_ADDR

inline void micro_futex_wait(std::atomic<uint32_t>* addr, uint32_t expected) noexcept {
    while (addr->load(std::memory_order_acquire) == expected) {
        const int rc = ::os_sync_wait_on_address(
            static_cast<void*>(addr),
            static_cast<uint64_t>(expected),
            sizeof(uint32_t),
            OS_SYNC_WAIT_ON_ADDRESS_NONE);
        if (rc >= 0) {
            return;
        }
        // Per <os/os_sync_wait_on_address.h>: transient EINTR, EFAULT, ENOMEM may retry.
        if (errno == EINTR || errno == EFAULT || errno == ENOMEM) {
            continue;
        }
        return;
    }
}

inline void micro_futex_wait_timeout(
    std::atomic<uint32_t>* addr, uint32_t expected, uint64_t timeout_ns) noexcept {
    if (addr->load(std::memory_order_acquire) != expected) {
        return;
    }
    (void)::os_sync_wait_on_address_with_timeout(
        static_cast<void*>(addr),
        static_cast<uint64_t>(expected),
        sizeof(uint32_t),
        OS_SYNC_WAIT_ON_ADDRESS_NONE,
        OS_CLOCK_MACH_ABSOLUTE_TIME,
        timeout_ns);
}

inline void micro_futex_wake_one(std::atomic<uint32_t>* addr) noexcept {
    // ENOENT means no waiter blocked; benign/expected.
    (void)::os_sync_wake_by_address_any(
        static_cast<void*>(addr),
        sizeof(uint32_t),
        OS_SYNC_WAKE_BY_ADDRESS_NONE);
}

inline void micro_futex_wake_all(std::atomic<uint32_t>* addr) noexcept {
    // ENOENT means no waiter blocked; benign/expected.
    (void)::os_sync_wake_by_address_all(
        static_cast<void*>(addr),
        sizeof(uint32_t),
        OS_SYNC_WAKE_BY_ADDRESS_NONE);
}

#elif defined(__APPLE__)

struct FallbackWaitBucket {
    pthread_mutex_t mu = PTHREAD_MUTEX_INITIALIZER;
    pthread_cond_t cv = PTHREAD_COND_INITIALIZER;
};

inline FallbackWaitBucket& micro_wait_bucket(const void* addr) noexcept {
    static FallbackWaitBucket g_buckets[64];
    const std::size_t idx = (reinterpret_cast<std::uintptr_t>(addr) >> 4) & 63u;
    return g_buckets[idx];
}

inline void micro_futex_wait(std::atomic<uint32_t>* addr, uint32_t expected) noexcept {
    FallbackWaitBucket& b = micro_wait_bucket(addr);
    ::pthread_mutex_lock(&b.mu);
    if (addr->load(std::memory_order_acquire) == expected) {
        (void)::pthread_cond_wait(&b.cv, &b.mu);
    }
    ::pthread_mutex_unlock(&b.mu);
}

inline void micro_futex_wait_timeout(
    std::atomic<uint32_t>* addr, uint32_t expected, uint64_t timeout_ns) noexcept {
    FallbackWaitBucket& b = micro_wait_bucket(addr);
    ::pthread_mutex_lock(&b.mu);
    if (addr->load(std::memory_order_acquire) == expected) {
        struct timespec ts{};
        if (::clock_gettime(CLOCK_REALTIME, &ts) == 0) {
            const uint64_t total_ns = static_cast<uint64_t>(ts.tv_nsec) + timeout_ns;
            ts.tv_sec += static_cast<time_t>(total_ns / 1000000000ULL);
            ts.tv_nsec = static_cast<long>(total_ns % 1000000000ULL);
            (void)::pthread_cond_timedwait(&b.cv, &b.mu, &ts);
        }
    }
    ::pthread_mutex_unlock(&b.mu);
}

inline void micro_futex_wake_one(std::atomic<uint32_t>* addr) noexcept {
    FallbackWaitBucket& b = micro_wait_bucket(addr);
    ::pthread_mutex_lock(&b.mu);
    (void)::pthread_cond_broadcast(&b.cv);
    ::pthread_mutex_unlock(&b.mu);
}

inline void micro_futex_wake_all(std::atomic<uint32_t>* addr) noexcept {
    FallbackWaitBucket& b = micro_wait_bucket(addr);
    ::pthread_mutex_lock(&b.mu);
    (void)::pthread_cond_broadcast(&b.cv);
    ::pthread_mutex_unlock(&b.mu);
}

#elif defined(__linux__)

inline void micro_futex_wait(std::atomic<uint32_t>* addr, uint32_t expected) noexcept {
    while (addr->load(std::memory_order_acquire) == expected) {
        const long rc = ::syscall(
            SYS_futex,
            static_cast<void*>(addr),
            FUTEX_WAIT_PRIVATE,
            expected,
            nullptr,
            nullptr,
            0);
        if (rc == 0) {
            return;
        }
        if (errno == EINTR) {
            continue;
        }
        return;
    }
}

inline void micro_futex_wait_timeout(
    std::atomic<uint32_t>* addr, uint32_t expected, uint64_t timeout_ns) noexcept {
    if (addr->load(std::memory_order_acquire) != expected) {
        return;
    }
    struct timespec ts{};
    ts.tv_sec = static_cast<time_t>(timeout_ns / 1000000000ULL);
    ts.tv_nsec = static_cast<long>(timeout_ns % 1000000000ULL);
    (void)::syscall(
        SYS_futex,
        static_cast<void*>(addr),
        FUTEX_WAIT_PRIVATE,
        expected,
        &ts,
        nullptr,
        0);
}

inline void micro_futex_wake_one(std::atomic<uint32_t>* addr) noexcept {
    (void)::syscall(SYS_futex, static_cast<void*>(addr), FUTEX_WAKE_PRIVATE, 1, nullptr, nullptr, 0);
}

inline void micro_futex_wake_all(std::atomic<uint32_t>* addr) noexcept {
    (void)::syscall(
        SYS_futex, static_cast<void*>(addr), FUTEX_WAKE_PRIVATE, INT_MAX, nullptr, nullptr, 0);
}

#elif defined(_WIN32)

inline void micro_futex_wait(std::atomic<uint32_t>* addr, uint32_t expected) noexcept {
    uint32_t cmp = expected;
    (void)::WaitOnAddress(static_cast<void*>(addr), &cmp, sizeof(uint32_t), INFINITE);
}

inline void micro_futex_wait_timeout(
    std::atomic<uint32_t>* addr, uint32_t expected, uint64_t timeout_ns) noexcept {
    if (addr->load(std::memory_order_acquire) != expected) {
        return;
    }
    uint32_t cmp = expected;
    DWORD ms = static_cast<DWORD>((timeout_ns + 999999ULL) / 1000000ULL);
    if (ms == 0u) {
        ms = 1u;
    }
    (void)::WaitOnAddress(static_cast<void*>(addr), &cmp, sizeof(uint32_t), ms);
}

inline void micro_futex_wake_one(std::atomic<uint32_t>* addr) noexcept {
    ::WakeByAddressSingle(static_cast<void*>(addr));
}

inline void micro_futex_wake_all(std::atomic<uint32_t>* addr) noexcept {
    ::WakeByAddressAll(static_cast<void*>(addr));
}

#else

inline void micro_futex_wait(std::atomic<uint32_t>* addr, uint32_t expected) noexcept {
    while (addr->load(std::memory_order_acquire) == expected) {
        micro_thread_yield();
    }
}

inline void micro_futex_wait_timeout(
    std::atomic<uint32_t>* addr, uint32_t expected, uint64_t timeout_ns) noexcept {
    (void)addr;
    (void)expected;
    (void)timeout_ns;
    micro_thread_yield();
}

inline void micro_futex_wake_one(std::atomic<uint32_t>*) noexcept {}
inline void micro_futex_wake_all(std::atomic<uint32_t>*) noexcept {}

#endif

inline void* micro_aligned_alloc(std::size_t align, std::size_t bytes) noexcept {
    if (bytes == 0u) {
        return nullptr;
    }
#if defined(_WIN32)
    void* p = ::_aligned_malloc(bytes, align);
    if (p != nullptr) {
        std::memset(p, 0, bytes);
    }
    return p;
#else
    void* p = nullptr;
    if (::posix_memalign(&p, align, bytes) != 0) {
        return nullptr;
    }
    std::memset(p, 0, bytes);
    return p;
#endif
}

inline void micro_aligned_free(void* p) noexcept {
    if (p == nullptr) {
        return;
    }
#if defined(_WIN32)
    ::_aligned_free(p);
#else
    std::free(p);
#endif
}

} // namespace detail
} // namespace micro
} // namespace sluice

#endif // SLUICE_MICRO_PARKER_H
