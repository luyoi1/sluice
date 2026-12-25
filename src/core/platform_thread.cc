#if defined(__APPLE__) && !defined(_DARWIN_C_SOURCE)
#define _DARWIN_C_SOURCE 1
#endif

#include "core/platform_thread.h"
#include "core/test_hooks.h"

#include <algorithm>
#include <cerrno>
#include <climits>
#include <cstdint>
#include <cstring>

#if defined(_WIN32)
#include <atomic>
#ifndef WIN32_LEAN_AND_MEAN
#define WIN32_LEAN_AND_MEAN
#endif
#ifndef NOMINMAX
#define NOMINMAX
#endif
#include <windows.h>
#include <process.h>
#else
#if defined(__APPLE__)
#include <pthread/qos.h>
#endif
#include <sched.h>
#include <signal.h>
#include <time.h>
#include <unistd.h>
#endif

#if defined(SLUICE_ENABLE_TEST_HOOKS)
SLUICE_DECLARE_TEST_HOOK(uint64_t, sluice_test_monotonic_now_ms, (uint64_t real_now_ms))
SLUICE_DECLARE_TEST_HOOK(uint64_t, sluice_test_monotonic_now_ns, (uint64_t real_now_ns))
#endif

namespace sluice {
namespace core {

namespace {

constexpr size_t kDefaultStackBytes = 8u * 1024u * 1024u;
#if defined(_WIN32)
constexpr size_t kMinStackBytes = 64u * 1024u;
#else
constexpr size_t kMinGuardBytes = 64u * 1024u;
#endif

size_t query_page_size() noexcept {
#if defined(_WIN32)
    SYSTEM_INFO si{};
    ::GetSystemInfo(&si);
    return (si.dwPageSize > 0u) ? static_cast<size_t>(si.dwPageSize) : 4096u;
#else
    long ps = ::sysconf(_SC_PAGESIZE);
    return (ps > 0) ? static_cast<size_t>(ps) : 4096u;
#endif
}

size_t align_up(size_t val, size_t align) noexcept {
    if (align == 0) {
        return val;
    }
    const size_t rem = val % align;
    return rem == 0 ? val : (val + (align - rem));
}

#if defined(_WIN32)
uint64_t query_qpc_frequency() noexcept {
    static std::atomic<uint64_t> s_freq{0u};
    uint64_t f = s_freq.load(std::memory_order_relaxed);
    if (f == 0u) {
        LARGE_INTEGER li{};
        ::QueryPerformanceFrequency(&li);
        f = (li.QuadPart > 0) ? static_cast<uint64_t>(li.QuadPart) : UINT64_C(1);
        s_freq.store(f, std::memory_order_relaxed);
    }
    return f;
}
#endif

} // namespace

#if defined(_WIN32)

static_assert(sizeof(SRWLOCK) == sizeof(void*), "SRWLOCK size mismatch");
static_assert(alignof(SRWLOCK) == alignof(void*), "SRWLOCK alignment mismatch");
static_assert(sizeof(CONDITION_VARIABLE) == sizeof(void*), "CONDITION_VARIABLE size mismatch");
static_assert(alignof(CONDITION_VARIABLE) == alignof(void*), "CONDITION_VARIABLE alignment mismatch");

PlatformThreadId platform_current_thread_id() noexcept {
    return static_cast<PlatformThreadId>(::GetCurrentThreadId());
}

bool platform_thread_id_equal(PlatformThreadId a, PlatformThreadId b) noexcept {
    return a == b;
}

void platform_yield() noexcept {
    (void)::SwitchToThread();
}

Mutex::Mutex() noexcept {
    ::InitializeSRWLock(reinterpret_cast<SRWLOCK*>(&mu_));
}

Mutex::~Mutex() noexcept = default;

void Mutex::lock() noexcept {
    ::AcquireSRWLockExclusive(reinterpret_cast<SRWLOCK*>(&mu_));
}

bool Mutex::try_lock() noexcept {
    return ::TryAcquireSRWLockExclusive(reinterpret_cast<SRWLOCK*>(&mu_)) != 0;
}

void Mutex::unlock() noexcept {
    ::ReleaseSRWLockExclusive(reinterpret_cast<SRWLOCK*>(&mu_));
}

CondVar::CondVar() noexcept {
    ::InitializeConditionVariable(reinterpret_cast<CONDITION_VARIABLE*>(&cv_));
}

CondVar::~CondVar() noexcept = default;

void CondVar::notify_one() noexcept {
    ::WakeConditionVariable(reinterpret_cast<CONDITION_VARIABLE*>(&cv_));
}

void CondVar::notify_all() noexcept {
    ::WakeAllConditionVariable(reinterpret_cast<CONDITION_VARIABLE*>(&cv_));
}

void CondVar::wait(Mutex& m) noexcept {
    (void)::SleepConditionVariableSRW(
        reinterpret_cast<CONDITION_VARIABLE*>(&cv_),
        reinterpret_cast<SRWLOCK*>(m.native_handle()),
        INFINITE,
        0);
}

bool CondVar::wait_until_ms_impl(Mutex& m, uint64_t abs_monotonic_ms,
                                 uint64_t max_rel_ms, uint32_t* out_chunks) noexcept {
    const uint64_t effective_max_rel = (max_rel_ms == 0u) ? 1u : max_rel_ms;
    const uint64_t raw_now = raw_monotonic_now_ms();
    if (abs_monotonic_ms <= raw_now) {
        if (out_chunks != nullptr) {
            *out_chunks = 0u;
        }
        return false;
    }
    const uint64_t diff = abs_monotonic_ms - raw_now;
    uint64_t chunk = (diff < effective_max_rel) ? diff : effective_max_rel;
    /* Cap single wait below 0x7FFFFFFF ms so DWORD never overflows or aliases INFINITE. */
    constexpr uint64_t kMaxWin32ChunkMs = UINT64_C(0x7FFFFFFF);
    if (chunk > kMaxWin32ChunkMs) {
        chunk = kMaxWin32ChunkMs;
    }
    if (out_chunks != nullptr) {
        *out_chunks = 1u;
    }
    const BOOL ok = ::SleepConditionVariableSRW(
        reinterpret_cast<CONDITION_VARIABLE*>(&cv_),
        reinterpret_cast<SRWLOCK*>(m.native_handle()),
        static_cast<DWORD>(chunk),
        0);
    if (ok != 0 || ::GetLastError() != ERROR_TIMEOUT) {
        return true;
    }
    return raw_monotonic_now_ms() < abs_monotonic_ms;
}

bool CondVar::wait_until_ns_impl(Mutex& m, uint64_t abs_monotonic_ns,
                                 uint64_t max_rel_ns, uint32_t* out_chunks) noexcept {
    const uint64_t effective_max_rel_ns = (max_rel_ns == 0u) ? UINT64_C(1000000) : max_rel_ns;
    const uint64_t raw_now = raw_monotonic_now_ns();
    if (abs_monotonic_ns <= raw_now) {
        if (out_chunks != nullptr) {
            *out_chunks = 0u;
        }
        return false;
    }
    const uint64_t diff_ns = abs_monotonic_ns - raw_now;
    const uint64_t chunk_ns = (diff_ns < effective_max_rel_ns) ? diff_ns : effective_max_rel_ns;
    constexpr uint64_t kNsPerMs = UINT64_C(1000000);
    uint64_t chunk_ms = (chunk_ns > UINT64_MAX - (kNsPerMs - 1u))
        ? (UINT64_MAX / kNsPerMs)
        : ((chunk_ns + (kNsPerMs - 1u)) / kNsPerMs);
    if (chunk_ms == 0u) {
        chunk_ms = 1u;
    }
    constexpr uint64_t kMaxWin32ChunkMs = UINT64_C(0x7FFFFFFF);
    if (chunk_ms > kMaxWin32ChunkMs) {
        chunk_ms = kMaxWin32ChunkMs;
    }
    if (out_chunks != nullptr) {
        *out_chunks = 1u;
    }
    const BOOL ok = ::SleepConditionVariableSRW(
        reinterpret_cast<CONDITION_VARIABLE*>(&cv_),
        reinterpret_cast<SRWLOCK*>(m.native_handle()),
        static_cast<DWORD>(chunk_ms),
        0);
    if (ok != 0 || ::GetLastError() != ERROR_TIMEOUT) {
        return true;
    }
    return raw_monotonic_now_ns() < abs_monotonic_ns;
}

uint64_t raw_monotonic_now_ms() noexcept {
    const uint64_t freq = query_qpc_frequency();
    LARGE_INTEGER counter{};
    ::QueryPerformanceCounter(&counter);
    const uint64_t qpc = (counter.QuadPart > 0) ? static_cast<uint64_t>(counter.QuadPart) : 0u;
    return (qpc / freq) * UINT64_C(1000) + ((qpc % freq) * UINT64_C(1000)) / freq;
}

uint64_t raw_monotonic_now_ns() noexcept {
    const uint64_t freq = query_qpc_frequency();
    LARGE_INTEGER counter{};
    ::QueryPerformanceCounter(&counter);
    const uint64_t qpc = (counter.QuadPart > 0) ? static_cast<uint64_t>(counter.QuadPart) : 0u;
    return (qpc / freq) * UINT64_C(1000000000) + ((qpc % freq) * UINT64_C(1000000000)) / freq;
}

unsigned __stdcall PlatformThread::win32_trampoline(void* raw) {
    auto* self = static_cast<PlatformThread*>(raw);
    if (self->cpu_pin_id_ >= 0) {
        const WORD group_count = ::GetActiveProcessorGroupCount();
        uint32_t remaining = static_cast<uint32_t>(self->cpu_pin_id_);
        for (WORD g = 0u; g < group_count; ++g) {
            const DWORD procs = ::GetActiveProcessorCount(g);
            if (procs == 0u) {
                continue;
            }
            if (remaining < procs) {
                if (remaining < static_cast<uint32_t>(sizeof(KAFFINITY) * 8u)) {
                    GROUP_AFFINITY ga;
                    std::memset(&ga, 0, sizeof(ga));
                    ga.Group = g;
                    ga.Mask = static_cast<KAFFINITY>(1) << remaining;
                    (void)::SetThreadGroupAffinity(::GetCurrentThread(), &ga, nullptr);
                }
                break;
            }
            remaining -= procs;
        }
    }
    self->entry_(self->arg_);
    return 0u;
}

slc_err_t PlatformThread::start(void (*entry)(void*) noexcept, void* arg,
                                const ThreadConfig& cfg) noexcept {
    if (entry == nullptr || started_) {
        return SLC_ERR_INVALID_ARG;
    }

    entry_ = entry;
    arg_ = arg;
    cpu_pin_id_ = cfg.cpu_pin_id;
    std::memset(name_, 0, sizeof(name_));
    if (cfg.name != nullptr) {
        std::strncpy(name_, cfg.name, sizeof(name_) - 1);
        name_[sizeof(name_) - 1] = '\0';
    }

    const size_t page = query_page_size();
    const size_t raw_stack = (cfg.stack_bytes == 0u) ? kDefaultStackBytes : cfg.stack_bytes;
    if (raw_stack > SIZE_MAX - page) {
        return SLC_ERR_INVALID_ARG;
    }
    const size_t stack_bytes = align_up(std::max(raw_stack, kMinStackBytes), page);
    if (stack_bytes > static_cast<size_t>(UINT_MAX)) {
        return SLC_ERR_INVALID_ARG;
    }

    /*
     * On Windows, STACK_SIZE_PARAM_IS_A_RESERVATION reserves total stack address space while
     * the OS commits pages on demand and maintains its default guard page; cfg.guard_bytes
     * does not create a custom guard-size mapping on Win32.
     */
    unsigned win_tid = 0u;
    const uintptr_t h = ::_beginthreadex(
        nullptr,
        static_cast<unsigned>(stack_bytes),
        &PlatformThread::win32_trampoline,
        this,
        STACK_SIZE_PARAM_IS_A_RESERVATION,
        &win_tid);
    if (h == 0u) {
        return SLC_ERR_THREAD_CREATE;
    }

    handle_ = reinterpret_cast<void*>(h);
    started_ = true;
    joined_ = false;
    return SLC_OK;
}

bool PlatformThread::join() noexcept {
    if (!started_ || joined_) {
        return true;
    }
    const DWORD rc = ::WaitForSingleObject(static_cast<HANDLE>(handle_), INFINITE);
    if (rc == WAIT_OBJECT_0) {
        (void)::CloseHandle(static_cast<HANDLE>(handle_));
        handle_ = nullptr;
        joined_ = true;
        return true;
    }
    return false;
}

#else /* !defined(_WIN32) */

PlatformThreadId platform_current_thread_id() noexcept {
    return ::pthread_self();
}

bool platform_thread_id_equal(PlatformThreadId a, PlatformThreadId b) noexcept {
    return ::pthread_equal(a, b) != 0;
}

void platform_yield() noexcept {
    (void)::sched_yield();
}

Mutex::Mutex() noexcept {
    (void)::pthread_mutex_init(&mu_, nullptr);
}

Mutex::~Mutex() noexcept {
    (void)::pthread_mutex_destroy(&mu_);
}

void Mutex::lock() noexcept {
    (void)::pthread_mutex_lock(&mu_);
}

bool Mutex::try_lock() noexcept {
    return ::pthread_mutex_trylock(&mu_) == 0;
}

void Mutex::unlock() noexcept {
    (void)::pthread_mutex_unlock(&mu_);
}

CondVar::CondVar() noexcept {
#if defined(__APPLE__)
    (void)::pthread_cond_init(&cv_, nullptr);
#else
    pthread_condattr_t attr;
    if (::pthread_condattr_init(&attr) == 0) {
        (void)::pthread_condattr_setclock(&attr, CLOCK_MONOTONIC);
        (void)::pthread_cond_init(&cv_, &attr);
        (void)::pthread_condattr_destroy(&attr);
    } else {
        (void)::pthread_cond_init(&cv_, nullptr);
    }
#endif
}

CondVar::~CondVar() noexcept {
    (void)::pthread_cond_destroy(&cv_);
}

void CondVar::notify_one() noexcept {
    (void)::pthread_cond_signal(&cv_);
}

void CondVar::notify_all() noexcept {
    (void)::pthread_cond_broadcast(&cv_);
}

void CondVar::wait(Mutex& m) noexcept {
    (void)::pthread_cond_wait(&cv_, m.native_handle());
}

bool CondVar::wait_until_ms_impl(Mutex& m, uint64_t abs_monotonic_ms,
                                 uint64_t max_rel_ms, uint32_t* out_chunks) noexcept {
    const uint64_t effective_max_rel = (max_rel_ms == 0u) ? 1u : max_rel_ms;
    const uint64_t raw_now = raw_monotonic_now_ms();
    if (abs_monotonic_ms <= raw_now) {
        if (out_chunks != nullptr) {
            *out_chunks = 0u;
        }
        return false;
    }
    const uint64_t diff = abs_monotonic_ms - raw_now;
    const uint64_t chunk = (diff < effective_max_rel) ? diff : effective_max_rel;
    if (out_chunks != nullptr) {
        *out_chunks = 1u;
    }
#if defined(__APPLE__)
    struct timespec rel{};
    rel.tv_sec = static_cast<time_t>(chunk / 1000u);
    rel.tv_nsec = static_cast<long>((chunk % 1000u) * 1000000u);
    const int rc = ::pthread_cond_timedwait_relative_np(&cv_, m.native_handle(), &rel);
#else
    /* Clamp absurdly large deadlines to ~126 years to keep kernel ktime_t valid. */
    constexpr uint64_t kMaxAbsSec = 4000000000ULL;
    const uint64_t chunk_abs =
        (raw_now <= UINT64_MAX - chunk) ? (raw_now + chunk) : UINT64_MAX;
    const uint64_t raw_sec = chunk_abs / 1000u;
    struct timespec ts{};
    if (raw_sec > kMaxAbsSec) {
        ts.tv_sec = static_cast<time_t>(kMaxAbsSec);
        ts.tv_nsec = 0;
    } else {
        ts.tv_sec = static_cast<time_t>(raw_sec);
        ts.tv_nsec = static_cast<long>((chunk_abs % 1000u) * 1000000u);
    }
    const int rc = ::pthread_cond_timedwait(&cv_, m.native_handle(), &ts);
#endif
    if (rc != ETIMEDOUT) {
        return true;
    }
    /*
     * Intermediate chunk ETIMEDOUT before abs_monotonic_ms returns true (spurious
     * wakeup) so the caller's predicate loop re-checks its predicate under m
     * before sleeping again, preventing lost wakeups across chunk boundaries.
     */
    return raw_monotonic_now_ms() < abs_monotonic_ms;
}

bool CondVar::wait_until_ns_impl(Mutex& m, uint64_t abs_monotonic_ns,
                                 uint64_t max_rel_ns, uint32_t* out_chunks) noexcept {
    const uint64_t effective_max_rel = (max_rel_ns == 0u) ? UINT64_C(1) : max_rel_ns;
    const uint64_t raw_now = raw_monotonic_now_ns();
    if (abs_monotonic_ns <= raw_now) {
        if (out_chunks != nullptr) {
            *out_chunks = 0u;
        }
        return false;
    }
    const uint64_t diff = abs_monotonic_ns - raw_now;
    const uint64_t chunk = (diff < effective_max_rel) ? diff : effective_max_rel;
    if (out_chunks != nullptr) {
        *out_chunks = 1u;
    }
    constexpr uint64_t kNsPerSec = UINT64_C(1000000000);
#if defined(__APPLE__)
    struct timespec rel{};
    rel.tv_sec = static_cast<time_t>(chunk / kNsPerSec);
    rel.tv_nsec = static_cast<long>(chunk % kNsPerSec);
    const int rc = ::pthread_cond_timedwait_relative_np(&cv_, m.native_handle(), &rel);
#else
    constexpr uint64_t kMaxAbsSec = 4000000000ULL;
    const uint64_t chunk_abs =
        (raw_now <= UINT64_MAX - chunk) ? (raw_now + chunk) : UINT64_MAX;
    const uint64_t raw_sec = chunk_abs / kNsPerSec;
    struct timespec ts{};
    if (raw_sec > kMaxAbsSec) {
        ts.tv_sec = static_cast<time_t>(kMaxAbsSec);
        ts.tv_nsec = 0;
    } else {
        ts.tv_sec = static_cast<time_t>(raw_sec);
        ts.tv_nsec = static_cast<long>(chunk_abs % kNsPerSec);
    }
    const int rc = ::pthread_cond_timedwait(&cv_, m.native_handle(), &ts);
#endif
    if (rc != ETIMEDOUT) {
        return true;
    }
    return raw_monotonic_now_ns() < abs_monotonic_ns;
}

uint64_t raw_monotonic_now_ms() noexcept {
    struct timespec ts{};
#if defined(__APPLE__)
    (void)::clock_gettime(CLOCK_UPTIME_RAW, &ts);
#else
    (void)::clock_gettime(CLOCK_MONOTONIC, &ts);
#endif
    return static_cast<uint64_t>(ts.tv_sec) * 1000u +
           static_cast<uint64_t>(ts.tv_nsec) / 1000000u;
}

uint64_t raw_monotonic_now_ns() noexcept {
    struct timespec ts{};
#if defined(__APPLE__)
    (void)::clock_gettime(CLOCK_UPTIME_RAW, &ts);
#else
    (void)::clock_gettime(CLOCK_MONOTONIC, &ts);
#endif
    return static_cast<uint64_t>(ts.tv_sec) * UINT64_C(1000000000) +
           static_cast<uint64_t>(ts.tv_nsec);
}

void* PlatformThread::trampoline(void* raw) noexcept {
    auto* self = static_cast<PlatformThread*>(raw);
    if (self->name_[0] != '\0') {
#if defined(__linux__)
        (void)::pthread_setname_np(::pthread_self(), self->name_);
#elif defined(__APPLE__)
        (void)::pthread_setname_np(self->name_);
#endif
    }
#if defined(__APPLE__)
    /* Opt into Performance cores on Apple Silicon without spawning hidden threads. */
    (void)::pthread_set_qos_class_self_np(QOS_CLASS_USER_INITIATED, 0);
#endif
    if (self->cpu_pin_id_ >= 0) {
#if defined(__linux__)
        const size_t cpu = static_cast<size_t>(self->cpu_pin_id_);
        if (cpu < CPU_SETSIZE) {
            cpu_set_t set;
            CPU_ZERO(&set);
            CPU_SET(cpu, &set);
            (void)::pthread_setaffinity_np(::pthread_self(), sizeof(set), &set);
        } else if (cpu < 65536u) {
            const size_t ncpus = cpu + 1u;
            cpu_set_t* set = CPU_ALLOC(ncpus);
            if (set != nullptr) {
                const size_t sz = CPU_ALLOC_SIZE(ncpus);
                CPU_ZERO_S(sz, set);
                CPU_SET_S(cpu, sz, set);
                (void)::pthread_setaffinity_np(::pthread_self(), sz, set);
                CPU_FREE(set);
            }
        }
#endif
    }
    self->entry_(self->arg_);
    return nullptr;
}

slc_err_t PlatformThread::start(void (*entry)(void*) noexcept, void* arg,
                                const ThreadConfig& cfg) noexcept {
    if (entry == nullptr || started_) {
        return SLC_ERR_INVALID_ARG;
    }

    entry_ = entry;
    arg_ = arg;
    cpu_pin_id_ = cfg.cpu_pin_id;
    std::memset(name_, 0, sizeof(name_));
    if (cfg.name != nullptr) {
        std::strncpy(name_, cfg.name, sizeof(name_) - 1);
        name_[sizeof(name_) - 1] = '\0';
    }

    const size_t page = query_page_size();
    const size_t raw_stack = (cfg.stack_bytes == 0) ? kDefaultStackBytes : cfg.stack_bytes;
    if (raw_stack > SIZE_MAX - page || cfg.guard_bytes > SIZE_MAX - page) {
        return SLC_ERR_INVALID_ARG;
    }
    size_t stack_bytes = align_up(raw_stack, page);
#ifdef PTHREAD_STACK_MIN
    if (stack_bytes < static_cast<size_t>(PTHREAD_STACK_MIN)) {
        stack_bytes = align_up(static_cast<size_t>(PTHREAD_STACK_MIN), page);
    }
#endif
    const size_t guard_bytes = align_up(std::max(cfg.guard_bytes, kMinGuardBytes), page);

    pthread_attr_t attr;
    if (::pthread_attr_init(&attr) != 0) {
        return SLC_ERR_THREAD_CREATE;
    }

    int attr_rc = ::pthread_attr_setstacksize(&attr, stack_bytes);
    if (attr_rc == 0) {
        attr_rc = ::pthread_attr_setguardsize(&attr, guard_bytes);
    }
    if (attr_rc != 0) {
        (void)::pthread_attr_destroy(&attr);
        return SLC_ERR_THREAD_CREATE;
    }

    /* Block asynchronous signals during pthread_create so worker threads start clean */
    sigset_t block_mask;
    sigset_t old_mask;
    sigfillset(&block_mask);
    sigdelset(&block_mask, SIGSEGV);
    sigdelset(&block_mask, SIGBUS);
    sigdelset(&block_mask, SIGFPE);
    sigdelset(&block_mask, SIGILL);
    sigdelset(&block_mask, SIGABRT);
    sigdelset(&block_mask, SIGTRAP);
    sigdelset(&block_mask, SIGSYS);
#ifdef SIGPROF
    sigdelset(&block_mask, SIGPROF);
#endif

    const int mask_rc = ::pthread_sigmask(SIG_BLOCK, &block_mask, &old_mask);
    const int create_rc = ::pthread_create(&tid_, &attr, &PlatformThread::trampoline, this);
    if (mask_rc == 0) {
        (void)::pthread_sigmask(SIG_SETMASK, &old_mask, nullptr);
    }
    (void)::pthread_attr_destroy(&attr);

    if (create_rc != 0) {
        return SLC_ERR_THREAD_CREATE;
    }

    started_ = true;
    joined_ = false;
    return SLC_OK;
}

bool PlatformThread::join() noexcept {
    if (!started_ || joined_) {
        return true;
    }
    const int rc = ::pthread_join(tid_, nullptr);
    joined_ = (rc == 0);
    return rc == 0;
}

#endif /* defined(_WIN32) */

bool CondVar::wait_until_ms(Mutex& m, uint64_t abs_monotonic_ms) noexcept {
    constexpr uint64_t kMaxRelMs = UINT64_C(86400000); /* 24h chunk cap */
    return wait_until_ms_impl(m, abs_monotonic_ms, kMaxRelMs, nullptr);
}

bool CondVar::wait_until_ns(Mutex& m, uint64_t abs_monotonic_ns) noexcept {
    constexpr uint64_t kMaxRelNs = UINT64_C(86400000000000); /* 24h chunk cap */
    return wait_until_ns_impl(m, abs_monotonic_ns, kMaxRelNs, nullptr);
}

uint64_t monotonic_now_ms() noexcept {
    const uint64_t real_now = raw_monotonic_now_ms();
#if defined(SLUICE_ENABLE_TEST_HOOKS)
    if (auto fn = SLUICE_GET_TEST_HOOK(sluice_test_monotonic_now_ms); fn != nullptr) {
        return fn(real_now);
    }
#endif
    return real_now;
}

uint64_t monotonic_now_ns() noexcept {
    const uint64_t real_now = raw_monotonic_now_ns();
#if defined(SLUICE_ENABLE_TEST_HOOKS)
    if (auto fn = SLUICE_GET_TEST_HOOK(sluice_test_monotonic_now_ns); fn != nullptr) {
        return fn(real_now);
    }
#endif
    return real_now;
}

uint64_t timer_now_ns() noexcept {
#if defined(SLUICE_ENABLE_TEST_HOOKS)
    if (auto fn_ns = SLUICE_GET_TEST_HOOK(sluice_test_monotonic_now_ns); fn_ns != nullptr) {
        return fn_ns(raw_monotonic_now_ns());
    }
    if (auto fn_ms = SLUICE_GET_TEST_HOOK(sluice_test_monotonic_now_ms); fn_ms != nullptr) {
        return ms_to_ns_sat(fn_ms(raw_monotonic_now_ms()));
    }
#endif
    return raw_monotonic_now_ns();
}

#if defined(SLUICE_ENABLE_TEST_HOOKS)
bool is_monotonic_clock_hooked() noexcept {
    return SLUICE_GET_TEST_HOOK(sluice_test_monotonic_now_ms) != nullptr;
}

bool is_monotonic_clock_ns_hooked() noexcept {
    return SLUICE_GET_TEST_HOOK(sluice_test_monotonic_now_ns) != nullptr ||
           SLUICE_GET_TEST_HOOK(sluice_test_monotonic_now_ms) != nullptr;
}
#endif

} // namespace core
} // namespace sluice
