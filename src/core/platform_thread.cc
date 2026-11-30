#include "core/platform_thread.h"

#include <algorithm>
#include <cerrno>
#include <climits>
#include <cstdint>
#include <cstring>
#include <sched.h>
#include <signal.h>
#include <time.h>
#include <unistd.h>

#if defined(SLUICE_ENABLE_TEST_HOOKS)
extern "C" __attribute__((weak)) uint64_t sluice_test_monotonic_now_ms(uint64_t real_now_ms);
#endif

namespace sluice {
namespace core {

namespace {

constexpr size_t kDefaultStackBytes = 8u * 1024u * 1024u;
constexpr size_t kMinGuardBytes = 64u * 1024u;

size_t query_page_size() noexcept {
    long ps = ::sysconf(_SC_PAGESIZE);
    return (ps > 0) ? static_cast<size_t>(ps) : 4096u;
}

size_t align_up(size_t val, size_t align) noexcept {
    if (align == 0) {
        return val;
    }
    const size_t rem = val % align;
    return rem == 0 ? val : (val + (align - rem));
}

} // namespace

Mutex::Mutex() noexcept {
    (void)::pthread_mutex_init(&mu_, nullptr);
}

Mutex::~Mutex() noexcept {
    (void)::pthread_mutex_destroy(&mu_);
}

void Mutex::lock() noexcept {
    (void)::pthread_mutex_lock(&mu_);
}

void Mutex::unlock() noexcept {
    (void)::pthread_mutex_unlock(&mu_);
}

CondVar::CondVar() noexcept {
    pthread_condattr_t attr;
    if (::pthread_condattr_init(&attr) == 0) {
        (void)::pthread_condattr_setclock(&attr, CLOCK_MONOTONIC);
        (void)::pthread_cond_init(&cv_, &attr);
        (void)::pthread_condattr_destroy(&attr);
    } else {
        (void)::pthread_cond_init(&cv_, nullptr);
    }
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

bool CondVar::wait_until_ms(Mutex& m, uint64_t abs_monotonic_ms) noexcept {
    /* Clamp absurdly large deadlines (e.g., UINT64_MAX) to ~126 years to keep kernel ktime_t valid. */
    constexpr uint64_t kMaxAbsSec = 4000000000ULL;
    const uint64_t raw_sec = abs_monotonic_ms / 1000u;
    struct timespec ts{};
    if (raw_sec > kMaxAbsSec) {
        ts.tv_sec = static_cast<time_t>(kMaxAbsSec);
        ts.tv_nsec = 0;
    } else {
        ts.tv_sec = static_cast<time_t>(raw_sec);
        ts.tv_nsec = static_cast<long>((abs_monotonic_ms % 1000u) * 1000000u);
    }
    int rc = ::pthread_cond_timedwait(&cv_, m.native_handle(), &ts);
    return rc != ETIMEDOUT;
}

uint64_t monotonic_now_ms() noexcept {
    struct timespec ts{};
    (void)::clock_gettime(CLOCK_MONOTONIC, &ts);
    const uint64_t real_now = static_cast<uint64_t>(ts.tv_sec) * 1000u +
                              static_cast<uint64_t>(ts.tv_nsec) / 1000000u;
#if defined(SLUICE_ENABLE_TEST_HOOKS)
    if (sluice_test_monotonic_now_ms != nullptr) {
        return sluice_test_monotonic_now_ms(real_now);
    }
#endif
    return real_now;
}

void* PlatformThread::trampoline(void* raw) noexcept {
    auto* self = static_cast<PlatformThread*>(raw);
    if (self->name_[0] != '\0') {
#if defined(__linux__)
        (void)::pthread_setname_np(::pthread_self(), self->name_);
#endif
    }
    if (self->cpu_pin_id_ >= 0) {
#if defined(__linux__)
        cpu_set_t set;
        CPU_ZERO(&set);
        if (static_cast<size_t>(self->cpu_pin_id_) < CPU_SETSIZE) {
            CPU_SET(static_cast<size_t>(self->cpu_pin_id_), &set);
            (void)::pthread_setaffinity_np(::pthread_self(), sizeof(set), &set);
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

} // namespace core
} // namespace sluice
