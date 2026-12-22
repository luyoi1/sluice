#include "micro_fork_guard.h"

#include <atomic>

#if defined(__unix__) || defined(__APPLE__)
#  include <pthread.h>
#  include <unistd.h>
#  define SLUICE_MICRO_POSIX_FORK 1
#else
#  define SLUICE_MICRO_POSIX_FORK 0
#endif

namespace sluice {
namespace micro {
namespace detail {

namespace {

static constexpr uint64_t kForkRegFailedBit = (uint64_t{1} << 63u);

std::atomic<uint64_t> g_micro_fork_gen{1u};

#if SLUICE_MICRO_POSIX_FORK
void on_micro_fork_child() noexcept {
    // Must remain strictly async-signal-safe: atomic fetch_add only.
    g_micro_fork_gen.fetch_add(1u, std::memory_order_relaxed);
}

pthread_once_t g_micro_atfork_once = PTHREAD_ONCE_INIT;

void register_micro_atfork() noexcept {
    const int rc = ::pthread_atfork(nullptr, nullptr, &on_micro_fork_child);
    if (rc != 0) {
        g_micro_fork_gen.fetch_or(kForkRegFailedBit, std::memory_order_release);
    }
}
#endif

} // namespace

bool micro_fork_ensure_registered() noexcept {
#if SLUICE_MICRO_POSIX_FORK
    if (::pthread_once(&g_micro_atfork_once, &register_micro_atfork) != 0) {
        g_micro_fork_gen.fetch_or(kForkRegFailedBit, std::memory_order_release);
        return false;
    }
    return (g_micro_fork_gen.load(std::memory_order_acquire) & kForkRegFailedBit) == 0u;
#else
    return true;
#endif
}

uint64_t micro_fork_generation() noexcept {
    (void)micro_fork_ensure_registered();
    return g_micro_fork_gen.load(std::memory_order_acquire) & ~kForkRegFailedBit;
}

uint64_t micro_current_pid() noexcept {
#if SLUICE_MICRO_POSIX_FORK
    return static_cast<uint64_t>(::getpid());
#else
    return 0u;
#endif
}

bool micro_fork_is_poisoned(uint64_t create_gen, uint64_t create_pid) noexcept {
    (void)create_pid;
    // Hot-path check: single atomic load, zero ::getpid() syscalls.
    // Known POSIX limitation (matching src/core/fork_guard.cc): raw SYS_fork /
    // clone(2) syscalls bypassing libc pthread_atfork are detected only at cold
    // lifecycle boundaries (create/close) via micro_current_pid().
    const uint64_t cur_gen = g_micro_fork_gen.load(std::memory_order_acquire);
    return (cur_gen & kForkRegFailedBit) != 0u || cur_gen != create_gen;
}

} // namespace detail
} // namespace micro
} // namespace sluice
