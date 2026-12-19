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

std::atomic<uint64_t> g_micro_fork_gen{1u};

#if SLUICE_MICRO_POSIX_FORK
void on_micro_fork_child() noexcept {
    g_micro_fork_gen.fetch_add(1u, std::memory_order_release);
}

pthread_once_t g_micro_atfork_once = PTHREAD_ONCE_INIT;

void register_micro_atfork() noexcept {
    (void)::pthread_atfork(nullptr, nullptr, &on_micro_fork_child);
}
#endif

} // namespace

uint64_t micro_fork_generation() noexcept {
#if SLUICE_MICRO_POSIX_FORK
    (void)::pthread_once(&g_micro_atfork_once, &register_micro_atfork);
#endif
    return g_micro_fork_gen.load(std::memory_order_acquire);
}

uint64_t micro_current_pid() noexcept {
#if SLUICE_MICRO_POSIX_FORK
    return static_cast<uint64_t>(::getpid());
#else
    return 0u;
#endif
}

bool micro_fork_is_poisoned(uint64_t create_gen, uint64_t create_pid) noexcept {
    if (g_micro_fork_gen.load(std::memory_order_acquire) != create_gen) {
        return true;
    }
#if SLUICE_MICRO_POSIX_FORK
    if (static_cast<uint64_t>(::getpid()) != create_pid) {
        return true;
    }
#else
    (void)create_pid;
#endif
    return false;
}

} // namespace detail
} // namespace micro
} // namespace sluice
