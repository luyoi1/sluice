#include "core/fork_guard.h"

#if defined(_WIN32)

namespace sluice {
namespace core {

void fork_guard_ensure_registered() noexcept {
    /* No POSIX fork() on Windows. */
}

uint64_t fork_guard_generation() noexcept {
    return 1u;
}

} // namespace core
} // namespace sluice

#else

#include "core/worker_slot.h"

#include <atomic>
#include <pthread.h>

namespace sluice {
namespace core {

namespace {

std::atomic<uint64_t> g_fork_gen{0};
pthread_once_t g_fork_once = PTHREAD_ONCE_INIT;

void on_fork_child() noexcept {
    g_fork_gen.fetch_add(1, std::memory_order_relaxed);
    g_tls_slot = {nullptr, nullptr, 0u, 0u, 0u, 0u, 0u, 0u};
}

void register_atfork() noexcept {
    (void)::pthread_atfork(nullptr, nullptr, &on_fork_child);
}

} // namespace

void fork_guard_ensure_registered() noexcept {
    (void)::pthread_once(&g_fork_once, &register_atfork);
}

uint64_t fork_guard_generation() noexcept {
    return g_fork_gen.load(std::memory_order_acquire);
}

} // namespace core
} // namespace sluice

#endif
