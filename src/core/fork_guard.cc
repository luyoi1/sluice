#include "core/fork_guard.h"

#if defined(_WIN32)

namespace sluice {
namespace core {

bool fork_guard_ensure_registered() noexcept {
    /* No POSIX fork() on Windows. */
    return true;
}

uint64_t fork_guard_generation() noexcept {
    return 1u;
}

} // namespace core
} // namespace sluice

#else

#include "core/test_hooks.h"
#include "core/worker_slot.h"

#include <atomic>
#include <pthread.h>

#if defined(SLUICE_ENABLE_TEST_HOOKS)
SLUICE_DECLARE_TEST_HOOK(int, sluice_test_should_fail_atfork, (void))
#endif

namespace sluice {
namespace core {

namespace {

static constexpr uint64_t kForkRegFailedBit = uint64_t{1} << 63;
std::atomic<uint64_t> g_fork_gen{0};
pthread_once_t g_fork_once = PTHREAD_ONCE_INIT;

void on_fork_child() noexcept {
    g_fork_gen.fetch_add(1, std::memory_order_relaxed);
    g_tls_slot = {nullptr, nullptr, 0u, 0u, 0u, 0u, 0u, 0u};
}

void register_atfork() noexcept {
    int rc = 0;
#if defined(SLUICE_ENABLE_TEST_HOOKS)
    /* Fault injection inside pthread_once callback exercises the real kForkRegFailedBit latch path. */
    if (auto fn = SLUICE_GET_TEST_HOOK(sluice_test_should_fail_atfork); fn != nullptr && fn() != 0) {
        rc = -1;
    } else
#endif
    {
        rc = ::pthread_atfork(nullptr, nullptr, &on_fork_child);
    }
    if (rc != 0) {
        g_fork_gen.fetch_or(kForkRegFailedBit, std::memory_order_release);
    }
}

} // namespace

bool fork_guard_ensure_registered() noexcept {
    if (::pthread_once(&g_fork_once, &register_atfork) != 0) {
        g_fork_gen.fetch_or(kForkRegFailedBit, std::memory_order_release);
        return false;
    }
    return (g_fork_gen.load(std::memory_order_acquire) & kForkRegFailedBit) == 0u;
}

uint64_t fork_guard_generation() noexcept {
    return g_fork_gen.load(std::memory_order_acquire) & ~kForkRegFailedBit;
}

} // namespace core
} // namespace sluice

#endif
