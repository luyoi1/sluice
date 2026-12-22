#include <sluice/net/reactor.hpp>

#if defined(_WIN32)
#  ifndef WIN32_LEAN_AND_MEAN
#    define WIN32_LEAN_AND_MEAN
#  endif
#  ifndef NOMINMAX
#    define NOMINMAX
#  endif
#  include <windows.h>

namespace sluice {
namespace net {

bool ForkGuardApi::ensure_registered() noexcept {
    return true;
}

uint64_t ForkGuardApi::generation() noexcept {
    return 1u;
}

int64_t ForkGuardApi::current_pid() noexcept {
    return static_cast<int64_t>(::GetCurrentProcessId());
}

bool ForkGuardApi::is_poisoned(uint64_t /*init_gen*/, int64_t /*init_pid*/) noexcept {
    return false;
}

} // namespace net
} // namespace sluice

#else

#  include <atomic>
#  include <cstdint>
#  include <pthread.h>
#  include <unistd.h>

namespace sluice {
namespace net {
namespace {

constexpr uint64_t kForkRegFailedBit = (uint64_t{1} << 63u);

pthread_once_t g_fork_once = PTHREAD_ONCE_INIT;
std::atomic<uint64_t> g_net_fork_gen{0u};

void on_net_fork_child() noexcept {
    g_net_fork_gen.fetch_add(1u, std::memory_order_relaxed);
}

void init_fork_guard_once() noexcept {
    const int rc = ::pthread_atfork(nullptr, nullptr, &on_net_fork_child);
    if (rc != 0) {
        g_net_fork_gen.fetch_or(kForkRegFailedBit, std::memory_order_release);
    }
}

} // namespace

bool ForkGuardApi::ensure_registered() noexcept {
    const int rc = ::pthread_once(&g_fork_once, &init_fork_guard_once);
    if (rc != 0) {
        g_net_fork_gen.fetch_or(kForkRegFailedBit, std::memory_order_release);
        return false;
    }
    return (g_net_fork_gen.load(std::memory_order_acquire) & kForkRegFailedBit) == 0u;
}

uint64_t ForkGuardApi::generation() noexcept {
    return g_net_fork_gen.load(std::memory_order_relaxed);
}

int64_t ForkGuardApi::current_pid() noexcept {
    return static_cast<int64_t>(::getpid());
}

bool ForkGuardApi::is_poisoned(uint64_t init_gen, int64_t init_pid) noexcept {
    const uint64_t cur_gen = g_net_fork_gen.load(std::memory_order_relaxed);
    if ((cur_gen & kForkRegFailedBit) != 0u || cur_gen != init_gen) {
        return true;
    }
    return static_cast<int64_t>(::getpid()) != init_pid;
}

} // namespace net
} // namespace sluice

#endif
