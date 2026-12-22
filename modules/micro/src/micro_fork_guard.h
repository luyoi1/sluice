#ifndef SLUICE_MICRO_FORK_GUARD_H
#define SLUICE_MICRO_FORK_GUARD_H

#include <cstdint>

namespace sluice {
namespace micro {
namespace detail {

// Ensures pthread_atfork handler is registered (POSIX). Returns false and
// latches kForkRegFailedBit if ::pthread_once or ::pthread_atfork fails.
[[nodiscard]] bool micro_fork_ensure_registered() noexcept;

// Ensures pthread_atfork handler is registered (POSIX) and returns the current fork generation.
uint64_t micro_fork_generation() noexcept;

// Returns the current process ID (0 on Windows). Intended for cold lifecycle boundaries only.
uint64_t micro_current_pid() noexcept;

// Hot-path check: single atomic load of g_micro_fork_gen with zero ::getpid() syscalls.
// Returns true if kForkRegFailedBit is latched or the generation differs from create_gen.
// Known POSIX limitation (matching src/core/fork_guard.cc): raw SYS_fork / clone(2)
// syscalls bypassing libc pthread_atfork are detected only at cold lifecycle boundaries.
bool micro_fork_is_poisoned(uint64_t create_gen, uint64_t create_pid) noexcept;

} // namespace detail
} // namespace micro
} // namespace sluice

#endif // SLUICE_MICRO_FORK_GUARD_H
