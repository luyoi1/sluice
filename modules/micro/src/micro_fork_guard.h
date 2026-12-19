#ifndef SLUICE_MICRO_FORK_GUARD_H
#define SLUICE_MICRO_FORK_GUARD_H

#include <cstdint>

namespace sluice {
namespace micro {
namespace detail {

// Ensures pthread_atfork handler is registered (POSIX) and returns the current fork generation.
uint64_t micro_fork_generation() noexcept;

// Returns the current process ID (0 on Windows).
uint64_t micro_current_pid() noexcept;

// Fast-path check: compares cached creation generation and (on POSIX) current PID.
bool micro_fork_is_poisoned(uint64_t create_gen, uint64_t create_pid) noexcept;

} // namespace detail
} // namespace micro
} // namespace sluice

#endif // SLUICE_MICRO_FORK_GUARD_H
