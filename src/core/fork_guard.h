#ifndef SLUICE_CORE_FORK_GUARD_H
#define SLUICE_CORE_FORK_GUARD_H

#include <cstdint>

namespace sluice {
namespace core {

[[nodiscard]] bool fork_guard_ensure_registered() noexcept;
uint64_t fork_guard_generation() noexcept;

} // namespace core
} // namespace sluice

#endif // SLUICE_CORE_FORK_GUARD_H
