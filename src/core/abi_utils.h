#ifndef SLUICE_CORE_ABI_UTILS_H
#define SLUICE_CORE_ABI_UTILS_H

#include <sluice/sluice_c.h>

#include <algorithm>
#include <cstddef>
#include <cstdint>

namespace sluice {
namespace core {

constexpr size_t kMinStructHeaderBytes = sizeof(uint32_t) * 2;

inline bool is_major_abi_compatible(uint32_t abi_version) noexcept {
    return (abi_version >> 16) == (SLC_ABI_VERSION_1 >> 16);
}

template <size_t N>
inline size_t floor_struct_size(size_t caller_size, size_t local_size,
                                const size_t (&boundaries)[N]) noexcept {
    const size_t bounded = std::min(caller_size, local_size);
    size_t floored = kMinStructHeaderBytes;
    for (size_t i = 0; i < N; ++i) {
        if (boundaries[i] <= bounded) {
            floored = boundaries[i];
        }
    }
    return std::min(floored, local_size);
}

} // namespace core
} // namespace sluice

#endif // SLUICE_CORE_ABI_UTILS_H
