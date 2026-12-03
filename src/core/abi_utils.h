#ifndef SLUICE_CORE_ABI_UTILS_H
#define SLUICE_CORE_ABI_UTILS_H

#include <sluice/sluice_c.h>

#include <algorithm>
#include <cstddef>
#include <cstdint>
#include <cstring>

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

inline bool validate_struct_header(const void* raw, uint32_t* out_size = nullptr) noexcept {
    uint32_t caller_size = 0;
    std::memcpy(&caller_size, raw, sizeof(uint32_t));
    if (caller_size < kMinStructHeaderBytes) {
        return false;
    }
    uint32_t caller_ver = 0;
    std::memcpy(&caller_ver,
                reinterpret_cast<const char*>(raw) + sizeof(uint32_t),
                sizeof(uint32_t));
    if (!is_major_abi_compatible(caller_ver)) {
        return false;
    }
    if (out_size != nullptr) {
        *out_size = caller_size;
    }
    return true;
}

template <typename T, size_t N>
inline bool copy_versioned_input_struct(const T* raw, T& local,
                                        const size_t (&boundaries)[N]) noexcept {
    uint32_t caller_size = 0;
    if (!validate_struct_header(raw, &caller_size)) {
        return false;
    }
    const size_t copy_bytes = floor_struct_size(
        static_cast<size_t>(caller_size), sizeof(local), boundaries);
    std::memcpy(&local, raw, copy_bytes);
    return true;
}

} // namespace core
} // namespace sluice

#endif // SLUICE_CORE_ABI_UTILS_H
