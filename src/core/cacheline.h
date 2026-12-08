#ifndef SLUICE_CORE_CACHELINE_H
#define SLUICE_CORE_CACHELINE_H

#include <atomic>
#include <cstddef>
#include <cstdint>

namespace sluice {
namespace core {

#if (defined(__APPLE__) && (defined(__aarch64__) || defined(__arm64__))) || \
    defined(__powerpc64__) || defined(__s390x__)
inline constexpr size_t kCacheLineBytes = 128u; /* Apple Silicon hw.cachelinesize == 128 */
#else
inline constexpr size_t kCacheLineBytes = 64u;  /* Linux x86_64/aarch64 & Win64 L1D line */
#endif

static_assert((kCacheLineBytes & (kCacheLineBytes - 1u)) == 0u && kCacheLineBytes >= 64u,
              "kCacheLineBytes must be a power of two >= 64");

/*
 * Single-writer-under-mutex counter increment: avoids hardware RMW (LOCK XADD / LDADD)
 * while remaining data-race-free against concurrent relaxed atomic readers (get_stats).
 */
inline void inc_stat_locked(std::atomic<uint64_t>& a) noexcept {
    a.store(a.load(std::memory_order_relaxed) + 1u, std::memory_order_relaxed);
}

} // namespace core
} // namespace sluice

#endif // SLUICE_CORE_CACHELINE_H
