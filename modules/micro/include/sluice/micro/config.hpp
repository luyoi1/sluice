#ifndef SLUICE_MICRO_CONFIG_HPP
#define SLUICE_MICRO_CONFIG_HPP

#include <cstddef>
#include <cstdint>

#if defined(SLUICE_MICRO_STATIC)
#  define SLUICE_MICRO_API
#elif defined(_WIN32) || defined(__CYGWIN__)
#  if defined(SLUICE_MICRO_BUILDING_DLL)
#    define SLUICE_MICRO_API __declspec(dllexport)
#  else
#    define SLUICE_MICRO_API __declspec(dllimport)
#  endif
#else
#  define SLUICE_MICRO_API __attribute__((visibility("default")))
#endif

#if defined(__GNUC__) || defined(__clang__)
#  define SLUICE_MICRO_LIKELY(x)   __builtin_expect(!!(x), 1)
#  define SLUICE_MICRO_UNLIKELY(x) __builtin_expect(!!(x), 0)
#else
#  define SLUICE_MICRO_LIKELY(x)   (!!(x))
#  define SLUICE_MICRO_UNLIKELY(x) (!!(x))
#endif

namespace sluice {
namespace micro {

#if (defined(__APPLE__) && (defined(__aarch64__) || defined(__arm64__))) || \
    defined(__powerpc64__) || defined(__s390x__)
inline constexpr std::size_t kMicroCacheLineBytes = 128u;
#else
inline constexpr std::size_t kMicroCacheLineBytes = 64u;
#endif

static_assert((kMicroCacheLineBytes & (kMicroCacheLineBytes - 1u)) == 0u &&
                  kMicroCacheLineBytes >= 64u,
              "kMicroCacheLineBytes must be a power of two >= 64");

inline constexpr uint32_t kMaxMicroWorkers = 256u;
inline constexpr uint32_t kDefaultDequeCapacity = 2048u;
inline constexpr uint32_t kDefaultInboxCapacity = 2048u;
inline constexpr uint32_t kMinQueueCapacity = 64u;
inline constexpr uint32_t kMaxQueueCapacity = (1u << 20);
inline constexpr uint32_t kDefaultLifoStreakLimit = 16u;
inline constexpr uint32_t kDefaultInboxPollInterval = 31u;

struct MicroPoolConfig {
    uint32_t worker_count = 0u; // 0 = auto (clamped to [1, kMaxMicroWorkers])
    uint32_t deque_capacity = kDefaultDequeCapacity;
    uint32_t inbox_capacity = kDefaultInboxCapacity;
    uint32_t spin_iters = 32u;
#if defined(__linux__)
    uint32_t yield_iters = 1u;
#else
    uint32_t yield_iters = 4u;
#endif
    uint32_t lifo_streak_limit = kDefaultLifoStreakLimit;
    uint32_t max_searchers = 0u; // 0 = auto max(1, worker_count / 2)
    bool macos_user_initiated_qos = true;
    // v1.4.0 tail extensions (0-overhead when unset):
    const uint32_t* pin_cpu_ids = nullptr; // optional caller array of length >= pin_cpu_count
    uint32_t pin_cpu_count = 0u;           // worker w pins to pin_cpu_ids[w % pin_cpu_count]
    bool numa_local_steal = true;          // prefer stealing from same-NUMA siblings first
};

struct ShardedByteCacheConfig {
    uint32_t shard_count = 0u; // 0 = auto next_pow2(clamp(2 * hw_conc, 8, 64))
    int64_t chunk_bytes = 64 * 1024;
    int64_t high_watermark_bytes = 128 * 1024;
    int64_t max_fast_alloc_bytes = 32 * 1024;
    uint32_t pressure_poll_stride = 64u;
};

[[nodiscard]] constexpr bool is_power_of_two_u32(uint32_t v) noexcept {
    return v != 0u && (v & (v - 1u)) == 0u;
}

} // namespace micro
} // namespace sluice

#endif // SLUICE_MICRO_CONFIG_HPP
