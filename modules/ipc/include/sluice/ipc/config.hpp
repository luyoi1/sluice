#ifndef SLUICE_IPC_CONFIG_HPP
#define SLUICE_IPC_CONFIG_HPP

#include <cstddef>
#include <cstdint>

#if defined(SLUICE_IPC_STATIC)
#  define SLUICE_IPC_API
#elif defined(_WIN32) || defined(__CYGWIN__)
#  if defined(SLUICE_IPC_BUILDING_DLL)
#    define SLUICE_IPC_API __declspec(dllexport)
#  else
#    define SLUICE_IPC_API __declspec(dllimport)
#  endif
#else
#  define SLUICE_IPC_API __attribute__((visibility("default")))
#endif

#if defined(__GNUC__) || defined(__clang__)
#  define SLUICE_IPC_LIKELY(x)   __builtin_expect(!!(x), 1)
#  define SLUICE_IPC_UNLIKELY(x) __builtin_expect(!!(x), 0)
#else
#  define SLUICE_IPC_LIKELY(x)   (!!(x))
#  define SLUICE_IPC_UNLIKELY(x) (!!(x))
#endif

namespace sluice {
namespace ipc {

inline constexpr uint64_t kIpcMagic = 0x534C554943454950ULL; // "SLUICEIP"
inline constexpr uint32_t kIpcVersion = 1u;
inline constexpr uint32_t kIpcHeaderBytes = 256u;
inline constexpr uint64_t kIpcMinCapacity = 64u;
inline constexpr uint64_t kIpcMaxCapacity = (1ULL << 30);

inline constexpr uint32_t kIpcFlagInitialized  = 1u << 0;
inline constexpr uint32_t kIpcFlagSharedFutex  = 1u << 1;
inline constexpr uint32_t kIpcFlagPeerLiveness = 1u << 2;
inline constexpr uint32_t kIpcFlagEventFdWake  = 1u << 3;
inline constexpr uint32_t kIpcFlagUringFutex   = 1u << 4;

inline constexpr uint32_t kLivenessProducerRegistered = 1u << 0;
inline constexpr uint32_t kLivenessConsumerRegistered = 1u << 1;
inline constexpr uint32_t kLivenessProducerDead       = 1u << 2;
inline constexpr uint32_t kLivenessConsumerDead       = 1u << 3;

inline constexpr uint32_t kFrameFlagSkipWrap = 1u << 0;
inline constexpr uint32_t kFrameHeaderBytes = 8u;

enum class PeerRole : uint32_t {
    producer = 0u,
    consumer = 1u,
};

struct IpcConfig {
    uint64_t data_capacity = 65536u; ///< Power of two in [kIpcMinCapacity, kIpcMaxCapacity].
    bool enable_shared_futex = true; ///< Cross-process non-private futex wakeup on Linux.
    bool enable_peer_liveness = true; ///< Advertise Line 3 liveness fields active.
    bool enable_eventfd_wake = false; ///< Advertise external eventfd/pipe wake support.
    bool enable_uring_futex = false; ///< Advertise Linux 6.7+ IORING_OP_FUTEX_WAIT support.
};

struct IpcStats {
    uint64_t data_capacity = 0u;
    uint64_t write_pos = 0u;
    uint64_t read_pos = 0u;
    uint64_t used_bytes = 0u;
    uint64_t frames_committed = 0u;
    uint64_t bytes_committed = 0u;
    uint64_t frames_consumed = 0u;
    uint64_t bytes_consumed = 0u;
    uint64_t epoch = 0u;
    uint64_t producer_heartbeat_ns = 0u;
    uint64_t consumer_heartbeat_ns = 0u;
    uint32_t producer_pid = 0u;
    uint32_t consumer_pid = 0u;
    uint32_t reset_gen = 0u;
    uint32_t liveness_flags = 0u;
    bool producer_closed = false;
    bool consumer_closed = false;
};

[[nodiscard]] constexpr bool is_power_of_two_u64(uint64_t v) noexcept {
    return v != 0u && (v & (v - 1u)) == 0u;
}

[[nodiscard]] constexpr uint64_t aligned_frame_total(uint32_t payload_len) noexcept {
    return static_cast<uint64_t>(kFrameHeaderBytes) +
           ((static_cast<uint64_t>(payload_len) + 7ULL) & ~7ULL);
}

} // namespace ipc
} // namespace sluice

#endif // SLUICE_IPC_CONFIG_HPP
