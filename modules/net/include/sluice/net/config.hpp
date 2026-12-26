#ifndef SLUICE_NET_CONFIG_HPP
#define SLUICE_NET_CONFIG_HPP

#include <sluice/cxx/expected.hpp>
#include <sluice/cxx/span.hpp>
#include <sluice/cxx/types.hpp>

#include <cstddef>
#include <cstdint>
#include <cstring>
#include <type_traits>

#if defined(SLUICE_NET_STATIC) && SLUICE_NET_STATIC
#  define SLUICE_NET_API
#elif defined(_WIN32) || defined(__CYGWIN__)
#  if defined(SLUICE_NET_BUILDING_DLL) && SLUICE_NET_BUILDING_DLL
#    define SLUICE_NET_API __declspec(dllexport)
#  else
#    define SLUICE_NET_API __declspec(dllimport)
#  endif
#elif defined(__GNUC__) || defined(__clang__)
#  define SLUICE_NET_API __attribute__((visibility("default")))
#else
#  define SLUICE_NET_API
#endif

namespace sluice {
namespace net {

#if defined(_WIN32)
using NativeSocket = intptr_t;
inline constexpr NativeSocket kInvalidSocket = static_cast<NativeSocket>(-1);
[[nodiscard]] constexpr bool is_valid_socket(NativeSocket s) noexcept {
    return s != kInvalidSocket;
}
using NativeReactorHandle = intptr_t;
inline constexpr NativeReactorHandle kInvalidReactorHandle = static_cast<NativeReactorHandle>(-1);
[[nodiscard]] constexpr bool is_valid_reactor_handle(NativeReactorHandle h) noexcept {
    return h != kInvalidReactorHandle && h != 0;
}
#else
using NativeSocket = int32_t;
inline constexpr NativeSocket kInvalidSocket = -1;
[[nodiscard]] constexpr bool is_valid_socket(NativeSocket s) noexcept {
    return s >= 0;
}
using NativeReactorHandle = int32_t;
inline constexpr NativeReactorHandle kInvalidReactorHandle = -1;
[[nodiscard]] constexpr bool is_valid_reactor_handle(NativeReactorHandle h) noexcept {
    return h >= 0;
}
#endif

enum class ReactorBackendKind : uint8_t {
    kqueue   = 1u,
    epoll    = 2u,
    io_uring = 3u,
    wsapoll  = 4u,
    iocp     = 5u,
};

inline constexpr uint32_t kInvalidSlot = 0xFFFFFFFFu;
inline constexpr uint32_t kDefaultMaxFds = 1024u;
inline constexpr uint32_t kMaxAllowedFds = 65536u;
inline constexpr std::size_t kChangelistCapacity = 128u;
inline constexpr std::size_t kPollEventBatchSize = 64u;
inline constexpr std::size_t kMaxUnixPathLen = 103u;
inline constexpr std::size_t kMaxIoVecs = 8u;

struct FdSlot;

struct IoVec {
    const void* base = nullptr;
    std::size_t len = 0u;
};

struct TextView {
    const char* data = nullptr;
    std::size_t size = 0u;

    constexpr TextView() noexcept = default;
    constexpr TextView(const char* p, std::size_t n) noexcept : data(p), size(n) {}

    template <std::size_t N>
    [[nodiscard]] static constexpr TextView literal(const char (&s)[N]) noexcept {
        return TextView(s, (N > 0u && s[N - 1u] == '\0') ? (N - 1u) : N);
    }

    [[nodiscard]] static TextView from_cstr(const char* s) noexcept {
        return (s != nullptr) ? TextView(s, std::strlen(s)) : TextView{};
    }

    [[nodiscard]] constexpr bool empty() const noexcept { return size == 0u; }
    [[nodiscard]] constexpr cxx::Span<const char> span() const noexcept {
        return cxx::Span<const char>(data, size);
    }
    [[nodiscard]] cxx::Span<const std::byte> as_bytes() const noexcept {
        return cxx::Span<const std::byte>(reinterpret_cast<const std::byte*>(data), size);
    }

    [[nodiscard]] bool equals(TextView o) const noexcept {
        return size == o.size && (size == 0u || std::memcmp(data, o.data, size) == 0);
    }

    [[nodiscard]] bool iequals_ascii(TextView o) const noexcept {
        if (size != o.size) {
            return false;
        }
        for (std::size_t i = 0u; i < size; ++i) {
            unsigned char a = static_cast<unsigned char>(data[i]);
            unsigned char b = static_cast<unsigned char>(o.data[i]);
            if (a >= 'A' && a <= 'Z') {
                a = static_cast<unsigned char>(a + ('a' - 'A'));
            }
            if (b >= 'A' && b <= 'Z') {
                b = static_cast<unsigned char>(b + ('a' - 'A'));
            }
            if (a != b) {
                return false;
            }
        }
        return true;
    }
};

struct Endpoint {
    uint8_t  family = 0u;   // 4 = IPv4, 6 = IPv6
    uint8_t  pad = 0u;
    uint16_t port = 0u;     // Host byte order
    uint32_t scope_id = 0u; // IPv6 scope_id
    uint8_t  addr[16]{};    // Network byte order (first 4 bytes for IPv4)

    [[nodiscard]] static constexpr Endpoint from_ipv4(
        uint8_t a, uint8_t b, uint8_t c, uint8_t d, uint16_t port_host) noexcept {
        Endpoint ep{};
        ep.family = 4u;
        ep.port = port_host;
        ep.addr[0] = a;
        ep.addr[1] = b;
        ep.addr[2] = c;
        ep.addr[3] = d;
        return ep;
    }

    [[nodiscard]] static constexpr Endpoint loopback_v4(uint16_t port_host = 0u) noexcept {
        return from_ipv4(127u, 0u, 0u, 1u, port_host);
    }

    [[nodiscard]] static constexpr Endpoint any_v4(uint16_t port_host = 0u) noexcept {
        return from_ipv4(0u, 0u, 0u, 0u, port_host);
    }

    [[nodiscard]] static constexpr Endpoint loopback_v6(uint16_t port_host = 0u) noexcept {
        Endpoint ep{};
        ep.family = 6u;
        ep.port = port_host;
        ep.addr[15] = 1u;
        return ep;
    }

    [[nodiscard]] static constexpr Endpoint any_v6(uint16_t port_host = 0u) noexcept {
        Endpoint ep{};
        ep.family = 6u;
        ep.port = port_host;
        return ep;
    }

    [[nodiscard]] static constexpr Endpoint from_ipv6(
        const uint8_t (&bytes)[16], uint16_t port_host, uint32_t scope = 0u) noexcept {
        Endpoint ep{};
        ep.family = 6u;
        ep.port = port_host;
        ep.scope_id = scope;
        for (std::size_t i = 0u; i < 16u; ++i) {
            ep.addr[i] = bytes[i];
        }
        return ep;
    }

    [[nodiscard]] constexpr bool is_v4() const noexcept { return family == 4u; }
    [[nodiscard]] constexpr bool is_v6() const noexcept { return family == 6u; }
    [[nodiscard]] constexpr bool valid() const noexcept { return family == 4u || family == 6u; }

    [[nodiscard]] constexpr bool operator==(const Endpoint& other) const noexcept {
        if (family != other.family || port != other.port || scope_id != other.scope_id) {
            return false;
        }
        const std::size_t n = (family == 4u) ? 4u : 16u;
        for (std::size_t i = 0u; i < n; ++i) {
            if (addr[i] != other.addr[i]) {
                return false;
            }
        }
        return true;
    }

    [[nodiscard]] constexpr bool operator!=(const Endpoint& other) const noexcept {
        return !(*this == other);
    }
};

using SocketAddr = Endpoint;

static_assert(sizeof(SocketAddr) == 24u && alignof(SocketAddr) == 4u &&
                  std::is_trivially_copyable_v<SocketAddr>,
              "SocketAddr must remain a 24B trivially-copyable POD without sockaddr_storage");

struct UnixAddress {
    uint8_t len = 0u;                      // 1..103 when valid (0 = unbound/unnamed)
    uint8_t pad[3]{};
    char    path[kMaxUnixPathLen + 1u]{};  // Always NUL-terminated

    [[nodiscard]] static cxx::Expected<UnixAddress, cxx::Error> from_path(
        const char* data, std::size_t n) noexcept {
        if (data == nullptr || n == 0u || n > kMaxUnixPathLen) {
            return cxx::Error::invalid_arg;
        }
        // Reject embedded NUL bytes (no Linux abstract namespace on Darwin; prevents path truncation spoofing).
        if (std::memchr(data, '\0', n) != nullptr) {
            return cxx::Error::invalid_arg;
        }
        UnixAddress out{};
        out.len = static_cast<uint8_t>(n);
        std::memcpy(out.path, data, n);
        out.path[n] = '\0';
        return out;
    }

    [[nodiscard]] static cxx::Expected<UnixAddress, cxx::Error> from_cstr(
        const char* cstr) noexcept {
        if (cstr == nullptr) {
            return cxx::Error::invalid_arg;
        }
        const std::size_t n = std::strlen(cstr);
        return from_path(cstr, n);
    }

    [[nodiscard]] constexpr bool empty() const noexcept { return len == 0u; }
    [[nodiscard]] constexpr bool valid() const noexcept { return len > 0u && len <= kMaxUnixPathLen; }
    [[nodiscard]] constexpr const char* c_str() const noexcept { return path; }
    [[nodiscard]] constexpr std::size_t size() const noexcept { return len; }
    [[nodiscard]] constexpr cxx::Span<const char> span() const noexcept {
        return cxx::Span<const char>(path, len);
    }

    [[nodiscard]] bool operator==(const UnixAddress& other) const noexcept {
        return len == other.len && (len == 0u || std::memcmp(path, other.path, len) == 0);
    }

    [[nodiscard]] bool operator!=(const UnixAddress& other) const noexcept {
        return !(*this == other);
    }
};

struct UnixPeerCreds {
    uint32_t euid = 0u;
    uint32_t egid = 0u;
    int32_t  pid = -1; // Populated via LOCAL_PEERPID on Darwin (-1 if unavailable)
};

enum class UdsBindMode : uint8_t {
    fail_if_exists = 0u, // Never unlink pre-existing path (EADDRINUSE -> Error::busy)
    unlink_stale   = 1u, // Default: lstat == S_IFSOCK && nonblock probe connect -> ECONNREFUSED => unlink
    unlink_always  = 2u, // If lstat == S_IFSOCK => unlink (still NEVER unlinks non-socket files)
};

struct UdsListenOptions {
    int32_t     backlog = 128;
    UdsBindMode bind_mode = UdsBindMode::unlink_stale;
    bool        unlink_on_close = true; // Skipped automatically if fork-poisoned!
};

struct UdpOptions {
    bool     reuse_addr = false;
    bool     reuse_port = false;
    bool     ipv6_only = true;           // Applied via IPV6_V6ONLY on AF_INET6 sockets
    int32_t  rcvbuf = 0;                 // > 0 applies SO_RCVBUF
    int32_t  sndbuf = 0;                 // > 0 applies SO_SNDBUF
    uint32_t gso_segment_size = 0u;      // > 0 applies UDP_SEND_MSG_SIZE / UDP_SEGMENT on bind
    uint32_t gro_max_coalesced_size = 0u;// > 0 applies UDP_RECV_MAX_COALESCED_SIZE / UDP_GRO on bind
};

struct UdpGsoGroCapabilities {
    bool     has_gso = false; // Win32 UDP_SEND_MSG_SIZE / Linux UDP_SEGMENT
    bool     has_gro = false; // Win32 UDP_RECV_MAX_COALESCED_SIZE / Linux UDP_GRO
    uint32_t max_gso_segments = 0u;
    uint32_t max_gro_bytes = 0u;
};

struct UdpRecvResult {
    std::size_t bytes = 0u;
    SocketAddr  peer{};
    bool        truncated = false; // True if kernel set MSG_TRUNC
};

struct UdpGroRecvResult {
    std::size_t bytes = 0u;
    uint32_t    segment_size = 0u; // Single-datagram stride inside coalesced buffer
    SocketAddr  peer{};
    bool        truncated = false;
};

inline constexpr std::size_t kMaxUdpBatch = 32u;

struct UdpBatchPacket {
    std::byte*  data = nullptr;
    std::size_t len = 0u;
    SocketAddr  peer{};
    bool        truncated = false;
};

struct ListenOptions {
    int32_t  backlog = 128;
    bool     reuse_addr = true;
    bool     reuse_port = false;
    bool     tcp_nodelay = true;
    uint16_t iocp_accept_depth = 1u; // Optional Win32 IOCP pre-posted AcceptEx depth (1..16)
};

struct TcpKeepaliveConfig {
    bool     enable = true;
    uint32_t idle_sec = 60u;
    uint32_t interval_sec = 10u;
    uint32_t probe_count = 3u;
};

struct UringTuningConfig {
    bool     enable_single_issuer_defer = true; // Auto-probed; fallback to Tier 2/3 setup if EINVAL
    bool     enable_msg_ring_wake = true;       // Auto-probed; fallback to eventfd if unsupported
    bool     enable_fixed_files = true;         // Auto-probed; fallback to raw fd if full/unsupported
    uint32_t fixed_file_table_size = 0u;        // 0 = auto min(max_fds, 4096)
    // Wave 4E additions (runtime-probed; fallback to single-shot if unsupported):
    bool     enable_accept_multishot = true;    // IORING_ACCEPT_MULTISHOT for TcpListener
    bool     enable_recv_multishot = true;      // IORING_RECV_MULTISHOT + PBUF_RING for StreamSocket
    // v1.7.0 additions (runtime-probed; never OR'd with DEFER_TASKRUN):
    bool     enable_coop_taskrun = true;          // Tier 2 fallback: IORING_SETUP_COOP_TASKRUN | TASKRUN_FLAG
    bool     enable_udp_recvmsg_multishot = true; // IORING_OP_RECVMSG + IORING_RECV_MULTISHOT + PBUF_RING
};

struct NetLoopConfig {
    uint32_t          max_fds = kDefaultMaxFds;
    std::size_t       cq_drain_batch = 64u;
    cxx::Span<FdSlot> external_slots{};
    UringTuningConfig uring_tuning{};
};

struct NetLoopStats {
    uint32_t slot_capacity = 0u;
    uint32_t active_fds = 0u;
    uint32_t active_ops = 0u;
    uint32_t inflight_external_refs = 0u;
    uint64_t kevent_polls = 0u;             // total wait_and_dispatch() calls returning nev >= 0
    uint64_t kevent_events_dispatched = 0u; // total kevent readiness/wake events dispatched
    uint64_t wake_triggers = 0u;            // EVFILT_USER kernel NOTE_TRIGGER calls (cross-thread notify_wake)
    uint64_t wake_events_received = 0u;     // EVFILT_USER events observed on T_reactor
    uint64_t bytes_read = 0u;               // total socket bytes received (fast try_read + reactor read)
    uint64_t bytes_written = 0u;            // total socket bytes sent (fast try_write + reactor write)
    uint64_t read_throttles = 0u;           // EVFILT_READ transitions active -> suspended (ByteGate backpressure)
    uint64_t read_resumes = 0u;             // EVFILT_READ transitions suspended -> active
    uint64_t ops_cancelled = 0u;            // ops retired via cancel_head_
    uint64_t stale_event_drops = 0u;        // generation-mismatched stale kevents dropped
    uint64_t cq_events_drained = 0u;        // events drained from CoroCqDispatcher in poll_once()
    uint64_t resume_nodes_drained = 0u;     // cross-thread NetResumeNodes drained on T_reactor
    uint64_t epoll_ctl_calls = 0u;          // total epoll_ctl syscalls on Linux epoll backend
    uint64_t kevent_changelist_ops = 0u;    // total kevent changelist operations on macOS/BSD kqueue backend
};

struct SocketResult {
    NativeSocket fd = kInvalidSocket;
    int32_t      os_err = 0;
    cxx::Error   err = cxx::Error::internal;
    bool         has_error = false;
};

struct UringCapabilities {
    bool     is_io_uring = false;
    bool     has_pbuf_ring = false;
    bool     has_send_zc = false;
    bool     has_poll_multi = false;
    // Wave 1B additions (runtime-probed):
    bool     has_single_issuer_defer = false; // IORING_SETUP_SINGLE_ISSUER | IORING_SETUP_DEFER_TASKRUN active
    bool     has_msg_ring_wake = false;       // IORING_REGISTER_SEND_MSG_RING cross-thread wake active
    bool     has_fixed_files = false;         // IORING_REGISTER_FILES table active
    uint32_t fixed_file_capacity = 0u;
    // Wave 4E additions (runtime-probed):
    bool     has_accept_multishot = false;    // IORING_ACCEPT_MULTISHOT active
    bool     has_recv_multishot = false;      // IORING_RECV_MULTISHOT + PBUF_RING active
    // v1.2.0 additions (runtime-probed):
    bool     has_registered_ring_fd = false;  // IORING_REGISTER_RING_FDS active
    // v1.4.0 additions (runtime-probed):
    bool     has_futex_wait = false;          // Linux 6.7+ IORING_OP_FUTEX_WAIT active
    bool     has_fixed_buffers = false;       // IORING_REGISTER_BUFFERS table active
    uint32_t fixed_buffer_capacity = 0u;
    // v1.7.0 additions (runtime-probed):
    bool     has_coop_taskrun = false;          // Tier 2: IORING_SETUP_COOP_TASKRUN | TASKRUN_FLAG active
    bool     has_read_fixed = false;            // IORING_OP_READ_FIXED probed supported
    bool     has_udp_recvmsg_multishot = false; // IORING_OP_RECVMSG + IORING_RECV_MULTISHOT + PBUF_RING active
};

inline constexpr std::size_t kMaxScmRightsFds = 8u; // Stack CMSG_SPACE cap, 0 heap allocs

struct UdsFdsRecvResult {
    std::size_t bytes_read = 0u;
    std::size_t fds_received = 0u;
    bool        fds_truncated = false;
};

struct ZeroCopyConfig {
    bool        enable_pbuf_ring = false;
    bool        enable_send_zc = false;
    std::size_t send_zc_threshold_bytes = 4096u;
    uint16_t    pbuf_ring_bgid = 1u;
    uint16_t    pbuf_ring_entries = 64u;
    uint32_t    pbuf_buffer_bytes = 4096u;
};

struct ZeroCopyStats {
    uint64_t pbuf_recvs = 0u;
    uint64_t pbuf_replenishes = 0u;
    uint64_t send_zc_ops = 0u;
    uint64_t send_zc_notifs = 0u;
    uint64_t send_zc_fallbacks = 0u;
    uint64_t multishot_accepts = 0u;
    uint64_t multishot_recvs = 0u;
    uint64_t pbuf_enobufs_rearms = 0u;
    uint64_t msg_ring_wake_fallbacks = 0u;
    uint64_t read_fixed_ops = 0u;
    uint64_t read_fixed_fallbacks = 0u;
    uint64_t udp_multishot_recvs = 0u;
    uint64_t udp_multishot_truncations = 0u;
    uint64_t udp_enobufs_rearms = 0u;
};

} // namespace net
} // namespace sluice

#endif // SLUICE_NET_CONFIG_HPP
