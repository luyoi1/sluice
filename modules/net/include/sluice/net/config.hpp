#ifndef SLUICE_NET_CONFIG_HPP
#define SLUICE_NET_CONFIG_HPP

#include <sluice/cxx/types.hpp>

#include <cstddef>
#include <cstdint>
#include <cstring>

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

inline constexpr uint32_t kInvalidSlot = 0xFFFFFFFFu;
inline constexpr uint32_t kDefaultMaxFds = 1024u;
inline constexpr uint32_t kMaxAllowedFds = 65536u;
inline constexpr std::size_t kChangelistCapacity = 128u;
inline constexpr std::size_t kPollEventBatchSize = 64u;

struct FdSlot;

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

struct ListenOptions {
    int32_t backlog = 128;
    bool    reuse_addr = true;
    bool    reuse_port = false;
    bool    tcp_nodelay = true;
};

struct NetLoopConfig {
    uint32_t            max_fds = kDefaultMaxFds;
    std::size_t         cq_drain_batch = 64u;
    cxx::Span<FdSlot>   external_slots{};
};

struct SocketResult {
    int32_t    fd = -1;
    int32_t    os_err = 0;
    cxx::Error err = cxx::Error::internal;
    bool       has_error = false;
};

} // namespace net
} // namespace sluice

#endif // SLUICE_NET_CONFIG_HPP
