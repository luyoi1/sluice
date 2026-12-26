#include "net_internal.h"
#include <sluice/net/reactor.hpp>

#include <climits>
#include <cstddef>
#include <cstdint>
#include <cstring>
#include <mstcpip.h>

#ifndef SIO_UDP_CONNRESET
#  define SIO_UDP_CONNRESET _WSAIOW(IOC_VENDOR, 12)
#endif
#ifndef IO_REPARSE_TAG_AF_UNIX
#  define IO_REPARSE_TAG_AF_UNIX 0x80000023UL
#endif

namespace sluice {
namespace net {
namespace {

constexpr std::size_t kMaxWin32IoChunk = 0x40000000u; // 1 GiB (fits int/ULONG cleanly)

SRWLOCK  g_wsa_lock = SRWLOCK_INIT;
uint32_t g_wsa_refcount = 0u;

INIT_ONCE g_uds_probe_once = INIT_ONCE_STATIC_INIT;
bool      g_uds_supported = false;

[[nodiscard]] inline SOCKET to_sock(NativeSocket s) noexcept {
    return is_valid_socket(s) ? static_cast<SOCKET>(s) : INVALID_SOCKET;
}

[[nodiscard]] inline NativeSocket from_sock(SOCKET s) noexcept {
    return (s == INVALID_SOCKET) ? kInvalidSocket : static_cast<NativeSocket>(s);
}

[[nodiscard]] SOCKET create_win32_socket(int af, int type, int proto, int32_t& out_os_err) noexcept {
    SOCKET s = ::WSASocketW(af, type, proto, nullptr, 0u,
                            WSA_FLAG_OVERLAPPED | WSA_FLAG_NO_HANDLE_INHERIT);
    if (s == INVALID_SOCKET) {
        const int err = ::WSAGetLastError();
        if (err == WSAEINVAL || err == WSAEPROTOTYPE) {
            // Fallback for older LSPs that reject WSA_FLAG_NO_HANDLE_INHERIT.
            s = ::WSASocketW(af, type, proto, nullptr, 0u, WSA_FLAG_OVERLAPPED);
        } else {
            out_os_err = err;
            return INVALID_SOCKET;
        }
    }
    if (s == INVALID_SOCKET) {
        out_os_err = ::WSAGetLastError();
        return INVALID_SOCKET;
    }
    if (!detail::set_socket_nonblock_and_noinherit(s, out_os_err)) {
        (void)::closesocket(s);
        return INVALID_SOCKET;
    }
    out_os_err = 0;
    return s;
}

[[nodiscard]] int32_t win32_err_to_wsa(DWORD err) noexcept {
    switch (err) {
    case ERROR_SUCCESS:            return 0;
    case ERROR_INVALID_HANDLE:     return WSAEBADF;
    case ERROR_FILE_NOT_FOUND:
    case ERROR_PATH_NOT_FOUND:     return WSAEINVAL;
    case ERROR_ACCESS_DENIED:      return WSAEACCES;
    case ERROR_SHARING_VIOLATION:
    case ERROR_LOCK_VIOLATION:
    case ERROR_ALREADY_EXISTS:
    case ERROR_FILE_EXISTS:        return WSAEADDRINUSE;
    case ERROR_INVALID_NAME:
    case ERROR_BAD_PATHNAME:
    case ERROR_DIRECTORY:
    case ERROR_INVALID_PARAMETER:  return WSAEINVAL;
    case ERROR_FILENAME_EXCED_RANGE: return WSAENAMETOOLONG;
    case ERROR_NOT_ENOUGH_MEMORY:
    case ERROR_OUTOFMEMORY:        return WSA_NOT_ENOUGH_MEMORY;
    default:                       return static_cast<int32_t>(err);
    }
}

#if SLUICE_NET_WIN32_HAS_AFUNIX
enum class UdsPathStatus : uint8_t {
    not_found  = 0u,
    is_socket  = 1u,
    not_socket = 2u,
    error      = 3u,
};

[[nodiscard]] bool path_has_wildcard(const char* path, std::size_t len) noexcept {
    for (std::size_t i = 0u; i < len; ++i) {
        if (path[i] == '*' || path[i] == '?') {
            return true;
        }
    }
    return false;
}

[[nodiscard]] UdsPathStatus inspect_uds_path(const UnixAddress& addr,
                                             int32_t& out_os_err,
                                             uint64_t* out_dev = nullptr,
                                             uint64_t* out_ino = nullptr) noexcept {
    if (out_dev != nullptr) {
        *out_dev = 0u;
    }
    if (out_ino != nullptr) {
        *out_ino = 0u;
    }
    if (path_has_wildcard(addr.path, addr.len)) {
        out_os_err = WSAEINVAL;
        return UdsPathStatus::error;
    }
    // Open reparse point itself (no symlink follow) with metadata-only access.
    HANDLE h = ::CreateFileA(
        addr.path, 0u,
        FILE_SHARE_READ | FILE_SHARE_WRITE | FILE_SHARE_DELETE,
        nullptr, OPEN_EXISTING,
        FILE_FLAG_OPEN_REPARSE_POINT | FILE_FLAG_BACKUP_SEMANTICS, nullptr);
    if (h == INVALID_HANDLE_VALUE) {
        const DWORD err = ::GetLastError();
        if (err == ERROR_FILE_NOT_FOUND || err == ERROR_PATH_NOT_FOUND) {
            out_os_err = 0;
            return UdsPathStatus::not_found;
        }
        out_os_err = win32_err_to_wsa(err);
        return UdsPathStatus::error;
    }
    FILE_ATTRIBUTE_TAG_INFO tag{};
    const BOOL got_tag = ::GetFileInformationByHandleEx(h, FileAttributeTagInfo, &tag, sizeof(tag));
    if (!got_tag) {
        const DWORD qerr = ::GetLastError();
        (void)::CloseHandle(h);
        out_os_err = win32_err_to_wsa(qerr);
        return UdsPathStatus::error;
    }
    BY_HANDLE_FILE_INFORMATION info{};
    const BOOL got_info = ::GetFileInformationByHandle(h, &info);
    if (!got_info) {
        const DWORD qerr = ::GetLastError();
        (void)::CloseHandle(h);
        out_os_err = win32_err_to_wsa(qerr);
        return UdsPathStatus::error;
    }
    (void)::CloseHandle(h);
    if ((tag.FileAttributes & FILE_ATTRIBUTE_REPARSE_POINT) != 0u &&
        tag.ReparseTag == IO_REPARSE_TAG_AF_UNIX) {
        if (out_dev != nullptr) {
            *out_dev = static_cast<uint64_t>(info.dwVolumeSerialNumber);
        }
        if (out_ino != nullptr) {
            *out_ino = (static_cast<uint64_t>(info.nFileIndexHigh) << 32) |
                       static_cast<uint64_t>(info.nFileIndexLow);
        }
        out_os_err = 0;
        return UdsPathStatus::is_socket;
    }
    out_os_err = WSAENOTSOCK;
    return UdsPathStatus::not_socket;
}
#endif

BOOL CALLBACK probe_uds_once(PINIT_ONCE /*once*/, PVOID /*param*/, PVOID* /*ctx*/) noexcept {
#if SLUICE_NET_WIN32_HAS_AFUNIX
    int32_t wsa_err = 0;
    if (!detail::winsock_acquire(wsa_err)) {
        g_uds_supported = false;
        return TRUE;
    }
    int32_t serr = 0;
    const SOCKET s = create_win32_socket(AF_UNIX, SOCK_STREAM, 0, serr);
    if (s != INVALID_SOCKET) {
        g_uds_supported = true;
        (void)::closesocket(s);
    } else {
        g_uds_supported = false;
    }
    detail::winsock_release();
#else
    g_uds_supported = false;
#endif
    return TRUE;
}

} // namespace

namespace detail {

cxx::Error map_wsa_error(int wsa_err) noexcept {
    switch (wsa_err) {
    case WSAEWOULDBLOCK:
    case WSAEINPROGRESS:
    case WSAEALREADY:
    case WSAEADDRINUSE:
    case WSAEADDRNOTAVAIL:
    case WSA_IO_PENDING:
        return cxx::Error::busy;
    case WSAEINVAL:
    case WSAEBADF:
    case WSAEDESTADDRREQ:
    case WSAEAFNOSUPPORT:
    case WSAEPROTONOSUPPORT:
    case WSAEOPNOTSUPP:
    case WSAENOPROTOOPT:
    case WSAEFAULT:
    case WSAENAMETOOLONG:
    case WSAENOTSOCK:
    case WSAEACCES:
    case WSAEMSGSIZE:
        return cxx::Error::invalid_arg;
    case WSA_NOT_ENOUGH_MEMORY:
    case WSAENOBUFS:
    case WSAEMFILE:
        return cxx::Error::no_mem;
    case WSAECANCELLED:
    case WSA_OPERATION_ABORTED:
        return cxx::Error::cancelled;
    case WSAETIMEDOUT:
        return cxx::Error::timeout;
    case WSAECONNRESET:
    case WSAECONNREFUSED:
    case WSAENOTCONN:
    case WSAEHOSTUNREACH:
    case WSAENETUNREACH:
    case WSAECONNABORTED:
    case WSAESHUTDOWN:
    case WSAENETRESET:
    case WSAEDISCON:
        return cxx::Error::cancelled;
    default:
        return cxx::Error::internal;
    }
}

bool winsock_acquire(int32_t& out_os_err) noexcept {
    ::AcquireSRWLockExclusive(&g_wsa_lock);
    if (g_wsa_refcount == 0u) {
        WSADATA wd{};
        const int rc = ::WSAStartup(MAKEWORD(2, 2), &wd);
        if (rc != 0) {
            ::ReleaseSRWLockExclusive(&g_wsa_lock);
            out_os_err = rc;
            return false;
        }
    }
    ++g_wsa_refcount;
    ::ReleaseSRWLockExclusive(&g_wsa_lock);
    out_os_err = 0;
    return true;
}

void winsock_release() noexcept {
    ::AcquireSRWLockExclusive(&g_wsa_lock);
    if (g_wsa_refcount > 0u) {
        --g_wsa_refcount;
        if (g_wsa_refcount == 0u) {
            (void)::WSACleanup();
        }
    }
    ::ReleaseSRWLockExclusive(&g_wsa_lock);
}

bool set_handle_noinherit(HANDLE h, int32_t& out_os_err) noexcept {
    if (!::SetHandleInformation(h, HANDLE_FLAG_INHERIT, 0u)) {
        out_os_err = win32_err_to_wsa(::GetLastError());
        return false;
    }
    out_os_err = 0;
    return true;
}

bool set_socket_nonblock_and_noinherit(SOCKET s, int32_t& out_os_err) noexcept {
    if (!set_handle_noinherit(reinterpret_cast<HANDLE>(s), out_os_err)) {
        return false;
    }
    u_long nb = 1u;
    if (::ioctlsocket(s, FIONBIO, &nb) == SOCKET_ERROR) {
        out_os_err = ::WSAGetLastError();
        return false;
    }
    out_os_err = 0;
    return true;
}

bool endpoint_to_sockaddr(const Endpoint& ep,
                          struct sockaddr_storage& out_ss,
                          int& out_len) noexcept {
    std::memset(&out_ss, 0, sizeof(out_ss));
    if (ep.family == 4u) {
        auto* sin = reinterpret_cast<struct sockaddr_in*>(&out_ss);
        sin->sin_family = AF_INET;
        sin->sin_port = ::htons(ep.port);
        std::memcpy(&sin->sin_addr, ep.addr, 4u);
        out_len = static_cast<int>(sizeof(*sin));
        return true;
    }
    if (ep.family == 6u) {
        auto* sin6 = reinterpret_cast<struct sockaddr_in6*>(&out_ss);
        sin6->sin6_family = AF_INET6;
        sin6->sin6_port = ::htons(ep.port);
        sin6->sin6_scope_id = ep.scope_id;
        std::memcpy(&sin6->sin6_addr, ep.addr, 16u);
        out_len = static_cast<int>(sizeof(*sin6));
        return true;
    }
    out_len = 0;
    return false;
}

bool sockaddr_to_endpoint(const struct sockaddr_storage& ss,
                          int len,
                          Endpoint& out_ep) noexcept {
    out_ep = Endpoint{};
    if (ss.ss_family == AF_INET && len >= static_cast<int>(sizeof(struct sockaddr_in))) {
        const auto* sin = reinterpret_cast<const struct sockaddr_in*>(&ss);
        out_ep.family = 4u;
        out_ep.port = ::ntohs(sin->sin_port);
        std::memcpy(out_ep.addr, &sin->sin_addr, 4u);
        return true;
    }
    if (ss.ss_family == AF_INET6 && len >= static_cast<int>(sizeof(struct sockaddr_in6))) {
        const auto* sin6 = reinterpret_cast<const struct sockaddr_in6*>(&ss);
        out_ep.family = 6u;
        out_ep.port = ::ntohs(sin6->sin6_port);
        out_ep.scope_id = sin6->sin6_scope_id;
        std::memcpy(out_ep.addr, &sin6->sin6_addr, 16u);
        return true;
    }
    return false;
}

#if SLUICE_NET_WIN32_HAS_AFUNIX
static_assert(sizeof(decltype(sockaddr_un::sun_path)) >= kMaxUnixPathLen + 1u,
              "UnixAddress::kMaxUnixPathLen exceeds Windows sockaddr_un::sun_path");

bool unix_address_to_sockaddr(const UnixAddress& addr,
                              struct sockaddr_un& out_sun,
                              int& out_len) noexcept {
    std::memset(&out_sun, 0, sizeof(out_sun));
    if (!addr.valid()) {
        out_len = 0;
        return false;
    }
    if (std::memchr(addr.path, '\0', addr.len) != nullptr) {
        out_len = 0;
        return false;
    }
    out_sun.sun_family = AF_UNIX;
    std::memcpy(out_sun.sun_path, addr.path, addr.len);
    out_sun.sun_path[addr.len] = '\0';
    out_len = static_cast<int>(offsetof(struct sockaddr_un, sun_path) + addr.len + 1u);
    return true;
}

bool sockaddr_to_unix_address(const struct sockaddr_un& sun,
                              int len,
                              UnixAddress& out_addr) noexcept {
    out_addr = UnixAddress{};
    if (sun.sun_family != AF_UNIX) {
        return false;
    }
    const int base = static_cast<int>(offsetof(struct sockaddr_un, sun_path));
    std::size_t avail = 0u;
    if (len > base) {
        const std::size_t rem = static_cast<std::size_t>(len - base);
        avail = (rem < sizeof(sun.sun_path)) ? rem : sizeof(sun.sun_path);
    }
    const std::size_t n = ::strnlen(sun.sun_path, avail);
    if (n == 0u) {
        return true; // Unnamed client socket.
    }
    if (n > kMaxUnixPathLen) {
        return false;
    }
    out_addr.len = static_cast<uint8_t>(n);
    std::memcpy(out_addr.path, sun.sun_path, n);
    out_addr.path[n] = '\0';
    return true;
}
#endif

} // namespace detail

// ============================================================================
// SocketApi (WinSock2)
// ============================================================================

SocketResult SocketApi::create_tcp(uint8_t family) noexcept {
    SocketResult res{};
    const int af = (family == 4u) ? AF_INET : (family == 6u ? AF_INET6 : -1);
    if (af < 0) {
        res.has_error = true;
        res.os_err = WSAEAFNOSUPPORT;
        res.err = cxx::Error::invalid_arg;
        return res;
    }
    const SOCKET s = create_win32_socket(af, SOCK_STREAM, IPPROTO_TCP, res.os_err);
    if (s == INVALID_SOCKET) {
        res.err = detail::map_wsa_error(res.os_err);
        res.has_error = true;
        return res;
    }
    res.fd = from_sock(s);
    return res;
}

cxx::Status SocketApi::set_reuse_addr(NativeSocket fd, bool enable, int32_t& out_os_err) noexcept {
    const BOOL val = enable ? TRUE : FALSE;
    if (::setsockopt(to_sock(fd), SOL_SOCKET, SO_REUSEADDR,
                     reinterpret_cast<const char*>(&val), static_cast<int>(sizeof(val))) == SOCKET_ERROR) {
        out_os_err = ::WSAGetLastError();
        return detail::map_wsa_error(out_os_err);
    }
    out_os_err = 0;
    return cxx::Status::ok();
}

cxx::Status SocketApi::set_reuse_port(NativeSocket /*fd*/, bool /*enable*/, int32_t& out_os_err) noexcept {
    out_os_err = WSAENOPROTOOPT;
    return cxx::Error::invalid_arg;
}

cxx::Status SocketApi::set_nodelay(NativeSocket fd, bool enable, int32_t& out_os_err) noexcept {
    const BOOL val = enable ? TRUE : FALSE;
    if (::setsockopt(to_sock(fd), IPPROTO_TCP, TCP_NODELAY,
                     reinterpret_cast<const char*>(&val), static_cast<int>(sizeof(val))) == SOCKET_ERROR) {
        out_os_err = ::WSAGetLastError();
        return detail::map_wsa_error(out_os_err);
    }
    out_os_err = 0;
    return cxx::Status::ok();
}

cxx::Status SocketApi::set_keepalive(
    NativeSocket fd, const TcpKeepaliveConfig& cfg, int32_t& out_os_err) noexcept {
    const SOCKET sock = to_sock(fd);
    if (sock == INVALID_SOCKET) {
        out_os_err = WSAEBADF;
        return cxx::Error::invalid_arg;
    }
    const DWORD opt = cfg.enable ? 1u : 0u;
    if (::setsockopt(sock, SOL_SOCKET, SO_KEEPALIVE,
                     reinterpret_cast<const char*>(&opt), static_cast<int>(sizeof(opt))) == SOCKET_ERROR) {
        out_os_err = ::WSAGetLastError();
        return detail::map_wsa_error(out_os_err);
    }
    if (!cfg.enable) {
        out_os_err = 0;
        return cxx::Status::ok();
    }

    bool need_fallback = true;
#if defined(TCP_KEEPIDLE) && defined(TCP_KEEPINTVL) && defined(TCP_KEEPCNT)
    need_fallback = false;
    auto set_tcp_opt = [&](int optname, uint32_t v) noexcept -> bool {
        if (v == 0u) {
            return true;
        }
        const DWORD dv = static_cast<DWORD>(v);
        if (::setsockopt(sock, IPPROTO_TCP, optname,
                         reinterpret_cast<const char*>(&dv), static_cast<int>(sizeof(dv))) == SOCKET_ERROR) {
            const int err = ::WSAGetLastError();
            if (err == WSAENOPROTOOPT || err == WSAEINVAL) {
                need_fallback = true;
                return true;
            }
            out_os_err = err;
            return false;
        }
        return true;
    };
    if (!set_tcp_opt(TCP_KEEPIDLE, cfg.idle_sec) ||
        (!need_fallback && !set_tcp_opt(TCP_KEEPINTVL, cfg.interval_sec)) ||
        (!need_fallback && !set_tcp_opt(TCP_KEEPCNT, cfg.probe_count))) {
        return detail::map_wsa_error(out_os_err);
    }
#endif

    if (need_fallback) {
        auto sec_to_ulong_ms = [](uint32_t sec) noexcept -> ULONG {
            constexpr uint32_t kMaxSec = static_cast<uint32_t>(ULONG_MAX / 1000UL);
            return (sec >= kMaxSec) ? ULONG_MAX : static_cast<ULONG>(sec) * 1000UL;
        };
        struct tcp_keepalive ka{};
        ka.onoff = 1u;
        ka.keepalivetime = sec_to_ulong_ms(cfg.idle_sec > 0u ? cfg.idle_sec : 60u);
        ka.keepaliveinterval = sec_to_ulong_ms(cfg.interval_sec > 0u ? cfg.interval_sec : 10u);
        DWORD bytes = 0u;
        if (::WSAIoctl(sock, SIO_KEEPALIVE_VALS, &ka, static_cast<DWORD>(sizeof(ka)),
                       nullptr, 0u, &bytes, nullptr, nullptr) == SOCKET_ERROR) {
            out_os_err = ::WSAGetLastError();
            return detail::map_wsa_error(out_os_err);
        }
    }

    out_os_err = 0;
    return cxx::Status::ok();
}

cxx::Expected<bool, cxx::Error> SocketApi::probe_peer_closed(
    NativeSocket fd, int32_t& out_os_err) noexcept {
    const SOCKET sock = to_sock(fd);
    if (sock == INVALID_SOCKET) {
        out_os_err = WSAEBADF;
        return cxx::Error::invalid_arg;
    }
    char b = 0;
    const int n = ::recv(sock, &b, 1, MSG_PEEK);
    if (n == 0) {
        out_os_err = 0;
        return true;
    }
    if (n > 0) {
        out_os_err = 0;
        return false;
    }
    const int err = ::WSAGetLastError();
    if (err == WSAEWOULDBLOCK) {
        out_os_err = 0;
        return false;
    }
    out_os_err = err;
    if (err == WSAEBADF || err == WSAENOTSOCK || err == WSAEINVAL) {
        return detail::map_wsa_error(err);
    }
    return true;
}

cxx::Status SocketApi::set_sndbuf(NativeSocket fd, int32_t bytes, int32_t& out_os_err) noexcept {
    const int val = static_cast<int>(bytes);
    if (::setsockopt(to_sock(fd), SOL_SOCKET, SO_SNDBUF,
                     reinterpret_cast<const char*>(&val), static_cast<int>(sizeof(val))) == SOCKET_ERROR) {
        out_os_err = ::WSAGetLastError();
        return detail::map_wsa_error(out_os_err);
    }
    out_os_err = 0;
    return cxx::Status::ok();
}

cxx::Status SocketApi::set_rcvbuf(NativeSocket fd, int32_t bytes, int32_t& out_os_err) noexcept {
    const int val = static_cast<int>(bytes);
    if (::setsockopt(to_sock(fd), SOL_SOCKET, SO_RCVBUF,
                     reinterpret_cast<const char*>(&val), static_cast<int>(sizeof(val))) == SOCKET_ERROR) {
        out_os_err = ::WSAGetLastError();
        return detail::map_wsa_error(out_os_err);
    }
    out_os_err = 0;
    return cxx::Status::ok();
}

cxx::Status SocketApi::bind_and_listen(NativeSocket fd, Endpoint ep,
                                       const ListenOptions& opts,
                                       int32_t& out_os_err) noexcept {
    if (opts.reuse_addr) {
        const cxx::Status st = set_reuse_addr(fd, true, out_os_err);
        if (!st) {
            return st;
        }
    }
    if (opts.reuse_port) {
        const cxx::Status st = set_reuse_port(fd, true, out_os_err);
        if (!st) {
            return st;
        }
    }
    struct sockaddr_storage ss{};
    int len = 0;
    if (!detail::endpoint_to_sockaddr(ep, ss, len)) {
        out_os_err = WSAEINVAL;
        return cxx::Error::invalid_arg;
    }
    if (::bind(to_sock(fd), reinterpret_cast<const struct sockaddr*>(&ss), len) == SOCKET_ERROR) {
        out_os_err = ::WSAGetLastError();
        return detail::map_wsa_error(out_os_err);
    }
    const int backlog = (opts.backlog > 0) ? static_cast<int>(opts.backlog) : 128;
    if (::listen(to_sock(fd), backlog) == SOCKET_ERROR) {
        out_os_err = ::WSAGetLastError();
        return detail::map_wsa_error(out_os_err);
    }
    out_os_err = 0;
    return cxx::Status::ok();
}

SocketResult SocketApi::accept_nonblock(NativeSocket listen_fd,
                                        Endpoint* out_peer,
                                        bool tcp_nodelay) noexcept {
    SocketResult res{};
    struct sockaddr_storage ss{};
    int len = static_cast<int>(sizeof(ss));
    const SOCKET cfd = ::accept(to_sock(listen_fd), reinterpret_cast<struct sockaddr*>(&ss), &len);
    if (cfd == INVALID_SOCKET) {
        res.os_err = ::WSAGetLastError();
        res.err = detail::map_wsa_error(res.os_err);
        res.has_error = true;
        return res;
    }
    if (!detail::set_socket_nonblock_and_noinherit(cfd, res.os_err)) {
        res.err = detail::map_wsa_error(res.os_err);
        res.has_error = true;
        (void)::closesocket(cfd);
        return res;
    }
    if (tcp_nodelay) {
        int32_t nd_err = 0;
        (void)set_nodelay(from_sock(cfd), true, nd_err);
    }
    if (out_peer != nullptr) {
        (void)detail::sockaddr_to_endpoint(ss, len, *out_peer);
    }
    res.fd = from_sock(cfd);
    return res;
}

cxx::Status SocketApi::connect_nonblock(NativeSocket fd, Endpoint peer,
                                        bool& out_in_progress,
                                        int32_t& out_os_err) noexcept {
    out_in_progress = false;
    struct sockaddr_storage ss{};
    int len = 0;
    if (!detail::endpoint_to_sockaddr(peer, ss, len)) {
        out_os_err = WSAEINVAL;
        return cxx::Error::invalid_arg;
    }
    const int rc = ::connect(to_sock(fd), reinterpret_cast<const struct sockaddr*>(&ss), len);
    if (rc == 0) {
        out_os_err = 0;
        return cxx::Status::ok();
    }
    const int err = ::WSAGetLastError();
    out_os_err = err;
    if (err == WSAEWOULDBLOCK || err == WSAEINPROGRESS || err == WSAEALREADY) {
        out_in_progress = true;
        return cxx::Status::ok();
    }
    return detail::map_wsa_error(err);
}

cxx::Status SocketApi::check_so_error(NativeSocket fd, int32_t& out_os_err) noexcept {
    int so_err = 0;
    int len = static_cast<int>(sizeof(so_err));
    if (::getsockopt(to_sock(fd), SOL_SOCKET, SO_ERROR,
                     reinterpret_cast<char*>(&so_err), &len) == SOCKET_ERROR) {
        out_os_err = ::WSAGetLastError();
        return detail::map_wsa_error(out_os_err);
    }
    out_os_err = so_err;
    if (so_err != 0) {
        return detail::map_wsa_error(so_err);
    }
    return cxx::Status::ok();
}

cxx::Expected<std::size_t, cxx::Error> SocketApi::recv_nonblock(
    NativeSocket fd, void* buf, std::size_t len, int32_t& out_os_err) noexcept {
    if (len == 0u) {
        out_os_err = 0;
        return std::size_t{0u};
    }
    const std::size_t chunk = (len > kMaxWin32IoChunk) ? kMaxWin32IoChunk : len;
    const int n = ::recv(to_sock(fd), static_cast<char*>(buf), static_cast<int>(chunk), 0);
    if (n >= 0) {
        out_os_err = 0;
        return static_cast<std::size_t>(n);
    }
    const int err = ::WSAGetLastError();
    out_os_err = err;
    return detail::map_wsa_error(err);
}

cxx::Expected<std::size_t, cxx::Error> SocketApi::send_nonblock(
    NativeSocket fd, const void* buf, std::size_t len, int32_t& out_os_err) noexcept {
    if (len == 0u) {
        out_os_err = 0;
        return std::size_t{0u};
    }
    const std::size_t chunk = (len > kMaxWin32IoChunk) ? kMaxWin32IoChunk : len;
    const int n = ::send(to_sock(fd), static_cast<const char*>(buf), static_cast<int>(chunk), 0);
    if (n >= 0) {
        out_os_err = 0;
        return static_cast<std::size_t>(n);
    }
    const int err = ::WSAGetLastError();
    out_os_err = err;
    return detail::map_wsa_error(err);
}

cxx::Expected<std::size_t, cxx::Error> SocketApi::writev_nonblock(
    NativeSocket fd, const IoVec* iovs, std::size_t iov_count, int32_t& out_os_err) noexcept {
    if (iov_count == 0u) {
        out_os_err = 0;
        return std::size_t{0u};
    }
    if (iovs == nullptr) {
        out_os_err = WSAEINVAL;
        return cxx::Error::invalid_arg;
    }
    WSABUF wsabufs[kMaxIoVecs]{};
    DWORD count = 0u;
    std::size_t total = 0u;
    for (std::size_t i = 0u; i < iov_count && count < static_cast<DWORD>(kMaxIoVecs); ++i) {
        if (iovs[i].len == 0u) {
            continue;
        }
        if (iovs[i].base == nullptr) {
            out_os_err = WSAEINVAL;
            return cxx::Error::invalid_arg;
        }
        const std::size_t remain = (total < kMaxWin32IoChunk) ? (kMaxWin32IoChunk - total) : 0u;
        if (remain == 0u) {
            break;
        }
        const std::size_t part = (iovs[i].len > remain) ? remain : iovs[i].len;
        wsabufs[count].buf = const_cast<char*>(static_cast<const char*>(iovs[i].base));
        wsabufs[count].len = static_cast<ULONG>(part);
        total += part;
        ++count;
    }
    if (count == 0u || total == 0u) {
        out_os_err = 0;
        return std::size_t{0u};
    }
    DWORD sent = 0u;
    const int rc = ::WSASend(to_sock(fd), wsabufs, count, &sent, 0u, nullptr, nullptr);
    if (rc == 0) {
        out_os_err = 0;
        return static_cast<std::size_t>(sent);
    }
    const int err = ::WSAGetLastError();
    out_os_err = err;
    return detail::map_wsa_error(err);
}

cxx::Status SocketApi::shutdown_write(NativeSocket fd, int32_t& out_os_err) noexcept {
    if (::shutdown(to_sock(fd), SD_SEND) == SOCKET_ERROR) {
        out_os_err = ::WSAGetLastError();
        return detail::map_wsa_error(out_os_err);
    }
    out_os_err = 0;
    return cxx::Status::ok();
}

cxx::Status SocketApi::close_raw(NativeSocket fd, int32_t& out_os_err) noexcept {
    if (!is_valid_socket(fd)) {
        out_os_err = 0;
        return cxx::Status::ok();
    }
    if (::closesocket(to_sock(fd)) == SOCKET_ERROR) {
        out_os_err = ::WSAGetLastError();
        return detail::map_wsa_error(out_os_err);
    }
    out_os_err = 0;
    return cxx::Status::ok();
}

cxx::Expected<Endpoint, cxx::Error> SocketApi::local_endpoint(
    NativeSocket fd, int32_t& out_os_err) noexcept {
    struct sockaddr_storage ss{};
    int len = static_cast<int>(sizeof(ss));
    if (::getsockname(to_sock(fd), reinterpret_cast<struct sockaddr*>(&ss), &len) == SOCKET_ERROR) {
        out_os_err = ::WSAGetLastError();
        return detail::map_wsa_error(out_os_err);
    }
    Endpoint ep{};
    if (!detail::sockaddr_to_endpoint(ss, len, ep)) {
        out_os_err = WSAEAFNOSUPPORT;
        return cxx::Error::invalid_arg;
    }
    out_os_err = 0;
    return ep;
}

cxx::Expected<Endpoint, cxx::Error> SocketApi::peer_endpoint(
    NativeSocket fd, int32_t& out_os_err) noexcept {
    struct sockaddr_storage ss{};
    int len = static_cast<int>(sizeof(ss));
    if (::getpeername(to_sock(fd), reinterpret_cast<struct sockaddr*>(&ss), &len) == SOCKET_ERROR) {
        out_os_err = ::WSAGetLastError();
        return detail::map_wsa_error(out_os_err);
    }
    Endpoint ep{};
    if (!detail::sockaddr_to_endpoint(ss, len, ep)) {
        out_os_err = WSAEAFNOSUPPORT;
        return cxx::Error::invalid_arg;
    }
    out_os_err = 0;
    return ep;
}

bool SocketApi::has_cloexec(NativeSocket fd) noexcept {
    if (!is_valid_socket(fd)) {
        return false;
    }
    DWORD flags = 0u;
    return ::GetHandleInformation(reinterpret_cast<HANDLE>(fd), &flags) != 0 &&
           (flags & HANDLE_FLAG_INHERIT) == 0u;
}

// ============================================================================
// Unix Domain Socket (AF_UNIX) SocketApi Implementation
// ============================================================================

bool SocketApi::supports_uds() noexcept {
    (void)::InitOnceExecuteOnce(&g_uds_probe_once, &probe_uds_once, nullptr, nullptr);
    return g_uds_supported;
}

bool SocketApi::supports_uds_peer_creds() noexcept {
    return false;
}

bool SocketApi::supports_uds_fd_passing() noexcept {
    return false;
}

cxx::Expected<std::size_t, cxx::Error> SocketApi::send_uds_fds_nonblock(
    NativeSocket /*fd*/,
    const void* /*payload*/,
    std::size_t /*payload_len*/,
    const int* /*fds*/,
    std::size_t /*fd_count*/,
    int32_t& out_os_err) noexcept {
    out_os_err = WSAEOPNOTSUPP;
    return cxx::Error::invalid_arg;
}

cxx::Expected<UdsFdsRecvResult, cxx::Error> SocketApi::recv_uds_fds_nonblock(
    NativeSocket /*fd*/,
    void* /*payload*/,
    std::size_t /*payload_cap*/,
    int* /*out_fds*/,
    std::size_t /*max_fds*/,
    int32_t& out_os_err) noexcept {
    out_os_err = WSAEOPNOTSUPP;
    return cxx::Error::invalid_arg;
}

SocketResult SocketApi::create_uds_stream() noexcept {
    SocketResult res{};
#if SLUICE_NET_WIN32_HAS_AFUNIX
    const SOCKET s = create_win32_socket(AF_UNIX, SOCK_STREAM, 0, res.os_err);
    if (s == INVALID_SOCKET) {
        res.err = detail::map_wsa_error(res.os_err);
        res.has_error = true;
        return res;
    }
    res.fd = from_sock(s);
#else
    res.os_err = WSAEAFNOSUPPORT;
    res.err = cxx::Error::invalid_arg;
    res.has_error = true;
#endif
    return res;
}

cxx::Status SocketApi::bind_and_listen_uds(NativeSocket fd,
                                           const UnixAddress& addr,
                                           const UdsListenOptions& opts,
                                           int32_t& out_os_err,
                                           uint64_t* out_dev,
                                           uint64_t* out_ino,
                                           bool* out_has_id) noexcept {
    if (out_dev != nullptr) {
        *out_dev = 0u;
    }
    if (out_ino != nullptr) {
        *out_ino = 0u;
    }
    if (out_has_id != nullptr) {
        *out_has_id = false;
    }
#if SLUICE_NET_WIN32_HAS_AFUNIX
    struct sockaddr_un sun{};
    int slen = 0;
    if (!detail::unix_address_to_sockaddr(addr, sun, slen)) {
        out_os_err = WSAEINVAL;
        return cxx::Error::invalid_arg;
    }

    uint64_t stale_dev = 0u;
    uint64_t stale_ino = 0u;
    const UdsPathStatus pst = inspect_uds_path(addr, out_os_err, &stale_dev, &stale_ino);
    if (pst == UdsPathStatus::not_socket) {
        return cxx::Error::invalid_arg;
    }
    if (pst == UdsPathStatus::error) {
        return detail::map_wsa_error(out_os_err);
    }
    if (pst == UdsPathStatus::is_socket) {
        if (opts.bind_mode == UdsBindMode::fail_if_exists) {
            out_os_err = WSAEADDRINUSE;
            return cxx::Error::busy;
        }
        if (opts.bind_mode == UdsBindMode::unlink_stale) {
            int32_t perr = 0;
            const SOCKET probe = create_win32_socket(AF_UNIX, SOCK_STREAM, 0, perr);
            if (probe == INVALID_SOCKET) {
                out_os_err = perr;
                return detail::map_wsa_error(out_os_err);
            }
            const int rc = ::connect(probe, reinterpret_cast<const struct sockaddr*>(&sun), slen);
            const int cerr = (rc == 0) ? 0 : ::WSAGetLastError();
            (void)::closesocket(probe);

            if (rc == 0 || cerr == WSAEWOULDBLOCK || cerr == WSAEINPROGRESS || cerr == WSAEALREADY) {
                out_os_err = WSAEADDRINUSE;
                return cxx::Error::busy;
            }
            if (cerr != WSAECONNREFUSED) {
                out_os_err = cerr;
                return detail::map_wsa_error(out_os_err);
            }
            // Re-verify (volume serial, file index) & AF_UNIX reparse tag before deleting.
            uint64_t cur_dev = 0u;
            uint64_t cur_ino = 0u;
            int32_t qerr = 0;
            const UdsPathStatus pst2 = inspect_uds_path(addr, qerr, &cur_dev, &cur_ino);
            if (pst2 == UdsPathStatus::is_socket) {
                if (cur_dev != stale_dev || cur_ino != stale_ino) {
                    out_os_err = WSAEADDRINUSE;
                    return cxx::Error::busy;
                }
                if (!::DeleteFileA(addr.path)) {
                    const DWORD derr = ::GetLastError();
                    if (derr != ERROR_FILE_NOT_FOUND) {
                        out_os_err = win32_err_to_wsa(derr);
                        return detail::map_wsa_error(out_os_err);
                    }
                }
            } else if (pst2 == UdsPathStatus::not_socket) {
                out_os_err = qerr;
                return cxx::Error::invalid_arg;
            } else if (pst2 == UdsPathStatus::error) {
                out_os_err = qerr;
                return detail::map_wsa_error(out_os_err);
            }
        } else if (opts.bind_mode == UdsBindMode::unlink_always) {
            if (!::DeleteFileA(addr.path)) {
                const DWORD derr = ::GetLastError();
                if (derr != ERROR_FILE_NOT_FOUND) {
                    out_os_err = win32_err_to_wsa(derr);
                    return detail::map_wsa_error(out_os_err);
                }
            }
        } else {
            out_os_err = WSAEINVAL;
            return cxx::Error::invalid_arg;
        }
    }

    if (::bind(to_sock(fd), reinterpret_cast<const struct sockaddr*>(&sun), slen) == SOCKET_ERROR) {
        out_os_err = ::WSAGetLastError();
        return detail::map_wsa_error(out_os_err);
    }

    uint64_t bound_dev = 0u;
    uint64_t bound_ino = 0u;
    bool has_bound_id = false;
    {
        int32_t id_err = 0;
        if (inspect_uds_path(addr, id_err, &bound_dev, &bound_ino) == UdsPathStatus::is_socket) {
            has_bound_id = true;
        }
    }

    const int backlog = (opts.backlog > 0) ? static_cast<int>(opts.backlog) : 128;
    if (::listen(to_sock(fd), backlog) == SOCKET_ERROR) {
        const int lerr = ::WSAGetLastError();
        if (has_bound_id) {
            int32_t uerr = 0;
            (void)unlink_uds_path_if_same_inode(addr, bound_dev, bound_ino, uerr);
        }
        out_os_err = lerr;
        return detail::map_wsa_error(out_os_err);
    }
    if (out_dev != nullptr) {
        *out_dev = bound_dev;
    }
    if (out_ino != nullptr) {
        *out_ino = bound_ino;
    }
    if (out_has_id != nullptr) {
        *out_has_id = has_bound_id;
    }
    out_os_err = 0;
    return cxx::Status::ok();
#else
    (void)fd;
    (void)addr;
    (void)opts;
    out_os_err = WSAEAFNOSUPPORT;
    return cxx::Error::invalid_arg;
#endif
}

SocketResult SocketApi::accept_uds_nonblock(NativeSocket listen_fd, UnixAddress* out_peer) noexcept {
    SocketResult res{};
#if SLUICE_NET_WIN32_HAS_AFUNIX
    struct sockaddr_un sun{};
    int len = static_cast<int>(sizeof(sun));
    const SOCKET cfd = ::accept(to_sock(listen_fd), reinterpret_cast<struct sockaddr*>(&sun), &len);
    if (cfd == INVALID_SOCKET) {
        res.os_err = ::WSAGetLastError();
        res.err = detail::map_wsa_error(res.os_err);
        res.has_error = true;
        return res;
    }
    if (!detail::set_socket_nonblock_and_noinherit(cfd, res.os_err)) {
        res.err = detail::map_wsa_error(res.os_err);
        res.has_error = true;
        (void)::closesocket(cfd);
        return res;
    }
    if (out_peer != nullptr) {
        (void)detail::sockaddr_to_unix_address(sun, len, *out_peer);
    }
    res.fd = from_sock(cfd);
#else
    (void)listen_fd;
    (void)out_peer;
    res.os_err = WSAEAFNOSUPPORT;
    res.err = cxx::Error::invalid_arg;
    res.has_error = true;
#endif
    return res;
}

cxx::Status SocketApi::connect_uds_nonblock(NativeSocket fd,
                                            const UnixAddress& peer,
                                            bool& out_in_progress,
                                            int32_t& out_os_err) noexcept {
    out_in_progress = false;
#if SLUICE_NET_WIN32_HAS_AFUNIX
    struct sockaddr_un sun{};
    int slen = 0;
    if (!detail::unix_address_to_sockaddr(peer, sun, slen)) {
        out_os_err = WSAEINVAL;
        return cxx::Error::invalid_arg;
    }
    const int rc = ::connect(to_sock(fd), reinterpret_cast<const struct sockaddr*>(&sun), slen);
    if (rc == 0) {
        out_os_err = 0;
        return cxx::Status::ok();
    }
    const int err = ::WSAGetLastError();
    out_os_err = err;
    if (err == WSAEWOULDBLOCK || err == WSAEINPROGRESS || err == WSAEALREADY) {
        out_in_progress = true;
        return cxx::Status::ok();
    }
    return detail::map_wsa_error(err);
#else
    (void)fd;
    (void)peer;
    out_os_err = WSAEAFNOSUPPORT;
    return cxx::Error::invalid_arg;
#endif
}

cxx::Status SocketApi::unlink_uds_path(const UnixAddress& addr, int32_t& out_os_err) noexcept {
#if SLUICE_NET_WIN32_HAS_AFUNIX
    if (!addr.valid() || std::memchr(addr.path, '\0', addr.len) != nullptr) {
        out_os_err = WSAEINVAL;
        return cxx::Error::invalid_arg;
    }
    const UdsPathStatus pst = inspect_uds_path(addr, out_os_err);
    if (pst == UdsPathStatus::not_found) {
        out_os_err = 0;
        return cxx::Status::ok();
    }
    if (pst == UdsPathStatus::not_socket) {
        return cxx::Error::invalid_arg;
    }
    if (pst == UdsPathStatus::error) {
        return detail::map_wsa_error(out_os_err);
    }
    if (!::DeleteFileA(addr.path)) {
        const DWORD derr = ::GetLastError();
        if (derr != ERROR_FILE_NOT_FOUND) {
            out_os_err = win32_err_to_wsa(derr);
            return detail::map_wsa_error(out_os_err);
        }
    }
    out_os_err = 0;
    return cxx::Status::ok();
#else
    (void)addr;
    out_os_err = WSAEAFNOSUPPORT;
    return cxx::Error::invalid_arg;
#endif
}

cxx::Status SocketApi::unlink_uds_path_if_same_inode(const UnixAddress& addr,
                                                     uint64_t expected_dev,
                                                     uint64_t expected_ino,
                                                     int32_t& out_os_err) noexcept {
#if SLUICE_NET_WIN32_HAS_AFUNIX
    if (!addr.valid() || std::memchr(addr.path, '\0', addr.len) != nullptr) {
        out_os_err = WSAEINVAL;
        return cxx::Error::invalid_arg;
    }
    uint64_t cur_dev = 0u;
    uint64_t cur_ino = 0u;
    const UdsPathStatus pst = inspect_uds_path(addr, out_os_err, &cur_dev, &cur_ino);
    if (pst == UdsPathStatus::not_found) {
        out_os_err = 0;
        return cxx::Status::ok();
    }
    if (pst == UdsPathStatus::not_socket) {
        return cxx::Error::invalid_arg;
    }
    if (pst == UdsPathStatus::error) {
        return detail::map_wsa_error(out_os_err);
    }
    if (cur_dev != expected_dev || cur_ino != expected_ino) {
        out_os_err = WSAEADDRINUSE;
        return cxx::Error::busy;
    }
    if (!::DeleteFileA(addr.path)) {
        const DWORD derr = ::GetLastError();
        if (derr != ERROR_FILE_NOT_FOUND) {
            out_os_err = win32_err_to_wsa(derr);
            return detail::map_wsa_error(out_os_err);
        }
    }
    out_os_err = 0;
    return cxx::Status::ok();
#else
    (void)addr;
    (void)expected_dev;
    (void)expected_ino;
    out_os_err = WSAEAFNOSUPPORT;
    return cxx::Error::invalid_arg;
#endif
}

cxx::Expected<UnixAddress, cxx::Error> SocketApi::local_uds_address(
    NativeSocket fd, int32_t& out_os_err) noexcept {
#if SLUICE_NET_WIN32_HAS_AFUNIX
    struct sockaddr_un sun{};
    int len = static_cast<int>(sizeof(sun));
    if (::getsockname(to_sock(fd), reinterpret_cast<struct sockaddr*>(&sun), &len) == SOCKET_ERROR) {
        out_os_err = ::WSAGetLastError();
        return detail::map_wsa_error(out_os_err);
    }
    UnixAddress out{};
    if (!detail::sockaddr_to_unix_address(sun, len, out)) {
        out_os_err = WSAEAFNOSUPPORT;
        return cxx::Error::invalid_arg;
    }
    out_os_err = 0;
    return out;
#else
    (void)fd;
    out_os_err = WSAEAFNOSUPPORT;
    return cxx::Error::invalid_arg;
#endif
}

cxx::Expected<UnixAddress, cxx::Error> SocketApi::peer_uds_address(
    NativeSocket fd, int32_t& out_os_err) noexcept {
#if SLUICE_NET_WIN32_HAS_AFUNIX
    struct sockaddr_un sun{};
    int len = static_cast<int>(sizeof(sun));
    if (::getpeername(to_sock(fd), reinterpret_cast<struct sockaddr*>(&sun), &len) == SOCKET_ERROR) {
        out_os_err = ::WSAGetLastError();
        return detail::map_wsa_error(out_os_err);
    }
    UnixAddress out{};
    if (!detail::sockaddr_to_unix_address(sun, len, out)) {
        out_os_err = WSAEAFNOSUPPORT;
        return cxx::Error::invalid_arg;
    }
    out_os_err = 0;
    return out;
#else
    (void)fd;
    out_os_err = WSAEAFNOSUPPORT;
    return cxx::Error::invalid_arg;
#endif
}

cxx::Expected<UnixPeerCreds, cxx::Error> SocketApi::peer_uds_creds(
    NativeSocket /*fd*/, int32_t& out_os_err) noexcept {
    out_os_err = WSAEOPNOTSUPP;
    return cxx::Error::invalid_arg;
}

// ============================================================================
// UDP (SOCK_DGRAM) SocketApi Implementation
// ============================================================================

SocketResult SocketApi::create_udp(uint8_t family) noexcept {
    SocketResult res{};
    const int af = (family == 4u) ? AF_INET : (family == 6u ? AF_INET6 : -1);
    if (af < 0) {
        res.has_error = true;
        res.os_err = WSAEAFNOSUPPORT;
        res.err = cxx::Error::invalid_arg;
        return res;
    }
    const SOCKET s = create_win32_socket(af, SOCK_DGRAM, IPPROTO_UDP, res.os_err);
    if (s == INVALID_SOCKET) {
        res.err = detail::map_wsa_error(res.os_err);
        res.has_error = true;
        return res;
    }
    // Disable SIO_UDP_CONNRESET to prevent spurious WSAECONNRESET on subsequent recvfrom.
    BOOL new_behavior = FALSE;
    DWORD bytes_ret = 0u;
    (void)::WSAIoctl(s, SIO_UDP_CONNRESET, &new_behavior, sizeof(new_behavior),
                     nullptr, 0u, &bytes_ret, nullptr, nullptr);
    res.fd = from_sock(s);
    return res;
}

cxx::Status SocketApi::bind_udp(NativeSocket fd,
                                SocketAddr local,
                                const UdpOptions& opts,
                                int32_t& out_os_err) noexcept {
    if (opts.reuse_addr) {
        const cxx::Status st = set_reuse_addr(fd, true, out_os_err);
        if (!st) {
            return st;
        }
    }
    if (opts.reuse_port) {
        const cxx::Status st = set_reuse_port(fd, true, out_os_err);
        if (!st) {
            return st;
        }
    }
    if (local.is_v6()) {
        const DWORD v6only = opts.ipv6_only ? 1u : 0u;
        if (::setsockopt(to_sock(fd), IPPROTO_IPV6, IPV6_V6ONLY,
                         reinterpret_cast<const char*>(&v6only), static_cast<int>(sizeof(v6only))) == SOCKET_ERROR) {
            out_os_err = ::WSAGetLastError();
            return detail::map_wsa_error(out_os_err);
        }
    }
    if (opts.rcvbuf > 0) {
        const cxx::Status st = set_rcvbuf(fd, opts.rcvbuf, out_os_err);
        if (!st) {
            return st;
        }
    }
    if (opts.sndbuf > 0) {
        const cxx::Status st = set_sndbuf(fd, opts.sndbuf, out_os_err);
        if (!st) {
            return st;
        }
    }
    struct sockaddr_storage ss{};
    int len = 0;
    if (!detail::endpoint_to_sockaddr(local, ss, len)) {
        out_os_err = WSAEINVAL;
        return cxx::Error::invalid_arg;
    }
    if (::bind(to_sock(fd), reinterpret_cast<const struct sockaddr*>(&ss), len) == SOCKET_ERROR) {
        out_os_err = ::WSAGetLastError();
        return detail::map_wsa_error(out_os_err);
    }
    out_os_err = 0;
    return cxx::Status::ok();
}

cxx::Expected<std::size_t, cxx::Error> SocketApi::recvfrom_nonblock(
    NativeSocket fd, void* buf, std::size_t len,
    SocketAddr& out_peer, bool& out_truncated, int32_t& out_os_err) noexcept {
    out_peer = SocketAddr{};
    out_truncated = false;

    if (buf == nullptr && len > 0u) {
        out_os_err = WSAEINVAL;
        return cxx::Error::invalid_arg;
    }

    char dummy = 0;
    const std::size_t chunk = (len > kMaxWin32IoChunk) ? kMaxWin32IoChunk : len;
    WSABUF wb{};
    wb.buf = (buf != nullptr) ? static_cast<char*>(buf) : &dummy;
    wb.len = static_cast<ULONG>(chunk);

    struct sockaddr_storage ss{};
    INT from_len = static_cast<INT>(sizeof(ss));
    DWORD flags = 0u;
    DWORD bytes_recvd = 0u;

    const int rc = ::WSARecvFrom(
        to_sock(fd), &wb, 1u, &bytes_recvd, &flags,
        reinterpret_cast<struct sockaddr*>(&ss), &from_len, nullptr, nullptr);
    if (rc == 0) {
        out_os_err = 0;
        out_truncated = (flags & MSG_PARTIAL) != 0u;
        (void)detail::sockaddr_to_endpoint(ss, static_cast<int>(from_len), out_peer);
        return static_cast<std::size_t>(bytes_recvd);
    }
    const int err = ::WSAGetLastError();
    if (err == WSAEMSGSIZE) {
        // WinSock already copied the truncated prefix into buf and populated ss.
        out_os_err = 0;
        out_truncated = true;
        (void)detail::sockaddr_to_endpoint(ss, static_cast<int>(from_len), out_peer);
        return (bytes_recvd > 0u) ? static_cast<std::size_t>(bytes_recvd) : chunk;
    }
    out_os_err = err;
    return detail::map_wsa_error(err);
}

cxx::Expected<std::size_t, cxx::Error> SocketApi::sendto_nonblock(
    NativeSocket fd, const void* buf, std::size_t len,
    SocketAddr peer, int32_t& out_os_err) noexcept {
    if (buf == nullptr && len > 0u) {
        out_os_err = WSAEINVAL;
        return cxx::Error::invalid_arg;
    }
    struct sockaddr_storage ss{};
    int slen = 0;
    if (!detail::endpoint_to_sockaddr(peer, ss, slen)) {
        out_os_err = WSAEINVAL;
        return cxx::Error::invalid_arg;
    }
    char dummy = 0;
    const std::size_t chunk = (len > kMaxWin32IoChunk) ? kMaxWin32IoChunk : len;
    WSABUF wb{};
    wb.buf = (buf != nullptr) ? const_cast<char*>(static_cast<const char*>(buf)) : &dummy;
    wb.len = static_cast<ULONG>(chunk);

    DWORD bytes_sent = 0u;
    const int rc = ::WSASendTo(
        to_sock(fd), &wb, 1u, &bytes_sent, 0u,
        reinterpret_cast<const struct sockaddr*>(&ss), slen, nullptr, nullptr);
    if (rc == 0) {
        out_os_err = 0;
        return static_cast<std::size_t>(bytes_sent);
    }
    const int err = ::WSAGetLastError();
    out_os_err = err;
    return detail::map_wsa_error(err);
}

cxx::Status SocketApi::connect_udp(NativeSocket fd, SocketAddr peer, int32_t& out_os_err) noexcept {
    struct sockaddr_storage ss{};
    int slen = 0;
    if (!detail::endpoint_to_sockaddr(peer, ss, slen)) {
        out_os_err = WSAEINVAL;
        return cxx::Error::invalid_arg;
    }
    if (::connect(to_sock(fd), reinterpret_cast<const struct sockaddr*>(&ss), slen) == SOCKET_ERROR) {
        out_os_err = ::WSAGetLastError();
        return detail::map_wsa_error(out_os_err);
    }
    out_os_err = 0;
    return cxx::Status::ok();
}

cxx::Expected<std::size_t, cxx::Error> SocketApi::recvmmsg_nonblock(
    NativeSocket fd, UdpBatchPacket* pkts, std::size_t max_pkts, int32_t& out_os_err) noexcept {
    out_os_err = 0;
    if (max_pkts == 0u) {
        return std::size_t{0u};
    }
    if (pkts == nullptr) {
        out_os_err = WSAEINVAL;
        return cxx::Error::invalid_arg;
    }
    const std::size_t batch = (max_pkts > kMaxUdpBatch) ? kMaxUdpBatch : max_pkts;
    std::size_t received = 0u;
    for (std::size_t i = 0u; i < batch; ++i) {
        SocketAddr peer{};
        bool trunc = false;
        int32_t err = 0;
        auto rr = recvfrom_nonblock(fd, pkts[i].data, pkts[i].len, peer, trunc, err);
        if (!rr.has_value()) {
            if (received > 0u && rr.error() == cxx::Error::busy) {
                break;
            }
            out_os_err = err;
            return rr.error();
        }
        pkts[i].len = *rr;
        pkts[i].peer = peer;
        pkts[i].truncated = trunc;
        ++received;
    }
    return received;
}

cxx::Expected<std::size_t, cxx::Error> SocketApi::sendmmsg_nonblock(
    NativeSocket fd, const UdpBatchPacket* pkts, std::size_t pkt_count, int32_t& out_os_err) noexcept {
    out_os_err = 0;
    if (pkt_count == 0u) {
        return std::size_t{0u};
    }
    if (pkts == nullptr) {
        out_os_err = WSAEINVAL;
        return cxx::Error::invalid_arg;
    }
    const std::size_t batch = (pkt_count > kMaxUdpBatch) ? kMaxUdpBatch : pkt_count;
    std::size_t sent = 0u;
    for (std::size_t i = 0u; i < batch; ++i) {
        int32_t err = 0;
        cxx::Expected<std::size_t, cxx::Error> sr = pkts[i].peer.valid()
            ? sendto_nonblock(fd, pkts[i].data, pkts[i].len, pkts[i].peer, err)
            : send_nonblock(fd, pkts[i].data, pkts[i].len, err);
        if (!sr.has_value()) {
            if (sent > 0u && sr.error() == cxx::Error::busy) {
                break;
            }
            out_os_err = err;
            return sr.error();
        }
        ++sent;
    }
    return sent;
}

} // namespace net
} // namespace sluice
