#if defined(__linux__) && !defined(_GNU_SOURCE)
#define _GNU_SOURCE 1
#endif

#include "net_internal.h"
#include <sluice/net/reactor.hpp>

#include <arpa/inet.h>
#include <cerrno>
#include <climits>
#include <cstddef>
#include <cstring>
#include <fcntl.h>
#include <netinet/in.h>
#include <netinet/tcp.h>
#if defined(__linux__)
#  include <netinet/udp.h>
#  include <pthread.h>
#  ifndef SOL_UDP
#    define SOL_UDP 17
#  endif
#  ifndef UDP_SEGMENT
#    define UDP_SEGMENT 103
#  endif
#  ifndef UDP_GRO
#    define UDP_GRO 104
#  endif
#endif
#include <sys/socket.h>
#include <sys/stat.h>
#include <sys/uio.h>
#include <sys/un.h>
#include <unistd.h>

namespace sluice {
namespace net {
namespace detail {

#if defined(MSG_NOSIGNAL)
inline constexpr int kSendNoSignalFlags = MSG_NOSIGNAL;
#else
inline constexpr int kSendNoSignalFlags = 0;
#endif

static_assert(sizeof(decltype(sockaddr_un::sun_path)) >= kMaxUnixPathLen + 1u,
              "UnixAddress::kMaxUnixPathLen exceeds platform sockaddr_un::sun_path");

bool set_fd_cloexec(int fd, int32_t& out_os_err) noexcept {
    const int flags = ::fcntl(fd, F_GETFD, 0);
    if (flags < 0) {
        out_os_err = errno;
        return false;
    }
    if (::fcntl(fd, F_SETFD, flags | FD_CLOEXEC) < 0) {
        out_os_err = errno;
        return false;
    }
    out_os_err = 0;
    return true;
}

bool set_fd_cloexec_and_nonblock(int fd, int32_t& out_os_err) noexcept {
    if (!set_fd_cloexec(fd, out_os_err)) {
        return false;
    }
    const int fl = ::fcntl(fd, F_GETFL, 0);
    if (fl < 0) {
        out_os_err = errno;
        return false;
    }
    if (::fcntl(fd, F_SETFL, fl | O_NONBLOCK) < 0) {
        out_os_err = errno;
        return false;
    }
    out_os_err = 0;
    return true;
}

bool set_socket_nosigpipe(int fd, int32_t& out_os_err) noexcept {
#if defined(SO_NOSIGPIPE)
    const int one = 1;
    if (::setsockopt(fd, SOL_SOCKET, SO_NOSIGPIPE, &one, sizeof(one)) < 0) {
        out_os_err = errno;
        return false;
    }
#else
    (void)fd;
#endif
    out_os_err = 0;
    return true;
}

bool endpoint_to_sockaddr(const Endpoint& ep,
                          struct sockaddr_storage& out_ss,
                          socklen_t& out_len) noexcept {
    std::memset(&out_ss, 0, sizeof(out_ss));
    if (ep.family == 4u) {
        auto* sin = reinterpret_cast<struct sockaddr_in*>(&out_ss);
        sin->sin_family = AF_INET;
        sin->sin_port = htons(ep.port);
        std::memcpy(&sin->sin_addr, ep.addr, 4u);
#if defined(__APPLE__)
        sin->sin_len = static_cast<uint8_t>(sizeof(*sin));
#endif
        out_len = static_cast<socklen_t>(sizeof(*sin));
        return true;
    }
    if (ep.family == 6u) {
        auto* sin6 = reinterpret_cast<struct sockaddr_in6*>(&out_ss);
        sin6->sin6_family = AF_INET6;
        sin6->sin6_port = htons(ep.port);
        sin6->sin6_scope_id = ep.scope_id;
        std::memcpy(&sin6->sin6_addr, ep.addr, 16u);
#if defined(__APPLE__)
        sin6->sin6_len = static_cast<uint8_t>(sizeof(*sin6));
#endif
        out_len = static_cast<socklen_t>(sizeof(*sin6));
        return true;
    }
    out_len = 0;
    return false;
}

bool sockaddr_to_endpoint(const struct sockaddr_storage& ss,
                          socklen_t len,
                          Endpoint& out_ep) noexcept {
    out_ep = Endpoint{};
    if (ss.ss_family == AF_INET && len >= static_cast<socklen_t>(sizeof(struct sockaddr_in))) {
        const auto* sin = reinterpret_cast<const struct sockaddr_in*>(&ss);
        out_ep.family = 4u;
        out_ep.port = ntohs(sin->sin_port);
        std::memcpy(out_ep.addr, &sin->sin_addr, 4u);
        return true;
    }
    if (ss.ss_family == AF_INET6 && len >= static_cast<socklen_t>(sizeof(struct sockaddr_in6))) {
        const auto* sin6 = reinterpret_cast<const struct sockaddr_in6*>(&ss);
        out_ep.family = 6u;
        out_ep.port = ntohs(sin6->sin6_port);
        out_ep.scope_id = sin6->sin6_scope_id;
        std::memcpy(out_ep.addr, &sin6->sin6_addr, 16u);
        return true;
    }
    return false;
}

bool unix_address_to_sockaddr(const UnixAddress& addr,
                              struct sockaddr_un& out_sun,
                              socklen_t& out_len) noexcept {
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
    const std::size_t total = offsetof(struct sockaddr_un, sun_path) + addr.len + 1u;
#if defined(__APPLE__)
    out_sun.sun_len = static_cast<uint8_t>(total);
#endif
    out_len = static_cast<socklen_t>(total);
    return true;
}

bool sockaddr_to_unix_address(const struct sockaddr_un& sun,
                              socklen_t len,
                              UnixAddress& out_addr) noexcept {
    out_addr = UnixAddress{};
    if (sun.sun_family != AF_UNIX) {
        return false;
    }
    const socklen_t base = static_cast<socklen_t>(offsetof(struct sockaddr_un, sun_path));
    std::size_t avail = 0u;
    if (len > base) {
        const std::size_t rem = static_cast<std::size_t>(len - base);
        avail = (rem < sizeof(sun.sun_path)) ? rem : sizeof(sun.sun_path);
    }
    const std::size_t n = ::strnlen(sun.sun_path, avail);
    if (n == 0u) {
        // Unnamed client socket.
        return true;
    }
    if (n > kMaxUnixPathLen) {
        return false;
    }
    out_addr.len = static_cast<uint8_t>(n);
    std::memcpy(out_addr.path, sun.sun_path, n);
    out_addr.path[n] = '\0';
    return true;
}

} // namespace detail

SocketResult SocketApi::create_tcp(uint8_t family) noexcept {
    SocketResult res{};
    const int af = (family == 4u) ? AF_INET : (family == 6u ? AF_INET6 : -1);
    if (af < 0) {
        res.has_error = true;
        res.err = cxx::Error::invalid_arg;
        return res;
    }
#if defined(__linux__) && defined(SOCK_NONBLOCK) && defined(SOCK_CLOEXEC)
    const int fd = ::socket(af, SOCK_STREAM | SOCK_NONBLOCK | SOCK_CLOEXEC, 0);
    const bool need_fcntl = false;
#else
    const int fd = ::socket(af, SOCK_STREAM, 0);
    const bool need_fcntl = true;
#endif
    if (fd < 0) {
        res.os_err = errno;
        res.err = detail::map_posix_errno(res.os_err);
        res.has_error = true;
        return res;
    }
    if ((need_fcntl && !detail::set_fd_cloexec_and_nonblock(fd, res.os_err)) ||
        !detail::set_socket_nosigpipe(fd, res.os_err)) {
        res.err = detail::map_posix_errno(res.os_err);
        res.has_error = true;
        (void)::close(fd);
        return res;
    }
    res.fd = static_cast<int32_t>(fd);
    return res;
}

cxx::Status SocketApi::set_reuse_addr(int32_t fd, bool enable, int32_t& out_os_err) noexcept {
    const int val = enable ? 1 : 0;
    if (::setsockopt(fd, SOL_SOCKET, SO_REUSEADDR, &val, sizeof(val)) < 0) {
        out_os_err = errno;
        return detail::map_posix_errno(out_os_err);
    }
    out_os_err = 0;
    return cxx::Status::ok();
}

cxx::Status SocketApi::set_reuse_port(int32_t fd, bool enable, int32_t& out_os_err) noexcept {
#if defined(SO_REUSEPORT)
    const int val = enable ? 1 : 0;
    if (::setsockopt(fd, SOL_SOCKET, SO_REUSEPORT, &val, sizeof(val)) < 0) {
        out_os_err = errno;
        return detail::map_posix_errno(out_os_err);
    }
    out_os_err = 0;
    return cxx::Status::ok();
#else
    (void)fd;
    (void)enable;
    out_os_err = ENOTSUP;
    return cxx::Error::invalid_arg;
#endif
}

cxx::Status SocketApi::set_nodelay(int32_t fd, bool enable, int32_t& out_os_err) noexcept {
    const int val = enable ? 1 : 0;
    if (::setsockopt(fd, IPPROTO_TCP, TCP_NODELAY, &val, sizeof(val)) < 0) {
        out_os_err = errno;
        return detail::map_posix_errno(out_os_err);
    }
    out_os_err = 0;
    return cxx::Status::ok();
}

cxx::Status SocketApi::set_keepalive(
    int32_t fd, const TcpKeepaliveConfig& cfg, int32_t& out_os_err) noexcept {
    if (fd < 0) {
        out_os_err = EBADF;
        return cxx::Error::invalid_arg;
    }
    const int val = cfg.enable ? 1 : 0;
    if (::setsockopt(fd, SOL_SOCKET, SO_KEEPALIVE, &val, sizeof(val)) < 0) {
        out_os_err = errno;
        return detail::map_posix_errno(out_os_err);
    }
    if (!cfg.enable) {
        out_os_err = 0;
        return cxx::Status::ok();
    }
    auto clamp_int = [](uint32_t v) noexcept -> int {
        return (v > static_cast<uint32_t>(INT_MAX)) ? INT_MAX : static_cast<int>(v);
    };
#if defined(__APPLE__)
#  if defined(TCP_KEEPALIVE)
    if (cfg.idle_sec > 0u) {
        const int idle = clamp_int(cfg.idle_sec);
        if (::setsockopt(fd, IPPROTO_TCP, TCP_KEEPALIVE, &idle, sizeof(idle)) < 0) {
            out_os_err = errno;
            return detail::map_posix_errno(out_os_err);
        }
    }
#  endif
#else
#  if defined(TCP_KEEPIDLE)
    if (cfg.idle_sec > 0u) {
        const int idle = clamp_int(cfg.idle_sec);
        if (::setsockopt(fd, IPPROTO_TCP, TCP_KEEPIDLE, &idle, sizeof(idle)) < 0) {
            out_os_err = errno;
            return detail::map_posix_errno(out_os_err);
        }
    }
#  endif
#endif
#if defined(TCP_KEEPINTVL)
    if (cfg.interval_sec > 0u) {
        const int intvl = clamp_int(cfg.interval_sec);
        if (::setsockopt(fd, IPPROTO_TCP, TCP_KEEPINTVL, &intvl, sizeof(intvl)) < 0) {
            out_os_err = errno;
            return detail::map_posix_errno(out_os_err);
        }
    }
#endif
#if defined(TCP_KEEPCNT)
    if (cfg.probe_count > 0u) {
        const int cnt = clamp_int(cfg.probe_count);
        if (::setsockopt(fd, IPPROTO_TCP, TCP_KEEPCNT, &cnt, sizeof(cnt)) < 0) {
            out_os_err = errno;
            return detail::map_posix_errno(out_os_err);
        }
    }
#endif
    out_os_err = 0;
    return cxx::Status::ok();
}

cxx::Expected<bool, cxx::Error> SocketApi::probe_peer_closed(
    int32_t fd, int32_t& out_os_err) noexcept {
    if (fd < 0) {
        out_os_err = EBADF;
        return cxx::Error::invalid_arg;
    }
    char b = 0;
#if defined(MSG_DONTWAIT)
    constexpr int kFlags = MSG_PEEK | MSG_DONTWAIT;
#else
    constexpr int kFlags = MSG_PEEK;
#endif
    ssize_t n = -1;
    do {
        n = ::recv(fd, &b, 1u, kFlags);
    } while (n < 0 && errno == EINTR);
    if (n == 0) {
        out_os_err = 0;
        return true;
    }
    if (n > 0) {
        out_os_err = 0;
        return false;
    }
    const int err = errno;
    if (err == EAGAIN || err == EWOULDBLOCK) {
        out_os_err = 0;
        return false;
    }
    out_os_err = err;
    if (err == EBADF || err == ENOTSOCK || err == EINVAL) {
        return detail::map_posix_errno(err);
    }
    return true;
}

cxx::Status SocketApi::set_sndbuf(int32_t fd, int32_t bytes, int32_t& out_os_err) noexcept {
    const int val = static_cast<int>(bytes);
    if (::setsockopt(fd, SOL_SOCKET, SO_SNDBUF, &val, sizeof(val)) < 0) {
        out_os_err = errno;
        return detail::map_posix_errno(out_os_err);
    }
    out_os_err = 0;
    return cxx::Status::ok();
}

cxx::Status SocketApi::set_rcvbuf(int32_t fd, int32_t bytes, int32_t& out_os_err) noexcept {
    const int val = static_cast<int>(bytes);
    if (::setsockopt(fd, SOL_SOCKET, SO_RCVBUF, &val, sizeof(val)) < 0) {
        out_os_err = errno;
        return detail::map_posix_errno(out_os_err);
    }
    out_os_err = 0;
    return cxx::Status::ok();
}

cxx::Status SocketApi::bind_and_listen(int32_t fd, Endpoint ep,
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
    socklen_t len = 0;
    if (!detail::endpoint_to_sockaddr(ep, ss, len)) {
        out_os_err = EINVAL;
        return cxx::Error::invalid_arg;
    }
    if (::bind(fd, reinterpret_cast<const struct sockaddr*>(&ss), len) < 0) {
        out_os_err = errno;
        return detail::map_posix_errno(out_os_err);
    }
    const int backlog = (opts.backlog > 0) ? static_cast<int>(opts.backlog) : 128;
    if (::listen(fd, backlog) < 0) {
        out_os_err = errno;
        return detail::map_posix_errno(out_os_err);
    }
    out_os_err = 0;
    return cxx::Status::ok();
}

SocketResult SocketApi::accept_nonblock(int32_t listen_fd,
                                        Endpoint* out_peer,
                                        bool tcp_nodelay) noexcept {
    SocketResult res{};
    struct sockaddr_storage ss{};
    socklen_t len = static_cast<socklen_t>(sizeof(ss));
    int cfd = -1;
#if defined(__linux__) && defined(SOCK_NONBLOCK) && defined(SOCK_CLOEXEC)
    const bool need_fcntl = false;
    do {
        cfd = ::accept4(listen_fd, reinterpret_cast<struct sockaddr*>(&ss), &len,
                        SOCK_NONBLOCK | SOCK_CLOEXEC);
    } while (cfd < 0 && errno == EINTR);
#else
    const bool need_fcntl = true;
    do {
        cfd = ::accept(listen_fd, reinterpret_cast<struct sockaddr*>(&ss), &len);
    } while (cfd < 0 && errno == EINTR);
#endif

    if (cfd < 0) {
        res.os_err = errno;
        res.err = detail::map_posix_errno(res.os_err);
        res.has_error = true;
        return res;
    }
    if ((need_fcntl && !detail::set_fd_cloexec_and_nonblock(cfd, res.os_err)) ||
        !detail::set_socket_nosigpipe(cfd, res.os_err)) {
        res.err = detail::map_posix_errno(res.os_err);
        res.has_error = true;
        (void)::close(cfd);
        return res;
    }
    if (tcp_nodelay) {
        int32_t nd_err = 0;
        (void)set_nodelay(static_cast<int32_t>(cfd), true, nd_err);
    }
    if (out_peer != nullptr) {
        (void)detail::sockaddr_to_endpoint(ss, len, *out_peer);
    }
    res.fd = static_cast<int32_t>(cfd);
    return res;
}

cxx::Status SocketApi::connect_nonblock(int32_t fd, Endpoint peer,
                                        bool& out_in_progress,
                                        int32_t& out_os_err) noexcept {
    out_in_progress = false;
    struct sockaddr_storage ss{};
    socklen_t len = 0;
    if (!detail::endpoint_to_sockaddr(peer, ss, len)) {
        out_os_err = EINVAL;
        return cxx::Error::invalid_arg;
    }
    int rc = -1;
    do {
        rc = ::connect(fd, reinterpret_cast<const struct sockaddr*>(&ss), len);
    } while (rc < 0 && errno == EINTR);

    if (rc == 0) {
        out_os_err = 0;
        return cxx::Status::ok();
    }
    const int err = errno;
    out_os_err = err;
    if (err == EINPROGRESS || err == EALREADY || err == EAGAIN) {
        out_in_progress = true;
        return cxx::Status::ok();
    }
    return detail::map_posix_errno(err);
}

cxx::Status SocketApi::check_so_error(int32_t fd, int32_t& out_os_err) noexcept {
    int so_err = 0;
    socklen_t len = static_cast<socklen_t>(sizeof(so_err));
    if (::getsockopt(fd, SOL_SOCKET, SO_ERROR, &so_err, &len) < 0) {
        out_os_err = errno;
        return detail::map_posix_errno(out_os_err);
    }
    out_os_err = so_err;
    if (so_err != 0) {
        return detail::map_posix_errno(so_err);
    }
    return cxx::Status::ok();
}

cxx::Expected<std::size_t, cxx::Error> SocketApi::recv_nonblock(
    int32_t fd, void* buf, std::size_t len, int32_t& out_os_err) noexcept {
    if (len == 0u) {
        out_os_err = 0;
        return std::size_t{0u};
    }
    if (buf == nullptr) {
        out_os_err = EINVAL;
        return cxx::Error::invalid_arg;
    }
    ssize_t n = -1;
    do {
        n = ::recv(fd, buf, len, 0);
    } while (n < 0 && errno == EINTR);

    if (n >= 0) {
        out_os_err = 0;
        return static_cast<std::size_t>(n);
    }
    const int err = errno;
    out_os_err = err;
    return detail::map_posix_errno(err);
}

cxx::Expected<std::size_t, cxx::Error> SocketApi::send_nonblock(
    int32_t fd, const void* buf, std::size_t len, int32_t& out_os_err) noexcept {
    if (len == 0u) {
        out_os_err = 0;
        return std::size_t{0u};
    }
    if (buf == nullptr) {
        out_os_err = EINVAL;
        return cxx::Error::invalid_arg;
    }
    ssize_t n = -1;
    do {
        n = ::send(fd, buf, len, detail::kSendNoSignalFlags);
    } while (n < 0 && errno == EINTR);

    if (n >= 0) {
        out_os_err = 0;
        return static_cast<std::size_t>(n);
    }
    const int err = errno;
    out_os_err = err;
    return detail::map_posix_errno(err);
}

cxx::Expected<std::size_t, cxx::Error> SocketApi::writev_nonblock(
    int32_t fd, const IoVec* iovs, std::size_t iov_count, int32_t& out_os_err) noexcept {
    if (iov_count == 0u) {
        out_os_err = 0;
        return std::size_t{0u};
    }
    if (iovs == nullptr) {
        out_os_err = EINVAL;
        return cxx::Error::invalid_arg;
    }
    struct iovec native[kMaxIoVecs]{};
    int count = 0;
    std::size_t total = 0u;
    int max_count = static_cast<int>(kMaxIoVecs);
#if defined(IOV_MAX)
    if (max_count > IOV_MAX) {
        max_count = IOV_MAX;
    }
#endif
    for (std::size_t i = 0u; i < iov_count && count < max_count; ++i) {
        if (iovs[i].len == 0u) {
            continue;
        }
        if (iovs[i].base == nullptr) {
            out_os_err = EINVAL;
            return cxx::Error::invalid_arg;
        }
        native[count].iov_base = const_cast<void*>(iovs[i].base);
        native[count].iov_len = iovs[i].len;
        total += iovs[i].len;
        ++count;
    }
    if (count == 0 || total == 0u) {
        out_os_err = 0;
        return std::size_t{0u};
    }
    ssize_t n = -1;
#if defined(__linux__)
    struct msghdr msg{};
    msg.msg_iov = native;
    msg.msg_iovlen = static_cast<decltype(msg.msg_iovlen)>(count);
    do {
        n = ::sendmsg(fd, &msg, detail::kSendNoSignalFlags);
    } while (n < 0 && errno == EINTR);
#else
    do {
        n = ::writev(fd, native, count);
    } while (n < 0 && errno == EINTR);
#endif

    if (n >= 0) {
        out_os_err = 0;
        return static_cast<std::size_t>(n);
    }
    const int err = errno;
    out_os_err = err;
    return detail::map_posix_errno(err);
}

cxx::Status SocketApi::shutdown_write(int32_t fd, int32_t& out_os_err) noexcept {
    if (::shutdown(fd, SHUT_WR) < 0) {
        out_os_err = errno;
        return detail::map_posix_errno(out_os_err);
    }
    out_os_err = 0;
    return cxx::Status::ok();
}

cxx::Status SocketApi::close_raw(int32_t fd, int32_t& out_os_err) noexcept {
    if (fd < 0) {
        out_os_err = 0;
        return cxx::Status::ok();
    }
    int rc = ::close(fd);
    if (rc < 0) {
        out_os_err = errno;
        return detail::map_posix_errno(out_os_err);
    }
    out_os_err = 0;
    return cxx::Status::ok();
}

cxx::Expected<Endpoint, cxx::Error> SocketApi::local_endpoint(
    int32_t fd, int32_t& out_os_err) noexcept {
    struct sockaddr_storage ss{};
    socklen_t len = static_cast<socklen_t>(sizeof(ss));
    if (::getsockname(fd, reinterpret_cast<struct sockaddr*>(&ss), &len) < 0) {
        out_os_err = errno;
        return detail::map_posix_errno(out_os_err);
    }
    Endpoint ep{};
    if (!detail::sockaddr_to_endpoint(ss, len, ep)) {
        out_os_err = EAFNOSUPPORT;
        return cxx::Error::invalid_arg;
    }
    out_os_err = 0;
    return ep;
}

cxx::Expected<Endpoint, cxx::Error> SocketApi::peer_endpoint(
    int32_t fd, int32_t& out_os_err) noexcept {
    struct sockaddr_storage ss{};
    socklen_t len = static_cast<socklen_t>(sizeof(ss));
    if (::getpeername(fd, reinterpret_cast<struct sockaddr*>(&ss), &len) < 0) {
        out_os_err = errno;
        return detail::map_posix_errno(out_os_err);
    }
    Endpoint ep{};
    if (!detail::sockaddr_to_endpoint(ss, len, ep)) {
        out_os_err = EAFNOSUPPORT;
        return cxx::Error::invalid_arg;
    }
    out_os_err = 0;
    return ep;
}

bool SocketApi::has_cloexec(int32_t fd) noexcept {
    const int flags = ::fcntl(fd, F_GETFD, 0);
    return (flags >= 0) && ((flags & FD_CLOEXEC) != 0);
}

// ============================================================================
// Unix Domain Socket (AF_UNIX) SocketApi Implementation
// ============================================================================

bool SocketApi::supports_uds() noexcept {
    return true;
}

bool SocketApi::supports_uds_peer_creds() noexcept {
    return true;
}

bool SocketApi::supports_uds_fd_passing() noexcept {
    return true;
}

cxx::Expected<std::size_t, cxx::Error> SocketApi::send_uds_fds_nonblock(
    NativeSocket fd,
    const void* payload,
    std::size_t payload_len,
    const int* fds,
    std::size_t fd_count,
    int32_t& out_os_err) noexcept {
    out_os_err = 0;
    if (fd < 0 || payload == nullptr || payload_len == 0u || fd_count > kMaxScmRightsFds) {
        return cxx::Error::invalid_arg;
    }
    if (fd_count > 0u) {
        if (fds == nullptr) {
            return cxx::Error::invalid_arg;
        }
        for (std::size_t i = 0u; i < fd_count; ++i) {
            if (fds[i] < 0) {
                return cxx::Error::invalid_arg;
            }
        }
    }

    struct iovec iov{};
    iov.iov_base = const_cast<void*>(payload);
    iov.iov_len = payload_len;

    struct msghdr msg{};
    msg.msg_iov = &iov;
    msg.msg_iovlen = 1u;

    alignas(struct cmsghdr) unsigned char cmsg_buf[CMSG_SPACE(kMaxScmRightsFds * sizeof(int))]{};
    if (fd_count > 0u) {
        const std::size_t data_bytes = fd_count * sizeof(int);
        msg.msg_control = cmsg_buf;
        msg.msg_controllen = static_cast<decltype(msg.msg_controllen)>(CMSG_SPACE(data_bytes));
        struct cmsghdr* const cmsg = CMSG_FIRSTHDR(&msg);
        if (cmsg == nullptr) {
            return cxx::Error::internal;
        }
        cmsg->cmsg_level = SOL_SOCKET;
        cmsg->cmsg_type = SCM_RIGHTS;
        cmsg->cmsg_len = static_cast<decltype(cmsg->cmsg_len)>(CMSG_LEN(data_bytes));
        std::memcpy(CMSG_DATA(cmsg), fds, data_bytes);
    }

    int send_flags = 0;
#if defined(MSG_NOSIGNAL)
    send_flags |= MSG_NOSIGNAL;
#endif
    for (;;) {
        const ssize_t n = ::sendmsg(fd, &msg, send_flags);
        if (n >= 0) {
            return static_cast<std::size_t>(n);
        }
        const int err = errno;
        if (err == EINTR) {
            continue;
        }
        out_os_err = err;
        return detail::map_posix_errno(err);
    }
}

cxx::Expected<UdsFdsRecvResult, cxx::Error> SocketApi::recv_uds_fds_nonblock(
    NativeSocket fd,
    void* payload,
    std::size_t payload_cap,
    int* out_fds,
    std::size_t max_fds,
    int32_t& out_os_err) noexcept {
    out_os_err = 0;
    if (fd < 0 || payload == nullptr || payload_cap == 0u || max_fds > kMaxScmRightsFds ||
        (max_fds > 0u && out_fds == nullptr)) {
        return cxx::Error::invalid_arg;
    }

    struct iovec iov{};
    iov.iov_base = payload;
    iov.iov_len = payload_cap;

    alignas(struct cmsghdr) unsigned char cmsg_buf[CMSG_SPACE(kMaxScmRightsFds * sizeof(int))]{};
    struct msghdr msg{};
    msg.msg_iov = &iov;
    msg.msg_iovlen = 1u;
    msg.msg_control = cmsg_buf;
    msg.msg_controllen = sizeof(cmsg_buf);

    int recv_flags = 0;
#if defined(MSG_CMSG_CLOEXEC)
    recv_flags |= MSG_CMSG_CLOEXEC;
#endif

    ssize_t n = -1;
    for (;;) {
        n = ::recvmsg(fd, &msg, recv_flags);
        if (n >= 0) {
            break;
        }
        const int err = errno;
        if (err == EINTR) {
            continue;
        }
        out_os_err = err;
        return detail::map_posix_errno(err);
    }

    int collected[kMaxScmRightsFds]{};
    std::size_t total_fds = 0u;
    bool overflowed = (msg.msg_flags & MSG_CTRUNC) != 0;

    for (struct cmsghdr* cmsg = CMSG_FIRSTHDR(&msg); cmsg != nullptr; cmsg = CMSG_NXTHDR(&msg, cmsg)) {
        if (cmsg->cmsg_level != SOL_SOCKET || cmsg->cmsg_type != SCM_RIGHTS) {
            continue;
        }
        if (cmsg->cmsg_len < CMSG_LEN(0)) {
            continue;
        }
        const std::size_t data_bytes = static_cast<std::size_t>(cmsg->cmsg_len) - CMSG_LEN(0);
        const std::size_t count = data_bytes / sizeof(int);
        const unsigned char* const data_ptr = CMSG_DATA(cmsg);
        for (std::size_t i = 0u; i < count; ++i) {
            int rfd = -1;
            std::memcpy(&rfd, data_ptr + i * sizeof(int), sizeof(int));
            if (total_fds < kMaxScmRightsFds) {
                collected[total_fds++] = rfd;
            } else {
                overflowed = true;
                if (rfd >= 0) {
                    (void)::close(rfd);
                }
            }
        }
    }

    auto close_all_collected = [&]() noexcept {
        for (std::size_t i = 0u; i < total_fds; ++i) {
            if (collected[i] >= 0) {
                (void)::close(collected[i]);
            }
        }
    };

    if (overflowed || total_fds > max_fds) {
        close_all_collected();
        return cxx::Error::over_budget;
    }

#if !defined(MSG_CMSG_CLOEXEC)
    for (std::size_t i = 0u; i < total_fds; ++i) {
        if (collected[i] >= 0) {
            const int fflags = ::fcntl(collected[i], F_GETFD, 0);
            if (fflags < 0 || ::fcntl(collected[i], F_SETFD, fflags | FD_CLOEXEC) < 0) {
                out_os_err = errno;
                close_all_collected();
                return detail::map_posix_errno(out_os_err);
            }
        }
    }
#endif

    for (std::size_t i = 0u; i < total_fds; ++i) {
        out_fds[i] = collected[i];
    }

    UdsFdsRecvResult res{};
    res.bytes_read = static_cast<std::size_t>(n);
    res.fds_received = total_fds;
    res.fds_truncated = false;
    return res;
}

SocketResult SocketApi::create_uds_stream() noexcept {
    SocketResult res{};
#if defined(__linux__) && defined(SOCK_NONBLOCK) && defined(SOCK_CLOEXEC)
    const int fd = ::socket(AF_UNIX, SOCK_STREAM | SOCK_NONBLOCK | SOCK_CLOEXEC, 0);
    const bool need_fcntl = false;
#else
    const int fd = ::socket(AF_UNIX, SOCK_STREAM, 0);
    const bool need_fcntl = true;
#endif
    if (fd < 0) {
        res.os_err = errno;
        res.err = detail::map_posix_errno(res.os_err);
        res.has_error = true;
        return res;
    }
    if ((need_fcntl && !detail::set_fd_cloexec_and_nonblock(fd, res.os_err)) ||
        !detail::set_socket_nosigpipe(fd, res.os_err)) {
        res.err = detail::map_posix_errno(res.os_err);
        res.has_error = true;
        (void)::close(fd);
        return res;
    }
    res.fd = static_cast<int32_t>(fd);
    return res;
}

namespace {

struct ScopedDirFd {
    int fd = -1;
    explicit ScopedDirFd(int f = -1) noexcept : fd(f) {}
    ScopedDirFd(const ScopedDirFd&) = delete;
    ScopedDirFd& operator=(const ScopedDirFd&) = delete;
    ~ScopedDirFd() noexcept {
        if (fd >= 0) {
            (void)::close(fd);
        }
    }
};

bool open_uds_parent_dir(const UnixAddress& addr,
                         int& out_dirfd,
                         const char*& out_base,
                         int32_t& out_os_err) noexcept {
    out_dirfd = -1;
    out_base = nullptr;
    if (!addr.valid() || std::memchr(addr.path, '\0', addr.len) != nullptr) {
        out_os_err = EINVAL;
        return false;
    }
    const char* const slash = std::strrchr(addr.path, '/');
    char dir_buf[kMaxUnixPathLen + 1u]{};
    const char* dir_ptr = nullptr;
    const char* base = nullptr;
    if (slash == nullptr) {
        dir_ptr = ".";
        base = addr.path;
    } else if (slash == addr.path) {
        dir_ptr = "/";
        base = slash + 1;
    } else {
        const std::size_t dir_len = static_cast<std::size_t>(slash - addr.path);
        std::memcpy(dir_buf, addr.path, dir_len);
        dir_buf[dir_len] = '\0';
        dir_ptr = dir_buf;
        base = slash + 1;
    }
    if (base[0] == '\0' || std::strcmp(base, ".") == 0 || std::strcmp(base, "..") == 0) {
        out_os_err = EINVAL;
        return false;
    }
    int dfd = -1;
    do {
        dfd = ::open(dir_ptr, O_RDONLY | O_DIRECTORY | O_CLOEXEC);
    } while (dfd < 0 && errno == EINTR);
    if (dfd < 0) {
        out_os_err = errno;
        return false;
    }
    out_dirfd = dfd;
    out_base = base;
    out_os_err = 0;
    return true;
}

} // namespace

cxx::Status SocketApi::bind_and_listen_uds(int32_t fd,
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

    struct sockaddr_un sun{};
    socklen_t slen = 0;
    if (!detail::unix_address_to_sockaddr(addr, sun, slen)) {
        out_os_err = EINVAL;
        return cxx::Error::invalid_arg;
    }

    int raw_dirfd = -1;
    const char* base = nullptr;
    if (!open_uds_parent_dir(addr, raw_dirfd, base, out_os_err)) {
        return detail::map_posix_errno(out_os_err);
    }
    ScopedDirFd dirfd(raw_dirfd);

    // Use fstatat(..., AT_SYMLINK_NOFOLLOW) anchored on parent dirfd so symlinks
    // and directory swaps are never followed or mis-unlinked!
    struct stat st{};
    if (::fstatat(dirfd.fd, base, &st, AT_SYMLINK_NOFOLLOW) == 0) {
        if (!S_ISSOCK(st.st_mode)) {
            out_os_err = ENOTSOCK;
            return cxx::Error::invalid_arg;
        }
        if (opts.bind_mode == UdsBindMode::fail_if_exists) {
            out_os_err = EADDRINUSE;
            return cxx::Error::busy;
        }
        if (opts.bind_mode == UdsBindMode::unlink_stale) {
            const dev_t stale_dev = st.st_dev;
            const ino_t stale_ino = st.st_ino;
#if defined(__linux__) && defined(SOCK_NONBLOCK) && defined(SOCK_CLOEXEC)
            const int probe_fd = ::socket(AF_UNIX, SOCK_STREAM | SOCK_NONBLOCK | SOCK_CLOEXEC, 0);
            const bool need_probe_fcntl = false;
#else
            const int probe_fd = ::socket(AF_UNIX, SOCK_STREAM, 0);
            const bool need_probe_fcntl = true;
#endif
            if (probe_fd < 0) {
                out_os_err = errno;
                return detail::map_posix_errno(out_os_err);
            }
            int32_t p_err = 0;
            if (need_probe_fcntl && !detail::set_fd_cloexec_and_nonblock(probe_fd, p_err)) {
                (void)::close(probe_fd);
                out_os_err = p_err;
                return detail::map_posix_errno(out_os_err);
            }
            int rc = -1;
            do {
                rc = ::connect(probe_fd, reinterpret_cast<const struct sockaddr*>(&sun), slen);
            } while (rc < 0 && errno == EINTR);
            const int cerr = (rc == 0) ? 0 : errno;
            (void)::close(probe_fd);

            if (rc == 0 || cerr == EINPROGRESS || cerr == EAGAIN || cerr == EALREADY) {
                out_os_err = EADDRINUSE;
                return cxx::Error::busy;
            }
            if (cerr != ECONNREFUSED) {
                out_os_err = cerr;
                return detail::map_posix_errno(out_os_err);
            }

            // Re-verify (st_dev, st_ino) & S_ISSOCK via dirfd before unlinkat to prevent TOCTOU mis-deletion.
            struct stat st2{};
            if (::fstatat(dirfd.fd, base, &st2, AT_SYMLINK_NOFOLLOW) == 0) {
                if (!S_ISSOCK(st2.st_mode)) {
                    out_os_err = ENOTSOCK;
                    return cxx::Error::invalid_arg;
                }
                if (st2.st_dev != stale_dev || st2.st_ino != stale_ino) {
                    out_os_err = EADDRINUSE;
                    return cxx::Error::busy;
                }
                if (::unlinkat(dirfd.fd, base, 0) < 0 && errno != ENOENT) {
                    out_os_err = errno;
                    return detail::map_posix_errno(out_os_err);
                }
            } else if (errno != ENOENT) {
                out_os_err = errno;
                return detail::map_posix_errno(out_os_err);
            }
        } else if (opts.bind_mode == UdsBindMode::unlink_always) {
            if (::unlinkat(dirfd.fd, base, 0) < 0 && errno != ENOENT) {
                out_os_err = errno;
                return detail::map_posix_errno(out_os_err);
            }
        } else {
            out_os_err = EINVAL;
            return cxx::Error::invalid_arg;
        }
    } else if (errno != ENOENT) {
        out_os_err = errno;
        return detail::map_posix_errno(out_os_err);
    }

    if (::bind(fd, reinterpret_cast<const struct sockaddr*>(&sun), slen) < 0) {
        out_os_err = errno;
        return detail::map_posix_errno(out_os_err);
    }

    uint64_t bound_dev = 0u;
    uint64_t bound_ino = 0u;
    bool has_bound_id = false;
    struct stat bound_st{};
    if (::fstatat(dirfd.fd, base, &bound_st, AT_SYMLINK_NOFOLLOW) == 0 &&
        S_ISSOCK(bound_st.st_mode)) {
        bound_dev = static_cast<uint64_t>(bound_st.st_dev);
        bound_ino = static_cast<uint64_t>(bound_st.st_ino);
        has_bound_id = true;
    }

    const int backlog = (opts.backlog > 0) ? static_cast<int>(opts.backlog) : 128;
    if (::listen(fd, backlog) < 0) {
        const int lerr = errno;
        if (has_bound_id) {
            struct stat cur_st{};
            if (::fstatat(dirfd.fd, base, &cur_st, AT_SYMLINK_NOFOLLOW) == 0 &&
                S_ISSOCK(cur_st.st_mode) &&
                static_cast<uint64_t>(cur_st.st_dev) == bound_dev &&
                static_cast<uint64_t>(cur_st.st_ino) == bound_ino) {
                (void)::unlinkat(dirfd.fd, base, 0);
            }
        }
        out_os_err = lerr;
        return detail::map_posix_errno(out_os_err);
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
}

SocketResult SocketApi::accept_uds_nonblock(int32_t listen_fd, UnixAddress* out_peer) noexcept {
    SocketResult res{};
    struct sockaddr_un sun{};
    socklen_t len = static_cast<socklen_t>(sizeof(sun));
    int cfd = -1;
#if defined(__linux__) && defined(SOCK_NONBLOCK) && defined(SOCK_CLOEXEC)
    const bool need_fcntl = false;
    do {
        cfd = ::accept4(listen_fd, reinterpret_cast<struct sockaddr*>(&sun), &len,
                        SOCK_NONBLOCK | SOCK_CLOEXEC);
    } while (cfd < 0 && errno == EINTR);
#else
    const bool need_fcntl = true;
    do {
        cfd = ::accept(listen_fd, reinterpret_cast<struct sockaddr*>(&sun), &len);
    } while (cfd < 0 && errno == EINTR);
#endif

    if (cfd < 0) {
        res.os_err = errno;
        res.err = detail::map_posix_errno(res.os_err);
        res.has_error = true;
        return res;
    }
    // Explicitly skip TCP_NODELAY on AF_UNIX sockets.
    if ((need_fcntl && !detail::set_fd_cloexec_and_nonblock(cfd, res.os_err)) ||
        !detail::set_socket_nosigpipe(cfd, res.os_err)) {
        res.err = detail::map_posix_errno(res.os_err);
        res.has_error = true;
        (void)::close(cfd);
        return res;
    }
    if (out_peer != nullptr) {
        (void)detail::sockaddr_to_unix_address(sun, len, *out_peer);
    }
    res.fd = static_cast<int32_t>(cfd);
    return res;
}

cxx::Status SocketApi::connect_uds_nonblock(int32_t fd,
                                            const UnixAddress& peer,
                                            bool& out_in_progress,
                                            int32_t& out_os_err) noexcept {
    out_in_progress = false;
    struct sockaddr_un sun{};
    socklen_t slen = 0;
    if (!detail::unix_address_to_sockaddr(peer, sun, slen)) {
        out_os_err = EINVAL;
        return cxx::Error::invalid_arg;
    }
    int rc = -1;
    do {
        rc = ::connect(fd, reinterpret_cast<const struct sockaddr*>(&sun), slen);
    } while (rc < 0 && errno == EINTR);

    if (rc == 0) {
        out_os_err = 0;
        return cxx::Status::ok();
    }
    const int err = errno;
    out_os_err = err;
    if (err == EINPROGRESS || err == EALREADY || err == EAGAIN) {
        out_in_progress = true;
        return cxx::Status::ok();
    }
    return detail::map_posix_errno(err);
}

cxx::Status SocketApi::unlink_uds_path(const UnixAddress& addr, int32_t& out_os_err) noexcept {
    int raw_dirfd = -1;
    const char* base = nullptr;
    if (!open_uds_parent_dir(addr, raw_dirfd, base, out_os_err)) {
        if (out_os_err == ENOENT) {
            out_os_err = 0;
            return cxx::Status::ok();
        }
        return detail::map_posix_errno(out_os_err);
    }
    ScopedDirFd dirfd(raw_dirfd);

    struct stat st{};
    if (::fstatat(dirfd.fd, base, &st, AT_SYMLINK_NOFOLLOW) < 0) {
        if (errno == ENOENT) {
            out_os_err = 0;
            return cxx::Status::ok();
        }
        out_os_err = errno;
        return detail::map_posix_errno(out_os_err);
    }
    if (!S_ISSOCK(st.st_mode)) {
        out_os_err = ENOTSOCK;
        return cxx::Error::invalid_arg;
    }
    if (::unlinkat(dirfd.fd, base, 0) < 0 && errno != ENOENT) {
        out_os_err = errno;
        return detail::map_posix_errno(out_os_err);
    }
    out_os_err = 0;
    return cxx::Status::ok();
}

cxx::Status SocketApi::unlink_uds_path_if_same_inode(const UnixAddress& addr,
                                                     uint64_t expected_dev,
                                                     uint64_t expected_ino,
                                                     int32_t& out_os_err) noexcept {
    int raw_dirfd = -1;
    const char* base = nullptr;
    if (!open_uds_parent_dir(addr, raw_dirfd, base, out_os_err)) {
        if (out_os_err == ENOENT) {
            out_os_err = 0;
            return cxx::Status::ok();
        }
        return detail::map_posix_errno(out_os_err);
    }
    ScopedDirFd dirfd(raw_dirfd);

    struct stat st{};
    if (::fstatat(dirfd.fd, base, &st, AT_SYMLINK_NOFOLLOW) < 0) {
        if (errno == ENOENT) {
            out_os_err = 0;
            return cxx::Status::ok();
        }
        out_os_err = errno;
        return detail::map_posix_errno(out_os_err);
    }
    if (!S_ISSOCK(st.st_mode)) {
        out_os_err = ENOTSOCK;
        return cxx::Error::invalid_arg;
    }
    if (static_cast<uint64_t>(st.st_dev) != expected_dev ||
        static_cast<uint64_t>(st.st_ino) != expected_ino) {
        out_os_err = EEXIST;
        return cxx::Error::busy;
    }
    if (::unlinkat(dirfd.fd, base, 0) < 0 && errno != ENOENT) {
        out_os_err = errno;
        return detail::map_posix_errno(out_os_err);
    }
    out_os_err = 0;
    return cxx::Status::ok();
}

cxx::Expected<UnixAddress, cxx::Error> SocketApi::local_uds_address(
    int32_t fd, int32_t& out_os_err) noexcept {
    struct sockaddr_un sun{};
    socklen_t len = static_cast<socklen_t>(sizeof(sun));
    if (::getsockname(fd, reinterpret_cast<struct sockaddr*>(&sun), &len) < 0) {
        out_os_err = errno;
        return detail::map_posix_errno(out_os_err);
    }
    UnixAddress out{};
    if (!detail::sockaddr_to_unix_address(sun, len, out)) {
        out_os_err = EAFNOSUPPORT;
        return cxx::Error::invalid_arg;
    }
    out_os_err = 0;
    return out;
}

cxx::Expected<UnixAddress, cxx::Error> SocketApi::peer_uds_address(
    int32_t fd, int32_t& out_os_err) noexcept {
    struct sockaddr_un sun{};
    socklen_t len = static_cast<socklen_t>(sizeof(sun));
    if (::getpeername(fd, reinterpret_cast<struct sockaddr*>(&sun), &len) < 0) {
        out_os_err = errno;
        return detail::map_posix_errno(out_os_err);
    }
    UnixAddress out{};
    if (!detail::sockaddr_to_unix_address(sun, len, out)) {
        out_os_err = EAFNOSUPPORT;
        return cxx::Error::invalid_arg;
    }
    out_os_err = 0;
    return out;
}

cxx::Expected<UnixPeerCreds, cxx::Error> SocketApi::peer_uds_creds(
    int32_t fd, int32_t& out_os_err) noexcept {
    UnixPeerCreds creds{};
#if defined(__linux__)
    struct ucred cred{};
    socklen_t len = static_cast<socklen_t>(sizeof(cred));
    if (::getsockopt(fd, SOL_SOCKET, SO_PEERCRED, &cred, &len) < 0) {
        out_os_err = errno;
        return detail::map_posix_errno(out_os_err);
    }
    creds.euid = static_cast<uint32_t>(cred.uid);
    creds.egid = static_cast<uint32_t>(cred.gid);
    creds.pid = static_cast<int32_t>(cred.pid);
    out_os_err = 0;
    return creds;
#else
    uid_t euid = 0;
    gid_t egid = 0;
    if (::getpeereid(fd, &euid, &egid) < 0) {
        out_os_err = errno;
        return detail::map_posix_errno(out_os_err);
    }
    creds.euid = static_cast<uint32_t>(euid);
    creds.egid = static_cast<uint32_t>(egid);
    creds.pid = -1;
#if defined(SOL_LOCAL) && defined(LOCAL_PEERPID)
    pid_t pid = -1;
    socklen_t plen = static_cast<socklen_t>(sizeof(pid));
    if (::getsockopt(fd, SOL_LOCAL, LOCAL_PEERPID, &pid, &plen) == 0) {
        creds.pid = static_cast<int32_t>(pid);
    }
#endif
    out_os_err = 0;
    return creds;
#endif
}

// ============================================================================
// UDP (SOCK_DGRAM) SocketApi Implementation
// ============================================================================

SocketResult SocketApi::create_udp(uint8_t family) noexcept {
    SocketResult res{};
    const int af = (family == 4u) ? AF_INET : (family == 6u ? AF_INET6 : -1);
    if (af < 0) {
        res.has_error = true;
        res.err = cxx::Error::invalid_arg;
        return res;
    }
#if defined(__linux__) && defined(SOCK_NONBLOCK) && defined(SOCK_CLOEXEC)
    const int fd = ::socket(af, SOCK_DGRAM | SOCK_NONBLOCK | SOCK_CLOEXEC, 0);
    const bool need_fcntl = false;
#else
    const int fd = ::socket(af, SOCK_DGRAM, 0);
    const bool need_fcntl = true;
#endif
    if (fd < 0) {
        res.os_err = errno;
        res.err = detail::map_posix_errno(res.os_err);
        res.has_error = true;
        return res;
    }
    if ((need_fcntl && !detail::set_fd_cloexec_and_nonblock(fd, res.os_err)) ||
        !detail::set_socket_nosigpipe(fd, res.os_err)) {
        res.err = detail::map_posix_errno(res.os_err);
        res.has_error = true;
        (void)::close(fd);
        return res;
    }
    res.fd = static_cast<int32_t>(fd);
    return res;
}

cxx::Status SocketApi::bind_udp(int32_t fd,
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
        const int v6only = opts.ipv6_only ? 1 : 0;
        if (::setsockopt(fd, IPPROTO_IPV6, IPV6_V6ONLY, &v6only, sizeof(v6only)) < 0) {
            out_os_err = errno;
            return detail::map_posix_errno(out_os_err);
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
    if (opts.gso_segment_size > 0u) {
        const cxx::Status st = set_udp_gso_segment_size(fd, opts.gso_segment_size, out_os_err);
        if (!st) {
            return st;
        }
    }
    if (opts.gro_max_coalesced_size > 0u) {
        const cxx::Status st = set_udp_gro_max_coalesced(fd, opts.gro_max_coalesced_size, out_os_err);
        if (!st) {
            return st;
        }
    }
    struct sockaddr_storage ss{};
    socklen_t len = 0;
    if (!detail::endpoint_to_sockaddr(local, ss, len)) {
        out_os_err = EINVAL;
        return cxx::Error::invalid_arg;
    }
    if (::bind(fd, reinterpret_cast<const struct sockaddr*>(&ss), len) < 0) {
        out_os_err = errno;
        return detail::map_posix_errno(out_os_err);
    }
    out_os_err = 0;
    return cxx::Status::ok();
}

cxx::Expected<std::size_t, cxx::Error> SocketApi::recvfrom_nonblock(
    int32_t fd, void* buf, std::size_t len,
    SocketAddr& out_peer, bool& out_truncated, int32_t& out_os_err) noexcept {
    out_peer = SocketAddr{};
    out_truncated = false;
    if (buf == nullptr && len != 0u) {
        out_os_err = EINVAL;
        return cxx::Error::invalid_arg;
    }

    uint8_t dummy = 0u;
    struct sockaddr_storage ss{};
    struct iovec iov{};
    iov.iov_base = (len != 0u) ? buf : static_cast<void*>(&dummy);
    iov.iov_len = len;

    struct msghdr msg{};
    msg.msg_name = &ss;
    msg.msg_namelen = static_cast<socklen_t>(sizeof(ss));
    msg.msg_iov = &iov;
    msg.msg_iovlen = 1;

    ssize_t n = -1;
    do {
        n = ::recvmsg(fd, &msg, 0);
    } while (n < 0 && errno == EINTR);

    if (n >= 0) {
        out_os_err = 0;
        out_truncated = (msg.msg_flags & MSG_TRUNC) != 0;
        (void)detail::sockaddr_to_endpoint(ss, msg.msg_namelen, out_peer);
        // 0-byte datagram is valid (NOT EOF!).
        return static_cast<std::size_t>(n);
    }
    const int err = errno;
    out_os_err = err;
    return detail::map_posix_errno(err);
}

cxx::Expected<std::size_t, cxx::Error> SocketApi::sendto_nonblock(
    int32_t fd, const void* buf, std::size_t len,
    SocketAddr peer, int32_t& out_os_err) noexcept {
    if (buf == nullptr && len != 0u) {
        out_os_err = EINVAL;
        return cxx::Error::invalid_arg;
    }
    struct sockaddr_storage ss{};
    socklen_t slen = 0;
    if (!detail::endpoint_to_sockaddr(peer, ss, slen)) {
        out_os_err = EINVAL;
        return cxx::Error::invalid_arg;
    }
    static constexpr uint8_t kZeroDummy = 0u;
    const void* const send_ptr = (len != 0u) ? buf : static_cast<const void*>(&kZeroDummy);
    ssize_t n = -1;
    do {
        n = ::sendto(fd, send_ptr, len, detail::kSendNoSignalFlags,
                     reinterpret_cast<const struct sockaddr*>(&ss), slen);
    } while (n < 0 && errno == EINTR);

    if (n >= 0) {
        out_os_err = 0;
        return static_cast<std::size_t>(n);
    }
    const int err = errno;
    out_os_err = err;
    return detail::map_posix_errno(err);
}

cxx::Status SocketApi::connect_udp(int32_t fd, SocketAddr peer, int32_t& out_os_err) noexcept {
    struct sockaddr_storage ss{};
    socklen_t slen = 0;
    if (!detail::endpoint_to_sockaddr(peer, ss, slen)) {
        out_os_err = EINVAL;
        return cxx::Error::invalid_arg;
    }
    int rc = -1;
    do {
        rc = ::connect(fd, reinterpret_cast<const struct sockaddr*>(&ss), slen);
    } while (rc < 0 && errno == EINTR);
    if (rc == 0) {
        out_os_err = 0;
        return cxx::Status::ok();
    }
    out_os_err = errno;
    return detail::map_posix_errno(out_os_err);
}

cxx::Expected<std::size_t, cxx::Error> SocketApi::recvmmsg_nonblock(
    int32_t fd, UdpBatchPacket* pkts, std::size_t max_pkts, int32_t& out_os_err) noexcept {
    out_os_err = 0;
    if (max_pkts == 0u) {
        return std::size_t{0u};
    }
    if (pkts == nullptr) {
        out_os_err = EINVAL;
        return cxx::Error::invalid_arg;
    }
    const std::size_t batch = (max_pkts > kMaxUdpBatch) ? kMaxUdpBatch : max_pkts;
#if defined(__linux__)
    struct mmsghdr msgs[kMaxUdpBatch]{};
    struct iovec iovs[kMaxUdpBatch]{};
    struct sockaddr_storage addrs[kMaxUdpBatch]{};
    uint8_t dummy = 0u;
    for (std::size_t i = 0u; i < batch; ++i) {
        if (pkts[i].data == nullptr && pkts[i].len > 0u) {
            out_os_err = EINVAL;
            return cxx::Error::invalid_arg;
        }
        iovs[i].iov_base = (pkts[i].len > 0u) ? static_cast<void*>(pkts[i].data) : static_cast<void*>(&dummy);
        iovs[i].iov_len = pkts[i].len;
        msgs[i].msg_hdr.msg_name = &addrs[i];
        msgs[i].msg_hdr.msg_namelen = static_cast<socklen_t>(sizeof(addrs[i]));
        msgs[i].msg_hdr.msg_iov = &iovs[i];
        msgs[i].msg_hdr.msg_iovlen = 1u;
    }
    int n = -1;
    do {
        n = ::recvmmsg(fd, msgs, static_cast<unsigned int>(batch), MSG_DONTWAIT, nullptr);
    } while (n < 0 && errno == EINTR);
    if (n < 0) {
        out_os_err = errno;
        return detail::map_posix_errno(out_os_err);
    }
    const std::size_t count = static_cast<std::size_t>(n);
    for (std::size_t i = 0u; i < count; ++i) {
        pkts[i].len = static_cast<std::size_t>(msgs[i].msg_len);
        pkts[i].truncated = (msgs[i].msg_hdr.msg_flags & MSG_TRUNC) != 0;
        pkts[i].peer = SocketAddr{};
        (void)detail::sockaddr_to_endpoint(addrs[i], msgs[i].msg_hdr.msg_namelen, pkts[i].peer);
    }
    return count;
#else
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
#endif
}

cxx::Expected<std::size_t, cxx::Error> SocketApi::sendmmsg_nonblock(
    int32_t fd, const UdpBatchPacket* pkts, std::size_t pkt_count, int32_t& out_os_err) noexcept {
    out_os_err = 0;
    if (pkt_count == 0u) {
        return std::size_t{0u};
    }
    if (pkts == nullptr) {
        out_os_err = EINVAL;
        return cxx::Error::invalid_arg;
    }
    const std::size_t batch = (pkt_count > kMaxUdpBatch) ? kMaxUdpBatch : pkt_count;
#if defined(__linux__)
    struct mmsghdr msgs[kMaxUdpBatch]{};
    struct iovec iovs[kMaxUdpBatch]{};
    struct sockaddr_storage addrs[kMaxUdpBatch]{};
    static constexpr uint8_t kZeroDummy = 0u;
    for (std::size_t i = 0u; i < batch; ++i) {
        if (pkts[i].data == nullptr && pkts[i].len > 0u) {
            out_os_err = EINVAL;
            return cxx::Error::invalid_arg;
        }
        iovs[i].iov_base = (pkts[i].len > 0u)
                               ? const_cast<void*>(static_cast<const void*>(pkts[i].data))
                               : const_cast<void*>(static_cast<const void*>(&kZeroDummy));
        iovs[i].iov_len = pkts[i].len;
        if (pkts[i].peer.valid()) {
            socklen_t slen = 0;
            if (!detail::endpoint_to_sockaddr(pkts[i].peer, addrs[i], slen)) {
                out_os_err = EINVAL;
                return cxx::Error::invalid_arg;
            }
            msgs[i].msg_hdr.msg_name = &addrs[i];
            msgs[i].msg_hdr.msg_namelen = slen;
        } else {
            msgs[i].msg_hdr.msg_name = nullptr;
            msgs[i].msg_hdr.msg_namelen = 0u;
        }
        msgs[i].msg_hdr.msg_iov = &iovs[i];
        msgs[i].msg_hdr.msg_iovlen = 1u;
    }
    int n = -1;
    do {
        n = ::sendmmsg(fd, msgs, static_cast<unsigned int>(batch), detail::kSendNoSignalFlags);
    } while (n < 0 && errno == EINTR);
    if (n < 0) {
        out_os_err = errno;
        return detail::map_posix_errno(out_os_err);
    }
    return static_cast<std::size_t>(n);
#else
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
#endif
}

#if defined(__linux__)
namespace {
pthread_once_t        g_linux_udp_gso_gro_once = PTHREAD_ONCE_INIT;
UdpGsoGroCapabilities g_linux_udp_gso_gro_caps{};

void probe_linux_udp_gso_gro() noexcept {
    UdpGsoGroCapabilities caps{};
    const int s = ::socket(AF_INET, SOCK_DGRAM | SOCK_NONBLOCK | SOCK_CLOEXEC, IPPROTO_UDP);
    if (s < 0) {
        g_linux_udp_gso_gro_caps = caps;
        return;
    }
    const int seg = 1200;
    if (::setsockopt(s, SOL_UDP, UDP_SEGMENT, &seg, sizeof(seg)) == 0) {
        caps.has_gso = true;
        caps.max_gso_segments = 64u;
    }
    const int gro = 1;
    if (::setsockopt(s, SOL_UDP, UDP_GRO, &gro, sizeof(gro)) == 0) {
        caps.has_gro = true;
        caps.max_gro_bytes = 65536u;
    }
    (void)::close(s);
    g_linux_udp_gso_gro_caps = caps;
}
} // namespace
#endif

UdpGsoGroCapabilities SocketApi::udp_gso_gro_capabilities() noexcept {
#if defined(__linux__)
    (void)::pthread_once(&g_linux_udp_gso_gro_once, &probe_linux_udp_gso_gro);
    return g_linux_udp_gso_gro_caps;
#else
    return UdpGsoGroCapabilities{};
#endif
}

cxx::Status SocketApi::set_udp_gso_segment_size(
    int32_t fd, uint32_t seg_bytes, int32_t& out_os_err) noexcept {
    if (fd < 0 || seg_bytes > 65507u) {
        out_os_err = EINVAL;
        return cxx::Error::invalid_arg;
    }
#if defined(__linux__)
    const int val = static_cast<int>(seg_bytes);
    if (::setsockopt(fd, SOL_UDP, UDP_SEGMENT, &val, sizeof(val)) < 0) {
        out_os_err = errno;
        return detail::map_posix_errno(out_os_err);
    }
    out_os_err = 0;
    return cxx::Status::ok();
#else
    out_os_err = ENOPROTOOPT;
    return cxx::Error::invalid_arg;
#endif
}

cxx::Status SocketApi::set_udp_gro_max_coalesced(
    int32_t fd, uint32_t max_bytes, int32_t& out_os_err) noexcept {
    if (fd < 0) {
        out_os_err = EINVAL;
        return cxx::Error::invalid_arg;
    }
#if defined(__linux__)
    const int val = (max_bytes > 0u) ? 1 : 0;
    if (::setsockopt(fd, SOL_UDP, UDP_GRO, &val, sizeof(val)) < 0) {
        out_os_err = errno;
        return detail::map_posix_errno(out_os_err);
    }
    out_os_err = 0;
    return cxx::Status::ok();
#else
    (void)max_bytes;
    out_os_err = ENOPROTOOPT;
    return cxx::Error::invalid_arg;
#endif
}

cxx::Expected<std::size_t, cxx::Error> SocketApi::send_udp_gso_nonblock(
    int32_t fd, const void* data, std::size_t len, uint32_t segment_size,
    SocketAddr peer, int32_t& out_os_err) noexcept {
    out_os_err = 0;
    if (fd < 0 || !peer.valid() || (data == nullptr && len > 0u) ||
        segment_size == 0u || segment_size > 65507u) {
        out_os_err = EINVAL;
        return cxx::Error::invalid_arg;
    }
    if (len == 0u || len <= static_cast<std::size_t>(segment_size)) {
        return sendto_nonblock(fd, data, len, peer, out_os_err);
    }

#if defined(__linux__)
    const UdpGsoGroCapabilities caps = udp_gso_gro_capabilities();
    if (caps.has_gso) {
        struct sockaddr_storage ss{};
        socklen_t slen = 0;
        if (!detail::endpoint_to_sockaddr(peer, ss, slen)) {
            out_os_err = EINVAL;
            return cxx::Error::invalid_arg;
        }
        constexpr std::size_t kMaxUdpGsoPayload = 65507u;
        const std::size_t max_segs = (caps.max_gso_segments > 0u) ? caps.max_gso_segments : 64u;
        std::size_t max_chunk = static_cast<std::size_t>(segment_size) * max_segs;
        if (max_chunk > kMaxUdpGsoPayload) {
            max_chunk = kMaxUdpGsoPayload;
        }
        std::size_t send_len = len;
        if (send_len > max_chunk) {
            const std::size_t aligned = max_chunk - (max_chunk % static_cast<std::size_t>(segment_size));
            send_len = (aligned > 0u) ? aligned : static_cast<std::size_t>(segment_size);
        }

        struct iovec iov{};
        iov.iov_base = const_cast<void*>(data);
        iov.iov_len = send_len;

        alignas(struct cmsghdr) char cbuf[CMSG_SPACE(sizeof(uint16_t))]{};
        struct msghdr msg{};
        msg.msg_name = &ss;
        msg.msg_namelen = slen;
        msg.msg_iov = &iov;
        msg.msg_iovlen = 1u;
        msg.msg_control = cbuf;
        msg.msg_controllen = sizeof(cbuf);

        struct cmsghdr* const cmsg = CMSG_FIRSTHDR(&msg);
        if (cmsg != nullptr) {
            cmsg->cmsg_level = SOL_UDP;
            cmsg->cmsg_type = UDP_SEGMENT;
            cmsg->cmsg_len = CMSG_LEN(sizeof(uint16_t));
            const uint16_t seg_u16 = static_cast<uint16_t>(segment_size);
            std::memcpy(CMSG_DATA(cmsg), &seg_u16, sizeof(seg_u16));
        }

        ssize_t n = -1;
        do {
            n = ::sendmsg(fd, &msg, detail::kSendNoSignalFlags);
        } while (n < 0 && errno == EINTR);
        if (n >= 0) {
            out_os_err = 0;
            return static_cast<std::size_t>(n);
        }
        const int err = errno;
        if (err != EIO && err != EINVAL && err != ENOPROTOOPT && err != EOPNOTSUPP) {
            out_os_err = err;
            return detail::map_posix_errno(err);
        }
        // Seamless fallback to sliced sendto_nonblock when NIC/driver rejects UDP_SEGMENT.
    }
#endif

    const auto* const base = static_cast<const uint8_t*>(data);
    std::size_t total_sent = 0u;
    while (total_sent < len) {
        const std::size_t rem = len - total_sent;
        const std::size_t chunk =
            (rem > static_cast<std::size_t>(segment_size))
                ? static_cast<std::size_t>(segment_size)
                : rem;
        int32_t seg_err = 0;
        auto sr = sendto_nonblock(fd, base + total_sent, chunk, peer, seg_err);
        if (!sr.has_value()) {
            if (total_sent > 0u && sr.error() == cxx::Error::busy) {
                out_os_err = 0;
                return total_sent;
            }
            out_os_err = seg_err;
            return sr.error();
        }
        total_sent += *sr;
        if (*sr < chunk) {
            break;
        }
    }
    out_os_err = 0;
    return total_sent;
}

cxx::Expected<std::size_t, cxx::Error> SocketApi::recv_udp_gro_nonblock(
    int32_t fd, void* buf, std::size_t cap, SocketAddr& out_peer,
    uint32_t& out_segment_size, bool& out_truncated, int32_t& out_os_err) noexcept {
    out_peer = SocketAddr{};
    out_segment_size = 0u;
    out_truncated = false;
    out_os_err = 0;
    if (fd < 0 || (buf == nullptr && cap > 0u)) {
        out_os_err = EINVAL;
        return cxx::Error::invalid_arg;
    }

#if defined(__linux__)
    if (udp_gso_gro_capabilities().has_gro) {
        uint8_t dummy = 0u;
        struct sockaddr_storage ss{};
        struct iovec iov{};
        iov.iov_base = (cap > 0u) ? buf : static_cast<void*>(&dummy);
        iov.iov_len = cap;

        alignas(struct cmsghdr) char cbuf[CMSG_SPACE(sizeof(uint16_t)) + 64u]{};
        struct msghdr msg{};
        msg.msg_name = &ss;
        msg.msg_namelen = static_cast<socklen_t>(sizeof(ss));
        msg.msg_iov = &iov;
        msg.msg_iovlen = 1u;
        msg.msg_control = cbuf;
        msg.msg_controllen = sizeof(cbuf);

        ssize_t n = -1;
        do {
            n = ::recvmsg(fd, &msg, 0);
        } while (n < 0 && errno == EINTR);
        if (n < 0) {
            out_os_err = errno;
            return detail::map_posix_errno(out_os_err);
        }
        out_os_err = 0;
        out_truncated = (msg.msg_flags & MSG_TRUNC) != 0;
        (void)detail::sockaddr_to_endpoint(ss, msg.msg_namelen, out_peer);

        uint16_t gro_seg = 0u;
        for (struct cmsghdr* cmsg = CMSG_FIRSTHDR(&msg);
             cmsg != nullptr;
             cmsg = CMSG_NXTHDR(&msg, cmsg)) {
            if (cmsg->cmsg_level == SOL_UDP &&
                cmsg->cmsg_type == UDP_GRO &&
                cmsg->cmsg_len >= CMSG_LEN(sizeof(uint16_t))) {
                std::memcpy(&gro_seg, CMSG_DATA(cmsg), sizeof(gro_seg));
                break;
            }
        }
        const std::size_t bytes = static_cast<std::size_t>(n);
        out_segment_size =
            (gro_seg > 0u)
                ? static_cast<uint32_t>(gro_seg)
                : static_cast<uint32_t>((bytes > 0xFFFFFFFFu) ? 0xFFFFFFFFu : bytes);
        return bytes;
    }
#endif

    auto rr = recvfrom_nonblock(fd, buf, cap, out_peer, out_truncated, out_os_err);
    if (!rr.has_value()) {
        return rr.error();
    }
    out_segment_size = static_cast<uint32_t>((*rr > 0xFFFFFFFFu) ? 0xFFFFFFFFu : *rr);
    return *rr;
}

ReactorBackendKind Reactor::backend_kind() noexcept {
#if defined(__APPLE__)
    return ReactorBackendKind::kqueue;
#elif defined(SLUICE_NET_BACKEND_IO_URING) && SLUICE_NET_BACKEND_IO_URING
    return ReactorBackendKind::io_uring;
#else
    return ReactorBackendKind::epoll;
#endif
}

const char* Reactor::backend_name() noexcept {
#if defined(__APPLE__)
    return "kqueue";
#elif defined(SLUICE_NET_BACKEND_IO_URING) && SLUICE_NET_BACKEND_IO_URING
    return "io_uring";
#else
    return "epoll";
#endif
}

} // namespace net
} // namespace sluice
