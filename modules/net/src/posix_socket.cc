#include "net_internal.h"
#include <sluice/net/kqueue_reactor.hpp>

#include <arpa/inet.h>
#include <cerrno>
#include <cstring>
#include <fcntl.h>
#include <netinet/in.h>
#include <netinet/tcp.h>
#include <sys/socket.h>
#include <unistd.h>

namespace sluice {
namespace net {
namespace detail {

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

} // namespace detail

SocketResult SocketApi::create_tcp(uint8_t family) noexcept {
    SocketResult res{};
    const int af = (family == 4u) ? AF_INET : (family == 6u ? AF_INET6 : -1);
    if (af < 0) {
        res.has_error = true;
        res.err = cxx::Error::invalid_arg;
        return res;
    }
    const int fd = ::socket(af, SOCK_STREAM, 0);
    if (fd < 0) {
        res.os_err = errno;
        res.err = detail::map_posix_errno(res.os_err);
        res.has_error = true;
        return res;
    }
    if (!detail::set_fd_cloexec_and_nonblock(fd, res.os_err) ||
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
    do {
        cfd = ::accept(listen_fd, reinterpret_cast<struct sockaddr*>(&ss), &len);
    } while (cfd < 0 && errno == EINTR);

    if (cfd < 0) {
        res.os_err = errno;
        res.err = detail::map_posix_errno(res.os_err);
        res.has_error = true;
        return res;
    }
    if (!detail::set_fd_cloexec_and_nonblock(cfd, res.os_err) ||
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
    ssize_t n = -1;
    do {
        n = ::send(fd, buf, len, 0);
    } while (n < 0 && errno == EINTR);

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

} // namespace net
} // namespace sluice
