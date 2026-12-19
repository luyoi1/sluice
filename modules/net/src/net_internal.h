#ifndef SLUICE_NET_INTERNAL_H
#define SLUICE_NET_INTERNAL_H

#include <sluice/net/config.hpp>

#include <cerrno>
#include <cstdint>
#include <sys/socket.h>

namespace sluice {
namespace net {
namespace detail {

[[nodiscard]] inline cxx::Error map_posix_errno(int err) noexcept {
    switch (err) {
    case EAGAIN:
#if defined(EWOULDBLOCK) && (EWOULDBLOCK != EAGAIN)
    case EWOULDBLOCK:
#endif
    case EINPROGRESS:
    case EALREADY:
    case EADDRINUSE:
    case EADDRNOTAVAIL:
    case EEXIST:
        return cxx::Error::busy;
    case EINVAL:
    case EBADF:
    case EDESTADDRREQ:
    case EAFNOSUPPORT:
    case EPROTONOSUPPORT:
    case EFAULT:
    case ENAMETOOLONG:
    case ENOTDIR:
    case ELOOP:
    case ENOTSOCK:
    case ENOENT:
    case EACCES:
    case EPERM:
    case EMSGSIZE:
        return cxx::Error::invalid_arg;
    case ENOMEM:
    case ENOBUFS:
    case EMFILE:
    case ENFILE:
        return cxx::Error::no_mem;
    case ECANCELED:
        return cxx::Error::cancelled;
    case ETIMEDOUT:
        return cxx::Error::timeout;
    case ECONNRESET:
    case EPIPE:
    case ECONNREFUSED:
    case ENOTCONN:
    case EHOSTUNREACH:
    case ENETUNREACH:
    case ECONNABORTED:
    case ESHUTDOWN:
        return cxx::Error::cancelled;
    default:
        return cxx::Error::internal;
    }
}

bool set_fd_cloexec_and_nonblock(int fd, int32_t& out_os_err) noexcept;
bool set_fd_cloexec(int fd, int32_t& out_os_err) noexcept;
bool set_socket_nosigpipe(int fd, int32_t& out_os_err) noexcept;
bool endpoint_to_sockaddr(const Endpoint& ep, struct sockaddr_storage& out_ss, socklen_t& out_len) noexcept;
bool sockaddr_to_endpoint(const struct sockaddr_storage& ss, socklen_t len, Endpoint& out_ep) noexcept;

} // namespace detail
} // namespace net
} // namespace sluice

#endif // SLUICE_NET_INTERNAL_H
