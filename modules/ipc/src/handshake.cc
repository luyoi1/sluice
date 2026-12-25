#include <sluice/ipc/handshake.hpp>

#include <cerrno>
#include <cstddef>
#include <cstdint>
#include <cstring>

#if !defined(_WIN32)
#  include <fcntl.h>
#  include <sys/socket.h>
#  include <sys/types.h>
#  include <unistd.h>
#  if defined(__APPLE__)
#    include <sys/un.h>
#  endif
#endif

namespace sluice {
namespace ipc {
namespace {

#if !defined(_WIN32)
[[nodiscard]] cxx::Error map_uds_errno(int err) noexcept {
    switch (err) {
        case EAGAIN:
#  if defined(EWOULDBLOCK) && EWOULDBLOCK != EAGAIN
        case EWOULDBLOCK:
#  endif
            return cxx::Error::busy;
        case EPIPE:
        case ECONNRESET:
        case ENOTCONN:
            return cxx::Error::engine_closing;
        case EINVAL:
        case EBADF:
        case ENOTSOCK:
            return cxx::Error::invalid_arg;
        case ENOMEM:
        case ENOBUFS:
        case EMFILE:
        case ENFILE:
            return cxx::Error::no_mem;
        default:
            return cxx::Error::internal;
    }
}

[[nodiscard]] bool query_peer_pid_os(int uds_fd, uint32_t& out_pid) noexcept {
#  if defined(__linux__) && defined(SO_PEERCRED)
    struct ucred cred{};
    socklen_t len = sizeof(cred);
    if (::getsockopt(uds_fd, SOL_SOCKET, SO_PEERCRED, &cred, &len) == 0 &&
        len == sizeof(cred) && cred.pid > 0) {
        out_pid = static_cast<uint32_t>(cred.pid);
        return true;
    }
#  elif defined(__APPLE__) && defined(LOCAL_PEERPID)
    pid_t p = 0;
    socklen_t len = sizeof(p);
    if (::getsockopt(uds_fd, SOL_LOCAL, LOCAL_PEERPID, &p, &len) == 0 && p > 0) {
        out_pid = static_cast<uint32_t>(p);
        return true;
    }
#  else
    (void)uds_fd;
#  endif
    out_pid = 0u;
    return false;
}
#endif

} // namespace

void ShmHandshakeFds::close_all() noexcept {
#if !defined(_WIN32)
    if (req_shm_fd_ >= 0) {
        (void)::close(req_shm_fd_);
    }
    if (resp_shm_fd_ >= 0) {
        (void)::close(resp_shm_fd_);
    }
    if (req_wake_fd_ >= 0) {
        (void)::close(req_wake_fd_);
    }
    if (resp_wake_fd_ >= 0) {
        (void)::close(resp_wake_fd_);
    }
#endif
    req_shm_fd_ = -1;
    resp_shm_fd_ = -1;
    req_wake_fd_ = -1;
    resp_wake_fd_ = -1;
}

void close_raw_fds(const int* fds, std::size_t count) noexcept {
#if !defined(_WIN32)
    if (fds == nullptr) {
        return;
    }
    for (std::size_t i = 0u; i < count; ++i) {
        if (fds[i] >= 0) {
            (void)::close(fds[i]);
        }
    }
#else
    (void)fds;
    (void)count;
#endif
}

cxx::Status send_shm_handshake_fd(
    int uds_fd,
    const ShmHandshakeMsg& msg,
    const int* fds,
    std::size_t fd_count) noexcept {
#if defined(_WIN32)
    (void)uds_fd;
    (void)msg;
    (void)fds;
    (void)fd_count;
    return cxx::Error::invalid_arg;
#else
    if (uds_fd < 0 || fds == nullptr ||
        fd_count < 1u || fd_count > kShmHandshakeMaxFds ||
        fd_count != static_cast<std::size_t>(msg.fd_count)) {
        return cxx::Error::invalid_arg;
    }
    std::byte wire[kShmHandshakeMsgBytes]{};
    const cxx::Status enc_st = encode_handshake_msg(
        msg, cxx::Span<std::byte>(wire, kShmHandshakeMsgBytes));
    if (!enc_st) {
        return enc_st;
    }
    for (std::size_t i = 0u; i < fd_count; ++i) {
        if (fds[i] < 0) {
            return cxx::Error::invalid_arg;
        }
    }

    struct iovec iov{};
    iov.iov_base = wire;
    iov.iov_len = kShmHandshakeMsgBytes;

    alignas(struct cmsghdr) char cmsg_buf[CMSG_SPACE(sizeof(int) * kShmHandshakeMaxFds)]{};
    struct msghdr mh{};
    mh.msg_iov = &iov;
    mh.msg_iovlen = 1;
    mh.msg_control = cmsg_buf;
    mh.msg_controllen = static_cast<decltype(mh.msg_controllen)>(
        CMSG_SPACE(sizeof(int) * fd_count));

    struct cmsghdr* cm = CMSG_FIRSTHDR(&mh);
    if (cm == nullptr) {
        return cxx::Error::internal;
    }
    cm->cmsg_level = SOL_SOCKET;
    cm->cmsg_type = SCM_RIGHTS;
    cm->cmsg_len = static_cast<decltype(cm->cmsg_len)>(CMSG_LEN(sizeof(int) * fd_count));
    std::memcpy(CMSG_DATA(cm), fds, sizeof(int) * fd_count);

#  if defined(MSG_NOSIGNAL)
    const int send_flags = MSG_NOSIGNAL;
#  else
    const int send_flags = 0;
#  endif

    ssize_t sent = 0;
    do {
        sent = ::sendmsg(uds_fd, &mh, send_flags);
    } while (sent < 0 && errno == EINTR);
    if (sent < 0) {
        return map_uds_errno(errno);
    }
    if (sent == 0) {
        return cxx::Error::engine_closing;
    }

    // If only a partial payload prefix was written, finish the remaining bytes WITHOUT
    // re-sending SCM_RIGHTS fds (Contract 3.1/3.2 invariant).
    std::size_t total_sent = static_cast<std::size_t>(sent);
    while (total_sent < kShmHandshakeMsgBytes) {
        ssize_t n = 0;
        do {
            n = ::send(uds_fd, wire + total_sent, kShmHandshakeMsgBytes - total_sent, send_flags);
        } while (n < 0 && errno == EINTR);
        if (n < 0) {
            return map_uds_errno(errno);
        }
        if (n == 0) {
            return cxx::Error::engine_closing;
        }
        total_sent += static_cast<std::size_t>(n);
    }
    return cxx::Status::ok();
#endif
}

cxx::Expected<ShmHandshakePacket, cxx::Error> recv_shm_handshake_fd(
    int uds_fd, bool verify_peer_pid) noexcept {
#if defined(_WIN32)
    (void)uds_fd;
    (void)verify_peer_pid;
    return cxx::Error::invalid_arg;
#else
    if (uds_fd < 0) {
        return cxx::Error::invalid_arg;
    }

    std::byte wire[kShmHandshakeMsgBytes]{};
    struct iovec iov{};
    iov.iov_base = wire;
    iov.iov_len = kShmHandshakeMsgBytes;

    // Extra headroom (8 fds) so overflow beyond kShmHandshakeMaxFds is caught & closed cleanly.
    constexpr std::size_t kCtrlCapFds = 8u;
    alignas(struct cmsghdr) char cmsg_buf[CMSG_SPACE(sizeof(int) * kCtrlCapFds)]{};
    struct msghdr mh{};
    mh.msg_iov = &iov;
    mh.msg_iovlen = 1;
    mh.msg_control = cmsg_buf;
    mh.msg_controllen = sizeof(cmsg_buf);

#  if defined(MSG_CMSG_CLOEXEC)
    const int recv_flags = MSG_CMSG_CLOEXEC;
#  else
    const int recv_flags = 0;
#  endif

    ssize_t recvd = 0;
    do {
        recvd = ::recvmsg(uds_fd, &mh, recv_flags);
    } while (recvd < 0 && errno == EINTR);
    if (recvd < 0) {
        return map_uds_errno(errno);
    }

    // Collect every fd delivered in control messages so Fail-Closed cleanup never leaks.
    int raw_fds[kCtrlCapFds]{-1, -1, -1, -1, -1, -1, -1, -1};
    std::size_t fd_count = 0u;
    bool overflowed = (mh.msg_flags & MSG_CTRUNC) != 0;

    for (struct cmsghdr* cm = CMSG_FIRSTHDR(&mh); cm != nullptr; cm = CMSG_NXTHDR(&mh, cm)) {
        if (cm->cmsg_level == SOL_SOCKET && cm->cmsg_type == SCM_RIGHTS) {
            if (cm->cmsg_len < CMSG_LEN(0)) {
                overflowed = true;
                continue;
            }
            const std::size_t data_bytes = static_cast<std::size_t>(cm->cmsg_len) - CMSG_LEN(0);
            const std::size_t n_in_cmsg = data_bytes / sizeof(int);
            const unsigned char* p = CMSG_DATA(cm);
            for (std::size_t i = 0u; i < n_in_cmsg; ++i) {
                int rfd = -1;
                std::memcpy(&rfd, p + i * sizeof(int), sizeof(int));
                if (fd_count < kCtrlCapFds) {
                    raw_fds[fd_count++] = rfd;
                } else {
                    if (rfd >= 0) {
                        (void)::close(rfd);
                    }
                    overflowed = true;
                }
            }
        }
    }

    // Enforce FD_CLOEXEC on platforms without MSG_CMSG_CLOEXEC (e.g. macOS/BSD).
#  if !defined(MSG_CMSG_CLOEXEC)
    for (std::size_t i = 0u; i < fd_count; ++i) {
        if (raw_fds[i] >= 0 && ::fcntl(raw_fds[i], F_SETFD, FD_CLOEXEC) != 0) {
            close_raw_fds(raw_fds, fd_count);
            return cxx::Error::internal;
        }
    }
#  endif

    if (overflowed || fd_count > kShmHandshakeMaxFds) {
        close_raw_fds(raw_fds, fd_count);
        return cxx::Error::over_budget;
    }
    if (recvd == 0) {
        close_raw_fds(raw_fds, fd_count);
        return cxx::Error::engine_closing;
    }

    std::size_t total_read = static_cast<std::size_t>(recvd);
    while (total_read < kShmHandshakeMsgBytes) {
        ssize_t n = 0;
        do {
            n = ::recv(uds_fd, wire + total_read, kShmHandshakeMsgBytes - total_read, 0);
        } while (n < 0 && errno == EINTR);
        if (n < 0) {
            close_raw_fds(raw_fds, fd_count);
            return map_uds_errno(errno);
        }
        if (n == 0) {
            close_raw_fds(raw_fds, fd_count);
            return cxx::Error::engine_closing;
        }
        total_read += static_cast<std::size_t>(n);
    }

    auto msg_exp = decode_handshake_msg(
        cxx::Span<const std::byte>(wire, kShmHandshakeMsgBytes));
    if (!msg_exp.has_value()) {
        close_raw_fds(raw_fds, fd_count);
        return msg_exp.error();
    }

    if (verify_peer_pid && msg_exp->sender_pid != 0u) {
        uint32_t os_pid = 0u;
        if (query_peer_pid_os(uds_fd, os_pid) && os_pid != msg_exp->sender_pid) {
            close_raw_fds(raw_fds, fd_count);
            return cxx::Error::invalid_arg;
        }
    }

    ShmHandshakePacket pkt{};
    pkt.msg = *msg_exp;
    const cxx::Status ust = unpack_handshake_fds(pkt.msg, raw_fds, fd_count, pkt.fds);
    if (!ust) {
        close_raw_fds(raw_fds, fd_count);
        return ust.error();
    }
    return pkt;
#endif
}

} // namespace ipc
} // namespace sluice
