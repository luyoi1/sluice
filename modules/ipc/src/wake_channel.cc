#include <sluice/ipc/committer_pump.hpp>

#include <cerrno>
#include <cstdint>

#if !defined(_WIN32)
#  include <fcntl.h>
#  include <unistd.h>
#  if defined(__linux__)
#    include <sys/eventfd.h>
#  endif
#endif

namespace sluice {
namespace ipc {
namespace {

#if !defined(_WIN32)
[[nodiscard]] cxx::Error map_wake_errno(int err) noexcept {
    switch (err) {
        case EINVAL:
        case EBADF:
            return cxx::Error::invalid_arg;
        case ENOMEM:
        case EMFILE:
        case ENFILE:
            return cxx::Error::no_mem;
        default:
            return cxx::Error::internal;
    }
}
#endif

} // namespace

cxx::Expected<IpcWakeChannel, cxx::Error> IpcWakeChannel::create() noexcept {
#if defined(__linux__)
    const int efd = ::eventfd(0, EFD_NONBLOCK | EFD_CLOEXEC);
    if (efd < 0) {
        return map_wake_errno(errno);
    }
    return IpcWakeChannel(efd, efd, true);
#elif !defined(_WIN32)
    int fds[2]{-1, -1};
    if (::pipe(fds) != 0) {
        return map_wake_errno(errno);
    }
    for (int i = 0; i < 2; ++i) {
        if (::fcntl(fds[i], F_SETFD, FD_CLOEXEC) != 0) {
            const int err = errno;
            ::close(fds[0]);
            ::close(fds[1]);
            return map_wake_errno(err);
        }
        const int fl = ::fcntl(fds[i], F_GETFL, 0);
        if (fl < 0 || ::fcntl(fds[i], F_SETFL, fl | O_NONBLOCK) != 0) {
            const int err = errno;
            ::close(fds[0]);
            ::close(fds[1]);
            return map_wake_errno(err);
        }
    }
    return IpcWakeChannel(fds[0], fds[1], true);
#else
    return cxx::Error::invalid_arg;
#endif
}

cxx::Expected<IpcWakeChannel, cxx::Error>
IpcWakeChannel::from_fds(int read_fd, int write_fd, bool take_ownership) noexcept {
#if defined(_WIN32)
    (void)read_fd;
    (void)write_fd;
    (void)take_ownership;
    return cxx::Error::invalid_arg;
#else
    if (read_fd < 0 || write_fd < 0) {
        return cxx::Error::invalid_arg;
    }
    return IpcWakeChannel(read_fd, write_fd, take_ownership);
#endif
}

void IpcWakeChannel::signal() const noexcept {
#if defined(__linux__)
    if (write_fd_ < 0) {
        return;
    }
    const uint64_t one = 1u;
    ssize_t rc = 0;
    do {
        rc = ::write(write_fd_, &one, sizeof(one));
    } while (rc < 0 && errno == EINTR);
    (void)rc; // EAGAIN means counter saturated / wake already pending.
#elif !defined(_WIN32)
    if (write_fd_ < 0) {
        return;
    }
    const uint8_t b = 1u;
    ssize_t rc = 0;
    do {
        rc = ::write(write_fd_, &b, sizeof(b));
    } while (rc < 0 && errno == EINTR);
    (void)rc; // EAGAIN means pipe buffer non-empty / wake already pending.
#endif
}

void IpcWakeChannel::drain() const noexcept {
#if defined(__linux__)
    if (read_fd_ < 0) {
        return;
    }
    uint64_t val = 0u;
    ssize_t rc = 0;
    do {
        rc = ::read(read_fd_, &val, sizeof(val));
    } while (rc < 0 && errno == EINTR);
    (void)rc;
#elif !defined(_WIN32)
    if (read_fd_ < 0) {
        return;
    }
    uint8_t scratch[64]{};
    for (;;) {
        const ssize_t rc = ::read(read_fd_, scratch, sizeof(scratch));
        if (rc > 0) {
            continue;
        }
        if (rc < 0 && errno == EINTR) {
            continue;
        }
        break;
    }
#endif
}

void IpcWakeChannel::close() noexcept {
#if !defined(_WIN32)
    if (owns_fds_) {
        if (read_fd_ >= 0) {
            (void)::close(read_fd_);
        }
        if (write_fd_ >= 0 && write_fd_ != read_fd_) {
            (void)::close(write_fd_);
        }
    }
#endif
    read_fd_ = -1;
    write_fd_ = -1;
    owns_fds_ = false;
}

} // namespace ipc
} // namespace sluice
