#include <sluice/ipc/peer_liveness.hpp>

#include <cerrno>
#include <cstdint>

#if defined(_WIN32)
#  ifndef WIN32_LEAN_AND_MEAN
#    define WIN32_LEAN_AND_MEAN
#  endif
#  ifndef NOMINMAX
#    define NOMINMAX
#  endif
#  include <windows.h>
#else
#  include <fcntl.h>
#  include <poll.h>
#  include <signal.h>
#  include <sys/socket.h>
#  include <sys/types.h>
#  include <unistd.h>
#  if defined(__linux__)
#    include <sys/syscall.h>
#  elif defined(__APPLE__)
#    include <sys/event.h>
#    include <sys/time.h>
#    include <sys/un.h>
#  endif
#endif

namespace sluice {
namespace ipc {
namespace {

#if !defined(_WIN32)
[[nodiscard]] cxx::Error map_probe_errno(int err) noexcept {
    switch (err) {
        case EINVAL:
        case EBADF:
        case EOPNOTSUPP:
        case ENOPROTOOPT:
            return cxx::Error::invalid_arg;
        case ENOMEM:
        case EMFILE:
        case ENFILE:
            return cxx::Error::no_mem;
        case EPERM:
        case EACCES:
            return cxx::Error::invalid_arg;
        default:
            return cxx::Error::internal;
    }
}
#endif

} // namespace

uint32_t PeerLivenessProbe::current_pid() noexcept {
#if defined(_WIN32)
    return static_cast<uint32_t>(::GetCurrentProcessId());
#else
    const pid_t p = ::getpid();
    return (p > 0) ? static_cast<uint32_t>(p) : 0u;
#endif
}

cxx::Expected<PeerLivenessProbe, cxx::Error>
PeerLivenessProbe::from_pid(uint32_t pid) noexcept {
    if (pid == 0u) {
        return cxx::Error::invalid_arg;
    }
#if !defined(_WIN32)
    if (pid > static_cast<uint32_t>(INT32_MAX)) {
        return cxx::Error::invalid_arg;
    }
#endif

#if defined(__linux__)
#  if defined(SYS_pidfd_open)
    const long fd_res = ::syscall(SYS_pidfd_open, static_cast<pid_t>(pid), 0u);
    if (fd_res >= 0) {
        const int pfd = static_cast<int>(fd_res);
        (void)::fcntl(pfd, F_SETFD, FD_CLOEXEC);
        return PeerLivenessProbe(pid, pfd, nullptr, true, Backend::pidfd, false);
    }
    const int err = errno;
    if (err == ESRCH) {
        return PeerLivenessProbe(pid, -1, nullptr, false, Backend::already_dead, true);
    }
    if (err != ENOSYS && err != EPERM) {
        return map_probe_errno(err);
    }
#  endif
    // Fallback for kernels < 5.3 without SYS_pidfd_open or restricted seccomp.
    if (::kill(static_cast<pid_t>(pid), 0) != 0) {
        if (errno == ESRCH) {
            return PeerLivenessProbe(pid, -1, nullptr, false, Backend::already_dead, true);
        }
        if (errno != EPERM) {
            return map_probe_errno(errno);
        }
    }
    return PeerLivenessProbe(pid, -1, nullptr, false, Backend::kill_fallback, false);

#elif defined(__APPLE__)
    const int kq = ::kqueue();
    if (kq < 0) {
        return map_probe_errno(errno);
    }
    (void)::fcntl(kq, F_SETFD, FD_CLOEXEC);

    struct kevent ev{};
    EV_SET(&ev,
           static_cast<uintptr_t>(pid),
           EVFILT_PROC,
           static_cast<uint16_t>(EV_ADD | EV_ONESHOT),
           NOTE_EXIT,
           0,
           nullptr);
    if (::kevent(kq, &ev, 1, nullptr, 0, nullptr) != 0) {
        const int err = errno;
        ::close(kq);
        if (err == ESRCH) {
            return PeerLivenessProbe(pid, -1, nullptr, false, Backend::already_dead, true);
        }
        return map_probe_errno(err);
    }
    return PeerLivenessProbe(pid, kq, nullptr, true, Backend::kqueue_proc, false);

#elif defined(_WIN32)
    HANDLE h = ::OpenProcess(SYNCHRONIZE, FALSE, static_cast<DWORD>(pid));
    if (h == nullptr) {
        const DWORD err = ::GetLastError();
        if (err == ERROR_INVALID_PARAMETER) {
            return PeerLivenessProbe(pid, -1, nullptr, false, Backend::already_dead, true);
        }
        return cxx::Error::invalid_arg;
    }
    return PeerLivenessProbe(pid, -1, h, true, Backend::win32_handle, false);

#else
    if (::kill(static_cast<pid_t>(pid), 0) != 0) {
        if (errno == ESRCH) {
            return PeerLivenessProbe(pid, -1, nullptr, false, Backend::already_dead, true);
        }
        if (errno != EPERM) {
            return map_probe_errno(errno);
        }
    }
    return PeerLivenessProbe(pid, -1, nullptr, false, Backend::kill_fallback, false);
#endif
}

cxx::Expected<PeerLivenessProbe, cxx::Error>
PeerLivenessProbe::from_pidfd(int pidfd, uint32_t pid, bool take_ownership) noexcept {
#if defined(__linux__)
    if (pidfd < 0) {
        return cxx::Error::invalid_arg;
    }
    (void)::fcntl(pidfd, F_SETFD, FD_CLOEXEC);
    return PeerLivenessProbe(pid, pidfd, nullptr, take_ownership, Backend::pidfd, false);
#else
    (void)pidfd;
    (void)pid;
    (void)take_ownership;
    return cxx::Error::invalid_arg;
#endif
}

cxx::Expected<PeerLivenessProbe, cxx::Error>
PeerLivenessProbe::from_uds_fd(int uds_fd, uint32_t fallback_pid) noexcept {
#if defined(_WIN32)
    (void)uds_fd;
    if (fallback_pid != 0u) {
        return from_pid(fallback_pid);
    }
    return cxx::Error::invalid_arg;
#else
    if (uds_fd < 0) {
        return cxx::Error::invalid_arg;
    }
#  if defined(__linux__)
    uint32_t peer_pid = fallback_pid;
#    if defined(SO_PEERCRED)
    struct ucred cred{};
    socklen_t cred_len = sizeof(cred);
    if (::getsockopt(uds_fd, SOL_SOCKET, SO_PEERCRED, &cred, &cred_len) == 0 &&
        cred_len == sizeof(cred) && cred.pid > 0) {
        peer_pid = static_cast<uint32_t>(cred.pid);
    }
#    endif
#    if defined(SO_PEERPIDFD)
    int pidfd = -1;
    socklen_t pfd_len = sizeof(pidfd);
    if (::getsockopt(uds_fd, SOL_SOCKET, SO_PEERPIDFD, &pidfd, &pfd_len) == 0 &&
        pidfd >= 0) {
        (void)::fcntl(pidfd, F_SETFD, FD_CLOEXEC);
        return PeerLivenessProbe(peer_pid, pidfd, nullptr, true, Backend::pidfd, false);
    }
#    endif
    if (peer_pid == 0u) {
        return cxx::Error::invalid_arg;
    }
    return from_pid(peer_pid);

#  elif defined(__APPLE__)
    uint32_t peer_pid = fallback_pid;
#    if defined(LOCAL_PEERPID)
    pid_t pid_val = 0;
    socklen_t pid_len = sizeof(pid_val);
    if (::getsockopt(uds_fd, SOL_LOCAL, LOCAL_PEERPID, &pid_val, &pid_len) == 0 &&
        pid_val > 0) {
        peer_pid = static_cast<uint32_t>(pid_val);
    }
#    endif
    if (peer_pid == 0u) {
        return cxx::Error::invalid_arg;
    }
    return from_pid(peer_pid);

#  else
    if (fallback_pid == 0u) {
        return cxx::Error::invalid_arg;
    }
    return from_pid(fallback_pid);
#  endif
#endif
}

cxx::Expected<PeerState, cxx::Error>
PeerLivenessProbe::poll_alive() const noexcept {
    if (backend_ == Backend::none) {
        return cxx::Error::invalid_arg;
    }
    if (observed_dead_.load(std::memory_order_acquire) || backend_ == Backend::already_dead) {
        return PeerState::dead;
    }

#if defined(__linux__)
    if (backend_ == Backend::pidfd) {
        struct pollfd pfd{};
        pfd.fd = fd_;
        pfd.events = POLLIN;
        pfd.revents = 0;
        int rc = 0;
        do {
            rc = ::poll(&pfd, 1, 0);
        } while (rc < 0 && errno == EINTR);
        if (rc < 0) {
            return map_probe_errno(errno);
        }
        if (rc > 0 && (pfd.revents & (POLLIN | POLLHUP | POLLERR | POLLNVAL)) != 0) {
            observed_dead_.store(true, std::memory_order_release);
            return PeerState::dead;
        }
        return PeerState::alive;
    }
#elif defined(__APPLE__)
    if (backend_ == Backend::kqueue_proc) {
        struct kevent ev{};
        struct timespec zero_ts{};
        int rc = 0;
        do {
            rc = ::kevent(fd_, nullptr, 0, &ev, 1, &zero_ts);
        } while (rc < 0 && errno == EINTR);
        if (rc < 0) {
            return map_probe_errno(errno);
        }
        if (rc > 0 && (ev.fflags & NOTE_EXIT) != 0u) {
            observed_dead_.store(true, std::memory_order_release);
            return PeerState::dead;
        }
        return PeerState::alive;
    }
#elif defined(_WIN32)
    if (backend_ == Backend::win32_handle) {
        const DWORD rc = ::WaitForSingleObject(static_cast<HANDLE>(native_handle_), 0u);
        if (rc == WAIT_OBJECT_0) {
            observed_dead_.store(true, std::memory_order_release);
            return PeerState::dead;
        }
        if (rc == WAIT_TIMEOUT) {
            return PeerState::alive;
        }
        return cxx::Error::internal;
    }
#endif

#if !defined(_WIN32)
    if (backend_ == Backend::kill_fallback) {
        if (::kill(static_cast<pid_t>(pid_), 0) == 0 || errno == EPERM) {
            return PeerState::alive;
        }
        if (errno == ESRCH) {
            observed_dead_.store(true, std::memory_order_release);
            return PeerState::dead;
        }
        return map_probe_errno(errno);
    }
#endif

    return PeerState::unknown;
}

void PeerLivenessProbe::close() noexcept {
#if defined(_WIN32)
    if (native_handle_ != nullptr && owns_fd_) {
        (void)::CloseHandle(static_cast<HANDLE>(native_handle_));
    }
    native_handle_ = nullptr;
    fd_ = -1;
#else
    if (fd_ >= 0 && owns_fd_) {
        (void)::close(fd_);
    }
    fd_ = -1;
    native_handle_ = nullptr;
#endif
    pid_ = 0u;
    owns_fd_ = false;
    backend_ = Backend::none;
    observed_dead_.store(false, std::memory_order_relaxed);
}

} // namespace ipc
} // namespace sluice
