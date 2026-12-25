#ifndef SLUICE_IPC_PEER_LIVENESS_HPP
#define SLUICE_IPC_PEER_LIVENESS_HPP

#include <sluice/ipc/config.hpp>

#include <sluice/cxx/error.hpp>
#include <sluice/cxx/expected.hpp>

#include <atomic>
#include <cstdint>

namespace sluice {
namespace ipc {

enum class PeerState : uint8_t {
    alive   = 0u,
    dead    = 1u,
    unknown = 2u,
};

/**
 * Zero-thread, zero-heap-allocation OS process liveness probe (RAII).
 *
 * Platform mechanisms:
 * - Linux:   pidfd_open(2) / SO_PEERPIDFD + non-blocking poll(0) (falls back to
 *            kill(pid, 0) if kernel lacks SYS_pidfd_open).
 * - macOS:   kqueue(2) EVFILT_PROC + NOTE_EXIT + non-blocking kevent(0).
 * - Windows: OpenProcess(SYNCHRONIZE) + WaitForSingleObject(h, 0).
 *
 * Exposes native_fd() on Linux/macOS so callers can register the probe directly
 * with NetLoop / poll / kqueue for microsecond-scale crash wakeup without
 * spawning any background watchdog thread.
 */
class PeerLivenessProbe {
public:
    enum class Backend : uint8_t {
        none          = 0u,
        pidfd         = 1u,
        kill_fallback = 2u,
        kqueue_proc   = 3u,
        win32_handle  = 4u,
        already_dead  = 5u,
    };

    PeerLivenessProbe() noexcept = default;
    PeerLivenessProbe(const PeerLivenessProbe&) = delete;
    PeerLivenessProbe& operator=(const PeerLivenessProbe&) = delete;

    PeerLivenessProbe(PeerLivenessProbe&& other) noexcept
        : pid_(other.pid_),
          fd_(other.fd_),
          native_handle_(other.native_handle_),
          owns_fd_(other.owns_fd_),
          backend_(other.backend_),
          observed_dead_(other.observed_dead_.load(std::memory_order_relaxed)) {
        other.pid_ = 0u;
        other.fd_ = -1;
        other.native_handle_ = nullptr;
        other.owns_fd_ = false;
        other.backend_ = Backend::none;
        other.observed_dead_.store(false, std::memory_order_relaxed);
    }

    PeerLivenessProbe& operator=(PeerLivenessProbe&& other) noexcept {
        if (this != &other) {
            close();
            pid_ = other.pid_;
            fd_ = other.fd_;
            native_handle_ = other.native_handle_;
            owns_fd_ = other.owns_fd_;
            backend_ = other.backend_;
            observed_dead_.store(
                other.observed_dead_.load(std::memory_order_relaxed),
                std::memory_order_relaxed);
            other.pid_ = 0u;
            other.fd_ = -1;
            other.native_handle_ = nullptr;
            other.owns_fd_ = false;
            other.backend_ = Backend::none;
            other.observed_dead_.store(false, std::memory_order_relaxed);
        }
        return *this;
    }

    ~PeerLivenessProbe() noexcept {
        close();
    }

    /// Create a liveness probe targeting OS PID `pid` (must be > 0).
    /// If the process has already exited (ESRCH), returns a valid probe whose
    /// poll_alive() immediately reports PeerState::dead.
    [[nodiscard]] SLUICE_IPC_API static cxx::Expected<PeerLivenessProbe, cxx::Error>
    from_pid(uint32_t pid) noexcept;

    /// Adopt an existing Linux pidfd (e.g. acquired via SO_PEERPIDFD during UDS handshake).
    /// Immune to PID reuse races. Returns Error::invalid_arg on non-Linux platforms.
    [[nodiscard]] SLUICE_IPC_API static cxx::Expected<PeerLivenessProbe, cxx::Error>
    from_pidfd(int pidfd, uint32_t pid = 0u, bool take_ownership = true) noexcept;

    /// Create a liveness probe directly from a connected POSIX AF_UNIX socket fd.
    /// Linux 6.5+ prefers SO_PEERPIDFD (PID-reuse safe), falling back to SO_PEERCRED +
    /// pidfd_open; macOS uses LOCAL_PEERPID + EVFILT_PROC; Windows returns invalid_arg.
    [[nodiscard]] SLUICE_IPC_API static cxx::Expected<PeerLivenessProbe, cxx::Error>
    from_uds_fd(int uds_fd, uint32_t fallback_pid = 0u) noexcept;

    /// Query the current process OS PID.
    [[nodiscard]] SLUICE_IPC_API static uint32_t current_pid() noexcept;

    /// Pure-arithmetic heartbeat staleness check (for wedged-peer or fallback detection).
    /// Returns true iff last_heartbeat_ns != 0, max_stale_ns > 0, and
    /// now_ns > last_heartbeat_ns && (now_ns - last_heartbeat_ns) >= max_stale_ns.
    [[nodiscard]] static constexpr bool is_heartbeat_stale(
        uint64_t last_heartbeat_ns, uint64_t now_ns, uint64_t max_stale_ns) noexcept {
        if (last_heartbeat_ns == 0u || max_stale_ns == 0u || now_ns <= last_heartbeat_ns) {
            return false;
        }
        return (now_ns - last_heartbeat_ns) >= max_stale_ns;
    }

    /// Non-blocking liveness query (0 threads, 0 heap allocation).
    [[nodiscard]] SLUICE_IPC_API cxx::Expected<PeerState, cxx::Error>
    poll_alive() const noexcept;

    /// Underlying waitable fd (Linux pidfd or macOS kqueue fd) suitable for NetLoop / poll,
    /// or -1 when using kill(0) fallback, already_dead, or Windows.
    [[nodiscard]] int native_fd() const noexcept { return fd_; }
    [[nodiscard]] uint32_t pid() const noexcept { return pid_; }
    [[nodiscard]] Backend backend() const noexcept { return backend_; }
    [[nodiscard]] bool valid() const noexcept { return backend_ != Backend::none; }
    [[nodiscard]] explicit operator bool() const noexcept { return valid(); }

    SLUICE_IPC_API void close() noexcept;

private:
    PeerLivenessProbe(uint32_t pid,
                      int fd,
                      void* native_handle,
                      bool owns_fd,
                      Backend backend,
                      bool observed_dead) noexcept
        : pid_(pid),
          fd_(fd),
          native_handle_(native_handle),
          owns_fd_(owns_fd),
          backend_(backend),
          observed_dead_(observed_dead) {}

    uint32_t pid_ = 0u;
    int fd_ = -1;
    void* native_handle_ = nullptr; // Win32 HANDLE; nullptr on POSIX
    bool owns_fd_ = false;
    Backend backend_ = Backend::none;
    mutable std::atomic<bool> observed_dead_{false};
};

} // namespace ipc
} // namespace sluice

#endif // SLUICE_IPC_PEER_LIVENESS_HPP
