#ifndef SLUICE_IPC_COMMITTER_PUMP_HPP
#define SLUICE_IPC_COMMITTER_PUMP_HPP

#include <sluice/ipc/bridge.hpp>
#include <sluice/ipc/config.hpp>
#include <sluice/ipc/shm_ring.hpp>

#include <sluice/cxx/committer.hpp>
#include <sluice/cxx/cq.hpp>
#include <sluice/cxx/error.hpp>
#include <sluice/cxx/expected.hpp>
#include <sluice/cxx/span.hpp>

#include <cstddef>
#include <cstdint>
#include <utility>

namespace sluice {
namespace ipc {

/**
 * Zero-thread, zero-allocation cross-process async wake primitive (RAII).
 *
 * - Linux:   non-blocking eventfd(0, EFD_NONBLOCK | EFD_CLOEXEC) (read_fd == write_fd).
 * - macOS:   non-blocking pipe() with FD_CLOEXEC (read_fd != write_fd).
 * - Windows: unsupported (create() returns Error::invalid_arg).
 *
 * Pass write_fd()/read_fd() to ShmRing::set_wake_fds() or transmit over ShmHandshake
 * (kShmHandshakeFlagReqWakeFd / kShmHandshakeFlagRespWakeFd). Callers register
 * read_fd() directly on their NetLoop / poll / kqueue without spawning any thread.
 */
class IpcWakeChannel {
public:
    IpcWakeChannel() noexcept = default;
    IpcWakeChannel(const IpcWakeChannel&) = delete;
    IpcWakeChannel& operator=(const IpcWakeChannel&) = delete;

    IpcWakeChannel(IpcWakeChannel&& other) noexcept
        : read_fd_(other.read_fd_),
          write_fd_(other.write_fd_),
          owns_fds_(other.owns_fds_) {
        other.read_fd_ = -1;
        other.write_fd_ = -1;
        other.owns_fds_ = false;
    }

    IpcWakeChannel& operator=(IpcWakeChannel&& other) noexcept {
        if (this != &other) {
            close();
            read_fd_ = other.read_fd_;
            write_fd_ = other.write_fd_;
            owns_fds_ = other.owns_fds_;
            other.read_fd_ = -1;
            other.write_fd_ = -1;
            other.owns_fds_ = false;
        }
        return *this;
    }

    ~IpcWakeChannel() noexcept {
        close();
    }

    [[nodiscard]] SLUICE_IPC_API static cxx::Expected<IpcWakeChannel, cxx::Error>
    create() noexcept;

    [[nodiscard]] SLUICE_IPC_API static cxx::Expected<IpcWakeChannel, cxx::Error>
    from_fds(int read_fd, int write_fd, bool take_ownership = true) noexcept;

    /// Non-blocking edge wake (writes 1 to eventfd or 1 byte to pipe; coalesces EAGAIN).
    SLUICE_IPC_API void signal() const noexcept;

    /// Non-blocking drain (reads eventfd counter or drains pipe bytes; EAGAIN-safe).
    SLUICE_IPC_API void drain() const noexcept;

    [[nodiscard]] int read_fd() const noexcept { return read_fd_; }
    [[nodiscard]] int write_fd() const noexcept { return write_fd_; }
    [[nodiscard]] bool valid() const noexcept { return read_fd_ >= 0 && write_fd_ >= 0; }
    [[nodiscard]] explicit operator bool() const noexcept { return valid(); }

    SLUICE_IPC_API void close() noexcept;

private:
    IpcWakeChannel(int read_fd, int write_fd, bool owns_fds) noexcept
        : read_fd_(read_fd), write_fd_(write_fd), owns_fds_(owns_fds) {}

    int read_fd_ = -1;
    int write_fd_ = -1;
    bool owns_fds_ = false;
};

/**
 * Header-only zero-link-coupling helper binding an IpcWakeChannel to a ShmRing
 * and exposing the waitable fd for NetLoop / poll integration.
 */
class ShmRingAsyncWakeBinding {
public:
    ShmRingAsyncWakeBinding() noexcept = default;

    /// Bind a wake channel to `ring` for the specified direction:
    /// - producer_to_consumer: ring notifies write_fd on commit/close_producer;
    ///   consumer's NetLoop polls wake_read_fd().
    /// - consumer_to_producer: ring notifies write_fd on consume/close_consumer;
    ///   producer's NetLoop polls wake_read_fd().
    [[nodiscard]] cxx::Status bind(ShmRing& ring, const IpcWakeChannel& ch) noexcept {
        if (!ring.valid() || !ch.valid()) {
            return cxx::Error::invalid_arg;
        }
        const cxx::Status st = ring.set_wake_fds(ch.write_fd(), ch.read_fd());
        if (!st) {
            return st;
        }
        ring_ = &ring;
        channel_ = &ch;
        return cxx::Status::ok();
    }

    void unbind() noexcept {
        if (ring_ != nullptr && ring_->valid()) {
            (void)ring_->set_wake_fds(-1, -1);
        }
        ring_ = nullptr;
        channel_ = nullptr;
    }

    /// Descriptor to register with NetLoop / poll(POLLIN) / kqueue(EVFILT_READ).
    [[nodiscard]] int waitable_fd() const noexcept {
        return (channel_ != nullptr) ? channel_->read_fd() : -1;
    }

    /// Invoke from NetLoop readability callback before draining ShmRing frames.
    void acknowledge_wake() const noexcept {
        if (channel_ != nullptr) {
            channel_->drain();
        }
    }

    /// Wake a NetLoop-like object directly (e.g. calling loop.reactor().notify_wake()).
    template <typename NetLoopLike>
    void wake_net_loop(NetLoopLike& loop) const noexcept {
        if (channel_ != nullptr) {
            channel_->signal();
        }
        loop.reactor().notify_wake();
    }

private:
    ShmRing* ring_ = nullptr;
    const IpcWakeChannel* channel_ = nullptr;
};

/**
 * Alias for the v1.2 Anti-HOL IpcCommitterPump<MaxBatch> in <sluice/ipc/bridge.hpp>.
 */
template <std::size_t MaxBatch = 32u>
using AntiHolCommitterPump = IpcCommitterPump<MaxBatch>;

} // namespace ipc
} // namespace sluice

#endif // SLUICE_IPC_COMMITTER_PUMP_HPP
