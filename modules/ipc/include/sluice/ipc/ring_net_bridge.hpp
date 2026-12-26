#ifndef SLUICE_IPC_RING_NET_BRIDGE_HPP
#define SLUICE_IPC_RING_NET_BRIDGE_HPP

#include <sluice/ipc/committer_pump.hpp>
#include <sluice/ipc/config.hpp>
#include <sluice/ipc/sharded_channel.hpp>
#include <sluice/ipc/shm_ring.hpp>

#include <sluice/cxx/error.hpp>
#include <sluice/cxx/expected.hpp>

#include <atomic>
#include <cstddef>
#include <cstdint>

namespace sluice {
namespace ipc {

// CRITICAL Contract A invariant:
// IORING_OP_FUTEX_WAIT (opcode 51) MUST use FUTEX2_SIZE_U32 (0x02) WITHOUT
// FUTEX2_PRIVATE (0x80) so cross-process shared-memory futex hash buckets match.
inline constexpr uint32_t kIpcFutex2SizeU32 = 0x02u;

/**
 * Cross-platform native wakeup event (Contract B.4):
 * - Windows: named CreateEventW (auto-reset, Local\\<name>), eliminates Sleep(1) polling.
 * - POSIX:   non-blocking CLOEXEC pipe() with INT32_MAX-clamped poll() and non-blocking drain.
 */
class NativeWakeEvent {
public:
    NativeWakeEvent() noexcept = default;
    NativeWakeEvent(const NativeWakeEvent&) = delete;
    NativeWakeEvent& operator=(const NativeWakeEvent&) = delete;

    NativeWakeEvent(NativeWakeEvent&& other) noexcept
        : handle_(other.handle_), fd_read_(other.fd_read_), fd_write_(other.fd_write_) {
        other.handle_ = nullptr;
        other.fd_read_ = -1;
        other.fd_write_ = -1;
    }

    NativeWakeEvent& operator=(NativeWakeEvent&& other) noexcept {
        if (this != &other) {
            close();
            handle_ = other.handle_;
            fd_read_ = other.fd_read_;
            fd_write_ = other.fd_write_;
            other.handle_ = nullptr;
            other.fd_read_ = -1;
            other.fd_write_ = -1;
        }
        return *this;
    }

    ~NativeWakeEvent() noexcept {
        close();
    }

    /// Create or open a named Win32 CreateEventW (returns Error::invalid_arg on POSIX;
    /// POSIX callers use create_posix_pipe() or IpcWakeChannel + ShmHandshake SCM_RIGHTS).
    [[nodiscard]] SLUICE_IPC_API static cxx::Expected<NativeWakeEvent, cxx::Error>
    open_named_win32(const char* name) noexcept;

    /// Create or open the normative Win32 cross-process named auto-reset event pair
    /// for a shared-memory ring (`Local\<trimmed>.prod` and `Local\<trimmed>.cons`).
    /// Returns Error::invalid_arg on POSIX or on invalid shm_name.
    [[nodiscard]] SLUICE_IPC_API static cxx::Status
    open_ring_pair_win32(const char* shm_name,
                         NativeWakeEvent& out_prod,
                         NativeWakeEvent& out_cons) noexcept;

    /// Create a POSIX non-blocking CLOEXEC pipe wake event (returns Error::invalid_arg on Win32).
    [[nodiscard]] SLUICE_IPC_API static cxx::Expected<NativeWakeEvent, cxx::Error>
    create_posix_pipe() noexcept;

    /// Signal the native event (Win32 SetEvent / POSIX non-blocking write).
    SLUICE_IPC_API void signal() const noexcept;

    /// Wait up to timeout_ns for the native event (Win32 WaitForSingleObject / POSIX poll).
    [[nodiscard]] SLUICE_IPC_API cxx::Status wait(uint64_t timeout_ns) const noexcept;

    [[nodiscard]] void* native_handle() const noexcept { return handle_; }
    [[nodiscard]] bool valid() const noexcept { return handle_ != nullptr || fd_read_ >= 0; }
    SLUICE_IPC_API void close() noexcept;

private:
    NativeWakeEvent(void* handle, int rfd, int wfd) noexcept
        : handle_(handle), fd_read_(rfd), fd_write_(wfd) {}

    void* handle_ = nullptr;
    int fd_read_ = -1;
    int fd_write_ = -1;
};

/**
 * Contract A header-only zero-link-coupling bridge uniting NetLoop (io_uring / epoll / kqueue)
 * with ShmRing wakeup without requiring Sluice::ipc to link Sluice::net.
 *
 * Runtime dispatch:
 * - If NetLoopLike::reactor().uring_capabilities().has_futex_wait is true (Linux 6.7+):
 *   arms ShmRingHeader::{producer,consumer}_wake_seq via Dekker fence and submits
 *   IORING_OP_FUTEX_WAIT (FUTEX2_SIZE_U32, non-private) with 0 eventfds and 0 threads.
 * - Otherwise: transparently falls back to v1.2 IpcWakeChannel (eventfd/pipe).
 */
class ShmRingNetBridge {
public:
    enum class WakeMode : uint8_t {
        none           = 0u,
        uring_futex    = 1u,
        eventfd_pipe   = 2u,
    };

    enum class ArmOutcome : uint8_t {
        ready_now = 0u, // Ring already readable/closed (or -EAGAIN inline recheck); do not suspend
        armed     = 1u, // SQE or fallback wake armed; caller may suspend on NetLoop
    };

    ShmRingNetBridge() noexcept = default;

    template <typename NetLoopLike>
    [[nodiscard]] static WakeMode select_mode(const NetLoopLike& loop) noexcept {
        if (loop.reactor().uring_capabilities().has_futex_wait) {
            return WakeMode::uring_futex;
        }
        return WakeMode::eventfd_pipe;
    }

    /// Arm the Dekker waiter bit on `wake_seq_word` and return the armed odd sequence value
    /// to pass as `val` into `IORING_OP_FUTEX_WAIT` (with mask = 0xFFFFFFFF, flags = FUTEX2_SIZE_U32).
    [[nodiscard]] static uint32_t arm_futex_wait_seq(std::atomic<uint32_t>& wake_seq) noexcept {
        uint32_t seq = wake_seq.load(std::memory_order_acquire);
        for (;;) {
            if ((seq & 1u) != 0u) {
                std::atomic_thread_fence(std::memory_order_seq_cst);
                return seq;
            }
            const uint32_t armed = seq + 1u;
            if (wake_seq.compare_exchange_weak(
                    seq, armed, std::memory_order_seq_cst, std::memory_order_acquire)) {
                std::atomic_thread_fence(std::memory_order_seq_cst);
                return armed;
            }
        }
    }

    /// Submit a zero-eventfd IORING_OP_FUTEX_WAIT on `ring` if supported by `loop`,
    /// else fall back to `fallback_wake` eventfd/pipe readiness wait.
    ///
    /// Dekker safety invariant:
    ///   1. Fast-path check `is_ready_fn()` before arming.
    ///   2. `arm_futex_wait_seq()` sets odd waiter bit + `seq_cst` fence.
    ///   3. Mandatory post-arm `is_ready_fn()` recheck prevents lost wakeup on already-ready ring.
    ///   4. Populates `op` (`kind = IoOpKind::futex_wait (12)`, `flags = kIpcFutex2SizeU32`,
    ///      `buf_ptr`, `buf_len = expected`) and calls `loop.reactor().arm_futex_wait(&op)`.
    ///   5. On inline `-EAGAIN` (`Error::busy`), loops to recheck `is_ready_fn()` and re-arm.
    template <typename NetLoopLike, typename IoOpNodeLike, typename ReadyPred>
    [[nodiscard]] cxx::Expected<ArmOutcome, cxx::Error> arm_readable_wait(
        NetLoopLike& loop,
        ShmRing& ring,
        std::atomic<uint32_t>* producer_wake_seq,
        IoOpNodeLike& op,
        ReadyPred&& is_ready_fn,
        const IpcWakeChannel* fallback_wake = nullptr) noexcept {
        if (!ring.valid() || producer_wake_seq == nullptr) {
            return cxx::Error::invalid_arg;
        }
        if (is_ready_fn()) {
            return ArmOutcome::ready_now;
        }
        mode_ = select_mode(loop);
        if (mode_ == WakeMode::uring_futex) {
            constexpr uint32_t kMaxInlineBusyRetries = 8u;
            for (uint32_t attempt = 0u; attempt < kMaxInlineBusyRetries; ++attempt) {
                const uint32_t expected = arm_futex_wait_seq(*producer_wake_seq);
                // Mandatory Dekker post-arm recheck (prevents lost wakeup if producer published
                // concurrently before or during arm_futex_wait_seq).
                if (is_ready_fn()) {
                    return ArmOutcome::ready_now;
                }
                op.kind = static_cast<decltype(op.kind)>(12u); // IoOpKind::futex_wait
                op.flags = static_cast<decltype(op.flags)>(kIpcFutex2SizeU32);
                op.buf_ptr = reinterpret_cast<void*>(producer_wake_seq);
                op.buf_len = static_cast<decltype(op.buf_len)>(expected);
                if (loop.reactor().arm_futex_wait(&op)) {
                    return ArmOutcome::armed;
                }
                // Inline completion / -EAGAIN race: re-check ring readiness before retrying/failing.
                if (is_ready_fn()) {
                    return ArmOutcome::ready_now;
                }
                if (op.result_err != cxx::Error::busy) {
                    return op.result_err;
                }
            }
            return cxx::Error::busy;
        }
        if (fallback_wake == nullptr || !fallback_wake->valid()) {
            return cxx::Error::invalid_arg;
        }
        const cxx::Status st = ring.set_wake_fds(fallback_wake->write_fd(), fallback_wake->read_fd());
        if (!st) {
            return st.error();
        }
        return is_ready_fn() ? ArmOutcome::ready_now : ArmOutcome::armed;
    }

    /// Convenience overload using ShmRing::producer_wake_seq_ptr() & is_readable_or_closed().
    template <typename NetLoopLike, typename IoOpNodeLike>
    [[nodiscard]] cxx::Expected<ArmOutcome, cxx::Error> arm_readable_wait(
        NetLoopLike& loop,
        ShmRing& ring,
        IoOpNodeLike& op,
        const IpcWakeChannel* fallback_wake = nullptr) noexcept {
        return arm_readable_wait(
            loop,
            ring,
            ring.producer_wake_seq_ptr(),
            op,
            [&ring]() noexcept { return ring.is_readable_or_closed(); },
            fallback_wake);
    }

    /// Submit a zero-eventfd IORING_OP_FUTEX_WAIT for producer writability on `ring`
    /// (`consumer_wake_seq`) if supported by `loop`, else fall back to `fallback_wake`.
    template <typename NetLoopLike, typename IoOpNodeLike, typename ReadyPred>
    [[nodiscard]] cxx::Expected<ArmOutcome, cxx::Error> arm_writable_wait(
        NetLoopLike& loop,
        ShmRing& ring,
        std::atomic<uint32_t>* consumer_wake_seq,
        IoOpNodeLike& op,
        ReadyPred&& is_ready_fn,
        const IpcWakeChannel* fallback_wake = nullptr) noexcept {
        if (!ring.valid() || consumer_wake_seq == nullptr) {
            return cxx::Error::invalid_arg;
        }
        if (is_ready_fn()) {
            return ArmOutcome::ready_now;
        }
        mode_ = select_mode(loop);
        if (mode_ == WakeMode::uring_futex) {
            constexpr uint32_t kMaxInlineBusyRetries = 8u;
            for (uint32_t attempt = 0u; attempt < kMaxInlineBusyRetries; ++attempt) {
                const uint32_t expected = arm_futex_wait_seq(*consumer_wake_seq);
                // Mandatory Dekker post-arm recheck (prevents lost wakeup if consumer consumed
                // or closed concurrently before or during arm_futex_wait_seq).
                if (is_ready_fn()) {
                    return ArmOutcome::ready_now;
                }
                op.kind = static_cast<decltype(op.kind)>(12u); // IoOpKind::futex_wait
                op.flags = static_cast<decltype(op.flags)>(kIpcFutex2SizeU32);
                op.buf_ptr = reinterpret_cast<void*>(consumer_wake_seq);
                op.buf_len = static_cast<decltype(op.buf_len)>(expected);
                if (loop.reactor().arm_futex_wait(&op)) {
                    return ArmOutcome::armed;
                }
                // Inline completion / -EAGAIN race: re-check ring writability before retrying/failing.
                if (is_ready_fn()) {
                    return ArmOutcome::ready_now;
                }
                if (op.result_err != cxx::Error::busy) {
                    return op.result_err;
                }
            }
            return cxx::Error::busy;
        }
        if (fallback_wake == nullptr || !fallback_wake->valid()) {
            return cxx::Error::invalid_arg;
        }
        const cxx::Status st = ring.set_wake_fds(fallback_wake->write_fd(), fallback_wake->read_fd());
        if (!st) {
            return st.error();
        }
        return is_ready_fn() ? ArmOutcome::ready_now : ArmOutcome::armed;
    }

    /// Convenience overload using ShmRing::consumer_wake_seq_ptr() & is_writable_or_closed(min_free_bytes).
    template <typename NetLoopLike, typename IoOpNodeLike>
    [[nodiscard]] cxx::Expected<ArmOutcome, cxx::Error> arm_writable_wait(
        NetLoopLike& loop,
        ShmRing& ring,
        uint64_t min_free_bytes,
        IoOpNodeLike& op,
        const IpcWakeChannel* fallback_wake = nullptr) noexcept {
        if (!ring.valid() || min_free_bytes > (ring.capacity() / 2u)) {
            return cxx::Error::invalid_arg;
        }
        return arm_writable_wait(
            loop,
            ring,
            ring.consumer_wake_seq_ptr(),
            op,
            [&ring, min_free_bytes]() noexcept { return ring.is_writable_or_closed(min_free_bytes); },
            fallback_wake);
    }

    [[nodiscard]] WakeMode mode() const noexcept { return mode_; }

private:
    WakeMode mode_ = WakeMode::none;
};

/**
 * Header-only, zero-link-coupling batch bridge uniting ShmShardedChannel<NumShards>
 * with NetLoop (io_uring IORING_OP_FUTEX_WAIT or epoll/kqueue IpcWakeChannel fallback).
 *
 * Strictly zero `#include <sluice/net/...>`, zero heap allocations, `-fno-exceptions -fno-rtti`.
 * Dead shards (`ch.dead_mask()`) are unconditionally skipped and never block healthy shards.
 */
template <std::size_t NumShards>
class ShmShardedNetBridge {
    static_assert(NumShards >= 1u && NumShards <= 64u,
                  "ShmShardedNetBridge NumShards must be in [1, 64]");

public:
    using WakeMode = ShmRingNetBridge::WakeMode;

    struct BatchArmResult {
        uint64_t ready_mask = 0u;
        uint64_t armed_mask = 0u;
        uint64_t skipped_dead_mask = 0u;
        WakeMode mode = WakeMode::none;
    };

    ShmShardedNetBridge() noexcept = default;
    ShmShardedNetBridge(const ShmShardedNetBridge&) = delete;
    ShmShardedNetBridge& operator=(const ShmShardedNetBridge&) = delete;

    [[nodiscard]] static constexpr std::size_t shard_count() noexcept { return NumShards; }

    /// Batch-arm all live, non-dead, currently-unarmed shards in `ch` for readability.
    ///
    /// - Linux 6.7+ (`has_futex_wait == true`): executes Dekker `arm_futex_wait_seq()` +
    ///   mandatory post-arm `is_readable_or_closed()` recheck and submits `IORING_OP_FUTEX_WAIT`
    ///   for every unarmed live shard in one pass (0 eventfds).
    /// - Fallback (`has_futex_wait == false`): binds `fallback_wakes[i]` (`IpcWakeChannel`)
    ///   on each unarmed live shard.
    template <typename NetLoopLike, typename IoOpNodeLike>
    [[nodiscard]] cxx::Expected<BatchArmResult, cxx::Error> arm_all_readable(
        NetLoopLike& loop,
        ShmShardedChannel<NumShards>& ch,
        IoOpNodeLike (&ops)[NumShards],
        const IpcWakeChannel* fallback_wakes = nullptr) noexcept {
        const uint64_t active = ch.active_mask();
        const uint64_t dead = ch.dead_mask();
        const uint64_t live = active & ~dead;

        // Disarm any bit corresponding to shards that became dead or inactive.
        armed_mask_ &= live;

        BatchArmResult out{};
        out.skipped_dead_mask = active & dead;
        out.mode = ShmRingNetBridge::select_mode(loop);

        for (std::size_t i = 0u; i < NumShards; ++i) {
            const uint64_t bit = uint64_t{1u} << i;
            if ((live & bit) == 0u) {
                continue;
            }
            if ((armed_mask_ & bit) != 0u) {
                out.armed_mask |= bit;
                continue;
            }
            ShmRing* const ring = ch.shard(i);
            if (ring == nullptr || !ring->valid()) {
                continue;
            }
            const IpcWakeChannel* const fb =
                (fallback_wakes != nullptr) ? &fallback_wakes[i] : nullptr;
            auto arm_res = bridges_[i].arm_readable_wait(loop, *ring, ops[i], fb);
            if (!arm_res) {
                return arm_res.error();
            }
            if (*arm_res == ShmRingNetBridge::ArmOutcome::ready_now) {
                out.ready_mask |= bit;
            } else {
                armed_mask_ |= bit;
                out.armed_mask |= bit;
            }
        }
        return out;
    }

    void on_shard_woken(std::size_t idx) noexcept {
        if (idx < NumShards) {
            armed_mask_ &= ~(uint64_t{1u} << idx);
        }
    }

    void disarm_dead_shards(uint64_t dead_mask) noexcept {
        armed_mask_ &= ~dead_mask;
    }

    [[nodiscard]] uint64_t armed_mask() const noexcept { return armed_mask_; }

private:
    ShmRingNetBridge bridges_[NumShards]{};
    uint64_t         armed_mask_ = 0u;
};

} // namespace ipc
} // namespace sluice

#endif // SLUICE_IPC_RING_NET_BRIDGE_HPP
