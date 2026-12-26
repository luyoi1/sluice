#ifndef SLUICE_IPC_SHM_RING_HPP
#define SLUICE_IPC_SHM_RING_HPP

#include <sluice/ipc/config.hpp>
#include <sluice/ipc/shm_region.hpp>

#include <sluice/cxx/error.hpp>
#include <sluice/cxx/expected.hpp>
#include <sluice/cxx/span.hpp>

#include <atomic>
#include <cstddef>
#include <cstdint>
#include <cstring>

namespace sluice {
namespace ipc {

class NativeWakeEvent;

/**
 * 256-byte pointer-free shared-memory ring control header (4 x 64B cache lines).
 * Strict layout invariants prevent false sharing between producer and consumer
 * and ensure safe cross-process mapping with untrusted-peer validation.
 */
struct alignas(64) ShmRingHeader {
    // Line 0 [0..64): immutable metadata
    uint64_t magic;
    uint32_t version;
    uint32_t header_bytes;
    uint64_t data_capacity;
    uint64_t data_mask;
    uint32_t flags;
    uint32_t reserved0;
    uint8_t pad0[24];

    // Line 1 [64..128): producer-owned write hot line
    std::atomic<uint64_t> write_pos;
    std::atomic<uint32_t> producer_closed;
    std::atomic<uint32_t> producer_wake_seq;
    std::atomic<uint64_t> frames_committed;
    std::atomic<uint64_t> bytes_committed;
    uint8_t pad1[32];

    // Line 2 [128..192): consumer-owned write hot line
    std::atomic<uint64_t> read_pos;
    std::atomic<uint32_t> consumer_closed;
    std::atomic<uint32_t> consumer_wake_seq;
    std::atomic<uint64_t> frames_consumed;
    std::atomic<uint64_t> bytes_consumed;
    uint8_t pad2[32];

    // Line 3 [192..256): cold extension / epoch / peer liveness line
    // INVARIANT: NEVER touched by try_reserve / commit / try_peek / consume hot paths.
    std::atomic<uint64_t> epoch;                 // [192..200)
    std::atomic<uint32_t> producer_pid;          // [200..204)
    std::atomic<uint32_t> consumer_pid;          // [204..208)
    std::atomic<uint64_t> producer_heartbeat_ns; // [208..216)
    std::atomic<uint64_t> consumer_heartbeat_ns; // [216..224)
    std::atomic<uint32_t> reset_gen;             // [224..228)
    std::atomic<uint32_t> liveness_flags;        // [228..232)
    uint8_t pad3_reserved[24];                   // [232..256) reserved for v1.4.0, must be 0
};

static_assert(sizeof(ShmRingHeader) == kIpcHeaderBytes,
              "ShmRingHeader must be exactly 256 bytes");
static_assert(alignof(ShmRingHeader) == 64u,
              "ShmRingHeader must be 64-byte aligned");
static_assert(offsetof(ShmRingHeader, write_pos) == 64u,
              "ShmRingHeader::write_pos must start at cache line 1 (offset 64)");
static_assert(offsetof(ShmRingHeader, read_pos) == 128u,
              "ShmRingHeader::read_pos must start at cache line 2 (offset 128)");
static_assert(offsetof(ShmRingHeader, epoch) == 192u,
              "ShmRingHeader::epoch must start at cache line 3 (offset 192)");
static_assert(offsetof(ShmRingHeader, producer_pid) == 200u,
              "ShmRingHeader::producer_pid must be at offset 200");
static_assert(offsetof(ShmRingHeader, consumer_pid) == 204u,
              "ShmRingHeader::consumer_pid must be at offset 204");
static_assert(offsetof(ShmRingHeader, producer_heartbeat_ns) == 208u,
              "ShmRingHeader::producer_heartbeat_ns must be at offset 208");
static_assert(offsetof(ShmRingHeader, consumer_heartbeat_ns) == 216u,
              "ShmRingHeader::consumer_heartbeat_ns must be at offset 216");
static_assert(offsetof(ShmRingHeader, reset_gen) == 224u,
              "ShmRingHeader::reset_gen must be at offset 224");
static_assert(offsetof(ShmRingHeader, liveness_flags) == 228u,
              "ShmRingHeader::liveness_flags must be at offset 228");
static_assert(offsetof(ShmRingHeader, pad3_reserved) == 232u,
              "ShmRingHeader::pad3_reserved must be at offset 232");
static_assert(std::atomic<uint64_t>::is_always_lock_free,
              "std::atomic<uint64_t> must be lock-free for cross-process IPC");
static_assert(std::atomic<uint32_t>::is_always_lock_free,
              "std::atomic<uint32_t> must be lock-free for cross-process IPC");

struct FrameHeader {
    uint32_t payload_len;
    uint32_t frame_flags;
};

static_assert(sizeof(FrameHeader) == kFrameHeaderBytes,
              "FrameHeader must be exactly 8 bytes");

/**
 * Zero-copy lock-free SPSC variable-length framed ring buffer over shared memory.
 * - Zero heap allocation on try_reserve / commit / try_peek / consume.
 * - Contiguous payload slices via deterministic end-of-ring kFrameFlagSkipWrap marker.
 * - Untrusted-peer bounds & alignment verification on every read/write.
 * - Optional cross-process non-private futex wait/wake on Linux (zero hidden threads).
 */
class ShmRing {
public:
    struct Reservation {
        cxx::Span<std::byte> payload{};
        uint64_t start_w = 0u;
        uint64_t frame_offset = 0u;
        uint64_t next_write_pos = 0u;
        uint32_t payload_len = 0u;
        uint32_t user_flags = 0u;
        uint32_t skip_bytes = 0u;
        bool has_skip = false;
        bool active = false;

        [[nodiscard]] bool valid() const noexcept { return active; }
    };

    struct FrameView {
        cxx::Span<const std::byte> payload{};
        uint64_t next_read_pos = 0u;
        uint32_t payload_len = 0u;
        uint32_t user_flags = 0u;
        bool active = false;

        [[nodiscard]] bool valid() const noexcept { return active; }
    };

    ShmRing() noexcept = default;

    /// Compute total shared-memory bytes needed for a given power-of-two data capacity.
    /// Returns 0 on invalid capacity.
    [[nodiscard]] static constexpr uint64_t required_bytes(uint64_t data_capacity) noexcept {
        if (!is_power_of_two_u64(data_capacity) ||
            data_capacity < kIpcMinCapacity ||
            data_capacity > kIpcMaxCapacity) {
            return 0u;
        }
        return static_cast<uint64_t>(kIpcHeaderBytes) + data_capacity;
    }

    /// Initialize a fresh ShmRing inside a mapped region (must be >= 64B aligned and
    /// region_bytes >= required_bytes(cfg.data_capacity)).
    [[nodiscard]] SLUICE_IPC_API static cxx::Expected<ShmRing, cxx::Error>
    init(std::byte* region_base, std::size_t region_bytes, const IpcConfig& cfg) noexcept;

    [[nodiscard]] static cxx::Expected<ShmRing, cxx::Error>
    init(ShmRegion& region, const IpcConfig& cfg) noexcept {
        return init(region.data(), region.size(), cfg);
    }

    /// Attach to an already-initialized ShmRing in shared memory (validates magic,
    /// version, header_bytes, capacity power-of-two, mask, initialized flag, and region size).
    [[nodiscard]] SLUICE_IPC_API static cxx::Expected<ShmRing, cxx::Error>
    attach(std::byte* region_base, std::size_t region_bytes) noexcept;

    [[nodiscard]] static cxx::Expected<ShmRing, cxx::Error>
    attach(ShmRegion& region) noexcept {
        return attach(region.data(), region.size());
    }

    [[nodiscard]] bool valid() const noexcept {
        return hdr_ != nullptr && data_ != nullptr && capacity_ >= kIpcMinCapacity;
    }
    [[nodiscard]] explicit operator bool() const noexcept { return valid(); }
    [[nodiscard]] uint64_t capacity() const noexcept { return capacity_; }
    [[nodiscard]] uint64_t max_payload_bytes() const noexcept {
        return (capacity_ >= kIpcMinCapacity) ? ((capacity_ / 2u) - kFrameHeaderBytes) : 0u;
    }
    [[nodiscard]] bool shared_futex_enabled() const noexcept { return shared_futex_; }
    [[nodiscard]] bool uring_futex_enabled() const noexcept {
        return valid() && ((hdr_->flags & kIpcFlagUringFutex) != 0u);
    }

    /// Expose shared-memory futex words for Linux 6.7+ IORING_OP_FUTEX_WAIT (Contract A).
    [[nodiscard]] std::atomic<uint32_t>* producer_wake_seq_ptr() noexcept {
        return valid() ? &hdr_->producer_wake_seq : nullptr;
    }
    [[nodiscard]] std::atomic<uint32_t>* consumer_wake_seq_ptr() noexcept {
        return valid() ? &hdr_->consumer_wake_seq : nullptr;
    }

    /// Lock-free Dekker readiness predicate: returns true iff unread bytes exist,
    /// producer has closed, or header pointers are invalid/corrupted (caller should wake & inspect).
    [[nodiscard]] bool is_readable_or_closed() const noexcept {
        if (SLUICE_IPC_UNLIKELY(!valid())) {
            return true;
        }
        const uint64_t r = hdr_->read_pos.load(std::memory_order_relaxed);
        const uint64_t w = hdr_->write_pos.load(std::memory_order_acquire);
        if (w != r) {
            return true;
        }
        return hdr_->producer_closed.load(std::memory_order_acquire) != 0u;
    }

    /// Lock-free Dekker readiness predicate for producer writability: returns true iff
    /// consumer has closed, header pointers are invalid/corrupted, min_free_bytes > capacity()/2,
    /// or contiguous/wraparound free bytes are >= required bytes (caller should wake & inspect).
    [[nodiscard]] bool is_writable_or_closed(uint64_t min_free_bytes) const noexcept {
        if (SLUICE_IPC_UNLIKELY(!valid() || min_free_bytes > (capacity_ / 2u))) {
            return true;
        }
        if (hdr_->consumer_closed.load(std::memory_order_acquire) != 0u) {
            return true;
        }
        const uint64_t w = hdr_->write_pos.load(std::memory_order_relaxed);
        const uint64_t r = hdr_->read_pos.load(std::memory_order_acquire);
        if (SLUICE_IPC_UNLIKELY(w < r || (w - r) > capacity_ ||
                                (w & 7ULL) != 0u || (r & 7ULL) != 0u ||
                                w > (UINT64_MAX - capacity_))) {
            return true;
        }
        const uint64_t free_bytes = capacity_ - (w - r);
        const uint64_t tail = capacity_ - (w & mask_);
        const uint64_t needed = (min_free_bytes <= tail) ? min_free_bytes : (tail + min_free_bytes);
        return free_bytes >= needed;
    }

    /// Producer: reserve a contiguous zero-copy payload slice of `len` bytes.
    /// Returns Error::engine_closing if consumer closed, Error::invalid_arg on invalid
    /// flags/length (aligned_frame_total(len) must be <= capacity()/2 for deadlock-free
    /// contiguous wraparound), Error::internal on corrupted peer state, Error::busy if full.
    [[nodiscard]] cxx::Expected<Reservation, cxx::Error>
    try_reserve(uint32_t len, uint32_t user_flags = 0u) noexcept {
        if (SLUICE_IPC_UNLIKELY(!valid())) {
            return cxx::Error::invalid_arg;
        }
        if (SLUICE_IPC_UNLIKELY(hdr_->consumer_closed.load(std::memory_order_acquire) != 0u)) {
            return cxx::Error::engine_closing;
        }
        const uint64_t total = aligned_frame_total(len);
        if (SLUICE_IPC_UNLIKELY((user_flags & kFrameFlagSkipWrap) != 0u ||
                                total > (capacity_ / 2u))) {
            return cxx::Error::invalid_arg;
        }

        const uint64_t w = hdr_->write_pos.load(std::memory_order_relaxed);
        const uint64_t r = hdr_->read_pos.load(std::memory_order_acquire);
        if (SLUICE_IPC_UNLIKELY(w < r || (w - r) > capacity_ ||
                                (w & 7ULL) != 0u || (r & 7ULL) != 0u ||
                                w > (UINT64_MAX - capacity_))) {
            return cxx::Error::internal;
        }

        const uint64_t offset = w & mask_;
        const uint64_t tail = capacity_ - offset;
        const uint64_t free_bytes = capacity_ - (w - r);

        Reservation res{};
        res.start_w = w;
        res.payload_len = len;
        res.user_flags = user_flags;

        if (total <= tail) {
            if (free_bytes < total) {
                return cxx::Error::busy;
            }
            res.frame_offset = offset;
            res.next_write_pos = w + total;
            res.skip_bytes = 0u;
            res.has_skip = false;
            res.payload = cxx::Span<std::byte>(data_ + offset + kFrameHeaderBytes, len);
        } else {
            const uint64_t skip_bytes = tail;
            if (free_bytes < skip_bytes + total) {
                return cxx::Error::busy;
            }
            res.frame_offset = 0u;
            res.next_write_pos = w + skip_bytes + total;
            res.skip_bytes = static_cast<uint32_t>(skip_bytes);
            res.has_skip = true;
            res.payload = cxx::Span<std::byte>(data_ + kFrameHeaderBytes, len);
        }
        res.active = true;
        return res;
    }

    /// Producer: atomically publish a previously reserved frame (and optional skip marker).
    void commit(Reservation& res) noexcept {
        if (SLUICE_IPC_UNLIKELY(!valid() || !res.active)) {
            return;
        }
        if (res.has_skip) {
            FrameHeader skip_hdr{};
            skip_hdr.payload_len = res.skip_bytes - kFrameHeaderBytes;
            skip_hdr.frame_flags = kFrameFlagSkipWrap;
            std::memcpy(data_ + (res.start_w & mask_), &skip_hdr, sizeof(skip_hdr));
        }
        FrameHeader fh{};
        fh.payload_len = res.payload_len;
        fh.frame_flags = res.user_flags;
        std::memcpy(data_ + res.frame_offset, &fh, sizeof(fh));

        hdr_->frames_committed.store(
            hdr_->frames_committed.load(std::memory_order_relaxed) + 1u,
            std::memory_order_relaxed);
        hdr_->bytes_committed.store(
            hdr_->bytes_committed.load(std::memory_order_relaxed) + res.payload_len,
            std::memory_order_relaxed);
        hdr_->write_pos.store(res.next_write_pos, std::memory_order_release);
        res.active = false;

        if (shared_futex_) {
            std::atomic_thread_fence(std::memory_order_seq_cst);
            if ((hdr_->producer_wake_seq.load(std::memory_order_relaxed) & 1u) != 0u) {
                notify_producer_wake();
            }
        }
        if (SLUICE_IPC_UNLIKELY(wake_write_fd_ >= 0)) {
            notify_wake_fd();
        }
    }

    /// Consumer: peek the next contiguous frame without copying.
    /// Automatically skips at most one valid kFrameFlagSkipWrap marker.
    /// Returns Error::engine_closing on EOF (ring empty + producer closed),
    /// Error::busy if ring currently empty, Error::internal on corrupted peer header/frame.
    [[nodiscard]] cxx::Expected<FrameView, cxx::Error> try_peek() noexcept {
        if (SLUICE_IPC_UNLIKELY(!valid())) {
            return cxx::Error::invalid_arg;
        }

        uint64_t r = hdr_->read_pos.load(std::memory_order_relaxed);
        uint64_t w = hdr_->write_pos.load(std::memory_order_acquire);
        if (SLUICE_IPC_UNLIKELY(w < r || (w - r) > capacity_ ||
                                (w & 7ULL) != 0u || (r & 7ULL) != 0u)) {
            return cxx::Error::internal;
        }

        for (uint32_t attempt = 0u; attempt < 2u; ++attempt) {
            if (r == w) {
                if (attempt > 0u) {
                    // Skip marker was committed without a trailing frame (protocol violation).
                    return cxx::Error::internal;
                }
                if (hdr_->producer_closed.load(std::memory_order_acquire) != 0u) {
                    // Re-load write_pos after observing producer_closed (synchronized-with
                    // close_producer()'s release, which happens-after the final commit()).
                    w = hdr_->write_pos.load(std::memory_order_acquire);
                    if (SLUICE_IPC_UNLIKELY(w < r || (w - r) > capacity_ ||
                                            (w & 7ULL) != 0u)) {
                        return cxx::Error::internal;
                    }
                    if (r == w) {
                        return cxx::Error::engine_closing;
                    }
                } else {
                    return cxx::Error::busy;
                }
            }
            const uint64_t avail = w - r;
            if (SLUICE_IPC_UNLIKELY(avail < kFrameHeaderBytes)) {
                return cxx::Error::internal;
            }

            const uint64_t offset = r & mask_;
            const uint64_t tail = capacity_ - offset;
            FrameHeader fh{};
            std::memcpy(&fh, data_ + offset, sizeof(fh));

            if ((fh.frame_flags & kFrameFlagSkipWrap) != 0u) {
                if (SLUICE_IPC_UNLIKELY(attempt > 0u)) {
                    // Two consecutive skip markers are illegal.
                    return cxx::Error::internal;
                }
                const uint64_t skip_total =
                    static_cast<uint64_t>(kFrameHeaderBytes) + static_cast<uint64_t>(fh.payload_len);
                if (SLUICE_IPC_UNLIKELY(skip_total != tail || skip_total > avail)) {
                    return cxx::Error::internal;
                }
                r += skip_total;
                continue;
            }

            const uint64_t total = aligned_frame_total(fh.payload_len);
            if (SLUICE_IPC_UNLIKELY(total > tail || total > avail)) {
                return cxx::Error::internal;
            }

            FrameView fv{};
            fv.payload = cxx::Span<const std::byte>(data_ + offset + kFrameHeaderBytes, fh.payload_len);
            fv.next_read_pos = r + total;
            fv.payload_len = fh.payload_len;
            fv.user_flags = fh.frame_flags;
            fv.active = true;
            return fv;
        }
        return cxx::Error::internal;
    }

    /// Consumer: release a peeked frame and advance read_pos atomically.
    void consume(FrameView& fv) noexcept {
        if (SLUICE_IPC_UNLIKELY(!valid() || !fv.active)) {
            return;
        }
        hdr_->frames_consumed.store(
            hdr_->frames_consumed.load(std::memory_order_relaxed) + 1u,
            std::memory_order_relaxed);
        hdr_->bytes_consumed.store(
            hdr_->bytes_consumed.load(std::memory_order_relaxed) + fv.payload_len,
            std::memory_order_relaxed);
        hdr_->read_pos.store(fv.next_read_pos, std::memory_order_release);
        fv.active = false;

        if (shared_futex_) {
            std::atomic_thread_fence(std::memory_order_seq_cst);
            if ((hdr_->consumer_wake_seq.load(std::memory_order_relaxed) & 1u) != 0u) {
                notify_consumer_wake();
            }
        }
        if (SLUICE_IPC_UNLIKELY(wake_write_fd_ >= 0)) {
            notify_wake_fd();
        }
    }

    /// Producer: signal EOF to consumer and wake any blocked wait_readable().
    SLUICE_IPC_API void close_producer() noexcept;

    /// Consumer: signal disconnect to producer and wake any blocked wait_writable().
    SLUICE_IPC_API void close_consumer() noexcept;

    /// Consumer: block until ring is readable, producer closes, or timeout_ns elapses.
    /// Returns Status::ok() when readable or producer closed; Error::timeout on timeout.
    [[nodiscard]] SLUICE_IPC_API cxx::Status wait_readable(uint64_t timeout_ns) noexcept;

    /// Producer: block until ring has at least `min_free_bytes` available, consumer closes,
    /// or timeout_ns elapses. Returns Status::ok() on space/close; Error::timeout on timeout.
    [[nodiscard]] SLUICE_IPC_API cxx::Status
    wait_writable(uint64_t min_free_bytes, uint64_t timeout_ns) noexcept;

    /// Attach process-local non-blocking wake fds (e.g. Linux eventfd or POSIX pipe)
    /// triggered independently on commit/consume/close. Pass -1 to detach.
    [[nodiscard]] SLUICE_IPC_API cxx::Status
    set_wake_fds(int wake_write_fd, int wake_read_fd) noexcept;

    /// Attach non-owning native cross-process wake events (Win32 named CreateEventW pair:
    /// prod_wake for producer->consumer wait_readable, cons_wake for consumer->producer
    /// wait_writable). Pass nullptr to detach. On POSIX, returns ok iff both are nullptr.
    [[nodiscard]] SLUICE_IPC_API cxx::Status
    set_native_wake_events(const NativeWakeEvent* prod_wake,
                           const NativeWakeEvent* cons_wake) noexcept;

    [[nodiscard]] int wake_write_fd() const noexcept { return wake_write_fd_; }
    [[nodiscard]] int wake_read_fd() const noexcept { return wake_read_fd_; }

    /// Cold-path Line 3 peer registration (stores OS PID and sets Registered bit).
    [[nodiscard]] SLUICE_IPC_API cxx::Status
    register_peer(PeerRole role, uint32_t pid) noexcept;

    /// Cold-path Line 3 monotonic heartbeat timestamp update (nanoseconds).
    [[nodiscard]] SLUICE_IPC_API cxx::Status
    touch_heartbeat(PeerRole role, uint64_t now_ns) noexcept;

    /// Cold-path peer crash handler: marks Dead bit in Line 3 and closes that side
    /// to wake any blocked waiters with Error::engine_closing.
    [[nodiscard]] SLUICE_IPC_API cxx::Status
    mark_peer_dead(PeerRole role) noexcept;

    /// Cold-path caller-quiesced orphan recovery: clears ring pointers, closed bits,
    /// wake sequences, counters, and all Line 3 peer metadata, then increments
    /// reset_gen and release-increments epoch so the ShmRegion can be reused safely.
    [[nodiscard]] SLUICE_IPC_API cxx::Status reset_epoch() noexcept;

    /// Capture a point-in-time statistics snapshot.
    [[nodiscard]] SLUICE_IPC_API cxx::Expected<IpcStats, cxx::Error> stats() const noexcept;

private:
    ShmRing(ShmRingHeader* hdr, std::byte* data, uint64_t cap, bool shared_futex) noexcept
        : hdr_(hdr), data_(data), capacity_(cap), mask_(cap - 1u), shared_futex_(shared_futex) {}

    SLUICE_IPC_API void notify_producer_wake() noexcept;
    SLUICE_IPC_API void notify_consumer_wake() noexcept;
    SLUICE_IPC_API void notify_wake_fd() noexcept;

    ShmRingHeader* hdr_ = nullptr;
    std::byte* data_ = nullptr;
    uint64_t capacity_ = 0u;
    uint64_t mask_ = 0u;
    bool shared_futex_ = false;
    int wake_write_fd_ = -1;
    int wake_read_fd_ = -1;
#if defined(_WIN32)
    void* win32_prod_wake_handle_ = nullptr;
    void* win32_cons_wake_handle_ = nullptr;
#endif
};

} // namespace ipc
} // namespace sluice

#endif // SLUICE_IPC_SHM_RING_HPP
