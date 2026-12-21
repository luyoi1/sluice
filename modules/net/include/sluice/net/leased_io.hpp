#ifndef SLUICE_NET_LEASED_IO_HPP
#define SLUICE_NET_LEASED_IO_HPP

#include <sluice/cxx/coro.hpp>
#include <sluice/cxx/expected.hpp>
#include <sluice/cxx/gate.hpp>
#include <sluice/cxx/span.hpp>
#include <sluice/net/config.hpp>
#include <sluice/net/net_loop.hpp>
#include <sluice/net/stream_socket.hpp>
#include <sluice/net/udp.hpp>

#include <atomic>
#include <cassert>
#include <cstddef>
#include <cstdint>
#include <memory>
#include <new>
#include <utility>

namespace sluice {
namespace net {

/**
 * Zero-heap-allocation fixed-size slab pool safe across T_reactor and Engine workers.
 * Note: alignas(64) fits within cxx::coro::kMaxFrameAlignment, though callers typically
 * keep FixedSlabPool long-lived outside coroutine frames and pass it by reference.
 */
template <std::size_t SlabBytes, std::size_t SlabCount>
class FixedSlabPool {
    static constexpr std::size_t kMaxSizeT = ~static_cast<std::size_t>(0u);
    static_assert(SlabBytes >= sizeof(void*), "SlabBytes must fit an intrusive free-list pointer");
    static_assert(SlabCount >= 1u, "SlabCount must be >= 1");
    static_assert(SlabBytes <= kMaxSizeT - 63u,
                  "FixedSlabPool SlabBytes alignment stride overflows size_t");

    static constexpr std::size_t kSlabStride = (SlabBytes + 63u) & ~static_cast<std::size_t>(63u);
    static_assert(kSlabStride >= SlabBytes && SlabCount <= kMaxSizeT / kSlabStride,
                  "FixedSlabPool storage size (SlabCount * kSlabStride) overflows size_t");

public:
    FixedSlabPool() noexcept {
        for (std::size_t i = SlabCount; i > 0u; --i) {
            std::byte* const slot = storage_ + (i - 1u) * kSlabStride;
            ::new (static_cast<void*>(slot)) void*(free_head_);
            free_head_ = slot;
        }
    }

    FixedSlabPool(const FixedSlabPool&) = delete;
    FixedSlabPool& operator=(const FixedSlabPool&) = delete;
    FixedSlabPool(FixedSlabPool&&) = delete;
    FixedSlabPool& operator=(FixedSlabPool&&) = delete;

    ~FixedSlabPool() noexcept {
        cxx::coro::detail::SpinLockGuard lk(lock_);
        if (in_use_ != 0u) {
            cxx::detail::fatal_dtor_error("FixedSlabPool", cxx::Error::busy);
        }
    }

    [[nodiscard]] std::byte* allocate() noexcept {
        cxx::coro::detail::SpinLockGuard lk(lock_);
        if (free_head_ == nullptr) {
            return nullptr;
        }
        std::byte* const p = static_cast<std::byte*>(free_head_);
        free_head_ = *reinterpret_cast<void**>(p);
        ++in_use_;
        return p;
    }

    void deallocate(std::byte* p) noexcept {
        if (p == nullptr) {
            return;
        }
        cxx::coro::detail::SpinLockGuard lk(lock_);
        assert(in_use_ > 0u && "FixedSlabPool::deallocate underflow");
        ::new (static_cast<void*>(p)) void*(free_head_);
        free_head_ = p;
        --in_use_;
    }

    static void release_trampoline(void* ctx, std::byte* p) noexcept {
        static_cast<FixedSlabPool*>(ctx)->deallocate(p);
    }

    [[nodiscard]] std::size_t in_use() const noexcept {
        cxx::coro::detail::SpinLockGuard lk(lock_);
        return in_use_;
    }

    [[nodiscard]] static constexpr std::size_t slab_bytes() noexcept { return SlabBytes; }
    [[nodiscard]] static constexpr std::size_t capacity() noexcept { return SlabCount; }

private:
    alignas(64) std::byte    storage_[SlabCount * kSlabStride]{};
    mutable std::atomic_flag lock_ = ATOMIC_FLAG_INIT;
    void*                    free_head_ = nullptr;
    std::size_t              in_use_ = 0u;
};

/**
 * RAII bundle coupling a FixedSlabPool slab and a Sluice ByteGate Lease.
 * Destruction returns the slab BEFORE releasing the ByteGate lease so peak memory
 * can never exceed the ByteGate capacity even under concurrent wakeups.
 */
class LeasedBuf {
public:
    using ReleaseFn = void (*)(void* pool_ctx, std::byte* ptr) noexcept;

    LeasedBuf() noexcept = default;

    LeasedBuf(std::byte* data,
              std::size_t capacity,
              ReleaseFn release_fn,
              void* pool_ctx,
              cxx::Lease&& lease) noexcept
        : data_(data),
          capacity_(capacity),
          size_(0u),
          release_fn_(release_fn),
          pool_ctx_(pool_ctx),
          lease_(std::move(lease)) {}

    LeasedBuf(const LeasedBuf&) = delete;
    LeasedBuf& operator=(const LeasedBuf&) = delete;

    LeasedBuf(LeasedBuf&& other) noexcept
        : data_(other.data_),
          capacity_(other.capacity_),
          size_(other.size_),
          release_fn_(other.release_fn_),
          pool_ctx_(other.pool_ctx_),
          lease_(std::move(other.lease_)) {
        other.data_ = nullptr;
        other.capacity_ = 0u;
        other.size_ = 0u;
        other.release_fn_ = nullptr;
        other.pool_ctx_ = nullptr;
    }

    LeasedBuf& operator=(LeasedBuf&& other) noexcept {
        if (this != &other) {
            reset();
            data_ = other.data_;
            capacity_ = other.capacity_;
            size_ = other.size_;
            release_fn_ = other.release_fn_;
            pool_ctx_ = other.pool_ctx_;
            lease_ = std::move(other.lease_);
            other.data_ = nullptr;
            other.capacity_ = 0u;
            other.size_ = 0u;
            other.release_fn_ = nullptr;
            other.pool_ctx_ = nullptr;
        }
        return *this;
    }

    ~LeasedBuf() noexcept {
        reset();
    }

    void reset() noexcept {
        if (data_ != nullptr && release_fn_ != nullptr) {
            std::byte* const p = data_;
            const ReleaseFn fn = release_fn_;
            void* const ctx = pool_ctx_;
            data_ = nullptr;
            capacity_ = 0u;
            size_ = 0u;
            release_fn_ = nullptr;
            pool_ctx_ = nullptr;
            fn(ctx, p);
        }
        // Release ByteGate lease strictly AFTER slab is returned to pool.
        (void)lease_.reset();
    }

    [[nodiscard]] bool valid() const noexcept { return data_ != nullptr && lease_.valid(); }
    [[nodiscard]] explicit operator bool() const noexcept { return valid(); }

    [[nodiscard]] cxx::Span<std::byte> writable_span() noexcept {
        return cxx::Span<std::byte>(data_, capacity_);
    }

    [[nodiscard]] cxx::Span<const std::byte> readable_span() const noexcept {
        return cxx::Span<const std::byte>(data_, size_);
    }

    [[nodiscard]] cxx::Span<const std::byte> wire_bytes() const noexcept {
        return readable_span();
    }

    void set_size(std::size_t n) noexcept {
        assert(n <= capacity_);
        size_ = n;
    }

    // Update logical capacity within the backing slab after try_resize_lease() succeeds.
    void set_capacity(std::size_t new_cap) noexcept {
        capacity_ = new_cap;
    }

    [[nodiscard]] std::size_t size() const noexcept { return size_; }
    [[nodiscard]] std::size_t capacity() const noexcept { return capacity_; }
    [[nodiscard]] cxx::Lease& lease() noexcept { return lease_; }
    [[nodiscard]] const cxx::Lease& lease() const noexcept { return lease_; }

    // SLUICE_1.2 zero-wait shrink (synchronously wakes queued ByteGate waiters).
    [[nodiscard]] cxx::Status shrink_lease(int64_t exact_bytes) noexcept {
        return lease_.shrink(exact_bytes);
    }

    // SLUICE_1.5 atomic in-place resize / optional lane reclassification.
    [[nodiscard]] cxx::Status try_resize_lease(int64_t new_bytes) noexcept {
        return lease_.try_resize(new_bytes);
    }

    [[nodiscard]] cxx::Status try_resize_lease(cxx::LaneClass cls, int64_t new_bytes) noexcept {
        return lease_.try_resize(cls, new_bytes);
    }

private:
    std::byte*  data_ = nullptr;
    std::size_t capacity_ = 0u;
    std::size_t size_ = 0u;
    ReleaseFn   release_fn_ = nullptr;
    void*       pool_ctx_ = nullptr;
    cxx::Lease  lease_{};
};

struct LeasedDatagram {
    LeasedBuf  buf{};
    SocketAddr peer{};
    bool       truncated = false;
};

// ============================================================================
// 2-Phase Ingress Backpressure: async_read_leased (TcpStream & UdsStream)
// ============================================================================

template <typename Arena, std::size_t SlabBytes, std::size_t SlabCount>
[[nodiscard]] inline cxx::coro::ExpectedTask<LeasedBuf> async_read_leased(
    std::allocator_arg_t, Arena& /*arena*/,
    StreamSocket& stream,
    NetLoop& loop,
    cxx::GateRef gate,
    FixedSlabPool<SlabBytes, SlabCount>& pool,
    cxx::LaneClass cls,
    int64_t est_bytes,
    cxx::OpAttrs attrs = {},
    cxx::coro::CancelToken cancel = {},
    uint32_t ordinal = 0u,
    cxx::GroupRef group = {}) noexcept {
    if (est_bytes <= 0 || static_cast<std::size_t>(est_bytes) > SlabBytes) {
        co_return cxx::Error::invalid_arg;
    }

    // Phase A: Zero-memory readiness wait (0 slab RAM, 0 ByteGate bytes held).
    const cxx::Status wr = co_await stream.async_wait_readable(cancel);
    if (!wr) {
        co_return wr.error();
    }

    // Phase B: ByteGate admission with explicit EVFILT_READ suspension on BUSY/OVERLOADED.
    cxx::Lease lease{};
    auto probe = gate.try_acquire(cls, est_bytes, ordinal, group);
    if (probe.has_value()) {
        lease = std::move(*probe);
    } else if (probe.error() == cxx::Error::busy) {
        (void)stream.suspend_read();
        auto acq = co_await cxx::coro::acquire(
            gate, cls, est_bytes, loop.cq_dispatcher(), attrs, cancel,
            ordinal, group, /*try_fast_path=*/false);
        if (!acq) {
            if (acq.error() != cxx::Error::overloaded) {
                (void)stream.resume_read();
            }
            co_return acq.error();
        }
        lease = std::move(*acq);
    } else {
        if (probe.error() == cxx::Error::overloaded) {
            (void)stream.suspend_read();
        }
        co_return probe.error();
    }

    // Phase C: Slab allocation, immediate try_read drain, fallback async_read, and shrink.
    std::byte* const slab = pool.allocate();
    if (slab == nullptr) {
        (void)stream.suspend_read();
        co_return cxx::Error::busy;
    }

    LeasedBuf buf(slab, static_cast<std::size_t>(est_bytes),
                  &FixedSlabPool<SlabBytes, SlabCount>::release_trampoline,
                  &pool,
                  std::move(lease));

    (void)stream.resume_read();
    auto tr = stream.try_read(buf.writable_span());
    std::size_t n = 0u;
    if (tr.has_value()) {
        n = *tr;
    } else if (tr.error() == cxx::Error::busy) {
        auto ar = co_await stream.async_read(buf.writable_span(), cancel);
        if (!ar) {
            co_return ar.error();
        }
        n = *ar;
    } else {
        co_return tr.error();
    }

    if (n == 0u) {
        buf.reset();
        co_return LeasedBuf{};
    }

    buf.set_size(n);
    if (static_cast<int64_t>(n) < est_bytes) {
        (void)buf.shrink_lease(static_cast<int64_t>(n));
    }
    co_return std::move(buf);
}

#if SLUICE_CXX_CORO_DEFAULT_HEAP_ENABLED
template <std::size_t SlabBytes, std::size_t SlabCount>
[[nodiscard]] inline cxx::coro::ExpectedTask<LeasedBuf> async_read_leased(
    StreamSocket& stream,
    NetLoop& loop,
    cxx::GateRef gate,
    FixedSlabPool<SlabBytes, SlabCount>& pool,
    cxx::LaneClass cls,
    int64_t est_bytes,
    cxx::OpAttrs attrs = {},
    cxx::coro::CancelToken cancel = {},
    uint32_t ordinal = 0u,
    cxx::GroupRef group = {}) noexcept {
    if (est_bytes <= 0 || static_cast<std::size_t>(est_bytes) > SlabBytes) {
        co_return cxx::Error::invalid_arg;
    }

    const cxx::Status wr = co_await stream.async_wait_readable(cancel);
    if (!wr) {
        co_return wr.error();
    }

    cxx::Lease lease{};
    auto probe = gate.try_acquire(cls, est_bytes, ordinal, group);
    if (probe.has_value()) {
        lease = std::move(*probe);
    } else if (probe.error() == cxx::Error::busy) {
        (void)stream.suspend_read();
        auto acq = co_await cxx::coro::acquire(
            gate, cls, est_bytes, loop.cq_dispatcher(), attrs, cancel,
            ordinal, group, /*try_fast_path=*/false);
        if (!acq) {
            if (acq.error() != cxx::Error::overloaded) {
                (void)stream.resume_read();
            }
            co_return acq.error();
        }
        lease = std::move(*acq);
    } else {
        if (probe.error() == cxx::Error::overloaded) {
            (void)stream.suspend_read();
        }
        co_return probe.error();
    }

    std::byte* const slab = pool.allocate();
    if (slab == nullptr) {
        (void)stream.suspend_read();
        co_return cxx::Error::busy;
    }

    LeasedBuf buf(slab, static_cast<std::size_t>(est_bytes),
                  &FixedSlabPool<SlabBytes, SlabCount>::release_trampoline,
                  &pool,
                  std::move(lease));

    (void)stream.resume_read();
    auto tr = stream.try_read(buf.writable_span());
    std::size_t n = 0u;
    if (tr.has_value()) {
        n = *tr;
    } else if (tr.error() == cxx::Error::busy) {
        auto ar = co_await stream.async_read(buf.writable_span(), cancel);
        if (!ar) {
            co_return ar.error();
        }
        n = *ar;
    } else {
        co_return tr.error();
    }

    if (n == 0u) {
        buf.reset();
        co_return LeasedBuf{};
    }

    buf.set_size(n);
    if (static_cast<int64_t>(n) < est_bytes) {
        (void)buf.shrink_lease(static_cast<int64_t>(n));
    }
    co_return std::move(buf);
}
#endif

// ============================================================================
// 2-Phase UDP Backpressure: async_recv_from_leased
// ============================================================================

template <typename Arena, std::size_t SlabBytes, std::size_t SlabCount>
[[nodiscard]] inline cxx::coro::ExpectedTask<LeasedDatagram> async_recv_from_leased(
    std::allocator_arg_t, Arena& /*arena*/,
    UdpSocket& sock,
    NetLoop& loop,
    cxx::GateRef gate,
    FixedSlabPool<SlabBytes, SlabCount>& pool,
    cxx::LaneClass cls,
    int64_t max_datagram_bytes,
    cxx::OpAttrs attrs = {},
    cxx::coro::CancelToken cancel = {},
    uint32_t ordinal = 0u,
    cxx::GroupRef group = {}) noexcept {
    if (max_datagram_bytes <= 0 || static_cast<std::size_t>(max_datagram_bytes) > SlabBytes) {
        co_return cxx::Error::invalid_arg;
    }

    // Phase A: Zero-memory readiness wait (0 slab RAM, 0 ByteGate bytes held).
    const cxx::Status wr = co_await sock.async_wait_readable(cancel);
    if (!wr) {
        co_return wr.error();
    }

    // Phase B: ByteGate admission + EVFILT_READ suspension on BUSY/OVERLOADED.
    cxx::Lease lease{};
    auto probe = gate.try_acquire(cls, max_datagram_bytes, ordinal, group);
    if (probe.has_value()) {
        lease = std::move(*probe);
    } else if (probe.error() == cxx::Error::busy) {
        (void)sock.suspend_read();
        auto acq = co_await cxx::coro::acquire(
            gate, cls, max_datagram_bytes, loop.cq_dispatcher(), attrs, cancel,
            ordinal, group, /*try_fast_path=*/false);
        if (!acq) {
            if (acq.error() != cxx::Error::overloaded) {
                (void)sock.resume_read();
            }
            co_return acq.error();
        }
        lease = std::move(*acq);
    } else {
        if (probe.error() == cxx::Error::overloaded) {
            (void)sock.suspend_read();
        }
        co_return probe.error();
    }

    // Phase C: Slab + drain + exact shrink (0-byte datagram releases slab & lease immediately!).
    std::byte* const slab = pool.allocate();
    if (slab == nullptr) {
        (void)sock.suspend_read();
        co_return cxx::Error::busy;
    }

    LeasedBuf buf(slab, static_cast<std::size_t>(max_datagram_bytes),
                  &FixedSlabPool<SlabBytes, SlabCount>::release_trampoline,
                  &pool,
                  std::move(lease));

    (void)sock.resume_read();
    UdpRecvResult rr{};
    auto tr = sock.try_recv_from(buf.writable_span());
    if (tr.has_value()) {
        rr = *tr;
    } else if (tr.error() == cxx::Error::busy) {
        auto ar = co_await sock.async_recv_from(buf.writable_span(), cancel);
        if (!ar) {
            co_return ar.error();
        }
        rr = *ar;
    } else {
        co_return tr.error();
    }

    if (rr.bytes == 0u) {
        // 0-byte datagram is valid (not EOF), but must NOT pin a slab or ByteGate lease.
        buf.reset();
        co_return LeasedDatagram{LeasedBuf{}, rr.peer, rr.truncated};
    }

    buf.set_size(rr.bytes);
    if (static_cast<int64_t>(rr.bytes) < max_datagram_bytes) {
        (void)buf.shrink_lease(static_cast<int64_t>(rr.bytes));
    }
    co_return LeasedDatagram{std::move(buf), rr.peer, rr.truncated};
}

#if SLUICE_CXX_CORO_DEFAULT_HEAP_ENABLED
template <std::size_t SlabBytes, std::size_t SlabCount>
[[nodiscard]] inline cxx::coro::ExpectedTask<LeasedDatagram> async_recv_from_leased(
    UdpSocket& sock,
    NetLoop& loop,
    cxx::GateRef gate,
    FixedSlabPool<SlabBytes, SlabCount>& pool,
    cxx::LaneClass cls,
    int64_t max_datagram_bytes,
    cxx::OpAttrs attrs = {},
    cxx::coro::CancelToken cancel = {},
    uint32_t ordinal = 0u,
    cxx::GroupRef group = {}) noexcept {
    if (max_datagram_bytes <= 0 || static_cast<std::size_t>(max_datagram_bytes) > SlabBytes) {
        co_return cxx::Error::invalid_arg;
    }

    const cxx::Status wr = co_await sock.async_wait_readable(cancel);
    if (!wr) {
        co_return wr.error();
    }

    cxx::Lease lease{};
    auto probe = gate.try_acquire(cls, max_datagram_bytes, ordinal, group);
    if (probe.has_value()) {
        lease = std::move(*probe);
    } else if (probe.error() == cxx::Error::busy) {
        (void)sock.suspend_read();
        auto acq = co_await cxx::coro::acquire(
            gate, cls, max_datagram_bytes, loop.cq_dispatcher(), attrs, cancel,
            ordinal, group, /*try_fast_path=*/false);
        if (!acq) {
            if (acq.error() != cxx::Error::overloaded) {
                (void)sock.resume_read();
            }
            co_return acq.error();
        }
        lease = std::move(*acq);
    } else {
        if (probe.error() == cxx::Error::overloaded) {
            (void)sock.suspend_read();
        }
        co_return probe.error();
    }

    std::byte* const slab = pool.allocate();
    if (slab == nullptr) {
        (void)sock.suspend_read();
        co_return cxx::Error::busy;
    }

    LeasedBuf buf(slab, static_cast<std::size_t>(max_datagram_bytes),
                  &FixedSlabPool<SlabBytes, SlabCount>::release_trampoline,
                  &pool,
                  std::move(lease));

    (void)sock.resume_read();
    UdpRecvResult rr{};
    auto tr = sock.try_recv_from(buf.writable_span());
    if (tr.has_value()) {
        rr = *tr;
    } else if (tr.error() == cxx::Error::busy) {
        auto ar = co_await sock.async_recv_from(buf.writable_span(), cancel);
        if (!ar) {
            co_return ar.error();
        }
        rr = *ar;
    } else {
        co_return tr.error();
    }

    if (rr.bytes == 0u) {
        buf.reset();
        co_return LeasedDatagram{LeasedBuf{}, rr.peer, rr.truncated};
    }

    buf.set_size(rr.bytes);
    if (static_cast<int64_t>(rr.bytes) < max_datagram_bytes) {
        (void)buf.shrink_lease(static_cast<int64_t>(rr.bytes));
    }
    co_return LeasedDatagram{std::move(buf), rr.peer, rr.truncated};
}
#endif

} // namespace net
} // namespace sluice

#endif // SLUICE_NET_LEASED_IO_HPP
