#include <sluice/ipc/shm_ring.hpp>
#include <sluice/sluice_c.h>

#include <cerrno>
#include <cstdint>
#include <cstring>
#include <new>
#include <thread>

#if defined(__linux__)
#  include <linux/futex.h>
#  include <sys/syscall.h>
#  include <time.h>
#  include <unistd.h>
#elif defined(_WIN32)
#  ifndef WIN32_LEAN_AND_MEAN
#    define WIN32_LEAN_AND_MEAN
#  endif
#  ifndef NOMINMAX
#    define NOMINMAX
#  endif
#  include <windows.h>
#else
#  include <time.h>
#endif

#if defined(_MSC_VER)
#  include <intrin.h>
#endif

namespace sluice {
namespace ipc {
namespace {

inline void ipc_cpu_relax() noexcept {
#if defined(__x86_64__) || defined(_M_X64) || defined(__i386__) || defined(_M_IX86)
#  if defined(_MSC_VER)
    _mm_pause();
#  else
    __asm__ __volatile__("pause" ::: "memory");
#  endif
#elif defined(__aarch64__) || defined(__arm64__) || defined(_M_ARM64)
#  if defined(_MSC_VER)
    __yield();
#  else
    __asm__ __volatile__("yield" ::: "memory");
#  endif
#else
    std::atomic_signal_fence(std::memory_order_seq_cst);
#endif
}

inline void sleep_short_ns(uint64_t ns) noexcept {
#if defined(_WIN32)
    const DWORD ms = (ns >= 1000000ULL) ? static_cast<DWORD>(ns / 1000000ULL) : 1u;
    ::Sleep(ms);
#else
    struct timespec ts{};
    ts.tv_sec = static_cast<time_t>(ns / 1000000000ULL);
    ts.tv_nsec = static_cast<long>(ns % 1000000000ULL);
    (void)::nanosleep(&ts, nullptr);
#endif
}

#if defined(__linux__)
inline void futex_wake_shared(std::atomic<uint32_t>* addr, int count) noexcept {
    // Deliberately use FUTEX_WAKE (NOT FUTEX_WAKE_PRIVATE) for cross-process shared memory.
    (void)::syscall(SYS_futex, reinterpret_cast<uint32_t*>(addr), FUTEX_WAKE, count,
                    nullptr, nullptr, 0);
}

inline void futex_wait_shared(std::atomic<uint32_t>* addr,
                              uint32_t expected,
                              uint64_t rel_timeout_ns) noexcept {
    constexpr uint64_t kMaxSafeSec = 0x7FFFFFFFULL; // Safe for both 32-bit and 64-bit time_t
    const uint64_t sec = rel_timeout_ns / 1000000000ULL;
    struct timespec ts{};
    if (sec >= kMaxSafeSec) {
        ts.tv_sec = static_cast<time_t>(kMaxSafeSec);
        ts.tv_nsec = 0;
    } else {
        ts.tv_sec = static_cast<time_t>(sec);
        ts.tv_nsec = static_cast<long>(rel_timeout_ns % 1000000000ULL);
    }
    // Deliberately use FUTEX_WAIT (NOT FUTEX_WAIT_PRIVATE) for cross-process shared memory.
    (void)::syscall(SYS_futex, reinterpret_cast<uint32_t*>(addr), FUTEX_WAIT, expected,
                    &ts, nullptr, 0);
}
#endif

inline void wake_seq_word(std::atomic<uint32_t>& word) noexcept {
    uint32_t seq = word.load(std::memory_order_relaxed);
    while ((seq & 1u) != 0u) {
        if (word.compare_exchange_weak(seq, seq + 1u,
                                       std::memory_order_release,
                                       std::memory_order_relaxed)) {
#if defined(__linux__)
            futex_wake_shared(&word, 1);
#endif
            return;
        }
    }
}

[[nodiscard]] inline uint32_t arm_waiter_bit(std::atomic<uint32_t>& word) noexcept {
    uint32_t seq = word.load(std::memory_order_acquire);
    for (;;) {
        if ((seq & 1u) != 0u) {
            std::atomic_thread_fence(std::memory_order_seq_cst);
            return seq;
        }
        const uint32_t armed = seq + 1u;
        if (word.compare_exchange_weak(seq, armed,
                                       std::memory_order_seq_cst,
                                       std::memory_order_acquire)) {
            // Portable fence-to-fence Dekker barrier (C++20 [atomics.order] p4.4):
            // prevents following acquire loads (e.g., ARMv8.3 LDAPR) from reordering before CAS.
            std::atomic_thread_fence(std::memory_order_seq_cst);
            return armed;
        }
    }
}

} // namespace

cxx::Expected<ShmRing, cxx::Error>
ShmRing::init(std::byte* region_base, std::size_t region_bytes, const IpcConfig& cfg) noexcept {
    if (region_base == nullptr) {
        return cxx::Error::invalid_arg;
    }
    if ((reinterpret_cast<std::uintptr_t>(region_base) & 63u) != 0u) {
        return cxx::Error::invalid_arg;
    }
    const uint64_t req = required_bytes(cfg.data_capacity);
    if (req == 0u || static_cast<uint64_t>(region_bytes) < req) {
        return cxx::Error::invalid_arg;
    }

    std::memset(region_base, 0, kIpcHeaderBytes);
    auto* hdr = new (region_base) ShmRingHeader();
    hdr->magic = kIpcMagic;
    hdr->version = kIpcVersion;
    hdr->header_bytes = kIpcHeaderBytes;
    hdr->data_capacity = cfg.data_capacity;
    hdr->data_mask = cfg.data_capacity - 1u;
    hdr->flags = kIpcFlagInitialized | (cfg.enable_shared_futex ? kIpcFlagSharedFutex : 0u);
    hdr->reserved0 = 0u;

    hdr->write_pos.store(0u, std::memory_order_relaxed);
    hdr->producer_closed.store(0u, std::memory_order_relaxed);
    hdr->producer_wake_seq.store(0u, std::memory_order_relaxed);
    hdr->frames_committed.store(0u, std::memory_order_relaxed);
    hdr->bytes_committed.store(0u, std::memory_order_relaxed);

    hdr->read_pos.store(0u, std::memory_order_relaxed);
    hdr->consumer_closed.store(0u, std::memory_order_relaxed);
    hdr->consumer_wake_seq.store(0u, std::memory_order_relaxed);
    hdr->frames_consumed.store(0u, std::memory_order_relaxed);
    hdr->bytes_consumed.store(0u, std::memory_order_relaxed);

    hdr->epoch.store(1u, std::memory_order_release);

    return ShmRing(hdr, region_base + kIpcHeaderBytes, cfg.data_capacity, cfg.enable_shared_futex);
}

cxx::Expected<ShmRing, cxx::Error>
ShmRing::attach(std::byte* region_base, std::size_t region_bytes) noexcept {
    if (region_base == nullptr) {
        return cxx::Error::invalid_arg;
    }
    if ((reinterpret_cast<std::uintptr_t>(region_base) & 63u) != 0u) {
        return cxx::Error::invalid_arg;
    }
    if (region_bytes < static_cast<std::size_t>(kIpcHeaderBytes) + static_cast<std::size_t>(kIpcMinCapacity)) {
        return cxx::Error::invalid_arg;
    }

    auto* hdr = reinterpret_cast<ShmRingHeader*>(region_base);
    // Synchronize with init()'s release store on epoch.
    const uint64_t ep = hdr->epoch.load(std::memory_order_acquire);
    if (ep == 0u) {
        return cxx::Error::invalid_arg;
    }

    uint64_t magic = 0u;
    uint32_t version = 0u;
    uint32_t header_bytes = 0u;
    uint64_t data_capacity = 0u;
    uint64_t data_mask = 0u;
    uint32_t flags = 0u;
    std::memcpy(&magic, region_base + offsetof(ShmRingHeader, magic), sizeof(magic));
    std::memcpy(&version, region_base + offsetof(ShmRingHeader, version), sizeof(version));
    std::memcpy(&header_bytes, region_base + offsetof(ShmRingHeader, header_bytes), sizeof(header_bytes));
    std::memcpy(&data_capacity, region_base + offsetof(ShmRingHeader, data_capacity), sizeof(data_capacity));
    std::memcpy(&data_mask, region_base + offsetof(ShmRingHeader, data_mask), sizeof(data_mask));
    std::memcpy(&flags, region_base + offsetof(ShmRingHeader, flags), sizeof(flags));

    if (magic != kIpcMagic ||
        version != kIpcVersion ||
        header_bytes != kIpcHeaderBytes ||
        (flags & kIpcFlagInitialized) == 0u ||
        !is_power_of_two_u64(data_capacity) ||
        data_capacity < kIpcMinCapacity ||
        data_capacity > kIpcMaxCapacity ||
        data_mask != data_capacity - 1u) {
        return cxx::Error::internal;
    }
    if (static_cast<uint64_t>(region_bytes) < static_cast<uint64_t>(kIpcHeaderBytes) + data_capacity) {
        return cxx::Error::invalid_arg;
    }

    const bool shared_futex = (flags & kIpcFlagSharedFutex) != 0u;
    return ShmRing(hdr, region_base + kIpcHeaderBytes, data_capacity, shared_futex);
}

void ShmRing::notify_producer_wake() noexcept {
    wake_seq_word(hdr_->producer_wake_seq);
}

void ShmRing::notify_consumer_wake() noexcept {
    wake_seq_word(hdr_->consumer_wake_seq);
}

void ShmRing::close_producer() noexcept {
    if (!valid()) {
        return;
    }
    hdr_->producer_closed.store(1u, std::memory_order_release);
    if (shared_futex_) {
        std::atomic_thread_fence(std::memory_order_seq_cst);
        if ((hdr_->producer_wake_seq.load(std::memory_order_relaxed) & 1u) != 0u) {
            notify_producer_wake();
        }
    }
}

void ShmRing::close_consumer() noexcept {
    if (!valid()) {
        return;
    }
    hdr_->consumer_closed.store(1u, std::memory_order_release);
    if (shared_futex_) {
        std::atomic_thread_fence(std::memory_order_seq_cst);
        if ((hdr_->consumer_wake_seq.load(std::memory_order_relaxed) & 1u) != 0u) {
            notify_consumer_wake();
        }
    }
}

cxx::Status ShmRing::wait_readable(uint64_t timeout_ns) noexcept {
    if (!valid()) {
        return cxx::Error::invalid_arg;
    }
    auto is_ready = [this]() noexcept -> bool {
        const uint64_t r = hdr_->read_pos.load(std::memory_order_relaxed);
        const uint64_t w = hdr_->write_pos.load(std::memory_order_acquire);
        return (w != r) || (hdr_->producer_closed.load(std::memory_order_acquire) != 0u);
    };

    if (is_ready()) {
        return cxx::Status::ok();
    }
    if (timeout_ns == 0u) {
        return cxx::Error::timeout;
    }

    const uint64_t start_ns = slc_monotonic_now_ns();
    const uint64_t deadline_ns =
        (timeout_ns > UINT64_MAX - start_ns) ? UINT64_MAX : (start_ns + timeout_ns);

    // Short spin phase to avoid syscall latency on tight IPC bursts:
    // 64 CPU relax spins followed by 4 OS thread yields before entering futex/sleep.
    for (uint32_t spin = 0u; spin < 64u; ++spin) {
        if (is_ready()) {
            return cxx::Status::ok();
        }
        ipc_cpu_relax();
    }
    for (uint32_t y = 0u; y < 4u; ++y) {
        if (is_ready()) {
            return cxx::Status::ok();
        }
        std::this_thread::yield();
    }

    for (;;) {
        const uint64_t now = slc_monotonic_now_ns();
        if (now >= deadline_ns) {
            return is_ready() ? cxx::Status::ok() : cxx::Status(cxx::Error::timeout);
        }
        const uint64_t rem = deadline_ns - now;

#if defined(__linux__)
        if (shared_futex_) {
            const uint32_t armed_seq = arm_waiter_bit(hdr_->producer_wake_seq);
            if (is_ready()) {
                return cxx::Status::ok();
            }
            futex_wait_shared(&hdr_->producer_wake_seq, armed_seq, rem);
            if (is_ready()) {
                return cxx::Status::ok();
            }
            continue;
        }
#endif
        if (is_ready()) {
            return cxx::Status::ok();
        }
        const uint64_t nap = (rem < 50000ULL) ? rem : 50000ULL;
        sleep_short_ns(nap);
    }
}

cxx::Status ShmRing::wait_writable(uint64_t min_free_bytes, uint64_t timeout_ns) noexcept {
    if (!valid() || min_free_bytes > (capacity_ / 2u)) {
        return cxx::Error::invalid_arg;
    }
    auto is_ready = [this, min_free_bytes]() noexcept -> bool {
        if (hdr_->consumer_closed.load(std::memory_order_acquire) != 0u) {
            return true;
        }
        const uint64_t w = hdr_->write_pos.load(std::memory_order_relaxed);
        const uint64_t r = hdr_->read_pos.load(std::memory_order_acquire);
        if (w < r || (w - r) > capacity_ || (w & 7ULL) != 0u || (r & 7ULL) != 0u ||
            w > (UINT64_MAX - capacity_)) {
            return true; // Let try_reserve surface Error::internal immediately.
        }
        const uint64_t free_bytes = capacity_ - (w - r);
        const uint64_t tail = capacity_ - (w & mask_);
        const uint64_t needed = (min_free_bytes <= tail) ? min_free_bytes : (tail + min_free_bytes);
        return free_bytes >= needed;
    };

    if (is_ready()) {
        return cxx::Status::ok();
    }
    if (timeout_ns == 0u) {
        return cxx::Error::timeout;
    }

    const uint64_t start_ns = slc_monotonic_now_ns();
    const uint64_t deadline_ns =
        (timeout_ns > UINT64_MAX - start_ns) ? UINT64_MAX : (start_ns + timeout_ns);

    for (uint32_t spin = 0u; spin < 64u; ++spin) {
        if (is_ready()) {
            return cxx::Status::ok();
        }
        ipc_cpu_relax();
    }
    for (uint32_t y = 0u; y < 4u; ++y) {
        if (is_ready()) {
            return cxx::Status::ok();
        }
        std::this_thread::yield();
    }

    for (;;) {
        const uint64_t now = slc_monotonic_now_ns();
        if (now >= deadline_ns) {
            return is_ready() ? cxx::Status::ok() : cxx::Status(cxx::Error::timeout);
        }
        const uint64_t rem = deadline_ns - now;

#if defined(__linux__)
        if (shared_futex_) {
            const uint32_t armed_seq = arm_waiter_bit(hdr_->consumer_wake_seq);
            if (is_ready()) {
                return cxx::Status::ok();
            }
            futex_wait_shared(&hdr_->consumer_wake_seq, armed_seq, rem);
            if (is_ready()) {
                return cxx::Status::ok();
            }
            continue;
        }
#endif
        if (is_ready()) {
            return cxx::Status::ok();
        }
        const uint64_t nap = (rem < 50000ULL) ? rem : 50000ULL;
        sleep_short_ns(nap);
    }
}

cxx::Expected<IpcStats, cxx::Error> ShmRing::stats() const noexcept {
    if (!valid()) {
        return cxx::Error::invalid_arg;
    }
    IpcStats s{};
    s.data_capacity = capacity_;
    s.write_pos = hdr_->write_pos.load(std::memory_order_acquire);
    s.read_pos = hdr_->read_pos.load(std::memory_order_acquire);
    s.used_bytes = (s.write_pos >= s.read_pos && (s.write_pos - s.read_pos) <= capacity_)
                       ? (s.write_pos - s.read_pos)
                       : 0u;
    s.frames_committed = hdr_->frames_committed.load(std::memory_order_relaxed);
    s.bytes_committed = hdr_->bytes_committed.load(std::memory_order_relaxed);
    s.frames_consumed = hdr_->frames_consumed.load(std::memory_order_relaxed);
    s.bytes_consumed = hdr_->bytes_consumed.load(std::memory_order_relaxed);
    s.epoch = hdr_->epoch.load(std::memory_order_acquire);
    s.producer_closed = hdr_->producer_closed.load(std::memory_order_acquire) != 0u;
    s.consumer_closed = hdr_->consumer_closed.load(std::memory_order_acquire) != 0u;
    return s;
}

} // namespace ipc
} // namespace sluice
