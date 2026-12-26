#if defined(SLUICE_ENABLE_USDT) && (SLUICE_ENABLE_USDT) && defined(__linux__) && defined(__has_include)
#  if __has_include(<sluice/telemetry/module_usdt.hpp>)
#    include <sluice/telemetry/module_usdt.hpp>
#  elif __has_include(<sys/sdt.h>)
#    include <sys/sdt.h>
#    if defined(__clang__)
#      define SLUICE_IPC_RING_USDT_DIAG_PUSH                                      \
          _Pragma("clang diagnostic push")                                        \
          _Pragma("clang diagnostic ignored \"-Wc++20-extensions\"")              \
          _Pragma("clang diagnostic ignored \"-Wgnu-zero-variadic-macro-arguments\"")
#      define SLUICE_IPC_RING_USDT_DIAG_POP _Pragma("clang diagnostic pop")
#    else
#      define SLUICE_IPC_RING_USDT_DIAG_PUSH
#      define SLUICE_IPC_RING_USDT_DIAG_POP
#    endif
#    ifndef SLUICE_IPC_USDT_RING_PEER_DEAD
#      define SLUICE_IPC_USDT_RING_PEER_DEAD(epoch, dead_role, used_bytes) \
          do {                                                             \
              SLUICE_IPC_RING_USDT_DIAG_PUSH                               \
              STAP_PROBE3(sluice_ipc, ring_peer_dead,                      \
                  (static_cast<std::uint64_t>(epoch)),                     \
                  (static_cast<std::uint32_t>(dead_role)),                 \
                  (static_cast<std::uint64_t>(used_bytes)));               \
              SLUICE_IPC_RING_USDT_DIAG_POP                                \
          } while (0)
#    endif
#  endif
#endif
#ifndef SLUICE_IPC_USDT_RING_PEER_DEAD
#  define SLUICE_IPC_USDT_RING_PEER_DEAD(epoch, dead_role, used_bytes) \
       do {                                                            \
           (void)(static_cast<std::uint64_t>(epoch));                  \
           (void)(static_cast<std::uint32_t>(dead_role));              \
           (void)(static_cast<std::uint64_t>(used_bytes));             \
       } while (0)
#endif

#include <sluice/ipc/shm_ring.hpp>
#include <sluice/ipc/ring_net_bridge.hpp>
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
#elif defined(__APPLE__)
#  include <dlfcn.h>
#  include <pthread.h>
#  include <time.h>
#  include <unistd.h>
#  if defined(__has_include)
#    if __has_include(<os/os_sync_wait_on_address.h>)
#      include <os/os_sync_wait_on_address.h>
#    endif
#    if __has_include(<os/clock.h>)
#      include <os/clock.h>
#    endif
#  endif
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
#  include <unistd.h>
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
#elif defined(__APPLE__)
constexpr uint32_t kAppleOsSyncWaitShared = 0x00000001u;
constexpr uint32_t kAppleOsSyncWakeShared = 0x00000001u;
constexpr uint32_t kAppleOsClockMachAbsolute = 32u;

#if defined(__has_include)
#  if __has_include(<os/os_sync_wait_on_address.h>)
static_assert(static_cast<uint32_t>(OS_SYNC_WAIT_ON_ADDRESS_SHARED) == kAppleOsSyncWaitShared,
              "OS_SYNC_WAIT_ON_ADDRESS_SHARED ABI mismatch");
static_assert(static_cast<uint32_t>(OS_SYNC_WAKE_BY_ADDRESS_SHARED) == kAppleOsSyncWakeShared,
              "OS_SYNC_WAKE_BY_ADDRESS_SHARED ABI mismatch");
#  endif
#  if __has_include(<os/clock.h>)
static_assert(static_cast<uint32_t>(OS_CLOCK_MACH_ABSOLUTE_TIME) == kAppleOsClockMachAbsolute,
              "OS_CLOCK_MACH_ABSOLUTE_TIME ABI mismatch");
#  endif
#endif

using AppleOsSyncWaitTimeoutFn =
    int (*)(void*, uint64_t, std::size_t, uint32_t, uint32_t, uint64_t);
using AppleOsSyncWakeAnyFn = int (*)(void*, std::size_t, uint32_t);

struct AppleSharedFutexApi {
    AppleOsSyncWaitTimeoutFn wait_timeout = nullptr;
    AppleOsSyncWakeAnyFn wake_any = nullptr;
};

AppleSharedFutexApi g_apple_futex_api{};
pthread_once_t g_apple_futex_once = PTHREAD_ONCE_INIT;

extern "C" {
static void sluice_ipc_init_apple_futex_api() noexcept {
    void* wait_sym = ::dlsym(RTLD_DEFAULT, "os_sync_wait_on_address_with_timeout");
    void* wake_sym = ::dlsym(RTLD_DEFAULT, "os_sync_wake_by_address_any");
    if (wait_sym != nullptr && wake_sym != nullptr) {
        std::memcpy(&g_apple_futex_api.wait_timeout, &wait_sym, sizeof(wait_sym));
        std::memcpy(&g_apple_futex_api.wake_any, &wake_sym, sizeof(wake_sym));
    }
}
}

inline const AppleSharedFutexApi& apple_futex_api() noexcept {
    (void)::pthread_once(&g_apple_futex_once, &sluice_ipc_init_apple_futex_api);
    return g_apple_futex_api;
}

inline bool apple_futex_available() noexcept {
    const auto& api = apple_futex_api();
    return api.wait_timeout != nullptr && api.wake_any != nullptr;
}

inline void apple_futex_wake_shared(std::atomic<uint32_t>* addr) noexcept {
    const auto& api = apple_futex_api();
    if (api.wake_any != nullptr) {
        // Deliberately use OS_SYNC_WAKE_BY_ADDRESS_SHARED (0x1), NEVER _NONE.
        (void)api.wake_any(reinterpret_cast<void*>(addr),
                           sizeof(uint32_t),
                           kAppleOsSyncWakeShared);
    }
}

inline void apple_futex_wait_shared(std::atomic<uint32_t>* addr,
                                    uint32_t expected,
                                    uint64_t rel_timeout_ns) noexcept {
    const auto& api = apple_futex_api();
    if (api.wait_timeout != nullptr) {
        // Clamp relative timeout to prevent arm64 XNU nanoseconds_to_absolutetime overflow;
        // outer wait loop re-checks deadline_ns on wakeup.
        constexpr uint64_t kMaxAppleTimeoutNs = 3600ULL * 1000000000ULL;
        const uint64_t clamped_ns =
            (rel_timeout_ns > kMaxAppleTimeoutNs) ? kMaxAppleTimeoutNs : rel_timeout_ns;
        // Deliberately use OS_SYNC_WAIT_ON_ADDRESS_SHARED (0x1), NEVER _NONE.
        (void)api.wait_timeout(reinterpret_cast<void*>(addr),
                               static_cast<uint64_t>(expected),
                               sizeof(uint32_t),
                               kAppleOsSyncWaitShared,
                               kAppleOsClockMachAbsolute,
                               clamped_ns);
    }
}
#elif defined(_WIN32)
[[nodiscard]] inline DWORD clamp_ceil_ms(uint64_t rem_ns) noexcept {
    if (rem_ns == 0u) {
        return 0u;
    }
    constexpr uint64_t kMaxWaitMs = 0xFFFFFFFEULL; // NEVER INFINITE (0xFFFFFFFF)
    const uint64_t whole_ms = rem_ns / 1000000ULL;
    const uint64_t frac_ns = rem_ns % 1000000ULL;
    if (whole_ms >= kMaxWaitMs) {
        return static_cast<DWORD>(kMaxWaitMs);
    }
    const uint64_t ceil_ms = whole_ms + (frac_ns > 0u ? 1u : 0u);
    return static_cast<DWORD>((ceil_ms >= kMaxWaitMs) ? kMaxWaitMs : ceil_ms);
}
#endif

#if defined(__linux__) || defined(__APPLE__) || defined(_WIN32)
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
#endif

inline bool wake_seq_word(std::atomic<uint32_t>& word) noexcept {
    uint32_t seq = word.load(std::memory_order_relaxed);
    while ((seq & 1u) != 0u) {
        if (word.compare_exchange_weak(seq, seq + 1u,
                                       std::memory_order_release,
                                       std::memory_order_relaxed)) {
#if defined(__linux__)
            futex_wake_shared(&word, 1);
#elif defined(__APPLE__)
            apple_futex_wake_shared(&word);
#endif
            return true;
        }
    }
    return false;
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
    hdr->flags = kIpcFlagInitialized |
                 (cfg.enable_shared_futex ? kIpcFlagSharedFutex : 0u) |
                 (cfg.enable_peer_liveness ? kIpcFlagPeerLiveness : 0u) |
                 (cfg.enable_eventfd_wake ? kIpcFlagEventFdWake : 0u) |
                 (cfg.enable_uring_futex ? kIpcFlagUringFutex : 0u);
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

    hdr->producer_pid.store(0u, std::memory_order_relaxed);
    hdr->consumer_pid.store(0u, std::memory_order_relaxed);
    hdr->producer_heartbeat_ns.store(0u, std::memory_order_relaxed);
    hdr->consumer_heartbeat_ns.store(0u, std::memory_order_relaxed);
    hdr->reset_gen.store(0u, std::memory_order_relaxed);
    hdr->liveness_flags.store(0u, std::memory_order_relaxed);

    hdr->epoch.store(1u, std::memory_order_release);

    const bool shared_futex = cfg.enable_shared_futex || cfg.enable_uring_futex;
    return ShmRing(hdr, region_base + kIpcHeaderBytes, cfg.data_capacity, shared_futex);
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

    const bool shared_futex = (flags & (kIpcFlagSharedFutex | kIpcFlagUringFutex)) != 0u;
    return ShmRing(hdr, region_base + kIpcHeaderBytes, data_capacity, shared_futex);
}

void ShmRing::notify_producer_wake() noexcept {
    const bool won = wake_seq_word(hdr_->producer_wake_seq);
#if defined(_WIN32)
    if (won && win32_prod_wake_handle_ != nullptr) {
        (void)::SetEvent(static_cast<HANDLE>(win32_prod_wake_handle_));
    }
#else
    (void)won;
#endif
}

void ShmRing::notify_consumer_wake() noexcept {
    const bool won = wake_seq_word(hdr_->consumer_wake_seq);
#if defined(_WIN32)
    if (won && win32_cons_wake_handle_ != nullptr) {
        (void)::SetEvent(static_cast<HANDLE>(win32_cons_wake_handle_));
    }
#else
    (void)won;
#endif
}

void ShmRing::notify_wake_fd() noexcept {
#if defined(__linux__)
    if (wake_write_fd_ < 0) {
        return;
    }
    const uint64_t one = 1u;
    ssize_t rc = 0;
    do {
        rc = ::write(wake_write_fd_, &one, sizeof(one));
    } while (rc < 0 && errno == EINTR);
    (void)rc;
#elif !defined(_WIN32)
    if (wake_write_fd_ < 0) {
        return;
    }
    const uint8_t b = 1u;
    ssize_t rc = 0;
    do {
        rc = ::write(wake_write_fd_, &b, sizeof(b));
    } while (rc < 0 && errno == EINTR);
    (void)rc;
#endif
}

cxx::Status ShmRing::set_wake_fds(int wake_write_fd, int wake_read_fd) noexcept {
    if (!valid()) {
        return cxx::Error::invalid_arg;
    }
#if defined(_WIN32)
    if (wake_write_fd >= 0 || wake_read_fd >= 0) {
        return cxx::Error::invalid_arg;
    }
#endif
    wake_write_fd_ = wake_write_fd;
    wake_read_fd_ = wake_read_fd;
    return cxx::Status::ok();
}

cxx::Status ShmRing::set_native_wake_events(const NativeWakeEvent* prod_wake,
                                            const NativeWakeEvent* cons_wake) noexcept {
    if (!valid()) {
        return cxx::Error::invalid_arg;
    }
#if defined(_WIN32)
    void* ph = nullptr;
    void* ch = nullptr;
    if (prod_wake != nullptr) {
        ph = prod_wake->native_handle();
        if (ph == nullptr) {
            return cxx::Error::invalid_arg;
        }
    }
    if (cons_wake != nullptr) {
        ch = cons_wake->native_handle();
        if (ch == nullptr) {
            return cxx::Error::invalid_arg;
        }
    }
    win32_prod_wake_handle_ = ph;
    win32_cons_wake_handle_ = ch;
    return cxx::Status::ok();
#else
    if (prod_wake != nullptr || cons_wake != nullptr) {
        return cxx::Error::invalid_arg;
    }
    return cxx::Status::ok();
#endif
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
    if (SLUICE_IPC_UNLIKELY(wake_write_fd_ >= 0)) {
        notify_wake_fd();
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
    if (SLUICE_IPC_UNLIKELY(wake_write_fd_ >= 0)) {
        notify_wake_fd();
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
#elif defined(__APPLE__)
        if (shared_futex_ && apple_futex_available()) {
            const uint32_t armed_seq = arm_waiter_bit(hdr_->producer_wake_seq);
            if (is_ready()) {
                return cxx::Status::ok();
            }
            apple_futex_wait_shared(&hdr_->producer_wake_seq, armed_seq, rem);
            if (is_ready()) {
                return cxx::Status::ok();
            }
            continue;
        }
#elif defined(_WIN32)
        if (shared_futex_ && win32_prod_wake_handle_ != nullptr) {
            (void)arm_waiter_bit(hdr_->producer_wake_seq);
            if (is_ready()) {
                return cxx::Status::ok();
            }
            const DWORD wait_ms = clamp_ceil_ms(rem);
            (void)::WaitForSingleObject(static_cast<HANDLE>(win32_prod_wake_handle_), wait_ms);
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
#elif defined(__APPLE__)
        if (shared_futex_ && apple_futex_available()) {
            const uint32_t armed_seq = arm_waiter_bit(hdr_->consumer_wake_seq);
            if (is_ready()) {
                return cxx::Status::ok();
            }
            apple_futex_wait_shared(&hdr_->consumer_wake_seq, armed_seq, rem);
            if (is_ready()) {
                return cxx::Status::ok();
            }
            continue;
        }
#elif defined(_WIN32)
        if (shared_futex_ && win32_cons_wake_handle_ != nullptr) {
            (void)arm_waiter_bit(hdr_->consumer_wake_seq);
            if (is_ready()) {
                return cxx::Status::ok();
            }
            const DWORD wait_ms = clamp_ceil_ms(rem);
            (void)::WaitForSingleObject(static_cast<HANDLE>(win32_cons_wake_handle_), wait_ms);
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

cxx::Status ShmRing::register_peer(PeerRole role, uint32_t pid) noexcept {
    if (!valid() || pid == 0u) {
        return cxx::Error::invalid_arg;
    }
    if (role == PeerRole::producer) {
        hdr_->producer_pid.store(pid, std::memory_order_release);
        hdr_->liveness_flags.fetch_or(kLivenessProducerRegistered, std::memory_order_acq_rel);
        return cxx::Status::ok();
    }
    if (role == PeerRole::consumer) {
        hdr_->consumer_pid.store(pid, std::memory_order_release);
        hdr_->liveness_flags.fetch_or(kLivenessConsumerRegistered, std::memory_order_acq_rel);
        return cxx::Status::ok();
    }
    return cxx::Error::invalid_arg;
}

cxx::Status ShmRing::touch_heartbeat(PeerRole role, uint64_t now_ns) noexcept {
    if (!valid()) {
        return cxx::Error::invalid_arg;
    }
    if (role == PeerRole::producer) {
        hdr_->producer_heartbeat_ns.store(now_ns, std::memory_order_release);
        return cxx::Status::ok();
    }
    if (role == PeerRole::consumer) {
        hdr_->consumer_heartbeat_ns.store(now_ns, std::memory_order_release);
        return cxx::Status::ok();
    }
    return cxx::Error::invalid_arg;
}

cxx::Status ShmRing::mark_peer_dead(PeerRole role) noexcept {
    if (!valid()) {
        return cxx::Error::invalid_arg;
    }
    if (role == PeerRole::producer) {
        const uint32_t prev =
            hdr_->liveness_flags.fetch_or(kLivenessProducerDead, std::memory_order_acq_rel);
        if ((prev & kLivenessProducerDead) == 0u) {
            const uint64_t wp = hdr_->write_pos.load(std::memory_order_acquire);
            const uint64_t rp = hdr_->read_pos.load(std::memory_order_acquire);
            const uint64_t used = (wp >= rp) ? (wp - rp) : 0u;
            SLUICE_IPC_USDT_RING_PEER_DEAD(
                hdr_->epoch.load(std::memory_order_acquire),
                static_cast<uint32_t>(role),
                used);
        }
        close_producer();
        return cxx::Status::ok();
    }
    if (role == PeerRole::consumer) {
        const uint32_t prev =
            hdr_->liveness_flags.fetch_or(kLivenessConsumerDead, std::memory_order_acq_rel);
        if ((prev & kLivenessConsumerDead) == 0u) {
            const uint64_t wp = hdr_->write_pos.load(std::memory_order_acquire);
            const uint64_t rp = hdr_->read_pos.load(std::memory_order_acquire);
            const uint64_t used = (wp >= rp) ? (wp - rp) : 0u;
            SLUICE_IPC_USDT_RING_PEER_DEAD(
                hdr_->epoch.load(std::memory_order_acquire),
                static_cast<uint32_t>(role),
                used);
        }
        close_consumer();
        return cxx::Status::ok();
    }
    return cxx::Error::invalid_arg;
}

cxx::Status ShmRing::reset_epoch() noexcept {
    if (!valid()) {
        return cxx::Error::invalid_arg;
    }
    hdr_->write_pos.store(0u, std::memory_order_relaxed);
    hdr_->producer_closed.store(0u, std::memory_order_relaxed);
    hdr_->producer_wake_seq.store(0u, std::memory_order_relaxed);
    hdr_->frames_committed.store(0u, std::memory_order_relaxed);
    hdr_->bytes_committed.store(0u, std::memory_order_relaxed);

    hdr_->read_pos.store(0u, std::memory_order_relaxed);
    hdr_->consumer_closed.store(0u, std::memory_order_relaxed);
    hdr_->consumer_wake_seq.store(0u, std::memory_order_relaxed);
    hdr_->frames_consumed.store(0u, std::memory_order_relaxed);
    hdr_->bytes_consumed.store(0u, std::memory_order_relaxed);

    hdr_->producer_pid.store(0u, std::memory_order_relaxed);
    hdr_->consumer_pid.store(0u, std::memory_order_relaxed);
    hdr_->producer_heartbeat_ns.store(0u, std::memory_order_relaxed);
    hdr_->consumer_heartbeat_ns.store(0u, std::memory_order_relaxed);
    hdr_->liveness_flags.store(0u, std::memory_order_relaxed);

    hdr_->reset_gen.fetch_add(1u, std::memory_order_relaxed);
    hdr_->epoch.fetch_add(1u, std::memory_order_release);
    return cxx::Status::ok();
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
    s.producer_heartbeat_ns = hdr_->producer_heartbeat_ns.load(std::memory_order_acquire);
    s.consumer_heartbeat_ns = hdr_->consumer_heartbeat_ns.load(std::memory_order_acquire);
    s.producer_pid = hdr_->producer_pid.load(std::memory_order_acquire);
    s.consumer_pid = hdr_->consumer_pid.load(std::memory_order_acquire);
    s.reset_gen = hdr_->reset_gen.load(std::memory_order_acquire);
    s.liveness_flags = hdr_->liveness_flags.load(std::memory_order_acquire);
    s.producer_closed = hdr_->producer_closed.load(std::memory_order_acquire) != 0u;
    s.consumer_closed = hdr_->consumer_closed.load(std::memory_order_acquire) != 0u;
    return s;
}

} // namespace ipc
} // namespace sluice
