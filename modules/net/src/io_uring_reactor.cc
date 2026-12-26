#include "net_internal.h"
#include <sluice/net/reactor.hpp>

#include <arpa/inet.h>
#include <cerrno>
#include <cstddef>
#include <cstdint>
#include <cstdlib>
#include <cstring>
#include <limits>
#include <linux/io_uring.h>
#include <netinet/in.h>
#include <new>
#include <poll.h>
#include <pthread.h>
#include <sys/eventfd.h>
#include <sys/mman.h>
#include <sys/socket.h>
#include <sys/syscall.h>
#include <sys/un.h>
#include <unistd.h>

#if defined(SLUICE_ENABLE_USDT) && (SLUICE_ENABLE_USDT) && defined(__linux__) && defined(__has_include)
#  if __has_include(<sluice/telemetry/module_usdt.hpp>)
#    include <sluice/telemetry/module_usdt.hpp>
#  endif
#endif
#ifndef SLUICE_NET_USDT_PBUF_ENOBUFS
#  define SLUICE_NET_USDT_PBUF_ENOBUFS(ring_id, bgid, inflight_ops) \
       do {                                                         \
           (void)(ring_id);                                         \
           (void)(bgid);                                            \
           (void)(inflight_ops);                                    \
       } while (0)
#endif
#ifndef SLUICE_NET_USDT_MULTISHOT_FALLBACK
#  define SLUICE_NET_USDT_MULTISHOT_FALLBACK(fd, err_code, global_flag) \
       do {                                                             \
           (void)(fd);                                                  \
           (void)(err_code);                                            \
           (void)(global_flag);                                         \
       } while (0)
#endif
#ifndef SLUICE_NET_USDT_SEND_ZC_NOTIF
#  define SLUICE_NET_USDT_SEND_ZC_NOTIF(fd, bytes, notif_flags) \
       do {                                                     \
           (void)(fd);                                          \
           (void)(bytes);                                       \
           (void)(notif_flags);                                 \
       } while (0)
#endif

#ifndef __NR_io_uring_setup
#define __NR_io_uring_setup 425
#endif
#ifndef __NR_io_uring_enter
#define __NR_io_uring_enter 426
#endif
#ifndef __NR_io_uring_register
#define __NR_io_uring_register 427
#endif

// Local fallbacks for modern io_uring constants (zero liburing or high-version header dependency).
#ifndef IOSQE_FIXED_FILE
#define IOSQE_FIXED_FILE (1U << 0)
#endif
#ifndef IORING_SETUP_R_DISABLED
#define IORING_SETUP_R_DISABLED (1U << 6)
#endif
#ifndef IORING_SETUP_SINGLE_ISSUER
#define IORING_SETUP_SINGLE_ISSUER (1U << 12)
#endif
#ifndef IORING_SETUP_DEFER_TASKRUN
#define IORING_SETUP_DEFER_TASKRUN (1U << 13)
#endif
#ifndef IORING_SQ_TASKRUN
#define IORING_SQ_TASKRUN (1U << 2)
#endif
#ifndef IORING_ENTER_EXT_ARG
#define IORING_ENTER_EXT_ARG (1U << 3)
#endif
#ifndef IORING_FEAT_EXT_ARG
#define IORING_FEAT_EXT_ARG (1U << 8)
#endif
#ifndef IORING_REGISTER_FILES
#define IORING_REGISTER_FILES 2U
#endif
#ifndef IORING_UNREGISTER_FILES
#define IORING_UNREGISTER_FILES 3U
#endif
#ifndef IORING_REGISTER_FILES_UPDATE
#define IORING_REGISTER_FILES_UPDATE 6U
#endif
#ifndef IORING_REGISTER_ENABLE_RINGS
#define IORING_REGISTER_ENABLE_RINGS 12U
#endif
#ifndef IORING_REGISTER_SEND_MSG_RING
#define IORING_REGISTER_SEND_MSG_RING 31U
#endif
#ifndef IORING_OP_MSG_RING
#define IORING_OP_MSG_RING 40U
#endif
#ifndef IOSQE_BUFFER_SELECT
#define IOSQE_BUFFER_SELECT (1U << 5)
#endif
#ifndef IORING_ACCEPT_MULTISHOT
#define IORING_ACCEPT_MULTISHOT (1U << 0)
#endif
#ifndef IORING_RECV_MULTISHOT
#define IORING_RECV_MULTISHOT (1U << 1)
#endif
#ifndef IORING_CQE_F_BUFFER
#define IORING_CQE_F_BUFFER (1U << 0)
#endif
#ifndef IORING_CQE_F_MORE
#define IORING_CQE_F_MORE (1U << 1)
#endif
#ifndef IORING_CQE_BUFFER_SHIFT
#define IORING_CQE_BUFFER_SHIFT 16
#endif
#ifndef IORING_REGISTER_RING_FDS
#define IORING_REGISTER_RING_FDS 20
#endif
#ifndef IORING_UNREGISTER_RING_FDS
#define IORING_UNREGISTER_RING_FDS 21
#endif
#ifndef IORING_ENTER_REGISTERED_RING
#define IORING_ENTER_REGISTERED_RING (1U << 4)
#endif
#ifndef IORING_REGISTER_BUFFERS
#define IORING_REGISTER_BUFFERS 0U
#endif
#ifndef IORING_UNREGISTER_BUFFERS
#define IORING_UNREGISTER_BUFFERS 1U
#endif
#ifndef IORING_RECVSEND_FIXED_BUF
#define IORING_RECVSEND_FIXED_BUF (1U << 2)
#endif
#ifndef IORING_SETUP_COOP_TASKRUN
#define IORING_SETUP_COOP_TASKRUN (1U << 8)
#endif
#ifndef IORING_SETUP_TASKRUN_FLAG
#define IORING_SETUP_TASKRUN_FLAG (1U << 9)
#endif
#ifndef IORING_OP_READ_FIXED
#define IORING_OP_READ_FIXED 4U
#endif
#ifndef IORING_OP_RECVMSG
#define IORING_OP_RECVMSG 10U
#endif
#ifndef IORING_OP_FUTEX_WAIT
#define IORING_OP_FUTEX_WAIT 51U
#endif
#ifndef FUTEX2_SIZE_U32
#define FUTEX2_SIZE_U32 0x02U
#endif
#ifndef FUTEX2_PRIVATE
#define FUTEX2_PRIVATE 0x80U
#endif
#ifndef FUTEX_BITSET_MATCH_ANY
#define FUTEX_BITSET_MATCH_ANY 0xFFFFFFFFU
#endif

namespace sluice {
namespace net {
namespace {

struct SluiceIoUringRecvmsgOut {
    uint32_t namelen;
    uint32_t controllen;
    uint32_t payloadlen;
    uint32_t flags;
};
static_assert(sizeof(SluiceIoUringRecvmsgOut) == 16u, "io_uring_recvmsg_out ABI");

constexpr uint64_t kCancelTagBit = uint64_t{1} << 62u;
constexpr uint32_t kInvalidReq   = 0xFFFFFFFFu;
static_assert(kInvalidReq == kInvalidSlot, "kInvalidReq must match kInvalidSlot");
constexpr uint32_t kMaxPbufGroups = 4u;
constexpr uint32_t kDefaultSqEntries = 256u;
constexpr uint32_t kReqGenMask = 0x3FFFFFFFu; // Top 2 bits reserved (wake & cancel tag)
constexpr uint8_t  kSlotAuxFixedRegistered = 1u << 0; // Stored in FdSlot::reserved[0]
constexpr uint32_t kMaxMultishotSlotsLimit = 65535u;  // 16-bit 1-based tag in FdSlot::reserved[1..2]
constexpr uint16_t kMshotQueueCap          = 32u;     // Bounded per-slot multishot CQE ring

inline uint16_t get_mshot_tag(const FdSlot& slot) noexcept {
    return static_cast<uint16_t>(slot.reserved[1]) |
           static_cast<uint16_t>(static_cast<uint16_t>(slot.reserved[2]) << 8u);
}

inline void set_mshot_tag(FdSlot& slot, uint16_t tag) noexcept {
    slot.reserved[1] = static_cast<uint8_t>(tag & 0xFFu);
    slot.reserved[2] = static_cast<uint8_t>((tag >> 8u) & 0xFFu);
}

struct SluiceUringFilesUpdate {
    uint32_t offset;
    uint32_t resv;
    uint64_t fds;
};
static_assert(sizeof(SluiceUringFilesUpdate) == 16u, "SluiceUringFilesUpdate ABI");

struct SluiceUringRsrcUpdate {
    uint32_t offset;
    uint32_t resv;
    uint64_t data;
};
static_assert(sizeof(SluiceUringRsrcUpdate) == 16u, "SluiceUringRsrcUpdate ABI");

struct SluiceKernelTimespec {
    int64_t tv_sec;
    int64_t tv_nsec;
};
static_assert(sizeof(SluiceKernelTimespec) == 16u, "SluiceKernelTimespec ABI");

struct SluiceUringGeteventsArg {
    uint64_t sigmask;
    uint32_t sigmask_sz;
    uint32_t pad;
    uint64_t ts;
};
static_assert(sizeof(SluiceUringGeteventsArg) == 24u, "SluiceUringGeteventsArg ABI");

inline bool env_flag_enabled(const char* name) noexcept {
    const char* val = std::getenv(name);
    return val != nullptr && val[0] == '1' && val[1] == '\0';
}

inline int sys_io_uring_setup(uint32_t entries, struct io_uring_params* params) noexcept {
    return static_cast<int>(::syscall(__NR_io_uring_setup, entries, params));
}

inline int sys_io_uring_enter(int fd, uint32_t to_submit, uint32_t min_complete,
                              uint32_t flags, void* arg, std::size_t argsz) noexcept {
    return static_cast<int>(::syscall(__NR_io_uring_enter, fd, to_submit, min_complete, flags, arg, argsz));
}

inline int sys_io_uring_register(int fd, uint32_t opcode, void* arg, uint32_t nr_args) noexcept {
    return static_cast<int>(::syscall(__NR_io_uring_register, fd, opcode, arg, nr_args));
}

inline bool send_msg_ring_wake(int ring_fd) noexcept {
    if (ring_fd < 0) {
        return false;
    }
    struct io_uring_sqe msg{};
    msg.opcode = IORING_OP_MSG_RING;
    msg.fd = ring_fd;
    msg.len = 0u;
    msg.off = Reactor::kWakeUdata;
    return sys_io_uring_register(-1, IORING_REGISTER_SEND_MSG_RING, &msg, 1u) == 0;
}

inline void write_eventfd_raw(int wake_efd) noexcept {
    if (wake_efd < 0) {
        return;
    }
    const uint64_t one = 1u;
    for (;;) {
        const ssize_t n = ::write(wake_efd, &one, sizeof(one));
        if (n >= 0) {
            return;
        }
        if (errno == EINTR) {
            continue;
        }
        return;
    }
}

inline bool drain_eventfd_check(int wake_efd) noexcept {
    if (wake_efd < 0) {
        return false;
    }
    bool drained = false;
    uint64_t val = 0u;
    for (;;) {
        const ssize_t n = ::read(wake_efd, &val, sizeof(val));
        if (n > 0) {
            drained = true;
            continue;
        }
        if (n < 0 && errno == EINTR) {
            continue;
        }
        return drained;
    }
}

inline void drain_eventfd_raw(int wake_efd) noexcept {
    (void)drain_eventfd_check(wake_efd);
}

inline uint32_t next_slot_generation(uint32_t g) noexcept {
    return (g == std::numeric_limits<uint32_t>::max()) ? 1u : (g + 1u);
}

inline uint32_t next_req_generation(uint32_t g) noexcept {
    const uint32_t next = (g + 1u) & kReqGenMask;
    return (next == 0u) ? 1u : next;
}

inline uint64_t encode_req_udata(uint32_t gen, uint32_t idx) noexcept {
    return (static_cast<uint64_t>(gen & kReqGenMask) << 32u) | static_cast<uint64_t>(idx);
}

inline uint32_t decode_req_gen(uint64_t udata) noexcept {
    return static_cast<uint32_t>((udata >> 32u) & kReqGenMask);
}

inline uint32_t decode_req_idx(uint64_t udata) noexcept {
    return static_cast<uint32_t>(udata & 0xFFFFFFFFu);
}

template <typename T>
inline void reactor_add(std::atomic<T>& counter, T delta) noexcept {
    counter.store(static_cast<T>(counter.load(std::memory_order_relaxed) + delta),
                  std::memory_order_relaxed);
}

template <typename T>
inline void reactor_sub(std::atomic<T>& counter, T delta) noexcept {
    counter.store(static_cast<T>(counter.load(std::memory_order_relaxed) - delta),
                  std::memory_order_relaxed);
}

inline bool sockaddr_storage_to_unix_addr(
    const struct sockaddr_storage& ss, socklen_t len, UnixAddress& out_addr) noexcept {
    out_addr = UnixAddress{};
    if (ss.ss_family != AF_UNIX || len <= static_cast<socklen_t>(offsetof(struct sockaddr_un, sun_path))) {
        return false;
    }
    const auto* sun = reinterpret_cast<const struct sockaddr_un*>(&ss);
    const std::size_t max_bytes =
        static_cast<std::size_t>(len) - offsetof(struct sockaddr_un, sun_path);
    const void* nul = std::memchr(sun->sun_path, '\0', max_bytes);
    const std::size_t path_len = (nul != nullptr)
        ? static_cast<std::size_t>(static_cast<const char*>(nul) - sun->sun_path)
        : max_bytes;
    if (path_len == 0u || path_len > kMaxUnixPathLen) {
        return false;
    }
    auto res = UnixAddress::from_path(sun->sun_path, path_len);
    if (!res) {
        return false;
    }
    out_addr = *res;
    return true;
}

struct InFlightReq {
    uint32_t                gen = 1u;
    uint32_t                next_free = kInvalidReq;
    uint32_t                cancel_retry_prev = kInvalidReq;
    uint32_t                cancel_retry_next = kInvalidReq;
    uint32_t                slot_idx = kInvalidSlot;
    uint32_t                slot_gen = 0u;
    IoOpNode*               op = nullptr;
    uint64_t                user_data = 0u;
    bool                    in_use = false;
    bool                    is_read = false;
    bool                    is_multishot = false;
    uint32_t                mshot_idx = kInvalidReq;
    bool                    cancel_submitted = false;
    bool                    cancel_retry_counted = false;
    bool                    cancel_unlinked = false;
    bool                    cqe_done = false;
    bool                    closed_by_fd = false;
    bool                    suspend_cancelling = false;
    bool                    rearm_after_suspend_cancel = false;
    bool                    suspended_cqe_held = false;
    bool                    used_send_zc = false;
    bool                    used_fixed_buf = false;
    bool                    used_pbuf_ring = false;
    bool                    awaiting_notif = false;
    bool                    notif_done = false;
    bool                    primary_done = false;
    bool                    primary_has_err = false;
    cxx::Error              primary_err = cxx::Error::internal;
    int32_t                 primary_os_err = 0;
    std::size_t             primary_bytes = 0u;
    int32_t                 primary_accepted_fd = -1;
    uint16_t                primary_flags = 0u;
    uint16_t                primary_bid = 0u;
    uint16_t                pbuf_bgid = 0u;
    struct sockaddr_storage addr_ss{};
    socklen_t               addr_len = 0u;
    struct iovec            iovs[kMaxIoVecs]{};
    struct msghdr           msg{};
};

enum class MshotKind : uint8_t {
    accept      = 0u,
    recv        = 1u,
    udp_recvmsg = 2u,
};

struct MshotEvent {
    int32_t    res = 0;            // accepted_fd (accept) or payload_len (udp_recvmsg) or bytes / -errno (recv)
    uint32_t   payload_offset = 0u;// offset inside pbuf slot (udp_recvmsg)
    uint16_t   bid = 0u;           // PBUF_RING buffer id (recv / udp_recvmsg)
    uint16_t   flags = 0u;         // kIoResultFlagBufSelected | kIoResultFlagTruncated
    SocketAddr peer{};             // parsed peer address (udp_recvmsg)
};

struct MultishotSlot {
    bool          in_use = false;
    MshotKind     kind = MshotKind::recv;
    bool          sqe_active = false;
    bool          cancel_submitted = false;
    bool          closing = false;
    bool          need_enobufs_rearm = false;
    bool          in_enobufs_list = false;
    bool          overflow_err = false;
    uint16_t      enobufs_seen_tail = 0u;
    uint16_t      pbuf_bgid = 0u;
    uint32_t      slot_idx = kInvalidSlot;
    uint32_t      slot_gen = 0u;
    uint32_t      req_idx = kInvalidReq;
    uint32_t      next_free = kInvalidReq;
    uint32_t      next_enobufs_rearm = kInvalidReq;
    uint16_t      q_head = 0u;
    uint16_t      q_tail = 0u;
    uint16_t      q_count = 0u;
    struct msghdr udp_msg_tpl{};
    MshotEvent    queue[kMshotQueueCap]{};
};

struct PbufRingSlot {
    bool                    active = false;
    uint16_t                bgid = 0u;
    uint16_t                entries = 0u;
    uint16_t                mask = 0u;
    uint16_t                tail = 0u;
    uint16_t                consumed = 0u;
    uint32_t                buf_bytes = 0u;
    std::byte*              base_addr = nullptr;
    void*                   ring_mem = nullptr;
    std::size_t             ring_mem_sz = 0u;
    struct io_uring_buf_ring* br = nullptr;
};

struct UringState {
    void*                   sq_ring_ptr = nullptr;
    std::size_t             sq_ring_sz = 0u;
    void*                   cq_ring_ptr = nullptr;
    std::size_t             cq_ring_sz = 0u;
    bool                    single_mmap = false;
    struct io_uring_sqe*    sqes = nullptr;
    std::size_t             sqes_sz = 0u;

    uint32_t*               sq_khead = nullptr;
    uint32_t*               sq_ktail = nullptr;
    uint32_t*               sq_kring_mask = nullptr;
    uint32_t*               sq_kring_entries = nullptr;
    uint32_t*               sq_kflags = nullptr;
    uint32_t*               sq_array = nullptr;
    uint32_t                sq_pending_tail = 0u;
    uint32_t                sq_unsubmitted = 0u;

    uint32_t*               cq_khead = nullptr;
    uint32_t*               cq_ktail = nullptr;
    uint32_t*               cq_kring_mask = nullptr;
    uint32_t*               cq_kring_entries = nullptr;
    struct io_uring_cqe*    cqes = nullptr;

    UringCapabilities       caps{};
    ZeroCopyConfig          zc_cfg{};
    ZeroCopyStats           zc_stats{};
    bool                    wake_armed = false;
    bool                    wake_multishot = false;
    bool                    has_ext_arg = false;
    bool                    ring_needs_enable = false;
    bool                    ring_fd_reg_attempted = false;
    int32_t                 registered_ring_fd = -1;
    bool                    has_registered_ring_tid = false;
    pthread_t               registered_ring_tid{};
    bool                    want_msg_ring_wake = false;
    bool                    pre_enable_wake_seen = false;
    int32_t                 wake_efd_ref = -1;
    std::atomic<bool>*      wake_pending_ptr = nullptr;
    std::atomic<bool>       atomic_msg_ring_wake{false};
    std::atomic<bool>       msg_ring_fallback_requested{false};
    std::atomic<uint64_t>   msg_ring_wake_fallbacks{0u};

    InFlightReq*            reqs = nullptr;
    uint32_t                req_cap = 0u;
    uint32_t                req_free_head = kInvalidReq;
    uint32_t                req_in_use = 0u;
    uint32_t                pending_cancel_retries = 0u;
    uint32_t                cancel_retry_head = kInvalidReq;
    uint32_t                cancel_retry_tail = kInvalidReq;

    PbufRingSlot            pbufs[kMaxPbufGroups]{};
    IoVec*                  fixed_bufs = nullptr;
    uint32_t                fixed_buf_count = 0u;
    MultishotSlot*          mshots = nullptr;
    uint32_t                mshot_cap = 0u;
    uint32_t                mshot_free_head = kInvalidReq;
    uint32_t                enobufs_rearm_head = kInvalidReq;
    uint32_t                pending_enobufs_rearms = 0u;

    [[nodiscard]] bool validate_fixed_buf_slice(
        uint16_t buf_idx, const void* ptr, std::size_t len) const noexcept {
        if (fixed_bufs == nullptr || static_cast<uint32_t>(buf_idx) >= fixed_buf_count ||
            ptr == nullptr) {
            return false;
        }
        const IoVec& slot = fixed_bufs[buf_idx];
        if (slot.base == nullptr || len > slot.len) {
            return false;
        }
        const uintptr_t base_addr = reinterpret_cast<uintptr_t>(slot.base);
        const uintptr_t p_addr = reinterpret_cast<uintptr_t>(ptr);
        if (p_addr < base_addr) {
            return false;
        }
        const uintptr_t off = p_addr - base_addr;
        return off <= slot.len && len <= (slot.len - off);
    }

    struct io_uring_sqe* get_sqe() noexcept {
        const uint32_t mask = *sq_kring_mask;
        const uint32_t head = __atomic_load_n(sq_khead, __ATOMIC_ACQUIRE);
        if ((sq_pending_tail - head) >= *sq_kring_entries) {
            return nullptr;
        }
        const uint32_t idx = sq_pending_tail & mask;
        struct io_uring_sqe* sqe = &sqes[idx];
        std::memset(sqe, 0, sizeof(*sqe));
        sq_array[idx] = idx;
        ++sq_pending_tail;
        ++sq_unsubmitted;
        return sqe;
    }

    void publish_sq_tail() noexcept {
        if (sq_unsubmitted > 0u) {
            __atomic_store_n(sq_ktail, sq_pending_tail, __ATOMIC_RELEASE);
        }
    }

    bool cq_overflow() const noexcept {
        return sq_kflags != nullptr &&
               (__atomic_load_n(sq_kflags, __ATOMIC_RELAXED) & IORING_SQ_CQ_OVERFLOW) != 0u;
    }

    bool needs_taskrun_enter() const noexcept {
        return sq_kflags != nullptr &&
               (__atomic_load_n(sq_kflags, __ATOMIC_RELAXED) &
                (IORING_SQ_CQ_OVERFLOW | IORING_SQ_TASKRUN)) != 0u;
    }

    bool update_fixed_file(int ring_fd, uint32_t slot_idx, int32_t fd) noexcept {
        if (ring_fd < 0 || !caps.has_fixed_files || slot_idx >= caps.fixed_file_capacity) {
            return false;
        }
        int32_t fds[1] = {fd};
        SluiceUringFilesUpdate upd{};
        upd.offset = slot_idx;
        upd.resv = 0u;
        upd.fds = reinterpret_cast<uint64_t>(&fds[0]);
        return sys_io_uring_register(ring_fd, IORING_REGISTER_FILES_UPDATE, &upd, 1u) == 1;
    }

    bool probe_msg_ring_self(int ring_fd) noexcept {
        if (!send_msg_ring_wake(ring_fd)) {
            return false;
        }
        // In DEFER_TASKRUN mode, flush deferred task_work without submitting pending SQEs or blocking.
        (void)sys_io_uring_enter(ring_fd, 0u, 0u, IORING_ENTER_GETEVENTS, nullptr, 0u);

        const uint32_t mask = *cq_kring_mask;
        uint32_t head = *cq_khead;
        uint32_t tail = __atomic_load_n(cq_ktail, __ATOMIC_ACQUIRE);
        if (head == tail) {
            (void)sys_io_uring_enter(ring_fd, 0u, 0u, IORING_ENTER_GETEVENTS, nullptr, 0u);
            tail = __atomic_load_n(cq_ktail, __ATOMIC_ACQUIRE);
        }
        if (head != tail) {
            const struct io_uring_cqe& first = cqes[head & mask];
            if (first.user_data == Reactor::kWakeUdata && first.res >= 0) {
                __atomic_store_n(cq_khead, head + 1u, __ATOMIC_RELEASE);
                return true;
            }
            for (uint32_t cur = head; cur != tail; ++cur) {
                const struct io_uring_cqe& cqe = cqes[cur & mask];
                if (cqe.user_data == Reactor::kWakeUdata && cqe.res >= 0) {
                    return true;
                }
            }
        }
        return false;
    }

    int ensure_ring_enabled(int ring_fd) noexcept {
        if (!ring_needs_enable) {
            return 0;
        }
        if (ring_fd < 0) {
            return -EBADF;
        }
        if (sys_io_uring_register(ring_fd, IORING_REGISTER_ENABLE_RINGS, nullptr, 0u) < 0) {
            return -errno;
        }
        ring_needs_enable = false;

        if (wake_pending_ptr != nullptr &&
            wake_pending_ptr->load(std::memory_order_seq_cst)) {
            pre_enable_wake_seen = true;
        }

        if (want_msg_ring_wake) {
            if (probe_msg_ring_self(ring_fd)) {
                caps.has_msg_ring_wake = true;
                // Dekker publish: publish atomic_msg_ring_wake = true (seq_cst) BEFORE draining wake_efd.
                atomic_msg_ring_wake.store(true, std::memory_order_seq_cst);
                if (drain_eventfd_check(wake_efd_ref)) {
                    pre_enable_wake_seen = true;
                }
            } else {
                caps.has_msg_ring_wake = false;
                atomic_msg_ring_wake.store(false, std::memory_order_release);
                arm_wake_poll(wake_efd_ref);
            }
        } else {
            arm_wake_poll(wake_efd_ref);
        }
        return 0;
    }

    [[nodiscard]] bool on_registered_ring_thread() const noexcept {
        return registered_ring_fd >= 0 &&
               has_registered_ring_tid &&
               (::pthread_equal(::pthread_self(), registered_ring_tid) != 0);
    }

    void try_register_ring_fd(int ring_fd) noexcept {
        if (ring_fd < 0 || ring_fd_reg_attempted) {
            return;
        }
        ring_fd_reg_attempted = true;
        if (env_flag_enabled("SLUICE_NET_URING_DISABLE_REG_RING_FD")) {
            return;
        }
        SluiceUringRsrcUpdate up{};
        up.offset = std::numeric_limits<uint32_t>::max();
        up.resv = 0u;
        up.data = static_cast<uint64_t>(static_cast<uint32_t>(ring_fd));
        if (sys_io_uring_register(ring_fd, IORING_REGISTER_RING_FDS, &up, 1u) == 1) {
            registered_ring_fd = static_cast<int32_t>(up.offset);
            registered_ring_tid = ::pthread_self();
            has_registered_ring_tid = true;
            caps.has_registered_ring_fd = true;
        }
    }

    void unregister_ring_fd(int ring_fd) noexcept {
        if (ring_fd >= 0 && on_registered_ring_thread()) {
            SluiceUringRsrcUpdate up{};
            up.offset = static_cast<uint32_t>(registered_ring_fd);
            up.resv = 0u;
            up.data = 0u;
            (void)sys_io_uring_register(ring_fd, IORING_UNREGISTER_RING_FDS, &up, 1u);
        }
        registered_ring_fd = -1;
        has_registered_ring_tid = false;
        caps.has_registered_ring_fd = false;
    }

    int flush_sq(int ring_fd, uint32_t min_complete = 0u, uint32_t enter_flags = 0u) noexcept {
        if (ring_fd < 0) {
            return -EBADF;
        }
        if (ring_needs_enable) {
            const int erc = ensure_ring_enabled(ring_fd);
            if (erc < 0) {
                return erc;
            }
        }
        uint32_t to_submit = sq_unsubmitted;
        if (to_submit == 0u && min_complete == 0u && enter_flags == 0u) {
            return 0;
        }
        if (to_submit > 0u) {
            __atomic_store_n(sq_ktail, sq_pending_tail, __ATOMIC_RELEASE);
        }
        uint32_t flags = enter_flags;
        if (min_complete > 0u) {
            flags |= IORING_ENTER_GETEVENTS;
        }
        const bool use_reg = on_registered_ring_thread();
        const int enter_fd = use_reg ? registered_ring_fd : ring_fd;
        if (use_reg) {
            flags |= IORING_ENTER_REGISTERED_RING;
        }
        int rc = 0;
        for (;;) {
            rc = sys_io_uring_enter(enter_fd, to_submit, min_complete, flags, nullptr, 0u);
            const int err = (rc < 0) ? errno : 0;
            sq_unsubmitted = sq_pending_tail - __atomic_load_n(sq_khead, __ATOMIC_ACQUIRE);
            if (rc >= 0) {
                return rc;
            }
            if (err == EINTR) {
                if (min_complete > 0u) {
                    return -EINTR;
                }
                to_submit = sq_unsubmitted;
                if (to_submit == 0u && enter_flags == 0u) {
                    return 0;
                }
                continue;
            }
            return -err;
        }
    }

    int flush_sq_timed(int ring_fd, uint64_t timeout_ms) noexcept {
        if (ring_fd < 0) {
            return -EBADF;
        }
        if (ring_needs_enable) {
            const int erc = ensure_ring_enabled(ring_fd);
            if (erc < 0) {
                return erc;
            }
        }
        const uint32_t to_submit = sq_unsubmitted;
        if (to_submit > 0u) {
            __atomic_store_n(sq_ktail, sq_pending_tail, __ATOMIC_RELEASE);
        }
        SluiceKernelTimespec ts{};
        ts.tv_sec = static_cast<int64_t>(timeout_ms / 1000u);
        ts.tv_nsec = static_cast<int64_t>((timeout_ms % 1000u) * 1000000u);
        SluiceUringGeteventsArg arg{};
        arg.sigmask = 0u;
        arg.sigmask_sz = 0u;
        arg.pad = 0u;
        arg.ts = reinterpret_cast<uint64_t>(&ts);
        const bool use_reg = on_registered_ring_thread();
        const int enter_fd = use_reg ? registered_ring_fd : ring_fd;
        uint32_t flags = IORING_ENTER_GETEVENTS | IORING_ENTER_EXT_ARG;
        if (use_reg) {
            flags |= IORING_ENTER_REGISTERED_RING;
        }
        const int rc = sys_io_uring_enter(
            enter_fd, to_submit, 1u, flags, &arg, sizeof(arg));
        const int err = (rc < 0) ? errno : 0;
        sq_unsubmitted = sq_pending_tail - __atomic_load_n(sq_khead, __ATOMIC_ACQUIRE);
        if (rc >= 0) {
            return rc;
        }
        return -err;
    }

    uint32_t alloc_req() noexcept {
        if (req_free_head == kInvalidReq) {
            return kInvalidReq;
        }
        const uint32_t idx = req_free_head;
        InFlightReq& r = reqs[idx];
        req_free_head = r.next_free;
        r.next_free = kInvalidReq;
        r.cancel_retry_prev = kInvalidReq;
        r.cancel_retry_next = kInvalidReq;
        r.slot_idx = kInvalidSlot;
        r.slot_gen = 0u;
        r.op = nullptr;
        r.in_use = true;
        r.is_read = false;
        r.is_multishot = false;
        r.mshot_idx = kInvalidReq;
        r.cancel_submitted = false;
        r.cancel_retry_counted = false;
        r.cancel_unlinked = false;
        r.cqe_done = false;
        r.closed_by_fd = false;
        r.suspend_cancelling = false;
        r.rearm_after_suspend_cancel = false;
        r.suspended_cqe_held = false;
        r.used_send_zc = false;
        r.used_fixed_buf = false;
        r.used_pbuf_ring = false;
        r.awaiting_notif = false;
        r.notif_done = false;
        r.primary_done = false;
        r.primary_has_err = false;
        r.primary_err = cxx::Error::internal;
        r.primary_os_err = 0;
        r.primary_bytes = 0u;
        r.primary_accepted_fd = -1;
        r.primary_flags = 0u;
        r.primary_bid = 0u;
        r.pbuf_bgid = 0u;
        r.addr_len = 0u;
        r.user_data = encode_req_udata(r.gen, idx);
        ++req_in_use;
        return idx;
    }

    void push_cancel_retry(uint32_t idx) noexcept {
        if (idx >= req_cap) {
            return;
        }
        InFlightReq& r = reqs[idx];
        if (!r.in_use || r.cancel_retry_counted) {
            return;
        }
        r.cancel_retry_counted = true;
        r.cancel_retry_prev = cancel_retry_tail;
        r.cancel_retry_next = kInvalidReq;
        if (cancel_retry_tail != kInvalidReq) {
            reqs[cancel_retry_tail].cancel_retry_next = idx;
        } else {
            cancel_retry_head = idx;
        }
        cancel_retry_tail = idx;
        ++pending_cancel_retries;
    }

    void unlink_cancel_retry(uint32_t idx) noexcept {
        if (idx >= req_cap) {
            return;
        }
        InFlightReq& r = reqs[idx];
        if (!r.cancel_retry_counted) {
            return;
        }
        const uint32_t prev = r.cancel_retry_prev;
        const uint32_t next = r.cancel_retry_next;
        if (prev != kInvalidReq) {
            reqs[prev].cancel_retry_next = next;
        } else {
            cancel_retry_head = next;
        }
        if (next != kInvalidReq) {
            reqs[next].cancel_retry_prev = prev;
        } else {
            cancel_retry_tail = prev;
        }
        r.cancel_retry_prev = kInvalidReq;
        r.cancel_retry_next = kInvalidReq;
        r.cancel_retry_counted = false;
        if (pending_cancel_retries > 0u) {
            --pending_cancel_retries;
        }
    }

    void free_req(uint32_t idx) noexcept {
        if (idx >= req_cap || !reqs[idx].in_use) {
            return;
        }
        InFlightReq& r = reqs[idx];
        unlink_cancel_retry(idx);
        if (r.op != nullptr && r.op->req_idx == idx) {
            r.op->req_idx = kInvalidReq;
        }
        r.in_use = false;
        r.is_multishot = false;
        r.mshot_idx = kInvalidReq;
        r.op = nullptr;
        r.cancel_submitted = false;
        r.cancel_unlinked = false;
        r.cqe_done = false;
        r.closed_by_fd = false;
        r.suspend_cancelling = false;
        r.rearm_after_suspend_cancel = false;
        r.suspended_cqe_held = false;
        r.used_pbuf_ring = false;
        r.awaiting_notif = false;
        r.notif_done = false;
        r.primary_done = false;
        r.primary_accepted_fd = -1;
        r.gen = next_req_generation(r.gen);
        r.next_free = req_free_head;
        req_free_head = idx;
        --req_in_use;
    }

    void init_mshot_pool() noexcept {
        mshot_free_head = kInvalidReq;
        enobufs_rearm_head = kInvalidReq;
        pending_enobufs_rearms = 0u;
        if (mshots == nullptr) {
            return;
        }
        for (uint32_t i = mshot_cap; i > 0u; --i) {
            const uint32_t idx = i - 1u;
            mshots[idx] = MultishotSlot{};
            mshots[idx].next_free = mshot_free_head;
            mshot_free_head = idx;
        }
    }

    uint32_t alloc_mshot() noexcept {
        if (mshots == nullptr || mshot_free_head == kInvalidReq) {
            return kInvalidReq;
        }
        const uint32_t idx = mshot_free_head;
        MultishotSlot& ms = mshots[idx];
        mshot_free_head = ms.next_free;
        ms = MultishotSlot{};
        ms.in_use = true;
        ms.next_free = kInvalidReq;
        return idx;
    }

    void drain_cleanup_mshot_queue(MultishotSlot& ms) noexcept {
        while (ms.q_count > 0u) {
            const MshotEvent ev = ms.queue[ms.q_head];
            ms.q_head = static_cast<uint16_t>((ms.q_head + 1u) % kMshotQueueCap);
            --ms.q_count;
            if (ms.kind == MshotKind::accept) {
                if (ev.res >= 0) {
                    int32_t ce = 0;
                    (void)SocketApi::close_raw(ev.res, ce);
                }
            } else if ((ev.flags & kIoResultFlagBufSelected) != 0u) {
                replenish_orphan_pbuf(ms.pbuf_bgid, ev.bid);
            }
        }
        ms.q_head = 0u;
        ms.q_tail = 0u;
    }

    void push_enobufs_rearm(uint32_t ms_idx) noexcept {
        if (mshots == nullptr || ms_idx >= mshot_cap) {
            return;
        }
        MultishotSlot& ms = mshots[ms_idx];
        if (!ms.need_enobufs_rearm) {
            ms.need_enobufs_rearm = true;
            ++pending_enobufs_rearms;
        }
        if (!ms.in_enobufs_list) {
            ms.next_enobufs_rearm = enobufs_rearm_head;
            enobufs_rearm_head = ms_idx;
            ms.in_enobufs_list = true;
        }
    }

    void free_mshot(uint32_t ms_idx) noexcept {
        if (mshots == nullptr || ms_idx >= mshot_cap || !mshots[ms_idx].in_use) {
            return;
        }
        MultishotSlot& ms = mshots[ms_idx];
        drain_cleanup_mshot_queue(ms);
        if (ms.need_enobufs_rearm && pending_enobufs_rearms > 0u) {
            --pending_enobufs_rearms;
        }
        if (ms.in_enobufs_list) {
            // Unlink ms_idx from intrusive enobufs_rearm_head list so free slot is never visited.
            uint32_t* pp = &enobufs_rearm_head;
            while (*pp != kInvalidReq) {
                if (*pp == ms_idx) {
                    *pp = ms.next_enobufs_rearm;
                    break;
                }
                pp = &mshots[*pp].next_enobufs_rearm;
            }
            ms.in_enobufs_list = false;
            ms.next_enobufs_rearm = kInvalidReq;
        }
        ms = MultishotSlot{};
        ms.next_free = mshot_free_head;
        mshot_free_head = ms_idx;
    }

    MultishotSlot* get_mshot_for_slot(const FdSlot& slot, uint32_t* out_idx = nullptr) noexcept {
        const uint16_t tag = get_mshot_tag(slot);
        if (tag == 0u || mshots == nullptr) {
            return nullptr;
        }
        const uint32_t idx = static_cast<uint32_t>(tag - 1u);
        if (idx >= mshot_cap || !mshots[idx].in_use || mshots[idx].closing) {
            return nullptr;
        }
        if (out_idx != nullptr) {
            *out_idx = idx;
        }
        return &mshots[idx];
    }

    bool push_mshot_event(MultishotSlot& ms, const MshotEvent& ev) noexcept {
        if (ms.q_count >= kMshotQueueCap) {
            return false;
        }
        ms.queue[ms.q_tail] = ev;
        ms.q_tail = static_cast<uint16_t>((ms.q_tail + 1u) % kMshotQueueCap);
        ++ms.q_count;
        return true;
    }

    bool pop_mshot_event(MultishotSlot& ms, MshotEvent& out) noexcept {
        if (ms.q_count == 0u) {
            return false;
        }
        out = ms.queue[ms.q_head];
        ms.q_head = static_cast<uint16_t>((ms.q_head + 1u) % kMshotQueueCap);
        --ms.q_count;
        return true;
    }

    bool submit_mshot_sqe(int ring_fd, FdSlot& slot, uint32_t ms_idx) noexcept {
        if (mshots == nullptr || ms_idx >= mshot_cap || !mshots[ms_idx].in_use || mshots[ms_idx].closing) {
            return false;
        }
        MultishotSlot& ms = mshots[ms_idx];
        if (ms.sqe_active) {
            return true;
        }
        const uint32_t ridx = alloc_req();
        if (ridx == kInvalidReq) {
            return false;
        }
        struct io_uring_sqe* sqe = get_sqe();
        if (sqe == nullptr) {
            (void)flush_sq(ring_fd);
            sqe = get_sqe();
            if (sqe == nullptr) {
                free_req(ridx);
                return false;
            }
        }
        InFlightReq& r = reqs[ridx];
        r.slot_idx = ms.slot_idx;
        r.slot_gen = ms.slot_gen;
        r.op = nullptr;
        r.is_read = true;
        r.is_multishot = true;
        r.mshot_idx = ms_idx;
        r.pbuf_bgid = ms.pbuf_bgid;

        sqe->user_data = r.user_data;
        if (caps.has_fixed_files &&
            (slot.reserved[0] & kSlotAuxFixedRegistered) != 0u &&
            ms.slot_idx < caps.fixed_file_capacity) {
            sqe->flags |= IOSQE_FIXED_FILE;
            sqe->fd = static_cast<int32_t>(ms.slot_idx);
        } else {
            sqe->fd = slot.fd;
        }

        if (ms.kind == MshotKind::accept) {
            sqe->opcode = IORING_OP_ACCEPT;
            sqe->ioprio = IORING_ACCEPT_MULTISHOT;
            sqe->addr = 0u;
            sqe->addr2 = 0u;
            sqe->accept_flags = SOCK_NONBLOCK | SOCK_CLOEXEC;
        } else if (ms.kind == MshotKind::udp_recvmsg) {
            sqe->opcode = static_cast<uint8_t>(IORING_OP_RECVMSG);
            sqe->ioprio = IORING_RECV_MULTISHOT;
            sqe->flags |= IOSQE_BUFFER_SELECT;
            sqe->buf_group = ms.pbuf_bgid;
            sqe->addr = reinterpret_cast<uint64_t>(&ms.udp_msg_tpl);
            sqe->len = 1u;
            sqe->msg_flags = 0u;
        } else {
            sqe->opcode = IORING_OP_RECV;
            sqe->ioprio = IORING_RECV_MULTISHOT;
            sqe->flags |= IOSQE_BUFFER_SELECT;
            sqe->buf_group = ms.pbuf_bgid;
            sqe->addr = 0u;
            sqe->len = 0u;
            sqe->msg_flags = 0u;
        }

        ms.sqe_active = true;
        ms.cancel_submitted = false;
        ms.req_idx = ridx;
        publish_sq_tail();
        return true;
    }

    void rearm_enobufs_mshots_for_bgid(
        int ring_fd, FdSlot* slots, uint32_t slot_cap, uint16_t bgid) noexcept {
        if (pending_enobufs_rearms == 0u || slots == nullptr || mshots == nullptr) {
            return;
        }
        uint32_t cur = enobufs_rearm_head;
        enobufs_rearm_head = kInvalidReq;
        uint32_t requeue_head = kInvalidReq;
        while (cur != kInvalidReq) {
            MultishotSlot& ms = mshots[cur];
            const uint32_t next = ms.next_enobufs_rearm;
            ms.next_enobufs_rearm = kInvalidReq;
            ms.in_enobufs_list = false;

            if (!ms.in_use || ms.kind == MshotKind::accept || ms.closing || ms.overflow_err || !ms.need_enobufs_rearm) {
                cur = next;
                continue;
            }
            bool keep_queued = true;
            if (!ms.sqe_active &&
                (bgid == 0xFFFFu || ms.pbuf_bgid == bgid) &&
                ms.slot_idx < slot_cap &&
                ms.q_count < kMshotQueueCap) {
                FdSlot& slot = slots[ms.slot_idx];
                if ((slot.flags & kSlotInUse) != 0u &&
                    slot.generation == ms.slot_gen &&
                    (slot.flags & kSlotReadSuspended) == 0u) {
                    const PbufRingSlot* ps = find_pbuf(ms.pbuf_bgid);
                    // Rearm only if at least one buffer was replenished since -ENOBUFS was reaped
                    // OR buffers are already available in the ring (delayed -ENOBUFS CQE reaped
                    // after an earlier batch already replenished buffers). Since entries <= 32768 < 65536,
                    // (tail - consumed) is exact modulo 65536 and == 0 when truly empty (0 livelock).
                    if (ps != nullptr &&
                        (ps->tail != ms.enobufs_seen_tail ||
                         static_cast<uint16_t>(ps->tail - ps->consumed) > 0u)) {
                        if (submit_mshot_sqe(ring_fd, slot, cur)) {
                            ms.need_enobufs_rearm = false;
                            if (pending_enobufs_rearms > 0u) {
                                --pending_enobufs_rearms;
                            }
                            keep_queued = false;
                        }
                    }
                }
            }
            if (keep_queued) {
                ms.next_enobufs_rearm = requeue_head;
                requeue_head = cur;
                ms.in_enobufs_list = true;
            }
            cur = next;
        }
        enobufs_rearm_head = requeue_head;
    }

    void note_pbuf_consumed(uint16_t bgid) noexcept {
        PbufRingSlot* ps = find_pbuf(bgid);
        if (ps != nullptr) {
            ps->consumed = static_cast<uint16_t>(ps->consumed + 1u);
        }
    }

    void replenish_orphan_pbuf(uint16_t bgid, uint16_t bid) noexcept {
        PbufRingSlot* ps = find_pbuf(bgid);
        if (ps == nullptr || ps->br == nullptr || ps->base_addr == nullptr || bid >= ps->entries) {
            return;
        }
        auto* br_bufs = static_cast<struct io_uring_buf*>(ps->ring_mem);
        auto* br_tail = reinterpret_cast<uint16_t*>(static_cast<uint8_t*>(ps->ring_mem) + 14u);
        const uint16_t idx = static_cast<uint16_t>(ps->tail & ps->mask);
        struct io_uring_buf& b = br_bufs[idx];
        b.addr = reinterpret_cast<uint64_t>(
            ps->base_addr + static_cast<std::size_t>(bid) * ps->buf_bytes);
        b.len = ps->buf_bytes;
        b.bid = bid;
        ps->tail = static_cast<uint16_t>(ps->tail + 1u);
        __atomic_store_n(br_tail, ps->tail, __ATOMIC_RELEASE);
        zc_stats.pbuf_replenishes += 1u;
    }

    uint32_t find_req_for_op(const IoOpNode* target) const noexcept {
        if (target == nullptr) {
            return kInvalidReq;
        }
        const uint32_t idx = target->req_idx;
        if (idx < req_cap && reqs[idx].in_use && reqs[idx].op == target) {
            return idx;
        }
        return kInvalidReq;
    }

    PbufRingSlot* find_pbuf(uint16_t bgid) noexcept {
        for (uint32_t i = 0u; i < kMaxPbufGroups; ++i) {
            if (pbufs[i].active && pbufs[i].bgid == bgid) {
                return &pbufs[i];
            }
        }
        return nullptr;
    }

    const PbufRingSlot* find_pbuf(uint16_t bgid) const noexcept {
        for (uint32_t i = 0u; i < kMaxPbufGroups; ++i) {
            if (pbufs[i].active && pbufs[i].bgid == bgid) {
                return &pbufs[i];
            }
        }
        return nullptr;
    }

    void arm_wake_poll(int wake_efd) noexcept {
        if (wake_armed || wake_efd < 0) {
            return;
        }
        struct io_uring_sqe* sqe = get_sqe();
        if (sqe == nullptr) {
            return;
        }
        sqe->opcode = IORING_OP_POLL_ADD;
        sqe->fd = wake_efd;
        sqe->poll32_events = POLLIN;
        sqe->user_data = Reactor::kWakeUdata;
        if (caps.has_poll_multi) {
            sqe->len = IORING_POLL_ADD_MULTI;
            wake_multishot = true;
        } else {
            wake_multishot = false;
        }
        wake_armed = true;
    }

    bool submit_async_cancel(int ring_fd, uint64_t target_udata, uint32_t req_idx) noexcept {
        struct io_uring_sqe* sqe = get_sqe();
        if (sqe == nullptr) {
            (void)flush_sq(ring_fd);
            sqe = get_sqe();
            if (sqe == nullptr) {
                return false;
            }
        }
        sqe->opcode = IORING_OP_ASYNC_CANCEL;
        sqe->addr = target_udata;
        sqe->user_data = kCancelTagBit | static_cast<uint64_t>(req_idx);
        return true;
    }

    bool retry_pending_cancels(int ring_fd) noexcept {
        if (pending_cancel_retries == 0u || cancel_retry_head == kInvalidReq) {
            return false;
        }
        bool any = false;
        uint32_t idx = cancel_retry_head;
        while (idx != kInvalidReq) {
            InFlightReq& r = reqs[idx];
            const uint32_t next = r.cancel_retry_next;
            if (!r.in_use || r.cancel_submitted || r.cqe_done || r.primary_done) {
                unlink_cancel_retry(idx);
                idx = next;
                continue;
            }
            if (!submit_async_cancel(ring_fd, r.user_data, idx)) {
                break;
            }
            r.cancel_submitted = true;
            unlink_cancel_retry(idx);
            any = true;
            idx = next;
        }
        return any;
    }

    void probe_capabilities(
        int ring_fd,
        bool want_accept_multishot,
        bool want_recv_multishot,
        bool want_udp_recvmsg_multishot) noexcept {
        caps.is_io_uring = true;
        caps.has_pbuf_ring = false;
        caps.has_send_zc = false;
        caps.has_poll_multi = false;
        caps.has_accept_multishot = false;
        caps.has_recv_multishot = false;
        caps.has_futex_wait = false;
        caps.has_read_fixed = false;
        caps.has_udp_recvmsg_multishot = false;

        bool has_accept_op = false;
        bool has_recv_op = false;
        bool has_recvmsg_op = false;
        constexpr uint32_t kProbeOps = 64u;
        alignas(8) uint8_t probe_buf[sizeof(struct io_uring_probe) +
                                     kProbeOps * sizeof(struct io_uring_probe_op)]{};
        auto* probe = reinterpret_cast<struct io_uring_probe*>(probe_buf);
        if (sys_io_uring_register(ring_fd, IORING_REGISTER_PROBE, probe, kProbeOps) == 0) {
            auto has_op = [probe](uint8_t op) noexcept -> bool {
                if (op >= probe->ops_len) {
                    return false;
                }
                return (probe->ops[op].flags & IO_URING_OP_SUPPORTED) != 0u;
            };
            caps.has_send_zc = has_op(IORING_OP_SEND_ZC);
            caps.has_poll_multi = has_op(IORING_OP_POLL_ADD);
            caps.has_futex_wait = has_op(static_cast<uint8_t>(IORING_OP_FUTEX_WAIT));
            caps.has_read_fixed = has_op(static_cast<uint8_t>(IORING_OP_READ_FIXED));
            has_accept_op = has_op(IORING_OP_ACCEPT);
            has_recv_op = has_op(IORING_OP_RECV);
            has_recvmsg_op = has_op(static_cast<uint8_t>(IORING_OP_RECVMSG));
        }

        // Probe IORING_REGISTER_PBUF_RING support with a tiny dummy check:
        // unregistering a non-existent bgid returns -ENOENT on kernels that support
        // PBUF_RING, and -EINVAL/-EOPNOTSUPP on older kernels lacking it.
        struct io_uring_buf_reg reg{};
        reg.bgid = 0xFFFFu;
        const int rc = sys_io_uring_register(ring_fd, IORING_UNREGISTER_PBUF_RING, &reg, 1u);
        if (rc == 0 || (rc < 0 && errno == ENOENT)) {
            caps.has_pbuf_ring = true;
        }

        // IORING_ACCEPT_MULTISHOT landed in Linux 5.19 alongside PBUF_RING;
        // IORING_RECV_MULTISHOT and UDP RECVMSG_MULTISHOT landed in Linux 6.0 alongside SEND_ZC.
        // Runtime -EINVAL/-EOPNOTSUPP on first multishot CQE also auto-downgrades cleanly.
        caps.has_accept_multishot = want_accept_multishot && has_accept_op && caps.has_pbuf_ring;
        caps.has_recv_multishot =
            want_recv_multishot && has_recv_op && caps.has_pbuf_ring && caps.has_send_zc;
        caps.has_udp_recvmsg_multishot =
            want_udp_recvmsg_multishot && has_recvmsg_op && caps.has_pbuf_ring && caps.has_send_zc;
    }

    void unmap_rings() noexcept {
        if (sqes != nullptr && sqes != MAP_FAILED && sqes_sz > 0u) {
            (void)::munmap(sqes, sqes_sz);
        }
        sqes = nullptr;
        sqes_sz = 0u;
        if (!single_mmap && cq_ring_ptr != nullptr && cq_ring_ptr != MAP_FAILED && cq_ring_sz > 0u) {
            (void)::munmap(cq_ring_ptr, cq_ring_sz);
        }
        cq_ring_ptr = nullptr;
        cq_ring_sz = 0u;
        if (sq_ring_ptr != nullptr && sq_ring_ptr != MAP_FAILED && sq_ring_sz > 0u) {
            (void)::munmap(sq_ring_ptr, sq_ring_sz);
        }
        sq_ring_ptr = nullptr;
        sq_ring_sz = 0u;
        single_mmap = false;
    }

    void free_pbuf_rings(int ring_fd, bool unregister_kernel) noexcept {
        for (uint32_t i = 0u; i < kMaxPbufGroups; ++i) {
            PbufRingSlot& ps = pbufs[i];
            if (!ps.active) {
                continue;
            }
            if (unregister_kernel && ring_fd >= 0) {
                struct io_uring_buf_reg reg{};
                reg.bgid = ps.bgid;
                (void)sys_io_uring_register(ring_fd, IORING_UNREGISTER_PBUF_RING, &reg, 1u);
            }
            if (ps.ring_mem != nullptr && ps.ring_mem != MAP_FAILED && ps.ring_mem_sz > 0u) {
                (void)::munmap(ps.ring_mem, ps.ring_mem_sz);
            }
            ps = PbufRingSlot{};
        }
    }
};

inline bool prepare_sqe_for_op(
    UringState& st, int ring_fd, FdSlot& slot, InFlightReq& req, IoOpNode& op) noexcept {
    if (op.kind == IoOpKind::none) {
        return false;
    }
    socklen_t pre_slen = 0u;
    if (op.kind == IoOpKind::send_to) {
        if (op.addr_ptr == nullptr) {
            return false;
        }
        const SocketAddr peer = *static_cast<const SocketAddr*>(op.addr_ptr);
        std::memset(&req.addr_ss, 0, sizeof(req.addr_ss));
        if (!detail::endpoint_to_sockaddr(peer, req.addr_ss, pre_slen)) {
            return false;
        }
    }

    struct io_uring_sqe* sqe = st.get_sqe();
    if (sqe == nullptr) {
        (void)st.flush_sq(ring_fd);
        sqe = st.get_sqe();
        if (sqe == nullptr) {
            return false;
        }
    }

    sqe->user_data = req.user_data;
    if (st.caps.has_fixed_files &&
        (slot.reserved[0] & kSlotAuxFixedRegistered) != 0u &&
        req.slot_idx < st.caps.fixed_file_capacity) {
        sqe->flags |= IOSQE_FIXED_FILE;
        sqe->fd = static_cast<int32_t>(req.slot_idx);
    } else {
        sqe->fd = slot.fd;
    }

    switch (op.kind) {
    case IoOpKind::wait_readable:
        sqe->opcode = IORING_OP_POLL_ADD;
        sqe->poll32_events = POLLIN | POLLRDHUP;
        return true;

    case IoOpKind::wait_writable:
    case IoOpKind::connect:
        sqe->opcode = IORING_OP_POLL_ADD;
        sqe->poll32_events = POLLOUT;
        return true;

    case IoOpKind::accept:
    case IoOpKind::accept_uds:
        req.addr_len = sizeof(req.addr_ss);
        sqe->opcode = IORING_OP_ACCEPT;
        sqe->addr = reinterpret_cast<uint64_t>(&req.addr_ss);
        sqe->addr2 = reinterpret_cast<uint64_t>(&req.addr_len);
        sqe->accept_flags = SOCK_NONBLOCK | SOCK_CLOEXEC;
        return true;

    case IoOpKind::read:
        if ((op.flags & kIoOpFlagFixedBuf) != 0u) {
            if (st.caps.has_fixed_buffers && st.caps.has_read_fixed) {
                if (static_cast<uint32_t>(op.pbuf_bgid) >= st.caps.fixed_buffer_capacity ||
                    !st.validate_fixed_buf_slice(op.pbuf_bgid, op.buf_ptr, op.buf_len)) {
                    --st.sq_pending_tail;
                    --st.sq_unsubmitted;
                    return false;
                }
                sqe->opcode = static_cast<uint8_t>(IORING_OP_READ_FIXED);
                sqe->addr = reinterpret_cast<uint64_t>(op.buf_ptr);
                sqe->len = static_cast<uint32_t>(
                    op.buf_len > static_cast<std::size_t>(std::numeric_limits<uint32_t>::max())
                        ? static_cast<std::size_t>(std::numeric_limits<uint32_t>::max())
                        : op.buf_len);
                sqe->off = 0u;
                sqe->buf_index = op.pbuf_bgid;
                req.used_fixed_buf = true;
                st.zc_stats.read_fixed_ops += 1u;
                return true;
            }
            if (op.buf_ptr == nullptr && op.buf_len > 0u) {
                --st.sq_pending_tail;
                --st.sq_unsubmitted;
                return false;
            }
            st.zc_stats.read_fixed_fallbacks += 1u;
        }
        if ((op.flags & kIoOpFlagUsePbufRing) != 0u && st.caps.has_pbuf_ring) {
            const PbufRingSlot* ps = st.find_pbuf(op.pbuf_bgid);
            if (ps != nullptr) {
                req.used_pbuf_ring = true;
                req.pbuf_bgid = op.pbuf_bgid;
                sqe->opcode = IORING_OP_RECV;
                sqe->flags |= IOSQE_BUFFER_SELECT;
                sqe->buf_group = op.pbuf_bgid;
                sqe->addr = 0u;
                sqe->len = static_cast<uint32_t>(
                    (op.buf_len > 0u && op.buf_len < ps->buf_bytes) ? op.buf_len : ps->buf_bytes);
                sqe->msg_flags = 0u;
                return true;
            }
        }
        sqe->opcode = IORING_OP_RECV;
        sqe->addr = reinterpret_cast<uint64_t>(op.buf_ptr);
        sqe->len = static_cast<uint32_t>(
            op.buf_len > static_cast<std::size_t>(std::numeric_limits<uint32_t>::max())
                ? static_cast<std::size_t>(std::numeric_limits<uint32_t>::max())
                : op.buf_len);
        sqe->msg_flags = 0u;
        return true;

    case IoOpKind::write: {
        const bool want_zc =
            ((op.flags & kIoOpFlagSendZc) != 0u || st.zc_cfg.enable_send_zc) &&
            st.caps.has_send_zc &&
            op.buf_len >= st.zc_cfg.send_zc_threshold_bytes &&
            op.buf_len > 0u;
        if (want_zc) {
            sqe->opcode = IORING_OP_SEND_ZC;
            sqe->addr = reinterpret_cast<uint64_t>(op.buf_ptr);
            sqe->len = static_cast<uint32_t>(
                op.buf_len > static_cast<std::size_t>(std::numeric_limits<uint32_t>::max())
                    ? static_cast<std::size_t>(std::numeric_limits<uint32_t>::max())
                    : op.buf_len);
            sqe->msg_flags = MSG_NOSIGNAL;
            if ((op.flags & kIoOpFlagFixedBuf) != 0u &&
                st.caps.has_fixed_buffers &&
                static_cast<uint32_t>(op.pbuf_bgid) < st.caps.fixed_buffer_capacity) {
                sqe->ioprio = static_cast<uint16_t>(sqe->ioprio | IORING_RECVSEND_FIXED_BUF);
                sqe->buf_index = op.pbuf_bgid;
                req.used_fixed_buf = true;
            }
            req.used_send_zc = true;
            st.zc_stats.send_zc_ops += 1u;
        } else {
            if ((op.flags & kIoOpFlagSendZc) != 0u) {
                st.zc_stats.send_zc_fallbacks += 1u;
            }
            sqe->opcode = IORING_OP_SEND;
            sqe->addr = reinterpret_cast<uint64_t>(op.buf_ptr);
            sqe->len = static_cast<uint32_t>(
                op.buf_len > static_cast<std::size_t>(std::numeric_limits<uint32_t>::max())
                    ? static_cast<std::size_t>(std::numeric_limits<uint32_t>::max())
                    : op.buf_len);
            sqe->msg_flags = MSG_NOSIGNAL;
            req.used_send_zc = false;
        }
        return true;
    }

    case IoOpKind::writev: {
        const auto* const src = static_cast<const IoVec*>(op.buf_ptr);
        const std::size_t cnt = op.buf_len;
        if (src == nullptr || cnt == 0u || cnt > kMaxIoVecs) {
            --st.sq_pending_tail;
            --st.sq_unsubmitted;
            return false;
        }
        for (std::size_t i = 0u; i < cnt; ++i) {
            req.iovs[i].iov_base = const_cast<void*>(src[i].base);
            req.iovs[i].iov_len = src[i].len;
        }
        std::memset(&req.msg, 0, sizeof(req.msg));
        req.msg.msg_iov = req.iovs;
        req.msg.msg_iovlen = cnt;
        sqe->opcode = IORING_OP_SENDMSG;
        sqe->addr = reinterpret_cast<uint64_t>(&req.msg);
        sqe->len = 1u;
        sqe->msg_flags = MSG_NOSIGNAL;
        req.used_send_zc = false;
        return true;
    }

    case IoOpKind::recv_from:
        if ((op.flags & kIoOpFlagUsePbufRing) != 0u) {
            const PbufRingSlot* ps = st.caps.has_pbuf_ring ? st.find_pbuf(op.pbuf_bgid) : nullptr;
            if (ps == nullptr) {
                --st.sq_pending_tail;
                --st.sq_unsubmitted;
                return false;
            }
            std::memset(&req.addr_ss, 0, sizeof(req.addr_ss));
            req.iovs[0].iov_base = nullptr;
            req.iovs[0].iov_len = ps->buf_bytes;
            std::memset(&req.msg, 0, sizeof(req.msg));
            req.msg.msg_name = &req.addr_ss;
            req.msg.msg_namelen = sizeof(req.addr_ss);
            req.msg.msg_iov = &req.iovs[0];
            req.msg.msg_iovlen = 1u;
            req.used_pbuf_ring = true;
            req.pbuf_bgid = op.pbuf_bgid;
            sqe->opcode = static_cast<uint8_t>(IORING_OP_RECVMSG);
            sqe->flags |= IOSQE_BUFFER_SELECT;
            sqe->buf_group = op.pbuf_bgid;
            sqe->addr = reinterpret_cast<uint64_t>(&req.msg);
            sqe->len = 1u;
            sqe->msg_flags = 0u;
            return true;
        }
        std::memset(&req.addr_ss, 0, sizeof(req.addr_ss));
        req.iovs[0].iov_base = op.buf_ptr;
        req.iovs[0].iov_len = op.buf_len;
        std::memset(&req.msg, 0, sizeof(req.msg));
        req.msg.msg_name = &req.addr_ss;
        req.msg.msg_namelen = sizeof(req.addr_ss);
        req.msg.msg_iov = &req.iovs[0];
        req.msg.msg_iovlen = 1u;
        sqe->opcode = IORING_OP_RECVMSG;
        sqe->addr = reinterpret_cast<uint64_t>(&req.msg);
        sqe->len = 1u;
        sqe->msg_flags = 0u;
        return true;

    case IoOpKind::send_to: {
        req.addr_len = pre_slen;
        req.iovs[0].iov_base = const_cast<void*>(op.buf_ptr);
        req.iovs[0].iov_len = op.buf_len;
        std::memset(&req.msg, 0, sizeof(req.msg));
        req.msg.msg_name = &req.addr_ss;
        req.msg.msg_namelen = pre_slen;
        req.msg.msg_iov = &req.iovs[0];
        req.msg.msg_iovlen = 1u;
        sqe->opcode = IORING_OP_SENDMSG;
        sqe->addr = reinterpret_cast<uint64_t>(&req.msg);
        sqe->len = 1u;
        sqe->msg_flags = MSG_NOSIGNAL;
        return true;
    }

    case IoOpKind::none:
    default:
        --st.sq_pending_tail;
        --st.sq_unsubmitted;
        return false;
    }
}

inline void apply_mshot_event_to_op(IoOpNode* op, MshotKind kind, const MshotEvent& ev) noexcept {
    if (kind == MshotKind::accept) {
        if (ev.res < 0) {
            op->has_error = true;
            op->result_os_err = -ev.res;
            op->result_err = detail::map_posix_errno(op->result_os_err);
            op->accepted_fd = -1;
        } else {
            op->has_error = false;
            op->accepted_fd = ev.res;
            if ((op->flags & 1u) != 0u) {
                int32_t nd_err = 0;
                (void)SocketApi::set_nodelay(op->accepted_fd, true, nd_err);
            }
            if (op->buf_ptr != nullptr) {
                int32_t pe_err = 0;
                auto peer = SocketApi::peer_endpoint(op->accepted_fd, pe_err);
                if (peer.has_value()) {
                    *static_cast<Endpoint*>(op->buf_ptr) = *peer;
                }
            }
        }
    } else if (kind == MshotKind::udp_recvmsg) {
        if (ev.res < 0) {
            op->has_error = true;
            op->result_os_err = -ev.res;
            op->result_err = detail::map_posix_errno(op->result_os_err);
            op->result_bytes = 0u;
            op->result_payload_offset = 0u;
        } else {
            op->has_error = false;
            op->result_bytes = static_cast<std::size_t>(ev.res);
            op->result_payload_offset = ev.payload_offset;
            op->result_flags = ev.flags;
            op->result_buf_id = ev.bid;
            if (op->addr_ptr != nullptr) {
                *static_cast<SocketAddr*>(op->addr_ptr) = ev.peer;
            }
        }
    } else {
        if (ev.res < 0) {
            op->has_error = true;
            op->result_os_err = -ev.res;
            op->result_err = detail::map_posix_errno(op->result_os_err);
            op->result_bytes = 0u;
        } else {
            op->has_error = false;
            op->result_bytes = static_cast<std::size_t>(ev.res);
            op->result_flags = ev.flags;
            op->result_buf_id = ev.bid;
        }
    }
}

inline bool should_defer_mshot_cqe(
    const UringState& st,
    const FdSlot* slots,
    uint32_t slot_cap,
    const struct io_uring_cqe& cqe) noexcept {
    const uint64_t udata = cqe.user_data;
    if (udata == Reactor::kWakeUdata || (udata & kCancelTagBit) != 0u) {
        return false;
    }
    const uint32_t req_idx = decode_req_idx(udata);
    const uint32_t req_gen = decode_req_gen(udata);
    if (req_idx >= st.req_cap || !st.reqs[req_idx].in_use ||
        st.reqs[req_idx].gen != req_gen || !st.reqs[req_idx].is_multishot) {
        return false;
    }
    const InFlightReq& req = st.reqs[req_idx];
    if (st.mshots == nullptr || req.mshot_idx >= st.mshot_cap) {
        return false;
    }
    const MultishotSlot& ms = st.mshots[req.mshot_idx];
    if (!ms.in_use || ms.closing || ms.overflow_err || ms.kind == MshotKind::accept) {
        return false;
    }
    if (ms.q_count < kMshotQueueCap) {
        return false;
    }
    // Always consume pure control CQEs (-ENOBUFS / self-cancel -ECANCELED) without stalling.
    const bool has_more = (cqe.flags & IORING_CQE_F_MORE) != 0u;
    if (cqe.res == -ENOBUFS || (cqe.res == -ECANCELED && !has_more && ms.cancel_submitted)) {
        return false;
    }
    // Pause CQ advancement so poll_once() Step 5 resumes coroutines to drain ms.queue first.
    (void)slots;
    (void)slot_cap;
    return true;
}

void process_single_cqe(
    Reactor& reactor,
    UringState& st,
    FdSlot* slots,
    uint32_t slot_cap,
    std::atomic<uint32_t>& active_ops,
    std::atomic<uint64_t>& ops_cancelled,
    std::atomic<uint64_t>& wake_events_received,
    std::atomic<uint64_t>& stale_event_drops,
    const struct io_uring_cqe& cqe) noexcept {
    const uint64_t udata = cqe.user_data;

    // 1. Wake CQE (IORING_REGISTER_SEND_MSG_RING or eventfd POLL_ADD)
    if (udata == Reactor::kWakeUdata) {
        if (!st.caps.has_msg_ring_wake) {
            drain_eventfd_raw(reactor.native_wake_fd());
            if ((cqe.flags & IORING_CQE_F_MORE) == 0u) {
                st.wake_armed = false;
            }
        }
        reactor_add(wake_events_received, uint64_t{1u});
        return;
    }

    // 2. ASYNC_CANCEL SQE's own CQE (the original SQE's CQE drives retirement)
    if ((udata & kCancelTagBit) != 0u) {
        return;
    }

    // 3. Normal op CQE (or SEND_ZC secondary IORING_CQE_F_NOTIF CQE, or multishot CQE)
    const uint32_t req_idx = decode_req_idx(udata);
    const uint32_t req_gen = decode_req_gen(udata);
    if (req_idx >= st.req_cap || !st.reqs[req_idx].in_use || st.reqs[req_idx].gen != req_gen) {
        reactor_add(stale_event_drops, uint64_t{1u});
        return;
    }

    InFlightReq& req = st.reqs[req_idx];

    // 3a. Multishot ACCEPT / RECV CQE path (IORING_ACCEPT_MULTISHOT / IORING_RECV_MULTISHOT)
    if (req.is_multishot) {
        const bool has_more = (cqe.flags & IORING_CQE_F_MORE) != 0u;
        const uint32_t ms_idx = req.mshot_idx;
        const uint32_t slot_idx = req.slot_idx;
        const uint32_t slot_gen = req.slot_gen;
        const int32_t res = cqe.res;
        const bool has_buf = (cqe.flags & IORING_CQE_F_BUFFER) != 0u;
        const uint16_t bid = has_buf
            ? static_cast<uint16_t>(cqe.flags >> IORING_CQE_BUFFER_SHIFT)
            : 0u;
        if (has_buf) {
            st.note_pbuf_consumed(req.pbuf_bgid);
        }

        if (st.mshots == nullptr || ms_idx >= st.mshot_cap || !st.mshots[ms_idx].in_use) {
            if (has_buf) {
                st.replenish_orphan_pbuf(req.pbuf_bgid, bid);
            }
            if (!has_more) {
                st.free_req(req_idx);
            }
            return;
        }

        MultishotSlot& ms = st.mshots[ms_idx];
        const MshotKind ms_kind = ms.kind;
        const bool is_accept = (ms_kind == MshotKind::accept);
        const bool is_udp = (ms_kind == MshotKind::udp_recvmsg);
        const uint16_t bgid = ms.pbuf_bgid;
        // RB-3: Capture whether an internal ASYNC_CANCEL (suspend_read / queue backpressure / close)
        // was submitted BEFORE clearing ms.cancel_submitted on !has_more.
        const bool was_self_cancelled = ms.cancel_submitted;

        if (!has_more) {
            ms.sqe_active = false;
            ms.cancel_submitted = false;
            ms.req_idx = kInvalidReq;
            st.free_req(req_idx);
        }

        // Closing slot: discard/cleanup CQE resource and free MultishotSlot once !F_MORE arrives.
        if (ms.closing) {
            if (is_accept) {
                if (res >= 0) {
                    int32_t ce = 0;
                    (void)SocketApi::close_raw(res, ce);
                }
            } else if (has_buf) {
                st.replenish_orphan_pbuf(bgid, bid);
            }
            if (!has_more) {
                st.free_mshot(ms_idx);
            }
            return;
        }

        // RB-2 fail-closed: once a stream overflow error is latched, discard subsequent CQEs
        // until !has_more rather than silently stitching across a dropped TCP gap.
        if (ms.overflow_err) {
            if (is_accept) {
                if (res >= 0) {
                    int32_t ce = 0;
                    (void)SocketApi::close_raw(res, ce);
                }
            } else if (has_buf) {
                st.replenish_orphan_pbuf(bgid, bid);
            }
            return;
        }

        // RB-4: -ENOBUFS on RECV_MULTISHOT / UDP RECVMSG_MULTISHOT -> snapshot PBUF_RING tail so we
        // only rearm after at least one buffer is replenished (preventing 100% CPU spin livelock),
        // or immediately if delayed -ENOBUFS arrives after buffers were already replenished.
        if (!is_accept && res == -ENOBUFS) {
            if (has_buf) {
                st.replenish_orphan_pbuf(bgid, bid);
            }
            st.zc_stats.pbuf_enobufs_rearms += 1u;
            if (is_udp) {
                st.zc_stats.udp_enobufs_rearms += 1u;
            }
            SLUICE_NET_USDT_PBUF_ENOBUFS(
                reactor.native_kq_fd(), bgid, active_ops.load(std::memory_order_relaxed));
            const PbufRingSlot* ps = st.find_pbuf(bgid);
            ms.enobufs_seen_tail = (ps != nullptr) ? ps->tail : 0u;
            st.push_enobufs_rearm(ms_idx);
            if (ps != nullptr && static_cast<uint16_t>(ps->tail - ps->consumed) > 0u) {
                st.rearm_enobufs_mshots_for_bgid(reactor.native_kq_fd(), slots, slot_cap, bgid);
            }
            return;
        }

        // Runtime kernel rejection (-EINVAL / -EOPNOTSUPP): auto-downgrade to single-shot seamlessly.
        // NB-5b: Only -EOPNOTSUPP indicates lack of kernel support for TCP/accept (disable global cap);
        // for UDP RECVMSG_MULTISHOT, both -EOPNOTSUPP and -EINVAL disable caps.has_udp_recvmsg_multishot.
        if ((res == -EINVAL || res == -EOPNOTSUPP) && !has_more) {
            int32_t fallback_fd = -1;
            if (slots != nullptr && slot_idx < slot_cap &&
                (slots[slot_idx].flags & kSlotInUse) != 0u &&
                slots[slot_idx].generation == slot_gen) {
                fallback_fd = slots[slot_idx].fd;
            }
            SLUICE_NET_USDT_MULTISHOT_FALLBACK(
                fallback_fd, -res, (res == -EOPNOTSUPP || is_udp) ? 1u : 0u);
            if (is_udp) {
                st.caps.has_udp_recvmsg_multishot = false;
            } else if (res == -EOPNOTSUPP) {
                if (is_accept) {
                    st.caps.has_accept_multishot = false;
                } else {
                    st.caps.has_recv_multishot = false;
                }
            }
            if (slots != nullptr && slot_idx < slot_cap) {
                FdSlot& slot = slots[slot_idx];
                if ((slot.flags & kSlotInUse) != 0u && slot.generation == slot_gen) {
                    set_mshot_tag(slot, 0u);
                    IoOpNode* const armed_op = slot.read_op;
                    st.free_mshot(ms_idx);
                    if (armed_op != nullptr &&
                        armed_op->req_idx == kInvalidReq &&
                        armed_op->state.load(std::memory_order_acquire) ==
                            static_cast<uint8_t>(IoOpState::armed)) {
                        const uint32_t nidx = st.alloc_req();
                        if (nidx != kInvalidReq) {
                            InFlightReq& nreq = st.reqs[nidx];
                            nreq.slot_idx = slot_idx;
                            nreq.slot_gen = slot_gen;
                            nreq.op = armed_op;
                            nreq.is_read = true;
                            armed_op->req_idx = nidx;
                            if (prepare_sqe_for_op(st, reactor.native_kq_fd(), slot, nreq, *armed_op)) {
                                st.publish_sq_tail();
                                return;
                            }
                            st.free_req(nidx);
                        }
                        // NB-5a: Never orphan armed_op if single-shot fallback fails.
                        uint8_t expected = static_cast<uint8_t>(IoOpState::armed);
                        if (armed_op->state.compare_exchange_strong(
                                expected, static_cast<uint8_t>(IoOpState::completed),
                                std::memory_order_acq_rel, std::memory_order_acquire)) {
                            slot.read_op = nullptr;
                            slot.flags = static_cast<uint8_t>(slot.flags & ~kSlotReadInKq);
                            armed_op->cancel_reg.unregister();
                            armed_op->has_error = true;
                            armed_op->result_err = cxx::Error::no_mem;
                            armed_op->result_os_err = ENOMEM;
                            armed_op->state.store(static_cast<uint8_t>(IoOpState::retired),
                                                  std::memory_order_release);
                            reactor_sub(active_ops, uint32_t{1u});
                            reactor.enqueue_local_ready(armed_op);
                        }
                    }
                    return;
                }
            }
            st.free_mshot(ms_idx);
            return;
        }

        // RB-3: Swallow internal self-cancel -ECANCELED unconditionally (never poison healthy read_op
        // or ms.queue), and immediately deliver buffered data or re-arm if an active read_op is waiting.
        if (res == -ECANCELED && !has_more && was_self_cancelled) {
            if (has_buf) {
                st.replenish_orphan_pbuf(bgid, bid);
            }
            if (slots != nullptr && slot_idx < slot_cap) {
                FdSlot& slot = slots[slot_idx];
                if ((slot.flags & kSlotInUse) != 0u &&
                    slot.generation == slot_gen &&
                    (slot.flags & kSlotReadSuspended) == 0u &&
                    slot.read_op != nullptr &&
                    slot.read_op->req_idx == kInvalidReq) {
                    IoOpNode* const op = slot.read_op;
                    if (ms.q_count > 0u) {
                        uint8_t expected = static_cast<uint8_t>(IoOpState::armed);
                        if (op->state.compare_exchange_strong(
                                expected, static_cast<uint8_t>(IoOpState::completed),
                                std::memory_order_acq_rel, std::memory_order_acquire)) {
                            MshotEvent qev{};
                            (void)st.pop_mshot_event(ms, qev);
                            slot.read_op = nullptr;
                            slot.flags = static_cast<uint8_t>(slot.flags & ~kSlotReadInKq);
                            op->cancel_reg.unregister();
                            apply_mshot_event_to_op(op, ms_kind, qev);
                            op->state.store(static_cast<uint8_t>(IoOpState::retired),
                                            std::memory_order_release);
                            reactor_sub(active_ops, uint32_t{1u});
                            reactor.enqueue_local_ready(op);
                        }
                    } else if (!ms.need_enobufs_rearm) {
                        if (!st.submit_mshot_sqe(reactor.native_kq_fd(), slot, ms_idx)) {
                            uint8_t expected = static_cast<uint8_t>(IoOpState::armed);
                            if (op->state.compare_exchange_strong(
                                    expected, static_cast<uint8_t>(IoOpState::completed),
                                    std::memory_order_acq_rel, std::memory_order_acquire)) {
                                slot.read_op = nullptr;
                                slot.flags = static_cast<uint8_t>(slot.flags & ~kSlotReadInKq);
                                op->cancel_reg.unregister();
                                op->has_error = true;
                                op->result_err = cxx::Error::no_mem;
                                op->result_os_err = ENOMEM;
                                op->state.store(static_cast<uint8_t>(IoOpState::retired),
                                                std::memory_order_release);
                                reactor_sub(active_ops, uint32_t{1u});
                                reactor.enqueue_local_ready(op);
                            }
                        }
                    }
                }
            }
            return;
        }

        MshotEvent ev{};
        if (is_udp && res >= 0) {
            auto retire_armed_on_udp_drop = [&]() noexcept {
                if (has_more || slots == nullptr || slot_idx >= slot_cap) {
                    return;
                }
                FdSlot& slot = slots[slot_idx];
                if ((slot.flags & kSlotInUse) != 0u &&
                    slot.generation == slot_gen &&
                    (slot.flags & kSlotReadSuspended) == 0u &&
                    slot.read_op != nullptr &&
                    slot.read_op->req_idx == kInvalidReq) {
                    IoOpNode* const op = slot.read_op;
                    uint8_t expected = static_cast<uint8_t>(IoOpState::armed);
                    if (op->state.compare_exchange_strong(
                            expected, static_cast<uint8_t>(IoOpState::completed),
                            std::memory_order_acq_rel, std::memory_order_acquire)) {
                        slot.read_op = nullptr;
                        slot.flags = static_cast<uint8_t>(slot.flags & ~kSlotReadInKq);
                        op->cancel_reg.unregister();
                        op->has_error = true;
                        op->result_err = detail::map_posix_errno(EMSGSIZE);
                        op->result_os_err = EMSGSIZE;
                        op->state.store(static_cast<uint8_t>(IoOpState::retired),
                                        std::memory_order_release);
                        reactor_sub(active_ops, uint32_t{1u});
                        reactor.enqueue_local_ready(op);
                    }
                }
            };

            const PbufRingSlot* const ps = st.find_pbuf(bgid);
            const uint32_t total_len = static_cast<uint32_t>(res);
            if (!has_buf || ps == nullptr || bid >= ps->entries || ps->base_addr == nullptr ||
                total_len < sizeof(SluiceIoUringRecvmsgOut) || total_len > ps->buf_bytes) {
                if (has_buf) {
                    st.replenish_orphan_pbuf(bgid, bid);
                }
                retire_armed_on_udp_drop();
                return;
            }
            const std::byte* const slot_base =
                ps->base_addr + static_cast<std::size_t>(bid) * ps->buf_bytes;
            SluiceIoUringRecvmsgOut hdr{};
            std::memcpy(&hdr, slot_base, sizeof(hdr));

            // Linux io_uring_recvmsg_out ABI: kernel ALWAYS reserves the fixed template sizes
            // (ms.udp_msg_tpl.msg_namelen + msg_controllen) before the payload; hdr.namelen is
            // the actual peer sockaddr length written inside that reserved name region.
            const uint32_t tpl_name_len = static_cast<uint32_t>(ms.udp_msg_tpl.msg_namelen);
            const uint32_t tpl_ctrl_len = static_cast<uint32_t>(ms.udp_msg_tpl.msg_controllen);
            const uint32_t after_hdr =
                total_len - static_cast<uint32_t>(sizeof(SluiceIoUringRecvmsgOut));
            // Overflow-safe bounds validation using subtraction
            if (tpl_name_len > after_hdr || tpl_ctrl_len > (after_hdr - tpl_name_len)) {
                st.replenish_orphan_pbuf(bgid, bid);
                retire_armed_on_udp_drop();
                return;
            }
            const uint32_t payload_off =
                static_cast<uint32_t>(sizeof(SluiceIoUringRecvmsgOut)) + tpl_name_len + tpl_ctrl_len;
            const uint32_t avail = total_len - payload_off;
            const uint32_t payload_copy_len = (hdr.payloadlen < avail) ? hdr.payloadlen : avail;
            const uint32_t actual_name = (hdr.namelen < tpl_name_len) ? hdr.namelen : tpl_name_len;
            const bool truncated =
                ((hdr.flags & static_cast<uint32_t>(MSG_TRUNC)) != 0u) ||
                (hdr.namelen > tpl_name_len) ||
                (hdr.controllen > tpl_ctrl_len) ||
                (hdr.payloadlen > avail);

            SocketAddr peer{};
            if (actual_name > 0u) {
                struct sockaddr_storage ss{};
                std::memcpy(&ss, slot_base + sizeof(SluiceIoUringRecvmsgOut), actual_name);
                (void)detail::sockaddr_to_endpoint(ss, static_cast<socklen_t>(actual_name), peer);
            }

            ev.res = static_cast<int32_t>(payload_copy_len);
            ev.payload_offset = payload_off;
            ev.bid = bid;
            ev.peer = peer;
            ev.flags = static_cast<uint16_t>(
                kIoResultFlagBufSelected | (truncated ? kIoResultFlagTruncated : 0u));

            st.zc_stats.udp_multishot_recvs += 1u;
            st.zc_stats.pbuf_recvs += 1u;
            if (truncated) {
                st.zc_stats.udp_multishot_truncations += 1u;
            }
            if (payload_copy_len > 0u) {
                reactor.record_bytes_read(payload_copy_len);
            }
        } else {
            ev.res = res;
            ev.bid = bid;
            ev.flags = (!is_accept && has_buf) ? kIoResultFlagBufSelected : 0u;

            if (is_accept && res >= 0) {
                st.zc_stats.multishot_accepts += 1u;
            } else if (!is_accept && res >= 0) {
                st.zc_stats.multishot_recvs += 1u;
                if (has_buf) {
                    st.zc_stats.pbuf_recvs += 1u;
                }
                if (res > 0) {
                    reactor.record_bytes_read(static_cast<std::size_t>(res));
                }
            }
        }

        // RB-1: Fast delivery ONLY to an armed multishot-owned IoOpNode (req_idx == kInvalidReq).
        if (slots != nullptr && slot_idx < slot_cap) {
            FdSlot& slot = slots[slot_idx];
            if ((slot.flags & kSlotInUse) != 0u &&
                slot.generation == slot_gen &&
                (slot.flags & kSlotReadSuspended) == 0u &&
                slot.read_op != nullptr &&
                slot.read_op->req_idx == kInvalidReq &&
                ms.q_count == 0u) {
                IoOpNode* const op = slot.read_op;
                uint8_t expected = static_cast<uint8_t>(IoOpState::armed);
                if (op->state.compare_exchange_strong(
                        expected, static_cast<uint8_t>(IoOpState::completed),
                        std::memory_order_acq_rel, std::memory_order_acquire)) {
                    slot.read_op = nullptr;
                    slot.flags = static_cast<uint8_t>(slot.flags & ~kSlotReadInKq);
                    op->cancel_reg.unregister();
                    apply_mshot_event_to_op(op, ms_kind, ev);
                    op->state.store(static_cast<uint8_t>(IoOpState::retired),
                                    std::memory_order_release);
                    reactor_sub(active_ops, uint32_t{1u});
                    reactor.enqueue_local_ready(op);
                    return;
                }
            }
        }

        // Otherwise buffer into MultishotSlot's bounded inline ring.
        if (!st.push_mshot_event(ms, ev)) {
            if (is_accept) {
                if (res >= 0) {
                    int32_t ce = 0;
                    (void)SocketApi::close_raw(res, ce);
                }
            } else {
                if (has_buf) {
                    st.replenish_orphan_pbuf(bgid, bid);
                }
                if (!is_udp) {
                    // RB-2 fail-closed: never silently drop TCP stream data/EOF; latch sticky error & cancel.
                    ms.overflow_err = true;
                }
                if (has_more && !ms.cancel_submitted && ms.req_idx != kInvalidReq) {
                    if (st.submit_async_cancel(
                            reactor.native_kq_fd(), st.reqs[ms.req_idx].user_data, ms.req_idx)) {
                        ms.cancel_submitted = true;
                        st.publish_sq_tail();
                    }
                }
            }
            return;
        }
        // RB-2: Apply backpressure early at half queue capacity while multishot SQE is active.
        if (has_more && ms.q_count >= (kMshotQueueCap / 2u) && !ms.cancel_submitted &&
            ms.req_idx != kInvalidReq) {
            if (st.submit_async_cancel(reactor.native_kq_fd(), st.reqs[ms.req_idx].user_data, ms.req_idx)) {
                ms.cancel_submitted = true;
                st.publish_sq_tail();
            }
        }
        return;
    }

    IoOpNode* const op = req.op;

    auto retire_terminal_req = [&]() noexcept {
        req.cqe_done = true;
        if (op == nullptr) {
            if (req.primary_accepted_fd >= 0) {
                int32_t ce = 0;
                (void)SocketApi::close_raw(req.primary_accepted_fd, ce);
                req.primary_accepted_fd = -1;
            }
            if ((req.primary_flags & kIoResultFlagBufSelected) != 0u) {
                st.replenish_orphan_pbuf(req.pbuf_bgid, req.primary_bid);
            }
            st.free_req(req_idx);
            return;
        }

        // Check read-suspension state before unlinking/retiring an active read op.
        if (!req.closed_by_fd && req.is_read &&
            slots != nullptr && req.slot_idx < slot_cap) {
            FdSlot& slot = slots[req.slot_idx];
            if ((slot.flags & kSlotInUse) != 0u &&
                slot.generation == req.slot_gen &&
                slot.read_op == op &&
                op->state.load(std::memory_order_acquire) == static_cast<uint8_t>(IoOpState::armed)) {
                const bool is_suspend_ecanceled =
                    req.suspend_cancelling && req.primary_has_err && req.primary_os_err == ECANCELED;
                if ((slot.flags & kSlotReadSuspended) != 0u) {
                    if (is_suspend_ecanceled) {
                        // In-flight read SQE cleanly aborted for suspend_read(): free req & wait for resume_read().
                        slot.flags = static_cast<uint8_t>(slot.flags & ~kSlotReadInKq);
                        st.free_req(req_idx);
                        return;
                    }
                    // Data/EOF arrived before ASYNC_CANCEL took effect: hold CQE until resume_read()!
                    req.suspended_cqe_held = true;
                    return;
                }
                if (is_suspend_ecanceled && req.rearm_after_suspend_cancel) {
                    // resume_read() already ran before the suspend-cancel CQE arrived: re-issue SQE!
                    st.free_req(req_idx);
                    const uint32_t nidx = st.alloc_req();
                    if (nidx != kInvalidReq) {
                        InFlightReq& nreq = st.reqs[nidx];
                        nreq.slot_idx = slot.fd >= 0 ? op->slot_idx : kInvalidSlot;
                        nreq.slot_gen = op->slot_gen;
                        nreq.op = op;
                        nreq.is_read = true;
                        op->req_idx = nidx;
                        if (prepare_sqe_for_op(st, reactor.native_kq_fd(), slot, nreq, *op)) {
                            slot.flags = static_cast<uint8_t>(slot.flags | kSlotReadInKq);
                            st.publish_sq_tail();
                            return;
                        }
                        st.free_req(nidx);
                    }
                }
            }
        }

        // Unlink from FdSlot now that the kernel SQE (and any SEND_ZC NOTIF) has terminated.
        if (slots != nullptr && req.slot_idx < slot_cap) {
            FdSlot& slot = slots[req.slot_idx];
            if ((slot.flags & kSlotInUse) != 0u && slot.generation == req.slot_gen) {
                if (slot.read_op == op) {
                    slot.read_op = nullptr;
                    slot.flags = static_cast<uint8_t>(slot.flags & ~kSlotReadInKq);
                } else if (slot.write_op == op) {
                    slot.write_op = nullptr;
                    slot.flags = static_cast<uint8_t>(slot.flags & ~kSlotWriteInKq);
                }
            }
        }

        if (req.closed_by_fd) {
            if (req.primary_accepted_fd >= 0) {
                int32_t ce = 0;
                (void)SocketApi::close_raw(req.primary_accepted_fd, ce);
                req.primary_accepted_fd = -1;
            }
            if ((req.primary_flags & kIoResultFlagBufSelected) != 0u) {
                st.replenish_orphan_pbuf(req.pbuf_bgid, req.primary_bid);
            }
            op->cancel_reg.unregister();
            op->has_error = true;
            op->result_err = cxx::Error::cancelled;
            op->result_os_err = ECANCELED;
            op->state.store(static_cast<uint8_t>(IoOpState::retired), std::memory_order_release);
            reactor_sub(active_ops, uint32_t{1u});
            st.free_req(req_idx);
            reactor.enqueue_local_ready(op);
            return;
        }

        uint8_t expected = static_cast<uint8_t>(IoOpState::armed);
        if (op->state.compare_exchange_strong(
                expected, static_cast<uint8_t>(IoOpState::completed),
                std::memory_order_acq_rel, std::memory_order_acquire)) {
            op->cancel_reg.unregister();
            op->has_error = req.primary_has_err;
            op->result_err = req.primary_err;
            op->result_os_err = req.primary_os_err;
            op->result_bytes = req.primary_bytes;
            op->accepted_fd = req.primary_accepted_fd;
            op->result_flags = req.primary_flags;
            op->result_buf_id = req.primary_bid;
            op->state.store(static_cast<uint8_t>(IoOpState::retired), std::memory_order_release);
            reactor_sub(active_ops, uint32_t{1u});
            st.free_req(req_idx);
            reactor.enqueue_local_ready(op);
            return;
        }

        if (expected == static_cast<uint8_t>(IoOpState::cancelled)) {
            // Dual-end rendezvous: ONLY retire & resume if drain_cancel_queue() ALREADY unlinked
            // `op` from `cancel_head_`! Otherwise leave `req` parked with `cqe_done = true` so
            // `drain_cancel_queue()` will retire `op` safely after unlinking it.
            if (!req.cancel_unlinked) {
                return;
            }
            op->cancel_reg.unregister();
            if (!req.primary_has_err && (req.primary_bytes > 0u || req.primary_accepted_fd >= 0)) {
                op->has_error = false;
                op->result_bytes = req.primary_bytes;
                op->accepted_fd = req.primary_accepted_fd;
                op->result_flags = req.primary_flags;
                op->result_buf_id = req.primary_bid;
                op->io_transferred_before_cancel = true;
            } else if ((req.primary_flags & kIoResultFlagBufSelected) != 0u) {
                st.replenish_orphan_pbuf(req.pbuf_bgid, req.primary_bid);
            }
            op->state.store(static_cast<uint8_t>(IoOpState::retired), std::memory_order_release);
            reactor_sub(active_ops, uint32_t{1u});
            reactor_add(ops_cancelled, uint64_t{1u});
            st.free_req(req_idx);
            reactor.enqueue_local_ready(op);
            return;
        }

        if (req.primary_accepted_fd >= 0) {
            int32_t ce = 0;
            (void)SocketApi::close_raw(req.primary_accepted_fd, ce);
            req.primary_accepted_fd = -1;
        }
        if ((req.primary_flags & kIoResultFlagBufSelected) != 0u) {
            st.replenish_orphan_pbuf(req.pbuf_bgid, req.primary_bid);
        }
        req.op = nullptr;
        st.free_req(req_idx);
    };

    // Secondary notification CQE for IORING_OP_SEND_ZC:
    // ONLY NOW is it safe to release the caller's frame/buffer and retire the op!
    if ((cqe.flags & IORING_CQE_F_NOTIF) != 0u) {
        st.zc_stats.send_zc_notifs += 1u;
        int32_t notif_fd = -1;
        if (slots != nullptr && req.slot_idx < slot_cap &&
            (slots[req.slot_idx].flags & kSlotInUse) != 0u &&
            slots[req.slot_idx].generation == req.slot_gen) {
            notif_fd = slots[req.slot_idx].fd;
        }
        SLUICE_NET_USDT_SEND_ZC_NOTIF(notif_fd, req.primary_bytes, cqe.flags);
        req.awaiting_notif = false;
        req.notif_done = true;
        if (req.primary_done) {
            retire_terminal_req();
        }
        return;
    }

    // Primary CQE: evaluate result based on opcode.
    bool has_err = false;
    cxx::Error local_err = cxx::Error::internal;
    int32_t os_err = 0;
    std::size_t bytes = 0u;
    int32_t accepted_fd = -1;
    uint16_t res_flags = 0u;
    uint16_t res_bid = 0u;

    const int32_t res = cqe.res;
    if ((cqe.flags & IORING_CQE_F_BUFFER) != 0u) {
        st.note_pbuf_consumed(req.pbuf_bgid);
    }
    if (op == nullptr) {
        if ((cqe.flags & IORING_CQE_F_MORE) != 0u && !req.notif_done) {
            req.primary_done = true;
            req.awaiting_notif = true;
            return;
        }
        if ((cqe.flags & IORING_CQE_F_BUFFER) != 0u) {
            st.replenish_orphan_pbuf(req.pbuf_bgid, static_cast<uint16_t>(cqe.flags >> 16u));
        }
        st.free_req(req_idx);
        return;
    }

    if (op->kind == IoOpKind::wait_readable || op->kind == IoOpKind::wait_writable) {
        if (res < 0) {
            has_err = true;
            os_err = -res;
            local_err = detail::map_posix_errno(os_err);
        }
    } else if (op->kind == IoOpKind::connect) {
        if (res < 0) {
            has_err = true;
            os_err = -res;
            local_err = detail::map_posix_errno(os_err);
        } else if (slots != nullptr && req.slot_idx < slot_cap) {
            FdSlot& slot = slots[req.slot_idx];
            if ((slot.flags & kSlotInUse) != 0u && slot.generation == req.slot_gen) {
                const cxx::Status cst = SocketApi::check_so_error(slot.fd, os_err);
                if (!cst) {
                    has_err = true;
                    local_err = cst.error();
                }
            } else {
                has_err = true;
                os_err = ECANCELED;
                local_err = cxx::Error::cancelled;
            }
        }
    } else if (op->kind == IoOpKind::accept) {
        if (res < 0) {
            has_err = true;
            os_err = -res;
            local_err = detail::map_posix_errno(os_err);
        } else {
            accepted_fd = res;
            if ((op->flags & 1u) != 0u) {
                int32_t nd_err = 0;
                (void)SocketApi::set_nodelay(accepted_fd, true, nd_err);
            }
            if (op->buf_ptr != nullptr && req.addr_len > 0u) {
                Endpoint ep{};
                if (detail::sockaddr_to_endpoint(req.addr_ss, req.addr_len, ep)) {
                    *static_cast<Endpoint*>(op->buf_ptr) = ep;
                }
            }
        }
    } else if (op->kind == IoOpKind::accept_uds) {
        if (res < 0) {
            has_err = true;
            os_err = -res;
            local_err = detail::map_posix_errno(os_err);
        } else {
            accepted_fd = res;
            if (op->addr_ptr != nullptr && req.addr_len > 0u) {
                UnixAddress ua{};
                if (sockaddr_storage_to_unix_addr(req.addr_ss, req.addr_len, ua)) {
                    *static_cast<UnixAddress*>(op->addr_ptr) = ua;
                }
            }
        }
    } else if (op->kind == IoOpKind::read) {
        if (res < 0) {
            if (res == -ENOBUFS && req.used_pbuf_ring) {
                SLUICE_NET_USDT_PBUF_ENOBUFS(
                    reactor.native_kq_fd(), req.pbuf_bgid,
                    active_ops.load(std::memory_order_relaxed));
            }
            has_err = true;
            os_err = -res;
            local_err = detail::map_posix_errno(os_err);
        } else {
            bytes = static_cast<std::size_t>(res);
            if ((cqe.flags & IORING_CQE_F_BUFFER) != 0u) {
                res_flags = static_cast<uint16_t>(res_flags | kIoResultFlagBufSelected);
                res_bid = static_cast<uint16_t>(cqe.flags >> 16u);
                st.zc_stats.pbuf_recvs += 1u;
            }
            if (bytes > 0u) {
                reactor.record_bytes_read(bytes);
            }
        }
    } else if (op->kind == IoOpKind::write || op->kind == IoOpKind::writev) {
        if (res < 0) {
            has_err = true;
            os_err = -res;
            local_err = detail::map_posix_errno(os_err);
        } else {
            bytes = static_cast<std::size_t>(res);
            if (bytes > 0u) {
                reactor.record_bytes_written(bytes);
            }
        }
    } else if (op->kind == IoOpKind::recv_from) {
        if (res < 0) {
            if (res == -ENOBUFS && req.used_pbuf_ring) {
                SLUICE_NET_USDT_PBUF_ENOBUFS(
                    reactor.native_kq_fd(), req.pbuf_bgid,
                    active_ops.load(std::memory_order_relaxed));
            }
            has_err = true;
            os_err = -res;
            local_err = detail::map_posix_errno(os_err);
        } else {
            bytes = static_cast<std::size_t>(res);
            if ((cqe.flags & IORING_CQE_F_BUFFER) != 0u) {
                res_flags = static_cast<uint16_t>(res_flags | kIoResultFlagBufSelected);
                res_bid = static_cast<uint16_t>(cqe.flags >> IORING_CQE_BUFFER_SHIFT);
                st.zc_stats.pbuf_recvs += 1u;
            }
            if ((req.msg.msg_flags & MSG_TRUNC) != 0) {
                res_flags = static_cast<uint16_t>(res_flags | kIoResultFlagTruncated);
            }
            if (op->addr_ptr != nullptr && req.msg.msg_namelen > 0u) {
                Endpoint ep{};
                if (detail::sockaddr_to_endpoint(req.addr_ss, req.msg.msg_namelen, ep)) {
                    *static_cast<SocketAddr*>(op->addr_ptr) = ep;
                }
            }
            if (bytes > 0u) {
                reactor.record_bytes_read(bytes);
            }
        }
    } else if (op->kind == IoOpKind::send_to) {
        if (res < 0) {
            has_err = true;
            os_err = -res;
            local_err = detail::map_posix_errno(os_err);
        } else {
            bytes = static_cast<std::size_t>(res);
            if (bytes > 0u) {
                reactor.record_bytes_written(bytes);
            }
        }
    } else if (op->kind == IoOpKind::futex_wait) {
        if (res < 0) {
            has_err = true;
            os_err = -res;
            local_err = detail::map_posix_errno(os_err);
        }
    }

    req.primary_done = true;
    req.primary_has_err = has_err;
    req.primary_err = local_err;
    req.primary_os_err = os_err;
    req.primary_bytes = bytes;
    req.primary_accepted_fd = accepted_fd;
    req.primary_flags = res_flags;
    req.primary_bid = res_bid;

    // If kernel signaled IORING_CQE_F_MORE on SEND_ZC (and NOTIF hasn't arrived early), defer retirement!
    if (req.used_send_zc && (cqe.flags & IORING_CQE_F_MORE) != 0u && !req.notif_done) {
        req.awaiting_notif = true;
        return;
    }

    retire_terminal_req();
}

} // namespace

Reactor::~Reactor() noexcept {
    if ((kq_fd_.load(std::memory_order_acquire) >= 0 ||
         wake_efd_.load(std::memory_order_acquire) >= 0 ||
         backend_state_ != nullptr) &&
        !closed_.load(std::memory_order_acquire)) {
        if (is_fork_poisoned_cold()) {
            mark_fork_closed();
        } else {
            finalize_close_kq();
        }
    } else {
        release_slot_storage();
    }
}

cxx::Status Reactor::init(const NetLoopConfig& cfg) noexcept {
    if (valid()) {
        return cxx::Error::busy;
    }
    if (!ForkGuardApi::ensure_registered()) {
        return cxx::Error::internal;
    }

    uint32_t cap = cfg.max_fds;
    if (!cfg.external_slots.empty()) {
        if (cfg.external_slots.size() > static_cast<std::size_t>(kMaxAllowedFds)) {
            return cxx::Error::invalid_arg;
        }
        cap = static_cast<uint32_t>(cfg.external_slots.size());
    } else {
        if (cap == 0u || cap > kMaxAllowedFds) {
            return cxx::Error::invalid_arg;
        }
    }

    const bool force_legacy = env_flag_enabled("SLUICE_NET_URING_FORCE_LEGACY");
    const bool want_defer =
        !force_legacy &&
        cfg.uring_tuning.enable_single_issuer_defer &&
        !env_flag_enabled("SLUICE_NET_URING_DISABLE_DEFER");
    const bool want_coop_taskrun =
        !force_legacy &&
        cfg.uring_tuning.enable_coop_taskrun &&
        !env_flag_enabled("SLUICE_NET_URING_DISABLE_COOP_TASKRUN");
    const bool want_msg_ring =
        !force_legacy &&
        cfg.uring_tuning.enable_msg_ring_wake &&
        !env_flag_enabled("SLUICE_NET_URING_DISABLE_MSG_RING");
    const bool want_fixed_files =
        !force_legacy &&
        cfg.uring_tuning.enable_fixed_files &&
        !env_flag_enabled("SLUICE_NET_URING_DISABLE_FIXED_FILES");
    const bool disable_multishot =
        force_legacy || env_flag_enabled("SLUICE_NET_URING_DISABLE_MULTISHOT");
    const bool want_accept_multishot =
        !disable_multishot && cfg.uring_tuning.enable_accept_multishot;
    const bool want_recv_multishot =
        !disable_multishot && cfg.uring_tuning.enable_recv_multishot;
    const bool want_udp_recvmsg_multishot =
        !disable_multishot && cfg.uring_tuning.enable_udp_recvmsg_multishot;

    struct io_uring_params params{};
    const uint32_t req_sq = (cap < kDefaultSqEntries) ? kDefaultSqEntries : cap;
    int ring_fd = -1;
    bool using_single_issuer_defer = false;
    bool using_coop_taskrun = false;

    // Tier 1 (Linux 6.1+): SINGLE_ISSUER | DEFER_TASKRUN | R_DISABLED
    if (want_defer) {
        std::memset(&params, 0, sizeof(params));
        params.flags = IORING_SETUP_CLAMP | IORING_SETUP_SINGLE_ISSUER |
                       IORING_SETUP_DEFER_TASKRUN | IORING_SETUP_R_DISABLED;
        ring_fd = sys_io_uring_setup(req_sq, &params);
        if (ring_fd >= 0) {
            using_single_issuer_defer = true;
        }
    }
    // Tier 2 (Linux 5.19-6.0 fallback or SLUICE_NET_URING_DISABLE_DEFER=1):
    // COOP_TASKRUN | TASKRUN_FLAG (strictly mutually exclusive with DEFER_TASKRUN!)
    if (ring_fd < 0 && want_coop_taskrun) {
        std::memset(&params, 0, sizeof(params));
        params.flags = IORING_SETUP_CLAMP | IORING_SETUP_COOP_TASKRUN |
                       IORING_SETUP_TASKRUN_FLAG;
        ring_fd = sys_io_uring_setup(req_sq, &params);
        if (ring_fd >= 0) {
            using_coop_taskrun = true;
        }
    }
    // Tier 3 (Linux 5.15-5.18 legacy fallback or SLUICE_NET_URING_FORCE_LEGACY=1):
    if (ring_fd < 0) {
        std::memset(&params, 0, sizeof(params));
        params.flags = IORING_SETUP_CLAMP;
        ring_fd = sys_io_uring_setup(req_sq, &params);
    }
    if (ring_fd < 0) {
        return detail::map_posix_errno(errno);
    }

    const int efd = ::eventfd(0u, EFD_NONBLOCK | EFD_CLOEXEC);
    if (efd < 0) {
        const int err = errno;
        (void)::close(ring_fd);
        return detail::map_posix_errno(err);
    }

    auto* st = new (std::nothrow) UringState{};
    if (st == nullptr) {
        (void)::close(efd);
        (void)::close(ring_fd);
        return cxx::Error::no_mem;
    }

    std::size_t sq_ring_sz =
        params.sq_off.array + static_cast<std::size_t>(params.sq_entries) * sizeof(uint32_t);
    std::size_t cq_ring_sz =
        params.cq_off.cqes + static_cast<std::size_t>(params.cq_entries) * sizeof(struct io_uring_cqe);
    if ((params.features & IORING_FEAT_SINGLE_MMAP) != 0u) {
        if (cq_ring_sz > sq_ring_sz) {
            sq_ring_sz = cq_ring_sz;
        }
        cq_ring_sz = sq_ring_sz;
        st->single_mmap = true;
    }

    void* sq_ptr = ::mmap(nullptr, sq_ring_sz, PROT_READ | PROT_WRITE,
                          MAP_SHARED | MAP_POPULATE, ring_fd, IORING_OFF_SQ_RING);
    if (sq_ptr == MAP_FAILED) {
        const int err = errno;
        delete st;
        (void)::close(efd);
        (void)::close(ring_fd);
        return detail::map_posix_errno(err);
    }
    (void)::madvise(sq_ptr, sq_ring_sz, MADV_DONTFORK);
    st->sq_ring_ptr = sq_ptr;
    st->sq_ring_sz = sq_ring_sz;

    void* cq_ptr = sq_ptr;
    if (!st->single_mmap) {
        cq_ptr = ::mmap(nullptr, cq_ring_sz, PROT_READ | PROT_WRITE,
                        MAP_SHARED | MAP_POPULATE, ring_fd, IORING_OFF_CQ_RING);
        if (cq_ptr == MAP_FAILED) {
            const int err = errno;
            st->unmap_rings();
            delete st;
            (void)::close(efd);
            (void)::close(ring_fd);
            return detail::map_posix_errno(err);
        }
        (void)::madvise(cq_ptr, cq_ring_sz, MADV_DONTFORK);
    }
    st->cq_ring_ptr = cq_ptr;
    st->cq_ring_sz = cq_ring_sz;

    const std::size_t sqes_sz =
        static_cast<std::size_t>(params.sq_entries) * sizeof(struct io_uring_sqe);
    void* sqes_ptr = ::mmap(nullptr, sqes_sz, PROT_READ | PROT_WRITE,
                            MAP_SHARED | MAP_POPULATE, ring_fd, IORING_OFF_SQES);
    if (sqes_ptr == MAP_FAILED) {
        const int err = errno;
        st->unmap_rings();
        delete st;
        (void)::close(efd);
        (void)::close(ring_fd);
        return detail::map_posix_errno(err);
    }
    (void)::madvise(sqes_ptr, sqes_sz, MADV_DONTFORK);
    st->sqes = static_cast<struct io_uring_sqe*>(sqes_ptr);
    st->sqes_sz = sqes_sz;

    auto* sq_base = static_cast<uint8_t*>(sq_ptr);
    auto* cq_base = static_cast<uint8_t*>(cq_ptr);
    st->sq_khead = reinterpret_cast<uint32_t*>(sq_base + params.sq_off.head);
    st->sq_ktail = reinterpret_cast<uint32_t*>(sq_base + params.sq_off.tail);
    st->sq_kring_mask = reinterpret_cast<uint32_t*>(sq_base + params.sq_off.ring_mask);
    st->sq_kring_entries = reinterpret_cast<uint32_t*>(sq_base + params.sq_off.ring_entries);
    st->sq_kflags = reinterpret_cast<uint32_t*>(sq_base + params.sq_off.flags);
    st->sq_array = reinterpret_cast<uint32_t*>(sq_base + params.sq_off.array);
    st->sq_pending_tail = *st->sq_ktail;
    st->sq_unsubmitted = 0u;

    st->cq_khead = reinterpret_cast<uint32_t*>(cq_base + params.cq_off.head);
    st->cq_ktail = reinterpret_cast<uint32_t*>(cq_base + params.cq_off.tail);
    st->cq_kring_mask = reinterpret_cast<uint32_t*>(cq_base + params.cq_off.ring_mask);
    st->cq_kring_entries = reinterpret_cast<uint32_t*>(cq_base + params.cq_off.ring_entries);
    st->cqes = reinterpret_cast<struct io_uring_cqe*>(cq_base + params.cq_off.cqes);

    const uint32_t req_cap = cap * 2u + 16u;
    st->reqs = new (std::nothrow) InFlightReq[req_cap]{};
    if (st->reqs == nullptr) {
        st->unmap_rings();
        delete st;
        (void)::close(efd);
        (void)::close(ring_fd);
        return cxx::Error::no_mem;
    }
    st->req_cap = req_cap;
    st->req_free_head = kInvalidReq;
    for (uint32_t i = req_cap; i > 0u; --i) {
        const uint32_t idx = i - 1u;
        st->reqs[idx].gen = 1u;
        st->reqs[idx].in_use = false;
        st->reqs[idx].next_free = st->req_free_head;
        st->req_free_head = idx;
    }
    const uint32_t mshot_cap = (cap > kMaxMultishotSlotsLimit) ? kMaxMultishotSlotsLimit : cap;
    st->mshots = (mshot_cap > 0u) ? new (std::nothrow) MultishotSlot[mshot_cap]{} : nullptr;
    if (mshot_cap > 0u && st->mshots == nullptr) {
        delete[] st->reqs;
        st->unmap_rings();
        delete st;
        (void)::close(efd);
        (void)::close(ring_fd);
        return cxx::Error::no_mem;
    }
    st->mshot_cap = mshot_cap;
    st->init_mshot_pool();

    st->probe_capabilities(
        ring_fd, want_accept_multishot, want_recv_multishot, want_udp_recvmsg_multishot);
    st->has_ext_arg = (params.features & IORING_FEAT_EXT_ARG) != 0u;
    st->caps.has_single_issuer_defer = using_single_issuer_defer;
    st->caps.has_coop_taskrun = using_coop_taskrun;
    st->ring_needs_enable = using_single_issuer_defer;
    st->want_msg_ring_wake = want_msg_ring;
    st->wake_efd_ref = static_cast<int32_t>(efd);
    st->wake_pending_ptr = &wake_pending_;

    // Register fixed file table (legal while ring is R_DISABLED; silent fallback on failure).
    if (want_fixed_files && cap > 0u) {
        const uint32_t target_fixed =
            (cfg.uring_tuning.fixed_file_table_size != 0u)
                ? cfg.uring_tuning.fixed_file_table_size
                : 4096u;
        const uint32_t fixed_n = (cap < target_fixed) ? cap : target_fixed;
        auto* init_fds = new (std::nothrow) int32_t[fixed_n];
        if (init_fds != nullptr) {
            for (uint32_t i = 0u; i < fixed_n; ++i) {
                init_fds[i] = -1;
            }
            if (sys_io_uring_register(ring_fd, IORING_REGISTER_FILES, init_fds, fixed_n) == 0) {
                st->caps.has_fixed_files = true;
                st->caps.fixed_file_capacity = fixed_n;
            }
            delete[] init_fds;
        }
    }

    if (!cfg.external_slots.empty()) {
        slots_ = cfg.external_slots.data();
        owns_slots_ = false;
    } else {
        slots_ = new (std::nothrow) FdSlot[cap]{};
        if (slots_ == nullptr) {
            if (st->caps.has_fixed_files) {
                (void)sys_io_uring_register(ring_fd, IORING_UNREGISTER_FILES, nullptr, 0u);
            }
            delete[] st->mshots;
            delete[] st->reqs;
            st->unmap_rings();
            delete st;
            (void)::close(efd);
            (void)::close(ring_fd);
            return cxx::Error::no_mem;
        }
        owns_slots_ = true;
    }

    slot_cap_.store(cap, std::memory_order_relaxed);
    free_head_ = kInvalidSlot;
    deferred_free_head_ = kInvalidSlot;
    for (uint32_t i = cap; i > 0u; --i) {
        const uint32_t idx = i - 1u;
        slots_[idx].fd = -1;
        slots_[idx].generation = 1u;
        slots_[idx].read_op = nullptr;
        slots_[idx].write_op = nullptr;
        slots_[idx].flags = 0u;
        slots_[idx].reserved[0] = 0u;
        slots_[idx].reserved[1] = 0u;
        slots_[idx].reserved[2] = 0u;
        slots_[idx].next_free = free_head_;
        free_head_ = idx;
    }

    kq_fd_.store(static_cast<int32_t>(ring_fd), std::memory_order_relaxed);
    wake_efd_.store(static_cast<int32_t>(efd), std::memory_order_relaxed);
    backend_state_ = st;
    init_fork_gen_.store(ForkGuardApi::generation(), std::memory_order_relaxed);
    init_pid_.store(ForkGuardApi::current_pid(), std::memory_order_relaxed);
    active_fds_.store(0u, std::memory_order_relaxed);
    active_ops_.store(0u, std::memory_order_relaxed);
    changelist_len_ = 0u;
    local_ready_head_ = nullptr;
    local_ready_tail_ = nullptr;
    cancel_head_.store(nullptr, std::memory_order_relaxed);
    resume_head_.store(nullptr, std::memory_order_relaxed);
    wake_pending_.store(false, std::memory_order_relaxed);
    wake_triggers_.store(0u, std::memory_order_relaxed);
    inflight_external_refs_.store(0u, std::memory_order_relaxed);
    inflight_api_refs_.store(0u, std::memory_order_relaxed);
    kevent_polls_.store(0u, std::memory_order_relaxed);
    kevent_events_dispatched_.store(0u, std::memory_order_relaxed);
    wake_events_received_.store(0u, std::memory_order_relaxed);
    bytes_read_.store(0u, std::memory_order_relaxed);
    bytes_written_.store(0u, std::memory_order_relaxed);
    read_throttles_.store(0u, std::memory_order_relaxed);
    read_resumes_.store(0u, std::memory_order_relaxed);
    ops_cancelled_.store(0u, std::memory_order_relaxed);
    stale_event_drops_.store(0u, std::memory_order_relaxed);
    cq_events_drained_.store(0u, std::memory_order_relaxed);
    resume_nodes_drained_.store(0u, std::memory_order_relaxed);
    in_poll_ = false;
    closing_.store(false, std::memory_order_relaxed);

    // For legacy (non-R_DISABLED) rings, probe msg_ring or arm eventfd wake poll immediately.
    // For SINGLE_ISSUER | DEFER_TASKRUN | R_DISABLED rings, NEVER call io_uring_enter in init()
    // so T_reactor can safely bind as the sole issuer on its first wait_and_dispatch() / flush_sq().
    if (!st->ring_needs_enable) {
        if (st->want_msg_ring_wake && st->probe_msg_ring_self(ring_fd)) {
            st->caps.has_msg_ring_wake = true;
            st->atomic_msg_ring_wake.store(true, std::memory_order_release);
        } else {
            st->arm_wake_poll(efd);
            (void)st->flush_sq(ring_fd);
        }
    }

    closed_.store(false, std::memory_order_release);
    return cxx::Status::ok();
}

NetLoopStats Reactor::stats() const noexcept {
    NetLoopStats out{};
    out.slot_capacity = slot_cap_.load(std::memory_order_relaxed);
    out.active_fds = active_fds_.load(std::memory_order_relaxed);
    out.active_ops = active_ops_.load(std::memory_order_relaxed);
    out.inflight_external_refs = inflight_external_refs_.load(std::memory_order_acquire);
    out.kevent_polls = kevent_polls_.load(std::memory_order_relaxed);
    out.kevent_events_dispatched = kevent_events_dispatched_.load(std::memory_order_relaxed);
    out.wake_triggers = wake_triggers_.load(std::memory_order_relaxed);
    out.wake_events_received = wake_events_received_.load(std::memory_order_relaxed);
    out.bytes_read = bytes_read_.load(std::memory_order_relaxed);
    out.bytes_written = bytes_written_.load(std::memory_order_relaxed);
    out.read_throttles = read_throttles_.load(std::memory_order_relaxed);
    out.read_resumes = read_resumes_.load(std::memory_order_relaxed);
    out.ops_cancelled = ops_cancelled_.load(std::memory_order_relaxed);
    out.stale_event_drops = stale_event_drops_.load(std::memory_order_relaxed);
    out.cq_events_drained = cq_events_drained_.load(std::memory_order_relaxed);
    out.resume_nodes_drained = resume_nodes_drained_.load(std::memory_order_relaxed);
    return out;
}

bool Reactor::try_stats(NetLoopStats& out) const noexcept {
    inflight_api_refs_.fetch_add(1u, std::memory_order_seq_cst);
    if (closed_.load(std::memory_order_seq_cst)) {
        inflight_api_refs_.fetch_sub(1u, std::memory_order_release);
        return false;
    }
    out = stats();
    inflight_api_refs_.fetch_sub(1u, std::memory_order_release);
    return true;
}

UringCapabilities Reactor::uring_capabilities() const noexcept {
    const auto* st = static_cast<const UringState*>(backend_state_);
    if (st == nullptr) {
        return UringCapabilities{};
    }
    UringCapabilities out = st->caps;
    out.has_msg_ring_wake = st->atomic_msg_ring_wake.load(std::memory_order_acquire);
    return out;
}

cxx::Status Reactor::configure_zero_copy(const ZeroCopyConfig& cfg) noexcept {
    auto* st = static_cast<UringState*>(backend_state_);
    if (!valid() || st == nullptr) {
        return cxx::Error::invalid_arg;
    }
    if (is_fork_poisoned()) {
        return cxx::Error::fork_poisoned;
    }
    st->zc_cfg = cfg;
    return cxx::Status::ok();
}

ZeroCopyStats Reactor::zero_copy_stats() const noexcept {
    const auto* st = static_cast<const UringState*>(backend_state_);
    if (st == nullptr) {
        return ZeroCopyStats{};
    }
    ZeroCopyStats out = st->zc_stats;
    out.msg_ring_wake_fallbacks = st->msg_ring_wake_fallbacks.load(std::memory_order_relaxed);
    return out;
}

cxx::Status Reactor::register_pbuf_ring(
    uint16_t bgid, uint16_t entries, std::byte* base_addr, uint32_t buf_bytes) noexcept {
    auto* st = static_cast<UringState*>(backend_state_);
    if (!valid() || st == nullptr) {
        return cxx::Error::invalid_arg;
    }
    if (is_fork_poisoned()) {
        return cxx::Error::fork_poisoned;
    }
    if (!st->caps.has_pbuf_ring) {
        return cxx::Error::invalid_arg;
    }
    if (base_addr == nullptr || buf_bytes == 0u ||
        entries < 2u || entries > 32768u || (entries & (entries - 1u)) != 0u) {
        return cxx::Error::invalid_arg;
    }
    if (st->find_pbuf(bgid) != nullptr) {
        return cxx::Error::busy;
    }
    PbufRingSlot* ps = nullptr;
    for (uint32_t i = 0u; i < kMaxPbufGroups; ++i) {
        if (!st->pbufs[i].active) {
            ps = &st->pbufs[i];
            break;
        }
    }
    if (ps == nullptr) {
        return cxx::Error::no_mem;
    }

    const std::size_t page_sz = static_cast<std::size_t>(::sysconf(_SC_PAGESIZE));
    std::size_t ring_sz = static_cast<std::size_t>(entries) * sizeof(struct io_uring_buf);
    ring_sz = (ring_sz + page_sz - 1u) & ~(page_sz - 1u);

    void* mem = ::mmap(nullptr, ring_sz, PROT_READ | PROT_WRITE,
                       MAP_PRIVATE | MAP_ANONYMOUS, -1, 0);
    if (mem == MAP_FAILED) {
        return detail::map_posix_errno(errno);
    }
    (void)::madvise(mem, ring_sz, MADV_DONTFORK);

    auto* br_bufs = static_cast<struct io_uring_buf*>(mem);
    auto* br_tail = reinterpret_cast<uint16_t*>(static_cast<uint8_t*>(mem) + 14u);
    const uint16_t mask = static_cast<uint16_t>(entries - 1u);
    for (uint16_t i = 0u; i < entries; ++i) {
        struct io_uring_buf& b = br_bufs[i];
        b.addr = reinterpret_cast<uint64_t>(base_addr + static_cast<std::size_t>(i) * buf_bytes);
        b.len = buf_bytes;
        b.bid = i;
    }
    __atomic_store_n(br_tail, entries, __ATOMIC_RELEASE);

    struct io_uring_buf_reg reg{};
    reg.ring_addr = reinterpret_cast<uint64_t>(mem);
    reg.ring_entries = entries;
    reg.bgid = bgid;

    if (sys_io_uring_register(kq_fd_.load(std::memory_order_relaxed),
                              IORING_REGISTER_PBUF_RING, &reg, 1u) < 0) {
        const int err = errno;
        (void)::munmap(mem, ring_sz);
        if (err == EINVAL || err == EOPNOTSUPP) {
            st->caps.has_pbuf_ring = false;
            return cxx::Error::invalid_arg;
        }
        return detail::map_posix_errno(err);
    }

    ps->active = true;
    ps->bgid = bgid;
    ps->entries = entries;
    ps->mask = mask;
    ps->tail = entries;
    ps->consumed = 0u;
    ps->buf_bytes = buf_bytes;
    ps->base_addr = base_addr;
    ps->ring_mem = mem;
    ps->ring_mem_sz = ring_sz;
    ps->br = static_cast<struct io_uring_buf_ring*>(mem);
    return cxx::Status::ok();
}

void Reactor::unregister_pbuf_ring(uint16_t bgid) noexcept {
    auto* st = static_cast<UringState*>(backend_state_);
    if (st == nullptr || is_fork_poisoned()) {
        return;
    }
    PbufRingSlot* ps = st->find_pbuf(bgid);
    if (ps == nullptr) {
        return;
    }
    const int32_t ring_fd = kq_fd_.load(std::memory_order_relaxed);
    const uint32_t cap = slot_cap_.load(std::memory_order_relaxed);
    // RB-5: Quiesce any active RECV_MULTISHOT slots bound to this bgid AND retire orphaned read_ops.
    for (uint32_t i = 0u; st->mshots != nullptr && i < st->mshot_cap; ++i) {
        MultishotSlot& ms = st->mshots[i];
        if (!ms.in_use || ms.kind == MshotKind::accept || ms.pbuf_bgid != bgid) {
            continue;
        }
        const uint32_t s_idx = ms.slot_idx;
        const uint32_t s_gen = ms.slot_gen;
        if (slots_ != nullptr && s_idx < cap &&
            get_mshot_tag(slots_[s_idx]) == static_cast<uint16_t>(i + 1u)) {
            set_mshot_tag(slots_[s_idx], 0u);
        }
        ms.closing = true;
        st->drain_cleanup_mshot_queue(ms);
        while (ms.in_use && ms.sqe_active && ring_fd >= 0) {
            if (!ms.cancel_submitted && ms.req_idx != kInvalidReq) {
                if (st->submit_async_cancel(ring_fd, st->reqs[ms.req_idx].user_data, ms.req_idx)) {
                    ms.cancel_submitted = true;
                }
            }
            const int frc = st->flush_sq(
                ring_fd, 0u,
                (st->caps.has_single_issuer_defer || st->caps.has_coop_taskrun)
                    ? IORING_ENTER_GETEVENTS
                    : 0u);
            if (frc < 0 && frc != -EINTR && frc != -EBUSY) {
                break;
            }
            uint32_t cq_head = *st->cq_khead;
            const uint32_t cq_tail = __atomic_load_n(st->cq_ktail, __ATOMIC_ACQUIRE);
            if (cq_head == cq_tail) {
                const int wrc = st->flush_sq(ring_fd, 1u);
                if (wrc < 0 && wrc != -EINTR && wrc != -EBUSY) {
                    break;
                }
                continue;
            }
            const uint32_t mask = *st->cq_kring_mask;
            while (cq_head != cq_tail) {
                const struct io_uring_cqe cqe = st->cqes[cq_head & mask];
                ++cq_head;
                __atomic_store_n(st->cq_khead, cq_head, __ATOMIC_RELEASE);
                process_single_cqe(
                    *this, *st, slots_, cap,
                    active_ops_, ops_cancelled_, wake_events_received_, stale_event_drops_, cqe);
            }
        }
        if (ms.in_use && !ms.sqe_active) {
            st->free_mshot(i);
        }
        // Retire any armed multishot-owned read_op on this slot so it cannot hang or leak active_ops_.
        if (slots_ != nullptr && s_idx < cap) {
            FdSlot& slot = slots_[s_idx];
            if ((slot.flags & kSlotInUse) != 0u &&
                slot.generation == s_gen &&
                slot.read_op != nullptr &&
                slot.read_op->req_idx == kInvalidReq) {
                IoOpNode* const op = slot.read_op;
                uint8_t expected = static_cast<uint8_t>(IoOpState::armed);
                if (op->state.compare_exchange_strong(
                        expected, static_cast<uint8_t>(IoOpState::completed),
                        std::memory_order_acq_rel, std::memory_order_acquire)) {
                    slot.read_op = nullptr;
                    slot.flags = static_cast<uint8_t>(slot.flags & ~kSlotReadInKq);
                    op->cancel_reg.unregister();
                    op->has_error = true;
                    op->result_err = cxx::Error::cancelled;
                    op->result_os_err = ECANCELED;
                    op->state.store(static_cast<uint8_t>(IoOpState::retired),
                                    std::memory_order_release);
                    reactor_sub(active_ops_, uint32_t{1u});
                    enqueue_local_ready(op);
                }
            }
        }
    }
    // RB-5: Also quiesce any in-flight or suspended-held single-shot pbuf reads referencing this bgid
    // before IORING_UNREGISTER_PBUF_RING + munmap. Guard with `used_pbuf_ring` so bgid == 0 never
    // matches unrelated non-pbuf single-shot ops!
    for (uint32_t ridx = 0u; ridx < st->req_cap && ring_fd >= 0; ++ridx) {
        if (!st->reqs[ridx].in_use || st->reqs[ridx].is_multishot ||
            !st->reqs[ridx].used_pbuf_ring || st->reqs[ridx].pbuf_bgid != bgid) {
            continue;
        }
        const uint32_t rgen = st->reqs[ridx].gen;
        InFlightReq& init_req = st->reqs[ridx];
        IoOpNode* const op = init_req.op;
        if (op != nullptr) {
            uint8_t expected = static_cast<uint8_t>(IoOpState::armed);
            const bool won_cas = op->state.compare_exchange_strong(
                expected, static_cast<uint8_t>(IoOpState::completed),
                std::memory_order_acq_rel, std::memory_order_acquire);
            if (won_cas) {
                init_req.closed_by_fd = true;
                if (init_req.cqe_done) {
                    // Already completed while suspended (e.g., suspended_cqe_held): unlink slot,
                    // replenish pbuf, retire op with Error::cancelled, and free req immediately.
                    if (slots_ != nullptr && init_req.slot_idx < cap) {
                        FdSlot& slot = slots_[init_req.slot_idx];
                        if ((slot.flags & kSlotInUse) != 0u &&
                            slot.generation == init_req.slot_gen &&
                            slot.read_op == op) {
                            slot.read_op = nullptr;
                            slot.flags = static_cast<uint8_t>(slot.flags & ~kSlotReadInKq);
                        }
                    }
                    if ((init_req.primary_flags & kIoResultFlagBufSelected) != 0u) {
                        st->replenish_orphan_pbuf(init_req.pbuf_bgid, init_req.primary_bid);
                    }
                    op->cancel_reg.unregister();
                    op->has_error = true;
                    op->result_err = cxx::Error::cancelled;
                    op->result_os_err = ECANCELED;
                    op->state.store(static_cast<uint8_t>(IoOpState::retired),
                                    std::memory_order_release);
                    reactor_sub(active_ops_, uint32_t{1u});
                    st->free_req(ridx);
                    enqueue_local_ready(op);
                    continue;
                }
            }
        }
        while (st->reqs[ridx].in_use &&
               st->reqs[ridx].gen == rgen &&
               !st->reqs[ridx].cqe_done) {
            InFlightReq& req = st->reqs[ridx];
            if (!req.cancel_submitted && !req.primary_done) {
                if (st->submit_async_cancel(ring_fd, req.user_data, ridx)) {
                    req.cancel_submitted = true;
                    st->unlink_cancel_retry(ridx);
                }
            }
            const int frc = st->flush_sq(
                ring_fd, 0u, (st->caps.has_single_issuer_defer || st->caps.has_coop_taskrun) ? IORING_ENTER_GETEVENTS : 0u);
            if (frc < 0 && frc != -EINTR && frc != -EBUSY) {
                break;
            }
            uint32_t cq_head = *st->cq_khead;
            const uint32_t cq_tail = __atomic_load_n(st->cq_ktail, __ATOMIC_ACQUIRE);
            if (cq_head == cq_tail) {
                const int wrc = st->flush_sq(ring_fd, 1u);
                if (wrc < 0 && wrc != -EINTR && wrc != -EBUSY) {
                    break;
                }
                continue;
            }
            const uint32_t mask = *st->cq_kring_mask;
            while (cq_head != cq_tail) {
                const struct io_uring_cqe cqe = st->cqes[cq_head & mask];
                ++cq_head;
                __atomic_store_n(st->cq_khead, cq_head, __ATOMIC_RELEASE);
                process_single_cqe(
                    *this, *st, slots_, cap,
                    active_ops_, ops_cancelled_, wake_events_received_, stale_event_drops_, cqe);
            }
        }
    }
    if (ring_fd >= 0) {
        struct io_uring_buf_reg reg{};
        reg.bgid = bgid;
        (void)sys_io_uring_register(ring_fd, IORING_UNREGISTER_PBUF_RING, &reg, 1u);
    }
    if (ps->ring_mem != nullptr && ps->ring_mem != MAP_FAILED && ps->ring_mem_sz > 0u) {
        (void)::munmap(ps->ring_mem, ps->ring_mem_sz);
    }
    *ps = PbufRingSlot{};
}

void Reactor::replenish_pbuf(uint16_t bgid, uint16_t bid, std::byte* addr, uint32_t buf_bytes) noexcept {
    auto* st = static_cast<UringState*>(backend_state_);
    if (st == nullptr || addr == nullptr || is_fork_poisoned()) {
        return;
    }
    PbufRingSlot* ps = st->find_pbuf(bgid);
    if (ps == nullptr || ps->br == nullptr) {
        return;
    }
    auto* br_bufs = static_cast<struct io_uring_buf*>(ps->ring_mem);
    auto* br_tail = reinterpret_cast<uint16_t*>(static_cast<uint8_t*>(ps->ring_mem) + 14u);
    const uint16_t idx = static_cast<uint16_t>(ps->tail & ps->mask);
    struct io_uring_buf& b = br_bufs[idx];
    b.addr = reinterpret_cast<uint64_t>(addr);
    b.len = buf_bytes;
    b.bid = bid;
    ps->tail = static_cast<uint16_t>(ps->tail + 1u);
    __atomic_store_n(br_tail, ps->tail, __ATOMIC_RELEASE);
    st->zc_stats.pbuf_replenishes += 1u;

    if (st->pending_enobufs_rearms > 0u) {
        st->rearm_enobufs_mshots_for_bgid(
            kq_fd_.load(std::memory_order_relaxed),
            slots_,
            slot_cap_.load(std::memory_order_relaxed),
            bgid);
    }
}

cxx::Status Reactor::register_fixed_buffers(cxx::Span<const IoVec> bufs) noexcept {
    if (!valid()) {
        return cxx::Error::invalid_arg;
    }
    if (is_fork_poisoned()) {
        return cxx::Error::fork_poisoned;
    }
    auto* st = static_cast<UringState*>(backend_state_);
    if (st == nullptr || bufs.empty() || bufs.size() > 1024u) {
        return cxx::Error::invalid_arg;
    }
    if (st->caps.has_fixed_buffers) {
        return cxx::Error::busy;
    }
    constexpr std::size_t kStackIovCap = 64u;
    struct iovec stack_iovs[kStackIovCap]{};
    struct iovec* heap_iovs = nullptr;
    struct iovec* iovs = stack_iovs;
    if (bufs.size() > kStackIovCap) {
        heap_iovs = new (std::nothrow) struct iovec[bufs.size()]{};
        if (heap_iovs == nullptr) {
            return cxx::Error::no_mem;
        }
        iovs = heap_iovs;
    }
    auto* saved_bufs = new (std::nothrow) IoVec[bufs.size()]{};
    if (saved_bufs == nullptr) {
        delete[] heap_iovs;
        return cxx::Error::no_mem;
    }
    for (std::size_t i = 0u; i < bufs.size(); ++i) {
        if (bufs[i].base == nullptr || bufs[i].len == 0u) {
            delete[] saved_bufs;
            delete[] heap_iovs;
            return cxx::Error::invalid_arg;
        }
        saved_bufs[i] = bufs[i];
        iovs[i].iov_base = const_cast<void*>(bufs[i].base);
        iovs[i].iov_len = bufs[i].len;
    }
    const int32_t ring_fd = kq_fd_.load(std::memory_order_relaxed);
    const int rc = sys_io_uring_register(
        ring_fd, IORING_REGISTER_BUFFERS, iovs, static_cast<uint32_t>(bufs.size()));
    const int err = (rc < 0) ? errno : 0;
    delete[] heap_iovs;
    if (rc < 0) {
        delete[] saved_bufs;
        return detail::map_posix_errno(err);
    }
    delete[] st->fixed_bufs;
    st->fixed_bufs = saved_bufs;
    st->fixed_buf_count = static_cast<uint32_t>(bufs.size());
    st->caps.has_fixed_buffers = true;
    st->caps.fixed_buffer_capacity = static_cast<uint32_t>(bufs.size());
    return cxx::Status::ok();
}

void Reactor::unregister_fixed_buffers() noexcept {
    auto* st = static_cast<UringState*>(backend_state_);
    if (st == nullptr || !st->caps.has_fixed_buffers) {
        return;
    }
    // Disable new FIXED_BUF submissions immediately before quiescing in-flight ops.
    st->caps.has_fixed_buffers = false;
    st->caps.fixed_buffer_capacity = 0u;

    const int32_t ring_fd = kq_fd_.load(std::memory_order_relaxed);
    if (ring_fd >= 0 && !is_fork_poisoned()) {
        // Quiesce any in-flight FIXED_BUF requests before unregistering from kernel.
        auto has_inflight_fixed = [&]() noexcept -> bool {
            if (st->reqs == nullptr) {
                return false;
            }
            for (uint32_t i = 0u; i < st->req_cap; ++i) {
                if (st->reqs[i].in_use && st->reqs[i].used_fixed_buf) {
                    return true;
                }
            }
            return false;
        };
        if (has_inflight_fixed()) {
            (void)drain_cancel_queue();
            (void)st->flush_sq(ring_fd);
            while (has_inflight_fixed()) {
                (void)drain_cancel_queue();
                auto wd = wait_and_dispatch(5);
                (void)drain_local_ready_queue();
                (void)drain_cancel_queue();
                if (!wd.has_value()) {
                    break;
                }
            }
        }
        (void)sys_io_uring_register(ring_fd, IORING_UNREGISTER_BUFFERS, nullptr, 0u);
    }
    delete[] st->fixed_bufs;
    st->fixed_bufs = nullptr;
    st->fixed_buf_count = 0u;
}

bool Reactor::has_buffered_multishot(uint32_t slot_idx, uint32_t gen) const noexcept {
    const auto* st = static_cast<const UringState*>(backend_state_);
    if (st == nullptr || slots_ == nullptr ||
        slot_idx >= slot_cap_.load(std::memory_order_relaxed)) {
        return false;
    }
    const FdSlot& slot = slots_[slot_idx];
    if ((slot.flags & kSlotInUse) == 0u || slot.generation != gen) {
        return false;
    }
    const uint16_t tag = get_mshot_tag(slot);
    if (tag == 0u || st->mshots == nullptr) {
        return false;
    }
    const uint32_t idx = static_cast<uint32_t>(tag - 1u);
    if (idx >= st->mshot_cap) {
        return false;
    }
    const MultishotSlot& ms = st->mshots[idx];
    return ms.in_use && !ms.closing && (ms.q_count > 0u || ms.overflow_err);
}

cxx::Status Reactor::shutdown() noexcept {
    if (closed_.load(std::memory_order_acquire) ||
        kq_fd_.load(std::memory_order_acquire) < 0) {
        return cxx::Status::ok();
    }
    if (in_poll_) {
        return cxx::Error::busy;
    }
    if (is_fork_poisoned_cold()) {
        mark_fork_closed();
        return cxx::Error::fork_poisoned;
    }
    closing_.store(true, std::memory_order_release);
    if (active_fds_.load(std::memory_order_relaxed) != 0u ||
        active_ops_.load(std::memory_order_relaxed) != 0u) {
        closing_.store(false, std::memory_order_release);
        return cxx::Error::busy;
    }
    spin_drain_external_refs();
    if (active_fds_.load(std::memory_order_relaxed) != 0u ||
        active_ops_.load(std::memory_order_relaxed) != 0u) {
        closing_.store(false, std::memory_order_release);
        return cxx::Error::busy;
    }
    finalize_close_kq();
    return cxx::Status::ok();
}

bool Reactor::is_fork_poisoned() const noexcept {
    return ForkGuardApi::is_poisoned(
        init_fork_gen_.load(std::memory_order_relaxed),
        init_pid_.load(std::memory_order_relaxed));
}

void Reactor::wake_trampoline(void* ctx) noexcept {
    if (ctx != nullptr) {
        static_cast<Reactor*>(ctx)->notify_wake();
    }
}

void Reactor::notify_wake() noexcept {
    inflight_api_refs_.fetch_add(1u, std::memory_order_seq_cst);
    if (closed_.load(std::memory_order_seq_cst) || is_fork_poisoned_fast()) {
        inflight_api_refs_.fetch_sub(1u, std::memory_order_release);
        return;
    }
    // Coalesce redundant wakeups; seq_cst pairs with poll_once()'s Dekker store(false).
    if (!wake_pending_.exchange(true, std::memory_order_seq_cst)) {
        wake_triggers_.fetch_add(1u, std::memory_order_relaxed);
        auto* st = static_cast<UringState*>(backend_state_);
        if (st != nullptr && st->atomic_msg_ring_wake.load(std::memory_order_acquire)) {
            const int32_t ring_fd = kq_fd_.load(std::memory_order_acquire);
            if (!send_msg_ring_wake(ring_fd)) {
                st->msg_ring_wake_fallbacks.fetch_add(1u, std::memory_order_relaxed);
                st->msg_ring_fallback_requested.store(true, std::memory_order_release);
                write_eventfd_raw(wake_efd_.load(std::memory_order_acquire));
            }
        } else {
            // Single non-blocking eventfd write (0 locks, 0 allocs, 0 slc_* calls).
            write_eventfd_raw(wake_efd_.load(std::memory_order_acquire));
            // Dekker check: if T_reactor enabled msg_ring and drained wake_efd right before
            // our write_eventfd_raw(), also inject a msg_ring wake so it is never lost.
            if (st != nullptr && st->atomic_msg_ring_wake.load(std::memory_order_seq_cst)) {
                if (!send_msg_ring_wake(kq_fd_.load(std::memory_order_acquire))) {
                    st->msg_ring_wake_fallbacks.fetch_add(1u, std::memory_order_relaxed);
                }
            }
        }
    }
    inflight_api_refs_.fetch_sub(1u, std::memory_order_release);
}

void Reactor::enqueue_cancel(IoOpNode* op) noexcept {
    IoOpNode* head = cancel_head_.load(std::memory_order_relaxed);
    for (;;) {
        op->next_cancel = head;
        if (cancel_head_.compare_exchange_weak(
                head, op, std::memory_order_seq_cst, std::memory_order_relaxed)) {
            break;
        }
    }
    notify_wake();
}

void Reactor::post_resume(NetResumeNode* node) noexcept {
    NetResumeNode* head = resume_head_.load(std::memory_order_relaxed);
    for (;;) {
        node->next = head;
        if (resume_head_.compare_exchange_weak(
                head, node, std::memory_order_seq_cst, std::memory_order_relaxed)) {
            break;
        }
    }
    notify_wake();
}

cxx::Expected<uint32_t, cxx::Error> Reactor::register_fd(
    int32_t fd, bool is_listener, uint32_t& out_gen) noexcept {
    if (!valid()) {
        return cxx::Error::invalid_arg;
    }
    if (is_fork_poisoned()) {
        return cxx::Error::fork_poisoned;
    }
    if (fd < 0) {
        return cxx::Error::invalid_arg;
    }
    if (free_head_ == kInvalidSlot) {
        return cxx::Error::no_mem;
    }
    const uint32_t idx = free_head_;
    FdSlot& slot = slots_[idx];
    free_head_ = slot.next_free;
    slot.next_free = kInvalidSlot;
    slot.fd = fd;
    slot.read_op = nullptr;
    slot.write_op = nullptr;
    slot.flags = static_cast<uint8_t>(kSlotInUse | (is_listener ? kSlotIsListener : 0u));
    slot.reserved[0] = 0u;
    slot.reserved[1] = 0u;
    slot.reserved[2] = 0u;
    auto* st = static_cast<UringState*>(backend_state_);
    if (st != nullptr && st->caps.has_fixed_files && idx < st->caps.fixed_file_capacity) {
        if (st->update_fixed_file(kq_fd_.load(std::memory_order_relaxed), idx, fd)) {
            slot.reserved[0] = kSlotAuxFixedRegistered;
        }
    }
    out_gen = slot.generation;
    reactor_add(active_fds_, uint32_t{1u});
    return idx;
}

cxx::Status Reactor::close_fd(uint32_t slot_idx, uint32_t gen) noexcept {
    if (is_fork_poisoned()) {
        return cxx::Error::fork_poisoned;
    }
    FdSlot* const slot = get_slot(slot_idx, gen);
    if (slot == nullptr) {
        return cxx::Error::invalid_arg;
    }
    const int32_t fd = slot->fd;
    const bool was_fixed = (slot->reserved[0] & kSlotAuxFixedRegistered) != 0u;
    const uint16_t mshot_tag = get_mshot_tag(*slot);
    IoOpNode* const r_op = slot->read_op;
    IoOpNode* const w_op = slot->write_op;
    slot->read_op = nullptr;
    slot->write_op = nullptr;
    slot->fd = -1;
    slot->flags = 0u;
    slot->reserved[0] = 0u;
    slot->reserved[1] = 0u;
    slot->reserved[2] = 0u;
    slot->generation = next_slot_generation(gen);
    reactor_sub(active_fds_, uint32_t{1u});

    auto* st = static_cast<UringState*>(backend_state_);

    // Quiesce any active multishot ACCEPT/RECV SQE on this FdSlot BEFORE closing the fd:
    // submit IORING_OP_ASYNC_CANCEL and wait until the terminal CQE without IORING_CQE_F_MORE arrives!
    if (mshot_tag != 0u && st != nullptr && st->mshots != nullptr) {
        const uint32_t ms_idx = static_cast<uint32_t>(mshot_tag - 1u);
        if (ms_idx < st->mshot_cap && st->mshots[ms_idx].in_use) {
            MultishotSlot& ms = st->mshots[ms_idx];
            ms.closing = true;
            st->drain_cleanup_mshot_queue(ms);
            const int32_t ring_fd = kq_fd_.load(std::memory_order_relaxed);
            const uint32_t cap = slot_cap_.load(std::memory_order_relaxed);
            while (ms.in_use && ms.sqe_active && ring_fd >= 0) {
                if (!ms.cancel_submitted && ms.req_idx != kInvalidReq) {
                    if (st->submit_async_cancel(ring_fd, st->reqs[ms.req_idx].user_data, ms.req_idx)) {
                        ms.cancel_submitted = true;
                    }
                }
                const int frc = st->flush_sq(
                    ring_fd, 0u, (st->caps.has_single_issuer_defer || st->caps.has_coop_taskrun) ? IORING_ENTER_GETEVENTS : 0u);
                if (frc < 0 && frc != -EINTR && frc != -EBUSY) {
                    break;
                }
                uint32_t cq_head = *st->cq_khead;
                const uint32_t cq_tail = __atomic_load_n(st->cq_ktail, __ATOMIC_ACQUIRE);
                if (cq_head == cq_tail) {
                    const int wrc = st->flush_sq(ring_fd, 1u);
                    if (wrc < 0 && wrc != -EINTR && wrc != -EBUSY) {
                        break;
                    }
                    continue;
                }
                const uint32_t mask = *st->cq_kring_mask;
                while (cq_head != cq_tail) {
                    const struct io_uring_cqe cqe = st->cqes[cq_head & mask];
                    ++cq_head;
                    __atomic_store_n(st->cq_khead, cq_head, __ATOMIC_RELEASE);
                    process_single_cqe(
                        *this, *st, slots_, cap,
                        active_ops_, ops_cancelled_, wake_events_received_, stale_event_drops_, cqe);
                }
            }
            if (ms.in_use && !ms.sqe_active) {
                st->free_mshot(ms_idx);
            }
        }
    }

    // Submit ASYNC_CANCEL for any in-flight kernel SQE on this fd and wait for its terminal CQE
    // BEFORE closing the fd or allowing caller coroutine frames to unwind (Zero-UAF guarantee).
    auto cancel_and_reap = [&](IoOpNode* op) noexcept {
        if (op == nullptr) {
            return;
        }
        uint8_t expected = static_cast<uint8_t>(IoOpState::armed);
        const bool close_won_cas = op->state.compare_exchange_strong(
            expected, static_cast<uint8_t>(IoOpState::completed),
            std::memory_order_acq_rel, std::memory_order_acquire);
        if (st == nullptr) {
            if (close_won_cas) {
                op->cancel_reg.unregister();
                op->has_error = true;
                op->result_err = cxx::Error::cancelled;
                op->result_os_err = ECANCELED;
                op->state.store(static_cast<uint8_t>(IoOpState::retired), std::memory_order_release);
                reactor_sub(active_ops_, uint32_t{1u});
                enqueue_local_ready(op);
            }
            return;
        }

        const uint32_t req_idx = st->find_req_for_op(op);
        if (req_idx == kInvalidReq) {
            if (close_won_cas) {
                op->cancel_reg.unregister();
                op->has_error = true;
                op->result_err = cxx::Error::cancelled;
                op->result_os_err = ECANCELED;
                op->state.store(static_cast<uint8_t>(IoOpState::retired), std::memory_order_release);
                reactor_sub(active_ops_, uint32_t{1u});
                enqueue_local_ready(op);
            }
            return;
        }

        const uint32_t req_gen = st->reqs[req_idx].gen;
        if (close_won_cas) {
            st->reqs[req_idx].closed_by_fd = true;
            if (st->reqs[req_idx].cqe_done) {
                InFlightReq& req = st->reqs[req_idx];
                if (req.primary_accepted_fd >= 0) {
                    int32_t ce = 0;
                    (void)SocketApi::close_raw(req.primary_accepted_fd, ce);
                    req.primary_accepted_fd = -1;
                }
                if ((req.primary_flags & kIoResultFlagBufSelected) != 0u) {
                    st->replenish_orphan_pbuf(req.pbuf_bgid, req.primary_bid);
                }
                op->cancel_reg.unregister();
                op->has_error = true;
                op->result_err = cxx::Error::cancelled;
                op->result_os_err = ECANCELED;
                op->state.store(static_cast<uint8_t>(IoOpState::retired), std::memory_order_release);
                reactor_sub(active_ops_, uint32_t{1u});
                st->free_req(req_idx);
                enqueue_local_ready(op);
                return;
            }
        }

        // Synchronously submit ASYNC_CANCEL (retrying if SQ was full) and reap CQEs until
        // the kernel SQE (and any SEND_ZC NOTIF) has terminated (`cqe_done`).
        // Note: if `close_won_cas == false` (`cancel_head_` owns `op`), `process_single_cqe`
        // leaves `op` unretired until `drain_cancel_queue()` unlinks it from `cancel_head_`.
        const int32_t ring_fd = kq_fd_.load(std::memory_order_relaxed);
        const uint32_t cap = slot_cap_.load(std::memory_order_relaxed);
        while (st->reqs[req_idx].in_use &&
               st->reqs[req_idx].gen == req_gen &&
               !st->reqs[req_idx].cqe_done) {
            InFlightReq& req = st->reqs[req_idx];
            if (!req.cancel_submitted && !req.primary_done) {
                if (st->submit_async_cancel(ring_fd, req.user_data, req_idx)) {
                    req.cancel_submitted = true;
                    st->unlink_cancel_retry(req_idx);
                }
            }
            const int frc = st->flush_sq(
                ring_fd, 0u, (st->caps.has_single_issuer_defer || st->caps.has_coop_taskrun) ? IORING_ENTER_GETEVENTS : 0u);
            if (frc < 0 && frc != -EINTR && frc != -EBUSY) {
                break;
            }
            uint32_t cq_head = *st->cq_khead;
            const uint32_t cq_tail = __atomic_load_n(st->cq_ktail, __ATOMIC_ACQUIRE);
            if (cq_head == cq_tail) {
                const int wrc = st->flush_sq(ring_fd, 1u);
                if (wrc < 0 && wrc != -EINTR && wrc != -EBUSY) {
                    break;
                }
                continue;
            }
            const uint32_t mask = *st->cq_kring_mask;
            while (cq_head != cq_tail) {
                const struct io_uring_cqe cqe = st->cqes[cq_head & mask];
                ++cq_head;
                __atomic_store_n(st->cq_khead, cq_head, __ATOMIC_RELEASE);
                process_single_cqe(
                    *this, *st, slots_, cap,
                    active_ops_, ops_cancelled_, wake_events_received_, stale_event_drops_, cqe);
            }
        }
    };

    cancel_and_reap(r_op);
    cancel_and_reap(w_op);

    // Synchronously clear fixed file slot BEFORE closing the OS fd or recycling slot_idx,
    // releasing the kernel's struct file reference and preventing fd reuse cross-slot bugs.
    if (was_fixed && st != nullptr) {
        (void)st->update_fixed_file(kq_fd_.load(std::memory_order_relaxed), slot_idx, -1);
    }

    int32_t close_err = 0;
    const cxx::Status cst = SocketApi::close_raw(fd, close_err);

    if (in_poll_) {
        slots_[slot_idx].next_free = deferred_free_head_;
        deferred_free_head_ = slot_idx;
    } else {
        slots_[slot_idx].next_free = free_head_;
        free_head_ = slot_idx;
    }
    return cst;
}

FdSlot* Reactor::get_slot(uint32_t slot_idx, uint32_t gen) noexcept {
    if (slots_ == nullptr || slot_idx >= slot_cap_.load(std::memory_order_relaxed)) {
        return nullptr;
    }
    FdSlot& s = slots_[slot_idx];
    if ((s.flags & kSlotInUse) == 0u || s.generation != gen) {
        return nullptr;
    }
    return &s;
}

const FdSlot* Reactor::get_slot(uint32_t slot_idx, uint32_t gen) const noexcept {
    if (slots_ == nullptr || slot_idx >= slot_cap_.load(std::memory_order_relaxed)) {
        return nullptr;
    }
    const FdSlot& s = slots_[slot_idx];
    if ((s.flags & kSlotInUse) == 0u || s.generation != gen) {
        return nullptr;
    }
    return &s;
}

cxx::Status Reactor::suspend_read(uint32_t slot_idx, uint32_t gen) noexcept {
    if (is_fork_poisoned()) {
        return cxx::Error::fork_poisoned;
    }
    FdSlot* const slot = get_slot(slot_idx, gen);
    if (slot == nullptr) {
        return cxx::Error::invalid_arg;
    }
    if ((slot->flags & kSlotReadSuspended) == 0u) {
        reactor_add(read_throttles_, uint64_t{1u});
    }
    slot->flags = static_cast<uint8_t>(slot->flags | kSlotReadSuspended);
    auto* st = static_cast<UringState*>(backend_state_);
    if (st != nullptr) {
        MultishotSlot* ms = st->get_mshot_for_slot(*slot);
        if (ms != nullptr && ms->sqe_active && !ms->cancel_submitted && ms->req_idx != kInvalidReq) {
            if (st->submit_async_cancel(
                    kq_fd_.load(std::memory_order_relaxed),
                    st->reqs[ms->req_idx].user_data,
                    ms->req_idx)) {
                ms->cancel_submitted = true;
                st->publish_sq_tail();
            }
        }
    }
    if (st != nullptr && slot->read_op != nullptr) {
        const uint32_t req_idx = st->find_req_for_op(slot->read_op);
        if (req_idx != kInvalidReq) {
            InFlightReq& req = st->reqs[req_idx];
            req.rearm_after_suspend_cancel = false;
            if (!req.cqe_done && !req.cancel_submitted && !req.suspend_cancelling) {
                if (st->submit_async_cancel(kq_fd_.load(std::memory_order_relaxed), req.user_data, req_idx)) {
                    req.suspend_cancelling = true;
                    req.cancel_submitted = true;
                    st->unlink_cancel_retry(req_idx);
                    st->publish_sq_tail();
                }
            }
        }
    }
    return cxx::Status::ok();
}

cxx::Status Reactor::resume_read(uint32_t slot_idx, uint32_t gen) noexcept {
    if (is_fork_poisoned()) {
        return cxx::Error::fork_poisoned;
    }
    FdSlot* const slot = get_slot(slot_idx, gen);
    if (slot == nullptr) {
        return cxx::Error::invalid_arg;
    }
    if ((slot->flags & kSlotReadSuspended) != 0u) {
        reactor_add(read_resumes_, uint64_t{1u});
    }
    slot->flags = static_cast<uint8_t>(slot->flags & ~kSlotReadSuspended);

    auto* st = static_cast<UringState*>(backend_state_);
    IoOpNode* const op = slot->read_op;
    if (st != nullptr) {
        uint32_t ms_idx = kInvalidReq;
        MultishotSlot* ms = st->get_mshot_for_slot(*slot, &ms_idx);
        if (ms != nullptr) {
            if (op != nullptr && op->req_idx == kInvalidReq &&
                op->state.load(std::memory_order_acquire) == static_cast<uint8_t>(IoOpState::armed)) {
                if (ms->q_count > 0u) {
                    uint8_t expected = static_cast<uint8_t>(IoOpState::armed);
                    if (op->state.compare_exchange_strong(
                            expected, static_cast<uint8_t>(IoOpState::completed),
                            std::memory_order_acq_rel, std::memory_order_acquire)) {
                        MshotEvent ev{};
                        (void)st->pop_mshot_event(*ms, ev);
                        slot->read_op = nullptr;
                        slot->flags = static_cast<uint8_t>(slot->flags & ~kSlotReadInKq);
                        op->cancel_reg.unregister();
                        apply_mshot_event_to_op(op, ms->kind, ev);
                        op->state.store(static_cast<uint8_t>(IoOpState::retired),
                                        std::memory_order_release);
                        reactor_sub(active_ops_, uint32_t{1u});
                        enqueue_local_ready(op);
                    }
                } else if (ms->overflow_err) {
                    uint8_t expected = static_cast<uint8_t>(IoOpState::armed);
                    if (op->state.compare_exchange_strong(
                            expected, static_cast<uint8_t>(IoOpState::completed),
                            std::memory_order_acq_rel, std::memory_order_acquire)) {
                        slot->read_op = nullptr;
                        slot->flags = static_cast<uint8_t>(slot->flags & ~kSlotReadInKq);
                        op->cancel_reg.unregister();
                        op->has_error = true;
                        op->result_err = cxx::Error::overloaded;
                        op->result_os_err = ENOBUFS;
                        op->state.store(static_cast<uint8_t>(IoOpState::retired),
                                        std::memory_order_release);
                        reactor_sub(active_ops_, uint32_t{1u});
                        enqueue_local_ready(op);
                    }
                } else if (!ms->sqe_active && !ms->need_enobufs_rearm) {
                    if (!st->submit_mshot_sqe(kq_fd_.load(std::memory_order_relaxed), *slot, ms_idx)) {
                        uint8_t expected = static_cast<uint8_t>(IoOpState::armed);
                        if (op->state.compare_exchange_strong(
                                expected, static_cast<uint8_t>(IoOpState::completed),
                                std::memory_order_acq_rel, std::memory_order_acquire)) {
                            slot->read_op = nullptr;
                            slot->flags = static_cast<uint8_t>(slot->flags & ~kSlotReadInKq);
                            op->cancel_reg.unregister();
                            op->has_error = true;
                            op->result_err = cxx::Error::no_mem;
                            op->result_os_err = ENOMEM;
                            op->state.store(static_cast<uint8_t>(IoOpState::retired),
                                            std::memory_order_release);
                            reactor_sub(active_ops_, uint32_t{1u});
                            enqueue_local_ready(op);
                        }
                    }
                }
            } else if (!ms->sqe_active && !ms->need_enobufs_rearm && !ms->overflow_err &&
                       ms->q_count < (kMshotQueueCap / 2u)) {
                (void)st->submit_mshot_sqe(kq_fd_.load(std::memory_order_relaxed), *slot, ms_idx);
            }
            return cxx::Status::ok();
        }
    }
    if (st != nullptr && op != nullptr &&
        op->state.load(std::memory_order_acquire) == static_cast<uint8_t>(IoOpState::armed)) {
        const uint32_t req_idx = st->find_req_for_op(op);
        if (req_idx != kInvalidReq) {
            InFlightReq& req = st->reqs[req_idx];
            if (req.suspended_cqe_held) {
                req.suspended_cqe_held = false;
                uint8_t expected = static_cast<uint8_t>(IoOpState::armed);
                if (op->state.compare_exchange_strong(
                        expected, static_cast<uint8_t>(IoOpState::completed),
                        std::memory_order_acq_rel, std::memory_order_acquire)) {
                    slot->read_op = nullptr;
                    slot->flags = static_cast<uint8_t>(slot->flags & ~kSlotReadInKq);
                    op->cancel_reg.unregister();
                    op->has_error = req.primary_has_err;
                    op->result_err = req.primary_err;
                    op->result_os_err = req.primary_os_err;
                    op->result_bytes = req.primary_bytes;
                    op->accepted_fd = req.primary_accepted_fd;
                    op->result_flags = req.primary_flags;
                    op->result_buf_id = req.primary_bid;
                    op->state.store(static_cast<uint8_t>(IoOpState::retired),
                                    std::memory_order_release);
                    reactor_sub(active_ops_, uint32_t{1u});
                    st->free_req(req_idx);
                    enqueue_local_ready(op);
                }
            } else if (req.suspend_cancelling && !req.cqe_done) {
                req.rearm_after_suspend_cancel = true;
            }
        } else {
            // Re-arm SQE for read_op whose prior SQE was cancelled by suspend_read().
            const uint32_t nidx = st->alloc_req();
            if (nidx != kInvalidReq) {
                InFlightReq& nreq = st->reqs[nidx];
                nreq.slot_idx = slot_idx;
                nreq.slot_gen = gen;
                nreq.op = op;
                nreq.is_read = true;
                op->req_idx = nidx;
                if (prepare_sqe_for_op(*st, kq_fd_.load(std::memory_order_relaxed), *slot, nreq, *op)) {
                    slot->flags = static_cast<uint8_t>(slot->flags | kSlotReadRegistered | kSlotReadInKq);
                    st->publish_sq_tail();
                } else {
                    st->free_req(nidx);
                }
            }
        }
    }
    return cxx::Status::ok();
}

void Reactor::on_op_cancel_trampoline(void* ctx) noexcept {
    auto* op = static_cast<IoOpNode*>(ctx);
    uint8_t expected = static_cast<uint8_t>(IoOpState::armed);
    if (!op->state.compare_exchange_strong(
            expected, static_cast<uint8_t>(IoOpState::cancelled),
            std::memory_order_acq_rel, std::memory_order_acquire)) {
        return;
    }
    Reactor* const r = op->reactor;
    op->result_err = op->cancel_token.reason();
    op->has_error = true;
    r->enqueue_cancel(op);
}

bool Reactor::arm_op(uint32_t slot_idx, uint32_t gen, IoOpNode* op) noexcept {
    if (!valid()) {
        if (op != nullptr) {
            op->has_error = true;
            op->result_err = cxx::Error::invalid_arg;
            op->state.store(static_cast<uint8_t>(IoOpState::retired), std::memory_order_release);
        }
        return false;
    }
    auto* st = static_cast<UringState*>(backend_state_);
    FdSlot* const slot = get_slot(slot_idx, gen);
    if (slot == nullptr || op == nullptr || st == nullptr) {
        if (op != nullptr) {
            op->has_error = true;
            op->result_err = cxx::Error::invalid_arg;
            op->state.store(static_cast<uint8_t>(IoOpState::retired), std::memory_order_release);
        }
        return false;
    }
    const bool is_read = (op->kind == IoOpKind::accept ||
                          op->kind == IoOpKind::accept_uds ||
                          op->kind == IoOpKind::read ||
                          op->kind == IoOpKind::recv_from ||
                          op->kind == IoOpKind::wait_readable);
    IoOpNode** const slot_op = is_read ? &slot->read_op : &slot->write_op;
    if (*slot_op != nullptr) {
        op->has_error = true;
        op->result_err = cxx::Error::busy;
        op->state.store(static_cast<uint8_t>(IoOpState::retired), std::memory_order_release);
        return false;
    }

    // Wave 4E + v1.7.0: Multishot ACCEPT / TCP RECV / UDP RECVMSG + PBUF_RING fast path
    // (with seamless single-shot fallback).
    const bool want_mshot_accept =
        (op->kind == IoOpKind::accept) && st->caps.has_accept_multishot;
    bool want_mshot_recv = false;
    if (op->kind == IoOpKind::read &&
        (op->flags & kIoOpFlagUsePbufRing) != 0u &&
        st->caps.has_recv_multishot &&
        st->caps.has_pbuf_ring) {
        const PbufRingSlot* ps = st->find_pbuf(op->pbuf_bgid);
        // Only enable IORING_RECV_MULTISHOT (sqe->len == 0) when caller can accept a full pbuf slab.
        if (ps != nullptr && (op->buf_len == 0u || op->buf_len >= ps->buf_bytes)) {
            want_mshot_recv = true;
        }
    }
    bool want_mshot_udp_recv = false;
    if (op->kind == IoOpKind::recv_from &&
        (op->flags & kIoOpFlagUsePbufRing) != 0u &&
        st->caps.has_udp_recvmsg_multishot &&
        st->caps.has_pbuf_ring) {
        const PbufRingSlot* ps = st->find_pbuf(op->pbuf_bgid);
        constexpr uint32_t kMinUdpMshotSlabBytes =
            static_cast<uint32_t>(sizeof(SluiceIoUringRecvmsgOut) + sizeof(struct sockaddr_storage));
        if (ps != nullptr && ps->buf_bytes >= kMinUdpMshotSlabBytes) {
            want_mshot_udp_recv = true;
        }
    }

    if (want_mshot_accept || want_mshot_recv || want_mshot_udp_recv) {
        if (op->cancel_token.valid() && op->cancel_token.is_cancelled()) {
            op->has_error = true;
            op->result_err = op->cancel_token.reason();
            op->state.store(static_cast<uint8_t>(IoOpState::retired), std::memory_order_release);
            return false;
        }

        const MshotKind want_kind =
            want_mshot_accept
                ? MshotKind::accept
                : (want_mshot_udp_recv ? MshotKind::udp_recvmsg : MshotKind::recv);

        uint32_t ms_idx = kInvalidReq;
        MultishotSlot* ms = st->get_mshot_for_slot(*slot, &ms_idx);
        const bool compatible =
            (ms != nullptr) &&
            (ms->kind == want_kind) &&
            (want_kind == MshotKind::accept || ms->pbuf_bgid == op->pbuf_bgid);

        if (ms == nullptr) {
            ms_idx = st->alloc_mshot();
            if (ms_idx != kInvalidReq) {
                ms = &st->mshots[ms_idx];
                ms->kind = want_kind;
                ms->pbuf_bgid = (want_kind == MshotKind::accept) ? 0u : op->pbuf_bgid;
                ms->slot_idx = slot_idx;
                ms->slot_gen = gen;
                if (want_kind == MshotKind::udp_recvmsg) {
                    std::memset(&ms->udp_msg_tpl, 0, sizeof(ms->udp_msg_tpl));
                    ms->udp_msg_tpl.msg_namelen = sizeof(struct sockaddr_storage);
                    ms->udp_msg_tpl.msg_controllen = 0u;
                    ms->udp_msg_tpl.msg_name = nullptr;
                    ms->udp_msg_tpl.msg_iov = nullptr;
                    ms->udp_msg_tpl.msg_iovlen = 0u;
                    ms->udp_msg_tpl.msg_flags = 0;
                }
                if (st->submit_mshot_sqe(kq_fd_.load(std::memory_order_relaxed), *slot, ms_idx)) {
                    set_mshot_tag(*slot, static_cast<uint16_t>(ms_idx + 1u));
                } else {
                    st->free_mshot(ms_idx);
                    ms = nullptr;
                    ms_idx = kInvalidReq;
                }
            }
        } else if (!compatible) {
            ms = nullptr;
        }

        if (ms != nullptr) {
            // Fast inline delivery if a multishot CQE is already buffered in ms->queue!
            if (ms->q_count > 0u) {
                MshotEvent ev{};
                (void)st->pop_mshot_event(*ms, ev);
                apply_mshot_event_to_op(op, ms->kind, ev);
                slot->flags = static_cast<uint8_t>(slot->flags & ~kSlotReadSuspended);
                op->state.store(static_cast<uint8_t>(IoOpState::retired), std::memory_order_release);
                // Re-arm multishot SQE if it was cancelled due to queue backpressure and queue drained.
                if (!ms->sqe_active && !ms->need_enobufs_rearm && !ms->overflow_err &&
                    ms->q_count < (kMshotQueueCap / 2u)) {
                    (void)st->submit_mshot_sqe(kq_fd_.load(std::memory_order_relaxed), *slot, ms_idx);
                }
                return false;
            }

            // RB-2 fail-closed: once buffered queue is drained, report latched stream overflow error.
            if (ms->overflow_err) {
                op->has_error = true;
                op->result_err = cxx::Error::overloaded;
                op->result_os_err = ENOBUFS;
                op->state.store(static_cast<uint8_t>(IoOpState::retired), std::memory_order_release);
                return false;
            }

            // Ensure multishot SQE is active (unless waiting for -ENOBUFS replenish).
            if (!ms->sqe_active && !ms->need_enobufs_rearm) {
                if (!st->submit_mshot_sqe(kq_fd_.load(std::memory_order_relaxed), *slot, ms_idx)) {
                    // RB-1: Detach & free ms cleanly before falling back to single-shot.
                    set_mshot_tag(*slot, 0u);
                    st->free_mshot(ms_idx);
                    ms = nullptr;
                }
            }

            if (ms != nullptr) {
                op->reactor = this;
                op->slot_idx = slot_idx;
                op->slot_gen = gen;
                op->req_idx = kInvalidReq; // Persistent kernel SQE is owned by MultishotSlot
                op->state.store(static_cast<uint8_t>(IoOpState::armed), std::memory_order_release);
                *slot_op = op;
                reactor_add(active_ops_, uint32_t{1u});

                if (op->cancel_token.valid()) {
                    if (!op->cancel_reg.try_register(
                            op->cancel_token, &Reactor::on_op_cancel_trampoline, op)) {
                        *slot_op = nullptr;
                        reactor_sub(active_ops_, uint32_t{1u});
                        op->has_error = true;
                        op->result_err = op->cancel_token.reason();
                        op->state.store(static_cast<uint8_t>(IoOpState::retired),
                                        std::memory_order_release);
                        return false;
                    }
                }
                slot->flags = static_cast<uint8_t>((slot->flags | kSlotReadRegistered | kSlotReadInKq) &
                                                   ~kSlotReadSuspended);
                return true;
            }
        }
    }

    // RB-1: Before falling back to a single-shot read on a slot that has an active MultishotSlot
    // (e.g., short PbufReadAwaiter max_bytes < slab_bytes, regular async_read, or bgid switch),
    // NEVER allow concurrent multishot + single-shot RECV on the same TCP stream or bypass ms->queue!
    if (is_read && get_mshot_tag(*slot) != 0u) {
        uint32_t ms_idx = kInvalidReq;
        MultishotSlot* ms = st->get_mshot_for_slot(*slot, &ms_idx);
        if (ms != nullptr) {
            if (ms->q_count > 0u) {
                op->has_error = true;
                op->result_err = cxx::Error::busy;
                op->state.store(static_cast<uint8_t>(IoOpState::retired), std::memory_order_release);
                return false;
            }
            if (ms->overflow_err) {
                op->has_error = true;
                op->result_err = cxx::Error::overloaded;
                op->result_os_err = ENOBUFS;
                op->state.store(static_cast<uint8_t>(IoOpState::retired), std::memory_order_release);
                return false;
            }
            // Synchronously cancel + quiesce (!IORING_CQE_F_MORE) before switching to single-shot.
            // Keep ms->closing = false so any data CQE racing with ASYNC_CANCEL is buffered into
            // ms->queue (never silently discarded!).
            const int32_t ring_fd = kq_fd_.load(std::memory_order_relaxed);
            const uint32_t cap = slot_cap_.load(std::memory_order_relaxed);
            while (ms->in_use && ms->sqe_active && ring_fd >= 0) {
                if (!ms->cancel_submitted && ms->req_idx != kInvalidReq) {
                    if (st->submit_async_cancel(
                            ring_fd, st->reqs[ms->req_idx].user_data, ms->req_idx)) {
                        ms->cancel_submitted = true;
                    }
                }
                const int frc = st->flush_sq(
                    ring_fd, 0u,
                    (st->caps.has_single_issuer_defer || st->caps.has_coop_taskrun)
                        ? IORING_ENTER_GETEVENTS
                        : 0u);
                if (frc < 0 && frc != -EINTR && frc != -EBUSY) {
                    op->has_error = true;
                    op->result_err = detail::map_posix_errno(-frc);
                    op->result_os_err = -frc;
                    op->state.store(static_cast<uint8_t>(IoOpState::retired),
                                    std::memory_order_release);
                    return false;
                }
                uint32_t cq_head = *st->cq_khead;
                const uint32_t cq_tail = __atomic_load_n(st->cq_ktail, __ATOMIC_ACQUIRE);
                if (cq_head == cq_tail) {
                    const int wrc = st->flush_sq(ring_fd, 1u);
                    if (wrc < 0 && wrc != -EINTR && wrc != -EBUSY) {
                        op->has_error = true;
                        op->result_err = detail::map_posix_errno(-wrc);
                        op->result_os_err = -wrc;
                        op->state.store(static_cast<uint8_t>(IoOpState::retired),
                                        std::memory_order_release);
                        return false;
                    }
                    continue;
                }
                const uint32_t mask = *st->cq_kring_mask;
                while (cq_head != cq_tail) {
                    const struct io_uring_cqe cqe = st->cqes[cq_head & mask];
                    ++cq_head;
                    __atomic_store_n(st->cq_khead, cq_head, __ATOMIC_RELEASE);
                    process_single_cqe(
                        *this, *st, slots_, cap,
                        active_ops_, ops_cancelled_, wake_events_received_, stale_event_drops_, cqe);
                }
            }
            if (ms->q_count > 0u) {
                // Data arrived racing with ASYNC_CANCEL: keep ms attached so caller drains it first.
                op->has_error = true;
                op->result_err = cxx::Error::busy;
                op->state.store(static_cast<uint8_t>(IoOpState::retired), std::memory_order_release);
                return false;
            }
            if (ms->overflow_err) {
                op->has_error = true;
                op->result_err = cxx::Error::overloaded;
                op->result_os_err = ENOBUFS;
                op->state.store(static_cast<uint8_t>(IoOpState::retired), std::memory_order_release);
                return false;
            }
            if (ms->in_use && !ms->sqe_active) {
                set_mshot_tag(*slot, 0u);
                st->free_mshot(ms_idx);
            }
        }
    }

    const uint32_t req_idx = st->alloc_req();
    if (req_idx == kInvalidReq) {
        op->has_error = true;
        op->result_err = cxx::Error::no_mem;
        op->state.store(static_cast<uint8_t>(IoOpState::retired), std::memory_order_release);
        return false;
    }

    InFlightReq& req = st->reqs[req_idx];
    req.slot_idx = slot_idx;
    req.slot_gen = gen;
    req.op = op;
    req.is_read = is_read;
    op->req_idx = req_idx;

    // Validate & allocate unsubmitted tip SQE BEFORE registering cancel_reg so a failed
    // arm_op() can NEVER leave `op` pushed onto `cancel_head_`.
    if (!prepare_sqe_for_op(*st, kq_fd_.load(std::memory_order_relaxed), *slot, req, *op)) {
        st->free_req(req_idx);
        op->has_error = true;
        op->result_err = cxx::Error::invalid_arg;
        op->state.store(static_cast<uint8_t>(IoOpState::retired), std::memory_order_release);
        return false;
    }

    op->reactor = this;
    op->slot_idx = slot_idx;
    op->slot_gen = gen;
    op->state.store(static_cast<uint8_t>(IoOpState::armed), std::memory_order_release);
    *slot_op = op;
    reactor_add(active_ops_, uint32_t{1u});

    if (op->cancel_token.valid()) {
        if (!op->cancel_reg.try_register(
                op->cancel_token, &Reactor::on_op_cancel_trampoline, op)) {
            // Token was pre-cancelled (`on_op_cancel_trampoline` did NOT fire).
            // Roll back the unsubmitted tip SQE (`publish_sq_tail()` has not been called yet).
            if (req.used_send_zc && st->zc_stats.send_zc_ops > 0u) {
                --st->zc_stats.send_zc_ops;
            }
            if (req.used_fixed_buf && !req.used_send_zc && st->zc_stats.read_fixed_ops > 0u) {
                --st->zc_stats.read_fixed_ops;
            }
            --st->sq_pending_tail;
            --st->sq_unsubmitted;
            *slot_op = nullptr;
            st->free_req(req_idx);
            reactor_sub(active_ops_, uint32_t{1u});
            op->has_error = true;
            op->result_err = op->cancel_token.reason();
            op->state.store(static_cast<uint8_t>(IoOpState::retired), std::memory_order_release);
            return false;
        }
    }

    if (is_read) {
        slot->flags = static_cast<uint8_t>((slot->flags | kSlotReadRegistered | kSlotReadInKq) &
                                           ~kSlotReadSuspended);
    } else {
        slot->flags = static_cast<uint8_t>(slot->flags | kSlotWriteRegistered | kSlotWriteInKq);
    }
    st->publish_sq_tail();
    return true;
}

bool Reactor::arm_futex_wait(IoOpNode* op) noexcept {
    if (op == nullptr) {
        return false;
    }
    if (!valid()) {
        op->has_error = true;
        op->result_err = cxx::Error::invalid_arg;
        op->state.store(static_cast<uint8_t>(IoOpState::retired), std::memory_order_release);
        return false;
    }
    if (is_fork_poisoned()) {
        op->has_error = true;
        op->result_err = cxx::Error::fork_poisoned;
        op->state.store(static_cast<uint8_t>(IoOpState::retired), std::memory_order_release);
        return false;
    }
    auto* st = static_cast<UringState*>(backend_state_);
    // CRITICAL: NEVER allow FUTEX2_PRIVATE (0x80) for cross-process shared-memory futexes!
    if (st == nullptr ||
        !st->caps.has_futex_wait ||
        op->kind != IoOpKind::futex_wait ||
        op->buf_ptr == nullptr ||
        (op->flags & FUTEX2_PRIVATE) != 0u) {
        op->has_error = true;
        op->result_err = cxx::Error::invalid_arg;
        op->state.store(static_cast<uint8_t>(IoOpState::retired), std::memory_order_release);
        return false;
    }

    const uint32_t req_idx = st->alloc_req();
    if (req_idx == kInvalidReq) {
        op->has_error = true;
        op->result_err = cxx::Error::no_mem;
        op->state.store(static_cast<uint8_t>(IoOpState::retired), std::memory_order_release);
        return false;
    }

    InFlightReq& req = st->reqs[req_idx];
    req.slot_idx = kInvalidSlot;
    req.slot_gen = 0u;
    req.op = op;
    req.is_read = false;
    op->req_idx = req_idx;

    const int32_t ring_fd = kq_fd_.load(std::memory_order_relaxed);
    struct io_uring_sqe* sqe = st->get_sqe();
    if (sqe == nullptr) {
        (void)st->flush_sq(ring_fd);
        sqe = st->get_sqe();
        if (sqe == nullptr) {
            st->free_req(req_idx);
            op->req_idx = kInvalidSlot;
            op->has_error = true;
            op->result_err = cxx::Error::busy;
            op->state.store(static_cast<uint8_t>(IoOpState::retired), std::memory_order_release);
            return false;
        }
    }

    sqe->opcode = static_cast<uint8_t>(IORING_OP_FUTEX_WAIT);
    sqe->flags = 0u; // Strictly no IOSQE_FIXED_FILE
    sqe->fd = static_cast<int32_t>(FUTEX2_SIZE_U32); // 0x02, strictly non-private!
    sqe->addr = reinterpret_cast<uint64_t>(op->buf_ptr);
    sqe->addr2 = static_cast<uint64_t>(static_cast<uint32_t>(op->buf_len));
    sqe->addr3 = static_cast<uint64_t>(FUTEX_BITSET_MATCH_ANY);
    sqe->user_data = req.user_data;

    op->reactor = this;
    op->slot_idx = kInvalidSlot;
    op->slot_gen = 0u;
    op->state.store(static_cast<uint8_t>(IoOpState::armed), std::memory_order_release);
    reactor_add(active_ops_, uint32_t{1u});

    if (op->cancel_token.valid()) {
        if (!op->cancel_reg.try_register(
                op->cancel_token, &Reactor::on_op_cancel_trampoline, op)) {
            --st->sq_pending_tail;
            --st->sq_unsubmitted;
            st->free_req(req_idx);
            op->req_idx = kInvalidSlot;
            reactor_sub(active_ops_, uint32_t{1u});
            op->has_error = true;
            op->result_err = op->cancel_token.reason();
            op->state.store(static_cast<uint8_t>(IoOpState::retired), std::memory_order_release);
            return false;
        }
    }

    st->publish_sq_tail();
    return true;
}

void Reactor::enqueue_local_ready(IoOpNode* op) noexcept {
    op->next_local = nullptr;
    if (local_ready_tail_ != nullptr) {
        local_ready_tail_->next_local = op;
    } else {
        local_ready_head_ = op;
    }
    local_ready_tail_ = op;
}

std::size_t Reactor::drain_local_ready_queue() noexcept {
    std::size_t count = 0u;
    while (local_ready_head_ != nullptr) {
        IoOpNode* const op = local_ready_head_;
        local_ready_head_ = op->next_local;
        if (local_ready_head_ == nullptr) {
            local_ready_tail_ = nullptr;
        }
        op->next_local = nullptr;
        ++count;
        op->dispatch_completion();
    }
    return count;
}

std::size_t Reactor::drain_cancel_queue() noexcept {
    IoOpNode* list = cancel_head_.exchange(nullptr, std::memory_order_seq_cst);
    if (list == nullptr) {
        return 0u;
    }
    IoOpNode* rev = nullptr;
    while (list != nullptr) {
        IoOpNode* const next = list->next_cancel;
        list->next_cancel = rev;
        rev = list;
        list = next;
    }

    auto* st = static_cast<UringState*>(backend_state_);
    const int32_t ring_fd = kq_fd_.load(std::memory_order_relaxed);
    const uint32_t cap = slot_cap_.load(std::memory_order_relaxed);
    std::size_t count = 0u;
    bool submitted_cancel = false;
    if (st != nullptr && st->pending_cancel_retries > 0u) {
        if (st->retry_pending_cancels(ring_fd)) {
            submitted_cancel = true;
        }
    }

    while (rev != nullptr) {
        IoOpNode* const op = rev;
        rev = op->next_cancel;
        op->next_cancel = nullptr;

        if (st != nullptr) {
            const uint32_t req_idx = st->find_req_for_op(op);
            if (req_idx != kInvalidReq) {
                InFlightReq& req = st->reqs[req_idx];
                req.cancel_unlinked = true;
                if (req.cqe_done) {
                    // Kernel terminal CQE already arrived earlier while waiting for cancel_head_ unlink!
                    op->cancel_reg.unregister();
                    if (!req.primary_has_err &&
                        (req.primary_bytes > 0u || req.primary_accepted_fd >= 0)) {
                        op->has_error = false;
                        op->result_bytes = req.primary_bytes;
                        op->accepted_fd = req.primary_accepted_fd;
                        op->result_flags = req.primary_flags;
                        op->result_buf_id = req.primary_bid;
                        op->io_transferred_before_cancel = true;
                    } else if ((req.primary_flags & kIoResultFlagBufSelected) != 0u) {
                        st->replenish_orphan_pbuf(req.pbuf_bgid, req.primary_bid);
                    }
                    op->state.store(static_cast<uint8_t>(IoOpState::retired),
                                    std::memory_order_release);
                    reactor_sub(active_ops_, uint32_t{1u});
                    reactor_add(ops_cancelled_, uint64_t{1u});
                    st->free_req(req_idx);
                    ++count;
                    op->dispatch_completion();
                    continue;
                }

                // Kernel SQE (or SEND_ZC NOTIF) is still in flight: submit ASYNC_CANCEL;
                // process_single_cqe() will observe `req.cancel_unlinked == true` and retire `op`.
                if (!req.cancel_submitted && !req.primary_done) {
                    if (st->submit_async_cancel(ring_fd, req.user_data, req_idx)) {
                        req.cancel_submitted = true;
                        submitted_cancel = true;
                    } else {
                        st->push_cancel_retry(req_idx);
                    }
                }
                ++count;
                continue;
            }
        }

        const uint8_t cur_state = op->state.load(std::memory_order_acquire);
        if (cur_state != static_cast<uint8_t>(IoOpState::cancelled)) {
            continue;
        }

        // No in-flight kernel SQE exists for `op`: unlink and retire immediately.
        if (slots_ != nullptr && op->slot_idx < cap) {
            FdSlot& slot = slots_[op->slot_idx];
            if ((slot.flags & kSlotInUse) != 0u && slot.generation == op->slot_gen) {
                if (slot.read_op == op) {
                    slot.read_op = nullptr;
                    slot.flags = static_cast<uint8_t>(slot.flags & ~kSlotReadInKq);
                } else if (slot.write_op == op) {
                    slot.write_op = nullptr;
                    slot.flags = static_cast<uint8_t>(slot.flags & ~kSlotWriteInKq);
                }
            }
        }

        op->cancel_reg.unregister();
        if (op->io_transferred_before_cancel) {
            op->has_error = false;
        }
        op->state.store(static_cast<uint8_t>(IoOpState::retired), std::memory_order_release);
        reactor_sub(active_ops_, uint32_t{1u});
        reactor_add(ops_cancelled_, uint64_t{1u});
        ++count;
        op->dispatch_completion();
    }

    if (submitted_cancel && st != nullptr) {
        (void)st->flush_sq(ring_fd);
    }
    return count;
}

std::size_t Reactor::drain_resume_queue() noexcept {
    NetResumeNode* list = resume_head_.exchange(nullptr, std::memory_order_seq_cst);
    if (list == nullptr) {
        return 0u;
    }
    NetResumeNode* rev = nullptr;
    while (list != nullptr) {
        NetResumeNode* const next = list->next;
        list->next = rev;
        rev = list;
        list = next;
    }
    std::size_t count = 0u;
    while (rev != nullptr) {
        NetResumeNode* const node = rev;
        rev = node->next;
        node->next = nullptr;
        const std::coroutine_handle<> h = node->coro;
        node->coro = {};
        if (h) {
            ++count;
            reactor_add(resume_nodes_drained_, uint64_t{1u});
            h.resume();
        }
    }
    return count;
}

cxx::Expected<std::size_t, cxx::Error> Reactor::wait_and_dispatch(int64_t timeout_ms) noexcept {
    auto* st = static_cast<UringState*>(backend_state_);
    if (!valid() || st == nullptr) {
        return cxx::Error::invalid_arg;
    }
    if (is_fork_poisoned()) {
        return cxx::Error::fork_poisoned;
    }

    const int32_t ring_fd = kq_fd_.load(std::memory_order_relaxed);
    const int32_t wake_fd = wake_efd_.load(std::memory_order_relaxed);
    const uint32_t cap = slot_cap_.load(std::memory_order_relaxed);

    if (st->ring_needs_enable) {
        const int erc = st->ensure_ring_enabled(ring_fd);
        if (erc < 0) {
            return detail::map_posix_errno(-erc);
        }
    }
    st->try_register_ring_fd(ring_fd);

    if (st->msg_ring_fallback_requested.load(std::memory_order_acquire)) {
        st->atomic_msg_ring_wake.store(false, std::memory_order_seq_cst);
        st->caps.has_msg_ring_wake = false;
        st->msg_ring_fallback_requested.store(false, std::memory_order_relaxed);
    }

    if (st->pre_enable_wake_seen) {
        st->pre_enable_wake_seen = false;
        reactor_add(wake_events_received_, uint64_t{1u});
        timeout_ms = 0;
    }

    if (st->pending_cancel_retries > 0u) {
        (void)st->retry_pending_cancels(ring_fd);
    }
    if (st->pending_enobufs_rearms > 0u) {
        st->rearm_enobufs_mshots_for_bgid(ring_fd, slots_, cap, 0xFFFFu);
    }

    // Ensure eventfd wake poll is armed before potentially blocking (only when msg_ring is inactive).
    if (!st->caps.has_msg_ring_wake) {
        st->arm_wake_poll(wake_fd);
    }

    if (st->needs_taskrun_enter()) {
        const int frc = st->flush_sq(ring_fd, 0u, IORING_ENTER_GETEVENTS);
        if (frc < 0 && frc != -EINTR) {
            return detail::map_posix_errno(-frc);
        }
    }

    const uint32_t cq_head_pre = *st->cq_khead;
    const uint32_t cq_tail_pre = __atomic_load_n(st->cq_ktail, __ATOMIC_ACQUIRE);

    if (cq_head_pre == cq_tail_pre && timeout_ms != 0) {
        if (timeout_ms < 0) {
            const int rc = st->flush_sq(ring_fd, 1u);
            if (rc < 0 && rc != -EINTR) {
                return detail::map_posix_errno(-rc);
            }
        } else if (st->has_ext_arg) {
            constexpr uint64_t kMaxExtMs =
                static_cast<uint64_t>(std::numeric_limits<int>::max());
            const uint64_t req_ms = static_cast<uint64_t>(timeout_ms);
            const uint64_t clamped_ms = (req_ms > kMaxExtMs) ? kMaxExtMs : req_ms;
            const int rc = st->flush_sq_timed(ring_fd, clamped_ms);
            if (rc < 0 && rc != -EINTR && rc != -ETIME) {
                return detail::map_posix_errno(-rc);
            }
        } else {
            // Bounded wait fallback using poll() on ring_fd for older kernels without IORING_FEAT_EXT_ARG.
            const uint32_t enter_flags = st->needs_taskrun_enter() ? IORING_ENTER_GETEVENTS : 0u;
            const int frc = st->flush_sq(ring_fd, 0u, enter_flags);
            if (frc < 0 && frc != -EINTR) {
                return detail::map_posix_errno(-frc);
            }
            const uint32_t cq_tail_after = __atomic_load_n(st->cq_ktail, __ATOMIC_ACQUIRE);
            if (*st->cq_khead == cq_tail_after) {
                constexpr uint64_t kNsPerMs = 1000000ULL;
                constexpr uint64_t kMaxPollMs =
                    static_cast<uint64_t>(std::numeric_limits<int>::max());
                constexpr uint64_t kMaxDeltaMs = std::numeric_limits<uint64_t>::max() / kNsPerMs;
                constexpr uint64_t kClampMs = (kMaxPollMs < kMaxDeltaMs) ? kMaxPollMs : kMaxDeltaMs;
                const uint64_t req_ms = static_cast<uint64_t>(timeout_ms);
                const uint64_t clamped_ms = (req_ms > kClampMs) ? kClampMs : req_ms;
                const uint64_t now0 = slc_monotonic_now_ns();
                const uint64_t delta_ns = clamped_ms * kNsPerMs;
                const uint64_t deadline_ns =
                    (std::numeric_limits<uint64_t>::max() - now0 < delta_ns)
                        ? std::numeric_limits<uint64_t>::max()
                        : (now0 + delta_ns);
                struct pollfd pfd{};
                pfd.fd = ring_fd;
                pfd.events = POLLIN;
                for (;;) {
                    const uint64_t cur = slc_monotonic_now_ns();
                    const uint64_t rem_ns = (cur >= deadline_ns) ? 0u : (deadline_ns - cur);
                    const uint64_t rem_ms_u64 =
                        (rem_ns == 0u) ? 0u : (((rem_ns - 1u) / kNsPerMs) + 1u);
                    const int rem_ms = (rem_ms_u64 > kMaxPollMs)
                        ? std::numeric_limits<int>::max()
                        : static_cast<int>(rem_ms_u64);
                    const int prc = ::poll(&pfd, 1, rem_ms);
                    if (prc >= 0) {
                        break;
                    }
                    if (errno != EINTR) {
                        break;
                    }
                    if (slc_monotonic_now_ns() >= deadline_ns) {
                        break;
                    }
                }
                if (st->needs_taskrun_enter()) {
                    const int ofrc = st->flush_sq(ring_fd, 0u, IORING_ENTER_GETEVENTS);
                    if (ofrc < 0 && ofrc != -EINTR) {
                        return detail::map_posix_errno(-ofrc);
                    }
                }
            }
        }
    } else {
        const uint32_t enter_flags =
            (st->needs_taskrun_enter() ||
             ((st->caps.has_single_issuer_defer || st->caps.has_coop_taskrun) && st->sq_unsubmitted > 0u))
                ? IORING_ENTER_GETEVENTS
                : 0u;
        const int frc = st->flush_sq(ring_fd, 0u, enter_flags);
        if (frc < 0 && frc != -EINTR) {
            return detail::map_posix_errno(-frc);
        }
    }

    reactor_add(kevent_polls_, uint64_t{1u});

    std::size_t dispatched = 0u;
    const uint32_t mask = *st->cq_kring_mask;
    uint32_t cq_head = *st->cq_khead;
    const uint32_t cq_tail = __atomic_load_n(st->cq_ktail, __ATOMIC_ACQUIRE);

    while (cq_head != cq_tail && dispatched < kPollEventBatchSize) {
        const struct io_uring_cqe cqe = st->cqes[cq_head & mask];
        // RB-2: Leave RECV_MULTISHOT CQE in kernel CQ ring if its per-slot queue is full and
        // coroutines are ready to drain ms.queue in poll_once() Step 5; if nothing is ready to
        // drain, fall through to fail-closed overflow_err latching to prevent CQ head-of-line stall.
        if ((dispatched > 0u || has_local_ready()) &&
            should_defer_mshot_cqe(*st, slots_, cap, cqe)) {
            break;
        }
        ++cq_head;
        __atomic_store_n(st->cq_khead, cq_head, __ATOMIC_RELEASE);
        process_single_cqe(
            *this, *st, slots_, cap,
            active_ops_, ops_cancelled_, wake_events_received_, stale_event_drops_, cqe);
        ++dispatched;
    }

    if (dispatched > 0u) {
        reactor_add(kevent_events_dispatched_, static_cast<uint64_t>(dispatched));
    }
    return dispatched;
}

void Reactor::recycle_deferred_slots() noexcept {
    while (deferred_free_head_ != kInvalidSlot) {
        const uint32_t idx = deferred_free_head_;
        deferred_free_head_ = slots_[idx].next_free;
        slots_[idx].next_free = free_head_;
        free_head_ = idx;
    }
}

void Reactor::spin_drain_external_refs() noexcept {
    while (inflight_external_refs_.load(std::memory_order_acquire) != 0u) {
        (void)drain_resume_queue();
        cxx::coro::detail::cpu_relax();
    }
    (void)drain_resume_queue();
}

void Reactor::finalize_close_kq() noexcept {
    closing_.store(true, std::memory_order_release);
    closed_.store(true, std::memory_order_seq_cst);
    // Drain all concurrent cross-thread notify_wake() / try_stats() calls before closing fds.
    while (inflight_api_refs_.load(std::memory_order_seq_cst) != 0u) {
        cxx::coro::detail::cpu_relax();
    }
    const int32_t ring_fd = kq_fd_.exchange(-1, std::memory_order_acq_rel);
    const int32_t efd = wake_efd_.exchange(-1, std::memory_order_acq_rel);
    auto* st = static_cast<UringState*>(backend_state_);
    if (st != nullptr) {
        st->unregister_ring_fd(ring_fd);
        if (st->caps.has_fixed_files && ring_fd >= 0) {
            (void)sys_io_uring_register(ring_fd, IORING_UNREGISTER_FILES, nullptr, 0u);
        }
        if (st->caps.has_fixed_buffers && ring_fd >= 0) {
            (void)sys_io_uring_register(ring_fd, IORING_UNREGISTER_BUFFERS, nullptr, 0u);
            st->caps.has_fixed_buffers = false;
            st->caps.fixed_buffer_capacity = 0u;
        }
        st->free_pbuf_rings(ring_fd, /*unregister_kernel=*/true);
        delete[] st->fixed_bufs;
        st->fixed_bufs = nullptr;
        st->fixed_buf_count = 0u;
        delete[] st->mshots;
        st->mshots = nullptr;
        st->mshot_cap = 0u;
        delete[] st->reqs;
        st->reqs = nullptr;
        st->req_cap = 0u;
        st->unmap_rings();
        delete st;
        backend_state_ = nullptr;
    }
    if (efd >= 0) {
        (void)::close(efd);
    }
    if (ring_fd >= 0) {
        (void)::close(ring_fd);
    }
    changelist_len_ = 0u;
    release_slot_storage();
}

void Reactor::mark_fork_closed() noexcept {
    closing_.store(true, std::memory_order_release);
    closed_.store(true, std::memory_order_seq_cst);
    auto* st = static_cast<UringState*>(backend_state_);
    if (st != nullptr) {
        // MADV_DONTFORK keeps ring pages out of child; never close inherited descriptors.
        st->free_pbuf_rings(-1, /*unregister_kernel=*/false);
        delete[] st->fixed_bufs;
        st->fixed_bufs = nullptr;
        st->fixed_buf_count = 0u;
        delete[] st->mshots;
        st->mshots = nullptr;
        st->mshot_cap = 0u;
        delete[] st->reqs;
        st->reqs = nullptr;
        st->req_cap = 0u;
        st->sq_ring_ptr = nullptr;
        st->cq_ring_ptr = nullptr;
        st->sqes = nullptr;
        delete st;
        backend_state_ = nullptr;
    }
    wake_efd_.store(-1, std::memory_order_relaxed);
    kq_fd_.store(-1, std::memory_order_relaxed);
    changelist_len_ = 0u;
    active_fds_.store(0u, std::memory_order_relaxed);
    active_ops_.store(0u, std::memory_order_relaxed);
    release_slot_storage();
}

void Reactor::release_slot_storage() noexcept {
    if (owns_slots_ && slots_ != nullptr) {
        delete[] slots_;
    }
    slots_ = nullptr;
    slot_cap_.store(0u, std::memory_order_relaxed);
    owns_slots_ = false;
    free_head_ = kInvalidSlot;
    deferred_free_head_ = kInvalidSlot;
}

} // namespace net
} // namespace sluice
