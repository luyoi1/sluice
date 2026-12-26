#ifndef SLUICE_NET_IO_OP_HPP
#define SLUICE_NET_IO_OP_HPP

#include <sluice/cxx/coro.hpp>
#include <sluice/net/config.hpp>

#include <atomic>
#include <coroutine>
#include <cstddef>
#include <cstdint>
#include <type_traits>

namespace sluice {
namespace net {

class Reactor;
using KqueueReactor = Reactor;

template <typename T>
struct IsNetIoAwaiterImpl : std::false_type {};

template <typename T>
concept IsNetIoAwaiter = IsNetIoAwaiterImpl<std::remove_cvref_t<T>>::value;

enum class IoOpKind : uint8_t {
    none          = 0u,
    accept        = 1u,
    connect       = 2u,
    read          = 3u,
    write         = 4u,
    wait_readable = 5u,
    wait_writable = 6u,
    accept_uds    = 7u,  // Read-side: AF_UNIX accept_uds_nonblock
    recv_from     = 8u,  // Read-side: UDP recvfrom_nonblock (via recvmsg)
    send_to       = 9u,  // Write-side: UDP sendto_nonblock / WSASendTo
    writev        = 10u, // Write-side: scatter-gather writev / overlapped WSASend (Win32)
    connect_uds   = 11u, // Write-side: AF_UNIX ConnectEx (Win32 IOCP proactor)
    futex_wait    = 12u, // Linux 6.7+ IORING_OP_FUTEX_WAIT (slot-less cross-process futex)
};

inline constexpr uint16_t kIoResultFlagTruncated   = 1u << 0; // MSG_TRUNC on recv_from
inline constexpr uint16_t kIoResultFlagBufSelected = 1u << 1; // IORING_CQE_F_BUFFER selected bid

inline constexpr uint16_t kIoOpFlagUsePbufRing = 1u << 1; // Opt-in IOSQE_BUFFER_SELECT on read
inline constexpr uint16_t kIoOpFlagSendZc      = 1u << 2; // Opt-in IORING_OP_SEND_ZC on write
inline constexpr uint16_t kIoOpFlagFixedBuf    = 1u << 3; // Opt-in IORING_RECVSEND_FIXED_BUF (pbuf_bgid = buf_index)

inline constexpr uint32_t kFutex2SizeU32       = 0x02u;       // Cross-process 32-bit futex (NEVER set FUTEX2_PRIVATE!)
inline constexpr uint32_t kFutexBitsetMatchAny = 0xFFFFFFFFu; // Match any futex wake bitset

enum class IoOpState : uint8_t {
    idle      = 0u, // Constructed or reset; not linked anywhere; safe to arm or destroy
    armed     = 1u, // Linked in FdSlot; awaiting kevent readiness or cross-thread cancel
    completed = 2u, // Reactor won CAS(armed -> completed); reactor owns unlink + unregister + resume
    cancelled = 3u, // Canceller won CAS(armed -> cancelled); pushed onto cancel_head_ for reactor
    retired   = 4u, // Unlinked from FdSlot, cancel_reg unregistered, result stored; safe to destroy
};

struct NetResumeNode {
    std::coroutine_handle<> coro{};
    NetResumeNode*          next = nullptr;
};

struct IoOpNode {
    using CompleteFn = void (*)(IoOpNode* op, void* ctx) noexcept;

    std::atomic<uint8_t>          state{static_cast<uint8_t>(IoOpState::idle)};
    IoOpKind                      kind = IoOpKind::none;
    uint16_t                      flags = 0u;
    uint32_t                      slot_idx = kInvalidSlot;
    uint32_t                      slot_gen = 0u;
    int32_t                       result_os_err = 0;
    Reactor*                      reactor = nullptr;
    std::coroutine_handle<>       coro{};
    CompleteFn                    complete_fn = nullptr; // N-2: optional hook for NetOpTimeoutAwaiter
    void*                         complete_ctx = nullptr;
    IoOpNode*                     next_cancel = nullptr; // MPSC cancel_head_ intrusive link
    IoOpNode*                     next_local = nullptr;  // Reactor-local ready queue link
    void*                         buf_ptr = nullptr;     // Read/write buffer (or Endpoint* for accept)
    std::size_t                   buf_len = 0u;
    void*                         addr_ptr = nullptr;    // SocketAddr* (recv_from/send_to) or UnixAddress* (accept_uds)
    uint16_t                      result_flags = 0u;   // kIoResultFlagTruncated etc.
    uint16_t                      pbuf_bgid = 0u;      // Provided buffer group ID when kIoOpFlagUsePbufRing is set
    uint16_t                      result_buf_id = 0u;  // Selected buffer ID when kIoResultFlagBufSelected is set
    bool                          has_error = false;
    bool                          io_transferred_before_cancel = false;
    std::size_t                   result_bytes = 0u;
    std::size_t                   result_payload_offset = 0u;
    NativeSocket                  accepted_fd = kInvalidSocket;
    cxx::Error                    result_err = cxx::Error::internal;
    uint32_t                      req_idx = kInvalidSlot; // Packed alongside result_err (0B growth on POSIX64 & Win64)
    cxx::coro::CancelToken        cancel_token{};
    cxx::coro::CancelCallbackNode cancel_reg{};

    IoOpNode() noexcept = default;
    IoOpNode(const IoOpNode&) = delete;
    IoOpNode& operator=(const IoOpNode&) = delete;
    IoOpNode(IoOpNode&&) = delete;
    IoOpNode& operator=(IoOpNode&&) = delete;

    ~IoOpNode() noexcept {
        const uint8_t s = state.load(std::memory_order_acquire);
        if (s != static_cast<uint8_t>(IoOpState::idle) &&
            s != static_cast<uint8_t>(IoOpState::retired)) {
            cxx::detail::fatal_dtor_error("IoOpNode", cxx::Error::busy);
        }
    }

    void reset_for_arm() noexcept {
        state.store(static_cast<uint8_t>(IoOpState::idle), std::memory_order_relaxed);
        slot_idx = kInvalidSlot;
        slot_gen = 0u;
        req_idx = kInvalidSlot;
        result_os_err = 0;
        next_cancel = nullptr;
        next_local = nullptr;
        result_flags = 0u;
        result_buf_id = 0u;
        result_bytes = 0u;
        result_payload_offset = 0u;
        accepted_fd = kInvalidSocket;
        result_err = cxx::Error::internal;
        has_error = false;
        io_transferred_before_cancel = false;
    }

    void dispatch_completion() noexcept {
        if (complete_fn != nullptr) {
            const CompleteFn fn = complete_fn;
            void* const ctx = complete_ctx;
            fn(this, ctx);
        } else if (coro) {
            coro.resume();
        }
    }
};

static_assert(alignof(IoOpNode) <= cxx::coro::kMaxFrameAlignment,
              "IoOpNode alignment must not exceed kMaxFrameAlignment (64B)");

inline constexpr uint8_t kSlotInUse           = 1u << 0;
inline constexpr uint8_t kSlotReadInKq        = 1u << 1;
inline constexpr uint8_t kSlotWriteInKq       = 1u << 2;
inline constexpr uint8_t kSlotReadSuspended   = 1u << 3;
inline constexpr uint8_t kSlotReadRegistered  = 1u << 4;
inline constexpr uint8_t kSlotWriteRegistered = 1u << 5;
inline constexpr uint8_t kSlotIsListener      = 1u << 6;
inline constexpr uint8_t kSlotIsUdp           = 1u << 7;

#if defined(_WIN32)
struct FdSlot {
    NativeSocket fd = kInvalidSocket;      // 8B on Win64 (off 0)
    uint32_t     generation = 1u;          // 4B (off 8)
    uint8_t      flags = 0u;               // 1B (off 12)
    uint8_t      addr_family = 0u;         // 1B (off 13): 4=IPv4, 6=IPv6, 1=AF_UNIX
    uint8_t      reserved[2]{};            // 2B (off 14..15)
    IoOpNode*    read_op = nullptr;        // 8B (off 16)
    IoOpNode*    write_op = nullptr;       // 8B (off 24)
    uint32_t     next_free = kInvalidSlot; // 4B (off 32)
    uint32_t     backend_aux = 0u;         // 4B (off 36): backend-private metadata
};

static_assert(sizeof(FdSlot) <= 48u && alignof(FdSlot) <= 8u,
              "FdSlot must remain compact");
#else
struct FdSlot {
    int32_t   fd = -1;
    uint32_t  generation = 1u;
    IoOpNode* read_op = nullptr;
    IoOpNode* write_op = nullptr;
    uint8_t   flags = 0u;
    uint8_t   reserved[3]{};
    uint32_t  next_free = kInvalidSlot;
};

static_assert(sizeof(FdSlot) == 32u && alignof(FdSlot) == 8u,
              "FdSlot must remain 32B / align 8B");
#endif

inline constexpr uint8_t kChangeFilterRead  = 1u;
inline constexpr uint8_t kChangeFilterWrite = 2u;

inline constexpr uint8_t kChangeAddEnableDispatch = 1u;
inline constexpr uint8_t kChangeEnableDispatch    = 2u;
inline constexpr uint8_t kChangeDisable           = 3u;
inline constexpr uint8_t kChangeAddClear          = 4u; // EV_ADD | EV_ENABLE | EV_CLEAR
inline constexpr uint8_t kChangeDelete            = 5u; // EV_DELETE

// Persistent kqueue EV_CLEAR edge-cache bits stored in POSIX FdSlot::reserved[0].
inline constexpr uint8_t kKqEdgeReadReady  = 1u << 0;
inline constexpr uint8_t kKqEdgeWriteReady = 1u << 1;
inline constexpr uint8_t kKqEdgeReadEof    = 1u << 2;
inline constexpr uint8_t kKqEdgeWriteEof   = 1u << 3;

struct PendingChange {
    int32_t  fd = -1;
    uint8_t  filter = 0u;
    uint8_t  action = 0u;
    uint16_t pad = 0u;
    uint64_t udata = 0u;
};

static_assert(sizeof(PendingChange) == 16u, "PendingChange must remain 16B");

[[nodiscard]] constexpr uint64_t encode_slot_udata(uint32_t gen, uint32_t slot_idx) noexcept {
    return (static_cast<uint64_t>(gen) << 32u) | static_cast<uint64_t>(slot_idx);
}

[[nodiscard]] constexpr uint32_t decode_udata_gen(uint64_t udata) noexcept {
    return static_cast<uint32_t>(udata >> 32u);
}

[[nodiscard]] constexpr uint32_t decode_udata_slot(uint64_t udata) noexcept {
    return static_cast<uint32_t>(udata & 0xFFFFFFFFu);
}

} // namespace net
} // namespace sluice

#endif // SLUICE_NET_IO_OP_HPP
