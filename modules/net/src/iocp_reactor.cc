#include "net_internal.h"
#include <sluice/net/reactor.hpp>

#include <climits>
#include <cstddef>
#include <cstdint>
#include <cstring>
#include <limits>
#include <new>

namespace sluice {
namespace net {
namespace detail {

namespace {

constexpr ULONG_PTR   kWakeCompletionKey = static_cast<ULONG_PTR>(0xFFFFFFFFFFFFFFFFULL);
constexpr std::size_t kMaxWin32IoChunk   = 0x40000000u; // 1 GiB (fits int/ULONG cleanly)
constexpr DWORD       kAddrSlotLen       = static_cast<DWORD>(sizeof(struct sockaddr_storage) + 16u);
constexpr uint8_t     kInflightReadBit    = 1u << 0;
constexpr uint8_t     kInflightWriteBit   = 1u << 1;
constexpr uint16_t    kMaxIocpAcceptDepth = 16u;

enum class IocpDir : uint8_t { read = 0u, write = 1u, pre_accept = 2u };

struct IocpOpContext {
    OVERLAPPED ov{};                         // MUST stay at offset 0 for OVERLAPPED* -> IocpOpContext* cast.
    uint32_t   slot_idx = kInvalidSlot;
    uint32_t   op_gen = 0u;
    IocpDir    dir = IocpDir::read;
    bool       kernel_inflight = false;
    bool       cancel_issued = false;
    bool       cancel_dequeued = false;
    bool       close_requested = false;
    bool       suspended_pause = false;
    bool       kernel_done = false;
    uint32_t   completed_bytes = 0u;
    int32_t    completed_wsa_err = 0;
    uint16_t   completed_flags = 0u;
    IoOpNode*  op = nullptr;
    SOCKET     accept_sock = INVALID_SOCKET;
    DWORD      wsa_flags = 0u;
    INT        peer_addr_len = 0;
    char       dummy_byte = 0;
    union {
        alignas(8) uint8_t      accept_buf[2u * (sizeof(struct sockaddr_storage) + 16u)];
        struct sockaddr_storage peer_ss;
        WSABUF                  wsabufs[kMaxIoVecs];
    } aux{};
};

static_assert(offsetof(IocpOpContext, ov) == 0u, "OVERLAPPED must be at offset 0 of IocpOpContext");

struct IocpAcceptPool {
    uint16_t      depth = 0u;
    uint16_t      inflight_count = 0u;
    uint16_t      ready_head = 0u;
    uint16_t      ready_tail = 0u;
    uint16_t      ready_count = 0u;
    uint16_t      ready_queue[kMaxIocpAcceptDepth]{};
    IocpOpContext slots[kMaxIocpAcceptDepth]{};
};

struct IocpSlotState {
    IocpOpContext   read_ctx{};
    IocpOpContext   write_ctx{};
    IocpAcceptPool* accept_pool = nullptr;
    uint8_t         inflight_mask = 0u;
    bool            closing = false;
    bool            wait_writable_armed = false;
    uint32_t        wait_writable_pos = kInvalidSlot;
    SOCKET          closing_sock = INVALID_SOCKET;
};

[[nodiscard]] inline SOCKET to_sock(NativeSocket s) noexcept {
    return is_valid_socket(s) ? static_cast<SOCKET>(s) : INVALID_SOCKET;
}

[[nodiscard]] inline NativeSocket from_sock(SOCKET s) noexcept {
    return (s == INVALID_SOCKET) ? kInvalidSocket : static_cast<NativeSocket>(s);
}

[[nodiscard]] inline int32_t ntstatus_to_wsa_error(ULONG_PTR ntstatus, bool close_requested) noexcept {
    const uint32_t st = static_cast<uint32_t>(ntstatus);
    switch (st) {
    case 0x00000000u: return 0;
    case 0xC0000120u: // STATUS_CANCELLED
    case 0xC000013Bu: // STATUS_LOCAL_DISCONNECT
        return WSA_OPERATION_ABORTED;
    case 0x80000005u: // STATUS_BUFFER_OVERFLOW
        return WSAEMSGSIZE;
    case 0xC000020Du: // STATUS_CONNECTION_RESET
    case 0xC000013Cu: // STATUS_REMOTE_DISCONNECT
        return WSAECONNRESET;
    case 0xC0000236u: // STATUS_CONNECTION_REFUSED
        return WSAECONNREFUSED;
    case 0xC000020Cu: // STATUS_CONNECTION_DISCONNECTED
        return WSAESHUTDOWN;
    default:
        return close_requested ? WSA_OPERATION_ABORTED : WSAEINVAL;
    }
}

[[nodiscard]] SOCKET create_accept_socket(int af, int proto, int32_t& out_os_err) noexcept {
    SOCKET s = ::WSASocketW(af, SOCK_STREAM, proto, nullptr, 0u,
                            WSA_FLAG_OVERLAPPED | WSA_FLAG_NO_HANDLE_INHERIT);
    if (s == INVALID_SOCKET) {
        const int err = ::WSAGetLastError();
        if (err == WSAEINVAL || err == WSAEPROTOTYPE) {
            s = ::WSASocketW(af, SOCK_STREAM, proto, nullptr, 0u, WSA_FLAG_OVERLAPPED);
        } else {
            out_os_err = err;
            return INVALID_SOCKET;
        }
    }
    if (s == INVALID_SOCKET) {
        out_os_err = ::WSAGetLastError();
        return INVALID_SOCKET;
    }
    if (!set_handle_noinherit(reinterpret_cast<HANDLE>(s), out_os_err)) {
        (void)::closesocket(s);
        return INVALID_SOCKET;
    }
    out_os_err = 0;
    return s;
}

inline void close_accept_sock_if_any(IocpOpContext& ctx) noexcept {
    if (ctx.accept_sock != INVALID_SOCKET) {
        (void)::closesocket(ctx.accept_sock);
        ctx.accept_sock = INVALID_SOCKET;
    }
}

bool load_mswsock_extensions(LPFN_ACCEPTEX& out_accept_ex,
                             LPFN_CONNECTEX& out_connect_ex,
                             LPFN_GETACCEPTEXSOCKADDRS& out_get_addrs,
                             int32_t& out_os_err) noexcept {
    out_accept_ex = nullptr;
    out_connect_ex = nullptr;
    out_get_addrs = nullptr;

    SOCKET tmp = ::WSASocketW(AF_INET, SOCK_STREAM, IPPROTO_TCP, nullptr, 0u,
                              WSA_FLAG_OVERLAPPED | WSA_FLAG_NO_HANDLE_INHERIT);
    if (tmp == INVALID_SOCKET) {
        tmp = ::WSASocketW(AF_INET, SOCK_STREAM, IPPROTO_TCP, nullptr, 0u, WSA_FLAG_OVERLAPPED);
    }
    if (tmp == INVALID_SOCKET) {
        out_os_err = ::WSAGetLastError();
        return false;
    }

    DWORD bytes = 0u;
    GUID guid_accept = WSAID_ACCEPTEX;
    GUID guid_connect = WSAID_CONNECTEX;
    GUID guid_addrs = WSAID_GETACCEPTEXSOCKADDRS;

    if (::WSAIoctl(tmp, SIO_GET_EXTENSION_FUNCTION_POINTER,
                   &guid_accept, sizeof(guid_accept),
                   &out_accept_ex, sizeof(out_accept_ex),
                   &bytes, nullptr, nullptr) == SOCKET_ERROR ||
        ::WSAIoctl(tmp, SIO_GET_EXTENSION_FUNCTION_POINTER,
                   &guid_connect, sizeof(guid_connect),
                   &out_connect_ex, sizeof(out_connect_ex),
                   &bytes, nullptr, nullptr) == SOCKET_ERROR ||
        ::WSAIoctl(tmp, SIO_GET_EXTENSION_FUNCTION_POINTER,
                   &guid_addrs, sizeof(guid_addrs),
                   &out_get_addrs, sizeof(out_get_addrs),
                   &bytes, nullptr, nullptr) == SOCKET_ERROR) {
        out_os_err = ::WSAGetLastError();
        (void)::closesocket(tmp);
        return false;
    }

    (void)::closesocket(tmp);
    out_os_err = 0;
    return out_accept_ex != nullptr && out_connect_ex != nullptr && out_get_addrs != nullptr;
}

inline void reset_ctx_for_submit(IocpOpContext& ctx, uint32_t gen) noexcept {
    std::memset(&ctx.ov, 0, sizeof(ctx.ov));
    ctx.op_gen = gen;
    ctx.cancel_issued = false;
    ctx.cancel_dequeued = false;
    ctx.close_requested = false;
    ctx.suspended_pause = false;
    ctx.kernel_done = false;
    ctx.completed_bytes = 0u;
    ctx.completed_wsa_err = 0;
    ctx.completed_flags = 0u;
    ctx.wsa_flags = 0u;
    ctx.peer_addr_len = 0;
    ctx.dummy_byte = 0;
}

} // namespace

struct ReactorBackend {
    HANDLE                    iocp = nullptr;
    LPFN_ACCEPTEX             fn_accept_ex = nullptr;
    LPFN_CONNECTEX            fn_connect_ex = nullptr;
    LPFN_GETACCEPTEXSOCKADDRS fn_get_accept_ex_sockaddrs = nullptr;
    uint32_t                  cap = 0u;
    IocpSlotState*            slot_states = nullptr;
    uint32_t                  draining_slots = 0u;
    uint32_t                  wait_writable_count = 0u;
    uint32_t*                 wait_writable_active = nullptr;
    WSAPOLLFD*                writable_pfds = nullptr;
    uint32_t*                 writable_slots = nullptr;
    OVERLAPPED_ENTRY          entries[kPollEventBatchSize]{};
};

namespace {

void close_all_pool_accept_socks(IocpAcceptPool& pool) noexcept {
    for (uint16_t i = 0u; i < pool.depth; ++i) {
        if (!pool.slots[i].kernel_inflight) {
            close_accept_sock_if_any(pool.slots[i]);
        }
    }
    pool.ready_head = 0u;
    pool.ready_tail = 0u;
    pool.ready_count = 0u;
}

bool submit_pre_accept_slot(ReactorBackend& b, const FdSlot& slot,
                            IocpAcceptPool& pool, uint16_t p_idx, uint32_t gen) noexcept {
    if (p_idx >= pool.depth || b.fn_accept_ex == nullptr || !is_valid_socket(slot.fd)) {
        return false;
    }
    IocpOpContext& ctx = pool.slots[p_idx];
    const SOCKET listen_sock = to_sock(slot.fd);
    const int af = (slot.addr_family == 6u) ? AF_INET6 : AF_INET;
    close_accept_sock_if_any(ctx);
    int32_t serr = 0;
    ctx.accept_sock = create_accept_socket(af, IPPROTO_TCP, serr);
    if (ctx.accept_sock == INVALID_SOCKET) {
        return false;
    }
    reset_ctx_for_submit(ctx, gen);
    ctx.dir = IocpDir::pre_accept;
    ctx.completed_flags = p_idx;
    std::memset(ctx.aux.accept_buf, 0, sizeof(ctx.aux.accept_buf));
    DWORD bytes = 0u;
    const BOOL ok = b.fn_accept_ex(
        listen_sock, ctx.accept_sock, ctx.aux.accept_buf, 0u,
        kAddrSlotLen, kAddrSlotLen, &bytes, &ctx.ov);
    if (ok || ::WSAGetLastError() == WSA_IO_PENDING) {
        ctx.kernel_inflight = true;
        ++pool.inflight_count;
        return true;
    }
    close_accept_sock_if_any(ctx);
    return false;
}

void maybe_finish_closing_slot(Reactor& r, ReactorBackend& b, uint32_t slot_idx) noexcept {
    IocpSlotState& islot = b.slot_states[slot_idx];
    if (!islot.closing) {
        return;
    }
    const bool pool_idle = (islot.accept_pool == nullptr || islot.accept_pool->inflight_count == 0u);
    if (islot.inflight_mask == 0u &&
        islot.read_ctx.op == nullptr &&
        islot.write_ctx.op == nullptr &&
        pool_idle) {
        if (islot.accept_pool != nullptr) {
            close_all_pool_accept_socks(*islot.accept_pool);
            delete islot.accept_pool;
            islot.accept_pool = nullptr;
        }
        islot.closing = false;
        islot.closing_sock = INVALID_SOCKET;
        if (b.draining_slots > 0u) {
            --b.draining_slots;
        }
        ReactorAccess::recycle_slot(r, slot_idx);
    }
}

void unlink_slot_op_if_matching(Reactor& r, uint32_t slot_idx, uint32_t op_gen, IoOpNode* op) noexcept {
    FdSlot* const slots = ReactorAccess::slots(r);
    if (slots == nullptr || slot_idx >= ReactorAccess::slot_cap(r)) {
        return;
    }
    FdSlot& slot = slots[slot_idx];
    if ((slot.flags & kSlotInUse) != 0u && slot.generation == op_gen) {
        if (slot.read_op == op) {
            slot.read_op = nullptr;
        } else if (slot.write_op == op) {
            slot.write_op = nullptr;
        }
    }
}

// Post the overlapped WinSock call for `op`.
// Returns true if the kernel accepted the IRP (completion packet WILL arrive on IOCP).
// Returns false on synchronous hard error (out_wsa_err set, NO completion packet will arrive).
bool submit_overlapped_op(ReactorBackend& b, FdSlot& slot, IocpOpContext& ctx,
                          IoOpNode* op, int32_t& out_wsa_err) noexcept {
    const SOCKET sock = to_sock(slot.fd);
    out_wsa_err = 0;
    reset_ctx_for_submit(ctx, slot.generation);

    switch (op->kind) {
    case IoOpKind::read: {
        const std::size_t chunk = (op->buf_len > kMaxWin32IoChunk) ? kMaxWin32IoChunk : op->buf_len;
        WSABUF wb{};
        wb.buf = static_cast<char*>(op->buf_ptr);
        wb.len = static_cast<ULONG>(chunk);
        ctx.wsa_flags = 0u;
        const int rc = ::WSARecv(sock, &wb, 1u, nullptr, &ctx.wsa_flags, &ctx.ov, nullptr);
        if (rc == 0) {
            return true;
        }
        const int err = ::WSAGetLastError();
        // Without FILE_SKIP_COMPLETION_PORT_ON_SUCCESS, afd.sys queues an IOCP completion
        // packet for STATUS_BUFFER_OVERFLOW (0x80000005, NT_WARNING -> WSAEMSGSIZE) on UDP
        // 0-byte MSG_PEEK; keep kernel_inflight = true so apply_completion_outcome consumes it.
        if (err == WSA_IO_PENDING || ((slot.flags & kSlotIsUdp) != 0u && err == WSAEMSGSIZE)) {
            return true;
        }
        out_wsa_err = err;
        return false;
    }

    case IoOpKind::write: {
        const std::size_t chunk = (op->buf_len > kMaxWin32IoChunk) ? kMaxWin32IoChunk : op->buf_len;
        WSABUF wb{};
        wb.buf = const_cast<char*>(static_cast<const char*>(op->buf_ptr));
        wb.len = static_cast<ULONG>(chunk);
        const int rc = ::WSASend(sock, &wb, 1u, nullptr, 0u, &ctx.ov, nullptr);
        if (rc == 0) {
            return true;
        }
        const int err = ::WSAGetLastError();
        if (err == WSA_IO_PENDING) {
            return true;
        }
        out_wsa_err = err;
        return false;
    }

    case IoOpKind::writev: {
        const auto* iovs = static_cast<const IoVec*>(op->buf_ptr);
        if (iovs == nullptr || op->buf_len == 0u) {
            out_wsa_err = WSAEINVAL;
            return false;
        }
        DWORD count = 0u;
        std::size_t total = 0u;
        for (std::size_t i = 0u; i < op->buf_len && count < static_cast<DWORD>(kMaxIoVecs); ++i) {
            if (iovs[i].len == 0u) {
                continue;
            }
            if (iovs[i].base == nullptr) {
                out_wsa_err = WSAEINVAL;
                return false;
            }
            const std::size_t remain = (total < kMaxWin32IoChunk) ? (kMaxWin32IoChunk - total) : 0u;
            if (remain == 0u) {
                break;
            }
            const std::size_t part = (iovs[i].len > remain) ? remain : iovs[i].len;
            ctx.aux.wsabufs[count].buf = const_cast<char*>(static_cast<const char*>(iovs[i].base));
            ctx.aux.wsabufs[count].len = static_cast<ULONG>(part);
            total += part;
            ++count;
        }
        if (count == 0u || total == 0u) {
            out_wsa_err = WSAEINVAL;
            return false;
        }
        const int rc = ::WSASend(sock, ctx.aux.wsabufs, count, nullptr, 0u, &ctx.ov, nullptr);
        if (rc == 0) {
            return true;
        }
        const int err = ::WSAGetLastError();
        if (err == WSA_IO_PENDING) {
            return true;
        }
        out_wsa_err = err;
        return false;
    }

    case IoOpKind::wait_readable: {
        WSABUF wb{};
        if ((slot.flags & kSlotIsUdp) != 0u) {
            // UDP zero-byte MSG_PEEK leaves datagrams intact in the kernel buffer.
            ctx.dummy_byte = 0;
            wb.buf = &ctx.dummy_byte;
            wb.len = 0u;
            ctx.wsa_flags = MSG_PEEK;
        } else {
            wb.buf = nullptr;
            wb.len = 0u;
            ctx.wsa_flags = 0u;
        }
        const int rc = ::WSARecv(sock, &wb, 1u, nullptr, &ctx.wsa_flags, &ctx.ov, nullptr);
        if (rc == 0) {
            return true;
        }
        const int err = ::WSAGetLastError();
        // Without FILE_SKIP_COMPLETION_PORT_ON_SUCCESS, afd.sys queues an IOCP completion
        // packet for STATUS_BUFFER_OVERFLOW (0x80000005, NT_WARNING -> WSAEMSGSIZE) on UDP
        // 0-byte MSG_PEEK; keep kernel_inflight = true so apply_completion_outcome consumes it.
        if (err == WSA_IO_PENDING || ((slot.flags & kSlotIsUdp) != 0u && err == WSAEMSGSIZE)) {
            return true;
        }
        out_wsa_err = err;
        return false;
    }

    case IoOpKind::accept:
    case IoOpKind::accept_uds: {
        int af = AF_INET;
        int proto = IPPROTO_TCP;
        if (op->kind == IoOpKind::accept_uds || slot.addr_family == 1u) {
#if SLUICE_NET_WIN32_HAS_AFUNIX
            af = AF_UNIX;
            proto = 0;
#else
            out_wsa_err = WSAEAFNOSUPPORT;
            return false;
#endif
        } else if (slot.addr_family == 6u) {
            af = AF_INET6;
        }

        close_accept_sock_if_any(ctx);
        int32_t serr = 0;
        ctx.accept_sock = create_accept_socket(af, proto, serr);
        if (ctx.accept_sock == INVALID_SOCKET) {
            out_wsa_err = serr;
            return false;
        }
        std::memset(ctx.aux.accept_buf, 0, sizeof(ctx.aux.accept_buf));
        DWORD bytes = 0u;
        const BOOL ok = b.fn_accept_ex(
            sock, ctx.accept_sock, ctx.aux.accept_buf, 0u,
            kAddrSlotLen, kAddrSlotLen, &bytes, &ctx.ov);
        if (ok) {
            return true;
        }
        const int err = ::WSAGetLastError();
        if (err == WSA_IO_PENDING) {
            return true;
        }
        close_accept_sock_if_any(ctx);
        out_wsa_err = err;
        return false;
    }

    case IoOpKind::connect: {
        if (op->addr_ptr == nullptr) {
            out_wsa_err = WSAEINVAL;
            return false;
        }
        const Endpoint peer = *static_cast<const Endpoint*>(op->addr_ptr);
        int peer_len = 0;
        if (!endpoint_to_sockaddr(peer, ctx.aux.peer_ss, peer_len)) {
            out_wsa_err = WSAEINVAL;
            return false;
        }
        // ConnectEx requires the socket to be bound to a local wildcard address.
        struct sockaddr_storage local_ss{};
        int local_len = 0;
        if (peer.family == 6u) {
            auto* sin6 = reinterpret_cast<struct sockaddr_in6*>(&local_ss);
            sin6->sin6_family = AF_INET6;
            local_len = static_cast<int>(sizeof(*sin6));
        } else {
            auto* sin = reinterpret_cast<struct sockaddr_in*>(&local_ss);
            sin->sin_family = AF_INET;
            local_len = static_cast<int>(sizeof(*sin));
        }
        if (::bind(sock, reinterpret_cast<const struct sockaddr*>(&local_ss), local_len) == SOCKET_ERROR) {
            const int berr = ::WSAGetLastError();
            if (berr != WSAEINVAL) {
                out_wsa_err = berr;
                return false;
            }
        }
        const BOOL ok = b.fn_connect_ex(
            sock, reinterpret_cast<const struct sockaddr*>(&ctx.aux.peer_ss), peer_len,
            nullptr, 0u, nullptr, &ctx.ov);
        if (ok) {
            return true;
        }
        const int err = ::WSAGetLastError();
        if (err == WSA_IO_PENDING) {
            return true;
        }
        out_wsa_err = err;
        return false;
    }

    case IoOpKind::connect_uds: {
#if SLUICE_NET_WIN32_HAS_AFUNIX
        if (op->addr_ptr == nullptr) {
            out_wsa_err = WSAEINVAL;
            return false;
        }
        const auto& peer = *static_cast<const UnixAddress*>(op->addr_ptr);
        struct sockaddr_un peer_sun{};
        int peer_len = 0;
        if (!unix_address_to_sockaddr(peer, peer_sun, peer_len)) {
            out_wsa_err = WSAEINVAL;
            return false;
        }
        static_assert(sizeof(ctx.aux.peer_ss) >= sizeof(peer_sun),
                      "sockaddr_storage must fit sockaddr_un");
        std::memset(&ctx.aux.peer_ss, 0, sizeof(ctx.aux.peer_ss));
        std::memcpy(&ctx.aux.peer_ss, &peer_sun, static_cast<std::size_t>(peer_len));

        struct sockaddr_un local_sun{};
        local_sun.sun_family = AF_UNIX;
        if (::bind(sock, reinterpret_cast<const struct sockaddr*>(&local_sun),
                   static_cast<int>(sizeof(local_sun))) == SOCKET_ERROR) {
            const int berr = ::WSAGetLastError();
            if (berr != WSAEINVAL) {
                out_wsa_err = berr;
                return false;
            }
        }
        const BOOL ok = b.fn_connect_ex(
            sock, reinterpret_cast<const struct sockaddr*>(&ctx.aux.peer_ss), peer_len,
            nullptr, 0u, nullptr, &ctx.ov);
        if (ok) {
            return true;
        }
        const int err = ::WSAGetLastError();
        if (err == WSA_IO_PENDING) {
            return true;
        }
        out_wsa_err = err;
        return false;
#else
        out_wsa_err = WSAEAFNOSUPPORT;
        return false;
#endif
    }

    case IoOpKind::recv_from: {
        if (op->buf_ptr == nullptr && op->buf_len > 0u) {
            out_wsa_err = WSAEINVAL;
            return false;
        }
        ctx.dummy_byte = 0;
        const std::size_t chunk = (op->buf_len > kMaxWin32IoChunk) ? kMaxWin32IoChunk : op->buf_len;
        WSABUF wb{};
        wb.buf = (op->buf_ptr != nullptr) ? static_cast<char*>(op->buf_ptr) : &ctx.dummy_byte;
        wb.len = static_cast<ULONG>(chunk);
        ctx.wsa_flags = 0u;
        ctx.peer_addr_len = static_cast<INT>(sizeof(ctx.aux.peer_ss));
        const int rc = ::WSARecvFrom(
            sock, &wb, 1u, nullptr, &ctx.wsa_flags,
            reinterpret_cast<struct sockaddr*>(&ctx.aux.peer_ss), &ctx.peer_addr_len,
            &ctx.ov, nullptr);
        if (rc == 0) {
            return true;
        }
        const int err = ::WSAGetLastError();
        // STATUS_BUFFER_OVERFLOW (0x80000005, NT_WARNING -> WSAEMSGSIZE) queues an IOCP
        // completion packet when FILE_SKIP_COMPLETION_PORT_ON_SUCCESS is not enabled;
        // apply_completion_outcome() maps it to kIoResultFlagTruncated without UAF.
        if (err == WSA_IO_PENDING || err == WSAEMSGSIZE) {
            return true;
        }
        out_wsa_err = err;
        return false;
    }

    case IoOpKind::send_to: {
        if (op->buf_ptr == nullptr && op->buf_len > 0u) {
            out_wsa_err = WSAEINVAL;
            return false;
        }
        if (op->addr_ptr == nullptr) {
            out_wsa_err = WSAEINVAL;
            return false;
        }
        const SocketAddr peer = *static_cast<const SocketAddr*>(op->addr_ptr);
        int peer_len = 0;
        if (!endpoint_to_sockaddr(peer, ctx.aux.peer_ss, peer_len)) {
            out_wsa_err = WSAEINVAL;
            return false;
        }
        ctx.dummy_byte = 0;
        const std::size_t chunk = (op->buf_len > kMaxWin32IoChunk) ? kMaxWin32IoChunk : op->buf_len;
        WSABUF wb{};
        wb.buf = (op->buf_ptr != nullptr) ? const_cast<char*>(static_cast<const char*>(op->buf_ptr))
                                          : &ctx.dummy_byte;
        wb.len = static_cast<ULONG>(chunk);
        const int rc = ::WSASendTo(
            sock, &wb, 1u, nullptr, 0u,
            reinterpret_cast<const struct sockaddr*>(&ctx.aux.peer_ss), peer_len,
            &ctx.ov, nullptr);
        if (rc == 0) {
            return true;
        }
        const int err = ::WSAGetLastError();
        if (err == WSA_IO_PENDING) {
            return true;
        }
        out_wsa_err = err;
        return false;
    }

    default:
        out_wsa_err = WSAEINVAL;
        return false;
    }
}

void apply_completion_outcome(Reactor& r, ReactorBackend& b, IocpOpContext& ctx,
                              IoOpNode* op, uint32_t tx, int32_t wsa_err,
                              uint16_t flags, bool was_cancelled) noexcept {
    const uint32_t slot_idx = ctx.slot_idx;
    const uint32_t op_gen = ctx.op_gen;

    bool has_err = false;
    cxx::Error mapped_err = cxx::Error::internal;
    int32_t out_os_err = wsa_err;
    std::size_t out_bytes = static_cast<std::size_t>(tx);
    NativeSocket accepted_fd = kInvalidSocket;
    uint16_t out_flags = flags;

    if (op->kind == IoOpKind::wait_readable) {
        if (was_cancelled || ctx.close_requested) {
            has_err = true;
            mapped_err = was_cancelled ? op->result_err : cxx::Error::cancelled;
            out_os_err = (wsa_err != 0) ? wsa_err : WSAECANCELLED;
            out_bytes = 0u;
        } else if (wsa_err == 0 || wsa_err == WSAEMSGSIZE) {
            has_err = false;
            out_os_err = 0;
            out_bytes = 0u;
        } else {
            has_err = true;
            mapped_err = map_wsa_error(wsa_err);
        }
    } else if (op->kind == IoOpKind::accept || op->kind == IoOpKind::accept_uds) {
        if (wsa_err == 0 && !was_cancelled && !ctx.close_requested && ctx.accept_sock != INVALID_SOCKET) {
            FdSlot* const slot = r.get_slot(slot_idx, op_gen);
            const SOCKET listen_sock = (slot != nullptr) ? to_sock(slot->fd) : INVALID_SOCKET;
            if (listen_sock != INVALID_SOCKET) {
                (void)::setsockopt(ctx.accept_sock, SOL_SOCKET, SO_UPDATE_ACCEPT_CONTEXT,
                                   reinterpret_cast<const char*>(&listen_sock),
                                   static_cast<int>(sizeof(listen_sock)));
                int32_t nberr = 0;
                if (!set_socket_nonblock_and_noinherit(ctx.accept_sock, nberr)) {
                    close_accept_sock_if_any(ctx);
                    has_err = true;
                    out_os_err = nberr;
                    mapped_err = map_wsa_error(nberr);
                } else {
                    if (op->kind == IoOpKind::accept) {
                        if ((op->flags & 1u) != 0u) {
                            int32_t nd_err = 0;
                            (void)SocketApi::set_nodelay(from_sock(ctx.accept_sock), true, nd_err);
                        }
                        if (op->buf_ptr != nullptr && b.fn_get_accept_ex_sockaddrs != nullptr) {
                            struct sockaddr* local_sa = nullptr;
                            struct sockaddr* remote_sa = nullptr;
                            int local_len = 0;
                            int remote_len = 0;
                            b.fn_get_accept_ex_sockaddrs(
                                ctx.aux.accept_buf, 0u, kAddrSlotLen, kAddrSlotLen,
                                &local_sa, &local_len, &remote_sa, &remote_len);
                            if (remote_sa != nullptr && remote_len > 0 &&
                                remote_len <= static_cast<int>(sizeof(struct sockaddr_storage))) {
                                struct sockaddr_storage ss{};
                                std::memcpy(&ss, remote_sa, static_cast<std::size_t>(remote_len));
                                (void)sockaddr_to_endpoint(ss, remote_len, *static_cast<Endpoint*>(op->buf_ptr));
                            }
                        }
                    } else {
#if SLUICE_NET_WIN32_HAS_AFUNIX
                        if (op->addr_ptr != nullptr) {
                            struct sockaddr_un sun{};
                            int slen = static_cast<int>(sizeof(sun));
                            if (::getpeername(ctx.accept_sock, reinterpret_cast<struct sockaddr*>(&sun), &slen) == 0) {
                                (void)sockaddr_to_unix_address(sun, slen, *static_cast<UnixAddress*>(op->addr_ptr));
                            }
                        }
#endif
                    }
                    accepted_fd = from_sock(ctx.accept_sock);
                    ctx.accept_sock = INVALID_SOCKET;
                    out_os_err = 0;
                    has_err = false;
                }
            } else {
                close_accept_sock_if_any(ctx);
                has_err = true;
                out_os_err = WSA_OPERATION_ABORTED;
                mapped_err = cxx::Error::cancelled;
            }
        } else {
            close_accept_sock_if_any(ctx);
            has_err = true;
            if (was_cancelled) {
                mapped_err = op->result_err;
                out_os_err = (wsa_err != 0) ? wsa_err : WSAECANCELLED;
            } else {
                out_os_err = (wsa_err != 0) ? wsa_err : WSA_OPERATION_ABORTED;
                mapped_err = map_wsa_error(out_os_err);
            }
        }
    } else if (op->kind == IoOpKind::connect || op->kind == IoOpKind::connect_uds) {
        if (wsa_err == 0 && !was_cancelled && !ctx.close_requested) {
            FdSlot* const slot = r.get_slot(slot_idx, op_gen);
            if (slot != nullptr && is_valid_socket(slot->fd)) {
                (void)::setsockopt(to_sock(slot->fd), SOL_SOCKET, SO_UPDATE_CONNECT_CONTEXT, nullptr, 0);
            }
            has_err = false;
            out_os_err = 0;
            out_bytes = 0u;
        } else {
            has_err = true;
            if (was_cancelled) {
                mapped_err = op->result_err;
                out_os_err = (wsa_err != 0) ? wsa_err : WSAECANCELLED;
            } else {
                out_os_err = (wsa_err != 0) ? wsa_err : WSA_OPERATION_ABORTED;
                mapped_err = map_wsa_error(out_os_err);
            }
        }
    } else if (op->kind == IoOpKind::recv_from) {
        if (wsa_err == 0 || wsa_err == WSAEMSGSIZE) {
            has_err = false;
            out_os_err = 0;
            if (wsa_err == WSAEMSGSIZE) {
                out_flags = static_cast<uint16_t>(out_flags | kIoResultFlagTruncated);
            }
            if (op->addr_ptr != nullptr) {
                (void)sockaddr_to_endpoint(ctx.aux.peer_ss, static_cast<int>(ctx.peer_addr_len),
                                           *static_cast<Endpoint*>(op->addr_ptr));
            }
            if (out_bytes > 0u) {
                r.record_bytes_read(out_bytes);
            }
        } else {
            has_err = true;
            mapped_err = was_cancelled ? op->result_err : map_wsa_error(wsa_err);
        }
    } else if (op->kind == IoOpKind::read) {
        if (wsa_err == 0) {
            has_err = false;
            out_os_err = 0;
            if (out_bytes > 0u) {
                r.record_bytes_read(out_bytes);
            } else if (was_cancelled) {
                has_err = true;
                mapped_err = op->result_err;
                out_os_err = WSAECANCELLED;
            }
        } else {
            has_err = true;
            mapped_err = was_cancelled ? op->result_err : map_wsa_error(wsa_err);
        }
    } else { // write, writev, send_to
        if (wsa_err == 0) {
            has_err = false;
            out_os_err = 0;
            if (out_bytes > 0u) {
                r.record_bytes_written(out_bytes);
            } else if (was_cancelled && op->kind != IoOpKind::send_to) {
                has_err = true;
                mapped_err = op->result_err;
                out_os_err = WSAECANCELLED;
            }
        } else {
            has_err = true;
            mapped_err = was_cancelled ? op->result_err : map_wsa_error(wsa_err);
        }
    }

    unlink_slot_op_if_matching(r, slot_idx, op_gen, op);
    op->cancel_reg.unregister();
    op->has_error = has_err;
    op->result_err = mapped_err;
    op->result_os_err = out_os_err;
    op->result_bytes = out_bytes;
    op->accepted_fd = accepted_fd;
    op->result_flags = out_flags;
    op->state.store(static_cast<uint8_t>(IoOpState::retired), std::memory_order_release);

    ctx.op = nullptr;
    ctx.kernel_done = false;
    ctx.cancel_dequeued = false;
    ctx.cancel_issued = false;
    ctx.close_requested = false;
    ctx.suspended_pause = false;

    ReactorAccess::sub_active_ops(r, uint32_t{1u});
    if (was_cancelled) {
        ReactorAccess::add_ops_cancelled(r, uint64_t{1u});
    }
    r.enqueue_local_ready(op);
    maybe_finish_closing_slot(r, b, slot_idx);
}

void handle_iocp_entry(Reactor& r, ReactorBackend& b, const OVERLAPPED_ENTRY& entry) noexcept {
    if (entry.lpCompletionKey == kWakeCompletionKey && entry.lpOverlapped == nullptr) {
        ReactorAccess::add_wake_events(r, uint64_t{1u});
        return;
    }
    if (entry.lpOverlapped == nullptr) {
        return;
    }

    auto* ctx = reinterpret_cast<IocpOpContext*>(entry.lpOverlapped);
    const uint32_t slot_idx = ctx->slot_idx;
    if (slot_idx >= b.cap) {
        return;
    }
    IocpSlotState& islot = b.slot_states[slot_idx];

    if (ctx->dir == IocpDir::pre_accept) {
        ctx->kernel_inflight = false;
        IocpAcceptPool* const pool = islot.accept_pool;
        if (pool == nullptr) {
            close_accept_sock_if_any(*ctx);
            return;
        }
        if (pool->inflight_count > 0u) {
            --pool->inflight_count;
        }
        if (islot.closing || ctx->close_requested) {
            close_accept_sock_if_any(*ctx);
            maybe_finish_closing_slot(r, b, slot_idx);
            return;
        }
        const uint16_t p_idx = ctx->completed_flags;
        int32_t wsa_err = 0;
        const LONG ntstatus = static_cast<LONG>(entry.Internal);
        if (ntstatus < 0) {
            wsa_err = ntstatus_to_wsa_error(entry.Internal, false);
        }
        FdSlot* const slot = r.get_slot(slot_idx, ctx->op_gen);
        if (slot == nullptr || !is_valid_socket(slot->fd)) {
            close_accept_sock_if_any(*ctx);
            return;
        }
        if (slot->read_op != nullptr && slot->read_op->kind == IoOpKind::accept) {
            IoOpNode* const op = slot->read_op;
            uint8_t expected = static_cast<uint8_t>(IoOpState::armed);
            if (op->state.compare_exchange_strong(
                    expected, static_cast<uint8_t>(IoOpState::completed),
                    std::memory_order_acq_rel, std::memory_order_acquire)) {
                apply_completion_outcome(r, b, *ctx, op, 0u, wsa_err, 0u, false);
            } else {
                close_accept_sock_if_any(*ctx);
            }
            (void)submit_pre_accept_slot(b, *slot, *pool, p_idx, ctx->op_gen);
            return;
        }
        if (wsa_err == 0 && ctx->accept_sock != INVALID_SOCKET && pool->ready_count < pool->depth) {
            pool->ready_queue[pool->ready_tail] = p_idx;
            pool->ready_tail = static_cast<uint16_t>((pool->ready_tail + 1u) % pool->depth);
            ++pool->ready_count;
        } else {
            close_accept_sock_if_any(*ctx);
            (void)submit_pre_accept_slot(b, *slot, *pool, p_idx, ctx->op_gen);
        }
        return;
    }

    const uint8_t dir_bit = (ctx->dir == IocpDir::read) ? kInflightReadBit : kInflightWriteBit;

    ctx->kernel_inflight = false;
    islot.inflight_mask = static_cast<uint8_t>(islot.inflight_mask & ~dir_bit);

    IoOpNode* const op = ctx->op;
    if (op == nullptr) {
        close_accept_sock_if_any(*ctx);
        maybe_finish_closing_slot(r, b, slot_idx);
        return;
    }

    // Translate OVERLAPPED_ENTRY outcome without linking ntdll.
    DWORD tx = entry.dwNumberOfBytesTransferred;
    int32_t wsa_err = 0;
    const LONG ntstatus = static_cast<LONG>(entry.Internal);
    if (ntstatus < 0) {
        FdSlot* const slot = r.get_slot(slot_idx, ctx->op_gen);
        if (!ctx->close_requested && slot != nullptr && is_valid_socket(slot->fd)) {
            DWORD out_tx = 0u;
            DWORD out_flags = 0u;
            if (!::WSAGetOverlappedResult(to_sock(slot->fd), &ctx->ov, &out_tx, FALSE, &out_flags)) {
                wsa_err = ::WSAGetLastError();
                if (out_tx > 0u) {
                    tx = out_tx;
                }
            } else {
                tx = out_tx;
            }
        } else {
            wsa_err = ntstatus_to_wsa_error(entry.Internal, ctx->close_requested);
        }
    }

    // Handle mid-op suspend_read() pause: park armed op without resuming/failing.
    if (ctx->suspended_pause) {
        ctx->suspended_pause = false;
        const bool is_aborted_empty = (wsa_err == WSA_OPERATION_ABORTED && tx == 0u);
        if (!ctx->close_requested && is_aborted_empty &&
            op->state.load(std::memory_order_acquire) == static_cast<uint8_t>(IoOpState::armed)) {
            close_accept_sock_if_any(*ctx);
            FdSlot* const slot = r.get_slot(slot_idx, ctx->op_gen);
            if (slot != nullptr) {
                if ((slot->flags & kSlotReadSuspended) != 0u) {
                    // Stay parked until resume_read() re-posts the overlapped IRP.
                    return;
                }
                // resume_read() happened while CancelIoEx was draining -> re-post immediately!
                int32_t rerr = 0;
                if (submit_overlapped_op(b, *slot, *ctx, op, rerr)) {
                    ctx->kernel_inflight = true;
                    islot.inflight_mask = static_cast<uint8_t>(islot.inflight_mask | kInflightReadBit);
                    return;
                }
                wsa_err = rerr;
            }
        }
    }

    // 2-phase cancel/completion join barrier.
    uint8_t expected = static_cast<uint8_t>(IoOpState::armed);
    if (op->state.compare_exchange_strong(
            expected, static_cast<uint8_t>(IoOpState::completed),
            std::memory_order_acq_rel, std::memory_order_acquire)) {
        // Path 1 (normal) or Path 4 (close_fd without concurrent cancel): retire now.
        if (ctx->close_requested && wsa_err == 0 &&
            (op->kind == IoOpKind::accept || op->kind == IoOpKind::accept_uds)) {
            wsa_err = WSA_OPERATION_ABORTED;
        }
        apply_completion_outcome(r, b, *ctx, op, tx, wsa_err, 0u, false);
        return;
    }

    // Cross-thread cancel won CAS(armed -> cancelled).
    if (ctx->cancel_dequeued) {
        // Path 2: drain_cancel_list() already popped `op` from cancel_head_ and waited for us.
        apply_completion_outcome(r, b, *ctx, op, tx, wsa_err, 0u, true);
    } else {
        // Path 3: GQCSEx arrived BEFORE drain_cancel_list() popped `op` from cancel_head_.
        // Cache outcome and close any pre-created AcceptEx socket immediately; do NOT resume yet!
        close_accept_sock_if_any(*ctx);
        ctx->completed_bytes = tx;
        ctx->completed_wsa_err = wsa_err;
        ctx->completed_flags = (wsa_err == WSAEMSGSIZE) ? kIoResultFlagTruncated : 0u;
        ctx->kernel_done = true;
    }
}

inline void add_wait_writable_slot(ReactorBackend& b, uint32_t slot_idx) noexcept {
    IocpSlotState& islot = b.slot_states[slot_idx];
    if (islot.wait_writable_armed) {
        return;
    }
    const uint32_t pos = b.wait_writable_count;
    b.wait_writable_active[pos] = slot_idx;
    islot.wait_writable_pos = pos;
    islot.wait_writable_armed = true;
    b.wait_writable_count = pos + 1u;
}

inline void remove_wait_writable_slot(ReactorBackend& b, uint32_t slot_idx) noexcept {
    IocpSlotState& islot = b.slot_states[slot_idx];
    if (!islot.wait_writable_armed) {
        islot.wait_writable_pos = kInvalidSlot;
        return;
    }
    const uint32_t pos = islot.wait_writable_pos;
    islot.wait_writable_armed = false;
    islot.wait_writable_pos = kInvalidSlot;
    if (b.wait_writable_count == 0u || pos >= b.wait_writable_count) {
        return;
    }
    const uint32_t last_idx = b.wait_writable_count - 1u;
    if (pos != last_idx) {
        const uint32_t moved_slot = b.wait_writable_active[last_idx];
        b.wait_writable_active[pos] = moved_slot;
        b.slot_states[moved_slot].wait_writable_pos = pos;
    }
    b.wait_writable_count = last_idx;
}

std::size_t poll_wait_writable_nonblock(Reactor& r, ReactorBackend& b) noexcept {
    if (b.wait_writable_count == 0u) {
        return 0u;
    }
    FdSlot* const slots = ReactorAccess::slots(r);
    ULONG nfds = 0u;
    uint32_t idx = 0u;
    while (idx < b.wait_writable_count) {
        const uint32_t sidx = b.wait_writable_active[idx];
        IocpSlotState& islot = b.slot_states[sidx];
        FdSlot& slot = slots[sidx];
        if (!islot.wait_writable_armed ||
            (slot.flags & kSlotInUse) == 0u ||
            !is_valid_socket(slot.fd) ||
            slot.write_op == nullptr) {
            remove_wait_writable_slot(b, sidx);
            continue;
        }
        WSAPOLLFD& pfd = b.writable_pfds[nfds];
        pfd.fd = to_sock(slot.fd);
        pfd.events = POLLOUT;
        pfd.revents = 0;
        b.writable_slots[nfds] = sidx;
        ++nfds;
        ++idx;
    }
    if (nfds == 0u) {
        return 0u;
    }
    const int prc = ::WSAPoll(b.writable_pfds, nfds, 0);
    if (prc <= 0) {
        return 0u;
    }
    std::size_t dispatched = 0u;
    for (ULONG i = 0u; i < nfds; ++i) {
        const SHORT rev = b.writable_pfds[i].revents;
        if ((rev & (POLLOUT | POLLERR | POLLHUP | POLLNVAL)) == 0) {
            continue;
        }
        const uint32_t sidx = b.writable_slots[i];
        IocpSlotState& islot = b.slot_states[sidx];
        if (!islot.wait_writable_armed) {
            continue;
        }
        bool has_err = false;
        cxx::Error err = cxx::Error::internal;
        int32_t os_err = 0;
        if ((rev & POLLNVAL) != 0) {
            has_err = true;
            err = cxx::Error::invalid_arg;
            os_err = WSAEBADF;
        } else if ((rev & (POLLOUT | POLLERR)) == 0 && (rev & POLLHUP) != 0) {
            int32_t so_err = 0;
            const cxx::Status sst = SocketApi::check_so_error(slots[sidx].fd, so_err);
            if (sst.has_value()) {
                continue;
            }
            has_err = true;
            err = sst.error();
            os_err = so_err;
        }
        IocpOpContext& ctx = islot.write_ctx;
        IoOpNode* const op = ctx.op;
        if (op == nullptr) {
            remove_wait_writable_slot(b, sidx);
            continue;
        }
        uint8_t expected = static_cast<uint8_t>(IoOpState::armed);
        if (op->state.compare_exchange_strong(
                expected, static_cast<uint8_t>(IoOpState::completed),
                std::memory_order_acq_rel, std::memory_order_acquire)) {
            remove_wait_writable_slot(b, sidx);
            unlink_slot_op_if_matching(r, sidx, ctx.op_gen, op);
            ctx.op = nullptr;
            op->cancel_reg.unregister();
            op->has_error = has_err;
            op->result_err = err;
            op->result_os_err = os_err;
            op->result_bytes = 0u;
            op->state.store(static_cast<uint8_t>(IoOpState::retired), std::memory_order_release);
            ReactorAccess::sub_active_ops(r, uint32_t{1u});
            r.enqueue_local_ready(op);
            ++dispatched;
        }
    }
    return dispatched;
}

} // namespace

ReactorBackendKind backend_kind() noexcept {
    return ReactorBackendKind::iocp;
}

const char* backend_name() noexcept {
    return "iocp";
}

bool backend_uses_proactor_connect() noexcept {
    return true;
}

cxx::Status backend_init(Reactor& /*r*/, uint32_t cap,
                         ReactorBackend*& out_backend,
                         NativeReactorHandle& out_handle) noexcept {
    out_backend = nullptr;
    out_handle = kInvalidReactorHandle;

    int32_t wsa_err = 0;
    if (!winsock_acquire(wsa_err)) {
        return map_wsa_error(wsa_err);
    }

    auto* b = new (std::nothrow) ReactorBackend{};
    if (b == nullptr) {
        winsock_release();
        return cxx::Error::no_mem;
    }

    b->cap = cap;
    b->slot_states = new (std::nothrow) IocpSlotState[cap]{};
    b->wait_writable_active = new (std::nothrow) uint32_t[cap]{};
    b->writable_pfds = new (std::nothrow) WSAPOLLFD[cap]{};
    b->writable_slots = new (std::nothrow) uint32_t[cap]{};
    if (b->slot_states == nullptr || b->wait_writable_active == nullptr ||
        b->writable_pfds == nullptr || b->writable_slots == nullptr) {
        delete[] b->slot_states;
        delete[] b->wait_writable_active;
        delete[] b->writable_pfds;
        delete[] b->writable_slots;
        delete b;
        winsock_release();
        return cxx::Error::no_mem;
    }

    for (uint32_t i = 0u; i < cap; ++i) {
        b->slot_states[i].wait_writable_pos = kInvalidSlot;
        b->slot_states[i].read_ctx.slot_idx = i;
        b->slot_states[i].read_ctx.dir = IocpDir::read;
        b->slot_states[i].read_ctx.accept_sock = INVALID_SOCKET;
        b->slot_states[i].write_ctx.slot_idx = i;
        b->slot_states[i].write_ctx.dir = IocpDir::write;
        b->slot_states[i].write_ctx.accept_sock = INVALID_SOCKET;
    }

    int32_t ext_err = 0;
    if (!load_mswsock_extensions(b->fn_accept_ex, b->fn_connect_ex,
                                 b->fn_get_accept_ex_sockaddrs, ext_err)) {
        delete[] b->slot_states;
        delete[] b->wait_writable_active;
        delete[] b->writable_pfds;
        delete[] b->writable_slots;
        delete b;
        winsock_release();
        return map_wsa_error(ext_err);
    }

    HANDLE iocp = ::CreateIoCompletionPort(INVALID_HANDLE_VALUE, nullptr, 0u, 1u);
    if (iocp == nullptr) {
        const DWORD err = ::GetLastError();
        delete[] b->slot_states;
        delete[] b->wait_writable_active;
        delete[] b->writable_pfds;
        delete[] b->writable_slots;
        delete b;
        winsock_release();
        return (err == ERROR_NOT_ENOUGH_MEMORY) ? cxx::Error::no_mem : cxx::Error::internal;
    }
    int32_t inh_err = 0;
    (void)set_handle_noinherit(iocp, inh_err);

    b->iocp = iocp;
    out_backend = b;
    out_handle = reinterpret_cast<NativeReactorHandle>(iocp);
    return cxx::Status::ok();
}

void backend_destroy(Reactor& r, ReactorBackend* backend,
                     NativeReactorHandle& handle,
                     bool fork_poisoned) noexcept {
    if (backend != nullptr) {
        bool leaked_for_inflight_irp = false;
        if (!fork_poisoned && backend->slot_states != nullptr && backend->iocp != nullptr) {
            FdSlot* const slots = ReactorAccess::slots(r);
            const uint32_t slot_cap = ReactorAccess::slot_cap(r);
            uint32_t inflight = 0u;

            for (uint32_t i = 0u; i < backend->cap; ++i) {
                IocpSlotState& islot = backend->slot_states[i];
                const bool r_inf = islot.read_ctx.kernel_inflight;
                const bool w_inf = islot.write_ctx.kernel_inflight;
                bool p_inf = false;
                if (islot.accept_pool != nullptr) {
                    IocpAcceptPool& pool = *islot.accept_pool;
                    for (uint16_t k = 0u; k < pool.depth; ++k) {
                        if (pool.slots[k].kernel_inflight) {
                            pool.slots[k].close_requested = true;
                            pool.slots[k].cancel_issued = true;
                            ++inflight;
                            p_inf = true;
                        } else {
                            close_accept_sock_if_any(pool.slots[k]);
                        }
                    }
                }
                if (r_inf) {
                    islot.read_ctx.close_requested = true;
                    islot.read_ctx.cancel_issued = true;
                    ++inflight;
                }
                if (w_inf) {
                    islot.write_ctx.close_requested = true;
                    islot.write_ctx.cancel_issued = true;
                    ++inflight;
                }
                if ((r_inf || w_inf || p_inf) && slots != nullptr && i < slot_cap) {
                    FdSlot& slot = slots[i];
                    if ((slot.flags & kSlotInUse) != 0u && is_valid_socket(slot.fd)) {
                        const SOCKET sock = to_sock(slot.fd);
                        (void)::CancelIoEx(reinterpret_cast<HANDLE>(sock), nullptr);
                        (void)::closesocket(sock);
                        slot.fd = kInvalidSocket;
                        slot.flags = 0u;
                        slot.read_op = nullptr;
                        slot.write_op = nullptr;
                    }
                }
            }

            // Wait for every cancelled/closed IRP completion packet BEFORE freeing
            // backend->slot_states (which owns OVERLAPPED). Never risk kernel heap UAF.
            if (inflight > 0u) {
                const uint64_t deadline_ns = slc_monotonic_now_ns() + 5000000000ULL;
                while (inflight > 0u) {
                    ULONG removed = 0u;
                    const BOOL ok = ::GetQueuedCompletionStatusEx(
                        backend->iocp, backend->entries,
                        static_cast<ULONG>(kPollEventBatchSize), &removed, 100u, FALSE);
                    if (!ok) {
                        const DWORD err = ::GetLastError();
                        if (err != WAIT_TIMEOUT || slc_monotonic_now_ns() >= deadline_ns) {
                            break;
                        }
                        continue;
                    }
                    for (ULONG i = 0u; i < removed; ++i) {
                        if (backend->entries[i].lpOverlapped == nullptr) {
                            continue;
                        }
                        auto* ctx = reinterpret_cast<IocpOpContext*>(backend->entries[i].lpOverlapped);
                        if (ctx->slot_idx < backend->cap && ctx->kernel_inflight) {
                            ctx->kernel_inflight = false;
                            close_accept_sock_if_any(*ctx);
                            if (ctx->op != nullptr) {
                                IoOpNode* const op = ctx->op;
                                ctx->op = nullptr;
                                op->cancel_reg.unregister();
                                op->has_error = true;
                                op->result_err = cxx::Error::cancelled;
                                op->result_os_err = WSA_OPERATION_ABORTED;
                                op->state.store(static_cast<uint8_t>(IoOpState::retired), std::memory_order_release);
                            }
                            if (inflight > 0u) {
                                --inflight;
                            }
                        }
                    }
                }
                if (inflight > 0u) {
                    // Kernel did not return all IRPs within timeout: avoid heap UAF by
                    // intentionally not freeing slot_states that still host live OVERLAPPEDs.
                    leaked_for_inflight_irp = true;
                }
            }
            if (!leaked_for_inflight_irp) {
                // Retire any remaining non-inflight ops (e.g., wait_writable, suspended_pause, Path-3).
                auto retire_ctx_op = [](IocpOpContext& c) noexcept {
                    if (c.op != nullptr) {
                        IoOpNode* const op = c.op;
                        c.op = nullptr;
                        op->cancel_reg.unregister();
                        op->has_error = true;
                        op->result_err = cxx::Error::cancelled;
                        op->result_os_err = WSAECANCELLED;
                        op->state.store(static_cast<uint8_t>(IoOpState::retired), std::memory_order_release);
                    }
                };
                for (uint32_t i = 0u; i < backend->cap; ++i) {
                    retire_ctx_op(backend->slot_states[i].read_ctx);
                    retire_ctx_op(backend->slot_states[i].write_ctx);
                    if (backend->slot_states[i].accept_pool != nullptr) {
                        close_all_pool_accept_socks(*backend->slot_states[i].accept_pool);
                        delete backend->slot_states[i].accept_pool;
                        backend->slot_states[i].accept_pool = nullptr;
                    }
                }
            }
        }
        if (backend->slot_states != nullptr && !leaked_for_inflight_irp) {
            for (uint32_t i = 0u; i < backend->cap; ++i) {
                close_accept_sock_if_any(backend->slot_states[i].read_ctx);
                close_accept_sock_if_any(backend->slot_states[i].write_ctx);
            }
        }
        if (backend->iocp != nullptr) {
            (void)::CloseHandle(backend->iocp);
            backend->iocp = nullptr;
        }
        if (!leaked_for_inflight_irp) {
            backend->wait_writable_count = 0u;
            delete[] backend->slot_states;
            delete[] backend->wait_writable_active;
            delete[] backend->writable_pfds;
            delete[] backend->writable_slots;
            delete backend;
        }
        winsock_release();
    }
    handle = kInvalidReactorHandle;
}

void backend_trigger_wake(ReactorBackend* /*backend*/, NativeReactorHandle handle) noexcept {
    if (!is_valid_reactor_handle(handle)) {
        return;
    }
    (void)::PostQueuedCompletionStatus(
        reinterpret_cast<HANDLE>(handle), 0u, kWakeCompletionKey, nullptr);
}

cxx::Status backend_on_register_fd(Reactor& /*r*/, ReactorBackend* b,
                                   uint32_t slot_idx, FdSlot& slot) noexcept {
    if (b == nullptr || b->iocp == nullptr || slot_idx >= b->cap) {
        return cxx::Error::invalid_arg;
    }
    HANDLE assoc = ::CreateIoCompletionPort(
        reinterpret_cast<HANDLE>(slot.fd), b->iocp, static_cast<ULONG_PTR>(slot_idx), 0u);
    if (assoc == nullptr) {
        const DWORD err = ::GetLastError();
        return (err == ERROR_NOT_ENOUGH_MEMORY) ? cxx::Error::no_mem : cxx::Error::invalid_arg;
    }
    IocpSlotState& islot = b->slot_states[slot_idx];
    remove_wait_writable_slot(*b, slot_idx);
    islot.inflight_mask = 0u;
    islot.closing = false;
    islot.closing_sock = INVALID_SOCKET;
    islot.read_ctx.op = nullptr;
    islot.read_ctx.kernel_inflight = false;
    islot.read_ctx.cancel_issued = false;
    islot.read_ctx.cancel_dequeued = false;
    islot.read_ctx.close_requested = false;
    islot.read_ctx.suspended_pause = false;
    islot.read_ctx.kernel_done = false;
    islot.write_ctx.op = nullptr;
    islot.write_ctx.kernel_inflight = false;
    islot.write_ctx.cancel_issued = false;
    islot.write_ctx.cancel_dequeued = false;
    islot.write_ctx.close_requested = false;
    islot.write_ctx.suspended_pause = false;
    islot.write_ctx.kernel_done = false;
    return cxx::Status::ok();
}

cxx::Status backend_configure_accept_depth(Reactor& /*r*/, ReactorBackend* b,
                                           uint32_t slot_idx, uint32_t gen,
                                           FdSlot& slot, uint16_t depth) noexcept {
    if (b == nullptr || slot_idx >= b->cap) {
        return cxx::Error::invalid_arg;
    }
    if (depth <= 1u) {
        return cxx::Status::ok();
    }
    if (depth > kMaxIocpAcceptDepth) {
        depth = kMaxIocpAcceptDepth;
    }
    IocpSlotState& islot = b->slot_states[slot_idx];
    if (islot.accept_pool != nullptr) {
        return cxx::Error::busy;
    }
    auto* pool = new (std::nothrow) IocpAcceptPool{};
    if (pool == nullptr) {
        return cxx::Error::no_mem;
    }
    pool->depth = depth;
    for (uint16_t i = 0u; i < depth; ++i) {
        pool->slots[i].slot_idx = slot_idx;
        pool->slots[i].op_gen = gen;
        pool->slots[i].dir = IocpDir::pre_accept;
        pool->slots[i].accept_sock = INVALID_SOCKET;
    }
    uint16_t posted = 0u;
    for (uint16_t i = 0u; i < depth; ++i) {
        if (submit_pre_accept_slot(*b, slot, *pool, i, gen)) {
            ++posted;
        }
    }
    if (posted == 0u) {
        delete pool;
        return cxx::Error::internal;
    }
    islot.accept_pool = pool;
    return cxx::Status::ok();
}

cxx::Status backend_close_fd(Reactor& r, ReactorBackend* b, uint32_t slot_idx, uint32_t gen) noexcept {
    FdSlot* const slot = r.get_slot(slot_idx, gen);
    if (slot == nullptr || b == nullptr) {
        return cxx::Error::invalid_arg;
    }
    const NativeSocket fd = slot->fd;
    const SOCKET sock = to_sock(fd);
    IocpSlotState& islot = b->slot_states[slot_idx];

    IoOpNode* const r_op = slot->read_op;
    IoOpNode* const w_op = slot->write_op;
    slot->read_op = nullptr;
    slot->write_op = nullptr;
    slot->fd = kInvalidSocket;
    slot->flags = 0u;
    slot->addr_family = 0u;
    slot->generation = next_slot_generation(gen);
    ReactorAccess::sub_active_fds(r, uint32_t{1u});

    if (islot.wait_writable_armed) {
        remove_wait_writable_slot(*b, slot_idx);
        islot.write_ctx.op = nullptr;
    }

    const bool r_inflight = islot.read_ctx.kernel_inflight;
    const bool w_inflight = islot.write_ctx.kernel_inflight;
    bool p_inflight = false;
    if (islot.accept_pool != nullptr) {
        IocpAcceptPool& pool = *islot.accept_pool;
        close_all_pool_accept_socks(pool);
        p_inflight = (pool.inflight_count > 0u);
        if (p_inflight) {
            for (uint16_t k = 0u; k < pool.depth; ++k) {
                if (pool.slots[k].kernel_inflight) {
                    pool.slots[k].close_requested = true;
                    pool.slots[k].cancel_issued = true;
                }
            }
        } else {
            delete islot.accept_pool;
            islot.accept_pool = nullptr;
        }
    }
    const bool r_pending = r_inflight || islot.read_ctx.kernel_done;
    const bool w_pending = w_inflight || islot.write_ctx.kernel_done;

    // Complete any non-pending op synchronously (including parked suspend_read or wait_writable).
    // Ops with kernel_done == true retain their cached Path-3 completion for drain_cancel_list().
    if (r_op != nullptr && !r_pending) {
        close_accept_sock_if_any(islot.read_ctx);
        islot.read_ctx.op = nullptr;
        islot.read_ctx.suspended_pause = false;
        ReactorAccess::complete_op_sync_in_close(r, r_op, WSAECANCELLED);
    } else if (!r_pending) {
        close_accept_sock_if_any(islot.read_ctx);
    }
    if (w_op != nullptr && !w_pending) {
        islot.write_ctx.op = nullptr;
        ReactorAccess::complete_op_sync_in_close(r, w_op, WSAECANCELLED);
    }

    if (r_pending || w_pending || p_inflight) {
        if (r_pending) {
            islot.read_ctx.close_requested = true;
            if (r_inflight) {
                islot.read_ctx.cancel_issued = true;
            }
        }
        if (w_pending) {
            islot.write_ctx.close_requested = true;
            if (w_inflight) {
                islot.write_ctx.cancel_issued = true;
            }
        }
        islot.closing = true;
        islot.closing_sock = sock;
        ++b->draining_slots;
        if (r_inflight || w_inflight || p_inflight) {
            (void)::CancelIoEx(reinterpret_cast<HANDLE>(sock), nullptr);
        }
    }

    int32_t close_err = 0;
    const cxx::Status cst = SocketApi::close_raw(fd, close_err);

    if (!islot.closing) {
        ReactorAccess::recycle_slot(r, slot_idx);
    }
    return cst;
}

cxx::Status backend_suspend_read(Reactor& r, ReactorBackend* b,
                                 uint32_t slot_idx, uint32_t /*gen*/, FdSlot& slot) noexcept {
    if ((slot.flags & kSlotReadSuspended) == 0u) {
        ReactorAccess::add_read_throttles(r, uint64_t{1u});
    }
    slot.flags = static_cast<uint8_t>(slot.flags | kSlotReadSuspended);
    if (b != nullptr && slot_idx < b->cap) {
        IocpOpContext& rctx = b->slot_states[slot_idx].read_ctx;
        if (rctx.kernel_inflight && !rctx.cancel_issued && !rctx.suspended_pause) {
            rctx.suspended_pause = true;
            (void)::CancelIoEx(reinterpret_cast<HANDLE>(to_sock(slot.fd)), &rctx.ov);
        }
    }
    return cxx::Status::ok();
}

cxx::Status backend_resume_read(Reactor& r, ReactorBackend* b,
                                uint32_t slot_idx, uint32_t /*gen*/, FdSlot& slot) noexcept {
    if ((slot.flags & kSlotReadSuspended) != 0u) {
        ReactorAccess::add_read_resumes(r, uint64_t{1u});
    }
    slot.flags = static_cast<uint8_t>(slot.flags & ~kSlotReadSuspended);
    if (b != nullptr && slot_idx < b->cap && slot.read_op != nullptr) {
        IocpSlotState& islot = b->slot_states[slot_idx];
        IocpOpContext& rctx = islot.read_ctx;
        IoOpNode* const op = slot.read_op;
        if (!rctx.kernel_inflight && !rctx.kernel_done &&
            op->state.load(std::memory_order_acquire) == static_cast<uint8_t>(IoOpState::armed)) {
            int32_t wsa_err = 0;
            if (submit_overlapped_op(*b, slot, rctx, op, wsa_err)) {
                rctx.kernel_inflight = true;
                islot.inflight_mask = static_cast<uint8_t>(islot.inflight_mask | kInflightReadBit);
            } else {
                uint8_t expected = static_cast<uint8_t>(IoOpState::armed);
                if (op->state.compare_exchange_strong(
                        expected, static_cast<uint8_t>(IoOpState::completed),
                        std::memory_order_acq_rel, std::memory_order_acquire)) {
                    rctx.op = nullptr;
                    ReactorAccess::complete_op_won_by_reactor(
                        r, slot, op, true, true, map_wsa_error(wsa_err), wsa_err, 0u, kInvalidSocket);
                }
            }
        }
    }
    return cxx::Status::ok();
}

bool backend_arm_op(Reactor& r, ReactorBackend* b,
                    uint32_t slot_idx, uint32_t gen, FdSlot& slot, IoOpNode* op) noexcept {
    if (b == nullptr || slot_idx >= b->cap) {
        op->has_error = true;
        op->result_err = cxx::Error::invalid_arg;
        op->state.store(static_cast<uint8_t>(IoOpState::retired), std::memory_order_release);
        return false;
    }

    const bool is_read = is_read_op(op->kind);
    IoOpNode** const slot_op = is_read ? &slot.read_op : &slot.write_op;
    IocpSlotState& islot = b->slot_states[slot_idx];
    IocpOpContext& ctx = is_read ? islot.read_ctx : islot.write_ctx;

    if (*slot_op != nullptr || ctx.kernel_inflight || ctx.op != nullptr) {
        op->has_error = true;
        op->result_err = cxx::Error::busy;
        op->state.store(static_cast<uint8_t>(IoOpState::retired), std::memory_order_release);
        return false;
    }

    if (op->cancel_token.valid() && op->cancel_token.is_cancelled()) {
        op->has_error = true;
        op->result_err = op->cancel_token.reason();
        op->state.store(static_cast<uint8_t>(IoOpState::retired), std::memory_order_release);
        return false;
    }

    op->reactor = &r;
    op->slot_idx = slot_idx;
    op->slot_gen = gen;
    op->state.store(static_cast<uint8_t>(IoOpState::armed), std::memory_order_release);
    *slot_op = op;
    ReactorAccess::add_active_ops(r, uint32_t{1u});

    if (op->kind == IoOpKind::accept && islot.accept_pool != nullptr) {
        IocpAcceptPool& pool = *islot.accept_pool;
        // Validate/post fallback AcceptEx BEFORE registering cancel_reg so a synchronous
        // failure can never race with cross-thread on_op_cancel_trampoline (RB-2).
        if (pool.ready_count == 0u && pool.inflight_count == 0u &&
            !submit_pre_accept_slot(*b, slot, pool, 0u, gen)) {
            *slot_op = nullptr;
            ReactorAccess::sub_active_ops(r, uint32_t{1u});
            op->has_error = true;
            op->result_err = cxx::Error::internal;
            op->state.store(static_cast<uint8_t>(IoOpState::retired), std::memory_order_release);
            return false;
        }
        if (op->cancel_token.valid()) {
            if (!op->cancel_reg.try_register(
                    op->cancel_token, &Reactor::on_op_cancel_trampoline, op)) {
                *slot_op = nullptr;
                ReactorAccess::sub_active_ops(r, uint32_t{1u});
                op->has_error = true;
                op->result_err = op->cancel_token.reason();
                op->state.store(static_cast<uint8_t>(IoOpState::retired), std::memory_order_release);
                return false;
            }
        }
        if (pool.ready_count > 0u) {
            const uint16_t p_idx = pool.ready_queue[pool.ready_head];
            pool.ready_head = static_cast<uint16_t>((pool.ready_head + 1u) % pool.depth);
            --pool.ready_count;
            IocpOpContext& pctx = pool.slots[p_idx];
            uint8_t expected = static_cast<uint8_t>(IoOpState::armed);
            if (op->state.compare_exchange_strong(
                    expected, static_cast<uint8_t>(IoOpState::completed),
                    std::memory_order_acq_rel, std::memory_order_acquire)) {
                apply_completion_outcome(r, *b, pctx, op, 0u, 0, 0u, false);
            } else {
                close_accept_sock_if_any(pctx);
            }
            (void)submit_pre_accept_slot(*b, slot, pool, p_idx, gen);
            return true;
        }
        return true;
    }

    if (op->kind == IoOpKind::wait_readable && (slot.flags & kSlotIsUdp) != 0u) {
        // Fast-probe UDP readability with 0ms WSAPoll(POLLIN) so pre-buffered datagrams
        // complete synchronously with zero IRPs (avoiding 0-byte MSG_PEEK WSAEMSGSIZE overhead).
        WSAPOLLFD pfd{};
        pfd.fd = to_sock(slot.fd);
        pfd.events = POLLIN;
        const int prc = ::WSAPoll(&pfd, 1u, 0);
        if (prc > 0) {
            const SHORT rev = pfd.revents;
            if ((rev & POLLNVAL) != 0) {
                *slot_op = nullptr;
                ReactorAccess::sub_active_ops(r, uint32_t{1u});
                op->has_error = true;
                op->result_err = cxx::Error::invalid_arg;
                op->result_os_err = WSAEBADF;
                op->state.store(static_cast<uint8_t>(IoOpState::retired), std::memory_order_release);
                return false;
            }
            if ((rev & (POLLIN | POLLERR | POLLHUP)) != 0) {
                *slot_op = nullptr;
                ReactorAccess::sub_active_ops(r, uint32_t{1u});
                op->has_error = false;
                op->result_err = cxx::Error::internal;
                op->result_os_err = 0;
                op->result_bytes = 0u;
                op->state.store(static_cast<uint8_t>(IoOpState::retired), std::memory_order_release);
                return false;
            }
        }
    }

    if (op->kind == IoOpKind::wait_writable) {
        // Probe immediately with 0ms WSAPoll (avoids Win32 0-byte WSASend immediate-completion bug).
        WSAPOLLFD pfd{};
        pfd.fd = to_sock(slot.fd);
        pfd.events = POLLOUT;
        const int prc = ::WSAPoll(&pfd, 1u, 0);
        if (prc > 0) {
            const SHORT rev = pfd.revents;
            bool ready = false;
            bool has_err = false;
            cxx::Error err = cxx::Error::internal;
            int32_t os_err = 0;
            if ((rev & POLLNVAL) != 0) {
                ready = true;
                has_err = true;
                err = cxx::Error::invalid_arg;
                os_err = WSAEBADF;
            } else if ((rev & (POLLOUT | POLLERR)) != 0) {
                ready = true;
            } else if ((rev & POLLHUP) != 0) {
                int32_t so_err = 0;
                const cxx::Status sst = SocketApi::check_so_error(slot.fd, so_err);
                if (!sst.has_value()) {
                    ready = true;
                    has_err = true;
                    err = sst.error();
                    os_err = so_err;
                }
            }
            if (ready) {
                *slot_op = nullptr;
                ReactorAccess::sub_active_ops(r, uint32_t{1u});
                op->has_error = has_err;
                op->result_err = err;
                op->result_os_err = os_err;
                op->state.store(static_cast<uint8_t>(IoOpState::retired), std::memory_order_release);
                return false;
            }
        }
        reset_ctx_for_submit(ctx, gen);
        ctx.op = op;
        if (op->cancel_token.valid()) {
            if (!op->cancel_reg.try_register(
                    op->cancel_token, &Reactor::on_op_cancel_trampoline, op)) {
                ctx.op = nullptr;
                *slot_op = nullptr;
                ReactorAccess::sub_active_ops(r, uint32_t{1u});
                op->has_error = true;
                op->result_err = op->cancel_token.reason();
                op->state.store(static_cast<uint8_t>(IoOpState::retired), std::memory_order_release);
                return false;
            }
        }
        add_wait_writable_slot(*b, slot_idx);
        return true;
    }

    int32_t wsa_err = 0;
    if (!submit_overlapped_op(*b, slot, ctx, op, wsa_err)) {
        // Synchronous hard error: zero kernel IRP posted and cancel_reg not yet registered.
        *slot_op = nullptr;
        ReactorAccess::sub_active_ops(r, uint32_t{1u});
        op->has_error = true;
        op->result_err = map_wsa_error(wsa_err);
        op->result_os_err = wsa_err;
        op->state.store(static_cast<uint8_t>(IoOpState::retired), std::memory_order_release);
        return false;
    }

    const uint8_t dir_bit = is_read ? kInflightReadBit : kInflightWriteBit;
    ctx.kernel_inflight = true;
    islot.inflight_mask = static_cast<uint8_t>(islot.inflight_mask | dir_bit);
    ctx.op = op;
    if (is_read) {
        slot.flags = static_cast<uint8_t>(slot.flags & ~kSlotReadSuspended);
    }

    // Register cancel callback strictly AFTER kernel owns &ctx.ov.
    if (op->cancel_token.valid()) {
        if (!op->cancel_reg.try_register(
                op->cancel_token, &Reactor::on_op_cancel_trampoline, op)) {
            // Token cancelled concurrently during WinSock call: cancel IRP and stay suspended
            // until the completion packet arrives (NEVER free op/buffer while kernel owns IRP!).
            op->state.store(static_cast<uint8_t>(IoOpState::cancelled), std::memory_order_release);
            op->has_error = true;
            op->result_err = op->cancel_token.reason();
            ctx.cancel_issued = true;
            ctx.cancel_dequeued = true; // Never pushed onto cancel_head_.
            (void)::CancelIoEx(reinterpret_cast<HANDLE>(to_sock(slot.fd)), &ctx.ov);
        }
    }
    return true;
}

std::size_t backend_drain_cancel_list(Reactor& r, ReactorBackend* b, IoOpNode* fifo_head) noexcept {
    FdSlot* const slots = ReactorAccess::slots(r);
    const uint32_t cap = ReactorAccess::slot_cap(r);
    std::size_t count = 0u;
    IoOpNode* rev = fifo_head;
    while (rev != nullptr) {
        IoOpNode* const op = rev;
        rev = op->next_cancel;
        op->next_cancel = nullptr;

        op->cancel_reg.unregister();

        if (b == nullptr || op->slot_idx >= cap) {
            op->state.store(static_cast<uint8_t>(IoOpState::retired), std::memory_order_release);
            ReactorAccess::sub_active_ops(r, uint32_t{1u});
            ReactorAccess::add_ops_cancelled(r, uint64_t{1u});
            ++count;
            op->dispatch_completion();
            continue;
        }

        IocpSlotState& islot = b->slot_states[op->slot_idx];
        const bool is_read = is_read_op(op->kind);
        IocpOpContext& ctx = is_read ? islot.read_ctx : islot.write_ctx;

        // Wait-writable has no kernel IRP in flight.
        if (op->kind == IoOpKind::wait_writable && islot.wait_writable_armed && ctx.op == op) {
            remove_wait_writable_slot(*b, op->slot_idx);
            ctx.op = nullptr;
            unlink_slot_op_if_matching(r, op->slot_idx, op->slot_gen, op);
            op->state.store(static_cast<uint8_t>(IoOpState::retired), std::memory_order_release);
            ReactorAccess::sub_active_ops(r, uint32_t{1u});
            ReactorAccess::add_ops_cancelled(r, uint64_t{1u});
            ++count;
            op->dispatch_completion();
            continue;
        }

        // If this op belongs to an older generation that already closed/retired (non-inflight), retire cleanly.
        if (ctx.op != op) {
            unlink_slot_op_if_matching(r, op->slot_idx, op->slot_gen, op);
            op->state.store(static_cast<uint8_t>(IoOpState::retired), std::memory_order_release);
            ReactorAccess::sub_active_ops(r, uint32_t{1u});
            ReactorAccess::add_ops_cancelled(r, uint64_t{1u});
            ++count;
            op->dispatch_completion();
            continue;
        }

        ctx.cancel_dequeued = true;

        if (ctx.kernel_inflight) {
            // Path 2: Kernel still owns &ctx.ov + user buffer. Issue CancelIoEx and WAIT for GQCSEx!
            if (!ctx.cancel_issued && !ctx.close_requested && slots != nullptr) {
                FdSlot& slot = slots[op->slot_idx];
                if ((slot.flags & kSlotInUse) != 0u && slot.generation == op->slot_gen &&
                    is_valid_socket(slot.fd)) {
                    ctx.cancel_issued = true;
                    (void)::CancelIoEx(reinterpret_cast<HANDLE>(to_sock(slot.fd)), &ctx.ov);
                }
            }
            continue;
        }

        if (ctx.kernel_done) {
            // Path 3: GQCSEx arrived BEFORE drain_cancel_list() popped `op`. Retire with cached result.
            const uint32_t tx = ctx.completed_bytes;
            const int32_t wsa_err = ctx.completed_wsa_err;
            const uint16_t cflags = ctx.completed_flags;
            apply_completion_outcome(r, *b, ctx, op, tx, wsa_err, cflags, true);
            ++count;
            continue;
        }

        // Parked mid-op suspend_read() op (no kernel IRP in flight).
        close_accept_sock_if_any(ctx);
        ctx.op = nullptr;
        ctx.suspended_pause = false;
        ctx.cancel_dequeued = false;
        unlink_slot_op_if_matching(r, op->slot_idx, op->slot_gen, op);
        op->state.store(static_cast<uint8_t>(IoOpState::retired), std::memory_order_release);
        ReactorAccess::sub_active_ops(r, uint32_t{1u});
        ReactorAccess::add_ops_cancelled(r, uint64_t{1u});
        ++count;
        op->dispatch_completion();
    }
    return count;
}

cxx::Expected<std::size_t, cxx::Error> backend_wait_and_dispatch(
    Reactor& r, ReactorBackend* b, int64_t timeout_ms) noexcept {
    if (b == nullptr || b->iocp == nullptr) {
        return cxx::Error::invalid_arg;
    }

    std::size_t dispatched = 0u;

    // Poll any direct async_wait_writable() sockets without spinning or extra threads.
    if (b->wait_writable_count > 0u) {
        dispatched += poll_wait_writable_nonblock(r, *b);
        if (dispatched > 0u) {
            timeout_ms = 0;
        }
    }

    const bool bounded_for_ww = (b->wait_writable_count > 0u && timeout_ms != 0);
    if (bounded_for_ww) {
        const uint64_t now0 = slc_monotonic_now_ns();
        const uint64_t deadline_ns =
            (timeout_ms < 0)
                ? std::numeric_limits<uint64_t>::max()
                : (now0 + (static_cast<uint64_t>(timeout_ms) > (std::numeric_limits<uint64_t>::max() - now0) / 1000000ULL
                               ? (std::numeric_limits<uint64_t>::max() - now0)
                               : static_cast<uint64_t>(timeout_ms) * 1000000ULL));
        for (;;) {
            ULONG removed = 0u;
            const BOOL ok = ::GetQueuedCompletionStatusEx(
                b->iocp, b->entries, static_cast<ULONG>(kPollEventBatchSize), &removed, 1u, FALSE);
            ReactorAccess::add_polls(r, uint64_t{1u});
            if (ok) {
                for (ULONG i = 0u; i < removed; ++i) {
                    handle_iocp_entry(r, *b, b->entries[i]);
                    ++dispatched;
                }
                break;
            }
            const DWORD err = ::GetLastError();
            if (err != WAIT_TIMEOUT) {
                return cxx::Error::internal;
            }
            const std::size_t ww = poll_wait_writable_nonblock(r, *b);
            if (ww > 0u) {
                dispatched += ww;
                break;
            }
            if (b->wait_writable_count == 0u || slc_monotonic_now_ns() >= deadline_ns) {
                break;
            }
        }
        if (dispatched > 0u) {
            ReactorAccess::add_events_dispatched(r, static_cast<uint64_t>(dispatched));
        }
        return dispatched;
    }

    DWORD timeout_dw = 0u;
    if (timeout_ms < 0) {
        timeout_dw = INFINITE;
    } else if (timeout_ms >= static_cast<int64_t>(INFINITE)) {
        timeout_dw = INFINITE - 1u;
    } else {
        timeout_dw = static_cast<DWORD>(timeout_ms);
    }

    ULONG removed = 0u;
    const BOOL ok = ::GetQueuedCompletionStatusEx(
        b->iocp, b->entries, static_cast<ULONG>(kPollEventBatchSize), &removed, timeout_dw, FALSE);
    if (!ok) {
        const DWORD err = ::GetLastError();
        if (err == WAIT_TIMEOUT) {
            ReactorAccess::add_polls(r, uint64_t{1u});
            return dispatched;
        }
        return cxx::Error::internal;
    }
    ReactorAccess::add_polls(r, uint64_t{1u});

    for (ULONG i = 0u; i < removed; ++i) {
        handle_iocp_entry(r, *b, b->entries[i]);
        ++dispatched;
    }
    if (dispatched > 0u) {
        ReactorAccess::add_events_dispatched(r, static_cast<uint64_t>(dispatched));
    }
    return dispatched;
}

bool backend_has_draining_slots(const ReactorBackend* b) noexcept {
    return (b != nullptr) && (b->draining_slots != 0u);
}

} // namespace detail
} // namespace net
} // namespace sluice
