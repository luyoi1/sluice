#include "net_internal.h"
#include <sluice/net/reactor.hpp>

#include <climits>
#include <cstdint>
#include <limits>
#include <new>

namespace sluice {
namespace net {
namespace detail {

struct ReactorBackend {
    SOCKET     wake_rx = INVALID_SOCKET;
    SOCKET     wake_tx = INVALID_SOCKET;
    uint32_t   cap = 0u;
    WSAPOLLFD* poll_fds = nullptr;      // size cap + 1 (index 0 = wake_rx)
    uint32_t*  poll_slot_idx = nullptr; // size cap + 1
    uint32_t*  poll_slot_gen = nullptr; // size cap + 1
    uint32_t*  active_slots = nullptr;  // size cap (compact active slot indices)
    uint32_t   active_count = 0u;
};

namespace {

[[nodiscard]] inline SOCKET to_sock(NativeSocket s) noexcept {
    return is_valid_socket(s) ? static_cast<SOCKET>(s) : INVALID_SOCKET;
}

[[nodiscard]] inline NativeSocket from_sock(SOCKET s) noexcept {
    return (s == INVALID_SOCKET) ? kInvalidSocket : static_cast<NativeSocket>(s);
}

bool create_loopback_wake_pair(SOCKET& out_rx, SOCKET& out_tx, int32_t& out_os_err) noexcept {
    out_rx = INVALID_SOCKET;
    out_tx = INVALID_SOCKET;

    SOCKET listener = ::WSASocketW(AF_INET, SOCK_STREAM, IPPROTO_TCP, nullptr, 0u,
                                   WSA_FLAG_OVERLAPPED | WSA_FLAG_NO_HANDLE_INHERIT);
    if (listener == INVALID_SOCKET) {
        listener = ::WSASocketW(AF_INET, SOCK_STREAM, IPPROTO_TCP, nullptr, 0u, WSA_FLAG_OVERLAPPED);
    }
    if (listener == INVALID_SOCKET) {
        out_os_err = ::WSAGetLastError();
        return false;
    }
    if (!set_socket_nonblock_and_noinherit(listener, out_os_err)) {
        (void)::closesocket(listener);
        return false;
    }

    struct sockaddr_in sin{};
    sin.sin_family = AF_INET;
    sin.sin_addr.s_addr = ::htonl(INADDR_LOOPBACK);
    sin.sin_port = 0u;
    if (::bind(listener, reinterpret_cast<const struct sockaddr*>(&sin), static_cast<int>(sizeof(sin))) == SOCKET_ERROR ||
        ::listen(listener, 1) == SOCKET_ERROR) {
        out_os_err = ::WSAGetLastError();
        (void)::closesocket(listener);
        return false;
    }

    int addr_len = static_cast<int>(sizeof(sin));
    if (::getsockname(listener, reinterpret_cast<struct sockaddr*>(&sin), &addr_len) == SOCKET_ERROR) {
        out_os_err = ::WSAGetLastError();
        (void)::closesocket(listener);
        return false;
    }

    SOCKET tx = ::WSASocketW(AF_INET, SOCK_STREAM, IPPROTO_TCP, nullptr, 0u,
                             WSA_FLAG_OVERLAPPED | WSA_FLAG_NO_HANDLE_INHERIT);
    if (tx == INVALID_SOCKET) {
        tx = ::WSASocketW(AF_INET, SOCK_STREAM, IPPROTO_TCP, nullptr, 0u, WSA_FLAG_OVERLAPPED);
    }
    if (tx == INVALID_SOCKET) {
        out_os_err = ::WSAGetLastError();
        (void)::closesocket(listener);
        return false;
    }
    if (!set_socket_nonblock_and_noinherit(tx, out_os_err)) {
        (void)::closesocket(tx);
        (void)::closesocket(listener);
        return false;
    }

    const int crc = ::connect(tx, reinterpret_cast<const struct sockaddr*>(&sin), static_cast<int>(sizeof(sin)));
    if (crc == SOCKET_ERROR) {
        const int err = ::WSAGetLastError();
        if (err != WSAEWOULDBLOCK && err != WSAEINPROGRESS && err != WSAEALREADY) {
            out_os_err = err;
            (void)::closesocket(tx);
            (void)::closesocket(listener);
            return false;
        }
    }

    struct sockaddr_in tx_local{};
    int tx_local_len = static_cast<int>(sizeof(tx_local));
    if (::getsockname(tx, reinterpret_cast<struct sockaddr*>(&tx_local), &tx_local_len) == SOCKET_ERROR ||
        tx_local.sin_family != AF_INET || tx_local.sin_port == 0u) {
        out_os_err = ::WSAGetLastError();
        if (out_os_err == 0) {
            out_os_err = WSAEADDRNOTAVAIL;
        }
        (void)::closesocket(tx);
        (void)::closesocket(listener);
        return false;
    }

    SOCKET rx = INVALID_SOCKET;
    const uint64_t deadline_ns = slc_monotonic_now_ns() + 1000000000ULL;
    for (;;) {
        const uint64_t now = slc_monotonic_now_ns();
        if (now >= deadline_ns) {
            out_os_err = WSAETIMEDOUT;
            (void)::closesocket(tx);
            (void)::closesocket(listener);
            return false;
        }
        const uint64_t rem_ms_u64 = (deadline_ns - now + 999999ULL) / 1000000ULL;
        const int rem_ms = (rem_ms_u64 > 1000ULL) ? 1000 : static_cast<int>(rem_ms_u64);
        WSAPOLLFD pfd{};
        pfd.fd = listener;
        pfd.events = POLLIN;
        const int prc = ::WSAPoll(&pfd, 1u, rem_ms);
        if (prc <= 0) {
            out_os_err = (prc < 0) ? ::WSAGetLastError() : WSAETIMEDOUT;
            (void)::closesocket(tx);
            (void)::closesocket(listener);
            return false;
        }

        struct sockaddr_in peer{};
        int peer_len = static_cast<int>(sizeof(peer));
        SOCKET cand = ::accept(listener, reinterpret_cast<struct sockaddr*>(&peer), &peer_len);
        if (cand == INVALID_SOCKET) {
            const int aerr = ::WSAGetLastError();
            if (aerr == WSAEWOULDBLOCK) {
                continue;
            }
            out_os_err = aerr;
            (void)::closesocket(tx);
            (void)::closesocket(listener);
            return false;
        }
        // Validate accepted peer matches tx's exact loopback IP + ephemeral port
        // to reject any unrelated local process connecting to the temporary listener.
        if (peer_len >= static_cast<int>(sizeof(peer)) &&
            peer.sin_family == AF_INET &&
            peer.sin_addr.s_addr == tx_local.sin_addr.s_addr &&
            peer.sin_port == tx_local.sin_port) {
            rx = cand;
            break;
        }
        (void)::closesocket(cand);
    }
    (void)::closesocket(listener);
    if (!set_socket_nonblock_and_noinherit(rx, out_os_err)) {
        (void)::closesocket(rx);
        (void)::closesocket(tx);
        return false;
    }

    const BOOL one = TRUE;
    (void)::setsockopt(tx, IPPROTO_TCP, TCP_NODELAY, reinterpret_cast<const char*>(&one), sizeof(one));
    (void)::setsockopt(rx, IPPROTO_TCP, TCP_NODELAY, reinterpret_cast<const char*>(&one), sizeof(one));

    out_rx = rx;
    out_tx = tx;
    out_os_err = 0;
    return true;
}

bool handle_read_ready(Reactor& r, FdSlot& slot) noexcept {
    IoOpNode* const op = slot.read_op;
    if (op == nullptr) {
        return false;
    }
    if (op->state.load(std::memory_order_acquire) != static_cast<uint8_t>(IoOpState::armed)) {
        return false;
    }

    if (op->kind == IoOpKind::wait_readable) {
        uint8_t expected = static_cast<uint8_t>(IoOpState::armed);
        if (op->state.compare_exchange_strong(
                expected, static_cast<uint8_t>(IoOpState::completed),
                std::memory_order_acq_rel, std::memory_order_acquire)) {
            ReactorAccess::complete_op_won_by_reactor(
                r, slot, op, true, false, cxx::Error::internal, 0, 0u, kInvalidSocket);
            return true;
        }
        return false;
    }

    if (op->kind == IoOpKind::accept) {
        auto* peer_ep = static_cast<Endpoint*>(op->buf_ptr);
        const bool nodelay = (op->flags & 1u) != 0u;
        const SocketResult sr = SocketApi::accept_nonblock(slot.fd, peer_ep, nodelay);
        if (sr.has_error && sr.err == cxx::Error::busy) {
            return false;
        }
        uint8_t expected = static_cast<uint8_t>(IoOpState::armed);
        if (op->state.compare_exchange_strong(
                expected, static_cast<uint8_t>(IoOpState::completed),
                std::memory_order_acq_rel, std::memory_order_acquire)) {
            ReactorAccess::complete_op_won_by_reactor(
                r, slot, op, true, sr.has_error, sr.err, sr.os_err, 0u, sr.fd);
            return true;
        } else if (!sr.has_error && is_valid_socket(sr.fd)) {
            int32_t close_err = 0;
            (void)SocketApi::close_raw(sr.fd, close_err);
        }
        return false;
    }

    if (op->kind == IoOpKind::accept_uds) {
        auto* peer_addr = static_cast<UnixAddress*>(op->addr_ptr);
        const SocketResult sr = SocketApi::accept_uds_nonblock(slot.fd, peer_addr);
        if (sr.has_error && sr.err == cxx::Error::busy) {
            return false;
        }
        uint8_t expected = static_cast<uint8_t>(IoOpState::armed);
        if (op->state.compare_exchange_strong(
                expected, static_cast<uint8_t>(IoOpState::completed),
                std::memory_order_acq_rel, std::memory_order_acquire)) {
            ReactorAccess::complete_op_won_by_reactor(
                r, slot, op, true, sr.has_error, sr.err, sr.os_err, 0u, sr.fd);
            return true;
        } else if (!sr.has_error && is_valid_socket(sr.fd)) {
            int32_t close_err = 0;
            (void)SocketApi::close_raw(sr.fd, close_err);
        }
        return false;
    }

    if (op->kind == IoOpKind::recv_from) {
        SocketAddr local_peer{};
        bool local_trunc = false;
        int32_t os_err = 0;
        auto rr = SocketApi::recvfrom_nonblock(
            slot.fd, op->buf_ptr, op->buf_len, local_peer, local_trunc, os_err);
        if (!rr.has_value() && rr.error() == cxx::Error::busy) {
            return false;
        }
        const bool has_err = !rr.has_value();
        const cxx::Error local_err = has_err ? rr.error() : cxx::Error::internal;
        const std::size_t local_bytes = has_err ? 0u : *rr;
        const uint16_t local_flags = local_trunc ? kIoResultFlagTruncated : 0u;
        if (!has_err && local_bytes > 0u) {
            r.record_bytes_read(local_bytes);
        }

        uint8_t expected = static_cast<uint8_t>(IoOpState::armed);
        if (op->state.compare_exchange_strong(
                expected, static_cast<uint8_t>(IoOpState::completed),
                std::memory_order_acq_rel, std::memory_order_acquire)) {
            if (!has_err && op->addr_ptr != nullptr) {
                *static_cast<SocketAddr*>(op->addr_ptr) = local_peer;
            }
            ReactorAccess::complete_op_won_by_reactor(
                r, slot, op, true, has_err, local_err, os_err, local_bytes, kInvalidSocket, local_flags);
            return true;
        } else if (!has_err) {
            if (op->addr_ptr != nullptr) {
                *static_cast<SocketAddr*>(op->addr_ptr) = local_peer;
            }
            op->result_flags = local_flags;
            op->result_bytes = local_bytes;
            op->io_transferred_before_cancel = true;
        }
        return false;
    }

    if (op->kind == IoOpKind::read) {
        int32_t os_err = 0;
        auto rr = SocketApi::recv_nonblock(slot.fd, op->buf_ptr, op->buf_len, os_err);
        if (!rr.has_value() && rr.error() == cxx::Error::busy) {
            return false;
        }
        const bool has_err = !rr.has_value();
        const cxx::Error local_err = has_err ? rr.error() : cxx::Error::internal;
        const std::size_t local_bytes = has_err ? 0u : *rr;
        if (!has_err && local_bytes > 0u) {
            r.record_bytes_read(local_bytes);
        }

        uint8_t expected = static_cast<uint8_t>(IoOpState::armed);
        if (op->state.compare_exchange_strong(
                expected, static_cast<uint8_t>(IoOpState::completed),
                std::memory_order_acq_rel, std::memory_order_acquire)) {
            ReactorAccess::complete_op_won_by_reactor(
                r, slot, op, true, has_err, local_err, os_err, local_bytes, kInvalidSocket);
            return true;
        } else if (!has_err && local_bytes > 0u) {
            op->result_bytes = local_bytes;
            op->io_transferred_before_cancel = true;
        }
    }
    return false;
}

bool handle_write_ready(Reactor& r, FdSlot& slot, bool hup_only) noexcept {
    IoOpNode* const op = slot.write_op;
    if (op == nullptr) {
        return false;
    }
    if (op->state.load(std::memory_order_acquire) != static_cast<uint8_t>(IoOpState::armed)) {
        return false;
    }

    // WSAPoll reports POLLHUP on peer half-close (SD_SEND) AND on some full closes.
    // On hup_only (no POLLOUT/POLLERR) for non-connect writes, fail immediately if
    // SO_ERROR != 0; otherwise fall through and attempt the non-blocking send so a
    // fully closed peer is detected immediately while a half-closed peer with a full
    // send buffer returns Error::busy (handled by wake-only backoff in wait_and_dispatch).
    if (hup_only && op->kind != IoOpKind::connect && op->kind != IoOpKind::connect_uds) {
        int32_t so_err = 0;
        const cxx::Status sst = SocketApi::check_so_error(slot.fd, so_err);
        if (!sst.has_value()) {
            uint8_t expected = static_cast<uint8_t>(IoOpState::armed);
            if (op->state.compare_exchange_strong(
                    expected, static_cast<uint8_t>(IoOpState::completed),
                    std::memory_order_acq_rel, std::memory_order_acquire)) {
                ReactorAccess::complete_op_won_by_reactor(
                    r, slot, op, false, true, sst.error(), so_err, 0u, kInvalidSocket);
                return true;
            }
            return false;
        }
    }

    if (op->kind == IoOpKind::wait_writable) {
        if (hup_only) {
            return false;
        }
        uint8_t expected = static_cast<uint8_t>(IoOpState::armed);
        if (op->state.compare_exchange_strong(
                expected, static_cast<uint8_t>(IoOpState::completed),
                std::memory_order_acq_rel, std::memory_order_acquire)) {
            ReactorAccess::complete_op_won_by_reactor(
                r, slot, op, false, false, cxx::Error::internal, 0, 0u, kInvalidSocket);
            return true;
        }
        return false;
    }

    if (op->kind == IoOpKind::connect || op->kind == IoOpKind::connect_uds) {
        int32_t os_err = 0;
        const cxx::Status cst = SocketApi::check_so_error(slot.fd, os_err);
        const bool has_err = !cst.has_value();
        const cxx::Error local_err = has_err ? cst.error() : cxx::Error::internal;
        uint8_t expected = static_cast<uint8_t>(IoOpState::armed);
        if (op->state.compare_exchange_strong(
                expected, static_cast<uint8_t>(IoOpState::completed),
                std::memory_order_acq_rel, std::memory_order_acquire)) {
            ReactorAccess::complete_op_won_by_reactor(
                r, slot, op, false, has_err, local_err, os_err, 0u, kInvalidSocket);
            return true;
        }
        return false;
    }

    if (op->kind == IoOpKind::send_to) {
        if (op->addr_ptr == nullptr) {
            uint8_t expected = static_cast<uint8_t>(IoOpState::armed);
            if (op->state.compare_exchange_strong(
                    expected, static_cast<uint8_t>(IoOpState::completed),
                    std::memory_order_acq_rel, std::memory_order_acquire)) {
                ReactorAccess::complete_op_won_by_reactor(
                    r, slot, op, false, true, cxx::Error::invalid_arg, WSAEINVAL, 0u, kInvalidSocket);
                return true;
            }
            return false;
        }
        const SocketAddr peer = *static_cast<const SocketAddr*>(op->addr_ptr);
        int32_t os_err = 0;
        auto wr = SocketApi::sendto_nonblock(slot.fd, op->buf_ptr, op->buf_len, peer, os_err);
        if (!wr.has_value() && wr.error() == cxx::Error::busy) {
            return false;
        }
        const bool has_err = !wr.has_value();
        const cxx::Error local_err = has_err ? wr.error() : cxx::Error::internal;
        const std::size_t local_bytes = has_err ? 0u : *wr;
        if (!has_err && local_bytes > 0u) {
            r.record_bytes_written(local_bytes);
        }

        uint8_t expected = static_cast<uint8_t>(IoOpState::armed);
        if (op->state.compare_exchange_strong(
                expected, static_cast<uint8_t>(IoOpState::completed),
                std::memory_order_acq_rel, std::memory_order_acquire)) {
            ReactorAccess::complete_op_won_by_reactor(
                r, slot, op, false, has_err, local_err, os_err, local_bytes, kInvalidSocket);
            return true;
        } else if (!has_err) {
            op->result_bytes = local_bytes;
            op->io_transferred_before_cancel = true;
        }
        return false;
    }

    if (op->kind == IoOpKind::writev) {
        int32_t os_err = 0;
        auto wr = SocketApi::writev_nonblock(
            slot.fd, static_cast<const IoVec*>(op->buf_ptr), op->buf_len, os_err);
        if (!wr.has_value() && wr.error() == cxx::Error::busy) {
            return false;
        }
        const bool has_err = !wr.has_value();
        const cxx::Error local_err = has_err ? wr.error() : cxx::Error::internal;
        const std::size_t local_bytes = has_err ? 0u : *wr;
        if (!has_err && local_bytes > 0u) {
            r.record_bytes_written(local_bytes);
        }

        uint8_t expected = static_cast<uint8_t>(IoOpState::armed);
        if (op->state.compare_exchange_strong(
                expected, static_cast<uint8_t>(IoOpState::completed),
                std::memory_order_acq_rel, std::memory_order_acquire)) {
            ReactorAccess::complete_op_won_by_reactor(
                r, slot, op, false, has_err, local_err, os_err, local_bytes, kInvalidSocket);
            return true;
        } else if (!has_err && local_bytes > 0u) {
            op->result_bytes = local_bytes;
            op->io_transferred_before_cancel = true;
        }
        return false;
    }

    if (op->kind == IoOpKind::write) {
        int32_t os_err = 0;
        auto wr = SocketApi::send_nonblock(slot.fd, op->buf_ptr, op->buf_len, os_err);
        if (!wr.has_value() && wr.error() == cxx::Error::busy) {
            return false;
        }
        const bool has_err = !wr.has_value();
        const cxx::Error local_err = has_err ? wr.error() : cxx::Error::internal;
        const std::size_t local_bytes = has_err ? 0u : *wr;
        if (!has_err && local_bytes > 0u) {
            r.record_bytes_written(local_bytes);
        }

        uint8_t expected = static_cast<uint8_t>(IoOpState::armed);
        if (op->state.compare_exchange_strong(
                expected, static_cast<uint8_t>(IoOpState::completed),
                std::memory_order_acq_rel, std::memory_order_acquire)) {
            ReactorAccess::complete_op_won_by_reactor(
                r, slot, op, false, has_err, local_err, os_err, local_bytes, kInvalidSocket);
            return true;
        } else if (!has_err && local_bytes > 0u) {
            op->result_bytes = local_bytes;
            op->io_transferred_before_cancel = true;
        }
    }
    return false;
}

} // namespace

ReactorBackendKind backend_kind() noexcept {
    return ReactorBackendKind::wsapoll;
}

const char* backend_name() noexcept {
    return "wsapoll";
}

bool backend_uses_proactor_connect() noexcept {
    return false;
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
    b->poll_fds = new (std::nothrow) WSAPOLLFD[static_cast<std::size_t>(cap) + 1u]{};
    b->poll_slot_idx = new (std::nothrow) uint32_t[static_cast<std::size_t>(cap) + 1u]{};
    b->poll_slot_gen = new (std::nothrow) uint32_t[static_cast<std::size_t>(cap) + 1u]{};
    b->active_slots = new (std::nothrow) uint32_t[cap]{};
    if (b->poll_fds == nullptr || b->poll_slot_idx == nullptr ||
        b->poll_slot_gen == nullptr || b->active_slots == nullptr) {
        delete[] b->poll_fds;
        delete[] b->poll_slot_idx;
        delete[] b->poll_slot_gen;
        delete[] b->active_slots;
        delete b;
        winsock_release();
        return cxx::Error::no_mem;
    }

    int32_t pair_err = 0;
    if (!create_loopback_wake_pair(b->wake_rx, b->wake_tx, pair_err)) {
        delete[] b->poll_fds;
        delete[] b->poll_slot_idx;
        delete[] b->poll_slot_gen;
        delete[] b->active_slots;
        delete b;
        winsock_release();
        return map_wsa_error(pair_err);
    }

    b->poll_fds[0].fd = b->wake_rx;
    b->poll_fds[0].events = POLLIN;
    b->poll_fds[0].revents = 0;
    b->poll_slot_idx[0] = kInvalidSlot;
    b->poll_slot_gen[0] = 0u;
    b->active_count = 0u;

    out_backend = b;
    out_handle = from_sock(b->wake_rx);
    return cxx::Status::ok();
}

void backend_destroy(Reactor& r, ReactorBackend* backend,
                     NativeReactorHandle& handle,
                     bool fork_poisoned) noexcept {
    if (backend != nullptr) {
        if (!fork_poisoned && backend->active_slots != nullptr) {
            FdSlot* const slots = ReactorAccess::slots(r);
            const uint32_t cap = ReactorAccess::slot_cap(r);
            if (slots != nullptr) {
                auto retire_op = [](IoOpNode*& op) noexcept {
                    if (op != nullptr) {
                        IoOpNode* const node = op;
                        op = nullptr;
                        node->cancel_reg.unregister();
                        node->has_error = true;
                        node->result_err = cxx::Error::cancelled;
                        node->result_os_err = WSAECANCELLED;
                        node->state.store(static_cast<uint8_t>(IoOpState::retired), std::memory_order_release);
                    }
                };
                for (uint32_t i = 0u; i < backend->active_count; ++i) {
                    const uint32_t sidx = backend->active_slots[i];
                    if (sidx < cap) {
                        retire_op(slots[sidx].read_op);
                        retire_op(slots[sidx].write_op);
                    }
                }
            }
        }
        if (backend->wake_rx != INVALID_SOCKET) {
            (void)::closesocket(backend->wake_rx);
            backend->wake_rx = INVALID_SOCKET;
        }
        if (backend->wake_tx != INVALID_SOCKET) {
            (void)::closesocket(backend->wake_tx);
            backend->wake_tx = INVALID_SOCKET;
        }
        delete[] backend->poll_fds;
        delete[] backend->poll_slot_idx;
        delete[] backend->poll_slot_gen;
        delete[] backend->active_slots;
        delete backend;
        winsock_release();
    }
    handle = kInvalidReactorHandle;
}

void backend_trigger_wake(ReactorBackend* backend, NativeReactorHandle /*handle*/) noexcept {
    if (backend == nullptr || backend->wake_tx == INVALID_SOCKET) {
        return;
    }
    static constexpr char kWakeByte = 1;
    (void)::send(backend->wake_tx, &kWakeByte, 1, 0);
}

cxx::Status backend_on_register_fd(Reactor& /*r*/, ReactorBackend* b,
                                   uint32_t slot_idx, FdSlot& slot) noexcept {
    if (b == nullptr || b->active_count >= b->cap) {
        return cxx::Error::no_mem;
    }
    slot.backend_aux = b->active_count;
    b->active_slots[b->active_count++] = slot_idx;
    return cxx::Status::ok();
}

cxx::Status backend_configure_accept_depth(Reactor& /*r*/, ReactorBackend* /*b*/,
                                           uint32_t /*slot_idx*/, uint32_t /*gen*/,
                                           FdSlot& /*slot*/, uint16_t /*depth*/) noexcept {
    return cxx::Status::ok();
}

cxx::Status backend_close_fd(Reactor& r, ReactorBackend* b, uint32_t slot_idx, uint32_t gen) noexcept {
    FdSlot* const slot = r.get_slot(slot_idx, gen);
    if (slot == nullptr || b == nullptr) {
        return cxx::Error::invalid_arg;
    }
    const NativeSocket fd = slot->fd;

    // O(1) swap-remove from dense active_slots list.
    const uint32_t pos = slot->backend_aux;
    if (pos < b->active_count && b->active_slots[pos] == slot_idx) {
        const uint32_t last_idx = b->active_slots[--b->active_count];
        if (pos < b->active_count) {
            b->active_slots[pos] = last_idx;
            ReactorAccess::slots(r)[last_idx].backend_aux = pos;
        }
    }
    slot->backend_aux = kInvalidSlot;

    IoOpNode* const r_op = slot->read_op;
    IoOpNode* const w_op = slot->write_op;
    slot->read_op = nullptr;
    slot->write_op = nullptr;
    slot->fd = kInvalidSocket;
    slot->flags = 0u;
    slot->addr_family = 0u;
    slot->generation = next_slot_generation(gen);
    ReactorAccess::sub_active_fds(r, uint32_t{1u});

    if (r_op != nullptr) {
        ReactorAccess::complete_op_sync_in_close(r, r_op, WSAECANCELLED);
    }
    if (w_op != nullptr) {
        ReactorAccess::complete_op_sync_in_close(r, w_op, WSAECANCELLED);
    }

    int32_t close_err = 0;
    const cxx::Status cst = SocketApi::close_raw(fd, close_err);
    ReactorAccess::recycle_slot(r, slot_idx);
    return cst;
}

cxx::Status backend_suspend_read(Reactor& r, ReactorBackend* /*b*/,
                                 uint32_t /*slot_idx*/, uint32_t /*gen*/, FdSlot& slot) noexcept {
    if ((slot.flags & kSlotReadSuspended) == 0u) {
        ReactorAccess::add_read_throttles(r, uint64_t{1u});
    }
    slot.flags = static_cast<uint8_t>(slot.flags | kSlotReadSuspended);
    return cxx::Status::ok();
}

cxx::Status backend_resume_read(Reactor& r, ReactorBackend* /*b*/,
                                uint32_t /*slot_idx*/, uint32_t /*gen*/, FdSlot& slot) noexcept {
    if ((slot.flags & kSlotReadSuspended) != 0u) {
        ReactorAccess::add_read_resumes(r, uint64_t{1u});
    }
    slot.flags = static_cast<uint8_t>(slot.flags & ~kSlotReadSuspended);
    return cxx::Status::ok();
}

bool backend_arm_op(Reactor& r, ReactorBackend* /*b*/,
                    uint32_t slot_idx, uint32_t gen, FdSlot& slot, IoOpNode* op) noexcept {
    const bool is_read = is_read_op(op->kind);
    IoOpNode** const slot_op = is_read ? &slot.read_op : &slot.write_op;
    if (*slot_op != nullptr) {
        op->has_error = true;
        op->result_err = cxx::Error::busy;
        op->state.store(static_cast<uint8_t>(IoOpState::retired), std::memory_order_release);
        return false;
    }

    op->reactor = &r;
    op->slot_idx = slot_idx;
    op->slot_gen = gen;
    op->state.store(static_cast<uint8_t>(IoOpState::armed), std::memory_order_release);
    *slot_op = op;
    ReactorAccess::add_active_ops(r, uint32_t{1u});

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

    if (is_read) {
        slot.flags = static_cast<uint8_t>(slot.flags & ~kSlotReadSuspended);
    }
    return true;
}

std::size_t backend_drain_cancel_list(Reactor& r, ReactorBackend* /*b*/, IoOpNode* fifo_head) noexcept {
    FdSlot* const slots = ReactorAccess::slots(r);
    const uint32_t cap = ReactorAccess::slot_cap(r);
    std::size_t count = 0u;
    IoOpNode* rev = fifo_head;
    while (rev != nullptr) {
        IoOpNode* const op = rev;
        rev = op->next_cancel;
        op->next_cancel = nullptr;

        if (slots != nullptr && op->slot_idx < cap) {
            FdSlot& slot = slots[op->slot_idx];
            if ((slot.flags & kSlotInUse) != 0u && slot.generation == op->slot_gen) {
                if (slot.read_op == op) {
                    slot.read_op = nullptr;
                } else if (slot.write_op == op) {
                    slot.write_op = nullptr;
                }
            }
        }

        op->cancel_reg.unregister();

        if (op->io_transferred_before_cancel) {
            op->has_error = false;
        }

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
    FdSlot* const slots = ReactorAccess::slots(r);

    // Index 0 is always the loopback wake socket.
    b->poll_fds[0].fd = b->wake_rx;
    b->poll_fds[0].events = POLLIN;
    b->poll_fds[0].revents = 0;
    ULONG nfds = 1u;

    for (uint32_t i = 0u; i < b->active_count; ++i) {
        const uint32_t sidx = b->active_slots[i];
        const FdSlot& slot = slots[sidx];
        if ((slot.flags & kSlotInUse) == 0u || !is_valid_socket(slot.fd)) {
            continue;
        }
        SHORT events = 0;
        if (slot.read_op != nullptr && (slot.flags & kSlotReadSuspended) == 0u) {
            events = static_cast<SHORT>(events | POLLIN);
        }
        if (slot.write_op != nullptr) {
            events = static_cast<SHORT>(events | POLLOUT);
        }
        if (events != 0) {
            WSAPOLLFD& pfd = b->poll_fds[nfds];
            pfd.fd = to_sock(slot.fd);
            pfd.events = events;
            pfd.revents = 0;
            b->poll_slot_idx[nfds] = sidx;
            b->poll_slot_gen[nfds] = slot.generation;
            ++nfds;
        }
    }

    constexpr uint64_t kNsPerMs = 1000000ULL;
    constexpr uint64_t kMaxDeltaMs = std::numeric_limits<uint64_t>::max() / kNsPerMs;
    const uint64_t now0 = (timeout_ms > 0) ? slc_monotonic_now_ns() : 0u;
    uint64_t deadline_ns = 0u;
    if (timeout_ms < 0) {
        deadline_ns = std::numeric_limits<uint64_t>::max();
    } else if (timeout_ms > 0) {
        const uint64_t req_ms = static_cast<uint64_t>(timeout_ms);
        const uint64_t delta_ns =
            (req_ms >= kMaxDeltaMs) ? std::numeric_limits<uint64_t>::max() : (req_ms * kNsPerMs);
        deadline_ns = (std::numeric_limits<uint64_t>::max() - now0 < delta_ns)
                          ? std::numeric_limits<uint64_t>::max()
                          : (now0 + delta_ns);
    }

    auto dispatch_revents = [&](std::size_t& out_dispatched) noexcept -> cxx::Status {
        const SHORT wake_rev = b->poll_fds[0].revents;
        if ((wake_rev & (POLLERR | POLLHUP | POLLNVAL)) != 0) {
            return cxx::Error::internal;
        }
        if ((wake_rev & POLLIN) != 0) {
            char drain[64];
            while (::recv(b->wake_rx, drain, static_cast<int>(sizeof(drain)), 0) > 0) {
            }
            ReactorAccess::add_wake_events(r, uint64_t{1u});
            ++out_dispatched;
        }

        for (ULONG i = 1u; i < nfds; ++i) {
            const SHORT rev = b->poll_fds[i].revents;
            if (rev == 0) {
                continue;
            }
            const uint32_t sidx = b->poll_slot_idx[i];
            const uint32_t sgen = b->poll_slot_gen[i];
            if ((rev & POLLNVAL) != 0) {
                FdSlot* const slot = r.get_slot(sidx, sgen);
                if (slot != nullptr) {
                    if (slot->read_op != nullptr) {
                        IoOpNode* const op = slot->read_op;
                        uint8_t expected = static_cast<uint8_t>(IoOpState::armed);
                        if (op->state.compare_exchange_strong(
                                expected, static_cast<uint8_t>(IoOpState::completed),
                                std::memory_order_acq_rel, std::memory_order_acquire)) {
                            ReactorAccess::complete_op_won_by_reactor(
                                r, *slot, op, true, true, cxx::Error::invalid_arg, WSAEBADF, 0u, kInvalidSocket);
                            ++out_dispatched;
                        }
                    }
                    if (slot->write_op != nullptr) {
                        IoOpNode* const op = slot->write_op;
                        uint8_t expected = static_cast<uint8_t>(IoOpState::armed);
                        if (op->state.compare_exchange_strong(
                                expected, static_cast<uint8_t>(IoOpState::completed),
                                std::memory_order_acq_rel, std::memory_order_acquire)) {
                            ReactorAccess::complete_op_won_by_reactor(
                                r, *slot, op, false, true, cxx::Error::invalid_arg, WSAEBADF, 0u, kInvalidSocket);
                            ++out_dispatched;
                        }
                    }
                }
                ReactorAccess::add_stale_drops(r, uint64_t{1u});
                continue;
            }
            // Always check POLLERR|POLLHUP for both read and write so Windows WSAPoll
            // failed non-blocking connect() (reported as POLLERR without POLLOUT) dispatches.
            if ((rev & (POLLIN | POLLERR | POLLHUP)) != 0) {
                FdSlot* const slot = r.get_slot(sidx, sgen);
                if (slot != nullptr && slot->read_op != nullptr &&
                    (slot->flags & kSlotReadSuspended) == 0u) {
                    if (handle_read_ready(r, *slot)) {
                        ++out_dispatched;
                    }
                }
            }
            if ((rev & (POLLOUT | POLLERR | POLLHUP)) != 0) {
                FdSlot* const slot = r.get_slot(sidx, sgen);
                if (slot != nullptr && slot->write_op != nullptr) {
                    const bool hup_only = (rev & (POLLOUT | POLLERR)) == 0 && (rev & POLLHUP) != 0;
                    if (handle_write_ready(r, *slot, hup_only)) {
                        ++out_dispatched;
                    }
                }
            }
        }
        return cxx::Status::ok();
    };

    int timeout_arg = 0;
    if (timeout_ms < 0) {
        timeout_arg = -1;
    } else if (timeout_ms > INT_MAX) {
        timeout_arg = INT_MAX;
    } else {
        timeout_arg = static_cast<int>(timeout_ms);
    }

    int rc = ::WSAPoll(b->poll_fds, nfds, timeout_arg);
    if (rc == SOCKET_ERROR) {
        return map_wsa_error(::WSAGetLastError());
    }
    ReactorAccess::add_polls(r, uint64_t{1u});

    if (rc == 0) {
        return std::size_t{0u};
    }

    std::size_t dispatched = 0u;
    cxx::Status dst = dispatch_revents(dispatched);
    if (!dst) {
        return dst.error();
    }

    // If WSAPoll returned immediately with zero progress (e.g., spurious POLLHUP on a
    // half-closed socket with a full send buffer), wait on wake_rx only in 1ms slices
    // so notify_wake() wakes instantaneously without 100% CPU busy-spinning.
    while (dispatched == 0u && timeout_ms != 0) {
        if (timeout_ms > 0 && slc_monotonic_now_ns() >= deadline_ns) {
            break;
        }
        b->poll_fds[0].revents = 0;
        const int wrc = ::WSAPoll(&b->poll_fds[0], 1u, 1);
        if (wrc == SOCKET_ERROR) {
            return map_wsa_error(::WSAGetLastError());
        }
        if (wrc > 0) {
            const SHORT wake_rev = b->poll_fds[0].revents;
            if ((wake_rev & (POLLERR | POLLHUP | POLLNVAL)) != 0) {
                return cxx::Error::internal;
            }
            if ((wake_rev & POLLIN) != 0) {
                char drain[64];
                while (::recv(b->wake_rx, drain, static_cast<int>(sizeof(drain)), 0) > 0) {
                }
                ReactorAccess::add_wake_events(r, uint64_t{1u});
                ++dispatched;
                break;
            }
        }

        for (ULONG i = 0u; i < nfds; ++i) {
            b->poll_fds[i].revents = 0;
        }
        rc = ::WSAPoll(b->poll_fds, nfds, 0);
        if (rc == SOCKET_ERROR) {
            return map_wsa_error(::WSAGetLastError());
        }
        ReactorAccess::add_polls(r, uint64_t{1u});
        if (rc > 0) {
            dst = dispatch_revents(dispatched);
            if (!dst) {
                return dst.error();
            }
        }
    }

    if (dispatched > 0u) {
        ReactorAccess::add_events_dispatched(r, static_cast<uint64_t>(dispatched));
    }
    return dispatched;
}

bool backend_has_draining_slots(const ReactorBackend* /*b*/) noexcept {
    return false;
}

} // namespace detail
} // namespace net
} // namespace sluice
