#ifndef SLUICE_NET_INTERNAL_H
#define SLUICE_NET_INTERNAL_H

#if defined(_WIN32)

#include <sluice/net/config.hpp>
#include <sluice/net/reactor.hpp>

#include <atomic>
#include <cstdint>

#  ifndef WIN32_LEAN_AND_MEAN
#    define WIN32_LEAN_AND_MEAN
#  endif
#  ifndef NOMINMAX
#    define NOMINMAX
#  endif
#  ifndef _WIN32_WINNT
#    define _WIN32_WINNT 0x0A00
#  endif
#  include <winsock2.h>
#  include <ws2tcpip.h>
#  include <mswsock.h>
#  include <windows.h>
#  if defined(__has_include) && __has_include(<afunix.h>)
#    include <afunix.h>
#    define SLUICE_NET_WIN32_HAS_AFUNIX 1
#  else
#    define SLUICE_NET_WIN32_HAS_AFUNIX 0
#  endif

namespace sluice {
namespace net {
namespace detail {

[[nodiscard]] inline uint32_t next_slot_generation(uint32_t g) noexcept {
    return (g == 0xFFFFFFFFu) ? 1u : (g + 1u);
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

[[nodiscard]] inline bool is_read_op(IoOpKind kind) noexcept {
    return kind == IoOpKind::accept ||
           kind == IoOpKind::accept_uds ||
           kind == IoOpKind::read ||
           kind == IoOpKind::recv_from ||
           kind == IoOpKind::wait_readable;
}

// ============================================================================
// Internal access bridge for reactor_common.cc and compile-time backends
// ============================================================================
struct ReactorAccess {
    static FdSlot* slots(Reactor& r) noexcept { return r.slots_; }
    static const FdSlot* slots(const Reactor& r) noexcept { return r.slots_; }
    static uint32_t slot_cap(const Reactor& r) noexcept { return r.slot_cap_.load(std::memory_order_relaxed); }
    static NativeReactorHandle native_handle(const Reactor& r) noexcept { return r.native_handle_.load(std::memory_order_acquire); }
    static bool in_poll(const Reactor& r) noexcept { return r.in_poll_; }

    static void add_active_fds(Reactor& r, uint32_t n) noexcept { reactor_add(r.active_fds_, n); }
    static void sub_active_fds(Reactor& r, uint32_t n) noexcept { reactor_sub(r.active_fds_, n); }
    static void add_active_ops(Reactor& r, uint32_t n) noexcept { reactor_add(r.active_ops_, n); }
    static void sub_active_ops(Reactor& r, uint32_t n) noexcept { reactor_sub(r.active_ops_, n); }

    static void add_polls(Reactor& r, uint64_t n) noexcept { reactor_add(r.kevent_polls_, n); }
    static void add_events_dispatched(Reactor& r, uint64_t n) noexcept { reactor_add(r.kevent_events_dispatched_, n); }
    static void add_wake_events(Reactor& r, uint64_t n) noexcept { reactor_add(r.wake_events_received_, n); }
    static void add_read_throttles(Reactor& r, uint64_t n) noexcept { reactor_add(r.read_throttles_, n); }
    static void add_read_resumes(Reactor& r, uint64_t n) noexcept { reactor_add(r.read_resumes_, n); }
    static void add_ops_cancelled(Reactor& r, uint64_t n) noexcept { reactor_add(r.ops_cancelled_, n); }
    static void add_stale_drops(Reactor& r, uint64_t n) noexcept { reactor_add(r.stale_event_drops_, n); }

    static void recycle_slot(Reactor& r, uint32_t slot_idx) noexcept {
        if (r.in_poll_) {
            r.slots_[slot_idx].next_free = r.deferred_free_head_;
            r.deferred_free_head_ = slot_idx;
        } else {
            r.slots_[slot_idx].next_free = r.free_head_;
            r.free_head_ = slot_idx;
        }
    }

    static void complete_op_won_by_reactor(
        Reactor& r, FdSlot& slot, IoOpNode* op, bool is_read,
        bool has_err, cxx::Error err, int32_t os_err,
        std::size_t bytes, NativeSocket accepted_fd,
        uint16_t result_flags = 0u) noexcept {
        if (is_read) {
            slot.read_op = nullptr;
        } else {
            slot.write_op = nullptr;
        }
        op->has_error = has_err;
        op->result_err = err;
        op->result_os_err = os_err;
        op->result_bytes = bytes;
        op->accepted_fd = accepted_fd;
        op->result_flags = result_flags;
        op->cancel_reg.unregister();
        op->state.store(static_cast<uint8_t>(IoOpState::retired), std::memory_order_release);
        reactor_sub(r.active_ops_, uint32_t{1u});
        r.enqueue_local_ready(op);
    }

    static void complete_op_sync_in_close(Reactor& r, IoOpNode* op, int32_t cancel_os_err) noexcept {
        uint8_t expected = static_cast<uint8_t>(IoOpState::armed);
        if (op->state.compare_exchange_strong(
                expected, static_cast<uint8_t>(IoOpState::completed),
                std::memory_order_acq_rel, std::memory_order_acquire)) {
            op->has_error = true;
            op->result_err = cxx::Error::cancelled;
            op->result_os_err = cancel_os_err;
            op->cancel_reg.unregister();
            op->state.store(static_cast<uint8_t>(IoOpState::retired), std::memory_order_release);
            reactor_sub(r.active_ops_, uint32_t{1u});
            r.enqueue_local_ready(op);
        }
        // If CAS failed, cancel_head_ owns op and drain_cancel_queue() will retire it.
    }
};

// ============================================================================
// Compile-time ReactorBackend contract (implemented by exactly ONE .cc file)
// ============================================================================
ReactorBackendKind backend_kind() noexcept;
const char*        backend_name() noexcept;
bool               backend_uses_proactor_connect() noexcept;

cxx::Status backend_init(Reactor& r, uint32_t cap,
                         ReactorBackend*& out_backend,
                         NativeReactorHandle& out_handle) noexcept;
void        backend_destroy(Reactor& r, ReactorBackend* backend,
                            NativeReactorHandle& handle,
                            bool fork_poisoned) noexcept;

// Cross-thread wake trigger (SLC_THREAD_CTX_IN_WAKE_FN legal: 0 locks, 0 allocs, 0 slc_* calls)
void        backend_trigger_wake(ReactorBackend* backend, NativeReactorHandle handle) noexcept;

// Slot & Op operations (T_reactor only)
cxx::Status backend_on_register_fd(Reactor& r, ReactorBackend* b, uint32_t slot_idx, FdSlot& slot) noexcept;
cxx::Status backend_configure_accept_depth(Reactor& r, ReactorBackend* b, uint32_t slot_idx, uint32_t gen, FdSlot& slot, uint16_t depth) noexcept;
cxx::Status backend_close_fd(Reactor& r, ReactorBackend* b, uint32_t slot_idx, uint32_t gen) noexcept;
cxx::Status backend_suspend_read(Reactor& r, ReactorBackend* b, uint32_t slot_idx, uint32_t gen, FdSlot& slot) noexcept;
cxx::Status backend_resume_read(Reactor& r, ReactorBackend* b, uint32_t slot_idx, uint32_t gen, FdSlot& slot) noexcept;
bool        backend_arm_op(Reactor& r, ReactorBackend* b, uint32_t slot_idx, uint32_t gen, FdSlot& slot, IoOpNode* op) noexcept;

// Poll, cancel drain, and proactor drain status (T_reactor only)
std::size_t backend_drain_cancel_list(Reactor& r, ReactorBackend* b, IoOpNode* fifo_head) noexcept;
cxx::Expected<std::size_t, cxx::Error> backend_wait_and_dispatch(Reactor& r, ReactorBackend* b, int64_t timeout_ms) noexcept;
bool        backend_has_draining_slots(const ReactorBackend* b) noexcept;

// ============================================================================
// WinSock2 internal helpers (implemented in win32_socket.cc)
// ============================================================================
[[nodiscard]] cxx::Error map_wsa_error(int wsa_err) noexcept;
bool winsock_acquire(int32_t& out_os_err) noexcept;
void winsock_release() noexcept;
bool set_socket_nonblock_and_noinherit(SOCKET s, int32_t& out_os_err) noexcept;
bool set_handle_noinherit(HANDLE h, int32_t& out_os_err) noexcept;
bool endpoint_to_sockaddr(const Endpoint& ep, struct sockaddr_storage& out_ss, int& out_len) noexcept;
bool sockaddr_to_endpoint(const struct sockaddr_storage& ss, int len, Endpoint& out_ep) noexcept;
#  if SLUICE_NET_WIN32_HAS_AFUNIX
bool unix_address_to_sockaddr(const UnixAddress& addr, struct sockaddr_un& out_sun, int& out_len) noexcept;
bool sockaddr_to_unix_address(const struct sockaddr_un& sun, int len, UnixAddress& out_addr) noexcept;
#  endif

} // namespace detail
} // namespace net
} // namespace sluice

#else // !_WIN32

#include <sluice/net/config.hpp>

#include <cerrno>
#include <cstdint>
#include <sys/socket.h>

namespace sluice {
namespace net {
namespace detail {

[[nodiscard]] inline cxx::Error map_posix_errno(int err) noexcept {
    switch (err) {
    case EAGAIN:
#if defined(EWOULDBLOCK) && (EWOULDBLOCK != EAGAIN)
    case EWOULDBLOCK:
#endif
    case EINPROGRESS:
    case EALREADY:
    case EADDRINUSE:
    case EADDRNOTAVAIL:
    case EEXIST:
        return cxx::Error::busy;
    case EINVAL:
    case EBADF:
    case EDESTADDRREQ:
    case EAFNOSUPPORT:
    case EPROTONOSUPPORT:
    case EFAULT:
    case ENAMETOOLONG:
    case ENOTDIR:
    case ELOOP:
    case ENOTSOCK:
    case ENOENT:
    case EACCES:
    case EPERM:
    case EMSGSIZE:
        return cxx::Error::invalid_arg;
    case ENOMEM:
    case ENOBUFS:
    case EMFILE:
    case ENFILE:
        return cxx::Error::no_mem;
    case ECANCELED:
        return cxx::Error::cancelled;
    case ETIMEDOUT:
        return cxx::Error::timeout;
    case ECONNRESET:
    case EPIPE:
    case ECONNREFUSED:
    case ENOTCONN:
    case EHOSTUNREACH:
    case ENETUNREACH:
    case ECONNABORTED:
    case ESHUTDOWN:
        return cxx::Error::cancelled;
    default:
        return cxx::Error::internal;
    }
}

bool set_fd_cloexec_and_nonblock(int fd, int32_t& out_os_err) noexcept;
bool set_fd_cloexec(int fd, int32_t& out_os_err) noexcept;
bool set_socket_nosigpipe(int fd, int32_t& out_os_err) noexcept;
bool endpoint_to_sockaddr(const Endpoint& ep, struct sockaddr_storage& out_ss, socklen_t& out_len) noexcept;
bool sockaddr_to_endpoint(const struct sockaddr_storage& ss, socklen_t len, Endpoint& out_ep) noexcept;

} // namespace detail
} // namespace net
} // namespace sluice

#endif // _WIN32

#endif // SLUICE_NET_INTERNAL_H
