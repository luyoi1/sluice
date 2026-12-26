#ifndef SLUICE_NET_REACTOR_HPP
#define SLUICE_NET_REACTOR_HPP

#include <sluice/cxx/expected.hpp>
#include <sluice/net/config.hpp>
#include <sluice/net/io_op.hpp>

#include <atomic>
#include <cstddef>
#include <cstdint>

namespace sluice {
namespace net {

#if defined(_WIN32)
namespace detail {
struct ReactorBackend;
struct ReactorAccess;
} // namespace detail
#endif

struct SocketApi {
    SLUICE_NET_API static SocketResult create_tcp(uint8_t family) noexcept;
    SLUICE_NET_API static cxx::Status  set_reuse_addr(NativeSocket fd, bool enable, int32_t& out_os_err) noexcept;
    SLUICE_NET_API static cxx::Status  set_reuse_port(NativeSocket fd, bool enable, int32_t& out_os_err) noexcept;
    SLUICE_NET_API static cxx::Status  set_nodelay(NativeSocket fd, bool enable, int32_t& out_os_err) noexcept;
    SLUICE_NET_API static cxx::Status  set_keepalive(NativeSocket fd, const TcpKeepaliveConfig& cfg, int32_t& out_os_err) noexcept;
    SLUICE_NET_API static cxx::Expected<bool, cxx::Error> probe_peer_closed(NativeSocket fd, int32_t& out_os_err) noexcept;
    SLUICE_NET_API static cxx::Status  set_sndbuf(NativeSocket fd, int32_t bytes, int32_t& out_os_err) noexcept;
    SLUICE_NET_API static cxx::Status  set_rcvbuf(NativeSocket fd, int32_t bytes, int32_t& out_os_err) noexcept;
    SLUICE_NET_API static cxx::Status  bind_and_listen(NativeSocket fd, Endpoint ep, const ListenOptions& opts, int32_t& out_os_err) noexcept;
    SLUICE_NET_API static SocketResult accept_nonblock(NativeSocket listen_fd, Endpoint* out_peer, bool tcp_nodelay) noexcept;
    SLUICE_NET_API static cxx::Status  connect_nonblock(NativeSocket fd, Endpoint peer, bool& out_in_progress, int32_t& out_os_err) noexcept;
    SLUICE_NET_API static cxx::Status  check_so_error(NativeSocket fd, int32_t& out_os_err) noexcept;
    SLUICE_NET_API static cxx::Expected<std::size_t, cxx::Error> recv_nonblock(NativeSocket fd, void* buf, std::size_t len, int32_t& out_os_err) noexcept;
    SLUICE_NET_API static cxx::Expected<std::size_t, cxx::Error> send_nonblock(NativeSocket fd, const void* buf, std::size_t len, int32_t& out_os_err) noexcept;
    SLUICE_NET_API static cxx::Expected<std::size_t, cxx::Error> writev_nonblock(NativeSocket fd, const IoVec* iovs, std::size_t iov_count, int32_t& out_os_err) noexcept;
    SLUICE_NET_API static cxx::Status  shutdown_write(NativeSocket fd, int32_t& out_os_err) noexcept;
    SLUICE_NET_API static cxx::Status  close_raw(NativeSocket fd, int32_t& out_os_err) noexcept;
    SLUICE_NET_API static cxx::Expected<Endpoint, cxx::Error> local_endpoint(NativeSocket fd, int32_t& out_os_err) noexcept;
    SLUICE_NET_API static cxx::Expected<Endpoint, cxx::Error> peer_endpoint(NativeSocket fd, int32_t& out_os_err) noexcept;
    SLUICE_NET_API static bool         has_cloexec(NativeSocket fd) noexcept;

    // Unix Domain Socket (AF_UNIX) API
    SLUICE_NET_API static bool         supports_uds() noexcept;
    SLUICE_NET_API static bool         supports_uds_peer_creds() noexcept;
    SLUICE_NET_API static SocketResult create_uds_stream() noexcept;
    SLUICE_NET_API static cxx::Status  bind_and_listen_uds(NativeSocket fd, const UnixAddress& addr, const UdsListenOptions& opts,
                                                           int32_t& out_os_err,
                                                           uint64_t* out_dev = nullptr,
                                                           uint64_t* out_ino = nullptr,
                                                           bool* out_has_id = nullptr) noexcept;
    SLUICE_NET_API static SocketResult accept_uds_nonblock(NativeSocket listen_fd, UnixAddress* out_peer) noexcept;
    SLUICE_NET_API static cxx::Status  connect_uds_nonblock(NativeSocket fd, const UnixAddress& peer, bool& out_in_progress, int32_t& out_os_err) noexcept;
    SLUICE_NET_API static cxx::Status  unlink_uds_path(const UnixAddress& addr, int32_t& out_os_err) noexcept;
    SLUICE_NET_API static cxx::Status  unlink_uds_path_if_same_inode(const UnixAddress& addr,
                                                                     uint64_t expected_dev,
                                                                     uint64_t expected_ino,
                                                                     int32_t& out_os_err) noexcept;
    SLUICE_NET_API static cxx::Expected<UnixAddress, cxx::Error>   local_uds_address(NativeSocket fd, int32_t& out_os_err) noexcept;
    SLUICE_NET_API static cxx::Expected<UnixAddress, cxx::Error>   peer_uds_address(NativeSocket fd, int32_t& out_os_err) noexcept;
    SLUICE_NET_API static cxx::Expected<UnixPeerCreds, cxx::Error> peer_uds_creds(NativeSocket fd, int32_t& out_os_err) noexcept;
    SLUICE_NET_API static bool                                     supports_uds_fd_passing() noexcept;
    SLUICE_NET_API static cxx::Expected<std::size_t, cxx::Error>   send_uds_fds_nonblock(
        NativeSocket fd, const void* payload, std::size_t payload_len,
        const int* fds, std::size_t fd_count, int32_t& out_os_err) noexcept;
    SLUICE_NET_API static cxx::Expected<UdsFdsRecvResult, cxx::Error> recv_uds_fds_nonblock(
        NativeSocket fd, void* payload, std::size_t payload_cap,
        int* out_fds, std::size_t max_fds, int32_t& out_os_err) noexcept;

    // UDP (SOCK_DGRAM) API
    SLUICE_NET_API static SocketResult create_udp(uint8_t family) noexcept;
    SLUICE_NET_API static cxx::Status  bind_udp(NativeSocket fd, SocketAddr local, const UdpOptions& opts, int32_t& out_os_err) noexcept;
    SLUICE_NET_API static cxx::Status  connect_udp(NativeSocket fd, SocketAddr peer, int32_t& out_os_err) noexcept;
    SLUICE_NET_API static cxx::Expected<std::size_t, cxx::Error> recvfrom_nonblock(
        NativeSocket fd, void* buf, std::size_t len, SocketAddr& out_peer, bool& out_truncated, int32_t& out_os_err) noexcept;
    SLUICE_NET_API static cxx::Expected<std::size_t, cxx::Error> sendto_nonblock(
        NativeSocket fd, const void* buf, std::size_t len, SocketAddr peer, int32_t& out_os_err) noexcept;
    SLUICE_NET_API static cxx::Expected<std::size_t, cxx::Error> recvmmsg_nonblock(
        NativeSocket fd, UdpBatchPacket* pkts, std::size_t max_pkts, int32_t& out_os_err) noexcept;
    SLUICE_NET_API static cxx::Expected<std::size_t, cxx::Error> sendmmsg_nonblock(
        NativeSocket fd, const UdpBatchPacket* pkts, std::size_t pkt_count, int32_t& out_os_err) noexcept;
    SLUICE_NET_API static UdpGsoGroCapabilities udp_gso_gro_capabilities() noexcept;
    SLUICE_NET_API static cxx::Status set_udp_gso_segment_size(
        NativeSocket fd, uint32_t seg_bytes, int32_t& out_os_err) noexcept;
    SLUICE_NET_API static cxx::Status set_udp_gro_max_coalesced(
        NativeSocket fd, uint32_t max_bytes, int32_t& out_os_err) noexcept;
    SLUICE_NET_API static cxx::Expected<std::size_t, cxx::Error> send_udp_gso_nonblock(
        NativeSocket fd, const void* data, std::size_t len, uint32_t segment_size,
        SocketAddr peer, int32_t& out_os_err) noexcept;
    SLUICE_NET_API static cxx::Expected<std::size_t, cxx::Error> recv_udp_gro_nonblock(
        NativeSocket fd, void* buf, std::size_t cap, SocketAddr& out_peer,
        uint32_t& out_segment_size, bool& out_truncated, int32_t& out_os_err) noexcept;
};

struct ForkGuardApi {
    SLUICE_NET_API static bool     ensure_registered() noexcept;
    SLUICE_NET_API static uint64_t generation() noexcept;
    SLUICE_NET_API static int64_t  current_pid() noexcept;
    SLUICE_NET_API static bool     is_poisoned(uint64_t init_gen, int64_t init_pid) noexcept;
};

// Note: SLUICE_NET_API is applied per out-of-line member function (never at class scope)
// so MSVC /W4 /WX does not emit C4251 for std::atomic data members.
class Reactor {
public:
    static constexpr uint64_t kWakeUdata = 0xFFFFFFFFFFFFFFFFULL;

    Reactor() noexcept = default;
    Reactor(const Reactor&) = delete;
    Reactor& operator=(const Reactor&) = delete;
    Reactor(Reactor&&) = delete;
    Reactor& operator=(Reactor&&) = delete;
    SLUICE_NET_API ~Reactor() noexcept;

    [[nodiscard]] SLUICE_NET_API static ReactorBackendKind backend_kind() noexcept;
    [[nodiscard]] SLUICE_NET_API static const char*        backend_name() noexcept;
#if defined(_WIN32)
    [[nodiscard]] SLUICE_NET_API static bool               uses_proactor_connect() noexcept;
#else
    [[nodiscard]] static constexpr bool                    uses_proactor_connect() noexcept { return false; }
#endif

    [[nodiscard]] SLUICE_NET_API cxx::Status init(const NetLoopConfig& cfg = {}) noexcept;
    [[nodiscard]] SLUICE_NET_API cxx::Status shutdown() noexcept;

#if defined(_WIN32)
    [[nodiscard]] bool valid() const noexcept {
        return is_valid_reactor_handle(native_handle_.load(std::memory_order_acquire)) &&
               !closed_.load(std::memory_order_acquire) &&
               !closing_.load(std::memory_order_acquire);
    }
#else
    [[nodiscard]] bool valid() const noexcept {
        return kq_fd_.load(std::memory_order_acquire) >= 0 &&
               !closed_.load(std::memory_order_acquire) &&
               !closing_.load(std::memory_order_acquire);
    }
#endif

    void set_closing(bool v) noexcept {
        closing_.store(v, std::memory_order_release);
    }
    [[nodiscard]] bool is_closing() const noexcept {
        return closing_.load(std::memory_order_acquire);
    }

    [[nodiscard]] SLUICE_NET_API bool is_fork_poisoned() const noexcept;
    [[nodiscard]] bool is_fork_poisoned_fast() const noexcept {
        return ForkGuardApi::is_poisoned(
            init_fork_gen_.load(std::memory_order_relaxed),
            init_pid_.load(std::memory_order_relaxed));
    }
    [[nodiscard]] bool is_fork_poisoned_cold() const noexcept {
#if defined(_WIN32)
        return false;
#else
        return is_fork_poisoned() ||
               ForkGuardApi::current_pid() != init_pid_.load(std::memory_order_relaxed);
#endif
    }

#if defined(_WIN32)
    [[nodiscard]] NativeReactorHandle native_handle() const noexcept { return native_handle_.load(std::memory_order_acquire); }
    [[nodiscard]] NativeReactorHandle native_kq_fd() const noexcept { return native_handle_.load(std::memory_order_acquire); }
    [[nodiscard]] NativeReactorHandle native_wake_fd() const noexcept { return kInvalidReactorHandle; }
    [[nodiscard]] void*               backend_state() const noexcept { return backend_; }
#else
    [[nodiscard]] NativeReactorHandle native_handle() const noexcept { return kq_fd_.load(std::memory_order_acquire); }
    [[nodiscard]] int32_t             native_kq_fd() const noexcept { return kq_fd_.load(std::memory_order_acquire); }
    [[nodiscard]] int32_t             native_wake_fd() const noexcept { return wake_efd_.load(std::memory_order_acquire); }
    [[nodiscard]] void*               backend_state() const noexcept { return backend_state_; }
#endif
    [[nodiscard]] uint32_t active_fds() const noexcept { return active_fds_.load(std::memory_order_relaxed); }
    [[nodiscard]] uint32_t active_ops() const noexcept { return active_ops_.load(std::memory_order_relaxed); }
    [[nodiscard]] uint64_t kevent_wake_count() const noexcept { return kevent_polls_.load(std::memory_order_relaxed); }
    [[nodiscard]] uint64_t stale_event_drops() const noexcept { return stale_event_drops_.load(std::memory_order_relaxed); }

#if defined(_WIN32)
    [[nodiscard]] SLUICE_NET_API bool has_draining_slots() const noexcept;
#else
    [[nodiscard]] bool                has_draining_slots() const noexcept { return false; }
#endif
    [[nodiscard]] SLUICE_NET_API NetLoopStats stats() const noexcept;
    [[nodiscard]] SLUICE_NET_API bool         try_stats(NetLoopStats& out) const noexcept;

    // Optional io_uring zero-copy controls (runtime-probed; safe no-op/unsupported on non-io_uring backends).
    [[nodiscard]] SLUICE_NET_API UringCapabilities uring_capabilities() const noexcept;
    [[nodiscard]] SLUICE_NET_API cxx::Status       configure_zero_copy(const ZeroCopyConfig& cfg) noexcept;
    [[nodiscard]] SLUICE_NET_API ZeroCopyStats     zero_copy_stats() const noexcept;
    [[nodiscard]] SLUICE_NET_API cxx::Status       register_pbuf_ring(
        uint16_t bgid, uint16_t entries, std::byte* base_addr, uint32_t buf_bytes) noexcept;
    SLUICE_NET_API void unregister_pbuf_ring(uint16_t bgid) noexcept;
    SLUICE_NET_API void replenish_pbuf(uint16_t bgid, uint16_t bid, std::byte* addr, uint32_t buf_bytes) noexcept;
    [[nodiscard]] SLUICE_NET_API cxx::Status register_fixed_buffers(cxx::Span<const IoVec> bufs) noexcept;
    SLUICE_NET_API void unregister_fixed_buffers() noexcept;
    [[nodiscard]] SLUICE_NET_API bool has_buffered_multishot(uint32_t slot_idx, uint32_t gen) const noexcept;

    // T_reactor-only relaxed counter hooks (TSan-clean against concurrent stats() scrapes).
    void record_bytes_read(std::size_t n) noexcept {
        if (n > 0u) {
            bytes_read_.store(bytes_read_.load(std::memory_order_relaxed) + static_cast<uint64_t>(n),
                              std::memory_order_relaxed);
        }
    }
    void record_bytes_written(std::size_t n) noexcept {
        if (n > 0u) {
            bytes_written_.store(bytes_written_.load(std::memory_order_relaxed) + static_cast<uint64_t>(n),
                                 std::memory_order_relaxed);
        }
    }
    void record_cq_events_drained(std::size_t n) noexcept {
        if (n > 0u) {
            cq_events_drained_.store(
                cq_events_drained_.load(std::memory_order_relaxed) + static_cast<uint64_t>(n),
                std::memory_order_relaxed);
        }
    }

    // Cross-thread safe wakeup (SLC_THREAD_CTX_IN_WAKE_FN legal: 0 locks, 0 allocs, 0 slc_* calls).
    SLUICE_NET_API static void wake_trampoline(void* ctx) noexcept;
    SLUICE_NET_API void        notify_wake() noexcept;

    // Cross-thread safe queues.
    SLUICE_NET_API void enqueue_cancel(IoOpNode* op) noexcept;
    SLUICE_NET_API void post_resume(NetResumeNode* node) noexcept;

    void retain_external_ref() noexcept {
        inflight_external_refs_.fetch_add(1u, std::memory_order_acq_rel);
    }
    void release_external_ref() noexcept {
        inflight_external_refs_.fetch_sub(1u, std::memory_order_acq_rel);
    }
    [[nodiscard]] uint32_t inflight_external_refs() const noexcept {
        return inflight_external_refs_.load(std::memory_order_acquire);
    }

    // Dekker wakeup helpers (called strictly on T_reactor).
    void clear_wake_pending_seq_cst() noexcept {
        wake_pending_.store(false, std::memory_order_seq_cst);
    }
    [[nodiscard]] bool is_wake_pending_seq_cst() const noexcept {
        return wake_pending_.load(std::memory_order_seq_cst);
    }
    [[nodiscard]] bool has_pending_cross_thread_work() const noexcept {
        return (cancel_head_.load(std::memory_order_seq_cst) != nullptr) ||
               (resume_head_.load(std::memory_order_seq_cst) != nullptr);
    }
    [[nodiscard]] bool has_local_ready() const noexcept {
        return local_ready_head_ != nullptr;
    }

    // Single-owner reactor-thread slot management.
#if defined(_WIN32)
    [[nodiscard]] SLUICE_NET_API cxx::Expected<uint32_t, cxx::Error> register_fd(
        NativeSocket fd, bool is_listener, uint32_t& out_gen,
        uint8_t addr_family = 0u, bool is_udp = false) noexcept;
    [[nodiscard]] SLUICE_NET_API cxx::Status configure_accept_depth(
        uint32_t slot_idx, uint32_t gen, uint16_t depth) noexcept;
#else
    [[nodiscard]] SLUICE_NET_API cxx::Expected<uint32_t, cxx::Error> register_fd(
        NativeSocket fd, bool is_listener, uint32_t& out_gen) noexcept;
    [[nodiscard]] cxx::Expected<uint32_t, cxx::Error> register_fd(
        NativeSocket fd, bool is_listener, uint32_t& out_gen,
        uint8_t /*addr_family*/, bool /*is_udp*/ = false) noexcept {
        return register_fd(fd, is_listener, out_gen);
    }
    [[nodiscard]] cxx::Status configure_accept_depth(
        uint32_t /*slot_idx*/, uint32_t /*gen*/, uint16_t /*depth*/) noexcept {
        return cxx::Status::ok();
    }
#endif
    [[nodiscard]] SLUICE_NET_API cxx::Status   close_fd(uint32_t slot_idx, uint32_t gen) noexcept;
    [[nodiscard]] SLUICE_NET_API FdSlot*       get_slot(uint32_t slot_idx, uint32_t gen) noexcept;
    [[nodiscard]] SLUICE_NET_API const FdSlot* get_slot(uint32_t slot_idx, uint32_t gen) const noexcept;

    // Backpressure read suspension controls (T_reactor only).
    [[nodiscard]] SLUICE_NET_API cxx::Status suspend_read(uint32_t slot_idx, uint32_t gen) noexcept;
    [[nodiscard]] SLUICE_NET_API cxx::Status resume_read(uint32_t slot_idx, uint32_t gen) noexcept;

    // Arm/cancel an IoOpNode on T_reactor.
    // Returns true if the op was armed (caller suspends); false if completed/cancelled inline.
    [[nodiscard]] SLUICE_NET_API bool arm_op(uint32_t slot_idx, uint32_t gen, IoOpNode* op) noexcept;

    // Arm a slot-less Linux 6.7+ IORING_OP_FUTEX_WAIT op on T_reactor.
    // Caller sets op->kind = IoOpKind::futex_wait, op->buf_ptr = futex_addr,
    // op->buf_len = expected_val, op->flags = kFutex2SizeU32 (NEVER FUTEX2_PRIVATE).
    // Returns false with op->result_err = Error::invalid_arg on unsupported kernels/backends.
    [[nodiscard]] SLUICE_NET_API bool arm_futex_wait(IoOpNode* op) noexcept;

    // Single-owner poll & drain primitives.
    SLUICE_NET_API std::size_t drain_local_ready_queue() noexcept;
    SLUICE_NET_API std::size_t drain_cancel_queue() noexcept;
    SLUICE_NET_API std::size_t drain_resume_queue() noexcept;
    [[nodiscard]] SLUICE_NET_API cxx::Expected<std::size_t, cxx::Error> wait_and_dispatch(int64_t timeout_ms) noexcept;
    SLUICE_NET_API void recycle_deferred_slots() noexcept;

    SLUICE_NET_API void enqueue_local_ready(IoOpNode* op) noexcept;

    // Invoked strictly by CancelCallbackNode (any thread).
    SLUICE_NET_API static void on_op_cancel_trampoline(void* ctx) noexcept;

    void set_in_poll(bool v) noexcept { in_poll_ = v; }
    [[nodiscard]] bool in_poll() const noexcept { return in_poll_; }

    // Called during NetLoop::shutdown() Step 5 after slc_cq_destroy() == SLC_OK.
    SLUICE_NET_API void spin_drain_external_refs() noexcept;

    // Close backend descriptor(s) and free owned slots after lifetime preconditions pass.
#if defined(_WIN32)
    SLUICE_NET_API void finalize_close() noexcept;
    void finalize_close_kq() noexcept { finalize_close(); }
#else
    SLUICE_NET_API void finalize_close_kq() noexcept;
    void finalize_close() noexcept { finalize_close_kq(); }
#endif

    // Poison state without closing inherited descriptors (fork child).
    SLUICE_NET_API void mark_fork_closed() noexcept;

private:
#if defined(_WIN32)
    friend struct detail::ReactorAccess;
    void release_slot_storage() noexcept;

    std::atomic<NativeReactorHandle> native_handle_{kInvalidReactorHandle};
    detail::ReactorBackend*          backend_ = nullptr;
#else
    void push_change(int32_t fd, uint8_t filter, uint8_t action, uint64_t udata) noexcept;
    void strip_slot_changes(uint64_t target_udata) noexcept;
    void flush_changelist() noexcept;
    void dispatch_ready_event(uint32_t slot_idx, uint32_t gen, int32_t filter, uint32_t flags) noexcept;
    void dispatch_kqueue_event(uint32_t slot_idx, uint32_t gen, int32_t filter, uint32_t flags, intptr_t data) noexcept;
    void handle_read_ready(FdSlot& slot, uint32_t slot_idx, uint32_t gen) noexcept;
    void handle_write_ready(FdSlot& slot, uint32_t slot_idx, uint32_t gen) noexcept;
    void complete_op_won_by_reactor(FdSlot& slot, IoOpNode* op, bool is_read,
                                    bool has_err, cxx::Error err, int32_t os_err,
                                    std::size_t bytes, int32_t accepted_fd,
                                    uint16_t result_flags = 0u) noexcept;
    void retire_op_and_enqueue_local(IoOpNode* op) noexcept;
    void complete_op_sync_in_close(IoOpNode* op) noexcept;
    void fail_slot_ops_on_reg_error(FdSlot& slot, bool fail_read, bool fail_write, int32_t os_err) noexcept;
    void release_slot_storage() noexcept;

    std::atomic<int32_t>     kq_fd_{-1};
    std::atomic<int32_t>     wake_efd_{-1};
    void*                    backend_state_ = nullptr;
#endif
    std::atomic<uint64_t>    init_fork_gen_{0u};
    std::atomic<int64_t>     init_pid_{0};
    FdSlot*                  slots_ = nullptr;
    std::atomic<uint32_t>    slot_cap_{0u};
    bool                     owns_slots_ = false;
    bool                     in_poll_ = false;
    uint32_t                 free_head_ = kInvalidSlot;
    uint32_t                 deferred_free_head_ = kInvalidSlot;
    std::atomic<uint32_t>    active_fds_{0u};
    std::atomic<uint32_t>    active_ops_{0u};
#if !defined(_WIN32)
    std::size_t              changelist_len_ = 0u;
    PendingChange            changelist_[kChangelistCapacity]{};
#endif

    IoOpNode*                local_ready_head_ = nullptr;
    IoOpNode*                local_ready_tail_ = nullptr;

    std::atomic<IoOpNode*>      cancel_head_{nullptr};
    std::atomic<NetResumeNode*> resume_head_{nullptr};
    std::atomic<bool>           wake_pending_{false};
    std::atomic<uint64_t>       wake_triggers_{0u};
    std::atomic<bool>           closing_{false};
    std::atomic<bool>           closed_{true};
    std::atomic<uint32_t>       inflight_external_refs_{0u};
    mutable std::atomic<uint32_t> inflight_api_refs_{0u};

    // Single-writer (T_reactor) relaxed atomic stats counters (zero RMW on arm64/x86_64).
    std::atomic<uint64_t>    kevent_polls_{0u};
    std::atomic<uint64_t>    kevent_events_dispatched_{0u};
    std::atomic<uint64_t>    wake_events_received_{0u};
    std::atomic<uint64_t>    bytes_read_{0u};
    std::atomic<uint64_t>    bytes_written_{0u};
    std::atomic<uint64_t>    read_throttles_{0u};
    std::atomic<uint64_t>    read_resumes_{0u};
    std::atomic<uint64_t>    ops_cancelled_{0u};
    std::atomic<uint64_t>    stale_event_drops_{0u};
    std::atomic<uint64_t>    cq_events_drained_{0u};
    std::atomic<uint64_t>    resume_nodes_drained_{0u};
    std::atomic<uint64_t>    epoll_ctl_calls_{0u};
    std::atomic<uint64_t>    kevent_changelist_ops_{0u};
};

} // namespace net
} // namespace sluice

#endif // SLUICE_NET_REACTOR_HPP
