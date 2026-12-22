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

struct SLUICE_NET_API SocketApi {
    static SocketResult create_tcp(uint8_t family) noexcept;
    static cxx::Status  set_reuse_addr(int32_t fd, bool enable, int32_t& out_os_err) noexcept;
    static cxx::Status  set_reuse_port(int32_t fd, bool enable, int32_t& out_os_err) noexcept;
    static cxx::Status  set_nodelay(int32_t fd, bool enable, int32_t& out_os_err) noexcept;
    static cxx::Status  set_sndbuf(int32_t fd, int32_t bytes, int32_t& out_os_err) noexcept;
    static cxx::Status  set_rcvbuf(int32_t fd, int32_t bytes, int32_t& out_os_err) noexcept;
    static cxx::Status  bind_and_listen(int32_t fd, Endpoint ep, const ListenOptions& opts, int32_t& out_os_err) noexcept;
    static SocketResult accept_nonblock(int32_t listen_fd, Endpoint* out_peer, bool tcp_nodelay) noexcept;
    static cxx::Status  connect_nonblock(int32_t fd, Endpoint peer, bool& out_in_progress, int32_t& out_os_err) noexcept;
    static cxx::Status  check_so_error(int32_t fd, int32_t& out_os_err) noexcept;
    static cxx::Expected<std::size_t, cxx::Error> recv_nonblock(int32_t fd, void* buf, std::size_t len, int32_t& out_os_err) noexcept;
    static cxx::Expected<std::size_t, cxx::Error> send_nonblock(int32_t fd, const void* buf, std::size_t len, int32_t& out_os_err) noexcept;
    static cxx::Expected<std::size_t, cxx::Error> writev_nonblock(int32_t fd, const IoVec* iovs, std::size_t iov_count, int32_t& out_os_err) noexcept;
    static cxx::Status  shutdown_write(int32_t fd, int32_t& out_os_err) noexcept;
    static cxx::Status  close_raw(int32_t fd, int32_t& out_os_err) noexcept;
    static cxx::Expected<Endpoint, cxx::Error> local_endpoint(int32_t fd, int32_t& out_os_err) noexcept;
    static cxx::Expected<Endpoint, cxx::Error> peer_endpoint(int32_t fd, int32_t& out_os_err) noexcept;
    static bool         has_cloexec(int32_t fd) noexcept;

    // Unix Domain Socket (AF_UNIX) API
    static SocketResult create_uds_stream() noexcept;
    static cxx::Status  bind_and_listen_uds(int32_t fd, const UnixAddress& addr, const UdsListenOptions& opts,
                                            int32_t& out_os_err,
                                            uint64_t* out_dev = nullptr,
                                            uint64_t* out_ino = nullptr,
                                            bool* out_has_id = nullptr) noexcept;
    static SocketResult accept_uds_nonblock(int32_t listen_fd, UnixAddress* out_peer) noexcept;
    static cxx::Status  connect_uds_nonblock(int32_t fd, const UnixAddress& peer, bool& out_in_progress, int32_t& out_os_err) noexcept;
    static cxx::Status  unlink_uds_path(const UnixAddress& addr, int32_t& out_os_err) noexcept;
    static cxx::Status  unlink_uds_path_if_same_inode(const UnixAddress& addr,
                                                      uint64_t expected_dev,
                                                      uint64_t expected_ino,
                                                      int32_t& out_os_err) noexcept;
    static cxx::Expected<UnixAddress, cxx::Error>   local_uds_address(int32_t fd, int32_t& out_os_err) noexcept;
    static cxx::Expected<UnixAddress, cxx::Error>   peer_uds_address(int32_t fd, int32_t& out_os_err) noexcept;
    static cxx::Expected<UnixPeerCreds, cxx::Error> peer_uds_creds(int32_t fd, int32_t& out_os_err) noexcept;

    // UDP (SOCK_DGRAM) API
    static SocketResult create_udp(uint8_t family) noexcept;
    static cxx::Status  bind_udp(int32_t fd, SocketAddr local, const UdpOptions& opts, int32_t& out_os_err) noexcept;
    static cxx::Expected<std::size_t, cxx::Error> recvfrom_nonblock(
        int32_t fd, void* buf, std::size_t len, SocketAddr& out_peer, bool& out_truncated, int32_t& out_os_err) noexcept;
    static cxx::Expected<std::size_t, cxx::Error> sendto_nonblock(
        int32_t fd, const void* buf, std::size_t len, SocketAddr peer, int32_t& out_os_err) noexcept;
};

struct ForkGuardApi {
    SLUICE_NET_API static bool     ensure_registered() noexcept;
    SLUICE_NET_API static uint64_t generation() noexcept;
    SLUICE_NET_API static int64_t  current_pid() noexcept;
    SLUICE_NET_API static bool     is_poisoned(uint64_t init_gen, int64_t init_pid) noexcept;
};

class SLUICE_NET_API Reactor {
public:
    static constexpr uint64_t kWakeUdata = 0xFFFFFFFFFFFFFFFFULL;

    Reactor() noexcept = default;
    Reactor(const Reactor&) = delete;
    Reactor& operator=(const Reactor&) = delete;
    Reactor(Reactor&&) = delete;
    Reactor& operator=(Reactor&&) = delete;
    ~Reactor() noexcept;

    [[nodiscard]] cxx::Status init(const NetLoopConfig& cfg = {}) noexcept;
    [[nodiscard]] cxx::Status shutdown() noexcept;

    [[nodiscard]] bool valid() const noexcept {
        return kq_fd_.load(std::memory_order_acquire) >= 0 &&
               !closed_.load(std::memory_order_acquire) &&
               !closing_.load(std::memory_order_acquire);
    }

    void set_closing(bool v) noexcept {
        closing_.store(v, std::memory_order_release);
    }
    [[nodiscard]] bool is_closing() const noexcept {
        return closing_.load(std::memory_order_acquire);
    }

    [[nodiscard]] bool is_fork_poisoned() const noexcept;
    [[nodiscard]] bool is_fork_poisoned_fast() const noexcept {
        return ForkGuardApi::is_poisoned(
            init_fork_gen_.load(std::memory_order_relaxed),
            init_pid_.load(std::memory_order_relaxed));
    }
    [[nodiscard]] bool is_fork_poisoned_cold() const noexcept {
        return is_fork_poisoned() ||
               ForkGuardApi::current_pid() != init_pid_.load(std::memory_order_relaxed);
    }

    [[nodiscard]] int32_t  native_kq_fd() const noexcept { return kq_fd_.load(std::memory_order_acquire); }
    [[nodiscard]] int32_t  native_wake_fd() const noexcept { return wake_efd_.load(std::memory_order_acquire); }
    [[nodiscard]] void*    backend_state() const noexcept { return backend_state_; }
    [[nodiscard]] uint32_t active_fds() const noexcept { return active_fds_.load(std::memory_order_relaxed); }
    [[nodiscard]] uint32_t active_ops() const noexcept { return active_ops_.load(std::memory_order_relaxed); }
    [[nodiscard]] uint64_t kevent_wake_count() const noexcept { return kevent_polls_.load(std::memory_order_relaxed); }
    [[nodiscard]] uint64_t stale_event_drops() const noexcept { return stale_event_drops_.load(std::memory_order_relaxed); }

    [[nodiscard]] NetLoopStats stats() const noexcept;
    [[nodiscard]] bool try_stats(NetLoopStats& out) const noexcept;

    // Optional io_uring zero-copy controls (runtime-probed; safe no-op/unsupported on epoll/kqueue).
    [[nodiscard]] UringCapabilities uring_capabilities() const noexcept;
    [[nodiscard]] cxx::Status       configure_zero_copy(const ZeroCopyConfig& cfg) noexcept;
    [[nodiscard]] ZeroCopyStats     zero_copy_stats() const noexcept;
    [[nodiscard]] cxx::Status       register_pbuf_ring(
        uint16_t bgid, uint16_t entries, std::byte* base_addr, uint32_t buf_bytes) noexcept;
    void unregister_pbuf_ring(uint16_t bgid) noexcept;
    void replenish_pbuf(uint16_t bgid, uint16_t bid, std::byte* addr, uint32_t buf_bytes) noexcept;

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
    static void wake_trampoline(void* ctx) noexcept;
    void notify_wake() noexcept;

    // Cross-thread safe queues.
    void enqueue_cancel(IoOpNode* op) noexcept;
    void post_resume(NetResumeNode* node) noexcept;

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
    [[nodiscard]] cxx::Expected<uint32_t, cxx::Error> register_fd(
        int32_t fd, bool is_listener, uint32_t& out_gen) noexcept;
    [[nodiscard]] cxx::Status close_fd(uint32_t slot_idx, uint32_t gen) noexcept;
    [[nodiscard]] FdSlot*     get_slot(uint32_t slot_idx, uint32_t gen) noexcept;
    [[nodiscard]] const FdSlot* get_slot(uint32_t slot_idx, uint32_t gen) const noexcept;

    // Backpressure read suspension controls (T_reactor only).
    [[nodiscard]] cxx::Status suspend_read(uint32_t slot_idx, uint32_t gen) noexcept;
    [[nodiscard]] cxx::Status resume_read(uint32_t slot_idx, uint32_t gen) noexcept;

    // Arm/cancel an IoOpNode on T_reactor.
    // Returns true if the op was armed (caller suspends); false if completed/cancelled inline.
    [[nodiscard]] bool arm_op(uint32_t slot_idx, uint32_t gen, IoOpNode* op) noexcept;

    // Single-owner poll & drain primitives.
    std::size_t drain_local_ready_queue() noexcept;
    std::size_t drain_cancel_queue() noexcept;
    std::size_t drain_resume_queue() noexcept;
    [[nodiscard]] cxx::Expected<std::size_t, cxx::Error> wait_and_dispatch(int64_t timeout_ms) noexcept;
    void recycle_deferred_slots() noexcept;

    void enqueue_local_ready(IoOpNode* op) noexcept;

    // Invoked strictly by CancelCallbackNode (any thread).
    static void on_op_cancel_trampoline(void* ctx) noexcept;

    void set_in_poll(bool v) noexcept { in_poll_ = v; }
    [[nodiscard]] bool in_poll() const noexcept { return in_poll_; }

    // Called during NetLoop::shutdown() Step 5 after slc_cq_destroy() == SLC_OK.
    void spin_drain_external_refs() noexcept;

    // Close backend descriptor(s) and free owned slots after lifetime preconditions pass.
    void finalize_close_kq() noexcept;

    // Poison state without closing inherited descriptors (fork child).
    void mark_fork_closed() noexcept;

private:
    void push_change(int32_t fd, uint8_t filter, uint8_t action, uint64_t udata) noexcept;
    void strip_slot_changes(uint64_t target_udata) noexcept;
    void flush_changelist() noexcept;
    void dispatch_ready_event(uint32_t slot_idx, uint32_t gen, int32_t filter, uint32_t flags) noexcept;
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
    std::size_t              changelist_len_ = 0u;
    PendingChange            changelist_[kChangelistCapacity]{};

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
};

} // namespace net
} // namespace sluice

#endif // SLUICE_NET_REACTOR_HPP
