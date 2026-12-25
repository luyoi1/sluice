#include "net_internal.h"
#include <sluice/net/reactor.hpp>

#include <cerrno>
#include <cstdint>
#include <limits>
#include <new>
#include <poll.h>
#include <sys/epoll.h>
#include <sys/eventfd.h>
#include <unistd.h>

namespace sluice {
namespace net {
namespace {

// Persistent EPOLLET | EPOLLRDHUP edge-cache bits stored in FdSlot::reserved[1]
// (verified by Model C EpollPersistentET 6/6 mutations in check_net_op_lifecycle.py).
constexpr uint8_t kEdgeReadReady  = 1u << 0;
constexpr uint8_t kEdgeWriteReady = 1u << 1;
constexpr uint8_t kEdgeRdhup      = 1u << 2;
constexpr uint8_t kEdgeRegistered = 1u << 3;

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
        // EAGAIN means counter is already saturated (wakeup is pending).
        return;
    }
}

inline void drain_eventfd_raw(int wake_efd) noexcept {
    if (wake_efd < 0) {
        return;
    }
    uint64_t val = 0u;
    for (;;) {
        const ssize_t n = ::read(wake_efd, &val, sizeof(val));
        if (n > 0) {
            continue;
        }
        if (n < 0 && errno == EINTR) {
            continue;
        }
        return;
    }
}

inline uint32_t next_slot_generation(uint32_t g) noexcept {
    return (g == std::numeric_limits<uint32_t>::max()) ? 1u : (g + 1u);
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

inline int32_t register_persistent_epoll_slot(
    int32_t epfd, FdSlot& slot, uint32_t slot_idx, uint32_t gen,
    std::atomic<uint64_t>& ctl_counter) noexcept {
    if (epfd < 0 || slot.fd < 0) {
        return EBADF;
    }
    struct epoll_event ev{};
    ev.events = EPOLLET | EPOLLIN | EPOLLOUT | EPOLLRDHUP;
    ev.data.u64 = encode_slot_udata(gen, slot_idx);
    reactor_add(ctl_counter, uint64_t{1u});
    if (::epoll_ctl(epfd, EPOLL_CTL_ADD, slot.fd, &ev) == 0) {
        slot.reserved[0] = 1u;
        slot.reserved[1] = kEdgeRegistered;
        return 0;
    }
    int err = errno;
    if (err == EEXIST) {
        reactor_add(ctl_counter, uint64_t{1u});
        if (::epoll_ctl(epfd, EPOLL_CTL_MOD, slot.fd, &ev) == 0) {
            slot.reserved[0] = 1u;
            slot.reserved[1] = kEdgeRegistered;
            return 0;
        }
        err = errno;
    }
    return static_cast<int32_t>(err);
}

} // namespace

Reactor::~Reactor() noexcept {
    if ((kq_fd_.load(std::memory_order_acquire) >= 0 ||
         wake_efd_.load(std::memory_order_acquire) >= 0) &&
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

    const int epfd = ::epoll_create1(EPOLL_CLOEXEC);
    if (epfd < 0) {
        return detail::map_posix_errno(errno);
    }

    const int efd = ::eventfd(0u, EFD_NONBLOCK | EFD_CLOEXEC);
    if (efd < 0) {
        const int err = errno;
        (void)::close(epfd);
        return detail::map_posix_errno(err);
    }

    struct epoll_event wev{};
    wev.events = EPOLLIN | EPOLLET;
    wev.data.u64 = kWakeUdata;
    if (::epoll_ctl(epfd, EPOLL_CTL_ADD, efd, &wev) < 0) {
        const int err = errno;
        (void)::close(efd);
        (void)::close(epfd);
        return detail::map_posix_errno(err);
    }

    if (!cfg.external_slots.empty()) {
        slots_ = cfg.external_slots.data();
        owns_slots_ = false;
    } else {
        slots_ = new (std::nothrow) FdSlot[cap]{};
        if (slots_ == nullptr) {
            (void)::close(efd);
            (void)::close(epfd);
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

    kq_fd_.store(static_cast<int32_t>(epfd), std::memory_order_relaxed);
    wake_efd_.store(static_cast<int32_t>(efd), std::memory_order_relaxed);
    backend_state_ = nullptr;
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
    epoll_ctl_calls_.store(1u, std::memory_order_relaxed); // 1 for wake eventfd EPOLL_CTL_ADD
    in_poll_ = false;
    closing_.store(false, std::memory_order_relaxed);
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
    out.epoll_ctl_calls = epoll_ctl_calls_.load(std::memory_order_relaxed);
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
    return UringCapabilities{};
}

cxx::Status Reactor::configure_zero_copy(const ZeroCopyConfig& /*cfg*/) noexcept {
    return cxx::Error::invalid_arg;
}

ZeroCopyStats Reactor::zero_copy_stats() const noexcept {
    return ZeroCopyStats{};
}

cxx::Status Reactor::register_pbuf_ring(
    uint16_t /*bgid*/, uint16_t /*entries*/, std::byte* /*base_addr*/, uint32_t /*buf_bytes*/) noexcept {
    return cxx::Error::invalid_arg;
}

void Reactor::unregister_pbuf_ring(uint16_t /*bgid*/) noexcept {}

void Reactor::replenish_pbuf(
    uint16_t /*bgid*/, uint16_t /*bid*/, std::byte* /*addr*/, uint32_t /*buf_bytes*/) noexcept {}

cxx::Status Reactor::register_fixed_buffers(cxx::Span<const IoVec> /*bufs*/) noexcept {
    return cxx::Error::invalid_arg;
}

void Reactor::unregister_fixed_buffers() noexcept {}

bool Reactor::has_buffered_multishot(uint32_t /*slot_idx*/, uint32_t /*gen*/) const noexcept {
    return false;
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
        // Single non-blocking eventfd write (0 locks, 0 allocs, 0 slc_* calls).
        write_eventfd_raw(wake_efd_.load(std::memory_order_acquire));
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
    // NEVER touch `op` after pushing onto cancel_head_.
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
    // NEVER touch `node` after pushing onto resume_head_.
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
    const uint32_t gen = slot.generation;
    slot.fd = fd;
    slot.read_op = nullptr;
    slot.write_op = nullptr;
    slot.flags = static_cast<uint8_t>(kSlotInUse | (is_listener ? kSlotIsListener : 0u));
    slot.reserved[0] = 0u;
    slot.reserved[1] = 0u;
    slot.reserved[2] = 0u;

    // Persistent EPOLLET | EPOLLRDHUP: single EPOLL_CTL_ADD at registration time.
    const int32_t ep_err = register_persistent_epoll_slot(
        kq_fd_.load(std::memory_order_relaxed), slot, idx, gen, epoll_ctl_calls_);
    if (ep_err != 0) {
        slot.fd = -1;
        slot.flags = 0u;
        slot.reserved[0] = 0u;
        slot.reserved[1] = 0u;
        return detail::map_posix_errno(ep_err);
    }

    free_head_ = slot.next_free;
    slot.next_free = kInvalidSlot;
    out_gen = gen;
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
    const int32_t epfd = kq_fd_.load(std::memory_order_relaxed);
    if (slot->reserved[0] != 0u && epfd >= 0 && fd >= 0) {
        reactor_add(epoll_ctl_calls_, uint64_t{1u});
        (void)::epoll_ctl(epfd, EPOLL_CTL_DEL, fd, nullptr);
    }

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

    if (r_op != nullptr) {
        complete_op_sync_in_close(r_op);
    }
    if (w_op != nullptr) {
        complete_op_sync_in_close(w_op);
    }

    int32_t close_err = 0;
    const cxx::Status cst = SocketApi::close_raw(fd, close_err);

    if (in_poll_) {
        slot->next_free = deferred_free_head_;
        deferred_free_head_ = slot_idx;
    } else {
        slot->next_free = free_head_;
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
    // Persistent EPOLLET: 0 epoll_ctl calls on suspend_read; edges arriving while
    // suspended remain cached in slot->reserved[1] until resume_read().
    slot->flags = static_cast<uint8_t>(slot->flags | kSlotReadSuspended);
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
    if (slot->read_op != nullptr) {
        slot->flags = static_cast<uint8_t>(slot->flags | kSlotReadRegistered | kSlotReadInKq);
        // Dispatch immediately if a read/rdhup edge arrived while suspended (Model C invariant).
        if ((slot->reserved[1] & (kEdgeReadReady | kEdgeRdhup)) != 0u) {
            handle_read_ready(*slot, slot_idx, gen);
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
    FdSlot* const slot = get_slot(slot_idx, gen);
    if (slot == nullptr || op == nullptr) {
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

    op->reactor = this;
    op->slot_idx = slot_idx;
    op->slot_gen = gen;
    op->state.store(static_cast<uint8_t>(IoOpState::armed), std::memory_order_release);
    *slot_op = op;
    reactor_add(active_ops_, uint32_t{1u});

    if (op->cancel_token.valid()) {
        if (!op->cancel_reg.try_register(
                op->cancel_token, &Reactor::on_op_cancel_trampoline, op)) {
            // Token already cancelled before registration: retire synchronously without suspending.
            *slot_op = nullptr;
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
        // Persistent EPOLLET: 0 epoll_ctl calls; consume cached read/rdhup edge if present.
        if ((slot->reserved[1] & (kEdgeReadReady | kEdgeRdhup)) != 0u) {
            handle_read_ready(*slot, slot_idx, gen);
        }
    } else {
        slot->flags = static_cast<uint8_t>(slot->flags | kSlotWriteRegistered | kSlotWriteInKq);
        if (op->kind == IoOpKind::connect) {
            if ((slot->reserved[1] & kEdgeWriteReady) != 0u) {
                handle_write_ready(*slot, slot_idx, gen);
            } else {
                struct pollfd pfd{};
                pfd.fd = slot->fd;
                pfd.events = POLLOUT;
                int prc = 0;
                do {
                    prc = ::poll(&pfd, 1u, 0);
                } while (prc < 0 && errno == EINTR);
                if (prc > 0 && (pfd.revents & (POLLOUT | POLLERR | POLLHUP)) != 0) {
                    slot->reserved[1] = static_cast<uint8_t>(slot->reserved[1] | kEdgeWriteReady);
                    handle_write_ready(*slot, slot_idx, gen);
                }
            }
        } else if ((slot->reserved[1] & kEdgeWriteReady) != 0u) {
            handle_write_ready(*slot, slot_idx, gen);
        }
    }
    return true;
}

bool Reactor::arm_futex_wait(IoOpNode* op) noexcept {
    if (op != nullptr) {
        op->has_error = true;
        op->result_err = cxx::Error::invalid_arg;
        op->state.store(static_cast<uint8_t>(IoOpState::retired), std::memory_order_release);
    }
    return false;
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
    // Reverse LIFO to FIFO.
    IoOpNode* rev = nullptr;
    while (list != nullptr) {
        IoOpNode* const next = list->next_cancel;
        list->next_cancel = rev;
        rev = list;
        list = next;
    }
    std::size_t count = 0u;
    const uint32_t cap = slot_cap_.load(std::memory_order_relaxed);
    while (rev != nullptr) {
        IoOpNode* const op = rev;
        rev = op->next_cancel;
        op->next_cancel = nullptr;

        // N-4: Verify slot generation and pointer identity before unlinking from FdSlot.
        // Persistent EPOLLET: 0 epoll_ctl calls on cancel!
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

        // Wait until on_op_cancel_trampoline has fully returned from notify_wake().
        op->cancel_reg.unregister();

        // Preserve already-transferred bytes / dequeued UDP datagrams so they are never silently dropped.
        if (op->io_transferred_before_cancel) {
            op->has_error = false;
        }

        op->state.store(static_cast<uint8_t>(IoOpState::retired), std::memory_order_release);
        reactor_sub(active_ops_, uint32_t{1u});
        reactor_add(ops_cancelled_, uint64_t{1u});
        ++count;
        op->dispatch_completion();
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
    if (!valid()) {
        return cxx::Error::invalid_arg;
    }
    if (is_fork_poisoned()) {
        return cxx::Error::fork_poisoned;
    }

    const int32_t epfd = kq_fd_.load(std::memory_order_relaxed);
    struct epoll_event ev_buf[kPollEventBatchSize]{};

    constexpr uint64_t kNsPerMs = 1000000ULL;
    constexpr uint64_t kMaxEpollMs = static_cast<uint64_t>(std::numeric_limits<int>::max());
    constexpr uint64_t kMaxDeltaMs = std::numeric_limits<uint64_t>::max() / kNsPerMs;
    constexpr uint64_t kClampMs = (kMaxEpollMs < kMaxDeltaMs) ? kMaxEpollMs : kMaxDeltaMs;
    uint64_t deadline_ns = 0u;
    if (timeout_ms > 0) {
        const uint64_t req_ms = static_cast<uint64_t>(timeout_ms);
        const uint64_t clamped_ms = (req_ms > kClampMs) ? kClampMs : req_ms;
        const uint64_t now0 = slc_monotonic_now_ns();
        const uint64_t delta_ns = clamped_ms * kNsPerMs;
        deadline_ns = (std::numeric_limits<uint64_t>::max() - now0 < delta_ns)
                          ? std::numeric_limits<uint64_t>::max()
                          : (now0 + delta_ns);
    }

    std::size_t total_dispatched = 0u;
    for (;;) {
        int nev = 0;
        if (timeout_ms < 0) {
            do {
                nev = ::epoll_wait(epfd, ev_buf, static_cast<int>(kPollEventBatchSize), -1);
            } while (nev < 0 && errno == EINTR);
        } else if (timeout_ms == 0) {
            do {
                nev = ::epoll_wait(epfd, ev_buf, static_cast<int>(kPollEventBatchSize), 0);
            } while (nev < 0 && errno == EINTR);
        } else {
            for (;;) {
                const uint64_t cur = slc_monotonic_now_ns();
                const uint64_t rem_ns = (cur >= deadline_ns) ? 0u : (deadline_ns - cur);
                const uint64_t rem_ms_u64 =
                    (rem_ns == 0u) ? 0u : (((rem_ns - 1u) / kNsPerMs) + 1u);
                const int rem_ms = (rem_ms_u64 > kMaxEpollMs)
                    ? std::numeric_limits<int>::max()
                    : static_cast<int>(rem_ms_u64);
                nev = ::epoll_wait(epfd, ev_buf, static_cast<int>(kPollEventBatchSize), rem_ms);
                if (nev >= 0) {
                    break;
                }
                if (errno != EINTR) {
                    break;
                }
                if (slc_monotonic_now_ns() >= deadline_ns) {
                    nev = 0;
                    break;
                }
            }
        }

        if (nev < 0) {
            return detail::map_posix_errno(errno);
        }
        reactor_add(kevent_polls_, uint64_t{1u});

        bool woke = false;
        std::size_t batch_dispatched = 0u;
        for (int i = 0; i < nev; ++i) {
            const struct epoll_event& ev = ev_buf[i];
            const uint64_t udata = ev.data.u64;
            if (udata == kWakeUdata) {
                drain_eventfd_raw(wake_efd_.load(std::memory_order_relaxed));
                reactor_add(wake_events_received_, uint64_t{1u});
                woke = true;
                ++batch_dispatched;
                continue;
            }
            const uint32_t gen = decode_udata_gen(udata);
            const uint32_t slot_idx = decode_udata_slot(udata);
            dispatch_ready_event(slot_idx, gen, 0, ev.events);
            ++batch_dispatched;
        }
        total_dispatched += batch_dispatched;

        // If any op completed, a cross-thread wake arrived, timeout_ms == 0, or epoll_wait
        // timed out (nev == 0), return immediately. Otherwise, all events in this batch were
        // purely cached non-armed-direction EPOLLET edges: continue waiting for remaining timeout.
        if (woke ||
            local_ready_head_ != nullptr ||
            has_pending_cross_thread_work() ||
            is_wake_pending_seq_cst() ||
            nev == 0 ||
            timeout_ms == 0) {
            break;
        }
        if (timeout_ms > 0 && slc_monotonic_now_ns() >= deadline_ns) {
            break;
        }
    }

    if (total_dispatched > 0u) {
        reactor_add(kevent_events_dispatched_, static_cast<uint64_t>(total_dispatched));
    }
    return total_dispatched;
}

void Reactor::dispatch_ready_event(
    uint32_t slot_idx, uint32_t gen, int32_t /*filter*/, uint32_t events) noexcept {
    FdSlot* slot = get_slot(slot_idx, gen);
    if (slot == nullptr) {
        reactor_add(stale_event_drops_, uint64_t{1u});
        return;
    }

    // Persistent EPOLLET | EPOLLRDHUP: ALWAYS cache edge bits in slot->reserved[1]
    // even when kSlotReadSuspended is set so no edge is ever lost (Model C invariant).
    if ((events & EPOLLIN) != 0u) {
        slot->reserved[1] = static_cast<uint8_t>(slot->reserved[1] | kEdgeReadReady);
    }
    if ((events & EPOLLOUT) != 0u) {
        slot->reserved[1] = static_cast<uint8_t>(slot->reserved[1] | kEdgeWriteReady);
    }
    if ((events & (EPOLLRDHUP | EPOLLHUP)) != 0u) {
        slot->reserved[1] = static_cast<uint8_t>(slot->reserved[1] | kEdgeRdhup);
    }
    if ((events & EPOLLERR) != 0u) {
        // Transient errors (e.g., connected UDP ICMP ECONNREFUSED) must NOT latch
        // permanent kEdgeRdhup; mark read+write ready so the error is consumed and
        // cleared cleanly on subsequent EAGAIN / ::poll()==0 (RB-5).
        slot->reserved[1] = static_cast<uint8_t>(slot->reserved[1] | kEdgeReadReady | kEdgeWriteReady);
    }
    if ((events & EPOLLHUP) != 0u) {
        slot->reserved[1] = static_cast<uint8_t>(slot->reserved[1] | kEdgeWriteReady);
    }

    const bool want_read =
        (slot->read_op != nullptr) &&
        ((slot->flags & kSlotReadSuspended) == 0u) &&
        ((slot->reserved[1] & (kEdgeReadReady | kEdgeRdhup)) != 0u);
    const bool want_write =
        (slot->write_op != nullptr) &&
        ((slot->reserved[1] & kEdgeWriteReady) != 0u);

    if (want_read) {
        handle_read_ready(*slot, slot_idx, gen);
    }

    slot = get_slot(slot_idx, gen);
    if (slot == nullptr) {
        return;
    }

    if (want_write && slot->write_op != nullptr &&
        (slot->reserved[1] & kEdgeWriteReady) != 0u) {
        handle_write_ready(*slot, slot_idx, gen);
    }
}

void Reactor::complete_op_won_by_reactor(
    FdSlot& slot, IoOpNode* op, bool is_read,
    bool has_err, cxx::Error err, int32_t os_err,
    std::size_t bytes, int32_t accepted_fd,
    uint16_t result_flags) noexcept {
    if (is_read) {
        slot.read_op = nullptr;
        slot.flags = static_cast<uint8_t>(slot.flags & ~kSlotReadInKq);
    } else {
        slot.write_op = nullptr;
        slot.flags = static_cast<uint8_t>(slot.flags & ~kSlotWriteInKq);
    }
    op->has_error = has_err;
    op->result_err = err;
    op->result_os_err = os_err;
    op->result_bytes = bytes;
    op->accepted_fd = accepted_fd;
    op->result_flags = result_flags;
    op->cancel_reg.unregister();
    op->state.store(static_cast<uint8_t>(IoOpState::retired), std::memory_order_release);
    reactor_sub(active_ops_, uint32_t{1u});
    enqueue_local_ready(op);
}

void Reactor::handle_read_ready(FdSlot& slot, uint32_t /*slot_idx*/, uint32_t /*gen*/) noexcept {
    IoOpNode* const op = slot.read_op;
    if (op == nullptr) {
        return;
    }
    if (op->state.load(std::memory_order_acquire) != static_cast<uint8_t>(IoOpState::armed)) {
        return;
    }

    if (op->kind == IoOpKind::wait_readable) {
        if ((slot.reserved[1] & kEdgeRdhup) == 0u) {
            struct pollfd pfd{};
            pfd.fd = slot.fd;
            pfd.events = POLLIN;
            int prc = 0;
            do {
                prc = ::poll(&pfd, 1u, 0);
            } while (prc < 0 && errno == EINTR);
            if (prc == 0) {
                slot.reserved[1] = static_cast<uint8_t>(slot.reserved[1] & ~kEdgeReadReady);
                if (op->state.load(std::memory_order_acquire) == static_cast<uint8_t>(IoOpState::armed)) {
                    slot.flags = static_cast<uint8_t>(slot.flags | kSlotReadInKq);
                }
                return;
            }
        }
        uint8_t expected = static_cast<uint8_t>(IoOpState::armed);
        if (op->state.compare_exchange_strong(
                expected, static_cast<uint8_t>(IoOpState::completed),
                std::memory_order_acq_rel, std::memory_order_acquire)) {
            complete_op_won_by_reactor(slot, op, true, false, cxx::Error::internal, 0, 0u, -1);
        }
        return;
    }

    if (op->kind == IoOpKind::accept) {
        auto* peer_ep = static_cast<Endpoint*>(op->buf_ptr);
        const bool nodelay = (op->flags & 1u) != 0u;
        const SocketResult sr = SocketApi::accept_nonblock(slot.fd, peer_ep, nodelay);
        if (sr.has_error && sr.err == cxx::Error::busy) {
            slot.reserved[1] = static_cast<uint8_t>(slot.reserved[1] & ~kEdgeReadReady);
            if (op->state.load(std::memory_order_acquire) == static_cast<uint8_t>(IoOpState::armed)) {
                slot.flags = static_cast<uint8_t>(slot.flags | kSlotReadInKq);
            }
            return;
        }
        uint8_t expected = static_cast<uint8_t>(IoOpState::armed);
        if (op->state.compare_exchange_strong(
                expected, static_cast<uint8_t>(IoOpState::completed),
                std::memory_order_acq_rel, std::memory_order_acquire)) {
            complete_op_won_by_reactor(
                slot, op, true, sr.has_error, sr.err, sr.os_err, 0u, sr.fd);
        } else if (!sr.has_error && sr.fd >= 0) {
            int32_t close_err = 0;
            (void)SocketApi::close_raw(sr.fd, close_err);
        }
        return;
    }

    if (op->kind == IoOpKind::accept_uds) {
        auto* peer_addr = static_cast<UnixAddress*>(op->addr_ptr);
        const SocketResult sr = SocketApi::accept_uds_nonblock(slot.fd, peer_addr);
        if (sr.has_error && sr.err == cxx::Error::busy) {
            slot.reserved[1] = static_cast<uint8_t>(slot.reserved[1] & ~kEdgeReadReady);
            if (op->state.load(std::memory_order_acquire) == static_cast<uint8_t>(IoOpState::armed)) {
                slot.flags = static_cast<uint8_t>(slot.flags | kSlotReadInKq);
            }
            return;
        }
        uint8_t expected = static_cast<uint8_t>(IoOpState::armed);
        if (op->state.compare_exchange_strong(
                expected, static_cast<uint8_t>(IoOpState::completed),
                std::memory_order_acq_rel, std::memory_order_acquire)) {
            complete_op_won_by_reactor(
                slot, op, true, sr.has_error, sr.err, sr.os_err, 0u, sr.fd);
        } else if (!sr.has_error && sr.fd >= 0) {
            int32_t close_err = 0;
            (void)SocketApi::close_raw(sr.fd, close_err);
        }
        return;
    }

    if (op->kind == IoOpKind::recv_from) {
        SocketAddr local_peer{};
        bool local_trunc = false;
        int32_t os_err = 0;
        auto rr = SocketApi::recvfrom_nonblock(
            slot.fd, op->buf_ptr, op->buf_len, local_peer, local_trunc, os_err);
        if (!rr.has_value() && rr.error() == cxx::Error::busy) {
            slot.reserved[1] = static_cast<uint8_t>(slot.reserved[1] & ~kEdgeReadReady);
            if (op->state.load(std::memory_order_acquire) == static_cast<uint8_t>(IoOpState::armed)) {
                slot.flags = static_cast<uint8_t>(slot.flags | kSlotReadInKq);
            }
            return;
        }
        const bool has_err = !rr.has_value();
        const cxx::Error local_err = has_err ? rr.error() : cxx::Error::internal;
        const std::size_t local_bytes = has_err ? 0u : *rr;
        const uint16_t local_flags = local_trunc ? kIoResultFlagTruncated : 0u;
        if (!has_err && local_bytes > 0u) {
            record_bytes_read(local_bytes);
        }

        uint8_t expected = static_cast<uint8_t>(IoOpState::armed);
        if (op->state.compare_exchange_strong(
                expected, static_cast<uint8_t>(IoOpState::completed),
                std::memory_order_acq_rel, std::memory_order_acquire)) {
            if (!has_err && op->addr_ptr != nullptr) {
                *static_cast<SocketAddr*>(op->addr_ptr) = local_peer;
            }
            complete_op_won_by_reactor(
                slot, op, true, has_err, local_err, os_err, local_bytes, -1, local_flags);
        } else if (!has_err) {
            if (op->addr_ptr != nullptr) {
                *static_cast<SocketAddr*>(op->addr_ptr) = local_peer;
            }
            op->result_flags = local_flags;
            op->result_bytes = local_bytes;
            op->io_transferred_before_cancel = true;
        }
        return;
    }

    if (op->kind == IoOpKind::read) {
        int32_t os_err = 0;
        auto rr = SocketApi::recv_nonblock(slot.fd, op->buf_ptr, op->buf_len, os_err);
        if (!rr.has_value() && rr.error() == cxx::Error::busy) {
            // Only clear kEdgeReadReady on EAGAIN/EWOULDBLOCK; NEVER on partial read!
            slot.reserved[1] = static_cast<uint8_t>(slot.reserved[1] & ~kEdgeReadReady);
            if (op->state.load(std::memory_order_acquire) == static_cast<uint8_t>(IoOpState::armed)) {
                slot.flags = static_cast<uint8_t>(slot.flags | kSlotReadInKq);
            }
            return;
        }
        const bool has_err = !rr.has_value();
        const cxx::Error local_err = has_err ? rr.error() : cxx::Error::internal;
        const std::size_t local_bytes = has_err ? 0u : *rr;
        if (!has_err && local_bytes > 0u) {
            record_bytes_read(local_bytes);
        }

        uint8_t expected = static_cast<uint8_t>(IoOpState::armed);
        if (op->state.compare_exchange_strong(
                expected, static_cast<uint8_t>(IoOpState::completed),
                std::memory_order_acq_rel, std::memory_order_acquire)) {
            complete_op_won_by_reactor(
                slot, op, true, has_err, local_err, os_err, local_bytes, -1);
        } else if (!has_err && local_bytes > 0u) {
            op->result_bytes = local_bytes;
            op->io_transferred_before_cancel = true;
        }
    }
}

void Reactor::handle_write_ready(FdSlot& slot, uint32_t /*slot_idx*/, uint32_t /*gen*/) noexcept {
    IoOpNode* const op = slot.write_op;
    if (op == nullptr) {
        return;
    }
    if (op->state.load(std::memory_order_acquire) != static_cast<uint8_t>(IoOpState::armed)) {
        return;
    }

    if (op->kind == IoOpKind::wait_writable) {
        struct pollfd pfd{};
        pfd.fd = slot.fd;
        pfd.events = POLLOUT;
        int prc = 0;
        do {
            prc = ::poll(&pfd, 1u, 0);
        } while (prc < 0 && errno == EINTR);
        if (prc == 0 || (prc > 0 && (pfd.revents & (POLLOUT | POLLERR)) == 0)) {
            slot.reserved[1] = static_cast<uint8_t>(slot.reserved[1] & ~kEdgeWriteReady);
            if (op->state.load(std::memory_order_acquire) == static_cast<uint8_t>(IoOpState::armed)) {
                slot.flags = static_cast<uint8_t>(slot.flags | kSlotWriteInKq);
            }
            return;
        }
        uint8_t expected = static_cast<uint8_t>(IoOpState::armed);
        if (op->state.compare_exchange_strong(
                expected, static_cast<uint8_t>(IoOpState::completed),
                std::memory_order_acq_rel, std::memory_order_acquire)) {
            complete_op_won_by_reactor(slot, op, false, false, cxx::Error::internal, 0, 0u, -1);
        }
        return;
    }

    if (op->kind == IoOpKind::connect) {
        int32_t os_err = 0;
        const cxx::Status cst = SocketApi::check_so_error(slot.fd, os_err);
        const bool has_err = !cst.has_value();
        const cxx::Error local_err = has_err ? cst.error() : cxx::Error::internal;
        uint8_t expected = static_cast<uint8_t>(IoOpState::armed);
        if (op->state.compare_exchange_strong(
                expected, static_cast<uint8_t>(IoOpState::completed),
                std::memory_order_acq_rel, std::memory_order_acquire)) {
            complete_op_won_by_reactor(slot, op, false, has_err, local_err, os_err, 0u, -1);
        }
        return;
    }

    if (op->kind == IoOpKind::send_to) {
        if (op->addr_ptr == nullptr) {
            uint8_t expected = static_cast<uint8_t>(IoOpState::armed);
            if (op->state.compare_exchange_strong(
                    expected, static_cast<uint8_t>(IoOpState::completed),
                    std::memory_order_acq_rel, std::memory_order_acquire)) {
                complete_op_won_by_reactor(
                    slot, op, false, true, cxx::Error::invalid_arg, EINVAL, 0u, -1);
            }
            return;
        }
        const SocketAddr peer = *static_cast<const SocketAddr*>(op->addr_ptr);
        int32_t os_err = 0;
        auto wr = SocketApi::sendto_nonblock(slot.fd, op->buf_ptr, op->buf_len, peer, os_err);
        if (!wr.has_value() && wr.error() == cxx::Error::busy) {
            slot.reserved[1] = static_cast<uint8_t>(slot.reserved[1] & ~kEdgeWriteReady);
            if (op->state.load(std::memory_order_acquire) == static_cast<uint8_t>(IoOpState::armed)) {
                slot.flags = static_cast<uint8_t>(slot.flags | kSlotWriteInKq);
            }
            return;
        }
        const bool has_err = !wr.has_value();
        const cxx::Error local_err = has_err ? wr.error() : cxx::Error::internal;
        const std::size_t local_bytes = has_err ? 0u : *wr;
        if (!has_err && local_bytes > 0u) {
            record_bytes_written(local_bytes);
        }

        uint8_t expected = static_cast<uint8_t>(IoOpState::armed);
        if (op->state.compare_exchange_strong(
                expected, static_cast<uint8_t>(IoOpState::completed),
                std::memory_order_acq_rel, std::memory_order_acquire)) {
            complete_op_won_by_reactor(
                slot, op, false, has_err, local_err, os_err, local_bytes, -1);
        } else if (!has_err) {
            op->result_bytes = local_bytes;
            op->io_transferred_before_cancel = true;
        }
        return;
    }

    if (op->kind == IoOpKind::write || op->kind == IoOpKind::writev) {
        int32_t os_err = 0;
        auto wr = (op->kind == IoOpKind::writev)
            ? SocketApi::writev_nonblock(slot.fd, static_cast<const IoVec*>(op->buf_ptr), op->buf_len, os_err)
            : SocketApi::send_nonblock(slot.fd, op->buf_ptr, op->buf_len, os_err);
        if (!wr.has_value() && wr.error() == cxx::Error::busy) {
            slot.reserved[1] = static_cast<uint8_t>(slot.reserved[1] & ~kEdgeWriteReady);
            if (op->state.load(std::memory_order_acquire) == static_cast<uint8_t>(IoOpState::armed)) {
                slot.flags = static_cast<uint8_t>(slot.flags | kSlotWriteInKq);
            }
            return;
        }
        const bool has_err = !wr.has_value();
        const cxx::Error local_err = has_err ? wr.error() : cxx::Error::internal;
        const std::size_t local_bytes = has_err ? 0u : *wr;
        if (!has_err && local_bytes > 0u) {
            record_bytes_written(local_bytes);
        }

        uint8_t expected = static_cast<uint8_t>(IoOpState::armed);
        if (op->state.compare_exchange_strong(
                expected, static_cast<uint8_t>(IoOpState::completed),
                std::memory_order_acq_rel, std::memory_order_acquire)) {
            complete_op_won_by_reactor(
                slot, op, false, has_err, local_err, os_err, local_bytes, -1);
        } else if (!has_err && local_bytes > 0u) {
            op->result_bytes = local_bytes;
            op->io_transferred_before_cancel = true;
        }
    }
}

void Reactor::complete_op_sync_in_close(IoOpNode* op) noexcept {
    uint8_t expected = static_cast<uint8_t>(IoOpState::armed);
    if (op->state.compare_exchange_strong(
            expected, static_cast<uint8_t>(IoOpState::completed),
            std::memory_order_acq_rel, std::memory_order_acquire)) {
        op->has_error = true;
        op->result_err = cxx::Error::cancelled;
        op->result_os_err = ECANCELED;
        op->cancel_reg.unregister();
        op->state.store(static_cast<uint8_t>(IoOpState::retired), std::memory_order_release);
        reactor_sub(active_ops_, uint32_t{1u});
        enqueue_local_ready(op);
    }
    // If CAS failed, cancel_head_ owns op and drain_cancel_queue() will retire it.
}

void Reactor::fail_slot_ops_on_reg_error(
    FdSlot& slot, bool fail_read, bool fail_write, int32_t os_err) noexcept {
    const cxx::Error mapped = detail::map_posix_errno(os_err);
    if (fail_read) {
        slot.flags = static_cast<uint8_t>(slot.flags & ~kSlotReadInKq);
        IoOpNode* const op = slot.read_op;
        if (op != nullptr) {
            uint8_t expected = static_cast<uint8_t>(IoOpState::armed);
            if (op->state.compare_exchange_strong(
                    expected, static_cast<uint8_t>(IoOpState::completed),
                    std::memory_order_acq_rel, std::memory_order_acquire)) {
                complete_op_won_by_reactor(slot, op, true, true, mapped, os_err, 0u, -1);
            }
        }
    }
    if (fail_write) {
        slot.flags = static_cast<uint8_t>(slot.flags & ~kSlotWriteInKq);
        IoOpNode* const op = slot.write_op;
        if (op != nullptr) {
            uint8_t expected = static_cast<uint8_t>(IoOpState::armed);
            if (op->state.compare_exchange_strong(
                    expected, static_cast<uint8_t>(IoOpState::completed),
                    std::memory_order_acq_rel, std::memory_order_acquire)) {
                complete_op_won_by_reactor(slot, op, false, true, mapped, os_err, 0u, -1);
            }
        }
    }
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
    const int32_t efd = wake_efd_.exchange(-1, std::memory_order_acq_rel);
    if (efd >= 0) {
        (void)::close(efd);
    }
    const int32_t epfd = kq_fd_.exchange(-1, std::memory_order_acq_rel);
    if (epfd >= 0) {
        (void)::close(epfd);
    }
    backend_state_ = nullptr;
    changelist_len_ = 0u;
    release_slot_storage();
}

void Reactor::mark_fork_closed() noexcept {
    closing_.store(true, std::memory_order_release);
    closed_.store(true, std::memory_order_seq_cst);
    wake_efd_.store(-1, std::memory_order_relaxed);
    kq_fd_.store(-1, std::memory_order_relaxed);
    backend_state_ = nullptr;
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
