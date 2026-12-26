#include "net_internal.h"
#include <sluice/net/reactor.hpp>

#include <cerrno>
#include <cstdint>
#include <limits>
#include <new>
#include <poll.h>
#include <sys/event.h>
#include <sys/time.h>
#include <unistd.h>

namespace sluice {
namespace net {
namespace {

constexpr uintptr_t kWakeIdent = uintptr_t{0x534C4357u};

inline void trigger_evfilt_user_raw(int kq_fd) noexcept {
    if (kq_fd < 0) {
        return;
    }
    struct kevent ev{};
    EV_SET(&ev, kWakeIdent, EVFILT_USER, 0, NOTE_TRIGGER, 0,
           reinterpret_cast<void*>(static_cast<uintptr_t>(Reactor::kWakeUdata)));
    while (::kevent(kq_fd, &ev, 1, nullptr, 0, nullptr) < 0 && errno == EINTR) {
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

} // namespace

Reactor::~Reactor() noexcept {
    if (kq_fd_.load(std::memory_order_acquire) >= 0 && !closed_.load(std::memory_order_acquire)) {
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

    const int kq = ::kqueue();
    if (kq < 0) {
        return detail::map_posix_errno(errno);
    }
    int32_t os_err = 0;
    if (!detail::set_fd_cloexec(kq, os_err)) {
        (void)::close(kq);
        return detail::map_posix_errno(os_err);
    }

    struct kevent ev{};
    EV_SET(&ev, kWakeIdent, EVFILT_USER, EV_ADD | EV_CLEAR, 0, 0,
           reinterpret_cast<void*>(static_cast<uintptr_t>(kWakeUdata)));
    int rc = -1;
    do {
        rc = ::kevent(kq, &ev, 1, nullptr, 0, nullptr);
    } while (rc < 0 && errno == EINTR);
    if (rc < 0) {
        const int err = errno;
        (void)::close(kq);
        return detail::map_posix_errno(err);
    }

    if (!cfg.external_slots.empty()) {
        slots_ = cfg.external_slots.data();
        owns_slots_ = false;
    } else {
        slots_ = new (std::nothrow) FdSlot[cap]{};
        if (slots_ == nullptr) {
            (void)::close(kq);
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

    kq_fd_.store(static_cast<int32_t>(kq), std::memory_order_relaxed);
    wake_efd_.store(-1, std::memory_order_relaxed);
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
    kevent_changelist_ops_.store(0u, std::memory_order_relaxed);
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
    out.kevent_changelist_ops = kevent_changelist_ops_.load(std::memory_order_relaxed);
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
        // Single non-blocking kernel trigger (0 locks, 0 allocs, 0 slc_* calls, 0 inline resumes).
        trigger_evfilt_user_raw(kq_fd_.load(std::memory_order_acquire));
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
    free_head_ = slot.next_free;
    slot.next_free = kInvalidSlot;
    slot.fd = fd;
    slot.read_op = nullptr;
    slot.write_op = nullptr;
    slot.flags = static_cast<uint8_t>(kSlotInUse | (is_listener ? kSlotIsListener : 0u));
    slot.reserved[0] = 0u;
    slot.reserved[1] = 0u;
    slot.reserved[2] = 0u;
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
    const uint64_t udata = encode_slot_udata(gen, slot_idx);
    const bool read_reg = (slot->flags & kSlotReadRegistered) != 0u;
    const bool write_reg = (slot->flags & kSlotWriteRegistered) != 0u;

    // N-3 Fix #1: Strip any pending changelist entries for (slot_idx, gen) BEFORE EV_DELETE/::close(fd).
    strip_slot_changes(udata);

    // Explicitly remove persistent EV_CLEAR filters before closing fd (prevents fd-reuse collisions).
    const int32_t kqfd = kq_fd_.load(std::memory_order_relaxed);
    if ((read_reg || write_reg) && kqfd >= 0 && fd >= 0) {
        struct kevent del_ev[2]{};
        struct kevent receipt[2]{};
        int ndel = 0;
        if (read_reg) {
            EV_SET(&del_ev[ndel++], static_cast<uintptr_t>(fd), EVFILT_READ,
                   EV_DELETE | EV_RECEIPT, 0, 0,
                   reinterpret_cast<void*>(static_cast<uintptr_t>(udata)));
        }
        if (write_reg) {
            EV_SET(&del_ev[ndel++], static_cast<uintptr_t>(fd), EVFILT_WRITE,
                   EV_DELETE | EV_RECEIPT, 0, 0,
                   reinterpret_cast<void*>(static_cast<uintptr_t>(udata)));
        }
        struct timespec zero{0, 0};
        reactor_add(kevent_changelist_ops_, static_cast<uint64_t>(ndel));
        while (::kevent(kqfd, del_ev, ndel, receipt, ndel, &zero) < 0 && errno == EINTR) {
        }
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
    // Persistent EV_CLEAR: 0 changelist ops on suspend_read; any edge arriving while
    // suspended is cached in slot->reserved[0] until resume_read().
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
        if ((slot->flags & kSlotReadRegistered) == 0u) {
            slot->flags = static_cast<uint8_t>(slot->flags | kSlotReadRegistered | kSlotReadInKq);
            push_change(slot->fd, kChangeFilterRead, kChangeAddClear, encode_slot_udata(gen, slot_idx));
        } else {
            slot->flags = static_cast<uint8_t>(slot->flags | kSlotReadInKq);
            // Dispatch immediately if a read/EOF edge arrived while suspended.
            if ((slot->reserved[0] & (kKqEdgeReadReady | kKqEdgeReadEof)) != 0u) {
                handle_read_ready(*slot, slot_idx, gen);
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

    const uint64_t udata = encode_slot_udata(gen, slot_idx);
    if (is_read) {
        slot->flags = static_cast<uint8_t>(slot->flags & ~kSlotReadSuspended);
        if ((slot->flags & kSlotReadRegistered) == 0u) {
            slot->flags = static_cast<uint8_t>(slot->flags | kSlotReadRegistered | kSlotReadInKq);
            push_change(slot->fd, kChangeFilterRead, kChangeAddClear, udata);
        } else {
            slot->flags = static_cast<uint8_t>(slot->flags | kSlotReadInKq);
            if ((slot->reserved[0] & (kKqEdgeReadReady | kKqEdgeReadEof)) != 0u) {
                handle_read_ready(*slot, slot_idx, gen);
            }
        }
    } else {
        if ((slot->flags & kSlotWriteRegistered) == 0u) {
            slot->flags = static_cast<uint8_t>(slot->flags | kSlotWriteRegistered | kSlotWriteInKq);
            push_change(slot->fd, kChangeFilterWrite, kChangeAddClear, udata);
        } else {
            slot->flags = static_cast<uint8_t>(slot->flags | kSlotWriteInKq);
            if ((slot->reserved[0] & (kKqEdgeWriteReady | kKqEdgeWriteEof)) != 0u) {
                handle_write_ready(*slot, slot_idx, gen);
            }
        }
    }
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
        if (slots_ != nullptr && op->slot_idx < cap) {
            FdSlot& slot = slots_[op->slot_idx];
            if ((slot.flags & kSlotInUse) != 0u && slot.generation == op->slot_gen) {
                if (slot.read_op == op) {
                    slot.read_op = nullptr;
                } else if (slot.write_op == op) {
                    slot.write_op = nullptr;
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

void Reactor::push_change(int32_t fd, uint8_t filter, uint8_t action, uint64_t udata) noexcept {
    // Coalesce only against the most recent pending change for (fd, filter, udata)
    // so [AddEnableDispatch, Disable, EnableDispatch] never drops the final EnableDispatch.
    for (std::size_t i = changelist_len_; i > 0u; --i) {
        PendingChange& c = changelist_[i - 1u];
        if (c.fd == fd && c.filter == filter && c.udata == udata) {
            if (c.action == action) {
                return;
            }
            if (c.action == kChangeAddEnableDispatch && action == kChangeEnableDispatch) {
                return;
            }
            if (c.action != kChangeAddEnableDispatch && c.action != kChangeAddClear) {
                c.action = action;
                return;
            }
            break;
        }
    }
    if (changelist_len_ == kChangelistCapacity) {
        flush_changelist();
    }
    PendingChange& dst = changelist_[changelist_len_++];
    dst.fd = fd;
    dst.filter = filter;
    dst.action = action;
    dst.pad = 0u;
    dst.udata = udata;
}

void Reactor::strip_slot_changes(uint64_t target_udata) noexcept {
    std::size_t write = 0u;
    for (std::size_t read = 0u; read < changelist_len_; ++read) {
        if (changelist_[read].udata != target_udata) {
            if (write != read) {
                changelist_[write] = changelist_[read];
            }
            ++write;
        }
    }
    changelist_len_ = write;
}

void Reactor::flush_changelist() noexcept {
    const int32_t kqfd = kq_fd_.load(std::memory_order_relaxed);
    if (changelist_len_ == 0u || kqfd < 0 || is_fork_poisoned()) {
        changelist_len_ = 0u;
        return;
    }

    struct kevent kbuf[kChangelistCapacity]{};
    struct kevent err_ev[kChangelistCapacity]{};
    const int n = static_cast<int>(changelist_len_);

    for (std::size_t i = 0u; i < changelist_len_; ++i) {
        const PendingChange& c = changelist_[i];
        const int16_t kfilter = (c.filter == kChangeFilterRead) ? EVFILT_READ : EVFILT_WRITE;
        uint16_t kflags = EV_RECEIPT; // N-3 Fix #2: never abort batch & never drop ready events
        switch (c.action) {
        case kChangeAddEnableDispatch:
            kflags = static_cast<uint16_t>(kflags | EV_ADD | EV_ENABLE | EV_DISPATCH);
            break;
        case kChangeEnableDispatch:
            kflags = static_cast<uint16_t>(kflags | EV_ENABLE | EV_DISPATCH);
            break;
        case kChangeDisable:
            kflags = static_cast<uint16_t>(kflags | EV_DISABLE);
            break;
        case kChangeAddClear:
            kflags = static_cast<uint16_t>(kflags | EV_ADD | EV_ENABLE | EV_CLEAR);
            break;
        case kChangeDelete:
            kflags = static_cast<uint16_t>(kflags | EV_DELETE);
            break;
        default:
            break;
        }
        EV_SET(&kbuf[i], static_cast<uintptr_t>(c.fd), kfilter, kflags, 0, 0,
               reinterpret_cast<void*>(static_cast<uintptr_t>(c.udata)));
    }
    reactor_add(kevent_changelist_ops_, static_cast<uint64_t>(changelist_len_));
    changelist_len_ = 0u;

    struct timespec zero{0, 0};
    int rc = -1;
    do {
        rc = ::kevent(kqfd, kbuf, n, err_ev, n, &zero);
    } while (rc < 0 && errno == EINTR);

    if (rc < 0) {
        const int32_t kerr = static_cast<int32_t>(errno);
        for (int i = 0; i < n; ++i) {
            const uint64_t udata = static_cast<uint64_t>(reinterpret_cast<uintptr_t>(kbuf[i].udata));
            FdSlot* const slot = get_slot(decode_udata_slot(udata), decode_udata_gen(udata));
            if (slot == nullptr) {
                continue;
            }
            if (kbuf[i].filter == EVFILT_READ && (slot->flags & kSlotReadInKq) != 0u) {
                slot->flags = static_cast<uint8_t>(slot->flags & ~kSlotReadRegistered);
                fail_slot_ops_on_reg_error(*slot, true, false, kerr);
            } else if (kbuf[i].filter == EVFILT_WRITE && (slot->flags & kSlotWriteInKq) != 0u) {
                slot->flags = static_cast<uint8_t>(slot->flags & ~kSlotWriteRegistered);
                fail_slot_ops_on_reg_error(*slot, false, true, kerr);
            }
        }
        return;
    }

    // Issue #72 #6: Process every EV_RECEIPT error so registration failures roll back
    // slot flags and complete the failed op instead of stranding it in `armed`.
    for (int i = 0; i < rc; ++i) {
        const struct kevent& ev = err_ev[i];
        if ((ev.flags & EV_ERROR) == 0u || ev.data == 0) {
            continue;
        }
        const int32_t kerr = static_cast<int32_t>(ev.data);
        const uint64_t udata = static_cast<uint64_t>(reinterpret_cast<uintptr_t>(ev.udata));
        FdSlot* const slot = get_slot(decode_udata_slot(udata), decode_udata_gen(udata));
        if (slot == nullptr) {
            continue;
        }
        if (ev.filter == EVFILT_READ) {
            if (kerr == ENOENT || (slot->flags & kSlotReadInKq) != 0u) {
                slot->flags = static_cast<uint8_t>(slot->flags & ~kSlotReadRegistered);
            }
            if ((slot->flags & kSlotReadInKq) != 0u) {
                fail_slot_ops_on_reg_error(*slot, true, false, kerr);
            }
        } else if (ev.filter == EVFILT_WRITE) {
            if (kerr == ENOENT || (slot->flags & kSlotWriteInKq) != 0u) {
                slot->flags = static_cast<uint8_t>(slot->flags & ~kSlotWriteRegistered);
            }
            if ((slot->flags & kSlotWriteInKq) != 0u) {
                fail_slot_ops_on_reg_error(*slot, false, true, kerr);
            }
        }
    }
}

cxx::Expected<std::size_t, cxx::Error> Reactor::wait_and_dispatch(int64_t timeout_ms) noexcept {
    if (!valid()) {
        return cxx::Error::invalid_arg;
    }
    if (is_fork_poisoned()) {
        return cxx::Error::fork_poisoned;
    }

    flush_changelist();
    if (has_local_ready()) {
        timeout_ms = 0;
    }

    const int32_t kqfd = kq_fd_.load(std::memory_order_relaxed);
    struct kevent ev_buf[kPollEventBatchSize]{};

    constexpr uint64_t kNsPerMs = 1000000ULL;
    constexpr uint64_t kNsPerSec = 1000000000ULL;
    constexpr uint64_t kMaxDeltaMs = std::numeric_limits<uint64_t>::max() / kNsPerMs;
    // Clamp each ::kevent() call to 1 day so Darwin XNU (which returns EINVAL for
    // very large tv_sec) and 32/64-bit BSD kernels never reject large timeout_ms.
    constexpr uint64_t kMaxKeventSliceSec = 86400ULL;
    constexpr uint64_t kMaxKeventSliceNs = kMaxKeventSliceSec * kNsPerSec;

    uint64_t deadline_ns = 0u;
    if (timeout_ms > 0) {
        const uint64_t req_ms = static_cast<uint64_t>(timeout_ms);
        const uint64_t delta_ns =
            (req_ms >= kMaxDeltaMs) ? std::numeric_limits<uint64_t>::max() : (req_ms * kNsPerMs);
        const uint64_t now0 = slc_monotonic_now_ns();
        deadline_ns =
            (std::numeric_limits<uint64_t>::max() - now0 < delta_ns)
                ? std::numeric_limits<uint64_t>::max()
                : (now0 + delta_ns);
    }

    std::size_t total_dispatched = 0u;
    for (;;) {
        int nev = 0;
        if (timeout_ms < 0) {
            do {
                nev = ::kevent(kqfd, nullptr, 0, ev_buf, static_cast<int>(kPollEventBatchSize), nullptr);
            } while (nev < 0 && errno == EINTR);
        } else if (timeout_ms == 0) {
            struct timespec zero{0, 0};
            do {
                nev = ::kevent(kqfd, nullptr, 0, ev_buf, static_cast<int>(kPollEventBatchSize), &zero);
            } while (nev < 0 && errno == EINTR);
        } else {
            for (;;) {
                const uint64_t cur = slc_monotonic_now_ns();
                const uint64_t rem_ns = (cur >= deadline_ns) ? 0u : (deadline_ns - cur);
                const uint64_t rem_sec = rem_ns / kNsPerSec;
                struct timespec ts{};
                bool clamped = false;
                if (rem_ns > kMaxKeventSliceNs) {
                    ts.tv_sec = static_cast<time_t>(kMaxKeventSliceSec);
                    ts.tv_nsec = 0L;
                    clamped = true;
                } else {
                    ts.tv_sec = static_cast<time_t>(rem_sec);
                    ts.tv_nsec = static_cast<long>(rem_ns % kNsPerSec);
                }
                nev = ::kevent(kqfd, nullptr, 0, ev_buf, static_cast<int>(kPollEventBatchSize), &ts);
                if (nev > 0) {
                    break;
                }
                if (nev == 0) {
                    if (!clamped || slc_monotonic_now_ns() >= deadline_ns) {
                        break;
                    }
                    continue;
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
            const struct kevent& ev = ev_buf[i];
            // N-3 Fix #2: Always check EV_ERROR before dispatching udata.
            if ((ev.flags & EV_ERROR) != 0u) {
                continue;
            }
            const uint64_t udata = static_cast<uint64_t>(reinterpret_cast<uintptr_t>(ev.udata));
            if (ev.filter == EVFILT_USER && udata == kWakeUdata) {
                reactor_add(wake_events_received_, uint64_t{1u});
                woke = true;
                ++batch_dispatched;
                continue;
            }
            const uint32_t gen = decode_udata_gen(udata);
            const uint32_t slot_idx = decode_udata_slot(udata);
            dispatch_kqueue_event(
                slot_idx, gen, static_cast<int32_t>(ev.filter),
                static_cast<uint32_t>(ev.flags), static_cast<intptr_t>(ev.data));
            ++batch_dispatched;
        }
        total_dispatched += batch_dispatched;

        // If any op completed, a cross-thread wake arrived, timeout_ms == 0, or kevent
        // timed out (nev == 0), return immediately. Otherwise, all events in this batch were
        // purely cached non-armed/suspended EV_CLEAR edges: continue waiting for remaining timeout.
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
    uint32_t slot_idx, uint32_t gen, int32_t filter, uint32_t flags) noexcept {
    dispatch_kqueue_event(slot_idx, gen, filter, flags, 0);
}

void Reactor::dispatch_kqueue_event(
    uint32_t slot_idx, uint32_t gen, int32_t filter, uint32_t flags, intptr_t data) noexcept {
    FdSlot* const slot = get_slot(slot_idx, gen);
    if (slot == nullptr) {
        reactor_add(stale_event_drops_, uint64_t{1u});
        return;
    }
    if (filter == EVFILT_READ) {
        // Persistent EV_CLEAR: preserve EV_EOF and ev.data (drain buffered bytes before EOF),
        // and always cache edge readiness in slot->reserved[0] even if suspended or unarmed.
        if ((flags & EV_EOF) != 0u) {
            slot->reserved[0] = static_cast<uint8_t>(slot->reserved[0] | kKqEdgeReadEof);
            if (data > 0) {
                slot->reserved[0] = static_cast<uint8_t>(slot->reserved[0] | kKqEdgeReadReady);
            }
        } else {
            slot->reserved[0] = static_cast<uint8_t>(slot->reserved[0] | kKqEdgeReadReady);
        }
        if (slot->read_op != nullptr && (slot->flags & kSlotReadSuspended) == 0u) {
            handle_read_ready(*slot, slot_idx, gen);
        }
    } else if (filter == EVFILT_WRITE) {
        if ((flags & EV_EOF) != 0u) {
            slot->reserved[0] = static_cast<uint8_t>(slot->reserved[0] | kKqEdgeWriteEof);
            if (data > 0) {
                slot->reserved[0] = static_cast<uint8_t>(slot->reserved[0] | kKqEdgeWriteReady);
            }
        } else {
            slot->reserved[0] = static_cast<uint8_t>(slot->reserved[0] | kKqEdgeWriteReady);
        }
        if (slot->write_op != nullptr) {
            handle_write_ready(*slot, slot_idx, gen);
        }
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
        if ((slot.reserved[0] & kKqEdgeReadEof) == 0u) {
            struct pollfd pfd{};
            pfd.fd = slot.fd;
            pfd.events = POLLIN;
            int prc = 0;
            do {
                prc = ::poll(&pfd, 1u, 0);
            } while (prc < 0 && errno == EINTR);
            if (prc == 0) {
                slot.reserved[0] = static_cast<uint8_t>(slot.reserved[0] & ~kKqEdgeReadReady);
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
        // N-4: Keep syscall outcome in local stack variables until CAS(armed -> completed) succeeds.
        auto* peer_ep = static_cast<Endpoint*>(op->buf_ptr);
        const bool nodelay = (op->flags & 1u) != 0u;
        const SocketResult sr = SocketApi::accept_nonblock(slot.fd, peer_ep, nodelay);
        if (sr.has_error && sr.err == cxx::Error::busy) {
            slot.reserved[0] = static_cast<uint8_t>(slot.reserved[0] & ~kKqEdgeReadReady);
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
            // Cancel won CAS after accept succeeded: close immediately (zero fd leak!).
            int32_t close_err = 0;
            (void)SocketApi::close_raw(sr.fd, close_err);
        }
        return;
    }

    if (op->kind == IoOpKind::accept_uds) {
        auto* peer_addr = static_cast<UnixAddress*>(op->addr_ptr);
        const SocketResult sr = SocketApi::accept_uds_nonblock(slot.fd, peer_addr);
        if (sr.has_error && sr.err == cxx::Error::busy) {
            slot.reserved[0] = static_cast<uint8_t>(slot.reserved[0] & ~kKqEdgeReadReady);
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
            // Cancel won CAS after accept succeeded: close immediately (zero fd leak!).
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
            slot.reserved[0] = static_cast<uint8_t>(slot.reserved[0] & ~kKqEdgeReadReady);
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
            // Includes 0-byte UDP datagram dequeued from kernel buffer!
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
        // Always attempt ::recv() even if EV_EOF is set so remaining buffered bytes are drained first!
        int32_t os_err = 0;
        auto rr = SocketApi::recv_nonblock(slot.fd, op->buf_ptr, op->buf_len, os_err);
        if (!rr.has_value() && rr.error() == cxx::Error::busy) {
            // Clear cached read edge ONLY on EAGAIN/EWOULDBLOCK; NEVER on partial read!
            slot.reserved[0] = static_cast<uint8_t>(slot.reserved[0] & ~kKqEdgeReadReady);
            if (op->state.load(std::memory_order_acquire) == static_cast<uint8_t>(IoOpState::armed)) {
                slot.flags = static_cast<uint8_t>(slot.flags | kSlotReadInKq);
            }
            return;
        }
        // N-4: Store locally until CAS succeeds.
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
            // Safe: only T_reactor reads/writes these fields; drain_cancel_queue runs strictly later.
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
        if ((slot.reserved[0] & kKqEdgeWriteEof) == 0u) {
            struct pollfd pfd{};
            pfd.fd = slot.fd;
            pfd.events = POLLOUT;
            int prc = 0;
            do {
                prc = ::poll(&pfd, 1u, 0);
            } while (prc < 0 && errno == EINTR);
            if (prc == 0 || (prc > 0 && (pfd.revents & (POLLOUT | POLLERR)) == 0)) {
                slot.reserved[0] = static_cast<uint8_t>(slot.reserved[0] & ~kKqEdgeWriteReady);
                if (op->state.load(std::memory_order_acquire) == static_cast<uint8_t>(IoOpState::armed)) {
                    slot.flags = static_cast<uint8_t>(slot.flags | kSlotWriteInKq);
                }
                return;
            }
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
            slot.reserved[0] = static_cast<uint8_t>(slot.reserved[0] & ~kKqEdgeWriteReady);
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
            slot.reserved[0] = static_cast<uint8_t>(slot.reserved[0] & ~kKqEdgeWriteReady);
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
    // Drain all concurrent cross-thread notify_wake() / try_stats() calls before closing kq_fd_.
    while (inflight_api_refs_.load(std::memory_order_seq_cst) != 0u) {
        cxx::coro::detail::cpu_relax();
    }
    const int32_t kqfd = kq_fd_.exchange(-1, std::memory_order_acq_rel);
    if (kqfd >= 0) {
        (void)::close(kqfd);
    }
    wake_efd_.store(-1, std::memory_order_relaxed);
    changelist_len_ = 0u;
    release_slot_storage();
}

void Reactor::mark_fork_closed() noexcept {
    closing_.store(true, std::memory_order_release);
    closed_.store(true, std::memory_order_seq_cst);
    kq_fd_.store(-1, std::memory_order_relaxed);
    wake_efd_.store(-1, std::memory_order_relaxed);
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

bool Reactor::arm_futex_wait(IoOpNode* op) noexcept {
    if (op != nullptr) {
        op->has_error = true;
        op->result_err = cxx::Error::invalid_arg;
        op->state.store(static_cast<uint8_t>(IoOpState::retired), std::memory_order_release);
    }
    return false;
}

} // namespace net
} // namespace sluice
