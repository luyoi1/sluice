#include "net_internal.h"
#include <sluice/net/reactor.hpp>

#include <cstdint>
#include <new>

namespace sluice {
namespace net {

Reactor::~Reactor() noexcept {
    if (is_valid_reactor_handle(native_handle_.load(std::memory_order_acquire)) &&
        !closed_.load(std::memory_order_acquire)) {
        if (is_fork_poisoned()) {
            mark_fork_closed();
        } else {
            finalize_close();
        }
    } else {
        if (backend_ != nullptr) {
            NativeReactorHandle h = native_handle_.exchange(kInvalidReactorHandle, std::memory_order_acq_rel);
            detail::backend_destroy(*this, backend_, h, true);
            backend_ = nullptr;
        }
        release_slot_storage();
    }
}

ReactorBackendKind Reactor::backend_kind() noexcept {
    return detail::backend_kind();
}

const char* Reactor::backend_name() noexcept {
    return detail::backend_name();
}

bool Reactor::uses_proactor_connect() noexcept {
    return detail::backend_uses_proactor_connect();
}

bool Reactor::has_draining_slots() const noexcept {
    return (backend_ != nullptr) && detail::backend_has_draining_slots(backend_);
}

cxx::Status Reactor::init(const NetLoopConfig& cfg) noexcept {
    if (is_valid_reactor_handle(native_handle_.load(std::memory_order_acquire)) &&
        !closed_.load(std::memory_order_acquire)) {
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

    if (!cfg.external_slots.empty()) {
        slots_ = cfg.external_slots.data();
        owns_slots_ = false;
    } else {
        slots_ = new (std::nothrow) FdSlot[cap]{};
        if (slots_ == nullptr) {
            return cxx::Error::no_mem;
        }
        owns_slots_ = true;
    }

    slot_cap_.store(cap, std::memory_order_relaxed);
    free_head_ = kInvalidSlot;
    deferred_free_head_ = kInvalidSlot;
    for (uint32_t i = cap; i > 0u; --i) {
        const uint32_t idx = i - 1u;
        slots_[idx].fd = kInvalidSocket;
        slots_[idx].generation = 1u;
        slots_[idx].read_op = nullptr;
        slots_[idx].write_op = nullptr;
        slots_[idx].flags = 0u;
        slots_[idx].addr_family = 0u;
        slots_[idx].next_free = free_head_;
        free_head_ = idx;
    }

    detail::ReactorBackend* new_backend = nullptr;
    NativeReactorHandle new_handle = kInvalidReactorHandle;
    const cxx::Status bst = detail::backend_init(*this, cap, new_backend, new_handle);
    if (!bst) {
        release_slot_storage();
        return bst;
    }

    backend_ = new_backend;
    native_handle_.store(new_handle, std::memory_order_release);
    init_fork_gen_.store(ForkGuardApi::generation(), std::memory_order_relaxed);
    init_pid_.store(ForkGuardApi::current_pid(), std::memory_order_relaxed);
    active_fds_.store(0u, std::memory_order_relaxed);
    active_ops_.store(0u, std::memory_order_relaxed);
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
    closing_.store(false, std::memory_order_release);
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

cxx::Status Reactor::configure_accept_depth(uint32_t slot_idx, uint32_t gen, uint16_t depth) noexcept {
    if (!valid()) {
        return cxx::Error::invalid_arg;
    }
    if (is_fork_poisoned()) {
        return cxx::Error::fork_poisoned;
    }
    FdSlot* const slot = get_slot(slot_idx, gen);
    if (slot == nullptr || (slot->flags & kSlotIsListener) == 0u) {
        return cxx::Error::invalid_arg;
    }
    return detail::backend_configure_accept_depth(*this, backend_, slot_idx, gen, *slot, depth);
}

bool Reactor::arm_futex_wait(IoOpNode* op) noexcept {
    if (op != nullptr) {
        op->has_error = true;
        op->result_err = cxx::Error::invalid_arg;
        op->state.store(static_cast<uint8_t>(IoOpState::retired), std::memory_order_release);
    }
    return false;
}

cxx::Status Reactor::shutdown() noexcept {
    if (closed_.load(std::memory_order_acquire) ||
        !is_valid_reactor_handle(native_handle_.load(std::memory_order_acquire))) {
        return cxx::Status::ok();
    }
    if (in_poll_) {
        return cxx::Error::busy;
    }
    if (is_fork_poisoned()) {
        mark_fork_closed();
        return cxx::Error::fork_poisoned;
    }
    closing_.store(true, std::memory_order_release);
    if (active_fds_.load(std::memory_order_relaxed) != 0u ||
        active_ops_.load(std::memory_order_relaxed) != 0u ||
        has_draining_slots()) {
        closing_.store(false, std::memory_order_release);
        return cxx::Error::busy;
    }
    spin_drain_external_refs();
    if (active_fds_.load(std::memory_order_relaxed) != 0u ||
        active_ops_.load(std::memory_order_relaxed) != 0u ||
        has_draining_slots()) {
        closing_.store(false, std::memory_order_release);
        return cxx::Error::busy;
    }
    finalize_close();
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
        detail::backend_trigger_wake(backend_, native_handle_.load(std::memory_order_acquire));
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
    NativeSocket fd, bool is_listener, uint32_t& out_gen,
    uint8_t addr_family, bool is_udp) noexcept {
    if (!valid()) {
        return cxx::Error::invalid_arg;
    }
    if (is_fork_poisoned()) {
        return cxx::Error::fork_poisoned;
    }
    if (!is_valid_socket(fd)) {
        return cxx::Error::invalid_arg;
    }
    if (free_head_ == kInvalidSlot) {
        return cxx::Error::no_mem;
    }
    const uint32_t idx = free_head_;
    FdSlot& slot = slots_[idx];
    const uint32_t saved_next = slot.next_free;
    slot.next_free = kInvalidSlot;
    slot.fd = fd;
    slot.read_op = nullptr;
    slot.write_op = nullptr;
    slot.addr_family = addr_family;
    slot.flags = static_cast<uint8_t>(
        kSlotInUse | (is_listener ? kSlotIsListener : 0u) | (is_udp ? kSlotIsUdp : 0u));

    const cxx::Status bst = detail::backend_on_register_fd(*this, backend_, idx, slot);
    if (!bst) {
        slot.fd = kInvalidSocket;
        slot.flags = 0u;
        slot.addr_family = 0u;
        slot.next_free = saved_next;
        return bst.error();
    }

    free_head_ = saved_next;
    out_gen = slot.generation;
    detail::reactor_add(active_fds_, uint32_t{1u});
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
    return detail::backend_close_fd(*this, backend_, slot_idx, gen);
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
    return detail::backend_suspend_read(*this, backend_, slot_idx, gen, *slot);
}

cxx::Status Reactor::resume_read(uint32_t slot_idx, uint32_t gen) noexcept {
    if (is_fork_poisoned()) {
        return cxx::Error::fork_poisoned;
    }
    FdSlot* const slot = get_slot(slot_idx, gen);
    if (slot == nullptr) {
        return cxx::Error::invalid_arg;
    }
    return detail::backend_resume_read(*this, backend_, slot_idx, gen, *slot);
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
    return detail::backend_arm_op(*this, backend_, slot_idx, gen, *slot, op);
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
    return detail::backend_drain_cancel_list(*this, backend_, rev);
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
            detail::reactor_add(resume_nodes_drained_, uint64_t{1u});
            h.resume();
        }
    }
    return count;
}

cxx::Expected<std::size_t, cxx::Error> Reactor::wait_and_dispatch(int64_t timeout_ms) noexcept {
    // Allow non-blocking (timeout_ms == 0) draining poll during NetLoop::shutdown() while closing_ == true.
    if (closed_.load(std::memory_order_acquire) ||
        !is_valid_reactor_handle(native_handle_.load(std::memory_order_acquire)) ||
        (closing_.load(std::memory_order_acquire) && timeout_ms != 0)) {
        return cxx::Error::invalid_arg;
    }
    if (is_fork_poisoned()) {
        return cxx::Error::fork_poisoned;
    }
    return detail::backend_wait_and_dispatch(*this, backend_, timeout_ms);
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

void Reactor::finalize_close() noexcept {
    closing_.store(true, std::memory_order_release);
    closed_.store(true, std::memory_order_seq_cst);
    // Drain all concurrent cross-thread notify_wake() / try_stats() calls before destroying backend/handle.
    while (inflight_api_refs_.load(std::memory_order_seq_cst) != 0u) {
        cxx::coro::detail::cpu_relax();
    }
    NativeReactorHandle h = native_handle_.exchange(kInvalidReactorHandle, std::memory_order_acq_rel);
    if (backend_ != nullptr) {
        detail::backend_destroy(*this, backend_, h, false);
        backend_ = nullptr;
    }
    release_slot_storage();
}

void Reactor::mark_fork_closed() noexcept {
    closing_.store(true, std::memory_order_release);
    closed_.store(true, std::memory_order_seq_cst);
    NativeReactorHandle h = native_handle_.exchange(kInvalidReactorHandle, std::memory_order_acq_rel);
    if (backend_ != nullptr) {
        detail::backend_destroy(*this, backend_, h, true);
        backend_ = nullptr;
    }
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
