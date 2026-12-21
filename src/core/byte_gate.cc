#include "core/byte_gate.h"

#include "core/abi_utils.h"
#include "core/completion_queue.h"
#include "core/fork_guard.h"
#include "core/group_core.h"
#include "core/priority_pool.h"
#include "core/test_hooks.h"
#include "core/timer_heap.h"
#include "core/usdt_probes.h"

#include <algorithm>
#include <cassert>
#include <cstring>
#include <new>

#if defined(SLUICE_ENABLE_TEST_HOOKS)
SLUICE_DECLARE_TEST_HOOK(void, sluice_test_on_gate_release_drained, (void))
SLUICE_DECLARE_TEST_HOOK(void, sluice_test_on_drain_before_op_check, (void* grp, uint32_t ordinal))
SLUICE_DECLARE_TEST_HOOK(void, sluice_test_on_drain_op_granted, (void* grp, uint32_t ordinal))
SLUICE_DECLARE_TEST_HOOK(void, sluice_test_on_gate_deadline_timer_locked, (void* gate))
SLUICE_DECLARE_TEST_HOOK(void, sluice_test_on_committer_drain_ready_before_sink, (void))
SLUICE_DECLARE_TEST_HOOK(void, sluice_test_on_group_finish_between_counters, (void))
#endif

namespace sluice {
namespace core {

namespace {

constexpr uint32_t kTokenIdxBits     = ByteGateCore::kLeaseSlotIndexBits;
constexpr uint32_t kTokenGenBits     = 24u;
constexpr uint32_t kTokenGateTagBits = 20u;

constexpr uint32_t kTokenIdxMask     = (1u << kTokenIdxBits) - 1u;
constexpr uint32_t kTokenGenMask     = (1u << kTokenGenBits) - 1u;
constexpr uint32_t kTokenGateTagMask = (1u << kTokenGateTagBits) - 1u;

constexpr uint32_t kTokenGenShift     = kTokenIdxBits;
constexpr uint32_t kTokenGateTagShift = kTokenIdxBits + kTokenGenBits;

constexpr size_t kGateOptsBoundaries[] = {
    offsetof(slc_gate_options_t, abi_version) + sizeof(uint32_t),
    offsetof(slc_gate_options_t, total_bytes) + sizeof(int64_t),
    offsetof(slc_gate_options_t, fast_reserve_bytes) + sizeof(int64_t),
    offsetof(slc_gate_options_t, clamp_oversized) + sizeof(uint32_t),
    offsetof(slc_gate_options_t, max_waiters_total) + sizeof(uint32_t),
    offsetof(slc_gate_options_t, max_waiters_slow) + sizeof(uint32_t),
    offsetof(slc_gate_options_t, deadline_mode) + sizeof(uint32_t),
    offsetof(slc_gate_options_t, max_queued_bytes) + sizeof(int64_t),
    offsetof(slc_gate_options_t, flags) + sizeof(uint32_t),
    offsetof(slc_gate_options_t, reserved0) + sizeof(uint32_t),             /* 56B (SLUICE_1.3) */
    offsetof(slc_gate_options_t, prealloc_lease_slots) + sizeof(uint32_t),  /* 60B */
    sizeof(slc_gate_options_t),                                             /* 64B (SLUICE_1.4) */
};

constexpr size_t kGateOpAttrsBoundaries[] = {
    offsetof(slc_op_attrs_t, abi_version) + sizeof(uint32_t),
    offsetof(slc_op_attrs_t, priority_key) + sizeof(uint64_t),
    offsetof(slc_op_attrs_t, queue_deadline_ms) + sizeof(uint64_t),
    offsetof(slc_op_attrs_t, cq_or_null) + sizeof(slc_cq_t),
    offsetof(slc_op_attrs_t, user_tag) + sizeof(uint64_t),
    sizeof(slc_op_attrs_t),
};

inline void emit_gate_trace(EngineCore* engine,
                            uint32_t mask_bit,
                            uint8_t kind,
                            uint32_t gate_obj_id,
                            uint32_t grp_obj_id,
                            uint32_t ordinal,
                            uint64_t ticket_id,
                            uint64_t cause_id,
                            uint64_t trace_id,
                            slc_err_t status_code,
                            uint8_t wait_reason,
                            uint8_t wake_reason,
                            uint8_t cancel_src,
                            uint8_t lane_cls,
                            uint8_t flags,
                            uint8_t primitive = SLC_TRACE_PRIM_GATE) noexcept {
    if (!engine->trace_enabled(mask_bit)) {
        return;
    }
    slc_trace_event_t ev{};
    ev.ts_ns = monotonic_now_ns();
    ev.ticket_id = ticket_id;
    ev.cause_id = cause_id;
    ev.trace_id = trace_id;
    ev.obj_id = gate_obj_id;
    ev.group_id = grp_obj_id;
    ev.ordinal = ordinal;
    ev.status_code = status_code;
    ev.kind = kind;
    ev.primitive = primitive;
    ev.wait_reason = wait_reason;
    ev.wake_reason = wake_reason;
    ev.cancel_source = cancel_src;
    ev.lane_cls = lane_cls;
    ev.prio = 0xFFu;
    ev.flags = flags;
    engine->trace_emit(ev);
}

inline uint64_t emit_gate_cancel_trigger(EngineCore* engine,
                                         uint8_t primitive,
                                         uint32_t gate_obj_id,
                                         uint32_t grp_obj_id,
                                         uint32_t ordinal,
                                         uint64_t ticket_id,
                                         uint64_t trace_id,
                                         slc_err_t status_code,
                                         uint8_t cancel_src) noexcept {
    if (!engine->trace_enabled(SLC_TRACE_MASK_CANCEL)) {
        return 0u;
    }
    const uint64_t cause_id = engine->trace_next_cause_id();
    slc_trace_event_t ev{};
    ev.ts_ns = monotonic_now_ns();
    ev.ticket_id = ticket_id;
    ev.cause_id = cause_id;
    ev.trace_id = trace_id;
    ev.obj_id = gate_obj_id;
    ev.group_id = grp_obj_id;
    ev.ordinal = ordinal;
    ev.status_code = status_code;
    ev.kind = SLC_TRACE_EV_CANCEL_TRIGGER;
    ev.primitive = primitive;
    ev.cancel_source = cancel_src;
    ev.lane_cls = 0xFFu;
    ev.prio = 0xFFu;
    engine->trace_emit(ev);
    return cause_id;
}

inline uint64_t saturating_add_ms(uint64_t now_ms, uint64_t delta_ms) noexcept {
    return (delta_ms > UINT64_MAX - now_ms) ? UINT64_MAX : (now_ms + delta_ms);
}

inline uint32_t compute_gate_tag(uint32_t salt) noexcept {
    const uint32_t tag = salt & kTokenGateTagMask;
    return (tag == 0u) ? 1u : tag;
}

inline uint32_t initial_slot_gen(uint32_t gate_salt, uint32_t idx) noexcept {
    const uint32_t perm = ((idx * 0x9E3779u) ^ gate_salt) & ((1u << 23u) - 1u);
    return (perm << 1u) | 1u;
}

inline uint32_t next_nonzero_gen(uint32_t gen) noexcept {
    const uint32_t next = (gen + 1u) & kTokenGenMask;
    return (next == 0u) ? 1u : next;
}

inline slc_lease_token_t make_lease_token(uint32_t gate_tag, uint32_t idx, uint32_t gen) noexcept {
    return (static_cast<uint64_t>(gate_tag & kTokenGateTagMask) << kTokenGateTagShift) |
           (static_cast<uint64_t>(gen & kTokenGenMask) << kTokenGenShift) |
           static_cast<uint64_t>(idx & kTokenIdxMask);
}

struct SyncGateWaiter {
    Mutex             mu;
    CondVar           cv;
    bool              done = false;
    slc_err_t         ec = SLC_OK;
    slc_lease_token_t lease = 0;
};

void sync_gate_complete_cb(void* ctx, slc_err_t ec, slc_lease_token_t lease) noexcept {
    auto* w = static_cast<SyncGateWaiter*>(ctx);
    LockGuard lk(w->mu);
    w->ec = ec;
    w->lease = lease;
    w->done = true;
    w->cv.notify_one();
}

} // namespace

ByteGateCore::ByteGateCore(EngineCore* engine, uint32_t obj_id,
                           const slc_gate_options_t& opts, uint32_t salt) noexcept
    : engine_(engine),
      obj_id_(obj_id),
      gate_tag_(compute_gate_tag(salt)),
      gate_salt_(salt == 0u ? 1u : salt),
      clamp_oversized_(opts.clamp_oversized != 0u),
      track_latency_((opts.flags & SLC_FLAG_LATENCY_HIST) != 0u),
      deadline_mode_(opts.deadline_mode),
      max_waiters_total_(opts.max_waiters_total),
      max_waiters_slow_(opts.max_waiters_slow),
      max_queued_bytes_(opts.max_queued_bytes),
      total_bytes_(opts.total_bytes),
      fast_reserve_bytes_(opts.fast_reserve_bytes) {
    stat_budget_slots_[0].total_bytes.store(total_bytes_, std::memory_order_relaxed);
    stat_budget_slots_[0].fast_reserve_bytes.store(fast_reserve_bytes_, std::memory_order_relaxed);
    stat_budget_slots_[1].total_bytes.store(total_bytes_, std::memory_order_relaxed);
    stat_budget_slots_[1].fast_reserve_bytes.store(fast_reserve_bytes_, std::memory_order_relaxed);
    stat_budget_ver_.store(0u, std::memory_order_release);
    stat_total_bytes_.store(total_bytes_, std::memory_order_release);
}

ByteGateCore::~ByteGateCore() noexcept {
    static_assert(std::is_standard_layout<ByteGateCore>::value,
                  "ByteGateCore must remain standard-layout for offsetof layout verification");
    static_assert(alignof(ByteGateCore) >= kCacheLineBytes,
                  "ByteGateCore must be aligned to kCacheLineBytes");
    static_assert(offsetof(ByteGateCore, mu_) >= kCacheLineBytes &&
                  (offsetof(ByteGateCore, mu_) % kCacheLineBytes) == 0u,
                  "ByteGateCore Zone 1 (mu_) must start on a fresh cache line after Zone 0");
    static_assert(offsetof(ByteGateCore, pending_ops_) >=
                  offsetof(ByteGateCore, mu_) + kCacheLineBytes &&
                  (offsetof(ByteGateCore, pending_ops_) % kCacheLineBytes) == 0u,
                  "ByteGateCore Zone 2a (pending_ops_) must be isolated from Zone 1");
    static_assert(offsetof(ByteGateCore, timer_heap_idx_) >=
                  offsetof(ByteGateCore, pending_ops_) + kCacheLineBytes &&
                  (offsetof(ByteGateCore, timer_heap_idx_) % kCacheLineBytes) == 0u,
                  "ByteGateCore Zone 2b (timer_heap_idx_) must be isolated from pending_ops_");
    static_assert(offsetof(ByteGateCore, stat_used_bytes_) >=
                  offsetof(ByteGateCore, timer_heap_idx_) + kCacheLineBytes &&
                  (offsetof(ByteGateCore, stat_used_bytes_) % kCacheLineBytes) == 0u,
                  "ByteGateCore Zone 3 (stat_*) must be isolated from Zone 2b");
    static_assert(offsetof(ByteGateCore, wait_hist_) >=
                  offsetof(ByteGateCore, stat_used_bytes_) + kCacheLineBytes &&
                  (offsetof(ByteGateCore, wait_hist_) % kCacheLineBytes) == 0u,
                  "ByteGateCore Zone 4 (wait_hist_) must be isolated from Zone 3");
    delete[] slots_;
    slots_ = nullptr;
    slots_cap_ = 0;
}

slc_err_t ByteGateCore::create(EngineCore* engine, int64_t total_bytes, int64_t fast_reserve_bytes,
                               bool clamp_oversized, ByteGateCore** out) noexcept {
    if (out != nullptr) {
        *out = nullptr;
    }
    slc_gate_options_t opts{};
    opts.struct_size = static_cast<uint32_t>(sizeof(opts));
    opts.abi_version = SLC_ABI_VERSION_1_4;
    opts.total_bytes = total_bytes;
    opts.fast_reserve_bytes = fast_reserve_bytes;
    opts.clamp_oversized = clamp_oversized ? 1u : 0u;
    return create_ex(engine, &opts, out);
}

slc_err_t ByteGateCore::create_ex(EngineCore* engine, const slc_gate_options_t* opts,
                                  ByteGateCore** out) noexcept {
    if (out != nullptr) {
        *out = nullptr;
    }
    if (engine == nullptr || out == nullptr || opts == nullptr) {
        return SLC_ERR_INVALID_ARG;
    }

    slc_gate_options_t local_opts{};
    local_opts.struct_size = static_cast<uint32_t>(sizeof(local_opts));
    local_opts.abi_version = SLC_ABI_VERSION_1_4;
    if (!copy_versioned_input_struct(opts, local_opts, kGateOptsBoundaries)) {
        return SLC_ERR_ABI_MISMATCH;
    }

    if (local_opts.total_bytes <= 0 ||
        local_opts.fast_reserve_bytes < 0 ||
        local_opts.fast_reserve_bytes > local_opts.total_bytes ||
        local_opts.clamp_oversized > 1u ||
        local_opts.max_queued_bytes < 0 ||
        local_opts.reserved0 != 0u ||
        local_opts.reserved1 != 0u ||
        static_cast<size_t>(local_opts.prealloc_lease_slots) > ByteGateCore::kMaxLeaseSlots ||
        (local_opts.max_waiters_total > 0u && local_opts.max_waiters_slow > local_opts.max_waiters_total) ||
        local_opts.deadline_mode > SLC_DEADLINE_MODE_ACTIVE ||
        (local_opts.flags & ~SLC_FLAG_LATENCY_HIST) != 0u) {
        return SLC_ERR_INVALID_ARG;
    }

    if (engine->is_fork_poisoned()) {
        return SLC_ERR_FORK_POISONED;
    }
    if (engine->is_closing()) {
        return SLC_ERR_ENGINE_CLOSING;
    }

    bool reserved_timer_slot = false;
    if (local_opts.deadline_mode == SLC_DEADLINE_MODE_ACTIVE) {
        slc_err_t trc = engine->timer_heap().reserve_slot();
        if (trc != SLC_OK) {
            return trc;
        }
        reserved_timer_slot = true;
    }

    const uint32_t salt = engine->next_gate_salt();
    auto* gate = new (std::nothrow) ByteGateCore(engine, engine->alloc_obj_id(), local_opts, salt);
    if (gate == nullptr) {
        if (reserved_timer_slot) {
            engine->timer_heap().release_slot();
        }
        return SLC_ERR_NO_MEM;
    }
    const size_t initial_slots = (local_opts.prealloc_lease_slots == 0u)
        ? 64u
        : static_cast<size_t>(local_opts.prealloc_lease_slots);
    if (!gate->ensure_lease_slots_locked(initial_slots)) {
        if (reserved_timer_slot) {
            engine->timer_heap().release_slot();
        }
        delete gate;
        return SLC_ERR_NO_MEM;
    }

    const size_t prealloc_groups = (local_opts.max_waiters_total > 0u)
        ? std::min<size_t>(static_cast<size_t>(local_opts.max_waiters_total), 4096u)
        : 32u;
    if (!gate->cancel_table_.ensure_capacity_for_locked(prealloc_groups)) {
        if (reserved_timer_slot) {
            engine->timer_heap().release_slot();
        }
        delete gate;
        return SLC_ERR_NO_MEM;
    }

    engine->add_child_handle();
    const slc_err_t reg_rc = engine->register_gate(gate);
    if (reg_rc != SLC_OK) {
        if (reserved_timer_slot) {
            engine->timer_heap().release_slot();
        }
        engine->release_child_handle();
        delete gate;
        return reg_rc;
    }
    *out = gate;
    return SLC_OK;
}

bool ByteGateCore::ensure_lease_slots_locked(size_t min_slots) noexcept {
    const size_t new_cap = compute_next_lease_slots_cap(slots_cap_, min_slots);
    if (new_cap == 0u) {
        return false;
    }
    if (new_cap == slots_cap_) {
        return true;
    }

    auto* next = new (std::nothrow) LeaseSlot[new_cap];
    if (next == nullptr) {
        return false;
    }
    for (size_t i = 0; i < slots_cap_; ++i) {
        next[i] = slots_[i];
    }
    for (size_t i = slots_cap_; i < new_cap; ++i) {
        next[i].bytes = 0;
        next[i].gen = initial_slot_gen(gate_salt_, static_cast<uint32_t>(i));
        next[i].active = false;
        next[i].is_slow = false;
        next[i].next_free = (i + 1u < new_cap) ? static_cast<uint32_t>(i + 1u) : free_head_;
    }
    free_head_ = static_cast<uint32_t>(slots_cap_);
    delete[] slots_;
    slots_ = next;
    slots_cap_ = new_cap;
    return true;
}

slc_lease_token_t ByteGateCore::alloc_lease_locked(int64_t bytes, slc_lane_class_t cls) noexcept {
    const uint32_t idx = free_head_;
    LeaseSlot& slot = slots_[idx];
    free_head_ = slot.next_free;
    slot.next_free = UINT32_MAX;
    slot.bytes = bytes;
    slot.active = true;
    slot.is_slow = (cls == SLC_LANE_SLOW);
    if (slot.is_slow) {
        used_slow_bytes_ += bytes;
        stat_used_slow_bytes_.store(used_slow_bytes_, std::memory_order_relaxed);
    }
    ++active_leases_;
    stat_active_leases_.store(active_leases_, std::memory_order_relaxed);
    return make_lease_token(gate_tag_, idx, slot.gen);
}

bool ByteGateCore::can_grant_fast_locked(int64_t eff_bytes) const noexcept {
    if (used_bytes_ > total_bytes_) {
        return false;
    }
    return eff_bytes <= (total_bytes_ - used_bytes_);
}

bool ByteGateCore::can_grant_slow_locked(int64_t eff_bytes) const noexcept {
    if (used_bytes_ > total_bytes_) {
        return false;
    }
    const int64_t free_bytes = total_bytes_ - used_bytes_;
    if (free_bytes >= fast_reserve_bytes_ &&
        eff_bytes <= (free_bytes - fast_reserve_bytes_)) {
        return true;
    }
    if (used_bytes_ == 0 && eff_bytes <= total_bytes_) {
        if (fast_q_.empty() || fast_skip_count_ >= kMaxFastSkips) {
            return true;
        }
    }
    return false;
}

bool ByteGateCore::is_slow_head_blocked_by_slow_locked(int64_t slow_head_bytes) const noexcept {
    if (used_slow_bytes_ <= 0) {
        return false;
    }
    const int64_t slow_cap = total_bytes_ - fast_reserve_bytes_;
    if (used_slow_bytes_ > slow_cap) {
        return true;
    }
    return (slow_cap - used_slow_bytes_) < slow_head_bytes;
}

bool ByteGateCore::can_grant_fast_during_slow_bypass_locked(int64_t eff_bytes) const noexcept {
    if (!can_grant_fast_locked(eff_bytes)) {
        return false;
    }
    const int64_t used_fast_bytes = used_bytes_ - used_slow_bytes_;
    if (used_fast_bytes > fast_reserve_bytes_) {
        return false;
    }
    return eff_bytes <= (fast_reserve_bytes_ - used_fast_bytes);
}

void ByteGateCore::grant_queued_op_locked(OpState* op,
                                          OpState*& batch_head,
                                          OpState*& batch_tail,
                                          uint8_t wake_reason,
                                          uint64_t wake_cause_id) noexcept {
    op->sync_word.fetch_add(1u, std::memory_order_acq_rel); /* kPhaseQueued -> kPhaseCompleting */
    --queued_ops_;
    queued_bytes_.sub(static_cast<uint64_t>(op->payload.gate.eff_bytes));
    stat_queued_bytes_.store(queued_bytes_.saturate_i64(), std::memory_order_relaxed);
    if ((op->op_flags & OpState::kFlagHasDeadline) != 0u) {
        if (deadline_mode_ == SLC_DEADLINE_MODE_ACTIVE) {
            dl_tree_.erase(op);
        }
        assert(active_deadline_ops_ > 0u);
        --active_deadline_ops_;
    }
    if ((op->op_flags & OpState::kFlagTrackLatency) != 0u) {
        wait_hist_.record_ns_diff_locked(op->enqueue_ts_ns, monotonic_now_ns());
    }
    used_bytes_ += op->payload.gate.eff_bytes;
    stat_used_bytes_.store(used_bytes_, std::memory_order_relaxed);
    op->payload.gate.lease_token = alloc_lease_locked(op->payload.gate.eff_bytes, op->lane_cls);
    inc_stat_locked(stat_total_grants_);
    op->result_code = SLC_OK;
    if (engine_->trace_enabled(SLC_TRACE_MASK_GATE)) {
        const uint8_t flags = ((op->op_flags & OpState::kFlagSyncWaiter) != 0u)
            ? SLC_TRACE_FLAG_SYNC_WAITER
            : 0u;
        emit_gate_trace(engine_, SLC_TRACE_MASK_GATE, SLC_TRACE_EV_WOKEN,
                        obj_id_, (op->group != nullptr) ? op->group->obj_id() : 0u,
                        op->ordinal, op->trace_ticket_id, wake_cause_id, op->trace_id,
                        SLC_OK, SLC_WAIT_REASON_NONE, wake_reason,
                        SLC_CANCEL_SRC_NONE, op->lane_cls, flags);
    }
    append_batch_node(batch_head, batch_tail, op);
#if defined(SLUICE_ENABLE_TEST_HOOKS)
    if (auto fn = SLUICE_GET_TEST_HOOK(sluice_test_on_drain_op_granted); fn != nullptr) {
        fn(op->group, op->ordinal);
    }
#endif
}

void ByteGateCore::drain_fifo_locked(OpState*& batch_head, OpState*& batch_tail,
                                     bool has_now_snapshot, uint64_t now_snapshot_ms,
                                     uint8_t wake_reason, uint64_t wake_cause_id) noexcept {
    if (queued_ops_ == 0u || closing_ || engine_->is_closing()) {
        return;
    }
    GroupCancelSnapshotTable::DrainScope snap_scope(cancel_table_, OverflowSlotKind::Gate);
    drain_fifo_with_gen_locked(snap_scope.gen, batch_head, batch_tail,
                               has_now_snapshot, now_snapshot_ms,
                               wake_reason, wake_cause_id);
}

void ByteGateCore::drain_fifo_with_gen_locked(uint64_t drain_gen,
                                              OpState*& batch_head, OpState*& batch_tail,
                                              bool has_now_snapshot,
                                              uint64_t now_snapshot_ms,
                                              uint8_t wake_reason,
                                              uint64_t wake_cause_id) noexcept {
    if (queued_ops_ == 0u || closing_ || engine_->is_closing()) {
        return;
    }
    bool has_now = has_now_snapshot;
    uint64_t now_ms = now_snapshot_ms;
    uint8_t cur_wake_reason = wake_reason;
    uint64_t cur_wake_cause_id = wake_cause_id;
    uint64_t lazy_dl_cause_id = 0u;
    auto get_now_ms = [&]() noexcept -> uint64_t {
        if (!has_now) {
            now_ms = monotonic_now_ms();
            has_now = true;
        }
        return now_ms;
    };

    for (;;) {
        slc_err_t cancel_reason = SLC_OK;
        if (!fast_q_.empty()) {
#if defined(SLUICE_ENABLE_TEST_HOOKS)
            if (auto fn = SLUICE_GET_TEST_HOOK(sluice_test_on_drain_before_op_check); fn != nullptr) {
                fn(fast_q_.head->group, fast_q_.head->ordinal);
            }
#endif
            uint64_t gc = 0u;
            uint8_t gs = SLC_CANCEL_SRC_NONE;
            if (cancel_table_.is_op_cancelled_locked(drain_gen, fast_q_.head, &cancel_reason,
                                                     OverflowSlotKind::Gate, &gc, &gs)) {
                cancel_queued_op_locked(fast_q_.head, cancel_reason, batch_head, batch_tail,
                                        false, true, gc, gs);
                cur_wake_reason = SLC_WAKE_REASON_OP_CANCEL_UNBLOCK;
                cur_wake_cause_id = gc;
                continue;
            }
            if (active_deadline_ops_ > 0u &&
                (fast_q_.head->op_flags & OpState::kFlagHasDeadline) != 0u &&
                get_now_ms() >= fast_q_.head->deadline_abs_ms) {
                if (lazy_dl_cause_id == 0u) {
                    lazy_dl_cause_id = emit_gate_cancel_trigger(
                        engine_, SLC_TRACE_PRIM_GATE, obj_id_,
                        (fast_q_.head->group != nullptr) ? fast_q_.head->group->obj_id() : 0u,
                        fast_q_.head->ordinal, fast_q_.head->trace_ticket_id,
                        fast_q_.head->trace_id, SLC_ERR_DEADLINE_EXCEEDED,
                        SLC_CANCEL_SRC_OP_DEADLINE_LAZY);
                }
                cancel_queued_op_locked(fast_q_.head, SLC_ERR_DEADLINE_EXCEEDED,
                                        batch_head, batch_tail, true, true,
                                        lazy_dl_cause_id, SLC_CANCEL_SRC_OP_DEADLINE_LAZY);
                cur_wake_reason = SLC_WAKE_REASON_OP_CANCEL_UNBLOCK;
                cur_wake_cause_id = lazy_dl_cause_id;
                continue;
            }
        }
        if (!slow_q_.empty()) {
#if defined(SLUICE_ENABLE_TEST_HOOKS)
            if (auto fn = SLUICE_GET_TEST_HOOK(sluice_test_on_drain_before_op_check); fn != nullptr) {
                fn(slow_q_.head->group, slow_q_.head->ordinal);
            }
#endif
            uint64_t gc = 0u;
            uint8_t gs = SLC_CANCEL_SRC_NONE;
            if (cancel_table_.is_op_cancelled_locked(drain_gen, slow_q_.head, &cancel_reason,
                                                     OverflowSlotKind::Gate, &gc, &gs)) {
                cancel_queued_op_locked(slow_q_.head, cancel_reason, batch_head, batch_tail,
                                        false, true, gc, gs);
                cur_wake_reason = SLC_WAKE_REASON_OP_CANCEL_UNBLOCK;
                cur_wake_cause_id = gc;
                continue;
            }
            if (active_deadline_ops_ > 0u &&
                (slow_q_.head->op_flags & OpState::kFlagHasDeadline) != 0u &&
                get_now_ms() >= slow_q_.head->deadline_abs_ms) {
                if (lazy_dl_cause_id == 0u) {
                    lazy_dl_cause_id = emit_gate_cancel_trigger(
                        engine_, SLC_TRACE_PRIM_GATE, obj_id_,
                        (slow_q_.head->group != nullptr) ? slow_q_.head->group->obj_id() : 0u,
                        slow_q_.head->ordinal, slow_q_.head->trace_ticket_id,
                        slow_q_.head->trace_id, SLC_ERR_DEADLINE_EXCEEDED,
                        SLC_CANCEL_SRC_OP_DEADLINE_LAZY);
                }
                cancel_queued_op_locked(slow_q_.head, SLC_ERR_DEADLINE_EXCEEDED,
                                        batch_head, batch_tail, true, true,
                                        lazy_dl_cause_id, SLC_CANCEL_SRC_OP_DEADLINE_LAZY);
                cur_wake_reason = SLC_WAKE_REASON_OP_CANCEL_UNBLOCK;
                cur_wake_cause_id = lazy_dl_cause_id;
                continue;
            }
        }

        const bool slow_throttled =
            !fast_q_.empty() && used_bytes_ > 0 && slow_skip_count_ >= kMaxSlowSkips;
        const bool slow_saturated_bypass =
            !slow_q_.empty() && fast_skip_count_ >= kMaxFastSkips &&
            is_slow_head_blocked_by_slow_locked(slow_q_.head->payload.gate.eff_bytes);

        if (!slow_q_.empty() && fast_skip_count_ >= kMaxFastSkips) {
            if (!slow_throttled && can_grant_slow_locked(slow_q_.head->payload.gate.eff_bytes)) {
                OpState* op = slow_q_.pop_front();
                stat_queued_slow_.store(slow_q_.count, std::memory_order_relaxed);
                grant_queued_op_locked(op, batch_head, batch_tail,
                                       cur_wake_reason, cur_wake_cause_id);
                fast_skip_count_ = 0;
                if (!fast_q_.empty()) {
                    ++slow_skip_count_;
                } else {
                    slow_skip_count_ = 0;
                }
                continue;
            }
            if (!slow_saturated_bypass) {
                break;
            }
        }

        const bool can_grant_fast = !fast_q_.empty() &&
            (slow_saturated_bypass
                 ? can_grant_fast_during_slow_bypass_locked(fast_q_.head->payload.gate.eff_bytes)
                 : can_grant_fast_locked(fast_q_.head->payload.gate.eff_bytes));
        if (can_grant_fast) {
            OpState* op = fast_q_.pop_front();
            stat_queued_fast_.store(fast_q_.count, std::memory_order_relaxed);
            grant_queued_op_locked(op, batch_head, batch_tail,
                                   cur_wake_reason, cur_wake_cause_id);
            slow_skip_count_ = 0;
            if (!slow_q_.empty()) {
                if (fast_skip_count_ < UINT32_MAX) {
                    ++fast_skip_count_;
                }
                inc_stat_locked(stat_fast_skips_observed_);
            } else {
                fast_skip_count_ = 0;
            }
            continue;
        }

        if (!slow_q_.empty() && !slow_throttled &&
            can_grant_slow_locked(slow_q_.head->payload.gate.eff_bytes)) {
            OpState* op = slow_q_.pop_front();
            stat_queued_slow_.store(slow_q_.count, std::memory_order_relaxed);
            grant_queued_op_locked(op, batch_head, batch_tail,
                                   cur_wake_reason, cur_wake_cause_id);
            fast_skip_count_ = 0;
            if (!fast_q_.empty()) {
                ++slow_skip_count_;
            } else {
                slow_skip_count_ = 0;
            }
            continue;
        }

        break;
    }
}

void ByteGateCore::cancel_queued_op_locked(OpState* op, slc_err_t reason,
                                           OpState*& batch_head,
                                           OpState*& batch_tail,
                                           bool is_deadline_expire,
                                           bool count_cancellation,
                                           uint64_t cause_id,
                                           uint8_t cancel_src) noexcept {
    if (op->lane_cls == SLC_LANE_FAST) {
        fast_q_.remove(op);
        stat_queued_fast_.store(fast_q_.count, std::memory_order_relaxed);
        if (fast_q_.empty()) {
            slow_skip_count_ = 0;
        }
    } else {
        slow_q_.remove(op);
        stat_queued_slow_.store(slow_q_.count, std::memory_order_relaxed);
        if (slow_q_.empty()) {
            fast_skip_count_ = 0;
        }
    }
    --queued_ops_;
    queued_bytes_.sub(static_cast<uint64_t>(op->payload.gate.eff_bytes));
    stat_queued_bytes_.store(queued_bytes_.saturate_i64(), std::memory_order_relaxed);
    if ((op->op_flags & OpState::kFlagHasDeadline) != 0u) {
        if (deadline_mode_ == SLC_DEADLINE_MODE_ACTIVE) {
            dl_tree_.erase(op);
        }
        assert(active_deadline_ops_ > 0u);
        --active_deadline_ops_;
    }
    if (is_deadline_expire) {
        inc_stat_locked(stat_total_deadline_expired_);
    } else if (count_cancellation) {
        inc_stat_locked(stat_total_cancellations_);
    }
    op->sync_word.fetch_add(1u, std::memory_order_acq_rel); /* kPhaseQueued -> kPhaseCompleting */
    op->payload.gate.lease_token = 0;
    op->result_code = reason;
    if (engine_->trace_enabled(SLC_TRACE_MASK_GATE | SLC_TRACE_MASK_CANCEL)) {
        const uint8_t flags = ((op->op_flags & OpState::kFlagSyncWaiter) != 0u)
            ? SLC_TRACE_FLAG_SYNC_WAITER
            : 0u;
        emit_gate_trace(engine_, SLC_TRACE_MASK_GATE | SLC_TRACE_MASK_CANCEL,
                        SLC_TRACE_EV_CANCELLED, obj_id_,
                        (op->group != nullptr) ? op->group->obj_id() : 0u,
                        op->ordinal, op->trace_ticket_id, cause_id, op->trace_id,
                        reason, SLC_WAIT_REASON_NONE, SLC_WAKE_REASON_NONE,
                        cancel_src, op->lane_cls, flags);
    }
    append_batch_node(batch_head, batch_tail, op);
}

slc_err_t ByteGateCore::acquire_async(GroupCore* grp, uint32_t ordinal, slc_lane_class_t cls,
                                      int64_t est_bytes, slc_op_storage_t* storage,
                                      slc_gate_complete_fn_t cb, void* cb_ctx,
                                      slc_lease_token_t* out_lease_if_ok,
                                      slc_op_t* out_op) noexcept {
    return acquire_async_impl(grp, ordinal, cls, est_bytes, nullptr, storage,
                              cb, cb_ctx, false, out_lease_if_ok, out_op);
}

slc_err_t ByteGateCore::acquire_async_ex(GroupCore* grp, uint32_t ordinal, slc_lane_class_t cls,
                                         int64_t est_bytes, const slc_op_attrs_t* attrs_or_null,
                                         slc_op_storage_t* storage,
                                         slc_gate_complete_fn_t cb_or_null, void* cb_or_cq_ctx,
                                         slc_lease_token_t* out_lease_if_ok,
                                         slc_op_t* out_op) noexcept {
    return acquire_async_impl(grp, ordinal, cls, est_bytes, attrs_or_null, storage,
                              cb_or_null, cb_or_cq_ctx, false, out_lease_if_ok, out_op);
}

slc_err_t ByteGateCore::try_acquire(GroupCore* grp, uint32_t ordinal, slc_lane_class_t cls,
                                    int64_t est_bytes, slc_lease_token_t* out_lease) noexcept {
    if (out_lease != nullptr) {
        *out_lease = 0u;
    }
    if (out_lease == nullptr || cls > SLC_LANE_SLOW || est_bytes < 0) {
        return SLC_ERR_INVALID_ARG;
    }
    if (engine_->is_fork_poisoned()) {
        return SLC_ERR_FORK_POISONED;
    }
    if (grp != nullptr && grp->engine() != engine_) {
        return SLC_ERR_INVALID_ARG;
    }
    const int64_t snap_total = stat_total_bytes_.load(std::memory_order_relaxed);
    if (est_bytes > snap_total && !clamp_oversized_) {
        return SLC_ERR_OVER_BUDGET;
    }

    /* Preserve global lock order: GroupCore::mu_ -> ByteGateCore::mu_ (strict try_lock) */
    if (grp != nullptr) {
        if (!grp->try_lock_mutex()) {
            return SLC_ERR_BUSY;
        }
        slc_err_t admit_rc = SLC_OK;
        if (!grp->check_op_admission_locked(ordinal, &admit_rc)) {
            grp->unlock_mutex();
            return admit_rc;
        }
    }

    if (!mu_.try_lock()) {
        if (grp != nullptr) {
            grp->unlock_mutex();
        }
        return SLC_ERR_BUSY;
    }

    if (closing_ || engine_->is_closing()) {
        mu_.unlock();
        if (grp != nullptr) {
            grp->unlock_mutex();
        }
        return SLC_ERR_ENGINE_CLOSING;
    }
    if (est_bytes > total_bytes_ && !clamp_oversized_) {
        mu_.unlock();
        if (grp != nullptr) {
            grp->unlock_mutex();
        }
        return SLC_ERR_OVER_BUDGET;
    }
    const int64_t eff_bytes = (est_bytes > total_bytes_) ? total_bytes_ : est_bytes;

    /* Read-only fairness check (identical to acquire_async_impl; 0 mutation on failure) */
    bool can_grant_now = false;
    if (queued_ops_ == 0u) {
        can_grant_now = (cls == SLC_LANE_FAST)
            ? can_grant_fast_locked(eff_bytes)
            : can_grant_slow_locked(eff_bytes);
    } else if (cls == SLC_LANE_FAST) {
        const bool bypass =
            !slow_q_.empty() && fast_skip_count_ >= kMaxFastSkips &&
            is_slow_head_blocked_by_slow_locked(slow_q_.head->payload.gate.eff_bytes);
        const bool throttled = !slow_q_.empty() && fast_skip_count_ >= kMaxFastSkips && !bypass;
        const bool fits = bypass
            ? can_grant_fast_during_slow_bypass_locked(eff_bytes)
            : can_grant_fast_locked(eff_bytes);
        can_grant_now = fast_q_.empty() && !throttled && fits;
    } else {
        const bool slow_throttled =
            !fast_q_.empty() && used_bytes_ > 0 && slow_skip_count_ >= kMaxSlowSkips;
        can_grant_now = slow_q_.empty() && !slow_throttled && can_grant_slow_locked(eff_bytes);
    }

    if (!can_grant_now) {
        mu_.unlock();
        if (grp != nullptr) {
            grp->unlock_mutex();
        }
        return SLC_ERR_BUSY;
    }

    /* Zero-alloc guard: NEVER call ensure_lease_slots_locked(); preserve drain_fifo invariant */
    if (active_leases_ + queued_ops_ + 1u > slots_cap_) {
        mu_.unlock();
        if (grp != nullptr) {
            grp->unlock_mutex();
        }
        return SLC_ERR_NO_MEM;
    }
    assert(free_head_ != UINT32_MAX);

    /* Infallible fast-path commit */
    if (queued_ops_ > 0u) {
        if (cls == SLC_LANE_FAST) {
            slow_skip_count_ = 0u;
            if (!slow_q_.empty()) {
                if (fast_skip_count_ < UINT32_MAX) {
                    ++fast_skip_count_;
                }
                inc_stat_locked(stat_fast_skips_observed_);
            } else {
                fast_skip_count_ = 0u;
            }
        } else {
            fast_skip_count_ = 0u;
            if (!fast_q_.empty()) {
                ++slow_skip_count_;
            } else {
                slow_skip_count_ = 0u;
            }
        }
    } else {
        assert(fast_skip_count_ == 0u && slow_skip_count_ == 0u);
    }
    used_bytes_ += eff_bytes;
    stat_used_bytes_.store(used_bytes_, std::memory_order_relaxed);
    const slc_lease_token_t lease = alloc_lease_locked(eff_bytes, cls);
    inc_stat_locked(stat_total_grants_);
    if (track_latency_) {
        wait_hist_.record_zero_locked();
    }
    if (engine_->trace_enabled(SLC_TRACE_MASK_FAST_PATH)) {
        emit_gate_trace(engine_, SLC_TRACE_MASK_FAST_PATH, SLC_TRACE_EV_FAST_GRANT,
                        obj_id_, (grp != nullptr) ? grp->obj_id() : 0u,
                        ordinal, engine_->trace_next_ticket_id(), 0u, 0u,
                        SLC_OK, SLC_WAIT_REASON_NONE, SLC_WAKE_REASON_NONE,
                        SLC_CANCEL_SRC_NONE, cls, SLC_TRACE_FLAG_FAST_PATH);
    }
    mu_.unlock();
    if (grp != nullptr) {
        grp->unlock_mutex();
    }
    *out_lease = lease;
    return SLC_OK;
}

slc_err_t ByteGateCore::acquire_async_impl(GroupCore* grp, uint32_t ordinal, slc_lane_class_t cls,
                                           int64_t est_bytes, const slc_op_attrs_t* attrs_or_null,
                                           slc_op_storage_t* storage,
                                           slc_gate_complete_fn_t cb_or_null, void* cb_or_cq_ctx,
                                           bool is_sync_waiter,
                                           slc_lease_token_t* out_lease_if_ok,
                                           slc_op_t* out_op,
                                           BlockedWorkerScope* sync_block_scope) noexcept {
    if (out_lease_if_ok != nullptr) {
        *out_lease_if_ok = 0;
    }
    if (out_op != nullptr) {
        *out_op = nullptr;
    }
    if (cls > SLC_LANE_SLOW || est_bytes < 0 || storage == nullptr ||
        out_lease_if_ok == nullptr || out_op == nullptr) {
        return SLC_ERR_INVALID_ARG;
    }

    slc_op_attrs_t local_attrs{};
    local_attrs.struct_size = static_cast<uint32_t>(sizeof(local_attrs));
    local_attrs.abi_version = SLC_ABI_VERSION_1_3;
    local_attrs.priority_key = SLC_LANE_PRIO_DEFAULT;
    local_attrs.trace_id = 0u;
    if (attrs_or_null != nullptr) {
        if (!copy_versioned_input_struct(attrs_or_null, local_attrs, kGateOpAttrsBoundaries)) {
            return SLC_ERR_ABI_MISMATCH;
        }
    }

    auto* const cq = reinterpret_cast<CompletionQueueCore*>(local_attrs.cq_or_null);
    if ((cq != nullptr) == (cb_or_null != nullptr)) {
        return SLC_ERR_INVALID_ARG;
    }
    if (engine_->is_fork_poisoned() || (cq != nullptr && cq->is_fork_poisoned())) {
        return SLC_ERR_FORK_POISONED;
    }
    if (grp != nullptr && grp->engine() != engine_) {
        return SLC_ERR_INVALID_ARG;
    }
    const int64_t snap_total = stat_total_bytes_.load(std::memory_order_relaxed);
    if (est_bytes > snap_total && !clamp_oversized_) {
        return SLC_ERR_OVER_BUDGET;
    }
    if (cq != nullptr && cq->is_closed()) {
        return SLC_ERR_ENGINE_CLOSING;
    }

    /* Global partial lock order: GroupCore::mu_ -> ByteGateCore::mu_ */
    if (grp != nullptr) {
        grp->lock_mutex();
        slc_err_t admit_rc = SLC_OK;
        if (!grp->check_op_admission_locked(ordinal, &admit_rc)) {
            grp->unlock_mutex();
            return admit_rc;
        }
    }

    mu_.lock();
    if (closing_ || engine_->is_closing()) {
        mu_.unlock();
        if (grp != nullptr) {
            grp->unlock_mutex();
        }
        return SLC_ERR_ENGINE_CLOSING;
    }
    if (est_bytes > total_bytes_ && !clamp_oversized_) {
        mu_.unlock();
        if (grp != nullptr) {
            grp->unlock_mutex();
        }
        return SLC_ERR_OVER_BUDGET;
    }
    const int64_t eff_bytes = (est_bytes > total_bytes_) ? total_bytes_ : est_bytes;

    /* Read-only fast-path check (zero mutation to skip counters until committed) */
    bool fast_path = false;
    if (queued_ops_ == 0u) {
        fast_path = (cls == SLC_LANE_FAST)
            ? can_grant_fast_locked(eff_bytes)
            : can_grant_slow_locked(eff_bytes);
    } else if (cls == SLC_LANE_FAST) {
        const bool bypass =
            !slow_q_.empty() && fast_skip_count_ >= kMaxFastSkips &&
            is_slow_head_blocked_by_slow_locked(slow_q_.head->payload.gate.eff_bytes);
        const bool throttled = !slow_q_.empty() && fast_skip_count_ >= kMaxFastSkips && !bypass;
        const bool can_grant = bypass
            ? can_grant_fast_during_slow_bypass_locked(eff_bytes)
            : can_grant_fast_locked(eff_bytes);
        if (fast_q_.empty() && !throttled && can_grant) {
            fast_path = true;
        }
    } else {
        const bool slow_throttled =
            !fast_q_.empty() && used_bytes_ > 0 && slow_skip_count_ >= kMaxSlowSkips;
        if (slow_q_.empty() && !slow_throttled && can_grant_slow_locked(eff_bytes)) {
            fast_path = true;
        }
    }

    if (fast_path) {
        if (!ensure_lease_slots_locked(active_leases_ + queued_ops_ + 1u)) {
            mu_.unlock();
            if (grp != nullptr) {
                grp->unlock_mutex();
            }
            return SLC_ERR_NO_MEM;
        }
        if (queued_ops_ > 0u) {
            if (cls == SLC_LANE_FAST) {
                slow_skip_count_ = 0;
                if (!slow_q_.empty()) {
                    if (fast_skip_count_ < UINT32_MAX) {
                        ++fast_skip_count_;
                    }
                    inc_stat_locked(stat_fast_skips_observed_);
                } else {
                    fast_skip_count_ = 0;
                }
            } else {
                fast_skip_count_ = 0;
                if (!fast_q_.empty()) {
                    ++slow_skip_count_;
                } else {
                    slow_skip_count_ = 0;
                }
            }
        } else {
            assert(fast_skip_count_ == 0u && slow_skip_count_ == 0u);
        }
        used_bytes_ += eff_bytes;
        stat_used_bytes_.store(used_bytes_, std::memory_order_relaxed);
        const slc_lease_token_t lease = alloc_lease_locked(eff_bytes, cls);
        inc_stat_locked(stat_total_grants_);
        if (track_latency_) {
            wait_hist_.record_zero_locked();
        }
        if (engine_->trace_enabled(SLC_TRACE_MASK_FAST_PATH)) {
            const uint8_t flags = static_cast<uint8_t>(
                SLC_TRACE_FLAG_FAST_PATH | (is_sync_waiter ? SLC_TRACE_FLAG_SYNC_WAITER : 0u));
            emit_gate_trace(engine_, SLC_TRACE_MASK_FAST_PATH, SLC_TRACE_EV_FAST_GRANT,
                            obj_id_, (grp != nullptr) ? grp->obj_id() : 0u,
                            ordinal, engine_->trace_next_ticket_id(), 0u, local_attrs.trace_id,
                            SLC_OK, SLC_WAIT_REASON_NONE, SLC_WAKE_REASON_NONE,
                            SLC_CANCEL_SRC_NONE, cls, flags);
        }
        mu_.unlock();
        if (grp != nullptr) {
            grp->unlock_mutex();
        }
        *out_lease_if_ok = lease;
        *out_op = nullptr;
        return SLC_OK;
    }

    /* Slow path (a): Overload fast-reject (zero allocation, zero state mutation) */
    const bool overloaded =
        (max_waiters_total_ > 0u && queued_ops_ >= static_cast<size_t>(max_waiters_total_)) ||
        (cls == SLC_LANE_SLOW && max_waiters_slow_ > 0u &&
         slow_q_.count >= static_cast<size_t>(max_waiters_slow_)) ||
        (max_queued_bytes_ > 0 &&
         queued_bytes_.exceeds_budget(static_cast<uint64_t>(eff_bytes), max_queued_bytes_));
    if (overloaded) {
        inc_stat_locked(stat_total_overloaded_);
        SLUICE_USDT_PROBE4(gate_overloaded, obj_id_, cls, eff_bytes, queued_ops_);
        mu_.unlock();
        if (grp != nullptr) {
            grp->unlock_mutex();
        }
        return SLC_ERR_OVERLOADED;
    }

    /* Slow path (b): Ensure lease slots */
    if (!ensure_lease_slots_locked(active_leases_ + queued_ops_ + 1u)) {
        mu_.unlock();
        if (grp != nullptr) {
            grp->unlock_mutex();
        }
        return SLC_ERR_NO_MEM;
    }

    /* Slow path (c): Zero-alloc guarantee — cancel_table_ preallocated in create_ex();
     * overflow beyond cap uses OpState::GateFields under mu_ */

    /* Slow path (d): Last failable step — bind CQ or reserve caller worker block slot */
    if (cq != nullptr && !cq->try_add_binding()) {
        mu_.unlock();
        if (grp != nullptr) {
            grp->unlock_mutex();
        }
        return SLC_ERR_ENGINE_CLOSING;
    }
    if (sync_block_scope != nullptr && !sync_block_scope->enter_if_needed()) {
        mu_.unlock();
        if (grp != nullptr) {
            grp->unlock_mutex();
        }
        return SLC_ERR_WOULD_DEADLOCK;
    }

    /* Slow path (e): Infallible commit */
    const bool has_deadline = (local_attrs.queue_deadline_ms > 0u);
    uint8_t flags = 0u;
    if (has_deadline) {
        flags |= OpState::kFlagHasDeadline;
    }
    if (cq != nullptr) {
        flags |= OpState::kFlagHasCq;
    }
    if (track_latency_) {
        flags |= OpState::kFlagTrackLatency;
    }
    if (is_sync_waiter) {
        flags |= OpState::kFlagSyncWaiter;
    }

    OpState* op = new (storage) OpState();
    op->owner = this;
    op->owner_kind = OpOwnerKind::ByteGate;
    op->group = grp;
    op->ordinal = ordinal;
    op->lane_cls = cls;
    op->op_flags = flags;
    op->payload.gate = OpState::GateFields{eff_bytes, 0u, cb_or_null, 0u, nullptr, 0};
    op->cb_ctx = cb_or_cq_ctx;
    op->enqueue_ts_ns = track_latency_ ? monotonic_now_ns() : 0u;
    op->deadline_abs_ms = has_deadline
        ? saturating_add_ms(monotonic_now_ms(), local_attrs.queue_deadline_ms)
        : 0u;
    op->cq = cq;
    op->cq_user_tag = (cq != nullptr) ? local_attrs.user_tag : 0u;
    op->trace_id = local_attrs.trace_id;
    if (engine_->trace_enabled(SLC_TRACE_MASK_GATE)) {
        const uint64_t tid = engine_->trace_next_ticket_id();
        op->trace_ticket_id = tid;
        bool fifo_or_throttle = false;
        if (cls == SLC_LANE_FAST) {
            const bool bypass =
                !slow_q_.empty() && fast_skip_count_ >= kMaxFastSkips &&
                is_slow_head_blocked_by_slow_locked(slow_q_.head->payload.gate.eff_bytes);
            const bool throttled = !slow_q_.empty() && fast_skip_count_ >= kMaxFastSkips && !bypass;
            fifo_or_throttle = !fast_q_.empty() || throttled;
        } else {
            const bool slow_throttled =
                !fast_q_.empty() && used_bytes_ > 0 && slow_skip_count_ >= kMaxSlowSkips;
            fifo_or_throttle = !slow_q_.empty() || slow_throttled;
        }
        const uint8_t wait_reason = fifo_or_throttle
            ? SLC_WAIT_REASON_GATE_FIFO_OR_THROTTLE
            : SLC_WAIT_REASON_GATE_BUDGET;
        const uint8_t ev_flags = is_sync_waiter ? SLC_TRACE_FLAG_SYNC_WAITER : 0u;
        emit_gate_trace(engine_, SLC_TRACE_MASK_GATE, SLC_TRACE_EV_WAITING,
                        obj_id_, (grp != nullptr) ? grp->obj_id() : 0u,
                        ordinal, tid, 0u, local_attrs.trace_id,
                        SLC_PENDING, wait_reason, SLC_WAKE_REASON_NONE,
                        SLC_CANCEL_SRC_NONE, cls, ev_flags);
    } else {
        op->trace_ticket_id = 0u;
    }
    op->sync_word.store(OpState::kPhaseQueued, std::memory_order_release);

    /* Publish out-params BEFORE linking/enqueueing op and unlocking mu_ */
    *out_lease_if_ok = 0;
    *out_op = reinterpret_cast<slc_op_t>(op);

    if (grp != nullptr) {
        grp->link_pending_op_locked(op);
    }

    if (cls == SLC_LANE_FAST) {
        fast_q_.push_back(op);
        stat_queued_fast_.store(fast_q_.count, std::memory_order_relaxed);
    } else {
        slow_q_.push_back(op);
        stat_queued_slow_.store(slow_q_.count, std::memory_order_relaxed);
    }
    ++queued_ops_;
    queued_bytes_.add(static_cast<uint64_t>(eff_bytes));
    stat_queued_bytes_.store(queued_bytes_.saturate_i64(), std::memory_order_relaxed);
    if (has_deadline) {
        if (deadline_mode_ == SLC_DEADLINE_MODE_ACTIVE) {
            dl_tree_.insert(op);
        }
        ++active_deadline_ops_;
    }
    pending_ops_.fetch_add(1, std::memory_order_acq_rel);

    if (deadline_mode_ == SLC_DEADLINE_MODE_ACTIVE && has_deadline) {
        if (armed_timer_deadline_ms_ == 0u || op->deadline_abs_ms < armed_timer_deadline_ms_) {
            armed_timer_deadline_ms_ = op->deadline_abs_ms;
            engine_->timer_heap().upsert_target_nonblocking(
                this, TimerTargetKind::Gate, op->deadline_abs_ms, &timer_heap_idx_);
        }
    }

    mu_.unlock();
    if (grp != nullptr) {
        grp->unlock_mutex();
    }

    return SLC_PENDING;
}

slc_err_t ByteGateCore::acquire_sync(GroupCore* grp, uint32_t ordinal, slc_lane_class_t cls,
                                     int64_t est_bytes, slc_lease_token_t* out_lease) noexcept {
    if (out_lease != nullptr) {
        *out_lease = 0;
    }
    if (out_lease == nullptr || cls > SLC_LANE_SLOW || est_bytes < 0) {
        return SLC_ERR_INVALID_ARG;
    }
    if (engine_->is_fork_poisoned()) {
        return SLC_ERR_FORK_POISONED;
    }
    if (tls_in_any_sluice_callback()) {
        return SLC_ERR_WOULD_DEADLOCK;
    }

    slc_op_storage_t storage{};
    SyncGateWaiter waiter;
    slc_lease_token_t fast_lease = 0;
    slc_op_t op = nullptr;
    BlockedWorkerScope block_scope(EngineCore::current_worker_engine(), false);

    slc_err_t rc = acquire_async_impl(grp, ordinal, cls, est_bytes, nullptr, &storage,
                                      &sync_gate_complete_cb, &waiter, true, &fast_lease, &op,
                                      &block_scope);
    if (rc == SLC_OK) {
        *out_lease = fast_lease;
        return SLC_OK;
    }
    if (rc != SLC_PENDING) {
        return rc;
    }

    {
        LockGuard lk(waiter.mu);
        while (!waiter.done) {
            waiter.cv.wait(waiter.mu);
        }
    }
    block_scope.leave_if_entered();
    *out_lease = waiter.lease;
    return waiter.ec;
}

void ByteGateCore::debit_lease_bytes_locked(LeaseSlot& slot, int64_t delta) noexcept {
    slot.bytes -= delta;
    used_bytes_ -= delta;
    if (slot.is_slow) {
        used_slow_bytes_ -= delta;
        stat_used_slow_bytes_.store(used_slow_bytes_, std::memory_order_relaxed);
    }
    stat_used_bytes_.store(used_bytes_, std::memory_order_relaxed);
}

slc_err_t ByteGateCore::release(slc_lease_token_t lease) noexcept {
    if (lease == 0) {
        return SLC_ERR_INVALID_ARG;
    }
    const uint64_t entry_fork_gen = fork_guard_generation();
    if (entry_fork_gen != engine_->create_fork_gen()) {
        return SLC_ERR_FORK_POISONED;
    }

    const uint32_t token_gate_tag =
        static_cast<uint32_t>((lease >> kTokenGateTagShift) & kTokenGateTagMask);
    const uint32_t gen =
        static_cast<uint32_t>((lease >> kTokenGenShift) & kTokenGenMask);
    const size_t idx = static_cast<size_t>(lease & kTokenIdxMask);
    if (token_gate_tag != gate_tag_ || gen == 0u) {
        return SLC_ERR_INVALID_ARG;
    }

    OpState* batch_head = nullptr;
    OpState* batch_tail = nullptr;
    {
        LockGuard lk(mu_);
        if (idx >= slots_cap_) {
            return SLC_ERR_INVALID_ARG;
        }
        LeaseSlot& slot = slots_[idx];
        if (!slot.active || slot.gen != gen) {
            return SLC_ERR_INVALID_ARG;
        }
        debit_lease_bytes_locked(slot, slot.bytes);
        slot.is_slow = false;
        slot.active = false;
        slot.gen = next_nonzero_gen(slot.gen);
        slot.next_free = free_head_;
        free_head_ = static_cast<uint32_t>(idx);

        --active_leases_;
        stat_active_leases_.store(active_leases_, std::memory_order_relaxed);
        drain_fifo_locked(batch_head, batch_tail);
    }
#if defined(SLUICE_ENABLE_TEST_HOOKS)
    if (auto fn = SLUICE_GET_TEST_HOOK(sluice_test_on_gate_release_drained); fn != nullptr) {
        fn();
    }
#endif

    if (batch_head != nullptr) {
        if (!dispatch_op_batch(batch_head, batch_tail)) {
            return SLC_ERR_FORK_POISONED;
        }
        return (fork_guard_generation() != entry_fork_gen) ? SLC_ERR_FORK_POISONED : SLC_OK;
    }
#if defined(SLUICE_ENABLE_TEST_HOOKS)
    return (fork_guard_generation() != entry_fork_gen) ? SLC_ERR_FORK_POISONED : SLC_OK;
#else
    return SLC_OK;
#endif
}

slc_err_t ByteGateCore::shrink_lease(slc_lease_token_t lease, int64_t new_bytes) noexcept {
    if (lease == 0 || new_bytes < 0) {
        return SLC_ERR_INVALID_ARG;
    }
    const uint64_t entry_fork_gen = fork_guard_generation();
    if (entry_fork_gen != engine_->create_fork_gen()) {
        return SLC_ERR_FORK_POISONED;
    }

    const uint32_t token_gate_tag =
        static_cast<uint32_t>((lease >> kTokenGateTagShift) & kTokenGateTagMask);
    const uint32_t gen =
        static_cast<uint32_t>((lease >> kTokenGenShift) & kTokenGenMask);
    const size_t idx = static_cast<size_t>(lease & kTokenIdxMask);
    if (token_gate_tag != gate_tag_ || gen == 0u) {
        return SLC_ERR_INVALID_ARG;
    }

    OpState* batch_head = nullptr;
    OpState* batch_tail = nullptr;
    {
        LockGuard lk(mu_);
        if (idx >= slots_cap_) {
            return SLC_ERR_INVALID_ARG;
        }
        LeaseSlot& slot = slots_[idx];
        if (!slot.active || slot.gen != gen || new_bytes > slot.bytes) {
            return SLC_ERR_INVALID_ARG;
        }
        if (new_bytes == slot.bytes) {
            return SLC_OK;
        }
        debit_lease_bytes_locked(slot, slot.bytes - new_bytes);
        drain_fifo_locked(batch_head, batch_tail, false, 0u,
                          SLC_WAKE_REASON_GATE_SHRINK_OR_RESIZE, 0u);
    }

    if (batch_head != nullptr) {
        if (!dispatch_op_batch(batch_head, batch_tail)) {
            return SLC_ERR_FORK_POISONED;
        }
        return (fork_guard_generation() != entry_fork_gen) ? SLC_ERR_FORK_POISONED : SLC_OK;
    }
#if defined(SLUICE_ENABLE_TEST_HOOKS)
    return (fork_guard_generation() != entry_fork_gen) ? SLC_ERR_FORK_POISONED : SLC_OK;
#else
    return SLC_OK;
#endif
}

bool ByteGateCore::cancel_op_from_api(OpState* op) noexcept {
    if (engine_->is_fork_poisoned()) {
        op->sync_word.fetch_sub(OpState::kCancelStep, std::memory_order_acq_rel);
        return false;
    }

    OpState* batch_head = nullptr;
    OpState* batch_tail = nullptr;
    bool cancelled = false;

    {
        LockGuard lk(mu_);
        if ((op->sync_word.load(std::memory_order_acquire) & OpState::kPhaseMask) ==
            OpState::kPhaseQueued) {
            const uint64_t cause_id = emit_gate_cancel_trigger(
                engine_, SLC_TRACE_PRIM_GATE, obj_id_,
                (op->group != nullptr) ? op->group->obj_id() : 0u,
                op->ordinal, op->trace_ticket_id, op->trace_id,
                SLC_ERR_CANCELLED, SLC_CANCEL_SRC_OP_CANCEL_API);
            cancel_queued_op_locked(op, SLC_ERR_CANCELLED, batch_head, batch_tail,
                                    false, true, cause_id, SLC_CANCEL_SRC_OP_CANCEL_API);
            drain_fifo_locked(batch_head, batch_tail, false, 0u,
                              SLC_WAKE_REASON_OP_CANCEL_UNBLOCK, cause_id);
            cancelled = true;
        }
    }

    op->sync_word.fetch_sub(OpState::kCancelStep, std::memory_order_acq_rel);

    if (cancelled && batch_head != nullptr) {
        if (!dispatch_op_batch(batch_head, batch_tail)) {
            return false;
        }
    }
    return cancelled;
}

bool ByteGateCore::cancel_op_from_group(OpState* op, slc_err_t reason,
                                        OpState*& batch_head, OpState*& batch_tail,
                                        uint64_t cause_id, uint8_t cancel_src) noexcept {
    LockGuard lk(mu_);
    if ((op->sync_word.load(std::memory_order_acquire) & OpState::kPhaseMask) ==
        OpState::kPhaseQueued) {
        cancel_queued_op_locked(op, reason, batch_head, batch_tail,
                                false, true, cause_id, cancel_src);
        group_drain_pending_ = true;
        return true;
    }
    return false;
}

void ByteGateCore::drain_after_group_cancel(OpState*& batch_head, OpState*& batch_tail,
                                            uint64_t cause_id) noexcept {
    LockGuard lk(mu_);
    if (group_drain_pending_) {
        group_drain_pending_ = false;
        drain_fifo_locked(batch_head, batch_tail, false, 0u,
                          SLC_WAKE_REASON_OP_CANCEL_UNBLOCK, cause_id);
    }
}

void ByteGateCore::on_deadline_timer(OpState*& batch_head, OpState*& batch_tail) noexcept {
    LockGuard lk(mu_);
#if defined(SLUICE_ENABLE_TEST_HOOKS)
    if (auto fn = SLUICE_GET_TEST_HOOK(sluice_test_on_gate_deadline_timer_locked); fn != nullptr) {
        fn(this);
    }
#endif
    if (closing_ || engine_->is_closing()) {
        armed_timer_deadline_ms_ = 0u;
        return;
    }
    if (active_deadline_ops_ == 0u) {
        assert(dl_tree_.empty());
        armed_timer_deadline_ms_ = 0u;
        engine_->timer_heap().disarm_target(this, TimerTargetKind::Gate, &timer_heap_idx_);
        return;
    }

    const uint64_t now_ms = monotonic_now_ms();
    bool removed_any = false;

    {
        GroupCancelSnapshotTable::DrainScope snap_scope(cancel_table_, OverflowSlotKind::Gate);
        const uint64_t drain_gen = snap_scope.gen;
        uint64_t active_dl_cause_id = 0u;
        uint64_t last_grp_cause_id = 0u;

        /* O(k log Q) expiry pop via DeadlineRbTree min() instead of O(Q) full queue scan */
        while (OpState* op = dl_tree_.min()) {
            if (now_ms < op->deadline_abs_ms) {
                break;
            }
            slc_err_t reason = SLC_OK;
            uint64_t gc = 0u;
            uint8_t gs = SLC_CANCEL_SRC_NONE;
            if (cancel_table_.is_op_cancelled_locked(drain_gen, op, &reason,
                                                     OverflowSlotKind::Gate, &gc, &gs)) {
                last_grp_cause_id = gc;
                cancel_queued_op_locked(op, reason, batch_head, batch_tail,
                                        false, true, gc, gs);
            } else {
                if (active_dl_cause_id == 0u) {
                    active_dl_cause_id = emit_gate_cancel_trigger(
                        engine_, SLC_TRACE_PRIM_TIMER, obj_id_,
                        (op->group != nullptr) ? op->group->obj_id() : 0u,
                        op->ordinal, op->trace_ticket_id, op->trace_id,
                        SLC_ERR_DEADLINE_EXCEEDED, SLC_CANCEL_SRC_OP_DEADLINE_ACTIVE);
                }
                SLUICE_USDT_PROBE3(deadline_exceeded, SLC_TRACE_PRIM_GATE, obj_id_,
                                   SLC_CANCEL_SRC_OP_DEADLINE_ACTIVE);
                cancel_queued_op_locked(op, SLC_ERR_DEADLINE_EXCEEDED,
                                        batch_head, batch_tail, true, true,
                                        active_dl_cause_id, SLC_CANCEL_SRC_OP_DEADLINE_ACTIVE);
            }
            removed_any = true;
        }

        if (removed_any) {
            const uint64_t wake_cid = (active_dl_cause_id != 0u)
                ? active_dl_cause_id
                : last_grp_cause_id;
            drain_fifo_with_gen_locked(drain_gen, batch_head, batch_tail, true, now_ms,
                                       SLC_WAKE_REASON_OP_CANCEL_UNBLOCK, wake_cid);
        }
    }

    OpState* const next_op = dl_tree_.min();
    const uint64_t next_min = (next_op != nullptr) ? next_op->deadline_abs_ms : 0u;

    armed_timer_deadline_ms_ = next_min;
    if (next_min > 0u) {
        engine_->timer_heap().upsert_target_nonblocking(
            this, TimerTargetKind::Gate, next_min, &timer_heap_idx_);
    } else {
        engine_->timer_heap().disarm_target(this, TimerTargetKind::Gate, &timer_heap_idx_);
    }
}

void ByteGateCore::on_engine_closing(OpState*& batch_head, OpState*& batch_tail,
                                     uint64_t close_cause_id) noexcept {
    LockGuard lk(mu_);
    closing_ = true;
    armed_timer_deadline_ms_ = 0u;
    if (deadline_mode_ == SLC_DEADLINE_MODE_ACTIVE) {
        engine_->timer_heap().disarm_target(this, TimerTargetKind::Gate, &timer_heap_idx_);
    }
    while (!fast_q_.empty()) {
        cancel_queued_op_locked(fast_q_.head, SLC_ERR_ENGINE_CLOSING, batch_head, batch_tail,
                                false, true, close_cause_id, SLC_CANCEL_SRC_ENGINE_CLOSING);
    }
    while (!slow_q_.empty()) {
        cancel_queued_op_locked(slow_q_.head, SLC_ERR_ENGINE_CLOSING, batch_head, batch_tail,
                                false, true, close_cause_id, SLC_CANCEL_SRC_ENGINE_CLOSING);
    }
    assert(dl_tree_.empty());
}

slc_err_t ByteGateCore::destroy() noexcept {
    if (engine_->is_fork_poisoned()) {
        return SLC_ERR_FORK_POISONED;
    }
    if (EngineCore::in_any_worker_thread() || tls_in_any_sluice_callback()) {
        return SLC_ERR_WOULD_DEADLOCK;
    }
    {
        LockGuard lk(mu_);
        if (destroying_) {
            if (platform_thread_id_equal(platform_current_thread_id(), destroyer_tid_)) {
                return SLC_ERR_WOULD_DEADLOCK;
            }
            return SLC_ERR_BUSY;
        }
        if (active_leases_ > 0 || queued_ops_ > 0 ||
            pending_ops_.load(std::memory_order_acquire) > 0) {
            return SLC_ERR_BUSY;
        }
        destroying_ = true;
        destroyer_tid_ = platform_current_thread_id();
        closing_ = true;
    }
    engine_->unregister_gate(this);
    if (deadline_mode_ == SLC_DEADLINE_MODE_ACTIVE) {
        engine_->timer_heap().cancel_target_sync(this, TimerTargetKind::Gate, &timer_heap_idx_);
        engine_->timer_heap().release_slot();
    }
    engine_->release_child_handle();
    delete this;
    return SLC_OK;
}

slc_err_t ByteGateCore::try_resize_lease(slc_lease_token_t lease,
                                         slc_lane_class_t new_cls,
                                         int64_t new_bytes) noexcept {
    if (lease == 0u || new_bytes < 0 ||
        (new_cls != SLC_LANE_FAST && new_cls != SLC_LANE_SLOW && new_cls != SLC_LANE_KEEP)) {
        return SLC_ERR_INVALID_ARG;
    }
    EngineCore* const eng = engine_;
    if (eng->is_fork_poisoned()) {
        return SLC_ERR_FORK_POISONED;
    }
    const uint64_t entry_fork_gen = fork_guard_generation();
    const uint32_t token_gate_tag =
        static_cast<uint32_t>((lease >> kTokenGateTagShift) & kTokenGateTagMask);
    const uint32_t gen =
        static_cast<uint32_t>((lease >> kTokenGenShift) & kTokenGenMask);
    const size_t idx = static_cast<size_t>(lease & kTokenIdxMask);
    if (token_gate_tag != gate_tag_ || gen == 0u) {
        return SLC_ERR_INVALID_ARG;
    }

    OpState* batch_head = nullptr;
    OpState* batch_tail = nullptr;
    {
        LockGuard lk(mu_);
        if (idx >= slots_cap_) {
            return SLC_ERR_INVALID_ARG;
        }
        LeaseSlot& slot = slots_[idx];
        if (!slot.active || slot.gen != gen) {
            return SLC_ERR_INVALID_ARG;
        }

        const bool old_is_slow = slot.is_slow;
        const bool dst_is_slow =
            (new_cls == SLC_LANE_KEEP) ? old_is_slow : (new_cls == SLC_LANE_SLOW);
        const int64_t old_bytes = slot.bytes;

        if (dst_is_slow == old_is_slow && new_bytes == old_bytes) {
            return SLC_OK;
        }

        const int64_t other_used = used_bytes_ - old_bytes;
        const int64_t other_slow = used_slow_bytes_ - (old_is_slow ? old_bytes : 0);
        assert(other_used >= 0 && other_slow >= 0 && other_slow <= other_used);

        const bool expanding_bytes = (new_bytes > old_bytes);
        const bool claims_new_slow = (!old_is_slow && dst_is_slow && new_bytes > 0);
        const bool needs_new_quota = expanding_bytes || claims_new_slow;

        if (needs_new_quota) {
            if (closing_ || eng->is_closing()) {
                return SLC_ERR_ENGINE_CLOSING;
            }
            if (new_bytes > total_bytes_) {
                return SLC_ERR_OVER_BUDGET;
            }

            if (!dst_is_slow) {
                if (!fast_q_.empty()) {
                    return SLC_ERR_BUSY;
                }
                if (other_used > total_bytes_ || new_bytes > (total_bytes_ - other_used)) {
                    return SLC_ERR_BUSY;
                }
                if (!slow_q_.empty() && fast_skip_count_ >= kMaxFastSkips) {
                    const int64_t slow_head_bytes = slow_q_.head->payload.gate.eff_bytes;
                    const int64_t slow_cap = total_bytes_ - fast_reserve_bytes_;
                    const bool bypass_after =
                        other_slow > 0 &&
                        (other_slow > slow_cap || (slow_cap - other_slow) < slow_head_bytes);
                    if (!bypass_after) {
                        return SLC_ERR_BUSY;
                    }
                    const int64_t other_fast = other_used - other_slow;
                    if (other_fast > fast_reserve_bytes_ ||
                        new_bytes > (fast_reserve_bytes_ - other_fast)) {
                        return SLC_ERR_BUSY;
                    }
                }
            } else {
                if (!slow_q_.empty()) {
                    return SLC_ERR_BUSY;
                }
                const bool slow_throttled =
                    !fast_q_.empty() && used_bytes_ > 0 && slow_skip_count_ >= kMaxSlowSkips;
                if (slow_throttled) {
                    return SLC_ERR_BUSY;
                }
                const int64_t slow_limit = total_bytes_ - fast_reserve_bytes_;
                const bool fits_slow_quota =
                    (other_used <= slow_limit) && (new_bytes <= (slow_limit - other_used));
                const bool sole_giant_exempt =
                    (other_used == 0) && (active_leases_ == 1u) &&
                    (new_bytes <= total_bytes_) && fast_q_.empty();
                if (!fits_slow_quota && !sole_giant_exempt) {
                    return SLC_ERR_BUSY;
                }
            }
        }

        const int64_t prev_used = used_bytes_;
        const int64_t prev_slow = used_slow_bytes_;
        if (needs_new_quota) {
            if (!dst_is_slow) {
                slow_skip_count_ = 0u;
                if (!slow_q_.empty()) {
                    if (fast_skip_count_ < UINT32_MAX) {
                        ++fast_skip_count_;
                    }
                    inc_stat_locked(stat_fast_skips_observed_);
                } else {
                    fast_skip_count_ = 0u;
                }
            } else {
                fast_skip_count_ = 0u;
                if (!fast_q_.empty()) {
                    if (slow_skip_count_ < UINT32_MAX) {
                        ++slow_skip_count_;
                    }
                } else {
                    slow_skip_count_ = 0u;
                }
            }
        }
        slot.bytes = new_bytes;
        slot.is_slow = dst_is_slow;
        used_bytes_ = other_used + new_bytes;
        used_slow_bytes_ = other_slow + (dst_is_slow ? new_bytes : 0);
        assert(0 <= used_slow_bytes_ && used_slow_bytes_ <= used_bytes_);
        stat_used_bytes_.store(used_bytes_, std::memory_order_relaxed);
        stat_used_slow_bytes_.store(used_slow_bytes_, std::memory_order_relaxed);

        if (used_bytes_ < prev_used || used_slow_bytes_ < prev_slow ||
            (dst_is_slow != old_is_slow && queued_ops_ > 0u)) {
            drain_fifo_locked(batch_head, batch_tail, false, 0u,
                              SLC_WAKE_REASON_GATE_SHRINK_OR_RESIZE, 0u);
        }
    }

    /* WC-MC1 / MC-D5: NEVER dereference `this` or `eng` after unlocking mu_ / dispatching callbacks. */
    if (batch_head != nullptr) {
        if (!dispatch_op_batch(batch_head, batch_tail)) {
            return SLC_ERR_FORK_POISONED;
        }
        return (fork_guard_generation() != entry_fork_gen) ? SLC_ERR_FORK_POISONED : SLC_OK;
    }
#if defined(SLUICE_ENABLE_TEST_HOOKS)
    return (fork_guard_generation() != entry_fork_gen) ? SLC_ERR_FORK_POISONED : SLC_OK;
#else
    return SLC_OK;
#endif
}

slc_err_t ByteGateCore::set_budget(int64_t new_total_bytes,
                                   int64_t new_fast_reserve_bytes) noexcept {
    if (new_total_bytes <= 0 || new_fast_reserve_bytes < 0 ||
        new_fast_reserve_bytes > new_total_bytes) {
        return SLC_ERR_INVALID_ARG;
    }
    EngineCore* const eng = engine_;
    if (eng->is_fork_poisoned()) {
        return SLC_ERR_FORK_POISONED;
    }
    const uint64_t entry_fork_gen = fork_guard_generation();

    OpState* batch_head = nullptr;
    OpState* batch_tail = nullptr;
    {
        LockGuard lk(mu_);
        if (closing_ || eng->is_closing()) {
            return SLC_ERR_ENGINE_CLOSING;
        }
        if (new_total_bytes == total_bytes_ &&
            new_fast_reserve_bytes == fast_reserve_bytes_) {
            return SLC_OK;
        }

        const int64_t old_total = total_bytes_;
        total_bytes_ = new_total_bytes;
        fast_reserve_bytes_ = new_fast_reserve_bytes;
        SLUICE_USDT_PROBE3(gate_budget_changed, obj_id_, total_bytes_, fast_reserve_bytes_);
        /* D-M8: Release-store stat_total_bytes_ BEFORE flipping stat_budget_ver_ so any caller
         * observing the updated total_bytes via get_stats() is guaranteed to observe it on early-reject. */
        stat_total_bytes_.store(total_bytes_, std::memory_order_release);
        const uint64_t next_ver = stat_budget_ver_.load(std::memory_order_relaxed) + 1u;
        const size_t next_slot = static_cast<size_t>(next_ver & 1u);
        stat_budget_slots_[next_slot].total_bytes.store(total_bytes_, std::memory_order_release);
        stat_budget_slots_[next_slot].fast_reserve_bytes.store(fast_reserve_bytes_, std::memory_order_release);
        stat_budget_ver_.store(next_ver, std::memory_order_release);
#if defined(SLUICE_ENABLE_TEST_HOOKS)
        if (auto fn = SLUICE_GET_TEST_HOOK(sluice_test_on_group_finish_between_counters);
            fn != nullptr) {
            fn();
        }
#endif

        /* Single group-cancel snapshot generation shared by F-4 eviction AND FIFO drain */
        GroupCancelSnapshotTable::DrainScope snap_scope(cancel_table_, OverflowSlotKind::Gate);
        const uint64_t drain_gen = snap_scope.gen;

        uint64_t evict_cause_id = 0u;
        if (new_total_bytes < old_total && queued_ops_ > 0u) {
            if (!clamp_oversized_) {
                auto evict_queue = [&](IntrusiveOpQueue& q) noexcept {
                    OpState* cur = q.head;
                    while (cur != nullptr) {
                        OpState* next = cur->next;
                        if (cur->payload.gate.eff_bytes > new_total_bytes) {
                            slc_err_t reason = SLC_ERR_OVER_BUDGET;
                            slc_err_t grp_reason = SLC_OK;
                            uint64_t cid = 0u;
                            uint8_t csrc = SLC_CANCEL_SRC_NONE;
                            const bool grp_cancelled =
                                cancel_table_.is_op_cancelled_locked(drain_gen, cur, &grp_reason,
                                                                     OverflowSlotKind::Gate,
                                                                     &cid, &csrc);
                            if (grp_cancelled) {
                                reason = grp_reason;
                            } else {
                                if (evict_cause_id == 0u) {
                                    evict_cause_id = emit_gate_cancel_trigger(
                                        eng, SLC_TRACE_PRIM_GATE, obj_id_,
                                        (cur->group != nullptr) ? cur->group->obj_id() : 0u,
                                        cur->ordinal, cur->trace_ticket_id, cur->trace_id,
                                        SLC_ERR_OVER_BUDGET, SLC_CANCEL_SRC_GATE_BUDGET_SHRINK);
                                }
                                cid = evict_cause_id;
                                csrc = SLC_CANCEL_SRC_GATE_BUDGET_SHRINK;
                            }
                            /* D-B3: cancel_queued_op_locked unlinks cur from fast_q_/slow_q_,
                             * decrements queued_ops_ & queued_bytes_, erases dl_tree_, and
                             * increments total_cancellations ONLY when grp_cancelled == true. */
                            cancel_queued_op_locked(cur, reason, batch_head, batch_tail,
                                                    /*is_deadline_expire=*/false,
                                                    /*count_cancellation=*/grp_cancelled,
                                                    cid, csrc);
                        }
                        cur = next;
                    }
                };
                evict_queue(fast_q_);
                evict_queue(slow_q_);
            } else {
                auto clamp_queue = [&](IntrusiveOpQueue& q) noexcept {
                    for (OpState* cur = q.head; cur != nullptr; cur = cur->next) {
                        if (cur->payload.gate.eff_bytes > new_total_bytes) {
                            const int64_t diff = cur->payload.gate.eff_bytes - new_total_bytes;
                            cur->payload.gate.eff_bytes = new_total_bytes;
                            queued_bytes_.sub(static_cast<uint64_t>(diff));
                        }
                    }
                };
                clamp_queue(fast_q_);
                clamp_queue(slow_q_);
                stat_queued_bytes_.store(queued_bytes_.saturate_i64(), std::memory_order_relaxed);
            }
        }

        drain_fifo_with_gen_locked(drain_gen, batch_head, batch_tail, false, 0u,
                                   SLC_WAKE_REASON_GATE_SET_BUDGET, evict_cause_id);
    }

    /* WC-MC1 / MC-D5: NEVER dereference `this` or `eng` after unlocking mu_ / dispatching callbacks. */
    if (batch_head != nullptr) {
        if (!dispatch_op_batch(batch_head, batch_tail)) {
            return SLC_ERR_FORK_POISONED;
        }
        return (fork_guard_generation() != entry_fork_gen) ? SLC_ERR_FORK_POISONED : SLC_OK;
    }
#if defined(SLUICE_ENABLE_TEST_HOOKS)
    return (fork_guard_generation() != entry_fork_gen) ? SLC_ERR_FORK_POISONED : SLC_OK;
#else
    return SLC_OK;
#endif
}

slc_err_t ByteGateCore::get_stats(slc_gate_stats_t& out) const noexcept {
    if (engine_->is_fork_poisoned()) {
        return SLC_ERR_FORK_POISONED;
    }
    int64_t snap_total = 0;
    int64_t snap_reserve = 0;
    for (;;) {
        const uint64_t v1 = stat_budget_ver_.load(std::memory_order_acquire);
        const size_t idx = static_cast<size_t>(v1 & 1u);
        snap_total = stat_budget_slots_[idx].total_bytes.load(std::memory_order_acquire);
#if defined(SLUICE_ENABLE_TEST_HOOKS)
        if (auto fn = SLUICE_GET_TEST_HOOK(sluice_test_on_committer_drain_ready_before_sink);
            fn != nullptr) {
            fn();
        }
#endif
        snap_reserve = stat_budget_slots_[idx].fast_reserve_bytes.load(std::memory_order_acquire);
        const uint64_t v2 = stat_budget_ver_.load(std::memory_order_acquire);
        if (v1 == v2) {
            break;
        }
    }
    out.total_bytes = snap_total;
    out.fast_reserve_bytes = snap_reserve;
    out.used_bytes = stat_used_bytes_.load(std::memory_order_relaxed);
    out.active_leases = stat_active_leases_.load(std::memory_order_relaxed);
    out.queued_fast = stat_queued_fast_.load(std::memory_order_relaxed);
    out.queued_slow = stat_queued_slow_.load(std::memory_order_relaxed);
    out.total_grants = stat_total_grants_.load(std::memory_order_relaxed);
    out.total_cancellations = stat_total_cancellations_.load(std::memory_order_relaxed);
    out.fast_skips_observed = stat_fast_skips_observed_.load(std::memory_order_relaxed);
    out.used_slow_bytes = stat_used_slow_bytes_.load(std::memory_order_relaxed);
    out.queued_bytes = stat_queued_bytes_.load(std::memory_order_relaxed);
    out.total_overloaded = stat_total_overloaded_.load(std::memory_order_relaxed);
    out.total_deadline_expired = stat_total_deadline_expired_.load(std::memory_order_relaxed);
    return SLC_OK;
}

slc_err_t ByteGateCore::get_latency(slc_latency_hist_t& out_wait) const noexcept {
    if (engine_->is_fork_poisoned()) {
        return SLC_ERR_FORK_POISONED;
    }
    if (track_latency_) {
        wait_hist_.snapshot(out_wait);
    }
    return SLC_OK;
}

} // namespace core
} // namespace sluice
