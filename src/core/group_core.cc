#include "core/group_core.h"

#include "core/byte_gate.h"
#include "core/completion_queue.h"
#include "core/priority_pool.h"
#include "core/resource_lane.h"
#include "core/timer_heap.h"
#include "core/usdt_probes.h"
#include "core/worker_slot.h"

#include "core/test_hooks.h"

#include <algorithm>
#include <cstring>
#include <new>

#if defined(SLUICE_ENABLE_TEST_HOOKS)
SLUICE_DECLARE_TEST_HOOK(void, sluice_test_on_group_cancel_pass1_step, (void))
SLUICE_DECLARE_TEST_HOOK(void, sluice_test_on_group_cancel_watermark_published, (void* grp, uint64_t watermark))
SLUICE_DECLARE_TEST_HOOK(void, sluice_test_on_group_destroy_wait_enter, (void))
SLUICE_DECLARE_TEST_HOOK(void, sluice_test_on_group_finish_between_counters, (void))
#endif

namespace sluice {
namespace core {

namespace {

inline uint64_t saturating_add_ms(uint64_t now_ms, uint64_t delta_ms) noexcept {
    return (delta_ms > UINT64_MAX - now_ms) ? UINT64_MAX : (now_ms + delta_ms);
}

inline uint64_t pack_err_ord(slc_err_t err, uint32_t ord) noexcept {
    static_assert(sizeof(slc_err_t) == sizeof(int32_t) && sizeof(slc_err_t) == 4u,
                  "pack_err_ord requires 4-byte slc_err_t");
    uint32_t lo = 0u;
    std::memcpy(&lo, &err, sizeof(lo));
    return (static_cast<uint64_t>(ord) << 32) | static_cast<uint64_t>(lo);
}

inline void unpack_err_ord(uint64_t packed, slc_err_t& out_err, uint32_t& out_ord) noexcept {
    const uint32_t lo = static_cast<uint32_t>(packed & UINT64_C(0xFFFFFFFF));
    std::memcpy(&out_err, &lo, sizeof(out_err));
    out_ord = static_cast<uint32_t>(packed >> 32);
}

inline uint64_t emit_group_cancel_trigger(EngineCore* engine,
                                          uint8_t primitive,
                                          uint32_t emitter_obj_id,
                                          uint32_t grp_obj_id,
                                          uint32_t from_ordinal,
                                          slc_err_t reason,
                                          uint8_t cancel_src) noexcept {
    if (!engine->trace_enabled(SLC_TRACE_MASK_CANCEL)) {
        return 0u;
    }
    const uint64_t cause_id = engine->trace_next_cause_id();
    slc_trace_event_t ev{};
    ev.ts_ns = monotonic_now_ns();
    ev.cause_id = cause_id;
    ev.obj_id = emitter_obj_id;
    ev.group_id = grp_obj_id;
    ev.ordinal = from_ordinal;
    ev.status_code = reason;
    ev.kind = SLC_TRACE_EV_CANCEL_TRIGGER;
    ev.primitive = primitive;
    ev.cancel_source = cancel_src;
    ev.lane_cls = 0xFFu;
    ev.prio = 0xFFu;
    engine->trace_emit(ev);
    return cause_id;
}

} // namespace

GroupCore::GroupCore(EngineCore* engine, uint32_t obj_id, slc_lane_class_t cls, uint64_t soft_deadline_ms) noexcept
    : engine_(engine),
      obj_id_(obj_id),
      lane_cls_(cls),
      soft_deadline_ms_(soft_deadline_ms),
      deadline_abs_ms_(soft_deadline_ms > 0 ? saturating_add_ms(monotonic_now_ms(), soft_deadline_ms) : 0) {
    static_assert(std::is_standard_layout<GroupCore>::value,
                  "GroupCore must remain standard-layout for offsetof layout verification");
    static_assert(alignof(GroupCore) >= kCacheLineBytes,
                  "GroupCore must be aligned to kCacheLineBytes");
    static_assert(offsetof(GroupCore, cancel_snapshot_) < offsetof(GroupCore, mu_) &&
                  offsetof(GroupCore, cancel_diag_meta_) < offsetof(GroupCore, mu_) &&
                  offsetof(GroupCore, cancel_seq_) < offsetof(GroupCore, mu_),
                  "GroupCore cancel_snapshot_, cancel_diag_meta_, and cancel_seq_ must reside in Zone 0 before mu_");
    static_assert(offsetof(GroupCore, mu_) >= kCacheLineBytes &&
                  (offsetof(GroupCore, mu_) % kCacheLineBytes) == 0u,
                  "GroupCore Zone 1 (mu_) must be isolated from Zone 0 (cancel_snapshot_)");
    static_assert(offsetof(GroupCore, timer_heap_idx_) >=
                  offsetof(GroupCore, mu_) + kCacheLineBytes &&
                  (offsetof(GroupCore, timer_heap_idx_) % kCacheLineBytes) == 0u,
                  "GroupCore Zone 2 (timer_heap_idx_) must be isolated from Zone 1");
    static_assert(offsetof(GroupCore, stat_state_) >=
                  offsetof(GroupCore, timer_heap_idx_) + kCacheLineBytes &&
                  (offsetof(GroupCore, stat_state_) % kCacheLineBytes) == 0u,
                  "GroupCore Zone 3 (stat_*) must be isolated from Zone 2 and cancel_snapshot_");
}

slc_err_t GroupCore::create(EngineCore* engine, slc_lane_class_t cls,
                            uint64_t soft_deadline_ms, GroupCore** out) noexcept {
    if (engine == nullptr || out == nullptr || cls > SLC_LANE_SLOW) {
        return SLC_ERR_INVALID_ARG;
    }
    *out = nullptr;
    if (engine->is_fork_poisoned()) {
        return SLC_ERR_FORK_POISONED;
    }
    if (engine->is_closing()) {
        return SLC_ERR_ENGINE_CLOSING;
    }

    auto* grp = new (std::nothrow) GroupCore(engine, engine->alloc_obj_id(), cls, soft_deadline_ms);
    if (grp == nullptr) {
        return SLC_ERR_NO_MEM;
    }
    engine->add_child_handle();
    const slc_err_t reg_rc = engine->register_group(grp);
    if (reg_rc != SLC_OK) {
        engine->release_child_handle();
        delete grp;
        return reg_rc;
    }

    if (soft_deadline_ms > 0u) {
        slc_err_t trc = engine->timer_heap().schedule(
            grp->deadline_abs_ms_, grp, &grp->timer_id_, &grp->timer_heap_idx_);
        if (trc != SLC_OK) {
            engine->unregister_group(grp);
            engine->release_child_handle();
            delete grp;
            return trc;
        }
        if (engine->is_closing()) {
            engine->timer_heap().cancel(grp->timer_id_, &grp->timer_heap_idx_);
            engine->unregister_group(grp);
            engine->release_child_handle();
            delete grp;
            return SLC_ERR_ENGINE_CLOSING;
        }
    }

    *out = grp;
    return SLC_OK;
}

void GroupCore::publish_cancel_watermark_locked(uint32_t from_ordinal, slc_err_t reason,
                                                uint64_t cause_id,
                                                uint8_t cancel_src) noexcept {
    if (reason >= 0) {
        reason = SLC_ERR_CANCELLED;
    }
    const slc_err_t effective_reason =
        (has_term_reason_ && term_reason_ < 0) ? term_reason_ : reason;

    /* D-M7: Publish (watermark, effective_reason) atomically in one 64-bit store under mu_. */
    const uint64_t cur = cancel_snapshot_.load(std::memory_order_relaxed);
    uint32_t next_ord = from_ordinal;
    bool wm_tightened = false;
    if (cur == 0u) {
        wm_tightened = true;
    } else {
        const uint32_t cur_ord = static_cast<uint32_t>(cur >> 32);
        if (from_ordinal < cur_ord) {
            next_ord = from_ordinal;
            wm_tightened = true;
        } else {
            next_ord = cur_ord;
        }
    }
    const uint64_t next_packed = pack_err_ord(effective_reason, next_ord);
    const bool update_diag =
        (cause_id != 0u && cancel_src != SLC_CANCEL_SRC_NONE &&
         (next_packed != cur || wm_tightened ||
          cancel_diag_meta_.load(std::memory_order_relaxed) == 0u));
    const bool update_snap = (next_packed != cur);
    if (update_diag || update_snap) {
        /* Seqlock bracket under GroupCore::mu_: ensures lock-free readers calling
         * load_cancel_snapshot_with_diag() always observe a consistent (snapshot, diag_meta)
         * pair, and guarantees release-acquire synchronization even when only diag_meta changes. */
        const uint64_t s0 = cancel_seq_.load(std::memory_order_relaxed);
        cancel_seq_.store(s0 + 1u, std::memory_order_seq_cst);
        if (update_diag) {
            cancel_diag_meta_.store(pack_cancel_diag_meta(cause_id, cancel_src),
                                    std::memory_order_release);
        }
        if (update_snap) {
            cancel_snapshot_.store(next_packed, std::memory_order_release);
        }
        cancel_seq_.store(s0 + 2u, std::memory_order_release);
    }
    if (wm_tightened) {
        SLUICE_USDT_PROBE4(cancel_trigger, obj_id_, next_ord, effective_reason, cancel_src);
#if defined(SLUICE_ENABLE_TEST_HOOKS)
        if (auto fn = SLUICE_GET_TEST_HOOK(sluice_test_on_group_cancel_watermark_published);
            fn != nullptr) {
            fn(this, static_cast<uint64_t>(next_ord));
        }
#endif
    }
}

void GroupCore::record_cancel_locked(uint32_t from_ordinal, slc_err_t reason,
                                     uint64_t cause_id, uint8_t cancel_src) noexcept {
    cancel_active_ = true;
    cancel_from_ordinal_ = std::min(cancel_from_ordinal_, from_ordinal);
    stat_cancel_active_.store(1u, std::memory_order_relaxed);
    stat_cancel_from_ordinal_.store(cancel_from_ordinal_, std::memory_order_relaxed);

    /* Explicit external termination priority:
     *   SLC_ERR_TIMEOUT > all other external reasons (CANCELLED / ENGINE_CLOSING / poll_fn < 0).
     * Equal-priority: first recorded wins.
     * - F-08 term_ord_ (for min_error()): tracks minimum from_ordinal across external cancels
     *   (never polluted by report_error).
     * - SLUICE_1.5 stat_term_ord_ (for stat_term_pair_): tracks the from_ordinal of the winning
     *   term_reason_ only (updated when a higher-priority reason wins or the same winning reason
     *   arrives with a strictly smaller from_ordinal). */
    bool stat_term_updated = false;
    if (!has_term_reason_) {
        has_term_reason_ = true;
        term_reason_ = reason;
        term_ord_ = from_ordinal;
        stat_term_ord_ = from_ordinal;
        stat_term_updated = true;
    } else if (reason == SLC_ERR_TIMEOUT && term_reason_ != SLC_ERR_TIMEOUT) {
        term_reason_ = SLC_ERR_TIMEOUT;
        term_ord_ = (from_ordinal < term_ord_) ? from_ordinal : term_ord_;
        stat_term_ord_ = from_ordinal;
        stat_term_updated = true;
    } else {
        if (from_ordinal < term_ord_) {
            /* Preserve F-08: subsequent external cancel at smaller from_ordinal tightens term_ord_
             * while keeping the first-recorded winning term_reason_ (never polluted by report_error). */
            term_ord_ = from_ordinal;
        }
        if (reason == term_reason_ && from_ordinal < stat_term_ord_) {
            stat_term_ord_ = from_ordinal;
            stat_term_updated = true;
        }
    }
    if (stat_term_updated) {
        stat_term_pair_.store(pack_err_ord(term_reason_, stat_term_ord_), std::memory_order_release);
    }
    publish_cancel_watermark_locked(from_ordinal, reason, cause_id, cancel_src);
}

void GroupCore::check_deadline_at_locked(uint64_t now_ms) noexcept {
    if (soft_deadline_ms_ > 0 && (state_ != State::Drained || pending_list_ops_ > 0u)) {
        if (now_ms >= deadline_abs_ms_) {
            uint64_t cause_id = 0u;
            if (!has_term_reason_ || term_reason_ != SLC_ERR_TIMEOUT) {
                SLUICE_USDT_PROBE3(deadline_exceeded, SLC_TRACE_PRIM_TIMER, obj_id_,
                                   SLC_CANCEL_SRC_GROUP_SOFT_DEADLINE);
                cause_id = emit_group_cancel_trigger(
                    engine_, SLC_TRACE_PRIM_TIMER, obj_id_, obj_id_, 0u,
                    SLC_ERR_TIMEOUT, SLC_CANCEL_SRC_GROUP_SOFT_DEADLINE);
            }
            record_cancel_locked(0u, SLC_ERR_TIMEOUT, cause_id, SLC_CANCEL_SRC_GROUP_SOFT_DEADLINE);
        }
    }
}

void GroupCore::check_deadline_locked() noexcept {
    if (soft_deadline_ms_ > 0 && (state_ != State::Drained || pending_list_ops_ > 0u)) {
        check_deadline_at_locked(monotonic_now_ms());
    }
}

slc_err_t GroupCore::compute_min_error_locked() const noexcept {
    if (has_task_err_) {
        return min_err_;
    }
    if (has_term_reason_) {
        return term_reason_;
    }
    return SLC_OK;
}

CqNode* GroupCore::take_notify_if_ready_locked(CompletionQueueCore** out_cq) noexcept {
    if (state_ == State::Drained && undelivered_group_ops_ == 0u && notify_node_ != nullptr) {
        CqNode* n = notify_node_;
        CompletionQueueCore* cq = notify_cq_;
        n->link.kind = SLC_CQ_EVENT_GROUP_DRAINED;
        n->op_ec = static_cast<int32_t>(compute_min_error_locked());
        n->leaf_rc = static_cast<int32_t>(SLC_OK);
        n->user_ctx = notify_ctx_;
        n->user_tag = notify_tag_;
        n->aux_ptr = cq;
        notify_node_ = nullptr;
        notify_cq_ = nullptr;
        notify_ctx_ = nullptr;
        notify_tag_ = 0u;
        if (out_cq != nullptr) {
            *out_cq = cq;
        }
        return n;
    }
    return nullptr;
}

bool GroupCore::check_op_admission_locked(uint32_t ordinal, slc_err_t* out_err) noexcept {
    check_deadline_locked();
    if (cancel_active_ && ordinal >= cancel_from_ordinal_) {
        if (out_err != nullptr) {
            *out_err = (has_term_reason_ && term_reason_ < 0)
                ? term_reason_
                : SLC_ERR_CANCELLED;
        }
        return false;
    }
    if (state_ == State::Drained) {
        if (out_err != nullptr) {
            *out_err = SLC_ERR_BUSY;
        }
        return false;
    }
    return true;
}

void GroupCore::link_pending_op_locked(OpState* op) noexcept {
    op->grp_prev = pending_ops_tail_;
    op->grp_next = nullptr;
    if (pending_ops_tail_ != nullptr) {
        pending_ops_tail_->grp_next = op;
    } else {
        pending_ops_head_ = op;
    }
    pending_ops_tail_ = op;
    op->grp_linked = true;
    op->grp_cancel_sent = false;
    ++pending_list_ops_;
    ++undelivered_group_ops_;
    stat_pending_ops_.store(undelivered_group_ops_, std::memory_order_relaxed);
}

bool GroupCore::unlink_pending_op(OpState* op) noexcept {
    LockGuard lk(mu_);
    if (!op->grp_linked) {
        return false;
    }
    if (op->grp_prev != nullptr) {
        op->grp_prev->grp_next = op->grp_next;
    } else if (pending_ops_head_ == op) {
        pending_ops_head_ = op->grp_next;
    }
    if (op->grp_next != nullptr) {
        op->grp_next->grp_prev = op->grp_prev;
    } else if (pending_ops_tail_ == op) {
        pending_ops_tail_ = op->grp_prev;
    }
    op->grp_prev = nullptr;
    op->grp_next = nullptr;
    op->grp_linked = false;
    if (pending_list_ops_ > 0u) {
        --pending_list_ops_;
    }
    return true;
}

void GroupCore::on_op_delivered(CqNode*& pbn_head, CqNode*& pbn_tail) noexcept {
    LockGuard lk(mu_);
    if (undelivered_group_ops_ > 0u) {
        --undelivered_group_ops_;
        stat_pending_ops_.store(undelivered_group_ops_, std::memory_order_relaxed);
    }
    if (undelivered_group_ops_ == 0u && state_ == State::Drained) {
        drained_cv_.notify_all();
        CompletionQueueCore* cq = nullptr;
        if (CqNode* n = take_notify_if_ready_locked(&cq)) {
            n->link.next.store(nullptr, std::memory_order_relaxed);
            n->aux_ptr = cq;
            if (pbn_tail != nullptr) {
                pbn_tail->link.next.store(&n->link, std::memory_order_relaxed);
            } else {
                pbn_head = n;
            }
            pbn_tail = n;
        }
    }
}

void GroupCore::cancel_matching_ops_locked(uint32_t from_ordinal, slc_err_t reason,
                                           OpState*& batch_head, OpState*& batch_tail,
                                           uint64_t cause_id, uint8_t cancel_src) noexcept {
    if (reason >= 0) {
        reason = SLC_ERR_CANCELLED;
    }
    const slc_err_t effective_reason =
        (has_term_reason_ && term_reason_ < 0) ? term_reason_ : reason;
    publish_cancel_watermark_locked(from_ordinal, effective_reason, cause_id, cancel_src);

    OpState* cur = pending_ops_head_;
    while (cur != nullptr) {
        OpState* next = cur->grp_next;
        if (cur->ordinal >= from_ordinal && !cur->grp_cancel_sent) {
            cur->grp_cancel_sent = true;
            if (cur->owner_kind == OpOwnerKind::ByteGate && cur->owner != nullptr) {
                cur->grp_drain_check = static_cast<ByteGateCore*>(cur->owner)->cancel_op_from_group(
                    cur, effective_reason, batch_head, batch_tail, cause_id, cancel_src);
            } else if (cur->owner_kind == OpOwnerKind::ResourceLane && cur->owner != nullptr) {
                cur->grp_drain_check =
                    static_cast<ResourceLaneCore*>(cur->owner)->cancel_op_from_group(
                        cur, effective_reason, batch_head, batch_tail, cause_id, cancel_src);
            }
#if defined(SLUICE_ENABLE_TEST_HOOKS)
            if (cur->grp_drain_check) {
                if (auto fn = SLUICE_GET_TEST_HOOK(sluice_test_on_group_cancel_pass1_step);
                    fn != nullptr) {
                    fn();
                }
            }
#endif
        }
        cur = next;
    }

    cur = pending_ops_head_;
    while (cur != nullptr) {
        OpState* next = cur->grp_next;
        if (cur->grp_drain_check) {
            cur->grp_drain_check = false;
            if (cur->owner_kind == OpOwnerKind::ByteGate && cur->owner != nullptr) {
                static_cast<ByteGateCore*>(cur->owner)->drain_after_group_cancel(
                    batch_head, batch_tail, cause_id);
            } else if (cur->owner_kind == OpOwnerKind::ResourceLane && cur->owner != nullptr) {
                static_cast<ResourceLaneCore*>(cur->owner)->drain_after_group_cancel(
                    batch_head, batch_tail, cause_id);
            }
        }
        cur = next;
    }
}

void GroupCore::on_soft_timeout(OpState*& batch_head, OpState*& batch_tail) noexcept {
    LockGuard lk(mu_);
    if (state_ == State::Drained && pending_list_ops_ == 0u) {
        return;
    }
    SLUICE_USDT_PROBE3(deadline_exceeded, SLC_TRACE_PRIM_TIMER, obj_id_,
                       SLC_CANCEL_SRC_GROUP_SOFT_DEADLINE);
    const uint64_t cause_id = emit_group_cancel_trigger(
        engine_, SLC_TRACE_PRIM_TIMER, obj_id_, obj_id_, 0u,
        SLC_ERR_TIMEOUT, SLC_CANCEL_SRC_GROUP_SOFT_DEADLINE);
    record_cancel_locked(0u, SLC_ERR_TIMEOUT, cause_id, SLC_CANCEL_SRC_GROUP_SOFT_DEADLINE);
    cancel_matching_ops_locked(0u, SLC_ERR_TIMEOUT, batch_head, batch_tail,
                               cause_id, SLC_CANCEL_SRC_GROUP_SOFT_DEADLINE);
    drained_cv_.notify_all();
}

void GroupCore::on_engine_closing(OpState*& batch_head, OpState*& batch_tail,
                                  uint64_t close_cause_id) noexcept {
    LockGuard lk(mu_);
    if (state_ != State::Drained || pending_list_ops_ > 0u) {
        record_cancel_locked(0u, SLC_ERR_ENGINE_CLOSING,
                             close_cause_id, SLC_CANCEL_SRC_ENGINE_CLOSING);
        cancel_matching_ops_locked(0u, SLC_ERR_ENGINE_CLOSING, batch_head, batch_tail,
                                   close_cause_id, SLC_CANCEL_SRC_ENGINE_CLOSING);
    }
    drained_cv_.notify_all();
}

slc_err_t GroupCore::submit(uint32_t ordinal, slc_priority_t prio,
                            slc_gate_t release_gate_or_null, slc_lease_token_t lease_to_release,
                            slc_work_fn_t fn, void* task_ctx,
                            void (*destroy_ctx)(void*)) noexcept {
    const bool pass_raw = (prio & SLC_PRIO_FLAG_SCOPED_SLOT) == 0;
    const slc_priority_t base_prio = static_cast<slc_priority_t>(prio & ~SLC_PRIO_FLAG_SCOPED_SLOT);
    if (fn == nullptr || base_prio > SLC_PRIO_P2_INGRESS) {
        return SLC_ERR_INVALID_ARG;
    }
    if ((release_gate_or_null == nullptr) != (lease_to_release == 0u)) {
        return SLC_ERR_INVALID_ARG;
    }
    ByteGateCore* release_gate = reinterpret_cast<ByteGateCore*>(release_gate_or_null);
    if (release_gate != nullptr && release_gate->engine() != engine_) {
        return SLC_ERR_INVALID_ARG;
    }
    if (engine_->is_fork_poisoned()) {
        return SLC_ERR_FORK_POISONED;
    }

    {
        LockGuard lk(mu_);
        check_deadline_locked();
        if (state_ != State::Open) {
            return SLC_ERR_BUSY;
        }
        if (cancel_active_ && ordinal >= cancel_from_ordinal_) {
            return (has_term_reason_ && term_reason_ < 0)
                ? term_reason_
                : SLC_ERR_CANCELLED;
        }
        ticket_state_.fetch_add(1u, std::memory_order_seq_cst);
    }

    slc_err_t post_rc = engine_->post(base_prio, lane_cls_, fn, task_ctx, destroy_ctx,
                                      this, ordinal, pass_raw, false,
                                      release_gate, lease_to_release);
    if (post_rc != SLC_OK) {
        CqNode* fire_node = nullptr;
        CompletionQueueCore* fire_cq = nullptr;
        {
            LockGuard lk(mu_);
            const uint64_t prev = ticket_state_.fetch_sub(1u, std::memory_order_seq_cst);
            if (state_ == State::Sealed && (prev & kGroupTicketMask) == 1u) {
                state_ = State::Drained;
                ticket_state_.fetch_or(kGroupDrainedBit, std::memory_order_release);
                stat_state_.store(static_cast<uint32_t>(state_), std::memory_order_release);
                drained_cv_.notify_all();
                fire_node = take_notify_if_ready_locked(&fire_cq);
            }
        }
        if (fire_node != nullptr) {
            fire_node->aux_ptr = nullptr;
            if (!fire_cq->enqueue_link(&fire_node->link)) {
                return SLC_ERR_FORK_POISONED;
            }
        }
        return post_rc;
    }
    stat_submitted_tasks_.fetch_add(1u, std::memory_order_relaxed);
    return SLC_OK;
}

slc_err_t GroupCore::submit_node(slc_task_node_t* raw_node, uint32_t ordinal, slc_priority_t prio,
                                 ByteGateCore* release_gate, slc_lease_token_t lease_to_release,
                                 slc_work_fn_t fn, void* task_ctx,
                                 void (*destroy_ctx)(void*)) noexcept {
    const bool pass_raw = (prio & SLC_PRIO_FLAG_SCOPED_SLOT) == 0u;
    const slc_priority_t base_prio = static_cast<slc_priority_t>(prio & ~SLC_PRIO_FLAG_SCOPED_SLOT);
    if (raw_node == nullptr || fn == nullptr || base_prio > SLC_PRIO_P2_INGRESS) {
        return SLC_ERR_INVALID_ARG;
    }
    if ((release_gate == nullptr) != (lease_to_release == 0u)) {
        return SLC_ERR_INVALID_ARG;
    }
    if (release_gate != nullptr && release_gate->engine() != engine_) {
        return SLC_ERR_INVALID_ARG;
    }
    if (engine_->is_fork_poisoned()) {
        return SLC_ERR_FORK_POISONED;
    }

    TaskNode* tn = nullptr;
    const slc_err_t arm_rc = EngineCore::arm_task_node(raw_node, &tn);
    if (arm_rc != SLC_OK) {
        return arm_rc;
    }

    {
        LockGuard lk(mu_);
        check_deadline_locked();
        if (state_ != State::Open) {
            tn->state.store(TaskNode::kStateIdle, std::memory_order_release);
            return SLC_ERR_BUSY;
        }
        if (cancel_active_ && ordinal >= cancel_from_ordinal_) {
            const slc_err_t cancel_rc = (has_term_reason_ && term_reason_ < 0)
                ? term_reason_
                : SLC_ERR_CANCELLED;
            tn->state.store(TaskNode::kStateIdle, std::memory_order_release);
            return cancel_rc;
        }
        ticket_state_.fetch_add(1u, std::memory_order_seq_cst);
    }

    const slc_err_t post_rc = engine_->post_armed_node(
        tn, base_prio, lane_cls_, fn, task_ctx, destroy_ctx,
        this, ordinal, pass_raw, false, release_gate, lease_to_release);
    if (post_rc != SLC_OK) {
        CqNode* fire_node = nullptr;
        CompletionQueueCore* fire_cq = nullptr;
        {
            LockGuard lk(mu_);
            const uint64_t prev = ticket_state_.fetch_sub(1u, std::memory_order_seq_cst);
            if (state_ == State::Sealed && (prev & kGroupTicketMask) == 1u) {
                state_ = State::Drained;
                ticket_state_.fetch_or(kGroupDrainedBit, std::memory_order_release);
                stat_state_.store(static_cast<uint32_t>(state_), std::memory_order_release);
                drained_cv_.notify_all();
                fire_node = take_notify_if_ready_locked(&fire_cq);
            }
        }
        if (fire_node != nullptr) {
            fire_node->aux_ptr = nullptr;
            if (!fire_cq->enqueue_link(&fire_node->link)) {
                return SLC_ERR_FORK_POISONED;
            }
        }
        return post_rc;
    }
    stat_submitted_tasks_.fetch_add(1u, std::memory_order_relaxed);
    return SLC_OK;
}

slc_err_t GroupCore::seal() noexcept {
    if (engine_->is_fork_poisoned()) {
        return SLC_ERR_FORK_POISONED;
    }
    CqNode* fire_node = nullptr;
    CompletionQueueCore* fire_cq = nullptr;
    {
        LockGuard lk(mu_);
        if (state_ == State::Open) {
            state_ = State::Sealed;
            stat_state_.store(static_cast<uint32_t>(state_), std::memory_order_relaxed);
            const uint64_t prev = ticket_state_.fetch_or(kGroupSealedBit, std::memory_order_seq_cst);
            if ((prev & kGroupTicketMask) == 0u) {
                state_ = State::Drained;
                ticket_state_.fetch_or(kGroupDrainedBit, std::memory_order_release);
                stat_state_.store(static_cast<uint32_t>(state_), std::memory_order_release);
                drained_cv_.notify_all();
                fire_node = take_notify_if_ready_locked(&fire_cq);
            }
        }
    }
    if (fire_node != nullptr) {
        fire_node->aux_ptr = nullptr;
        if (!fire_cq->enqueue_link(&fire_node->link)) {
            return SLC_ERR_FORK_POISONED;
        }
    }
    return SLC_OK;
}

bool GroupCore::try_begin_task(uint32_t ordinal) noexcept {
    if (soft_deadline_ms_ == 0u || monotonic_now_ms() < deadline_abs_ms_) {
        uint64_t wm = UINT64_MAX;
        slc_err_t reason = SLC_OK;
        load_cancel_snapshot(wm, reason, std::memory_order_acquire);
        (void)reason;
        return static_cast<uint64_t>(ordinal) < wm;
    }
    LockGuard lk(mu_);
    check_deadline_locked();
    if (cancel_active_ && ordinal >= cancel_from_ordinal_) {
        return false;
    }
    return true;
}

bool GroupCore::finish_task(bool was_executed) noexcept {
    /* Increment completed FIRST, then release-increment skipped BEFORE releasing ticket_state_
     * so both concurrent get_stats() and post-Drained observers see skipped <= completed. */
    stat_completed_tasks_.fetch_add(1u, std::memory_order_relaxed);
#if defined(SLUICE_ENABLE_TEST_HOOKS)
    if (!was_executed) {
        if (auto fn = SLUICE_GET_TEST_HOOK(sluice_test_on_group_finish_between_counters);
            fn != nullptr) {
            fn();
        }
    }
#endif
    if (!was_executed) {
        stat_skipped_cancelled_tasks_.fetch_add(1u, std::memory_order_release);
    }

    CqNode* fire_node = nullptr;
    CompletionQueueCore* fire_cq = nullptr;
    uint64_t cur = ticket_state_.load(std::memory_order_acquire);
    for (;;) {
        const uint64_t count = cur & kGroupTicketMask;
        assert(count > 0u);
        if (count == 1u && (cur & kGroupSealedBit) != 0u) {
            /*
             * Sealed + last active ticket: acquire mu_ BEFORE decrementing 1 -> 0 so
             * wait_sync()/destroy() cannot observe Drained and `delete this` while
             * this thread is about to lock mu_ (prevents Heap-UAF).
             */
            LockGuard lk(mu_);
            uint64_t locked_cur = ticket_state_.load(std::memory_order_acquire);
            for (;;) {
                const uint64_t locked_count = locked_cur & kGroupTicketMask;
                assert(locked_count > 0u);
                if (ticket_state_.compare_exchange_weak(
                        locked_cur, locked_cur - 1u,
                        std::memory_order_seq_cst, std::memory_order_acquire)) {
                    if (locked_count == 1u && state_ == State::Sealed) {
                        state_ = State::Drained;
                        ticket_state_.fetch_or(kGroupDrainedBit, std::memory_order_release);
                        stat_state_.store(static_cast<uint32_t>(state_), std::memory_order_release);
                        drained_cv_.notify_all();
                        fire_node = take_notify_if_ready_locked(&fire_cq);
                    }
                    break;
                }
            }
            break;
        }
        /* Hot path (Open state or count > 1): pure lock-free CAS, 0 mutex acquisitions. */
        if (ticket_state_.compare_exchange_weak(
                cur, cur - 1u, std::memory_order_seq_cst, std::memory_order_acquire)) {
            return true;
        }
    }
    if (fire_node != nullptr) {
        fire_node->aux_ptr = nullptr;
        if (!fire_cq->enqueue_link(&fire_node->link)) {
            return false;
        }
    }
    return true;
}

slc_err_t GroupCore::notify_on_drained(CompletionQueueCore* cq, slc_cq_node_t* raw_node,
                                       void* user_ctx, uint64_t user_tag) noexcept {
    if (cq == nullptr || raw_node == nullptr) {
        return SLC_ERR_INVALID_ARG;
    }
    if (engine_->is_fork_poisoned() || cq->is_fork_poisoned()) {
        return SLC_ERR_FORK_POISONED;
    }
    CqNode* n = nullptr;
    slc_err_t rc = CompletionQueueCore::arm_cq_node(raw_node, &n);
    if (rc != SLC_OK) {
        return rc;
    }
    if (!cq->try_add_binding()) {
        n->link.state.store(CompletionQueueCore::kIdle, std::memory_order_release);
        return SLC_ERR_ENGINE_CLOSING;
    }

    bool fire_now = false;
    mu_.lock();
    if (notify_node_ != nullptr) {
        n->link.state.store(CompletionQueueCore::kIdle, std::memory_order_release);
        mu_.unlock();
        cq->release_binding();
        return SLC_ERR_BUSY;
    }
    if (state_ == State::Drained && undelivered_group_ops_ == 0u) {
        n->link.kind = SLC_CQ_EVENT_GROUP_DRAINED;
        n->op_ec = static_cast<int32_t>(compute_min_error_locked());
        n->leaf_rc = static_cast<int32_t>(SLC_OK);
        n->user_ctx = user_ctx;
        n->user_tag = user_tag;
        n->aux_ptr = nullptr;
        fire_now = true;
    } else {
        notify_cq_ = cq;
        notify_node_ = n;
        notify_ctx_ = user_ctx;
        notify_tag_ = user_tag;
    }
    mu_.unlock();

    if (fire_now) {
        if (!cq->enqueue_link(&n->link)) {
            return SLC_ERR_FORK_POISONED;
        }
    }
    return SLC_OK;
}

slc_err_t GroupCore::wait_sync(slc_caller_poll_fn_t poll_or_null, void* poll_ctx) noexcept {
    if (engine_->is_fork_poisoned()) {
        return SLC_ERR_FORK_POISONED;
    }
    if (EngineCore::in_any_worker_thread() || tls_in_any_sluice_callback()) {
        return SLC_ERR_WOULD_DEADLOCK;
    }

    CqNode* fire_node = nullptr;
    CompletionQueueCore* fire_cq = nullptr;
    {
        UniqueLock lk(mu_);
        if (state_ == State::Drained) {
            return SLC_OK;
        }
        if (state_ == State::Open) {
            state_ = State::Sealed;
            stat_state_.store(static_cast<uint32_t>(state_), std::memory_order_relaxed);
            const uint64_t prev = ticket_state_.fetch_or(kGroupSealedBit, std::memory_order_seq_cst);
            if ((prev & kGroupTicketMask) == 0u) {
                state_ = State::Drained;
                ticket_state_.fetch_or(kGroupDrainedBit, std::memory_order_release);
                stat_state_.store(static_cast<uint32_t>(state_), std::memory_order_release);
                drained_cv_.notify_all();
                fire_node = take_notify_if_ready_locked(&fire_cq);
            }
        }

        if (state_ != State::Drained) {
            for (;;) {
                const uint64_t now = monotonic_now_ms();
                check_deadline_at_locked(now);
                if (state_ == State::Drained) {
                    break;
                }
                const bool deadline_pending = (soft_deadline_ms_ > 0 && now < deadline_abs_ms_);
                if (poll_or_null != nullptr || deadline_pending) {
                    uint64_t next_wake = deadline_abs_ms_;
                    if (poll_or_null != nullptr) {
                        next_wake = saturating_add_ms(now, 10u);
                        if (deadline_pending && deadline_abs_ms_ < next_wake) {
                            next_wake = deadline_abs_ms_;
                        }
                    }
                    (void)drained_cv_.wait_until_ms(mu_, to_raw_wait_deadline_ms(now, next_wake));
                    if (state_ == State::Drained) {
                        break;
                    }
                    if (poll_or_null != nullptr) {
                        mu_.unlock();
                        slc_err_t poll_rc = SLC_OK;
                        {
                            TlsCallbackScope cb_scope;
                            poll_rc = poll_or_null(poll_ctx);
                        }
                        if (engine_->is_fork_poisoned()) {
                            lk.release();
                            return SLC_ERR_FORK_POISONED;
                        }
                        mu_.lock();
                        if (poll_rc < 0) {
                            OpState* batch_head = nullptr;
                            OpState* batch_tail = nullptr;
                            const uint64_t cause_id = emit_group_cancel_trigger(
                                engine_, SLC_TRACE_PRIM_GROUP, obj_id_, obj_id_, 0u,
                                poll_rc, SLC_CANCEL_SRC_GROUP_POLL_CALLBACK);
                            record_cancel_locked(0u, poll_rc,
                                                 cause_id, SLC_CANCEL_SRC_GROUP_POLL_CALLBACK);
                            cancel_matching_ops_locked(0u, poll_rc, batch_head, batch_tail,
                                                       cause_id, SLC_CANCEL_SRC_GROUP_POLL_CALLBACK);
                            if (batch_head != nullptr) {
                                mu_.unlock();
                                if (!dispatch_op_batch(batch_head, batch_tail)) {
                                    lk.release();
                                    return SLC_ERR_FORK_POISONED;
                                }
                                mu_.lock();
                            }
                        }
                    }
                } else {
                    drained_cv_.wait(mu_);
                }
            }
        }
    }

    if (fire_node != nullptr) {
        fire_node->aux_ptr = nullptr;
        if (!fire_cq->enqueue_link(&fire_node->link)) {
            return SLC_ERR_FORK_POISONED;
        }
    }
    return SLC_OK;
}

slc_err_t GroupCore::request_cancel(uint32_t from_ordinal, slc_err_t reason) noexcept {
    if (engine_->is_fork_poisoned()) {
        return SLC_ERR_FORK_POISONED;
    }
    if (reason >= 0) {
        reason = SLC_ERR_CANCELLED;
    }
    OpState* batch_head = nullptr;
    OpState* batch_tail = nullptr;
    {
        LockGuard lk(mu_);
        const uint64_t cause_id = emit_group_cancel_trigger(
            engine_, SLC_TRACE_PRIM_GROUP, obj_id_, obj_id_, from_ordinal,
            reason, SLC_CANCEL_SRC_GROUP_CANCEL_API);
        record_cancel_locked(from_ordinal, reason, cause_id, SLC_CANCEL_SRC_GROUP_CANCEL_API);
        cancel_matching_ops_locked(from_ordinal, reason, batch_head, batch_tail,
                                   cause_id, SLC_CANCEL_SRC_GROUP_CANCEL_API);
        drained_cv_.notify_all();
    }
    if (batch_head != nullptr) {
        if (!dispatch_op_batch(batch_head, batch_tail)) {
            return SLC_ERR_FORK_POISONED;
        }
    }
    return SLC_OK;
}

slc_err_t GroupCore::report_error(uint32_t failing_ordinal, slc_err_t err) noexcept {
    if (engine_->is_fork_poisoned()) {
        return SLC_ERR_FORK_POISONED;
    }
    if (err >= 0 || err == SLC_ERR_CANCELLED) {
        return SLC_ERR_INVALID_ARG;
    }
    OpState* batch_head = nullptr;
    OpState* batch_tail = nullptr;
    {
        LockGuard lk(mu_);
        stat_reported_error_count_.fetch_add(1u, std::memory_order_relaxed);
        if (!has_task_err_) {
            has_task_err_ = true;
            stat_has_task_err_.store(1u, std::memory_order_relaxed);
            first_err_ord_ = failing_ordinal;
            first_err_ = err;
            min_err_ord_ = failing_ordinal;
            min_err_ = err;
            const uint64_t pair = pack_err_ord(err, failing_ordinal);
            stat_first_err_pair_.store(pair, std::memory_order_release);
            stat_min_err_pair_.store(pair, std::memory_order_release);
        } else if (failing_ordinal < min_err_ord_) {
            /* Strict <: concurrent reports for the SAME ordinal keep the first mu_ winner */
            min_err_ord_ = failing_ordinal;
            min_err_ = err;
            stat_min_err_pair_.store(pack_err_ord(err, failing_ordinal), std::memory_order_release);
        }
        if (failing_ordinal < UINT32_MAX) {
            const uint64_t cause_id = emit_group_cancel_trigger(
                engine_, SLC_TRACE_PRIM_GROUP, obj_id_, obj_id_, failing_ordinal + 1u,
                err, SLC_CANCEL_SRC_GROUP_REPORT_ERROR);
            cancel_active_ = true;
            cancel_from_ordinal_ = std::min(cancel_from_ordinal_, failing_ordinal + 1u);
            stat_cancel_active_.store(1u, std::memory_order_relaxed);
            stat_cancel_from_ordinal_.store(cancel_from_ordinal_, std::memory_order_relaxed);
            cancel_matching_ops_locked(failing_ordinal + 1u, SLC_ERR_CANCELLED,
                                       batch_head, batch_tail,
                                       cause_id, SLC_CANCEL_SRC_GROUP_REPORT_ERROR);
        }
    }
    if (batch_head != nullptr) {
        if (!dispatch_op_batch(batch_head, batch_tail)) {
            return SLC_ERR_FORK_POISONED;
        }
    }
    return SLC_OK;
}

slc_err_t GroupCore::min_error(uint32_t* out_ord, slc_err_t* out_err) const noexcept {
    if (engine_->is_fork_poisoned()) {
        return SLC_ERR_FORK_POISONED;
    }
    if (out_err == nullptr) {
        return SLC_ERR_INVALID_ARG;
    }
    LockGuard lk(mu_);
    if (has_task_err_) {
        if (out_ord != nullptr) {
            *out_ord = min_err_ord_;
        }
        *out_err = min_err_;
    } else if (has_term_reason_) {
        if (out_ord != nullptr) {
            *out_ord = term_ord_;
        }
        *out_err = term_reason_;
    } else {
        if (out_ord != nullptr) {
            *out_ord = 0;
        }
        *out_err = SLC_OK;
    }
    return SLC_OK;
}

slc_err_t GroupCore::destroy() noexcept {
    if (engine_->is_fork_poisoned()) {
        return SLC_ERR_FORK_POISONED;
    }
    if (EngineCore::in_any_worker_thread() || tls_in_any_sluice_callback()) {
        return SLC_ERR_WOULD_DEADLOCK;
    }
    slc_err_t rc = wait_sync(nullptr, nullptr);
    if (rc != SLC_OK) {
        return rc;
    }

    if (timer_id_ != 0u) {
        engine_->timer_heap().cancel(timer_id_, &timer_heap_idx_);
        timer_id_ = 0u;
    }

    OpState* batch_head = nullptr;
    OpState* batch_tail = nullptr;
    {
        LockGuard lk(mu_);
        if (pending_list_ops_ > 0u) {
            const uint64_t cause_id = emit_group_cancel_trigger(
                engine_, SLC_TRACE_PRIM_GROUP, obj_id_, obj_id_, 0u,
                SLC_ERR_CANCELLED, SLC_CANCEL_SRC_GROUP_DESTROY_CLEANUP);
            cancel_matching_ops_locked(0u, SLC_ERR_CANCELLED, batch_head, batch_tail,
                                       cause_id, SLC_CANCEL_SRC_GROUP_DESTROY_CLEANUP);
        }
    }
    if (batch_head != nullptr) {
        if (!dispatch_op_batch(batch_head, batch_tail)) {
            return SLC_ERR_FORK_POISONED;
        }
    }

    CqNode* fire_node = nullptr;
    CompletionQueueCore* fire_cq = nullptr;
    {
        LockGuard lk(mu_);
        while (undelivered_group_ops_ > 0u) {
#if defined(SLUICE_ENABLE_TEST_HOOKS)
            if (auto fn = SLUICE_GET_TEST_HOOK(sluice_test_on_group_destroy_wait_enter);
                fn != nullptr) {
                fn();
            }
#endif
            drained_cv_.wait(mu_);
        }
        fire_node = take_notify_if_ready_locked(&fire_cq);
    }
    if (fire_node != nullptr) {
        fire_node->aux_ptr = nullptr;
        if (!fire_cq->enqueue_link(&fire_node->link)) {
            return SLC_ERR_FORK_POISONED;
        }
    }

    engine_->unregister_group(this);
    engine_->release_child_handle();
    delete this;
    return SLC_OK;
}

slc_err_t GroupCore::get_stats(slc_group_stats_t& out) const noexcept {
    static_assert(static_cast<uint32_t>(State::Open) == SLC_GROUP_STATE_OPEN,
                  "SLC_GROUP_STATE_OPEN mismatch");
    static_assert(static_cast<uint32_t>(State::Sealed) == SLC_GROUP_STATE_SEALED,
                  "SLC_GROUP_STATE_SEALED mismatch");
    static_assert(static_cast<uint32_t>(State::Drained) == SLC_GROUP_STATE_DRAINED,
                  "SLC_GROUP_STATE_DRAINED mismatch");
    static_assert(sizeof(slc_err_t) == 4u, "slc_err_t must be 4 bytes");
    static_assert(std::atomic<uint32_t>::is_always_lock_free,
                  "uint32_t stats atomic must be lock-free");
    static_assert(std::atomic<uint64_t>::is_always_lock_free,
                  "uint64_t stats atomic must be lock-free");
    if (engine_->is_fork_poisoned()) {
        return SLC_ERR_FORK_POISONED;
    }
    /* Acquire-load state FIRST, then acquire-load skipped, then load completed. */
    const uint32_t state = stat_state_.load(std::memory_order_acquire);
    const uint64_t skipped = stat_skipped_cancelled_tasks_.load(std::memory_order_acquire);
    const uint64_t completed = stat_completed_tasks_.load(std::memory_order_relaxed);

    /* Populate ALL 56B legacy prefix fields (offsets [8, 56)) */
    out.state = state;
    out.cancel_active = stat_cancel_active_.load(std::memory_order_relaxed);
    out.cancel_from_ordinal = stat_cancel_from_ordinal_.load(std::memory_order_relaxed);
    out.has_task_err = stat_has_task_err_.load(std::memory_order_relaxed);
    out.active_tickets = ticket_state_.load(std::memory_order_relaxed) & kGroupTicketMask;
    out.pending_ops = stat_pending_ops_.load(std::memory_order_relaxed);
    out.submitted_tasks = stat_submitted_tasks_.load(std::memory_order_relaxed);
    out.completed_tasks = completed;

    /* SLUICE_1.5 tail extensions (offsets [56, 96)) */
    out.reported_error_count = stat_reported_error_count_.load(std::memory_order_relaxed);
    out.skipped_cancelled_tasks = skipped;
    unpack_err_ord(stat_min_err_pair_.load(std::memory_order_acquire),
                   out.min_task_err, out.min_task_err_ord);
    unpack_err_ord(stat_first_err_pair_.load(std::memory_order_acquire),
                   out.first_task_err, out.first_task_err_ord);
    unpack_err_ord(stat_term_pair_.load(std::memory_order_acquire),
                   out.term_reason, out.term_ord);
    return SLC_OK;
}

} // namespace core
} // namespace sluice
