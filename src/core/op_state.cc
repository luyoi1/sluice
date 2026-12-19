#include "core/op_state.h"

#include "core/byte_gate.h"
#include "core/completion_queue.h"
#include "core/fork_guard.h"
#include "core/group_core.h"
#include "core/platform_thread.h"
#include "core/priority_pool.h"
#include "core/resource_lane.h"
#include "core/worker_slot.h"

#include "core/test_hooks.h"

#if defined(SLUICE_ENABLE_TEST_HOOKS)
SLUICE_DECLARE_TEST_HOOK(void, sluice_test_on_op_unlinked_before_cq_enqueue, (uint64_t user_tag))
#endif
namespace sluice {
namespace core {

namespace {

inline void retire_op_to_done(OpState* op) noexcept {
    uint32_t expected = OpState::kPhaseCompleting;
    while (!op->sync_word.compare_exchange_weak(
        expected, OpState::kPhaseDone,
        std::memory_order_acq_rel, std::memory_order_acquire)) {
        if ((expected & ~OpState::kPhaseMask) != 0u) {
            platform_yield();
        }
        expected = OpState::kPhaseCompleting;
    }
}

inline GroupCore* unlink_group_op(OpState* c) noexcept {
    if (c->group != nullptr && c->group->unlink_pending_op(c)) {
        return c->group;
    }
    return nullptr;
}

} // namespace

bool dispatch_op_batch(OpState* batch_head, OpState* batch_tail) noexcept {
    (void)batch_tail;
    const uint64_t saved_fork_gen = fork_guard_generation();

    OpState* cb_list_head = nullptr;
    OpState* cb_list_tail = nullptr;
    CqNode* pbn_head = nullptr;
    CqNode* pbn_tail = nullptr;

    /* Pass 1: strict work-conserving iterative retirement, CQ delivery, sync-waiter wake,
     * and inline Lane leaf execution (zero heap allocation, zero reserved-permit window). */
    while (batch_head != nullptr) {
        OpState* cb_rnd_head = nullptr;
        OpState* cb_rnd_tail = nullptr;
        OpState* sync_rnd_head = nullptr;
        OpState* sync_rnd_tail = nullptr;
        OpState* leaf_rnd_head = nullptr;
        OpState* leaf_rnd_tail = nullptr;
        OpState* nx_head = nullptr;
        OpState* nx_tail = nullptr;

        /* 1a: Deliver pure non-leaf CQ ops first; partition remainder into cb_rnd and leaf_rnd */
        OpState* c = batch_head;
        while (c != nullptr) {
            OpState* next = c->next;
            c->next = nullptr;
            c->prev = nullptr;

            const bool has_cq = (c->op_flags & OpState::kFlagHasCq) != 0u;
            const bool is_lane = (c->owner_kind == OpOwnerKind::ResourceLane);
            const bool is_timer = (c->owner_kind == OpOwnerKind::UserTimer);
            const bool is_lane_token = (c->op_flags & OpState::kFlagLanePermitToken) != 0u;
            const slc_err_t op_ec = static_cast<slc_err_t>(c->result_code);

            if (has_cq && (is_timer || is_lane_token || !(is_lane && op_ec == SLC_OK))) {
                GroupCore* const g = unlink_group_op(c);
                void* const owner = c->owner;
                CompletionQueueCore* const cq = c->cq;

                retire_op_to_done(c);
                if (is_timer) {
                    c->cq_link.kind = SLC_CQ_EVENT_TIMER;
                } else if (is_lane_token) {
                    c->cq_link.kind = SLC_CQ_EVENT_LANE_PERMIT;
                } else {
                    c->cq_link.kind = is_lane ? SLC_CQ_EVENT_LANE : SLC_CQ_EVENT_GATE;
                    if (is_lane) {
                        c->payload.lane.rc_or_snap.lane_leaf_rc = static_cast<int32_t>(SLC_OK);
                    }
                }

                if (is_lane) {
                    static_cast<ResourceLaneCore*>(owner)->on_op_retired();
                } else if (c->owner_kind == OpOwnerKind::ByteGate) {
                    static_cast<ByteGateCore*>(owner)->on_op_retired();
                } else if (is_timer) {
                    static_cast<EngineCore*>(owner)->on_timer_op_retired();
                }
                /* NEVER access `owner` after on_op_retired()! */

#if defined(SLUICE_ENABLE_TEST_HOOKS)
                if (auto fn = SLUICE_GET_TEST_HOOK(sluice_test_on_op_unlinked_before_cq_enqueue);
                    fn != nullptr) {
                    fn(c->cq_user_tag);
                }
#endif

                if (!cq->enqueue_link(&c->cq_link)) {
                    return false;
                }
                /* NEVER access `c` or `cq` after enqueue_link()! */

                if (g != nullptr) {
                    g->on_op_delivered(pbn_head, pbn_tail);
                }
            } else if (is_lane && !c->sync_permit_handoff && op_ec == SLC_OK) {
                append_batch_node(leaf_rnd_head, leaf_rnd_tail, c);
            } else {
                append_batch_node(cb_rnd_head, cb_rnd_tail, c);
            }

            c = next;
        }

        /* 1b: Retire non-leaf !HasCq ops; partition sync waiters (woken immediately) vs user callbacks */
        c = cb_rnd_head;
        while (c != nullptr) {
            OpState* next = c->next;
            c->next = nullptr;
            c->prev = nullptr;

            GroupCore* const g = unlink_group_op(c);
            void* const owner = c->owner;
            const OpOwnerKind kind = c->owner_kind;
            const bool is_sync =
                c->sync_permit_handoff || ((c->op_flags & OpState::kFlagSyncWaiter) != 0u);

            if (kind == OpOwnerKind::ResourceLane && !c->sync_permit_handoff) {
                c->payload.lane.rc_or_snap.lane_leaf_rc = static_cast<int32_t>(SLC_OK);
            }

            retire_op_to_done(c);

            if (kind == OpOwnerKind::ByteGate) {
                static_cast<ByteGateCore*>(owner)->on_op_retired();
            } else if (kind == OpOwnerKind::ResourceLane) {
                static_cast<ResourceLaneCore*>(owner)->on_op_retired();
            } else if (kind == OpOwnerKind::UserTimer) {
                static_cast<EngineCore*>(owner)->on_timer_op_retired();
            }
            /* NEVER access `owner` after on_op_retired()! */

            if (g != nullptr) {
                g->on_op_delivered(pbn_head, pbn_tail);
            }
            /* NEVER access `g` after on_op_delivered()! */

            if (is_sync) {
                append_batch_node(sync_rnd_head, sync_rnd_tail, c);
            } else {
                append_batch_node(cb_list_head, cb_list_tail, c);
            }
            c = next;
        }

        /* 1b-wake: Wake internal library SyncGateWaiter/SyncLaneWaiter condvars (never user callbacks)
         * BEFORE any user leaf_fn (1c) or Pass-2 user callback runs */
        c = sync_rnd_head;
        while (c != nullptr) {
            OpState* next = c->next;
            c->next = nullptr;
            c->prev = nullptr;

            if (c->owner_kind == OpOwnerKind::ByteGate) {
                const slc_gate_complete_fn_t cb = c->payload.gate.gate_cb;
                void* const ctx = c->cb_ctx;
                const slc_err_t ec = static_cast<slc_err_t>(c->result_code);
                const slc_lease_token_t tok = c->payload.gate.lease_token;
                /* NEVER access `c` after waking sync waiter! */
                {
                    TlsCallbackScope cb_scope;
                    cb(ctx, ec, tok);
                }
                if (fork_guard_generation() != saved_fork_gen) {
                    return false;
                }
            } else if (c->owner_kind == OpOwnerKind::ResourceLane) {
                const slc_err_t op_ec = static_cast<slc_err_t>(c->result_code);
                const uint32_t permit_id = c->payload.lane.permit_id;
                void* const permit_ctx = c->payload.lane.permit_ctx;
                const slc_lane_done_fn_t done_cb = c->payload.lane.mode.legacy.lane_done_cb;
                void* const done_ctx = c->cb_ctx;
                const uint64_t trace_tid = c->trace_ticket_id;
                /* NEVER access `c` after waking sync waiter! */
                if (op_ec == SLC_OK) {
                    ResourceLaneCore::complete_sync_handoff(done_ctx, permit_id, permit_ctx, trace_tid);
                } else {
                    {
                        TlsCallbackScope cb_scope;
                        done_cb(done_ctx, op_ec, SLC_OK);
                    }
                    if (fork_guard_generation() != saved_fork_gen) {
                        return false;
                    }
                }
            }

            c = next;
        }

        /* 1c: Execute Lane SLC_OK leaf_fn, record exec latency, release permit -> nx_head (iterative drain) */
        c = leaf_rnd_head;
        while (c != nullptr) {
            OpState* next = c->next;
            c->next = nullptr;
            c->prev = nullptr;

            GroupCore* const g = unlink_group_op(c);
            auto* const lane = static_cast<ResourceLaneCore*>(c->owner);
            EngineCore* const eng = lane->engine();
            const uint32_t lane_obj_id = lane->obj_id();
            const uint32_t grp_obj_id = (c->group != nullptr) ? c->group->obj_id() : 0u;
            const uint32_t ord = c->ordinal;
            const uint64_t trace_tid = c->trace_ticket_id;
            const uint64_t trace_id = c->trace_id;
            const uint8_t lane_cls = c->lane_cls;
            const slc_err_t op_ec = static_cast<slc_err_t>(c->result_code);
            const uint32_t permit_id = c->payload.lane.permit_id;
            void* const permit_ctx = c->payload.lane.permit_ctx;
            const slc_lane_leaf_fn_t leaf_fn = c->payload.lane.mode.legacy.lane_leaf_fn;
            void* const leaf_ctx = c->payload.lane.mode.legacy.lane_leaf_ctx;
            const bool has_cq = (c->op_flags & OpState::kFlagHasCq) != 0u;
            const bool track_lat = (c->op_flags & OpState::kFlagTrackLatency) != 0u;
            CompletionQueueCore* const cq = c->cq;

            retire_op_to_done(c);

            slc_err_t leaf_rc = SLC_OK;
            if (op_ec == SLC_OK && leaf_fn != nullptr) {
                if (trace_tid != 0u && eng->trace_enabled(SLC_TRACE_MASK_LANE)) {
                    slc_trace_event_t ev{};
                    ev.ts_ns = monotonic_now_ns();
                    ev.ticket_id = trace_tid;
                    ev.trace_id = trace_id;
                    ev.obj_id = lane_obj_id;
                    ev.group_id = grp_obj_id;
                    ev.ordinal = ord;
                    ev.status_code = SLC_OK;
                    ev.kind = SLC_TRACE_EV_STARTED;
                    ev.primitive = SLC_TRACE_PRIM_LANE;
                    ev.lane_cls = lane_cls;
                    ev.prio = 0xFFu;
                    eng->trace_emit(ev);
                }
                const uint64_t t0 = track_lat ? monotonic_now_ns() : 0u;
                {
                    TlsCallbackScope cb_scope;
                    leaf_rc = leaf_fn(permit_id, permit_ctx, leaf_ctx);
                }
                if (fork_guard_generation() != saved_fork_gen) {
                    return false;
                }
                if (trace_tid != 0u && eng->trace_enabled(SLC_TRACE_MASK_LANE)) {
                    slc_trace_event_t ev{};
                    ev.ts_ns = monotonic_now_ns();
                    ev.ticket_id = trace_tid;
                    ev.trace_id = trace_id;
                    ev.obj_id = lane_obj_id;
                    ev.group_id = grp_obj_id;
                    ev.ordinal = ord;
                    ev.status_code = leaf_rc;
                    ev.kind = SLC_TRACE_EV_FINISHED;
                    ev.primitive = SLC_TRACE_PRIM_LANE;
                    ev.lane_cls = lane_cls;
                    ev.prio = 0xFFu;
                    eng->trace_emit(ev);
                }
                if (track_lat) {
                    const uint64_t t1 = monotonic_now_ns();
                    lane->record_exec_latency_ns(permit_id, t0, t1);
                }
                lane->release_permit_and_append_batch(permit_id, nx_head, nx_tail);
            }

            lane->on_op_retired();
            /* NEVER access `lane` after on_op_retired()! */

            if (has_cq) {
                c->cq_link.kind = SLC_CQ_EVENT_LANE;
                c->payload.lane.rc_or_snap.lane_leaf_rc = static_cast<int32_t>(leaf_rc);
                if (!cq->enqueue_link(&c->cq_link)) {
                    return false;
                }
                /* NEVER access `c` or `cq` after enqueue_link()! */
                if (g != nullptr) {
                    g->on_op_delivered(pbn_head, pbn_tail);
                }
            } else {
                c->payload.lane.rc_or_snap.lane_leaf_rc = static_cast<int32_t>(leaf_rc);
                if (g != nullptr) {
                    g->on_op_delivered(pbn_head, pbn_tail);
                }
                append_batch_node(cb_list_head, cb_list_tail, c);
            }

            c = next;
        }

        batch_head = nx_head;
    }

    /* Pass 2: Invoke deferred user callbacks under TlsCallbackScope (all sync waiters already woken in Pass 1) */
    if (cb_list_head != nullptr) {
        TlsCallbackScope cb_scope;
        OpState* c = cb_list_head;
        while (c != nullptr) {
            OpState* next = c->next;
            c->next = nullptr;
            c->prev = nullptr;

            if (c->owner_kind == OpOwnerKind::ByteGate) {
                const slc_gate_complete_fn_t cb = c->payload.gate.gate_cb;
                void* const ctx = c->cb_ctx;
                const slc_err_t ec = static_cast<slc_err_t>(c->result_code);
                const slc_lease_token_t tok = c->payload.gate.lease_token;
                /* L0 storage contract: NEVER access `c` after invoking cb! */
                cb(ctx, ec, tok);
                if (fork_guard_generation() != saved_fork_gen) {
                    return false;
                }
            } else if (c->owner_kind == OpOwnerKind::ResourceLane) {
                const slc_err_t op_ec = static_cast<slc_err_t>(c->result_code);
                const slc_err_t leaf_rc = static_cast<slc_err_t>(c->payload.lane.rc_or_snap.lane_leaf_rc);
                const slc_lane_done_fn_t done_cb = c->payload.lane.mode.legacy.lane_done_cb;
                void* const done_ctx = c->cb_ctx;
                /* L0 storage contract: NEVER access `c` after invoking callback! */
                done_cb(done_ctx, op_ec, leaf_rc);
                if (fork_guard_generation() != saved_fork_gen) {
                    return false;
                }
            } else if (c->owner_kind == OpOwnerKind::UserTimer) {
                const slc_timer_fire_fn_t cb = c->payload.timer.cb;
                void* const ctx = c->cb_ctx;
                const slc_err_t ec = static_cast<slc_err_t>(c->result_code);
                const uint64_t tag = c->cq_user_tag;
                /* L0 storage contract: NEVER access `c` after invoking callback! */
                cb(ctx, ec, tag);
                if (fork_guard_generation() != saved_fork_gen) {
                    return false;
                }
            }

            c = next;
        }
    }

    /* Pass 3: Enqueue deferred GROUP_DRAINED notifications (aux_ptr = cq, link.next = next) */
    CqNode* n = pbn_head;
    while (n != nullptr) {
        CqNode* next = reinterpret_cast<CqNode*>(n->link.next.load(std::memory_order_relaxed));
        auto* cq = static_cast<CompletionQueueCore*>(n->aux_ptr);
        n->link.next.store(nullptr, std::memory_order_relaxed);
        n->aux_ptr = nullptr;
        if (!cq->enqueue_link(&n->link)) {
            return false;
        }
        /* NEVER access `n` or `cq` after enqueue_link()! */
        n = next;
    }
    return true;
}

} // namespace core
} // namespace sluice
