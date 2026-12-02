#include "core/op_state.h"

#include "core/byte_gate.h"
#include "core/group_core.h"
#include "core/platform_thread.h"
#include "core/resource_lane.h"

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

} // namespace

void dispatch_op_batch(OpState* batch_head, OpState* batch_tail) noexcept {
    OpState* cur = batch_head;
    OpState* tail = batch_tail;

    while (cur != nullptr) {
        OpState* next_node = cur->next;
        if (next_node == nullptr) {
            tail = nullptr;
        }
        cur->next = nullptr;
        cur->prev = nullptr;

        if (cur->group != nullptr) {
            cur->group->unlink_pending_op(cur);
        }

        if (cur->owner_kind == OpOwnerKind::ByteGate) {
            auto* gate = static_cast<ByteGateCore*>(cur->owner);
            const slc_gate_complete_fn_t cb = cur->gate_cb;
            void* const ctx = cur->cb_ctx;
            const slc_err_t ec = static_cast<slc_err_t>(cur->result_code);
            const slc_lease_token_t tok = cur->lease_token;

            /* Wait until any concurrent slc_op_cancel() pin clears and atomically move to Done. */
            retire_op_to_done(cur);
            /* L0 storage contract: NEVER access `cur` (slc_op_storage_t) after this point! */

            gate->on_op_retired();
            /* NEVER access `gate` after on_op_retired()! */
            cb(ctx, ec, tok);
        } else if (cur->owner_kind == OpOwnerKind::ResourceLane) {
            auto* lane = static_cast<ResourceLaneCore*>(cur->owner);
            const slc_err_t op_ec = static_cast<slc_err_t>(cur->result_code);
            const uint32_t permit_id = cur->permit_id;
            void* const permit_ctx = cur->permit_ctx;
            const bool sync_handoff = cur->sync_permit_handoff;
            const slc_lane_leaf_fn_t leaf_fn = cur->lane_leaf_fn;
            void* const leaf_ctx = cur->lane_leaf_ctx;
            const slc_lane_done_fn_t done_cb = cur->lane_done_cb;
            void* const done_ctx = cur->cb_ctx;

            retire_op_to_done(cur);
            /* L0 storage contract: NEVER access `cur` (slc_op_storage_t) after this point! */

            if (sync_handoff) {
                /* Do not run leaf_fn on the releasing thread; hand off permit to run_sync waiter. */
                lane->on_op_retired();
                /* Note: if op_ec == SLC_OK, permit stays active until run_sync releases it. */
                if (op_ec == SLC_OK) {
                    ResourceLaneCore::complete_sync_handoff(done_ctx, permit_id, permit_ctx);
                } else {
                    done_cb(done_ctx, op_ec, SLC_OK);
                }
            } else {
                slc_err_t leaf_rc = SLC_OK;
                if (op_ec == SLC_OK && leaf_fn != nullptr) {
                    leaf_rc = leaf_fn(permit_id, permit_ctx, leaf_ctx);
                    lane->release_permit_and_append_batch(permit_id, next_node, tail);
                }
                lane->on_op_retired();
                /* NEVER access `lane` after on_op_retired()! */
                done_cb(done_ctx, op_ec, leaf_rc);
            }
        }

        cur = next_node;
    }
}

} // namespace core
} // namespace sluice
