#ifndef SLUICE_CORE_OP_STATE_H
#define SLUICE_CORE_OP_STATE_H

#include <sluice/sluice_c.h>

#include <atomic>
#include <cstdint>

namespace sluice {
namespace core {

class GroupCore;

enum class OpOwnerKind : uint8_t {
    None = 0,
    ByteGate = 1,
    ResourceLane = 2,
};

/*
 * Zero-malloc operation state embedded directly in caller-supplied slc_op_storage_t (256B).
 * Intrusive prev/next pointers are reused for both Gate/Lane wait FIFOs and the lock-free
 * local completion batch list.
 */
struct OpState {
    /*
     * sync_word layout:
     *   bits [1:0]  : phase (Init=0, Queued=1, Completing=2, Done=3)
     *   bits [31:2] : active slc_op_cancel() pin count (incremented by kCancelStep = 4)
     */
    static constexpr uint32_t kPhaseMask       = 0x3u;
    static constexpr uint32_t kPhaseInit       = 0x0u;
    static constexpr uint32_t kPhaseQueued     = 0x1u;
    static constexpr uint32_t kPhaseCompleting = 0x2u;
    static constexpr uint32_t kPhaseDone       = 0x3u;
    static constexpr uint32_t kCancelStep      = 0x4u;

    OpState* prev = nullptr;
    OpState* next = nullptr;
    OpState* grp_prev = nullptr;
    OpState* grp_next = nullptr;

    void*      owner = nullptr;
    GroupCore* group = nullptr;

    std::atomic<uint32_t> sync_word{kPhaseInit};
    uint32_t              ordinal = UINT32_MAX;
    int32_t               result_code = SLC_OK;
    OpOwnerKind           owner_kind = OpOwnerKind::None;
    slc_lane_class_t      lane_cls = SLC_LANE_FAST;
    bool                  grp_linked = false;
    bool                  grp_cancel_sent = false;
    bool                  grp_drain_check = false;
    bool                  sync_permit_handoff = false;

    /* ByteGate fields */
    int64_t                eff_bytes = 0;
    slc_lease_token_t      lease_token = 0;
    slc_gate_complete_fn_t gate_cb = nullptr;

    /* ResourceLane fields */
    uint32_t           permit_id = 0;
    uint32_t           reserved_pad = 0;
    void*              permit_ctx = nullptr;
    slc_lane_leaf_fn_t lane_leaf_fn = nullptr;
    void*              lane_leaf_ctx = nullptr;
    slc_lane_done_fn_t lane_done_cb = nullptr;

    /* Shared completion callback context */
    void* cb_ctx = nullptr;
};

static_assert(sizeof(OpState) <= sizeof(slc_op_storage_t),
              "OpState must fit inside 256-byte slc_op_storage_t");
static_assert(alignof(OpState) <= alignof(slc_op_storage_t),
              "OpState alignment must not exceed slc_op_storage_t alignment");

struct IntrusiveOpQueue {
    OpState* head = nullptr;
    OpState* tail = nullptr;
    size_t   count = 0;

    void push_back(OpState* op) noexcept {
        op->prev = tail;
        op->next = nullptr;
        if (tail != nullptr) {
            tail->next = op;
        } else {
            head = op;
        }
        tail = op;
        ++count;
    }

    OpState* pop_front() noexcept {
        OpState* op = head;
        if (op == nullptr) {
            return nullptr;
        }
        head = op->next;
        if (head != nullptr) {
            head->prev = nullptr;
        } else {
            tail = nullptr;
        }
        op->prev = nullptr;
        op->next = nullptr;
        if (count > 0u) {
            --count;
        }
        return op;
    }

    void remove(OpState* op) noexcept {
        const bool was_linked = (op->prev != nullptr || op->next != nullptr || head == op);
        if (op->prev != nullptr) {
            op->prev->next = op->next;
        } else if (head == op) {
            head = op->next;
        }
        if (op->next != nullptr) {
            op->next->prev = op->prev;
        } else if (tail == op) {
            tail = op->prev;
        }
        op->prev = nullptr;
        op->next = nullptr;
        if (was_linked && count > 0u) {
            --count;
        }
    }

    bool empty() const noexcept { return head == nullptr; }
};

inline void append_batch_node(OpState*& batch_head, OpState*& batch_tail, OpState* op) noexcept {
    op->prev = nullptr;
    op->next = nullptr;
    if (batch_tail != nullptr) {
        batch_tail->next = op;
    } else {
        batch_head = op;
    }
    batch_tail = op;
}

void dispatch_op_batch(OpState* batch_head, OpState* batch_tail) noexcept;

} // namespace core
} // namespace sluice

#endif // SLUICE_CORE_OP_STATE_H
