#ifndef SLUICE_CORE_OP_STATE_H
#define SLUICE_CORE_OP_STATE_H

#include "core/completion_queue.h"

#include <sluice/sluice_c.h>

#include <atomic>
#include <cassert>
#include <cstddef>
#include <cstdint>
#include <type_traits>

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

    static constexpr uint8_t kFlagHasDeadline  = 1u << 0;
    static constexpr uint8_t kFlagHasCq        = 1u << 1;
    static constexpr uint8_t kFlagTrackLatency = 1u << 2;
    static constexpr uint8_t kFlagSyncWaiter   = 1u << 3;

    /* Placed at offset 0 for strict C++17 standard-layout pointer-interconvertibility with CqLink* */
    CqLink   cq_link{};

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
    uint8_t               lane_rb_color = 0; /* 0 = Black, 1 = Red */
    uint8_t               op_flags = 0;

    /* ByteGate fields */
    int64_t                eff_bytes = 0;
    slc_lease_token_t      lease_token = 0;
    slc_gate_complete_fn_t gate_cb = nullptr;

    /* ResourceLane fields */
    uint32_t           permit_id = 0;
    int32_t            lane_leaf_rc = SLC_OK;
    void*              permit_ctx = nullptr;
    slc_lane_leaf_fn_t lane_leaf_fn = nullptr;
    void*              lane_leaf_ctx = nullptr;
    slc_lane_done_fn_t lane_done_cb = nullptr;

    /* Shared completion callback context */
    void* cb_ctx = nullptr;

    /* ResourceLane priority-queue intrusive RB-Tree fields */
    uint64_t lane_prio_key = 0;
    uint64_t lane_enq_seq = 0;
    OpState* lane_rb_parent = nullptr;
    OpState* lane_rb_left = nullptr;
    OpState* lane_rb_right = nullptr;

    /* SLUICE_1.3 cold fields (latency, deadline, CQ) */
    uint64_t             enqueue_ts_ns = 0;
    uint64_t             deadline_abs_ms = 0;
    CompletionQueueCore* cq = nullptr;
    uint64_t             cq_user_tag = 0;
};

static_assert(offsetof(OpState, cq_link) == 0u,
              "OpState::cq_link must be at offset 0 for C++17 pointer-interconvertibility");

static_assert(sizeof(OpState) <= sizeof(slc_op_storage_t),
              "OpState must fit inside 256-byte slc_op_storage_t");
static_assert(alignof(OpState) <= alignof(slc_op_storage_t),
              "OpState alignment must not exceed slc_op_storage_t alignment");
static_assert(offsetof(OpState, op_flags) < offsetof(OpState, eff_bytes),
              "OpState::op_flags must reside in the hot header before eff_bytes");
static_assert(std::is_standard_layout<OpState>::value,
              "OpState must be standard-layout");
static_assert(std::is_trivially_destructible<OpState>::value,
              "OpState must be trivially destructible");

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

/*
 * Zero-allocation intrusive Red-Black Tree ordered strictly by (lane_prio_key, lane_enq_seq).
 * Maintains an O(1) cached min_ pointer. Two-child deletion strictly splices the successor node
 * (never swapping/copying OpState payloads so slc_op_t and GroupCore::pending_ops_ stay stable).
 */
struct IntrusiveOpRbTree {
    static constexpr uint8_t kBlack = 0u;
    static constexpr uint8_t kRed   = 1u;

    OpState* root_ = nullptr;
    OpState* min_  = nullptr;
    size_t   count_ = 0u;

    static bool is_red(const OpState* n) noexcept {
        return n != nullptr && n->lane_rb_color == kRed;
    }

    static bool less(const OpState* a, const OpState* b) noexcept {
        if (a->lane_prio_key != b->lane_prio_key) {
            return a->lane_prio_key < b->lane_prio_key;
        }
        return a->lane_enq_seq < b->lane_enq_seq;
    }

    static OpState* tree_minimum(OpState* x) noexcept {
        while (x->lane_rb_left != nullptr) {
            x = x->lane_rb_left;
        }
        return x;
    }

    static OpState* tree_successor(OpState* x) noexcept {
        if (x->lane_rb_right != nullptr) {
            return tree_minimum(x->lane_rb_right);
        }
        OpState* y = x->lane_rb_parent;
        while (y != nullptr && x == y->lane_rb_right) {
            x = y;
            y = y->lane_rb_parent;
        }
        return y;
    }

    void left_rotate(OpState* x) noexcept {
        OpState* y = x->lane_rb_right;
        x->lane_rb_right = y->lane_rb_left;
        if (y->lane_rb_left != nullptr) {
            y->lane_rb_left->lane_rb_parent = x;
        }
        y->lane_rb_parent = x->lane_rb_parent;
        if (x->lane_rb_parent == nullptr) {
            root_ = y;
        } else if (x == x->lane_rb_parent->lane_rb_left) {
            x->lane_rb_parent->lane_rb_left = y;
        } else {
            x->lane_rb_parent->lane_rb_right = y;
        }
        y->lane_rb_left = x;
        x->lane_rb_parent = y;
    }

    void right_rotate(OpState* x) noexcept {
        OpState* y = x->lane_rb_left;
        x->lane_rb_left = y->lane_rb_right;
        if (y->lane_rb_right != nullptr) {
            y->lane_rb_right->lane_rb_parent = x;
        }
        y->lane_rb_parent = x->lane_rb_parent;
        if (x->lane_rb_parent == nullptr) {
            root_ = y;
        } else if (x == x->lane_rb_parent->lane_rb_right) {
            x->lane_rb_parent->lane_rb_right = y;
        } else {
            x->lane_rb_parent->lane_rb_left = y;
        }
        y->lane_rb_right = x;
        x->lane_rb_parent = y;
    }

    void transplant(OpState* u, OpState* v) noexcept {
        if (u->lane_rb_parent == nullptr) {
            root_ = v;
        } else if (u == u->lane_rb_parent->lane_rb_left) {
            u->lane_rb_parent->lane_rb_left = v;
        } else {
            u->lane_rb_parent->lane_rb_right = v;
        }
        if (v != nullptr) {
            v->lane_rb_parent = u->lane_rb_parent;
        }
    }

    void insert_fixup(OpState* z) noexcept {
        while (z->lane_rb_parent != nullptr && is_red(z->lane_rb_parent)) {
            OpState* parent = z->lane_rb_parent;
            OpState* grand = parent->lane_rb_parent;
            if (parent == grand->lane_rb_left) {
                OpState* uncle = grand->lane_rb_right;
                if (is_red(uncle)) {
                    parent->lane_rb_color = kBlack;
                    uncle->lane_rb_color = kBlack;
                    grand->lane_rb_color = kRed;
                    z = grand;
                } else {
                    if (z == parent->lane_rb_right) {
                        z = parent;
                        left_rotate(z);
                        parent = z->lane_rb_parent;
                        grand = parent->lane_rb_parent;
                    }
                    parent->lane_rb_color = kBlack;
                    grand->lane_rb_color = kRed;
                    right_rotate(grand);
                }
            } else {
                OpState* uncle = grand->lane_rb_left;
                if (is_red(uncle)) {
                    parent->lane_rb_color = kBlack;
                    uncle->lane_rb_color = kBlack;
                    grand->lane_rb_color = kRed;
                    z = grand;
                } else {
                    if (z == parent->lane_rb_left) {
                        z = parent;
                        right_rotate(z);
                        parent = z->lane_rb_parent;
                        grand = parent->lane_rb_parent;
                    }
                    parent->lane_rb_color = kBlack;
                    grand->lane_rb_color = kRed;
                    left_rotate(grand);
                }
            }
        }
        if (root_ != nullptr) {
            root_->lane_rb_color = kBlack;
        }
    }

    void erase_fixup(OpState* x, OpState* x_parent) noexcept {
        while (x != root_ && !is_red(x)) {
            if (x == x_parent->lane_rb_left) {
                OpState* w = x_parent->lane_rb_right;
                if (is_red(w)) {
                    w->lane_rb_color = kBlack;
                    x_parent->lane_rb_color = kRed;
                    left_rotate(x_parent);
                    w = x_parent->lane_rb_right;
                }
                if (!is_red(w->lane_rb_left) && !is_red(w->lane_rb_right)) {
                    w->lane_rb_color = kRed;
                    x = x_parent;
                    x_parent = x->lane_rb_parent;
                } else {
                    if (!is_red(w->lane_rb_right)) {
                        if (w->lane_rb_left != nullptr) {
                            w->lane_rb_left->lane_rb_color = kBlack;
                        }
                        w->lane_rb_color = kRed;
                        right_rotate(w);
                        w = x_parent->lane_rb_right;
                    }
                    w->lane_rb_color = x_parent->lane_rb_color;
                    x_parent->lane_rb_color = kBlack;
                    if (w->lane_rb_right != nullptr) {
                        w->lane_rb_right->lane_rb_color = kBlack;
                    }
                    left_rotate(x_parent);
                    x = root_;
                    break;
                }
            } else {
                OpState* w = x_parent->lane_rb_left;
                if (is_red(w)) {
                    w->lane_rb_color = kBlack;
                    x_parent->lane_rb_color = kRed;
                    right_rotate(x_parent);
                    w = x_parent->lane_rb_left;
                }
                if (!is_red(w->lane_rb_right) && !is_red(w->lane_rb_left)) {
                    w->lane_rb_color = kRed;
                    x = x_parent;
                    x_parent = x->lane_rb_parent;
                } else {
                    if (!is_red(w->lane_rb_left)) {
                        if (w->lane_rb_right != nullptr) {
                            w->lane_rb_right->lane_rb_color = kBlack;
                        }
                        w->lane_rb_color = kRed;
                        left_rotate(w);
                        w = x_parent->lane_rb_left;
                    }
                    w->lane_rb_color = x_parent->lane_rb_color;
                    x_parent->lane_rb_color = kBlack;
                    if (w->lane_rb_left != nullptr) {
                        w->lane_rb_left->lane_rb_color = kBlack;
                    }
                    right_rotate(x_parent);
                    x = root_;
                    break;
                }
            }
        }
        if (x != nullptr) {
            x->lane_rb_color = kBlack;
        }
    }

    void insert(OpState* z) noexcept {
        assert(z != nullptr);
        assert(z->lane_rb_parent == nullptr && z->lane_rb_left == nullptr && z->lane_rb_right == nullptr);
        OpState* y = nullptr;
        OpState* x = root_;
        while (x != nullptr) {
            y = x;
            if (less(z, x)) {
                x = x->lane_rb_left;
            } else {
                x = x->lane_rb_right;
            }
        }
        z->lane_rb_parent = y;
        z->lane_rb_left = nullptr;
        z->lane_rb_right = nullptr;
        z->lane_rb_color = kRed;
        if (y == nullptr) {
            root_ = z;
            min_ = z;
        } else if (less(z, y)) {
            y->lane_rb_left = z;
            if (min_ == nullptr || less(z, min_)) {
                min_ = z;
            }
        } else {
            y->lane_rb_right = z;
        }
        ++count_;
        insert_fixup(z);
    }

    void erase(OpState* z) noexcept {
        assert(z != nullptr);
        if (z == min_) {
            min_ = tree_successor(z);
        }

        OpState* y = z;
        uint8_t y_orig_color = y->lane_rb_color;
        OpState* x = nullptr;
        OpState* x_parent = nullptr;

        if (z->lane_rb_left == nullptr) {
            x = z->lane_rb_right;
            x_parent = z->lane_rb_parent;
            transplant(z, z->lane_rb_right);
        } else if (z->lane_rb_right == nullptr) {
            x = z->lane_rb_left;
            x_parent = z->lane_rb_parent;
            transplant(z, z->lane_rb_left);
        } else {
            y = tree_minimum(z->lane_rb_right);
            y_orig_color = y->lane_rb_color;
            x = y->lane_rb_right;
            if (y->lane_rb_parent == z) {
                x_parent = y;
                if (x != nullptr) {
                    x->lane_rb_parent = y;
                }
            } else {
                x_parent = y->lane_rb_parent;
                transplant(y, y->lane_rb_right);
                y->lane_rb_right = z->lane_rb_right;
                y->lane_rb_right->lane_rb_parent = y;
            }
            transplant(z, y);
            y->lane_rb_left = z->lane_rb_left;
            y->lane_rb_left->lane_rb_parent = y;
            y->lane_rb_color = z->lane_rb_color;
        }

        z->lane_rb_parent = nullptr;
        z->lane_rb_left = nullptr;
        z->lane_rb_right = nullptr;
        z->lane_rb_color = kBlack;
        if (count_ > 0u) {
            --count_;
        }

        if (y_orig_color == kBlack && root_ != nullptr) {
            erase_fixup(x, x_parent);
        }
    }

    OpState* min() const noexcept { return min_; }
    bool empty() const noexcept { return root_ == nullptr; }
    size_t count() const noexcept { return count_; }
};

/*
 * Dual-view intrusive priority queue for ResourceLane (FIFO arrival view + RB-Tree priority view).
 * Enforces bounded intra-class aging (kMaxIntraClassSkips = 8): at most 8 consecutive grants may
 * bypass the FIFO head while the queue remains continuously non-empty.
 */
struct PriorityOpQueue {
    static constexpr uint32_t kMaxIntraClassSkips = 8u;

    IntrusiveOpQueue  fifo_;
    IntrusiveOpRbTree prio_;
    uint32_t          intra_skip_count_ = 0u;

    void push(OpState* op, uint64_t priority_key, uint64_t enq_seq) noexcept {
        op->lane_prio_key = priority_key;
        op->lane_enq_seq = enq_seq;
        fifo_.push_back(op);
        prio_.insert(op);
    }

    OpState* peek_next() const noexcept {
        if (fifo_.empty()) {
            return nullptr;
        }
        if (intra_skip_count_ >= kMaxIntraClassSkips) {
            return fifo_.head;
        }
        return prio_.min();
    }

    OpState* pop_next() noexcept {
        OpState* const oldest = fifo_.head;
        OpState* const op = peek_next();
        if (op == nullptr) {
            return nullptr;
        }
        fifo_.remove(op);
        prio_.erase(op);
        if (op == oldest || fifo_.empty()) {
            intra_skip_count_ = 0u;
        } else {
            ++intra_skip_count_;
            assert(intra_skip_count_ <= kMaxIntraClassSkips);
        }
        return op;
    }

    void remove(OpState* op) noexcept {
        fifo_.remove(op);
        prio_.erase(op);
        if (fifo_.empty()) {
            intra_skip_count_ = 0u;
        }
    }

    OpState* head_fifo() const noexcept { return fifo_.head; }
    bool empty() const noexcept { return fifo_.empty(); }
    size_t count() const noexcept { return fifo_.count; }
    uint32_t intra_skip_count() const noexcept { return intra_skip_count_; }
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

[[nodiscard]] bool dispatch_op_batch(OpState* batch_head, OpState* batch_tail) noexcept;

} // namespace core
} // namespace sluice

#endif // SLUICE_CORE_OP_STATE_H
