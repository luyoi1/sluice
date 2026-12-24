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
    None         = 0,
    ByteGate     = 1,
    ResourceLane = 2,
    UserTimer    = 3,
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

    static constexpr uint8_t kFlagHasDeadline     = 1u << 0;
    static constexpr uint8_t kFlagHasCq           = 1u << 1;
    static constexpr uint8_t kFlagTrackLatency    = 1u << 2;
    static constexpr uint8_t kFlagSyncWaiter      = 1u << 3;
    static constexpr uint8_t kFlagLanePermitToken = 1u << 4;
    static constexpr uint8_t kFlagDlRbRed         = 1u << 5;
    static constexpr uint8_t kFlagLaneRbRed       = 1u << 6;

    struct GateFields {
        int64_t                eff_bytes;          /* +0  (8B) */
        slc_lease_token_t      lease_token;        /* +8  (8B) */
        slc_gate_complete_fn_t gate_cb;            /* +16 (8B) */
        uint64_t               snap_watermark;     /* +24 (8B): per-drain overflow snapshot watermark (under mu_ only) */
        OpState*               snap_next;          /* +32 (8B): per-drain overflow chain link (cleared before unlock) */
        int32_t                snap_cancel_reason; /* +40 (4B): per-drain overflow cancel reason (under mu_ only) */
    };

    struct LaneFields {
        struct LegacyLaneData {
            slc_lane_leaf_fn_t lane_leaf_fn;  /* +0  (8B) */
            void*              lane_leaf_ctx; /* +8  (8B) */
            slc_lane_done_fn_t lane_done_cb;  /* +16 (8B) */
        };
        struct TokenLaneData {
            slc_permit_token_t permit_token;  /* +0  (8B): non-zero token snapshotted under mu_ on grant */
            uint64_t           snap_watermark;/* +8  (8B): per-drain overflow snapshot watermark (under mu_ only) */
            OpState*           snap_next;     /* +16 (8B): per-drain overflow chain link (cleared before unlock) */
        };
        union LeafRcOrSnapReason {
            int32_t lane_leaf_rc;        /* Active iff Legacy mode */
            int32_t snap_cancel_reason;  /* Active iff Token mode (under mu_ only) */
        };
        union ModeData {
            TokenLaneData  token;        /* First member (24B on LP64/LLP64): value-init clears all 24B */
            LegacyLaneData legacy;
        };

        uint32_t           permit_id;      /* +0  (4B) */
        LeafRcOrSnapReason rc_or_snap;     /* +4  (4B) */
        ModeData           mode;           /* +8  (24B) */
        uint64_t           lane_prio_key;  /* +32 (8B) */
        uint64_t           lane_enq_seq;   /* +40 (8B) */
        /* Strictly lifecycle-disjoint: lane_rb_parent is active only while queued in
         * PriorityOpQueue::prio_ (listed first so value-init activates it); permit_ctx is
         * written only after dequeue in grant_queued_op_locked / cancel_queued_op_locked. */
        union {
            OpState*       lane_rb_parent; /* +48 (8B) */
            void*          permit_ctx;     /* +48 (8B) */
        };
        OpState*           lane_rb_left;   /* +56 (8B) */
        OpState*           lane_rb_right;  /* +64 (8B) */
    };

    struct TimerFields {
        slc_timer_fire_fn_t cb;          /* +0  (8B/4B): NULL in CQ mode */
        uint64_t            deadline_ns; /* +8  (8B): absolute monotonic deadline (ns) */
    };

    /* Standard-layout union of mutually exclusive ByteGate / ResourceLane / UserTimer fields.
     * LaneFields is listed first (72B >= 48B >= 16B) so value-initialization zeroes the full union. */
    union KindPayload {
        LaneFields  lane;
        GateFields  gate;
        TimerFields timer;
    };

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
    uint8_t               op_flags = 0;

    KindPayload payload{};

    /* Shared completion callback context */
    void* cb_ctx = nullptr;

    /* Independent DeadlineRbTree intrusive links (color bit: kFlagDlRbRed in op_flags).
     * Strictly disjoint from payload.lane.lane_rb_* so ResourceLane ops can reside in
     * PriorityOpQueue::fifo_, PriorityOpQueue::prio_, and dl_tree_ simultaneously. */
    OpState* dl_rb_parent = nullptr;
    OpState* dl_rb_left = nullptr;
    OpState* dl_rb_right = nullptr;

    /* SLUICE_1.3 cold fields (latency, deadline, CQ) */
    uint64_t             enqueue_ts_ns = 0;
    uint64_t             deadline_abs_ms = 0;
    CompletionQueueCore* cq = nullptr;
    uint64_t             cq_user_tag = 0;

    /* SLUICE_1.6 trace correlation fields (16B; total 240B / 256B, 16B headroom) */
    uint64_t             trace_ticket_id = 0u;
    uint64_t             trace_id = 0u;
};

static_assert(offsetof(OpState, cq_link) == 0u,
              "OpState::cq_link must be at offset 0 for C++17 pointer-interconvertibility");
static_assert(sizeof(void*) != 8u || offsetof(OpState, sync_word) == 64u,
              "OpState::sync_word must start on cache line 1 (+64B) on 64-bit platforms");

static_assert(sizeof(OpState::GateFields) == 48u || sizeof(void*) != 8u,
              "GateFields must be 48 bytes on 64-bit platforms");
static_assert(sizeof(OpState::GateFields) <= sizeof(OpState::LaneFields),
              "GateFields must not exceed LaneFields (zero OpState bloat)");
static_assert(sizeof(OpState::TimerFields) <= sizeof(OpState::LaneFields),
              "TimerFields must not exceed LaneFields (zero OpState bloat)");
static_assert(sizeof(OpState::LaneFields::LeafRcOrSnapReason) == 4u,
              "LeafRcOrSnapReason must be 4 bytes");
static_assert(sizeof(OpState::LaneFields::ModeData) == 24u || sizeof(void*) != 8u,
              "ModeData must be 24 bytes on 64-bit platforms");
static_assert(sizeof(OpState::LaneFields) == 72u || sizeof(void*) != 8u,
              "LaneFields must remain 72 bytes on 64-bit platforms");
static_assert(sizeof(void*) != 8u || sizeof(OpState) == 240u,
              "OpState must remain 240 bytes on 64-bit platforms");
static_assert(sizeof(OpState) <= sizeof(slc_op_storage_t),
              "OpState must fit inside 256-byte slc_op_storage_t");
static_assert(alignof(OpState) <= alignof(slc_op_storage_t),
              "OpState alignment must not exceed slc_op_storage_t alignment");
static_assert(offsetof(OpState, op_flags) < offsetof(OpState, payload),
              "OpState::op_flags must reside in the hot header before payload");
static_assert((OpState::kFlagLaneRbRed &
               (OpState::kFlagHasDeadline | OpState::kFlagHasCq |
                OpState::kFlagTrackLatency | OpState::kFlagSyncWaiter |
                OpState::kFlagLanePermitToken | OpState::kFlagDlRbRed)) == 0u,
              "OpState::kFlagLaneRbRed must not collide with other op_flags");
static_assert(offsetof(OpState, dl_rb_parent) >=
                  offsetof(OpState, payload) + sizeof(OpState::KindPayload),
              "OpState::dl_rb_* must be strictly disjoint from payload.lane.lane_rb_*");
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
 * Link-Traits for ResourceLane priority RB-Tree ordered strictly by (lane_prio_key, lane_enq_seq).
 * Uses payload.lane.lane_rb_{parent,left,right} and kFlagLaneRbRed in op_flags (mutated under ResourceLaneCore::mu_).
 */
struct LanePrioRbTraits {
    static OpState*& parent(OpState* n) noexcept { return n->payload.lane.lane_rb_parent; }
    static OpState*  parent(const OpState* n) noexcept { return n->payload.lane.lane_rb_parent; }
    static OpState*& left(OpState* n) noexcept { return n->payload.lane.lane_rb_left; }
    static OpState*  left(const OpState* n) noexcept { return n->payload.lane.lane_rb_left; }
    static OpState*& right(OpState* n) noexcept { return n->payload.lane.lane_rb_right; }
    static OpState*  right(const OpState* n) noexcept { return n->payload.lane.lane_rb_right; }

    static bool is_red(const OpState* n) noexcept {
        return n != nullptr && (n->op_flags & OpState::kFlagLaneRbRed) != 0u;
    }
    static void set_red(OpState* n, bool red) noexcept {
        if (red) {
            n->op_flags |= OpState::kFlagLaneRbRed;
        } else {
            n->op_flags &= static_cast<uint8_t>(~OpState::kFlagLaneRbRed);
        }
    }

    static bool less(const OpState* a, const OpState* b) noexcept {
        if (a->payload.lane.lane_prio_key != b->payload.lane.lane_prio_key) {
            return a->payload.lane.lane_prio_key < b->payload.lane.lane_prio_key;
        }
        return a->payload.lane.lane_enq_seq < b->payload.lane.lane_enq_seq;
    }
};

/*
 * Link-Traits for ACTIVE deadline RB-Tree ordered strictly by (deadline_abs_ms, op_ptr).
 * Uses dl_rb_{parent,left,right} and kFlagDlRbRed in op_flags (strictly disjoint from LanePrioRbTraits).
 */
struct DeadlineRbTraits {
    static OpState*& parent(OpState* n) noexcept { return n->dl_rb_parent; }
    static OpState*  parent(const OpState* n) noexcept { return n->dl_rb_parent; }
    static OpState*& left(OpState* n) noexcept { return n->dl_rb_left; }
    static OpState*  left(const OpState* n) noexcept { return n->dl_rb_left; }
    static OpState*& right(OpState* n) noexcept { return n->dl_rb_right; }
    static OpState*  right(const OpState* n) noexcept { return n->dl_rb_right; }

    static bool is_red(const OpState* n) noexcept {
        return n != nullptr && (n->op_flags & OpState::kFlagDlRbRed) != 0u;
    }
    static void set_red(OpState* n, bool red) noexcept {
        if (red) {
            n->op_flags |= OpState::kFlagDlRbRed;
        } else {
            n->op_flags &= static_cast<uint8_t>(~OpState::kFlagDlRbRed);
        }
    }

    static bool less(const OpState* a, const OpState* b) noexcept {
        if (a->deadline_abs_ms != b->deadline_abs_ms) {
            return a->deadline_abs_ms < b->deadline_abs_ms;
        }
        return reinterpret_cast<uintptr_t>(a) < reinterpret_cast<uintptr_t>(b);
    }
};

/*
 * Link-Traits for EngineCore UserTimer deadline RB-Tree ordered strictly by
 * (payload.timer.deadline_ns, op_ptr). Reuses dl_rb_{parent,left,right} and kFlagDlRbRed.
 */
struct UserTimerDeadlineRbTraits {
    static OpState*& parent(OpState* n) noexcept { return n->dl_rb_parent; }
    static OpState*  parent(const OpState* n) noexcept { return n->dl_rb_parent; }
    static OpState*& left(OpState* n) noexcept { return n->dl_rb_left; }
    static OpState*  left(const OpState* n) noexcept { return n->dl_rb_left; }
    static OpState*& right(OpState* n) noexcept { return n->dl_rb_right; }
    static OpState*  right(const OpState* n) noexcept { return n->dl_rb_right; }

    static bool is_red(const OpState* n) noexcept {
        return n != nullptr && (n->op_flags & OpState::kFlagDlRbRed) != 0u;
    }
    static void set_red(OpState* n, bool red) noexcept {
        if (red) {
            n->op_flags |= OpState::kFlagDlRbRed;
        } else {
            n->op_flags &= static_cast<uint8_t>(~OpState::kFlagDlRbRed);
        }
    }

    static bool less(const OpState* a, const OpState* b) noexcept {
        if (a->payload.timer.deadline_ns != b->payload.timer.deadline_ns) {
            return a->payload.timer.deadline_ns < b->payload.timer.deadline_ns;
        }
        return reinterpret_cast<uintptr_t>(a) < reinterpret_cast<uintptr_t>(b);
    }
};

/*
 * Zero-allocation intrusive Red-Black Tree parameterized by Link-Traits.
 * Maintains an O(1) cached min_ pointer. Two-child deletion strictly splices the successor node
 * (never swapping/copying OpState payloads so slc_op_t and GroupCore::pending_ops_ stay stable).
 * Null nodes and null siblings are explicitly guarded as black sentinels in erase_fixup().
 */
template <typename Traits>
struct IntrusiveRbTree {
    OpState* root_ = nullptr;
    OpState* min_  = nullptr;
    size_t   count_ = 0u;

    static bool is_red(const OpState* n) noexcept {
        return Traits::is_red(n);
    }

    static bool less(const OpState* a, const OpState* b) noexcept {
        return Traits::less(a, b);
    }

    static OpState* tree_minimum(OpState* x) noexcept {
        while (Traits::left(x) != nullptr) {
            x = Traits::left(x);
        }
        return x;
    }

    static OpState* tree_successor(OpState* x) noexcept {
        if (Traits::right(x) != nullptr) {
            return tree_minimum(Traits::right(x));
        }
        OpState* y = Traits::parent(x);
        while (y != nullptr && x == Traits::right(y)) {
            x = y;
            y = Traits::parent(y);
        }
        return y;
    }

    void left_rotate(OpState* x) noexcept {
        OpState* y = Traits::right(x);
        assert(y != nullptr);
        Traits::right(x) = Traits::left(y);
        if (Traits::left(y) != nullptr) {
            Traits::parent(Traits::left(y)) = x;
        }
        Traits::parent(y) = Traits::parent(x);
        if (Traits::parent(x) == nullptr) {
            root_ = y;
        } else if (x == Traits::left(Traits::parent(x))) {
            Traits::left(Traits::parent(x)) = y;
        } else {
            Traits::right(Traits::parent(x)) = y;
        }
        Traits::left(y) = x;
        Traits::parent(x) = y;
    }

    void right_rotate(OpState* x) noexcept {
        OpState* y = Traits::left(x);
        assert(y != nullptr);
        Traits::left(x) = Traits::right(y);
        if (Traits::right(y) != nullptr) {
            Traits::parent(Traits::right(y)) = x;
        }
        Traits::parent(y) = Traits::parent(x);
        if (Traits::parent(x) == nullptr) {
            root_ = y;
        } else if (x == Traits::right(Traits::parent(x))) {
            Traits::right(Traits::parent(x)) = y;
        } else {
            Traits::left(Traits::parent(x)) = y;
        }
        Traits::right(y) = x;
        Traits::parent(x) = y;
    }

    void transplant(OpState* u, OpState* v) noexcept {
        if (Traits::parent(u) == nullptr) {
            root_ = v;
        } else if (u == Traits::left(Traits::parent(u))) {
            Traits::left(Traits::parent(u)) = v;
        } else {
            Traits::right(Traits::parent(u)) = v;
        }
        if (v != nullptr) {
            Traits::parent(v) = Traits::parent(u);
        }
    }

    void insert_fixup(OpState* z) noexcept {
        while (Traits::parent(z) != nullptr && is_red(Traits::parent(z))) {
            OpState* parent = Traits::parent(z);
            OpState* grand = Traits::parent(parent);
            if (grand == nullptr) {
                break;
            }
            if (parent == Traits::left(grand)) {
                OpState* uncle = Traits::right(grand);
                if (is_red(uncle)) {
                    Traits::set_red(parent, false);
                    Traits::set_red(uncle, false);
                    Traits::set_red(grand, true);
                    z = grand;
                } else {
                    if (z == Traits::right(parent)) {
                        z = parent;
                        left_rotate(z);
                        parent = Traits::parent(z);
                        grand = Traits::parent(parent);
                    }
                    Traits::set_red(parent, false);
                    Traits::set_red(grand, true);
                    right_rotate(grand);
                }
            } else {
                OpState* uncle = Traits::left(grand);
                if (is_red(uncle)) {
                    Traits::set_red(parent, false);
                    Traits::set_red(uncle, false);
                    Traits::set_red(grand, true);
                    z = grand;
                } else {
                    if (z == Traits::left(parent)) {
                        z = parent;
                        right_rotate(z);
                        parent = Traits::parent(z);
                        grand = Traits::parent(parent);
                    }
                    Traits::set_red(parent, false);
                    Traits::set_red(grand, true);
                    left_rotate(grand);
                }
            }
        }
        if (root_ != nullptr) {
            Traits::set_red(root_, false);
        }
    }

    void erase_fixup(OpState* x, OpState* x_parent) noexcept {
        while (x != root_ && x_parent != nullptr && !is_red(x)) {
            if (x == Traits::left(x_parent)) {
                OpState* w = Traits::right(x_parent);
                if (is_red(w)) {
                    Traits::set_red(w, false);
                    Traits::set_red(x_parent, true);
                    left_rotate(x_parent);
                    w = Traits::right(x_parent);
                }
                if (w == nullptr) {
                    /* Treat null sibling as black sentinel and propagate up. */
                    x = x_parent;
                    x_parent = Traits::parent(x);
                    continue;
                }
                if (!is_red(Traits::left(w)) && !is_red(Traits::right(w))) {
                    Traits::set_red(w, true);
                    x = x_parent;
                    x_parent = Traits::parent(x);
                } else {
                    if (!is_red(Traits::right(w))) {
                        if (Traits::left(w) != nullptr) {
                            Traits::set_red(Traits::left(w), false);
                        }
                        Traits::set_red(w, true);
                        right_rotate(w);
                        w = Traits::right(x_parent);
                        if (w == nullptr) {
                            x = x_parent;
                            x_parent = Traits::parent(x);
                            continue;
                        }
                    }
                    Traits::set_red(w, is_red(x_parent));
                    Traits::set_red(x_parent, false);
                    if (Traits::right(w) != nullptr) {
                        Traits::set_red(Traits::right(w), false);
                    }
                    left_rotate(x_parent);
                    x = root_;
                    break;
                }
            } else {
                OpState* w = Traits::left(x_parent);
                if (is_red(w)) {
                    Traits::set_red(w, false);
                    Traits::set_red(x_parent, true);
                    right_rotate(x_parent);
                    w = Traits::left(x_parent);
                }
                if (w == nullptr) {
                    /* Treat null sibling as black sentinel and propagate up. */
                    x = x_parent;
                    x_parent = Traits::parent(x);
                    continue;
                }
                if (!is_red(Traits::right(w)) && !is_red(Traits::left(w))) {
                    Traits::set_red(w, true);
                    x = x_parent;
                    x_parent = Traits::parent(x);
                } else {
                    if (!is_red(Traits::left(w))) {
                        if (Traits::right(w) != nullptr) {
                            Traits::set_red(Traits::right(w), false);
                        }
                        Traits::set_red(w, true);
                        left_rotate(w);
                        w = Traits::left(x_parent);
                        if (w == nullptr) {
                            x = x_parent;
                            x_parent = Traits::parent(x);
                            continue;
                        }
                    }
                    Traits::set_red(w, is_red(x_parent));
                    Traits::set_red(x_parent, false);
                    if (Traits::left(w) != nullptr) {
                        Traits::set_red(Traits::left(w), false);
                    }
                    right_rotate(x_parent);
                    x = root_;
                    break;
                }
            }
        }
        if (x != nullptr) {
            Traits::set_red(x, false);
        }
    }

    void insert(OpState* z) noexcept {
        assert(z != nullptr);
        assert(Traits::parent(z) == nullptr && Traits::left(z) == nullptr &&
               Traits::right(z) == nullptr);
        OpState* y = nullptr;
        OpState* x = root_;
        while (x != nullptr) {
            y = x;
            if (less(z, x)) {
                x = Traits::left(x);
            } else {
                x = Traits::right(x);
            }
        }
        Traits::parent(z) = y;
        Traits::left(z) = nullptr;
        Traits::right(z) = nullptr;
        Traits::set_red(z, true);
        if (y == nullptr) {
            root_ = z;
            min_ = z;
        } else if (less(z, y)) {
            Traits::left(y) = z;
            if (min_ == nullptr || less(z, min_)) {
                min_ = z;
            }
        } else {
            Traits::right(y) = z;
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
        bool y_orig_red = is_red(y);
        OpState* x = nullptr;
        OpState* x_parent = nullptr;

        if (Traits::left(z) == nullptr) {
            x = Traits::right(z);
            x_parent = Traits::parent(z);
            transplant(z, Traits::right(z));
        } else if (Traits::right(z) == nullptr) {
            x = Traits::left(z);
            x_parent = Traits::parent(z);
            transplant(z, Traits::left(z));
        } else {
            y = tree_minimum(Traits::right(z));
            y_orig_red = is_red(y);
            x = Traits::right(y);
            if (Traits::parent(y) == z) {
                x_parent = y;
                if (x != nullptr) {
                    Traits::parent(x) = y;
                }
            } else {
                x_parent = Traits::parent(y);
                transplant(y, Traits::right(y));
                Traits::right(y) = Traits::right(z);
                Traits::parent(Traits::right(y)) = y;
            }
            transplant(z, y);
            Traits::left(y) = Traits::left(z);
            Traits::parent(Traits::left(y)) = y;
            Traits::set_red(y, is_red(z));
        }

        Traits::parent(z) = nullptr;
        Traits::left(z) = nullptr;
        Traits::right(z) = nullptr;
        Traits::set_red(z, false);
        if (count_ > 0u) {
            --count_;
        }

        if (!y_orig_red && root_ != nullptr) {
            erase_fixup(x, x_parent);
        }
    }

    OpState* min() const noexcept { return min_; }
    bool empty() const noexcept { return root_ == nullptr; }
    size_t count() const noexcept { return count_; }
};

using IntrusiveOpRbTree     = IntrusiveRbTree<LanePrioRbTraits>;
using DeadlineRbTree        = IntrusiveRbTree<DeadlineRbTraits>;
using UserTimerDeadlineTree = IntrusiveRbTree<UserTimerDeadlineRbTraits>;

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
        op->payload.lane.lane_prio_key = priority_key;
        op->payload.lane.lane_enq_seq = enq_seq;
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
