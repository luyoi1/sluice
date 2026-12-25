#ifndef SLUICE_CORE_GROUP_CORE_H
#define SLUICE_CORE_GROUP_CORE_H

#include "core/cacheline.h"
#include "core/op_state.h"
#include "core/platform_thread.h"
#include "core/test_hooks.h"
#include "core/timer_heap.h"

#include <sluice/sluice_c.h>

#include <atomic>
#include <cassert>
#include <cstddef>
#include <cstdint>
#include <cstring>
#include <new>

#if defined(SLUICE_ENABLE_TEST_HOOKS)
SLUICE_DECLARE_TEST_HOOK(void, sluice_test_on_cancel_snap_overflow, (uint64_t drain_gen, bool is_reuse_hit))
#endif

namespace sluice {
namespace core {

class ByteGateCore;
class CompletionQueueCore;
class EngineCore;

class GroupCore {
public:
    enum class State : uint8_t {
        Open = 0,
        Sealed = 1,
        Drained = 2,
    };

    static slc_err_t create(EngineCore* engine, slc_lane_class_t cls,
                            uint64_t soft_deadline_ms, GroupCore** out) noexcept;

    slc_err_t submit(uint32_t ordinal, slc_priority_t prio,
                     slc_gate_t release_gate_or_null, slc_lease_token_t lease_to_release,
                     slc_work_fn_t fn, void* task_ctx, void (*destroy_ctx)(void*)) noexcept;

    slc_err_t submit_node(slc_task_node_t* raw_node, uint32_t ordinal, slc_priority_t prio,
                          ByteGateCore* release_gate_or_null, slc_lease_token_t lease_to_release,
                          slc_work_fn_t fn, void* task_ctx, void (*destroy_ctx)(void*)) noexcept;

    slc_err_t seal() noexcept;
    slc_err_t wait_sync(slc_caller_poll_fn_t poll_or_null, void* poll_ctx) noexcept;
    slc_err_t request_cancel(uint32_t from_ordinal, slc_err_t reason) noexcept;
    slc_err_t report_error(uint32_t failing_ordinal, slc_err_t err) noexcept;
    slc_err_t min_error(uint32_t* out_ord, slc_err_t* out_err) const noexcept;
    slc_err_t notify_on_drained(CompletionQueueCore* cq, slc_cq_node_t* raw_node,
                                void* user_ctx, uint64_t user_tag) noexcept;
    slc_err_t get_stats(slc_group_stats_t& out) const noexcept;
    slc_err_t destroy() noexcept;

    bool try_begin_task(uint32_t ordinal) noexcept;
    [[nodiscard]] bool finish_task(bool was_executed) noexcept;

    /* Hooks for Gate/Lane/TimerHeap/EngineCore respecting GroupCore::mu_ -> Gate::mu_/Lane::mu_ */
    void lock_mutex() noexcept { mu_.lock(); }
    bool try_lock_mutex() noexcept { return mu_.try_lock(); }
    void unlock_mutex() noexcept { mu_.unlock(); }
    bool check_op_admission_locked(uint32_t ordinal, slc_err_t* out_err) noexcept;
    void link_pending_op_locked(OpState* op) noexcept;
    bool unlink_pending_op(OpState* op) noexcept;
    void on_op_delivered(CqNode*& pbn_head, CqNode*& pbn_tail) noexcept;
    void on_soft_timeout(OpState*& batch_head, OpState*& batch_tail) noexcept;
    void on_engine_closing(OpState*& batch_head, OpState*& batch_tail,
                           uint64_t close_cause_id = 0u) noexcept;

    uint32_t obj_id() const noexcept { return obj_id_; }

    /* Lock-free cancel diagnostic metadata written in GroupCore::mu_ inside the cancel_seq_
     * seqlock bracket BEFORE cancel_snapshot_ release-store; prefer load_cancel_snapshot_with_diag()
     * for paired snapshots. */
    void load_cancel_diag_meta(uint64_t& out_cause_id, uint8_t& out_cancel_src) const noexcept {
        const uint64_t meta = cancel_diag_meta_.load(std::memory_order_acquire);
        out_cause_id = meta >> 8;
        out_cancel_src = static_cast<uint8_t>(meta & 0xFFu);
    }

    /* D-M7: Single 64-bit atomic (watermark, reason) snapshot — tear-free, impossible to mix
     * watermark from one cancel with reason from another. Packed value 0 == not cancelled. */
    void load_cancel_snapshot(uint64_t& out_wm, slc_err_t& out_reason,
                              std::memory_order order = std::memory_order_acquire) const noexcept {
        const uint64_t packed = cancel_snapshot_.load(order);
        unpack_cancel_snapshot(packed, out_wm, out_reason);
    }

    /* Paired lock-free snapshot of (watermark, reason, cause_id, cancel_src) using cancel_seq_
     * seqlock so lazy Gate/Lane cancellers never mix status from cancel #1 with diag meta from #2. */
    void load_cancel_snapshot_with_diag(uint64_t& out_wm, slc_err_t& out_reason,
                                        uint64_t& out_cause_id,
                                        uint8_t& out_cancel_src) const noexcept {
        uint64_t packed = 0u;
        uint64_t meta = 0u;
        for (;;) {
            const uint64_t s1 = cancel_seq_.load(std::memory_order_acquire);
            if ((s1 & 1u) != 0u) {
                platform_yield();
                continue;
            }
            packed = cancel_snapshot_.load(std::memory_order_acquire);
            meta = cancel_diag_meta_.load(std::memory_order_acquire);
            const uint64_t s2 = cancel_seq_.load(std::memory_order_relaxed);
            if (s1 == s2) {
                break;
            }
        }
        unpack_cancel_snapshot(packed, out_wm, out_reason);
        if (packed == 0u) {
            out_cause_id = 0u;
            out_cancel_src = SLC_CANCEL_SRC_NONE;
            return;
        }
        out_cause_id = meta >> 8;
        out_cancel_src = static_cast<uint8_t>(meta & 0xFFu);
    }

    EngineCore* engine() const noexcept { return engine_; }

private:
    GroupCore(EngineCore* engine, uint32_t obj_id, slc_lane_class_t cls, uint64_t soft_deadline_ms) noexcept;
    ~GroupCore() noexcept = default;

    void check_deadline_at_locked(uint64_t now_ms) noexcept;
    void check_deadline_locked() noexcept;
    void publish_cancel_watermark_locked(uint32_t from_ordinal, slc_err_t reason,
                                         uint64_t cause_id = 0u,
                                         uint8_t cancel_src = SLC_CANCEL_SRC_NONE) noexcept;
    void record_cancel_locked(uint32_t from_ordinal, slc_err_t reason,
                              uint64_t cause_id = 0u,
                              uint8_t cancel_src = SLC_CANCEL_SRC_NONE) noexcept;
    void cancel_matching_ops_locked(uint32_t from_ordinal, slc_err_t reason,
                                    OpState*& batch_head, OpState*& batch_tail,
                                    uint64_t cause_id = 0u,
                                    uint8_t cancel_src = SLC_CANCEL_SRC_NONE) noexcept;
    slc_err_t compute_min_error_locked() const noexcept;
    CqNode* take_notify_if_ready_locked(CompletionQueueCore** out_cq) noexcept;

    static void unpack_cancel_snapshot(uint64_t packed,
                                       uint64_t& out_wm, slc_err_t& out_reason) noexcept {
        if (packed == 0u) {
            out_wm = UINT64_MAX;
            out_reason = SLC_ERR_CANCELLED;
            return;
        }
        const uint32_t lo = static_cast<uint32_t>(packed & UINT64_C(0xFFFFFFFF));
        slc_err_t r = SLC_ERR_CANCELLED;
        std::memcpy(&r, &lo, sizeof(r));
        out_wm = static_cast<uint64_t>(packed >> 32);
        out_reason = (r < 0) ? r : SLC_ERR_CANCELLED;
    }

    /* Zone 0: Read-only config + hot-read / rare-write lock-free cancel_snapshot_ */
    EngineCore* const      engine_;
    const uint32_t         obj_id_;
    const slc_lane_class_t lane_cls_;
    const uint64_t         soft_deadline_ms_;
    const uint64_t         deadline_abs_ms_;
    /* Lock-free packed (watermark, reason) snapshot published before Pass 1 scan so Gate/Lane
     * drain_fifo_locked() linearizes against group cancellation without locking GroupCore::mu_.
     * 0 = uncancelled; non-zero = [63:32]=uint32_t(watermark), [31:0]=uint32_t(slc_err_t reason < 0). */
    std::atomic<uint64_t>  cancel_snapshot_{0u};
    /* Written strictly under GroupCore::mu_ inside the cancel_seq_ seqlock bracket.
     * Layout: [63:8]=low 56 bits of cause_id, [7:0]=SLC_CANCEL_SRC_*. */
    std::atomic<uint64_t>  cancel_diag_meta_{0u};
    /* Even = consistent (cancel_snapshot_, cancel_diag_meta_); odd = writer updating under mu_. */
    std::atomic<uint64_t>  cancel_seq_{0u};

    /* Zone 1: mu_-protected lifecycle, pending ops list, and cancellation/error state */
    alignas(kCacheLineBytes) mutable Mutex mu_;
    CondVar       drained_cv_;

    State    state_ = State::Open;

    /* Intrusive list of pending Gate/Lane OpState waiters linked to this GroupCore */
    OpState* pending_ops_head_ = nullptr;
    OpState* pending_ops_tail_ = nullptr;
    uint64_t pending_list_ops_ = 0;
    uint64_t undelivered_group_ops_ = 0;

    /* Single-slot non-blocking GROUP_DRAINED CQ notification */
    CompletionQueueCore* notify_cq_ = nullptr;
    CqNode*              notify_node_ = nullptr;
    void*                notify_ctx_ = nullptr;
    uint64_t             notify_tag_ = 0;

    /* Suffix pruning watermark: tasks/ops with ordinal >= cancel_from_ordinal_ are cancelled */
    bool     cancel_active_ = false;
    uint32_t cancel_from_ordinal_ = UINT32_MAX;

    /* Task failure tracking (MinOrdinalError; never polluted by SLC_ERR_CANCELLED) */
    bool      has_task_err_ = false;
    uint32_t  min_err_ord_ = UINT32_MAX;
    slc_err_t min_err_ = SLC_OK;
    uint32_t  first_err_ord_ = 0u;
    slc_err_t first_err_ = SLC_OK;

    /* Independent external termination reason (TIMEOUT > CANCELLED / ENGINE_CLOSING).
     * term_ord_ preserves F-08 min-external-cancel ordinal semantics for min_error();
     * stat_term_ord_ tracks the from_ordinal of the winning term_reason_ for SLUICE_1.5 stats. */
    bool      has_term_reason_ = false;
    uint32_t  term_ord_ = UINT32_MAX;
    uint32_t  stat_term_ord_ = UINT32_MAX;
    slc_err_t term_reason_ = SLC_OK;
    uint64_t  timer_id_ = 0;

    /* Zone 2: Cross-lock metadata (TimerHeap::mu_ only) */
    /* Guarded strictly by EngineCore::timer_heap().mu_ (never accessed outside TimerHeap::mu_). */
    alignas(kCacheLineBytes) size_t timer_heap_idx_ = kInvalidTimerHeapIndex;

    /* Zone 3: Lock-free observation mirrors & lock-free Open-state ticket_state_ */
    static constexpr uint64_t kGroupDrainedBit = uint64_t{1} << 63;
    static constexpr uint64_t kGroupSealedBit  = uint64_t{1} << 62;
    static constexpr uint64_t kGroupTicketMask = (uint64_t{1} << 62) - 1u;

    alignas(kCacheLineBytes) std::atomic<uint32_t> stat_state_{static_cast<uint32_t>(State::Open)};
    std::atomic<uint32_t> stat_cancel_active_{0};
    std::atomic<uint32_t> stat_cancel_from_ordinal_{UINT32_MAX};
    std::atomic<uint32_t> stat_has_task_err_{0};
    /* Single 64-bit lock-free state word: [63]=Drained, [62]=Sealed, [61:0]=active_tickets */
    std::atomic<uint64_t> ticket_state_{0u};
    std::atomic<uint64_t> stat_pending_ops_{0};
    std::atomic<uint64_t> stat_submitted_tasks_{0};
    std::atomic<uint64_t> stat_completed_tasks_{0};
    /* SLUICE_1.5 lock-free mirrors: each (err, ord) packed into one atomic<uint64_t> */
    std::atomic<uint64_t> stat_reported_error_count_{0u};
    std::atomic<uint64_t> stat_skipped_cancelled_tasks_{0u};
    std::atomic<uint64_t> stat_min_err_pair_{0u};   /* [63:32]=ord, [31:0]=uint32_t(err) */
    std::atomic<uint64_t> stat_first_err_pair_{0u}; /* [63:32]=ord, [31:0]=uint32_t(err) */
    std::atomic<uint64_t> stat_term_pair_{0u};      /* [63:32]=ord, [31:0]=uint32_t(err) */
};

/*
 * Per-Gate/Lane generation-stamped open-addressing hash table for GroupCore cancellation
 * snapshots during drain_fifo_locked().
 * - Capacity is pre-reserved under mu_ during enqueue (never allocates inside drain_fifo_locked()
 *   or release()), ensuring cap >= 2 * distinct_groups (load factor <= 0.5).
 * - begin_drain_locked() advances drain_gen in O(1) so every drain_fifo_locked() takes at most
 *   one acquire snapshot per distinct GroupCore* regardless of group count (unbounded).
 */
enum class OverflowSlotKind : uint8_t {
    None = 0,
    Gate = 1,
    TokenLane = 2,
};

struct GroupCancelSnapshotTable {
    struct Slot {
        uint64_t         gen = 0;
        const GroupCore* group = nullptr;
        uint64_t         watermark = UINT64_MAX;
        slc_err_t        reason = SLC_ERR_CANCELLED;
        uint64_t         cause_id = 0u;
        uint8_t          cancel_src = SLC_CANCEL_SRC_NONE;
    };

    Slot*    slots = nullptr;
    size_t   cap = 0;
    uint64_t drain_gen = 0;
    OpState* overflow_head = nullptr;
#if !defined(NDEBUG)
    bool     drain_active = false;
#endif

    struct DrainScope {
        GroupCancelSnapshotTable& table;
        OverflowSlotKind          overflow_kind;
        uint64_t                  gen;

        DrainScope(GroupCancelSnapshotTable& t, OverflowSlotKind kind) noexcept
            : table(t), overflow_kind(kind), gen(t.begin_drain_locked()) {}
        ~DrainScope() noexcept { table.end_drain_locked(overflow_kind); }

        DrainScope(const DrainScope&) = delete;
        DrainScope& operator=(const DrainScope&) = delete;
    };

    GroupCancelSnapshotTable() noexcept = default;
    ~GroupCancelSnapshotTable() noexcept {
        delete[] slots;
        slots = nullptr;
        cap = 0;
    }

    GroupCancelSnapshotTable(const GroupCancelSnapshotTable&) = delete;
    GroupCancelSnapshotTable& operator=(const GroupCancelSnapshotTable&) = delete;

    bool ensure_capacity_for_locked(size_t min_distinct_groups) noexcept {
        if (min_distinct_groups <= (cap / 2u)) {
            return true;
        }
        size_t new_cap = (cap == 0u) ? 64u : cap;
        while ((new_cap / 2u) < min_distinct_groups) {
            if (new_cap > (SIZE_MAX / 2u)) {
                return false;
            }
            new_cap *= 2u;
        }
        Slot* next = new (std::nothrow) Slot[new_cap];
        if (next == nullptr) {
            return false;
        }
        delete[] slots;
        slots = next;
        cap = new_cap;
        drain_gen = 0u;
        return true;
    }

    uint64_t begin_drain_locked() noexcept {
#if !defined(NDEBUG)
        assert(!drain_active);
        drain_active = true;
#endif
        assert(overflow_head == nullptr);
        if (++drain_gen == 0u) {
            for (size_t i = 0; i < cap; ++i) {
                slots[i].gen = 0u;
            }
            drain_gen = 1u;
        }
        return drain_gen;
    }

    void end_drain_locked(OverflowSlotKind overflow_kind) noexcept {
#if !defined(NDEBUG)
        assert(drain_active);
        drain_active = false;
#endif
        OpState* cur = overflow_head;
        overflow_head = nullptr;
        if (cur == nullptr) {
            return;
        }
        assert(overflow_kind == OverflowSlotKind::Gate ||
               overflow_kind == OverflowSlotKind::TokenLane);
        if (overflow_kind == OverflowSlotKind::Gate) {
            while (cur != nullptr) {
                assert(cur->owner_kind == OpOwnerKind::ByteGate);
                OpState* next = cur->payload.gate.snap_next;
                cur->payload.gate.snap_next = nullptr;
                cur->payload.gate.snap_watermark = 0u;
                cur->payload.gate.snap_cancel_reason = 0;
                cur = next;
            }
        } else if (overflow_kind == OverflowSlotKind::TokenLane) {
            while (cur != nullptr) {
                assert(cur->owner_kind == OpOwnerKind::ResourceLane);
                assert((cur->op_flags & OpState::kFlagLanePermitToken) != 0u);
                OpState* next = cur->payload.lane.mode.token.snap_next;
                cur->payload.lane.mode.token.snap_next = nullptr;
                cur->payload.lane.mode.token.snap_watermark = 0u;
                cur->payload.lane.rc_or_snap.snap_cancel_reason = 0;
                cur = next;
            }
        }
    }

    bool is_op_cancelled_locked(uint64_t cur_gen, OpState* op,
                                slc_err_t* out_reason,
                                OverflowSlotKind overflow_kind,
                                uint64_t* out_cause_id = nullptr,
                                uint8_t* out_cancel_src = nullptr) noexcept {
#if !defined(NDEBUG)
        assert(drain_active);
#endif
        if (op->group == nullptr) {
            return false;
        }
        uint64_t wm = UINT64_MAX;
        slc_err_t reason = SLC_ERR_CANCELLED;
        uint64_t cause_id = 0u;
        uint8_t cancel_src = SLC_CANCEL_SRC_NONE;
        bool has_diag = false;
        bool resolved = false;
        if (cap > 0u) {
            const size_t mask = cap - 1u;
            uint64_t h = static_cast<uint64_t>(reinterpret_cast<uintptr_t>(op->group));
            h ^= (h >> 33);
            h *= 0xff51afd7ed558ccdULL;
            h ^= (h >> 33);
            size_t idx = static_cast<size_t>(h) & mask;
            for (size_t probe = 0; probe < cap; ++probe) {
                Slot& s = slots[idx];
                if (s.gen != cur_gen) {
                    op->group->load_cancel_snapshot_with_diag(wm, reason, cause_id, cancel_src);
                    s.gen = cur_gen;
                    s.group = op->group;
                    s.watermark = wm;
                    s.reason = reason;
                    s.cause_id = cause_id;
                    s.cancel_src = cancel_src;
                    has_diag = true;
                    resolved = true;
                    break;
                }
                if (s.group == op->group) {
                    wm = s.watermark;
                    reason = s.reason;
                    cause_id = s.cause_id;
                    cancel_src = s.cancel_src;
                    has_diag = true;
                    resolved = true;
                    break;
                }
                idx = (idx + 1u) & mask;
            }
        }
        if (!resolved && overflow_kind == OverflowSlotKind::Gate) {
            assert(op->owner_kind == OpOwnerKind::ByteGate);
            for (OpState* cur = overflow_head; cur != nullptr;
                 cur = cur->payload.gate.snap_next) {
                assert(cur->owner_kind == OpOwnerKind::ByteGate);
                if (cur->group == op->group) {
                    wm = cur->payload.gate.snap_watermark;
                    reason = static_cast<slc_err_t>(cur->payload.gate.snap_cancel_reason);
                    resolved = true;
#if defined(SLUICE_ENABLE_TEST_HOOKS)
                    if (auto fn = SLUICE_GET_TEST_HOOK(sluice_test_on_cancel_snap_overflow);
                        fn != nullptr) {
                        fn(cur_gen, true);
                    }
#endif
                    break;
                }
            }
            if (!resolved) {
                assert(op->payload.gate.snap_next == nullptr);
                op->group->load_cancel_snapshot_with_diag(wm, reason, cause_id, cancel_src);
                op->payload.gate.snap_watermark = wm;
                op->payload.gate.snap_cancel_reason = static_cast<int32_t>(reason);
                op->payload.gate.snap_next = overflow_head;
                overflow_head = op;
                has_diag = true;
                resolved = true;
#if defined(SLUICE_ENABLE_TEST_HOOKS)
                if (auto fn = SLUICE_GET_TEST_HOOK(sluice_test_on_cancel_snap_overflow);
                    fn != nullptr) {
                    fn(cur_gen, false);
                }
#endif
            }
        } else if (!resolved && overflow_kind == OverflowSlotKind::TokenLane) {
            assert(op->owner_kind == OpOwnerKind::ResourceLane);
            assert((op->op_flags & OpState::kFlagLanePermitToken) != 0u);
            for (OpState* cur = overflow_head; cur != nullptr;
                 cur = cur->payload.lane.mode.token.snap_next) {
                assert(cur->owner_kind == OpOwnerKind::ResourceLane);
                assert((cur->op_flags & OpState::kFlagLanePermitToken) != 0u);
                if (cur->group == op->group) {
                    wm = cur->payload.lane.mode.token.snap_watermark;
                    reason = static_cast<slc_err_t>(cur->payload.lane.rc_or_snap.snap_cancel_reason);
                    resolved = true;
#if defined(SLUICE_ENABLE_TEST_HOOKS)
                    if (auto fn = SLUICE_GET_TEST_HOOK(sluice_test_on_cancel_snap_overflow);
                        fn != nullptr) {
                        fn(cur_gen, true);
                    }
#endif
                    break;
                }
            }
            if (!resolved) {
                assert(op->payload.lane.mode.token.snap_next == nullptr);
                op->group->load_cancel_snapshot_with_diag(wm, reason, cause_id, cancel_src);
                op->payload.lane.mode.token.snap_watermark = wm;
                op->payload.lane.rc_or_snap.snap_cancel_reason = static_cast<int32_t>(reason);
                op->payload.lane.mode.token.snap_next = overflow_head;
                overflow_head = op;
                has_diag = true;
                resolved = true;
#if defined(SLUICE_ENABLE_TEST_HOOKS)
                if (auto fn = SLUICE_GET_TEST_HOOK(sluice_test_on_cancel_snap_overflow);
                    fn != nullptr) {
                    fn(cur_gen, false);
                }
#endif
            }
        }
        if (!resolved) {
            op->group->load_cancel_snapshot_with_diag(wm, reason, cause_id, cancel_src);
            has_diag = true;
        }
        if (static_cast<uint64_t>(op->ordinal) >= wm) {
            if (out_reason != nullptr) {
                *out_reason = reason;
            }
            if (out_cause_id != nullptr || out_cancel_src != nullptr) {
                if (!has_diag) {
                    op->group->load_cancel_diag_meta(cause_id, cancel_src);
                }
                if (out_cause_id != nullptr) {
                    *out_cause_id = cause_id;
                }
                if (out_cancel_src != nullptr) {
                    *out_cancel_src = cancel_src;
                }
            }
            return true;
        }
        return false;
    }
};

} // namespace core
} // namespace sluice

#endif // SLUICE_CORE_GROUP_CORE_H
