#ifndef SLUICE_CORE_GROUP_CORE_H
#define SLUICE_CORE_GROUP_CORE_H

#include "core/op_state.h"
#include "core/platform_thread.h"
#include "core/test_hooks.h"
#include "core/timer_heap.h"

#include <sluice/sluice_c.h>

#include <atomic>
#include <cassert>
#include <cstddef>
#include <cstdint>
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
    [[nodiscard]] bool finish_task() noexcept;

    /* Hooks for Gate/Lane/TimerHeap/EngineCore respecting GroupCore::mu_ -> Gate::mu_/Lane::mu_ */
    void lock_mutex() noexcept { mu_.lock(); }
    bool try_lock_mutex() noexcept { return mu_.try_lock(); }
    void unlock_mutex() noexcept { mu_.unlock(); }
    bool check_op_admission_locked(uint32_t ordinal, slc_err_t* out_err) noexcept;
    void link_pending_op_locked(OpState* op) noexcept;
    bool unlink_pending_op(OpState* op) noexcept;
    void on_op_delivered(CqNode*& pbn_head, CqNode*& pbn_tail) noexcept;
    void on_soft_timeout(OpState*& batch_head, OpState*& batch_tail) noexcept;
    void on_engine_closing(OpState*& batch_head, OpState*& batch_tail) noexcept;

    uint64_t cancel_watermark(std::memory_order order = std::memory_order_acquire) const noexcept {
        return cancel_watermark_.load(order);
    }
    slc_err_t cancel_reason_hint() const noexcept {
        const int32_t r = cancel_reason_.load(std::memory_order_acquire);
        return (r < 0) ? static_cast<slc_err_t>(r) : SLC_ERR_CANCELLED;
    }

    EngineCore* engine() const noexcept { return engine_; }

private:
    GroupCore(EngineCore* engine, slc_lane_class_t cls, uint64_t soft_deadline_ms) noexcept;
    ~GroupCore() noexcept = default;

    void check_deadline_at_locked(uint64_t now_ms) noexcept;
    void check_deadline_locked() noexcept;
    void publish_cancel_watermark_locked(uint32_t from_ordinal, slc_err_t reason) noexcept;
    void record_cancel_locked(uint32_t from_ordinal, slc_err_t reason) noexcept;
    void cancel_matching_ops_locked(uint32_t from_ordinal, slc_err_t reason,
                                    OpState*& batch_head, OpState*& batch_tail) noexcept;
    slc_err_t compute_min_error_locked() const noexcept;
    CqNode* take_notify_if_ready_locked(CompletionQueueCore** out_cq) noexcept;

    EngineCore* const      engine_;
    const slc_lane_class_t lane_cls_;
    const uint64_t         soft_deadline_ms_;
    const uint64_t         deadline_abs_ms_;
    uint64_t               timer_id_ = 0;
    /* Guarded strictly by EngineCore::timer_heap().mu_ (never accessed outside TimerHeap::mu_). */
    size_t                 timer_heap_idx_ = kInvalidTimerHeapIndex;

    mutable Mutex mu_;
    CondVar       drained_cv_;

    State    state_ = State::Open;
    uint64_t active_tickets_ = 0;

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

    /* Independent external termination reason (TIMEOUT > CANCELLED / ENGINE_CLOSING) */
    bool      has_term_reason_ = false;
    uint32_t  term_ord_ = UINT32_MAX;
    slc_err_t term_reason_ = SLC_OK;

    /* Lock-free suffix cancellation watermark published before Pass 1 scan so Gate/Lane
     * drain_fifo_locked() linearizes against group cancellation without locking GroupCore::mu_. */
    std::atomic<uint64_t> cancel_watermark_{UINT64_MAX};
    std::atomic<int32_t>  cancel_reason_{SLC_ERR_CANCELLED};

    /* Lock-free observation mirrors updated under mu_ */
    std::atomic<uint32_t> stat_state_{static_cast<uint32_t>(State::Open)};
    std::atomic<uint32_t> stat_cancel_active_{0};
    std::atomic<uint32_t> stat_cancel_from_ordinal_{UINT32_MAX};
    std::atomic<uint32_t> stat_has_task_err_{0};
    std::atomic<uint64_t> stat_active_tickets_{0};
    std::atomic<uint64_t> stat_pending_ops_{0};
    std::atomic<uint64_t> stat_submitted_tasks_{0};
    std::atomic<uint64_t> stat_completed_tasks_{0};
};

/*
 * Per-Gate/Lane generation-stamped open-addressing hash table for GroupCore cancellation
 * snapshots during drain_fifo_locked().
 * - Capacity is pre-reserved under mu_ during enqueue (never allocates inside drain_fifo_locked()
 *   or release()), ensuring cap >= 2 * distinct_groups (load factor <= 0.5).
 * - begin_drain_locked() advances drain_gen in O(1) so every drain_fifo_locked() takes at most
 *   one acquire snapshot per distinct GroupCore* regardless of group count (unbounded).
 */
struct GroupCancelSnapshotTable {
    struct Slot {
        uint64_t         gen = 0;
        const GroupCore* group = nullptr;
        uint64_t         watermark = UINT64_MAX;
        slc_err_t        reason = SLC_ERR_CANCELLED;
    };

    Slot*    slots = nullptr;
    size_t   cap = 0;
    uint64_t drain_gen = 0;
    OpState* overflow_head = nullptr;

    struct DrainScope {
        GroupCancelSnapshotTable& table;
        uint64_t                  gen;

        explicit DrainScope(GroupCancelSnapshotTable& t) noexcept
            : table(t), gen(t.begin_drain_locked()) {}
        ~DrainScope() noexcept { table.end_drain_locked(); }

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
        assert(overflow_head == nullptr);
        if (++drain_gen == 0u) {
            for (size_t i = 0; i < cap; ++i) {
                slots[i].gen = 0u;
            }
            drain_gen = 1u;
        }
        return drain_gen;
    }

    void end_drain_locked() noexcept {
        OpState* cur = overflow_head;
        overflow_head = nullptr;
        while (cur != nullptr) {
            OpState* next = cur->payload.lane.mode.token.snap_next;
            cur->payload.lane.mode.token.snap_next = nullptr;
            cur = next;
        }
    }

    bool is_op_cancelled_locked(uint64_t cur_gen, OpState* op,
                                slc_err_t* out_reason,
                                bool allow_token_overflow = false) noexcept {
        if (op->group == nullptr) {
            return false;
        }
        uint64_t wm = UINT64_MAX;
        slc_err_t reason = SLC_ERR_CANCELLED;
        bool resolved = false;
        if (cap > 0u) {
            const size_t mask = cap - 1u;
            const uintptr_t addr = reinterpret_cast<uintptr_t>(op->group);
            size_t idx = static_cast<size_t>(((addr >> 4) * 11400714819323198485ULL)) & mask;
            for (size_t probe = 0; probe < cap; ++probe) {
                Slot& s = slots[idx];
                if (s.gen != cur_gen) {
                    wm = op->group->cancel_watermark();
                    reason = op->group->cancel_reason_hint();
                    s.gen = cur_gen;
                    s.group = op->group;
                    s.watermark = wm;
                    s.reason = reason;
                    resolved = true;
                    break;
                }
                if (s.group == op->group) {
                    wm = s.watermark;
                    reason = s.reason;
                    resolved = true;
                    break;
                }
                idx = (idx + 1u) & mask;
            }
        }
        if (!resolved && allow_token_overflow) {
            assert((op->op_flags & OpState::kFlagLanePermitToken) != 0u);
            for (OpState* cur = overflow_head; cur != nullptr;
                 cur = cur->payload.lane.mode.token.snap_next) {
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
                wm = op->group->cancel_watermark();
                reason = op->group->cancel_reason_hint();
                op->payload.lane.mode.token.snap_watermark = wm;
                op->payload.lane.rc_or_snap.snap_cancel_reason = static_cast<int32_t>(reason);
                op->payload.lane.mode.token.snap_next = overflow_head;
                overflow_head = op;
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
            wm = op->group->cancel_watermark();
            reason = op->group->cancel_reason_hint();
        }
        if (static_cast<uint64_t>(op->ordinal) >= wm) {
            if (out_reason != nullptr) {
                *out_reason = reason;
            }
            return true;
        }
        return false;
    }
};

} // namespace core
} // namespace sluice

#endif // SLUICE_CORE_GROUP_CORE_H
