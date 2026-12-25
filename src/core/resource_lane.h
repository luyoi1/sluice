#ifndef SLUICE_CORE_RESOURCE_LANE_H
#define SLUICE_CORE_RESOURCE_LANE_H

#include "core/cacheline.h"
#include "core/group_core.h"
#include "core/latency_hist.h"
#include "core/op_state.h"
#include "core/platform_thread.h"
#include "core/timer_heap.h"

#include <sluice/sluice_c.h>

#include <atomic>
#include <cstddef>
#include <cstdint>

namespace sluice {
namespace core {

class BlockedWorkerScope;
class EngineCore;
class GroupCore;

class ResourceLaneCore {
public:
    static slc_err_t create(EngineCore* engine, uint32_t capacity_k, uint32_t fast_reserve_k,
                            const slc_lane_ops_t* ops, ResourceLaneCore** out) noexcept;

    static slc_err_t create_ex(EngineCore* engine, const slc_lane_options_t* opts,
                               ResourceLaneCore** out) noexcept;

    slc_err_t run_sync(GroupCore* grp, uint32_t ordinal, slc_lane_class_t cls,
                       uint64_t priority_key, slc_lane_leaf_fn_t leaf_fn, void* leaf_ctx,
                       slc_err_t* out_leaf_rc) noexcept;

    slc_err_t run_async(GroupCore* grp, uint32_t ordinal, slc_lane_class_t cls,
                        uint64_t priority_key, slc_op_storage_t* storage,
                        slc_lane_leaf_fn_t leaf_fn, void* leaf_ctx,
                        slc_lane_done_fn_t done_cb, void* done_ctx,
                        slc_err_t* out_leaf_rc_if_ok, slc_op_t* out_op) noexcept;

    slc_err_t run_async_ex(GroupCore* grp, uint32_t ordinal, slc_lane_class_t cls,
                           const slc_op_attrs_t* attrs_or_null, slc_op_storage_t* storage,
                           slc_lane_leaf_fn_t leaf_fn, void* leaf_ctx,
                           slc_lane_done_fn_t done_cb_or_null, void* done_or_cq_ctx,
                           slc_err_t* out_leaf_rc_if_ok, slc_op_t* out_op) noexcept;

    slc_err_t try_acquire_permit(GroupCore* grp, uint32_t ordinal, slc_lane_class_t cls,
                                 slc_lane_permit_t* out_permit) noexcept;

    slc_err_t acquire_permit_async(GroupCore* grp, uint32_t ordinal, slc_lane_class_t cls,
                                   const slc_op_attrs_t* attrs, slc_op_storage_t* storage,
                                   void* cq_ctx, slc_lane_permit_t* out_permit_if_ok,
                                   slc_op_t* out_op) noexcept;

    slc_err_t release_permit(slc_permit_token_t token) noexcept;
    slc_err_t release_permit_batch(const slc_permit_token_t* tokens, size_t count,
                                   size_t* out_released) noexcept;
    slc_err_t set_limit(uint32_t new_active_limit, uint32_t new_fast_reserve_k) noexcept;

    slc_err_t destroy() noexcept;

    bool cancel_op_from_api(OpState* op) noexcept;
    bool cancel_op_from_group(OpState* op, slc_err_t reason,
                              OpState*& batch_head, OpState*& batch_tail,
                              uint64_t cause_id = 0u,
                              uint8_t cancel_src = SLC_CANCEL_SRC_NONE) noexcept;
    void drain_after_group_cancel(OpState*& batch_head, OpState*& batch_tail,
                                  uint64_t cause_id = 0u) noexcept;
    void on_deadline_timer(OpState*& batch_head, OpState*& batch_tail) noexcept;
    void on_engine_closing(OpState*& batch_head, OpState*& batch_tail,
                           uint64_t close_cause_id = 0u) noexcept;

    void release_permit_and_append_batch(uint32_t permit_id,
                                         OpState*& batch_head,
                                         OpState*& batch_tail) noexcept;
    [[nodiscard]] bool release_permit_and_dispatch(uint32_t permit_id) noexcept;
    static void complete_sync_handoff(void* waiter_ctx, uint32_t permit_id, void* permit_ctx,
                                      uint64_t trace_ticket_id = 0u) noexcept;

    void record_exec_latency_ns(uint32_t permit_id, uint64_t start_ns, uint64_t end_ns) noexcept {
        if (exec_hist_shards_ != nullptr) {
            if (capacity_k_ <= exec_hist_shard_count_) {
                exec_hist_shards_[permit_id].hist.record_ns_diff_locked(start_ns, end_ns);
            } else {
                exec_hist_shards_[permit_id & (exec_hist_shard_count_ - 1u)].hist.record_ns_diff(
                    start_ns, end_ns);
            }
        } else if (!token_mode_ && capacity_k_ == 1u) {
            exec_hist_.record_ns_diff_locked(start_ns, end_ns);
        } else {
            exec_hist_.record_ns_diff(start_ns, end_ns);
        }
    }

    void on_op_retired() noexcept {
        pending_ops_.fetch_sub(1, std::memory_order_acq_rel);
    }

    slc_err_t get_stats(slc_lane_stats_t& out) const noexcept;
    slc_err_t get_latency(slc_latency_hist_t* out_wait, slc_latency_hist_t* out_exec) const noexcept;
    uint32_t obj_id() const noexcept { return obj_id_; }
    EngineCore* engine() const noexcept { return engine_; }

private:
    struct PermitSlot {
        void*    ctx = nullptr;
        uint64_t acquire_ts_ns = 0u;
        uint32_t gen = 1u;
        uint32_t next_free = UINT32_MAX;
        bool     active = false;
        bool     is_slow = false;
    };

    ResourceLaneCore(EngineCore* engine, uint32_t obj_id, const slc_lane_options_t& opts,
                     bool has_ops, const slc_lane_ops_t& ops, uint32_t lane_tag) noexcept;
    ~ResourceLaneCore() noexcept;

    slc_err_t run_async_impl(GroupCore* grp, uint32_t ordinal, slc_lane_class_t cls,
                             const slc_op_attrs_t* attrs_or_null, uint64_t default_prio_key,
                             slc_op_storage_t* storage,
                             slc_lane_leaf_fn_t leaf_fn, void* leaf_ctx,
                             slc_lane_done_fn_t done_cb_or_null, void* done_or_cq_ctx,
                             bool sync_handoff,
                             slc_err_t* out_leaf_rc_if_ok, slc_op_t* out_op,
                             BlockedWorkerScope* sync_block_scope = nullptr) noexcept;

    bool can_grant_fast_locked() const noexcept;
    bool can_grant_slow_locked() const noexcept;
    bool slow_quota_saturated_locked() const noexcept;
    bool can_grant_fast_path_locked(slc_lane_class_t cls) const noexcept;
    void advance_fast_path_skips_locked(slc_lane_class_t cls) noexcept;
    slc_lane_permit_t snapshot_fast_grant_locked(slc_lane_class_t cls) noexcept;
    void commit_queued_op_locked(slc_op_storage_t* storage, GroupCore* grp, uint32_t ordinal,
                                 slc_lane_class_t cls, const slc_op_attrs_t& local_attrs,
                                 CompletionQueueCore* cq, void* cb_or_cq_ctx,
                                 bool is_token_mode, bool sync_handoff,
                                 slc_lane_leaf_fn_t leaf_fn, void* leaf_ctx,
                                 slc_lane_done_fn_t done_cb_or_null,
                                 slc_op_t* out_op) noexcept;
    uint32_t alloc_permit_locked(slc_lane_class_t cls, uint64_t now_ns = 0u) noexcept;
    void free_permit_locked(uint32_t permit_id) noexcept;
    void grant_queued_op_locked(OpState* op, OpState*& batch_head, OpState*& batch_tail,
                                uint8_t wake_reason, uint64_t wake_cause_id = 0u) noexcept;
    void drain_fifo_locked(OpState*& batch_head, OpState*& batch_tail,
                           bool has_now_snapshot = false, uint64_t now_snapshot_ms = 0u,
                           uint8_t wake_reason = SLC_WAKE_REASON_LANE_RELEASE,
                           uint64_t wake_cause_id = 0u) noexcept;
    void drain_fifo_with_gen_locked(uint64_t drain_gen,
                                    OpState*& batch_head, OpState*& batch_tail,
                                    bool has_now_snapshot = false,
                                    uint64_t now_snapshot_ms = 0u,
                                    uint8_t wake_reason = SLC_WAKE_REASON_LANE_RELEASE,
                                    uint64_t wake_cause_id = 0u) noexcept;
    void cancel_queued_op_locked(OpState* op, slc_err_t reason,
                                 OpState*& batch_head, OpState*& batch_tail,
                                 bool is_deadline_expire = false,
                                 uint64_t cause_id = 0u,
                                 uint8_t cancel_src = SLC_CANCEL_SRC_NONE) noexcept;

    static constexpr uint32_t kMaxFastSkips = 4u;
    static constexpr uint32_t kMaxSlowSkips = 4u;

    /* Zone 0: Read-only / rare-write (set_limit) configuration + immutable shard pointer */
    EngineCore* const     engine_;
    const uint32_t        obj_id_;
    const uint32_t        capacity_k_;
    const uint32_t        lane_tag_;
    const bool            token_mode_;
    const bool            track_latency_;
    const bool            has_ops_;
    const uint32_t        deadline_mode_;
    const uint32_t        max_waiters_total_;
    const uint32_t        max_waiters_slow_;
    std::atomic<uint64_t> stat_limit_pair_{0u}; /* [63:32]=fast_reserve_k, [31:0]=active_limit_k */
    ExecHistShard*        exec_hist_shards_ = nullptr;
    uint32_t              exec_hist_shard_count_ = 0u;
    const slc_lane_ops_t  ops_;

    /* Zone 1: mu_-protected hot fast-path state */
    alignas(kCacheLineBytes) mutable Mutex mu_;
    uint32_t    active_limit_k_;  /* Guarded by mu_ (updated by set_limit) */
    uint32_t    fast_reserve_k_;  /* Guarded by mu_ (updated by set_limit) */
    uint32_t    active_permits_ = 0;
    uint32_t    active_slow_permits_ = 0;
    uint32_t    free_head_ = UINT32_MAX;
    bool        closing_ = false;
    bool        destroying_ = false;
    bool        group_drain_pending_ = false;
    PermitSlot* permits_ = nullptr;
    size_t      queued_ops_ = 0;

    /* Zone 1b: mu_-protected slow-path priority queues / deadlines / cancel snapshot table */
    uint32_t                 fast_skip_count_ = 0;
    uint32_t                 slow_skip_count_ = 0;
    uint64_t                 next_enq_seq_ = 1u;
    size_t                   active_deadline_ops_ = 0;
    uint64_t                 armed_timer_deadline_ms_ = 0;
    PriorityOpQueue          fast_q_;
    PriorityOpQueue          slow_q_;
    DeadlineRbTree           dl_tree_;
    GroupCancelSnapshotTable cancel_table_;

    /* Zone 2a: Lock-free retired-op counter (written outside mu_) */
    alignas(kCacheLineBytes) std::atomic<uint32_t> pending_ops_{0};

    /* Zone 2b: Cross-lock metadata (TimerHeap::mu_ / destroyer thread id) */
    /* Guarded strictly by EngineCore::timer_heap().mu_ (never accessed outside TimerHeap::mu_). */
    alignas(kCacheLineBytes) size_t timer_heap_idx_ = kInvalidTimerHeapIndex;
    PlatformThreadId                destroyer_tid_{};

    /* Zone 3: Lock-free stats mirrors */
    alignas(kCacheLineBytes) std::atomic<uint32_t> stat_active_permits_{0};
    std::atomic<uint64_t> stat_total_runs_{0};
    std::atomic<uint64_t> stat_queued_fast_{0};
    std::atomic<uint64_t> stat_queued_slow_{0};
    std::atomic<uint64_t> stat_total_cancellations_{0};
    std::atomic<uint64_t> stat_total_overloaded_{0};
    std::atomic<uint64_t> stat_total_deadline_expired_{0};

    /* Zone 4: Isolated wait latency histogram */
    alignas(kCacheLineBytes) LatencyHistogram wait_hist_;

    /* Zone 5: Isolated exec latency histogram (Token mode & K==1 Legacy) */
    alignas(kCacheLineBytes) LatencyHistogram exec_hist_;

    static_assert(std::atomic<uint32_t>::is_always_lock_free &&
                  std::atomic<uint64_t>::is_always_lock_free,
                  "ResourceLaneCore stats atomics must be lock-free");
};

} // namespace core
} // namespace sluice

#endif // SLUICE_CORE_RESOURCE_LANE_H
