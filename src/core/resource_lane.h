#ifndef SLUICE_CORE_RESOURCE_LANE_H
#define SLUICE_CORE_RESOURCE_LANE_H

#include "core/group_core.h"
#include "core/op_state.h"
#include "core/platform_thread.h"

#include <sluice/sluice_c.h>

#include <atomic>
#include <cstddef>
#include <cstdint>

namespace sluice {
namespace core {

class EngineCore;
class GroupCore;

class ResourceLaneCore {
public:
    static slc_err_t create(EngineCore* engine, uint32_t capacity_k, uint32_t fast_reserve_k,
                            const slc_lane_ops_t* ops, ResourceLaneCore** out) noexcept;

    slc_err_t run_sync(GroupCore* grp, uint32_t ordinal, slc_lane_class_t cls,
                       uint64_t priority_key, slc_lane_leaf_fn_t leaf_fn, void* leaf_ctx,
                       slc_err_t* out_leaf_rc) noexcept;

    slc_err_t run_async(GroupCore* grp, uint32_t ordinal, slc_lane_class_t cls,
                        uint64_t priority_key, slc_op_storage_t* storage,
                        slc_lane_leaf_fn_t leaf_fn, void* leaf_ctx,
                        slc_lane_done_fn_t done_cb, void* done_ctx,
                        slc_err_t* out_leaf_rc_if_ok, slc_op_t* out_op) noexcept;

    slc_err_t destroy() noexcept;

    bool cancel_op_from_api(OpState* op) noexcept;
    bool cancel_op_from_group(OpState* op, slc_err_t reason,
                              OpState*& batch_head, OpState*& batch_tail) noexcept;
    void drain_after_group_cancel(OpState*& batch_head, OpState*& batch_tail) noexcept;
    void on_engine_closing(OpState*& batch_head, OpState*& batch_tail) noexcept;

    void release_permit_and_append_batch(uint32_t permit_id,
                                         OpState*& batch_head,
                                         OpState*& batch_tail) noexcept;
    void release_permit_and_dispatch(uint32_t permit_id) noexcept;
    static void complete_sync_handoff(void* waiter_ctx, uint32_t permit_id, void* permit_ctx) noexcept;

    void on_op_retired() noexcept {
        pending_ops_.fetch_sub(1, std::memory_order_acq_rel);
    }

    slc_err_t get_stats(slc_lane_stats_t& out) const noexcept;
    EngineCore* engine() const noexcept { return engine_; }

private:
    struct PermitSlot {
        void*    ctx = nullptr;
        uint32_t next_free = UINT32_MAX;
        bool     is_slow = false;
    };

    ResourceLaneCore(EngineCore* engine, uint32_t capacity_k, uint32_t fast_reserve_k,
                     bool has_ops, const slc_lane_ops_t& ops) noexcept;
    ~ResourceLaneCore() noexcept;

    slc_err_t run_async_impl(GroupCore* grp, uint32_t ordinal, slc_lane_class_t cls,
                             uint64_t priority_key, slc_op_storage_t* storage,
                             slc_lane_leaf_fn_t leaf_fn, void* leaf_ctx,
                             slc_lane_done_fn_t done_cb, void* done_ctx, bool sync_handoff,
                             slc_err_t* out_leaf_rc_if_ok, slc_op_t* out_op) noexcept;

    bool can_grant_fast_locked() const noexcept;
    bool can_grant_slow_locked() const noexcept;
    bool slow_quota_saturated_locked() const noexcept;
    uint32_t alloc_permit_locked(slc_lane_class_t cls) noexcept;
    void free_permit_locked(uint32_t permit_id) noexcept;
    void grant_queued_op_locked(OpState* op, OpState*& batch_head, OpState*& batch_tail) noexcept;
    void drain_fifo_locked(OpState*& batch_head, OpState*& batch_tail) noexcept;
    void cancel_queued_op_locked(OpState* op, slc_err_t reason,
                                 OpState*& batch_head, OpState*& batch_tail) noexcept;

    static constexpr uint32_t kMaxFastSkips = 4u;
    static constexpr uint32_t kMaxSlowSkips = 4u;

    EngineCore* const   engine_;
    const uint32_t      capacity_k_;
    const uint32_t      fast_reserve_k_;
    const bool          has_ops_;
    const slc_lane_ops_t ops_;

    mutable Mutex mu_;
    bool          closing_ = false;
    bool          group_drain_pending_ = false;
    uint32_t      active_permits_ = 0;
    uint32_t      active_slow_permits_ = 0;
    size_t        queued_ops_ = 0;
    uint32_t      fast_skip_count_ = 0;
    uint32_t      slow_skip_count_ = 0;
    uint64_t      next_enq_seq_ = 1u;

    PermitSlot* permits_ = nullptr;
    uint32_t    free_head_ = UINT32_MAX;

    PriorityOpQueue fast_q_;
    PriorityOpQueue slow_q_;
    GroupCancelSnapshotTable cancel_table_;

    std::atomic<uint32_t> pending_ops_{0};

    std::atomic<uint32_t> stat_active_permits_{0};
    std::atomic<uint64_t> stat_queued_fast_{0};
    std::atomic<uint64_t> stat_queued_slow_{0};
    std::atomic<uint64_t> stat_total_runs_{0};
    std::atomic<uint64_t> stat_total_cancellations_{0};
    static_assert(std::atomic<uint32_t>::is_always_lock_free &&
                  std::atomic<uint64_t>::is_always_lock_free,
                  "ResourceLaneCore stats atomics must be lock-free");
};

} // namespace core
} // namespace sluice

#endif // SLUICE_CORE_RESOURCE_LANE_H
