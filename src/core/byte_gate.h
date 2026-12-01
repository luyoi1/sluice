#ifndef SLUICE_CORE_BYTE_GATE_H
#define SLUICE_CORE_BYTE_GATE_H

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

class ByteGateCore {
public:
    static slc_err_t create(EngineCore* engine, int64_t total_bytes, int64_t fast_reserve_bytes,
                            bool clamp_oversized, ByteGateCore** out) noexcept;

    slc_err_t acquire_sync(GroupCore* grp, uint32_t ordinal, slc_lane_class_t cls,
                           int64_t est_bytes, slc_lease_token_t* out_lease) noexcept;

    slc_err_t acquire_async(GroupCore* grp, uint32_t ordinal, slc_lane_class_t cls,
                            int64_t est_bytes, slc_op_storage_t* storage,
                            slc_gate_complete_fn_t cb, void* cb_ctx,
                            slc_lease_token_t* out_lease_if_ok, slc_op_t* out_op) noexcept;

    slc_err_t release(slc_lease_token_t lease) noexcept;
    slc_err_t shrink_lease(slc_lease_token_t lease, int64_t new_bytes) noexcept;
    slc_err_t destroy() noexcept;

    bool cancel_op_from_api(OpState* op) noexcept;
    bool cancel_op_from_group(OpState* op, slc_err_t reason,
                              OpState*& batch_head, OpState*& batch_tail) noexcept;
    void drain_after_group_cancel(OpState*& batch_head, OpState*& batch_tail) noexcept;
    void on_engine_closing(OpState*& batch_head, OpState*& batch_tail) noexcept;

    void on_op_retired() noexcept {
        pending_ops_.fetch_sub(1, std::memory_order_acq_rel);
    }

    slc_err_t get_stats(slc_gate_stats_t& out) const noexcept;
    EngineCore* engine() const noexcept { return engine_; }

private:
    struct LeaseSlot {
        int64_t  bytes = 0;
        uint32_t gen = 1;
        uint32_t next_free = UINT32_MAX;
        bool     active = false;
        bool     is_slow = false;
    };

    ByteGateCore(EngineCore* engine, int64_t total_bytes, int64_t fast_reserve_bytes,
                 bool clamp_oversized, uint32_t salt) noexcept;
    ~ByteGateCore() noexcept;

    bool ensure_lease_slots_locked(size_t min_slots) noexcept;
    slc_lease_token_t alloc_lease_locked(int64_t bytes, slc_lane_class_t cls) noexcept;
    void debit_lease_bytes_locked(LeaseSlot& slot, int64_t delta) noexcept;
    bool can_grant_fast_locked(int64_t eff_bytes) const noexcept;
    bool can_grant_fast_during_slow_bypass_locked(int64_t eff_bytes) const noexcept;
    bool can_grant_slow_locked(int64_t eff_bytes) const noexcept;
    bool is_slow_head_blocked_by_slow_locked(int64_t slow_head_bytes) const noexcept;
    void grant_queued_op_locked(OpState* op, OpState*& batch_head, OpState*& batch_tail) noexcept;
    void drain_fifo_locked(OpState*& batch_head, OpState*& batch_tail) noexcept;
    void cancel_queued_op_locked(OpState* op, slc_err_t reason,
                                 OpState*& batch_head, OpState*& batch_tail) noexcept;

    static constexpr uint32_t kMaxFastSkips = 4u;
    static constexpr uint32_t kMaxSlowSkips = 4u;

    EngineCore* const engine_;
    const int64_t     total_bytes_;
    const int64_t     fast_reserve_bytes_;
    const bool        clamp_oversized_;
    const uint32_t    gate_salt_;
    const uint32_t    gate_tag_;

    mutable Mutex mu_;
    bool          closing_ = false;
    bool          group_drain_pending_ = false;
    int64_t       used_bytes_ = 0;
    int64_t       used_slow_bytes_ = 0;
    size_t        active_leases_ = 0;
    size_t        queued_ops_ = 0;
    uint32_t      fast_skip_count_ = 0;
    uint32_t      slow_skip_count_ = 0;

    IntrusiveOpQueue fast_q_;
    IntrusiveOpQueue slow_q_;
    GroupCancelSnapshotTable cancel_table_;

    LeaseSlot* slots_ = nullptr;
    size_t     slots_cap_ = 0;
    uint32_t   free_head_ = UINT32_MAX;

    std::atomic<uint32_t> pending_ops_{0};

    std::atomic<int64_t>  stat_used_bytes_{0};
    std::atomic<uint64_t> stat_active_leases_{0};
    std::atomic<uint64_t> stat_queued_fast_{0};
    std::atomic<uint64_t> stat_queued_slow_{0};
    std::atomic<uint64_t> stat_total_grants_{0};
    std::atomic<uint64_t> stat_total_cancellations_{0};
    std::atomic<uint64_t> stat_fast_skips_observed_{0};
    static_assert(std::atomic<int64_t>::is_always_lock_free &&
                  std::atomic<uint64_t>::is_always_lock_free,
                  "ByteGateCore stats atomics must be lock-free");
};

} // namespace core
} // namespace sluice

#endif // SLUICE_CORE_BYTE_GATE_H
