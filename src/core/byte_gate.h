#ifndef SLUICE_CORE_BYTE_GATE_H
#define SLUICE_CORE_BYTE_GATE_H

#include "core/cacheline.h"
#include "core/group_core.h"
#include "core/latency_hist.h"
#include "core/op_state.h"
#include "core/platform_thread.h"
#include "core/timer_heap.h"

#include <sluice/sluice_c.h>

#include <atomic>
#include <climits>
#include <cstddef>
#include <cstdint>

namespace sluice {
namespace core {

class BlockedWorkerScope;
class EngineCore;
class GroupCore;

struct U128 {
    uint64_t hi = 0;
    uint64_t lo = 0;

    void add(uint64_t v) noexcept {
        const uint64_t prev = lo;
        lo += v;
        if (lo < prev) {
            ++hi;
        }
    }

    void sub(uint64_t v) noexcept {
        const uint64_t prev = lo;
        lo -= v;
        if (lo > prev) {
            --hi;
        }
    }

    int64_t saturate_i64() const noexcept {
        if (hi > 0u || lo > static_cast<uint64_t>(INT64_MAX)) {
            return INT64_MAX;
        }
        return static_cast<int64_t>(lo);
    }

    bool exceeds_budget(uint64_t eff_bytes, int64_t max_queued_bytes) const noexcept {
        const uint64_t lim = static_cast<uint64_t>(max_queued_bytes);
        if (hi > 0u || lo > lim) {
            return true;
        }
        return eff_bytes > (lim - lo);
    }
};

class ByteGateCore {
public:
    static constexpr uint32_t kLeaseSlotIndexBits = 20u;
    static constexpr size_t   kMaxLeaseSlots = (size_t{1} << kLeaseSlotIndexBits);

    static constexpr size_t compute_next_lease_slots_cap(size_t current_cap,
                                                         size_t min_slots) noexcept {
        if (min_slots <= current_cap) {
            return current_cap;
        }
        if (min_slots > kMaxLeaseSlots) {
            return 0u; /* Signals out-of-range / NO_MEM */
        }
        if (current_cap == 0u) {
            return min_slots; /* Exact initial allocation (e.g. 3 -> 3, 16 -> 16, 64 -> 64) */
        }
        size_t new_cap = current_cap;
        while (new_cap < min_slots) {
            if (new_cap >= (kMaxLeaseSlots / 2u)) {
                return kMaxLeaseSlots; /* Clamp to kMaxLeaseSlots without overflow */
            }
            new_cap *= 2u;
        }
        return new_cap;
    }

    static slc_err_t create(EngineCore* engine, int64_t total_bytes, int64_t fast_reserve_bytes,
                            bool clamp_oversized, ByteGateCore** out) noexcept;

    static slc_err_t create_ex(EngineCore* engine, const slc_gate_options_t* opts,
                               ByteGateCore** out) noexcept;

    slc_err_t acquire_sync(GroupCore* grp, uint32_t ordinal, slc_lane_class_t cls,
                           int64_t est_bytes, slc_lease_token_t* out_lease) noexcept;

    slc_err_t try_acquire(GroupCore* grp, uint32_t ordinal, slc_lane_class_t cls,
                          int64_t est_bytes, slc_lease_token_t* out_lease) noexcept;

    slc_err_t acquire_async(GroupCore* grp, uint32_t ordinal, slc_lane_class_t cls,
                            int64_t est_bytes, slc_op_storage_t* storage,
                            slc_gate_complete_fn_t cb, void* cb_ctx,
                            slc_lease_token_t* out_lease_if_ok, slc_op_t* out_op) noexcept;

    slc_err_t acquire_async_ex(GroupCore* grp, uint32_t ordinal, slc_lane_class_t cls,
                               int64_t est_bytes, const slc_op_attrs_t* attrs_or_null,
                               slc_op_storage_t* storage,
                               slc_gate_complete_fn_t cb_or_null, void* cb_or_cq_ctx,
                               slc_lease_token_t* out_lease_if_ok, slc_op_t* out_op) noexcept;

    slc_err_t release(slc_lease_token_t lease) noexcept;
    slc_err_t release_batch(const slc_lease_token_t* leases, size_t count,
                            size_t* out_released) noexcept;
    slc_err_t shrink_lease(slc_lease_token_t lease, int64_t new_bytes) noexcept;
    slc_err_t try_resize_lease(slc_lease_token_t lease, slc_lane_class_t new_cls,
                               int64_t new_bytes) noexcept;
    slc_err_t set_budget(int64_t new_total_bytes, int64_t new_fast_reserve_bytes) noexcept;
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

    void on_op_retired() noexcept {
        pending_ops_.fetch_sub(1, std::memory_order_acq_rel);
    }

    slc_err_t get_stats(slc_gate_stats_t& out) const noexcept;
    slc_err_t get_latency(slc_latency_hist_t& out_wait) const noexcept;
    EngineCore* engine() const noexcept { return engine_; }

private:
    struct LeaseSlot {
        int64_t  bytes = 0;
        uint32_t gen = 1;
        uint32_t next_free = UINT32_MAX;
        bool     active = false;
        bool     is_slow = false;
    };

    ByteGateCore(EngineCore* engine, uint32_t obj_id,
                 const slc_gate_options_t& opts, uint32_t salt) noexcept;
    ~ByteGateCore() noexcept;

    slc_err_t acquire_async_impl(GroupCore* grp, uint32_t ordinal, slc_lane_class_t cls,
                                 int64_t est_bytes, const slc_op_attrs_t* attrs_or_null,
                                 slc_op_storage_t* storage,
                                 slc_gate_complete_fn_t cb_or_null, void* cb_or_cq_ctx,
                                 bool is_sync_waiter,
                                 slc_lease_token_t* out_lease_if_ok, slc_op_t* out_op,
                                 BlockedWorkerScope* sync_block_scope = nullptr) noexcept;

    bool ensure_lease_slots_locked(size_t min_slots) noexcept;
    slc_lease_token_t alloc_lease_locked(int64_t bytes, slc_lane_class_t cls) noexcept;
    void debit_lease_bytes_locked(LeaseSlot& slot, int64_t delta) noexcept;
    bool can_grant_fast_locked(int64_t eff_bytes) const noexcept;
    bool can_grant_fast_during_slow_bypass_locked(int64_t eff_bytes) const noexcept;
    bool can_grant_slow_locked(int64_t eff_bytes) const noexcept;
    bool is_slow_head_blocked_by_slow_locked(int64_t slow_head_bytes) const noexcept;
    void grant_queued_op_locked(OpState* op, OpState*& batch_head, OpState*& batch_tail,
                                uint8_t wake_reason, uint64_t wake_cause_id = 0u) noexcept;
    void drain_fifo_locked(OpState*& batch_head, OpState*& batch_tail,
                           bool has_now_snapshot = false, uint64_t now_snapshot_ms = 0u,
                           uint8_t wake_reason = SLC_WAKE_REASON_GATE_RELEASE,
                           uint64_t wake_cause_id = 0u) noexcept;
    void drain_fifo_with_gen_locked(uint64_t drain_gen,
                                    OpState*& batch_head, OpState*& batch_tail,
                                    bool has_now_snapshot = false,
                                    uint64_t now_snapshot_ms = 0u,
                                    uint8_t wake_reason = SLC_WAKE_REASON_GATE_RELEASE,
                                    uint64_t wake_cause_id = 0u) noexcept;
    void cancel_queued_op_locked(OpState* op, slc_err_t reason,
                                 OpState*& batch_head, OpState*& batch_tail,
                                 bool is_deadline_expire = false,
                                 bool count_cancellation = true,
                                 uint64_t cause_id = 0u,
                                 uint8_t cancel_src = SLC_CANCEL_SRC_NONE) noexcept;

    static constexpr uint32_t kMaxFastSkips = 4u;
    static constexpr uint32_t kMaxSlowSkips = 4u;

    struct BudgetSnapshotSlot {
        std::atomic<int64_t> total_bytes{0};
        std::atomic<int64_t> fast_reserve_bytes{0};
    };

    /* Zone 0: Read-only / rare-write (set_budget) configuration line */
    EngineCore* const     engine_;
    std::atomic<int64_t>  stat_total_bytes_{0}; /* Standalone acquire mirror for admission early-reject */
    const uint32_t        obj_id_;
    const uint32_t        gate_tag_;
    const uint32_t        gate_salt_;
    const bool            clamp_oversized_;
    const bool            track_latency_;
    const uint32_t        deadline_mode_;
    const uint32_t        max_waiters_total_;
    const uint32_t        max_waiters_slow_;
    const int64_t         max_queued_bytes_;
    std::atomic<uint64_t> stat_budget_ver_{0u};
    BudgetSnapshotSlot    stat_budget_slots_[2];

    /* Zone 1: mu_-protected hot fast-path state */
    alignas(kCacheLineBytes) mutable Mutex mu_;
    int64_t    used_bytes_ = 0;
    size_t     active_leases_ = 0;
    size_t     queued_ops_ = 0;
    LeaseSlot* slots_ = nullptr;
    size_t     slots_cap_ = 0;
    int64_t    total_bytes_;        /* Guarded by mu_ (updated by set_budget) */
    uint32_t   free_head_ = UINT32_MAX;
    bool       closing_ = false;
    bool       destroying_ = false;
    bool       group_drain_pending_ = false;
    int64_t    used_slow_bytes_ = 0;

    /* Zone 1b: mu_-protected slow-path queues / deadlines / cancel snapshot table */
    int64_t                  fast_reserve_bytes_; /* Guarded by mu_ (updated by set_budget) */
    uint32_t                 fast_skip_count_ = 0;
    uint32_t                 slow_skip_count_ = 0;
    IntrusiveOpQueue         fast_q_;
    IntrusiveOpQueue         slow_q_;
    U128                     queued_bytes_{};
    size_t                   active_deadline_ops_ = 0;
    uint64_t                 armed_timer_deadline_ms_ = 0;
    DeadlineRbTree           dl_tree_;
    GroupCancelSnapshotTable cancel_table_;

    /* Zone 2a: Lock-free retired-op counter (written outside mu_) */
    alignas(kCacheLineBytes) std::atomic<uint32_t> pending_ops_{0};

    /* Zone 2b: Cross-lock metadata (TimerHeap::mu_ / destroyer thread id) */
    /* Guarded strictly by EngineCore::timer_heap().mu_ (never accessed outside TimerHeap::mu_). */
    alignas(kCacheLineBytes) size_t timer_heap_idx_ = kInvalidTimerHeapIndex;
    PlatformThreadId                destroyer_tid_{};

    /* Zone 3: Lock-free stats mirrors (hot 4 fast-path counters first) */
    alignas(kCacheLineBytes) std::atomic<int64_t> stat_used_bytes_{0};
    std::atomic<uint64_t> stat_active_leases_{0};
    std::atomic<uint64_t> stat_total_grants_{0};
    std::atomic<int64_t>  stat_used_slow_bytes_{0};
    std::atomic<int64_t>  stat_queued_bytes_{0};
    std::atomic<uint64_t> stat_queued_fast_{0};
    std::atomic<uint64_t> stat_queued_slow_{0};
    std::atomic<uint64_t> stat_total_cancellations_{0};
    std::atomic<uint64_t> stat_fast_skips_observed_{0};
    std::atomic<uint64_t> stat_total_overloaded_{0};
    std::atomic<uint64_t> stat_total_deadline_expired_{0};

    /* Zone 4: Isolated wait latency histogram */
    alignas(kCacheLineBytes) LatencyHistogram wait_hist_;

    static_assert(std::atomic<int64_t>::is_always_lock_free &&
                  std::atomic<uint64_t>::is_always_lock_free,
                  "ByteGateCore stats atomics must be lock-free");
};

} // namespace core
} // namespace sluice

#endif // SLUICE_CORE_BYTE_GATE_H
