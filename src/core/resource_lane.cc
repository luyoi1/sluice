#include "core/resource_lane.h"

#include "core/abi_utils.h"
#include "core/group_core.h"
#include "core/priority_pool.h"

#include <cstring>
#include <new>

#if defined(SLUICE_ENABLE_TEST_HOOKS)
#if defined(__APPLE__)
#define SLUICE_WEAK_HOOK __attribute__((weak_import))
#else
#define SLUICE_WEAK_HOOK __attribute__((weak))
#endif
extern "C" SLUICE_WEAK_HOOK void sluice_test_on_drain_before_op_check(
    void* grp, uint32_t ordinal);
extern "C" SLUICE_WEAK_HOOK void sluice_test_on_drain_op_granted(
    void* grp, uint32_t ordinal);
#endif

namespace sluice {
namespace core {

namespace {

constexpr size_t kLaneOpsBoundaries[] = {
    offsetof(slc_lane_ops_t, abi_version) + sizeof(uint32_t),
    offsetof(slc_lane_ops_t, type_tag) + sizeof(uint64_t),
    offsetof(slc_lane_ops_t, user_ctx) + sizeof(void*),
    offsetof(slc_lane_ops_t, init_permit) + sizeof(slc_err_t (*)(uint32_t, void*, void**)),
    sizeof(slc_lane_ops_t),
};

struct SyncLaneWaiter {
    Mutex     mu;
    CondVar   cv;
    bool      done = false;
    slc_err_t op_ec = SLC_OK;
    slc_err_t leaf_rc = SLC_OK;
    uint32_t  permit_id = 0;
    void*     permit_ctx = nullptr;
};

void sync_lane_done_cb(void* ctx, slc_err_t op_ec, slc_err_t leaf_rc) noexcept {
    auto* w = static_cast<SyncLaneWaiter*>(ctx);
    LockGuard lk(w->mu);
    w->op_ec = op_ec;
    w->leaf_rc = leaf_rc;
    w->done = true;
    w->cv.notify_one();
}

} // namespace

void ResourceLaneCore::complete_sync_handoff(void* waiter_ctx,
                                             uint32_t permit_id,
                                             void* permit_ctx) noexcept {
    auto* w = static_cast<SyncLaneWaiter*>(waiter_ctx);
    LockGuard lk(w->mu);
    w->op_ec = SLC_OK;
    w->permit_id = permit_id;
    w->permit_ctx = permit_ctx;
    w->done = true;
    w->cv.notify_one();
}

ResourceLaneCore::ResourceLaneCore(EngineCore* engine, uint32_t capacity_k, uint32_t fast_reserve_k,
                                   bool has_ops, const slc_lane_ops_t& ops) noexcept
    : engine_(engine),
      capacity_k_(capacity_k),
      fast_reserve_k_(fast_reserve_k),
      has_ops_(has_ops),
      ops_(ops) {}

ResourceLaneCore::~ResourceLaneCore() noexcept {
    delete[] permits_;
    permits_ = nullptr;
}

slc_err_t ResourceLaneCore::create(EngineCore* engine, uint32_t capacity_k, uint32_t fast_reserve_k,
                                   const slc_lane_ops_t* ops, ResourceLaneCore** out) noexcept {
    if (out != nullptr) {
        *out = nullptr;
    }
    if (engine == nullptr || out == nullptr || capacity_k == 0 || fast_reserve_k > capacity_k) {
        return SLC_ERR_INVALID_ARG;
    }

    slc_lane_ops_t local_ops{};
    bool has_ops = false;
    if (ops != nullptr) {
        if (ops->struct_size < kMinStructHeaderBytes ||
            !is_major_abi_compatible(ops->abi_version)) {
            return SLC_ERR_ABI_MISMATCH;
        }
        const size_t copy_bytes = floor_struct_size(
            static_cast<size_t>(ops->struct_size), sizeof(local_ops), kLaneOpsBoundaries);
        std::memcpy(&local_ops, ops, copy_bytes);
        has_ops = true;
    }

    if (engine->is_fork_poisoned()) {
        return SLC_ERR_FORK_POISONED;
    }
    if (engine->is_closing()) {
        return SLC_ERR_ENGINE_CLOSING;
    }

    auto* lane = new (std::nothrow) ResourceLaneCore(
        engine, capacity_k, fast_reserve_k, has_ops, local_ops);
    if (lane == nullptr) {
        return SLC_ERR_NO_MEM;
    }

    lane->permits_ = new (std::nothrow) PermitSlot[capacity_k];
    if (lane->permits_ == nullptr) {
        delete lane;
        return SLC_ERR_NO_MEM;
    }
    for (uint32_t i = 0; i < capacity_k; ++i) {
        lane->permits_[i].ctx = nullptr;
        lane->permits_[i].next_free = (i + 1u < capacity_k) ? (i + 1u) : UINT32_MAX;
    }
    lane->free_head_ = 0u;

    if (has_ops && local_ops.init_permit != nullptr) {
        for (uint32_t i = 0; i < capacity_k; ++i) {
            slc_err_t irc = local_ops.init_permit(i, local_ops.user_ctx, &lane->permits_[i].ctx);
            if (irc != SLC_OK) {
                if (local_ops.destroy_permit != nullptr) {
                    for (uint32_t j = i; j > 0; --j) {
                        local_ops.destroy_permit(j - 1u, local_ops.user_ctx,
                                                 lane->permits_[j - 1u].ctx);
                    }
                }
                delete lane;
                return irc;
            }
        }
    }

    engine->add_child_handle();
    if (!engine->register_lane(lane)) {
        engine->release_child_handle();
        if (has_ops && local_ops.destroy_permit != nullptr) {
            for (uint32_t j = capacity_k; j > 0; --j) {
                local_ops.destroy_permit(j - 1u, local_ops.user_ctx, lane->permits_[j - 1u].ctx);
            }
        }
        delete lane;
        return SLC_ERR_ENGINE_CLOSING;
    }

    *out = lane;
    return SLC_OK;
}

bool ResourceLaneCore::can_grant_fast_locked() const noexcept {
    return active_permits_ < capacity_k_;
}

bool ResourceLaneCore::can_grant_slow_locked() const noexcept {
    if (active_permits_ < (capacity_k_ - fast_reserve_k_)) {
        return true;
    }
    if (fast_reserve_k_ == capacity_k_ && active_permits_ == 0u) {
        if (fast_q_.empty() || fast_skip_count_ >= kMaxFastSkips) {
            return true;
        }
    }
    return false;
}

bool ResourceLaneCore::slow_quota_saturated_locked() const noexcept {
    if (fast_reserve_k_ == capacity_k_) {
        return active_slow_permits_ > 0u;
    }
    return active_slow_permits_ >= (capacity_k_ - fast_reserve_k_);
}

uint32_t ResourceLaneCore::alloc_permit_locked(slc_lane_class_t cls) noexcept {
    const uint32_t pid = free_head_;
    free_head_ = permits_[pid].next_free;
    permits_[pid].next_free = UINT32_MAX;
    permits_[pid].is_slow = (cls == SLC_LANE_SLOW);
    if (permits_[pid].is_slow) {
        ++active_slow_permits_;
    }
    ++active_permits_;
    stat_active_permits_.store(active_permits_, std::memory_order_relaxed);
    return pid;
}

void ResourceLaneCore::free_permit_locked(uint32_t permit_id) noexcept {
    if (permits_[permit_id].is_slow) {
        permits_[permit_id].is_slow = false;
        --active_slow_permits_;
    }
    permits_[permit_id].next_free = free_head_;
    free_head_ = permit_id;
    --active_permits_;
    stat_active_permits_.store(active_permits_, std::memory_order_relaxed);
}

void ResourceLaneCore::grant_queued_op_locked(OpState* op,
                                              OpState*& batch_head,
                                              OpState*& batch_tail) noexcept {
    op->sync_word.fetch_add(1u, std::memory_order_acq_rel); /* kPhaseQueued -> kPhaseCompleting */
    --queued_ops_;
    const uint32_t pid = alloc_permit_locked(op->lane_cls);
    op->permit_id = pid;
    op->permit_ctx = permits_[pid].ctx;
    op->result_code = SLC_OK;
    stat_total_runs_.fetch_add(1u, std::memory_order_relaxed);
    append_batch_node(batch_head, batch_tail, op);
#if defined(SLUICE_ENABLE_TEST_HOOKS)
    if (sluice_test_on_drain_op_granted != nullptr) {
        sluice_test_on_drain_op_granted(op->group, op->ordinal);
    }
#endif
}

void ResourceLaneCore::drain_fifo_locked(OpState*& batch_head, OpState*& batch_tail) noexcept {
    if (closing_) {
        return;
    }
    const uint64_t drain_gen = cancel_table_.begin_drain_locked();
    for (;;) {
        slc_err_t cancel_reason = SLC_OK;
        if (OpState* fast_cand = fast_q_.peek_next()) {
#if defined(SLUICE_ENABLE_TEST_HOOKS)
            if (sluice_test_on_drain_before_op_check != nullptr) {
                sluice_test_on_drain_before_op_check(fast_cand->group, fast_cand->ordinal);
            }
#endif
            if (cancel_table_.is_op_cancelled_locked(drain_gen, fast_cand, &cancel_reason)) {
                cancel_queued_op_locked(fast_cand, cancel_reason, batch_head, batch_tail);
                continue;
            }
        }
        if (OpState* slow_cand = slow_q_.peek_next()) {
#if defined(SLUICE_ENABLE_TEST_HOOKS)
            if (sluice_test_on_drain_before_op_check != nullptr) {
                sluice_test_on_drain_before_op_check(slow_cand->group, slow_cand->ordinal);
            }
#endif
            if (cancel_table_.is_op_cancelled_locked(drain_gen, slow_cand, &cancel_reason)) {
                cancel_queued_op_locked(slow_cand, cancel_reason, batch_head, batch_tail);
                continue;
            }
        }

        const bool slow_throttled =
            !fast_q_.empty() && active_permits_ > 0u && slow_skip_count_ >= kMaxSlowSkips;

        if (!slow_q_.empty() && fast_skip_count_ >= kMaxFastSkips) {
            if (!slow_throttled && can_grant_slow_locked()) {
                OpState* op = slow_q_.pop_next();
                stat_queued_slow_.store(slow_q_.count(), std::memory_order_relaxed);
                grant_queued_op_locked(op, batch_head, batch_tail);
                fast_skip_count_ = 0;
                if (!fast_q_.empty()) {
                    ++slow_skip_count_;
                } else {
                    slow_skip_count_ = 0;
                }
                continue;
            }
            if (!slow_quota_saturated_locked()) {
                break;
            }
        }

        if (!fast_q_.empty() && can_grant_fast_locked()) {
            OpState* op = fast_q_.pop_next();
            stat_queued_fast_.store(fast_q_.count(), std::memory_order_relaxed);
            grant_queued_op_locked(op, batch_head, batch_tail);
            slow_skip_count_ = 0;
            if (!slow_q_.empty()) {
                if (fast_skip_count_ < UINT32_MAX) {
                    ++fast_skip_count_;
                }
            } else {
                fast_skip_count_ = 0;
            }
            continue;
        }

        if (!slow_q_.empty() && !slow_throttled && can_grant_slow_locked()) {
            OpState* op = slow_q_.pop_next();
            stat_queued_slow_.store(slow_q_.count(), std::memory_order_relaxed);
            grant_queued_op_locked(op, batch_head, batch_tail);
            fast_skip_count_ = 0;
            if (!fast_q_.empty()) {
                ++slow_skip_count_;
            } else {
                slow_skip_count_ = 0;
            }
            continue;
        }

        break;
    }
}

void ResourceLaneCore::cancel_queued_op_locked(OpState* op, slc_err_t reason,
                                               OpState*& batch_head,
                                               OpState*& batch_tail) noexcept {
    if (op->lane_cls == SLC_LANE_FAST) {
        fast_q_.remove(op);
        stat_queued_fast_.store(fast_q_.count(), std::memory_order_relaxed);
        if (fast_q_.empty()) {
            slow_skip_count_ = 0;
        }
    } else {
        slow_q_.remove(op);
        stat_queued_slow_.store(slow_q_.count(), std::memory_order_relaxed);
        if (slow_q_.empty()) {
            fast_skip_count_ = 0;
        }
    }
    --queued_ops_;
    stat_total_cancellations_.fetch_add(1u, std::memory_order_relaxed);
    op->sync_word.fetch_add(1u, std::memory_order_acq_rel); /* kPhaseQueued -> kPhaseCompleting */
    op->result_code = reason;
    append_batch_node(batch_head, batch_tail, op);
}

void ResourceLaneCore::release_permit_and_append_batch(uint32_t permit_id,
                                                       OpState*& batch_head,
                                                       OpState*& batch_tail) noexcept {
    OpState* woken_head = nullptr;
    OpState* woken_tail = nullptr;
    {
        LockGuard lk(mu_);
        free_permit_locked(permit_id);
        drain_fifo_locked(woken_head, woken_tail);
    }
    if (woken_head != nullptr) {
        if (batch_head == nullptr) {
            batch_head = woken_head;
            batch_tail = woken_tail;
        } else {
            batch_tail->next = woken_head;
            batch_tail = woken_tail;
        }
    }
}

void ResourceLaneCore::release_permit_and_dispatch(uint32_t permit_id) noexcept {
    OpState* batch_head = nullptr;
    OpState* batch_tail = nullptr;
    {
        LockGuard lk(mu_);
        free_permit_locked(permit_id);
        drain_fifo_locked(batch_head, batch_tail);
    }
    if (batch_head != nullptr) {
        dispatch_op_batch(batch_head, batch_tail);
    }
}

slc_err_t ResourceLaneCore::run_async(GroupCore* grp, uint32_t ordinal, slc_lane_class_t cls,
                                      uint64_t priority_key, slc_op_storage_t* storage,
                                      slc_lane_leaf_fn_t leaf_fn, void* leaf_ctx,
                                      slc_lane_done_fn_t done_cb, void* done_ctx,
                                      slc_err_t* out_leaf_rc_if_ok, slc_op_t* out_op) noexcept {
    return run_async_impl(grp, ordinal, cls, priority_key, storage, leaf_fn, leaf_ctx,
                          done_cb, done_ctx, false, out_leaf_rc_if_ok, out_op);
}

slc_err_t ResourceLaneCore::run_async_impl(GroupCore* grp, uint32_t ordinal, slc_lane_class_t cls,
                                           uint64_t priority_key, slc_op_storage_t* storage,
                                           slc_lane_leaf_fn_t leaf_fn, void* leaf_ctx,
                                           slc_lane_done_fn_t done_cb, void* done_ctx,
                                           bool sync_handoff, slc_err_t* out_leaf_rc_if_ok,
                                           slc_op_t* out_op) noexcept {
    if (out_leaf_rc_if_ok != nullptr) {
        *out_leaf_rc_if_ok = SLC_OK;
    }
    if (out_op != nullptr) {
        *out_op = nullptr;
    }
    if (cls > SLC_LANE_SLOW || storage == nullptr || leaf_fn == nullptr ||
        done_cb == nullptr || out_leaf_rc_if_ok == nullptr || out_op == nullptr) {
        return SLC_ERR_INVALID_ARG;
    }
    if (engine_->is_fork_poisoned()) {
        return SLC_ERR_FORK_POISONED;
    }
    if (grp != nullptr && grp->engine() != engine_) {
        return SLC_ERR_INVALID_ARG;
    }

    /* Global partial lock order: GroupCore::mu_ -> ResourceLaneCore::mu_ */
    if (grp != nullptr) {
        grp->lock_mutex();
        slc_err_t cancel_rc = SLC_OK;
        if (grp->is_cancelled_at_locked(ordinal, &cancel_rc)) {
            grp->unlock_mutex();
            return cancel_rc;
        }
    }

    mu_.lock();
    if (closing_ || engine_->is_closing()) {
        mu_.unlock();
        if (grp != nullptr) {
            grp->unlock_mutex();
        }
        return SLC_ERR_ENGINE_CLOSING;
    }

    bool fast_path = false;
    if (cls == SLC_LANE_FAST) {
        const bool throttled = !slow_q_.empty() && fast_skip_count_ >= kMaxFastSkips &&
                               !slow_quota_saturated_locked();
        if (fast_q_.empty() && !throttled && can_grant_fast_locked()) {
            fast_path = true;
            slow_skip_count_ = 0;
            if (!slow_q_.empty()) {
                if (fast_skip_count_ < UINT32_MAX) {
                    ++fast_skip_count_;
                }
            } else {
                fast_skip_count_ = 0;
            }
        }
    } else {
        const bool slow_throttled =
            !fast_q_.empty() && active_permits_ > 0u && slow_skip_count_ >= kMaxSlowSkips;
        if (slow_q_.empty() && !slow_throttled && can_grant_slow_locked()) {
            fast_path = true;
            fast_skip_count_ = 0;
            if (!fast_q_.empty()) {
                ++slow_skip_count_;
            } else {
                slow_skip_count_ = 0;
            }
        }
    }

    if (fast_path) {
        const uint32_t pid = alloc_permit_locked(cls);
        stat_total_runs_.fetch_add(1u, std::memory_order_relaxed);
        void* const pctx = permits_[pid].ctx;
        mu_.unlock();
        if (grp != nullptr) {
            grp->unlock_mutex();
        }

        const slc_err_t leaf_rc = leaf_fn(pid, pctx, leaf_ctx);

        OpState* batch_head = nullptr;
        OpState* batch_tail = nullptr;
        {
            LockGuard lk(mu_);
            free_permit_locked(pid);
            drain_fifo_locked(batch_head, batch_tail);
        }
        if (batch_head != nullptr) {
            dispatch_op_batch(batch_head, batch_tail);
        }

        *out_leaf_rc_if_ok = leaf_rc;
        *out_op = nullptr;
        return SLC_OK;
    }

    if (grp != nullptr && !cancel_table_.ensure_capacity_for_locked(queued_ops_ + 1u)) {
        mu_.unlock();
        grp->unlock_mutex();
        return SLC_ERR_NO_MEM;
    }

    OpState* op = new (storage) OpState();
    op->owner = this;
    op->owner_kind = OpOwnerKind::ResourceLane;
    op->group = grp;
    op->ordinal = ordinal;
    op->lane_cls = cls;
    op->sync_permit_handoff = sync_handoff;
    op->lane_leaf_fn = leaf_fn;
    op->lane_leaf_ctx = leaf_ctx;
    op->lane_done_cb = done_cb;
    op->cb_ctx = done_ctx;
    op->sync_word.store(OpState::kPhaseQueued, std::memory_order_release);

    /* Publish out-params BEFORE linking/enqueueing op and unlocking mu_ (W2-BLK-01). */
    *out_leaf_rc_if_ok = SLC_OK;
    *out_op = reinterpret_cast<slc_op_t>(op);

    if (grp != nullptr) {
        grp->link_pending_op_locked(op);
    }

    const uint64_t seq = next_enq_seq_++;
    if (cls == SLC_LANE_FAST) {
        fast_q_.push(op, priority_key, seq);
        stat_queued_fast_.store(fast_q_.count(), std::memory_order_relaxed);
    } else {
        slow_q_.push(op, priority_key, seq);
        stat_queued_slow_.store(slow_q_.count(), std::memory_order_relaxed);
    }
    ++queued_ops_;
    pending_ops_.fetch_add(1, std::memory_order_acq_rel);

    mu_.unlock();
    if (grp != nullptr) {
        grp->unlock_mutex();
    }

    return SLC_PENDING;
}

slc_err_t ResourceLaneCore::run_sync(GroupCore* grp, uint32_t ordinal, slc_lane_class_t cls,
                                     uint64_t priority_key, slc_lane_leaf_fn_t leaf_fn,
                                     void* leaf_ctx, slc_err_t* out_leaf_rc) noexcept {
    if (out_leaf_rc != nullptr) {
        *out_leaf_rc = SLC_OK;
    }
    if (cls > SLC_LANE_SLOW || leaf_fn == nullptr) {
        return SLC_ERR_INVALID_ARG;
    }

    slc_op_storage_t storage{};
    SyncLaneWaiter waiter;
    slc_err_t fast_leaf_rc = SLC_OK;
    slc_op_t op = nullptr;

    slc_err_t rc = run_async_impl(grp, ordinal, cls, priority_key, &storage, leaf_fn, leaf_ctx,
                                  &sync_lane_done_cb, &waiter, true, &fast_leaf_rc, &op);
    if (rc == SLC_OK) {
        if (out_leaf_rc != nullptr) {
            *out_leaf_rc = fast_leaf_rc;
        }
        return SLC_OK;
    }
    if (rc != SLC_PENDING) {
        return rc;
    }

    {
        LockGuard lk(waiter.mu);
        while (!waiter.done) {
            waiter.cv.wait(waiter.mu);
        }
    }
    if (waiter.op_ec != SLC_OK) {
        return waiter.op_ec;
    }
    const slc_err_t leaf_rc = leaf_fn(waiter.permit_id, waiter.permit_ctx, leaf_ctx);
    release_permit_and_dispatch(waiter.permit_id);
    if (out_leaf_rc != nullptr) {
        *out_leaf_rc = leaf_rc;
    }
    return SLC_OK;
}

bool ResourceLaneCore::cancel_op_from_api(OpState* op) noexcept {
    OpState* batch_head = nullptr;
    OpState* batch_tail = nullptr;
    bool cancelled = false;

    {
        LockGuard lk(mu_);
        if ((op->sync_word.load(std::memory_order_acquire) & OpState::kPhaseMask) ==
            OpState::kPhaseQueued) {
            cancel_queued_op_locked(op, SLC_ERR_CANCELLED, batch_head, batch_tail);
            drain_fifo_locked(batch_head, batch_tail);
            cancelled = true;
        }
    }

    op->sync_word.fetch_sub(OpState::kCancelStep, std::memory_order_acq_rel);

    if (cancelled && batch_head != nullptr) {
        dispatch_op_batch(batch_head, batch_tail);
    }
    return cancelled;
}

bool ResourceLaneCore::cancel_op_from_group(OpState* op, slc_err_t reason,
                                            OpState*& batch_head, OpState*& batch_tail) noexcept {
    LockGuard lk(mu_);
    if ((op->sync_word.load(std::memory_order_acquire) & OpState::kPhaseMask) ==
        OpState::kPhaseQueued) {
        cancel_queued_op_locked(op, reason, batch_head, batch_tail);
        group_drain_pending_ = true;
        return true;
    }
    return false;
}

void ResourceLaneCore::drain_after_group_cancel(OpState*& batch_head,
                                                OpState*& batch_tail) noexcept {
    LockGuard lk(mu_);
    if (group_drain_pending_) {
        group_drain_pending_ = false;
        drain_fifo_locked(batch_head, batch_tail);
    }
}

void ResourceLaneCore::on_engine_closing(OpState*& batch_head, OpState*& batch_tail) noexcept {
    LockGuard lk(mu_);
    closing_ = true;
    while (!fast_q_.empty()) {
        cancel_queued_op_locked(fast_q_.head_fifo(), SLC_ERR_ENGINE_CLOSING, batch_head, batch_tail);
    }
    while (!slow_q_.empty()) {
        cancel_queued_op_locked(slow_q_.head_fifo(), SLC_ERR_ENGINE_CLOSING, batch_head, batch_tail);
    }
}

slc_err_t ResourceLaneCore::destroy() noexcept {
    if (engine_->is_fork_poisoned()) {
        return SLC_ERR_FORK_POISONED;
    }
    {
        LockGuard lk(mu_);
        if (active_permits_ > 0u || queued_ops_ > 0u ||
            pending_ops_.load(std::memory_order_acquire) > 0u) {
            return SLC_ERR_BUSY;
        }
        closing_ = true;
    }
    engine_->unregister_lane(this);
    engine_->release_child_handle();
    if (has_ops_ && ops_.destroy_permit != nullptr) {
        for (uint32_t j = capacity_k_; j > 0; --j) {
            ops_.destroy_permit(j - 1u, ops_.user_ctx, permits_[j - 1u].ctx);
        }
    }
    delete this;
    return SLC_OK;
}

slc_err_t ResourceLaneCore::get_stats(slc_lane_stats_t& out) const noexcept {
    if (engine_->is_fork_poisoned()) {
        return SLC_ERR_FORK_POISONED;
    }
    out.capacity_k = capacity_k_;
    out.fast_reserve_k = fast_reserve_k_;
    out.active_permits = stat_active_permits_.load(std::memory_order_relaxed);
    out.reserved0 = 0u;
    out.queued_fast = stat_queued_fast_.load(std::memory_order_relaxed);
    out.queued_slow = stat_queued_slow_.load(std::memory_order_relaxed);
    out.total_runs = stat_total_runs_.load(std::memory_order_relaxed);
    out.total_cancellations = stat_total_cancellations_.load(std::memory_order_relaxed);
    return SLC_OK;
}

} // namespace core
} // namespace sluice
