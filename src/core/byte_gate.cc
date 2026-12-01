#include "core/byte_gate.h"

#include "core/group_core.h"
#include "core/priority_pool.h"

#include <new>

#if defined(SLUICE_ENABLE_TEST_HOOKS)
#if defined(__APPLE__)
#define SLUICE_WEAK_HOOK __attribute__((weak_import))
#else
#define SLUICE_WEAK_HOOK __attribute__((weak))
#endif
extern "C" SLUICE_WEAK_HOOK void sluice_test_on_gate_release_drained(void);
extern "C" SLUICE_WEAK_HOOK void sluice_test_on_drain_before_op_check(
    void* grp, uint32_t ordinal);
extern "C" SLUICE_WEAK_HOOK void sluice_test_on_drain_op_granted(
    void* grp, uint32_t ordinal);
#endif

namespace sluice {
namespace core {

namespace {

constexpr uint32_t kTokenIdxBits     = 20u;
constexpr uint32_t kTokenGenBits     = 24u;
constexpr uint32_t kTokenGateTagBits = 20u;

constexpr uint32_t kTokenIdxMask     = (1u << kTokenIdxBits) - 1u;
constexpr uint32_t kTokenGenMask     = (1u << kTokenGenBits) - 1u;
constexpr uint32_t kTokenGateTagMask = (1u << kTokenGateTagBits) - 1u;

constexpr uint32_t kTokenGenShift     = kTokenIdxBits;
constexpr uint32_t kTokenGateTagShift = kTokenIdxBits + kTokenGenBits;
constexpr size_t   kMaxLeaseSlots     = (size_t{1} << kTokenIdxBits);

inline uint32_t compute_gate_tag(uint32_t salt) noexcept {
    const uint32_t tag = salt & kTokenGateTagMask;
    return (tag == 0u) ? 1u : tag;
}

inline uint32_t initial_slot_gen(uint32_t gate_salt, uint32_t idx) noexcept {
    /* Bijective 23-bit permutation on idx < 2^20 mapped to odd 24-bit non-zero values:
     * guarantees every newly allocated slot in a gate starts with a distinct non-zero gen. */
    const uint32_t perm = ((idx * 0x9E3779u) ^ gate_salt) & ((1u << 23u) - 1u);
    return (perm << 1u) | 1u;
}

inline uint32_t next_nonzero_gen(uint32_t gen) noexcept {
    const uint32_t next = (gen + 1u) & kTokenGenMask;
    return (next == 0u) ? 1u : next;
}

inline slc_lease_token_t make_lease_token(uint32_t gate_tag, uint32_t idx, uint32_t gen) noexcept {
    return (static_cast<uint64_t>(gate_tag & kTokenGateTagMask) << kTokenGateTagShift) |
           (static_cast<uint64_t>(gen & kTokenGenMask) << kTokenGenShift) |
           static_cast<uint64_t>(idx & kTokenIdxMask);
}

struct SyncGateWaiter {
    Mutex             mu;
    CondVar           cv;
    bool              done = false;
    slc_err_t         ec = SLC_OK;
    slc_lease_token_t lease = 0;
};

void sync_gate_complete_cb(void* ctx, slc_err_t ec, slc_lease_token_t lease) noexcept {
    auto* w = static_cast<SyncGateWaiter*>(ctx);
    LockGuard lk(w->mu);
    w->ec = ec;
    w->lease = lease;
    w->done = true;
    w->cv.notify_one();
}

} // namespace

ByteGateCore::ByteGateCore(EngineCore* engine, int64_t total_bytes, int64_t fast_reserve_bytes,
                           bool clamp_oversized, uint32_t salt) noexcept
    : engine_(engine),
      total_bytes_(total_bytes),
      fast_reserve_bytes_(fast_reserve_bytes),
      clamp_oversized_(clamp_oversized),
      gate_salt_(salt == 0u ? 1u : salt),
      gate_tag_(compute_gate_tag(salt)) {}

ByteGateCore::~ByteGateCore() noexcept {
    delete[] slots_;
    slots_ = nullptr;
    slots_cap_ = 0;
}

slc_err_t ByteGateCore::create(EngineCore* engine, int64_t total_bytes, int64_t fast_reserve_bytes,
                               bool clamp_oversized, ByteGateCore** out) noexcept {
    if (out != nullptr) {
        *out = nullptr;
    }
    if (engine == nullptr || out == nullptr || total_bytes <= 0 ||
        fast_reserve_bytes < 0 || fast_reserve_bytes > total_bytes) {
        return SLC_ERR_INVALID_ARG;
    }
    if (engine->is_fork_poisoned()) {
        return SLC_ERR_FORK_POISONED;
    }
    if (engine->is_closing()) {
        return SLC_ERR_ENGINE_CLOSING;
    }

    const uint32_t salt = engine->next_gate_salt();
    auto* gate = new (std::nothrow) ByteGateCore(
        engine, total_bytes, fast_reserve_bytes, clamp_oversized, salt);
    if (gate == nullptr) {
        return SLC_ERR_NO_MEM;
    }
    if (!gate->ensure_lease_slots_locked(64u)) {
        delete gate;
        return SLC_ERR_NO_MEM;
    }

    engine->add_child_handle();
    if (!engine->register_gate(gate)) {
        engine->release_child_handle();
        delete gate;
        return SLC_ERR_ENGINE_CLOSING;
    }
    *out = gate;
    return SLC_OK;
}

bool ByteGateCore::ensure_lease_slots_locked(size_t min_slots) noexcept {
    if (min_slots <= slots_cap_) {
        return true;
    }
    size_t new_cap = (slots_cap_ == 0) ? 64u : slots_cap_;
    while (new_cap < min_slots) {
        if (new_cap > (SIZE_MAX / 2u)) {
            return false;
        }
        new_cap *= 2u;
    }
    if (new_cap > kMaxLeaseSlots) {
        return false;
    }

    auto* next = new (std::nothrow) LeaseSlot[new_cap];
    if (next == nullptr) {
        return false;
    }
    for (size_t i = 0; i < slots_cap_; ++i) {
        next[i] = slots_[i];
    }
    for (size_t i = slots_cap_; i < new_cap; ++i) {
        next[i].bytes = 0;
        next[i].gen = initial_slot_gen(gate_salt_, static_cast<uint32_t>(i));
        next[i].active = false;
        next[i].is_slow = false;
        next[i].next_free = (i + 1u < new_cap) ? static_cast<uint32_t>(i + 1u) : free_head_;
    }
    free_head_ = static_cast<uint32_t>(slots_cap_);
    delete[] slots_;
    slots_ = next;
    slots_cap_ = new_cap;
    return true;
}

slc_lease_token_t ByteGateCore::alloc_lease_locked(int64_t bytes, slc_lane_class_t cls) noexcept {
    /* Invariant: acquire ensures slots_cap_ >= active_leases_ + queued_ops_ + 1,
     * so free_head_ is guaranteed non-empty here with ZERO allocation. */
    const uint32_t idx = free_head_;
    LeaseSlot& slot = slots_[idx];
    free_head_ = slot.next_free;
    slot.next_free = UINT32_MAX;
    slot.bytes = bytes;
    slot.active = true;
    slot.is_slow = (cls == SLC_LANE_SLOW);
    if (slot.is_slow) {
        used_slow_bytes_ += bytes;
    }
    ++active_leases_;
    stat_active_leases_.store(active_leases_, std::memory_order_relaxed);
    return make_lease_token(gate_tag_, idx, slot.gen);
}

bool ByteGateCore::can_grant_fast_locked(int64_t eff_bytes) const noexcept {
    return eff_bytes <= (total_bytes_ - used_bytes_);
}

bool ByteGateCore::can_grant_slow_locked(int64_t eff_bytes) const noexcept {
    const int64_t free_bytes = total_bytes_ - used_bytes_;
    const int64_t slow_headroom = free_bytes - fast_reserve_bytes_;
    if (eff_bytes <= slow_headroom) {
        return true;
    }
    /* Monster Slow page (> total_bytes_ - fast_reserve_bytes_) or clamp_oversized Slow page:
     * allow when gate is completely idle so it never deadlocks. */
    if (used_bytes_ == 0 && eff_bytes <= total_bytes_) {
        if (fast_q_.empty() || fast_skip_count_ >= kMaxFastSkips) {
            return true;
        }
    }
    return false;
}

bool ByteGateCore::is_slow_head_blocked_by_slow_locked(int64_t slow_head_bytes) const noexcept {
    return used_slow_bytes_ > 0 &&
           (total_bytes_ - used_slow_bytes_ - fast_reserve_bytes_) < slow_head_bytes;
}

bool ByteGateCore::can_grant_fast_during_slow_bypass_locked(int64_t eff_bytes) const noexcept {
    const int64_t used_fast_bytes = used_bytes_ - used_slow_bytes_;
    return can_grant_fast_locked(eff_bytes) &&
           (used_fast_bytes + eff_bytes) <= fast_reserve_bytes_;
}

void ByteGateCore::grant_queued_op_locked(OpState* op,
                                          OpState*& batch_head,
                                          OpState*& batch_tail) noexcept {
    op->sync_word.fetch_add(1u, std::memory_order_acq_rel); /* kPhaseQueued -> kPhaseCompleting */
    --queued_ops_;
    used_bytes_ += op->eff_bytes;
    stat_used_bytes_.store(used_bytes_, std::memory_order_relaxed);
    op->lease_token = alloc_lease_locked(op->eff_bytes, op->lane_cls);
    stat_total_grants_.fetch_add(1u, std::memory_order_relaxed);
    op->result_code = SLC_OK;
    append_batch_node(batch_head, batch_tail, op);
#if defined(SLUICE_ENABLE_TEST_HOOKS)
    if (sluice_test_on_drain_op_granted != nullptr) {
        sluice_test_on_drain_op_granted(op->group, op->ordinal);
    }
#endif
}

void ByteGateCore::drain_fifo_locked(OpState*& batch_head, OpState*& batch_tail) noexcept {
    if (closing_) {
        return;
    }
    const uint64_t drain_gen = cancel_table_.begin_drain_locked();
    for (;;) {
        slc_err_t cancel_reason = SLC_OK;
        if (!fast_q_.empty()) {
#if defined(SLUICE_ENABLE_TEST_HOOKS)
            if (sluice_test_on_drain_before_op_check != nullptr) {
                sluice_test_on_drain_before_op_check(fast_q_.head->group, fast_q_.head->ordinal);
            }
#endif
            if (cancel_table_.is_op_cancelled_locked(drain_gen, fast_q_.head, &cancel_reason)) {
                cancel_queued_op_locked(fast_q_.head, cancel_reason, batch_head, batch_tail);
                continue;
            }
        }
        if (!slow_q_.empty()) {
#if defined(SLUICE_ENABLE_TEST_HOOKS)
            if (sluice_test_on_drain_before_op_check != nullptr) {
                sluice_test_on_drain_before_op_check(slow_q_.head->group, slow_q_.head->ordinal);
            }
#endif
            if (cancel_table_.is_op_cancelled_locked(drain_gen, slow_q_.head, &cancel_reason)) {
                cancel_queued_op_locked(slow_q_.head, cancel_reason, batch_head, batch_tail);
                continue;
            }
        }

        const bool slow_throttled =
            !fast_q_.empty() && used_bytes_ > 0 && slow_skip_count_ >= kMaxSlowSkips;
        const bool slow_saturated_bypass =
            !slow_q_.empty() && fast_skip_count_ >= kMaxFastSkips &&
            is_slow_head_blocked_by_slow_locked(slow_q_.head->eff_bytes);

        if (!slow_q_.empty() && fast_skip_count_ >= kMaxFastSkips) {
            if (!slow_throttled && can_grant_slow_locked(slow_q_.head->eff_bytes)) {
                OpState* op = slow_q_.pop_front();
                stat_queued_slow_.store(slow_q_.count, std::memory_order_relaxed);
                grant_queued_op_locked(op, batch_head, batch_tail);
                fast_skip_count_ = 0;
                if (!fast_q_.empty()) {
                    ++slow_skip_count_;
                } else {
                    slow_skip_count_ = 0;
                }
                continue;
            }
            if (!slow_saturated_bypass) {
                break;
            }
        }

        const bool can_grant_fast = !fast_q_.empty() &&
            (slow_saturated_bypass
                 ? can_grant_fast_during_slow_bypass_locked(fast_q_.head->eff_bytes)
                 : can_grant_fast_locked(fast_q_.head->eff_bytes));
        if (can_grant_fast) {
            OpState* op = fast_q_.pop_front();
            stat_queued_fast_.store(fast_q_.count, std::memory_order_relaxed);
            grant_queued_op_locked(op, batch_head, batch_tail);
            slow_skip_count_ = 0;
            if (!slow_q_.empty()) {
                if (fast_skip_count_ < UINT32_MAX) {
                    ++fast_skip_count_;
                }
                stat_fast_skips_observed_.fetch_add(1u, std::memory_order_relaxed);
            } else {
                fast_skip_count_ = 0;
            }
            continue;
        }

        if (!slow_q_.empty() && !slow_throttled && can_grant_slow_locked(slow_q_.head->eff_bytes)) {
            OpState* op = slow_q_.pop_front();
            stat_queued_slow_.store(slow_q_.count, std::memory_order_relaxed);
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

void ByteGateCore::cancel_queued_op_locked(OpState* op, slc_err_t reason,
                                           OpState*& batch_head,
                                           OpState*& batch_tail) noexcept {
    if (op->lane_cls == SLC_LANE_FAST) {
        fast_q_.remove(op);
        stat_queued_fast_.store(fast_q_.count, std::memory_order_relaxed);
        if (fast_q_.empty()) {
            slow_skip_count_ = 0;
        }
    } else {
        slow_q_.remove(op);
        stat_queued_slow_.store(slow_q_.count, std::memory_order_relaxed);
        if (slow_q_.empty()) {
            fast_skip_count_ = 0;
        }
    }
    --queued_ops_;
    stat_total_cancellations_.fetch_add(1u, std::memory_order_relaxed);
    op->sync_word.fetch_add(1u, std::memory_order_acq_rel); /* kPhaseQueued -> kPhaseCompleting */
    op->lease_token = 0;
    op->result_code = reason;
    append_batch_node(batch_head, batch_tail, op);
}

slc_err_t ByteGateCore::acquire_async(GroupCore* grp, uint32_t ordinal, slc_lane_class_t cls,
                                      int64_t est_bytes, slc_op_storage_t* storage,
                                      slc_gate_complete_fn_t cb, void* cb_ctx,
                                      slc_lease_token_t* out_lease_if_ok,
                                      slc_op_t* out_op) noexcept {
    if (out_lease_if_ok != nullptr) {
        *out_lease_if_ok = 0;
    }
    if (out_op != nullptr) {
        *out_op = nullptr;
    }
    if (cls > SLC_LANE_SLOW || est_bytes < 0 || storage == nullptr ||
        cb == nullptr || out_lease_if_ok == nullptr || out_op == nullptr) {
        return SLC_ERR_INVALID_ARG;
    }
    if (engine_->is_fork_poisoned()) {
        return SLC_ERR_FORK_POISONED;
    }
    if (grp != nullptr && grp->engine() != engine_) {
        return SLC_ERR_INVALID_ARG;
    }

    if (est_bytes > total_bytes_ && !clamp_oversized_) {
        return SLC_ERR_OVER_BUDGET;
    }
    const int64_t eff_bytes = (est_bytes > total_bytes_) ? total_bytes_ : est_bytes;

    /* Global partial lock order: GroupCore::mu_ -> ByteGateCore::mu_ */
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

    if (!ensure_lease_slots_locked(active_leases_ + queued_ops_ + 1u)) {
        mu_.unlock();
        if (grp != nullptr) {
            grp->unlock_mutex();
        }
        return SLC_ERR_NO_MEM;
    }

    bool fast_path = false;
    if (cls == SLC_LANE_FAST) {
        const bool bypass =
            !slow_q_.empty() && fast_skip_count_ >= kMaxFastSkips &&
            is_slow_head_blocked_by_slow_locked(slow_q_.head->eff_bytes);
        const bool throttled = !slow_q_.empty() && fast_skip_count_ >= kMaxFastSkips && !bypass;
        const bool can_grant = bypass
            ? can_grant_fast_during_slow_bypass_locked(eff_bytes)
            : can_grant_fast_locked(eff_bytes);
        if (fast_q_.empty() && !throttled && can_grant) {
            fast_path = true;
            slow_skip_count_ = 0;
            if (!slow_q_.empty()) {
                if (fast_skip_count_ < UINT32_MAX) {
                    ++fast_skip_count_;
                }
                stat_fast_skips_observed_.fetch_add(1u, std::memory_order_relaxed);
            } else {
                fast_skip_count_ = 0;
            }
        }
    } else {
        const bool slow_throttled =
            !fast_q_.empty() && used_bytes_ > 0 && slow_skip_count_ >= kMaxSlowSkips;
        if (slow_q_.empty() && !slow_throttled && can_grant_slow_locked(eff_bytes)) {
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
        used_bytes_ += eff_bytes;
        stat_used_bytes_.store(used_bytes_, std::memory_order_relaxed);
        const slc_lease_token_t lease = alloc_lease_locked(eff_bytes, cls);
        stat_total_grants_.fetch_add(1u, std::memory_order_relaxed);
        mu_.unlock();
        if (grp != nullptr) {
            grp->unlock_mutex();
        }
        *out_lease_if_ok = lease;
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
    op->owner_kind = OpOwnerKind::ByteGate;
    op->group = grp;
    op->ordinal = ordinal;
    op->lane_cls = cls;
    op->eff_bytes = eff_bytes;
    op->gate_cb = cb;
    op->cb_ctx = cb_ctx;
    op->sync_word.store(OpState::kPhaseQueued, std::memory_order_release);

    /* Publish out-params BEFORE linking/enqueueing op and unlocking mu_ (W2-BLK-01). */
    *out_lease_if_ok = 0;
    *out_op = reinterpret_cast<slc_op_t>(op);

    if (grp != nullptr) {
        grp->link_pending_op_locked(op);
    }

    if (cls == SLC_LANE_FAST) {
        fast_q_.push_back(op);
        stat_queued_fast_.store(fast_q_.count, std::memory_order_relaxed);
    } else {
        slow_q_.push_back(op);
        stat_queued_slow_.store(slow_q_.count, std::memory_order_relaxed);
    }
    ++queued_ops_;
    pending_ops_.fetch_add(1, std::memory_order_acq_rel);

    mu_.unlock();
    if (grp != nullptr) {
        grp->unlock_mutex();
    }

    return SLC_PENDING;
}

slc_err_t ByteGateCore::acquire_sync(GroupCore* grp, uint32_t ordinal, slc_lane_class_t cls,
                                     int64_t est_bytes, slc_lease_token_t* out_lease) noexcept {
    if (out_lease != nullptr) {
        *out_lease = 0;
    }
    if (out_lease == nullptr || cls > SLC_LANE_SLOW || est_bytes < 0) {
        return SLC_ERR_INVALID_ARG;
    }

    slc_op_storage_t storage{};
    SyncGateWaiter waiter;
    slc_lease_token_t fast_lease = 0;
    slc_op_t op = nullptr;

    slc_err_t rc = acquire_async(grp, ordinal, cls, est_bytes, &storage,
                                 &sync_gate_complete_cb, &waiter, &fast_lease, &op);
    if (rc == SLC_OK) {
        *out_lease = fast_lease;
        return SLC_OK;
    }
    if (rc != SLC_PENDING) {
        return rc;
    }

    LockGuard lk(waiter.mu);
    while (!waiter.done) {
        waiter.cv.wait(waiter.mu);
    }
    *out_lease = waiter.lease;
    return waiter.ec;
}

void ByteGateCore::debit_lease_bytes_locked(LeaseSlot& slot, int64_t delta) noexcept {
    slot.bytes -= delta;
    used_bytes_ -= delta;
    if (slot.is_slow) {
        used_slow_bytes_ -= delta;
    }
    stat_used_bytes_.store(used_bytes_, std::memory_order_relaxed);
}

slc_err_t ByteGateCore::release(slc_lease_token_t lease) noexcept {
    if (lease == 0) {
        return SLC_ERR_INVALID_ARG;
    }
    if (engine_->is_fork_poisoned()) {
        return SLC_ERR_FORK_POISONED;
    }

    const uint32_t token_gate_tag =
        static_cast<uint32_t>((lease >> kTokenGateTagShift) & kTokenGateTagMask);
    const uint32_t gen =
        static_cast<uint32_t>((lease >> kTokenGenShift) & kTokenGenMask);
    const size_t idx = static_cast<size_t>(lease & kTokenIdxMask);
    if (token_gate_tag != gate_tag_ || gen == 0u) {
        return SLC_ERR_INVALID_ARG;
    }

    OpState* batch_head = nullptr;
    OpState* batch_tail = nullptr;
    {
        LockGuard lk(mu_);
        if (idx >= slots_cap_) {
            return SLC_ERR_INVALID_ARG;
        }
        LeaseSlot& slot = slots_[idx];
        if (!slot.active || slot.gen != gen) {
            return SLC_ERR_INVALID_ARG;
        }
        debit_lease_bytes_locked(slot, slot.bytes);
        slot.is_slow = false;
        slot.active = false;
        slot.gen = next_nonzero_gen(slot.gen);
        slot.next_free = free_head_;
        free_head_ = static_cast<uint32_t>(idx);

        --active_leases_;
        stat_active_leases_.store(active_leases_, std::memory_order_relaxed);
        drain_fifo_locked(batch_head, batch_tail);
    }
#if defined(SLUICE_ENABLE_TEST_HOOKS)
    if (sluice_test_on_gate_release_drained != nullptr) {
        sluice_test_on_gate_release_drained();
    }
#endif

    if (batch_head != nullptr) {
        dispatch_op_batch(batch_head, batch_tail);
    }
    return SLC_OK;
}

slc_err_t ByteGateCore::shrink_lease(slc_lease_token_t lease, int64_t new_bytes) noexcept {
    if (lease == 0 || new_bytes < 0) {
        return SLC_ERR_INVALID_ARG;
    }
    if (engine_->is_fork_poisoned()) {
        return SLC_ERR_FORK_POISONED;
    }

    const uint32_t token_gate_tag =
        static_cast<uint32_t>((lease >> kTokenGateTagShift) & kTokenGateTagMask);
    const uint32_t gen =
        static_cast<uint32_t>((lease >> kTokenGenShift) & kTokenGenMask);
    const size_t idx = static_cast<size_t>(lease & kTokenIdxMask);
    if (token_gate_tag != gate_tag_ || gen == 0u) {
        return SLC_ERR_INVALID_ARG;
    }

    OpState* batch_head = nullptr;
    OpState* batch_tail = nullptr;
    {
        LockGuard lk(mu_);
        if (idx >= slots_cap_) {
            return SLC_ERR_INVALID_ARG;
        }
        LeaseSlot& slot = slots_[idx];
        if (!slot.active || slot.gen != gen || new_bytes > slot.bytes) {
            return SLC_ERR_INVALID_ARG;
        }
        if (new_bytes == slot.bytes) {
            return SLC_OK;
        }
        /* Debit keeps slot.active == true, slot.gen and slot.is_slow unchanged, and does not
         * directly alter active_leases_; subsequent drain_fifo_locked may grant queued waiters
         * (incrementing active_leases_ and total_grants as usual). */
        debit_lease_bytes_locked(slot, slot.bytes - new_bytes);
        drain_fifo_locked(batch_head, batch_tail);
    }

    if (batch_head != nullptr) {
        dispatch_op_batch(batch_head, batch_tail);
    }
    return SLC_OK;
}

bool ByteGateCore::cancel_op_from_api(OpState* op) noexcept {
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

    /* Release our own kCancelStep pin after unlocking mu_ and transitioning kPhaseCompleting */
    op->sync_word.fetch_sub(OpState::kCancelStep, std::memory_order_acq_rel);

    if (cancelled && batch_head != nullptr) {
        dispatch_op_batch(batch_head, batch_tail);
    }
    return cancelled;
}

bool ByteGateCore::cancel_op_from_group(OpState* op, slc_err_t reason,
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

void ByteGateCore::drain_after_group_cancel(OpState*& batch_head, OpState*& batch_tail) noexcept {
    LockGuard lk(mu_);
    if (group_drain_pending_) {
        group_drain_pending_ = false;
        drain_fifo_locked(batch_head, batch_tail);
    }
}

void ByteGateCore::on_engine_closing(OpState*& batch_head, OpState*& batch_tail) noexcept {
    LockGuard lk(mu_);
    closing_ = true;
    while (!fast_q_.empty()) {
        cancel_queued_op_locked(fast_q_.head, SLC_ERR_ENGINE_CLOSING, batch_head, batch_tail);
    }
    while (!slow_q_.empty()) {
        cancel_queued_op_locked(slow_q_.head, SLC_ERR_ENGINE_CLOSING, batch_head, batch_tail);
    }
}

slc_err_t ByteGateCore::destroy() noexcept {
    if (engine_->is_fork_poisoned()) {
        return SLC_ERR_FORK_POISONED;
    }
    {
        LockGuard lk(mu_);
        if (active_leases_ > 0 || queued_ops_ > 0 ||
            pending_ops_.load(std::memory_order_acquire) > 0) {
            return SLC_ERR_BUSY;
        }
        closing_ = true;
    }
    engine_->unregister_gate(this);
    engine_->release_child_handle();
    delete this;
    return SLC_OK;
}

slc_err_t ByteGateCore::get_stats(slc_gate_stats_t& out) const noexcept {
    if (engine_->is_fork_poisoned()) {
        return SLC_ERR_FORK_POISONED;
    }
    out.total_bytes = total_bytes_;
    out.fast_reserve_bytes = fast_reserve_bytes_;
    out.used_bytes = stat_used_bytes_.load(std::memory_order_relaxed);
    out.active_leases = stat_active_leases_.load(std::memory_order_relaxed);
    out.queued_fast = stat_queued_fast_.load(std::memory_order_relaxed);
    out.queued_slow = stat_queued_slow_.load(std::memory_order_relaxed);
    out.total_grants = stat_total_grants_.load(std::memory_order_relaxed);
    out.total_cancellations = stat_total_cancellations_.load(std::memory_order_relaxed);
    out.fast_skips_observed = stat_fast_skips_observed_.load(std::memory_order_relaxed);
    return SLC_OK;
}

} // namespace core
} // namespace sluice
