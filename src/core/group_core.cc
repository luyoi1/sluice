#include "core/group_core.h"

#include "core/byte_gate.h"
#include "core/priority_pool.h"
#include "core/resource_lane.h"

#include <algorithm>
#include <new>

#if defined(SLUICE_ENABLE_TEST_HOOKS)
#if defined(__APPLE__)
#define SLUICE_WEAK_HOOK __attribute__((weak_import))
#else
#define SLUICE_WEAK_HOOK __attribute__((weak))
#endif
extern "C" SLUICE_WEAK_HOOK void sluice_test_on_group_cancel_pass1_step(void);
extern "C" SLUICE_WEAK_HOOK void sluice_test_on_group_cancel_watermark_published(
    void* grp, uint64_t watermark);
#endif

namespace sluice {
namespace core {

namespace {

inline uint64_t saturating_add_ms(uint64_t now_ms, uint64_t delta_ms) noexcept {
    return (delta_ms > UINT64_MAX - now_ms) ? UINT64_MAX : (now_ms + delta_ms);
}

} // namespace

GroupCore::GroupCore(EngineCore* engine, slc_lane_class_t cls, uint64_t soft_deadline_ms) noexcept
    : engine_(engine),
      lane_cls_(cls),
      soft_deadline_ms_(soft_deadline_ms),
      deadline_abs_ms_(soft_deadline_ms > 0 ? saturating_add_ms(monotonic_now_ms(), soft_deadline_ms) : 0) {}

slc_err_t GroupCore::create(EngineCore* engine, slc_lane_class_t cls,
                            uint64_t soft_deadline_ms, GroupCore** out) noexcept {
    if (engine == nullptr || out == nullptr || cls > SLC_LANE_SLOW) {
        return SLC_ERR_INVALID_ARG;
    }
    *out = nullptr;
    if (engine->is_fork_poisoned()) {
        return SLC_ERR_FORK_POISONED;
    }
    if (engine->is_closing()) {
        return SLC_ERR_ENGINE_CLOSING;
    }

    auto* grp = new (std::nothrow) GroupCore(engine, cls, soft_deadline_ms);
    if (grp == nullptr) {
        return SLC_ERR_NO_MEM;
    }
    engine->add_child_handle();
    if (!engine->register_group(grp)) {
        engine->release_child_handle();
        delete grp;
        return SLC_ERR_ENGINE_CLOSING;
    }

    if (soft_deadline_ms > 0u) {
        slc_err_t trc = engine->timer_heap().schedule(grp->deadline_abs_ms_, grp, &grp->timer_id_);
        if (trc != SLC_OK) {
            engine->unregister_group(grp);
            engine->release_child_handle();
            delete grp;
            return trc;
        }
        if (engine->is_closing()) {
            engine->timer_heap().cancel(grp->timer_id_);
            engine->unregister_group(grp);
            engine->release_child_handle();
            delete grp;
            return SLC_ERR_ENGINE_CLOSING;
        }
    }

    *out = grp;
    return SLC_OK;
}

void GroupCore::publish_cancel_watermark_locked(uint32_t from_ordinal, slc_err_t reason) noexcept {
    if (reason >= 0) {
        reason = SLC_ERR_CANCELLED;
    }
    const slc_err_t effective_reason =
        (has_term_reason_ && term_reason_ < 0) ? term_reason_ : reason;
    cancel_reason_.store(static_cast<int32_t>(effective_reason), std::memory_order_release);

    const uint64_t new_ord = static_cast<uint64_t>(from_ordinal);
    uint64_t cur = cancel_watermark_.load(std::memory_order_relaxed);
    bool updated = false;
    while (new_ord < cur) {
        if (cancel_watermark_.compare_exchange_weak(
                cur, new_ord, std::memory_order_release, std::memory_order_relaxed)) {
            updated = true;
            break;
        }
    }
#if defined(SLUICE_ENABLE_TEST_HOOKS)
    if (updated && sluice_test_on_group_cancel_watermark_published != nullptr) {
        sluice_test_on_group_cancel_watermark_published(this, new_ord);
    }
#else
    (void)updated;
#endif
}

void GroupCore::record_cancel_locked(uint32_t from_ordinal, slc_err_t reason) noexcept {
    cancel_active_ = true;
    cancel_from_ordinal_ = std::min(cancel_from_ordinal_, from_ordinal);
    stat_cancel_active_.store(1u, std::memory_order_relaxed);
    stat_cancel_from_ordinal_.store(cancel_from_ordinal_, std::memory_order_relaxed);
    if (!has_term_reason_) {
        has_term_reason_ = true;
        term_ord_ = cancel_from_ordinal_;
        term_reason_ = reason;
    } else {
        term_ord_ = cancel_from_ordinal_;
        if (reason == SLC_ERR_TIMEOUT && term_reason_ != SLC_ERR_TIMEOUT) {
            term_reason_ = SLC_ERR_TIMEOUT;
        }
    }
    publish_cancel_watermark_locked(from_ordinal, reason);
}

void GroupCore::check_deadline_at_locked(uint64_t now_ms) noexcept {
    if (soft_deadline_ms_ > 0 && state_ != State::Drained) {
        if (now_ms >= deadline_abs_ms_) {
            record_cancel_locked(0u, SLC_ERR_TIMEOUT);
        }
    }
}

void GroupCore::check_deadline_locked() noexcept {
    if (soft_deadline_ms_ > 0 && state_ != State::Drained) {
        check_deadline_at_locked(monotonic_now_ms());
    }
}

bool GroupCore::is_cancelled_at_locked(uint32_t ordinal, slc_err_t* out_err) noexcept {
    check_deadline_locked();
    if (cancel_active_ && ordinal >= cancel_from_ordinal_) {
        if (out_err != nullptr) {
            *out_err = (has_term_reason_ && term_reason_ < 0)
                ? term_reason_
                : SLC_ERR_CANCELLED;
        }
        return true;
    }
    return false;
}

void GroupCore::link_pending_op_locked(OpState* op) noexcept {
    op->grp_prev = pending_ops_tail_;
    op->grp_next = nullptr;
    if (pending_ops_tail_ != nullptr) {
        pending_ops_tail_->grp_next = op;
    } else {
        pending_ops_head_ = op;
    }
    pending_ops_tail_ = op;
    op->grp_linked = true;
    op->grp_cancel_sent = false;
    ++in_flight_group_ops_;
    stat_pending_ops_.store(in_flight_group_ops_, std::memory_order_relaxed);
}

void GroupCore::unlink_pending_op(OpState* op) noexcept {
    LockGuard lk(mu_);
    if (!op->grp_linked) {
        return;
    }
    if (op->grp_prev != nullptr) {
        op->grp_prev->grp_next = op->grp_next;
    } else if (pending_ops_head_ == op) {
        pending_ops_head_ = op->grp_next;
    }
    if (op->grp_next != nullptr) {
        op->grp_next->grp_prev = op->grp_prev;
    } else if (pending_ops_tail_ == op) {
        pending_ops_tail_ = op->grp_prev;
    }
    op->grp_prev = nullptr;
    op->grp_next = nullptr;
    op->grp_linked = false;
    if (in_flight_group_ops_ > 0u) {
        --in_flight_group_ops_;
        stat_pending_ops_.store(in_flight_group_ops_, std::memory_order_relaxed);
    }
    if (in_flight_group_ops_ == 0u && state_ == State::Drained) {
        drained_cv_.notify_all();
    }
}

void GroupCore::cancel_matching_ops_locked(uint32_t from_ordinal, slc_err_t reason,
                                           OpState*& batch_head, OpState*& batch_tail) noexcept {
    /* Publish the atomic cancel watermark BEFORE Pass 1 so any concurrent Gate/Lane
     * release() -> drain_fifo_locked() between Pass 1 steps observes the cancellation
     * and cancels covered ops instead of granting them. */
    publish_cancel_watermark_locked(from_ordinal, reason);

    /* Holding GroupCore::mu_ while acquiring Gate::mu_ / Lane::mu_ strictly obeys
     * the global acyclic partial order: GroupCore::mu_ -> Gate::mu_ / Lane::mu_.
     * Pass 1 removes all matching queued ops from their Gate/Lane FIFOs atomically before
     * Pass 2 drains each affected Gate/Lane once, preventing mid-loop grants to same-group ops. */
    OpState* cur = pending_ops_head_;
    while (cur != nullptr) {
        OpState* next = cur->grp_next;
        if (cur->ordinal >= from_ordinal && !cur->grp_cancel_sent) {
            cur->grp_cancel_sent = true;
            if (cur->owner_kind == OpOwnerKind::ByteGate && cur->owner != nullptr) {
                cur->grp_drain_check = static_cast<ByteGateCore*>(cur->owner)->cancel_op_from_group(
                    cur, reason, batch_head, batch_tail);
            } else if (cur->owner_kind == OpOwnerKind::ResourceLane && cur->owner != nullptr) {
                cur->grp_drain_check =
                    static_cast<ResourceLaneCore*>(cur->owner)->cancel_op_from_group(
                        cur, reason, batch_head, batch_tail);
            }
#if defined(SLUICE_ENABLE_TEST_HOOKS)
            if (cur->grp_drain_check && sluice_test_on_group_cancel_pass1_step != nullptr) {
                sluice_test_on_group_cancel_pass1_step();
            }
#endif
        }
        cur = next;
    }

    cur = pending_ops_head_;
    while (cur != nullptr) {
        OpState* next = cur->grp_next;
        if (cur->grp_drain_check) {
            cur->grp_drain_check = false;
            if (cur->owner_kind == OpOwnerKind::ByteGate && cur->owner != nullptr) {
                static_cast<ByteGateCore*>(cur->owner)->drain_after_group_cancel(
                    batch_head, batch_tail);
            } else if (cur->owner_kind == OpOwnerKind::ResourceLane && cur->owner != nullptr) {
                static_cast<ResourceLaneCore*>(cur->owner)->drain_after_group_cancel(
                    batch_head, batch_tail);
            }
        }
        cur = next;
    }
}

void GroupCore::on_soft_timeout() noexcept {
    OpState* batch_head = nullptr;
    OpState* batch_tail = nullptr;
    {
        LockGuard lk(mu_);
        if (state_ == State::Drained) {
            return;
        }
        record_cancel_locked(0u, SLC_ERR_TIMEOUT);
        cancel_matching_ops_locked(0u, SLC_ERR_TIMEOUT, batch_head, batch_tail);
        drained_cv_.notify_all();
    }
    if (batch_head != nullptr) {
        dispatch_op_batch(batch_head, batch_tail);
    }
}

void GroupCore::on_engine_closing(OpState*& batch_head, OpState*& batch_tail) noexcept {
    LockGuard lk(mu_);
    if (state_ != State::Drained) {
        record_cancel_locked(0u, SLC_ERR_ENGINE_CLOSING);
        cancel_matching_ops_locked(0u, SLC_ERR_ENGINE_CLOSING, batch_head, batch_tail);
    }
    drained_cv_.notify_all();
}

slc_err_t GroupCore::submit(uint32_t ordinal, slc_priority_t prio,
                            slc_gate_t release_gate_or_null, slc_lease_token_t lease_to_release,
                            slc_work_fn_t fn, void* task_ctx,
                            void (*destroy_ctx)(void*)) noexcept {
    const bool pass_raw = (prio & SLC_PRIO_FLAG_SCOPED_SLOT) == 0;
    const slc_priority_t base_prio = static_cast<slc_priority_t>(prio & ~SLC_PRIO_FLAG_SCOPED_SLOT);
    if (fn == nullptr || base_prio > SLC_PRIO_P2_INGRESS) {
        return SLC_ERR_INVALID_ARG;
    }
    if ((release_gate_or_null == nullptr) != (lease_to_release == 0u)) {
        return SLC_ERR_INVALID_ARG;
    }
    ByteGateCore* release_gate = reinterpret_cast<ByteGateCore*>(release_gate_or_null);
    if (release_gate != nullptr && release_gate->engine() != engine_) {
        return SLC_ERR_INVALID_ARG;
    }
    if (engine_->is_fork_poisoned()) {
        return SLC_ERR_FORK_POISONED;
    }

    {
        LockGuard lk(mu_);
        check_deadline_locked();
        if (state_ != State::Open) {
            return SLC_ERR_BUSY;
        }
        if (cancel_active_ && ordinal >= cancel_from_ordinal_) {
            return (has_term_reason_ && term_reason_ < 0)
                ? term_reason_
                : SLC_ERR_CANCELLED;
        }
        ++active_tickets_;
        stat_active_tickets_.store(active_tickets_, std::memory_order_relaxed);
    }

    slc_err_t post_rc = engine_->post(base_prio, lane_cls_, fn, task_ctx, destroy_ctx,
                                      this, ordinal, pass_raw, false,
                                      release_gate, lease_to_release);
    if (post_rc != SLC_OK) {
        LockGuard lk(mu_);
        --active_tickets_;
        stat_active_tickets_.store(active_tickets_, std::memory_order_relaxed);
        if (state_ == State::Sealed && active_tickets_ == 0) {
            state_ = State::Drained;
            stat_state_.store(static_cast<uint32_t>(state_), std::memory_order_relaxed);
            drained_cv_.notify_all();
        }
        return post_rc;
    }
    stat_submitted_tasks_.fetch_add(1u, std::memory_order_relaxed);
    return SLC_OK;
}

slc_err_t GroupCore::seal() noexcept {
    if (engine_->is_fork_poisoned()) {
        return SLC_ERR_FORK_POISONED;
    }
    LockGuard lk(mu_);
    if (state_ == State::Open) {
        state_ = State::Sealed;
        stat_state_.store(static_cast<uint32_t>(state_), std::memory_order_relaxed);
        if (active_tickets_ == 0) {
            state_ = State::Drained;
            stat_state_.store(static_cast<uint32_t>(state_), std::memory_order_relaxed);
            drained_cv_.notify_all();
        }
    }
    return SLC_OK;
}

bool GroupCore::try_begin_task(uint32_t ordinal) noexcept {
    LockGuard lk(mu_);
    check_deadline_locked();
    if (cancel_active_ && ordinal >= cancel_from_ordinal_) {
        return false;
    }
    return true;
}

void GroupCore::finish_task() noexcept {
    LockGuard lk(mu_);
    if (active_tickets_ > 0) {
        --active_tickets_;
        stat_active_tickets_.store(active_tickets_, std::memory_order_relaxed);
    }
    stat_completed_tasks_.fetch_add(1u, std::memory_order_relaxed);
    if (state_ == State::Sealed && active_tickets_ == 0) {
        state_ = State::Drained;
        stat_state_.store(static_cast<uint32_t>(state_), std::memory_order_relaxed);
        drained_cv_.notify_all();
    }
}

slc_err_t GroupCore::wait_sync(slc_caller_poll_fn_t poll_or_null, void* poll_ctx) noexcept {
    if (engine_->is_fork_poisoned()) {
        return SLC_ERR_FORK_POISONED;
    }

    {
        LockGuard lk(mu_);
        if (state_ == State::Drained) {
            return SLC_OK;
        }
        /* Calling wait_sync from a worker thread of the SAME engine before Drained risks deadlock;
         * workers of a DIFFERENT engine are allowed to wait without false-positive deadlock error. */
        if (engine_->in_worker_thread()) {
            return SLC_ERR_WOULD_DEADLOCK;
        }
        if (state_ == State::Open) {
            state_ = State::Sealed;
            stat_state_.store(static_cast<uint32_t>(state_), std::memory_order_relaxed);
            if (active_tickets_ == 0) {
                state_ = State::Drained;
                stat_state_.store(static_cast<uint32_t>(state_), std::memory_order_relaxed);
                drained_cv_.notify_all();
                return SLC_OK;
            }
        }

        for (;;) {
            const uint64_t now = monotonic_now_ms();
            check_deadline_at_locked(now);
            if (state_ == State::Drained) {
                return SLC_OK;
            }
            const bool deadline_pending = (soft_deadline_ms_ > 0 && now < deadline_abs_ms_);
            if (poll_or_null != nullptr || deadline_pending) {
                uint64_t next_wake = deadline_abs_ms_;
                if (poll_or_null != nullptr) {
                    next_wake = saturating_add_ms(now, 10u);
                    if (deadline_pending && deadline_abs_ms_ < next_wake) {
                        next_wake = deadline_abs_ms_;
                    }
                }
                (void)drained_cv_.wait_until_ms(mu_, next_wake);
                if (state_ == State::Drained) {
                    return SLC_OK;
                }
                if (poll_or_null != nullptr) {
                    mu_.unlock();
                    slc_err_t poll_rc = poll_or_null(poll_ctx);
                    mu_.lock();
                    if (poll_rc < 0) {
                        OpState* batch_head = nullptr;
                        OpState* batch_tail = nullptr;
                        record_cancel_locked(0u, poll_rc);
                        cancel_matching_ops_locked(0u, poll_rc, batch_head, batch_tail);
                        if (batch_head != nullptr) {
                            mu_.unlock();
                            dispatch_op_batch(batch_head, batch_tail);
                            mu_.lock();
                        }
                    }
                }
            } else {
                drained_cv_.wait(mu_);
            }
        }
    }
}

slc_err_t GroupCore::request_cancel(uint32_t from_ordinal, slc_err_t reason) noexcept {
    if (engine_->is_fork_poisoned()) {
        return SLC_ERR_FORK_POISONED;
    }
    if (reason >= 0) {
        reason = SLC_ERR_CANCELLED;
    }
    OpState* batch_head = nullptr;
    OpState* batch_tail = nullptr;
    {
        LockGuard lk(mu_);
        record_cancel_locked(from_ordinal, reason);
        cancel_matching_ops_locked(from_ordinal, reason, batch_head, batch_tail);
        drained_cv_.notify_all();
    }
    if (batch_head != nullptr) {
        dispatch_op_batch(batch_head, batch_tail);
    }
    return SLC_OK;
}

slc_err_t GroupCore::report_error(uint32_t failing_ordinal, slc_err_t err) noexcept {
    if (engine_->is_fork_poisoned()) {
        return SLC_ERR_FORK_POISONED;
    }
    if (err >= 0 || err == SLC_ERR_CANCELLED) {
        return SLC_ERR_INVALID_ARG;
    }
    OpState* batch_head = nullptr;
    OpState* batch_tail = nullptr;
    {
        LockGuard lk(mu_);
        if (!has_task_err_ || failing_ordinal < min_err_ord_) {
            has_task_err_ = true;
            stat_has_task_err_.store(1u, std::memory_order_relaxed);
            min_err_ord_ = failing_ordinal;
            min_err_ = err;
        }
        if (failing_ordinal < UINT32_MAX) {
            cancel_active_ = true;
            cancel_from_ordinal_ = std::min(cancel_from_ordinal_, failing_ordinal + 1u);
            stat_cancel_active_.store(1u, std::memory_order_relaxed);
            stat_cancel_from_ordinal_.store(cancel_from_ordinal_, std::memory_order_relaxed);
            cancel_matching_ops_locked(failing_ordinal + 1u, SLC_ERR_CANCELLED,
                                       batch_head, batch_tail);
        }
    }
    if (batch_head != nullptr) {
        dispatch_op_batch(batch_head, batch_tail);
    }
    return SLC_OK;
}

slc_err_t GroupCore::min_error(uint32_t* out_ord, slc_err_t* out_err) const noexcept {
    if (engine_->is_fork_poisoned()) {
        return SLC_ERR_FORK_POISONED;
    }
    if (out_err == nullptr) {
        return SLC_ERR_INVALID_ARG;
    }
    LockGuard lk(mu_);
    if (has_task_err_) {
        if (out_ord != nullptr) {
            *out_ord = min_err_ord_;
        }
        *out_err = min_err_;
    } else if (has_term_reason_) {
        if (out_ord != nullptr) {
            *out_ord = term_ord_;
        }
        *out_err = term_reason_;
    } else {
        if (out_ord != nullptr) {
            *out_ord = 0;
        }
        *out_err = SLC_OK;
    }
    return SLC_OK;
}

slc_err_t GroupCore::destroy() noexcept {
    if (engine_->is_fork_poisoned()) {
        return SLC_ERR_FORK_POISONED;
    }
    slc_err_t rc = wait_sync(nullptr, nullptr);
    if (rc != SLC_OK) {
        return rc;
    }

    if (timer_id_ != 0u) {
        engine_->timer_heap().cancel(timer_id_);
        timer_id_ = 0u;
    }

    OpState* batch_head = nullptr;
    OpState* batch_tail = nullptr;
    {
        LockGuard lk(mu_);
        if (in_flight_group_ops_ > 0u) {
            cancel_matching_ops_locked(0u, SLC_ERR_CANCELLED, batch_head, batch_tail);
        }
    }
    if (batch_head != nullptr) {
        dispatch_op_batch(batch_head, batch_tail);
    }
    {
        LockGuard lk(mu_);
        while (in_flight_group_ops_ > 0u) {
            drained_cv_.wait(mu_);
        }
    }

    engine_->unregister_group(this);
    engine_->release_child_handle();
    delete this;
    return SLC_OK;
}

slc_err_t GroupCore::get_stats(slc_group_stats_t& out) const noexcept {
    static_assert(static_cast<uint32_t>(State::Open) == SLC_GROUP_STATE_OPEN,
                  "SLC_GROUP_STATE_OPEN mismatch");
    static_assert(static_cast<uint32_t>(State::Sealed) == SLC_GROUP_STATE_SEALED,
                  "SLC_GROUP_STATE_SEALED mismatch");
    static_assert(static_cast<uint32_t>(State::Drained) == SLC_GROUP_STATE_DRAINED,
                  "SLC_GROUP_STATE_DRAINED mismatch");
    static_assert(std::atomic<uint32_t>::is_always_lock_free,
                  "uint32_t stats atomic must be lock-free");
    static_assert(std::atomic<uint64_t>::is_always_lock_free,
                  "uint64_t stats atomic must be lock-free");
    if (engine_->is_fork_poisoned()) {
        return SLC_ERR_FORK_POISONED;
    }
    out.state = stat_state_.load(std::memory_order_relaxed);
    out.cancel_active = stat_cancel_active_.load(std::memory_order_relaxed);
    out.cancel_from_ordinal = stat_cancel_from_ordinal_.load(std::memory_order_relaxed);
    out.has_task_err = stat_has_task_err_.load(std::memory_order_relaxed);
    out.active_tickets = stat_active_tickets_.load(std::memory_order_relaxed);
    out.pending_ops = stat_pending_ops_.load(std::memory_order_relaxed);
    /* Read completed_tasks before submitted_tasks to minimize inverted transient diffs */
    out.completed_tasks = stat_completed_tasks_.load(std::memory_order_relaxed);
    out.submitted_tasks = stat_submitted_tasks_.load(std::memory_order_relaxed);
    return SLC_OK;
}

} // namespace core
} // namespace sluice
