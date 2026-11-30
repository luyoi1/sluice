#include "core/group_core.h"

#include "core/priority_pool.h"

#include <algorithm>
#include <new>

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
    if (engine->is_closing()) {
        engine->release_child_handle();
        delete grp;
        return SLC_ERR_ENGINE_CLOSING;
    }
    *out = grp;
    return SLC_OK;
}

void GroupCore::record_cancel_locked(uint32_t from_ordinal, slc_err_t reason) noexcept {
    cancel_active_ = true;
    cancel_from_ordinal_ = std::min(cancel_from_ordinal_, from_ordinal);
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

slc_err_t GroupCore::submit(uint32_t ordinal, slc_priority_t prio,
                            slc_gate_t release_gate_or_null, slc_lease_token_t lease_to_release,
                            slc_work_fn_t fn, void* task_ctx,
                            void (*destroy_ctx)(void*)) noexcept {
    const bool pass_raw = (prio & SLC_PRIO_FLAG_SCOPED_SLOT) == 0;
    const slc_priority_t base_prio = static_cast<slc_priority_t>(prio & ~SLC_PRIO_FLAG_SCOPED_SLOT);
    if (fn == nullptr || base_prio > SLC_PRIO_P2_INGRESS) {
        return SLC_ERR_INVALID_ARG;
    }
    if (release_gate_or_null != nullptr || lease_to_release != 0) {
        /* ByteGate release integration lands in Week 2 */
        return SLC_ERR_INTERNAL;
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
            return (has_term_reason_ && term_reason_ == SLC_ERR_TIMEOUT)
                ? SLC_ERR_TIMEOUT
                : SLC_ERR_CANCELLED;
        }
        ++active_tickets_;
    }

    slc_err_t post_rc = engine_->post(base_prio, lane_cls_, fn, task_ctx, destroy_ctx, this, ordinal, pass_raw);
    if (post_rc != SLC_OK) {
        LockGuard lk(mu_);
        --active_tickets_;
        if (state_ == State::Sealed && active_tickets_ == 0) {
            state_ = State::Drained;
            drained_cv_.notify_all();
        }
        return post_rc;
    }
    return SLC_OK;
}

slc_err_t GroupCore::seal() noexcept {
    if (engine_->is_fork_poisoned()) {
        return SLC_ERR_FORK_POISONED;
    }
    LockGuard lk(mu_);
    if (state_ == State::Open) {
        state_ = State::Sealed;
        if (active_tickets_ == 0) {
            state_ = State::Drained;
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
    }
    if (state_ == State::Sealed && active_tickets_ == 0) {
        state_ = State::Drained;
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
            if (active_tickets_ == 0) {
                state_ = State::Drained;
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
                        record_cancel_locked(0u, poll_rc);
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
    LockGuard lk(mu_);
    record_cancel_locked(from_ordinal, reason);
    return SLC_OK;
}

slc_err_t GroupCore::report_error(uint32_t failing_ordinal, slc_err_t err) noexcept {
    if (engine_->is_fork_poisoned()) {
        return SLC_ERR_FORK_POISONED;
    }
    if (err >= 0 || err == SLC_ERR_CANCELLED) {
        return SLC_ERR_INVALID_ARG;
    }
    LockGuard lk(mu_);
    if (!has_task_err_ || failing_ordinal < min_err_ord_) {
        has_task_err_ = true;
        min_err_ord_ = failing_ordinal;
        min_err_ = err;
    }
    if (failing_ordinal < UINT32_MAX) {
        cancel_active_ = true;
        cancel_from_ordinal_ = std::min(cancel_from_ordinal_, failing_ordinal + 1u);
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
    engine_->release_child_handle();
    delete this;
    return SLC_OK;
}

} // namespace core
} // namespace sluice
