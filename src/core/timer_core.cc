#include "core/timer_core.h"

#include "core/abi_utils.h"
#include "core/fork_guard.h"
#include "core/internal_helpers.h"
#include "core/priority_pool.h"
#include "core/usdt_probes.h"
#include "core/worker_slot.h"

#include <atomic>
#include <cassert>
#include <cstddef>
#include <cstdint>
#include <new>

namespace sluice {
namespace core {

namespace {

constexpr size_t kTimerOptsBoundaries[] = {
    offsetof(slc_timer_options_t, abi_version) + sizeof(uint32_t),
    offsetof(slc_timer_options_t, cb_or_null) + sizeof(slc_timer_fire_fn_t),
    offsetof(slc_timer_options_t, cq_or_null) + sizeof(slc_cq_t),
    offsetof(slc_timer_options_t, flags) + sizeof(uint32_t),
    sizeof(slc_timer_options_t),
};

} // namespace

TimerCore::TimerCore(EngineCore* engine,
                     uint32_t obj_id,
                     uint64_t fork_gen,
                     slc_timer_fire_fn_t cb,
                     CompletionQueueCore* cq) noexcept
    : engine_(engine),
      obj_id_(obj_id),
      create_fork_gen_(fork_gen),
      cb_(cb),
      cq_(cq) {
    cq_node_.link.state.store(CompletionQueueCore::kIdle, std::memory_order_release);
}

bool TimerCore::is_fork_poisoned() const noexcept {
    return fork_guard_generation() != create_fork_gen_;
}

slc_err_t TimerCore::create(EngineCore* engine,
                          const slc_timer_options_t* opts,
                          TimerCore** out) noexcept {
    if (out != nullptr) {
        *out = nullptr;
    }
    if (engine == nullptr || opts == nullptr || out == nullptr) {
        return SLC_ERR_INVALID_ARG;
    }
    if (engine->is_fork_poisoned()) {
        return SLC_ERR_FORK_POISONED;
    }

    slc_timer_options_t local_opts{};
    local_opts.struct_size = static_cast<uint32_t>(sizeof(local_opts));
    local_opts.abi_version = SLC_ABI_VERSION_1_7;
    if (!copy_versioned_input_struct(opts, local_opts, kTimerOptsBoundaries)) {
        return SLC_ERR_ABI_MISMATCH;
    }
    if (local_opts.flags != 0u || local_opts.reserved0 != 0u) {
        return SLC_ERR_INVALID_ARG;
    }
    const bool has_cb = (local_opts.cb_or_null != nullptr);
    const bool has_cq = (local_opts.cq_or_null != nullptr);
    if (has_cb == has_cq) {
        /* cb_or_null and cq_or_null are mutually exclusive, and one must be supplied. */
        return SLC_ERR_INVALID_ARG;
    }

    auto* cq = reinterpret_cast<CompletionQueueCore*>(local_opts.cq_or_null);
    if (cq != nullptr && cq->is_fork_poisoned()) {
        return SLC_ERR_FORK_POISONED;
    }

    auto* timer = new (std::nothrow) TimerCore(
        engine, engine->alloc_obj_id(), engine->create_fork_gen(), local_opts.cb_or_null, cq);
    if (timer == nullptr) {
        return SLC_ERR_NO_MEM;
    }

    /* Hold a parent child handle BEFORE reserving a timer slot or registering into
     * EngineCore::timers_ (matching ByteGate/ResourceLane/Group/Committer) so a
     * concurrent EngineCore::destroy() cannot observe live_children_ == 0 while
     * this TimerCore is registered or rolling back. */
    engine->add_child_handle();
    struct ChildHandleGuard {
        EngineCore* eng;
        bool        active = true;
        ~ChildHandleGuard() noexcept {
            if (active) {
                eng->release_child_handle();
            }
        }
    } child_guard{engine};

    slc_err_t rc = engine->timer_heap().reserve_slot();
    if (rc != SLC_OK) {
        delete timer;
        return rc;
    }

    rc = engine->register_timer(timer);
    if (rc != SLC_OK) {
        engine->timer_heap().release_slot();
        delete timer;
        return rc;
    }

    child_guard.active = false;
    *out = timer;
    return SLC_OK;
}

slc_err_t TimerCore::arm_after_ms(uint64_t delay_ms, void* user_ctx, uint64_t user_tag) noexcept {
    if (is_fork_poisoned()) {
        return SLC_ERR_FORK_POISONED;
    }
    if ((tls_thread_context_flags() & SLC_THREAD_CTX_IN_WAKE_FN) != 0u) {
        return SLC_ERR_WOULD_DEADLOCK;
    }
    const uint64_t now_ns = timer_now_ns();
    const uint64_t delta_ns = ms_to_ns_sat(delay_ms);
    const uint64_t deadline_ns = saturating_add_u64(now_ns, delta_ns);
    return arm_at_ns(deadline_ns, user_ctx, user_tag);
}

slc_err_t TimerCore::arm_at_ns(uint64_t deadline_abs_ns, void* user_ctx, uint64_t user_tag) noexcept {
    if (is_fork_poisoned()) {
        return SLC_ERR_FORK_POISONED;
    }
    if ((tls_thread_context_flags() & SLC_THREAD_CTX_IN_WAKE_FN) != 0u) {
        return SLC_ERR_WOULD_DEADLOCK;
    }
    if (engine_->is_closing()) {
        return SLC_ERR_ENGINE_CLOSING;
    }

    LockGuard lk(mu_);
    if (closing_ || destroying_ || engine_->is_closing()) {
        return SLC_ERR_ENGINE_CLOSING;
    }
    if (armed_) {
        return SLC_ERR_BUSY;
    }
    if (cq_ != nullptr) {
        if (cq_->is_fork_poisoned()) {
            return SLC_ERR_FORK_POISONED;
        }
        uint32_t expected = CompletionQueueCore::kIdle;
        if (!cq_node_.link.state.compare_exchange_strong(
                expected, CompletionQueueCore::kArmed,
                std::memory_order_acq_rel, std::memory_order_acquire)) {
            return (expected == CompletionQueueCore::kArmed) ? SLC_ERR_BUSY : SLC_ERR_INTERNAL;
        }
        if (!cq_->try_add_binding()) {
            cq_node_.link.state.store(CompletionQueueCore::kIdle, std::memory_order_release);
            return SLC_ERR_ENGINE_CLOSING;
        }
    }

    uint64_t gen = ++arm_gen_;
    if (gen == 0u) {
        gen = ++arm_gen_;
    }
    user_ctx_ = user_ctx;
    user_tag_ = user_tag;
    armed_ = true;
    if (engine_->trace_enabled(SLC_TRACE_MASK_ENGINE)) {
        const uint64_t tid = engine_->trace_next_ticket_id();
        trace_ticket_id_ = tid;
        emit_primitive_trace(engine_, SLC_TRACE_MASK_ENGINE, SLC_TRACE_EV_WAITING,
                             SLC_TRACE_PRIM_TIMER, obj_id_, 0u, 0u,
                             tid, 0u, user_tag,
                             SLC_PENDING, SLC_WAIT_REASON_NONE, SLC_WAKE_REASON_NONE,
                             SLC_CANCEL_SRC_NONE, 0xFFu, 0u);
    } else {
        trace_ticket_id_ = 0u;
    }
    SLUICE_USDT_PROBE3(timer_armed, obj_id_, deadline_abs_ns, user_tag);

    engine_->timer_heap().upsert_target_ns_nonblocking(
        this, TimerTargetKind::UserTimer, deadline_abs_ns, gen, &timer_heap_idx_);
    return SLC_OK;
}

slc_err_t TimerCore::cancel(bool* out_was_armed) noexcept {
    if (out_was_armed != nullptr) {
        *out_was_armed = false;
    }
    if (is_fork_poisoned()) {
        return SLC_ERR_FORK_POISONED;
    }
    if ((tls_thread_context_flags() & SLC_THREAD_CTX_IN_WAKE_FN) != 0u) {
        return SLC_ERR_WOULD_DEADLOCK;
    }

    LockGuard lk(mu_);
    if (!armed_) {
        return SLC_OK;
    }
    armed_ = false;
    ++arm_gen_;
    if (arm_gen_ == 0u) {
        ++arm_gen_;
    }
    const uint64_t tid = trace_ticket_id_;
    const uint64_t tag = user_tag_;
    trace_ticket_id_ = 0u;
    const uint64_t cause_id = emit_primitive_cancel_trigger(
        engine_, SLC_TRACE_PRIM_TIMER, obj_id_, 0u, 0u,
        tid, tag, SLC_ERR_CANCELLED, SLC_CANCEL_SRC_OP_CANCEL_API);
    if (engine_->trace_enabled(SLC_TRACE_MASK_ENGINE | SLC_TRACE_MASK_CANCEL)) {
        emit_primitive_trace(engine_, SLC_TRACE_MASK_ENGINE | SLC_TRACE_MASK_CANCEL,
                             SLC_TRACE_EV_CANCELLED, SLC_TRACE_PRIM_TIMER, obj_id_, 0u, 0u,
                             tid, cause_id, tag,
                             SLC_ERR_CANCELLED, SLC_WAIT_REASON_NONE, SLC_WAKE_REASON_NONE,
                             SLC_CANCEL_SRC_OP_CANCEL_API, 0xFFu, 0u);
    }
    SLUICE_USDT_PROBE3(timer_cancelled, obj_id_, tag, SLC_CANCEL_SRC_OP_CANCEL_API);
    engine_->timer_heap().disarm_target(this, TimerTargetKind::UserTimer, &timer_heap_idx_);
    if (cq_ != nullptr) {
        cq_node_.link.state.store(CompletionQueueCore::kIdle, std::memory_order_release);
        cq_->release_binding();
    }
    if (out_was_armed != nullptr) {
        *out_was_armed = true;
    }
    return SLC_OK;
}

slc_err_t TimerCore::destroy() noexcept {
    if (is_fork_poisoned()) {
        return SLC_ERR_FORK_POISONED;
    }
    if (EngineCore::in_any_worker_thread() || tls_in_any_sluice_callback()) {
        return SLC_ERR_WOULD_DEADLOCK;
    }

    {
        LockGuard lk(mu_);
        if (pending_close_dispatch_ > 0u || callback_inflight_ > 0u) {
            return SLC_ERR_BUSY;
        }
        if (!armed_ && cq_ != nullptr &&
            cq_node_.link.state.load(std::memory_order_acquire) == CompletionQueueCore::kArmed) {
            return SLC_ERR_BUSY;
        }
        if (armed_) {
            armed_ = false;
            ++arm_gen_;
            if (arm_gen_ == 0u) {
                ++arm_gen_;
            }
            const uint64_t tid = trace_ticket_id_;
            const uint64_t tag = user_tag_;
            trace_ticket_id_ = 0u;
            const uint64_t cause_id = emit_primitive_cancel_trigger(
                engine_, SLC_TRACE_PRIM_TIMER, obj_id_, 0u, 0u,
                tid, tag, SLC_ERR_CANCELLED, SLC_CANCEL_SRC_OP_CANCEL_API);
            if (engine_->trace_enabled(SLC_TRACE_MASK_ENGINE | SLC_TRACE_MASK_CANCEL)) {
                emit_primitive_trace(engine_, SLC_TRACE_MASK_ENGINE | SLC_TRACE_MASK_CANCEL,
                                     SLC_TRACE_EV_CANCELLED, SLC_TRACE_PRIM_TIMER, obj_id_, 0u, 0u,
                                     tid, cause_id, tag,
                                     SLC_ERR_CANCELLED, SLC_WAIT_REASON_NONE, SLC_WAKE_REASON_NONE,
                                     SLC_CANCEL_SRC_OP_CANCEL_API, 0xFFu, 0u);
            }
            SLUICE_USDT_PROBE3(timer_cancelled, obj_id_, tag, SLC_CANCEL_SRC_OP_CANCEL_API);
            engine_->timer_heap().disarm_target(this, TimerTargetKind::UserTimer, &timer_heap_idx_);
            if (cq_ != nullptr) {
                cq_node_.link.state.store(CompletionQueueCore::kIdle, std::memory_order_release);
                cq_->release_binding();
            }
        }
        closing_ = true;
        destroying_ = true;
    }

    engine_->unregister_timer(this);
    engine_->timer_heap().cancel_target_sync(this, TimerTargetKind::UserTimer, &timer_heap_idx_);
    engine_->timer_heap().release_slot();
    engine_->release_child_handle();
    delete this;
    return SLC_OK;
}

void TimerCore::on_timer_fire(uint64_t fired_gen, TimerFireInfo& out) noexcept {
    out = TimerFireInfo{};
    LockGuard lk(mu_);
    if (!armed_ || closing_ || destroying_ || fired_gen != arm_gen_) {
        return;
    }
    armed_ = false;
    const uint64_t tid = trace_ticket_id_;
    trace_ticket_id_ = 0u;
    if (engine_->trace_enabled(SLC_TRACE_MASK_ENGINE)) {
        emit_primitive_trace(engine_, SLC_TRACE_MASK_ENGINE, SLC_TRACE_EV_WOKEN,
                             SLC_TRACE_PRIM_TIMER, obj_id_, 0u, 0u,
                             tid, 0u, user_tag_,
                             SLC_OK, SLC_WAIT_REASON_NONE, SLC_WAKE_REASON_NONE,
                             SLC_CANCEL_SRC_NONE, 0xFFu, 0u);
    }
    SLUICE_USDT_PROBE3(timer_fired, obj_id_, user_tag_, SLC_OK);
    if (cb_ != nullptr) {
        ++callback_inflight_;
    }
    out.should_dispatch = true;
    out.timer = this;
    out.cb = cb_;
    out.cq = cq_;
    out.user_ctx = user_ctx_;
    out.user_tag = user_tag_;
    out.ec = SLC_OK;
    if (cq_ != nullptr) {
        cq_node_.link.kind = SLC_CQ_EVENT_TIMER;
        cq_node_.link.next.store(nullptr, std::memory_order_relaxed);
        cq_node_.op_ec = static_cast<int32_t>(SLC_OK);
        cq_node_.leaf_rc = static_cast<int32_t>(SLC_OK);
        cq_node_.user_ctx = user_ctx_;
        cq_node_.user_tag = user_tag_;
        cq_node_.aux_ptr = nullptr;
        out.cq_node = &cq_node_;
    }
}

void TimerCore::on_timer_callback_done() noexcept {
    LockGuard lk(mu_);
    assert(callback_inflight_ > 0u);
    if (callback_inflight_ > 0u) {
        --callback_inflight_;
    }
}

void TimerCore::on_engine_closing(TimerCore*& claimed_head, TimerCore*& claimed_tail,
                                  uint64_t close_cause_id) noexcept {
    LockGuard lk(mu_);
    closing_ = true;
    if (!armed_) {
        return;
    }
    armed_ = false;
    ++arm_gen_;
    if (arm_gen_ == 0u) {
        ++arm_gen_;
    }
    const uint64_t tid = trace_ticket_id_;
    trace_ticket_id_ = 0u;
    if (engine_->trace_enabled(SLC_TRACE_MASK_ENGINE | SLC_TRACE_MASK_CANCEL)) {
        emit_primitive_trace(engine_, SLC_TRACE_MASK_ENGINE | SLC_TRACE_MASK_CANCEL,
                             SLC_TRACE_EV_CANCELLED, SLC_TRACE_PRIM_TIMER, obj_id_, 0u, 0u,
                             tid, close_cause_id, user_tag_,
                             SLC_ERR_ENGINE_CLOSING, SLC_WAIT_REASON_NONE, SLC_WAKE_REASON_NONE,
                             SLC_CANCEL_SRC_ENGINE_CLOSING, 0xFFu, 0u);
    }
    SLUICE_USDT_PROBE3(timer_cancelled, obj_id_, user_tag_, SLC_CANCEL_SRC_ENGINE_CLOSING);
    pending_close_dispatch_ = 1u;
    closing_user_ctx_ = user_ctx_;
    closing_user_tag_ = user_tag_;
    closing_next_ = nullptr;
    if (claimed_tail != nullptr) {
        claimed_tail->closing_next_ = this;
    } else {
        claimed_head = this;
    }
    claimed_tail = this;
}

bool TimerCore::finish_claimed_closing_dispatch(CqNode*& cq_batch_head,
                                                CqNode*& cq_batch_tail) noexcept {
    const uint64_t saved_fork_gen = create_fork_gen_;
    if (cq_ != nullptr) {
        cq_node_.link.kind = SLC_CQ_EVENT_TIMER;
        cq_node_.link.next.store(nullptr, std::memory_order_relaxed);
        cq_node_.op_ec = static_cast<int32_t>(SLC_ERR_ENGINE_CLOSING);
        cq_node_.leaf_rc = static_cast<int32_t>(SLC_OK);
        cq_node_.user_ctx = closing_user_ctx_;
        cq_node_.user_tag = closing_user_tag_;
        cq_node_.aux_ptr = cq_;
        if (cq_batch_tail != nullptr) {
            cq_batch_tail->link.next.store(reinterpret_cast<CqLink*>(&cq_node_),
                                           std::memory_order_relaxed);
        } else {
            cq_batch_head = &cq_node_;
        }
        cq_batch_tail = &cq_node_;
        LockGuard lk(mu_);
        pending_close_dispatch_ = 0u;
        return true;
    }

    if (cb_ != nullptr) {
        cb_(closing_user_ctx_, SLC_ERR_ENGINE_CLOSING, closing_user_tag_);
        if (fork_guard_generation() != saved_fork_gen) {
            return false;
        }
    }
    LockGuard lk(mu_);
    pending_close_dispatch_ = 0u;
    return true;
}

} // namespace core
} // namespace sluice
