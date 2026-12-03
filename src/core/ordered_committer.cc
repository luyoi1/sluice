#include "core/ordered_committer.h"

#include "core/priority_pool.h"
#include "core/test_hooks.h"
#include "core/timer_heap.h"
#include "core/worker_slot.h"

#include <algorithm>
#include <new>

#if defined(SLUICE_ENABLE_TEST_HOOKS)
SLUICE_DECLARE_TEST_HOOK(void, sluice_test_on_committer_before_post, (void))
SLUICE_DECLARE_TEST_HOOK(void, sluice_test_on_committer_wait_enter, (void))
#endif

namespace sluice {
namespace core {

OrderedCommitterCore::OrderedCommitterCore(EngineCore* engine, uint32_t total_items,
                                           uint32_t window_size, slc_commit_sink_fn_t sink_fn,
                                           void (*destroy_artifact)(void*), void* sink_ctx) noexcept
    : engine_(engine),
      total_items_(total_items),
      window_size_(window_size),
      sink_fn_(sink_fn),
      destroy_artifact_(destroy_artifact),
      sink_ctx_(sink_ctx) {}

OrderedCommitterCore::~OrderedCommitterCore() noexcept {
    delete[] slots_;
    slots_ = nullptr;
}

slc_err_t OrderedCommitterCore::create(EngineCore* engine, uint32_t total_items,
                                       uint32_t max_reorder_window, slc_commit_sink_fn_t sink_fn,
                                       void (*destroy_artifact)(void*), void* sink_ctx,
                                       OrderedCommitterCore** out) noexcept {
    if (out != nullptr) {
        *out = nullptr;
    }
    if (engine == nullptr || out == nullptr || total_items == 0u ||
        max_reorder_window == 0u || sink_fn == nullptr) {
        return SLC_ERR_INVALID_ARG;
    }
    if (engine->is_fork_poisoned()) {
        return SLC_ERR_FORK_POISONED;
    }
    if (engine->is_closing()) {
        return SLC_ERR_ENGINE_CLOSING;
    }

    const uint32_t win = std::min(total_items, max_reorder_window);
    auto* comm = new (std::nothrow) OrderedCommitterCore(
        engine, total_items, win, sink_fn, destroy_artifact, sink_ctx);
    if (comm == nullptr) {
        return SLC_ERR_NO_MEM;
    }
    comm->slots_ = new (std::nothrow) Slot[win];
    if (comm->slots_ == nullptr) {
        delete comm;
        return SLC_ERR_NO_MEM;
    }

    engine->add_child_handle();
    const slc_err_t reg_rc = engine->register_committer(comm);
    if (reg_rc != SLC_OK) {
        engine->release_child_handle();
        delete comm;
        return reg_rc;
    }
    *out = comm;
    return SLC_OK;
}

slc_err_t OrderedCommitterCore::compute_done_ec_locked() const noexcept {
    if (failed_) {
        return err_;
    }
    if (closing_ && next_commit_ord_ < total_items_) {
        return SLC_ERR_ENGINE_CLOSING;
    }
    return SLC_OK;
}

CqNode* OrderedCommitterCore::take_notify_if_done_locked(CompletionQueueCore** out_cq) noexcept {
    if (done_ && notify_node_ != nullptr) {
        CqNode* n = notify_node_;
        CompletionQueueCore* cq = notify_cq_;
        n->link.kind = SLC_CQ_EVENT_COMMITTER_DONE;
        n->op_ec = static_cast<int32_t>(compute_done_ec_locked());
        n->leaf_rc = static_cast<int32_t>(SLC_OK);
        n->user_ctx = notify_ctx_;
        n->user_tag = notify_tag_;
        n->aux_ptr = cq;
        notify_node_ = nullptr;
        notify_cq_ = nullptr;
        notify_ctx_ = nullptr;
        notify_tag_ = 0u;
        if (out_cq != nullptr) {
            *out_cq = cq;
        }
        return n;
    }
    return nullptr;
}

slc_err_t OrderedCommitterCore::submit(uint32_t ordinal, void* artifact) noexcept {
    if (engine_->is_fork_poisoned()) {
        return SLC_ERR_FORK_POISONED;
    }
    if (ordinal >= total_items_) {
        return SLC_ERR_INVALID_ARG;
    }
    if (tls_in_any_sluice_callback()) {
        return SLC_ERR_WOULD_DEADLOCK;
    }

    bool need_schedule = false;
    uint32_t slot_idx = 0;

    {
        LockGuard lk(mu_);
        const bool on_drain_cb_thread =
            drain_cb_active_ && platform_thread_id_equal(platform_current_thread_id(), drain_tid_);
        BlockedWorkerScope block_scope(EngineCore::current_worker_engine(), true);
        while (!failed_ && !closing_ && ordinal >= next_commit_ord_ &&
               (ordinal - next_commit_ord_) >= window_size_) {
            if (on_drain_cb_thread) {
                return SLC_ERR_WOULD_DEADLOCK;
            }
            if (EngineCore::in_any_worker_thread() && !engine_->in_worker_thread()) {
                return SLC_ERR_WOULD_DEADLOCK;
            }
            if (!block_scope.enter_if_needed()) {
                return SLC_ERR_WOULD_DEADLOCK;
            }
            ++waiters_;
#if defined(SLUICE_ENABLE_TEST_HOOKS)
            if (auto fn = SLUICE_GET_TEST_HOOK(sluice_test_on_committer_wait_enter); fn != nullptr) {
                fn();
            }
#endif
            cv_.wait(mu_);
            --waiters_;
            if (waiters_ == 0u && closing_) {
                cv_.notify_all();
            }
        }

        if (failed_) {
            return err_;
        }
        if (closing_ || engine_->is_closing()) {
            return SLC_ERR_ENGINE_CLOSING;
        }
        if (ordinal < next_commit_ord_ || (in_flight_ && ordinal == in_flight_ord_)) {
            return SLC_ERR_INVALID_ARG;
        }

        slot_idx = ordinal % window_size_;
        if (slots_[slot_idx].present) {
            return SLC_ERR_INVALID_ARG;
        }

        slots_[slot_idx].present = true;
        slots_[slot_idx].artifact = artifact;
        ++buffered_items_;
        stat_buffered_items_.store(buffered_items_, std::memory_order_relaxed);

        if (ordinal == next_commit_ord_ && !drain_scheduled_) {
            drain_scheduled_ = true;
            need_schedule = true;
        }
    }

    if (need_schedule) {
#if defined(SLUICE_ENABLE_TEST_HOOKS)
        if (auto fn = SLUICE_GET_TEST_HOOK(sluice_test_on_committer_before_post); fn != nullptr) {
            fn();
        }
#endif
        const slc_err_t post_rc = engine_->post(
            SLC_PRIO_P0_EGRESS, SLC_LANE_FAST, &OrderedCommitterCore::drain_entry,
            this, nullptr, nullptr, 0u, true, false);
        if (post_rc != SLC_OK) {
            CqNode* fire_node = nullptr;
            CompletionQueueCore* fire_cq = nullptr;
            mu_.lock();
            slots_[slot_idx].present = false;
            slots_[slot_idx].artifact = nullptr;
            if (buffered_items_ > 0u) {
                --buffered_items_;
            }
            stat_buffered_items_.store(buffered_items_, std::memory_order_relaxed);
            if (closing_ && next_commit_ord_ < total_items_) {
                closing_cleanup_active_ = true;
                closing_cleanup_tid_ = platform_current_thread_id();
                if (!destroy_remaining_slots_locked()) {
                    return SLC_ERR_FORK_POISONED;
                }
                done_ = true;
                stat_done_.store(1u, std::memory_order_relaxed);
                fire_node = take_notify_if_done_locked(&fire_cq);
                closing_cleanup_active_ = false;
            }
            drain_scheduled_ = false;
            cv_.notify_all();
            mu_.unlock();
            if (fire_node != nullptr) {
                fire_node->aux_ptr = nullptr;
                if (!fire_cq->enqueue_link(&fire_node->link)) {
                    return SLC_ERR_FORK_POISONED;
                }
            }
            return post_rc;
        }
    }

    return SLC_OK;
}

bool OrderedCommitterCore::destroy_remaining_slots_locked() noexcept {
    if (slots_ == nullptr) {
        return true;
    }
    for (uint32_t i = 0u; i < window_size_; ++i) {
        if (slots_[i].present) {
            void* const art = slots_[i].artifact;
            slots_[i].present = false;
            slots_[i].artifact = nullptr;
            if (buffered_items_ > 0u) {
                --buffered_items_;
            }
            stat_buffered_items_.store(buffered_items_, std::memory_order_relaxed);
            if (destroy_artifact_ != nullptr) {
                mu_.unlock();
                {
                    TlsCallbackScope cb_scope;
                    destroy_artifact_(art);
                }
                if (engine_->is_fork_poisoned()) {
                    return false;
                }
                mu_.lock();
            }
        }
    }
    return true;
}

void OrderedCommitterCore::drain_entry(uint32_t /*slot_id*/, void* /*slot_ws*/, void* ctx) noexcept {
    static_cast<OrderedCommitterCore*>(ctx)->drain_loop();
}

void OrderedCommitterCore::drain_loop() noexcept {
    CqNode* fire_node = nullptr;
    CompletionQueueCore* fire_cq = nullptr;
    mu_.lock();
    for (;;) {
        if (failed_ || closing_ || next_commit_ord_ >= total_items_) {
            break;
        }
        const uint32_t idx = next_commit_ord_ % window_size_;
        if (!slots_[idx].present) {
            break;
        }

        const uint32_t ord = next_commit_ord_;
        void* const art = slots_[idx].artifact;
        slots_[idx].present = false;
        slots_[idx].artifact = nullptr;
        if (buffered_items_ > 0u) {
            --buffered_items_;
        }
        stat_buffered_items_.store(buffered_items_, std::memory_order_relaxed);
        in_flight_ = true;
        in_flight_ord_ = ord;
        drain_tid_ = platform_current_thread_id();
        drain_cb_active_ = true;

        mu_.unlock();
        slc_err_t sink_rc = SLC_OK;
        {
            TlsCallbackScope cb_scope;
            sink_rc = sink_fn_(ord, art, sink_ctx_);
            if (engine_->is_fork_poisoned()) {
                /* Child process after fork() inside sink_fn_: exit immediately without
                 * running destroy_artifact_ or touching inherited Committer locks/state. */
                return;
            }
            if (destroy_artifact_ != nullptr) {
                destroy_artifact_(art);
                if (engine_->is_fork_poisoned()) {
                    return;
                }
            }
        }
        mu_.lock();
        drain_cb_active_ = false;
        in_flight_ = false;

        if (sink_rc != SLC_OK) {
            failed_ = true;
            stat_failed_.store(1u, std::memory_order_relaxed);
            err_ord_ = ord;
            /* Normalize unsupported positive status codes (e.g. SLC_PENDING) to a negative
             * error so subsequent submit() never returns a positive code implying transfer. */
            err_ = (sink_rc < 0) ? sink_rc : SLC_ERR_INTERNAL;
            break;
        }

        ++next_commit_ord_;
        stat_next_commit_ord_.store(next_commit_ord_, std::memory_order_relaxed);
        cv_.notify_all();
    }

    if (failed_ || closing_) {
        if (!destroy_remaining_slots_locked()) {
            return;
        }
    }
    drain_scheduled_ = false;
    if (next_commit_ord_ >= total_items_ || failed_ || closing_) {
        done_ = true;
        stat_done_.store(1u, std::memory_order_relaxed);
        fire_node = take_notify_if_done_locked(&fire_cq);
    }
    cv_.notify_all();
    mu_.unlock();

    if (fire_node != nullptr) {
        fire_node->aux_ptr = nullptr;
        (void)fire_cq->enqueue_link(&fire_node->link);
    }
}

slc_err_t OrderedCommitterCore::notify_on_done(CompletionQueueCore* cq, slc_cq_node_t* raw_node,
                                               void* user_ctx, uint64_t user_tag) noexcept {
    if (cq == nullptr || raw_node == nullptr) {
        return SLC_ERR_INVALID_ARG;
    }
    if (engine_->is_fork_poisoned() || cq->is_fork_poisoned()) {
        return SLC_ERR_FORK_POISONED;
    }
    CqNode* n = nullptr;
    slc_err_t rc = CompletionQueueCore::arm_cq_node(raw_node, &n);
    if (rc != SLC_OK) {
        return rc;
    }
    if (!cq->try_add_binding()) {
        n->link.state.store(CompletionQueueCore::kIdle, std::memory_order_release);
        return SLC_ERR_ENGINE_CLOSING;
    }

    bool fire_now = false;
    mu_.lock();
    if (notify_node_ != nullptr) {
        n->link.state.store(CompletionQueueCore::kIdle, std::memory_order_release);
        mu_.unlock();
        cq->release_binding();
        return SLC_ERR_BUSY;
    }
    if (done_) {
        n->link.kind = SLC_CQ_EVENT_COMMITTER_DONE;
        n->op_ec = static_cast<int32_t>(compute_done_ec_locked());
        n->leaf_rc = static_cast<int32_t>(SLC_OK);
        n->user_ctx = user_ctx;
        n->user_tag = user_tag;
        n->aux_ptr = nullptr;
        fire_now = true;
    } else {
        notify_cq_ = cq;
        notify_node_ = n;
        notify_ctx_ = user_ctx;
        notify_tag_ = user_tag;
    }
    mu_.unlock();

    if (fire_now) {
        if (!cq->enqueue_link(&n->link)) {
            return SLC_ERR_FORK_POISONED;
        }
    }
    return SLC_OK;
}

slc_err_t OrderedCommitterCore::wait_all(uint32_t* out_err_ord, slc_err_t* out_err) noexcept {
    if (out_err_ord != nullptr) {
        *out_err_ord = 0u;
    }
    if (out_err != nullptr) {
        *out_err = SLC_OK;
    }
    if (engine_->is_fork_poisoned()) {
        return SLC_ERR_FORK_POISONED;
    }
    if (EngineCore::in_any_worker_thread() || tls_in_any_sluice_callback()) {
        return SLC_ERR_WOULD_DEADLOCK;
    }

    LockGuard lk(mu_);
    while (!done_ || closing_cleanup_active_) {
        if ((closing_cleanup_active_ &&
             platform_thread_id_equal(platform_current_thread_id(), closing_cleanup_tid_)) ||
            (drain_cb_active_ &&
             platform_thread_id_equal(platform_current_thread_id(), drain_tid_))) {
            return SLC_ERR_WOULD_DEADLOCK;
        }
        ++waiters_;
#if defined(SLUICE_ENABLE_TEST_HOOKS)
        if (auto fn = SLUICE_GET_TEST_HOOK(sluice_test_on_committer_wait_enter); fn != nullptr) {
            fn();
        }
#endif
        cv_.wait(mu_);
        --waiters_;
        if (waiters_ == 0u && (closing_ || destroying_)) {
            cv_.notify_all();
        }
    }

    if (failed_) {
        if (out_err_ord != nullptr) {
            *out_err_ord = err_ord_;
        }
        if (out_err != nullptr) {
            *out_err = err_;
        }
        return err_;
    }
    if (closing_ && next_commit_ord_ < total_items_) {
        if (out_err_ord != nullptr) {
            *out_err_ord = next_commit_ord_;
        }
        if (out_err != nullptr) {
            *out_err = SLC_ERR_ENGINE_CLOSING;
        }
        return SLC_ERR_ENGINE_CLOSING;
    }
    return SLC_OK;
}

bool OrderedCommitterCore::try_claim_closing_cleanup() noexcept {
    LockGuard lk(mu_);
    if (closing_ || done_) {
        return false;
    }
    closing_ = true;
    cv_.notify_all();
    if (!drain_scheduled_) {
        closing_cleanup_active_ = true;
        closing_cleanup_tid_ = platform_current_thread_id();
        closing_next_ = nullptr;
        return true;
    }
    return false;
}

bool OrderedCommitterCore::finish_claimed_closing_cleanup(CqNode*& cq_batch_head,
                                                          CqNode*& cq_batch_tail) noexcept {
    mu_.lock();
    if (!destroy_remaining_slots_locked()) {
        return false;
    }
    done_ = true;
    stat_done_.store(1u, std::memory_order_relaxed);
    CompletionQueueCore* cq = nullptr;
    if (CqNode* n = take_notify_if_done_locked(&cq)) {
        n->link.next.store(nullptr, std::memory_order_relaxed);
        n->aux_ptr = cq;
        if (cq_batch_tail != nullptr) {
            cq_batch_tail->link.next.store(&n->link, std::memory_order_relaxed);
        } else {
            cq_batch_head = n;
        }
        cq_batch_tail = n;
    }
    closing_cleanup_active_ = false;
    cv_.notify_all();
    mu_.unlock();
    /* NEVER access `this` after unlocking mu_! */
    return true;
}

slc_err_t OrderedCommitterCore::destroy() noexcept {
    if (engine_->is_fork_poisoned()) {
        return SLC_ERR_FORK_POISONED;
    }
    if (EngineCore::in_any_worker_thread() || tls_in_any_sluice_callback()) {
        return SLC_ERR_WOULD_DEADLOCK;
    }

    CqNode* fire_node = nullptr;
    CompletionQueueCore* fire_cq = nullptr;
    {
        UniqueLock lk(mu_);
        if (destroying_) {
            if (platform_thread_id_equal(platform_current_thread_id(), destroyer_tid_)) {
                return SLC_ERR_WOULD_DEADLOCK;
            }
            return SLC_ERR_BUSY;
        }
        if ((closing_cleanup_active_ &&
             platform_thread_id_equal(platform_current_thread_id(), closing_cleanup_tid_)) ||
            (drain_cb_active_ &&
             platform_thread_id_equal(platform_current_thread_id(), drain_tid_))) {
            return SLC_ERR_WOULD_DEADLOCK;
        }

        /* Claim unique final-destruction ownership before waiting. */
        destroying_ = true;
        destroyer_tid_ = platform_current_thread_id();
        closing_ = true;
        cv_.notify_all(); /* Wake any blocked submit() waiters */

        while (drain_scheduled_ || closing_cleanup_active_) {
            cv_.wait(mu_);
        }

        if (!done_) {
            closing_cleanup_active_ = true;
            closing_cleanup_tid_ = platform_current_thread_id();
            if (!destroy_remaining_slots_locked()) {
                /* Child process after fork() inside destroy_artifact_: mu_ is NOT held. */
                lk.release();
                return SLC_ERR_FORK_POISONED;
            }

            done_ = true;
            stat_done_.store(1u, std::memory_order_relaxed);
            fire_node = take_notify_if_done_locked(&fire_cq);
            closing_cleanup_active_ = false;
            cv_.notify_all(); /* Wake any wait_all() waiters after artifacts are destroyed */
        }

        while (waiters_ > 0u) {
            cv_.wait(mu_);
        }
    }

    if (fire_node != nullptr) {
        fire_node->aux_ptr = nullptr;
        if (!fire_cq->enqueue_link(&fire_node->link)) {
            return SLC_ERR_FORK_POISONED;
        }
    }

    engine_->unregister_committer(this);
    engine_->release_child_handle();
    delete this;
    return SLC_OK;
}

slc_err_t OrderedCommitterCore::get_stats(slc_committer_stats_t& out) const noexcept {
    if (engine_->is_fork_poisoned()) {
        return SLC_ERR_FORK_POISONED;
    }
    out.total_items = total_items_;
    out.window_size = window_size_;
    out.next_commit_ord = stat_next_commit_ord_.load(std::memory_order_relaxed);
    out.buffered_items = stat_buffered_items_.load(std::memory_order_relaxed);
    out.failed = stat_failed_.load(std::memory_order_relaxed);
    out.done = stat_done_.load(std::memory_order_relaxed);
    return SLC_OK;
}

} // namespace core
} // namespace sluice
