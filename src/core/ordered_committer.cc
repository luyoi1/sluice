#include "core/ordered_committer.h"

#include "core/priority_pool.h"

#include <algorithm>
#include <new>

namespace sluice {
namespace core {

namespace {

struct BlockedWorkerScope {
    EngineCore* engine;
    bool        active = false;

    explicit BlockedWorkerScope(EngineCore* eng) noexcept : engine(eng) {}
    ~BlockedWorkerScope() noexcept {
        if (active) {
            engine->leave_worker_block();
        }
    }

    BlockedWorkerScope(const BlockedWorkerScope&) = delete;
    BlockedWorkerScope& operator=(const BlockedWorkerScope&) = delete;

    bool enter_if_needed() noexcept {
        if (active) {
            return true;
        }
        if (!engine->try_enter_worker_block()) {
            return false;
        }
        active = true;
        return true;
    }
};

} // namespace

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
    if (!engine->register_committer(comm)) {
        engine->release_child_handle();
        delete comm;
        return SLC_ERR_ENGINE_CLOSING;
    }
    *out = comm;
    return SLC_OK;
}

slc_err_t OrderedCommitterCore::submit(uint32_t ordinal, void* artifact) noexcept {
    if (engine_->is_fork_poisoned()) {
        return SLC_ERR_FORK_POISONED;
    }
    if (ordinal >= total_items_) {
        return SLC_ERR_INVALID_ARG;
    }

    bool need_schedule = false;
    uint32_t slot_idx = 0;

    {
        LockGuard lk(mu_);
        const bool on_drain_cb_thread =
            drain_cb_active_ && platform_thread_id_equal(platform_current_thread_id(), drain_tid_);
        BlockedWorkerScope block_scope(engine_);
        while (!failed_ && !closing_ && ordinal >= next_commit_ord_ &&
               (ordinal - next_commit_ord_) >= window_size_) {
            if (on_drain_cb_thread) {
                return SLC_ERR_WOULD_DEADLOCK;
            }
            if (!block_scope.enter_if_needed()) {
                return SLC_ERR_WOULD_DEADLOCK;
            }
            ++waiters_;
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
        const slc_err_t post_rc = engine_->post(
            SLC_PRIO_P0_EGRESS, SLC_LANE_FAST, &OrderedCommitterCore::drain_entry,
            this, nullptr, nullptr, 0u, true, false);
        if (post_rc != SLC_OK) {
            LockGuard lk(mu_);
            slots_[slot_idx].present = false;
            slots_[slot_idx].artifact = nullptr;
            if (buffered_items_ > 0u) {
                --buffered_items_;
            }
            stat_buffered_items_.store(buffered_items_, std::memory_order_relaxed);
            if (closing_ && next_commit_ord_ < total_items_) {
                destroy_remaining_slots_locked();
                done_ = true;
                stat_done_.store(1u, std::memory_order_relaxed);
            }
            drain_scheduled_ = false;
            cv_.notify_all();
            return post_rc;
        }
    }

    return SLC_OK;
}

void OrderedCommitterCore::destroy_remaining_slots_locked() noexcept {
    if (slots_ == nullptr) {
        return;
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
                destroy_artifact_(art);
                mu_.lock();
            }
        }
    }
}

void OrderedCommitterCore::drain_entry(uint32_t /*slot_id*/, void* /*slot_ws*/, void* ctx) noexcept {
    static_cast<OrderedCommitterCore*>(ctx)->drain_loop();
}

void OrderedCommitterCore::drain_loop() noexcept {
    LockGuard lk(mu_);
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
        const slc_err_t sink_rc = sink_fn_(ord, art, sink_ctx_);
        if (destroy_artifact_ != nullptr) {
            destroy_artifact_(art);
        }
        mu_.lock();
        drain_cb_active_ = false;
        in_flight_ = false;

        if (sink_rc != SLC_OK) {
            failed_ = true;
            stat_failed_.store(1u, std::memory_order_relaxed);
            err_ord_ = ord;
            err_ = sink_rc;
            break;
        }

        ++next_commit_ord_;
        stat_next_commit_ord_.store(next_commit_ord_, std::memory_order_relaxed);
        cv_.notify_all();
    }

    if (failed_ || closing_) {
        destroy_remaining_slots_locked();
    }
    drain_scheduled_ = false;
    if (next_commit_ord_ >= total_items_ || failed_ || closing_) {
        done_ = true;
        stat_done_.store(1u, std::memory_order_relaxed);
    }
    cv_.notify_all();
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

    LockGuard lk(mu_);
    while (!done_) {
        if (engine_->in_worker_thread()) {
            return SLC_ERR_WOULD_DEADLOCK;
        }
        ++waiters_;
        cv_.wait(mu_);
        --waiters_;
        if (waiters_ == 0u && closing_) {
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

void OrderedCommitterCore::on_engine_closing() noexcept {
    LockGuard lk(mu_);
    closing_ = true;
    if (!drain_scheduled_) {
        destroy_remaining_slots_locked();
        done_ = true;
        stat_done_.store(1u, std::memory_order_relaxed);
    }
    cv_.notify_all();
}

slc_err_t OrderedCommitterCore::destroy() noexcept {
    if (engine_->is_fork_poisoned()) {
        return SLC_ERR_FORK_POISONED;
    }

    {
        LockGuard lk(mu_);
        if (drain_scheduled_) {
            if (engine_->in_worker_thread()) {
                return SLC_ERR_WOULD_DEADLOCK;
            }
            closing_ = true;
            cv_.notify_all();
            while (drain_scheduled_) {
                cv_.wait(mu_);
            }
        }
        closing_ = true;
        done_ = true;
        stat_done_.store(1u, std::memory_order_relaxed);
        cv_.notify_all();
        while (waiters_ > 0u) {
            cv_.wait(mu_);
        }
        destroy_remaining_slots_locked();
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
