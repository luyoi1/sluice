#ifndef SLUICE_CORE_TIMER_CORE_H
#define SLUICE_CORE_TIMER_CORE_H

#include "core/completion_queue.h"
#include "core/platform_thread.h"
#include "core/timer_heap.h"

#include <sluice/sluice_c.h>

#include <cstddef>
#include <cstdint>

namespace sluice {
namespace core {

class EngineCore;
class TimerCore;

struct TimerFireInfo {
    bool                 should_dispatch = false;
    TimerCore*           timer = nullptr;
    slc_timer_fire_fn_t  cb = nullptr;
    CompletionQueueCore* cq = nullptr;
    CqNode*              cq_node = nullptr;
    void*                user_ctx = nullptr;
    uint64_t             user_tag = 0u;
    slc_err_t            ec = SLC_OK;
};

/*
 * Reusable one-shot timer handle backed by EngineCore's single TimerHeap.
 * Pre-reserves one TimerHeap slot on create() so arm/cancel/fire perform zero heap allocations.
 *
 * Lock order: EngineCore::registry_mu_ -> TimerCore::mu_ -> TimerHeap::mu_.
 * Never invokes user callbacks or CompletionQueue::enqueue_link() under any lock.
 */
class TimerCore {
public:
    static slc_err_t create(EngineCore* engine,
                            const slc_timer_options_t* opts,
                            TimerCore** out) noexcept;

    TimerCore(const TimerCore&) = delete;
    TimerCore& operator=(const TimerCore&) = delete;

    slc_err_t arm_after_ms(uint64_t delay_ms, void* user_ctx, uint64_t user_tag) noexcept;
    slc_err_t arm_at_ns(uint64_t deadline_abs_ns, void* user_ctx, uint64_t user_tag) noexcept;
    slc_err_t cancel(bool* out_was_armed) noexcept;
    slc_err_t destroy() noexcept;

    /* Called by TimerHeap::run_loop() outside TimerHeap::mu_ (with firing_target_ == this). */
    void on_timer_fire(uint64_t fired_gen, TimerFireInfo& out) noexcept;

    /* Called by TimerHeap::run_loop() after user_fire.cb returns (outside any lock). */
    void on_timer_callback_done() noexcept;

    /* Called by EngineCore::broadcast_closing_to_children() under registry_mu_. */
    void on_engine_closing(TimerCore*& claimed_head, TimerCore*& claimed_tail,
                           uint64_t close_cause_id = 0u) noexcept;

    /* Called by EngineCore::broadcast_closing_to_children() outside registry_mu_ under TlsCallbackScope. */
    [[nodiscard]] bool finish_claimed_closing_dispatch(CqNode*& cq_batch_head,
                                                       CqNode*& cq_batch_tail) noexcept;

    uint32_t obj_id() const noexcept { return obj_id_; }
    bool is_fork_poisoned() const noexcept;

    TimerCore* closing_next_ = nullptr;

private:
    TimerCore(EngineCore* engine,
              uint32_t obj_id,
              uint64_t fork_gen,
              slc_timer_fire_fn_t cb,
              CompletionQueueCore* cq) noexcept;
    ~TimerCore() noexcept = default;

    EngineCore* const          engine_;
    const uint32_t             obj_id_;
    const uint64_t             create_fork_gen_;
    const slc_timer_fire_fn_t  cb_;
    CompletionQueueCore* const cq_;

    Mutex    mu_;
    bool     armed_ = false;
    bool     closing_ = false;
    bool     destroying_ = false;
    uint32_t pending_close_dispatch_ = 0u;
    uint32_t callback_inflight_ = 0u;
    uint64_t arm_gen_ = 0u;
    uint64_t trace_ticket_id_ = 0u;
    size_t   timer_heap_idx_ = kInvalidTimerHeapIndex;
    void*    user_ctx_ = nullptr;
    uint64_t user_tag_ = 0u;
    void*    closing_user_ctx_ = nullptr;
    uint64_t closing_user_tag_ = 0u;
    CqNode   cq_node_{};
};

} // namespace core
} // namespace sluice

#endif // SLUICE_CORE_TIMER_CORE_H
