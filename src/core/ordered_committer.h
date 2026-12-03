#ifndef SLUICE_CORE_ORDERED_COMMITTER_H
#define SLUICE_CORE_ORDERED_COMMITTER_H

#include "core/completion_queue.h"
#include "core/platform_thread.h"

#include <sluice/sluice_c.h>

#include <atomic>
#include <cstdint>

namespace sluice {
namespace core {

class EngineCore;

/*
 * Library-owned bounded reorder committer executing sink_fn strictly in order
 * 0..total_items-1 on a single serialized P0_Egress consumer.
 */
class OrderedCommitterCore {
public:
    static slc_err_t create(EngineCore* engine, uint32_t total_items, uint32_t max_reorder_window,
                            slc_commit_sink_fn_t sink_fn, void (*destroy_artifact)(void*),
                            void* sink_ctx, OrderedCommitterCore** out) noexcept;

    slc_err_t submit(uint32_t ordinal, void* artifact) noexcept;
    slc_err_t wait_all(uint32_t* out_err_ord, slc_err_t* out_err) noexcept;
    slc_err_t notify_on_done(CompletionQueueCore* cq, slc_cq_node_t* raw_node,
                             void* user_ctx, uint64_t user_tag) noexcept;
    slc_err_t destroy() noexcept;

    /* Two-phase engine closing cleanup (L0 -> L2 claim under registry_mu_, Step 2/3 outside) */
    bool try_claim_closing_cleanup() noexcept;
    [[nodiscard]] bool finish_claimed_closing_cleanup(CqNode*& cq_batch_head,
                                                      CqNode*& cq_batch_tail) noexcept;

    OrderedCommitterCore* closing_next_ = nullptr;

    slc_err_t get_stats(slc_committer_stats_t& out) const noexcept;

private:
    struct Slot {
        bool  present = false;
        void* artifact = nullptr;
    };

    OrderedCommitterCore(EngineCore* engine, uint32_t total_items, uint32_t window_size,
                         slc_commit_sink_fn_t sink_fn, void (*destroy_artifact)(void*),
                         void* sink_ctx) noexcept;
    ~OrderedCommitterCore() noexcept;

    static void drain_entry(uint32_t slot_id, void* slot_ws, void* ctx) noexcept;
    void drain_loop() noexcept;
    [[nodiscard]] bool destroy_remaining_slots_locked() noexcept;
    slc_err_t compute_done_ec_locked() const noexcept;
    CqNode* take_notify_if_done_locked(CompletionQueueCore** out_cq) noexcept;

    EngineCore* const          engine_;
    const uint32_t             total_items_;
    const uint32_t             window_size_;
    const slc_commit_sink_fn_t sink_fn_;
    void                     (*const destroy_artifact_)(void*);
    void* const                sink_ctx_;

    mutable Mutex mu_;
    CondVar       cv_;

    Slot*     slots_ = nullptr;
    uint32_t  next_commit_ord_ = 0;
    uint32_t  in_flight_ord_ = 0;
    bool      in_flight_ = false;
    bool      drain_scheduled_ = false;
    bool      failed_ = false;
    uint32_t  err_ord_ = 0;
    slc_err_t err_ = SLC_OK;
    bool             closing_ = false;
    bool             done_ = false;
    bool             drain_cb_active_ = false;
    PlatformThreadId drain_tid_{};
    bool             closing_cleanup_active_ = false;
    PlatformThreadId closing_cleanup_tid_{};
    bool             destroying_ = false;
    PlatformThreadId destroyer_tid_{};
    uint32_t         buffered_items_ = 0;
    uint32_t         waiters_ = 0;

    /* Single-slot non-blocking COMMITTER_DONE CQ notification */
    CompletionQueueCore* notify_cq_ = nullptr;
    CqNode*              notify_node_ = nullptr;
    void*                notify_ctx_ = nullptr;
    uint64_t             notify_tag_ = 0;

    std::atomic<uint32_t> stat_next_commit_ord_{0};
    std::atomic<uint32_t> stat_buffered_items_{0};
    std::atomic<uint32_t> stat_failed_{0};
    std::atomic<uint32_t> stat_done_{0};
    static_assert(std::atomic<uint32_t>::is_always_lock_free,
                  "OrderedCommitterCore stats atomics must be lock-free");
};

} // namespace core
} // namespace sluice

#endif // SLUICE_CORE_ORDERED_COMMITTER_H
