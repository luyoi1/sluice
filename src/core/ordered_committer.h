#ifndef SLUICE_CORE_ORDERED_COMMITTER_H
#define SLUICE_CORE_ORDERED_COMMITTER_H

#include "core/cacheline.h"
#include "core/completion_queue.h"
#include "core/platform_thread.h"

#include <sluice/sluice_c.h>

#include <atomic>
#include <cstdint>

namespace sluice {
namespace core {

class EngineCore;

/*
 * Library-owned bounded/unbounded reorder committer supporting both ENGINE_P0
 * push drain and MANUAL_PULL single-consumer pull drain with 64-bit ordinals.
 */
class OrderedCommitterCore {
public:
    static slc_err_t create(EngineCore* engine, uint32_t total_items, uint32_t max_reorder_window,
                            slc_commit_sink_fn_t sink_fn, void (*destroy_artifact)(void*),
                            void* sink_ctx, OrderedCommitterCore** out) noexcept;
    static slc_err_t create_ex(EngineCore* engine, const slc_committer_options_t* opts,
                               OrderedCommitterCore** out) noexcept;

    slc_err_t submit(uint32_t ordinal, void* artifact) noexcept;
    slc_err_t try_submit(uint64_t ordinal, void* artifact) noexcept;
    slc_err_t complete_batch(const slc_committer_batch_item_t* items, size_t count,
                             size_t* out_submitted) noexcept;
    slc_err_t finish(uint64_t final_total_items) noexcept;
    slc_err_t drain_ready(uint32_t max_items, uint32_t* out_drained) noexcept;
    slc_err_t wait_all(uint32_t* out_err_ord, slc_err_t* out_err) noexcept;
    slc_err_t notify_on_done(CompletionQueueCore* cq, slc_cq_node_t* raw_node,
                             void* user_ctx, uint64_t user_tag) noexcept;
    slc_err_t watch_window(uint64_t target_ordinal, CompletionQueueCore* cq,
                           slc_cq_node_t* raw_node, void* user_ctx, uint64_t user_tag) noexcept;
    slc_err_t disarm_window_watch(bool* out_disarmed) noexcept;
    slc_err_t watch_window_ex(uint64_t target_ordinal, CompletionQueueCore* cq,
                              slc_cq_node_t* raw_node, void* user_ctx, uint64_t user_tag,
                              slc_window_watch_token_t* out_token) noexcept;
    slc_err_t cancel_window_watch(slc_window_watch_token_t token, bool* out_cancelled) noexcept;
    slc_err_t destroy() noexcept;

    /* Two-phase engine closing cleanup (L0 -> L2 claim under registry_mu_, Step 2/3 outside) */
    bool try_claim_closing_cleanup(uint64_t close_cause_id = 0u) noexcept;
    [[nodiscard]] bool finish_claimed_closing_cleanup(CqNode*& cq_batch_head,
                                                      CqNode*& cq_batch_tail) noexcept;

    slc_err_t get_stats(slc_committer_stats_t& out) const noexcept;

private:
    friend class EngineCore;

    static constexpr uint32_t kInlineWatchSlots = 16u;
    static constexpr uint32_t kMaxWindowWatches = 4096u;
    static constexpr uint32_t kInvalidWatchSlot = UINT32_MAX;

    struct Slot {
        bool  present = false;
        void* artifact = nullptr;
    };

    struct WatchSlot {
        bool                 active = false;
        bool                 watch_next_advance = false;
        uint32_t             gen = 1u;
        uint32_t             next_free = kInvalidWatchSlot;
        uint32_t             prev_active = kInvalidWatchSlot;
        uint32_t             next_active = kInvalidWatchSlot;
        uint64_t             target_ord = 0u; /* target ordinal OR snapshotted next_commit_ord_ */
        CompletionQueueCore* cq = nullptr;
        CqNode*              node = nullptr;
        void*                user_ctx = nullptr;
        uint64_t             user_tag = 0u;
    };

    OrderedCommitterCore(EngineCore* engine, uint32_t obj_id, uint64_t total_items, uint32_t window_size,
                         size_t slot_cap, uint32_t drain_mode, bool unbounded,
                         slc_commit_sink_fn_t sink_fn32, slc_commit_sink64_fn_t sink_fn64,
                         void (*destroy_artifact)(void*), void* sink_ctx,
                         CompletionQueueCore* ready_cq, slc_cq_node_t* ready_node_raw,
                         void* ready_user_ctx, uint64_t ready_user_tag,
                         uint32_t watch_cap, uint32_t watch_tag) noexcept;
    ~OrderedCommitterCore() noexcept;

    static size_t compute_slot_cap(uint32_t window_size) noexcept;
    void init_watch_slots() noexcept;
    void link_active_watch_locked(uint32_t idx, bool next_adv) noexcept;
    void unlink_active_watch_locked(uint32_t idx, bool next_adv) noexcept;

    static slc_err_t publish_to_engine_and_out(EngineCore* engine, OrderedCommitterCore* comm,
                                               CompletionQueueCore* ready_cq,
                                               OrderedCommitterCore** out) noexcept;
    static void drain_entry(uint32_t slot_id, void* slot_ws, void* ctx) noexcept;
    void drain_loop() noexcept;
    slc_err_t submit_impl(uint64_t ord64, void* artifact, bool allow_wait) noexcept;
    [[nodiscard]] bool destroy_remaining_slots_locked() noexcept;
    bool is_stream_complete_locked() const noexcept;
    slc_err_t compute_done_ec_locked() const noexcept;
    CqNode* take_notify_if_done_locked(CompletionQueueCore** out_cq) noexcept;
    CqNode* take_window_watch_locked(slc_err_t ec, CompletionQueueCore** out_cq) noexcept;
    void take_triggered_watches_locked(bool terminal, slc_err_t terminal_ec,
                                       CqNode*& batch_head, CqNode*& batch_tail) noexcept;
    CqNode* try_arm_ready_notify_locked(CompletionQueueCore** out_cq) noexcept;

    /* Zone 0: Read-only immutable creation config + ring buffer pointer & power-of-2 mask */
    EngineCore* const            engine_;
    const uint32_t               obj_id_;
    Slot*                        slots_ = nullptr;
    const size_t                 slot_cap_;          /* Power-of-2 physical capacity >= window_size_ */
    const uint64_t               slot_mask_;         /* slot_cap_ - 1u (replaces 64-bit idiv %) */
    const uint32_t               window_size_;       /* Exact logical reorder window (0-ABI) */
    const uint32_t               drain_mode_;        /* ENGINE_P0 or MANUAL_PULL */
    const bool                   unbounded_;         /* true iff created with total_items == 0 */
    const slc_commit_sink_fn_t   sink_fn32_;         /* Legacy 1.0 create() */
    const slc_commit_sink64_fn_t sink_fn64_;         /* SLUICE_1.5 create_ex() */
    void                       (*const destroy_artifact_)(void*);
    void* const                  sink_ctx_;
    CompletionQueueCore* const   ready_cq_;          /* MANUAL_PULL optional edge-notify CQ */
    slc_cq_node_t* const         ready_node_raw_;    /* Caller-owned pinned dedicated slc_cq_node_t */
    void* const                  ready_user_ctx_;
    const uint64_t               ready_user_tag_;
    const uint32_t               watch_cap_;         /* SLUICE_1.9 multi-slot watch capacity [1..4096] */
    const uint32_t               watch_tag_;         /* SLUICE_1.9 non-zero 20-bit instance token tag */
    WatchSlot*                   watch_slots_ = nullptr;

    /* Zone 1: mu_-protected hot reorder & lifecycle state */
    alignas(kCacheLineBytes) mutable Mutex mu_;
    uint64_t         next_commit_ord_ = 0u;
    uint64_t         total_items_ = 0u;         /* Exact bound when finished_ == true */
    uint64_t         max_accepted_total_ = 0u;  /* max(ord + 1) over all accepted items */
    uint64_t         in_flight_ord_ = 0u;
    uint64_t         closing_cause_id_ = 0u;
    uint32_t         buffered_items_ = 0u;
    uint32_t         window_waiters_ = 0u;
    uint32_t         done_waiters_ = 0u;
    bool             finished_ = false;         /* true immediately for bounded; set by finish() */
    bool             in_flight_ = false;
    bool             drain_scheduled_ = false;
    bool             drain_active_ = false;     /* MANUAL_PULL single-consumer active flag */
    bool             failed_ = false;
    bool             closing_ = false;
    bool             done_ = false;
    bool             drain_cb_active_ = false;
    bool             closing_cleanup_active_ = false;
    bool             destroying_ = false;
    uint64_t         err_ord_ = 0u;
    slc_err_t        err_ = SLC_OK;
    CondVar          window_cv_;
    CondVar          done_cv_;
    PlatformThreadId drain_tid_{};
    PlatformThreadId closing_cleanup_tid_{};
    PlatformThreadId destroyer_tid_{};

    /* Single-slot non-blocking COMMITTER_DONE CQ notification */
    CompletionQueueCore*  notify_cq_ = nullptr;
    CqNode*               notify_node_ = nullptr;
    void*                 notify_ctx_ = nullptr;
    uint64_t              notify_tag_ = 0u;
    /* Single-slot one-shot COMMITTER_WINDOW CQ notification (SLUICE_1.8) */
    CompletionQueueCore*  window_watch_cq_ = nullptr;
    CqNode*               window_watch_node_ = nullptr;
    void*                 window_watch_ctx_ = nullptr;
    uint64_t              window_watch_tag_ = 0u;
    uint64_t              window_watch_ord_ = 0u;
    OrderedCommitterCore* closing_next_ = nullptr;
    /* Multi-slot generational-token COMMITTER_WINDOW notifications (SLUICE_1.9) */
    uint32_t              watch_free_head_ = kInvalidWatchSlot;
    uint32_t              watch_next_adv_head_ = kInvalidWatchSlot;
    uint32_t              watch_ord_head_ = kInvalidWatchSlot;
    uint32_t              active_watch_count_ = 0u;
    uint32_t              active_ord_watch_count_ = 0u;
    uint64_t              min_watch_ord_ = UINT64_MAX;
    uint64_t              max_watch_ord_ = 0u;
    WatchSlot             inline_watch_slots_[kInlineWatchSlots]{};

    /* Zone 2: Lock-free observation mirrors */
    alignas(kCacheLineBytes) std::atomic<uint64_t> stat_total_items_64_{0u};
    std::atomic<uint64_t> stat_next_commit_ord_64_{0u};
    std::atomic<uint32_t> stat_buffered_items_{0u};
    std::atomic<uint32_t> stat_failed_{0u};
    std::atomic<uint32_t> stat_done_{0u};
    std::atomic<uint32_t> stat_finished_{0u};

    /* Zone 3: Embedded zero-alloc intrusive P0 drain task node (initialized in create/create_ex for ENGINE_P0) */
    alignas(kCacheLineBytes) slc_task_node_t drain_task_node_{};

    static_assert(std::atomic<uint32_t>::is_always_lock_free,
                  "OrderedCommitterCore 32-bit stats atomics must be lock-free");
    static_assert(std::atomic<uint64_t>::is_always_lock_free,
                  "OrderedCommitterCore 64-bit stats atomics must be lock-free");
};

} // namespace core
} // namespace sluice

#endif // SLUICE_CORE_ORDERED_COMMITTER_H
