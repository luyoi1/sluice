#ifndef SLUICE_CORE_ORDERED_COMMITTER_H
#define SLUICE_CORE_ORDERED_COMMITTER_H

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
    slc_err_t destroy() noexcept;

    void on_engine_closing() noexcept;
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
    void destroy_remaining_slots_locked() noexcept;

    EngineCore* const    engine_;
    const uint32_t       total_items_;
    const uint32_t       window_size_;
    const slc_commit_sink_fn_t sink_fn_;
    void               (*const destroy_artifact_)(void*);
    void* const          sink_ctx_;

    mutable Mutex mu_;
    CondVar       cv_;

    Slot*    slots_ = nullptr;
    uint32_t next_commit_ord_ = 0;
    uint32_t in_flight_ord_ = 0;
    bool     in_flight_ = false;
    bool     drain_scheduled_ = false;
    bool     failed_ = false;
    uint32_t err_ord_ = 0;
    slc_err_t err_ = SLC_OK;
    bool     closing_ = false;
    bool     done_ = false;
    bool     drain_cb_active_ = false;
    PlatformThreadId drain_tid_{};
    uint32_t buffered_items_ = 0;
    uint32_t waiters_ = 0;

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
