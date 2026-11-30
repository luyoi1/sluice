#ifndef SLUICE_CORE_GROUP_CORE_H
#define SLUICE_CORE_GROUP_CORE_H

#include "core/platform_thread.h"

#include <sluice/sluice_c.h>

#include <cstdint>

namespace sluice {
namespace core {

class EngineCore;

class GroupCore {
public:
    enum class State : uint8_t {
        Open = 0,
        Sealed = 1,
        Drained = 2,
    };

    static slc_err_t create(EngineCore* engine, slc_lane_class_t cls,
                            uint64_t soft_deadline_ms, GroupCore** out) noexcept;

    slc_err_t submit(uint32_t ordinal, slc_priority_t prio,
                     slc_gate_t release_gate_or_null, slc_lease_token_t lease_to_release,
                     slc_work_fn_t fn, void* task_ctx, void (*destroy_ctx)(void*)) noexcept;

    slc_err_t seal() noexcept;
    slc_err_t wait_sync(slc_caller_poll_fn_t poll_or_null, void* poll_ctx) noexcept;
    slc_err_t request_cancel(uint32_t from_ordinal, slc_err_t reason) noexcept;
    slc_err_t report_error(uint32_t failing_ordinal, slc_err_t err) noexcept;
    slc_err_t min_error(uint32_t* out_ord, slc_err_t* out_err) const noexcept;
    slc_err_t destroy() noexcept;

    bool try_begin_task(uint32_t ordinal) noexcept;
    void finish_task() noexcept;

    EngineCore* engine() const noexcept { return engine_; }

private:
    GroupCore(EngineCore* engine, slc_lane_class_t cls, uint64_t soft_deadline_ms) noexcept;
    ~GroupCore() noexcept = default;

    void check_deadline_at_locked(uint64_t now_ms) noexcept;
    void check_deadline_locked() noexcept;
    void record_cancel_locked(uint32_t from_ordinal, slc_err_t reason) noexcept;

    EngineCore* const engine_;
    const slc_lane_class_t lane_cls_;
    const uint64_t soft_deadline_ms_;
    const uint64_t deadline_abs_ms_;

    mutable Mutex mu_;
    CondVar       drained_cv_;

    State    state_ = State::Open;
    uint64_t active_tickets_ = 0;

    /* Suffix pruning watermark: tasks with ordinal >= cancel_from_ordinal_ are skipped */
    bool     cancel_active_ = false;
    uint32_t cancel_from_ordinal_ = UINT32_MAX;

    /* Task failure tracking (MinOrdinalError; never polluted by SLC_ERR_CANCELLED) */
    bool      has_task_err_ = false;
    uint32_t  min_err_ord_ = UINT32_MAX;
    slc_err_t min_err_ = SLC_OK;

    /* Independent external termination reason (TIMEOUT > CANCELLED) */
    bool      has_term_reason_ = false;
    uint32_t  term_ord_ = UINT32_MAX;
    slc_err_t term_reason_ = SLC_OK;
};

} // namespace core
} // namespace sluice

#endif // SLUICE_CORE_GROUP_CORE_H
