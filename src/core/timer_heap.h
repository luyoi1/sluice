#ifndef SLUICE_CORE_TIMER_HEAP_H
#define SLUICE_CORE_TIMER_HEAP_H

#include "core/platform_thread.h"

#include <sluice/sluice_c.h>

#include <cstddef>
#include <cstdint>

namespace sluice {
namespace core {

class GroupCore;

enum class TimerTargetKind : uint8_t {
    Group = 0,
    Gate  = 1,
    Lane  = 2,
};

/*
 * Built-in single-threaded min-heap timer for TaskGroup soft deadlines and
 * ByteGate/ResourceLane ACTIVE queue deadlines (zero Asio dependency).
 * Uses manual nothrow array storage (zero STL throwing containers inside libsluice.so).
 * Lock order: TimerHeap::mu_ is strictly a leaf lock; callbacks run outside mu_.
 */
class TimerHeap {
public:
    TimerHeap() noexcept = default;
    ~TimerHeap() noexcept;

    TimerHeap(const TimerHeap&) = delete;
    TimerHeap& operator=(const TimerHeap&) = delete;

    slc_err_t schedule(uint64_t deadline_abs_ms, GroupCore* grp, uint64_t* out_timer_id) noexcept;
    void cancel(uint64_t timer_id) noexcept;

    slc_err_t reserve_slot() noexcept;
    void release_slot() noexcept;
    void upsert_target_nonblocking(void* target, TimerTargetKind kind,
                                   uint64_t deadline_abs_ms) noexcept;
    void disarm_target(void* target, TimerTargetKind kind) noexcept;
    void cancel_target_sync(void* target, TimerTargetKind kind) noexcept;

    bool is_timer_thread() const noexcept;
    static bool in_any_timer_thread() noexcept;
    void begin_closing() noexcept;
    bool shutdown() noexcept;

private:
    struct Entry {
        uint64_t        deadline_ms = 0;
        uint64_t        timer_id = 0;
        void*           target = nullptr;
        TimerTargetKind kind = TimerTargetKind::Group;
    };

    static void thread_entry(void* raw) noexcept;
    void run_loop() noexcept;
    void sift_up_locked(size_t idx) noexcept;
    void sift_down_locked(size_t idx) noexcept;
    void remove_at_locked(size_t idx) noexcept;
    bool ensure_capacity_locked(size_t needed) noexcept;
    slc_err_t ensure_thread_started_locked() noexcept;

    mutable Mutex  mu_;
    CondVar        wake_cv_;
    CondVar        cancel_cv_;
    PlatformThread   thread_;
    PlatformThreadId timer_tid_{};
    bool           has_timer_tid_ = false;
    bool           started_ = false;
    bool           closing_ = false;
    bool           stop_ = false;
    uint64_t       next_id_ = 1;
    uint64_t       firing_id_ = 0;
    void*          firing_target_ = nullptr;
    Entry*         heap_ = nullptr;
    size_t         size_ = 0;
    size_t         cap_ = 0;
    size_t         group_entries_ = 0;
    size_t         reserved_slots_ = 0;
};

} // namespace core
} // namespace sluice

#endif // SLUICE_CORE_TIMER_HEAP_H
