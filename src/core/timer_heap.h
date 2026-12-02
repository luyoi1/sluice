#ifndef SLUICE_CORE_TIMER_HEAP_H
#define SLUICE_CORE_TIMER_HEAP_H

#include "core/platform_thread.h"

#include <sluice/sluice_c.h>

#include <cstddef>
#include <cstdint>

namespace sluice {
namespace core {

class GroupCore;

/*
 * Built-in single-threaded min-heap timer for TaskGroup soft deadlines (zero Asio dependency).
 * Uses manual nothrow array storage (zero STL throwing containers inside libsluice.so).
 * Lock order: TimerHeap::mu_ is strictly a leaf lock; callbacks (on_soft_timeout) run outside mu_.
 */
class TimerHeap {
public:
    TimerHeap() noexcept = default;
    ~TimerHeap() noexcept;

    TimerHeap(const TimerHeap&) = delete;
    TimerHeap& operator=(const TimerHeap&) = delete;

    slc_err_t schedule(uint64_t deadline_abs_ms, GroupCore* grp, uint64_t* out_timer_id) noexcept;
    void cancel(uint64_t timer_id) noexcept;
    void cancel_all() noexcept;
    void shutdown() noexcept;

private:
    struct Entry {
        uint64_t   deadline_ms = 0;
        uint64_t   timer_id = 0;
        GroupCore* group = nullptr;
    };

    static void thread_entry(void* raw) noexcept;
    void run_loop() noexcept;
    void sift_up_locked(size_t idx) noexcept;
    void sift_down_locked(size_t idx) noexcept;
    void remove_at_locked(size_t idx) noexcept;
    bool ensure_capacity_locked(size_t needed) noexcept;

    Mutex          mu_;
    CondVar        wake_cv_;
    CondVar        cancel_cv_;
    PlatformThread   thread_;
    PlatformThreadId timer_tid_{};
    bool           has_timer_tid_ = false;
    bool           started_ = false;
    bool           stop_ = false;
    uint64_t       next_id_ = 1;
    uint64_t       firing_id_ = 0;
    Entry*         heap_ = nullptr;
    size_t         size_ = 0;
    size_t         cap_ = 0;
};

} // namespace core
} // namespace sluice

#endif // SLUICE_CORE_TIMER_HEAP_H
