#include "core/timer_heap.h"

#include "core/group_core.h"

#include <new>

namespace sluice {
namespace core {

TimerHeap::~TimerHeap() noexcept {
    delete[] heap_;
    heap_ = nullptr;
    size_ = 0;
    cap_ = 0;
}

bool TimerHeap::ensure_capacity_locked(size_t needed) noexcept {
    if (needed <= cap_) {
        return true;
    }
    const size_t new_cap = (cap_ == 0) ? 16u : (cap_ * 2u);
    Entry* next = new (std::nothrow) Entry[new_cap];
    if (next == nullptr) {
        return false;
    }
    for (size_t i = 0; i < size_; ++i) {
        next[i] = heap_[i];
    }
    delete[] heap_;
    heap_ = next;
    cap_ = new_cap;
    return true;
}

void TimerHeap::sift_up_locked(size_t idx) noexcept {
    while (idx > 0) {
        const size_t parent = (idx - 1) / 2;
        if (heap_[parent].deadline_ms <= heap_[idx].deadline_ms) {
            break;
        }
        Entry tmp = heap_[parent];
        heap_[parent] = heap_[idx];
        heap_[idx] = tmp;
        idx = parent;
    }
}

void TimerHeap::sift_down_locked(size_t idx) noexcept {
    for (;;) {
        size_t smallest = idx;
        const size_t left = idx * 2 + 1;
        const size_t right = idx * 2 + 2;
        if (left < size_ && heap_[left].deadline_ms < heap_[smallest].deadline_ms) {
            smallest = left;
        }
        if (right < size_ && heap_[right].deadline_ms < heap_[smallest].deadline_ms) {
            smallest = right;
        }
        if (smallest == idx) {
            break;
        }
        Entry tmp = heap_[idx];
        heap_[idx] = heap_[smallest];
        heap_[smallest] = tmp;
        idx = smallest;
    }
}

void TimerHeap::remove_at_locked(size_t idx) noexcept {
    const size_t last = size_ - 1;
    --size_;
    if (idx != last) {
        heap_[idx] = heap_[last];
        if (idx > 0 && heap_[idx].deadline_ms < heap_[(idx - 1) / 2].deadline_ms) {
            sift_up_locked(idx);
        } else {
            sift_down_locked(idx);
        }
    }
}

slc_err_t TimerHeap::schedule(uint64_t deadline_abs_ms, GroupCore* grp,
                              uint64_t* out_timer_id) noexcept {
    if (grp == nullptr || out_timer_id == nullptr) {
        return SLC_ERR_INVALID_ARG;
    }
    *out_timer_id = 0;

    LockGuard lk(mu_);
    if (stop_) {
        return SLC_ERR_ENGINE_CLOSING;
    }
    if (!ensure_capacity_locked(size_ + 1)) {
        return SLC_ERR_NO_MEM;
    }
    if (!started_) {
        ThreadConfig cfg;
        cfg.stack_bytes = 256u * 1024u;
        cfg.guard_bytes = 65536u;
        cfg.name = "slc-timer";
        slc_err_t rc = thread_.start(&TimerHeap::thread_entry, this, cfg);
        if (rc != SLC_OK) {
            return rc;
        }
        started_ = true;
    }

    uint64_t id = next_id_++;
    if (id == 0) {
        id = next_id_++;
    }

    Entry e;
    e.deadline_ms = deadline_abs_ms;
    e.timer_id = id;
    e.group = grp;
    heap_[size_] = e;
    ++size_;
    sift_up_locked(size_ - 1);
    *out_timer_id = id;
    wake_cv_.notify_one();
    return SLC_OK;
}

void TimerHeap::cancel(uint64_t timer_id) noexcept {
    if (timer_id == 0) {
        return;
    }
    LockGuard lk(mu_);
    for (size_t i = 0; i < size_; ++i) {
        if (heap_[i].timer_id == timer_id) {
            remove_at_locked(i);
            wake_cv_.notify_one();
            break;
        }
    }
    const bool on_timer_thread =
        has_timer_tid_ && platform_thread_id_equal(platform_current_thread_id(), timer_tid_);
    if (!on_timer_thread) {
        while (firing_id_ == timer_id) {
            cancel_cv_.wait(mu_);
        }
    }
}

void TimerHeap::cancel_all() noexcept {
    LockGuard lk(mu_);
    size_ = 0;
    wake_cv_.notify_all();
    const bool on_timer_thread =
        has_timer_tid_ && platform_thread_id_equal(platform_current_thread_id(), timer_tid_);
    if (!on_timer_thread) {
        while (firing_id_ != 0u) {
            cancel_cv_.wait(mu_);
        }
    }
}

void TimerHeap::shutdown() noexcept {
    {
        LockGuard lk(mu_);
        if (!started_) {
            stop_ = true;
            return;
        }
        stop_ = true;
        size_ = 0;
        wake_cv_.notify_all();
    }
    (void)thread_.join();
}

void TimerHeap::thread_entry(void* raw) noexcept {
    static_cast<TimerHeap*>(raw)->run_loop();
}

void TimerHeap::run_loop() noexcept {
    LockGuard lk(mu_);
    timer_tid_ = platform_current_thread_id();
    has_timer_tid_ = true;
    for (;;) {
        if (stop_) {
            break;
        }
        if (size_ == 0) {
            wake_cv_.wait(mu_);
            continue;
        }
        const uint64_t next_deadline = heap_[0].deadline_ms;
        const uint64_t now = monotonic_now_ms();
        if (now < next_deadline) {
            (void)wake_cv_.wait_until_ms(mu_, next_deadline);
            continue;
        }
        Entry expired = heap_[0];
        remove_at_locked(0);
        firing_id_ = expired.timer_id;
        mu_.unlock();

        expired.group->on_soft_timeout();

        mu_.lock();
        firing_id_ = 0;
        cancel_cv_.notify_all();
    }
    has_timer_tid_ = false;
}

} // namespace core
} // namespace sluice
