#include "core/timer_heap.h"

#include "core/byte_gate.h"
#include "core/fork_guard.h"
#include "core/group_core.h"
#include "core/priority_pool.h"
#include "core/resource_lane.h"
#include "core/test_hooks.h"
#include "core/timer_core.h"
#include "core/worker_slot.h"

#include <cassert>
#include <climits>
#include <new>

#if defined(_WIN32)
#ifndef WIN32_LEAN_AND_MEAN
#define WIN32_LEAN_AND_MEAN
#endif
#ifndef NOMINMAX
#define NOMINMAX
#endif
#include <windows.h>
#ifndef CREATE_WAITABLE_TIMER_HIGH_RESOLUTION
#define CREATE_WAITABLE_TIMER_HIGH_RESOLUTION 0x00000002u
#endif
#endif

#if defined(SLUICE_ENABLE_TEST_HOOKS)
SLUICE_DECLARE_TEST_HOOK(void, sluice_test_on_timer_before_target_fire, (void* target))
SLUICE_DECLARE_TEST_HOOK(void, sluice_test_on_timer_cancel_sync_wait, (void* target))
SLUICE_DECLARE_TEST_HOOK(void, sluice_test_on_timer_upsert, (void* target, uint64_t deadline_abs_ms))
#endif

namespace sluice {
namespace core {

TimerHeap::~TimerHeap() noexcept {
#if defined(_WIN32)
    if (win_hi_timer_ != nullptr) {
        ::CloseHandle(static_cast<HANDLE>(win_hi_timer_));
        win_hi_timer_ = nullptr;
    }
    if (win_wake_event_ != nullptr) {
        ::CloseHandle(static_cast<HANDLE>(win_wake_event_));
        win_wake_event_ = nullptr;
    }
#endif
    delete[] heap_;
    heap_ = nullptr;
    size_ = 0;
    cap_ = 0;
    group_entries_ = 0;
    reserved_slots_ = 0;
}

void TimerHeap::notify_timer_thread_locked(bool notify_all) noexcept {
#if defined(_WIN32)
    win_wake_pending_ = true;
    if (win_wake_event_ != nullptr) {
        (void)::SetEvent(static_cast<HANDLE>(win_wake_event_));
    }
#endif
    if (notify_all) {
        wake_cv_.notify_all();
    } else {
        wake_cv_.notify_one();
    }
}

bool TimerHeap::ensure_capacity_locked(size_t needed) noexcept {
    if (needed <= cap_) {
        return true;
    }
    size_t new_cap = (cap_ == 0u) ? 16u : cap_;
    while (new_cap < needed) {
        if (new_cap > (SIZE_MAX / 2u)) {
            return false;
        }
        new_cap *= 2u;
    }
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

slc_err_t TimerHeap::ensure_thread_started_locked() noexcept {
    if (!started_) {
#if defined(_WIN32)
        if (win_hi_timer_ == nullptr && win_wake_event_ == nullptr) {
            HANDLE h_timer = ::CreateWaitableTimerExW(
                nullptr, nullptr,
                CREATE_WAITABLE_TIMER_MANUAL_RESET | CREATE_WAITABLE_TIMER_HIGH_RESOLUTION,
                TIMER_ALL_ACCESS);
            if (h_timer != nullptr) {
                HANDLE h_ev = ::CreateEventW(nullptr, FALSE, FALSE, nullptr);
                if (h_ev != nullptr) {
                    win_hi_timer_ = static_cast<void*>(h_timer);
                    win_wake_event_ = static_cast<void*>(h_ev);
                } else {
                    ::CloseHandle(h_timer);
                }
            }
        }
#endif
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
    /* Wait until slc-timer finishes tls_set_timer_heap() and publishes timer_tid_. */
    while (!has_timer_tid_ && !stop_) {
        wake_cv_.wait(mu_);
    }
    if (stop_ || closing_) {
        return SLC_ERR_ENGINE_CLOSING;
    }
    return SLC_OK;
}

void TimerHeap::place_entry_locked(size_t idx, const Entry& e) noexcept {
    heap_[idx] = e;
    if (e.back_idx != nullptr) {
        *e.back_idx = idx;
    }
}

void TimerHeap::swap_entries_locked(size_t a, size_t b) noexcept {
    if (a == b) {
        return;
    }
    Entry tmp = heap_[a];
    place_entry_locked(a, heap_[b]);
    place_entry_locked(b, tmp);
}

void TimerHeap::clear_all_locked() noexcept {
    for (size_t i = 0; i < size_; ++i) {
        if (heap_[i].back_idx != nullptr) {
            *heap_[i].back_idx = kInvalidTimerHeapIndex;
        }
    }
    size_ = 0u;
    group_entries_ = 0u;
}

void TimerHeap::sift_up_locked(size_t idx) noexcept {
    while (idx > 0u) {
        const size_t parent = (idx - 1u) / 2u;
        if (heap_[parent].deadline_ns <= heap_[idx].deadline_ns) {
            break;
        }
        swap_entries_locked(parent, idx);
        idx = parent;
    }
}

void TimerHeap::sift_down_locked(size_t idx) noexcept {
    for (;;) {
        size_t smallest = idx;
        const size_t left = idx * 2u + 1u;
        const size_t right = idx * 2u + 2u;
        if (left < size_ && heap_[left].deadline_ns < heap_[smallest].deadline_ns) {
            smallest = left;
        }
        if (right < size_ && heap_[right].deadline_ns < heap_[smallest].deadline_ns) {
            smallest = right;
        }
        if (smallest == idx) {
            break;
        }
        swap_entries_locked(idx, smallest);
        idx = smallest;
    }
}

void TimerHeap::remove_at_locked(size_t idx) noexcept {
    assert(idx < size_);
    if (heap_[idx].kind == TimerTargetKind::Group && group_entries_ > 0u) {
        --group_entries_;
    }
    if (heap_[idx].back_idx != nullptr) {
        *heap_[idx].back_idx = kInvalidTimerHeapIndex;
    }
    const size_t last = size_ - 1u;
    --size_;
    if (idx != last) {
        place_entry_locked(idx, heap_[last]);
        if (idx > 0u && heap_[idx].deadline_ns < heap_[(idx - 1u) / 2u].deadline_ns) {
            sift_up_locked(idx);
        } else {
            sift_down_locked(idx);
        }
    }
}

slc_err_t TimerHeap::reserve_slot() noexcept {
    LockGuard lk(mu_);
    if (stop_ || closing_) {
        return SLC_ERR_ENGINE_CLOSING;
    }
    /* Start/wait BEFORE overflow and capacity checks: wake_cv_.wait(mu_) drops mu_. */
    slc_err_t rc = ensure_thread_started_locked();
    if (rc != SLC_OK) {
        return rc;
    }
    if (reserved_slots_ == SIZE_MAX || group_entries_ > (SIZE_MAX - reserved_slots_ - 1u)) {
        return SLC_ERR_NO_MEM;
    }
    if (!ensure_capacity_locked(group_entries_ + reserved_slots_ + 1u)) {
        return SLC_ERR_NO_MEM;
    }
    ++reserved_slots_;
    return SLC_OK;
}

void TimerHeap::release_slot() noexcept {
    LockGuard lk(mu_);
    if (reserved_slots_ > 0u) {
        --reserved_slots_;
    }
}

slc_err_t TimerHeap::schedule(uint64_t deadline_abs_ms, GroupCore* grp,
                              uint64_t* out_timer_id, size_t* back_idx) noexcept {
    if (grp == nullptr || out_timer_id == nullptr || back_idx == nullptr) {
        return SLC_ERR_INVALID_ARG;
    }
    *out_timer_id = 0;

    LockGuard lk(mu_);
    if (stop_ || closing_) {
        return SLC_ERR_ENGINE_CLOSING;
    }
    /* Start/wait BEFORE overflow and capacity checks: wake_cv_.wait(mu_) drops mu_. */
    slc_err_t rc = ensure_thread_started_locked();
    if (rc != SLC_OK) {
        return rc;
    }
    assert(*back_idx == kInvalidTimerHeapIndex);
    if (group_entries_ == SIZE_MAX || reserved_slots_ > (SIZE_MAX - group_entries_ - 1u)) {
        return SLC_ERR_NO_MEM;
    }
    if (!ensure_capacity_locked(group_entries_ + 1u + reserved_slots_)) {
        return SLC_ERR_NO_MEM;
    }

    uint64_t id = next_id_++;
    if (id == 0u) {
        id = next_id_++;
    }

    Entry e;
    e.deadline_ns = ms_to_ns_sat(deadline_abs_ms);
    e.timer_id = id;
    e.target = grp;
    e.back_idx = back_idx;
    e.kind = TimerTargetKind::Group;
    place_entry_locked(size_, e);
    ++size_;
    ++group_entries_;
    sift_up_locked(size_ - 1u);
    *out_timer_id = id;
    if (*back_idx == 0u) {
        notify_timer_thread_locked(false);
    }
    return SLC_OK;
}

void TimerHeap::cancel(uint64_t timer_id, size_t* back_idx) noexcept {
    if (timer_id == 0u || back_idx == nullptr) {
        return;
    }
    LockGuard lk(mu_);
    auto try_remove_locked = [&]() noexcept {
        const size_t idx = *back_idx;
        if (idx != kInvalidTimerHeapIndex && idx < size_ &&
            heap_[idx].timer_id == timer_id && heap_[idx].kind == TimerTargetKind::Group &&
            heap_[idx].back_idx == back_idx) {
            remove_at_locked(idx);
            if (idx == 0u) {
                notify_timer_thread_locked(false);
            }
        }
    };
    try_remove_locked();
    const bool on_timer_thread =
        has_timer_tid_ && platform_thread_id_equal(platform_current_thread_id(), timer_tid_);
    if (!on_timer_thread) {
        if (firing_id_ == timer_id) {
            ++cancel_waiters_;
            while (firing_id_ == timer_id) {
                cancel_cv_.wait(mu_);
            }
            --cancel_waiters_;
        }
        /* Re-check under mu_ after waiting for in-flight firing to exit. */
        try_remove_locked();
    }
    assert(*back_idx == kInvalidTimerHeapIndex);
}

void TimerHeap::upsert_target_nonblocking(void* target, TimerTargetKind kind,
                                          uint64_t deadline_abs_ms, size_t* back_idx) noexcept {
#if defined(SLUICE_ENABLE_TEST_HOOKS)
    if (target != nullptr && back_idx != nullptr) {
        LockGuard lk(mu_);
        if (!stop_ && !closing_) {
            if (auto fn = SLUICE_GET_TEST_HOOK(sluice_test_on_timer_upsert); fn != nullptr) {
                fn(target, deadline_abs_ms);
            }
        }
    }
#endif
    upsert_target_ns_nonblocking(target, kind, ms_to_ns_sat(deadline_abs_ms), 0u, back_idx);
}

void TimerHeap::upsert_target_ns_nonblocking(void* target, TimerTargetKind kind,
                                             uint64_t deadline_abs_ns, uint64_t timer_id,
                                             size_t* back_idx) noexcept {
    if (target == nullptr || back_idx == nullptr) {
        return;
    }
    LockGuard lk(mu_);
    if (stop_ || closing_) {
        return;
    }
    const size_t idx = *back_idx;
    if (idx != kInvalidTimerHeapIndex) {
        assert(idx < size_ && heap_[idx].target == target &&
               heap_[idx].kind == kind && heap_[idx].back_idx == back_idx);
        if (idx < size_ && heap_[idx].target == target &&
            heap_[idx].kind == kind && heap_[idx].back_idx == back_idx) {
            const uint64_t old_dl = heap_[idx].deadline_ns;
            heap_[idx].deadline_ns = deadline_abs_ns;
            if (timer_id != 0u) {
                heap_[idx].timer_id = timer_id;
            }
            if (deadline_abs_ns < old_dl) {
                sift_up_locked(idx);
                if (*back_idx == 0u) {
                    notify_timer_thread_locked(false);
                }
            } else if (deadline_abs_ns > old_dl) {
                sift_down_locked(idx);
            }
            return;
        }
    }
    assert(size_ < cap_ && "reserved_slots_ must guarantee capacity for ACTIVE target");
    if (size_ >= cap_) {
        return;
    }
    uint64_t id = timer_id;
    if (id == 0u) {
        id = next_id_++;
        if (id == 0u) {
            id = next_id_++;
        }
    }
    Entry e;
    e.deadline_ns = deadline_abs_ns;
    e.timer_id = id;
    e.target = target;
    e.back_idx = back_idx;
    e.kind = kind;
    place_entry_locked(size_, e);
    ++size_;
    sift_up_locked(size_ - 1u);
    if (*back_idx == 0u) {
        notify_timer_thread_locked(false);
    }
}

void TimerHeap::disarm_target(void* target, TimerTargetKind kind, size_t* back_idx) noexcept {
    if (target == nullptr || back_idx == nullptr) {
        return;
    }
    LockGuard lk(mu_);
    const size_t idx = *back_idx;
    if (idx != kInvalidTimerHeapIndex && idx < size_ &&
        heap_[idx].target == target && heap_[idx].kind == kind &&
        heap_[idx].back_idx == back_idx) {
        remove_at_locked(idx);
        if (idx == 0u) {
            notify_timer_thread_locked(false);
        }
    }
}

void TimerHeap::cancel_target_sync(void* target, TimerTargetKind kind,
                                   size_t* back_idx) noexcept {
    if (target == nullptr || back_idx == nullptr) {
        return;
    }
    LockGuard lk(mu_);
    auto try_remove_locked = [&]() noexcept {
        const size_t idx = *back_idx;
        if (idx != kInvalidTimerHeapIndex && idx < size_ &&
            heap_[idx].target == target && heap_[idx].kind == kind &&
            heap_[idx].back_idx == back_idx) {
            remove_at_locked(idx);
            if (idx == 0u) {
                notify_timer_thread_locked(false);
            }
        }
    };
    try_remove_locked();
    const bool on_timer_thread =
        has_timer_tid_ && platform_thread_id_equal(platform_current_thread_id(), timer_tid_);
    if (!on_timer_thread) {
        if (firing_target_ == target) {
            ++cancel_waiters_;
            while (firing_target_ == target) {
#if defined(SLUICE_ENABLE_TEST_HOOKS)
                if (auto fn = SLUICE_GET_TEST_HOOK(sluice_test_on_timer_cancel_sync_wait);
                    fn != nullptr) {
                    fn(target);
                }
#endif
                cancel_cv_.wait(mu_);
            }
            --cancel_waiters_;
        }
        /* Re-check under mu_ after waiting for in-flight firing to exit: if the
         * exiting callback re-armed a new heap entry before seeing closing_, remove
         * it now so return guarantees 0 firing, 0 heap entries, and invalid back_idx. */
        try_remove_locked();
    }
    assert(*back_idx == kInvalidTimerHeapIndex);
}

bool TimerHeap::is_timer_thread() const noexcept {
    return tls_is_timer_heap(this);
}

bool TimerHeap::in_any_timer_thread() noexcept {
    return tls_in_any_timer_thread();
}

void TimerHeap::begin_closing() noexcept {
    LockGuard lk(mu_);
    closing_ = true;
    clear_all_locked();
    notify_timer_thread_locked(true);
}

bool TimerHeap::shutdown() noexcept {
    {
        LockGuard lk(mu_);
        if (!started_) {
            stop_ = true;
            clear_all_locked();
            return true;
        }
        stop_ = true;
        clear_all_locked();
        notify_timer_thread_locked(true);
    }
    return thread_.join();
}

void TimerHeap::thread_entry(void* raw) noexcept {
    static_cast<TimerHeap*>(raw)->run_loop();
}

void TimerHeap::run_loop() noexcept {
    tls_set_timer_heap(this);
    UniqueLock lk(mu_);
    timer_tid_ = platform_current_thread_id();
    has_timer_tid_ = true;
    wake_cv_.notify_all();
    for (;;) {
        if (stop_) {
            break;
        }
        if (size_ == 0u) {
            wake_cv_.wait(mu_);
            continue;
        }
        const uint64_t next_deadline = heap_[0].deadline_ns;
        const uint64_t now = timer_now_ns();
        if (now < next_deadline) {
#if defined(_WIN32)
            if (win_hi_timer_ != nullptr && win_wake_event_ != nullptr) {
                /*
                 * All SetEvent() calls happen under mu_ inside
                 * notify_timer_thread_locked(). Since stop_, size_, and
                 * heap_[0].deadline_ns were already inspected under mu_,
                 * clearing win_wake_pending_ and resetting win_wake_event_
                 * here while still holding mu_ cannot lose a wakeup and
                 * avoids a redundant SetWaitableTimer + WaitForMultipleObjects
                 * round-trip after every prior wake.
                 */
                win_wake_pending_ = false;
                (void)::ResetEvent(static_cast<HANDLE>(win_wake_event_));
                constexpr uint64_t kMaxWaitSliceNs = UINT64_C(3600) * UINT64_C(1000000000);
                const uint64_t diff_ns = next_deadline - now;
                const uint64_t clamped_ns = (diff_ns > kMaxWaitSliceNs) ? kMaxWaitSliceNs : diff_ns;
                const uint64_t ticks_100ns = (clamped_ns + 99u) / 100u;
                LARGE_INTEGER due;
                due.QuadPart = -static_cast<LONGLONG>(ticks_100ns > 0u ? ticks_100ns : UINT64_C(1));
                if (::SetWaitableTimer(static_cast<HANDLE>(win_hi_timer_), &due, 0,
                                       nullptr, nullptr, FALSE) != 0) {
                    mu_.unlock();
                    HANDLE hs[2] = {
                        static_cast<HANDLE>(win_wake_event_),
                        static_cast<HANDLE>(win_hi_timer_),
                    };
                    (void)::WaitForMultipleObjects(2u, hs, FALSE, INFINITE);
                    mu_.lock();
                    win_wake_pending_ = false;
                    continue;
                }
            }
#endif
            (void)wake_cv_.wait_until_ns(mu_, to_raw_wait_deadline_ns(now, next_deadline));
            continue;
        }
        Entry expired = heap_[0];
        remove_at_locked(0u);
        firing_id_ = expired.timer_id;
        firing_target_ = expired.target;
        mu_.unlock();

#if defined(SLUICE_ENABLE_TEST_HOOKS)
        if (auto fn = SLUICE_GET_TEST_HOOK(sluice_test_on_timer_before_target_fire);
            fn != nullptr) {
            fn(expired.target);
        }
#endif

        OpState* batch_head = nullptr;
        OpState* batch_tail = nullptr;
        TimerFireInfo user_fire{};
        if (expired.kind == TimerTargetKind::Group) {
            static_cast<GroupCore*>(expired.target)->on_soft_timeout(batch_head, batch_tail);
        } else if (expired.kind == TimerTargetKind::Gate) {
            static_cast<ByteGateCore*>(expired.target)->on_deadline_timer(batch_head, batch_tail);
        } else if (expired.kind == TimerTargetKind::Lane) {
            static_cast<ResourceLaneCore*>(expired.target)->on_deadline_timer(batch_head, batch_tail);
        } else if (expired.kind == TimerTargetKind::UserTimer) {
            static_cast<TimerCore*>(expired.target)->on_timer_fire(expired.timer_id, user_fire);
        } else if (expired.kind == TimerTargetKind::UserTimerOp) {
            static_cast<EngineCore*>(expired.target)->on_timer_op_deadline(batch_head, batch_tail);
        }

        /* Target access is complete: release firing_id_/firing_target_ BEFORE running user
         * callbacks in dispatch_op_batch() or UserTimer callback/CQ dispatch so target::destroy()
         * cannot deadlock with a callback and UserTimer callbacks may re-arm cleanly. */
        mu_.lock();
        firing_id_ = 0u;
        firing_target_ = nullptr;
        if (cancel_waiters_ > 0u) {
            cancel_cv_.notify_all();
        }
        mu_.unlock();

        if (user_fire.should_dispatch) {
            if (user_fire.cq != nullptr) {
                if (!user_fire.cq->enqueue_link(&user_fire.cq_node->link)) {
                    lk.release();
                    tls_set_timer_heap(nullptr);
                    return;
                }
            } else if (user_fire.cb != nullptr) {
                const uint64_t saved_fork_gen = fork_guard_generation();
                {
                    TlsCallbackScope cb_scope;
                    user_fire.cb(user_fire.user_ctx, user_fire.ec, user_fire.user_tag);
                }
                if (fork_guard_generation() != saved_fork_gen) {
                    lk.release();
                    tls_set_timer_heap(nullptr);
                    return;
                }
                if (user_fire.timer != nullptr) {
                    user_fire.timer->on_timer_callback_done();
                }
            }
        }

        if (batch_head != nullptr) {
            if (!dispatch_op_batch(batch_head, batch_tail)) {
                lk.release();
                tls_set_timer_heap(nullptr);
                return;
            }
        }

        mu_.lock();
    }
    has_timer_tid_ = false;
    tls_set_timer_heap(nullptr);
}

} // namespace core
} // namespace sluice
