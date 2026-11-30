#ifndef SLUICE_CORE_PRIORITY_POOL_H
#define SLUICE_CORE_PRIORITY_POOL_H

#include "core/platform_thread.h"
#include "core/timer_heap.h"
#include "core/worker_slot.h"

#include <sluice/sluice_c.h>

#include <atomic>
#include <cstddef>
#include <cstdint>
#include <new>

namespace sluice {
namespace core {

class ByteGateCore;
class GroupCore;
class OrderedCommitterCore;
class ResourceLaneCore;

struct TaskNode {
    TaskNode*         next = nullptr;
    uint64_t          enqueue_seq = 0;
    slc_priority_t    prio = SLC_PRIO_P1_COMPUTE;
    slc_lane_class_t  lane_cls = SLC_LANE_FAST;
    bool              pass_raw_slot_ws = true;
    slc_work_fn_t     fn = nullptr;
    void*             task_ctx = nullptr;
    void            (*destroy_ctx)(void*) = nullptr;
    GroupCore*        group = nullptr;
    uint32_t          ordinal = 0;
    ByteGateCore*     release_gate = nullptr;
    slc_lease_token_t release_lease = 0;
};

struct IntrusiveTaskQueue {
    TaskNode* head = nullptr;
    TaskNode* tail = nullptr;
    size_t    count = 0;

    void push(TaskNode* node) noexcept {
        node->next = nullptr;
        if (tail == nullptr) {
            head = node;
            tail = node;
        } else {
            tail->next = node;
            tail = node;
        }
        ++count;
    }

    TaskNode* pop() noexcept {
        if (head == nullptr) {
            return nullptr;
        }
        TaskNode* n = head;
        head = n->next;
        if (head == nullptr) {
            tail = nullptr;
        }
        n->next = nullptr;
        --count;
        return n;
    }

    bool empty() const noexcept { return head == nullptr; }
};

template <typename T>
struct RawPtrList {
    T**    items = nullptr;
    size_t count = 0;
    size_t cap = 0;

    RawPtrList() noexcept = default;
    RawPtrList(const RawPtrList&) = delete;
    RawPtrList& operator=(const RawPtrList&) = delete;

    ~RawPtrList() noexcept {
        delete[] items;
        items = nullptr;
        count = 0;
        cap = 0;
    }

    bool add(T* ptr) noexcept {
        if (count == cap) {
            const size_t new_cap = (cap == 0u) ? 8u : (cap * 2u);
            T** next = new (std::nothrow) T*[new_cap];
            if (next == nullptr) {
                return false;
            }
            for (size_t i = 0u; i < count; ++i) {
                next[i] = items[i];
            }
            delete[] items;
            items = next;
            cap = new_cap;
        }
        items[count++] = ptr;
        return true;
    }

    void remove(T* ptr) noexcept {
        for (size_t i = 0u; i < count; ++i) {
            if (items[i] == ptr) {
                items[i] = items[count - 1u];
                --count;
                return;
            }
        }
    }
};

class EngineCore {
public:
    EngineCore() noexcept = default;
    ~EngineCore() noexcept;

    EngineCore(const EngineCore&) = delete;
    EngineCore& operator=(const EngineCore&) = delete;

    static slc_err_t create(const slc_engine_options_t& opts, EngineCore** out) noexcept;

    slc_err_t request_close() noexcept;
    slc_err_t destroy(uint64_t quiesce_timeout_ms) noexcept;

    slc_err_t track_op_begin() noexcept;
    slc_err_t track_op_clone() noexcept;
    slc_err_t track_op_end() noexcept;

    slc_err_t post(slc_priority_t prio, slc_lane_class_t lane_cls,
                   slc_work_fn_t fn, void* task_ctx,
                   void (*destroy_ctx)(void*),
                   GroupCore* group, uint32_t ordinal,
                   bool pass_raw_slot_ws = true,
                   bool allow_during_drain = false,
                   ByteGateCore* release_gate = nullptr,
                   slc_lease_token_t release_lease = 0) noexcept;

    slc_err_t slot_borrow(uint64_t expected_type_tag, uint32_t* out_slot_id, void** out_ws) noexcept;
    slc_err_t slot_unborrow() noexcept;

    bool is_fork_poisoned() const noexcept;
    bool is_closing() const noexcept;
    uint32_t worker_count() const noexcept { return num_threads_; }
    bool in_worker_thread() const noexcept;
    slc_err_t get_stats(slc_engine_stats_t& out) const noexcept;

    bool try_enter_worker_block() noexcept {
        if (!in_worker_thread()) {
            return true;
        }
        uint32_t cur = blocked_workers_.load(std::memory_order_acquire);
        for (;;) {
            if (cur + 1u >= num_threads_) {
                return false;
            }
            if (blocked_workers_.compare_exchange_weak(
                    cur, cur + 1u, std::memory_order_acq_rel, std::memory_order_acquire)) {
                return true;
            }
        }
    }

    void leave_worker_block() noexcept {
        if (in_worker_thread()) {
            blocked_workers_.fetch_sub(1u, std::memory_order_acq_rel);
        }
    }

    TimerHeap& timer_heap() noexcept { return timer_heap_; }

    static uint32_t next_gate_salt() noexcept;

    void add_child_handle() noexcept {
        live_children_.fetch_add(1, std::memory_order_seq_cst);
    }
    void release_child_handle() noexcept {
        live_children_.fetch_sub(1, std::memory_order_seq_cst);
    }

    bool register_group(GroupCore* g) noexcept;
    void unregister_group(GroupCore* g) noexcept;
    bool register_gate(ByteGateCore* g) noexcept;
    void unregister_gate(ByteGateCore* g) noexcept;
    bool register_lane(ResourceLaneCore* l) noexcept;
    void unregister_lane(ResourceLaneCore* l) noexcept;
    bool register_committer(OrderedCommitterCore* c) noexcept;
    void unregister_committer(OrderedCommitterCore* c) noexcept;

private:
    struct WorkerStartArg {
        EngineCore* engine = nullptr;
        uint32_t    slot_id = 0;
    };

    static void worker_entry(void* raw) noexcept;
    void worker_loop(uint32_t slot_id) noexcept;
    TaskNode* pop_next_locked() noexcept;
    TaskNode* pop_fast_slow_locked(IntrusiveTaskQueue& q_fast,
                                   IntrusiveTaskQueue& q_slow,
                                   uint32_t& fast_burst) noexcept;
    void broadcast_closing_to_children() noexcept;

    uint64_t create_fork_gen_ = 0;
    uint32_t num_threads_ = 0;
    uint32_t fast_slow_weight_ratio_ = 3;
    uint32_t aging_threshold_seq_ = 64;

    mutable Mutex mu_;
    CondVar       work_cv_;
    CondVar       quiesce_cv_;

    IntrusiveTaskQueue q_p0_;
    IntrusiveTaskQueue q_p1_fast_;
    IntrusiveTaskQueue q_p1_slow_;
    IntrusiveTaskQueue q_p2_fast_;
    IntrusiveTaskQueue q_p2_slow_;
    IntrusiveTaskQueue free_nodes_;

    uint64_t enqueue_seq_ = 0;
    uint32_t p1_fast_burst_ = 0;
    uint32_t p2_fast_burst_ = 0;
    uint32_t p1_dispatch_streak_ = 0;

    bool     closing_ = false;
    bool     stop_workers_ = false;
    uint64_t active_tasks_ = 0;
    uint64_t tracked_ops_ = 0;

    std::atomic<bool>     atomic_closing_{false};
    std::atomic<uint64_t> live_children_{0};
    std::atomic<uint32_t> blocked_workers_{0};

    std::atomic<uint64_t> stat_active_tasks_{0};
    std::atomic<uint64_t> stat_tracked_ops_{0};
    std::atomic<uint64_t> stat_queued_p0_{0};
    std::atomic<uint64_t> stat_queued_p1_fast_{0};
    std::atomic<uint64_t> stat_queued_p1_slow_{0};
    std::atomic<uint64_t> stat_queued_p2_fast_{0};
    std::atomic<uint64_t> stat_queued_p2_slow_{0};
    std::atomic<uint64_t> stat_completed_tasks_{0};
    static_assert(std::atomic<uint64_t>::is_always_lock_free,
                  "EngineCore stats atomics must be lock-free");

    Mutex                         registry_mu_;
    RawPtrList<GroupCore>         groups_;
    RawPtrList<ByteGateCore>      gates_;
    RawPtrList<ResourceLaneCore>  lanes_;
    RawPtrList<OrderedCommitterCore> committers_;

    TimerHeap timer_heap_;

    WorkerSlot*     slots_ = nullptr;
    PlatformThread* threads_ = nullptr;
    WorkerStartArg* start_args_ = nullptr;
    int32_t*        pin_cpus_ = nullptr;
    uint32_t        pin_cpu_count_ = 0;
};

} // namespace core
} // namespace sluice

#endif // SLUICE_CORE_PRIORITY_POOL_H
