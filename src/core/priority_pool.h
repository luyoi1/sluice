#ifndef SLUICE_CORE_PRIORITY_POOL_H
#define SLUICE_CORE_PRIORITY_POOL_H

#include "core/cacheline.h"
#include "core/latency_hist.h"
#include "core/op_state.h"
#include "core/platform_thread.h"
#include "core/test_hooks.h"
#include "core/timer_heap.h"
#include "core/trace_ring.h"
#include "core/worker_slot.h"

#include <sluice/sluice_c.h>

#include <atomic>
#include <cstddef>
#include <cstdint>
#include <new>
#include <type_traits>

#if defined(SLUICE_ENABLE_TEST_HOOKS)
SLUICE_DECLARE_TEST_HOOK(bool, sluice_test_should_fail_registry_grow, (void))
#endif

namespace sluice {
namespace core {

class ByteGateCore;
class GroupCore;
class OrderedCommitterCore;
class ResourceLaneCore;
class TimerCore;

struct TaskNode {
    static constexpr uint32_t kStatePooled = 0x534C5450u; /* "SLTP" */
    static constexpr uint32_t kStateIdle   = 0x534C5449u; /* "SLTI" */
    static constexpr uint32_t kStateArmed  = 0x534C5441u; /* "SLTA" */

    TaskNode*             next = nullptr;
    uint64_t              enqueue_seq = 0;
    std::atomic<uint32_t> state{kStatePooled};
    slc_priority_t        prio = SLC_PRIO_P1_COMPUTE;
    slc_lane_class_t      lane_cls = SLC_LANE_FAST;
    bool                  pass_raw_slot_ws = true;
    bool                  is_intrusive = false;
    slc_work_fn_t         fn = nullptr;
    void*                 task_ctx = nullptr;
    void                (*destroy_ctx)(void*) = nullptr;
    GroupCore*            group = nullptr;
    uint32_t              ordinal = 0;
    uint32_t              reserved_pad = 0;
    ByteGateCore*         release_gate = nullptr;
    slc_lease_token_t     release_lease = 0;
    /* SLUICE_1.6 trace ticket ID (88B) + SLUICE_1.7 enqueue timestamp (96B / 120B) */
    uint64_t              trace_ticket_id = 0u;
    uint64_t              enqueue_ts_ns = 0u;
};

static constexpr uint64_t kTaskNodeInitMagic = UINT64_C(0x534C544E494E4954); /* "SLTNINIT" */

static_assert(std::atomic<uint32_t>::is_always_lock_free && sizeof(std::atomic<uint32_t>) == 4u,
              "TaskNode::state must be a 4-byte lock-free atomic");
static_assert(sizeof(TaskNode) <= sizeof(slc_task_node_t::opaque_storage),
              "TaskNode must fit inside 120-byte slc_task_node_t::opaque_storage");
static_assert(sizeof(TaskNode) == 96u || sizeof(void*) != 8u,
              "LP64/LLP64 TaskNode must remain 96 bytes (fits inside 120B opaque_storage)");
static_assert(alignof(TaskNode) <= alignof(slc_task_node_t),
              "TaskNode alignment must not exceed slc_task_node_t");
static_assert((offsetof(slc_task_node_t, opaque_storage) % alignof(TaskNode)) == 0u,
              "opaque_storage offset must preserve TaskNode alignment");
static_assert(std::is_standard_layout<TaskNode>::value &&
              std::is_trivially_destructible<TaskNode>::value,
              "TaskNode must be standard-layout and trivially destructible");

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
#if defined(SLUICE_ENABLE_TEST_HOOKS)
            if (auto fn = SLUICE_GET_TEST_HOOK(sluice_test_should_fail_registry_grow);
                fn != nullptr && fn()) {
                return false;
            }
#endif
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

    static slc_err_t task_node_init(slc_task_node_t* raw, size_t node_size) noexcept;
    static slc_err_t arm_task_node(slc_task_node_t* raw, TaskNode** out) noexcept;

    slc_err_t post_armed_node(TaskNode* node, slc_priority_t prio, slc_lane_class_t lane_cls,
                              slc_work_fn_t fn, void* task_ctx,
                              void (*destroy_ctx)(void*),
                              GroupCore* group, uint32_t ordinal,
                              bool pass_raw_slot_ws = true,
                              bool allow_during_drain = false,
                              ByteGateCore* release_gate = nullptr,
                              slc_lease_token_t release_lease = 0) noexcept;

    slc_err_t post_node(slc_task_node_t* raw, slc_priority_t prio, slc_lane_class_t lane_cls,
                        slc_work_fn_t fn, void* task_ctx,
                        void (*destroy_ctx)(void*)) noexcept;

    slc_err_t post_batch(const slc_engine_batch_item_t* items, size_t count,
                         size_t* out_submitted) noexcept;

    slc_err_t slot_borrow(uint64_t expected_type_tag, uint32_t* out_slot_id, void** out_ws) noexcept;
    slc_err_t slot_unborrow() noexcept;

    bool is_fork_poisoned() const noexcept;
    uint64_t create_fork_gen() const noexcept { return create_fork_gen_; }
    bool is_closing() const noexcept;
    uint32_t worker_count() const noexcept { return num_threads_; }
    bool in_worker_thread() const noexcept;
    static bool in_any_worker_thread() noexcept;
    static EngineCore* current_worker_engine() noexcept {
        return static_cast<EngineCore*>(g_tls_slot.engine);
    }
    static constexpr uint32_t kEngineObjId = 1u;

    slc_err_t get_stats(slc_engine_stats_t& out) const noexcept;
    slc_err_t get_latency(slc_latency_hist_t* out_qw, slc_latency_hist_t* out_ex) const noexcept;
    slc_err_t set_trace_mask(uint32_t mask) noexcept;
    slc_err_t get_trace_mask(uint32_t* out_mask) const noexcept;
    slc_err_t drain_trace(slc_trace_event_t* out_events,
                          size_t max_events,
                          size_t* out_count,
                          uint64_t* out_dropped_total,
                          uint32_t* out_flags) noexcept;

    inline bool trace_enabled(uint32_t bit) const noexcept {
        return SLUICE_UNLIKELY(
            (trace_mask_.load(std::memory_order_relaxed) & bit) != 0u);
    }

    inline uint64_t trace_next_ticket_id() noexcept {
        return (trace_ring_ != nullptr) ? trace_ring_->next_ticket_id() : 0u;
    }

    inline uint64_t trace_next_cause_id() noexcept {
        return (trace_ring_ != nullptr) ? trace_ring_->next_cause_id() : 0u;
    }

    inline void trace_emit(slc_trace_event_t& ev) noexcept {
        if (trace_ring_ != nullptr) {
            trace_ring_->emit(ev);
        }
    }

    uint32_t alloc_obj_id() noexcept {
        for (;;) {
            const uint32_t id = next_obj_id_.fetch_add(1u, std::memory_order_relaxed);
            if (id >= 2u) {
                return id;
            }
        }
    }

    /*
     * Unified worker-parking accounting across Committer submit, Gate acquire_sync,
     * and Lane run_sync/run_sync_prio.
     * Lower 32 bits: total_blocked workers of this Engine.
     * Upper 32 bits: p0_blocked workers (waiting on this Engine's P0 drain progress).
     * Whenever requires_p0 is true, p0_blocked > 0, OR this Engine already has queued P0
     * work (stat_queued_p0_ > 0), at least one worker must remain unblocked so P0 drain
     * tasks can always make forward progress.
     */
    bool try_enter_worker_block(bool requires_p0) noexcept {
        uint64_t cur = worker_block_state_.load(std::memory_order_acquire);
        for (;;) {
            const uint32_t total = static_cast<uint32_t>(cur & 0xFFFFFFFFu);
            const uint32_t p0 = static_cast<uint32_t>(cur >> 32);
            const bool would_park_last = (total + 1u >= num_threads_);
            const bool has_pending_p0 =
                would_park_last && (stat_queued_p0_.load(std::memory_order_seq_cst) > 0u);
            const bool need_active_worker = requires_p0 || (p0 > 0u) || has_pending_p0;
            if (need_active_worker && would_park_last) {
                return false;
            }
            const uint32_t next_total = total + 1u;
            const uint32_t next_p0 = requires_p0 ? (p0 + 1u) : p0;
            const uint64_t next =
                (static_cast<uint64_t>(next_p0) << 32) | static_cast<uint64_t>(next_total);
            if (worker_block_state_.compare_exchange_weak(
                    cur, next, std::memory_order_seq_cst, std::memory_order_acquire)) {
                if (would_park_last && !requires_p0 &&
                    stat_queued_p0_.load(std::memory_order_seq_cst) > 0u) {
                    leave_worker_block(false);
                    return false;
                }
                return true;
            }
        }
    }

    void leave_worker_block(bool requires_p0) noexcept {
        const uint64_t delta = (requires_p0 ? (uint64_t{1} << 32) : 0u) | uint64_t{1};
        worker_block_state_.fetch_sub(delta, std::memory_order_acq_rel);
    }

    TimerHeap& timer_heap() noexcept { return timer_heap_; }

    static uint32_t next_gate_salt() noexcept;
    static inline uint32_t next_lane_tag_from_atomic(std::atomic<uint32_t>& seq) noexcept {
        for (;;) {
            const uint32_t tag =
                seq.fetch_add(0x9E3779B9u, std::memory_order_relaxed) & 0xFFFFFu;
            if (tag != 0u) {
                return tag;
            }
        }
    }
    static uint32_t next_lane_tag() noexcept;

    void add_child_handle() noexcept {
        live_children_.fetch_add(1, std::memory_order_seq_cst);
    }
    void release_child_handle() noexcept {
        live_children_.fetch_sub(1, std::memory_order_seq_cst);
    }

    slc_err_t register_group(GroupCore* g) noexcept;
    void unregister_group(GroupCore* g) noexcept;
    slc_err_t register_gate(ByteGateCore* g) noexcept;
    void unregister_gate(ByteGateCore* g) noexcept;
    slc_err_t register_lane(ResourceLaneCore* l) noexcept;
    void unregister_lane(ResourceLaneCore* l) noexcept;
    slc_err_t register_committer(OrderedCommitterCore* c) noexcept;
    void unregister_committer(OrderedCommitterCore* c) noexcept;
    slc_err_t register_timer(TimerCore* t) noexcept;
    void unregister_timer(TimerCore* t) noexcept;

    /* SLUICE_1.7 zero-alloc inline timer op (reuses single TimerHeap slot + DeadlineRbTree) */
    slc_err_t timer_arm_op(uint64_t delay_ms_or_abs_ns,
                           uint32_t arm_mode,
                           const slc_op_attrs_t* attrs_or_null,
                           slc_op_storage_t* storage,
                           slc_timer_fire_fn_t cb_or_null,
                           void* cb_or_cq_ctx,
                           slc_op_t* out_op) noexcept;
    bool cancel_timer_op_from_api(OpState* op) noexcept;
    void on_timer_op_deadline(OpState*& batch_head, OpState*& batch_tail) noexcept;
    void on_timer_op_retired() noexcept;

private:
    struct StartupLatch;
    struct WorkerStartArg {
        EngineCore*   engine = nullptr;
        uint32_t      slot_id = 0;
        StartupLatch* startup = nullptr;
    };

    static void worker_entry(void* raw) noexcept;
    void worker_loop(uint32_t slot_id) noexcept;
    void enqueue_task_no_wake_locked(TaskNode* node,
                                     slc_priority_t prio,
                                     slc_lane_class_t lane_cls) noexcept;
    bool enqueue_task_locked(TaskNode* node,
                             slc_priority_t prio,
                             slc_lane_class_t lane_cls) noexcept;
    void finish_notify_offlock() noexcept;
    void finish_notify_batch_offlock(uint32_t to_wake, bool notify_all_hint) noexcept;
    TaskNode* pop_next_locked() noexcept;
    TaskNode* pop_fast_slow_locked(IntrusiveTaskQueue& q_fast,
                                   IntrusiveTaskQueue& q_slow,
                                   uint32_t& fast_burst) noexcept;
    [[nodiscard]] bool broadcast_closing_to_children() noexcept;
    void cancel_all_timer_ops_on_closing(OpState*& batch_head, OpState*& batch_tail,
                                         uint64_t close_cause_id = 0u) noexcept;

    struct alignas(kCacheLineBytes) SlotLocalPool {
        TaskNode* free_head = nullptr;
        uint32_t  free_count = 0u;
    };
    static constexpr uint32_t kSlotLocalFreeCap = 16u;

    /* Zone 0: Read-only + write-once closing flag (shared S-state across all cores) */
    uint64_t              create_fork_gen_ = 0;
    WorkerSlot*           slots_ = nullptr;
    SlotLocalPool*        local_pools_ = nullptr;
    uint32_t              num_threads_ = 0;
    uint32_t              fast_slow_weight_ratio_ = 3;
    uint32_t              aging_threshold_seq_ = 64;
    std::atomic<bool>     atomic_closing_{false};
    bool                  track_latency_ = false;
    std::atomic<uint32_t> trace_mask_{0u};
    TraceRing*            trace_ring_ = nullptr;
    ExecHistShard*        queue_wait_shards_ = nullptr;
    ExecHistShard*        exec_shards_ = nullptr;

    /* Zone 1: Hot pool mutex and primary P1-FAST scheduling state */
    alignas(kCacheLineBytes) mutable Mutex mu_;
    bool               closing_ = false;
    bool               stop_workers_ = false;
    uint32_t           idle_workers_ = 0;
    uint32_t           pending_wakeups_ = 0;
    uint64_t           enqueue_seq_ = 0;
    IntrusiveTaskQueue q_p1_fast_;

    /* Zone 1b: Secondary queues and scheduling counters under mu_ */
    IntrusiveTaskQueue q_p0_;
    IntrusiveTaskQueue q_p1_slow_;
    IntrusiveTaskQueue q_p2_fast_;
    IntrusiveTaskQueue q_p2_slow_;
    IntrusiveTaskQueue free_nodes_;
    uint32_t           p1_fast_burst_ = 0;
    uint32_t           p2_fast_burst_ = 0;
    uint32_t           p1_dispatch_streak_ = 0;

    /* Zone 2: Condition variables and off-lock wakeup destruction fence */
    static constexpr uint32_t kNotifierWait = uint32_t{1} << 31;
    alignas(kCacheLineBytes) CondVar work_cv_;
    CondVar                          quiesce_cv_;
    std::atomic<uint32_t>            active_notifiers_{0};
    static_assert(std::atomic<uint32_t>::is_always_lock_free,
                  "EngineCore::active_notifiers_ must be lock-free");

    /* Zone 3: Lock-free stats mirrors & lock-free Phase-1 quiesce state words */
    static constexpr uint64_t kTrackStopBit    = uint64_t{1} << 63;
    static constexpr uint64_t kTrackClosingBit = uint64_t{1} << 62;
    static constexpr uint64_t kTrackCountMask  = (uint64_t{1} << 62) - 1u;
    static constexpr uint64_t kTimerClosingBit = uint64_t{1} << 63;
    static constexpr uint64_t kTimerCountMask  = (uint64_t{1} << 63) - 1u;

    alignas(kCacheLineBytes) std::atomic<uint64_t> stat_active_tasks_{0};
    std::atomic<uint64_t> stat_completed_tasks_{0};
    std::atomic<uint64_t> stat_queued_p1_fast_{0};
    std::atomic<uint64_t> stat_queued_p1_slow_{0};
    std::atomic<uint64_t> stat_queued_p2_fast_{0};
    std::atomic<uint64_t> stat_queued_p2_slow_{0};
    std::atomic<uint64_t> tracked_state_{0};
    std::atomic<uint64_t> stat_queued_p0_{0};
    std::atomic<uint64_t> pending_timer_state_{0};
    static_assert(std::atomic<uint64_t>::is_always_lock_free,
                  "EngineCore stats and quiesce state atomics must be lock-free");

    struct BroadcastOwner {
        PlatformThreadId tid{};
        BroadcastOwner* next = nullptr;
    };

    /* Zone 4: Cold governance, child registries, worker threads, and TimerHeap */
    alignas(kCacheLineBytes) std::atomic<uint64_t> worker_block_state_{0};
    std::atomic<uint64_t>            live_children_{0};
    std::atomic<uint32_t>            next_obj_id_{2u};
    Mutex                            registry_mu_;
    BroadcastOwner*                  active_broadcasters_ = nullptr;
    RawPtrList<GroupCore>            groups_;
    RawPtrList<ByteGateCore>         gates_;
    RawPtrList<ResourceLaneCore>     lanes_;
    RawPtrList<OrderedCommitterCore> committers_;
    RawPtrList<TimerCore>            timers_;
    Mutex                            timer_op_mu_;
    bool                             timer_op_closing_ = false;
    bool                             timer_op_slot_reserved_ = false;
    size_t                           timer_op_heap_idx_ = kInvalidTimerHeapIndex;
    UserTimerDeadlineTree            timer_op_tree_;
    PlatformThread*                  threads_ = nullptr;
    WorkerStartArg*                  start_args_ = nullptr;
    int32_t*                         pin_cpus_ = nullptr;
    uint32_t                         pin_cpu_count_ = 0;
    TimerHeap                        timer_heap_;
};

class BlockedWorkerScope {
public:
    explicit BlockedWorkerScope(EngineCore* caller_eng, bool requires_p0) noexcept
        : caller_eng_(caller_eng), requires_p0_(requires_p0) {}

    ~BlockedWorkerScope() noexcept {
        leave_if_entered();
    }

    BlockedWorkerScope(const BlockedWorkerScope&) = delete;
    BlockedWorkerScope& operator=(const BlockedWorkerScope&) = delete;

    bool enter_if_needed() noexcept {
        if (active_ || caller_eng_ == nullptr) {
            return true;
        }
        if (!caller_eng_->try_enter_worker_block(requires_p0_)) {
            return false;
        }
        active_ = true;
        return true;
    }

    void leave_if_entered() noexcept {
        if (active_) {
            caller_eng_->leave_worker_block(requires_p0_);
            active_ = false;
        }
    }

private:
    EngineCore* caller_eng_ = nullptr;
    bool        requires_p0_ = false;
    bool        active_ = false;
};

} // namespace core
} // namespace sluice

#endif // SLUICE_CORE_PRIORITY_POOL_H
