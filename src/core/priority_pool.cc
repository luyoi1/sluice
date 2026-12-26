#include "core/priority_pool.h"

#include "core/abi_utils.h"
#include "core/byte_gate.h"
#include "core/cgroup_topology.h"
#include "core/fork_guard.h"
#include "core/group_core.h"
#include "core/internal_helpers.h"
#include "core/op_state.h"
#include "core/ordered_committer.h"
#include "core/resource_lane.h"
#include "core/test_hooks.h"
#include "core/timer_core.h"
#include "core/usdt_probes.h"

#include <algorithm>
#include <cassert>
#include <cstdio>
#include <cstring>
#include <new>

#if defined(SLUICE_ENABLE_TEST_HOOKS)
SLUICE_DECLARE_TEST_HOOK(int, sluice_test_should_fail_thread_start, (uint32_t slot_id))
SLUICE_DECLARE_TEST_HOOK(void, sluice_test_on_quiesce_wait_enter, (void))
#endif

namespace sluice {
namespace core {

namespace {

constexpr uint32_t kDefaultFastSlowRatio = 3;
constexpr uint32_t kDefaultAgingSeq = 64;
constexpr size_t   kMaxCachedNodes = 1024;
constexpr size_t   kPrewarmNodesPerWorker = 16;

} // namespace

EngineCore::~EngineCore() noexcept {
    static_assert(std::is_standard_layout<EngineCore>::value,
                  "EngineCore must remain standard-layout for offsetof layout verification");
    static_assert(alignof(EngineCore) >= kCacheLineBytes,
                  "EngineCore must be aligned to kCacheLineBytes");
    static_assert(offsetof(EngineCore, mu_) >= kCacheLineBytes &&
                  (offsetof(EngineCore, mu_) % kCacheLineBytes) == 0u,
                  "EngineCore Zone 1 (mu_) must start on a fresh cache line after Zone 0");
    static_assert(offsetof(EngineCore, atomic_closing_) < offsetof(EngineCore, mu_),
                  "EngineCore atomic_closing_ must reside in Zone 0 before mu_");
    static_assert(offsetof(EngineCore, trace_mask_) < offsetof(EngineCore, mu_) &&
                  offsetof(EngineCore, trace_ring_) < offsetof(EngineCore, mu_) &&
                  offsetof(EngineCore, track_latency_) < offsetof(EngineCore, mu_) &&
                  offsetof(EngineCore, queue_wait_shards_) < offsetof(EngineCore, mu_) &&
                  offsetof(EngineCore, exec_shards_) < offsetof(EngineCore, mu_),
                  "EngineCore trace and latency fields must reside in Zone 0 before mu_");
    static_assert(offsetof(EngineCore, work_cv_) >=
                  offsetof(EngineCore, mu_) + kCacheLineBytes &&
                  (offsetof(EngineCore, work_cv_) % kCacheLineBytes) == 0u,
                  "EngineCore Zone 2 (work_cv_) must be isolated from Zone 1");
    static_assert(offsetof(EngineCore, idle_workers_) >= offsetof(EngineCore, mu_) &&
                  offsetof(EngineCore, pending_wakeups_) < offsetof(EngineCore, work_cv_),
                  "EngineCore wakeup gating counters must reside in Zone 1");
    static_assert(offsetof(EngineCore, active_notifiers_) >= offsetof(EngineCore, work_cv_) &&
                  offsetof(EngineCore, active_notifiers_) < offsetof(EngineCore, stat_active_tasks_),
                  "EngineCore active_notifiers_ must reside in Zone 2");
    static_assert(offsetof(EngineCore, stat_active_tasks_) >=
                  offsetof(EngineCore, work_cv_) + kCacheLineBytes &&
                  (offsetof(EngineCore, stat_active_tasks_) % kCacheLineBytes) == 0u,
                  "EngineCore Zone 3 (stat_*) must be isolated from Zone 2");
    static_assert(offsetof(EngineCore, worker_block_state_) >=
                  offsetof(EngineCore, stat_active_tasks_) + kCacheLineBytes &&
                  (offsetof(EngineCore, worker_block_state_) % kCacheLineBytes) == 0u,
                  "EngineCore Zone 4 (cold governance) must be isolated from Zone 3");
    while (TaskNode* n = free_nodes_.pop()) {
        delete n;
    }
    if (local_pools_ != nullptr) {
        for (uint32_t i = 0u; i < num_threads_; ++i) {
            TaskNode* cur = local_pools_[i].free_head;
            while (cur != nullptr) {
                TaskNode* nxt = cur->next;
                delete cur;
                cur = nxt;
            }
            local_pools_[i].~SlotLocalPool();
        }
        ::operator delete(local_pools_, std::align_val_t(kCacheLineBytes));
        local_pools_ = nullptr;
    }
    if (slots_ != nullptr) {
        for (uint32_t i = num_threads_; i > 0; --i) {
            slots_[i - 1].~WorkerSlot();
        }
        ::operator delete(slots_, std::align_val_t(128));
        slots_ = nullptr;
    }
    delete[] threads_;
    threads_ = nullptr;
    delete[] start_args_;
    start_args_ = nullptr;
    delete[] pin_cpus_;
    pin_cpus_ = nullptr;
    delete trace_ring_;
    trace_ring_ = nullptr;
    if (queue_wait_shards_ != nullptr) {
        for (uint32_t i = num_threads_; i > 0u; --i) {
            queue_wait_shards_[i - 1u].~ExecHistShard();
        }
        ::operator delete(queue_wait_shards_, std::align_val_t(kCacheLineBytes));
        queue_wait_shards_ = nullptr;
    }
    if (exec_shards_ != nullptr) {
        for (uint32_t i = num_threads_; i > 0u; --i) {
            exec_shards_[i - 1u].~ExecHistShard();
        }
        ::operator delete(exec_shards_, std::align_val_t(kCacheLineBytes));
        exec_shards_ = nullptr;
    }
}

struct EngineCore::StartupLatch {
    Mutex    mu;
    CondVar  cv;
    uint32_t ready = 0;
};

slc_err_t EngineCore::create(const slc_engine_options_t& opts, EngineCore** out) noexcept {
    if (out == nullptr) {
        return SLC_ERR_INVALID_ARG;
    }
    *out = nullptr;

    if (opts.pin_cpu_count > 0 && opts.pin_cpu_ids == nullptr) {
        return SLC_ERR_INVALID_ARG;
    }
    for (uint32_t i = 0; i < opts.pin_cpu_count; ++i) {
        if (opts.pin_cpu_ids[i] < 0) {
            return SLC_ERR_INVALID_ARG;
        }
    }

    if (!fork_guard_ensure_registered()) {
        return SLC_ERR_NO_MEM;
    }

    constexpr uint32_t kAllowedFlags =
        SLC_FLAG_LATENCY_HIST | SLC_FLAG_TRACE_OVERWRITE_OLDEST;
    const bool overwrite_oldest = (opts.flags & SLC_FLAG_TRACE_OVERWRITE_OLDEST) != 0u;
    if ((opts.trace_init_mask & ~SLC_TRACE_MASK_ALL) != 0u ||
        !is_valid_trace_ring_capacity(opts.trace_ring_capacity) ||
        (opts.trace_ring_capacity == 0u && (opts.trace_init_mask != 0u || overwrite_oldest)) ||
        (opts.flags & ~kAllowedFlags) != 0u ||
        opts.reserved0 != 0u) {
        return SLC_ERR_INVALID_ARG;
    }

    uint32_t n_threads = opts.compute_threads;
    if (n_threads == 0) {
        CgroupTopologyResult topo = detect_concurrency();
        n_threads = topo.effective_cpus;
    }
    if (n_threads == 0) {
        n_threads = 1;
    }

    auto* eng = new (std::nothrow) EngineCore();
    if (eng == nullptr) {
        return SLC_ERR_NO_MEM;
    }

    eng->create_fork_gen_ = fork_guard_generation();
    if (opts.trace_ring_capacity > 0u) {
        eng->trace_ring_ = TraceRing::create(
            opts.trace_ring_capacity, eng->create_fork_gen_, overwrite_oldest);
        if (eng->trace_ring_ == nullptr) {
            delete eng;
            return SLC_ERR_NO_MEM;
        }
        eng->trace_mask_.store(opts.trace_init_mask, std::memory_order_release);
    }
    eng->num_threads_ = n_threads;
    if ((opts.flags & SLC_FLAG_LATENCY_HIST) != 0u) {
        if constexpr (SIZE_MAX / sizeof(ExecHistShard) < UINT32_MAX) {
            if (static_cast<size_t>(n_threads) > SIZE_MAX / sizeof(ExecHistShard)) {
                delete eng;
                return SLC_ERR_NO_MEM;
            }
        }
        void* raw_qw = ::operator new(sizeof(ExecHistShard) * n_threads,
                                      std::align_val_t(kCacheLineBytes), std::nothrow);
        void* raw_ex = ::operator new(sizeof(ExecHistShard) * n_threads,
                                      std::align_val_t(kCacheLineBytes), std::nothrow);
        if (raw_qw == nullptr || raw_ex == nullptr) {
            if (raw_qw != nullptr) {
                ::operator delete(raw_qw, std::align_val_t(kCacheLineBytes));
            }
            if (raw_ex != nullptr) {
                ::operator delete(raw_ex, std::align_val_t(kCacheLineBytes));
            }
            delete eng;
            return SLC_ERR_NO_MEM;
        }
        eng->queue_wait_shards_ = static_cast<ExecHistShard*>(raw_qw);
        eng->exec_shards_ = static_cast<ExecHistShard*>(raw_ex);
        for (uint32_t i = 0u; i < n_threads; ++i) {
            new (&eng->queue_wait_shards_[i]) ExecHistShard();
            new (&eng->exec_shards_[i]) ExecHistShard();
        }
        eng->track_latency_ = true;
    }
    eng->fast_slow_weight_ratio_ = (opts.fast_slow_weight_ratio == 0)
        ? kDefaultFastSlowRatio
        : opts.fast_slow_weight_ratio;
    eng->aging_threshold_seq_ = (opts.aging_threshold_seq == 0)
        ? kDefaultAgingSeq
        : opts.aging_threshold_seq;

    if (opts.pin_cpu_count > 0) {
        eng->pin_cpus_ = new (std::nothrow) int32_t[opts.pin_cpu_count];
        if (eng->pin_cpus_ == nullptr) {
            delete eng;
            return SLC_ERR_NO_MEM;
        }
        std::memcpy(eng->pin_cpus_, opts.pin_cpu_ids,
                    static_cast<size_t>(opts.pin_cpu_count) * sizeof(int32_t));
        eng->pin_cpu_count_ = opts.pin_cpu_count;
    }

    if constexpr (SIZE_MAX / sizeof(WorkerSlot) < UINT32_MAX) {
        if (static_cast<size_t>(n_threads) > SIZE_MAX / sizeof(WorkerSlot)) {
            delete eng;
            return SLC_ERR_NO_MEM;
        }
    }

    void* raw_slots = ::operator new(sizeof(WorkerSlot) * n_threads,
                                     std::align_val_t(128), std::nothrow);
    if (raw_slots == nullptr) {
        delete eng;
        return SLC_ERR_NO_MEM;
    }
    eng->slots_ = static_cast<WorkerSlot*>(raw_slots);
    for (uint32_t i = 0; i < n_threads; ++i) {
        new (&eng->slots_[i]) WorkerSlot();
    }

    void* raw_local_pools = ::operator new(sizeof(SlotLocalPool) * n_threads,
                                           std::align_val_t(kCacheLineBytes), std::nothrow);
    if (raw_local_pools == nullptr) {
        delete eng;
        return SLC_ERR_NO_MEM;
    }
    eng->local_pools_ = static_cast<SlotLocalPool*>(raw_local_pools);
    for (uint32_t i = 0u; i < n_threads; ++i) {
        new (&eng->local_pools_[i]) SlotLocalPool();
    }

    eng->threads_ = new (std::nothrow) PlatformThread[n_threads];
    eng->start_args_ = new (std::nothrow) WorkerStartArg[n_threads];
    if (eng->threads_ == nullptr || eng->start_args_ == nullptr) {
        delete eng;
        return SLC_ERR_NO_MEM;
    }

    for (uint32_t i = 0; i < n_threads; ++i) {
        slc_err_t rc = eng->slots_[i].init(i, opts.workspace_ops);
        if (eng->is_fork_poisoned()) {
            return SLC_ERR_FORK_POISONED;
        }
        if (rc != SLC_OK) {
            for (uint32_t j = i; j > 0; --j) {
                eng->slots_[j - 1].destroy();
                if (eng->is_fork_poisoned()) {
                    return SLC_ERR_FORK_POISONED;
                }
            }
            delete eng;
            return rc;
        }
    }

    const size_t prewarm_count = std::min<size_t>(
        static_cast<size_t>(n_threads) * kPrewarmNodesPerWorker, kMaxCachedNodes);
    for (size_t i = 0; i < prewarm_count; ++i) {
        auto* n = new (std::nothrow) TaskNode();
        if (n == nullptr) {
            for (uint32_t j = n_threads; j > 0; --j) {
                eng->slots_[j - 1].destroy();
                if (eng->is_fork_poisoned()) {
                    return SLC_ERR_FORK_POISONED;
                }
            }
            delete eng;
            return SLC_ERR_NO_MEM;
        }
        eng->free_nodes_.push(n);
    }

    StartupLatch startup{};
    uint32_t started = 0;
    slc_err_t start_err = SLC_OK;
    for (uint32_t i = 0; i < n_threads; ++i) {
#if defined(SLUICE_ENABLE_TEST_HOOKS)
        if (auto fn = SLUICE_GET_TEST_HOOK(sluice_test_should_fail_thread_start);
            fn != nullptr && fn(i) != 0) {
            start_err = SLC_ERR_THREAD_CREATE;
            break;
        }
#endif
        eng->start_args_[i].engine = eng;
        eng->start_args_[i].slot_id = i;
        eng->start_args_[i].startup = &startup;

        char name_buf[16];
        std::snprintf(name_buf, sizeof(name_buf), "slc-w%u", i);

        ThreadConfig cfg;
        cfg.stack_bytes = opts.worker_stack_bytes;
        cfg.guard_bytes = 65536;
        cfg.cpu_pin_id = (eng->pin_cpu_count_ > 0)
            ? eng->pin_cpus_[i % eng->pin_cpu_count_]
            : -1;
        cfg.name = name_buf;

        start_err = eng->threads_[i].start(&EngineCore::worker_entry, &eng->start_args_[i], cfg);
        if (start_err != SLC_OK) {
            break;
        }
        ++started;
    }

    if (start_err != SLC_OK) {
        {
            LockGuard lk(eng->mu_);
            eng->closing_ = true;
            eng->stop_workers_ = true;
            eng->work_cv_.notify_all();
        }
        for (uint32_t j = 0; j < started; ++j) {
            (void)eng->threads_[j].join();
        }
        for (uint32_t j = n_threads; j > 0; --j) {
            eng->slots_[j - 1].destroy();
            if (eng->is_fork_poisoned()) {
                return SLC_ERR_FORK_POISONED;
            }
        }
        delete eng;
        return start_err;
    }

    {
        LockGuard lk(startup.mu);
        while (startup.ready < n_threads) {
            startup.cv.wait(startup.mu);
        }
    }

    *out = eng;
    return SLC_OK;
}

bool EngineCore::is_fork_poisoned() const noexcept {
    return fork_guard_generation() != create_fork_gen_;
}

bool EngineCore::is_closing() const noexcept {
    return atomic_closing_.load(std::memory_order_seq_cst);
}

bool EngineCore::in_worker_thread() const noexcept {
    const TlsSlotState* tls = try_current_tls_slot();
    return tls != nullptr && tls->engine == static_cast<const void*>(this);
}

bool EngineCore::in_any_worker_thread() noexcept {
    return g_tls_slot.engine != nullptr;
}

slc_err_t EngineCore::register_group(GroupCore* g) noexcept {
    if (is_fork_poisoned()) {
        return SLC_ERR_FORK_POISONED;
    }
    LockGuard lk(registry_mu_);
    if (is_closing()) {
        return SLC_ERR_ENGINE_CLOSING;
    }
    return groups_.add(g) ? SLC_OK : SLC_ERR_NO_MEM;
}

void EngineCore::unregister_group(GroupCore* g) noexcept {
    LockGuard lk(registry_mu_);
    groups_.remove(g);
}

slc_err_t EngineCore::register_gate(ByteGateCore* g) noexcept {
    if (is_fork_poisoned()) {
        return SLC_ERR_FORK_POISONED;
    }
    LockGuard lk(registry_mu_);
    if (is_closing()) {
        return SLC_ERR_ENGINE_CLOSING;
    }
    return gates_.add(g) ? SLC_OK : SLC_ERR_NO_MEM;
}

void EngineCore::unregister_gate(ByteGateCore* g) noexcept {
    LockGuard lk(registry_mu_);
    gates_.remove(g);
}

slc_err_t EngineCore::register_lane(ResourceLaneCore* l) noexcept {
    if (is_fork_poisoned()) {
        return SLC_ERR_FORK_POISONED;
    }
    LockGuard lk(registry_mu_);
    if (is_closing()) {
        return SLC_ERR_ENGINE_CLOSING;
    }
    return lanes_.add(l) ? SLC_OK : SLC_ERR_NO_MEM;
}

void EngineCore::unregister_lane(ResourceLaneCore* l) noexcept {
    LockGuard lk(registry_mu_);
    lanes_.remove(l);
}

slc_err_t EngineCore::register_committer(OrderedCommitterCore* c) noexcept {
    if (is_fork_poisoned()) {
        return SLC_ERR_FORK_POISONED;
    }
    LockGuard lk(registry_mu_);
    if (is_closing()) {
        return SLC_ERR_ENGINE_CLOSING;
    }
    return committers_.add(c) ? SLC_OK : SLC_ERR_NO_MEM;
}

void EngineCore::unregister_committer(OrderedCommitterCore* c) noexcept {
    LockGuard lk(registry_mu_);
    committers_.remove(c);
}

slc_err_t EngineCore::register_timer(TimerCore* t) noexcept {
    if (is_fork_poisoned()) {
        return SLC_ERR_FORK_POISONED;
    }
    LockGuard lk(registry_mu_);
    if (is_closing()) {
        return SLC_ERR_ENGINE_CLOSING;
    }
    return timers_.add(t) ? SLC_OK : SLC_ERR_NO_MEM;
}

void EngineCore::unregister_timer(TimerCore* t) noexcept {
    LockGuard lk(registry_mu_);
    timers_.remove(t);
}

void EngineCore::cancel_all_timer_ops_on_closing(OpState*& batch_head,
                                                 OpState*& batch_tail,
                                                 uint64_t close_cause_id) noexcept {
    LockGuard lk(timer_op_mu_);
    timer_op_closing_ = true;
    while (!timer_op_tree_.empty()) {
        OpState* op = timer_op_tree_.min();
        timer_op_tree_.erase(op);
        op->sync_word.fetch_add(1u, std::memory_order_acq_rel); /* kPhaseQueued -> kPhaseCompleting */
        op->result_code = SLC_ERR_ENGINE_CLOSING;
        if (trace_enabled(SLC_TRACE_MASK_ENGINE | SLC_TRACE_MASK_CANCEL)) {
            emit_primitive_trace(this, SLC_TRACE_MASK_ENGINE | SLC_TRACE_MASK_CANCEL,
                                 SLC_TRACE_EV_CANCELLED, SLC_TRACE_PRIM_TIMER, kEngineObjId, 0u, 0u,
                                 op->trace_ticket_id, close_cause_id, op->trace_id,
                                 SLC_ERR_ENGINE_CLOSING, SLC_WAIT_REASON_NONE, SLC_WAKE_REASON_NONE,
                                 SLC_CANCEL_SRC_ENGINE_CLOSING, 0xFFu, 0u);
        }
        SLUICE_USDT_PROBE3(timer_cancelled, kEngineObjId, op->cq_user_tag,
                           SLC_CANCEL_SRC_ENGINE_CLOSING);
        append_batch_node(batch_head, batch_tail, op);
    }
    timer_heap_.disarm_target(this, TimerTargetKind::UserTimerOp, &timer_op_heap_idx_);
}

slc_err_t EngineCore::timer_arm_op(uint64_t delay_ms_or_abs_ns,
                                   uint32_t arm_mode,
                                   const slc_op_attrs_t* attrs_or_null,
                                   slc_op_storage_t* storage,
                                   slc_timer_fire_fn_t cb_or_null,
                                   void* cb_or_cq_ctx,
                                   slc_op_t* out_op) noexcept {
    if (out_op != nullptr) {
        *out_op = nullptr;
    }
    if (is_fork_poisoned()) {
        return SLC_ERR_FORK_POISONED;
    }
    if ((tls_thread_context_flags() & SLC_THREAD_CTX_IN_WAKE_FN) != 0u) {
        return SLC_ERR_WOULD_DEADLOCK;
    }
    if (storage == nullptr ||
        (reinterpret_cast<uintptr_t>(storage) % alignof(OpState)) != 0u ||
        (arm_mode != SLC_TIMER_ARM_RELATIVE_MS && arm_mode != SLC_TIMER_ARM_ABSOLUTE_NS)) {
        return SLC_ERR_INVALID_ARG;
    }

    slc_op_attrs_t local_attrs{};
    local_attrs.struct_size = static_cast<uint32_t>(sizeof(local_attrs));
    local_attrs.abi_version = SLC_ABI_VERSION_1_6;
    local_attrs.priority_key = SLC_LANE_PRIO_DEFAULT;
    if (attrs_or_null != nullptr) {
        if (!copy_versioned_input_struct(attrs_or_null, local_attrs, kOpAttrsBoundaries)) {
            return SLC_ERR_ABI_MISMATCH;
        }
    }

    auto* cq = reinterpret_cast<CompletionQueueCore*>(local_attrs.cq_or_null);
    const bool has_cb = (cb_or_null != nullptr);
    const bool has_cq = (cq != nullptr);
    if (has_cb == has_cq) {
        /* cb_or_null and attrs->cq_or_null are mutually exclusive, and one must be supplied. */
        return SLC_ERR_INVALID_ARG;
    }
    if (is_closing()) {
        return SLC_ERR_ENGINE_CLOSING;
    }
    if (cq != nullptr) {
        if (cq->is_fork_poisoned()) {
            return SLC_ERR_FORK_POISONED;
        }
        if (!cq->try_add_binding()) {
            return SLC_ERR_ENGINE_CLOSING;
        }
    }

    bool need_slot = false;
    {
        LockGuard lk(timer_op_mu_);
        if (timer_op_closing_) {
            if (cq != nullptr) {
                cq->release_binding();
            }
            return SLC_ERR_ENGINE_CLOSING;
        }
        need_slot = !timer_op_slot_reserved_;
    }
    if (need_slot) {
        const slc_err_t rc = timer_heap_.reserve_slot();
        if (rc != SLC_OK) {
            if (cq != nullptr) {
                cq->release_binding();
            }
            return rc;
        }
        bool release_extra = false;
        bool closing_now = false;
        {
            LockGuard lk(timer_op_mu_);
            if (timer_op_closing_) {
                release_extra = true;
                closing_now = true;
            } else if (!timer_op_slot_reserved_) {
                timer_op_slot_reserved_ = true;
            } else {
                release_extra = true;
            }
        }
        if (release_extra) {
            timer_heap_.release_slot();
        }
        if (closing_now) {
            if (cq != nullptr) {
                cq->release_binding();
            }
            return SLC_ERR_ENGINE_CLOSING;
        }
    }

    uint64_t deadline_ns = delay_ms_or_abs_ns;
    if (arm_mode == SLC_TIMER_ARM_RELATIVE_MS) {
        const uint64_t now_ns = timer_now_ns();
        const uint64_t delta_ns = ms_to_ns_sat(delay_ms_or_abs_ns);
        deadline_ns = saturating_add_u64(now_ns, delta_ns);
    }

    {
        LockGuard lk(timer_op_mu_);
        if (timer_op_closing_ || !timer_op_slot_reserved_) {
            if (cq != nullptr) {
                cq->release_binding();
            }
            return SLC_ERR_ENGINE_CLOSING;
        }
        uint64_t cur_timer = pending_timer_state_.load(std::memory_order_acquire);
        for (;;) {
            if ((cur_timer & kTimerClosingBit) != 0u) {
                if (cq != nullptr) {
                    cq->release_binding();
                }
                return SLC_ERR_ENGINE_CLOSING;
            }
            if (pending_timer_state_.compare_exchange_weak(
                    cur_timer, cur_timer + 1u,
                    std::memory_order_seq_cst, std::memory_order_acquire)) {
                break;
            }
        }

        auto* op = ::new (static_cast<void*>(storage)) OpState();
        op->owner = this;
        op->owner_kind = OpOwnerKind::UserTimer;
        op->payload.timer.cb = cb_or_null;
        op->payload.timer.deadline_ns = deadline_ns;
        op->cb_ctx = cb_or_cq_ctx;
        op->cq = cq;
        op->cq_user_tag = local_attrs.user_tag;
        op->trace_id = local_attrs.trace_id;
        if (cq != nullptr) {
            op->op_flags |= OpState::kFlagHasCq;
        }
        if (trace_enabled(SLC_TRACE_MASK_ENGINE)) {
            const uint64_t tid = trace_next_ticket_id();
            op->trace_ticket_id = tid;
            emit_primitive_trace(this, SLC_TRACE_MASK_ENGINE, SLC_TRACE_EV_WAITING,
                                 SLC_TRACE_PRIM_TIMER, kEngineObjId, 0u, 0u,
                                 tid, 0u, local_attrs.trace_id,
                                 SLC_PENDING, SLC_WAIT_REASON_NONE, SLC_WAKE_REASON_NONE,
                                 SLC_CANCEL_SRC_NONE, 0xFFu, 0u);
        } else {
            op->trace_ticket_id = 0u;
        }
        SLUICE_USDT_PROBE3(timer_armed, kEngineObjId, deadline_ns, local_attrs.user_tag);
        op->sync_word.store(OpState::kPhaseQueued, std::memory_order_release);
        if (out_op != nullptr) {
            *out_op = reinterpret_cast<slc_op_t>(op);
        }
        OpState* const prev_min = timer_op_tree_.min();
        const uint64_t prev_min_dl =
            (prev_min != nullptr) ? prev_min->payload.timer.deadline_ns : 0u;
        timer_op_tree_.insert(op);
        OpState* const new_min = timer_op_tree_.min();
        if (prev_min == nullptr ||
            (new_min != prev_min && new_min->payload.timer.deadline_ns < prev_min_dl)) {
            timer_heap_.upsert_target_ns_nonblocking(
                this, TimerTargetKind::UserTimerOp,
                new_min->payload.timer.deadline_ns, 0u, &timer_op_heap_idx_);
        }
    }

    return SLC_PENDING;
}

bool EngineCore::cancel_timer_op_from_api(OpState* op) noexcept {
    if (is_fork_poisoned()) {
        op->sync_word.fetch_sub(OpState::kCancelStep, std::memory_order_acq_rel);
        return false;
    }

    bool cancelled = false;
    {
        LockGuard lk(timer_op_mu_);
        if ((op->sync_word.load(std::memory_order_acquire) & OpState::kPhaseMask) ==
            OpState::kPhaseQueued) {
            op->sync_word.fetch_add(1u, std::memory_order_acq_rel); /* kPhaseQueued -> kPhaseCompleting */
            op->result_code = SLC_ERR_CANCELLED;
            const uint64_t cause_id = emit_primitive_cancel_trigger(
                this, SLC_TRACE_PRIM_TIMER, kEngineObjId, 0u, 0u,
                op->trace_ticket_id, op->trace_id,
                SLC_ERR_CANCELLED, SLC_CANCEL_SRC_OP_CANCEL_API);
            if (trace_enabled(SLC_TRACE_MASK_ENGINE | SLC_TRACE_MASK_CANCEL)) {
                emit_primitive_trace(this, SLC_TRACE_MASK_ENGINE | SLC_TRACE_MASK_CANCEL,
                                     SLC_TRACE_EV_CANCELLED, SLC_TRACE_PRIM_TIMER, kEngineObjId, 0u, 0u,
                                     op->trace_ticket_id, cause_id, op->trace_id,
                                     SLC_ERR_CANCELLED, SLC_WAIT_REASON_NONE, SLC_WAKE_REASON_NONE,
                                     SLC_CANCEL_SRC_OP_CANCEL_API, 0xFFu, 0u);
            }
            SLUICE_USDT_PROBE3(timer_cancelled, kEngineObjId, op->cq_user_tag,
                               SLC_CANCEL_SRC_OP_CANCEL_API);
            const bool was_min = (timer_op_tree_.min() == op);
            const uint64_t old_min_dl = op->payload.timer.deadline_ns;
            timer_op_tree_.erase(op);
            if (timer_op_tree_.empty()) {
                timer_heap_.disarm_target(this, TimerTargetKind::UserTimerOp, &timer_op_heap_idx_);
            } else if (was_min) {
                const uint64_t new_min_dl = timer_op_tree_.min()->payload.timer.deadline_ns;
                if (new_min_dl != old_min_dl) {
                    timer_heap_.upsert_target_ns_nonblocking(
                        this, TimerTargetKind::UserTimerOp,
                        new_min_dl, 0u, &timer_op_heap_idx_);
                }
            }
            cancelled = true;
        }
    }

    op->sync_word.fetch_sub(OpState::kCancelStep, std::memory_order_acq_rel);

    if (cancelled) {
        if (!dispatch_op_batch(op, op)) {
            return false;
        }
    }
    return cancelled;
}

void EngineCore::on_timer_op_deadline(OpState*& batch_head, OpState*& batch_tail) noexcept {
    LockGuard lk(timer_op_mu_);
    const uint64_t now_ns = timer_now_ns();
    while (!timer_op_tree_.empty() &&
           timer_op_tree_.min()->payload.timer.deadline_ns <= now_ns) {
        OpState* op = timer_op_tree_.min();
        timer_op_tree_.erase(op);
        op->sync_word.fetch_add(1u, std::memory_order_acq_rel); /* kPhaseQueued -> kPhaseCompleting */
        op->result_code = SLC_OK;
        if (trace_enabled(SLC_TRACE_MASK_ENGINE)) {
            emit_primitive_trace(this, SLC_TRACE_MASK_ENGINE, SLC_TRACE_EV_WOKEN,
                                 SLC_TRACE_PRIM_TIMER, kEngineObjId, 0u, 0u,
                                 op->trace_ticket_id, 0u, op->trace_id,
                                 SLC_OK, SLC_WAIT_REASON_NONE, SLC_WAKE_REASON_NONE,
                                 SLC_CANCEL_SRC_NONE, 0xFFu, 0u);
        }
        SLUICE_USDT_PROBE3(timer_fired, kEngineObjId, op->cq_user_tag, SLC_OK);
        append_batch_node(batch_head, batch_tail, op);
    }
    if (!timer_op_tree_.empty()) {
        timer_heap_.upsert_target_ns_nonblocking(
            this, TimerTargetKind::UserTimerOp,
            timer_op_tree_.min()->payload.timer.deadline_ns, 0u, &timer_op_heap_idx_);
    }
}

void EngineCore::on_timer_op_retired() noexcept {
    uint64_t cur = pending_timer_state_.load(std::memory_order_acquire);
    for (;;) {
        assert((cur & kTimerCountMask) > 0u);
        if ((cur & kTimerClosingBit) != 0u && (cur & kTimerCountMask) == 1u) {
            LockGuard lk(mu_);
            const uint64_t prev = pending_timer_state_.fetch_sub(1u, std::memory_order_seq_cst);
            assert((prev & kTimerCountMask) > 0u);
            if ((prev & kTimerCountMask) == 1u &&
                stat_active_tasks_.load(std::memory_order_seq_cst) == 0u &&
                (tracked_state_.load(std::memory_order_seq_cst) & kTrackCountMask) == 0u &&
                closing_) {
                quiesce_cv_.notify_all();
            }
            return;
        }
        if (pending_timer_state_.compare_exchange_weak(
                cur, cur - 1u, std::memory_order_seq_cst, std::memory_order_acquire)) {
            return;
        }
    }
}

bool EngineCore::broadcast_closing_to_children() noexcept {
    /* Phase 1: Prevent timer re-arming and drop all pending entries before notifying children */
    timer_heap_.begin_closing();

    BroadcastOwner self_owner;
    self_owner.tid = platform_current_thread_id();
    uint64_t close_cause_id = 0u;
    if (trace_enabled(SLC_TRACE_MASK_CANCEL)) {
        close_cause_id = trace_next_cause_id();
        slc_trace_event_t ev{};
        ev.ts_ns = monotonic_now_ns();
        ev.cause_id = close_cause_id;
        ev.obj_id = kEngineObjId;
        ev.status_code = SLC_ERR_ENGINE_CLOSING;
        ev.kind = SLC_TRACE_EV_CANCEL_TRIGGER;
        ev.primitive = SLC_TRACE_PRIM_ENGINE;
        ev.cancel_source = SLC_CANCEL_SRC_ENGINE_CLOSING;
        ev.lane_cls = 0xFFu;
        ev.prio = 0xFFu;
        trace_emit(ev);
    }
    OpState* batch_head = nullptr;
    OpState* batch_tail = nullptr;
    TimerCore* claimed_timers_head = nullptr;
    TimerCore* claimed_timers_tail = nullptr;
    OrderedCommitterCore* claimed_head = nullptr;
    OrderedCommitterCore* claimed_tail = nullptr;
    {
        LockGuard lk(registry_mu_);
        for (BroadcastOwner* cur = active_broadcasters_; cur != nullptr; cur = cur->next) {
            if (platform_thread_id_equal(cur->tid, self_owner.tid)) {
                /* Re-entrant request_close() from inside Step 1/2 callback on this same thread:
                 * our outer frame already holds responsibility for completing Steps 1-3. */
                return true;
            }
        }
        self_owner.next = active_broadcasters_;
        active_broadcasters_ = &self_owner;

        /* Close Gates and Lanes BEFORE Groups so Gate/Lane closing_ is set and queued ops are
         * cancelled with ENGINE_CLOSING before any Group cancel scan runs (prevents MAJOR-12). */
        for (size_t i = 0u; i < gates_.count; ++i) {
            gates_.items[i]->on_engine_closing(batch_head, batch_tail, close_cause_id);
        }
        for (size_t i = 0u; i < lanes_.count; ++i) {
            lanes_.items[i]->on_engine_closing(batch_head, batch_tail, close_cause_id);
        }
        for (size_t i = 0u; i < timers_.count; ++i) {
            timers_.items[i]->on_engine_closing(claimed_timers_head, claimed_timers_tail, close_cause_id);
        }
        cancel_all_timer_ops_on_closing(batch_head, batch_tail, close_cause_id);
        for (size_t i = 0u; i < groups_.count; ++i) {
            groups_.items[i]->on_engine_closing(batch_head, batch_tail, close_cause_id);
        }
        for (size_t i = 0u; i < committers_.count; ++i) {
            OrderedCommitterCore* c = committers_.items[i];
            if (c->try_claim_closing_cleanup(close_cause_id)) {
                c->closing_next_ = nullptr;
                if (claimed_tail != nullptr) {
                    claimed_tail->closing_next_ = c;
                } else {
                    claimed_head = c;
                }
                claimed_tail = c;
            }
        }
    }

    CqNode* cq_batch_head = nullptr;
    CqNode* cq_batch_tail = nullptr;
    {
        /* Universal Non-Blocking Callback Law: mark broadcast_closing_to_children() dispatch
         * so no Step 1/Step 2 callback can block on another Engine/Committer/Group/Gate/Lane/Timer. */
        TlsCallbackScope cb_scope;

        /* Step 1: Dispatch all cancelled ops so Group undelivered_group_ops_ reaches 0 */
        if (batch_head != nullptr) {
            if (!dispatch_op_batch(batch_head, batch_tail) || is_fork_poisoned()) {
                return false;
            }
        }

        /* Step 1b: Dispatch claimed UserTimer closing notifications outside registry_mu_ */
        TimerCore* cur_t = claimed_timers_head;
        while (cur_t != nullptr) {
            TimerCore* next_t = cur_t->closing_next_;
            cur_t->closing_next_ = nullptr;
            if (!cur_t->finish_claimed_closing_dispatch(cq_batch_head, cq_batch_tail)) {
                return false;
            }
            cur_t = next_t;
        }

        /* Step 2: Destroy claimed Committer artifacts outside registry_mu_ and collect CQ notifications */
        OrderedCommitterCore* cur_c = claimed_head;
        while (cur_c != nullptr) {
            OrderedCommitterCore* next_c = cur_c->closing_next_;
            cur_c->closing_next_ = nullptr;
            if (!cur_c->finish_claimed_closing_cleanup(cq_batch_head, cq_batch_tail)) {
                return false;
            }
            cur_c = next_c;
        }
    }

    /* Step 3: Post collected COMMITTER_DONE CQ notifications */
    CqNode* cur_n = cq_batch_head;
    while (cur_n != nullptr) {
        CqNode* next_n = reinterpret_cast<CqNode*>(cur_n->link.next.load(std::memory_order_relaxed));
        auto* cq = static_cast<CompletionQueueCore*>(cur_n->aux_ptr);
        cur_n->link.next.store(nullptr, std::memory_order_relaxed);
        cur_n->aux_ptr = nullptr;
        if (!cq->enqueue_link(&cur_n->link)) {
            return false;
        }
        if (is_fork_poisoned()) {
            return false;
        }
        cur_n = next_n;
    }

    /* Unlink self_owner. request_close() is a pure non-blocking shutdown signal with respect
     * to in-flight timer callbacks: EngineCore::destroy() -> timer_heap_.shutdown() serves as
     * the sole synchronous barrier joining the timer thread before Engine teardown. */
    {
        LockGuard lk(registry_mu_);
        BroadcastOwner** pp = &active_broadcasters_;
        while (*pp != nullptr) {
            if (*pp == &self_owner) {
                *pp = self_owner.next;
                break;
            }
            pp = &(*pp)->next;
        }
    }
    return true;
}

slc_err_t EngineCore::request_close() noexcept {
    if (is_fork_poisoned()) {
        return SLC_ERR_FORK_POISONED;
    }
    atomic_closing_.store(true, std::memory_order_seq_cst);
    {
        LockGuard lk(mu_);
        closing_ = true;
        tracked_state_.fetch_or(kTrackClosingBit, std::memory_order_seq_cst);
        pending_timer_state_.fetch_or(kTimerClosingBit, std::memory_order_seq_cst);
        quiesce_cv_.notify_all();
    }
#if defined(SLUICE_ENABLE_TEST_HOOKS)
    if (auto fn = SLUICE_GET_TEST_HOOK(sluice_test_on_engine_close_before_broadcast);
        fn != nullptr) {
        fn();
    }
#endif
    if (!broadcast_closing_to_children()) {
        return SLC_ERR_FORK_POISONED;
    }
    return SLC_OK;
}

slc_err_t EngineCore::destroy(uint64_t quiesce_timeout_ms) noexcept {
    if (is_fork_poisoned()) {
        return SLC_ERR_FORK_POISONED;
    }
    if (in_worker_thread() || timer_heap_.is_timer_thread()) {
        return SLC_ERR_SELF_DESTROY;
    }
    if (in_any_worker_thread() || tls_in_any_sluice_callback()) {
        return SLC_ERR_WOULD_DEADLOCK;
    }
    if (live_children_.load(std::memory_order_seq_cst) > 0) {
        return SLC_ERR_BUSY;
    }

    atomic_closing_.store(true, std::memory_order_seq_cst);
    if (!broadcast_closing_to_children()) {
        return SLC_ERR_FORK_POISONED;
    }

    {
        LockGuard lk(mu_);
        closing_ = true;
        tracked_state_.fetch_or(kTrackClosingBit, std::memory_order_seq_cst);
        pending_timer_state_.fetch_or(kTimerClosingBit, std::memory_order_seq_cst);

        auto has_phase1_inflight = [&]() noexcept -> bool {
            return stat_active_tasks_.load(std::memory_order_seq_cst) > 0u ||
                   (tracked_state_.load(std::memory_order_seq_cst) & kTrackCountMask) > 0u ||
                   (pending_timer_state_.load(std::memory_order_seq_cst) & kTimerCountMask) > 0u;
        };

        if (has_phase1_inflight()) {
            if (quiesce_timeout_ms == 0) {
                return SLC_ERR_BUSY;
            }
            const uint64_t now0 = monotonic_now_ms();
            const uint64_t deadline = saturating_add_ms(now0, quiesce_timeout_ms);
            while (has_phase1_inflight()) {
                const uint64_t now = monotonic_now_ms();
                if (now >= deadline) {
                    return SLC_ERR_BUSY;
                }
#if defined(SLUICE_ENABLE_TEST_HOOKS)
                if (auto fn = SLUICE_GET_TEST_HOOK(sluice_test_on_quiesce_wait_enter);
                    fn != nullptr) {
                    fn();
                }
#endif
                (void)quiesce_cv_.wait_until_ms(mu_, to_raw_wait_deadline_ms(now, deadline));
            }
        }

        if (live_children_.load(std::memory_order_seq_cst) > 0) {
            return SLC_ERR_BUSY;
        }

        stop_workers_ = true;
        tracked_state_.fetch_or(kTrackStopBit, std::memory_order_seq_cst);
        work_cv_.notify_all();

        /* Phase 2 destruction fence: stop_workers_ == true guarantees no future post /
         * post_armed_node will increment active_notifiers_. Wait until all in-flight off-lock
         * work_cv_.notify_one() callers have completed and released their notifier count. */
        if ((active_notifiers_.load(std::memory_order_acquire) & ~kNotifierWait) != 0u) {
            active_notifiers_.fetch_or(kNotifierWait, std::memory_order_acq_rel);
            while ((active_notifiers_.load(std::memory_order_acquire) & ~kNotifierWait) != 0u) {
                quiesce_cv_.wait(mu_);
            }
        }
    }

    const bool timer_joined = timer_heap_.shutdown();
    {
        LockGuard lk(timer_op_mu_);
        if (timer_op_slot_reserved_) {
            timer_heap_.release_slot();
            timer_op_slot_reserved_ = false;
        }
    }

    bool all_joined = true;
    for (uint32_t i = 0; i < num_threads_; ++i) {
        if (!threads_[i].join()) {
            all_joined = false;
        }
    }
    if (!timer_joined || !all_joined) {
        return SLC_ERR_INTERNAL;
    }
    for (uint32_t i = num_threads_; i > 0; --i) {
        slots_[i - 1].destroy();
        if (is_fork_poisoned()) {
            return SLC_ERR_FORK_POISONED;
        }
    }

    delete this;
    return SLC_OK;
}

slc_err_t EngineCore::track_op_begin() noexcept {
    if (is_fork_poisoned()) {
        return SLC_ERR_FORK_POISONED;
    }
    uint64_t cur = tracked_state_.load(std::memory_order_acquire);
    for (;;) {
        if ((cur & (kTrackClosingBit | kTrackStopBit)) != 0u) {
            return SLC_ERR_ENGINE_CLOSING;
        }
        if (tracked_state_.compare_exchange_weak(
                cur, cur + 1u, std::memory_order_seq_cst, std::memory_order_acquire)) {
            return SLC_OK;
        }
    }
}

slc_err_t EngineCore::track_op_clone() noexcept {
    if (is_fork_poisoned()) {
        return SLC_ERR_FORK_POISONED;
    }
    uint64_t cur = tracked_state_.load(std::memory_order_acquire);
    for (;;) {
        const uint64_t count = cur & kTrackCountMask;
        if ((cur & kTrackStopBit) != 0u ||
            ((cur & kTrackClosingBit) != 0u && count == 0u)) {
            return SLC_ERR_ENGINE_CLOSING;
        }
        if (count == 0u) {
            return SLC_ERR_INVALID_ARG;
        }
        if (tracked_state_.compare_exchange_weak(
                cur, cur + 1u, std::memory_order_seq_cst, std::memory_order_acquire)) {
            return SLC_OK;
        }
    }
}

slc_err_t EngineCore::track_op_end() noexcept {
    if (is_fork_poisoned()) {
        return SLC_ERR_FORK_POISONED;
    }
    uint64_t cur = tracked_state_.load(std::memory_order_acquire);
    for (;;) {
        const uint64_t count = cur & kTrackCountMask;
        if (count == 0u) {
            return SLC_ERR_INVALID_ARG;
        }
        if (count == 1u && (cur & kTrackClosingBit) != 0u) {
            /*
             * Closing + last tracked op: acquire mu_ BEFORE decrementing 1 -> 0 so
             * EngineCore::destroy() cannot observe count == 0, exit Phase 1 Quiesce,
             * and `delete this` before we lock mu_ (prevents Heap-UAF).
             */
            LockGuard lk(mu_);
            uint64_t locked_cur = tracked_state_.load(std::memory_order_acquire);
            for (;;) {
                const uint64_t locked_count = locked_cur & kTrackCountMask;
                if (locked_count == 0u) {
                    return SLC_ERR_INVALID_ARG;
                }
                if (tracked_state_.compare_exchange_weak(
                        locked_cur, locked_cur - 1u,
                        std::memory_order_seq_cst, std::memory_order_acquire)) {
                    if (locked_count == 1u &&
                        stat_active_tasks_.load(std::memory_order_seq_cst) == 0u &&
                        (pending_timer_state_.load(std::memory_order_seq_cst) & kTimerCountMask) == 0u &&
                        closing_) {
                        quiesce_cv_.notify_all();
                    }
                    return SLC_OK;
                }
            }
        }
        if (tracked_state_.compare_exchange_weak(
                cur, cur - 1u, std::memory_order_seq_cst, std::memory_order_acquire)) {
            return SLC_OK;
        }
    }
}

void EngineCore::enqueue_task_no_wake_locked(TaskNode* node,
                                             slc_priority_t prio,
                                             slc_lane_class_t lane_cls) noexcept {
    node->enqueue_seq = ++enqueue_seq_;
    if (SLUICE_UNLIKELY(track_latency_)) {
        node->enqueue_ts_ns = monotonic_now_ns();
    }
    if (trace_enabled(SLC_TRACE_MASK_ENGINE)) {
        const uint64_t tid = trace_next_ticket_id();
        node->trace_ticket_id = tid;
        slc_trace_event_t ev{};
        ev.ts_ns = monotonic_now_ns();
        ev.ticket_id = tid;
        ev.obj_id = kEngineObjId;
        ev.group_id = (node->group != nullptr) ? node->group->obj_id() : 0u;
        ev.ordinal = (node->group != nullptr) ? node->ordinal : 0u;
        ev.status_code = SLC_OK;
        ev.kind = SLC_TRACE_EV_ENQUEUED;
        ev.primitive = SLC_TRACE_PRIM_ENGINE;
        ev.wait_reason = SLC_WAIT_REASON_ENGINE_QUEUE;
        ev.lane_cls = lane_cls;
        ev.prio = prio;
        trace_emit(ev);
    } else {
        node->trace_ticket_id = 0u;
    }
    stat_active_tasks_.fetch_add(1u, std::memory_order_relaxed);
    if (prio == SLC_PRIO_P0_EGRESS) {
        q_p0_.push(node);
        stat_queued_p0_.store(q_p0_.count, std::memory_order_seq_cst);
    } else if (prio == SLC_PRIO_P1_COMPUTE) {
        if (lane_cls == SLC_LANE_FAST) {
            q_p1_fast_.push(node);
            stat_queued_p1_fast_.store(q_p1_fast_.count, std::memory_order_relaxed);
        } else {
            q_p1_slow_.push(node);
            stat_queued_p1_slow_.store(q_p1_slow_.count, std::memory_order_relaxed);
        }
    } else {
        if (lane_cls == SLC_LANE_FAST) {
            q_p2_fast_.push(node);
            stat_queued_p2_fast_.store(q_p2_fast_.count, std::memory_order_relaxed);
        } else {
            q_p2_slow_.push(node);
            stat_queued_p2_slow_.store(q_p2_slow_.count, std::memory_order_relaxed);
        }
    }
}

bool EngineCore::enqueue_task_locked(TaskNode* node,
                                     slc_priority_t prio,
                                     slc_lane_class_t lane_cls) noexcept {
    enqueue_task_no_wake_locked(node, prio, lane_cls);
    if (idle_workers_ > pending_wakeups_) {
        ++pending_wakeups_;
        active_notifiers_.fetch_add(1u, std::memory_order_relaxed);
        return true;
    }
    return false;
}

void EngineCore::finish_notify_offlock() noexcept {
    finish_notify_batch_offlock(1u, false);
}

void EngineCore::finish_notify_batch_offlock(uint32_t to_wake, bool notify_all_hint) noexcept {
    if (to_wake == 0u) {
        return;
    }
    if (notify_all_hint) {
        work_cv_.notify_all();
    } else {
        for (uint32_t w = 0u; w < to_wake; ++w) {
            work_cv_.notify_one();
        }
    }
    uint32_t c = active_notifiers_.load(std::memory_order_relaxed);
    for (;;) {
        if ((c & kNotifierWait) != 0u) {
            LockGuard lk(mu_);
            if ((active_notifiers_.fetch_sub(to_wake, std::memory_order_acq_rel) & ~kNotifierWait) == to_wake) {
                quiesce_cv_.notify_all();
            }
            break;
        }
        if (active_notifiers_.compare_exchange_weak(
                c, c - to_wake, std::memory_order_acq_rel, std::memory_order_acquire)) {
            break;
        }
    }
}

slc_err_t EngineCore::post(slc_priority_t prio, slc_lane_class_t lane_cls,
                           slc_work_fn_t fn, void* task_ctx,
                           void (*destroy_ctx)(void*),
                           GroupCore* group, uint32_t ordinal,
                           bool pass_raw_slot_ws,
                           bool allow_during_drain,
                           ByteGateCore* release_gate,
                           slc_lease_token_t release_lease) noexcept {
    if (fn == nullptr) {
        return SLC_ERR_INVALID_ARG;
    }
    if (prio > SLC_PRIO_P2_INGRESS || lane_cls > SLC_LANE_SLOW) {
        return SLC_ERR_INVALID_ARG;
    }
    if (is_fork_poisoned()) {
        return SLC_ERR_FORK_POISONED;
    }

    /* Lifetime contract (sluice_c.h):
     * 1) Regular callers (allow_during_drain == false) must not race with slc_engine_destroy().
     * 2) Completion-drain callers (allow_during_drain == true) may run concurrently with destroy()
     *    Phase 1 Quiesce ONLY while holding tracked_ops_ > 0 (TrackedOpGuard), which keeps
     *    destroy() blocked in Phase 1 Quiesce across any off-lock TaskNode allocation window.
     *    Once enqueued and mu_ is unlocked, any off-lock work_cv_.notify_one() is fenced by
     *    active_notifiers_ against Phase 2 teardown. */
    TaskNode* node = nullptr;
    bool need_notify = false;
    SlotLocalPool* caller_local_pool = nullptr;
    if (const TlsSlotState* tls = try_current_tls_slot();
        tls != nullptr && tls->engine == static_cast<const void*>(this) &&
        tls->slot_id < num_threads_ && local_pools_ != nullptr) {
        SlotLocalPool& lp = local_pools_[tls->slot_id];
        if (lp.free_head != nullptr) {
            node = lp.free_head;
            lp.free_head = node->next;
            --lp.free_count;
            caller_local_pool = &lp;
            node->next = nullptr;
            node->prio = prio;
            node->lane_cls = lane_cls;
            node->pass_raw_slot_ws = pass_raw_slot_ws;
            node->is_intrusive = false;
            node->fn = fn;
            node->task_ctx = task_ctx;
            node->destroy_ctx = destroy_ctx;
            node->group = group;
            node->ordinal = ordinal;
            node->release_gate = release_gate;
            node->release_lease = release_lease;
        }
    }

    if (node != nullptr) {
        bool rejected = false;
        {
            LockGuard lk(mu_);
            if (stop_workers_ ||
                (closing_ &&
                 (!allow_during_drain ||
                  (tracked_state_.load(std::memory_order_acquire) & kTrackCountMask) == 0u))) {
                rejected = true;
            } else {
                need_notify = enqueue_task_locked(node, prio, lane_cls);
            }
        }
        if (rejected) {
            node->fn = nullptr;
            node->task_ctx = nullptr;
            node->destroy_ctx = nullptr;
            node->group = nullptr;
            node->release_gate = nullptr;
            node->release_lease = 0u;
            node->next = caller_local_pool->free_head;
            caller_local_pool->free_head = node;
            ++caller_local_pool->free_count;
            return SLC_ERR_ENGINE_CLOSING;
        }
        if (need_notify) {
            finish_notify_offlock();
        }
        return SLC_OK;
    }

    {
        LockGuard lk(mu_);
        if (stop_workers_ ||
            (closing_ &&
             (!allow_during_drain ||
              (tracked_state_.load(std::memory_order_acquire) & kTrackCountMask) == 0u))) {
            return SLC_ERR_ENGINE_CLOSING;
        }
        node = free_nodes_.pop();
        if (node != nullptr) {
            /* Cache-hit single-lock fast path */
            node->next = nullptr;
            node->prio = prio;
            node->lane_cls = lane_cls;
            node->pass_raw_slot_ws = pass_raw_slot_ws;
            node->is_intrusive = false;
            node->fn = fn;
            node->task_ctx = task_ctx;
            node->destroy_ctx = destroy_ctx;
            node->group = group;
            node->ordinal = ordinal;
            node->release_gate = release_gate;
            node->release_lease = release_lease;
            need_notify = enqueue_task_locked(node, prio, lane_cls);
        } else {
            assert(!closing_ || !allow_during_drain ||
                   (tracked_state_.load(std::memory_order_acquire) & kTrackCountMask) > 0u);
        }
    }

    if (node != nullptr) {
        if (need_notify) {
            finish_notify_offlock();
        }
        return SLC_OK;
    }

    /* Cache-miss slow path: allocate and initialize TaskNode outside mu_ */
    node = new (std::nothrow) TaskNode();
    if (node == nullptr) {
        return SLC_ERR_NO_MEM;
    }

    node->next = nullptr;
    node->prio = prio;
    node->lane_cls = lane_cls;
    node->pass_raw_slot_ws = pass_raw_slot_ws;
    node->is_intrusive = false;
    node->fn = fn;
    node->task_ctx = task_ctx;
    node->destroy_ctx = destroy_ctx;
    node->group = group;
    node->ordinal = ordinal;
    node->release_gate = release_gate;
    node->release_lease = release_lease;

    bool rejected = false;
    TaskNode* reject_to_delete = nullptr;
    {
        LockGuard lk(mu_);
        if (stop_workers_ ||
            (closing_ &&
             (!allow_during_drain ||
              (tracked_state_.load(std::memory_order_acquire) & kTrackCountMask) == 0u))) {
            rejected = true;
            if (free_nodes_.count < kMaxCachedNodes) {
                node->fn = nullptr;
                node->task_ctx = nullptr;
                node->destroy_ctx = nullptr;
                node->group = nullptr;
                node->release_gate = nullptr;
                node->release_lease = 0u;
                free_nodes_.push(node);
            } else {
                reject_to_delete = node;
            }
        } else {
            need_notify = enqueue_task_locked(node, prio, lane_cls);
        }
    }
    if (rejected) {
        delete reject_to_delete;
        return SLC_ERR_ENGINE_CLOSING;
    }
    if (need_notify) {
        finish_notify_offlock();
    }
    return SLC_OK;
}

slc_err_t EngineCore::task_node_init(slc_task_node_t* raw, size_t node_size) noexcept {
    if (raw == nullptr ||
        (reinterpret_cast<uintptr_t>(raw) % alignof(slc_task_node_t)) != 0u ||
        (reinterpret_cast<uintptr_t>(raw->opaque_storage) % alignof(TaskNode)) != 0u) {
        return SLC_ERR_INVALID_ARG;
    }
    if (node_size != sizeof(slc_task_node_t)) {
        return SLC_ERR_ABI_MISMATCH;
    }
    raw->opaque_init_tag = 0u;
    std::memset(raw->opaque_storage, 0, sizeof(raw->opaque_storage));
    auto* n = ::new (static_cast<void*>(raw->opaque_storage)) TaskNode();
    n->is_intrusive = true;
    n->state.store(TaskNode::kStateIdle, std::memory_order_release);
    raw->opaque_init_tag = kTaskNodeInitMagic; /* Read-only immutable after exclusive init */
    return SLC_OK;
}

slc_err_t EngineCore::arm_task_node(slc_task_node_t* raw, TaskNode** out) noexcept {
    if (raw == nullptr || out == nullptr ||
        (reinterpret_cast<uintptr_t>(raw) % alignof(slc_task_node_t)) != 0u ||
        (reinterpret_cast<uintptr_t>(raw->opaque_storage) % alignof(TaskNode)) != 0u) {
        return SLC_ERR_INVALID_ARG;
    }
    /* Check outer read-only init tag BEFORE touching opaque_storage / TaskNode::state.
     * Safely rejects zero-initialized `{0}` nodes without UB on unconstructed std::atomic. */
    if (raw->opaque_init_tag != kTaskNodeInitMagic) {
        return SLC_ERR_INVALID_ARG;
    }
    auto* n = std::launder(reinterpret_cast<TaskNode*>(raw->opaque_storage));
    uint32_t expected = TaskNode::kStateIdle;
    if (!n->state.compare_exchange_strong(
            expected, TaskNode::kStateArmed,
            std::memory_order_acq_rel, std::memory_order_acquire)) {
        return (expected == TaskNode::kStateArmed) ? SLC_ERR_BUSY : SLC_ERR_INVALID_ARG;
    }
    *out = n;
    return SLC_OK;
}

slc_err_t EngineCore::post_armed_node(TaskNode* node, slc_priority_t prio, slc_lane_class_t lane_cls,
                                      slc_work_fn_t fn, void* task_ctx,
                                      void (*destroy_ctx)(void*),
                                      GroupCore* group, uint32_t ordinal,
                                      bool pass_raw_slot_ws,
                                      bool allow_during_drain,
                                      ByteGateCore* release_gate,
                                      slc_lease_token_t release_lease) noexcept {
    node->next = nullptr;
    node->prio = prio;
    node->lane_cls = lane_cls;
    node->pass_raw_slot_ws = pass_raw_slot_ws;
    node->is_intrusive = true;
    node->fn = fn;
    node->task_ctx = task_ctx;
    node->destroy_ctx = destroy_ctx;
    node->group = group;
    node->ordinal = ordinal;
    node->reserved_pad = 0u;
    node->release_gate = release_gate;
    node->release_lease = release_lease;

    bool need_notify = false;
    {
        LockGuard lk(mu_);
        if (stop_workers_ ||
            (closing_ &&
             (!allow_during_drain ||
              (tracked_state_.load(std::memory_order_acquire) & kTrackCountMask) == 0u))) {
            node->fn = nullptr;
            node->task_ctx = nullptr;
            node->destroy_ctx = nullptr;
            node->group = nullptr;
            node->release_gate = nullptr;
            node->release_lease = 0u;
            node->state.store(TaskNode::kStateIdle, std::memory_order_release);
            return SLC_ERR_ENGINE_CLOSING;
        }
        need_notify = enqueue_task_locked(node, prio, lane_cls);
    }
    if (need_notify) {
        finish_notify_offlock();
    }
    return SLC_OK;
}

slc_err_t EngineCore::post_node(slc_task_node_t* raw, slc_priority_t prio, slc_lane_class_t lane_cls,
                                slc_work_fn_t fn, void* task_ctx,
                                void (*destroy_ctx)(void*)) noexcept {
    const bool pass_raw = (prio & SLC_PRIO_FLAG_SCOPED_SLOT) == 0u;
    const bool allow_during_drain = (prio & SLC_PRIO_FLAG_COMPLETION_DRAIN) != 0u;
    const slc_priority_t base_prio = static_cast<slc_priority_t>(
        prio & ~(SLC_PRIO_FLAG_SCOPED_SLOT | SLC_PRIO_FLAG_COMPLETION_DRAIN));
    if (raw == nullptr || fn == nullptr || base_prio > SLC_PRIO_P2_INGRESS || lane_cls > SLC_LANE_SLOW) {
        return SLC_ERR_INVALID_ARG;
    }
    if (is_fork_poisoned()) {
        return SLC_ERR_FORK_POISONED;
    }
    TaskNode* node = nullptr;
    const slc_err_t arm_rc = arm_task_node(raw, &node);
    if (arm_rc != SLC_OK) {
        return arm_rc;
    }
    return post_armed_node(node, base_prio, lane_cls, fn, task_ctx, destroy_ctx,
                           nullptr, 0u, pass_raw, allow_during_drain, nullptr, 0u);
}

slc_err_t EngineCore::post_batch(const slc_engine_batch_item_t* items, size_t count,
                                 size_t* out_submitted) noexcept {
    if (out_submitted != nullptr) {
        *out_submitted = 0u;
    }
    if (count == 0u) {
        return SLC_OK;
    }
    if (items == nullptr) {
        return SLC_ERR_INVALID_ARG;
    }
    if (is_fork_poisoned()) {
        return SLC_ERR_FORK_POISONED;
    }
    if ((tls_thread_context_flags() & SLC_THREAD_CTX_IN_WAKE_FN) != 0u) {
        return SLC_ERR_WOULD_DEADLOCK;
    }

    auto rollback_intrusive = [&](size_t from, size_t to) noexcept {
        for (size_t k = from; k < to; ++k) {
            if (items[k].node_or_null != nullptr) {
                auto* tn = std::launder(
                    reinterpret_cast<TaskNode*>(items[k].node_or_null->opaque_storage));
                tn->state.store(TaskNode::kStateIdle, std::memory_order_release);
            }
        }
    };

    auto populate_node = [](TaskNode* n, const slc_engine_batch_item_t& item,
                            slc_priority_t base_prio, bool pass_raw, bool is_intrusive) noexcept {
        n->next = nullptr;
        n->prio = base_prio;
        n->lane_cls = item.lane_cls;
        n->pass_raw_slot_ws = pass_raw;
        n->is_intrusive = is_intrusive;
        n->fn = item.fn;
        n->task_ctx = item.task_ctx;
        n->destroy_ctx = item.destroy_ctx;
        n->group = nullptr;
        n->ordinal = 0u;
        n->release_gate = nullptr;
        n->release_lease = 0u;
    };

    /* Phase 1: Off-lock full validation & intrusive node arming (zero partial side effects) */
    for (size_t i = 0u; i < count; ++i) {
        const slc_engine_batch_item_t& it = items[i];
        const slc_priority_t base_prio = static_cast<slc_priority_t>(
            it.prio & ~(SLC_PRIO_FLAG_SCOPED_SLOT | SLC_PRIO_FLAG_COMPLETION_DRAIN));
        if (it.fn == nullptr || base_prio > SLC_PRIO_P2_INGRESS || it.lane_cls > SLC_LANE_SLOW) {
            rollback_intrusive(0u, i);
            return SLC_ERR_INVALID_ARG;
        }
        for (size_t r = 0u; r < sizeof(it.reserved); ++r) {
            if (it.reserved[r] != 0u) {
                rollback_intrusive(0u, i);
                return SLC_ERR_INVALID_ARG;
            }
        }
        if (it.node_or_null != nullptr) {
            TaskNode* tn = nullptr;
            const slc_err_t arm_rc = arm_task_node(it.node_or_null, &tn);
            if (arm_rc != SLC_OK) {
                rollback_intrusive(0u, i);
                return arm_rc;
            }
            const bool pass_raw = (it.prio & SLC_PRIO_FLAG_SCOPED_SLOT) == 0u;
            populate_node(tn, it, base_prio, pass_raw, true);
        }
    }

    auto reserve_wakeups_locked = [&](size_t enq, uint32_t& out_to_wake, bool& out_wake_all) noexcept {
        out_to_wake = 0u;
        out_wake_all = false;
        if (enq == 0u || idle_workers_ <= pending_wakeups_) {
            return;
        }
        const uint32_t avail_idle = idle_workers_ - pending_wakeups_;
        const uint32_t cap_enq = (enq > UINT32_MAX) ? UINT32_MAX : static_cast<uint32_t>(enq);
        out_to_wake = (avail_idle < cap_enq) ? avail_idle : cap_enq;
        out_wake_all = (out_to_wake >= idle_workers_ && out_to_wake > 1u);
        pending_wakeups_ += out_to_wake;
        active_notifiers_.fetch_add(out_to_wake, std::memory_order_relaxed);
    };

    /* Phase 2: Single lock acquisition fast path (all-intrusive or cache-hit pooled) */
    size_t idx = 0u;
    size_t submitted = 0u;
    slc_err_t ret_rc = SLC_OK;
    uint32_t to_wake1 = 0u;
    bool wake_all1 = false;
    {
        LockGuard lk(mu_);
        while (idx < count) {
            const slc_engine_batch_item_t& it = items[idx];
            const bool allow_during_drain = (it.prio & SLC_PRIO_FLAG_COMPLETION_DRAIN) != 0u;
            if (stop_workers_ ||
                (closing_ &&
                 (!allow_during_drain ||
                  (tracked_state_.load(std::memory_order_acquire) & kTrackCountMask) == 0u))) {
                ret_rc = SLC_ERR_ENGINE_CLOSING;
                break;
            }
            const slc_priority_t base_prio = static_cast<slc_priority_t>(
                it.prio & ~(SLC_PRIO_FLAG_SCOPED_SLOT | SLC_PRIO_FLAG_COMPLETION_DRAIN));
            if (it.node_or_null != nullptr) {
                auto* tn = std::launder(
                    reinterpret_cast<TaskNode*>(it.node_or_null->opaque_storage));
                enqueue_task_no_wake_locked(tn, base_prio, it.lane_cls);
                ++submitted;
                ++idx;
            } else {
                TaskNode* pn = free_nodes_.pop();
                if (pn == nullptr) {
                    assert(!closing_ || !allow_during_drain ||
                           (tracked_state_.load(std::memory_order_acquire) & kTrackCountMask) > 0u);
                    break;
                }
                const bool pass_raw = (it.prio & SLC_PRIO_FLAG_SCOPED_SLOT) == 0u;
                populate_node(pn, it, base_prio, pass_raw, false);
                enqueue_task_no_wake_locked(pn, base_prio, it.lane_cls);
                ++submitted;
                ++idx;
            }
        }
        reserve_wakeups_locked(submitted, to_wake1, wake_all1);
    }

    if (to_wake1 > 0u) {
        finish_notify_batch_offlock(to_wake1, wake_all1);
    }

    if (ret_rc != SLC_OK || idx == count) {
        if (idx < count) {
            rollback_intrusive(idx, count);
        }
        if (out_submitted != nullptr) {
            *out_submitted = submitted;
        }
        return ret_rc;
    }

    /* Phase 3: Off-lock allocation for remaining pooled items, then single re-lock enqueue */
    size_t pooled_needed = 0u;
    for (size_t k = idx; k < count; ++k) {
        if (items[k].node_or_null == nullptr) {
            ++pooled_needed;
        }
    }
    TaskNode* extra_head = nullptr;
    for (size_t a = 0u; a < pooled_needed; ++a) {
        TaskNode* pn = new (std::nothrow) TaskNode();
        if (pn == nullptr) {
            while (extra_head != nullptr) {
                TaskNode* nxt = extra_head->next;
                delete extra_head;
                extra_head = nxt;
            }
            rollback_intrusive(idx, count);
            if (out_submitted != nullptr) {
                *out_submitted = submitted;
            }
            return SLC_ERR_NO_MEM;
        }
        pn->next = extra_head;
        extra_head = pn;
    }

    size_t enqueued_pass2 = 0u;
    uint32_t to_wake2 = 0u;
    bool wake_all2 = false;
    TaskNode* delete_head = nullptr;
    {
        LockGuard lk(mu_);
        while (idx < count) {
            const slc_engine_batch_item_t& it = items[idx];
            const bool allow_during_drain = (it.prio & SLC_PRIO_FLAG_COMPLETION_DRAIN) != 0u;
            if (stop_workers_ ||
                (closing_ &&
                 (!allow_during_drain ||
                  (tracked_state_.load(std::memory_order_acquire) & kTrackCountMask) == 0u))) {
                ret_rc = SLC_ERR_ENGINE_CLOSING;
                break;
            }
            const slc_priority_t base_prio = static_cast<slc_priority_t>(
                it.prio & ~(SLC_PRIO_FLAG_SCOPED_SLOT | SLC_PRIO_FLAG_COMPLETION_DRAIN));
            if (it.node_or_null != nullptr) {
                auto* tn = std::launder(
                    reinterpret_cast<TaskNode*>(it.node_or_null->opaque_storage));
                enqueue_task_no_wake_locked(tn, base_prio, it.lane_cls);
            } else {
                assert(extra_head != nullptr);
                TaskNode* pn = extra_head;
                extra_head = pn->next;
                const bool pass_raw = (it.prio & SLC_PRIO_FLAG_SCOPED_SLOT) == 0u;
                populate_node(pn, it, base_prio, pass_raw, false);
                enqueue_task_no_wake_locked(pn, base_prio, it.lane_cls);
            }
            ++submitted;
            ++enqueued_pass2;
            ++idx;
        }
        while (extra_head != nullptr) {
            TaskNode* pn = extra_head;
            extra_head = pn->next;
            pn->next = nullptr;
            if (free_nodes_.count < kMaxCachedNodes) {
                pn->fn = nullptr;
                pn->task_ctx = nullptr;
                pn->destroy_ctx = nullptr;
                pn->group = nullptr;
                pn->release_gate = nullptr;
                pn->release_lease = 0u;
                free_nodes_.push(pn);
            } else {
                pn->next = delete_head;
                delete_head = pn;
            }
        }
        reserve_wakeups_locked(enqueued_pass2, to_wake2, wake_all2);
    }

    if (idx < count) {
        rollback_intrusive(idx, count);
    }
    while (delete_head != nullptr) {
        TaskNode* nxt = delete_head->next;
        delete delete_head;
        delete_head = nxt;
    }
    if (to_wake2 > 0u) {
        finish_notify_batch_offlock(to_wake2, wake_all2);
    }
    if (out_submitted != nullptr) {
        *out_submitted = submitted;
    }
    return ret_rc;
}

slc_err_t EngineCore::slot_borrow(uint64_t expected_type_tag,
                                  uint32_t* out_slot_id,
                                  void** out_ws) noexcept {
    if (is_fork_poisoned()) {
        return SLC_ERR_FORK_POISONED;
    }
    const TlsSlotState* tls = try_current_tls_slot();
    if (tls == nullptr || tls->engine != static_cast<const void*>(this) ||
        tls->slot_id >= num_threads_) {
        return SLC_ERR_INVALID_ARG;
    }
    return slots_[tls->slot_id].borrow(expected_type_tag, out_slot_id, out_ws);
}

slc_err_t EngineCore::slot_unborrow() noexcept {
    if (is_fork_poisoned()) {
        return SLC_ERR_FORK_POISONED;
    }
    const TlsSlotState* tls = try_current_tls_slot();
    if (tls == nullptr || tls->engine != static_cast<const void*>(this) ||
        tls->slot_id >= num_threads_) {
        return SLC_ERR_INVALID_ARG;
    }
    return slots_[tls->slot_id].unborrow();
}

TaskNode* EngineCore::pop_fast_slow_locked(IntrusiveTaskQueue& q_fast,
                                           IntrusiveTaskQueue& q_slow,
                                           uint32_t& fast_burst) noexcept {
    if (!q_fast.empty() && !q_slow.empty()) {
        if (fast_burst >= fast_slow_weight_ratio_) {
            fast_burst = 0;
            return q_slow.pop();
        }
        ++fast_burst;
        return q_fast.pop();
    }
    if (!q_fast.empty()) {
        /* q_slow is empty here; reset deficit counter */
        fast_burst = 0;
        return q_fast.pop();
    }
    if (!q_slow.empty()) {
        fast_burst = 0;
        return q_slow.pop();
    }
    return nullptr;
}

TaskNode* EngineCore::pop_next_locked() noexcept {
    if (!q_p0_.empty()) {
        return q_p0_.pop();
    }

    const bool has_p2 = !q_p2_fast_.empty() || !q_p2_slow_.empty();
    const bool has_p1 = !q_p1_fast_.empty() || !q_p1_slow_.empty();

    /* Bounded service-count aging: promote at most 1 oldest P2 after aging_threshold_seq_
     * consecutive P1 dispatches while P2 is waiting, then reset streak immediately. */
    if (!has_p2) {
        p1_dispatch_streak_ = 0;
    } else if (has_p1 && p1_dispatch_streak_ >= aging_threshold_seq_) {
        p1_dispatch_streak_ = 0;
        if (!q_p2_fast_.empty() && !q_p2_slow_.empty()) {
            if (q_p2_fast_.head->enqueue_seq <= q_p2_slow_.head->enqueue_seq) {
                return q_p2_fast_.pop();
            }
            p2_fast_burst_ = 0;
            return q_p2_slow_.pop();
        }
        if (!q_p2_fast_.empty()) {
            p2_fast_burst_ = 0;
            return q_p2_fast_.pop();
        }
        p2_fast_burst_ = 0;
        return q_p2_slow_.pop();
    }

    if (has_p1) {
        if (has_p2) {
            ++p1_dispatch_streak_;
        }
        return pop_fast_slow_locked(q_p1_fast_, q_p1_slow_, p1_fast_burst_);
    }

    if (has_p2) {
        p1_dispatch_streak_ = 0;
        return pop_fast_slow_locked(q_p2_fast_, q_p2_slow_, p2_fast_burst_);
    }

    return nullptr;
}

void EngineCore::worker_entry(void* raw) noexcept {
    auto* arg = static_cast<WorkerStartArg*>(raw);
    EngineCore* eng = arg->engine;
    const uint32_t slot_id = arg->slot_id;
    StartupLatch* startup = arg->startup;
    arg->startup = nullptr;

    /* Touch g_tls_slot before releasing EngineCore::create() so lazy TLV allocation
     * (e.g. Darwin dyld) finishes during startup rather than mid-measurement. */
    TlsSlotState& tls = current_tls_slot();
    tls.engine = static_cast<void*>(eng);
    tls.slot_id = slot_id;
    tls.borrowed = 0u;
    tls.pass_raw_ws = 0u;

    if (startup != nullptr) {
        LockGuard lk(startup->mu);
        ++startup->ready;
        startup->cv.notify_all();
    }

    eng->worker_loop(slot_id);
}

void EngineCore::worker_loop(uint32_t slot_id) noexcept {
    TlsSlotState& tls = current_tls_slot();
    tls.engine = static_cast<void*>(this);
    tls.slot_id = slot_id;
    tls.borrowed = 0u;
    tls.pass_raw_ws = 0u;

    struct ExecTask {
        slc_work_fn_t     fn = nullptr;
        void*             task_ctx = nullptr;
        void            (*destroy_ctx)(void*) = nullptr;
        GroupCore*        group = nullptr;
        uint32_t          ordinal = 0u;
        ByteGateCore*     release_gate = nullptr;
        slc_lease_token_t release_lease = 0u;
        uint64_t          trace_ticket_id = 0u;
        uint64_t          enqueue_ts_ns = 0u;
        slc_priority_t    prio = SLC_PRIO_P1_COMPUTE;
        slc_lane_class_t  lane_cls = SLC_LANE_FAST;
        bool              pass_raw_slot_ws = true;
    };

    bool has_pending_completion = false;
    TaskNode* prev_pooled = nullptr;

    for (;;) {
        bool have_task = false;
        bool defer_sleep_for_delete = false;
        TaskNode* pooled_to_recycle = nullptr;
        TaskNode* overflow_to_delete = nullptr;
        ExecTask exec{};
        {
            LockGuard lk(mu_);
            if (prev_pooled != nullptr) {
                if (free_nodes_.count < kMaxCachedNodes) {
                    prev_pooled->fn = nullptr;
                    prev_pooled->task_ctx = nullptr;
                    prev_pooled->destroy_ctx = nullptr;
                    prev_pooled->group = nullptr;
                    prev_pooled->release_gate = nullptr;
                    prev_pooled->release_lease = 0u;
                    free_nodes_.push(prev_pooled);
                } else {
                    overflow_to_delete = prev_pooled;
                }
                prev_pooled = nullptr;
            }
            if (has_pending_completion) {
                has_pending_completion = false;
                const uint64_t prev_active =
                    stat_active_tasks_.fetch_sub(1u, std::memory_order_seq_cst);
                stat_completed_tasks_.fetch_add(1u, std::memory_order_release);
                if (prev_active == 1u &&
                    (tracked_state_.load(std::memory_order_seq_cst) & kTrackCountMask) == 0u &&
                    (pending_timer_state_.load(std::memory_order_seq_cst) & kTimerCountMask) == 0u &&
                    closing_) {
                    quiesce_cv_.notify_all();
                }
            }

            for (;;) {
                TaskNode* popped = pop_next_locked();
                if (popped != nullptr) {
                    if (popped->prio == SLC_PRIO_P0_EGRESS) {
                        stat_queued_p0_.store(q_p0_.count, std::memory_order_seq_cst);
                    } else if (popped->prio == SLC_PRIO_P1_COMPUTE) {
                        if (popped->lane_cls == SLC_LANE_FAST) {
                            stat_queued_p1_fast_.store(q_p1_fast_.count, std::memory_order_relaxed);
                        } else {
                            stat_queued_p1_slow_.store(q_p1_slow_.count, std::memory_order_relaxed);
                        }
                    } else {
                        if (popped->lane_cls == SLC_LANE_FAST) {
                            stat_queued_p2_fast_.store(q_p2_fast_.count, std::memory_order_relaxed);
                        } else {
                            stat_queued_p2_slow_.store(q_p2_slow_.count, std::memory_order_relaxed);
                        }
                    }

                    exec.fn               = popped->fn;
                    exec.task_ctx         = popped->task_ctx;
                    exec.destroy_ctx      = popped->destroy_ctx;
                    exec.group            = popped->group;
                    exec.ordinal          = popped->ordinal;
                    exec.release_gate     = popped->release_gate;
                    exec.release_lease    = popped->release_lease;
                    exec.trace_ticket_id  = popped->trace_ticket_id;
                    if (SLUICE_UNLIKELY(track_latency_)) {
                        exec.enqueue_ts_ns = popped->enqueue_ts_ns;
                    }
                    exec.prio             = popped->prio;
                    exec.lane_cls         = popped->lane_cls;
                    exec.pass_raw_slot_ws = popped->pass_raw_slot_ws;
                    have_task = true;

                    /* Retire intrusive node on dequeue; retain only pooled nodes for recycling */
                    if (popped->is_intrusive) {
                        pooled_to_recycle = nullptr;
                        popped->state.store(TaskNode::kStateIdle, std::memory_order_release);
                        popped = nullptr; /* NEVER dereference intrusive node after publishing Idle! */
                    } else {
                        pooled_to_recycle = popped;
                    }
                    break;
                }
                if (stop_workers_) {
                    break;
                }
                if (overflow_to_delete != nullptr) {
                    defer_sleep_for_delete = true;
                    break;
                }
                ++idle_workers_;
                work_cv_.wait(mu_);
                --idle_workers_;
                if (pending_wakeups_ > 0u) {
                    --pending_wakeups_;
                }
                if (pending_wakeups_ > idle_workers_) {
                    pending_wakeups_ = idle_workers_;
                }
            }
        }
        if (overflow_to_delete != nullptr) {
            delete overflow_to_delete;
            overflow_to_delete = nullptr;
        }
        if (defer_sleep_for_delete) {
            continue;
        }

        if (!have_task) {
            break;
        }

        GroupCore* grp = exec.group;
        const bool pass_raw = exec.pass_raw_slot_ws;
        const uint32_t trace_grp_id = (grp != nullptr) ? grp->obj_id() : 0u;
        const uint32_t trace_ord = (grp != nullptr) ? exec.ordinal : 0u;
        if (trace_enabled(SLC_TRACE_MASK_ENGINE) && exec.trace_ticket_id != 0u) {
            slc_trace_event_t ev{};
            ev.ts_ns = monotonic_now_ns();
            ev.ticket_id = exec.trace_ticket_id;
            ev.obj_id = kEngineObjId;
            ev.group_id = trace_grp_id;
            ev.ordinal = trace_ord;
            ev.status_code = SLC_OK;
            ev.kind = SLC_TRACE_EV_RUNNABLE;
            ev.primitive = SLC_TRACE_PRIM_ENGINE;
            ev.wake_reason = SLC_WAKE_REASON_WORKER_DEQUEUE;
            ev.lane_cls = exec.lane_cls;
            ev.prio = exec.prio;
            trace_emit(ev);
        }
        const bool should_run = (grp == nullptr) || grp->try_begin_task(exec.ordinal);

        if (should_run) {
            if (trace_enabled(SLC_TRACE_MASK_ENGINE) && exec.trace_ticket_id != 0u) {
                slc_trace_event_t ev{};
                ev.ts_ns = monotonic_now_ns();
                ev.ticket_id = exec.trace_ticket_id;
                ev.obj_id = kEngineObjId;
                ev.group_id = trace_grp_id;
                ev.ordinal = trace_ord;
                ev.status_code = SLC_OK;
                ev.kind = SLC_TRACE_EV_STARTED;
                ev.primitive = SLC_TRACE_PRIM_ENGINE;
                ev.lane_cls = exec.lane_cls;
                ev.prio = exec.prio;
                trace_emit(ev);
            }
            tls.pass_raw_ws = pass_raw ? 1u : 0u;
            if (!slots_[slot_id].on_task_enter(pass_raw, create_fork_gen_) || is_fork_poisoned()) {
                break;
            }
            void* ws_arg = pass_raw ? slots_[slot_id].workspace : nullptr;
            uint64_t exec_t_start = 0u;
            if (SLUICE_UNLIKELY(track_latency_)) {
                exec_t_start = monotonic_now_ns();
                queue_wait_shards_[slot_id].hist.record_ns_diff_locked(exec.enqueue_ts_ns, exec_t_start);
            }
            exec.fn(slot_id, ws_arg, exec.task_ctx);
            if (is_fork_poisoned()) {
                /* Child process after fork() inside worker callback: exit loop immediately without
                 * touching inherited mutexes, queues, or shared Engine/Group state. */
                break;
            }
            if (SLUICE_UNLIKELY(track_latency_)) {
                exec_shards_[slot_id].hist.record_ns_diff_locked(exec_t_start, monotonic_now_ns());
            }
            if (trace_enabled(SLC_TRACE_MASK_ENGINE) && exec.trace_ticket_id != 0u) {
                slc_trace_event_t ev{};
                ev.ts_ns = monotonic_now_ns();
                ev.ticket_id = exec.trace_ticket_id;
                ev.obj_id = kEngineObjId;
                ev.group_id = trace_grp_id;
                ev.ordinal = trace_ord;
                ev.status_code = SLC_OK;
                ev.kind = SLC_TRACE_EV_FINISHED;
                ev.primitive = SLC_TRACE_PRIM_ENGINE;
                ev.lane_cls = exec.lane_cls;
                ev.prio = exec.prio;
                trace_emit(ev);
            }
            if (tls.borrowed != 0) {
                (void)slots_[slot_id].unborrow();
            }
            if (!slots_[slot_id].on_task_leave(create_fork_gen_) || is_fork_poisoned()) {
                break;
            }
            tls.pass_raw_ws = 0u;
        } else if (trace_enabled(SLC_TRACE_MASK_ENGINE) && exec.trace_ticket_id != 0u) {
            slc_trace_event_t ev{};
            ev.ts_ns = monotonic_now_ns();
            ev.ticket_id = exec.trace_ticket_id;
            ev.obj_id = kEngineObjId;
            ev.group_id = trace_grp_id;
            ev.ordinal = trace_ord;
            ev.status_code = SLC_ERR_CANCELLED;
            ev.kind = SLC_TRACE_EV_FINISHED;
            ev.primitive = SLC_TRACE_PRIM_ENGINE;
            ev.lane_cls = exec.lane_cls;
            ev.prio = exec.prio;
            ev.flags = SLC_TRACE_FLAG_SKIPPED_CANCELLED;
            trace_emit(ev);
        }

        if (exec.destroy_ctx != nullptr) {
            {
                TlsCallbackScope cb_scope;
                exec.destroy_ctx(exec.task_ctx);
            }
            if (is_fork_poisoned()) {
                break;
            }
        }

        ByteGateCore* const release_gate = exec.release_gate;
        const slc_lease_token_t release_lease = exec.release_lease;
        if (release_gate != nullptr && release_lease != 0u) {
            (void)release_gate->release(release_lease);
            if (is_fork_poisoned()) {
                break;
            }
        }

        if (pooled_to_recycle != nullptr && local_pools_ != nullptr &&
            local_pools_[slot_id].free_count < kSlotLocalFreeCap) {
            pooled_to_recycle->fn = nullptr;
            pooled_to_recycle->task_ctx = nullptr;
            pooled_to_recycle->destroy_ctx = nullptr;
            pooled_to_recycle->group = nullptr;
            pooled_to_recycle->release_gate = nullptr;
            pooled_to_recycle->release_lease = 0u;
            pooled_to_recycle->next = local_pools_[slot_id].free_head;
            local_pools_[slot_id].free_head = pooled_to_recycle;
            ++local_pools_[slot_id].free_count;
            pooled_to_recycle = nullptr;
        }

        if (grp == nullptr) {
            has_pending_completion = true;
            prev_pooled = pooled_to_recycle;
            continue;
        }

        prev_pooled = pooled_to_recycle;
        const uint64_t prev_active = stat_active_tasks_.fetch_sub(1u, std::memory_order_seq_cst);
        stat_completed_tasks_.fetch_add(1u, std::memory_order_release);
        if (prev_active == 1u && atomic_closing_.load(std::memory_order_seq_cst)) {
            LockGuard lk(mu_);
            if (stat_active_tasks_.load(std::memory_order_seq_cst) == 0u &&
                (tracked_state_.load(std::memory_order_seq_cst) & kTrackCountMask) == 0u &&
                (pending_timer_state_.load(std::memory_order_seq_cst) & kTimerCountMask) == 0u &&
                closing_) {
                quiesce_cv_.notify_all();
            }
        }

        if (!grp->finish_task(should_run)) {
            break;
        }
    }

    if (local_pools_ != nullptr && !is_fork_poisoned()) {
        TaskNode* cur = local_pools_[slot_id].free_head;
        local_pools_[slot_id].free_head = nullptr;
        local_pools_[slot_id].free_count = 0u;
        while (cur != nullptr) {
            TaskNode* nxt = cur->next;
            delete cur;
            cur = nxt;
        }
    }

    tls.engine = nullptr;
    tls.slot_id = 0u;
    tls.borrowed = 0u;
    tls.pass_raw_ws = 0u;
}

uint32_t EngineCore::next_gate_salt() noexcept {
    static std::atomic<uint32_t> g_gate_salt_seq{1};
    return g_gate_salt_seq.fetch_add(0x9E3779B9u, std::memory_order_relaxed);
}

uint32_t EngineCore::next_lane_tag() noexcept {
    static std::atomic<uint32_t> g_lane_salt_seq{1u};
    return next_lane_tag_from_atomic(g_lane_salt_seq);
}

slc_err_t EngineCore::get_stats(slc_engine_stats_t& out) const noexcept {
    if (is_fork_poisoned()) {
        return SLC_ERR_FORK_POISONED;
    }
    out.worker_count = num_threads_;
    out.closing = atomic_closing_.load(std::memory_order_relaxed) ? 1u : 0u;
    out.active_tasks = stat_active_tasks_.load(std::memory_order_relaxed);
    out.tracked_ops = tracked_state_.load(std::memory_order_relaxed) & kTrackCountMask;
    out.queued_p0 = stat_queued_p0_.load(std::memory_order_relaxed);
    out.queued_p1_fast = stat_queued_p1_fast_.load(std::memory_order_relaxed);
    out.queued_p1_slow = stat_queued_p1_slow_.load(std::memory_order_relaxed);
    out.queued_p2_fast = stat_queued_p2_fast_.load(std::memory_order_relaxed);
    out.queued_p2_slow = stat_queued_p2_slow_.load(std::memory_order_relaxed);
    out.completed_tasks = stat_completed_tasks_.load(std::memory_order_relaxed);
    return SLC_OK;
}

slc_err_t EngineCore::get_latency(slc_latency_hist_t* out_qw,
                                  slc_latency_hist_t* out_ex) const noexcept {
    if (is_fork_poisoned()) {
        return SLC_ERR_FORK_POISONED;
    }
    if (out_qw != nullptr) {
        *out_qw = slc_latency_hist_t{};
    }
    if (out_ex != nullptr) {
        *out_ex = slc_latency_hist_t{};
    }
    if (track_latency_) {
        for (uint32_t i = 0u; i < num_threads_; ++i) {
            if (out_qw != nullptr) {
                queue_wait_shards_[i].hist.accumulate_into(*out_qw);
            }
            if (out_ex != nullptr) {
                exec_shards_[i].hist.accumulate_into(*out_ex);
            }
        }
    }
    return SLC_OK;
}

slc_err_t EngineCore::set_trace_mask(uint32_t mask) noexcept {
    if (is_fork_poisoned()) {
        return SLC_ERR_FORK_POISONED;
    }
    if ((tls_thread_context_flags() & SLC_THREAD_CTX_IN_WAKE_FN) != 0u) {
        return SLC_ERR_WOULD_DEADLOCK;
    }
    if ((mask & ~SLC_TRACE_MASK_ALL) != 0u) {
        return SLC_ERR_INVALID_ARG;
    }
    if (trace_ring_ == nullptr) {
        return (mask == 0u) ? SLC_OK : SLC_ERR_INVALID_ARG;
    }
    trace_mask_.store(mask, std::memory_order_release);
    return SLC_OK;
}

slc_err_t EngineCore::get_trace_mask(uint32_t* out_mask) const noexcept {
    if (out_mask == nullptr) {
        return SLC_ERR_INVALID_ARG;
    }
    *out_mask = 0u;
    if (is_fork_poisoned()) {
        return SLC_ERR_FORK_POISONED;
    }
    if ((tls_thread_context_flags() & SLC_THREAD_CTX_IN_WAKE_FN) != 0u) {
        return SLC_ERR_WOULD_DEADLOCK;
    }
    *out_mask = trace_mask_.load(std::memory_order_acquire);
    return SLC_OK;
}

slc_err_t EngineCore::drain_trace(slc_trace_event_t* out_events,
                                  size_t max_events,
                                  size_t* out_count,
                                  uint64_t* out_dropped_total,
                                  uint32_t* out_flags) noexcept {
    if (out_count == nullptr || (max_events > 0u && out_events == nullptr)) {
        return SLC_ERR_INVALID_ARG;
    }
    *out_count = 0u;
    if (out_dropped_total != nullptr) {
        *out_dropped_total = 0u;
    }
    if (out_flags != nullptr) {
        *out_flags = 0u;
    }
    if (is_fork_poisoned()) {
        return SLC_ERR_FORK_POISONED;
    }
    if ((tls_thread_context_flags() & SLC_THREAD_CTX_IN_WAKE_FN) != 0u) {
        return SLC_ERR_WOULD_DEADLOCK;
    }
    if (trace_ring_ == nullptr) {
        return SLC_OK;
    }
    return trace_ring_->drain(out_events, max_events, out_count, out_dropped_total, out_flags);
}

} // namespace core
} // namespace sluice
