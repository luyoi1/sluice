#include "core/resource_lane.h"

#include "core/abi_utils.h"
#include "core/completion_queue.h"
#include "core/fork_guard.h"
#include "core/group_core.h"
#include "core/priority_pool.h"
#include "core/timer_heap.h"
#include "core/usdt_probes.h"

#include "core/test_hooks.h"

#include <algorithm>
#include <cassert>
#include <cstring>
#include <new>

#if defined(SLUICE_ENABLE_TEST_HOOKS)
SLUICE_DECLARE_TEST_HOOK(void, sluice_test_on_drain_before_op_check, (void* grp, uint32_t ordinal))
SLUICE_DECLARE_TEST_HOOK(void, sluice_test_on_drain_op_granted, (void* grp, uint32_t ordinal))
SLUICE_DECLARE_TEST_HOOK(void, sluice_test_on_lane_deadline_timer_locked, (void* lane))
#endif

namespace sluice {
namespace core {

namespace {

constexpr size_t kLaneOpsBoundaries[] = {
    offsetof(slc_lane_ops_t, abi_version) + sizeof(uint32_t),
    offsetof(slc_lane_ops_t, type_tag) + sizeof(uint64_t),
    offsetof(slc_lane_ops_t, user_ctx) + sizeof(void*),
    offsetof(slc_lane_ops_t, init_permit) + sizeof(slc_err_t (*)(uint32_t, void*, void**)),
    sizeof(slc_lane_ops_t),
};

constexpr size_t kLaneOptsBoundaries[] = {
    offsetof(slc_lane_options_t, abi_version) + sizeof(uint32_t),
    offsetof(slc_lane_options_t, capacity_k) + sizeof(uint32_t),
    offsetof(slc_lane_options_t, fast_reserve_k) + sizeof(uint32_t),
    offsetof(slc_lane_options_t, ops) + sizeof(const slc_lane_ops_t*),
    offsetof(slc_lane_options_t, max_waiters_total) + sizeof(uint32_t),
    offsetof(slc_lane_options_t, max_waiters_slow) + sizeof(uint32_t),
    offsetof(slc_lane_options_t, deadline_mode) + sizeof(uint32_t),
    sizeof(slc_lane_options_t),
};

constexpr size_t kLaneOpAttrsBoundaries[] = {
    offsetof(slc_op_attrs_t, abi_version) + sizeof(uint32_t),
    offsetof(slc_op_attrs_t, priority_key) + sizeof(uint64_t),
    offsetof(slc_op_attrs_t, queue_deadline_ms) + sizeof(uint64_t),
    offsetof(slc_op_attrs_t, cq_or_null) + sizeof(slc_cq_t),
    offsetof(slc_op_attrs_t, user_tag) + sizeof(uint64_t),
    sizeof(slc_op_attrs_t),
};

inline void emit_lane_trace(EngineCore* engine,
                            uint32_t mask_bit,
                            uint8_t kind,
                            uint32_t lane_obj_id,
                            uint32_t grp_obj_id,
                            uint32_t ordinal,
                            uint64_t ticket_id,
                            uint64_t cause_id,
                            uint64_t trace_id,
                            slc_err_t status_code,
                            uint8_t wait_reason,
                            uint8_t wake_reason,
                            uint8_t cancel_src,
                            uint8_t lane_cls,
                            uint8_t flags,
                            uint8_t primitive = SLC_TRACE_PRIM_LANE) noexcept {
    if (!engine->trace_enabled(mask_bit)) {
        return;
    }
    slc_trace_event_t ev{};
    ev.ts_ns = monotonic_now_ns();
    ev.ticket_id = ticket_id;
    ev.cause_id = cause_id;
    ev.trace_id = trace_id;
    ev.obj_id = lane_obj_id;
    ev.group_id = grp_obj_id;
    ev.ordinal = ordinal;
    ev.status_code = status_code;
    ev.kind = kind;
    ev.primitive = primitive;
    ev.wait_reason = wait_reason;
    ev.wake_reason = wake_reason;
    ev.cancel_source = cancel_src;
    ev.lane_cls = lane_cls;
    ev.prio = 0xFFu;
    ev.flags = flags;
    engine->trace_emit(ev);
}

inline uint64_t emit_lane_cancel_trigger(EngineCore* engine,
                                         uint8_t primitive,
                                         uint32_t lane_obj_id,
                                         uint32_t grp_obj_id,
                                         uint32_t ordinal,
                                         uint64_t ticket_id,
                                         uint64_t trace_id,
                                         slc_err_t status_code,
                                         uint8_t cancel_src) noexcept {
    if (!engine->trace_enabled(SLC_TRACE_MASK_CANCEL)) {
        return 0u;
    }
    const uint64_t cause_id = engine->trace_next_cause_id();
    slc_trace_event_t ev{};
    ev.ts_ns = monotonic_now_ns();
    ev.ticket_id = ticket_id;
    ev.cause_id = cause_id;
    ev.trace_id = trace_id;
    ev.obj_id = lane_obj_id;
    ev.group_id = grp_obj_id;
    ev.ordinal = ordinal;
    ev.status_code = status_code;
    ev.kind = SLC_TRACE_EV_CANCEL_TRIGGER;
    ev.primitive = primitive;
    ev.cancel_source = cancel_src;
    ev.lane_cls = 0xFFu;
    ev.prio = 0xFFu;
    engine->trace_emit(ev);
    return cause_id;
}

inline uint64_t saturating_add_ms(uint64_t now_ms, uint64_t delta_ms) noexcept {
    return (delta_ms > UINT64_MAX - now_ms) ? UINT64_MAX : (now_ms + delta_ms);
}

constexpr uint32_t kPermitIdBits      = 20u;
constexpr uint32_t kPermitGenBits     = 24u;
constexpr uint32_t kPermitLaneTagBits = 20u;
constexpr uint32_t kPermitIdMask      = (1u << kPermitIdBits) - 1u;
constexpr uint32_t kPermitGenMask     = (1u << kPermitGenBits) - 1u;
constexpr uint32_t kPermitLaneTagMask = (1u << kPermitLaneTagBits) - 1u;
constexpr uint32_t kPermitGenShift    = kPermitIdBits;
constexpr uint32_t kPermitTagShift    = kPermitIdBits + kPermitGenBits;
constexpr uint32_t kMaxTokenCapacityK = (1u << kPermitIdBits);

inline uint32_t initial_permit_gen(uint32_t lane_tag, uint32_t pid) noexcept {
    const uint32_t perm = ((pid * 0x9E3779u) ^ lane_tag) & ((1u << 23u) - 1u);
    return (perm << 1u) | 1u;
}

inline uint32_t next_nonzero_permit_gen(uint32_t gen) noexcept {
    const uint32_t next = (gen + 1u) & kPermitGenMask;
    return (next == 0u) ? 1u : next;
}

inline slc_permit_token_t make_permit_token(uint32_t lane_tag, uint32_t pid, uint32_t gen) noexcept {
    assert(lane_tag != 0u && lane_tag <= kPermitLaneTagMask);
    assert(gen != 0u && gen <= kPermitGenMask);
    assert(pid <= kPermitIdMask);
    return (static_cast<uint64_t>(lane_tag & kPermitLaneTagMask) << kPermitTagShift) |
           (static_cast<uint64_t>(gen & kPermitGenMask) << kPermitGenShift) |
           static_cast<uint64_t>(pid & kPermitIdMask);
}

struct SyncLaneWaiter {
    Mutex     mu;
    CondVar   cv;
    bool      done = false;
    slc_err_t op_ec = SLC_OK;
    slc_err_t leaf_rc = SLC_OK;
    uint32_t  permit_id = 0;
    void*     permit_ctx = nullptr;
    uint64_t  trace_ticket_id = 0u;
};

void sync_lane_done_cb(void* ctx, slc_err_t op_ec, slc_err_t leaf_rc) noexcept {
    auto* w = static_cast<SyncLaneWaiter*>(ctx);
    LockGuard lk(w->mu);
    w->op_ec = op_ec;
    w->leaf_rc = leaf_rc;
    w->done = true;
    w->cv.notify_one();
}

inline uint64_t pack_lane_limits(uint32_t active_limit, uint32_t fast_reserve) noexcept {
    return (static_cast<uint64_t>(fast_reserve) << 32) | static_cast<uint64_t>(active_limit);
}

} // namespace

void ResourceLaneCore::complete_sync_handoff(void* waiter_ctx,
                                             uint32_t permit_id,
                                             void* permit_ctx,
                                             uint64_t trace_ticket_id) noexcept {
    auto* w = static_cast<SyncLaneWaiter*>(waiter_ctx);
    LockGuard lk(w->mu);
    w->op_ec = SLC_OK;
    w->permit_id = permit_id;
    w->permit_ctx = permit_ctx;
    w->trace_ticket_id = trace_ticket_id;
    w->done = true;
    w->cv.notify_one();
}

ResourceLaneCore::ResourceLaneCore(EngineCore* engine, uint32_t obj_id, const slc_lane_options_t& opts,
                                   bool has_ops, const slc_lane_ops_t& ops,
                                   uint32_t lane_tag) noexcept
    : engine_(engine),
      obj_id_(obj_id),
      capacity_k_(opts.capacity_k),
      lane_tag_(lane_tag),
      token_mode_((opts.flags & SLC_LANE_FLAG_PERMIT_TOKEN) != 0u),
      track_latency_((opts.flags & SLC_FLAG_LATENCY_HIST) != 0u),
      has_ops_(has_ops),
      deadline_mode_(opts.deadline_mode),
      max_waiters_total_(opts.max_waiters_total),
      max_waiters_slow_(opts.max_waiters_slow),
      ops_(ops),
      active_limit_k_(opts.capacity_k),
      fast_reserve_k_(opts.fast_reserve_k) {
    stat_limit_pair_.store(pack_lane_limits(active_limit_k_, fast_reserve_k_),
                           std::memory_order_release);
}

ResourceLaneCore::~ResourceLaneCore() noexcept {
    static_assert(std::is_standard_layout<ResourceLaneCore>::value,
                  "ResourceLaneCore must remain standard-layout for offsetof layout verification");
    static_assert(alignof(ResourceLaneCore) >= kCacheLineBytes,
                  "ResourceLaneCore must be aligned to kCacheLineBytes");
    static_assert(offsetof(ResourceLaneCore, mu_) >= kCacheLineBytes &&
                  (offsetof(ResourceLaneCore, mu_) % kCacheLineBytes) == 0u,
                  "ResourceLaneCore Zone 1 (mu_) must start on a fresh cache line after Zone 0");
    static_assert(offsetof(ResourceLaneCore, pending_ops_) >=
                  offsetof(ResourceLaneCore, mu_) + kCacheLineBytes &&
                  (offsetof(ResourceLaneCore, pending_ops_) % kCacheLineBytes) == 0u,
                  "ResourceLaneCore Zone 2a (pending_ops_) must be isolated from Zone 1");
    static_assert(offsetof(ResourceLaneCore, timer_heap_idx_) >=
                  offsetof(ResourceLaneCore, pending_ops_) + kCacheLineBytes &&
                  (offsetof(ResourceLaneCore, timer_heap_idx_) % kCacheLineBytes) == 0u,
                  "ResourceLaneCore Zone 2b (timer_heap_idx_) must be isolated from pending_ops_");
    static_assert(offsetof(ResourceLaneCore, stat_active_permits_) >=
                  offsetof(ResourceLaneCore, timer_heap_idx_) + kCacheLineBytes &&
                  (offsetof(ResourceLaneCore, stat_active_permits_) % kCacheLineBytes) == 0u,
                  "ResourceLaneCore Zone 3 (stat_*) must be isolated from Zone 2b");
    static_assert(offsetof(ResourceLaneCore, wait_hist_) >=
                  offsetof(ResourceLaneCore, stat_active_permits_) + kCacheLineBytes &&
                  (offsetof(ResourceLaneCore, wait_hist_) % kCacheLineBytes) == 0u,
                  "ResourceLaneCore Zone 4 (wait_hist_) must be isolated from Zone 3");
    static_assert(offsetof(ResourceLaneCore, exec_hist_) >=
                  offsetof(ResourceLaneCore, wait_hist_) + sizeof(LatencyHistogram) &&
                  (offsetof(ResourceLaneCore, exec_hist_) % kCacheLineBytes) == 0u,
                  "ResourceLaneCore Zone 5 (exec_hist_) must be isolated from wait_hist_");
    delete[] exec_hist_shards_;
    exec_hist_shards_ = nullptr;
    exec_hist_shard_count_ = 0u;
    delete[] permits_;
    permits_ = nullptr;
}

slc_err_t ResourceLaneCore::create(EngineCore* engine, uint32_t capacity_k, uint32_t fast_reserve_k,
                                   const slc_lane_ops_t* ops, ResourceLaneCore** out) noexcept {
    if (out != nullptr) {
        *out = nullptr;
    }
    slc_lane_options_t opts{};
    opts.struct_size = static_cast<uint32_t>(sizeof(opts));
    opts.abi_version = SLC_ABI_VERSION_1_3;
    opts.capacity_k = capacity_k;
    opts.fast_reserve_k = fast_reserve_k;
    opts.ops = ops;
    return create_ex(engine, &opts, out);
}

slc_err_t ResourceLaneCore::create_ex(EngineCore* engine, const slc_lane_options_t* opts,
                                      ResourceLaneCore** out) noexcept {
    if (out != nullptr) {
        *out = nullptr;
    }
    if (engine == nullptr || out == nullptr || opts == nullptr) {
        return SLC_ERR_INVALID_ARG;
    }

    slc_lane_options_t local_opts{};
    local_opts.struct_size = static_cast<uint32_t>(sizeof(local_opts));
    local_opts.abi_version = SLC_ABI_VERSION_1_3;
    if (!copy_versioned_input_struct(opts, local_opts, kLaneOptsBoundaries)) {
        return SLC_ERR_ABI_MISMATCH;
    }

    constexpr uint32_t kAllowedFlags = SLC_FLAG_LATENCY_HIST | SLC_LANE_FLAG_PERMIT_TOKEN;
    const bool token_mode = (local_opts.flags & SLC_LANE_FLAG_PERMIT_TOKEN) != 0u;
    if (local_opts.capacity_k == 0u ||
        (token_mode && local_opts.capacity_k > kMaxTokenCapacityK) ||
        local_opts.fast_reserve_k > local_opts.capacity_k ||
        (local_opts.max_waiters_total > 0u && local_opts.max_waiters_slow > local_opts.max_waiters_total) ||
        local_opts.deadline_mode > SLC_DEADLINE_MODE_ACTIVE ||
        (local_opts.flags & ~kAllowedFlags) != 0u) {
        return SLC_ERR_INVALID_ARG;
    }

    slc_lane_ops_t local_ops{};
    bool has_ops = false;
    if (local_opts.ops != nullptr) {
        if (!copy_versioned_input_struct(local_opts.ops, local_ops, kLaneOpsBoundaries)) {
            return SLC_ERR_ABI_MISMATCH;
        }
        has_ops = true;
    }

    if (engine->is_fork_poisoned()) {
        return SLC_ERR_FORK_POISONED;
    }
    if (engine->is_closing()) {
        return SLC_ERR_ENGINE_CLOSING;
    }

    bool reserved_timer_slot = false;
    if (local_opts.deadline_mode == SLC_DEADLINE_MODE_ACTIVE) {
        slc_err_t trc = engine->timer_heap().reserve_slot();
        if (trc != SLC_OK) {
            return trc;
        }
        reserved_timer_slot = true;
    }

    const uint32_t lane_tag = token_mode ? engine->next_lane_tag() : 0u;
    auto* lane = new (std::nothrow) ResourceLaneCore(
        engine, engine->alloc_obj_id(), local_opts, has_ops, local_ops, lane_tag);
    if (lane == nullptr) {
        if (reserved_timer_slot) {
            engine->timer_heap().release_slot();
        }
        return SLC_ERR_NO_MEM;
    }

    lane->permits_ = new (std::nothrow) PermitSlot[local_opts.capacity_k];
    if (lane->permits_ == nullptr) {
        if (reserved_timer_slot) {
            engine->timer_heap().release_slot();
        }
        delete lane;
        return SLC_ERR_NO_MEM;
    }
    for (uint32_t i = 0; i < local_opts.capacity_k; ++i) {
        lane->permits_[i].ctx = nullptr;
        lane->permits_[i].acquire_ts_ns = 0u;
        lane->permits_[i].gen = token_mode ? initial_permit_gen(lane_tag, i) : 1u;
        lane->permits_[i].active = false;
        lane->permits_[i].is_slow = false;
        lane->permits_[i].next_free = (i + 1u < local_opts.capacity_k) ? (i + 1u) : UINT32_MAX;
    }
    lane->free_head_ = 0u;

    const size_t prealloc_groups = (local_opts.max_waiters_total > 0u)
        ? std::min<size_t>(static_cast<size_t>(local_opts.max_waiters_total), 4096u)
        : 32u;
    if (!lane->cancel_table_.ensure_capacity_for_locked(prealloc_groups)) {
        if (reserved_timer_slot) {
            engine->timer_heap().release_slot();
        }
        delete lane;
        return SLC_ERR_NO_MEM;
    }

    if (lane->track_latency_ && !lane->token_mode_ && lane->capacity_k_ > 1u) {
        const uint32_t shard_count = std::min<uint32_t>(lane->capacity_k_, 16u);
        lane->exec_hist_shards_ = new (std::nothrow) ExecHistShard[shard_count];
        if (lane->exec_hist_shards_ == nullptr) {
            if (reserved_timer_slot) {
                engine->timer_heap().release_slot();
            }
            delete lane;
            return SLC_ERR_NO_MEM;
        }
        lane->exec_hist_shard_count_ = shard_count;
    }

    /* Hold a parent child handle BEFORE invoking any user init_permit / destroy_permit
     * callbacks so rollback lifetime matches normal destroy() (engine cannot be destroyed
     * while permit callbacks or timer slot teardown are in progress). */
    engine->add_child_handle();

    if (has_ops && local_ops.init_permit != nullptr) {
        for (uint32_t i = 0; i < local_opts.capacity_k; ++i) {
            slc_err_t irc = SLC_OK;
            {
                TlsCallbackScope cb_scope;
                irc = local_ops.init_permit(i, local_ops.user_ctx, &lane->permits_[i].ctx);
            }
            if (engine->is_fork_poisoned()) {
                return SLC_ERR_FORK_POISONED;
            }
            if (irc != SLC_OK) {
                if (reserved_timer_slot) {
                    engine->timer_heap().release_slot();
                }
                if (local_ops.destroy_permit != nullptr) {
                    TlsCallbackScope cb_scope;
                    for (uint32_t j = i; j > 0; --j) {
                        local_ops.destroy_permit(j - 1u, local_ops.user_ctx,
                                                 lane->permits_[j - 1u].ctx);
                        if (engine->is_fork_poisoned()) {
                            return SLC_ERR_FORK_POISONED;
                        }
                    }
                }
                engine->release_child_handle();
                delete lane;
                return irc;
            }
        }
    }

    const slc_err_t reg_rc = engine->register_lane(lane);
    if (reg_rc != SLC_OK) {
        if (reg_rc == SLC_ERR_FORK_POISONED) {
            return SLC_ERR_FORK_POISONED;
        }
        if (reserved_timer_slot) {
            engine->timer_heap().release_slot();
        }
        if (has_ops && local_ops.destroy_permit != nullptr) {
            TlsCallbackScope cb_scope;
            for (uint32_t j = local_opts.capacity_k; j > 0; --j) {
                local_ops.destroy_permit(j - 1u, local_ops.user_ctx, lane->permits_[j - 1u].ctx);
                if (engine->is_fork_poisoned()) {
                    return SLC_ERR_FORK_POISONED;
                }
            }
        }
        engine->release_child_handle();
        delete lane;
        return reg_rc;
    }

    *out = lane;
    return SLC_OK;
}

bool ResourceLaneCore::can_grant_fast_locked() const noexcept {
    return active_permits_ < active_limit_k_;
}

bool ResourceLaneCore::can_grant_slow_locked() const noexcept {
    const uint32_t slow_limit = active_limit_k_ - fast_reserve_k_;
    if (active_permits_ < slow_limit) {
        return true;
    }
    if (fast_reserve_k_ == active_limit_k_ && active_permits_ == 0u) {
        if (fast_q_.empty() || fast_skip_count_ >= kMaxFastSkips) {
            return true;
        }
    }
    return false;
}

bool ResourceLaneCore::slow_quota_saturated_locked() const noexcept {
    if (fast_reserve_k_ == active_limit_k_) {
        return active_slow_permits_ > 0u;
    }
    return active_slow_permits_ >= (active_limit_k_ - fast_reserve_k_);
}

uint32_t ResourceLaneCore::alloc_permit_locked(slc_lane_class_t cls, uint64_t now_ns) noexcept {
    const uint32_t pid = free_head_;
    free_head_ = permits_[pid].next_free;
    permits_[pid].next_free = UINT32_MAX;
    permits_[pid].active = true;
    permits_[pid].acquire_ts_ns = (token_mode_ && track_latency_) ? now_ns : 0u;
    permits_[pid].is_slow = (cls == SLC_LANE_SLOW);
    if (permits_[pid].is_slow) {
        ++active_slow_permits_;
    }
    ++active_permits_;
    stat_active_permits_.store(active_permits_, std::memory_order_relaxed);
    return pid;
}

void ResourceLaneCore::free_permit_locked(uint32_t permit_id) noexcept {
    permits_[permit_id].active = false;
    permits_[permit_id].acquire_ts_ns = 0u;
    if (token_mode_) {
        permits_[permit_id].gen = next_nonzero_permit_gen(permits_[permit_id].gen);
    }
    if (permits_[permit_id].is_slow) {
        permits_[permit_id].is_slow = false;
        --active_slow_permits_;
    }
    permits_[permit_id].next_free = free_head_;
    free_head_ = permit_id;
    --active_permits_;
    stat_active_permits_.store(active_permits_, std::memory_order_relaxed);
}

bool ResourceLaneCore::can_grant_fast_path_locked(slc_lane_class_t cls) const noexcept {
    if (queued_ops_ == 0u) {
        return (cls == SLC_LANE_FAST) ? can_grant_fast_locked() : can_grant_slow_locked();
    }
    if (cls == SLC_LANE_FAST) {
        const bool throttled = !slow_q_.empty() && fast_skip_count_ >= kMaxFastSkips &&
                               !slow_quota_saturated_locked();
        return fast_q_.empty() && !throttled && can_grant_fast_locked();
    }
    const bool slow_throttled =
        !fast_q_.empty() && active_permits_ > 0u &&
        slow_skip_count_ >= kMaxSlowSkips;
    return slow_q_.empty() && !slow_throttled && can_grant_slow_locked();
}

void ResourceLaneCore::advance_fast_path_skips_locked(slc_lane_class_t cls) noexcept {
    if (queued_ops_ == 0u) {
        assert(fast_skip_count_ == 0u && slow_skip_count_ == 0u);
        return;
    }
    if (cls == SLC_LANE_FAST) {
        slow_skip_count_ = 0u;
        if (!slow_q_.empty()) {
            if (fast_skip_count_ < UINT32_MAX) {
                ++fast_skip_count_;
            }
        } else {
            fast_skip_count_ = 0u;
        }
    } else {
        fast_skip_count_ = 0u;
        if (!fast_q_.empty()) {
            ++slow_skip_count_;
        } else {
            slow_skip_count_ = 0u;
        }
    }
}

slc_lane_permit_t ResourceLaneCore::snapshot_fast_grant_locked(slc_lane_class_t cls) noexcept {
    const uint64_t now_ns = track_latency_ ? monotonic_now_ns() : 0u;
    const uint32_t pid = alloc_permit_locked(cls, now_ns);
    const slc_permit_token_t tok = make_permit_token(lane_tag_, pid, permits_[pid].gen);
    assert(tok != 0u);
    inc_stat_locked(stat_total_runs_);
    if (track_latency_) {
        wait_hist_.record_zero_locked();
    }
    slc_lane_permit_t out{};
    out.token = tok;
    out.permit_id = pid;
    out.reserved0 = 0u;
    out.permit_ctx = permits_[pid].ctx;
    return out;
}

void ResourceLaneCore::commit_queued_op_locked(slc_op_storage_t* storage, GroupCore* grp,
                                               uint32_t ordinal, slc_lane_class_t cls,
                                               const slc_op_attrs_t& local_attrs,
                                               CompletionQueueCore* cq, void* cb_or_cq_ctx,
                                               bool is_token_mode, bool sync_handoff,
                                               slc_lane_leaf_fn_t leaf_fn, void* leaf_ctx,
                                               slc_lane_done_fn_t done_cb_or_null,
                                               slc_op_t* out_op) noexcept {
    const bool has_deadline = (local_attrs.queue_deadline_ms > 0u);
    uint8_t flags = 0u;
    if (has_deadline) {
        flags |= OpState::kFlagHasDeadline;
    }
    if (cq != nullptr) {
        flags |= OpState::kFlagHasCq;
    }
    if (track_latency_) {
        flags |= OpState::kFlagTrackLatency;
    }
    if (sync_handoff) {
        flags |= OpState::kFlagSyncWaiter;
    }
    if (is_token_mode) {
        flags |= OpState::kFlagLanePermitToken;
    }

    OpState* op = new (storage) OpState();
    op->owner = this;
    op->owner_kind = OpOwnerKind::ResourceLane;
    op->group = grp;
    op->ordinal = ordinal;
    op->lane_cls = cls;
    op->sync_permit_handoff = sync_handoff;
    op->op_flags = flags;
    op->payload.lane = OpState::LaneFields{};
    if (is_token_mode) {
        op->payload.lane.rc_or_snap.snap_cancel_reason = static_cast<int32_t>(SLC_ERR_CANCELLED);
        op->payload.lane.mode.token.permit_token = 0u;
        op->payload.lane.mode.token.snap_watermark = UINT64_MAX;
        op->payload.lane.mode.token.snap_next = nullptr;
    } else {
        op->payload.lane.rc_or_snap.lane_leaf_rc = SLC_OK;
        op->payload.lane.mode.legacy.lane_leaf_fn = leaf_fn;
        op->payload.lane.mode.legacy.lane_leaf_ctx = leaf_ctx;
        op->payload.lane.mode.legacy.lane_done_cb = done_cb_or_null;
    }
    op->cb_ctx = cb_or_cq_ctx;
    op->enqueue_ts_ns = track_latency_ ? monotonic_now_ns() : 0u;
    op->deadline_abs_ms = has_deadline
        ? saturating_add_ms(monotonic_now_ms(), local_attrs.queue_deadline_ms)
        : 0u;
    op->cq = cq;
    op->cq_user_tag = (cq != nullptr) ? local_attrs.user_tag : 0u;
    op->trace_id = local_attrs.trace_id;
    if (engine_->trace_enabled(SLC_TRACE_MASK_LANE)) {
        const uint64_t tid = engine_->trace_next_ticket_id();
        op->trace_ticket_id = tid;
        bool fifo_or_throttle = false;
        if (cls == SLC_LANE_FAST) {
            const bool throttled = !slow_q_.empty() && fast_skip_count_ >= kMaxFastSkips &&
                                   !slow_quota_saturated_locked();
            fifo_or_throttle = !fast_q_.empty() || throttled;
        } else {
            const bool slow_throttled =
                !fast_q_.empty() && active_permits_ > 0u && slow_skip_count_ >= kMaxSlowSkips;
            fifo_or_throttle = !slow_q_.empty() || slow_throttled;
        }
        const uint8_t wait_reason = fifo_or_throttle
            ? SLC_WAIT_REASON_LANE_FIFO_OR_THROTTLE
            : SLC_WAIT_REASON_LANE_PERMIT;
        const uint8_t ev_flags = static_cast<uint8_t>(
            (is_token_mode ? SLC_TRACE_FLAG_TOKEN_MODE : 0u) |
            (sync_handoff ? SLC_TRACE_FLAG_SYNC_WAITER : 0u));
        emit_lane_trace(engine_, SLC_TRACE_MASK_LANE, SLC_TRACE_EV_WAITING,
                        obj_id_, (grp != nullptr) ? grp->obj_id() : 0u,
                        ordinal, tid, 0u, local_attrs.trace_id,
                        SLC_PENDING, wait_reason, SLC_WAKE_REASON_NONE,
                        SLC_CANCEL_SRC_NONE, cls, ev_flags);
    } else {
        op->trace_ticket_id = 0u;
    }
    op->sync_word.store(OpState::kPhaseQueued, std::memory_order_release);

    *out_op = reinterpret_cast<slc_op_t>(op);

    if (grp != nullptr) {
        grp->link_pending_op_locked(op);
    }

    const uint64_t seq = next_enq_seq_++;
    if (cls == SLC_LANE_FAST) {
        fast_q_.push(op, local_attrs.priority_key, seq);
        stat_queued_fast_.store(fast_q_.count(), std::memory_order_relaxed);
    } else {
        slow_q_.push(op, local_attrs.priority_key, seq);
        stat_queued_slow_.store(slow_q_.count(), std::memory_order_relaxed);
    }
    ++queued_ops_;
    if (has_deadline) {
        if (deadline_mode_ == SLC_DEADLINE_MODE_ACTIVE) {
            dl_tree_.insert(op);
        }
        ++active_deadline_ops_;
    }
    pending_ops_.fetch_add(1, std::memory_order_acq_rel);

    if (deadline_mode_ == SLC_DEADLINE_MODE_ACTIVE && has_deadline) {
        if (armed_timer_deadline_ms_ == 0u || op->deadline_abs_ms < armed_timer_deadline_ms_) {
            armed_timer_deadline_ms_ = op->deadline_abs_ms;
            engine_->timer_heap().upsert_target_nonblocking(
                this, TimerTargetKind::Lane, op->deadline_abs_ms, &timer_heap_idx_);
        }
    }
}

void ResourceLaneCore::grant_queued_op_locked(OpState* op,
                                              OpState*& batch_head,
                                              OpState*& batch_tail,
                                              uint8_t wake_reason,
                                              uint64_t wake_cause_id) noexcept {
    /* Preserved verbatim from baseline src/core/resource_lane.cc:303-311 */
    op->sync_word.fetch_add(1u, std::memory_order_acq_rel); /* kPhaseQueued -> kPhaseCompleting */
    --queued_ops_;
    if ((op->op_flags & OpState::kFlagHasDeadline) != 0u) {
        if (deadline_mode_ == SLC_DEADLINE_MODE_ACTIVE) {
            dl_tree_.erase(op);
        }
        assert(active_deadline_ops_ > 0u);
        --active_deadline_ops_;
    }

    /* Replaces ONLY baseline src/core/resource_lane.cc:312-320 */
    const uint64_t now_ns = track_latency_ ? monotonic_now_ns() : 0u;
    if ((op->op_flags & OpState::kFlagTrackLatency) != 0u) {
        wait_hist_.record_ns_diff_locked(op->enqueue_ts_ns, now_ns);
    }
    const uint32_t pid = alloc_permit_locked(op->lane_cls, now_ns);
    op->payload.lane.permit_id = pid;
    op->payload.lane.permit_ctx = permits_[pid].ctx;
    if (token_mode_) {
        const slc_permit_token_t tok = make_permit_token(lane_tag_, pid, permits_[pid].gen);
        assert(tok != 0u);
        op->payload.lane.mode.token.permit_token = tok;
    }
    op->result_code = SLC_OK;
    inc_stat_locked(stat_total_runs_);
    if (engine_->trace_enabled(SLC_TRACE_MASK_LANE)) {
        const uint8_t ev_flags = static_cast<uint8_t>(
            (token_mode_ ? SLC_TRACE_FLAG_TOKEN_MODE : 0u) |
            (((op->op_flags & OpState::kFlagSyncWaiter) != 0u) ? SLC_TRACE_FLAG_SYNC_WAITER : 0u));
        emit_lane_trace(engine_, SLC_TRACE_MASK_LANE, SLC_TRACE_EV_WOKEN,
                        obj_id_, (op->group != nullptr) ? op->group->obj_id() : 0u,
                        op->ordinal, op->trace_ticket_id, wake_cause_id, op->trace_id,
                        SLC_OK, SLC_WAIT_REASON_NONE, wake_reason,
                        SLC_CANCEL_SRC_NONE, op->lane_cls, ev_flags);
    }
    append_batch_node(batch_head, batch_tail, op);

    /* Preserved verbatim from baseline src/core/resource_lane.cc:321-325 */
#if defined(SLUICE_ENABLE_TEST_HOOKS)
    if (auto fn = SLUICE_GET_TEST_HOOK(sluice_test_on_drain_op_granted); fn != nullptr) {
        fn(op->group, op->ordinal);
    }
#endif
}

void ResourceLaneCore::drain_fifo_locked(OpState*& batch_head, OpState*& batch_tail,
                                         bool has_now_snapshot, uint64_t now_snapshot_ms,
                                         uint8_t wake_reason, uint64_t wake_cause_id) noexcept {
    if (queued_ops_ == 0u || closing_ || engine_->is_closing()) {
        return;
    }
    const OverflowSlotKind overflow_kind =
        token_mode_ ? OverflowSlotKind::TokenLane : OverflowSlotKind::None;
    GroupCancelSnapshotTable::DrainScope snap_scope(cancel_table_, overflow_kind);
    drain_fifo_with_gen_locked(snap_scope.gen, batch_head, batch_tail,
                               has_now_snapshot, now_snapshot_ms,
                               wake_reason, wake_cause_id);
}

void ResourceLaneCore::drain_fifo_with_gen_locked(uint64_t drain_gen,
                                                  OpState*& batch_head, OpState*& batch_tail,
                                                  bool has_now_snapshot,
                                                  uint64_t now_snapshot_ms,
                                                  uint8_t wake_reason,
                                                  uint64_t wake_cause_id) noexcept {
    if (queued_ops_ == 0u || closing_ || engine_->is_closing()) {
        return;
    }
    const OverflowSlotKind overflow_kind =
        token_mode_ ? OverflowSlotKind::TokenLane : OverflowSlotKind::None;
    bool has_now = has_now_snapshot;
    uint64_t now_ms = now_snapshot_ms;
    uint8_t cur_wake_reason = wake_reason;
    uint64_t cur_wake_cause_id = wake_cause_id;
    uint64_t lazy_dl_cause_id = 0u;
    auto get_now_ms = [&]() noexcept -> uint64_t {
        if (!has_now) {
            now_ms = monotonic_now_ms();
            has_now = true;
        }
        return now_ms;
    };

    for (;;) {
        slc_err_t cancel_reason = SLC_OK;
        if (OpState* fast_cand = fast_q_.peek_next()) {
#if defined(SLUICE_ENABLE_TEST_HOOKS)
            if (auto fn = SLUICE_GET_TEST_HOOK(sluice_test_on_drain_before_op_check); fn != nullptr) {
                fn(fast_cand->group, fast_cand->ordinal);
            }
#endif
            uint64_t gc = 0u;
            uint8_t gs = SLC_CANCEL_SRC_NONE;
            if (cancel_table_.is_op_cancelled_locked(drain_gen, fast_cand, &cancel_reason,
                                                     overflow_kind, &gc, &gs)) {
                cancel_queued_op_locked(fast_cand, cancel_reason, batch_head, batch_tail,
                                        false, gc, gs);
                cur_wake_reason = SLC_WAKE_REASON_OP_CANCEL_UNBLOCK;
                cur_wake_cause_id = gc;
                continue;
            }
            if (active_deadline_ops_ > 0u &&
                (fast_cand->op_flags & OpState::kFlagHasDeadline) != 0u &&
                get_now_ms() >= fast_cand->deadline_abs_ms) {
                if (lazy_dl_cause_id == 0u) {
                    lazy_dl_cause_id = emit_lane_cancel_trigger(
                        engine_, SLC_TRACE_PRIM_LANE, obj_id_,
                        (fast_cand->group != nullptr) ? fast_cand->group->obj_id() : 0u,
                        fast_cand->ordinal, fast_cand->trace_ticket_id,
                        fast_cand->trace_id, SLC_ERR_DEADLINE_EXCEEDED,
                        SLC_CANCEL_SRC_OP_DEADLINE_LAZY);
                }
                cancel_queued_op_locked(fast_cand, SLC_ERR_DEADLINE_EXCEEDED,
                                        batch_head, batch_tail, true,
                                        lazy_dl_cause_id, SLC_CANCEL_SRC_OP_DEADLINE_LAZY);
                cur_wake_reason = SLC_WAKE_REASON_OP_CANCEL_UNBLOCK;
                cur_wake_cause_id = lazy_dl_cause_id;
                continue;
            }
        }
        if (OpState* slow_cand = slow_q_.peek_next()) {
#if defined(SLUICE_ENABLE_TEST_HOOKS)
            if (auto fn = SLUICE_GET_TEST_HOOK(sluice_test_on_drain_before_op_check); fn != nullptr) {
                fn(slow_cand->group, slow_cand->ordinal);
            }
#endif
            uint64_t gc = 0u;
            uint8_t gs = SLC_CANCEL_SRC_NONE;
            if (cancel_table_.is_op_cancelled_locked(drain_gen, slow_cand, &cancel_reason,
                                                     overflow_kind, &gc, &gs)) {
                cancel_queued_op_locked(slow_cand, cancel_reason, batch_head, batch_tail,
                                        false, gc, gs);
                cur_wake_reason = SLC_WAKE_REASON_OP_CANCEL_UNBLOCK;
                cur_wake_cause_id = gc;
                continue;
            }
            if (active_deadline_ops_ > 0u &&
                (slow_cand->op_flags & OpState::kFlagHasDeadline) != 0u &&
                get_now_ms() >= slow_cand->deadline_abs_ms) {
                if (lazy_dl_cause_id == 0u) {
                    lazy_dl_cause_id = emit_lane_cancel_trigger(
                        engine_, SLC_TRACE_PRIM_LANE, obj_id_,
                        (slow_cand->group != nullptr) ? slow_cand->group->obj_id() : 0u,
                        slow_cand->ordinal, slow_cand->trace_ticket_id,
                        slow_cand->trace_id, SLC_ERR_DEADLINE_EXCEEDED,
                        SLC_CANCEL_SRC_OP_DEADLINE_LAZY);
                }
                cancel_queued_op_locked(slow_cand, SLC_ERR_DEADLINE_EXCEEDED,
                                        batch_head, batch_tail, true,
                                        lazy_dl_cause_id, SLC_CANCEL_SRC_OP_DEADLINE_LAZY);
                cur_wake_reason = SLC_WAKE_REASON_OP_CANCEL_UNBLOCK;
                cur_wake_cause_id = lazy_dl_cause_id;
                continue;
            }
        }

        const bool slow_throttled =
            !fast_q_.empty() && active_permits_ > 0u &&
            slow_skip_count_ >= kMaxSlowSkips;

        if (!slow_q_.empty() && fast_skip_count_ >= kMaxFastSkips) {
            if (!slow_throttled && can_grant_slow_locked()) {
                OpState* op = slow_q_.pop_next();
                stat_queued_slow_.store(slow_q_.count(), std::memory_order_relaxed);
                grant_queued_op_locked(op, batch_head, batch_tail,
                                       cur_wake_reason, cur_wake_cause_id);
                fast_skip_count_ = 0;
                if (!fast_q_.empty()) {
                    ++slow_skip_count_;
                } else {
                    slow_skip_count_ = 0;
                }
                continue;
            }
            if (!slow_quota_saturated_locked()) {
                break;
            }
        }

        if (!fast_q_.empty() && can_grant_fast_locked()) {
            OpState* op = fast_q_.pop_next();
            stat_queued_fast_.store(fast_q_.count(), std::memory_order_relaxed);
            grant_queued_op_locked(op, batch_head, batch_tail,
                                   cur_wake_reason, cur_wake_cause_id);
            slow_skip_count_ = 0;
            if (!slow_q_.empty()) {
                if (fast_skip_count_ < UINT32_MAX) {
                    ++fast_skip_count_;
                }
            } else {
                fast_skip_count_ = 0;
            }
            continue;
        }

        if (!slow_q_.empty() && !slow_throttled && can_grant_slow_locked()) {
            OpState* op = slow_q_.pop_next();
            stat_queued_slow_.store(slow_q_.count(), std::memory_order_relaxed);
            grant_queued_op_locked(op, batch_head, batch_tail,
                                   cur_wake_reason, cur_wake_cause_id);
            fast_skip_count_ = 0;
            if (!fast_q_.empty()) {
                ++slow_skip_count_;
            } else {
                slow_skip_count_ = 0;
            }
            continue;
        }

        break;
    }
}

void ResourceLaneCore::cancel_queued_op_locked(OpState* op, slc_err_t reason,
                                               OpState*& batch_head,
                                               OpState*& batch_tail,
                                               bool is_deadline_expire,
                                               uint64_t cause_id,
                                               uint8_t cancel_src) noexcept {
    if (op->lane_cls == SLC_LANE_FAST) {
        fast_q_.remove(op);
        stat_queued_fast_.store(fast_q_.count(), std::memory_order_relaxed);
        if (fast_q_.empty()) {
            slow_skip_count_ = 0;
        }
    } else {
        slow_q_.remove(op);
        stat_queued_slow_.store(slow_q_.count(), std::memory_order_relaxed);
        if (slow_q_.empty()) {
            fast_skip_count_ = 0;
        }
    }
    --queued_ops_;
    if ((op->op_flags & OpState::kFlagHasDeadline) != 0u) {
        if (deadline_mode_ == SLC_DEADLINE_MODE_ACTIVE) {
            dl_tree_.erase(op);
        }
        assert(active_deadline_ops_ > 0u);
        --active_deadline_ops_;
    }
    if (is_deadline_expire) {
        inc_stat_locked(stat_total_deadline_expired_);
    } else {
        inc_stat_locked(stat_total_cancellations_);
    }
    op->sync_word.fetch_add(1u, std::memory_order_acq_rel); /* kPhaseQueued -> kPhaseCompleting */
    if (token_mode_) {
        op->payload.lane.permit_id = 0u;
        op->payload.lane.permit_ctx = nullptr;
        op->payload.lane.mode.token.permit_token = 0u;
    }
    op->result_code = reason;
    if (engine_->trace_enabled(SLC_TRACE_MASK_LANE | SLC_TRACE_MASK_CANCEL)) {
        const uint8_t ev_flags = static_cast<uint8_t>(
            (token_mode_ ? SLC_TRACE_FLAG_TOKEN_MODE : 0u) |
            (((op->op_flags & OpState::kFlagSyncWaiter) != 0u) ? SLC_TRACE_FLAG_SYNC_WAITER : 0u));
        emit_lane_trace(engine_, SLC_TRACE_MASK_LANE | SLC_TRACE_MASK_CANCEL,
                        SLC_TRACE_EV_CANCELLED, obj_id_,
                        (op->group != nullptr) ? op->group->obj_id() : 0u,
                        op->ordinal, op->trace_ticket_id, cause_id, op->trace_id,
                        reason, SLC_WAIT_REASON_NONE, SLC_WAKE_REASON_NONE,
                        cancel_src, op->lane_cls, ev_flags);
    }
    append_batch_node(batch_head, batch_tail, op);
}

void ResourceLaneCore::release_permit_and_append_batch(uint32_t permit_id,
                                                       OpState*& batch_head,
                                                       OpState*& batch_tail) noexcept {
    OpState* woken_head = nullptr;
    OpState* woken_tail = nullptr;
    {
        LockGuard lk(mu_);
        free_permit_locked(permit_id);
        drain_fifo_locked(woken_head, woken_tail);
    }
    if (woken_head != nullptr) {
        if (batch_head == nullptr) {
            batch_head = woken_head;
            batch_tail = woken_tail;
        } else {
            batch_tail->next = woken_head;
            batch_tail = woken_tail;
        }
    }
}

bool ResourceLaneCore::release_permit_and_dispatch(uint32_t permit_id) noexcept {
    if (engine_->is_fork_poisoned()) {
        return false;
    }
    const uint64_t entry_fork_gen = fork_guard_generation();
    OpState* batch_head = nullptr;
    OpState* batch_tail = nullptr;
    {
        LockGuard lk(mu_);
        free_permit_locked(permit_id);
        drain_fifo_locked(batch_head, batch_tail);
    }
    /* WC-MC1 / P1-F1: NEVER dereference `this` or `this->engine_` after unlocking mu_ / dispatching callbacks. */
    if (batch_head != nullptr) {
        if (!dispatch_op_batch(batch_head, batch_tail)) {
            return false;
        }
    }
    return fork_guard_generation() == entry_fork_gen;
}

slc_err_t ResourceLaneCore::run_async(GroupCore* grp, uint32_t ordinal, slc_lane_class_t cls,
                                      uint64_t priority_key, slc_op_storage_t* storage,
                                      slc_lane_leaf_fn_t leaf_fn, void* leaf_ctx,
                                      slc_lane_done_fn_t done_cb, void* done_ctx,
                                      slc_err_t* out_leaf_rc_if_ok, slc_op_t* out_op) noexcept {
    return run_async_impl(grp, ordinal, cls, nullptr, priority_key, storage, leaf_fn, leaf_ctx,
                          done_cb, done_ctx, false, out_leaf_rc_if_ok, out_op);
}

slc_err_t ResourceLaneCore::run_async_ex(GroupCore* grp, uint32_t ordinal, slc_lane_class_t cls,
                                         const slc_op_attrs_t* attrs_or_null,
                                         slc_op_storage_t* storage,
                                         slc_lane_leaf_fn_t leaf_fn, void* leaf_ctx,
                                         slc_lane_done_fn_t done_cb_or_null, void* done_or_cq_ctx,
                                         slc_err_t* out_leaf_rc_if_ok, slc_op_t* out_op) noexcept {
    return run_async_impl(grp, ordinal, cls, attrs_or_null, SLC_LANE_PRIO_DEFAULT, storage,
                          leaf_fn, leaf_ctx, done_cb_or_null, done_or_cq_ctx, false,
                          out_leaf_rc_if_ok, out_op);
}

slc_err_t ResourceLaneCore::run_async_impl(GroupCore* grp, uint32_t ordinal, slc_lane_class_t cls,
                                           const slc_op_attrs_t* attrs_or_null,
                                           uint64_t default_prio_key,
                                           slc_op_storage_t* storage,
                                           slc_lane_leaf_fn_t leaf_fn, void* leaf_ctx,
                                           slc_lane_done_fn_t done_cb_or_null, void* done_or_cq_ctx,
                                           bool sync_handoff, slc_err_t* out_leaf_rc_if_ok,
                                           slc_op_t* out_op,
                                           BlockedWorkerScope* sync_block_scope) noexcept {
    if (out_leaf_rc_if_ok != nullptr) {
        *out_leaf_rc_if_ok = SLC_OK;
    }
    if (out_op != nullptr) {
        *out_op = nullptr;
    }
    if (token_mode_) {
        return SLC_ERR_INVALID_ARG;
    }
    if (cls > SLC_LANE_SLOW || storage == nullptr || leaf_fn == nullptr ||
        out_leaf_rc_if_ok == nullptr || out_op == nullptr) {
        return SLC_ERR_INVALID_ARG;
    }

    slc_op_attrs_t local_attrs{};
    local_attrs.struct_size = static_cast<uint32_t>(sizeof(local_attrs));
    local_attrs.abi_version = SLC_ABI_VERSION_1_3;
    local_attrs.priority_key = default_prio_key;
    local_attrs.trace_id = 0u;
    if (attrs_or_null != nullptr) {
        if (!copy_versioned_input_struct(attrs_or_null, local_attrs, kLaneOpAttrsBoundaries)) {
            return SLC_ERR_ABI_MISMATCH;
        }
    }

    auto* const cq = reinterpret_cast<CompletionQueueCore*>(local_attrs.cq_or_null);
    if ((cq != nullptr) == (done_cb_or_null != nullptr)) {
        return SLC_ERR_INVALID_ARG;
    }
    if (engine_->is_fork_poisoned() || (cq != nullptr && cq->is_fork_poisoned())) {
        return SLC_ERR_FORK_POISONED;
    }
    const uint64_t entry_fork_gen = fork_guard_generation();
    if (grp != nullptr && grp->engine() != engine_) {
        return SLC_ERR_INVALID_ARG;
    }
    if (cq != nullptr && cq->is_closed()) {
        return SLC_ERR_ENGINE_CLOSING;
    }

    /* Global partial lock order: GroupCore::mu_ -> ResourceLaneCore::mu_ */
    if (grp != nullptr) {
        grp->lock_mutex();
        slc_err_t admit_rc = SLC_OK;
        if (!grp->check_op_admission_locked(ordinal, &admit_rc)) {
            grp->unlock_mutex();
            return admit_rc;
        }
    }

    mu_.lock();
    if (closing_ || engine_->is_closing()) {
        mu_.unlock();
        if (grp != nullptr) {
            grp->unlock_mutex();
        }
        return SLC_ERR_ENGINE_CLOSING;
    }

    /* Read-only fast-path check */
    if (can_grant_fast_path_locked(cls)) {
        advance_fast_path_skips_locked(cls);
        const uint32_t pid = alloc_permit_locked(cls);
        inc_stat_locked(stat_total_runs_);
        if (track_latency_) {
            wait_hist_.record_zero_locked();
        }
        void* const pctx = permits_[pid].ctx;
        uint64_t fast_ticket_id = 0u;
        const uint32_t trace_grp_id = (grp != nullptr) ? grp->obj_id() : 0u;
        if (engine_->trace_enabled(SLC_TRACE_MASK_FAST_PATH)) {
            fast_ticket_id = engine_->trace_next_ticket_id();
            const uint8_t ev_flags = static_cast<uint8_t>(
                SLC_TRACE_FLAG_FAST_PATH | (sync_handoff ? SLC_TRACE_FLAG_SYNC_WAITER : 0u));
            emit_lane_trace(engine_, SLC_TRACE_MASK_FAST_PATH, SLC_TRACE_EV_FAST_GRANT,
                            obj_id_, trace_grp_id, ordinal, fast_ticket_id, 0u,
                            local_attrs.trace_id, SLC_OK, SLC_WAIT_REASON_NONE,
                            SLC_WAKE_REASON_NONE, SLC_CANCEL_SRC_NONE, cls, ev_flags);
        } else if (engine_->trace_enabled(SLC_TRACE_MASK_LANE)) {
            fast_ticket_id = engine_->trace_next_ticket_id();
        }
        mu_.unlock();
        if (grp != nullptr) {
            grp->unlock_mutex();
        }

        const uint8_t leaf_flags = sync_handoff ? SLC_TRACE_FLAG_SYNC_WAITER : 0u;
        if (fast_ticket_id != 0u && engine_->trace_enabled(SLC_TRACE_MASK_LANE)) {
            emit_lane_trace(engine_, SLC_TRACE_MASK_LANE, SLC_TRACE_EV_STARTED,
                            obj_id_, trace_grp_id, ordinal, fast_ticket_id, 0u,
                            local_attrs.trace_id, SLC_OK, SLC_WAIT_REASON_NONE,
                            SLC_WAKE_REASON_NONE, SLC_CANCEL_SRC_NONE, cls, leaf_flags);
        }
        const uint64_t t0 = track_latency_ ? monotonic_now_ns() : 0u;
        slc_err_t leaf_rc = SLC_OK;
        {
            TlsCallbackScope cb_scope;
            leaf_rc = leaf_fn(pid, pctx, leaf_ctx);
        }
        if (fork_guard_generation() != entry_fork_gen) {
            return SLC_ERR_FORK_POISONED;
        }
        if (fast_ticket_id != 0u && engine_->trace_enabled(SLC_TRACE_MASK_LANE)) {
            emit_lane_trace(engine_, SLC_TRACE_MASK_LANE, SLC_TRACE_EV_FINISHED,
                            obj_id_, trace_grp_id, ordinal, fast_ticket_id, 0u,
                            local_attrs.trace_id, leaf_rc, SLC_WAIT_REASON_NONE,
                            SLC_WAKE_REASON_NONE, SLC_CANCEL_SRC_NONE, cls, leaf_flags);
        }
        if (track_latency_) {
            record_exec_latency_ns(pid, t0, monotonic_now_ns());
        }

        OpState* batch_head = nullptr;
        OpState* batch_tail = nullptr;
        {
            LockGuard lk(mu_);
            free_permit_locked(pid);
            drain_fifo_locked(batch_head, batch_tail);
        }
        if (batch_head != nullptr) {
            if (!dispatch_op_batch(batch_head, batch_tail)) {
                return SLC_ERR_FORK_POISONED;
            }
        }
        if (fork_guard_generation() != entry_fork_gen) {
            return SLC_ERR_FORK_POISONED;
        }

        *out_leaf_rc_if_ok = leaf_rc;
        *out_op = nullptr;
        return SLC_OK;
    }

    /* Slow path (a): Overload fast-reject */
    const bool overloaded =
        (max_waiters_total_ > 0u && queued_ops_ >= static_cast<size_t>(max_waiters_total_)) ||
        (cls == SLC_LANE_SLOW && max_waiters_slow_ > 0u &&
         slow_q_.count() >= static_cast<size_t>(max_waiters_slow_));
    if (overloaded) {
        inc_stat_locked(stat_total_overloaded_);
        mu_.unlock();
        if (grp != nullptr) {
            grp->unlock_mutex();
        }
        return SLC_ERR_OVERLOADED;
    }

    /* Slow path (c): Plan 2B — cancel_table_ is preallocated in create_ex() (zero-alloc for <=cap/2);
     * only grow in Legacy mode when queued_ops_ + 1 > cap / 2. */
    if (grp != nullptr && !cancel_table_.ensure_capacity_for_locked(queued_ops_ + 1u)) {
        mu_.unlock();
        grp->unlock_mutex();
        return SLC_ERR_NO_MEM;
    }

    /* Slow path (d): Last failable step — bind CQ or reserve caller worker block slot */
    if (cq != nullptr && !cq->try_add_binding()) {
        mu_.unlock();
        if (grp != nullptr) {
            grp->unlock_mutex();
        }
        return SLC_ERR_ENGINE_CLOSING;
    }
    if (sync_block_scope != nullptr && !sync_block_scope->enter_if_needed()) {
        if (cq != nullptr) {
            cq->release_binding();
        }
        mu_.unlock();
        if (grp != nullptr) {
            grp->unlock_mutex();
        }
        return SLC_ERR_WOULD_DEADLOCK;
    }

    /* Slow path (e): Infallible commit */
    *out_leaf_rc_if_ok = SLC_OK;
    commit_queued_op_locked(storage, grp, ordinal, cls, local_attrs, cq, done_or_cq_ctx,
                            false, sync_handoff, leaf_fn, leaf_ctx, done_cb_or_null, out_op);

    mu_.unlock();
    if (grp != nullptr) {
        grp->unlock_mutex();
    }

    return SLC_PENDING;
}

slc_err_t ResourceLaneCore::try_acquire_permit(GroupCore* grp, uint32_t ordinal,
                                               slc_lane_class_t cls,
                                               slc_lane_permit_t* out_permit) noexcept {
    if (out_permit == nullptr || cls > SLC_LANE_SLOW || !token_mode_) {
        if (out_permit != nullptr) {
            std::memset(out_permit, 0, sizeof(*out_permit));
        }
        return SLC_ERR_INVALID_ARG;
    }
    if (engine_->is_fork_poisoned()) {
        std::memset(out_permit, 0, sizeof(*out_permit));
        return SLC_ERR_FORK_POISONED;
    }
    if (grp != nullptr && grp->engine() != engine_) {
        std::memset(out_permit, 0, sizeof(*out_permit));
        return SLC_ERR_INVALID_ARG;
    }

    /* Global lock order: GroupCore::mu_ -> ResourceLaneCore::mu_ (strict try_lock) */
    if (grp != nullptr) {
        if (!grp->try_lock_mutex()) {
            std::memset(out_permit, 0, sizeof(*out_permit));
            return SLC_ERR_BUSY;
        }
        slc_err_t admit_rc = SLC_OK;
        if (!grp->check_op_admission_locked(ordinal, &admit_rc)) {
            grp->unlock_mutex();
            std::memset(out_permit, 0, sizeof(*out_permit));
            return admit_rc;
        }
    }

    if (!mu_.try_lock()) {
        if (grp != nullptr) {
            grp->unlock_mutex();
        }
        std::memset(out_permit, 0, sizeof(*out_permit));
        return SLC_ERR_BUSY;
    }

    if (closing_ || engine_->is_closing()) {
        mu_.unlock();
        if (grp != nullptr) {
            grp->unlock_mutex();
        }
        std::memset(out_permit, 0, sizeof(*out_permit));
        return SLC_ERR_ENGINE_CLOSING;
    }

    if (!can_grant_fast_path_locked(cls)) {
        mu_.unlock();
        if (grp != nullptr) {
            grp->unlock_mutex();
        }
        std::memset(out_permit, 0, sizeof(*out_permit));
        return SLC_ERR_BUSY;
    }

    advance_fast_path_skips_locked(cls);
    const slc_lane_permit_t granted = snapshot_fast_grant_locked(cls);
    if (engine_->trace_enabled(SLC_TRACE_MASK_FAST_PATH)) {
        emit_lane_trace(engine_, SLC_TRACE_MASK_FAST_PATH, SLC_TRACE_EV_FAST_GRANT,
                        obj_id_, (grp != nullptr) ? grp->obj_id() : 0u,
                        ordinal, engine_->trace_next_ticket_id(), 0u, 0u,
                        SLC_OK, SLC_WAIT_REASON_NONE, SLC_WAKE_REASON_NONE,
                        SLC_CANCEL_SRC_NONE, cls,
                        static_cast<uint8_t>(SLC_TRACE_FLAG_FAST_PATH | SLC_TRACE_FLAG_TOKEN_MODE));
    }
    mu_.unlock();
    if (grp != nullptr) {
        grp->unlock_mutex();
    }
    *out_permit = granted;
    return SLC_OK;
}

slc_err_t ResourceLaneCore::acquire_permit_async(GroupCore* grp, uint32_t ordinal,
                                                 slc_lane_class_t cls,
                                                 const slc_op_attrs_t* attrs,
                                                 slc_op_storage_t* storage,
                                                 void* cq_ctx,
                                                 slc_lane_permit_t* out_permit_if_ok,
                                                 slc_op_t* out_op) noexcept {
    if (out_permit_if_ok != nullptr) {
        std::memset(out_permit_if_ok, 0, sizeof(*out_permit_if_ok));
    }
    if (out_op != nullptr) {
        *out_op = nullptr;
    }
    if (!token_mode_ || cls > SLC_LANE_SLOW || attrs == nullptr || storage == nullptr ||
        out_permit_if_ok == nullptr || out_op == nullptr) {
        return SLC_ERR_INVALID_ARG;
    }

    slc_op_attrs_t local_attrs{};
    local_attrs.struct_size = static_cast<uint32_t>(sizeof(local_attrs));
    local_attrs.abi_version = SLC_ABI_VERSION_1_3;
    local_attrs.priority_key = SLC_LANE_PRIO_DEFAULT;
    local_attrs.trace_id = 0u;
    if (!copy_versioned_input_struct(attrs, local_attrs, kLaneOpAttrsBoundaries)) {
        return SLC_ERR_ABI_MISMATCH;
    }

    auto* const cq = reinterpret_cast<CompletionQueueCore*>(local_attrs.cq_or_null);
    if (cq == nullptr) {
        return SLC_ERR_INVALID_ARG;
    }
    if (engine_->is_fork_poisoned() || cq->is_fork_poisoned()) {
        return SLC_ERR_FORK_POISONED;
    }
    if (grp != nullptr && grp->engine() != engine_) {
        return SLC_ERR_INVALID_ARG;
    }
    if (cq->is_closed()) {
        return SLC_ERR_ENGINE_CLOSING;
    }

    /* Global lock order: GroupCore::mu_ -> ResourceLaneCore::mu_ */
    if (grp != nullptr) {
        grp->lock_mutex();
        slc_err_t admit_rc = SLC_OK;
        if (!grp->check_op_admission_locked(ordinal, &admit_rc)) {
            grp->unlock_mutex();
            return admit_rc;
        }
    }

    mu_.lock();
    if (closing_ || engine_->is_closing()) {
        mu_.unlock();
        if (grp != nullptr) {
            grp->unlock_mutex();
        }
        return SLC_ERR_ENGINE_CLOSING;
    }

    if (can_grant_fast_path_locked(cls)) {
        advance_fast_path_skips_locked(cls);
        const slc_lane_permit_t granted = snapshot_fast_grant_locked(cls);
        if (engine_->trace_enabled(SLC_TRACE_MASK_FAST_PATH)) {
            emit_lane_trace(engine_, SLC_TRACE_MASK_FAST_PATH, SLC_TRACE_EV_FAST_GRANT,
                            obj_id_, (grp != nullptr) ? grp->obj_id() : 0u,
                            ordinal, engine_->trace_next_ticket_id(), 0u, local_attrs.trace_id,
                            SLC_OK, SLC_WAIT_REASON_NONE, SLC_WAKE_REASON_NONE,
                            SLC_CANCEL_SRC_NONE, cls,
                            static_cast<uint8_t>(SLC_TRACE_FLAG_FAST_PATH | SLC_TRACE_FLAG_TOKEN_MODE));
        }
        mu_.unlock();
        if (grp != nullptr) {
            grp->unlock_mutex();
        }
        *out_permit_if_ok = granted;
        *out_op = nullptr;
        return SLC_OK;
    }

    /* Slow path (a): Overload fast-reject */
    const bool overloaded =
        (max_waiters_total_ > 0u && queued_ops_ >= static_cast<size_t>(max_waiters_total_)) ||
        (cls == SLC_LANE_SLOW && max_waiters_slow_ > 0u &&
         slow_q_.count() >= static_cast<size_t>(max_waiters_slow_));
    if (overloaded) {
        inc_stat_locked(stat_total_overloaded_);
        mu_.unlock();
        if (grp != nullptr) {
            grp->unlock_mutex();
        }
        return SLC_ERR_OVERLOADED;
    }

    /* Slow path (b): Zero-alloc guarantee — NEVER call cancel_table_.ensure_capacity_for_locked() */

    /* Slow path (c): Last failable step — bind CQ */
    if (!cq->try_add_binding()) {
        mu_.unlock();
        if (grp != nullptr) {
            grp->unlock_mutex();
        }
        return SLC_ERR_ENGINE_CLOSING;
    }

    /* Slow path (d): Infallible commit */
    commit_queued_op_locked(storage, grp, ordinal, cls, local_attrs, cq, cq_ctx,
                            true, false, nullptr, nullptr, nullptr, out_op);

    mu_.unlock();
    if (grp != nullptr) {
        grp->unlock_mutex();
    }
    return SLC_PENDING;
}

slc_err_t ResourceLaneCore::release_permit(slc_permit_token_t token) noexcept {
    const uint64_t entry_fork_gen = fork_guard_generation();
    if (entry_fork_gen != engine_->create_fork_gen()) {
        return SLC_ERR_FORK_POISONED;
    }
    if (!token_mode_ || token == 0u) {
        return SLC_ERR_INVALID_ARG;
    }
    const uint32_t tok_tag = static_cast<uint32_t>((token >> kPermitTagShift) & kPermitLaneTagMask);
    const uint32_t tok_gen = static_cast<uint32_t>((token >> kPermitGenShift) & kPermitGenMask);
    const uint32_t pid     = static_cast<uint32_t>(token & kPermitIdMask);
    if (tok_tag != lane_tag_ || tok_gen == 0u || pid >= capacity_k_) {
        return SLC_ERR_INVALID_ARG;
    }

    OpState* batch_head = nullptr;
    OpState* batch_tail = nullptr;
    {
        LockGuard lk(mu_);
        if (!permits_[pid].active || permits_[pid].gen != tok_gen) {
            return SLC_ERR_INVALID_ARG;
        }
        if (track_latency_) {
            exec_hist_.record_ns_diff_locked(permits_[pid].acquire_ts_ns, monotonic_now_ns());
        }
        free_permit_locked(pid);
        drain_fifo_locked(batch_head, batch_tail);
    }

    /* WC-MC1 / MC-D5: NEVER dereference `this` or `this->engine_` after unlocking mu_ / dispatching callbacks. */
    if (batch_head != nullptr) {
        if (!dispatch_op_batch(batch_head, batch_tail)) {
            return SLC_ERR_FORK_POISONED;
        }
        return (fork_guard_generation() != entry_fork_gen) ? SLC_ERR_FORK_POISONED : SLC_OK;
    }
    return SLC_OK;
}

slc_err_t ResourceLaneCore::run_sync(GroupCore* grp, uint32_t ordinal, slc_lane_class_t cls,
                                     uint64_t priority_key, slc_lane_leaf_fn_t leaf_fn,
                                     void* leaf_ctx, slc_err_t* out_leaf_rc) noexcept {
    if (out_leaf_rc != nullptr) {
        *out_leaf_rc = SLC_OK;
    }
    if (token_mode_) {
        return SLC_ERR_INVALID_ARG;
    }
    if (cls > SLC_LANE_SLOW || leaf_fn == nullptr) {
        return SLC_ERR_INVALID_ARG;
    }
    const uint64_t entry_fork_gen = fork_guard_generation();
    if (entry_fork_gen != engine_->create_fork_gen()) {
        return SLC_ERR_FORK_POISONED;
    }
    if (tls_in_any_sluice_callback()) {
        return SLC_ERR_WOULD_DEADLOCK;
    }

    slc_op_storage_t storage{};
    SyncLaneWaiter waiter;
    slc_err_t fast_leaf_rc = SLC_OK;
    slc_op_t op = nullptr;
    BlockedWorkerScope block_scope(EngineCore::current_worker_engine(), false);

    slc_err_t rc = run_async_impl(grp, ordinal, cls, nullptr, priority_key, &storage, leaf_fn,
                                  leaf_ctx, &sync_lane_done_cb, &waiter, true,
                                  &fast_leaf_rc, &op, &block_scope);
    if (rc == SLC_OK) {
        if (out_leaf_rc != nullptr) {
            *out_leaf_rc = fast_leaf_rc;
        }
        return SLC_OK;
    }
    if (rc != SLC_PENDING) {
        return rc;
    }

    {
        LockGuard lk(waiter.mu);
        while (!waiter.done) {
            waiter.cv.wait(waiter.mu);
        }
    }
    block_scope.leave_if_entered();
    if (waiter.op_ec != SLC_OK) {
        return waiter.op_ec;
    }
    const uint32_t trace_grp_id = (grp != nullptr) ? grp->obj_id() : 0u;
    if (waiter.trace_ticket_id != 0u && engine_->trace_enabled(SLC_TRACE_MASK_LANE)) {
        emit_lane_trace(engine_, SLC_TRACE_MASK_LANE, SLC_TRACE_EV_STARTED,
                        obj_id_, trace_grp_id, ordinal, waiter.trace_ticket_id, 0u, 0u,
                        SLC_OK, SLC_WAIT_REASON_NONE, SLC_WAKE_REASON_NONE,
                        SLC_CANCEL_SRC_NONE, cls, SLC_TRACE_FLAG_SYNC_WAITER);
    }
    const uint64_t t0 = track_latency_ ? monotonic_now_ns() : 0u;
    slc_err_t leaf_rc = SLC_OK;
    {
        TlsCallbackScope cb_scope;
        leaf_rc = leaf_fn(waiter.permit_id, waiter.permit_ctx, leaf_ctx);
    }
    if (fork_guard_generation() != entry_fork_gen) {
        return SLC_ERR_FORK_POISONED;
    }
    if (waiter.trace_ticket_id != 0u && engine_->trace_enabled(SLC_TRACE_MASK_LANE)) {
        emit_lane_trace(engine_, SLC_TRACE_MASK_LANE, SLC_TRACE_EV_FINISHED,
                        obj_id_, trace_grp_id, ordinal, waiter.trace_ticket_id, 0u, 0u,
                        leaf_rc, SLC_WAIT_REASON_NONE, SLC_WAKE_REASON_NONE,
                        SLC_CANCEL_SRC_NONE, cls, SLC_TRACE_FLAG_SYNC_WAITER);
    }
    if (track_latency_) {
        record_exec_latency_ns(waiter.permit_id, t0, monotonic_now_ns());
    }
    if (!release_permit_and_dispatch(waiter.permit_id)) {
        return SLC_ERR_FORK_POISONED;
    }
    if (out_leaf_rc != nullptr) {
        *out_leaf_rc = leaf_rc;
    }
    return SLC_OK;
}

bool ResourceLaneCore::cancel_op_from_api(OpState* op) noexcept {
    if (engine_->is_fork_poisoned()) {
        op->sync_word.fetch_sub(OpState::kCancelStep, std::memory_order_acq_rel);
        return false;
    }

    OpState* batch_head = nullptr;
    OpState* batch_tail = nullptr;
    bool cancelled = false;

    {
        LockGuard lk(mu_);
        if ((op->sync_word.load(std::memory_order_acquire) & OpState::kPhaseMask) ==
            OpState::kPhaseQueued) {
            const uint64_t cause_id = emit_lane_cancel_trigger(
                engine_, SLC_TRACE_PRIM_LANE, obj_id_,
                (op->group != nullptr) ? op->group->obj_id() : 0u,
                op->ordinal, op->trace_ticket_id, op->trace_id,
                SLC_ERR_CANCELLED, SLC_CANCEL_SRC_OP_CANCEL_API);
            cancel_queued_op_locked(op, SLC_ERR_CANCELLED, batch_head, batch_tail,
                                    false, cause_id, SLC_CANCEL_SRC_OP_CANCEL_API);
            drain_fifo_locked(batch_head, batch_tail, false, 0u,
                              SLC_WAKE_REASON_OP_CANCEL_UNBLOCK, cause_id);
            cancelled = true;
        }
    }

    op->sync_word.fetch_sub(OpState::kCancelStep, std::memory_order_acq_rel);

    if (cancelled && batch_head != nullptr) {
        if (!dispatch_op_batch(batch_head, batch_tail)) {
            return false;
        }
    }
    return cancelled;
}

bool ResourceLaneCore::cancel_op_from_group(OpState* op, slc_err_t reason,
                                            OpState*& batch_head, OpState*& batch_tail,
                                            uint64_t cause_id, uint8_t cancel_src) noexcept {
    LockGuard lk(mu_);
    if ((op->sync_word.load(std::memory_order_acquire) & OpState::kPhaseMask) ==
        OpState::kPhaseQueued) {
        cancel_queued_op_locked(op, reason, batch_head, batch_tail,
                                false, cause_id, cancel_src);
        group_drain_pending_ = true;
        return true;
    }
    return false;
}

void ResourceLaneCore::drain_after_group_cancel(OpState*& batch_head,
                                                OpState*& batch_tail,
                                                uint64_t cause_id) noexcept {
    LockGuard lk(mu_);
    if (group_drain_pending_) {
        group_drain_pending_ = false;
        drain_fifo_locked(batch_head, batch_tail, false, 0u,
                          SLC_WAKE_REASON_OP_CANCEL_UNBLOCK, cause_id);
    }
}

void ResourceLaneCore::on_deadline_timer(OpState*& batch_head, OpState*& batch_tail) noexcept {
    LockGuard lk(mu_);
#if defined(SLUICE_ENABLE_TEST_HOOKS)
    if (auto fn = SLUICE_GET_TEST_HOOK(sluice_test_on_lane_deadline_timer_locked); fn != nullptr) {
        fn(this);
    }
#endif
    if (closing_ || engine_->is_closing()) {
        armed_timer_deadline_ms_ = 0u;
        return;
    }
    if (active_deadline_ops_ == 0u) {
        assert(dl_tree_.empty());
        armed_timer_deadline_ms_ = 0u;
        engine_->timer_heap().disarm_target(this, TimerTargetKind::Lane, &timer_heap_idx_);
        return;
    }

    const uint64_t now_ms = monotonic_now_ms();
    bool removed_any = false;
    const OverflowSlotKind overflow_kind =
        token_mode_ ? OverflowSlotKind::TokenLane : OverflowSlotKind::None;

    {
        GroupCancelSnapshotTable::DrainScope snap_scope(cancel_table_, overflow_kind);
        const uint64_t drain_gen = snap_scope.gen;
        uint64_t active_dl_cause_id = 0u;
        uint64_t last_grp_cause_id = 0u;

        /* O(k log Q) expiry pop via DeadlineRbTree min() instead of O(Q) full queue scan */
        while (OpState* op = dl_tree_.min()) {
            if (now_ms < op->deadline_abs_ms) {
                break;
            }
            slc_err_t reason = SLC_OK;
            uint64_t gc = 0u;
            uint8_t gs = SLC_CANCEL_SRC_NONE;
            if (cancel_table_.is_op_cancelled_locked(drain_gen, op, &reason,
                                                     overflow_kind, &gc, &gs)) {
                last_grp_cause_id = gc;
                cancel_queued_op_locked(op, reason, batch_head, batch_tail, false, gc, gs);
            } else {
                if (active_dl_cause_id == 0u) {
                    active_dl_cause_id = emit_lane_cancel_trigger(
                        engine_, SLC_TRACE_PRIM_TIMER, obj_id_,
                        (op->group != nullptr) ? op->group->obj_id() : 0u,
                        op->ordinal, op->trace_ticket_id, op->trace_id,
                        SLC_ERR_DEADLINE_EXCEEDED, SLC_CANCEL_SRC_OP_DEADLINE_ACTIVE);
                }
                SLUICE_USDT_PROBE3(deadline_exceeded, SLC_TRACE_PRIM_LANE, obj_id_,
                                   SLC_CANCEL_SRC_OP_DEADLINE_ACTIVE);
                cancel_queued_op_locked(op, SLC_ERR_DEADLINE_EXCEEDED,
                                        batch_head, batch_tail, true,
                                        active_dl_cause_id, SLC_CANCEL_SRC_OP_DEADLINE_ACTIVE);
            }
            removed_any = true;
        }

        if (removed_any) {
            const uint64_t wake_cid = (active_dl_cause_id != 0u)
                ? active_dl_cause_id
                : last_grp_cause_id;
            drain_fifo_with_gen_locked(drain_gen, batch_head, batch_tail, true, now_ms,
                                       SLC_WAKE_REASON_OP_CANCEL_UNBLOCK, wake_cid);
        }
    }

    OpState* const next_op = dl_tree_.min();
    const uint64_t next_min = (next_op != nullptr) ? next_op->deadline_abs_ms : 0u;

    armed_timer_deadline_ms_ = next_min;
    if (next_min > 0u) {
        engine_->timer_heap().upsert_target_nonblocking(
            this, TimerTargetKind::Lane, next_min, &timer_heap_idx_);
    } else {
        engine_->timer_heap().disarm_target(this, TimerTargetKind::Lane, &timer_heap_idx_);
    }
}

void ResourceLaneCore::on_engine_closing(OpState*& batch_head, OpState*& batch_tail,
                                         uint64_t close_cause_id) noexcept {
    LockGuard lk(mu_);
    closing_ = true;
    armed_timer_deadline_ms_ = 0u;
    if (deadline_mode_ == SLC_DEADLINE_MODE_ACTIVE) {
        engine_->timer_heap().disarm_target(this, TimerTargetKind::Lane, &timer_heap_idx_);
    }
    while (!fast_q_.empty()) {
        cancel_queued_op_locked(fast_q_.head_fifo(), SLC_ERR_ENGINE_CLOSING,
                                batch_head, batch_tail, false,
                                close_cause_id, SLC_CANCEL_SRC_ENGINE_CLOSING);
    }
    while (!slow_q_.empty()) {
        cancel_queued_op_locked(slow_q_.head_fifo(), SLC_ERR_ENGINE_CLOSING,
                                batch_head, batch_tail, false,
                                close_cause_id, SLC_CANCEL_SRC_ENGINE_CLOSING);
    }
    assert(dl_tree_.empty());
}

slc_err_t ResourceLaneCore::destroy() noexcept {
    if (engine_->is_fork_poisoned()) {
        return SLC_ERR_FORK_POISONED;
    }
    if (EngineCore::in_any_worker_thread() || tls_in_any_sluice_callback()) {
        return SLC_ERR_WOULD_DEADLOCK;
    }
    {
        LockGuard lk(mu_);
        if (destroying_) {
            if (platform_thread_id_equal(platform_current_thread_id(), destroyer_tid_)) {
                return SLC_ERR_WOULD_DEADLOCK;
            }
            return SLC_ERR_BUSY;
        }
        if (active_permits_ > 0u || queued_ops_ > 0u ||
            pending_ops_.load(std::memory_order_acquire) > 0u) {
            return SLC_ERR_BUSY;
        }
        destroying_ = true;
        destroyer_tid_ = platform_current_thread_id();
        closing_ = true;
    }
    engine_->unregister_lane(this);
    if (deadline_mode_ == SLC_DEADLINE_MODE_ACTIVE) {
        engine_->timer_heap().cancel_target_sync(this, TimerTargetKind::Lane, &timer_heap_idx_);
        engine_->timer_heap().release_slot();
    }
    if (has_ops_ && ops_.destroy_permit != nullptr) {
        TlsCallbackScope cb_scope;
        for (uint32_t j = capacity_k_; j > 0; --j) {
            ops_.destroy_permit(j - 1u, ops_.user_ctx, permits_[j - 1u].ctx);
            if (engine_->is_fork_poisoned()) {
                return SLC_ERR_FORK_POISONED;
            }
        }
    }
    engine_->release_child_handle();
    delete this;
    return SLC_OK;
}

slc_err_t ResourceLaneCore::set_limit(uint32_t new_active_limit,
                                      uint32_t new_fast_reserve_k) noexcept {
    if (new_active_limit == 0u || new_active_limit > capacity_k_ ||
        new_fast_reserve_k > new_active_limit) {
        return SLC_ERR_INVALID_ARG;
    }
    EngineCore* const eng = engine_;
    if (eng->is_fork_poisoned()) {
        return SLC_ERR_FORK_POISONED;
    }
    const uint64_t entry_fork_gen = fork_guard_generation();

    OpState* batch_head = nullptr;
    OpState* batch_tail = nullptr;
    {
        LockGuard lk(mu_);
        if (closing_ || eng->is_closing()) {
            return SLC_ERR_ENGINE_CLOSING;
        }
        if (new_active_limit == active_limit_k_ &&
            new_fast_reserve_k == fast_reserve_k_) {
            return SLC_OK;
        }
        active_limit_k_ = new_active_limit;
        fast_reserve_k_ = new_fast_reserve_k;
        SLUICE_USDT_PROBE3(lane_limit_changed, obj_id_, active_limit_k_, fast_reserve_k_);
        stat_limit_pair_.store(pack_lane_limits(active_limit_k_, fast_reserve_k_),
                               std::memory_order_release);
        drain_fifo_locked(batch_head, batch_tail, false, 0u,
                          SLC_WAKE_REASON_LANE_SET_LIMIT, 0u);
    }

    /* WC-MC1 / MC-D5: NEVER dereference `this` or `eng` after unlocking mu_ / dispatching callbacks. */
    if (batch_head != nullptr) {
        if (!dispatch_op_batch(batch_head, batch_tail)) {
            return SLC_ERR_FORK_POISONED;
        }
        return (fork_guard_generation() != entry_fork_gen) ? SLC_ERR_FORK_POISONED : SLC_OK;
    }
    return SLC_OK;
}

slc_err_t ResourceLaneCore::get_stats(slc_lane_stats_t& out) const noexcept {
    if (engine_->is_fork_poisoned()) {
        return SLC_ERR_FORK_POISONED;
    }
    const uint64_t lim_pair = stat_limit_pair_.load(std::memory_order_acquire);
    out.capacity_k = capacity_k_;
    out.active_limit_k = static_cast<uint32_t>(lim_pair & UINT64_C(0xFFFFFFFF));
    out.fast_reserve_k = static_cast<uint32_t>(lim_pair >> 32);
    out.reserved1 = 0u;
    out.active_permits = stat_active_permits_.load(std::memory_order_relaxed);
    out.reserved0 = 0u;
    out.queued_fast = stat_queued_fast_.load(std::memory_order_relaxed);
    out.queued_slow = stat_queued_slow_.load(std::memory_order_relaxed);
    out.total_runs = stat_total_runs_.load(std::memory_order_relaxed);
    out.total_cancellations = stat_total_cancellations_.load(std::memory_order_relaxed);
    out.total_overloaded = stat_total_overloaded_.load(std::memory_order_relaxed);
    out.total_deadline_expired = stat_total_deadline_expired_.load(std::memory_order_relaxed);
    return SLC_OK;
}

slc_err_t ResourceLaneCore::get_latency(slc_latency_hist_t* out_wait,
                                        slc_latency_hist_t* out_exec) const noexcept {
    if (engine_->is_fork_poisoned()) {
        return SLC_ERR_FORK_POISONED;
    }
    if (track_latency_) {
        if (out_wait != nullptr) {
            wait_hist_.snapshot(*out_wait);
        }
        if (out_exec != nullptr) {
            if (exec_hist_shards_ != nullptr && exec_hist_shard_count_ > 0u) {
                exec_hist_shards_[0].hist.snapshot(*out_exec);
                for (uint32_t i = 1u; i < exec_hist_shard_count_; ++i) {
                    exec_hist_shards_[i].hist.accumulate_into(*out_exec);
                }
            } else {
                exec_hist_.snapshot(*out_exec);
            }
        }
    }
    return SLC_OK;
}

} // namespace core
} // namespace sluice
