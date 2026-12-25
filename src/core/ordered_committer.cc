#include "core/ordered_committer.h"

#include "core/abi_utils.h"
#include "core/internal_helpers.h"
#include "core/priority_pool.h"
#include "core/test_hooks.h"
#include "core/timer_heap.h"
#include "core/usdt_probes.h"
#include "core/worker_slot.h"

#include <algorithm>
#include <cassert>
#include <cstddef>
#include <new>

#if defined(SLUICE_ENABLE_TEST_HOOKS)
SLUICE_DECLARE_TEST_HOOK(void, sluice_test_on_committer_before_post, (void))
SLUICE_DECLARE_TEST_HOOK(void, sluice_test_on_committer_wait_enter, (void))
SLUICE_DECLARE_TEST_HOOK(void, sluice_test_on_committer_drain_ready_before_sink, (void))
SLUICE_DECLARE_TEST_HOOK(void, sluice_test_on_committer_after_arm_before_post, (void))
#endif

namespace sluice {
namespace core {

namespace {

inline uint32_t saturate_u32(uint64_t v) noexcept {
    return (v > UINT32_MAX) ? UINT32_MAX : static_cast<uint32_t>(v);
}

[[nodiscard]] bool enqueue_cq_node_batch_offlock(CqNode* head) noexcept {
    CqNode* cur = head;
    while (cur != nullptr) {
        CqLink* next_link = cur->link.next.load(std::memory_order_relaxed);
        cur->link.next.store(nullptr, std::memory_order_relaxed);
        auto* cq = static_cast<CompletionQueueCore*>(cur->aux_ptr);
        cur->aux_ptr = nullptr;
        assert(cq != nullptr);
        if (!cq->enqueue_link(&cur->link)) {
            return false;
        }
        cur = (next_link != nullptr) ? reinterpret_cast<CqNode*>(next_link) : nullptr;
    }
    return true;
}

constexpr size_t kCommitterOptsBoundaries[] = {
    offsetof(slc_committer_options_t, abi_version) + sizeof(uint32_t),
    offsetof(slc_committer_options_t, total_items) + sizeof(uint64_t),
    offsetof(slc_committer_options_t, max_reorder_window) + sizeof(uint32_t),
    offsetof(slc_committer_options_t, drain_mode) + sizeof(uint32_t),
    offsetof(slc_committer_options_t, sink_fn) + sizeof(slc_commit_sink64_fn_t),
    offsetof(slc_committer_options_t, destroy_artifact) + sizeof(void (*)(void*)),
    offsetof(slc_committer_options_t, sink_ctx) + sizeof(void*),
    offsetof(slc_committer_options_t, ready_cq_or_null) + sizeof(slc_cq_t),
    offsetof(slc_committer_options_t, ready_node_or_null) + sizeof(slc_cq_node_t*),
    offsetof(slc_committer_options_t, ready_user_ctx) + sizeof(void*),
    offsetof(slc_committer_options_t, ready_user_tag) + sizeof(uint64_t),
    offsetof(slc_committer_options_t, flags) + sizeof(uint32_t),
    offsetof(slc_committer_options_t, reserved0) + sizeof(uint32_t),          /* 88B/64B (SLUICE_1.5) */
    offsetof(slc_committer_options_t, max_window_watches) + sizeof(uint32_t), /* 92B/68B */
    sizeof(slc_committer_options_t),                                          /* 96B/72B (SLUICE_1.9) */
};

inline void emit_committer_trace(EngineCore* engine,
                                 uint32_t mask_bit,
                                 uint8_t kind,
                                 uint32_t comm_obj_id,
                                 uint64_t ord64,
                                 uint64_t ticket_id,
                                 uint64_t cause_id,
                                 slc_err_t status_code,
                                 uint8_t wait_reason,
                                 uint8_t wake_reason,
                                 uint8_t cancel_src,
                                 uint32_t drain_mode) noexcept {
    if (!engine->trace_enabled(mask_bit)) {
        return;
    }
    slc_trace_event_t ev{};
    ev.ts_ns = monotonic_now_ns();
    ev.ticket_id = ticket_id;
    ev.cause_id = cause_id;
    ev.trace_id = ord64;
    uint8_t flags = SLC_TRACE_FLAG_ORD64_IN_TRACE_ID;
    ev.ordinal = trace_saturate_ord32(ord64, flags);
    ev.obj_id = comm_obj_id;
    ev.status_code = status_code;
    ev.kind = kind;
    ev.primitive = SLC_TRACE_PRIM_COMMITTER;
    ev.wait_reason = wait_reason;
    ev.wake_reason = wake_reason;
    ev.cancel_source = cancel_src;
    ev.lane_cls = 0xFFu;
    ev.prio = (drain_mode == SLC_COMMITTER_DRAIN_ENGINE_P0) ? SLC_PRIO_P0_EGRESS : 0xFFu;
    ev.flags = flags;
    engine->trace_emit(ev);
}

inline uint64_t emit_committer_cancel_trigger(EngineCore* engine,
                                              uint32_t comm_obj_id,
                                              uint64_t ord64,
                                              uint64_t ticket_id,
                                              slc_err_t status_code,
                                              uint8_t cancel_src,
                                              uint32_t drain_mode) noexcept {
    if (!engine->trace_enabled(SLC_TRACE_MASK_CANCEL)) {
        return 0u;
    }
    const uint64_t cause_id = engine->trace_next_cause_id();
    emit_committer_trace(engine, SLC_TRACE_MASK_CANCEL, SLC_TRACE_EV_CANCEL_TRIGGER,
                         comm_obj_id, ord64, ticket_id, cause_id, status_code,
                         SLC_WAIT_REASON_NONE, SLC_WAKE_REASON_NONE, cancel_src, drain_mode);
    return cause_id;
}

} // namespace

size_t OrderedCommitterCore::compute_slot_cap(uint32_t window_size) noexcept {
    if (window_size == 0u) {
        return 0u;
    }
    const size_t target = static_cast<size_t>(window_size);
    size_t cap = 1u;
    while (cap < target) {
        if (cap > (SIZE_MAX / 2u)) {
            return 0u;
        }
        cap <<= 1u;
    }
    if (cap > (SIZE_MAX / sizeof(Slot))) {
        return 0u;
    }
    return cap;
}

OrderedCommitterCore::OrderedCommitterCore(
    EngineCore* engine, uint32_t obj_id, uint64_t total_items, uint32_t window_size,
    size_t slot_cap, uint32_t drain_mode, bool unbounded,
    slc_commit_sink_fn_t sink_fn32, slc_commit_sink64_fn_t sink_fn64,
    void (*destroy_artifact)(void*), void* sink_ctx,
    CompletionQueueCore* ready_cq, slc_cq_node_t* ready_node_raw,
    void* ready_user_ctx, uint64_t ready_user_tag,
    uint32_t watch_cap, uint32_t watch_tag) noexcept
    : engine_(engine),
      obj_id_(obj_id),
      slot_cap_(slot_cap),
      slot_mask_(static_cast<uint64_t>(slot_cap - 1u)),
      window_size_(window_size),
      drain_mode_(drain_mode),
      unbounded_(unbounded),
      sink_fn32_(sink_fn32),
      sink_fn64_(sink_fn64),
      destroy_artifact_(destroy_artifact),
      sink_ctx_(sink_ctx),
      ready_cq_(ready_cq),
      ready_node_raw_(ready_node_raw),
      ready_user_ctx_(ready_user_ctx),
      ready_user_tag_(ready_user_tag),
      watch_cap_(watch_cap),
      watch_tag_(watch_tag),
      total_items_(total_items),
      finished_(!unbounded) {
    assert(slot_cap_ >= static_cast<size_t>(window_size_) &&
           (slot_cap_ & (slot_cap_ - 1u)) == 0u);
    assert(watch_cap_ >= 1u && watch_cap_ <= kMaxWindowWatches);
    stat_total_items_64_.store(total_items_, std::memory_order_relaxed);
    stat_finished_.store(finished_ ? 1u : 0u, std::memory_order_release);
}

void OrderedCommitterCore::init_watch_slots() noexcept {
    assert(watch_slots_ != nullptr && watch_cap_ >= 1u);
    for (uint32_t i = 0u; i < watch_cap_; ++i) {
        watch_slots_[i].active = false;
        watch_slots_[i].watch_next_advance = false;
        watch_slots_[i].gen = initial_token_gen(watch_tag_, i);
        watch_slots_[i].next_free = (i + 1u < watch_cap_) ? (i + 1u) : kInvalidWatchSlot;
        watch_slots_[i].prev_active = kInvalidWatchSlot;
        watch_slots_[i].next_active = kInvalidWatchSlot;
        watch_slots_[i].target_ord = 0u;
        watch_slots_[i].cq = nullptr;
        watch_slots_[i].node = nullptr;
        watch_slots_[i].user_ctx = nullptr;
        watch_slots_[i].user_tag = 0u;
    }
    watch_free_head_ = 0u;
    watch_next_adv_head_ = kInvalidWatchSlot;
    watch_ord_head_ = kInvalidWatchSlot;
    active_watch_count_ = 0u;
    active_ord_watch_count_ = 0u;
    min_watch_ord_ = UINT64_MAX;
    max_watch_ord_ = 0u;
}

void OrderedCommitterCore::link_active_watch_locked(uint32_t idx, bool next_adv) noexcept {
    uint32_t& head = next_adv ? watch_next_adv_head_ : watch_ord_head_;
    WatchSlot& s = watch_slots_[idx];
    s.prev_active = kInvalidWatchSlot;
    s.next_active = head;
    if (head != kInvalidWatchSlot) {
        watch_slots_[head].prev_active = idx;
    }
    head = idx;
}

void OrderedCommitterCore::unlink_active_watch_locked(uint32_t idx, bool next_adv) noexcept {
    uint32_t& head = next_adv ? watch_next_adv_head_ : watch_ord_head_;
    WatchSlot& s = watch_slots_[idx];
    if (s.prev_active != kInvalidWatchSlot) {
        watch_slots_[s.prev_active].next_active = s.next_active;
    } else {
        assert(head == idx);
        head = s.next_active;
    }
    if (s.next_active != kInvalidWatchSlot) {
        watch_slots_[s.next_active].prev_active = s.prev_active;
    }
    s.prev_active = kInvalidWatchSlot;
    s.next_active = kInvalidWatchSlot;
}

OrderedCommitterCore::~OrderedCommitterCore() noexcept {
    static_assert(std::is_standard_layout<OrderedCommitterCore>::value,
                  "OrderedCommitterCore must remain standard-layout for offsetof layout verification");
    static_assert(alignof(OrderedCommitterCore) >= kCacheLineBytes,
                  "OrderedCommitterCore must be aligned to kCacheLineBytes");
    static_assert(offsetof(OrderedCommitterCore, mu_) >= kCacheLineBytes &&
                  (offsetof(OrderedCommitterCore, mu_) % kCacheLineBytes) == 0u,
                  "OrderedCommitterCore Zone 1 (mu_) must be isolated from Zone 0");
    static_assert(offsetof(OrderedCommitterCore, stat_total_items_64_) >=
                  offsetof(OrderedCommitterCore, mu_) + kCacheLineBytes &&
                  (offsetof(OrderedCommitterCore, stat_total_items_64_) % kCacheLineBytes) == 0u,
                  "OrderedCommitterCore Zone 2 (stat_*) must be isolated from Zone 1");
    static_assert(offsetof(OrderedCommitterCore, drain_task_node_) >=
                  offsetof(OrderedCommitterCore, stat_total_items_64_) + kCacheLineBytes &&
                  (offsetof(OrderedCommitterCore, drain_task_node_) % kCacheLineBytes) == 0u,
                  "OrderedCommitterCore Zone 3 (drain_task_node_) must be isolated from Zone 2");
    assert(window_watch_node_ == nullptr && window_watch_cq_ == nullptr);
    assert(active_watch_count_ == 0u);
    assert(active_ord_watch_count_ == 0u);
    assert(watch_next_adv_head_ == kInvalidWatchSlot);
    assert(watch_ord_head_ == kInvalidWatchSlot);
    if (watch_slots_ != nullptr && watch_slots_ != inline_watch_slots_) {
        delete[] watch_slots_;
    }
    watch_slots_ = nullptr;
    delete[] slots_;
    slots_ = nullptr;
}

slc_err_t OrderedCommitterCore::publish_to_engine_and_out(
    EngineCore* engine, OrderedCommitterCore* comm,
    CompletionQueueCore* ready_cq, OrderedCommitterCore** out) noexcept {
    engine->add_child_handle();
    const slc_err_t reg_rc = engine->register_committer(comm);
    if (reg_rc != SLC_OK) {
        engine->release_child_handle();
        if (ready_cq != nullptr) {
            ready_cq->release_binding();
        }
        delete comm;
        return reg_rc;
    }
    *out = comm;
    return SLC_OK;
}

slc_err_t OrderedCommitterCore::create(EngineCore* engine, uint32_t total_items,
                                       uint32_t max_reorder_window, slc_commit_sink_fn_t sink_fn,
                                       void (*destroy_artifact)(void*), void* sink_ctx,
                                       OrderedCommitterCore** out) noexcept {
    if (out != nullptr) {
        *out = nullptr;
    }
    if (engine == nullptr || out == nullptr || total_items == 0u ||
        max_reorder_window == 0u || sink_fn == nullptr) {
        return SLC_ERR_INVALID_ARG;
    }
    if (engine->is_fork_poisoned()) {
        return SLC_ERR_FORK_POISONED;
    }
    if (engine->is_closing()) {
        return SLC_ERR_ENGINE_CLOSING;
    }

    const uint32_t win = std::min(total_items, max_reorder_window);
    const size_t slot_cap = compute_slot_cap(win);
    if (slot_cap == 0u) {
        return SLC_ERR_NO_MEM;
    }
    const uint32_t obj_id = engine->alloc_obj_id();
    const uint32_t watch_tag = compute_nonzero_token_tag(obj_id);
    auto* comm = new (std::nothrow) OrderedCommitterCore(
        engine, obj_id, static_cast<uint64_t>(total_items), win, slot_cap,
        SLC_COMMITTER_DRAIN_ENGINE_P0, /*unbounded=*/false,
        sink_fn, nullptr, destroy_artifact, sink_ctx,
        nullptr, nullptr, nullptr, 0u,
        kInlineWatchSlots, watch_tag);
    if (comm == nullptr) {
        return SLC_ERR_NO_MEM;
    }
    comm->watch_slots_ = comm->inline_watch_slots_;
    comm->init_watch_slots();
    comm->slots_ = new (std::nothrow) Slot[slot_cap];
    if (comm->slots_ == nullptr) {
        delete comm;
        return SLC_ERR_NO_MEM;
    }
    const slc_err_t init_rc = EngineCore::task_node_init(
        &comm->drain_task_node_, sizeof(comm->drain_task_node_));
    if (init_rc != SLC_OK) {
        delete comm;
        return init_rc;
    }
    return publish_to_engine_and_out(engine, comm, nullptr, out);
}

slc_err_t OrderedCommitterCore::create_ex(EngineCore* engine,
                                          const slc_committer_options_t* opts,
                                          OrderedCommitterCore** out) noexcept {
    if (out != nullptr) {
        *out = nullptr;
    }
    if (engine == nullptr || opts == nullptr || out == nullptr) {
        return SLC_ERR_INVALID_ARG;
    }
    slc_committer_options_t local_opts{};
    local_opts.struct_size = static_cast<uint32_t>(sizeof(local_opts));
    local_opts.abi_version = SLC_ABI_VERSION_1_5;
    if (!copy_versioned_input_struct(opts, local_opts, kCommitterOptsBoundaries)) {
        return SLC_ERR_ABI_MISMATCH;
    }
    if (local_opts.max_reorder_window == 0u || local_opts.sink_fn == nullptr ||
        local_opts.drain_mode > SLC_COMMITTER_DRAIN_MANUAL_PULL ||
        local_opts.flags != 0u || local_opts.reserved0 != 0u ||
        local_opts.reserved1 != 0u || local_opts.max_window_watches > kMaxWindowWatches) {
        return SLC_ERR_INVALID_ARG;
    }
    if ((local_opts.ready_cq_or_null == nullptr) != (local_opts.ready_node_or_null == nullptr)) {
        return SLC_ERR_INVALID_ARG;
    }
    if (local_opts.ready_cq_or_null == nullptr &&
        (local_opts.ready_user_ctx != nullptr || local_opts.ready_user_tag != 0u)) {
        return SLC_ERR_INVALID_ARG;
    }
    if (local_opts.drain_mode == SLC_COMMITTER_DRAIN_ENGINE_P0 &&
        local_opts.ready_cq_or_null != nullptr) {
        return SLC_ERR_INVALID_ARG;
    }

    auto* const ready_cq = reinterpret_cast<CompletionQueueCore*>(local_opts.ready_cq_or_null);
    if (engine->is_fork_poisoned() || (ready_cq != nullptr && ready_cq->is_fork_poisoned())) {
        return SLC_ERR_FORK_POISONED;
    }
    if (ready_cq != nullptr) {
        if ((reinterpret_cast<uintptr_t>(local_opts.ready_node_or_null) % alignof(CqNode)) != 0u) {
            return SLC_ERR_INVALID_ARG;
        }
        auto* const rn = std::launder(reinterpret_cast<CqNode*>(local_opts.ready_node_or_null->storage));
        const uint32_t st = rn->link.state.load(std::memory_order_acquire);
        if (st == CompletionQueueCore::kArmed) {
            return SLC_ERR_BUSY;
        }
        if (st != CompletionQueueCore::kIdle) {
            return SLC_ERR_INVALID_ARG;
        }
        if (ready_cq->is_closed()) {
            return SLC_ERR_ENGINE_CLOSING;
        }
    }
    if (engine->is_closing()) {
        return SLC_ERR_ENGINE_CLOSING;
    }

    const bool unbounded = (local_opts.total_items == 0u);
    const uint32_t win = unbounded
        ? local_opts.max_reorder_window
        : static_cast<uint32_t>(std::min<uint64_t>(local_opts.total_items, local_opts.max_reorder_window));
    const size_t slot_cap = compute_slot_cap(win);
    if (slot_cap == 0u) {
        return SLC_ERR_NO_MEM;
    }
    const uint32_t watch_cap = (local_opts.max_window_watches == 0u)
        ? kInlineWatchSlots
        : local_opts.max_window_watches;
    const uint32_t obj_id = engine->alloc_obj_id();
    const uint32_t watch_tag = compute_nonzero_token_tag(obj_id);

    auto* comm = new (std::nothrow) OrderedCommitterCore(
        engine, obj_id, local_opts.total_items, win, slot_cap, local_opts.drain_mode, unbounded,
        nullptr, local_opts.sink_fn, local_opts.destroy_artifact, local_opts.sink_ctx,
        ready_cq, local_opts.ready_node_or_null,
        local_opts.ready_user_ctx, local_opts.ready_user_tag,
        watch_cap, watch_tag);
    if (comm == nullptr) {
        return SLC_ERR_NO_MEM;
    }
    if (watch_cap <= kInlineWatchSlots) {
        comm->watch_slots_ = comm->inline_watch_slots_;
    } else {
        comm->watch_slots_ = new (std::nothrow) WatchSlot[watch_cap];
        if (comm->watch_slots_ == nullptr) {
            delete comm;
            return SLC_ERR_NO_MEM;
        }
    }
    comm->init_watch_slots();
    comm->slots_ = new (std::nothrow) Slot[slot_cap];
    if (comm->slots_ == nullptr) {
        delete comm;
        return SLC_ERR_NO_MEM;
    }
    if (local_opts.drain_mode == SLC_COMMITTER_DRAIN_ENGINE_P0) {
        const slc_err_t init_rc = EngineCore::task_node_init(
            &comm->drain_task_node_, sizeof(comm->drain_task_node_));
        if (init_rc != SLC_OK) {
            delete comm;
            return init_rc;
        }
    }
    if (ready_cq != nullptr && !ready_cq->try_add_binding()) {
        delete comm;
        return SLC_ERR_ENGINE_CLOSING;
    }
    return publish_to_engine_and_out(engine, comm, ready_cq, out);
}

bool OrderedCommitterCore::is_stream_complete_locked() const noexcept {
    return finished_ && next_commit_ord_ >= total_items_;
}

slc_err_t OrderedCommitterCore::compute_done_ec_locked() const noexcept {
    if (failed_) {
        return err_;
    }
    if (closing_ && !is_stream_complete_locked()) {
        return SLC_ERR_ENGINE_CLOSING;
    }
    return SLC_OK;
}

CqNode* OrderedCommitterCore::take_notify_if_done_locked(CompletionQueueCore** out_cq) noexcept {
    if (done_ && notify_node_ != nullptr) {
        CqNode* n = notify_node_;
        CompletionQueueCore* cq = notify_cq_;
        n->link.kind = SLC_CQ_EVENT_COMMITTER_DONE;
        n->op_ec = static_cast<int32_t>(compute_done_ec_locked());
        n->leaf_rc = static_cast<int32_t>(SLC_OK);
        n->user_ctx = notify_ctx_;
        n->user_tag = notify_tag_;
        n->aux_ptr = cq;
        notify_node_ = nullptr;
        notify_cq_ = nullptr;
        notify_ctx_ = nullptr;
        notify_tag_ = 0u;
        if (out_cq != nullptr) {
            *out_cq = cq;
        }
        return n;
    }
    return nullptr;
}

CqNode* OrderedCommitterCore::take_window_watch_locked(
    slc_err_t ec, CompletionQueueCore** out_cq) noexcept {
    if (window_watch_node_ != nullptr) {
        CqNode* n = window_watch_node_;
        CompletionQueueCore* cq = window_watch_cq_;
        n->link.kind = SLC_CQ_EVENT_COMMITTER_WINDOW;
        n->op_ec = static_cast<int32_t>(ec);
        n->leaf_rc = static_cast<int32_t>(SLC_OK);
        n->user_ctx = window_watch_ctx_;
        n->user_tag = window_watch_tag_;
        n->aux_ptr = cq;
        window_watch_node_ = nullptr;
        window_watch_cq_ = nullptr;
        window_watch_ctx_ = nullptr;
        window_watch_tag_ = 0u;
        window_watch_ord_ = 0u;
        if (out_cq != nullptr) {
            *out_cq = cq;
        }
        return n;
    }
    return nullptr;
}

void OrderedCommitterCore::take_triggered_watches_locked(
    bool terminal, slc_err_t terminal_ec,
    CqNode*& batch_head, CqNode*& batch_tail) noexcept {
    if (active_watch_count_ == 0u) {
        return;
    }

    const uint64_t window_end =
        saturating_add_u64(next_commit_ord_, static_cast<uint64_t>(window_size_));
    const bool can_prune_ord =
        !terminal &&
        (!finished_ || max_watch_ord_ < total_items_) &&
        min_watch_ord_ >= window_end;

    if (watch_next_adv_head_ == kInvalidWatchSlot && can_prune_ord) {
        return;
    }

    auto retire_watch_locked = [&](uint32_t idx, WatchSlot& s, slc_err_t ec) noexcept {
        CqNode* const n = s.node;
        n->link.kind = SLC_CQ_EVENT_COMMITTER_WINDOW;
        n->op_ec = static_cast<int32_t>(ec);
        n->leaf_rc = static_cast<int32_t>(SLC_OK);
        n->user_ctx = s.user_ctx;
        n->user_tag = s.user_tag;
        n->aux_ptr = s.cq;
        n->link.next.store(nullptr, std::memory_order_relaxed);
        if (batch_tail != nullptr) {
            batch_tail->link.next.store(&n->link, std::memory_order_relaxed);
        } else {
            batch_head = n;
        }
        batch_tail = n;

        const bool was_next_adv = s.watch_next_advance;
        unlink_active_watch_locked(idx, was_next_adv);
        s.active = false;
        s.watch_next_advance = false;
        s.target_ord = 0u;
        s.cq = nullptr;
        s.node = nullptr;
        s.user_ctx = nullptr;
        s.user_tag = 0u;
        s.gen = next_nonzero_token_gen(s.gen);
        s.next_free = watch_free_head_;
        watch_free_head_ = idx;
        --active_watch_count_;
        if (!was_next_adv) {
            assert(active_ord_watch_count_ > 0u);
            --active_ord_watch_count_;
        }
    };

    for (uint32_t idx = watch_next_adv_head_; idx != kInvalidWatchSlot; ) {
        WatchSlot& s = watch_slots_[idx];
        const uint32_t next = s.next_active;
        assert(s.active && s.watch_next_advance);
        if (terminal) {
            retire_watch_locked(idx, s, terminal_ec);
        } else if (next_commit_ord_ > s.target_ord) {
            retire_watch_locked(idx, s, SLC_OK);
        }
        idx = next;
    }

    if (active_ord_watch_count_ > 0u && !can_prune_ord) {
        uint64_t new_min = UINT64_MAX;
        uint64_t new_max = 0u;
        for (uint32_t idx = watch_ord_head_; idx != kInvalidWatchSlot; ) {
            WatchSlot& s = watch_slots_[idx];
            const uint32_t next = s.next_active;
            assert(s.active && !s.watch_next_advance);
            bool fire = false;
            slc_err_t ec = SLC_OK;
            if (terminal) {
                fire = true;
                if (finished_ && s.target_ord >= total_items_ && !failed_ && !closing_) {
                    ec = SLC_ERR_INVALID_ARG;
                } else {
                    ec = terminal_ec;
                }
            } else if (finished_ && s.target_ord >= total_items_) {
                fire = true;
                ec = SLC_ERR_INVALID_ARG;
            } else if (s.target_ord < next_commit_ord_ ||
                       (s.target_ord - next_commit_ord_) < static_cast<uint64_t>(window_size_)) {
                fire = true;
                ec = SLC_OK;
            }
            if (fire) {
                retire_watch_locked(idx, s, ec);
            } else {
                if (s.target_ord < new_min) {
                    new_min = s.target_ord;
                }
                if (s.target_ord > new_max) {
                    new_max = s.target_ord;
                }
            }
            idx = next;
        }
        min_watch_ord_ = new_min;
        max_watch_ord_ = new_max;
    }
}

CqNode* OrderedCommitterCore::try_arm_ready_notify_locked(CompletionQueueCore** out_cq) noexcept {
    if (ready_cq_ == nullptr || ready_node_raw_ == nullptr || failed_ || closing_ || done_) {
        return nullptr;
    }
    CqNode* n = nullptr;
    if (CompletionQueueCore::arm_cq_node(ready_node_raw_, &n) != SLC_OK) {
        return nullptr;
    }
    if (!ready_cq_->try_add_binding()) {
        n->link.state.store(CompletionQueueCore::kIdle, std::memory_order_release);
        return nullptr;
    }
    n->link.kind = SLC_CQ_EVENT_COMMITTER_READY;
    n->op_ec = static_cast<int32_t>(SLC_OK);
    n->leaf_rc = static_cast<int32_t>(SLC_OK);
    n->user_ctx = ready_user_ctx_;
    n->user_tag = ready_user_tag_;
    n->aux_ptr = nullptr;
    *out_cq = ready_cq_;
    return n;
}

slc_err_t OrderedCommitterCore::submit(uint32_t ordinal, void* artifact) noexcept {
    return submit_impl(static_cast<uint64_t>(ordinal), artifact, /*allow_wait=*/true);
}

slc_err_t OrderedCommitterCore::try_submit(uint64_t ordinal, void* artifact) noexcept {
    return submit_impl(ordinal, artifact, /*allow_wait=*/false);
}

slc_err_t OrderedCommitterCore::complete_batch(const slc_committer_batch_item_t* items,
                                               size_t count,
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
    if (engine_->is_fork_poisoned()) {
        return SLC_ERR_FORK_POISONED;
    }
    if ((tls_thread_context_flags() & SLC_THREAD_CTX_IN_WAKE_FN) != 0u) {
        return SLC_ERR_WOULD_DEADLOCK;
    }

    size_t submitted = 0u;
    slc_err_t ret_rc = SLC_OK;
    CqNode* ready_node = nullptr;
    CompletionQueueCore* ready_cq = nullptr;
    {
        LockGuard lk(mu_);
        auto check_admit_locked = [&](uint64_t ord64) noexcept -> slc_err_t {
            if (ord64 == UINT64_MAX) {
                return SLC_ERR_INVALID_ARG;
            }
            if (failed_) {
                return (err_ == SLC_ERR_FORK_POISONED) ? SLC_ERR_INTERNAL : err_;
            }
            if (closing_ || engine_->is_closing()) {
                return SLC_ERR_ENGINE_CLOSING;
            }
            if (finished_ && ord64 >= total_items_) {
                return SLC_ERR_INVALID_ARG;
            }
            if (ord64 < next_commit_ord_ || (in_flight_ && ord64 == in_flight_ord_)) {
                return SLC_ERR_INVALID_ARG;
            }
            if ((ord64 - next_commit_ord_) >= static_cast<uint64_t>(window_size_)) {
                return SLC_ERR_BUSY;
            }
            const size_t idx = static_cast<size_t>(ord64 & slot_mask_);
            if (slots_[idx].present) {
                return SLC_ERR_INVALID_ARG;
            }
            return SLC_OK;
        };

        for (size_t i = 0u; i < count; ++i) {
            const uint64_t ord64 = items[i].ordinal;
            void* const artifact = items[i].artifact;
            const slc_err_t admit_rc = check_admit_locked(ord64);
            if (admit_rc != SLC_OK) {
                ret_rc = admit_rc;
                break;
            }
            if (drain_mode_ == SLC_COMMITTER_DRAIN_ENGINE_P0 &&
                ord64 == next_commit_ord_ && !drain_scheduled_) {
                TaskNode* tn = nullptr;
                const slc_err_t arm_rc = EngineCore::arm_task_node(&drain_task_node_, &tn);
                if (arm_rc != SLC_OK || tn == nullptr) {
                    ret_rc = SLC_ERR_INTERNAL;
                    break;
                }
                const slc_err_t post_rc = engine_->post_armed_node(
                    tn, SLC_PRIO_P0_EGRESS, SLC_LANE_FAST,
                    &OrderedCommitterCore::drain_entry, this, nullptr, nullptr, 0u,
                    true, false, nullptr, 0u);
                if (post_rc != SLC_OK) {
                    ret_rc = post_rc;
                    break;
                }
                drain_scheduled_ = true;
            }

            const size_t slot_idx = static_cast<size_t>(ord64 & slot_mask_);
            slots_[slot_idx].present = true;
            slots_[slot_idx].artifact = artifact;
            ++buffered_items_;
            stat_buffered_items_.store(buffered_items_, std::memory_order_relaxed);
            if (ord64 + 1u > max_accepted_total_) {
                max_accepted_total_ = ord64 + 1u;
            }
            if (ord64 > next_commit_ord_ && engine_->trace_enabled(SLC_TRACE_MASK_COMMITTER)) {
                emit_committer_trace(engine_, SLC_TRACE_MASK_COMMITTER,
                                     SLC_TRACE_EV_WAITING, obj_id_, ord64,
                                     engine_->trace_next_ticket_id(), 0u, SLC_OK,
                                     SLC_WAIT_REASON_COMMITTER_REORDER_GAP,
                                     SLC_WAKE_REASON_NONE, SLC_CANCEL_SRC_NONE, drain_mode_);
            }
            ++submitted;
        }

        if (submitted > 0u && drain_mode_ == SLC_COMMITTER_DRAIN_MANUAL_PULL && !drain_active_) {
            const size_t head_idx = static_cast<size_t>(next_commit_ord_ & slot_mask_);
            if (slots_[head_idx].present) {
                ready_node = try_arm_ready_notify_locked(&ready_cq);
            }
        }
    }

    if (out_submitted != nullptr) {
        *out_submitted = submitted;
    }
    if (ready_node != nullptr) {
        assert(ready_cq != nullptr);
        if (!ready_cq->enqueue_link(&ready_node->link)) {
            return SLC_ERR_FORK_POISONED;
        }
    }
    return ret_rc;
}

slc_err_t OrderedCommitterCore::submit_impl(uint64_t ord64, void* artifact, bool allow_wait) noexcept {
    if (engine_->is_fork_poisoned()) {
        return SLC_ERR_FORK_POISONED;
    }
    if (ord64 == UINT64_MAX) {
        return SLC_ERR_INVALID_ARG;
    }
    if (allow_wait && tls_in_any_sluice_callback()) {
        return SLC_ERR_WOULD_DEADLOCK;
    }

    CqNode* ready_node = nullptr;
    CompletionQueueCore* ready_cq = nullptr;
    {
        UniqueLock lk(mu_);
        if (allow_wait) {
            const bool on_drain_cb_thread =
                drain_cb_active_ && platform_thread_id_equal(platform_current_thread_id(), drain_tid_);
            /* Always pass requires_p0=true (BOTH ENGINE_P0 and MANUAL_PULL) so a full-window
             * blocking submit() NEVER parks the last unblocked worker of its Engine. */
            BlockedWorkerScope block_scope(EngineCore::current_worker_engine(), true);
            uint64_t wait_ticket_id = 0u;
            bool emitted_waiting = false;
            while (!failed_ && !closing_ &&
                   (!finished_ || ord64 < total_items_) &&
                   ord64 >= next_commit_ord_ &&
                   (ord64 - next_commit_ord_) >= window_size_) {
                if (on_drain_cb_thread) {
                    return SLC_ERR_WOULD_DEADLOCK;
                }
                if (EngineCore::in_any_worker_thread() && !engine_->in_worker_thread()) {
                    return SLC_ERR_WOULD_DEADLOCK;
                }
                if (!block_scope.enter_if_needed()) {
                    return SLC_ERR_WOULD_DEADLOCK;
                }
                if (!emitted_waiting && engine_->trace_enabled(SLC_TRACE_MASK_COMMITTER)) {
                    emitted_waiting = true;
                    wait_ticket_id = engine_->trace_next_ticket_id();
                    emit_committer_trace(engine_, SLC_TRACE_MASK_COMMITTER,
                                         SLC_TRACE_EV_WAITING, obj_id_, ord64, wait_ticket_id,
                                         0u, SLC_PENDING, SLC_WAIT_REASON_COMMITTER_WINDOW,
                                         SLC_WAKE_REASON_NONE, SLC_CANCEL_SRC_NONE, drain_mode_);
                }
                ++window_waiters_;
#if defined(SLUICE_ENABLE_TEST_HOOKS)
                if (auto fn = SLUICE_GET_TEST_HOOK(sluice_test_on_committer_wait_enter); fn != nullptr) {
                    fn();
                }
#endif
                window_cv_.wait(mu_);
                --window_waiters_;
                if (window_waiters_ == 0u && done_waiters_ == 0u && (closing_ || destroying_)) {
                    done_cv_.notify_all();
                }
            }
            if (emitted_waiting) {
                if (failed_) {
                    emit_committer_trace(engine_, SLC_TRACE_MASK_COMMITTER | SLC_TRACE_MASK_CANCEL,
                                         SLC_TRACE_EV_CANCELLED, obj_id_, ord64, wait_ticket_id,
                                         closing_cause_id_, err_, SLC_WAIT_REASON_NONE,
                                         SLC_WAKE_REASON_NONE, SLC_CANCEL_SRC_COMMITTER_SINK_ERROR,
                                         drain_mode_);
                } else if (closing_) {
                    emit_committer_trace(engine_, SLC_TRACE_MASK_COMMITTER | SLC_TRACE_MASK_CANCEL,
                                         SLC_TRACE_EV_CANCELLED, obj_id_, ord64, wait_ticket_id,
                                         closing_cause_id_, SLC_ERR_ENGINE_CLOSING,
                                         SLC_WAIT_REASON_NONE, SLC_WAKE_REASON_NONE,
                                         SLC_CANCEL_SRC_ENGINE_CLOSING, drain_mode_);
                } else {
                    emit_committer_trace(engine_, SLC_TRACE_MASK_COMMITTER,
                                         SLC_TRACE_EV_WOKEN, obj_id_, ord64, wait_ticket_id,
                                         0u, SLC_OK, SLC_WAIT_REASON_NONE,
                                         SLC_WAKE_REASON_COMMITTER_ADVANCE,
                                         SLC_CANCEL_SRC_NONE, drain_mode_);
                }
            }
        }

        auto check_admit_locked = [&]() noexcept -> slc_err_t {
            if (failed_) {
                /* On try_submit() pre-commit rejection (0 ownership transfer), map a cached
                 * sink_fn error == SLC_ERR_FORK_POISONED to SLC_ERR_INTERNAL so try_submit()
                 * returns SLC_ERR_FORK_POISONED iff the process actually forked. */
                if (!allow_wait && err_ == SLC_ERR_FORK_POISONED) {
                    return SLC_ERR_INTERNAL;
                }
                return err_;
            }
            if (closing_ || engine_->is_closing()) {
                return SLC_ERR_ENGINE_CLOSING;
            }
            if (finished_ && ord64 >= total_items_) {
                return SLC_ERR_INVALID_ARG;
            }
            if (ord64 < next_commit_ord_ || (in_flight_ && ord64 == in_flight_ord_)) {
                return SLC_ERR_INVALID_ARG;
            }
            if ((ord64 - next_commit_ord_) >= window_size_) {
                return SLC_ERR_BUSY;
            }
            const size_t idx = static_cast<size_t>(ord64 & slot_mask_);
            if (slots_[idx].present) {
                return SLC_ERR_INVALID_ARG;
            }
            return SLC_OK;
        };

        slc_err_t admit_rc = check_admit_locked();
        if (admit_rc != SLC_OK) {
            return admit_rc;
        }

        if (drain_mode_ == SLC_COMMITTER_DRAIN_ENGINE_P0 &&
            ord64 == next_commit_ord_ && !drain_scheduled_) {
#if defined(SLUICE_ENABLE_TEST_HOOKS)
            if (auto fn = SLUICE_GET_TEST_HOOK(sluice_test_on_committer_before_post); fn != nullptr) {
                mu_.unlock();
                fn();
                mu_.lock();
                admit_rc = check_admit_locked();
                if (admit_rc != SLC_OK) {
                    return admit_rc;
                }
            }
#endif
            if (ord64 == next_commit_ord_ && !drain_scheduled_) {
                TaskNode* tn = nullptr;
                const slc_err_t arm_rc = EngineCore::arm_task_node(&drain_task_node_, &tn);
                if (arm_rc != SLC_OK || tn == nullptr) {
                    return SLC_ERR_INTERNAL;
                }
#if defined(SLUICE_ENABLE_TEST_HOOKS)
                if (auto fn = SLUICE_GET_TEST_HOOK(sluice_test_on_committer_after_arm_before_post);
                    fn != nullptr) {
                    fn();
                }
#endif
                const slc_err_t post_rc = engine_->post_armed_node(
                    tn, SLC_PRIO_P0_EGRESS, SLC_LANE_FAST,
                    &OrderedCommitterCore::drain_entry, this, nullptr, nullptr, 0u,
                    true, false, nullptr, 0u);
                if (post_rc != SLC_OK) {
                    return post_rc;
                }
                drain_scheduled_ = true;
            }
        }

        const size_t slot_idx = static_cast<size_t>(ord64 & slot_mask_);
        slots_[slot_idx].present = true;
        slots_[slot_idx].artifact = artifact;
        ++buffered_items_;
        stat_buffered_items_.store(buffered_items_, std::memory_order_relaxed);
        if (ord64 + 1u > max_accepted_total_) {
            max_accepted_total_ = ord64 + 1u;
        }
        if (ord64 > next_commit_ord_ && engine_->trace_enabled(SLC_TRACE_MASK_COMMITTER)) {
            emit_committer_trace(engine_, SLC_TRACE_MASK_COMMITTER,
                                 SLC_TRACE_EV_WAITING, obj_id_, ord64,
                                 engine_->trace_next_ticket_id(), 0u, SLC_OK,
                                 SLC_WAIT_REASON_COMMITTER_REORDER_GAP,
                                 SLC_WAKE_REASON_NONE, SLC_CANCEL_SRC_NONE, drain_mode_);
        }

        if (drain_mode_ == SLC_COMMITTER_DRAIN_MANUAL_PULL &&
            ord64 == next_commit_ord_ && !drain_active_) {
            ready_node = try_arm_ready_notify_locked(&ready_cq);
        }
    }

    if (ready_node != nullptr) {
        assert(ready_cq != nullptr);
        if (!ready_cq->enqueue_link(&ready_node->link)) {
            return SLC_ERR_FORK_POISONED;
        }
    }
    return SLC_OK;
}

slc_err_t OrderedCommitterCore::finish(uint64_t final_total_items) noexcept {
    if (engine_->is_fork_poisoned()) {
        return SLC_ERR_FORK_POISONED;
    }
    if (!unbounded_) {
        return SLC_ERR_INVALID_ARG;
    }
    CqNode* done_node = nullptr;
    CompletionQueueCore* done_cq = nullptr;
    CqNode* watch_node = nullptr;
    CompletionQueueCore* watch_cq = nullptr;
    CqNode* watch_batch_head = nullptr;
    CqNode* watch_batch_tail = nullptr;
    {
        LockGuard lk(mu_);
        if (failed_) {
            return err_;
        }
        if (finished_) {
            return (final_total_items == total_items_) ? SLC_OK : SLC_ERR_INVALID_ARG;
        }
        if (closing_ || engine_->is_closing()) {
            return SLC_ERR_ENGINE_CLOSING;
        }
        if (final_total_items < max_accepted_total_) {
            return SLC_ERR_INVALID_ARG;
        }

        total_items_ = final_total_items;
        finished_ = true;
        stat_total_items_64_.store(total_items_, std::memory_order_release);
        stat_finished_.store(1u, std::memory_order_release);

        if (!in_flight_ && !drain_scheduled_ && !drain_active_ && is_stream_complete_locked()) {
            done_ = true;
            stat_done_.store(1u, std::memory_order_release);
            done_node = take_notify_if_done_locked(&done_cq);
        }
        if (window_watch_node_ != nullptr && (done_ || window_watch_ord_ >= total_items_)) {
            const slc_err_t watch_ec = (window_watch_ord_ >= total_items_)
                ? SLC_ERR_INVALID_ARG
                : compute_done_ec_locked();
            watch_node = take_window_watch_locked(watch_ec, &watch_cq);
        }
        take_triggered_watches_locked(done_, compute_done_ec_locked(),
                                      watch_batch_head, watch_batch_tail);
        if (window_waiters_ > 0u) {
            window_cv_.notify_all();
        }
        if (done_ && done_waiters_ > 0u) {
            done_cv_.notify_all();
        }
    }
    if (done_node != nullptr) {
        assert(done_cq != nullptr);
        done_node->aux_ptr = nullptr;
        if (!done_cq->enqueue_link(&done_node->link)) {
            return SLC_ERR_FORK_POISONED;
        }
    }
    if (watch_node != nullptr) {
        assert(watch_cq != nullptr);
        watch_node->aux_ptr = nullptr;
        if (!watch_cq->enqueue_link(&watch_node->link)) {
            return SLC_ERR_FORK_POISONED;
        }
    }
    if (watch_batch_head != nullptr) {
        if (!enqueue_cq_node_batch_offlock(watch_batch_head)) {
            return SLC_ERR_FORK_POISONED;
        }
    }
    return SLC_OK;
}

slc_err_t OrderedCommitterCore::drain_ready(uint32_t max_items, uint32_t* out_drained) noexcept {
    if (out_drained != nullptr) {
        *out_drained = 0u;
    }
    if (max_items == 0u || drain_mode_ != SLC_COMMITTER_DRAIN_MANUAL_PULL) {
        return SLC_ERR_INVALID_ARG;
    }
    if (engine_->is_fork_poisoned()) {
        return SLC_ERR_FORK_POISONED;
    }
    if (tls_in_any_sluice_callback()) {
        return SLC_ERR_WOULD_DEADLOCK;
    }

    uint32_t drained = 0u;
    const uint32_t wake_watermark = std::max<uint32_t>(1u, window_size_ / 2u);
    uint32_t unnotified_advanced = 0u;
    slc_err_t ret_rc = SLC_OK;
    CqNode* done_node = nullptr;
    CompletionQueueCore* done_cq = nullptr;
    CqNode* ready_node = nullptr;
    CompletionQueueCore* ready_cq = nullptr;
    CqNode* watch_node = nullptr;
    CompletionQueueCore* watch_cq = nullptr;
    CqNode* watch_batch_head = nullptr;
    CqNode* watch_batch_tail = nullptr;

    mu_.lock();
    if (drain_active_) {
        mu_.unlock();
        return SLC_ERR_BUSY;
    }
    if (failed_) {
        const slc_err_t rc = err_;
        mu_.unlock();
        return rc;
    }
    if (closing_ || engine_->is_closing()) {
        const slc_err_t rc = is_stream_complete_locked() ? SLC_OK : SLC_ERR_ENGINE_CLOSING;
        mu_.unlock();
        return rc;
    }
    if (done_ || is_stream_complete_locked()) {
        mu_.unlock();
        return SLC_OK;
    }

    drain_active_ = true;
    drain_tid_ = platform_current_thread_id();

    while (drained < max_items) {
        if (failed_) {
            ret_rc = err_;
            break;
        }
        if (closing_ || is_stream_complete_locked()) {
            if (closing_ && !is_stream_complete_locked()) {
                ret_rc = SLC_ERR_ENGINE_CLOSING;
            }
            break;
        }
        const size_t idx = static_cast<size_t>(next_commit_ord_ & slot_mask_);
        if (!slots_[idx].present) {
            break;
        }

        const uint64_t ord = next_commit_ord_;
        void* const art = slots_[idx].artifact;
        slots_[idx].present = false;
        slots_[idx].artifact = nullptr;
        if (buffered_items_ > 0u) {
            --buffered_items_;
        }
        stat_buffered_items_.store(buffered_items_, std::memory_order_relaxed);
        in_flight_ = true;
        in_flight_ord_ = ord;
        drain_cb_active_ = true;
        const uint64_t sink_ticket_id = engine_->trace_enabled(SLC_TRACE_MASK_COMMITTER)
            ? engine_->trace_next_ticket_id()
            : 0u;
        if (sink_ticket_id != 0u) {
            emit_committer_trace(engine_, SLC_TRACE_MASK_COMMITTER,
                                 SLC_TRACE_EV_STARTED, obj_id_, ord, sink_ticket_id,
                                 0u, SLC_OK, SLC_WAIT_REASON_NONE,
                                 SLC_WAKE_REASON_NONE, SLC_CANCEL_SRC_NONE, drain_mode_);
        }
        mu_.unlock();

#if defined(SLUICE_ENABLE_TEST_HOOKS)
        if (auto fn = SLUICE_GET_TEST_HOOK(sluice_test_on_committer_drain_ready_before_sink);
            fn != nullptr) {
            fn();
        }
#endif

        slc_err_t sink_rc = SLC_OK;
        {
            TlsCallbackScope cb_scope(SLC_THREAD_CTX_IN_COMMITTER_CB);
            sink_rc = sink_fn64_(ord, art, sink_ctx_);
            if (engine_->is_fork_poisoned()) {
                return SLC_ERR_FORK_POISONED;
            }
            if (sink_rc == SLC_OK && destroy_artifact_ != nullptr) {
                destroy_artifact_(art);
                if (engine_->is_fork_poisoned()) {
                    return SLC_ERR_FORK_POISONED;
                }
            } else if (sink_rc != SLC_OK && sink_rc != SLC_COMMIT_OWNERSHIP_TAKEN &&
                       sink_rc != SLC_ERR_BUSY && destroy_artifact_ != nullptr) {
                destroy_artifact_(art);
                if (engine_->is_fork_poisoned()) {
                    return SLC_ERR_FORK_POISONED;
                }
            }
        }
        if (sink_ticket_id != 0u && engine_->trace_enabled(SLC_TRACE_MASK_COMMITTER)) {
            emit_committer_trace(engine_, SLC_TRACE_MASK_COMMITTER,
                                 SLC_TRACE_EV_FINISHED, obj_id_, ord, sink_ticket_id,
                                 0u, sink_rc, SLC_WAIT_REASON_NONE,
                                 SLC_WAKE_REASON_NONE, SLC_CANCEL_SRC_NONE, drain_mode_);
        }

        mu_.lock();
        drain_cb_active_ = false;
        in_flight_ = false;
        if (!closing_ && engine_->is_closing()) {
            closing_ = true;
        }

        if (sink_rc == SLC_OK || sink_rc == SLC_COMMIT_OWNERSHIP_TAKEN) {
            ++next_commit_ord_;
            stat_next_commit_ord_64_.store(next_commit_ord_, std::memory_order_relaxed);
            ++drained;
            ++unnotified_advanced;
            if (window_waiters_ > 0u && unnotified_advanced >= wake_watermark) {
                window_cv_.notify_all();
                unnotified_advanced = 0u;
            }
            CompletionQueueCore* step_watch_cq = nullptr;
            CqNode* step_watch_node = nullptr;
            if (window_watch_node_ != nullptr &&
                (window_watch_ord_ < next_commit_ord_ ||
                 (window_watch_ord_ - next_commit_ord_) < static_cast<uint64_t>(window_size_))) {
                step_watch_node = take_window_watch_locked(SLC_OK, &step_watch_cq);
            }
            CqNode* step_batch_head = nullptr;
            CqNode* step_batch_tail = nullptr;
            take_triggered_watches_locked(false, SLC_OK, step_batch_head, step_batch_tail);
            if (step_watch_node != nullptr || step_batch_head != nullptr) {
                mu_.unlock();
                bool step_ok = true;
                if (step_watch_node != nullptr) {
                    step_watch_node->aux_ptr = nullptr;
                    step_ok = step_watch_cq->enqueue_link(&step_watch_node->link);
                }
                if (step_ok && step_batch_head != nullptr) {
                    step_ok = enqueue_cq_node_batch_offlock(step_batch_head);
                }
                if (!step_ok) {
                    if (out_drained != nullptr) {
                        *out_drained = drained;
                    }
                    return SLC_ERR_FORK_POISONED;
                }
                mu_.lock();
                if (!closing_ && engine_->is_closing()) {
                    closing_ = true;
                }
            }
            continue;
        }

        if (sink_rc == SLC_ERR_BUSY) {
            assert(!slots_[idx].present);
            slots_[idx].present = true;
            slots_[idx].artifact = art;
            ++buffered_items_;
            stat_buffered_items_.store(buffered_items_, std::memory_order_relaxed);
            ret_rc = closing_ ? SLC_ERR_ENGINE_CLOSING : SLC_ERR_BUSY;
            break;
        }

        failed_ = true;
        stat_failed_.store(1u, std::memory_order_relaxed);
        err_ord_ = ord;
        err_ = (sink_rc < 0) ? sink_rc : SLC_ERR_INTERNAL;
        SLUICE_USDT_PROBE3(committer_sink_error, obj_id_, ord, err_);
        closing_cause_id_ = emit_committer_cancel_trigger(
            engine_, obj_id_, ord, sink_ticket_id, err_,
            SLC_CANCEL_SRC_COMMITTER_SINK_ERROR, drain_mode_);
        ret_rc = err_;
        break;
    }

    if (ret_rc == SLC_OK && closing_ && !is_stream_complete_locked()) {
        ret_rc = SLC_ERR_ENGINE_CLOSING;
    }
    if (failed_ || (closing_ && !is_stream_complete_locked())) {
        if (!destroy_remaining_slots_locked()) {
            if (out_drained != nullptr) {
                *out_drained = drained;
            }
            return SLC_ERR_FORK_POISONED;
        }
    }

    const bool reached_terminal = failed_ || closing_ || is_stream_complete_locked();
    if (reached_terminal && !done_) {
        done_ = true;
        stat_done_.store(1u, std::memory_order_release);
        done_node = take_notify_if_done_locked(&done_cq);
        const slc_err_t done_ec = compute_done_ec_locked();
        watch_node = take_window_watch_locked(done_ec, &watch_cq);
        take_triggered_watches_locked(true, done_ec, watch_batch_head, watch_batch_tail);
    } else if (ret_rc == SLC_OK && drained == max_items && !reached_terminal) {
        const size_t next_idx = static_cast<size_t>(next_commit_ord_ & slot_mask_);
        if (slots_[next_idx].present) {
            ready_node = try_arm_ready_notify_locked(&ready_cq);
        }
    }

    bool enqueue_ok = true;
    if (ready_node != nullptr) {
        assert(ready_cq != nullptr);
        mu_.unlock();
        if (!ready_cq->enqueue_link(&ready_node->link)) {
            enqueue_ok = false;
        }
        mu_.lock();
        if (enqueue_ok && (closing_ || failed_) && !done_) {
            if (ret_rc == SLC_OK && closing_ && !is_stream_complete_locked()) {
                ret_rc = SLC_ERR_ENGINE_CLOSING;
            }
            if (failed_ || (closing_ && !is_stream_complete_locked())) {
                if (!destroy_remaining_slots_locked()) {
                    if (out_drained != nullptr) {
                        *out_drained = drained;
                    }
                    return SLC_ERR_FORK_POISONED;
                }
            }
            done_ = true;
            stat_done_.store(1u, std::memory_order_release);
            done_node = take_notify_if_done_locked(&done_cq);
            const slc_err_t done_ec = compute_done_ec_locked();
            watch_node = take_window_watch_locked(done_ec, &watch_cq);
            take_triggered_watches_locked(true, done_ec, watch_batch_head, watch_batch_tail);
        }
    }

    if (enqueue_ok && done_node != nullptr) {
        assert(done_cq != nullptr);
        done_node->aux_ptr = nullptr;
        mu_.unlock();
        if (!done_cq->enqueue_link(&done_node->link)) {
            enqueue_ok = false;
        }
        mu_.lock();
    }

    if (enqueue_ok && watch_node != nullptr) {
        assert(watch_cq != nullptr);
        watch_node->aux_ptr = nullptr;
        mu_.unlock();
        if (!watch_cq->enqueue_link(&watch_node->link)) {
            enqueue_ok = false;
        }
        mu_.lock();
    }

    if (enqueue_ok && watch_batch_head != nullptr) {
        mu_.unlock();
        if (!enqueue_cq_node_batch_offlock(watch_batch_head)) {
            enqueue_ok = false;
        }
        mu_.lock();
    }

    drain_active_ = false;
    if (window_waiters_ > 0u && (unnotified_advanced > 0u || done_ || failed_ || closing_)) {
        window_cv_.notify_all();
    }
    if ((done_ && done_waiters_ > 0u) || destroying_) {
        done_cv_.notify_all();
    }
    mu_.unlock();

    if (out_drained != nullptr) {
        *out_drained = drained;
    }
    return enqueue_ok ? ret_rc : SLC_ERR_FORK_POISONED;
}

bool OrderedCommitterCore::destroy_remaining_slots_locked() noexcept {
    if (slots_ == nullptr) {
        return true;
    }
    const uint64_t base_ord = next_commit_ord_;
    for (uint64_t k = 0u; k < static_cast<uint64_t>(window_size_); ++k) {
        const size_t idx = static_cast<size_t>((base_ord + k) & slot_mask_);
        if (slots_[idx].present) {
            const uint64_t ord = base_ord + k;
            if (engine_->trace_enabled(SLC_TRACE_MASK_COMMITTER | SLC_TRACE_MASK_CANCEL)) {
                const uint8_t csrc = failed_
                    ? SLC_CANCEL_SRC_COMMITTER_SINK_ERROR
                    : SLC_CANCEL_SRC_ENGINE_CLOSING;
                const slc_err_t crc = failed_ ? err_ : SLC_ERR_ENGINE_CLOSING;
                emit_committer_trace(engine_, SLC_TRACE_MASK_COMMITTER | SLC_TRACE_MASK_CANCEL,
                                     SLC_TRACE_EV_CANCELLED, obj_id_, ord, 0u,
                                     closing_cause_id_, crc, SLC_WAIT_REASON_NONE,
                                     SLC_WAKE_REASON_NONE, csrc, drain_mode_);
            }
            void* const art = slots_[idx].artifact;
            slots_[idx].present = false;
            slots_[idx].artifact = nullptr;
            if (buffered_items_ > 0u) {
                --buffered_items_;
            }
            stat_buffered_items_.store(buffered_items_, std::memory_order_relaxed);
            if (destroy_artifact_ != nullptr) {
                mu_.unlock();
                {
                    TlsCallbackScope cb_scope(SLC_THREAD_CTX_IN_COMMITTER_CB);
                    destroy_artifact_(art);
                }
                if (engine_->is_fork_poisoned()) {
                    return false;
                }
                mu_.lock();
            }
        }
    }
#if !defined(NDEBUG)
    for (size_t i = 0u; i < slot_cap_; ++i) {
        assert(!slots_[i].present && slots_[i].artifact == nullptr);
    }
#endif
    return true;
}

void OrderedCommitterCore::drain_entry(uint32_t /*slot_id*/, void* /*slot_ws*/, void* ctx) noexcept {
    static_cast<OrderedCommitterCore*>(ctx)->drain_loop();
}

void OrderedCommitterCore::drain_loop() noexcept {
    CqNode* fire_node = nullptr;
    CompletionQueueCore* fire_cq = nullptr;
    CqNode* watch_node = nullptr;
    CompletionQueueCore* watch_cq = nullptr;
    CqNode* watch_batch_head = nullptr;
    CqNode* watch_batch_tail = nullptr;
    const uint32_t wake_watermark = std::max<uint32_t>(1u, window_size_ / 2u);
    uint32_t unnotified_advanced = 0u;
    mu_.lock();
    for (;;) {
        if (failed_ || closing_ || is_stream_complete_locked()) {
            break;
        }
        const size_t idx = static_cast<size_t>(next_commit_ord_ & slot_mask_);
        if (!slots_[idx].present) {
            break;
        }

        const uint64_t ord = next_commit_ord_;
        void* const art = slots_[idx].artifact;
        slots_[idx].present = false;
        slots_[idx].artifact = nullptr;
        if (buffered_items_ > 0u) {
            --buffered_items_;
        }
        stat_buffered_items_.store(buffered_items_, std::memory_order_relaxed);
        in_flight_ = true;
        in_flight_ord_ = ord;
        drain_tid_ = platform_current_thread_id();
        drain_cb_active_ = true;
        const uint64_t sink_ticket_id = engine_->trace_enabled(SLC_TRACE_MASK_COMMITTER)
            ? engine_->trace_next_ticket_id()
            : 0u;
        if (sink_ticket_id != 0u) {
            emit_committer_trace(engine_, SLC_TRACE_MASK_COMMITTER,
                                 SLC_TRACE_EV_STARTED, obj_id_, ord, sink_ticket_id,
                                 0u, SLC_OK, SLC_WAIT_REASON_NONE,
                                 SLC_WAKE_REASON_NONE, SLC_CANCEL_SRC_NONE, drain_mode_);
        }

        mu_.unlock();
        slc_err_t sink_rc = SLC_OK;
        {
            TlsCallbackScope cb_scope(SLC_THREAD_CTX_IN_COMMITTER_CB);
            sink_rc = (sink_fn64_ != nullptr)
                ? sink_fn64_(ord, art, sink_ctx_)
                : sink_fn32_(static_cast<uint32_t>(ord), art, sink_ctx_);
            if (engine_->is_fork_poisoned()) {
                return;
            }
            if (destroy_artifact_ != nullptr) {
                destroy_artifact_(art);
                if (engine_->is_fork_poisoned()) {
                    return;
                }
            }
        }
        if (sink_ticket_id != 0u && engine_->trace_enabled(SLC_TRACE_MASK_COMMITTER)) {
            emit_committer_trace(engine_, SLC_TRACE_MASK_COMMITTER,
                                 SLC_TRACE_EV_FINISHED, obj_id_, ord, sink_ticket_id,
                                 0u, sink_rc, SLC_WAIT_REASON_NONE,
                                 SLC_WAKE_REASON_NONE, SLC_CANCEL_SRC_NONE, drain_mode_);
        }
        mu_.lock();
        drain_cb_active_ = false;
        in_flight_ = false;

        if (sink_rc != SLC_OK) {
            /* ENGINE_P0 normalizes any positive code (including OWNERSHIP_TAKEN) to SLC_ERR_INTERNAL */
            failed_ = true;
            stat_failed_.store(1u, std::memory_order_relaxed);
            err_ord_ = ord;
            err_ = (sink_rc < 0) ? sink_rc : SLC_ERR_INTERNAL;
            SLUICE_USDT_PROBE3(committer_sink_error, obj_id_, ord, err_);
            closing_cause_id_ = emit_committer_cancel_trigger(
                engine_, obj_id_, ord, sink_ticket_id, err_,
                SLC_CANCEL_SRC_COMMITTER_SINK_ERROR, drain_mode_);
            break;
        }

        ++next_commit_ord_;
        stat_next_commit_ord_64_.store(next_commit_ord_, std::memory_order_relaxed);
        ++unnotified_advanced;
        if (window_waiters_ > 0u && unnotified_advanced >= wake_watermark) {
            window_cv_.notify_all();
            unnotified_advanced = 0u;
        }
        CompletionQueueCore* step_watch_cq = nullptr;
        CqNode* step_watch_node = nullptr;
        if (window_watch_node_ != nullptr &&
            (window_watch_ord_ < next_commit_ord_ ||
             (window_watch_ord_ - next_commit_ord_) < static_cast<uint64_t>(window_size_))) {
            step_watch_node = take_window_watch_locked(SLC_OK, &step_watch_cq);
        }
        CqNode* step_batch_head = nullptr;
        CqNode* step_batch_tail = nullptr;
        take_triggered_watches_locked(false, SLC_OK, step_batch_head, step_batch_tail);
        if (step_watch_node != nullptr || step_batch_head != nullptr) {
            mu_.unlock();
            bool step_ok = true;
            if (step_watch_node != nullptr) {
                step_watch_node->aux_ptr = nullptr;
                step_ok = step_watch_cq->enqueue_link(&step_watch_node->link);
            }
            if (step_ok && step_batch_head != nullptr) {
                step_ok = enqueue_cq_node_batch_offlock(step_batch_head);
            }
            if (!step_ok) {
                return;
            }
            mu_.lock();
            if (!closing_ && engine_->is_closing()) {
                closing_ = true;
            }
        }
    }

    if (failed_ || (closing_ && !is_stream_complete_locked())) {
        if (!destroy_remaining_slots_locked()) {
            return;
        }
    }
    if (is_stream_complete_locked() || failed_ || closing_) {
        done_ = true;
        stat_done_.store(1u, std::memory_order_release);
        fire_node = take_notify_if_done_locked(&fire_cq);
        const slc_err_t done_ec = compute_done_ec_locked();
        watch_node = take_window_watch_locked(done_ec, &watch_cq);
        take_triggered_watches_locked(true, done_ec, watch_batch_head, watch_batch_tail);
    }
    if (fire_node != nullptr) {
        mu_.unlock();
        fire_node->aux_ptr = nullptr;
        if (!fire_cq->enqueue_link(&fire_node->link)) {
            return;
        }
        mu_.lock();
    }
    if (watch_node != nullptr) {
        mu_.unlock();
        watch_node->aux_ptr = nullptr;
        if (!watch_cq->enqueue_link(&watch_node->link)) {
            return;
        }
        mu_.lock();
    }
    if (watch_batch_head != nullptr) {
        mu_.unlock();
        if (!enqueue_cq_node_batch_offlock(watch_batch_head)) {
            return;
        }
        mu_.lock();
    }
    drain_scheduled_ = false;
    if (window_waiters_ > 0u && (unnotified_advanced > 0u || done_ || failed_ || closing_)) {
        window_cv_.notify_all();
    }
    if ((done_ && done_waiters_ > 0u) || destroying_) {
        done_cv_.notify_all();
    }
    mu_.unlock();
}

slc_err_t OrderedCommitterCore::notify_on_done(CompletionQueueCore* cq, slc_cq_node_t* raw_node,
                                               void* user_ctx, uint64_t user_tag) noexcept {
    if (cq == nullptr || raw_node == nullptr) {
        return SLC_ERR_INVALID_ARG;
    }
    if (ready_node_raw_ != nullptr && raw_node == ready_node_raw_) {
        return SLC_ERR_INVALID_ARG;
    }
    if (engine_->is_fork_poisoned() || cq->is_fork_poisoned()) {
        return SLC_ERR_FORK_POISONED;
    }
    CqNode* n = nullptr;
    const slc_err_t rc = CompletionQueueCore::arm_cq_node(raw_node, &n);
    if (rc != SLC_OK) {
        return rc;
    }
    if (!cq->try_add_binding()) {
        n->link.state.store(CompletionQueueCore::kIdle, std::memory_order_release);
        return SLC_ERR_ENGINE_CLOSING;
    }

    bool fire_now = false;
    mu_.lock();
    if (notify_node_ != nullptr) {
        n->link.state.store(CompletionQueueCore::kIdle, std::memory_order_release);
        mu_.unlock();
        cq->release_binding();
        return SLC_ERR_BUSY;
    }
    if (done_) {
        n->link.kind = SLC_CQ_EVENT_COMMITTER_DONE;
        n->op_ec = static_cast<int32_t>(compute_done_ec_locked());
        n->leaf_rc = static_cast<int32_t>(SLC_OK);
        n->user_ctx = user_ctx;
        n->user_tag = user_tag;
        n->aux_ptr = nullptr;
        fire_now = true;
    } else {
        notify_cq_ = cq;
        notify_node_ = n;
        notify_ctx_ = user_ctx;
        notify_tag_ = user_tag;
    }
    mu_.unlock();

    if (fire_now) {
        if (!cq->enqueue_link(&n->link)) {
            return SLC_ERR_FORK_POISONED;
        }
    }
    return SLC_OK;
}

slc_err_t OrderedCommitterCore::watch_window(uint64_t target_ordinal,
                                             CompletionQueueCore* cq,
                                             slc_cq_node_t* raw_node,
                                             void* user_ctx,
                                             uint64_t user_tag) noexcept {
    if (cq == nullptr || raw_node == nullptr || target_ordinal == UINT64_MAX) {
        return SLC_ERR_INVALID_ARG;
    }
    if (ready_node_raw_ != nullptr && raw_node == ready_node_raw_) {
        return SLC_ERR_INVALID_ARG;
    }
    if (engine_->is_fork_poisoned() || cq->is_fork_poisoned()) {
        return SLC_ERR_FORK_POISONED;
    }
    if ((tls_thread_context_flags() & SLC_THREAD_CTX_IN_WAKE_FN) != 0u) {
        return SLC_ERR_WOULD_DEADLOCK;
    }
    if ((reinterpret_cast<uintptr_t>(raw_node) % alignof(CqNode)) != 0u) {
        return SLC_ERR_INVALID_ARG;
    }
    auto* const candidate = std::launder(reinterpret_cast<CqNode*>(raw_node->storage));
    const uint32_t pre_st = candidate->link.state.load(std::memory_order_acquire);
    if (pre_st == CompletionQueueCore::kArmed) {
        return SLC_ERR_BUSY;
    }
    if (pre_st != CompletionQueueCore::kIdle) {
        return SLC_ERR_INVALID_ARG;
    }
    if (cq->is_closed()) {
        return SLC_ERR_ENGINE_CLOSING;
    }

    LockGuard lk(mu_);
    if (failed_) {
        return (err_ == SLC_ERR_FORK_POISONED) ? SLC_ERR_INTERNAL : err_;
    }
    if (closing_ || destroying_ || engine_->is_closing()) {
        return SLC_ERR_ENGINE_CLOSING;
    }
    if (finished_ && target_ordinal >= total_items_) {
        return SLC_ERR_INVALID_ARG;
    }
    if (target_ordinal < next_commit_ord_ || (in_flight_ && target_ordinal == in_flight_ord_)) {
        return SLC_ERR_INVALID_ARG;
    }
    if ((target_ordinal - next_commit_ord_) < static_cast<uint64_t>(window_size_)) {
        return SLC_OK;
    }
    assert(!done_);
    if (window_watch_node_ != nullptr) {
        return SLC_ERR_BUSY;
    }
    CqNode* n = nullptr;
    const slc_err_t arm_rc = CompletionQueueCore::arm_cq_node(raw_node, &n);
    if (arm_rc != SLC_OK) {
        return arm_rc;
    }
    if (!cq->try_add_binding()) {
        n->link.state.store(CompletionQueueCore::kIdle, std::memory_order_release);
        return SLC_ERR_ENGINE_CLOSING;
    }
    window_watch_cq_ = cq;
    window_watch_node_ = n;
    window_watch_ctx_ = user_ctx;
    window_watch_tag_ = user_tag;
    window_watch_ord_ = target_ordinal;
    return SLC_PENDING;
}

slc_err_t OrderedCommitterCore::disarm_window_watch(bool* out_disarmed) noexcept {
    if (out_disarmed != nullptr) {
        *out_disarmed = false;
    }
    if (engine_->is_fork_poisoned()) {
        return SLC_ERR_FORK_POISONED;
    }
    if ((tls_thread_context_flags() & SLC_THREAD_CTX_IN_WAKE_FN) != 0u) {
        return SLC_ERR_WOULD_DEADLOCK;
    }
    CompletionQueueCore* cq = nullptr;
    {
        LockGuard lk(mu_);
        if (window_watch_node_ != nullptr) {
            CqNode* const n = window_watch_node_;
            cq = window_watch_cq_;
            window_watch_node_ = nullptr;
            window_watch_cq_ = nullptr;
            window_watch_ctx_ = nullptr;
            window_watch_tag_ = 0u;
            window_watch_ord_ = 0u;
            n->link.state.store(CompletionQueueCore::kIdle, std::memory_order_release);
        }
    }
    if (cq != nullptr) {
        cq->release_binding();
        if (out_disarmed != nullptr) {
            *out_disarmed = true;
        }
    }
    return SLC_OK;
}

slc_err_t OrderedCommitterCore::watch_window_ex(uint64_t target_ordinal,
                                                CompletionQueueCore* cq,
                                                slc_cq_node_t* raw_node,
                                                void* user_ctx,
                                                uint64_t user_tag,
                                                slc_window_watch_token_t* out_token) noexcept {
    if (out_token != nullptr) {
        *out_token = 0u;
    }
    if (cq == nullptr || raw_node == nullptr || out_token == nullptr) {
        return SLC_ERR_INVALID_ARG;
    }
    if (ready_node_raw_ != nullptr && raw_node == ready_node_raw_) {
        return SLC_ERR_INVALID_ARG;
    }
    if (engine_->is_fork_poisoned() || cq->is_fork_poisoned()) {
        return SLC_ERR_FORK_POISONED;
    }
    if ((tls_thread_context_flags() & SLC_THREAD_CTX_IN_WAKE_FN) != 0u) {
        return SLC_ERR_WOULD_DEADLOCK;
    }
    if ((reinterpret_cast<uintptr_t>(raw_node) % alignof(CqNode)) != 0u) {
        return SLC_ERR_INVALID_ARG;
    }
    auto* const candidate = std::launder(reinterpret_cast<CqNode*>(raw_node->storage));
    const uint32_t pre_st = candidate->link.state.load(std::memory_order_acquire);
    if (pre_st == CompletionQueueCore::kArmed) {
        return SLC_ERR_BUSY;
    }
    if (pre_st != CompletionQueueCore::kIdle) {
        return SLC_ERR_INVALID_ARG;
    }
    if (cq->is_closed()) {
        return SLC_ERR_ENGINE_CLOSING;
    }

    LockGuard lk(mu_);
    if (failed_) {
        return (err_ == SLC_ERR_FORK_POISONED) ? SLC_ERR_INTERNAL : err_;
    }
    if (closing_ || destroying_ || engine_->is_closing()) {
        return SLC_ERR_ENGINE_CLOSING;
    }
    const bool next_adv = (target_ordinal == SLC_COMMITTER_WATCH_NEXT_ADVANCE);
    if (!next_adv) {
        if (finished_ && target_ordinal >= total_items_) {
            return SLC_ERR_INVALID_ARG;
        }
        if (target_ordinal < next_commit_ord_ || (in_flight_ && target_ordinal == in_flight_ord_)) {
            return SLC_ERR_INVALID_ARG;
        }
        if ((target_ordinal - next_commit_ord_) < static_cast<uint64_t>(window_size_)) {
            return SLC_OK;
        }
    } else {
        if (done_) {
            return SLC_OK;
        }
    }
    assert(!done_);
    if (watch_free_head_ == kInvalidWatchSlot) {
        return SLC_ERR_BUSY;
    }
    CqNode* n = nullptr;
    const slc_err_t arm_rc = CompletionQueueCore::arm_cq_node(raw_node, &n);
    if (arm_rc != SLC_OK) {
        return arm_rc;
    }
    if (!cq->try_add_binding()) {
        n->link.state.store(CompletionQueueCore::kIdle, std::memory_order_release);
        return SLC_ERR_ENGINE_CLOSING;
    }
    const uint32_t idx = watch_free_head_;
    WatchSlot& s = watch_slots_[idx];
    watch_free_head_ = s.next_free;
    s.next_free = kInvalidWatchSlot;
    s.active = true;
    s.watch_next_advance = next_adv;
    /* Snapshot next_commit_ord_ for WATCH_NEXT_ADVANCE; trigger on next_commit_ord_ > target_ord
     * to avoid UINT64_MAX + 1 wraparound. */
    s.target_ord = next_adv ? next_commit_ord_ : target_ordinal;
    s.cq = cq;
    s.node = n;
    s.user_ctx = user_ctx;
    s.user_tag = user_tag;
    link_active_watch_locked(idx, next_adv);
    ++active_watch_count_;
    if (!next_adv) {
        ++active_ord_watch_count_;
        if (target_ordinal < min_watch_ord_) {
            min_watch_ord_ = target_ordinal;
        }
        if (target_ordinal > max_watch_ord_) {
            max_watch_ord_ = target_ordinal;
        }
    }
    *out_token = pack_tagged_token(watch_tag_, idx, s.gen);
    return SLC_PENDING;
}

slc_err_t OrderedCommitterCore::cancel_window_watch(slc_window_watch_token_t token,
                                                    bool* out_cancelled) noexcept {
    if (out_cancelled != nullptr) {
        *out_cancelled = false;
    }
    if (engine_->is_fork_poisoned()) {
        return SLC_ERR_FORK_POISONED;
    }
    if ((tls_thread_context_flags() & SLC_THREAD_CTX_IN_WAKE_FN) != 0u) {
        return SLC_ERR_WOULD_DEADLOCK;
    }
    if (token == 0u) {
        return SLC_ERR_INVALID_ARG;
    }
    const UnpackedTaggedToken u = unpack_tagged_token(token);
    if (u.tag != watch_tag_ || u.idx >= watch_cap_ || u.gen == 0u) {
        return SLC_ERR_INVALID_ARG;
    }

    CompletionQueueCore* cq = nullptr;
    {
        LockGuard lk(mu_);
        WatchSlot& s = watch_slots_[u.idx];
        if (s.active && s.gen == u.gen) {
            CqNode* const n = s.node;
            cq = s.cq;
            const bool was_next_adv = s.watch_next_advance;
            unlink_active_watch_locked(u.idx, was_next_adv);
            s.active = false;
            s.watch_next_advance = false;
            s.target_ord = 0u;
            s.cq = nullptr;
            s.node = nullptr;
            s.user_ctx = nullptr;
            s.user_tag = 0u;
            s.gen = next_nonzero_token_gen(s.gen);
            s.next_free = watch_free_head_;
            watch_free_head_ = u.idx;
            --active_watch_count_;
            if (!was_next_adv) {
                assert(active_ord_watch_count_ > 0u);
                --active_ord_watch_count_;
                if (active_ord_watch_count_ == 0u) {
                    min_watch_ord_ = UINT64_MAX;
                    max_watch_ord_ = 0u;
                }
            }
            n->link.state.store(CompletionQueueCore::kIdle, std::memory_order_release);
        }
    }
    if (cq != nullptr) {
        cq->release_binding();
        if (out_cancelled != nullptr) {
            *out_cancelled = true;
        }
    }
    return SLC_OK;
}

slc_err_t OrderedCommitterCore::wait_all(uint32_t* out_err_ord, slc_err_t* out_err) noexcept {
    if (out_err_ord != nullptr) {
        *out_err_ord = 0u;
    }
    if (out_err != nullptr) {
        *out_err = SLC_OK;
    }
    if (engine_->is_fork_poisoned()) {
        return SLC_ERR_FORK_POISONED;
    }
    if (EngineCore::in_any_worker_thread() || tls_in_any_sluice_callback()) {
        return SLC_ERR_WOULD_DEADLOCK;
    }

    LockGuard lk(mu_);
    while (!done_ || drain_scheduled_ || drain_active_ || closing_cleanup_active_) {
        if ((closing_cleanup_active_ &&
             platform_thread_id_equal(platform_current_thread_id(), closing_cleanup_tid_)) ||
            (drain_cb_active_ &&
             platform_thread_id_equal(platform_current_thread_id(), drain_tid_))) {
            return SLC_ERR_WOULD_DEADLOCK;
        }
        ++done_waiters_;
#if defined(SLUICE_ENABLE_TEST_HOOKS)
        if (auto fn = SLUICE_GET_TEST_HOOK(sluice_test_on_committer_wait_enter); fn != nullptr) {
            fn();
        }
#endif
        done_cv_.wait(mu_);
        --done_waiters_;
        if (done_waiters_ == 0u && window_waiters_ == 0u && (closing_ || destroying_)) {
            done_cv_.notify_all();
        }
    }

    if (failed_) {
        if (out_err_ord != nullptr) {
            *out_err_ord = saturate_u32(err_ord_);
        }
        if (out_err != nullptr) {
            *out_err = err_;
        }
        return err_;
    }
    if (closing_ && !is_stream_complete_locked()) {
        if (out_err_ord != nullptr) {
            *out_err_ord = saturate_u32(next_commit_ord_);
        }
        if (out_err != nullptr) {
            *out_err = SLC_ERR_ENGINE_CLOSING;
        }
        return SLC_ERR_ENGINE_CLOSING;
    }
    return SLC_OK;
}

bool OrderedCommitterCore::try_claim_closing_cleanup(uint64_t close_cause_id) noexcept {
    LockGuard lk(mu_);
    if (closing_ || done_) {
        return false;
    }
    closing_ = true;
    closing_cause_id_ = close_cause_id;
    if (window_waiters_ > 0u) {
        window_cv_.notify_all();
    }
    if (!drain_scheduled_ && !drain_active_) {
        closing_cleanup_active_ = true;
        closing_cleanup_tid_ = platform_current_thread_id();
        closing_next_ = nullptr;
        return true;
    }
    return false;
}

bool OrderedCommitterCore::finish_claimed_closing_cleanup(CqNode*& cq_batch_head,
                                                          CqNode*& cq_batch_tail) noexcept {
    mu_.lock();
    if (!destroy_remaining_slots_locked()) {
        return false;
    }
    done_ = true;
    stat_done_.store(1u, std::memory_order_release);
    auto append_batch = [&](CqNode* n, CompletionQueueCore* cq) noexcept {
        if (n == nullptr) {
            return;
        }
        n->link.next.store(nullptr, std::memory_order_relaxed);
        n->aux_ptr = cq;
        if (cq_batch_tail != nullptr) {
            cq_batch_tail->link.next.store(&n->link, std::memory_order_relaxed);
        } else {
            cq_batch_head = n;
        }
        cq_batch_tail = n;
    };
    CompletionQueueCore* cq = nullptr;
    CqNode* done_n = take_notify_if_done_locked(&cq);
    append_batch(done_n, cq);
    const slc_err_t done_ec = compute_done_ec_locked();
    CompletionQueueCore* watch_cq = nullptr;
    CqNode* watch_n = take_window_watch_locked(done_ec, &watch_cq);
    append_batch(watch_n, watch_cq);
    take_triggered_watches_locked(true, done_ec, cq_batch_head, cq_batch_tail);
    closing_cleanup_active_ = false;
    if (done_waiters_ > 0u || destroying_) {
        done_cv_.notify_all();
    }
    mu_.unlock();
    /* NEVER access `this` after unlocking mu_! */
    return true;
}

slc_err_t OrderedCommitterCore::destroy() noexcept {
    if (engine_->is_fork_poisoned()) {
        return SLC_ERR_FORK_POISONED;
    }
    if (EngineCore::in_any_worker_thread() || tls_in_any_sluice_callback()) {
        return SLC_ERR_WOULD_DEADLOCK;
    }

    CqNode* fire_node = nullptr;
    CompletionQueueCore* fire_cq = nullptr;
    CqNode* watch_node = nullptr;
    CompletionQueueCore* watch_cq = nullptr;
    CqNode* watch_batch_head = nullptr;
    CqNode* watch_batch_tail = nullptr;
    {
        UniqueLock lk(mu_);
        if (destroying_) {
            if (platform_thread_id_equal(platform_current_thread_id(), destroyer_tid_)) {
                return SLC_ERR_WOULD_DEADLOCK;
            }
            return SLC_ERR_BUSY;
        }
        if ((closing_cleanup_active_ &&
             platform_thread_id_equal(platform_current_thread_id(), closing_cleanup_tid_)) ||
            (drain_cb_active_ &&
             platform_thread_id_equal(platform_current_thread_id(), drain_tid_))) {
            return SLC_ERR_WOULD_DEADLOCK;
        }

        destroying_ = true;
        destroyer_tid_ = platform_current_thread_id();
        closing_ = true;
        if (window_waiters_ > 0u) {
            window_cv_.notify_all();
        }

        while (drain_scheduled_ || drain_active_ || closing_cleanup_active_) {
            done_cv_.wait(mu_);
        }

        if (!done_) {
            closing_cleanup_active_ = true;
            closing_cleanup_tid_ = platform_current_thread_id();
            if (!destroy_remaining_slots_locked()) {
                lk.release();
                return SLC_ERR_FORK_POISONED;
            }

            done_ = true;
            stat_done_.store(1u, std::memory_order_release);
            fire_node = take_notify_if_done_locked(&fire_cq);
            const slc_err_t done_ec = compute_done_ec_locked();
            watch_node = take_window_watch_locked(done_ec, &watch_cq);
            take_triggered_watches_locked(true, done_ec, watch_batch_head, watch_batch_tail);
            closing_cleanup_active_ = false;
            if (done_waiters_ > 0u) {
                done_cv_.notify_all();
            }
        }

        while (window_waiters_ > 0u || done_waiters_ > 0u) {
            done_cv_.wait(mu_);
        }
    }

    if (fire_node != nullptr) {
        assert(fire_cq != nullptr);
        fire_node->aux_ptr = nullptr;
        if (!fire_cq->enqueue_link(&fire_node->link)) {
            return SLC_ERR_FORK_POISONED;
        }
    }
    if (watch_node != nullptr) {
        assert(watch_cq != nullptr);
        watch_node->aux_ptr = nullptr;
        if (!watch_cq->enqueue_link(&watch_node->link)) {
            return SLC_ERR_FORK_POISONED;
        }
    }
    if (watch_batch_head != nullptr) {
        if (!enqueue_cq_node_batch_offlock(watch_batch_head)) {
            return SLC_ERR_FORK_POISONED;
        }
    }
    if (ready_cq_ != nullptr) {
        ready_cq_->release_binding();
    }

    engine_->unregister_committer(this);
    engine_->release_child_handle();
    delete this;
    return SLC_OK;
}

slc_err_t OrderedCommitterCore::get_stats(slc_committer_stats_t& out) const noexcept {
    if (engine_->is_fork_poisoned()) {
        return SLC_ERR_FORK_POISONED;
    }
    /* Acquire-load done_ FIRST, then finished_, before reading companion counters so
     * terminal snapshots (done==1 or finished==1) never observe torn/stale pre-terminal values. */
    const uint32_t done = stat_done_.load(std::memory_order_acquire);
    const uint32_t finished = stat_finished_.load(std::memory_order_acquire);
    const uint64_t t64 = stat_total_items_64_.load(std::memory_order_acquire);
    const uint64_t n64 = stat_next_commit_ord_64_.load(std::memory_order_acquire);
    out.total_items = saturate_u32(t64);
    out.window_size = window_size_;
    out.next_commit_ord = saturate_u32(n64);
    out.buffered_items = stat_buffered_items_.load(std::memory_order_relaxed);
    out.failed = stat_failed_.load(std::memory_order_relaxed);
    out.done = done;
    out.total_items_64 = t64;
    out.next_commit_ord_64 = n64;
    out.finished = finished;
    out.drain_mode = drain_mode_;
    return SLC_OK;
}

} // namespace core
} // namespace sluice
