#include "core/completion_queue.h"

#include "core/abi_utils.h"
#include "core/op_state.h"
#include "core/platform_thread.h"
#include "core/test_hooks.h"
#include "core/worker_slot.h"

#include <cassert>
#include <cstring>

#if defined(_MSC_VER) && (defined(_M_X64) || defined(_M_IX86))
#include <intrin.h>
#endif

#if defined(SLUICE_ENABLE_TEST_HOOKS)
SLUICE_DECLARE_TEST_HOOK(void, sluice_test_on_cq_push_mid, (void))
SLUICE_DECLARE_TEST_HOOK(void, sluice_test_on_cq_before_push_stub, (void))
#endif

namespace sluice {
namespace core {

namespace {

constexpr size_t kCqOptsBoundaries[] = {
    offsetof(slc_cq_options_t, abi_version) + sizeof(uint32_t),
    offsetof(slc_cq_options_t, wake_fn) + sizeof(slc_cq_wake_fn_t),
    offsetof(slc_cq_options_t, wake_ctx) + sizeof(void*),
    offsetof(slc_cq_options_t, flags) + sizeof(uint32_t),
    sizeof(slc_cq_options_t),
};

inline void cpu_relax_or_yield(int iter) noexcept {
    if (iter < 8) {
#if defined(_MSC_VER) && (defined(_M_X64) || defined(_M_IX86))
        _mm_pause();
#elif defined(__x86_64__) || defined(__i386__)
        __builtin_ia32_pause();
#elif defined(__aarch64__) || defined(__arm__)
        asm volatile("yield" ::: "memory");
#endif
    } else {
        platform_yield();
    }
}

} // namespace

slc_err_t CompletionQueueCore::node_init(slc_cq_node_t* raw, size_t node_size) noexcept {
    if (raw == nullptr || (reinterpret_cast<uintptr_t>(raw) % alignof(CqNode)) != 0u) {
        return SLC_ERR_INVALID_ARG;
    }
    if (node_size != sizeof(slc_cq_node_t)) {
        return SLC_ERR_ABI_MISMATCH;
    }
    auto* n = ::new (static_cast<void*>(raw->storage)) CqNode();
    n->link.state.store(kIdle, std::memory_order_release);
    return SLC_OK;
}

slc_err_t CompletionQueueCore::arm_cq_node(slc_cq_node_t* raw, CqNode** out) noexcept {
    if (raw == nullptr || out == nullptr ||
        (reinterpret_cast<uintptr_t>(raw) % alignof(CqNode)) != 0u) {
        return SLC_ERR_INVALID_ARG;
    }
    auto* n = std::launder(reinterpret_cast<CqNode*>(raw->storage));
    uint32_t expected = kIdle;
    if (!n->link.state.compare_exchange_strong(
            expected, kArmed, std::memory_order_acq_rel, std::memory_order_acquire)) {
        return (expected == kArmed) ? SLC_ERR_BUSY : SLC_ERR_INVALID_ARG;
    }
    *out = n;
    return SLC_OK;
}

slc_err_t CompletionQueueCore::create(const slc_cq_options_t* opts,
                                      CompletionQueueCore** out) noexcept {
    static_assert(std::is_standard_layout<CompletionQueueCore>::value,
                  "CompletionQueueCore must remain standard-layout for offsetof layout verification");
    static_assert(alignof(CompletionQueueCore) >= kCacheLineBytes,
                  "CompletionQueueCore must be aligned to kCacheLineBytes");
    static_assert(offsetof(CompletionQueueCore, head_) >= kCacheLineBytes &&
                  (offsetof(CompletionQueueCore, head_) % kCacheLineBytes) == 0u,
                  "CompletionQueueCore Z1a (head_) must be isolated from Z0");
    static_assert(offsetof(CompletionQueueCore, ww_) >=
                  offsetof(CompletionQueueCore, head_) + kCacheLineBytes &&
                  (offsetof(CompletionQueueCore, ww_) % kCacheLineBytes) == 0u,
                  "CompletionQueueCore Z1b (ww_) must be isolated from Z1a (head_)");
    static_assert(offsetof(CompletionQueueCore, bs_) >=
                  offsetof(CompletionQueueCore, ww_) + kCacheLineBytes &&
                  (offsetof(CompletionQueueCore, bs_) % kCacheLineBytes) == 0u,
                  "CompletionQueueCore Z2 (bs_/wp_/stub_) must be isolated from Z1b");
    static_assert(offsetof(CompletionQueueCore, tail_) >=
                  offsetof(CompletionQueueCore, stub_) + sizeof(CqLink) &&
                  offsetof(CompletionQueueCore, tail_) >=
                  offsetof(CompletionQueueCore, bs_) + kCacheLineBytes &&
                  (offsetof(CompletionQueueCore, tail_) % kCacheLineBytes) == 0u,
                  "CompletionQueueCore Z3 (tail_) must be isolated from Z2 (incl. stub_)");
    static_assert(offsetof(CompletionQueueCore, dmu_) >=
                  offsetof(CompletionQueueCore, tail_) + kCacheLineBytes &&
                  (offsetof(CompletionQueueCore, dmu_) % kCacheLineBytes) == 0u,
                  "CompletionQueueCore Z4 (dmu_/dcv_) must be isolated from Z3");
    if (out != nullptr) {
        *out = nullptr;
    }
    if (out == nullptr) {
        return SLC_ERR_INVALID_ARG;
    }

    slc_cq_options_t local_opts{};
    local_opts.struct_size = static_cast<uint32_t>(sizeof(local_opts));
    local_opts.abi_version = SLC_ABI_VERSION_1_3;

    if (opts != nullptr) {
        if (!copy_versioned_input_struct(opts, local_opts, kCqOptsBoundaries)) {
            return SLC_ERR_ABI_MISMATCH;
        }
    }
    if (local_opts.flags != 0u || local_opts.reserved0 != 0u) {
        return SLC_ERR_INVALID_ARG;
    }

    if (!fork_guard_ensure_registered()) {
        return SLC_ERR_NO_MEM;
    }
    const uint64_t gen = fork_guard_generation();

    auto* cq = new (std::nothrow) CompletionQueueCore(gen, local_opts.wake_fn, local_opts.wake_ctx);
    if (cq == nullptr) {
        return SLC_ERR_NO_MEM;
    }
    *out = cq;
    return SLC_OK;
}

bool CompletionQueueCore::enqueue_link(CqLink* n) noexcept {
    return enqueue_link_batch(n, n, 1u);
}

bool CompletionQueueCore::enqueue_link_batch(CqLink* batch_head, CqLink* batch_tail,
                                             size_t count) noexcept {
    assert(batch_head != nullptr && batch_tail != nullptr && count > 0u);
    const uint64_t saved_fork_gen = create_fork_gen_;
    ww_.fetch_add(1u, std::memory_order_acq_rel); /* P0 */
    batch_tail->next.store(nullptr, std::memory_order_relaxed);
    CqLink* prev = head_.exchange(batch_tail, std::memory_order_acq_rel); /* P1 */
#if defined(SLUICE_ENABLE_TEST_HOOKS)
    if (auto fn = SLUICE_GET_TEST_HOOK(sluice_test_on_cq_push_mid); fn != nullptr) {
        fn();
    }
#endif
    /* Increment posted count BEFORE publishing prev->next so observer loading
     * popped(acquire) -> posted(relaxed) always sees posted >= popped (incl. ARM64). */
    stat_posted_events_.fetch_add(static_cast<uint64_t>(count), std::memory_order_relaxed);
    prev->next.store(batch_head, (wake_fn_ != nullptr)
                                     ? std::memory_order_seq_cst
                                     : std::memory_order_release); /* P2 */

    if (wake_fn_ != nullptr) {
        if (!wp_.exchange(true, std::memory_order_seq_cst)) { /* P3 */
            stat_wake_count_.fetch_add(1u, std::memory_order_relaxed);
            {
                TlsCallbackScope cb_scope(SLC_THREAD_CTX_IN_WAKE_FN);
                wake_fn_(wake_ctx_);
            }
            if (fork_guard_generation() != saved_fork_gen) {
                /* Child process after fork() inside wake_fn_: unwind immediately without
                 * touching inherited ww_ / dmu_ / dcv_ state. */
                return false;
            }
        }
    }

    /* P4 */
    for (uint64_t c = ww_.load(std::memory_order_relaxed);;) {
        if ((c & kWait) != 0u) {
            LockGuard lk(dmu_);
            if ((ww_.fetch_sub(1u, std::memory_order_acq_rel) & ~kWait) == 1u) {
                dcv_.notify_all();
            }
            break;
        }
        if (ww_.compare_exchange_weak(
                c, c - 1u, std::memory_order_acq_rel, std::memory_order_relaxed)) {
            break;
        }
    }
    return true;
}

void CompletionQueueCore::fill_event_and_detach(CqLink* pop, slc_cq_event_t& out_ev) noexcept {
    static_assert(sizeof(void*) <= 8u && sizeof(uintptr_t) <= 8u,
                  "SLC_CQ_EVENT_LANE_PERMIT packs permit_ctx into 64 bits");
    out_ev = {};
    const uint32_t kind = pop->kind;
    out_ev.kind = kind;
    /* OpState-backed SLC_CQ_EVENT_TIMER (slc_timer_arm_op) keeps cq_link.state == 0,
     * while CqNode-backed SLC_CQ_EVENT_TIMER (slc_timer_t) carries state == kArmed. */
    const bool is_op_timer =
        (kind == SLC_CQ_EVENT_TIMER && pop->state.load(std::memory_order_relaxed) != kArmed);
    if (kind == SLC_CQ_EVENT_GATE || kind == SLC_CQ_EVENT_LANE ||
        kind == SLC_CQ_EVENT_LANE_PERMIT || is_op_timer) {
        auto* op = reinterpret_cast<OpState*>(pop);
        out_ev.op_ec = static_cast<slc_err_t>(op->result_code);
        if (kind == SLC_CQ_EVENT_LANE_PERMIT) {
            if (out_ev.op_ec == SLC_OK) {
                const uint64_t pbits =
                    static_cast<uint64_t>(reinterpret_cast<uintptr_t>(op->payload.lane.permit_ctx));
                const uint32_t lo32 = static_cast<uint32_t>(pbits & UINT64_C(0xFFFFFFFF));
                const uint32_t hi32 = static_cast<uint32_t>(pbits >> 32);
                std::memcpy(&out_ev.leaf_rc, &lo32, sizeof(lo32));
                out_ev.reserved = hi32;
                out_ev.lease = op->payload.lane.mode.token.permit_token;
            } else {
                out_ev.leaf_rc = SLC_OK;
                out_ev.reserved = 0u;
                out_ev.lease = 0u;
            }
        } else {
            out_ev.leaf_rc = (kind == SLC_CQ_EVENT_LANE)
                ? static_cast<slc_err_t>(op->payload.lane.rc_or_snap.lane_leaf_rc)
                : SLC_OK;
            out_ev.reserved = 0u;
            out_ev.lease = (kind == SLC_CQ_EVENT_GATE) ? op->payload.gate.lease_token : 0u;
        }
        out_ev.user_ctx = op->cb_ctx;
        out_ev.user_tag = op->cq_user_tag;
        /* Zero writes to OpState */
    } else {
        /* USER_NODE, GROUP_DRAINED, COMMITTER_DONE, and SLUICE_1.5 COMMITTER_READY CqNode events */
        auto* node = reinterpret_cast<CqNode*>(pop);
        out_ev.op_ec = static_cast<slc_err_t>(node->op_ec);
        out_ev.leaf_rc = static_cast<slc_err_t>(node->leaf_rc);
        out_ev.reserved = 0u;
        out_ev.lease = 0u;
        out_ev.user_ctx = node->user_ctx;
        out_ev.user_tag = node->user_tag;
        node->link.state.store(kIdle, std::memory_order_release);
    }
}

slc_err_t CompletionQueueCore::post(slc_cq_node_t* raw, void* user_ctx,
                                    uint64_t user_tag, slc_err_t op_ec) noexcept {
    if (raw == nullptr) {
        return SLC_ERR_INVALID_ARG;
    }
    if (is_fork_poisoned()) {
        return SLC_ERR_FORK_POISONED;
    }
    CqNode* n = nullptr;
    slc_err_t rc = arm_cq_node(raw, &n);
    if (rc != SLC_OK) {
        return rc;
    }
    if (!try_add_binding()) {
        n->link.state.store(kIdle, std::memory_order_release);
        return SLC_ERR_ENGINE_CLOSING;
    }
    n->link.kind = SLC_CQ_EVENT_USER_NODE;
    n->op_ec = static_cast<int32_t>(op_ec);
    n->leaf_rc = static_cast<int32_t>(SLC_OK);
    n->user_ctx = user_ctx;
    n->user_tag = user_tag;
    n->aux_ptr = nullptr;
    if (!enqueue_link(&n->link)) {
        return SLC_ERR_FORK_POISONED;
    }
    return SLC_OK;
}

size_t CompletionQueueCore::drain(slc_cq_event_t* out_events, size_t max_events,
                                  uint32_t* out_flags) noexcept {
    if (out_flags != nullptr) {
        *out_flags = 0u;
    }
    if (out_events == nullptr || max_events == 0u || is_fork_poisoned()) {
        return 0u;
    }
    const bool prev_draining = draining_guard_.exchange(true, std::memory_order_acq_rel);
    if (prev_draining) {
#if !defined(NDEBUG)
        assert(!prev_draining && "slc_cq_drain is single-consumer only");
#endif
        if (out_flags != nullptr) {
            *out_flags = SLC_CQ_FLAG_TRANSIENT_EMPTY;
        }
        return 0u;
    }
    struct DrainGuard {
        std::atomic<bool>& g;
        ~DrainGuard() noexcept {
            g.store(false, std::memory_order_release);
        }
    } dg{draining_guard_};

    size_t cnt = 0u;
    uint32_t fl = 0u;

    auto push_stub = [&]() noexcept {
        stub_.next.store(nullptr, std::memory_order_relaxed);
        CqLink* p = head_.exchange(&stub_, std::memory_order_acq_rel);
        p->next.store(&stub_, std::memory_order_release);
    };

    for (;;) {
        bool tr = false;
        size_t batch_popped = 0u;
        while (cnt < max_events) {
            CqLink* t = tail_;
            CqLink* nx = t->next.load(std::memory_order_acquire);
            CqLink* pop = nullptr;
            if (t == &stub_) {
                if (nx == nullptr) {
                    if (head_.load(std::memory_order_acquire) != &stub_) {
                        tr = true; /* W1 */
                    }
                    break;
                }
                tail_ = t = nx;
                nx = t->next.load(std::memory_order_acquire);
            }
            if (nx != nullptr) {
                tail_ = nx;
                pop = t;
            } else {
                if (t != head_.load(std::memory_order_acquire)) {
                    tr = true; /* W2 */
                    break;
                }
#if defined(SLUICE_ENABLE_TEST_HOOKS)
                if (auto fn = SLUICE_GET_TEST_HOOK(sluice_test_on_cq_before_push_stub);
                    fn != nullptr) {
                    fn();
                }
#endif
                push_stub();
                nx = t->next.load(std::memory_order_acquire);
                if (nx != nullptr) {
                    tail_ = nx;
                    pop = t;
                } else {
                    tr = true; /* W3 */
                    break;
                }
            }
            fill_event_and_detach(pop, out_events[cnt++]);
            ++batch_popped;
        }
        if (batch_popped != 0u) {
            const uint64_t prev_popped = stat_popped_events_.load(std::memory_order_relaxed);
            stat_popped_events_.store(prev_popped + static_cast<uint64_t>(batch_popped),
                                      std::memory_order_release);
            bs_.fetch_sub(batch_popped, std::memory_order_acq_rel);
        }

        if (cnt == max_events) {
            fl = SLC_CQ_FLAG_MORE;
            break;
        }
        if (tr) {
            bool ok = false;
            for (int i = 0; i < 16; ++i) {
                if (tail_->next.load(std::memory_order_acquire) != nullptr) {
                    ok = true;
                    break;
                }
                cpu_relax_or_yield(i);
            }
            if (ok) {
                continue;
            }
        }
        if (wake_fn_ != nullptr) {
            wp_.store(false, std::memory_order_seq_cst); /* C_Y */
            if (tail_->next.load(std::memory_order_seq_cst) != nullptr) { /* C_X */
                continue;
            }
        } else if (tail_->next.load(std::memory_order_acquire) != nullptr) {
            continue;
        }
        if (tr || head_.load(std::memory_order_acquire) != tail_) {
            fl = SLC_CQ_FLAG_TRANSIENT_EMPTY;
            const uint64_t prev_tr = stat_transient_empty_count_.load(std::memory_order_relaxed);
            stat_transient_empty_count_.store(prev_tr + 1u, std::memory_order_relaxed);
        }
        break;
    }

    if (out_flags != nullptr) {
        *out_flags = fl;
    }
    return cnt;
}

slc_err_t CompletionQueueCore::get_stats(slc_cq_stats_t& out) const noexcept {
    if (is_fork_poisoned()) {
        return SLC_ERR_FORK_POISONED;
    }
    const uint64_t bs = bs_.load(std::memory_order_acquire);
    const uint64_t popped = stat_popped_events_.load(std::memory_order_acquire);
    const uint64_t posted = stat_posted_events_.load(std::memory_order_relaxed);
    out.closed = ((bs & kClosed) != 0u) ? 1u : 0u;
    out.reserved0 = 0u;
    out.active_bindings = bs & ~kClosed;
    out.pending_events = (posted >= popped) ? (posted - popped) : 0u;
    out.posted_events = posted;
    out.popped_events = popped;
    out.dropped_events = 0u;
    out.wake_count = stat_wake_count_.load(std::memory_order_relaxed);
    out.transient_empty_count = stat_transient_empty_count_.load(std::memory_order_relaxed);
    return SLC_OK;
}

slc_err_t CompletionQueueCore::close() noexcept {
    if (is_fork_poisoned()) {
        return SLC_ERR_FORK_POISONED;
    }
    bs_.fetch_or(kClosed, std::memory_order_acq_rel);
    return SLC_OK;
}

slc_err_t CompletionQueueCore::close_and_quiesce(uint64_t* out_active_bindings) noexcept {
    if (out_active_bindings != nullptr) {
        *out_active_bindings = 0u;
    }
    if (is_fork_poisoned()) {
        return SLC_ERR_FORK_POISONED;
    }
    if ((tls_thread_context_flags() & SLC_THREAD_CTX_IN_WAKE_FN) != 0u) {
        return SLC_ERR_WOULD_DEADLOCK;
    }
    const uint64_t prev_bs = bs_.fetch_or(kClosed, std::memory_order_acq_rel);
    const uint64_t active = prev_bs & ~kClosed;
    if (out_active_bindings != nullptr) {
        *out_active_bindings = active;
    }
    if (active != 0u) {
        return SLC_ERR_BUSY;
    }
    const uint64_t ww = ww_.load(std::memory_order_acquire) & ~kWait;
    if (ww != 0u) {
        return SLC_ERR_BUSY;
    }
    if (draining_guard_.load(std::memory_order_acquire)) {
        return SLC_ERR_BUSY;
    }
    if (head_.load(std::memory_order_acquire) != &stub_ ||
        stub_.next.load(std::memory_order_acquire) != nullptr) {
        return SLC_ERR_BUSY;
    }
    return SLC_OK;
}

slc_err_t CompletionQueueCore::destroy() noexcept {
    if (is_fork_poisoned()) {
        return SLC_ERR_FORK_POISONED;
    }
    if (g_tls_slot.engine != nullptr || tls_in_any_sluice_callback()) {
        return SLC_ERR_WOULD_DEADLOCK;
    }
    for (uint64_t e = bs_.load(std::memory_order_acquire);;) {
        if ((e & ~kClosed) != 0u) {
            return SLC_ERR_BUSY;
        }
        if ((e & kClosed) != 0u ||
            bs_.compare_exchange_weak(
                e, kClosed, std::memory_order_acq_rel, std::memory_order_acquire)) {
            break;
        }
    }
    if ((ww_.load(std::memory_order_acquire) & ~kWait) != 0u) {
        LockGuard lk(dmu_);
        ww_.fetch_or(kWait, std::memory_order_acq_rel);
        while ((ww_.load(std::memory_order_acquire) & ~kWait) != 0u) {
            dcv_.wait(dmu_);
        }
    }
    assert(tail_ == &stub_ &&
           head_.load(std::memory_order_acquire) == &stub_ &&
           stub_.next.load(std::memory_order_acquire) == nullptr);
    delete this;
    return SLC_OK;
}

} // namespace core
} // namespace sluice
