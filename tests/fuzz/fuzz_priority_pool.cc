#include "fuzz_harness.h"

#include <sluice/sluice_c.h>

#include <algorithm>
#include <array>
#include <atomic>
#include <chrono>
#include <cstdint>
#include <cstring>
#include <memory>
#include <thread>
#include <vector>

namespace {

using sluice_fuzz::FuzzContext;
using sluice_fuzz::FuzzCursor;

constexpr uint64_t kPoolWsTypeTag = UINT64_C(0x51C0FFEE70010001);

struct PoolWsState {
    std::atomic<uint32_t> inits{0u};
    std::atomic<uint32_t> destroys{0u};
    std::atomic<uint64_t> enters{0u};
    std::atomic<uint64_t> leaves{0u};
};

slc_err_t pool_ws_init(uint32_t slot_id, void* uctx, void** out_ws) {
    auto* st = static_cast<PoolWsState*>(uctx);
    auto* buf = new uint64_t(static_cast<uint64_t>(slot_id) + 1u);
    st->inits.fetch_add(1u, std::memory_order_relaxed);
    *out_ws = buf;
    return SLC_OK;
}

void pool_ws_destroy(uint32_t /*slot_id*/, void* uctx, void* ws) {
    auto* st = static_cast<PoolWsState*>(uctx);
    delete static_cast<uint64_t*>(ws);
    st->destroys.fetch_add(1u, std::memory_order_relaxed);
}

void pool_ws_enter(uint32_t /*slot_id*/, void* uctx, void* /*ws*/) {
    static_cast<PoolWsState*>(uctx)->enters.fetch_add(1u, std::memory_order_relaxed);
}

void pool_ws_leave(uint32_t /*slot_id*/, void* uctx, void* /*ws*/) {
    static_cast<PoolWsState*>(uctx)->leaves.fetch_add(1u, std::memory_order_relaxed);
}

struct PoolOracle {
    slc_engine_t eng = nullptr;
    bool has_ws = false;
    FuzzContext* fctx = nullptr;
    std::atomic<uint64_t> executed{0u};
    std::atomic<uint64_t> destroyed{0u};
    std::atomic<uint64_t> nested_accepted{0u};
};

struct HeapTaskCtx {
    PoolOracle* oracle = nullptr;
    bool try_borrow = false;
    bool try_nested_post = false;
    slc_priority_t nested_prio = SLC_PRIO_P0_EGRESS;
    slc_lane_class_t nested_cls = SLC_LANE_FAST;
    std::atomic<int> destroy_cnt{0};
};

struct IntrusiveNodeSlot {
    slc_task_node_t node{};
    PoolOracle* oracle = nullptr;
    std::atomic<int> pending{0};
    std::atomic<uint64_t> runs{0u};
};

void heap_task_destroy(void* raw) {
    auto* t = static_cast<HeapTaskCtx*>(raw);
    const int prev = t->destroy_cnt.fetch_add(1, std::memory_order_acq_rel);
    FUZZ_CHECK_MSG(*t->oracle->fctx, prev == 0, "PriorityPool task_ctx double destroy");
    t->oracle->destroyed.fetch_add(1u, std::memory_order_release);
    delete t;
}

void heap_task_fn(uint32_t slot_id, void* /*slot_ws*/, void* raw) {
    auto* t = static_cast<HeapTaskCtx*>(raw);
    PoolOracle* o = t->oracle;

    const uint32_t flags = slc_thread_context_flags();
    FUZZ_CHECK_MSG(*o->fctx,
                   (flags & SLC_THREAD_CTX_IN_WORKER) != 0u &&
                   (flags & SLC_THREAD_CTX_IN_CALLBACK) == 0u,
                   "unexpected worker thread ctx flags=0x%x", flags);
    FUZZ_CHECK(*o->fctx, slc_engine_in_worker_thread(o->eng));

    /* Class A self-destroy from worker MUST return SLC_ERR_SELF_DESTROY */
    FUZZ_CHECK(*o->fctx, slc_engine_destroy(o->eng, 0u) == SLC_ERR_SELF_DESTROY);

    if (t->try_borrow && o->has_ws) {
        uint32_t bid = UINT32_MAX;
        void* bws = nullptr;
        const slc_err_t brc = slc_slot_borrow(o->eng, kPoolWsTypeTag, &bid, &bws);
        FUZZ_CHECK_MSG(*o->fctx, brc == SLC_OK && bid == slot_id && bws != nullptr,
                       "slc_slot_borrow failed: rc=%d bid=%u slot=%u",
                       static_cast<int>(brc), bid, slot_id);
        FUZZ_CHECK(*o->fctx, *static_cast<uint64_t*>(bws) == static_cast<uint64_t>(slot_id) + 1u);
        /* Nested borrow while already borrowed returns BUSY */
        FUZZ_CHECK(*o->fctx, slc_slot_borrow(o->eng, kPoolWsTypeTag, &bid, &bws) == SLC_ERR_BUSY);
        FUZZ_CHECK(*o->fctx, slc_slot_unborrow(o->eng) == SLC_OK);
    }

    if (t->try_nested_post) {
        auto* child = new HeapTaskCtx();
        child->oracle = o;
        child->try_borrow = false;
        child->try_nested_post = false;
        const slc_err_t prc = slc_engine_post(o->eng, t->nested_prio, t->nested_cls,
                                              &heap_task_fn, child, &heap_task_destroy);
        if (prc == SLC_OK) {
            o->nested_accepted.fetch_add(1u, std::memory_order_relaxed);
        } else {
            FUZZ_CHECK(*o->fctx, prc == SLC_ERR_ENGINE_CLOSING);
            delete child;
        }
    }

    o->executed.fetch_add(1u, std::memory_order_release);
}

void intrusive_node_fn(uint32_t /*slot_id*/, void* /*slot_ws*/, void* raw) {
    auto* slot = static_cast<IntrusiveNodeSlot*>(raw);
    slot->runs.fetch_add(1u, std::memory_order_relaxed);
    slot->oracle->executed.fetch_add(1u, std::memory_order_relaxed);
    /* Node is already retired on worker dequeue; release our pending count */
    const int prev = slot->pending.fetch_sub(1, std::memory_order_acq_rel);
    FUZZ_CHECK_MSG(*slot->oracle->fctx, prev > 0, "IntrusiveNodeSlot pending underflow");
}

void run_fuzz(FuzzCursor& cursor, FuzzContext& ctx, uint64_t steps) {
    const uint64_t bounded_steps = cursor.from_libfuzzer_bytes()
        ? std::min<uint64_t>(steps, 64u)
        : std::min<uint64_t>(steps, 160u);

    PoolWsState ws_state;
    slc_slot_workspace_ops_t ws_ops{};
    FUZZ_CHECK(ctx, slc_slot_workspace_ops_init(&ws_ops, sizeof(ws_ops)) == SLC_OK);
    ws_ops.type_tag = kPoolWsTypeTag;
    ws_ops.workspace_bytes = sizeof(uint64_t);
    ws_ops.user_ctx = &ws_state;
    ws_ops.init = &pool_ws_init;
    ws_ops.destroy = &pool_ws_destroy;
    ws_ops.on_task_enter = &pool_ws_enter;
    ws_ops.on_task_leave = &pool_ws_leave;

    const bool use_ws = cursor.next_bool();
    const uint32_t n_threads = cursor.range_u32(1u, 3u);
    const bool use_hist = cursor.next_bool();
    const bool use_trace = cursor.next_bool();

    slc_engine_options_t eopts{};
    FUZZ_CHECK(ctx, slc_engine_options_init(&eopts, sizeof(eopts)) == SLC_OK);
    eopts.compute_threads = n_threads;
    eopts.fast_slow_weight_ratio = cursor.range_u32(0u, 4u);
    eopts.aging_threshold_seq = cursor.next_bool() ? cursor.range_u32(1u, 8u) : 0u;
    if (use_ws) {
        eopts.workspace_ops = &ws_ops;
    }
    if (use_hist) {
        eopts.flags = SLC_FLAG_LATENCY_HIST;
    }
    if (use_trace) {
        eopts.trace_ring_capacity = 64u;
        eopts.trace_init_mask = SLC_TRACE_MASK_ENGINE | SLC_TRACE_MASK_CANCEL;
    }

    slc_engine_t eng = nullptr;
    FUZZ_CHECK(ctx, slc_engine_create(&eopts, &eng) == SLC_OK);
    FUZZ_CHECK(ctx, slc_engine_worker_count(eng) == n_threads);
    FUZZ_CHECK(ctx, !slc_engine_in_worker_thread(eng));

    PoolOracle oracle;
    oracle.eng = eng;
    oracle.has_ws = use_ws;
    oracle.fctx = &ctx;

    constexpr size_t kNumNodes = 6u;
    std::array<IntrusiveNodeSlot, kNumNodes> nodes;
    for (size_t i = 0u; i < kNumNodes; ++i) {
        FUZZ_CHECK(ctx, slc_task_node_init(&nodes[i].node, sizeof(nodes[i].node)) == SLC_OK);
        nodes[i].oracle = &oracle;
    }

    uint64_t heap_accepted = 0u;
    uint64_t node_accepted = 0u;
    uint64_t tracked_ops = 0u;
    bool closing = false;
    uint64_t prev_completed_stat = 0u;

    for (uint64_t step = 0u; step < bounded_steps; ++step) {
        ctx.step = step;
        const uint32_t action = cursor.range_u32(0u, 11u);

        if (action <= 3u) {
            /* Submit heap-node task across P0/P1/P2 x Fast/Slow + optional SCOPED_SLOT / COMPLETION_DRAIN */
            slc_priority_t prio = static_cast<slc_priority_t>(cursor.range_u32(0u, 2u));
            const bool drain_flag = cursor.chance_pct(35u);
            if (cursor.next_bool()) {
                prio = static_cast<slc_priority_t>(prio | SLC_PRIO_FLAG_SCOPED_SLOT);
            }
            if (drain_flag) {
                prio = static_cast<slc_priority_t>(prio | SLC_PRIO_FLAG_COMPLETION_DRAIN);
            }
            const slc_lane_class_t cls = cursor.next_bool() ? SLC_LANE_FAST : SLC_LANE_SLOW;

            auto* tctx = new HeapTaskCtx();
            tctx->oracle = &oracle;
            tctx->try_borrow = use_ws && cursor.chance_pct(40u);
            tctx->try_nested_post = cursor.chance_pct(20u);
            tctx->nested_prio = static_cast<slc_priority_t>(cursor.range_u32(0u, 2u));
            tctx->nested_cls = cursor.next_bool() ? SLC_LANE_FAST : SLC_LANE_SLOW;

            const slc_err_t rc = slc_engine_post(eng, prio, cls, &heap_task_fn, tctx, &heap_task_destroy);
            ctx.trace("post prio=0x%x cls=%u rc=%d", static_cast<unsigned>(prio),
                      static_cast<unsigned>(cls), static_cast<int>(rc));
            if (rc == SLC_OK) {
                ++heap_accepted;
            } else {
                FUZZ_CHECK_MSG(ctx, rc == SLC_ERR_ENGINE_CLOSING,
                               "unexpected slc_engine_post rc=%d", static_cast<int>(rc));
                FUZZ_CHECK(ctx, closing);
                FUZZ_CHECK(ctx, tctx->destroy_cnt.load() == 0);
                delete tctx;
            }
        } else if (action == 4u || action == 5u) {
            /* Submit intrusive slc_task_node_t (including double-post BUSY probe) */
            const size_t idx = cursor.range_u32(0u, static_cast<uint32_t>(kNumNodes - 1u));
            IntrusiveNodeSlot& ns = nodes[idx];
            slc_priority_t prio = static_cast<slc_priority_t>(cursor.range_u32(0u, 2u));
            if (cursor.chance_pct(30u)) {
                prio = static_cast<slc_priority_t>(prio | SLC_PRIO_FLAG_COMPLETION_DRAIN);
            }
            const slc_lane_class_t cls = cursor.next_bool() ? SLC_LANE_FAST : SLC_LANE_SLOW;

            const int prev_pending = ns.pending.fetch_add(1, std::memory_order_acq_rel);
            const slc_err_t rc = slc_engine_post_node(eng, &ns.node, prio, cls,
                                                      &intrusive_node_fn, &ns, nullptr);
            ctx.trace("post_node idx=%zu prev_p=%d rc=%d", idx, prev_pending, static_cast<int>(rc));
            if (rc == SLC_OK) {
                ++node_accepted;
            } else {
                ns.pending.fetch_sub(1, std::memory_order_acq_rel);
                if (prev_pending == 0) {
                    FUZZ_CHECK(ctx, rc == SLC_ERR_ENGINE_CLOSING && closing);
                } else {
                    FUZZ_CHECK(ctx, rc == SLC_ERR_BUSY || (rc == SLC_ERR_ENGINE_CLOSING && closing));
                }
            }
        } else if (action == 6u) {
            /* Tracked ops begin / clone / end */
            const uint32_t sub = cursor.range_u32(0u, 2u);
            if (sub == 0u && tracked_ops < 4u) {
                const slc_err_t rc = slc_engine_track_op_begin(eng);
                if (closing) {
                    FUZZ_CHECK(ctx, rc == SLC_ERR_ENGINE_CLOSING);
                } else {
                    FUZZ_CHECK(ctx, rc == SLC_OK);
                    ++tracked_ops;
                }
                ctx.trace("track_begin rc=%d tracked=%llu", static_cast<int>(rc),
                          static_cast<unsigned long long>(tracked_ops));
            } else if (sub == 1u) {
                const slc_err_t rc = slc_engine_track_op_clone(eng);
                if (tracked_ops > 0u) {
                    FUZZ_CHECK(ctx, rc == SLC_OK);
                    ++tracked_ops;
                } else {
                    FUZZ_CHECK(ctx, rc == (closing ? SLC_ERR_ENGINE_CLOSING : SLC_ERR_INVALID_ARG));
                }
                ctx.trace("track_clone rc=%d tracked=%llu", static_cast<int>(rc),
                          static_cast<unsigned long long>(tracked_ops));
            } else if (tracked_ops > 0u) {
                FUZZ_CHECK(ctx, slc_engine_track_op_end(eng) == SLC_OK);
                --tracked_ops;
                ctx.trace("track_end tracked=%llu", static_cast<unsigned long long>(tracked_ops));
            }
        } else if (action == 7u) {
            /* Query lock-free stats, latency histograms, and trace ring */
            slc_engine_stats_t est{};
            est.struct_size = static_cast<uint32_t>(sizeof(est));
            est.abi_version = SLC_ENGINE_STATS_ABI_VERSION;
            FUZZ_CHECK(ctx, slc_engine_get_stats(eng, &est) == SLC_OK);
            FUZZ_CHECK(ctx, est.worker_count == n_threads);
            FUZZ_CHECK(ctx, est.completed_tasks >= prev_completed_stat);
            prev_completed_stat = est.completed_tasks;
            FUZZ_CHECK(ctx, est.tracked_ops == tracked_ops);

            slc_latency_hist_t qh{}, eh{};
            qh.struct_size = static_cast<uint32_t>(sizeof(qh));
            qh.abi_version = SLC_LATENCY_HIST_ABI_VERSION;
            eh.struct_size = static_cast<uint32_t>(sizeof(eh));
            eh.abi_version = SLC_LATENCY_HIST_ABI_VERSION;
            FUZZ_CHECK(ctx, slc_engine_get_latency(eng, &qh, &eh) == SLC_OK);
            if (!use_hist) {
                FUZZ_CHECK(ctx, qh.total_samples == 0u && eh.total_samples == 0u);
            }

            if (use_trace) {
                slc_trace_event_t tevs[16];
                size_t cnt = 0u;
                uint64_t dropped = 0u;
                uint32_t tflags = 0u;
                FUZZ_CHECK(ctx, slc_engine_drain_trace(eng, tevs, 16u, &cnt, &dropped, &tflags) == SLC_OK);
            }
        } else if (action == 8u) {
            /* If tracked_ops > 0, zero-timeout destroy MUST return SLC_ERR_BUSY and transition to closing */
            if (tracked_ops > 0u && step >= bounded_steps / 2u) {
                const slc_err_t rc = slc_engine_destroy(eng, 0u);
                FUZZ_CHECK_MSG(ctx, rc == SLC_ERR_BUSY,
                               "expected SLC_ERR_BUSY with tracked_ops=%llu, got %d",
                               static_cast<unsigned long long>(tracked_ops), static_cast<int>(rc));
                closing = true;
                ctx.trace("destroy_timeout0_busy tracked=%llu",
                          static_cast<unsigned long long>(tracked_ops));
            }
        } else if (action == 10u) {
            /* SLUICE_1.9 slc_engine_post_batch: all-intrusive / mixed / duplicate-node rollback */
            const uint32_t sub = cursor.range_u32(0u, 2u);
            if (sub == 2u) {
                /* Duplicate intrusive node rollback probe (must roll back node[0] to Idle, submitted == 0) */
                const size_t idx = cursor.range_u32(0u, static_cast<uint32_t>(kNumNodes - 1u));
                IntrusiveNodeSlot& ns = nodes[idx];
                if (ns.pending.load(std::memory_order_acquire) == 0) {
                    slc_engine_batch_item_t items[2]{};
                    for (int bi = 0; bi < 2; ++bi) {
                        items[bi].node_or_null = &ns.node;
                        items[bi].fn = &intrusive_node_fn;
                        items[bi].task_ctx = &ns;
                        items[bi].prio = static_cast<slc_priority_t>(cursor.range_u32(0u, 2u));
                        items[bi].lane_cls = cursor.next_bool() ? SLC_LANE_FAST : SLC_LANE_SLOW;
                    }
                    size_t submitted = 99u;
                    const slc_err_t rc = slc_engine_post_batch(eng, items, 2u, &submitted);
                    ctx.trace("post_batch dup idx=%zu rc=%d sub=%zu", idx, static_cast<int>(rc), submitted);
                    FUZZ_CHECK_MSG(ctx, rc == SLC_ERR_BUSY || (closing && rc == SLC_ERR_ENGINE_CLOSING),
                                   "dup post_batch unexpected rc=%d", static_cast<int>(rc));
                    FUZZ_CHECK_MSG(ctx, submitted == 0u,
                                   "dup post_batch submitted=%zu != 0", submitted);
                }
            } else {
                const bool allow_pooled = (sub == 1u);
                const size_t want = static_cast<size_t>(cursor.range_u32(1u, 4u));
                std::vector<slc_engine_batch_item_t> items;
                std::vector<size_t> node_idxs;
                std::vector<HeapTaskCtx*> heap_ctxs;
                items.reserve(want);
                node_idxs.reserve(want);
                heap_ctxs.reserve(want);

                bool used_node[kNumNodes]{};
                for (size_t bi = 0u; bi < want; ++bi) {
                    slc_engine_batch_item_t it{};
                    it.prio = static_cast<slc_priority_t>(cursor.range_u32(0u, 2u));
                    if (cursor.chance_pct(25u)) {
                        it.prio = static_cast<slc_priority_t>(it.prio | SLC_PRIO_FLAG_COMPLETION_DRAIN);
                    }
                    it.lane_cls = cursor.next_bool() ? SLC_LANE_FAST : SLC_LANE_SLOW;

                    bool use_intrusive = !allow_pooled || cursor.next_bool();
                    size_t picked = kNumNodes;
                    if (use_intrusive) {
                        for (size_t ni = 0u; ni < kNumNodes; ++ni) {
                            if (!used_node[ni] && nodes[ni].pending.load(std::memory_order_acquire) == 0) {
                                picked = ni;
                                break;
                            }
                        }
                    }
                    if (picked < kNumNodes) {
                        used_node[picked] = true;
                        nodes[picked].pending.fetch_add(1, std::memory_order_acq_rel);
                        it.node_or_null = &nodes[picked].node;
                        it.fn = &intrusive_node_fn;
                        it.task_ctx = &nodes[picked];
                        it.destroy_ctx = nullptr;
                        items.push_back(it);
                        node_idxs.push_back(picked);
                        heap_ctxs.push_back(nullptr);
                    } else if (allow_pooled) {
                        auto* tctx = new HeapTaskCtx();
                        tctx->oracle = &oracle;
                        tctx->try_borrow = use_ws && cursor.chance_pct(30u);
                        tctx->try_nested_post = false;
                        it.node_or_null = nullptr;
                        it.fn = &heap_task_fn;
                        it.task_ctx = tctx;
                        it.destroy_ctx = &heap_task_destroy;
                        items.push_back(it);
                        node_idxs.push_back(kNumNodes);
                        heap_ctxs.push_back(tctx);
                    }
                }
                if (!items.empty()) {
                    size_t submitted = 999u;
                    const slc_err_t rc = slc_engine_post_batch(eng, items.data(), items.size(), &submitted);
                    ctx.trace("post_batch sub=%u n=%zu -> rc=%d submitted=%zu",
                              sub, items.size(), static_cast<int>(rc), submitted);
                    FUZZ_CHECK(ctx, submitted <= items.size());
                    if (rc == SLC_OK) {
                        FUZZ_CHECK(ctx, submitted == items.size());
                    } else {
                        FUZZ_CHECK(ctx, closing && rc == SLC_ERR_ENGINE_CLOSING);
                    }
                    for (size_t bi = 0u; bi < submitted; ++bi) {
                        if (heap_ctxs[bi] != nullptr) {
                            ++heap_accepted;
                        } else {
                            ++node_accepted;
                        }
                    }
                    for (size_t bi = submitted; bi < items.size(); ++bi) {
                        if (heap_ctxs[bi] != nullptr) {
                            FUZZ_CHECK(ctx, heap_ctxs[bi]->destroy_cnt.load() == 0);
                            delete heap_ctxs[bi];
                        } else {
                            nodes[node_idxs[bi]].pending.fetch_sub(1, std::memory_order_acq_rel);
                        }
                    }
                }
            }
        } else if (action == 11u) {
            /* SLUICE_1.9 slc_cq_close_and_quiesce contract verification */
            slc_cq_options_t cq_opts{};
            FUZZ_CHECK(ctx, slc_cq_options_init(&cq_opts, sizeof(cq_opts)) == SLC_OK);
            slc_cq_t cq = nullptr;
            FUZZ_CHECK(ctx, slc_cq_create(&cq_opts, &cq) == SLC_OK);
            slc_cq_node_t cqn[2];
            const size_t n_post = static_cast<size_t>(cursor.range_u32(1u, 2u));
            for (size_t ci = 0u; ci < n_post; ++ci) {
                FUZZ_CHECK(ctx, slc_cq_node_init(&cqn[ci], sizeof(cqn[ci])) == SLC_OK);
                FUZZ_CHECK(ctx, slc_cq_post(cq, &cqn[ci], nullptr, static_cast<uint64_t>(ci + 1u), SLC_OK) == SLC_OK);
            }
            uint64_t active = 99u;
            FUZZ_CHECK(ctx, slc_cq_close_and_quiesce(cq, &active) == SLC_ERR_BUSY);
            FUZZ_CHECK(ctx, active == static_cast<uint64_t>(n_post));
            slc_cq_node_t late_node{};
            FUZZ_CHECK(ctx, slc_cq_node_init(&late_node, sizeof(late_node)) == SLC_OK);
            FUZZ_CHECK(ctx, slc_cq_post(cq, &late_node, nullptr, 999u, SLC_OK) == SLC_ERR_ENGINE_CLOSING);
            slc_cq_event_t evs[4];
            uint32_t dflags = 0u;
            FUZZ_CHECK(ctx, slc_cq_drain(cq, evs, 4u, &dflags) == n_post);
            FUZZ_CHECK(ctx, slc_cq_close_and_quiesce(cq, &active) == SLC_OK);
            FUZZ_CHECK(ctx, active == 0u);
            FUZZ_CHECK(ctx, slc_cq_destroy(cq) == SLC_OK);
        } else {
            /* Request close late in sequence */
            if (!closing && step >= (bounded_steps * 3u) / 4u && cursor.chance_pct(40u)) {
                FUZZ_CHECK(ctx, slc_engine_request_close(eng) == SLC_OK);
                closing = true;
                ctx.trace("engine_request_close");
            }
        }
    }

    /* Release remaining tracked ops so Phase 1 Quiesce can complete */
    while (tracked_ops > 0u) {
        FUZZ_CHECK(ctx, slc_engine_track_op_end(eng) == SLC_OK);
        --tracked_ops;
    }

    /* Quiesce & destroy engine cleanly */
    FUZZ_CHECK(ctx, slc_engine_destroy(eng, 5000u) == SLC_OK);

    /* Post-quiesce exact retirement invariants */
    const uint64_t total_heap = heap_accepted + oracle.nested_accepted.load(std::memory_order_acquire);
    const uint64_t total_all = total_heap + node_accepted;
    FUZZ_CHECK_MSG(ctx, oracle.destroyed.load(std::memory_order_acquire) == total_heap,
                   "heap task destroy_ctx mismatch: destroyed=%llu expected=%llu",
                   static_cast<unsigned long long>(oracle.destroyed.load()),
                   static_cast<unsigned long long>(total_heap));
    FUZZ_CHECK_MSG(ctx, oracle.executed.load(std::memory_order_acquire) == total_all,
                   "executed task mismatch: executed=%llu expected=%llu",
                   static_cast<unsigned long long>(oracle.executed.load()),
                   static_cast<unsigned long long>(total_all));
    if (use_ws) {
        FUZZ_CHECK_MSG(ctx,
                       ws_state.inits.load() == n_threads && ws_state.destroys.load() == n_threads,
                       "workspace init/destroy mismatch: inits=%u destroys=%u n=%u",
                       ws_state.inits.load(), ws_state.destroys.load(), n_threads);
        FUZZ_CHECK_MSG(ctx, ws_state.enters.load() == ws_state.leaves.load(),
                       "workspace enter/leave mismatch: enters=%llu leaves=%llu",
                       static_cast<unsigned long long>(ws_state.enters.load()),
                       static_cast<unsigned long long>(ws_state.leaves.load()));
    }
}

} // namespace

SLUICE_FUZZ_ENTRYPOINT("priority_pool",
                       UINT64_C(0x9210700100000001),
                       128u,
                       8u,
                       run_fuzz)
