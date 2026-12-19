#include "fuzz_harness.h"

#include <sluice/sluice_c.h>

#include <algorithm>
#include <atomic>
#include <cstdint>
#include <cstdio>
#include <cstring>
#include <mutex>
#include <thread>
#include <vector>

namespace {

using sluice_fuzz::FuzzContext;
using sluice_fuzz::FuzzCursor;

void validate_trace_event(FuzzContext& ctx,
                          const slc_trace_event_t& ev,
                          uint64_t& last_seq) noexcept {
    FUZZ_CHECK_MSG(ctx, ev.event_seq > last_seq,
                   "non-monotonic event_seq: cur=%llu prev=%llu",
                   static_cast<unsigned long long>(ev.event_seq),
                   static_cast<unsigned long long>(last_seq));
    last_seq = ev.event_seq;

    FUZZ_CHECK_MSG(ctx, ev.kind >= SLC_TRACE_EV_ENQUEUED && ev.kind <= SLC_TRACE_EV_FAST_GRANT,
                   "corrupt trace event kind=%u (seq=%llu)",
                   static_cast<unsigned>(ev.kind),
                   static_cast<unsigned long long>(ev.event_seq));
    FUZZ_CHECK_MSG(ctx, ev.primitive >= SLC_TRACE_PRIM_ENGINE &&
                            ev.primitive <= SLC_TRACE_PRIM_TIMER,
                   "corrupt trace primitive=%u (seq=%llu)",
                   static_cast<unsigned>(ev.primitive),
                   static_cast<unsigned long long>(ev.event_seq));
    FUZZ_CHECK_MSG(ctx, ev.wait_reason <= SLC_WAIT_REASON_COMMITTER_REORDER_GAP,
                   "corrupt wait_reason=%u (seq=%llu)",
                   static_cast<unsigned>(ev.wait_reason),
                   static_cast<unsigned long long>(ev.event_seq));
    FUZZ_CHECK_MSG(ctx, ev.wake_reason <= SLC_WAKE_REASON_OP_CANCEL_UNBLOCK,
                   "corrupt wake_reason=%u (seq=%llu)",
                   static_cast<unsigned>(ev.wake_reason),
                   static_cast<unsigned long long>(ev.event_seq));
    FUZZ_CHECK_MSG(ctx, ev.cancel_source <= SLC_CANCEL_SRC_GROUP_DESTROY_CLEANUP,
                   "corrupt cancel_source=%u (seq=%llu)",
                   static_cast<unsigned>(ev.cancel_source),
                   static_cast<unsigned long long>(ev.event_seq));
    FUZZ_CHECK_MSG(ctx, ev.lane_cls == SLC_LANE_FAST || ev.lane_cls == SLC_LANE_SLOW ||
                            ev.lane_cls == 0xFFu,
                   "corrupt lane_cls=%u (seq=%llu)",
                   static_cast<unsigned>(ev.lane_cls),
                   static_cast<unsigned long long>(ev.event_seq));
    FUZZ_CHECK_MSG(ctx, ev.prio <= SLC_PRIO_P2_INGRESS || ev.prio == 0xFFu,
                   "corrupt prio=%u (seq=%llu)",
                   static_cast<unsigned>(ev.prio),
                   static_cast<unsigned long long>(ev.event_seq));
    FUZZ_CHECK_MSG(ctx, (ev.flags & static_cast<uint8_t>(~0x3Fu)) == 0u,
                   "corrupt flags=0x%x (seq=%llu)",
                   static_cast<unsigned>(ev.flags),
                   static_cast<unsigned long long>(ev.event_seq));
    FUZZ_CHECK_MSG(ctx, ev.status_code <= 0 || ev.status_code == SLC_PENDING,
                   "unexpected positive status_code=%d (seq=%llu)",
                   static_cast<int>(ev.status_code),
                   static_cast<unsigned long long>(ev.event_seq));
    FUZZ_CHECK_MSG(ctx, ev.obj_id >= 1u,
                   "invalid obj_id=%u (seq=%llu)",
                   ev.obj_id, static_cast<unsigned long long>(ev.event_seq));
}

struct GateWaitCtx {
    std::atomic<bool> done{false};
    std::atomic<slc_err_t> ec{SLC_OK};
    std::atomic<slc_lease_token_t> lease{0u};
};

struct LaneWaitCtx {
    std::atomic<bool> done{false};
};

struct BatchRecord {
    uint64_t min_seq = 0u;
    uint64_t max_seq = 0u;
    uint64_t dropped = 0u;
    size_t count = 0u;
};

void noop_work(uint32_t /*slot_id*/, void* /*slot_ws*/, void* task_ctx) {
    if (task_ctx != nullptr) {
        static_cast<std::atomic<uint64_t>*>(task_ctx)->fetch_add(
            1u, std::memory_order_release);
    }
}

void gate_done_cb(void* raw_ctx, slc_err_t ec, slc_lease_token_t lease) {
    GateWaitCtx* gctx = static_cast<GateWaitCtx*>(raw_ctx);
    gctx->ec.store(ec, std::memory_order_relaxed);
    gctx->lease.store(lease, std::memory_order_relaxed);
    gctx->done.store(true, std::memory_order_release);
}

slc_err_t noop_leaf(uint32_t /*pid*/, void* /*pctx*/, void* /*lctx*/) { return SLC_OK; }

void lane_done_cb(void* raw_ctx, slc_err_t /*op_ec*/, slc_err_t /*leaf_rc*/) {
    LaneWaitCtx* lctx = static_cast<LaneWaitCtx*>(raw_ctx);
    lctx->done.store(true, std::memory_order_release);
}

void run_fuzz(FuzzCursor& cursor, FuzzContext& ctx, uint64_t steps) {
    static constexpr uint32_t kCaps[3] = {64u, 128u, 256u};
    const uint32_t cap = kCaps[cursor.range_u32(0u, 2u)];
    const uint32_t init_mask = cursor.chance_pct(50u) ? SLC_TRACE_MASK_ALL : SLC_TRACE_MASK_WAIT_DIAG;

    ctx.trace("trace_ring cap=%u init_mask=0x%x steps=%llu",
              cap, init_mask, static_cast<unsigned long long>(steps));

    slc_engine_options_t eopts;
    FUZZ_CHECK(ctx, slc_engine_options_init(&eopts, sizeof(eopts)) == SLC_OK);
    eopts.compute_threads = 2u;
    eopts.trace_ring_capacity = cap;
    eopts.trace_init_mask = init_mask;

    slc_engine_t eng = nullptr;
    FUZZ_CHECK(ctx, slc_engine_create(&eopts, &eng) == SLC_OK);

    slc_gate_t gate = nullptr;
    FUZZ_CHECK(ctx, slc_gate_create(eng, 16, 4, true, &gate) == SLC_OK);

    slc_lane_options_t lopts;
    FUZZ_CHECK(ctx, slc_lane_options_init(&lopts, sizeof(lopts)) == SLC_OK);
    lopts.capacity_k = 2u;
    lopts.fast_reserve_k = 1u;
    slc_lane_t lane = nullptr;
    FUZZ_CHECK(ctx, slc_lane_create_ex(eng, &lopts, &lane) == SLC_OK);

    std::atomic<bool> stop{false};
    std::atomic<uint64_t> busy_seen{0u};
    std::atomic<uint64_t> events_drained{0u};
    std::atomic<uint64_t> posted_tasks{0u};
    std::atomic<uint64_t> completed_tasks{0u};
    std::atomic<int> producers_done{0};

    std::mutex batch_mu;
    std::vector<BatchRecord> batches;
    batches.reserve(1024u);

    auto record_batch = [&](const slc_trace_event_t* buf, size_t cnt, uint64_t dropped) {
        if (cnt > 0u) {
            uint64_t intra_seq = 0u;
            for (size_t i = 0u; i < cnt; ++i) {
                validate_trace_event(ctx, buf[i], intra_seq);
            }
            BatchRecord rec;
            rec.min_seq = buf[0].event_seq;
            rec.max_seq = buf[cnt - 1u].event_seq;
            rec.dropped = dropped;
            rec.count = cnt;
            std::lock_guard<std::mutex> lk(batch_mu);
            batches.push_back(rec);
            events_drained.fetch_add(cnt, std::memory_order_relaxed);
        }
    };

    const uint64_t ops_per_producer = std::max<uint64_t>(16u, steps / 3u);

    std::vector<std::thread> producers;
    producers.reserve(3u);
    for (int p = 0; p < 3; ++p) {
        const uint64_t pseed = cursor.fork_child_seed(UINT64_C(0x1000) + static_cast<uint64_t>(p));
        producers.emplace_back([&, pseed, p]() {
            FuzzCursor prng(pseed);
            for (uint64_t i = 0u; i < ops_per_producer; ++i) {
                const uint32_t kind = prng.range_u32(0u, 4u);
                if (kind == 0u) {
                    /* Engine post burst (tracked so post-quiesce drain runs after workers finish) */
                    posted_tasks.fetch_add(1u, std::memory_order_relaxed);
                    const slc_err_t rc = slc_engine_post(
                        eng,
                        static_cast<slc_priority_t>(prng.range_u32(0u, 2u)),
                        prng.next_bool() ? SLC_LANE_FAST : SLC_LANE_SLOW,
                        noop_work, &completed_tasks, nullptr);
                    if (rc != SLC_OK) {
                        posted_tasks.fetch_sub(1u, std::memory_order_relaxed);
                    }
                } else if (kind == 1u) {
                    /* Gate try_acquire / release */
                    slc_lease_token_t lease = 0u;
                    const slc_err_t rc = slc_gate_try_acquire(
                        gate, nullptr, static_cast<uint32_t>(i),
                        prng.next_bool() ? SLC_LANE_FAST : SLC_LANE_SLOW,
                        prng.range_i64(1, 12), &lease);
                    if (rc == SLC_OK && lease != 0u) {
                        (void)slc_gate_release(gate, lease);
                    }
                } else if (kind == 2u) {
                    /* Gate async wait + cancel (L0 3-clause storage contract compliant) */
                    slc_op_storage_t stor;
                    GateWaitCtx gctx;
                    slc_lease_token_t lease = 0u;
                    slc_op_t op = nullptr;
                    const slc_err_t rc = slc_gate_acquire_async(
                        gate, nullptr, static_cast<uint32_t>(i),
                        SLC_LANE_SLOW, 16, &stor, gate_done_cb, &gctx, &lease, &op);
                    if (rc == SLC_OK && lease != 0u) {
                        (void)slc_gate_release(gate, lease);
                    } else if (rc == SLC_PENDING && op != nullptr) {
                        (void)slc_op_cancel(op);
                        while (!gctx.done.load(std::memory_order_acquire)) {
                            std::this_thread::yield();
                        }
                        if (gctx.ec.load(std::memory_order_relaxed) == SLC_OK) {
                            const slc_lease_token_t tok =
                                gctx.lease.load(std::memory_order_relaxed);
                            if (tok != 0u) {
                                (void)slc_gate_release(gate, tok);
                            }
                        }
                    }
                } else if (kind == 3u) {
                    /* Lane async storm (L0 3-clause storage contract compliant) */
                    slc_err_t leaf_rc = SLC_OK;
                    slc_op_storage_t stor;
                    LaneWaitCtx lctx;
                    slc_op_t op = nullptr;
                    const slc_err_t rc = slc_lane_run_async(
                        lane, nullptr, static_cast<uint32_t>(i),
                        prng.next_bool() ? SLC_LANE_FAST : SLC_LANE_SLOW,
                        &stor, noop_leaf, nullptr, lane_done_cb, &lctx, &leaf_rc, &op);
                    if (rc == SLC_PENDING && op != nullptr) {
                        (void)slc_op_cancel(op);
                        while (!lctx.done.load(std::memory_order_acquire)) {
                            std::this_thread::yield();
                        }
                    }
                } else {
                    /* Group create / submit / cancel / destroy storm */
                    slc_group_t grp = nullptr;
                    if (slc_group_create(eng, SLC_LANE_FAST, 0u, &grp) == SLC_OK) {
                        (void)slc_group_submit(grp, 0u, SLC_PRIO_P1_COMPUTE, nullptr, 0u,
                                               noop_work, nullptr, nullptr);
                        if (prng.next_bool()) {
                            (void)slc_group_request_cancel(grp, 0u, SLC_ERR_CANCELLED);
                        }
                        (void)slc_group_seal(grp);
                        (void)slc_group_wait_sync(grp, nullptr, nullptr);
                        FUZZ_CHECK(ctx, slc_group_destroy(grp) == SLC_OK);
                    }
                }
                if ((i & 31u) == 0u && p == 0) {
                    (void)slc_gate_set_budget(gate, prng.range_i64(4, 24), prng.range_i64(0, 4));
                }
            }
            producers_done.fetch_add(1, std::memory_order_release);
        });
    }

    /* Mask toggler thread */
    const uint64_t mseed = cursor.fork_child_seed(UINT64_C(0x2000));
    std::thread mask_thread([&, mseed]() {
        FuzzCursor mrng(mseed);
        while (!stop.load(std::memory_order_acquire)) {
            const uint32_t choice = mrng.range_u32(0u, 7u);
            if (choice == 0u) {
                FUZZ_CHECK(ctx, slc_engine_set_trace_mask(eng, SLC_TRACE_MASK_NONE) == SLC_OK);
            } else if (choice == 1u) {
                FUZZ_CHECK(ctx, slc_engine_set_trace_mask(eng, SLC_TRACE_MASK_ALL) == SLC_OK);
            } else if (choice == 2u) {
                FUZZ_CHECK(ctx, slc_engine_set_trace_mask(eng, SLC_TRACE_MASK_WAIT_DIAG) == SLC_OK);
            } else if (choice == 3u) {
                /* Invalid high bits must be rejected without corrupting mask */
                const uint32_t bad = SLC_TRACE_MASK_ALL | (1u << mrng.range_u32(6u, 30u));
                FUZZ_CHECK(ctx, slc_engine_set_trace_mask(eng, bad) == SLC_ERR_INVALID_ARG);
            } else {
                const uint32_t m = mrng.range_u32(0u, SLC_TRACE_MASK_ALL);
                FUZZ_CHECK(ctx, slc_engine_set_trace_mask(eng, m) == SLC_OK);
            }
            uint32_t got_mask = 0u;
            FUZZ_CHECK(ctx, slc_engine_get_trace_mask(eng, &got_mask) == SLC_OK);
            FUZZ_CHECK_MSG(ctx, (got_mask & ~SLC_TRACE_MASK_ALL) == 0u,
                           "invalid trace mask observed: 0x%x", got_mask);
            std::this_thread::yield();
        }
    });

    /* Contending drainer verifying SLC_ERR_BUSY never corrupts or blocks */
    std::thread contender([&]() {
        slc_trace_event_t buf[16];
        while (!stop.load(std::memory_order_acquire)) {
            size_t cnt = 0u;
            uint64_t dropped = 0u;
            uint32_t flags = 0u;
            const slc_err_t rc = slc_engine_drain_trace(eng, buf, 16u, &cnt, &dropped, &flags);
            if (rc == SLC_ERR_BUSY) {
                busy_seen.fetch_add(1u, std::memory_order_relaxed);
            } else {
                FUZZ_CHECK_MSG(ctx, rc == SLC_OK, "unexpected contender drain rc=%d",
                               static_cast<int>(rc));
                record_batch(buf, cnt, dropped);
            }
            std::this_thread::yield();
        }
    });

    /* Primary drainer */
    static constexpr size_t kMaxBatchSizes[5] = {0u, 1u, 7u, 32u, 128u};
    const uint64_t dseed = cursor.fork_child_seed(UINT64_C(0x3000));
    FuzzCursor drng(dseed);
    std::vector<slc_trace_event_t> buf(128u);

    uint64_t max_dropped_seen = 0u;
    while (producers_done.load(std::memory_order_acquire) < 3) {
        const size_t max_ev = kMaxBatchSizes[drng.range_u32(0u, 4u)];
        size_t cnt = 0u;
        uint64_t dropped = 0u;
        uint32_t flags = 0u;
        const slc_err_t rc = slc_engine_drain_trace(
            eng, (max_ev == 0u) ? nullptr : buf.data(), max_ev, &cnt, &dropped, &flags);
        if (rc == SLC_ERR_BUSY) {
            busy_seen.fetch_add(1u, std::memory_order_relaxed);
            std::this_thread::yield();
            continue;
        }
        FUZZ_CHECK_MSG(ctx, rc == SLC_OK, "primary drain rc=%d", static_cast<int>(rc));
        FUZZ_CHECK_MSG(ctx, cnt <= max_ev, "cnt=%zu > max_ev=%zu", cnt, max_ev);
        if (max_ev == 0u) {
            FUZZ_CHECK(ctx, cnt == 0u);
        }
        if (dropped > max_dropped_seen) {
            max_dropped_seen = dropped;
        }
        record_batch(buf.data(), cnt, dropped);
    }

    stop.store(true, std::memory_order_release);
    for (std::thread& t : producers) {
        t.join();
    }
    mask_thread.join();
    contender.join();

    /* Wait for all fire-and-forget slc_engine_post tasks to complete before quiesce drain */
    const uint64_t expected_posted = posted_tasks.load(std::memory_order_acquire);
    while (completed_tasks.load(std::memory_order_acquire) < expected_posted) {
        std::this_thread::yield();
    }

    /* Re-enable full mask and destroy children cleanly */
    FUZZ_CHECK(ctx, slc_engine_set_trace_mask(eng, SLC_TRACE_MASK_ALL) == SLC_OK);
    FUZZ_CHECK(ctx, slc_gate_destroy(gate) == SLC_OK);
    FUZZ_CHECK(ctx, slc_lane_destroy(lane) == SLC_OK);

    /* Post-quiesce single-consumer drain: dropped_total must be monotonically non-decreasing
     * and final drain must terminate with MORE == 0 && TRANSIENT_GAP == 0. */
    uint64_t prev_drop = max_dropped_seen;
    uint64_t final_max_seq = 0u;
    bool quiesce_drained = false;
    for (int i = 0; i < 1024; ++i) {
        size_t cnt = 0u;
        uint64_t dropped = 0u;
        uint32_t flags = 0u;
        const slc_err_t rc = slc_engine_drain_trace(eng, buf.data(), buf.size(), &cnt, &dropped, &flags);
        FUZZ_CHECK_MSG(ctx, rc == SLC_OK, "final drain rc=%d", static_cast<int>(rc));
        FUZZ_CHECK_MSG(ctx, dropped >= prev_drop,
                       "final dropped_total regressed: %llu < %llu",
                       static_cast<unsigned long long>(dropped),
                       static_cast<unsigned long long>(prev_drop));
        prev_drop = dropped;
        if (cnt > 0u) {
            record_batch(buf.data(), cnt, dropped);
            final_max_seq = std::max(final_max_seq, buf[cnt - 1u].event_seq);
        }
        if (cnt == 0u) {
            if ((flags & (SLC_TRACE_DRAIN_FLAG_MORE | SLC_TRACE_DRAIN_FLAG_TRANSIENT_GAP)) == 0u) {
                quiesce_drained = true;
                break;
            }
            if ((flags & SLC_TRACE_DRAIN_FLAG_TRANSIENT_GAP) != 0u) {
                std::this_thread::yield();
            }
        }
    }
    FUZZ_CHECK_MSG(ctx, quiesce_drained, "final drain did not reach clean empty state");

    /* Verify strict global disjointness & monotonicity across ALL drained batches */
    std::sort(batches.begin(), batches.end(),
              [](const BatchRecord& a, const BatchRecord& b) {
                  return a.min_seq < b.min_seq;
              });
    for (size_t i = 1u; i < batches.size(); ++i) {
        FUZZ_CHECK_MSG(ctx, batches[i].min_seq > batches[i - 1u].max_seq,
                       "overlapping/duplicate trace sequences across drains: [%llu,%llu] vs [%llu,%llu]",
                       static_cast<unsigned long long>(batches[i - 1u].min_seq),
                       static_cast<unsigned long long>(batches[i - 1u].max_seq),
                       static_cast<unsigned long long>(batches[i].min_seq),
                       static_cast<unsigned long long>(batches[i].max_seq));
    }

    FUZZ_CHECK(ctx, slc_engine_destroy(eng, 5000u) == SLC_OK);
}

} // namespace

SLUICE_FUZZ_ENTRYPOINT("trace_ring",
                       UINT64_C(0x72ACE21900000001),
                       1500u,
                       4u,
                       run_fuzz)
