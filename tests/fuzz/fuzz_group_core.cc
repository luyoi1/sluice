#include "fuzz_harness.h"

#include <sluice/sluice_c.h>

#include <algorithm>
#include <array>
#include <atomic>
#include <chrono>
#include <cstdint>
#include <cstring>
#include <memory>
#include <mutex>
#include <thread>
#include <vector>

namespace {

using sluice_fuzz::FuzzContext;
using sluice_fuzz::FuzzCursor;

struct GroupSlot {
    slc_group_t handle = nullptr;
    bool sealed = false;
    bool waited = false;
    bool notify_armed = false;
    bool drained_ev_seen = false;
    bool has_external_cancel = false;
    slc_cq_node_t drain_node{};

    uint64_t submitted = 0u;
    std::atomic<uint64_t> executed{0u};
    std::atomic<uint64_t> destroyed{0u};

    std::mutex err_mu;
    bool has_min_err = false;
    uint32_t min_err_ord = UINT32_MAX;
    slc_err_t min_err = SLC_OK;

    std::vector<std::unique_ptr<slc_task_node_t>> task_nodes;
    FuzzContext* fctx = nullptr;

    void record_reported_error(uint32_t ord, slc_err_t err) {
        if (err >= 0) {
            err = SLC_ERR_INTERNAL;
        }
        std::lock_guard<std::mutex> lk(err_mu);
        if (!has_min_err || ord < min_err_ord) {
            has_min_err = true;
            min_err_ord = ord;
            min_err = err;
        }
    }
};

struct GroupTaskCtx {
    GroupSlot* slot = nullptr;
    uint32_t ordinal = 0u;
    bool should_report_err = false;
    slc_err_t report_err = SLC_ERR_INTERNAL;
    std::atomic<int> destroy_calls{0};
};

void group_task_work(uint32_t /*slot_id*/, void* /*ws*/, void* raw) {
    auto* t = static_cast<GroupTaskCtx*>(raw);
    t->slot->executed.fetch_add(1u, std::memory_order_relaxed);
    if (t->should_report_err) {
        const slc_err_t rc = slc_group_report_error(t->slot->handle, t->ordinal, t->report_err);
        FUZZ_CHECK_MSG(*t->slot->fctx, rc == SLC_OK,
                       "slc_group_report_error inside task failed: %d", static_cast<int>(rc));
        t->slot->record_reported_error(t->ordinal, t->report_err);
    }
}

void group_task_destroy(void* raw) {
    auto* t = static_cast<GroupTaskCtx*>(raw);
    const int prev = t->destroy_calls.fetch_add(1, std::memory_order_acq_rel);
    FUZZ_CHECK_MSG(*t->slot->fctx, prev == 0, "TaskGroup task_ctx double destroy");
    t->slot->destroyed.fetch_add(1u, std::memory_order_release);
    delete t;
}

struct PollCancelState {
    int polls_left = 0;
    slc_err_t cancel_rc = SLC_ERR_CANCELLED;
};

slc_err_t group_poll_fn(void* raw) {
    auto* ps = static_cast<PollCancelState*>(raw);
    if (ps->polls_left > 0) {
        --ps->polls_left;
        return SLC_OK;
    }
    return ps->cancel_rc;
}

struct GroupGateOp {
    slc_op_storage_t storage{};
    slc_op_t handle = nullptr;
    slc_gate_t gate = nullptr;
    std::atomic<int> completed{0};
    FuzzContext* fctx = nullptr;
};

void group_gate_op_cb(void* raw, slc_err_t ec, slc_lease_token_t lease) {
    auto* op = static_cast<GroupGateOp*>(raw);
    const int prev = op->completed.fetch_add(1, std::memory_order_acq_rel);
    FUZZ_CHECK_MSG(*op->fctx, prev == 0, "group-attached gate op double completion");
    if (ec == SLC_OK) {
        FUZZ_CHECK(*op->fctx, lease != 0u);
        FUZZ_CHECK(*op->fctx, slc_gate_release(op->gate, lease) == SLC_OK);
    } else {
        FUZZ_CHECK(*op->fctx, lease == 0u);
    }
}

void check_group_stats_live(GroupSlot* slot, FuzzContext& ctx) {
    slc_group_stats_t st{};
    st.struct_size = static_cast<uint32_t>(sizeof(st));
    st.abi_version = SLC_GROUP_STATS_ABI_VERSION;
    FUZZ_CHECK(ctx, slc_group_get_stats(slot->handle, &st) == SLC_OK);
    FUZZ_CHECK_MSG(ctx, st.skipped_cancelled_tasks <= st.completed_tasks,
                   "skipped=%llu > completed=%llu",
                   static_cast<unsigned long long>(st.skipped_cancelled_tasks),
                   static_cast<unsigned long long>(st.completed_tasks));
    FUZZ_CHECK_MSG(ctx, st.state <= SLC_GROUP_STATE_DRAINED,
                   "invalid group state=%u", st.state);
}

void drain_group_cq(slc_cq_t cq, FuzzContext& ctx) {
    slc_cq_event_t evs[16];
    for (int round = 0; round < 8; ++round) {
        uint32_t flags = 0u;
        const size_t n = slc_cq_drain(cq, evs, 16u, &flags);
        for (size_t i = 0u; i < n; ++i) {
            FUZZ_CHECK_MSG(ctx, evs[i].kind == SLC_CQ_EVENT_GROUP_DRAINED,
                           "unexpected CQ kind=%u", evs[i].kind);
            auto* slot = static_cast<GroupSlot*>(evs[i].user_ctx);
            FUZZ_CHECK(ctx, slot != nullptr);
            FUZZ_CHECK_MSG(ctx, !slot->drained_ev_seen, "duplicate GROUP_DRAINED event");
            slot->drained_ev_seen = true;
        }
        if ((flags & SLC_CQ_FLAG_MORE) == 0u) {
            break;
        }
    }
}

void finish_and_destroy_group(std::unique_ptr<GroupSlot>& slot_ptr,
                              slc_cq_t cq,
                              bool use_poll_cancel,
                              FuzzContext& ctx) {
    if (slot_ptr == nullptr) {
        return;
    }
    GroupSlot* slot = slot_ptr.get();
    if (!slot->sealed) {
        const slc_err_t src = slc_group_seal(slot->handle);
        FUZZ_CHECK_MSG(ctx, src == SLC_OK, "slc_group_seal failed: %d", static_cast<int>(src));
        slot->sealed = true;
    }
    if (!slot->waited) {
        if (use_poll_cancel) {
            slot->has_external_cancel = true;
        }
        PollCancelState ps{1, SLC_ERR_CANCELLED};
        const slc_err_t wrc = slc_group_wait_sync(
            slot->handle, use_poll_cancel ? &group_poll_fn : nullptr,
            use_poll_cancel ? &ps : nullptr);
        FUZZ_CHECK_MSG(ctx, wrc == SLC_OK, "slc_group_wait_sync failed: %d", static_cast<int>(wrc));
        slot->waited = true;
    }

    /* Post-quiesce exact accounting & MinOrdinalError verification */
    slc_group_stats_t st{};
    st.struct_size = static_cast<uint32_t>(sizeof(st));
    st.abi_version = SLC_GROUP_STATS_ABI_VERSION;
    FUZZ_CHECK(ctx, slc_group_get_stats(slot->handle, &st) == SLC_OK);
    FUZZ_CHECK_MSG(ctx, st.state == SLC_GROUP_STATE_DRAINED, "group not DRAINED after wait_sync");
    FUZZ_CHECK_MSG(ctx, st.submitted_tasks == slot->submitted,
                   "submitted_tasks mismatch: got=%llu exp=%llu",
                   static_cast<unsigned long long>(st.submitted_tasks),
                   static_cast<unsigned long long>(slot->submitted));
    FUZZ_CHECK_MSG(ctx, st.completed_tasks == slot->submitted,
                   "completed_tasks mismatch: got=%llu exp=%llu",
                   static_cast<unsigned long long>(st.completed_tasks),
                   static_cast<unsigned long long>(slot->submitted));
    const uint64_t exec_cnt = slot->executed.load(std::memory_order_acquire);
    const uint64_t dest_cnt = slot->destroyed.load(std::memory_order_acquire);
    FUZZ_CHECK_MSG(ctx, dest_cnt == slot->submitted,
                   "destroy_ctx count mismatch: got=%llu exp=%llu",
                   static_cast<unsigned long long>(dest_cnt),
                   static_cast<unsigned long long>(slot->submitted));
    FUZZ_CHECK_MSG(ctx, exec_cnt + st.skipped_cancelled_tasks == slot->submitted,
                   "accounting mismatch: exec=%llu + skipped=%llu != submitted=%llu",
                   static_cast<unsigned long long>(exec_cnt),
                   static_cast<unsigned long long>(st.skipped_cancelled_tasks),
                   static_cast<unsigned long long>(slot->submitted));

    uint32_t min_ord = 0u;
    slc_err_t min_err = SLC_OK;
    FUZZ_CHECK(ctx, slc_group_min_error(slot->handle, &min_ord, &min_err) == SLC_OK);
    {
        std::lock_guard<std::mutex> lk(slot->err_mu);
        if (slot->has_min_err) {
            FUZZ_CHECK_MSG(ctx, min_err < 0 && min_ord == slot->min_err_ord,
                           "MinOrdinalError mismatch: got=(ord=%u,err=%d) exp=(ord=%u,err=%d)",
                           min_ord, static_cast<int>(min_err),
                           slot->min_err_ord, static_cast<int>(slot->min_err));
        } else if (!slot->has_external_cancel) {
            FUZZ_CHECK_MSG(ctx, min_err == SLC_OK && min_ord == 0u,
                           "unexpected non-OK min_err=%d ord=%u with no errors or cancel",
                           static_cast<int>(min_err), min_ord);
        }
    }

    FUZZ_CHECK(ctx, slc_group_destroy(slot->handle) == SLC_OK);
    slot->handle = nullptr;

    /* Off-lock GROUP_DRAINED enqueue may race briefly with wait_sync/destroy; drain before freeing drain_node */
    if (slot->notify_armed) {
        for (int attempt = 0; attempt < 5000 && !slot->drained_ev_seen; ++attempt) {
            drain_group_cq(cq, ctx);
            if (!slot->drained_ev_seen) {
                std::this_thread::yield();
                if (attempt > 200) {
                    std::this_thread::sleep_for(std::chrono::microseconds(100));
                }
            }
        }
        FUZZ_CHECK_MSG(ctx, slot->drained_ev_seen, "expected GROUP_DRAINED CQ event after destroy");
    }

    slot_ptr.reset();
}

void run_fuzz(FuzzCursor& cursor, FuzzContext& ctx, uint64_t steps) {
    const uint64_t bounded_steps = cursor.from_libfuzzer_bytes()
        ? std::min<uint64_t>(steps, 64u)
        : std::min<uint64_t>(steps, 128u);

    slc_engine_options_t eopts{};
    FUZZ_CHECK(ctx, slc_engine_options_init(&eopts, sizeof(eopts)) == SLC_OK);
    eopts.compute_threads = cursor.range_u32(1u, 2u);
    slc_engine_t eng = nullptr;
    FUZZ_CHECK(ctx, slc_engine_create(&eopts, &eng) == SLC_OK);

    slc_cq_options_t cq_opts{};
    FUZZ_CHECK(ctx, slc_cq_options_init(&cq_opts, sizeof(cq_opts)) == SLC_OK);
    slc_cq_t cq = nullptr;
    FUZZ_CHECK(ctx, slc_cq_create(&cq_opts, &cq) == SLC_OK);

    slc_gate_t gate = nullptr;
    FUZZ_CHECK(ctx, slc_gate_create(eng, 256, 64, true, &gate) == SLC_OK);
    /* Hold full gate budget briefly during queued-op group cancel tests */
    slc_lease_token_t blocker_lease = 0u;
    FUZZ_CHECK(ctx, slc_gate_try_acquire(gate, nullptr, 0u, SLC_LANE_FAST, 128, &blocker_lease) == SLC_OK);

    constexpr size_t kMaxGroups = 3u;
    std::array<std::unique_ptr<GroupSlot>, kMaxGroups> groups;
    std::vector<std::unique_ptr<GroupGateOp>> gate_ops;
    bool engine_closed = false;

    for (uint64_t step = 0u; step < bounded_steps; ++step) {
        ctx.step = step;
        const uint32_t action = cursor.range_u32(0u, 9u);
        const size_t gi = cursor.range_u32(0u, static_cast<uint32_t>(kMaxGroups - 1u));

        if (action == 0u) {
            /* Create group with 0ms, 1ms, or far soft deadline */
            if (groups[gi] == nullptr) {
                auto slot = std::make_unique<GroupSlot>();
                slot->fctx = &ctx;
                FUZZ_CHECK(ctx, slc_cq_node_init(&slot->drain_node, sizeof(slot->drain_node)) == SLC_OK);
                const slc_lane_class_t cls = cursor.next_bool() ? SLC_LANE_FAST : SLC_LANE_SLOW;
                const uint32_t dl_pick = cursor.range_u32(0u, 3u);
                const uint64_t soft_dl = (dl_pick == 0u) ? 0u : (dl_pick == 1u ? 1u : 60000u);
                const slc_err_t rc = slc_group_create(eng, cls, soft_dl, &slot->handle);
                ctx.trace("group_create gi=%zu dl=%llu rc=%d", gi,
                          static_cast<unsigned long long>(soft_dl), static_cast<int>(rc));
                if (engine_closed) {
                    FUZZ_CHECK(ctx, rc == SLC_ERR_ENGINE_CLOSING);
                } else {
                    FUZZ_CHECK(ctx, rc == SLC_OK && slot->handle != nullptr);
                    slot->has_external_cancel = (soft_dl > 0u);
                    groups[gi] = std::move(slot);
                }
            }
        } else if (action == 1u || action == 2u) {
            /* Submit task (heap node or intrusive slc_task_node_t, optionally with gate lease handoff) */
            if (groups[gi] != nullptr) {
                GroupSlot* slot = groups[gi].get();
                const uint32_t ord = cursor.range_u32(0u, 24u);
                const slc_priority_t prio = static_cast<slc_priority_t>(cursor.range_u32(0u, 2u));

                slc_lease_token_t handoff_lease = 0u;
                slc_gate_t handoff_gate = nullptr;
                if (cursor.chance_pct(30u)) {
                    if (slc_gate_try_acquire(gate, nullptr, ord, SLC_LANE_FAST, 16, &handoff_lease) == SLC_OK) {
                        handoff_gate = gate;
                    }
                }

                auto* tctx = new GroupTaskCtx();
                tctx->slot = slot;
                tctx->ordinal = ord;
                tctx->should_report_err = cursor.chance_pct(25u);
                tctx->report_err = cursor.next_bool() ? SLC_ERR_INTERNAL : SLC_ERR_TIMEOUT;

                slc_err_t rc = SLC_OK;
                if (cursor.next_bool()) {
                    auto node = std::make_unique<slc_task_node_t>();
                    FUZZ_CHECK(ctx, slc_task_node_init(node.get(), sizeof(*node)) == SLC_OK);
                    rc = slc_group_submit_node(slot->handle, node.get(), ord, prio,
                                               handoff_gate, handoff_lease,
                                               &group_task_work, tctx, &group_task_destroy);
                    if (rc == SLC_OK) {
                        slot->task_nodes.push_back(std::move(node));
                    }
                } else {
                    rc = slc_group_submit(slot->handle, ord, prio,
                                          handoff_gate, handoff_lease,
                                          &group_task_work, tctx, &group_task_destroy);
                }
                ctx.trace("group_submit gi=%zu ord=%u rc=%d", gi, ord, static_cast<int>(rc));
                if (rc == SLC_OK) {
                    ++slot->submitted;
                } else {
                    FUZZ_CHECK(ctx, rc < 0);
                    /* Ownership NOT transferred on failure: caller frees ctx and releases lease */
                    FUZZ_CHECK(ctx, tctx->destroy_calls.load() == 0);
                    delete tctx;
                    if (handoff_lease != 0u) {
                        FUZZ_CHECK(ctx, slc_gate_release(gate, handoff_lease) == SLC_OK);
                    }
                }
            }
        } else if (action == 3u) {
            /* External report_error (MinOrdinalError monotonicity) */
            if (groups[gi] != nullptr) {
                const uint32_t ord = cursor.range_u32(0u, 24u);
                const slc_err_t err = cursor.next_bool() ? SLC_ERR_OVER_BUDGET : SLC_ERR_INTERNAL;
                const slc_err_t rc = slc_group_report_error(groups[gi]->handle, ord, err);
                FUZZ_CHECK(ctx, rc == SLC_OK);
                groups[gi]->record_reported_error(ord, err);
                ctx.trace("group_report_error gi=%zu ord=%u", gi, ord);
            }
        } else if (action == 4u) {
            /* Request cancel [from_ordinal, inf) */
            if (groups[gi] != nullptr) {
                const uint32_t from_ord = cursor.range_u32(0u, 24u);
                const slc_err_t reason = cursor.next_bool() ? SLC_ERR_CANCELLED : SLC_ERR_TIMEOUT;
                const slc_err_t rc = slc_group_request_cancel(groups[gi]->handle, from_ord, reason);
                FUZZ_CHECK(ctx, rc == SLC_OK);
                groups[gi]->has_external_cancel = true;
                ctx.trace("group_cancel gi=%zu from=%u", gi, from_ord);
            }
        } else if (action == 5u) {
            /* Attach async ByteGate waiter to group (exercises group cancel scan over Gate) */
            if (groups[gi] != nullptr && !groups[gi]->sealed && gate_ops.size() < 12u) {
                auto gop = std::make_unique<GroupGateOp>();
                gop->gate = gate;
                gop->fctx = &ctx;
                const uint32_t ord = cursor.range_u32(0u, 24u);
                slc_lease_token_t imm = 0u;
                const slc_err_t rc = slc_gate_acquire_async(
                    gate, groups[gi]->handle, ord, SLC_LANE_SLOW, 200,
                    &gop->storage, &group_gate_op_cb, gop.get(), &imm, &gop->handle);
                ctx.trace("group_gate_op gi=%zu ord=%u rc=%d", gi, ord, static_cast<int>(rc));
                if (rc == SLC_OK) {
                    FUZZ_CHECK(ctx, imm != 0u);
                    FUZZ_CHECK(ctx, slc_gate_release(gate, imm) == SLC_OK);
                } else if (rc == SLC_PENDING) {
                    FUZZ_CHECK(ctx, gop->handle != nullptr);
                    gate_ops.push_back(std::move(gop));
                } else {
                    FUZZ_CHECK(ctx, rc < 0 && imm == 0u && gop->handle == nullptr);
                }
            }
        } else if (action == 6u) {
            /* Register notify_on_drained on CQ */
            if (groups[gi] != nullptr) {
                GroupSlot* slot = groups[gi].get();
                const slc_err_t rc = slc_group_notify_on_drained(
                    slot->handle, cq, &slot->drain_node, slot, static_cast<uint64_t>(gi + 1u));
                if (!slot->notify_armed) {
                    FUZZ_CHECK(ctx, rc == SLC_OK);
                    slot->notify_armed = true;
                } else {
                    FUZZ_CHECK(ctx, rc == SLC_ERR_BUSY);
                }
                ctx.trace("group_notify gi=%zu rc=%d", gi, static_cast<int>(rc));
            }
        } else if (action == 7u) {
            /* Seal + wait + verify exact post-quiesce invariants + destroy */
            if (groups[gi] != nullptr) {
                /* Cancel any queued gate ops on this group so wait_sync doesn't hang behind blocker_lease */
                for (auto& gop : gate_ops) {
                    if (gop->completed.load(std::memory_order_acquire) == 0) {
                        (void)slc_op_cancel(gop->handle);
                    }
                }
                finish_and_destroy_group(groups[gi], cq, cursor.chance_pct(35u), ctx);
                ctx.trace("group_destroyed gi=%zu", gi);
            }
        } else if (action == 8u) {
            /* Live lock-free stats + CQ drain */
            if (groups[gi] != nullptr) {
                check_group_stats_live(groups[gi].get(), ctx);
            }
            drain_group_cq(cq, ctx);
        } else {
            /* Optional engine request_close late in run */
            if (!engine_closed && step >= (bounded_steps * 4u) / 5u && cursor.chance_pct(25u)) {
                FUZZ_CHECK(ctx, slc_engine_request_close(eng) == SLC_OK);
                engine_closed = true;
                for (auto& g : groups) {
                    if (g != nullptr) {
                        g->has_external_cancel = true;
                    }
                }
                ctx.trace("engine_request_close");
            }
        }
    }

    /* Teardown */
    for (auto& gop : gate_ops) {
        if (gop->completed.load(std::memory_order_acquire) == 0) {
            (void)slc_op_cancel(gop->handle);
        }
    }
    if (blocker_lease != 0u) {
        FUZZ_CHECK(ctx, slc_gate_release(gate, blocker_lease) == SLC_OK);
        blocker_lease = 0u;
    }
    for (auto& gop : gate_ops) {
        FUZZ_CHECK_MSG(ctx, gop->completed.load(std::memory_order_acquire) == 1,
                       "group gate op failed to complete before teardown");
    }
    gate_ops.clear();

    for (size_t gi = 0u; gi < kMaxGroups; ++gi) {
        finish_and_destroy_group(groups[gi], cq, false, ctx);
    }

    drain_group_cq(cq, ctx);
    FUZZ_CHECK(ctx, slc_gate_destroy(gate) == SLC_OK);
    FUZZ_CHECK(ctx, slc_cq_close(cq) == SLC_OK);
    FUZZ_CHECK(ctx, slc_cq_destroy(cq) == SLC_OK);
    FUZZ_CHECK(ctx, slc_engine_destroy(eng, 5000u) == SLC_OK);
}

} // namespace

SLUICE_FUZZ_ENTRYPOINT("group_core",
                       UINT64_C(0x6200BC02E0000001),
                       96u,
                       8u,
                       run_fuzz)
