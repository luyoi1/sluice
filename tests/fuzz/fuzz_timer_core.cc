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

struct TimerSlot {
    slc_timer_t handle = nullptr;
    bool cq_mode = false;
    std::atomic<bool> armed_expect{false};
    std::atomic<int> self_rearm_budget{0};
    std::atomic<uint64_t> cb_fires{0u};
    std::atomic<uint64_t> cq_pending{0u};
    std::atomic<uint64_t> last_tag{0u};
    FuzzContext* fctx = nullptr;
};

struct TimerOpSlot {
    slc_op_storage_t storage{};
    slc_op_t handle = nullptr;
    bool cq_mode = false;
    uint64_t tag = 0u;
    std::atomic<int> completions{0};
    std::atomic<int32_t> last_ec{0};
    FuzzContext* fctx = nullptr;
};

void timer_slot_cb(void* raw_ctx, slc_err_t ec, uint64_t tag) {
    auto* slot = static_cast<TimerSlot*>(raw_ctx);
    FUZZ_CHECK(*slot->fctx, (slc_thread_context_flags() & SLC_THREAD_CTX_IN_CALLBACK) != 0u);
    FUZZ_CHECK_MSG(*slot->fctx, ec == SLC_OK || ec == SLC_ERR_ENGINE_CLOSING,
                   "unexpected timer cb ec=%d", static_cast<int>(ec));
    slot->last_tag.store(tag, std::memory_order_relaxed);
    slot->cb_fires.fetch_add(1u, std::memory_order_release);

    /* Universal Non-Blocking Callback Law: destroying a timer inside its callback must fail with WOULD_DEADLOCK */
    const slc_err_t drc = slc_timer_destroy(slot->handle);
    FUZZ_CHECK_MSG(*slot->fctx, drc == SLC_ERR_WOULD_DEADLOCK,
                   "expected WOULD_DEADLOCK on self-destroy in cb, got %d", static_cast<int>(drc));

    if (ec == SLC_OK) {
        int prev = slot->self_rearm_budget.load(std::memory_order_relaxed);
        if (prev > 0 && slot->self_rearm_budget.compare_exchange_strong(prev, prev - 1)) {
            const slc_err_t rrc = slc_timer_arm_after_ms(slot->handle, 0u, slot, tag + 1u);
            FUZZ_CHECK_MSG(*slot->fctx,
                           rrc == SLC_OK || rrc == SLC_ERR_ENGINE_CLOSING || rrc == SLC_ERR_BUSY,
                           "unexpected self-rearm rc=%d", static_cast<int>(rrc));
        }
    }
}

void timer_op_cb(void* raw_ctx, slc_err_t ec, uint64_t tag) {
    auto* op = static_cast<TimerOpSlot*>(raw_ctx);
    FUZZ_CHECK(*op->fctx, (slc_thread_context_flags() & SLC_THREAD_CTX_IN_CALLBACK) != 0u);
    FUZZ_CHECK_MSG(*op->fctx,
                   ec == SLC_OK || ec == SLC_ERR_CANCELLED || ec == SLC_ERR_ENGINE_CLOSING,
                   "unexpected timer_arm_op cb ec=%d", static_cast<int>(ec));
    FUZZ_CHECK_MSG(*op->fctx, tag == op->tag,
                   "timer_arm_op tag mismatch: got=%llu expected=%llu",
                   static_cast<unsigned long long>(tag),
                   static_cast<unsigned long long>(op->tag));
    op->last_ec.store(static_cast<int32_t>(ec), std::memory_order_relaxed);
    const int prev = op->completions.fetch_add(1, std::memory_order_acq_rel);
    FUZZ_CHECK_MSG(*op->fctx, prev == 0, "timer_arm_op double completion detected");
}

void drain_cq_events(slc_cq_t cq, FuzzContext& ctx) {
    slc_cq_event_t evs[16];
    for (int round = 0; round < 8; ++round) {
        uint32_t flags = 0u;
        const size_t n = slc_cq_drain(cq, evs, 16u, &flags);
        for (size_t i = 0u; i < n; ++i) {
            FUZZ_CHECK_MSG(ctx, evs[i].kind == SLC_CQ_EVENT_TIMER,
                           "unexpected CQ event kind=%u", evs[i].kind);
            FUZZ_CHECK_MSG(ctx,
                           evs[i].op_ec == SLC_OK || evs[i].op_ec == SLC_ERR_CANCELLED ||
                           evs[i].op_ec == SLC_ERR_ENGINE_CLOSING,
                           "unexpected CQ timer op_ec=%d", static_cast<int>(evs[i].op_ec));
            if ((evs[i].user_tag & UINT64_C(0x8000000000000000)) != 0u) {
                auto* op = static_cast<TimerOpSlot*>(evs[i].user_ctx);
                FUZZ_CHECK(ctx, op != nullptr);
                FUZZ_CHECK(ctx, evs[i].user_tag == op->tag);
                op->last_ec.store(static_cast<int32_t>(evs[i].op_ec), std::memory_order_relaxed);
                const int prev = op->completions.fetch_add(1, std::memory_order_acq_rel);
                FUZZ_CHECK_MSG(ctx, prev == 0, "CQ timer_arm_op double completion");
            } else {
                auto* slot = static_cast<TimerSlot*>(evs[i].user_ctx);
                FUZZ_CHECK(ctx, slot != nullptr);
                const uint64_t prev = slot->cq_pending.fetch_sub(1u, std::memory_order_acq_rel);
                FUZZ_CHECK_MSG(ctx, prev > 0u, "CQ TimerCore underflow/spurious event");
            }
        }
        if ((flags & SLC_CQ_FLAG_MORE) == 0u) {
            break;
        }
    }
}

slc_err_t destroy_timer_retry(slc_timer_t handle, slc_cq_t cq, FuzzContext& ctx) {
    for (int attempt = 0; attempt < 2000; ++attempt) {
        drain_cq_events(cq, ctx);
        const slc_err_t rc = slc_timer_destroy(handle);
        if (rc == SLC_OK) {
            return SLC_OK;
        }
        FUZZ_CHECK_MSG(ctx, rc == SLC_ERR_BUSY,
                       "unexpected slc_timer_destroy rc=%d", static_cast<int>(rc));
        std::this_thread::yield();
        if (attempt > 200) {
            std::this_thread::sleep_for(std::chrono::microseconds(100));
        }
    }
    return SLC_ERR_BUSY;
}

void run_fuzz(FuzzCursor& cursor, FuzzContext& ctx, uint64_t steps) {
    const uint64_t bounded_steps = cursor.from_libfuzzer_bytes()
        ? std::min<uint64_t>(steps, 64u)
        : std::min<uint64_t>(steps, 128u);

    slc_engine_options_t eopts{};
    FUZZ_CHECK(ctx, slc_engine_options_init(&eopts, sizeof(eopts)) == SLC_OK);
    eopts.compute_threads = 1u;
    if (cursor.next_bool()) {
        eopts.trace_ring_capacity = 64u;
        eopts.trace_init_mask = SLC_TRACE_MASK_ALL;
    }

    slc_engine_t eng = nullptr;
    FUZZ_CHECK(ctx, slc_engine_create(&eopts, &eng) == SLC_OK);

    slc_cq_options_t cq_opts{};
    FUZZ_CHECK(ctx, slc_cq_options_init(&cq_opts, sizeof(cq_opts)) == SLC_OK);
    slc_cq_t cq = nullptr;
    FUZZ_CHECK(ctx, slc_cq_create(&cq_opts, &cq) == SLC_OK);

    constexpr size_t kMaxTimers = 4u;
    constexpr size_t kMaxOps = 6u;
    std::array<std::unique_ptr<TimerSlot>, kMaxTimers> timers;
    std::array<std::unique_ptr<TimerOpSlot>, kMaxOps> ops;

    bool engine_closed = false;
    uint64_t next_tag = 1u;

    for (uint64_t step = 0u; step < bounded_steps; ++step) {
        ctx.step = step;
        const uint32_t action = cursor.range_u32(0u, 9u);

        if (action == 0u) {
            /* Create TimerCore (CB or CQ mode) */
            const size_t idx = cursor.range_u32(0u, static_cast<uint32_t>(kMaxTimers - 1u));
            if (timers[idx] == nullptr) {
                auto slot = std::make_unique<TimerSlot>();
                slot->fctx = &ctx;
                slot->cq_mode = cursor.next_bool();
                slc_timer_options_t topts{};
                FUZZ_CHECK(ctx, slc_timer_options_init(&topts, sizeof(topts)) == SLC_OK);
                if (slot->cq_mode) {
                    topts.cq_or_null = cq;
                } else {
                    topts.cb_or_null = &timer_slot_cb;
                }
                const slc_err_t rc = slc_timer_create(eng, &topts, &slot->handle);
                ctx.trace("timer_create idx=%zu cq=%d rc=%d", idx, slot->cq_mode ? 1 : 0, static_cast<int>(rc));
                if (engine_closed) {
                    FUZZ_CHECK(ctx, rc == SLC_ERR_ENGINE_CLOSING);
                } else {
                    FUZZ_CHECK(ctx, rc == SLC_OK && slot->handle != nullptr);
                    timers[idx] = std::move(slot);
                }
            }
        } else if (action == 1u || action == 2u) {
            /* Arm or re-arm TimerCore (relative ms or absolute ns; short/0/far deadlines) */
            const size_t idx = cursor.range_u32(0u, static_cast<uint32_t>(kMaxTimers - 1u));
            if (timers[idx] != nullptr) {
                TimerSlot* slot = timers[idx].get();
                const uint64_t tag = (next_tag++) & UINT64_C(0x7FFFFFFFFFFFFFFF);
                if (!slot->cq_mode) {
                    slot->self_rearm_budget.store(cursor.chance_pct(30u) ? 1 : 0, std::memory_order_relaxed);
                }
                const uint32_t dl_pick = cursor.range_u32(0u, 3u);
                slc_err_t rc = SLC_OK;
                if (cursor.next_bool()) {
                    const uint64_t delay_ms = (dl_pick == 0u) ? 0u : (dl_pick == 1u ? 1u : 60000u);
                    if (slot->cq_mode) {
                        slot->cq_pending.fetch_add(1u, std::memory_order_acq_rel);
                    }
                    rc = slc_timer_arm_after_ms(slot->handle, delay_ms, slot, tag);
                } else {
                    const uint64_t now = slc_monotonic_now_ns();
                    const uint64_t abs_ns = (dl_pick == 0u)
                        ? (now > 1000u ? now - 1000u : 0u)
                        : (dl_pick == 1u ? now + UINT64_C(200000) : now + UINT64_C(60000000000));
                    if (slot->cq_mode) {
                        slot->cq_pending.fetch_add(1u, std::memory_order_acq_rel);
                    }
                    rc = slc_timer_arm_at_ns(slot->handle, abs_ns, slot, tag);
                }
                if (rc != SLC_OK && slot->cq_mode) {
                    slot->cq_pending.fetch_sub(1u, std::memory_order_acq_rel);
                }
                ctx.trace("timer_arm idx=%zu rc=%d", idx, static_cast<int>(rc));
                if (engine_closed) {
                    FUZZ_CHECK(ctx, rc == SLC_ERR_ENGINE_CLOSING);
                } else {
                    FUZZ_CHECK(ctx, rc == SLC_OK || rc == SLC_ERR_BUSY);
                }
            }
        } else if (action == 3u) {
            /* Cancel TimerCore */
            const size_t idx = cursor.range_u32(0u, static_cast<uint32_t>(kMaxTimers - 1u));
            if (timers[idx] != nullptr) {
                TimerSlot* slot = timers[idx].get();
                bool was_armed = false;
                const slc_err_t rc = slc_timer_cancel(slot->handle, &was_armed);
                FUZZ_CHECK(ctx, rc == SLC_OK);
                if (was_armed && slot->cq_mode) {
                    slot->cq_pending.fetch_sub(1u, std::memory_order_acq_rel);
                }
                ctx.trace("timer_cancel idx=%zu was_armed=%d", idx, was_armed ? 1 : 0);
            }
        } else if (action == 4u) {
            /* Destroy TimerCore */
            const size_t idx = cursor.range_u32(0u, static_cast<uint32_t>(kMaxTimers - 1u));
            if (timers[idx] != nullptr) {
                TimerSlot* slot = timers[idx].get();
                bool was_armed = false;
                FUZZ_CHECK(ctx, slc_timer_cancel(slot->handle, &was_armed) == SLC_OK);
                if (was_armed && slot->cq_mode) {
                    slot->cq_pending.fetch_sub(1u, std::memory_order_acq_rel);
                }
                const slc_err_t rc = destroy_timer_retry(slot->handle, cq, ctx);
                FUZZ_CHECK_MSG(ctx, rc == SLC_OK, "destroy_timer_retry timed out");
                FUZZ_CHECK_MSG(ctx, slot->cq_pending.load(std::memory_order_acquire) == 0u,
                               "TimerCore CQ pending count non-zero at destroy");
                timers[idx].reset();
                ctx.trace("timer_destroy idx=%zu", idx);
            }
        } else if (action == 5u || action == 6u) {
            /* Arm inline UserTimerOp (slc_timer_arm_op) in CB or CQ mode */
            const size_t idx = cursor.range_u32(0u, static_cast<uint32_t>(kMaxOps - 1u));
            if (ops[idx] != nullptr && ops[idx]->completions.load(std::memory_order_acquire) == 1) {
                ops[idx].reset();
            }
            if (ops[idx] == nullptr) {
                auto op = std::make_unique<TimerOpSlot>();
                op->fctx = &ctx;
                op->cq_mode = cursor.next_bool();
                op->tag = UINT64_C(0x8000000000000000) | (next_tag++);

                slc_op_attrs_t attrs{};
                FUZZ_CHECK(ctx, slc_op_attrs_init(&attrs, sizeof(attrs)) == SLC_OK);
                attrs.user_tag = op->tag;
                if (op->cq_mode) {
                    attrs.cq_or_null = cq;
                }

                const uint32_t dl_pick = cursor.range_u32(0u, 3u);
                const bool use_abs = cursor.next_bool();
                uint64_t dl_val = 0u;
                uint32_t mode = SLC_TIMER_ARM_RELATIVE_MS;
                if (use_abs) {
                    mode = SLC_TIMER_ARM_ABSOLUTE_NS;
                    const uint64_t now = slc_monotonic_now_ns();
                    dl_val = (dl_pick == 0u) ? now : (dl_pick == 1u ? now + UINT64_C(200000) : now + UINT64_C(60000000000));
                } else {
                    dl_val = (dl_pick == 0u) ? 0u : (dl_pick == 1u ? 1u : 60000u);
                }

                const slc_err_t rc = slc_timer_arm_op(
                    eng, dl_val, mode, &attrs, &op->storage,
                    op->cq_mode ? nullptr : &timer_op_cb,
                    op.get(), &op->handle);
                ctx.trace("timer_arm_op idx=%zu cq=%d rc=%d", idx, op->cq_mode ? 1 : 0, static_cast<int>(rc));
                if (engine_closed) {
                    FUZZ_CHECK(ctx, rc == SLC_ERR_ENGINE_CLOSING && op->handle == nullptr);
                } else {
                    FUZZ_CHECK(ctx, rc == SLC_PENDING && op->handle != nullptr);
                    ops[idx] = std::move(op);
                }
            }
        } else if (action == 7u) {
            /* Cancel UserTimerOp (including duplicate cancel check) */
            const size_t idx = cursor.range_u32(0u, static_cast<uint32_t>(kMaxOps - 1u));
            if (ops[idx] != nullptr) {
                const bool c1 = slc_op_cancel(ops[idx]->handle);
                const bool c2 = slc_op_cancel(ops[idx]->handle);
                FUZZ_CHECK_MSG(ctx, !c2, "second slc_op_cancel returned true");
                ctx.trace("timer_op_cancel idx=%zu c1=%d", idx, c1 ? 1 : 0);
            }
        } else if (action == 8u) {
            /* Drain CQ + check CQ stats */
            drain_cq_events(cq, ctx);
            slc_cq_stats_t cst{};
            cst.struct_size = static_cast<uint32_t>(sizeof(cst));
            cst.abi_version = SLC_CQ_STATS_ABI_VERSION;
            FUZZ_CHECK(ctx, slc_cq_get_stats(cq, &cst) == SLC_OK);
            FUZZ_CHECK(ctx, cst.dropped_events == 0u);
        } else {
            /* Request engine close late in the sequence */
            if (!engine_closed && step >= (bounded_steps * 3u) / 4u && cursor.chance_pct(35u)) {
                FUZZ_CHECK(ctx, slc_engine_request_close(eng) == SLC_OK);
                engine_closed = true;
                ctx.trace("engine_request_close");
            } else {
                std::this_thread::yield();
            }
        }
    }

    /* Teardown: cancel all far-future ops, drain CQ, wait for exact-once completion, destroy handles */
    for (size_t i = 0u; i < kMaxOps; ++i) {
        if (ops[i] != nullptr) {
            (void)slc_op_cancel(ops[i]->handle);
        }
    }
    for (size_t i = 0u; i < kMaxTimers; ++i) {
        if (timers[i] != nullptr) {
            bool was_armed = false;
            FUZZ_CHECK(ctx, slc_timer_cancel(timers[i]->handle, &was_armed) == SLC_OK);
            if (was_armed && timers[i]->cq_mode) {
                timers[i]->cq_pending.fetch_sub(1u, std::memory_order_acq_rel);
            }
        }
    }

    for (int wait = 0; wait < 2000; ++wait) {
        drain_cq_events(cq, ctx);
        bool all_ops_done = true;
        for (size_t i = 0u; i < kMaxOps; ++i) {
            if (ops[i] != nullptr && ops[i]->completions.load(std::memory_order_acquire) == 0) {
                all_ops_done = false;
                break;
            }
        }
        if (all_ops_done) {
            break;
        }
        std::this_thread::yield();
        if (wait > 200) {
            std::this_thread::sleep_for(std::chrono::microseconds(100));
        }
    }

    for (size_t i = 0u; i < kMaxOps; ++i) {
        if (ops[i] != nullptr) {
            FUZZ_CHECK_MSG(ctx, ops[i]->completions.load(std::memory_order_acquire) == 1,
                           "timer_arm_op idx=%zu did not complete exactly once", i);
            ops[i].reset();
        }
    }
    for (size_t i = 0u; i < kMaxTimers; ++i) {
        if (timers[i] != nullptr) {
            FUZZ_CHECK(ctx, destroy_timer_retry(timers[i]->handle, cq, ctx) == SLC_OK);
            FUZZ_CHECK(ctx, timers[i]->cq_pending.load(std::memory_order_acquire) == 0u);
            timers[i].reset();
        }
    }

    drain_cq_events(cq, ctx);
    FUZZ_CHECK(ctx, slc_cq_close(cq) == SLC_OK);
    FUZZ_CHECK(ctx, slc_cq_destroy(cq) == SLC_OK);
    FUZZ_CHECK(ctx, slc_engine_destroy(eng, 5000u) == SLC_OK);
}

} // namespace

SLUICE_FUZZ_ENTRYPOINT("timer_core",
                       UINT64_C(0x714E2C02E0000001),
                       96u,
                       8u,
                       run_fuzz)
