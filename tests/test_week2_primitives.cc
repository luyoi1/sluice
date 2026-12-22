#include <sluice/sluice.hpp>

#include <atomic>
#include <chrono>
#include <cstdio>
#include <cstdlib>
#include <cstring>
#include <memory>
#include <thread>
#include <vector>

#define SLC_CHECK(cond)                                                          \
    do {                                                                         \
        if (!(cond)) {                                                           \
            std::fprintf(stderr, "CHECK FAILED at %s:%d: %s\n", __FILE__,        \
                         __LINE__, #cond);                                       \
            std::abort();                                                        \
        }                                                                        \
    } while (0)

#if defined(SLUICE_ENABLE_TEST_HOOKS)
#if defined(_WIN32)
#define SLUICE_TEST_HOOK_EXPORT extern "C" __declspec(dllexport)
#else
#define SLUICE_TEST_HOOK_EXPORT extern "C"
#endif
namespace {
struct GroupCancelGapHookState {
    std::atomic<bool> active{false};
    std::atomic<bool> pass1_paused{false};
    std::atomic<bool> release_drained{false};
    std::atomic<int>  pass1_hits{0};

    std::atomic<bool> drain_hook_active{false};
    void*             watch_before_grp = nullptr;
    uint32_t          watch_before_ord = UINT32_MAX;
    void*             watch_grant_grp = nullptr;
    uint32_t          watch_grant_ord = UINT32_MAX;
    void*             wait_wm_grp = nullptr;
    uint64_t          wait_wm_target = UINT64_MAX;
    std::atomic<bool> trigger_cancel{false};
    std::atomic<bool> wm_published{false};
    std::atomic<int>  wm_expected_count{0};
    std::atomic<int>  wm_seen_count{0};
    std::atomic<bool> drain_hook_fired{false};
};
GroupCancelGapHookState g_gap_hook;
} // namespace

SLUICE_TEST_HOOK_EXPORT void sluice_test_on_group_cancel_pass1_step(void) {
    if (!g_gap_hook.active.load(std::memory_order_acquire)) {
        return;
    }
    if (g_gap_hook.pass1_hits.fetch_add(1, std::memory_order_acq_rel) == 0) {
        g_gap_hook.pass1_paused.store(true, std::memory_order_release);
        while (!g_gap_hook.release_drained.load(std::memory_order_acquire)) {
            std::this_thread::yield();
        }
    }
}

SLUICE_TEST_HOOK_EXPORT void sluice_test_on_gate_release_drained(void) {
    if (!g_gap_hook.active.load(std::memory_order_acquire)) {
        return;
    }
    g_gap_hook.release_drained.store(true, std::memory_order_release);
}

SLUICE_TEST_HOOK_EXPORT void sluice_test_on_group_cancel_watermark_published(void* grp, uint64_t watermark) {
    if (!g_gap_hook.drain_hook_active.load(std::memory_order_acquire)) {
        return;
    }
    const int expected = g_gap_hook.wm_expected_count.load(std::memory_order_acquire);
    if (expected > 0) {
        if (g_gap_hook.wm_seen_count.fetch_add(1, std::memory_order_acq_rel) + 1 >= expected) {
            g_gap_hook.wm_published.store(true, std::memory_order_release);
        }
        return;
    }
    if (grp == g_gap_hook.wait_wm_grp && watermark <= g_gap_hook.wait_wm_target) {
        g_gap_hook.wm_published.store(true, std::memory_order_release);
    }
}

SLUICE_TEST_HOOK_EXPORT void sluice_test_on_drain_before_op_check(void* grp, uint32_t ordinal) {
    if (!g_gap_hook.drain_hook_active.load(std::memory_order_acquire)) {
        return;
    }
    if (g_gap_hook.watch_before_grp != nullptr &&
        grp == g_gap_hook.watch_before_grp &&
        ordinal == g_gap_hook.watch_before_ord &&
        !g_gap_hook.drain_hook_fired.exchange(true, std::memory_order_acq_rel)) {
        g_gap_hook.trigger_cancel.store(true, std::memory_order_release);
        while (!g_gap_hook.wm_published.load(std::memory_order_acquire)) {
            std::this_thread::yield();
        }
    }
}

SLUICE_TEST_HOOK_EXPORT void sluice_test_on_drain_op_granted(void* grp, uint32_t ordinal) {
    if (!g_gap_hook.drain_hook_active.load(std::memory_order_acquire)) {
        return;
    }
    if (g_gap_hook.watch_grant_grp != nullptr &&
        grp == g_gap_hook.watch_grant_grp &&
        ordinal == g_gap_hook.watch_grant_ord &&
        !g_gap_hook.drain_hook_fired.exchange(true, std::memory_order_acq_rel)) {
        g_gap_hook.trigger_cancel.store(true, std::memory_order_release);
        while (!g_gap_hook.wm_published.load(std::memory_order_acquire)) {
            std::this_thread::yield();
        }
    }
}
#endif

namespace {

struct GateOpBox {
    slc_op_storage_t storage{};
    slc_gate_t gate = nullptr;
    std::atomic<int> cb_count{0};
    std::atomic<int>* order_seq = nullptr;
    int seq_num = -1;
    slc_err_t ec = SLC_ERR_INTERNAL;
    slc_lease_token_t lease = 0;
};

void record_gate_cb(void* ctx, slc_err_t ec, slc_lease_token_t lease) noexcept {
    auto* box = static_cast<GateOpBox*>(ctx);
    if (box->order_seq != nullptr) {
        box->seq_num = box->order_seq->fetch_add(1, std::memory_order_acq_rel);
    }
    box->ec = ec;
    box->lease = lease;
    box->cb_count.fetch_add(1, std::memory_order_release);
}

struct LaneOpBox {
    slc_op_storage_t storage{};
    std::atomic<int> cb_count{0};
    std::atomic<int> leaf_count{0};
    slc_err_t op_ec = SLC_ERR_INTERNAL;
    slc_err_t leaf_rc = SLC_ERR_INTERNAL;
    slc_err_t return_rc = SLC_OK;
    uint32_t seen_permit_id = UINT32_MAX;
    void* seen_permit_ctx = nullptr;
};

slc_err_t record_lane_leaf(uint32_t permit_id, void* permit_ctx, void* leaf_ctx) noexcept {
    auto* box = static_cast<LaneOpBox*>(leaf_ctx);
    box->seen_permit_id = permit_id;
    box->seen_permit_ctx = permit_ctx;
    box->leaf_count.fetch_add(1, std::memory_order_acq_rel);
    return box->return_rc;
}

void record_lane_done(void* ctx, slc_err_t op_ec, slc_err_t leaf_rc) noexcept {
    auto* box = static_cast<LaneOpBox*>(ctx);
    box->op_ec = op_ec;
    box->leaf_rc = leaf_rc;
    box->cb_count.fetch_add(1, std::memory_order_release);
}

void test_byte_gate_cancel_head_rescan() {
    sluice::EngineOptions opts;
    opts.compute_threads(2);
    sluice::Engine eng;
    SLC_CHECK(sluice::Engine::create(opts, eng) == SLC_OK);

    sluice::ByteGate gate;
    SLC_CHECK(sluice::ByteGate::create(eng, 1000, 200, false, gate) == SLC_OK);

    /* 1. Cancel-before-enqueue via GroupCore watermark */
    {
        sluice::TaskGroup grp;
        SLC_CHECK(sluice::TaskGroup::create(eng, SLC_LANE_FAST, 0, grp) == SLC_OK);
        SLC_CHECK(grp.request_cancel(5u, SLC_ERR_CANCELLED) == SLC_OK);

        GateOpBox box;
        slc_lease_token_t tok = 999;
        slc_op_t op = reinterpret_cast<slc_op_t>(uintptr_t{0x1});
        slc_err_t rc = slc_gate_acquire_async(
            gate.native_handle(), grp.native_handle(), 5u, SLC_LANE_FAST, 100,
            &box.storage, &record_gate_cb, &box, &tok, &op);
        SLC_CHECK(rc == SLC_ERR_CANCELLED);
        SLC_CHECK(tok == 0 && op == nullptr);
        SLC_CHECK(box.cb_count.load() == 0);

        /* Earlier ordinal (< 5) still succeeds */
        tok = 0;
        rc = slc_gate_acquire_async(
            gate.native_handle(), grp.native_handle(), 4u, SLC_LANE_FAST, 100,
            &box.storage, &record_gate_cb, &box, &tok, &op);
        SLC_CHECK(rc == SLC_OK && tok != 0 && op == nullptr);
        SLC_CHECK(slc_gate_release(gate.native_handle(), tok) == SLC_OK);

        SLC_CHECK(grp.seal() == SLC_OK);
        SLC_CHECK(grp.close() == SLC_OK);
    }

    /* 2. Cancel head-of-line immediately triggers same-lock drain_fifo_locked() WITHOUT
     *    releasing lease0, waking small op2 behind head op1! */
    {
        slc_lease_token_t lease0 = 0;
        SLC_CHECK(slc_gate_acquire_sync(gate.native_handle(), nullptr, 0, SLC_LANE_FAST, 600, &lease0) == SLC_OK);
        SLC_CHECK(lease0 != 0);

        GateOpBox op1_box;
        slc_lease_token_t tok1 = 0;
        slc_op_t op1 = nullptr;
        SLC_CHECK(slc_gate_acquire_async(
            gate.native_handle(), nullptr, 1, SLC_LANE_FAST, 500,
            &op1_box.storage, &record_gate_cb, &op1_box, &tok1, &op1) == SLC_PENDING);
        SLC_CHECK(op1 != nullptr);

        GateOpBox op2_box;
        slc_lease_token_t tok2 = 0;
        slc_op_t op2 = nullptr;
        SLC_CHECK(slc_gate_acquire_async(
            gate.native_handle(), nullptr, 2, SLC_LANE_FAST, 200,
            &op2_box.storage, &record_gate_cb, &op2_box, &tok2, &op2) == SLC_PENDING);
        SLC_CHECK(op2 != nullptr);

        /* Cancel op1 head WITHOUT releasing lease0: op2 MUST grant immediately! */
        SLC_CHECK(slc_op_cancel(op1));
        SLC_CHECK(op1_box.cb_count.load(std::memory_order_acquire) == 1);
        SLC_CHECK(op1_box.ec == SLC_ERR_CANCELLED);
        SLC_CHECK(op1_box.lease == 0);

        SLC_CHECK(op2_box.cb_count.load(std::memory_order_acquire) == 1);
        SLC_CHECK(op2_box.ec == SLC_OK);
        SLC_CHECK(op2_box.lease != 0);

        /* Grant-before-cancel: late cancel on op2 MUST return false */
        SLC_CHECK(!slc_op_cancel(op2));
        SLC_CHECK(!slc_op_cancel(op1));

        SLC_CHECK(slc_gate_release(gate.native_handle(), op2_box.lease) == SLC_OK);
        SLC_CHECK(slc_gate_release(gate.native_handle(), lease0) == SLC_OK);
    }

    SLC_CHECK(gate.close() == SLC_OK);
    SLC_CHECK(eng.close(5000) == SLC_OK);
    std::printf("  [ok] test_byte_gate_cancel_head_rescan\n");
}

void test_byte_gate_fast_reserve_starvation_monster_and_tokens() {
    sluice::EngineOptions opts;
    opts.compute_threads(2);
    sluice::Engine eng;
    SLC_CHECK(sluice::Engine::create(opts, eng) == SLC_OK);

    /* 1. Fast reserve + anti-starvation skip limit */
    {
        sluice::ByteGate gate;
        SLC_CHECK(sluice::ByteGate::create(eng, 1000, 200, false, gate) == SLC_OK);

        /* Oversized rejected when clamp=false */
        slc_lease_token_t bad_tok = 0;
        SLC_CHECK(slc_gate_acquire_sync(gate.native_handle(), nullptr, 0, SLC_LANE_FAST, 1001, &bad_tok) ==
                  SLC_ERR_OVER_BUDGET);

        /* Occupy 600 bytes -> slow headroom = 1000 - 200 - 600 = 200; Fast headroom = 400 */
        slc_lease_token_t l_hold = 0;
        SLC_CHECK(slc_gate_acquire_sync(gate.native_handle(), nullptr, 0, SLC_LANE_FAST, 600, &l_hold) == SLC_OK);

        /* Slow request for 300 blocks (exceeds slow headroom 200, even though 400 free) */
        GateOpBox slow_box;
        slc_lease_token_t slow_tok = 0;
        slc_op_t slow_op = nullptr;
        SLC_CHECK(slc_gate_acquire_async(
            gate.native_handle(), nullptr, 1, SLC_LANE_SLOW, 300,
            &slow_box.storage, &record_gate_cb, &slow_box, &slow_tok, &slow_op) == SLC_PENDING);

        /* Fast request for 150 succeeds using reserved headroom (1/4 skips) */
        slc_lease_token_t l_fast = 0;
        SLC_CHECK(slc_gate_acquire_sync(gate.native_handle(), nullptr, 2, SLC_LANE_FAST, 150, &l_fast) == SLC_OK);
        SLC_CHECK(slc_gate_release(gate.native_handle(), l_fast) == SLC_OK);

        /* Burn remaining fast skips (2, 3, 4) */
        for (int i = 0; i < 3; ++i) {
            SLC_CHECK(slc_gate_acquire_sync(gate.native_handle(), nullptr, 3 + i, SLC_LANE_FAST, 50, &l_fast) == SLC_OK);
            SLC_CHECK(slc_gate_release(gate.native_handle(), l_fast) == SLC_OK);
        }

        /* 5th Fast request MUST now queue behind throttled Slow head (anti-starvation!) */
        GateOpBox throttled_fast;
        slc_lease_token_t tf_tok = 0;
        slc_op_t tf_op = nullptr;
        SLC_CHECK(slc_gate_acquire_async(
            gate.native_handle(), nullptr, 10, SLC_LANE_FAST, 50,
            &throttled_fast.storage, &record_gate_cb, &throttled_fast, &tf_tok, &tf_op) == SLC_PENDING);
        SLC_CHECK(slow_box.cb_count.load() == 0);
        SLC_CHECK(throttled_fast.cb_count.load() == 0);

        /* Release l_hold -> Slow runs FIRST, then throttled Fast runs! */
        SLC_CHECK(slc_gate_release(gate.native_handle(), l_hold) == SLC_OK);
        SLC_CHECK(slow_box.cb_count.load() == 1 && slow_box.ec == SLC_OK && slow_box.lease != 0);
        SLC_CHECK(throttled_fast.cb_count.load() == 1 && throttled_fast.ec == SLC_OK && throttled_fast.lease != 0);

        /* Double release & stale cross-gen release & wrong-gate release checks */
        slc_lease_token_t used_tok = slow_box.lease;
        SLC_CHECK(slc_gate_release(gate.native_handle(), used_tok) == SLC_OK);
        SLC_CHECK(slc_gate_release(gate.native_handle(), used_tok) == SLC_ERR_INVALID_ARG);
        SLC_CHECK(slc_gate_release(gate.native_handle(), 0) == SLC_ERR_INVALID_ARG);

        sluice::ByteGate other_gate;
        SLC_CHECK(sluice::ByteGate::create(eng, 1000, 0, false, other_gate) == SLC_OK);
        SLC_CHECK(slc_gate_release(other_gate.native_handle(), throttled_fast.lease) == SLC_ERR_INVALID_ARG);
        SLC_CHECK(slc_gate_release(gate.native_handle(), throttled_fast.lease) == SLC_OK);

        /* Re-acquire same slot and verify old token still fails */
        slc_lease_token_t new_tok = 0;
        SLC_CHECK(slc_gate_acquire_sync(gate.native_handle(), nullptr, 0, SLC_LANE_FAST, 10, &new_tok) == SLC_OK);
        SLC_CHECK(new_tok != used_tok);
        SLC_CHECK(slc_gate_release(gate.native_handle(), used_tok) == SLC_ERR_INVALID_ARG);
        SLC_CHECK(slc_gate_release(gate.native_handle(), new_tok) == SLC_OK);

        /* W2-BLK-06: Same-Gate cross-slot index tampering MUST be rejected & preserve both slots */
        {
            slc_lease_token_t tok_a = 0;
            slc_lease_token_t tok_b = 0;
            SLC_CHECK(slc_gate_acquire_sync(gate.native_handle(), nullptr, 0, SLC_LANE_FAST, 10, &tok_a) == SLC_OK);
            SLC_CHECK(slc_gate_acquire_sync(gate.native_handle(), nullptr, 1, SLC_LANE_FAST, 10, &tok_b) == SLC_OK);
            SLC_CHECK(tok_a != 0 && tok_b != 0);
            const slc_lease_token_t idx_mask = 0xFFFFFu;
            SLC_CHECK((tok_a & idx_mask) != (tok_b & idx_mask));
            const slc_lease_token_t tampered = (tok_a & ~idx_mask) | (tok_b & idx_mask);
            SLC_CHECK(slc_gate_release(gate.native_handle(), tampered) == SLC_ERR_INVALID_ARG);
            /* Cross-gate check on fresh active slots */
            SLC_CHECK(slc_gate_release(other_gate.native_handle(), tok_a) == SLC_ERR_INVALID_ARG);
            /* Both real holders MUST still release cleanly */
            SLC_CHECK(slc_gate_release(gate.native_handle(), tok_a) == SLC_OK);
            SLC_CHECK(slc_gate_release(gate.native_handle(), tok_b) == SLC_OK);
        }

        SLC_CHECK(other_gate.close() == SLC_OK);
        SLC_CHECK(gate.close() == SLC_OK);
    }

    /* 1b. W2-BLK-07: Continuous small Slow arrivals MUST NOT starve queued large Fast head */
    {
        sluice::ByteGate sym_gate;
        SLC_CHECK(sluice::ByteGate::create(eng, 1000, 200, false, sym_gate) == SLC_OK);

        slc_lease_token_t holder = 0;
        SLC_CHECK(slc_gate_acquire_sync(sym_gate.native_handle(), nullptr, 0, SLC_LANE_FAST, 300, &holder) == SLC_OK);

        /* Large Fast (800) cannot fit in 700 free -> queues */
        GateOpBox large_fast;
        slc_lease_token_t lf_tok = 0;
        slc_op_t lf_op = nullptr;
        SLC_CHECK(slc_gate_acquire_async(
            sym_gate.native_handle(), nullptr, 1, SLC_LANE_FAST, 800,
            &large_fast.storage, &record_gate_cb, &large_fast, &lf_tok, &lf_op) == SLC_PENDING);

        /* Burn 4 small Slow skips (slow headroom = 1000 - 300 - 200 = 500) */
        for (int i = 0; i < 4; ++i) {
            slc_lease_token_t s_tok = 0;
            SLC_CHECK(slc_gate_acquire_sync(
                sym_gate.native_handle(), nullptr, static_cast<uint32_t>(2 + i),
                SLC_LANE_SLOW, 100, &s_tok) == SLC_OK);
            SLC_CHECK(slc_gate_release(sym_gate.native_handle(), s_tok) == SLC_OK);
        }

        /* 5th small Slow MUST now queue behind starved Fast head! */
        GateOpBox throttled_slow;
        slc_lease_token_t ts_tok = 0;
        slc_op_t ts_op = nullptr;
        SLC_CHECK(slc_gate_acquire_async(
            sym_gate.native_handle(), nullptr, 6, SLC_LANE_SLOW, 100,
            &throttled_slow.storage, &record_gate_cb, &throttled_slow, &ts_tok, &ts_op) == SLC_PENDING);
        SLC_CHECK(large_fast.cb_count.load() == 0);
        SLC_CHECK(throttled_slow.cb_count.load() == 0);

        /* Release holder -> large Fast MUST be granted FIRST; Slow grants after Fast releases */
        SLC_CHECK(slc_gate_release(sym_gate.native_handle(), holder) == SLC_OK);
        SLC_CHECK(large_fast.cb_count.load() == 1 && large_fast.ec == SLC_OK && large_fast.lease != 0);
        SLC_CHECK(throttled_slow.cb_count.load() == 0);

        SLC_CHECK(slc_gate_release(sym_gate.native_handle(), large_fast.lease) == SLC_OK);
        SLC_CHECK(throttled_slow.cb_count.load() == 1 && throttled_slow.ec == SLC_OK && throttled_slow.lease != 0);
        SLC_CHECK(slc_gate_release(sym_gate.native_handle(), throttled_slow.lease) == SLC_OK);
        SLC_CHECK(sym_gate.close() == SLC_OK);
    }

    /* 1c. Group suffix cancel atomicity (P1-Fable-F9): large head + small successor both cancelled */
    {
        sluice::ByteGate grp_gate;
        SLC_CHECK(sluice::ByteGate::create(eng, 200, 0, false, grp_gate) == SLC_OK);
        sluice::TaskGroup grp;
        SLC_CHECK(sluice::TaskGroup::create(eng, SLC_LANE_FAST, 0, grp) == SLC_OK);

        slc_lease_token_t hold = 0;
        SLC_CHECK(slc_gate_acquire_sync(grp_gate.native_handle(), nullptr, 0, SLC_LANE_FAST, 100, &hold) == SLC_OK);

        GateOpBox op_a, op_b;
        slc_lease_token_t tok_a = 0, tok_b = 0;
        slc_op_t h_a = nullptr, h_b = nullptr;
        /* A needs 150 (blocked), B needs 50 (fits if A were removed and drained individually!) */
        SLC_CHECK(slc_gate_acquire_async(
            grp_gate.native_handle(), grp.native_handle(), 1, SLC_LANE_FAST, 150,
            &op_a.storage, &record_gate_cb, &op_a, &tok_a, &h_a) == SLC_PENDING);
        SLC_CHECK(slc_gate_acquire_async(
            grp_gate.native_handle(), grp.native_handle(), 2, SLC_LANE_FAST, 50,
            &op_b.storage, &record_gate_cb, &op_b, &tok_b, &h_b) == SLC_PENDING);

        SLC_CHECK(grp.request_cancel(1u, SLC_ERR_CANCELLED) == SLC_OK);
        SLC_CHECK(op_a.cb_count.load() == 1 && op_a.ec == SLC_ERR_CANCELLED && op_a.lease == 0);
        SLC_CHECK(op_b.cb_count.load() == 1 && op_b.ec == SLC_ERR_CANCELLED && op_b.lease == 0);

        SLC_CHECK(slc_gate_release(grp_gate.native_handle(), hold) == SLC_OK);
        SLC_CHECK(grp.seal() == SLC_OK);
        SLC_CHECK(grp.close() == SLC_OK);
        SLC_CHECK(grp_gate.close() == SLC_OK);
    }

    /* 2. Monster page on small budget with clamp_oversized=true: zero deadlock on Fast & Slow */
    {
        sluice::ByteGate clamp_gate;
        SLC_CHECK(sluice::ByteGate::create(eng, 1000, 200, true, clamp_gate) == SLC_OK);

        slc_lease_token_t l_small = 0;
        SLC_CHECK(slc_gate_acquire_sync(clamp_gate.native_handle(), nullptr, 0, SLC_LANE_FAST, 100, &l_small) == SLC_OK);

        /* Monster Slow (est=5000, clamped=1000 > slow_limit 800) queues until gate drains to 0 */
        GateOpBox monster_slow;
        slc_lease_token_t ms_tok = 0;
        slc_op_t ms_op = nullptr;
        SLC_CHECK(slc_gate_acquire_async(
            clamp_gate.native_handle(), nullptr, 1, SLC_LANE_SLOW, 5000,
            &monster_slow.storage, &record_gate_cb, &monster_slow, &ms_tok, &ms_op) == SLC_PENDING);

        SLC_CHECK(slc_gate_release(clamp_gate.native_handle(), l_small) == SLC_OK);
        SLC_CHECK(monster_slow.cb_count.load() == 1 && monster_slow.ec == SLC_OK && monster_slow.lease != 0);
        SLC_CHECK(slc_gate_release(clamp_gate.native_handle(), monster_slow.lease) == SLC_OK);

        /* Monster Fast fast-path when idle */
        slc_lease_token_t mf_tok = 0;
        SLC_CHECK(slc_gate_acquire_sync(clamp_gate.native_handle(), nullptr, 2, SLC_LANE_FAST, 9999, &mf_tok) == SLC_OK);
        SLC_CHECK(slc_gate_release(clamp_gate.native_handle(), mf_tok) == SLC_OK);

        SLC_CHECK(clamp_gate.close() == SLC_OK);
    }

    /* 3. Cross-Engine first-gate first-lease token swap MUST be rejected by both gates */
    {
        sluice::EngineOptions e1_opts, e2_opts;
        e1_opts.compute_threads(1);
        e2_opts.compute_threads(1);
        sluice::Engine eng1, eng2;
        SLC_CHECK(sluice::Engine::create(e1_opts, eng1) == SLC_OK);
        SLC_CHECK(sluice::Engine::create(e2_opts, eng2) == SLC_OK);

        sluice::ByteGate g1, g2;
        SLC_CHECK(sluice::ByteGate::create(eng1, 100, 0, false, g1) == SLC_OK);
        SLC_CHECK(sluice::ByteGate::create(eng2, 100, 0, false, g2) == SLC_OK);

        slc_lease_token_t tok1 = 0, tok2 = 0;
        SLC_CHECK(slc_gate_acquire_sync(g1.native_handle(), nullptr, 0, SLC_LANE_FAST, 10, &tok1) == SLC_OK);
        SLC_CHECK(slc_gate_acquire_sync(g2.native_handle(), nullptr, 0, SLC_LANE_FAST, 10, &tok2) == SLC_OK);
        SLC_CHECK(tok1 != 0 && tok2 != 0 && tok1 != tok2);

        /* Swapped releases MUST fail on both gates without corrupting either lease */
        SLC_CHECK(slc_gate_release(g1.native_handle(), tok2) == SLC_ERR_INVALID_ARG);
        SLC_CHECK(slc_gate_release(g2.native_handle(), tok1) == SLC_ERR_INVALID_ARG);

        /* Each gate's real lease still releases cleanly */
        SLC_CHECK(slc_gate_release(g1.native_handle(), tok1) == SLC_OK);
        SLC_CHECK(slc_gate_release(g2.native_handle(), tok2) == SLC_OK);

        SLC_CHECK(g1.close() == SLC_OK);
        SLC_CHECK(g2.close() == SLC_OK);
        SLC_CHECK(eng1.close(5000) == SLC_OK);
        SLC_CHECK(eng2.close(5000) == SLC_OK);
    }

    SLC_CHECK(eng.close(5000) == SLC_OK);
    std::printf("  [ok] test_byte_gate_fast_reserve_starvation_monster_and_tokens\n");
}

void test_byte_gate_concurrent_cancel_grant_race() {
    sluice::EngineOptions opts;
    opts.compute_threads(2);
    sluice::Engine eng;
    SLC_CHECK(sluice::Engine::create(opts, eng) == SLC_OK);

    sluice::ByteGate gate;
    SLC_CHECK(sluice::ByteGate::create(eng, 100, 20, false, gate) == SLC_OK);

    for (int iter = 0; iter < 40; ++iter) {
        slc_lease_token_t blocker = 0;
        SLC_CHECK(slc_gate_acquire_sync(gate.native_handle(), nullptr, 0, SLC_LANE_FAST, 100, &blocker) == SLC_OK);

        struct HeapOp {
            slc_op_storage_t storage{};
            std::atomic<int> cb_hits{0};
            std::atomic<bool> done{false};
            std::atomic<slc_lease_token_t> lease{0};
            slc_gate_t gate = nullptr;
            std::atomic<int> cancel_in_progress{0};
        };

        constexpr int kOps = 6;
        std::vector<std::unique_ptr<HeapOp>> boxes(kOps);
        std::vector<slc_op_t> ops(kOps, nullptr);

        auto race_cb = [](void* ctx, slc_err_t ec, slc_lease_token_t tok) noexcept {
            auto* b = static_cast<HeapOp*>(ctx);
            SLC_CHECK(b->cb_hits.fetch_add(1, std::memory_order_acq_rel) == 0);
            if (ec == SLC_OK) {
                SLC_CHECK(tok != 0);
                b->lease.store(tok, std::memory_order_release);
            } else {
                SLC_CHECK(tok == 0);
            }
            b->done.store(true, std::memory_order_release);
        };

        for (int i = 0; i < kOps; ++i) {
            boxes[i] = std::make_unique<HeapOp>();
            boxes[i]->gate = gate.native_handle();
            slc_lease_token_t tok_ok = 0;
            slc_err_t rc = slc_gate_acquire_async(
                gate.native_handle(), nullptr, static_cast<uint32_t>(i),
                (i % 2 == 0) ? SLC_LANE_FAST : SLC_LANE_SLOW, 30,
                &boxes[i]->storage, race_cb, boxes[i].get(), &tok_ok, &ops[i]);
            SLC_CHECK(rc == SLC_PENDING && ops[i] != nullptr);
        }

        std::thread releaser([&]() {
            SLC_CHECK(slc_gate_release(gate.native_handle(), blocker) == SLC_OK);
        });
        std::thread canceller([&]() {
            for (int i = 0; i < kOps; ++i) {
                (void)slc_op_cancel(ops[i]);
            }
        });
        std::thread late_canceller([&]() {
            for (int i = kOps - 1; i >= 0; --i) {
                (void)slc_op_cancel(ops[i]);
            }
        });

        releaser.join();
        canceller.join();
        late_canceller.join();

        for (int i = 0; i < kOps; ++i) {
            while (!boxes[i]->done.load(std::memory_order_acquire)) {
                std::this_thread::yield();
            }
            SLC_CHECK(boxes[i]->cb_hits.load(std::memory_order_acquire) == 1);
            slc_lease_token_t l = boxes[i]->lease.load(std::memory_order_acquire);
            if (l != 0) {
                SLC_CHECK(slc_gate_release(gate.native_handle(), l) == SLC_OK);
            }
            boxes[i].reset();
        }
    }

    SLC_CHECK(gate.close() == SLC_OK);
    SLC_CHECK(eng.close(5000) == SLC_OK);
    std::printf("  [ok] test_byte_gate_concurrent_cancel_grant_race\n");
}

void test_resource_lane() {
    sluice::EngineOptions opts;
    opts.compute_threads(2);
    sluice::Engine eng;
    SLC_CHECK(sluice::Engine::create(opts, eng) == SLC_OK);

    /* 1. Permit init/destroy + rollback on mid-init failure */
    {
        struct InitState {
            int inits = 0;
            int destroys = 0;
            int fail_at = 2;
        } st;

        slc_lane_ops_t ops{};
        SLC_CHECK(slc_lane_ops_init(&ops, sizeof(ops)) == SLC_OK);
        ops.user_ctx = &st;
        ops.init_permit = [](uint32_t pid, void* ctx, void** out_ctx) noexcept -> slc_err_t {
            auto* s = static_cast<InitState*>(ctx);
            if (static_cast<int>(pid) == s->fail_at) {
                return SLC_ERR_NO_MEM;
            }
            ++s->inits;
            *out_ctx = reinterpret_cast<void*>(static_cast<uintptr_t>(pid + 100u));
            return SLC_OK;
        };
        ops.destroy_permit = [](uint32_t, void* ctx, void*) noexcept {
            auto* s = static_cast<InitState*>(ctx);
            ++s->destroys;
        };

        sluice::ResourceLane failed_lane;
        SLC_CHECK(sluice::ResourceLane::create(eng, 4, 1, &ops, failed_lane) == SLC_ERR_NO_MEM);
        SLC_CHECK(st.inits == 2 && st.destroys == 2);

        st.inits = 0;
        st.destroys = 0;
        st.fail_at = -1;
        sluice::ResourceLane ok_lane;
        SLC_CHECK(sluice::ResourceLane::create(eng, 3, 1, &ops, ok_lane) == SLC_OK);
        SLC_CHECK(st.inits == 3 && st.destroys == 0);

        /* op_ec vs leaf_rc separation (both sync and async with record_lane_leaf) */
        slc_err_t leaf_rc = SLC_OK;
        struct LeafArg {
            uintptr_t ctx_val = 0;
            slc_err_t rc = SLC_ERR_OVER_BUDGET;
        } la;
        SLC_CHECK(slc_lane_run_sync(
            ok_lane.native_handle(), nullptr, 0, SLC_LANE_FAST,
            [](uint32_t pid, void* pctx, void* lctx) noexcept -> slc_err_t {
                auto* a = static_cast<LeafArg*>(lctx);
                a->ctx_val = reinterpret_cast<uintptr_t>(pctx);
                SLC_CHECK(a->ctx_val == pid + 100u);
                return a->rc;
            },
            &la, &leaf_rc) == SLC_OK);
        SLC_CHECK(leaf_rc == SLC_ERR_OVER_BUDGET);

        LaneOpBox async_fast_box;
        async_fast_box.return_rc = SLC_ERR_TIMEOUT;
        slc_err_t async_fast_rc = SLC_OK;
        slc_op_t async_fast_op = nullptr;
        SLC_CHECK(slc_lane_run_async(
            ok_lane.native_handle(), nullptr, 1, SLC_LANE_FAST,
            &async_fast_box.storage, &record_lane_leaf, &async_fast_box,
            &record_lane_done, &async_fast_box, &async_fast_rc, &async_fast_op) == SLC_OK);
        SLC_CHECK(async_fast_op == nullptr);
        SLC_CHECK(async_fast_rc == SLC_ERR_TIMEOUT);
        SLC_CHECK(async_fast_box.leaf_count.load() == 1);
        SLC_CHECK(async_fast_box.cb_count.load() == 0);
        SLC_CHECK(reinterpret_cast<uintptr_t>(async_fast_box.seen_permit_ctx) ==
                  async_fast_box.seen_permit_id + 100u);

        SLC_CHECK(ok_lane.close() == SLC_OK);
        SLC_CHECK(st.destroys == 3);
    }

    /* 2. K=1 mutual exclusion + iterative drain of 200 queued ops without recursion overflow */
    {
        sluice::ResourceLane k1_lane;
        SLC_CHECK(sluice::ResourceLane::create(eng, 1, 0, nullptr, k1_lane) == SLC_OK);

        int non_atomic_shared = 0;
        std::atomic<bool> inside_leaf{false};
        std::atomic<bool> release_first{false};
        std::pair<std::atomic<bool>*, std::atomic<bool>*> holder_sync(&inside_leaf, &release_first);

        std::thread holder([&]() {
            slc_err_t lrc = SLC_OK;
            SLC_CHECK(slc_lane_run_sync(
                k1_lane.native_handle(), nullptr, 0, SLC_LANE_FAST,
                [](uint32_t pid, void*, void* ctx) noexcept -> slc_err_t {
                    SLC_CHECK(pid == 0);
                    auto* tup = static_cast<std::pair<std::atomic<bool>*, std::atomic<bool>*>*>(ctx);
                    tup->first->store(true, std::memory_order_release);
                    while (!tup->second->load(std::memory_order_acquire)) {
                        std::this_thread::yield();
                    }
                    return SLC_OK;
                },
                &holder_sync, &lrc) == SLC_OK);
        });
        while (!inside_leaf.load(std::memory_order_acquire)) {
            std::this_thread::yield();
        }

        constexpr int kWaiters = 200;
        std::vector<LaneOpBox> boxes(kWaiters);
        std::vector<slc_op_t> ops(kWaiters, nullptr);

        struct IterArg {
            int* shared;
            slc_err_t rc;
        };
        std::vector<IterArg> args(kWaiters);
        for (int i = 0; i < kWaiters; ++i) {
            args[i] = IterArg{&non_atomic_shared, (i % 7 == 0) ? SLC_ERR_TIMEOUT : SLC_OK};
            slc_err_t fast_rc = SLC_OK;
            slc_err_t rc = slc_lane_run_async(
                k1_lane.native_handle(), nullptr, static_cast<uint32_t>(i),
                (i % 2 == 0) ? SLC_LANE_FAST : SLC_LANE_SLOW,
                &boxes[i].storage,
                [](uint32_t pid, void*, void* lctx) noexcept -> slc_err_t {
                    SLC_CHECK(pid == 0);
                    auto* a = static_cast<IterArg*>(lctx);
                    ++(*a->shared);
                    return a->rc;
                },
                &args[i], &record_lane_done, &boxes[i], &fast_rc, &ops[i]);
            SLC_CHECK(rc == SLC_PENDING && ops[i] != nullptr);
        }

        /* Cancel waiter 50 before releasing permit; leaf must NOT run for waiter 50 */
        SLC_CHECK(slc_op_cancel(ops[50]));
        SLC_CHECK(boxes[50].cb_count.load() == 1);
        SLC_CHECK(boxes[50].op_ec == SLC_ERR_CANCELLED);
        SLC_CHECK(boxes[50].leaf_count.load() == 0);

        release_first.store(true, std::memory_order_release);
        holder.join();

        for (int i = 0; i < kWaiters; ++i) {
            SLC_CHECK(boxes[i].cb_count.load(std::memory_order_acquire) == 1);
            if (i != 50) {
                SLC_CHECK(boxes[i].op_ec == SLC_OK);
                SLC_CHECK(boxes[i].leaf_rc == args[i].rc);
            }
        }
        SLC_CHECK(non_atomic_shared == kWaiters - 1);
        SLC_CHECK(k1_lane.close() == SLC_OK);
    }

    SLC_CHECK(eng.close(5000) == SLC_OK);
    std::printf("  [ok] test_resource_lane\n");
}

void test_ordered_committer() {
    sluice::EngineOptions opts;
    opts.compute_threads(3);
    sluice::Engine eng;
    SLC_CHECK(sluice::Engine::create(opts, eng) == SLC_OK);

    struct Artifact {
        uint32_t ord = 0;
        std::atomic<int>* destroy_hits = nullptr;
    };

    /* 1. Out-of-order submit commits strictly in order 0..N-1 on P0_Egress */
    {
        constexpr uint32_t kTotal = 32;
        std::vector<uint32_t> observed;
        std::atomic<int> destroy_hits{0};

        auto sink = [](uint32_t ord, void* art, void* ctx) noexcept -> slc_err_t {
            auto* obs = static_cast<std::vector<uint32_t>*>(ctx);
            auto* a = static_cast<Artifact*>(art);
            SLC_CHECK(a->ord == ord);
            obs->push_back(ord);
            return SLC_OK;
        };
        auto destroy_art = [](void* art) noexcept {
            auto* a = static_cast<Artifact*>(art);
            a->destroy_hits->fetch_add(1, std::memory_order_acq_rel);
            delete a;
        };

        sluice::OrderedCommitter comm;
        SLC_CHECK(sluice::OrderedCommitter::create(
            eng, kTotal, 4u, sink, destroy_art, &observed, comm) == SLC_OK);

        /* Multi-threaded out-of-order submission respecting bounded window backpressure */
        std::thread t_even([&]() {
            for (uint32_t i = 0; i < kTotal; i += 2) {
                auto* a = new Artifact{i, &destroy_hits};
                SLC_CHECK(comm.submit(i, a) == SLC_OK);
            }
        });
        std::thread t_odd([&]() {
            for (uint32_t i = 1; i < kTotal; i += 2) {
                auto* a = new Artifact{i, &destroy_hits};
                SLC_CHECK(comm.submit(i, a) == SLC_OK);
            }
        });
        t_even.join();
        t_odd.join();

        uint32_t err_ord = 99;
        slc_err_t err = SLC_ERR_INTERNAL;
        SLC_CHECK(comm.wait_all(&err_ord, &err) == SLC_OK);
        SLC_CHECK(err == SLC_OK);
        SLC_CHECK(observed.size() == kTotal);
        for (uint32_t i = 0; i < kTotal; ++i) {
            SLC_CHECK(observed[i] == i);
        }
        SLC_CHECK(destroy_hits.load(std::memory_order_acquire) == static_cast<int>(kTotal));
        SLC_CHECK(comm.close() == SLC_OK);
    }

    /* 2. Failure attribution: ord=3 arrives before ord=2, sink fails at ord=1 ->
     *    out_err_ord MUST be 1 (not 3!), and uncommitted artifacts 2 & 3 destroyed once! */
    {
        std::atomic<int> destroy_hits{0};
        auto sink = [](uint32_t ord, void*, void*) noexcept -> slc_err_t {
            return (ord == 1u) ? SLC_ERR_OVER_BUDGET : SLC_OK;
        };
        auto destroy_art = [](void* art) noexcept {
            auto* a = static_cast<Artifact*>(art);
            a->destroy_hits->fetch_add(1, std::memory_order_acq_rel);
            delete a;
        };

        sluice::OrderedCommitter comm;
        SLC_CHECK(sluice::OrderedCommitter::create(
            eng, 4u, 4u, sink, destroy_art, nullptr, comm) == SLC_OK);

        SLC_CHECK(comm.submit(3u, new Artifact{3u, &destroy_hits}) == SLC_OK);
        SLC_CHECK(comm.submit(2u, new Artifact{2u, &destroy_hits}) == SLC_OK);
        SLC_CHECK(comm.submit(1u, new Artifact{1u, &destroy_hits}) == SLC_OK);
        SLC_CHECK(comm.submit(0u, new Artifact{0u, &destroy_hits}) == SLC_OK);

        uint32_t err_ord = 99;
        slc_err_t err = SLC_OK;
        SLC_CHECK(comm.wait_all(&err_ord, &err) == SLC_ERR_OVER_BUDGET);
        SLC_CHECK(err_ord == 1u && err == SLC_ERR_OVER_BUDGET);
        /* W2-BLK-05: Unconsumed artifacts MUST already be destroyed upon terminal failure BEFORE close() */
        SLC_CHECK(destroy_hits.load(std::memory_order_acquire) == 4);
        SLC_CHECK(comm.close() == SLC_OK);
        SLC_CHECK(destroy_hits.load(std::memory_order_acquire) == 4);
    }

    /* 3. W2-BLK-03: Duplicate submit of in-flight sink ordinal MUST be rejected */
    {
        struct InFlightState {
            std::atomic<bool> in_sink{false};
            std::atomic<bool> release_sink{false};
            std::vector<uint32_t> observed;
        } st;

        auto sink = [](uint32_t ord, void* art, void* ctx) noexcept -> slc_err_t {
            auto* s = static_cast<InFlightState*>(ctx);
            auto* a = static_cast<Artifact*>(art);
            SLC_CHECK(a->ord == ord);
            if (ord == 0u) {
                s->in_sink.store(true, std::memory_order_release);
                while (!s->release_sink.load(std::memory_order_acquire)) {
                    std::this_thread::yield();
                }
            }
            s->observed.push_back(ord);
            return SLC_OK;
        };
        std::atomic<int> destroy_hits{0};
        auto destroy_art = [](void* art) noexcept {
            auto* a = static_cast<Artifact*>(art);
            a->destroy_hits->fetch_add(1, std::memory_order_acq_rel);
            delete a;
        };

        sluice::OrderedCommitter comm;
        SLC_CHECK(sluice::OrderedCommitter::create(
            eng, 2u, 2u, sink, destroy_art, &st, comm) == SLC_OK);

        SLC_CHECK(comm.submit(0u, new Artifact{0u, &destroy_hits}) == SLC_OK);
        while (!st.in_sink.load(std::memory_order_acquire)) {
            std::this_thread::yield();
        }

        auto* dup_art = new Artifact{0u, &destroy_hits};
        SLC_CHECK(comm.submit(0u, dup_art) == SLC_ERR_INVALID_ARG);
        delete dup_art;

        st.release_sink.store(true, std::memory_order_release);
        SLC_CHECK(comm.submit(1u, new Artifact{1u, &destroy_hits}) == SLC_OK);
        SLC_CHECK(comm.wait_all() == SLC_OK);
        SLC_CHECK(st.observed.size() == 2u && st.observed[0] == 0u && st.observed[1] == 1u);
        SLC_CHECK(destroy_hits.load(std::memory_order_acquire) == 2);
        SLC_CHECK(comm.close() == SLC_OK);
    }

    /* 4. W2-BLK-04: 2+ worker pool exhaustion in OrderedCommitter::submit returns SLC_ERR_WOULD_DEADLOCK */
    {
        sluice::EngineOptions w2_opts;
        w2_opts.compute_threads(2);
        sluice::Engine w2_eng;
        SLC_CHECK(sluice::Engine::create(w2_opts, w2_eng) == SLC_OK);

        std::atomic<int> destroy_hits{0};
        auto destroy_art = [](void* art) noexcept {
            auto* a = static_cast<Artifact*>(art);
            a->destroy_hits->fetch_add(1, std::memory_order_acq_rel);
            delete a;
        };
        auto sink = [](uint32_t, void*, void*) noexcept -> slc_err_t { return SLC_OK; };

        sluice::OrderedCommitter comm;
        SLC_CHECK(sluice::OrderedCommitter::create(
            w2_eng, 4u, 1u, sink, destroy_art, nullptr, comm) == SLC_OK);

        std::atomic<int> started{0};
        std::atomic<int> deadlock_hits{0};
        std::atomic<int> ok_hits{0};

        auto worker_submit = [&](uint32_t ord) {
            started.fetch_add(1, std::memory_order_release);
            auto* a = new Artifact{ord, &destroy_hits};
            slc_err_t rc = comm.submit(ord, a);
            if (rc == SLC_ERR_WOULD_DEADLOCK) {
                deadlock_hits.fetch_add(1, std::memory_order_release);
                delete a;
            } else {
                SLC_CHECK(rc == SLC_OK);
                ok_hits.fetch_add(1, std::memory_order_release);
            }
        };

        /* First worker blocks in cv_.wait on ord=2 */
        SLC_CHECK(w2_eng.post(SLC_PRIO_P1_COMPUTE, SLC_LANE_FAST, [&, worker_submit]() {
            worker_submit(2u);
        }) == SLC_OK);
        while (started.load(std::memory_order_acquire) < 1) {
            std::this_thread::yield();
        }
        std::this_thread::sleep_for(std::chrono::milliseconds(15));

        /* Second worker attempts out-of-window submit ord=3 -> MUST return SLC_ERR_WOULD_DEADLOCK */
        SLC_CHECK(w2_eng.post(SLC_PRIO_P1_COMPUTE, SLC_LANE_FAST, [&, worker_submit]() {
            worker_submit(3u);
        }) == SLC_OK);
        while (deadlock_hits.load(std::memory_order_acquire) == 0) {
            std::this_thread::yield();
        }
        SLC_CHECK(deadlock_hits.load(std::memory_order_acquire) == 1);

        /* External thread submits 0, 1, 3 to unblock worker 1 (ord=2) and finish all 4 */
        SLC_CHECK(comm.submit(0u, new Artifact{0u, &destroy_hits}) == SLC_OK);
        SLC_CHECK(comm.submit(1u, new Artifact{1u, &destroy_hits}) == SLC_OK);
        SLC_CHECK(comm.submit(3u, new Artifact{3u, &destroy_hits}) == SLC_OK);
        SLC_CHECK(comm.wait_all() == SLC_OK);
        SLC_CHECK(ok_hits.load(std::memory_order_acquire) == 1);
        SLC_CHECK(destroy_hits.load(std::memory_order_acquire) == 4);
        SLC_CHECK(comm.close() == SLC_OK);
        SLC_CHECK(w2_eng.close(5000) == SLC_OK);
    }

    /* 5. W2-BLK-05: on_engine_closing() immediately destroys buffered artifacts BEFORE close() */
    {
        sluice::EngineOptions c_opts;
        c_opts.compute_threads(1);
        sluice::Engine c_eng;
        SLC_CHECK(sluice::Engine::create(c_opts, c_eng) == SLC_OK);

        std::atomic<int> destroy_hits{0};
        auto destroy_art = [](void* art) noexcept {
            auto* a = static_cast<Artifact*>(art);
            a->destroy_hits->fetch_add(1, std::memory_order_acq_rel);
            delete a;
        };
        auto sink = [](uint32_t, void*, void*) noexcept -> slc_err_t { return SLC_OK; };

        sluice::OrderedCommitter comm;
        SLC_CHECK(sluice::OrderedCommitter::create(
            c_eng, 4u, 4u, sink, destroy_art, nullptr, comm) == SLC_OK);

        SLC_CHECK(comm.submit(2u, new Artifact{2u, &destroy_hits}) == SLC_OK);
        SLC_CHECK(comm.submit(3u, new Artifact{3u, &destroy_hits}) == SLC_OK);
        SLC_CHECK(destroy_hits.load(std::memory_order_acquire) == 0);

        SLC_CHECK(c_eng.request_close() == SLC_OK);
        SLC_CHECK(destroy_hits.load(std::memory_order_acquire) == 2);
        uint32_t err_ord = 99;
        slc_err_t err = SLC_OK;
        SLC_CHECK(comm.wait_all(&err_ord, &err) == SLC_ERR_ENGINE_CLOSING);
        SLC_CHECK(comm.close() == SLC_OK);
        SLC_CHECK(c_eng.close(5000) == SLC_OK);
    }

    /* 6. R2-OC-01: drain callback thread calling submit() out-of-window MUST return
     *    SLC_ERR_WOULD_DEADLOCK immediately (never self-deadlock on cv_.wait), and close cleanly. */
    {
        sluice::EngineOptions re_opts;
        re_opts.compute_threads(2);
        sluice::Engine re_eng;
        SLC_CHECK(sluice::Engine::create(re_opts, re_eng) == SLC_OK);

        struct ReentryState {
            sluice::OrderedCommitter* comm = nullptr;
            std::atomic<int>* destroy_hits = nullptr;
            std::atomic<bool> sink0_ran{false};
            std::atomic<slc_err_t> reentry_rc{SLC_OK};
            std::vector<uint32_t> observed;
        };

        std::atomic<int> destroy_hits{0};
        ReentryState st;
        st.destroy_hits = &destroy_hits;

        auto destroy_art = [](void* art) noexcept {
            auto* a = static_cast<Artifact*>(art);
            a->destroy_hits->fetch_add(1, std::memory_order_acq_rel);
            delete a;
        };
        auto sink = [](uint32_t ord, void* art, void* ctx) noexcept -> slc_err_t {
            auto* s = static_cast<ReentryState*>(ctx);
            auto* a = static_cast<Artifact*>(art);
            SLC_CHECK(a->ord == ord);
            if (ord == 0u) {
                auto* out_win = new Artifact{2u, s->destroy_hits};
                const slc_err_t rc = s->comm->submit(2u, out_win);
                s->reentry_rc.store(rc, std::memory_order_release);
                if (rc != SLC_OK) {
                    delete out_win;
                }
                s->sink0_ran.store(true, std::memory_order_release);
            }
            s->observed.push_back(ord);
            return SLC_OK;
        };

        sluice::OrderedCommitter comm;
        st.comm = &comm;
        SLC_CHECK(sluice::OrderedCommitter::create(
            re_eng, 3u, 2u, sink, destroy_art, &st, comm) == SLC_OK);

        SLC_CHECK(comm.submit(0u, new Artifact{0u, &destroy_hits}) == SLC_OK);
        while (!st.sink0_ran.load(std::memory_order_acquire)) {
            std::this_thread::yield();
        }
        SLC_CHECK(st.reentry_rc.load(std::memory_order_acquire) == SLC_ERR_WOULD_DEADLOCK);

        SLC_CHECK(comm.submit(1u, new Artifact{1u, &destroy_hits}) == SLC_OK);
        SLC_CHECK(comm.submit(2u, new Artifact{2u, &destroy_hits}) == SLC_OK);
        SLC_CHECK(comm.wait_all() == SLC_OK);
        SLC_CHECK(st.observed.size() == 3u && st.observed[0] == 0u &&
                  st.observed[1] == 1u && st.observed[2] == 2u);
        SLC_CHECK(destroy_hits.load(std::memory_order_acquire) == 3);
        SLC_CHECK(comm.close() == SLC_OK);
        SLC_CHECK(re_eng.close(5000) == SLC_OK);
    }

    SLC_CHECK(eng.close(5000) == SLC_OK);
    std::printf("  [ok] test_ordered_committer\n");
}

void test_soft_timeout_and_group_lease_and_quiesce() {
    sluice::EngineOptions opts;
    opts.compute_threads(2);
    sluice::Engine eng;
    SLC_CHECK(sluice::Engine::create(opts, eng) == SLC_OK);

    /* 1. TimerHeap fires soft_deadline_ms on blocked ByteGate/ResourceLane WITHOUT polling */
    {
        sluice::ByteGate gate;
        SLC_CHECK(sluice::ByteGate::create(eng, 100, 0, false, gate) == SLC_OK);
        slc_lease_token_t hold = 0;
        SLC_CHECK(slc_gate_acquire_sync(gate.native_handle(), nullptr, 0, SLC_LANE_FAST, 100, &hold) == SLC_OK);

        sluice::TaskGroup grp;
        SLC_CHECK(sluice::TaskGroup::create(eng, SLC_LANE_FAST, 25u, grp) == SLC_OK);

        slc_lease_token_t blocked_tok = 99;
        slc_err_t rc = slc_gate_acquire_sync(
            gate.native_handle(), grp.native_handle(), 0, SLC_LANE_FAST, 50, &blocked_tok);
        SLC_CHECK(rc == SLC_ERR_TIMEOUT);
        SLC_CHECK(blocked_tok == 0);

        SLC_CHECK(grp.seal() == SLC_OK);
        SLC_CHECK(grp.wait_sync() == SLC_OK);
        uint32_t err_ord = 99;
        slc_err_t err = SLC_OK;
        SLC_CHECK(grp.min_error(&err_ord, &err) == SLC_OK);
        SLC_CHECK(err == SLC_ERR_TIMEOUT && err_ord == 0);
        SLC_CHECK(grp.close() == SLC_OK);

        SLC_CHECK(slc_gate_release(gate.native_handle(), hold) == SLC_OK);
        SLC_CHECK(gate.close() == SLC_OK);
    }

    /* 2. slc_group_submit with release_gate_or_null + lease_to_release (normal + pruned suffix) */
    {
        sluice::ByteGate gate;
        SLC_CHECK(sluice::ByteGate::create(eng, 100, 0, false, gate) == SLC_OK);

        slc_lease_token_t l0 = 0;
        slc_lease_token_t l1 = 0;
        SLC_CHECK(slc_gate_acquire_sync(gate.native_handle(), nullptr, 0, SLC_LANE_FAST, 50, &l0) == SLC_OK);
        SLC_CHECK(slc_gate_acquire_sync(gate.native_handle(), nullptr, 1, SLC_LANE_FAST, 50, &l1) == SLC_OK);

        sluice::TaskGroup grp;
        SLC_CHECK(sluice::TaskGroup::create(eng, SLC_LANE_FAST, 0, grp) == SLC_OK);
        SLC_CHECK(grp.request_cancel(1u, SLC_ERR_CANCELLED) == SLC_OK);

        sluice::LeaseGuard lg0(gate.native_handle(), l0);
        std::atomic<int> ran0{0};
        SLC_CHECK(slc_group_submit(
            grp.native_handle(), 0u, SLC_PRIO_P1_COMPUTE,
            gate.native_handle(), l0,
            [](uint32_t, void*, void* ctx) noexcept {
                static_cast<std::atomic<int>*>(ctx)->fetch_add(1, std::memory_order_release);
            },
            &ran0, nullptr) == SLC_OK);
        (void)lg0.release();

        /* Suffix ordinal 1 rejected at submit -> ownership of l1 MUST NOT transfer */
        SLC_CHECK(slc_group_submit(
            grp.native_handle(), 1u, SLC_PRIO_P1_COMPUTE,
            gate.native_handle(), l1,
            [](uint32_t, void*, void*) noexcept {},
            nullptr, nullptr) == SLC_ERR_CANCELLED);
        SLC_CHECK(slc_gate_release(gate.native_handle(), l1) == SLC_OK);

        SLC_CHECK(grp.seal() == SLC_OK);
        SLC_CHECK(grp.wait_sync() == SLC_OK);
        SLC_CHECK(ran0.load() == 1);
        SLC_CHECK(grp.close() == SLC_OK);
        /* Gate closes cleanly iff l0 was released by GroupCore task completion */
        SLC_CHECK(gate.close() == SLC_OK);
    }

    /* 3. Phase 1 Quiesce: Engine::request_close() unblocks blocked Gate & Lane waiters */
    {
        sluice::ByteGate gate;
        SLC_CHECK(sluice::ByteGate::create(eng, 100, 0, false, gate) == SLC_OK);
        slc_lease_token_t hold = 0;
        SLC_CHECK(slc_gate_acquire_sync(gate.native_handle(), nullptr, 0, SLC_LANE_FAST, 100, &hold) == SLC_OK);

        GateOpBox gbox;
        slc_lease_token_t gtok = 0;
        slc_op_t gop = nullptr;
        SLC_CHECK(slc_gate_acquire_async(
            gate.native_handle(), nullptr, 0, SLC_LANE_FAST, 50,
            &gbox.storage, &record_gate_cb, &gbox, &gtok, &gop) == SLC_PENDING);

        SLC_CHECK(eng.request_close() == SLC_OK);
        SLC_CHECK(gbox.cb_count.load(std::memory_order_acquire) == 1);
        SLC_CHECK(gbox.ec == SLC_ERR_ENGINE_CLOSING);
        SLC_CHECK(slc_gate_release(gate.native_handle(), hold) == SLC_OK);
        SLC_CHECK(gate.close() == SLC_OK);
    }

    SLC_CHECK(eng.close(5000) == SLC_OK);
    std::printf("  [ok] test_soft_timeout_and_group_lease_and_quiesce\n");
}

void test_group_cancel_concurrent_release_linearization() {
    sluice::EngineOptions opts;
    opts.compute_threads(2);
    sluice::Engine eng;
    SLC_CHECK(sluice::Engine::create(opts, eng) == SLC_OK);

#if defined(SLUICE_ENABLE_TEST_HOOKS)
    /* 1. Deterministic Pass-1 gap barrier test: release(op1) strictly between cancelling op2 & op3 */
    {
        sluice::ByteGate gate;
        SLC_CHECK(sluice::ByteGate::create(eng, 4, 1, false, gate) == SLC_OK);
        sluice::TaskGroup grp;
        SLC_CHECK(sluice::TaskGroup::create(eng, SLC_LANE_FAST, 0, grp) == SLC_OK);

        slc_lease_token_t op1_tok = 0;
        SLC_CHECK(slc_gate_acquire_sync(
            gate.native_handle(), nullptr, 0, SLC_LANE_SLOW, 4, &op1_tok) == SLC_OK);

        GateOpBox op2, op3;
        slc_lease_token_t t2 = 0, t3 = 0;
        slc_op_t h2 = nullptr, h3 = nullptr;
        SLC_CHECK(slc_gate_acquire_async(
            gate.native_handle(), grp.native_handle(), 2u, SLC_LANE_FAST, 1,
            &op2.storage, &record_gate_cb, &op2, &t2, &h2) == SLC_PENDING);
        SLC_CHECK(slc_gate_acquire_async(
            gate.native_handle(), grp.native_handle(), 3u, SLC_LANE_FAST, 1,
            &op3.storage, &record_gate_cb, &op3, &t3, &h3) == SLC_PENDING);

        g_gap_hook.pass1_paused.store(false, std::memory_order_release);
        g_gap_hook.release_drained.store(false, std::memory_order_release);
        g_gap_hook.pass1_hits.store(0, std::memory_order_release);
        g_gap_hook.active.store(true, std::memory_order_release);

        std::thread t_cancel([&]() {
            SLC_CHECK(grp.request_cancel(2u, SLC_ERR_CANCELLED) == SLC_OK);
        });
        std::thread t_release([&]() {
            while (!g_gap_hook.pass1_paused.load(std::memory_order_acquire)) {
                std::this_thread::yield();
            }
            SLC_CHECK(slc_gate_release(gate.native_handle(), op1_tok) == SLC_OK);
        });

        t_cancel.join();
        t_release.join();
        g_gap_hook.active.store(false, std::memory_order_release);

        SLC_CHECK(op2.cb_count.load(std::memory_order_acquire) == 1);
        SLC_CHECK(op3.cb_count.load(std::memory_order_acquire) == 1);
        SLC_CHECK(op2.ec == SLC_ERR_CANCELLED && op2.lease == 0);
        SLC_CHECK(op3.ec == SLC_ERR_CANCELLED && op3.lease == 0);

        SLC_CHECK(grp.seal() == SLC_OK);
        SLC_CHECK(grp.close() == SLC_OK);
        SLC_CHECK(gate.close() == SLC_OK);
    }

    /* 1b & 1c. P2b R3 33rd-group overflow deterministic tests on ByteGate:
     * 32 prior groups G[0..31] + target group T (a ord=2, b ord=3) in same Fast FIFO.
     * Case A: grant a -> hook publishes T.cancel_watermark=2 mid-drain -> a & b MUST both be OK/OK.
     * Case B: publish T.cancel_watermark=2 before T's first read -> a & b MUST both be CANCELLED/CANCELLED. */
    for (int mode = 0; mode < 2; ++mode) {
        constexpr int kPriorGroups = 32;
        sluice::ByteGate gate;
        SLC_CHECK(sluice::ByteGate::create(eng, 34, 0, false, gate) == SLC_OK);

        std::vector<sluice::TaskGroup> priors(kPriorGroups);
        for (int i = 0; i < kPriorGroups; ++i) {
            SLC_CHECK(sluice::TaskGroup::create(eng, SLC_LANE_FAST, 0, priors[i]) == SLC_OK);
        }
        sluice::TaskGroup target;
        SLC_CHECK(sluice::TaskGroup::create(eng, SLC_LANE_FAST, 0, target) == SLC_OK);

        slc_lease_token_t hold_tok = 0;
        SLC_CHECK(slc_gate_acquire_sync(
            gate.native_handle(), nullptr, 0, SLC_LANE_SLOW, 34, &hold_tok) == SLC_OK);

        std::vector<GateOpBox> prior_boxes(kPriorGroups);
        for (int i = 0; i < kPriorGroups; ++i) {
            slc_lease_token_t t = 0;
            slc_op_t h = nullptr;
            SLC_CHECK(slc_gate_acquire_async(
                gate.native_handle(), priors[i].native_handle(), 0u, SLC_LANE_FAST, 1,
                &prior_boxes[i].storage, &record_gate_cb, &prior_boxes[i], &t, &h) == SLC_PENDING);
        }
        GateOpBox box_a, box_b;
        slc_lease_token_t ta = 0, tb = 0;
        slc_op_t ha = nullptr, hb = nullptr;
        SLC_CHECK(slc_gate_acquire_async(
            gate.native_handle(), target.native_handle(), 2u, SLC_LANE_FAST, 1,
            &box_a.storage, &record_gate_cb, &box_a, &ta, &ha) == SLC_PENDING);
        SLC_CHECK(slc_gate_acquire_async(
            gate.native_handle(), target.native_handle(), 3u, SLC_LANE_FAST, 1,
            &box_b.storage, &record_gate_cb, &box_b, &tb, &hb) == SLC_PENDING);

        g_gap_hook.watch_before_grp = (mode == 1) ? target.native_handle() : nullptr;
        g_gap_hook.watch_before_ord = 2u;
        g_gap_hook.watch_grant_grp = (mode == 0) ? target.native_handle() : nullptr;
        g_gap_hook.watch_grant_ord = 2u;
        g_gap_hook.wait_wm_grp = target.native_handle();
        g_gap_hook.wait_wm_target = 2u;
        g_gap_hook.wm_expected_count.store(0, std::memory_order_release);
        g_gap_hook.wm_seen_count.store(0, std::memory_order_release);
        g_gap_hook.trigger_cancel.store(false, std::memory_order_release);
        g_gap_hook.wm_published.store(false, std::memory_order_release);
        g_gap_hook.drain_hook_fired.store(false, std::memory_order_release);
        g_gap_hook.drain_hook_active.store(true, std::memory_order_release);

        std::thread t_cancel([&]() {
            while (!g_gap_hook.trigger_cancel.load(std::memory_order_acquire)) {
                std::this_thread::yield();
            }
            SLC_CHECK(target.request_cancel(2u, SLC_ERR_CANCELLED) == SLC_OK);
        });
        std::thread t_release([&]() {
            SLC_CHECK(slc_gate_release(gate.native_handle(), hold_tok) == SLC_OK);
        });

        t_release.join();
        t_cancel.join();
        g_gap_hook.drain_hook_active.store(false, std::memory_order_release);
        g_gap_hook.watch_before_grp = nullptr;
        g_gap_hook.watch_grant_grp = nullptr;
        g_gap_hook.wait_wm_grp = nullptr;

        for (int i = 0; i < kPriorGroups; ++i) {
            SLC_CHECK(prior_boxes[i].cb_count.load(std::memory_order_acquire) == 1);
            SLC_CHECK(prior_boxes[i].ec == SLC_OK && prior_boxes[i].lease != 0);
            SLC_CHECK(slc_gate_release(gate.native_handle(), prior_boxes[i].lease) == SLC_OK);
        }
        SLC_CHECK(box_a.cb_count.load(std::memory_order_acquire) == 1);
        SLC_CHECK(box_b.cb_count.load(std::memory_order_acquire) == 1);
        if (mode == 0) {
            SLC_CHECK(box_a.ec == SLC_OK && box_a.lease != 0);
            SLC_CHECK(box_b.ec == SLC_OK && box_b.lease != 0);
            SLC_CHECK(slc_gate_release(gate.native_handle(), box_a.lease) == SLC_OK);
            SLC_CHECK(slc_gate_release(gate.native_handle(), box_b.lease) == SLC_OK);
        } else {
            SLC_CHECK(box_a.ec == SLC_ERR_CANCELLED && box_a.lease == 0);
            SLC_CHECK(box_b.ec == SLC_ERR_CANCELLED && box_b.lease == 0);
        }

        SLC_CHECK(target.seal() == SLC_OK);
        SLC_CHECK(target.close() == SLC_OK);
        for (int i = 0; i < kPriorGroups; ++i) {
            SLC_CHECK(priors[i].seal() == SLC_OK);
            SLC_CHECK(priors[i].close() == SLC_OK);
        }
        SLC_CHECK(gate.close() == SLC_OK);
    }

    /* 1d. P2b R3 33rd-group deterministic test on ResourceLane:
     * 32 prior groups G[0..31] + target group T (a ord=2, b ord=3) + tail ungrouped op.
     * Hook fires before G[0] check, publishes G[0..31] watermark=0 + T watermark=2 (Case B),
     * verifying all 32 G[0..31] + both a and b are CANCELLED/CANCELLED (cb_count==1) while tail runs OK! */
    {
        constexpr int kPriorGroups = 32;
        sluice::ResourceLane lane;
        SLC_CHECK(sluice::ResourceLane::create(eng, 1u, 0u, nullptr, lane) == SLC_OK);

        std::vector<sluice::TaskGroup> priors(kPriorGroups);
        for (int i = 0; i < kPriorGroups; ++i) {
            SLC_CHECK(sluice::TaskGroup::create(eng, SLC_LANE_FAST, 0, priors[i]) == SLC_OK);
        }
        sluice::TaskGroup target;
        SLC_CHECK(sluice::TaskGroup::create(eng, SLC_LANE_FAST, 0, target) == SLC_OK);

        struct LaneHold {
            std::atomic<bool> entered{false};
            std::atomic<bool> release{false};
        } lhold;
        LaneOpBox hold_box, tail_box, box_a, box_b;
        slc_err_t h_rc = SLC_OK;
        slc_op_t h_op = nullptr;
        std::thread t_hold([&]() {
            SLC_CHECK(slc_lane_run_async(
                lane.native_handle(), nullptr, 0, SLC_LANE_FAST, &hold_box.storage,
                [](uint32_t, void*, void* ctx) noexcept -> slc_err_t {
                    auto* lh = static_cast<LaneHold*>(ctx);
                    lh->entered.store(true, std::memory_order_release);
                    while (!lh->release.load(std::memory_order_acquire)) {
                        std::this_thread::yield();
                    }
                    return SLC_OK;
                },
                &lhold, &record_lane_done, &hold_box, &h_rc, &h_op) == SLC_OK);
        });
        while (!lhold.entered.load(std::memory_order_acquire)) {
            std::this_thread::yield();
        }

        std::vector<LaneOpBox> prior_boxes(kPriorGroups);
        for (int i = 0; i < kPriorGroups; ++i) {
            slc_err_t rc = SLC_OK;
            slc_op_t op = nullptr;
            SLC_CHECK(slc_lane_run_async(
                lane.native_handle(), priors[i].native_handle(), 0u, SLC_LANE_FAST,
                &prior_boxes[i].storage, &record_lane_leaf, &prior_boxes[i],
                &record_lane_done, &prior_boxes[i], &rc, &op) == SLC_PENDING);
        }
        slc_err_t rca = SLC_OK, rcb = SLC_OK, rct = SLC_OK;
        slc_op_t ha = nullptr, hb = nullptr, ht = nullptr;
        SLC_CHECK(slc_lane_run_async(
            lane.native_handle(), target.native_handle(), 2u, SLC_LANE_FAST,
            &box_a.storage, &record_lane_leaf, &box_a,
            &record_lane_done, &box_a, &rca, &ha) == SLC_PENDING);
        SLC_CHECK(slc_lane_run_async(
            lane.native_handle(), target.native_handle(), 3u, SLC_LANE_FAST,
            &box_b.storage, &record_lane_leaf, &box_b,
            &record_lane_done, &box_b, &rcb, &hb) == SLC_PENDING);
        SLC_CHECK(slc_lane_run_async(
            lane.native_handle(), nullptr, 4u, SLC_LANE_FAST,
            &tail_box.storage, &record_lane_leaf, &tail_box,
            &record_lane_done, &tail_box, &rct, &ht) == SLC_PENDING);

        g_gap_hook.watch_before_grp = priors[0].native_handle();
        g_gap_hook.watch_before_ord = 0u;
        g_gap_hook.watch_grant_grp = nullptr;
        g_gap_hook.wait_wm_grp = nullptr;
        g_gap_hook.wm_expected_count.store(kPriorGroups + 1, std::memory_order_release);
        g_gap_hook.wm_seen_count.store(0, std::memory_order_release);
        g_gap_hook.trigger_cancel.store(false, std::memory_order_release);
        g_gap_hook.wm_published.store(false, std::memory_order_release);
        g_gap_hook.drain_hook_fired.store(false, std::memory_order_release);
        g_gap_hook.drain_hook_active.store(true, std::memory_order_release);

        std::vector<std::thread> cancel_threads;
        cancel_threads.reserve(static_cast<size_t>(kPriorGroups + 1));
        for (int i = 0; i < kPriorGroups; ++i) {
            cancel_threads.emplace_back([&, i]() {
                while (!g_gap_hook.trigger_cancel.load(std::memory_order_acquire)) {
                    std::this_thread::yield();
                }
                SLC_CHECK(priors[i].request_cancel(0u, SLC_ERR_CANCELLED) == SLC_OK);
            });
        }
        cancel_threads.emplace_back([&]() {
            while (!g_gap_hook.trigger_cancel.load(std::memory_order_acquire)) {
                std::this_thread::yield();
            }
            SLC_CHECK(target.request_cancel(2u, SLC_ERR_CANCELLED) == SLC_OK);
        });

        lhold.release.store(true, std::memory_order_release);
        t_hold.join();
        for (auto& ct : cancel_threads) {
            ct.join();
        }
        g_gap_hook.drain_hook_active.store(false, std::memory_order_release);
        g_gap_hook.watch_before_grp = nullptr;
        g_gap_hook.wm_expected_count.store(0, std::memory_order_release);

        for (int i = 0; i < kPriorGroups; ++i) {
            while (prior_boxes[i].cb_count.load(std::memory_order_acquire) == 0) {
                std::this_thread::yield();
            }
            SLC_CHECK(prior_boxes[i].cb_count.load(std::memory_order_acquire) == 1);
            SLC_CHECK(prior_boxes[i].op_ec == SLC_ERR_CANCELLED);
            SLC_CHECK(prior_boxes[i].leaf_count.load(std::memory_order_acquire) == 0);
        }
        while (box_a.cb_count.load(std::memory_order_acquire) == 0 ||
               box_b.cb_count.load(std::memory_order_acquire) == 0 ||
               tail_box.cb_count.load(std::memory_order_acquire) == 0) {
            std::this_thread::yield();
        }
        SLC_CHECK(box_a.cb_count.load(std::memory_order_acquire) == 1);
        SLC_CHECK(box_b.cb_count.load(std::memory_order_acquire) == 1);
        SLC_CHECK(box_a.op_ec == SLC_ERR_CANCELLED && box_b.op_ec == SLC_ERR_CANCELLED);
        SLC_CHECK(box_a.leaf_count.load(std::memory_order_acquire) == 0);
        SLC_CHECK(box_b.leaf_count.load(std::memory_order_acquire) == 0);
        SLC_CHECK(tail_box.cb_count.load(std::memory_order_acquire) == 1);
        SLC_CHECK(tail_box.op_ec == SLC_OK && tail_box.leaf_count.load(std::memory_order_acquire) == 1);

        SLC_CHECK(target.seal() == SLC_OK);
        SLC_CHECK(target.close() == SLC_OK);
        for (int i = 0; i < kPriorGroups; ++i) {
            SLC_CHECK(priors[i].seal() == SLC_OK);
            SLC_CHECK(priors[i].close() == SLC_OK);
        }
        SLC_CHECK(lane.close() == SLC_OK);
    }
#endif

    /* 2. High-pressure ByteGate stress: op1=Slow(4) held, op2=Fast(1, ord=2) & op3=Fast(1, ord=3)
     *    queued in same group; concurrent request_cancel(2) vs release(op1) MUST NEVER yield mixed OK/Cancelled */
    {
        sluice::ByteGate gate;
        SLC_CHECK(sluice::ByteGate::create(eng, 4, 1, false, gate) == SLC_OK);

        int both_ok = 0;
        int both_cancelled = 0;
        for (int iter = 0; iter < 500; ++iter) {
            sluice::TaskGroup grp;
            SLC_CHECK(sluice::TaskGroup::create(eng, SLC_LANE_FAST, 0, grp) == SLC_OK);

            slc_lease_token_t op1_tok = 0;
            SLC_CHECK(slc_gate_acquire_sync(
                gate.native_handle(), nullptr, 0, SLC_LANE_SLOW, 4, &op1_tok) == SLC_OK);

            /* Also include ord=1 (< cancel_from=2) on alternating iterations to verify continued drain */
            const bool with_prefix = (iter % 2 == 1);
            GateOpBox op_prefix, op2, op3;
            slc_lease_token_t tp = 0, t2 = 0, t3 = 0;
            slc_op_t hp = nullptr, h2 = nullptr, h3 = nullptr;
            if (with_prefix) {
                SLC_CHECK(slc_gate_acquire_async(
                    gate.native_handle(), grp.native_handle(), 1u, SLC_LANE_FAST, 1,
                    &op_prefix.storage, &record_gate_cb, &op_prefix, &tp, &hp) == SLC_PENDING);
            }
            SLC_CHECK(slc_gate_acquire_async(
                gate.native_handle(), grp.native_handle(), 2u, SLC_LANE_FAST, 1,
                &op2.storage, &record_gate_cb, &op2, &t2, &h2) == SLC_PENDING);
            SLC_CHECK(slc_gate_acquire_async(
                gate.native_handle(), grp.native_handle(), 3u, SLC_LANE_FAST, 1,
                &op3.storage, &record_gate_cb, &op3, &t3, &h3) == SLC_PENDING);

            std::atomic<int> ready{0};
            std::thread t_cancel([&]() {
                ready.fetch_add(1, std::memory_order_acq_rel);
                while (ready.load(std::memory_order_acquire) < 2) {
                    std::this_thread::yield();
                }
                SLC_CHECK(grp.request_cancel(2u, SLC_ERR_CANCELLED) == SLC_OK);
            });
            std::thread t_release([&]() {
                ready.fetch_add(1, std::memory_order_acq_rel);
                while (ready.load(std::memory_order_acquire) < 2) {
                    std::this_thread::yield();
                }
                SLC_CHECK(slc_gate_release(gate.native_handle(), op1_tok) == SLC_OK);
            });

            t_cancel.join();
            t_release.join();

            if (with_prefix) {
                while (op_prefix.cb_count.load(std::memory_order_acquire) == 0) {
                    std::this_thread::yield();
                }
                SLC_CHECK(op_prefix.cb_count.load(std::memory_order_acquire) == 1);
                SLC_CHECK(op_prefix.ec == SLC_OK && op_prefix.lease != 0);
                SLC_CHECK(slc_gate_release(gate.native_handle(), op_prefix.lease) == SLC_OK);
            }
            while (op2.cb_count.load(std::memory_order_acquire) == 0 ||
                   op3.cb_count.load(std::memory_order_acquire) == 0) {
                std::this_thread::yield();
            }
            SLC_CHECK(op2.cb_count.load(std::memory_order_acquire) == 1);
            SLC_CHECK(op3.cb_count.load(std::memory_order_acquire) == 1);

            const bool ok2 = (op2.ec == SLC_OK);
            const bool ok3 = (op3.ec == SLC_OK);
            SLC_CHECK(ok2 == ok3);
            if (ok2) {
                SLC_CHECK(op2.lease != 0 && op3.lease != 0);
                SLC_CHECK(slc_gate_release(gate.native_handle(), op2.lease) == SLC_OK);
                SLC_CHECK(slc_gate_release(gate.native_handle(), op3.lease) == SLC_OK);
                ++both_ok;
            } else {
                SLC_CHECK(op2.ec == SLC_ERR_CANCELLED && op2.lease == 0);
                SLC_CHECK(op3.ec == SLC_ERR_CANCELLED && op3.lease == 0);
                ++both_cancelled;
            }

            SLC_CHECK(grp.seal() == SLC_OK);
            SLC_CHECK(grp.close() == SLC_OK);
        }
        SLC_CHECK((both_ok + both_cancelled) == 500);
        SLC_CHECK(gate.close() == SLC_OK);
    }

    /* 3. High-pressure ResourceLane stress: concurrent request_cancel(2) vs permit release */
    {
        sluice::ResourceLane lane;
        SLC_CHECK(sluice::ResourceLane::create(eng, 1u, 0u, nullptr, lane) == SLC_OK);

        for (int iter = 0; iter < 200; ++iter) {
            sluice::TaskGroup grp;
            SLC_CHECK(sluice::TaskGroup::create(eng, SLC_LANE_FAST, 0, grp) == SLC_OK);

            struct HolderCtx {
                std::atomic<bool> entered{false};
                std::atomic<bool> release{false};
            } hctx;
            LaneOpBox hold_box;
            slc_err_t h_rc = SLC_OK;
            slc_op_t h_op = nullptr;
            std::thread t_hold([&]() {
                SLC_CHECK(slc_lane_run_async(
                    lane.native_handle(), nullptr, 0, SLC_LANE_FAST, &hold_box.storage,
                    [](uint32_t, void*, void* ctx) noexcept -> slc_err_t {
                        auto* hc = static_cast<HolderCtx*>(ctx);
                        hc->entered.store(true, std::memory_order_release);
                        while (!hc->release.load(std::memory_order_acquire)) {
                            std::this_thread::yield();
                        }
                        return SLC_OK;
                    },
                    &hctx, &record_lane_done, &hold_box, &h_rc, &h_op) == SLC_OK);
            });
            while (!hctx.entered.load(std::memory_order_acquire)) {
                std::this_thread::yield();
            }

            LaneOpBox op2, op3;
            slc_err_t rc2 = SLC_OK, rc3 = SLC_OK;
            slc_op_t p2 = nullptr, p3 = nullptr;
            SLC_CHECK(slc_lane_run_async(
                lane.native_handle(), grp.native_handle(), 2u, SLC_LANE_FAST, &op2.storage,
                &record_lane_leaf, &op2, &record_lane_done, &op2, &rc2, &p2) == SLC_PENDING);
            SLC_CHECK(slc_lane_run_async(
                lane.native_handle(), grp.native_handle(), 3u, SLC_LANE_FAST, &op3.storage,
                &record_lane_leaf, &op3, &record_lane_done, &op3, &rc3, &p3) == SLC_PENDING);

            std::atomic<int> ready{0};
            std::thread t_cancel([&]() {
                ready.fetch_add(1, std::memory_order_acq_rel);
                while (ready.load(std::memory_order_acquire) < 2) {
                    std::this_thread::yield();
                }
                SLC_CHECK(grp.request_cancel(2u, SLC_ERR_CANCELLED) == SLC_OK);
            });
            std::thread t_rel([&]() {
                ready.fetch_add(1, std::memory_order_acq_rel);
                while (ready.load(std::memory_order_acquire) < 2) {
                    std::this_thread::yield();
                }
                hctx.release.store(true, std::memory_order_release);
            });

            t_hold.join();
            t_cancel.join();
            t_rel.join();

            while (op2.cb_count.load(std::memory_order_acquire) == 0 ||
                   op3.cb_count.load(std::memory_order_acquire) == 0) {
                std::this_thread::yield();
            }
            SLC_CHECK(op2.cb_count.load(std::memory_order_acquire) == 1);
            SLC_CHECK(op3.cb_count.load(std::memory_order_acquire) == 1);
            const bool ok2 = (op2.op_ec == SLC_OK);
            const bool ok3 = (op3.op_ec == SLC_OK);
            /* capacity_k=1 grants at most one queued op per permit release, so (ok2 && !ok3) is a
             * valid serial order (release -> grant op2 -> cancel op3); however (!ok2 && ok3) is
             * impossible because cancelling op2 implies cancel_watermark_ <= 2 before op3 drains. */
            if (!ok2) {
                SLC_CHECK(!ok3);
            }
            if (ok2) {
                SLC_CHECK(op2.leaf_count.load(std::memory_order_acquire) == 1);
            } else {
                SLC_CHECK(op2.op_ec == SLC_ERR_CANCELLED);
                SLC_CHECK(op2.leaf_count.load(std::memory_order_acquire) == 0);
            }
            if (ok3) {
                SLC_CHECK(op3.leaf_count.load(std::memory_order_acquire) == 1);
            } else {
                SLC_CHECK(op3.op_ec == SLC_ERR_CANCELLED);
                SLC_CHECK(op3.leaf_count.load(std::memory_order_acquire) == 0);
            }

            SLC_CHECK(grp.seal() == SLC_OK);
            SLC_CHECK(grp.close() == SLC_OK);
        }
        SLC_CHECK(lane.close() == SLC_OK);
    }

    SLC_CHECK(eng.close(5000) == SLC_OK);
    std::printf("  [ok] test_group_cancel_concurrent_release_linearization\n");
}

void test_fast_skip_slow_saturated_does_not_block_fast_reserve() {
    sluice::EngineOptions opts;
    opts.compute_threads(5);
    sluice::Engine eng;
    SLC_CHECK(sluice::Engine::create(opts, eng) == SLC_OK);

    /* (a) ResourceLane(K=4, R=1): 3 active SLOW permits saturate K-R=3; FAST still uses R=1 */
    {
        sluice::ResourceLane lane;
        SLC_CHECK(sluice::ResourceLane::create(eng, 4, 1, nullptr, lane) == SLC_OK);

        std::atomic<bool> release_slow{false};
        std::atomic<int> slow_entered{0};
        struct SlowHoldCtx {
            std::atomic<bool>* rel;
            std::atomic<int>* ent;
        } slow_hold_ctx{&release_slow, &slow_entered};

        std::vector<std::thread> slow_holder_threads;
        slow_holder_threads.reserve(3);
        for (int i = 0; i < 3; ++i) {
            slow_holder_threads.emplace_back([&lane, &slow_hold_ctx, i]() {
                slc_err_t leaf_rc = SLC_ERR_INTERNAL;
                slc_err_t rc = slc_lane_run_sync(
                    lane.native_handle(), nullptr, static_cast<uint32_t>(i), SLC_LANE_SLOW,
                    [](uint32_t, void*, void* raw) noexcept -> slc_err_t {
                        auto* c = static_cast<SlowHoldCtx*>(raw);
                        c->ent->fetch_add(1, std::memory_order_acq_rel);
                        while (!c->rel->load(std::memory_order_acquire)) {
                            std::this_thread::yield();
                        }
                        return SLC_OK;
                    },
                    &slow_hold_ctx, &leaf_rc);
                SLC_CHECK(rc == SLC_OK && leaf_rc == SLC_OK);
            });
        }
        while (slow_entered.load(std::memory_order_acquire) < 3) {
            std::this_thread::yield();
        }

        /* 4th SLOW queues (active_permits == 3 == K - R) */
        LaneOpBox slow_queued;
        slc_err_t sq_leaf = SLC_OK;
        slc_op_t sq_op = nullptr;
        SLC_CHECK(slc_lane_run_async(
                      lane.native_handle(), nullptr, 10, SLC_LANE_SLOW,
                      &slow_queued.storage, &record_lane_leaf, &slow_queued,
                      &record_lane_done, &slow_queued, &sq_leaf, &sq_op) == SLC_PENDING);
        SLC_CHECK(slow_queued.cb_count.load(std::memory_order_acquire) == 0);

        /* Burn kMaxFastSkips (4) + run additional FAST tasks on R=1 without blocking */
        for (int i = 0; i < 8; ++i) {
            LaneOpBox fast_box;
            slc_err_t out_rc = SLC_ERR_INTERNAL;
            SLC_CHECK(slc_lane_run_sync(
                          lane.native_handle(), nullptr, static_cast<uint32_t>(20 + i),
                          SLC_LANE_FAST, &record_lane_leaf, &fast_box, &out_rc) == SLC_OK);
            SLC_CHECK(out_rc == SLC_OK);
            SLC_CHECK(fast_box.leaf_count.load(std::memory_order_acquire) == 1);
        }
        SLC_CHECK(slow_queued.cb_count.load(std::memory_order_acquire) == 0);

        /* Also verify drain_fifo_locked() path when R=1 is occupied by FAST-1, FAST-2 queues,
         * and releasing ONLY FAST-1 starts FAST-2 BEFORE any of the 3 SLOW holders exit. */
        std::atomic<bool> rel_fast_hold{false};
        std::atomic<bool> fast_hold_entered{false};
        struct FastHoldCtx {
            std::atomic<bool>* rel;
            std::atomic<bool>* ent;
        } fh_ctx{&rel_fast_hold, &fast_hold_entered};
        std::thread fast_holder_thread([&lane, &fh_ctx]() {
            slc_err_t leaf_rc = SLC_ERR_INTERNAL;
            slc_err_t rc = slc_lane_run_sync(
                lane.native_handle(), nullptr, 30, SLC_LANE_FAST,
                [](uint32_t, void*, void* raw) noexcept -> slc_err_t {
                    auto* c = static_cast<FastHoldCtx*>(raw);
                    c->ent->store(true, std::memory_order_release);
                    while (!c->rel->load(std::memory_order_acquire)) {
                        std::this_thread::yield();
                    }
                    return SLC_OK;
                },
                &fh_ctx, &leaf_rc);
            SLC_CHECK(rc == SLC_OK && leaf_rc == SLC_OK);
        });
        while (!fast_hold_entered.load(std::memory_order_acquire)) {
            std::this_thread::yield();
        }

        LaneOpBox fast_queued;
        slc_err_t fq_leaf = SLC_OK;
        slc_op_t fq_op = nullptr;
        SLC_CHECK(slc_lane_run_async(
                      lane.native_handle(), nullptr, 31, SLC_LANE_FAST,
                      &fast_queued.storage, &record_lane_leaf, &fast_queued,
                      &record_lane_done, &fast_queued, &fq_leaf, &fq_op) == SLC_PENDING);
        {
            slc_lane_stats_t ls{};
            SLC_CHECK(lane.stats(ls) == SLC_OK);
            SLC_CHECK(ls.active_permits == 4u);
            SLC_CHECK(ls.queued_fast == 1u);
            SLC_CHECK(ls.queued_slow >= 1u);
        }

        /* Release ONLY FAST-1 while all 3 SLOW holders are STILL active */
        rel_fast_hold.store(true, std::memory_order_release);
        fast_holder_thread.join();
        while (fast_queued.cb_count.load(std::memory_order_acquire) == 0) {
            std::this_thread::yield();
        }
        SLC_CHECK(fast_queued.op_ec == SLC_OK && fast_queued.leaf_count.load() == 1);
        SLC_CHECK(slow_queued.cb_count.load(std::memory_order_acquire) == 0);

        /* Release slow holders -> slow_queued completes cleanly */
        release_slow.store(true, std::memory_order_release);
        for (auto& t : slow_holder_threads) {
            t.join();
        }
        while (slow_queued.cb_count.load(std::memory_order_acquire) == 0) {
            std::this_thread::yield();
        }
        SLC_CHECK(slow_queued.op_ec == SLC_OK && slow_queued.leaf_count.load() == 1);

        /* Control: NOT slow-saturated (3 active FAST permits) -> 5th FAST IS throttled */
        std::atomic<bool> rel_ctrl_fast{false};
        std::atomic<int> ctrl_fast_entered{0};
        struct CtrlFastCtx {
            std::atomic<bool>* rel;
            std::atomic<int>* ent;
        } cfc{&rel_ctrl_fast, &ctrl_fast_entered};
        std::vector<std::thread> ctrl_fast_threads;
        ctrl_fast_threads.reserve(3);
        for (int i = 0; i < 3; ++i) {
            ctrl_fast_threads.emplace_back([&lane, &cfc, i]() {
                slc_err_t leaf_rc = SLC_ERR_INTERNAL;
                slc_err_t rc = slc_lane_run_sync(
                    lane.native_handle(), nullptr, static_cast<uint32_t>(40 + i), SLC_LANE_FAST,
                    [](uint32_t, void*, void* raw) noexcept -> slc_err_t {
                        auto* c = static_cast<CtrlFastCtx*>(raw);
                        c->ent->fetch_add(1, std::memory_order_acq_rel);
                        while (!c->rel->load(std::memory_order_acquire)) {
                            std::this_thread::yield();
                        }
                        return SLC_OK;
                    },
                    &cfc, &leaf_rc);
                SLC_CHECK(rc == SLC_OK && leaf_rc == SLC_OK);
            });
        }
        while (ctrl_fast_entered.load(std::memory_order_acquire) < 3) {
            std::this_thread::yield();
        }

        LaneOpBox ctrl_slow;
        slc_err_t cs_leaf = SLC_OK;
        slc_op_t cs_op = nullptr;
        SLC_CHECK(slc_lane_run_async(
                      lane.native_handle(), nullptr, 50, SLC_LANE_SLOW,
                      &ctrl_slow.storage, &record_lane_leaf, &ctrl_slow,
                      &record_lane_done, &ctrl_slow, &cs_leaf, &cs_op) == SLC_PENDING);

        /* Burn 4 FAST skips on R=1 while 3 FAST permits occupy K-R (active_slow_permits_ == 0) */
        for (int i = 0; i < 4; ++i) {
            LaneOpBox fb;
            slc_err_t out_rc = SLC_ERR_INTERNAL;
            SLC_CHECK(slc_lane_run_sync(
                          lane.native_handle(), nullptr, static_cast<uint32_t>(60 + i),
                          SLC_LANE_FAST, &record_lane_leaf, &fb, &out_rc) == SLC_OK);
        }

        /* 5th FAST MUST queue behind ctrl_slow because slow quota is NOT saturated by slow tasks */
        LaneOpBox ctrl_fast_blocked;
        slc_err_t cfb_leaf = SLC_OK;
        slc_op_t cfb_op = nullptr;
        SLC_CHECK(slc_lane_run_async(
                      lane.native_handle(), nullptr, 70, SLC_LANE_FAST,
                      &ctrl_fast_blocked.storage, &record_lane_leaf, &ctrl_fast_blocked,
                      &record_lane_done, &ctrl_fast_blocked, &cfb_leaf, &cfb_op) == SLC_PENDING);
        SLC_CHECK(ctrl_slow.cb_count.load(std::memory_order_acquire) == 0);
        SLC_CHECK(ctrl_fast_blocked.cb_count.load(std::memory_order_acquire) == 0);

        rel_ctrl_fast.store(true, std::memory_order_release);
        for (auto& t : ctrl_fast_threads) {
            t.join();
        }
        while (ctrl_slow.cb_count.load(std::memory_order_acquire) == 0 ||
               ctrl_fast_blocked.cb_count.load(std::memory_order_acquire) == 0) {
            std::this_thread::yield();
        }
        SLC_CHECK(ctrl_slow.op_ec == SLC_OK && ctrl_fast_blocked.op_ec == SLC_OK);
        SLC_CHECK(lane.close() == SLC_OK);
    }

    /* (b) ByteGate(1000, 200): SLOW lease saturates slow headroom -> FAST reserve stays usable;
     *     when SLOW lease releases, preserved fast_skip_count still prioritizes waiting SLOW first. */
    {
        sluice::ByteGate gate;
        SLC_CHECK(sluice::ByteGate::create(eng, 1000, 200, false, gate) == SLC_OK);

        slc_lease_token_t slow_hold = 0;
        SLC_CHECK(slc_gate_acquire_sync(
                      gate.native_handle(), nullptr, 0, SLC_LANE_SLOW, 700, &slow_hold) == SLC_OK);

        /* Slow request for 550 bytes cannot fit even if all FAST leases release (800 - 700 = 100 < 550) */
        GateOpBox slow_wait;
        slc_lease_token_t sw_tok = 0;
        slc_op_t sw_op = nullptr;
        SLC_CHECK(slc_gate_acquire_async(
                      gate.native_handle(), nullptr, 1, SLC_LANE_SLOW, 550,
                      &slow_wait.storage, &record_gate_cb, &slow_wait, &sw_tok, &sw_op) == SLC_PENDING);

        /* Burn 4 FAST skips + verify 5th FAST acquire_sync (fast-path) succeeds immediately */
        for (int i = 0; i < 5; ++i) {
            slc_lease_token_t ft = 0;
            SLC_CHECK(slc_gate_acquire_sync(
                          gate.native_handle(), nullptr, static_cast<uint32_t>(2 + i),
                          SLC_LANE_FAST, 150, &ft) == SLC_OK);
            SLC_CHECK(slc_gate_release(gate.native_handle(), ft) == SLC_OK);
        }
        SLC_CHECK(slow_wait.cb_count.load(std::memory_order_acquire) == 0);

        /* Hold 200 FAST (occupies full R=200 -> used=900); queue 300 FAST (blocked by total & R).
         * Release 700 SLOW -> used=200, 550 SLOW grants FIRST (used=750), 300 FAST stays queued! */
        slc_lease_token_t fast_hold = 0;
        SLC_CHECK(slc_gate_acquire_sync(
                      gate.native_handle(), nullptr, 10, SLC_LANE_FAST, 200, &fast_hold) == SLC_OK);
        GateOpBox fast_wait;
        slc_lease_token_t fw_tok = 0;
        slc_op_t fw_op = nullptr;
        SLC_CHECK(slc_gate_acquire_async(
                      gate.native_handle(), nullptr, 11, SLC_LANE_FAST, 300,
                      &fast_wait.storage, &record_gate_cb, &fast_wait, &fw_tok, &fw_op) == SLC_PENDING);

        SLC_CHECK(slc_gate_release(gate.native_handle(), slow_hold) == SLC_OK);
        SLC_CHECK(slow_wait.cb_count.load(std::memory_order_acquire) == 1);
        SLC_CHECK(slow_wait.ec == SLC_OK && slow_wait.lease != 0);
        SLC_CHECK(fast_wait.cb_count.load(std::memory_order_acquire) == 0);

        SLC_CHECK(slc_gate_release(gate.native_handle(), fast_hold) == SLC_OK);
        SLC_CHECK(fast_wait.cb_count.load(std::memory_order_acquire) == 1);
        SLC_CHECK(fast_wait.ec == SLC_OK && fast_wait.lease != 0);

        SLC_CHECK(slc_gate_release(gate.native_handle(), slow_wait.lease) == SLC_OK);
        SLC_CHECK(slc_gate_release(gate.native_handle(), fast_wait.lease) == SLC_OK);
        SLC_CHECK(gate.close() == SLC_OK);
    }

    /* (c) Astra P2 B1 exact counterexample: T=5, R=1, S0(2) held, S1(3) queued, MaxFastSkips reached:
     *     A(1) grants occupying R=1; B(1) queues (MUST NOT borrow slow headroom);
     *     releasing S0(2) immediately grants S1(3) strictly BEFORE B(1). */
    {
        sluice::ByteGate gate;
        SLC_CHECK(sluice::ByteGate::create(eng, 5, 1, false, gate) == SLC_OK);

        slc_lease_token_t s0 = 0;
        SLC_CHECK(slc_gate_acquire_sync(gate.native_handle(), nullptr, 0, SLC_LANE_SLOW, 2, &s0) == SLC_OK);

        std::atomic<int> cb_order{0};
        GateOpBox s1_box;
        s1_box.order_seq = &cb_order;
        slc_lease_token_t s1_tok = 0;
        slc_op_t s1_op = nullptr;
        SLC_CHECK(slc_gate_acquire_async(
                      gate.native_handle(), nullptr, 1, SLC_LANE_SLOW, 3,
                      &s1_box.storage, &record_gate_cb, &s1_box, &s1_tok, &s1_op) == SLC_PENDING);

        /* Burn 4 FAST(1) skips */
        for (int i = 0; i < 4; ++i) {
            slc_lease_token_t ft = 0;
            SLC_CHECK(slc_gate_acquire_sync(gate.native_handle(), nullptr, static_cast<uint32_t>(2 + i),
                                            SLC_LANE_FAST, 1, &ft) == SLC_OK);
            SLC_CHECK(slc_gate_release(gate.native_handle(), ft) == SLC_OK);
        }

        /* A(1) occupies full R=1 */
        slc_lease_token_t a_tok = 0;
        SLC_CHECK(slc_gate_acquire_sync(gate.native_handle(), nullptr, 10, SLC_LANE_FAST, 1, &a_tok) == SLC_OK);

        /* B(1) MUST queue (SLC_PENDING) rather than borrowing slow headroom */
        GateOpBox b_box;
        b_box.order_seq = &cb_order;
        slc_lease_token_t b_tok = 0;
        slc_op_t b_op = nullptr;
        SLC_CHECK(slc_gate_acquire_async(
                      gate.native_handle(), nullptr, 11, SLC_LANE_FAST, 1,
                      &b_box.storage, &record_gate_cb, &b_box, &b_tok, &b_op) == SLC_PENDING);
        SLC_CHECK(s1_box.cb_count.load(std::memory_order_acquire) == 0);
        SLC_CHECK(b_box.cb_count.load(std::memory_order_acquire) == 0);

        /* Release S0(2): S1(3) MUST grant strictly before B(1) */
        SLC_CHECK(slc_gate_release(gate.native_handle(), s0) == SLC_OK);
        SLC_CHECK(s1_box.cb_count.load(std::memory_order_acquire) == 1 && s1_box.ec == SLC_OK);
        SLC_CHECK(b_box.cb_count.load(std::memory_order_acquire) == 1 && b_box.ec == SLC_OK);
        SLC_CHECK(s1_box.seq_num == 0);
        SLC_CHECK(b_box.seq_num == 1);

        SLC_CHECK(slc_gate_release(gate.native_handle(), a_tok) == SLC_OK);
        SLC_CHECK(slc_gate_release(gate.native_handle(), s1_box.lease) == SLC_OK);
        SLC_CHECK(slc_gate_release(gate.native_handle(), b_box.lease) == SLC_OK);
        SLC_CHECK(gate.close() == SLC_OK);
    }

    /* (d) Astra R2 M1 exact 4-step drain_fifo_locked negative control:
     *     T=5, R=1; hold S0(2) + X(1), queue S1(3); burn 4 FAST(1) skips;
     *     A=FAST(1) fills R=1; B=FAST(1) queues (PENDING);
     *     release X(1) -> physical free=2 >= 1, but fast headroom=0 -> B MUST stay queued;
     *     release S0(2) -> S1(3) grants strictly before B(1). */
    {
        sluice::ByteGate gate;
        SLC_CHECK(sluice::ByteGate::create(eng, 5, 1, false, gate) == SLC_OK);

        slc_lease_token_t s0 = 0;
        slc_lease_token_t x_tok = 0;
        SLC_CHECK(slc_gate_acquire_sync(gate.native_handle(), nullptr, 0, SLC_LANE_SLOW, 2, &s0) == SLC_OK);
        SLC_CHECK(slc_gate_acquire_sync(gate.native_handle(), nullptr, 1, SLC_LANE_SLOW, 1, &x_tok) == SLC_OK);

        std::atomic<int> cb_order{0};
        GateOpBox s1_box;
        s1_box.order_seq = &cb_order;
        slc_lease_token_t s1_tok = 0;
        slc_op_t s1_op = nullptr;
        SLC_CHECK(slc_gate_acquire_async(
                      gate.native_handle(), nullptr, 2, SLC_LANE_SLOW, 3,
                      &s1_box.storage, &record_gate_cb, &s1_box, &s1_tok, &s1_op) == SLC_PENDING);

        for (int i = 0; i < 4; ++i) {
            slc_lease_token_t ft = 0;
            SLC_CHECK(slc_gate_acquire_sync(gate.native_handle(), nullptr, static_cast<uint32_t>(3 + i),
                                            SLC_LANE_FAST, 1, &ft) == SLC_OK);
            SLC_CHECK(slc_gate_release(gate.native_handle(), ft) == SLC_OK);
        }

        slc_lease_token_t a_tok = 0;
        SLC_CHECK(slc_gate_acquire_sync(gate.native_handle(), nullptr, 10, SLC_LANE_FAST, 1, &a_tok) == SLC_OK);

        GateOpBox b_box;
        b_box.order_seq = &cb_order;
        slc_lease_token_t b_tok = 0;
        slc_op_t b_op = nullptr;
        SLC_CHECK(slc_gate_acquire_async(
                      gate.native_handle(), nullptr, 11, SLC_LANE_FAST, 1,
                      &b_box.storage, &record_gate_cb, &b_box, &b_tok, &b_op) == SLC_PENDING);

        /* Step 3: Release X(1) only; physical free=2 >= 1, yet B must remain queued in drain_fifo_locked */
        SLC_CHECK(slc_gate_release(gate.native_handle(), x_tok) == SLC_OK);
        SLC_CHECK(b_box.cb_count.load(std::memory_order_acquire) == 0);
        SLC_CHECK(s1_box.cb_count.load(std::memory_order_acquire) == 0);
        slc_gate_stats_t gs{};
        SLC_CHECK(gate.stats(gs) == SLC_OK);
        SLC_CHECK(gs.queued_fast == 1u);
        SLC_CHECK(gs.queued_slow == 1u);

        /* Step 4: Release S0(2); S1(3) MUST grant strictly before B(1) */
        SLC_CHECK(slc_gate_release(gate.native_handle(), s0) == SLC_OK);
        SLC_CHECK(s1_box.cb_count.load(std::memory_order_acquire) == 1 && s1_box.ec == SLC_OK);
        SLC_CHECK(b_box.cb_count.load(std::memory_order_acquire) == 1 && b_box.ec == SLC_OK);
        SLC_CHECK(s1_box.seq_num == 0);
        SLC_CHECK(b_box.seq_num == 1);

        SLC_CHECK(slc_gate_release(gate.native_handle(), a_tok) == SLC_OK);
        SLC_CHECK(slc_gate_release(gate.native_handle(), s1_box.lease) == SLC_OK);
        SLC_CHECK(slc_gate_release(gate.native_handle(), b_box.lease) == SLC_OK);
        SLC_CHECK(gate.close() == SLC_OK);
    }

    SLC_CHECK(eng.close(5000) == SLC_OK);
    std::printf("  [ok] test_fast_skip_slow_saturated_does_not_block_fast_reserve\n");
}

void test_resource_lane_run_sync_no_thread_hijack() {
    sluice::EngineOptions opts;
    opts.compute_threads(2);
    sluice::Engine eng;
    SLC_CHECK(sluice::Engine::create(opts, eng) == SLC_OK);

    sluice::ResourceLane lane;
    SLC_CHECK(sluice::ResourceLane::create(eng, 1, 0, nullptr, lane) == SLC_OK);

    struct SharedState {
        std::atomic<bool> a_entered{false};
        std::atomic<bool> b_queued_ready{false};
        std::thread::id tid_a{};
        std::thread::id tid_b{};
        std::thread::id leaf_b_tid{};
    } st;

    std::thread thread_a([&]() {
        st.tid_a = std::this_thread::get_id();
        slc_err_t leaf_rc = SLC_ERR_INTERNAL;
        slc_err_t rc = slc_lane_run_sync(
            lane.native_handle(), nullptr, 0, SLC_LANE_FAST,
            [](uint32_t, void*, void* raw) noexcept -> slc_err_t {
                auto* s = static_cast<SharedState*>(raw);
                s->a_entered.store(true, std::memory_order_release);
                while (!s->b_queued_ready.load(std::memory_order_acquire)) {
                    std::this_thread::yield();
                }
                std::this_thread::sleep_for(std::chrono::milliseconds(1));
                return SLC_OK;
            },
            &st, &leaf_rc);
        SLC_CHECK(rc == SLC_OK && leaf_rc == SLC_OK);
    });

    while (!st.a_entered.load(std::memory_order_acquire)) {
        std::this_thread::yield();
    }

    std::thread thread_b([&]() {
        st.tid_b = std::this_thread::get_id();
        slc_err_t leaf_rc = SLC_ERR_INTERNAL;
        slc_err_t rc = slc_lane_run_sync(
            lane.native_handle(), nullptr, 1, SLC_LANE_FAST,
            [](uint32_t, void*, void* raw) noexcept -> slc_err_t {
                auto* s = static_cast<SharedState*>(raw);
                s->leaf_b_tid = std::this_thread::get_id();
                std::this_thread::sleep_for(std::chrono::milliseconds(200));
                return SLC_OK;
            },
            &st, &leaf_rc);
        SLC_CHECK(rc == SLC_OK && leaf_rc == SLC_OK);
    });

    /* Wait until Thread B is definitely inside run_sync queue wait, then let Thread A finish */
    for (;;) {
        slc_lane_stats_t ls{};
        SLC_CHECK(lane.stats(ls) == SLC_OK);
        if (ls.queued_fast >= 1u) {
            break;
        }
        std::this_thread::yield();
    }
    st.b_queued_ready.store(true, std::memory_order_release);

    thread_a.join();
    thread_b.join();
    SLC_CHECK(st.leaf_b_tid == st.tid_b);
    SLC_CHECK(st.leaf_b_tid != st.tid_a);

    /* Multi-hop A -> B -> C -> D run_sync chain (K=1, R=0): strict FIFO + per-thread tid ownership */
    {
        struct ChainState {
            std::atomic<bool> a_entered{false};
            std::atomic<bool> chain_queued{false};
            std::atomic<int> exec_seq{0};
            std::thread::id owner_tid[4]{};
            std::thread::id leaf_tid[4]{};
            int order[4]{-1, -1, -1, -1};
        } chain;

        std::thread ta([&]() {
            chain.owner_tid[0] = std::this_thread::get_id();
            slc_err_t lrc = SLC_OK;
            SLC_CHECK(slc_lane_run_sync(
                          lane.native_handle(), nullptr, 0, SLC_LANE_FAST,
                          [](uint32_t, void*, void* raw) noexcept -> slc_err_t {
                              auto* c = static_cast<ChainState*>(raw);
                              c->leaf_tid[0] = std::this_thread::get_id();
                              c->order[0] = c->exec_seq.fetch_add(1, std::memory_order_acq_rel);
                              c->a_entered.store(true, std::memory_order_release);
                              while (!c->chain_queued.load(std::memory_order_acquire)) {
                                  std::this_thread::yield();
                              }
                              return SLC_OK;
                          },
                          &chain, &lrc) == SLC_OK);
        });
        while (!chain.a_entered.load(std::memory_order_acquire)) {
            std::this_thread::yield();
        }

        std::vector<std::thread> chain_waiters;
        for (int idx = 1; idx <= 3; ++idx) {
            chain_waiters.emplace_back([&lane, &chain, idx]() {
                struct HopArg { ChainState* cs; int i; } harg{&chain, idx};
                chain.owner_tid[idx] = std::this_thread::get_id();
                slc_err_t lrc = SLC_OK;
                SLC_CHECK(slc_lane_run_sync(
                              lane.native_handle(), nullptr, static_cast<uint32_t>(idx), SLC_LANE_FAST,
                              [](uint32_t, void*, void* raw) noexcept -> slc_err_t {
                                  auto* h = static_cast<HopArg*>(raw);
                                  h->cs->leaf_tid[h->i] = std::this_thread::get_id();
                                  h->cs->order[h->i] = h->cs->exec_seq.fetch_add(1, std::memory_order_acq_rel);
                                  return SLC_OK;
                              },
                              &harg, &lrc) == SLC_OK);
            });
            for (;;) {
                slc_lane_stats_t ls{};
                SLC_CHECK(lane.stats(ls) == SLC_OK);
                if (ls.queued_fast >= static_cast<uint64_t>(idx)) {
                    break;
                }
                std::this_thread::yield();
            }
        }
        chain.chain_queued.store(true, std::memory_order_release);
        ta.join();
        for (auto& w : chain_waiters) {
            w.join();
        }
        for (int i = 0; i < 4; ++i) {
            SLC_CHECK(chain.leaf_tid[i] == chain.owner_tid[i]);
            SLC_CHECK(chain.order[i] == i);
        }
    }

    /* Destroy lifecycle while queued run_sync holder B is inside leaf_fn: BUSY -> OK after B returns */
    {
        sluice::ResourceLane life_lane;
        SLC_CHECK(sluice::ResourceLane::create(eng, 1, 0, nullptr, life_lane) == SLC_OK);

        std::atomic<bool> hold_ent{false};
        std::atomic<bool> hold_rel{false};
        struct HoldArg { std::atomic<bool>* e; std::atomic<bool>* r; } ha{&hold_ent, &hold_rel};
        std::thread holder([&]() {
            slc_err_t lrc = SLC_OK;
            SLC_CHECK(slc_lane_run_sync(
                          life_lane.native_handle(), nullptr, 0, SLC_LANE_FAST,
                          [](uint32_t, void*, void* raw) noexcept -> slc_err_t {
                              auto* h = static_cast<HoldArg*>(raw);
                              h->e->store(true, std::memory_order_release);
                              while (!h->r->load(std::memory_order_acquire)) {
                                  std::this_thread::yield();
                              }
                              return SLC_OK;
                          },
                          &ha, &lrc) == SLC_OK);
        });
        while (!hold_ent.load(std::memory_order_acquire)) {
            std::this_thread::yield();
        }

        std::atomic<bool> b_in_leaf{false};
        std::atomic<bool> b_release{false};
        struct BArg { std::atomic<bool>* in; std::atomic<bool>* rel; } ba{&b_in_leaf, &b_release};
        std::thread waiter_b([&]() {
            slc_err_t lrc = SLC_OK;
            SLC_CHECK(slc_lane_run_sync(
                          life_lane.native_handle(), nullptr, 1, SLC_LANE_FAST,
                          [](uint32_t, void*, void* raw) noexcept -> slc_err_t {
                              auto* b = static_cast<BArg*>(raw);
                              b->in->store(true, std::memory_order_release);
                              while (!b->rel->load(std::memory_order_acquire)) {
                                  std::this_thread::yield();
                              }
                              return SLC_OK;
                          },
                          &ba, &lrc) == SLC_OK);
        });
        for (;;) {
            slc_lane_stats_t ls{};
            SLC_CHECK(life_lane.stats(ls) == SLC_OK);
            if (ls.queued_fast >= 1u) {
                break;
            }
            std::this_thread::yield();
        }
        hold_rel.store(true, std::memory_order_release);
        holder.join();

        while (!b_in_leaf.load(std::memory_order_acquire)) {
            std::this_thread::yield();
        }
        SLC_CHECK(slc_lane_destroy(life_lane.native_handle()) == SLC_ERR_BUSY);

        b_release.store(true, std::memory_order_release);
        waiter_b.join();
        SLC_CHECK(life_lane.close() == SLC_OK);
    }

    /* Also check group-cancel during run_sync queue wait leaks 0 permits */
    {
        sluice::TaskGroup grp;
        SLC_CHECK(sluice::TaskGroup::create(eng, SLC_LANE_FAST, 0, grp) == SLC_OK);

        std::atomic<bool> h_entered{false};
        std::atomic<bool> h_release{false};
        struct HCtx {
            std::atomic<bool>* ent;
            std::atomic<bool>* rel;
        } hctx{&h_entered, &h_release};
        std::thread holder([&]() {
            slc_err_t lrc = SLC_OK;
            SLC_CHECK(slc_lane_run_sync(
                          lane.native_handle(), nullptr, 0, SLC_LANE_FAST,
                          [](uint32_t, void*, void* raw) noexcept -> slc_err_t {
                              auto* c = static_cast<HCtx*>(raw);
                              c->ent->store(true, std::memory_order_release);
                              while (!c->rel->load(std::memory_order_acquire)) {
                                  std::this_thread::yield();
                              }
                              return SLC_OK;
                          },
                          &hctx, &lrc) == SLC_OK);
        });
        while (!h_entered.load(std::memory_order_acquire)) {
            std::this_thread::yield();
        }

        std::atomic<slc_err_t> cancelled_rc{SLC_OK};
        std::thread waiter([&]() {
            slc_err_t lrc = SLC_OK;
            cancelled_rc.store(
                slc_lane_run_sync(
                    lane.native_handle(), grp.native_handle(), 5, SLC_LANE_FAST,
                    [](uint32_t, void*, void*) noexcept -> slc_err_t {
                        SLC_CHECK(false && "Cancelled run_sync leaf must not run");
                        return SLC_OK;
                    },
                    nullptr, &lrc),
                std::memory_order_release);
        });
        for (;;) {
            slc_lane_stats_t ls{};
            SLC_CHECK(lane.stats(ls) == SLC_OK);
            if (ls.queued_fast >= 1u) {
                break;
            }
            std::this_thread::yield();
        }
        SLC_CHECK(grp.request_cancel(5, SLC_ERR_CANCELLED) == SLC_OK);
        waiter.join();
        SLC_CHECK(cancelled_rc.load(std::memory_order_acquire) == SLC_ERR_CANCELLED);

        h_release.store(true, std::memory_order_release);
        holder.join();

        slc_lane_stats_t ls_after{};
        SLC_CHECK(lane.stats(ls_after) == SLC_OK);
        SLC_CHECK(ls_after.active_permits == 0u);
        SLC_CHECK(grp.seal() == SLC_OK);
        SLC_CHECK(grp.close() == SLC_OK);
    }

    SLC_CHECK(lane.close() == SLC_OK);
    SLC_CHECK(eng.close(5000) == SLC_OK);
    std::printf("  [ok] test_resource_lane_run_sync_no_thread_hijack\n");
}

void test_callback_reentrant_get_stats() {
    sluice::EngineOptions opts;
    opts.compute_threads(4);
    sluice::Engine eng;
    SLC_CHECK(sluice::Engine::create(opts, eng) == SLC_OK);

    sluice::ByteGate gate;
    SLC_CHECK(sluice::ByteGate::create(eng, 1024, 256, true, gate) == SLC_OK);

    sluice::ResourceLane lane;
    SLC_CHECK(sluice::ResourceLane::create(eng, 2, 1, nullptr, lane) == SLC_OK);

    static constexpr uint32_t kItems = 12;

    struct ReentArtifact {
        uint32_t ord = 0;
        std::atomic<uint32_t>* destroy_hits = nullptr;
    };
    struct SinkState {
        slc_engine_t eng = nullptr;
        slc_committer_t comm = nullptr;
        std::atomic<uint32_t> sink_hits{0};
        std::vector<uint32_t> committed_order;
    };

    SinkState sink_state;
    sink_state.eng = eng.native_handle();
    sink_state.committed_order.reserve(kItems);
    std::atomic<uint32_t> destroy_hits{0};

    auto destroy_art = [](void* art) noexcept {
        auto* a = static_cast<ReentArtifact*>(art);
        a->destroy_hits->fetch_add(1u, std::memory_order_acq_rel);
        delete a;
    };
    auto sink_fn = [](uint32_t ord, void* art, void* ctx) noexcept -> slc_err_t {
        auto* st = static_cast<SinkState*>(ctx);
        auto* a = static_cast<ReentArtifact*>(art);
        SLC_CHECK(a != nullptr && a->ord == ord);

        slc_committer_stats_t cs{};
        cs.struct_size = static_cast<uint32_t>(sizeof(cs));
        cs.abi_version = SLC_COMMITTER_STATS_ABI_VERSION;
        SLC_CHECK(slc_committer_get_stats(st->comm, &cs) == SLC_OK);
        SLC_CHECK(cs.abi_version == SLC_COMMITTER_STATS_ABI_VERSION);
        SLC_CHECK(cs.total_items == kItems);
        SLC_CHECK(cs.window_size == kItems);
        SLC_CHECK(cs.next_commit_ord == ord);
        SLC_CHECK(cs.done == 0u);
        SLC_CHECK(cs.failed == 0u);

        slc_engine_stats_t es{};
        es.struct_size = static_cast<uint32_t>(sizeof(es));
        es.abi_version = SLC_ABI_VERSION_1_1;
        SLC_CHECK(slc_engine_get_stats(st->eng, &es) == SLC_OK);
        SLC_CHECK(es.abi_version == SLC_ABI_VERSION_1_1);
        SLC_CHECK(es.worker_count == 4u);
        SLC_CHECK(es.active_tasks >= 1u);

        st->committed_order.push_back(ord);
        st->sink_hits.fetch_add(1u, std::memory_order_acq_rel);
        return SLC_OK;
    };

    sluice::OrderedCommitter comm;
    SLC_CHECK(sluice::OrderedCommitter::create(
        eng, kItems, kItems, sink_fn, destroy_art, &sink_state, comm) == SLC_OK);
    sink_state.comm = comm.native_handle();

    sluice::TaskGroup grp;
    SLC_CHECK(sluice::TaskGroup::create(eng, SLC_LANE_FAST, 0, grp) == SLC_OK);

    struct LeafCtx {
        slc_engine_t eng = nullptr;
        slc_lane_t lane = nullptr;
        std::atomic<uint32_t>* leaf_hits = nullptr;
    };
    struct AsyncLaneDone {
        std::atomic<bool> done{false};
        slc_err_t op_ec = SLC_ERR_INTERNAL;
        slc_err_t leaf_rc = SLC_ERR_INTERNAL;
    };

    std::atomic<uint32_t> task_hits{0};
    std::atomic<uint32_t> leaf_hits{0};

    auto leaf_fn = [](uint32_t, void*, void* raw) noexcept -> slc_err_t {
        auto* lctx = static_cast<LeafCtx*>(raw);
        slc_lane_stats_t ls{};
        ls.struct_size = static_cast<uint32_t>(sizeof(ls));
        ls.abi_version = SLC_LANE_STATS_ABI_VERSION;
        SLC_CHECK(slc_lane_get_stats(lctx->lane, &ls) == SLC_OK);
        SLC_CHECK(ls.abi_version == SLC_LANE_STATS_ABI_VERSION);
        SLC_CHECK(ls.capacity_k == 2u);
        SLC_CHECK(ls.fast_reserve_k == 1u);
        SLC_CHECK(ls.active_permits >= 1u && ls.active_permits <= 2u);

        slc_engine_stats_t es{};
        es.struct_size = static_cast<uint32_t>(sizeof(es));
        es.abi_version = SLC_ABI_VERSION_1_1;
        SLC_CHECK(slc_engine_get_stats(lctx->eng, &es) == SLC_OK);
        SLC_CHECK(es.worker_count == 4u);
        SLC_CHECK(es.active_tasks >= 1u);

        lctx->leaf_hits->fetch_add(1u, std::memory_order_acq_rel);
        return SLC_OK;
    };
    auto async_done_cb = [](void* raw, slc_err_t op_ec, slc_err_t leaf_rc) noexcept {
        auto* st = static_cast<AsyncLaneDone*>(raw);
        st->op_ec = op_ec;
        st->leaf_rc = leaf_rc;
        st->done.store(true, std::memory_order_release);
    };

    for (uint32_t ord = 0; ord < kItems; ++ord) {
        const slc_lane_class_t cls = ((ord % 3u) == 0u) ? SLC_LANE_SLOW : SLC_LANE_FAST;
        slc_err_t sub_rc = grp.submit(ord, SLC_PRIO_P1_COMPUTE, [&, ord, cls]() noexcept {
            slc_group_stats_t grs{};
            grs.struct_size = static_cast<uint32_t>(sizeof(grs));
            grs.abi_version = SLC_GROUP_STATS_ABI_VERSION;
            SLC_CHECK(slc_group_get_stats(grp.native_handle(), &grs) == SLC_OK);
            SLC_CHECK(grs.abi_version == SLC_GROUP_STATS_ABI_VERSION);
            SLC_CHECK(grs.active_tickets >= 1u);

            slc_engine_stats_t es{};
            es.struct_size = static_cast<uint32_t>(sizeof(es));
            es.abi_version = SLC_ABI_VERSION_1_1;
            SLC_CHECK(slc_engine_get_stats(eng.native_handle(), &es) == SLC_OK);
            SLC_CHECK(es.abi_version == SLC_ABI_VERSION_1_1);
            SLC_CHECK(es.worker_count == 4u);
            SLC_CHECK(es.active_tasks >= 1u);

            slc_lease_token_t tok = 0;
            SLC_CHECK(slc_gate_acquire_sync(
                gate.native_handle(), grp.native_handle(), ord, cls, 128, &tok) == SLC_OK);
            sluice::LeaseGuard lg(gate.native_handle(), tok);

            slc_gate_stats_t gs{};
            gs.struct_size = static_cast<uint32_t>(sizeof(gs));
            gs.abi_version = SLC_ABI_VERSION_1_1;
            SLC_CHECK(slc_gate_get_stats(gate.native_handle(), &gs) == SLC_OK);
            SLC_CHECK(gs.active_leases >= 1u);
            SLC_CHECK(gs.used_bytes >= 128);

            LeafCtx lctx{eng.native_handle(), lane.native_handle(), &leaf_hits};
            if ((ord % 2u) == 0u) {
                slc_err_t leaf_rc = SLC_ERR_INTERNAL;
                SLC_CHECK(slc_lane_run_sync(
                    lane.native_handle(), grp.native_handle(), ord, cls,
                    leaf_fn, &lctx, &leaf_rc) == SLC_OK);
                SLC_CHECK(leaf_rc == SLC_OK);
            } else {
                slc_op_storage_t op_storage{};
                AsyncLaneDone adone;
                slc_err_t leaf_rc_if_ok = SLC_ERR_INTERNAL;
                slc_op_t op = nullptr;
                slc_err_t lrc = slc_lane_run_async(
                    lane.native_handle(), grp.native_handle(), ord, cls,
                    &op_storage, leaf_fn, &lctx, async_done_cb, &adone,
                    &leaf_rc_if_ok, &op);
                if (lrc == SLC_PENDING) {
                    while (!adone.done.load(std::memory_order_acquire)) {
                        std::this_thread::yield();
                    }
                    SLC_CHECK(adone.op_ec == SLC_OK);
                    SLC_CHECK(adone.leaf_rc == SLC_OK);
                } else {
                    SLC_CHECK(lrc == SLC_OK);
                    SLC_CHECK(leaf_rc_if_ok == SLC_OK);
                }
            }

            lg.reset();
            task_hits.fetch_add(1u, std::memory_order_acq_rel);

            auto* art = new ReentArtifact{ord, &destroy_hits};
            SLC_CHECK(comm.submit(ord, art) == SLC_OK);
        });
        SLC_CHECK(sub_rc == SLC_OK || sub_rc == SLC_PENDING);
    }

    SLC_CHECK(grp.seal() == SLC_OK);
    SLC_CHECK(grp.wait_sync() == SLC_OK);
    SLC_CHECK(comm.wait_all() == SLC_OK);

    SLC_CHECK(task_hits.load(std::memory_order_acquire) == kItems);
    SLC_CHECK(leaf_hits.load(std::memory_order_acquire) == kItems);
    SLC_CHECK(sink_state.sink_hits.load(std::memory_order_acquire) == kItems);
    SLC_CHECK(destroy_hits.load(std::memory_order_acquire) == kItems);
    SLC_CHECK(sink_state.committed_order.size() == kItems);
    for (uint32_t i = 0; i < kItems; ++i) {
        SLC_CHECK(sink_state.committed_order[i] == i);
    }

    slc_committer_stats_t cs_end{};
    SLC_CHECK(comm.stats(cs_end) == SLC_OK);
    SLC_CHECK(cs_end.done == 1u);
    SLC_CHECK(cs_end.next_commit_ord == kItems);

    slc_group_stats_t grs_end{};
    SLC_CHECK(grp.stats(grs_end) == SLC_OK);
    SLC_CHECK(grs_end.state == SLC_GROUP_STATE_DRAINED);
    SLC_CHECK(grs_end.submitted_tasks == kItems);
    SLC_CHECK(grs_end.completed_tasks == kItems);

    SLC_CHECK(grp.close() == SLC_OK);
    SLC_CHECK(comm.close() == SLC_OK);
    SLC_CHECK(lane.close() == SLC_OK);
    SLC_CHECK(gate.close() == SLC_OK);
    SLC_CHECK(eng.close(5000) == SLC_OK);
    std::printf("  [ok] test_callback_reentrant_get_stats\n");
}

} // namespace

int main() {
    std::printf("Running test_week2_primitives...\n");
    test_byte_gate_cancel_head_rescan();
    test_byte_gate_fast_reserve_starvation_monster_and_tokens();
    test_byte_gate_concurrent_cancel_grant_race();
    test_resource_lane();
    test_ordered_committer();
    test_soft_timeout_and_group_lease_and_quiesce();
    test_group_cancel_concurrent_release_linearization();
    test_fast_skip_slow_saturated_does_not_block_fast_reserve();
    test_resource_lane_run_sync_no_thread_hijack();
    test_callback_reentrant_get_stats();
    std::printf("test_week2_primitives passed\n");
    return 0;
}
