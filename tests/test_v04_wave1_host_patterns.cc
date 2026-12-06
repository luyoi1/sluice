#include <sluice/sluice_c.h>

#include <atomic>
#include <chrono>
#include <condition_variable>
#include <cstdint>
#include <cstdio>
#include <cstdlib>
#include <cstring>
#include <mutex>
#include <thread>
#include <vector>

#define HP_CHECK(cond)                                                          \
    do {                                                                        \
        if (!(cond)) {                                                          \
            std::fprintf(stderr, "HP CHECK FAILED at %s:%d: %s\n",              \
                         __FILE__, __LINE__, #cond);                            \
            std::abort();                                                       \
        }                                                                       \
    } while (0)

namespace {

// Gate #4: "Consumer enters bounded sleep -> producer burst triggers MORE & first wake_fn fails ->
// no further external events -> consumer wakes on bounded timeout, drains to MORE==0, resets wp_,
// and subsequent post triggers wake_fn again."
struct FaultWakeCtx {
    std::mutex mu;
    std::condition_variable cv;
    bool signaled = false;
    std::atomic<bool> fail_next_wake{false};
    std::atomic<int> wake_failed_count{0};
    std::atomic<int> wake_ok_count{0};
    std::atomic<int> wake_try_lock_miss{0};
};

static void fault_wake_fn(void* raw) {
    auto* ctx = static_cast<FaultWakeCtx*>(raw);
    if (ctx->fail_next_wake.exchange(false, std::memory_order_acq_rel)) {
        ctx->wake_failed_count.fetch_add(1, std::memory_order_relaxed);
        return; // Simulated EAGAIN / failed pipe write: do NOT signal cv!
    }
    // Contract (sluice_c.h): wake_fn MUST NOT block on any lock held by the consumer.
    std::unique_lock<std::mutex> lk(ctx->mu, std::try_to_lock);
    if (!lk.owns_lock()) {
        ctx->wake_try_lock_miss.fetch_add(1, std::memory_order_relaxed);
        return;
    }
    ctx->wake_ok_count.fetch_add(1, std::memory_order_relaxed);
    ctx->signaled = true;
    ctx->cv.notify_one();
}

void test_gate4_failed_wake_recovery_and_8step_shutdown() {
    FaultWakeCtx wctx{};
    slc_cq_options_t cq_opts{};
    HP_CHECK(slc_cq_options_init(&cq_opts, sizeof(cq_opts)) == SLC_OK);
    cq_opts.wake_fn = fault_wake_fn;
    cq_opts.wake_ctx = &wctx;
    slc_cq_t cq = nullptr;
    HP_CHECK(slc_cq_create(&cq_opts, &cq) == SLC_OK);

    // Arm failed wake on next edge
    wctx.fail_next_wake.store(true, std::memory_order_release);

    std::atomic<bool> consumer_sleeping{false};
    std::atomic<int> drained_total{0};
    constexpr int kBurst = 24;

    std::thread consumer([&]() {
        // Bounded sleep while wake_fn fails
        {
            std::unique_lock<std::mutex> lk(wctx.mu);
            consumer_sleeping.store(true, std::memory_order_release);
            (void)wctx.cv.wait_for(lk, std::chrono::milliseconds(30), [&]() { return wctx.signaled; });
            wctx.signaled = false;
        }
        // Drain in small batches (size 4) to exercise SLC_CQ_FLAG_MORE until MORE==0
        slc_cq_event_t evs[4]{};
        uint32_t fl = 0u;
        bool saw_more = false;
        for (;;) {
            size_t n = slc_cq_drain(cq, evs, 4u, &fl);
            drained_total.fetch_add(static_cast<int>(n), std::memory_order_relaxed);
            if ((fl & SLC_CQ_FLAG_MORE) != 0u) {
                saw_more = true;
            }
            if ((fl & SLC_CQ_FLAG_MORE) == 0u) {
                break;
            }
        }
        HP_CHECK(saw_more);
    });

    while (!consumer_sleeping.load(std::memory_order_acquire)) {
        std::this_thread::yield();
    }
    std::this_thread::sleep_for(std::chrono::milliseconds(2));

    std::vector<slc_cq_node_t> nodes(kBurst);
    for (int i = 0; i < kBurst; ++i) {
        HP_CHECK(slc_cq_node_init(&nodes[i], sizeof(nodes[i])) == SLC_OK);
        HP_CHECK(slc_cq_post(cq, &nodes[i], nullptr, static_cast<uint64_t>(i), SLC_OK) == SLC_OK);
    }

    consumer.join();
    HP_CHECK(wctx.wake_failed_count.load() == 1);
    HP_CHECK(drained_total.load() == kBurst);

    // wp_ MUST have been reset by draining to MORE==0, so next post triggers wake_fn!
    slc_cq_node_t follow_node{};
    HP_CHECK(slc_cq_node_init(&follow_node, sizeof(follow_node)) == SLC_OK);
    HP_CHECK(slc_cq_post(cq, &follow_node, nullptr, 999u, SLC_OK) == SLC_OK);
    HP_CHECK(wctx.wake_ok_count.load() == 1);

    slc_cq_event_t ev{};
    uint32_t fl = 0u;
    HP_CHECK(slc_cq_drain(cq, &ev, 1u, &fl) == 1u);
    HP_CHECK(ev.user_tag == 999u);
    // Drain empty once to guarantee wp_ is reset before M03 wake_fn test
    while (slc_cq_drain(cq, &ev, 1u, &fl) != 0u || (fl & SLC_CQ_FLAG_MORE) != 0u) {
    }

    // R7-M03 deterministic test: consumer actively holds wctx.mu while producer triggers wake_fn.
    // Producer MUST return immediately without blocking; consumer drains after unlock/timeout.
    {
        std::atomic<bool> lock_held{false};
        std::atomic<bool> prod_returned{false};
        slc_cq_node_t lock_node{};
        HP_CHECK(slc_cq_node_init(&lock_node, sizeof(lock_node)) == SLC_OK);

        std::thread consumer_holder([&]() {
            {
                std::unique_lock<std::mutex> lk(wctx.mu);
                lock_held.store(true, std::memory_order_release);
                // Keep lock held until producer's slc_cq_post (and wake_fn) has returned!
                while (!prod_returned.load(std::memory_order_acquire)) {
                    std::this_thread::yield();
                }
                // Bounded wait recovers even though wake_fn skipped locking
                (void)wctx.cv.wait_for(lk, std::chrono::milliseconds(5), [&]() { return wctx.signaled; });
                wctx.signaled = false;
            }
            slc_cq_event_t lev[2]{};
            uint32_t lfl = 0u;
            size_t ln = slc_cq_drain(cq, lev, 2u, &lfl);
            HP_CHECK(ln == 1u && lev[0].user_tag == 777u && (lfl & SLC_CQ_FLAG_MORE) == 0u);
        });

        while (!lock_held.load(std::memory_order_acquire)) {
            std::this_thread::yield();
        }
        const int misses_before = wctx.wake_try_lock_miss.load(std::memory_order_acquire);
        HP_CHECK(slc_cq_post(cq, &lock_node, nullptr, 777u, SLC_OK) == SLC_OK);
        HP_CHECK(wctx.wake_try_lock_miss.load(std::memory_order_acquire) == misses_before + 1);
        prod_returned.store(true, std::memory_order_release);
        consumer_holder.join();
    }

    HP_CHECK(slc_cq_close(cq) == SLC_OK);
    HP_CHECK(slc_cq_destroy(cq) == SLC_OK);
    std::printf("  [PASS] Gate #4: Failed wake recovery & M03 non-blocking wake_fn\n");
}

// R7-M10: True 8-step shutdown with barrier-held in-flight terminal producer & delayed host wake handler
void test_m10_8step_shutdown_inflight_terminal_and_delayed_wake() {
    struct DelayedHostLoop {
        std::atomic<bool> wake_dispatched{false};
        std::atomic<bool> allow_wake_handler{false};
        std::atomic<int> wake_fn_calls{0};
        std::atomic<int> wake_handler_runs{0};
        std::atomic<int> events_processed{0};
        std::atomic<int> seq_counter{0};
        std::atomic<int> step_shutdown_started{0};
        std::atomic<int> step_terminal_posted{0};
        std::atomic<int> step_wake_handler_done{0};
        std::atomic<int> step_cq_closed{0};
        std::atomic<int> step_cq_destroyed{0};
    } loop{};

    auto wake_fn = [](void* raw) {
        auto* l = static_cast<DelayedHostLoop*>(raw);
        l->wake_fn_calls.fetch_add(1, std::memory_order_relaxed);
        l->wake_dispatched.store(true, std::memory_order_release);
    };

    slc_cq_options_t cq_opts{};
    HP_CHECK(slc_cq_options_init(&cq_opts, sizeof(cq_opts)) == SLC_OK);
    cq_opts.wake_fn = wake_fn;
    cq_opts.wake_ctx = &loop;
    slc_cq_t cq = nullptr;
    HP_CHECK(slc_cq_create(&cq_opts, &cq) == SLC_OK);

    // Shared host admission function (R7-M10): rejects new business once accepting_new==false
    // while allowing in-flight terminal notifications to deliver while CQ remains open.
    std::atomic<bool> accepting_new{true};
    auto host_admit_post = [&](slc_cq_node_t* node, uint64_t tag, bool is_terminal) -> slc_err_t {
        if (!is_terminal && !accepting_new.load(std::memory_order_acquire)) {
            return SLC_ERR_ENGINE_CLOSING;
        }
        return slc_cq_post(cq, node, nullptr, tag, SLC_OK);
    };

    // 1. Trigger a host wake dispatch that sits queued (delayed) until after shutdown starts
    slc_cq_node_t pre_node{};
    HP_CHECK(slc_cq_node_init(&pre_node, sizeof(pre_node)) == SLC_OK);
    HP_CHECK(host_admit_post(&pre_node, 1001u, /*is_terminal=*/false) == SLC_OK);
    HP_CHECK(loop.wake_dispatched.load(std::memory_order_acquire));

    std::atomic<bool> host_handler_parked{false};
    std::thread host_wake_handler([&]() {
        // Wait until wake was dispatched, then park until shutdown drives us to drain
        while (!loop.wake_dispatched.load(std::memory_order_acquire)) {
            std::this_thread::yield();
        }
        host_handler_parked.store(true, std::memory_order_release);
        while (!loop.allow_wake_handler.load(std::memory_order_acquire)) {
            std::this_thread::yield();
        }
        loop.wake_handler_runs.fetch_add(1, std::memory_order_relaxed);
        slc_cq_event_t evs[8]{};
        uint32_t fl = 0u;
        for (;;) {
            size_t n = slc_cq_drain(cq, evs, 8u, &fl);
            for (size_t i = 0u; i < n; ++i) {
                HP_CHECK(evs[i].user_tag == 1001u || evs[i].user_tag == 1002u);
            }
            loop.events_processed.fetch_add(static_cast<int>(n), std::memory_order_relaxed);
            if (n == 0u && (fl & SLC_CQ_FLAG_MORE) == 0u) {
                break;
            }
        }
        loop.step_wake_handler_done.store(loop.seq_counter.fetch_add(1) + 1, std::memory_order_release);
    });

    // 2. Hold 1 in-flight terminal producer (must deliver) across shutdown initiation
    std::atomic<bool> prod_ready{false};
    std::atomic<bool> allow_terminal_post{false};
    std::atomic<int> terminal_post_rc{SLC_ERR_INTERNAL};
    slc_cq_node_t term_node{};
    HP_CHECK(slc_cq_node_init(&term_node, sizeof(term_node)) == SLC_OK);

    std::thread terminal_prod([&]() {
        prod_ready.store(true, std::memory_order_release);
        while (!allow_terminal_post.load(std::memory_order_acquire)) {
            std::this_thread::yield();
        }
        slc_err_t rc = host_admit_post(&term_node, 1002u, /*is_terminal=*/true);
        terminal_post_rc.store(static_cast<int>(rc), std::memory_order_release);
        loop.step_terminal_posted.store(loop.seq_counter.fetch_add(1) + 1, std::memory_order_release);
    });

    while (!host_handler_parked.load(std::memory_order_acquire) ||
           !prod_ready.load(std::memory_order_acquire)) {
        std::this_thread::yield();
    }

    // 3. Initiate 8-step shutdown: stop accepting new business while keeping CQ & terminal notifications open
    accepting_new.store(false, std::memory_order_release);
    loop.step_shutdown_started.store(loop.seq_counter.fetch_add(1) + 1, std::memory_order_release);

    // Real new-business submission through the SAME host admission function while CQ is still open -> rejected
    slc_cq_node_t rejected_biz_node{};
    HP_CHECK(slc_cq_node_init(&rejected_biz_node, sizeof(rejected_biz_node)) == SLC_OK);
    HP_CHECK(host_admit_post(&rejected_biz_node, 1099u, /*is_terminal=*/false) == SLC_ERR_ENGINE_CLOSING);

    // 4. Drive in-flight terminal producer through the SAME host admission function -> SLC_OK
    allow_terminal_post.store(true, std::memory_order_release);
    terminal_prod.join();
    HP_CHECK(terminal_post_rc.load(std::memory_order_acquire) == SLC_OK);

    // 5. Drive delayed host wake handler to drain both pre_node and term_node
    loop.allow_wake_handler.store(true, std::memory_order_release);
    host_wake_handler.join();
    HP_CHECK(loop.wake_handler_runs.load() == 1);
    HP_CHECK(loop.events_processed.load() == 2);

    // 6. Close CQ (post-close post must fail with SLC_ERR_CLOSED)
    HP_CHECK(slc_cq_close(cq) == SLC_OK);
    loop.step_cq_closed.store(loop.seq_counter.fetch_add(1) + 1, std::memory_order_release);
    slc_cq_node_t late_node{};
    HP_CHECK(slc_cq_node_init(&late_node, sizeof(late_node)) == SLC_OK);
    HP_CHECK(slc_cq_post(cq, &late_node, nullptr, 1003u, SLC_OK) == SLC_ERR_ENGINE_CLOSING);

    // 7. Final drain to MORE==0
    slc_cq_event_t final_buf[4]{};
    uint32_t fl = 0u;
    HP_CHECK(slc_cq_drain(cq, final_buf, 4u, &fl) == 0u && (fl & SLC_CQ_FLAG_MORE) == 0u);

    // 8. Destroy CQ and verify strict ordering
    HP_CHECK(slc_cq_destroy(cq) == SLC_OK);
    loop.step_cq_destroyed.store(loop.seq_counter.fetch_add(1) + 1, std::memory_order_release);

    HP_CHECK(loop.step_shutdown_started.load() < loop.step_terminal_posted.load());
    HP_CHECK(loop.step_terminal_posted.load() < loop.step_wake_handler_done.load());
    HP_CHECK(loop.step_wake_handler_done.load() < loop.step_cq_closed.load());
    HP_CHECK(loop.step_cq_closed.load() < loop.step_cq_destroyed.load());
    std::printf("  [PASS] R7-M10: 8-step shutdown with in-flight terminal producer & delayed wake handler\n");
}

// Gate #5(1)(4): Mixed CQ dispatch, extract_permit repeatability, and M-07 deadline clamp
void test_gate5_mixed_cq_and_m07_deadline() {
    slc_engine_options_t eopts{};
    HP_CHECK(slc_engine_options_init(&eopts, sizeof(eopts)) == SLC_OK);
    eopts.compute_threads = 2u;
    slc_engine_t eng = nullptr;
    HP_CHECK(slc_engine_create(&eopts, &eng) == SLC_OK);

    slc_cq_t cq = nullptr;
    HP_CHECK(slc_cq_create(nullptr, &cq) == SLC_OK);

    slc_gate_options_t gopts{};
    HP_CHECK(slc_gate_options_init(&gopts, sizeof(gopts)) == SLC_OK);
    gopts.total_bytes = 256;
    slc_gate_t gate = nullptr;
    HP_CHECK(slc_gate_create_ex(eng, &gopts, &gate) == SLC_OK);

    slc_lane_options_t lopts{};
    HP_CHECK(slc_lane_options_init(&lopts, sizeof(lopts)) == SLC_OK);
    lopts.capacity_k = 1u;
    lopts.deadline_mode = SLC_DEADLINE_MODE_ACTIVE;
    lopts.flags = SLC_LANE_FLAG_PERMIT_TOKEN;
    slc_lane_t lane = nullptr;
    HP_CHECK(slc_lane_create_ex(eng, &lopts, &lane) == SLC_OK);

    // 1. Mix GATE + USER_NODE + LANE_PERMIT on single CQ
    slc_lease_token_t ghold = 0u;
    HP_CHECK(slc_gate_try_acquire(gate, nullptr, 0u, SLC_LANE_FAST, 256, &ghold) == SLC_OK);
    slc_lane_permit_t lhold{};
    HP_CHECK(slc_lane_try_acquire_permit(lane, nullptr, 0u, SLC_LANE_FAST, &lhold) == SLC_OK);

    slc_op_attrs_t attrs{};
    HP_CHECK(slc_op_attrs_init(&attrs, sizeof(attrs)) == SLC_OK);
    attrs.cq_or_null = cq;
    attrs.user_tag = 1u;
    slc_op_storage_t gstor{}, lstor{};
    slc_lease_token_t gdummy = 0u;
    slc_lane_permit_t ldummy{};
    slc_op_t gop = nullptr, lop = nullptr;

    HP_CHECK(slc_gate_acquire_async_ex(gate, nullptr, 1u, SLC_LANE_FAST, 256, &attrs, &gstor, nullptr, nullptr, &gdummy, &gop) == SLC_PENDING);
    attrs.user_tag = 2u;
    HP_CHECK(slc_lane_acquire_permit_async(lane, nullptr, 1u, SLC_LANE_FAST, &attrs, &lstor, nullptr, &ldummy, &lop) == SLC_PENDING);

    slc_cq_node_t unode{};
    HP_CHECK(slc_cq_node_init(&unode, sizeof(unode)) == SLC_OK);
    HP_CHECK(slc_cq_post(cq, &unode, nullptr, 3u, SLC_OK) == SLC_OK);

    HP_CHECK(slc_gate_release(gate, ghold) == SLC_OK);
    HP_CHECK(slc_lane_release_permit(lane, lhold.token) == SLC_OK);

    slc_cq_event_t evs[8]{};
    uint32_t fl = 0u;
    size_t n = slc_cq_drain(cq, evs, 8u, &fl);
    HP_CHECK(n == 3u);

    int saw_gate = 0, saw_user = 0, saw_permit = 0;
    for (size_t i = 0; i < n; ++i) {
        if (evs[i].kind == SLC_CQ_EVENT_GATE) {
            saw_gate++;
            slc_lane_permit_t bad{};
            HP_CHECK(slc_cq_event_extract_permit(&evs[i], &bad) == SLC_ERR_INVALID_ARG);
            HP_CHECK(slc_gate_release(gate, evs[i].lease) == SLC_OK);
        } else if (evs[i].kind == SLC_CQ_EVENT_USER_NODE) {
            saw_user++;
        } else if (evs[i].kind == SLC_CQ_EVENT_LANE_PERMIT) {
            saw_permit++;
            // Verify repeatable, non-consuming decode
            slc_lane_permit_t p1{}, p2{};
            const uint64_t orig_lease = evs[i].lease;
            HP_CHECK(slc_cq_event_extract_permit(&evs[i], &p1) == SLC_OK);
            HP_CHECK(evs[i].lease == orig_lease);
            HP_CHECK(slc_cq_event_extract_permit(&evs[i], &p2) == SLC_OK);
            HP_CHECK(p1.token == p2.token && p1.permit_id == p2.permit_id && p1.permit_ctx == p2.permit_ctx);
            HP_CHECK(slc_lane_release_permit(lane, p1.token) == SLC_OK);
            // Zero-cleared event rejected
            slc_cq_event_t cleared = evs[i];
            cleared.lease = 0u;
            HP_CHECK(slc_cq_event_extract_permit(&cleared, &p2) == SLC_ERR_INVALID_ARG);
        }
    }
    HP_CHECK(saw_gate == 1 && saw_user == 1 && saw_permit == 1);

    // 2. R7-M04 host deadline conversion with controllable cur_ns:
    //    (a) already expired (deadline <= cur_ns) -> immediate fast-reject (never passes 0 to queue_deadline_ms)
    //    (b) remaining (0, 1ms) -> clamped to 1u ms, queues and expires promptly
    //    (c) remaining 15ms -> queues and expires after queuing
    struct HostDeadlineCase {
        uint64_t deadline_abs_ns;
        uint64_t expected_queue_ms;
        bool expect_fast_reject;
        int finish_calls;
        slc_err_t final_ec;
        slc_op_storage_t stor;
    };
    const uint64_t fake_now_ns = UINT64_C(1000000000);
    HostDeadlineCase cases[3]{};
    cases[0] = {fake_now_ns, 0u, true, 0, SLC_OK, {}};                       // already expired
    cases[1] = {fake_now_ns + UINT64_C(250000), 1u, false, 0, SLC_OK, {}};   // < 1ms -> clamp 1ms
    cases[2] = {fake_now_ns + UINT64_C(15000000), 15u, false, 0, SLC_OK, {}}; // 15ms -> queued expiry

    slc_lane_permit_t hold2{};
    HP_CHECK(slc_lane_try_acquire_permit(lane, nullptr, 0u, SLC_LANE_FAST, &hold2) == SLC_OK);

    int pending_deadline_ops = 0;
    for (int ci = 0; ci < 3; ++ci) {
        if (cases[ci].deadline_abs_ns <= fake_now_ns) {
            HP_CHECK(cases[ci].expect_fast_reject);
            cases[ci].final_ec = SLC_ERR_DEADLINE_EXCEEDED;
            cases[ci].finish_calls += 1;
            continue;
        }
        HP_CHECK(!cases[ci].expect_fast_reject);
        const uint64_t rem_ns = cases[ci].deadline_abs_ns - fake_now_ns;
        const uint64_t ms = rem_ns / UINT64_C(1000000);
        const uint64_t clamped_ms = (ms == 0u) ? 1u : ms;
        HP_CHECK(clamped_ms == cases[ci].expected_queue_ms && clamped_ms > 0u);

        slc_op_attrs_t dattrs{};
        HP_CHECK(slc_op_attrs_init(&dattrs, sizeof(dattrs)) == SLC_OK);
        dattrs.cq_or_null = cq;
        dattrs.queue_deadline_ms = clamped_ms;
        dattrs.user_tag = static_cast<uint64_t>(ci);
        slc_op_t dop = nullptr;
        HP_CHECK(slc_lane_acquire_permit_async(
            lane, nullptr, static_cast<uint32_t>(ci + 1), SLC_LANE_FAST,
            &dattrs, &cases[ci].stor, &cases[ci], &ldummy, &dop) == SLC_PENDING);
        pending_deadline_ops += 1;
    }
    HP_CHECK(cases[0].finish_calls == 1 && cases[0].final_ec == SLC_ERR_DEADLINE_EXCEEDED);
    HP_CHECK(pending_deadline_ops == 2);

    int drained_deadlines = 0;
    auto start = std::chrono::steady_clock::now();
    while (drained_deadlines < pending_deadline_ops) {
        slc_cq_event_t dev{};
        if (slc_cq_drain(cq, &dev, 1u, &fl) == 0u) {
            HP_CHECK(std::chrono::steady_clock::now() - start < std::chrono::seconds(2));
            std::this_thread::yield();
            continue;
        }
        HP_CHECK(dev.kind == SLC_CQ_EVENT_LANE_PERMIT && dev.op_ec == SLC_ERR_DEADLINE_EXCEEDED);
        slc_lane_permit_t err_p{};
        HP_CHECK(slc_cq_event_extract_permit(&dev, &err_p) == SLC_ERR_DEADLINE_EXCEEDED);
        auto* c = static_cast<HostDeadlineCase*>(dev.user_ctx);
        HP_CHECK(c != nullptr);
        c->final_ec = dev.op_ec;
        c->finish_calls += 1;
        drained_deadlines += 1;
    }
    HP_CHECK(cases[1].finish_calls == 1 && cases[1].final_ec == SLC_ERR_DEADLINE_EXCEEDED);
    HP_CHECK(cases[2].finish_calls == 1 && cases[2].final_ec == SLC_ERR_DEADLINE_EXCEEDED);

    HP_CHECK(slc_lane_release_permit(lane, hold2.token) == SLC_OK);
    HP_CHECK(slc_cq_destroy(cq) == SLC_OK);
    HP_CHECK(slc_lane_destroy(lane) == SLC_OK);
    HP_CHECK(slc_gate_destroy(gate) == SLC_OK);
    HP_CHECK(slc_engine_destroy(eng, 5000u) == SLC_OK);
    std::printf("  [PASS] Gate #5(1)(4): Mixed CQ dispatch, extract_permit & M04 deadline cases\n");
}

} // namespace

int main() {
    test_gate4_failed_wake_recovery_and_8step_shutdown();
    test_m10_8step_shutdown_inflight_terminal_and_delayed_wake();
    test_gate5_mixed_cq_and_m07_deadline();
    std::printf("test_v04_wave1_host_patterns passed\n");
    return 0;
}
