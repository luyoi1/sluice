/*
 * Reference Example: C++20 Zero-Exception / Zero-RTTI / Zero-Heap-Alloc External Host
 * with TypedTokenResourceLane<UpstreamSlot>, Mixed CompletionQueue, M-07 Deadline Clamp,
 * EDF Priority, and 8-Step Shutdown (SLUICE_1.4).
 */
#include <sluice/cxx.hpp>

#include <atomic>
#include <chrono>
#include <condition_variable>
#include <cstdint>
#include <cstdio>
#include <cstdlib>
#include <mutex>
#include <thread>

#define EX_CHECK(cond)                                                          \
    do {                                                                        \
        if (!(cond)) {                                                          \
            std::fprintf(stderr, "EXAMPLE CHECK FAILED at %s:%d: %s\n",         \
                         __FILE__, __LINE__, #cond);                            \
            std::abort();                                                       \
        }                                                                       \
    } while (0)

namespace {

using namespace sluice::cxx;

struct UpstreamSlot {
    uint32_t id = 0u;
    uint32_t requests_served = 0u;
    explicit UpstreamSlot(uint32_t pid) noexcept : id(pid) {}
};

struct HostWaker {
    std::mutex mu;
    std::condition_variable cv;
    std::atomic<uint32_t> pending{0u};

    static void wake(void* ctx) noexcept {
        auto* self = static_cast<HostWaker*>(ctx);
        // Contract (sluice_c.h): wake_fn MUST NOT block on any lock held by the consumer.
        // Publish pending=1 BEFORE try_lock. If try_lock contends with the consumer entering
        // wait_for, wakeup may coalesce or be delayed up to the bounded wait timeout (bounded
        // polling progress; callers always re-drain CQ upon return). Production event loops
        // should use persistent non-blocking OS primitives (eventfd / self-pipe / IOCP).
        self->pending.store(1u, std::memory_order_release);
        std::unique_lock<std::mutex> lk(self->mu, std::try_to_lock);
        if (lk.owns_lock()) {
            self->cv.notify_one();
        }
    }

    void wait_bounded_ms(uint32_t ms) noexcept {
        std::unique_lock<std::mutex> lk(mu);
        if (pending.exchange(0u, std::memory_order_acq_rel) == 0u) {
            // Only clear pending when actually consuming it inside the predicate so a
            // newly published wake flag is never unconditionally clobbered on timeout.
            (void)cv.wait_for(lk, std::chrono::milliseconds(ms), [this]() noexcept {
                return pending.exchange(0u, std::memory_order_acq_rel) != 0u;
            });
        }
    }
};

inline uint64_t now_ns() noexcept {
    return static_cast<uint64_t>(
        std::chrono::duration_cast<std::chrono::nanoseconds>(
            std::chrono::steady_clock::now().time_since_epoch())
            .count());
}

// M-07 deadline clamp helper: caller MUST check deadline_abs_ns <= cur_ns first (fast-reject).
// For positive remaining duration, clamps (0, 1ms) to 1u ms (never passes 0 to queue_deadline_ms).
inline uint64_t compute_m07_positive_timeout_ms(uint64_t cur_ns, uint64_t deadline_abs_ns) noexcept {
    const uint64_t rem_ns = deadline_abs_ns - cur_ns;
    const uint64_t ms = rem_ns / UINT64_C(1000000);
    return (ms == 0u) ? 1u : ms;
}

struct UpstreamReq {
    uint32_t id = 0u;
    uint64_t deadline_abs_ns = 0u;
    bool main_ref_held = true;
    bool completed = false;
    bool served = false;
    Status final_status = Status::ok();
    OpStorage permit_storage{};
    CqNode io_done_node{};
    TypedPermitGuard<UpstreamSlot> active_permit{};

    void finish_main(int& remaining, Status st = Status::ok()) noexcept {
        if (main_ref_held) {
            main_ref_held = false;
            completed = true;
            final_status = st;
            --remaining;
        }
    }
};

inline Status admit_async_permit(
    TypedTokenResourceLane<UpstreamSlot>& lane,
    CqRef cq,
    UpstreamReq& req,
    uint64_t user_tag,
    int& remaining,
    const std::atomic<bool>* accepting_new = nullptr) noexcept {
    if (accepting_new != nullptr && !accepting_new->load(std::memory_order_acquire)) {
        req.finish_main(remaining, Status(Error::engine_closing));
        return Error::engine_closing;
    }
    OpAttrs pattrs{};
    pattrs.cq = cq;
    pattrs.user_tag = user_tag;
    if (req.deadline_abs_ns != 0u) {
        // Sample real-time admission clock separately from deadline construction (R7-M04)
        const uint64_t cur_ns = now_ns();
        if (req.deadline_abs_ns <= cur_ns) {
            // Already expired at host admission: fast-reject without ever passing 0 to queue_deadline_ms.
            req.finish_main(remaining, Status(Error::deadline_exceeded));
            return Error::deadline_exceeded;
        }
        pattrs.priority_key = req.deadline_abs_ns;
        pattrs.queue_deadline_ms = compute_m07_positive_timeout_ms(cur_ns, req.deadline_abs_ns);
    } else {
        // Unbounded queue wait (no wall-clock deadline): deterministic positive control
        pattrs.priority_key = UINT64_MAX;
        pattrs.queue_deadline_ms = 0u;
    }
    auto out = lane.acquire_permit_async(
        LaneClass::fast, pattrs, req.permit_storage, &req, req.id);
    if (!out.has_value()) {
        req.finish_main(remaining, Status(out.error()));
        return out.error();
    }
    if (out->is_granted()) {
        auto guard = out->take_permit();
        guard.get()->requests_served += 1u;
        req.served = true;
        EX_CHECK(guard.reset().has_value());
        req.finish_main(remaining, Status::ok());
    }
    return Status::ok();
}

// Shared host CQ dispatcher (R7-M04): dispatches every CQ event by kind, user_ctx, and op_status()
// with zero assumptions about arrival order or specific request indices.
inline void dispatch_cq_event(
    CqEvent& ev,
    TypedTokenResourceLane<UpstreamSlot>& lane,
    ByteGate& gate,
    int& remaining) noexcept {
    if (ev.kind() == CqEventKind::user_node) {
        auto* r = ev.user_ctx_as<UpstreamReq>();
        if (r != nullptr) {
            // Release permit back to TokenResourceLane -> wakes queued waiters
            EX_CHECK(r->active_permit.reset().has_value());
            r->finish_main(remaining, Status::ok());
        }
    } else if (ev.kind() == CqEventKind::lane_permit) {
        auto* r = ev.user_ctx_as<UpstreamReq>();
        if (r != nullptr) {
            if (!ev.op_status().has_value()) {
                // Error completion (e.g. deadline_exceeded): finish_main once, never take_permit
                EX_CHECK(ev.leaf_status().has_value());
                r->finish_main(remaining, ev.op_status());
            } else {
                // Named local guard before borrowing get() (M1 + m2)
                auto guard = ev.take_permit_unchecked(lane.ref());
                EX_CHECK(guard.valid());
                guard.get()->requests_served += 1u;
                r->served = true;
                EX_CHECK(guard.reset().has_value());
                r->finish_main(remaining, Status::ok());
            }
        }
    } else if (ev.kind() == CqEventKind::gate) {
        if (ev.has_lease()) {
            auto lease = ev.take_lease(gate.ref());
            (void)lease.reset();
        }
    }
}

// Shared host CQ node submission gate (R7-M10): rejects new business once accepting_new==false
// while allowing in-flight terminal notifications to post while CQ remains open.
inline Status host_post_cq_node(
    CompletionQueue& cq,
    CqNode& node,
    void* user_ctx,
    uint64_t user_tag,
    bool is_terminal,
    const std::atomic<bool>& accepting_new) noexcept {
    if (!is_terminal && !accepting_new.load(std::memory_order_acquire)) {
        return Error::engine_closing;
    }
    return cq.post(node, user_ctx, user_tag, Status::ok());
}

} // namespace

int main() {
    HostWaker waker{};

    EngineConfig ecfg{};
    ecfg.compute_threads = 2u;
    auto eng_r = Engine::create(ecfg);
    EX_CHECK(eng_r.has_value());
    Engine eng = std::move(*eng_r);

    CqConfig cq_cfg{};
    cq_cfg.wake_fn = &HostWaker::wake;
    cq_cfg.wake_ctx = &waker;
    auto cq_r = CompletionQueue::create(cq_cfg);
    EX_CHECK(cq_r.has_value());
    CompletionQueue cq = std::move(*cq_r);

    // ByteGate mixed on the same CQ to demonstrate multi-kind dispatch
    GateConfig gcfg{};
    gcfg.total_bytes = 1024;
    gcfg.fast_reserve_bytes = 256;
    gcfg.prealloc_lease_slots = 8u;
    auto gate_r = ByteGate::create_ex(eng, gcfg);
    EX_CHECK(gate_r.has_value());
    ByteGate gate = std::move(*gate_r);

    // Dedicated TypedTokenResourceLane<UpstreamSlot>: LaneConfig has NO permit_token_mode field
    auto lane_ops = LaneOps::for_permit_with_id<UpstreamSlot>();
    LaneConfig lcfg{};
    lcfg.capacity_k = 2u;
    lcfg.fast_reserve_k = 1u;
    lcfg.deadline_mode = DeadlineMode::active;
    lcfg.enable_latency_hist = true;
    auto lane_r = TypedTokenResourceLane<UpstreamSlot>::create_ex(eng, lcfg, lane_ops);
    EX_CHECK(lane_r.has_value());
    TypedTokenResourceLane<UpstreamSlot> lane = std::move(*lane_r);

    // Controlled pure-function check for M-07 (0, 1ms) clamp (fixed timestamps used ONLY here)
    const uint64_t fixed_t0 = UINT64_C(1000000000);
    EX_CHECK(compute_m07_positive_timeout_ms(fixed_t0, fixed_t0 + 250000u) == 1u);

    UpstreamReq reqs[6];
    int remaining = 6;
    std::atomic<int> in_flight_io_count{0};

    // Req 0 & 1 occupy both slots via try_acquire_permit
    for (uint32_t i = 0u; i < 2u; ++i) {
        reqs[i].id = i;
        reqs[i].deadline_abs_ns = now_ns() + UINT64_C(5000000000);
        auto p = lane.try_acquire_permit(LaneClass::fast, i);
        EX_CHECK(p.has_value());
        reqs[i].active_permit = std::move(*p);
        reqs[i].active_permit.get()->requests_served += 1u;
        reqs[i].served = true;
    }

    // Req 3: already expired at real-time host admission -> fast-reject DEADLINE_EXCEEDED without queuing
    reqs[3].id = 3u;
    reqs[3].deadline_abs_ns = now_ns();
    EX_CHECK(admit_async_permit(lane, cq.ref(), reqs[3], 0x1003u, remaining).error() ==
             Error::deadline_exceeded);
    EX_CHECK(reqs[3].completed && !reqs[3].served && reqs[3].final_status.error() == Error::deadline_exceeded);

    // Req 4: absolute deadline constructed separately from admission now_ns(); allows either local fast-reject
    // (if already expired by admission point) or (0, 1ms) clamp -> queued ACTIVE deadline expiration (R7-M04)
    reqs[4].id = 4u;
    reqs[4].deadline_abs_ns = now_ns() + 250000u;
    {
        Status r4_st = admit_async_permit(lane, cq.ref(), reqs[4], 0x1004u, remaining);
        EX_CHECK(r4_st.has_value() || r4_st.error() == Error::deadline_exceeded);
    }

    // Req 2: queues via CQ-only acquire_permit_async with 2s real-time EDF deadline (outcome checked dynamically)
    reqs[2].id = 2u;
    reqs[2].deadline_abs_ns = now_ns() + UINT64_C(2000000000);
    {
        Status r2_st = admit_async_permit(lane, cq.ref(), reqs[2], 0x1002u, remaining);
        EX_CHECK(r2_st.has_value() || r2_st.error() == Error::deadline_exceeded);
    }

    // Req 5: deterministic positive-control queued waiter (queue_deadline_ms = 0, no wall-clock race)
    reqs[5].id = 5u;
    reqs[5].deadline_abs_ns = 0u;
    EX_CHECK(admit_async_permit(lane, cq.ref(), reqs[5], 0x1005u, remaining).has_value());

    // Drain until req[4] completes (already complete if locally fast-rejected, else expires via 1ms ACTIVE timer)
    // P2-R2-M07 / P2-R3-M08: both drain loops share a single 15s monotonic deadline, checked inside inner drain too.
    CqEvent ev_buf[16];
    const auto overall_deadline = std::chrono::steady_clock::now() + std::chrono::seconds(15);
    while (!reqs[4].completed) {
        for (;;) {
            auto res = cq.drain(Span<CqEvent>(ev_buf, 16u));
            for (std::size_t i = 0u; i < res.size(); ++i) {
                dispatch_cq_event(res.events[i], lane, gate, remaining);
            }
            if (!res.has_more()) {
                break;
            }
            if (std::chrono::steady_clock::now() >= overall_deadline) {
                std::fprintf(stderr, "EXAMPLE TIMEOUT in inner drain waiting for req[4] (remaining=%d)\n", remaining);
                std::abort();
            }
        }
        if (!reqs[4].completed) {
            if (std::chrono::steady_clock::now() >= overall_deadline) {
                std::fprintf(stderr, "EXAMPLE TIMEOUT waiting for req[4] completion (remaining=%d)\n", remaining);
                std::abort();
            }
            waker.wait_bounded_ms(5u);
        }
    }
    EX_CHECK(!reqs[4].served && reqs[4].final_status.error() == Error::deadline_exceeded);

    // Simulate async I/O completion for req[0] and req[1] via CQ user nodes on a background thread
    in_flight_io_count.store(2, std::memory_order_relaxed);
    std::thread io_thread([&]() noexcept {
        std::this_thread::sleep_for(std::chrono::milliseconds(5));
        EX_CHECK(cq.post(reqs[0].io_done_node, &reqs[0], 0u, Status::ok()).has_value());
        EX_CHECK(cq.post(reqs[1].io_done_node, &reqs[1], 1u, Status::ok()).has_value());
        in_flight_io_count.store(0, std::memory_order_release);
    });

    // Single-consumer CQ loop handling USER_NODE + LANE_PERMIT + GATE via the same shared dispatcher
    while (remaining > 0 || in_flight_io_count.load(std::memory_order_acquire) > 0) {
        for (;;) {
            auto res = cq.drain(Span<CqEvent>(ev_buf, 16u));
            for (std::size_t i = 0u; i < res.size(); ++i) {
                dispatch_cq_event(res.events[i], lane, gate, remaining);
            }
            if (!res.has_more()) {
                break;
            }
            if (std::chrono::steady_clock::now() >= overall_deadline) {
                std::fprintf(stderr,
                             "EXAMPLE TIMEOUT in inner main CQ drain loop (remaining=%d, in_flight_io=%d)\n",
                             remaining, in_flight_io_count.load(std::memory_order_acquire));
                std::abort();
            }
        }
        if (remaining > 0 || in_flight_io_count.load(std::memory_order_acquire) > 0) {
            if (std::chrono::steady_clock::now() >= overall_deadline) {
                std::fprintf(stderr,
                             "EXAMPLE TIMEOUT in main CQ drain loop (remaining=%d, in_flight_io=%d)\n",
                             remaining, in_flight_io_count.load(std::memory_order_acquire));
                std::abort();
            }
            waker.wait_bounded_ms(10u);
        }
    }
    io_thread.join();

    // Verify per-request outcomes without racing wall-clock on req[2]:
    // req[0], req[1], and no-timeout positive control req[5] MUST be served;
    // req[2] is checked dynamically (either served or cleanly deadline_exceeded with 0 leak).
    EX_CHECK(reqs[0].served && reqs[1].served && reqs[5].completed && reqs[5].served && reqs[5].final_status.has_value());
    EX_CHECK(reqs[2].completed &&
             ((reqs[2].served && reqs[2].final_status.has_value()) ||
              (!reqs[2].served && reqs[2].final_status.error() == Error::deadline_exceeded)));
    EX_CHECK(!reqs[3].served && reqs[3].final_status.error() == Error::deadline_exceeded);
    EX_CHECK(!reqs[4].served && reqs[4].final_status.error() == Error::deadline_exceeded);
    uint64_t expected_runs = 0u;
    for (int i = 0; i < 6; ++i) {
        if (reqs[i].served) {
            expected_runs += 1u;
        }
    }
    auto st = lane.stats();
    EX_CHECK(st.has_value() && st->active_permits == 0u && st->total_runs == expected_runs);

    // 8-step shutdown with an in-flight terminal producer held across shutdown initiation (R7-M10)
    std::atomic<bool> accepting_new{true};
    std::atomic<bool> terminal_ready{false};
    std::atomic<bool> release_terminal{false};
    CqNode terminal_node{};
    CqNode new_biz_node{};
    std::thread terminal_prod([&]() noexcept {
        terminal_ready.store(true, std::memory_order_release);
        while (!release_terminal.load(std::memory_order_acquire)) {
            std::this_thread::yield();
        }
        // Terminal notification posted BEFORE cq.close() via the same host gate while new business is rejected
        EX_CHECK(host_post_cq_node(cq, terminal_node, nullptr, 0x9999u, /*is_terminal=*/true, accepting_new)
                     .has_value());
    });
    while (!terminal_ready.load(std::memory_order_acquire)) {
        std::this_thread::yield();
    }
    // Step 1: stop accepting new business while keeping terminal notifications open
    accepting_new.store(false, std::memory_order_release);
    // Real new-business rejection through the SAME host admission functions while CQ is still open
    {
        UpstreamReq rejected_req{};
        rejected_req.id = 99u;
        int rej_rem = 1;
        rejected_req.deadline_abs_ns = now_ns() + UINT64_C(1000000000);
        Status admit_st = admit_async_permit(
            lane, cq.ref(), rejected_req, 0x8887u, rej_rem, &accepting_new);
        EX_CHECK(!admit_st.has_value() && admit_st.error() == Error::engine_closing);
        EX_CHECK(rej_rem == 0 && rejected_req.completed && !rejected_req.served);

        Status post_st = host_post_cq_node(
            cq, new_biz_node, nullptr, 0x8888u, /*is_terminal=*/false, accepting_new);
        EX_CHECK(!post_st.has_value() && post_st.error() == Error::engine_closing);
    }
    // Step 2: release in-flight terminal producer and drain its completion
    release_terminal.store(true, std::memory_order_release);
    terminal_prod.join();
    bool saw_terminal = false;
    bool saw_rejected_new_biz = false;
    for (;;) {
        auto res = cq.drain(Span<CqEvent>(ev_buf, 16u));
        for (std::size_t i = 0u; i < res.size(); ++i) {
            if (res.events[i].kind() == CqEventKind::user_node && res.events[i].user_tag() == 0x9999u) {
                saw_terminal = true;
            }
            if (res.events[i].user_tag() == 0x8888u || res.events[i].user_tag() == 0x8887u) {
                saw_rejected_new_biz = true;
            }
        }
        if (res.size() == 0u && !res.has_more()) {
            break;
        }
    }
    EX_CHECK(saw_terminal && !saw_rejected_new_biz);

    // Steps 3-8: request_close engine -> cq.close -> final drain (step 6) -> destroy CQ -> lane -> gate -> engine
    EX_CHECK(eng.request_close().has_value());
    EX_CHECK(cq.close().has_value());
    {
        auto final_res = cq.drain(Span<CqEvent>(ev_buf, 16u));
        EX_CHECK(final_res.size() == 0u && !final_res.has_more());
    }
    EX_CHECK(cq.destroy().has_value());
    EX_CHECK(lane.close().has_value());
    EX_CHECK(gate.close().has_value());
    EX_CHECK(eng.close(5000u).has_value());

    std::printf("example_cxx_host_token_lane_pool passed (total_runs=%llu)\n",
                static_cast<unsigned long long>(st->total_runs));
    return 0;
}
