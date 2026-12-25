/*
 * Sluice v1.1.0 AI/LLM Streaming Backpressure & Ordered-Commit Gateway Demo
 *
 * End-to-end single-file showcase combining:
 *   1. Admission & Closed-Loop Control (Sluice::control):
 *        GcraRateLimiter + AdaptiveLaneController<AimdPolicy> on mixed
 *        short-chat (Fast: 2 KiB prompt, ~100 us) & long-context (Slow: 512 KiB prompt, ~3 ms).
 *   2. Hard Memory Quota & Fast/Slow Isolation (Sluice::cxx Core):
 *        ByteGate (fast_reserve_bytes + two-phase Lease::shrink) &
 *        TokenResourceLane (Token Mode + fast_reserve_k) preventing Slow starvation of Fast.
 *   3. Zero-Copy Shared-Memory Worker Bridge (Sluice::ipc):
 *        ShmRegion::create_anonymous + bidirectional ShmRing bridging Gateway <-> simulated
 *        LLM inference worker emitting out-of-order token chunks.
 *   4. Strict-Order Streaming Egress & Cascading Disconnect Cancel (SLUICE_1.9):
 *        OrderedCommitter (complete_batch + watch_window_ex) guaranteeing strict 0..N-1
 *        token delivery + TaskGroup::request_cancel() releasing ByteGate & ResourceLane
 *        resources immediately on client disconnect.
 *   5. Observability (Sluice::telemetry):
 *        Prometheus text v0.0.4 scrape + Perfetto .pftrace trace generation.
 *
 * Usage:
 *   example_ai_streaming_gateway [--pftrace <path>]
 */

#include <sluice/control.hpp>
#include <sluice/cxx.hpp>
#include <sluice/ipc.hpp>
#include <sluice/telemetry.hpp>

#include <algorithm>
#include <atomic>
#include <chrono>
#include <condition_variable>
#include <cstddef>
#include <cstdint>
#include <cstdio>
#include <cstdlib>
#include <cstring>
#include <mutex>
#include <string>
#include <thread>
#include <utility>
#include <vector>

namespace {

using namespace sluice;
using namespace sluice::cxx;
using namespace sluice::ipc;

constexpr uint32_t kTotalReqs = 48u;
constexpr uint32_t kSlowEveryN = 6u;       // 8 Slow + 40 Fast = 48 total
constexpr uint32_t kFastPromptBytes = 2048u;
constexpr uint32_t kSlowPromptBytes = 512u * 1024u;
constexpr uint32_t kFastKvBytes = 512u;
constexpr uint32_t kSlowKvBytes = 4096u;
constexpr uint32_t kCommitterWindow = 16u;

constexpr int64_t kGateTotalBytes = 2LL * 1024LL * 1024LL;
constexpr int64_t kGateFastReserve = 512LL * 1024LL;
constexpr uint32_t kLaneCapacity = 6u;
constexpr uint32_t kLaneFastReserve = 2u;

constexpr uint32_t kReqFlagSlow = 1u << 1;

void check(bool ok, const char* msg) noexcept {
    if (!ok) {
        std::fprintf(stderr, "ai_streaming_gateway_demo FAILED: %s\n", msg);
        std::fflush(stderr);
        std::abort();
    }
}

uint64_t splitmix64(uint64_t x) noexcept {
    x += 0x9E3779B97F4A7C15ULL;
    x = (x ^ (x >> 30)) * 0xBF58476D1CE4E5B9ULL;
    x = (x ^ (x >> 27)) * 0x94D049BB133111EBULL;
    return x ^ (x >> 31);
}

struct CqWaiter {
    std::mutex mu;
    std::condition_variable cv;
    bool signaled = false;

    static void on_wake(void* ctx) noexcept {
        auto* self = static_cast<CqWaiter*>(ctx);
        {
            std::lock_guard<std::mutex> lk(self->mu);
            self->signaled = true;
        }
        self->cv.notify_one();
    }

    void wait_ms(uint32_t ms) noexcept {
        std::unique_lock<std::mutex> lk(mu);
        (void)cv.wait_for(lk, std::chrono::milliseconds(ms), [this]() noexcept { return signaled; });
        signaled = false;
    }
};

struct ReqSlot {
    uint64_t ordinal = 0u;
    bool is_slow = false;
    uint64_t submit_ns = 0u;
    uint64_t worker_done_ns = 0u;
    uint64_t token_hash = 0u;
    Lease byte_lease{};
    PermitGuard lane_permit{};
};

static ReqSlot g_slots[kTotalReqs];
static std::atomic<uint64_t> g_next_commit_ord{0u};
static std::atomic<uint32_t> g_committed{0u};
static std::atomic<uint32_t> g_destroyed{0u};

slc_err_t on_token_commit(uint64_t ord, void* artifact, void* /*ctx*/) noexcept {
    auto* slot = static_cast<ReqSlot*>(artifact);
    if (slot == nullptr || slot->ordinal != ord) {
        return SLC_ERR_INTERNAL;
    }
    const uint64_t expect = g_next_commit_ord.fetch_add(1u, std::memory_order_acq_rel);
    if (expect != ord) {
        return SLC_ERR_INTERNAL;
    }
    const uint64_t expect_hash = splitmix64(ord ^ (slot->is_slow ? 0x510000ULL : 0xFA5700ULL));
    if (slot->token_hash != expect_hash) {
        return SLC_ERR_INTERNAL;
    }
    if (slot->byte_lease.valid()) {
        const Status st = slot->byte_lease.reset();
        if (!st) {
            return to_raw(st.error());
        }
    }
    if (slot->lane_permit.valid()) {
        const Status st = slot->lane_permit.reset();
        if (!st) {
            return to_raw(st.error());
        }
    }
    g_committed.fetch_add(1u, std::memory_order_release);
    return SLC_OK;
}

void on_token_destroy(void* artifact) noexcept {
    auto* slot = static_cast<ReqSlot*>(artifact);
    if (slot != nullptr) {
        if (slot->byte_lease.valid()) {
            (void)slot->byte_lease.reset();
        }
        if (slot->lane_permit.valid()) {
            (void)slot->lane_permit.reset();
        }
        g_destroyed.fetch_add(1u, std::memory_order_release);
    }
}

struct WorkerResp {
    uint64_t token_hash = 0u;
    uint64_t worker_done_ns = 0u;
};

struct DisconnectCancelCtx {
    Lease lease{};
    PermitGuard permit{};
    std::atomic<bool>* disconnect_flag = nullptr;
    std::atomic<uint32_t>* completed_or_cancelled = nullptr;
};

void cancel_task_work(uint32_t /*slot_id*/, void* /*slot_ws*/, void* raw_ctx) noexcept {
    auto* ctx = static_cast<DisconnectCancelCtx*>(raw_ctx);
    // Simulate chunked slow generation polling disconnect cancel flag for immediate abort
    for (int step = 0; step < 40; ++step) {
        if (ctx->disconnect_flag != nullptr &&
            ctx->disconnect_flag->load(std::memory_order_acquire)) {
            break;
        }
        std::this_thread::sleep_for(std::chrono::microseconds(250));
    }
    if (ctx->lease.valid()) {
        (void)ctx->lease.reset();
    }
    if (ctx->permit.valid()) {
        (void)ctx->permit.reset();
    }
    if (ctx->completed_or_cancelled != nullptr) {
        ctx->completed_or_cancelled->fetch_add(1u, std::memory_order_release);
    }
}

void cancel_task_destroy(void* raw_ctx) noexcept {
    auto* ctx = static_cast<DisconnectCancelCtx*>(raw_ctx);
    if (ctx != nullptr) {
        if (ctx->lease.valid()) {
            (void)ctx->lease.reset();
        }
        if (ctx->permit.valid()) {
            (void)ctx->permit.reset();
        }
    }
}

double percentile_us(std::vector<uint64_t>& samples_ns, double pct) noexcept {
    if (samples_ns.empty()) {
        return 0.0;
    }
    std::sort(samples_ns.begin(), samples_ns.end());
    std::size_t idx = static_cast<std::size_t>(
        (pct / 100.0) * static_cast<double>(samples_ns.size() - 1u));
    if (idx >= samples_ns.size()) {
        idx = samples_ns.size() - 1u;
    }
    return static_cast<double>(samples_ns[idx]) / 1000.0;
}

} // namespace

int main(int argc, char** argv) {
    const char* pftrace_path = nullptr;
    for (int i = 1; i < argc; ++i) {
        if (std::strcmp(argv[i], "--pftrace") == 0 && i + 1 < argc) {
            pftrace_path = argv[++i];
        } else {
            std::fprintf(stderr, "Usage: %s [--pftrace <path>]\n", argv[0]);
            return 1;
        }
    }

    const uint64_t t_wall_start = slc_monotonic_now_ns();
    g_next_commit_ord.store(0u, std::memory_order_relaxed);
    g_committed.store(0u, std::memory_order_relaxed);
    g_destroyed.store(0u, std::memory_order_relaxed);

    // 1. Core Engine + ByteGate + TokenResourceLane (with latency histograms + TraceRing)
    EngineConfig eng_cfg{};
    eng_cfg.compute_threads = 2u;
    eng_cfg.trace_ring_capacity = 4096u;
    eng_cfg.trace_init_mask = TraceMask::all;
    eng_cfg.enable_latency_hist = true;
    auto eng_exp = Engine::create(eng_cfg);
    check(eng_exp.has_value(), "Engine::create");
    Engine eng = std::move(*eng_exp);

    GateConfig gate_cfg{};
    gate_cfg.total_bytes = kGateTotalBytes;
    gate_cfg.fast_reserve_bytes = kGateFastReserve;
    gate_cfg.enable_latency_hist = true;
    auto gate_exp = ByteGate::create_ex(eng, gate_cfg);
    check(gate_exp.has_value(), "ByteGate::create_ex");
    ByteGate gate = std::move(*gate_exp);

    LaneConfig lane_cfg{};
    lane_cfg.capacity_k = kLaneCapacity;
    lane_cfg.fast_reserve_k = kLaneFastReserve;
    lane_cfg.enable_latency_hist = true;
    auto lane_exp = TokenResourceLane::create_ex(eng, lane_cfg);
    check(lane_exp.has_value(), "TokenResourceLane::create_ex");
    TokenResourceLane lane = std::move(*lane_exp);

    // 2. Sluice::control: GCRA admission limiter + AdaptiveLaneController<AimdPolicy>
    control::GcraConfig gcra_cfg{};
    gcra_cfg.rate_units = 100000u;
    gcra_cfg.period_ns = 1000000000ULL;
    gcra_cfg.burst_units = 64u;
    auto gcra_exp = control::GcraRateLimiter::create(gcra_cfg);
    check(gcra_exp.has_value(), "GcraRateLimiter::create");
    control::GcraRateLimiter limiter = std::move(*gcra_exp);

    control::AimdConfig aimd_cfg{};
    aimd_cfg.target_latency_us = 2500.0;
    aimd_cfg.min_utilization = 0.0;
    aimd_cfg.min_samples = 1u;
    aimd_cfg.step_up = 1u;
    aimd_cfg.backoff_num = 3u;
    aimd_cfg.backoff_den = 4u;

    control::AdaptiveLaneConfig al_cfg{};
    al_cfg.min_limit = 2u;
    al_cfg.max_limit = kLaneCapacity;
    al_cfg.fast_reserve_num = 1u;
    al_cfg.fast_reserve_den = 3u;
    al_cfg.engine = eng.ref();
    al_cfg.use_engine_latency = true;
    auto al_exp = control::AdaptiveLaneController<control::AimdPolicy>::create(
        lane.ref(), al_cfg, control::AimdPolicy(aimd_cfg));
    check(al_exp.has_value(), "AdaptiveLaneController::create");
    auto adaptive_lane = std::move(*al_exp);

    // 3. Sluice::ipc: Bidirectional zero-copy ShmRing channels (2 MiB each)
    constexpr uint64_t kRingCap = 2ULL * 1024ULL * 1024ULL;
    const std::size_t reg_bytes = static_cast<std::size_t>(ShmRing::required_bytes(kRingCap));
    auto req_reg_exp = ShmRegion::create_anonymous(reg_bytes, "ai_gw_req");
    auto resp_reg_exp = ShmRegion::create_anonymous(reg_bytes, "ai_gw_resp");
    check(req_reg_exp.has_value() && resp_reg_exp.has_value(), "ShmRegion::create_anonymous");
    ShmRegion req_reg = std::move(*req_reg_exp);
    ShmRegion resp_reg = std::move(*resp_reg_exp);

    IpcConfig ipc_cfg{};
    ipc_cfg.data_capacity = kRingCap;
    ipc_cfg.enable_shared_futex = true;
    auto req_prod_exp = ShmRing::init(req_reg, ipc_cfg);
    auto req_cons_exp = ShmRing::attach(req_reg);
    auto resp_prod_exp = ShmRing::init(resp_reg, ipc_cfg);
    auto resp_cons_exp = ShmRing::attach(resp_reg);
    check(req_prod_exp.has_value() && req_cons_exp.has_value() &&
              resp_prod_exp.has_value() && resp_cons_exp.has_value(),
          "ShmRing init/attach");
    ShmRing req_prod = std::move(*req_prod_exp);
    ShmRing req_cons = std::move(*req_cons_exp);
    ShmRing resp_prod = std::move(*resp_prod_exp);
    ShmRing resp_cons = std::move(*resp_cons_exp);

    const uint32_t self_pid = PeerLivenessProbe::current_pid();
    if (self_pid != 0u) {
        check(req_prod.register_peer(PeerRole::producer, self_pid).has_value() &&
                  req_cons.register_peer(PeerRole::consumer, self_pid).has_value() &&
                  resp_prod.register_peer(PeerRole::producer, self_pid).has_value() &&
                  resp_cons.register_peer(PeerRole::consumer, self_pid).has_value(),
              "ShmRing::register_peer");
    }

    // 4. SLUICE_1.9 OrderedCommitter + CompletionQueue for watch_window_ex
    CqWaiter cq_waiter{};
    CqConfig cq_cfg{};
    cq_cfg.wake_fn = &CqWaiter::on_wake;
    cq_cfg.wake_ctx = &cq_waiter;
    auto cq_exp = CompletionQueue::create(cq_cfg);
    check(cq_exp.has_value(), "CompletionQueue::create");
    CompletionQueue cq = std::move(*cq_exp);

    CommitterConfig comm_cfg{};
    comm_cfg.total_items = kTotalReqs;
    comm_cfg.max_reorder_window = kCommitterWindow;
    auto comm_exp = OrderedCommitter::create_ex(eng, comm_cfg, &on_token_commit, &on_token_destroy, nullptr);
    check(comm_exp.has_value(), "OrderedCommitter::create_ex");
    OrderedCommitter committer = std::move(*comm_exp);

    // Simulated LLM inference worker (Fast lane finishes ~100us, Slow lane finishes ~3ms out-of-order)
    std::mutex resp_mu;
    auto emit_resp = [&](uint64_t ord, bool is_slow) noexcept {
        WorkerResp wr{};
        wr.token_hash = splitmix64(ord ^ (is_slow ? 0x510000ULL : 0xFA5700ULL));
        wr.worker_done_ns = slc_monotonic_now_ns();
        const uint32_t frame_len = static_cast<uint32_t>(sizeof(IpcEnvelope) + sizeof(WorkerResp));
        std::lock_guard<std::mutex> lk(resp_mu);
        for (;;) {
            auto r = resp_prod.try_reserve(frame_len, is_slow ? kReqFlagSlow : 0u);
            if (r.has_value()) {
                IpcEnvelope env{};
                env.ordinal = ord;
                env.payload_bytes = static_cast<uint32_t>(sizeof(WorkerResp));
                env.flags = is_slow ? kReqFlagSlow : 0u;
                std::memcpy(r->payload.data(), &env, sizeof(env));
                std::memcpy(r->payload.data() + sizeof(env), &wr, sizeof(wr));
                resp_prod.commit(*r);
                break;
            }
            (void)resp_prod.wait_writable(aligned_frame_total(frame_len), 2000000ULL);
        }
    };

    // Dedicated Slow worker thread so Fast chats overtake Slow long-context inferences!
    std::mutex slow_q_mu;
    std::condition_variable slow_q_cv;
    std::vector<uint64_t> slow_q;
    bool slow_q_closed = false;

    std::thread slow_worker([&]() noexcept {
        for (;;) {
            uint64_t ord = 0u;
            {
                std::unique_lock<std::mutex> lk(slow_q_mu);
                slow_q_cv.wait(lk, [&]() noexcept { return !slow_q.empty() || slow_q_closed; });
                if (slow_q.empty() && slow_q_closed) {
                    break;
                }
                ord = slow_q.front();
                slow_q.erase(slow_q.begin());
            }
            // Simulate long-context decode latency well above Windows 15.6ms default timer tick
            // so Fast short-chat vs Slow long-context latency isolation holds deterministically on all OSes.
            std::this_thread::sleep_for(std::chrono::milliseconds(20));
            emit_resp(ord, true);
        }
    });

    std::thread fast_dispatcher([&]() noexcept {
        for (;;) {
            auto fv_exp = req_cons.try_peek();
            if (!fv_exp.has_value()) {
                if (fv_exp.error() == Error::engine_closing) {
                    break;
                }
                check(fv_exp.error() == Error::busy, "worker req_cons peek");
                (void)req_cons.wait_readable(2000000ULL);
                continue;
            }
            Span<const std::byte> body{};
            auto env_exp = IpcGateBridge::decode_envelope(*fv_exp, body);
            check(env_exp.has_value(), "worker decode_envelope");
            const uint64_t ord = env_exp->ordinal;
            const bool is_slow = (env_exp->flags & kReqFlagSlow) != 0u;
            req_cons.consume(*fv_exp);

            if (is_slow) {
                {
                    std::lock_guard<std::mutex> lk(slow_q_mu);
                    slow_q.push_back(ord);
                }
                slow_q_cv.notify_one();
            } else {
                // Spin-wait 100us via monotonic clock rather than sleep_for(100us), which Windows
                // quantizes up to a full 15.6ms timer tick.
                const uint64_t t_fast_start = slc_monotonic_now_ns();
                while ((slc_monotonic_now_ns() - t_fast_start) < 100000ULL) {
                    std::this_thread::yield();
                }
                emit_resp(ord, false);
            }
        }
        {
            std::lock_guard<std::mutex> lk(slow_q_mu);
            slow_q_closed = true;
        }
        slow_q_cv.notify_one();
        slow_worker.join();
        resp_prod.close_producer();
    });

    // Gateway ingress + egress pump loop
    IpcCommitterPump<16u> pump;
    CqNode watch_node{};
    bool watch_armed = false;
    uint32_t watch_triggers = 0u;
    uint32_t sent = 0u;
    uint32_t gcra_admitted = 0u;
    uint32_t leases_shrunk = 0u;
    bool resp_eof = false;

    std::vector<std::byte> fast_prompt(kFastPromptBytes, std::byte{0x11});
    std::vector<std::byte> slow_prompt(kSlowPromptBytes, std::byte{0x22});

    while (!resp_eof || pump.has_pending()) {
        // 1. Admit & dispatch requests under GCRA + TokenResourceLane + ByteGate + ShmRing
        while (sent < kTotalReqs) {
            const bool is_slow = ((sent % kSlowEveryN) == 0u);
            const LaneClass cls = is_slow ? LaneClass::slow : LaneClass::fast;

            auto permit_exp = lane.try_acquire_permit(cls, sent);
            if (!permit_exp.has_value()) {
                check(permit_exp.error() == Error::busy ||
                          permit_exp.error() == Error::overloaded,
                      "lane.try_acquire_permit");
                break;
            }

            const std::vector<std::byte>& prompt = is_slow ? slow_prompt : fast_prompt;
            const int64_t prompt_bytes = static_cast<int64_t>(sizeof(IpcEnvelope) + prompt.size());
            auto lease_exp = gate.try_acquire(cls, prompt_bytes);
            if (!lease_exp.has_value()) {
                (void)permit_exp->reset();
                check(lease_exp.error() == Error::busy ||
                          lease_exp.error() == Error::over_budget,
                      "gate.try_acquire");
                break;
            }

            const control::GcraDecision gd = limiter.try_acquire_now(1u);
            check(gd.allowed, "GCRA rate limiter admitted request");
            ++gcra_admitted;

            const uint32_t frame_len = static_cast<uint32_t>(prompt_bytes);
            const uint32_t flags = is_slow ? kReqFlagSlow : 0u;
            auto res_exp = req_prod.try_reserve(frame_len, flags);
            if (!res_exp.has_value()) {
                (void)lease_exp->reset();
                (void)permit_exp->reset();
                check(res_exp.error() == Error::busy, "req_prod.try_reserve");
                break;
            }

            IpcEnvelope env{};
            env.ordinal = sent;
            env.payload_bytes = static_cast<uint32_t>(prompt.size());
            env.flags = flags;
            std::memcpy(res_exp->payload.data(), &env, sizeof(env));
            std::memcpy(res_exp->payload.data() + sizeof(env), prompt.data(), prompt.size());
            req_prod.commit(*res_exp);

            // Two-phase shrink_lease: prompt is now in ShmRing; shrink ByteGate lease to KV-cache size
            const int64_t kv_bytes = is_slow ? static_cast<int64_t>(kSlowKvBytes)
                                             : static_cast<int64_t>(kFastKvBytes);
            check(lease_exp->shrink(kv_bytes).has_value(), "Lease::shrink to KV size");
            ++leases_shrunk;

            g_slots[sent].ordinal = sent;
            g_slots[sent].is_slow = is_slow;
            g_slots[sent].submit_ns = slc_monotonic_now_ns();
            g_slots[sent].byte_lease = std::move(*lease_exp);
            g_slots[sent].lane_permit = std::move(*permit_exp);
            ++sent;
            if (sent == kTotalReqs) {
                req_prod.close_producer();
            }
        }

        // 2. If watch_window_ex was armed, drain CQ without busy-spinning
        if (watch_armed) {
            CqEvent ev{};
            const CqDrainResult dr = cq.drain(Span<CqEvent>(&ev, 1u));
            if (dr.size() > 0u) {
                watch_armed = false;
                ++watch_triggers;
            } else {
                cq_waiter.wait_ms(2u);
                continue;
            }
        }

        // 3. Pump worker responses into OrderedCommitter via SLUICE_1.9 complete_batch()
        auto pr_exp = pump.pump(
            resp_cons, committer,
            [](const IpcEnvelope& env, Span<const std::byte> body) noexcept
                -> Expected<void*, Error> {
                if (env.ordinal >= kTotalReqs || body.size() != sizeof(WorkerResp)) {
                    return Error::internal;
                }
                WorkerResp wr{};
                std::memcpy(&wr, body.data(), sizeof(wr));
                g_slots[env.ordinal].token_hash = wr.token_hash;
                g_slots[env.ordinal].worker_done_ns = wr.worker_done_ns;
                return static_cast<void*>(&g_slots[env.ordinal]);
            });
        check(pr_exp.has_value(), "IpcCommitterPump::pump");
        if (pr_exp->eof) {
            resp_eof = true;
        }

        if (pr_exp->window_full && pump.has_pending()) {
#if defined(SLC_ABI_VERSION_1_9)
            auto w_exp = pump.arm_window_watch(committer, cq, watch_node, nullptr, 0xA11u);
            check(w_exp.has_value(), "arm_window_watch");
            if (!w_exp->ready_now) {
                watch_armed = true;
            }
#endif
        } else if (!resp_eof && pr_exp->frames_read == 0u) {
            (void)resp_cons.wait_readable(2000000ULL);
        }
    }

    fast_dispatcher.join();
    check(committer.wait_all().has_value(), "committer.wait_all");
    check(g_committed.load(std::memory_order_acquire) == kTotalReqs,
          "all 48 streaming requests committed in strict 0..N-1 order");
    check(g_destroyed.load(std::memory_order_acquire) == kTotalReqs,
          "all 48 artifacts destroyed");

    // Verify Fast vs Slow latency isolation (Fast P99 < Slow P99)
    std::vector<uint64_t> fast_lat_ns;
    std::vector<uint64_t> slow_lat_ns;
    for (uint32_t i = 0u; i < kTotalReqs; ++i) {
        const uint64_t lat = (g_slots[i].worker_done_ns >= g_slots[i].submit_ns)
                                 ? (g_slots[i].worker_done_ns - g_slots[i].submit_ns)
                                 : 0u;
        if (g_slots[i].is_slow) {
            slow_lat_ns.push_back(lat);
        } else {
            fast_lat_ns.push_back(lat);
        }
    }
    const double fast_p50_us = percentile_us(fast_lat_ns, 50.0);
    const double fast_p99_us = percentile_us(fast_lat_ns, 99.0);
    const double slow_p99_us = percentile_us(slow_lat_ns, 99.0);
    check(fast_p99_us < slow_p99_us,
          "Fast short-chat P99 latency must be strictly lower than Slow long-context P99");

    // 5. Simulate client disconnect cascading cancel via TaskGroup::request_cancel()
    auto grp_exp = TaskGroup::create(eng, LaneClass::slow);
    check(grp_exp.has_value(), "TaskGroup::create for disconnect cancel");
    TaskGroup disconnect_grp = std::move(*grp_exp);

    constexpr uint32_t kCancelTasks = 3u;
    DisconnectCancelCtx cancel_ctxs[kCancelTasks]{};
    std::atomic<bool> disconnect_flag{false};
    std::atomic<uint32_t> cancel_finished{0u};
    for (uint32_t i = 0u; i < kCancelTasks; ++i) {
        auto l_exp = gate.try_acquire(LaneClass::slow, 64LL * 1024LL);
        auto p_exp = lane.try_acquire_permit(LaneClass::slow, 1000u + i);
        check(l_exp.has_value() && p_exp.has_value(), "acquire resources for slow cancel task");
        cancel_ctxs[i].lease = std::move(*l_exp);
        cancel_ctxs[i].permit = std::move(*p_exp);
        cancel_ctxs[i].disconnect_flag = &disconnect_flag;
        cancel_ctxs[i].completed_or_cancelled = &cancel_finished;
        check(disconnect_grp.submit_raw(i, Priority::p1_compute, &cancel_task_work,
                                        &cancel_ctxs[i], &cancel_task_destroy)
                  .has_value(),
              "disconnect_grp.submit_raw");
    }
    const uint64_t t_cancel_start = slc_monotonic_now_ns();
    disconnect_flag.store(true, std::memory_order_release);
    check(disconnect_grp.request_cancel(0u, Error::cancelled).has_value(),
          "TaskGroup::request_cancel");
    check(disconnect_grp.seal().has_value(), "TaskGroup::seal");
    check(disconnect_grp.wait_sync().has_value(), "TaskGroup::wait_sync");
    const double cancel_release_ms =
        static_cast<double>(slc_monotonic_now_ns() - t_cancel_start) / 1e6;
    check(disconnect_grp.close().has_value(), "TaskGroup::close");

    // Verify exact zero-leak after cancellation & streaming completion
    auto gs_exp = gate.stats();
    auto ls_exp = lane.stats();
    check(gs_exp.has_value() && ls_exp.has_value(), "final gate/lane stats");
    check(gs_exp->active_leases == 0u && gs_exp->used_bytes == 0,
          "ByteGate active_leases and used_bytes == 0 after cancel");
    check(ls_exp->active_permits == 0u,
          "TokenResourceLane active_permits == 0 after cancel");

    // Closed-loop AdaptiveLaneController tick
    auto al_step_exp = adaptive_lane.step_now();
    check(al_step_exp.has_value(), "AdaptiveLaneController::step_now");

    // 6. Sluice::telemetry: Prometheus text + Perfetto .pftrace export
    telemetry::TelemetrySnapshot snap;
    snap.service_name = "ai_streaming_gateway";
    snap.add_engine("llm_gw", eng.native_handle());
    snap.add_gate("kv_quota", gate.native_handle());
    snap.add_lane("infer_slots", lane.native_handle());
    snap.add_cq("window_cq", cq.native_handle());
    const std::string prom_text = telemetry::format_prometheus(snap);
    check(prom_text.find("sluice_engine_") != std::string::npos, "Prometheus has sluice_engine_");
    check(prom_text.find("sluice_gate_") != std::string::npos, "Prometheus has sluice_gate_");
    check(prom_text.find("sluice_lane_") != std::string::npos, "Prometheus has sluice_lane_");
    check(prom_text.find("sluice_cq_") != std::string::npos, "Prometheus has sluice_cq_");

    telemetry::PftraceBuilder pf_builder;
    std::vector<slc_trace_event_t> trace_batch(512u);
    for (;;) {
        auto dr = eng.drain_trace(Span<slc_trace_event_t>(trace_batch.data(), trace_batch.size()));
        check(dr.has_value(), "Engine::drain_trace");
        if (dr->count > 0u) {
            pf_builder.add_events(trace_batch.data(), dr->count);
        }
        if (!dr->has_more()) {
            break;
        }
    }
    slc_gate_stats_t raw_gs{};
    raw_gs.struct_size = sizeof(raw_gs);
    raw_gs.abi_version = SLC_GATE_STATS_ABI_VERSION;
    if (slc_gate_get_stats(gate.native_handle(), &raw_gs) == SLC_OK) {
        pf_builder.record_gate_stats(slc_monotonic_now_ns(), 1u, raw_gs);
    }
    const std::string pf_bytes = pf_builder.build();
    check(!pf_bytes.empty(), "Perfetto .pftrace output non-empty");
    if (pftrace_path != nullptr) {
        std::FILE* fp = std::fopen(pftrace_path, "wb");
        check(fp != nullptr, "fopen --pftrace");
        check(std::fwrite(pf_bytes.data(), 1u, pf_bytes.size(), fp) == pf_bytes.size(),
              "fwrite --pftrace");
        check(std::fclose(fp) == 0, "fclose --pftrace");
    }

    auto ipc_req_st = req_prod.stats();
    auto ipc_resp_st = resp_cons.stats();
    check(ipc_req_st.has_value() && ipc_resp_st.has_value(), "ShmRing final stats");

    // 6b. Sluice::ipc v1.4.0 ShmSlabPool + ShmCreditLedger 24B ShmBufDesc zero-copy tensor pass
    uint64_t slab_allocs = 0u;
    uint64_t slab_releases = 0u;
    {
        constexpr uint32_t kSlabSlotBytes = 256u * 1024u; // 256 KiB KV-Cache tensor block
        constexpr uint32_t kSlabSlots = 4u;
        const uint64_t slab_bytes = ShmSlabPool::required_bytes(kSlabSlotBytes, kSlabSlots);
        auto slab_reg = ShmRegion::create_anonymous(static_cast<std::size_t>(slab_bytes), "gw_slab");
        check(slab_reg.has_value(), "ShmRegion slab");
        ShmSlabConfig slab_cfg{};
        slab_cfg.pool_id = 1u;
        slab_cfg.slot_bytes = kSlabSlotBytes;
        slab_cfg.slot_count = kSlabSlots;
        auto slab_prod = ShmSlabPool::init(*slab_reg, slab_cfg);
        auto slab_cons = ShmSlabPool::attach(*slab_reg);
        check(slab_prod.has_value() && slab_cons.has_value(), "ShmSlabPool init/attach");

        ShmCreditLedger<kSlabSlots> ledger;
        Span<std::byte> tensor_slice{};
        auto desc_exp = ledger.alloc_leased(
            *slab_prod,
            gate.ref(),
            LaneClass::fast,
            PeerRole::producer,
            kSlabSlotBytes,
            kBufDescFlagDlpackTensor,
            tensor_slice);
        check(desc_exp.has_value(), "ShmCreditLedger::alloc_leased");
        tensor_slice[0] = std::byte{0x42};
        tensor_slice[kSlabSlotBytes - 1u] = std::byte{0x99};

        auto resolved = slab_cons->resolve(*desc_exp);
        check(resolved.has_value() && resolved->size() == kSlabSlotBytes &&
                  (*resolved)[0] == std::byte{0x42} &&
                  (*resolved)[kSlabSlotBytes - 1u] == std::byte{0x99},
              "ShmSlabPool::resolve 24B ShmBufDesc");
        check(ledger.release_leased(*slab_prod, *desc_exp).has_value(),
              "ShmCreditLedger::release_leased");

        auto slab_st = slab_prod->stats();
        check(slab_st.has_value() && slab_st->active_slots == 0u, "ShmSlabPool final stats");
        slab_allocs = slab_st->alloc_count;
        slab_releases = slab_st->release_count;
    }

    // 7. Ordered zero-leak teardown
    check(committer.close().has_value(), "committer.close");
    check(cq.close().has_value(), "cq.close");
    check(cq.destroy().has_value(), "cq.destroy");
    check(lane.close().has_value(), "lane.close");
    check(gate.close().has_value(), "gate.close");
    check(eng.close().has_value(), "eng.close");

    const double wall_ms = static_cast<double>(slc_monotonic_now_ns() - t_wall_start) / 1e6;
    std::printf(
        "====================================================================\n"
        " Sluice AI/LLM Streaming Backpressure & Ordered-Commit Gateway Demo\n"
        "====================================================================\n"
        " Streaming Ordinals        : %u / %u strict 0..N-1 (window_watch=%u)\n"
        " Admission & AdaptiveLane  : GCRA=%u, limit %u -> %u (applied=%s)\n"
        " Fast Chat Latency (40x)   : P50=%.1f us, P99=%.1f us\n"
        " Slow Context Latency (8x) : P99=%.1f us (Fast P99 < Slow P99: PASS)\n"
        " Two-Phase Lease::shrink   : %u shrunk, final leases=%llu, permits=%u\n"
        " Disconnect Cancel Release : %.2f ms (tasks=%u)\n"
        " Sluice::ipc ShmRing       : req=%llu frames (%llu B), resp=%llu frames\n"
        " Sluice::ipc ShmSlabPool   : 24B ShmBufDesc alloc=%llu, release=%llu (0 leak)\n"
        " Sluice::telemetry         : Prometheus=%zu B, Perfetto=%zu B\n"
        " Total Wall Time           : %.2f ms\n"
        "====================================================================\n",
        g_committed.load(std::memory_order_relaxed), kTotalReqs, watch_triggers,
        gcra_admitted, al_step_exp->prev_limit, al_step_exp->new_limit,
        al_step_exp->applied ? "yes" : "no",
        fast_p50_us, fast_p99_us, slow_p99_us,
        leases_shrunk,
        static_cast<unsigned long long>(gs_exp->active_leases),
        ls_exp->active_permits,
        cancel_release_ms,
        cancel_finished.load(std::memory_order_relaxed),
        static_cast<unsigned long long>(ipc_req_st->frames_committed),
        static_cast<unsigned long long>(ipc_req_st->bytes_committed),
        static_cast<unsigned long long>(ipc_resp_st->frames_consumed),
        static_cast<unsigned long long>(slab_allocs),
        static_cast<unsigned long long>(slab_releases),
        prom_text.size(), pf_bytes.size(),
        wall_ms);
    std::fflush(stdout);
    return 0;
}
