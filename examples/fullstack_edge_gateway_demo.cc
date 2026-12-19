/*
 * Sluice v0.12.0 Full-Stack Edge Gateway Showcase (Core + All 5 Opt-In Modules)
 *
 * End-to-end local loopback showcase exercising:
 *   1. Ingress   (Sluice::net + Sluice::control):
 *        Loopback TcpListener (127.0.0.1:0), ByteGate async_read_leased backpressure,
 *        GcraRateLimiter admission check, CircuitBreaker RAII permit guard, and
 *        AdaptiveGateController<AimdPolicy> closed-loop budget tick.
 *   2. Pipeline  (Sluice::coro_ext):
 *        Bounded AsyncChannel<InboundJob, 8>, Watch<bool> graceful-shutdown broadcast,
 *        and zero-alloc select() racing channel_recv vs watch_changed.
 *   3. Compute   (Sluice::micro):
 *        offload_batch_to_micro<4> 4-way fan-out onto MicroPool + ShardedByteCache
 *        sub-microsecond leaf accounting (zero hidden threads).
 *   4. Egress    (Sluice::net + SLUICE_1.5 MANUAL_PULL):
 *        OrderedFrameWriter delivering 24 strict-ordinal framed replies back to the
 *        loopback client with deterministic SplitMix64 checksum verification.
 *   5. Observability (Sluice::net HTTP + Sluice::telemetry):
 *        Embedded HttpEndpointServer + MetricsHealthRouter serving /healthz (200 OK)
 *        and /metrics (live Prometheus text v0.0.4 across Engine, ByteGate, CQ,
 *        MicroPool, ShardedByteCache, and NetLoop), scraped in-process over loopback
 *        TCP, plus optional --pftrace <path> Perfetto trace emission.
 *
 * Usage:
 *   example_fullstack_edge_gateway [--pftrace <path>]
 */

#include <sluice/control.hpp>
#include <sluice/coro_ext.hpp>
#include <sluice/micro.hpp>
#include <sluice/micro/coro_offload.hpp>
#include <sluice/net.hpp>
#include <sluice/telemetry.hpp>

#include <atomic>
#include <chrono>
#include <cstddef>
#include <cstdint>
#include <cstdio>
#include <cstdlib>
#include <cstring>
#include <memory>
#include <string>
#include <type_traits>
#include <utility>
#include <vector>

namespace {

using namespace sluice;
using namespace sluice::cxx;
using namespace sluice::cxx::coro;
using namespace sluice::net;
using Clock = std::chrono::steady_clock;

constexpr uint32_t kNumFrames = 24u;
constexpr uint32_t kFanout = 4u;
constexpr uint32_t kMicroWorkers = 4u;
constexpr std::size_t kReqHeaderBytes = 16u;
constexpr std::size_t kReqPayloadBytes = 240u;
constexpr std::size_t kReqFrameBytes = kReqHeaderBytes + kReqPayloadBytes;
constexpr int64_t kReadLeaseChunk = 1024;
constexpr std::size_t kRespWireBytes = 16u;
constexpr uint64_t kBaseSeed = 0x51C0DE123456789BULL;

constexpr int64_t kGateInitialBytes = 96LL * 1024LL;
constexpr int64_t kGateFastReserve = 24LL * 1024LL;
constexpr int64_t kGateMinBytes = 32LL * 1024LL;
constexpr int64_t kGateMaxBytes = 128LL * 1024LL;

constexpr std::size_t kHttpRespCap = 65536u;

// 128 KiB coroutine frame slots for generous headroom under -O0 Debug UBSan
// (especially multi-branch coro_ext::select and HttpEndpointServer).
using DemoCoroPool = CoroFramePool<131072u, 32u>;
static DemoCoroPool g_coro_pool;
static FixedSlabPool<4096u, 16u> g_data_slabs;
static FixedSlabPool<1024u, 4u> g_http_slabs;

static std::byte g_ingress_carry[4096]{};
static std::byte g_client_tx[kNumFrames * kReqFrameBytes]{};
static std::byte g_http_resp_buf[kHttpRespCap]{};
static char g_http_client_buf[kHttpRespCap]{};

static void check(bool ok, const char* msg) noexcept {
    if (!ok) {
        std::fprintf(stderr, "fullstack_edge_gateway_demo FAILED: %s\n", msg);
        std::fflush(stderr);
        std::abort();
    }
}

static double elapsed_ms(Clock::time_point t0, Clock::time_point t1) noexcept {
    return std::chrono::duration<double, std::milli>(t1 - t0).count();
}

static uint64_t splitmix64(uint64_t x) noexcept {
    x += 0x9E3779B97F4A7C15ULL;
    x = (x ^ (x >> 30)) * 0xBF58476D1CE4E5B9ULL;
    x = (x ^ (x >> 27)) * 0x94D049BB133111EBULL;
    return x ^ (x >> 31);
}

static uint64_t compute_slice_hash(uint64_t seed, uint32_t ordinal, uint32_t slice_idx) noexcept {
    uint64_t h = splitmix64(seed ^ (static_cast<uint64_t>(ordinal) << 8u) ^ slice_idx);
    // Short deterministic mix so all 24 x 4 slices run fast even under -O0 UBSan.
    for (uint32_t i = 0u; i < 64u; ++i) {
        h = splitmix64(h ^ static_cast<uint64_t>(i));
    }
    return h;
}

static uint64_t expected_checksum(uint64_t seed, uint32_t ordinal) noexcept {
    uint64_t combined = 0u;
    for (uint32_t s = 0u; s < kFanout; ++s) {
        combined ^= compute_slice_hash(seed, ordinal, s) + (0x9E3779B97F4A7C15ULL * (s + 1u));
    }
    return splitmix64(combined ^ ordinal);
}

struct InboundJob {
    uint32_t ordinal = 0u;
    uint32_t payload_len = 0u;
    uint64_t seed = 0u;
    control::BreakerPermit permit{};
};

static_assert(std::is_nothrow_move_constructible_v<InboundJob>,
              "InboundJob must be nothrow move-constructible");
static_assert(alignof(InboundJob) <= kMaxFrameAlignment,
              "InboundJob alignment must fit coroutine frame limit");

struct RespFrame {
    uint32_t ordinal = 0u;
    uint32_t flags = 0u;
    uint64_t checksum = 0u;
    std::byte wire[kRespWireBytes]{};

    [[nodiscard]] Span<const std::byte> wire_bytes() const noexcept {
        return Span<const std::byte>(wire, sizeof(wire));
    }
};

static RespFrame g_resp_frames[kNumFrames];
static std::atomic<uint32_t> g_resp_released{0u};

struct RespFrameDeleter {
    void operator()(RespFrame* f) const noexcept {
        if (f != nullptr) {
            g_resp_released.fetch_add(1u, std::memory_order_release);
        }
    }
};

template <typename T>
struct CoroRunner {
    using HandleT = typename Task<T>::handle_type;
    HandleT handle{};
    cxx::coro::detail::SyncWaitSignal sig{};
    bool started = false;

    CoroRunner() noexcept = default;
    CoroRunner(const CoroRunner&) = delete;
    CoroRunner& operator=(const CoroRunner&) = delete;

    ~CoroRunner() noexcept {
        if (handle) {
            handle.destroy();
            handle = {};
        }
    }

    void start(Task<T>&& task) noexcept {
        check(task.valid(), "CoroRunner::start invalid task");
        handle = cxx::coro::detail::TaskAccess::release_handle(task);
        sig.done.store(0u, std::memory_order_relaxed);
        sig.notifier_retired.store(0u, std::memory_order_relaxed);
        sig.wake_epoch = nullptr;
        handle.promise().bind_sync_wait(&sig);
        started = true;
        handle.resume();
    }

    [[nodiscard]] bool is_done() const noexcept {
        return started &&
               sig.done.load(std::memory_order_acquire) != 0u &&
               sig.notifier_retired.load(std::memory_order_acquire) != 0u;
    }

    T take_result() noexcept {
        check(is_done(), "CoroRunner::take_result called before completion");
        if constexpr (std::is_void_v<T>) {
            handle.destroy();
            handle = {};
            return;
        } else {
            T out = handle.promise().take_result();
            handle.destroy();
            handle = {};
            return out;
        }
    }
};

struct MetricsCtx {
    Engine* eng = nullptr;
    ByteGate* gate = nullptr;
    NetLoop* loop = nullptr;
    micro::MicroPool* micro_pool = nullptr;
    micro::ShardedByteCache* byte_cache = nullptr;
    std::atomic<bool> healthy{true};
    std::atomic<uint32_t> metrics_scrapes{0u};
};

static bool check_health(void* raw) noexcept {
    auto* ctx = static_cast<MetricsCtx*>(raw);
    return ctx != nullptr && ctx->healthy.load(std::memory_order_acquire);
}

static void write_metrics(const HttpRequestView&, HttpResponseWriter& res, void* raw) noexcept {
    auto* ctx = static_cast<MetricsCtx*>(raw);
    if (ctx == nullptr) {
        return;
    }
    telemetry::TelemetrySnapshot snap;
    snap.service_name = "fullstack_edge_gateway";
    snap.add_engine("gateway", ctx->eng->native_handle());
    snap.add_gate("ingress", ctx->gate->native_handle());
    snap.add_cq("net_cq", ctx->loop->cq_dispatcher().cq_ref().native_handle());
    if (auto ms = ctx->micro_pool->stats()) {
        snap.add_micro_pool("compute", *ms);
    }
    if (auto cs = ctx->byte_cache->stats()) {
        snap.add_sharded_byte_cache("scratch", *cs);
    }
    if (auto ns = ctx->loop->stats()) {
        snap.add_net_loop("edge", *ns);
    }
    const std::string prom = telemetry::format_prometheus(snap);
    const bool appended = res.append_body(TextView(prom.data(), prom.size()));
    check(appended && !res.overflowed(), "Prometheus /metrics response buffer overflow");
    ctx->metrics_scrapes.fetch_add(1u, std::memory_order_relaxed);
}

struct PipelineStats {
    uint32_t gcra_admitted = 0u;
    uint32_t gcra_rejected = 0u;
    uint32_t breaker_rejected = 0u;
    uint32_t frames_ingested = 0u;
    std::atomic<uint32_t> frames_completed{0u};
    std::atomic<uint64_t> cache_leases_ok{0u};
    std::atomic<uint32_t> watch_shutdown_wakes{0u};
    uint32_t client_verified = 0u;
    uint64_t gcra_last_remaining_burst = 0u;
};

ExpectedTask<TcpStream> accept_one(std::allocator_arg_t, DemoCoroPool&, TcpListener& l) noexcept {
    co_return co_await l.async_accept();
}

ExpectedTask<TcpStream> connect_one(std::allocator_arg_t, DemoCoroPool&,
                                    NetLoop& loop, Endpoint ep) noexcept {
    co_return co_await TcpStream::async_connect(loop, ep);
}

StatusTask client_write_requests(std::allocator_arg_t, DemoCoroPool&,
                                 TcpStream& cli) noexcept {
    for (uint32_t ord = 0u; ord < kNumFrames; ++ord) {
        std::byte* const dst = g_client_tx + static_cast<std::size_t>(ord) * kReqFrameBytes;
        const uint32_t payload_len = static_cast<uint32_t>(kReqPayloadBytes);
        const uint64_t seed = splitmix64(kBaseSeed + ord);
        std::memcpy(dst, &ord, sizeof(ord));
        std::memcpy(dst + 4u, &payload_len, sizeof(payload_len));
        std::memcpy(dst + 8u, &seed, sizeof(seed));
        std::memset(dst + kReqHeaderBytes, static_cast<int>(ord & 0xFFu), kReqPayloadBytes);
    }
    auto wr = co_await cli.async_write_all(
        std::allocator_arg, g_coro_pool,
        Span<const std::byte>(g_client_tx, sizeof(g_client_tx)));
    check(wr.has_value() && *wr == sizeof(g_client_tx), "client_write_requests full write");
    co_return Status::ok();
}

StatusTask client_read_replies(std::allocator_arg_t, DemoCoroPool&,
                               TcpStream& cli, PipelineStats& pstats) noexcept {
    std::byte rx[kRespWireBytes]{};
    for (uint32_t expected_ord = 0u; expected_ord < kNumFrames; ++expected_ord) {
        auto rd = co_await cli.async_read_exact(
            std::allocator_arg, g_coro_pool, Span<std::byte>(rx, sizeof(rx)));
        check(rd.has_value() && *rd == sizeof(rx), "client_read_replies exact read");

        uint32_t ord = 0u;
        uint32_t flags = 0u;
        uint64_t cksum = 0u;
        std::memcpy(&ord, rx, sizeof(ord));
        std::memcpy(&flags, rx + 4u, sizeof(flags));
        std::memcpy(&cksum, rx + 8u, sizeof(cksum));

        const uint64_t seed = splitmix64(kBaseSeed + expected_ord);
        const uint64_t expect_ck = expected_checksum(seed, expected_ord);
        check(ord == expected_ord, "strict ordinal egress mismatch");
        check(flags == kFanout, "response fanout flags mismatch");
        check(cksum == expect_ck, "deterministic SplitMix64 checksum mismatch");
        ++pstats.client_verified;
    }
    co_return Status::ok();
}

StatusTask ingress_coro(std::allocator_arg_t, DemoCoroPool&,
                        TcpStream& srv,
                        NetLoop& loop,
                        GateRef gate,
                        control::GcraRateLimiter& limiter,
                        control::CircuitBreaker& breaker,
                        coro_ext::AsyncChannel<InboundJob, 8>& jobs_ch,
                        PipelineStats& pstats) noexcept {
    std::size_t carry_len = 0u;
    uint32_t read_seq = 0u;

    while (pstats.frames_ingested < kNumFrames) {
        check(carry_len + static_cast<std::size_t>(kReadLeaseChunk) <= sizeof(g_ingress_carry),
              "ingress carry capacity invariant");
        auto buf_res = co_await async_read_leased(
            std::allocator_arg, g_coro_pool, srv, loop, gate, g_data_slabs,
            LaneClass::slow, kReadLeaseChunk, {}, {}, read_seq++);
        if (!buf_res.has_value()) {
            co_return buf_res.error();
        }
        LeasedBuf buf = std::move(*buf_res);
        if (!buf.valid() || buf.size() == 0u) {
            break;
        }
        const Span<const std::byte> data = buf.readable_span();
        std::memcpy(g_ingress_carry + carry_len, data.data(), data.size());
        carry_len += data.size();
        // Release ingress slab and ByteGate lease promptly before channel send.
        buf.reset();

        std::size_t offset = 0u;
        while (carry_len - offset >= kReqFrameBytes && pstats.frames_ingested < kNumFrames) {
            const std::byte* const f = g_ingress_carry + offset;
            offset += kReqFrameBytes;

            uint32_t ord = 0u;
            uint32_t payload_len = 0u;
            uint64_t seed = 0u;
            std::memcpy(&ord, f, sizeof(ord));
            std::memcpy(&payload_len, f + 4u, sizeof(payload_len));
            std::memcpy(&seed, f + 8u, sizeof(seed));

            const control::GcraDecision gd = limiter.try_acquire_now(1u);
            if (!gd.allowed) {
                ++pstats.gcra_rejected;
                co_return Error::overloaded;
            }
            ++pstats.gcra_admitted;
            pstats.gcra_last_remaining_burst = gd.remaining_burst_units;

            control::BreakerPermit permit = breaker.try_enter_now();
            if (!permit.allowed()) {
                ++pstats.breaker_rejected;
                co_return Error::overloaded;
            }

            InboundJob job{};
            job.ordinal = ord;
            job.payload_len = payload_len;
            job.seed = seed;
            job.permit = std::move(permit);

            const Status snd = co_await jobs_ch.send(loop.cq_dispatcher(), std::move(job));
            if (!snd) {
                co_return snd.error();
            }
            ++pstats.frames_ingested;
        }

        if (offset > 0u) {
            const std::size_t rem = carry_len - offset;
            if (rem > 0u) {
                std::memmove(g_ingress_carry, g_ingress_carry + offset, rem);
            }
            carry_len = rem;
        }
    }
    co_return Status::ok();
}

StatusTask pipeline_worker_coro(std::allocator_arg_t, DemoCoroPool&,
                                NetLoop& loop,
                                coro_ext::AsyncChannel<InboundJob, 8>& jobs_ch,
                                coro_ext::WatchReceiver<bool> shutdown_rx,
                                micro::MicroPoolRef micro_pool,
                                micro::ShardedByteCache& byte_cache,
                                OrderedFrameWriter<RespFrame, RespFrameDeleter>& writer,
                                PipelineStats& pstats) noexcept {
    for (;;) {
        auto sel = co_await coro_ext::select(
            loop.cq_dispatcher(),
            coro_ext::channel_recv(jobs_ch),
            coro_ext::watch_changed(shutdown_rx));
        if (!sel.has_winner()) {
            co_return sel.error();
        }
        if (sel.is<1>()) {
            const bool stop_now = shutdown_rx.get_and_update();
            if (stop_now) {
                pstats.watch_shutdown_wakes.fetch_add(1u, std::memory_order_relaxed);
                co_return Status::ok();
            }
            continue;
        }

        auto job_exp = std::move(sel.get<0>());
        if (!job_exp.has_value()) {
            if (job_exp.error() == Error::engine_closing) {
                co_return Status::ok();
            }
            co_return job_exp.error();
        }
        InboundJob job = std::move(*job_exp);

        uint64_t partials[kFanout]{};
        std::atomic<uint64_t> local_cache_ok{0u};
        const Status off_st = co_await micro::offload_batch_to_micro<kFanout>(
            micro_pool,
            loop.cq_dispatcher(),
            kFanout,
            [&](std::size_t slice_idx, CancelToken) noexcept {
                auto lease_res = byte_cache.try_acquire(LaneClass::fast, 256);
                if (lease_res.has_value()) {
                    local_cache_ok.fetch_add(1u, std::memory_order_relaxed);
                    (void)lease_res->reset();
                }
                partials[slice_idx] =
                    compute_slice_hash(job.seed, job.ordinal, static_cast<uint32_t>(slice_idx));
            });
        if (!off_st) {
            job.permit.record_failure();
            co_return off_st.error();
        }
        pstats.cache_leases_ok.fetch_add(
            local_cache_ok.load(std::memory_order_relaxed), std::memory_order_relaxed);
        job.permit.record_success();

        uint64_t combined = 0u;
        for (uint32_t s = 0u; s < kFanout; ++s) {
            combined ^= partials[s] + (0x9E3779B97F4A7C15ULL * (s + 1u));
        }
        const uint64_t cksum = splitmix64(combined ^ job.ordinal);

        RespFrame& rf = g_resp_frames[job.ordinal];
        rf.ordinal = job.ordinal;
        rf.flags = kFanout;
        rf.checksum = cksum;
        std::memcpy(rf.wire, &rf.ordinal, sizeof(rf.ordinal));
        std::memcpy(rf.wire + 4u, &rf.flags, sizeof(rf.flags));
        std::memcpy(rf.wire + 8u, &rf.checksum, sizeof(rf.checksum));

        std::unique_ptr<RespFrame, RespFrameDeleter> ptr(&rf);
        const Status sub_st = writer.try_submit(job.ordinal, ptr);
        if (!sub_st) {
            co_return sub_st.error();
        }
        pstats.frames_completed.fetch_add(1u, std::memory_order_release);
    }
}

ExpectedTask<std::size_t> http_get_to_buf(std::allocator_arg_t, DemoCoroPool&,
                                          TcpStream& cli,
                                          const char* req_str) noexcept {
    const std::size_t req_len = std::strlen(req_str);
    auto wr = co_await cli.async_write_all(
        std::allocator_arg, g_coro_pool,
        Span<const std::byte>(reinterpret_cast<const std::byte*>(req_str), req_len));
    if (!wr.has_value()) {
        co_return wr.error();
    }
    std::size_t total = 0u;
    while (total < sizeof(g_http_client_buf) - 1u) {
        auto rd = co_await cli.async_read(
            Span<std::byte>(reinterpret_cast<std::byte*>(g_http_client_buf + total),
                            sizeof(g_http_client_buf) - 1u - total));
        if (!rd.has_value()) {
            co_return rd.error();
        }
        if (*rd == 0u) {
            break;
        }
        total += *rd;
    }
    g_http_client_buf[total] = '\0';
    co_return total;
}

static std::string run_http_probe(NetLoop& loop,
                                  TcpListener& http_listener,
                                  Endpoint http_ep,
                                  HttpEndpointServer& server,
                                  GateRef gate,
                                  EngineRef eng_ref,
                                  const char* req_str) noexcept {
    CoroRunner<Expected<TcpStream, Error>> acc;
    CoroRunner<Expected<TcpStream, Error>> con;
    acc.start(accept_one(std::allocator_arg, g_coro_pool, http_listener));
    con.start(connect_one(std::allocator_arg, g_coro_pool, loop, http_ep));
    while (!acc.is_done() || !con.is_done()) {
        check(loop.poll_once(10).has_value(), "http probe accept/connect poll");
    }
    auto srv_r = acc.take_result();
    auto cli_r = con.take_result();
    check(srv_r.has_value() && cli_r.has_value(), "http probe accept/connect");

    TcpStream http_cli = std::move(*cli_r);
    CoroRunner<Status> srv_runner;
    CoroRunner<Expected<std::size_t, Error>> cli_runner;
    srv_runner.start(server.serve_connection(
        std::allocator_arg, g_coro_pool, std::move(*srv_r), loop, gate,
        g_http_slabs, eng_ref, Span<std::byte>(g_http_resp_buf, sizeof(g_http_resp_buf)), 0u));
    cli_runner.start(http_get_to_buf(std::allocator_arg, g_coro_pool, http_cli, req_str));

    while (!srv_runner.is_done() || !cli_runner.is_done()) {
        check(loop.poll_once(10).has_value(), "http probe io poll");
    }
    auto cli_res = cli_runner.take_result();
    auto srv_res = srv_runner.take_result();
    check(cli_res.has_value(), "http probe client read");
    check(srv_res.has_value(), "http probe server handle");
    check(http_cli.close().has_value(), "http probe client close");
    return std::string(g_http_client_buf, *cli_res);
}

static void write_pftrace_file(const char* path,
                               Engine& eng,
                               ByteGate& gate,
                               const micro::MicroPoolStats& micro_st,
                               const micro::ShardedByteCacheStats& cache_st,
                               const NetLoopStats& net_st) noexcept {
    telemetry::PftraceBuilder builder;
    std::vector<slc_trace_event_t> batch(1024u);
    for (;;) {
        auto dr = eng.drain_trace(Span<slc_trace_event_t>(batch.data(), batch.size()));
        check(dr.has_value(), "Engine::drain_trace for pftrace");
        if (dr->count > 0u) {
            builder.add_events(batch.data(), dr->count);
        }
        if (!dr->has_more()) {
            break;
        }
    }
    const uint64_t now_ns = slc_monotonic_now_ns();
    slc_gate_stats_t raw_gs{};
    raw_gs.struct_size = sizeof(raw_gs);
    raw_gs.abi_version = SLC_GATE_STATS_ABI_VERSION;
    if (slc_gate_get_stats(gate.native_handle(), &raw_gs) == SLC_OK) {
        builder.record_gate_stats(now_ns, 1u, raw_gs);
    }
    builder.record_micro_pool_stats(now_ns, 1u, micro_st);
    builder.record_sharded_byte_cache_stats(now_ns, 1u, cache_st);
    builder.record_net_loop_stats(now_ns, 1u, net_st);

    const std::string bytes = builder.build();
    check(!bytes.empty(), "PftraceBuilder::build non-empty");

    std::FILE* fp = std::fopen(path, "wb");
    check(fp != nullptr, "fopen --pftrace output");
    const std::size_t written = std::fwrite(bytes.data(), 1u, bytes.size(), fp);
    check(written == bytes.size(), "fwrite --pftrace output");
    check(std::fclose(fp) == 0, "fclose --pftrace output");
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

    const auto t_start = Clock::now();
    g_resp_released.store(0u, std::memory_order_relaxed);

    // 1. Core Engine + ByteGate (with TraceRing & latency histograms enabled)
    EngineConfig eng_cfg{};
    eng_cfg.compute_threads = 2u;
    eng_cfg.trace_ring_capacity = 4096u;
    eng_cfg.trace_init_mask = TraceMask::all;
    eng_cfg.enable_latency_hist = true;
    auto eng_exp = Engine::create(eng_cfg);
    check(eng_exp.has_value(), "Engine::create");
    Engine eng = std::move(*eng_exp);

    GateConfig gate_cfg{};
    gate_cfg.total_bytes = kGateInitialBytes;
    gate_cfg.fast_reserve_bytes = kGateFastReserve;
    gate_cfg.enable_latency_hist = true;
    auto gate_exp = ByteGate::create_ex(eng, gate_cfg);
    check(gate_exp.has_value(), "ByteGate::create_ex");
    ByteGate gate = std::move(*gate_exp);

    // 2. Sluice::control: GCRA rate limiter, CircuitBreaker, AdaptiveGateController
    control::GcraConfig gcra_cfg{};
    gcra_cfg.rate_units = 100000u;
    gcra_cfg.period_ns = 1000000000ULL;
    gcra_cfg.burst_units = 64u;
    auto gcra_exp = control::GcraRateLimiter::create(gcra_cfg);
    check(gcra_exp.has_value(), "GcraRateLimiter::create");
    control::GcraRateLimiter limiter = std::move(*gcra_exp);

    control::CircuitBreaker breaker;
    control::CircuitBreakerConfig cb_cfg{};
    cb_cfg.bucket_duration_ns = 100000000ULL;
    cb_cfg.bucket_count = 4u;
    cb_cfg.min_requests = 10u;
    cb_cfg.failure_rate_permille = 500u;
    cb_cfg.open_duration_ns = 500000000ULL;
    check(breaker.init(cb_cfg).has_value(), "CircuitBreaker::init");

    control::AimdConfig aimd_cfg{};
    aimd_cfg.target_latency_us = 2000.0;
    aimd_cfg.min_utilization = 0.0;
    aimd_cfg.min_samples = 1u;
    aimd_cfg.step_up = 4096u;
    aimd_cfg.backoff_num = 9u;
    aimd_cfg.backoff_den = 10u;

    control::AdaptiveGateConfig ag_cfg{};
    ag_cfg.min_budget_bytes = kGateMinBytes;
    ag_cfg.max_budget_bytes = kGateMaxBytes;
    ag_cfg.fast_reserve_num = 1;
    ag_cfg.fast_reserve_den = 4;
    ag_cfg.include_wait_latency = true;
    ag_cfg.engine = eng.ref();
    ag_cfg.use_engine_exec_latency = true;
    auto ag_exp = control::AdaptiveGateController<control::AimdPolicy>::create(
        gate.ref(), ag_cfg, control::AimdPolicy(aimd_cfg));
    check(ag_exp.has_value(), "AdaptiveGateController::create");
    auto adaptive_gate = std::move(*ag_exp);

    // 3. Sluice::micro: MicroPool + ShardedByteCache
    micro::MicroPoolConfig mp_cfg{};
    mp_cfg.worker_count = kMicroWorkers;
    auto mp_exp = micro::MicroPool::create(mp_cfg);
    check(mp_exp.has_value(), "MicroPool::create");
    micro::MicroPool micro_pool = std::move(*mp_exp);

    micro::ShardedByteCacheConfig sbc_cfg{};
    sbc_cfg.shard_count = 4u;
    sbc_cfg.chunk_bytes = 4096;
    sbc_cfg.high_watermark_bytes = 4096;
    sbc_cfg.max_fast_alloc_bytes = 1024;
    auto sbc_exp = micro::ShardedByteCache::create(gate.ref(), sbc_cfg);
    check(sbc_exp.has_value(), "ShardedByteCache::create");
    micro::ShardedByteCache byte_cache = std::move(*sbc_exp);

    // 4. Sluice::net: Single-owner NetLoop + loopback data & HTTP listeners
    NetLoop loop;
    check(loop.init().has_value(), "NetLoop::init");

    auto data_listener_exp = TcpListener::bind(loop, Endpoint::loopback_v4(0u));
    check(data_listener_exp.has_value(), "data TcpListener::bind");
    TcpListener data_listener = std::move(*data_listener_exp);
    auto data_ep_exp = data_listener.local_endpoint();
    check(data_ep_exp.has_value(), "data_listener.local_endpoint");

    auto http_listener_exp = TcpListener::bind(loop, Endpoint::loopback_v4(0u));
    check(http_listener_exp.has_value(), "http TcpListener::bind");
    TcpListener http_listener = std::move(*http_listener_exp);
    auto http_ep_exp = http_listener.local_endpoint();
    check(http_ep_exp.has_value(), "http_listener.local_endpoint");

    MetricsCtx mctx{};
    mctx.eng = &eng;
    mctx.gate = &gate;
    mctx.loop = &loop;
    mctx.micro_pool = &micro_pool;
    mctx.byte_cache = &byte_cache;

    MetricsHealthRouter router{&check_health, &mctx, &write_metrics, &mctx};
    HttpServerConfig hcfg{};
    hcfg.max_header_bytes = 1024u;
    hcfg.max_response_bytes = kHttpRespCap;
    hcfg.header_timeout_ms = 2000u;
    hcfg.write_timeout_ms = 2000u;
    hcfg.keepalive_idle_ms = 1000u;
    hcfg.enable_keep_alive = false;
    HttpEndpointServer http_server(hcfg, &MetricsHealthRouter::handle, &router);

    // Accept loopback data-plane connection
    CoroRunner<Expected<TcpStream, Error>> data_acc;
    CoroRunner<Expected<TcpStream, Error>> data_con;
    data_acc.start(accept_one(std::allocator_arg, g_coro_pool, data_listener));
    data_con.start(connect_one(std::allocator_arg, g_coro_pool, loop, *data_ep_exp));
    while (!data_acc.is_done() || !data_con.is_done()) {
        check(loop.poll_once(10).has_value(), "data accept/connect poll");
    }
    auto data_srv_exp = data_acc.take_result();
    auto data_cli_exp = data_con.take_result();
    check(data_srv_exp.has_value() && data_cli_exp.has_value(), "data accept/connect");
    TcpStream data_srv = std::move(*data_srv_exp);
    TcpStream data_cli = std::move(*data_cli_exp);

    // 5. Start OrderedFrameWriter (SLUICE_1.5 MANUAL_PULL) + coro_ext pipeline
    OrderedFrameWriter<RespFrame, RespFrameDeleter> writer;
    ManualPullConfig mcfg{};
    mcfg.total_items = kNumFrames;
    mcfg.max_reorder_window = kNumFrames;
    check(writer.start(eng, loop, mcfg, 0x101u, 0x202u).has_value(),
          "OrderedFrameWriter::start");

    coro_ext::AsyncChannel<InboundJob, 8> jobs_ch;
    coro_ext::Watch<bool> shutdown_watch(false);
    PipelineStats pstats{};

    CoroRunner<Status> ingest_run;
    CoroRunner<Status> worker_runs[2];
    CoroRunner<Status> egress_run;
    CoroRunner<Status> cli_write_run;
    CoroRunner<Status> cli_read_run;

    egress_run.start(writer.run_egress_loop(std::allocator_arg, g_coro_pool, data_srv, loop, {}, 8u));
    worker_runs[0].start(pipeline_worker_coro(
        std::allocator_arg, g_coro_pool, loop, jobs_ch, shutdown_watch.subscribe(),
        micro_pool.ref(), byte_cache, writer, pstats));
    worker_runs[1].start(pipeline_worker_coro(
        std::allocator_arg, g_coro_pool, loop, jobs_ch, shutdown_watch.subscribe(),
        micro_pool.ref(), byte_cache, writer, pstats));
    ingest_run.start(ingress_coro(
        std::allocator_arg, g_coro_pool, data_srv, loop, gate.ref(),
        limiter, breaker, jobs_ch, pstats));
    cli_write_run.start(client_write_requests(std::allocator_arg, g_coro_pool, data_cli));
    cli_read_run.start(client_read_replies(std::allocator_arg, g_coro_pool, data_cli, pstats));

    while (!ingest_run.is_done() || !cli_write_run.is_done() ||
           !cli_read_run.is_done() || !egress_run.is_done()) {
        check(loop.poll_once(5).has_value(), "data pipeline poll");
    }

    // Broadcast graceful shutdown via Watch<bool> to wake workers parked in select()
    check(shutdown_watch.send(true).has_value(), "Watch::send(true)");
    while (!worker_runs[0].is_done() || !worker_runs[1].is_done()) {
        check(loop.poll_once(5).has_value(), "worker shutdown poll");
    }

    check(ingest_run.take_result().has_value(), "ingress_coro status");
    check(cli_write_run.take_result().has_value(), "client_write_requests status");
    check(cli_read_run.take_result().has_value(), "client_read_replies status");
    check(egress_run.take_result().has_value(), "OrderedFrameWriter egress status");
    check(worker_runs[0].take_result().has_value(), "pipeline_worker[0] status");
    check(worker_runs[1].take_result().has_value(), "pipeline_worker[1] status");

    jobs_ch.close();
    shutdown_watch.close();

    // Closed-loop AdaptiveGateController tick after traffic burst
    auto ag_step_exp = adaptive_gate.step_now();
    check(ag_step_exp.has_value(), "AdaptiveGateController::step_now");
    const control::AdaptiveGateStep ag_step = *ag_step_exp;

    // 6. Live embedded HTTP/1.1 /healthz and /metrics scrape over loopback TCP
    const std::string healthz_resp = run_http_probe(
        loop, http_listener, *http_ep_exp, http_server, gate.ref(), eng.ref(),
        "GET /healthz HTTP/1.1\r\nHost: 127.0.0.1\r\nConnection: close\r\n\r\n");
    check(healthz_resp.find("HTTP/1.1 200 OK") != std::string::npos, "/healthz 200 OK");
    check(healthz_resp.find("\r\n\r\nok\n") != std::string::npos, "/healthz body ok");

    const std::string metrics_resp = run_http_probe(
        loop, http_listener, *http_ep_exp, http_server, gate.ref(), eng.ref(),
        "GET /metrics HTTP/1.1\r\nHost: 127.0.0.1\r\nConnection: close\r\n\r\n");
    check(metrics_resp.find("HTTP/1.1 200 OK") != std::string::npos, "/metrics 200 OK");
    check(metrics_resp.find("text/plain; version=0.0.4") != std::string::npos,
          "/metrics content-type");

    static const char* const kRequiredPrefixes[] = {
        "sluice_engine_",
        "sluice_gate_",
        "sluice_cq_",
        "sluice_micro_pool_",
        "sluice_byte_cache_",
        "sluice_net_loop_",
    };
    for (const char* prefix : kRequiredPrefixes) {
        check(metrics_resp.find(prefix) != std::string::npos,
              "/metrics missing required Prometheus family prefix");
    }

    // 7. Capture final telemetry snapshots & verify invariants before teardown
    auto micro_st_exp = micro_pool.stats();
    auto cache_st_exp = byte_cache.stats();
    auto net_st_exp = loop.stats();
    check(micro_st_exp.has_value() && cache_st_exp.has_value() && net_st_exp.has_value(),
          "final module stats");
    const micro::MicroPoolStats micro_st = *micro_st_exp;
    const micro::ShardedByteCacheStats cache_st = *cache_st_exp;
    const NetLoopStats net_st = *net_st_exp;
    const control::CircuitBreakerStats cb_st = breaker.stats();

    check(pstats.frames_ingested == kNumFrames, "all frames ingested");
    check(pstats.gcra_admitted == kNumFrames && pstats.gcra_rejected == 0u,
          "GCRA admitted all frames");
    check(pstats.breaker_rejected == 0u && cb_st.state == control::BreakerState::closed,
          "CircuitBreaker stayed closed");
    check(pstats.frames_completed.load(std::memory_order_acquire) == kNumFrames,
          "all frames completed");
    check(pstats.client_verified == kNumFrames, "all client replies verified");
    check(pstats.watch_shutdown_wakes.load(std::memory_order_acquire) == 2u,
          "Watch<bool> woke both select() workers");
    check(micro_st.tasks_executed >= static_cast<uint64_t>(kNumFrames) * kFanout,
          "MicroPool executed all fan-out tasks");
    check(micro_st.batch_posts >= kNumFrames, "MicroPool batch_posts recorded");
    check(net_st.bytes_read > 0u && net_st.bytes_written > 0u,
          "NetLoop byte counters populated");
    check(g_resp_released.load(std::memory_order_acquire) == kNumFrames,
          "all response frames released");
    check(mctx.metrics_scrapes.load(std::memory_order_acquire) == 1u,
          "metrics scrape count == 1");

    if (pftrace_path != nullptr) {
        write_pftrace_file(pftrace_path, eng, gate, micro_st, cache_st, net_st);
    }

    // 8. Ordered zero-leak teardown (Lifetime C)
    check(writer.close_and_begin_retire().has_value(), "writer.close_and_begin_retire");
    while (!writer.is_retired()) {
        check(loop.poll_once(5).has_value(), "writer retire poll");
    }
    check(data_srv.close().has_value(), "data_srv.close");
    check(data_cli.close().has_value(), "data_cli.close");
    check(data_listener.close().has_value(), "data_listener.close");
    check(http_listener.close().has_value(), "http_listener.close");
    check(loop.active_fds() == 0u && loop.active_ops() == 0u,
          "zero active fds/ops before shutdown");

    check(g_data_slabs.in_use() == 0u, "data slabs returned");
    check(g_http_slabs.in_use() == 0u, "http slabs returned");

    check(byte_cache.reclaim_idle().has_value(), "byte_cache.reclaim_idle");
    check(byte_cache.close().has_value(), "byte_cache.close");
    check(micro_pool.close().has_value(), "micro_pool.close");
    check(loop.shutdown().has_value(), "loop.shutdown");
    check(gate.close().has_value(), "gate.close");
    check(eng.close().has_value(), "eng.close");

    const double wall_ms = elapsed_ms(t_start, Clock::now());

    // 9. Crisp summary table
    std::printf(
        "============================================================\n"
        " Sluice Full-Stack Edge Gateway Showcase (5 modules + Core)\n"
        "============================================================\n"
        " %-26s : %u / %u verified (strict ordinal + CRC)\n"
        " %-26s : %u admitted, %u rejected (burst rem=%llu)\n"
        " %-26s : state=%s, trips=%llu\n"
        " %-26s : %lld -> %lld B (applied=%s)\n"
        " %-26s : %u/%u workers woke via Watch<bool>\n"
        " %-26s : exec=%llu, steals=%llu, batch_posts=%llu\n"
        " %-26s : fast_hits=%llu, refills=%llu, leases=%llu\n"
        " %-26s : rx=%llu B, tx=%llu B, throttles=%llu\n"
        " %-26s : fast=%llu, handoff=%llu, busy_ret=%llu\n"
        " %-26s : /healthz=200, /metrics=200 (%zu B)\n"
        " %-26s : %.2f ms\n"
        "============================================================\n",
        "Frames (E2E)",
        pstats.client_verified, kNumFrames,
        "Control GCRA",
        pstats.gcra_admitted, pstats.gcra_rejected,
        static_cast<unsigned long long>(pstats.gcra_last_remaining_burst),
        "Control CircuitBreaker",
        cb_st.state == control::BreakerState::closed ? "closed" : "non-closed",
        static_cast<unsigned long long>(cb_st.transitions_to_open),
        "Control AdaptiveGate",
        static_cast<long long>(ag_step.prev_budget_bytes),
        static_cast<long long>(ag_step.new_budget_bytes),
        ag_step.applied ? "yes" : "no",
        "coro_ext select+Watch",
        pstats.watch_shutdown_wakes.load(std::memory_order_acquire), 2u,
        "MicroPool (4-way)",
        static_cast<unsigned long long>(micro_st.tasks_executed),
        static_cast<unsigned long long>(micro_st.steals_succeeded),
        static_cast<unsigned long long>(micro_st.batch_posts),
        "ShardedByteCache",
        static_cast<unsigned long long>(cache_st.fast_hits),
        static_cast<unsigned long long>(cache_st.core_refills),
        static_cast<unsigned long long>(pstats.cache_leases_ok.load(std::memory_order_acquire)),
        "NetLoop I/O",
        static_cast<unsigned long long>(net_st.bytes_read),
        static_cast<unsigned long long>(net_st.bytes_written),
        static_cast<unsigned long long>(net_st.read_throttles),
        "OrderedFrameWriter",
        static_cast<unsigned long long>(writer.fast_flush_count()),
        static_cast<unsigned long long>(writer.ownership_handoff_count()),
        static_cast<unsigned long long>(writer.busy_retain_count()),
        "HTTP Observability",
        metrics_resp.size(),
        "Wall Time",
        wall_ms);
    if (pftrace_path != nullptr) {
        std::printf(" Perfetto Trace             : %s\n", pftrace_path);
    }
    std::fflush(stdout);
    return 0;
}
