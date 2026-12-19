/*
 * Sluice v0.10.0 Flagship Reference Pipeline (5-Stage Streaming Showcase)
 *
 * Workload:
 *   N = 24 chunks (SplitMix64 seed 42):
 *     - 16 mouse chunks   (LaneClass::fast, 2 MiB est, ~1 ms calibrated spin)
 *     -  8 elephant chunks (LaneClass::slow, 16 MiB est, ~6 ms calibrated spin)
 *     - Ordinal #7 is an elephant outlier (35 ms sleep) cancelled deterministically
 *       by SLUICE_1.7 with_timeout(20ms) and emitted as a tagged fallback artifact.
 *
 * 5-Stage Architecture:
 *   Stage 1: ByteGate (32 MiB total, 8 MiB fast_reserve, latency hist ON)
 *   Stage 2: TokenResourceLane (3 permits, 1 fast_reserve, latency hist ON)
 *   Stage 3: C++20 coroutines (CoroFramePool 64 KiB/slot) + SLUICE_1.7 with_timeout(20ms)
 *            inside ScopedTaskGroup (seal_and_drain). Releases permit & lease before Stage 4.
 *   Stage 4: Zero-copy ordered egress via ManualPullSession<Chunk, PoolDeleter> +
 *            ArtifactHandoff over fixed Chunk[24] slab (max_reorder_window = 12).
 *   Stage 5: Engine::latency(), Gate/Lane histograms, CqStats, and TraceRing export
 *            (--json <path|->, --export-dir <dir>, optional #ifdef SLUICE_HAS_TELEMETRY).
 *
 * Usage:
 *   example_flagship_streaming_pipeline [--json <path|->] [--export-dir <dir>]
 */

#include <sluice/cxx/coro.hpp>

#include <algorithm>
#include <atomic>
#include <chrono>
#include <cinttypes>
#include <cmath>
#include <condition_variable>
#include <cstdint>
#include <cstdio>
#include <cstdlib>
#include <cstring>
#include <deque>
#include <filesystem>
#include <memory>
#include <mutex>
#include <string>
#include <system_error>
#include <thread>
#include <vector>

#if defined(SLUICE_HAS_TELEMETRY) && __has_include(<sluice/telemetry.hpp>)
#  include <sluice/telemetry.hpp>
#  define SLUICE_FLAGSHIP_TELEMETRY_ACTIVE 1
#else
#  define SLUICE_FLAGSHIP_TELEMETRY_ACTIVE 0
#endif

namespace {

using namespace sluice::cxx;
using namespace sluice::cxx::coro;
using Clock = std::chrono::steady_clock;

constexpr uint32_t kNumChunks       = 24u;
constexpr uint32_t kNumElephants    = 8u;
constexpr uint32_t kCulpritOrd      = 7u;
constexpr int64_t  kMiB             = 1024LL * 1024LL;
constexpr int64_t  kGateTotalBytes  = 32LL * kMiB;
constexpr int64_t  kGateFastReserve = 8LL * kMiB;
constexpr int64_t  kMouseBytes      = 2LL * kMiB;
constexpr int64_t  kElephantBytes   = 16LL * kMiB;
constexpr uint32_t kLanePermits     = 3u;
constexpr uint32_t kLaneFastReserve = 1u;
constexpr uint32_t kReorderWindow   = 12u;
constexpr uint32_t kComputeThreads  = 4u;
constexpr uint32_t kRingCapacity    = 4096u;
constexpr uint64_t kTimeoutMs       = 20u;
constexpr uint64_t kOutlierSleepMs  = 35u;
constexpr uint64_t kSeed            = 42ULL;
constexpr uint64_t kFallbackTag     = 0xFA11BAC000000000ULL;

// 64 KiB per frame slot for generous -O0 UBSan headroom; 64 slots covers
// 1 root + 24 outer chunk frames + 24 inner compute frames = 49 peak concurrent frames.
using FlagshipPool = CoroFramePool<65536u, 64u>;
static FlagshipPool g_coro_pool;

static void check(bool ok, const char* msg) noexcept {
    if (!ok) {
        std::fprintf(stderr, "flagship_streaming_pipeline FAILED: %s\n", msg);
        std::abort();
    }
}

static uint64_t splitmix64(uint64_t& state) noexcept {
    uint64_t z = (state += 0x9E3779B97F4A7C15ULL);
    z = (z ^ (z >> 30)) * 0xBF58476D1CE4E5B9ULL;
    z = (z ^ (z >> 27)) * 0x94D049BB133111EBULL;
    return z ^ (z >> 31);
}

static double elapsed_ms(Clock::time_point t0, Clock::time_point t1) noexcept {
    return std::chrono::duration<double, std::milli>(t1 - t0).count();
}

static uint64_t calibrate_iters_per_us() noexcept {
    constexpr uint64_t kProbeIters = 200000ULL;
    volatile uint64_t sink = 0ULL;
    const auto t0 = Clock::now();
    uint64_t x = 0x123456789ABCDEFULL;
    for (uint64_t i = 0u; i < kProbeIters; ++i) {
        x ^= x << 13;
        x ^= x >> 7;
        x ^= x << 17;
    }
    sink = x;
    (void)sink;
    const double us = std::chrono::duration<double, std::micro>(Clock::now() - t0).count();
    const double rate = (us > 1.0) ? (static_cast<double>(kProbeIters) / us) : 200.0;
    const uint64_t clamped = static_cast<uint64_t>(std::max(10.0, rate));
    return clamped;
}

static uint64_t compute_spin_kernel(uint32_t ord, uint64_t iters) noexcept {
    uint64_t x = 0x9E3779B97F4A7C15ULL ^ static_cast<uint64_t>(ord + 1u);
    for (uint64_t i = 0u; i < iters; ++i) {
        x ^= x << 13;
        x ^= x >> 7;
        x ^= x << 17;
    }
    volatile uint64_t sink = x;
    (void)sink;
    // Return deterministic payload checksum independent of CPU spin calibration.
    uint64_t st = kSeed ^ (static_cast<uint64_t>(ord) * 0xBF58476D1CE4E5B9ULL);
    return splitmix64(st);
}

static uint64_t fold_hash(uint64_t acc, uint32_t ord, uint64_t checksum) noexcept {
    uint64_t mix = acc ^ (checksum + 0x9E3779B97F4A7C15ULL + (static_cast<uint64_t>(ord) << 6) + (ord >> 2));
    return splitmix64(mix);
}

static double percentile(std::vector<double> vals, double p) noexcept {
    if (vals.empty()) {
        return 0.0;
    }
    std::sort(vals.begin(), vals.end());
    const double idx = p * static_cast<double>(vals.size() - 1u);
    const std::size_t lo = static_cast<std::size_t>(std::floor(idx));
    const std::size_t hi = std::min(lo + 1u, vals.size() - 1u);
    const double frac = idx - static_cast<double>(lo);
    return vals[lo] * (1.0 - frac) + vals[hi] * frac;
}

// Compute approximate percentile in microseconds from 24-bucket log2 LatencyHist
// (bucket 0: [0,1), bucket k: [2^(k-1), 2^k), bucket 23: [2^22, +inf)).
static uint64_t hist_percentile_us(const LatencyHist& h, double p) noexcept {
    const uint64_t total = h.total_samples();
    if (total == 0u) {
        return 0u;
    }
    const uint64_t target = std::max<uint64_t>(
        1u, static_cast<uint64_t>(std::ceil(p * static_cast<double>(total))));
    uint64_t cum = 0u;
    for (std::size_t k = 0u; k < kLatencyBuckets; ++k) {
        cum += h.bucket(k);
        if (cum >= target) {
            if (k == 0u) {
                return 0u;
            }
            const uint64_t upper = (k < 23u) ? (uint64_t{1u} << k) : h.max_us();
            return std::min(upper, h.max_us() > 0u ? h.max_us() : upper);
        }
    }
    return h.max_us();
}

struct ChunkSpec {
    uint32_t ordinal = 0u;
    bool is_elephant = false;
    bool is_outlier = false;
    int64_t est_bytes = kMouseBytes;
    uint64_t work_us = 1000u;
    uint64_t work_iters = 0u;
};

static std::vector<ChunkSpec> build_workload(uint64_t iters_per_us) {
    std::vector<ChunkSpec> specs(kNumChunks);
    for (uint32_t i = 0u; i < kNumChunks; ++i) {
        specs[i].ordinal = i;
    }
    specs[kCulpritOrd].is_elephant = true;
    specs[kCulpritOrd].is_outlier = true;

    std::vector<uint32_t> candidates;
    candidates.reserve(kNumChunks - 1u);
    for (uint32_t i = 0u; i < kNumChunks; ++i) {
        if (i != kCulpritOrd) {
            candidates.push_back(i);
        }
    }
    uint64_t rng = kSeed;
    for (std::size_t i = candidates.size(); i > 1u; --i) {
        const std::size_t j = static_cast<std::size_t>(splitmix64(rng) % i);
        std::swap(candidates[i - 1u], candidates[j]);
    }
    for (uint32_t e = 0u; e < kNumElephants - 1u; ++e) {
        specs[candidates[e]].is_elephant = true;
    }
    for (uint32_t i = 0u; i < kNumChunks; ++i) {
        if (specs[i].is_elephant) {
            specs[i].est_bytes = kElephantBytes;
            specs[i].work_us = 6000u;
        } else {
            specs[i].est_bytes = kMouseBytes;
            specs[i].work_us = 1000u;
        }
        specs[i].work_iters = specs[i].work_us * iters_per_us;
    }
    return specs;
}

struct Chunk {
    uint32_t ordinal = 0u;
    uint64_t checksum = 0u;
    bool timed_out = false;
    bool owned_by_sink = false;
};

struct PoolDeleter {
    constexpr void operator()(Chunk*) const noexcept {}
};

struct PipelineMetrics {
    std::string mode;
    double wall_ms = 0.0;
    double peak_ws_mib = 0.0;
    double mouse_ready_p50_ms = 0.0;
    double mouse_ready_p99_ms = 0.0;
    double mouse_commit_p50_ms = 0.0;
    double mouse_commit_p99_ms = 0.0;
    double elephant_ready_p99_ms = 0.0;
    uint32_t timeouts_handled = 0u;
    uint32_t committed_count = 0u;
    bool ordered_ok = false;
    uint64_t commit_hash = 0u;
};

// ---------------------------------------------------------------------------
// Baseline: Naive unbounded 4-thread FIFO deque + mutex/CV + naive reorder map
// ---------------------------------------------------------------------------
static PipelineMetrics run_naive_unbounded(const std::vector<ChunkSpec>& specs) {
    PipelineMetrics m{};
    m.mode = "naive_unbounded";

    std::vector<double> ready_ms(kNumChunks, 0.0);
    std::vector<double> commit_ms(kNumChunks, 0.0);
    std::vector<Chunk> completed(kNumChunks);
    std::vector<bool> present(kNumChunks, false);

    std::deque<uint32_t> queue;
    std::mutex mu;
    std::condition_variable cv;
    bool stop = false;
    uint32_t next_commit_ord = 0u;
    uint64_t buffered_bytes = 0u;
    uint64_t peak_ws_bytes = 0u;
    uint64_t commit_hash = 0u;
    uint32_t committed = 0u;
    bool ordered_ok = true;

    const auto t0 = Clock::now();
    // Enqueue entire burst without memory cap (simulates unbounded queue buffering).
    for (const auto& s : specs) {
        queue.push_back(s.ordinal);
        buffered_bytes += static_cast<uint64_t>(s.est_bytes);
    }
    peak_ws_bytes = buffered_bytes;

    auto worker = [&]() {
        for (;;) {
            uint32_t ord = 0u;
            {
                std::unique_lock<std::mutex> lk(mu);
                cv.wait(lk, [&]() { return stop || !queue.empty(); });
                if (queue.empty()) {
                    return;
                }
                ord = queue.front();
                queue.pop_front();
            }
            const ChunkSpec& spec = specs[ord];
            uint64_t cs = 0u;
            if (spec.is_outlier) {
                std::this_thread::sleep_for(std::chrono::milliseconds(kOutlierSleepMs));
                cs = kFallbackTag ^ static_cast<uint64_t>(ord);
            } else {
                cs = compute_spin_kernel(ord, spec.work_iters);
            }
            const double r_ms = elapsed_ms(t0, Clock::now());
            {
                std::lock_guard<std::mutex> lk(mu);
                ready_ms[ord] = r_ms;
                completed[ord] = Chunk{ord, cs, spec.is_outlier, true};
                present[ord] = true;
                while (next_commit_ord < kNumChunks && present[next_commit_ord]) {
                    const Chunk& ch = completed[next_commit_ord];
                    if (ch.ordinal != next_commit_ord) {
                        ordered_ok = false;
                    }
                    commit_ms[next_commit_ord] = elapsed_ms(t0, Clock::now());
                    if (!ch.timed_out) {
                        commit_hash = fold_hash(commit_hash, ch.ordinal, ch.checksum);
                    }
                    buffered_bytes -= static_cast<uint64_t>(specs[next_commit_ord].est_bytes);
                    ++committed;
                    ++next_commit_ord;
                }
            }
        }
    };

    std::vector<std::thread> threads;
    threads.reserve(kComputeThreads);
    for (uint32_t t = 0u; t < kComputeThreads; ++t) {
        threads.emplace_back(worker);
    }
    {
        std::lock_guard<std::mutex> lk(mu);
        stop = true;
    }
    cv.notify_all();
    for (auto& th : threads) {
        th.join();
    }

    m.wall_ms = elapsed_ms(t0, Clock::now());
    m.peak_ws_mib = static_cast<double>(peak_ws_bytes) / static_cast<double>(kMiB);
    m.timeouts_handled = 0u; // Naive baseline has no timeout cancellation; sleeps full 35 ms.
    m.committed_count = committed;
    m.ordered_ok = ordered_ok && (committed == kNumChunks);
    m.commit_hash = commit_hash;

    std::vector<double> m_ready, m_commit, e_ready;
    for (const auto& s : specs) {
        if (s.is_elephant) {
            e_ready.push_back(ready_ms[s.ordinal]);
        } else {
            m_ready.push_back(ready_ms[s.ordinal]);
            m_commit.push_back(commit_ms[s.ordinal]);
        }
    }
    m.mouse_ready_p50_ms = percentile(m_ready, 0.50);
    m.mouse_ready_p99_ms = percentile(m_ready, 0.99);
    m.mouse_commit_p50_ms = percentile(m_commit, 0.50);
    m.mouse_commit_p99_ms = percentile(m_commit, 0.99);
    m.elephant_ready_p99_ms = percentile(e_ready, 0.99);
    return m;
}

// ---------------------------------------------------------------------------
// Sluice Flagship 5-Stage Pipeline
// ---------------------------------------------------------------------------
struct SluiceRunState {
    const std::vector<ChunkSpec>* specs = nullptr;
    Clock::time_point t0{};
    Chunk slab[kNumChunks]{};
    std::unique_ptr<Chunk, PoolDeleter> consumer_owned[kNumChunks]{};
    std::atomic<double> ready_ms[kNumChunks]{};
    double commit_ms[kNumChunks]{};
    std::atomic<int64_t> active_bytes{0};
    std::atomic<int64_t> peak_active_bytes{0};
    std::atomic<uint32_t> timeouts_handled{0u};
    uint32_t expected_ord = 0u;
    uint32_t committed_count = 0u;
    bool ordered_ok = true;
    uint64_t commit_hash = 0u;
};

static void record_peak_bytes(SluiceRunState& st, int64_t val) noexcept {
    int64_t cur = st.peak_active_bytes.load(std::memory_order_relaxed);
    while (val > cur &&
           !st.peak_active_bytes.compare_exchange_weak(
               cur, val, std::memory_order_relaxed, std::memory_order_relaxed)) {}
}

static Task<Expected<uint64_t, Error>> compute_chunk(std::allocator_arg_t,
                                                     FlagshipPool&,
                                                     EngineScheduler sched,
                                                     const ChunkSpec& spec) noexcept {
    const CoroEnv& cenv = co_await coro::current_env();
    if (spec.is_outlier) {
        const Status st = co_await coro::sleep_for(
            sched, DurationMs::from_ms(kOutlierSleepMs), cenv.cancel);
        if (!st) {
            co_return st.error();
        }
        co_return Expected<uint64_t, Error>(kFallbackTag ^ static_cast<uint64_t>(spec.ordinal));
    }
    co_return Expected<uint64_t, Error>(compute_spin_kernel(spec.ordinal, spec.work_iters));
}

static StatusTask flagship_chunk_worker(std::allocator_arg_t,
                                        FlagshipPool& pool,
                                        EngineScheduler sched,
                                        ByteGate& gate,
                                        TokenResourceLane& lane,
                                        CoroCqDispatcher& cq_disp,
                                        ManualPullSession<Chunk, PoolDeleter>& session,
                                        SluiceRunState& st,
                                        uint32_t ord) noexcept {
    const CoroEnv& env = co_await coro::current_env();
    const ChunkSpec& spec = (*st.specs)[ord];
    const LaneClass cls = spec.is_elephant ? LaneClass::slow : LaneClass::fast;

    // Stage 1: Memory-capped admission via ByteGate (fast_reserve bypasses elephant HoL).
    auto lease_res = co_await coro::acquire(
        gate, cls, spec.est_bytes, sched, OpAttrs{}, env.cancel, ord, env.group);
    Lease lease = co_await coro::unwrap(std::move(lease_res));

    const int64_t live = st.active_bytes.fetch_add(spec.est_bytes, std::memory_order_acq_rel) + spec.est_bytes;
    record_peak_bytes(st, live);

    // Stage 2: Bounded critical section via TokenResourceLane (permits=3, fast_reserve=1).
    auto permit_res = co_await coro::acquire_permit(
        lane, cq_disp, cls, OpAttrs{}, env.cancel, ord, env.group);
    auto permit = co_await coro::unwrap(std::move(permit_res));

    // Stage 3: Timeout-guarded coroutine work using SLUICE_1.7 Engine timer backend.
    auto comp_res = co_await with_timeout(
        sched,
        DurationMs::from_ms(kTimeoutMs),
        compute_chunk(std::allocator_arg, pool, sched, spec),
        env.cancel);

    uint64_t checksum = 0u;
    bool timed_out = false;
    if (comp_res.has_value()) {
        checksum = *comp_res;
    } else if (comp_res.error() == Error::timeout) {
        timed_out = true;
        checksum = kFallbackTag ^ static_cast<uint64_t>(ord);
        st.timeouts_handled.fetch_add(1u, std::memory_order_relaxed);
    } else {
        st.active_bytes.fetch_sub(spec.est_bytes, std::memory_order_acq_rel);
        (void)permit.reset();
        (void)lease.reset();
        co_return comp_res.error();
    }

    st.ready_ms[ord].store(elapsed_ms(st.t0, Clock::now()), std::memory_order_release);

    // Release permit & ByteGate lease BEFORE Stage 4 reorder submission (prevents hold-and-wait deadlock).
    (void)permit.reset();
    st.active_bytes.fetch_sub(spec.est_bytes, std::memory_order_acq_rel);
    check(lease.reset().has_value(), "Lease::reset");

    // Stage 4: Zero-copy handoff into ManualPullSession over fixed Chunk[24] slab.
    Chunk& ch = st.slab[ord];
    ch.ordinal = ord;
    ch.checksum = checksum;
    ch.timed_out = timed_out;
    ch.owned_by_sink = false;
    std::unique_ptr<Chunk, PoolDeleter> ptr(&ch);

    for (;;) {
        const Status sub_st = session.try_submit(ord, ptr);
        if (sub_st.has_value()) {
            break;
        }
        if (sub_st.error() != Error::busy) {
            co_return sub_st;
        }
        // Reorder window momentarily full; yield cleanly on SLUICE_1.7 timer without starving workers.
        const Status nap_st = co_await coro::sleep_for(sched, DurationMs::from_ms(1u), env.cancel);
        if (!nap_st) {
            co_return nap_st;
        }
    }
    co_return Status::ok();
}

static StatusTask flagship_pipeline_root(std::allocator_arg_t,
                                         FlagshipPool& pool,
                                         Engine& eng,
                                         ByteGate& gate,
                                         TokenResourceLane& lane,
                                         CoroCqDispatcher& cq_disp,
                                         TaskGroup& group,
                                         ManualPullSession<Chunk, PoolDeleter>& session,
                                         SluiceRunState& st) noexcept {
    const EngineScheduler sched(eng, Priority::p1_compute, LaneClass::fast);
    ScopeSlot<Status> slots[kNumChunks]{};
    CoroScope<Status> scope(
        Span<ScopeSlot<Status>>(slots, kNumChunks),
        cq_disp,
        sched,
        GroupPolicy::collect_all,
        CancelToken{},
        &group);

    Status first_spawn_err = Status::ok();
    for (uint32_t i = 0u; i < kNumChunks; ++i) {
        const Status sp = scope.spawn(
            i,
            flagship_chunk_worker(
                std::allocator_arg, pool, sched, gate, lane, cq_disp, session, st, i));
        if (!sp && first_spawn_err.has_value()) {
            first_spawn_err = sp;
            break;
        }
    }
    const Status join_st = co_await scope.join();
    if (!first_spawn_err) {
        co_return first_spawn_err;
    }
    co_return join_st;
}

static const char* prim_name(uint8_t p) noexcept {
    switch (p) {
    case SLC_TRACE_PRIM_ENGINE:    return "Engine";
    case SLC_TRACE_PRIM_GATE:      return "ByteGate";
    case SLC_TRACE_PRIM_LANE:      return "ResourceLane";
    case SLC_TRACE_PRIM_COMMITTER: return "OrderedCommitter";
    case SLC_TRACE_PRIM_GROUP:     return "TaskGroup";
    case SLC_TRACE_PRIM_TIMER:     return "TimerHeap";
    default:                       return "Unknown";
    }
}

static const char* kind_name(uint8_t k) noexcept {
    switch (k) {
    case SLC_TRACE_EV_ENQUEUED:       return "ENQUEUED";
    case SLC_TRACE_EV_RUNNABLE:       return "RUNNABLE";
    case SLC_TRACE_EV_STARTED:        return "STARTED";
    case SLC_TRACE_EV_FINISHED:       return "FINISHED";
    case SLC_TRACE_EV_WAITING:        return "WAITING";
    case SLC_TRACE_EV_WOKEN:          return "WOKEN";
    case SLC_TRACE_EV_CANCEL_TRIGGER: return "CANCEL_TRIGGER";
    case SLC_TRACE_EV_CANCELLED:      return "CANCELLED";
    case SLC_TRACE_EV_FAST_GRANT:     return "FAST_GRANT";
    default:                          return "UNKNOWN";
    }
}

static void write_chrome_trace_json(FILE* out,
                                    const std::vector<slc_trace_event_t>& events,
                                    uint64_t dropped_total,
                                    uint64_t transient_gap_count) noexcept {
    std::fprintf(
        out,
        "{\"sluiceMeta\":{\"schema_version\":1,\"dropped_total\":%" PRIu64
        ",\"transient_gap_count\":%" PRIu64
        ",\"ring_capacity\":%u,\"trace_mask\":%u},\"traceEvents\":[",
        dropped_total,
        transient_gap_count,
        kRingCapacity,
        static_cast<unsigned>(TraceMask::all));
    for (std::size_t i = 0u; i < events.size(); ++i) {
        const slc_trace_event_t& e = events[i];
        const double ts_us = static_cast<double>(e.ts_ns) / 1000.0;
        std::fprintf(
            out,
            "%s{\"name\":\"%s:%s\",\"cat\":\"%s\",\"ph\":\"i\",\"s\":\"t\","
            "\"ts\":%.3f,\"pid\":1,\"tid\":%u,"
            "\"args\":{\"seq\":%" PRIu64 ",\"ts_ns\":%" PRIu64
            ",\"ticket\":%" PRIu64 ",\"cause\":%" PRIu64
            ",\"trace_id\":%" PRIu64 ",\"group\":%u,\"ord\":%u"
            ",\"status\":%d,\"wait_reason\":%u,\"wake_reason\":%u"
            ",\"cancel_source\":%u,\"lane_cls\":%u,\"prio\":%u,\"flags\":%u}}",
            (i == 0u ? "" : ","),
            prim_name(e.primitive),
            kind_name(e.kind),
            prim_name(e.primitive),
            ts_us,
            e.obj_id,
            e.event_seq,
            e.ts_ns,
            e.ticket_id,
            e.cause_id,
            e.trace_id,
            e.group_id,
            e.ordinal,
            static_cast<int>(e.status_code),
            static_cast<unsigned>(e.wait_reason),
            static_cast<unsigned>(e.wake_reason),
            static_cast<unsigned>(e.cancel_source),
            static_cast<unsigned>(e.lane_cls),
            static_cast<unsigned>(e.prio),
            static_cast<unsigned>(e.flags));
    }
    std::fprintf(out, "]}\n");
}

struct SluiceDiagnostics {
    EngineLatency eng_lat{};
    GateStats gate_stats{};
    LatencyHist gate_wait_lat{};
    LaneStats lane_stats{};
    LaneLatency lane_lat{};
    CqStats cq_stats{};
    uint64_t dropped_total = 0u;
    uint64_t transient_gap_count = 0u;
    std::vector<slc_trace_event_t> trace_events;
};

static PipelineMetrics run_sluice_flagship(const std::vector<ChunkSpec>& specs,
                                           SluiceDiagnostics& diag) {
    PipelineMetrics m{};
    m.mode = "sluice_flagship";

    EngineConfig ecfg{};
    ecfg.compute_threads = kComputeThreads;
    ecfg.trace_ring_capacity = kRingCapacity;
    ecfg.trace_init_mask = TraceMask::all;
    ecfg.enable_latency_hist = true;
    auto eng_r = Engine::create(ecfg);
    check(eng_r.has_value(), "Engine::create");
    Engine eng = std::move(*eng_r);

    auto cq_r = CompletionQueue::create();
    check(cq_r.has_value(), "CompletionQueue::create");
    CompletionQueue cq = std::move(*cq_r);
    ScopedCqCloser cq_closer(cq, [](CqEvent&) noexcept {});

    CoroCqDispatcher cq_disp;
    check(cq_disp.init().has_value(), "CoroCqDispatcher::init");

    GateConfig gcfg{};
    gcfg.total_bytes = kGateTotalBytes;
    gcfg.fast_reserve_bytes = kGateFastReserve;
    gcfg.clamp_oversized = false;
    gcfg.enable_latency_hist = true;
    auto gate_r = ByteGate::create_ex(eng, gcfg);
    check(gate_r.has_value(), "ByteGate::create_ex");
    ByteGate gate = std::move(*gate_r);

    LaneConfig lcfg{};
    lcfg.capacity_k = kLanePermits;
    lcfg.fast_reserve_k = kLaneFastReserve;
    lcfg.enable_latency_hist = true;
    auto lane_r = TokenResourceLane::create_ex(eng, lcfg);
    check(lane_r.has_value(), "TokenResourceLane::create_ex");
    TokenResourceLane lane = std::move(*lane_r);

    SluiceRunState st{};
    st.specs = &specs;
    st.t0 = Clock::now();

    auto sink = [&](uint64_t ord, ArtifactHandoff<Chunk, PoolDeleter>& item) noexcept -> Status {
        check(item.has_value(), "ArtifactHandoff has value");
        if (ord != st.expected_ord) {
            st.ordered_ok = false;
            return Error::internal;
        }
        auto owned = item.take();
        owned->owned_by_sink = true;
        st.commit_ms[ord] = elapsed_ms(st.t0, Clock::now());
        if (!owned->timed_out) {
            st.commit_hash = fold_hash(st.commit_hash, owned->ordinal, owned->checksum);
        }
        st.consumer_owned[ord] = std::move(owned);
        ++st.expected_ord;
        ++st.committed_count;
        return Status::ok();
    };

    ManualPullSession<Chunk, PoolDeleter> session;
    ManualPullConfig mcfg{};
    mcfg.total_items = 0u;
    mcfg.max_reorder_window = kReorderWindow;
    check(session.start(eng, cq.ref(), mcfg, sink).has_value(), "session.start");

    auto sg_r = ScopedTaskGroup::create(
        eng, LaneClass::fast, 0u, ScopedGroupExitPolicy::seal_and_drain);
    check(sg_r.has_value(), "ScopedTaskGroup::create");
    ScopedTaskGroup sg = std::move(*sg_r);

    std::atomic<bool> driver_done{false};
    Status root_status = Status::ok();
    std::thread driver([&]() {
        root_status = coro::sync_wait(
            flagship_pipeline_root(
                std::allocator_arg, g_coro_pool, eng, gate, lane, cq_disp, sg.group(), session, st),
            cq_disp);
        driver_done.store(true, std::memory_order_release);
    });

    // Single-consumer drain loop on main thread while driver executes coroutines.
    CqEvent ev_buf[16]{};
    while (!driver_done.load(std::memory_order_acquire)) {
        auto dr = cq.drain(Span<CqEvent>(ev_buf, 16u));
        if (!dr.empty()) {
            for (std::size_t i = 0u; i < dr.size(); ++i) {
                (void)session.on_cq_event(dr.events[i]);
            }
            if (session.has_ready_pending()) {
                (void)session.drain_ready(kNumChunks);
            }
        } else {
            if (session.has_ready_pending()) {
                (void)session.drain_ready(kNumChunks);
            } else {
                std::this_thread::yield();
            }
        }
    }
    driver.join();
    check(root_status.has_value(), "flagship_pipeline_root status");

    // Strict shutdown order matching cxx17_raii_manual_pull_scope.cc:
    // sg.finish() -> session.finish(N) -> session.drain_ready(N) ->
    // session.retire_and_drain(cq) -> cq_closer.close_now() -> eng.close()
    auto me_r = sg.finish();
    check(me_r.has_value() && !me_r->has_error(), "ScopedTaskGroup::finish");

    check(session.finish(kNumChunks).has_value(), "session.finish");
    auto dr_final = session.drain_ready(kNumChunks);
    check(dr_final.status.has_value(), "session.drain_ready final");
    check(st.committed_count == kNumChunks && st.ordered_ok, "all 24 chunks committed in strict order");

    auto cq_stats_r = cq.ref().stats();
    check(cq_stats_r.has_value(), "cq.ref().stats()");
    diag.cq_stats = *cq_stats_r;

    check(session.retire_and_drain(cq, [](CqEvent&) noexcept {}).has_value(), "session.retire_and_drain");
    check(session.is_retired(), "session retired");

    auto cq_res = cq_closer.close_now();
    check(cq_res.status.has_value() && cq_res.unconsumed_resource_events == 0u, "cq close_now");

    for (uint32_t i = 0u; i < kNumChunks; ++i) {
        check(st.consumer_owned[i].get() == &st.slab[i] && st.slab[i].owned_by_sink, "handoff ownership");
        (void)st.consumer_owned[i].release();
    }

    m.wall_ms = elapsed_ms(st.t0, Clock::now());
    m.peak_ws_mib = static_cast<double>(st.peak_active_bytes.load(std::memory_order_relaxed)) /
                    static_cast<double>(kMiB);
    m.timeouts_handled = st.timeouts_handled.load(std::memory_order_relaxed);
    m.committed_count = st.committed_count;
    m.ordered_ok = st.ordered_ok;
    m.commit_hash = st.commit_hash;

    check(st.peak_active_bytes.load(std::memory_order_relaxed) <= kGateTotalBytes,
          "ByteGate peak working set <= 32 MiB");

    std::vector<double> m_ready, m_commit, e_ready;
    for (const auto& s : specs) {
        const double rm = st.ready_ms[s.ordinal].load(std::memory_order_acquire);
        if (s.is_elephant) {
            e_ready.push_back(rm);
        } else {
            m_ready.push_back(rm);
            m_commit.push_back(st.commit_ms[s.ordinal]);
        }
    }
    m.mouse_ready_p50_ms = percentile(m_ready, 0.50);
    m.mouse_ready_p99_ms = percentile(m_ready, 0.99);
    m.mouse_commit_p50_ms = percentile(m_commit, 0.50);
    m.mouse_commit_p99_ms = percentile(m_commit, 0.99);
    m.elephant_ready_p99_ms = percentile(e_ready, 0.99);

    // Stage 5: Collect Engine/Gate/Lane diagnostics and drain TraceRing before close.
    auto gs_r = gate.stats();
    check(gs_r.has_value(), "gate.stats()");
    diag.gate_stats = *gs_r;
    auto gwl_r = gate.wait_latency();
    check(gwl_r.has_value(), "gate.wait_latency()");
    diag.gate_wait_lat = *gwl_r;

    auto ls_r = lane.stats();
    check(ls_r.has_value(), "lane.stats()");
    diag.lane_stats = *ls_r;
    auto ll_r = lane.latency();
    check(ll_r.has_value(), "lane.latency()");
    diag.lane_lat = *ll_r;

    auto el_r = eng.latency();
    check(el_r.has_value(), "eng.latency()");
    diag.eng_lat = *el_r;

    slc_trace_event_t batch[256]{};
    for (;;) {
        auto tr = eng.drain_trace(Span<slc_trace_event_t>(batch, 256u));
        check(tr.has_value(), "eng.drain_trace()");
        if (tr->has_transient_gap()) {
            ++diag.transient_gap_count;
        }
        diag.dropped_total = tr->dropped_total;
        diag.trace_events.insert(diag.trace_events.end(), batch, batch + tr->count);
        if (!tr->has_more()) {
            break;
        }
    }

    check(lane.close().has_value(), "lane.close");
    check(gate.close().has_value(), "gate.close");
    check(cq_disp.shutdown().has_value(), "cq_disp.shutdown");
    check(eng.close().has_value(), "eng.close");
    return m;
}

static void print_markdown_report(FILE* out,
                                  const PipelineMetrics& naive,
                                  const PipelineMetrics& flagship,
                                  const SluiceDiagnostics& diag,
                                  bool hash_parity) noexcept {
    std::fprintf(
        out,
        "| Mode | Wall (ms) | Peak WS (MiB) | Mouse Ready P50/P99 (ms) | Mouse Commit P50/P99 (ms) | Elephant Ready P99 (ms) | Timeouts Handled | OrderedCommit | Hash Parity |\n"
        "| :--- | ---: | ---: | :---: | :---: | ---: | ---: | :---: | :---: |\n");
    auto row = [&](const PipelineMetrics& m, const char* parity) {
        std::fprintf(
            out,
            "| %s | %.2f | %.1f | %.2f / %.2f | %.2f / %.2f | %.2f | %u | %u/%u | %s |\n",
            m.mode.c_str(),
            m.wall_ms,
            m.peak_ws_mib,
            m.mouse_ready_p50_ms,
            m.mouse_ready_p99_ms,
            m.mouse_commit_p50_ms,
            m.mouse_commit_p99_ms,
            m.elephant_ready_p99_ms,
            m.timeouts_handled,
            m.committed_count,
            kNumChunks,
            parity);
    };
    row(naive, "baseline");
    row(flagship, hash_parity ? "OK" : "MISMATCH");

    std::fprintf(
        out,
        "\nSLUICE_1.7 Diagnostics:\n"
        "  Engine::latency() queue_wait P50/P99=%" PRIu64 "/%" PRIu64 " us (n=%" PRIu64
        "), exec P50/P99=%" PRIu64 "/%" PRIu64 " us (n=%" PRIu64 ")\n"
        "  CqStats posted=%" PRIu64 " popped=%" PRIu64 " dropped=%" PRIu64
        " wakes=%" PRIu64 " transient_empty=%" PRIu64
        " | TraceRing events=%zu dropped=%" PRIu64 "\n",
        hist_percentile_us(diag.eng_lat.queue_wait, 0.50),
        hist_percentile_us(diag.eng_lat.queue_wait, 0.99),
        diag.eng_lat.queue_wait.total_samples(),
        hist_percentile_us(diag.eng_lat.exec, 0.50),
        hist_percentile_us(diag.eng_lat.exec, 0.99),
        diag.eng_lat.exec.total_samples(),
        diag.cq_stats.posted_events,
        diag.cq_stats.popped_events,
        diag.cq_stats.dropped_events,
        diag.cq_stats.wake_count,
        diag.cq_stats.transient_empty_count,
        diag.trace_events.size(),
        diag.dropped_total);
}

} // namespace

int main(int argc, char** argv) {
    const char* json_path = nullptr;
    const char* export_dir = nullptr;
    for (int i = 1; i < argc; ++i) {
        if (std::strcmp(argv[i], "--json") == 0 && i + 1 < argc) {
            json_path = argv[++i];
        } else if (std::strcmp(argv[i], "--export-dir") == 0 && i + 1 < argc) {
            export_dir = argv[++i];
        } else if (std::strcmp(argv[i], "--help") == 0 || std::strcmp(argv[i], "-h") == 0) {
            std::printf("Usage: %s [--json <path|->] [--export-dir <dir>]\n", argv[0]);
            return 0;
        }
    }

    const uint64_t iters_per_us = calibrate_iters_per_us();
    const std::vector<ChunkSpec> specs = build_workload(iters_per_us);

    const PipelineMetrics naive = run_naive_unbounded(specs);
    SluiceDiagnostics diag{};
    const PipelineMetrics flagship = run_sluice_flagship(specs, diag);

    const bool hash_parity = (naive.commit_hash == flagship.commit_hash);
    check(naive.ordered_ok && flagship.ordered_ok, "ordered commit check");
    check(hash_parity, "commit hash parity between naive_unbounded and sluice_flagship");
    check(flagship.timeouts_handled >= 1u, "culprit #7 timeout triggered");
    check(!diag.trace_events.empty() && diag.dropped_total == 0u, "TraceRing non-empty and 0 drops");

    if (export_dir != nullptr) {
        std::error_code ec;
        std::filesystem::create_directories(export_dir, ec);
        check(!ec, "create --export-dir");

        const std::string trace_file = std::string(export_dir) + "/flagship_trace.json";
        FILE* tf = std::fopen(trace_file.c_str(), "wb");
        check(tf != nullptr, "open flagship_trace.json");
        write_chrome_trace_json(tf, diag.trace_events, diag.dropped_total, diag.transient_gap_count);
        std::fclose(tf);

        const std::string summary_file = std::string(export_dir) + "/flagship_summary.txt";
        FILE* sf = std::fopen(summary_file.c_str(), "wb");
        check(sf != nullptr, "open flagship_summary.txt");
        print_markdown_report(sf, naive, flagship, diag, hash_parity);
        std::fclose(sf);

#if SLUICE_FLAGSHIP_TELEMETRY_ACTIVE
        // Optional v0.10.0 direct in-process Sluice::telemetry hook:
        // When compiled with SLUICE_HAS_TELEMETRY and modules/telemetry is linked,
        // callers may emit Prometheus text exposition / .pftrace packets directly here.
        // Default builds stay protobuf/HTML-free and pipe flagship_trace.json to
        // tools/sluice_trace_analyze.py --html / --pftrace.
#endif
    }

    if (json_path != nullptr && std::strcmp(json_path, "-") == 0) {
        write_chrome_trace_json(stdout, diag.trace_events, diag.dropped_total, diag.transient_gap_count);
    } else {
        if (json_path != nullptr) {
            FILE* jf = std::fopen(json_path, "wb");
            check(jf != nullptr, "open --json output file");
            write_chrome_trace_json(jf, diag.trace_events, diag.dropped_total, diag.transient_gap_count);
            std::fclose(jf);
        }
        print_markdown_report(stdout, naive, flagship, diag, hash_parity);
    }

    return 0;
}
