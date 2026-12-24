// Unit, zero-alloc, and live closed-loop tests for HistogramDelta, AimdPolicy,
// GradientPolicy, AdaptiveLaneController, and AdaptiveGateController.

#include <sluice/control/adaptive.hpp>
#include <sluice/cxx/cq.hpp>
#include <sluice/cxx/engine.hpp>
#include <sluice/cxx/gate.hpp>
#include <sluice/cxx/lane.hpp>

#include <atomic>
#include <cmath>
#include <cstddef>
#include <cstdint>
#include <cstdio>
#include <cstdlib>
#include <cstring>
#include <new>
#include <thread>
#include <utility>

#define CHECK(cond)                                                               \
    do {                                                                          \
        if (!(cond)) {                                                            \
            std::fprintf(stderr, "CHECK FAILED %s:%d: %s\n",                      \
                         __FILE__, __LINE__, #cond);                              \
            std::abort();                                                         \
        }                                                                         \
    } while (0)

#if !defined(__SANITIZE_ADDRESS__) && !defined(__SANITIZE_THREAD__)
#  if defined(__has_feature)
#    if !__has_feature(address_sanitizer) && !__has_feature(thread_sanitizer)
#      define SLUICE_TEST_COUNT_NEW 1
#    endif
#  else
#    define SLUICE_TEST_COUNT_NEW 1
#  endif
#endif

#if defined(SLUICE_TEST_COUNT_NEW)
namespace {

std::atomic<uint64_t> g_alloc_count{0u};
std::atomic<uint8_t>  g_track_alloc{0u};

inline void* aligned_alloc_raw(std::size_t align, std::size_t sz) noexcept {
    const std::size_t actual_sz = sz ? sz : 1u;
#if defined(_WIN32)
    return _aligned_malloc(actual_sz, align);
#else
    void* p = nullptr;
    const std::size_t eff_align = (align < sizeof(void*)) ? sizeof(void*) : align;
    if (posix_memalign(&p, eff_align, actual_sz) != 0) {
        return nullptr;
    }
    return p;
#endif
}

inline void aligned_free_raw(void* p) noexcept {
#if defined(_WIN32)
    _aligned_free(p);
#else
    std::free(p);
#endif
}

} // namespace

void* operator new(std::size_t sz) {
    if (g_track_alloc.load(std::memory_order_relaxed) != 0u) {
        g_alloc_count.fetch_add(1u, std::memory_order_relaxed);
    }
    void* p = std::malloc(sz ? sz : 1u);
    if (!p) {
        std::abort();
    }
    return p;
}

void operator delete(void* p) noexcept { std::free(p); }
void operator delete(void* p, std::size_t) noexcept { std::free(p); }

#if defined(__cpp_aligned_new) && (__cpp_aligned_new >= 201606L)
void* operator new(std::size_t sz, std::align_val_t align) {
    if (g_track_alloc.load(std::memory_order_relaxed) != 0u) {
        g_alloc_count.fetch_add(1u, std::memory_order_relaxed);
    }
    void* p = aligned_alloc_raw(static_cast<std::size_t>(align), sz);
    if (!p) {
        std::abort();
    }
    return p;
}

void* operator new(std::size_t sz, std::align_val_t align, const std::nothrow_t&) noexcept {
    if (g_track_alloc.load(std::memory_order_relaxed) != 0u) {
        g_alloc_count.fetch_add(1u, std::memory_order_relaxed);
    }
    return aligned_alloc_raw(static_cast<std::size_t>(align), sz);
}

void operator delete(void* p, std::align_val_t) noexcept { aligned_free_raw(p); }
void operator delete(void* p, std::size_t, std::align_val_t) noexcept { aligned_free_raw(p); }
void operator delete(void* p, std::align_val_t, const std::nothrow_t&) noexcept {
    aligned_free_raw(p);
}
#endif
#endif

namespace {

struct AllocScope {
    AllocScope() noexcept {
#if defined(SLUICE_TEST_COUNT_NEW)
        g_alloc_count.store(0u, std::memory_order_relaxed);
        g_track_alloc.store(1u, std::memory_order_release);
#endif
    }
    ~AllocScope() noexcept {
#if defined(SLUICE_TEST_COUNT_NEW)
        g_track_alloc.store(0u, std::memory_order_release);
#endif
    }
    [[nodiscard]] uint64_t count() const noexcept {
#if defined(SLUICE_TEST_COUNT_NEW)
        return g_alloc_count.load(std::memory_order_acquire);
#else
        return 0u;
#endif
    }
};

using namespace sluice::control;
using namespace sluice::cxx;

[[nodiscard]] slc_latency_hist_t make_raw_hist() noexcept {
    slc_latency_hist_t h{};
    h.struct_size = static_cast<uint32_t>(sizeof(h));
    h.abi_version = SLC_LATENCY_HIST_ABI_VERSION;
    return h;
}

void sleep_us_busy_or_yield(uint64_t target_us) noexcept {
    const uint64_t start = slc_monotonic_now_ns();
    const uint64_t target_ns = target_us * 1000u;
    while ((slc_monotonic_now_ns() - start) < target_ns) {
        std::this_thread::yield();
    }
}

void test_histogram_delta() noexcept {
    // 1) Normal cumulative delta + intra-bucket linear interpolation.
    slc_latency_hist_t prev = make_raw_hist();
    prev.buckets[10] = 50u; // [512, 1024)
    prev.total_samples = 50u;
    prev.sum_us = 35000u;
    prev.max_us = 900u;

    slc_latency_hist_t cur = prev;
    // Add 100 samples:
    //   80 in bucket 10 [512, 1024)
    //   20 in bucket 11 [1024, 2048)
    cur.buckets[10] += 80u;
    cur.buckets[11] += 20u;
    cur.total_samples = 150u;
    cur.sum_us += 80u * 750u + 20u * 1500u; // +90,000 us => mean = 900 us
    cur.max_us = 1800u;

    const HistogramDelta d = HistogramDelta::diff(prev, cur);
    CHECK(d.count == 100u);
    CHECK(d.sum_us == 90000u);
    CHECK(d.max_us == 1800u);
    CHECK(std::fabs(d.mean_us() - 900.0) < 1e-6);

    // P50: rank 50 in bucket 10 [512, 1024), frac = 50/80 = 0.625 => 512 + 0.625*512 = 832.
    CHECK(std::fabs(d.p50_us() - 832.0) < 1e-6);
    // P90: rank 90 => 10/20 into bucket 11 [1024, 2048) => 1024 + 0.5*1024 = 1536.
    CHECK(std::fabs(d.p90_us() - 1536.0) < 1e-6);
    // P99: rank 99 => 19/20 into bucket 11 [1024, 2048) => 1024 + 0.95*1024 = 1996.8.
    CHECK(std::fabs(d.p99_us() - 1996.8) < 1e-6);

    // 2) Relaxed-atomic skew: bucket regression clamps to 0; count=0 forces sum=0, max=0.
    slc_latency_hist_t skewed = prev;
    skewed.buckets[10] = 40u; // regressed below prev=50
    skewed.sum_us = prev.sum_us + 9999u;
    skewed.max_us = prev.max_us + 500u;
    const HistogramDelta ds = HistogramDelta::diff(prev, skewed);
    CHECK(ds.empty());
    CHECK(ds.count == 0u);
    CHECK(ds.sum_us == 0u);
    CHECK(ds.max_us == 0u);
    CHECK(ds.mean_us() == 0.0);
    CHECK(ds.p99_us() == 0.0);

    // 3) Overflow bucket 23 [2^22, +inf).
    slc_latency_hist_t ov_prev = make_raw_hist();
    slc_latency_hist_t ov_cur = make_raw_hist();
    ov_cur.buckets[23] = 10u;
    ov_cur.total_samples = 10u;
    ov_cur.sum_us = 10u * 6'000'000u;
    ov_cur.max_us = 6'194'304u; // 2^22 + 2,000,000
    const HistogramDelta dv = HistogramDelta::diff(ov_prev, ov_cur);
    CHECK(std::fabs(dv.p50_us() - 5'194'304.0) < 1e-3);

    // Without new cumulative peak, overflow bucket returns conservative lower bound 2^22.
    ov_prev.max_us = ov_cur.max_us;
    const HistogramDelta dv2 = HistogramDelta::diff(ov_prev, ov_cur);
    CHECK(std::fabs(dv2.p50_us() - 4'194'304.0) < 1e-3);

    // 4) combine()
    const HistogramDelta comb = HistogramDelta::combine(d, dv2);
    CHECK(comb.count == 110u);
    CHECK(comb.bucket(10) == 80u);
    CHECK(comb.bucket(11) == 20u);
    CHECK(comb.bucket(23) == 10u);
}

void test_aimd_policy() noexcept {
    AimdConfig cfg{};
    cfg.target_latency_us = 1000.0;
    cfg.min_utilization = 0.5;
    cfg.min_samples = 10u;
    cfg.step_up = 2u;
    cfg.backoff_num = 3u;
    cfg.backoff_den = 4u;
    cfg.overload_threshold = 1u;
    AimdPolicy policy;
    CHECK(policy.init(cfg).has_value());

    PolicySample ps{};
    ps.min_limit = 2u;
    ps.max_limit = 16u;
    ps.current_limit = 8u;
    ps.sample_count = 20u;

    // Idle runaway guard: low utilization holds steady.
    ps.observed_latency_us = 100.0;
    ps.utilization = 0.2;
    CHECK(policy.compute(ps) == 8u);

    // Healthy & utilized: additive increase.
    ps.utilization = 0.8;
    CHECK(policy.compute(ps) == 10u);

    // Insufficient samples: holds steady.
    ps.sample_count = 5u;
    ps.observed_latency_us = 5000.0;
    CHECK(policy.compute(ps) == 8u);

    // Latency spike: multiplicative decrease.
    ps.sample_count = 20u;
    CHECK(policy.compute(ps) == 6u);

    // Overload triggers decrease even with few latency samples.
    ps.sample_count = 0u;
    ps.delta_overloaded = 1u;
    CHECK(policy.compute(ps) == 6u);

    // Deadline expiry triggers decrease and clamps at min_limit.
    ps.delta_overloaded = 0u;
    ps.delta_deadline_expired = 1u;
    ps.current_limit = 2u;
    CHECK(policy.compute(ps) == 2u);
}

void test_gradient_policy() noexcept {
    GradientConfig cfg{};
    cfg.ewma_short_alpha = 0.5;
    cfg.ewma_long_alpha = 0.05;
    cfg.long_rtt_drift = 1.01;
    cfg.smoothing = 0.5;
    cfg.min_gradient = 0.5;
    cfg.tolerance = 1.0;
    cfg.queue_headroom_scale = 1.0;
    cfg.min_samples = 4u;
    GradientPolicy policy;
    CHECK(policy.init(cfg).has_value());

    PolicySample ps{};
    ps.min_limit = 2u;
    ps.max_limit = 32u;
    ps.current_limit = 16u;
    ps.sample_count = 10u;
    ps.utilization = 0.9;
    ps.observed_latency_us = 100.0;

    // First sample anchors EWMAs.
    CHECK(policy.compute(ps) == 16u);
    CHECK(policy.initialized());
    CHECK(std::fabs(policy.short_rtt_us() - 100.0) < 1e-6);

    // Sudden 10x continuous latency spike pulls limit downward.
    ps.observed_latency_us = 1000.0;
    uint64_t lim = 16u;
    for (int i = 0; i < 6; ++i) {
        ps.current_limit = lim;
        lim = policy.compute(ps);
    }
    CHECK(lim < 16u);
    CHECK(lim >= 2u);

    // Permanent baseline shift: long_rtt_us drifts upward so limit stops collapsing.
    const double before_drift = policy.long_rtt_us();
    for (int i = 0; i < 30; ++i) {
        ps.current_limit = lim;
        lim = policy.compute(ps);
    }
    CHECK(policy.long_rtt_us() > before_drift);
}

void test_closed_loop_lane_and_zero_alloc() noexcept {
    EngineConfig ecfg{};
    ecfg.compute_threads = 2u;
    ecfg.enable_latency_hist = true;
    auto eng_res = Engine::create(ecfg);
    CHECK(eng_res.has_value());
    Engine eng = std::move(*eng_res);

    LaneConfig lcfg{};
    lcfg.capacity_k = 16u;
    lcfg.fast_reserve_k = 4u;
    lcfg.enable_latency_hist = true;
    auto lane_res = TokenResourceLane::create_ex(eng, lcfg);
    CHECK(lane_res.has_value());
    TokenResourceLane lane = std::move(*lane_res);

    // Start at limit = 8 of capacity 16.
    CHECK(lane.set_limit(8u, 2u).has_value());

    AimdConfig pcfg{};
    pcfg.target_latency_us = 500.0;
    pcfg.min_utilization = 0.0; // Allow step-up verification in single-thread test.
    pcfg.min_samples = 4u;
    pcfg.step_up = 2u;
    pcfg.backoff_num = 1u;
    pcfg.backoff_den = 2u;

    AdaptiveLaneConfig acfg{};
    acfg.min_limit = 2u;
    acfg.max_limit = 16u;
    acfg.fast_reserve_num = 1u;
    acfg.fast_reserve_den = 4u;
    acfg.min_interval_ns = 1000u;
    acfg.signal = LatencySignal::mean_us;

    AdaptiveLaneController<AimdPolicy> ctrl;
    CHECK(ctrl.init(lane.ref(), acfg, AimdPolicy(pcfg)).has_value());

    // Simulate latency spike: hold permits ~2500 us (> 500 us target).
    for (int i = 0; i < 6; ++i) {
        auto p = lane.try_acquire_permit(LaneClass::fast);
        CHECK(p.has_value());
        sleep_us_busy_or_yield(2500u);
        CHECK(p->reset().has_value());
    }

    uint32_t reduced_limit = 0u;
    {
        AllocScope alloc;
        auto step_res = ctrl.step(10'000u);
        CHECK(step_res.has_value());
        CHECK(step_res->applied);
        CHECK(step_res->prev_limit == 8u);
        CHECK(step_res->new_limit == 4u);
        CHECK(step_res->new_fast_reserve == 1u);
        CHECK(step_res->observed_latency_us > 500.0);
        reduced_limit = step_res->new_limit;

        // Debounce check inside min_interval_ns.
        auto deb = ctrl.step(10'500u);
        CHECK(deb.has_value());
        CHECK(deb->throttled);
        CHECK(!deb->applied);

        CHECK(alloc.count() == 0u);
    }

    auto ls_after_drop = lane.stats();
    CHECK(ls_after_drop.has_value());
    CHECK(ls_after_drop->active_limit_k == reduced_limit);

    // Recovery phase: fast zero-delay permits (< 500 us target).
    for (int i = 0; i < 8; ++i) {
        auto p = lane.try_acquire_permit(LaneClass::fast);
        CHECK(p.has_value());
        CHECK(p->reset().has_value());
    }

    {
        AllocScope alloc;
        auto up_res = ctrl.step(20'000u);
        CHECK(up_res.has_value());
        CHECK(up_res->applied);
        CHECK(up_res->prev_limit == 4u);
        CHECK(up_res->new_limit == 6u);
        CHECK(up_res->new_fast_reserve == 1u);
        CHECK(alloc.count() == 0u);
    }

    auto ls_after_up = lane.stats();
    CHECK(ls_after_up.has_value());
    CHECK(ls_after_up->active_limit_k == 6u);

    const AdaptiveControllerStats cstats = ctrl.stats();
    CHECK(cstats.current_limit == 6u);
    CHECK(cstats.prev_limit == 4u);
    CHECK(cstats.min_limit == 2u && cstats.max_limit == 16u);
    CHECK(cstats.fast_reserve == 1u);
    CHECK(cstats.total_steps == 2u);
    CHECK(cstats.total_applied == 2u);
    CHECK(cstats.total_increases == 1u && cstats.total_decreases == 1u);
    CHECK(cstats.total_throttled == 1u);

    // Also test driving ResourceLane::set_limit() from Engine::latency().
    AdaptiveLaneConfig eng_acfg = acfg;
    eng_acfg.engine = eng.ref();
    eng_acfg.use_engine_latency = true;
    AdaptiveLaneController<GradientPolicy> eng_ctrl;
    CHECK(eng_ctrl.init(lane.ref(), eng_acfg, GradientPolicy{}).has_value());

    // Post a few quick engine tasks to populate Engine::exec_latency().
    struct DoneCtx {
        std::atomic<uint32_t> done{0u};
    } dctx;
    TaskNode nodes[8];
    for (int i = 0; i < 8; ++i) {
        CHECK(eng.post_node_raw(
                  nodes[i],
                  Priority::p1_compute,
                  LaneClass::fast,
                  [](uint32_t, void*, void* ctx) noexcept {
                      static_cast<DoneCtx*>(ctx)->done.fetch_add(1u, std::memory_order_release);
                  },
                  &dctx)
                  .has_value());
    }
    while (dctx.done.load(std::memory_order_acquire) < 8u) {
        std::this_thread::yield();
    }
    auto estep = eng_ctrl.step(30'000u);
    CHECK(estep.has_value());
    CHECK(estep->new_limit >= eng_acfg.min_limit);
    CHECK(estep->new_limit <= eng_acfg.max_limit);
}

void test_closed_loop_gate_safety_floor() noexcept {
    EngineConfig ecfg{};
    ecfg.compute_threads = 2u;
    ecfg.enable_latency_hist = true;
    auto eng_res = Engine::create(ecfg);
    CHECK(eng_res.has_value());
    Engine eng = std::move(*eng_res);

    GateConfig gcfg{};
    gcfg.total_bytes = 64 * 1024;
    gcfg.fast_reserve_bytes = 16 * 1024;
    gcfg.clamp_oversized = false;
    gcfg.enable_latency_hist = true;
    auto gate_res = ByteGate::create_ex(eng, gcfg);
    CHECK(gate_res.has_value());
    ByteGate gate = std::move(*gate_res);

    // Reject invalid safety floors.
    AdaptiveGateConfig bad_cfg{};
    bad_cfg.min_budget_bytes = 0;
    bad_cfg.max_budget_bytes = 64 * 1024;
    AdaptiveGateController<AimdPolicy> bad_ctrl;
    CHECK(bad_ctrl.init(gate.ref(), bad_cfg).error() == Error::invalid_arg);

    bad_cfg.min_budget_bytes = 64 * 1024;
    bad_cfg.max_budget_bytes = 32 * 1024;
    CHECK(bad_ctrl.init(gate.ref(), bad_cfg).error() == Error::invalid_arg);

    constexpr int64_t kMinFloor = 32 * 1024;
    constexpr int64_t kMaxCap = 128 * 1024;
    AimdConfig pcfg{};
    pcfg.target_latency_us = 500.0;
    pcfg.min_utilization = 0.0;
    pcfg.min_samples = 4u;
    pcfg.step_up = 16 * 1024;
    pcfg.backoff_num = 1u;
    pcfg.backoff_den = 4u; // Aggressive shrink would drop 64KiB -> 16KiB without floor!

    AdaptiveGateConfig agcfg{};
    agcfg.min_budget_bytes = kMinFloor;
    agcfg.max_budget_bytes = kMaxCap;
    agcfg.fast_reserve_num = 1;
    agcfg.fast_reserve_den = 4;
    agcfg.signal = LatencySignal::mean_us;
    agcfg.include_wait_latency = true;
    agcfg.engine = eng.ref();
    agcfg.use_engine_exec_latency = true;

    AdaptiveGateController<AimdPolicy> ctrl;
    CHECK(ctrl.init(gate.ref(), agcfg, AimdPolicy(pcfg)).has_value());

    // Populate engine exec latency spike (> 500 us) + gate fast acquires.
    struct SlowCtx {
        std::atomic<uint32_t> done{0u};
    } sctx;
    TaskNode nodes[6];
    for (int i = 0; i < 6; ++i) {
        auto l = gate.try_acquire(LaneClass::fast, 8192);
        CHECK(l.has_value());
        CHECK(eng.post_node_raw(
                  nodes[i],
                  Priority::p1_compute,
                  LaneClass::fast,
                  [](uint32_t, void*, void* ctx) noexcept {
                      sleep_us_busy_or_yield(2500u);
                      static_cast<SlowCtx*>(ctx)->done.fetch_add(1u, std::memory_order_release);
                  },
                  &sctx)
                  .has_value());
    }
    while (sctx.done.load(std::memory_order_acquire) < 6u) {
        std::this_thread::yield();
    }

    // Step must clamp strictly at min_budget_bytes (32 KiB), NOT shrink to 16 KiB!
    {
        AllocScope alloc;
        auto down = ctrl.step(10'000u);
        CHECK(down.has_value());
        CHECK(down->applied);
        CHECK(down->prev_budget_bytes == 64 * 1024);
        CHECK(down->new_budget_bytes == kMinFloor);
        CHECK(down->new_fast_reserve_bytes == kMinFloor / 4);
        CHECK(alloc.count() == 0u);
    }

    auto gs = gate.stats();
    CHECK(gs.has_value());
    CHECK(gs->total_bytes == kMinFloor);

    // Recovery: quick acquires with zero wait delay expand budget upward.
    for (int i = 0; i < 8; ++i) {
        auto l = gate.try_acquire(LaneClass::fast, 8192);
        CHECK(l.has_value());
    }
    {
        AllocScope alloc;
        auto up = ctrl.step(20'000u);
        CHECK(up.has_value());
        CHECK(up->applied);
        CHECK(up->new_budget_bytes == kMinFloor + 16 * 1024);
        CHECK(alloc.count() == 0u);
    }
}

void test_wake_fn_context_guard() noexcept {
    EngineConfig ecfg{};
    ecfg.compute_threads = 1u;
    ecfg.enable_latency_hist = true;
    auto eng_res = Engine::create(ecfg);
    CHECK(eng_res.has_value());
    Engine eng = std::move(*eng_res);

    LaneConfig lcfg{};
    lcfg.capacity_k = 4u;
    lcfg.fast_reserve_k = 1u;
    lcfg.enable_latency_hist = true;
    auto lane_res = TokenResourceLane::create_ex(eng, lcfg);
    CHECK(lane_res.has_value());
    TokenResourceLane lane = std::move(*lane_res);

    GateConfig gcfg{};
    gcfg.total_bytes = 16 * 1024;
    gcfg.fast_reserve_bytes = 4 * 1024;
    gcfg.enable_latency_hist = true;
    auto gate_res = ByteGate::create_ex(eng, gcfg);
    CHECK(gate_res.has_value());
    ByteGate gate = std::move(*gate_res);

    AdaptiveLaneConfig acfg{};
    acfg.min_limit = 1u;
    acfg.max_limit = 4u;
    AdaptiveLaneController<AimdPolicy> lctrl;
    CHECK(lctrl.init(lane.ref(), acfg).has_value());

    AdaptiveGateConfig gacfg{};
    gacfg.min_budget_bytes = 4 * 1024;
    gacfg.max_budget_bytes = 16 * 1024;
    AdaptiveGateController<AimdPolicy> gctrl;
    CHECK(gctrl.init(gate.ref(), gacfg).has_value());

    struct WakeCtx {
        AdaptiveLaneController<AimdPolicy>* lctrl = nullptr;
        AdaptiveGateController<AimdPolicy>* gctrl = nullptr;
        std::atomic<int> called{0};
        std::atomic<bool> lane_blocked{false};
        std::atomic<bool> gate_blocked{false};
    } wctx;
    wctx.lctrl = &lctrl;
    wctx.gctrl = &gctrl;

    CqConfig cqcfg{};
    cqcfg.wake_ctx = &wctx;
    cqcfg.wake_fn = [](void* raw) noexcept {
        auto* ctx = static_cast<WakeCtx*>(raw);
        // Only slc_thread_context_flags() is legal inside wake_fn; step() checks
        // that FIRST and returns Error::would_deadlock before touching any handle.
        const auto lr = ctx->lctrl->step(1000u);
        const auto gr = ctx->gctrl->step(1000u);
        ctx->lane_blocked.store(!lr.has_value() && lr.error() == Error::would_deadlock,
                                std::memory_order_relaxed);
        ctx->gate_blocked.store(!gr.has_value() && gr.error() == Error::would_deadlock,
                                std::memory_order_relaxed);
        ctx->called.fetch_add(1, std::memory_order_release);
    };
    auto cq_res = CompletionQueue::create(cqcfg);
    CHECK(cq_res.has_value());
    CompletionQueue cq = std::move(*cq_res);

    CqNode node;
    CHECK(cq.post(node, nullptr, 1u).has_value());
    CHECK(wctx.called.load(std::memory_order_acquire) == 1);
    CHECK(wctx.lane_blocked.load(std::memory_order_relaxed));
    CHECK(wctx.gate_blocked.load(std::memory_order_relaxed));

    CqEvent evs[4]{};
    const auto drained = cq.drain(Span<CqEvent>(evs, 4u));
    CHECK(drained.events.size() == 1u);
}

void test_gradient_deadline_backoff_and_reinit() noexcept {
    // 1) Insufficient-sample deadline backoff before initialization MUST NOT set initialized_=true
    //    with 0 us RTT (which previously pinned long_rtt_us_ to 1 us forever).
    GradientConfig cfg{};
    cfg.ewma_short_alpha = 0.25;
    cfg.ewma_long_alpha = 0.05;
    cfg.smoothing = 0.5;
    cfg.min_gradient = 0.5;
    cfg.queue_headroom_scale = 4.0; // Large headroom to verify Issue #12 as well!
    cfg.min_samples = 8u;
    cfg.backoff_on_deadline_expired = true;

    GradientPolicy policy;
    CHECK(policy.init(cfg).has_value());

    PolicySample ps{};
    ps.min_limit = 2u;
    ps.max_limit = 32u;
    ps.current_limit = 16u;
    ps.sample_count = 1u; // < min_samples (8)
    ps.delta_deadline_expired = 1u;
    ps.observed_latency_us = 0.0;

    const uint64_t backed_off = policy.compute(ps);
    CHECK(backed_off == 8u);
    CHECK(!policy.initialized());

    // Next sufficient-sample call properly anchors short/long RTT to real 500 us (NOT 1 us!).
    ps.current_limit = backed_off;
    ps.sample_count = 10u;
    ps.delta_deadline_expired = 0u;
    ps.observed_latency_us = 500.0;
    CHECK(policy.compute(ps) == 8u);
    CHECK(policy.initialized());
    CHECK(std::fabs(policy.short_rtt_us() - 500.0) < 1e-6);
    CHECK(std::fabs(policy.long_rtt_us() - 500.0) < 1e-6);

    // 2) Deadline backoff with large queue_headroom_scale MUST NOT raise limit above current_limit.
    ps.current_limit = 4u;
    ps.sample_count = 10u;
    ps.delta_deadline_expired = 2u;
    ps.observed_latency_us = 500.0;
    const uint64_t after_deadline = policy.compute(ps);
    CHECK(after_deadline < 4u);
    CHECK(after_deadline >= 2u);

    // 3) Transactional re-init: failed AdaptiveLaneController/GateController::init() preserves prior state.
    EngineConfig ecfg{};
    ecfg.compute_threads = 1u;
    ecfg.enable_latency_hist = true;
    auto eng_res = Engine::create(ecfg);
    CHECK(eng_res.has_value());
    Engine eng = std::move(*eng_res);

    LaneConfig lcfg{};
    lcfg.capacity_k = 8u;
    lcfg.fast_reserve_k = 2u;
    lcfg.enable_latency_hist = true;
    auto lane_res = TokenResourceLane::create_ex(eng, lcfg);
    CHECK(lane_res.has_value());
    TokenResourceLane lane = std::move(*lane_res);

    AdaptiveLaneConfig good_lcfg{};
    good_lcfg.min_limit = 2u;
    good_lcfg.max_limit = 8u;
    AdaptiveLaneController<AimdPolicy> lctrl;
    CHECK(lctrl.init(lane.ref(), good_lcfg).has_value());
    CHECK(lctrl.valid());

    AdaptiveLaneConfig bad_lcfg = good_lcfg;
    bad_lcfg.use_engine_latency = true;
    bad_lcfg.engine = EngineRef{}; // invalid engine -> fails
    CHECK(!lctrl.init(lane.ref(), bad_lcfg).has_value());
    CHECK(lctrl.valid());
    CHECK(!lctrl.config().use_engine_latency);
    CHECK(lctrl.config().min_limit == 2u);
    CHECK(lctrl.config().max_limit == 8u);

    GateConfig gcfg{};
    gcfg.total_bytes = 4096;
    gcfg.fast_reserve_bytes = 1024;
    gcfg.enable_latency_hist = true;
    auto gate_res = ByteGate::create_ex(eng, gcfg);
    CHECK(gate_res.has_value());
    ByteGate gate = std::move(*gate_res);

    AdaptiveGateConfig good_gcfg{};
    good_gcfg.min_budget_bytes = 512;
    good_gcfg.max_budget_bytes = 4096;
    good_gcfg.include_wait_latency = true;
    AdaptiveGateController<AimdPolicy> gctrl;
    CHECK(gctrl.init(gate.ref(), good_gcfg).has_value());
    CHECK(gctrl.valid());

    AdaptiveGateConfig bad_gcfg = good_gcfg;
    bad_gcfg.include_wait_latency = false;
    bad_gcfg.use_engine_exec_latency = false;
    CHECK(!gctrl.init(gate.ref(), bad_gcfg).has_value());
    CHECK(gctrl.valid());
    CHECK(gctrl.config().include_wait_latency);
    CHECK(gctrl.config().min_budget_bytes == 512);
}

} // namespace

int main() {
    test_histogram_delta();
    test_aimd_policy();
    test_gradient_policy();
    test_gradient_deadline_backoff_and_reinit();
    test_closed_loop_lane_and_zero_alloc();
    test_closed_loop_gate_safety_floor();
    test_wake_fn_context_guard();
    std::printf("PASS: test_control_adaptive\n");
    return 0;
}
