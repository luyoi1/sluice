#include <sluice/control.hpp>
#include <sluice/cxx/committer.hpp>
#include <sluice/cxx/engine.hpp>
#include <sluice/cxx/gate.hpp>
#include <sluice/cxx/lane.hpp>

#include <atomic>
#include <cstdio>
#include <cstdlib>
#include <new>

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
void* operator new[](std::size_t sz) {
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
void operator delete[](void* p) noexcept { std::free(p); }
void operator delete(void* p, std::size_t) noexcept { std::free(p); }
void operator delete[](void* p, std::size_t) noexcept { std::free(p); }
#endif

namespace {

struct ZeroAllocGuard {
    ZeroAllocGuard() noexcept {
#if defined(SLUICE_TEST_COUNT_NEW)
        g_alloc_count.store(0u, std::memory_order_relaxed);
        g_track_alloc.store(1u, std::memory_order_release);
#endif
    }
    ~ZeroAllocGuard() noexcept {
#if defined(SLUICE_TEST_COUNT_NEW)
        g_track_alloc.store(0u, std::memory_order_release);
        if (g_alloc_count.load(std::memory_order_acquire) != 0u) {
            std::fprintf(stderr, "FORBIDDEN HEAP ALLOC in test_control_v130 (%llu)\n",
                         static_cast<unsigned long long>(g_alloc_count.load()));
            std::abort();
        }
#endif
    }
};

int g_failures = 0;

#define CHECK(expr)                                                              \
    do {                                                                         \
        if (!(expr)) {                                                           \
            std::fprintf(stderr, "FAIL %s:%d: %s\n", __FILE__, __LINE__, #expr); \
            ++g_failures;                                                        \
        }                                                                        \
    } while (0)

void test_combine_mode_independent_sum() {
    slc_latency_hist_t w0{};
    slc_latency_hist_t w1{};
    // Bucket 10: [512, 1024) us -> 100 samples
    w1.buckets[10] = 100u;
    w1.total_samples = 100u;
    w1.sum_us = 100u * 768u;
    w1.max_us = 1000u;

    slc_latency_hist_t e0{};
    slc_latency_hist_t e1{};
    // Bucket 12: [2048, 4096) us -> 100 samples
    e1.buckets[12] = 100u;
    e1.total_samples = 100u;
    e1.sum_us = 100u * 3072u;
    e1.max_us = 4000u;

    const auto wd = sluice::control::HistogramDelta::diff(w0, w1);
    const auto ed = sluice::control::HistogramDelta::diff(e0, e1);

    uint64_t n_mix = 0u;
    const double mix_p99 = sluice::control::extract_combined_latency_signal(
        wd, ed, sluice::control::LatencySignal::p99_us,
        sluice::control::CombineMode::pooled_mix, n_mix);

    uint64_t n_sum = 0u;
    const double sum_p99 = sluice::control::extract_combined_latency_signal(
        wd, ed, sluice::control::LatencySignal::p99_us,
        sluice::control::CombineMode::independent_sum, n_sum);

    CHECK(n_mix == 200u);
    CHECK(n_sum == 100u);
    CHECK(sum_p99 > mix_p99);
    CHECK(sum_p99 >= wd.p99_us() + ed.p99_us() - 1.0);
}

void test_pid_policy_and_anti_windup() {
    sluice::control::PidConfig cfg{};
    cfg.initial_limit = 16u;
    cfg.min_limit = 2u;
    cfg.max_limit = 64u;
    cfg.target_latency_us = 5000.0;
    cfg.kp = 2.0;
    cfg.ki = 0.2;
    cfg.kd = 0.5;
    cfg.integral_clamp = 10.0;

    sluice::control::PidPolicy pid;
    CHECK(static_cast<bool>(pid.init(cfg)));
    CHECK(pid.limit() == 16u);

    // Sustained low latency -> limit grows smoothly, integral stays clamped <= 10.0.
    for (int i = 0; i < 40; ++i) {
        (void)pid.on_sample(1'000'000ULL, pid.limit(), false); // 1ms < 5ms target
    }
    CHECK(pid.limit() > 16u);
    CHECK(pid.limit() <= 64u);
    CHECK(pid.integral() <= 10.0001);

    // High latency + overload drop -> limit shrinks safely.
    const uint64_t peak = pid.limit();
    const uint64_t after_drop = pid.on_sample(20'000'000ULL, peak, true);
    CHECK(after_drop < peak);
    CHECK(after_drop >= cfg.min_limit);

    pid.reset(8u);
    CHECK(pid.limit() == 8u);
}

void test_committer_ingress_controller() {
    sluice::control::CommitterIngressConfig cfg{};
    cfg.fast_reserve_min = 4096u;
    cfg.fast_reserve_max = 65536u;
    cfg.stall_threshold_ns = 50'000'000ULL;
    cfg.window_high_water_permille = 750u;
    cfg.min_slow_scale_permille = 200u;

    auto res = sluice::control::CommitterIngressController::create(cfg);
    CHECK(static_cast<bool>(res));
    auto& ctrl = *res;

    // Healthy window at t=0
    auto d0 = ctrl.evaluate_raw(10u, 100u, 1u, 1'000'000ULL);
    CHECK(!d0.hol_stalled);
    CHECK(d0.slow_budget_scale_permille == 1000u);
    CHECK(d0.recommended_fast_reserve_bytes == 4096u);

    // Stalled next_commit_ord=1 for 80ms (> 50ms threshold)
    auto d1 = ctrl.evaluate_raw(50u, 100u, 1u, 81'000'000ULL);
    CHECK(d1.hol_stalled);
    CHECK(d1.stall_ns == 80'000'000ULL);
    CHECK(d1.slow_budget_scale_permille < 1000u);
    CHECK(d1.slow_budget_scale_permille >= cfg.min_slow_scale_permille);
    CHECK(d1.recommended_fast_reserve_bytes > 4096u);

    // Ordinal advances -> stall clears immediately
    auto d2 = ctrl.evaluate_raw(5u, 100u, 2u, 82'000'000ULL);
    CHECK(!d2.hol_stalled);
    CHECK(d2.stall_ns == 0u);
    CHECK(d2.slow_budget_scale_permille == 1000u);

    // Long idle period (pending_count == 0 for 200ms) followed by a new busy request must NOT false-trigger HOL
    auto d_idle = ctrl.evaluate_raw(0u, 100u, 2u, 300'000'000ULL);
    CHECK(!d_idle.hol_stalled);
    CHECK(d_idle.stall_ns == 0u);
    auto d_first_busy = ctrl.evaluate_raw(10u, 100u, 2u, 305'000'000ULL);
    CHECK(!d_first_busy.hol_stalled);
    CHECK(d_first_busy.stall_ns == 5'000'000ULL);
    CHECK(d_first_busy.slow_budget_scale_permille == 1000u);
}

void test_priority_load_shedder() {
    sluice::control::PriorityLoadShedderConfig cfg{};
    cfg.num_levels = 4u;
    cfg.target_ns = 8'000'000ULL;
    cfg.interval_ns = 80'000'000ULL;

    auto res = sluice::control::PriorityLoadShedder::create(cfg);
    CHECK(static_cast<bool>(res));
    auto& shedder = *res;

    // Level 3 (lowest criticality) has target = 2ms, interval = 20ms.
    // Level 0 (highest criticality) has target = 8ms, interval = 80ms.
    // At 5ms sojourn over 30ms: level 3 must shed while level 0 accepts!
    const auto d0_hi = shedder.on_dequeue(0u, 5'000'000ULL, 10'000'000ULL);
    const auto d1_hi = shedder.on_dequeue(0u, 5'000'000ULL, 40'000'000ULL);
    CHECK(d0_hi.action == sluice::control::ShedAction::accept);
    CHECK(d1_hi.action == sluice::control::ShedAction::accept);

    const auto d0_lo = shedder.on_dequeue(3u, 5'000'000ULL, 10'000'000ULL);
    const auto d1_lo = shedder.on_dequeue(3u, 5'000'000ULL, 35'000'000ULL);
    CHECK(d0_lo.action != sluice::control::ShedAction::shed);
    CHECK(d1_lo.action == sluice::control::ShedAction::shed);
    CHECK(d1_lo.dropping);

    const auto st = shedder.stats();
    CHECK(st.total_shed == 1u);
    CHECK(st.shed_by_level[3] == 1u);
    CHECK(st.shed_by_level[0] == 0u);
}

void test_tenant_concurrency_quota() {
    sluice::control::TenantConcurrencyQuota<8> q;
    CHECK(static_cast<bool>(q.init(4u, 4096u)));
    CHECK(static_cast<bool>(q.configure_tenant(0u, 2u, 2048u)));
    CHECK(static_cast<bool>(q.configure_tenant(1u, 3u, 3072u)));

    CHECK(q.try_acquire(0u, 1024u));
    CHECK(q.try_acquire(0u, 1024u));
    // Tenant 0 hit max_inflight=2
    CHECK(!q.try_acquire(0u, 512u));
    CHECK(q.tenant_stats(0u).rejected_requests == 1u);

    // Tenant 1 can still acquire up to global limit 4 / 4096B
    CHECK(q.try_acquire(1u, 1024u));
    CHECK(q.try_acquire(1u, 1024u));
    // Global limit 4 reached
    CHECK(!q.try_acquire(1u, 512u));

    q.release(0u, 1024u);
    q.release(0u, 1024u);
    q.release(1u, 1024u);
    q.release(1u, 1024u);
    CHECK(q.total_inflight() == 0u);
    CHECK(q.total_bytes() == 0u);
}

void test_adaptive_hedge_and_wfq_ex() {
    sluice::control::AdaptiveHedgeConfig hcfg{};
    hcfg.base.hedge_delay_ns = 10'000'000ULL;
    hcfg.min_hedge_delay_ns = 2'000'000ULL;
    hcfg.max_hedge_delay_ns = 100'000'000ULL;
    hcfg.ewma_alpha = 0.5;
    hcfg.min_samples = 1u;

    auto hres = sluice::control::AdaptiveHedgeController::create(hcfg);
    CHECK(static_cast<bool>(hres));
    auto& ah = *hres;
    const uint64_t next_delay = ah.update_p95_ns(30'000'000ULL);
    CHECK(next_delay == 20'000'000ULL);
    CHECK(ah.hedge_delay_ns() == 20'000'000ULL);

    sluice::control::FairQuotaConfig fcfg{};
    fcfg.total_units_per_sec = 100u;
    fcfg.shared_burst_units = 10u;
    fcfg.work_conserving = false;
    auto wfq = sluice::control::WeightedFairQuota<4>::create(fcfg);
    CHECK(static_cast<bool>(wfq));
    sluice::control::TenantQuotaConfig tcfg{};
    tcfg.weight = 1u;
    tcfg.guaranteed_units_per_sec = 100u;
    tcfg.max_burst_units = 10u;
    CHECK(static_cast<bool>(wfq->configure_tenant(0u, tcfg)));

    auto a0 = wfq->try_acquire_ex(0u, 10u, 1'000'000'000ULL);
    CHECK(a0.allowed && a0.retry_after_ns == 0u);

    auto a1 = wfq->try_acquire_ex(0u, 5u, 1'000'000'000ULL);
    CHECK(!a1.allowed);
    // 5 units at 100 units/s -> 50 ms = 50,000,000 ns
    CHECK(a1.retry_after_ns == 50'000'000ULL);
}

void test_adaptive_gate_quantum_normalization() {
    auto eng_res = sluice::cxx::Engine::create();
    CHECK(static_cast<bool>(eng_res));
    auto& eng = *eng_res;

    sluice::cxx::GateConfig gcfg{};
    gcfg.total_bytes = 64 * 1024;
    auto gate_res = sluice::cxx::ByteGate::create_ex(eng, gcfg);
    CHECK(static_cast<bool>(gate_res));
    auto& gate = *gate_res;

    sluice::control::AdaptiveGateConfig agcfg{};
    agcfg.min_budget_bytes = 16 * 1024;
    agcfg.max_budget_bytes = 128 * 1024;
    agcfg.unit_quantum_bytes = 4096;
    agcfg.include_wait_latency = true;
    agcfg.combine_mode = sluice::control::CombineMode::independent_sum;

    sluice::control::PidConfig pcfg{};
    pcfg.min_limit = 1u;
    pcfg.max_limit = 1024u;
    sluice::control::PidPolicy pid(pcfg);

    auto ctrl_res = sluice::control::AdaptiveGateController<sluice::control::PidPolicy>::create(
        gate.ref(), agcfg, pid);
    CHECK(static_cast<bool>(ctrl_res));
    auto step_res = ctrl_res->step(1'000'000ULL);
    CHECK(static_cast<bool>(step_res));
    CHECK(step_res->new_budget_bytes >= agcfg.min_budget_bytes);
    CHECK(step_res->new_budget_bytes <= agcfg.max_budget_bytes);
}

} // namespace

int main() {
    {
        ZeroAllocGuard guard;
        test_combine_mode_independent_sum();
        test_pid_policy_and_anti_windup();
        test_committer_ingress_controller();
        test_priority_load_shedder();
        test_tenant_concurrency_quota();
        test_adaptive_hedge_and_wfq_ex();
    }
    test_adaptive_gate_quantum_normalization();

    if (g_failures != 0) {
        std::fprintf(stderr, "test_control_v130: %d failure(s)\n", g_failures);
        return 1;
    }
    std::printf("test_control_v130: ALL PASS\n");
    return 0;
}
