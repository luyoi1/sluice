#include <sluice/telemetry.hpp>

#include <atomic>
#include <cstdio>
#include <cstdlib>
#include <cstring>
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
            std::fprintf(stderr, "FORBIDDEN HEAP ALLOC in test_telemetry_v130 (%llu)\n",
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

struct AlertCapture {
    int count = 0;
    sluice::telemetry::LiveAlertEvent last{};
};

void on_alert_cb(const sluice::telemetry::LiveAlertEvent& ev, void* ctx) noexcept {
    auto* cap = static_cast<AlertCapture*>(ctx);
    ++cap->count;
    cap->last = ev;
}

void test_live_trace_analyzer_zero_heap_and_flight_recorder() {
    slc_engine_options_t eopts{};
    CHECK(slc_engine_options_init(&eopts, sizeof(eopts)) == SLC_OK);
    eopts.compute_threads = 1u;
    eopts.trace_ring_capacity = 64u;
    eopts.trace_init_mask = SLC_TRACE_MASK_NONE;
    slc_engine_t eng = nullptr;
    CHECK(slc_engine_create(&eopts, &eng) == SLC_OK);

    sluice::telemetry::LiveAnalyzerConfig cfg{};
    cfg.hol_stall_threshold_ns = 10'000'000ULL; // 10ms
    cfg.wait_p99_threshold_ns = 20'000'000ULL;  // 20ms
    cfg.cancel_storm_threshold = 4u;

    static sluice::telemetry::LiveTraceAnalyzer<256u> analyzer;
    analyzer.reset();
    analyzer.set_config(cfg);

    AlertCapture cap{};
    sluice::telemetry::AlertHook hook{};
    hook.callback = &on_alert_cb;
    hook.user_ctx = &cap;
    hook.flight_recorder_engine = eng;
    hook.capture_trace_mask = SLC_TRACE_MASK_WAIT_DIAG;
    analyzer.set_alert_hook(hook);

    // 1) WaitReason P99 attribution (Gate budget wait = 5ms)
    slc_trace_event_t evs[10]{};
    evs[0].kind = SLC_TRACE_EV_WAITING;
    evs[0].primitive = SLC_TRACE_PRIM_GATE;
    evs[0].wait_reason = SLC_WAIT_REASON_GATE_BUDGET;
    evs[0].ticket_id = 101u;
    evs[0].ts_ns = 1'000'000ULL;

    evs[1].kind = SLC_TRACE_EV_WOKEN;
    evs[1].primitive = SLC_TRACE_PRIM_GATE;
    evs[1].ticket_id = 101u;
    evs[1].ts_ns = 6'000'000ULL; // 5ms wait

    // 2) OrderedCommitter HOL stall on ordinal=77, obj_id=42
    evs[2].kind = SLC_TRACE_EV_WAITING;
    evs[2].primitive = SLC_TRACE_PRIM_COMMITTER;
    evs[2].wait_reason = SLC_WAIT_REASON_COMMITTER_REORDER_GAP;
    evs[2].obj_id = 42u;
    evs[2].ordinal = 77u;
    evs[2].ticket_id = 202u;
    evs[2].ts_ns = 10'000'000ULL;

    // 3) Cancel storm on cause_id=9999 (4 events) advancing clock to 30ms (> 10ms HOL stall)
    for (int i = 0; i < 4; ++i) {
        evs[3 + i].kind = SLC_TRACE_EV_CANCELLED;
        evs[3 + i].cause_id = 9999u;
        evs[3 + i].ticket_id = static_cast<uint64_t>(300 + i);
        evs[3 + i].ts_ns = 30'000'000ULL + static_cast<uint64_t>(i) * 1000ULL;
    }

    {
        ZeroAllocGuard guard;
        CHECK(analyzer.ingest(evs, 7u) == 7u);

        const auto snap = analyzer.snapshot();
        CHECK(snap.events_processed == 7u);
        CHECK(snap.wait_reason_samples[SLC_WAIT_REASON_GATE_BUDGET] == 1u);
        CHECK(snap.wait_reason_p99_us[SLC_WAIT_REASON_GATE_BUDGET] >= 4500u);
        CHECK(snap.committer_hol.stalled);
        CHECK(snap.committer_hol.obj_id == 42u);
        CHECK(snap.committer_hol.ordinal == 77u);
        CHECK(snap.committer_hol.ticket_id == 202u);
        CHECK(snap.committer_hol.stall_ns >= 20'000'000ULL);
        CHECK(snap.committer_hol.blocked_waiters == 1u);
        CHECK(snap.cancel_storm_len >= 1u);
        CHECK(snap.cancel_storm_top[0].cause_id == 9999u);
        CHECK(snap.cancel_storm_top[0].count == 4u);
        CHECK(snap.alert_triggered);
        CHECK(cap.count == 1);
        CHECK((cap.last.reason_mask & static_cast<uint32_t>(sluice::telemetry::LiveAlertKind::hol_stall)) != 0u);
        CHECK((cap.last.reason_mask & static_cast<uint32_t>(sluice::telemetry::LiveAlertKind::cancel_storm)) != 0u);
    }

    // Flight-recorder auto-switched engine trace mask from NONE to WAIT_DIAG!
    uint32_t mask_after = 0u;
    CHECK(slc_engine_get_trace_mask(eng, &mask_after) == SLC_OK);
    CHECK(mask_after == SLC_TRACE_MASK_WAIT_DIAG);

    CHECK(slc_engine_destroy(eng, 5000u) == SLC_OK);
}

void test_fixed_wire_and_prom_and_otlp_and_pftrace() {
    // 1) FixedSpanWireWriter + OTLP ExponentialHistogram zero-heap encode
    uint8_t wire_buf[512]{};
    sluice::telemetry::FixedSpanWireWriter ww(wire_buf, sizeof(wire_buf));
    sluice::telemetry::HdrHistogram<3u, 36u> hdr;
    hdr.record(1000u);
    hdr.record(5000u);
    hdr.record(25000u);
    sluice::telemetry::encode_otlp_exponential_histogram_dp(ww, hdr, 100u, 200u);
    CHECK(ww.ok());
    CHECK(ww.size() > 0u);

    // Overflow safety
    uint8_t tiny[4]{};
    sluice::telemetry::FixedSpanWireWriter ww_small(tiny, sizeof(tiny));
    ww_small.write_fixed64(1u, 0x123456789ABCDEF0ULL);
    CHECK(ww_small.overflowed());

    // 2) SpanPrometheusWriter zero-heap exposition
    char prom_buf[256]{};
    sluice::telemetry::SpanPrometheusWriter pw(prom_buf, sizeof(prom_buf));
    pw.write_help_type("sluice_test_total", "Test counter.", "counter");
    pw.write_sample_u64("sluice_test_total", "lane", "fast", 42u);
    CHECK(pw.ok());
    CHECK(pw.view().find("sluice_test_total{lane=\"fast\"} 42\n") != std::string_view::npos);

    // 3) pftrace virtual track logical_tid uniqueness for Codel/Hedge/IpcRing/WFQ
    const uint32_t t_codel = sluice::telemetry::pftrace_detail::logical_tid(
        sluice::telemetry::pftrace_detail::kVirtualPrimCodel, 1u);
    const uint32_t t_hedge = sluice::telemetry::pftrace_detail::logical_tid(
        sluice::telemetry::pftrace_detail::kVirtualPrimHedge, 1u);
    const uint32_t t_ipc = sluice::telemetry::pftrace_detail::logical_tid(
        sluice::telemetry::pftrace_detail::kVirtualPrimIpcRing, 1u);
    const uint32_t t_wfq = sluice::telemetry::pftrace_detail::logical_tid(
        sluice::telemetry::pftrace_detail::kVirtualPrimWfq, 1u);
    CHECK(t_codel != t_hedge && t_hedge != t_ipc && t_ipc != t_wfq && t_codel != t_wfq);
}

} // namespace

int main() {
    test_live_trace_analyzer_zero_heap_and_flight_recorder();
    test_fixed_wire_and_prom_and_otlp_and_pftrace();

    if (g_failures != 0) {
        std::fprintf(stderr, "test_telemetry_v130: %d failure(s)\n", g_failures);
        return 1;
    }
    std::printf("test_telemetry_v130: ALL PASS\n");
    return 0;
}
