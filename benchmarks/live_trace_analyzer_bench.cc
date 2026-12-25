#include <sluice/sluice_c.h>
#include <sluice/telemetry/live_analyzer.hpp>

#include <algorithm>
#include <cstdint>
#include <cstdio>
#include <cstdlib>
#include <cstring>
#include <vector>

extern "C" uint64_t sluice_test_malloc_calls() noexcept;
extern "C" uint64_t sluice_test_free_calls() noexcept;
extern "C" int sluice_test_alloc_interpose_active() noexcept;

namespace {

using namespace sluice::telemetry;

struct AlertCounter {
    uint64_t count = 0ULL;
    uint32_t last_reason_mask = 0u;
    uint64_t last_hol_ordinal = 0ULL;
    uint32_t last_hol_obj_id = 0u;
    uint64_t last_hol_stall_ns = 0ULL;
};

void on_live_alert(const LiveAlertEvent& ev, void* user_ctx) noexcept {
    auto* ac = static_cast<AlertCounter*>(user_ctx);
    ac->count += 1ULL;
    ac->last_reason_mask = ev.reason_mask;
    if (ev.hol.stalled) {
        ac->last_hol_ordinal = ev.hol.ordinal;
        ac->last_hol_obj_id = ev.hol.obj_id;
        ac->last_hol_stall_ns = ev.hol.stall_ns;
    }
}

slc_trace_event_t make_ev(
    uint64_t ts_ns,
    uint8_t kind,
    uint8_t primitive,
    uint8_t wait_reason,
    uint32_t obj_id,
    uint64_t ticket_id,
    uint32_t ordinal) noexcept {
    slc_trace_event_t ev{};
    ev.ts_ns = ts_ns;
    ev.kind = kind;
    ev.primitive = primitive;
    ev.wait_reason = wait_reason;
    ev.obj_id = obj_id;
    ev.ticket_id = ticket_id;
    ev.ordinal = ordinal;
    return ev;
}

} // namespace

int main(int argc, char** argv) {
    bool smoke = false;
    bool json = false;
    uint32_t total_events = 200000u;
    for (int i = 1; i < argc; ++i) {
        if (std::strcmp(argv[i], "--smoke") == 0) {
            smoke = true;
            total_events = 20000u;
        } else if (std::strcmp(argv[i], "--json") == 0) {
            json = true;
        } else if (std::strcmp(argv[i], "--events") == 0 && (i + 1) < argc) {
            total_events = static_cast<uint32_t>(std::max(1000UL, std::strtoul(argv[++i], nullptr, 10)));
        }
    }

    // Pre-build deterministic trace stream BEFORE alloc-interpose window.
    constexpr uint32_t kHolObjId = 7u;
    constexpr uint32_t kHolOrdinal = 4242u;
    constexpr uint64_t kHolTicket = 9000001ULL;
    constexpr uint64_t kBaseTs = 1'000'000'000ULL;
    constexpr uint32_t kBatchSize = 64u;

    std::vector<slc_trace_event_t> stream;
    stream.reserve(total_events + 16u);

    // Inject HOL stalled waiter near the start so it remains stalled past the 10ms threshold.
    stream.push_back(make_ev(
        kBaseTs,
        SLC_TRACE_EV_WAITING,
        SLC_TRACE_PRIM_COMMITTER,
        SLC_WAIT_REASON_COMMITTER_WINDOW,
        kHolObjId,
        kHolTicket,
        kHolOrdinal));
    // Add 3 blocked follower waiters on the same committer.
    for (uint32_t b = 1u; b <= 3u; ++b) {
        stream.push_back(make_ev(
            kBaseTs + 1000ULL * b,
            SLC_TRACE_EV_WAITING,
            SLC_TRACE_PRIM_COMMITTER,
            SLC_WAIT_REASON_COMMITTER_WINDOW,
            kHolObjId,
            kHolTicket + b,
            kHolOrdinal + b));
    }

    const uint32_t pairs = total_events / 2u;
    const uint64_t ts_step_ns = smoke ? 2000ULL : 200ULL;
    uint64_t ts = kBaseTs + 10'000ULL;
    for (uint32_t i = 0u; i < pairs; ++i) {
        const uint64_t tid = 1000ULL + static_cast<uint64_t>(i);
        const uint8_t reason = (i % 4u == 0u) ? SLC_WAIT_REASON_LANE_PERMIT : SLC_WAIT_REASON_GATE_BUDGET;
        const uint8_t prim = (reason == SLC_WAIT_REASON_LANE_PERMIT) ? SLC_TRACE_PRIM_LANE : SLC_TRACE_PRIM_GATE;
        const uint64_t wait_dur = 2000ULL + static_cast<uint64_t>((i % 64u) * 500ULL); // 2..33.5 us
        stream.push_back(make_ev(ts, SLC_TRACE_EV_WAITING, prim, reason, 1u, tid, i));
        ts += ts_step_ns; // advances virtual clock by ~20ms (> 10ms HOL threshold in both full & smoke)
        stream.push_back(make_ev(ts + wait_dur, SLC_TRACE_EV_WOKEN, prim, reason, 1u, tid, i));
    }

    LiveAnalyzerConfig cfg{};
    cfg.hol_stall_threshold_ns = 10'000'000ULL; // 10 ms
    cfg.wait_p99_threshold_ns = 0ULL;           // isolate HOL alert cleanly
    cfg.cancel_storm_threshold = 0u;

    LiveTraceAnalyzer<1024u> analyzer(cfg);
    AlertCounter ac{};
    AlertHook hook{};
    hook.callback = &on_live_alert;
    hook.user_ctx = &ac;
    hook.auto_arm_once = true;
    analyzer.set_alert_hook(hook);

    const int interpose = sluice_test_alloc_interpose_active();
    const uint64_t m0 = interpose ? sluice_test_malloc_calls() : 0ULL;
    const uint64_t f0 = interpose ? sluice_test_free_calls() : 0ULL;

    const uint64_t t0 = slc_monotonic_now_ns();
    std::size_t off = 0u;
    while (off < stream.size()) {
        const std::size_t n = std::min<std::size_t>(kBatchSize, stream.size() - off);
        (void)analyzer.ingest(stream.data() + off, n);
        off += n;
    }
    const LiveAnalysisSnapshot snap = analyzer.snapshot(ts + 50'000ULL);
    const uint64_t t1 = slc_monotonic_now_ns();

    const uint64_t m1 = interpose ? sluice_test_malloc_calls() : 0ULL;
    const uint64_t f1 = interpose ? sluice_test_free_calls() : 0ULL;

    const double secs = std::max(1e-9, static_cast<double>(t1 - t0) / 1e9);
    const double ev_per_s = static_cast<double>(stream.size()) / secs;
    const double ns_per_ev = static_cast<double>(t1 - t0) / static_cast<double>(stream.size());
    const uint64_t dm = (m1 >= m0) ? (m1 - m0) : 0ULL;
    const uint64_t df = (f1 >= f0) ? (f1 - f0) : 0ULL;

    const bool hol_ok = snap.committer_hol.stalled &&
                        snap.committer_hol.obj_id == kHolObjId &&
                        snap.committer_hol.ordinal == kHolOrdinal &&
                        ac.count >= 1ULL;
    const bool zero_alloc_ok = (!interpose) || (dm == 0ULL && df == 0ULL);
    const bool ok = hol_ok && zero_alloc_ok && (snap.events_processed == stream.size());

    if (json) {
        std::printf(
            "{\"benchmark\":\"live_trace_analyzer\",\"smoke\":%s,\"events\":%zu,"
            "\"elapsed_ms\":%.3f,\"events_per_s\":%.1f,\"ns_per_event\":%.2f,"
            "\"alloc_interpose_active\":%s,\"delta_malloc\":%llu,\"delta_free\":%llu,"
            "\"table_evictions\":%llu,\"alert_count\":%llu,\"alert_triggered\":%s,"
            "\"hol\":{\"stalled\":%s,\"obj_id\":%u,\"ordinal\":%llu,\"stall_ns\":%llu,\"blocked_waiters\":%llu},"
            "\"wait_p99_us\":{\"gate_budget\":%llu,\"lane_permit\":%llu},\"ok\":%s}\n",
            smoke ? "true" : "false",
            stream.size(),
            secs * 1000.0,
            ev_per_s,
            ns_per_ev,
            interpose ? "true" : "false",
            static_cast<unsigned long long>(dm),
            static_cast<unsigned long long>(df),
            static_cast<unsigned long long>(snap.table_evictions),
            static_cast<unsigned long long>(ac.count),
            snap.alert_triggered ? "true" : "false",
            snap.committer_hol.stalled ? "true" : "false",
            snap.committer_hol.obj_id,
            static_cast<unsigned long long>(snap.committer_hol.ordinal),
            static_cast<unsigned long long>(snap.committer_hol.stall_ns),
            static_cast<unsigned long long>(snap.committer_hol.blocked_waiters),
            static_cast<unsigned long long>(snap.wait_reason_p99_us[SLC_WAIT_REASON_GATE_BUDGET]),
            static_cast<unsigned long long>(snap.wait_reason_p99_us[SLC_WAIT_REASON_LANE_PERMIT]),
            ok ? "true" : "false");
    } else {
        std::printf(
            "LIVE_ANALYZER events=%zu elapsed=%.2fms rate=%.0f ev/s (%.1f ns/ev) "
            "dMalloc=%llu/%llu hol=(stalled=%d obj=%u ord=%llu waiters=%llu) alerts=%llu ok=%d\n",
            stream.size(), secs * 1000.0, ev_per_s, ns_per_ev,
            static_cast<unsigned long long>(dm), static_cast<unsigned long long>(df),
            snap.committer_hol.stalled ? 1 : 0,
            snap.committer_hol.obj_id,
            static_cast<unsigned long long>(snap.committer_hol.ordinal),
            static_cast<unsigned long long>(snap.committer_hol.blocked_waiters),
            static_cast<unsigned long long>(ac.count),
            ok ? 1 : 0);
    }
    return ok ? 0 : 1;
}
