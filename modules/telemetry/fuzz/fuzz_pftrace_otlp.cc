#include "fuzz_harness.h"

#include <sluice/sluice_c.h>
#include <sluice/telemetry/otlp.hpp>
#include <sluice/telemetry/pftrace.hpp>
#include <sluice/telemetry/prometheus.hpp>

#include <algorithm>
#include <cstdint>
#include <cstring>
#include <string>
#include <vector>

namespace {

using sluice_fuzz::FuzzContext;
using sluice_fuzz::FuzzCursor;

slc_trace_event_t make_fuzzed_event(FuzzCursor& cursor, uint64_t idx) noexcept {
    slc_trace_event_t ev{};
    if (cursor.chance_pct(35u)) {
        ev.event_seq = cursor.next_u64();
    } else {
        ev.event_seq = idx + 1u;
    }
    const uint32_t ts_mode = cursor.range_u32(0u, 3u);
    if (ts_mode == 0u) {
        ev.ts_ns = 1000u + idx * 10u;
    } else if (ts_mode == 1u) {
        ev.ts_ns = cursor.next_u64();
    } else if (ts_mode == 2u) {
        ev.ts_ns = UINT64_MAX - cursor.range_u32(0u, 32u);
    } else {
        ev.ts_ns = 0u;
    }
    ev.ticket_id = cursor.chance_pct(20u) ? 0u : cursor.range_u64(1u, 16u);
    ev.cause_id = cursor.chance_pct(40u) ? 0u : cursor.range_u64(1u, 8u);
    ev.trace_id = cursor.next_u64();
    ev.obj_id = cursor.range_u32(0u, 6u);
    ev.group_id = cursor.range_u32(0u, 4u);
    ev.ordinal = cursor.next_u32();
    ev.status_code = static_cast<slc_err_t>(cursor.range_i64(-20, 5));
    ev.kind = static_cast<uint8_t>(cursor.range_u32(0u, 15u));
    ev.primitive = static_cast<uint8_t>(cursor.chance_pct(15u) ? cursor.next_u8() : cursor.range_u32(0u, 8u));
    ev.wait_reason = static_cast<uint8_t>(cursor.range_u32(0u, 12u));
    ev.wake_reason = static_cast<uint8_t>(cursor.range_u32(0u, 12u));
    ev.cancel_source = static_cast<uint8_t>(cursor.range_u32(0u, 15u));
    ev.lane_cls = cursor.next_u8();
    ev.prio = cursor.next_u8();
    ev.flags = cursor.next_u8();
    return ev;
}

slc_latency_hist_t make_fuzzed_hist(FuzzCursor& cursor) noexcept {
    slc_latency_hist_t h{};
    h.struct_size = sizeof(h);
    h.abi_version = SLC_LATENCY_HIST_ABI_VERSION;
    h.total_samples = cursor.next_u64();
    h.sum_us = cursor.next_u64();
    h.max_us = cursor.next_u64();
    for (size_t i = 0u; i < SLC_LATENCY_BUCKETS; ++i) {
        h.buckets[i] = cursor.chance_pct(50u) ? cursor.range_u64(0u, 1000u) : cursor.next_u64();
    }
    return h;
}

void verify_truncated_copy(FuzzContext& ctx, const std::string& src) {
    static constexpr size_t kCaps[] = {0u, 1u, 7u, 64u, 4096u};
    for (size_t cap : kCaps) {
        std::vector<uint8_t> dst(cap + 16u, 0xCCu);
        const size_t n = std::min(src.size(), cap);
        if (n > 0u) {
            std::memcpy(dst.data(), src.data(), n);
        }
        for (size_t i = n; i < dst.size(); ++i) {
            FUZZ_CHECK(ctx, dst[i] == 0xCCu);
        }
    }
}

void run_fuzz(FuzzCursor& cursor, FuzzContext& ctx, uint64_t steps) {
    const size_t ev_count = static_cast<size_t>(
        cursor.range_u32(0u, cursor.from_libfuzzer_bytes() ? 32u : static_cast<uint32_t>(std::min<uint64_t>(steps, 64u))));
    std::vector<slc_trace_event_t> events;
    events.reserve(ev_count);

    sluice::telemetry::PftraceBuilder pb;
    sluice::telemetry::PftraceStreamWriter sw;
    for (size_t i = 0u; i < ev_count; ++i) {
        const slc_trace_event_t ev = make_fuzzed_event(cursor, static_cast<uint64_t>(i));
        events.push_back(ev);
        pb.add_event(ev);
        sw.record_trace_event(ev);
    }

    slc_gate_stats_t gs{};
    gs.struct_size = sizeof(gs);
    gs.abi_version = SLC_GATE_STATS_ABI_VERSION;
    gs.total_bytes = cursor.range_i64(0, 1048576);
    gs.fast_reserve_bytes = cursor.range_i64(0, gs.total_bytes);
    gs.used_bytes = cursor.range_i64(0, gs.total_bytes);
    gs.used_slow_bytes = cursor.range_i64(0, gs.used_bytes);
    gs.queued_bytes = cursor.range_i64(0, 1048576);
    gs.active_leases = cursor.range_u64(0u, 1000u);
    gs.queued_fast = cursor.range_u64(0u, 1000u);
    gs.queued_slow = cursor.range_u64(0u, 1000u);
    gs.total_grants = cursor.next_u64();
    gs.total_cancellations = cursor.next_u64();
    gs.fast_skips_observed = cursor.next_u64();
    gs.total_overloaded = cursor.next_u64();
    gs.total_deadline_expired = cursor.next_u64();

    slc_lane_stats_t ls{};
    ls.struct_size = sizeof(ls);
    ls.abi_version = SLC_LANE_STATS_ABI_VERSION;
    ls.capacity_k = cursor.range_u32(1u, 64u);
    ls.active_limit_k = cursor.range_u32(1u, ls.capacity_k);
    ls.fast_reserve_k = cursor.range_u32(0u, ls.active_limit_k);
    ls.active_permits = cursor.range_u32(0u, ls.capacity_k);
    ls.queued_fast = cursor.range_u64(0u, 1000u);
    ls.queued_slow = cursor.range_u64(0u, 1000u);
    ls.total_runs = cursor.next_u64();
    ls.total_cancellations = cursor.next_u64();
    ls.total_overloaded = cursor.next_u64();
    ls.total_deadline_expired = cursor.next_u64();

    slc_engine_stats_t es{};
    es.struct_size = sizeof(es);
    es.abi_version = SLC_ENGINE_STATS_ABI_VERSION;
    es.worker_count = cursor.range_u32(1u, 64u);
    es.closing = cursor.next_bool() ? 1u : 0u;
    es.active_tasks = cursor.next_u64();
    es.tracked_ops = cursor.next_u64();
    es.queued_p0 = cursor.next_u64();
    es.queued_p1_fast = cursor.next_u64();
    es.queued_p1_slow = cursor.next_u64();
    es.queued_p2_fast = cursor.next_u64();
    es.queued_p2_slow = cursor.next_u64();
    es.completed_tasks = cursor.next_u64();

    slc_cq_stats_t cqs{};
    cqs.struct_size = sizeof(cqs);
    cqs.abi_version = SLC_CQ_STATS_ABI_VERSION;
    cqs.closed = cursor.next_bool() ? 1u : 0u;
    cqs.active_bindings = cursor.next_u64();
    cqs.pending_events = cursor.next_u64();
    cqs.posted_events = cursor.next_u64();
    cqs.popped_events = cursor.next_u64();
    cqs.dropped_events = cursor.next_u64();
    cqs.wake_count = cursor.next_u64();
    cqs.transient_empty_count = cursor.next_u64();

    slc_committer_stats_t cs{};
    cs.struct_size = sizeof(cs);
    cs.abi_version = SLC_COMMITTER_STATS_ABI_VERSION;
    cs.window_size = cursor.range_u32(1u, 1024u);
    cs.buffered_items = cursor.range_u32(0u, cs.window_size);
    cs.failed = cursor.next_bool() ? 1u : 0u;
    cs.done = cursor.next_bool() ? 1u : 0u;
    cs.next_commit_ord_64 = cursor.next_u64();

    const uint64_t ts_sample = cursor.next_u64();
    pb.record_gate_stats(ts_sample, cursor.range_u32(1u, 4u), gs);
    pb.record_lane_stats(ts_sample, cursor.range_u32(1u, 4u), ls);
    sw.record_gate_stats(ts_sample, cursor.range_u32(1u, 4u), gs);
    sw.record_lane_stats(ts_sample, cursor.range_u32(1u, 4u), ls);

    const std::string pf_batch = pb.build();
    const std::string pf_stream = sw.take();
    verify_truncated_copy(ctx, pf_batch);
    verify_truncated_copy(ctx, pf_stream);

    sluice::telemetry::TelemetrySnapshot snap;
    snap.start_time_unix_ns = cursor.next_u64();
    snap.time_unix_ns = cursor.next_u64();
    snap.service_name = cursor.consume_string(24u);

    sluice::telemetry::TelemetrySnapshot::EngineEntry ee;
    ee.name = cursor.consume_string(16u);
    ee.stats = es;
    ee.has_latency = cursor.next_bool();
    if (ee.has_latency) {
        ee.latency.queue_wait = make_fuzzed_hist(cursor);
        ee.latency.exec = make_fuzzed_hist(cursor);
    }
    ee.has_trace_dropped = cursor.next_bool();
    ee.trace_dropped_events = cursor.next_u64();
    snap.engines.push_back(std::move(ee));

    sluice::telemetry::TelemetrySnapshot::GateEntry ge;
    ge.name = cursor.consume_string(16u);
    ge.stats = gs;
    ge.has_latency = cursor.next_bool();
    if (ge.has_latency) {
        ge.wait_hist = make_fuzzed_hist(cursor);
    }
    snap.gates.push_back(std::move(ge));

    sluice::telemetry::TelemetrySnapshot::LaneEntry le;
    le.name = cursor.consume_string(16u);
    le.stats = ls;
    le.has_latency = cursor.next_bool();
    if (le.has_latency) {
        le.latency.wait = make_fuzzed_hist(cursor);
        le.latency.exec = make_fuzzed_hist(cursor);
    }
    snap.lanes.push_back(std::move(le));

    snap.cqs.push_back({cursor.consume_string(16u), cqs});
    snap.committers.push_back({cursor.consume_string(16u), cs});

    const int64_t wall_offset = cursor.chance_pct(25u)
        ? 0
        : (cursor.chance_pct(25u)
               ? INT64_MIN
               : (cursor.chance_pct(25u) ? INT64_MAX : static_cast<int64_t>(cursor.next_u64())));

    const std::string otlp_m_pb = sluice::telemetry::encode_otlp_metrics_protobuf(snap);
    const std::string otlp_m_json = sluice::telemetry::format_otlp_metrics_json(snap);
    const std::string otlp_t_pb = sluice::telemetry::encode_otlp_traces_protobuf(
        events.data(), events.size(), snap.service_name, 0u, wall_offset);
    const std::string otlp_t_json = sluice::telemetry::format_otlp_traces_json(
        events.data(), events.size(), snap.service_name, 0u, wall_offset);
    const std::string prom = sluice::telemetry::format_prometheus(snap);

    FUZZ_CHECK(ctx, !otlp_m_pb.empty());
    FUZZ_CHECK(ctx, !otlp_m_json.empty());
    FUZZ_CHECK(ctx, !otlp_t_pb.empty());
    FUZZ_CHECK(ctx, !otlp_t_json.empty());
    FUZZ_CHECK(ctx, !prom.empty());

    verify_truncated_copy(ctx, otlp_m_pb);
    verify_truncated_copy(ctx, otlp_m_json);
    verify_truncated_copy(ctx, otlp_t_pb);
    verify_truncated_copy(ctx, otlp_t_json);
    verify_truncated_copy(ctx, prom);

    // Fuzz HdrHistogram + OTLP ExponentialHistogram encoder
    sluice::telemetry::HdrHistogram<> hdr;
    sluice::telemetry::HdrHistogram<> hdr2;
    const size_t sample_count = static_cast<size_t>(
        cursor.range_u32(0u, cursor.from_libfuzzer_bytes() ? 64u : 128u));
    for (size_t i = 0u; i < sample_count; ++i) {
        const uint32_t mode = cursor.range_u32(0u, 4u);
        uint64_t val = 0u;
        if (mode == 0u) {
            val = 0u;
        } else if (mode == 1u) {
            val = cursor.range_u64(1u, 1024u);
        } else if (mode == 2u) {
            val = cursor.range_u64(1025u, 1000000000ULL);
        } else if (mode == 3u) {
            val = UINT64_MAX - cursor.range_u32(0u, 16u);
        } else {
            val = cursor.next_u64();
        }
        if (cursor.chance_pct(20u)) {
            const uint64_t n = cursor.range_u64(0u, 8u);
            hdr.record_n(val, n);
        } else if (cursor.chance_pct(30u)) {
            hdr2.record(val);
        } else {
            hdr.record(val);
        }
    }
    hdr.merge(hdr2);
    const uint64_t p50 = hdr.p50();
    const uint64_t p99 = hdr.p99();
    const uint64_t p999 = hdr.percentile(0.999);
    FUZZ_CHECK(ctx, p50 <= p99 && p99 <= p999);

    const std::string exp_hist_pb = sluice::telemetry::encode_exponential_histogram(
        "sluice.fuzz.latency",
        "Fuzzed HdrHistogram exponential histogram",
        hdr,
        {{"service", snap.service_name}},
        "ns",
        snap.service_name,
        snap.start_time_unix_ns,
        snap.time_unix_ns);
    FUZZ_CHECK(ctx, !exp_hist_pb.empty());
    verify_truncated_copy(ctx, exp_hist_pb);
}

} // namespace

SLUICE_FUZZ_ENTRYPOINT("pftrace_otlp",
                       UINT64_C(0x9F72ACE000000001),
                       64u,
                       16u,
                       run_fuzz)
