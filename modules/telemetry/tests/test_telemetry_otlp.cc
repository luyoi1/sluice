#include <sluice/telemetry/otlp.hpp>

#include <sluice/sluice_c.h>

#include <cstdint>
#include <cstdio>
#include <cstdlib>
#include <cstring>
#include <string>
#include <vector>

#define SLC_TEL_CHECK(cond)                                                          \
    do {                                                                             \
        if (!(cond)) {                                                               \
            std::fprintf(stderr, "CHECK FAILED (%s:%d): %s\n", __FILE__, __LINE__,   \
                         #cond);                                                     \
            std::abort();                                                            \
        }                                                                            \
    } while (0)

namespace {

struct WireField {
    uint32_t field = 0u;
    uint32_t wt = 0u;
    uint64_t varint = 0u;
    uint64_t i64 = 0u;
    std::string bytes;
};

bool read_varint(const uint8_t*& p, const uint8_t* end, uint64_t& out) {
    out = 0u;
    unsigned shift = 0u;
    while (p < end) {
        const uint8_t b = *p++;
        out |= static_cast<uint64_t>(b & 0x7Fu) << shift;
        if ((b & 0x80u) == 0u) return true;
        shift += 7u;
        if (shift >= 70u) return false;
    }
    return false;
}

std::vector<WireField> decode_all(const std::string& data) {
    std::vector<WireField> fields;
    const uint8_t* p = reinterpret_cast<const uint8_t*>(data.data());
    const uint8_t* end = p + data.size();
    while (p < end) {
        uint64_t tag = 0u;
        SLC_TEL_CHECK(read_varint(p, end, tag));
        WireField wf;
        wf.field = static_cast<uint32_t>(tag >> 3u);
        wf.wt = static_cast<uint32_t>(tag & 0x7u);
        if (wf.wt == 0u) {
            SLC_TEL_CHECK(read_varint(p, end, wf.varint));
        } else if (wf.wt == 1u) {
            SLC_TEL_CHECK(static_cast<std::size_t>(end - p) >= 8u);
            uint64_t v = 0u;
            for (int i = 0; i < 8; ++i) {
                v |= static_cast<uint64_t>(p[i]) << (i * 8);
            }
            wf.i64 = v;
            p += 8u;
        } else if (wf.wt == 2u) {
            uint64_t len = 0u;
            SLC_TEL_CHECK(read_varint(p, end, len));
            SLC_TEL_CHECK(static_cast<std::size_t>(end - p) >= len);
            wf.bytes.assign(reinterpret_cast<const char*>(p), static_cast<std::size_t>(len));
            p += len;
        } else if (wf.wt == 5u) {
            SLC_TEL_CHECK(static_cast<std::size_t>(end - p) >= 4u);
            p += 4u;
        } else {
            std::fprintf(stderr, "SLC_TEL_CHECK failed: invalid protobuf wire type\n");
            std::abort();
        }
        fields.push_back(std::move(wf));
    }
    SLC_TEL_CHECK(p == end);
    return fields;
}

double bits_to_double(uint64_t bits) {
    double d = 0.0;
    std::memcpy(&d, &bits, sizeof(d));
    return d;
}

void test_otlp_metrics_json_and_protobuf() {
    sluice::telemetry::TelemetrySnapshot snap;
    snap.service_name = "sluice-test";
    snap.start_time_unix_ns = 1700000000000000000ULL;
    snap.time_unix_ns = 1700000005000000000ULL;

    sluice::telemetry::TelemetrySnapshot::GateEntry ge;
    ge.name = "mem";
    ge.stats.total_bytes = 4096;
    ge.stats.used_bytes = 1024;
    ge.stats.total_grants = 12u;
    ge.has_latency = true;
    ge.wait_hist.total_samples = 999u; // simulate relaxed race
    ge.wait_hist.sum_us = 300u;
    ge.wait_hist.max_us = 250u;
    ge.wait_hist.buckets[0] = 2u;
    ge.wait_hist.buckets[8] = 1u;
    snap.gates.push_back(ge);

    sluice::telemetry::TelemetrySnapshot::CqEntry ce;
    ce.name = "cq0";
    ce.stats.posted_events = 5u;
    ce.stats.popped_events = 4u;
    ce.stats.pending_events = 1u;
    snap.cqs.push_back(ce);

    // 1. JSON check (proto3-JSON stringified 64-bit ints)
    const std::string json = sluice::telemetry::format_otlp_metrics_json(snap);
    SLC_TEL_CHECK(json.find("\"startTimeUnixNano\":\"1700000000000000000\"") != std::string::npos);
    SLC_TEL_CHECK(json.find("\"timeUnixNano\":\"1700000005000000000\"") != std::string::npos);
    SLC_TEL_CHECK(json.find("\"asInt\":\"12\"") != std::string::npos);
    SLC_TEL_CHECK(json.find("\"count\":\"3\"") != std::string::npos);
    SLC_TEL_CHECK(json.find("\"max\":250") != std::string::npos);
    SLC_TEL_CHECK(json.find("\"aggregationTemporality\":2") != std::string::npos);
    SLC_TEL_CHECK(json.find("\"isMonotonic\":true") != std::string::npos);

    // 2. Protobuf wire check (verify exact field tags including HistogramDataPoint.max == 12!)
    const std::string pb = sluice::telemetry::encode_otlp_metrics_protobuf(snap);
    const auto req = decode_all(pb);
    SLC_TEL_CHECK(req.size() == 1u && req[0].field == 1u && req[0].wt == 2u); // resource_metrics=1

    const auto rm = decode_all(req[0].bytes);
    std::string sm_bytes;
    for (const auto& f : rm) {
        if (f.field == 2u) sm_bytes = f.bytes; // scope_metrics=2
    }
    SLC_TEL_CHECK(!sm_bytes.empty());

    const auto sm = decode_all(sm_bytes);
    bool saw_hist = false;
    bool saw_sum = false;
    for (const auto& f : sm) {
        if (f.field != 2u) continue; // metrics=2
        const auto m = decode_all(f.bytes);
        std::string mname;
        std::string hist_bytes;
        std::string sum_bytes;
        for (const auto& mf : m) {
            if (mf.field == 1u) mname = mf.bytes;
            if (mf.field == 7u) sum_bytes = mf.bytes;
            if (mf.field == 9u) hist_bytes = mf.bytes;
        }
        if (mname == "sluice.gate.grants") {
            SLC_TEL_CHECK(!sum_bytes.empty());
            saw_sum = true;
            const auto sw = decode_all(sum_bytes);
            bool has_temp = false, has_mono = false;
            for (const auto& sf : sw) {
                if (sf.field == 2u) { SLC_TEL_CHECK(sf.varint == 2u); has_temp = true; }
                if (sf.field == 3u) { SLC_TEL_CHECK(sf.varint == 1u); has_mono = true; }
            }
            SLC_TEL_CHECK(has_temp && has_mono);
        } else if (mname == "sluice.gate.wait_duration") {
            SLC_TEL_CHECK(!hist_bytes.empty());
            saw_hist = true;
            const auto hw = decode_all(hist_bytes);
            for (const auto& hf : hw) {
                if (hf.field == 1u) {
                    const auto dp = decode_all(hf.bytes);
                    uint64_t count = 0u;
                    double max_val = -1.0;
                    std::size_t bucket_bytes = 0u;
                    std::size_t bound_bytes = 0u;
                    for (const auto& dpf : dp) {
                        if (dpf.field == 4u) { SLC_TEL_CHECK(dpf.wt == 1u); count = dpf.i64; }
                        if (dpf.field == 6u) { SLC_TEL_CHECK(dpf.wt == 2u); bucket_bytes = dpf.bytes.size(); }
                        if (dpf.field == 7u) { SLC_TEL_CHECK(dpf.wt == 2u); bound_bytes = dpf.bytes.size(); }
                        if (dpf.field == 10u) {
                            std::fprintf(stderr, "SLC_TEL_CHECK failed: max must NOT be on field 10\n");
                            std::abort();
                        }
                        if (dpf.field == 12u) { SLC_TEL_CHECK(dpf.wt == 1u); max_val = bits_to_double(dpf.i64); }
                    }
                    SLC_TEL_CHECK(count == 3u);
                    SLC_TEL_CHECK(bucket_bytes == 24u * 8u);
                    SLC_TEL_CHECK(bound_bytes == 23u * 8u);
                    SLC_TEL_CHECK(max_val == 250.0);
                }
            }
        }
    }
    SLC_TEL_CHECK(saw_sum && saw_hist);
}

void test_otlp_traces_cause_links() {
    slc_trace_event_t evs[4]{};
    // Trigger
    evs[0].event_seq = 1u;
    evs[0].ts_ns = 1000u;
    evs[0].cause_id = 77u;
    evs[0].obj_id = 5u;
    evs[0].primitive = SLC_TRACE_PRIM_GROUP;
    evs[0].kind = SLC_TRACE_EV_CANCEL_TRIGGER;
    evs[0].cancel_source = SLC_CANCEL_SRC_GROUP_CANCEL_API;

    // Victim 1 wait start + cancel
    evs[1].event_seq = 2u;
    evs[1].ts_ns = 900u;
    evs[1].ticket_id = 10u;
    evs[1].obj_id = 2u;
    evs[1].primitive = SLC_TRACE_PRIM_GATE;
    evs[1].kind = SLC_TRACE_EV_WAITING;
    evs[1].wait_reason = SLC_WAIT_REASON_GATE_BUDGET;

    evs[2].event_seq = 3u;
    evs[2].ts_ns = 1200u;
    evs[2].ticket_id = 10u;
    evs[2].cause_id = 77u;
    evs[2].obj_id = 2u;
    evs[2].primitive = SLC_TRACE_PRIM_GATE;
    evs[2].kind = SLC_TRACE_EV_CANCELLED;
    evs[2].status_code = SLC_ERR_CANCELLED;

    // Victim 2 standalone cancel
    evs[3].event_seq = 4u;
    evs[3].ts_ns = 1300u;
    evs[3].ticket_id = 11u;
    evs[3].cause_id = 77u;
    evs[3].obj_id = 3u;
    evs[3].primitive = SLC_TRACE_PRIM_LANE;
    evs[3].kind = SLC_TRACE_EV_CANCELLED;
    evs[3].status_code = SLC_ERR_CANCELLED;

    const std::string json = sluice::telemetry::format_otlp_traces_json(evs, 4u);
    SLC_TEL_CHECK(json.find("\"resourceSpans\"") != std::string::npos);
    SLC_TEL_CHECK(json.find("\"links\":[{\"traceId\":") != std::string::npos);
    SLC_TEL_CHECK(json.find("cancel_cause") != std::string::npos);

    const std::string pb = sluice::telemetry::encode_otlp_traces_protobuf(evs, 4u);
    const auto req = decode_all(pb);
    SLC_TEL_CHECK(req.size() == 1u && req[0].field == 1u);
    const auto rs = decode_all(req[0].bytes);
    std::string ss_bytes;
    for (const auto& f : rs) {
        if (f.field == 2u) ss_bytes = f.bytes;
    }
    const auto ss = decode_all(ss_bytes);
    std::size_t total_spans = 0u;
    std::size_t total_links = 0u;
    std::string trigger_span_id;
    std::vector<std::string> link_span_ids;
    for (const auto& f : ss) {
        if (f.field != 2u) continue;
        ++total_spans;
        const auto sp = decode_all(f.bytes);
        std::string name, sid;
        for (const auto& sf : sp) {
            if (sf.field == 2u) sid = sf.bytes;
            if (sf.field == 5u) name = sf.bytes;
            if (sf.field == 13u) {
                ++total_links;
                const auto lnk = decode_all(sf.bytes);
                for (const auto& lf : lnk) {
                    if (lf.field == 2u) link_span_ids.push_back(lf.bytes);
                }
            }
        }
        if (name.find("CANCEL_TRIGGER") != std::string::npos) {
            trigger_span_id = sid;
        }
    }
    SLC_TEL_CHECK(total_spans == 3u);
    SLC_TEL_CHECK(total_links == 2u);
    SLC_TEL_CHECK(trigger_span_id.size() == 8u);
    for (const auto& lsid : link_span_ids) {
        SLC_TEL_CHECK(lsid == trigger_span_id);
    }
}

void test_wire_writer_self_aliasing() {
    sluice::telemetry::WireWriter w;
    // Populate beyond SSO so subsequent tag+varint appends can trigger reallocation.
    w.write_string(1u, "0123456789abcdef0123456789abcdef");
    const std::string snap1 = w.data();

    // Self-reference via write_message(field, w)
    w.write_message(2u, w);
    const auto f1 = decode_all(w.data());
    SLC_TEL_CHECK(f1.size() == 2u);
    SLC_TEL_CHECK(f1[1].field == 2u && f1[1].wt == 2u);
    SLC_TEL_CHECK(f1[1].bytes == snap1);

    // Self-reference via write_string(field, w.data())
    const std::string snap2 = w.data();
    w.write_string(3u, w.data());
    const auto f2 = decode_all(w.data());
    SLC_TEL_CHECK(f2.size() == 3u);
    SLC_TEL_CHECK(f2[2].field == 3u && f2[2].bytes == snap2);

    // Self-reference sub-slice via write_bytes
    const std::string sub = w.data().substr(4u, 16u);
    w.write_bytes(4u, w.data().data() + 4u, 16u);
    const auto f3 = decode_all(w.data());
    SLC_TEL_CHECK(f3.size() == 4u);
    SLC_TEL_CHECK(f3[3].field == 4u && f3[3].bytes == sub);

    // Self-reference via write_raw
    const std::string snap3 = w.data();
    w.write_raw(w.data().data(), w.size());
    SLC_TEL_CHECK(w.size() == snap3.size() * 2u);
    SLC_TEL_CHECK(w.data().substr(0u, snap3.size()) == snap3);
    SLC_TEL_CHECK(w.data().substr(snap3.size()) == snap3);
}

void test_otlp_bounds_version_committer_and_ids() {
    // 1) Verify inclusive bounds (2^i - 1 us) and scope version 0.12.0 in metrics JSON/Protobuf.
    sluice::telemetry::TelemetrySnapshot snap;
    snap.service_name = "sluice-ver";
    sluice::telemetry::TelemetrySnapshot::GateEntry ge;
    ge.name = "g0";
    ge.has_latency = true;
    ge.wait_hist.buckets[0] = 1u;
    snap.gates.push_back(ge);

    const std::string mjson = sluice::telemetry::format_otlp_metrics_json(snap);
    SLC_TEL_CHECK(mjson.find("\"version\":\"" SLUICE_TELEMETRY_SCOPE_VERSION "\"") != std::string::npos);
    SLC_TEL_CHECK(mjson.find("\"explicitBounds\":[0,1,3,7,") != std::string::npos);
    SLC_TEL_CHECK(mjson.find(",4194303]") != std::string::npos);

    // 2) OrderedCommitter CommitWindow vs CommitReorder pairing + ORD64 not used as business traceId.
    slc_trace_event_t comm[6]{};
    // CommitWindow: WAITING(WINDOW) -> WOKEN
    comm[0].event_seq = 10u;
    comm[0].ts_ns = 1000u;
    comm[0].primitive = SLC_TRACE_PRIM_COMMITTER;
    comm[0].obj_id = 7u;
    comm[0].ticket_id = 50u;
    comm[0].trace_id = 0x1234ULL;
    comm[0].flags = SLC_TRACE_FLAG_ORD64_IN_TRACE_ID;
    comm[0].kind = SLC_TRACE_EV_WAITING;
    comm[0].wait_reason = SLC_WAIT_REASON_COMMITTER_WINDOW;

    comm[1] = comm[0];
    comm[1].event_seq = 11u;
    comm[1].ts_ns = 1500u;
    comm[1].kind = SLC_TRACE_EV_WOKEN;
    comm[1].wait_reason = 0u;
    comm[1].wake_reason = SLC_WAKE_REASON_COMMITTER_ADVANCE;

    // CommitReorder: WAITING(REORDER_GAP) -> STARTED -> FINISHED (Exec)
    comm[2].event_seq = 12u;
    comm[2].ts_ns = 1600u;
    comm[2].primitive = SLC_TRACE_PRIM_COMMITTER;
    comm[2].obj_id = 7u;
    comm[2].ticket_id = 0u; // reorder gap may have ticket_id == 0
    comm[2].trace_id = 0x1234ULL;
    comm[2].flags = SLC_TRACE_FLAG_ORD64_IN_TRACE_ID;
    comm[2].kind = SLC_TRACE_EV_WAITING;
    comm[2].wait_reason = SLC_WAIT_REASON_COMMITTER_REORDER_GAP;

    comm[3] = comm[2];
    comm[3].event_seq = 13u;
    comm[3].ts_ns = 2000u;
    comm[3].ticket_id = 51u;
    comm[3].kind = SLC_TRACE_EV_STARTED;
    comm[3].wait_reason = 0u;

    comm[4] = comm[3];
    comm[4].event_seq = 14u;
    comm[4].ts_ns = 2500u;
    comm[4].kind = SLC_TRACE_EV_FINISHED;

    // Business trace_id event (without ORD64 flag)
    comm[5].event_seq = 15u;
    comm[5].ts_ns = 3000u;
    comm[5].primitive = SLC_TRACE_PRIM_GATE;
    comm[5].obj_id = 2u;
    comm[5].ticket_id = 60u;
    comm[5].trace_id = 0xDEADBEEFCAFEBABEULL;
    comm[5].cause_id = 99u;
    comm[5].kind = SLC_TRACE_EV_CANCELLED;

    const std::string tjson = sluice::telemetry::format_otlp_traces_json(comm, 6u);
    SLC_TEL_CHECK(tjson.find("\"version\":\"" SLUICE_TELEMETRY_SCOPE_VERSION "\"") != std::string::npos);
    SLC_TEL_CHECK(tjson.find("\"name\":\"CommitWindow\"") != std::string::npos);
    SLC_TEL_CHECK(tjson.find("\"name\":\"CommitReorder\"") != std::string::npos);
    SLC_TEL_CHECK(tjson.find("\"name\":\"Exec\"") != std::string::npos);
    // ORD64 ordinal 0x1234 MUST NOT appear as raw business traceId suffix 0000000000001234!
    SLC_TEL_CHECK(tjson.find("0000000000001234\"") == std::string::npos);
    // Real business trace_id MUST be preserved!
    SLC_TEL_CHECK(tjson.find("deadbeefcafebabe\"") != std::string::npos);

    // 3) Cross-batch span_id distinctness (different timestamps/seqs or different instance_salt).
    const std::string pb1 = sluice::telemetry::encode_otlp_traces_protobuf(comm, 5u, "sluice", 1u);
    const std::string pb2 = sluice::telemetry::encode_otlp_traces_protobuf(comm, 5u, "sluice", 2u);
    SLC_TEL_CHECK(pb1 != pb2);

    slc_trace_event_t comm_b2[2]{comm[0], comm[1]};
    comm_b2[0].event_seq = 110u;
    comm_b2[0].ts_ns = 11000u;
    comm_b2[1].event_seq = 111u;
    comm_b2[1].ts_ns = 11500u;
    const auto spans_a = sluice::telemetry::otlp_detail::build_trace_spans(comm, 2u);
    const auto spans_b = sluice::telemetry::otlp_detail::build_trace_spans(comm_b2, 2u);
    SLC_TEL_CHECK(spans_a.size() == 1u && spans_b.size() == 1u);
    SLC_TEL_CHECK(spans_a[0].span_id != spans_b[0].span_id);
    SLC_TEL_CHECK(spans_a[0].trace_id != spans_b[0].trace_id);
}

void test_otlp_wall_clock_offset_ns() {
    slc_trace_event_t evs[2]{};
    evs[0].event_seq = 1u;
    evs[0].ts_ns = 1000u;
    evs[0].primitive = SLC_TRACE_PRIM_GATE;
    evs[0].obj_id = 1u;
    evs[0].ticket_id = 10u;
    evs[0].kind = SLC_TRACE_EV_WAITING;
    evs[0].wait_reason = SLC_WAIT_REASON_GATE_BUDGET;

    evs[1] = evs[0];
    evs[1].event_seq = 2u;
    evs[1].ts_ns = 2500u;
    evs[1].kind = SLC_TRACE_EV_WOKEN;
    evs[1].wait_reason = 0u;
    evs[1].wake_reason = SLC_WAKE_REASON_GATE_RELEASE;

    // 1) Positive offset shifts monotonic ts_ns to Unix epoch ns
    constexpr int64_t kEpochOffset = 1700000000000000000LL;
    const std::string j_pos = sluice::telemetry::format_otlp_traces_json(
        evs, 2u, "sluice", 0u, kEpochOffset);
    SLC_TEL_CHECK(j_pos.find("\"startTimeUnixNano\":\"1700000000000001000\"") != std::string::npos);
    SLC_TEL_CHECK(j_pos.find("\"endTimeUnixNano\":\"1700000000000002500\"") != std::string::npos);

    const std::string pb_pos = sluice::telemetry::encode_otlp_traces_protobuf(
        evs, 2u, "sluice", 0u, kEpochOffset);
    const auto f_req = decode_all(pb_pos);
    SLC_TEL_CHECK(f_req.size() == 1u);
    const auto f_rs = decode_all(f_req[0].bytes);
    const auto f_ss = decode_all(f_rs[1].bytes);
    const auto f_span = decode_all(f_ss[1].bytes);
    uint64_t pb_start = 0u;
    uint64_t pb_end = 0u;
    for (const auto& f : f_span) {
        if (f.field == 7u) pb_start = f.i64;
        if (f.field == 8u) pb_end = f.i64;
    }
    SLC_TEL_CHECK(pb_start == 1700000000000001000ULL);
    SLC_TEL_CHECK(pb_end == 1700000000000002500ULL);

    // 2) Negative offset saturates non-negatively at 0 (including INT64_MIN)
    const std::string j_neg = sluice::telemetry::format_otlp_traces_json(
        evs, 2u, "sluice", 0u, -1500LL);
    SLC_TEL_CHECK(j_neg.find("\"startTimeUnixNano\":\"0\"") != std::string::npos);
    SLC_TEL_CHECK(j_neg.find("\"endTimeUnixNano\":\"1000\"") != std::string::npos);

    const auto spans_min = sluice::telemetry::otlp_detail::build_trace_spans(
        evs, 2u, "sluice", 0u, INT64_MIN);
    SLC_TEL_CHECK(spans_min.size() == 1u);
    SLC_TEL_CHECK(spans_min[0].start_time_unix_nano == 0u);
    SLC_TEL_CHECK(spans_min[0].end_time_unix_nano == 0u);

    // 3) Positive overflow saturates at UINT64_MAX
    slc_trace_event_t hi[2]{evs[0], evs[1]};
    hi[0].ts_ns = UINT64_MAX - 10u;
    hi[1].ts_ns = UINT64_MAX - 5u;
    const auto spans_max = sluice::telemetry::otlp_detail::build_trace_spans(
        hi, 2u, "sluice", 0u, 100LL);
    SLC_TEL_CHECK(spans_max.size() == 1u);
    SLC_TEL_CHECK(spans_max[0].start_time_unix_nano == UINT64_MAX);
    SLC_TEL_CHECK(spans_max[0].end_time_unix_nano == UINT64_MAX);
    // 4) Live midpoint-bracketed otlp_wall_clock_offset_ns() calibration helper
    {
        const int64_t offset_ns = sluice::telemetry::otlp_wall_clock_offset_ns();
        const uint64_t mono_now = slc_monotonic_now_ns();
        const int64_t sys_now = std::chrono::duration_cast<std::chrono::nanoseconds>(
            std::chrono::system_clock::now().time_since_epoch()).count();
        const uint64_t shifted =
            sluice::telemetry::otlp_detail::apply_wall_clock_offset_ns(mono_now, offset_ns);
        const int64_t delta_ns = static_cast<int64_t>(shifted) - sys_now;
        constexpr int64_t kFiveSecondsNs = 5'000'000'000LL;
        SLC_TEL_CHECK(delta_ns >= -kFiveSecondsNs && delta_ns <= kFiveSecondsNs);

        slc_trace_event_t live_evs[2]{evs[0], evs[1]};
        live_evs[0].ts_ns = mono_now;
        live_evs[1].ts_ns = mono_now + 2500u;
        const std::string live_json = sluice::telemetry::format_otlp_traces_json(
            live_evs, 2u, "sluice", 0u, offset_ns);
        SLC_TEL_CHECK(live_json.find("\"startTimeUnixNano\":\"") != std::string::npos);
        const std::string live_pb = sluice::telemetry::encode_otlp_traces_protobuf(
            live_evs, 2u, "sluice", 0u, offset_ns);
        const auto live_req = decode_all(live_pb);
        SLC_TEL_CHECK(live_req.size() == 1u);
        const auto live_rs = decode_all(live_req[0].bytes);
        const auto live_ss = decode_all(live_rs[1].bytes);
        const auto live_sp = decode_all(live_ss[1].bytes);
        uint64_t live_start = 0u;
        uint64_t live_end = 0u;
        for (const auto& f : live_sp) {
            if (f.field == 7u) live_start = f.i64;
            if (f.field == 8u) live_end = f.i64;
        }
        SLC_TEL_CHECK(live_end == live_start + 2500u);
        const int64_t pb_delta = static_cast<int64_t>(live_start) - sys_now;
        SLC_TEL_CHECK(pb_delta >= -kFiveSecondsNs && pb_delta <= kFiveSecondsNs);
    }
}

} // namespace

int main() {
    test_otlp_metrics_json_and_protobuf();
    test_otlp_traces_cause_links();
    test_wire_writer_self_aliasing();
    test_otlp_bounds_version_committer_and_ids();
    test_otlp_wall_clock_offset_ns();
    std::printf("test_telemetry_otlp: PASS\n");
    return 0;
}
