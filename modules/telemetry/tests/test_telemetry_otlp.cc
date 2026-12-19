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
            SLC_TEL_CHECK(false && "invalid protobuf wire type");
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
                        if (dpf.field == 10u) SLC_TEL_CHECK(false && "max must NOT be on field 10");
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

} // namespace

int main() {
    test_otlp_metrics_json_and_protobuf();
    test_otlp_traces_cause_links();
    std::printf("test_telemetry_otlp: PASS\n");
    return 0;
}
