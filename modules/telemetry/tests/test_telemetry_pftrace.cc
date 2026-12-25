#include <sluice/telemetry/pftrace.hpp>

#include <sluice/sluice_c.h>

#include <cstdint>
#include <cstdio>
#include <cstdlib>
#include <fstream>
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

bool check_trace_framing(const std::string& data) {
    const uint8_t* p = reinterpret_cast<const uint8_t*>(data.data());
    const uint8_t* end = p + data.size();
    std::size_t pkt_count = 0u;
    while (p < end) {
        uint64_t tag = 0u;
        unsigned shift = 0u;
        while (p < end) {
            const uint8_t b = *p++;
            tag |= static_cast<uint64_t>(b & 0x7Fu) << shift;
            if ((b & 0x80u) == 0u) break;
            shift += 7u;
            if (shift >= 70u) return false;
        }
        if ((tag >> 3u) != 1u || (tag & 0x7u) != 2u) return false;
        uint64_t len = 0u;
        shift = 0u;
        while (p < end) {
            const uint8_t b = *p++;
            len |= static_cast<uint64_t>(b & 0x7Fu) << shift;
            if ((b & 0x80u) == 0u) break;
            shift += 7u;
            if (shift >= 70u) return false;
        }
        if (static_cast<std::size_t>(end - p) < len) return false;
        p += len;
        ++pkt_count;
    }
    return p == end && pkt_count >= 2u;
}

slc_trace_event_t make_ev(uint64_t seq, uint64_t ts_ns, uint8_t prim, uint32_t obj_id,
                          uint8_t kind, uint64_t ticket, uint64_t ord, uint64_t cause = 0u,
                          uint8_t wait_r = 0u, uint8_t wake_r = 0u, uint8_t csrc = 0u,
                          slc_err_t status = SLC_OK) noexcept {
    slc_trace_event_t ev{};
    ev.event_seq = seq;
    ev.ts_ns = ts_ns;
    ev.ticket_id = ticket;
    ev.cause_id = cause;
    ev.obj_id = obj_id;
    ev.group_id = 5u;
    ev.ordinal = static_cast<uint32_t>(ord);
    ev.status_code = status;
    ev.kind = kind;
    ev.primitive = prim;
    ev.wait_reason = wait_r;
    ev.wake_reason = wake_r;
    ev.cancel_source = csrc;
    ev.lane_cls = SLC_LANE_FAST;
    ev.prio = SLC_PRIO_P1_COMPUTE;
    return ev;
}

} // namespace

int main(int argc, char** argv) {
    // Build a synthetic trace exercising:
    // - Overlapping ByteGate wait spans (requires >= 2 LIFO lanes)
    // - Zero-duration span (END must stay paired with BEGIN)
    // - 1-to-3 cancellation fan-out via cause_id = 42
    // - Gate & Lane counter snapshots
    sluice::telemetry::PftraceBuilder builder;
    sluice::telemetry::PftraceStreamWriter stream;

    const std::vector<slc_trace_event_t> evs = {
        make_ev(1, 10000, SLC_TRACE_PRIM_GATE, 2, SLC_TRACE_EV_WAITING, 100, 1, 0, SLC_WAIT_REASON_GATE_BUDGET),
        make_ev(2, 12000, SLC_TRACE_PRIM_GATE, 2, SLC_TRACE_EV_WAITING, 101, 2, 0, SLC_WAIT_REASON_GATE_BUDGET),
        make_ev(3, 15000, SLC_TRACE_PRIM_GATE, 2, SLC_TRACE_EV_WAITING, 102, 3, 0, SLC_WAIT_REASON_GATE_BUDGET),
        make_ev(4, 18000, SLC_TRACE_PRIM_GATE, 2, SLC_TRACE_EV_WOKEN, 100, 1, 0, 0, SLC_WAKE_REASON_GATE_RELEASE),
        make_ev(5, 20000, SLC_TRACE_PRIM_ENGINE, 1, SLC_TRACE_EV_STARTED, 200, 1),
        make_ev(6, 20000, SLC_TRACE_PRIM_ENGINE, 1, SLC_TRACE_EV_FINISHED, 200, 1), // zero-duration span
        make_ev(7, 22000, SLC_TRACE_PRIM_GROUP, 5, SLC_TRACE_EV_CANCEL_TRIGGER, 0, 0, 42, 0, 0, SLC_CANCEL_SRC_GROUP_CANCEL_API),
        make_ev(8, 23000, SLC_TRACE_PRIM_GATE, 2, SLC_TRACE_EV_CANCELLED, 101, 2, 42, 0, 0, SLC_CANCEL_SRC_GROUP_CANCEL_API, SLC_ERR_CANCELLED),
        make_ev(9, 24000, SLC_TRACE_PRIM_GATE, 2, SLC_TRACE_EV_CANCELLED, 102, 3, 42, 0, 0, SLC_CANCEL_SRC_GROUP_CANCEL_API, SLC_ERR_CANCELLED),
        make_ev(10, 25000, SLC_TRACE_PRIM_LANE, 3, SLC_TRACE_EV_CANCELLED, 103, 4, 42, 0, 0, SLC_CANCEL_SRC_GROUP_CANCEL_API, SLC_ERR_CANCELLED),
    };

    for (const auto& ev : evs) {
        builder.add_event(ev);
        stream.record_trace_event(ev);
    }

    slc_gate_stats_t gs{};
    gs.used_bytes = 512;
    gs.used_slow_bytes = 128;
    gs.queued_bytes = 256;
    gs.active_leases = 2u;
    gs.queued_fast = 1u;
    gs.queued_slow = 1u;
    builder.record_gate_stats(12000, 2u, gs);
    stream.record_gate_stats(12000, 2u, gs);

    slc_lane_stats_t ls{};
    ls.active_permits = 2u;
    ls.active_limit_k = 3u;
    ls.queued_fast = 1u;
    builder.record_lane_stats(15000, 3u, ls);
    stream.record_lane_stats(15000, 3u, ls);

    const std::string batch_bytes = builder.build();
    const std::string stream_bytes = stream.data();
    SLC_TEL_CHECK(check_trace_framing(batch_bytes));
    SLC_TEL_CHECK(check_trace_framing(stream_bytes));

    // Regression checks for Issue #19 (O(1) bounded stream cache) & Issue #20 (UUID/TID/edge collisions).
    // 1) lane_uuid has 20-bit lane index (no 12-bit collision at 0 vs 4096).
    SLC_TEL_CHECK(sluice::telemetry::pftrace_detail::lane_uuid(SLC_TRACE_PRIM_GATE, 2u, 0u) !=
                  sluice::telemetry::pftrace_detail::lane_uuid(SLC_TRACE_PRIM_GATE, 2u, 4096u));
    // 2) logical_tid has no LSB | 1 collision (even vs odd obj_id).
    SLC_TEL_CHECK(sluice::telemetry::pftrace_detail::logical_tid(SLC_TRACE_PRIM_GATE, 2u) !=
                  sluice::telemetry::pftrace_detail::logical_tid(SLC_TRACE_PRIM_GATE, 3u));
    SLC_TEL_CHECK(sluice::telemetry::pftrace_detail::logical_tid(SLC_TRACE_PRIM_GATE, 0u) !=
                  sluice::telemetry::pftrace_detail::logical_tid(SLC_TRACE_PRIM_GATE, 1u));
    // 3) PftraceStreamWriter handles > 1000 distinct primitives/counters with bounded O(1) internal cache.
    {
        sluice::telemetry::PftraceStreamWriter bounded;
        for (uint32_t obj = 1u; obj <= 1024u; ++obj) {
            bounded.record_trace_event(
                make_ev(obj, 1000u + obj, SLC_TRACE_PRIM_GATE, obj, SLC_TRACE_EV_FAST_GRANT, obj, obj));
            bounded.record_gate_stats(1000u + obj, obj, gs);
        }
        SLC_TEL_CHECK(check_trace_framing(bounded.data()));
    }
    // 4) PftraceBuilder handles cause_ids differing only in top 20 bits without causal-edge collision.
    {
        sluice::telemetry::PftraceBuilder cb;
        const uint64_t c1 = 1ULL;
        const uint64_t c2 = (1ULL << 44u) | 1ULL;
        cb.add_event(make_ev(1, 1000, SLC_TRACE_PRIM_GROUP, 1, SLC_TRACE_EV_CANCEL_TRIGGER, 0, 0, c1));
        cb.add_event(make_ev(2, 1100, SLC_TRACE_PRIM_GATE, 1, SLC_TRACE_EV_CANCELLED, 10, 1, c1, 0, 0, 0, SLC_ERR_CANCELLED));
        cb.add_event(make_ev(3, 1200, SLC_TRACE_PRIM_GROUP, 2, SLC_TRACE_EV_CANCEL_TRIGGER, 0, 0, c2));
        cb.add_event(make_ev(4, 1300, SLC_TRACE_PRIM_GATE, 2, SLC_TRACE_EV_CANCELLED, 11, 2, c2, 0, 0, 0, SLC_ERR_CANCELLED));
        SLC_TEL_CHECK(check_trace_framing(cb.build()));
    }
    // 5) Optional process_name parameter on PftraceBuilder, PftraceStreamWriter, and emit_process_descriptor.
    {
        SLC_TEL_CHECK(batch_bytes.find("sluice") != std::string::npos);
        SLC_TEL_CHECK(stream_bytes.find("sluice") != std::string::npos);

        sluice::telemetry::PftraceBuilder custom_pb("sluice-order-engine");
        custom_pb.add_event(evs[0]);
        custom_pb.add_event(evs[3]);
        const std::string custom_batch = custom_pb.build();
        SLC_TEL_CHECK(check_trace_framing(custom_batch));
        SLC_TEL_CHECK(custom_batch.find("sluice-order-engine") != std::string::npos);

        sluice::telemetry::PftraceStreamWriter custom_sw("sluice-edge-proxy");
        custom_sw.record_trace_event(evs[0]);
        const std::string custom_stream = custom_sw.data();
        SLC_TEL_CHECK(check_trace_framing(custom_stream));
        SLC_TEL_CHECK(custom_stream.find("sluice-edge-proxy") != std::string::npos);

        // nullptr safely falls back to "sluice"
        sluice::telemetry::PftraceBuilder null_pb(nullptr);
        null_pb.add_event(evs[0]);
        const std::string null_batch = null_pb.build();
        SLC_TEL_CHECK(check_trace_framing(null_batch));
        SLC_TEL_CHECK(null_batch.find("sluice") != std::string::npos);
    }

    if (argc >= 2 && argv[1][0] != '\0') {
        std::ofstream ofs(argv[1], std::ios::binary | std::ios::trunc);
        SLC_TEL_CHECK(ofs.good());
        ofs.write(batch_bytes.data(), static_cast<std::streamsize>(batch_bytes.size()));
        SLC_TEL_CHECK(ofs.good());
    }
    if (argc >= 3 && argv[2][0] != '\0') {
        std::ofstream ofs(argv[2], std::ios::binary | std::ios::trunc);
        SLC_TEL_CHECK(ofs.good());
        ofs.write(stream_bytes.data(), static_cast<std::streamsize>(stream_bytes.size()));
        SLC_TEL_CHECK(ofs.good());
    }

    std::printf("test_telemetry_pftrace: PASS (batch=%zuB stream=%zuB)\n",
                batch_bytes.size(), stream_bytes.size());
    return 0;
}
