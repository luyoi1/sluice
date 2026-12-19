/*
 * Standalone example demonstrating external Chrome Trace Event Format JSON export
 * built purely on top of SLUICE_1.6 slc_engine_drain_trace() — zero core-library I/O,
 * zero user callbacks under library locks.
 */

#include <sluice/sluice_c.h>

#include <cinttypes>
#include <cstdio>
#include <cstdlib>
#include <cstring>
#include <vector>

namespace {

const char* prim_name(uint8_t p) noexcept {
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

const char* kind_name(uint8_t k) noexcept {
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

void noop_work(uint32_t, void*, void* ctx) {
    auto* count = static_cast<int*>(ctx);
    ++(*count);
}

void gate_cb(void* ctx, slc_err_t ec, slc_lease_token_t) {
    *static_cast<slc_err_t*>(ctx) = ec;
}

void write_chrome_trace_json(FILE* out, const std::vector<slc_trace_event_t>& events) {
    std::fprintf(out, "{\"traceEvents\":[");
    for (size_t i = 0; i < events.size(); ++i) {
        const slc_trace_event_t& e = events[i];
        const double ts_us = static_cast<double>(e.ts_ns) / 1000.0;
        std::fprintf(
            out,
            "%s{\"name\":\"%s:%s\",\"cat\":\"%s\",\"ph\":\"i\",\"s\":\"t\","
            "\"ts\":%.3f,\"pid\":1,\"tid\":%u,"
            "\"args\":{\"seq\":%" PRIu64 ",\"ticket\":%" PRIu64
            ",\"cause\":%" PRIu64 ",\"trace_id\":%" PRIu64
            ",\"group\":%u,\"ord\":%u,\"status\":%d"
            ",\"wait_reason\":%u,\"wake_reason\":%u,\"cancel_source\":%u,\"flags\":%u}}",
            (i == 0u ? "" : ","),
            prim_name(e.primitive),
            kind_name(e.kind),
            prim_name(e.primitive),
            ts_us,
            e.obj_id,
            e.event_seq,
            e.ticket_id,
            e.cause_id,
            e.trace_id,
            e.group_id,
            e.ordinal,
            static_cast<int>(e.status_code),
            static_cast<unsigned>(e.wait_reason),
            static_cast<unsigned>(e.wake_reason),
            static_cast<unsigned>(e.cancel_source),
            static_cast<unsigned>(e.flags));
    }
    std::fprintf(out, "]}\n");
}

} // namespace

int main(int argc, char** argv) {
    const bool print_json = (argc > 1 && std::strcmp(argv[1], "--json") == 0);

    slc_engine_options_t eopts{};
    if (slc_engine_options_init(&eopts, sizeof(eopts)) != SLC_OK) {
        return 1;
    }
    eopts.compute_threads = 2u;
    eopts.trace_ring_capacity = 256u;
    eopts.trace_init_mask = SLC_TRACE_MASK_WAIT_DIAG;

    slc_engine_t eng = nullptr;
    if (slc_engine_create(&eopts, &eng) != SLC_OK) {
        return 1;
    }

    slc_group_t grp = nullptr;
    slc_gate_t gate = nullptr;
    if (slc_group_create(eng, SLC_LANE_FAST, 0u, &grp) != SLC_OK ||
        slc_gate_create(eng, 100, 0, false, &gate) != SLC_OK) {
        return 1;
    }

    int ran = 0;
    (void)slc_group_submit(grp, 0u, SLC_PRIO_P1_COMPUTE, nullptr, 0u, &noop_work, &ran, nullptr);
    (void)slc_group_seal(grp);
    (void)slc_group_wait_sync(grp, nullptr, nullptr);

    slc_lease_token_t hold = 0u;
    (void)slc_gate_acquire_sync(gate, grp, 1u, SLC_LANE_FAST, 100, &hold);

    slc_op_attrs_t attrs{};
    (void)slc_op_attrs_init(&attrs, sizeof(attrs));
    attrs.trace_id = UINT64_C(0x420001);
    slc_op_storage_t storage{};
    slc_err_t cb_ec = SLC_OK;
    slc_lease_token_t lease2 = 0u;
    slc_op_t op = nullptr;
    if (slc_gate_acquire_async_ex(gate, grp, 2u, SLC_LANE_FAST, 50, &attrs,
                                  &storage, &gate_cb, &cb_ec, &lease2, &op) == SLC_PENDING) {
        (void)slc_op_cancel(op);
    }
    (void)slc_gate_release(gate, hold);

    std::vector<slc_trace_event_t> collected;
    slc_trace_event_t batch[64];
    uint64_t dropped = 0u;
    for (;;) {
        size_t n = 0u;
        uint32_t flags = 0u;
        if (slc_engine_drain_trace(eng, batch, 64u, &n, &dropped, &flags) != SLC_OK) {
            return 1;
        }
        collected.insert(collected.end(), batch, batch + n);
        if ((flags & SLC_TRACE_DRAIN_FLAG_MORE) == 0u) {
            break;
        }
    }

    (void)slc_gate_destroy(gate);
    (void)slc_group_destroy(grp);
    (void)slc_engine_destroy(eng, 5000u);

    if (collected.empty() || dropped != 0u) {
        std::fprintf(stderr, "trace_chrome_json_export failed: events=%zu dropped=%" PRIu64 "\n",
                     collected.size(), dropped);
        return 1;
    }

    if (print_json) {
        write_chrome_trace_json(stdout, collected);
    } else {
        std::printf("example_trace_chrome_json_export passed (%zu events exported, dropped=0)\n",
                    collected.size());
    }
    return 0;
}
