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

    // 6) Verify 16/16 module snapshot parity across both PftraceBuilder and PftraceStreamWriter,
    //    plus injective logical_tid across all 6 core + 16 virtual primitives (compact 1..22).
    {
        using namespace sluice::telemetry;

        static constexpr uint8_t kAll22Prims[22] = {
            SLC_TRACE_PRIM_ENGINE,
            SLC_TRACE_PRIM_GATE,
            SLC_TRACE_PRIM_LANE,
            SLC_TRACE_PRIM_COMMITTER,
            SLC_TRACE_PRIM_GROUP,
            SLC_TRACE_PRIM_TIMER,
            pftrace_detail::kVirtualPrimMicroPool,
            pftrace_detail::kVirtualPrimByteCache,
            pftrace_detail::kVirtualPrimNetLoop,
            pftrace_detail::kVirtualPrimCircuitBreaker,
            pftrace_detail::kVirtualPrimRetryBudget,
            pftrace_detail::kVirtualPrimGcraLimiter,
            pftrace_detail::kVirtualPrimAdaptiveCtrl,
            pftrace_detail::kVirtualPrimCodel,
            pftrace_detail::kVirtualPrimHedge,
            pftrace_detail::kVirtualPrimIpcRing,
            pftrace_detail::kVirtualPrimWfq,
            pftrace_detail::kVirtualPrimTenantQuota,
            pftrace_detail::kVirtualPrimPriorityShedder,
            pftrace_detail::kVirtualPrimCommitterIngress,
            pftrace_detail::kVirtualPrimShmSlabPool,
            pftrace_detail::kVirtualPrimTaskGroup,
        };
        std::vector<uint32_t> seen_tids;
        seen_tids.reserve(22u * 3u);
        for (uint8_t p : kAll22Prims) {
            SLC_TEL_CHECK(pftrace_detail::prim_name(p) != "Unknown");
            for (uint32_t oid = 1u; oid <= 3u; ++oid) {
                const uint32_t tid = pftrace_detail::logical_tid(p, oid);
                SLC_TEL_CHECK(tid > 0u && tid < 0x78000000u);
                for (uint32_t prev : seen_tids) {
                    SLC_TEL_CHECK(prev != tid);
                }
                seen_tids.push_back(tid);
            }
        }

        MicroPoolSnapshot mp{};
        mp.worker_count = 4u; mp.parked_workers = 1u; mp.active_searchers = 1u;
        mp.tasks_executed = 100u; mp.steals_succeeded = 12u;

        ShardedByteCacheSnapshot bc{};
        bc.shard_count = 4u; bc.total_backing_bytes = 65536; bc.total_cached_idle = 8192; bc.fast_hits = 500u;

        NetLoopSnapshot nl{};
        nl.active_fds = 10u; nl.active_ops = 5u; nl.read_throttles = 2u; nl.bytes_read = 4096u; nl.bytes_written = 2048u;

        CircuitBreakerSnapshot cb{};
        cb.state = 1u; cb.half_open_inflight = 1u; cb.rejected_open = 7u; cb.transitions_to_open = 2u;

        RetryBudgetSnapshot rb{};
        rb.tokens = 50u; rb.retries_allowed_budget = 10u; rb.retries_rejected = 3u;

        GcraRateLimiterSnapshot gcra{};
        gcra.rate_units = 1000u; gcra.remaining_burst_units = 42u; gcra.debt_ns = 125000u;

        AdaptiveControllerSnapshot ac{};
        ac.current_limit = 64u; ac.fast_reserve = 16u; ac.observed_latency_us = 250.5; ac.total_applied = 9u;

        CodelShedderSnapshot cs{};
        cs.dropping = true; cs.drop_count = 3u; cs.min_sojourn_ns = 500000u;
        cs.total_shed = 11u; cs.total_lifo_preferred = 4u; cs.drop_transitions = 2u;

        HedgeControllerSnapshot hc{};
        hc.primary_recorded = 200u; hc.hedges_allowed = 15u; hc.hedges_rejected = 5u;
        hc.tokens_available = 8u; hc.active_window_hedges = 2u;

        IpcRingSnapshot ir{};
        ir.data_capacity = 65536u; ir.used_bytes = 1024u;
        ir.frames_committed = 30u; ir.frames_consumed = 28u; ir.epoch = 3u;

        WeightedFairQuotaSnapshot wfq{};
        wfq.registered_tenants = 6u; wfq.total_acquired_units = 1000u;
        wfq.total_borrowed_units = 120u; wfq.total_rejected_requests = 4u;

        TenantConcurrencyQuotaSnapshot tcq{};
        tcq.registered = true; tcq.current_inflight = 5u; tcq.max_inflight = 16u;
        tcq.current_bytes = 4096u; tcq.max_bytes = 65536u; tcq.rejected_requests = 1u;

        PriorityLoadShedderSnapshot pls{};
        pls.total_dequeued = 500u; pls.total_accepted = 480u; pls.total_shed = 20u; pls.total_prefer_lifo = 15u;

        CommitterIngressSnapshot ci{};
        ci.slow_budget_scale_permille = 750u; ci.recommended_fast_reserve_bytes = 16384u;
        ci.hol_stalled = true; ci.stall_ns = 2500000u; ci.window_occupancy_permille = 820u;

        ShmSlabPoolSnapshot ssp{};
        ssp.pool_id = 7u; ssp.slot_count = 64u; ssp.active_slots = 12u;
        ssp.alloc_count = 90u; ssp.release_count = 75u; ssp.reclaim_count = 3u;

        TaskGroupSnapshot tg{};
        tg.group_id = 9u; tg.active_tasks = 3u; tg.completed_tasks = 40u;
        tg.cancelled_tasks = 2u; tg.cancelled = true; tg.has_error = true;

        auto record_all_16 = [&](auto& sink) {
            uint64_t ts = 100000u;
            sink.record_micro_pool_stats(ts += 10u, 1u, mp);
            sink.record_sharded_byte_cache_stats(ts += 10u, 2u, bc);
            sink.record_net_loop_stats(ts += 10u, 3u, nl);
            sink.record_circuit_breaker_stats(ts += 10u, 4u, cb);
            sink.record_retry_budget_stats(ts += 10u, 5u, rb);
            sink.record_gcra_rate_limiter_stats(ts += 10u, 6u, gcra);
            sink.record_adaptive_controller_stats(ts += 10u, 7u, ac);
            sink.record_codel_shedder_stats(ts += 10u, 8u, cs);
            sink.record_hedge_controller_stats(ts += 10u, 9u, hc);
            sink.record_ipc_ring_stats(ts += 10u, 10u, ir);
            sink.record_weighted_fair_quota_stats(ts += 10u, 11u, wfq);
            sink.record_tenant_concurrency_quota_stats(ts += 10u, 12u, tcq);
            sink.record_priority_load_shedder_stats(ts += 10u, 13u, pls);
            sink.record_committer_ingress_stats(ts += 10u, 14u, ci);
            sink.record_shm_slab_pool_stats(ts += 10u, 15u, ssp);
            sink.record_task_group_stats(ts += 10u, 16u, tg);
        };

        PftraceBuilder pb16("sluice-16-batch");
        PftraceStreamWriter sw16("sluice-16-stream");
        record_all_16(pb16);
        record_all_16(sw16);

        const std::string b16 = pb16.build();
        const std::string s16 = sw16.take();
        SLC_TEL_CHECK(check_trace_framing(b16));
        SLC_TEL_CHECK(check_trace_framing(s16));

        // Verify all 9 newly-added primitive track labels appear in both batch and stream traces.
        static constexpr const char* kNewLabels[] = {
            "CodelShedder#8",
            "HedgeController#9",
            "IpcShmRing#10",
            "WeightedFairQuota#11",
            "TenantConcurrencyQuota#12",
            "PriorityLoadShedder#13",
            "CommitterIngress#14",
            "ShmSlabPool#15",
            "TaskGroupSnapshot#16",
        };
        for (const char* lbl : kNewLabels) {
            SLC_TEL_CHECK(b16.find(lbl) != std::string::npos);
            SLC_TEL_CHECK(s16.find(lbl) != std::string::npos);
        }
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
