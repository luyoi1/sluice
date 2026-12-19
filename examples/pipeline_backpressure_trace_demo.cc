/*
 * End-to-end deterministic multi-stage pipeline backpressure & cancellation storm demo
 * built on Sluice::cxx + SLUICE_1.6 TraceRing (v0.8.2 Track 4).
 *
 * Phase A: ByteGate -> ResourceLane (k=2) -> Engine (TaskGroup, 4 workers) -> OrderedCommitter (window=8)
 *          with ordinal #3 deterministically stalling ~20 ms before commit so #4..#10 hit
 *          COMMITTER_REORDER_GAP and #11 hits COMMITTER_WINDOW -> #3 is the unmistakable #1 HoL culprit.
 * Phase B: Cancellation storm behind a full-budget ByteGate lease, fanning out 1 CANCEL_TRIGGER
 *          to 10 CANCELLED victims via TaskGroup::report_error().
 *
 * Usage:
 *   example_pipeline_backpressure_trace_demo [--json <path|->]
 */

#include <sluice/cxx.hpp>

#include <atomic>
#include <chrono>
#include <cinttypes>
#include <cstdint>
#include <cstdio>
#include <cstdlib>
#include <cstring>
#include <thread>
#include <vector>

namespace {

using namespace sluice::cxx;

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

static void check(bool ok, const char* msg) noexcept {
    if (!ok) {
        std::fprintf(stderr, "pipeline_backpressure_trace_demo failed: %s\n", msg);
        std::abort();
    }
}

static void spin_us(int64_t us) noexcept {
    const auto start = std::chrono::steady_clock::now();
    while (std::chrono::duration_cast<std::chrono::microseconds>(
               std::chrono::steady_clock::now() - start)
               .count() < us) {
        // bounded short leaf busy-spin for deterministic lane contention
    }
}

static void write_chrome_trace_json(FILE* out,
                                    const std::vector<slc_trace_event_t>& events,
                                    uint64_t dropped_total,
                                    uint64_t transient_gap_count,
                                    uint32_t ring_capacity,
                                    uint32_t trace_mask) {
    std::fprintf(
        out,
        "{\"sluiceMeta\":{\"schema_version\":1,\"dropped_total\":%" PRIu64
        ",\"transient_gap_count\":%" PRIu64
        ",\"ring_capacity\":%u,\"trace_mask\":%u},\"traceEvents\":[",
        dropped_total,
        transient_gap_count,
        ring_capacity,
        trace_mask);
    for (size_t i = 0; i < events.size(); ++i) {
        const slc_trace_event_t& e = events[i];
        const double ts_us = static_cast<double>(e.ts_ns) / 1000.0;
        std::fprintf(
            out,
            "%s{\"name\":\"%s:%s\",\"cat\":\"%s\",\"ph\":\"i\",\"s\":\"t\","
            "\"ts\":%.3f,\"pid\":1,\"tid\":%u,"
            "\"args\":{\"seq\":%" PRIu64 ",\"ts_ns\":%" PRIu64
            ",\"ticket\":%" PRIu64 ",\"cause\":%" PRIu64
            ",\"trace_id\":%" PRIu64 ",\"group\":%u,\"ord\":%u"
            ",\"status\":%d,\"wait_reason\":%u,\"wake_reason\":%u"
            ",\"cancel_source\":%u,\"lane_cls\":%u,\"prio\":%u,\"flags\":%u}}",
            (i == 0u ? "" : ","),
            prim_name(e.primitive),
            kind_name(e.kind),
            prim_name(e.primitive),
            ts_us,
            e.obj_id,
            e.event_seq,
            e.ts_ns,
            e.ticket_id,
            e.cause_id,
            e.trace_id,
            e.group_id,
            e.ordinal,
            static_cast<int>(e.status_code),
            static_cast<unsigned>(e.wait_reason),
            static_cast<unsigned>(e.wake_reason),
            static_cast<unsigned>(e.cancel_source),
            static_cast<unsigned>(e.lane_cls),
            static_cast<unsigned>(e.prio),
            static_cast<unsigned>(e.flags));
    }
    std::fprintf(out, "]}\n");
}

struct PhaseAState {
    static constexpr uint32_t kItems = 16u;
    static constexpr uint32_t kCulpritOrd = 3u;

    ByteGate* gate = nullptr;
    ResourceLane* lane = nullptr;
    TaskGroup* grp = nullptr;
    OrderedCommitter* committer = nullptr;

    uint32_t artifacts[kItems]{};
    std::atomic<uint64_t> committed_count{0u};
    std::atomic<uint32_t> initial_4_ready{0u};
    std::atomic<uint32_t> buffered_4_to_10{0u};
    std::atomic<uint32_t> tail_ready{0u};
};

struct PhaseAItem {
    PhaseAState* state = nullptr;
    uint32_t ord = 0u;
    OpStorage gate_storage{};
    OpStorage lane_storage{};
    TaskNode node1{};
    TaskNode node2{};
    slc_lease_token_t lease_tok = 0u;
};

static slc_err_t phase_a_sink(uint32_t /*ordinal*/, void* /*art*/, void* ctx) noexcept {
    auto* st = static_cast<PhaseAState*>(ctx);
    st->committed_count.fetch_add(1u, std::memory_order_release);
    return SLC_OK;
}

static void phase_a_worker2(uint32_t /*slot_id*/, void* /*ws*/, void* ctx) noexcept {
    auto* item = static_cast<PhaseAItem*>(ctx);
    PhaseAState* st = item->state;

    if (item->ord <= 2u) {
        // Submit 0..2 BEFORE releasing ByteGate lease so 0..2 advance next_commit_ord_
        // before downstream waiters flood OrderedCommitter.
        check(st->committer->try_submit(item->ord, &st->artifacts[item->ord]).has_value(),
              "try_submit 0..2");
        if (item->lease_tok != 0u) {
            const slc_err_t rel_rc = slc_gate_release(st->gate->native_handle(), item->lease_tok);
            check(rel_rc == SLC_OK, "phase_a gate release 0..2");
            item->lease_tok = 0u;
        }
        return;
    }

    // Release ByteGate lease after Lane phase so subsequent waiters proceed into Gate & Lane.
    if (item->lease_tok != 0u) {
        const slc_err_t rel_rc = slc_gate_release(st->gate->native_handle(), item->lease_tok);
        check(rel_rc == SLC_OK, "phase_a gate release");
        item->lease_tok = 0u;
    }

    if (item->ord == PhaseAState::kCulpritOrd) {
        std::this_thread::sleep_for(std::chrono::milliseconds(20));
        check(st->committer->try_submit(item->ord, &st->artifacts[item->ord]).has_value(),
              "try_submit culprit #3");
        return;
    }

    if (item->ord >= 4u && item->ord <= 10u) {
        // With window=8, ordinals 8..10 can temporarily see Error::busy if 0..2 have not
        // yet finished committing asynchronously on ENGINE_P0. Retry cleanly on Error::busy.
        for (;;) {
            const Status sub_st = st->committer->try_submit(item->ord, &st->artifacts[item->ord]);
            if (sub_st.has_value()) {
                break;
            }
            check(sub_st.error() == Error::busy, "try_submit 4..10 unexpected error");
            std::this_thread::yield();
        }
        st->buffered_4_to_10.fetch_add(1u, std::memory_order_release);
        return;
    }

    // Ordinals 11..15 are submitted by main thread once 4..10 are buffered to trigger
    // COMMITTER_WINDOW backpressure on #11 without starving Engine workers.
    st->tail_ready.fetch_add(1u, std::memory_order_release);
}

static void phase_a_submit_worker2(PhaseAItem* item) noexcept {
    PhaseAState* st = item->state;
    const Status submit_st = st->grp->submit_node_raw(
        item->node2,
        item->ord,
        Priority::p1_compute,
        &phase_a_worker2,
        item);
    check(submit_st.has_value(), "phase_a submit node2");
}

static slc_err_t phase_a_lane_leaf(uint32_t /*permit_id*/, void* /*res*/, void* /*ctx*/) noexcept {
    spin_us(1500);
    return SLC_OK;
}

static void phase_a_lane_done(void* ctx, slc_err_t op_ec, slc_err_t leaf_ec) noexcept {
    check(op_ec == SLC_OK && leaf_ec == SLC_OK, "phase_a lane done");
    auto* item = static_cast<PhaseAItem*>(ctx);
    phase_a_submit_worker2(item);
}

static void phase_a_worker1(uint32_t /*slot_id*/, void* /*ws*/, void* ctx) noexcept {
    auto* item = static_cast<PhaseAItem*>(ctx);
    PhaseAState* st = item->state;

    // Synchronize the first 4 concurrent Engine workers (matching total=512 / 128B = 4 leases
    // and compute_threads=4) so all 4 enter ResourceLane (k=2) simultaneously and guarantee
    // deterministic LaneWait contention.
    if (item->ord < 4u) {
        st->initial_4_ready.fetch_add(1u, std::memory_order_acq_rel);
        const auto start = std::chrono::steady_clock::now();
        while (st->initial_4_ready.load(std::memory_order_acquire) < 4u) {
            if (std::chrono::duration_cast<std::chrono::milliseconds>(
                    std::chrono::steady_clock::now() - start)
                    .count() > 10) {
                break;
            }
            std::this_thread::yield();
        }
    }

    auto lane_r = st->lane->run_async_raw(
        LaneClass::fast,
        item->lane_storage,
        &phase_a_lane_leaf,
        item,
        &phase_a_lane_done,
        item,
        item->ord,
        st->grp->ref());
    check(lane_r.has_value(), "phase_a lane run_async");
    if (lane_r->is_completed()) {
        check(lane_r->result().leaf_ok(), "phase_a lane fast leaf");
        phase_a_submit_worker2(item);
    }
}

static void phase_a_on_gate_granted(PhaseAItem* item, slc_lease_token_t tok) noexcept {
    item->lease_tok = tok;
    const Status submit_st = item->state->grp->submit_node_raw(
        item->node1,
        item->ord,
        Priority::p1_compute,
        &phase_a_worker1,
        item);
    check(submit_st.has_value(), "phase_a submit node1");
}

static void phase_a_gate_cb(void* ctx, slc_err_t ec, slc_lease_token_t tok) noexcept {
    check(ec == SLC_OK, "phase_a gate cb");
    auto* item = static_cast<PhaseAItem*>(ctx);
    phase_a_on_gate_granted(item, tok);
}

struct StormItem {
    std::atomic<uint32_t>* completed = nullptr;
    std::atomic<uint32_t>* cancelled = nullptr;
    OpStorage storage{};
};

static void storm_gate_cb(void* ctx, slc_err_t ec, slc_lease_token_t tok) noexcept {
    auto* si = static_cast<StormItem*>(ctx);
    (void)tok;
    if (ec == SLC_ERR_CANCELLED || ec < 0) {
        si->cancelled->fetch_add(1u, std::memory_order_relaxed);
    }
    si->completed->fetch_add(1u, std::memory_order_release);
}

} // namespace

int main(int argc, char** argv) {
    const char* json_path = nullptr;
    for (int i = 1; i < argc; ++i) {
        if (std::strcmp(argv[i], "--json") == 0 && i + 1 < argc) {
            json_path = argv[++i];
        } else if (std::strcmp(argv[i], "--help") == 0 || std::strcmp(argv[i], "-h") == 0) {
            std::printf("Usage: %s [--json <path|->]\n", argv[0]);
            return 0;
        }
    }

    constexpr uint32_t kRingCapacity = 16384u;
    constexpr TraceMask kMask = TraceMask::all;

    EngineConfig ecfg{};
    ecfg.compute_threads = 4u;
    ecfg.trace_ring_capacity = kRingCapacity;
    ecfg.trace_init_mask = kMask;

    auto eng_r = Engine::create(ecfg);
    check(eng_r.has_value(), "Engine::create");
    Engine eng = std::move(*eng_r);

    // ==================== Phase A: 5-Stage Pipeline + HoL Culprit #3 ====================
    uint64_t phase_a_committed = 0u;
    {
        auto gate_r = ByteGate::create(eng, 512, 64, false);
        check(gate_r.has_value(), "ByteGate::create phase A");
        ByteGate gate_a = std::move(*gate_r);

        auto lane_r = ResourceLane::create(eng, 2u, 0u);
        check(lane_r.has_value(), "ResourceLane::create phase A");
        ResourceLane lane_a = std::move(*lane_r);

        auto grp_r = TaskGroup::create(eng, LaneClass::fast, 0u);
        check(grp_r.has_value(), "TaskGroup::create phase A");
        TaskGroup grp_a = std::move(*grp_r);

        PhaseAState st{};
        st.gate = &gate_a;
        st.lane = &lane_a;
        st.grp = &grp_a;

        auto comm_r = OrderedCommitter::create(
            eng, PhaseAState::kItems, 8u, &phase_a_sink, nullptr, &st);
        check(comm_r.has_value(), "OrderedCommitter::create phase A");
        OrderedCommitter comm_a = std::move(*comm_r);
        st.committer = &comm_a;

        PhaseAItem items[PhaseAState::kItems]{};
        for (uint32_t i = 0u; i < PhaseAState::kItems; ++i) {
            items[i].state = &st;
            items[i].ord = i;
            st.artifacts[i] = i;
            auto acq_r = gate_a.acquire_async(
                LaneClass::fast,
                128,
                items[i].gate_storage,
                &phase_a_gate_cb,
                &items[i],
                i,
                grp_a.ref());
            check(acq_r.has_value(), "phase_a gate acquire_async");
            if (acq_r->is_granted()) {
                Lease l = acq_r->take_lease();
                const slc_lease_token_t tok = l.detach();
                phase_a_on_gate_granted(&items[i], tok);
            }
        }

        // Wait until #4..#10 are buffered behind stalled #3, then submit #11 from main thread
        // to deterministically emit COMMITTER_WINDOW without risking Engine worker starvation.
        while (st.buffered_4_to_10.load(std::memory_order_acquire) < 7u) {
            std::this_thread::yield();
        }
        check(comm_a.submit(11u, &st.artifacts[11u]).has_value(), "committer submit #11");
        for (uint32_t i = 12u; i < PhaseAState::kItems; ++i) {
            check(comm_a.submit(i, &st.artifacts[i]).has_value(), "committer submit #12..15");
        }

        // Wait until tail items (11..15) finish traversing Gate -> Lane -> Engine before
        // sealing grp_a, preventing SLC_ERR_SEALED on late submit_node_raw and stack UAF.
        while (st.tail_ready.load(std::memory_order_acquire) < (PhaseAState::kItems - 11u)) {
            std::this_thread::yield();
        }
        check(grp_a.seal().has_value(), "grp_a.seal");
        check(grp_a.wait_sync().has_value(), "grp_a.wait_sync");
        check(comm_a.wait_all().has_value(), "comm_a.wait_all");
        phase_a_committed = st.committed_count.load(std::memory_order_acquire);
        check(phase_a_committed == PhaseAState::kItems, "phase_a all items committed");
    }

    // ==================== Phase B: Cancellation Storm (>= 6 victims) ====================
    uint32_t storm_cancelled = 0u;
    {
        constexpr uint32_t kStormWaiters = 10u;

        auto gate_b_r = ByteGate::create(eng, 512, 0, false);
        check(gate_b_r.has_value(), "ByteGate::create phase B");
        ByteGate gate_b = std::move(*gate_b_r);

        auto grp_s_r = TaskGroup::create(eng, LaneClass::fast, 0u);
        check(grp_s_r.has_value(), "TaskGroup::create storm");
        TaskGroup grp_storm = std::move(*grp_s_r);

        auto hold_r = gate_b.acquire_sync(LaneClass::fast, 512, 0u, grp_storm.ref());
        check(hold_r.has_value(), "storm hold lease");
        Lease hold = std::move(*hold_r);

        std::atomic<uint32_t> completed{0u};
        std::atomic<uint32_t> cancelled{0u};
        StormItem storm_items[kStormWaiters]{};

        for (uint32_t i = 0u; i < kStormWaiters; ++i) {
            storm_items[i].completed = &completed;
            storm_items[i].cancelled = &cancelled;
            auto r = gate_b.acquire_async(
                LaneClass::fast,
                64,
                storm_items[i].storage,
                &storm_gate_cb,
                &storm_items[i],
                i + 1u,
                grp_storm.ref());
            check(r.has_value() && r->is_pending(), "storm waiter must pend behind full lease");
        }

        // Single cancellation trigger fanning out to all 10 queued ByteGate waiters.
        check(grp_storm.report_error(0u, Error::invalid_arg).has_value(), "storm report_error");

        while (completed.load(std::memory_order_acquire) < kStormWaiters) {
            std::this_thread::yield();
        }
        storm_cancelled = cancelled.load(std::memory_order_relaxed);
        check(storm_cancelled >= 6u, "storm cancelled >= 6 victims");

        check(hold.reset().has_value(), "storm release hold");
        check(grp_storm.seal().has_value(), "grp_storm.seal");
        (void)grp_storm.wait_sync();
    }

    // ==================== Drain TraceRing & Close Engine ====================
    std::vector<slc_trace_event_t> collected;
    slc_trace_event_t batch[256];
    uint64_t dropped_total = 0u;
    uint64_t transient_gap_count = 0u;
    for (;;) {
        auto dr = eng.drain_trace(Span<slc_trace_event_t>(batch, 256u));
        check(dr.has_value(), "Engine::drain_trace");
        if (dr->has_transient_gap()) {
            ++transient_gap_count;
        }
        dropped_total = dr->dropped_total;
        collected.insert(collected.end(), batch, batch + dr->count);
        if (!dr->has_more()) {
            break;
        }
    }

    check(eng.close().has_value(), "Engine::close");
    check(!collected.empty(), "collected trace events non-empty");
    check(dropped_total == 0u, "zero dropped trace events");

    if (json_path != nullptr) {
        FILE* out = stdout;
        const bool to_stdout = (std::strcmp(json_path, "-") == 0);
        if (!to_stdout) {
            out = std::fopen(json_path, "wb");
            check(out != nullptr, "open --json output file");
        }
        write_chrome_trace_json(out,
                                collected,
                                dropped_total,
                                transient_gap_count,
                                kRingCapacity,
                                static_cast<uint32_t>(kMask));
        if (!to_stdout) {
            std::fclose(out);
        }
    } else {
        std::printf(
            "example_pipeline_backpressure_trace_demo passed "
            "(phase_a=%" PRIu64 ", storm_cancelled=%u, events=%zu, dropped=%" PRIu64 ")\n",
            phase_a_committed,
            storm_cancelled,
            collected.size(),
            dropped_total);
    }

    return 0;
}
