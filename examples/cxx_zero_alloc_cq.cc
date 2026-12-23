#include <sluice/cxx.hpp>

#include <array>
#include <atomic>
#include <cstdint>
#include <cstdio>
#include <cstdlib>
#include <span>
#include <thread>

#define EX_CHECK(cond)                                                           \
    do {                                                                         \
        if (!(cond)) {                                                           \
            std::fprintf(stderr, "ZERO-ALLOC CQ CHECK FAILED at %s:%d: %s\n",    \
                         __FILE__, __LINE__, #cond);                             \
            std::abort();                                                        \
        }                                                                        \
    } while (0)

namespace {

using namespace sluice::cxx;

struct LanePermit {
    uint32_t id = 0u;
    uint32_t uses = 0u;
    explicit LanePermit(uint32_t pid) noexcept : id(pid) {}
};

struct FrameResult {
    uint32_t ordinal = 0u;
    uint64_t value = 0u;
};

struct ItemState {
    uint32_t ordinal = 0u;
    Lease lease{};
    uint64_t payload = 0u;
};

struct WakeCounter {
    std::atomic<uint64_t> count{0u};
};

// Strict non-reentrant, lock-free noexcept wake_fn (MUST NOT call any Sluice API)
void cq_wake_fn(void* ctx) noexcept {
    if (ctx != nullptr) {
        static_cast<WakeCounter*>(ctx)->count.fetch_add(1u, std::memory_order_release);
    }
}

Status process_permit(uint32_t pid, LanePermit& permit, ItemState* item) noexcept {
    permit.uses += 1u;
    if (item != nullptr) {
        item->payload = static_cast<uint64_t>(item->ordinal) * 100u + pid + permit.uses;
    }
    return Status::ok();
}

Status commit_frame(uint32_t ord, FrameResult& frame, std::atomic<uint64_t>* acc) noexcept {
    if (frame.ordinal != ord) {
        return Error::invalid_arg;
    }
    acc->fetch_add(frame.value, std::memory_order_relaxed);
    return Status::ok();
}

} // namespace

int main() {
    using namespace sluice::cxx;

    constexpr uint32_t kItems = 16u;
    constexpr uint32_t kProducers = 2u;

    // Declare pinned zero-alloc storage arrays BEFORE handles so handles are always
    // destroyed before any storage array leaves scope.
    std::array<ValueSlot<FrameResult>, kItems> value_slots;
    std::array<InPlaceTaskStorage<64>, kItems> task_slots;
    std::array<CheckedOpStorage, kItems> gate_ops;
    std::array<CheckedOpStorage, kItems> lane_ops;
    std::array<ItemState, kItems> items{};
    CheckedCqNode group_drained_node;
    CheckedCqNode comm_done_node;

    for (uint32_t i = 0u; i < kItems; ++i) {
        items[i].ordinal = i;
    }

    WakeCounter wake_counter{};
    std::atomic<uint64_t> committed_sum{0u};
    std::atomic<uint32_t> tasks_executed{0u};

    EngineConfig ecfg{
        .compute_threads = 2u,
        .fast_slow_weight_ratio = 3u,
    };
    auto eng_r = Engine::create(ecfg);
    EX_CHECK(eng_r.has_value());
    Engine eng = std::move(*eng_r);

    // Tight byte budget (256B, 64B per item) forces async queueing on gate_ops
    GateConfig gcfg{
        .total_bytes = 256,
        .fast_reserve_bytes = 64,
        .clamp_oversized = true,
        .enable_latency_hist = true,
    };
    auto gate_r = ByteGate::create_ex(eng, gcfg);
    EX_CHECK(gate_r.has_value());
    ByteGate gate = std::move(*gate_r);

    LaneConfig lcfg{
        .capacity_k = 2u,
        .fast_reserve_k = 1u,
        .enable_latency_hist = true,
    };
    auto lane_r = TypedResourceLane<LanePermit>::create_ex(
        eng, lcfg, LaneOps::for_permit_with_id<LanePermit>());
    EX_CHECK(lane_r.has_value());
    TypedResourceLane<LanePermit> lane = std::move(*lane_r);

    CqConfig cq_cfg{
        .wake_fn = &cq_wake_fn,
        .wake_ctx = &wake_counter,
    };
    auto cq_r = CompletionQueue::create(cq_cfg);
    EX_CHECK(cq_r.has_value());
    CompletionQueue cq = std::move(*cq_r);

    auto grp_r = TaskGroup::create(eng, LaneClass::fast);
    EX_CHECK(grp_r.has_value());
    TaskGroup group = std::move(*grp_r);

    // Single CQ consumer submits out-of-order into ValueOrderedCommitter:
    // max_reorder_window MUST be >= kItems to prevent consumer-side window deadlock.
    auto comm_r = ValueOrderedCommitter<FrameResult>::create<&commit_frame>(
        eng, kItems, kItems, &committed_sum);
    EX_CHECK(comm_r.has_value());
    ValueOrderedCommitter<FrameResult> comm = std::move(*comm_r);

    constexpr uint64_t kTagGroupDrained = 0xD001u;
    constexpr uint64_t kTagCommDone = 0xD002u;
    EX_CHECK(group.notify_on_drained(cq, group_drained_node, nullptr, kTagGroupDrained).has_value());
    EX_CHECK(comm.notify_on_done(cq, comm_done_node, nullptr, kTagCommDone).has_value());

    // Launch external producer threads + deterministic pending gate/lane pre-probes (zero sleep)
    std::atomic<uint32_t> sync_gate_grants{0u};
    std::atomic<uint32_t> sync_lane_completions{0u};
    std::atomic<uint32_t> submitted_count{0u};

    // Deterministic Gate PENDING (idx = 0): saturate 256B budget with a sync lease, enqueue
    // gate_ops[0], then release blocker so CQ receives CqEventKind::gate.
    {
        auto blocker_r = gate.acquire_sync(LaneClass::fast, 256);
        EX_CHECK(blocker_r.has_value());
        Lease gate_blocker = std::move(*blocker_r);

        EX_CHECK(group.submit_in_place(
            task_slots[0],
            0u,
            Priority::p1_compute,
            [&tasks_executed]() noexcept {
                tasks_executed.fetch_add(1u, std::memory_order_relaxed);
            }).has_value());

        OpAttrs g_attrs0{
            .cq = cq.ref(),
            .user_tag = 0u,
        };
        auto ga0 = gate.acquire_async_ex(
            LaneClass::fast, 64, g_attrs0, gate_ops[0], &items[0], 0u);
        EX_CHECK(ga0.has_value() && ga0->is_pending());
        EX_CHECK(gate_blocker.reset().has_value());
    }

    // Deterministic Lane PENDING (idx = 1): acquire gate lease, occupy both lane permits
    // via run_sync on two helper threads until lane_ops[1] returns is_pending(), then release.
    {
        EX_CHECK(group.submit_in_place(
            task_slots[1],
            1u,
            Priority::p1_compute,
            [&tasks_executed]() noexcept {
                tasks_executed.fetch_add(1u, std::memory_order_relaxed);
            }).has_value());

        OpAttrs g_attrs1{
            .cq = cq.ref(),
            .user_tag = 1u,
        };
        auto ga1 = gate.acquire_async_ex(
            LaneClass::fast, 64, g_attrs1, gate_ops[1], &items[1], 1u);
        EX_CHECK(ga1.has_value() && ga1->is_granted());
        Lease ls1 = ga1->take_lease();
        EX_CHECK(ls1.shrink(32).has_value());
        items[1].lease = std::move(ls1);
        sync_gate_grants.fetch_add(1u, std::memory_order_relaxed);

        std::atomic<uint32_t> lane_permits_held{0u};
        std::atomic<bool> release_lane_permits{false};
        std::array<std::thread, 2> lane_holders;
        for (uint32_t h = 0u; h < 2u; ++h) {
            lane_holders[h] = std::thread([&]() {
                auto hold_r = lane.run_sync(
                    LaneClass::fast,
                    [&](uint32_t, LanePermit&) noexcept -> Status {
                        lane_permits_held.fetch_add(1u, std::memory_order_release);
                        while (!release_lane_permits.load(std::memory_order_acquire)) {
                            std::this_thread::yield();
                        }
                        return Status::ok();
                    });
                EX_CHECK(hold_r.has_value() && hold_r->leaf_ok());
            });
        }
        while (lane_permits_held.load(std::memory_order_acquire) < 2u) {
            std::this_thread::yield();
        }

        OpAttrs l_attrs1{
            .cq = cq.ref(),
            .user_tag = 1u,
        };
        auto la1 = lane.run_async_ex<&process_permit>(
            LaneClass::fast, l_attrs1, lane_ops[1], &items[1], &items[1], 1u);
        EX_CHECK(la1.has_value() && la1->is_pending());

        release_lane_permits.store(true, std::memory_order_release);
        for (auto& t : lane_holders) {
            t.join();
        }
    }

    std::array<std::thread, kProducers> producers;
    for (uint32_t p = 0u; p < kProducers; ++p) {
        producers[p] = std::thread([&, p]() {
            for (uint32_t idx = 2u + p; idx < kItems; idx += kProducers) {
                EX_CHECK(group.submit_in_place(
                    task_slots[idx],
                    idx,
                    Priority::p1_compute,
                    [&tasks_executed]() noexcept {
                        tasks_executed.fetch_add(1u, std::memory_order_relaxed);
                    }).has_value());

                OpAttrs g_attrs{
                    .cq = cq.ref(),
                    .user_tag = idx,
                };
                auto ga = gate.acquire_async_ex(
                    LaneClass::fast, 64, g_attrs, gate_ops[idx], &items[idx], idx);
                EX_CHECK(ga.has_value());
                if (ga->is_granted()) {
                    Lease ls = ga->take_lease();
                    EX_CHECK(ls.shrink(32).has_value());
                    items[idx].lease = std::move(ls);
                    sync_gate_grants.fetch_add(1u, std::memory_order_relaxed);

                    OpAttrs l_attrs{
                        .cq = cq.ref(),
                        .user_tag = idx,
                    };
                    auto la = lane.run_async_ex<&process_permit>(
                        LaneClass::fast, l_attrs, lane_ops[idx], &items[idx], &items[idx], idx);
                    EX_CHECK(la.has_value());
                    if (la->is_completed()) {
                        EX_CHECK(la->result().leaf_ok());
                        sync_lane_completions.fetch_add(1u, std::memory_order_relaxed);
                        EX_CHECK(items[idx].lease.reset().has_value());
                        EX_CHECK(comm.submit_in_place(
                            value_slots[idx], idx, FrameResult{idx, items[idx].payload}).has_value());
                        submitted_count.fetch_add(1u, std::memory_order_relaxed);
                    }
                }
            }
        });
    }

    // Step 1: Stop & join all external producer threads
    for (auto& t : producers) {
        t.join();
    }

    // Step 2: Seal TaskGroup AFTER final group.submit* and BEFORE waiting for GROUP_DRAINED
    EX_CHECK(group.seal().has_value());

    // Step 3: Drain CQ until ALL in-flight bound ops and registered terminal events
    // (group_drained + committer_done) are actually received
    std::array<CqEvent, 8> ev_arr{};
    std::span<CqEvent> ev_std_span(ev_arr);
    Span<CqEvent> ev_sluice_span(ev_std_span.data(), ev_std_span.size());

    bool got_group_drained = false;
    bool got_committer_done = false;
    uint32_t gate_cq_events = 0u;
    uint32_t lane_cq_events = 0u;

    while (!got_group_drained || !got_committer_done ||
           submitted_count.load(std::memory_order_relaxed) < kItems) {
        const CqDrainResult dr = cq.drain(ev_sluice_span);
        for (CqEvent& ev : dr.events) {
            switch (ev.kind()) {
                case CqEventKind::gate: {
                    EX_CHECK(ev.ok());
                    ++gate_cq_events;
                    auto* item = ev.user_ctx_as<ItemState>();
                    EX_CHECK(item != nullptr);
                    const uint32_t idx = item->ordinal;
                    Lease ls = ev.take_lease(gate.ref());
                    EX_CHECK(ls.valid());
                    EX_CHECK(ls.shrink(32).has_value());
                    item->lease = std::move(ls);
                    gate_ops[idx].mark_retired();

                    OpAttrs l_attrs{
                        .cq = cq.ref(),
                        .user_tag = idx,
                    };
                    auto la = lane.run_async_ex<&process_permit>(
                        LaneClass::fast, l_attrs, lane_ops[idx], item, item, idx);
                    EX_CHECK(la.has_value());
                    if (la->is_completed()) {
                        EX_CHECK(la->result().leaf_ok());
                        sync_lane_completions.fetch_add(1u, std::memory_order_relaxed);
                        EX_CHECK(item->lease.reset().has_value());
                        EX_CHECK(comm.submit_in_place(
                            value_slots[idx], idx, FrameResult{idx, item->payload}).has_value());
                        submitted_count.fetch_add(1u, std::memory_order_relaxed);
                    }
                    break;
                }
                case CqEventKind::lane: {
                    EX_CHECK(ev.ok() && ev.leaf_status().has_value());
                    ++lane_cq_events;
                    auto* item = ev.user_ctx_as<ItemState>();
                    EX_CHECK(item != nullptr);
                    const uint32_t idx = item->ordinal;
                    lane_ops[idx].mark_retired();
                    EX_CHECK(item->lease.reset().has_value());
                    EX_CHECK(comm.submit_in_place(
                        value_slots[idx], idx, FrameResult{idx, item->payload}).has_value());
                    submitted_count.fetch_add(1u, std::memory_order_relaxed);
                    break;
                }
                case CqEventKind::group_drained: {
                    EX_CHECK(ev.user_tag() == kTagGroupDrained);
                    group_drained_node.mark_retired();
                    got_group_drained = true;
                    break;
                }
                case CqEventKind::committer_done: {
                    EX_CHECK(ev.user_tag() == kTagCommDone);
                    comm_done_node.mark_retired();
                    got_committer_done = true;
                    break;
                }
                case CqEventKind::user_node:
                case CqEventKind::lane_permit:
                case CqEventKind::committer_ready:
#if defined(SLC_ABI_VERSION_1_7)
                case CqEventKind::timer:
#endif
#if defined(SLC_ABI_VERSION_1_8)
                case CqEventKind::committer_window:
#endif
                {
                    std::fprintf(stderr, "EX_CHECK failed: unexpected user_node/lane_permit/committer_ready/timer/committer_window event\n");
                    std::abort();
                    break;
                }
            }
        }
        if (!dr.has_more() && (!got_group_drained || !got_committer_done)) {
            std::this_thread::yield();
        }
    }

    // Step 4: Close CQ, verify empty final drain, and destroy CQ
    EX_CHECK(cq.close().has_value());
    const CqDrainResult final_dr = cq.drain(ev_sluice_span);
    EX_CHECK(final_dr.empty() && !final_dr.has_more());
    EX_CHECK(cq.destroy().has_value());

    // Step 5: Close remaining native handles in reverse order before ValueSlot/storage destruction
    EX_CHECK(comm.wait_all().has_value());
    EX_CHECK(comm.close().has_value());
    EX_CHECK(group.close().has_value());
    EX_CHECK(lane.close().has_value());
    EX_CHECK(gate.close().has_value());
    EX_CHECK(eng.close().has_value());

    for (uint32_t i = 0u; i < kItems; ++i) {
        EX_CHECK(value_slots[i].is_retired());
        EX_CHECK(task_slots[i].is_retired());
        EX_CHECK(!gate_ops[i].is_in_flight());
        EX_CHECK(!lane_ops[i].is_in_flight());
    }
    EX_CHECK(sync_gate_grants.load() > 0u);
    EX_CHECK(sync_lane_completions.load() > 0u);
    EX_CHECK(gate_cq_events > 0u);
    EX_CHECK(lane_cq_events > 0u);
    EX_CHECK(tasks_executed.load() == kItems);

    std::printf(
        "cxx_zero_alloc_cq ok: items=%u sync_gate_grants=%u sync_lane_completions=%u "
        "gate_cq_events=%u lane_cq_events=%u wake_count=%llu committed_sum=%llu\n",
        kItems,
        sync_gate_grants.load(),
        sync_lane_completions.load(),
        gate_cq_events,
        lane_cq_events,
        static_cast<unsigned long long>(wake_counter.count.load()),
        static_cast<unsigned long long>(committed_sum.load()));
    return 0;
}
