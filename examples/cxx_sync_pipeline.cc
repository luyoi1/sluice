#include <sluice/cxx.hpp>
#include <sluice/cxx/exceptions.hpp>

#include <atomic>
#include <cstdint>
#include <cstdio>
#include <memory>
#include <vector>

namespace {

using namespace sluice::cxx;

struct WorkerScratch {
    uint64_t magic = 0x534C4332ULL;
    uint32_t tasks_entered = 0u;
    uint32_t tasks_left = 0u;
};

struct ComputePermit {
    uint32_t permit_id = 0u;
    uint32_t invocations = 0u;
};

struct PipelineItem {
    uint32_t ordinal = 0u;
    uint64_t checksum = 0u;
};

} // namespace

namespace sluice {
namespace cxx {

template <>
struct slot_type_tag<WorkerScratch> {
    static constexpr uint64_t value = 0xE1000001ULL;
};

template <>
struct permit_type_tag<ComputePermit> {
    static constexpr uint64_t value = 0xE2000001ULL;
};

} // namespace cxx
} // namespace sluice

namespace {

void on_worker_enter(uint32_t, WorkerScratch& ws) noexcept {
    ws.tasks_entered += 1u;
}

void on_worker_leave(uint32_t, WorkerScratch& ws) noexcept {
    ws.tasks_left += 1u;
}

} // namespace

int main() {
    using namespace sluice::cxx;

    constexpr uint32_t kItems = 16u;

    // 1. Named TypedSlotWorkspaceOps with value-returning rvalue chain + Engine::create(cfg, ops).
    //    Note: ws_ops table need only outlive Engine::create; any Ctx* used by hooks must
    //    outlive actual native slc_engine_destroy() == SLC_OK.
    const auto& ws_ops = SlotWorkspaceOps::for_type<WorkerScratch>()
                             .on_task_enter<&on_worker_enter>()
                             .on_task_leave<&on_worker_leave>();

    EngineConfig ecfg{};
    ecfg.compute_threads = 2u;
    Engine eng = or_throw(Engine::create(ecfg, ws_ops), "Engine::create");

    // 2. Named ByteGate with latency histogram enabled
    GateConfig gcfg{};
    gcfg.total_bytes = 2048;
    gcfg.fast_reserve_bytes = 512;
    gcfg.clamp_oversized = true;
    gcfg.enable_latency_hist = true;
    ByteGate gate = or_throw(ByteGate::create_ex(eng, gcfg), "ByteGate::create_ex");

    // 3. Type-bound TypedResourceLane<ComputePermit>
    auto lane_ops = LaneOps::for_permit<ComputePermit>();
    LaneConfig lcfg{};
    lcfg.capacity_k = 2u;
    lcfg.fast_reserve_k = 1u;
    lcfg.enable_latency_hist = true;
    TypedResourceLane<ComputePermit> lane =
        or_throw(TypedResourceLane<ComputePermit>::create_ex(eng, lcfg, lane_ops),
                 "TypedResourceLane::create_ex");

    // 4. Named lvalue sink outliving TypedOrderedCommitter<PipelineItem>
    std::vector<uint32_t> committed_ordinals;
    committed_ordinals.reserve(kItems);
    uint64_t total_checksum = 0u;
    auto sink = [&committed_ordinals, &total_checksum](uint32_t ord, PipelineItem& item) noexcept -> Status {
        if (item.ordinal != ord) {
            return Error::invalid_arg;
        }
        committed_ordinals.push_back(ord);
        total_checksum += item.checksum;
        return Status::ok();
    };
    TypedOrderedCommitter<PipelineItem> comm =
        or_throw(TypedOrderedCommitter<PipelineItem>::create(eng, kItems, kItems, sink),
                 "TypedOrderedCommitter::create");

    // 5. TaskGroup executing worker tasks using with_current_slot<WorkerScratch>,
    //    GateRef/LaneRef lock-free stats(), acquire_sync + two-stage Lease::shrink,
    //    and TypedResourceLane::run_sync.
    //    Declare task-borrowed state BEFORE TaskGroup so stack unwinding destroys
    //    TaskGroup (joining all tasks) before these objects expire.
    std::atomic<uint64_t> observed_stats_ok{0u};
    std::atomic<slc_err_t> first_worker_err{SLC_OK};
    std::atomic<uint32_t> submitted_count{0u};
    auto record_worker_err = [&first_worker_err](slc_err_t ec) noexcept {
        slc_err_t expected = SLC_OK;
        (void)first_worker_err.compare_exchange_strong(
            expected, ec, std::memory_order_acq_rel, std::memory_order_acquire);
    };
    TaskGroup group = or_throw(TaskGroup::create(eng, LaneClass::fast), "TaskGroup::create");

    Status submit_loop_err = Status::ok();
    for (uint32_t i = 0u; i < kItems; ++i) {
        const uint32_t ord = i ^ 1u; // swap adjacent pairs to exercise reordering without missing-ordinal window stall
        const Status sub_group_st = group.submit_boxed(
            ord,
            Priority::p1_compute,
            [&eng, &gate, &lane, &comm, &observed_stats_ok, &submitted_count, &record_worker_err,
             gref = gate.ref(), lref = lane.ref(), ord]() noexcept {
                uint64_t ws_magic = 0u;
                const Status slot_st = with_current_slot<WorkerScratch>(
                    eng, [&ws_magic](uint32_t, WorkerScratch& ws) noexcept {
                        ws_magic = ws.magic;
                    });
                if (!slot_st) {
                    record_worker_err(to_raw(slot_st.error()));
                    return;
                }
                auto gs = gref.stats();
                auto ls = lref.stats();
                if (gs.has_value() && ls.has_value()) {
                    observed_stats_ok.fetch_add(1u, std::memory_order_relaxed);
                }
                auto lease_r = gate.acquire_sync(LaneClass::fast, 256);
                if (!lease_r.has_value()) {
                    record_worker_err(to_raw(lease_r.error()));
                    return;
                }
                Lease lease = std::move(*lease_r);
                const Status shrink_st = lease.shrink(64); // two-stage shrink
                if (!shrink_st) {
                    record_worker_err(to_raw(shrink_st.error()));
                    (void)lease.reset();
                    return;
                }

                uint32_t pid_seen = 0u;
                auto run_r = lane.run_sync(LaneClass::fast,
                                           [&pid_seen](uint32_t pid, ComputePermit& p) noexcept -> Status {
                                               p.permit_id = pid;
                                               p.invocations += 1u;
                                               pid_seen = pid;
                                               return Status::ok();
                                           });
                const Status reset_st = lease.reset();
                if (!run_r.has_value()) {
                    record_worker_err(to_raw(run_r.error()));
                    return;
                }
                if (!run_r->leaf_ok()) {
                    record_worker_err(run_r->raw_leaf_rc);
                    return;
                }
                if (!reset_st) {
                    record_worker_err(to_raw(reset_st.error()));
                    return;
                }
                std::unique_ptr<PipelineItem> item(
                    new (std::nothrow) PipelineItem{ord, ws_magic + ord + pid_seen});
                if (item == nullptr) {
                    record_worker_err(SLC_ERR_NO_MEM);
                    return;
                }
                const Status sub_st = comm.submit(ord, item);
                if (!sub_st) {
                    record_worker_err(to_raw(sub_st.error()));
                    return;
                }
                submitted_count.fetch_add(1u, std::memory_order_relaxed);
            });
        if (!sub_group_st) {
            record_worker_err(to_raw(sub_group_st.error()));
            submit_loop_err = sub_group_st;
            break;
        }
    }

    or_throw(group.seal(), "group.seal");
    or_throw(group.wait_sync(), "group.wait_sync");

    const slc_err_t worker_err = first_worker_err.load(std::memory_order_acquire);
    const uint32_t submitted = submitted_count.load(std::memory_order_acquire);
    if (worker_err != SLC_OK || !submit_loop_err || submitted != kItems) {
        std::fprintf(stderr,
                     "Worker pipeline incomplete before comm.wait_all(): err=%s submitted=%u/%u\n",
                     error_string(worker_err), submitted, kItems);
        or_throw(comm.close(), "comm.close");
        or_throw(group.close(), "group.close");
        or_throw(lane.close(), "lane.close");
        or_throw(gate.close(), "gate.close");
        or_throw(eng.close(), "eng.close");
        return 1;
    }

    or_throw(comm.wait_all(), "comm.wait_all");

    const auto cstats = or_throw(comm.stats(), "comm.stats");
    const auto ghist = or_throw(gate.wait_latency(), "gate.wait_latency");
    const auto llat = or_throw(lane.latency(), "lane.latency");

    if (committed_ordinals.size() != kItems) {
        std::fprintf(stderr, "Unexpected committed count: %zu\n", committed_ordinals.size());
        return 1;
    }
    for (uint32_t i = 0u; i < kItems; ++i) {
        if (committed_ordinals[i] != i) {
            std::fprintf(stderr, "Order mismatch at %u: got %u\n", i, committed_ordinals[i]);
            return 1;
        }
    }

    std::printf(
        "cxx_sync_pipeline ok: committed=%u/%u checksum=%llu stats_obs=%llu gate_samples=%llu lane_exec_samples=%llu\n",
        cstats.next_commit_ord,
        cstats.total_items,
        static_cast<unsigned long long>(total_checksum),
        static_cast<unsigned long long>(observed_stats_ok.load()),
        static_cast<unsigned long long>(ghist.total_samples()),
        static_cast<unsigned long long>(llat.exec.total_samples()));

    or_throw(group.close(), "group.close");
    or_throw(comm.close(), "comm.close");
    or_throw(lane.close(), "lane.close");
    or_throw(gate.close(), "gate.close");
    or_throw(eng.close(), "eng.close");
    return 0;
}
