#include <sluice/cxx.hpp>

#include <array>
#include <atomic>
#include <cstdio>
#include <cstdlib>

#define CONS_CHECK(cond)                                                         \
    do {                                                                         \
        if (!(cond)) {                                                           \
            std::fprintf(stderr, "CHECK FAILED at %s:%d: %s\n", __FILE__,        \
                         __LINE__, #cond);                                       \
            std::abort();                                                        \
        }                                                                        \
    } while (0)

int main() {
    using namespace sluice::cxx;

    const uint32_t ver = abi_version();
    CONS_CHECK(abi_major(ver) == 1u && ver >= SLC_ABI_VERSION_1_3);

    EngineConfig cfg{};
    cfg.compute_threads = 2u;
    auto eng_res = Engine::create(cfg);
    CONS_CHECK(eng_res.has_value());
    Engine eng = std::move(*eng_res);
    CONS_CHECK(eng.worker_count() == 2u);

    GateConfig gcfg{};
    gcfg.total_bytes = 1024;
    gcfg.fast_reserve_bytes = 256;
    gcfg.clamp_oversized = true;
    gcfg.enable_latency_hist = true;
    auto gate_res = ByteGate::create_ex(eng, gcfg);
    CONS_CHECK(gate_res.has_value());
    ByteGate gate = std::move(*gate_res);

    auto cq_res = CompletionQueue::create();
    CONS_CHECK(cq_res.has_value());
    CompletionQueue cq = std::move(*cq_res);

    auto lease_res = gate.acquire_sync(LaneClass::fast, 128);
    CONS_CHECK(lease_res.has_value());
    Lease lease = std::move(*lease_res);
    CONS_CHECK(lease.shrink(64).has_value());
    CONS_CHECK(lease.reset().has_value());

    LaneConfig lcfg{};
    lcfg.capacity_k = 2u;
    lcfg.fast_reserve_k = 1u;
    auto lane_res = ResourceLane::create_ex(eng, lcfg);
    CONS_CHECK(lane_res.has_value());
    ResourceLane lane = std::move(*lane_res);

    int ran = 0;
    auto leaf_res = lane.run_sync(LaneClass::fast, [&ran](uint32_t, void*) noexcept -> Status {
        ran += 1;
        return Status::ok();
    });
    CONS_CHECK(leaf_res.has_value() && leaf_res->leaf_ok() && ran == 1);

    auto grp_res = TaskGroup::create(eng, LaneClass::fast);
    CONS_CHECK(grp_res.has_value());
    TaskGroup grp = std::move(*grp_res);

    std::atomic<int> count{0};
    InPlaceTaskStorage<64> slot;
    CONS_CHECK(grp.submit_in_place(slot, 0u, Priority::p1_compute, [&count]() noexcept {
        count.fetch_add(1, std::memory_order_relaxed);
    }).has_value());

    CqNode drain_node;
    CONS_CHECK(grp.notify_on_drained(cq, drain_node, nullptr, 0xCAFEu).has_value());
    CONS_CHECK(grp.seal().has_value());
    CONS_CHECK(grp.wait_sync().has_value());
    CONS_CHECK(count.load() == 1);

    std::array<CqEvent, 8> evs{};
    auto dr = cq.drain(Span<CqEvent>(evs));
    CONS_CHECK(dr.size() == 1u);
    CONS_CHECK(dr.events[0].kind() == CqEventKind::group_drained);
    CONS_CHECK(dr.events[0].user_tag() == 0xCAFEu);

    CONS_CHECK(grp.close().has_value());
    CONS_CHECK(cq.close().has_value());
    CONS_CHECK(cq.destroy().has_value());
    CONS_CHECK(lane.close().has_value());
    CONS_CHECK(gate.close().has_value());
    CONS_CHECK(eng.close().has_value());

    std::printf("consumer_cxx_v2 passed (C++=%ld)\n", static_cast<long>(__cplusplus));
    return 0;
}
