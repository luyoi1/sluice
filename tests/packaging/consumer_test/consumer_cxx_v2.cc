#include <sluice/cxx.hpp>

#include <array>
#include <atomic>
#include <chrono>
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

namespace {

struct ConsWs {
    uint64_t magic = 0x55AAu;
    uint32_t enters = 0u;
};

struct ConsPermit {
    uint32_t id = 0u;
    explicit ConsPermit(uint32_t pid) noexcept : id(pid) {}
};

void cons_ws_enter(uint32_t, ConsWs& ws) noexcept { ws.enters += 1u; }
sluice::cxx::Status cons_typed_sink(uint32_t, int&) noexcept { return sluice::cxx::Status::ok(); }
sluice::cxx::Status cons_val_sink(uint32_t, int&) noexcept { return sluice::cxx::Status::ok(); }
sluice::cxx::Status cons_async_leaf(uint32_t, ConsPermit&) noexcept { return sluice::cxx::Status::ok(); }
void cons_gate_cb(void*, slc_err_t, slc_lease_token_t) noexcept {}
void cons_lane_done(void*, slc_err_t, slc_err_t) noexcept {}

} // namespace

namespace sluice {
namespace cxx {
template <>
struct slot_type_tag<ConsWs> {
    static constexpr uint64_t value = 0xC0500001ULL;
};
} // namespace cxx
} // namespace sluice

int main() {
    using namespace sluice::cxx;

    const uint32_t ver = abi_version();
    CONS_CHECK(abi_major(ver) == 1u && ver >= SLC_ABI_VERSION_1_3);

    auto ws_ops = SlotWorkspaceOps::for_type<ConsWs>().on_task_enter<&cons_ws_enter>();
    EngineConfig cfg{};
    cfg.compute_threads = 2u;
    auto eng_res = Engine::create(cfg, ws_ops);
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
    GateRef gref = gate.ref();

    auto cq_res = CompletionQueue::create();
    CONS_CHECK(cq_res.has_value());
    CompletionQueue cq = std::move(*cq_res);

    auto lease_res = gate.acquire_sync(LaneClass::fast, 128);
    CONS_CHECK(lease_res.has_value());
    Lease lease = std::move(*lease_res);
    CONS_CHECK(lease.shrink(64).has_value());
    CONS_CHECK(lease.reset().has_value());

    OpStorage g_st;
    auto ga = gref.acquire_async(LaneClass::fast, 32, g_st, &cons_gate_cb);
    CONS_CHECK(ga.has_value() && ga->is_granted());
    CONS_CHECK(gref.release_raw(ga->take_lease().detach()).has_value());

    LaneConfig lcfg{};
    lcfg.capacity_k = 2u;
    lcfg.fast_reserve_k = 1u;
    auto lane_res = TypedResourceLane<ConsPermit>::create_ex(
        eng, lcfg, LaneOps::for_permit_with_id<ConsPermit>());
    CONS_CHECK(lane_res.has_value());
    TypedResourceLane<ConsPermit> lane = std::move(*lane_res);
    LaneRef lref = lane.untyped_ref();
    CONS_CHECK(lref.stats().has_value());

    int ran = 0;
    auto leaf_res = lane.run_sync(LaneClass::fast, [&ran](uint32_t pid, ConsPermit& p) noexcept -> Status {
        CONS_CHECK(p.id == pid);
        ran += 1;
        return Status::ok();
    });
    CONS_CHECK(leaf_res.has_value() && leaf_res->leaf_ok() && ran == 1);

    OpStorage l_st;
    auto la = lane.run_async<&cons_async_leaf>(LaneClass::fast, l_st, &cons_lane_done);
    CONS_CHECK(la.has_value() && la->is_completed() && la->result().leaf_ok());

    int pool_item = 7;
    auto tcomm_res = TypedOrderedCommitter<int, NoopDeleter<int>>::create<&cons_typed_sink>(eng, 1u, 1u);
    CONS_CHECK(tcomm_res.has_value());
    std::unique_ptr<int, NoopDeleter<int>> p_item(&pool_item);
    CONS_CHECK(tcomm_res->submit(0u, p_item).has_value());
    CONS_CHECK(tcomm_res->wait_all().has_value());
    CONS_CHECK(tcomm_res->close().has_value());

    ValueSlot<int> vslot;
    auto vcomm_res = ValueOrderedCommitter<int>::create<&cons_val_sink>(eng, 1u, 1u);
    CONS_CHECK(vcomm_res.has_value());
    CONS_CHECK(vcomm_res->submit_in_place(vslot, 0u, 99).has_value());
    CONS_CHECK(vcomm_res->wait_all().has_value());
    CONS_CHECK(vcomm_res->close().has_value());
    CONS_CHECK(vslot.is_retired());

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
    bool got_drained = false;
    const auto deadline = std::chrono::steady_clock::now() + std::chrono::seconds(5);
    while (!got_drained) {
        auto dr = cq.drain(Span<CqEvent>(evs));
        for (const CqEvent& ev : dr.events) {
            if (ev.kind() == CqEventKind::group_drained && ev.user_tag() == 0xCAFEu) {
                got_drained = true;
            } else {
                CONS_CHECK(false && "unexpected CQ event");
            }
        }
        if (!got_drained) {
            CONS_CHECK(std::chrono::steady_clock::now() < deadline);
        }
    }

    CONS_CHECK(grp.close().has_value());
    CONS_CHECK(cq.close().has_value());
    CONS_CHECK(cq.destroy().has_value());
    CONS_CHECK(lane.close().has_value());
    CONS_CHECK(gate.close().has_value());
    CONS_CHECK(eng.close().has_value());

    std::printf("consumer_cxx_v2 passed (C++=%ld)\n", static_cast<long>(__cplusplus));
    return 0;
}
