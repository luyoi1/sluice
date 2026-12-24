/*
 * C++17 (-fno-exceptions -fno-rtti, SLUICE_CXX_FORBID_HEAP_ALLOC=1) unit & zero-alloc test
 * for SLUICE_1.9 (v1.1.0) C++ wrappers:
 *   - OrderedCommitter::watch_window_ex / cancel_window_watch / complete_batch (0 heap alloc)
 *   - CompletionQueue::close_and_quiesce
 *   - GateConfig::max_cancel_groups / LaneConfig::max_cancel_groups
 *   - Engine::post_batch (all-intrusive 0 heap alloc)
 */

#include <sluice/cxx.hpp>

#include <atomic>
#include <cstdint>
#include <cstdio>
#include <cstdlib>

extern "C" {
uint64_t sluice_test_malloc_calls() noexcept;
uint64_t sluice_test_free_calls() noexcept;
}

using namespace sluice::cxx;

#define CXX19_CHECK(cond)                                                     \
    do {                                                                      \
        if (!(cond)) {                                                        \
            std::fprintf(stderr, "test_v110_cxx_sluice_1_9 FAILED %s:%d: %s\n", \
                         __FILE__, __LINE__, #cond);                          \
            std::abort();                                                     \
        }                                                                     \
    } while (0)

static slc_err_t cxx_sink64(uint64_t ord, void* /*art*/, void* ctx) noexcept {
    auto* next_ord = static_cast<uint64_t*>(ctx);
    CXX19_CHECK(ord == *next_ord);
    ++(*next_ord);
    return SLC_OK;
}

static void cxx_batch_work(uint32_t /*slot_id*/, void* /*slot_ws*/, void* ctx) noexcept {
    static_cast<std::atomic<uint32_t>*>(ctx)->fetch_add(1u, std::memory_order_release);
}

static void test_committer_cxx_zero_alloc(Engine& eng) noexcept {
    auto cq_r = CompletionQueue::create();
    CXX19_CHECK(cq_r.has_value());
    auto cq = std::move(*cq_r);

    uint64_t committed = 0u;
    CommitterConfig cfg{};
    cfg.total_items = 0u;
    cfg.max_reorder_window = 4u;
    cfg.drain_mode = CommitterDrainMode::manual_pull;
    cfg.max_window_watches = 0u; // default 16 inline slots (0 extra heap alloc)

    auto comm_r = OrderedCommitter::create_ex(eng, cfg, &cxx_sink64, nullptr, &committed);
    CXX19_CHECK(comm_r.has_value());
    auto comm = std::move(*comm_r);

    CqNode nodes[4];

    /* Hot-path zero heap allocation verification for watch_window_ex + cancel + complete_batch */
    const uint64_t m0 = sluice_test_malloc_calls();
    const uint64_t f0 = sluice_test_free_calls();
    auto w0 = comm.watch_window_ex(4u, cq, nodes[0], nullptr, 10u);
    CXX19_CHECK(w0.has_value() && !w0->ready_now && w0->token != 0u);
    auto w1 = comm.watch_window_ex(kCommitterWatchNextAdvance, cq, nodes[1], nullptr, 20u);
    CXX19_CHECK(w1.has_value() && !w1->ready_now && w1->token != 0u);
    auto w2 = comm.watch_window_ex(5u, cq, nodes[2], nullptr, 30u);
    CXX19_CHECK(w2.has_value() && !w2->ready_now && w2->token != 0u);

    auto c2 = comm.cancel_window_watch(w2->token);
    CXX19_CHECK(c2.has_value() && *c2 == true);
    /* Stale cancel is idempotent false */
    auto c2_again = comm.cancel_window_watch(w2->token);
    CXX19_CHECK(c2_again.has_value() && *c2_again == false);

    slc_committer_batch_item_t batch[4] = {
        {3u, nullptr},
        {2u, nullptr},
        {1u, nullptr},
        {0u, nullptr},
    };
    std::size_t submitted = 0u;
    CXX19_CHECK(comm.complete_batch(Span<const slc_committer_batch_item_t>(batch, 4u), submitted).has_value());
    CXX19_CHECK(submitted == 4u);

    auto dr = comm.drain_ready(1u);
    CXX19_CHECK(dr.status.has_value() && dr.drained == 1u);

    CqEvent evs[4];
    auto cq_res = cq.drain(Span<CqEvent>(evs, 4u));
    CXX19_CHECK(cq_res.size() == 2u);
    CXX19_CHECK(sluice_test_malloc_calls() == m0);
    CXX19_CHECK(sluice_test_free_calls() == f0);

    /* Drain remaining 3 items, finish, and quiesce CQ */
    auto dr2 = comm.drain_ready(4u);
    CXX19_CHECK(dr2.status.has_value() && dr2.drained == 3u && committed == 4u);
    CXX19_CHECK(comm.finish(4u).has_value());
    CXX19_CHECK(comm.close().has_value());

    uint64_t active = 99u;
    CXX19_CHECK(cq.close_and_quiesce(&active).has_value());
    CXX19_CHECK(active == 0u);
    CXX19_CHECK(cq.destroy().has_value());

    /* Heap-allocated watch slots (> 16) */
    CommitterConfig cfg_big{};
    cfg_big.total_items = 0u;
    cfg_big.max_reorder_window = 2u;
    cfg_big.drain_mode = CommitterDrainMode::manual_pull;
    cfg_big.max_window_watches = 32u;
    auto comm_big_r = OrderedCommitter::create_ex(eng, cfg_big, &cxx_sink64, nullptr, &committed);
    CXX19_CHECK(comm_big_r.has_value());
    CXX19_CHECK(comm_big_r->close().has_value());
}

static void test_gate_lane_max_cancel_groups(Engine& eng) noexcept {
    GateConfig gcfg{};
    gcfg.total_bytes = 8192;
    gcfg.max_cancel_groups = 64u;
    auto gate_r = ByteGate::create_ex(eng, gcfg);
    CXX19_CHECK(gate_r.has_value());
    CXX19_CHECK(gate_r->close().has_value());

    LaneConfig lcfg{};
    lcfg.capacity_k = 2u;
    lcfg.max_cancel_groups = 64u;
    auto lane_r = ResourceLane::create_ex(eng, lcfg);
    CXX19_CHECK(lane_r.has_value());
    CXX19_CHECK(lane_r->close().has_value());
}

static void test_engine_post_batch_zero_alloc(Engine& eng) noexcept {
    slc_task_node_t nodes[8];
    for (int i = 0; i < 8; ++i) {
        CXX19_CHECK(slc_task_node_init(&nodes[i], sizeof(nodes[i])) == SLC_OK);
    }
    std::atomic<uint32_t> done{0u};
    slc_engine_batch_item_t items[8]{};
    for (int i = 0; i < 8; ++i) {
        items[i].node_or_null = &nodes[i];
        items[i].fn = &cxx_batch_work;
        items[i].task_ctx = &done;
        items[i].prio = SLC_PRIO_P1_COMPUTE;
        items[i].lane_cls = SLC_LANE_FAST;
    }

    const uint64_t m0 = sluice_test_malloc_calls();
    const uint64_t f0 = sluice_test_free_calls();
    std::size_t submitted = 0u;
    CXX19_CHECK(eng.post_batch(Span<const slc_engine_batch_item_t>(items, 8u), submitted).has_value());
    CXX19_CHECK(submitted == 8u);
    CXX19_CHECK(sluice_test_malloc_calls() == m0);
    CXX19_CHECK(sluice_test_free_calls() == f0);

    while (done.load(std::memory_order_acquire) < 8u) {
    }
}

int main() {
    EngineConfig ecfg{};
    ecfg.compute_threads = 2u;
    auto eng_r = Engine::create(ecfg);
    CXX19_CHECK(eng_r.has_value());
    auto eng = std::move(*eng_r);

    test_committer_cxx_zero_alloc(eng);
    test_gate_lane_max_cancel_groups(eng);
    test_engine_post_batch_zero_alloc(eng);

    CXX19_CHECK(eng.request_close().has_value());
    CXX19_CHECK(eng.close().has_value());
    std::printf("test_v110_cxx_sluice_1_9 PASSED\n");
    return 0;
}
