#include <sluice/sluice.hpp>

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
    sluice::EngineOptions opts;
    opts.compute_threads(2);
    sluice::Engine eng;
    CONS_CHECK(sluice::Engine::create(opts, eng) == SLC_OK);

    sluice::ByteGate gate;
    CONS_CHECK(sluice::ByteGate::create(eng, 1024, 256, true, gate) == SLC_OK);

    sluice::ResourceLane lane;
    CONS_CHECK(sluice::ResourceLane::create(eng, 2, 1, nullptr, lane) == SLC_OK);

    sluice::TaskGroup grp;
    CONS_CHECK(sluice::TaskGroup::create(eng, SLC_LANE_FAST, 0, grp) == SLC_OK);

    std::atomic<int> done{0};
    CONS_CHECK(grp.submit(0u, SLC_PRIO_P1_COMPUTE, [&]() noexcept {
        slc_lease_token_t tok = 0;
        CONS_CHECK(slc_gate_acquire_sync(gate.native_handle(), nullptr, 0u, SLC_LANE_FAST, 64, &tok) == SLC_OK);
        sluice::LeaseGuard guard(gate.native_handle(), tok);
        slc_err_t leaf_rc = SLC_OK;
        CONS_CHECK(slc_lane_run_sync(
                       lane.native_handle(), nullptr, 0u, SLC_LANE_FAST,
                       [](uint32_t, void*, void*) noexcept -> slc_err_t { return SLC_OK; },
                       nullptr, &leaf_rc) == SLC_OK);
        CONS_CHECK(leaf_rc == SLC_OK);
        done.fetch_add(1, std::memory_order_relaxed);
    }) == SLC_OK);

    CONS_CHECK(grp.seal() == SLC_OK);
    CONS_CHECK(grp.wait_sync() == SLC_OK);
    CONS_CHECK(done.load(std::memory_order_relaxed) == 1);

    slc_engine_stats_t es{};
    CONS_CHECK(eng.stats(es) == SLC_OK);
    CONS_CHECK(es.worker_count == 2u);

    slc_gate_stats_t gs{};
    CONS_CHECK(gate.stats(gs) == SLC_OK);
    CONS_CHECK(gs.total_grants == 1u);
    CONS_CHECK(gs.used_bytes == 0);

    slc_lane_stats_t ls{};
    CONS_CHECK(lane.stats(ls) == SLC_OK);
    CONS_CHECK(ls.total_runs == 1u);

    CONS_CHECK(grp.close() == SLC_OK);
    CONS_CHECK(lane.close() == SLC_OK);
    CONS_CHECK(gate.close() == SLC_OK);
    CONS_CHECK(eng.close(5000) == SLC_OK);

    std::printf("consumer_cxx17 passed\n");
    return 0;
}
