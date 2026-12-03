#include <sluice/sluice.hpp>

#include <atomic>
#include <cstdio>
#include <cstdlib>

#define SLC_CHECK(cond)                                                          \
    do {                                                                         \
        if (!(cond)) {                                                           \
            std::fprintf(stderr, "CHECK FAILED at %s:%d: %s\n", __FILE__,        \
                         __LINE__, #cond);                                       \
            std::abort();                                                        \
        }                                                                        \
    } while (0)

static slc_err_t iso_lane_leaf(uint32_t /*permit_id*/, void* /*permit_ctx*/, void* leaf_ctx) noexcept {
    if (leaf_ctx != nullptr) {
        *static_cast<int*>(leaf_ctx) += 1;
    }
    return SLC_OK;
}

static void iso_lane_done(void* /*user_ctx*/, slc_err_t /*op_ec*/, slc_err_t /*leaf_rc*/) noexcept {}

int main() {
    sluice::EngineOptions opts;
    opts.compute_threads(2).fast_slow_weight_ratio(3).aging_threshold_seq(16);

    sluice::Engine eng;
    SLC_CHECK(sluice::Engine::create(opts, eng) == SLC_OK);
    SLC_CHECK(eng.valid());
    SLC_CHECK(eng.worker_count() == 2);

    /* SLUICE_1.2 LeaseGuard::shrink call-site test */
    {
        sluice::LeaseGuard empty_guard;
        SLC_CHECK(empty_guard.shrink(0) == SLC_ERR_INVALID_ARG);

        sluice::ByteGate gate;
        SLC_CHECK(sluice::ByteGate::create(eng, 1024, 256, true, gate) == SLC_OK);
        slc_lease_token_t tok = 0;
        SLC_CHECK(slc_gate_acquire_sync(gate.native_handle(), nullptr, 0, SLC_LANE_FAST, 512, &tok) == SLC_OK);
        sluice::LeaseGuard guard(gate.native_handle(), tok);
        SLC_CHECK(guard.shrink(256) == SLC_OK);
        SLC_CHECK(guard.shrink(0) == SLC_OK);
        SLC_CHECK(guard.shrink(0) == SLC_OK);
        SLC_CHECK(guard.shrink(1) == SLC_ERR_INVALID_ARG);
        guard.reset();
        SLC_CHECK(gate.close() == SLC_OK);
    }

    /* SLUICE_1.2 ResourceLane 4 distinct non-overloaded members (literal 0 + member pointers) */
    {
        sluice::ResourceLane lane;
        SLC_CHECK(sluice::ResourceLane::create(eng, 2, 1, nullptr, lane) == SLC_OK);

        /* Member pointers MUST be unambiguous without static_cast */
        auto pmf_sync = &sluice::ResourceLane::run_sync;
        auto pmf_async = &sluice::ResourceLane::run_async;
        auto pmf_sync_prio = &sluice::ResourceLane::run_sync_prio;
        auto pmf_async_prio = &sluice::ResourceLane::run_async_prio;
        (void)pmf_sync;
        (void)pmf_async;
        (void)pmf_sync_prio;
        (void)pmf_async_prio;

        int ran = 0;
        slc_err_t leaf_rc = SLC_ERR_INTERNAL;
        slc_op_storage_t storage{};
        slc_op_t op = nullptr;

        SLC_CHECK(lane.run_sync(nullptr, 0, SLC_LANE_FAST, &iso_lane_leaf, &ran, &leaf_rc) == SLC_OK);
        SLC_CHECK(leaf_rc == SLC_OK && ran == 1);

        SLC_CHECK(lane.run_async(nullptr, 0, SLC_LANE_FAST, &storage, &iso_lane_leaf, &ran,
                                 &iso_lane_done, nullptr, &leaf_rc, &op) == SLC_OK);
        SLC_CHECK(leaf_rc == SLC_OK && op == nullptr && ran == 2);

        /* Literal 0 MUST bind unambiguously to uint64_t priority_key */
        SLC_CHECK(lane.run_sync_prio(nullptr, 0, SLC_LANE_FAST, 0, &iso_lane_leaf, &ran, &leaf_rc) == SLC_OK);
        SLC_CHECK(leaf_rc == SLC_OK && ran == 3);

        SLC_CHECK(lane.run_async_prio(nullptr, 0, SLC_LANE_FAST, 0, &storage, &iso_lane_leaf, &ran,
                                      &iso_lane_done, nullptr, &leaf_rc, &op) == SLC_OK);
        SLC_CHECK(leaf_rc == SLC_OK && op == nullptr && ran == 4);

        slc_lane_stats_t ls{};
        SLC_CHECK(lane.stats(ls) == SLC_OK);
        SLC_CHECK(ls.abi_version == SLC_LANE_STATS_ABI_VERSION);
        SLC_CHECK(ls.total_runs == 4);
        SLC_CHECK(lane.close() == SLC_OK);
    }

    sluice::TaskGroup grp;
    SLC_CHECK(sluice::TaskGroup::create(eng, SLC_LANE_FAST, 0, grp) == SLC_OK);

    std::atomic<int> counter{0};
    for (uint32_t i = 0; i < 8; ++i) {
        SLC_CHECK(grp.submit(i, SLC_PRIO_P1_COMPUTE, [&counter]() {
            counter.fetch_add(1, std::memory_order_relaxed);
        }) == SLC_OK);
    }

    SLC_CHECK(grp.seal() == SLC_OK);
    SLC_CHECK(grp.wait_sync() == SLC_OK);
    SLC_CHECK(counter.load() == 8);
    SLC_CHECK(grp.close() == SLC_OK);

    SLC_CHECK(eng.request_close() == SLC_OK);
    SLC_CHECK(eng.request_close() == SLC_OK);
    SLC_CHECK(eng.close(5000) == SLC_OK);
    SLC_CHECK(eng.close(5000) == SLC_OK);
    SLC_CHECK(!eng.valid());

    std::printf("test_header_isolation passed\n");
    return 0;
}
