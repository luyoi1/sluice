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

int main() {
    sluice::EngineOptions opts;
    opts.compute_threads(2).fast_slow_weight_ratio(3).aging_threshold_seq(16);

    sluice::Engine eng;
    SLC_CHECK(sluice::Engine::create(opts, eng) == SLC_OK);
    SLC_CHECK(eng.valid());
    SLC_CHECK(eng.worker_count() == 2);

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
