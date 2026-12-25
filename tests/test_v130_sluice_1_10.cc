/*
 * C++17 (-fno-exceptions -fno-rtti) concurrency & TSan stress test for SLUICE_1.10:
 *   1. 4-writer concurrent TraceRing overwrite-oldest (64-slot ring, 200,000 events)
 *      + 1-reader concurrent slc_engine_drain_trace(): verifies 0 data races & 0 torn reads.
 *   2. Multi-threaded slc_gate_release_batch & slc_lane_release_permit_batch stress.
 */

#include <sluice/sluice_c.h>

#include <atomic>
#include <cinttypes>
#include <cstdint>
#include <cstdio>
#include <cstdlib>
#include <thread>

#define CXX110_CHECK(cond)                                                     \
    do {                                                                       \
        if (!(cond)) {                                                         \
            std::fprintf(stderr, "test_v130_sluice_1_10 FAILED %s:%d: %s\n",   \
                         __FILE__, __LINE__, #cond);                           \
            std::abort();                                                      \
        }                                                                      \
    } while (0)

static void test_trace_overwrite_seqlock_tsan_stress() noexcept {
    static constexpr int kWriters = 4;
    static constexpr int kEventsPerWriter = 50000; /* 200,000 total events across 64-slot ring */

    slc_engine_options_t eopts{};
    CXX110_CHECK(slc_engine_options_init(&eopts, sizeof(eopts)) == SLC_OK);
    eopts.compute_threads = 1u;
    eopts.trace_ring_capacity = 64u;
    eopts.trace_init_mask = SLC_TRACE_MASK_CANCEL;
    eopts.flags = SLC_FLAG_TRACE_OVERWRITE_OLDEST;

    slc_engine_t eng = nullptr;
    CXX110_CHECK(slc_engine_create(&eopts, &eng) == SLC_OK);

    slc_group_t grp = nullptr;
    CXX110_CHECK(slc_group_create(eng, SLC_LANE_FAST, 0u, &grp) == SLC_OK);

    std::atomic<bool> stop_reader{false};
    std::atomic<uint64_t> total_drained{0u};
    std::atomic<uint64_t> overwritten_drains{0u};

    std::thread reader([eng, &stop_reader, &total_drained, &overwritten_drains]() noexcept {
        slc_trace_event_t buf[64];
        while (!stop_reader.load(std::memory_order_acquire)) {
            size_t cnt = 0u;
            uint64_t dropped = 0u;
            uint32_t flags = 0u;
            CXX110_CHECK(slc_engine_drain_trace(eng, buf, 64u, &cnt, &dropped, &flags) == SLC_OK);
            if ((flags & SLC_TRACE_DRAIN_FLAG_OVERWRITTEN) != 0u) {
                overwritten_drains.fetch_add(1u, std::memory_order_relaxed);
            }
            /* Verify zero torn fields on every drained event */
            for (size_t i = 0u; i < cnt; ++i) {
                CXX110_CHECK(buf[i].event_seq > 0u);
                CXX110_CHECK(buf[i].kind == SLC_TRACE_EV_CANCEL_TRIGGER);
                CXX110_CHECK(buf[i].primitive == SLC_TRACE_PRIM_GROUP);
                CXX110_CHECK(buf[i].status_code == SLC_ERR_CANCELLED);
                CXX110_CHECK(buf[i].cancel_source == SLC_CANCEL_SRC_GROUP_CANCEL_API);
                CXX110_CHECK(buf[i].ordinal == 42u);
            }
            total_drained.fetch_add(static_cast<uint64_t>(cnt), std::memory_order_relaxed);
        }
    });

    std::thread writers[kWriters];
    for (int w = 0; w < kWriters; ++w) {
        writers[w] = std::thread([grp]() noexcept {
            for (int i = 0; i < kEventsPerWriter; ++i) {
                CXX110_CHECK(slc_group_request_cancel(grp, 42u, SLC_ERR_CANCELLED) == SLC_OK);
            }
        });
    }

    for (int w = 0; w < kWriters; ++w) {
        writers[w].join();
    }
    stop_reader.store(true, std::memory_order_release);
    reader.join();

    /* Final drain after all writers finished */
    slc_trace_event_t tail[64];
    size_t cnt = 0u;
    uint64_t dropped = 0u;
    uint32_t flags = 0u;
    CXX110_CHECK(slc_engine_drain_trace(eng, tail, 64u, &cnt, &dropped, &flags) == SLC_OK);
    for (size_t i = 0u; i < cnt; ++i) {
        CXX110_CHECK(tail[i].event_seq > 0u);
        CXX110_CHECK(tail[i].kind == SLC_TRACE_EV_CANCEL_TRIGGER);
        CXX110_CHECK(tail[i].ordinal == 42u);
    }

    CXX110_CHECK(slc_group_destroy(grp) == SLC_OK);
    CXX110_CHECK(slc_engine_destroy(eng, 5000u) == SLC_OK);
    std::printf("[SLUICE_1.10] TraceRing overwrite-oldest 4W+1R 200k events TSan stress PASSED "
                "(drained=%" PRIu64 ", dropped=%" PRIu64 ", ov_drains=%" PRIu64 ")\n",
                total_drained.load() + static_cast<uint64_t>(cnt),
                dropped, overwritten_drains.load());
}

static void test_batch_release_concurrent_stress() noexcept {
    static constexpr int kThreads = 4;
    static constexpr int kRounds = 500;
    static constexpr size_t kBatch = 8u;

    slc_engine_options_t eopts{};
    CXX110_CHECK(slc_engine_options_init(&eopts, sizeof(eopts)) == SLC_OK);
    eopts.compute_threads = 2u;
    slc_engine_t eng = nullptr;
    CXX110_CHECK(slc_engine_create(&eopts, &eng) == SLC_OK);

    slc_gate_t gate = nullptr;
    CXX110_CHECK(slc_gate_create(eng, 65536, 16384, false, &gate) == SLC_OK);

    slc_lane_options_t lopts{};
    CXX110_CHECK(slc_lane_options_init(&lopts, sizeof(lopts)) == SLC_OK);
    lopts.capacity_k = 64u;
    lopts.fast_reserve_k = 16u;
    lopts.flags = SLC_LANE_FLAG_PERMIT_TOKEN;
    slc_lane_t lane = nullptr;
    CXX110_CHECK(slc_lane_create_ex(eng, &lopts, &lane) == SLC_OK);

    std::thread threads[kThreads];
    for (int t = 0; t < kThreads; ++t) {
        threads[t] = std::thread([gate, lane]() noexcept {
            slc_lease_token_t leases[kBatch];
            slc_permit_token_t permits[kBatch];
            for (int r = 0; r < kRounds; ++r) {
                size_t got_l = 0u;
                for (size_t i = 0u; i < kBatch; ++i) {
                    if (slc_gate_try_acquire(gate, nullptr, 0u, SLC_LANE_FAST, 128, &leases[got_l]) == SLC_OK) {
                        ++got_l;
                    }
                }
                if (got_l > 0u) {
                    size_t rel = 0u;
                    CXX110_CHECK(slc_gate_release_batch(gate, leases, got_l, &rel) == SLC_OK);
                    CXX110_CHECK(rel == got_l);
                }

                size_t got_p = 0u;
                for (size_t i = 0u; i < kBatch; ++i) {
                    slc_lane_permit_t p{};
                    if (slc_lane_try_acquire_permit(lane, nullptr, 0u, SLC_LANE_FAST, &p) == SLC_OK) {
                        permits[got_p++] = p.token;
                    }
                }
                if (got_p > 0u) {
                    size_t rel = 0u;
                    CXX110_CHECK(slc_lane_release_permit_batch(lane, permits, got_p, &rel) == SLC_OK);
                    CXX110_CHECK(rel == got_p);
                }
            }
        });
    }
    for (int t = 0; t < kThreads; ++t) {
        threads[t].join();
    }

    slc_gate_stats_t gst{};
    gst.struct_size = sizeof(gst);
    gst.abi_version = SLC_GATE_STATS_ABI_VERSION;
    CXX110_CHECK(slc_gate_get_stats(gate, &gst) == SLC_OK);
    CXX110_CHECK(gst.used_bytes == 0 && gst.active_leases == 0u);

    slc_lane_stats_t lst{};
    lst.struct_size = sizeof(lst);
    lst.abi_version = SLC_LANE_STATS_ABI_VERSION;
    CXX110_CHECK(slc_lane_get_stats(lane, &lst) == SLC_OK);
    CXX110_CHECK(lst.active_permits == 0u);

    CXX110_CHECK(slc_lane_destroy(lane) == SLC_OK);
    CXX110_CHECK(slc_gate_destroy(gate) == SLC_OK);
    CXX110_CHECK(slc_engine_destroy(eng, 5000u) == SLC_OK);
    std::printf("[SLUICE_1.10] Concurrent gate/lane release_batch stress PASSED\n");
}

int main() {
    test_trace_overwrite_seqlock_tsan_stress();
    test_batch_release_concurrent_stress();
    std::printf("test_v130_sluice_1_10 PASSED\n");
    return 0;
}
