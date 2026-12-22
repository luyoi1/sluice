#include <sluice/sluice_c.h>

#include "core/latency_hist.h"

#include <atomic>
#include <cassert>
#include <chrono>
#include <condition_variable>
#include <cstddef>
#include <cstdio>
#include <cstdlib>
#include <cstring>
#include <mutex>
#include <thread>
#include <vector>

#if defined(SLUICE_ENABLE_TEST_HOOKS)
#if defined(_WIN32)
#define SLUICE_TEST_HOOK_EXPORT __declspec(dllexport)
#else
#define SLUICE_TEST_HOOK_EXPORT __attribute__((visibility("default")))
#endif

namespace {
std::atomic<int> g_committer_wait_enter_count{0};
} // namespace

extern "C" SLUICE_TEST_HOOK_EXPORT void sluice_test_on_committer_wait_enter(void) {
    g_committer_wait_enter_count.fetch_add(1, std::memory_order_release);
}
#endif

namespace {

#define CHECK(cond)                                                                         \
    do {                                                                                    \
        if (!(cond)) {                                                                      \
            std::fprintf(stderr, "FAIL %s:%d: %s\n", __FILE__, __LINE__, #cond);            \
            std::abort();                                                                   \
        }                                                                                   \
    } while (0)

uint64_t sum_buckets(const slc_latency_hist_t& h) {
    uint64_t s = 0;
    for (uint32_t i = 0; i < SLC_LATENCY_BUCKETS; ++i) {
        s += h.buckets[i];
    }
    return s;
}

void bg_work_fn(uint32_t /*slot_id*/, void* /*ws*/, void* ctx) {
    auto* cnt = static_cast<std::atomic<uint64_t>*>(ctx);
    cnt->fetch_add(1u, std::memory_order_relaxed);
}

slc_err_t short_leaf_fn(uint32_t /*permit_id*/, void* /*permit_ctx*/, void* leaf_ctx) {
    auto* cnt = static_cast<std::atomic<uint64_t>*>(leaf_ctx);
    cnt->fetch_add(1u, std::memory_order_relaxed);
    return SLC_OK;
}

struct AsyncLaneCtx {
    std::atomic<uint32_t>* remaining;
};

void async_lane_done_cb(void* ctx, slc_err_t op_ec, slc_err_t leaf_rc) {
    CHECK(op_ec == SLC_OK);
    CHECK(leaf_rc == SLC_OK);
    auto* c = static_cast<AsyncLaneCtx*>(ctx);
    c->remaining->fetch_sub(1u, std::memory_order_release);
}

/* Unit test: LatencyHistogram locked/unlocked zero & underflow protection (F-13) */
void test_latency_hist_unit() {
    sluice::core::LatencyHistogram h_locked;
    h_locked.record_zero_locked();
    h_locked.record_us_locked(0u);
    /* Underflow: end_ns < start_ns must clamp to 0 us without wrapping */
    h_locked.record_ns_diff_locked(500000u, 100000u);
    h_locked.record_ns_diff_locked(100000u, 100000u + 25000u); /* 25 us */
    h_locked.record_us_locked(100u);

    slc_latency_hist_t snap{};
    h_locked.snapshot(snap);
    CHECK(snap.total_samples == 5u);
    CHECK(snap.sum_us == 125u);
    CHECK(snap.max_us == 100u);
    CHECK(snap.buckets[0] == 3u);
    CHECK(sum_buckets(snap) == 5u);

    sluice::core::LatencyHistogram h_unlocked;
    h_unlocked.record_us(0u);
    h_unlocked.record_ns_diff(900000u, 200000u); /* underflow -> 0 us */
    h_unlocked.record_us(64u);
    slc_latency_hist_t snap2{};
    h_unlocked.snapshot(snap2);
    CHECK(snap2.total_samples == 3u);
    CHECK(snap2.sum_us == 64u);
    CHECK(snap2.max_us == 64u);
    CHECK(snap2.buckets[0] == 2u);
    CHECK(sum_buckets(snap2) == 3u);

    /* ExecHistShard alignment and accumulate_into */
    sluice::core::ExecHistShard shards[2];
    CHECK((reinterpret_cast<uintptr_t>(&shards[0]) % sluice::core::kCacheLineBytes) == 0u);
    CHECK((reinterpret_cast<uintptr_t>(&shards[1]) % sluice::core::kCacheLineBytes) == 0u);
    shards[0].hist.record_us_locked(10u);
    shards[1].hist.record_us_locked(40u);
    shards[1].hist.record_zero_locked();

    slc_latency_hist_t agg{};
    agg.struct_size = static_cast<uint32_t>(sizeof(agg));
    agg.abi_version = SLC_LATENCY_HIST_ABI_VERSION;
    shards[0].hist.snapshot(agg);
    shards[1].hist.accumulate_into(agg);
    CHECK(agg.struct_size == sizeof(agg));
    CHECK(agg.abi_version == SLC_LATENCY_HIST_ABI_VERSION);
    CHECK(agg.total_samples == 3u);
    CHECK(agg.sum_us == 50u);
    CHECK(agg.max_us == 40u);
    CHECK(agg.buckets[0] == 1u);
    CHECK(sum_buckets(agg) == 3u);
}

/* Probe-1: ByteGate high-concurrency + concurrent get_stats + active Engine tasks */
void test_probe1_gate_stats_engine_concurrency() {
    slc_engine_options_t eopts{};
    eopts.struct_size = sizeof(eopts);
    eopts.abi_version = SLC_ABI_VERSION_1_4;
    eopts.compute_threads = 4;

    slc_engine_t eng = nullptr;
    CHECK(slc_engine_create(&eopts, &eng) == SLC_OK);

    slc_gate_options_t gopts{};
    gopts.struct_size = sizeof(gopts);
    gopts.abi_version = SLC_ABI_VERSION_1_4;
    gopts.total_bytes = 4096;
    gopts.fast_reserve_bytes = 1024;
    gopts.flags = SLC_FLAG_LATENCY_HIST;

    slc_gate_t gate = nullptr;
    CHECK(slc_gate_create_ex(eng, &gopts, &gate) == SLC_OK);

    constexpr int kGateWorkers = 4;
    constexpr int kOpsPerWorker = 4000;
    constexpr int kBgTasks = 2000;

    slc_engine_stats_t es_before{};
    es_before.struct_size = sizeof(es_before);
    es_before.abi_version = SLC_ABI_VERSION_1_4;
    CHECK(slc_engine_get_stats(eng, &es_before) == SLC_OK);

    std::atomic<bool> stop_readers{false};
    std::atomic<uint64_t> bg_done{0};
    std::atomic<uint64_t> total_grants{0};

    /* Background stats & latency reader thread */
    std::thread reader([&]() {
        slc_gate_stats_t gs{};
        gs.struct_size = sizeof(gs);
        gs.abi_version = SLC_ABI_VERSION_1_5;
        slc_latency_hist_t wh{};
        wh.struct_size = sizeof(wh);
        wh.abi_version = SLC_ABI_VERSION_1_3;
        slc_engine_stats_t es{};
        es.struct_size = sizeof(es);
        es.abi_version = SLC_ABI_VERSION_1_4;
        while (!stop_readers.load(std::memory_order_acquire)) {
            CHECK(slc_gate_get_stats(gate, &gs) == SLC_OK);
            CHECK(slc_gate_get_latency(gate, &wh) == SLC_OK);
            CHECK(slc_engine_get_stats(eng, &es) == SLC_OK);
            CHECK(gs.total_bytes == 4096);
            CHECK(gs.fast_reserve_bytes == 1024);
        }
    });

    /* Background engine task poster thread */
    std::thread poster([&]() {
        for (int i = 0; i < kBgTasks; ++i) {
            CHECK(slc_engine_post(eng, SLC_PRIO_P1_COMPUTE, SLC_LANE_FAST,
                                  &bg_work_fn, &bg_done, nullptr) == SLC_OK);
        }
    });

    /* Gate acquire/release workers (mix of fast try_acquire and queued acquire_sync) */
    std::vector<std::thread> workers;
    for (int t = 0; t < kGateWorkers; ++t) {
        workers.emplace_back([&, t]() {
            uint64_t local_grants = 0;
            for (int i = 0; i < kOpsPerWorker; ++i) {
                slc_lease_token_t lease = 0;
                const slc_lane_class_t cls = ((i + t) % 4 == 0) ? SLC_LANE_SLOW : SLC_LANE_FAST;
                const int64_t bytes = ((i % 7) == 0) ? 1024 : 256;
                slc_err_t rc = slc_gate_try_acquire(gate, nullptr, 0, cls, bytes, &lease);
                if (rc == SLC_ERR_BUSY) {
                    rc = slc_gate_acquire_sync(gate, nullptr, 0, cls, bytes, &lease);
                }
                CHECK(rc == SLC_OK);
                CHECK(lease != 0u);
                ++local_grants;
                CHECK(slc_gate_release(gate, lease) == SLC_OK);
            }
            total_grants.fetch_add(local_grants, std::memory_order_relaxed);
        });
    }

    for (auto& w : workers) {
        w.join();
    }
    poster.join();
    while (bg_done.load(std::memory_order_acquire) < static_cast<uint64_t>(kBgTasks)) {
        std::this_thread::yield();
    }
    /* Wait boundedly until priority_pool.cc updates completed_tasks after bg_work_fn returns */
    slc_engine_stats_t es_after{};
    es_after.struct_size = sizeof(es_after);
    es_after.abi_version = SLC_ABI_VERSION_1_4;
    const auto eng_deadline = std::chrono::steady_clock::now() + std::chrono::seconds(5);
    for (;;) {
        CHECK(slc_engine_get_stats(eng, &es_after) == SLC_OK);
        if ((es_after.completed_tasks - es_before.completed_tasks) >=
            static_cast<uint64_t>(kBgTasks)) {
            break;
        }
        CHECK(std::chrono::steady_clock::now() < eng_deadline);
        std::this_thread::yield();
    }
    CHECK((es_after.completed_tasks - es_before.completed_tasks) ==
          static_cast<uint64_t>(kBgTasks));

    stop_readers.store(true, std::memory_order_release);
    reader.join();

    slc_gate_stats_t gs{};
    gs.struct_size = sizeof(gs);
    gs.abi_version = SLC_ABI_VERSION_1_5;
    CHECK(slc_gate_get_stats(gate, &gs) == SLC_OK);
    CHECK(gs.active_leases == 0u);
    CHECK(gs.used_bytes == 0);
    CHECK(gs.queued_fast == 0u);
    CHECK(gs.queued_slow == 0u);
    CHECK(gs.total_grants == total_grants.load(std::memory_order_relaxed));
    CHECK(gs.total_grants == static_cast<uint64_t>(kGateWorkers * kOpsPerWorker));

    slc_latency_hist_t wh{};
    wh.struct_size = sizeof(wh);
    wh.abi_version = SLC_ABI_VERSION_1_3;
    CHECK(slc_gate_get_latency(gate, &wh) == SLC_OK);
    CHECK(wh.total_samples == gs.total_grants);
    CHECK(sum_buckets(wh) == wh.total_samples);

    CHECK(slc_gate_destroy(gate) == SLC_OK);
    CHECK(slc_engine_destroy(eng, 5000) == SLC_OK);
}

struct BarrierLeafCtx {
    std::atomic<int>* arrived;
    int target;
    std::atomic<uint64_t>* execs;
};

slc_err_t barrier_leaf_fn(uint32_t /*permit_id*/, void* /*permit_ctx*/, void* leaf_ctx) {
    auto* ctx = static_cast<BarrierLeafCtx*>(leaf_ctx);
    ctx->execs->fetch_add(1u, std::memory_order_relaxed);
    ctx->arrived->fetch_add(1, std::memory_order_acq_rel);
    while (ctx->arrived->load(std::memory_order_acquire) < ctx->target) {
        std::this_thread::yield();
    }
    return SLC_OK;
}

/* Probe-4B: Legacy ResourceLane K=1,3,8,16,17,32 with SLC_FLAG_LATENCY_HIST + dynamic set_limit */
void test_probe4_legacy_lane_sharded_hist(uint32_t capacity_k, int num_threads) {
    CHECK(num_threads >= 1);
    const int kBarrierRounds = (capacity_k == 17u) ? 5 : 0;
    CHECK(kBarrierRounds == 0 || static_cast<uint32_t>(num_threads) <= capacity_k);
    slc_engine_options_t eopts{};
    eopts.struct_size = sizeof(eopts);
    eopts.abi_version = SLC_ABI_VERSION_1_4;
    eopts.compute_threads = 2;

    slc_engine_t eng = nullptr;
    CHECK(slc_engine_create(&eopts, &eng) == SLC_OK);

    slc_lane_options_t lopts{};
    lopts.struct_size = sizeof(lopts);
    lopts.abi_version = SLC_ABI_VERSION_1_4;
    lopts.capacity_k = capacity_k;
    lopts.fast_reserve_k = (capacity_k > 1u) ? 1u : 0u;
    lopts.flags = SLC_FLAG_LATENCY_HIST;

    slc_lane_t lane = nullptr;
    CHECK(slc_lane_create_ex(eng, &lopts, &lane) == SLC_OK);

    const int kSyncPerThread = (num_threads > 4) ? 300 : 1500;
    const int kAsyncPerThread = (num_threads > 4) ? 100 : 500;

    std::atomic<uint64_t> leaf_execs{0};

    /* For K=17 with 17 concurrent threads, run barrier waves before set_limit so all 17
     * permits (including pid=0 and pid=16 both mapping to shard 0) execute concurrently. */
    if (kBarrierRounds > 0) {
        std::vector<std::atomic<int>> round_arrived(static_cast<size_t>(kBarrierRounds));
        for (int r = 0; r < kBarrierRounds; ++r) {
            round_arrived[static_cast<size_t>(r)].store(0, std::memory_order_relaxed);
        }
        std::vector<std::thread> bthreads;
        bthreads.reserve(static_cast<size_t>(num_threads));
        for (int t = 0; t < num_threads; ++t) {
            bthreads.emplace_back([&]() {
                for (int r = 0; r < kBarrierRounds; ++r) {
                    BarrierLeafCtx bctx{&round_arrived[static_cast<size_t>(r)], num_threads,
                                        &leaf_execs};
                    slc_err_t leaf_rc = SLC_ERR_INTERNAL;
                    CHECK(slc_lane_run_sync(lane, nullptr, 0, SLC_LANE_FAST, &barrier_leaf_fn,
                                            &bctx, &leaf_rc) == SLC_OK);
                    CHECK(leaf_rc == SLC_OK);
                }
            });
        }
        for (auto& bt : bthreads) {
            bt.join();
        }
    }

    std::atomic<bool> stop_bg{false};

    /* Concurrent get_latency + dynamic set_limit thread (verifies F-12 immutability;
     * cross-field snapshot invariants are checked after writers join). */
    std::thread observer([&]() {
        slc_latency_hist_t wh{};
        wh.struct_size = sizeof(wh);
        wh.abi_version = SLC_ABI_VERSION_1_3;
        slc_latency_hist_t eh{};
        eh.struct_size = sizeof(eh);
        eh.abi_version = SLC_ABI_VERSION_1_3;
        uint32_t step = 0;
        while (!stop_bg.load(std::memory_order_acquire)) {
            CHECK(slc_lane_get_latency(lane, &wh, &eh) == SLC_OK);
            CHECK(wh.struct_size == sizeof(wh));
            CHECK(wh.abi_version == SLC_LATENCY_HIST_ABI_VERSION);
            CHECK(eh.struct_size == sizeof(eh));
            CHECK(eh.abi_version == SLC_LATENCY_HIST_ABI_VERSION);
            if (capacity_k > 2u && (step % 16u) == 0u) {
                const uint32_t new_lim = ((step / 16u) % 2u == 0u) ? (capacity_k / 2u) : capacity_k;
                const uint32_t new_res = (new_lim > 1u) ? 1u : 0u;
                CHECK(slc_lane_set_limit(lane, new_lim, new_res) == SLC_OK);
            }
            ++step;
        }
    });

    std::vector<std::thread> workers;
    workers.reserve(static_cast<size_t>(num_threads));
    for (int t = 0; t < num_threads; ++t) {
        workers.emplace_back([&, t]() {
            for (int i = 0; i < kSyncPerThread; ++i) {
                slc_err_t leaf_rc = SLC_ERR_INTERNAL;
                const slc_lane_class_t cls = ((i + t) % 5 == 0) ? SLC_LANE_SLOW : SLC_LANE_FAST;
                CHECK(slc_lane_run_sync(lane, nullptr, 0, cls, &short_leaf_fn, &leaf_execs,
                                        &leaf_rc) == SLC_OK);
                CHECK(leaf_rc == SLC_OK);
            }

            /* Exercise op_state.cc Pass 1c record_exec_latency_ns(permit_id, t0, t1) */
            std::vector<slc_op_storage_t> storages(static_cast<size_t>(kAsyncPerThread));
            std::atomic<uint32_t> remaining{0};
            AsyncLaneCtx actx{&remaining};
            for (int i = 0; i < kAsyncPerThread; ++i) {
                slc_err_t leaf_rc = SLC_OK;
                slc_op_t op = nullptr;
                remaining.fetch_add(1u, std::memory_order_relaxed);
                slc_err_t rc = slc_lane_run_async(lane, nullptr, 0, SLC_LANE_FAST, &storages[static_cast<size_t>(i)],
                                                  &short_leaf_fn, &leaf_execs,
                                                  &async_lane_done_cb, &actx, &leaf_rc, &op);
                if (rc == SLC_OK) {
                    CHECK(leaf_rc == SLC_OK);
                    remaining.fetch_sub(1u, std::memory_order_relaxed);
                } else {
                    CHECK(rc == SLC_PENDING);
                }
            }
            while (remaining.load(std::memory_order_acquire) > 0u) {
                std::this_thread::yield();
            }
        });
    }

    for (auto& w : workers) {
        w.join();
    }
    stop_bg.store(true, std::memory_order_release);
    observer.join();

    const uint64_t expected_runs =
        static_cast<uint64_t>(num_threads) *
        static_cast<uint64_t>(kBarrierRounds + kSyncPerThread + kAsyncPerThread);
    CHECK(leaf_execs.load(std::memory_order_relaxed) == expected_runs);

    slc_lane_stats_t ls{};
    ls.struct_size = sizeof(ls);
    ls.abi_version = SLC_ABI_VERSION_1_5;
    CHECK(slc_lane_get_stats(lane, &ls) == SLC_OK);
    CHECK(ls.active_permits == 0u);
    CHECK(ls.total_runs == expected_runs);

    /* Quiescent repeated read checks header preservation (PR2-M1) & cross-field invariants (PR2-M3) */
    slc_latency_hist_t wh{};
    wh.struct_size = sizeof(wh);
    wh.abi_version = SLC_ABI_VERSION_1_3;
    slc_latency_hist_t eh{};
    eh.struct_size = sizeof(eh);
    eh.abi_version = SLC_ABI_VERSION_1_3;
    for (int pass = 0; pass < 2; ++pass) {
        CHECK(slc_lane_get_latency(lane, &wh, &eh) == SLC_OK);
        CHECK(wh.struct_size == sizeof(wh));
        CHECK(wh.abi_version == SLC_LATENCY_HIST_ABI_VERSION);
        CHECK(eh.struct_size == sizeof(eh));
        CHECK(eh.abi_version == SLC_LATENCY_HIST_ABI_VERSION);
        CHECK(wh.total_samples == expected_runs);
        CHECK(eh.total_samples == expected_runs);
        CHECK(wh.max_us <= wh.sum_us);
        CHECK(eh.max_us <= eh.sum_us);
        CHECK(sum_buckets(wh) == expected_runs);
        CHECK(sum_buckets(eh) == expected_runs);
    }

    /* Short-prefix read must preserve header and leave bytes past struct_size untouched */
    {
        constexpr size_t kShortSize = offsetof(slc_latency_hist_t, total_samples) + sizeof(uint64_t);
        slc_latency_hist_t short_eh{};
        std::memset(&short_eh, 0xA5, sizeof(short_eh));
        short_eh.struct_size = static_cast<uint32_t>(kShortSize);
        short_eh.abi_version = SLC_ABI_VERSION_1_3;
        CHECK(slc_lane_get_latency(lane, nullptr, &short_eh) == SLC_OK);
        CHECK(short_eh.struct_size == kShortSize);
        CHECK(short_eh.abi_version == SLC_LATENCY_HIST_ABI_VERSION);
        CHECK(short_eh.total_samples == expected_runs);
        const auto* raw = reinterpret_cast<const unsigned char*>(&short_eh);
        for (size_t b = kShortSize; b < sizeof(short_eh); ++b) {
            CHECK(raw[b] == 0xA5);
        }
    }

    CHECK(slc_lane_destroy(lane) == SLC_OK);
    CHECK(slc_engine_destroy(eng, 5000) == SLC_OK);
}

/* Probe-4C: Token Mode ResourceLane with SLC_FLAG_LATENCY_HIST (F-13) */
void test_probe4_token_lane_hist() {
    slc_engine_options_t eopts{};
    eopts.struct_size = sizeof(eopts);
    eopts.abi_version = SLC_ABI_VERSION_1_4;
    eopts.compute_threads = 2;

    slc_engine_t eng = nullptr;
    CHECK(slc_engine_create(&eopts, &eng) == SLC_OK);

    slc_lane_options_t lopts{};
    lopts.struct_size = sizeof(lopts);
    lopts.abi_version = SLC_ABI_VERSION_1_4;
    lopts.capacity_k = 8;
    lopts.fast_reserve_k = 2;
    lopts.flags = SLC_FLAG_LATENCY_HIST | SLC_LANE_FLAG_PERMIT_TOKEN;

    slc_lane_t lane = nullptr;
    CHECK(slc_lane_create_ex(eng, &lopts, &lane) == SLC_OK);

    constexpr int kThreads = 4;
    constexpr int kOpsPerThread = 1500;
    std::atomic<uint64_t> acquired{0};

    std::vector<std::thread> workers;
    for (int t = 0; t < kThreads; ++t) {
        workers.emplace_back([&]() {
            for (int i = 0; i < kOpsPerThread; ++i) {
                slc_lane_permit_t p{};
                slc_err_t rc = slc_lane_try_acquire_permit(lane, nullptr, 0, SLC_LANE_FAST, &p);
                while (rc == SLC_ERR_BUSY) {
                    std::this_thread::yield();
                    rc = slc_lane_try_acquire_permit(lane, nullptr, 0, SLC_LANE_FAST, &p);
                }
                CHECK(rc == SLC_OK);
                CHECK(p.token != 0u);
                acquired.fetch_add(1u, std::memory_order_relaxed);
                CHECK(slc_lane_release_permit(lane, p.token) == SLC_OK);
                /* Stale token must fail without adding an exec_hist sample */
                CHECK(slc_lane_release_permit(lane, p.token) == SLC_ERR_INVALID_ARG);
            }
        });
    }
    for (auto& w : workers) {
        w.join();
    }

    const uint64_t expected = static_cast<uint64_t>(kThreads * kOpsPerThread);
    CHECK(acquired.load(std::memory_order_relaxed) == expected);

    slc_latency_hist_t wh{};
    wh.struct_size = sizeof(wh);
    wh.abi_version = SLC_ABI_VERSION_1_3;
    slc_latency_hist_t eh{};
    eh.struct_size = sizeof(eh);
    eh.abi_version = SLC_ABI_VERSION_1_3;
    CHECK(slc_lane_get_latency(lane, &wh, &eh) == SLC_OK);
    CHECK(wh.total_samples == expected);
    CHECK(eh.total_samples == expected);
    CHECK(sum_buckets(wh) == expected);
    CHECK(sum_buckets(eh) == expected);

    CHECK(slc_lane_destroy(lane) == SLC_OK);
    CHECK(slc_engine_destroy(eng, 5000) == SLC_OK);
}

void cq_wake_cb(void* ctx) {
    auto* wakes = static_cast<std::atomic<uint64_t>*>(ctx);
    wakes->fetch_add(1u, std::memory_order_release);
}

/* CQ MPSC concurrency test (validates F-02 Z0..Z4 layout under multi-producer contention) */
void test_cq_mpsc_concurrency(bool with_wake) {
    std::atomic<uint64_t> wakes{0};
    slc_cq_options_t opts{};
    opts.struct_size = sizeof(opts);
    opts.abi_version = SLC_ABI_VERSION_1_3;
    opts.wake_fn = with_wake ? &cq_wake_cb : nullptr;
    opts.wake_ctx = with_wake ? &wakes : nullptr;

    slc_cq_t cq = nullptr;
    CHECK(slc_cq_create(&opts, &cq) == SLC_OK);

    constexpr int kProducers = 4;
    constexpr int kEventsPerProducer = 4000;
    constexpr uint64_t kTotalEvents =
        static_cast<uint64_t>(kProducers) * static_cast<uint64_t>(kEventsPerProducer);

    std::vector<std::vector<slc_cq_node_t>> nodes(kProducers);
    for (int p = 0; p < kProducers; ++p) {
        nodes[p].resize(kEventsPerProducer);
        for (int i = 0; i < kEventsPerProducer; ++i) {
            CHECK(slc_cq_node_init(&nodes[p][i], sizeof(slc_cq_node_t)) == SLC_OK);
        }
    }

    std::atomic<uint64_t> drained{0};
    std::vector<uint8_t> seen(static_cast<size_t>(kTotalEvents), 0u);

    std::thread consumer([&]() {
        slc_cq_event_t evs[64];
        uint32_t flags = 0;
        uint64_t local_drained = 0;
        while (local_drained < kTotalEvents) {
            const size_t n = slc_cq_drain(cq, evs, 64, &flags);
            if (n == 0u) {
                std::this_thread::yield();
                continue;
            }
            for (size_t i = 0; i < n; ++i) {
                CHECK(evs[i].kind == SLC_CQ_EVENT_USER_NODE);
                CHECK(evs[i].op_ec == SLC_OK);
                const uint64_t tag = evs[i].user_tag;
                const uint64_t p_raw = tag >> 32;
                const uint64_t seq_raw = tag & UINT64_C(0xFFFFFFFF);
                CHECK(p_raw >= 1u && p_raw <= static_cast<uint64_t>(kProducers));
                CHECK(seq_raw >= 1u && seq_raw <= static_cast<uint64_t>(kEventsPerProducer));
                const size_t slot =
                    static_cast<size_t>(p_raw - 1u) * static_cast<size_t>(kEventsPerProducer) +
                    static_cast<size_t>(seq_raw - 1u);
                CHECK(seen[slot] == 0u);
                seen[slot] = 1u;
            }
            local_drained += n;
        }
        drained.store(local_drained, std::memory_order_release);
    });

    std::vector<std::thread> producers;
    for (int p = 0; p < kProducers; ++p) {
        producers.emplace_back([&, p]() {
            for (int i = 0; i < kEventsPerProducer; ++i) {
                const uint64_t tag =
                    (static_cast<uint64_t>(p + 1) << 32) | static_cast<uint64_t>(i + 1);
                CHECK(slc_cq_post(cq, &nodes[p][i], nullptr, tag, SLC_OK) == SLC_OK);
            }
        });
    }

    for (auto& th : producers) {
        th.join();
    }
    consumer.join();

    CHECK(drained.load(std::memory_order_acquire) == kTotalEvents);
    for (size_t idx = 0; idx < seen.size(); ++idx) {
        CHECK(seen[idx] == 1u);
    }
    if (with_wake) {
        CHECK(wakes.load(std::memory_order_acquire) > 0u);
    }

    CHECK(slc_cq_close(cq) == SLC_OK);
    CHECK(slc_cq_destroy(cq) == SLC_OK);
}

/* Multi-round CQ drain -> re-arm wake_fn -> producer post -> bounded wake verification (PR2-M4) */
void test_cq_multi_round_rearm_wake() {
    std::atomic<uint64_t> wakes{0};
    slc_cq_options_t opts{};
    opts.struct_size = sizeof(opts);
    opts.abi_version = SLC_ABI_VERSION_1_3;
    opts.wake_fn = &cq_wake_cb;
    opts.wake_ctx = &wakes;

    slc_cq_t cq = nullptr;
    CHECK(slc_cq_create(&opts, &cq) == SLC_OK);

    constexpr int kRounds = 8;
    constexpr size_t kBurstCount = 70u; /* > 64 batch size to exercise SLC_CQ_FLAG_MORE -> empty re-arm */
    std::vector<slc_cq_node_t> nodes(kBurstCount);
    for (size_t i = 0; i < kBurstCount; ++i) {
        CHECK(slc_cq_node_init(&nodes[i], sizeof(slc_cq_node_t)) == SLC_OK);
    }

    std::atomic<int> round_ready_for_post{0};
    std::atomic<bool> burst_posted{false};
    std::atomic<bool> final_ready{false};

    std::thread producer([&]() {
        for (int r = 1; r <= kRounds; ++r) {
            while (round_ready_for_post.load(std::memory_order_acquire) < r) {
                std::this_thread::yield();
            }
            const uint64_t tag = (static_cast<uint64_t>(r) << 32) | 1u;
            CHECK(slc_cq_post(cq, &nodes[0], nullptr, tag, SLC_OK) == SLC_OK);
        }
        /* Burst phase: post > 64 events while consumer waits for burst_posted */
        while (round_ready_for_post.load(std::memory_order_acquire) < kRounds + 1) {
            std::this_thread::yield();
        }
        for (size_t i = 0; i < kBurstCount; ++i) {
            const uint64_t tag = (UINT64_C(0xB0) << 32) | static_cast<uint64_t>(i + 1u);
            CHECK(slc_cq_post(cq, &nodes[i], nullptr, tag, SLC_OK) == SLC_OK);
        }
        burst_posted.store(true, std::memory_order_release);

        /* Final post after MORE -> empty re-arm */
        while (!final_ready.load(std::memory_order_acquire)) {
            std::this_thread::yield();
        }
        CHECK(slc_cq_post(cq, &nodes[0], nullptr, UINT64_C(0xF1000001), SLC_OK) == SLC_OK);
    });

    slc_cq_event_t evs[64];
    auto drain_until_empty = [&]() {
        for (;;) {
            uint32_t flags = 0u;
            const size_t n = slc_cq_drain(cq, evs, 64u, &flags);
            if (n == 0u) {
                CHECK((flags & SLC_CQ_FLAG_MORE) == 0u);
                break;
            }
        }
    };

    for (int r = 1; r <= kRounds; ++r) {
        drain_until_empty();
        const uint64_t wakes_before = wakes.load(std::memory_order_acquire);
        round_ready_for_post.store(r, std::memory_order_release);

        /* Consumer waits strictly on non-blocking wake_fn signal (never polling slc_cq_drain) */
        const auto deadline = std::chrono::steady_clock::now() + std::chrono::seconds(3);
        while (wakes.load(std::memory_order_acquire) == wakes_before) {
            CHECK(std::chrono::steady_clock::now() < deadline);
            std::this_thread::yield();
        }

        uint32_t flags = 0u;
        size_t n = 0u;
        while ((n = slc_cq_drain(cq, evs, 64u, &flags)) == 0u) {
            CHECK(std::chrono::steady_clock::now() < deadline);
            std::this_thread::yield();
        }
        CHECK(n == 1u);
        CHECK(evs[0].kind == SLC_CQ_EVENT_USER_NODE);
        CHECK(evs[0].op_ec == SLC_OK);
        CHECK(evs[0].user_tag == ((static_cast<uint64_t>(r) << 32) | 1u));
    }

    /* Deterministic MORE -> empty -> re-arm -> wake phase */
    drain_until_empty();
    const uint64_t wakes_before_burst = wakes.load(std::memory_order_acquire);
    round_ready_for_post.store(kRounds + 1, std::memory_order_release);
    const auto burst_deadline = std::chrono::steady_clock::now() + std::chrono::seconds(3);
    while (!burst_posted.load(std::memory_order_acquire) ||
           wakes.load(std::memory_order_acquire) == wakes_before_burst) {
        CHECK(std::chrono::steady_clock::now() < burst_deadline);
        std::this_thread::yield();
    }

    uint32_t fl = 0u;
    size_t n1 = slc_cq_drain(cq, evs, 64u, &fl);
    CHECK(n1 == 64u);
    CHECK((fl & SLC_CQ_FLAG_MORE) != 0u);

    size_t n2 = slc_cq_drain(cq, evs, 64u, &fl);
    CHECK(n2 == kBurstCount - 64u);
    CHECK((fl & SLC_CQ_FLAG_MORE) == 0u);

    /* Ensure re-arm on empty drain works after MORE batch too */
    drain_until_empty();
    const uint64_t wakes_before_final = wakes.load(std::memory_order_acquire);
    final_ready.store(true, std::memory_order_release);
    const auto final_deadline = std::chrono::steady_clock::now() + std::chrono::seconds(3);
    while (wakes.load(std::memory_order_acquire) == wakes_before_final) {
        CHECK(std::chrono::steady_clock::now() < final_deadline);
        std::this_thread::yield();
    }
    size_t nf = 0u;
    while ((nf = slc_cq_drain(cq, evs, 64u, &fl)) == 0u) {
        CHECK(std::chrono::steady_clock::now() < final_deadline);
        std::this_thread::yield();
    }
    CHECK(nf == 1u);
    CHECK(evs[0].user_tag == UINT64_C(0xF1000001));

    producer.join();
    CHECK(wakes.load(std::memory_order_acquire) >= static_cast<uint64_t>(kRounds + 2));

    CHECK(slc_cq_close(cq) == SLC_OK);
    CHECK(slc_cq_destroy(cq) == SLC_OK);
}

struct CommitterSinkState {
    uint64_t expected_next = 0;
    uint64_t committed_count = 0;
    std::atomic<uint64_t>* destroyed_count = nullptr;
};

struct HeapArtifact {
    uint64_t ordinal;
    std::atomic<uint64_t>* destroyed_counter;
    std::vector<uint64_t>* destroyed_order = nullptr;
};

slc_err_t committer_sink64(uint64_t ordinal, void* artifact, void* ctx) {
    auto* st = static_cast<CommitterSinkState*>(ctx);
    auto* a = static_cast<HeapArtifact*>(artifact);
    CHECK(a != nullptr);
    CHECK(a->ordinal == ordinal);
    CHECK(ordinal == st->expected_next);
    ++st->expected_next;
    ++st->committed_count;
    return SLC_OK;
}

void committer_destroy_artifact(void* artifact) {
    auto* a = static_cast<HeapArtifact*>(artifact);
    if (a != nullptr) {
        if (a->destroyed_order != nullptr) {
            a->destroyed_order->push_back(a->ordinal);
        }
        a->destroyed_counter->fetch_add(1u, std::memory_order_relaxed);
        delete a;
    }
}

/* OrderedCommitterCore non-power-of-2 window_size ring wrap, exact logical bound & full-cap cleanup */
void test_committer_non_pow2_ring_wrap() {
    slc_engine_options_t eopts{};
    eopts.struct_size = sizeof(eopts);
    eopts.abi_version = SLC_ABI_VERSION_1_5;
    eopts.compute_threads = 2;

    slc_engine_t eng = nullptr;
    CHECK(slc_engine_create(&eopts, &eng) == SLC_OK);

    const uint32_t non_pow2_windows[] = {3u, 5u, 7u, 13u, 100u};

    for (uint32_t win : non_pow2_windows) {
        /* 1. MANUAL_PULL: exact logical window enforcement + out-of-order wrap across slot_cap_ */
        {
            std::atomic<uint64_t> destroyed{0};
            CommitterSinkState sink_st{0u, 0u, &destroyed};

            slc_committer_options_t copts{};
            copts.struct_size = sizeof(copts);
            copts.abi_version = SLC_ABI_VERSION_1_5;
            copts.total_items = 0u; /* unbounded streaming */
            copts.max_reorder_window = win;
            copts.drain_mode = SLC_COMMITTER_DRAIN_MANUAL_PULL;
            copts.sink_fn = &committer_sink64;
            copts.destroy_artifact = &committer_destroy_artifact;
            copts.sink_ctx = &sink_st;

            slc_committer_t comm = nullptr;
            CHECK(slc_committer_create_ex(eng, &copts, &comm) == SLC_OK);

            slc_committer_stats_t cs{};
            cs.struct_size = sizeof(cs);
            cs.abi_version = SLC_ABI_VERSION_1_5;
            CHECK(slc_committer_get_stats(comm, &cs) == SLC_OK);
            CHECK(cs.window_size == win);

            /* Submit 4 full windows of items in reverse chunks (crosses both window_size & next_pow2(win)) */
            const uint64_t total_items = static_cast<uint64_t>(win) * 4u + 3u;
            uint64_t base = 0u;
            while (base < total_items) {
                const uint64_t chunk = (total_items - base < win) ? (total_items - base) : win;
                /* Exact boundary: base + win must ALWAYS be rejected with SLC_ERR_BUSY */
                HeapArtifact probe{base + win, &destroyed};
                CHECK(slc_committer_try_submit(comm, base + win, &probe) == SLC_ERR_BUSY);

                /* Submit chunk in reverse order (ord = base + chunk - 1 down to base) */
                for (uint64_t k = chunk; k > 0u; --k) {
                    const uint64_t ord = base + k - 1u;
                    auto* art = new HeapArtifact{ord, &destroyed};
                    CHECK(slc_committer_try_submit(comm, ord, art) == SLC_OK);
                }
                /* Even when window is full and slot_cap_ > win, base + win is still SLC_ERR_BUSY */
                CHECK(slc_committer_try_submit(comm, base + win, &probe) == SLC_ERR_BUSY);

                uint32_t drained = 0u;
                CHECK(slc_committer_drain_ready(comm, static_cast<uint32_t>(chunk), &drained) == SLC_OK);
                CHECK(drained == chunk);
                base += chunk;
            }

            CHECK(slc_committer_finish(comm, total_items) == SLC_OK);
            CHECK(sink_st.committed_count == total_items);
            CHECK(destroyed.load(std::memory_order_relaxed) == total_items);
            CHECK(slc_committer_destroy(comm) == SLC_OK);
        }

        /* 2. ENGINE_P0 (AUTO_DRAIN): concurrent out-of-order wrap across multiple slot_cap_ cycles */
        {
            std::atomic<uint64_t> destroyed{0};
            CommitterSinkState sink_st{0u, 0u, &destroyed};
            const uint64_t total_items = static_cast<uint64_t>(win) * 3u + 2u;

            slc_committer_options_t copts{};
            copts.struct_size = sizeof(copts);
            copts.abi_version = SLC_ABI_VERSION_1_5;
            copts.total_items = total_items;
            copts.max_reorder_window = win;
            copts.drain_mode = SLC_COMMITTER_DRAIN_ENGINE_P0;
            copts.sink_fn = &committer_sink64;
            copts.destroy_artifact = &committer_destroy_artifact;
            copts.sink_ctx = &sink_st;

            slc_committer_t comm = nullptr;
            CHECK(slc_committer_create_ex(eng, &copts, &comm) == SLC_OK);

            for (uint64_t base = 0u; base < total_items; base += win) {
                const uint64_t chunk = (total_items - base < win) ? (total_items - base) : win;
                for (uint64_t k = chunk; k > 0u; --k) {
                    const uint64_t ord = base + k - 1u;
                    auto* art = new HeapArtifact{ord, &destroyed};
                    CHECK(slc_committer_submit(comm, static_cast<uint32_t>(ord), art) == SLC_OK);
                }
            }
            CHECK(slc_committer_wait_all(comm, nullptr, nullptr) == SLC_OK);
            CHECK(sink_st.committed_count == total_items);
            CHECK(destroyed.load(std::memory_order_relaxed) == total_items);
            CHECK(slc_committer_destroy(comm) == SLC_OK);
        }

        /* 3. Early destroy with buffered artifacts occupying physical slots:
         *    verifies destroy_remaining_slots_locked() destroys all remaining slots in
         *    ascending ordinal order (PR2-M2) with 0 ASan leak! */
        {
            std::atomic<uint64_t> destroyed{0};
            std::vector<uint64_t> destroyed_order;
            CommitterSinkState sink_st{0u, 0u, &destroyed};

            slc_committer_options_t copts{};
            copts.struct_size = sizeof(copts);
            copts.abi_version = SLC_ABI_VERSION_1_5;
            copts.total_items = 0u;
            copts.max_reorder_window = win;
            copts.drain_mode = SLC_COMMITTER_DRAIN_MANUAL_PULL;
            copts.sink_fn = &committer_sink64;
            copts.destroy_artifact = &committer_destroy_artifact;
            copts.sink_ctx = &sink_st;

            slc_committer_t comm = nullptr;
            CHECK(slc_committer_create_ex(eng, &copts, &comm) == SLC_OK);

            /* Advance next_commit_ord_ to win */
            for (uint64_t i = 0u; i < win; ++i) {
                auto* art = new HeapArtifact{i, &destroyed, &destroyed_order};
                CHECK(slc_committer_try_submit(comm, i, art) == SLC_OK);
            }
            uint32_t drained = 0u;
            CHECK(slc_committer_drain_ready(comm, win, &drained) == SLC_OK);
            CHECK(drained == win);

            /* Buffer (win - 1) out-of-order items skipping ord == win (so they stay buffered) */
            const uint64_t buffered_cnt = (win > 1u) ? (win - 1u) : 0u;
            for (uint64_t i = 1u; i < win; ++i) {
                auto* art = new HeapArtifact{win + i, &destroyed, &destroyed_order};
                CHECK(slc_committer_try_submit(comm, win + i, art) == SLC_OK);
            }
            /* Destroy without draining -> all buffered artifacts destroyed in ascending ordinal order */
            CHECK(slc_committer_destroy(comm) == SLC_OK);
            CHECK(destroyed.load(std::memory_order_relaxed) == win + buffered_cnt);
            CHECK(destroyed_order.size() == win + buffered_cnt);
            for (uint64_t i = 0u; i < win; ++i) {
                CHECK(destroyed_order[static_cast<size_t>(i)] == i);
            }
            for (uint64_t i = 1u; i < win; ++i) {
                CHECK(destroyed_order[static_cast<size_t>(win + i - 1u)] == win + i);
            }
        }

        /* 4. Direct submit to high physical slot ord == win (plus wrapped ord == win + 1)
         *    under MANUAL_PULL without draining -> destroy (PR2-m2 & PR2-M2 ascending order) */
        {
            std::atomic<uint64_t> destroyed{0};
            std::vector<uint64_t> destroyed_order;
            CommitterSinkState sink_st{0u, 0u, &destroyed};

            slc_committer_options_t copts{};
            copts.struct_size = sizeof(copts);
            copts.abi_version = SLC_ABI_VERSION_1_5;
            copts.total_items = 0u;
            copts.max_reorder_window = win;
            copts.drain_mode = SLC_COMMITTER_DRAIN_MANUAL_PULL;
            copts.sink_fn = &committer_sink64;
            copts.destroy_artifact = &committer_destroy_artifact;
            copts.sink_ctx = &sink_st;

            slc_committer_t comm = nullptr;
            CHECK(slc_committer_create_ex(eng, &copts, &comm) == SLC_OK);

            for (uint64_t i = 0u; i < win; ++i) {
                auto* art = new HeapArtifact{i, &destroyed, &destroyed_order};
                CHECK(slc_committer_try_submit(comm, i, art) == SLC_OK);
            }
            uint32_t drained = 0u;
            CHECK(slc_committer_drain_ready(comm, win, &drained) == SLC_OK);
            CHECK(drained == win);

            /* Submit ord == win (occupies physical slot win & slot_mask_, e.g., slot 3 for W=3,
             * slot 7 for W=7) and ord == win + 1 (wraps to physical slot 0 for W=3,7) */
            auto* art_hi = new HeapArtifact{win, &destroyed, &destroyed_order};
            CHECK(slc_committer_try_submit(comm, win, art_hi) == SLC_OK);
            uint64_t extra = 1u;
            if (win > 1u) {
                auto* art_wrap = new HeapArtifact{win + 1u, &destroyed, &destroyed_order};
                CHECK(slc_committer_try_submit(comm, win + 1u, art_wrap) == SLC_OK);
                extra = 2u;
            }

            CHECK(slc_committer_destroy(comm) == SLC_OK);
            CHECK(destroyed.load(std::memory_order_relaxed) == win + extra);
            CHECK(destroyed_order.size() == win + extra);
            for (uint64_t i = 0u; i < win + extra; ++i) {
                CHECK(destroyed_order[static_cast<size_t>(i)] == i);
            }
        }
    }

    CHECK(slc_engine_destroy(eng, 5000) == SLC_OK);
}

struct GateCancelOpState {
    std::atomic<bool> done{false};
    std::atomic<slc_err_t> ec{SLC_OK};
    std::atomic<slc_lease_token_t> lease{0};
};

void gate_cancel_cb(void* ctx, slc_err_t ec, slc_lease_token_t lease) {
    auto* st = static_cast<GateCancelOpState*>(ctx);
    st->ec.store(ec, std::memory_order_relaxed);
    st->lease.store(lease, std::memory_order_relaxed);
    st->done.store(true, std::memory_order_release);
}

/* GroupCore cancel_snapshot_ isolation: concurrent submit/get_stats + queued Gate/Lane ops (PR2-M5) */
void test_group_cancel_snapshot_concurrency() {
    slc_engine_options_t eopts{};
    eopts.struct_size = sizeof(eopts);
    eopts.abi_version = SLC_ABI_VERSION_1_5;
    eopts.compute_threads = 4;

    slc_engine_t eng = nullptr;
    CHECK(slc_engine_create(&eopts, &eng) == SLC_OK);

    /* Part 1: Concurrent Group tasks + request_cancel + lock-free get_stats */
    {
        slc_group_t grp = nullptr;
        CHECK(slc_group_create(eng, SLC_LANE_FAST, 0u, &grp) == SLC_OK);

        std::atomic<uint64_t> ran{0};
        std::atomic<bool> stop_reader{false};

        std::thread reader([&]() {
            slc_group_stats_t gs{};
            gs.struct_size = sizeof(gs);
            gs.abi_version = SLC_ABI_VERSION_1_5;
            while (!stop_reader.load(std::memory_order_acquire)) {
                CHECK(slc_group_get_stats(grp, &gs) == SLC_OK);
            }
        });

        constexpr int kSubmitters = 4;
        constexpr uint32_t kTasksPerSubmitter = 500;
        std::vector<std::thread> submitters;
        for (int t = 0; t < kSubmitters; ++t) {
            submitters.emplace_back([&, t]() {
                for (uint32_t i = 0; i < kTasksPerSubmitter; ++i) {
                    const uint32_t ord = static_cast<uint32_t>(t) * kTasksPerSubmitter + i;
                    slc_err_t rc = slc_group_submit(grp, ord, SLC_PRIO_P1_COMPUTE,
                                                    nullptr, 0u, &bg_work_fn, &ran, nullptr);
                    CHECK(rc == SLC_OK || rc == SLC_ERR_CANCELLED);
                    if (t == 0 && i == kTasksPerSubmitter / 2u) {
                        CHECK(slc_group_request_cancel(grp, kTasksPerSubmitter, SLC_ERR_CANCELLED) == SLC_OK);
                    }
                }
            });
        }

        for (auto& th : submitters) {
            th.join();
        }
        CHECK(slc_group_seal(grp) == SLC_OK);
        CHECK(slc_group_wait_sync(grp, nullptr, nullptr) == SLC_OK);
        stop_reader.store(true, std::memory_order_release);
        reader.join();

        slc_group_stats_t gs{};
        gs.struct_size = sizeof(gs);
        gs.abi_version = SLC_ABI_VERSION_1_5;
        CHECK(slc_group_get_stats(grp, &gs) == SLC_OK);
        CHECK(gs.cancel_active == 1u);
        CHECK(gs.completed_tasks == gs.submitted_tasks);
        CHECK(gs.skipped_cancelled_tasks <= gs.completed_tasks);
        CHECK(ran.load(std::memory_order_relaxed) + gs.skipped_cancelled_tasks == gs.submitted_tasks);

        CHECK(slc_group_destroy(grp) == SLC_OK);
    }

    /* Part 2 (PR2-M5): Queued ByteGate ops on both sides of cancel watermark */
    {
        slc_gate_t gate = nullptr;
        CHECK(slc_gate_create(eng, 1024, 0, false, &gate) == SLC_OK);

        slc_group_t grp = nullptr;
        CHECK(slc_group_create(eng, SLC_LANE_FAST, 0u, &grp) == SLC_OK);

        /* Saturate full ByteGate budget so subsequent group ops queue */
        slc_lease_token_t blocker = 0u;
        CHECK(slc_gate_try_acquire(gate, nullptr, 0u, SLC_LANE_FAST, 1024, &blocker) == SLC_OK);
        CHECK(blocker != 0u);

        slc_op_storage_t st_below1{}, st_above1{}, st_below2{}, st_above2{};
        GateCancelOpState res_below1{}, res_above1{}, res_below2{}, res_above2{};
        slc_lease_token_t l_dummy = 0u;
        slc_op_t op_b1 = nullptr, op_a1 = nullptr, op_b2 = nullptr, op_a2 = nullptr;

        CHECK(slc_gate_acquire_async(gate, grp, 5u, SLC_LANE_FAST, 512,
                                     &st_below1, &gate_cancel_cb, &res_below1,
                                     &l_dummy, &op_b1) == SLC_PENDING);
        CHECK(slc_gate_acquire_async(gate, grp, 10u, SLC_LANE_FAST, 512,
                                     &st_above1, &gate_cancel_cb, &res_above1,
                                     &l_dummy, &op_a1) == SLC_PENDING);

        CHECK(slc_group_request_cancel(grp, 10u, SLC_ERR_TIMEOUT) == SLC_OK);
        CHECK(res_above1.done.load(std::memory_order_acquire));
        CHECK(res_above1.ec.load(std::memory_order_relaxed) == SLC_ERR_TIMEOUT);
        CHECK(res_above1.lease.load(std::memory_order_relaxed) == 0u);
        CHECK(!res_below1.done.load(std::memory_order_acquire));

        /* Post-cancel submissions: ordinal < 10 queues, ordinal >= 10 rejects with SLC_ERR_TIMEOUT */
        CHECK(slc_gate_acquire_async(gate, grp, 7u, SLC_LANE_FAST, 512,
                                     &st_below2, &gate_cancel_cb, &res_below2,
                                     &l_dummy, &op_b2) == SLC_PENDING);
        CHECK(slc_gate_acquire_async(gate, grp, 12u, SLC_LANE_FAST, 512,
                                     &st_above2, &gate_cancel_cb, &res_above2,
                                     &l_dummy, &op_a2) == SLC_ERR_TIMEOUT);
        CHECK(!res_above2.done.load(std::memory_order_acquire));

        /* Release blocker -> drain_fifo_with_gen_locked wakes below-watermark ops */
        CHECK(slc_gate_release(gate, blocker) == SLC_OK);
        CHECK(res_below1.done.load(std::memory_order_acquire));
        CHECK(res_below1.ec.load(std::memory_order_relaxed) == SLC_OK);
        CHECK(res_below1.lease.load(std::memory_order_relaxed) != 0u);
        CHECK(res_below2.done.load(std::memory_order_acquire));
        CHECK(res_below2.ec.load(std::memory_order_relaxed) == SLC_OK);
        CHECK(res_below2.lease.load(std::memory_order_relaxed) != 0u);

        CHECK(slc_gate_release(gate, res_below1.lease.load(std::memory_order_relaxed)) == SLC_OK);
        CHECK(slc_gate_release(gate, res_below2.lease.load(std::memory_order_relaxed)) == SLC_OK);

        CHECK(slc_group_seal(grp) == SLC_OK);
        CHECK(slc_group_wait_sync(grp, nullptr, nullptr) == SLC_OK);
        slc_group_stats_t gs{};
        gs.struct_size = sizeof(gs);
        gs.abi_version = SLC_ABI_VERSION_1_5;
        CHECK(slc_group_get_stats(grp, &gs) == SLC_OK);
        CHECK(gs.pending_ops == 0u);
        CHECK(gs.term_reason == SLC_ERR_TIMEOUT);
        CHECK(gs.term_ord == 10u);

        CHECK(slc_group_destroy(grp) == SLC_OK);
        CHECK(slc_gate_destroy(gate) == SLC_OK);
    }

    /* Part 3 (PR2-M5): Queued Token-Mode ResourceLane ops racing request_cancel vs release_permit */
    {
        slc_lane_options_t lopts{};
        lopts.struct_size = sizeof(lopts);
        lopts.abi_version = SLC_ABI_VERSION_1_4;
        lopts.capacity_k = 1u;
        lopts.fast_reserve_k = 0u;
        lopts.flags = SLC_LANE_FLAG_PERMIT_TOKEN;
        slc_lane_t lane = nullptr;
        CHECK(slc_lane_create_ex(eng, &lopts, &lane) == SLC_OK);

        slc_cq_options_t copts{};
        copts.struct_size = sizeof(copts);
        copts.abi_version = SLC_ABI_VERSION_1_3;
        slc_cq_t cq = nullptr;
        CHECK(slc_cq_create(&copts, &cq) == SLC_OK);

        slc_op_attrs_t attrs{};
        CHECK(slc_op_attrs_init(&attrs, sizeof(attrs)) == SLC_OK);
        attrs.cq_or_null = cq;

        constexpr int kRaceRounds = 20;
        for (int r = 0; r < kRaceRounds; ++r) {
            slc_group_t grp = nullptr;
            CHECK(slc_group_create(eng, SLC_LANE_FAST, 0u, &grp) == SLC_OK);

            slc_lane_permit_t blocker{};
            CHECK(slc_lane_try_acquire_permit(lane, nullptr, 0u, SLC_LANE_FAST, &blocker) == SLC_OK);

            slc_op_storage_t st_b{}, st_a1{}, st_a2{};
            slc_lane_permit_t p_dummy{};
            slc_op_t op_b = nullptr, op_a1 = nullptr, op_a2 = nullptr;

            CHECK(slc_lane_acquire_permit_async(lane, grp, 5u, SLC_LANE_FAST, &attrs, &st_b,
                                                reinterpret_cast<void*>(uintptr_t(5)),
                                                &p_dummy, &op_b) == SLC_PENDING);
            CHECK(slc_lane_acquire_permit_async(lane, grp, 10u, SLC_LANE_FAST, &attrs, &st_a1,
                                                reinterpret_cast<void*>(uintptr_t(10)),
                                                &p_dummy, &op_a1) == SLC_PENDING);
            CHECK(slc_lane_acquire_permit_async(lane, grp, 20u, SLC_LANE_FAST, &attrs, &st_a2,
                                                reinterpret_cast<void*>(uintptr_t(20)),
                                                &p_dummy, &op_a2) == SLC_PENDING);

            /* Race Group cancel publication against Lane release_permit drain_fifo_with_gen_locked */
            std::atomic<int> ready{0};
            std::thread cancel_th([&]() {
                ready.fetch_add(1, std::memory_order_acq_rel);
                while (ready.load(std::memory_order_acquire) < 2) {
                    std::this_thread::yield();
                }
                CHECK(slc_group_request_cancel(grp, 10u, SLC_ERR_TIMEOUT) == SLC_OK);
            });
            std::thread release_th([&]() {
                ready.fetch_add(1, std::memory_order_acq_rel);
                while (ready.load(std::memory_order_acquire) < 2) {
                    std::this_thread::yield();
                }
                CHECK(slc_lane_release_permit(lane, blocker.token) == SLC_OK);
            });
            cancel_th.join();
            release_th.join();

            /* Drain all 3 CQ events and verify exact cancel reason vs grant */
            int got = 0;
            bool saw_below = false;
            bool saw_a1 = false;
            bool saw_a2 = false;
            const auto deadline = std::chrono::steady_clock::now() + std::chrono::seconds(3);
            while (got < 3) {
                slc_cq_event_t evs[8];
                uint32_t fl = 0u;
                const size_t n = slc_cq_drain(cq, evs, 8u, &fl);
                if (n == 0u) {
                    CHECK(std::chrono::steady_clock::now() < deadline);
                    std::this_thread::yield();
                    continue;
                }
                for (size_t i = 0; i < n; ++i) {
                    CHECK(evs[i].kind == SLC_CQ_EVENT_LANE_PERMIT);
                    const uintptr_t tag = reinterpret_cast<uintptr_t>(evs[i].user_ctx);
                    if (tag == 5u) {
                        CHECK(!saw_below);
                        saw_below = true;
                        slc_lane_permit_t granted{};
                        CHECK(slc_cq_event_extract_permit(&evs[i], &granted) == SLC_OK);
                        CHECK(granted.token != 0u);
                        CHECK(slc_lane_release_permit(lane, granted.token) == SLC_OK);
                    } else if (tag == 10u) {
                        CHECK(!saw_a1);
                        saw_a1 = true;
                        CHECK(evs[i].op_ec == SLC_ERR_TIMEOUT);
                    } else if (tag == 20u) {
                        CHECK(!saw_a2);
                        saw_a2 = true;
                        CHECK(evs[i].op_ec == SLC_ERR_TIMEOUT);
                    } else {
                        CHECK(false);
                    }
                    ++got;
                }
            }
            CHECK(saw_below && saw_a1 && saw_a2);

            CHECK(slc_group_seal(grp) == SLC_OK);
            CHECK(slc_group_wait_sync(grp, nullptr, nullptr) == SLC_OK);
            slc_group_stats_t gs{};
            gs.struct_size = sizeof(gs);
            gs.abi_version = SLC_ABI_VERSION_1_5;
            CHECK(slc_group_get_stats(grp, &gs) == SLC_OK);
            CHECK(gs.pending_ops == 0u);
            CHECK(gs.term_reason == SLC_ERR_TIMEOUT);
            CHECK(gs.term_ord == 10u);
            CHECK(slc_group_destroy(grp) == SLC_OK);
        }

        CHECK(slc_cq_close(cq) == SLC_OK);
        CHECK(slc_cq_destroy(cq) == SLC_OK);
        CHECK(slc_lane_destroy(lane) == SLC_OK);
    }

    CHECK(slc_engine_destroy(eng, 5000) == SLC_OK);
}

/* Split-CV & coalesced drain concurrency tests:
 * 1. MANUAL_PULL concurrent full-window submit() + drain_ready() + multiple wait_all()
 * 2. ENGINE_P0 concurrent full-window submit() + drain_loop() + multiple wait_all()
 * 3. finish() waking blocked out-of-range submit() producers -> SLC_ERR_INVALID_ARG
 * 4. Concurrent destroy() with blocked submit() producers, wait_all() callers, and active drain */
void test_committer_split_cv_concurrency() {
    slc_engine_options_t eopts{};
    eopts.struct_size = sizeof(eopts);
    eopts.abi_version = SLC_ABI_VERSION_1_5;
    eopts.compute_threads = 4;

    slc_engine_t eng = nullptr;
    CHECK(slc_engine_create(&eopts, &eng) == SLC_OK);

    /* 1. MANUAL_PULL concurrent full-window submit() + drain_ready() + multiple wait_all() */
    {
        constexpr uint32_t kTotalItems = 2000u;
        constexpr uint32_t kWindow = 16u;
        constexpr int kProducers = 6;
        constexpr int kWaiters = 4;

        std::atomic<uint64_t> destroyed{0};
        CommitterSinkState sink_st{0u, 0u, &destroyed};

        slc_committer_options_t copts{};
        copts.struct_size = sizeof(copts);
        copts.abi_version = SLC_ABI_VERSION_1_5;
        copts.total_items = kTotalItems;
        copts.max_reorder_window = kWindow;
        copts.drain_mode = SLC_COMMITTER_DRAIN_MANUAL_PULL;
        copts.sink_fn = &committer_sink64;
        copts.destroy_artifact = &committer_destroy_artifact;
        copts.sink_ctx = &sink_st;

        slc_committer_t comm = nullptr;
        CHECK(slc_committer_create_ex(eng, &copts, &comm) == SLC_OK);

        std::atomic<int> waiters_started{0};
        std::vector<std::thread> waiters;
        waiters.reserve(kWaiters);
        for (int w = 0; w < kWaiters; ++w) {
            waiters.emplace_back([&]() {
                waiters_started.fetch_add(1, std::memory_order_release);
                uint32_t err_ord = 123u;
                slc_err_t err = SLC_ERR_INTERNAL;
                CHECK(slc_committer_wait_all(comm, &err_ord, &err) == SLC_OK);
                CHECK(err == SLC_OK);
            });
        }
        while (waiters_started.load(std::memory_order_acquire) < kWaiters) {
            std::this_thread::yield();
        }

        std::vector<std::thread> producers;
        producers.reserve(kProducers);
        for (int p = 0; p < kProducers; ++p) {
            producers.emplace_back([&, p]() {
                for (uint32_t ord = static_cast<uint32_t>(p); ord < kTotalItems;
                     ord += static_cast<uint32_t>(kProducers)) {
                    auto* art = new HeapArtifact{ord, &destroyed};
                    CHECK(slc_committer_submit(comm, ord, art) == SLC_OK);
                }
            });
        }

        uint32_t total_drained = 0u;
        const auto deadline = std::chrono::steady_clock::now() + std::chrono::seconds(10);
        while (total_drained < kTotalItems) {
            uint32_t d = 0u;
            CHECK(slc_committer_drain_ready(comm, kWindow, &d) == SLC_OK);
            total_drained += d;
            if (d == 0u) {
                CHECK(std::chrono::steady_clock::now() < deadline);
                std::this_thread::yield();
            }
        }

        for (auto& t : producers) {
            t.join();
        }
        for (auto& t : waiters) {
            t.join();
        }

        CHECK(sink_st.committed_count == kTotalItems);
        CHECK(destroyed.load(std::memory_order_acquire) == kTotalItems);
        CHECK(slc_committer_destroy(comm) == SLC_OK);
    }

    /* 2. ENGINE_P0 concurrent full-window submit() + drain_loop() + multiple wait_all() */
    {
        constexpr uint32_t kTotalItems = 2000u;
        constexpr uint32_t kWindow = 16u;
        constexpr int kProducers = 6;
        constexpr int kWaiters = 4;

        std::atomic<uint64_t> destroyed{0};
        CommitterSinkState sink_st{0u, 0u, &destroyed};

        slc_committer_options_t copts{};
        copts.struct_size = sizeof(copts);
        copts.abi_version = SLC_ABI_VERSION_1_5;
        copts.total_items = kTotalItems;
        copts.max_reorder_window = kWindow;
        copts.drain_mode = SLC_COMMITTER_DRAIN_ENGINE_P0;
        copts.sink_fn = &committer_sink64;
        copts.destroy_artifact = &committer_destroy_artifact;
        copts.sink_ctx = &sink_st;

        slc_committer_t comm = nullptr;
        CHECK(slc_committer_create_ex(eng, &copts, &comm) == SLC_OK);

        std::atomic<int> waiters_started{0};
        std::vector<std::thread> waiters;
        waiters.reserve(kWaiters);
        for (int w = 0; w < kWaiters; ++w) {
            waiters.emplace_back([&]() {
                waiters_started.fetch_add(1, std::memory_order_release);
                uint32_t err_ord = 123u;
                slc_err_t err = SLC_ERR_INTERNAL;
                CHECK(slc_committer_wait_all(comm, &err_ord, &err) == SLC_OK);
                CHECK(err == SLC_OK);
            });
        }
        while (waiters_started.load(std::memory_order_acquire) < kWaiters) {
            std::this_thread::yield();
        }

        std::vector<std::thread> producers;
        producers.reserve(kProducers);
        for (int p = 0; p < kProducers; ++p) {
            producers.emplace_back([&, p]() {
                for (uint32_t ord = static_cast<uint32_t>(p); ord < kTotalItems;
                     ord += static_cast<uint32_t>(kProducers)) {
                    auto* art = new HeapArtifact{ord, &destroyed};
                    CHECK(slc_committer_submit(comm, ord, art) == SLC_OK);
                }
            });
        }

        for (auto& t : producers) {
            t.join();
        }
        for (auto& t : waiters) {
            t.join();
        }

        CHECK(sink_st.committed_count == kTotalItems);
        CHECK(destroyed.load(std::memory_order_acquire) == kTotalItems);
        CHECK(slc_committer_destroy(comm) == SLC_OK);
    }

    /* 3. finish() waking blocked out-of-range submit() producers -> SLC_ERR_INVALID_ARG */
    for (uint32_t mode : {SLC_COMMITTER_DRAIN_MANUAL_PULL, SLC_COMMITTER_DRAIN_ENGINE_P0}) {
        std::atomic<uint64_t> destroyed{0};
        CommitterSinkState sink_st{0u, 0u, &destroyed};

        slc_committer_options_t copts{};
        copts.struct_size = sizeof(copts);
        copts.abi_version = SLC_ABI_VERSION_1_5;
        copts.total_items = 0u; /* unbounded streaming */
        copts.max_reorder_window = 4u;
        copts.drain_mode = mode;
        copts.sink_fn = &committer_sink64;
        copts.destroy_artifact = &committer_destroy_artifact;
        copts.sink_ctx = &sink_st;

        slc_committer_t comm = nullptr;
        CHECK(slc_committer_create_ex(eng, &copts, &comm) == SLC_OK);

        constexpr int kBlockedProducers = 4;
        std::atomic<int> entered{0};
        std::atomic<int> rejected{0};
        std::vector<std::thread> blocked_producers;
        blocked_producers.reserve(kBlockedProducers);
        for (int i = 0; i < kBlockedProducers; ++i) {
            blocked_producers.emplace_back([&, i]() {
                HeapArtifact stack_art{static_cast<uint64_t>(4 + i), &destroyed};
                entered.fetch_add(1, std::memory_order_release);
                const slc_err_t rc = slc_committer_submit(comm, static_cast<uint32_t>(4 + i), &stack_art);
                CHECK(rc == SLC_ERR_INVALID_ARG);
                rejected.fetch_add(1, std::memory_order_release);
            });
        }

        std::atomic<bool> waiter_done{false};
        std::thread waiter([&]() {
            CHECK(slc_committer_wait_all(comm, nullptr, nullptr) == SLC_OK);
            waiter_done.store(true, std::memory_order_release);
        });

        while (entered.load(std::memory_order_acquire) < kBlockedProducers) {
            std::this_thread::yield();
        }
        std::this_thread::sleep_for(std::chrono::milliseconds(15));
        CHECK(rejected.load(std::memory_order_acquire) == 0);
        CHECK(!waiter_done.load(std::memory_order_acquire));

        /* Finalize stream length to 2: must wake all 4 blocked producers (ord 4..7 >= 2) */
        CHECK(slc_committer_finish(comm, 2u) == SLC_OK);
        for (auto& t : blocked_producers) {
            t.join();
        }
        CHECK(rejected.load(std::memory_order_acquire) == kBlockedProducers);
        CHECK(!waiter_done.load(std::memory_order_acquire));

        /* Now submit ordinals 0 and 1 to complete the stream and wake wait_all() */
        CHECK(slc_committer_submit(comm, 0u, new HeapArtifact{0u, &destroyed}) == SLC_OK);
        CHECK(slc_committer_submit(comm, 1u, new HeapArtifact{1u, &destroyed}) == SLC_OK);
        if (mode == SLC_COMMITTER_DRAIN_MANUAL_PULL) {
            uint32_t d = 0u;
            CHECK(slc_committer_drain_ready(comm, 4u, &d) == SLC_OK);
            CHECK(d == 2u);
        }
        waiter.join();
        CHECK(waiter_done.load(std::memory_order_acquire));
        CHECK(sink_st.committed_count == 2u);
        CHECK(destroyed.load(std::memory_order_acquire) == 2u);
        CHECK(slc_committer_destroy(comm) == SLC_OK);
    }

    /* 4a. Engine close unblocks blocked submit() producers, wait_all() callers, and active drain;
     * all threads are joined before slc_committer_destroy() per sluice_c.h exclusive-destroy contract. */
    struct CloseRaceSinkState {
        std::atomic<bool> entered{false};
        std::atomic<uint64_t>* destroyed = nullptr;
    };
    auto close_race_sink = [](uint64_t /*ordinal*/, void* /*artifact*/, void* ctx) -> slc_err_t {
        auto* st = static_cast<CloseRaceSinkState*>(ctx);
        st->entered.store(true, std::memory_order_release);
        std::this_thread::sleep_for(std::chrono::milliseconds(5));
        return SLC_OK;
    };

    for (uint32_t mode : {SLC_COMMITTER_DRAIN_MANUAL_PULL, SLC_COMMITTER_DRAIN_ENGINE_P0}) {
        constexpr int kRounds = 6;
        for (int r = 0; r < kRounds; ++r) {
            slc_engine_t eng_close = nullptr;
            CHECK(slc_engine_create(&eopts, &eng_close) == SLC_OK);

            std::atomic<uint64_t> destroyed{0};
            CloseRaceSinkState race_sink_st{};
            race_sink_st.destroyed = &destroyed;

            slc_committer_options_t copts{};
            copts.struct_size = sizeof(copts);
            copts.abi_version = SLC_ABI_VERSION_1_5;
            copts.total_items = 0u;
            copts.max_reorder_window = 4u;
            copts.drain_mode = mode;
            copts.sink_fn = close_race_sink;
            copts.destroy_artifact = &committer_destroy_artifact;
            copts.sink_ctx = &race_sink_st;

            slc_committer_t comm = nullptr;
            CHECK(slc_committer_create_ex(eng_close, &copts, &comm) == SLC_OK);

            /* Buffer ordinal 1 (leaving gap at 0) so out-of-window submits block on window_cv_ */
            CHECK(slc_committer_try_submit(comm, 1u, new HeapArtifact{1u, &destroyed}) == SLC_OK);

            constexpr int kWaiters = 3;
            constexpr int kProducers = 4;
            std::atomic<int> ready{0};

            std::vector<std::thread> waiters;
            waiters.reserve(kWaiters);
            for (int w = 0; w < kWaiters; ++w) {
                waiters.emplace_back([&]() {
                    ready.fetch_add(1, std::memory_order_release);
                    const slc_err_t rc = slc_committer_wait_all(comm, nullptr, nullptr);
                    CHECK(rc == SLC_ERR_ENGINE_CLOSING);
                });
            }

            std::vector<std::thread> producers;
            producers.reserve(kProducers);
            for (int p = 0; p < kProducers; ++p) {
                producers.emplace_back([&, p]() {
                    HeapArtifact* art = new HeapArtifact{static_cast<uint64_t>(8 + p), &destroyed};
                    ready.fetch_add(1, std::memory_order_release);
                    const slc_err_t rc = slc_committer_submit(comm, static_cast<uint32_t>(8 + p), art);
                    CHECK(rc == SLC_ERR_ENGINE_CLOSING);
                    delete art;
                });
            }

            while (ready.load(std::memory_order_acquire) < kWaiters + kProducers) {
                std::this_thread::yield();
            }
            std::this_thread::sleep_for(std::chrono::milliseconds(5));

            /* On odd rounds, start an active drain and wait until sink_fn is entered before closing */
            std::thread drainer;
            if ((r % 2) == 1) {
                CHECK(slc_committer_try_submit(comm, 0u, new HeapArtifact{0u, &destroyed}) == SLC_OK);
                if (mode == SLC_COMMITTER_DRAIN_MANUAL_PULL) {
                    drainer = std::thread([&]() {
                        uint32_t d = 0u;
                        const slc_err_t drc = slc_committer_drain_ready(comm, 4u, &d);
                        CHECK(drc == SLC_OK || drc == SLC_ERR_ENGINE_CLOSING);
                    });
                }
                const auto sink_deadline = std::chrono::steady_clock::now() + std::chrono::seconds(5);
                while (!race_sink_st.entered.load(std::memory_order_acquire)) {
                    CHECK(std::chrono::steady_clock::now() < sink_deadline);
                    std::this_thread::yield();
                }
            }

            /* Request engine close while committer handle stays alive; join all threads before destroy */
            CHECK(slc_engine_request_close(eng_close) == SLC_OK);
            if (drainer.joinable()) {
                drainer.join();
            }
            for (auto& t : producers) {
                t.join();
            }
            for (auto& t : waiters) {
                t.join();
            }
            CHECK(slc_committer_destroy(comm) == SLC_OK);
            CHECK(slc_engine_destroy(eng_close, 5000) == SLC_OK);
            const uint64_t expected_submitted = ((r % 2) == 1) ? 2u : 1u;
            CHECK(destroyed.load(std::memory_order_acquire) == expected_submitted);
        }
    }

#if defined(SLUICE_ENABLE_TEST_HOOKS)
    /* 4b. Deterministically verify destroy() waking already-registered wait_all() callers
     * (gated via sluice_test_on_committer_wait_enter per sluice_c.h:544-545). */
    for (uint32_t mode : {SLC_COMMITTER_DRAIN_MANUAL_PULL, SLC_COMMITTER_DRAIN_ENGINE_P0}) {
        std::atomic<uint64_t> destroyed{0};
        CommitterSinkState sink_st{0u, 0u, &destroyed};
        slc_committer_options_t copts{};
        copts.struct_size = sizeof(copts);
        copts.abi_version = SLC_ABI_VERSION_1_5;
        copts.total_items = 0u;
        copts.max_reorder_window = 4u;
        copts.drain_mode = mode;
        copts.sink_fn = &committer_sink64;
        copts.destroy_artifact = &committer_destroy_artifact;
        copts.sink_ctx = &sink_st;

        slc_committer_t comm = nullptr;
        CHECK(slc_committer_create_ex(eng, &copts, &comm) == SLC_OK);
        CHECK(slc_committer_try_submit(comm, 1u, new HeapArtifact{1u, &destroyed}) == SLC_OK);

        constexpr int kWaiters = 3;
        g_committer_wait_enter_count.store(0, std::memory_order_release);
        std::vector<std::thread> waiters;
        waiters.reserve(kWaiters);
        for (int w = 0; w < kWaiters; ++w) {
            waiters.emplace_back([&]() {
                const slc_err_t rc = slc_committer_wait_all(comm, nullptr, nullptr);
                CHECK(rc == SLC_ERR_ENGINE_CLOSING);
            });
        }
        while (g_committer_wait_enter_count.load(std::memory_order_acquire) < kWaiters) {
            std::this_thread::yield();
        }
        CHECK(slc_committer_destroy(comm) == SLC_OK);
        for (auto& t : waiters) {
            t.join();
        }
        CHECK(destroyed.load(std::memory_order_acquire) == 1u);
    }
#endif

    /* 5. Half-window watermark mid-drain wakeup: blocked producer must wake once W/2 items commit
     * while the remaining window items are still draining (prevents stop-and-go pipeline stalls). */
    struct WatermarkSinkState {
        std::mutex mu;
        std::condition_variable cv;
        bool producer_done = false;
        uint64_t committed = 0u;
    };
    auto watermark_sink = [](uint64_t ordinal, void* /*artifact*/, void* ctx) -> slc_err_t {
        auto* st = static_cast<WatermarkSinkState*>(ctx);
        if (ordinal == 4u) {
            std::unique_lock<std::mutex> lk(st->mu);
            const bool woke = st->cv.wait_for(lk, std::chrono::seconds(5),
                                              [&]() { return st->producer_done; });
            CHECK(woke);
        }
        st->committed++;
        return SLC_OK;
    };

    for (uint32_t mode : {SLC_COMMITTER_DRAIN_MANUAL_PULL, SLC_COMMITTER_DRAIN_ENGINE_P0}) {
        constexpr uint32_t kWindow = 8u; /* wake_watermark = max(1, 8 / 2) = 4 */
        std::atomic<uint64_t> destroyed{0};
        WatermarkSinkState wm_st{};

        slc_committer_options_t copts{};
        copts.struct_size = sizeof(copts);
        copts.abi_version = SLC_ABI_VERSION_1_5;
        copts.total_items = kWindow + 1u;
        copts.max_reorder_window = kWindow;
        copts.drain_mode = mode;
        copts.sink_fn = watermark_sink;
        copts.destroy_artifact = &committer_destroy_artifact;
        copts.sink_ctx = &wm_st;

        slc_committer_t comm = nullptr;
        CHECK(slc_committer_create_ex(eng, &copts, &comm) == SLC_OK);

        /* Fill ordinals 1..7 (leaving 0 absent so ENGINE_P0 does not start draining yet) */
        for (uint32_t ord = 1u; ord < kWindow; ++ord) {
            CHECK(slc_committer_try_submit(comm, ord, new HeapArtifact{ord, &destroyed}) == SLC_OK);
        }

        /* Spawn producer submitting ordinal 8 (outside initial window [0, 8)): blocks on window_cv_ */
#if defined(SLUICE_ENABLE_TEST_HOOKS)
        g_committer_wait_enter_count.store(0, std::memory_order_release);
#endif
        std::atomic<bool> prod_started{false};
        std::thread producer([&]() {
            prod_started.store(true, std::memory_order_release);
            CHECK(slc_committer_submit(comm, kWindow, new HeapArtifact{kWindow, &destroyed}) == SLC_OK);
            {
                std::lock_guard<std::mutex> lk(wm_st.mu);
                wm_st.producer_done = true;
            }
            wm_st.cv.notify_all();
        });
        while (!prod_started.load(std::memory_order_acquire)) {
            std::this_thread::yield();
        }
#if defined(SLUICE_ENABLE_TEST_HOOKS)
        while (g_committer_wait_enter_count.load(std::memory_order_acquire) < 1) {
            std::this_thread::yield();
        }
#else
        std::this_thread::sleep_for(std::chrono::milliseconds(5));
#endif

        /* Submit ordinal 0 to trigger drain; committing 0..3 hits watermark=4 and wakes producer
         * before ordinal 4 blocks waiting for producer_done. */
        CHECK(slc_committer_try_submit(comm, 0u, new HeapArtifact{0u, &destroyed}) == SLC_OK);

        if (mode == SLC_COMMITTER_DRAIN_MANUAL_PULL) {
            uint32_t total_d = 0u;
            while (total_d < kWindow + 1u) {
                uint32_t d = 0u;
                CHECK(slc_committer_drain_ready(comm, kWindow + 1u, &d) == SLC_OK);
                total_d += d;
                if (total_d < kWindow + 1u) {
                    std::this_thread::yield();
                }
            }
        }

        CHECK(slc_committer_wait_all(comm, nullptr, nullptr) == SLC_OK);
        producer.join();
        CHECK(wm_st.committed == kWindow + 1u);
        CHECK(destroyed.load(std::memory_order_acquire) == kWindow + 1u);
        CHECK(slc_committer_destroy(comm) == SLC_OK);
    }

    CHECK(slc_engine_destroy(eng, 5000) == SLC_OK);
}

} // namespace

int main() {
    test_latency_hist_unit();
    test_probe1_gate_stats_engine_concurrency();
    test_probe4_legacy_lane_sharded_hist(1u, 4);
    test_probe4_legacy_lane_sharded_hist(3u, 4);
    test_probe4_legacy_lane_sharded_hist(8u, 4);
    test_probe4_legacy_lane_sharded_hist(16u, 4);
    test_probe4_legacy_lane_sharded_hist(17u, 17);
    test_probe4_legacy_lane_sharded_hist(32u, 4);
    test_probe4_token_lane_hist();
    test_cq_mpsc_concurrency(false);
    test_cq_mpsc_concurrency(true);
    test_cq_multi_round_rearm_wake();
    test_committer_non_pow2_ring_wrap();
    test_committer_split_cv_concurrency();
    test_group_cancel_snapshot_concurrency();
    std::printf("test_v07_opt1_opt4: ALL PASSED\n");
    return 0;
}
