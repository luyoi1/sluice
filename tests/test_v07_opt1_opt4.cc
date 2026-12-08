#include <sluice/sluice_c.h>

#include "core/latency_hist.h"

#include <atomic>
#include <cassert>
#include <cstdio>
#include <cstdlib>
#include <cstring>
#include <thread>
#include <vector>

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
    shards[0].hist.accumulate_into(agg);
    shards[1].hist.accumulate_into(agg);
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

/* Probe-4B: Legacy ResourceLane K=1,8,16,32 with SLC_FLAG_LATENCY_HIST + dynamic set_limit */
void test_probe4_legacy_lane_sharded_hist(uint32_t capacity_k) {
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

    constexpr int kThreads = 4;
    constexpr int kSyncPerThread = 1500;
    constexpr int kAsyncPerThread = 500;

    std::atomic<uint64_t> leaf_execs{0};
    std::atomic<bool> stop_bg{false};

    /* Concurrent get_latency + dynamic set_limit thread (verifies F-12 immutability) */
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
            CHECK(eh.max_us <= eh.sum_us || eh.total_samples == 0u);
            if (capacity_k > 2u && (step % 16u) == 0u) {
                const uint32_t new_lim = ((step / 16u) % 2u == 0u) ? (capacity_k / 2u) : capacity_k;
                const uint32_t new_res = (new_lim > 1u) ? 1u : 0u;
                CHECK(slc_lane_set_limit(lane, new_lim, new_res) == SLC_OK);
            }
            ++step;
        }
    });

    std::vector<std::thread> workers;
    for (int t = 0; t < kThreads; ++t) {
        workers.emplace_back([&, t]() {
            for (int i = 0; i < kSyncPerThread; ++i) {
                slc_err_t leaf_rc = SLC_ERR_INTERNAL;
                const slc_lane_class_t cls = ((i + t) % 5 == 0) ? SLC_LANE_SLOW : SLC_LANE_FAST;
                CHECK(slc_lane_run_sync(lane, nullptr, 0, cls, &short_leaf_fn, &leaf_execs,
                                        &leaf_rc) == SLC_OK);
                CHECK(leaf_rc == SLC_OK);
            }

            /* Exercise op_state.cc Pass 1c record_exec_latency_ns(permit_id, t0, t1) */
            std::vector<slc_op_storage_t> storages(kAsyncPerThread);
            std::atomic<uint32_t> remaining{0};
            AsyncLaneCtx actx{&remaining};
            for (int i = 0; i < kAsyncPerThread; ++i) {
                slc_err_t leaf_rc = SLC_OK;
                slc_op_t op = nullptr;
                remaining.fetch_add(1u, std::memory_order_relaxed);
                slc_err_t rc = slc_lane_run_async(lane, nullptr, 0, SLC_LANE_FAST, &storages[i],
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
        static_cast<uint64_t>(kThreads) * static_cast<uint64_t>(kSyncPerThread + kAsyncPerThread);
    CHECK(leaf_execs.load(std::memory_order_relaxed) == expected_runs);

    slc_lane_stats_t ls{};
    ls.struct_size = sizeof(ls);
    ls.abi_version = SLC_ABI_VERSION_1_5;
    CHECK(slc_lane_get_stats(lane, &ls) == SLC_OK);
    CHECK(ls.active_permits == 0u);
    CHECK(ls.total_runs == expected_runs);

    slc_latency_hist_t wh{};
    wh.struct_size = sizeof(wh);
    wh.abi_version = SLC_ABI_VERSION_1_3;
    slc_latency_hist_t eh{};
    eh.struct_size = sizeof(eh);
    eh.abi_version = SLC_ABI_VERSION_1_3;
    CHECK(slc_lane_get_latency(lane, &wh, &eh) == SLC_OK);
    CHECK(wh.total_samples == expected_runs);
    CHECK(eh.total_samples == expected_runs);
    CHECK(sum_buckets(wh) == expected_runs);
    CHECK(sum_buckets(eh) == expected_runs);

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
    wakes->fetch_add(1u, std::memory_order_relaxed);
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
    std::atomic<uint64_t> tag_xor{0};

    std::thread consumer([&]() {
        slc_cq_event_t evs[64];
        uint32_t flags = 0;
        uint64_t local_drained = 0;
        uint64_t local_xor = 0;
        while (local_drained < kTotalEvents) {
            const size_t n = slc_cq_drain(cq, evs, 64, &flags);
            if (n == 0u) {
                std::this_thread::yield();
                continue;
            }
            for (size_t i = 0; i < n; ++i) {
                CHECK(evs[i].kind == SLC_CQ_EVENT_USER_NODE);
                CHECK(evs[i].op_ec == SLC_OK);
                local_xor ^= evs[i].user_tag;
            }
            local_drained += n;
        }
        drained.store(local_drained, std::memory_order_release);
        tag_xor.store(local_xor, std::memory_order_release);
    });

    uint64_t expected_xor = 0;
    std::vector<std::thread> producers;
    for (int p = 0; p < kProducers; ++p) {
        for (int i = 0; i < kEventsPerProducer; ++i) {
            expected_xor ^= (static_cast<uint64_t>(p + 1) << 32) | static_cast<uint64_t>(i + 1);
        }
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
    CHECK(tag_xor.load(std::memory_order_acquire) == expected_xor);
    if (with_wake) {
        CHECK(wakes.load(std::memory_order_relaxed) > 0u);
    }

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

        /* 3. Early destroy with buffered artifacts occupying physical slots in [win, slot_cap_):
         *    verifies destroy_remaining_slots_locked() iterates full slot_cap_ (0 ASan leak)! */
        {
            std::atomic<uint64_t> destroyed{0};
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

            /* Advance next_commit_ord_ to win so buffered ordinals land at [win .. slot_cap_-1] */
            for (uint64_t i = 0u; i < win; ++i) {
                auto* art = new HeapArtifact{i, &destroyed};
                CHECK(slc_committer_try_submit(comm, i, art) == SLC_OK);
            }
            uint32_t drained = 0u;
            CHECK(slc_committer_drain_ready(comm, win, &drained) == SLC_OK);
            CHECK(drained == win);

            /* Buffer (win - 1) out-of-order items skipping ord == win (so they stay buffered) */
            const uint64_t buffered_cnt = (win > 1u) ? (win - 1u) : 0u;
            for (uint64_t i = 1u; i < win; ++i) {
                auto* art = new HeapArtifact{win + i, &destroyed};
                CHECK(slc_committer_try_submit(comm, win + i, art) == SLC_OK);
            }
            /* Destroy without draining -> all buffered artifacts must be destroyed (0 leak) */
            CHECK(slc_committer_destroy(comm) == SLC_OK);
            CHECK(destroyed.load(std::memory_order_relaxed) == win + buffered_cnt);
        }
    }

    CHECK(slc_engine_destroy(eng, 5000) == SLC_OK);
}

/* GroupCore cancel_snapshot_ isolation & concurrent submit/cancel/get_stats TSan stress */
void test_group_cancel_snapshot_concurrency() {
    slc_engine_options_t eopts{};
    eopts.struct_size = sizeof(eopts);
    eopts.abi_version = SLC_ABI_VERSION_1_5;
    eopts.compute_threads = 4;

    slc_engine_t eng = nullptr;
    CHECK(slc_engine_create(&eopts, &eng) == SLC_OK);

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
    CHECK(slc_engine_destroy(eng, 5000) == SLC_OK);
}

} // namespace

int main() {
    test_latency_hist_unit();
    test_probe1_gate_stats_engine_concurrency();
    test_probe4_legacy_lane_sharded_hist(1u);
    test_probe4_legacy_lane_sharded_hist(8u);
    test_probe4_legacy_lane_sharded_hist(16u);
    test_probe4_legacy_lane_sharded_hist(32u);
    test_probe4_token_lane_hist();
    test_cq_mpsc_concurrency(false);
    test_cq_mpsc_concurrency(true);
    test_committer_non_pow2_ring_wrap();
    test_group_cancel_snapshot_concurrency();
    std::printf("test_v07_opt1_opt4: ALL PASSED\n");
    return 0;
}
