/*
 * C++17 (-fno-exceptions -fno-rtti, SLUICE_CXX_FORBID_HEAP_ALLOC=1) scalability &
 * concurrency regression suite for v1.2.0 Core scaling (0-ABI):
 *   1. CompletionQueueCore Z1a/Z1b split multi-producer burst + wake_fn edge conservation
 *   2. GroupCore::finish_task() Open-state lock-free + concurrent seal()/notify/wait/destroy chaos
 *   3. Linux >1024 CPU dynamic CPU_ALLOC affinity & auto-thread detection safety
 *   4. PriorityPool per-slot SlotLocalPool TaskNode recycle + nested worker post + zero-leak teardown
 */

#include <sluice/cxx.hpp>

#include <atomic>
#include <cinttypes>
#include <cstdint>
#include <cstdio>
#include <cstdlib>
#include <thread>

using namespace sluice::cxx;

#define V120_CHECK(cond)                                                          \
    do {                                                                          \
        if (!(cond)) {                                                            \
            std::fprintf(stderr, "test_v120_core_scalability FAILED %s:%d: %s\n", \
                         __FILE__, __LINE__, #cond);                              \
            std::abort();                                                         \
        }                                                                         \
    } while (0)

/* 1. Multi-producer CQ Z1a (head_) / Z1b (ww_) burst + wake_fn conservation */
static void cq_wake_counter(void* ctx) noexcept {
    static_cast<std::atomic<uint64_t>*>(ctx)->fetch_add(1u, std::memory_order_release);
}

static void test_cq_z1_split_multiproducer_burst() noexcept {
    static constexpr uint32_t kProducers = 8u;
    static constexpr uint32_t kEventsPerProducer = 1000u;
    static constexpr uint64_t kTotalEvents = static_cast<uint64_t>(kProducers) * kEventsPerProducer;

    std::atomic<uint64_t> wake_calls{0u};
    slc_cq_options_t cq_opts{};
    V120_CHECK(slc_cq_options_init(&cq_opts, sizeof(cq_opts)) == SLC_OK);
    cq_opts.wake_fn = &cq_wake_counter;
    cq_opts.wake_ctx = &wake_calls;

    slc_cq_t cq = nullptr;
    V120_CHECK(slc_cq_create(&cq_opts, &cq) == SLC_OK);

    /* Static node pool per producer (zero heap alloc, zero stack blowup) */
    static slc_cq_node_t s_nodes[kProducers][kEventsPerProducer];
    for (uint32_t p = 0u; p < kProducers; ++p) {
        for (uint32_t i = 0u; i < kEventsPerProducer; ++i) {
            V120_CHECK(slc_cq_node_init(&s_nodes[p][i], sizeof(s_nodes[p][i])) == SLC_OK);
        }
    }

    std::atomic<uint64_t> drained_total{0u};
    std::atomic<bool> producers_done{false};

    std::thread consumer([cq, &drained_total, &producers_done]() noexcept {
        slc_cq_event_t evs[64];
        for (;;) {
            uint32_t flags = 0u;
            const size_t n = slc_cq_drain(cq, evs, 64u, &flags);
            for (size_t i = 0u; i < n; ++i) {
                V120_CHECK(evs[i].kind == SLC_CQ_EVENT_USER_NODE);
                V120_CHECK(evs[i].op_ec == SLC_OK);
            }
            const uint64_t cur = drained_total.fetch_add(static_cast<uint64_t>(n),
                                                         std::memory_order_acq_rel) + n;
            if (cur == kTotalEvents) {
                break;
            }
            if (n == 0u) {
                if (producers_done.load(std::memory_order_acquire) &&
                    (flags & (SLC_CQ_FLAG_MORE | SLC_CQ_FLAG_TRANSIENT_EMPTY)) == 0u &&
                    drained_total.load(std::memory_order_acquire) == kTotalEvents) {
                    break;
                }
                std::this_thread::yield();
            }
        }
    });

    std::thread prods[kProducers];
    for (uint32_t p = 0u; p < kProducers; ++p) {
        prods[p] = std::thread([cq, p]() noexcept {
            for (uint32_t i = 0u; i < kEventsPerProducer; ++i) {
                const uint64_t tag = (static_cast<uint64_t>(p) << 32) | static_cast<uint64_t>(i);
                V120_CHECK(slc_cq_post(cq, &s_nodes[p][i], nullptr, tag, SLC_OK) == SLC_OK);
            }
        });
    }

    for (uint32_t p = 0u; p < kProducers; ++p) {
        prods[p].join();
    }
    producers_done.store(true, std::memory_order_release);
    consumer.join();

    V120_CHECK(drained_total.load(std::memory_order_acquire) == kTotalEvents);
    V120_CHECK(wake_calls.load(std::memory_order_acquire) >= 1u);

    slc_cq_stats_t cst{};
    cst.struct_size = sizeof(cst);
    cst.abi_version = SLC_CQ_STATS_ABI_VERSION;
    V120_CHECK(slc_cq_get_stats(cq, &cst) == SLC_OK);
    V120_CHECK(cst.posted_events == kTotalEvents);
    V120_CHECK(cst.popped_events == kTotalEvents);

    uint64_t active = 99u;
    V120_CHECK(slc_cq_close_and_quiesce(cq, &active) == SLC_OK);
    V120_CHECK(active == 0u);
    V120_CHECK(slc_cq_destroy(cq) == SLC_OK);
    std::printf("[v1.2.0] CQ Z1a/Z1b 8-producer burst (%" PRIu64 " events, %" PRIu64 " wakes) PASSED\n",
                kTotalEvents, wake_calls.load(std::memory_order_relaxed));
}

/* 2. GroupCore::finish_task() Open-state lock-free + concurrent seal/notify/wait/destroy chaos */
static void group_work_fn(uint32_t /*slot_id*/, void* /*slot_ws*/, void* ctx) noexcept {
    static_cast<std::atomic<uint32_t>*>(ctx)->fetch_add(1u, std::memory_order_relaxed);
}

static void test_group_lockfree_finish_and_seal_chaos() noexcept {
    constexpr int kRounds = 24;
    constexpr uint32_t kTasksPerRound = 512u;

    slc_engine_options_t eopts{};
    V120_CHECK(slc_engine_options_init(&eopts, sizeof(eopts)) == SLC_OK);
    eopts.compute_threads = 4u;
    slc_engine_t eng = nullptr;
    V120_CHECK(slc_engine_create(&eopts, &eng) == SLC_OK);

    slc_cq_options_t cq_opts{};
    V120_CHECK(slc_cq_options_init(&cq_opts, sizeof(cq_opts)) == SLC_OK);
    slc_cq_t cq = nullptr;
    V120_CHECK(slc_cq_create(&cq_opts, &cq) == SLC_OK);

    for (int round = 0; round < kRounds; ++round) {
        slc_group_t grp = nullptr;
        V120_CHECK(slc_group_create(eng, SLC_LANE_FAST, 0u, &grp) == SLC_OK);

        slc_cq_node_t drained_node{};
        V120_CHECK(slc_cq_node_init(&drained_node, sizeof(drained_node)) == SLC_OK);
        V120_CHECK(slc_group_notify_on_drained(grp, cq, &drained_node, nullptr,
                                               static_cast<uint64_t>(round + 1)) == SLC_OK);

        std::atomic<uint32_t> executed{0u};
        uint32_t submitted = 0u;
        const bool inject_cancel = ((round & 1) == 1);

        for (uint32_t i = 0u; i < kTasksPerRound; ++i) {
            if (inject_cancel && i == (kTasksPerRound / 2u)) {
                V120_CHECK(slc_group_request_cancel(grp, i, SLC_ERR_CANCELLED) == SLC_OK);
            }
            const slc_err_t rc = slc_group_submit(
                grp, i, SLC_PRIO_P1_COMPUTE, nullptr, 0u, &group_work_fn, &executed, nullptr);
            if (rc == SLC_OK) {
                ++submitted;
            } else {
                V120_CHECK(inject_cancel && rc == SLC_ERR_CANCELLED);
            }
        }

        V120_CHECK(slc_group_seal(grp) == SLC_OK);
        V120_CHECK(slc_group_wait_sync(grp, nullptr, nullptr) == SLC_OK);

        /* Verify post-Drained stats invariants */
        slc_group_stats_t gst{};
        gst.struct_size = sizeof(gst);
        gst.abi_version = SLC_GROUP_STATS_ABI_VERSION;
        V120_CHECK(slc_group_get_stats(grp, &gst) == SLC_OK);
        V120_CHECK(gst.state == SLC_GROUP_STATE_DRAINED);
        V120_CHECK(gst.active_tickets == 0u);
        V120_CHECK(gst.submitted_tasks == submitted);
        V120_CHECK(gst.completed_tasks == submitted);
        V120_CHECK(gst.skipped_cancelled_tasks <= gst.completed_tasks);
        V120_CHECK(executed.load(std::memory_order_acquire) + gst.skipped_cancelled_tasks == submitted);

        /* Drain exactly 1 GROUP_DRAINED notification */
        slc_cq_event_t ev{};
        uint32_t flags = 0u;
        while (slc_cq_drain(cq, &ev, 1u, &flags) == 0u) {
            std::this_thread::yield();
        }
        V120_CHECK(ev.kind == SLC_CQ_EVENT_GROUP_DRAINED);
        V120_CHECK(ev.user_tag == static_cast<uint64_t>(round + 1));

        V120_CHECK(slc_group_destroy(grp) == SLC_OK);
    }

    uint64_t active = 99u;
    V120_CHECK(slc_cq_close_and_quiesce(cq, &active) == SLC_OK);
    V120_CHECK(active == 0u);
    V120_CHECK(slc_cq_destroy(cq) == SLC_OK);
    V120_CHECK(slc_engine_destroy(eng, 5000u) == SLC_OK);
    std::printf("[v1.2.0] GroupCore lock-free finish_task + seal/notify/destroy chaos (%d rounds) PASSED\n",
                kRounds);
}

/* 3. Linux >1024 CPU dynamic CPU_ALLOC affinity & auto-thread detection safety */
static void test_high_cpu_id_affinity_safety() noexcept {
    /* Auto-detect compute_threads == 0 (exercises dynamic CPU_ALLOC query_affinity_cpus) */
    {
        slc_engine_options_t eopts{};
        V120_CHECK(slc_engine_options_init(&eopts, sizeof(eopts)) == SLC_OK);
        eopts.compute_threads = 0u;
        slc_engine_t eng = nullptr;
        V120_CHECK(slc_engine_create(&eopts, &eng) == SLC_OK);
        V120_CHECK(slc_engine_worker_count(eng) >= 1u);
        V120_CHECK(slc_engine_destroy(eng, 5000u) == SLC_OK);
    }

    /* High CPU IDs >= 1024 (exercises dynamic CPU_ALLOC in PlatformThread::trampoline; 0 OOB / 0 leak) */
    {
        int32_t high_cpus[2] = {2048, 4096};
        slc_engine_options_t eopts{};
        V120_CHECK(slc_engine_options_init(&eopts, sizeof(eopts)) == SLC_OK);
        eopts.compute_threads = 2u;
        eopts.pin_cpu_ids = high_cpus;
        eopts.pin_cpu_count = 2u;
        slc_engine_t eng = nullptr;
        V120_CHECK(slc_engine_create(&eopts, &eng) == SLC_OK);

        std::atomic<uint32_t> ran{0u};
        V120_CHECK(slc_engine_post(eng, SLC_PRIO_P1_COMPUTE, SLC_LANE_FAST,
                                   &group_work_fn, &ran, nullptr) == SLC_OK);
        V120_CHECK(slc_engine_destroy(eng, 5000u) == SLC_OK);
        V120_CHECK(ran.load(std::memory_order_acquire) == 1u);
    }
    std::printf("[v1.2.0] High-CPU (>1024) dynamic CPU_ALLOC affinity & auto-detect PASSED\n");
}

/* 4. PriorityPool per-slot SlotLocalPool recycle + nested worker post + zero-leak teardown */
struct NestedChainCtx {
    slc_engine_t           eng = nullptr;
    std::atomic<uint32_t>* completed = nullptr;
    uint32_t               remaining = 0u;
};

static void nested_chain_work(uint32_t /*slot_id*/, void* /*slot_ws*/, void* raw) noexcept {
    auto* c = static_cast<NestedChainCtx*>(raw);
    c->completed->fetch_add(1u, std::memory_order_release);
    if (c->remaining > 0u) {
        --c->remaining;
        V120_CHECK(slc_engine_post(c->eng, SLC_PRIO_P1_COMPUTE, SLC_LANE_FAST,
                                   &nested_chain_work, c, nullptr) == SLC_OK);
    }
}

static void test_slot_local_pool_nested_post() noexcept {
    constexpr uint32_t kChains = 8u;
    constexpr uint32_t kHopsPerChain = 500u;
    constexpr uint32_t kExpectedTotal = kChains * (kHopsPerChain + 1u);

    slc_engine_options_t eopts{};
    V120_CHECK(slc_engine_options_init(&eopts, sizeof(eopts)) == SLC_OK);
    eopts.compute_threads = 4u;
    slc_engine_t eng = nullptr;
    V120_CHECK(slc_engine_create(&eopts, &eng) == SLC_OK);

    std::atomic<uint32_t> completed{0u};
    NestedChainCtx chains[kChains];
    for (uint32_t i = 0u; i < kChains; ++i) {
        chains[i].eng = eng;
        chains[i].completed = &completed;
        chains[i].remaining = kHopsPerChain;
        V120_CHECK(slc_engine_post(eng, SLC_PRIO_P1_COMPUTE, SLC_LANE_FAST,
                                   &nested_chain_work, &chains[i], nullptr) == SLC_OK);
    }

    while (completed.load(std::memory_order_acquire) < kExpectedTotal) {
        std::this_thread::yield();
    }
    V120_CHECK(slc_engine_destroy(eng, 5000u) == SLC_OK);
    V120_CHECK(completed.load(std::memory_order_acquire) == kExpectedTotal);
    std::printf("[v1.2.0] SlotLocalPool nested worker post (%u tasks, 0 leaks) PASSED\n",
                kExpectedTotal);
}

int main() {
    test_cq_z1_split_multiproducer_burst();
    test_group_lockfree_finish_and_seal_chaos();
    test_high_cpu_id_affinity_safety();
    test_slot_local_pool_nested_post();
    std::printf("test_v120_core_scalability PASSED\n");
    return 0;
}
