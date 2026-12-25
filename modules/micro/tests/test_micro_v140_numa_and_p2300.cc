#include <sluice/micro/bridge.hpp>
#include <sluice/micro/config.hpp>
#include <sluice/micro/execution_scheduler.hpp>
#include <sluice/micro/micro_pool.hpp>
#include <sluice/micro/telemetry_adapter.hpp>

#include "micro_numa.h"

#include <atomic>
#include <cstdint>
#include <cstdio>
#include <cstdlib>
#include <cstring>

#if defined(__linux__)
#  include <sys/stat.h>
#  include <unistd.h>
#endif

namespace {

int g_failures = 0;

#define CHECK(cond)                                                                         \
    do {                                                                                    \
        if (!(cond)) {                                                                      \
            std::fprintf(stderr, "FAIL %s:%d: %s\n", __FILE__, __LINE__, #cond);            \
            ++g_failures;                                                                   \
        }                                                                                   \
    } while (0)

namespace ex = sluice::execution;
using sluice::cxx::Error;
using sluice::micro::MicroLatencyHist;
using sluice::micro::MicroLatencySnapshot;
using sluice::micro::MicroPool;
using sluice::micro::MicroPoolConfig;
using sluice::micro::MicroPoolRef;
using sluice::micro::MicroPoolStats;
using sluice::micro::MicroScheduler;
using sluice::micro::MicroScheduleSender;
using sluice::micro::MicroTask;
using sluice::micro::export_micro_latency_to_hdr;
using sluice::micro::fill_telemetry_micro_pool_snapshot;
using sluice::micro::micro_bulk;
using sluice::micro::snapshot_micro_latency;
using sluice::micro::to_slc_latency_hist;

// Compile-time P2300 concept checks
static_assert(ex::scheduler<MicroScheduler>);
static_assert(ex::sender<MicroScheduleSender>);
static_assert(ex::sender<decltype(micro_bulk<8>(
                  MicroPoolRef{}, 0u, [](std::size_t) noexcept {}))>);

void test_numa_sysfs_cpulist_and_grouping() {
    using namespace sluice::micro::detail;

    // Safe fallback on null/zero inputs
    CHECK(micro_detect_cpu_numa_map(nullptr, 0u, nullptr) == 1u);
    CHECK(!micro_pin_current_thread_cpu(999999u));

    uint32_t cpu_to_node[64]{};

#if defined(__linux__)
    // Construct a fake sysfs node tree with sparse node IDs (node0 & node2)
    char root_dir[256]{};
    std::snprintf(root_dir,
                  sizeof(root_dir),
                  "/tmp/sluice_micro_numa_test_%ld",
                  static_cast<long>(::getpid()));
    char node0_dir[320]{};
    char node2_dir[320]{};
    char node0_file[384]{};
    char node2_file[384]{};
    std::snprintf(node0_dir, sizeof(node0_dir), "%s/node0", root_dir);
    std::snprintf(node2_dir, sizeof(node2_dir), "%s/node2", root_dir);
    std::snprintf(node0_file, sizeof(node0_file), "%s/cpulist", node0_dir);
    std::snprintf(node2_file, sizeof(node2_file), "%s/cpulist", node2_dir);

    (void)::mkdir(root_dir, 0700);
    (void)::mkdir(node0_dir, 0700);
    (void)::mkdir(node2_dir, 0700);

    bool wrote_files = false;
    if (FILE* f0 = std::fopen(node0_file, "w")) {
        std::fputs("0-3,8\n", f0);
        std::fclose(f0);
        if (FILE* f2 = std::fopen(node2_file, "w")) {
            std::fputs("4-7,9\n", f2);
            std::fclose(f2);
            wrote_files = true;
        }
    }
    CHECK(wrote_files);

    const uint32_t discovered = micro_detect_cpu_numa_map(cpu_to_node, 64u, root_dir);
    CHECK(discovered == 3u);
    CHECK(cpu_to_node[0] == 0u);
    CHECK(cpu_to_node[1] == 0u);
    CHECK(cpu_to_node[2] == 0u);
    CHECK(cpu_to_node[3] == 0u);
    CHECK(cpu_to_node[8] == 0u);
    CHECK(cpu_to_node[4] == 2u);
    CHECK(cpu_to_node[5] == 2u);
    CHECK(cpu_to_node[6] == 2u);
    CHECK(cpu_to_node[7] == 2u);
    CHECK(cpu_to_node[9] == 2u);

    (void)::unlink(node0_file);
    (void)::unlink(node2_file);
    (void)::rmdir(node0_dir);
    (void)::rmdir(node2_dir);
    (void)::rmdir(root_dir);
#else
    // Synthetic sparse NUMA map for non-Linux hosts
    cpu_to_node[0] = 0u;
    cpu_to_node[1] = 0u;
    cpu_to_node[2] = 0u;
    cpu_to_node[3] = 0u;
    cpu_to_node[8] = 0u;
    cpu_to_node[4] = 2u;
    cpu_to_node[5] = 2u;
    cpu_to_node[6] = 2u;
    cpu_to_node[7] = 2u;
    cpu_to_node[9] = 2u;
#endif

    // Verify compact O(W) grouping compacts sparse OS node IDs {0, 2} into {0, 1}
    const uint32_t worker_cpus[6] = {0u, 4u, 2u, 7u, 8u, 9u};
    const MicroNumaWorkerGroups g = micro_build_numa_groups(6u, worker_cpus, cpu_to_node, 64u);
    CHECK(g.node_count == 2u);
    CHECK(g.worker_node[0] == g.worker_node[2]);
    CHECK(g.worker_node[0] == g.worker_node[4]);
    CHECK(g.worker_node[1] == g.worker_node[3]);
    CHECK(g.worker_node[1] == g.worker_node[5]);
    CHECK(g.worker_node[0] != g.worker_node[1]);
    CHECK(g.node_offset[0] == 0u);
    CHECK(g.node_offset[1] == 3u);
    CHECK(g.node_offset[2] == 6u);

    // Every worker in each contiguous slice must belong to that node
    bool seen[6]{};
    for (uint32_t n = 0u; n < g.node_count; ++n) {
        for (uint32_t idx = g.node_offset[n]; idx < g.node_offset[n + 1u]; ++idx) {
            const uint32_t w = g.node_workers[idx];
            CHECK(w < 6u);
            if (w < 6u) {
                CHECK(g.worker_node[w] == n);
                CHECK(!seen[w]);
                seen[w] = true;
            }
        }
    }
    for (uint32_t w = 0u; w < 6u; ++w) {
        CHECK(seen[w]);
    }
}

struct FanoutCtx {
    MicroPoolRef pool{};
    std::atomic<uint32_t>* executed = nullptr;
    uint32_t depth = 0u;
};

void fanout_leaf(void* raw) noexcept {
    auto* cnt = static_cast<std::atomic<uint32_t>*>(raw);
    cnt->fetch_add(1u, std::memory_order_relaxed);
}

void fanout_root(void* raw) noexcept {
    auto* ctx = static_cast<FanoutCtx*>(raw);
    for (uint32_t i = 0u; i < ctx->depth; ++i) {
        if (!ctx->pool.post_local(MicroTask{&fanout_leaf, ctx->executed}).has_value()) {
            ctx->executed->fetch_add(1u, std::memory_order_relaxed);
        }
    }
    ctx->executed->fetch_add(1u, std::memory_order_relaxed);
}

void test_micro_pool_pin_cpu_ids_and_numa_steal() {
    // 1. Invalid pin_cpu_count with nullptr must fail cleanly with invalid_arg
    {
        MicroPoolConfig bad_cfg{};
        bad_cfg.worker_count = 2u;
        bad_cfg.pin_cpu_ids = nullptr;
        bad_cfg.pin_cpu_count = 2u;
        auto bad_exp = MicroPool::create(bad_cfg);
        CHECK(!bad_exp.has_value());
        if (!bad_exp.has_value()) {
            CHECK(bad_exp.error() == Error::invalid_arg);
        }
    }

    // 2. Valid pin_cpu_ids + numa_local_steal high fan-out stress
    {
        const uint32_t pins[2] = {0u, 1u};
        MicroPoolConfig cfg{};
        cfg.worker_count = 4u;
        cfg.pin_cpu_ids = pins;
        cfg.pin_cpu_count = 2u;
        cfg.numa_local_steal = true;

        auto pool_exp = MicroPool::create(cfg);
        CHECK(pool_exp.has_value());
        if (!pool_exp.has_value()) {
            return;
        }
        MicroPool pool = std::move(*pool_exp);
        std::atomic<uint32_t> executed{0u};
        constexpr uint32_t kRoots = 16u;
        constexpr uint32_t kDepth = 32u;
        FanoutCtx ctxs[kRoots]{};
        for (uint32_t i = 0u; i < kRoots; ++i) {
            ctxs[i].pool = pool.ref();
            ctxs[i].executed = &executed;
            ctxs[i].depth = kDepth;
            CHECK(pool.try_post(MicroTask{&fanout_root, &ctxs[i]}).has_value());
        }
        CHECK(pool.drain().has_value());
        CHECK(executed.load(std::memory_order_acquire) == kRoots * (kDepth + 1u));
        CHECK(pool.close().has_value());
    }

    // 3. Out-of-range CPU ID must fall back gracefully with zero crash
    {
        const uint32_t bad_pins[1] = {60000u};
        MicroPoolConfig cfg{};
        cfg.worker_count = 2u;
        cfg.pin_cpu_ids = bad_pins;
        cfg.pin_cpu_count = 1u;
        auto pool_exp = MicroPool::create(cfg);
        CHECK(pool_exp.has_value());
        if (pool_exp.has_value()) {
            std::atomic<uint32_t> cnt{0u};
            CHECK(pool_exp->try_post(MicroTask{&fanout_leaf, &cnt}).has_value());
            CHECK(pool_exp->drain().has_value());
            CHECK(cnt.load(std::memory_order_acquire) == 1u);
            CHECK(pool_exp->close().has_value());
        }
    }
}

struct StopTestReceiver {
    using receiver_concept = ex::receiver_t;

    ex::inplace_stop_token token{};
    std::atomic<int>* outcome = nullptr; // 1=value, 2=error, 3=stopped

    auto get_env() const noexcept {
        return ex::prop{ex::get_stop_token, token};
    }

    void set_value() && noexcept {
        outcome->store(1, std::memory_order_release);
    }

    void set_error(Error) && noexcept {
        outcome->store(2, std::memory_order_release);
    }

    void set_stopped() && noexcept {
        outcome->store(3, std::memory_order_release);
    }
};

void test_micro_scheduler_p2300_schedule_and_bulk() {
    MicroPoolConfig cfg{};
    cfg.worker_count = 4u;
    auto pool_exp = MicroPool::create(cfg);
    CHECK(pool_exp.has_value());
    if (!pool_exp.has_value()) {
        return;
    }
    MicroPool pool = std::move(*pool_exp);

    MicroScheduler sched1(pool);
    MicroScheduler sched2(pool.ref());
    MicroScheduler empty_sched{};

    CHECK(sched1.valid());
    CHECK(!empty_sched.valid());
    CHECK(sched1 == sched2);
    CHECK(sched1 != empty_sched);
    CHECK(ex::get_forward_progress_guarantee(sched1) ==
          ex::forward_progress_guarantee::parallel);

    // 1. Completion scheduler query
    auto sndr = sched1.schedule();
    auto comp_sched = ex::get_completion_scheduler<ex::set_value_t>(ex::get_env(sndr));
    CHECK(comp_sched == sched1);

    // 2. schedule() | then(...) | sync_wait() executes on MicroPool worker
    {
        auto res = ex::sync_wait(
            sched1.schedule() |
            ex::then([&pool]() noexcept -> int {
                return pool.is_current_worker() ? 42 : -1;
            }));
        CHECK(res.has_value());
        if (res.has_value()) {
            CHECK(*res == 42);
        }
    }

    // 3. Invalid scheduler delivers Error::invalid_arg
    {
        auto res = ex::sync_wait(empty_sched.schedule());
        CHECK(!res.has_value());
        if (!res.has_value()) {
            CHECK(res.error() == Error::invalid_arg);
        }
    }

    // 4. Pre-stopped inplace_stop_source delivers set_stopped
    {
        ex::inplace_stop_source stop_src;
        stop_src.request_stop();
        std::atomic<int> outcome{0};
        auto op = ex::connect(sched1.schedule(), StopTestReceiver{stop_src.get_token(), &outcome});
        ex::start(op);
        CHECK(outcome.load(std::memory_order_acquire) == 3);
    }

    // 5. micro_bulk<8> executes all 1024 indices exactly once
    {
        constexpr std::size_t kN = 1024u;
        std::atomic<uint32_t> hits[kN]{};
        for (std::size_t i = 0u; i < kN; ++i) {
            hits[i].store(0u, std::memory_order_relaxed);
        }
        auto bulk_sndr = micro_bulk<8u>(pool.ref(), kN, [&hits](std::size_t idx) noexcept {
            hits[idx].fetch_add(1u, std::memory_order_relaxed);
        });
        auto bulk_comp = ex::get_completion_scheduler<ex::set_value_t>(ex::get_env(bulk_sndr));
        CHECK(bulk_comp == sched1);
        auto res = ex::sync_wait(std::move(bulk_sndr));
        CHECK(res.has_value());
        for (std::size_t i = 0u; i < kN; ++i) {
            CHECK(hits[i].load(std::memory_order_acquire) == 1u);
        }
    }

    // 6. micro_bulk<8> with shape == 0 completes immediately with value
    {
        std::atomic<uint32_t> calls{0u};
        auto res = ex::sync_wait(micro_bulk<8u>(pool.ref(), 0u, [&calls](std::size_t) noexcept {
            calls.fetch_add(1u, std::memory_order_relaxed);
        }));
        CHECK(res.has_value());
        CHECK(calls.load(std::memory_order_acquire) == 0u);
    }

    // 7. micro_bulk<8> with pre-stopped stop_token delivers set_stopped and runs 0 items
    {
        ex::inplace_stop_source stop_src;
        stop_src.request_stop();
        std::atomic<uint32_t> calls{0u};
        std::atomic<int> outcome{0};
        auto op = ex::connect(
            micro_bulk<8u>(pool.ref(), 64u, [&calls](std::size_t) noexcept {
                calls.fetch_add(1u, std::memory_order_relaxed);
            }),
            StopTestReceiver{stop_src.get_token(), &outcome});
        ex::start(op);
        CHECK(outcome.load(std::memory_order_acquire) == 3);
        CHECK(calls.load(std::memory_order_acquire) == 0u);
    }

    CHECK(pool.close().has_value());
}

struct MockMicroPoolSnapshot {
    uint32_t worker_count = 0u;
    uint32_t deque_capacity = 0u;
    uint32_t inbox_capacity = 0u;
    uint32_t parked_workers = 0u;
    uint32_t active_searchers = 0u;
    bool closing = false;
    uint64_t tasks_executed = 0u;
    uint64_t steals_succeeded = 0u;
    uint64_t lifo_hits = 0u;
    uint64_t parks = 0u;
    uint64_t wakeups = 0u;
    uint64_t tasks_pushed = 0u;
    uint64_t batch_posts = 0u;
    uint64_t post_overloaded = 0u;
    uint64_t external_help_executed = 0u;
};

struct MockHdrHistogram {
    uint64_t total_recorded = 0u;
    uint64_t calls = 0u;
    uint64_t last_mid = 0u;

    void record_n(uint64_t value_ns, uint64_t n) noexcept {
        total_recorded += n;
        ++calls;
        last_mid = value_ns;
    }
};

void test_micro_latency_hist_telemetry_adapter() {
    MicroLatencyHist hist{};
    const uint64_t samples[10] = {
        8u, 25u, 100u, 400u, 1500u, 8000u, 32000u, 120000u, 500000u, 2000000u
    };
    for (uint32_t rep = 0u; rep < 100u; ++rep) {
        for (std::size_t i = 0u; i < 10u; ++i) {
            hist.record_ns(samples[i]);
        }
    }
    CHECK(hist.total_count() == 1000u);

    // 1. Core slc_latency_hist_t conversion (nanoseconds -> Core microsecond log2 buckets)
    const slc_latency_hist_t raw = to_slc_latency_hist(hist);
    CHECK(raw.struct_size == static_cast<uint32_t>(sizeof(slc_latency_hist_t)));
    CHECK(raw.abi_version == SLC_LATENCY_HIST_ABI_VERSION);
    CHECK(raw.total_samples == 1000u);
    CHECK(raw.buckets[0] == 400u);  // 8ns, 25ns, 100ns, 400ns -> < 1 us -> bucket 0
    CHECK(raw.buckets[1] == 100u);  // 1500ns -> mid 1 us -> bucket 1 [1, 2) us
    CHECK(raw.buckets[11] == 100u); // 2000000ns -> mid 1572 us -> bucket 11 [1024, 2048) us
    CHECK(raw.sum_us > 0u);
    CHECK(raw.max_us == 1572u);
    uint64_t sum = 0u;
    for (std::size_t i = 0u; i < SLC_LATENCY_BUCKETS; ++i) {
        sum += raw.buckets[i];
    }
    CHECK(sum == 1000u);

    // 2. MicroLatencySnapshot monotonic percentiles
    const MicroLatencySnapshot snap = snapshot_micro_latency(hist);
    CHECK(snap.total_count == 1000u);
    CHECK(snap.p50_ns > 0u);
    CHECK(snap.p50_ns <= snap.p95_ns);
    CHECK(snap.p95_ns <= snap.p99_ns);
    CHECK(snap.p99_ns <= snap.p999_ns);
    for (std::size_t i = 0u; i < MicroLatencyHist::kBuckets; ++i) {
        CHECK(snap.buckets[i] == hist.bucket_count(i));
    }

    // 3. Duck-typed MicroPoolSnapshot export
    MicroPoolStats st{};
    st.worker_count = 8u;
    st.deque_capacity = 2048u;
    st.inbox_capacity = 1024u;
    st.parked_workers = 3u;
    st.active_searchers = 1u;
    st.closing = false;
    st.tasks_executed = 12345u;
    st.steals_succeeded = 678u;
    st.lifo_hits = 910u;
    st.parks = 11u;
    st.wakeups = 12u;
    st.tasks_pushed = 12345u;
    st.batch_posts = 44u;
    st.post_overloaded = 2u;
    st.external_help_executed = 5u;

    MockMicroPoolSnapshot dst{};
    fill_telemetry_micro_pool_snapshot(st, dst);
    CHECK(dst.worker_count == 8u);
    CHECK(dst.deque_capacity == 2048u);
    CHECK(dst.inbox_capacity == 1024u);
    CHECK(dst.parked_workers == 3u);
    CHECK(dst.active_searchers == 1u);
    CHECK(!dst.closing);
    CHECK(dst.tasks_executed == 12345u);
    CHECK(dst.steals_succeeded == 678u);
    CHECK(dst.lifo_hits == 910u);
    CHECK(dst.parks == 11u);
    CHECK(dst.wakeups == 12u);
    CHECK(dst.tasks_pushed == 12345u);
    CHECK(dst.batch_posts == 44u);
    CHECK(dst.post_overloaded == 2u);
    CHECK(dst.external_help_executed == 5u);

    // 4. Duck-typed HdrHistogram export
    MockHdrHistogram hdr{};
    export_micro_latency_to_hdr(hist, hdr);
    CHECK(hdr.total_recorded == 1000u);
    CHECK(hdr.calls > 0u);
    CHECK(hdr.last_mid > 0u);
}

} // namespace

int main() {
    test_numa_sysfs_cpulist_and_grouping();
    test_micro_pool_pin_cpu_ids_and_numa_steal();
    test_micro_scheduler_p2300_schedule_and_bulk();
    test_micro_latency_hist_telemetry_adapter();
    if (g_failures != 0) {
        std::fprintf(stderr, "test_micro_v140_numa_and_p2300: %d failure(s)\n", g_failures);
        return 1;
    }
    std::printf("PASS: test_micro_v140_numa_and_p2300\n");
    return 0;
}
