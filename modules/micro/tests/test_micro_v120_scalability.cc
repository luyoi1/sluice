#include <sluice/cxx/engine.hpp>
#include <sluice/cxx/gate.hpp>
#include <sluice/micro.hpp>
#include "../src/micro_cgroup.h"

#include <atomic>
#include <cassert>
#include <cstdint>
#include <cstdio>
#include <cstdlib>
#include <cstring>
#include <thread>
#include <vector>

#if !defined(_WIN32)
#  include <sys/stat.h>
#  include <unistd.h>
#endif

namespace {

#define MICRO_CHECK(cond)                                                              \
    do {                                                                               \
        if (!(cond)) {                                                                 \
            std::fprintf(stderr, "FAIL %s:%d: %s\n", __FILE__, __LINE__, #cond);       \
            std::abort();                                                              \
        }                                                                              \
    } while (0)

#if !defined(_WIN32)

bool write_text_file(const char* path, const char* text) noexcept {
    FILE* f = ::fopen(path, "w");
    if (f == nullptr) {
        return false;
    }
    const std::size_t len = std::strlen(text);
    const bool ok = (::fwrite(text, 1u, len, f) == len) && (::fclose(f) == 0);
    return ok;
}

void test_cgroup_v2_and_v1_4vcpu_container() {
    char tmp_tmpl[] = "/tmp/sluice_micro_cg_XXXXXX";
    char* root = ::mkdtemp(tmp_tmpl);
    MICRO_CHECK(root != nullptr);

    char p_proc[512]{};
    char p_self[512]{};
    char p_cg[512]{};
    char p_v2_parent[512]{};
    char p_v2_leaf[512]{};
    char p_v1_ctrl[512]{};
    char p_v1_leaf[512]{};
    char fpath[1024]{};

    std::snprintf(p_proc, sizeof(p_proc), "%s/proc", root);
    std::snprintf(p_self, sizeof(p_self), "%s/proc/self", root);
    std::snprintf(p_cg, sizeof(p_cg), "%s/cg", root);
    std::snprintf(p_v2_parent, sizeof(p_v2_parent), "%s/cg/kubepods", root);
    std::snprintf(p_v2_leaf, sizeof(p_v2_leaf), "%s/cg/kubepods/pod4vcpu", root);
    std::snprintf(p_v1_ctrl, sizeof(p_v1_ctrl), "%s/cg/cpu,cpuacct", root);
    std::snprintf(p_v1_leaf, sizeof(p_v1_leaf), "%s/cg/cpu,cpuacct/docker4", root);

    MICRO_CHECK(::mkdir(p_proc, 0700) == 0);
    MICRO_CHECK(::mkdir(p_self, 0700) == 0);
    MICRO_CHECK(::mkdir(p_cg, 0700) == 0);
    MICRO_CHECK(::mkdir(p_v2_parent, 0700) == 0);
    MICRO_CHECK(::mkdir(p_v2_leaf, 0700) == 0);
    MICRO_CHECK(::mkdir(p_v1_ctrl, 0700) == 0);
    MICRO_CHECK(::mkdir(p_v1_leaf, 0700) == 0);

    // 1. cgroup v2: 4-vCPU container on 128-core host -> strictly 4
    std::snprintf(fpath, sizeof(fpath), "%s/cgroup", p_self);
    MICRO_CHECK(write_text_file(fpath, "0::/kubepods/pod4vcpu\n"));
    std::snprintf(fpath, sizeof(fpath), "%s/cpu.max", p_v2_parent);
    MICRO_CHECK(write_text_file(fpath, "max 100000\n"));
    std::snprintf(fpath, sizeof(fpath), "%s/cpu.max", p_v2_leaf);
    MICRO_CHECK(write_text_file(fpath, "400000 100000\n"));

    auto r_v2 = sluice::micro::detail::micro_detect_cgroup_cpus(p_proc, p_cg, 128u);
    MICRO_CHECK(r_v2.cgroup_limited);
    MICRO_CHECK(r_v2.cgroup_quota_cpus == 4u);
    MICRO_CHECK(r_v2.effective_cpus == 4u);

    // 2. cgroup v2 fractional ceil: 2.5 vCPU -> 3
    MICRO_CHECK(write_text_file(fpath, "250000 100000\n"));
    auto r_frac = sluice::micro::detail::micro_detect_cgroup_cpus(p_proc, p_cg, 128u);
    MICRO_CHECK(r_frac.cgroup_limited);
    MICRO_CHECK(r_frac.effective_cpus == 3u);

    // 3. cgroup v2 ancestor tighter than leaf: parent=2, leaf=4 -> 2
    MICRO_CHECK(write_text_file(fpath, "400000 100000\n"));
    std::snprintf(fpath, sizeof(fpath), "%s/cpu.max", p_v2_parent);
    MICRO_CHECK(write_text_file(fpath, "200000 100000\n"));
    auto r_anc = sluice::micro::detail::micro_detect_cgroup_cpus(p_proc, p_cg, 128u);
    MICRO_CHECK(r_anc.cgroup_limited);
    MICRO_CHECK(r_anc.effective_cpus == 2u);

    // 4. cgroup v1: 4-vCPU container on 128-core host -> strictly 4
    std::snprintf(fpath, sizeof(fpath), "%s/cgroup", p_self);
    MICRO_CHECK(write_text_file(fpath, "3:cpu,cpuacct:/docker4\n"));
    std::snprintf(fpath, sizeof(fpath), "%s/cpu.cfs_quota_us", p_v1_leaf);
    MICRO_CHECK(write_text_file(fpath, "400000\n"));
    std::snprintf(fpath, sizeof(fpath), "%s/cpu.cfs_period_us", p_v1_leaf);
    MICRO_CHECK(write_text_file(fpath, "100000\n"));
    auto r_v1 = sluice::micro::detail::micro_detect_cgroup_cpus(p_proc, p_cg, 128u);
    MICRO_CHECK(r_v1.cgroup_limited);
    MICRO_CHECK(r_v1.cgroup_quota_cpus == 4u);
    MICRO_CHECK(r_v1.effective_cpus == 4u);

    // 5. cgroup v1 unlimited (-1) -> falls back to affinity_override
    std::snprintf(fpath, sizeof(fpath), "%s/cpu.cfs_quota_us", p_v1_leaf);
    MICRO_CHECK(write_text_file(fpath, "-1\n"));
    auto r_unlim = sluice::micro::detail::micro_detect_cgroup_cpus(p_proc, p_cg, 16u);
    MICRO_CHECK(!r_unlim.cgroup_limited);
    MICRO_CHECK(r_unlim.effective_cpus == 16u);

    // Cleanup temp tree
    std::snprintf(fpath, sizeof(fpath), "%s/cpu.cfs_quota_us", p_v1_leaf);
    (void)::remove(fpath);
    std::snprintf(fpath, sizeof(fpath), "%s/cpu.cfs_period_us", p_v1_leaf);
    (void)::remove(fpath);
    std::snprintf(fpath, sizeof(fpath), "%s/cpu.max", p_v2_leaf);
    (void)::remove(fpath);
    std::snprintf(fpath, sizeof(fpath), "%s/cpu.max", p_v2_parent);
    (void)::remove(fpath);
    std::snprintf(fpath, sizeof(fpath), "%s/cgroup", p_self);
    (void)::remove(fpath);
    (void)::rmdir(p_v1_leaf);
    (void)::rmdir(p_v1_ctrl);
    (void)::rmdir(p_v2_leaf);
    (void)::rmdir(p_v2_parent);
    (void)::rmdir(p_cg);
    (void)::rmdir(p_self);
    (void)::rmdir(p_proc);
    (void)::rmdir(root);
}

#endif // !defined(_WIN32)

void test_micro_pool_auto_workers_matches_cgroup() {
    auto pool_res = sluice::micro::MicroPool::create();
    MICRO_CHECK(pool_res.has_value());
    auto stats_res = pool_res->stats();
    MICRO_CHECK(stats_res.has_value());

    uint32_t expected = sluice::micro::detail::micro_detect_cgroup_cpus().effective_cpus;
    if (expected == 0u) {
        expected = 4u;
    }
    if (expected > sluice::micro::kMaxMicroWorkers) {
        expected = sluice::micro::kMaxMicroWorkers;
    }
    MICRO_CHECK(stats_res->worker_count == expected);
    MICRO_CHECK(pool_res->close().has_value());
}

void test_bounded_spsc_queue_single_and_concurrent() {
    constexpr uint32_t kCap = 64u;
    uint64_t storage[kCap]{};
    sluice::micro::BoundedSpscQueue<uint64_t> q;
    q.init(storage, kCap);
    MICRO_CHECK(q.capacity() == kCap);
    MICRO_CHECK(q.empty_acquire());

    // Single-threaded fill, overflow, and batch drain
    for (uint64_t i = 0u; i < kCap; ++i) {
        MICRO_CHECK(q.try_push(i + 100u));
    }
    MICRO_CHECK(!q.try_push(999u));
    MICRO_CHECK(q.size_approx() == kCap);

    uint64_t batch[16]{};
    MICRO_CHECK(q.try_pop_batch(batch, 16u) == 16u);
    for (uint64_t i = 0u; i < 16u; ++i) {
        MICRO_CHECK(batch[i] == i + 100u);
    }

    uint64_t push_buf[16]{};
    for (uint64_t i = 0u; i < 16u; ++i) {
        push_buf[i] = 1000u + i;
    }
    MICRO_CHECK(q.try_push_batch(push_buf, 16u) == 16u);

    uint64_t v = 0u;
    for (uint64_t i = 16u; i < kCap; ++i) {
        MICRO_CHECK(q.try_pop(v));
        MICRO_CHECK(v == i + 100u);
    }
    for (uint64_t i = 0u; i < 16u; ++i) {
        MICRO_CHECK(q.try_pop(v));
        MICRO_CHECK(v == 1000u + i);
    }
    MICRO_CHECK(q.empty_acquire());

    // Concurrent 2-thread SPSC stress (200,000 items, exact FIFO)
    constexpr uint64_t kTotal = 200000u;
    std::thread producer([&]() {
        uint64_t sent = 0u;
        while (sent < kTotal) {
            uint64_t chunk[8]{};
            std::size_t n = 0u;
            while (n < 8u && (sent + n) < kTotal) {
                chunk[n] = sent + n;
                ++n;
            }
            const std::size_t pushed = q.try_push_batch(chunk, n);
            sent += pushed;
            if (pushed == 0u) {
                std::this_thread::yield();
            }
        }
    });

    uint64_t next_expected = 0u;
    while (next_expected < kTotal) {
        uint64_t out[8]{};
        const std::size_t popped = q.try_pop_batch(out, 8u);
        for (std::size_t i = 0u; i < popped; ++i) {
            MICRO_CHECK(out[i] == next_expected);
            ++next_expected;
        }
        if (popped == 0u) {
            std::this_thread::yield();
        }
    }
    producer.join();
    MICRO_CHECK(q.empty_acquire());
}

struct FanoutCtx {
    sluice::micro::MicroPoolRef pool;
    std::atomic<uint64_t>* completed = nullptr;
    uint32_t children = 0u;
};

void leaf_task(void* raw) noexcept {
    auto* cnt = static_cast<std::atomic<uint64_t>*>(raw);
    cnt->fetch_add(1u, std::memory_order_relaxed);
}

void parent_fanout_task(void* raw) noexcept {
    auto* ctx = static_cast<FanoutCtx*>(raw);
    for (uint32_t i = 0u; i < ctx->children; ++i) {
        while (!ctx->pool.post_local(sluice::micro::MicroTask{&leaf_task, ctx->completed}).has_value()) {
            std::this_thread::yield();
        }
    }
    ctx->completed->fetch_add(1u, std::memory_order_relaxed);
}

void test_distributed_inflight_post_local_drain() {
    sluice::micro::MicroPoolConfig cfg;
    cfg.worker_count = 4u;
    auto pool_res = sluice::micro::MicroPool::create(cfg);
    MICRO_CHECK(pool_res.has_value());
    sluice::micro::MicroPool& pool = *pool_res;

    constexpr uint32_t kRounds = 20u;
    constexpr uint32_t kParentsPerRound = 32u;
    constexpr uint32_t kChildrenPerParent = 32u;

    for (uint32_t r = 0u; r < kRounds; ++r) {
        std::atomic<uint64_t> done{0u};
        FanoutCtx ctx{pool.ref(), &done, kChildrenPerParent};
        for (uint32_t p = 0u; p < kParentsPerRound; ++p) {
            while (!pool.try_post(sluice::micro::MicroTask{&parent_fanout_task, &ctx}).has_value()) {
                std::this_thread::yield();
            }
        }
        MICRO_CHECK(pool.drain().has_value());
        const uint64_t expected =
            static_cast<uint64_t>(kParentsPerRound) * (1u + kChildrenPerParent);
        MICRO_CHECK(done.load(std::memory_order_acquire) == expected);
    }
    MICRO_CHECK(pool.close().has_value());
}

void test_sharded_api_state_close_race() {
    constexpr uint32_t kRounds = 16u;
    constexpr uint32_t kProducers = 8u;

    for (uint32_t r = 0u; r < kRounds; ++r) {
        sluice::micro::MicroPoolConfig cfg;
        cfg.worker_count = 4u;
        auto pool_res = sluice::micro::MicroPool::create(cfg);
        MICRO_CHECK(pool_res.has_value());
        sluice::micro::MicroPool& pool = *pool_res;
        sluice::micro::MicroPoolRef ref = pool.ref();

        std::atomic<bool> go{false};
        std::atomic<bool> stop_producers{false};
        std::atomic<uint64_t> accepted{0u};
        std::atomic<uint64_t> executed{0u};

        std::vector<std::thread> threads;
        threads.reserve(kProducers);
        for (uint32_t t = 0u; t < kProducers; ++t) {
            threads.emplace_back([&, t]() {
                while (!go.load(std::memory_order_acquire)) {
                    std::this_thread::yield();
                }
                sluice::micro::MicroTask batch[4]{
                    {&leaf_task, &executed},
                    {&leaf_task, &executed},
                    {&leaf_task, &executed},
                    {&leaf_task, &executed},
                };
                for (uint32_t i = 0u; i < 200u && !stop_producers.load(std::memory_order_relaxed); ++i) {
                    if ((i + t) % 5u == 0u) {
                        auto br = ref.try_post_batch(sluice::cxx::Span<const sluice::micro::MicroTask>(batch, 4u));
                        if (br.has_value()) {
                            accepted.fetch_add(*br, std::memory_order_relaxed);
                        } else if (br.error() == sluice::cxx::Error::engine_closing) {
                            break;
                        }
                    } else if ((i + t) % 11u == 0u) {
                        auto sr = ref.stats();
                        if (!sr.has_value() && sr.error() == sluice::cxx::Error::engine_closing) {
                            break;
                        }
                    } else {
                        const auto st = ref.try_post(sluice::micro::MicroTask{&leaf_task, &executed});
                        if (st.has_value()) {
                            accepted.fetch_add(1u, std::memory_order_relaxed);
                        } else if (st.error() == sluice::cxx::Error::engine_closing) {
                            break;
                        }
                    }
                }
            });
        }

        go.store(true, std::memory_order_release);
        std::this_thread::yield();
        MICRO_CHECK(pool.request_close().has_value());
        stop_producers.store(true, std::memory_order_relaxed);
        for (auto& th : threads) {
            th.join();
        }
        MICRO_CHECK(pool.close().has_value());
        MICRO_CHECK(executed.load(std::memory_order_acquire) ==
                    accepted.load(std::memory_order_acquire));
    }
}

struct BatchNodeCtx {
    sluice::micro::MicroPoolRef pool;
    std::atomic<uint32_t>* worker_mask = nullptr;
    std::atomic<uint32_t>* executed = nullptr;
};

void batch_node_fn(void* raw) noexcept {
    auto* ctx = static_cast<BatchNodeCtx*>(raw);
    const uint32_t w = ctx->pool.current_worker_index();
    if (w < 32u) {
        ctx->worker_mask->fetch_or(uint32_t{1u} << w, std::memory_order_relaxed);
    }
    // Brief spin so sibling workers have time to pick up their sharded sub-chains
    for (int i = 0; i < 200; ++i) {
        std::atomic_signal_fence(std::memory_order_seq_cst);
    }
    ctx->executed->fetch_add(1u, std::memory_order_relaxed);
}

void test_post_batch_nodes_sharding_parallelism() {
    sluice::micro::MicroPoolConfig cfg;
    cfg.worker_count = 4u;
    auto pool_res = sluice::micro::MicroPool::create(cfg);
    MICRO_CHECK(pool_res.has_value());
    sluice::micro::MicroPool& pool = *pool_res;

    constexpr std::size_t kCount = 64u;
    std::atomic<uint32_t> worker_mask{0u};
    std::atomic<uint32_t> executed{0u};
    BatchNodeCtx ctx{pool.ref(), &worker_mask, &executed};

    sluice::micro::MicroTaskNode nodes[kCount]{};
    for (std::size_t i = 0u; i < kCount; ++i) {
        nodes[i].fn = &batch_node_fn;
        nodes[i].ctx = &ctx;
        nodes[i].next.store((i + 1u < kCount) ? &nodes[i + 1u] : nullptr,
                            std::memory_order_relaxed);
    }

    MICRO_CHECK(pool.post_batch_nodes(&nodes[0], &nodes[kCount - 1u], kCount).has_value());
    MICRO_CHECK(pool.drain().has_value());
    MICRO_CHECK(executed.load(std::memory_order_acquire) == kCount);

    const uint32_t mask = worker_mask.load(std::memory_order_acquire);
    uint32_t distinct_workers = 0u;
    for (uint32_t b = 0u; b < 4u; ++b) {
        if ((mask & (uint32_t{1u} << b)) != 0u) {
            ++distinct_workers;
        }
    }
    MICRO_CHECK(distinct_workers >= 2u);
    MICRO_CHECK(pool.close().has_value());
}

void test_sharded_byte_cache_shrink_and_sharded_release() {
    sluice::cxx::EngineConfig eopts{};
    eopts.compute_threads = 2u;
    auto eng_res = sluice::cxx::Engine::create(eopts);
    MICRO_CHECK(eng_res.has_value());

    auto gate_res =
        sluice::cxx::ByteGate::create(*eng_res, 4 * 1024 * 1024, 1024 * 1024, false);
    MICRO_CHECK(gate_res.has_value());

    sluice::micro::ShardedByteCacheConfig ccfg;
    ccfg.shard_count = 8u;
    ccfg.chunk_bytes = 64 * 1024;
    ccfg.high_watermark_bytes = 128 * 1024;
    ccfg.max_fast_alloc_bytes = 32 * 1024;
    auto cache_res = sluice::micro::ShardedByteCache::create(gate_res->ref(), ccfg);
    MICRO_CHECK(cache_res.has_value());
    sluice::micro::ShardedByteCache& cache = *cache_res;

    // 1. Cached lease shrink validation
    auto l1 = cache.try_acquire(sluice::cxx::LaneClass::fast, 16 * 1024);
    MICRO_CHECK(l1.has_value());
    MICRO_CHECK(!l1->is_direct_core());
    MICRO_CHECK(l1->cached_bytes() == 16 * 1024);
    MICRO_CHECK(l1->shrink(0).error() == sluice::cxx::Error::invalid_arg);
    MICRO_CHECK(l1->shrink(32 * 1024).error() == sluice::cxx::Error::invalid_arg);
    MICRO_CHECK(l1->shrink(16 * 1024).has_value());
    MICRO_CHECK(l1->shrink(4 * 1024).has_value());
    MICRO_CHECK(l1->cached_bytes() == 4 * 1024);
    MICRO_CHECK(l1->reset().has_value());

    // 2. Direct Core lease shrink validation (size > max_fast_alloc_bytes)
    auto l2 = cache.try_acquire(sluice::cxx::LaneClass::fast, 64 * 1024);
    MICRO_CHECK(l2.has_value());
    MICRO_CHECK(l2->is_direct_core());
    MICRO_CHECK(l2->shrink(16 * 1024).has_value());
    MICRO_CHECK(l2->reset().has_value());

    // 3. Multi-threaded acquire + shrink + release stress (sharded active_releases)
    constexpr uint32_t kThreads = 8u;
    std::vector<std::thread> workers;
    workers.reserve(kThreads);
    for (uint32_t t = 0u; t < kThreads; ++t) {
        workers.emplace_back([&]() {
            for (int i = 0; i < 500; ++i) {
                auto lr = cache.try_acquire(sluice::cxx::LaneClass::fast, 8192);
                MICRO_CHECK(lr.has_value());
                MICRO_CHECK(lr->shrink(2048).has_value());
                MICRO_CHECK(lr->reset().has_value());
            }
        });
    }
    for (auto& th : workers) {
        th.join();
    }

    MICRO_CHECK(cache.close().has_value());
    auto gstats = gate_res->ref().stats();
    MICRO_CHECK(gstats.has_value());
    MICRO_CHECK(gstats->used_bytes == 0);
}

} // namespace

int main() {
#if !defined(_WIN32)
    test_cgroup_v2_and_v1_4vcpu_container();
#endif
    test_micro_pool_auto_workers_matches_cgroup();
    test_bounded_spsc_queue_single_and_concurrent();
    test_distributed_inflight_post_local_drain();
    test_sharded_api_state_close_race();
    test_post_batch_nodes_sharding_parallelism();
    test_sharded_byte_cache_shrink_and_sharded_release();
    std::printf("PASS: test_micro_v120_scalability (all 7 suites)\n");
    return 0;
}
