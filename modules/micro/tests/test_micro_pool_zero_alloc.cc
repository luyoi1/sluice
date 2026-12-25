#include <sluice/cxx/engine.hpp>
#include <sluice/cxx/gate.hpp>
#include <sluice/micro.hpp>

#include <atomic>
#include <cstdint>
#include <cstdio>
#include <cstdlib>
#include <utility>

extern "C" uint64_t sluice_test_malloc_calls() noexcept;
extern "C" uint64_t sluice_test_free_calls() noexcept;
extern "C" int sluice_test_alloc_interpose_active() noexcept;

#define REQ(cond)                                                              \
    do {                                                                       \
        if (!(cond)) {                                                         \
            std::fprintf(stderr, "FAIL at %s:%d: %s\n", __FILE__, __LINE__, #cond); \
            std::abort();                                                      \
        }                                                                      \
    } while (0)

using namespace sluice;
using namespace sluice::micro;

namespace {

struct IncCtx {
    std::atomic<uint64_t>* done = nullptr;
    MicroLatch* latch = nullptr;
};

void inc_task(void* raw) noexcept {
    auto* c = static_cast<IncCtx*>(raw);
    if (c->done != nullptr) {
        c->done->fetch_add(1u, std::memory_order_relaxed);
    }
    if (c->latch != nullptr) {
        c->latch->count_down();
    }
}

struct ForkCtx {
    MicroPoolRef pool{};
    MicroLatch* latch = nullptr;
    uint32_t depth = 0u;
    std::atomic<uint64_t>* leaves = nullptr;
};

void fork_join_task(void* raw) noexcept {
    auto* c = static_cast<ForkCtx*>(raw);
    if (c->depth == 0u) {
        c->leaves->fetch_add(1u, std::memory_order_relaxed);
        c->latch->count_down();
        return;
    }
    // Pre-sliced static buffer indices aren't needed if we just count down 1 and post_local 1 child
    // to exercise owner-private LIFO slot with 0 heap allocations.
    c->depth -= 1u;
    const auto st = c->pool.post_local(MicroTask{&fork_join_task, c});
    if (!st) {
        std::abort();
    }
}

} // namespace

int main() {
    const int active = sluice_test_alloc_interpose_active();

    MicroPoolConfig cfg{};
    cfg.worker_count = 4u;
    cfg.deque_capacity = 256u;
    cfg.inbox_capacity = 256u;
    auto pool_res = MicroPool::create(cfg);
    REQ(pool_res.has_value());
    MicroPool pool = std::move(*pool_res);

    // Warm up workers & ShardedByteCache shard backing chunk
    std::atomic<uint64_t> done{0u};
    IncCtx ictx{&done, nullptr};
    for (int i = 0; i < 16; ++i) {
        REQ(pool.try_post(MicroTask{&inc_task, &ictx}).has_value());
    }
    REQ(pool.drain().has_value());
    REQ(done.load(std::memory_order_relaxed) == 16u);

    cxx::EngineConfig ecfg{};
    ecfg.compute_threads = 2u;
    auto eng_res = cxx::Engine::create(ecfg);
    REQ(eng_res.has_value());
    auto gate_res = cxx::ByteGate::create(*eng_res, 4 * 1024 * 1024, 1024 * 1024, false);
    REQ(gate_res.has_value());
    ShardedByteCacheConfig scfg{};
    scfg.shard_count = 8u;
    scfg.chunk_bytes = 64 * 1024;
    scfg.high_watermark_bytes = 128 * 1024;
    scfg.max_fast_alloc_bytes = 32 * 1024;
    auto cache_res = ShardedByteCache::create(gate_res->ref(), scfg);
    REQ(cache_res.has_value());
    ShardedByteCache cache = std::move(*cache_res);

    // Warm one chunk in the calling thread's shard
    {
        auto l = cache.try_acquire(cxx::LaneClass::fast, 256);
        REQ(l.has_value());
    }

    // Prepare static batch/node arrays before zero-alloc measurement window
    static MicroTask s_batch[64]{};
    static MicroTaskNode s_nodes[64]{};
    for (std::size_t i = 0u; i < 64u; ++i) {
        s_batch[i] = MicroTask{&inc_task, &ictx};
        s_nodes[i].fn = &inc_task;
        s_nodes[i].ctx = &ictx;
        s_nodes[i].next.store(i + 1u < 64u ? &s_nodes[i + 1u] : nullptr, std::memory_order_relaxed);
    }

    done.store(0u, std::memory_order_relaxed);
    const uint64_t m0 = active ? sluice_test_malloc_calls() : 0u;
    const uint64_t f0 = active ? sluice_test_free_calls() : 0u;

    // 1. try_post
    for (int i = 0; i < 32; ++i) {
        REQ(pool.try_post(MicroTask{&inc_task, &ictx}).has_value());
    }
    // 2. try_post_batch
    auto bres = pool.try_post_batch(cxx::Span<const MicroTask>(s_batch, 64u));
    REQ(bres.has_value() && *bres == 64u);
    // 3. post_batch_nodes
    REQ(pool.post_batch_nodes(&s_nodes[0], &s_nodes[63], 64u).has_value());
    REQ(pool.drain().has_value());
    // 4. post_node reuse
    for (int i = 0; i < 16; ++i) {
        REQ(pool.post_node(s_nodes[i]).has_value());
    }
    REQ(pool.drain().has_value());
    // 5. post_local chain + wait_helping
    MicroLatch latch(8u);
    std::atomic<uint64_t> leaves{0u};
    ForkCtx fctx[8]{};
    for (int i = 0; i < 8; ++i) {
        fctx[i] = ForkCtx{pool.ref(), &latch, 4u, &leaves};
        REQ(pool.try_post(MicroTask{&fork_join_task, &fctx[i]}).has_value());
    }
    REQ(pool.wait_helping(latch).has_value());
    // 6. ShardedByteCache hot path + v1.3.0 zero-alloc reclaim_idle() batch release
    for (int i = 0; i < 128; ++i) {
        auto l = cache.try_acquire(cxx::LaneClass::fast, 256);
        REQ(l.has_value());
        REQ(l->reset().has_value());
    }
    auto rres = cache.reclaim_idle();
    REQ(rres.has_value() && *rres > 0);
    // 7. stats()
    REQ(pool.stats().has_value());
    REQ(cache.stats().has_value());

    const uint64_t m1 = active ? sluice_test_malloc_calls() : 0u;
    const uint64_t f1 = active ? sluice_test_free_calls() : 0u;

    REQ(done.load(std::memory_order_relaxed) == 32u + 64u + 64u + 16u);
    REQ(leaves.load(std::memory_order_relaxed) == 8u);
    if (active) {
        REQ(m1 - m0 == 0u);
        REQ(f1 - f0 == 0u);
    }

    REQ(cache.close().has_value());
    REQ(pool.close().has_value());
    std::printf("PASS: test_micro_pool_zero_alloc (interpose=%s, dMalloc=%llu, dFree=%llu)\n",
                active ? "ACTIVE" : "inactive",
                static_cast<unsigned long long>(m1 - m0),
                static_cast<unsigned long long>(f1 - f0));
    return 0;
}
