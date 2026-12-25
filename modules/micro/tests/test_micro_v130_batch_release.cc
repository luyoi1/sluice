#include <sluice/cxx/engine.hpp>
#include <sluice/cxx/gate.hpp>
#include <sluice/micro/sharded_byte_cache.hpp>

#include <atomic>
#include <cstdint>
#include <cstdio>
#include <cstdlib>
#include <thread>
#include <utility>
#include <vector>

namespace {

#define BATCH_REQ(cond)                                                                \
    do {                                                                               \
        if (!(cond)) {                                                                 \
            std::fprintf(stderr, "FAIL %s:%d: %s\n", __FILE__, __LINE__, #cond);       \
            std::abort();                                                              \
        }                                                                              \
    } while (0)

struct GateWaiterCtx {
    std::atomic<bool> done{false};
    std::atomic<slc_err_t> ec{SLC_ERR_INTERNAL};
    std::atomic<slc_lease_token_t> tok{0u};
};

void on_gate_waiter_done(void* raw, slc_err_t ec, slc_lease_token_t lease) noexcept {
    auto* ctx = static_cast<GateWaiterCtx*>(raw);
    ctx->ec.store(ec, std::memory_order_relaxed);
    ctx->tok.store(lease, std::memory_order_relaxed);
    ctx->done.store(true, std::memory_order_release);
}

void test_reclaim_idle_multi_shard_batch_release() {
    sluice::cxx::EngineConfig ecfg{};
    ecfg.compute_threads = 2u;
    auto eng = sluice::cxx::Engine::create(ecfg);
    BATCH_REQ(eng.has_value());

    constexpr int64_t kChunk = 64 * 1024;
    constexpr uint32_t kShards = 16u;
    // Budget fits all 16 shards (1 MiB) so a subsequent 1 MiB waiter must block until batch reclaim.
    auto gate = sluice::cxx::ByteGate::create(*eng, kChunk * kShards, 0, false);
    BATCH_REQ(gate.has_value());

    sluice::micro::ShardedByteCacheConfig ccfg{};
    ccfg.shard_count = kShards;
    ccfg.chunk_bytes = kChunk;
    ccfg.high_watermark_bytes = kChunk * 2;
    ccfg.max_fast_alloc_bytes = 32 * 1024;
    auto cache_res = sluice::micro::ShardedByteCache::create(gate->ref(), ccfg);
    BATCH_REQ(cache_res.has_value());
    auto cache = std::move(*cache_res);

    // 16 distinct threads fill their own shards and immediately return leases.
    std::vector<std::thread> fillers;
    fillers.reserve(kShards);
    for (uint32_t t = 0u; t < kShards; ++t) {
        fillers.emplace_back([&]() {
            auto l = cache.try_acquire(sluice::cxx::LaneClass::fast, 4096);
            for (int attempt = 0;
                 attempt < 256 && !l.has_value() && l.error() == sluice::cxx::Error::busy;
                 ++attempt) {
                std::this_thread::yield();
                l = cache.try_acquire(sluice::cxx::LaneClass::fast, 4096);
            }
            BATCH_REQ(l.has_value());
            BATCH_REQ(l->reset().has_value());
        });
    }
    for (auto& th : fillers) {
        th.join();
    }

    auto st_before = cache.stats();
    BATCH_REQ(st_before.has_value());
    const int64_t backed = st_before->total_backing_bytes;
    BATCH_REQ(backed >= kChunk * 8);

    // Park a large async waiter on Core ByteGate that can only be granted after reclaim_idle().
    slc_op_storage_t op_storage{};
    GateWaiterCtx wctx{};
    slc_lease_token_t imm_tok = 0u;
    slc_op_t op = nullptr;
    const slc_err_t arc = slc_gate_acquire_async(
        gate->ref().native_handle(),
        nullptr,
        0u,
        SLC_LANE_FAST,
        kChunk * kShards,
        &op_storage,
        &on_gate_waiter_done,
        &wctx,
        &imm_tok,
        &op);
    BATCH_REQ(arc == SLC_PENDING && imm_tok == 0u);

    // Single reclaim_idle() releases all idle shard backing tokens via slc_gate_release_batch().
    auto freed = cache.reclaim_idle();
    BATCH_REQ(freed.has_value());
    BATCH_REQ(*freed == backed);

    auto st_after = cache.stats();
    BATCH_REQ(st_after.has_value());
    BATCH_REQ(st_after->total_backing_bytes == 0);
    BATCH_REQ(st_after->peer_reclaims >= 8u);

    // The blocked waiter on Core ByteGate must be woken and granted cleanly.
    while (!wctx.done.load(std::memory_order_acquire)) {
        std::this_thread::yield();
    }
    BATCH_REQ(wctx.ec.load(std::memory_order_relaxed) == SLC_OK);
    const slc_lease_token_t granted_tok = wctx.tok.load(std::memory_order_relaxed);
    BATCH_REQ(granted_tok != 0u);
    BATCH_REQ(slc_gate_release(gate->ref().native_handle(), granted_tok) == SLC_OK);

    BATCH_REQ(cache.close().has_value());
    auto gstats = gate->ref().stats();
    BATCH_REQ(gstats.has_value() && gstats->used_bytes == 0);
}

void test_close_multi_shard_batch_release_and_busy_retry() {
    sluice::cxx::EngineConfig ecfg{};
    ecfg.compute_threads = 2u;
    auto eng = sluice::cxx::Engine::create(ecfg);
    BATCH_REQ(eng.has_value());

    constexpr int64_t kChunk = 64 * 1024;
    constexpr uint32_t kShards = 16u;
    auto gate = sluice::cxx::ByteGate::create(*eng, kChunk * kShards * 2, 0, false);
    BATCH_REQ(gate.has_value());

    sluice::micro::ShardedByteCacheConfig ccfg{};
    ccfg.shard_count = kShards;
    ccfg.chunk_bytes = kChunk;
    ccfg.high_watermark_bytes = kChunk * 2;
    ccfg.max_fast_alloc_bytes = 32 * 1024;
    auto cache_res = sluice::micro::ShardedByteCache::create(gate->ref(), ccfg);
    BATCH_REQ(cache_res.has_value());
    auto cache = std::move(*cache_res);

    // Fill 16 shards across 16 threads; keep 1 lease live on main thread.
    std::vector<std::thread> fillers;
    fillers.reserve(kShards);
    for (uint32_t t = 0u; t < kShards; ++t) {
        fillers.emplace_back([&]() {
            auto l = cache.try_acquire(sluice::cxx::LaneClass::fast, 4096);
            for (int attempt = 0;
                 attempt < 256 && !l.has_value() && l.error() == sluice::cxx::Error::busy;
                 ++attempt) {
                std::this_thread::yield();
                l = cache.try_acquire(sluice::cxx::LaneClass::fast, 4096);
            }
            BATCH_REQ(l.has_value());
            BATCH_REQ(l->reset().has_value());
        });
    }
    for (auto& th : fillers) {
        th.join();
    }

    auto held = cache.try_acquire(sluice::cxx::LaneClass::fast, 4096);
    BATCH_REQ(held.has_value() && !held->is_direct_core());

    // First close() must return busy, while batch-releasing all other idle shards.
    auto c1 = cache.close();
    BATCH_REQ(!c1.has_value() && c1.error() == sluice::cxx::Error::busy);
    auto gmid = gate->ref().stats();
    BATCH_REQ(gmid.has_value());
    BATCH_REQ(gmid->used_bytes == kChunk);

    // Release final held lease and retry close() -> must succeed with 0 bytes used.
    BATCH_REQ(held->reset().has_value());
    BATCH_REQ(cache.close().has_value());
    auto gend = gate->ref().stats();
    BATCH_REQ(gend.has_value() && gend->used_bytes == 0);
}

void test_reclaim_idle_vs_close_concurrent_tsan() {
    sluice::cxx::EngineConfig ecfg{};
    ecfg.compute_threads = 2u;
    auto eng = sluice::cxx::Engine::create(ecfg);
    BATCH_REQ(eng.has_value());

    auto gate = sluice::cxx::ByteGate::create(*eng, 4 * 1024 * 1024, 512 * 1024, false);
    BATCH_REQ(gate.has_value());

    constexpr uint32_t kRounds = 16u;
    for (uint32_t r = 0u; r < kRounds; ++r) {
        sluice::micro::ShardedByteCacheConfig ccfg{};
        ccfg.shard_count = 16u;
        ccfg.chunk_bytes = 64 * 1024;
        ccfg.high_watermark_bytes = 128 * 1024;
        ccfg.max_fast_alloc_bytes = 32 * 1024;
        auto cache_res = sluice::micro::ShardedByteCache::create(gate->ref(), ccfg);
        BATCH_REQ(cache_res.has_value());
        auto cache = std::move(*cache_res);

        std::atomic<bool> stop{false};
        std::vector<std::thread> workers;
        workers.reserve(6u);

        for (uint32_t t = 0u; t < 4u; ++t) {
            workers.emplace_back([&]() {
                while (!stop.load(std::memory_order_relaxed)) {
                    auto l = cache.try_acquire(sluice::cxx::LaneClass::fast, 4096);
                    if (l.has_value()) {
                        BATCH_REQ(l->reset().has_value());
                    } else if (l.error() == sluice::cxx::Error::engine_closing) {
                        break;
                    }
                }
            });
        }
        for (uint32_t t = 0u; t < 2u; ++t) {
            workers.emplace_back([&]() {
                while (!stop.load(std::memory_order_relaxed)) {
                    auto fr = cache.reclaim_idle();
                    BATCH_REQ(fr.has_value());
                    std::this_thread::yield();
                }
            });
        }

        std::this_thread::yield();
        stop.store(true, std::memory_order_relaxed);
        for (auto& th : workers) {
            th.join();
        }
        BATCH_REQ(cache.close().has_value());
        auto gs = gate->ref().stats();
        BATCH_REQ(gs.has_value() && gs->used_bytes == 0);
    }
}

} // namespace

int main() {
    test_reclaim_idle_multi_shard_batch_release();
    test_close_multi_shard_batch_release_and_busy_retry();
    test_reclaim_idle_vs_close_concurrent_tsan();
    std::printf("PASS: test_micro_v130_batch_release (all 3 suites)\n");
    return 0;
}
