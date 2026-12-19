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

void test_a1_same_thread_and_close_busy() {
    cxx::EngineConfig ecfg{};
    ecfg.compute_threads = 2u;
    auto eng_res = cxx::Engine::create(ecfg);
    REQ(eng_res.has_value());
    auto gate_res = cxx::ByteGate::create(*eng_res, 4 * 1024 * 1024, 1024 * 1024, false);
    REQ(gate_res.has_value());

    ShardedByteCacheConfig cfg{};
    cfg.shard_count = 8u;
    cfg.chunk_bytes = 64 * 1024;
    cfg.high_watermark_bytes = 128 * 1024;
    cfg.max_fast_alloc_bytes = 32 * 1024;
    auto c_res = ShardedByteCache::create(gate_res->ref(), cfg);
    REQ(c_res.has_value());
    ShardedByteCache cache = std::move(*c_res);

    {
        auto l1 = cache.try_acquire(cxx::LaneClass::fast, 4096);
        REQ(l1.has_value() && !l1->is_direct_core());
        REQ(l1->cached_bytes() == 4096);

        // Slow class bypasses directly to Core ByteGate
        auto l_slow = cache.try_acquire(cxx::LaneClass::slow, 4096);
        REQ(l_slow.has_value() && l_slow->is_direct_core());
        REQ(l_slow->cached_bytes() == 0);

        // Oversized fast bypasses directly to Core ByteGate
        auto l_big = cache.try_acquire(cxx::LaneClass::fast, 64 * 1024);
        REQ(l_big.has_value() && l_big->is_direct_core());

        // close() MUST fail with Error::busy while leases are live
        auto cst = cache.close();
        REQ(!cst.has_value() && cst.error() == cxx::Error::busy);

        REQ(l1->reset().has_value());
        REQ(l_slow->reset().has_value());
        REQ(l_big->reset().has_value());
    }

    auto st_before = cache.stats();
    REQ(st_before.has_value());
    REQ(st_before->fast_hits == 0u);
    REQ(st_before->core_refills >= 1u);
    REQ(st_before->core_bypasses >= 2u);

    REQ(cache.close().has_value());
    auto gstats = gate_res->ref().stats();
    REQ(gstats.has_value() && gstats->used_bytes == 0);
}

void test_a2_cross_thread_remote_return_and_reclaim() {
    cxx::EngineConfig ecfg{};
    ecfg.compute_threads = 2u;
    auto eng_res = cxx::Engine::create(ecfg);
    REQ(eng_res.has_value());
    auto gate_res = cxx::ByteGate::create(*eng_res, 2 * 1024 * 1024, 512 * 1024, false);
    REQ(gate_res.has_value());

    ShardedByteCacheConfig cfg{};
    cfg.shard_count = 8u;
    cfg.chunk_bytes = 64 * 1024;
    cfg.high_watermark_bytes = 128 * 1024;
    cfg.max_fast_alloc_bytes = 32 * 1024;
    auto c_res = ShardedByteCache::create(gate_res->ref(), cfg);
    REQ(c_res.has_value());
    ShardedByteCache cache = std::move(*c_res);

    constexpr int kCount = 256;
    std::vector<MicroLease> handoff(kCount);
    std::thread producer([&]() {
        for (int i = 0; i < kCount; ++i) {
            auto l = cache.try_acquire(cxx::LaneClass::fast, 4096);
            REQ(l.has_value());
            handoff[static_cast<std::size_t>(i)] = std::move(*l);
        }
    });
    producer.join();

    std::thread consumer([&]() {
        for (int i = 0; i < kCount; ++i) {
            REQ(handoff[static_cast<std::size_t>(i)].reset().has_value());
        }
    });
    consumer.join();

    auto st = cache.stats();
    REQ(st.has_value());
    REQ(st->remote_returns > 0u);

    auto rec = cache.reclaim_idle();
    REQ(rec.has_value() && *rec > 0);

    auto gstats = gate_res->ref().stats();
    REQ(gstats.has_value() && gstats->used_bytes == 0);

    REQ(cache.close().has_value());
}

void test_a3_conservation_and_peer_reclaim() {
    constexpr int64_t kTotalBytes = 512 * 1024;
    cxx::EngineConfig ecfg{};
    ecfg.compute_threads = 4u;
    auto eng_res = cxx::Engine::create(ecfg);
    REQ(eng_res.has_value());
    auto gate_res = cxx::ByteGate::create(*eng_res, kTotalBytes, 128 * 1024, false);
    REQ(gate_res.has_value());

    ShardedByteCacheConfig cfg{};
    cfg.shard_count = 8u;
    cfg.chunk_bytes = 64 * 1024;
    cfg.high_watermark_bytes = 128 * 1024;
    cfg.max_fast_alloc_bytes = 32 * 1024;
    auto c_res = ShardedByteCache::create(gate_res->ref(), cfg);
    REQ(c_res.has_value());
    ShardedByteCache cache = std::move(*c_res);

    std::atomic<int64_t> peak_used{0};
    std::atomic<bool> stop{false};

    auto update_peak = [&]() {
        auto gs = gate_res->ref().stats();
        if (gs.has_value()) {
            int64_t cur = peak_used.load(std::memory_order_relaxed);
            while (gs->used_bytes > cur &&
                   !peak_used.compare_exchange_weak(cur, gs->used_bytes, std::memory_order_relaxed)) {
            }
        }
    };

    std::vector<std::thread> threads;
    // 4 mouse threads (fast, 4 KiB)
    for (int t = 0; t < 4; ++t) {
        threads.emplace_back([&]() {
            for (int i = 0; i < 400; ++i) {
                auto l = cache.try_acquire(cxx::LaneClass::fast, 4096);
                update_peak();
                if (l.has_value()) {
                    REQ(l->reset().has_value());
                }
            }
        });
    }
    // 2 elephant threads (slow, 128 KiB, bypasses to Core)
    for (int t = 0; t < 2; ++t) {
        threads.emplace_back([&]() {
            for (int i = 0; i < 80; ++i) {
                auto l = cache.try_acquire(cxx::LaneClass::slow, 128 * 1024);
                update_peak();
                if (l.has_value()) {
                    REQ(l->is_direct_core());
                    REQ(l->reset().has_value());
                }
            }
        });
    }
    // 1 shrink/reclaim observer
    std::thread observer([&]() {
        while (!stop.load(std::memory_order_acquire)) {
            update_peak();
            (void)cache.reclaim_idle();
            std::this_thread::yield();
        }
    });

    for (auto& th : threads) {
        th.join();
    }
    stop.store(true, std::memory_order_release);
    observer.join();

    REQ(peak_used.load(std::memory_order_relaxed) <= kTotalBytes);
    REQ(cache.close().has_value());
    auto gs = gate_res->ref().stats();
    REQ(gs.has_value() && gs->used_bytes == 0);
}

void test_set_budget_shrink() {
    cxx::EngineConfig ecfg{};
    ecfg.compute_threads = 2u;
    auto eng_res = cxx::Engine::create(ecfg);
    REQ(eng_res.has_value());
    auto gate_res = cxx::ByteGate::create(*eng_res, 1024 * 1024, 256 * 1024, false);
    REQ(gate_res.has_value());

    ShardedByteCacheConfig cfg{};
    cfg.shard_count = 4u;
    cfg.chunk_bytes = 64 * 1024;
    cfg.high_watermark_bytes = 128 * 1024;
    cfg.max_fast_alloc_bytes = 32 * 1024;
    auto c_res = ShardedByteCache::create(gate_res->ref(), cfg);
    REQ(c_res.has_value());
    ShardedByteCache cache = std::move(*c_res);

    {
        auto l = cache.try_acquire(cxx::LaneClass::fast, 4096);
        REQ(l.has_value());
    }
    auto rec = cache.reclaim_idle();
    REQ(rec.has_value() && *rec >= 64 * 1024);

    // Core budget can now shrink below previous cached chunk
    REQ(gate_res->ref().set_budget(32 * 1024, 16 * 1024).has_value());
    // Oversized fast vs new budget still respects hard limit
    auto l_ok = cache.try_acquire(cxx::LaneClass::fast, 16 * 1024);
    REQ(l_ok.has_value() && l_ok->is_direct_core());
    REQ(l_ok->reset().has_value());

    REQ(cache.close().has_value());
}

} // namespace

int main() {
    test_a1_same_thread_and_close_busy();
    test_a2_cross_thread_remote_return_and_reclaim();
    test_a3_conservation_and_peer_reclaim();
    test_set_budget_shrink();
    std::printf("PASS: test_micro_sharded_gate\n");
    return 0;
}
