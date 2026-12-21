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

void test_clamp_oversized_conservation() {
    // Default ByteGate::create has clamp_oversized = true!
    constexpr int64_t kTotalBytes = 32 * 1024;
    cxx::EngineConfig ecfg{};
    ecfg.compute_threads = 2u;
    auto eng_res = cxx::Engine::create(ecfg);
    REQ(eng_res.has_value());
    auto gate_res = cxx::ByteGate::create(*eng_res, kTotalBytes, 8 * 1024); // clamp_oversized=true
    REQ(gate_res.has_value());

    ShardedByteCacheConfig cfg{};
    cfg.shard_count = 4u;
    cfg.chunk_bytes = 64 * 1024; // > kTotalBytes!
    cfg.high_watermark_bytes = 128 * 1024;
    cfg.max_fast_alloc_bytes = 32 * 1024;
    auto c_res = ShardedByteCache::create(gate_res->ref(), cfg);
    REQ(c_res.has_value());
    ShardedByteCache cache = std::move(*c_res);

    // Must NOT borrow a clamped 32 KiB backing lease while accounting 64 KiB!
    // Must fall back to direct Core leases and strictly conserve total_bytes.
    std::vector<MicroLease> held;
    for (int i = 0; i < 4; ++i) {
        auto l = cache.try_acquire(cxx::LaneClass::fast, 8 * 1024);
        REQ(l.has_value());
        REQ(l->is_direct_core());
        held.push_back(std::move(*l));
    }
    // Budget is now exhausted (4 * 8 KiB == 32 KiB): 5th acquire MUST fail with busy!
    auto l_over = cache.try_acquire(cxx::LaneClass::fast, 8 * 1024);
    REQ(!l_over.has_value() && l_over.error() == cxx::Error::busy);

    auto gs_full = gate_res->ref().stats();
    REQ(gs_full.has_value() && gs_full->used_bytes == kTotalBytes);

    for (auto& l : held) {
        REQ(l.reset().has_value());
    }
    REQ(cache.close().has_value());
    auto gs_end = gate_res->ref().stats();
    REQ(gs_end.has_value() && gs_end->used_bytes == 0);

    // Also verify runtime set_budget() shrinking below chunk_bytes under clamp_oversized=true.
    auto gate2_res = cxx::ByteGate::create(*eng_res, 256 * 1024, 64 * 1024); // clamp_oversized=true
    REQ(gate2_res.has_value());
    auto c2_res = ShardedByteCache::create(gate2_res->ref(), cfg);
    REQ(c2_res.has_value());
    ShardedByteCache cache2 = std::move(*c2_res);
    {
        auto l = cache2.try_acquire(cxx::LaneClass::fast, 4096);
        REQ(l.has_value() && !l->is_direct_core());
    }
    REQ(cache2.reclaim_idle().has_value());
    REQ(gate2_res->ref().set_budget(32 * 1024, 8 * 1024).has_value());
    auto l2 = cache2.try_acquire(cxx::LaneClass::fast, 16 * 1024);
    REQ(l2.has_value() && l2->is_direct_core());
    auto l3 = cache2.try_acquire(cxx::LaneClass::fast, 16 * 1024);
    REQ(l3.has_value() && l3->is_direct_core());
    auto l4 = cache2.try_acquire(cxx::LaneClass::fast, 16 * 1024);
    REQ(!l4.has_value() && l4.error() == cxx::Error::busy);
    REQ(l2->reset().has_value());
    REQ(l3->reset().has_value());
    REQ(cache2.close().has_value());
    auto gs2 = gate2_res->ref().stats();
    REQ(gs2.has_value() && gs2->used_bytes == 0);
}

void test_close_vs_release_lease_race() {
    cxx::EngineConfig ecfg{};
    ecfg.compute_threads = 2u;
    auto eng_res = cxx::Engine::create(ecfg);
    REQ(eng_res.has_value());
    auto gate_res = cxx::ByteGate::create(*eng_res, 4 * 1024 * 1024, 1024 * 1024);
    REQ(gate_res.has_value());

    ShardedByteCacheConfig cfg{};
    cfg.shard_count = 4u;
    cfg.chunk_bytes = 32 * 1024;
    cfg.high_watermark_bytes = 32 * 1024; // trigger try_shrink_shard post-publish
    cfg.max_fast_alloc_bytes = 16 * 1024;
    cfg.pressure_poll_stride = 1u; // trigger core_has_waiters() on every same-shard release

    for (int iter = 0; iter < 64; ++iter) {
        auto c_res = ShardedByteCache::create(gate_res->ref(), cfg);
        REQ(c_res.has_value());
        ShardedByteCache cache = std::move(*c_res);

        // Acquire one lease on main thread (will be released on worker thread -> remote return)
        // and one lease on worker thread (same-shard release -> post-publish shrink + poll).
        auto main_lease = cache.try_acquire(cxx::LaneClass::fast, 4096);
        REQ(main_lease.has_value());
        MicroLease remote_l = std::move(*main_lease);

        std::atomic<bool> ready{false};
        std::atomic<bool> go{false};
        std::thread releaser([&cache, &remote_l, &ready, &go]() {
            auto local_l = cache.try_acquire(cxx::LaneClass::fast, 4096);
            REQ(local_l.has_value());
            ready.store(true, std::memory_order_release);
            while (!go.load(std::memory_order_acquire)) {
                std::this_thread::yield();
            }
            REQ(local_l->reset().has_value());
            REQ(remote_l.reset().has_value());
        });

        while (!ready.load(std::memory_order_acquire)) {
            std::this_thread::yield();
        }
        go.store(true, std::memory_order_release);
        for (;;) {
            auto cst = cache.close();
            if (cst.has_value()) {
                break;
            }
            REQ(cst.error() == cxx::Error::busy);
            std::this_thread::yield();
        }
        releaser.join();
    }

    auto gs = gate_res->ref().stats();
    REQ(gs.has_value() && gs->used_bytes == 0);
}

void test_single_shard_cas_contention() {
    cxx::EngineConfig ecfg{};
    ecfg.compute_threads = 2u;
    auto eng_res = cxx::Engine::create(ecfg);
    REQ(eng_res.has_value());
    auto gate_res = cxx::ByteGate::create(*eng_res, 256 * 1024, 64 * 1024);
    REQ(gate_res.has_value());

    ShardedByteCacheConfig cfg{};
    cfg.shard_count = 1u; // maximize contention on a single shard's local_avail
    cfg.chunk_bytes = 32 * 1024;
    cfg.high_watermark_bytes = 64 * 1024;
    cfg.max_fast_alloc_bytes = 16 * 1024;
    auto c_res = ShardedByteCache::create(gate_res->ref(), cfg);
    REQ(c_res.has_value());
    ShardedByteCache cache = std::move(*c_res);

    std::vector<std::thread> threads;
    for (int t = 0; t < 6; ++t) {
        threads.emplace_back([&cache]() {
            for (int i = 0; i < 400; ++i) {
                auto l = cache.try_acquire(cxx::LaneClass::fast, 8192);
                if (l.has_value()) {
                    REQ(l->reset().has_value());
                }
            }
        });
    }
    for (auto& th : threads) {
        th.join();
    }
    auto st = cache.stats();
    REQ(st.has_value());
    REQ(st->total_cached_idle >= 0);
    REQ(st->total_backing_bytes >= 0);
    REQ(cache.close().has_value());
    auto gs = gate_res->ref().stats();
    REQ(gs.has_value() && gs->used_bytes == 0);
}

} // namespace

int main() {
    test_a1_same_thread_and_close_busy();
    test_a2_cross_thread_remote_return_and_reclaim();
    test_a3_conservation_and_peer_reclaim();
    test_set_budget_shrink();
    test_clamp_oversized_conservation();
    test_close_vs_release_lease_race();
    test_single_shard_cas_contention();
    std::printf("PASS: test_micro_sharded_gate\n");
    return 0;
}
