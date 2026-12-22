#include <sluice/cxx/coro.hpp>
#include <sluice/execution.hpp>

#include <algorithm>
#include <array>
#include <atomic>
#include <coroutine>
#include <cstdint>
#include <cstdio>
#include <cstdlib>
#include <memory>
#include <thread>
#include <utility>
#include <vector>

#define CHECK(cond)                                                                      \
    do {                                                                                 \
        if (!(cond)) {                                                                   \
            std::fprintf(stderr, "FAIL %s:%d: %s\n", __FILE__, __LINE__, #cond);         \
            std::abort();                                                                \
        }                                                                                \
    } while (0)

namespace {

using namespace sluice::cxx;
namespace coro = sluice::cxx::coro;
namespace exec = sluice::execution;

static_assert(alignof(coro::CoroCqDispatcher) == 64u,
              "CoroCqDispatcher must be 64-byte aligned for shard isolation");
static_assert(alignof(exec::ExecutionCqDispatcher) == 64u,
              "ExecutionCqDispatcher must be 64-byte aligned for shard isolation");
static_assert(sizeof(coro::CoroCqDispatcher) <= 1024u,
              "CoroCqDispatcher should stay compact (4 shards / 64 buckets <= 1 KiB)");

static constexpr std::uintptr_t test_base_addr(uint64_t addr64, uint32_t addr32) noexcept {
    if constexpr (sizeof(std::uintptr_t) >= 8u) {
        return static_cast<std::uintptr_t>(addr64);
    } else {
        return static_cast<std::uintptr_t>(addr32);
    }
}

template <std::size_t kBuckets>
static void check_bucket_distribution(const char* label,
                                      std::size_t (*hash_fn)(const void*, std::size_t) noexcept) {
    // 1. 64-byte-aligned addresses within a single 4 KiB page (64 addresses).
    //    Old shift-xor hash collapsed all 64 into at most 4 buckets.
    {
        std::array<std::size_t, kBuckets> counts{};
        const std::uintptr_t page_base = test_base_addr(0x00007f0012340000ULL, 0x12340000u);
        for (std::size_t i = 0u; i < 64u; ++i) {
            const void* ptr = reinterpret_cast<const void*>(page_base + i * 64u);
            const std::size_t b = hash_fn(ptr, kBuckets);
            CHECK(b < kBuckets);
            counts[b] += 1u;
        }
        std::size_t distinct = 0u;
        std::size_t max_load = 0u;
        for (std::size_t c : counts) {
            if (c > 0u) ++distinct;
            if (c > max_load) max_load = c;
        }
        CHECK(distinct >= (kBuckets >= 256u ? 40u : 30u));
        CHECK(max_load <= (kBuckets >= 256u ? 5u : 6u));
    }

    // 2. 256-byte-stride addresses within a single 4 KiB page (16 addresses).
    //    Old shift-xor hash collapsed all 16 into 1 single bucket.
    {
        std::array<std::size_t, kBuckets> counts{};
        const std::uintptr_t page_base = test_base_addr(0x00007f0056780000ULL, 0x56780000u);
        for (std::size_t i = 0u; i < 16u; ++i) {
            const void* ptr = reinterpret_cast<const void*>(page_base + i * 256u);
            const std::size_t b = hash_fn(ptr, kBuckets);
            CHECK(b < kBuckets);
            counts[b] += 1u;
        }
        std::size_t distinct = 0u;
        std::size_t max_load = 0u;
        for (std::size_t c : counts) {
            if (c > 0u) ++distinct;
            if (c > max_load) max_load = c;
        }
        CHECK(distinct >= (kBuckets >= 256u ? 12u : 10u));
        CHECK(max_load <= (kBuckets >= 256u ? 3u : 4u));
    }

    // 3. 256-byte-stride addresses across 16 pages (256 addresses).
    {
        std::array<std::size_t, kBuckets> counts{};
        const std::uintptr_t base = test_base_addr(0x0000555500000000ULL, 0x20000000u);
        for (std::size_t i = 0u; i < 256u; ++i) {
            const void* ptr = reinterpret_cast<const void*>(base + i * 256u);
            const std::size_t b = hash_fn(ptr, kBuckets);
            CHECK(b < kBuckets);
            counts[b] += 1u;
        }
        std::size_t distinct = 0u;
        std::size_t max_load = 0u;
        for (std::size_t c : counts) {
            if (c > 0u) ++distinct;
            if (c > max_load) max_load = c;
        }
        CHECK(distinct >= (kBuckets >= 256u ? 140u : 55u));
        CHECK(max_load <= (kBuckets >= 256u ? 7u : 12u));
    }

    // 4. Mean probe length on 1024 64-byte-aligned addresses.
    {
        std::array<std::size_t, kBuckets> counts{};
        const std::uintptr_t base = test_base_addr(0x00007fff00000000ULL, 0x30000000u);
        constexpr std::size_t kN = 1024u;
        for (std::size_t i = 0u; i < kN; ++i) {
            const void* ptr = reinterpret_cast<const void*>(base + i * 64u);
            counts[hash_fn(ptr, kBuckets)] += 1u;
        }
        std::size_t total_probes = 0u;
        for (std::size_t c : counts) {
            total_probes += (c * (c + 1u)) / 2u;
        }
        const double mean_probe = static_cast<double>(total_probes) / static_cast<double>(kN);
        // Expected uniform mean probe length: ~2.5 for 256 buckets, ~8.5 for 64 buckets.
        // Baseline 16 buckets with 64B-aligned clustering was ~32.5+ (64B page clustering).
        CHECK(mean_probe <= (kBuckets >= 256u ? 3.5 : 10.5));
    }

    std::printf("[PASS] %s hash distribution (%zu buckets)\n", label, kBuckets);
}

static void test_hash_distribution() {
    check_bucket_distribution<64u>("CoroCqDispatcher", &coro::detail::cq_active_bucket_index);
    check_bucket_distribution<256u>("ExecutionCqDispatcher", &exec::detail::exec_active_bucket_index);
}

struct alignas(64) TestExecItem {
    exec::ExecCqRecord rec{};
    CqNode node{};
    std::atomic<uint32_t>* hits = nullptr;
    std::atomic<uint32_t> completed_rounds{0u};
    uint32_t id = 0u;
};

static void test_exec_dispatch(exec::ExecCqRecord* r, const slc_cq_event_t*) noexcept {
    auto* item = reinterpret_cast<TestExecItem*>(r);
    item->hits->fetch_add(1u, std::memory_order_relaxed);
    item->completed_rounds.fetch_add(1u, std::memory_order_release);
}

static void test_exec_doubly_linked_unlink() {
    exec::ExecutionCqDispatcher disp;
    CHECK(disp.init().has_value());
    const slc_cq_t raw_cq = disp.cq_ref().native_handle();

    // Find 4 distinct items that hash to the exact same bucket to exercise head/middle/tail unlinks.
    std::vector<TestExecItem> pool(2048);
    std::array<TestExecItem*, 4> same_bucket{};
    std::size_t target_bucket = 0u;
    std::size_t found = 0u;
    for (std::size_t b = 0u; b < 256u && found < 4u; ++b) {
        found = 0u;
        for (auto& item : pool) {
            if (exec::detail::exec_active_bucket_index(&item.rec, 256u) == b) {
                same_bucket[found++] = &item;
                if (found == 4u) {
                    target_bucket = b;
                    break;
                }
            }
        }
    }
    CHECK(found == 4u);
    (void)target_bucket;

    std::atomic<uint32_t> hits{0u};
    for (std::size_t i = 0u; i < 4u; ++i) {
        same_bucket[i]->rec.dispatch_fn = &test_exec_dispatch;
        same_bucket[i]->hits = &hits;
        same_bucket[i]->id = static_cast<uint32_t>(i);
    }

    // Nullptr and unregistered unregister must be safe no-ops.
    disp.unregister_cq_record(nullptr);
    disp.unregister_cq_record(&same_bucket[0]->rec);

    // Case A: Register [0, 1, 2, 3] (list head->tail: 3 -> 2 -> 1 -> 0).
    // Unregister middle (2), tail (0), head (3); drain remaining (1).
    for (std::size_t i = 0u; i < 4u; ++i) {
        disp.register_cq_record(&same_bucket[i]->rec);
        CHECK(same_bucket[i]->rec.is_active_registered());
    }
    disp.unregister_cq_record(&same_bucket[2]->rec); // middle
    CHECK(!same_bucket[2]->rec.is_active_registered());
    disp.unregister_cq_record(&same_bucket[2]->rec); // double-unregister no-op

    disp.unregister_cq_record(&same_bucket[0]->rec); // tail
    CHECK(!same_bucket[0]->rec.is_active_registered());

    disp.unregister_cq_record(&same_bucket[3]->rec); // head
    CHECK(!same_bucket[3]->rec.is_active_registered());

    // Post all 4; only item 1 should match & dispatch.
    for (std::size_t i = 0u; i < 4u; ++i) {
        CHECK(slc_cq_post(raw_cq, same_bucket[i]->node.raw(), &same_bucket[i]->rec, i, SLC_OK) == SLC_OK);
    }
    auto drained = disp.drain_once(16u);
    CHECK(drained.has_value());
    CHECK(hits.load(std::memory_order_relaxed) == 1u);
    CHECK(!same_bucket[1]->rec.is_active_registered());
    // Late unregister after take_active_cq_record must be a no-op.
    disp.unregister_cq_record(&same_bucket[1]->rec);

    // Case B: Register [0, 1, 2, 3], take middle via CQ drain, then unregister remaining.
    hits.store(0u, std::memory_order_relaxed);
    for (std::size_t i = 0u; i < 4u; ++i) {
        disp.register_cq_record(&same_bucket[i]->rec);
    }
    CHECK(slc_cq_post(raw_cq, same_bucket[1]->node.raw(), &same_bucket[1]->rec, 11u, SLC_OK) == SLC_OK);
    CHECK(slc_cq_post(raw_cq, same_bucket[3]->node.raw(), &same_bucket[3]->rec, 33u, SLC_OK) == SLC_OK);
    drained = disp.drain_once(16u);
    CHECK(drained.has_value());
    CHECK(hits.load(std::memory_order_relaxed) == 2u);
    CHECK(!same_bucket[1]->rec.is_active_registered());
    CHECK(!same_bucket[3]->rec.is_active_registered());
    CHECK(same_bucket[0]->rec.is_active_registered());
    CHECK(same_bucket[2]->rec.is_active_registered());
    disp.unregister_cq_record(&same_bucket[0]->rec);
    disp.unregister_cq_record(&same_bucket[2]->rec);
    CHECK(!same_bucket[0]->rec.is_active_registered());
    CHECK(!same_bucket[2]->rec.is_active_registered());

    CHECK(disp.shutdown().has_value());
    std::printf("[PASS] ExecutionCqDispatcher O(1) doubly-linked unlink\n");
}

static void test_exec_concurrent_external_cq() {
    auto cq_r = CompletionQueue::create();
    CHECK(cq_r.has_value());
    CompletionQueue ext_cq = std::move(*cq_r);

    constexpr int kWorkers = 3;
    constexpr std::size_t kPerWorker = 128u;
    constexpr int kRounds = 20;

    struct ExtHitTracker {
        std::array<std::atomic<uint32_t>, kWorkers> per_worker{};
        std::atomic<uint32_t> total{0u};
    } ext_tracker{};

    exec::ExecutionCqDispatcher disp;
    CHECK(disp.bind_external(
                  ext_cq.ref(),
                  nullptr,
                  nullptr,
                  [](const slc_cq_event_t& ev, void* ctx) noexcept {
                      if (ev.kind == SLC_CQ_EVENT_USER_NODE && (ev.user_tag & 0xFFFF0000u) == 0x55AA0000u) {
                          auto* tracker = static_cast<ExtHitTracker*>(ctx);
                          const std::size_t w = static_cast<std::size_t>(ev.user_tag & 0xFFFFu);
                          if (w < static_cast<std::size_t>(kWorkers)) {
                              tracker->per_worker[w].fetch_add(1u, std::memory_order_release);
                          }
                          tracker->total.fetch_add(1u, std::memory_order_release);
                      }
                  },
                  &ext_tracker)
              .has_value());

    const slc_cq_t raw_cq = disp.cq_ref().native_handle();

    std::vector<TestExecItem> items(static_cast<std::size_t>(kWorkers) * kPerWorker);
    std::vector<CqNode> host_nodes(static_cast<std::size_t>(kWorkers) * 8u);
    std::atomic<uint32_t> rec_hits{0u};
    for (auto& item : items) {
        item.rec.dispatch_fn = &test_exec_dispatch;
        item.hits = &rec_hits;
    }

    std::atomic<int> workers_done{0};
    std::vector<std::thread> threads;
    threads.reserve(kWorkers);
    for (int w = 0; w < kWorkers; ++w) {
        threads.emplace_back([&, w]() {
            const std::size_t base = static_cast<std::size_t>(w) * kPerWorker;
            const std::size_t hbase = static_cast<std::size_t>(w) * 8u;
            const uint64_t worker_tag = 0x55AA0000u | static_cast<uint64_t>(w);
            for (int r = 0; r < kRounds; ++r) {
                for (std::size_t i = 0u; i < kPerWorker; ++i) {
                    disp.register_cq_record(&items[base + i].rec);
                }
                // Post bogus/unmapped host user_ctx pointers (must NEVER be dereferenced!)
                for (std::size_t h = 0u; h < 8u; ++h) {
                    void* bogus_ptr = reinterpret_cast<void*>(
                        test_base_addr(0xdeadbeef0000ULL, 0xdead0000u) +
                        static_cast<std::uintptr_t>(w * 64u + h * 64u));
                    while (slc_cq_post(raw_cq, host_nodes[hbase + h].raw(), bogus_ptr, worker_tag, SLC_OK) != SLC_OK) {
                        std::this_thread::yield();
                    }
                }
                // Half unregister, half post completion
                for (std::size_t i = 0u; i < kPerWorker; ++i) {
                    if ((i & 1u) == 0u) {
                        disp.unregister_cq_record(&items[base + i].rec);
                    } else {
                        while (slc_cq_post(raw_cq, items[base + i].node.raw(),
                                           &items[base + i].rec, i, SLC_OK) != SLC_OK) {
                            std::this_thread::yield();
                        }
                    }
                }
                for (std::size_t i = 1u; i < kPerWorker; i += 2u) {
                    while (items[base + i].completed_rounds.load(std::memory_order_acquire) <
                           static_cast<uint32_t>(r + 1)) {
                        std::this_thread::yield();
                    }
                }
                // Wait for THIS worker's own host nodes to be drained before reusing them in next round
                const uint32_t expected_worker_ext = static_cast<uint32_t>((r + 1) * 8);
                while (ext_tracker.per_worker[static_cast<std::size_t>(w)].load(std::memory_order_acquire) <
                       expected_worker_ext) {
                    std::this_thread::yield();
                }
            }
            workers_done.fetch_add(1, std::memory_order_release);
        });
    }

    const uint32_t expected_rec_total = static_cast<uint32_t>(kWorkers * (kPerWorker / 2u) * kRounds);
    const uint32_t expected_ext_total = static_cast<uint32_t>(kWorkers * 8 * kRounds);
    while (workers_done.load(std::memory_order_acquire) < kWorkers ||
           rec_hits.load(std::memory_order_acquire) < expected_rec_total ||
           ext_tracker.total.load(std::memory_order_acquire) < expected_ext_total) {
        (void)disp.drain_once(256u);
        std::this_thread::yield();
    }
    for (auto& t : threads) t.join();
    CHECK(rec_hits.load(std::memory_order_acquire) == expected_rec_total);
    CHECK(ext_tracker.total.load(std::memory_order_acquire) == expected_ext_total);

    CHECK(disp.shutdown().has_value());
    CHECK(ext_cq.close().has_value());
    CHECK(ext_cq.destroy().has_value());
    std::printf("[PASS] ExecutionCqDispatcher concurrent sharded + external CQ safety\n");
}

struct EagerCoro {
    struct promise_type {
        EagerCoro get_return_object() noexcept {
            return EagerCoro{std::coroutine_handle<promise_type>::from_promise(*this)};
        }
        std::suspend_never initial_suspend() noexcept { return {}; }
        std::suspend_always final_suspend() noexcept { return {}; }
        void return_void() noexcept {}
        void unhandled_exception() noexcept { std::abort(); }
    };
    std::coroutine_handle<promise_type> h{};
    EagerCoro() = default;
    explicit EagerCoro(std::coroutine_handle<promise_type> handle) : h(handle) {}
    EagerCoro(EagerCoro&& o) noexcept : h(std::exchange(o.h, {})) {}
    EagerCoro& operator=(EagerCoro&& o) noexcept {
        if (this != &o) {
            if (h) h.destroy();
            h = std::exchange(o.h, {});
        }
        return *this;
    }
    ~EagerCoro() { if (h) h.destroy(); }
};

static EagerCoro coro_gate_waiter(ByteGate& gate,
                                  coro::CoroCqDispatcher& disp,
                                  coro::CancelToken cancel,
                                  std::atomic<uint32_t>& acquired_cnt,
                                  std::atomic<uint32_t>& cancelled_cnt) {
    auto lease = co_await coro::acquire(gate, LaneClass::fast, 1, disp, OpAttrs{}, cancel);
    if (lease) {
        acquired_cnt.fetch_add(1u, std::memory_order_relaxed);
    } else if (lease.error() == Error::cancelled) {
        cancelled_cnt.fetch_add(1u, std::memory_order_relaxed);
    } else {
        std::abort();
    }
    co_return;
}

static EagerCoro coro_committer_ready_waiter(coro::CoroCqDispatcher& disp,
                                             coro::CommitterReadyWaitState& wait_state,
                                             std::atomic<bool>& woke_flag,
                                             std::atomic<bool>& was_done_flag) {
    auto res = co_await coro::wait_committer_ready(disp, wait_state);
    CHECK(res.has_value());
    was_done_flag.store(res->is_done, std::memory_order_relaxed);
    woke_flag.store(true, std::memory_order_release);
    co_return;
}

static void test_coro_sharded_external_and_persistent() {
    auto eng_r = Engine::create({.compute_threads = 2});
    CHECK(eng_r.has_value());
    Engine eng = std::move(*eng_r);

    auto cq_r = CompletionQueue::create();
    CHECK(cq_r.has_value());
    CompletionQueue ext_cq = std::move(*cq_r);

    std::atomic<uint32_t> host_ev_seen{0u};
    coro::CoroCqDispatcher disp;
    CHECK(disp.bind_external(
                  ext_cq.ref(),
                  nullptr,
                  nullptr,
                  [](void* ctx, const slc_cq_event_t* ev) noexcept {
                      if (ev != nullptr && ev->kind == SLC_CQ_EVENT_USER_NODE &&
                          ev->user_tag == 0xC0DEu) {
                          static_cast<std::atomic<uint32_t>*>(ctx)->fetch_add(
                              1u, std::memory_order_release);
                      }
                  },
                  &host_ev_seen)
              .has_value());

    // Part A: 256 concurrent coroutines on CoroCqDispatcher + concurrent cancel + bogus host pointers
    constexpr std::size_t kN = 256u;
    auto gate_r = ByteGate::create_ex(
        eng, {.total_bytes = static_cast<int64_t>(kN),
              .prealloc_lease_slots = static_cast<uint32_t>(kN + 16u)});
    CHECK(gate_r.has_value());
    ByteGate gate = std::move(*gate_r);

    std::atomic<uint32_t> acquired_cnt{0u};
    std::atomic<uint32_t> cancelled_cnt{0u};
    coro::CancelSource cancel_src;
    std::vector<EagerCoro> tasks;
    tasks.reserve(kN);

    std::vector<CqNode> host_nodes(32u);
    {
        auto hold = gate.try_acquire(LaneClass::fast, static_cast<int64_t>(kN));
        CHECK(hold.has_value());

        for (std::size_t i = 0u; i < kN; ++i) {
            coro::CancelToken tok = ((i & 1u) == 0u) ? cancel_src.token() : coro::CancelToken{};
            tasks.push_back(coro_gate_waiter(gate, disp, tok, acquired_cnt, cancelled_cnt));
        }

        // Interleave bogus unmapped host pointers onto the shared external CQ
        const slc_cq_t raw_cq = disp.cq_ref().native_handle();
        for (std::size_t h = 0u; h < host_nodes.size(); ++h) {
            void* bogus_ptr = reinterpret_cast<void*>(
                test_base_addr(0xbadc0ffe0000ULL, 0xbadc0000u) +
                static_cast<std::uintptr_t>(h * 64u));
            CHECK(slc_cq_post(raw_cq, host_nodes[h].raw(), bogus_ptr, 0xC0DEu, SLC_OK) == SLC_OK);
        }

        // Cancel even-indexed coroutines concurrently while releasing gate for odd-indexed ones
        std::thread canceller([&]() { cancel_src.request_cancel(); });
        while (host_ev_seen.load(std::memory_order_acquire) < host_nodes.size()) {
            (void)disp.drain_once(64u);
        }
        canceller.join();
    } // `hold` released here

    while (acquired_cnt.load(std::memory_order_relaxed) +
               cancelled_cnt.load(std::memory_order_relaxed) < kN) {
        (void)disp.drain_once(64u);
        std::this_thread::yield();
    }
    CHECK(acquired_cnt.load(std::memory_order_relaxed) +
              cancelled_cnt.load(std::memory_order_relaxed) == kN);
    CHECK(acquired_cnt.load(std::memory_order_relaxed) >= kN / 2u);
    CHECK(host_ev_seen.load(std::memory_order_acquire) == host_nodes.size());

    // Part B: Persistent CommitterReadyWaitState record + mismatched USER_NODE collision safety
    {
        coro::CommitterReadyWaitState wait_state;
        CommitterConfig ccfg{};
        ccfg.total_items = 0u;
        ccfg.max_reorder_window = 8u;
        ccfg.drain_mode = CommitterDrainMode::manual_pull;
        CHECK(wait_state.bind_config(ccfg, disp).has_value());

        // Post a host USER_NODE carrying the EXACT same ready_user_ctx pointer as the persistent record
        // with a different kind/tag -> must NOT dispatch persistent record and MUST forward to external_event_fn!
        CqNode spoof_node{};
        const uint32_t prev_host = host_ev_seen.load(std::memory_order_acquire);
        CHECK(slc_cq_post(disp.cq_ref().native_handle(),
                          spoof_node.raw(),
                          ccfg.ready_user_ctx,
                          0xC0DEu,
                          SLC_OK) == SLC_OK);
        while (host_ev_seen.load(std::memory_order_acquire) < prev_host + 1u) {
            (void)disp.drain_once(64u);
        }

        // Now verify the persistent record is STILL registered and dispatches real READY events.
        struct SimpleSink {
            uint64_t count = 0u;
            CommitPullResult operator()(uint64_t, uint64_t&) noexcept {
                count += 1u;
                return CommitPullResult::ok();
            }
        } sink{};
        auto comm_r = TypedStreamingCommitter<uint64_t>::create(eng, ccfg, sink);
        CHECK(comm_r.has_value());
        auto comm = std::move(*comm_r);
        CHECK(wait_state.register_done(comm.native_handle(), disp).has_value());

        // Arm a coroutine on wait_committer_ready BEFORE submitting items (and BEFORE finish())
        // so it can only wake via a genuine SLC_CQ_EVENT_COMMITTER_READY persistent dispatch hit.
        std::atomic<bool> ready_woke{false};
        std::atomic<bool> ready_was_done{true};
        {
            auto ready_task = coro_committer_ready_waiter(disp, wait_state, ready_woke, ready_was_done);

            for (uint64_t i = 0u; i < 4u; ++i) {
                auto p = std::make_unique<uint64_t>(i);
                CHECK(comm.try_submit(i, p).has_value());
            }

            // Drain CQ ONLY (do NOT call comm.drain_ready yet) until the persistent READY event wakes the waiter.
            for (int spin = 0; spin < 2000 && !ready_woke.load(std::memory_order_acquire); ++spin) {
                (void)disp.drain_once(64u);
                std::this_thread::yield();
            }
            CHECK(ready_woke.load(std::memory_order_acquire));
            CHECK(!ready_was_done.load(std::memory_order_acquire));
        } // ready_task destroyed cleanly (active_awaiters_ == 0)

        CHECK(comm.finish(4u).has_value());

        // Now pull all 4 committed items and drain DONE event.
        for (int spin = 0; spin < 2000 && (sink.count < 4u || !wait_state.is_done()); ++spin) {
            (void)disp.drain_once(64u);
            (void)comm.drain_ready(4u);
            std::this_thread::yield();
        }
        CHECK(sink.count == 4u);
        CHECK(wait_state.is_done());

        CHECK(comm.close().has_value());
        CHECK(wait_state.begin_retire().has_value());
        while (!wait_state.is_retired()) {
            (void)disp.drain_once(64u);
            std::this_thread::yield();
        }
    }

    CHECK(disp.shutdown().has_value());
    CHECK(ext_cq.close().has_value());
    CHECK(ext_cq.destroy().has_value());
    std::printf("[PASS] CoroCqDispatcher sharded concurrent + external CQ + persistent record\n");
}

} // namespace

int main() {
    test_hash_distribution();
    test_exec_doubly_linked_unlink();
    test_exec_concurrent_external_cq();
    test_coro_sharded_external_and_persistent();
    std::printf("ALL SHARDED CQ DISPATCHER TESTS PASSED\n");
    return 0;
}
