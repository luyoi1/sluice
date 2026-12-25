#include <sluice/micro/micro_pool.hpp>

#include <atomic>
#include <chrono>
#include <cstdint>
#include <cstdio>
#include <cstdlib>
#include <memory>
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

using namespace sluice::micro;

namespace {

struct TaskArg {
    std::atomic<uint64_t>* done = nullptr;
    MicroPoolRef pool{};
    uint32_t spawn_children = 0u;
    std::atomic<bool>* saw_self_destroy = nullptr;
    std::atomic<bool>* saw_drain_deadlock = nullptr;
};

void work_fn(void* raw) noexcept {
    auto* a = static_cast<TaskArg*>(raw);
    a->done->fetch_add(1u, std::memory_order_release);
}

void self_guard_fn(void* raw) noexcept {
    auto* a = static_cast<TaskArg*>(raw);
    REQ(a->pool.is_current_worker());
    REQ(a->pool.current_worker_index() != ~uint32_t{0u});
    a->done->fetch_add(1u, std::memory_order_release);
}

struct ForkNodeCtx {
    MicroPoolRef pool{};
    MicroLatch* latch = nullptr;
    uint32_t depth = 0u;
    std::atomic<uint64_t>* count = nullptr;
};

void recursive_lifo_fn(void* raw) noexcept {
    auto* c = static_cast<ForkNodeCtx*>(raw);
    c->count->fetch_add(1u, std::memory_order_relaxed);
    if (c->depth > 0u) {
        --c->depth;
        const auto st = c->pool.post_local(MicroTask{&recursive_lifo_fn, c});
        REQ(st.has_value());
    } else {
        c->latch->count_down();
    }
}

void test_bursty_park_wake(uint32_t workers) {
    MicroPoolConfig cfg{};
    cfg.worker_count = workers;
    cfg.deque_capacity = 256u;
    cfg.inbox_capacity = 256u;
    cfg.spin_iters = 4u; // force frequent OS futex parks!
    cfg.yield_iters = 1u;

    auto res = MicroPool::create(cfg);
    REQ(res.has_value());
    MicroPool pool = std::move(*res);

    std::atomic<uint64_t> done{0u};
    TaskArg arg{&done, pool.ref(), 0u, nullptr, nullptr};

    // Bursty waves with brief sleep between waves so workers actually park and wake.
    constexpr uint32_t kWaves = 200u;
    constexpr uint32_t kPerWave = 16u;
    uint64_t expected = 0u;
    for (uint32_t w = 0u; w < kWaves; ++w) {
        for (uint32_t i = 0u; i < kPerWave; ++i) {
            while (!pool.try_post(MicroTask{&work_fn, &arg}).has_value()) {
                std::this_thread::yield();
            }
            ++expected;
        }
        REQ(pool.drain().has_value());
        REQ(done.load(std::memory_order_acquire) == expected);
        if ((w & 7u) == 0u) {
            std::this_thread::sleep_for(std::chrono::microseconds(100));
        }
    }

    // Multi-producer burst + drain test
    std::vector<std::thread> prods;
    constexpr uint32_t kProdCount = 4u;
    constexpr uint32_t kPerProd = 2500u;
    for (uint32_t p = 0u; p < kProdCount; ++p) {
        prods.emplace_back([&]() {
            std::unique_ptr<MicroTaskNode[]> nodes(new MicroTaskNode[kPerProd]);
            for (uint32_t i = 0u; i < kPerProd; ++i) {
                nodes[i].fn = &work_fn;
                nodes[i].ctx = &arg;
                REQ(pool.post_node(nodes[i]).has_value());
            }
            // Wait until all nodes retired before vector goes out of scope
            for (uint32_t i = 0u; i < kPerProd; ++i) {
                while (nodes[i].state.load(std::memory_order_acquire) != MicroTaskNode::kIdle) {
                    std::this_thread::yield();
                }
            }
        });
    }
    for (auto& th : prods) {
        th.join();
    }
    expected += static_cast<uint64_t>(kProdCount) * kPerProd;
    REQ(pool.drain().has_value());
    REQ(done.load(std::memory_order_acquire) == expected);

    // Worker-identity check
    REQ(pool.try_post(MicroTask{&self_guard_fn, &arg}).has_value());
    expected += 1u;
    REQ(pool.drain().has_value());
    REQ(done.load(std::memory_order_acquire) == expected);

    // LIFO starvation cap & wait_helping
    constexpr uint32_t kTrees = 16u;
    MicroLatch latch(kTrees);
    std::atomic<uint64_t> tree_steps{0u};
    std::vector<ForkNodeCtx> ctxs(kTrees);
    for (uint32_t i = 0u; i < kTrees; ++i) {
        ctxs[i] = ForkNodeCtx{pool.ref(), &latch, 32u, &tree_steps};
        REQ(pool.try_post(MicroTask{&recursive_lifo_fn, &ctxs[i]}).has_value());
    }
    REQ(pool.wait_helping(latch).has_value());
    REQ(tree_steps.load(std::memory_order_relaxed) == kTrees * 33u);

    // request_close rejects subsequent external posts
    REQ(pool.request_close().has_value());
    auto after_close = pool.try_post(MicroTask{&work_fn, &arg});
    REQ(!after_close.has_value() && after_close.error() == sluice::cxx::Error::engine_closing);

    auto st = pool.stats();
    REQ(st.has_value());
    REQ(st->closing);
    REQ(st->tasks_executed >= expected);

    REQ(pool.close().has_value());
}

void test_self_destroy_and_drain_guard() {
    struct SelfCtx {
        MicroPool* pool = nullptr;
        std::atomic<int> close_err{0};
        std::atomic<int> drain_err{0};
    };
    MicroPoolConfig cfg{};
    cfg.worker_count = 2u;
    auto res = MicroPool::create(cfg);
    REQ(res.has_value());
    MicroPool pool = std::move(*res);

    SelfCtx sc{&pool, 0, 0};
    auto fn = [](void* raw) noexcept {
        auto* s = static_cast<SelfCtx*>(raw);
        auto cst = s->pool->close();
        REQ(!cst.has_value());
        s->close_err.store(static_cast<int>(cst.error()), std::memory_order_release);
        auto dst = s->pool->drain();
        REQ(!dst.has_value());
        s->drain_err.store(static_cast<int>(dst.error()), std::memory_order_release);
    };
    REQ(pool.try_post(MicroTask{fn, &sc}).has_value());
    REQ(pool.drain().has_value());
    REQ(sc.close_err.load(std::memory_order_acquire) == static_cast<int>(sluice::cxx::Error::self_destroy));
    REQ(sc.drain_err.load(std::memory_order_acquire) == static_cast<int>(sluice::cxx::Error::would_deadlock));
    REQ(pool.close().has_value());
}

void test_drain_waits_for_running_and_external_helping() {
    MicroPoolConfig cfg{};
    cfg.worker_count = 2u;
    cfg.deque_capacity = 64u;
    cfg.inbox_capacity = 64u;
    auto res = MicroPool::create(cfg);
    REQ(res.has_value());
    MicroPool pool = std::move(*res);

    // 1. Worker running a slow task: drain() MUST not return until task finishes.
    struct SlowCtx {
        std::atomic<bool> started{false};
        std::atomic<bool> finished{false};
    } sctx{};

    auto slow_fn = [](void* raw) noexcept {
        auto* s = static_cast<SlowCtx*>(raw);
        s->started.store(true, std::memory_order_release);
        std::this_thread::sleep_for(std::chrono::milliseconds(15));
        s->finished.store(true, std::memory_order_release);
    };
    REQ(pool.try_post(MicroTask{slow_fn, &sctx}).has_value());
    while (!sctx.started.load(std::memory_order_acquire)) {
        std::this_thread::yield();
    }
    REQ(pool.drain().has_value());
    REQ(sctx.finished.load(std::memory_order_acquire));

    // 2. External wait_helping steals a task from a worker's deque and runs it slowly:
    //    drain() MUST wait until the external-helping task finishes too!
    struct HelpCtx {
        MicroPoolRef pool{};
        MicroLatch latch{1u};
        std::atomic<bool> child_started{false};
        std::atomic<bool> child_finished{false};
        std::atomic<bool> worker_released{false};
    } hctx{};
    hctx.pool = pool.ref();

    auto child_fn = [](void* raw) noexcept {
        auto* h = static_cast<HelpCtx*>(raw);
        h->child_started.store(true, std::memory_order_release);
        std::this_thread::sleep_for(std::chrono::milliseconds(15));
        h->child_finished.store(true, std::memory_order_release);
        h->latch.count_down();
    };
    auto parent_fn = [](void* raw) noexcept {
        auto* h = static_cast<HelpCtx*>(raw);
        // Push two tasks via post_local so the first spills into stealable deque.
        REQ(h->pool.post_local(MicroTask{
            [](void* r) noexcept {
                auto* hc = static_cast<HelpCtx*>(r);
                hc->child_started.store(true, std::memory_order_release);
                std::this_thread::sleep_for(std::chrono::milliseconds(15));
                hc->child_finished.store(true, std::memory_order_release);
                hc->latch.count_down();
            },
            h}).has_value());
        REQ(h->pool.post_local(MicroTask{[](void*) noexcept {}, nullptr}).has_value());
        h->worker_released.store(true, std::memory_order_release);
    };
    (void)child_fn;
    REQ(pool.try_post(MicroTask{parent_fn, &hctx}).has_value());

    std::thread helper([&pool, &hctx]() {
        REQ(pool.wait_helping(hctx.latch).has_value());
    });
    while (!hctx.child_started.load(std::memory_order_acquire)) {
        std::this_thread::yield();
    }
    REQ(pool.drain().has_value());
    REQ(hctx.child_finished.load(std::memory_order_acquire));
    helper.join();

    REQ(pool.close().has_value());
}

void test_close_vs_concurrent_api_and_helping() {
    for (int iter = 0; iter < 32; ++iter) {
        MicroPoolConfig cfg{};
        cfg.worker_count = 2u;
        cfg.deque_capacity = 64u;
        cfg.inbox_capacity = 64u;
        auto res = MicroPool::create(cfg);
        REQ(res.has_value());
        MicroPool pool = std::move(*res);
        MicroPoolRef ref = pool.ref();

        std::atomic<bool> start{false};
        std::atomic<uint64_t> ran{0u};
        MicroLatch latch(1u);

        struct PostCtx {
            std::atomic<uint64_t>* ran;
            MicroLatch* latch;
        } pctx{&ran, &latch};

        auto latch_task = [](void* raw) noexcept {
            auto* p = static_cast<PostCtx*>(raw);
            std::this_thread::sleep_for(std::chrono::microseconds(50));
            p->ran->fetch_add(1u, std::memory_order_relaxed);
            p->latch->count_down();
        };
        REQ(ref.try_post(MicroTask{latch_task, &pctx}).has_value());

        std::atomic<uint32_t> callers_done{0u};
        std::thread poster([ref, &start, &ran, &callers_done]() {
            while (!start.load(std::memory_order_acquire)) {
                std::this_thread::yield();
            }
            for (int i = 0; i < 64; ++i) {
                auto st = ref.try_post(MicroTask{
                    [](void* raw) noexcept {
                        static_cast<std::atomic<uint64_t>*>(raw)->fetch_add(
                            1u, std::memory_order_relaxed);
                    },
                    &ran});
                if (!st && st.error() == sluice::cxx::Error::engine_closing) {
                    break;
                }
            }
            callers_done.fetch_add(1u, std::memory_order_release);
        });

        std::thread helper([ref, &start, &latch, &callers_done]() {
            while (!start.load(std::memory_order_acquire)) {
                std::this_thread::yield();
            }
            auto st = ref.wait_helping(latch);
            REQ(st.has_value() || st.error() == sluice::cxx::Error::engine_closing);
            callers_done.fetch_add(1u, std::memory_order_release);
        });

        std::thread observer([ref, &start, &callers_done]() {
            while (!start.load(std::memory_order_acquire)) {
                std::this_thread::yield();
            }
            for (int i = 0; i < 16; ++i) {
                auto st = ref.stats();
                if (!st && st.error() == sluice::cxx::Error::engine_closing) {
                    break;
                }
            }
            callers_done.fetch_add(1u, std::memory_order_release);
        });

        start.store(true, std::memory_order_release);
        // Wait for concurrent callers to finish before close() frees impl_?
        // No: test that close() safely rejects/drains in-flight API calls;
        // callers must not start NEW calls after close() returns, so we call
        // request_close() first, join callers, then close(), AND also test
        // direct concurrent close() where callers only issue 1 in-flight call.
        REQ(pool.request_close().has_value());
        poster.join();
        helper.join();
        observer.join();
        REQ(callers_done.load(std::memory_order_acquire) == 3u);
        REQ(pool.close().has_value());
        REQ(ran.load(std::memory_order_acquire) >= 1u);
    }

    // Direct close() racing with an already-entered external wait_helping() call
    // whose latch is completed by a slow in-flight task.
    {
        MicroPoolConfig cfg{};
        cfg.worker_count = 2u;
        auto res = MicroPool::create(cfg);
        REQ(res.has_value());
        MicroPool pool = std::move(*res);
        MicroPoolRef ref = pool.ref();

        MicroLatch latch(1u);
        std::atomic<bool> helper_entered{false};
        struct SlowLatchCtx {
            MicroLatch* latch;
            std::atomic<bool>* helper_entered;
        } slctx{&latch, &helper_entered};
        auto slow_latch_fn = [](void* raw) noexcept {
            auto* c = static_cast<SlowLatchCtx*>(raw);
            while (!c->helper_entered->load(std::memory_order_acquire)) {
                std::this_thread::yield();
            }
            std::this_thread::sleep_for(std::chrono::milliseconds(10));
            c->latch->count_down();
        };
        REQ(ref.try_post(MicroTask{slow_latch_fn, &slctx}).has_value());

        std::thread helper([ref, &latch, &helper_entered]() {
            helper_entered.store(true, std::memory_order_release);
            REQ(ref.wait_helping(latch).has_value());
        });
        while (!helper_entered.load(std::memory_order_acquire)) {
            std::this_thread::yield();
        }
        std::this_thread::sleep_for(std::chrono::milliseconds(2));
        // close() MUST wait for both the slow task and helper's wait_helping() to exit!
        REQ(pool.close().has_value());
        helper.join();
    }
}

void test_micro_latch_stack_dtor_race() {
    MicroPoolConfig cfg{};
    cfg.worker_count = 2u;
    cfg.deque_capacity = 64u;
    cfg.inbox_capacity = 64u;
    auto res = MicroPool::create(cfg);
    REQ(res.has_value());
    MicroPool pool = std::move(*res);

    for (int i = 0; i < 2000; ++i) {
        MicroLatch stack_latch(1u);
        auto fn = [](void* raw) noexcept {
            static_cast<MicroLatch*>(raw)->count_down();
        };
        REQ(pool.try_post(MicroTask{fn, &stack_latch}).has_value());
        if ((i & 1) == 0) {
            stack_latch.wait();
        } else {
            REQ(pool.wait_helping(stack_latch).has_value());
        }
        // stack_latch is immediately destroyed here on every iteration!
    }
    REQ(pool.close().has_value());
}

void test_wait_helping_single_worker_inbox() {
    // 1-worker pool: Worker 0 blocks in wait_helping(latch) while an external thread
    // posts the completing task to Worker 0's inbox after a delay. Must NOT hang!
    MicroPoolConfig cfg{};
    cfg.worker_count = 1u;
    cfg.deque_capacity = 64u;
    cfg.inbox_capacity = 64u;
    auto res = MicroPool::create(cfg);
    REQ(res.has_value());
    MicroPool pool = std::move(*res);

    struct SingleWorkerCtx {
        MicroPoolRef pool{};
        MicroLatch inner_latch{1u};
        MicroLatch outer_latch{1u};
        std::atomic<bool> worker_entered{false};
    } ctx{};
    ctx.pool = pool.ref();

    auto waiter_task = [](void* raw) noexcept {
        auto* c = static_cast<SingleWorkerCtx*>(raw);
        c->worker_entered.store(true, std::memory_order_release);
        REQ(c->pool.wait_helping(c->inner_latch).has_value());
        c->outer_latch.count_down();
    };
    REQ(pool.try_post(MicroTask{waiter_task, &ctx}).has_value());

    while (!ctx.worker_entered.load(std::memory_order_acquire)) {
        std::this_thread::yield();
    }
    // Let worker 0 spin past its 16 iterations and enter parked wait_helping().
    std::this_thread::sleep_for(std::chrono::milliseconds(5));

    // Post the dependency task to worker 0's single-consumer inbox.
    auto dep_task = [](void* raw) noexcept {
        static_cast<MicroLatch*>(raw)->count_down();
    };
    REQ(pool.try_post(MicroTask{dep_task, &ctx.inner_latch}).has_value());

    ctx.outer_latch.wait();
    REQ(pool.close().has_value());
}

void test_try_post_batch_null_fn_rejected() {
    MicroPoolConfig cfg{};
    cfg.worker_count = 2u;
    auto res = MicroPool::create(cfg);
    REQ(res.has_value());
    MicroPool pool = std::move(*res);

    std::atomic<uint64_t> ran{0u};
    auto ok_fn = [](void* raw) noexcept {
        static_cast<std::atomic<uint64_t>*>(raw)->fetch_add(1u, std::memory_order_relaxed);
    };
    MicroTask bad_batch[3] = {
        MicroTask{ok_fn, &ran},
        MicroTask{nullptr, nullptr},
        MicroTask{ok_fn, &ran},
    };
    auto r = pool.try_post_batch(sluice::cxx::Span<const MicroTask>(bad_batch, 3u));
    REQ(!r.has_value() && r.error() == sluice::cxx::Error::invalid_arg);
    REQ(pool.drain().has_value());
    REQ(ran.load(std::memory_order_acquire) == 0u);
    REQ(pool.close().has_value());
}

void test_idle_first_avoids_busy_worker_inbox() {
    // 2-worker pool: block 1 worker on a slow/latch-held task while the other worker is parked.
    // Subsequent external try_post() and post_node() calls MUST route immediately to the parked
    // idle worker via parked_mask (Idle-First) and complete while the slow worker is still blocked.
    MicroPoolConfig cfg{};
    cfg.worker_count = 2u;
    cfg.deque_capacity = 64u;
    cfg.inbox_capacity = 64u;
    cfg.spin_iters = 4u;
    cfg.yield_iters = 1u;

    auto res = MicroPool::create(cfg);
    REQ(res.has_value());
    MicroPool pool = std::move(*res);

    struct BlockerCtx {
        std::atomic<bool> entered{false};
        MicroLatch release{1u};
    } bctx{};

    auto blocker_fn = [](void* raw) noexcept {
        auto* b = static_cast<BlockerCtx*>(raw);
        b->entered.store(true, std::memory_order_release);
        b->release.wait();
    };

    REQ(pool.try_post(MicroTask{blocker_fn, &bctx}).has_value());
    while (!bctx.entered.load(std::memory_order_acquire)) {
        std::this_thread::yield();
    }

    auto wait_for_parked = [&pool]() {
        const auto deadline = std::chrono::steady_clock::now() + std::chrono::seconds(2);
        while (std::chrono::steady_clock::now() < deadline) {
            auto st = pool.stats();
            REQ(st.has_value());
            if (st->parked_workers >= 1u) {
                return true;
            }
            std::this_thread::sleep_for(std::chrono::microseconds(100));
        }
        return false;
    };

    auto wait_for_count = [](const std::atomic<uint32_t>& counter, uint32_t target) {
        const auto deadline = std::chrono::steady_clock::now() + std::chrono::seconds(2);
        while (std::chrono::steady_clock::now() < deadline) {
            if (counter.load(std::memory_order_acquire) >= target) {
                return true;
            }
            std::this_thread::yield();
        }
        return false;
    };

    std::atomic<uint32_t> fast_done{0u};
    auto fast_fn = [](void* raw) noexcept {
        static_cast<std::atomic<uint32_t>*>(raw)->fetch_add(1u, std::memory_order_release);
    };

    // (1) Verify try_post() routes to the idle parked worker across 16 sequential waves.
    // Without Idle-First, RR would alternate into the blocked worker's private inbox and stall.
    for (uint32_t i = 0u; i < 16u; ++i) {
        REQ(wait_for_parked());
        REQ(pool.try_post(MicroTask{fast_fn, &fast_done}).has_value());
        if (!wait_for_count(fast_done, i + 1u)) {
            bctx.release.count_down();
            std::fprintf(stderr, "FAIL %s:%d: try_post stalled behind busy worker inbox\n",
                         __FILE__, __LINE__);
            std::abort();
        }
    }

    // (2) Verify post_node() also routes to the idle parked worker across 16 sequential waves.
    std::unique_ptr<MicroTaskNode[]> nodes(new MicroTaskNode[16u]);
    for (uint32_t i = 0u; i < 16u; ++i) {
        REQ(wait_for_parked());
        nodes[i].fn = fast_fn;
        nodes[i].ctx = &fast_done;
        REQ(pool.post_node(nodes[i]).has_value());
        if (!wait_for_count(fast_done, 16u + i + 1u)) {
            bctx.release.count_down();
            std::fprintf(stderr, "FAIL %s:%d: post_node stalled behind busy worker inbox\n",
                         __FILE__, __LINE__);
            std::abort();
        }
    }

    // Release the slow blocker and cleanly drain/close.
    bctx.release.count_down();
    REQ(pool.drain().has_value());
    REQ(fast_done.load(std::memory_order_acquire) == 32u);
    REQ(pool.close().has_value());
}

} // namespace

int main() {
    const uint32_t counts[] = {1u, 2u, 4u, 8u};
    for (uint32_t t : counts) {
        test_bursty_park_wake(t);
    }
    test_self_destroy_and_drain_guard();
    test_drain_waits_for_running_and_external_helping();
    test_close_vs_concurrent_api_and_helping();
    test_micro_latch_stack_dtor_race();
    test_wait_helping_single_worker_inbox();
    test_try_post_batch_null_fn_rejected();
    test_idle_first_avoids_busy_worker_inbox();
    std::printf("PASS: test_micro_park_stress\n");
    return 0;
}
