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

} // namespace

int main() {
    const uint32_t counts[] = {1u, 2u, 4u, 8u};
    for (uint32_t t : counts) {
        test_bursty_park_wake(t);
    }
    test_self_destroy_and_drain_guard();
    std::printf("PASS: test_micro_park_stress\n");
    return 0;
}
