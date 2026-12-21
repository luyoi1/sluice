#include <sluice/cxx/cq.hpp>
#include <sluice/cxx/engine.hpp>
#include <sluice/cxx/gate.hpp>
#include <sluice/cxx/group.hpp>
#include <sluice/micro.hpp>

#include <atomic>
#include <cstdint>
#include <cstdio>
#include <cstdlib>
#include <limits>
#include <utility>

#if defined(__unix__) || defined(__APPLE__)
#  include <sys/wait.h>
#  include <unistd.h>
#  define SLUICE_MICRO_TEST_HAS_FORK 1
#else
#  define SLUICE_MICRO_TEST_HAS_FORK 0
#endif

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

void test_cq_bridge_and_fanout() {
    auto cq_res = cxx::CompletionQueue::create();
    REQ(cq_res.has_value());
    cxx::CompletionQueue cq = std::move(*cq_res);

    MicroPoolConfig cfg{};
    cfg.worker_count = 2u;
    auto pool_res = MicroPool::create(cfg);
    REQ(pool_res.has_value());
    MicroPool pool = std::move(*pool_res);

    MicroCqBridge bridge(cq.ref());
    cxx::CqNode cq_node;
    struct PostCtx {
        MicroCqBridge bridge;
        cxx::CqNode* node;
        MicroLatch* latch;
    };
    MicroLatch latch(1u);
    PostCtx pctx{bridge, &cq_node, &latch};

    auto post_fn = [](void* raw) noexcept {
        auto* p = static_cast<PostCtx*>(raw);
        REQ(p->bridge.post(*p->node, raw, 0xCAFEBABEULL, cxx::Status::ok()).has_value());
        p->latch->count_down();
    };
    REQ(pool.try_post(MicroTask{post_fn, &pctx}).has_value());
    REQ(pool.wait_helping(latch).has_value());

    cxx::CqEvent evs[4]{};
    auto dr = cq.drain(cxx::Span<cxx::CqEvent>(evs, 4u));
    REQ(dr.size() == 1u);
    REQ(dr.events[0].user_tag() == 0xCAFEBABEULL);
    REQ(dr.events[0].ok());

    // MicroGroupFanout with TaskGroup
    cxx::EngineConfig ecfg{};
    ecfg.compute_threads = 2u;
    auto eng_res = cxx::Engine::create(ecfg);
    REQ(eng_res.has_value());
    auto grp_res = cxx::TaskGroup::create(*eng_res, cxx::LaneClass::fast);
    REQ(grp_res.has_value());

    MicroGroupFanout fanout(pool.ref(), grp_res->ref());
    MicroTaskNode nodes[4]{};
    MicroLatch glatch(4u);
    std::atomic<uint32_t> ran{0u};
    struct FanCtx {
        std::atomic<uint32_t>* ran;
        MicroLatch* latch;
    } fctx{&ran, &glatch};
    for (int i = 0; i < 4; ++i) {
        nodes[i].fn = [](void* raw) noexcept {
            auto* f = static_cast<FanCtx*>(raw);
            f->ran->fetch_add(1u, std::memory_order_relaxed);
            f->latch->count_down();
        };
        nodes[i].ctx = &fctx;
        nodes[i].next.store(i + 1 < 4 ? &nodes[i + 1] : nullptr, std::memory_order_relaxed);
    }
    REQ(fanout.submit_batch_nodes(&nodes[0], &nodes[3], 4u).has_value());
    REQ(fanout.wait_helping(glatch).has_value());
    REQ(ran.load(std::memory_order_relaxed) == 4u);

    REQ(fanout.report_error(1u, cxx::Error::internal).has_value());
    auto me = grp_res->min_error();
    REQ(me.has_value() && me->has_error());

    REQ(grp_res->seal().has_value());
    REQ(grp_res->wait_sync().has_value());
    REQ(grp_res->close().has_value());
    REQ(pool.close().has_value());
    REQ(cq.close().has_value());
    REQ(cq.destroy().has_value());
}

void test_latency_hist() {
    MicroLatencyHist h;
    h.record_ns(0u);
    h.record_ns(15u);
    h.record_ns(16u);
    h.record_ns(1000u);
    h.record_ns(1000000u);
    REQ(h.total_count() == 5u);
    REQ(h.bucket_count(0u) == 2u);
    REQ(h.percentile_upper_ns(0.0) == 16u);
    REQ(h.percentile_upper_ns(1.0) >= 1000000u);
    const double nan_val = std::numeric_limits<double>::quiet_NaN();
    REQ(h.percentile_upper_ns(nan_val) == 0u);
    REQ(h.percentile_upper_ns(-1.0) == 16u);
    REQ(h.percentile_upper_ns(2.0) >= 1000000u);

    MicroLatencyHist h2;
    h2.record_ns(50u);
    h.merge(h2);
    REQ(h.total_count() == 6u);
    h.reset();
    REQ(h.total_count() == 0u);
}

struct WakeTestState {
    MicroPool* pool = nullptr;
    ShardedByteCache* cache = nullptr;
    cxx::CqRef cq{};
    cxx::CqNode* cq_node = nullptr;
    std::atomic<int> pool_err{0};
    std::atomic<int> cache_err{0};
    std::atomic<int> bridge_err{0};
    std::atomic<int> fired{0};
};

void wake_fn_reentry_check(void* ctx) noexcept {
    auto* s = static_cast<WakeTestState*>(ctx);
    auto pe = s->pool->try_post(MicroTask{[](void*) noexcept {}, nullptr});
    s->pool_err.store(pe.has_value() ? 0 : static_cast<int>(pe.error()), std::memory_order_release);

    auto ce = s->cache->try_acquire(cxx::LaneClass::fast, 256);
    s->cache_err.store(ce.has_value() ? 0 : static_cast<int>(ce.error()), std::memory_order_release);

    MicroCqBridge br(s->cq);
    auto be = br.post(*s->cq_node, nullptr, 1u);
    s->bridge_err.store(be.has_value() ? 0 : static_cast<int>(be.error()), std::memory_order_release);

    s->fired.fetch_add(1, std::memory_order_release);
}

void test_wake_fn_would_deadlock() {
    MicroPoolConfig pcfg{};
    pcfg.worker_count = 1u;
    auto pool_res = MicroPool::create(pcfg);
    REQ(pool_res.has_value());
    MicroPool pool = std::move(*pool_res);

    cxx::EngineConfig ecfg{};
    ecfg.compute_threads = 1u;
    auto eng_res = cxx::Engine::create(ecfg);
    REQ(eng_res.has_value());
    auto gate_res = cxx::ByteGate::create(*eng_res, 1024 * 1024, 256 * 1024, false);
    REQ(gate_res.has_value());
    auto cache_res = ShardedByteCache::create(gate_res->ref());
    REQ(cache_res.has_value());
    ShardedByteCache cache = std::move(*cache_res);

    WakeTestState wstate{};
    cxx::CqNode node1, node2;
    wstate.pool = &pool;
    wstate.cache = &cache;
    wstate.cq_node = &node2;

    slc_cq_options_t cq_opts{};
    REQ(slc_cq_options_init(&cq_opts, sizeof(cq_opts)) == SLC_OK);
    cq_opts.wake_fn = &wake_fn_reentry_check;
    cq_opts.wake_ctx = &wstate;
    slc_cq_t raw_cq = nullptr;
    REQ(slc_cq_create(&cq_opts, &raw_cq) == SLC_OK);
    wstate.cq = cxx::CqRef::from_native(raw_cq);

    REQ(slc_cq_post(raw_cq, node1.raw(), nullptr, 42u, SLC_OK) == SLC_OK);
    REQ(wstate.fired.load(std::memory_order_acquire) >= 1);
    REQ(wstate.pool_err.load(std::memory_order_acquire) == static_cast<int>(cxx::Error::would_deadlock));
    REQ(wstate.cache_err.load(std::memory_order_acquire) == static_cast<int>(cxx::Error::would_deadlock));
    REQ(wstate.bridge_err.load(std::memory_order_acquire) == static_cast<int>(cxx::Error::would_deadlock));

    slc_cq_event_t ev{};
    uint32_t fl = 0u;
    (void)slc_cq_drain(raw_cq, &ev, 1u, &fl);
    REQ(slc_cq_close(raw_cq) == SLC_OK);
    REQ(slc_cq_destroy(raw_cq) == SLC_OK);
    REQ(cache.close().has_value());
    REQ(pool.close().has_value());
}

#if SLUICE_MICRO_TEST_HAS_FORK
void test_posix_fork_poisoned() {
    MicroPoolConfig pcfg{};
    pcfg.worker_count = 2u;
    auto pool_res = MicroPool::create(pcfg);
    REQ(pool_res.has_value());
    MicroPool pool = std::move(*pool_res);

    cxx::EngineConfig ecfg{};
    ecfg.compute_threads = 1u;
    auto eng_res = cxx::Engine::create(ecfg);
    REQ(eng_res.has_value());
    auto gate_res = cxx::ByteGate::create(*eng_res, 1024 * 1024, 256 * 1024, false);
    REQ(gate_res.has_value());
    auto cache_res = ShardedByteCache::create(gate_res->ref());
    REQ(cache_res.has_value());
    ShardedByteCache cache = std::move(*cache_res);

    const pid_t pid = ::fork();
    REQ(pid >= 0);
    if (pid == 0) {
        auto pe = pool.try_post(MicroTask{[](void*) noexcept {}, nullptr});
        if (pe.has_value() || pe.error() != cxx::Error::fork_poisoned) {
            ::_exit(11);
        }
        auto pd = pool.drain();
        if (pd.has_value() || pd.error() != cxx::Error::fork_poisoned) {
            ::_exit(12);
        }
        auto pc = pool.close();
        if (pc.has_value() || pc.error() != cxx::Error::fork_poisoned) {
            ::_exit(13);
        }
        auto ca = cache.try_acquire(cxx::LaneClass::fast, 256);
        if (ca.has_value() || ca.error() != cxx::Error::fork_poisoned) {
            ::_exit(14);
        }
        auto cc = cache.close();
        if (cc.has_value() || cc.error() != cxx::Error::fork_poisoned) {
            ::_exit(15);
        }
        ::_exit(0);
    }
    int status = 0;
    REQ(::waitpid(pid, &status, 0) == pid);
    REQ(WIFEXITED(status) && WEXITSTATUS(status) == 0);

    // Parent must remain completely healthy
    REQ(pool.drain().has_value());
    REQ(pool.close().has_value());
    REQ(cache.close().has_value());
}
#endif

} // namespace

int main() {
    test_cq_bridge_and_fanout();
    test_latency_hist();
    test_wake_fn_would_deadlock();
#if SLUICE_MICRO_TEST_HAS_FORK
    test_posix_fork_poisoned();
#endif
    std::printf("PASS: test_micro_bridge_safety\n");
    return 0;
}
