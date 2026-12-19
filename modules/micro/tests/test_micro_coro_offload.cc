#include <sluice/cxx/coro.hpp>
#include <sluice/micro/coro_offload.hpp>
#include <sluice/micro/micro_pool.hpp>

#include <atomic>
#include <cstddef>
#include <cstdint>
#include <cstdio>
#include <cstdlib>
#include <memory>

namespace {

using namespace sluice;
using namespace sluice::cxx;
using namespace sluice::cxx::coro;
using namespace sluice::micro;

// >= 64 KiB frame size for generous -O0 UBSan headroom.
using TestPool = CoroFramePool<65536u, 8u>;
TestPool g_pool;

struct NoopWork {
    std::atomic<uint64_t>* acc = nullptr;
    void operator()(std::size_t idx, CancelToken cancel) const noexcept {
        if (!cancel.is_cancelled() && acc != nullptr) {
            acc->fetch_add(static_cast<uint64_t>(idx + 1u), std::memory_order_relaxed);
        }
    }
};

static_assert(alignof(MicroBatchOffloadAwaiter<8u, NoopWork>) <= kMaxFrameAlignment,
              "MicroBatchOffloadAwaiter alignment must fit kMaxFrameAlignment (64B)");

void fail(const char* msg) noexcept {
    std::fprintf(stderr, "FAIL: %s\n", msg);
    std::abort();
}

void check(bool cond, const char* msg) noexcept {
    if (!cond) {
        fail(msg);
    }
}

StatusTask run_fanout_task(std::allocator_arg_t,
                           TestPool&,
                           MicroPoolRef mpool,
                           CoroCqDispatcher& disp,
                           std::atomic<uint64_t>* acc) {
    // 1. Zero-count short-circuit
    Status st0 = co_await offload_batch_to_micro<4u>(
        mpool, disp, 0u, NoopWork{acc});
    check(st0.has_value(), "count=0 offload must return ok");

    // 2. Single-node offload (post_node path)
    Status st1 = co_await offload_batch_to_micro<4u>(
        mpool, disp, 1u, NoopWork{acc});
    check(st1.has_value(), "count=1 offload must return ok");

    // 3. Batch fanout offload (post_batch_nodes path)
    Status st4 = co_await offload_batch_to_micro<4u>(
        mpool, disp, 4u, NoopWork{acc});
    check(st4.has_value(), "count=4 offload must return ok");

    // 4. Invalid count > MaxFanout returns invalid_arg
    Status st_bad = co_await offload_batch_to_micro<4u>(
        mpool, disp, 5u, NoopWork{acc});
    check(!st_bad && st_bad.error() == Error::invalid_arg,
          "count > MaxFanout must return invalid_arg");

    // 5. Pre-cancelled token skips submission cleanly
    CancelSource csrc;
    csrc.request_cancel(Error::cancelled);
    Status st_can = co_await offload_batch_to_micro<4u>(
        mpool, disp, 4u, NoopWork{acc}, csrc.token());
    check(!st_can && st_can.error() == Error::cancelled,
          "pre-cancelled offload must return cancelled");

    co_return Status::ok();
}

StatusTask run_closing_disp_task(std::allocator_arg_t,
                                 TestPool&,
                                 MicroPoolRef mpool,
                                 CoroCqDispatcher& disp,
                                 std::atomic<uint64_t>* acc) {
    Status st = co_await offload_batch_to_micro<4u>(
        mpool, disp, 2u, NoopWork{acc});
    check(!st && st.error() == Error::engine_closing,
          "closed dispatcher must reject offload with engine_closing");
    co_return Status::ok();
}

} // namespace

int main() {
    MicroPoolConfig cfg{};
    cfg.worker_count = 4u;
    cfg.deque_capacity = 64u;
    cfg.inbox_capacity = 64u;
    auto pool_res = MicroPool::create(cfg);
    check(pool_res.has_value(), "MicroPool::create");
    MicroPool mpool = std::move(*pool_res);

    CoroCqDispatcher disp;
    check(disp.init().has_value(), "CoroCqDispatcher::init");

    std::atomic<uint64_t> acc{0u};
    Status st = sync_wait(
        run_fanout_task(std::allocator_arg, g_pool, mpool.ref(), disp, &acc), disp);
    check(st.has_value(), "run_fanout_task status");
    // count=1 adds 1; count=4 adds (1+2+3+4)=10; total=11.
    check(acc.load(std::memory_order_acquire) == 11u, "expected accumulated sum == 11");

    // Drain pool first so workers finish post-callback owner_inc(stat_tasks_executed)
    // before reading relaxed stats().
    check(mpool.drain().has_value(), "MicroPool::drain");
    auto ms = mpool.stats();
    check(ms.has_value(), "MicroPool::stats");
    check(ms->tasks_pushed >= 5u, "tasks_pushed must count post_node + post_batch_nodes");
    check(ms->batch_posts >= 1u, "batch_posts must count post_batch_nodes");
    check(ms->tasks_executed >= 5u, "tasks_executed must be >= 5");

    // Verify shutdown rejects new offloads cleanly.
    check(disp.shutdown().has_value(), "CoroCqDispatcher::shutdown");
    CoroCqDispatcher disp2;
    check(disp2.init().has_value(), "CoroCqDispatcher::init #2");
    disp2.begin_shutdown();
    std::atomic<uint64_t> acc2{0u};
    Status st_closed = sync_wait(
        run_closing_disp_task(std::allocator_arg, g_pool, mpool.ref(), disp2, &acc2), disp2);
    check(st_closed.has_value(), "run_closing_disp_task status");
    check(acc2.load(std::memory_order_acquire) == 0u, "closed dispatcher must not run tasks");
    check(disp2.shutdown().has_value(), "CoroCqDispatcher::shutdown #2");

    check(mpool.close().has_value(), "MicroPool::close");
    std::printf("PASS: test_micro_coro_offload (sum=%llu, pushed=%llu, batch_posts=%llu)\n",
                static_cast<unsigned long long>(acc.load()),
                static_cast<unsigned long long>(ms->tasks_pushed),
                static_cast<unsigned long long>(ms->batch_posts));
    return 0;
}
