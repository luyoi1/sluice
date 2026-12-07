#include <sluice/cxx/coro.hpp>

#include <cstdio>
#include <cstdlib>

using namespace sluice::cxx;
using namespace sluice::cxx::coro;

static StatusTask smoke_coro(std::allocator_arg_t,
                             CoroFramePool<2048, 8>&,
                             Engine& eng,
                             ByteGate& gate) {
    auto lease_res = co_await coro::acquire(gate, LaneClass::fast, 64, EngineScheduler(eng));
    Lease lease = co_await coro::unwrap(std::move(lease_res));
    Status sched_st = co_await coro::schedule_on(eng);
    co_await coro::unwrap(std::move(sched_st));
    Status shrink_st = lease.shrink(32);
    co_await coro::unwrap(std::move(shrink_st));
    co_return Status::ok();
}

int main() {
    auto eng_res = Engine::create({.compute_threads = 2});
    if (!eng_res) {
        std::fprintf(stderr, "Engine::create failed\n");
        std::abort();
    }
    Engine eng = std::move(*eng_res);

    auto gate_res = ByteGate::create_ex(eng, {.total_bytes = 512, .prealloc_lease_slots = 8});
    if (!gate_res) {
        std::fprintf(stderr, "ByteGate::create_ex failed\n");
        std::abort();
    }
    ByteGate gate = std::move(*gate_res);

    CoroFramePool<2048, 8> pool;
    const Status st = coro::sync_wait(eng, smoke_coro(std::allocator_arg, pool, eng, gate));
    if (!st || pool.in_use() != 0u) {
        std::fprintf(stderr, "consumer_cxx20_coro failed\n");
        std::abort();
    }
    std::printf("consumer_cxx20_coro passed\n");
    return 0;
}
