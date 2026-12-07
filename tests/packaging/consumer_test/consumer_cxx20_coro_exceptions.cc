#include <sluice/cxx/coro_exceptions.hpp>

#include <cstdio>
#include <cstdlib>

using namespace sluice::cxx;
using namespace sluice::cxx::coro;

static ThrowingTask<int> throwing_smoke(Engine& eng, ByteGate& gate) {
    auto lease_res = co_await coro::acquire(gate, LaneClass::fast, 64, EngineScheduler(eng));
    Lease lease = co_await coro::throw_on_error(std::move(lease_res), "consumer_acquire");
    Status sched_st = co_await coro::schedule_on(eng);
    co_await coro::throw_on_error(std::move(sched_st), "consumer_schedule");
    Status shrink_st = lease.shrink(32);
    co_await coro::throw_on_error(std::move(shrink_st), "consumer_shrink");
    co_return 42;
}

int main() {
    auto eng = or_throw(Engine::create({.compute_threads = 2}));
    auto gate = or_throw(ByteGate::create_ex(eng, {.total_bytes = 512, .prealloc_lease_slots = 8}));
    const int v = coro::sync_wait(eng, throwing_smoke(eng, gate));
    if (v != 42) {
        std::fprintf(stderr, "consumer_cxx20_coro_exceptions unexpected value %d\n", v);
        std::abort();
    }
    std::printf("consumer_cxx20_coro_exceptions passed\n");
    return 0;
}
