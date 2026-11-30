#include <sluice/asio.hpp>

#include <asio/as_tuple.hpp>
#include <asio/awaitable.hpp>
#include <asio/co_spawn.hpp>
#include <asio/use_awaitable.hpp>
#include <asio/use_future.hpp>

#include <cstdio>
#include <cstdlib>

#define CONS_CHECK(cond)                                                         \
    do {                                                                         \
        if (!(cond)) {                                                           \
            std::fprintf(stderr, "CHECK FAILED at %s:%d: %s\n", __FILE__,        \
                         __LINE__, #cond);                                       \
            std::abort();                                                        \
        }                                                                        \
    } while (0)

namespace {

asio::awaitable<void> run_consumer_coro(sluice::ByteGate& gate, sluice::ResourceLane& lane) {
    using asio::as_tuple;
    using asio::use_awaitable;

    auto [ec, lease] = co_await sluice::asio::async_acquire(
        gate, nullptr, 0u, SLC_LANE_FAST, 128, as_tuple(use_awaitable));
    CONS_CHECK(ec == SLC_OK);
    CONS_CHECK(static_cast<bool>(lease));

    auto [lec, lrc] = co_await sluice::asio::async_with_permit(
        lane, nullptr, 0u, SLC_LANE_FAST,
        [](uint32_t, void*) noexcept -> slc_err_t { return SLC_OK; },
        as_tuple(use_awaitable));
    CONS_CHECK(lec == SLC_OK && lrc == SLC_OK);
    lease.reset();
}

} // namespace

int main() {
    sluice::EngineOptions opts;
    opts.compute_threads(2);
    sluice::Engine eng;
    CONS_CHECK(sluice::Engine::create(opts, eng) == SLC_OK);

    sluice::ByteGate gate;
    CONS_CHECK(sluice::ByteGate::create(eng, 1024, 256, true, gate) == SLC_OK);

    sluice::ResourceLane lane;
    CONS_CHECK(sluice::ResourceLane::create(eng, 2, 1, nullptr, lane) == SLC_OK);

    auto ex = sluice::asio::make_executor(eng, SLC_PRIO_P1_COMPUTE, SLC_LANE_FAST);
    auto fut = asio::co_spawn(ex, run_consumer_coro(gate, lane), asio::use_future);
    fut.get();

    slc_gate_stats_t gs{};
    CONS_CHECK(gate.stats(gs) == SLC_OK);
    CONS_CHECK(gs.total_grants == 1u);
    CONS_CHECK(gs.used_bytes == 0);

    CONS_CHECK(lane.close() == SLC_OK);
    CONS_CHECK(gate.close() == SLC_OK);
    CONS_CHECK(eng.close(5000) == SLC_OK);

    std::printf("consumer_asio passed\n");
    return 0;
}
