#include <sluice/asio.hpp>
#include <asio/detached.hpp>
#include <sluice/cxx.hpp>

#include <asio/io_context.hpp>
#if (defined(SLUICE_REQUIRE_CO_AWAIT) || (defined(__cplusplus) && __cplusplus >= 202002L)) && !defined(ASIO_HAS_CO_AWAIT)
#  error "C++20 Asio include-only probe requires ASIO_HAS_CO_AWAIT (P3-F7 / P2-R2-M05)"
#endif
#if defined(ASIO_HAS_CO_AWAIT)
#  include <asio/as_tuple.hpp>
#  include <asio/co_spawn.hpp>
#  include <asio/deferred.hpp>
#  include <asio/redirect_error.hpp>
#  include <asio/use_awaitable.hpp>
#endif

#include <atomic>
#include <cstdio>
#include <cstdlib>
#include <thread>

#define INC_CHECK(cond)                                                     \
    do {                                                                    \
        if (!(cond)) {                                                      \
            std::fprintf(stderr, "consumer_asio_inc FAILED at %d: %s\n",    \
                         __LINE__, #cond);                                  \
            std::abort();                                                   \
        }                                                                   \
    } while (0)

int main() {
    using namespace sluice::cxx;
    EngineConfig ecfg{};
    ecfg.compute_threads = 2u;
    auto eng_r = Engine::create(ecfg);
    INC_CHECK(eng_r.has_value());
    Engine eng = std::move(*eng_r);

    auto gate_r = ByteGate::create(eng, 1024, 256, true);
    INC_CHECK(gate_r.has_value());
    ByteGate gate = std::move(*gate_r);

    ::asio::io_context ioc;
    auto br_r = sluice::asio::make_cq_bridge(ioc);
    INC_CHECK(br_r.has_value());
    auto bridge = std::move(*br_r);

    bool cb_ok = false;
    sluice::asio::AcquireExOptions opts{};
    sluice::asio::async_acquire_ex(
        gate, bridge, LaneClass::fast, 128, opts,
        ::asio::bind_executor(ioc.get_executor(), [&](std::error_code ec, Lease l) {
            INC_CHECK(!ec && l.valid());
            INC_CHECK(l.reset().has_value());
            cb_ok = true;
        }));
    ioc.run();
    INC_CHECK(cb_ok);

#if defined(ASIO_HAS_CO_AWAIT)
    ioc.restart();
    bool coro_ok = false;
    ::asio::co_spawn(
        ioc,
        [&]() -> ::asio::awaitable<void> {
            // 1. Bare co_await use_awaitable
            Lease l1 = co_await sluice::asio::async_acquire_ex(
                gate, LaneClass::fast, 64, opts, ::asio::use_awaitable);
            INC_CHECK(l1.valid());
            INC_CHECK(l1.reset().has_value());

            // 2. as_tuple(use_awaitable)
            auto [ec2, l2] = co_await sluice::asio::async_acquire_ex(
                gate, LaneClass::fast, 64, opts, ::asio::as_tuple(::asio::use_awaitable));
            INC_CHECK(!ec2 && l2.valid());
            INC_CHECK(l2.reset().has_value());

            // 3. redirect_error(use_awaitable, ec)
            std::error_code ec3;
            Lease l3 = co_await sluice::asio::async_acquire_ex(
                gate, LaneClass::fast, 64, opts, ::asio::redirect_error(::asio::use_awaitable, ec3));
            INC_CHECK(!ec3 && l3.valid());
            INC_CHECK(l3.reset().has_value());

            // 4. asio::deferred
            Lease l4 = co_await sluice::asio::async_acquire_ex(
                gate, LaneClass::fast, 64, opts, ::asio::deferred);
            INC_CHECK(l4.valid());
            INC_CHECK(l4.reset().has_value());

            coro_ok = true;
        },
        ::asio::detached);
    ioc.run();
    INC_CHECK(coro_ok);
#endif

    ioc.restart();
    std::atomic<bool> shut_done{false};
    bridge.async_shutdown([&](std::error_code ec) {
        INC_CHECK(!ec);
        shut_done.store(true, std::memory_order_release);
    });
    ioc.run();
    INC_CHECK(shut_done.load(std::memory_order_acquire));

    INC_CHECK(gate.close().has_value());
    INC_CHECK(eng.request_close().has_value());
    INC_CHECK(eng.close().has_value());
    std::printf("consumer_asio_include_only passed\n");
    return 0;
}
