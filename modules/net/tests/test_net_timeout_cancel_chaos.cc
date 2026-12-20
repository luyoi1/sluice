#include "test_net_helpers.hpp"

#include <atomic>
#include <cstddef>
#include <cstdio>
#include <thread>

namespace {

using namespace sluice;
using namespace sluice::net;
using namespace sluice::net::test;

cxx::coro::ExpectedTask<TcpStream> accept_one(TcpListener& l) noexcept {
    co_return co_await l.async_accept();
}

cxx::coro::ExpectedTask<TcpStream> connect_one(NetLoop& loop, Endpoint ep) noexcept {
    co_return co_await TcpStream::async_connect(loop, ep);
}

cxx::coro::StatusTask test_accept_timeout_and_timer_backend(
    NetLoop& loop, cxx::Engine& eng, cxx::Timer& timer) noexcept {
    auto listener = TcpListener::bind(loop, Endpoint::loopback_v4(0u));
    NET_TEST_CHECK(listener.has_value());

    // 1. delay == 0ms returns Error::timeout immediately.
    auto t0 = co_await net::with_timeout(
        loop, eng.ref(), cxx::coro::DurationMs::zero(), listener->async_accept());
    NET_TEST_CHECK(!t0.has_value() && t0.error() == cxx::Error::timeout);

    // 2. EngineRef timeout on idle accept.
    auto t1 = co_await net::with_timeout(
        loop, eng.ref(), cxx::coro::DurationMs::from_ms(5u), listener->async_accept());
    NET_TEST_CHECK(!t1.has_value() && t1.error() == cxx::Error::timeout);

    // 3. Reusable Timer::create_coro timeout on idle accept.
    auto t2 = co_await net::with_timeout(
        loop, timer, cxx::coro::DurationMs::from_ms(5u), listener->async_accept());
    NET_TEST_CHECK(!t2.has_value() && t2.error() == cxx::Error::timeout);

    NET_TEST_CHECK(listener->close().has_value());
    co_return cxx::Status::ok();
}

cxx::coro::ExpectedTask<std::size_t> read_with_timeout_engine(
    NetLoop& loop, cxx::EngineRef eng_ref, TcpStream& s, std::byte* buf, uint64_t ms) noexcept {
    co_return co_await net::with_timeout(
        loop, eng_ref, cxx::coro::DurationMs::from_ms(ms),
        s.async_read(cxx::Span<std::byte>(buf, 16u)));
}

cxx::coro::ExpectedTask<std::size_t> read_with_timeout_timer(
    NetLoop& loop, cxx::Timer& t, TcpStream& s, std::byte* buf, uint64_t ms) noexcept {
    co_return co_await net::with_timeout(
        loop, t, cxx::coro::DurationMs::from_ms(ms),
        s.async_read(cxx::Span<std::byte>(buf, 16u)));
}

cxx::coro::ExpectedTask<std::size_t> read_with_parent_cancel(
    NetLoop& loop, cxx::EngineRef eng_ref, TcpStream& s, std::byte* buf,
    cxx::coro::CancelToken parent_tok) noexcept {
    co_return co_await net::with_timeout(
        loop, eng_ref, cxx::coro::DurationMs::from_ms(500u),
        s.async_read(cxx::Span<std::byte>(buf, 16u)), parent_tok);
}

cxx::coro::Task<int> compute_child(int x) noexcept {
    co_return x * 2;
}

cxx::coro::ExpectedTask<int> offload_compute_with_timeout(
    NetLoop& lp, cxx::Engine& e, cxx::coro::EngineScheduler sc) noexcept {
    auto wr = co_await cxx::coro::with_timeout(
        e, cxx::coro::DurationMs::from_ms(500u), lp.cq_dispatcher(), sc, compute_child(7));
    if (!wr) {
        co_return wr.error();
    }
    co_return *wr;
}

cxx::coro::StatusTask test_net_task_timeout(NetLoop& loop, cxx::Timer& timer) noexcept {
    auto r = co_await net::with_timeout(
        loop, timer, cxx::coro::DurationMs::from_ms(200u), compute_child(21));
    NET_TEST_CHECK(r.has_value() && *r == 42);
    co_return cxx::Status::ok();
}

} // namespace

int main() {
    cxx::EngineConfig ecfg{};
    ecfg.compute_threads = 2u;
    auto eng = cxx::Engine::create(ecfg);
    NET_TEST_CHECK(eng.has_value());

    auto timer = cxx::Timer::create_coro(*eng);
    NET_TEST_CHECK(timer.has_value());

    NetLoop loop;
    NET_TEST_CHECK(loop.init().has_value());

    NET_TEST_CHECK(drive_task(loop, test_accept_timeout_and_timer_backend(loop, *eng, *timer)).has_value());
    NET_TEST_CHECK(drive_task(loop, test_net_task_timeout(loop, *timer)).has_value());

    // Connected loopback pair for read/timeout/cancel/close chaos.
    auto listener = TcpListener::bind(loop, Endpoint::loopback_v4(0u));
    NET_TEST_CHECK(listener.has_value());
    auto ep = listener->local_endpoint();
    NET_TEST_CHECK(ep.has_value());

    TaskRunner<cxx::Expected<TcpStream, cxx::Error>> acc;
    TaskRunner<cxx::Expected<TcpStream, cxx::Error>> con;
    acc.start(accept_one(*listener));
    con.start(connect_one(loop, *ep));
    while (!acc.is_done() || !con.is_done()) {
        NET_TEST_CHECK(loop.poll_once(10).has_value());
    }
    auto srv = acc.take_result();
    auto cli = con.take_result();
    NET_TEST_CHECK(srv.has_value() && cli.has_value());

    constexpr int kIters = 1000;
    int timeouts = 0;
    int data_ok = 0;
    int cancels = 0;
    std::byte buf[16]{};

    for (int i = 0; i < kIters; ++i) {
        if ((i % 3) == 0) {
            // Race immediate peer write with short timeout (0-2ms).
            const std::byte b{0x5A};
            (void)cli->try_write(cxx::Span<const std::byte>(&b, 1u));
            const uint64_t ms = static_cast<uint64_t>(1u + (i % 2));
            auto r = (i & 1)
                         ? drive_task(loop, read_with_timeout_engine(loop, eng->ref(), *srv, buf, ms))
                         : drive_task(loop, read_with_timeout_timer(loop, *timer, *srv, buf, ms));
            if (r.has_value()) {
                ++data_ok;
            } else {
                NET_TEST_CHECK(r.error() == cxx::Error::timeout);
                ++timeouts;
            }
        } else if ((i % 3) == 1) {
            // Drain any leftover byte first; then race parent CancelSource from another thread.
            (void)srv->try_read(cxx::Span<std::byte>(buf, sizeof(buf)));
            cxx::coro::CancelSource cs;
            TaskRunner<cxx::Expected<std::size_t, cxx::Error>> rr;
            rr.start(read_with_parent_cancel(loop, eng->ref(), *srv, buf, cs.token()));
            std::thread canceller([&]() {
                std::this_thread::yield();
                (void)cs.request_cancel(cxx::Error::cancelled);
            });
            while (!rr.is_done()) {
                NET_TEST_CHECK(loop.poll_once(5).has_value());
            }
            canceller.join();
            auto r = rr.take_result();
            if (!r.has_value()) {
                NET_TEST_CHECK(r.error() == cxx::Error::cancelled || r.error() == cxx::Error::timeout);
                ++cancels;
            } else {
                ++data_ok;
            }
        } else {
            // Short timeout vs silent socket (reusable Timer).
            (void)srv->try_read(cxx::Span<std::byte>(buf, sizeof(buf)));
            auto r = drive_task(loop, read_with_timeout_timer(loop, *timer, *srv, buf, 1u));
            if (!r.has_value()) {
                NET_TEST_CHECK(r.error() == cxx::Error::timeout);
                ++timeouts;
            } else {
                ++data_ok;
            }
        }
    }

    // Stream close() while timeout-wrapped read is armed.
    {
        (void)srv->try_read(cxx::Span<std::byte>(buf, sizeof(buf)));
        TaskRunner<cxx::Expected<std::size_t, cxx::Error>> rr;
        rr.start(read_with_timeout_engine(loop, eng->ref(), *srv, buf, 500u));
        NET_TEST_CHECK(loop.poll_once(0).has_value());
        NET_TEST_CHECK(srv->close().has_value());
        while (!rr.is_done()) {
            NET_TEST_CHECK(loop.poll_once(5).has_value());
        }
        auto r = rr.take_result();
        NET_TEST_CHECK(!r.has_value());
    }

    // Offloaded Engine compute timed out via coro::with_timeout(loop.cq_dispatcher(), ...).
    {
        cxx::coro::EngineScheduler sched{eng->native_handle(), cxx::Priority::p1_compute, cxx::LaneClass::fast, {}};
        auto res = drive_task(loop, offload_compute_with_timeout(loop, *eng, sched));
        NET_TEST_CHECK(res.has_value() && *res == 14);
    }

    NET_TEST_CHECK(cli->close().has_value());
    NET_TEST_CHECK(listener->close().has_value());
    NET_TEST_CHECK(loop.active_fds() == 0u);
    NET_TEST_CHECK(loop.active_ops() == 0u);
    cxx::Status shut_st = loop.shutdown();
    for (int spin = 0; !shut_st.has_value() && shut_st.error() == cxx::Error::busy && spin < 2000; ++spin) {
        std::this_thread::yield();
        shut_st = loop.shutdown();
    }
    NET_TEST_CHECK(shut_st.has_value());

    std::printf("test_net_timeout_cancel_chaos PASS (iters=%d, ok=%d, timeout=%d, cancel=%d)\n",
                kIters, data_ok, timeouts, cancels);
    return 0;
}
