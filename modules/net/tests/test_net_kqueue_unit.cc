#include "test_net_helpers.hpp"

#include <atomic>
#include <cstddef>
#include <cstdio>
#include <cstring>
#include <thread>

namespace {

using namespace sluice;
using namespace sluice::net;
using namespace sluice::net::test;

cxx::coro::ExpectedTask<TcpStream> accept_one(TcpListener& l) noexcept {
    co_return co_await l.async_accept();
}

cxx::coro::ExpectedTask<std::size_t> read_some(TcpStream& s, std::byte* b, std::size_t n) noexcept {
    co_return co_await s.async_read(cxx::Span<std::byte>(b, n));
}

cxx::coro::ExpectedTask<TcpStream> connect_one(NetLoop& loop, Endpoint ep) noexcept {
    co_return co_await TcpStream::async_connect(loop, ep);
}

cxx::coro::ExpectedTask<std::size_t> write_all_coro(
    TcpStream& s, const std::byte* b, std::size_t n) noexcept {
    co_return co_await s.async_write_all(cxx::Span<const std::byte>(b, n));
}

cxx::coro::ExpectedTask<std::size_t> read_exact_coro(
    TcpStream& s, std::byte* b, std::size_t n) noexcept {
    co_return co_await s.async_read_exact(cxx::Span<std::byte>(b, n));
}

void test_echo_and_half_close(NetLoop& loop) noexcept {
    auto lres = TcpListener::bind(loop, Endpoint::loopback_v4(0u));
    NET_TEST_CHECK(lres.has_value());
    NET_TEST_CHECK(SocketApi::has_cloexec(loop.reactor().native_kq_fd()));
    NET_TEST_CHECK(SocketApi::has_cloexec(lres->native_fd()));

    auto ep = lres->local_endpoint();
    NET_TEST_CHECK(ep.has_value() && ep->port > 0u);

    TaskRunner<cxx::Expected<TcpStream, cxx::Error>> acc_r;
    TaskRunner<cxx::Expected<TcpStream, cxx::Error>> con_r;
    acc_r.start(accept_one(*lres));
    con_r.start(connect_one(loop, *ep));
    while (!acc_r.is_done() || !con_r.is_done()) {
        auto p = loop.poll_once(5);
        NET_TEST_CHECK(p.has_value());
    }
    auto srv = acc_r.take_result();
    auto cli = con_r.take_result();
    NET_TEST_CHECK(srv.has_value() && cli.has_value());
    NET_TEST_CHECK(SocketApi::has_cloexec(cli->native_fd()));
    NET_TEST_CHECK(SocketApi::has_cloexec(srv->native_fd()));

    // Verify concurrent same-direction op returns Error::busy.
    std::byte dummy1[8]{};
    std::byte dummy2[8]{};
    TaskRunner<cxx::Expected<std::size_t, cxx::Error>> r1;
    TaskRunner<cxx::Expected<std::size_t, cxx::Error>> r2_task;
    r1.start(read_some(*srv, dummy1, 8u));
    r2_task.start(read_some(*srv, dummy2, 8u));
    NET_TEST_CHECK(r2_task.is_done());
    auto r2 = r2_task.take_result();
    NET_TEST_CHECK(!r2.has_value() && r2.error() == cxx::Error::busy);

    // Send payload + half-close write direction (EV_EOF with unread bytes test).
    const char payload[] = "0123456789ABCDEF";
    const std::size_t plen = sizeof(payload) - 1u;
    auto w = drive_task(loop, write_all_coro(
        *cli, reinterpret_cast<const std::byte*>(payload), plen));
    NET_TEST_CHECK(w.has_value() && *w == plen);
    NET_TEST_CHECK(cli->shutdown_write().has_value());

    while (!r1.is_done()) {
        auto p = loop.poll_once(5);
        NET_TEST_CHECK(p.has_value());
    }
    auto rr1 = r1.take_result();
    NET_TEST_CHECK(rr1.has_value() && *rr1 > 0u);
    std::size_t got = *rr1;
    std::byte full[32]{};
    std::memcpy(full, dummy1, got);
    while (got < plen) {
        auto rx = drive_task(loop, read_some(*srv, full + got, plen - got));
        NET_TEST_CHECK(rx.has_value() && *rx > 0u);
        got += *rx;
    }
    NET_TEST_CHECK(std::memcmp(full, payload, plen) == 0);

    // Subsequent read returns EOF (0) cleanly.
    auto eof = drive_task(loop, read_some(*srv, dummy2, 8u));
    NET_TEST_CHECK(eof.has_value() && *eof == 0u);

    // Reverse direction still works after client shutdown_write().
    const char reply[] = "REV-OK";
    auto rw = drive_task(loop, write_all_coro(
        *srv, reinterpret_cast<const std::byte*>(reply), sizeof(reply) - 1u));
    NET_TEST_CHECK(rw.has_value() && *rw == sizeof(reply) - 1u);
    std::byte rbuf[16]{};
    auto rrx = drive_task(loop, read_exact_coro(*cli, rbuf, sizeof(reply) - 1u));
    NET_TEST_CHECK(rrx.has_value() && std::memcmp(rbuf, reply, sizeof(reply) - 1u) == 0);

    // SO_NOSIGPIPE test: close peer and send repeatedly -> error, process survives!
    NET_TEST_CHECK(cli->close().has_value());
    const std::byte blast[64]{};
    bool saw_err = false;
    for (int i = 0; i < 64; ++i) {
        auto sw = srv->try_write(cxx::Span<const std::byte>(blast, sizeof(blast)));
        if (!sw.has_value() && sw.error() != cxx::Error::busy) {
            saw_err = true;
            break;
        }
        (void)loop.poll_once(1);
    }
    NET_TEST_CHECK(saw_err);

    // N-5: 0-byte try_write returns 0 immediately without syscall error.
    auto zw = srv->try_write(cxx::Span<const std::byte>{});
    NET_TEST_CHECK(zw.has_value() && *zw == 0u);

    NET_TEST_CHECK(srv->close().has_value());
    NET_TEST_CHECK(lres->close().has_value());
}

void test_fd_aba_and_changelist_burst() noexcept {
    NetLoop loop;
    NET_TEST_CHECK(loop.init().has_value());

    // Burst >128 fd registrations & closes before poll_once (Audit Fix N-3).
    constexpr int kBurst = 160;
    TcpListener listeners[kBurst]{};
    uint32_t old_gen[kBurst]{};
    uint32_t old_slot[kBurst]{};
    for (int i = 0; i < kBurst; ++i) {
        auto lr = TcpListener::bind(loop, Endpoint::loopback_v4(0u));
        NET_TEST_CHECK(lr.has_value());
        listeners[i] = std::move(*lr);
        old_slot[i] = listeners[i].slot_index();
        old_gen[i] = listeners[i].slot_generation();
        NET_TEST_CHECK(loop.reactor().suspend_read(old_slot[i], old_gen[i]).has_value());
    }
    // Close first half & immediately reopen (reuses OS fd integers and slot indices).
    for (int i = 0; i < kBurst / 2; ++i) {
        NET_TEST_CHECK(listeners[i].close().has_value());
    }
    for (int i = 0; i < kBurst / 2; ++i) {
        auto lr = TcpListener::bind(loop, Endpoint::loopback_v4(0u));
        NET_TEST_CHECK(lr.has_value());
        listeners[i] = std::move(*lr);
        // Generation must have bumped on reuse!
        if (listeners[i].slot_index() == old_slot[i]) {
            NET_TEST_CHECK(listeners[i].slot_generation() != old_gen[i]);
        }
    }
    auto p = loop.poll_once(0);
    NET_TEST_CHECK(p.has_value());
    for (int i = 0; i < kBurst; ++i) {
        NET_TEST_CHECK(listeners[i].close().has_value());
    }
    NET_TEST_CHECK(loop.active_fds() == 0u);
    NET_TEST_CHECK(loop.shutdown().has_value());
}

void test_evfilt_user_wake_coalescing() noexcept {
    NetLoop loop;
    NET_TEST_CHECK(loop.init().has_value());

    constexpr int kBursts = 10000;
    std::atomic<int> posted{0};
    std::atomic<bool> done{false};

    std::thread producer([&]() {
        for (int i = 0; i < kBursts; ++i) {
            posted.fetch_add(1, std::memory_order_release);
            loop.reactor().notify_wake();
        }
        done.store(true, std::memory_order_release);
        loop.reactor().notify_wake();
    });

    int seen = 0;
    while (!done.load(std::memory_order_acquire) || seen < kBursts) {
        auto p = loop.poll_once(50);
        NET_TEST_CHECK(p.has_value());
        seen = posted.load(std::memory_order_acquire);
    }
    producer.join();
    NET_TEST_CHECK(seen == kBursts);
    NET_TEST_CHECK(loop.shutdown().has_value());
}

void test_lifetime_c_teardown() noexcept {
    NetLoop loop;
    NET_TEST_CHECK(loop.init().has_value());

    // Hold a live CoroCqUsageGuard simulating an external ByteGate/OrderedCommitter binding.
    NET_TEST_CHECK(loop.cq_dispatcher().try_acquire_user());
    // shutdown() MUST return Error::busy and MUST keep kq_fd open!
    const int32_t kq_before = loop.reactor().native_kq_fd();
    NET_TEST_CHECK(kq_before >= 0);
    auto st_busy = loop.shutdown();
    NET_TEST_CHECK(!st_busy.has_value() && st_busy.error() == cxx::Error::busy);
    NET_TEST_CHECK(loop.reactor().valid());
    NET_TEST_CHECK(loop.reactor().native_kq_fd() == kq_before);

    // Release external user ref -> shutdown() succeeds cleanly (CQ destroyed before close(kq_fd)).
    loop.cq_dispatcher().release_user();
    auto st_ok = loop.shutdown();
    NET_TEST_CHECK(st_ok.has_value());
    NET_TEST_CHECK(!loop.reactor().valid());
}

} // namespace

int main() {
    std::fprintf(stderr, "  [1/4] echo_and_half_close\n");
    {
        NetLoop loop;
        NET_TEST_CHECK(loop.init().has_value());
        test_echo_and_half_close(loop);
        NET_TEST_CHECK(loop.active_fds() == 0u);
        NET_TEST_CHECK(loop.active_ops() == 0u);
        NET_TEST_CHECK(loop.shutdown().has_value());
    }
    std::fprintf(stderr, "  [2/4] fd_aba_and_changelist_burst\n");
    test_fd_aba_and_changelist_burst();
    std::fprintf(stderr, "  [3/4] evfilt_user_wake_coalescing\n");
    test_evfilt_user_wake_coalescing();
    std::fprintf(stderr, "  [4/4] lifetime_c_teardown\n");
    test_lifetime_c_teardown();
    std::printf("test_net_kqueue_unit PASS\n");
    return 0;
}
