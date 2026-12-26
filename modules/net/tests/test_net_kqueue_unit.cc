#include "test_net_helpers.hpp"

#include <atomic>
#include <chrono>
#include <cstddef>
#include <cstdio>
#include <cstring>
#include <limits>
#include <memory>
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
    NET_TEST_CHECK(is_valid_reactor_handle(loop.reactor().native_handle()));
    NET_TEST_CHECK(SocketApi::has_cloexec(loop.reactor().native_handle()));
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
    // shutdown() MUST return Error::busy and MUST keep backend handle open!
    const NativeReactorHandle h_before = loop.reactor().native_handle();
    NET_TEST_CHECK(is_valid_reactor_handle(h_before));
    auto st_busy = loop.shutdown();
    NET_TEST_CHECK(!st_busy.has_value() && st_busy.error() == cxx::Error::busy);
    NET_TEST_CHECK(loop.reactor().valid());
    NET_TEST_CHECK(loop.reactor().native_handle() == h_before);

    // Release external user ref -> shutdown() succeeds cleanly (CQ destroyed before backend close).
    loop.cq_dispatcher().release_user();
    auto st_ok = loop.shutdown();
    NET_TEST_CHECK(st_ok.has_value());
    NET_TEST_CHECK(!loop.reactor().valid());
}

cxx::coro::ExpectedTask<std::size_t> read_some_cancel(
    TcpStream& s, std::byte* b, std::size_t n, cxx::coro::CancelToken tok) noexcept {
    co_return co_await s.async_read(cxx::Span<std::byte>(b, n), tok);
}

void test_cancelled_or_suspended_no_hup_spin() noexcept {
    NetLoop loop;
    NET_TEST_CHECK(loop.init().has_value());

    auto lres = TcpListener::bind(loop, Endpoint::loopback_v4(0u));
    NET_TEST_CHECK(lres.has_value());
    auto ep = lres->local_endpoint();
    NET_TEST_CHECK(ep.has_value());

    TaskRunner<cxx::Expected<TcpStream, cxx::Error>> acc_r;
    TaskRunner<cxx::Expected<TcpStream, cxx::Error>> con_r;
    acc_r.start(accept_one(*lres));
    con_r.start(connect_one(loop, *ep));
    while (!acc_r.is_done() || !con_r.is_done()) {
        NET_TEST_CHECK(loop.poll_once(5).has_value());
    }
    auto srv = acc_r.take_result();
    auto cli = con_r.take_result();
    NET_TEST_CHECK(srv.has_value() && cli.has_value());

    // Arm an async_read so the fd is registered in epoll/kqueue, then cancel it.
    cxx::coro::CancelSource csrc;
    std::byte buf[16]{};
    TaskRunner<cxx::Expected<std::size_t, cxx::Error>> rd_r;
    rd_r.start(read_some_cancel(*srv, buf, sizeof(buf), csrc.token()));
    NET_TEST_CHECK(!rd_r.is_done());
    csrc.request_cancel();
    while (!rd_r.is_done()) {
        NET_TEST_CHECK(loop.poll_once(5).has_value());
    }
    auto rres = rd_r.take_result();
    NET_TEST_CHECK(!rres.has_value() && rres.error() == cxx::Error::cancelled);

    // Close peer to trigger EPOLLHUP/EV_EOF while srv has 0 armed operations.
    NET_TEST_CHECK(cli->close().has_value());
    // Drain any in-flight loopback wake byte (WSAPoll) and ensure FIN/HUP reaches srv before timing.
    (void)loop.poll_once(2);

    // A timed poll_once(20) MUST sleep cleanly (0 events dispatched) instead of 100% CPU busy-spin!
    const auto t0 = std::chrono::steady_clock::now();
    auto p = loop.poll_once(20);
    const auto elapsed_ms = std::chrono::duration_cast<std::chrono::milliseconds>(
        std::chrono::steady_clock::now() - t0).count();
    NET_TEST_CHECK(p.has_value() && *p == 0u);
    NET_TEST_CHECK(elapsed_ms >= 12);

    // A subsequent read immediately observes EOF (0 bytes).
    auto eof = drive_task(loop, read_some(*srv, buf, sizeof(buf)));
    NET_TEST_CHECK(eof.has_value() && *eof == 0u);

    NET_TEST_CHECK(srv->close().has_value());
    NET_TEST_CHECK(lres->close().has_value());
    NET_TEST_CHECK(loop.shutdown().has_value());
}

void test_suspend_read_blocks_during_write_and_hup() noexcept {
    NetLoop loop;
    NET_TEST_CHECK(loop.init().has_value());

    auto lres = TcpListener::bind(loop, Endpoint::loopback_v4(0u));
    NET_TEST_CHECK(lres.has_value());
    auto ep = lres->local_endpoint();
    NET_TEST_CHECK(ep.has_value());

    TaskRunner<cxx::Expected<TcpStream, cxx::Error>> acc_r;
    TaskRunner<cxx::Expected<TcpStream, cxx::Error>> con_r;
    acc_r.start(accept_one(*lres));
    con_r.start(connect_one(loop, *ep));
    while (!acc_r.is_done() || !con_r.is_done()) {
        NET_TEST_CHECK(loop.poll_once(5).has_value());
    }
    auto srv = acc_r.take_result();
    auto cli = con_r.take_result();
    NET_TEST_CHECK(srv.has_value() && cli.has_value());

    // Arm async_read on srv (EAGAIN -> armed in reactor), then immediately suspend_read().
    std::byte rbuf[16]{};
    TaskRunner<cxx::Expected<std::size_t, cxx::Error>> rd_r;
    rd_r.start(read_some(*srv, rbuf, sizeof(rbuf)));
    NET_TEST_CHECK(!rd_r.is_done());
    NET_TEST_CHECK(loop.reactor().suspend_read(srv->slot_index(), srv->slot_generation()).has_value());

    // Peer sends data AND half-closes write side, while srv also performs writes on the same fd.
    const char msg[] = "BACKPRESSURE";
    const std::size_t mlen = sizeof(msg) - 1u;
    auto cw = drive_task(loop, write_all_coro(*cli, reinterpret_cast<const std::byte*>(msg), mlen));
    NET_TEST_CHECK(cw.has_value() && *cw == mlen);
    NET_TEST_CHECK(cli->shutdown_write().has_value());

    // Drive a large write from srv -> cli (forces write readiness / poll activity on srv's fd).
    std::byte big[65536]{};
    TaskRunner<cxx::Expected<std::size_t, cxx::Error>> wr_r;
    wr_r.start(write_all_coro(*srv, big, sizeof(big)));
    std::size_t drained_cli = 0u;
    std::byte sink[16384]{};
    while (!wr_r.is_done() || drained_cli < sizeof(big)) {
        (void)loop.poll_once(2);
        auto cr = cli->try_read(cxx::Span<std::byte>(sink, sizeof(sink)));
        if (cr.has_value() && *cr > 0u) {
            drained_cli += *cr;
        }
    }
    NET_TEST_CHECK(wr_r.take_result().has_value());

    // Even after write events and peer half-close (EPOLLRDHUP), suspended read MUST NOT have fired!
    (void)loop.poll_once(10);
    NET_TEST_CHECK(!rd_r.is_done());

    // Once resume_read() is called, the armed read completes cleanly with the buffered bytes!
    NET_TEST_CHECK(loop.reactor().resume_read(srv->slot_index(), srv->slot_generation()).has_value());
    while (!rd_r.is_done()) {
        NET_TEST_CHECK(loop.poll_once(5).has_value());
    }
    auto rr = rd_r.take_result();
    NET_TEST_CHECK(rr.has_value() && *rr == mlen);
    NET_TEST_CHECK(std::memcmp(rbuf, msg, mlen) == 0);

    NET_TEST_CHECK(cli->close().has_value());
    NET_TEST_CHECK(srv->close().has_value());
    NET_TEST_CHECK(lres->close().has_value());
    NET_TEST_CHECK(loop.shutdown().has_value());
}

void test_ipv6_loopback_echo() noexcept {
    NetLoop loop;
    NET_TEST_CHECK(loop.init().has_value());

    auto lres = TcpListener::bind(loop, Endpoint::loopback_v6(0u));
    if (!lres.has_value()) {
        std::fprintf(stderr, "  [skip] IPv6 loopback unavailable\n");
        NET_TEST_CHECK(loop.shutdown().has_value());
        return;
    }
    auto ep = lres->local_endpoint();
    NET_TEST_CHECK(ep.has_value() && ep->is_v6() && ep->port > 0u);

    TaskRunner<cxx::Expected<TcpStream, cxx::Error>> acc_r;
    TaskRunner<cxx::Expected<TcpStream, cxx::Error>> con_r;
    acc_r.start(accept_one(*lres));
    con_r.start(connect_one(loop, *ep));
    while (!acc_r.is_done() || !con_r.is_done()) {
        NET_TEST_CHECK(loop.poll_once(5).has_value());
    }
    auto srv = acc_r.take_result();
    auto cli = con_r.take_result();
    NET_TEST_CHECK(srv.has_value() && cli.has_value());

    const char msg[] = "ipv6-ok";
    constexpr std::size_t kLen = sizeof(msg) - 1u;
    auto w = drive_task(loop, write_all_coro(
        *cli, reinterpret_cast<const std::byte*>(msg), kLen));
    NET_TEST_CHECK(w.has_value() && *w == kLen);

    std::byte buf[16]{};
    auto r = drive_task(loop, read_exact_coro(*srv, buf, kLen));
    NET_TEST_CHECK(r.has_value() && *r == kLen && std::memcmp(buf, msg, kLen) == 0);

    NET_TEST_CHECK(cli->close().has_value());
    NET_TEST_CHECK(srv->close().has_value());
    NET_TEST_CHECK(lres->close().has_value());
    NET_TEST_CHECK(loop.shutdown().has_value());
}

cxx::coro::ExpectedTask<UdpRecvResult> udp_recv_some(
    UdpSocket& s, std::byte* b, std::size_t n) noexcept {
    co_return co_await s.async_recv_from(cxx::Span<std::byte>(b, n));
}

void test_socket_dtor_deferred_completion_no_uaf() noexcept {
    // Issue #72 #2: Destroying a socket/listener with an armed op enqueues a deferred
    // cancellation on local_ready; resuming await_resume() must NEVER dereference the
    // destroyed wrapper pointer (tested under ASan).
    NetLoop loop;
    NET_TEST_CHECK(loop.init().has_value());

    // 1. TcpListener destroyed while async_accept is armed
    auto heap_listener = std::make_unique<TcpListener>();
    {
        auto lr = TcpListener::bind(loop, Endpoint::loopback_v4(0u));
        NET_TEST_CHECK(lr.has_value());
        *heap_listener = std::move(*lr);
    }
    auto ep = heap_listener->local_endpoint();
    NET_TEST_CHECK(ep.has_value());

    // Establish one connected pair for TcpStream test before arming accept
    TaskRunner<cxx::Expected<TcpStream, cxx::Error>> acc_init;
    TaskRunner<cxx::Expected<TcpStream, cxx::Error>> con_init;
    acc_init.start(accept_one(*heap_listener));
    con_init.start(connect_one(loop, *ep));
    while (!acc_init.is_done() || !con_init.is_done()) {
        NET_TEST_CHECK(loop.poll_once(5).has_value());
    }
    auto srv_r = acc_init.take_result();
    auto cli_r = con_init.take_result();
    NET_TEST_CHECK(srv_r.has_value() && cli_r.has_value());

    auto heap_stream = std::make_unique<TcpStream>(std::move(*srv_r));
    auto heap_udp = std::make_unique<UdpSocket>();
    {
        auto ur = UdpSocket::bind(loop, SocketAddr::loopback_v4(0u));
        NET_TEST_CHECK(ur.has_value());
        *heap_udp = std::move(*ur);
    }

    // Arm async ops on all three heap-allocated wrappers
    std::byte rbuf[16]{};
    std::byte ubuf[16]{};
    TaskRunner<cxx::Expected<TcpStream, cxx::Error>> acc_armed;
    TaskRunner<cxx::Expected<std::size_t, cxx::Error>> rd_armed;
    TaskRunner<cxx::Expected<UdpRecvResult, cxx::Error>> udp_armed;
    acc_armed.start(accept_one(*heap_listener));
    rd_armed.start(read_some(*heap_stream, rbuf, sizeof(rbuf)));
    udp_armed.start(udp_recv_some(*heap_udp, ubuf, sizeof(ubuf)));
    NET_TEST_CHECK(!acc_armed.is_done() && !rd_armed.is_done() && !udp_armed.is_done());

    // Destroy all three wrappers BEFORE poll_once() drains local_ready!
    heap_listener.reset();
    heap_stream.reset();
    heap_udp.reset();

    // Drain deferred completions — must not UAF!
    while (!acc_armed.is_done() || !rd_armed.is_done() || !udp_armed.is_done()) {
        NET_TEST_CHECK(loop.poll_once(5).has_value());
    }
    auto ar = acc_armed.take_result();
    auto rr = rd_armed.take_result();
    auto ur = udp_armed.take_result();
    NET_TEST_CHECK(!ar.has_value() && ar.error() == cxx::Error::cancelled);
    NET_TEST_CHECK(!rr.has_value() && rr.error() == cxx::Error::cancelled);
    NET_TEST_CHECK(!ur.has_value() && ur.error() == cxx::Error::cancelled);

    NET_TEST_CHECK(cli_r->close().has_value());
    NET_TEST_CHECK(loop.active_fds() == 0u);
    NET_TEST_CHECK(loop.active_ops() == 0u);
    NET_TEST_CHECK(loop.shutdown().has_value());
}

cxx::coro::ExpectedTask<int> accept_then_try_bind(
    NetLoop& loop, TcpListener& l, TcpListener* live_other,
    bool& bind_rejected, bool& poll_rejected, bool& wait_rejected, bool& arm_rejected) noexcept {
    auto r = co_await l.async_accept();
    (void)r;
    auto lr = TcpListener::bind(loop, Endpoint::loopback_v4(0u));
    bind_rejected = !lr.has_value();
    if (lr.has_value()) {
        (void)lr->close();
    }
    auto pr = loop.poll_once(0);
    poll_rejected = (!pr.has_value() && pr.error() == cxx::Error::invalid_arg);
    auto wr = loop.reactor().wait_and_dispatch(10);
    wait_rejected = (!wr.has_value() && wr.error() == cxx::Error::invalid_arg);
    if (live_other != nullptr && Reactor::backend_kind() != ReactorBackendKind::io_uring) {
        IoOpNode dummy_op{};
        dummy_op.reset_for_arm();
        dummy_op.kind = IoOpKind::wait_readable;
        const bool armed = loop.reactor().arm_op(
            live_other->slot_index(), live_other->slot_generation(), &dummy_op);
        arm_rejected = (!armed && dummy_op.has_error && dummy_op.result_err == cxx::Error::invalid_arg);
    } else {
        arm_rejected = true;
    }
    co_return 1;
}

void test_shutdown_rejects_fd_registration_during_drain() noexcept {
    // Issue #72 #7 + PR #85 Round 2: During NetLoop::shutdown() drain callbacks (closing_ == true),
    // new FD registration, poll_once(0), timed wait_and_dispatch(), and arm_op() must be rejected.
    NetLoop loop;
    NET_TEST_CHECK(loop.init().has_value());

    auto lres = TcpListener::bind(loop, Endpoint::loopback_v4(0u));
    auto lother = TcpListener::bind(loop, Endpoint::loopback_v4(0u));
    NET_TEST_CHECK(lres.has_value() && lother.has_value());

    bool bind_rejected = false;
    bool poll_rejected = false;
    bool wait_rejected = false;
    bool arm_rejected = false;
    TaskRunner<cxx::Expected<int, cxx::Error>> drain_task;
    drain_task.start(accept_then_try_bind(
        loop, *lres, &(*lother), bind_rejected, poll_rejected, wait_rejected, arm_rejected));
    NET_TEST_CHECK(!drain_task.is_done());

    // Close lres so its deferred completion is queued on local_ready while lother stays live.
    NET_TEST_CHECK(lres->close().has_value());
    NET_TEST_CHECK(loop.active_fds() == 1u);

    // shutdown() drains local_ready (running accept_then_try_bind) while closing_ == true,
    // then returns Error::busy because lother is still open (resetting closing_ to false).
    const cxx::Status busy_st = loop.shutdown();
    NET_TEST_CHECK(!busy_st.has_value() && busy_st.error() == cxx::Error::busy);
    NET_TEST_CHECK(drain_task.is_done());
    NET_TEST_CHECK(bind_rejected);
    NET_TEST_CHECK(poll_rejected);
    NET_TEST_CHECK(wait_rejected);
    NET_TEST_CHECK(arm_rejected);
    NET_TEST_CHECK(loop.active_ops() == 0u);

    NET_TEST_CHECK(lother->close().has_value());
    NET_TEST_CHECK(loop.active_fds() == 0u);
    NET_TEST_CHECK(loop.shutdown().has_value());
}

void test_multithread_request_stop_and_stats_vs_shutdown() noexcept {
    // Issue #72 #8: Cross-thread request_stop() and stats() racing with shutdown() must be TSan-clean.
    for (int iter = 0; iter < 64; ++iter) {
        NetLoop loop;
        NET_TEST_CHECK(loop.init().has_value());

        std::atomic<bool> go{false};
        std::atomic<bool> stop_workers{false};

        std::thread stopper([&]() {
            while (!go.load(std::memory_order_acquire)) {
            }
            while (!stop_workers.load(std::memory_order_acquire)) {
                loop.request_stop();
            }
        });
        std::thread scraper([&]() {
            while (!go.load(std::memory_order_acquire)) {
            }
            while (!stop_workers.load(std::memory_order_acquire)) {
                auto st = loop.stats();
                NET_TEST_CHECK(st.has_value() || st.error() == cxx::Error::invalid_arg);
            }
        });

        go.store(true, std::memory_order_release);
        (void)loop.poll_once(1);
        NET_TEST_CHECK(loop.shutdown().has_value());
        stop_workers.store(true, std::memory_order_release);
        stopper.join();
        scraper.join();
    }
}

void test_large_timeout_ms_no_overflow() noexcept {
    // Issue #72 #12a & Issue #101: Large timeout_ms must not overflow ms->ns multiplication
    // and must not trigger EINVAL from Darwin XNU kevent() tv_sec limits.
    const int64_t kTimeouts[] = {
        100'000'001LL * 1000LL,     // > 100,000,000s (classic Darwin/BSD threshold)
        10'000'000'000LL * 1000LL,  // > UINT32_MAX s without overflowing uint64_t ms->ns
        std::numeric_limits<int64_t>::max(),
    };
    NetLoop loop;
    NET_TEST_CHECK(loop.init().has_value());

    for (const int64_t timeout_ms : kTimeouts) {
        std::thread waker([&]() {
            std::this_thread::sleep_for(std::chrono::milliseconds(15));
            loop.request_stop();
        });

        const auto t0 = std::chrono::steady_clock::now();
        auto p = loop.poll_once(timeout_ms);
        const auto elapsed_ms = std::chrono::duration_cast<std::chrono::milliseconds>(
            std::chrono::steady_clock::now() - t0).count();
        waker.join();

        NET_TEST_CHECK(p.has_value());
        NET_TEST_CHECK(elapsed_ms >= 8);
        loop.clear_stop();
    }

    NET_TEST_CHECK(loop.shutdown().has_value());
}

cxx::coro::ExpectedTask<int> wait_writable_one(
    TcpStream& s, cxx::coro::CancelToken tok) noexcept {
    const cxx::Status st = co_await s.async_wait_writable(tok);
    if (!st) {
        co_return st.error();
    }
    co_return 1;
}

void test_half_close_saturated_write_no_hup_spin() noexcept {
    // Regression for WSAPoll POLLHUP busy-spin when a socket has an armed non-connect
    // write_op, the peer half-closed (SD_SEND), and our send buffer is full.
    NetLoop loop;
    NET_TEST_CHECK(loop.init().has_value());

    auto lres = TcpListener::bind(loop, Endpoint::loopback_v4(0u));
    NET_TEST_CHECK(lres.has_value());
    auto ep = lres->local_endpoint();
    NET_TEST_CHECK(ep.has_value());

    TaskRunner<cxx::Expected<TcpStream, cxx::Error>> acc_r;
    TaskRunner<cxx::Expected<TcpStream, cxx::Error>> con_r;
    acc_r.start(accept_one(*lres));
    con_r.start(connect_one(loop, *ep));
    while (!acc_r.is_done() || !con_r.is_done()) {
        NET_TEST_CHECK(loop.poll_once(5).has_value());
    }
    auto srv = acc_r.take_result();
    auto cli = con_r.take_result();
    NET_TEST_CHECK(srv.has_value() && cli.has_value());

    (void)srv->set_sndbuf(16384);
    (void)cli->set_rcvbuf(16384);
    NET_TEST_CHECK(cli->shutdown_write().has_value());

    // Saturate both srv's send buffer and cli's receive buffer until Error::busy persists
    // (on macOS XNU loopback, a single EAGAIN before a 5 ms sleep can drain into cli's
    // auto-tuned receive buffer and leave srv writable again).
    static const std::byte kFill[16384]{};
    bool saturated = false;
    std::size_t filled_bytes = 0u;
    int busy_rounds = 0;
    for (int i = 0; i < 4096; ++i) {
        auto wr = srv->try_write(cxx::Span<const std::byte>(kFill, sizeof(kFill)));
        if (wr.has_value()) {
            filled_bytes += *wr;
            busy_rounds = 0;
            continue;
        }
        if (wr.error() == cxx::Error::busy) {
            saturated = true;
            if (++busy_rounds >= 10) {
                break;
            }
            std::this_thread::sleep_for(std::chrono::milliseconds(2));
            continue;
        }
        NET_TEST_CHECK(false);
    }
    NET_TEST_CHECK(saturated && busy_rounds >= 10);

    // Ensure the peer FIN / POLLHUP is delivered before timing.
    std::this_thread::sleep_for(std::chrono::milliseconds(5));

    // Also verify async_wait_writable() does not falsely complete or spin on half-close POLLHUP.
    {
        cxx::coro::CancelSource ww_cs;
        TaskRunner<cxx::Expected<int, cxx::Error>> ww_task;
        ww_task.start(wait_writable_one(*srv, ww_cs.token()));
        NET_TEST_CHECK(!ww_task.is_done());

        const auto tww0 = std::chrono::steady_clock::now();
        auto pww = loop.poll_once(25);
        const auto ww_elapsed_ms = std::chrono::duration_cast<std::chrono::milliseconds>(
            std::chrono::steady_clock::now() - tww0).count();
        NET_TEST_CHECK(pww.has_value());
        NET_TEST_CHECK(ww_elapsed_ms >= 10);
        NET_TEST_CHECK(!ww_task.is_done());

        (void)ww_cs.request_cancel(cxx::Error::cancelled);
        while (!ww_task.is_done()) {
            NET_TEST_CHECK(loop.poll_once(5).has_value());
        }
        auto wwr = ww_task.take_result();
        NET_TEST_CHECK(!wwr.has_value() && wwr.error() == cxx::Error::cancelled);
    }

    static const std::byte kPayload[4096]{};
    TaskRunner<cxx::Expected<std::size_t, cxx::Error>> wr_task;
    wr_task.start(write_all_coro(*srv, kPayload, sizeof(kPayload)));
    NET_TEST_CHECK(!wr_task.is_done());

    // Timed poll_once(30) must back off instead of 0ms 100% CPU spinning on POLLHUP.
    const auto t0 = std::chrono::steady_clock::now();
    auto p = loop.poll_once(30);
    const auto elapsed_ms = std::chrono::duration_cast<std::chrono::milliseconds>(
        std::chrono::steady_clock::now() - t0).count();
    NET_TEST_CHECK(p.has_value());
    NET_TEST_CHECK(elapsed_ms >= 15);
    NET_TEST_CHECK(!wr_task.is_done());

    // Verify cross-thread wake still wakes immediately even with POLLHUP active.
    std::thread waker([&]() {
        std::this_thread::sleep_for(std::chrono::milliseconds(10));
        loop.request_stop();
    });
    const auto tw0 = std::chrono::steady_clock::now();
    auto pw = loop.poll_once(200);
    const auto wake_ms = std::chrono::duration_cast<std::chrono::milliseconds>(
        std::chrono::steady_clock::now() - tw0).count();
    waker.join();
    NET_TEST_CHECK(pw.has_value());
    NET_TEST_CHECK(wake_ms < 100);
    loop.clear_stop();

    // Once cli drains, the armed write on the half-closed socket completes cleanly.
    std::byte sink[32768]{};
    std::size_t drained = 0u;
    const std::size_t target = filled_bytes + sizeof(kPayload);
    while (!wr_task.is_done() || drained < target) {
        (void)loop.poll_once(2);
        auto cr = cli->try_read(cxx::Span<std::byte>(sink, sizeof(sink)));
        if (cr.has_value() && *cr > 0u) {
            drained += *cr;
        }
    }
    auto wr_res = wr_task.take_result();
    NET_TEST_CHECK(wr_res.has_value() && *wr_res == sizeof(kPayload));

    NET_TEST_CHECK(cli->close().has_value());
    NET_TEST_CHECK(srv->close().has_value());
    NET_TEST_CHECK(lres->close().has_value());
    NET_TEST_CHECK(loop.shutdown().has_value());
}

#if defined(__linux__)
cxx::coro::ExpectedTask<std::size_t> write_some(
    TcpStream& s, const std::byte* b, std::size_t n) noexcept {
    co_return co_await s.async_write(cxx::Span<const std::byte>(b, n));
}

void test_epoll_keeps_disarmed_slot_registered() noexcept {
    FdSlot slots[16]{};
    NetLoopConfig cfg{};
    cfg.external_slots = cxx::Span<FdSlot>(slots, 16u);

    NetLoop loop;
    NET_TEST_CHECK(loop.init(cfg).has_value());
    if (loop.reactor().uring_capabilities().is_io_uring) {
        NET_TEST_CHECK(loop.shutdown().has_value());
        return;
    }

    auto lres = TcpListener::bind(loop, Endpoint::loopback_v4(0u));
    NET_TEST_CHECK(lres.has_value());
    auto ep = lres->local_endpoint();
    NET_TEST_CHECK(ep.has_value());

    TaskRunner<cxx::Expected<TcpStream, cxx::Error>> acc_r;
    TaskRunner<cxx::Expected<TcpStream, cxx::Error>> con_r;
    acc_r.start(accept_one(*lres));
    con_r.start(connect_one(loop, *ep));
    while (!acc_r.is_done() || !con_r.is_done()) {
        NET_TEST_CHECK(loop.poll_once(5).has_value());
    }
    auto srv = acc_r.take_result();
    auto cli = con_r.take_result();
    NET_TEST_CHECK(srv.has_value() && cli.has_value());

    const FdSlot* const srv_slot = loop.reactor().get_slot(srv->slot_index(), srv->slot_generation());
    const FdSlot* const cli_slot = loop.reactor().get_slot(cli->slot_index(), cli->slot_generation());
    NET_TEST_CHECK(srv_slot != nullptr && cli_slot != nullptr);

    // Persistent EPOLLET | EPOLLRDHUP (v1.4.0 Contract C.3):
    // reserved[0] == 1u stays registered for the entire fd lifetime (register_fd -> close_fd),
    // reserved[1] caches edge bits (bit 3 = kEdgeRegistered), and steady-state I/O, cancel,
    // suspend_read, and resume_read perform 0 epoll_ctl syscalls.
    constexpr uint8_t kEdgeRegisteredBit = 1u << 3;
    const uint64_t ctl_before_steady = loop.stats()->epoll_ctl_calls;

    // 1. Repeated suspended reads keep persistent EPOLLET registration with 0 epoll_ctl calls.
    for (int round = 0; round < 4; ++round) {
        std::byte rbuf[8]{};
        TaskRunner<cxx::Expected<std::size_t, cxx::Error>> rd_r;
        rd_r.start(read_some(*srv, rbuf, sizeof(rbuf)));
        NET_TEST_CHECK(!rd_r.is_done());
        NET_TEST_CHECK(srv_slot->reserved[0] == 1u &&
                       (srv_slot->reserved[1] & kEdgeRegisteredBit) != 0u);

        const std::byte msg[4]{std::byte{'P'}, std::byte{'I'}, std::byte{'N'}, std::byte{static_cast<unsigned char>(round)}};
        auto w = drive_task(loop, write_all_coro(*cli, msg, sizeof(msg)));
        NET_TEST_CHECK(w.has_value() && *w == sizeof(msg));

        while (!rd_r.is_done()) {
            NET_TEST_CHECK(loop.poll_once(5).has_value());
        }
        auto rr = rd_r.take_result();
        NET_TEST_CHECK(rr.has_value() && *rr == sizeof(msg));
        NET_TEST_CHECK(std::memcmp(rbuf, msg, sizeof(msg)) == 0);
        NET_TEST_CHECK(srv_slot->reserved[0] == 1u &&
                       (srv_slot->reserved[1] & kEdgeRegisteredBit) != 0u);
    }

    // 2. Repeated suspended writes keep persistent EPOLLET registration with 0 epoll_ctl calls.
    int32_t os_err = 0;
    (void)SocketApi::set_sndbuf(cli->native_fd(), 4096, os_err);
    (void)SocketApi::set_rcvbuf(srv->native_fd(), 4096, os_err);
    std::byte fill_buf[4096]{};
    std::byte drain_buf[8192]{};
    for (int round = 0; round < 3; ++round) {
        std::size_t sent_bytes = 0u;
        std::size_t recv_bytes = 0u;
        bool hit_busy = false;
        for (int tries = 0; tries < 2048; ++tries) {
            auto tw = cli->try_write(cxx::Span<const std::byte>(fill_buf, sizeof(fill_buf)));
            if (!tw.has_value() && tw.error() == cxx::Error::busy) {
                hit_busy = true;
                break;
            }
            NET_TEST_CHECK(tw.has_value() && *tw > 0u);
            sent_bytes += *tw;
        }
        NET_TEST_CHECK(hit_busy);

        TaskRunner<cxx::Expected<std::size_t, cxx::Error>> wr_r;
        wr_r.start(write_some(*cli, fill_buf, sizeof(fill_buf)));
        NET_TEST_CHECK(!wr_r.is_done());
        NET_TEST_CHECK(cli_slot->reserved[0] == 1u &&
                       (cli_slot->reserved[1] & kEdgeRegisteredBit) != 0u);

        while (!wr_r.is_done()) {
            for (;;) {
                auto tr = srv->try_read(cxx::Span<std::byte>(drain_buf, sizeof(drain_buf)));
                if (!tr.has_value() || *tr == 0u) {
                    break;
                }
                recv_bytes += *tr;
            }
            NET_TEST_CHECK(loop.poll_once(5).has_value());
        }
        auto wr = wr_r.take_result();
        NET_TEST_CHECK(wr.has_value() && *wr > 0u);
        sent_bytes += *wr;
        NET_TEST_CHECK(cli_slot->reserved[0] == 1u &&
                       (cli_slot->reserved[1] & kEdgeRegisteredBit) != 0u);

        while (recv_bytes < sent_bytes) {
            auto tr = srv->try_read(cxx::Span<std::byte>(drain_buf, sizeof(drain_buf)));
            if (tr.has_value() && *tr > 0u) {
                recv_bytes += *tr;
            } else {
                NET_TEST_CHECK(loop.poll_once(1).has_value());
            }
        }
    }

    // 3. Cancellation of an armed operation unlinks read_op with 0 epoll_ctl calls.
    {
        cxx::coro::CancelSource csrc;
        std::byte rbuf[8]{};
        TaskRunner<cxx::Expected<std::size_t, cxx::Error>> rd_cancel;
        rd_cancel.start(read_some_cancel(*srv, rbuf, sizeof(rbuf), csrc.token()));
        NET_TEST_CHECK(!rd_cancel.is_done());
        NET_TEST_CHECK(srv_slot->reserved[0] == 1u &&
                       (srv_slot->reserved[1] & kEdgeRegisteredBit) != 0u);

        csrc.request_cancel();
        while (!rd_cancel.is_done()) {
            NET_TEST_CHECK(loop.poll_once(5).has_value());
        }
        auto cr = rd_cancel.take_result();
        NET_TEST_CHECK(!cr.has_value() && cr.error() == cxx::Error::cancelled);
        NET_TEST_CHECK(srv_slot->reserved[0] == 1u &&
                       (srv_slot->reserved[1] & kEdgeRegisteredBit) != 0u &&
                       srv_slot->read_op == nullptr);
    }

    // 4. suspend_read / resume_read keep persistent registration (0 epoll_ctl) and preserve edges.
    {
        std::byte rbuf[8]{};
        TaskRunner<cxx::Expected<std::size_t, cxx::Error>> rd_susp;
        rd_susp.start(read_some(*srv, rbuf, sizeof(rbuf)));
        NET_TEST_CHECK(!rd_susp.is_done());
        NET_TEST_CHECK(srv_slot->reserved[0] == 1u &&
                       (srv_slot->reserved[1] & kEdgeRegisteredBit) != 0u);

        NET_TEST_CHECK(loop.reactor().suspend_read(srv->slot_index(), srv->slot_generation()).has_value());
        NET_TEST_CHECK(srv_slot->reserved[0] == 1u &&
                       (srv_slot->flags & kSlotReadSuspended) != 0u);

        NET_TEST_CHECK(loop.reactor().resume_read(srv->slot_index(), srv->slot_generation()).has_value());
        NET_TEST_CHECK(srv_slot->reserved[0] == 1u &&
                       (srv_slot->flags & kSlotReadSuspended) == 0u);

        const std::byte one[1]{std::byte{0x5A}};
        auto w = drive_task(loop, write_all_coro(*cli, one, sizeof(one)));
        NET_TEST_CHECK(w.has_value() && *w == 1u);
        while (!rd_susp.is_done()) {
            NET_TEST_CHECK(loop.poll_once(5).has_value());
        }
        auto rr = rd_susp.take_result();
        NET_TEST_CHECK(rr.has_value() && *rr == 1u && rbuf[0] == one[0]);
        NET_TEST_CHECK(srv_slot->reserved[0] == 1u &&
                       (srv_slot->reserved[1] & kEdgeRegisteredBit) != 0u);
    }

    // Verify 0 epoll_ctl syscalls across all steady-state reads, writes, cancel, and suspend/resume!
    NET_TEST_CHECK(loop.stats()->epoll_ctl_calls == ctl_before_steady);

    // 5. Peer close while srv is disarmed-but-registered must NOT spin on EPOLLHUP,
    //    and close_fd cleanly unregisters descriptors.
    const uint32_t cli_idx = cli->slot_index();
    const uint32_t cli_gen = cli->slot_generation();
    NET_TEST_CHECK(slots[cli_idx].reserved[0] == 1u &&
                   (slots[cli_idx].reserved[1] & kEdgeRegisteredBit) != 0u);
    NET_TEST_CHECK(cli->close().has_value());
    NET_TEST_CHECK(loop.reactor().get_slot(cli_idx, cli_gen) == nullptr);
    NET_TEST_CHECK(slots[cli_idx].reserved[0] == 0u && slots[cli_idx].reserved[1] == 0u);

    NET_TEST_CHECK(srv_slot->reserved[0] == 1u &&
                   (srv_slot->reserved[1] & kEdgeRegisteredBit) != 0u);
    {
        const auto t0 = std::chrono::steady_clock::now();
        auto p = loop.poll_once(20);
        const auto elapsed_ms = std::chrono::duration_cast<std::chrono::milliseconds>(
            std::chrono::steady_clock::now() - t0).count();
        NET_TEST_CHECK(p.has_value());
        NET_TEST_CHECK(elapsed_ms >= 12);
    }
    NET_TEST_CHECK(srv_slot->reserved[0] == 1u &&
                   (srv_slot->reserved[1] & kEdgeRegisteredBit) != 0u);

    const uint32_t srv_idx = srv->slot_index();
    const uint32_t srv_gen = srv->slot_generation();
    NET_TEST_CHECK(slots[srv_idx].reserved[0] == 1u &&
                   (slots[srv_idx].reserved[1] & kEdgeRegisteredBit) != 0u);
    NET_TEST_CHECK(srv->close().has_value());
    NET_TEST_CHECK(loop.reactor().get_slot(srv_idx, srv_gen) == nullptr);
    NET_TEST_CHECK(slots[srv_idx].reserved[0] == 0u && slots[srv_idx].reserved[1] == 0u);

    NET_TEST_CHECK(lres->close().has_value());
    NET_TEST_CHECK(loop.active_fds() == 0u);
    NET_TEST_CHECK(loop.active_ops() == 0u);
    NET_TEST_CHECK(loop.shutdown().has_value());
}
#endif

#if defined(__APPLE__) || defined(__FreeBSD__) || defined(__OpenBSD__) || defined(__NetBSD__)
void test_kqueue_persistent_ev_clear_and_eof_drain() noexcept {
    NetLoop loop;
    NET_TEST_CHECK(loop.init().has_value());
    NET_TEST_CHECK(Reactor::backend_kind() == ReactorBackendKind::kqueue);

    auto lres = TcpListener::bind(loop, Endpoint::loopback_v4(0u));
    NET_TEST_CHECK(lres.has_value());
    auto ep = lres->local_endpoint();
    NET_TEST_CHECK(ep.has_value());

    // 1. 32 concurrent connections doing 16 request-response rounds each:
    //    verify >=90% kevent_changelist_ops reduction (0 steady-state changelist ops!).
    constexpr int kConns = 32;
    constexpr int kRounds = 16;
    TcpStream srvs[kConns]{};
    TcpStream clis[kConns]{};
    for (int i = 0; i < kConns; ++i) {
        TaskRunner<cxx::Expected<TcpStream, cxx::Error>> acc_r;
        TaskRunner<cxx::Expected<TcpStream, cxx::Error>> con_r;
        acc_r.start(accept_one(*lres));
        con_r.start(connect_one(loop, *ep));
        while (!acc_r.is_done() || !con_r.is_done()) {
            NET_TEST_CHECK(loop.poll_once(5).has_value());
        }
        auto sr = acc_r.take_result();
        auto cr = con_r.take_result();
        NET_TEST_CHECK(sr.has_value() && cr.has_value());
        srvs[i] = std::move(*sr);
        clis[i] = std::move(*cr);
    }

    // Warm up round 0 so lazy EV_ADD|EV_ENABLE|EV_CLEAR registration completes on all sockets.
    for (int round = 0; round < kRounds; ++round) {
        const uint64_t cl_before = loop.stats()->kevent_changelist_ops;
        for (int i = 0; i < kConns; ++i) {
            std::byte tx[16]{};
            std::byte rx[16]{};
            std::memset(tx, static_cast<int>((round * 31 + i) & 0xFF), sizeof(tx));
            TaskRunner<cxx::Expected<std::size_t, cxx::Error>> rd_r;
            rd_r.start(read_exact_coro(srvs[i], rx, sizeof(rx)));
            auto wr = drive_task(loop, write_all_coro(clis[i], tx, sizeof(tx)));
            NET_TEST_CHECK(wr.has_value() && *wr == sizeof(tx));
            while (!rd_r.is_done()) {
                NET_TEST_CHECK(loop.poll_once(5).has_value());
            }
            auto rr = rd_r.take_result();
            NET_TEST_CHECK(rr.has_value() && *rr == sizeof(rx));
            NET_TEST_CHECK(std::memcmp(tx, rx, sizeof(tx)) == 0);
        }
        if (round >= 1) {
            // Steady-state I/O after lazy registration MUST emit 0 kevent changelist ops!
            NET_TEST_CHECK(loop.stats()->kevent_changelist_ops == cl_before);
        }
    }

    // Total changelist ops across 32 connections * 16 rounds = 512 round-trips must be
    // reduced by >=90% compared to per-I/O EV_DISPATCH (>= 1024 ops).
    const uint64_t total_cl_before_close = loop.stats()->kevent_changelist_ops;
    NET_TEST_CHECK(total_cl_before_close <= static_cast<uint64_t>(kConns * 2 + 4));

    // 2. EV_EOF drain-before-EOF: write 256 bytes + close peer, drain in 32-byte chunks before EOF.
    {
        std::byte payload[256]{};
        for (std::size_t i = 0u; i < sizeof(payload); ++i) {
            payload[i] = static_cast<std::byte>((i * 13u + 7u) & 0xFFu);
        }
        auto wr = drive_task(loop, write_all_coro(clis[0], payload, sizeof(payload)));
        NET_TEST_CHECK(wr.has_value() && *wr == sizeof(payload));
        NET_TEST_CHECK(clis[0].close().has_value());

        std::byte got[256]{};
        std::size_t off = 0u;
        while (off < sizeof(got)) {
            const std::size_t want = (sizeof(got) - off < 32u) ? (sizeof(got) - off) : 32u;
            auto rr = drive_task(loop, read_some(srvs[0], got + off, want));
            NET_TEST_CHECK(rr.has_value() && *rr > 0u);
            off += *rr;
        }
        NET_TEST_CHECK(std::memcmp(got, payload, sizeof(payload)) == 0);
        std::byte eof_buf[8]{};
        auto eof = drive_task(loop, read_some(srvs[0], eof_buf, sizeof(eof_buf)));
        NET_TEST_CHECK(eof.has_value() && *eof == 0u);
    }

    // 3. suspend_read / resume_read preserves cached EV_CLEAR edges with 0 changelist ops.
    {
        const uint64_t cl_susp = loop.stats()->kevent_changelist_ops;
        std::byte rbuf[64]{};
        TaskRunner<cxx::Expected<std::size_t, cxx::Error>> rd_r;
        rd_r.start(read_some(srvs[1], rbuf, sizeof(rbuf)));
        NET_TEST_CHECK(!rd_r.is_done());

        NET_TEST_CHECK(loop.reactor().suspend_read(srvs[1].slot_index(), srvs[1].slot_generation()).has_value());
        std::byte msg[64]{};
        std::memset(msg, 0xA5, sizeof(msg));
        auto wr = drive_task(loop, write_all_coro(clis[1], msg, sizeof(msg)));
        NET_TEST_CHECK(wr.has_value() && *wr == sizeof(msg));
        (void)loop.poll_once(5);
        NET_TEST_CHECK(!rd_r.is_done());

        NET_TEST_CHECK(loop.reactor().resume_read(srvs[1].slot_index(), srvs[1].slot_generation()).has_value());
        while (!rd_r.is_done()) {
            NET_TEST_CHECK(loop.poll_once(5).has_value());
        }
        auto rr = rd_r.take_result();
        NET_TEST_CHECK(rr.has_value() && *rr == sizeof(msg));
        NET_TEST_CHECK(std::memcmp(rbuf, msg, sizeof(msg)) == 0);
        NET_TEST_CHECK(loop.stats()->kevent_changelist_ops == cl_susp);
    }

    for (int i = 0; i < kConns; ++i) {
        if (clis[i].valid()) {
            NET_TEST_CHECK(clis[i].close().has_value());
        }
        if (srvs[i].valid()) {
            NET_TEST_CHECK(srvs[i].close().has_value());
        }
    }
    NET_TEST_CHECK(lres->close().has_value());
    NET_TEST_CHECK(loop.active_fds() == 0u);
    NET_TEST_CHECK(loop.active_ops() == 0u);
    NET_TEST_CHECK(loop.shutdown().has_value());
}
#endif

} // namespace

int main() {
    std::fprintf(stderr, "  [1/13] echo_and_half_close\n");
    {
        NetLoop loop;
        NET_TEST_CHECK(loop.init().has_value());
        test_echo_and_half_close(loop);
        NET_TEST_CHECK(loop.active_fds() == 0u);
        NET_TEST_CHECK(loop.active_ops() == 0u);
        NET_TEST_CHECK(loop.shutdown().has_value());
    }
    std::fprintf(stderr, "  [2/13] fd_aba_and_changelist_burst\n");
    test_fd_aba_and_changelist_burst();
    std::fprintf(stderr, "  [3/13] evfilt_user_wake_coalescing\n");
    test_evfilt_user_wake_coalescing();
    std::fprintf(stderr, "  [4/13] lifetime_c_teardown\n");
    test_lifetime_c_teardown();
    std::fprintf(stderr, "  [5/13] cancelled_or_suspended_no_hup_spin\n");
    test_cancelled_or_suspended_no_hup_spin();
    std::fprintf(stderr, "  [6/13] suspend_read_blocks_during_write_and_hup\n");
    test_suspend_read_blocks_during_write_and_hup();
    std::fprintf(stderr, "  [7/13] ipv6_loopback_echo\n");
    test_ipv6_loopback_echo();
    std::fprintf(stderr, "  [8/13] socket_dtor_deferred_completion_no_uaf\n");
    test_socket_dtor_deferred_completion_no_uaf();
    std::fprintf(stderr, "  [9/13] shutdown_rejects_fd_registration_during_drain\n");
    test_shutdown_rejects_fd_registration_during_drain();
    std::fprintf(stderr, "  [10/13] multithread_request_stop_and_stats_vs_shutdown\n");
    test_multithread_request_stop_and_stats_vs_shutdown();
    std::fprintf(stderr, "  [11/13] large_timeout_ms_no_overflow\n");
    test_large_timeout_ms_no_overflow();
    std::fprintf(stderr, "  [12/13] half_close_saturated_write_no_hup_spin\n");
    test_half_close_saturated_write_no_hup_spin();
#if defined(__linux__)
    std::fprintf(stderr, "  [13/13] epoll_keeps_disarmed_slot_registered\n");
    test_epoll_keeps_disarmed_slot_registered();
#elif defined(__APPLE__) || defined(__FreeBSD__) || defined(__OpenBSD__) || defined(__NetBSD__)
    std::fprintf(stderr, "  [13/13] kqueue_persistent_ev_clear_and_eof_drain\n");
    test_kqueue_persistent_ev_clear_and_eof_drain();
#endif
    std::printf("test_net_kqueue_unit PASS (%s)\n", Reactor::backend_name());
    return 0;
}
