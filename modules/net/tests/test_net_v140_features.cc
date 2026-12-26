#include "test_net_helpers.hpp"

#include <atomic>
#include <chrono>
#include <cstddef>
#include <cstdint>
#include <cstdio>
#include <cstring>
#include <memory>
#include <thread>
#include <vector>

#if defined(__linux__)
#include <linux/futex.h>
#include <sys/syscall.h>
#include <unistd.h>
#endif

using namespace sluice;
using namespace sluice::net;
using namespace sluice::net::test;

namespace {

// Test 1: Persistent EPOLLET | EPOLLRDHUP steady-state epoll_ctl reduction + suspend/resume + RDHUP.
void test_epoll_persistent_et_and_suspend() {
    NetLoop loop;
    NET_TEST_CHECK(loop.init().has_value());

    auto listener_exp = TcpListener::bind(loop, Endpoint::loopback_v4(0u));
    NET_TEST_CHECK(listener_exp.has_value());
    TcpListener listener = std::move(*listener_exp);
    auto ep = listener.local_endpoint();
    NET_TEST_CHECK(ep.has_value());

    constexpr int kRounds = 1000;
    auto srv_fn = [&]() -> cxx::coro::StatusTask {
        auto acc = co_await listener.async_accept();
        if (!acc) {
            co_return acc.error();
        }
        TcpStream s = std::move(*acc);
        std::byte buf[64]{};
        for (int i = 0; i < kRounds; ++i) {
            auto r = co_await s.async_read_exact(cxx::Span<std::byte>(buf, 16u));
            if (!r) {
                co_return r.error();
            }
            auto w = co_await s.async_write_all(cxx::Span<const std::byte>(buf, 16u));
            if (!w) {
                co_return w.error();
            }
        }
        // Test suspend_read + peer write + resume_read + peer EOF (EPOLLRDHUP)
        NET_TEST_CHECK(s.suspend_read().has_value());
        NET_TEST_CHECK(s.resume_read().has_value());
        auto r_last = co_await s.async_read_exact(cxx::Span<std::byte>(buf, 8u));
        if (!r_last) {
            co_return r_last.error();
        }
        auto r_eof = co_await s.async_read(cxx::Span<std::byte>(buf, sizeof(buf)));
        if (!r_eof) {
            co_return r_eof.error();
        }
        NET_TEST_CHECK(*r_eof == 0u);
        co_return cxx::Status::ok();
    };

    auto cli_fn = [&]() -> cxx::coro::StatusTask {
        auto conn = co_await TcpStream::async_connect(loop, *ep);
        if (!conn) {
            co_return conn.error();
        }
        TcpStream c = std::move(*conn);
        std::byte tx[16]{};
        std::byte rx[16]{};
        for (int i = 0; i < kRounds; ++i) {
            std::memset(tx, static_cast<int>(i & 0xFF), sizeof(tx));
            auto w = co_await c.async_write_all(cxx::Span<const std::byte>(tx, 16u));
            if (!w) {
                co_return w.error();
            }
            auto r = co_await c.async_read_exact(cxx::Span<std::byte>(rx, 16u));
            if (!r) {
                co_return r.error();
            }
            NET_TEST_CHECK(std::memcmp(tx, rx, 16u) == 0);
        }
        const std::byte tail[8]{std::byte{1}, std::byte{2}, std::byte{3}, std::byte{4},
                                std::byte{5}, std::byte{6}, std::byte{7}, std::byte{8}};
        auto wt = co_await c.async_write_all(cxx::Span<const std::byte>(tail, 8u));
        if (!wt) {
            co_return wt.error();
        }
        NET_TEST_CHECK(c.shutdown_write().has_value());
        co_return cxx::Status::ok();
    };

    TaskRunner<cxx::Status> srv_runner;
    TaskRunner<cxx::Status> cli_runner;
    srv_runner.start(srv_fn());
    cli_runner.start(cli_fn());

    while (!srv_runner.is_done() || !cli_runner.is_done()) {
        NET_TEST_CHECK(loop.poll_once(5).has_value());
    }
    NET_TEST_CHECK(srv_runner.take_result().has_value());
    NET_TEST_CHECK(cli_runner.take_result().has_value());

    auto st = loop.stats();
    NET_TEST_CHECK(st.has_value());
    if (Reactor::backend_kind() == ReactorBackendKind::epoll) {
        // 1 wake_efd ADD + 1 listener ADD + 2 socket ADDs + 2 socket DELs = 6 total (0 steady-state MOD!)
        NET_TEST_CHECK(st->epoll_ctl_calls <= 8u);
        std::printf("  [PASS] test_epoll_persistent_et_and_suspend (epoll_ctl_calls=%llu for %d rounds)\n",
                    static_cast<unsigned long long>(st->epoll_ctl_calls), kRounds);
    } else {
        std::printf("  [PASS] test_epoll_persistent_et_and_suspend (non-epoll backend=%s)\n",
                    Reactor::backend_name());
    }

    NET_TEST_CHECK(listener.close().has_value());
    NET_TEST_CHECK(loop.shutdown().has_value());
}

// Test 2: Contract A IORING_OP_FUTEX_WAIT probing, non-private enforcement, wakeup, EAGAIN & cancel.
void test_uring_futex_wait() {
    NetLoop loop;
    NET_TEST_CHECK(loop.init().has_value());

    const UringCapabilities caps = loop.reactor().uring_capabilities();

    // Always reject FUTEX2_PRIVATE (0x80) regardless of kernel/backend!
    std::atomic<uint32_t> word{1u};
    IoOpNode bad_op{};
    bad_op.kind = IoOpKind::futex_wait;
    bad_op.buf_ptr = &word;
    bad_op.buf_len = 1u;
    bad_op.flags = static_cast<uint16_t>(kFutex2SizeU32 | 0x80u);
    NET_TEST_CHECK(!loop.reactor().arm_futex_wait(&bad_op));
    NET_TEST_CHECK(bad_op.has_error && bad_op.result_err == cxx::Error::invalid_arg);

#if defined(__linux__)
    if (caps.has_futex_wait) {
        // 2a. EAGAIN when futex word already differs from expected_val
        word.store(3u, std::memory_order_release);
        auto eagain_fn = [&]() -> cxx::coro::StatusTask {
            co_return co_await async_futex_wait(loop, reinterpret_cast<uint32_t*>(&word), 1u);
        };
        auto st_eagain = drive_task(loop, eagain_fn());
        NET_TEST_CHECK(!st_eagain.has_value() && st_eagain.error() == cxx::Error::busy);

        // 2b. Live cross-thread wakeup via non-private FUTEX_WAKE
        word.store(5u, std::memory_order_release);
        std::atomic<bool> armed{false};
        std::thread waker([&]() {
            while (!armed.load(std::memory_order_acquire)) {
                std::this_thread::yield();
            }
            ::usleep(2000);
            word.store(6u, std::memory_order_release);
            (void)::syscall(SYS_futex, reinterpret_cast<uint32_t*>(&word), FUTEX_WAKE, 1,
                            nullptr, nullptr, 0);
        });
        auto wait_fn = [&]() -> cxx::coro::StatusTask {
            armed.store(true, std::memory_order_release);
            co_return co_await async_futex_wait(loop, reinterpret_cast<uint32_t*>(&word), 5u);
        };
        TaskRunner<cxx::Status> wait_runner;
        wait_runner.start(wait_fn());
        while (!wait_runner.is_done()) {
            NET_TEST_CHECK(loop.poll_once(5).has_value());
        }
        waker.join();
        NET_TEST_CHECK(wait_runner.take_result().has_value());

        // 2c. Cancellation via CancelSource
        word.store(9u, std::memory_order_release);
        cxx::coro::CancelSource cs;
        auto cancel_fn = [&]() -> cxx::coro::StatusTask {
            co_return co_await async_futex_wait(
                loop, reinterpret_cast<uint32_t*>(&word), 9u, cs.token());
        };
        TaskRunner<cxx::Status> cancel_runner;
        cancel_runner.start(cancel_fn());
        NET_TEST_CHECK(loop.poll_once(2).has_value());
        (void)cs.request_cancel(cxx::Error::cancelled);
        while (!cancel_runner.is_done()) {
            NET_TEST_CHECK(loop.poll_once(5).has_value());
        }
        cxx::Status cst = cancel_runner.take_result();
        NET_TEST_CHECK(!cst.has_value() && cst.error() == cxx::Error::cancelled);
        std::printf("  [PASS] test_uring_futex_wait (native Linux 6.7+ IORING_OP_FUTEX_WAIT)\n");
    } else
#endif
    {
        // Transparent fallback on <6.7 or non-io_uring backend (also uses `caps` on non-Linux for RB-3)
        NET_TEST_CHECK(!caps.has_futex_wait);
        auto fallback_fn = [&]() -> cxx::coro::StatusTask {
            co_return co_await async_futex_wait(loop, reinterpret_cast<uint32_t*>(&word), 1u);
        };
        auto st = drive_task(loop, fallback_fn());
        NET_TEST_CHECK(!st.has_value() && st.error() == cxx::Error::invalid_arg);
        std::printf("  [PASS] test_uring_futex_wait (fallback path, has_futex_wait=false)\n");
    }

    NET_TEST_CHECK(loop.shutdown().has_value());
}

// Test 3: FIXED_BUF + SEND_ZC + OrderedFrameWriter large-frame pipeline.
struct FixedLargeFrame {
    std::byte*  buf = nullptr;
    std::size_t len = 0u;
    uint16_t    fixed_idx = 0u;

    [[nodiscard]] cxx::Span<const std::byte> wire_bytes() const noexcept {
        return cxx::Span<const std::byte>(buf, len);
    }
    [[nodiscard]] uint16_t fixed_buf_index() const noexcept { return fixed_idx; }
};

struct NoopLargeDeleter {
    void operator()(FixedLargeFrame*) const noexcept {}
};

void test_fixed_buf_send_zc_and_ordered_egress() {
    NetLoop loop;
    NET_TEST_CHECK(loop.init().has_value());

    constexpr std::size_t kFrameBytes = 16384u;
    alignas(64) std::byte slab0[kFrameBytes]{};
    alignas(64) std::byte slab1[kFrameBytes]{};
    std::memset(slab0, 0x33, kFrameBytes);
    std::memset(slab1, 0x77, kFrameBytes);
    IoVec reg_vecs[2] = {
        IoVec{slab0, kFrameBytes},
        IoVec{slab1, kFrameBytes},
    };

    const UringCapabilities caps0 = loop.reactor().uring_capabilities();
    const cxx::Status rst = loop.reactor().register_fixed_buffers(cxx::Span<const IoVec>(reg_vecs, 2u));
    if (caps0.is_io_uring) {
        if (rst.has_value()) {
            const UringCapabilities caps1 = loop.reactor().uring_capabilities();
            NET_TEST_CHECK(caps1.has_fixed_buffers && caps1.fixed_buffer_capacity == 2u);
        }
    } else {
        NET_TEST_CHECK(!rst.has_value() && rst.error() == cxx::Error::invalid_arg);
    }

    auto listener_exp = TcpListener::bind(loop, Endpoint::loopback_v4(0u));
    NET_TEST_CHECK(listener_exp.has_value());
    TcpListener listener = std::move(*listener_exp);
    auto ep = listener.local_endpoint();
    NET_TEST_CHECK(ep.has_value());

    cxx::EngineConfig ecfg{};
    ecfg.compute_threads = 1u;
    auto eng_exp = cxx::Engine::create(ecfg);
    NET_TEST_CHECK(eng_exp.has_value());

    OrderedFrameWriter<FixedLargeFrame, NoopLargeDeleter> writer;
    writer.set_send_zc_threshold(4096u);
    cxx::ManualPullConfig mcfg{};
    mcfg.max_reorder_window = 4u;
    NET_TEST_CHECK(writer.start(*eng_exp, loop, mcfg).has_value());

    FixedLargeFrame f0{slab0, kFrameBytes, 0u};
    FixedLargeFrame f1{slab1, kFrameBytes, 1u};
    // Submit out-of-order (ordinal 1 then 0) to verify ordered egress + SEND_ZC/FIXED_BUF!
    NET_TEST_CHECK(writer.try_submit(1u, std::unique_ptr<FixedLargeFrame, NoopLargeDeleter>(&f1)).has_value());
    NET_TEST_CHECK(writer.try_submit(0u, std::unique_ptr<FixedLargeFrame, NoopLargeDeleter>(&f0)).has_value());
    NET_TEST_CHECK(writer.finish(2u).has_value());

    std::vector<std::byte> rx_buf(2u * kFrameBytes);

    auto srv_fn = [&]() -> cxx::coro::StatusTask {
        auto acc = co_await listener.async_accept();
        if (!acc) {
            co_return acc.error();
        }
        TcpStream s = std::move(*acc);
        auto r = co_await s.async_read_exact(cxx::Span<std::byte>(rx_buf.data(), rx_buf.size()));
        if (!r) {
            co_return r.error();
        }
        co_return cxx::Status::ok();
    };

    auto cli_fn = [&]() -> cxx::coro::StatusTask {
        auto conn = co_await TcpStream::async_connect(loop, *ep);
        if (!conn) {
            co_return conn.error();
        }
        TcpStream c = std::move(*conn);
        co_return co_await writer.run_egress_loop(c, loop);
    };

    TaskRunner<cxx::Status> srv_runner;
    TaskRunner<cxx::Status> cli_runner;
    srv_runner.start(srv_fn());
    cli_runner.start(cli_fn());

    while (!srv_runner.is_done() || !cli_runner.is_done()) {
        NET_TEST_CHECK(loop.poll_once(5).has_value());
    }
    NET_TEST_CHECK(srv_runner.take_result().has_value());
    NET_TEST_CHECK(cli_runner.take_result().has_value());

    NET_TEST_CHECK(std::memcmp(rx_buf.data(), slab0, kFrameBytes) == 0);
    NET_TEST_CHECK(std::memcmp(rx_buf.data() + kFrameBytes, slab1, kFrameBytes) == 0);
    if (caps0.is_io_uring && caps0.has_send_zc) {
        NET_TEST_CHECK(writer.send_zc_flush_count() == 2u);
    }

    NET_TEST_CHECK(writer.close_and_begin_retire().has_value());
    while (!writer.is_retired()) {
        NET_TEST_CHECK(loop.poll_once(5).has_value());
    }
    loop.reactor().unregister_fixed_buffers();
    NET_TEST_CHECK(!loop.reactor().uring_capabilities().has_fixed_buffers);

    NET_TEST_CHECK(listener.close().has_value());
    NET_TEST_CHECK(loop.shutdown().has_value());
    std::printf("  [PASS] test_fixed_buf_send_zc_and_ordered_egress (zc_flushes=%llu)\n",
                static_cast<unsigned long long>(writer.send_zc_flush_count()));
}

// Test 4: UDP recvmmsg/sendmmsg batching + UdpSocket::connect().
void test_udp_batch_and_connect() {
    NetLoop loop;
    NET_TEST_CHECK(loop.init().has_value());

    auto srv_exp = UdpSocket::bind(loop, SocketAddr::loopback_v4(0u));
    auto cli_exp = UdpSocket::bind(loop, SocketAddr::loopback_v4(0u));
    NET_TEST_CHECK(srv_exp.has_value() && cli_exp.has_value());
    UdpSocket srv = std::move(*srv_exp);
    UdpSocket cli = std::move(*cli_exp);

    auto srv_addr = srv.local_addr();
    auto cli_addr = cli.local_addr();
    NET_TEST_CHECK(srv_addr.has_value() && cli_addr.has_value());

    constexpr std::size_t kBatch = 16u;
    std::byte tx_storage[kBatch][32]{};
    UdpBatchPacket tx_pkts[kBatch]{};
    for (std::size_t i = 0u; i < kBatch; ++i) {
        std::memset(tx_storage[i], static_cast<int>(0x10u + i), sizeof(tx_storage[i]));
        tx_pkts[i].data = tx_storage[i];
        tx_pkts[i].len = 32u;
        tx_pkts[i].peer = *srv_addr;
    }
    auto sent = cli.try_send_batch(cxx::Span<const UdpBatchPacket>(tx_pkts, kBatch));
    NET_TEST_CHECK(sent.has_value() && *sent == kBatch);

    std::byte rx_storage[kBatch][64]{};
    UdpBatchPacket rx_pkts[kBatch]{};
    for (std::size_t i = 0u; i < kBatch; ++i) {
        rx_pkts[i].data = rx_storage[i];
        rx_pkts[i].len = 64u;
    }
    std::size_t total_got = 0u;
    for (int tries = 0; tries < 50 && total_got < kBatch; ++tries) {
        auto r = srv.try_recv_batch(cxx::Span<UdpBatchPacket>(rx_pkts + total_got, kBatch - total_got));
        if (r.has_value()) {
            total_got += *r;
        } else {
            NET_TEST_CHECK(r.error() == cxx::Error::busy);
            NET_TEST_CHECK(loop.poll_once(2).has_value());
        }
    }
    NET_TEST_CHECK(total_got == kBatch);
    for (std::size_t i = 0u; i < kBatch; ++i) {
        NET_TEST_CHECK(rx_pkts[i].len == 32u && !rx_pkts[i].truncated);
        NET_TEST_CHECK(rx_pkts[i].peer == *cli_addr);
        NET_TEST_CHECK(std::memcmp(rx_pkts[i].data, tx_storage[i], 32u) == 0);
    }

    // Connected UDP socket + sendmmsg without explicit peer addr
    NET_TEST_CHECK(cli.connect(*srv_addr).has_value());
    for (std::size_t i = 0u; i < 4u; ++i) {
        tx_pkts[i].peer = SocketAddr{}; // Unset -> uses connected peer
    }
    auto sent2 = cli.try_send_batch(cxx::Span<const UdpBatchPacket>(tx_pkts, 4u));
    NET_TEST_CHECK(sent2.has_value() && *sent2 == 4u);

    std::size_t got2 = 0u;
    for (std::size_t i = 0u; i < 4u; ++i) {
        rx_pkts[i].len = 64u;
    }
    for (int tries = 0; tries < 50 && got2 < 4u; ++tries) {
        auto r = srv.try_recv_batch(cxx::Span<UdpBatchPacket>(rx_pkts + got2, 4u - got2));
        if (r.has_value()) {
            got2 += *r;
        } else {
            NET_TEST_CHECK(r.error() == cxx::Error::busy);
            NET_TEST_CHECK(loop.poll_once(2).has_value());
        }
    }
    NET_TEST_CHECK(got2 == 4u);

    NET_TEST_CHECK(cli.close().has_value());
    NET_TEST_CHECK(srv.close().has_value());
    NET_TEST_CHECK(loop.shutdown().has_value());
    std::printf("  [PASS] test_udp_batch_and_connect\n");
}

// Test 5: ListenOptions::iocp_accept_depth > 1 smoke test.
void test_listen_options_accept_depth() {
    NetLoop loop;
    NET_TEST_CHECK(loop.init().has_value());

    ListenOptions lopts{};
    lopts.iocp_accept_depth = 4u;
    auto listener_exp = TcpListener::bind(loop, Endpoint::loopback_v4(0u), lopts);
    NET_TEST_CHECK(listener_exp.has_value());
    TcpListener listener = std::move(*listener_exp);
    auto ep = listener.local_endpoint();
    NET_TEST_CHECK(ep.has_value());

    auto srv_fn = [&]() -> cxx::coro::StatusTask {
        for (int i = 0; i < 4; ++i) {
            auto acc = co_await listener.async_accept();
            if (!acc) {
                co_return acc.error();
            }
            NET_TEST_CHECK(acc->close().has_value());
        }
        co_return cxx::Status::ok();
    };

    auto cli_fn = [&]() -> cxx::coro::StatusTask {
        for (int i = 0; i < 4; ++i) {
            auto conn = co_await TcpStream::async_connect(loop, *ep);
            if (!conn) {
                co_return conn.error();
            }
            NET_TEST_CHECK(conn->close().has_value());
        }
        co_return cxx::Status::ok();
    };

    TaskRunner<cxx::Status> srv_runner;
    TaskRunner<cxx::Status> cli_runner;
    srv_runner.start(srv_fn());
    cli_runner.start(cli_fn());

    while (!srv_runner.is_done() || !cli_runner.is_done()) {
        NET_TEST_CHECK(loop.poll_once(5).has_value());
    }
    NET_TEST_CHECK(srv_runner.take_result().has_value());
    NET_TEST_CHECK(cli_runner.take_result().has_value());

    NET_TEST_CHECK(listener.close().has_value());
    NET_TEST_CHECK(loop.drain_until_idle(2000).has_value());
    NET_TEST_CHECK(loop.shutdown().has_value());
    std::printf("  [PASS] test_listen_options_accept_depth\n");
}

// Test 6 (RB-1 regression): Cancel in-flight FIXED_BUF SEND_ZC op, then immediately call
// unregister_fixed_buffers() before poll_once() — must drain cancel_queue and never deadlock.
void test_fixed_buf_cancel_unregister_no_deadlock() {
    NetLoop loop;
    NET_TEST_CHECK(loop.init().has_value());

    const UringCapabilities caps0 = loop.reactor().uring_capabilities();
    if (!caps0.is_io_uring) {
        NET_TEST_CHECK(loop.shutdown().has_value());
        std::printf("  [PASS] test_fixed_buf_cancel_unregister_no_deadlock (non-io_uring skipped)\n");
        return;
    }

    constexpr std::size_t kBufBytes = 16384u;
    alignas(64) std::byte slab[kBufBytes]{};
    std::memset(slab, 0x42, kBufBytes);
    IoVec reg_vec[1] = {IoVec{slab, kBufBytes}};
    const cxx::Status rst = loop.reactor().register_fixed_buffers(cxx::Span<const IoVec>(reg_vec, 1u));
    if (!rst.has_value()) {
        NET_TEST_CHECK(loop.shutdown().has_value());
        std::printf("  [PASS] test_fixed_buf_cancel_unregister_no_deadlock (register_fixed_buffers unavailable)\n");
        return;
    }

    auto listener_exp = TcpListener::bind(loop, Endpoint::loopback_v4(0u));
    NET_TEST_CHECK(listener_exp.has_value());
    TcpListener listener = std::move(*listener_exp);
    auto ep = listener.local_endpoint();
    NET_TEST_CHECK(ep.has_value());

    TcpStream srv;
    TcpStream cli;
    auto acc_fn = [&]() -> cxx::coro::StatusTask {
        auto acc = co_await listener.async_accept();
        if (!acc) {
            co_return acc.error();
        }
        srv = std::move(*acc);
        co_return cxx::Status::ok();
    };
    auto con_fn = [&]() -> cxx::coro::StatusTask {
        auto c = co_await TcpStream::async_connect(loop, *ep);
        if (!c) {
            co_return c.error();
        }
        cli = std::move(*c);
        co_return cxx::Status::ok();
    };
    TaskRunner<cxx::Status> acc_r;
    TaskRunner<cxx::Status> con_r;
    acc_r.start(acc_fn());
    con_r.start(con_fn());
    while (!acc_r.is_done() || !con_r.is_done()) {
        NET_TEST_CHECK(loop.poll_once(5).has_value());
    }
    NET_TEST_CHECK(acc_r.take_result().has_value() && con_r.take_result().has_value());

    // Shrink buffers & saturate send buffer so async_write_zc_fixed stays in flight.
    int32_t os_err = 0;
    (void)SocketApi::set_sndbuf(cli.native_fd(), 4096, os_err);
    (void)SocketApi::set_rcvbuf(srv.native_fd(), 4096, os_err);
    for (int i = 0; i < 1024; ++i) {
        auto tw = cli.try_write(cxx::Span<const std::byte>(slab, kBufBytes));
        if (!tw.has_value() && tw.error() == cxx::Error::busy) {
            break;
        }
    }

    cxx::coro::CancelSource cs;
    auto zc_fn = [&]() -> cxx::coro::ExpectedTask<std::size_t> {
        co_return co_await async_write_zc_fixed(
            cli, cxx::Span<const std::byte>(slab, kBufBytes), 0u, cs.token());
    };
    TaskRunner<cxx::Expected<std::size_t, cxx::Error>> zc_r;
    zc_r.start(zc_fn());

    // Cancel BEFORE poll_once() consumes cancel_head_, then immediately unregister_fixed_buffers()!
    (void)cs.request_cancel(cxx::Error::cancelled);
    loop.reactor().unregister_fixed_buffers();
    NET_TEST_CHECK(!loop.reactor().uring_capabilities().has_fixed_buffers);

    while (!zc_r.is_done()) {
        NET_TEST_CHECK(loop.poll_once(5).has_value());
    }
    (void)zc_r.take_result();

    NET_TEST_CHECK(cli.close().has_value());
    NET_TEST_CHECK(srv.close().has_value());
    NET_TEST_CHECK(listener.close().has_value());
    NET_TEST_CHECK(loop.drain_until_idle(2000).has_value());
    NET_TEST_CHECK(loop.shutdown().has_value());
    std::printf("  [PASS] test_fixed_buf_cancel_unregister_no_deadlock\n");
}

// Test 7 (RB-5 regression): Connected UDP socket receiving transient ICMP ECONNREFUSED (EPOLLERR)
// must NOT permanently latch kEdgeRdhup or cause 100% CPU livelock on subsequent async_wait_readable().
void test_connected_udp_epollerr_no_livelock() {
    NetLoop loop;
    NET_TEST_CHECK(loop.init().has_value());

    // Reserve an unused loopback port by binding and immediately closing a temporary UDP socket.
    SocketAddr closed_peer{};
    {
        auto tmp_exp = UdpSocket::bind(loop, SocketAddr::loopback_v4(0u));
        NET_TEST_CHECK(tmp_exp.has_value());
        auto addr_exp = tmp_exp->local_addr();
        NET_TEST_CHECK(addr_exp.has_value());
        closed_peer = *addr_exp;
        NET_TEST_CHECK(tmp_exp->close().has_value());
    }

    auto cli_exp = UdpSocket::bind(loop, SocketAddr::loopback_v4(0u));
    NET_TEST_CHECK(cli_exp.has_value());
    UdpSocket cli = std::move(*cli_exp);
    NET_TEST_CHECK(cli.connect(closed_peer).has_value());

    // Trigger ICMP Port Unreachable -> EPOLLERR on connected UDP socket.
    std::byte payload[8]{std::byte{1}, std::byte{2}, std::byte{3}, std::byte{4},
                         std::byte{5}, std::byte{6}, std::byte{7}, std::byte{8}};
    UdpBatchPacket tx{};
    tx.data = payload;
    tx.len = sizeof(payload);
    (void)cli.try_send_batch(cxx::Span<const UdpBatchPacket>(&tx, 1u));

    // Poll briefly so kernel delivers EPOLLERR into the reactor, then consume the queued error.
    NET_TEST_CHECK(loop.poll_once(10).has_value());
    std::byte rx_buf[16]{};
    UdpBatchPacket rx{};
    rx.data = rx_buf;
    rx.len = sizeof(rx_buf);
    for (int i = 0; i < 4; ++i) {
        auto r = cli.try_recv_batch(cxx::Span<UdpBatchPacket>(&rx, 1u));
        if (!r.has_value() && r.error() == cxx::Error::busy) {
            break;
        }
    }

    // Now arm async_wait_readable() and verify poll_once(25) actually sleeps (>= 10ms) instead of spinning!
    cxx::coro::CancelSource cs;
    auto wait_fn = [&]() -> cxx::coro::StatusTask {
        co_return co_await cli.async_wait_readable(cs.token());
    };
    TaskRunner<cxx::Status> wait_r;
    wait_r.start(wait_fn());
    NET_TEST_CHECK(!wait_r.is_done());

    const auto t0 = std::chrono::steady_clock::now();
    auto p = loop.poll_once(25);
    const auto elapsed_ms = std::chrono::duration_cast<std::chrono::milliseconds>(
        std::chrono::steady_clock::now() - t0).count();
    NET_TEST_CHECK(p.has_value());
    NET_TEST_CHECK(elapsed_ms >= 10);
    NET_TEST_CHECK(!wait_r.is_done());

    (void)cs.request_cancel(cxx::Error::cancelled);
    while (!wait_r.is_done()) {
        NET_TEST_CHECK(loop.poll_once(5).has_value());
    }
    auto wr = wait_r.take_result();
    NET_TEST_CHECK(!wr.has_value() && wr.error() == cxx::Error::cancelled);

    NET_TEST_CHECK(cli.close().has_value());
    NET_TEST_CHECK(loop.drain_until_idle(2000).has_value());
    NET_TEST_CHECK(loop.shutdown().has_value());
    std::printf("  [PASS] test_connected_udp_epollerr_no_livelock (elapsed=%lldms)\n",
                static_cast<long long>(elapsed_ms));
}

// Test 8 (v1.6.0 W1-NET-PARITY): Win32 IOCP dense wait_writable active table stress at max_fds=16384.
// Exercises O(wait_writable_count) polling and swap-remove invariants across arm, cancel-first,
// close-middle, and complete-remaining paths.
void test_iocp_wait_writable_dense_active_table() {
    NetLoopConfig cfg{};
    cfg.max_fds = 16384u;

    NetLoop loop;
    NET_TEST_CHECK(loop.init(cfg).has_value());

    auto listener_exp = TcpListener::bind(loop, Endpoint::loopback_v4(0u));
    NET_TEST_CHECK(listener_exp.has_value());
    TcpListener listener = std::move(*listener_exp);
    auto ep = listener.local_endpoint();
    NET_TEST_CHECK(ep.has_value());

    constexpr std::size_t kPairs = 6u;
    TcpStream srvs[kPairs]{};
    TcpStream clis[kPairs]{};
    std::size_t filled[kPairs]{};

    for (std::size_t i = 0u; i < kPairs; ++i) {
        auto acc_fn = [&]() -> cxx::coro::ExpectedTask<TcpStream> {
            co_return co_await listener.async_accept();
        };
        auto con_fn = [&]() -> cxx::coro::ExpectedTask<TcpStream> {
            co_return co_await TcpStream::async_connect(loop, *ep);
        };
        TaskRunner<cxx::Expected<TcpStream, cxx::Error>> acc_r;
        TaskRunner<cxx::Expected<TcpStream, cxx::Error>> con_r;
        acc_r.start(acc_fn());
        con_r.start(con_fn());
        while (!acc_r.is_done() || !con_r.is_done()) {
            NET_TEST_CHECK(loop.poll_once(5).has_value());
        }
        auto sr = acc_r.take_result();
        auto cr = con_r.take_result();
        NET_TEST_CHECK(sr.has_value() && cr.has_value());
        srvs[i] = std::move(*sr);
        clis[i] = std::move(*cr);
        (void)srvs[i].set_sndbuf(16384);
        (void)clis[i].set_rcvbuf(16384);
    }

    // Saturate send buffers on all pairs so async_wait_writable arms into the active table.
    static const std::byte kFill[16384]{};
    for (std::size_t i = 0u; i < kPairs; ++i) {
        bool hit_busy = false;
        for (int tries = 0; tries < 4096; ++tries) {
            auto wr = srvs[i].try_write(cxx::Span<const std::byte>(kFill, sizeof(kFill)));
            if (wr.has_value()) {
                filled[i] += *wr;
                continue;
            }
            if (wr.error() == cxx::Error::busy) {
                hit_busy = true;
                break;
            }
            NET_TEST_CHECK(false);
        }
        NET_TEST_CHECK(hit_busy);
    }

    cxx::coro::CancelSource csrcs[kPairs]{};
    TaskRunner<cxx::Status> ww_tasks[kPairs]{};
    for (std::size_t i = 0u; i < kPairs; ++i) {
        auto ww_fn = [&, i]() -> cxx::coro::StatusTask {
            co_return co_await srvs[i].async_wait_writable(csrcs[i].token());
        };
        ww_tasks[i].start(ww_fn());
    }

    // Poll 200 times with max_fds=16384 and <=6 active wait_writable entries:
    // O(wait_writable_count) stays fast even at 16K slot capacity.
    for (int p = 0; p < 200; ++p) {
        NET_TEST_CHECK(loop.poll_once(0).has_value());
    }

    // 1. Cancel slot 0 (front of dense active array -> swap-remove with last).
    (void)csrcs[0].request_cancel(cxx::Error::cancelled);
    while (!ww_tasks[0].is_done()) {
        NET_TEST_CHECK(loop.poll_once(5).has_value());
    }
    auto r0 = ww_tasks[0].take_result();
    NET_TEST_CHECK(r0.has_value() || r0.error() == cxx::Error::cancelled);

    // 2. Close middle socket (index 2) while armed -> backend_close_fd swap-remove.
    NET_TEST_CHECK(srvs[2].close().has_value());
    while (!ww_tasks[2].is_done()) {
        NET_TEST_CHECK(loop.poll_once(5).has_value());
    }
    auto r2 = ww_tasks[2].take_result();
    NET_TEST_CHECK(r2.has_value() || r2.error() == cxx::Error::cancelled);

    // 3. Cancel index 4 (another swap-remove).
    (void)csrcs[4].request_cancel(cxx::Error::cancelled);
    while (!ww_tasks[4].is_done()) {
        NET_TEST_CHECK(loop.poll_once(5).has_value());
    }
    auto r4 = ww_tasks[4].take_result();
    NET_TEST_CHECK(r4.has_value() || r4.error() == cxx::Error::cancelled);

    // 4. Drain peers for remaining active wait_writable streams (1, 3, 5) -> normal completions.
    std::byte sink[32768]{};
    for (int round = 0; round < 2000; ++round) {
        bool all_done = ww_tasks[1].is_done() && ww_tasks[3].is_done() && ww_tasks[5].is_done();
        if (all_done) {
            break;
        }
        for (const std::size_t idx : {std::size_t{1u}, std::size_t{3u}, std::size_t{5u}}) {
            for (;;) {
                auto rd = clis[idx].try_read(cxx::Span<std::byte>(sink, sizeof(sink)));
                if (!rd.has_value() || *rd == 0u) {
                    break;
                }
            }
        }
        NET_TEST_CHECK(loop.poll_once(2).has_value());
    }
    for (const std::size_t idx : {std::size_t{1u}, std::size_t{3u}, std::size_t{5u}}) {
        NET_TEST_CHECK(ww_tasks[idx].is_done());
        NET_TEST_CHECK(ww_tasks[idx].take_result().has_value());
    }

    for (std::size_t i = 0u; i < kPairs; ++i) {
        if (clis[i].valid()) {
            NET_TEST_CHECK(clis[i].close().has_value());
        }
        if (srvs[i].valid()) {
            NET_TEST_CHECK(srvs[i].close().has_value());
        }
    }
    NET_TEST_CHECK(listener.close().has_value());
    NET_TEST_CHECK(loop.drain_until_idle(2000).has_value());
    NET_TEST_CHECK(loop.active_fds() == 0u);
    NET_TEST_CHECK(loop.active_ops() == 0u);
    NET_TEST_CHECK(loop.shutdown().has_value());
    std::printf("  [PASS] test_iocp_wait_writable_dense_active_table (max_fds=16384)\n");
}

} // namespace

int main() {
    std::printf("Running test_net_v140_features (backend=%s)...\n", Reactor::backend_name());
    test_epoll_persistent_et_and_suspend();
    test_uring_futex_wait();
    test_fixed_buf_send_zc_and_ordered_egress();
    test_udp_batch_and_connect();
    test_listen_options_accept_depth();
    test_fixed_buf_cancel_unregister_no_deadlock();
    test_connected_udp_epollerr_no_livelock();
    test_iocp_wait_writable_dense_active_table();
    std::printf("PASS: test_net_v140_features\n");
    return 0;
}
