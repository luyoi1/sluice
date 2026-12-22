#include "test_net_helpers.hpp"

#include <array>
#include <atomic>
#include <chrono>
#include <cstddef>
#include <cstdint>
#include <cstdio>
#include <cstring>
#include <memory>
#include <mutex>
#include <thread>
#include <vector>

#if defined(_WIN32)
#  ifndef WIN32_LEAN_AND_MEAN
#    define WIN32_LEAN_AND_MEAN
#  endif
#  ifndef NOMINMAX
#    define NOMINMAX
#  endif
#  include <windows.h>
#endif

namespace {

using namespace sluice;
using namespace sluice::net;
using namespace sluice::net::test;

cxx::coro::ExpectedTask<TcpStream> accept_one(TcpListener& l, cxx::coro::CancelToken tok = {}) noexcept {
    co_return co_await l.async_accept(tok);
}

cxx::coro::ExpectedTask<TcpStream> connect_one(NetLoop& loop, Endpoint ep, cxx::coro::CancelToken tok = {}) noexcept {
    co_return co_await TcpStream::async_connect(loop, ep, tok);
}

cxx::coro::ExpectedTask<std::size_t> read_one(TcpStream& s, std::byte* b, std::size_t n,
                                              cxx::coro::CancelToken tok) noexcept {
    co_return co_await s.async_read(cxx::Span<std::byte>(b, n), tok);
}

cxx::coro::ExpectedTask<std::size_t> write_one(TcpStream& s, const std::byte* b, std::size_t n,
                                               cxx::coro::CancelToken tok) noexcept {
    co_return co_await s.async_write(cxx::Span<const std::byte>(b, n), tok);
}

cxx::coro::ExpectedTask<std::size_t> writev_all_coro(TcpStream& s, cxx::Span<const IoVec> iovs) noexcept {
    co_return co_await s.async_writev_all(iovs);
}

cxx::coro::ExpectedTask<std::size_t> read_exact_coro(TcpStream& s, std::byte* b, std::size_t n) noexcept {
    co_return co_await s.async_read_exact(cxx::Span<std::byte>(b, n));
}

cxx::coro::ExpectedTask<UdpRecvResult> recv_from_one(UdpSocket& s, std::byte* b, std::size_t n,
                                                     cxx::coro::CancelToken tok) noexcept {
    co_return co_await s.async_recv_from(cxx::Span<std::byte>(b, n), tok);
}

cxx::coro::StatusTask wait_readable_one(TcpStream& s, cxx::coro::CancelToken tok) noexcept {
    co_return co_await s.async_wait_readable(tok);
}

cxx::coro::StatusTask udp_wait_readable_one(UdpSocket& s, cxx::coro::CancelToken tok) noexcept {
    co_return co_await s.async_wait_readable(tok);
}

void establish_pair(NetLoop& loop, TcpListener& l, Endpoint ep,
                    TcpStream& out_srv, TcpStream& out_cli) noexcept {
    TaskRunner<cxx::Expected<TcpStream, cxx::Error>> acc;
    TaskRunner<cxx::Expected<TcpStream, cxx::Error>> con;
    acc.start(accept_one(l));
    con.start(connect_one(loop, ep));
    while (!acc.is_done() || !con.is_done()) {
        NET_TEST_CHECK(loop.poll_once(10).has_value());
    }
    auto sr = acc.take_result();
    auto cr = con.take_result();
    NET_TEST_CHECK(sr.has_value() && cr.has_value());
    out_srv = std::move(*sr);
    out_cli = std::move(*cr);
}

void test_concurrent_cancel_read_write_udp() noexcept {
    constexpr int kPairs = 16;
    constexpr int kCycles = 120;

    NetLoop loop;
    NET_TEST_CHECK(loop.init().has_value());

    auto listener = TcpListener::bind(loop, Endpoint::loopback_v4(0u));
    NET_TEST_CHECK(listener.has_value());
    auto ep = listener->local_endpoint();
    NET_TEST_CHECK(ep.has_value());

    TcpStream srv[kPairs]{};
    TcpStream cli[kPairs]{};
    UdpSocket udp[kPairs]{};
    for (int i = 0; i < kPairs; ++i) {
        establish_pair(loop, *listener, *ep, srv[i], cli[i]);
        auto u = UdpSocket::bind(loop, SocketAddr::loopback_v4(0u));
        NET_TEST_CHECK(u.has_value());
        udp[i] = std::move(*u);
    }

    std::atomic<bool> stop{false};
    std::mutex src_mu;
    cxx::coro::CancelSource* active_sources[kPairs * 2]{};

    std::thread cancellers[4];
    for (int t = 0; t < 4; ++t) {
        cancellers[t] = std::thread([&, t]() {
            uint64_t seed = 0x9E3779B97F4A7C15ULL ^ static_cast<uint64_t>(t + 1);
            auto next_rand = [&seed]() -> uint64_t {
                seed ^= seed << 13;
                seed ^= seed >> 7;
                seed ^= seed << 17;
                return seed;
            };
            while (!stop.load(std::memory_order_acquire)) {
                const int idx = static_cast<int>(next_rand() % (kPairs * 2));
                {
                    std::lock_guard<std::mutex> lk(src_mu);
                    if (active_sources[idx] != nullptr) {
                        (void)active_sources[idx]->request_cancel(cxx::Error::cancelled);
                    }
                }
                if ((next_rand() & 7u) == 0u) {
                    std::this_thread::yield();
                }
            }
        });
    }

    std::byte rx_bufs[kPairs][64]{};
    std::byte udp_bufs[kPairs][64]{};

    for (int c = 0; c < kCycles; ++c) {
        cxx::coro::CancelSource sources[kPairs * 2]{};
        TaskRunner<cxx::Expected<std::size_t, cxx::Error>> tcp_tasks[kPairs];
        TaskRunner<cxx::Expected<UdpRecvResult, cxx::Error>> udp_tasks[kPairs];

        for (int i = 0; i < kPairs; ++i) {
            tcp_tasks[i].start(read_one(srv[i], rx_bufs[i], sizeof(rx_bufs[i]), sources[i].token()));
            udp_tasks[i].start(recv_from_one(udp[i], udp_bufs[i], sizeof(udp_bufs[i]), sources[kPairs + i].token()));
        }
        {
            std::lock_guard<std::mutex> lk(src_mu);
            for (int i = 0; i < kPairs * 2; ++i) {
                active_sources[i] = &sources[i];
            }
        }

        // Occasionally race a real peer send against cancellation.
        if ((c % 3) == 0) {
            const char ping[] = "race";
            for (int i = 0; i < kPairs; i += 2) {
                (void)cli[i].try_write(cxx::Span<const std::byte>(
                    reinterpret_cast<const std::byte*>(ping), 4u));
            }
        }

        int spins = 0;
        for (;;) {
            bool all_done = true;
            for (int i = 0; i < kPairs; ++i) {
                if (!tcp_tasks[i].is_done() || !udp_tasks[i].is_done()) {
                    all_done = false;
                }
            }
            if (all_done) {
                break;
            }
            NET_TEST_CHECK(loop.poll_once(2).has_value());
            if (++spins > 50) {
                for (int i = 0; i < kPairs * 2; ++i) {
                    (void)sources[i].request_cancel(cxx::Error::cancelled);
                }
            }
        }

        {
            std::lock_guard<std::mutex> lk(src_mu);
            for (int i = 0; i < kPairs * 2; ++i) {
                active_sources[i] = nullptr;
            }
        }
        for (int i = 0; i < kPairs; ++i) {
            (void)tcp_tasks[i].take_result();
            (void)udp_tasks[i].take_result();
        }
        NET_TEST_CHECK(loop.active_ops() == 0u);
    }

    stop.store(true, std::memory_order_release);
    for (auto& th : cancellers) {
        th.join();
    }

    for (int i = 0; i < kPairs; ++i) {
        NET_TEST_CHECK(srv[i].close().has_value());
        NET_TEST_CHECK(cli[i].close().has_value());
        NET_TEST_CHECK(udp[i].close().has_value());
    }
    NET_TEST_CHECK(listener->close().has_value());
    NET_TEST_CHECK(loop.shutdown().has_value());
}

void test_abrupt_close_full_duplex_inflight() noexcept {
    NetLoop loop;
    NET_TEST_CHECK(loop.init().has_value());

    auto listener = TcpListener::bind(loop, Endpoint::loopback_v4(0u));
    NET_TEST_CHECK(listener.has_value());
    auto ep = listener->local_endpoint();
    NET_TEST_CHECK(ep.has_value());

    static std::byte big_tx[131072]{};
    std::memset(big_tx, 0x5A, sizeof(big_tx));
    std::byte rx_buf[128]{};

    for (int iter = 0; iter < 100; ++iter) {
        TcpStream srv, cli;
        establish_pair(loop, *listener, *ep, srv, cli);
        (void)srv.set_sndbuf(4096);
        (void)cli.set_rcvbuf(4096);

        // Fill kernel send buffer until write blocks.
        for (int k = 0; k < 64; ++k) {
            auto wr = srv.try_write(cxx::Span<const std::byte>(big_tx, 8192u));
            if (!wr.has_value()) {
                break;
            }
        }

        cxx::coro::CancelSource rcs;
        cxx::coro::CancelSource wcs;
        TaskRunner<cxx::Expected<std::size_t, cxx::Error>> rt;
        TaskRunner<cxx::Expected<std::size_t, cxx::Error>> wt;
        rt.start(read_one(srv, rx_buf, sizeof(rx_buf), rcs.token()));
        wt.start(write_one(srv, big_tx, sizeof(big_tx), wcs.token()));

        // Fire concurrent cross-thread cancel while abruptly closing srv.
        std::thread cancel_thr([&]() {
            (void)rcs.request_cancel(cxx::Error::cancelled);
            (void)wcs.request_cancel(cxx::Error::cancelled);
        });
        NET_TEST_CHECK(srv.close().has_value());
        cancel_thr.join();

        while (!rt.is_done() || !wt.is_done()) {
            NET_TEST_CHECK(loop.poll_once(10).has_value());
        }
        auto rres = rt.take_result();
        auto wres = wt.take_result();
        NET_TEST_CHECK(rres.has_value() || rres.error() == cxx::Error::cancelled);
        NET_TEST_CHECK(wres.has_value() || wres.error() == cxx::Error::cancelled);
        NET_TEST_CHECK(cli.close().has_value());
        NET_TEST_CHECK(loop.active_ops() == 0u);
        NET_TEST_CHECK(!loop.reactor().has_draining_slots());
    }

    NET_TEST_CHECK(listener->close().has_value());
    NET_TEST_CHECK(loop.shutdown().has_value());
}

void test_accept_cancel_vs_connect_race() noexcept {
    NetLoop loop;
    NET_TEST_CHECK(loop.init().has_value());

    auto listener = TcpListener::bind(loop, Endpoint::loopback_v4(0u));
    NET_TEST_CHECK(listener.has_value());
    auto ep = listener->local_endpoint();
    NET_TEST_CHECK(ep.has_value());

    for (int i = 0; i < 200; ++i) {
        cxx::coro::CancelSource cs;
        TaskRunner<cxx::Expected<TcpStream, cxx::Error>> acc;
        acc.start(accept_one(*listener, cs.token()));

        TaskRunner<cxx::Expected<TcpStream, cxx::Error>> con;
        con.start(connect_one(loop, *ep));

        // Cancel accept right as connect races in.
        std::thread thr([&]() {
            (void)cs.request_cancel(cxx::Error::cancelled);
        });

        while (!acc.is_done() || !con.is_done()) {
            NET_TEST_CHECK(loop.poll_once(5).has_value());
        }
        thr.join();

        auto ar = acc.take_result();
        auto cr = con.take_result();
        if (ar.has_value()) {
            NET_TEST_CHECK(ar->close().has_value());
        }
        if (cr.has_value()) {
            NET_TEST_CHECK(cr->close().has_value());
        }
        NET_TEST_CHECK(loop.active_ops() == 0u);
    }

    NET_TEST_CHECK(listener->close().has_value());
    NET_TEST_CHECK(loop.shutdown().has_value());
}

void test_connect_cancel_and_close() noexcept {
    NetLoop loop;
    NET_TEST_CHECK(loop.init().has_value());

    // Bind & close an ephemeral port so connect attempts hit refused/cancelled cleanly.
    auto tmp = TcpListener::bind(loop, Endpoint::loopback_v4(0u));
    NET_TEST_CHECK(tmp.has_value());
    auto ep = tmp->local_endpoint();
    NET_TEST_CHECK(ep.has_value());
    NET_TEST_CHECK(tmp->close().has_value());

    for (int i = 0; i < 60; ++i) {
        cxx::coro::CancelSource cs;
        TaskRunner<cxx::Expected<TcpStream, cxx::Error>> con;
        con.start(connect_one(loop, *ep, cs.token()));
        if (i >= 2) {
            // Cancel in-flight ConnectEx (avoid 2s/iter Windows TCP SYN retry backoff).
            (void)cs.request_cancel(cxx::Error::cancelled);
        }
        while (!con.is_done()) {
            NET_TEST_CHECK(loop.poll_once(10).has_value());
        }
        auto cr = con.take_result();
        if (cr.has_value()) {
            NET_TEST_CHECK(cr->close().has_value());
        }
        NET_TEST_CHECK(loop.active_ops() == 0u);
    }

    NET_TEST_CHECK(loop.shutdown().has_value());
}

void test_mid_op_suspend_resume_read() noexcept {
    NetLoop loop;
    NET_TEST_CHECK(loop.init().has_value());

    auto listener = TcpListener::bind(loop, Endpoint::loopback_v4(0u));
    NET_TEST_CHECK(listener.has_value());
    auto ep = listener->local_endpoint();
    NET_TEST_CHECK(ep.has_value());

    TcpStream srv, cli;
    establish_pair(loop, *listener, *ep, srv, cli);

    std::byte rx[32]{};
    cxx::coro::CancelSource cs;
    TaskRunner<cxx::Expected<std::size_t, cxx::Error>> rt;
    rt.start(read_one(srv, rx, sizeof(rx), cs.token()));
    NET_TEST_CHECK(!rt.is_done());

    NET_TEST_CHECK(srv.suspend_read().has_value());
    NET_TEST_CHECK(loop.poll_once(5).has_value());

    const char msg[] = "after-resume-ok";
    constexpr std::size_t kLen = sizeof(msg) - 1u;
    auto w = cli.try_write(cxx::Span<const std::byte>(
        reinterpret_cast<const std::byte*>(msg), kLen));
    NET_TEST_CHECK(w.has_value() && *w == kLen);
    NET_TEST_CHECK(loop.poll_once(10).has_value());
    NET_TEST_CHECK(!rt.is_done());

    NET_TEST_CHECK(srv.resume_read().has_value());
    while (!rt.is_done()) {
        NET_TEST_CHECK(loop.poll_once(10).has_value());
    }
    auto rr = rt.take_result();
    NET_TEST_CHECK(rr.has_value() && *rr == kLen);
    NET_TEST_CHECK(std::memcmp(rx, msg, kLen) == 0);

    NET_TEST_CHECK(cli.close().has_value());
    NET_TEST_CHECK(srv.close().has_value());
    NET_TEST_CHECK(listener->close().has_value());
    NET_TEST_CHECK(loop.shutdown().has_value());
}

void test_saturated_writev_all() noexcept {
    NetLoop loop;
    NET_TEST_CHECK(loop.init().has_value());

    auto listener = TcpListener::bind(loop, Endpoint::loopback_v4(0u));
    NET_TEST_CHECK(listener.has_value());
    auto ep = listener->local_endpoint();
    NET_TEST_CHECK(ep.has_value());

    TcpStream srv, cli;
    establish_pair(loop, *listener, *ep, srv, cli);
    (void)cli.set_sndbuf(4096);
    (void)srv.set_rcvbuf(4096);

    constexpr std::size_t kChunk = 8192u;
    constexpr std::size_t kTotal = kChunk * kMaxIoVecs; // 64 KiB
    static std::byte frags[kMaxIoVecs][kChunk]{};
    static std::byte expected[kTotal]{};
    static std::byte received[kTotal]{};
    IoVec iovs[kMaxIoVecs]{};

    for (std::size_t i = 0u; i < kMaxIoVecs; ++i) {
        const std::byte fill = static_cast<std::byte>(0x30u + i);
        std::memset(frags[i], static_cast<int>(fill), kChunk);
        std::memset(expected + (i * kChunk), static_cast<int>(fill), kChunk);
        iovs[i].base = frags[i];
        iovs[i].len = kChunk;
    }

    TaskRunner<cxx::Expected<std::size_t, cxx::Error>> wt;
    TaskRunner<cxx::Expected<std::size_t, cxx::Error>> rt;
    wt.start(writev_all_coro(cli, cxx::Span<const IoVec>(iovs, kMaxIoVecs)));
    rt.start(read_exact_coro(srv, received, kTotal));

    while (!wt.is_done() || !rt.is_done()) {
        NET_TEST_CHECK(loop.poll_once(10).has_value());
    }
    auto wr = wt.take_result();
    auto rr = rt.take_result();
    NET_TEST_CHECK(wr.has_value() && *wr == kTotal);
    NET_TEST_CHECK(rr.has_value() && *rr == kTotal);
    NET_TEST_CHECK(std::memcmp(received, expected, kTotal) == 0);

    NET_TEST_CHECK(cli.close().has_value());
    NET_TEST_CHECK(srv.close().has_value());
    NET_TEST_CHECK(listener->close().has_value());
    NET_TEST_CHECK(loop.shutdown().has_value());
}

void test_win32_handle_leak_gate() noexcept {
#if defined(_WIN32)
    auto run_batch = [](int n) {
        NetLoop loop;
        NET_TEST_CHECK(loop.init().has_value());
        auto listener = TcpListener::bind(loop, Endpoint::loopback_v4(0u));
        NET_TEST_CHECK(listener.has_value());
        auto ep = listener->local_endpoint();
        NET_TEST_CHECK(ep.has_value());

        std::byte buf[32]{};
        for (int i = 0; i < n; ++i) {
            TcpStream srv, cli;
            establish_pair(loop, *listener, *ep, srv, cli);
            cxx::coro::CancelSource cs;
            TaskRunner<cxx::Expected<std::size_t, cxx::Error>> rt;
            rt.start(read_one(srv, buf, sizeof(buf), cs.token()));
            (void)cs.request_cancel(cxx::Error::cancelled);
            while (!rt.is_done()) {
                NET_TEST_CHECK(loop.poll_once(5).has_value());
            }
            (void)rt.take_result();
            NET_TEST_CHECK(srv.close().has_value());
            NET_TEST_CHECK(cli.close().has_value());
        }
        NET_TEST_CHECK(listener->close().has_value());
        NET_TEST_CHECK(loop.shutdown().has_value());
    };

    // Warm up one-time WinSock / runtime handles.
    run_batch(20);
    DWORD h0 = 0u;
    NET_TEST_CHECK(::GetProcessHandleCount(::GetCurrentProcess(), &h0) != 0);

    run_batch(1000);
    DWORD h1 = 0u;
    NET_TEST_CHECK(::GetProcessHandleCount(::GetCurrentProcess(), &h1) != 0);
    std::fprintf(stderr, "  [handle-leak-gate] h0=%lu h1=%lu delta=%ld\n",
                 static_cast<unsigned long>(h0),
                 static_cast<unsigned long>(h1),
                 static_cast<long>(h1) - static_cast<long>(h0));
    NET_TEST_CHECK(h1 <= h0 + 4u);
#endif
}

void test_accept_suspend_resume_handle_leak() noexcept {
    auto run_accept_batch = [](int iters) {
        NetLoop loop;
        NET_TEST_CHECK(loop.init().has_value());

        auto listener = TcpListener::bind(loop, Endpoint::loopback_v4(0u));
        NET_TEST_CHECK(listener.has_value());
        auto ep = listener->local_endpoint();
        NET_TEST_CHECK(ep.has_value());

        // 1. Repeated suspend_read() / resume_read() cycles on an armed AcceptEx, then real accept.
        {
            cxx::coro::CancelSource cs;
            TaskRunner<cxx::Expected<TcpStream, cxx::Error>> acc;
            acc.start(accept_one(*listener, cs.token()));
            NET_TEST_CHECK(!acc.is_done());

            for (int i = 0; i < iters; ++i) {
                NET_TEST_CHECK(loop.reactor().suspend_read(
                    listener->slot_index(), listener->slot_generation()).has_value());
                NET_TEST_CHECK(loop.poll_once(1).has_value());
                NET_TEST_CHECK(!acc.is_done());
                NET_TEST_CHECK(loop.reactor().resume_read(
                    listener->slot_index(), listener->slot_generation()).has_value());
                NET_TEST_CHECK(loop.poll_once(0).has_value());
            }

            TaskRunner<cxx::Expected<TcpStream, cxx::Error>> con;
            con.start(connect_one(loop, *ep));
            while (!acc.is_done() || !con.is_done()) {
                NET_TEST_CHECK(loop.poll_once(10).has_value());
            }
            auto ar = acc.take_result();
            auto cr = con.take_result();
            NET_TEST_CHECK(ar.has_value() && cr.has_value());
            NET_TEST_CHECK(ar->close().has_value());
            NET_TEST_CHECK(cr->close().has_value());
        }

        // 2. Cancel while AcceptEx is parked after suspend_read().
        for (int i = 0; i < iters; ++i) {
            cxx::coro::CancelSource cs;
            TaskRunner<cxx::Expected<TcpStream, cxx::Error>> acc;
            acc.start(accept_one(*listener, cs.token()));
            NET_TEST_CHECK(loop.reactor().suspend_read(
                listener->slot_index(), listener->slot_generation()).has_value());
            NET_TEST_CHECK(loop.poll_once(1).has_value());
            (void)cs.request_cancel(cxx::Error::cancelled);
            while (!acc.is_done()) {
                NET_TEST_CHECK(loop.poll_once(5).has_value());
            }
            auto ar = acc.take_result();
            NET_TEST_CHECK(!ar.has_value() && ar.error() == cxx::Error::cancelled);
            NET_TEST_CHECK(loop.reactor().resume_read(
                listener->slot_index(), listener->slot_generation()).has_value());
        }

        // 3. Close listener while AcceptEx is parked after suspend_read().
        for (int i = 0; i < iters / 2; ++i) {
            auto tmp = TcpListener::bind(loop, Endpoint::loopback_v4(0u));
            NET_TEST_CHECK(tmp.has_value());
            cxx::coro::CancelSource cs;
            TaskRunner<cxx::Expected<TcpStream, cxx::Error>> acc;
            acc.start(accept_one(*tmp, cs.token()));
            NET_TEST_CHECK(loop.reactor().suspend_read(
                tmp->slot_index(), tmp->slot_generation()).has_value());
            NET_TEST_CHECK(loop.poll_once(1).has_value());
            NET_TEST_CHECK(tmp->close().has_value());
            while (!acc.is_done()) {
                NET_TEST_CHECK(loop.poll_once(5).has_value());
            }
            auto ar = acc.take_result();
            NET_TEST_CHECK(!ar.has_value() && ar.error() == cxx::Error::cancelled);
        }

        NET_TEST_CHECK(listener->close().has_value());
        NET_TEST_CHECK(loop.shutdown().has_value());
    };

    run_accept_batch(10);
#if defined(_WIN32)
    DWORD h0 = 0u;
    NET_TEST_CHECK(::GetProcessHandleCount(::GetCurrentProcess(), &h0) != 0);
    run_accept_batch(200);
    DWORD h1 = 0u;
    NET_TEST_CHECK(::GetProcessHandleCount(::GetCurrentProcess(), &h1) != 0);
    std::fprintf(stderr, "  [accept-suspend-handle-leak] h0=%lu h1=%lu delta=%ld\n",
                 static_cast<unsigned long>(h0),
                 static_cast<unsigned long>(h1),
                 static_cast<long>(h1) - static_cast<long>(h0));
    NET_TEST_CHECK(h1 <= h0 + 4u);
#else
    run_accept_batch(20);
#endif
}

void test_wait_readable_cancel_reason_preserved() noexcept {
    NetLoop loop;
    NET_TEST_CHECK(loop.init().has_value());

    auto listener = TcpListener::bind(loop, Endpoint::loopback_v4(0u));
    NET_TEST_CHECK(listener.has_value());
    auto ep = listener->local_endpoint();
    NET_TEST_CHECK(ep.has_value());

    TcpStream srv, cli;
    establish_pair(loop, *listener, *ep, srv, cli);

    auto udp = UdpSocket::bind(loop, SocketAddr::loopback_v4(0u));
    NET_TEST_CHECK(udp.has_value());

    const cxx::Error reasons[] = {cxx::Error::timeout, cxx::Error::over_budget};
    for (cxx::Error expected : reasons) {
        // TCP async_wait_readable
        {
            cxx::coro::CancelSource cs;
            TaskRunner<cxx::Status> wt;
            wt.start(wait_readable_one(srv, cs.token()));
            NET_TEST_CHECK(!wt.is_done());
            (void)cs.request_cancel(expected);
            while (!wt.is_done()) {
                NET_TEST_CHECK(loop.poll_once(5).has_value());
            }
            auto res = wt.take_result();
            NET_TEST_CHECK(!res.has_value() && res.error() == expected);
            NET_TEST_CHECK(loop.active_ops() == 0u);
        }
        // UDP async_wait_readable
        {
            cxx::coro::CancelSource cs;
            TaskRunner<cxx::Status> wt;
            wt.start(udp_wait_readable_one(*udp, cs.token()));
            NET_TEST_CHECK(!wt.is_done());
            (void)cs.request_cancel(expected);
            while (!wt.is_done()) {
                NET_TEST_CHECK(loop.poll_once(5).has_value());
            }
            auto res = wt.take_result();
            NET_TEST_CHECK(!res.has_value() && res.error() == expected);
            NET_TEST_CHECK(loop.active_ops() == 0u);
        }
    }

    NET_TEST_CHECK(udp->close().has_value());
    NET_TEST_CHECK(cli.close().has_value());
    NET_TEST_CHECK(srv.close().has_value());
    NET_TEST_CHECK(listener->close().has_value());
    NET_TEST_CHECK(loop.shutdown().has_value());
}

void test_wait_readable_cancel_vs_ready_path3() noexcept {
    // Deterministically exercise IOCP Path 3 (kernel readiness completes BEFORE
    // drain_cancel_queue() pops the cancelled op) and verify wait_readable returns
    // the cancel reason rather than Status::ok().
    NetLoop loop;
    NET_TEST_CHECK(loop.init().has_value());

    auto listener = TcpListener::bind(loop, Endpoint::loopback_v4(0u));
    NET_TEST_CHECK(listener.has_value());
    auto ep = listener->local_endpoint();
    NET_TEST_CHECK(ep.has_value());

    TcpStream srv, cli;
    establish_pair(loop, *listener, *ep, srv, cli);

    cxx::coro::CancelSource cs;
    TaskRunner<cxx::Status> wt;
    wt.start(wait_readable_one(srv, cs.token()));
    NET_TEST_CHECK(!wt.is_done());

    const char byte = 'X';
    auto wr = cli.try_write(cxx::Span<const std::byte>(
        reinterpret_cast<const std::byte*>(&byte), 1u));
    NET_TEST_CHECK(wr.has_value() && *wr == 1u);

    // Cancel BEFORE wait_and_dispatch() dequeues the readiness packet.
    (void)cs.request_cancel(cxx::Error::timeout);
    (void)loop.reactor().wait_and_dispatch(50);
    (void)loop.reactor().drain_cancel_queue();
    (void)loop.reactor().drain_local_ready_queue();
    while (!wt.is_done()) {
        NET_TEST_CHECK(loop.poll_once(10).has_value());
    }
    auto res = wt.take_result();
    NET_TEST_CHECK(!res.has_value() && res.error() == cxx::Error::timeout);
    NET_TEST_CHECK(loop.active_ops() == 0u);

    NET_TEST_CHECK(cli.close().has_value());
    NET_TEST_CHECK(srv.close().has_value());
    NET_TEST_CHECK(listener->close().has_value());
    NET_TEST_CHECK(loop.shutdown().has_value());
}

void test_standalone_reactor_dtor_with_inflight_irp() noexcept {
#if defined(_WIN32)
    // Verify destroying a standalone Reactor while an overlapped IRP is still in
    // flight cancels + drains the IRP before freeing OVERLAPPED storage (no heap UAF).
    // Keep a separate Reactor alive solely to keep WinSock initialized across cleanup.
    // Win32-only: POSIX finalize_close_kq() intentionally does not retire residual IoOpNodes.
    Reactor wsa_keepalive;
    NET_TEST_CHECK(wsa_keepalive.init().has_value());

    SocketResult lsr = SocketApi::create_tcp(4u);
    NET_TEST_CHECK(!lsr.has_error);
    int32_t os_err = 0;
    ListenOptions lopts{};
    NET_TEST_CHECK(SocketApi::bind_and_listen(lsr.fd, Endpoint::loopback_v4(0u), lopts, os_err).has_value());
    auto lep = SocketApi::local_endpoint(lsr.fd, os_err);
    NET_TEST_CHECK(lep.has_value());

    SocketResult csr = SocketApi::create_tcp(4u);
    NET_TEST_CHECK(!csr.has_error);
    bool in_prog = false;
    NET_TEST_CHECK(SocketApi::connect_nonblock(csr.fd, *lep, in_prog, os_err).has_value());

    SocketResult asr{};
    for (int i = 0; i < 200; ++i) {
        asr = SocketApi::accept_nonblock(lsr.fd, nullptr, true);
        if (!asr.has_error) {
            break;
        }
        std::this_thread::sleep_for(std::chrono::milliseconds(1));
    }
    NET_TEST_CHECK(!asr.has_error);

    std::byte buf[64]{};
    IoOpNode op{};
    {
        Reactor r;
        NET_TEST_CHECK(r.init().has_value());
        uint32_t gen = 0u;
        auto slot = r.register_fd(asr.fd, false, gen, 4u, false);
        NET_TEST_CHECK(slot.has_value());

        op.reset_for_arm();
        op.kind = IoOpKind::read;
        op.buf_ptr = buf;
        op.buf_len = sizeof(buf);
        const bool armed = r.arm_op(*slot, gen, &op);
        NET_TEST_CHECK(armed);
        NET_TEST_CHECK(r.active_ops() == 1u);
        // Intentionally destroy `r` without calling close_fd()/shutdown().
    }
    NET_TEST_CHECK(op.state.load(std::memory_order_acquire) == static_cast<uint8_t>(IoOpState::retired));
    NET_TEST_CHECK(op.has_error && op.result_err == cxx::Error::cancelled);

    // On IOCP, ~Reactor() cancelled and closed asr.fd to drain its live IRP.
    if (Reactor::backend_kind() != ReactorBackendKind::iocp) {
        (void)SocketApi::close_raw(asr.fd, os_err);
    }
    (void)SocketApi::close_raw(csr.fd, os_err);
    (void)SocketApi::close_raw(lsr.fd, os_err);
    NET_TEST_CHECK(wsa_keepalive.shutdown().has_value());
#endif
}

void test_shutdown_drains_over_64_closed_inflight_sockets() noexcept {
    // Regression: NetLoop::shutdown() must loop non-blocking wait_and_dispatch(0)
    // while making progress so closing >64 (kPollEventBatchSize) sockets with in-flight
    // IRPs drains all aborted packets cleanly instead of falsely returning Error::busy.
    NetLoopConfig cfg{};
    cfg.max_fds = 256u;
    NetLoop loop;
    NET_TEST_CHECK(loop.init(cfg).has_value());

    auto listener = TcpListener::bind(loop, Endpoint::loopback_v4(0u));
    NET_TEST_CHECK(listener.has_value());
    auto ep = listener->local_endpoint();
    NET_TEST_CHECK(ep.has_value());

    constexpr std::size_t kPairs = 72u;
    std::vector<TcpStream> srvs;
    std::vector<TcpStream> clis;
    srvs.reserve(kPairs);
    clis.reserve(kPairs);
    std::vector<std::array<std::byte, 16>> bufs(kPairs);
    std::vector<TaskRunner<cxx::Expected<std::size_t, cxx::Error>>> rds(kPairs);

    for (std::size_t i = 0u; i < kPairs; ++i) {
        TcpStream srv, cli;
        establish_pair(loop, *listener, *ep, srv, cli);
        srvs.push_back(std::move(srv));
        clis.push_back(std::move(cli));
    }
    for (std::size_t i = 0u; i < kPairs; ++i) {
        rds[i].start(read_one(srvs[i], bufs[i].data(), bufs[i].size(), {}));
        NET_TEST_CHECK(!rds[i].is_done());
    }
    NET_TEST_CHECK(loop.active_ops() == kPairs);

    // Close all sockets immediately without polling first, then shutdown().
    for (std::size_t i = 0u; i < kPairs; ++i) {
        NET_TEST_CHECK(srvs[i].close().has_value());
        NET_TEST_CHECK(clis[i].close().has_value());
    }
    NET_TEST_CHECK(listener->close().has_value());
    NET_TEST_CHECK(loop.active_fds() == 0u);

    // Give the kernel a brief moment if needed, then verify shutdown() drains >64 packets.
    cxx::Status st = loop.shutdown();
    for (int retry = 0; !st.has_value() && st.error() == cxx::Error::busy && retry < 20; ++retry) {
        std::this_thread::sleep_for(std::chrono::milliseconds(1));
        st = loop.shutdown();
    }
    NET_TEST_CHECK(st.has_value());
    for (std::size_t i = 0u; i < kPairs; ++i) {
        NET_TEST_CHECK(rds[i].is_done());
    }
}

} // namespace

int main() {
    std::fprintf(stderr, "  [1/12] concurrent_cancel_read_write_udp\n");
    test_concurrent_cancel_read_write_udp();
    std::fprintf(stderr, "  [2/12] abrupt_close_full_duplex_inflight\n");
    test_abrupt_close_full_duplex_inflight();
    std::fprintf(stderr, "  [3/12] accept_cancel_vs_connect_race\n");
    test_accept_cancel_vs_connect_race();
    std::fprintf(stderr, "  [4/12] connect_cancel_and_close\n");
    test_connect_cancel_and_close();
    std::fprintf(stderr, "  [5/12] mid_op_suspend_resume_read\n");
    test_mid_op_suspend_resume_read();
    std::fprintf(stderr, "  [6/12] saturated_writev_all\n");
    test_saturated_writev_all();
    std::fprintf(stderr, "  [7/12] win32_handle_leak_gate\n");
    test_win32_handle_leak_gate();
    std::fprintf(stderr, "  [8/12] accept_suspend_resume_handle_leak\n");
    test_accept_suspend_resume_handle_leak();
    std::fprintf(stderr, "  [9/12] wait_readable_cancel_reason_preserved\n");
    test_wait_readable_cancel_reason_preserved();
    std::fprintf(stderr, "  [10/12] wait_readable_cancel_vs_ready_path3\n");
    test_wait_readable_cancel_vs_ready_path3();
    std::fprintf(stderr, "  [11/12] standalone_reactor_dtor_with_inflight_irp\n");
    test_standalone_reactor_dtor_with_inflight_irp();
    std::fprintf(stderr, "  [12/12] shutdown_drains_over_64_closed_inflight_sockets\n");
    test_shutdown_drains_over_64_closed_inflight_sockets();
    std::printf("test_net_cancel_close_stress PASS (%s)\n", Reactor::backend_name());
    return 0;
}
