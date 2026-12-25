#include "test_net_helpers.hpp"

#include <atomic>
#include <chrono>
#include <cstddef>
#include <cstdio>
#include <cstring>
#include <thread>

namespace {

using namespace sluice;
using namespace sluice::net;
using namespace sluice::net::test;

using ZcPbufRing = ProvidedBufRing<4096u, 16u>;
using SmallWrapPbufRing = ProvidedBufRing<256u, 8u>;
using FallbackSlabPool = FixedSlabPool<4096u, 16u>;

static_assert(IsNetIoAwaiter<PbufReadAwaiter>);
static_assert(IsNetIoAwaiter<WriteZcAwaiter>);
static_assert(std::is_base_of_v<cxx::coro::detail::EnvAwareTag, PbufReadAwaiter>);
static_assert(std::is_base_of_v<cxx::coro::detail::EnvAwareTag, WriteZcAwaiter>);
static_assert(std::is_nothrow_move_constructible_v<PbufReadAwaiter>);
static_assert(std::is_nothrow_move_constructible_v<WriteZcAwaiter>);
static_assert(std::is_same_v<PbufReadAwaiter::result_type, cxx::Expected<PbufReadResult, cxx::Error>>);
static_assert(std::is_same_v<WriteZcAwaiter::result_type, cxx::Expected<std::size_t, cxx::Error>>);

cxx::coro::ExpectedTask<LeasedBuf> small_pbuf_read_one(
    TcpStream& s, NetLoop& loop, cxx::GateRef gate, SmallWrapPbufRing& ring, int64_t est) noexcept {
    co_return co_await async_read_pbuf_leased(
        s, loop, gate, ring, cxx::LaneClass::fast, est);
}

cxx::coro::ExpectedTask<std::size_t> write_zc_cancel(
    TcpStream& s, const std::byte* data, std::size_t len, cxx::coro::CancelToken tok) noexcept {
    co_return co_await async_write_zc(s, cxx::Span<const std::byte>(data, len), tok);
}

cxx::coro::ExpectedTask<std::size_t> write_zc_env_only(
    TcpStream& s, const std::byte* data, std::size_t len) noexcept {
    co_return co_await async_write_zc(s, cxx::Span<const std::byte>(data, len));
}

cxx::coro::ExpectedTask<std::size_t> write_zc_with_timeout(
    NetLoop& loop, cxx::EngineRef eng, uint64_t ms,
    TcpStream& s, const std::byte* data, std::size_t len) noexcept {
    co_return co_await net::with_timeout(
        loop, eng, ms, async_write_zc(s, cxx::Span<const std::byte>(data, len)));
}

cxx::coro::ExpectedTask<PbufReadResult> pbuf_read_env_only(
    TcpStream& s, uint16_t bgid, std::size_t max_bytes) noexcept {
    co_return co_await PbufReadAwaiter(s, bgid, max_bytes);
}

cxx::coro::ExpectedTask<PbufReadResult> pbuf_read_with_timeout(
    NetLoop& loop, cxx::EngineRef eng, uint64_t ms,
    TcpStream& s, uint16_t bgid, std::size_t max_bytes) noexcept {
    co_return co_await net::with_timeout(
        loop, eng, ms, PbufReadAwaiter(s, bgid, max_bytes));
}

cxx::coro::ExpectedTask<TcpStream> accept_one(TcpListener& l) noexcept {
    co_return co_await l.async_accept();
}

cxx::coro::ExpectedTask<TcpStream> connect_one(NetLoop& loop, Endpoint ep) noexcept {
    co_return co_await TcpStream::async_connect(loop, ep);
}

cxx::coro::ExpectedTask<LeasedBuf> pbuf_read_one(
    TcpStream& s, NetLoop& loop, cxx::GateRef gate, ZcPbufRing& ring, int64_t est) noexcept {
    co_return co_await async_read_pbuf_leased(
        s, loop, gate, ring, cxx::LaneClass::fast, est);
}

cxx::coro::ExpectedTask<LeasedBuf> pbuf_read_one_cancel(
    TcpStream& s, NetLoop& loop, cxx::GateRef gate, ZcPbufRing& ring,
    int64_t est, cxx::coro::CancelToken tok) noexcept {
    co_return co_await async_read_pbuf_leased(
        s, loop, gate, ring, cxx::LaneClass::fast, est, {}, tok);
}

cxx::coro::ExpectedTask<std::size_t> write_zc_all(
    TcpStream& s, const std::byte* data, std::size_t len) noexcept {
    std::size_t off = 0u;
    while (off < len) {
        auto wr = co_await async_write_zc(s, cxx::Span<const std::byte>(data + off, len - off));
        if (!wr) {
            co_return wr.error();
        }
        if (*wr == 0u) {
            co_return cxx::Error::cancelled;
        }
        off += *wr;
    }
    co_return off;
}

cxx::coro::ExpectedTask<std::size_t> read_exact_coro(
    TcpStream& s, std::byte* buf, std::size_t len) noexcept {
    co_return co_await s.async_read_exact(cxx::Span<std::byte>(buf, len));
}

void setup_pair(NetLoop& loop, TcpListener& listener, TcpStream& srv, TcpStream& cli) noexcept {
    auto ep = listener.local_endpoint();
    NET_TEST_CHECK(ep.has_value());
    TaskRunner<cxx::Expected<TcpStream, cxx::Error>> acc;
    TaskRunner<cxx::Expected<TcpStream, cxx::Error>> con;
    acc.start(accept_one(listener));
    con.start(connect_one(loop, *ep));
    while (!acc.is_done() || !con.is_done()) {
        NET_TEST_CHECK(loop.poll_once(10).has_value());
    }
    auto sr = acc.take_result();
    auto cr = con.take_result();
    NET_TEST_CHECK(sr.has_value() && cr.has_value());
    srv = std::move(*sr);
    cli = std::move(*cr);
}

void test_write_zc_timeout_and_env_cancel(
    NetLoop& loop, cxx::EngineRef eng, TcpListener& listener) noexcept {
    // Path 1: Normal completion via net::with_timeout(..., async_write_zc(...)).
    {
        TcpStream s;
        TcpStream c;
        setup_pair(loop, listener, s, c);

        std::byte tx[256]{};
        std::byte rx[256]{};
        for (std::size_t i = 0u; i < sizeof(tx); ++i) {
            tx[i] = static_cast<std::byte>((i * 5u + 1u) & 0xFFu);
        }
        TaskRunner<cxx::Expected<std::size_t, cxx::Error>> wt;
        TaskRunner<cxx::Expected<std::size_t, cxx::Error>> rt;
        wt.start(write_zc_with_timeout(loop, eng, 1000u, c, tx, sizeof(tx)));
        rt.start(read_exact_coro(s, rx, sizeof(rx)));
        while (!wt.is_done() || !rt.is_done()) {
            NET_TEST_CHECK(loop.poll_once(10).has_value());
        }
        auto wr = wt.take_result();
        auto rr = rt.take_result();
        NET_TEST_CHECK(wr.has_value() && *wr == sizeof(tx));
        NET_TEST_CHECK(rr.has_value() && *rr == sizeof(rx));
        NET_TEST_CHECK(std::memcmp(tx, rx, sizeof(tx)) == 0);
        NET_TEST_CHECK(c.close().has_value());
        NET_TEST_CHECK(s.close().has_value());
    }

    // Path 2 & 3: Backpressure send buffer -> test timeout trigger AND CoroEnv::cancel propagation.
    {
        TcpStream s;
        TcpStream c;
        setup_pair(loop, listener, s, c);

        // Shrink both socket buffers and pump until zero bytes can be written across two
        // consecutive 25 ms intervals (on macOS XNU loopback, the peer's initial SYN-ACK
        // receive window must be completely filled before steady-state zero-window EAGAIN).
        (void)c.set_sndbuf(8192);
        (void)s.set_rcvbuf(8192);

        static std::byte fill[16384]{};
        bool saturated = false;
        int quiet_intervals = 0;
        for (int round = 0; round < 64; ++round) {
            std::size_t wrote_this_round = 0u;
            for (int i = 0; i < 4096; ++i) {
                auto r = c.try_write(cxx::Span<const std::byte>(fill, sizeof(fill)));
                if (r.has_value()) {
                    wrote_this_round += *r;
                    continue;
                }
                if (r.error() != cxx::Error::busy) {
                    NET_TEST_CHECK(false);
                }
                auto r_small = c.try_write(cxx::Span<const std::byte>(fill, 256u));
                if (r_small.has_value()) {
                    wrote_this_round += *r_small;
                    continue;
                }
                if (r_small.error() == cxx::Error::busy) {
                    break;
                }
                NET_TEST_CHECK(false);
            }
            if (wrote_this_round == 0u) {
                if (++quiet_intervals >= 2) {
                    saturated = true;
                    break;
                }
                std::this_thread::sleep_for(std::chrono::milliseconds(25));
            } else {
                quiet_intervals = 0;
                std::this_thread::sleep_for(std::chrono::milliseconds(10));
            }
        }
        NET_TEST_CHECK(saturated);

        // Path 2: Timeout fires while WriteZcAwaiter is suspended on full send buffer.
        {
            auto to_res = drive_task(loop, write_zc_with_timeout(loop, eng, 20u, c, fill, 4096u));
            NET_TEST_CHECK(!to_res.has_value() && to_res.error() == cxx::Error::timeout);
        }

        // Path 3a: Live cross-thread CoroEnv::cancel on WriteZcAwaiter (no explicit cancel token).
        {
            cxx::coro::CancelSource cs;
            cxx::coro::CoroEnv env{};
            env.cancel = cs.token();
            TaskRunner<cxx::Expected<std::size_t, cxx::Error>> wt;
            wt.start(write_zc_env_only(c, fill, 4096u), &env);
            NET_TEST_CHECK(loop.poll_once(0).has_value());
            std::thread canceller([&]() {
                std::this_thread::yield();
                (void)cs.request_cancel(cxx::Error::cancelled);
            });
            while (!wt.is_done()) {
                NET_TEST_CHECK(loop.poll_once(5).has_value());
            }
            canceller.join();
            auto res = wt.take_result();
            NET_TEST_CHECK(!res.has_value() && res.error() == cxx::Error::cancelled);
        }

        // Path 3b: Pre-cancelled CoroEnv::cancel propagates into WriteZcAwaiter::await_ready().
        {
            cxx::coro::CancelSource cs;
            (void)cs.request_cancel(cxx::Error::cancelled);
            cxx::coro::CoroEnv env{};
            env.cancel = cs.token();
            TaskRunner<cxx::Expected<std::size_t, cxx::Error>> wt;
            wt.start(write_zc_env_only(c, fill, 4096u), &env);
            NET_TEST_CHECK(wt.is_done());
            auto res = wt.take_result();
            NET_TEST_CHECK(!res.has_value() && res.error() == cxx::Error::cancelled);
        }

        NET_TEST_CHECK(c.close().has_value());
        NET_TEST_CHECK(s.close().has_value());
    }
}

} // namespace

int main() {
    cxx::EngineConfig ecfg{};
    ecfg.compute_threads = 2u;
    auto eng = cxx::Engine::create(ecfg);
    NET_TEST_CHECK(eng.has_value());

    cxx::GateConfig gcfg{};
    gcfg.total_bytes = 65536;
    gcfg.fast_reserve_bytes = 16384;
    gcfg.prealloc_lease_slots = 64u;
    auto gate = cxx::ByteGate::create_ex(*eng, gcfg);
    NET_TEST_CHECK(gate.has_value());

    NetLoop loop;
    NET_TEST_CHECK(loop.init().has_value());

    const UringCapabilities caps = loop.reactor().uring_capabilities();
    std::printf("test_net_io_uring_zc: is_io_uring=%d pbuf_ring=%d send_zc=%d poll_multi=%d\n",
                caps.is_io_uring ? 1 : 0,
                caps.has_pbuf_ring ? 1 : 0,
                caps.has_send_zc ? 1 : 0,
                caps.has_poll_multi ? 1 : 0);

    auto listener = TcpListener::bind(loop, Endpoint::loopback_v4(0u));
    NET_TEST_CHECK(listener.has_value());
    TcpStream srv;
    TcpStream cli;
    setup_pair(loop, *listener, srv, cli);

    if (!caps.is_io_uring) {
        // On non-io_uring backends (epoll/kqueue), verify graceful unsupported/fallback behavior.
        static ZcPbufRing ring;
        auto reg = ring.register_with(loop.reactor(), 1u);
        NET_TEST_CHECK(!reg.has_value() && reg.error() == cxx::Error::invalid_arg);

        ZeroCopyConfig zcfg{};
        zcfg.enable_send_zc = true;
        auto cfg_st = loop.reactor().configure_zero_copy(zcfg);
        NET_TEST_CHECK(!cfg_st.has_value() && cfg_st.error() == cxx::Error::invalid_arg);

        // async_write_zc still works cleanly via fallback standard write.
        std::byte tx[256]{};
        std::byte rx[256]{};
        for (std::size_t i = 0u; i < sizeof(tx); ++i) {
            tx[i] = static_cast<std::byte>(i & 0xFFu);
        }
        TaskRunner<cxx::Expected<std::size_t, cxx::Error>> wt;
        TaskRunner<cxx::Expected<std::size_t, cxx::Error>> rt;
        wt.start(write_zc_all(cli, tx, sizeof(tx)));
        rt.start(read_exact_coro(srv, rx, sizeof(rx)));
        while (!wt.is_done() || !rt.is_done()) {
            NET_TEST_CHECK(loop.poll_once(10).has_value());
        }
        auto wr = wt.take_result();
        auto rr = rt.take_result();
        NET_TEST_CHECK(wr.has_value() && *wr == sizeof(tx));
        NET_TEST_CHECK(rr.has_value() && *rr == sizeof(rx));
        NET_TEST_CHECK(std::memcmp(tx, rx, sizeof(tx)) == 0);

        test_write_zc_timeout_and_env_cancel(loop, eng->ref(), *listener);

        NET_TEST_CHECK(cli.close().has_value());
        NET_TEST_CHECK(srv.close().has_value());
        NET_TEST_CHECK(listener->close().has_value());
        NET_TEST_CHECK(loop.shutdown().has_value());
        std::printf("test_net_io_uring_zc PASS (epoll fallback verified)\n");
        return 0;
    }

    // 1. Test SEND_ZC fallback when disabled/below threshold AND enabled above threshold.
    {
        ZeroCopyConfig zcfg{};
        zcfg.enable_send_zc = false;
        zcfg.send_zc_threshold_bytes = 4096u;
        NET_TEST_CHECK(loop.reactor().configure_zero_copy(zcfg).has_value());

        constexpr std::size_t kSmall = 512u;
        std::byte tx[kSmall]{};
        std::byte rx[kSmall]{};
        for (std::size_t i = 0u; i < kSmall; ++i) {
            tx[i] = static_cast<std::byte>((i * 7u) & 0xFFu);
        }
        TaskRunner<cxx::Expected<std::size_t, cxx::Error>> wt;
        TaskRunner<cxx::Expected<std::size_t, cxx::Error>> rt;
        wt.start(write_zc_all(cli, tx, kSmall));
        rt.start(read_exact_coro(srv, rx, kSmall));
        while (!wt.is_done() || !rt.is_done()) {
            NET_TEST_CHECK(loop.poll_once(10).has_value());
        }
        NET_TEST_CHECK(wt.take_result().has_value());
        NET_TEST_CHECK(rt.take_result().has_value());
        NET_TEST_CHECK(std::memcmp(tx, rx, kSmall) == 0);
        const ZeroCopyStats zst = loop.reactor().zero_copy_stats();
        NET_TEST_CHECK(zst.send_zc_fallbacks >= 1u);
    }

    // 2. Test large SEND_ZC with deferred IORING_CQE_F_NOTIF release.
    {
        ZeroCopyConfig zcfg{};
        zcfg.enable_send_zc = true;
        zcfg.send_zc_threshold_bytes = 1024u;
        NET_TEST_CHECK(loop.reactor().configure_zero_copy(zcfg).has_value());

        constexpr std::size_t kLarge = 16384u;
        alignas(64) std::byte tx[kLarge]{};
        alignas(64) std::byte rx[kLarge]{};
        for (std::size_t i = 0u; i < kLarge; ++i) {
            tx[i] = static_cast<std::byte>((i * 13u + 3u) & 0xFFu);
        }
        TaskRunner<cxx::Expected<std::size_t, cxx::Error>> wt;
        TaskRunner<cxx::Expected<std::size_t, cxx::Error>> rt;
        wt.start(write_zc_all(cli, tx, kLarge));
        rt.start(read_exact_coro(srv, rx, kLarge));
        while (!wt.is_done() || !rt.is_done()) {
            NET_TEST_CHECK(loop.poll_once(10).has_value());
        }
        auto wr = wt.take_result();
        auto rr = rt.take_result();
        NET_TEST_CHECK(wr.has_value() && *wr == kLarge);
        NET_TEST_CHECK(rr.has_value() && *rr == kLarge);
        NET_TEST_CHECK(std::memcmp(tx, rx, kLarge) == 0);
        if (caps.has_send_zc) {
            const ZeroCopyStats zst = loop.reactor().zero_copy_stats();
            NET_TEST_CHECK(zst.send_zc_ops >= 1u);
        }
    }

    // 3. Test PBUF_RING registration, checkout, ByteGate accounting, replenish, and cancel safety.
    if (caps.has_pbuf_ring) {
        static ZcPbufRing ring;
        NET_TEST_CHECK(ring.register_with(loop.reactor(), 1u).has_value());
        NET_TEST_CHECK(ring.is_registered());
        NET_TEST_CHECK(ring.in_use() == 0u);

        constexpr int kRounds = 64;
        for (int i = 0; i < kRounds; ++i) {
            std::byte tx[128]{};
            std::memset(tx, static_cast<int>((i + 1) & 0xFF), sizeof(tx));
            auto w = drive_task(loop, write_zc_all(cli, tx, sizeof(tx)));
            NET_TEST_CHECK(w.has_value() && *w == sizeof(tx));

            auto r = drive_task(loop, pbuf_read_one(srv, loop, gate->ref(), ring, 1024));
            NET_TEST_CHECK(r.has_value() && r->valid() && r->size() > 0u);
            std::size_t got = r->size();
            NET_TEST_CHECK(ring.in_use() == 1u);
            NET_TEST_CHECK(r->readable_span()[0] == tx[0]);
            r->reset();
            NET_TEST_CHECK(ring.in_use() == 0u);

            while (got < sizeof(tx)) {
                auto r2 = drive_task(loop, pbuf_read_one(srv, loop, gate->ref(), ring, 1024));
                NET_TEST_CHECK(r2.has_value() && r2->valid() && r2->size() > 0u);
                got += r2->size();
                r2->reset();
            }
        }

        const ZeroCopyStats zst = loop.reactor().zero_copy_stats();
        NET_TEST_CHECK(zst.pbuf_recvs >= static_cast<uint64_t>(kRounds));
        NET_TEST_CHECK(zst.pbuf_replenishes == zst.pbuf_recvs);

        // Cross-thread cancellation while PBUF_RING read SQE is in flight.
        {
            cxx::coro::CancelSource cs;
            TaskRunner<cxx::Expected<LeasedBuf, cxx::Error>> pr;
            pr.start(pbuf_read_one_cancel(srv, loop, gate->ref(), ring, 1024, cs.token()));
            NET_TEST_CHECK(loop.poll_once(0).has_value());
            std::thread canceller([&]() {
                std::this_thread::yield();
                (void)cs.request_cancel(cxx::Error::cancelled);
            });
            while (!pr.is_done()) {
                NET_TEST_CHECK(loop.poll_once(5).has_value());
            }
            canceller.join();
            auto res = pr.take_result();
            NET_TEST_CHECK(!res.has_value() && res.error() == cxx::Error::cancelled);
            NET_TEST_CHECK(ring.in_use() == 0u);
        }

        ring.unregister();
        NET_TEST_CHECK(!ring.is_registered());

        // 4. Small 8-slot PBUF_RING pipelined wrap-around (80 frames = 10x idx==0 wrap) + clean EOF test!
        {
            static SmallWrapPbufRing sring;
            NET_TEST_CHECK(sring.register_with(loop.reactor(), 2u).has_value());

            TcpStream wsrv;
            TcpStream wcli;
            setup_pair(loop, *listener, wsrv, wcli);

            constexpr std::size_t kFrameSz = 64u;
            constexpr int kWrapFrames = 80;
            constexpr std::size_t kTotalBytes = static_cast<std::size_t>(kWrapFrames) * kFrameSz;
            std::byte burst_tx[kTotalBytes]{};
            for (std::size_t i = 0u; i < kTotalBytes; ++i) {
                burst_tx[i] = static_cast<std::byte>((i * 31u + 17u) & 0xFFu);
            }

            // Concurrent pipelined writer + PBUF_RING reader (exercises replenish at idx == 0 under active recv).
            TaskRunner<cxx::Expected<std::size_t, cxx::Error>> bwt;
            bwt.start(write_zc_all(wcli, burst_tx, kTotalBytes));
            std::size_t rx_off = 0u;
            while (rx_off < kTotalBytes) {
                TaskRunner<cxx::Expected<LeasedBuf, cxx::Error>> brd;
                brd.start(small_pbuf_read_one(wsrv, loop, gate->ref(), sring, 128));
                while (!brd.is_done()) {
                    NET_TEST_CHECK(loop.poll_once(5).has_value());
                }
                auto lr = brd.take_result();
                NET_TEST_CHECK(lr.has_value() && lr->valid() && lr->size() > 0u);
                NET_TEST_CHECK(rx_off + lr->size() <= kTotalBytes);
                NET_TEST_CHECK(std::memcmp(lr->readable_span().data(), burst_tx + rx_off, lr->size()) == 0);
                rx_off += lr->size();
                lr->reset();
            }
            while (!bwt.is_done()) {
                NET_TEST_CHECK(loop.poll_once(5).has_value());
            }
            NET_TEST_CHECK(bwt.take_result().has_value());
            NET_TEST_CHECK(sring.in_use() == 0u);

            // Peer half-closes write side -> async_read_pbuf_leased MUST return clean 0-byte EOF (NOT invalid_arg!).
            NET_TEST_CHECK(wcli.shutdown_write().has_value());
            auto eof_r = drive_task(loop, small_pbuf_read_one(wsrv, loop, gate->ref(), sring, 128));
            NET_TEST_CHECK(eof_r.has_value());
            NET_TEST_CHECK(!eof_r->valid() && eof_r->size() == 0u);
            NET_TEST_CHECK(sring.in_use() == 0u);
            NET_TEST_CHECK(gate->stats().has_value() && gate->stats()->used_bytes == 0);

            NET_TEST_CHECK(wcli.close().has_value());
            NET_TEST_CHECK(wsrv.close().has_value());
            sring.unregister();
        }
    }

    // 5. Concurrent cancel + CQE / SEND_ZC NOTIF / close_fd() dual-end rendezvous stress!
    {
        static ZcPbufRing cring;
        const bool pbuf_ok = caps.has_pbuf_ring && cring.register_with(loop.reactor(), 3u).has_value();
        alignas(64) static std::byte zc_payload[32768]{};

        for (int iter = 0; iter < 120; ++iter) {
            TcpStream csrv;
            TcpStream ccli;
            setup_pair(loop, *listener, csrv, ccli);

            cxx::coro::CancelSource rcs;
            cxx::coro::CancelSource wcs;
            TaskRunner<cxx::Expected<LeasedBuf, cxx::Error>> pr;
            std::byte plain_rx[1024]{};
            TaskRunner<cxx::Expected<std::size_t, cxx::Error>> wr;

            if (pbuf_ok) {
                pr.start(pbuf_read_one_cancel(csrv, loop, gate->ref(), cring, 1024, rcs.token()));
            }
            wr.start(write_zc_cancel(ccli, zc_payload, sizeof(zc_payload), wcs.token()));
            (void)loop.poll_once(0);

            // Occasionally send small data so CQE completion races directly against cross-thread cancel!
            if ((iter % 2) == 0) {
                const std::byte b{0x7E};
                (void)ccli.try_write(cxx::Span<const std::byte>(&b, 1u));
                (void)csrv.try_read(cxx::Span<std::byte>(plain_rx, sizeof(plain_rx)));
            }

            std::thread canceller([&, iter]() {
                if ((iter % 3) == 0) {
                    std::this_thread::yield();
                }
                (void)rcs.request_cancel(cxx::Error::cancelled);
                (void)wcs.request_cancel(cxx::Error::cancelled);
            });

            if ((iter % 4) == 0) {
                // Race close_fd() directly against concurrent cancellation + in-flight CQEs!
                NET_TEST_CHECK(csrv.close().has_value());
                NET_TEST_CHECK(ccli.close().has_value());
            }

            while ((pbuf_ok && !pr.is_done()) || !wr.is_done()) {
                NET_TEST_CHECK(loop.poll_once(5).has_value());
            }
            canceller.join();

            if (pbuf_ok) {
                auto rres = pr.take_result();
                if (rres.has_value()) {
                    rres->reset();
                }
            }
            (void)wr.take_result();
            if (ccli.valid()) {
                NET_TEST_CHECK(ccli.close().has_value());
            }
            if (csrv.valid()) {
                NET_TEST_CHECK(csrv.close().has_value());
            }
        }
        if (pbuf_ok) {
            NET_TEST_CHECK(cring.in_use() == 0u);
            cring.unregister();
        }
        NET_TEST_CHECK(gate->stats().has_value() && gate->stats()->used_bytes == 0);
    }

    // 6. net::with_timeout & CoroEnv::cancel 3-path coverage for WriteZcAwaiter & PbufReadAwaiter.
    test_write_zc_timeout_and_env_cancel(loop, eng->ref(), *listener);
    if (caps.has_pbuf_ring) {
        static ZcPbufRing to_ring;
        NET_TEST_CHECK(to_ring.register_with(loop.reactor(), 4u).has_value());

        TcpStream tsrv;
        TcpStream tcli;
        setup_pair(loop, *listener, tsrv, tcli);

        // Path 1: Normal completion via net::with_timeout(..., PbufReadAwaiter(...)).
        {
            const std::byte msg[32] = {std::byte{0x42}, std::byte{0x24}, std::byte{0x99}, std::byte{0x11}};
            TaskRunner<cxx::Expected<PbufReadResult, cxx::Error>> pr;
            pr.start(pbuf_read_with_timeout(loop, eng->ref(), 1000u, tsrv, to_ring.bgid(), 1024u));
            NET_TEST_CHECK(loop.poll_once(0).has_value());
            auto w = drive_task(loop, write_zc_all(tcli, msg, sizeof(msg)));
            NET_TEST_CHECK(w.has_value() && *w == sizeof(msg));
            while (!pr.is_done()) {
                NET_TEST_CHECK(loop.poll_once(5).has_value());
            }
            auto r = pr.take_result();
            NET_TEST_CHECK(r.has_value() && r->from_pbuf_ring && r->bytes == sizeof(msg));
            NET_TEST_CHECK(std::memcmp(to_ring.buffer_ptr(r->bid), msg, sizeof(msg)) == 0);
            to_ring.release_raw(r->bid);
        }

        // Path 2: Timeout trigger via net::with_timeout(..., PbufReadAwaiter(...)).
        {
            auto r = drive_task(loop, pbuf_read_with_timeout(loop, eng->ref(), 20u, tsrv, to_ring.bgid(), 1024u));
            NET_TEST_CHECK(!r.has_value() && r.error() == cxx::Error::timeout);
        }

        // Path 3a: Live cross-thread CoroEnv::cancel on PbufReadAwaiter (no explicit cancel token).
        {
            cxx::coro::CancelSource cs;
            cxx::coro::CoroEnv env{};
            env.cancel = cs.token();
            TaskRunner<cxx::Expected<PbufReadResult, cxx::Error>> pr;
            pr.start(pbuf_read_env_only(tsrv, to_ring.bgid(), 1024u), &env);
            NET_TEST_CHECK(loop.poll_once(0).has_value());
            std::thread canceller([&]() {
                std::this_thread::yield();
                (void)cs.request_cancel(cxx::Error::cancelled);
            });
            while (!pr.is_done()) {
                NET_TEST_CHECK(loop.poll_once(5).has_value());
            }
            canceller.join();
            auto r = pr.take_result();
            NET_TEST_CHECK(!r.has_value() && r.error() == cxx::Error::cancelled);
        }

        // Path 3b: Pre-cancelled CoroEnv::cancel propagates into PbufReadAwaiter::await_ready().
        {
            cxx::coro::CancelSource cs;
            (void)cs.request_cancel(cxx::Error::cancelled);
            cxx::coro::CoroEnv env{};
            env.cancel = cs.token();
            TaskRunner<cxx::Expected<PbufReadResult, cxx::Error>> pr;
            pr.start(pbuf_read_env_only(tsrv, to_ring.bgid(), 1024u), &env);
            NET_TEST_CHECK(pr.is_done());
            auto r = pr.take_result();
            NET_TEST_CHECK(!r.has_value() && r.error() == cxx::Error::cancelled);
        }

        NET_TEST_CHECK(to_ring.in_use() == 0u);
        NET_TEST_CHECK(tcli.close().has_value());
        NET_TEST_CHECK(tsrv.close().has_value());
        to_ring.unregister();
    }

    // NB-4: Observable msg_ring_wake_fallbacks stat is readable and zero in healthy runs.
    NET_TEST_CHECK(loop.reactor().zero_copy_stats().msg_ring_wake_fallbacks == 0u);

    NET_TEST_CHECK(cli.close().has_value());
    NET_TEST_CHECK(srv.close().has_value());
    NET_TEST_CHECK(listener->close().has_value());
    NET_TEST_CHECK(loop.active_fds() == 0u);
    NET_TEST_CHECK(loop.active_ops() == 0u);
    NET_TEST_CHECK(loop.shutdown().has_value());

    std::printf("test_net_io_uring_zc PASS\n");
    return 0;
}
