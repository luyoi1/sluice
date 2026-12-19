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

using ZcPbufRing = ProvidedBufRing<4096u, 16u>;
using FallbackSlabPool = FixedSlabPool<4096u, 16u>;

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
    }

    NET_TEST_CHECK(cli.close().has_value());
    NET_TEST_CHECK(srv.close().has_value());
    NET_TEST_CHECK(listener->close().has_value());
    NET_TEST_CHECK(loop.active_fds() == 0u);
    NET_TEST_CHECK(loop.active_ops() == 0u);
    NET_TEST_CHECK(loop.shutdown().has_value());

    std::printf("test_net_io_uring_zc PASS\n");
    return 0;
}
