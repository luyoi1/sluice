#include "test_net_helpers.hpp"

#include <atomic>
#include <cstddef>
#include <cstdio>
#include <cstdlib>
#include <cstring>
#include <thread>

namespace {

using namespace sluice;
using namespace sluice::net;
using namespace sluice::net::test;

using TinyMshotRing = ProvidedBufRing<256u, 4u>;
using NormalMshotRing = ProvidedBufRing<4096u, 16u>;

struct EnvGuard {
    const char* key = nullptr;
    bool had_prev = false;
    char prev_val[64]{};

    EnvGuard(const char* k, const char* val) noexcept : key(k) {
        const char* cur = std::getenv(k);
        if (cur != nullptr) {
            had_prev = true;
            const std::size_t n = std::strlen(cur);
            const std::size_t copy_n = (n < sizeof(prev_val) - 1u) ? n : (sizeof(prev_val) - 1u);
            std::memcpy(prev_val, cur, copy_n);
            prev_val[copy_n] = '\0';
        }
        if (val != nullptr) {
            (void)::setenv(k, val, 1);
        } else {
            (void)::unsetenv(k);
        }
    }

    ~EnvGuard() noexcept {
        if (had_prev) {
            (void)::setenv(key, prev_val, 1);
        } else {
            (void)::unsetenv(key);
        }
    }
};

cxx::coro::ExpectedTask<TcpStream> accept_one(
    TcpListener& l, cxx::coro::CancelToken tok = {}) noexcept {
    co_return co_await l.async_accept(tok);
}

cxx::coro::ExpectedTask<TcpStream> connect_one(NetLoop& loop, Endpoint ep) noexcept {
    co_return co_await TcpStream::async_connect(loop, ep);
}

cxx::coro::ExpectedTask<PbufReadResult> pbuf_read_full(
    TcpStream& s, uint16_t bgid, std::size_t slab_bytes,
    cxx::coro::CancelToken tok = {}) noexcept {
    co_return co_await PbufReadAwaiter(s, bgid, slab_bytes, tok);
}

cxx::coro::StatusTask write_all_coro(
    TcpStream& s, const std::byte* buf, std::size_t len) noexcept {
    auto r = co_await s.async_write_all(cxx::Span<const std::byte>(buf, len));
    if (!r) {
        co_return r.error();
    }
    co_return cxx::Status::ok();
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

// 1. High-concurrency multishot accept burst (24 simultaneous connects -> exercises buffered queue + inline fast path).
void test_multishot_accept_burst(NetLoop& loop, const UringCapabilities& caps) noexcept {
    auto listener = TcpListener::bind(loop, Endpoint::loopback_v4(0u));
    NET_TEST_CHECK(listener.has_value());
    auto ep = listener->local_endpoint();
    NET_TEST_CHECK(ep.has_value());

    constexpr int kBurst = 24;
    // Arm the first async_accept BEFORE connecting so IORING_ACCEPT_MULTISHOT is active in the kernel
    // instead of all 24 loopback connects completing synchronously into accept4() fast path.
    TaskRunner<cxx::Expected<TcpStream, cxx::Error>> first_acc;
    first_acc.start(accept_one(*listener));
    NET_TEST_CHECK(loop.poll_once(0).has_value());

    TaskRunner<cxx::Expected<TcpStream, cxx::Error>> conns[kBurst];
    for (int i = 0; i < kBurst; ++i) {
        conns[i].start(connect_one(loop, *ep));
    }
    // Pump poll_once so IORING_ACCEPT_MULTISHOT harvests the incoming burst into CQE + ms->queue.
    while (!first_acc.is_done()) {
        NET_TEST_CHECK(loop.poll_once(10).has_value());
    }
    NET_TEST_CHECK(loop.poll_once(0).has_value());

    TcpStream srvs[kBurst];
    TcpStream clis[kBurst];
    auto first_sr = first_acc.take_result();
    NET_TEST_CHECK(first_sr.has_value());
    srvs[0] = std::move(*first_sr);

    int accepted = 1;
    while (accepted < kBurst) {
        auto ar = drive_task(loop, accept_one(*listener));
        NET_TEST_CHECK(ar.has_value());
        srvs[accepted] = std::move(*ar);
        ++accepted;
    }

    for (int i = 0; i < kBurst; ++i) {
        while (!conns[i].is_done()) {
            NET_TEST_CHECK(loop.poll_once(10).has_value());
        }
        auto cr = conns[i].take_result();
        NET_TEST_CHECK(cr.has_value());
        clis[i] = std::move(*cr);
    }

    // Verify all 24 connections are live and echo cleanly.
    for (int i = 0; i < kBurst; ++i) {
        const std::byte tx[4] = {
            std::byte{0xA0}, static_cast<std::byte>(i), std::byte{0x5A}, std::byte{0xFF}
        };
        std::byte rx[4]{};
        TaskRunner<cxx::Status> wt;
        wt.start(write_all_coro(clis[i], tx, sizeof(tx)));
        std::size_t got = 0u;
        while (!wt.is_done() || got < sizeof(rx)) {
            if (got < sizeof(rx)) {
                auto rr = srvs[i].try_read(cxx::Span<std::byte>(rx + got, sizeof(rx) - got));
                if (rr.has_value()) {
                    got += *rr;
                }
            }
            NET_TEST_CHECK(loop.poll_once(5).has_value());
        }
        NET_TEST_CHECK(wt.take_result().has_value());
        NET_TEST_CHECK(std::memcmp(tx, rx, sizeof(tx)) == 0);
    }

    if (caps.has_accept_multishot) {
        const ZeroCopyStats zst = loop.reactor().zero_copy_stats();
        std::printf("  multishot_accept_burst: accepted=%d multishot_accepts=%llu\n",
                    kBurst, static_cast<unsigned long long>(zst.multishot_accepts));
        NET_TEST_CHECK(zst.multishot_accepts >= 16u);
    }

    for (int i = 0; i < kBurst; ++i) {
        NET_TEST_CHECK(clis[i].close().has_value());
        NET_TEST_CHECK(srvs[i].close().has_value());
    }
    NET_TEST_CHECK(listener->close().has_value());
}

// 2. Multishot recv + tiny 4-slot PBUF_RING exhaustion (-ENOBUFS) & auto-rearm on replenish_pbuf().
void test_multishot_recv_and_enobufs_rearm(NetLoop& loop, const UringCapabilities& caps) noexcept {
    if (!caps.has_pbuf_ring) {
        return;
    }

    static TinyMshotRing tiny_ring;
    NET_TEST_CHECK(tiny_ring.register_with(loop.reactor(), 1u).has_value());

    auto listener = TcpListener::bind(loop, Endpoint::loopback_v4(0u));
    NET_TEST_CHECK(listener.has_value());
    TcpStream srv;
    TcpStream cli;
    setup_pair(loop, *listener, srv, cli);

    constexpr std::size_t kChunks = 12u;
    constexpr std::size_t kChunkSz = 256u;
    constexpr std::size_t kTotal = kChunks * kChunkSz;
    std::byte tx[kTotal]{};
    std::byte rx[kTotal]{};
    for (std::size_t i = 0u; i < kTotal; ++i) {
        tx[i] = static_cast<std::byte>((i * 19u + 5u) & 0xFFu);
    }

    TaskRunner<cxx::Status> wt;
    wt.start(write_all_coro(cli, tx, kTotal));

    // Deliberately hold up to 4 PBUF_RING buffers simultaneously to force ring exhaustion (-ENOBUFS)
    // while the client is streaming 3072 bytes, then replenish them to verify seamless auto-rearm!
    uint16_t held_bids[4]{};
    std::size_t held_count = 0u;
    std::size_t rx_off = 0u;

    while (rx_off < kTotal) {
        auto pr = drive_task(loop, pbuf_read_full(srv, tiny_ring.bgid(), TinyMshotRing::slab_bytes()));
        NET_TEST_CHECK(pr.has_value() && pr->from_pbuf_ring && pr->bytes > 0u);
        NET_TEST_CHECK(rx_off + pr->bytes <= kTotal);
        std::memcpy(rx + rx_off, tiny_ring.buffer_ptr(pr->bid), pr->bytes);
        rx_off += pr->bytes;

        held_bids[held_count++] = pr->bid;
        if (held_count == 4u) {
            // Give the kernel a poll tick while all 4 buffers are held so multishot hits -ENOBUFS.
            NET_TEST_CHECK(loop.poll_once(2).has_value());
            for (std::size_t h = 0u; h < held_count; ++h) {
                tiny_ring.release_raw(held_bids[h]);
            }
            held_count = 0u;
        }
    }
    for (std::size_t h = 0u; h < held_count; ++h) {
        tiny_ring.release_raw(held_bids[h]);
    }
    while (!wt.is_done()) {
        NET_TEST_CHECK(loop.poll_once(5).has_value());
    }
    NET_TEST_CHECK(wt.take_result().has_value());
    NET_TEST_CHECK(std::memcmp(tx, rx, kTotal) == 0);

    const ZeroCopyStats zst = loop.reactor().zero_copy_stats();
    std::printf("  multishot_recv_enobufs: multishot_recvs=%llu enobufs_rearms=%llu pbuf_recvs=%llu\n",
                static_cast<unsigned long long>(zst.multishot_recvs),
                static_cast<unsigned long long>(zst.pbuf_enobufs_rearms),
                static_cast<unsigned long long>(zst.pbuf_recvs));
    if (caps.has_recv_multishot) {
        NET_TEST_CHECK(zst.multishot_recvs > 0u);
    }

    NET_TEST_CHECK(cli.close().has_value());
    NET_TEST_CHECK(srv.close().has_value());
    NET_TEST_CHECK(listener->close().has_value());
    tiny_ring.unregister();
}

// 3. Chaos test: concurrent cross-thread cancel + mid-flight close_fd() on active multishot accept & recv.
void test_multishot_cancel_and_close_quiesce_chaos(
    NetLoop& loop, const UringCapabilities& caps) noexcept {
    static NormalMshotRing ring;
    const bool pbuf_ok = caps.has_pbuf_ring && ring.register_with(loop.reactor(), 2u).has_value();

    for (int iter = 0; iter < 50; ++iter) {
        auto listener = TcpListener::bind(loop, Endpoint::loopback_v4(0u));
        NET_TEST_CHECK(listener.has_value());
        TcpStream srv;
        TcpStream cli;
        setup_pair(loop, *listener, srv, cli);

        cxx::coro::CancelSource acc_cs;
        cxx::coro::CancelSource rcv_cs;
        TaskRunner<cxx::Expected<TcpStream, cxx::Error>> acc_t;
        TaskRunner<cxx::Expected<PbufReadResult, cxx::Error>> rcv_t;

        acc_t.start(accept_one(*listener, acc_cs.token()));
        if (pbuf_ok) {
            rcv_t.start(pbuf_read_full(srv, ring.bgid(), NormalMshotRing::slab_bytes(), rcv_cs.token()));
        }
        NET_TEST_CHECK(loop.poll_once(0).has_value());

        // Occasionally race incoming data against cancel/close.
        if ((iter % 2) == 0) {
            const std::byte b{0x55};
            (void)cli.try_write(cxx::Span<const std::byte>(&b, 1u));
        }

        std::thread canceller([&, iter]() {
            if ((iter % 3) == 0) {
                std::this_thread::yield();
            }
            (void)acc_cs.request_cancel(cxx::Error::cancelled);
            (void)rcv_cs.request_cancel(cxx::Error::cancelled);
        });

        if ((iter % 2) == 1) {
            // Direct close_fd() while multishot accept & multishot recv SQEs are in-flight!
            NET_TEST_CHECK(listener->close().has_value());
            NET_TEST_CHECK(srv.close().has_value());
        }

        while (!acc_t.is_done() || (pbuf_ok && !rcv_t.is_done())) {
            NET_TEST_CHECK(loop.poll_once(5).has_value());
        }
        canceller.join();

        auto ares = acc_t.take_result();
        if (ares.has_value() && ares->valid()) {
            NET_TEST_CHECK(ares->close().has_value());
        }
        if (pbuf_ok) {
            auto rres = rcv_t.take_result();
            if (rres.has_value() && rres->from_pbuf_ring) {
                ring.release_raw(rres->bid);
            }
        }
        if (cli.valid()) {
            NET_TEST_CHECK(cli.close().has_value());
        }
        if (srv.valid()) {
            NET_TEST_CHECK(srv.close().has_value());
        }
        if (listener->valid()) {
            NET_TEST_CHECK(listener->close().has_value());
        }
    }

    if (pbuf_ok) {
        ring.unregister();
    }
    NET_TEST_CHECK(loop.active_fds() == 0u);
    NET_TEST_CHECK(loop.active_ops() == 0u);
}

// 4. Env fallback SLUICE_NET_URING_DISABLE_MULTISHOT=1 and programmatic disable.
void test_multishot_disable_fallback() noexcept {
    {
        EnvGuard g("SLUICE_NET_URING_DISABLE_MULTISHOT", "1");
        NetLoop loop;
        NET_TEST_CHECK(loop.init().has_value());
        NET_TEST_CHECK(loop.poll_once(0).has_value());
        const UringCapabilities caps = loop.reactor().uring_capabilities();
        NET_TEST_CHECK(!caps.has_accept_multishot);
        NET_TEST_CHECK(!caps.has_recv_multishot);
        test_multishot_accept_burst(loop, caps);
        const ZeroCopyStats zst = loop.reactor().zero_copy_stats();
        NET_TEST_CHECK(zst.multishot_accepts == 0u);
        NET_TEST_CHECK(zst.multishot_recvs == 0u);
        NET_TEST_CHECK(loop.shutdown().has_value());
    }
    {
        NetLoopConfig cfg{};
        cfg.uring_tuning.enable_accept_multishot = false;
        cfg.uring_tuning.enable_recv_multishot = false;
        NetLoop loop;
        NET_TEST_CHECK(loop.init(cfg).has_value());
        NET_TEST_CHECK(loop.poll_once(0).has_value());
        const UringCapabilities caps = loop.reactor().uring_capabilities();
        NET_TEST_CHECK(!caps.has_accept_multishot);
        NET_TEST_CHECK(!caps.has_recv_multishot);
        NET_TEST_CHECK(loop.shutdown().has_value());
    }
}

} // namespace

int main() {
    NetLoop loop;
    NET_TEST_CHECK(loop.init().has_value());
    NET_TEST_CHECK(loop.poll_once(0).has_value());

    const UringCapabilities caps = loop.reactor().uring_capabilities();
    std::printf("test_net_io_uring_multishot: is_io_uring=%d accept_mshot=%d recv_mshot=%d pbuf=%d\n",
                caps.is_io_uring ? 1 : 0,
                caps.has_accept_multishot ? 1 : 0,
                caps.has_recv_multishot ? 1 : 0,
                caps.has_pbuf_ring ? 1 : 0);

    if (!caps.is_io_uring) {
        NET_TEST_CHECK(!caps.has_accept_multishot);
        NET_TEST_CHECK(!caps.has_recv_multishot);
        NET_TEST_CHECK(loop.shutdown().has_value());
        std::printf("test_net_io_uring_multishot PASS (non-io_uring backend)\n");
        return 0;
    }

    test_multishot_accept_burst(loop, caps);
    test_multishot_recv_and_enobufs_rearm(loop, caps);
    test_multishot_cancel_and_close_quiesce_chaos(loop, caps);

    NET_TEST_CHECK(loop.active_fds() == 0u);
    NET_TEST_CHECK(loop.active_ops() == 0u);
    NET_TEST_CHECK(loop.shutdown().has_value());

    test_multishot_disable_fallback();

    std::printf("test_net_io_uring_multishot PASS\n");
    return 0;
}
