#include "test_net_helpers.hpp"

#include <algorithm>
#include <atomic>
#include <cstddef>
#include <cstdio>
#include <cstdlib>
#include <cstring>
#include <thread>
#include <vector>
#if !defined(_WIN32)
#  include <sys/resource.h>
#endif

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

// 5. RB-1 regression: switching same stream from RECV_MULTISHOT to short pbuf / regular async_read (0 UAF, 0 corruption).
void test_rb1_multishot_to_singleshot_mix(NetLoop& loop, const UringCapabilities& caps) noexcept {
    if (!caps.has_pbuf_ring) {
        return;
    }
    static NormalMshotRing ring;
    NET_TEST_CHECK(ring.register_with(loop.reactor(), 3u).has_value());

    auto listener = TcpListener::bind(loop, Endpoint::loopback_v4(0u));
    NET_TEST_CHECK(listener.has_value());
    TcpStream srv;
    TcpStream cli;
    setup_pair(loop, *listener, srv, cli);

    // Phase A: Establish RECV_MULTISHOT with full-slab PbufReadAwaiter.
    const std::byte m1[32]{std::byte{0x11}, std::byte{0x22}, std::byte{0x33}, std::byte{0x44}};
    NET_TEST_CHECK(drive_task(loop, write_all_coro(cli, m1, sizeof(m1))).has_value());
    auto r1 = drive_task(loop, pbuf_read_full(srv, ring.bgid(), NormalMshotRing::slab_bytes()));
    NET_TEST_CHECK(r1.has_value() && r1->from_pbuf_ring && r1->bytes == sizeof(m1));
    NET_TEST_CHECK(std::memcmp(ring.buffer_ptr(r1->bid), m1, sizeof(m1)) == 0);
    ring.release_raw(r1->bid);

    // Phase B: Switch SAME socket to short single-shot PbufReadAwaiter (max_bytes < slab_bytes).
    const std::byte m2[48]{std::byte{0x55}, std::byte{0x66}, std::byte{0x77}, std::byte{0x88}};
    TaskRunner<cxx::Expected<PbufReadResult, cxx::Error>> short_rd;
    short_rd.start(pbuf_read_full(srv, ring.bgid(), 64u)); // 64 < 4096 -> quiesce & detach multishot
    NET_TEST_CHECK(loop.poll_once(0).has_value());
    NET_TEST_CHECK(drive_task(loop, write_all_coro(cli, m2, sizeof(m2))).has_value());
    while (!short_rd.is_done()) {
        NET_TEST_CHECK(loop.poll_once(5).has_value());
    }
    auto r2 = short_rd.take_result();
    NET_TEST_CHECK(r2.has_value() && r2->from_pbuf_ring && r2->bytes == sizeof(m2));
    NET_TEST_CHECK(std::memcmp(ring.buffer_ptr(r2->bid), m2, sizeof(m2)) == 0);
    ring.release_raw(r2->bid);

    // Phase C: Re-attach RECV_MULTISHOT, then switch to regular TcpStream::async_read_exact().
    NET_TEST_CHECK(drive_task(loop, write_all_coro(cli, m1, sizeof(m1))).has_value());
    auto r3 = drive_task(loop, pbuf_read_full(srv, ring.bgid(), NormalMshotRing::slab_bytes()));
    NET_TEST_CHECK(r3.has_value() && r3->from_pbuf_ring && r3->bytes == sizeof(m1));
    ring.release_raw(r3->bid);

    std::byte plain_rx[48]{};
    auto read_plain = [&](TcpStream& s) noexcept -> cxx::coro::ExpectedTask<std::size_t> {
        co_return co_await s.async_read_exact(cxx::Span<std::byte>(plain_rx, sizeof(plain_rx)));
    };
    TaskRunner<cxx::Expected<std::size_t, cxx::Error>> prd;
    prd.start(read_plain(srv));
    NET_TEST_CHECK(loop.poll_once(0).has_value());
    NET_TEST_CHECK(drive_task(loop, write_all_coro(cli, m2, sizeof(m2))).has_value());
    while (!prd.is_done()) {
        NET_TEST_CHECK(loop.poll_once(5).has_value());
    }
    auto r4 = prd.take_result();
    NET_TEST_CHECK(r4.has_value() && *r4 == sizeof(m2));
    NET_TEST_CHECK(std::memcmp(plain_rx, m2, sizeof(m2)) == 0);

    NET_TEST_CHECK(cli.close().has_value());
    NET_TEST_CHECK(srv.close().has_value());
    NET_TEST_CHECK(listener->close().has_value());
    ring.unregister();
}

// 6. RB-2 regression: > kMshotQueueCap (32) burst with 64-entry PBUF_RING + clean EOF (0 dropped bytes).
void test_rb2_mshot_queue_burst_no_drop(NetLoop& loop, const UringCapabilities& caps) noexcept {
    if (!caps.has_pbuf_ring) {
        return;
    }
    using BurstRing = ProvidedBufRing<256u, 64u>;
    static BurstRing bring;
    NET_TEST_CHECK(bring.register_with(loop.reactor(), 3u).has_value());

    auto listener = TcpListener::bind(loop, Endpoint::loopback_v4(0u));
    NET_TEST_CHECK(listener.has_value());
    TcpStream srv;
    TcpStream cli;
    setup_pair(loop, *listener, srv, cli);

    constexpr std::size_t kSegs = 48u;
    constexpr std::size_t kSegBytes = 128u;
    constexpr std::size_t kTotal = kSegs * kSegBytes;
    std::byte tx[kTotal]{};
    std::byte rx[kTotal]{};
    for (std::size_t i = 0u; i < kTotal; ++i) {
        tx[i] = static_cast<std::byte>((i * 41u + 9u) & 0xFFu);
    }

    // Arm initial RECV_MULTISHOT, then burst all 48 segments + FIN before server drains!
    TaskRunner<cxx::Expected<PbufReadResult, cxx::Error>> first_rd;
    first_rd.start(pbuf_read_full(srv, bring.bgid(), BurstRing::slab_bytes()));
    NET_TEST_CHECK(loop.poll_once(0).has_value());

    for (std::size_t s = 0u; s < kSegs; ++s) {
        NET_TEST_CHECK(drive_task(loop, write_all_coro(cli, tx + s * kSegBytes, kSegBytes)).has_value());
    }
    NET_TEST_CHECK(cli.shutdown_write().has_value());

    std::size_t rx_off = 0u;
    while (!first_rd.is_done()) {
        NET_TEST_CHECK(loop.poll_once(5).has_value());
    }
    auto fr = first_rd.take_result();
    NET_TEST_CHECK(fr.has_value() && fr->from_pbuf_ring && fr->bytes > 0u);
    std::memcpy(rx + rx_off, bring.buffer_ptr(fr->bid), fr->bytes);
    rx_off += fr->bytes;
    bring.release_raw(fr->bid);

    bool saw_eof = false;
    while (!saw_eof) {
        auto pr = drive_task(loop, pbuf_read_full(srv, bring.bgid(), BurstRing::slab_bytes()));
        NET_TEST_CHECK(pr.has_value());
        if (pr->bytes == 0u) {
            if (pr->from_pbuf_ring) {
                bring.release_raw(pr->bid);
            }
            saw_eof = true;
        } else {
            NET_TEST_CHECK(pr->from_pbuf_ring && rx_off + pr->bytes <= kTotal);
            std::memcpy(rx + rx_off, bring.buffer_ptr(pr->bid), pr->bytes);
            rx_off += pr->bytes;
            bring.release_raw(pr->bid);
        }
    }
    NET_TEST_CHECK(rx_off == kTotal);
    NET_TEST_CHECK(std::memcmp(tx, rx, kTotal) == 0);

    NET_TEST_CHECK(cli.close().has_value());
    NET_TEST_CHECK(srv.close().has_value());
    NET_TEST_CHECK(listener->close().has_value());
    bring.unregister();
}

// 7. RB-3 regression: suspend_read() + immediate resume_read() before -ECANCELED CQE must not fail or hang healthy read.
void test_rb3_suspend_resume_self_cancel_race(NetLoop& loop, const UringCapabilities& caps) noexcept {
    if (!caps.has_pbuf_ring) {
        return;
    }
    static NormalMshotRing ring;
    NET_TEST_CHECK(ring.register_with(loop.reactor(), 3u).has_value());

    auto listener = TcpListener::bind(loop, Endpoint::loopback_v4(0u));
    NET_TEST_CHECK(listener.has_value());
    TcpStream srv;
    TcpStream cli;
    setup_pair(loop, *listener, srv, cli);

    // Activate RECV_MULTISHOT on srv.
    const std::byte init_b{0xAB};
    NET_TEST_CHECK(drive_task(loop, write_all_coro(cli, &init_b, 1u)).has_value());
    auto r0 = drive_task(loop, pbuf_read_full(srv, ring.bgid(), NormalMshotRing::slab_bytes()));
    NET_TEST_CHECK(r0.has_value() && r0->bytes == 1u);
    ring.release_raw(r0->bid);

    // Repeat suspend -> immediate resume -> healthy PbufReadAwaiter 10 times so -ECANCELED
    // arrives while kSlotReadSuspended == 0 and a healthy read_op is armed!
    for (int i = 0; i < 10; ++i) {
        NET_TEST_CHECK(srv.suspend_read().has_value());
        NET_TEST_CHECK(srv.resume_read().has_value());
        TaskRunner<cxx::Expected<PbufReadResult, cxx::Error>> rd;
        rd.start(pbuf_read_full(srv, ring.bgid(), NormalMshotRing::slab_bytes()));
        NET_TEST_CHECK(loop.poll_once(0).has_value());

        const std::byte payload[4] = {
            std::byte{0xC0}, static_cast<std::byte>(i), std::byte{0xDE}, std::byte{0x01}
        };
        NET_TEST_CHECK(drive_task(loop, write_all_coro(cli, payload, sizeof(payload))).has_value());
        while (!rd.is_done()) {
            NET_TEST_CHECK(loop.poll_once(10).has_value());
        }
        auto rr = rd.take_result();
        NET_TEST_CHECK(rr.has_value() && rr->from_pbuf_ring && rr->bytes == sizeof(payload));
        NET_TEST_CHECK(std::memcmp(ring.buffer_ptr(rr->bid), payload, sizeof(payload)) == 0);
        ring.release_raw(rr->bid);
    }

    NET_TEST_CHECK(cli.close().has_value());
    NET_TEST_CHECK(srv.close().has_value());
    NET_TEST_CHECK(listener->close().has_value());
    ring.unregister();
}

// 8. RB-4 regression: -ENOBUFS with zero replenish must NOT spin-rearm in wait_and_dispatch().
void test_rb4_enobufs_zero_replenish_no_spin(NetLoop& loop, const UringCapabilities& caps) noexcept {
    if (!caps.has_pbuf_ring || !caps.has_recv_multishot) {
        return;
    }
    static TinyMshotRing tring;
    NET_TEST_CHECK(tring.register_with(loop.reactor(), 3u).has_value());

    auto listener = TcpListener::bind(loop, Endpoint::loopback_v4(0u));
    NET_TEST_CHECK(listener.has_value());
    TcpStream srv;
    TcpStream cli;
    setup_pair(loop, *listener, srv, cli);

    // Write 6 chunks of 256B while holding the first 4 bids to exhaust TinyMshotRing (4 entries).
    std::byte tx[6u * 256u]{};
    std::memset(tx, 0x3C, sizeof(tx));
    TaskRunner<cxx::Status> wt;
    wt.start(write_all_coro(cli, tx, sizeof(tx)));

    uint16_t held[4]{};
    std::size_t got_bytes = 0u;
    for (int i = 0; i < 4; ++i) {
        auto pr = drive_task(loop, pbuf_read_full(srv, tring.bgid(), TinyMshotRing::slab_bytes()));
        NET_TEST_CHECK(pr.has_value() && pr->from_pbuf_ring && pr->bytes > 0u);
        held[i] = pr->bid;
        got_bytes += pr->bytes;
    }
    // Pump once to observe -ENOBUFS.
    NET_TEST_CHECK(loop.poll_once(2).has_value());
    const uint64_t enobufs_before = loop.reactor().zero_copy_stats().pbuf_enobufs_rearms;

    // Poll 10 times WITHOUT replenishing any buffer: must NOT rearm or increment pbuf_enobufs_rearms!
    for (int p = 0; p < 10; ++p) {
        NET_TEST_CHECK(loop.poll_once(1).has_value());
    }
    const uint64_t enobufs_after = loop.reactor().zero_copy_stats().pbuf_enobufs_rearms;
    NET_TEST_CHECK(enobufs_after == enobufs_before);

    // Now release the 4 held buffers -> auto-rearms and finishes reading remaining bytes!
    for (int i = 0; i < 4; ++i) {
        tring.release_raw(held[i]);
    }
    while (got_bytes < sizeof(tx)) {
        auto pr = drive_task(loop, pbuf_read_full(srv, tring.bgid(), TinyMshotRing::slab_bytes()));
        NET_TEST_CHECK(pr.has_value() && pr->from_pbuf_ring && pr->bytes > 0u);
        got_bytes += pr->bytes;
        tring.release_raw(pr->bid);
    }
    while (!wt.is_done()) {
        NET_TEST_CHECK(loop.poll_once(5).has_value());
    }
    NET_TEST_CHECK(wt.take_result().has_value());

    NET_TEST_CHECK(cli.close().has_value());
    NET_TEST_CHECK(srv.close().has_value());
    NET_TEST_CHECK(listener->close().has_value());
    tring.unregister();
}

// 9. RB-5 regression: unregister_pbuf_ring(0) retires armed multishot & single-shot pbuf ops cleanly
//    without touching unrelated non-pbuf single-shot ops (bgid == 0 guard).
void test_rb5_unregister_pbuf_ring_retires_armed_op(NetLoop& loop, const UringCapabilities& caps) noexcept {
    if (!caps.has_pbuf_ring) {
        return;
    }
    static NormalMshotRing ring;
    NET_TEST_CHECK(ring.register_with(loop.reactor(), 0u).has_value());

    auto listener = TcpListener::bind(loop, Endpoint::loopback_v4(0u));
    NET_TEST_CHECK(listener.has_value());
    TcpStream srv_ms, cli_ms;
    TcpStream srv_ss, cli_ss;
    TcpStream srv_plain, cli_plain;
    setup_pair(loop, *listener, srv_ms, cli_ms);
    setup_pair(loop, *listener, srv_ss, cli_ss);
    setup_pair(loop, *listener, srv_plain, cli_plain);

    TaskRunner<cxx::Expected<PbufReadResult, cxx::Error>> armed_ms;
    TaskRunner<cxx::Expected<PbufReadResult, cxx::Error>> armed_ss;
    std::byte plain_rx[8]{};
    auto read_plain = [&](TcpStream& s) noexcept -> cxx::coro::ExpectedTask<std::size_t> {
        co_return co_await s.async_read_exact(cxx::Span<std::byte>(plain_rx, sizeof(plain_rx)));
    };
    TaskRunner<cxx::Expected<std::size_t, cxx::Error>> armed_plain;

    armed_ms.start(pbuf_read_full(srv_ms, 0u, NormalMshotRing::slab_bytes())); // multishot pbuf (bgid=0)
    armed_ss.start(pbuf_read_full(srv_ss, 0u, 64u));                          // single-shot pbuf (bgid=0)
    armed_plain.start(read_plain(srv_plain));                                 // unrelated plain single-shot read
    NET_TEST_CHECK(loop.poll_once(0).has_value());
    NET_TEST_CHECK(!armed_ms.is_done() && !armed_ss.is_done() && !armed_plain.is_done());

    // Unregister bgid=0 while all three ops are armed!
    ring.unregister();

    while (!armed_ms.is_done() || !armed_ss.is_done()) {
        NET_TEST_CHECK(loop.poll_once(5).has_value());
    }
    auto res_ms = armed_ms.take_result();
    auto res_ss = armed_ss.take_result();
    NET_TEST_CHECK(!res_ms.has_value() && res_ms.error() == cxx::Error::cancelled);
    NET_TEST_CHECK(!res_ss.has_value() && res_ss.error() == cxx::Error::cancelled);

    // Unrelated plain single-shot read MUST still be alive and receive its payload cleanly!
    NET_TEST_CHECK(!armed_plain.is_done());
    const std::byte plain_tx[8] = {
        std::byte{1}, std::byte{2}, std::byte{3}, std::byte{4},
        std::byte{5}, std::byte{6}, std::byte{7}, std::byte{8},
    };
    NET_TEST_CHECK(drive_task(loop, write_all_coro(cli_plain, plain_tx, sizeof(plain_tx))).has_value());
    while (!armed_plain.is_done()) {
        NET_TEST_CHECK(loop.poll_once(5).has_value());
    }
    auto res_plain = armed_plain.take_result();
    NET_TEST_CHECK(res_plain.has_value() && *res_plain == sizeof(plain_tx));
    NET_TEST_CHECK(std::memcmp(plain_tx, plain_rx, sizeof(plain_tx)) == 0);
    NET_TEST_CHECK(loop.active_ops() == 0u);

    NET_TEST_CHECK(cli_plain.close().has_value());
    NET_TEST_CHECK(srv_plain.close().has_value());
    NET_TEST_CHECK(cli_ss.close().has_value());
    NET_TEST_CHECK(srv_ss.close().has_value());
    NET_TEST_CHECK(cli_ms.close().has_value());
    NET_TEST_CHECK(srv_ms.close().has_value());
    NET_TEST_CHECK(listener->close().has_value());
}

cxx::coro::ExpectedTask<PbufReadResult> pbuf_read_full_with_timeout(
    NetLoop& loop, cxx::EngineRef eng, uint64_t ms,
    TcpStream& s, uint16_t bgid, std::size_t slab_bytes) noexcept {
    co_return co_await net::with_timeout(
        loop, eng, ms, PbufReadAwaiter(s, bgid, slab_bytes));
}

// 9. T2: net::with_timeout & CoroEnv::cancel on multishot PbufReadAwaiter (including inline ms->queue fast path).
void test_multishot_with_timeout_and_env_cancel(
    NetLoop& loop, cxx::EngineRef eng, const UringCapabilities& caps) noexcept {
    if (!caps.has_pbuf_ring) {
        return;
    }
    static NormalMshotRing ring;
    NET_TEST_CHECK(ring.register_with(loop.reactor(), 5u).has_value());

    auto listener = TcpListener::bind(loop, Endpoint::loopback_v4(0u));
    NET_TEST_CHECK(listener.has_value());
    TcpStream srv;
    TcpStream cli;
    setup_pair(loop, *listener, srv, cli);

    // Path 1a: Arm multishot PbufReadAwaiter wrapped in net::with_timeout (async completion).
    const std::byte m1[32] = {std::byte{0x10}, std::byte{0x20}, std::byte{0x30}, std::byte{0x40}};
    const std::byte m2[32] = {std::byte{0xA1}, std::byte{0xB2}, std::byte{0xC3}, std::byte{0xD4}};
    {
        TaskRunner<cxx::Expected<PbufReadResult, cxx::Error>> rd;
        rd.start(pbuf_read_full_with_timeout(
            loop, eng, 1000u, srv, ring.bgid(), NormalMshotRing::slab_bytes()));
        NET_TEST_CHECK(loop.poll_once(0).has_value());
        NET_TEST_CHECK(drive_task(loop, write_all_coro(cli, m1, sizeof(m1))).has_value());
        while (!rd.is_done()) {
            NET_TEST_CHECK(loop.poll_once(5).has_value());
        }
        auto r1 = rd.take_result();
        NET_TEST_CHECK(r1.has_value() && r1->from_pbuf_ring && r1->bytes == sizeof(m1));
        NET_TEST_CHECK(std::memcmp(ring.buffer_ptr(r1->bid), m1, sizeof(m1)) == 0);
        ring.release_raw(r1->bid);
    }

    // Path 1b: Send m2 while multishot SQE is active so it buffers in ms->queue,
    // then read via net::with_timeout (exercises synchronous await_suspend() == false in NetOpTimeoutAwaiter!).
    {
        NET_TEST_CHECK(drive_task(loop, write_all_coro(cli, m2, sizeof(m2))).has_value());
        NET_TEST_CHECK(loop.poll_once(5).has_value());
        auto r2 = drive_task(
            loop,
            pbuf_read_full_with_timeout(
                loop, eng, 1000u, srv, ring.bgid(), NormalMshotRing::slab_bytes()));
        NET_TEST_CHECK(r2.has_value() && r2->from_pbuf_ring && r2->bytes == sizeof(m2));
        NET_TEST_CHECK(std::memcmp(ring.buffer_ptr(r2->bid), m2, sizeof(m2)) == 0);
        ring.release_raw(r2->bid);
    }

    // Path 2: Timeout trigger while multishot PbufReadAwaiter is armed with no incoming data.
    {
        auto r_to = drive_task(
            loop,
            pbuf_read_full_with_timeout(
                loop, eng, 20u, srv, ring.bgid(), NormalMshotRing::slab_bytes()));
        NET_TEST_CHECK(!r_to.has_value() && r_to.error() == cxx::Error::timeout);
        NET_TEST_CHECK(loop.poll_once(0).has_value());
    }

    // Path 3: Live cross-thread CoroEnv::cancel propagates into multishot PbufReadAwaiter.
    {
        cxx::coro::CancelSource cs;
        cxx::coro::CoroEnv env{};
        env.cancel = cs.token();
        TaskRunner<cxx::Expected<PbufReadResult, cxx::Error>> rd;
        rd.start(pbuf_read_full(srv, ring.bgid(), NormalMshotRing::slab_bytes()), &env);
        NET_TEST_CHECK(loop.poll_once(0).has_value());
        std::thread canceller([&]() {
            std::this_thread::yield();
            (void)cs.request_cancel(cxx::Error::cancelled);
        });
        while (!rd.is_done()) {
            NET_TEST_CHECK(loop.poll_once(5).has_value());
        }
        canceller.join();
        auto r_c = rd.take_result();
        NET_TEST_CHECK(!r_c.has_value() && r_c.error() == cxx::Error::cancelled);
    }

    NET_TEST_CHECK(cli.close().has_value());
    NET_TEST_CHECK(srv.close().has_value());
    NET_TEST_CHECK(listener->close().has_value());
    ring.unregister();
}

// 10. NB-8 regression: AcceptAwaiter::await_ready() drains buffered ms->queue instead of bypassing via accept4().
void test_nb8_accept_drains_mshot_queue_fifo(
    NetLoop& loop, const UringCapabilities& caps) noexcept {
    if (!caps.has_accept_multishot) {
        return;
    }
    auto listener = TcpListener::bind(loop, Endpoint::loopback_v4(0u));
    NET_TEST_CHECK(listener.has_value());
    auto ep = listener->local_endpoint();
    NET_TEST_CHECK(ep.has_value());

    // Arm initial accept to establish IORING_ACCEPT_MULTISHOT on the listener.
    TaskRunner<cxx::Expected<TcpStream, cxx::Error>> first_acc;
    first_acc.start(accept_one(*listener));
    NET_TEST_CHECK(loop.poll_once(0).has_value());

    constexpr int kConns = 6;
    TaskRunner<cxx::Expected<TcpStream, cxx::Error>> clis[kConns];
    for (int i = 0; i < kConns; ++i) {
        clis[i].start(connect_one(loop, *ep));
    }
    while (!first_acc.is_done()) {
        NET_TEST_CHECK(loop.poll_once(10).has_value());
    }
    // Give io_uring poll ticks so remaining connects harvest into ms->queue (generous bound for TSan).
    for (int p = 0; p < 20 && !loop.reactor().has_buffered_multishot(
                                  listener->slot_index(), listener->slot_generation()); ++p) {
        NET_TEST_CHECK(loop.poll_once(5).has_value());
    }
    NET_TEST_CHECK(loop.reactor().has_buffered_multishot(
        listener->slot_index(), listener->slot_generation()));

    TcpStream srvs[kConns];
    auto first_sr = first_acc.take_result();
    NET_TEST_CHECK(first_sr.has_value());
    srvs[0] = std::move(*first_sr);

    // Each subsequent async_accept MUST drain ms->queue cleanly rather than bypassing it with accept4().
    for (int i = 1; i < kConns; ++i) {
        auto ar = drive_task(loop, accept_one(*listener));
        NET_TEST_CHECK(ar.has_value());
        srvs[i] = std::move(*ar);
    }
    NET_TEST_CHECK(!loop.reactor().has_buffered_multishot(
        listener->slot_index(), listener->slot_generation()));

    for (int i = 0; i < kConns; ++i) {
        while (!clis[i].is_done()) {
            NET_TEST_CHECK(loop.poll_once(10).has_value());
        }
        auto cr = clis[i].take_result();
        NET_TEST_CHECK(cr.has_value());
        NET_TEST_CHECK(cr->close().has_value());
        NET_TEST_CHECK(srvs[i].close().has_value());
    }
    NET_TEST_CHECK(listener->close().has_value());
}

// 11. v1.2.0: Break 128 Multishot hard limit -> 512 simultaneous connections with 0 downgrade.
void test_v120_multishot_512_conns_no_downgrade(const UringCapabilities& default_caps) noexcept {
#if !defined(_WIN32)
    static_assert(sizeof(FdSlot) == 32u && alignof(FdSlot) == 8u,
                  "POSIX FdSlot must remain exact 32B / align 8B");
#endif
    if (!default_caps.is_io_uring) {
        return;
    }

    uint32_t kConns = 512u;
#if !defined(_WIN32)
    struct rlimit rl{};
    if (::getrlimit(RLIMIT_NOFILE, &rl) == 0) {
        if (rl.rlim_cur < 4096u && rl.rlim_max > rl.rlim_cur) {
            struct rlimit target = rl;
            target.rlim_cur = (rl.rlim_max == RLIM_INFINITY || rl.rlim_max > 4096u)
                ? static_cast<rlim_t>(4096u)
                : rl.rlim_max;
            if (::setrlimit(RLIMIT_NOFILE, &target) == 0) {
                rl = target;
            }
        }
        if (rl.rlim_cur != RLIM_INFINITY) {
            const uint32_t max_pairs = (rl.rlim_cur > 64u)
                ? static_cast<uint32_t>((rl.rlim_cur - 64u) / 2u)
                : 128u;
            kConns = std::min<uint32_t>(512u, max_pairs);
        }
    }
#endif
    NET_TEST_CHECK(kConns > 256u);

    NetLoopConfig cfg{};
    cfg.max_fds = std::max<uint32_t>(2048u, kConns * 2u + 128u);
    NetLoop loop;
    NET_TEST_CHECK(loop.init(cfg).has_value());
    NET_TEST_CHECK(loop.poll_once(0).has_value());

    const UringCapabilities caps = loop.reactor().uring_capabilities();
    auto listener = TcpListener::bind(loop, Endpoint::loopback_v4(0u));
    NET_TEST_CHECK(listener.has_value());
    auto ep = listener->local_endpoint();
    NET_TEST_CHECK(ep.has_value());

    using BigRing = ProvidedBufRing<1024u, 1024u>;
    static BigRing ring;
    if (caps.has_pbuf_ring) {
        NET_TEST_CHECK(ring.register_with(loop.reactor(), 6u).has_value());
    }

    std::vector<TcpStream> srvs(kConns);
    std::vector<TcpStream> clis(kConns);

    // Connect kConns pairs in batches of 32 while keeping all established streams open simultaneously.
    constexpr uint32_t kBatch = 32u;
    for (uint32_t base = 0u; base < kConns; base += kBatch) {
        const uint32_t batch = std::min<uint32_t>(kBatch, kConns - base);
        TaskRunner<cxx::Expected<TcpStream, cxx::Error>> accs[kBatch];
        TaskRunner<cxx::Expected<TcpStream, cxx::Error>> cons[kBatch];
        for (uint32_t j = 0u; j < batch; ++j) {
            cons[j].start(connect_one(loop, *ep));
        }
        for (uint32_t j = 0u; j < batch; ++j) {
            accs[j].start(accept_one(*listener));
            while (!accs[j].is_done()) {
                NET_TEST_CHECK(loop.poll_once(10).has_value());
            }
            auto ar = accs[j].take_result();
            NET_TEST_CHECK(ar.has_value());
            srvs[base + j] = std::move(*ar);
        }
        for (uint32_t j = 0u; j < batch; ++j) {
            while (!cons[j].is_done()) {
                NET_TEST_CHECK(loop.poll_once(10).has_value());
            }
            auto cr = cons[j].take_result();
            NET_TEST_CHECK(cr.has_value());
            clis[base + j] = std::move(*cr);
        }
    }

    if (caps.has_pbuf_ring) {
        // Arm PbufReadAwaiter on ALL 512 server streams simultaneously (>128 old limit!).
        std::vector<TaskRunner<cxx::Expected<PbufReadResult, cxx::Error>>> rds(kConns);
        for (uint32_t i = 0u; i < kConns; ++i) {
            rds[i].start(pbuf_read_full(srvs[i], ring.bgid(), BigRing::slab_bytes()));
        }
        NET_TEST_CHECK(loop.poll_once(0).has_value());

        for (uint32_t i = 0u; i < kConns; ++i) {
            std::byte msg[16]{};
            msg[0] = static_cast<std::byte>(i & 0xFFu);
            msg[1] = static_cast<std::byte>((i >> 8u) & 0xFFu);
            auto wr = clis[i].try_write(cxx::Span<const std::byte>(msg, sizeof(msg)));
            NET_TEST_CHECK(wr.has_value() && *wr == sizeof(msg));
        }

        uint32_t done_cnt = 0u;
        while (done_cnt < kConns) {
            NET_TEST_CHECK(loop.poll_once(10).has_value());
            done_cnt = 0u;
            for (uint32_t i = 0u; i < kConns; ++i) {
                if (rds[i].is_done()) {
                    ++done_cnt;
                }
            }
        }
        for (uint32_t i = 0u; i < kConns; ++i) {
            auto r = rds[i].take_result();
            NET_TEST_CHECK(r.has_value() && r->from_pbuf_ring && r->bytes == 16u);
            const std::byte* p = ring.buffer_ptr(r->bid);
            NET_TEST_CHECK(p[0] == static_cast<std::byte>(i & 0xFFu) &&
                           p[1] == static_cast<std::byte>((i >> 8u) & 0xFFu));
            ring.release_raw(r->bid);
        }
    }

    const ZeroCopyStats zc = loop.reactor().zero_copy_stats();
    if (caps.has_recv_multishot && caps.has_pbuf_ring) {
        NET_TEST_CHECK(zc.multishot_recvs >= kConns);
    }

    for (uint32_t i = 0u; i < kConns; ++i) {
        NET_TEST_CHECK(clis[i].close().has_value());
        NET_TEST_CHECK(srvs[i].close().has_value());
    }
    NET_TEST_CHECK(listener->close().has_value());
    if (caps.has_pbuf_ring) {
        ring.unregister();
    }
    NET_TEST_CHECK(loop.active_fds() == 0u);
    NET_TEST_CHECK(loop.active_ops() == 0u);
    NET_TEST_CHECK(loop.shutdown().has_value());
}

cxx::coro::ExpectedTask<std::size_t> writev_all_coro(
    TcpStream& s, cxx::Span<const IoVec> iovs) noexcept {
    co_return co_await s.async_writev_all(iovs);
}

cxx::coro::ExpectedTask<std::size_t> read_exact_coro(
    TcpStream& s, std::byte* dst, std::size_t n) noexcept {
    co_return co_await s.async_read_exact(cxx::Span<std::byte>(dst, n));
}

// 12. v1.2.0: enable_single_issuer_defer=false keeps FIXED_FILES/MSG_RING/MULTISHOT/REGISTER_RING_FDS
// active AND exercises native io_uring writev (IORING_OP_SENDMSG).
void test_v120_defer_off_and_native_writev(const UringCapabilities& default_caps) noexcept {
    if (!default_caps.is_io_uring) {
        return;
    }

    NetLoopConfig cfg{};
    cfg.uring_tuning.enable_single_issuer_defer = false;
    NetLoop loop;
    NET_TEST_CHECK(loop.init(cfg).has_value());
    NET_TEST_CHECK(loop.poll_once(0).has_value());

    const UringCapabilities caps = loop.reactor().uring_capabilities();
    NET_TEST_CHECK(caps.is_io_uring);
    NET_TEST_CHECK(!caps.has_single_issuer_defer);
    NET_TEST_CHECK(caps.has_fixed_files == default_caps.has_fixed_files);
    NET_TEST_CHECK(caps.has_msg_ring_wake == default_caps.has_msg_ring_wake);
    NET_TEST_CHECK(caps.has_accept_multishot == default_caps.has_accept_multishot);
    NET_TEST_CHECK(caps.has_recv_multishot == default_caps.has_recv_multishot);
    NET_TEST_CHECK(caps.has_registered_ring_fd == default_caps.has_registered_ring_fd);

    auto listener = TcpListener::bind(loop, Endpoint::loopback_v4(0u));
    NET_TEST_CHECK(listener.has_value());
    TcpStream srv;
    TcpStream cli;
    setup_pair(loop, *listener, srv, cli);

    // 8-chunk scatter-gather burst (256 KiB total) to exercise backpressured IORING_OP_SENDMSG writev.
    constexpr std::size_t kChunk = 32768u;
    constexpr std::size_t kTotal = kChunk * kMaxIoVecs;
    std::vector<std::byte> tx(kTotal);
    std::vector<std::byte> rx(kTotal);
    for (std::size_t i = 0u; i < kTotal; ++i) {
        tx[i] = static_cast<std::byte>((i * 13u + 5u) & 0xFFu);
    }
    IoVec iovs[kMaxIoVecs]{};
    for (std::size_t i = 0u; i < kMaxIoVecs; ++i) {
        iovs[i].base = tx.data() + i * kChunk;
        iovs[i].len = kChunk;
    }

    TaskRunner<cxx::Expected<std::size_t, cxx::Error>> wt;
    TaskRunner<cxx::Expected<std::size_t, cxx::Error>> rt;
    wt.start(writev_all_coro(cli, cxx::Span<const IoVec>(iovs, kMaxIoVecs)));
    rt.start(read_exact_coro(srv, rx.data(), rx.size()));
    while (!wt.is_done() || !rt.is_done()) {
        NET_TEST_CHECK(loop.poll_once(10).has_value());
    }
    auto wr = wt.take_result();
    auto rr = rt.take_result();
    NET_TEST_CHECK(wr.has_value() && *wr == kTotal);
    NET_TEST_CHECK(rr.has_value() && *rr == kTotal);
    NET_TEST_CHECK(std::memcmp(tx.data(), rx.data(), kTotal) == 0);

    NET_TEST_CHECK(cli.close().has_value());
    NET_TEST_CHECK(srv.close().has_value());
    NET_TEST_CHECK(listener->close().has_value());
    NET_TEST_CHECK(loop.active_fds() == 0u);
    NET_TEST_CHECK(loop.active_ops() == 0u);
    NET_TEST_CHECK(loop.shutdown().has_value());
}

} // namespace

int main() {
    cxx::EngineConfig ecfg{};
    ecfg.compute_threads = 2u;
    auto eng = cxx::Engine::create(ecfg);
    NET_TEST_CHECK(eng.has_value());

    NetLoop loop;
    NET_TEST_CHECK(loop.init().has_value());
    NET_TEST_CHECK(loop.poll_once(0).has_value());

    const UringCapabilities caps = loop.reactor().uring_capabilities();
    std::printf(
        "test_net_io_uring_multishot: is_io_uring=%d accept_mshot=%d recv_mshot=%d pbuf=%d reg_ring_fd=%d\n",
        caps.is_io_uring ? 1 : 0,
        caps.has_accept_multishot ? 1 : 0,
        caps.has_recv_multishot ? 1 : 0,
        caps.has_pbuf_ring ? 1 : 0,
        caps.has_registered_ring_fd ? 1 : 0);

    if (!caps.is_io_uring) {
        NET_TEST_CHECK(!caps.has_accept_multishot);
        NET_TEST_CHECK(!caps.has_recv_multishot);
        NET_TEST_CHECK(!caps.has_registered_ring_fd);
        NET_TEST_CHECK(loop.shutdown().has_value());
        std::printf("test_net_io_uring_multishot PASS (non-io_uring backend)\n");
        return 0;
    }

    test_multishot_accept_burst(loop, caps);
    test_multishot_recv_and_enobufs_rearm(loop, caps);
    test_multishot_cancel_and_close_quiesce_chaos(loop, caps);
    test_rb1_multishot_to_singleshot_mix(loop, caps);
    test_rb2_mshot_queue_burst_no_drop(loop, caps);
    test_rb3_suspend_resume_self_cancel_race(loop, caps);
    test_rb4_enobufs_zero_replenish_no_spin(loop, caps);
    test_rb5_unregister_pbuf_ring_retires_armed_op(loop, caps);
    test_multishot_with_timeout_and_env_cancel(loop, eng->ref(), caps);
    test_nb8_accept_drains_mshot_queue_fifo(loop, caps);

    NET_TEST_CHECK(loop.active_fds() == 0u);
    NET_TEST_CHECK(loop.active_ops() == 0u);
    NET_TEST_CHECK(loop.shutdown().has_value());

    test_multishot_disable_fallback();
    test_v120_multishot_512_conns_no_downgrade(caps);
    test_v120_defer_off_and_native_writev(caps);

    std::printf("test_net_io_uring_multishot PASS\n");
    return 0;
}
