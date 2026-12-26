/*
 * Sluice v1.7.0 io_uring Deepening Test (W1-URING-DEEP / C5):
 *   1. 3-Tier io_uring setup cascade:
 *      - Tier 1: SINGLE_ISSUER | DEFER_TASKRUN | R_DISABLED
 *      - Tier 2: COOP_TASKRUN | TASKRUN_FLAG (SLUICE_NET_URING_DISABLE_DEFER=1)
 *      - Tier 3: Legacy CLAMP (SLUICE_NET_URING_FORCE_LEGACY=1)
 *   2. IORING_OP_READ_FIXED + async_read_fixed():
 *      - Normal fixed-buffer read & sub-slice read
 *      - Out-of-bounds index / pointer / length rejection (Error::invalid_arg)
 *      - unregister_fixed_buffers() quiescing an in-flight read_fixed op safely
 *      - Smooth fallback when fixed buffers are not registered (and on epoll)
 *   3. UDP IORING_OP_RECVMSG + IORING_RECV_MULTISHOT + PBUF_RING (async_recv_udp_pbuf):
 *      - Burst datagram reception with zero-copy pbuf slice + peer addr verification
 *      - Oversized datagram MSG_TRUNC truncation flag & counter
 *      - Small PBUF_RING -ENOBUFS lazy rearm after release_raw()
 *      - Concurrent CancelSource cancellation & close with 0 pbuf leak
 */

#include <sluice/cxx.hpp>
#include <sluice/cxx/coro.hpp>
#include <sluice/net.hpp>
#include <sluice/net/io_uring_zc.hpp>

#include <atomic>
#include <chrono>
#include <coroutine>
#include <cstddef>
#include <cstdint>
#include <cstdio>
#include <cstdlib>
#include <cstring>
#include <thread>
#include <utility>

namespace {

using namespace sluice::cxx;
using namespace sluice::cxx::coro;
using namespace sluice::net;

void check(bool cond, const char* expr, int line) noexcept {
    if (!cond) {
        std::fprintf(stderr, "test_net_v170_uring_deep FAILED at line %d: %s\n", line, expr);
        std::fflush(stderr);
        std::abort();
    }
}

#define CHECK(expr) check((expr), #expr, __LINE__)

struct DetachedTask {
    struct promise_type {
        DetachedTask get_return_object() noexcept { return {}; }
        std::suspend_never initial_suspend() noexcept { return {}; }
        std::suspend_never final_suspend() noexcept { return {}; }
        void return_void() noexcept {}
        void unhandled_exception() noexcept { std::abort(); }
    };
};

struct ScopedEnv {
    const char* name = nullptr;
    bool had_prev = false;
    char prev[64]{};

    ScopedEnv(const char* k, const char* v) noexcept : name(k) {
        const char* cur = std::getenv(k);
        if (cur != nullptr) {
            had_prev = true;
            std::strncpy(prev, cur, sizeof(prev) - 1u);
            prev[sizeof(prev) - 1u] = '\0';
        }
        if (v != nullptr) {
            (void)::setenv(k, v, 1);
        } else {
            (void)::unsetenv(k);
        }
    }

    ~ScopedEnv() noexcept {
        if (had_prev) {
            (void)::setenv(name, prev, 1);
        } else {
            (void)::unsetenv(name);
        }
    }
};

void run_tcp_echo_smoke(NetLoop& loop) noexcept {
    auto listener_exp = TcpListener::bind(loop, Endpoint::loopback_v4(0u));
    CHECK(listener_exp.has_value());
    TcpListener listener = std::move(*listener_exp);
    auto local_exp = listener.local_endpoint();
    CHECK(local_exp.has_value());
    const Endpoint addr = *local_exp;

    bool server_done = false;
    bool client_done = false;

    auto server_coro = [&]() -> DetachedTask {
        auto acc = co_await listener.async_accept();
        CHECK(acc.has_value());
        TcpStream srv = std::move(*acc);
        std::byte buf[32]{};
        auto rd = co_await srv.async_read(Span<std::byte>(buf, sizeof(buf)));
        CHECK(rd.has_value() && *rd == 5u);
        auto wr = co_await srv.async_write(Span<const std::byte>(buf, *rd));
        CHECK(wr.has_value() && *wr == 5u);
        server_done = true;
    };

    auto client_coro = [&]() -> DetachedTask {
        auto conn = co_await TcpStream::async_connect(loop, addr);
        CHECK(conn.has_value());
        TcpStream cli = std::move(*conn);
        const char msg[5] = {'h', 'e', 'l', 'l', 'o'};
        auto wr = co_await cli.async_write(
            Span<const std::byte>(reinterpret_cast<const std::byte*>(msg), 5u));
        CHECK(wr.has_value() && *wr == 5u);
        std::byte reply[16]{};
        auto rd = co_await cli.async_read(Span<std::byte>(reply, sizeof(reply)));
        CHECK(rd.has_value() && *rd == 5u);
        CHECK(std::memcmp(reply, msg, 5u) == 0);
        client_done = true;
    };

    auto t1 = server_coro();
    auto t2 = client_coro();
    (void)t1;
    (void)t2;

    for (int i = 0; i < 500 && (!server_done || !client_done); ++i) {
        CHECK(loop.poll_once(10).has_value());
    }
    CHECK(server_done && client_done);
}

void test_three_tier_cascade() noexcept {
    // Tier 1: default (DEFER_TASKRUN on Linux 6.1+)
    {
        ScopedEnv e1("SLUICE_NET_URING_FORCE_LEGACY", nullptr);
        ScopedEnv e2("SLUICE_NET_URING_DISABLE_DEFER", nullptr);
        ScopedEnv e3("SLUICE_NET_URING_DISABLE_COOP_TASKRUN", nullptr);
        NetLoop loop;
        CHECK(loop.init().has_value());
        const UringCapabilities caps = loop.reactor().uring_capabilities();
        if (caps.is_io_uring) {
            CHECK(caps.has_single_issuer_defer);
            CHECK(!caps.has_coop_taskrun);
            CHECK(caps.has_read_fixed);
        }
        run_tcp_echo_smoke(loop);
        CHECK(loop.shutdown().has_value());
    }

    // Tier 2: DISABLE_DEFER=1 -> COOP_TASKRUN | TASKRUN_FLAG (never combined with DEFER_TASKRUN)
    {
        ScopedEnv e1("SLUICE_NET_URING_FORCE_LEGACY", nullptr);
        ScopedEnv e2("SLUICE_NET_URING_DISABLE_DEFER", "1");
        ScopedEnv e3("SLUICE_NET_URING_DISABLE_COOP_TASKRUN", nullptr);
        NetLoop loop;
        CHECK(loop.init().has_value());
        const UringCapabilities caps = loop.reactor().uring_capabilities();
        if (caps.is_io_uring) {
            CHECK(!caps.has_single_issuer_defer);
            CHECK(caps.has_coop_taskrun);
        }
        run_tcp_echo_smoke(loop);
        CHECK(loop.shutdown().has_value());
    }

    // Tier 3: FORCE_LEGACY=1 -> plain CLAMP
    {
        ScopedEnv e1("SLUICE_NET_URING_FORCE_LEGACY", "1");
        ScopedEnv e2("SLUICE_NET_URING_DISABLE_DEFER", nullptr);
        ScopedEnv e3("SLUICE_NET_URING_DISABLE_COOP_TASKRUN", nullptr);
        NetLoop loop;
        CHECK(loop.init().has_value());
        const UringCapabilities caps = loop.reactor().uring_capabilities();
        if (caps.is_io_uring) {
            CHECK(!caps.has_single_issuer_defer);
            CHECK(!caps.has_coop_taskrun);
        }
        run_tcp_echo_smoke(loop);
        CHECK(loop.shutdown().has_value());
    }
    std::printf("PASS: test_three_tier_cascade\n");
}

void test_read_fixed_and_bounds_and_quiesce() noexcept {
    NetLoop loop;
    CHECK(loop.init().has_value());
    const UringCapabilities caps = loop.reactor().uring_capabilities();

    auto listener_exp = TcpListener::bind(loop, Endpoint::loopback_v4(0u));
    CHECK(listener_exp.has_value());
    TcpListener listener = std::move(*listener_exp);
    auto local_exp = listener.local_endpoint();
    CHECK(local_exp.has_value());
    const Endpoint addr = *local_exp;

    alignas(64) std::byte fixed_slab0[512]{};
    alignas(64) std::byte fixed_slab1[512]{};
    alignas(64) std::byte unreg_buf[128]{};

    // 1. Test fallback when fixed buffers are NOT registered yet
    {
        bool done_srv = false;
        bool done_cli = false;
        auto srv_fn = [&]() -> DetachedTask {
            auto acc = co_await listener.async_accept();
            CHECK(acc.has_value());
            TcpStream s = std::move(*acc);
            auto rd = co_await async_read_fixed(s, Span<std::byte>(unreg_buf, 16u), 0u);
            CHECK(rd.has_value() && *rd == 8u);
            CHECK(std::memcmp(unreg_buf, "fallback", 8u) == 0);
            done_srv = true;
        };
        auto cli_fn = [&]() -> DetachedTask {
            auto conn = co_await TcpStream::async_connect(loop, addr);
            CHECK(conn.has_value());
            TcpStream c = std::move(*conn);
            const char* payload = "fallback";
            auto wr = co_await c.async_write(
                Span<const std::byte>(reinterpret_cast<const std::byte*>(payload), 8u));
            CHECK(wr.has_value() && *wr == 8u);
            done_cli = true;
        };
        (void)srv_fn();
        (void)cli_fn();
        for (int i = 0; i < 500 && (!done_srv || !done_cli); ++i) {
            CHECK(loop.poll_once(10).has_value());
        }
        CHECK(done_srv && done_cli);
        if (caps.is_io_uring) {
            CHECK(loop.reactor().zero_copy_stats().read_fixed_fallbacks >= 1u);
        }
    }

    if (!caps.is_io_uring || !caps.has_read_fixed) {
        CHECK(listener.close().has_value());
        CHECK(loop.shutdown().has_value());
        std::printf("PASS: test_read_fixed_and_bounds_and_quiesce (non-io_uring fallback verified)\n");
        return;
    }

    // 2. Register 2 fixed buffers
    const IoVec vecs[2] = {
        {fixed_slab0, sizeof(fixed_slab0)},
        {fixed_slab1, sizeof(fixed_slab1)},
    };
    CHECK(loop.reactor().register_fixed_buffers(Span<const IoVec>(vecs, 2u)).has_value());

    // 3. Normal READ_FIXED (full buffer + interior slice) & out-of-bounds rejection
    {
        bool done_srv = false;
        bool done_cli = false;
        auto srv_fn = [&]() -> DetachedTask {
            auto acc = co_await listener.async_accept();
            CHECK(acc.has_value());
            TcpStream s = std::move(*acc);

            // Out-of-bounds index (>= 2) -> Error::invalid_arg
            auto bad_idx = co_await async_read_fixed(s, Span<std::byte>(fixed_slab0, 16u), 2u);
            CHECK(!bad_idx.has_value() && bad_idx.error() == Error::invalid_arg);

            // Pointer outside registered buffer -> Error::invalid_arg
            auto bad_ptr = co_await async_read_fixed(s, Span<std::byte>(unreg_buf, 16u), 0u);
            CHECK(!bad_ptr.has_value() && bad_ptr.error() == Error::invalid_arg);

            // Slice extending past end of registered buffer -> Error::invalid_arg
            auto bad_len = co_await async_read_fixed(
                s, Span<std::byte>(fixed_slab0 + 500u, 32u), 0u);
            CHECK(!bad_len.has_value() && bad_len.error() == Error::invalid_arg);

            // Valid interior slice read into fixed_slab1 + 64
            auto rd = co_await async_read_fixed(
                s, Span<std::byte>(fixed_slab1 + 64u, 64u), 1u);
            CHECK(rd.has_value() && *rd == 11u);
            CHECK(std::memcmp(fixed_slab1 + 64u, "read_fixed!", 11u) == 0);
            done_srv = true;
        };
        auto cli_fn = [&]() -> DetachedTask {
            auto conn = co_await TcpStream::async_connect(loop, addr);
            CHECK(conn.has_value());
            TcpStream c = std::move(*conn);
            const char* payload = "read_fixed!";
            auto wr = co_await c.async_write(
                Span<const std::byte>(reinterpret_cast<const std::byte*>(payload), 11u));
            CHECK(wr.has_value() && *wr == 11u);
            done_cli = true;
        };
        (void)srv_fn();
        (void)cli_fn();
        for (int i = 0; i < 500 && (!done_srv || !done_cli); ++i) {
            CHECK(loop.poll_once(10).has_value());
        }
        CHECK(done_srv && done_cli);
        CHECK(loop.reactor().zero_copy_stats().read_fixed_ops >= 1u);
    }

    // 4. unregister_fixed_buffers() quiescing an in-flight READ_FIXED op safely
    {
        bool armed_in_flight = false;
        bool done_srv = false;
        TcpStream held_cli{};
        bool cli_connected = false;
        CancelSource cs;

        auto srv_fn = [&]() -> DetachedTask {
            auto acc = co_await listener.async_accept();
            CHECK(acc.has_value());
            TcpStream s = std::move(*acc);
            armed_in_flight = true;
            auto rd = co_await async_read_fixed(
                s, Span<std::byte>(fixed_slab0, 64u), 0u, cs.token());
            CHECK(!rd.has_value() && rd.error() == Error::cancelled);
            done_srv = true;
        };
        auto cli_fn = [&]() -> DetachedTask {
            auto conn = co_await TcpStream::async_connect(loop, addr);
            CHECK(conn.has_value());
            held_cli = std::move(*conn);
            cli_connected = true;
        };
        (void)srv_fn();
        (void)cli_fn();
        for (int i = 0; i < 200 && (!armed_in_flight || !cli_connected); ++i) {
            CHECK(loop.poll_once(5).has_value());
        }
        CHECK(armed_in_flight && cli_connected);

        // Cancel from a helper thread slightly after unregister_fixed_buffers() enters quiesce loop.
        std::thread canceller([&]() noexcept {
            std::this_thread::sleep_for(std::chrono::milliseconds(15));
            cs.request_cancel();
        });
        loop.reactor().unregister_fixed_buffers();
        canceller.join();
        for (int i = 0; i < 100 && !done_srv; ++i) {
            CHECK(loop.poll_once(5).has_value());
        }
        CHECK(done_srv);
        (void)held_cli.close();
    }

    CHECK(listener.close().has_value());
    CHECK(loop.shutdown().has_value());
    std::printf("PASS: test_read_fixed_and_bounds_and_quiesce\n");
}

void test_udp_recvmsg_multishot_pbuf() noexcept {
    NetLoop loop;
    CHECK(loop.init().has_value());
    const UringCapabilities caps = loop.reactor().uring_capabilities();

    auto rx_exp = UdpSocket::bind(loop, SocketAddr::loopback_v4(0u));
    auto tx_exp = UdpSocket::bind(loop, SocketAddr::loopback_v4(0u));
    CHECK(rx_exp.has_value() && tx_exp.has_value());
    UdpSocket rx = std::move(*rx_exp);
    UdpSocket tx = std::move(*tx_exp);

    auto rx_addr_exp = rx.local_addr();
    auto tx_addr_exp = tx.local_addr();
    CHECK(rx_addr_exp.has_value() && tx_addr_exp.has_value());
    const SocketAddr rx_addr = *rx_addr_exp;
    const SocketAddr tx_addr = *tx_addr_exp;

    if (!caps.is_io_uring || !caps.has_pbuf_ring) {
        // On epoll/non-pbuf backends, async_recv_udp_pbuf must fail cleanly with Error::invalid_arg.
        bool got_invalid = false;
        auto probe = [&]() -> DetachedTask {
            auto r = co_await async_recv_udp_pbuf(rx, 1u);
            CHECK(!r.has_value() && r.error() == Error::invalid_arg);
            got_invalid = true;
        };
        (void)probe();
        CHECK(got_invalid);
        CHECK(rx.close().has_value());
        CHECK(tx.close().has_value());
        CHECK(loop.shutdown().has_value());
        std::printf("PASS: test_udp_recvmsg_multishot_pbuf (non-pbuf invalid_arg verified)\n");
        return;
    }

    // 1. Burst receive of 32 datagrams via async_recv_udp_pbuf
    {
        ProvidedBufRing<512u, 32u> ring{};
        CHECK(ring.register_with(loop.reactor(), 1u).has_value());

        constexpr uint32_t kBurst = 32u;
        uint32_t received = 0u;
        bool recv_done = false;

        auto rx_coro = [&]() -> DetachedTask {
            for (uint32_t i = 0u; i < kBurst; ++i) {
                auto res = co_await async_recv_udp_pbuf(rx, ring.bgid());
                CHECK(res.has_value());
                CHECK(res->from_pbuf_ring);
                CHECK(!res->truncated);
                CHECK(res->payload_len == sizeof(uint32_t));
                CHECK(res->peer.is_v4() && res->peer.port == tx_addr.port);
                uint32_t seq = 0u;
                std::memcpy(&seq, ring.buffer_ptr(res->bid) + res->payload_offset, sizeof(seq));
                CHECK(seq == i);
                ring.release_raw(res->bid);
                ++received;
            }
            recv_done = true;
        };
        (void)rx_coro();
        CHECK(loop.poll_once(0).has_value());

        for (uint32_t i = 0u; i < kBurst; ++i) {
            auto s = tx.try_send_to(
                Span<const std::byte>(reinterpret_cast<const std::byte*>(&i), sizeof(i)),
                rx_addr);
            CHECK(s.has_value() && *s == sizeof(i));
        }

        for (int iter = 0; iter < 500 && !recv_done; ++iter) {
            CHECK(loop.poll_once(10).has_value());
        }
        CHECK(recv_done && received == kBurst);
        if (loop.reactor().uring_capabilities().has_udp_recvmsg_multishot) {
            CHECK(loop.reactor().zero_copy_stats().udp_multishot_recvs >= kBurst);
        }
        ring.unregister();
    }

    // 2. Oversized datagram truncation (192B slab: multishot has 48B payload cap after 144B hdr,
    //    single-shot fallback has 192B payload cap; a 256B datagram truncates in BOTH modes)
    {
        ProvidedBufRing<192u, 8u> small_slab_ring{};
        CHECK(small_slab_ring.register_with(loop.reactor(), 2u).has_value());
        const bool mshot_udp = loop.reactor().uring_capabilities().has_udp_recvmsg_multishot;

        bool trunc_done = false;
        auto rx_trunc = [&]() -> DetachedTask {
            auto res = co_await async_recv_udp_pbuf(rx, small_slab_ring.bgid());
            CHECK(res.has_value());
            CHECK(res->from_pbuf_ring);
            CHECK(res->truncated);
            CHECK(res->payload_len <= (mshot_udp ? 48u : 192u));
            small_slab_ring.release_raw(res->bid);
            trunc_done = true;
        };
        (void)rx_trunc();
        CHECK(loop.poll_once(0).has_value());

        std::byte big_pkt[256]{};
        std::memset(big_pkt, 0xAB, sizeof(big_pkt));
        auto s = tx.try_send_to(Span<const std::byte>(big_pkt, sizeof(big_pkt)), rx_addr);
        CHECK(s.has_value() && *s == sizeof(big_pkt));

        for (int iter = 0; iter < 300 && !trunc_done; ++iter) {
            CHECK(loop.poll_once(10).has_value());
        }
        CHECK(trunc_done);
        if (loop.reactor().uring_capabilities().has_udp_recvmsg_multishot) {
            CHECK(loop.reactor().zero_copy_stats().udp_multishot_truncations >= 1u);
        }
        small_slab_ring.unregister();
    }

    // 3. Small 2-entry PBUF_RING -ENOBUFS exhaustion + recovery after release_raw()
    {
        ProvidedBufRing<256u, 2u> tiny_ring{};
        CHECK(tiny_ring.register_with(loop.reactor(), 3u).has_value());
        const bool mshot_udp = loop.reactor().uring_capabilities().has_udp_recvmsg_multishot;

        uint16_t held_bids[2]{0u, 0u};
        int held_cnt = 0;
        bool phase1_done = false;
        bool phase2_done = false;
        bool single_shot_saw_enobufs = false;

        auto rx_enobufs = [&]() -> DetachedTask {
            for (int k = 0; k < 2; ++k) {
                auto r = co_await async_recv_udp_pbuf(rx, tiny_ring.bgid());
                CHECK(r.has_value() && r->from_pbuf_ring);
                held_bids[held_cnt++] = r->bid;
            }
            phase1_done = true;
            if (mshot_udp) {
                // Multishot path: waits through -ENOBUFS and lazily rearms once release_raw() runs.
                auto r3 = co_await async_recv_udp_pbuf(rx, tiny_ring.bgid());
                CHECK(r3.has_value() && r3->from_pbuf_ring);
                CHECK(r3->payload_len == 4u);
                tiny_ring.release_raw(r3->bid);
                phase2_done = true;
            } else {
                // Single-shot fallback path: 3rd recv fails with -ENOBUFS while ring is exhausted.
                auto r3 = co_await async_recv_udp_pbuf(rx, tiny_ring.bgid());
                CHECK(!r3.has_value());
                single_shot_saw_enobufs = true;
            }
        };
        (void)rx_enobufs();
        CHECK(loop.poll_once(0).has_value());

        const uint32_t tag = 0x12345678u;
        for (int k = 0; k < 3; ++k) {
            auto s = tx.try_send_to(
                Span<const std::byte>(reinterpret_cast<const std::byte*>(&tag), sizeof(tag)),
                rx_addr);
            CHECK(s.has_value());
        }

        for (int iter = 0; iter < 200 && (!phase1_done || (!mshot_udp && !single_shot_saw_enobufs)); ++iter) {
            CHECK(loop.poll_once(5).has_value());
        }
        CHECK(phase1_done && held_cnt == 2);
        if (!mshot_udp) {
            CHECK(single_shot_saw_enobufs);
        }
        // Poll once more so kernel sees empty PBUF_RING and posts -ENOBUFS if queued.
        CHECK(loop.poll_once(5).has_value());

        // Replenish both held buffers -> triggers lazy rearm (multishot) or allows retry (single-shot).
        tiny_ring.release_raw(held_bids[0]);
        tiny_ring.release_raw(held_bids[1]);

        if (!mshot_udp) {
            auto rx_retry = [&]() -> DetachedTask {
                auto r4 = co_await async_recv_udp_pbuf(rx, tiny_ring.bgid());
                CHECK(r4.has_value() && r4->from_pbuf_ring);
                CHECK(r4->payload_len == 4u);
                tiny_ring.release_raw(r4->bid);
                phase2_done = true;
            };
            (void)rx_retry();
            CHECK(loop.poll_once(0).has_value());
        }

        // Send one more datagram in case the 3rd was consumed by -ENOBUFS drop
        auto s4 = tx.try_send_to(
            Span<const std::byte>(reinterpret_cast<const std::byte*>(&tag), sizeof(tag)),
            rx_addr);
        CHECK(s4.has_value());

        for (int iter = 0; iter < 300 && !phase2_done; ++iter) {
            CHECK(loop.poll_once(10).has_value());
        }
        CHECK(phase2_done);
        tiny_ring.unregister();
    }

    // 4. Concurrent cancel of async_recv_udp_pbuf + close with 0 pbuf leak
    {
        // Drain any leftover datagrams from sub-test 3 (e.g., extra packet in FORCE_LEGACY mode)
        std::byte drain_buf[64]{};
        while (rx.try_recv_from(Span<std::byte>(drain_buf, sizeof(drain_buf))).has_value()) {
        }

        ProvidedBufRing<256u, 4u> cancel_ring{};
        CHECK(cancel_ring.register_with(loop.reactor(), 1u).has_value());

        CancelSource cs;
        bool cancelled_done = false;
        auto rx_cancel = [&]() -> DetachedTask {
            auto r = co_await async_recv_udp_pbuf(rx, cancel_ring.bgid(), cs.token());
            CHECK(!r.has_value() && r.error() == Error::cancelled);
            cancelled_done = true;
        };
        (void)rx_cancel();
        CHECK(loop.poll_once(5).has_value());
        cs.request_cancel();
        for (int iter = 0; iter < 200 && !cancelled_done; ++iter) {
            CHECK(loop.poll_once(5).has_value());
        }
        CHECK(cancelled_done);
        CHECK(rx.close().has_value());
        CHECK(tx.close().has_value());
        CHECK(cancel_ring.in_use() == 0u);
        cancel_ring.unregister();
    }

    CHECK(loop.shutdown().has_value());
    std::printf("PASS: test_udp_recvmsg_multishot_pbuf\n");
}

void run_udp_delayed_enobufs_65pkt_case(const char* tier_label, const char* disable_defer_env) noexcept {
    ScopedEnv e1("SLUICE_NET_URING_FORCE_LEGACY", nullptr);
    ScopedEnv e2("SLUICE_NET_URING_DISABLE_DEFER", disable_defer_env);
    ScopedEnv e3("SLUICE_NET_URING_DISABLE_COOP_TASKRUN", nullptr);

    NetLoop loop;
    CHECK(loop.init().has_value());
    const UringCapabilities caps = loop.reactor().uring_capabilities();
    if (!caps.is_io_uring || !caps.has_pbuf_ring || !caps.has_udp_recvmsg_multishot) {
        CHECK(loop.shutdown().has_value());
        return;
    }

    ProvidedBufRing<512u, 64u> ring{};
    CHECK(ring.register_with(loop.reactor(), 1u).has_value());

    UdpOptions uopts{};
    uopts.rcvbuf = 262144;
    auto rx1_exp = UdpSocket::bind(loop, SocketAddr::loopback_v4(0u), uopts);
    auto rx2_exp = UdpSocket::bind(loop, SocketAddr::loopback_v4(0u), uopts);
    auto tx_exp = UdpSocket::bind(loop, SocketAddr::loopback_v4(0u));
    CHECK(rx1_exp.has_value() && rx2_exp.has_value() && tx_exp.has_value());
    UdpSocket rx1 = std::move(*rx1_exp);
    UdpSocket rx2 = std::move(*rx2_exp);
    UdpSocket tx = std::move(*tx_exp);

    auto addr1_exp = rx1.local_addr();
    auto addr2_exp = rx2.local_addr();
    CHECK(addr1_exp.has_value() && addr2_exp.has_value());
    const SocketAddr addr1 = *addr1_exp;
    const SocketAddr addr2 = *addr2_exp;

    CancelSource stop_cs;
    uint32_t got1 = 0u;
    uint32_t got2 = 0u;
    uint32_t got_probe2 = 0u;
    bool rx1_stopped = false;
    bool rx2_stopped = false;

    auto rx1_coro = [&]() -> DetachedTask {
        for (;;) {
            auto r = co_await async_recv_udp_pbuf(rx1, ring.bgid(), stop_cs.token());
            if (!r.has_value()) {
                break;
            }
            CHECK(r->from_pbuf_ring);
            ring.release_raw(r->bid);
            ++got1;
        }
        rx1_stopped = true;
    };

    auto rx2_coro = [&]() -> DetachedTask {
        for (;;) {
            auto r = co_await async_recv_udp_pbuf(rx2, ring.bgid(), stop_cs.token());
            if (!r.has_value()) {
                break;
            }
            CHECK(r->from_pbuf_ring);
            uint32_t tag = 0u;
            if (r->payload_len == sizeof(tag)) {
                std::memcpy(&tag, ring.buffer_ptr(r->bid) + r->payload_offset, sizeof(tag));
            }
            ring.release_raw(r->bid);
            ++got2;
            if (tag == 0xBEEFu) {
                ++got_probe2;
            }
        }
        rx2_stopped = true;
    };

    (void)rx1_coro();
    (void)rx2_coro();
    CHECK(loop.poll_once(0).has_value());

    // 65-packet burst (32 + 33) against a 64-entry PBUF_RING (= kPollEventBatchSize):
    // triggers a delayed -ENOBUFS CQE reaped AFTER batch 1 already released all 64 pbufs.
    const uint32_t burst_tag = 0x1111u;
    for (uint32_t i = 0u; i < 32u; ++i) {
        auto s = tx.try_send_to(
            Span<const std::byte>(reinterpret_cast<const std::byte*>(&burst_tag), sizeof(burst_tag)),
            addr1);
        CHECK(s.has_value());
    }
    for (uint32_t i = 0u; i < 33u; ++i) {
        auto s = tx.try_send_to(
            Span<const std::byte>(reinterpret_cast<const std::byte*>(&burst_tag), sizeof(burst_tag)),
            addr2);
        CHECK(s.has_value());
    }

    for (int iter = 0; iter < 50 && (got1 + got2) < 64u; ++iter) {
        CHECK(loop.poll_once(5).has_value());
    }
    // Reap the delayed -ENOBUFS CQE in the next poll batch.
    CHECK(loop.poll_once(5).has_value());
    CHECK(ring.in_use() == 0u);

    // Now send 10 probe packets to rx2: must receive 10/10 (0 permanent deadlock!).
    const uint32_t probe_tag = 0xBEEFu;
    for (uint32_t i = 0u; i < 10u; ++i) {
        auto s = tx.try_send_to(
            Span<const std::byte>(reinterpret_cast<const std::byte*>(&probe_tag), sizeof(probe_tag)),
            addr2);
        CHECK(s.has_value());
    }

    for (int iter = 0; iter < 200 && got_probe2 < 10u; ++iter) {
        CHECK(loop.poll_once(5).has_value());
    }
    CHECK(got_probe2 == 10u);

    stop_cs.request_cancel();
    for (int iter = 0; iter < 200 && (!rx1_stopped || !rx2_stopped); ++iter) {
        CHECK(loop.poll_once(5).has_value());
    }
    CHECK(rx1_stopped && rx2_stopped);
    CHECK(rx1.close().has_value());
    CHECK(rx2.close().has_value());
    CHECK(tx.close().has_value());
    CHECK(ring.in_use() == 0u);
    ring.unregister();
    CHECK(loop.shutdown().has_value());
    std::printf("PASS: test_udp_delayed_enobufs_65pkt (%s: got1=%u got2=%u probe=%u/10)\n",
                tier_label, got1, got2, got_probe2);
}

void test_udp_delayed_enobufs_65pkt_no_deadlock() noexcept {
    run_udp_delayed_enobufs_65pkt_case("Tier1-DEFER_TASKRUN", nullptr);
    run_udp_delayed_enobufs_65pkt_case("Tier2-COOP_TASKRUN", "1");
}

} // namespace

int main() {
    test_three_tier_cascade();
    test_read_fixed_and_bounds_and_quiesce();
    test_udp_recvmsg_multishot_pbuf();
    test_udp_delayed_enobufs_65pkt_no_deadlock();
    return 0;
}
