#include "test_net_helpers.hpp"

#include <atomic>
#include <cerrno>
#include <chrono>
#include <cstddef>
#include <cstdint>
#include <cstdio>
#include <cstring>
#include <memory>
#include <thread>

#if !defined(_WIN32)
#  include <fcntl.h>
#  include <sys/stat.h>
#  include <sys/wait.h>
#  include <unistd.h>
#endif

#if defined(__SANITIZE_THREAD__)
#  define SLUICE_NET_TEST_TSAN 1
#elif defined(__has_feature)
#  if __has_feature(thread_sanitizer)
#    define SLUICE_NET_TEST_TSAN 1
#  else
#    define SLUICE_NET_TEST_TSAN 0
#  endif
#else
#  define SLUICE_NET_TEST_TSAN 0
#endif

namespace {

using namespace sluice;
using namespace sluice::net;
using namespace sluice::net::test;

using TestFramePool = cxx::coro::CoroFramePool<65536u, 32u>;
using TestSlabPool = FixedSlabPool<2048u, 16u>;

static TestFramePool g_frame_pool;
static TestSlabPool g_slab_pool;

struct UdsRpcFrame {
    std::byte data[64]{};
    std::size_t len = 0u;
    std::atomic<bool> in_use{false};

    [[nodiscard]] cxx::Span<const std::byte> wire_bytes() const noexcept {
        return cxx::Span<const std::byte>(data, len);
    }
};

struct UdsFrameDeleter {
    void operator()(UdsRpcFrame* f) const noexcept {
        if (f != nullptr) {
            f->in_use.store(false, std::memory_order_release);
        }
    }
};

static UdsRpcFrame g_frames[4]{};

cxx::coro::ExpectedTask<UdsStream> accept_uds_one(UdsListener& l) noexcept {
    co_return co_await l.async_accept();
}

cxx::coro::ExpectedTask<UdsStream> connect_uds_one(NetLoop& loop, const UnixAddress& addr) noexcept {
    co_return co_await UdsStream::async_connect(loop, addr);
}

cxx::coro::StatusTask uds_echo_leased_task(
    NetLoop& loop, cxx::GateRef gate, UdsStream& srv, std::size_t expect_len) noexcept {
    auto r = co_await async_read_leased(
        srv, loop, gate, g_slab_pool, cxx::LaneClass::fast, 512);
    NET_TEST_CHECK(r.has_value() && r->valid());
    NET_TEST_CHECK(r->size() == expect_len);
    auto gs = gate.stats();
    NET_TEST_CHECK(gs.has_value() && gs->used_bytes == static_cast<int64_t>(expect_len));
    auto w = co_await srv.async_write_all(r->readable_span());
    NET_TEST_CHECK(w.has_value() && *w == expect_len);
    co_return cxx::Status::ok();
}

cxx::coro::StatusTask udp_send_task(
    UdpSocket& sock, const std::byte* data, std::size_t len, SocketAddr dst) noexcept {
    auto r = co_await sock.async_send_to(cxx::Span<const std::byte>(data, len), dst);
    NET_TEST_CHECK(r.has_value() && *r == len);
    co_return cxx::Status::ok();
}

#if defined(NDEBUG)
cxx::coro::ExpectedTask<std::size_t> udp_send_expect_task(
    UdpSocket& sock, const std::byte* data, std::size_t len, SocketAddr dst) noexcept {
    co_return co_await sock.async_send_to(cxx::Span<const std::byte>(data, len), dst);
}
#endif

cxx::coro::ExpectedTask<int> udp_wait_readable_task(UdpSocket& sock) noexcept {
    const cxx::Status st = co_await sock.async_wait_readable();
    if (!st) {
        co_return st.error();
    }
    co_return 1;
}

cxx::coro::ExpectedTask<UdpRecvResult> udp_recv_task(
    UdpSocket& sock, std::byte* buf, std::size_t len) noexcept {
    co_return co_await sock.async_recv_from(cxx::Span<std::byte>(buf, len));
}

cxx::coro::ExpectedTask<LeasedDatagram> udp_recv_leased_task(
    UdpSocket& sock, NetLoop& loop, cxx::GateRef gate, int64_t max_bytes) noexcept {
    co_return co_await async_recv_from_leased(
        std::allocator_arg, g_frame_pool, sock, loop, gate, g_slab_pool,
        cxx::LaneClass::fast, max_bytes);
}

cxx::coro::ExpectedTask<UdpRecvResult> udp_recv_timeout_task(
    NetLoop& loop, cxx::EngineRef eng_ref, UdpSocket& sock, std::byte* buf, std::size_t len) noexcept {
    co_return co_await net::with_timeout(
        loop, eng_ref, cxx::coro::DurationMs::from_ms(40u),
        sock.async_recv_from(cxx::Span<std::byte>(buf, len)));
}

void make_tmp_uds_path(char out[104], const char* tag) noexcept {
    make_temp_uds_path(out, tag);
}

void test_unix_address_validation() noexcept {
    NET_TEST_CHECK(!UnixAddress::from_cstr(nullptr).has_value());
    NET_TEST_CHECK(!UnixAddress::from_cstr("").has_value());
    NET_TEST_CHECK(!UnixAddress::from_path("abc\0def", 7u).has_value());

    char exact103[104]{};
    std::memset(exact103, 'a', 103u);
    exact103[103] = '\0';
    auto ok103 = UnixAddress::from_cstr(exact103);
    NET_TEST_CHECK(ok103.has_value() && ok103->size() == 103u && ok103->valid());

    char too104[105]{};
    std::memset(too104, 'b', 104u);
    too104[104] = '\0';
    auto bad104 = UnixAddress::from_cstr(too104);
    NET_TEST_CHECK(!bad104.has_value() && bad104.error() == cxx::Error::invalid_arg);
}

void test_uds_full_suite(cxx::Engine& eng, cxx::ByteGate& gate) noexcept {
    NetLoop loop;
    NET_TEST_CHECK(loop.init().has_value());

    char path[104]{};
    make_tmp_uds_path(path, "main");
    unlink_file_raw(path);

    auto addr_res = UnixAddress::from_cstr(path);
    NET_TEST_CHECK(addr_res.has_value());
    const UnixAddress addr = *addr_res;

    if (!SocketApi::supports_uds()) {
        auto unsupported = UdsListener::bind(loop, addr);
        NET_TEST_CHECK(!unsupported.has_value() && unsupported.error() == cxx::Error::invalid_arg);
        std::fprintf(stderr, "[uds_udp] AF_UNIX unsupported on this host (verified clean reject)\n");
        NET_TEST_CHECK(loop.shutdown().has_value());
        return;
    }

    // 1. Live socket bind + echo + creds + leased I/O + OrderedFrameWriter
    {
        auto listener = UdsListener::bind(loop, addr);
        NET_TEST_CHECK(listener.has_value());
        NET_TEST_CHECK(SocketApi::has_cloexec(listener->native_fd()));

        // Second bind on live socket MUST return Error::busy without unlinking live path.
        auto dup_bind = UdsListener::bind(loop, addr, UdsListenOptions{16, UdsBindMode::unlink_stale, true});
        NET_TEST_CHECK(!dup_bind.has_value() && dup_bind.error() == cxx::Error::busy);
        // Drain the closed probe connection queued on `listener` by unlink_stale's connect probe.
        {
            const SocketResult dr = SocketApi::accept_uds_nonblock(listener->native_fd(), nullptr);
            if (!dr.has_error && is_valid_socket(dr.fd)) {
                int32_t cerr = 0;
                (void)SocketApi::close_raw(dr.fd, cerr);
            }
        }

        std::fprintf(stderr, "[uds_udp] uds accept/connect\n");
        std::fflush(stderr);
        TaskRunner<cxx::Expected<UdsStream, cxx::Error>> acc;
        TaskRunner<cxx::Expected<UdsStream, cxx::Error>> con;
        acc.start(accept_uds_one(*listener));
        con.start(connect_uds_one(loop, addr));
        while (!acc.is_done() || !con.is_done()) {
            NET_TEST_CHECK(loop.poll_once(10).has_value());
        }
        auto srv_r = acc.take_result();
        auto cli_r = con.take_result();
        if (!srv_r.has_value() || !cli_r.has_value()) {
            std::fprintf(stderr, "[uds_udp] accept/connect failed: srv_ok=%d srv_err=%d os=%d cli_ok=%d cli_err=%d\n",
                         srv_r.has_value() ? 1 : 0,
                         srv_r.has_value() ? 0 : static_cast<int>(cxx::to_raw(srv_r.error())),
                         listener->last_os_error(),
                         cli_r.has_value() ? 1 : 0,
                         cli_r.has_value() ? 0 : static_cast<int>(cxx::to_raw(cli_r.error())));
            std::fflush(stderr);
        }
        NET_TEST_CHECK(srv_r.has_value() && cli_r.has_value());
        UdsStream srv = std::move(*srv_r);
        UdsStream cli = std::move(*cli_r);

        NET_TEST_CHECK(SocketApi::has_cloexec(srv.native_fd()));
        NET_TEST_CHECK(SocketApi::has_cloexec(cli.native_fd()));

        auto creds = srv.peer_credentials();
        if (SocketApi::supports_uds_peer_creds()) {
            NET_TEST_CHECK(creds.has_value());
#if !defined(_WIN32)
            NET_TEST_CHECK(creds->euid == static_cast<uint32_t>(::geteuid()));
            NET_TEST_CHECK(creds->pid == static_cast<int32_t>(::getpid()));
#endif
        } else {
            NET_TEST_CHECK(!creds.has_value() && creds.error() == cxx::Error::invalid_arg);
        }

        // Leased echo + ByteGate shrink verification
        const char msg[] = "hello-uds-leased";
        constexpr std::size_t kMsgLen = sizeof(msg) - 1u;
        TaskRunner<cxx::Status> echo_r;
        echo_r.start(uds_echo_leased_task(loop, gate.ref(), srv, kMsgLen));
        auto wr = drive_task(loop, cli.async_write_all(
            cxx::Span<const std::byte>(reinterpret_cast<const std::byte*>(msg), kMsgLen)));
        NET_TEST_CHECK(wr.has_value() && *wr == kMsgLen);
        while (!echo_r.is_done()) {
            NET_TEST_CHECK(loop.poll_once(10).has_value());
        }
        NET_TEST_CHECK(echo_r.take_result().has_value());
        NET_TEST_CHECK(g_slab_pool.in_use() == 0u);
        auto gs = gate.stats();
        NET_TEST_CHECK(gs.has_value() && gs->used_bytes == 0);

        std::byte rx[32]{};
        auto rr = drive_task(loop, cli.async_read_exact(cxx::Span<std::byte>(rx, kMsgLen)));
        NET_TEST_CHECK(rr.has_value() && *rr == kMsgLen);
        NET_TEST_CHECK(std::memcmp(rx, msg, kMsgLen) == 0);

        // OrderedFrameWriter over UdsStream (out-of-order submit -> ordered wire bytes!)
        OrderedFrameWriter<UdsRpcFrame, UdsFrameDeleter> writer;
        cxx::ManualPullConfig mcfg{};
        mcfg.total_items = 4u;
        mcfg.max_reorder_window = 4u;
        NET_TEST_CHECK(writer.start(eng, loop, mcfg).has_value());

        constexpr uint64_t kOrder[4] = {3u, 1u, 2u, 0u};
        for (uint64_t ord : kOrder) {
            g_frames[ord].in_use.store(true, std::memory_order_release);
            g_frames[ord].len = 2u;
            g_frames[ord].data[0] = static_cast<std::byte>('0' + ord);
            g_frames[ord].data[1] = static_cast<std::byte>('\n');
            std::unique_ptr<UdsRpcFrame, UdsFrameDeleter> fp(&g_frames[ord]);
            NET_TEST_CHECK(writer.try_submit(ord, fp).has_value());
        }
        auto eg = drive_task(loop, writer.run_egress_loop(srv, loop));
        NET_TEST_CHECK(eg.has_value());

        std::byte ordered_rx[8]{};
        auto orx = drive_task(loop, cli.async_read_exact(cxx::Span<std::byte>(ordered_rx, 8u)));
        NET_TEST_CHECK(orx.has_value() && std::memcmp(ordered_rx, "0\n1\n2\n3\n", 8u) == 0);

        NET_TEST_CHECK(writer.close_and_begin_retire().has_value());
        while (!writer.is_retired()) {
            (void)loop.poll_once(1);
        }

#if !SLUICE_NET_TEST_TSAN && !defined(_WIN32)
        // Verify fork-guard on UdsListener: child MUST NOT unlink parent's live socket!
        const pid_t pid = ::fork();
        NET_TEST_CHECK(pid >= 0);
        if (pid == 0) {
            auto cst = listener->close();
            if (cst.has_value() || cst.error() != cxx::Error::fork_poisoned) {
                ::_exit(20);
            }
            auto st_res = loop.stats();
            if (st_res.has_value() || st_res.error() != cxx::Error::fork_poisoned) {
                ::_exit(21);
            }
            ::_exit(0);
        }
        int status = 0;
        NET_TEST_CHECK(::waitpid(pid, &status, 0) == pid);
        NET_TEST_CHECK(WIFEXITED(status) && WEXITSTATUS(status) == 0);
#endif

        NET_TEST_CHECK(file_exists_raw(path));

        NET_TEST_CHECK(cli.close().has_value());
        NET_TEST_CHECK(srv.close().has_value());
        NET_TEST_CHECK(listener->close().has_value());
        // Parent close unlinked socket cleanly.
        NET_TEST_CHECK(!file_exists_raw(path));
    }

    // 2. Stale socket recovery via unlink_stale
    {
        auto l1 = UdsListener::bind(loop, addr, UdsListenOptions{16, UdsBindMode::fail_if_exists, false});
        NET_TEST_CHECK(l1.has_value());
        NET_TEST_CHECK(l1->close().has_value()); // Leaves stale socket file on disk.

        auto l_fail = UdsListener::bind(loop, addr, UdsListenOptions{16, UdsBindMode::fail_if_exists, true});
        NET_TEST_CHECK(!l_fail.has_value() && l_fail.error() == cxx::Error::busy);

        auto l2 = UdsListener::bind(loop, addr, UdsListenOptions{16, UdsBindMode::unlink_stale, true});
        NET_TEST_CHECK(l2.has_value());
        NET_TEST_CHECK(l2->close().has_value());
    }

    // 3. Regular file protection (NEVER unlinked under unlink_stale or unlink_always!)
    {
        char reg_path[104]{};
        make_tmp_uds_path(reg_path, "regfile");
        NET_TEST_CHECK(create_regular_file_raw(reg_path));

        auto r1 = UdsListener::bind(loop, reg_path, UdsListenOptions{16, UdsBindMode::unlink_stale, true});
        NET_TEST_CHECK(!r1.has_value() && r1.error() == cxx::Error::invalid_arg);
        auto r2 = UdsListener::bind(loop, reg_path, UdsListenOptions{16, UdsBindMode::unlink_always, true});
        NET_TEST_CHECK(!r2.has_value() && r2.error() == cxx::Error::invalid_arg);

        NET_TEST_CHECK(file_exists_raw(reg_path));
        unlink_file_raw(reg_path);
    }

    // 4. NetLoopStats sanity after UDS workload
    {
        auto ns = loop.stats();
        NET_TEST_CHECK(ns.has_value());
        NET_TEST_CHECK(ns->active_fds == 0u && ns->active_ops == 0u);
        NET_TEST_CHECK(ns->bytes_read > 0u && ns->bytes_written > 0u);
        NET_TEST_CHECK(ns->kevent_polls > 0u);
    }

    NET_TEST_CHECK(loop.shutdown().has_value());
    NET_TEST_CHECK(!loop.stats().has_value());
}

void test_udp_full_suite(cxx::Engine& eng, cxx::ByteGate& gate) noexcept {
    NetLoop loop;
    NET_TEST_CHECK(loop.init().has_value());

    // 1. IPv4 bidirectional + 0-byte datagram + MSG_TRUNC + leased shrink
    auto srv4 = UdpSocket::bind(loop, SocketAddr::loopback_v4(0u));
    auto cli4 = UdpSocket::bind(loop, SocketAddr::loopback_v4(0u));
    NET_TEST_CHECK(srv4.has_value() && cli4.has_value());
    auto srv4_addr = srv4->local_addr();
    auto cli4_addr = cli4->local_addr();
    NET_TEST_CHECK(srv4_addr.has_value() && cli4_addr.has_value());
    NET_TEST_CHECK(srv4_addr->port > 0u && cli4_addr->port > 0u);

    // Bidirectional datagram
    const char payload[] = "udp-v4-ping";
    constexpr std::size_t kPayLen = sizeof(payload) - 1u;
    std::byte rx[64]{};
    TaskRunner<cxx::Expected<UdpRecvResult, cxx::Error>> r_task;
    r_task.start(udp_recv_task(*srv4, rx, sizeof(rx)));
    auto s_res = drive_task(loop, udp_send_task(
        *cli4, reinterpret_cast<const std::byte*>(payload), kPayLen, *srv4_addr));
    NET_TEST_CHECK(s_res.has_value());
    while (!r_task.is_done()) {
        NET_TEST_CHECK(loop.poll_once(10).has_value());
    }
    auto rr = r_task.take_result();
    NET_TEST_CHECK(rr.has_value() && rr->bytes == kPayLen && !rr->truncated);
    NET_TEST_CHECK(rr->peer == *cli4_addr);
    NET_TEST_CHECK(std::memcmp(rx, payload, kPayLen) == 0);

    // Reject nullptr + non-zero length cleanly (must never touch a dummy buffer).
    {
        SocketAddr out_peer{};
        bool out_trunc = false;
        int32_t os_err = 0;
        auto rr_raw = SocketApi::recvfrom_nonblock(srv4->native_fd(), nullptr, 16u, out_peer, out_trunc, os_err);
        NET_TEST_CHECK(!rr_raw.has_value() && rr_raw.error() == cxx::Error::invalid_arg);
        auto sr_raw = SocketApi::sendto_nonblock(cli4->native_fd(), nullptr, 16u, *srv4_addr, os_err);
        NET_TEST_CHECK(!sr_raw.has_value() && sr_raw.error() == cxx::Error::invalid_arg);
#if defined(NDEBUG)
        // Span(nullptr, 16u) asserts in Debug builds; verify UdpSocket guards in Release builds.
        auto br = srv4->try_recv_from(cxx::Span<std::byte>(nullptr, 16u));
        NET_TEST_CHECK(!br.has_value() && br.error() == cxx::Error::invalid_arg);
        auto bs = cli4->try_send_to(cxx::Span<const std::byte>(nullptr, 16u), *srv4_addr);
        NET_TEST_CHECK(!bs.has_value() && bs.error() == cxx::Error::invalid_arg);
        auto abr = drive_task(loop, udp_recv_task(*srv4, nullptr, 16u));
        NET_TEST_CHECK(!abr.has_value() && abr.error() == cxx::Error::invalid_arg);
        auto abs = drive_task(loop, udp_send_expect_task(*cli4, nullptr, 16u, *srv4_addr));
        NET_TEST_CHECK(!abs.has_value() && abs.error() == cxx::Error::invalid_arg);
#endif
    }

    // 0-byte datagram fidelity (NOT EOF!)
    r_task.start(udp_recv_task(*srv4, rx, sizeof(rx)));
    auto s0 = drive_task(loop, udp_send_task(*cli4, nullptr, 0u, *srv4_addr));
    NET_TEST_CHECK(s0.has_value());
    while (!r_task.is_done()) {
        NET_TEST_CHECK(loop.poll_once(10).has_value());
    }
    auto rr0 = r_task.take_result();
    NET_TEST_CHECK(rr0.has_value() && rr0->bytes == 0u && !rr0->truncated && rr0->peer == *cli4_addr);

    // MSG_TRUNC detection (send 32 bytes into 8-byte buffer)
    std::byte big[32]{};
    std::memset(big, 0xAB, sizeof(big));
    std::byte tiny[8]{};
    r_task.start(udp_recv_task(*srv4, tiny, sizeof(tiny)));
    auto sb = drive_task(loop, udp_send_task(*cli4, big, sizeof(big), *srv4_addr));
    NET_TEST_CHECK(sb.has_value());
    while (!r_task.is_done()) {
        NET_TEST_CHECK(loop.poll_once(10).has_value());
    }
    auto rrt = r_task.take_result();
    NET_TEST_CHECK(rrt.has_value() && rrt->bytes == sizeof(tiny) && rrt->truncated);

    // async_recv_from_leased: exact ByteGate shrink + 0-byte releases slab immediately
    {
        TaskRunner<cxx::Expected<LeasedDatagram, cxx::Error>> lr;
        lr.start(udp_recv_leased_task(*srv4, loop, gate.ref(), 512));
        auto sp = drive_task(loop, udp_send_task(
            *cli4, reinterpret_cast<const std::byte*>(payload), kPayLen, *srv4_addr));
        NET_TEST_CHECK(sp.has_value());
        while (!lr.is_done()) {
            NET_TEST_CHECK(loop.poll_once(10).has_value());
        }
        auto lres = lr.take_result();
        NET_TEST_CHECK(lres.has_value() && lres->buf.valid() && !lres->truncated);
        NET_TEST_CHECK(lres->buf.size() == kPayLen);
        auto gs = gate.stats();
        NET_TEST_CHECK(gs.has_value() && gs->used_bytes == static_cast<int64_t>(kPayLen));
        lres->buf.reset();
        NET_TEST_CHECK(g_slab_pool.in_use() == 0u);
        gs = gate.stats();
        NET_TEST_CHECK(gs.has_value() && gs->used_bytes == 0);

        // 0-byte leased datagram releases slab & ByteGate lease immediately!
        lr.start(udp_recv_leased_task(*srv4, loop, gate.ref(), 512));
        auto sz = drive_task(loop, udp_send_task(*cli4, nullptr, 0u, *srv4_addr));
        NET_TEST_CHECK(sz.has_value());
        while (!lr.is_done()) {
            NET_TEST_CHECK(loop.poll_once(10).has_value());
        }
        auto lres0 = lr.take_result();
        NET_TEST_CHECK(lres0.has_value() && !lres0->buf.valid() && lres0->peer == *cli4_addr);
        NET_TEST_CHECK(g_slab_pool.in_use() == 0u);
        gs = gate.stats();
        NET_TEST_CHECK(gs.has_value() && gs->used_bytes == 0);
    }

    // Pre-buffered back-to-back UDP datagrams before async_wait_readable() / async_recv_from_leased(),
    // plus pre-buffered oversized WSARecvFrom (WSAEMSGSIZE) followed by subsequent reuse on the same socket.
    {
        const char* const msgs[3] = {"prebuf-1", "prebuf-2-longer", "prebuf-3"};
        for (int i = 0; i < 3; ++i) {
            auto sp = drive_task(loop, udp_send_task(
                *cli4, reinterpret_cast<const std::byte*>(msgs[i]), std::strlen(msgs[i]), *srv4_addr));
            NET_TEST_CHECK(sp.has_value());
        }
        std::this_thread::sleep_for(std::chrono::milliseconds(5));

        auto wr = drive_task(loop, udp_wait_readable_task(*srv4));
        NET_TEST_CHECK(wr.has_value() && *wr == 1);

        for (int i = 0; i < 3; ++i) {
            auto lres = drive_task(loop, udp_recv_leased_task(*srv4, loop, gate.ref(), 512));
            NET_TEST_CHECK(lres.has_value() && lres->buf.valid() && !lres->truncated);
            NET_TEST_CHECK(lres->peer == *cli4_addr);
            const std::size_t expected_len = std::strlen(msgs[i]);
            NET_TEST_CHECK(lres->buf.size() == expected_len);
            NET_TEST_CHECK(std::memcmp(lres->buf.readable_span().data(), msgs[i], expected_len) == 0);
            lres->buf.reset();
        }
        NET_TEST_CHECK(g_slab_pool.in_use() == 0u);
        auto gs = gate.stats();
        NET_TEST_CHECK(gs.has_value() && gs->used_bytes == 0);

        // Pre-buffered oversized datagram directly armed via Reactor::arm_op(IoOpKind::recv_from)
        // (bypassing try_recv_from fast path) to exercise IOCP WSAEMSGSIZE / STATUS_BUFFER_OVERFLOW
        // completion ownership, followed immediately by a normal datagram on the same socket.
        std::byte over[32]{};
        std::memset(over, 0x5A, sizeof(over));
        auto so = drive_task(loop, udp_send_task(*cli4, over, sizeof(over), *srv4_addr));
        NET_TEST_CHECK(so.has_value());
        std::this_thread::sleep_for(std::chrono::milliseconds(5));

        std::byte small_buf[8]{};
        SocketAddr peer_out{};
        IoOpNode op{};
        op.reset_for_arm();
        op.kind = IoOpKind::recv_from;
        op.buf_ptr = small_buf;
        op.buf_len = sizeof(small_buf);
        op.addr_ptr = &peer_out;
        const bool armed = loop.reactor().arm_op(srv4->slot_index(), srv4->slot_generation(), &op);
        if (armed) {
            while (op.state.load(std::memory_order_acquire) != static_cast<uint8_t>(IoOpState::retired)) {
                NET_TEST_CHECK(loop.poll_once(10).has_value());
            }
        }
        NET_TEST_CHECK(!op.has_error);
        NET_TEST_CHECK(op.result_bytes == sizeof(small_buf));
        NET_TEST_CHECK((op.result_flags & kIoResultFlagTruncated) != 0u);
        NET_TEST_CHECK(peer_out == *cli4_addr);
        NET_TEST_CHECK(std::memcmp(small_buf, over, sizeof(small_buf)) == 0);
        NET_TEST_CHECK(loop.active_ops() == 0u);

        // Subsequent read on the same UDP socket must succeed cleanly (0 orphan IOCP packets / 0 UAF).
        const char followup[] = "after-prebuf-trunc";
        std::byte rx_follow[32]{};
        r_task.start(udp_recv_task(*srv4, rx_follow, sizeof(rx_follow)));
        auto sf = drive_task(loop, udp_send_task(
            *cli4, reinterpret_cast<const std::byte*>(followup), std::strlen(followup), *srv4_addr));
        NET_TEST_CHECK(sf.has_value());
        while (!r_task.is_done()) {
            NET_TEST_CHECK(loop.poll_once(10).has_value());
        }
        auto rrf = r_task.take_result();
        NET_TEST_CHECK(rrf.has_value() && !rrf->truncated && rrf->bytes == std::strlen(followup));
        NET_TEST_CHECK(std::memcmp(rx_follow, followup, std::strlen(followup)) == 0);
        NET_TEST_CHECK(loop.active_ops() == 0u);
    }

    // Timeout cancel & reuse on UdpSocket
    {
        auto tr = drive_task(loop, udp_recv_timeout_task(loop, eng.ref(), *srv4, rx, sizeof(rx)));
        NET_TEST_CHECK(!tr.has_value() && tr.error() == cxx::Error::timeout);
        NET_TEST_CHECK(loop.active_ops() == 0u);
    }

    // 2. IPv6 loopback (best-effort skip if host disables IPv6)
    auto srv6 = UdpSocket::bind(loop, SocketAddr::loopback_v6(0u));
    auto cli6 = UdpSocket::bind(loop, SocketAddr::loopback_v6(0u));
    if (srv6.has_value() && cli6.has_value()) {
        auto a6 = srv6->local_addr();
        NET_TEST_CHECK(a6.has_value() && a6->is_v6() && a6->port > 0u);
        const char p6[] = "udp-v6";
        std::byte rx6[16]{};
        TaskRunner<cxx::Expected<UdpRecvResult, cxx::Error>> r6;
        r6.start(udp_recv_task(*srv6, rx6, sizeof(rx6)));
        auto s6 = drive_task(loop, udp_send_task(
            *cli6, reinterpret_cast<const std::byte*>(p6), 6u, *a6));
        NET_TEST_CHECK(s6.has_value());
        while (!r6.is_done()) {
            NET_TEST_CHECK(loop.poll_once(10).has_value());
        }
        auto res6 = r6.take_result();
        NET_TEST_CHECK(res6.has_value() && res6->bytes == 6u && std::memcmp(rx6, p6, 6u) == 0);
        NET_TEST_CHECK(srv6->close().has_value());
        NET_TEST_CHECK(cli6->close().has_value());
    }

    // Verify NetLoopStats recorded wake_triggers & bytes
    auto ns = loop.stats();
    NET_TEST_CHECK(ns.has_value());
    NET_TEST_CHECK(ns->bytes_read > 0u && ns->bytes_written > 0u);
    NET_TEST_CHECK(ns->wake_triggers > 0u || ns->ops_cancelled > 0u);

#if !SLUICE_NET_TEST_TSAN && !defined(_WIN32)
    // Fork-guard check for UdpSocket
    const pid_t pid = ::fork();
    NET_TEST_CHECK(pid >= 0);
    if (pid == 0) {
        auto fr = srv4->try_recv_from(cxx::Span<std::byte>(rx, sizeof(rx)));
        if (fr.has_value() || fr.error() != cxx::Error::fork_poisoned) {
            ::_exit(30);
        }
        auto fc = srv4->close();
        if (fc.has_value() || fc.error() != cxx::Error::fork_poisoned) {
            ::_exit(31);
        }
        ::_exit(0);
    }
    int status = 0;
    NET_TEST_CHECK(::waitpid(pid, &status, 0) == pid);
    NET_TEST_CHECK(WIFEXITED(status) && WEXITSTATUS(status) == 0);
#endif

    NET_TEST_CHECK(cli4->close().has_value());
    NET_TEST_CHECK(srv4->close().has_value());
    NET_TEST_CHECK(loop.shutdown().has_value());
}

void test_udp_nullptr_bounds_checks() noexcept {
    // Issue #72 #3: nullptr + non-zero len must fail with EINVAL/invalid_arg;
    // nullptr + len == 0 must succeed for 0-byte datagrams.
    NetLoop loop;
    NET_TEST_CHECK(loop.init().has_value());

    auto srv = UdpSocket::bind(loop, SocketAddr::loopback_v4(0u));
    auto cli = UdpSocket::bind(loop, SocketAddr::loopback_v4(0u));
    NET_TEST_CHECK(srv.has_value() && cli.has_value());
    auto srv_addr = srv->local_addr();
    NET_TEST_CHECK(srv_addr.has_value());

    int32_t os_err = 0;
    auto bad_send = SocketApi::sendto_nonblock(cli->native_fd(), nullptr, 64u, *srv_addr, os_err);
    NET_TEST_CHECK(!bad_send.has_value() && bad_send.error() == cxx::Error::invalid_arg);
#if defined(_WIN32)
    NET_TEST_CHECK(os_err == WSAEINVAL);
#else
    NET_TEST_CHECK(os_err == EINVAL);
#endif

    SocketAddr peer{};
    bool trunc = false;
    os_err = 0;
    auto bad_recv = SocketApi::recvfrom_nonblock(srv->native_fd(), nullptr, 64u, peer, trunc, os_err);
    NET_TEST_CHECK(!bad_recv.has_value() && bad_recv.error() == cxx::Error::invalid_arg);
#if defined(_WIN32)
    NET_TEST_CHECK(os_err == WSAEINVAL);
#else
    NET_TEST_CHECK(os_err == EINVAL);
#endif

    // 0-byte datagram with nullptr buffer is valid.
    os_err = 0;
    auto z_send = SocketApi::sendto_nonblock(cli->native_fd(), nullptr, 0u, *srv_addr, os_err);
    NET_TEST_CHECK(z_send.has_value() && *z_send == 0u && os_err == 0);

    bool got_zero = false;
    for (int i = 0; i < 50; ++i) {
        auto z_recv = SocketApi::recvfrom_nonblock(srv->native_fd(), nullptr, 0u, peer, trunc, os_err);
        if (z_recv.has_value()) {
            NET_TEST_CHECK(*z_recv == 0u && !trunc && os_err == 0);
            got_zero = true;
            break;
        }
        NET_TEST_CHECK(z_recv.error() == cxx::Error::busy);
        (void)loop.poll_once(1);
    }
    NET_TEST_CHECK(got_zero);

    NET_TEST_CHECK(cli->close().has_value());
    NET_TEST_CHECK(srv->close().has_value());
    NET_TEST_CHECK(loop.shutdown().has_value());
}

#if !defined(_WIN32)
void test_uds_inode_replacement_no_misdelete() noexcept {
    // Issue #72 #4: Closing an older UdsListener after its path was replaced by a new
    // socket (different inode) or regular file MUST NOT unlink the replacement!
    NetLoop loop;
    NET_TEST_CHECK(loop.init().has_value());

    char sock_path[96]{};
    std::snprintf(sock_path, sizeof(sock_path), "/tmp/slc_ino_%ld.sock",
                  static_cast<long>(::getpid()));
    (void)::unlink(sock_path);

    auto addr_res = UnixAddress::from_cstr(sock_path);
    NET_TEST_CHECK(addr_res.has_value());
    const UnixAddress addr = *addr_res;

    UdsListenOptions opts{};
    opts.unlink_on_close = true;
    auto l_old = UdsListener::bind(loop, addr, opts);
    NET_TEST_CHECK(l_old.has_value());

    // Simulate external replacement with a brand-new live UdsListener at the same path
    NET_TEST_CHECK(::unlink(sock_path) == 0);
    auto l_new = UdsListener::bind(loop, addr, opts);
    NET_TEST_CHECK(l_new.has_value());

    struct stat st_new{};
    NET_TEST_CHECK(::lstat(sock_path, &st_new) == 0 && S_ISSOCK(st_new.st_mode));

    // Close old listener: must NOT unlink l_new's live socket!
    NET_TEST_CHECK(l_old->close().has_value());

    struct stat st_after{};
    NET_TEST_CHECK(::lstat(sock_path, &st_after) == 0);
    NET_TEST_CHECK(S_ISSOCK(st_after.st_mode));
    NET_TEST_CHECK(st_after.st_dev == st_new.st_dev && st_after.st_ino == st_new.st_ino);

    // Verify l_new still accepts connections cleanly
    TaskRunner<cxx::Expected<UdsStream, cxx::Error>> acc;
    TaskRunner<cxx::Expected<UdsStream, cxx::Error>> con;
    acc.start(accept_uds_one(*l_new));
    con.start(connect_uds_one(loop, addr));
    while (!acc.is_done() || !con.is_done()) {
        NET_TEST_CHECK(loop.poll_once(10).has_value());
    }
    auto srv_s = acc.take_result();
    auto cli_s = con.take_result();
    NET_TEST_CHECK(srv_s.has_value() && cli_s.has_value());
    NET_TEST_CHECK(srv_s->close().has_value());
    NET_TEST_CHECK(cli_s->close().has_value());

    // Replace path with a regular file before closing l_new: regular file must NOT be deleted!
    NET_TEST_CHECK(::unlink(sock_path) == 0);
    const int reg_fd = ::open(sock_path, O_CREAT | O_WRONLY | O_TRUNC | O_CLOEXEC, 0600);
    NET_TEST_CHECK(reg_fd >= 0);
    (void)::close(reg_fd);
    NET_TEST_CHECK(l_new->close().has_value());

    struct stat st_reg{};
    NET_TEST_CHECK(::lstat(sock_path, &st_reg) == 0 && S_ISREG(st_reg.st_mode));
    NET_TEST_CHECK(::unlink(sock_path) == 0);

    NET_TEST_CHECK(loop.shutdown().has_value());
}
#endif

void test_uds_listener_dtor_deferred_completion_no_uaf() noexcept {
    // Issue #72 #2: Destroying UdsListener while UdsAcceptAwaiter is armed must not UAF.
    if (!SocketApi::supports_uds()) {
        return;
    }
    NetLoop loop;
    NET_TEST_CHECK(loop.init().has_value());

    char sock_path[104]{};
    make_tmp_uds_path(sock_path, "uaf");
    unlink_file_raw(sock_path);

    auto heap_l = std::make_unique<UdsListener>();
    {
        auto lr = UdsListener::bind(loop, sock_path);
        NET_TEST_CHECK(lr.has_value());
        *heap_l = std::move(*lr);
    }

    TaskRunner<cxx::Expected<UdsStream, cxx::Error>> acc;
    acc.start(accept_uds_one(*heap_l));
    NET_TEST_CHECK(!acc.is_done());

    // Destroy UdsListener before poll_once drains local_ready
    heap_l.reset();
    while (!acc.is_done()) {
        NET_TEST_CHECK(loop.poll_once(5).has_value());
    }
    auto res = acc.take_result();
    NET_TEST_CHECK(!res.has_value() && res.error() == cxx::Error::cancelled);

    unlink_file_raw(sock_path);
    NET_TEST_CHECK(loop.active_fds() == 0u);
    NET_TEST_CHECK(loop.active_ops() == 0u);
    NET_TEST_CHECK(loop.shutdown().has_value());
}

#if !defined(_WIN32)
cxx::coro::ExpectedTask<std::size_t> uds_send_fds_coro(
    UdsStream& s, cxx::Span<const std::byte> payload, cxx::Span<const int> fds) noexcept {
    co_return co_await s.async_send_fds(payload, fds);
}

cxx::coro::ExpectedTask<UdsFdsRecvResult> uds_recv_fds_coro(
    UdsStream& s, cxx::Span<std::byte> payload, cxx::Span<int> out_fds) noexcept {
    co_return co_await s.async_recv_fds(payload, out_fds);
}

void test_uds_scm_rights_fd_passing() noexcept {
    NET_TEST_CHECK(SocketApi::supports_uds_fd_passing());

    NetLoop loop;
    NET_TEST_CHECK(loop.init().has_value());

    char sock_path[96]{};
    std::snprintf(sock_path, sizeof(sock_path), "/tmp/slc_scm_%ld.sock",
                  static_cast<long>(::getpid()));
    unlink_file_raw(sock_path);

    auto listener = UdsListener::bind(loop, sock_path);
    NET_TEST_CHECK(listener.has_value());

    TaskRunner<cxx::Expected<UdsStream, cxx::Error>> acc;
    TaskRunner<cxx::Expected<UdsStream, cxx::Error>> cli_t;
    acc.start([](UdsListener& l) noexcept -> cxx::coro::ExpectedTask<UdsStream> {
        co_return co_await l.async_accept();
    }(*listener));
    cli_t.start([](NetLoop& lp, const char* p) noexcept -> cxx::coro::ExpectedTask<UdsStream> {
        co_return co_await UdsStream::async_connect(lp, p);
    }(loop, sock_path));
    while (!acc.is_done() || !cli_t.is_done()) {
        NET_TEST_CHECK(loop.poll_once(10).has_value());
    }
    auto srv_r = acc.take_result();
    auto cli_r = cli_t.take_result();
    NET_TEST_CHECK(srv_r.has_value() && cli_r.has_value());
    UdsStream srv = std::move(*srv_r);
    UdsStream cli = std::move(*cli_r);

    // 1. Parameter validation: empty payload, > kMaxScmRightsFds, negative fd.
    {
        int bad_fd = -1;
        std::byte b[4]{};
        auto r1 = cli.try_send_fds(cxx::Span<const std::byte>{}, cxx::Span<const int>(&bad_fd, 0u));
        NET_TEST_CHECK(!r1.has_value() && r1.error() == cxx::Error::invalid_arg);
        auto r2 = cli.try_send_fds(cxx::Span<const std::byte>(b, sizeof(b)), cxx::Span<const int>(&bad_fd, 1u));
        NET_TEST_CHECK(!r2.has_value() && r2.error() == cxx::Error::invalid_arg);
        int too_many[kMaxScmRightsFds + 1u]{};
        auto r3 = cli.try_send_fds(cxx::Span<const std::byte>(b, sizeof(b)),
                                   cxx::Span<const int>(too_many, kMaxScmRightsFds + 1u));
        NET_TEST_CHECK(!r3.has_value() && r3.error() == cxx::Error::invalid_arg);
    }

    // 2. Async pass 4 pipe read-ends + 48B payload; verify FD_CLOEXEC and data transfer.
    {
        int pipes[4][2]{};
        int send_fds[4]{};
        for (int i = 0; i < 4; ++i) {
            NET_TEST_CHECK(::pipe(pipes[i]) == 0);
            send_fds[i] = pipes[i][0];
            const char msg = static_cast<char>('A' + i);
            NET_TEST_CHECK(::write(pipes[i][1], &msg, 1u) == 1);
        }

        std::byte tx[48]{};
        for (std::size_t i = 0u; i < sizeof(tx); ++i) {
            tx[i] = static_cast<std::byte>((i * 3u + 7u) & 0xFFu);
        }
        std::byte rx[48]{};
        int recv_fds[4]{-1, -1, -1, -1};

        TaskRunner<cxx::Expected<std::size_t, cxx::Error>> st;
        TaskRunner<cxx::Expected<UdsFdsRecvResult, cxx::Error>> rt;
        rt.start(uds_recv_fds_coro(srv, cxx::Span<std::byte>(rx, sizeof(rx)), cxx::Span<int>(recv_fds, 4u)));
        st.start(uds_send_fds_coro(cli, cxx::Span<const std::byte>(tx, sizeof(tx)), cxx::Span<const int>(send_fds, 4u)));
        while (!st.is_done() || !rt.is_done()) {
            NET_TEST_CHECK(loop.poll_once(10).has_value());
        }
        auto sr = st.take_result();
        auto rr = rt.take_result();
        NET_TEST_CHECK(sr.has_value() && *sr == sizeof(tx));
        NET_TEST_CHECK(rr.has_value() && rr->bytes_read == sizeof(tx) &&
                       rr->fds_received == 4u && !rr->fds_truncated);
        NET_TEST_CHECK(std::memcmp(tx, rx, sizeof(tx)) == 0);

        for (int i = 0; i < 4; ++i) {
            NET_TEST_CHECK(recv_fds[i] >= 0);
            NET_TEST_CHECK(SocketApi::has_cloexec(recv_fds[i]));
            char ch = 0;
            NET_TEST_CHECK(::read(recv_fds[i], &ch, 1u) == 1 && ch == static_cast<char>('A' + i));
            (void)::close(recv_fds[i]);
            (void)::close(pipes[i][0]);
            (void)::close(pipes[i][1]);
        }
    }

    // 3. Fail-closed overflow test: send 4 fds, receive with max_fds=2 -> Error::over_budget & 0 fd leak!
    {
        int pipes[4][2]{};
        int send_fds[4]{};
        for (int i = 0; i < 4; ++i) {
            NET_TEST_CHECK(::pipe(pipes[i]) == 0);
            send_fds[i] = pipes[i][0];
        }
        const int probe_before = ::dup(0);
        NET_TEST_CHECK(probe_before >= 0);
        (void)::close(probe_before);

        std::byte tx[8]{std::byte{0x55}};
        auto sr = cli.try_send_fds(cxx::Span<const std::byte>(tx, sizeof(tx)),
                                   cxx::Span<const int>(send_fds, 4u));
        NET_TEST_CHECK(sr.has_value() && *sr == sizeof(tx));

        std::byte rx[8]{};
        int small_buf[2]{-1, -1};
        auto rr = srv.try_recv_fds(cxx::Span<std::byte>(rx, sizeof(rx)),
                                   cxx::Span<int>(small_buf, 2u));
        NET_TEST_CHECK(!rr.has_value() && rr.error() == cxx::Error::over_budget);
        NET_TEST_CHECK(small_buf[0] == -1 && small_buf[1] == -1);

        const int probe_after = ::dup(0);
        NET_TEST_CHECK(probe_after == probe_before);
        (void)::close(probe_after);

        for (int i = 0; i < 4; ++i) {
            (void)::close(pipes[i][0]);
            (void)::close(pipes[i][1]);
        }
    }

    // 4. Async CoroEnv::cancel on suspended async_recv_fds.
    {
        cxx::coro::CancelSource cs;
        cxx::coro::CoroEnv env{};
        env.cancel = cs.token();
        std::byte rx[16]{};
        int fds[2]{-1, -1};
        TaskRunner<cxx::Expected<UdsFdsRecvResult, cxx::Error>> rt;
        rt.start(uds_recv_fds_coro(srv, cxx::Span<std::byte>(rx, sizeof(rx)), cxx::Span<int>(fds, 2u)), &env);
        NET_TEST_CHECK(loop.poll_once(0).has_value());
        (void)cs.request_cancel(cxx::Error::cancelled);
        while (!rt.is_done()) {
            NET_TEST_CHECK(loop.poll_once(5).has_value());
        }
        auto rr = rt.take_result();
        NET_TEST_CHECK(!rr.has_value() && rr.error() == cxx::Error::cancelled);
    }

    NET_TEST_CHECK(cli.close().has_value());
    NET_TEST_CHECK(srv.close().has_value());
    NET_TEST_CHECK(listener->close().has_value());
    unlink_file_raw(sock_path);
    NET_TEST_CHECK(loop.active_fds() == 0u);
    NET_TEST_CHECK(loop.active_ops() == 0u);
    NET_TEST_CHECK(loop.shutdown().has_value());
}
#endif

void test_udp_gso_gro_and_fallback() noexcept {
    NetLoop loop;
    NET_TEST_CHECK(loop.init().has_value());

    const UdpGsoGroCapabilities caps = UdpSocket::gso_gro_capabilities();
    // Calling a second time must return identical cached capabilities.
    const UdpGsoGroCapabilities caps2 = SocketApi::udp_gso_gro_capabilities();
    NET_TEST_CHECK(caps.has_gso == caps2.has_gso && caps.has_gro == caps2.has_gro &&
                   caps.max_gso_segments == caps2.max_gso_segments &&
                   caps.max_gro_bytes == caps2.max_gro_bytes);

    UdpOptions rx_opts{};
    rx_opts.rcvbuf = 262144;
    if (caps.has_gro && caps.max_gro_bytes > 0u) {
        rx_opts.gro_max_coalesced_size = caps.max_gro_bytes;
    }
    auto rx_exp = UdpSocket::bind(loop, SocketAddr::loopback_v4(0u), rx_opts);
    auto tx_exp = UdpSocket::bind(loop, SocketAddr::loopback_v4(0u));
    NET_TEST_CHECK(rx_exp.has_value() && tx_exp.has_value());
    UdpSocket rx = std::move(*rx_exp);
    UdpSocket tx = std::move(*tx_exp);

    auto rx_addr_exp = rx.local_addr();
    auto tx_addr_exp = tx.local_addr();
    NET_TEST_CHECK(rx_addr_exp.has_value() && tx_addr_exp.has_value());
    const SocketAddr rx_addr = *rx_addr_exp;
    const SocketAddr tx_addr = *tx_addr_exp;

    // Parameter validation: segment_size == 0 or nullptr with len > 0 must return invalid_arg.
    {
        std::byte tmp[64]{};
        auto bad0 = tx.try_send_gso(cxx::Span<const std::byte>(tmp, sizeof(tmp)), 0u, rx_addr);
        NET_TEST_CHECK(!bad0.has_value() && bad0.error() == cxx::Error::invalid_arg);

        int32_t os_err = 0;
        auto bad_ptr = SocketApi::send_udp_gso_nonblock(
            tx.native_fd(), nullptr, 16u, 16u, rx_addr, os_err);
        NET_TEST_CHECK(!bad_ptr.has_value() && bad_ptr.error() == cxx::Error::invalid_arg);

        SocketAddr peer{};
        uint32_t seg_sz = 0u;
        bool trunc = false;
        os_err = 0;
        auto bad_rx = SocketApi::recv_udp_gro_nonblock(
            rx.native_fd(), nullptr, 16u, peer, seg_sz, trunc, os_err);
        NET_TEST_CHECK(!bad_rx.has_value() && bad_rx.error() == cxx::Error::invalid_arg);
    }

    // Send 4 segments of 256B = 1024B via try_send_gso (uses kernel GSO when supported,
    // or seamlessly falls back to sliced sendto_nonblock when unsupported).
    constexpr uint32_t kSegSize = 256u;
    constexpr std::size_t kNumSegs = 4u;
    constexpr std::size_t kTotalBytes = kSegSize * kNumSegs;
    std::byte tx_buf[kTotalBytes]{};
    for (std::size_t s = 0u; s < kNumSegs; ++s) {
        std::memset(tx_buf + s * kSegSize, static_cast<int>(0x10u + s), kSegSize);
    }

    auto sent_exp = tx.try_send_gso(cxx::Span<const std::byte>(tx_buf, kTotalBytes), kSegSize, rx_addr);
    NET_TEST_CHECK(sent_exp.has_value() && *sent_exp == kTotalBytes);

    // Receive all 1024B via try_recv_gro (may arrive coalesced in 1 call or across <= 4 calls).
    std::byte rx_accum[kTotalBytes]{};
    std::size_t rx_total = 0u;
    std::byte rx_scratch[4096]{};
    for (int iter = 0; iter < 200 && rx_total < kTotalBytes; ++iter) {
        auto rr = rx.try_recv_gro(cxx::Span<std::byte>(rx_scratch, sizeof(rx_scratch)));
        if (rr.has_value()) {
            NET_TEST_CHECK(!rr->truncated);
            NET_TEST_CHECK(rr->peer.is_v4() && rr->peer.port == tx_addr.port);
            NET_TEST_CHECK(rr->bytes > 0u && rr->segment_size > 0u);
            NET_TEST_CHECK(rr->segment_size <= rr->bytes);
            NET_TEST_CHECK(rx_total + rr->bytes <= kTotalBytes);
            std::memcpy(rx_accum + rx_total, rx_scratch, rr->bytes);
            rx_total += rr->bytes;
        } else {
            NET_TEST_CHECK(rr.error() == cxx::Error::busy);
            (void)loop.poll_once(5);
        }
    }
    NET_TEST_CHECK(rx_total == kTotalBytes);
    NET_TEST_CHECK(std::memcmp(rx_accum, tx_buf, kTotalBytes) == 0);

    // Explicitly toggle socket-level GSO/GRO options when supported.
    if (caps.has_gso) {
        NET_TEST_CHECK(tx.set_gso_segment_size(kSegSize).has_value());
        NET_TEST_CHECK(tx.set_gso_segment_size(0u).has_value());
    }
    if (caps.has_gro && caps.max_gro_bytes > 0u) {
        NET_TEST_CHECK(rx.set_gro_max_coalesced(caps.max_gro_bytes).has_value());
        NET_TEST_CHECK(rx.set_gro_max_coalesced(0u).has_value());
    }

    NET_TEST_CHECK(tx.close().has_value());
    NET_TEST_CHECK(rx.close().has_value());
    NET_TEST_CHECK(loop.shutdown().has_value());
}

} // namespace

int main() {
    test_unix_address_validation();
    test_udp_nullptr_bounds_checks();
    test_udp_gso_gro_and_fallback();
#if !defined(_WIN32)
    test_uds_inode_replacement_no_misdelete();
    test_uds_scm_rights_fd_passing();
#endif
    test_uds_listener_dtor_deferred_completion_no_uaf();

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

    test_uds_full_suite(*eng, *gate);
    test_udp_full_suite(*eng, *gate);

    std::printf("test_net_uds_udp PASS\n");
    return 0;
}
