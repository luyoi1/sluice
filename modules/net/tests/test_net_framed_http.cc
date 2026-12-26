#include "test_net_helpers.hpp"

#include <atomic>
#include <cstddef>
#include <cstdint>
#include <cstdio>
#include <cstdlib>
#include <cstring>
#include <thread>
#if !defined(_WIN32)
#  include <unistd.h>
#endif

namespace {

using namespace sluice;
using namespace sluice::net;
using namespace sluice::net::test;

using TestFramePool = cxx::coro::CoroFramePool<65536u, 32u>;
using TestSlabPool = FixedSlabPool<4096u, 16u>;

static TestFramePool g_frame_pool;
static TestSlabPool g_slab_pool;

cxx::coro::ExpectedTask<TcpStream> accept_tcp_one(TcpListener& l) noexcept {
    co_return co_await l.async_accept();
}

cxx::coro::ExpectedTask<TcpStream> connect_tcp_one(NetLoop& loop, Endpoint ep) noexcept {
    co_return co_await TcpStream::async_connect(loop, ep);
}

cxx::coro::ExpectedTask<UdsStream> accept_uds_one(UdsListener& l) noexcept {
    co_return co_await l.async_accept();
}

cxx::coro::ExpectedTask<UdsStream> connect_uds_one(NetLoop& loop, const UnixAddress& addr) noexcept {
    co_return co_await UdsStream::async_connect(loop, addr);
}

void setup_tcp_pair(NetLoop& loop, TcpListener& l, TcpStream& srv, TcpStream& cli) noexcept {
    auto ep = l.local_endpoint();
    NET_TEST_CHECK(ep.has_value());
    TaskRunner<cxx::Expected<TcpStream, cxx::Error>> acc;
    TaskRunner<cxx::Expected<TcpStream, cxx::Error>> con;
    acc.start(accept_tcp_one(l));
    con.start(connect_tcp_one(loop, *ep));
    while (!acc.is_done() || !con.is_done()) {
        NET_TEST_CHECK(loop.poll_once(10).has_value());
    }
    auto sr = acc.take_result();
    auto cr = con.take_result();
    NET_TEST_CHECK(sr.has_value() && cr.has_value());
    srv = std::move(*sr);
    cli = std::move(*cr);
}

void test_framed_length_prefixed(NetLoop& loop, cxx::ByteGate& gate,
                                 StreamSocket& srv, StreamSocket& cli) noexcept {
    CarryBuffer<256u> carry{};
    FramedStream reader(srv, carry.span());
    CarryBuffer<64u> dummy_w{};
    FramedStream writer(cli, dummy_w.span());

    // 1. Multi-frame coalesced u32_be + 0-byte frame + header_first
    {
        LengthPrefixedConfig cfg{};
        cfg.format = LengthPrefixFormat::u32_be;
        cfg.policy = LengthPrefixedPolicy::header_first;
        cfg.max_frame_bytes = 512u;

        const char p1[] = "alpha";
        const char p2[] = "beta-frame";
        auto w1 = drive_task(loop, writer.async_write_length_prefixed(
            cfg.format, cxx::Span<const std::byte>(reinterpret_cast<const std::byte*>(p1), 5u)));
        auto w0 = drive_task(loop, writer.async_write_length_prefixed(
            cfg.format, cxx::Span<const std::byte>{}));
        auto w2 = drive_task(loop, writer.async_write_length_prefixed(
            cfg.format, cxx::Span<const std::byte>(reinterpret_cast<const std::byte*>(p2), 10u)));
        NET_TEST_CHECK(w1.has_value() && w0.has_value() && w2.has_value());

        auto r1 = drive_task(loop, reader.async_read_length_prefixed_leased(
            loop, gate.ref(), g_slab_pool, cfg));
        NET_TEST_CHECK(r1.has_value() && !r1->eof && r1->frame_len == 5u);
        NET_TEST_CHECK(std::memcmp(r1->buf.readable_span().data(), p1, 5u) == 0);
        r1->buf.reset();

        auto r0 = drive_task(loop, reader.async_read_length_prefixed_leased(
            loop, gate.ref(), g_slab_pool, cfg));
        NET_TEST_CHECK(r0.has_value() && !r0->eof && r0->frame_len == 0u && !r0->buf.valid());

        auto r2 = drive_task(loop, reader.async_read_length_prefixed_leased(
            loop, gate.ref(), g_slab_pool, cfg));
        NET_TEST_CHECK(r2.has_value() && !r2->eof && r2->frame_len == 10u);
        NET_TEST_CHECK(std::memcmp(r2->buf.readable_span().data(), p2, 10u) == 0);
        r2->buf.reset();
        NET_TEST_CHECK(g_slab_pool.in_use() == 0u);
        NET_TEST_CHECK(gate.stats()->used_bytes == 0);
    }

    // 2. speculative_shrink (1-syscall small-frame path with exact ByteGate shrink)
    {
        LengthPrefixedConfig cfg{};
        cfg.format = LengthPrefixFormat::u16_le;
        cfg.policy = LengthPrefixedPolicy::speculative_shrink;
        cfg.max_frame_bytes = 512u;
        cfg.speculative_bytes = 128u;

        const char p[] = "speculative!";
        auto w = drive_task(loop, writer.async_write_length_prefixed(
            std::allocator_arg, g_frame_pool, cfg.format,
            cxx::Span<const std::byte>(reinterpret_cast<const std::byte*>(p), 12u)));
        NET_TEST_CHECK(w.has_value());

        auto r = drive_task(loop, reader.async_read_length_prefixed_leased(
            std::allocator_arg, g_frame_pool, loop, gate.ref(), g_slab_pool, cfg));
        NET_TEST_CHECK(r.has_value() && !r->eof && r->frame_len == 12u);
        NET_TEST_CHECK(std::memcmp(r->buf.readable_span().data(), p, 12u) == 0);
        // Must have shrunk ByteGate lease from 128B down to exact 12B!
        NET_TEST_CHECK(gate.stats()->used_bytes == 12);
        r->buf.reset();
        NET_TEST_CHECK(gate.stats()->used_bytes == 0);
    }

    // 3. Oversized frame pre-admission reject (0 ByteGate bytes & 0 slabs!)
    {
        LengthPrefixedConfig cfg{};
        cfg.format = LengthPrefixFormat::u32_be;
        cfg.policy = LengthPrefixedPolicy::header_first;
        cfg.max_frame_bytes = 16u;

        const std::byte bad_hdr[4]{
            std::byte{0}, std::byte{0}, std::byte{0}, std::byte{64}};
        auto w = drive_task(loop, cli.async_write_all(cxx::Span<const std::byte>(bad_hdr, 4u)));
        NET_TEST_CHECK(w.has_value());

        auto r = drive_task(loop, reader.async_read_length_prefixed_leased(
            loop, gate.ref(), g_slab_pool, cfg));
        NET_TEST_CHECK(!r.has_value() && r.error() == cxx::Error::over_budget);
        NET_TEST_CHECK(g_slab_pool.in_use() == 0u);
        NET_TEST_CHECK(gate.stats()->used_bytes == 0);
    }
}

void test_framed_delimited(NetLoop& loop, cxx::ByteGate& gate,
                           StreamSocket& srv, StreamSocket& cli) noexcept {
    // Deliberately small 8-byte carry buffer to prove zero-overflow carry invariant!
    CarryBuffer<8u> carry{};
    FramedStream reader(srv, carry.span());

    DelimitedConfig cfg{};
    cfg.delim[0] = '\r';
    cfg.delim[1] = '\n';
    cfg.delim_len = 2u;
    cfg.strip_delimiter = true;
    cfg.max_frame_bytes = 64u;

    // Split "\r" and "\n" across separate writes + coalesced trailing line.
    const char part1[] = "hello\r";
    const char part2[] = "\n\r\nsecond-line\r\n";
    auto w1 = drive_task(loop, cli.async_write_all(
        cxx::Span<const std::byte>(reinterpret_cast<const std::byte*>(part1), sizeof(part1) - 1u)));
    NET_TEST_CHECK(w1.has_value());

    TaskRunner<cxx::Expected<FramedReadResult, cxx::Error>> r_task;
    r_task.start(reader.async_read_delimited_leased(loop, gate.ref(), g_slab_pool, cfg));
    NET_TEST_CHECK(loop.poll_once(5).has_value());
    auto w2 = drive_task(loop, cli.async_write_all(
        cxx::Span<const std::byte>(reinterpret_cast<const std::byte*>(part2), sizeof(part2) - 1u)));
    NET_TEST_CHECK(w2.has_value());
    while (!r_task.is_done()) {
        NET_TEST_CHECK(loop.poll_once(10).has_value());
    }
    auto r1 = r_task.take_result();
    NET_TEST_CHECK(r1.has_value() && !r1->eof && r1->frame_len == 5u);
    NET_TEST_CHECK(std::memcmp(r1->buf.readable_span().data(), "hello", 5u) == 0);
    NET_TEST_CHECK(gate.stats()->used_bytes == 5);
    r1->buf.reset();

    // Empty delimited line -> frame_len == 0, eof == false
    auto r2 = drive_task(loop, reader.async_read_delimited_leased(loop, gate.ref(), g_slab_pool, cfg));
    NET_TEST_CHECK(r2.has_value() && !r2->eof && r2->frame_len == 0u && !r2->buf.valid());

    // Coalesced second line
    auto r3 = drive_task(loop, reader.async_read_delimited_leased(loop, gate.ref(), g_slab_pool, cfg));
    NET_TEST_CHECK(r3.has_value() && !r3->eof && r3->frame_len == 11u);
    NET_TEST_CHECK(std::memcmp(r3->buf.readable_span().data(), "second-line", 11u) == 0);
    r3->buf.reset();
    NET_TEST_CHECK(g_slab_pool.in_use() == 0u);
    NET_TEST_CHECK(gate.stats()->used_bytes == 0);

    // Oversized line -> Error::over_budget + immediate lease/slab release
    char too_long[80]{};
    std::memset(too_long, 'X', sizeof(too_long));
    auto wo = drive_task(loop, cli.async_write_all(
        cxx::Span<const std::byte>(reinterpret_cast<const std::byte*>(too_long), sizeof(too_long))));
    NET_TEST_CHECK(wo.has_value());
    auto ro = drive_task(loop, reader.async_read_delimited_leased(loop, gate.ref(), g_slab_pool, cfg));
    NET_TEST_CHECK(!ro.has_value() && ro.error() == cxx::Error::over_budget);
    NET_TEST_CHECK(g_slab_pool.in_use() == 0u);
    NET_TEST_CHECK(gate.stats()->used_bytes == 0);
}

struct MetricsCtx {
    NetLoop* loop = nullptr;
    std::atomic<bool> healthy{true};
};

bool check_health(void* ctx) noexcept {
    return static_cast<MetricsCtx*>(ctx)->healthy.load(std::memory_order_relaxed);
}

void write_metrics(const HttpRequestView& /*req*/, HttpResponseWriter& res, void* ctx) noexcept {
    auto* mctx = static_cast<MetricsCtx*>(ctx);
    auto ns = mctx->loop->stats();
    (void)res.append_body(TextView::literal(
        "# HELP sluice_net_loop_active_fds Active fds\n"
        "# TYPE sluice_net_loop_active_fds gauge\n"
        "sluice_net_loop_active_fds "));
    char num[24]{};
    const int n = std::snprintf(
        num, sizeof(num), "%u\n", ns.has_value() ? ns->active_fds : 0u);
    if (n > 0) {
        (void)res.append_body(TextView(num, static_cast<std::size_t>(n)));
    }
}

cxx::coro::ExpectedTask<std::size_t> tcp_read_some(
    TcpStream& c, std::byte* b, std::size_t n, cxx::coro::CancelToken cancel) noexcept {
    co_return co_await c.async_read(cxx::Span<std::byte>(b, n), cancel);
}

void test_http_unit_and_server(cxx::Engine& eng, cxx::ByteGate& gate) noexcept {
    NetLoop loop;
    NET_TEST_CHECK(loop.init().has_value());

    MetricsCtx mctx{};
    mctx.loop = &loop;
    MetricsHealthRouter router{&check_health, &mctx, &write_metrics, &mctx};

    HttpServerConfig hcfg{};
    hcfg.max_header_bytes = 256u;
    hcfg.max_response_bytes = 1024u;
    hcfg.header_timeout_ms = 120u;
    hcfg.write_timeout_ms = 500u;
    hcfg.keepalive_idle_ms = 500u;
    hcfg.enable_keep_alive = true;

    HttpEndpointServer server(hcfg, &MetricsHealthRouter::handle, &router);

    auto listener = TcpListener::bind(loop, Endpoint::loopback_v4(0u));
    NET_TEST_CHECK(listener.has_value());
    auto ep = listener->local_endpoint();
    NET_TEST_CHECK(ep.has_value());

    std::byte resp_buf[1024]{};
    cxx::EngineRef eng_ref = eng.ref();

    // Helper running one request/connection concurrently with a client coroutine.
    auto run_case = [&](const char* req_str, const char* expect_substr,
                        bool healthy = true, bool expect_empty_body = false) {
        mctx.healthy.store(healthy, std::memory_order_relaxed);
        TaskRunner<cxx::Expected<TcpStream, cxx::Error>> acc;
        acc.start(accept_tcp_one(*listener));
        TaskRunner<cxx::Expected<TcpStream, cxx::Error>> con;
        con.start(connect_tcp_one(loop, *ep));
        while (!acc.is_done() || !con.is_done()) {
            NET_TEST_CHECK(loop.poll_once(10).has_value());
        }
        auto s_r = acc.take_result();
        auto c_r = con.take_result();
        NET_TEST_CHECK(s_r.has_value() && c_r.has_value());

        TaskRunner<cxx::Status> srv_task;
        srv_task.start(server.serve_connection(
            std::allocator_arg, g_frame_pool, std::move(*s_r), loop, gate.ref(),
            g_slab_pool, eng_ref, cxx::Span<std::byte>(resp_buf, sizeof(resp_buf)), 0u));

        TcpStream cli = std::move(*c_r);
        auto wr = drive_task(loop, cli.async_write_all(
            cxx::Span<const std::byte>(reinterpret_cast<const std::byte*>(req_str), std::strlen(req_str))));
        NET_TEST_CHECK(wr.has_value());

        char out[2048]{};
        std::size_t off = 0u;
        while (off < sizeof(out) - 1u) {
            TaskRunner<cxx::Expected<std::size_t, cxx::Error>> rd;
            rd.start(tcp_read_some(
                cli, reinterpret_cast<std::byte*>(out + off),
                sizeof(out) - 1u - off, cxx::coro::CancelToken{}));
            while (!rd.is_done()) {
                NET_TEST_CHECK(loop.poll_once(5).has_value());
            }
            auto rr = rd.take_result();
            if (!rr.has_value() || *rr == 0u) {
                break;
            }
            off += *rr;
        }
        while (!srv_task.is_done()) {
            NET_TEST_CHECK(loop.poll_once(5).has_value());
        }
        NET_TEST_CHECK(srv_task.take_result().has_value());
        NET_TEST_CHECK(cli.close().has_value());
        out[off] = '\0';
        if (std::strstr(out, expect_substr) == nullptr) {
            std::fprintf(stderr, "[framed_http] mismatch: expected '%s', got (%zu bytes):\n%s\n",
                         expect_substr, off, out);
            std::fflush(stderr);
        }
        NET_TEST_CHECK(std::strstr(out, expect_substr) != nullptr);
        if (expect_empty_body) {
            const char* sep = std::strstr(out, "\r\n\r\n");
            NET_TEST_CHECK(sep != nullptr && sep[4] == '\0');
        }
        NET_TEST_CHECK(g_slab_pool.in_use() == 0u);
        NET_TEST_CHECK(gate.stats()->used_bytes == 0);
    };

    run_case("GET /healthz HTTP/1.1\r\nHost: localhost\r\nConnection: close\r\n\r\n", "200 OK");
    run_case("GET /healthz HTTP/1.1\r\nHost: localhost\r\nConnection: close\r\n\r\n", "503 Service Unavailable", false);
    run_case("GET /metrics HTTP/1.1\r\nHost: localhost\r\nConnection: close\r\n\r\n", "sluice_net_loop_active_fds");
    run_case("HEAD /metrics HTTP/1.1\r\nHost: localhost\r\nConnection: close\r\n\r\n", "Content-Length:", true, true);
    run_case("GET /nope HTTP/1.1\r\nHost: localhost\r\nConnection: close\r\n\r\n", "404 Not Found");
    run_case("POST /metrics HTTP/1.1\r\nHost: localhost\r\nConnection: close\r\n\r\n", "405 Method Not Allowed");
    run_case("GET /metrics HTTP/1.1\r\nConnection: close\r\n\r\n", "400 Bad Request");
    run_case("GET /metrics HTTP/1.1\r\nHost: a\r\nTransfer-Encoding: chunked\r\n\r\n", "400 Bad Request");
    run_case("GET /metrics HTTP/2.0\r\nHost: a\r\n\r\n", "505 HTTP Version Not Supported");

    // 431 oversized headers (> max_header_bytes 256)
    char big_hdr[400]{};
    const int n1 = std::snprintf(big_hdr, sizeof(big_hdr), "GET /metrics HTTP/1.1\r\nHost: a\r\nX-Big: ");
    std::memset(big_hdr + n1, 'Z', 300u);
    std::memcpy(big_hdr + n1 + 300, "\r\n\r\n", 4u);
    big_hdr[n1 + 304] = '\0';
    run_case(big_hdr, "431 Request Header Fields Too Large");

    // Slowloris timeout: send partial header and stall past header_timeout_ms (120ms)
    {
        TaskRunner<cxx::Expected<TcpStream, cxx::Error>> acc;
        acc.start(accept_tcp_one(*listener));
        TaskRunner<cxx::Expected<TcpStream, cxx::Error>> con;
        con.start(connect_tcp_one(loop, *ep));
        while (!acc.is_done() || !con.is_done()) {
            NET_TEST_CHECK(loop.poll_once(10).has_value());
        }
        auto s_r = acc.take_result();
        auto c_r = con.take_result();
        NET_TEST_CHECK(s_r.has_value() && c_r.has_value());

        TaskRunner<cxx::Status> srv_task;
        srv_task.start(server.serve_connection(
            std::allocator_arg, g_frame_pool, std::move(*s_r), loop, gate.ref(),
            g_slab_pool, eng_ref, cxx::Span<std::byte>(resp_buf, sizeof(resp_buf)), 0u));

        TcpStream cli = std::move(*c_r);
        const char partial[] = "GET /metrics HTTP/1.1\r\nHo";
        auto wr = drive_task(loop, cli.async_write_all(
            cxx::Span<const std::byte>(reinterpret_cast<const std::byte*>(partial), sizeof(partial) - 1u)));
        NET_TEST_CHECK(wr.has_value());

        while (!srv_task.is_done()) {
            NET_TEST_CHECK(loop.poll_once(10).has_value());
        }
        NET_TEST_CHECK(srv_task.take_result().has_value());
        NET_TEST_CHECK(cli.close().has_value());
        NET_TEST_CHECK(g_slab_pool.in_use() == 0u);
        NET_TEST_CHECK(gate.stats()->used_bytes == 0);
    }

    // Live external curl check against ephemeral 127.0.0.1:0 (when curl is installed).
#if defined(_WIN32)
    const bool has_curl = (::GetFileAttributesA("C:\\Windows\\System32\\curl.exe") != INVALID_FILE_ATTRIBUTES);
#else
    const bool has_curl = (::access("/usr/bin/curl", X_OK) == 0);
#endif
    if (has_curl) {
        std::atomic<bool> curl_done{false};
        std::atomic<int> curl_rc{-1};
        const uint16_t port = ep->port;

        std::thread curl_thr([port, &curl_done, &curl_rc]() {
            char cmd[512]{};
#if defined(_WIN32)
            std::snprintf(
                cmd, sizeof(cmd),
                "C:\\Windows\\System32\\curl.exe -sf --max-time 3 http://127.0.0.1:%u/healthz "
                "http://127.0.0.1:%u/metrics > NUL && "
                "C:\\Windows\\System32\\curl.exe -sfI --max-time 3 http://127.0.0.1:%u/metrics > NUL",
                static_cast<unsigned>(port),
                static_cast<unsigned>(port),
                static_cast<unsigned>(port));
#else
            std::snprintf(
                cmd, sizeof(cmd),
                "/usr/bin/curl -sf --max-time 3 http://127.0.0.1:%u/healthz "
                "http://127.0.0.1:%u/metrics > /dev/null && "
                "/usr/bin/curl -sfI --max-time 3 http://127.0.0.1:%u/metrics > /dev/null",
                static_cast<unsigned>(port),
                static_cast<unsigned>(port),
                static_cast<unsigned>(port));
#endif
            curl_rc.store(std::system(cmd), std::memory_order_release);
            curl_done.store(true, std::memory_order_release);
        });

        constexpr int kMaxConns = 4;
        std::byte per_conn_resp[kMaxConns][1024]{};
        TaskRunner<cxx::Status> active[kMaxConns];
        bool active_busy[kMaxConns]{};
        TaskRunner<cxx::Expected<TcpStream, cxx::Error>> pending_acc;
        bool acc_armed = false;

        while (!curl_done.load(std::memory_order_acquire)) {
            if (!acc_armed) {
                pending_acc.start(accept_tcp_one(*listener));
                acc_armed = true;
            }
            NET_TEST_CHECK(loop.poll_once(5).has_value());
            if (acc_armed && pending_acc.is_done()) {
                auto sr = pending_acc.take_result();
                acc_armed = false;
                if (sr.has_value()) {
                    for (int i = 0; i < kMaxConns; ++i) {
                        if (!active_busy[i]) {
                            active_busy[i] = true;
                            active[i].start(server.serve_connection(
                                std::allocator_arg, g_frame_pool, std::move(*sr), loop, gate.ref(),
                                g_slab_pool, eng_ref,
                                cxx::Span<std::byte>(per_conn_resp[i], sizeof(per_conn_resp[i])),
                                static_cast<uint32_t>(i)));
                            break;
                        }
                    }
                }
            }
            for (int i = 0; i < kMaxConns; ++i) {
                if (active_busy[i] && active[i].is_done()) {
                    (void)active[i].take_result();
                    active_busy[i] = false;
                }
            }
        }
        curl_thr.join();
        NET_TEST_CHECK(curl_rc.load(std::memory_order_acquire) == 0);

        if (acc_armed) {
            (void)listener->close();
            while (!pending_acc.is_done()) {
                (void)loop.poll_once(5);
            }
            (void)pending_acc.take_result();
        }
        for (int i = 0; i < kMaxConns; ++i) {
            if (active_busy[i]) {
                while (!active[i].is_done()) {
                    (void)loop.poll_once(5);
                }
                (void)active[i].take_result();
            }
        }
    }

    (void)listener->close();
    NET_TEST_CHECK(loop.shutdown().has_value());
}

void test_framed_desync_and_recovery(cxx::ByteGate& gate) noexcept {
    NetLoop loop;
    NET_TEST_CHECK(loop.init().has_value());
    auto l = TcpListener::bind(loop, Endpoint::loopback_v4(0u));
    NET_TEST_CHECK(l.has_value());
    TcpStream srv, cli;
    setup_tcp_pair(loop, *l, srv, cli);

    // Subtest A: header_first slab exhaustion after length prefix -> pending header preserved & recovered.
    {
        FixedSlabPool<256u, 1u> tiny_pool;
        CarryBuffer<64u> carry{};
        FramedStream reader(srv, carry.span());
        CarryBuffer<64u> dummy_w{};
        FramedStream writer(cli, dummy_w.span());

        LengthPrefixedConfig cfg{};
        cfg.format = LengthPrefixFormat::u32_be;
        cfg.policy = LengthPrefixedPolicy::header_first;
        cfg.max_frame_bytes = 128u;

        const char msg[] = "recovered!";
        auto w = drive_task(loop, writer.async_write_length_prefixed(
            cfg.format, cxx::Span<const std::byte>(reinterpret_cast<const std::byte*>(msg), 10u)));
        NET_TEST_CHECK(w.has_value());

        // Exhaust the 1-slot slab pool so allocation fails AFTER length prefix is consumed.
        std::byte* pinned = tiny_pool.allocate();
        NET_TEST_CHECK(pinned != nullptr);

        auto r_fail = drive_task(loop, reader.async_read_length_prefixed_leased(
            loop, gate.ref(), tiny_pool, cfg));
        NET_TEST_CHECK(!r_fail.has_value() && r_fail.error() == cxx::Error::busy);
        NET_TEST_CHECK(reader.has_pending_header());
        NET_TEST_CHECK(!reader.is_desynchronized());

        // Release slab and retry: must read exact payload without treating payload as length prefix!
        tiny_pool.deallocate(pinned);
        auto r_ok = drive_task(loop, reader.async_read_length_prefixed_leased(
            loop, gate.ref(), tiny_pool, cfg));
        NET_TEST_CHECK(r_ok.has_value() && !r_ok->eof && r_ok->frame_len == 10u);
        NET_TEST_CHECK(std::memcmp(r_ok->buf.readable_span().data(), msg, 10u) == 0);
        NET_TEST_CHECK(!reader.has_pending_header());
        NET_TEST_CHECK(!reader.is_desynchronized());
        r_ok->buf.reset();
        NET_TEST_CHECK(tiny_pool.in_use() == 0u);
        NET_TEST_CHECK(gate.stats()->used_bytes == 0);
    }

    // Subtest B: ByteGate exhaustion/cancel after length prefix -> pending header preserved & recovered.
    {
        CarryBuffer<64u> carry{};
        FramedStream reader(srv, carry.span());
        CarryBuffer<64u> dummy_w{};
        FramedStream writer(cli, dummy_w.span());

        LengthPrefixedConfig cfg{};
        cfg.format = LengthPrefixFormat::u32_be;
        cfg.policy = LengthPrefixedPolicy::header_first;
        cfg.max_frame_bytes = 128u;

        const char msg[] = "gate-retry";
        auto w = drive_task(loop, writer.async_write_length_prefixed(
            cfg.format, cxx::Span<const std::byte>(reinterpret_cast<const std::byte*>(msg), 10u)));
        NET_TEST_CHECK(w.has_value());

        // Drain full ByteGate budget so acquire suspends, then cancel.
        auto hold = gate.try_acquire(cxx::LaneClass::fast, 65536, 0u, {});
        NET_TEST_CHECK(hold.has_value());

        cxx::coro::CancelSource csrc;
        TaskRunner<cxx::Expected<FramedReadResult, cxx::Error>> r_task;
        r_task.start(reader.async_read_length_prefixed_leased(
            loop, gate.ref(), g_slab_pool, cfg, {}, csrc.token()));
        NET_TEST_CHECK(loop.poll_once(5).has_value());
        (void)csrc.request_cancel(cxx::Error::cancelled);
        while (!r_task.is_done()) {
            NET_TEST_CHECK(loop.poll_once(5).has_value());
        }
        auto r_cancel = r_task.take_result();
        NET_TEST_CHECK(!r_cancel.has_value() && r_cancel.error() == cxx::Error::cancelled);
        NET_TEST_CHECK(reader.has_pending_header());
        NET_TEST_CHECK(!reader.is_desynchronized());

        // Release budget and retry -> succeeds with exact payload.
        (void)hold->reset();
        auto r_ok = drive_task(loop, reader.async_read_length_prefixed_leased(
            loop, gate.ref(), g_slab_pool, cfg));
        NET_TEST_CHECK(r_ok.has_value() && !r_ok->eof && r_ok->frame_len == 10u);
        NET_TEST_CHECK(std::memcmp(r_ok->buf.readable_span().data(), msg, 10u) == 0);
        r_ok->buf.reset();
        NET_TEST_CHECK(gate.stats()->used_bytes == 0);
    }

    // Subtest C: over_budget marks stream desynchronized so subsequent read fails immediately.
    {
        CarryBuffer<64u> carry{};
        FramedStream reader(srv, carry.span());

        LengthPrefixedConfig cfg{};
        cfg.format = LengthPrefixFormat::u32_be;
        cfg.policy = LengthPrefixedPolicy::header_first;
        cfg.max_frame_bytes = 8u;

        // 4-byte length = 32 (> max_frame_bytes 8) followed by 8 payload bytes.
        const std::byte bad_frame[12]{
            std::byte{0}, std::byte{0}, std::byte{0}, std::byte{32},
            std::byte{0}, std::byte{0}, std::byte{0}, std::byte{4},
            std::byte{'A'}, std::byte{'B'}, std::byte{'C'}, std::byte{'D'}};
        auto w = drive_task(loop, cli.async_write_all(cxx::Span<const std::byte>(bad_frame, 12u)));
        NET_TEST_CHECK(w.has_value());

        auto r1 = drive_task(loop, reader.async_read_length_prefixed_leased(
            loop, gate.ref(), g_slab_pool, cfg));
        NET_TEST_CHECK(!r1.has_value() && r1.error() == cxx::Error::over_budget);
        NET_TEST_CHECK(reader.is_desynchronized());

        // Subsequent read MUST fail immediately instead of reading the remaining payload as a frame!
        auto r2 = drive_task(loop, reader.async_read_length_prefixed_leased(
            loop, gate.ref(), g_slab_pool, cfg));
        NET_TEST_CHECK(!r2.has_value() && r2.error() == cxx::Error::cancelled);
    }

    NET_TEST_CHECK(srv.close().has_value());
    NET_TEST_CHECK(cli.close().has_value());
    NET_TEST_CHECK(l->close().has_value());
    NET_TEST_CHECK(loop.shutdown().has_value());
}

void borrowed_view_handler(const HttpRequestView& req, HttpResponseWriter& res, void* /*ctx*/) noexcept {
    // Deliberately borrow req.path (into status reason) and req.query (into external body)
    // directly from the request header slab to verify hdr_buf is kept alive across format + writev!
    NET_TEST_CHECK(res.set_status(200u, req.path));
    NET_TEST_CHECK(res.set_content_type(TextView::literal("text/plain")));
    NET_TEST_CHECK(res.set_external_body(req.query.as_bytes()));
}

void test_http_borrowed_view_and_limits(cxx::Engine& eng, cxx::ByteGate& gate) noexcept {
    // 1. Unit tests for HttpResponseWriter header injection rejection & external body cap.
    {
        std::byte ibuf[16]{};
        HttpResponseWriter w(cxx::Span<std::byte>(ibuf, sizeof(ibuf)), 8u);
        NET_TEST_CHECK(!w.set_status(99u));
        NET_TEST_CHECK(!w.set_status(600u));
        NET_TEST_CHECK(!w.set_status(200u, TextView::literal("OK\r\nX-Injected: 1")));
        NET_TEST_CHECK(!w.set_content_type(TextView::literal("text/plain\r\nX-Bad: 1")));
        NET_TEST_CHECK(!w.set_extra_header(TextView::literal("X-Ok: 1\r\nX-Evil: 2")));
        NET_TEST_CHECK(!w.set_extra_header(TextView::literal("Content-Length: 0")));
        NET_TEST_CHECK(!w.set_extra_header(TextView::literal("Transfer-Encoding: chunked")));
        NET_TEST_CHECK(!w.set_extra_header(TextView::literal("Connection: keep-alive")));
        NET_TEST_CHECK(!w.set_extra_header(TextView::literal("Bad Name: val")));
        NET_TEST_CHECK(w.set_extra_header(TextView::literal("X-Custom: safe-value")));
        NET_TEST_CHECK(w.set_status(200u, TextView::literal("OK")));
        NET_TEST_CHECK(w.set_content_type(TextView::literal("text/plain")));

        // External body exceeding max_response_bytes (8) must fail, call release_fn, and set overflowed.
        bool ext_released = false;
        const auto rel_fn = [](void* ctx) noexcept { *static_cast<bool*>(ctx) = true; };
        const char big[12] = "0123456789A";
        NET_TEST_CHECK(!w.set_external_body(
            cxx::Span<const std::byte>(reinterpret_cast<const std::byte*>(big), 11u),
            rel_fn, &ext_released));
        NET_TEST_CHECK(ext_released);
        NET_TEST_CHECK(w.overflowed());
    }

    // 2. Unit tests for strict Host authority validation (#12b).
    {
        HttpRequestView req{};
        auto parse_str = [&](const char* s) noexcept {
            return parse_http1_request(
                cxx::Span<const std::byte>(reinterpret_cast<const std::byte*>(s), std::strlen(s)),
                512u, true, req);
        };
        NET_TEST_CHECK(parse_str("GET / HTTP/1.1\r\nHost: \r\n\r\n") == HttpParseStatus::bad_request);
        NET_TEST_CHECK(parse_str("GET / HTTP/1.1\r\nHost: user@evil.com\r\n\r\n") == HttpParseStatus::bad_request);
        NET_TEST_CHECK(parse_str("GET / HTTP/1.1\r\nHost: evil.com/path\r\n\r\n") == HttpParseStatus::bad_request);
        NET_TEST_CHECK(parse_str("GET / HTTP/1.1\r\nHost: evil.com:99999\r\n\r\n") == HttpParseStatus::bad_request);
        NET_TEST_CHECK(parse_str("GET / HTTP/1.1\r\nHost: evil.com:abc\r\n\r\n") == HttpParseStatus::bad_request);
        NET_TEST_CHECK(parse_str("GET / HTTP/1.1\r\nHost: evil.com:\r\n\r\n") == HttpParseStatus::bad_request);
        NET_TEST_CHECK(parse_str("GET / HTTP/1.1\r\nHost: bad host\r\n\r\n") == HttpParseStatus::bad_request);
        NET_TEST_CHECK(parse_str("GET / HTTP/1.1\r\nHost: [::1\r\n\r\n") == HttpParseStatus::bad_request);
        NET_TEST_CHECK(parse_str("GET / HTTP/1.1\r\nHost: [::1]:8080\r\n\r\n") == HttpParseStatus::ok);
        NET_TEST_CHECK(parse_str("GET / HTTP/1.1\r\nHost: 127.0.0.1:8080\r\n\r\n") == HttpParseStatus::ok);
    }

    NetLoop loop;
    NET_TEST_CHECK(loop.init().has_value());
    auto listener = TcpListener::bind(loop, Endpoint::loopback_v4(0u));
    NET_TEST_CHECK(listener.has_value());
    cxx::EngineRef eng_ref = eng.ref();

    // 3. Borrowed request-view handler with 1-slot slab pool (#5: zero UAF / freelist overwrite).
    {
        FixedSlabPool<512u, 1u> single_hdr_pool;
        HttpServerConfig hcfg{};
        hcfg.max_header_bytes = 512u;
        hcfg.max_response_bytes = 256u;
        hcfg.max_concurrent_conns = 1u;
        hcfg.header_timeout_ms = 500u;
        hcfg.write_timeout_ms = 500u;
        HttpEndpointServer server(hcfg, &borrowed_view_handler, nullptr);

        TcpStream srv, cli;
        setup_tcp_pair(loop, *listener, srv, cli);
        std::byte resp_buf[256]{};

        TaskRunner<cxx::Status> srv_task;
        srv_task.start(server.serve_connection(
            std::allocator_arg, g_frame_pool, std::move(srv), loop, gate.ref(),
            single_hdr_pool, eng_ref, cxx::Span<std::byte>(resp_buf, sizeof(resp_buf)), 0u));

        const char req_str[] =
            "GET /echo-reason?borrowed-external-body-payload HTTP/1.1\r\n"
            "Host: localhost\r\nConnection: close\r\n\r\n";
        auto wr = drive_task(loop, cli.async_write_all(
            cxx::Span<const std::byte>(reinterpret_cast<const std::byte*>(req_str), sizeof(req_str) - 1u)));
        NET_TEST_CHECK(wr.has_value());

        char out[1024]{};
        std::size_t off = 0u;
        while (off < sizeof(out) - 1u) {
            auto rr = drive_task(loop, tcp_read_some(
                cli, reinterpret_cast<std::byte*>(out + off), sizeof(out) - 1u - off, {}));
            if (!rr.has_value() || *rr == 0u) {
                break;
            }
            off += *rr;
        }
        while (!srv_task.is_done()) {
            NET_TEST_CHECK(loop.poll_once(5).has_value());
        }
        NET_TEST_CHECK(srv_task.take_result().has_value());
        NET_TEST_CHECK(cli.close().has_value());
        out[off] = '\0';
        NET_TEST_CHECK(std::strstr(out, "HTTP/1.1 200 /echo-reason\r\n") != nullptr);
        NET_TEST_CHECK(std::strstr(out, "\r\n\r\nborrowed-external-body-payload") != nullptr);
        NET_TEST_CHECK(single_hdr_pool.in_use() == 0u);
        NET_TEST_CHECK(server.active_connections() == 0u);
    }

    // 4. max_response_bytes overflow (inline & external) -> 500 Internal Server Error (#10).
    {
        auto overflow_handler = [](const HttpRequestView& /*req*/, HttpResponseWriter& res, void* /*ctx*/) noexcept {
            (void)res.append_body(TextView::literal("0123456789ABCDEFGHIJKLMNOPQRSTUVWXYZ"));
        };
        HttpServerConfig hcfg{};
        hcfg.max_header_bytes = 256u;
        hcfg.max_response_bytes = 16u; // smaller than inline_response_buf (256B)!
        hcfg.max_concurrent_conns = 1u;
        hcfg.header_timeout_ms = 500u;
        hcfg.write_timeout_ms = 500u;
        HttpEndpointServer server(hcfg, overflow_handler, nullptr);

        TcpStream srv, cli;
        setup_tcp_pair(loop, *listener, srv, cli);
        std::byte resp_buf[256]{};

        TaskRunner<cxx::Status> srv_task;
        srv_task.start(server.serve_connection(
            std::allocator_arg, g_frame_pool, std::move(srv), loop, gate.ref(),
            g_slab_pool, eng_ref, cxx::Span<std::byte>(resp_buf, sizeof(resp_buf)), 0u));

        const char req_str[] = "GET / HTTP/1.1\r\nHost: localhost\r\nConnection: close\r\n\r\n";
        NET_TEST_CHECK(drive_task(loop, cli.async_write_all(
            cxx::Span<const std::byte>(reinterpret_cast<const std::byte*>(req_str), sizeof(req_str) - 1u))).has_value());

        char out[512]{};
        std::size_t off = 0u;
        while (off < sizeof(out) - 1u) {
            auto rr = drive_task(loop, tcp_read_some(
                cli, reinterpret_cast<std::byte*>(out + off), sizeof(out) - 1u - off, {}));
            if (!rr.has_value() || *rr == 0u) {
                break;
            }
            off += *rr;
        }
        while (!srv_task.is_done()) {
            NET_TEST_CHECK(loop.poll_once(5).has_value());
        }
        NET_TEST_CHECK(srv_task.take_result().has_value());
        NET_TEST_CHECK(cli.close().has_value());
        out[off] = '\0';
        NET_TEST_CHECK(std::strstr(out, "500 Internal Server Error") != nullptr);

        // 5. conn_slot validation & max_concurrent_conns enforcement (#10).
        TcpStream srv1, cli1, srv2, cli2;
        setup_tcp_pair(loop, *listener, srv1, cli1);
        // Invalid conn_slot (1 >= max_concurrent_conns 1) -> Error::invalid_arg.
        auto bad_slot = drive_task(loop, server.serve_connection(
            std::allocator_arg, g_frame_pool, std::move(srv1), loop, gate.ref(),
            g_slab_pool, eng_ref, cxx::Span<std::byte>(resp_buf, sizeof(resp_buf)), 1u));
        NET_TEST_CHECK(!bad_slot.has_value() && bad_slot.error() == cxx::Error::invalid_arg);
        NET_TEST_CHECK(cli1.close().has_value());

        // Active conn limit (max_concurrent_conns = 1): 2nd concurrent serve_connection -> Error::busy.
        setup_tcp_pair(loop, *listener, srv1, cli1);
        setup_tcp_pair(loop, *listener, srv2, cli2);
        cxx::coro::CancelSource stop1;
        TaskRunner<cxx::Status> t1;
        t1.start(server.serve_connection(
            std::allocator_arg, g_frame_pool, std::move(srv1), loop, gate.ref(),
            g_slab_pool, eng_ref, cxx::Span<std::byte>(resp_buf, sizeof(resp_buf)), 0u, stop1.token()));
        NET_TEST_CHECK(server.active_connections() == 1u);

        auto t2_res = drive_task(loop, server.serve_connection(
            std::allocator_arg, g_frame_pool, std::move(srv2), loop, gate.ref(),
            g_slab_pool, eng_ref, cxx::Span<std::byte>(resp_buf, sizeof(resp_buf)), 0u));
        NET_TEST_CHECK(!t2_res.has_value() && t2_res.error() == cxx::Error::busy);

        (void)stop1.request_cancel(cxx::Error::cancelled);
        while (!t1.is_done()) {
            NET_TEST_CHECK(loop.poll_once(5).has_value());
        }
        (void)t1.take_result();
        NET_TEST_CHECK(server.active_connections() == 0u);
        NET_TEST_CHECK(cli1.close().has_value());
        NET_TEST_CHECK(cli2.close().has_value());
    }

    // 6. Slowloris single monotonic deadline across first read + ByteGate wait + header read (#9).
    {
        HttpServerConfig hcfg{};
        hcfg.max_header_bytes = 256u;
        hcfg.max_response_bytes = 256u;
        hcfg.max_concurrent_conns = 2u;
        hcfg.header_timeout_ms = 120u;
        hcfg.write_timeout_ms = 500u;
        HttpEndpointServer server(hcfg, &borrowed_view_handler, nullptr);

        // Subtest A: delay 70ms before sending 1st partial chunk, then stall -> total time bounded by ~120ms.
        TcpStream srv, cli;
        setup_tcp_pair(loop, *listener, srv, cli);
        std::byte resp_buf[256]{};

        const uint64_t t0_ns = cxx::monotonic_now_ns();
        TaskRunner<cxx::Status> srv_task;
        srv_task.start(server.serve_connection(
            std::allocator_arg, g_frame_pool, std::move(srv), loop, gate.ref(),
            g_slab_pool, eng_ref, cxx::Span<std::byte>(resp_buf, sizeof(resp_buf)), 0u));

        // Poll ~70ms before sending first byte.
        while ((cxx::monotonic_now_ns() - t0_ns) < 70000000ULL && !srv_task.is_done()) {
            NET_TEST_CHECK(loop.poll_once(10).has_value());
        }
        const char partial[] = "GET /p HTTP/1.1\r\nHo";
        (void)drive_task(loop, cli.async_write_all(
            cxx::Span<const std::byte>(reinterpret_cast<const std::byte*>(partial), sizeof(partial) - 1u)));

        while (!srv_task.is_done()) {
            NET_TEST_CHECK(loop.poll_once(10).has_value());
        }
        const uint64_t elapsed_ms = (cxx::monotonic_now_ns() - t0_ns) / 1000000ULL;
        NET_TEST_CHECK(srv_task.take_result().has_value());
        NET_TEST_CHECK(cli.close().has_value());
        // If read_headers_into_buf had gotten a fresh 120ms, elapsed would be >= 190ms (70+120).
        // With single deadline, it fires around ~120ms. Allow generous CI jitter margin (< 185ms).
        NET_TEST_CHECK(elapsed_ms >= 90u && elapsed_ms < 185u);

        // Subtest B: ByteGate held full -> ByteGate acquire respects single header_timeout_ms deadline!
        setup_tcp_pair(loop, *listener, srv, cli);
        auto hold = gate.try_acquire(cxx::LaneClass::fast, 65536, 0u, {});
        NET_TEST_CHECK(hold.has_value());

        const uint64_t t1_ns = cxx::monotonic_now_ns();
        TaskRunner<cxx::Status> srv_task2;
        srv_task2.start(server.serve_connection(
            std::allocator_arg, g_frame_pool, std::move(srv), loop, gate.ref(),
            g_slab_pool, eng_ref, cxx::Span<std::byte>(resp_buf, sizeof(resp_buf)), 0u));

        const char req_str[] = "GET /p HTTP/1.1\r\nHost: localhost\r\nConnection: close\r\n\r\n";
        (void)drive_task(loop, cli.async_write_all(
            cxx::Span<const std::byte>(reinterpret_cast<const std::byte*>(req_str), sizeof(req_str) - 1u)));

        while (!srv_task2.is_done()) {
            NET_TEST_CHECK(loop.poll_once(10).has_value());
        }
        const uint64_t gate_elapsed_ms = (cxx::monotonic_now_ns() - t1_ns) / 1000000ULL;
        NET_TEST_CHECK(srv_task2.take_result().has_value());
        NET_TEST_CHECK(cli.close().has_value());
        (void)hold->reset();
        NET_TEST_CHECK(gate_elapsed_ms < 300u);
        NET_TEST_CHECK(g_slab_pool.in_use() == 0u);
        NET_TEST_CHECK(gate.stats()->used_bytes == 0);
    }

    (void)listener->close();
    NET_TEST_CHECK(loop.shutdown().has_value());
}

void test_graceful_drain(cxx::Engine& eng, cxx::ByteGate& gate) noexcept {
    // 1. DrainCoordinator state transitions & zero-inflight fast path
    {
        DrainCoordinator d0;
        NET_TEST_CHECK(d0.state() == DrainState::running);
        NET_TEST_CHECK(!d0.is_draining() && !d0.is_drained() && d0.inflight() == 0u);
        NET_TEST_CHECK(d0.begin_drain(250u));
        NET_TEST_CHECK(!d0.begin_drain(250u)); // idempotent
        NET_TEST_CHECK(d0.state() == DrainState::drained);
        NET_TEST_CHECK(d0.is_draining() && d0.is_drained());
        NET_TEST_CHECK(!d0.try_enter());
        NET_TEST_CHECK(d0.idle_cancel_token().is_cancelled());
    }
    {
        DrainCoordinator d1;
        auto g1 = d1.enter_guard();
        auto g2 = d1.enter_guard();
        NET_TEST_CHECK(g1.engaged() && g2.engaged() && d1.inflight() == 2u);
        NET_TEST_CHECK(d1.begin_drain(1000u));
        NET_TEST_CHECK(d1.state() == DrainState::draining && !d1.is_drained());
        NET_TEST_CHECK(!d1.try_enter());
        g1.release();
        NET_TEST_CHECK(d1.inflight() == 1u && !d1.is_drained());
        g2.release();
        NET_TEST_CHECK(d1.inflight() == 0u && d1.is_drained());
        NET_TEST_CHECK(d1.state() == DrainState::drained);
    }

    // 2. MetricsHealthRouter /readyz and drain-aware /healthz
    {
        DrainCoordinator drain;
        MetricsHealthRouter router{};
        router.drain = &drain;
        router.fail_healthz_on_drain = true;

        std::byte rbuf[256]{};
        auto call_path = [&](const char* path) noexcept -> uint16_t {
            HttpRequestView req{};
            req.method = HttpMethod::get;
            req.path = TextView::from_cstr(path);
            HttpResponseWriter w(cxx::Span<std::byte>(rbuf, sizeof(rbuf)));
            MetricsHealthRouter::handle(req, w, &router);
            return w.status_code();
        };

        NET_TEST_CHECK(call_path("/readyz") == 200u);
        NET_TEST_CHECK(call_path("/healthz") == 200u);
        (void)drain.begin_drain(0u);
        NET_TEST_CHECK(call_path("/readyz") == 503u);
        NET_TEST_CHECK(call_path("/healthz") == 503u);
        router.fail_healthz_on_drain = false;
        NET_TEST_CHECK(call_path("/readyz") == 503u);
        NET_TEST_CHECK(call_path("/healthz") == 200u);
    }

    // 3. Live HttpEndpointServer: idle keep-alive wakes immediately, in-flight finishes with
    //    Connection: close, post-drain connection rejected with Error::engine_closing, and
    //    NetLoop::drain_until_idle() returns timeout when busy and ok once drained.
    {
        NetLoop loop;
        NET_TEST_CHECK(loop.init().has_value());
        auto l = TcpListener::bind(loop, Endpoint::loopback_v4(0u));
        NET_TEST_CHECK(l.has_value());

        DrainCoordinator drain;
        struct DrainCtx {
            DrainCoordinator* drain = nullptr;
            std::atomic<int> calls{0};
        } dctx{&drain, 0};

        auto handler = +[](const HttpRequestView& req, HttpResponseWriter& res, void* raw) noexcept {
            auto* c = static_cast<DrainCtx*>(raw);
            c->calls.fetch_add(1, std::memory_order_relaxed);
            if (req.path.equals(TextView::literal("/trigger-drain"))) {
                (void)c->drain->begin_drain(500u);
            }
            res.set_status(200u);
            (void)res.append_body(TextView::literal("ok\n"));
        };

        HttpServerConfig hcfg{};
        hcfg.max_header_bytes = 2048u;
        hcfg.max_response_bytes = 2048u;
        hcfg.max_concurrent_conns = 4u;
        hcfg.max_requests_per_conn = 8u;
        hcfg.header_timeout_ms = 2000u;
        hcfg.write_timeout_ms = 2000u;
        hcfg.keepalive_idle_ms = 10000u; // 10s idle; drain must wake it immediately!
        hcfg.enable_keep_alive = true;

        HttpEndpointServer server(hcfg, handler, &dctx, &drain);
        cxx::EngineRef eng_ref = eng.ref();

        TcpStream srv1, cli1;
        setup_tcp_pair(loop, *l, srv1, cli1);
        TcpStream srv2, cli2;
        setup_tcp_pair(loop, *l, srv2, cli2);

        std::byte resp1[2048]{};
        std::byte resp2[2048]{};
        TaskRunner<cxx::Status> conn1;
        TaskRunner<cxx::Status> conn2;
        conn1.start(server.serve_connection(
            std::allocator_arg, g_frame_pool, std::move(srv1), loop, gate.ref(),
            g_slab_pool, eng_ref, cxx::Span<std::byte>(resp1, sizeof(resp1)), 0u));
        conn2.start(server.serve_connection(
            std::allocator_arg, g_frame_pool, std::move(srv2), loop, gate.ref(),
            g_slab_pool, eng_ref, cxx::Span<std::byte>(resp2, sizeof(resp2)), 1u));

        auto read_once = [](TcpStream& s, char* dst, std::size_t cap) noexcept
            -> cxx::coro::ExpectedTask<std::size_t> {
            co_return co_await s.async_read(
                cxx::Span<std::byte>(reinterpret_cast<std::byte*>(dst), cap));
        };

        // Send req 1 on cli1 (keep-alive) -> receives Connection: keep-alive, then sits idle.
        const TextView req_ka = TextView::literal("GET /ping HTTP/1.1\r\nHost: localhost\r\n\r\n");
        NET_TEST_CHECK(drive_task(loop, cli1.async_write_all(req_ka.as_bytes())).has_value());
        char got1[512]{};
        std::size_t n1 = 0u;
        while (n1 < sizeof(got1) && std::strstr(got1, "\r\n\r\nok\n") == nullptr) {
            auto r = drive_task(loop, read_once(cli1, got1 + n1, sizeof(got1) - 1u - n1));
            NET_TEST_CHECK(r.has_value() && *r > 0u);
            n1 += *r;
        }
        NET_TEST_CHECK(std::strstr(got1, "Connection: keep-alive") != nullptr);
        NET_TEST_CHECK(!conn1.is_done());

        // NetLoop::drain_until_idle with short 20ms timeout must return Error::timeout while active.
        const cxx::Status busy_st = loop.drain_until_idle(20u, &drain, 5);
        NET_TEST_CHECK(!busy_st && busy_st.error() == cxx::Error::timeout);

        // Send /trigger-drain on cli2 -> handler calls drain.begin_drain():
        //   - conn2 finishes cleanly with Connection: close
        //   - idle conn1 wakes immediately (NOT after 10s!) and closes
        const uint64_t t_drain0 = cxx::monotonic_now_ns();
        const TextView req_tr = TextView::literal("GET /trigger-drain HTTP/1.1\r\nHost: localhost\r\n\r\n");
        NET_TEST_CHECK(drive_task(loop, cli2.async_write_all(req_tr.as_bytes())).has_value());
        char got2[512]{};
        std::size_t n2 = 0u;
        while (n2 < sizeof(got2)) {
            auto r = drive_task(loop, read_once(cli2, got2 + n2, sizeof(got2) - 1u - n2));
            NET_TEST_CHECK(r.has_value());
            if (*r == 0u) break;
            n2 += *r;
        }
        NET_TEST_CHECK(std::strstr(got2, "200 OK") != nullptr);
        NET_TEST_CHECK(std::strstr(got2, "Connection: close") != nullptr);

        while (!conn1.is_done() || !conn2.is_done()) {
            NET_TEST_CHECK(loop.poll_once(10).has_value());
        }
        const uint64_t elapsed_ms = (cxx::monotonic_now_ns() - t_drain0) / 1000000ULL;
        NET_TEST_CHECK(elapsed_ms < 2000u); // Well under 10s keepalive_idle_ms!
        NET_TEST_CHECK(conn1.take_result().has_value());
        NET_TEST_CHECK(conn2.take_result().has_value());
        NET_TEST_CHECK(drain.is_drained() && server.is_drained() && server.active_connections() == 0u);

        // New connection after drain must reject immediately with Error::engine_closing.
        TcpStream srv3, cli3;
        setup_tcp_pair(loop, *l, srv3, cli3);
        const cxx::Status rej = drive_task(loop, server.serve_connection(
            std::allocator_arg, g_frame_pool, std::move(srv3), loop, gate.ref(),
            g_slab_pool, eng_ref, cxx::Span<std::byte>(resp1, sizeof(resp1)), 0u));
        NET_TEST_CHECK(!rej && rej.error() == cxx::Error::engine_closing);

        NET_TEST_CHECK(cli1.close().has_value());
        NET_TEST_CHECK(cli2.close().has_value());
        NET_TEST_CHECK(cli3.close().has_value());
        NET_TEST_CHECK(l->close().has_value());
        NET_TEST_CHECK(loop.drain_until_idle(500u, &drain).has_value());

        // Regression (2-B1): arm an async read then close the descriptor outside poll_once().
        // active_fds()/active_ops() drop to 0 while the cancellation completion sits in local_ready;
        // drain_until_idle() MUST pump and deliver the completion before returning Status::ok().
        {
            auto l2 = TcpListener::bind(loop, Endpoint::loopback_v4(0u));
            NET_TEST_CHECK(l2.has_value());
            TcpStream s_srv, s_cli;
            setup_tcp_pair(loop, *l2, s_srv, s_cli);
            NET_TEST_CHECK(l2->close().has_value());
            char rbuf[16]{};
            TaskRunner<cxx::Expected<std::size_t, cxx::Error>> r_pend;
            r_pend.start(read_once(s_srv, rbuf, sizeof(rbuf)));
            NET_TEST_CHECK(loop.poll_once(0).has_value());
            NET_TEST_CHECK(!r_pend.is_done());
            // Close both ends outside poll_once -> cancellation completion enters local_ready queue.
            NET_TEST_CHECK(s_srv.close().has_value());
            NET_TEST_CHECK(s_cli.close().has_value());
            NET_TEST_CHECK(loop.drain_until_idle(500u).has_value());
            NET_TEST_CHECK(r_pend.is_done());
            auto r_res = r_pend.take_result();
            NET_TEST_CHECK(!r_res.has_value());
        }

        // Regression (BLOCK-2): with active_fds == 0 and active_ops == 0, a coroutine suspended
        // on loop.cq_dispatcher() (active C slc_cq_t binding, then queued C CQ event after seal)
        // MUST keep drain_until_idle() non-idle until drained, and allow clean loop.shutdown().
        {
            auto grp_r = cxx::TaskGroup::create(eng, cxx::LaneClass::fast, 0u);
            NET_TEST_CHECK(grp_r.has_value());
            auto wait_grp = [](cxx::TaskGroup& g, NetLoop& lp) noexcept
                -> cxx::coro::ExpectedTask<void> {
                co_return co_await cxx::coro::wait_drained(g, lp.cq_dispatcher());
            };
            TaskRunner<cxx::Status> g_task;
            g_task.start(wait_grp(*grp_r, loop));
            NET_TEST_CHECK(!g_task.is_done());

            // Unsealed group holds active CQ binding + CoroCqUsageGuard -> must timeout, not ok!
            const cxx::Status cq_busy = loop.drain_until_idle(15u);
            NET_TEST_CHECK(!cq_busy && cq_busy.error() == cxx::Error::timeout);
            NET_TEST_CHECK(!g_task.is_done());

            // Seal group -> posts SLC_CQ_EVENT_GROUP_DRAINED into C slc_cq_t (0 active fds/ops).
            // drain_until_idle() MUST pump poll_once() and resume g_task before returning ok.
            NET_TEST_CHECK(grp_r->seal().has_value());
            NET_TEST_CHECK(loop.drain_until_idle(500u).has_value());
            NET_TEST_CHECK(g_task.is_done());
            NET_TEST_CHECK(g_task.take_result().has_value());
        }

        NET_TEST_CHECK(loop.shutdown().has_value());
    }
}

void test_http_bounded_post_and_anti_smuggling(cxx::Engine& eng, cxx::ByteGate& gate) noexcept {
    // 1. Unit tests: parse_http1_request bounded POST, fail-closed default, and anti-smuggling rules.
    {
        auto parse_mb = [](const char* s, std::size_t max_body, HttpRequestView& req) noexcept {
            return parse_http1_request(
                cxx::Span<const std::byte>(reinterpret_cast<const std::byte*>(s), std::strlen(s)),
                512u, true, req, max_body);
        };
        auto parse_default = [](const char* s, HttpRequestView& req) noexcept {
            return parse_http1_request(
                cxx::Span<const std::byte>(reinterpret_cast<const std::byte*>(s), std::strlen(s)),
                512u, true, req);
        };

        HttpRequestView req{};
        // Default 4-arg overload (max_body_bytes = 0): fail-closed on Content-Length > 0.
        NET_TEST_CHECK(parse_default(
            "POST /ingest HTTP/1.1\r\nHost: localhost\r\nContent-Length: 5\r\n\r\n", req) ==
            HttpParseStatus::bad_request);
        // Zero-length POST is allowed even with max_body_bytes = 0.
        NET_TEST_CHECK(parse_default(
            "POST /ingest HTTP/1.1\r\nHost: localhost\r\nContent-Length: 0\r\n\r\n", req) ==
            HttpParseStatus::ok);
        NET_TEST_CHECK(req.method == HttpMethod::post && req.has_content_length &&
                       req.content_length == 0u);

        // Exact boundary cl == max_body_bytes (64) -> ok; cl == 65 -> 413 payload_too_large.
        NET_TEST_CHECK(parse_mb(
            "POST /ingest HTTP/1.1\r\nHost: localhost\r\nContent-Length: 64\r\n\r\n", 64u, req) ==
            HttpParseStatus::ok);
        NET_TEST_CHECK(req.method == HttpMethod::post && req.has_content_length &&
                       req.content_length == 64u);
        NET_TEST_CHECK(parse_mb(
            "POST /ingest HTTP/1.1\r\nHost: localhost\r\nContent-Length: 65\r\n\r\n", 64u, req) ==
            HttpParseStatus::payload_too_large);

        // Hard reject duplicate Content-Length (including 0+0, equal, and unequal).
        NET_TEST_CHECK(parse_mb(
            "POST /ingest HTTP/1.1\r\nHost: localhost\r\nContent-Length: 0\r\nContent-Length: 0\r\n\r\n",
            64u, req) == HttpParseStatus::bad_request);
        NET_TEST_CHECK(parse_mb(
            "POST /ingest HTTP/1.1\r\nHost: localhost\r\nContent-Length: 5\r\nContent-Length: 5\r\n\r\n",
            64u, req) == HttpParseStatus::bad_request);
        NET_TEST_CHECK(parse_mb(
            "POST /ingest HTTP/1.1\r\nHost: localhost\r\nContent-Length: 5\r\nContent-Length: 8\r\n\r\n",
            64u, req) == HttpParseStatus::bad_request);

        // Hard reject Transfer-Encoding (chunked, identity, mixed case, and CL+TE where 400 beats 413).
        NET_TEST_CHECK(parse_mb(
            "POST /ingest HTTP/1.1\r\nHost: localhost\r\nTransfer-Encoding: chunked\r\n\r\n",
            64u, req) == HttpParseStatus::bad_request);
        NET_TEST_CHECK(parse_mb(
            "POST /ingest HTTP/1.1\r\nHost: localhost\r\ntransfer-encoding: identity\r\n\r\n",
            64u, req) == HttpParseStatus::bad_request);
        NET_TEST_CHECK(parse_mb(
            "POST /ingest HTTP/1.1\r\nHost: localhost\r\nContent-Length: 999\r\nTransfer-Encoding: chunked\r\n\r\n",
            64u, req) == HttpParseStatus::bad_request);

        // Hard reject Expect (including Expect: 100-continue).
        NET_TEST_CHECK(parse_mb(
            "POST /ingest HTTP/1.1\r\nHost: localhost\r\nExpect: 100-continue\r\nContent-Length: 5\r\n\r\n",
            64u, req) == HttpParseStatus::bad_request);
        NET_TEST_CHECK(parse_mb(
            "POST /ingest HTTP/1.1\r\nHost: localhost\r\nexpect: 100-continue\r\nContent-Length: 999\r\n\r\n",
            64u, req) == HttpParseStatus::bad_request);

        // Strict decimal Content-Length validation.
        NET_TEST_CHECK(parse_mb(
            "POST /ingest HTTP/1.1\r\nHost: localhost\r\nContent-Length: +5\r\n\r\n",
            64u, req) == HttpParseStatus::bad_request);
        NET_TEST_CHECK(parse_mb(
            "POST /ingest HTTP/1.1\r\nHost: localhost\r\nContent-Length: -1\r\n\r\n",
            64u, req) == HttpParseStatus::bad_request);
        NET_TEST_CHECK(parse_mb(
            "POST /ingest HTTP/1.1\r\nHost: localhost\r\nContent-Length: 5, 5\r\n\r\n",
            64u, req) == HttpParseStatus::bad_request);
        NET_TEST_CHECK(parse_mb(
            "POST /ingest HTTP/1.1\r\nHost: localhost\r\nContent-Length: 1 2\r\n\r\n",
            64u, req) == HttpParseStatus::bad_request);
        NET_TEST_CHECK(parse_mb(
            "POST /ingest HTTP/1.1\r\nHost: localhost\r\nContent-Length: \r\n\r\n",
            64u, req) == HttpParseStatus::bad_request);
        NET_TEST_CHECK(parse_mb(
            "POST /ingest HTTP/1.1\r\nHost: localhost\r\nContent-Length: 99999999999999999999999999\r\n\r\n",
            64u, req) == HttpParseStatus::bad_request);

        // GET and HEAD with Content-Length > 0 rejected even when max_body_bytes > 0.
        NET_TEST_CHECK(parse_mb(
            "GET /ingest HTTP/1.1\r\nHost: localhost\r\nContent-Length: 5\r\n\r\n",
            64u, req) == HttpParseStatus::bad_request);
        NET_TEST_CHECK(parse_mb(
            "HEAD /ingest HTTP/1.1\r\nHost: localhost\r\nContent-Length: 1\r\n\r\n",
            64u, req) == HttpParseStatus::bad_request);

        // MetricsHealthRouter still rejects HttpMethod::post with 405 Method Not Allowed.
        MetricsHealthRouter router{};
        std::byte rbuf[256]{};
        HttpRequestView post_req{};
        post_req.method = HttpMethod::post;
        post_req.path = TextView::literal("/metrics");
        HttpResponseWriter w(cxx::Span<std::byte>(rbuf, sizeof(rbuf)));
        MetricsHealthRouter::handle(post_req, w, &router);
        NET_TEST_CHECK(w.status_code() == 405u);
    }

    // 2. Live BasicHttpEndpointServer tests.
    NetLoop loop;
    NET_TEST_CHECK(loop.init().has_value());
    auto listener = TcpListener::bind(loop, Endpoint::loopback_v4(0u));
    NET_TEST_CHECK(listener.has_value());
    cxx::EngineRef eng_ref = eng.ref();

    struct EchoCtx {
        std::atomic<int> calls{0};
    } ectx{};

    auto echo_handler = +[](const HttpRequestView& req, HttpResponseWriter& res, void* raw) noexcept {
        auto* c = static_cast<EchoCtx*>(raw);
        c->calls.fetch_add(1, std::memory_order_relaxed);
        res.set_status(200u);
        res.set_content_type(TextView::literal("text/plain"));
        if (req.method == HttpMethod::post) {
            (void)res.set_external_body(req.body);
        } else {
            (void)res.append_body(TextView::literal("pong"));
        }
    };

    auto read_all_response = [&](TcpStream& cli, char* out, std::size_t out_cap) noexcept -> std::size_t {
        std::size_t off = 0u;
        while (off < out_cap - 1u) {
            auto rr = drive_task(loop, tcp_read_some(
                cli, reinterpret_cast<std::byte*>(out + off), out_cap - 1u - off, {}));
            if (!rr.has_value() || *rr == 0u) {
                break;
            }
            off += *rr;
        }
        out[off] = '\0';
        return off;
    };

    // 2a. Default fail-closed (max_body_bytes = 0) rejects POST with Content-Length > 0 as 400.
    {
        HttpServerConfig hcfg{};
        NET_TEST_CHECK(hcfg.max_body_bytes == 0u);
        hcfg.max_header_bytes = 512u;
        hcfg.max_response_bytes = 512u;
        hcfg.header_timeout_ms = 500u;
        hcfg.write_timeout_ms = 500u;
        HttpEndpointServer server(hcfg, echo_handler, &ectx);

        TcpStream srv, cli;
        setup_tcp_pair(loop, *listener, srv, cli);
        std::byte resp_buf[512]{};
        ectx.calls.store(0, std::memory_order_relaxed);

        TaskRunner<cxx::Status> srv_task;
        srv_task.start(server.serve_connection(
            std::allocator_arg, g_frame_pool, std::move(srv), loop, gate.ref(),
            g_slab_pool, eng_ref, cxx::Span<std::byte>(resp_buf, sizeof(resp_buf)), 0u));

        const char req_str[] =
            "POST /echo HTTP/1.1\r\nHost: localhost\r\nContent-Length: 5\r\n"
            "Connection: close\r\n\r\nhello";
        NET_TEST_CHECK(drive_task(loop, cli.async_write_all(
            cxx::Span<const std::byte>(reinterpret_cast<const std::byte*>(req_str), sizeof(req_str) - 1u))).has_value());

        char out[512]{};
        (void)read_all_response(cli, out, sizeof(out));
        while (!srv_task.is_done()) {
            NET_TEST_CHECK(loop.poll_once(5).has_value());
        }
        NET_TEST_CHECK(srv_task.take_result().has_value());
        NET_TEST_CHECK(cli.close().has_value());
        NET_TEST_CHECK(std::strstr(out, "400 Bad Request") != nullptr);
        NET_TEST_CHECK(std::strstr(out, "Connection: close") != nullptr);
        NET_TEST_CHECK(ectx.calls.load(std::memory_order_relaxed) == 0);
    }

    // 2b. Bounded POST server (max_body_bytes = 64, body_timeout_ms = 500).
    {
        HttpServerConfig hcfg{};
        hcfg.max_header_bytes = 512u;
        hcfg.max_response_bytes = 512u;
        hcfg.max_concurrent_conns = 2u;
        hcfg.max_requests_per_conn = 8u;
        hcfg.header_timeout_ms = 500u;
        hcfg.write_timeout_ms = 500u;
        hcfg.keepalive_idle_ms = 500u;
        hcfg.enable_keep_alive = true;
        hcfg.max_body_bytes = 64u;
        hcfg.body_timeout_ms = 500u;
        HttpEndpointServer server(hcfg, echo_handler, &ectx);

        std::byte resp_buf[512]{};
        std::byte body_slot[64]{};

        // Missing or undersized body_slot -> Error::invalid_arg immediately.
        {
            TcpStream srv, cli;
            setup_tcp_pair(loop, *listener, srv, cli);
            auto r_empty = drive_task(loop, server.serve_connection(
                std::allocator_arg, g_frame_pool, std::move(srv), loop, gate.ref(),
                g_slab_pool, eng_ref, cxx::Span<std::byte>(resp_buf, sizeof(resp_buf)), 0u));
            NET_TEST_CHECK(!r_empty.has_value() && r_empty.error() == cxx::Error::invalid_arg);
            NET_TEST_CHECK(cli.close().has_value());

            setup_tcp_pair(loop, *listener, srv, cli);
            std::byte small_slot[32]{};
            auto r_small = drive_task(loop, server.serve_connection(
                std::allocator_arg, g_frame_pool, std::move(srv), loop, gate.ref(),
                g_slab_pool, eng_ref, cxx::Span<std::byte>(resp_buf, sizeof(resp_buf)),
                0u, cxx::coro::CancelToken{}, cxx::Span<std::byte>(small_slot, sizeof(small_slot))));
            NET_TEST_CHECK(!r_small.has_value() && r_small.error() == cxx::Error::invalid_arg);
            NET_TEST_CHECK(cli.close().has_value());
            NET_TEST_CHECK(server.active_connections() == 0u);
        }

        // Coalesced exact-boundary 64-byte POST body.
        {
            TcpStream srv, cli;
            setup_tcp_pair(loop, *listener, srv, cli);
            ectx.calls.store(0, std::memory_order_relaxed);
            TaskRunner<cxx::Status> srv_task;
            srv_task.start(server.serve_connection(
                std::allocator_arg, g_frame_pool, std::move(srv), loop, gate.ref(),
                g_slab_pool, eng_ref, cxx::Span<std::byte>(resp_buf, sizeof(resp_buf)),
                0u, cxx::coro::CancelToken{}, cxx::Span<std::byte>(body_slot, sizeof(body_slot))));

            char payload64[65]{};
            for (std::size_t i = 0u; i < 64u; ++i) {
                payload64[i] = static_cast<char>('A' + (i % 26u));
            }
            payload64[64] = '\0';
            char req_buf[256]{};
            const int n = std::snprintf(
                req_buf, sizeof(req_buf),
                "POST /echo HTTP/1.1\r\nHost: localhost\r\nContent-Length: 64\r\n"
                "Connection: close\r\n\r\n%s", payload64);
            NET_TEST_CHECK(n > 0);
            NET_TEST_CHECK(drive_task(loop, cli.async_write_all(
                cxx::Span<const std::byte>(reinterpret_cast<const std::byte*>(req_buf),
                                           static_cast<std::size_t>(n)))).has_value());

            char out[1024]{};
            (void)read_all_response(cli, out, sizeof(out));
            while (!srv_task.is_done()) {
                NET_TEST_CHECK(loop.poll_once(5).has_value());
            }
            NET_TEST_CHECK(srv_task.take_result().has_value());
            NET_TEST_CHECK(cli.close().has_value());
            NET_TEST_CHECK(std::strstr(out, "200 OK") != nullptr);
            NET_TEST_CHECK(std::strstr(out, payload64) != nullptr);
            NET_TEST_CHECK(ectx.calls.load(std::memory_order_relaxed) == 1);
        }

        // Fragmented POST body across multiple TCP writes.
        {
            TcpStream srv, cli;
            setup_tcp_pair(loop, *listener, srv, cli);
            ectx.calls.store(0, std::memory_order_relaxed);
            TaskRunner<cxx::Status> srv_task;
            srv_task.start(server.serve_connection(
                std::allocator_arg, g_frame_pool, std::move(srv), loop, gate.ref(),
                g_slab_pool, eng_ref, cxx::Span<std::byte>(resp_buf, sizeof(resp_buf)),
                0u, cxx::coro::CancelToken{}, cxx::Span<std::byte>(body_slot, sizeof(body_slot))));

            const char p1[] = "POST /echo HTTP/1.1\r\nHost: localhost\r\nContent-Length: 12\r\nConnection: close\r\n\r\nhel";
            const char p2[] = "lo-w";
            const char p3[] = "orld!";
            NET_TEST_CHECK(drive_task(loop, cli.async_write_all(
                cxx::Span<const std::byte>(reinterpret_cast<const std::byte*>(p1), sizeof(p1) - 1u))).has_value());
            NET_TEST_CHECK(loop.poll_once(10).has_value());
            NET_TEST_CHECK(drive_task(loop, cli.async_write_all(
                cxx::Span<const std::byte>(reinterpret_cast<const std::byte*>(p2), sizeof(p2) - 1u))).has_value());
            NET_TEST_CHECK(loop.poll_once(10).has_value());
            NET_TEST_CHECK(drive_task(loop, cli.async_write_all(
                cxx::Span<const std::byte>(reinterpret_cast<const std::byte*>(p3), sizeof(p3) - 1u))).has_value());

            char out[512]{};
            (void)read_all_response(cli, out, sizeof(out));
            while (!srv_task.is_done()) {
                NET_TEST_CHECK(loop.poll_once(5).has_value());
            }
            NET_TEST_CHECK(srv_task.take_result().has_value());
            NET_TEST_CHECK(cli.close().has_value());
            NET_TEST_CHECK(std::strstr(out, "200 OK") != nullptr);
            NET_TEST_CHECK(std::strstr(out, "\r\n\r\nhello-world!") != nullptr);
            NET_TEST_CHECK(ectx.calls.load(std::memory_order_relaxed) == 1);
        }

        // Keep-Alive pipelined POST + GET coalesced in a single write (tail_buf split point).
        {
            TcpStream srv, cli;
            setup_tcp_pair(loop, *listener, srv, cli);
            ectx.calls.store(0, std::memory_order_relaxed);
            TaskRunner<cxx::Status> srv_task;
            srv_task.start(server.serve_connection(
                std::allocator_arg, g_frame_pool, std::move(srv), loop, gate.ref(),
                g_slab_pool, eng_ref, cxx::Span<std::byte>(resp_buf, sizeof(resp_buf)),
                0u, cxx::coro::CancelToken{}, cxx::Span<std::byte>(body_slot, sizeof(body_slot))));

            const char pipe_reqs[] =
                "POST /echo HTTP/1.1\r\nHost: localhost\r\nContent-Length: 11\r\n\r\nhello-pipe!"
                "GET /ping HTTP/1.1\r\nHost: localhost\r\nConnection: close\r\n\r\n";
            NET_TEST_CHECK(drive_task(loop, cli.async_write_all(
                cxx::Span<const std::byte>(reinterpret_cast<const std::byte*>(pipe_reqs), sizeof(pipe_reqs) - 1u))).has_value());

            char out[1024]{};
            (void)read_all_response(cli, out, sizeof(out));
            while (!srv_task.is_done()) {
                NET_TEST_CHECK(loop.poll_once(5).has_value());
            }
            NET_TEST_CHECK(srv_task.take_result().has_value());
            NET_TEST_CHECK(cli.close().has_value());
            const char* first_body = std::strstr(out, "hello-pipe!");
            NET_TEST_CHECK(first_body != nullptr);
            NET_TEST_CHECK(std::strstr(out, "Connection: keep-alive") != nullptr);
            NET_TEST_CHECK(std::strstr(first_body, "Connection: close") != nullptr);
            NET_TEST_CHECK(std::strstr(first_body, "\r\n\r\npong") != nullptr);
            NET_TEST_CHECK(ectx.calls.load(std::memory_order_relaxed) == 2);
        }

        // 413 Payload Too Large & anti-smuggling over live socket (handler never called).
        auto run_reject = [&](const char* req_str, const char* expect_status) {
            TcpStream srv, cli;
            setup_tcp_pair(loop, *listener, srv, cli);
            ectx.calls.store(0, std::memory_order_relaxed);
            TaskRunner<cxx::Status> srv_task;
            srv_task.start(server.serve_connection(
                std::allocator_arg, g_frame_pool, std::move(srv), loop, gate.ref(),
                g_slab_pool, eng_ref, cxx::Span<std::byte>(resp_buf, sizeof(resp_buf)),
                0u, cxx::coro::CancelToken{}, cxx::Span<std::byte>(body_slot, sizeof(body_slot))));

            NET_TEST_CHECK(drive_task(loop, cli.async_write_all(
                cxx::Span<const std::byte>(reinterpret_cast<const std::byte*>(req_str),
                                           std::strlen(req_str)))).has_value());
            char out[512]{};
            (void)read_all_response(cli, out, sizeof(out));
            while (!srv_task.is_done()) {
                NET_TEST_CHECK(loop.poll_once(5).has_value());
            }
            NET_TEST_CHECK(srv_task.take_result().has_value());
            NET_TEST_CHECK(cli.close().has_value());
            NET_TEST_CHECK(std::strstr(out, expect_status) != nullptr);
            NET_TEST_CHECK(std::strstr(out, "Connection: close") != nullptr);
            NET_TEST_CHECK(ectx.calls.load(std::memory_order_relaxed) == 0);
        };

        run_reject("POST /echo HTTP/1.1\r\nHost: localhost\r\nContent-Length: 65\r\n\r\n",
                   "413 Payload Too Large");
        run_reject("POST /echo HTTP/1.1\r\nHost: localhost\r\nContent-Length: 5\r\nContent-Length: 5\r\n\r\nhello",
                   "400 Bad Request");
        run_reject("POST /echo HTTP/1.1\r\nHost: localhost\r\nTransfer-Encoding: chunked\r\n\r\n",
                   "400 Bad Request");
        run_reject("POST /echo HTTP/1.1\r\nHost: localhost\r\nExpect: 100-continue\r\nContent-Length: 5\r\n\r\n",
                   "400 Bad Request");
        run_reject("GET /echo HTTP/1.1\r\nHost: localhost\r\nContent-Length: 5\r\n\r\nhello",
                   "400 Bad Request");

        // Premature EOF during body disconnects cleanly without calling handler.
        {
            TcpStream srv, cli;
            setup_tcp_pair(loop, *listener, srv, cli);
            ectx.calls.store(0, std::memory_order_relaxed);
            TaskRunner<cxx::Status> srv_task;
            srv_task.start(server.serve_connection(
                std::allocator_arg, g_frame_pool, std::move(srv), loop, gate.ref(),
                g_slab_pool, eng_ref, cxx::Span<std::byte>(resp_buf, sizeof(resp_buf)),
                0u, cxx::coro::CancelToken{}, cxx::Span<std::byte>(body_slot, sizeof(body_slot))));

            const char trunc_req[] =
                "POST /echo HTTP/1.1\r\nHost: localhost\r\nContent-Length: 20\r\n\r\nshort";
            NET_TEST_CHECK(drive_task(loop, cli.async_write_all(
                cxx::Span<const std::byte>(reinterpret_cast<const std::byte*>(trunc_req),
                                           sizeof(trunc_req) - 1u))).has_value());
            NET_TEST_CHECK(cli.shutdown_write().has_value());
            while (!srv_task.is_done()) {
                NET_TEST_CHECK(loop.poll_once(5).has_value());
            }
            NET_TEST_CHECK(srv_task.take_result().has_value());
            NET_TEST_CHECK(cli.close().has_value());
            NET_TEST_CHECK(ectx.calls.load(std::memory_order_relaxed) == 0);
        }
    }

    // 2c. Slowloris total body_timeout_ms budget: drip 1 byte every 35ms (never stalling 120ms on a
    //     single read) -> server MUST disconnect once total budget (~120ms) expires!
    {
        HttpServerConfig hcfg{};
        hcfg.max_header_bytes = 512u;
        hcfg.max_response_bytes = 512u;
        hcfg.max_concurrent_conns = 2u;
        hcfg.header_timeout_ms = 500u;
        hcfg.write_timeout_ms = 500u;
        hcfg.max_body_bytes = 64u;
        hcfg.body_timeout_ms = 120u;
        HttpEndpointServer server(hcfg, echo_handler, &ectx);

        TcpStream srv, cli;
        setup_tcp_pair(loop, *listener, srv, cli);
        std::byte resp_buf[512]{};
        std::byte body_slot[64]{};
        ectx.calls.store(0, std::memory_order_relaxed);

        TaskRunner<cxx::Status> srv_task;
        srv_task.start(server.serve_connection(
            std::allocator_arg, g_frame_pool, std::move(srv), loop, gate.ref(),
            g_slab_pool, eng_ref, cxx::Span<std::byte>(resp_buf, sizeof(resp_buf)),
            0u, cxx::coro::CancelToken{}, cxx::Span<std::byte>(body_slot, sizeof(body_slot))));

        const char hdr[] = "POST /echo HTTP/1.1\r\nHost: localhost\r\nContent-Length: 10\r\n\r\n";
        NET_TEST_CHECK(drive_task(loop, cli.async_write_all(
            cxx::Span<const std::byte>(reinterpret_cast<const std::byte*>(hdr), sizeof(hdr) - 1u))).has_value());

        const uint64_t t0_ns = cxx::monotonic_now_ns();
        uint64_t next_drip_ns = t0_ns + 35000000ULL;
        int sent = 0;
        while (!srv_task.is_done()) {
            NET_TEST_CHECK(loop.poll_once(10).has_value());
            const uint64_t now_ns = cxx::monotonic_now_ns();
            if (sent < 9 && now_ns >= next_drip_ns) {
                const std::byte ch = std::byte{'x'};
                (void)cli.try_write(cxx::Span<const std::byte>(&ch, 1u));
                ++sent;
                next_drip_ns = now_ns + 35000000ULL;
            }
        }
        const uint64_t elapsed_ms = (cxx::monotonic_now_ns() - t0_ns) / 1000000ULL;
        NET_TEST_CHECK(srv_task.take_result().has_value());
        NET_TEST_CHECK(cli.close().has_value());
        NET_TEST_CHECK(ectx.calls.load(std::memory_order_relaxed) == 0);
        // Total budget is 120ms; dripping 9 bytes * 35ms would take >315ms if reset per read.
        NET_TEST_CHECK(elapsed_ms >= 80u && elapsed_ms < 280u);
        NET_TEST_CHECK(g_slab_pool.in_use() == 0u);
        NET_TEST_CHECK(gate.stats()->used_bytes == 0);
    }

    (void)listener->close();
    NET_TEST_CHECK(loop.shutdown().has_value());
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

    // FramedStream over TCP
    {
        std::fprintf(stderr, "[framed_http] tcp framed\n");
        std::fflush(stderr);
        NetLoop loop;
        NET_TEST_CHECK(loop.init().has_value());
        auto l = TcpListener::bind(loop, Endpoint::loopback_v4(0u));
        NET_TEST_CHECK(l.has_value());
        TcpStream srv, cli;
        setup_tcp_pair(loop, *l, srv, cli);
        test_framed_length_prefixed(loop, *gate, srv, cli);
        std::fprintf(stderr, "[framed_http] tcp delimited\n");
        std::fflush(stderr);
        test_framed_delimited(loop, *gate, srv, cli);
        NET_TEST_CHECK(srv.close().has_value());
        NET_TEST_CHECK(cli.close().has_value());
        NET_TEST_CHECK(l->close().has_value());
        NET_TEST_CHECK(loop.shutdown().has_value());
    }

    // FramedStream over UDS
    if (SocketApi::supports_uds()) {
        std::fprintf(stderr, "[framed_http] uds framed\n");
        std::fflush(stderr);
        NetLoop loop;
        NET_TEST_CHECK(loop.init().has_value());
        char path[104]{};
        make_temp_uds_path(path, "framed");
        unlink_file_raw(path);
        auto addr = UnixAddress::from_cstr(path);
        NET_TEST_CHECK(addr.has_value());
        auto l = UdsListener::bind(loop, *addr);
        NET_TEST_CHECK(l.has_value());
        TaskRunner<cxx::Expected<UdsStream, cxx::Error>> acc;
        TaskRunner<cxx::Expected<UdsStream, cxx::Error>> con;
        acc.start(accept_uds_one(*l));
        con.start(connect_uds_one(loop, *addr));
        while (!acc.is_done() || !con.is_done()) {
            NET_TEST_CHECK(loop.poll_once(10).has_value());
        }
        auto sr = acc.take_result();
        auto cr = con.take_result();
        NET_TEST_CHECK(sr.has_value() && cr.has_value());
        test_framed_length_prefixed(loop, *gate, *sr, *cr);
        NET_TEST_CHECK(sr->close().has_value());
        NET_TEST_CHECK(cr->close().has_value());
        NET_TEST_CHECK(l->close().has_value());
        NET_TEST_CHECK(loop.shutdown().has_value());
    }

    // FramedStream desync protection & recovery (#11)
    std::fprintf(stderr, "[framed_http] framed desync & recovery\n");
    std::fflush(stderr);
    test_framed_desync_and_recovery(*gate);

    // Embedded HTTP/1.1 /metrics & /healthz + live curl check
    std::fprintf(stderr, "[framed_http] http server + curl\n");
    std::fflush(stderr);
    test_http_unit_and_server(*eng, *gate);

    // HTTP borrowed view (#5), Slowloris single deadline (#9), limits/injection (#10), strict Host (#12b)
    std::fprintf(stderr, "[framed_http] http regression (#5/#9/#10/#12b)\n");
    std::fflush(stderr);
    test_http_borrowed_view_and_limits(*eng, *gate);

    // Graceful Drain (DrainCoordinator, /readyz & /healthz, keep-alive wake, NetLoop::drain_until_idle)
    std::fprintf(stderr, "[framed_http] graceful drain\n");
    std::fflush(stderr);
    test_graceful_drain(*eng, *gate);

    // Bounded POST, fail-closed default, anti-smuggling, 413, pipelining, Slowloris body_timeout_ms (v1.7.0)
    std::fprintf(stderr, "[framed_http] bounded POST & anti-smuggling\n");
    std::fflush(stderr);
    test_http_bounded_post_and_anti_smuggling(*eng, *gate);

    std::printf("test_net_framed_http PASS\n");
    return 0;
}
