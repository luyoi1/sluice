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

    std::printf("test_net_framed_http PASS\n");
    return 0;
}
