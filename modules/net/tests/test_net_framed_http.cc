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

    // Embedded HTTP/1.1 /metrics & /healthz + live curl check
    std::fprintf(stderr, "[framed_http] http server + curl\n");
    std::fflush(stderr);
    test_http_unit_and_server(*eng, *gate);

    std::printf("test_net_framed_http PASS\n");
    return 0;
}
