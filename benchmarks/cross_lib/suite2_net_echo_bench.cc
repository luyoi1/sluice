// Suite 2 Cross-Library Benchmark:
//   4 KiB & 64 KiB TCP Loopback Echo Latency & Throughput
//   Compares: Sluice modules/net (io_uring modern) vs libuv (uv_tcp_t + uv_run)

#if SLUICE_CROSS_HAS_NET
#  include <sluice/net.hpp>
#endif

#if SLUICE_CROSS_HAS_LIBUV
#  include <uv.h>
#endif

#include <sluice/sluice_c.h>

#include <algorithm>
#include <atomic>
#include <cmath>
#include <cstddef>
#include <cstdint>
#include <cstdio>
#include <cstdlib>
#include <cstring>
#include <iomanip>
#include <sstream>
#include <string>
#include <vector>

namespace {

struct EchoResult {
    std::string backend;
    std::size_t payload_bytes = 0u;
    int messages = 0;
    double elapsed_ms = 0.0;
    double msg_per_s = 0.0;
    double mb_per_s = 0.0;
    double rtt_p50_us = 0.0;
    double rtt_p99_us = 0.0;
    std::string caps_note;
    bool ok = false;
};

double percentile_us(std::vector<uint64_t> ns_vals, double q) noexcept {
    if (ns_vals.empty()) return 0.0;
    std::sort(ns_vals.begin(), ns_vals.end());
    const double pos = q * static_cast<double>(ns_vals.size() - 1u);
    const std::size_t lo = static_cast<std::size_t>(std::floor(pos));
    const std::size_t hi = std::min(lo + 1u, ns_vals.size() - 1u);
    const double frac = pos - static_cast<double>(lo);
    return (static_cast<double>(ns_vals[lo]) * (1.0 - frac) +
            static_cast<double>(ns_vals[hi]) * frac) / 1000.0;
}

#if SLUICE_CROSS_HAS_NET
using namespace sluice;
using namespace sluice::net;

cxx::coro::ExpectedTask<TcpStream> net_accept_one(TcpListener& l) noexcept {
    co_return co_await l.async_accept();
}

cxx::coro::ExpectedTask<TcpStream> net_connect_one(NetLoop& loop, Endpoint ep) noexcept {
    co_return co_await TcpStream::async_connect(loop, ep);
}

cxx::coro::StatusTask net_server_echo(
    TcpStream& s, std::byte* buf, std::size_t msg_bytes, int count) noexcept {
    for (int i = 0; i < count; ++i) {
        auto rr = co_await s.async_read_exact(cxx::Span<std::byte>(buf, msg_bytes));
        if (!rr) co_return rr.error();
        auto wr = co_await s.async_write_all(cxx::Span<const std::byte>(buf, msg_bytes));
        if (!wr) co_return wr.error();
    }
    co_return cxx::Status::ok();
}

cxx::coro::StatusTask net_client_ping(
    TcpStream& s, const std::byte* tx, std::byte* rx, std::size_t msg_bytes,
    int count, std::vector<uint64_t>* lat_ns) noexcept {
    for (int i = 0; i < count; ++i) {
        const uint64_t t0 = slc_monotonic_now_ns();
        auto wr = co_await s.async_write_all(cxx::Span<const std::byte>(tx, msg_bytes));
        if (!wr) co_return wr.error();
        auto rr = co_await s.async_read_exact(cxx::Span<std::byte>(rx, msg_bytes));
        if (!rr) co_return rr.error();
        const uint64_t t1 = slc_monotonic_now_ns();
        (*lat_ns)[static_cast<std::size_t>(i)] = (t1 >= t0) ? (t1 - t0) : 0u;
    }
    co_return cxx::Status::ok();
}

EchoResult run_sluice_net(std::size_t payload_bytes, int messages) {
    EchoResult res{};
    res.backend = "sluice_net_uring";
    res.payload_bytes = payload_bytes;
    res.messages = messages;

    NetLoopConfig cfg{};
    NetLoop loop;
    if (!loop.init(cfg) || !loop.poll_once(0)) {
        return res;
    }

    const UringCapabilities caps = loop.reactor().uring_capabilities();
    {
        std::ostringstream oss;
        oss << (caps.is_io_uring ? "io_uring" : "epoll")
            << "(defer=" << (caps.has_single_issuer_defer ? 1 : 0)
            << ",msg_ring=" << (caps.has_msg_ring_wake ? 1 : 0)
            << ",fixed=" << (caps.has_fixed_files ? 1 : 0) << ")";
        res.caps_note = oss.str();
    }

    auto listener = TcpListener::bind(loop, Endpoint::loopback_v4(0u));
    if (!listener) {
        (void)loop.shutdown();
        return res;
    }
    auto ep = listener->local_endpoint();
    if (!ep) {
        (void)listener->close();
        (void)loop.shutdown();
        return res;
    }

    auto acc_t = net_accept_one(*listener);
    auto con_t = net_connect_one(loop, *ep);
    auto ah = cxx::coro::detail::TaskAccess::release_handle(acc_t);
    auto ch = cxx::coro::detail::TaskAccess::release_handle(con_t);
    cxx::coro::detail::SyncWaitSignal asig{};
    cxx::coro::detail::SyncWaitSignal csig{};
    ah.promise().bind_sync_wait(&asig);
    ch.promise().bind_sync_wait(&csig);
    ah.resume();
    ch.resume();
    while (asig.done.load(std::memory_order_acquire) == 0u ||
           csig.done.load(std::memory_order_acquire) == 0u) {
        if (!loop.poll_once(10)) break;
    }
    auto srv = ah.promise().take_result();
    auto cli = ch.promise().take_result();
    ah.destroy();
    ch.destroy();
    if (!srv || !cli) {
        (void)listener->close();
        (void)loop.shutdown();
        return res;
    }

    std::vector<std::byte> srv_buf(payload_bytes, std::byte{0});
    std::vector<std::byte> cli_tx(payload_bytes, std::byte{0x5A});
    std::vector<std::byte> cli_rx(payload_bytes, std::byte{0});
    std::vector<uint64_t> lats(static_cast<std::size_t>(messages), 0u);

    const uint64_t t0 = slc_monotonic_now_ns();
    auto st_t = net_server_echo(*srv, srv_buf.data(), payload_bytes, messages);
    auto ct_t = net_client_ping(*cli, cli_tx.data(), cli_rx.data(), payload_bytes, messages, &lats);
    auto sh = cxx::coro::detail::TaskAccess::release_handle(st_t);
    auto ch2 = cxx::coro::detail::TaskAccess::release_handle(ct_t);
    cxx::coro::detail::SyncWaitSignal ssig{};
    cxx::coro::detail::SyncWaitSignal csig2{};
    sh.promise().bind_sync_wait(&ssig);
    ch2.promise().bind_sync_wait(&csig2);
    sh.resume();
    ch2.resume();
    while (ssig.done.load(std::memory_order_acquire) == 0u ||
           csig2.done.load(std::memory_order_acquire) == 0u) {
        if (!loop.poll_once(10)) break;
    }
    const uint64_t t1 = slc_monotonic_now_ns();
    const cxx::Status sst = sh.promise().take_result();
    const cxx::Status cst = ch2.promise().take_result();
    sh.destroy();
    ch2.destroy();

    (void)cli->close();
    (void)srv->close();
    (void)listener->close();
    (void)loop.shutdown();

    if (!sst || !cst) return res;

    const double elapsed_s = static_cast<double>(t1 - t0) / 1e9;
    const double total_bytes_rt = static_cast<double>(messages) * static_cast<double>(payload_bytes) * 2.0;
    res.elapsed_ms = elapsed_s * 1000.0;
    res.msg_per_s = (elapsed_s > 0.0) ? (static_cast<double>(messages) / elapsed_s) : 0.0;
    res.mb_per_s = (elapsed_s > 0.0) ? ((total_bytes_rt / (1024.0 * 1024.0)) / elapsed_s) : 0.0;
    res.rtt_p50_us = percentile_us(lats, 0.50);
    res.rtt_p99_us = percentile_us(lats, 0.99);
    res.ok = true;
    return res;
}
#endif

#if SLUICE_CROSS_HAS_LIBUV
struct UvEchoState {
    uv_loop_t loop{};
    uv_tcp_t listener{};
    uv_tcp_t server_peer{};
    uv_tcp_t client{};
    uv_connect_t connect_req{};
    uv_write_t srv_write_req{};
    uv_write_t cli_write_req{};

    std::size_t payload_bytes = 0u;
    int target_messages = 0;
    int completed_messages = 0;

    std::vector<char> srv_buf;
    std::size_t srv_got = 0u;
    std::vector<char> cli_tx;
    std::vector<char> cli_rx;
    std::size_t cli_got = 0u;
    std::vector<uint64_t> lats;

    uint64_t t_bench_start = 0u;
    uint64_t t_msg_start = 0u;
    uint64_t t_bench_end = 0u;
    bool server_accepted = false;
    bool ok = true;
};

void uv_alloc_srv_cb(uv_handle_t* h, std::size_t /*suggested*/, uv_buf_t* buf) {
    auto* st = static_cast<UvEchoState*>(h->data);
    buf->base = st->srv_buf.data() + st->srv_got;
    buf->len = st->payload_bytes - st->srv_got;
}

void uv_alloc_cli_cb(uv_handle_t* h, std::size_t /*suggested*/, uv_buf_t* buf) {
    auto* st = static_cast<UvEchoState*>(h->data);
    buf->base = st->cli_rx.data() + st->cli_got;
    buf->len = st->payload_bytes - st->cli_got;
}

void uv_srv_write_cb(uv_write_t* req, int status) {
    auto* st = static_cast<UvEchoState*>(req->data);
    if (status < 0) {
        st->ok = false;
        uv_stop(&st->loop);
    }
}

void uv_srv_read_cb(uv_stream_t* stream, ssize_t nread, const uv_buf_t* /*buf*/) {
    auto* st = static_cast<UvEchoState*>(stream->data);
    if (nread < 0) {
        if (nread != UV_EOF) st->ok = false;
        uv_close(reinterpret_cast<uv_handle_t*>(stream), nullptr);
        return;
    }
    if (nread == 0) return;
    st->srv_got += static_cast<std::size_t>(nread);
    if (st->srv_got == st->payload_bytes) {
        st->srv_got = 0u;
        uv_buf_t wbuf = uv_buf_init(st->srv_buf.data(), static_cast<unsigned int>(st->payload_bytes));
        st->srv_write_req.data = st;
        if (uv_write(&st->srv_write_req, stream, &wbuf, 1, &uv_srv_write_cb) != 0) {
            st->ok = false;
            uv_stop(&st->loop);
        }
    }
}

void uv_cli_send_next(UvEchoState* st);

void uv_cli_write_cb(uv_write_t* req, int status) {
    auto* st = static_cast<UvEchoState*>(req->data);
    if (status < 0) {
        st->ok = false;
        uv_stop(&st->loop);
    }
}

void uv_cli_read_cb(uv_stream_t* stream, ssize_t nread, const uv_buf_t* /*buf*/) {
    auto* st = static_cast<UvEchoState*>(stream->data);
    if (nread < 0) {
        if (nread != UV_EOF) st->ok = false;
        uv_close(reinterpret_cast<uv_handle_t*>(stream), nullptr);
        return;
    }
    if (nread == 0) return;
    st->cli_got += static_cast<std::size_t>(nread);
    if (st->cli_got == st->payload_bytes) {
        const uint64_t now = slc_monotonic_now_ns();
        st->lats[static_cast<std::size_t>(st->completed_messages)] =
            (now >= st->t_msg_start) ? (now - st->t_msg_start) : 0u;
        st->completed_messages += 1;
        st->cli_got = 0u;
        if (st->completed_messages >= st->target_messages) {
            st->t_bench_end = now;
            uv_close(reinterpret_cast<uv_handle_t*>(&st->client), nullptr);
            if (st->server_accepted) {
                uv_close(reinterpret_cast<uv_handle_t*>(&st->server_peer), nullptr);
            }
            uv_close(reinterpret_cast<uv_handle_t*>(&st->listener), nullptr);
            return;
        }
        uv_cli_send_next(st);
    }
}

void uv_cli_send_next(UvEchoState* st) {
    st->t_msg_start = slc_monotonic_now_ns();
    uv_buf_t wbuf = uv_buf_init(st->cli_tx.data(), static_cast<unsigned int>(st->payload_bytes));
    st->cli_write_req.data = st;
    if (uv_write(&st->cli_write_req, reinterpret_cast<uv_stream_t*>(&st->client), &wbuf, 1, &uv_cli_write_cb) != 0) {
        st->ok = false;
        uv_stop(&st->loop);
    }
}

void uv_on_connect(uv_connect_t* req, int status) {
    auto* st = static_cast<UvEchoState*>(req->data);
    if (status < 0) {
        st->ok = false;
        uv_stop(&st->loop);
        return;
    }
    uv_tcp_nodelay(&st->client, 1);
    uv_read_start(reinterpret_cast<uv_stream_t*>(&st->client), &uv_alloc_cli_cb, &uv_cli_read_cb);
    st->t_bench_start = slc_monotonic_now_ns();
    uv_cli_send_next(st);
}

void uv_on_connection(uv_stream_t* server, int status) {
    auto* st = static_cast<UvEchoState*>(server->data);
    if (status < 0) {
        st->ok = false;
        uv_stop(&st->loop);
        return;
    }
    uv_tcp_init(&st->loop, &st->server_peer);
    st->server_peer.data = st;
    if (uv_accept(server, reinterpret_cast<uv_stream_t*>(&st->server_peer)) == 0) {
        st->server_accepted = true;
        uv_tcp_nodelay(&st->server_peer, 1);
        uv_read_start(reinterpret_cast<uv_stream_t*>(&st->server_peer), &uv_alloc_srv_cb, &uv_srv_read_cb);
    } else {
        st->ok = false;
        uv_close(reinterpret_cast<uv_handle_t*>(&st->server_peer), nullptr);
    }
}

EchoResult run_libuv(std::size_t payload_bytes, int messages) {
    EchoResult res{};
    res.backend = "libuv_tcp";
    res.payload_bytes = payload_bytes;
    res.messages = messages;
    res.caps_note = std::string("libuv ") + uv_version_string();

    UvEchoState st{};
    st.payload_bytes = payload_bytes;
    st.target_messages = messages;
    st.srv_buf.assign(payload_bytes, 0);
    st.cli_tx.assign(payload_bytes, 0x5A);
    st.cli_rx.assign(payload_bytes, 0);
    st.lats.assign(static_cast<std::size_t>(messages), 0u);

    if (uv_loop_init(&st.loop) != 0) return res;
    uv_tcp_init(&st.loop, &st.listener);
    st.listener.data = &st;

    sockaddr_in addr{};
    uv_ip4_addr("127.0.0.1", 0, &addr);
    if (uv_tcp_bind(&st.listener, reinterpret_cast<const sockaddr*>(&addr), 0) != 0 ||
        uv_listen(reinterpret_cast<uv_stream_t*>(&st.listener), 16, &uv_on_connection) != 0) {
        uv_close(reinterpret_cast<uv_handle_t*>(&st.listener), nullptr);
        uv_run(&st.loop, UV_RUN_DEFAULT);
        uv_loop_close(&st.loop);
        return res;
    }

    sockaddr_in bound{};
    int namelen = static_cast<int>(sizeof(bound));
    if (uv_tcp_getsockname(&st.listener, reinterpret_cast<sockaddr*>(&bound), &namelen) != 0) {
        uv_close(reinterpret_cast<uv_handle_t*>(&st.listener), nullptr);
        uv_run(&st.loop, UV_RUN_DEFAULT);
        uv_loop_close(&st.loop);
        return res;
    }

    uv_tcp_init(&st.loop, &st.client);
    st.client.data = &st;
    st.connect_req.data = &st;
    if (uv_tcp_connect(&st.connect_req, &st.client, reinterpret_cast<const sockaddr*>(&bound), &uv_on_connect) != 0) {
        uv_close(reinterpret_cast<uv_handle_t*>(&st.client), nullptr);
        uv_close(reinterpret_cast<uv_handle_t*>(&st.listener), nullptr);
        uv_run(&st.loop, UV_RUN_DEFAULT);
        uv_loop_close(&st.loop);
        return res;
    }

    uv_run(&st.loop, UV_RUN_DEFAULT);
    uv_loop_close(&st.loop);

    if (!st.ok || st.completed_messages != messages) return res;

    const double elapsed_s = static_cast<double>(st.t_bench_end - st.t_bench_start) / 1e9;
    const double total_bytes_rt = static_cast<double>(messages) * static_cast<double>(payload_bytes) * 2.0;
    res.elapsed_ms = elapsed_s * 1000.0;
    res.msg_per_s = (elapsed_s > 0.0) ? (static_cast<double>(messages) / elapsed_s) : 0.0;
    res.mb_per_s = (elapsed_s > 0.0) ? ((total_bytes_rt / (1024.0 * 1024.0)) / elapsed_s) : 0.0;
    res.rtt_p50_us = percentile_us(st.lats, 0.50);
    res.rtt_p99_us = percentile_us(st.lats, 0.99);
    res.ok = true;
    return res;
}
#endif

std::string to_json(const EchoResult& r) {
    std::ostringstream oss;
    oss << std::fixed << std::setprecision(2);
    oss << "{"
        << "\"backend\":\"" << r.backend << "\","
        << "\"payload_bytes\":" << r.payload_bytes << ","
        << "\"messages\":" << r.messages << ","
        << "\"elapsed_ms\":" << r.elapsed_ms << ","
        << "\"msg_per_s\":" << r.msg_per_s << ","
        << "\"mb_per_s\":" << r.mb_per_s << ","
        << "\"rtt_p50_us\":" << r.rtt_p50_us << ","
        << "\"rtt_p99_us\":" << r.rtt_p99_us << ","
        << "\"caps\":\"" << r.caps_note << "\","
        << "\"ok\":" << (r.ok ? "true" : "false")
        << "}";
    return oss.str();
}

} // namespace

int main(int argc, char** argv) {
    bool smoke = false;
    int msgs_4k = 2000;
    int msgs_64k = 500;
    for (int i = 1; i < argc; ++i) {
        if (std::strcmp(argv[i], "--smoke") == 0) {
            smoke = true;
            msgs_4k = 64;
            msgs_64k = 32;
        } else if (std::strcmp(argv[i], "--msgs-4k") == 0 && i + 1 < argc) {
            msgs_4k = std::max(1, std::atoi(argv[++i]));
        } else if (std::strcmp(argv[i], "--msgs-64k") == 0 && i + 1 < argc) {
            msgs_64k = std::max(1, std::atoi(argv[++i]));
        }
    }
    (void)smoke;

    const std::pair<std::size_t, int> cases[] = {
        {4096u, msgs_4k},
        {65536u, msgs_64k},
    };

    std::vector<EchoResult> results;
    for (const auto& c : cases) {
#if SLUICE_CROSS_HAS_NET
        results.push_back(run_sluice_net(c.first, c.second));
#endif
#if SLUICE_CROSS_HAS_LIBUV
        results.push_back(run_libuv(c.first, c.second));
#endif
    }

    std::printf("{\"suite\":\"suite2_net_echo\",\"results\":[");
    for (std::size_t i = 0u; i < results.size(); ++i) {
        if (i > 0u) std::printf(",");
        std::printf("%s", to_json(results[i]).c_str());
    }
    std::printf("]}\n");

    for (const auto& r : results) {
        if (!r.ok) return 1;
    }
    return 0;
}
