#include <sluice/net.hpp>
#include <sluice/sluice_c.h>

#include <algorithm>
#include <cstddef>
#include <cstdint>
#include <cstdio>
#include <cstdlib>
#include <cstring>
#include <memory>
#include <sys/resource.h>
#include <utility>
#include <vector>

namespace {

using namespace sluice;
using namespace sluice::net;

constexpr std::size_t kDefaultChunkBytes = 256u * 1024u; // 256 KiB

struct BenchArgs {
    bool smoke = false;
    bool json = false;
    bool check_gates = false;
    int conns = 16;
    int chunks_per_conn = 256;
    std::size_t chunk_bytes = kDefaultChunkBytes;
};

BenchArgs parse_args(int argc, char** argv) noexcept {
    BenchArgs args{};
    for (int i = 1; i < argc; ++i) {
        if (std::strcmp(argv[i], "--smoke") == 0) {
            args.smoke = true;
            args.conns = 2;
            args.chunks_per_conn = 16;
            args.chunk_bytes = 64u * 1024u;
        } else if (std::strcmp(argv[i], "--json") == 0) {
            args.json = true;
        } else if (std::strcmp(argv[i], "--check-gates") == 0) {
            args.check_gates = true;
        } else if (std::strcmp(argv[i], "--conns") == 0 && (i + 1) < argc) {
            args.conns = std::clamp(std::atoi(argv[++i]), 1, 64);
        } else if (std::strcmp(argv[i], "--chunks") == 0 && (i + 1) < argc) {
            args.chunks_per_conn = std::max(1, std::atoi(argv[++i]));
        } else if (std::strcmp(argv[i], "--chunk-bytes") == 0 && (i + 1) < argc) {
            args.chunk_bytes = static_cast<std::size_t>(std::max(4096, std::atoi(argv[++i])));
        }
    }
    return args;
}

double tv_to_ms(const struct timeval& tv) noexcept {
    return static_cast<double>(tv.tv_sec) * 1000.0 + static_cast<double>(tv.tv_usec) / 1000.0;
}

enum class SendMode : uint8_t {
    plain_send = 0u,
    send_zc_unregistered = 1u,
    fixed_buf_send_zc = 2u,
};

cxx::coro::ExpectedTask<TcpStream> accept_one(TcpListener& l) noexcept {
    co_return co_await l.async_accept();
}

cxx::coro::ExpectedTask<TcpStream> connect_one(NetLoop& loop, Endpoint ep) noexcept {
    co_return co_await TcpStream::async_connect(loop, ep);
}

cxx::coro::StatusTask drain_receiver(
    TcpStream& s, std::byte* rx_buf, std::size_t rx_cap, uint64_t total_expected) noexcept {
    uint64_t got = 0u;
    while (got < total_expected) {
        const std::size_t want = static_cast<std::size_t>(
            std::min<uint64_t>(static_cast<uint64_t>(rx_cap), total_expected - got));
        auto r = co_await s.async_read(cxx::Span<std::byte>(rx_buf, want));
        if (!r || *r == 0u) {
            co_return r ? cxx::Error::cancelled : r.error();
        }
        got += static_cast<uint64_t>(*r);
    }
    co_return cxx::Status::ok();
}

cxx::coro::StatusTask stream_sender_plain(
    TcpStream& s, const std::byte* tx_buf, std::size_t chunk_bytes, int chunks) noexcept {
    for (int i = 0; i < chunks; ++i) {
        auto w = co_await s.async_write_all(cxx::Span<const std::byte>(tx_buf, chunk_bytes));
        if (!w) {
            co_return w.error();
        }
    }
    co_return cxx::Status::ok();
}

cxx::coro::StatusTask stream_sender_zc(
    TcpStream& s, const std::byte* tx_buf, std::size_t chunk_bytes,
    uint16_t fixed_idx, bool use_fixed, int chunks) noexcept {
    for (int i = 0; i < chunks; ++i) {
        std::size_t off = 0u;
        while (off < chunk_bytes) {
            auto span = cxx::Span<const std::byte>(tx_buf + off, chunk_bytes - off);
            auto w = use_fixed
                         ? co_await async_write_zc_fixed(s, span, fixed_idx)
                         : co_await async_write_zc(s, span);
            if (!w || *w == 0u) {
                co_return w ? cxx::Error::cancelled : w.error();
            }
            off += *w;
        }
    }
    co_return cxx::Status::ok();
}

struct PhaseResult {
    bool ok = false;
    bool is_io_uring = false;
    bool has_send_zc = false;
    bool has_fixed_buffers = false;
    uint64_t total_bytes = 0u;
    double wall_ms = 0.0;
    double throughput_gib_s = 0.0;
    double user_cpu_ms = 0.0;
    double sys_cpu_ms = 0.0;
    double total_cpu_ms = 0.0;
    double user_cpu_pct = 0.0;
    double sys_cpu_pct = 0.0;
    double cpu_ms_per_gib = 0.0;
    uint64_t send_zc_ops = 0u;
    uint64_t send_zc_notifs = 0u;
    uint64_t send_zc_fallbacks = 0u;
};

PhaseResult run_phase(SendMode mode, const BenchArgs& args) noexcept {
    PhaseResult out{};

    NetLoop loop;
    if (!loop.init().has_value()) {
        return out;
    }
    if (!loop.poll_once(0).has_value()) {
        (void)loop.shutdown();
        return out;
    }

    const UringCapabilities caps0 = loop.reactor().uring_capabilities();
    out.is_io_uring = caps0.is_io_uring;
    out.has_send_zc = caps0.has_send_zc;

    const std::size_t nconns = static_cast<std::size_t>(args.conns);
    std::vector<std::byte*> tx_bufs(nconns, nullptr);
    std::vector<IoVec> reg_vecs(nconns);
    for (std::size_t c = 0u; c < nconns; ++c) {
        void* p = nullptr;
        if (::posix_memalign(&p, 4096u, args.chunk_bytes) != 0 || p == nullptr) {
            for (std::size_t j = 0u; j < c; ++j) {
                std::free(tx_bufs[j]);
            }
            (void)loop.shutdown();
            return out;
        }
        tx_bufs[c] = static_cast<std::byte*>(p);
        std::memset(tx_bufs[c], static_cast<int>(0x20u + (c & 0x3Fu)), args.chunk_bytes);
        reg_vecs[c] = IoVec{tx_bufs[c], args.chunk_bytes};
    }

    auto cleanup_tx = [&]() noexcept {
        for (std::byte* p : tx_bufs) {
            std::free(p);
        }
    };

    bool fixed_active = false;
    if (mode != SendMode::plain_send && caps0.is_io_uring) {
        ZeroCopyConfig zcfg{};
        zcfg.enable_send_zc = caps0.has_send_zc;
        zcfg.send_zc_threshold_bytes = 4096u;
        (void)loop.reactor().configure_zero_copy(zcfg);

        if (mode == SendMode::fixed_buf_send_zc) {
            const cxx::Status reg_st = loop.reactor().register_fixed_buffers(
                cxx::Span<const IoVec>(reg_vecs.data(), reg_vecs.size()));
            if (reg_st.has_value()) {
                const UringCapabilities caps1 = loop.reactor().uring_capabilities();
                fixed_active = caps1.has_fixed_buffers && (caps1.fixed_buffer_capacity >= nconns);
            }
        }
    }
    out.has_fixed_buffers = fixed_active;

    auto listener_exp = TcpListener::bind(loop, Endpoint::loopback_v4(0u));
    if (!listener_exp.has_value()) {
        if (fixed_active) {
            loop.reactor().unregister_fixed_buffers();
        }
        cleanup_tx();
        (void)loop.shutdown();
        return out;
    }
    TcpListener listener = std::move(*listener_exp);
    auto ep = listener.local_endpoint();
    if (!ep.has_value()) {
        (void)listener.close();
        if (fixed_active) {
            loop.reactor().unregister_fixed_buffers();
        }
        cleanup_tx();
        (void)loop.shutdown();
        return out;
    }

    std::vector<TcpStream> srvs;
    std::vector<TcpStream> clis;
    srvs.reserve(nconns);
    clis.reserve(nconns);

    for (std::size_t c = 0u; c < nconns; ++c) {
        auto acc_t = accept_one(listener);
        auto con_t = connect_one(loop, *ep);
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
            if (!loop.poll_once(10).has_value()) {
                ah.destroy();
                ch.destroy();
                cleanup_tx();
                return out;
            }
        }
        auto srv = ah.promise().take_result();
        auto cli = ch.promise().take_result();
        ah.destroy();
        ch.destroy();
        if (!srv.has_value() || !cli.has_value()) {
            cleanup_tx();
            return out;
        }
        (void)cli->set_sndbuf(1024 * 1024);
        (void)srv->set_rcvbuf(1024 * 1024);
        srvs.emplace_back(std::move(*srv));
        clis.emplace_back(std::move(*cli));
    }

    std::vector<std::vector<std::byte>> rx_bufs(nconns, std::vector<std::byte>(args.chunk_bytes, std::byte{0}));

    using StatusHandle = std::coroutine_handle<cxx::coro::StatusTask::promise_type>;
    std::vector<StatusHandle> shs;
    std::vector<StatusHandle> chs;
    shs.reserve(nconns);
    chs.reserve(nconns);
    auto ssigs = std::make_unique<cxx::coro::detail::SyncWaitSignal[]>(nconns);
    auto csigs = std::make_unique<cxx::coro::detail::SyncWaitSignal[]>(nconns);

    const uint64_t bytes_per_conn =
        static_cast<uint64_t>(args.chunks_per_conn) * static_cast<uint64_t>(args.chunk_bytes);

    struct rusage ru0{};
    struct rusage ru1{};
    (void)::getrusage(RUSAGE_SELF, &ru0);
    const uint64_t t0 = slc_monotonic_now_ns();

    for (std::size_t c = 0u; c < nconns; ++c) {
        auto rt = drain_receiver(srvs[c], rx_bufs[c].data(), rx_bufs[c].size(), bytes_per_conn);
        auto st = (mode == SendMode::plain_send)
                      ? stream_sender_plain(clis[c], tx_bufs[c], args.chunk_bytes, args.chunks_per_conn)
                      : stream_sender_zc(clis[c], tx_bufs[c], args.chunk_bytes,
                                         static_cast<uint16_t>(c), fixed_active, args.chunks_per_conn);
        auto rh = cxx::coro::detail::TaskAccess::release_handle(rt);
        auto sh = cxx::coro::detail::TaskAccess::release_handle(st);
        rh.promise().bind_sync_wait(&ssigs[c]);
        sh.promise().bind_sync_wait(&csigs[c]);
        shs.push_back(rh);
        chs.push_back(sh);
        rh.resume();
        sh.resume();
    }

    for (;;) {
        bool all_done = true;
        for (std::size_t c = 0u; c < nconns; ++c) {
            if (ssigs[c].done.load(std::memory_order_acquire) == 0u ||
                csigs[c].done.load(std::memory_order_acquire) == 0u) {
                all_done = false;
                break;
            }
        }
        if (all_done) {
            break;
        }
        if (!loop.poll_once(10).has_value()) {
            break;
        }
    }

    const uint64_t t1 = slc_monotonic_now_ns();
    (void)::getrusage(RUSAGE_SELF, &ru1);

    bool all_ok = true;
    for (std::size_t c = 0u; c < nconns; ++c) {
        const auto rr = shs[c].promise().take_result();
        const auto sr = chs[c].promise().take_result();
        shs[c].destroy();
        chs[c].destroy();
        if (!rr.has_value() || !sr.has_value()) {
            all_ok = false;
        }
    }

    const ZeroCopyStats zst = loop.reactor().zero_copy_stats();
    out.send_zc_ops = zst.send_zc_ops;
    out.send_zc_notifs = zst.send_zc_notifs;
    out.send_zc_fallbacks = zst.send_zc_fallbacks;

    for (std::size_t c = 0u; c < nconns; ++c) {
        (void)srvs[c].close();
        (void)clis[c].close();
    }
    (void)listener.close();
    if (fixed_active) {
        loop.reactor().unregister_fixed_buffers();
    }
    (void)loop.shutdown();
    cleanup_tx();

    out.total_bytes = bytes_per_conn * static_cast<uint64_t>(nconns);
    const double secs = std::max(1e-9, static_cast<double>(t1 - t0) / 1e9);
    const double total_gib = static_cast<double>(out.total_bytes) / (1024.0 * 1024.0 * 1024.0);
    out.wall_ms = secs * 1000.0;
    out.throughput_gib_s = total_gib / secs;
    out.user_cpu_ms = std::max(0.0, tv_to_ms(ru1.ru_utime) - tv_to_ms(ru0.ru_utime));
    out.sys_cpu_ms = std::max(0.0, tv_to_ms(ru1.ru_stime) - tv_to_ms(ru0.ru_stime));
    out.total_cpu_ms = out.user_cpu_ms + out.sys_cpu_ms;
    if (out.total_cpu_ms > 1e-6) {
        out.user_cpu_pct = (out.user_cpu_ms * 100.0) / out.total_cpu_ms;
        out.sys_cpu_pct = (out.sys_cpu_ms * 100.0) / out.total_cpu_ms;
    }
    out.cpu_ms_per_gib = (total_gib > 1e-9) ? (out.total_cpu_ms / total_gib) : 0.0;
    out.ok = all_ok;
    return out;
}

void print_phase_json(const char* name, const PhaseResult& p, bool trailing_comma) noexcept {
    std::printf(
        "  \"%s\": {\n"
        "    \"has_send_zc\": %s,\n"
        "    \"has_fixed_buffers\": %s,\n"
        "    \"total_bytes\": %llu,\n"
        "    \"wall_ms\": %.3f,\n"
        "    \"throughput_gib_s\": %.3f,\n"
        "    \"user_cpu_ms\": %.3f,\n"
        "    \"sys_cpu_ms\": %.3f,\n"
        "    \"total_cpu_ms\": %.3f,\n"
        "    \"user_cpu_pct\": %.2f,\n"
        "    \"sys_cpu_pct\": %.2f,\n"
        "    \"cpu_ms_per_gib\": %.3f,\n"
        "    \"send_zc_ops\": %llu,\n"
        "    \"send_zc_notifs\": %llu,\n"
        "    \"send_zc_fallbacks\": %llu\n"
        "  }%s\n",
        name,
        p.has_send_zc ? "true" : "false",
        p.has_fixed_buffers ? "true" : "false",
        static_cast<unsigned long long>(p.total_bytes),
        p.wall_ms,
        p.throughput_gib_s,
        p.user_cpu_ms,
        p.sys_cpu_ms,
        p.total_cpu_ms,
        p.user_cpu_pct,
        p.sys_cpu_pct,
        p.cpu_ms_per_gib,
        static_cast<unsigned long long>(p.send_zc_ops),
        static_cast<unsigned long long>(p.send_zc_notifs),
        static_cast<unsigned long long>(p.send_zc_fallbacks),
        trailing_comma ? "," : "");
}

} // namespace

int main(int argc, char** argv) {
    const BenchArgs args = parse_args(argc, argv);

    const PhaseResult plain = run_phase(SendMode::plain_send, args);
    const PhaseResult zc_unreg = run_phase(SendMode::send_zc_unregistered, args);
    const PhaseResult fixed_zc = run_phase(SendMode::fixed_buf_send_zc, args);

    if (!plain.ok || !zc_unreg.ok || !fixed_zc.ok) {
        std::fprintf(stderr, "v140_fixed_zc_bench failed (plain=%d, zc_unreg=%d, fixed_zc=%d)\n",
                     plain.ok ? 1 : 0, zc_unreg.ok ? 1 : 0, fixed_zc.ok ? 1 : 0);
        return 1;
    }

    const double vs_plain_speedup_x =
        (plain.throughput_gib_s > 1e-6) ? (fixed_zc.throughput_gib_s / plain.throughput_gib_s) : 0.0;
    const double vs_plain_cpu_reduction_pct =
        (plain.cpu_ms_per_gib > 1e-6)
            ? ((plain.cpu_ms_per_gib - fixed_zc.cpu_ms_per_gib) * 100.0 / plain.cpu_ms_per_gib)
            : 0.0;
    const double vs_unreg_zc_speedup_x =
        (zc_unreg.throughput_gib_s > 1e-6) ? (fixed_zc.throughput_gib_s / zc_unreg.throughput_gib_s) : 0.0;
    const double vs_unreg_zc_cpu_reduction_pct =
        (zc_unreg.cpu_ms_per_gib > 1e-6)
            ? ((zc_unreg.cpu_ms_per_gib - fixed_zc.cpu_ms_per_gib) * 100.0 / zc_unreg.cpu_ms_per_gib)
            : 0.0;

    const bool zc_active = fixed_zc.is_io_uring && fixed_zc.has_send_zc && fixed_zc.has_fixed_buffers;
    const bool positive_gain_vs_plain = (vs_plain_speedup_x >= 1.0 || vs_plain_cpu_reduction_pct > 0.0);
    const bool positive_gain_vs_unreg_zc = (vs_unreg_zc_speedup_x >= 1.0 || vs_unreg_zc_cpu_reduction_pct > 0.0);
    const bool positive_gain = (!zc_active) || positive_gain_vs_plain || positive_gain_vs_unreg_zc;

    if (args.json) {
        std::printf(
            "{\n"
            "  \"bench\": \"v140_fixed_zc\",\n"
            "  \"backend\": \"%s\",\n"
            "  \"conns\": %d,\n"
            "  \"chunks_per_conn\": %d,\n"
            "  \"chunk_bytes\": %zu,\n"
            "  \"zc_fixed_active\": %s,\n",
            Reactor::backend_name(),
            args.conns,
            args.chunks_per_conn,
            args.chunk_bytes,
            zc_active ? "true" : "false");
        print_phase_json("plain_send", plain, true);
        print_phase_json("send_zc_unregistered", zc_unreg, true);
        print_phase_json("fixed_buf_send_zc", fixed_zc, true);
        std::printf(
            "  \"vs_plain_throughput_speedup_x\": %.3f,\n"
            "  \"vs_plain_cpu_per_gib_reduction_pct\": %.2f,\n"
            "  \"vs_unreg_zc_throughput_speedup_x\": %.3f,\n"
            "  \"vs_unreg_zc_cpu_per_gib_reduction_pct\": %.2f,\n"
            "  \"pass_positive_gain_vs_plain\": %s,\n"
            "  \"pass_positive_gain_vs_unreg_zc\": %s,\n"
            "  \"pass_positive_gain\": %s\n"
            "}\n",
            vs_plain_speedup_x,
            vs_plain_cpu_reduction_pct,
            vs_unreg_zc_speedup_x,
            vs_unreg_zc_cpu_reduction_pct,
            positive_gain_vs_plain ? "true" : "false",
            positive_gain_vs_unreg_zc ? "true" : "false",
            positive_gain ? "true" : "false");
    } else {
        std::printf("v140_fixed_zc_bench (backend=%s, conns=%d, chunks=%d x %zu B)\n",
                    Reactor::backend_name(), args.conns, args.chunks_per_conn, args.chunk_bytes);
        std::printf("  plain_send          : %.3f GiB/s, wall=%.2f ms, CPU=%.2f ms (user=%.1f%%, sys=%.1f%%, %.2f ms/GiB)\n",
                    plain.throughput_gib_s, plain.wall_ms, plain.total_cpu_ms,
                    plain.user_cpu_pct, plain.sys_cpu_pct, plain.cpu_ms_per_gib);
        std::printf("  send_zc_unregistered: %.3f GiB/s, wall=%.2f ms, CPU=%.2f ms (user=%.1f%%, sys=%.1f%%, %.2f ms/GiB, zc_ops=%llu, notifs=%llu)\n",
                    zc_unreg.throughput_gib_s, zc_unreg.wall_ms, zc_unreg.total_cpu_ms,
                    zc_unreg.user_cpu_pct, zc_unreg.sys_cpu_pct, zc_unreg.cpu_ms_per_gib,
                    static_cast<unsigned long long>(zc_unreg.send_zc_ops),
                    static_cast<unsigned long long>(zc_unreg.send_zc_notifs));
        std::printf("  fixed_buf_send_zc   : %.3f GiB/s, wall=%.2f ms, CPU=%.2f ms (user=%.1f%%, sys=%.1f%%, %.2f ms/GiB, zc_ops=%llu, notifs=%llu)\n",
                    fixed_zc.throughput_gib_s, fixed_zc.wall_ms, fixed_zc.total_cpu_ms,
                    fixed_zc.user_cpu_pct, fixed_zc.sys_cpu_pct, fixed_zc.cpu_ms_per_gib,
                    static_cast<unsigned long long>(fixed_zc.send_zc_ops),
                    static_cast<unsigned long long>(fixed_zc.send_zc_notifs));
        std::printf("  vs_plain: %.3fx throughput, %.2f%% cpu/GiB | vs_unreg_zc: %.3fx throughput, %.2f%% cpu/GiB\n",
                    vs_plain_speedup_x, vs_plain_cpu_reduction_pct,
                    vs_unreg_zc_speedup_x, vs_unreg_zc_cpu_reduction_pct);
    }

    if (args.check_gates && zc_active && !positive_gain) {
        return 2;
    }
    return 0;
}
