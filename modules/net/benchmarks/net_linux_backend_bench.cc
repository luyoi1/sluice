#include <sluice/net.hpp>

#include <algorithm>
#include <cstddef>
#include <cstdio>
#include <cstring>
#include <vector>

namespace {

using namespace sluice;
using namespace sluice::net;

using BenchPbufRing = ProvidedBufRing<16384u, 32u>;

struct BenchArgs {
    bool smoke = false;
    bool use_zc = false;
    bool use_pbuf_ring = false;
    bool force_legacy = false;
    bool disable_multishot = false;
    int messages = 5000;
    std::size_t msg_bytes = 4096u;
};

BenchArgs parse_args(int argc, char** argv) {
    BenchArgs args{};
    for (int i = 1; i < argc; ++i) {
        if (std::strcmp(argv[i], "--smoke") == 0) {
            args.smoke = true;
            args.messages = 64;
            args.msg_bytes = 1024u;
        } else if (std::strcmp(argv[i], "--zc") == 0) {
            args.use_zc = true;
        } else if (std::strcmp(argv[i], "--pbuf-ring") == 0) {
            args.use_pbuf_ring = true;
        } else if (std::strcmp(argv[i], "--legacy") == 0) {
            args.force_legacy = true;
        } else if (std::strcmp(argv[i], "--no-multishot") == 0) {
            args.disable_multishot = true;
        } else if (std::strcmp(argv[i], "--messages") == 0 && (i + 1) < argc) {
            args.messages = std::max(1, std::atoi(argv[++i]));
        } else if ((std::strcmp(argv[i], "--bytes") == 0 ||
                    std::strcmp(argv[i], "--payload-bytes") == 0) &&
                   (i + 1) < argc) {
            args.msg_bytes = static_cast<std::size_t>(std::max(64, std::atoi(argv[++i])));
        }
    }
    return args;
}

cxx::coro::ExpectedTask<TcpStream> accept_one(TcpListener& l) noexcept {
    co_return co_await l.async_accept();
}

cxx::coro::ExpectedTask<TcpStream> connect_one(NetLoop& loop, Endpoint ep) noexcept {
    co_return co_await TcpStream::async_connect(loop, ep);
}

cxx::coro::StatusTask server_echo(
    TcpStream& s, std::byte* buf, std::size_t msg_bytes, int count,
    bool use_zc, BenchPbufRing* ring) noexcept {
    for (int i = 0; i < count; ++i) {
        std::size_t got = 0u;
        if (ring != nullptr && ring->is_registered()) {
            while (got < msg_bytes) {
                auto pr = co_await PbufReadAwaiter(s, ring->bgid(), BenchPbufRing::slab_bytes());
                if (!pr || pr->bytes == 0u) {
                    co_return pr ? cxx::Error::cancelled : pr.error();
                }
                const std::size_t to_copy = std::min(pr->bytes, msg_bytes - got);
                std::memcpy(buf + got, ring->buffer_ptr(pr->bid), to_copy);
                got += to_copy;
                ring->release_raw(pr->bid);
            }
        } else {
            auto rr = co_await s.async_read_exact(cxx::Span<std::byte>(buf, msg_bytes));
            if (!rr) {
                co_return rr.error();
            }
        }
        if (use_zc) {
            std::size_t off = 0u;
            while (off < msg_bytes) {
                auto wr = co_await async_write_zc(s, cxx::Span<const std::byte>(buf + off, msg_bytes - off));
                if (!wr || *wr == 0u) {
                    co_return wr ? cxx::Error::cancelled : wr.error();
                }
                off += *wr;
            }
        } else {
            auto wr = co_await s.async_write_all(cxx::Span<const std::byte>(buf, msg_bytes));
            if (!wr) {
                co_return wr.error();
            }
        }
    }
    co_return cxx::Status::ok();
}

cxx::coro::StatusTask client_ping(
    TcpStream& s, const std::byte* tx, std::byte* rx, std::size_t msg_bytes,
    int count, bool use_zc, std::vector<uint64_t>* lat_ns) noexcept {
    for (int i = 0; i < count; ++i) {
        const uint64_t t0 = slc_monotonic_now_ns();
        if (use_zc) {
            std::size_t off = 0u;
            while (off < msg_bytes) {
                auto wr = co_await async_write_zc(s, cxx::Span<const std::byte>(tx + off, msg_bytes - off));
                if (!wr || *wr == 0u) {
                    co_return wr ? cxx::Error::cancelled : wr.error();
                }
                off += *wr;
            }
        } else {
            auto wr = co_await s.async_write_all(cxx::Span<const std::byte>(tx, msg_bytes));
            if (!wr) {
                co_return wr.error();
            }
        }
        auto rr = co_await s.async_read_exact(cxx::Span<std::byte>(rx, msg_bytes));
        if (!rr) {
            co_return rr.error();
        }
        const uint64_t t1 = slc_monotonic_now_ns();
        if (lat_ns != nullptr) {
            (*lat_ns)[static_cast<std::size_t>(i)] = (t1 >= t0) ? (t1 - t0) : 0u;
        }
    }
    co_return cxx::Status::ok();
}

} // namespace

int main(int argc, char** argv) {
    const BenchArgs args = parse_args(argc, argv);

    NetLoopConfig cfg{};
    if (args.force_legacy) {
        cfg.uring_tuning.enable_single_issuer_defer = false;
        cfg.uring_tuning.enable_msg_ring_wake = false;
        cfg.uring_tuning.enable_fixed_files = false;
        cfg.uring_tuning.enable_accept_multishot = false;
        cfg.uring_tuning.enable_recv_multishot = false;
    }
    if (args.disable_multishot) {
        cfg.uring_tuning.enable_accept_multishot = false;
        cfg.uring_tuning.enable_recv_multishot = false;
    }

    NetLoop loop;
    if (!loop.init(cfg)) {
        std::fprintf(stderr, "NetLoop::init failed\n");
        return 1;
    }
    // Trigger deferred R_DISABLED ring enable & msg_ring probe on T_reactor before reading caps.
    if (!loop.poll_once(0)) {
        std::fprintf(stderr, "NetLoop initial poll_once failed\n");
        return 1;
    }

    const UringCapabilities caps = loop.reactor().uring_capabilities();
    const bool zc_active = args.use_zc && caps.is_io_uring;
    const bool pbuf_active = args.use_pbuf_ring && caps.is_io_uring && caps.has_pbuf_ring;

    static BenchPbufRing pbuf_ring;
    if (pbuf_active) {
        if (!pbuf_ring.register_with(loop.reactor(), 1u)) {
            std::fprintf(stderr, "register_pbuf_ring failed\n");
            return 1;
        }
    }
    if (zc_active) {
        ZeroCopyConfig zcfg{};
        zcfg.enable_send_zc = caps.has_send_zc;
        zcfg.send_zc_threshold_bytes = 512u;
        (void)loop.reactor().configure_zero_copy(zcfg);
    }

    auto listener = TcpListener::bind(loop, Endpoint::loopback_v4(0u));
    if (!listener) {
        std::fprintf(stderr, "TcpListener::bind failed\n");
        return 1;
    }
    auto ep = listener->local_endpoint();
    if (!ep) {
        return 1;
    }

    auto acc_t = accept_one(*listener);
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
        if (!loop.poll_once(10)) {
            return 1;
        }
    }
    auto srv = ah.promise().take_result();
    auto cli = ch.promise().take_result();
    ah.destroy();
    ch.destroy();
    if (!srv || !cli) {
        std::fprintf(stderr, "accept/connect failed\n");
        return 1;
    }

    std::vector<std::byte> srv_buf(args.msg_bytes, std::byte{0});
    std::vector<std::byte> cli_tx(args.msg_bytes, std::byte{0x42});
    std::vector<std::byte> cli_rx(args.msg_bytes, std::byte{0});
    std::vector<uint64_t> lats(static_cast<std::size_t>(args.messages), 0u);

    const uint64_t t_start = slc_monotonic_now_ns();
    auto st_t = server_echo(
        *srv, srv_buf.data(), args.msg_bytes, args.messages, zc_active,
        pbuf_ring.is_registered() ? &pbuf_ring : nullptr);
    auto ct_t = client_ping(
        *cli, cli_tx.data(), cli_rx.data(), args.msg_bytes, args.messages, zc_active, &lats);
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
        if (!loop.poll_once(10)) {
            return 1;
        }
    }
    const uint64_t t_end = slc_monotonic_now_ns();
    const cxx::Status sst = sh.promise().take_result();
    const cxx::Status cst = ch2.promise().take_result();
    sh.destroy();
    ch2.destroy();

    if (!sst || !cst) {
        std::fprintf(stderr, "bench failed: srv=%d cli=%d\n",
                     sst ? 0 : static_cast<int>(sst.error()),
                     cst ? 0 : static_cast<int>(cst.error()));
        return 1;
    }

    std::sort(lats.begin(), lats.end());
    const double elapsed_s = static_cast<double>(t_end - t_start) / 1e9;
    const double total_bytes_rt = static_cast<double>(args.messages) * static_cast<double>(args.msg_bytes) * 2.0;
    const double mb_s = (elapsed_s > 0.0) ? (total_bytes_rt / (1024.0 * 1024.0)) / elapsed_s : 0.0;
    const double msg_s = (elapsed_s > 0.0) ? (static_cast<double>(args.messages) / elapsed_s) : 0.0;
    const double p50_us = static_cast<double>(lats[lats.size() / 2u]) / 1000.0;
    const double p99_us = static_cast<double>(lats[(lats.size() * 99u) / 100u]) / 1000.0;
    const ZeroCopyStats zst = loop.reactor().zero_copy_stats();

    const bool is_modern = caps.has_single_issuer_defer || caps.has_msg_ring_wake || caps.has_fixed_files;
    char mode_buf[80]{};
    if (!caps.is_io_uring) {
        std::snprintf(mode_buf, sizeof(mode_buf), "epoll");
    } else {
        std::snprintf(mode_buf, sizeof(mode_buf), "io_uring(%s)%s%s%s",
                      is_modern ? "modern" : "legacy",
                      zc_active ? "+zc" : "",
                      pbuf_active ? "+pbuf" : "",
                      (caps.has_accept_multishot || caps.has_recv_multishot) ? "+mshot" : "");
    }
    std::printf(
        "BENCH mode=%s msgs=%d bytes=%zu elapsed_ms=%.2f msg_per_s=%.0f mb_per_s=%.2f p50_us=%.2f p99_us=%.2f "
        "caps(defer=%d msg_ring=%d fixed=%d/%u pbuf=%d send_zc=%d acc_ms=%d rcv_ms=%d) "
        "mshot(acc=%llu rcv=%llu enobufs=%llu)\n",
        mode_buf, args.messages, args.msg_bytes, elapsed_s * 1000.0, msg_s, mb_s, p50_us, p99_us,
        caps.has_single_issuer_defer ? 1 : 0,
        caps.has_msg_ring_wake ? 1 : 0,
        caps.has_fixed_files ? 1 : 0,
        caps.fixed_file_capacity,
        caps.has_pbuf_ring ? 1 : 0,
        caps.has_send_zc ? 1 : 0,
        caps.has_accept_multishot ? 1 : 0,
        caps.has_recv_multishot ? 1 : 0,
        static_cast<unsigned long long>(zst.multishot_accepts),
        static_cast<unsigned long long>(zst.multishot_recvs),
        static_cast<unsigned long long>(zst.pbuf_enobufs_rearms));

    if (pbuf_ring.is_registered()) {
        pbuf_ring.unregister();
    }
    (void)cli->close();
    (void)srv->close();
    (void)listener->close();
    (void)loop.shutdown();
    return 0;
}
