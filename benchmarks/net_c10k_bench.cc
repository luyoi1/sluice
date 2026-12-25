#include <sluice/net.hpp>

#include <algorithm>
#include <atomic>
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

struct BenchOpts {
    uint32_t requested_conns = 1000u;
    uint32_t msgs_per_conn = 20u;
    std::size_t payload_bytes = 4096u;
    bool disable_defer = false;
    bool force_legacy = false;
    bool smoke = false;
    bool json = false;
};

BenchOpts parse_args(int argc, char** argv) {
    BenchOpts opts{};
    for (int i = 1; i < argc; ++i) {
        if (std::strcmp(argv[i], "--smoke") == 0) {
            opts.smoke = true;
            opts.requested_conns = 32u;
            opts.msgs_per_conn = 8u;
            opts.payload_bytes = 1024u;
        } else if (std::strcmp(argv[i], "--json") == 0) {
            opts.json = true;
        } else if (std::strcmp(argv[i], "--disable-defer") == 0) {
            opts.disable_defer = true;
        } else if (std::strcmp(argv[i], "--legacy") == 0) {
            opts.force_legacy = true;
        } else if (std::strcmp(argv[i], "--conns") == 0 && (i + 1) < argc) {
            const unsigned long v = std::strtoul(argv[++i], nullptr, 10);
            opts.requested_conns = static_cast<uint32_t>(std::clamp<unsigned long>(v, 1UL, 20000UL));
        } else if ((std::strcmp(argv[i], "--msgs-per-conn") == 0 ||
                    std::strcmp(argv[i], "--messages") == 0) &&
                   (i + 1) < argc) {
            const unsigned long v = std::strtoul(argv[++i], nullptr, 10);
            opts.msgs_per_conn = static_cast<uint32_t>(std::max<unsigned long>(1UL, v));
        } else if ((std::strcmp(argv[i], "--payload-bytes") == 0 ||
                    std::strcmp(argv[i], "--bytes") == 0) &&
                   (i + 1) < argc) {
            const unsigned long long v = std::strtoull(argv[++i], nullptr, 10);
            opts.payload_bytes = static_cast<std::size_t>(std::max<unsigned long long>(64ULL, v));
        }
    }
    return opts;
}

struct RlimitInfo {
    uint64_t soft = 1024u;
    uint64_t hard = 1024u;
};

RlimitInfo raise_nofile_to_hard() noexcept {
    RlimitInfo info{};
    struct rlimit rl{};
    if (::getrlimit(RLIMIT_NOFILE, &rl) == 0) {
        if (rl.rlim_cur < rl.rlim_max) {
            struct rlimit desired = rl;
            desired.rlim_cur = rl.rlim_max;
            if (::setrlimit(RLIMIT_NOFILE, &desired) == 0) {
                rl.rlim_cur = rl.rlim_max;
            }
        }
        info.soft = static_cast<uint64_t>(rl.rlim_cur);
        info.hard = static_cast<uint64_t>(rl.rlim_max);
    }
    return info;
}

cxx::coro::StatusTask accept_many(
    TcpListener& listener, uint32_t target, std::vector<TcpStream>* out_srvs) noexcept {
    for (uint32_t i = 0u; i < target; ++i) {
        auto acc = co_await listener.async_accept();
        if (!acc) {
            co_return acc.error();
        }
        out_srvs->emplace_back(std::move(*acc));
    }
    co_return cxx::Status::ok();
}

cxx::coro::ExpectedTask<TcpStream> connect_one(NetLoop& loop, Endpoint ep) noexcept {
    co_return co_await TcpStream::async_connect(loop, ep);
}

cxx::coro::StatusTask server_echo(
    TcpStream& s, std::byte* buf, std::size_t payload_bytes, uint32_t msgs) noexcept {
    for (uint32_t m = 0u; m < msgs; ++m) {
        auto rr = co_await s.async_read_exact(cxx::Span<std::byte>(buf, payload_bytes));
        if (!rr) {
            co_return rr.error();
        }
        auto wr = co_await s.async_write_all(cxx::Span<const std::byte>(buf, payload_bytes));
        if (!wr) {
            co_return wr.error();
        }
    }
    co_return cxx::Status::ok();
}

cxx::coro::StatusTask client_echo(
    TcpStream& s, const std::byte* tx, std::byte* rx, std::size_t payload_bytes,
    uint32_t msgs, uint64_t* lat_out) noexcept {
    for (uint32_t m = 0u; m < msgs; ++m) {
        const uint64_t t0 = slc_monotonic_now_ns();
        auto wr = co_await s.async_write_all(cxx::Span<const std::byte>(tx, payload_bytes));
        if (!wr) {
            co_return wr.error();
        }
        auto rr = co_await s.async_read_exact(cxx::Span<std::byte>(rx, payload_bytes));
        if (!rr) {
            co_return rr.error();
        }
        const uint64_t t1 = slc_monotonic_now_ns();
        lat_out[m] = (t1 >= t0) ? (t1 - t0) : 0u;
    }
    co_return cxx::Status::ok();
}

} // namespace

int main(int argc, char** argv) {
    const BenchOpts opts = parse_args(argc, argv);
    const RlimitInfo rlim = raise_nofile_to_hard();

    // Each loopback connection consumes 2 FDs (server + client); reserve 256 FDs for reactor/listener/stdio.
    const uint32_t max_safe_conns = (rlim.soft > 288u)
        ? static_cast<uint32_t>(std::min<uint64_t>((rlim.soft - 256u) / 2u, 20000u))
        : 16u;
    const uint32_t effective_conns = std::min(opts.requested_conns, max_safe_conns);
    const bool capped_by_rlimit = (effective_conns < opts.requested_conns);

    NetLoopConfig cfg{};
    cfg.max_fds = std::max<uint32_t>(4096u, effective_conns * 2u + 256u);
    if (opts.force_legacy) {
        cfg.uring_tuning.enable_single_issuer_defer = false;
        cfg.uring_tuning.enable_msg_ring_wake = false;
        cfg.uring_tuning.enable_fixed_files = false;
        cfg.uring_tuning.enable_accept_multishot = false;
        cfg.uring_tuning.enable_recv_multishot = false;
    } else if (opts.disable_defer) {
        cfg.uring_tuning.enable_single_issuer_defer = false;
    }

    NetLoop loop;
    if (!loop.init(cfg)) {
        std::fprintf(stderr, "NetLoop::init failed (max_fds=%u)\n", cfg.max_fds);
        return 1;
    }
    if (!loop.poll_once(0)) {
        std::fprintf(stderr, "NetLoop initial poll_once failed\n");
        return 1;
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

    std::vector<TcpStream> srvs;
    std::vector<TcpStream> clis;
    srvs.reserve(effective_conns);
    clis.reserve(effective_conns);

    // Start single accept_many coroutine (exercises IORING_ACCEPT_MULTISHOT across all connections)
    // and connect clients in waves of 8 (< kMshotQueueCap/2 = 16) so multishot accept drains
    // continuously without saturating its bounded CQE buffer.
    auto acc_t = accept_many(*listener, effective_conns, &srvs);
    auto ah = cxx::coro::detail::TaskAccess::release_handle(acc_t);
    cxx::coro::detail::SyncWaitSignal asig{};
    ah.promise().bind_sync_wait(&asig);
    ah.resume();

    constexpr uint32_t kConnectWave = 8u;
    using ConnHandle = std::coroutine_handle<cxx::coro::ExpectedTask<TcpStream>::promise_type>;
    for (uint32_t base = 0u; base < effective_conns; base += kConnectWave) {
        const uint32_t wave = std::min(kConnectWave, effective_conns - base);
        const uint32_t target_srvs = base + wave;
        std::vector<ConnHandle> chs;
        chs.reserve(wave);
        auto csigs = std::make_unique<cxx::coro::detail::SyncWaitSignal[]>(wave);
        for (uint32_t i = 0u; i < wave; ++i) {
            auto ct = connect_one(loop, *ep);
            auto ch = cxx::coro::detail::TaskAccess::release_handle(ct);
            ch.promise().bind_sync_wait(&csigs[i]);
            chs.push_back(ch);
        }
        for (uint32_t i = 0u; i < wave; ++i) {
            chs[i].resume();
        }
        for (;;) {
            bool wave_done = (srvs.size() >= target_srvs);
            if (wave_done) {
                for (uint32_t i = 0u; i < wave; ++i) {
                    if (csigs[i].done.load(std::memory_order_acquire) == 0u) {
                        wave_done = false;
                        break;
                    }
                }
            }
            if (wave_done) {
                break;
            }
            if (!loop.poll_once(10)) {
                for (uint32_t i = 0u; i < wave; ++i) chs[i].destroy();
                ah.destroy();
                return 1;
            }
        }
        for (uint32_t i = 0u; i < wave; ++i) {
            auto res = chs[i].promise().take_result();
            chs[i].destroy();
            if (!res) {
                std::fprintf(stderr, "connect failed at conn %u (err=%d)\n",
                             base + i, static_cast<int>(res.error()));
                ah.destroy();
                return 1;
            }
            clis.emplace_back(std::move(*res));
        }
    }

    while (asig.done.load(std::memory_order_acquire) == 0u) {
        if (!loop.poll_once(10)) {
            ah.destroy();
            return 1;
        }
    }
    const cxx::Status acc_st = ah.promise().take_result();
    ah.destroy();
    if (!acc_st || srvs.size() != effective_conns || clis.size() != effective_conns) {
        std::fprintf(stderr, "accept_many failed: st=%d srvs=%zu clis=%zu\n",
                     acc_st ? 0 : static_cast<int>(acc_st.error()), srvs.size(), clis.size());
        return 1;
    }

    const std::size_t nconns = static_cast<std::size_t>(effective_conns);
    const std::size_t total_msgs = nconns * static_cast<std::size_t>(opts.msgs_per_conn);
    std::vector<std::byte> shared_tx(opts.payload_bytes, std::byte{0x5A});
    std::vector<std::byte> srv_bufs(nconns * opts.payload_bytes, std::byte{0});
    std::vector<std::byte> cli_rxs(nconns * opts.payload_bytes, std::byte{0});
    std::vector<uint64_t> all_lats(total_msgs, 0u);

    using StatusHandle = std::coroutine_handle<cxx::coro::StatusTask::promise_type>;
    std::vector<StatusHandle> shs;
    std::vector<StatusHandle> chs;
    shs.reserve(nconns);
    chs.reserve(nconns);
    auto ssigs = std::make_unique<cxx::coro::detail::SyncWaitSignal[]>(nconns);
    auto csigs = std::make_unique<cxx::coro::detail::SyncWaitSignal[]>(nconns);

    for (std::size_t c = 0u; c < nconns; ++c) {
        auto st = server_echo(
            srvs[c], srv_bufs.data() + c * opts.payload_bytes,
            opts.payload_bytes, opts.msgs_per_conn);
        auto ct = client_echo(
            clis[c], shared_tx.data(), cli_rxs.data() + c * opts.payload_bytes,
            opts.payload_bytes, opts.msgs_per_conn,
            all_lats.data() + c * static_cast<std::size_t>(opts.msgs_per_conn));
        auto sh = cxx::coro::detail::TaskAccess::release_handle(st);
        auto ch = cxx::coro::detail::TaskAccess::release_handle(ct);
        sh.promise().bind_sync_wait(&ssigs[c]);
        ch.promise().bind_sync_wait(&csigs[c]);
        shs.push_back(sh);
        chs.push_back(ch);
    }

    const uint64_t t_start = slc_monotonic_now_ns();
    for (std::size_t c = 0u; c < nconns; ++c) {
        shs[c].resume();
        chs[c].resume();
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
        if (!loop.poll_once(10)) {
            for (std::size_t c = 0u; c < nconns; ++c) {
                shs[c].destroy();
                chs[c].destroy();
            }
            return 1;
        }
    }
    const uint64_t t_end = slc_monotonic_now_ns();

    bool all_ok = true;
    for (std::size_t c = 0u; c < nconns; ++c) {
        const cxx::Status sst = shs[c].promise().take_result();
        const cxx::Status cst = chs[c].promise().take_result();
        shs[c].destroy();
        chs[c].destroy();
        if (!sst || !cst) {
            std::fprintf(stderr, "echo failed at conn %zu: srv=%d cli=%d\n",
                         c,
                         sst ? 0 : static_cast<int>(sst.error()),
                         cst ? 0 : static_cast<int>(cst.error()));
            all_ok = false;
        }
    }
    if (!all_ok) {
        return 1;
    }

    std::sort(all_lats.begin(), all_lats.end());
    const double elapsed_s = static_cast<double>(t_end - t_start) / 1e9;
    const double total_bytes_rt = static_cast<double>(total_msgs) * static_cast<double>(opts.payload_bytes) * 2.0;
    const double mb_s = (elapsed_s > 0.0) ? (total_bytes_rt / (1024.0 * 1024.0)) / elapsed_s : 0.0;
    const double msg_s = (elapsed_s > 0.0) ? (static_cast<double>(total_msgs) / elapsed_s) : 0.0;
    const double p50_us = static_cast<double>(all_lats[all_lats.size() / 2u]) / 1000.0;
    const double p95_us = static_cast<double>(all_lats[(all_lats.size() * 95u) / 100u]) / 1000.0;
    const double p99_us = static_cast<double>(all_lats[(all_lats.size() * 99u) / 100u]) / 1000.0;
    const double p999_us = static_cast<double>(all_lats[(all_lats.size() * 999u) / 1000u]) / 1000.0;

    const UringCapabilities caps = loop.reactor().uring_capabilities();
    const ZeroCopyStats zst = loop.reactor().zero_copy_stats();
    const bool is_modern = caps.has_single_issuer_defer || caps.has_msg_ring_wake || caps.has_fixed_files;
    char mode_buf[80]{};
    if (!caps.is_io_uring) {
        std::snprintf(mode_buf, sizeof(mode_buf), "epoll");
    } else {
        std::snprintf(mode_buf, sizeof(mode_buf), "io_uring(%s)%s",
                      is_modern ? "modern" : "legacy",
                      opts.disable_defer ? "-no-defer" : "");
    }

    if (opts.json) {
        std::printf(
            "{\"mode\":\"%s\",\"requested_conns\":%u,\"effective_conns\":%u,"
            "\"capped_by_rlimit\":%s,\"rlimit_nofile_soft\":%llu,\"rlimit_nofile_hard\":%llu,"
            "\"msgs_per_conn\":%u,\"total_msgs\":%zu,\"payload_bytes\":%zu,"
            "\"elapsed_ms\":%.3f,\"msg_per_s\":%.1f,\"mb_per_s\":%.2f,"
            "\"p50_us\":%.2f,\"p95_us\":%.2f,\"p99_us\":%.2f,\"p999_us\":%.2f,"
            "\"caps\":{\"is_io_uring\":%d,\"defer\":%d,\"msg_ring\":%d,\"fixed\":%d,"
            "\"fixed_cap\":%u,\"acc_ms\":%d,\"rcv_ms\":%d,\"registered_ring_fd\":%d},"
            "\"mshot\":{\"acc\":%llu,\"rcv\":%llu,\"enobufs\":%llu}}\n",
            mode_buf, opts.requested_conns, effective_conns,
            capped_by_rlimit ? "true" : "false",
            static_cast<unsigned long long>(rlim.soft),
            static_cast<unsigned long long>(rlim.hard),
            opts.msgs_per_conn, total_msgs, opts.payload_bytes,
            elapsed_s * 1000.0, msg_s, mb_s,
            p50_us, p95_us, p99_us, p999_us,
            caps.is_io_uring ? 1 : 0,
            caps.has_single_issuer_defer ? 1 : 0,
            caps.has_msg_ring_wake ? 1 : 0,
            caps.has_fixed_files ? 1 : 0,
            caps.fixed_file_capacity,
            caps.has_accept_multishot ? 1 : 0,
            caps.has_recv_multishot ? 1 : 0,
            caps.has_registered_ring_fd ? 1 : 0,
            static_cast<unsigned long long>(zst.multishot_accepts),
            static_cast<unsigned long long>(zst.multishot_recvs),
            static_cast<unsigned long long>(zst.pbuf_enobufs_rearms));
    } else {
        std::printf(
            "C10K mode=%s conns=%u/%u rlimit=%llu/%llu msgs=%zu bytes=%zu elapsed_ms=%.2f "
            "msg_per_s=%.0f mb_per_s=%.2f p50=%.2fus p99=%.2fus p999=%.2fus "
            "caps(defer=%d fixed=%d/%u acc_ms=%d reg_ring=%d) mshot_acc=%llu\n",
            mode_buf, effective_conns, opts.requested_conns,
            static_cast<unsigned long long>(rlim.soft),
            static_cast<unsigned long long>(rlim.hard),
            total_msgs, opts.payload_bytes, elapsed_s * 1000.0,
            msg_s, mb_s, p50_us, p99_us, p999_us,
            caps.has_single_issuer_defer ? 1 : 0,
            caps.has_fixed_files ? 1 : 0,
            caps.fixed_file_capacity,
            caps.has_accept_multishot ? 1 : 0,
            caps.has_registered_ring_fd ? 1 : 0,
            static_cast<unsigned long long>(zst.multishot_accepts));
    }

    for (std::size_t c = 0u; c < nconns; ++c) {
        (void)clis[c].close();
        (void)srvs[c].close();
    }
    (void)listener->close();
    (void)loop.shutdown();
    return 0;
}
