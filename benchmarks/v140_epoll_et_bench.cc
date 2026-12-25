#include <sluice/net.hpp>
#include <sluice/sluice_c.h>

#include <algorithm>
#include <cstddef>
#include <cstdint>
#include <cstdio>
#include <cstdlib>
#include <cstring>
#include <memory>
#include <utility>
#include <vector>

namespace {

using namespace sluice;
using namespace sluice::net;

struct BenchArgs {
    bool smoke = false;
    bool json = false;
    bool check_gates = false;
    int conns = 32;
    int rounds = 500;
    std::size_t msg_bytes = 64u;
};

BenchArgs parse_args(int argc, char** argv) noexcept {
    BenchArgs args{};
    for (int i = 1; i < argc; ++i) {
        if (std::strcmp(argv[i], "--smoke") == 0) {
            args.smoke = true;
            args.conns = 4;
            args.rounds = 32;
        } else if (std::strcmp(argv[i], "--json") == 0) {
            args.json = true;
        } else if (std::strcmp(argv[i], "--check-gates") == 0) {
            args.check_gates = true;
        } else if (std::strcmp(argv[i], "--conns") == 0 && (i + 1) < argc) {
            args.conns = std::clamp(std::atoi(argv[++i]), 1, 256);
        } else if (std::strcmp(argv[i], "--rounds") == 0 && (i + 1) < argc) {
            args.rounds = std::max(1, std::atoi(argv[++i]));
        } else if (std::strcmp(argv[i], "--bytes") == 0 && (i + 1) < argc) {
            args.msg_bytes = static_cast<std::size_t>(std::max(16, std::atoi(argv[++i])));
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
    TcpStream& s, std::byte* buf, std::size_t msg_bytes, int rounds) noexcept {
    for (int i = 0; i < rounds; ++i) {
        auto r = co_await s.async_read_exact(cxx::Span<std::byte>(buf, msg_bytes));
        if (!r) {
            co_return r.error();
        }
        auto w = co_await s.async_write_all(cxx::Span<const std::byte>(buf, msg_bytes));
        if (!w) {
            co_return w.error();
        }
    }
    co_return cxx::Status::ok();
}

cxx::coro::StatusTask client_ping(
    TcpStream& s, const std::byte* tx, std::byte* rx, std::size_t msg_bytes,
    int rounds, std::vector<uint64_t>* lats_ns) noexcept {
    for (int i = 0; i < rounds; ++i) {
        const uint64_t t0 = slc_monotonic_now_ns();
        auto w = co_await s.async_write_all(cxx::Span<const std::byte>(tx, msg_bytes));
        if (!w) {
            co_return w.error();
        }
        auto r = co_await s.async_read_exact(cxx::Span<std::byte>(rx, msg_bytes));
        if (!r) {
            co_return r.error();
        }
        const uint64_t t1 = slc_monotonic_now_ns();
        if (lats_ns != nullptr) {
            (*lats_ns)[static_cast<std::size_t>(i)] = (t1 >= t0) ? (t1 - t0) : 0u;
        }
    }
    co_return cxx::Status::ok();
}

double pct_ns_to_us(const std::vector<uint64_t>& sorted_ns, double p) noexcept {
    if (sorted_ns.empty()) {
        return 0.0;
    }
    const std::size_t idx = std::min(
        sorted_ns.size() - 1u,
        static_cast<std::size_t>(p * static_cast<double>(sorted_ns.size() - 1u)));
    return static_cast<double>(sorted_ns[idx]) / 1000.0;
}

} // namespace

int main(int argc, char** argv) {
    const BenchArgs args = parse_args(argc, argv);

    NetLoop loop;
    if (!loop.init().has_value()) {
        std::fprintf(stderr, "NetLoop::init failed\n");
        return 1;
    }

    const bool is_epoll = (Reactor::backend_kind() == ReactorBackendKind::epoll);

    auto listener_exp = TcpListener::bind(loop, Endpoint::loopback_v4(0u));
    if (!listener_exp.has_value()) {
        std::fprintf(stderr, "TcpListener::bind failed\n");
        (void)loop.shutdown();
        return 1;
    }
    TcpListener listener = std::move(*listener_exp);
    auto ep = listener.local_endpoint();
    if (!ep.has_value()) {
        (void)listener.close();
        (void)loop.shutdown();
        return 1;
    }

    const std::size_t nconns = static_cast<std::size_t>(args.conns);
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
                return 1;
            }
        }
        auto srv = ah.promise().take_result();
        auto cli = ch.promise().take_result();
        ah.destroy();
        ch.destroy();
        if (!srv.has_value() || !cli.has_value()) {
            std::fprintf(stderr, "accept/connect failed at conn %zu\n", c);
            return 1;
        }
        srvs.emplace_back(std::move(*srv));
        clis.emplace_back(std::move(*cli));
    }

    auto st_before_exp = loop.stats();
    if (!st_before_exp.has_value()) {
        return 1;
    }
    const NetLoopStats st_before = *st_before_exp;

    std::vector<std::byte> shared_tx(args.msg_bytes, std::byte{0x5A});
    std::vector<std::vector<std::byte>> srv_bufs(nconns, std::vector<std::byte>(args.msg_bytes, std::byte{0}));
    std::vector<std::vector<std::byte>> cli_rxs(nconns, std::vector<std::byte>(args.msg_bytes, std::byte{0}));
    std::vector<std::vector<uint64_t>> lats(nconns, std::vector<uint64_t>(static_cast<std::size_t>(args.rounds), 0u));

    using StatusHandle = std::coroutine_handle<cxx::coro::StatusTask::promise_type>;
    std::vector<StatusHandle> shs;
    std::vector<StatusHandle> chs;
    shs.reserve(nconns);
    chs.reserve(nconns);
    auto ssigs = std::make_unique<cxx::coro::detail::SyncWaitSignal[]>(nconns);
    auto csigs = std::make_unique<cxx::coro::detail::SyncWaitSignal[]>(nconns);

    const uint64_t t0 = slc_monotonic_now_ns();
    for (std::size_t c = 0u; c < nconns; ++c) {
        auto st = server_echo(srvs[c], srv_bufs[c].data(), args.msg_bytes, args.rounds);
        auto ct = client_ping(clis[c], shared_tx.data(), cli_rxs[c].data(), args.msg_bytes, args.rounds, &lats[c]);
        auto sh = cxx::coro::detail::TaskAccess::release_handle(st);
        auto ch = cxx::coro::detail::TaskAccess::release_handle(ct);
        sh.promise().bind_sync_wait(&ssigs[c]);
        ch.promise().bind_sync_wait(&csigs[c]);
        shs.push_back(sh);
        chs.push_back(ch);
        sh.resume();
        ch.resume();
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
            return 1;
        }
    }
    const uint64_t t1 = slc_monotonic_now_ns();

    bool all_ok = true;
    for (std::size_t c = 0u; c < nconns; ++c) {
        const auto sr = shs[c].promise().take_result();
        const auto cr = chs[c].promise().take_result();
        shs[c].destroy();
        chs[c].destroy();
        if (!sr.has_value() || !cr.has_value()) {
            all_ok = false;
        }
    }

    auto st_after_exp = loop.stats();
    if (!st_after_exp.has_value() || !all_ok) {
        return 1;
    }
    const NetLoopStats st_after = *st_after_exp;

    for (std::size_t c = 0u; c < nconns; ++c) {
        (void)srvs[c].close();
        (void)clis[c].close();
    }
    (void)listener.close();
    (void)loop.shutdown();

    const uint64_t setup_epoll_ctl = st_before.epoll_ctl_calls;
    const uint64_t steady_epoll_ctl =
        (st_after.epoll_ctl_calls >= st_before.epoll_ctl_calls)
            ? (st_after.epoll_ctl_calls - st_before.epoll_ctl_calls)
            : 0u;
    const uint64_t total_epoll_ctl = st_after.epoll_ctl_calls;
    const uint64_t steady_events =
        (st_after.kevent_events_dispatched >= st_before.kevent_events_dispatched)
            ? (st_after.kevent_events_dispatched - st_before.kevent_events_dispatched)
            : 0u;
    const uint64_t total_round_trips = static_cast<uint64_t>(nconns) * static_cast<uint64_t>(args.rounds);
    // Conservative legacy EPOLLONESHOT baseline: each dispatched readiness event required 1 epoll_ctl(MOD) re-arm.
    const uint64_t legacy_steady_baseline = std::max<uint64_t>(steady_events, total_round_trips * 2u);
    const uint64_t legacy_total_baseline = setup_epoll_ctl + legacy_steady_baseline;

    const double steady_reduction_pct =
        (legacy_steady_baseline > 0u)
            ? (1.0 - static_cast<double>(steady_epoll_ctl) / static_cast<double>(legacy_steady_baseline)) * 100.0
            : 0.0;
    const double total_reduction_pct =
        (legacy_total_baseline > 0u)
            ? (1.0 - static_cast<double>(total_epoll_ctl) / static_cast<double>(legacy_total_baseline)) * 100.0
            : 0.0;

    std::vector<uint64_t> all_lats;
    all_lats.reserve(static_cast<std::size_t>(total_round_trips));
    for (const auto& v : lats) {
        all_lats.insert(all_lats.end(), v.begin(), v.end());
    }
    std::sort(all_lats.begin(), all_lats.end());

    const double secs = std::max(1e-9, static_cast<double>(t1 - t0) / 1e9);
    const double msg_per_s = static_cast<double>(total_round_trips) / secs;
    const double p50_us = pct_ns_to_us(all_lats, 0.50);
    const double p99_us = pct_ns_to_us(all_lats, 0.99);
    const bool pass_gate = (!is_epoll) || (steady_reduction_pct >= 90.0 && total_reduction_pct >= 90.0);

    if (args.json) {
        std::printf(
            "{\n"
            "  \"bench\": \"v140_epoll_et\",\n"
            "  \"backend\": \"%s\",\n"
            "  \"epoll_backend_active\": %s,\n"
            "  \"conns\": %d,\n"
            "  \"rounds_per_conn\": %d,\n"
            "  \"msg_bytes\": %zu,\n"
            "  \"total_round_trips\": %llu,\n"
            "  \"setup_epoll_ctl_calls\": %llu,\n"
            "  \"steady_epoll_ctl_calls\": %llu,\n"
            "  \"total_epoll_ctl_calls\": %llu,\n"
            "  \"steady_events_dispatched\": %llu,\n"
            "  \"legacy_oneshot_steady_baseline\": %llu,\n"
            "  \"legacy_oneshot_total_baseline\": %llu,\n"
            "  \"steady_reduction_pct\": %.3f,\n"
            "  \"total_reduction_pct\": %.3f,\n"
            "  \"pass_reduction_ge_90pct\": %s,\n"
            "  \"wall_ms\": %.3f,\n"
            "  \"round_trips_per_s\": %.1f,\n"
            "  \"rtt_p50_us\": %.3f,\n"
            "  \"rtt_p99_us\": %.3f\n"
            "}\n",
            Reactor::backend_name(),
            is_epoll ? "true" : "false",
            args.conns,
            args.rounds,
            args.msg_bytes,
            static_cast<unsigned long long>(total_round_trips),
            static_cast<unsigned long long>(setup_epoll_ctl),
            static_cast<unsigned long long>(steady_epoll_ctl),
            static_cast<unsigned long long>(total_epoll_ctl),
            static_cast<unsigned long long>(steady_events),
            static_cast<unsigned long long>(legacy_steady_baseline),
            static_cast<unsigned long long>(legacy_total_baseline),
            steady_reduction_pct,
            total_reduction_pct,
            pass_gate ? "true" : "false",
            secs * 1000.0,
            msg_per_s,
            p50_us,
            p99_us);
    } else {
        std::printf("v140_epoll_et_bench (backend=%s, conns=%d, rounds=%d, total_rt=%llu)\n",
                    Reactor::backend_name(), args.conns, args.rounds,
                    static_cast<unsigned long long>(total_round_trips));
        std::printf("  epoll_ctl_calls: setup=%llu, steady=%llu, total=%llu (legacy_oneshot_baseline=%llu)\n",
                    static_cast<unsigned long long>(setup_epoll_ctl),
                    static_cast<unsigned long long>(steady_epoll_ctl),
                    static_cast<unsigned long long>(total_epoll_ctl),
                    static_cast<unsigned long long>(legacy_total_baseline));
        std::printf("  reduction: steady=%.2f%%, total=%.2f%% (gate >=90%%: %s)\n",
                    steady_reduction_pct, total_reduction_pct, pass_gate ? "PASS" : "FAIL");
        std::printf("  throughput=%.1f rt/s, RTT P50=%.2f us, P99=%.2f us\n",
                    msg_per_s, p50_us, p99_us);
    }

    if (args.check_gates && is_epoll && !pass_gate) {
        return 2;
    }
    return 0;
}
