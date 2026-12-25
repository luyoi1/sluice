#include <sluice/ipc.hpp>
#include <sluice/sluice_c.h>

#include <algorithm>
#include <cerrno>
#include <cstdint>
#include <cstdio>
#include <cstdlib>
#include <cstring>
#include <sstream>
#include <string>
#include <sys/socket.h>
#include <sys/wait.h>
#include <unistd.h>
#include <vector>

namespace {

using namespace sluice::ipc;

bool write_all_fd(int fd, const uint8_t* buf, std::size_t n) noexcept {
    std::size_t off = 0u;
    while (off < n) {
        const ssize_t w = ::write(fd, buf + off, n - off);
        if (w > 0) {
            off += static_cast<std::size_t>(w);
            continue;
        }
        if (w < 0 && errno == EINTR) {
            continue;
        }
        return false;
    }
    return true;
}

bool read_all_fd(int fd, uint8_t* buf, std::size_t n) noexcept {
    std::size_t off = 0u;
    while (off < n) {
        const ssize_t r = ::read(fd, buf + off, n - off);
        if (r > 0) {
            off += static_cast<std::size_t>(r);
            continue;
        }
        if (r < 0 && errno == EINTR) {
            continue;
        }
        return false;
    }
    return true;
}

struct StreamResult {
    std::string transport;
    uint32_t payload_bytes = 0u;
    uint32_t frames = 0u;
    double elapsed_ms = 0.0;
    double mops = 0.0;
    double gib_s = 0.0;
    bool ok = false;
};

struct RttResult {
    std::string transport;
    uint32_t payload_bytes = 0u;
    uint32_t iters = 0u;
    double p50_ns = 0.0;
    double p99_ns = 0.0;
    double p999_ns = 0.0;
    bool ok = false;
};

StreamResult bench_shm_stream(uint32_t payload_bytes, uint32_t frames) {
    StreamResult res{};
    res.transport = "sluice_shm_ring_cpp";
    res.payload_bytes = payload_bytes;
    res.frames = frames;

    constexpr uint64_t kCap = 1ULL << 20; // 1 MiB
    auto reg_res = ShmRegion::create_anonymous(static_cast<std::size_t>(ShmRing::required_bytes(kCap)));
    if (!reg_res) return res;
    auto reg = std::move(*reg_res);

    IpcConfig cfg{};
    cfg.data_capacity = kCap;
    cfg.enable_shared_futex = true;
    auto prod_res = ShmRing::init(reg, cfg);
    if (!prod_res) return res;
    auto prod = std::move(*prod_res);

    int sync_pipe[2]{-1, -1};
    if (::pipe(sync_pipe) != 0) return res;

    std::fflush(stdout);
    std::fflush(stderr);
    const pid_t pid = ::fork();
    if (pid < 0) {
        ::close(sync_pipe[0]);
        ::close(sync_pipe[1]);
        return res;
    }
    if (pid == 0) {
        ::close(sync_pipe[0]);
        auto cons_res = ShmRing::attach(reg);
        if (!cons_res) {
            ::close(sync_pipe[1]);
            ::_exit(2);
        }
        auto cons = std::move(*cons_res);
        uint8_t ready_b = 1u;
        (void)write_all_fd(sync_pipe[1], &ready_b, 1u);
        ::close(sync_pipe[1]);

        uint32_t got = 0u;
        while (got < frames) {
            auto fv = cons.try_peek();
            if (!fv) {
                continue;
            }
            cons.consume(*fv);
            ++got;
        }
        ::_exit(0);
    }

    ::close(sync_pipe[1]);
    uint8_t ready_b = 0u;
    const bool synced = read_all_fd(sync_pipe[0], &ready_b, 1u);
    ::close(sync_pipe[0]);
    if (!synced) {
        int st = 0;
        (void)::waitpid(pid, &st, 0);
        return res;
    }

    const uint64_t t0 = slc_monotonic_now_ns();
    for (uint32_t i = 0u; i < frames; ++i) {
        for (;;) {
            auto r = prod.try_reserve(payload_bytes);
            if (r) {
                if (payload_bytes >= sizeof(uint64_t)) {
                    const uint64_t v = static_cast<uint64_t>(i);
                    std::memcpy(r->payload.data(), &v, sizeof(v));
                }
                prod.commit(*r);
                break;
            }
        }
    }
    int status = 0;
    const bool waited = (::waitpid(pid, &status, 0) == pid) && WIFEXITED(status) && (WEXITSTATUS(status) == 0);
    const uint64_t t1 = slc_monotonic_now_ns();

    const double secs = std::max(1e-9, static_cast<double>(t1 - t0) / 1e9);
    res.elapsed_ms = secs * 1000.0;
    res.mops = (static_cast<double>(frames) / secs) / 1e6;
    res.gib_s = (static_cast<double>(frames) * static_cast<double>(payload_bytes)) / secs / (1024.0 * 1024.0 * 1024.0);
    res.ok = waited;
    return res;
}

StreamResult bench_fd_stream(const char* name, bool use_uds, uint32_t payload_bytes, uint32_t frames) {
    StreamResult res{};
    res.transport = name;
    res.payload_bytes = payload_bytes;
    res.frames = frames;

    int fds[2]{-1, -1};
    const int rc = use_uds ? ::socketpair(AF_UNIX, SOCK_STREAM, 0, fds) : ::pipe(fds);
    if (rc != 0) return res;

    std::fflush(stdout);
    std::fflush(stderr);
    const pid_t pid = ::fork();
    if (pid < 0) {
        ::close(fds[0]);
        ::close(fds[1]);
        return res;
    }
    if (pid == 0) {
        ::close(fds[1]);
        std::vector<uint8_t> buf(payload_bytes, 0u);
        for (uint32_t i = 0u; i < frames; ++i) {
            if (!read_all_fd(fds[0], buf.data(), payload_bytes)) {
                ::close(fds[0]);
                ::_exit(2);
            }
        }
        ::close(fds[0]);
        ::_exit(0);
    }

    ::close(fds[0]);
    std::vector<uint8_t> tx(payload_bytes, 0x33u);
    const uint64_t t0 = slc_monotonic_now_ns();
    bool write_ok = true;
    for (uint32_t i = 0u; i < frames; ++i) {
        if (payload_bytes >= sizeof(uint64_t)) {
            const uint64_t v = static_cast<uint64_t>(i);
            std::memcpy(tx.data(), &v, sizeof(v));
        }
        if (!write_all_fd(fds[1], tx.data(), payload_bytes)) {
            write_ok = false;
            break;
        }
    }
    ::close(fds[1]);
    int status = 0;
    const bool waited = (::waitpid(pid, &status, 0) == pid) && WIFEXITED(status) && (WEXITSTATUS(status) == 0);
    const uint64_t t1 = slc_monotonic_now_ns();

    const double secs = std::max(1e-9, static_cast<double>(t1 - t0) / 1e9);
    res.elapsed_ms = secs * 1000.0;
    res.mops = (static_cast<double>(frames) / secs) / 1e6;
    res.gib_s = (static_cast<double>(frames) * static_cast<double>(payload_bytes)) / secs / (1024.0 * 1024.0 * 1024.0);
    res.ok = write_ok && waited;
    return res;
}

RttResult bench_shm_rtt(uint32_t payload_bytes, uint32_t iters) {
    RttResult res{};
    res.transport = "sluice_shm_ring_cpp";
    res.payload_bytes = payload_bytes;
    res.iters = iters;

    constexpr uint64_t kCap = 262144u;
    const std::size_t reg_bytes = static_cast<std::size_t>(ShmRing::required_bytes(kCap));
    auto reg_ab_r = ShmRegion::create_anonymous(reg_bytes);
    auto reg_ba_r = ShmRegion::create_anonymous(reg_bytes);
    if (!reg_ab_r || !reg_ba_r) return res;
    auto reg_ab = std::move(*reg_ab_r);
    auto reg_ba = std::move(*reg_ba_r);

    IpcConfig cfg{};
    cfg.data_capacity = kCap;
    cfg.enable_shared_futex = true;
    auto ab_prod_r = ShmRing::init(reg_ab, cfg);
    auto ba_prod_r = ShmRing::init(reg_ba, cfg);
    if (!ab_prod_r || !ba_prod_r) return res;
    auto ab_prod = std::move(*ab_prod_r);
    auto ba_cons_r = ShmRing::attach(reg_ba);
    if (!ba_cons_r) return res;
    auto ba_cons = std::move(*ba_cons_r);

    int sync_pipe[2]{-1, -1};
    if (::pipe(sync_pipe) != 0) return res;

    std::fflush(stdout);
    std::fflush(stderr);
    const pid_t pid = ::fork();
    if (pid < 0) {
        ::close(sync_pipe[0]);
        ::close(sync_pipe[1]);
        return res;
    }
    if (pid == 0) {
        ::close(sync_pipe[0]);
        auto ab_cons_r = ShmRing::attach(reg_ab);
        if (!ab_cons_r) {
            ::close(sync_pipe[1]);
            ::_exit(2);
        }
        auto ab_cons = std::move(*ab_cons_r);
        auto ba_prod = std::move(*ba_prod_r);
        uint8_t ready_b = 1u;
        (void)write_all_fd(sync_pipe[1], &ready_b, 1u);
        ::close(sync_pipe[1]);

        for (uint32_t i = 0u; i < iters; ++i) {
            for (;;) {
                auto fv = ab_cons.try_peek();
                if (fv) {
                    ab_cons.consume(*fv);
                    break;
                }
            }
            for (;;) {
                auto r = ba_prod.try_reserve(payload_bytes);
                if (r) {
                    ba_prod.commit(*r);
                    break;
                }
            }
        }
        ::_exit(0);
    }

    ::close(sync_pipe[1]);
    uint8_t ready_b = 0u;
    const bool synced = read_all_fd(sync_pipe[0], &ready_b, 1u);
    ::close(sync_pipe[0]);
    if (!synced) {
        int st = 0;
        (void)::waitpid(pid, &st, 0);
        return res;
    }

    std::vector<uint64_t> rtts(iters, 0u);
    for (uint32_t i = 0u; i < iters; ++i) {
        const uint64_t t0 = slc_monotonic_now_ns();
        for (;;) {
            auto r = ab_prod.try_reserve(payload_bytes);
            if (r) {
                ab_prod.commit(*r);
                break;
            }
        }
        for (;;) {
            auto fv = ba_cons.try_peek();
            if (fv) {
                ba_cons.consume(*fv);
                break;
            }
        }
        const uint64_t t1 = slc_monotonic_now_ns();
        rtts[i] = (t1 >= t0) ? (t1 - t0) : 0u;
    }

    int status = 0;
    const bool waited = (::waitpid(pid, &status, 0) == pid) && WIFEXITED(status) && (WEXITSTATUS(status) == 0);
    std::sort(rtts.begin(), rtts.end());
    res.p50_ns = static_cast<double>(rtts[rtts.size() / 2u]);
    res.p99_ns = static_cast<double>(rtts[(rtts.size() * 99u) / 100u]);
    res.p999_ns = static_cast<double>(rtts[(rtts.size() * 999u) / 1000u]);
    res.ok = waited;
    return res;
}

RttResult bench_fd_rtt(const char* name, bool use_uds, uint32_t payload_bytes, uint32_t iters) {
    RttResult res{};
    res.transport = name;
    res.payload_bytes = payload_bytes;
    res.iters = iters;

    int ab[2]{-1, -1};
    int ba[2]{-1, -1};
    if (use_uds) {
        if (::socketpair(AF_UNIX, SOCK_STREAM, 0, ab) != 0) return res;
    } else {
        if (::pipe(ab) != 0 || ::pipe(ba) != 0) {
            if (ab[0] >= 0) { ::close(ab[0]); ::close(ab[1]); }
            return res;
        }
    }

    std::fflush(stdout);
    std::fflush(stderr);
    const pid_t pid = ::fork();
    if (pid < 0) {
        ::close(ab[0]);
        ::close(ab[1]);
        if (!use_uds) { ::close(ba[0]); ::close(ba[1]); }
        return res;
    }
    if (pid == 0) {
        const int rfd = use_uds ? ab[0] : ab[0];
        const int wfd = use_uds ? ab[0] : ba[1];
        ::close(ab[1]);
        if (!use_uds) ::close(ba[0]);
        std::vector<uint8_t> buf(payload_bytes, 0u);
        for (uint32_t i = 0u; i < iters; ++i) {
            if (!read_all_fd(rfd, buf.data(), payload_bytes) ||
                !write_all_fd(wfd, buf.data(), payload_bytes)) {
                ::_exit(2);
            }
        }
        ::close(rfd);
        if (!use_uds) ::close(wfd);
        ::_exit(0);
    }

    const int wfd = ab[1];
    const int rfd = use_uds ? ab[1] : ba[0];
    ::close(ab[0]);
    if (!use_uds) ::close(ba[1]);

    std::vector<uint8_t> tx(payload_bytes, 0x44u);
    std::vector<uint8_t> rx(payload_bytes, 0u);
    std::vector<uint64_t> rtts(iters, 0u);
    bool io_ok = true;
    for (uint32_t i = 0u; i < iters; ++i) {
        const uint64_t t0 = slc_monotonic_now_ns();
        if (!write_all_fd(wfd, tx.data(), payload_bytes) ||
            !read_all_fd(rfd, rx.data(), payload_bytes)) {
            io_ok = false;
            break;
        }
        const uint64_t t1 = slc_monotonic_now_ns();
        rtts[i] = (t1 >= t0) ? (t1 - t0) : 0u;
    }
    ::close(wfd);
    if (!use_uds) ::close(rfd);

    int status = 0;
    const bool waited = (::waitpid(pid, &status, 0) == pid) && WIFEXITED(status) && (WEXITSTATUS(status) == 0);
    std::sort(rtts.begin(), rtts.end());
    res.p50_ns = static_cast<double>(rtts[rtts.size() / 2u]);
    res.p99_ns = static_cast<double>(rtts[(rtts.size() * 99u) / 100u]);
    res.p999_ns = static_cast<double>(rtts[(rtts.size() * 999u) / 1000u]);
    res.ok = io_ok && waited;
    return res;
}

} // namespace

int main(int argc, char** argv) {
    bool smoke = false;
    bool json = false;
    for (int i = 1; i < argc; ++i) {
        if (std::strcmp(argv[i], "--smoke") == 0) {
            smoke = true;
        } else if (std::strcmp(argv[i], "--json") == 0) {
            json = true;
        }
    }

    const uint32_t n64 = smoke ? 10000u : 200000u;
    const uint32_t n4k = smoke ? 2000u : 50000u;
    const uint32_t n64k = smoke ? 500u : 10000u;
    const uint32_t rtt64 = smoke ? 1000u : 20000u;
    const uint32_t rtt4k = smoke ? 500u : 10000u;

    std::vector<StreamResult> streams;
    streams.push_back(bench_shm_stream(64u, n64));
    streams.push_back(bench_fd_stream("posix_pipe", false, 64u, n64));
    streams.push_back(bench_fd_stream("unix_uds", true, 64u, n64));

    streams.push_back(bench_shm_stream(4096u, n4k));
    streams.push_back(bench_fd_stream("posix_pipe", false, 4096u, n4k));
    streams.push_back(bench_fd_stream("unix_uds", true, 4096u, n4k));

    streams.push_back(bench_shm_stream(65536u, n64k));
    streams.push_back(bench_fd_stream("posix_pipe", false, 65536u, n64k));
    streams.push_back(bench_fd_stream("unix_uds", true, 65536u, n64k));

    std::vector<RttResult> rtts;
    rtts.push_back(bench_shm_rtt(64u, rtt64));
    rtts.push_back(bench_fd_rtt("posix_pipe", false, 64u, rtt64));
    rtts.push_back(bench_fd_rtt("unix_uds", true, 64u, rtt64));

    rtts.push_back(bench_shm_rtt(4096u, rtt4k));
    rtts.push_back(bench_fd_rtt("posix_pipe", false, 4096u, rtt4k));
    rtts.push_back(bench_fd_rtt("unix_uds", true, 4096u, rtt4k));

    bool all_ok = true;
    for (const auto& s : streams) {
        if (!s.ok) all_ok = false;
    }
    for (const auto& r : rtts) {
        if (!r.ok) all_ok = false;
    }

    if (json) {
        std::printf("{\"smoke\":%s,\"all_ok\":%s,\"stream\":[",
                    smoke ? "true" : "false", all_ok ? "true" : "false");
        for (std::size_t i = 0u; i < streams.size(); ++i) {
            const auto& s = streams[i];
            if (i > 0u) std::printf(",");
            std::printf(
                "{\"transport\":\"%s\",\"payload_bytes\":%u,\"frames\":%u,"
                "\"elapsed_ms\":%.3f,\"mops\":%.4f,\"gib_s\":%.3f,\"ok\":%s}",
                s.transport.c_str(), s.payload_bytes, s.frames,
                s.elapsed_ms, s.mops, s.gib_s, s.ok ? "true" : "false");
        }
        std::printf("],\"rtt\":[");
        for (std::size_t i = 0u; i < rtts.size(); ++i) {
            const auto& r = rtts[i];
            if (i > 0u) std::printf(",");
            std::printf(
                "{\"transport\":\"%s\",\"payload_bytes\":%u,\"iters\":%u,"
                "\"p50_ns\":%.1f,\"p99_ns\":%.1f,\"p999_ns\":%.1f,\"ok\":%s}",
                r.transport.c_str(), r.payload_bytes, r.iters,
                r.p50_ns, r.p99_ns, r.p999_ns, r.ok ? "true" : "false");
        }
        std::printf("]}\n");
    } else {
        for (const auto& s : streams) {
            std::printf("STREAM %-22s payload=%6u B frames=%7u mops=%.4f gib_s=%.3f ok=%d\n",
                        s.transport.c_str(), s.payload_bytes, s.frames, s.mops, s.gib_s, s.ok ? 1 : 0);
        }
        for (const auto& r : rtts) {
            std::printf("RTT    %-22s payload=%6u B iters=%6u p50=%.0fns p99=%.0fns p999=%.0fns ok=%d\n",
                        r.transport.c_str(), r.payload_bytes, r.iters, r.p50_ns, r.p99_ns, r.p999_ns, r.ok ? 1 : 0);
        }
    }
    return all_ok ? 0 : 1;
}
