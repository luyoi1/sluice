#include <sluice/net.hpp>

#include <algorithm>
#include <cstddef>
#include <cstdint>
#include <cstdio>
#include <cstdlib>
#include <cstring>
#include <optional>
#include <sys/socket.h>
#include <unistd.h>
#include <vector>

namespace {

using namespace sluice;
using namespace sluice::net;

struct BenchArgs {
    bool smoke = false;
    uint32_t burst_ops = 256u;
    int rounds = 10;
};

BenchArgs parse_args(int argc, char** argv) noexcept {
    BenchArgs args{};
    for (int i = 1; i < argc; ++i) {
        if (std::strcmp(argv[i], "--smoke") == 0) {
            args.smoke = true;
            args.burst_ops = 32u;
            args.rounds = 1;
        } else if (std::strcmp(argv[i], "--burst") == 0 && (i + 1) < argc) {
            args.burst_ops = static_cast<uint32_t>(std::max(1, std::atoi(argv[++i])));
        } else if (std::strcmp(argv[i], "--rounds") == 0 && (i + 1) < argc) {
            args.rounds = std::max(1, std::atoi(argv[++i]));
        }
    }
    return args;
}

struct BenchSlot {
    int peer_fd = -1;
    uint32_t slot_idx = kInvalidSlot;
    uint32_t slot_gen = 0u;
    std::byte buf[64]{};
    IoOpNode op{};
    std::optional<cxx::coro::CancelSource> cancel_src{};
    bool completed = false;
};

void on_op_done(IoOpNode*, void* ctx) noexcept {
    auto* slot = static_cast<BenchSlot*>(ctx);
    if (slot != nullptr) {
        slot->completed = true;
    }
}

bool setup_sockets(Reactor& reactor, std::vector<BenchSlot>& slots) noexcept {
    for (auto& s : slots) {
        int sv[2] = {-1, -1};
        if (::socketpair(AF_UNIX, SOCK_STREAM | SOCK_NONBLOCK | SOCK_CLOEXEC, 0, sv) != 0) {
            return false;
        }
        s.peer_fd = sv[1];
        auto reg = reactor.register_fd(sv[0], false, s.slot_gen);
        if (!reg) {
            (void)::close(sv[0]);
            (void)::close(sv[1]);
            s.peer_fd = -1;
            return false;
        }
        s.slot_idx = *reg;
        s.completed = false;
    }
    return true;
}

void cleanup_peers(std::vector<BenchSlot>& slots) noexcept {
    for (auto& s : slots) {
        if (s.peer_fd >= 0) {
            (void)::close(s.peer_fd);
            s.peer_fd = -1;
        }
    }
}

void close_all_fds(Reactor& reactor, std::vector<BenchSlot>& slots) noexcept {
    for (auto& s : slots) {
        if (s.slot_idx != kInvalidSlot) {
            (void)reactor.close_fd(s.slot_idx, s.slot_gen);
            s.slot_idx = kInvalidSlot;
        }
    }
    (void)reactor.drain_local_ready_queue();
    cleanup_peers(slots);
}

bool arm_reads(Reactor& reactor, std::vector<BenchSlot>& slots, bool with_cancel_token) noexcept {
    for (auto& s : slots) {
        s.completed = false;
        s.op.reset_for_arm();
        s.op.kind = IoOpKind::read;
        s.op.buf_ptr = s.buf;
        s.op.buf_len = sizeof(s.buf);
        s.op.complete_fn = &on_op_done;
        s.op.complete_ctx = &s;
        if (with_cancel_token) {
            s.cancel_src.emplace();
            s.op.cancel_token = s.cancel_src->token();
        } else {
            s.op.cancel_token = {};
        }
        if (!reactor.arm_op(s.slot_idx, s.slot_gen, &s.op)) {
            return false;
        }
    }
    // Flush armed SQEs into the kernel ring.
    auto w = reactor.wait_and_dispatch(0);
    return w.has_value();
}

void drain_until_idle(Reactor& reactor) noexcept {
    while (reactor.active_ops() > 0u) {
        (void)reactor.drain_cancel_queue();
        (void)reactor.drain_local_ready_queue();
        if (reactor.active_ops() == 0u) {
            break;
        }
        (void)reactor.wait_and_dispatch(1);
        (void)reactor.drain_local_ready_queue();
    }
}

struct BurstResult {
    double cancel_drain_us = 0.0;
    double cancel_total_us = 0.0;
    double close_burst_us = 0.0;
    double suspend_burst_us = 0.0;
    double resume_burst_us = 0.0;
};

bool run_for_max_fds(uint32_t max_fds, uint32_t burst_ops, int rounds, BurstResult& out) noexcept {
    NetLoopConfig cfg{};
    cfg.max_fds = max_fds;
    Reactor reactor;
    if (!reactor.init(cfg)) {
        std::fprintf(stderr, "Reactor::init(max_fds=%u) failed\n", max_fds);
        return false;
    }

    std::vector<BenchSlot> slots(burst_ops);

    uint64_t cancel_drain_ns = 0u;
    uint64_t cancel_total_ns = 0u;
    uint64_t close_ns = 0u;
    uint64_t suspend_ns = 0u;
    uint64_t resume_ns = 0u;

    // 1. Cancel burst benchmark
    for (int r = 0; r < rounds; ++r) {
        if (!setup_sockets(reactor, slots) || !arm_reads(reactor, slots, /*with_cancel_token=*/true)) {
            close_all_fds(reactor, slots);
            (void)reactor.shutdown();
            return false;
        }
        for (auto& s : slots) {
            (void)s.cancel_src->request_cancel(cxx::Error::cancelled);
        }
        const uint64_t t0 = slc_monotonic_now_ns();
        (void)reactor.drain_cancel_queue();
        const uint64_t t1 = slc_monotonic_now_ns();
        drain_until_idle(reactor);
        const uint64_t t2 = slc_monotonic_now_ns();
        cancel_drain_ns += (t1 >= t0) ? (t1 - t0) : 0u;
        cancel_total_ns += (t2 >= t0) ? (t2 - t0) : 0u;
        close_all_fds(reactor, slots);
    }

    // 2. Close burst benchmark
    for (int r = 0; r < rounds; ++r) {
        if (!setup_sockets(reactor, slots) || !arm_reads(reactor, slots, /*with_cancel_token=*/false)) {
            close_all_fds(reactor, slots);
            (void)reactor.shutdown();
            return false;
        }
        const uint64_t t0 = slc_monotonic_now_ns();
        for (auto& s : slots) {
            (void)reactor.close_fd(s.slot_idx, s.slot_gen);
            s.slot_idx = kInvalidSlot;
        }
        (void)reactor.drain_local_ready_queue();
        const uint64_t t1 = slc_monotonic_now_ns();
        close_ns += (t1 >= t0) ? (t1 - t0) : 0u;
        cleanup_peers(slots);
    }

    // 3. Suspend + Resume read burst benchmark
    for (int r = 0; r < rounds; ++r) {
        if (!setup_sockets(reactor, slots) || !arm_reads(reactor, slots, /*with_cancel_token=*/false)) {
            close_all_fds(reactor, slots);
            (void)reactor.shutdown();
            return false;
        }
        const uint64_t ts0 = slc_monotonic_now_ns();
        for (auto& s : slots) {
            (void)reactor.suspend_read(s.slot_idx, s.slot_gen);
        }
        const uint64_t ts1 = slc_monotonic_now_ns();
        // Flush and reap suspend-cancel CQEs so resume_read takes the re-arm path.
        // Scale poll cap with burst_ops so custom --burst > 512 reaps all CQEs.
        const int max_reap_polls = static_cast<int>((burst_ops / 32u) + 16u);
        int quiet_polls = 0;
        for (int p = 0; p < max_reap_polls; ++p) {
            auto wd = reactor.wait_and_dispatch(0);
            if (!wd || *wd == 0u) {
                ++quiet_polls;
                if (quiet_polls >= 2) {
                    break;
                }
                (void)reactor.wait_and_dispatch(1);
            } else {
                quiet_polls = 0;
            }
        }
        const uint64_t tr0 = slc_monotonic_now_ns();
        for (auto& s : slots) {
            (void)reactor.resume_read(s.slot_idx, s.slot_gen);
        }
        const uint64_t tr1 = slc_monotonic_now_ns();
        suspend_ns += (ts1 >= ts0) ? (ts1 - ts0) : 0u;
        resume_ns += (tr1 >= tr0) ? (tr1 - tr0) : 0u;
        close_all_fds(reactor, slots);
    }

    const double div = static_cast<double>(rounds) * 1000.0;
    out.cancel_drain_us = static_cast<double>(cancel_drain_ns) / div;
    out.cancel_total_us = static_cast<double>(cancel_total_ns) / div;
    out.close_burst_us = static_cast<double>(close_ns) / div;
    out.suspend_burst_us = static_cast<double>(suspend_ns) / div;
    out.resume_burst_us = static_cast<double>(resume_ns) / div;

    (void)reactor.shutdown();
    return true;
}

} // namespace

int main(int argc, char** argv) {
    const BenchArgs args = parse_args(argc, argv);

    // Probe backend name
    const char* backend = "epoll";
    {
        Reactor probe;
        if (!probe.init()) {
            std::fprintf(stderr, "Reactor probe init failed\n");
            return 1;
        }
        if (probe.uring_capabilities().is_io_uring) {
            backend = "io_uring";
        }
        (void)probe.shutdown();
    }

    const uint32_t capacities[2] = {1024u, kMaxAllowedFds};
    for (uint32_t max_fds : capacities) {
        BurstResult res{};
        if (!run_for_max_fds(max_fds, args.burst_ops, args.rounds, res)) {
            std::fprintf(stderr, "Benchmark failed for max_fds=%u\n", max_fds);
            return 1;
        }
        const double ops = static_cast<double>(args.burst_ops);
        std::printf(
            "BURST_BENCH backend=%s max_fds=%u burst_ops=%u rounds=%d "
            "cancel_drain_us=%.1f (%.2f us/op) cancel_total_us=%.1f (%.2f us/op) "
            "close_burst_us=%.1f (%.2f us/op) "
            "suspend_us=%.1f (%.2f us/op) resume_us=%.1f (%.2f us/op)\n",
            backend, max_fds, args.burst_ops, args.rounds,
            res.cancel_drain_us, res.cancel_drain_us / ops,
            res.cancel_total_us, res.cancel_total_us / ops,
            res.close_burst_us, res.close_burst_us / ops,
            res.suspend_burst_us, res.suspend_burst_us / ops,
            res.resume_burst_us, res.resume_burst_us / ops);
    }
    return 0;
}
