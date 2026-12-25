#include <sluice/cxx.hpp>
#include <sluice/ipc.hpp>
#include <sluice/net.hpp>
#include <sluice/sluice_c.h>

#include <algorithm>
#include <atomic>
#include <cstddef>
#include <cstdint>
#include <cstdio>
#include <cstdlib>
#include <cstring>
#include <numeric>
#include <sched.h>
#include <thread>
#include <unistd.h>
#include <utility>
#include <vector>

namespace {

using namespace sluice::cxx;
using namespace sluice::ipc;
using namespace sluice::net;

void pin_current_to_cpu(int cpu_idx) noexcept {
    const long nprocs = ::sysconf(_SC_NPROCESSORS_ONLN);
    if (nprocs < 2 || cpu_idx < 0 || cpu_idx >= nprocs) {
        return;
    }
    cpu_set_t set;
    CPU_ZERO(&set);
    CPU_SET(cpu_idx, &set);
    (void)::sched_setaffinity(0, sizeof(set), &set);
}

constexpr std::size_t kNumRings = 64u;

struct BenchArgs {
    bool smoke = false;
    bool json = false;
    bool check_gates = false;
    std::size_t warmup = 128u;
    std::size_t samples = 1000u;
    uint32_t settle_us = 10u;
};

BenchArgs parse_args(int argc, char** argv) noexcept {
    BenchArgs args{};
    for (int i = 1; i < argc; ++i) {
        if (std::strcmp(argv[i], "--smoke") == 0) {
            args.smoke = true;
            args.warmup = 16u;
            args.samples = 64u;
            args.settle_us = 20u;
        } else if (std::strcmp(argv[i], "--json") == 0) {
            args.json = true;
        } else if (std::strcmp(argv[i], "--check-gates") == 0) {
            args.check_gates = true;
        } else if (std::strcmp(argv[i], "--samples") == 0 && (i + 1) < argc) {
            const int v = std::atoi(argv[++i]);
            if (v > 0) {
                args.samples = static_cast<std::size_t>(v);
            }
        } else if (std::strcmp(argv[i], "--warmup") == 0 && (i + 1) < argc) {
            const int v = std::atoi(argv[++i]);
            if (v >= 0) {
                args.warmup = static_cast<std::size_t>(v);
            }
        } else if (std::strcmp(argv[i], "--settle-us") == 0 && (i + 1) < argc) {
            const int v = std::atoi(argv[++i]);
            if (v >= 0) {
                args.settle_us = static_cast<uint32_t>(v);
            }
        }
    }
    return args;
}

struct WakePayload {
    uint64_t send_ns = 0u;
    uint64_t seq = 0u;
};

struct RingWaitSlot {
    IoOpNode op{};
    ShmRingNetBridge bridge{};
    std::atomic<uint32_t> wakes{0u};
    bool armed = false;

    static void on_complete(IoOpNode* /*op*/, void* ctx) noexcept {
        auto* self = static_cast<RingWaitSlot*>(ctx);
        self->armed = false;
        self->wakes.fetch_add(1u, std::memory_order_release);
    }
};

struct ModeResult {
    bool available = false;
    bool ok = false;
    uint32_t rings = static_cast<uint32_t>(kNumRings);
    uint32_t blocking_threads = 0u;
    uint32_t eventfds = 0u;
    std::size_t samples = 0u;
    uint64_t kernel_wakes = 0u;
    double p50_us = 0.0;
    double p99_us = 0.0;
    double p999_us = 0.0;
    double min_us = 0.0;
    double max_us = 0.0;
    double mean_us = 0.0;
};

double percentile_ns_to_us(const std::vector<uint64_t>& sorted_ns, double p) noexcept {
    if (sorted_ns.empty()) {
        return 0.0;
    }
    const double idx_f = p * static_cast<double>(sorted_ns.size() - 1u);
    const std::size_t idx = std::min(
        sorted_ns.size() - 1u,
        static_cast<std::size_t>(idx_f));
    return static_cast<double>(sorted_ns[idx]) / 1000.0;
}

ModeResult run_64ring_mode(bool use_uring_futex, const BenchArgs& args) noexcept {
    ModeResult out{};
    out.rings = static_cast<uint32_t>(kNumRings);
    out.blocking_threads = 0u;
    out.eventfds = use_uring_futex ? 0u : static_cast<uint32_t>(kNumRings);
    out.samples = args.samples;

    NetLoop loop;
    if (!loop.init().has_value()) {
        return out;
    }
    if (!loop.poll_once(0).has_value()) {
        (void)loop.shutdown();
        return out;
    }

    const UringCapabilities caps = loop.reactor().uring_capabilities();
    if (use_uring_futex && !caps.has_futex_wait) {
        out.available = false;
        out.ok = true;
        (void)loop.shutdown();
        return out;
    }
    out.available = true;

    constexpr uint64_t kRingCap = 4096u;
    const std::size_t req = static_cast<std::size_t>(ShmRing::required_bytes(kRingCap));

    ShmRegion regs[kNumRings];
    ShmRing prods[kNumRings];
    ShmRing conss[kNumRings];
    IpcWakeChannel wakes[kNumRings];
    uint32_t wake_slots[kNumRings]{};
    uint32_t wake_gens[kNumRings]{};
    RingWaitSlot wait_slots[kNumRings];

    IpcConfig cfg{};
    cfg.data_capacity = kRingCap;
    cfg.enable_shared_futex = use_uring_futex;
    cfg.enable_uring_futex = use_uring_futex;
    cfg.enable_eventfd_wake = !use_uring_futex;

    for (std::size_t i = 0u; i < kNumRings; ++i) {
        auto reg_exp = ShmRegion::create_anonymous(req, "slc_b64");
        if (!reg_exp.has_value()) {
            (void)loop.shutdown();
            return out;
        }
        regs[i] = std::move(*reg_exp);
        auto p_exp = ShmRing::init(regs[i], cfg);
        auto c_exp = ShmRing::attach(regs[i]);
        if (!p_exp.has_value() || !c_exp.has_value()) {
            (void)loop.shutdown();
            return out;
        }
        prods[i] = std::move(*p_exp);
        conss[i] = std::move(*c_exp);

        if (!use_uring_futex) {
            auto w_exp = IpcWakeChannel::create();
            if (!w_exp.has_value()) {
                (void)loop.shutdown();
                return out;
            }
            wakes[i] = std::move(*w_exp);
            if (!prods[i].set_wake_fds(wakes[i].write_fd(), wakes[i].read_fd()).has_value()) {
                (void)loop.shutdown();
                return out;
            }
            auto fd_slot = loop.reactor().register_fd(wakes[i].read_fd(), false, wake_gens[i]);
            if (!fd_slot.has_value()) {
                (void)loop.shutdown();
                return out;
            }
            wake_slots[i] = *fd_slot;
        }
    }

    auto arm_ring = [&](std::size_t i) noexcept -> bool {
        if (wait_slots[i].armed) {
            return true;
        }
        wait_slots[i].op.reset_for_arm();
        wait_slots[i].op.complete_fn = &RingWaitSlot::on_complete;
        wait_slots[i].op.complete_ctx = &wait_slots[i];

        if (use_uring_futex) {
            auto arm_exp = wait_slots[i].bridge.arm_readable_wait(
                loop, conss[i], wait_slots[i].op);
            if (!arm_exp.has_value()) {
                return false;
            }
            wait_slots[i].armed = (*arm_exp == ShmRingNetBridge::ArmOutcome::armed);
            return true;
        }
        wait_slots[i].op.kind = IoOpKind::wait_readable;
        wait_slots[i].armed = loop.reactor().arm_op(
            wake_slots[i], wake_gens[i], &wait_slots[i].op);
        return true;
    };

    for (std::size_t i = 0u; i < kNumRings; ++i) {
        if (!arm_ring(i)) {
            (void)loop.shutdown();
            return out;
        }
    }
    // Submit initial 64 armed ops into the kernel before starting producer.
    if (!loop.poll_once(0).has_value()) {
        (void)loop.shutdown();
        return out;
    }

    pin_current_to_cpu(0);
    const std::size_t total_iters = args.warmup + args.samples;
    std::atomic<uint64_t> ready_seq{0u};
    std::atomic<bool> producer_err{false};

    std::thread producer([&]() noexcept {
        pin_current_to_cpu(1);
        const uint64_t settle_ns = static_cast<uint64_t>(args.settle_us) * 1000ULL;
        for (std::size_t k = 0u; k < total_iters; ++k) {
            while (ready_seq.load(std::memory_order_acquire) <= k) {
                std::this_thread::yield();
            }
            if (settle_ns > 0u) {
                const uint64_t deadline = slc_monotonic_now_ns() + settle_ns;
                while (slc_monotonic_now_ns() < deadline) {
#if defined(__x86_64__) || defined(__i386__)
                    __builtin_ia32_pause();
#endif
                }
            }
            const std::size_t idx = k % kNumRings;
            WakePayload p{};
            p.send_ns = slc_monotonic_now_ns();
            p.seq = static_cast<uint64_t>(k);

            bool sent = false;
            for (uint32_t retry = 0u; retry < 10000u; ++retry) {
                auto res = prods[idx].try_reserve(sizeof(p), 0u);
                if (res.has_value()) {
                    std::memcpy(res->payload.data(), &p, sizeof(p));
                    prods[idx].commit(*res);
                    sent = true;
                    break;
                }
                std::this_thread::yield();
            }
            if (!sent) {
                producer_err.store(true, std::memory_order_release);
                break;
            }
        }
        for (std::size_t i = 0u; i < kNumRings; ++i) {
            prods[i].close_producer();
        }
    });

    std::vector<uint64_t> lats_ns(args.samples, 0u);
    bool consumer_ok = true;

    for (std::size_t k = 0u; k < total_iters; ++k) {
        const std::size_t idx = k % kNumRings;
        if (!arm_ring(idx)) {
            consumer_ok = false;
            break;
        }
        // Submit the re-armed SQE into the kernel before releasing the producer.
        if (!loop.poll_once(0).has_value()) {
            consumer_ok = false;
            break;
        }
        ready_seq.store(static_cast<uint64_t>(k + 1u), std::memory_order_release);

        bool got = false;
        while (!got) {
            if (!loop.poll_once(100).has_value()) {
                consumer_ok = false;
                break;
            }
            if (!use_uring_futex && !wait_slots[idx].armed) {
                wakes[idx].drain();
            }
            auto fv = conss[idx].try_peek();
            if (fv.has_value()) {
                const uint64_t t1 = slc_monotonic_now_ns();
                WakePayload p{};
                if (fv->payload_len != sizeof(p)) {
                    consumer_ok = false;
                    conss[idx].consume(*fv);
                    break;
                }
                std::memcpy(&p, fv->payload.data(), sizeof(p));
                conss[idx].consume(*fv);
                if (p.seq != static_cast<uint64_t>(k)) {
                    consumer_ok = false;
                    break;
                }
                if (k >= args.warmup) {
                    lats_ns[k - args.warmup] = (t1 >= p.send_ns) ? (t1 - p.send_ns) : 0u;
                }
                got = true;
            } else if (producer_err.load(std::memory_order_acquire)) {
                consumer_ok = false;
                break;
            }
        }
        if (!consumer_ok) {
            break;
        }
    }

    // Ensure producer is unblocked if consumer aborted early.
    ready_seq.store(static_cast<uint64_t>(total_iters + 1u), std::memory_order_release);
    producer.join();

    // Drain any still-armed SQEs after producer close_producer().
    for (int drain_iter = 0; drain_iter < 200; ++drain_iter) {
        bool any_armed = false;
        for (std::size_t i = 0u; i < kNumRings; ++i) {
            if (wait_slots[i].armed) {
                any_armed = true;
                break;
            }
        }
        if (!any_armed) {
            break;
        }
        if (!loop.poll_once(10).has_value()) {
            consumer_ok = false;
            break;
        }
    }

    uint64_t total_wakes = 0u;
    for (std::size_t i = 0u; i < kNumRings; ++i) {
        total_wakes += wait_slots[i].wakes.load(std::memory_order_acquire);
        if (!use_uring_futex) {
            (void)loop.reactor().close_fd(wake_slots[i], wake_gens[i]);
        }
    }
    if (!loop.shutdown().has_value()) {
        consumer_ok = false;
    }

    out.kernel_wakes = total_wakes;
    out.ok = consumer_ok && !producer_err.load(std::memory_order_acquire) &&
             (total_wakes >= static_cast<uint64_t>(args.samples));
    if (out.ok && !lats_ns.empty()) {
        std::sort(lats_ns.begin(), lats_ns.end());
        out.p50_us = percentile_ns_to_us(lats_ns, 0.50);
        out.p99_us = percentile_ns_to_us(lats_ns, 0.99);
        out.p999_us = percentile_ns_to_us(lats_ns, 0.999);
        out.min_us = static_cast<double>(lats_ns.front()) / 1000.0;
        out.max_us = static_cast<double>(lats_ns.back()) / 1000.0;
        const double sum_ns = std::accumulate(lats_ns.begin(), lats_ns.end(), 0.0);
        out.mean_us = (sum_ns / static_cast<double>(lats_ns.size())) / 1000.0;
    }
    return out;
}

} // namespace

int main(int argc, char** argv) {
    const BenchArgs args = parse_args(argc, argv);

    const ModeResult futex_res = run_64ring_mode(true, args);
    const ModeResult efd_res = run_64ring_mode(false, args);

    if (!futex_res.ok || !efd_res.ok) {
        std::fprintf(stderr, "v140_futex_64ring_bench failed (futex_ok=%d, eventfd_ok=%d)\n",
                     futex_res.ok ? 1 : 0, efd_res.ok ? 1 : 0);
        return 1;
    }

    const bool pass_p99 = (!futex_res.available) || (futex_res.p99_us < 15.0);
    const double p99_speedup_x =
        (futex_res.available && futex_res.p99_us > 1e-6)
            ? (efd_res.p99_us / futex_res.p99_us)
            : 0.0;

    if (args.json) {
        std::printf(
            "{\n"
            "  \"bench\": \"v140_futex_64ring\",\n"
            "  \"backend\": \"%s\",\n"
            "  \"rings\": %zu,\n"
            "  \"warmup\": %zu,\n"
            "  \"samples\": %zu,\n"
            "  \"settle_us\": %u,\n"
            "  \"uring_futex\": {\n"
            "    \"available\": %s,\n"
            "    \"blocking_threads\": %u,\n"
            "    \"eventfds\": %u,\n"
            "    \"kernel_wakes\": %llu,\n"
            "    \"p50_us\": %.3f,\n"
            "    \"p99_us\": %.3f,\n"
            "    \"p999_us\": %.3f,\n"
            "    \"min_us\": %.3f,\n"
            "    \"max_us\": %.3f,\n"
            "    \"mean_us\": %.3f,\n"
            "    \"pass_p99_under_15us\": %s\n"
            "  },\n"
            "  \"eventfd_baseline\": {\n"
            "    \"available\": %s,\n"
            "    \"blocking_threads\": %u,\n"
            "    \"eventfds\": %u,\n"
            "    \"kernel_wakes\": %llu,\n"
            "    \"p50_us\": %.3f,\n"
            "    \"p99_us\": %.3f,\n"
            "    \"p999_us\": %.3f,\n"
            "    \"min_us\": %.3f,\n"
            "    \"max_us\": %.3f,\n"
            "    \"mean_us\": %.3f\n"
            "  },\n"
            "  \"p99_speedup_x\": %.3f\n"
            "}\n",
            Reactor::backend_name(),
            kNumRings,
            args.warmup,
            args.samples,
            args.settle_us,
            futex_res.available ? "true" : "false",
            futex_res.blocking_threads,
            futex_res.eventfds,
            static_cast<unsigned long long>(futex_res.kernel_wakes),
            futex_res.p50_us,
            futex_res.p99_us,
            futex_res.p999_us,
            futex_res.min_us,
            futex_res.max_us,
            futex_res.mean_us,
            pass_p99 ? "true" : "false",
            efd_res.available ? "true" : "false",
            efd_res.blocking_threads,
            efd_res.eventfds,
            static_cast<unsigned long long>(efd_res.kernel_wakes),
            efd_res.p50_us,
            efd_res.p99_us,
            efd_res.p999_us,
            efd_res.min_us,
            efd_res.max_us,
            efd_res.mean_us,
            p99_speedup_x);
    } else {
        std::printf("v140_futex_64ring_bench (backend=%s, rings=%zu, samples=%zu, settle=%uus)\n",
                    Reactor::backend_name(), kNumRings, args.samples, args.settle_us);
        if (futex_res.available) {
            std::printf("  IORING_OP_FUTEX_WAIT (0 threads, 0 eventfd): P50=%.3f us, P99=%.3f us, P99.9=%.3f us (gate <15us: %s)\n",
                        futex_res.p50_us, futex_res.p99_us, futex_res.p999_us,
                        pass_p99 ? "PASS" : "FAIL");
        } else {
            std::printf("  IORING_OP_FUTEX_WAIT: unavailable on this backend/kernel\n");
        }
        std::printf("  eventfd_baseline     (0 threads, 64 eventfd): P50=%.3f us, P99=%.3f us, P99.9=%.3f us\n",
                    efd_res.p50_us, efd_res.p99_us, efd_res.p999_us);
        if (futex_res.available) {
            std::printf("  P99 speedup: %.2fx\n", p99_speedup_x);
        }
    }

    if (args.check_gates && futex_res.available && !pass_p99) {
        return 2;
    }
    return 0;
}
