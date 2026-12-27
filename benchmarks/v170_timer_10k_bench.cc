/*
 * v1.7.0 W1-CORE-TIMER (C6-Core) 10K active short-timeout benchmark:
 * Measures slc_timer_arm_op + slc_op_cancel throughput and tail latency (p50/p99)
 * under 10,000 active timers across:
 *   1. ascending_non_min  : 10K active ascending deadlines, cancelled in reverse (non-min heavy)
 *   2. equal_deadline_tie : 10K active identical deadlines, cancelled concurrently (tie heavy)
 *   3. short_timeout_fire : 10K active short deadlines (1..15ms) armed & fired to completion
 *
 * Flags:
 *   --smoke          Fast CTest smoke mode (1,000 ops, 2 rounds)
 *   --json           Emit machine-readable JSON output
 *   --ops <N>        Active timer count per round (default: 10000)
 *   --threads <T>    Worker threads (default: 4)
 *   --rounds <R>     Measured rounds (default: 5)
 */

#include <sluice/sluice_c.h>

#include <algorithm>
#include <atomic>
#include <chrono>
#include <cstdint>
#include <cstdio>
#include <cstdlib>
#include <cstring>
#include <memory>
#include <thread>
#include <vector>

namespace {

struct BenchSlot {
    slc_op_storage_t storage{};
    slc_op_t op = nullptr;
    std::atomic<uint32_t>* done_counter = nullptr;
};

void bench_timer_cb(void* ctx, slc_err_t /*ec*/, uint64_t /*tag*/) {
    auto* slot = static_cast<BenchSlot*>(ctx);
    if (slot->done_counter != nullptr) {
        slot->done_counter->fetch_add(1u, std::memory_order_release);
    }
}

double percentile_ns(std::vector<uint64_t>& samples, double pct) {
    if (samples.empty()) {
        return 0.0;
    }
    std::sort(samples.begin(), samples.end());
    const size_t idx = std::min(
        samples.size() - 1u,
        static_cast<size_t>(pct * static_cast<double>(samples.size() - 1u)));
    return static_cast<double>(samples[idx]);
}

struct ScenarioResult {
    const char* name = "";
    uint32_t ops_per_round = 0u;
    uint32_t threads = 0u;
    uint32_t rounds = 0u;
    double arm_mops = 0.0;
    double cancel_mops = 0.0;
    double combined_mops = 0.0;
    double arm_p50_ns = 0.0;
    double arm_p99_ns = 0.0;
    double cancel_p50_ns = 0.0;
    double cancel_p99_ns = 0.0;
    double drain_ms_avg = 0.0;
    bool ok = false;
};

ScenarioResult run_arm_cancel_bench(
    slc_engine_t eng,
    const char* name,
    uint32_t total_ops,
    uint32_t threads,
    uint32_t rounds,
    bool equal_deadlines) {
    ScenarioResult res{};
    res.name = name;
    res.ops_per_round = total_ops;
    res.threads = threads;
    res.rounds = rounds;

    const uint32_t per_thread = total_ops / threads;
    const uint32_t actual_ops = per_thread * threads;
    res.ops_per_round = actual_ops;

    auto slots = std::make_unique<BenchSlot[]>(actual_ops);
    std::vector<std::vector<uint64_t>> arm_samples(threads);
    std::vector<std::vector<uint64_t>> cancel_samples(threads);
    for (uint32_t t = 0u; t < threads; ++t) {
        arm_samples[t].resize(per_thread, 0ULL);
        cancel_samples[t].resize(per_thread, 0ULL);
    }

    // Pre-warm lazy timer_op_slot_reserved_ before measurement
    {
        std::atomic<uint32_t> warm_done{0u};
        BenchSlot warm{};
        warm.done_counter = &warm_done;
        if (slc_timer_arm_op(eng, 60000u, SLC_TIMER_ARM_RELATIVE_MS, nullptr,
                             &warm.storage, &bench_timer_cb, &warm, &warm.op) != SLC_PENDING) {
            return res;
        }
        (void)slc_op_cancel(warm.op);
        while (warm_done.load(std::memory_order_acquire) == 0u) {
            std::this_thread::yield();
        }
    }

    uint64_t total_arm_wall_ns = 0ULL;
    uint64_t total_cancel_wall_ns = 0ULL;
    std::vector<uint64_t> all_arm_ns;
    std::vector<uint64_t> all_cancel_ns;
    all_arm_ns.reserve(static_cast<size_t>(actual_ops) * rounds);
    all_cancel_ns.reserve(static_cast<size_t>(actual_ops) * rounds);

    std::atomic<bool> had_err{false};
    for (uint32_t r = 0u; r < rounds; ++r) {
        std::atomic<uint32_t> done_count{0u};
        for (uint32_t i = 0u; i < actual_ops; ++i) {
            slots[i].op = nullptr;
            slots[i].done_counter = &done_count;
        }

        const uint64_t base_ns = slc_monotonic_now_ns() + UINT64_C(60000000000); // +60s

        // Arm phase
        const uint64_t t_arm0 = slc_monotonic_now_ns();
        {
            std::vector<std::thread> workers;
            workers.reserve(threads);
            for (uint32_t t = 0u; t < threads; ++t) {
                workers.emplace_back([eng, base_ns, equal_deadlines, per_thread, t,
                                      &slots, &arm_samples, &had_err]() {
                    const uint32_t begin = t * per_thread;
                    auto& samp = arm_samples[t];
                    for (uint32_t j = 0u; j < per_thread; ++j) {
                        const uint32_t idx = begin + j;
                        const uint64_t dl_ns = equal_deadlines
                            ? base_ns
                            : (base_ns + static_cast<uint64_t>(idx) * UINT64_C(1000));
                        const uint64_t s0 = slc_monotonic_now_ns();
                        const slc_err_t rc = slc_timer_arm_op(
                            eng, dl_ns, SLC_TIMER_ARM_ABSOLUTE_NS, nullptr,
                            &slots[idx].storage, &bench_timer_cb, &slots[idx], &slots[idx].op);
                        const uint64_t s1 = slc_monotonic_now_ns();
                        samp[j] = (s1 >= s0) ? (s1 - s0) : 0ULL;
                        if (rc != SLC_PENDING) {
                            had_err.store(true, std::memory_order_release);
                            return;
                        }
                    }
                });
            }
            for (auto& w : workers) {
                w.join();
            }
        }
        const uint64_t t_arm1 = slc_monotonic_now_ns();
        if (had_err.load(std::memory_order_acquire)) {
            return res;
        }
        total_arm_wall_ns += (t_arm1 > t_arm0) ? (t_arm1 - t_arm0) : 1ULL;

        // Cancel phase (reverse order to stress non-min cancel on ascending deadlines)
        const uint64_t t_can0 = slc_monotonic_now_ns();
        {
            std::vector<std::thread> workers;
            workers.reserve(threads);
            for (uint32_t t = 0u; t < threads; ++t) {
                workers.emplace_back([per_thread, t, &slots, &cancel_samples]() {
                    const uint32_t begin = t * per_thread;
                    auto& samp = cancel_samples[t];
                    for (uint32_t j = 0u; j < per_thread; ++j) {
                        const uint32_t idx = begin + (per_thread - 1u - j);
                        const uint64_t s0 = slc_monotonic_now_ns();
                        (void)slc_op_cancel(slots[idx].op);
                        const uint64_t s1 = slc_monotonic_now_ns();
                        samp[j] = (s1 >= s0) ? (s1 - s0) : 0ULL;
                    }
                });
            }
            for (auto& w : workers) {
                w.join();
            }
        }
        const uint64_t t_can1 = slc_monotonic_now_ns();
        total_cancel_wall_ns += (t_can1 > t_can0) ? (t_can1 - t_can0) : 1ULL;

        while (done_count.load(std::memory_order_acquire) < actual_ops) {
            std::this_thread::yield();
        }

        for (uint32_t t = 0u; t < threads; ++t) {
            all_arm_ns.insert(all_arm_ns.end(), arm_samples[t].begin(), arm_samples[t].end());
            all_cancel_ns.insert(all_cancel_ns.end(), cancel_samples[t].begin(), cancel_samples[t].end());
        }
    }

    const double total_ops_d = static_cast<double>(actual_ops) * static_cast<double>(rounds);
    const double arm_sec = static_cast<double>(total_arm_wall_ns) / 1e9;
    const double cancel_sec = static_cast<double>(total_cancel_wall_ns) / 1e9;
    res.arm_mops = (total_ops_d / arm_sec) / 1e6;
    res.cancel_mops = (total_ops_d / cancel_sec) / 1e6;
    res.combined_mops = ((2.0 * total_ops_d) / (arm_sec + cancel_sec)) / 1e6;
    res.arm_p50_ns = percentile_ns(all_arm_ns, 0.50);
    res.arm_p99_ns = percentile_ns(all_arm_ns, 0.99);
    res.cancel_p50_ns = percentile_ns(all_cancel_ns, 0.50);
    res.cancel_p99_ns = percentile_ns(all_cancel_ns, 0.99);
    res.ok = true;
    return res;
}

ScenarioResult run_short_timeout_fire_bench(
    slc_engine_t eng,
    uint32_t total_ops,
    uint32_t threads,
    uint32_t rounds) {
    ScenarioResult res{};
    res.name = "short_timeout_fire";
    const uint32_t per_thread = total_ops / threads;
    const uint32_t actual_ops = per_thread * threads;
    res.ops_per_round = actual_ops;
    res.threads = threads;
    res.rounds = rounds;

    auto slots = std::make_unique<BenchSlot[]>(actual_ops);
    std::vector<std::vector<uint64_t>> arm_samples(threads);
    for (uint32_t t = 0u; t < threads; ++t) {
        arm_samples[t].resize(per_thread, 0ULL);
    }

    uint64_t total_arm_wall_ns = 0ULL;
    uint64_t total_drain_ns = 0ULL;
    std::vector<uint64_t> all_arm_ns;
    all_arm_ns.reserve(static_cast<size_t>(actual_ops) * rounds);
    std::atomic<bool> had_err{false};

    for (uint32_t r = 0u; r < rounds; ++r) {
        std::atomic<uint32_t> done_count{0u};
        for (uint32_t i = 0u; i < actual_ops; ++i) {
            slots[i].op = nullptr;
            slots[i].done_counter = &done_count;
        }
        const uint64_t base_ns = slc_monotonic_now_ns();
        static constexpr uint64_t kMsNs = UINT64_C(1000000);

        const uint64_t t0 = slc_monotonic_now_ns();
        {
            std::vector<std::thread> workers;
            workers.reserve(threads);
            for (uint32_t t = 0u; t < threads; ++t) {
                workers.emplace_back([eng, base_ns, per_thread, t, &slots, &arm_samples, &had_err]() {
                    const uint32_t begin = t * per_thread;
                    auto& samp = arm_samples[t];
                    for (uint32_t j = 0u; j < per_thread; ++j) {
                        const uint32_t idx = begin + j;
                        const uint64_t dl_ns =
                            base_ns + (UINT64_C(1) + (j % 15u)) * kMsNs;
                        const uint64_t s0 = slc_monotonic_now_ns();
                        const slc_err_t rc = slc_timer_arm_op(
                            eng, dl_ns, SLC_TIMER_ARM_ABSOLUTE_NS, nullptr,
                            &slots[idx].storage, &bench_timer_cb, &slots[idx], &slots[idx].op);
                        const uint64_t s1 = slc_monotonic_now_ns();
                        samp[j] = (s1 >= s0) ? (s1 - s0) : 0ULL;
                        if (rc != SLC_PENDING) {
                            had_err.store(true, std::memory_order_release);
                            return;
                        }
                    }
                });
            }
            for (auto& w : workers) {
                w.join();
            }
        }
        const uint64_t t_arm_done = slc_monotonic_now_ns();
        if (had_err.load(std::memory_order_acquire)) {
            return res;
        }
        total_arm_wall_ns += (t_arm_done > t0) ? (t_arm_done - t0) : 1ULL;

        while (done_count.load(std::memory_order_acquire) < actual_ops) {
            std::this_thread::sleep_for(std::chrono::microseconds(200));
        }
        const uint64_t t_drain_done = slc_monotonic_now_ns();
        total_drain_ns += (t_drain_done > t0) ? (t_drain_done - t0) : 1ULL;

        for (uint32_t t = 0u; t < threads; ++t) {
            all_arm_ns.insert(all_arm_ns.end(), arm_samples[t].begin(), arm_samples[t].end());
        }
    }

    const double total_ops_d = static_cast<double>(actual_ops) * static_cast<double>(rounds);
    const double arm_sec = static_cast<double>(total_arm_wall_ns) / 1e9;
    res.arm_mops = (total_ops_d / arm_sec) / 1e6;
    res.combined_mops = res.arm_mops;
    res.arm_p50_ns = percentile_ns(all_arm_ns, 0.50);
    res.arm_p99_ns = percentile_ns(all_arm_ns, 0.99);
    res.drain_ms_avg = (static_cast<double>(total_drain_ns) / static_cast<double>(rounds)) / 1e6;
    res.ok = true;
    return res;
}

} // namespace

int main(int argc, char** argv) {
    bool smoke = false;
    bool json_out = false;
    uint32_t ops = 10000u;
    uint32_t threads = 4u;
    uint32_t rounds = 5u;

    for (int i = 1; i < argc; ++i) {
        if (std::strcmp(argv[i], "--smoke") == 0) {
            smoke = true;
        } else if (std::strcmp(argv[i], "--json") == 0) {
            json_out = true;
        } else if (std::strcmp(argv[i], "--ops") == 0 && i + 1 < argc) {
            ops = static_cast<uint32_t>(std::strtoul(argv[++i], nullptr, 10));
        } else if (std::strcmp(argv[i], "--threads") == 0 && i + 1 < argc) {
            threads = static_cast<uint32_t>(std::strtoul(argv[++i], nullptr, 10));
        } else if (std::strcmp(argv[i], "--rounds") == 0 && i + 1 < argc) {
            rounds = static_cast<uint32_t>(std::strtoul(argv[++i], nullptr, 10));
        }
    }
    if (smoke) {
        ops = 1000u;
        threads = 2u;
        rounds = 2u;
    }
    if (threads == 0u) {
        threads = 1u;
    }
    if (ops < threads) {
        ops = threads;
    }
    if (rounds == 0u) {
        rounds = 1u;
    }

    slc_engine_options_t eopts{};
    if (slc_engine_options_init(&eopts, sizeof(eopts)) != SLC_OK) {
        std::fprintf(stderr, "slc_engine_options_init failed\n");
        return 1;
    }
    eopts.compute_threads = 2u;
    slc_engine_t eng = nullptr;
    if (slc_engine_create(&eopts, &eng) != SLC_OK) {
        std::fprintf(stderr, "slc_engine_create failed\n");
        return 1;
    }

    const ScenarioResult r1 =
        run_arm_cancel_bench(eng, "ascending_non_min", ops, threads, rounds, false);
    const ScenarioResult r2 =
        run_arm_cancel_bench(eng, "equal_deadline_tie", ops, threads, rounds, true);
    const ScenarioResult r3 =
        run_short_timeout_fire_bench(eng, ops, threads, rounds);

    const slc_err_t drc = slc_engine_destroy(eng, 5000u);
    if (!r1.ok || !r2.ok || !r3.ok || drc != SLC_OK) {
        std::fprintf(stderr, "v170_timer_10k_bench failed (r1=%d r2=%d r3=%d drc=%d)\n",
                     r1.ok ? 1 : 0, r2.ok ? 1 : 0, r3.ok ? 1 : 0, static_cast<int>(drc));
        return 1;
    }

    const ScenarioResult results[3] = {r1, r2, r3};
    if (json_out) {
        std::printf("{\n  \"benchmark\": \"v170_timer_10k_bench\",\n  \"scenarios\": [\n");
        for (int i = 0; i < 3; ++i) {
            const auto& r = results[i];
            std::printf(
                "    {\"name\": \"%s\", \"ops_per_round\": %u, \"threads\": %u, \"rounds\": %u, "
                "\"arm_mops\": %.3f, \"cancel_mops\": %.3f, \"combined_mops\": %.3f, "
                "\"arm_p50_ns\": %.1f, \"arm_p99_ns\": %.1f, "
                "\"cancel_p50_ns\": %.1f, \"cancel_p99_ns\": %.1f, "
                "\"drain_ms_avg\": %.2f}%s\n",
                r.name, r.ops_per_round, r.threads, r.rounds,
                r.arm_mops, r.cancel_mops, r.combined_mops,
                r.arm_p50_ns, r.arm_p99_ns,
                r.cancel_p50_ns, r.cancel_p99_ns,
                r.drain_ms_avg,
                (i < 2) ? "," : "");
        }
        std::printf("  ]\n}\n");
    } else {
        std::printf("v170_timer_10k_bench (ops=%u, threads=%u, rounds=%u)\n",
                    r1.ops_per_round, threads, rounds);
        for (int i = 0; i < 3; ++i) {
            const auto& r = results[i];
            std::printf(
                "  %-20s arm=%.3f Mops/s (p50=%.0fns p99=%.0fns) "
                "cancel=%.3f Mops/s (p50=%.0fns p99=%.0fns) "
                "combined=%.3f Mops/s drain_avg=%.2fms\n",
                r.name,
                r.arm_mops, r.arm_p50_ns, r.arm_p99_ns,
                r.cancel_mops, r.cancel_p50_ns, r.cancel_p99_ns,
                r.combined_mops, r.drain_ms_avg);
        }
    }
    return 0;
}
