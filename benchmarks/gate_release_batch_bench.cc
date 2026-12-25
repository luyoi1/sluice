#include <sluice/sluice_c.h>

#include <algorithm>
#include <atomic>
#include <barrier>
#include <cstdint>
#include <cstdio>
#include <cstdlib>
#include <cstring>
#include <thread>
#include <vector>

extern "C" uint64_t sluice_test_malloc_calls() noexcept;
extern "C" uint64_t sluice_test_free_calls() noexcept;
extern "C" int sluice_test_alloc_interpose_active() noexcept;

namespace {

constexpr uint32_t kMaxBatch = 64u;

struct BenchRow {
    uint32_t threads = 4u;
    uint32_t batch_size = 32u;
    uint32_t rounds_per_thread = 0u;
    uint64_t total_releases = 0ULL;
    double single_mops = 0.0;
    double batch_mops = 0.0;
    double speedup_x = 0.0;
    double single_ns_per_rel = 0.0;
    double batch_ns_per_rel = 0.0;
    double single_p50_ns = 0.0;
    double single_p99_ns = 0.0;
    double batch_p50_ns = 0.0;
    double batch_p99_ns = 0.0;
    uint64_t batch_delta_malloc = 0ULL;
    uint64_t batch_delta_free = 0ULL;
    bool alloc_interpose_active = false;
    bool ok = false;
};

struct ModeMetrics {
    double mops = 0.0;
    double ns_per_rel = 0.0;
    double p50_ns = 0.0;
    double p99_ns = 0.0;
    uint64_t delta_malloc = 0ULL;
    uint64_t delta_free = 0ULL;
    bool ok = false;
};

ModeMetrics run_release_mode(
    slc_gate_t gate,
    uint32_t threads,
    uint32_t batch_size,
    uint32_t rounds_per_thread,
    bool use_batch) {
    ModeMetrics out{};
    const int interpose = sluice_test_alloc_interpose_active();
    std::vector<std::vector<uint64_t>> thread_samples(threads, std::vector<uint64_t>(rounds_per_thread, 0ULL));
    std::atomic<bool> had_err{false};
    std::atomic<uint64_t> total_rel_ns{0ULL};
    std::barrier sync_bar(static_cast<std::ptrdiff_t>(threads));

    // Pre-warm allocator/gate before interpose snapshot.
    const uint64_t m0 = interpose ? sluice_test_malloc_calls() : 0ULL;
    const uint64_t f0 = interpose ? sluice_test_free_calls() : 0ULL;

    std::vector<std::thread> workers;
    workers.reserve(threads);
    for (uint32_t tid = 0u; tid < threads; ++tid) {
        workers.emplace_back([&, tid]() {
            slc_lease_token_t leases[kMaxBatch]{};
            uint64_t local_rel_ns = 0ULL;
            auto& samples = thread_samples[tid];
            sync_bar.arrive_and_wait();

            for (uint32_t r = 0u; r < rounds_per_thread; ++r) {
                if (had_err.load(std::memory_order_acquire)) {
                    sync_bar.arrive_and_drop();
                    return;
                }
                for (uint32_t j = 0u; j < batch_size; ++j) {
                    slc_lease_token_t tok = 0ULL;
                    slc_err_t arc = SLC_ERR_BUSY;
                    do {
                        arc = slc_gate_try_acquire(
                            gate, nullptr, 0u, SLC_LANE_FAST, 64LL, &tok);
                        if (arc == SLC_ERR_BUSY) {
                            std::this_thread::yield();
                        }
                    } while (arc == SLC_ERR_BUSY);
                    if (arc != SLC_OK || tok == 0ULL) {
                        had_err.store(true, std::memory_order_release);
                        sync_bar.arrive_and_drop();
                        return;
                    }
                    leases[j] = tok;
                }

                // Synchronize all threads right before the release phase to maximize contention.
                sync_bar.arrive_and_wait();
                if (had_err.load(std::memory_order_acquire)) {
                    sync_bar.arrive_and_drop();
                    return;
                }
                const uint64_t t0 = slc_monotonic_now_ns();
                if (use_batch) {
                    size_t released = 0u;
                    const slc_err_t rrc = slc_gate_release_batch(
                        gate, leases, batch_size, &released);
                    if (rrc != SLC_OK || released != batch_size) {
                        had_err.store(true, std::memory_order_release);
                        sync_bar.arrive_and_drop();
                        return;
                    }
                } else {
                    for (uint32_t j = 0u; j < batch_size; ++j) {
                        const slc_err_t rrc = slc_gate_release(gate, leases[j]);
                        if (rrc != SLC_OK) {
                            had_err.store(true, std::memory_order_release);
                            sync_bar.arrive_and_drop();
                            return;
                        }
                    }
                }
                const uint64_t t1 = slc_monotonic_now_ns();
                const uint64_t dt = (t1 >= t0) ? (t1 - t0) : 0ULL;
                local_rel_ns += dt;
                samples[r] = dt / static_cast<uint64_t>(batch_size);
            }
            total_rel_ns.fetch_add(local_rel_ns, std::memory_order_relaxed);
        });
    }
    for (auto& th : workers) {
        th.join();
    }

    const uint64_t m1 = interpose ? sluice_test_malloc_calls() : 0ULL;
    const uint64_t f1 = interpose ? sluice_test_free_calls() : 0ULL;

    if (had_err.load(std::memory_order_acquire)) {
        return out;
    }

    std::vector<uint64_t> all_samples;
    all_samples.reserve(static_cast<std::size_t>(threads) * rounds_per_thread);
    for (const auto& v : thread_samples) {
        all_samples.insert(all_samples.end(), v.begin(), v.end());
    }
    std::sort(all_samples.begin(), all_samples.end());

    const uint64_t total_rels =
        static_cast<uint64_t>(threads) * static_cast<uint64_t>(rounds_per_thread) * batch_size;
    // Average per-thread wall time spent inside release = total_rel_ns / threads.
    const double avg_wall_s = std::max(
        1e-9, (static_cast<double>(total_rel_ns.load()) / static_cast<double>(threads)) / 1e9);
    out.mops = (static_cast<double>(total_rels) / avg_wall_s) / 1e6;
    out.ns_per_rel = static_cast<double>(total_rel_ns.load()) / static_cast<double>(total_rels);
    out.p50_ns = static_cast<double>(all_samples[all_samples.size() / 2u]);
    out.p99_ns = static_cast<double>(all_samples[(all_samples.size() * 99u) / 100u]);
    out.delta_malloc = (m1 >= m0) ? (m1 - m0) : 0ULL;
    out.delta_free = (f1 >= f0) ? (f1 - f0) : 0ULL;
    out.ok = true;
    return out;
}

BenchRow bench_threads(uint32_t threads, uint32_t batch_size, uint32_t rounds_per_thread) {
    BenchRow row{};
    row.threads = threads;
    row.batch_size = batch_size;
    row.rounds_per_thread = rounds_per_thread;
    row.total_releases =
        static_cast<uint64_t>(threads) * static_cast<uint64_t>(rounds_per_thread) * batch_size;
    row.alloc_interpose_active = (sluice_test_alloc_interpose_active() != 0);

    slc_engine_options_t eopts{};
    if (slc_engine_options_init(&eopts, sizeof(eopts)) != SLC_OK) return row;
    eopts.compute_threads = 1u;
    slc_engine_t eng = nullptr;
    if (slc_engine_create(&eopts, &eng) != SLC_OK) return row;

    slc_gate_options_t gopts{};
    if (slc_gate_options_init(&gopts, sizeof(gopts)) != SLC_OK) {
        (void)slc_engine_destroy(eng, 5000u);
        return row;
    }
    gopts.total_bytes = 64LL * 1024LL * 1024LL;
    gopts.fast_reserve_bytes = 0LL;
    gopts.prealloc_lease_slots = 1024u;
    slc_gate_t gate = nullptr;
    if (slc_gate_create_ex(eng, &gopts, &gate) != SLC_OK) {
        (void)slc_engine_destroy(eng, 5000u);
        return row;
    }

    // Warmup both modes once.
    (void)run_release_mode(gate, threads, batch_size, std::min(rounds_per_thread, 32u), false);
    (void)run_release_mode(gate, threads, batch_size, std::min(rounds_per_thread, 32u), true);

    const ModeMetrics m_single = run_release_mode(gate, threads, batch_size, rounds_per_thread, false);
    const ModeMetrics m_batch = run_release_mode(gate, threads, batch_size, rounds_per_thread, true);

    (void)slc_gate_destroy(gate);
    (void)slc_engine_destroy(eng, 5000u);

    row.single_mops = m_single.mops;
    row.batch_mops = m_batch.mops;
    row.speedup_x = (m_single.mops > 0.0) ? (m_batch.mops / m_single.mops) : 0.0;
    row.single_ns_per_rel = m_single.ns_per_rel;
    row.batch_ns_per_rel = m_batch.ns_per_rel;
    row.single_p50_ns = m_single.p50_ns;
    row.single_p99_ns = m_single.p99_ns;
    row.batch_p50_ns = m_batch.p50_ns;
    row.batch_p99_ns = m_batch.p99_ns;
    row.batch_delta_malloc = m_batch.delta_malloc;
    row.batch_delta_free = m_batch.delta_free;
    row.ok = m_single.ok && m_batch.ok;
    return row;
}

} // namespace

int main(int argc, char** argv) {
    bool smoke = false;
    bool json = false;
    uint32_t batch_size = 32u;
    for (int i = 1; i < argc; ++i) {
        if (std::strcmp(argv[i], "--smoke") == 0) {
            smoke = true;
        } else if (std::strcmp(argv[i], "--json") == 0) {
            json = true;
        } else if (std::strcmp(argv[i], "--batch") == 0 && (i + 1) < argc) {
            const unsigned long v = std::strtoul(argv[++i], nullptr, 10);
            batch_size = static_cast<uint32_t>(std::clamp<unsigned long>(v, 1UL, kMaxBatch));
        }
    }

    const uint32_t rounds = smoke ? 128u : 2000u;
    const std::vector<uint32_t> thread_counts = {4u, 8u};
    std::vector<BenchRow> rows;
    rows.reserve(thread_counts.size());
    bool all_ok = true;
    for (uint32_t t : thread_counts) {
        BenchRow r = bench_threads(t, batch_size, rounds);
        if (!r.ok) all_ok = false;
        rows.push_back(r);
    }

    if (json) {
        std::printf("{\"benchmark\":\"gate_release_batch\",\"smoke\":%s,\"all_ok\":%s,\"results\":[",
                    smoke ? "true" : "false", all_ok ? "true" : "false");
        for (std::size_t i = 0u; i < rows.size(); ++i) {
            const auto& r = rows[i];
            if (i > 0u) std::printf(",");
            std::printf(
                "{\"threads\":%u,\"batch_size\":%u,\"rounds_per_thread\":%u,\"total_releases\":%llu,"
                "\"single_mops\":%.4f,\"batch_mops\":%.4f,\"speedup_x\":%.2f,"
                "\"single_ns_per_rel\":%.2f,\"batch_ns_per_rel\":%.2f,"
                "\"single_p50_ns\":%.1f,\"single_p99_ns\":%.1f,"
                "\"batch_p50_ns\":%.1f,\"batch_p99_ns\":%.1f,"
                "\"batch_delta_malloc\":%llu,\"batch_delta_free\":%llu,"
                "\"alloc_interpose_active\":%s,\"ok\":%s}",
                r.threads, r.batch_size, r.rounds_per_thread,
                static_cast<unsigned long long>(r.total_releases),
                r.single_mops, r.batch_mops, r.speedup_x,
                r.single_ns_per_rel, r.batch_ns_per_rel,
                r.single_p50_ns, r.single_p99_ns,
                r.batch_p50_ns, r.batch_p99_ns,
                static_cast<unsigned long long>(r.batch_delta_malloc),
                static_cast<unsigned long long>(r.batch_delta_free),
                r.alloc_interpose_active ? "true" : "false",
                r.ok ? "true" : "false");
        }
        std::printf("]}\n");
    } else {
        for (const auto& r : rows) {
            std::printf(
                "GATE_BATCH T=%u B=%u | single=%.3f Mops/s (%.1f ns/rel) | batch=%.3f Mops/s (%.1f ns/rel) "
                "| speedup=%.2fx | dMalloc=%llu/%llu\n",
                r.threads, r.batch_size, r.single_mops, r.single_ns_per_rel,
                r.batch_mops, r.batch_ns_per_rel, r.speedup_x,
                static_cast<unsigned long long>(r.batch_delta_malloc),
                static_cast<unsigned long long>(r.batch_delta_free));
        }
    }
    return all_ok ? 0 : 1;
}
