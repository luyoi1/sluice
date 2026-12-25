// Suite 1 Cross-Library Benchmark:
//   Mixed Fast/Slow Workload + Hard 4 MiB Byte Budget + Strict Ordered Commit
//   Compares: Sluice (Engine + ByteGate(25% fast reserve) + ResourceLane + OrderedCommitter)
//         vs: Standalone Asio (asio::thread_pool + FIFO byte budget + std::map reorder)
//
// Workload (spec_wave3.md §3B.1):
//   - 4 worker threads
//   - 90% short requests (4 KiB, ~20 us compute) + 10% large requests (1 MiB, ~2 ms compute)
//   - Hard memory budget: 4 MiB
//   - Out-of-order parallel execution -> strict ordinal 0..N-1 ordered commit
//   - Metrics: Short-Task E2E P50/P99 (us), Large-Task E2E P50/P99 (us),
//              Peak RSS (VmHWM MiB), steady-state delta_malloc/delta_free, throughput (req/s).

#include <sluice/sluice.hpp>

#if SLUICE_CROSS_HAS_ASIO
#  include <asio.hpp>
#endif

#include <algorithm>
#include <atomic>
#include <chrono>
#include <cmath>
#include <condition_variable>
#include <cstdint>
#include <cstdio>
#include <cstdlib>
#include <cstring>
#include <fstream>
#include <iomanip>
#include <map>
#include <mutex>
#include <new>
#include <sstream>
#include <string>
#include <thread>
#include <vector>

extern "C" uint64_t sluice_test_malloc_calls() noexcept;
extern "C" uint64_t sluice_test_free_calls() noexcept;
extern "C" int sluice_test_alloc_interpose_active() noexcept;

namespace {

using Clock = std::chrono::steady_clock;

inline uint64_t now_ns() noexcept {
    return static_cast<uint64_t>(
        std::chrono::duration_cast<std::chrono::nanoseconds>(
            Clock::now().time_since_epoch())
            .count());
}

uint64_t read_proc_vmhwm_bytes() noexcept {
#if defined(__linux__)
    std::FILE* fp = std::fopen("/proc/self/status", "r");
    if (fp == nullptr) {
        return 0ULL;
    }
    char line[256];
    uint64_t hwm_kb = 0ULL;
    while (std::fgets(line, static_cast<int>(sizeof(line)), fp) != nullptr) {
        unsigned long long val_kb = 0ULL;
        if (std::sscanf(line, "VmHWM: %llu kB", &val_kb) == 1) {
            hwm_kb = static_cast<uint64_t>(val_kb);
            break;
        }
    }
    std::fclose(fp);
    return hwm_kb * 1024ULL;
#else
    return 0ULL;
#endif
}

uint64_t next_splitmix64(uint64_t& state) noexcept {
    state += 0x9E3779B97F4A7C15ULL;
    uint64_t z = state;
    z = (z ^ (z >> 30u)) * 0xBF58476D1CE4E5B9ULL;
    z = (z ^ (z >> 27u)) * 0x94D049BB133111EBULL;
    return z ^ (z >> 31u);
}

uint64_t fold_commit_hash(uint64_t acc, uint32_t ord, uint64_t checksum) noexcept {
    return (acc * 1315423911ULL) ^ (checksum + static_cast<uint64_t>(ord));
}

struct WorkloadItem {
    uint32_t ordinal = 0u;
    bool     is_short = true;
    size_t   bytes = 4096u;
    uint64_t compute_iters = 0ULL;
};

uint64_t run_compute_kernel(uint8_t* buf, size_t nbytes, uint32_t ord, uint64_t iters) noexcept {
    constexpr size_t kPageStride = 4096u;
    uint64_t state = 14695981039346656037ULL ^ static_cast<uint64_t>(ord);
    for (size_t off = 0u; off < nbytes; off += kPageStride) {
        const uint8_t v = static_cast<uint8_t>((ord * 131u + (off >> 12)) & 0xFFu);
        buf[off] = v;
        state ^= static_cast<uint64_t>(v);
        state *= 1099511628211ULL;
    }
    size_t idx = 0u;
    for (uint64_t i = 0ULL; i < iters; ++i) {
        state ^= state << 13u;
        state ^= state >> 7u;
        state ^= state << 17u;
        if (nbytes >= kPageStride) {
            idx = (idx + kPageStride) % nbytes;
            state += static_cast<uint64_t>(buf[idx]);
        }
    }
    return state;
}

uint64_t calibrate_iters_per_us() noexcept {
    std::vector<uint8_t> buf(4096u, 0u);
    constexpr uint64_t kBatch = 200000ULL;
    const uint64_t t0 = now_ns();
    volatile uint64_t sink = run_compute_kernel(buf.data(), buf.size(), 1u, kBatch);
    (void)sink;
    const uint64_t dt_ns = now_ns() - t0;
    if (dt_ns == 0u) {
        return 50ULL;
    }
    const uint64_t per_us = (kBatch * 1000ULL) / dt_ns;
    return std::max<uint64_t>(per_us, 8ULL);
}

std::vector<WorkloadItem> build_workload(uint32_t total_tasks, uint64_t iters_per_us, uint64_t seed) {
    const uint32_t large_n = std::max<uint32_t>(1u, total_tasks / 10u);
    const uint32_t short_n = total_tasks - large_n;

    std::vector<uint8_t> flags;
    flags.reserve(total_tasks);
    for (uint32_t i = 0u; i < short_n; ++i) flags.push_back(1u);
    for (uint32_t i = 0u; i < large_n; ++i) flags.push_back(0u);

    uint64_t rng = seed ^ 0xA5A5A5A55A5A5A5AULL;
    for (size_t i = flags.size(); i > 1u; --i) {
        const size_t j = static_cast<size_t>(next_splitmix64(rng) % static_cast<uint64_t>(i));
        std::swap(flags[i - 1u], flags[j]);
    }

    std::vector<WorkloadItem> items;
    items.reserve(total_tasks);
    for (uint32_t i = 0u; i < total_tasks; ++i) {
        WorkloadItem w{};
        w.ordinal = i;
        w.is_short = (flags[i] != 0u);
        w.bytes = w.is_short ? (4u * 1024u) : (1024u * 1024u);
        // 20 us for short, 2000 us (2 ms) for large
        w.compute_iters = (w.is_short ? 20ULL : 2000ULL) * iters_per_us;
        items.push_back(w);
    }
    return items;
}

double percentile_us(std::vector<uint64_t> ns_vals, double q) noexcept {
    if (ns_vals.empty()) {
        return 0.0;
    }
    std::sort(ns_vals.begin(), ns_vals.end());
    const double pos = q * static_cast<double>(ns_vals.size() - 1u);
    const size_t lo = static_cast<size_t>(std::floor(pos));
    const size_t hi = std::min(lo + 1u, ns_vals.size() - 1u);
    const double frac = pos - static_cast<double>(lo);
    const double ns = static_cast<double>(ns_vals[lo]) * (1.0 - frac) +
                      static_cast<double>(ns_vals[hi]) * frac;
    return ns / 1000.0;
}

struct Suite1Result {
    std::string backend;
    uint32_t threads = 4u;
    uint32_t total_tasks = 0u;
    uint32_t short_tasks = 0u;
    uint32_t large_tasks = 0u;
    double wall_ms = 0.0;
    double throughput_rps = 0.0;
    double short_e2e_p50_us = 0.0;
    double short_e2e_p99_us = 0.0;
    double large_e2e_p50_us = 0.0;
    double large_e2e_p99_us = 0.0;
    double peak_rss_mib = 0.0;
    uint64_t delta_malloc = 0ULL;
    uint64_t delta_free = 0ULL;
    bool alloc_interpose_active = false;
    uint64_t commit_hash = 0ULL;
    bool ok = false;
};

// ---------------------------------------------------------------------------
// Backend A: Sluice (zero steady-state heap allocations)
// ---------------------------------------------------------------------------
struct SluiceArtifact {
    uint32_t ord = 0u;
    uint64_t checksum = 0ULL;
};

struct SluiceCommitState {
    uint32_t expected_ord = 0u;
    uint64_t commit_hash = 0ULL;
    bool     ok = true;
};

struct SluiceShared {
    slc_engine_t    eng = nullptr;
    slc_gate_t      gate = nullptr;
    slc_lane_t      lane = nullptr;
    slc_committer_t committer = nullptr;
    const std::vector<WorkloadItem>* items = nullptr;
    std::vector<uint64_t>* ready_e2e_ns = nullptr;
    std::vector<uint64_t>* submit_ts_ns = nullptr;
    std::vector<SluiceArtifact>* artifacts = nullptr;
    std::vector<slc_task_node_t>* task_nodes = nullptr;
    // Per-permit preallocated 1 MiB scratch buffers (4 permits -> 4 MiB total, zero hot-path malloc)
    std::vector<std::vector<uint8_t>>* permit_bufs = nullptr;
    std::atomic<uint32_t> pending_admissions{0u};
    std::mutex admit_mu;
    std::condition_variable admit_cv;
    std::atomic<bool> had_error{false};
};

struct SluiceTaskCtx {
    SluiceShared*     sh = nullptr;
    uint32_t          idx = 0u;
    slc_lease_token_t lease = 0ULL;
};

void sluice_noop_destroy(void*) noexcept {}

slc_err_t sluice_commit_sink(uint32_t ord, void* raw, void* sink_ctx) noexcept {
    auto* st = static_cast<SluiceCommitState*>(sink_ctx);
    auto* art = static_cast<SluiceArtifact*>(raw);
    if (art == nullptr || art->ord != ord || ord != st->expected_ord) {
        st->ok = false;
        return SLC_ERR_INTERNAL;
    }
    st->commit_hash = fold_commit_hash(st->commit_hash, ord, art->checksum);
    st->expected_ord += 1u;
    return SLC_OK;
}

struct SluiceLeafCtx {
    const WorkloadItem* item = nullptr;
    std::vector<std::vector<uint8_t>>* permit_bufs = nullptr;
    uint64_t checksum = 0ULL;
};

slc_err_t sluice_leaf_work(uint32_t permit_id, void* /*permit_ctx*/, void* raw) noexcept {
    auto* lctx = static_cast<SluiceLeafCtx*>(raw);
    uint8_t* buf = (*lctx->permit_bufs)[permit_id % lctx->permit_bufs->size()].data();
    lctx->checksum = run_compute_kernel(
        buf, lctx->item->bytes, lctx->item->ordinal, lctx->item->compute_iters);
    return SLC_OK;
}

void sluice_task_work(uint32_t /*slot_id*/, void* /*ws*/, void* raw) noexcept {
    auto* ctx = static_cast<SluiceTaskCtx*>(raw);
    SluiceShared* sh = ctx->sh;
    const WorkloadItem& item = (*sh->items)[ctx->idx];

    SluiceLeafCtx lctx{&item, sh->permit_bufs, 0ULL};
    slc_err_t leaf_rc = SLC_ERR_INTERNAL;
    const slc_err_t lrc = slc_lane_run_sync(
        sh->lane, nullptr, item.ordinal,
        item.is_short ? SLC_LANE_FAST : SLC_LANE_SLOW,
        &sluice_leaf_work, &lctx, &leaf_rc);

    (void)slc_gate_release(sh->gate, ctx->lease);
    ctx->lease = 0ULL;

    const uint64_t done_ns = now_ns();
    (*sh->ready_e2e_ns)[ctx->idx] = done_ns - (*sh->submit_ts_ns)[ctx->idx];

    if (lrc != SLC_OK || leaf_rc != SLC_OK) {
        sh->had_error.store(true, std::memory_order_release);
        return;
    }

    SluiceArtifact& art = (*sh->artifacts)[ctx->idx];
    art.ord = item.ordinal;
    art.checksum = lctx.checksum;
    if (slc_committer_submit(sh->committer, item.ordinal, &art) != SLC_OK) {
        sh->had_error.store(true, std::memory_order_release);
    }
}

void sluice_finish_admission(SluiceShared* sh) noexcept {
    if (sh->pending_admissions.fetch_sub(1u, std::memory_order_acq_rel) == 1u) {
        std::lock_guard<std::mutex> lk(sh->admit_mu);
        sh->admit_cv.notify_all();
    }
}

void sluice_on_gate_complete(void* raw, slc_err_t ec, slc_lease_token_t lease) noexcept {
    auto* ctx = static_cast<SluiceTaskCtx*>(raw);
    SluiceShared* sh = ctx->sh;
    if (ec != SLC_OK || lease == 0ULL) {
        sh->had_error.store(true, std::memory_order_release);
        sluice_finish_admission(sh);
        return;
    }
    ctx->lease = lease;
    const WorkloadItem& item = (*sh->items)[ctx->idx];
    const slc_err_t rc = slc_engine_post_node(
        sh->eng,
        &(*sh->task_nodes)[ctx->idx],
        item.is_short ? SLC_PRIO_P0_EGRESS : SLC_PRIO_P1_COMPUTE,
        item.is_short ? SLC_LANE_FAST : SLC_LANE_SLOW,
        &sluice_task_work,
        ctx,
        nullptr);
    if (rc != SLC_OK) {
        (void)slc_gate_release(sh->gate, lease);
        sh->had_error.store(true, std::memory_order_release);
    }
    sluice_finish_admission(sh);
}

Suite1Result run_sluice(const std::vector<WorkloadItem>& items, uint32_t workers) {
    Suite1Result res{};
    res.backend = "sluice";
    res.threads = workers;
    res.total_tasks = static_cast<uint32_t>(items.size());

    const uint32_t n = static_cast<uint32_t>(items.size());
    constexpr int64_t kBudgetBytes = 4LL * 1024LL * 1024LL;
    constexpr int64_t kFastReserveBytes = 1LL * 1024LL * 1024LL; // 25% fast reserve

    slc_engine_options_t eopts{};
    if (slc_engine_options_init(&eopts, sizeof(eopts)) != SLC_OK) return res;
    eopts.compute_threads = workers;
    slc_engine_t eng = nullptr;
    if (slc_engine_create(&eopts, &eng) != SLC_OK) return res;

    slc_gate_options_t gopts{};
    if (slc_gate_options_init(&gopts, sizeof(gopts)) != SLC_OK) {
        (void)slc_engine_destroy(eng, 5000u);
        return res;
    }
    gopts.total_bytes = kBudgetBytes;
    gopts.fast_reserve_bytes = kFastReserveBytes;
    gopts.max_waiters_total = n + 64u;
    slc_gate_t gate = nullptr;
    if (slc_gate_create_ex(eng, &gopts, &gate) != SLC_OK) {
        (void)slc_engine_destroy(eng, 5000u);
        return res;
    }

    slc_lane_options_t lopts{};
    if (slc_lane_options_init(&lopts, sizeof(lopts)) != SLC_OK) {
        (void)slc_gate_destroy(gate);
        (void)slc_engine_destroy(eng, 5000u);
        return res;
    }
    lopts.capacity_k = workers;
    lopts.fast_reserve_k = 1u;
    lopts.max_waiters_total = n + 64u;
    slc_lane_t lane = nullptr;
    if (slc_lane_create_ex(eng, &lopts, &lane) != SLC_OK) {
        (void)slc_gate_destroy(gate);
        (void)slc_engine_destroy(eng, 5000u);
        return res;
    }

    SluiceCommitState cst{};
    slc_committer_t committer = nullptr;
    if (slc_committer_create(
            eng, n, n + 16u, &sluice_commit_sink, &sluice_noop_destroy, &cst, &committer) != SLC_OK) {
        (void)slc_lane_destroy(lane);
        (void)slc_gate_destroy(gate);
        (void)slc_engine_destroy(eng, 5000u);
        return res;
    }

    std::vector<uint64_t> ready_e2e_ns(n, 0u);
    std::vector<uint64_t> submit_ts_ns(n, 0u);
    std::vector<SluiceArtifact> artifacts(n);
    std::vector<slc_task_node_t> task_nodes(n);
    std::vector<slc_op_storage_t> op_storages(n);
    std::vector<slc_op_t> op_handles(n, nullptr);
    std::vector<std::vector<uint8_t>> permit_bufs(workers, std::vector<uint8_t>(1024u * 1024u, 0u));
    for (uint32_t i = 0u; i < n; ++i) {
        (void)slc_task_node_init(&task_nodes[i], sizeof(task_nodes[i]));
    }

    SluiceShared sh{};
    sh.eng = eng;
    sh.gate = gate;
    sh.lane = lane;
    sh.committer = committer;
    sh.items = &items;
    sh.ready_e2e_ns = &ready_e2e_ns;
    sh.submit_ts_ns = &submit_ts_ns;
    sh.artifacts = &artifacts;
    sh.task_nodes = &task_nodes;
    sh.permit_bufs = &permit_bufs;
    sh.pending_admissions.store(n, std::memory_order_relaxed);

    std::vector<SluiceTaskCtx> ctxs(n);
    for (uint32_t i = 0u; i < n; ++i) {
        ctxs[i].sh = &sh;
        ctxs[i].idx = i;
    }

    const int interpose = sluice_test_alloc_interpose_active();
    res.alloc_interpose_active = (interpose != 0);
    const uint64_t m0 = interpose ? sluice_test_malloc_calls() : 0ULL;
    const uint64_t f0 = interpose ? sluice_test_free_calls() : 0ULL;

    const uint64_t t0 = now_ns();
    for (uint32_t i = 0u; i < n; ++i) {
        submit_ts_ns[i] = now_ns();
        slc_lease_token_t immediate_lease = 0ULL;
        const slc_err_t rc = slc_gate_acquire_async(
            gate, nullptr, items[i].ordinal,
            items[i].is_short ? SLC_LANE_FAST : SLC_LANE_SLOW,
            static_cast<int64_t>(items[i].bytes),
            &op_storages[i],
            &sluice_on_gate_complete, &ctxs[i],
            &immediate_lease, &op_handles[i]);
        if (rc == SLC_OK) {
            ctxs[i].lease = immediate_lease;
            const slc_err_t prc = slc_engine_post_node(
                eng, &task_nodes[i],
                items[i].is_short ? SLC_PRIO_P0_EGRESS : SLC_PRIO_P1_COMPUTE,
                items[i].is_short ? SLC_LANE_FAST : SLC_LANE_SLOW,
                &sluice_task_work, &ctxs[i], nullptr);
            if (prc != SLC_OK) {
                (void)slc_gate_release(gate, immediate_lease);
                sh.had_error.store(true, std::memory_order_release);
            }
            sluice_finish_admission(&sh);
        } else if (rc != SLC_PENDING) {
            sh.had_error.store(true, std::memory_order_release);
            sluice_finish_admission(&sh);
        }
    }

    {
        std::unique_lock<std::mutex> lk(sh.admit_mu);
        sh.admit_cv.wait(lk, [&]() {
            return sh.pending_admissions.load(std::memory_order_acquire) == 0u;
        });
    }
    uint32_t err_ord = 0u;
    slc_err_t err_code = SLC_OK;
    const slc_err_t wrc = slc_committer_wait_all(committer, &err_ord, &err_code);
    const uint64_t t1 = now_ns();

    const uint64_t m1 = interpose ? sluice_test_malloc_calls() : 0ULL;
    const uint64_t f1 = interpose ? sluice_test_free_calls() : 0ULL;

    (void)slc_committer_destroy(committer);
    (void)slc_lane_destroy(lane);
    (void)slc_gate_destroy(gate);
    (void)slc_engine_destroy(eng, 5000u);

    std::vector<uint64_t> short_lats, large_lats;
    for (uint32_t i = 0u; i < n; ++i) {
        if (items[i].is_short) short_lats.push_back(ready_e2e_ns[i]);
        else large_lats.push_back(ready_e2e_ns[i]);
    }

    res.short_tasks = static_cast<uint32_t>(short_lats.size());
    res.large_tasks = static_cast<uint32_t>(large_lats.size());
    res.wall_ms = static_cast<double>(t1 - t0) / 1e6;
    res.throughput_rps = (res.wall_ms > 0.0) ? (static_cast<double>(n) / (res.wall_ms / 1000.0)) : 0.0;
    res.short_e2e_p50_us = percentile_us(short_lats, 0.50);
    res.short_e2e_p99_us = percentile_us(short_lats, 0.99);
    res.large_e2e_p50_us = percentile_us(large_lats, 0.50);
    res.large_e2e_p99_us = percentile_us(large_lats, 0.99);
    res.peak_rss_mib = static_cast<double>(read_proc_vmhwm_bytes()) / (1024.0 * 1024.0);
    res.delta_malloc = (m1 >= m0) ? (m1 - m0) : 0ULL;
    res.delta_free = (f1 >= f0) ? (f1 - f0) : 0ULL;
    res.commit_hash = cst.commit_hash;
    res.ok = (wrc == SLC_OK && cst.ok && cst.expected_ord == n && !sh.had_error.load());
    return res;
}

// ---------------------------------------------------------------------------
// Backend B: Standalone Asio (asio::thread_pool + FIFO byte budget + std::map)
// ---------------------------------------------------------------------------
#if SLUICE_CROSS_HAS_ASIO
Suite1Result run_standalone_asio(const std::vector<WorkloadItem>& items, uint32_t workers) {
    Suite1Result res{};
    res.backend = "standalone_asio";
    res.threads = workers;
    res.total_tasks = static_cast<uint32_t>(items.size());

    const uint32_t n = static_cast<uint32_t>(items.size());
    constexpr int64_t kBudgetBytes = 4LL * 1024LL * 1024LL;

    asio::thread_pool pool(workers);
    std::mutex budget_mu;
    std::condition_variable budget_cv;
    int64_t used_bytes = 0;

    std::mutex commit_mu;
    std::condition_variable commit_cv;
    std::map<uint32_t, uint64_t> reorder_map;
    uint32_t next_commit = 0u;
    uint64_t commit_hash = 0ULL;

    std::vector<uint64_t> ready_e2e_ns(n, 0u);
    std::vector<uint64_t> submit_ts_ns(n, 0u);

    const int interpose = sluice_test_alloc_interpose_active();
    res.alloc_interpose_active = (interpose != 0);
    const uint64_t m0 = interpose ? sluice_test_malloc_calls() : 0ULL;
    const uint64_t f0 = interpose ? sluice_test_free_calls() : 0ULL;

    const uint64_t t0 = now_ns();
    for (uint32_t i = 0u; i < n; ++i) {
        submit_ts_ns[i] = now_ns();
        const WorkloadItem item = items[i];
        asio::post(pool, [&, i, item]() {
            // Standard FIFO byte-budget admission (no fast-lane reserve)
            {
                std::unique_lock<std::mutex> lk(budget_mu);
                budget_cv.wait(lk, [&]() {
                    return used_bytes + static_cast<int64_t>(item.bytes) <= kBudgetBytes;
                });
                used_bytes += static_cast<int64_t>(item.bytes);
            }

            std::vector<uint8_t> buf(item.bytes, 0u);
            const uint64_t csum = run_compute_kernel(buf.data(), buf.size(), item.ordinal, item.compute_iters);
            buf.clear();
            buf.shrink_to_fit();

            {
                std::lock_guard<std::mutex> lk(budget_mu);
                used_bytes -= static_cast<int64_t>(item.bytes);
            }
            budget_cv.notify_all();

            ready_e2e_ns[i] = now_ns() - submit_ts_ns[i];

            {
                std::lock_guard<std::mutex> lk(commit_mu);
                reorder_map.emplace(item.ordinal, csum);
                while (true) {
                    auto it = reorder_map.find(next_commit);
                    if (it == reorder_map.end()) break;
                    commit_hash = fold_commit_hash(commit_hash, next_commit, it->second);
                    reorder_map.erase(it);
                    ++next_commit;
                }
                if (next_commit == n) {
                    commit_cv.notify_all();
                }
            }
        });
    }

    {
        std::unique_lock<std::mutex> lk(commit_mu);
        commit_cv.wait(lk, [&]() { return next_commit == n; });
    }
    pool.join();
    const uint64_t t1 = now_ns();

    const uint64_t m1 = interpose ? sluice_test_malloc_calls() : 0ULL;
    const uint64_t f1 = interpose ? sluice_test_free_calls() : 0ULL;

    std::vector<uint64_t> short_lats, large_lats;
    for (uint32_t i = 0u; i < n; ++i) {
        if (items[i].is_short) short_lats.push_back(ready_e2e_ns[i]);
        else large_lats.push_back(ready_e2e_ns[i]);
    }

    res.short_tasks = static_cast<uint32_t>(short_lats.size());
    res.large_tasks = static_cast<uint32_t>(large_lats.size());
    res.wall_ms = static_cast<double>(t1 - t0) / 1e6;
    res.throughput_rps = (res.wall_ms > 0.0) ? (static_cast<double>(n) / (res.wall_ms / 1000.0)) : 0.0;
    res.short_e2e_p50_us = percentile_us(short_lats, 0.50);
    res.short_e2e_p99_us = percentile_us(short_lats, 0.99);
    res.large_e2e_p50_us = percentile_us(large_lats, 0.50);
    res.large_e2e_p99_us = percentile_us(large_lats, 0.99);
    res.peak_rss_mib = static_cast<double>(read_proc_vmhwm_bytes()) / (1024.0 * 1024.0);
    res.delta_malloc = (m1 >= m0) ? (m1 - m0) : 0ULL;
    res.delta_free = (f1 >= f0) ? (f1 - f0) : 0ULL;
    res.commit_hash = commit_hash;
    res.ok = (next_commit == n && reorder_map.empty());
    return res;
}
#endif

std::string result_to_json(const Suite1Result& r) {
    std::ostringstream oss;
    oss << std::fixed << std::setprecision(2);
    oss << "{"
        << "\"backend\":\"" << r.backend << "\","
        << "\"threads\":" << r.threads << ","
        << "\"total_tasks\":" << r.total_tasks << ","
        << "\"short_tasks\":" << r.short_tasks << ","
        << "\"large_tasks\":" << r.large_tasks << ","
        << "\"wall_ms\":" << r.wall_ms << ","
        << "\"throughput_rps\":" << r.throughput_rps << ","
        << "\"short_e2e_p50_us\":" << r.short_e2e_p50_us << ","
        << "\"short_e2e_p99_us\":" << r.short_e2e_p99_us << ","
        << "\"large_e2e_p50_us\":" << r.large_e2e_p50_us << ","
        << "\"large_e2e_p99_us\":" << r.large_e2e_p99_us << ","
        << "\"peak_rss_mib\":" << r.peak_rss_mib << ","
        << "\"delta_malloc\":" << r.delta_malloc << ","
        << "\"delta_free\":" << r.delta_free << ","
        << "\"alloc_interpose_active\":" << (r.alloc_interpose_active ? "true" : "false") << ","
        << "\"commit_hash\":" << r.commit_hash << ","
        << "\"ok\":" << (r.ok ? "true" : "false")
        << "}";
    return oss.str();
}

} // namespace

int main(int argc, char** argv) {
    std::string mode = "all";
    uint32_t tasks = 400u;
    uint32_t workers = 4u;
    uint64_t seed = 42ULL;
    uint64_t forced_iters_per_us = 0ULL;
    bool smoke = false;

    for (int i = 1; i < argc; ++i) {
        if (std::strcmp(argv[i], "--mode") == 0 && i + 1 < argc) {
            mode = argv[++i];
        } else if (std::strcmp(argv[i], "--tasks") == 0 && i + 1 < argc) {
            tasks = static_cast<uint32_t>(std::max(10, std::atoi(argv[++i])));
        } else if (std::strcmp(argv[i], "--workers") == 0 && i + 1 < argc) {
            workers = static_cast<uint32_t>(std::max(1, std::atoi(argv[++i])));
        } else if (std::strcmp(argv[i], "--seed") == 0 && i + 1 < argc) {
            seed = static_cast<uint64_t>(std::strtoull(argv[++i], nullptr, 10));
        } else if (std::strcmp(argv[i], "--iters-per-us") == 0 && i + 1 < argc) {
            forced_iters_per_us = static_cast<uint64_t>(std::strtoull(argv[++i], nullptr, 10));
        } else if (std::strcmp(argv[i], "--smoke") == 0) {
            smoke = true;
            tasks = 100u;
        }
    }
    (void)smoke;

    const uint64_t iters_per_us =
        (forced_iters_per_us > 0ULL) ? forced_iters_per_us : calibrate_iters_per_us();
    const auto workload = build_workload(tasks, iters_per_us, seed);

    std::vector<Suite1Result> results;
    if (mode == "all" || mode == "sluice") {
        results.push_back(run_sluice(workload, workers));
    }
#if SLUICE_CROSS_HAS_ASIO
    if (mode == "all" || mode == "asio") {
        results.push_back(run_standalone_asio(workload, workers));
    }
#endif

    // Verify commit hash parity when both ran
    if (results.size() == 2u && results[0].ok && results[1].ok) {
        if (results[0].commit_hash != results[1].commit_hash) {
            std::fprintf(stderr, "FATAL: commit hash mismatch between sluice and standalone_asio!\n");
            return 1;
        }
    }

    std::printf("{\"suite\":\"suite1_mixed_backpressure\",\"results\":[");
    for (size_t i = 0u; i < results.size(); ++i) {
        if (i > 0u) std::printf(",");
        std::printf("%s", result_to_json(results[i]).c_str());
    }
    std::printf("]}\n");

    for (const auto& r : results) {
        if (!r.ok) return 1;
    }
    return 0;
}
