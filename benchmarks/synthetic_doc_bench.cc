#include <sluice/sluice.hpp>

#include <algorithm>
#include <atomic>
#include <cctype>
#include <cerrno>
#include <chrono>
#include <cmath>
#include <condition_variable>
#include <cstdint>
#include <cstdio>
#include <cstdlib>
#include <cstring>
#include <deque>
#include <fstream>
#include <iomanip>
#include <limits>
#include <memory>
#include <mutex>
#include <new>
#include <string>
#include <thread>
#include <vector>

#if defined(__linux__)
#include <sys/mman.h>
#include <unistd.h>
#elif defined(_WIN32)
#if !defined(_WIN32_WINNT) || (_WIN32_WINNT < 0x0601)
#  undef _WIN32_WINNT
#  define _WIN32_WINNT 0x0601
#endif
#if !defined(WINVER) || (WINVER < 0x0601)
#  undef WINVER
#  define WINVER 0x0601
#endif
#ifndef WIN32_LEAN_AND_MEAN
#define WIN32_LEAN_AND_MEAN
#endif
#ifndef NOMINMAX
#define NOMINMAX
#endif
#include <windows.h>
#include <psapi.h>
#endif

namespace {

using Clock = std::chrono::steady_clock;

struct BenchConfig {
    uint32_t tasks = 48u;
    uint32_t workers = 5u;
    uint32_t lanes = 5u;
    uint32_t fast_reserve_lanes = 1u;
    int64_t  budget_mb = 256;
    int64_t  fast_reserve_mb = 64;
    uint64_t seed = 42ULL;
    uint32_t scale_ms = 10u;
    std::string out_json;
};

struct DocTask {
    uint32_t ordinal = 0u;
    uint32_t pages = 1u;
    bool     is_short = false;
    slc_lane_class_t lane_cls = SLC_LANE_SLOW;
    size_t   ws_bytes = 0u;
    int64_t  est_bytes = 0;
    uint64_t work_iters = 0ULL;
};

struct ModeMetrics {
    std::string name;
    double   wall_ms = 0.0;
    double   tasks_per_min = 0.0;
    double   short_ready_p50_ms = 0.0;
    double   short_ready_p95_ms = 0.0;
    double   short_ready_p99_ms = 0.0;
    double   short_commit_p50_ms = 0.0;
    double   short_commit_p95_ms = 0.0;
    double   short_commit_p99_ms = 0.0;
    double   long_ready_p50_ms = 0.0;
    double   long_ready_p95_ms = 0.0;
    double   long_ready_p99_ms = 0.0;
    double   peak_ws_mib = 0.0;
    double   peak_rss_mib = 0.0;
    double   baseline_rss_mib = 0.0;
    double   process_vmhwm_mib = 0.0;
    bool     ordered_commit_ok = false;
    uint32_t committed_count = 0u;
    uint64_t commit_hash = 0ULL;
    uint64_t total_iters_done = 0ULL;
    bool     ok = false;

    /* Populated for sluice mode via SLUICE_1.1 get_stats() */
    int64_t  gate_max_used_sampled_bytes = 0;
    uint64_t gate_stats_sample_failures = 0ULL;
    uint64_t engine_completed_tasks = 0ULL;
    uint64_t gate_total_grants = 0ULL;
    uint64_t gate_fast_skips = 0ULL;
    uint64_t lane_total_runs = 0ULL;
    uint32_t committer_next_ord = 0u;
    uint64_t group_completed_tasks = 0ULL;
};

uint64_t read_proc_rss_bytes() noexcept {
#if defined(__linux__)
    std::FILE* fp = std::fopen("/proc/self/statm", "r");
    if (fp == nullptr) {
        return 0ULL;
    }
    unsigned long long total_pages = 0ULL;
    unsigned long long rss_pages = 0ULL;
    const int n = std::fscanf(fp, "%llu %llu", &total_pages, &rss_pages);
    std::fclose(fp);
    if (n != 2) {
        return 0ULL;
    }
    const long page_sz = ::sysconf(_SC_PAGESIZE);
    if (page_sz <= 0) {
        return 0ULL;
    }
    return static_cast<uint64_t>(rss_pages) * static_cast<uint64_t>(page_sz);
#elif defined(_WIN32)
    PROCESS_MEMORY_COUNTERS pmc{};
    pmc.cb = static_cast<DWORD>(sizeof(pmc));
    if (::K32GetProcessMemoryInfo(::GetCurrentProcess(), &pmc, pmc.cb) != 0) {
        return static_cast<uint64_t>(pmc.WorkingSetSize);
    }
    return 0ULL;
#else
    return 0ULL;
#endif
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
#elif defined(_WIN32)
    PROCESS_MEMORY_COUNTERS pmc{};
    pmc.cb = static_cast<DWORD>(sizeof(pmc));
    if (::K32GetProcessMemoryInfo(::GetCurrentProcess(), &pmc, pmc.cb) != 0) {
        return static_cast<uint64_t>(pmc.PeakWorkingSetSize);
    }
    return 0ULL;
#else
    return 0ULL;
#endif
}

void update_max_atomic(std::atomic<uint64_t>& target, uint64_t val) noexcept {
    uint64_t cur = target.load(std::memory_order_relaxed);
    while (val > cur && !target.compare_exchange_weak(
                            cur, val, std::memory_order_relaxed, std::memory_order_relaxed)) {
    }
}

void update_max_atomic_i64(std::atomic<int64_t>& target, int64_t val) noexcept {
    int64_t cur = target.load(std::memory_order_relaxed);
    while (val > cur && !target.compare_exchange_weak(
                            cur, val, std::memory_order_relaxed, std::memory_order_relaxed)) {
    }
}

struct WsTracker {
    std::atomic<uint64_t> live_bytes{0ULL};
    std::atomic<uint64_t> peak_ws_bytes{0ULL};
    std::atomic<uint64_t> peak_rss_bytes{0ULL};
    uint64_t baseline_rss_bytes = 0ULL;

    void reset() noexcept {
        live_bytes.store(0ULL, std::memory_order_relaxed);
        peak_ws_bytes.store(0ULL, std::memory_order_relaxed);
        baseline_rss_bytes = read_proc_rss_bytes();
        peak_rss_bytes.store(baseline_rss_bytes, std::memory_order_relaxed);
    }

    void on_alloc(size_t bytes) noexcept {
        const uint64_t cur =
            live_bytes.fetch_add(static_cast<uint64_t>(bytes), std::memory_order_relaxed) +
            static_cast<uint64_t>(bytes);
        update_max_atomic(peak_ws_bytes, cur);
    }

    void sample_rss() noexcept {
        update_max_atomic(peak_rss_bytes, read_proc_rss_bytes());
    }

    void on_free(size_t bytes) noexcept {
        live_bytes.fetch_sub(static_cast<uint64_t>(bytes), std::memory_order_relaxed);
    }
};

struct MappedBuffer {
    uint8_t* data = nullptr;
    size_t   bytes = 0u;
#if defined(__linux__)
    bool     is_mmap = false;
#endif

    bool allocate(size_t nbytes) noexcept {
        bytes = nbytes;
        if (nbytes == 0u) {
            return true;
        }
#if defined(__linux__)
        void* p = ::mmap(nullptr, nbytes, PROT_READ | PROT_WRITE,
                         MAP_PRIVATE | MAP_ANONYMOUS, -1, 0);
        if (p == MAP_FAILED) {
            data = nullptr;
            bytes = 0u;
            return false;
        }
        data = static_cast<uint8_t*>(p);
        is_mmap = true;
        return true;
#else
        data = new (std::nothrow) uint8_t[nbytes];
        if (data == nullptr) {
            bytes = 0u;
            return false;
        }
        return true;
#endif
    }

    void release() noexcept {
        if (data == nullptr) {
            return;
        }
#if defined(__linux__)
        if (is_mmap) {
            (void)::munmap(data, bytes);
            is_mmap = false;
        }
#else
        delete[] data;
#endif
        data = nullptr;
        bytes = 0u;
    }

    ~MappedBuffer() noexcept {
        release();
    }
};

uint64_t run_compute_kernel(const uint8_t* buf, size_t ws_bytes, uint64_t seed_state,
                            uint64_t iters) noexcept {
    constexpr size_t kPageStride = 4096u;
    uint64_t state = seed_state | 1ULL;
    size_t idx = 0u;
    for (uint64_t i = 0ULL; i < iters; ++i) {
        state ^= state << 13u;
        state ^= state >> 7u;
        state ^= state << 17u;
        if (ws_bytes >= kPageStride) {
            idx = (idx + kPageStride) % ws_bytes;
            state += static_cast<uint64_t>(buf[idx]);
        }
    }
    return state;
}

uint64_t calibrate_iters_per_ms() noexcept {
    constexpr size_t kCalBytes = 64u * 1024u;
    MappedBuffer cal_buf;
    if (!cal_buf.allocate(kCalBytes)) {
        return 4096ULL;
    }
    for (size_t off = 0u; off < kCalBytes; off += 4096u) {
        cal_buf.data[off] = static_cast<uint8_t>((off >> 12) & 0xFFu);
    }
    constexpr uint64_t kBatch = 16384ULL;
    const auto t0 = Clock::now();
    const auto target_end = t0 + std::chrono::milliseconds(10);
    uint64_t total = 0ULL;
    uint64_t state = 0x9E3779B97F4A7C15ULL;
    do {
        state = run_compute_kernel(cal_buf.data, kCalBytes, state, kBatch);
        total += kBatch;
    } while (Clock::now() < target_end);
    const auto elapsed_us = std::chrono::duration_cast<std::chrono::microseconds>(
        Clock::now() - t0).count();
    volatile uint64_t sink = state;
    (void)sink;
    cal_buf.release();

    if (elapsed_us <= 0) {
        return 4096ULL;
    }
    const uint64_t per_ms = (total * 1000ULL) / static_cast<uint64_t>(elapsed_us);
    return std::max<uint64_t>(per_ms, 1024ULL);
}

uint64_t run_doc_compute(const DocTask& task, WsTracker& tracker,
                         uint64_t& out_iters_done, bool& out_alloc_ok) noexcept {
    out_iters_done = 0ULL;
    out_alloc_ok = false;

    MappedBuffer buf;
    if (!buf.allocate(task.ws_bytes)) {
        return 0ULL;
    }
    out_alloc_ok = true;
    tracker.on_alloc(task.ws_bytes);

    constexpr size_t kPageStride = 4096u;
    uint64_t checksum = 14695981039346656037ULL ^ static_cast<uint64_t>(task.ordinal);
    for (size_t off = 0u; off < task.ws_bytes; off += kPageStride) {
        const uint8_t v = static_cast<uint8_t>((task.ordinal * 131u + (off >> 12)) & 0xFFu);
        buf.data[off] = v;
        checksum ^= static_cast<uint64_t>(v);
        checksum *= 1099511628211ULL;
    }
    if (task.ws_bytes > 0u) {
        buf.data[task.ws_bytes - 1u] = static_cast<uint8_t>(task.pages & 0xFFu);
        checksum ^= static_cast<uint64_t>(buf.data[task.ws_bytes - 1u]);
    }
    tracker.sample_rss();

    /* Fixed deterministic iteration count strictly proportional to pages * scale_ms,
     * folded directly into checksum so all modes are verified to perform identical work. */
    if (task.work_iters > 0ULL) {
        const uint64_t final_state = run_compute_kernel(
            buf.data, task.ws_bytes, checksum, task.work_iters);
        checksum ^= final_state;
        out_iters_done = task.work_iters;
    }

    buf.release();
    tracker.on_free(task.ws_bytes);
    return checksum;
}

/* Self-contained SplitMix64 PRNG so workload generation is identical across libstdc++ and libc++. */
uint64_t next_splitmix64(uint64_t& state) noexcept {
    state += 0x9E3779B97F4A7C15ULL;
    uint64_t z = state;
    z = (z ^ (z >> 30u)) * 0xBF58476D1CE4E5B9ULL;
    z = (z ^ (z >> 27u)) * 0x94D049BB133111EBULL;
    return z ^ (z >> 31u);
}

uint32_t rand_range_u32(uint64_t& state, uint32_t lo, uint32_t hi) noexcept {
    const uint32_t span = (hi - lo) + 1u;
    const uint64_t r = next_splitmix64(state);
    return lo + static_cast<uint32_t>(r % static_cast<uint64_t>(span));
}

std::vector<DocTask> build_workload(const BenchConfig& cfg,
                                    uint64_t iters_per_ms,
                                    uint32_t& out_short_count,
                                    uint32_t& out_long_count,
                                    uint64_t& out_total_pages,
                                    int64_t& out_max_fast_est,
                                    int64_t& out_max_slow_est) {
    uint32_t short_n = 0u;
    if (cfg.tasks >= 3u) {
        short_n = cfg.tasks / 3u;
    } else if (cfg.tasks == 2u) {
        short_n = 1u;
    }
    const uint32_t long_n = cfg.tasks - short_n;
    out_short_count = short_n;
    out_long_count = long_n;

    uint64_t rng = cfg.seed ^ 0xA5A5A5A55A5A5A5AULL;
    std::vector<uint32_t> pages_list;
    pages_list.reserve(cfg.tasks);

    for (uint32_t i = 0u; i < short_n; ++i) {
        pages_list.push_back(1u + (i % 4u));
    }

    const uint32_t med_n = (long_n * 2u) / 3u;
    for (uint32_t i = 0u; i < long_n; ++i) {
        pages_list.push_back((i < med_n)
                             ? rand_range_u32(rng, 5u, 18u)
                             : rand_range_u32(rng, 19u, 50u));
    }

    /* Deterministic Fisher-Yates shuffle */
    for (size_t i = pages_list.size(); i > 1u; --i) {
        const size_t j = static_cast<size_t>(
            next_splitmix64(rng) % static_cast<uint64_t>(i));
        std::swap(pages_list[i - 1u], pages_list[j]);
    }

    std::vector<DocTask> tasks;
    tasks.reserve(cfg.tasks);
    uint64_t total_pages = 0ULL;
    int64_t max_fast_est = 0;
    int64_t max_slow_est = 0;
    for (uint32_t ord = 0u; ord < cfg.tasks; ++ord) {
        const uint32_t p = pages_list[ord];
        total_pages += p;
        DocTask t;
        t.ordinal = ord;
        t.pages = p;
        t.is_short = (p <= 4u);
        t.lane_cls = t.is_short ? SLC_LANE_FAST : SLC_LANE_SLOW;
        const uint64_t ws_mib = std::min<uint64_t>(8ULL + 2ULL * static_cast<uint64_t>(p), 64ULL);
        t.ws_bytes = static_cast<size_t>(ws_mib * 1024ULL * 1024ULL);
        t.est_bytes = static_cast<int64_t>(t.ws_bytes);
        t.work_iters = static_cast<uint64_t>(p) * static_cast<uint64_t>(cfg.scale_ms) * iters_per_ms;
        if (t.is_short) {
            max_fast_est = std::max(max_fast_est, t.est_bytes);
        } else {
            max_slow_est = std::max(max_slow_est, t.est_bytes);
        }
        tasks.push_back(t);
    }
    out_total_pages = total_pages;
    out_max_fast_est = max_fast_est;
    out_max_slow_est = max_slow_est;
    return tasks;
}

double compute_percentile(std::vector<double> vals, double q) noexcept {
    if (vals.empty()) {
        return 0.0;
    }
    std::sort(vals.begin(), vals.end());
    if (vals.size() == 1u) {
        return vals[0];
    }
    const double pos = q * static_cast<double>(vals.size() - 1u);
    const size_t lo = static_cast<size_t>(std::floor(pos));
    const size_t hi = static_cast<size_t>(std::ceil(pos));
    const double frac = pos - static_cast<double>(lo);
    return vals[lo] * (1.0 - frac) + vals[hi] * frac;
}

void finalize_latencies(const std::vector<DocTask>& tasks,
                        const std::vector<double>& ready_ms,
                        const std::vector<double>& commit_ms,
                        const WsTracker& tracker,
                        double wall_ms,
                        uint32_t committed_count,
                        ModeMetrics& m) {
    m.wall_ms = wall_ms;
    m.committed_count = committed_count;
    m.tasks_per_min = (wall_ms > 0.0 && committed_count > 0u)
        ? (static_cast<double>(committed_count) / (wall_ms / 60000.0))
        : 0.0;

    std::vector<double> short_ready;
    std::vector<double> short_commit;
    std::vector<double> long_ready;
    for (size_t i = 0u; i < tasks.size(); ++i) {
        if (tasks[i].is_short) {
            if (ready_ms[i] >= 0.0) {
                short_ready.push_back(ready_ms[i]);
            }
            if (commit_ms[i] >= 0.0) {
                short_commit.push_back(commit_ms[i]);
            }
        } else {
            if (ready_ms[i] >= 0.0) {
                long_ready.push_back(ready_ms[i]);
            }
        }
    }
    m.short_ready_p50_ms = compute_percentile(short_ready, 0.50);
    m.short_ready_p95_ms = compute_percentile(short_ready, 0.95);
    m.short_ready_p99_ms = compute_percentile(short_ready, 0.99);
    m.short_commit_p50_ms = compute_percentile(short_commit, 0.50);
    m.short_commit_p95_ms = compute_percentile(short_commit, 0.95);
    m.short_commit_p99_ms = compute_percentile(short_commit, 0.99);
    m.long_ready_p50_ms = compute_percentile(long_ready, 0.50);
    m.long_ready_p95_ms = compute_percentile(long_ready, 0.95);
    m.long_ready_p99_ms = compute_percentile(long_ready, 0.99);

    constexpr double kMiB = 1024.0 * 1024.0;
    m.peak_ws_mib = static_cast<double>(tracker.peak_ws_bytes.load(std::memory_order_relaxed)) / kMiB;
    m.peak_rss_mib = static_cast<double>(tracker.peak_rss_bytes.load(std::memory_order_relaxed)) / kMiB;
    m.baseline_rss_mib = static_cast<double>(tracker.baseline_rss_bytes) / kMiB;
    m.process_vmhwm_mib = static_cast<double>(read_proc_vmhwm_bytes()) / kMiB;
}

uint64_t fold_commit_hash(uint64_t acc, uint32_t ord, uint64_t checksum) noexcept {
    return (acc * 1315423911ULL) ^ (checksum + static_cast<uint64_t>(ord));
}

ModeMetrics run_serial(const std::vector<DocTask>& tasks) {
    ModeMetrics m;
    m.name = "serial";

    WsTracker tracker;
    tracker.reset();
    std::vector<double> ready_ms(tasks.size(), -1.0);
    std::vector<double> commit_ms(tasks.size(), -1.0);

    uint64_t commit_hash = 0ULL;
    uint64_t total_iters = 0ULL;
    uint32_t expected_ord = 0u;
    bool all_ok = true;

    const auto t0 = Clock::now();
    for (size_t i = 0u; i < tasks.size(); ++i) {
        uint64_t iters_done = 0ULL;
        bool alloc_ok = false;
        const uint64_t csum = run_doc_compute(tasks[i], tracker, iters_done, alloc_ok);
        const auto done = Clock::now();
        const double ms = std::chrono::duration<double, std::milli>(done - t0).count();
        if (!alloc_ok || tasks[i].ordinal != expected_ord) {
            all_ok = false;
            break;
        }
        ready_ms[i] = ms;
        commit_ms[i] = ms;
        total_iters += iters_done;
        commit_hash = fold_commit_hash(commit_hash, tasks[i].ordinal, csum);
        ++expected_ord;
    }
    const auto t1 = Clock::now();

    const double wall_ms = std::chrono::duration<double, std::milli>(t1 - t0).count();
    finalize_latencies(tasks, ready_ms, commit_ms, tracker, wall_ms, expected_ord, m);
    m.commit_hash = commit_hash;
    m.total_iters_done = total_iters;
    m.ordered_commit_ok = all_ok && (expected_ord == tasks.size());
    m.ok = m.ordered_commit_ok;
    return m;
}

ModeMetrics run_fifo(const std::vector<DocTask>& tasks, uint32_t workers) {
    ModeMetrics m;
    m.name = "fifo";

    WsTracker tracker;
    tracker.reset();

    const uint32_t n = static_cast<uint32_t>(tasks.size());
    std::vector<double> ready_ms(n, -1.0);
    std::vector<double> commit_ms(n, -1.0);
    std::vector<uint64_t> ready_csum(n, 0ULL);
    std::vector<uint8_t> ready_flag(n, 0u);
    std::vector<uint8_t> ready_ok(n, 0u);

    std::mutex q_mu;
    std::condition_variable q_cv;
    std::deque<uint32_t> fifo_q;
    bool stop = false;
    bool start_go = false;

    std::mutex commit_mu;
    uint32_t next_commit = 0u;
    uint64_t commit_hash = 0ULL;
    std::atomic<uint64_t> total_iters{0ULL};
    std::atomic<bool> alloc_failed{false};

    for (uint32_t i = 0u; i < n; ++i) {
        fifo_q.push_back(i);
    }

    Clock::time_point t0{};
    std::vector<std::thread> pool;
    pool.reserve(workers);
    for (uint32_t w = 0u; w < workers; ++w) {
        pool.emplace_back([&]() {
            for (;;) {
                uint32_t idx = 0u;
                {
                    std::unique_lock<std::mutex> lk(q_mu);
                    q_cv.wait(lk, [&]() { return stop || (start_go && !fifo_q.empty()); });
                    if (stop && fifo_q.empty()) {
                        return;
                    }
                    if (fifo_q.empty()) {
                        continue;
                    }
                    idx = fifo_q.front();
                    fifo_q.pop_front();
                }

                uint64_t iters_done = 0ULL;
                bool alloc_ok = false;
                const uint64_t csum = run_doc_compute(tasks[idx], tracker, iters_done, alloc_ok);
                const auto done = Clock::now();
                ready_ms[idx] = std::chrono::duration<double, std::milli>(done - t0).count();
                if (!alloc_ok) {
                    alloc_failed.store(true, std::memory_order_release);
                } else {
                    total_iters.fetch_add(iters_done, std::memory_order_relaxed);
                }

                {
                    std::lock_guard<std::mutex> clk(commit_mu);
                    ready_csum[idx] = csum;
                    ready_ok[idx] = alloc_ok ? 1u : 0u;
                    ready_flag[idx] = 1u;
                    while (next_commit < n && ready_flag[next_commit] != 0u) {
                        if (ready_ok[next_commit] == 0u) {
                            break;
                        }
                        commit_ms[next_commit] = std::chrono::duration<double, std::milli>(
                            Clock::now() - t0).count();
                        commit_hash = fold_commit_hash(
                            commit_hash, next_commit, ready_csum[next_commit]);
                        ++next_commit;
                    }
                }
            }
        });
    }

    {
        std::lock_guard<std::mutex> lk(q_mu);
        t0 = Clock::now();
        start_go = true;
        stop = true;
    }
    q_cv.notify_all();

    for (auto& th : pool) {
        th.join();
    }
    const auto t1 = Clock::now();

    const double wall_ms = std::chrono::duration<double, std::milli>(t1 - t0).count();
    finalize_latencies(tasks, ready_ms, commit_ms, tracker, wall_ms, next_commit, m);
    m.commit_hash = commit_hash;
    m.total_iters_done = total_iters.load(std::memory_order_relaxed);
    m.ordered_commit_ok = !alloc_failed.load(std::memory_order_acquire) && (next_commit == n);
    m.ok = m.ordered_commit_ok;
    return m;
}

struct SluiceArtifact {
    uint32_t ord = 0u;
    uint64_t checksum = 0ULL;
    bool     failed = false;
    std::atomic<uint32_t>* destroyed = nullptr;
};

struct SluiceCommitState {
    uint32_t expected_ord = 0u;
    uint64_t commit_hash = 0ULL;
    bool     order_ok = true;
    Clock::time_point t0{};
    std::vector<double>* commit_ms = nullptr;
    std::atomic<uint32_t> destroyed{0u};
};

struct SluiceShared {
    slc_engine_t    eng = nullptr;
    slc_gate_t      gate = nullptr;
    slc_lane_t      lane = nullptr;
    slc_committer_t committer = nullptr;
    slc_group_t     grp = nullptr;
    WsTracker*      tracker = nullptr;
    std::atomic<uint32_t>* destroyed_counter = nullptr;
    const std::vector<DocTask>* tasks = nullptr;
    std::vector<double>*        ready_ms = nullptr;
    Clock::time_point           t0{};
    std::atomic<uint32_t>       pending_admissions{0u};
    std::mutex                  admit_mu;
    std::condition_variable     admit_cv;
    std::atomic<int64_t>        max_gate_used_sampled_bytes{0};
    std::atomic<uint64_t>       gate_stats_sample_failures{0ULL};
    std::atomic<uint64_t>       total_iters{0ULL};
    std::atomic<bool>           had_error{false};
};

struct SluiceTaskCtx {
    SluiceShared*     shared = nullptr;
    uint32_t          idx = 0u;
    slc_lease_token_t lease = 0ULL;
};

void sluice_destroy_artifact(void* raw) noexcept {
    auto* art = static_cast<SluiceArtifact*>(raw);
    if (art != nullptr && art->destroyed != nullptr) {
        art->destroyed->fetch_add(1u, std::memory_order_acq_rel);
    }
    delete art;
}

slc_err_t sluice_commit_sink(uint32_t ord, void* raw, void* sink_ctx) noexcept {
    auto* st = static_cast<SluiceCommitState*>(sink_ctx);
    auto* art = static_cast<SluiceArtifact*>(raw);
    if (art == nullptr || art->failed || art->ord != ord || ord != st->expected_ord) {
        st->order_ok = false;
        return SLC_ERR_INTERNAL;
    }
    const auto now = Clock::now();
    if (st->commit_ms != nullptr && ord < st->commit_ms->size()) {
        (*st->commit_ms)[ord] = std::chrono::duration<double, std::milli>(now - st->t0).count();
    }
    st->commit_hash = fold_commit_hash(st->commit_hash, ord, art->checksum);
    st->expected_ord += 1u;
    return SLC_OK;
}

/* Always notify OrderedCommitter on any failure so wait_all() exits deterministically with error. */
void submit_failure_placeholder(SluiceShared* sh, uint32_t ordinal) noexcept {
    sh->had_error.store(true, std::memory_order_release);
    auto* art = new (std::nothrow) SluiceArtifact{
        ordinal, 0ULL, true, sh->destroyed_counter};
    const slc_err_t rc = slc_committer_submit(sh->committer, ordinal, art);
    if (rc != SLC_OK) {
        delete art;
    }
}

struct SluiceLeafCtx {
    const DocTask* task = nullptr;
    WsTracker*     tracker = nullptr;
    uint64_t       checksum = 0ULL;
    uint64_t       iters_done = 0ULL;
    bool           alloc_ok = false;
};

slc_err_t sluice_leaf_work(uint32_t /*permit_id*/, void* /*permit_ctx*/, void* raw) noexcept {
    auto* lctx = static_cast<SluiceLeafCtx*>(raw);
    lctx->checksum = run_doc_compute(
        *lctx->task, *lctx->tracker, lctx->iters_done, lctx->alloc_ok);
    return lctx->alloc_ok ? SLC_OK : SLC_ERR_NO_MEM;
}

void sluice_task_work(uint32_t /*slot_id*/, void* /*slot_ws*/, void* raw) noexcept {
    auto* ctx = static_cast<SluiceTaskCtx*>(raw);
    SluiceShared* sh = ctx->shared;
    const DocTask& task = (*sh->tasks)[ctx->idx];

    sluice::LeaseGuard lease_guard(sh->gate, ctx->lease);

    slc_gate_stats_t gs{};
    gs.struct_size = static_cast<uint32_t>(sizeof(gs));
    gs.abi_version = SLC_ABI_VERSION_1_1;
    if (slc_gate_get_stats(sh->gate, &gs) == SLC_OK) {
        update_max_atomic_i64(sh->max_gate_used_sampled_bytes, gs.used_bytes);
    } else {
        sh->gate_stats_sample_failures.fetch_add(1ULL, std::memory_order_relaxed);
    }

    SluiceLeafCtx lctx{&task, sh->tracker, 0ULL, 0ULL, false};
    slc_err_t leaf_rc = SLC_ERR_INTERNAL;
    const slc_err_t lrc = slc_lane_run_sync(
        sh->lane, sh->grp, task.ordinal, task.lane_cls,
        &sluice_leaf_work, &lctx, &leaf_rc);

    lease_guard.reset();

    if (lrc != SLC_OK || leaf_rc != SLC_OK || !lctx.alloc_ok) {
        submit_failure_placeholder(sh, task.ordinal);
        return;
    }

    const auto done = Clock::now();
    (*sh->ready_ms)[ctx->idx] = std::chrono::duration<double, std::milli>(done - sh->t0).count();
    sh->total_iters.fetch_add(lctx.iters_done, std::memory_order_relaxed);

    auto* art = new (std::nothrow) SluiceArtifact{
        task.ordinal, lctx.checksum, false, sh->destroyed_counter};
    if (art == nullptr) {
        submit_failure_placeholder(sh, task.ordinal);
        return;
    }
    if (slc_committer_submit(sh->committer, task.ordinal, art) != SLC_OK) {
        delete art;
        sh->had_error.store(true, std::memory_order_release);
    }
}

void finish_admission(SluiceShared* sh) noexcept {
    std::lock_guard<std::mutex> lk(sh->admit_mu);
    if (sh->pending_admissions.fetch_sub(1u, std::memory_order_acq_rel) == 1u) {
        sh->admit_cv.notify_all();
    }
}

void submit_admitted_task(SluiceTaskCtx* ctx) noexcept {
    SluiceShared* sh = ctx->shared;
    const DocTask& task = (*sh->tasks)[ctx->idx];
    const slc_err_t rc = slc_group_submit(
        sh->grp, task.ordinal, SLC_PRIO_P1_COMPUTE, nullptr, 0ULL,
        &sluice_task_work, ctx, nullptr);
    if (rc != SLC_OK) {
        (void)slc_gate_release(sh->gate, ctx->lease);
        ctx->lease = 0ULL;
        submit_failure_placeholder(sh, task.ordinal);
    }
    finish_admission(sh);
}

void on_gate_complete(void* raw, slc_err_t ec, slc_lease_token_t lease) noexcept {
    auto* ctx = static_cast<SluiceTaskCtx*>(raw);
    SluiceShared* sh = ctx->shared;
    if (ec != SLC_OK || lease == 0ULL) {
        submit_failure_placeholder(sh, (*sh->tasks)[ctx->idx].ordinal);
        finish_admission(sh);
        return;
    }
    ctx->lease = lease;
    submit_admitted_task(ctx);
}

ModeMetrics run_sluice(const std::vector<DocTask>& tasks, const BenchConfig& cfg) {
    ModeMetrics m;
    m.name = "sluice";

    const uint32_t n = static_cast<uint32_t>(tasks.size());
    WsTracker tracker;
    tracker.reset();
    std::vector<double> ready_ms(n, -1.0);
    std::vector<double> commit_ms(n, -1.0);

    sluice::EngineOptions opts;
    opts.compute_threads(cfg.workers);
    sluice::Engine eng;
    if (sluice::Engine::create(opts, eng) != SLC_OK) {
        return m;
    }

    const int64_t total_budget = cfg.budget_mb * 1024LL * 1024LL;
    const int64_t fast_reserve = cfg.fast_reserve_mb * 1024LL * 1024LL;
    sluice::ByteGate gate;
    if (sluice::ByteGate::create(eng, total_budget, fast_reserve, true, gate) != SLC_OK) {
        return m;
    }

    sluice::ResourceLane lane;
    if (sluice::ResourceLane::create(eng, cfg.lanes, cfg.fast_reserve_lanes, nullptr, lane) != SLC_OK) {
        return m;
    }

    SluiceCommitState commit_state;
    commit_state.commit_ms = &commit_ms;
    sluice::OrderedCommitter committer;
    if (sluice::OrderedCommitter::create(
            eng, n, n, &sluice_commit_sink, &sluice_destroy_artifact, &commit_state, committer) != SLC_OK) {
        return m;
    }

    sluice::TaskGroup grp;
    if (sluice::TaskGroup::create(eng, SLC_LANE_FAST, 0ULL, grp) != SLC_OK) {
        return m;
    }

    SluiceShared shared;
    shared.eng = eng.native_handle();
    shared.gate = gate.native_handle();
    shared.lane = lane.native_handle();
    shared.committer = committer.native_handle();
    shared.grp = grp.native_handle();
    shared.tracker = &tracker;
    shared.destroyed_counter = &commit_state.destroyed;
    shared.tasks = &tasks;
    shared.ready_ms = &ready_ms;
    shared.pending_admissions.store(n, std::memory_order_release);

    std::vector<SluiceTaskCtx> ctxs(n);
    std::vector<slc_op_storage_t> op_storages(n);
    for (uint32_t i = 0u; i < n; ++i) {
        ctxs[i].shared = &shared;
        ctxs[i].idx = i;
    }

    const auto t0 = Clock::now();
    shared.t0 = t0;
    commit_state.t0 = t0;

    for (uint32_t i = 0u; i < n; ++i) {
        slc_lease_token_t tok = 0ULL;
        slc_op_t op = nullptr;
        const slc_err_t rc = slc_gate_acquire_async(
            gate.native_handle(), nullptr, tasks[i].ordinal, tasks[i].lane_cls, tasks[i].est_bytes,
            &op_storages[i], &on_gate_complete, &ctxs[i], &tok, &op);
        if (rc == SLC_OK) {
            ctxs[i].lease = tok;
            submit_admitted_task(&ctxs[i]);
        } else if (rc != SLC_PENDING) {
            submit_failure_placeholder(&shared, tasks[i].ordinal);
            finish_admission(&shared);
        }
    }

    {
        std::unique_lock<std::mutex> lk(shared.admit_mu);
        shared.admit_cv.wait(lk, [&]() {
            return shared.pending_admissions.load(std::memory_order_acquire) == 0u;
        });
    }

    const bool sealed = (grp.seal() == SLC_OK);
    const bool waited_grp = (grp.wait_sync() == SLC_OK);
    const bool waited_comm = (committer.wait_all() == SLC_OK);
    const auto t1 = Clock::now();

    const double wall_ms = std::chrono::duration<double, std::milli>(t1 - t0).count();
    finalize_latencies(tasks, ready_ms, commit_ms, tracker, wall_ms, commit_state.expected_ord, m);

    slc_engine_stats_t es{};
    slc_gate_stats_t gs{};
    slc_lane_stats_t ls{};
    slc_committer_stats_t cs{};
    slc_group_stats_t grs{};
    const bool stats_ok =
        (eng.stats(es) == SLC_OK) &&
        (gate.stats(gs) == SLC_OK) &&
        (lane.stats(ls) == SLC_OK) &&
        (committer.stats(cs) == SLC_OK) &&
        (grp.stats(grs) == SLC_OK);

    m.gate_max_used_sampled_bytes =
        shared.max_gate_used_sampled_bytes.load(std::memory_order_relaxed);
    m.gate_stats_sample_failures =
        shared.gate_stats_sample_failures.load(std::memory_order_relaxed);
    m.engine_completed_tasks = es.completed_tasks;
    m.gate_total_grants = gs.total_grants;
    m.gate_fast_skips = gs.fast_skips_observed;
    m.lane_total_runs = ls.total_runs;
    m.committer_next_ord = cs.next_commit_ord;
    m.group_completed_tasks = grs.completed_tasks;

    m.commit_hash = commit_state.commit_hash;
    m.total_iters_done = shared.total_iters.load(std::memory_order_relaxed);
    m.ordered_commit_ok =
        sealed && waited_grp && waited_comm && commit_state.order_ok &&
        (commit_state.expected_ord == n) &&
        (commit_state.destroyed.load(std::memory_order_acquire) == n);

    const bool clean_invariants =
        !shared.had_error.load(std::memory_order_acquire) &&
        stats_ok &&
        (m.gate_stats_sample_failures == 0ULL) &&
        (gs.used_bytes == 0) &&
        (gs.active_leases == 0ULL) &&
        (ls.active_permits == 0u) &&
        (cs.done == 1u) &&
        (cs.next_commit_ord == n) &&
        (grs.state == SLC_GROUP_STATE_DRAINED) &&
        (m.gate_max_used_sampled_bytes <= total_budget);

    const bool closed_ok =
        (grp.close() == SLC_OK) &&
        (committer.close() == SLC_OK) &&
        (lane.close() == SLC_OK) &&
        (gate.close() == SLC_OK) &&
        (eng.close(5000u) == SLC_OK);

    m.ok = m.ordered_commit_ok && clean_invariants && closed_ok;
    return m;
}

bool is_clean_unsigned_decimal(const char* s) noexcept {
    if (s == nullptr || *s == '\0') {
        return false;
    }
    for (const unsigned char* p = reinterpret_cast<const unsigned char*>(s); *p != '\0'; ++p) {
        if (!std::isdigit(*p)) {
            return false;
        }
    }
    return true;
}

bool parse_u32(const char* s, uint32_t& out) noexcept {
    if (!is_clean_unsigned_decimal(s)) {
        return false;
    }
    errno = 0;
    char* end = nullptr;
    const unsigned long long v = std::strtoull(s, &end, 10);
    if (errno == ERANGE || end == s || *end != '\0' || v > UINT32_MAX) {
        return false;
    }
    out = static_cast<uint32_t>(v);
    return true;
}

bool parse_u64(const char* s, uint64_t& out) noexcept {
    if (!is_clean_unsigned_decimal(s)) {
        return false;
    }
    errno = 0;
    char* end = nullptr;
    const unsigned long long v = std::strtoull(s, &end, 10);
    if (errno == ERANGE || end == s || *end != '\0') {
        return false;
    }
    out = static_cast<uint64_t>(v);
    return true;
}

bool parse_i64(const char* s, int64_t& out) noexcept {
    if (!is_clean_unsigned_decimal(s)) {
        return false;
    }
    errno = 0;
    char* end = nullptr;
    const unsigned long long v = std::strtoull(s, &end, 10);
    if (errno == ERANGE || end == s || *end != '\0' ||
        v > static_cast<unsigned long long>(std::numeric_limits<int64_t>::max())) {
        return false;
    }
    out = static_cast<int64_t>(v);
    return true;
}

void print_usage(const char* prog) {
    std::printf(
        "Usage: %s [options]\n"
        "  --tasks N                Total tasks in burst (default: 48)\n"
        "  --workers N              Worker threads for fifo & sluice (default: 5)\n"
        "  --lanes N                ResourceLane capacity K (default: 5)\n"
        "  --fast-reserve-lanes N   ResourceLane fast reserve R < lanes (default: 1)\n"
        "  --budget-mb N            ByteGate total budget in MiB (default: 256)\n"
        "  --fast-reserve-mb N      ByteGate fast reserve in MiB < budget-mb (default: 64)\n"
        "  --seed N                 PRNG seed for workload mix (default: 42)\n"
        "  --scale-ms N             Compute duration ms per page (default: 10)\n"
        "  --out-json PATH          Optional JSON summary output path\n"
        "  -h, --help               Show this help\n",
        prog);
}

bool parse_args(int argc, char** argv, BenchConfig& cfg, bool& show_help) {
    show_help = false;
    for (int i = 1; i < argc; ++i) {
        const char* arg = argv[i];
        auto need_val = [&](const char* flag) -> const char* {
            if (i + 1 >= argc) {
                std::fprintf(stderr, "Missing value for %s\n", flag);
                return nullptr;
            }
            return argv[++i];
        };
        if (std::strcmp(arg, "-h") == 0 || std::strcmp(arg, "--help") == 0) {
            show_help = true;
            return true;
        } else if (std::strcmp(arg, "--tasks") == 0) {
            const char* v = need_val(arg);
            if (v == nullptr || !parse_u32(v, cfg.tasks) || cfg.tasks == 0u) {
                return false;
            }
        } else if (std::strcmp(arg, "--workers") == 0) {
            const char* v = need_val(arg);
            if (v == nullptr || !parse_u32(v, cfg.workers) || cfg.workers == 0u) {
                return false;
            }
        } else if (std::strcmp(arg, "--lanes") == 0) {
            const char* v = need_val(arg);
            if (v == nullptr || !parse_u32(v, cfg.lanes) || cfg.lanes == 0u) {
                return false;
            }
        } else if (std::strcmp(arg, "--fast-reserve-lanes") == 0) {
            const char* v = need_val(arg);
            if (v == nullptr || !parse_u32(v, cfg.fast_reserve_lanes)) {
                return false;
            }
        } else if (std::strcmp(arg, "--budget-mb") == 0) {
            const char* v = need_val(arg);
            if (v == nullptr || !parse_i64(v, cfg.budget_mb) || cfg.budget_mb <= 0) {
                return false;
            }
        } else if (std::strcmp(arg, "--fast-reserve-mb") == 0) {
            const char* v = need_val(arg);
            if (v == nullptr || !parse_i64(v, cfg.fast_reserve_mb)) {
                return false;
            }
        } else if (std::strcmp(arg, "--seed") == 0) {
            const char* v = need_val(arg);
            if (v == nullptr || !parse_u64(v, cfg.seed)) {
                return false;
            }
        } else if (std::strcmp(arg, "--scale-ms") == 0) {
            const char* v = need_val(arg);
            if (v == nullptr || !parse_u32(v, cfg.scale_ms)) {
                return false;
            }
        } else if (std::strcmp(arg, "--out-json") == 0) {
            const char* v = need_val(arg);
            if (v == nullptr) {
                return false;
            }
            cfg.out_json = v;
        } else {
            std::fprintf(stderr, "Unknown argument: %s\n", arg);
            return false;
        }
    }

    constexpr int64_t kMaxBudgetMb = std::numeric_limits<int64_t>::max() / (1024LL * 1024LL);
    if (cfg.budget_mb > kMaxBudgetMb) {
        std::fprintf(stderr, "--budget-mb (%lld) exceeds int64 byte limit\n",
                     static_cast<long long>(cfg.budget_mb));
        return false;
    }
    if (cfg.fast_reserve_lanes >= cfg.lanes) {
        std::fprintf(stderr, "--fast-reserve-lanes (%u) must be < --lanes (%u)\n",
                     cfg.fast_reserve_lanes, cfg.lanes);
        return false;
    }
    if (cfg.fast_reserve_mb >= cfg.budget_mb) {
        std::fprintf(stderr, "--fast-reserve-mb (%lld) must be < --budget-mb (%lld)\n",
                     static_cast<long long>(cfg.fast_reserve_mb),
                     static_cast<long long>(cfg.budget_mb));
        return false;
    }
    return true;
}

std::string json_escape(const std::string& s) {
    std::string out;
    out.reserve(s.size());
    for (char c : s) {
        if (c == '"' || c == '\\') {
            out.push_back('\\');
        }
        out.push_back(c);
    }
    return out;
}

bool write_json_report(const std::string& path,
                       const BenchConfig& cfg,
                       uint32_t short_count,
                       uint32_t long_count,
                       uint64_t total_pages,
                       uint64_t iters_per_ms,
                       bool hash_parity,
                       bool iters_parity,
                       bool overall_ok,
                       const std::vector<ModeMetrics>& results) {
    std::ofstream ofs(path);
    if (!ofs.is_open()) {
        std::fprintf(stderr, "Failed to open --out-json path: %s\n", path.c_str());
        return false;
    }
    ofs << std::fixed << std::setprecision(3);
    ofs << "{\n";
    ofs << "  \"config\": {\n";
    ofs << "    \"tasks\": " << cfg.tasks << ",\n";
    ofs << "    \"short_count\": " << short_count << ",\n";
    ofs << "    \"long_count\": " << long_count << ",\n";
    ofs << "    \"total_pages\": " << total_pages << ",\n";
    ofs << "    \"workers\": " << cfg.workers << ",\n";
    ofs << "    \"lanes\": " << cfg.lanes << ",\n";
    ofs << "    \"fast_reserve_lanes\": " << cfg.fast_reserve_lanes << ",\n";
    ofs << "    \"budget_mb\": " << cfg.budget_mb << ",\n";
    ofs << "    \"fast_reserve_mb\": " << cfg.fast_reserve_mb << ",\n";
    ofs << "    \"seed\": " << cfg.seed << ",\n";
    ofs << "    \"scale_ms\": " << cfg.scale_ms << ",\n";
    ofs << "    \"calibrated_iters_per_ms\": " << iters_per_ms << "\n";
    ofs << "  },\n";
    ofs << "  \"overall_ok\": " << (overall_ok ? "true" : "false") << ",\n";
    ofs << "  \"commit_hash_parity\": " << (hash_parity ? "true" : "false") << ",\n";
    ofs << "  \"iters_parity\": " << (iters_parity ? "true" : "false") << ",\n";
    ofs << "  \"modes\": {\n";
    for (size_t i = 0u; i < results.size(); ++i) {
        const ModeMetrics& r = results[i];
        ofs << "    \"" << json_escape(r.name) << "\": {\n";
        ofs << "      \"ok\": " << (r.ok ? "true" : "false") << ",\n";
        ofs << "      \"wall_ms\": " << r.wall_ms << ",\n";
        ofs << "      \"wall_s\": " << (r.wall_ms / 1000.0) << ",\n";
        ofs << "      \"tasks_per_min\": " << r.tasks_per_min << ",\n";
        ofs << "      \"short_ready_p50_ms\": " << r.short_ready_p50_ms << ",\n";
        ofs << "      \"short_ready_p95_ms\": " << r.short_ready_p95_ms << ",\n";
        ofs << "      \"short_ready_p99_ms\": " << r.short_ready_p99_ms << ",\n";
        ofs << "      \"short_commit_p50_ms\": " << r.short_commit_p50_ms << ",\n";
        ofs << "      \"short_commit_p95_ms\": " << r.short_commit_p95_ms << ",\n";
        ofs << "      \"short_commit_p99_ms\": " << r.short_commit_p99_ms << ",\n";
        ofs << "      \"long_ready_p50_ms\": " << r.long_ready_p50_ms << ",\n";
        ofs << "      \"long_ready_p95_ms\": " << r.long_ready_p95_ms << ",\n";
        ofs << "      \"long_ready_p99_ms\": " << r.long_ready_p99_ms << ",\n";
        ofs << "      \"peak_ws_mib\": " << r.peak_ws_mib << ",\n";
        ofs << "      \"baseline_rss_mib\": " << r.baseline_rss_mib << ",\n";
        ofs << "      \"peak_rss_mib\": " << r.peak_rss_mib << ",\n";
        ofs << "      \"process_vmhwm_mib\": " << r.process_vmhwm_mib << ",\n";
        ofs << "      \"ordered_commit_ok\": " << (r.ordered_commit_ok ? "true" : "false") << ",\n";
        ofs << "      \"committed_count\": " << r.committed_count << ",\n";
        ofs << "      \"total_iters_done\": " << r.total_iters_done << ",\n";
        ofs << "      \"commit_hash\": \"" << std::hex << r.commit_hash << std::dec << "\"";
        if (r.name == "sluice") {
            ofs << ",\n";
            ofs << "      \"sluice_stats\": {\n";
            ofs << "        \"gate_max_used_sampled_mib\": "
                << (static_cast<double>(r.gate_max_used_sampled_bytes) / (1024.0 * 1024.0)) << ",\n";
            ofs << "        \"gate_stats_sample_failures\": " << r.gate_stats_sample_failures << ",\n";
            ofs << "        \"engine_completed_tasks\": " << r.engine_completed_tasks << ",\n";
            ofs << "        \"gate_total_grants\": " << r.gate_total_grants << ",\n";
            ofs << "        \"gate_fast_skips_observed\": " << r.gate_fast_skips << ",\n";
            ofs << "        \"lane_total_runs\": " << r.lane_total_runs << ",\n";
            ofs << "        \"committer_next_commit_ord\": " << r.committer_next_ord << ",\n";
            ofs << "        \"group_completed_tasks\": " << r.group_completed_tasks << "\n";
            ofs << "      }\n";
        } else {
            ofs << "\n";
        }
        ofs << "    }" << ((i + 1u < results.size()) ? "," : "") << "\n";
    }
    ofs << "  }\n";
    ofs << "}\n";
    ofs.flush();
    ofs.close();
    if (ofs.fail()) {
        std::fprintf(stderr, "Failed writing --out-json path: %s\n", path.c_str());
        return false;
    }
    return true;
}

} // namespace

int main(int argc, char** argv) {
    BenchConfig cfg;
    bool show_help = false;
    if (!parse_args(argc, argv, cfg, show_help)) {
        print_usage(argv[0]);
        return 2;
    }
    if (show_help) {
        print_usage(argv[0]);
        return 0;
    }

    const uint64_t iters_per_ms = (cfg.scale_ms > 0u) ? calibrate_iters_per_ms() : 0ULL;

    uint32_t short_count = 0u;
    uint32_t long_count = 0u;
    uint64_t total_pages = 0ULL;
    int64_t max_fast_est = 0;
    int64_t max_slow_est = 0;
    const std::vector<DocTask> tasks = build_workload(
        cfg, iters_per_ms, short_count, long_count, total_pages, max_fast_est, max_slow_est);

    const int64_t total_budget = cfg.budget_mb * 1024LL * 1024LL;
    const int64_t slow_budget = (cfg.budget_mb - cfg.fast_reserve_mb) * 1024LL * 1024LL;
    if (max_slow_est > slow_budget) {
        std::fprintf(
            stderr,
            "Slow task working set (%.1f MiB) exceeds slow ByteGate capacity (budget-fast_reserve=%.1f MiB)\n",
            static_cast<double>(max_slow_est) / (1024.0 * 1024.0),
            static_cast<double>(slow_budget) / (1024.0 * 1024.0));
        return 2;
    }
    if (max_fast_est > total_budget) {
        std::fprintf(
            stderr,
            "Fast task working set (%.1f MiB) exceeds total ByteGate budget (%.1f MiB)\n",
            static_cast<double>(max_fast_est) / (1024.0 * 1024.0),
            static_cast<double>(total_budget) / (1024.0 * 1024.0));
        return 2;
    }

    const ModeMetrics m_serial = run_serial(tasks);
    const ModeMetrics m_fifo = run_fifo(tasks, cfg.workers);
    const ModeMetrics m_sluice = run_sluice(tasks, cfg);

    std::vector<ModeMetrics> results;
    results.push_back(m_serial);
    results.push_back(m_fifo);
    results.push_back(m_sluice);

    const bool hash_parity =
        (m_serial.commit_hash == m_fifo.commit_hash) &&
        (m_fifo.commit_hash == m_sluice.commit_hash);
    const bool iters_parity =
        (m_serial.total_iters_done == m_fifo.total_iters_done) &&
        (m_fifo.total_iters_done == m_sluice.total_iters_done);
    const bool overall_ok =
        m_serial.ok && m_fifo.ok && m_sluice.ok && hash_parity && iters_parity;

    std::printf(
        "### Sluice Synthetic Mixed-Document Benchmark\n\n"
        "- **Workload:** `%u` tasks (`%u` fast 1-4p, `%u` slow 5-50p, `%llu` total pages, "
        "`seed=%llu`, `scale=%ums/page`, `iters_per_ms=%llu`)\n"
        "- **Parameters:** `workers=%u`, `lanes=%u`, `fast_reserve_lanes=%u`, "
        "`budget=%lld MiB`, `fast_reserve=%lld MiB`\n\n",
        cfg.tasks, short_count, long_count, static_cast<unsigned long long>(total_pages),
        static_cast<unsigned long long>(cfg.seed), cfg.scale_ms,
        static_cast<unsigned long long>(iters_per_ms),
        cfg.workers, cfg.lanes, cfg.fast_reserve_lanes,
        static_cast<long long>(cfg.budget_mb), static_cast<long long>(cfg.fast_reserve_mb));

    std::printf(
        "| Mode | Wall (s) | Throughput (tasks/min) | Short Ready P50 / P95 / P99 (ms) | "
        "Short Commit P50 / P95 / P99 (ms) | Long Ready P50 / P99 (ms) | "
        "Peak WS / RSS (MiB) | OrderedCommit |\n"
        "| :--- | ---: | ---: | :---: | :---: | :---: | ---: | :---: |\n");

    for (const auto& r : results) {
        std::printf(
            "| `%s` | %.3f | %.2f | %.2f / %.2f / %.2f | %.2f / %.2f / %.2f | %.2f / %.2f | "
            "%.1f / %.1f | %s (%u/%u) |\n",
            r.name.c_str(),
            r.wall_ms / 1000.0,
            r.tasks_per_min,
            r.short_ready_p50_ms, r.short_ready_p95_ms, r.short_ready_p99_ms,
            r.short_commit_p50_ms, r.short_commit_p95_ms, r.short_commit_p99_ms,
            r.long_ready_p50_ms, r.long_ready_p99_ms,
            r.peak_ws_mib, r.peak_rss_mib,
            r.ordered_commit_ok ? "PASS" : "FAIL",
            r.committed_count, cfg.tasks);
    }

    std::printf(
        "\n- **Sluice `SLUICE_1.1` Stats:** `gate_max_used_sampled=%.1f MiB`, `sample_failures=%llu`, "
        "`grants=%llu`, `fast_skips=%llu`, `lane_runs=%llu`, `committer_next_ord=%u`, "
        "`group_completed=%llu`, `process_vmhwm=%.1f MiB`\n"
        "- **Determinism & Invariant Check:** `commit_hash_parity=%s` (`0x%llx`), "
        "`iters_parity=%s` (`%llu`), `overall_ok=%s`\n",
        static_cast<double>(m_sluice.gate_max_used_sampled_bytes) / (1024.0 * 1024.0),
        static_cast<unsigned long long>(m_sluice.gate_stats_sample_failures),
        static_cast<unsigned long long>(m_sluice.gate_total_grants),
        static_cast<unsigned long long>(m_sluice.gate_fast_skips),
        static_cast<unsigned long long>(m_sluice.lane_total_runs),
        m_sluice.committer_next_ord,
        static_cast<unsigned long long>(m_sluice.group_completed_tasks),
        m_sluice.process_vmhwm_mib,
        hash_parity ? "PASS" : "FAIL",
        static_cast<unsigned long long>(m_sluice.commit_hash),
        iters_parity ? "PASS" : "FAIL",
        static_cast<unsigned long long>(m_sluice.total_iters_done),
        overall_ok ? "PASS" : "FAIL");

    if (!cfg.out_json.empty()) {
        if (!write_json_report(cfg.out_json, cfg, short_count, long_count, total_pages,
                               iters_per_ms, hash_parity, iters_parity, overall_ok, results)) {
            return 1;
        }
    }

    if (!overall_ok) {
        return 1;
    }
    return 0;
}
