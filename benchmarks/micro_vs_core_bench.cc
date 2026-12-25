/*
 * Core PriorityPool vs Sluice::micro Comparative Benchmark Harness
 *
 * Mirrors benchmarks/core_net_bench.cc protocol:
 *   - BenchCli: --suite all|granularity|scaling|burst|contention
 *               --runs N (default 9), --warmup W (default 1), --smoke,
 *               --seed S (default 42), --out-json <path>, --out-csv <path>
 *   - MachineInfo (OS, arch, CPU, macOS M4 P/E UMA note, compiler, build type)
 *   - IQR / CI95 + high_noise (rel_iqr_pct > 10%) gate
 *   - Zero-alloc interpose hooks (tests/test_v02_alloc_interpose.cc)
 *
 * Always builds with:
 *   - core_post        (slc_engine_post, heap-allocating control)
 *   - core_post_node   (slc_engine_post_node, zero-alloc intrusive node)
 *   - naive_mutex_pool (std::deque + std::mutex + std::condition_variable baseline)
 *
 * Extension points (auto-enabled in v0.11.0 when SLUICE_BUILD_MODULE_MICRO=ON):
 *   #ifdef SLUICE_HAS_MICRO
 *     - micro_post
 *     - micro_post_batch
 *     - sharded_byte_cache (in --suite contention)
 */

#include <sluice/sluice_c.h>

#include <algorithm>
#include <atomic>
#include <cerrno>
#include <chrono>
#include <cinttypes>
#include <cmath>
#include <condition_variable>
#include <cstddef>
#include <cstdint>
#include <cstdio>
#include <cstdlib>
#include <cstring>
#include <deque>
#include <fstream>
#include <iomanip>
#include <memory>
#include <mutex>
#include <numeric>
#include <sstream>
#include <string>
#include <thread>
#include <utility>
#include <vector>

#if defined(__APPLE__)
extern "C" int sysctlbyname(const char* name, void* oldp, size_t* oldlenp,
                            void* newp, size_t newlen);
#elif defined(_WIN32)
#  ifndef WIN32_LEAN_AND_MEAN
#    define WIN32_LEAN_AND_MEAN
#  endif
#  ifndef NOMINMAX
#    define NOMINMAX
#  endif
#  include <windows.h>
#endif
#if defined(__unix__) || defined(__APPLE__)
#  include <sys/utsname.h>
#endif

#if defined(SLUICE_HAS_MICRO) && __has_include(<sluice/micro.hpp>)
#  include <sluice/micro.hpp>
#  define SLUICE_MICRO_BENCH_ACTIVE 1
#else
#  define SLUICE_MICRO_BENCH_ACTIVE 0
#endif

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

[[noreturn]] void abort_on_err(const char* expr, slc_err_t rc, int line) noexcept {
    std::fprintf(stderr, "FATAL: %s failed at line %d with %d (%s)\n",
                 expr, line, static_cast<int>(rc), slc_err_str(rc));
    std::abort();
}

#define MICRO_BENCH_REQ_OK(expr)                                             \
    do {                                                                     \
        const slc_err_t _rc = (expr);                                        \
        if (_rc != SLC_OK) {                                                 \
            abort_on_err(#expr, _rc, __LINE__);                              \
        }                                                                    \
    } while (0)

struct BenchCli {
    std::string suite = "all";
    uint32_t runs = 9u;
    uint32_t warmup = 1u;
    uint64_t seed = 42ULL;
    std::string out_json;
    std::string out_csv;
    bool smoke = false;
};

struct MachineInfo {
    std::string os;
    std::string arch;
    std::string cpu_model;
    uint32_t physical_cores = 0u;
    uint32_t logical_cores = 0u;
    uint32_t p_cores = 0u;
    uint32_t e_cores = 0u;
    std::string compiler;
    std::string build_type;
    std::string topology_note;
};

#if defined(__APPLE__)
std::string sysctl_str(const char* name) {
    size_t sz = 0u;
    if (::sysctlbyname(name, nullptr, &sz, nullptr, 0) != 0 || sz == 0u) {
        return "";
    }
    std::string out(sz, '\0');
    if (::sysctlbyname(name, &out[0], &sz, nullptr, 0) != 0) {
        return "";
    }
    while (!out.empty() && out.back() == '\0') {
        out.pop_back();
    }
    return out;
}

uint32_t sysctl_u32(const char* name) noexcept {
    uint32_t val = 0u;
    size_t sz = sizeof(val);
    if (::sysctlbyname(name, &val, &sz, nullptr, 0) == 0 && sz == sizeof(val)) {
        return val;
    }
    return 0u;
}
#endif

MachineInfo detect_machine_info() {
    MachineInfo info;
#if defined(__APPLE__)
    const std::string prod = sysctl_str("kern.osproductversion");
    const std::string build = sysctl_str("kern.osversion");
    info.os = "macOS " + (prod.empty() ? "unknown" : prod);
    if (!build.empty()) {
        info.os += " (" + build + ")";
    }
    info.cpu_model = sysctl_str("machdep.cpu.brand_string");
    info.physical_cores = sysctl_u32("hw.physicalcpu");
    info.logical_cores = sysctl_u32("hw.logicalcpu");
    info.p_cores = sysctl_u32("hw.perflevel0.physicalcpu");
    info.e_cores = sysctl_u32("hw.perflevel1.physicalcpu");
    if (info.p_cores > 0u && info.e_cores > 0u) {
        std::ostringstream oss;
        oss << "UMA asymmetric (" << info.p_cores << "P+" << info.e_cores << "E)";
        info.topology_note = oss.str();
    } else {
        info.topology_note = "macOS UMA";
    }
#elif defined(__linux__)
    info.os = "Linux";
    info.logical_cores = std::thread::hardware_concurrency();
    info.physical_cores = info.logical_cores;
    info.topology_note = "Linux SMP/NUMA";
#elif defined(_WIN32)
    info.os = "Windows";
    info.logical_cores = std::thread::hardware_concurrency();
    info.topology_note = "Windows SMP";
    {
        DWORD len = 0u;
        (void)::GetLogicalProcessorInformationEx(RelationProcessorCore, nullptr, &len);
        if (len > 0u) {
            std::vector<unsigned char> buf(len);
            if (::GetLogicalProcessorInformationEx(
                    RelationProcessorCore,
                    reinterpret_cast<PSYSTEM_LOGICAL_PROCESSOR_INFORMATION_EX>(buf.data()),
                    &len) != 0) {
                std::vector<BYTE> eff_classes;
                uint32_t logical_sum = 0u;
                DWORD off = 0u;
                while (off < len) {
                    auto* rec = reinterpret_cast<PSYSTEM_LOGICAL_PROCESSOR_INFORMATION_EX>(buf.data() + off);
                    if (rec->Size == 0u || off + rec->Size > len) {
                        break;
                    }
                    if (rec->Relationship == RelationProcessorCore) {
                        info.physical_cores += 1u;
                        eff_classes.push_back(rec->Processor.EfficiencyClass);
                        for (WORD gi = 0u; gi < rec->Processor.GroupCount; ++gi) {
                            KAFFINITY bits = rec->Processor.GroupMask[gi].Mask;
                            while (bits != 0u) {
                                bits &= (bits - KAFFINITY{1});
                                logical_sum += 1u;
                            }
                        }
                    }
                    off += rec->Size;
                }
                if (logical_sum > 0u) {
                    info.logical_cores = logical_sum;
                }
                if (!eff_classes.empty()) {
                    const auto mm = std::minmax_element(eff_classes.begin(), eff_classes.end());
                    const BYTE min_eff = *mm.first;
                    const BYTE max_eff = *mm.second;
                    if (max_eff > min_eff) {
                        for (BYTE ec : eff_classes) {
                            if (ec == max_eff) {
                                info.p_cores += 1u;
                            } else {
                                info.e_cores += 1u;
                            }
                        }
                        std::ostringstream oss;
                        oss << "Windows hybrid (" << info.p_cores << "P+" << info.e_cores << "E)";
                        info.topology_note = oss.str();
                    } else {
                        info.p_cores = info.physical_cores;
                        info.e_cores = 0u;
                    }
                }
            }
        }
        if (info.physical_cores == 0u) {
            info.physical_cores = info.logical_cores;
            info.p_cores = info.physical_cores;
            info.e_cores = 0u;
        }
    }
#else
    info.os = "unknown";
    info.logical_cores = std::thread::hardware_concurrency();
    info.physical_cores = info.logical_cores;
    info.topology_note = "generic";
#endif

#if defined(__unix__) || defined(__APPLE__)
    struct utsname uts{};
    if (::uname(&uts) == 0) {
        info.arch = uts.machine;
    }
#elif defined(_M_X64) || defined(__x86_64__)
    info.arch = "x64";
#elif defined(_M_ARM64) || defined(__aarch64__)
    info.arch = "arm64";
#elif defined(_M_IX86) || defined(__i386__)
    info.arch = "x86";
#else
    info.arch = "unknown";
#endif

#if defined(__clang__)
    std::ostringstream cc;
    cc << "clang " << __clang_major__ << "." << __clang_minor__ << "." << __clang_patchlevel__;
    info.compiler = cc.str();
#elif defined(__GNUC__)
    std::ostringstream cc;
    cc << "gcc " << __GNUC__ << "." << __GNUC_MINOR__ << "." << __GNUC_PATCHLEVEL__;
    info.compiler = cc.str();
#elif defined(_MSC_VER)
    std::ostringstream cc;
    cc << "msvc " << _MSC_VER;
    info.compiler = cc.str();
#else
    info.compiler = "unknown";
#endif

#if defined(NDEBUG)
    info.build_type = "Release";
#else
    info.build_type = "Debug/RelWithDebInfo";
#endif
    return info;
}

double quantile_sorted(const std::vector<double>& v, double p) noexcept {
    if (v.empty()) {
        return 0.0;
    }
    const double idx = p * static_cast<double>(v.size() - 1u);
    const std::size_t lo = static_cast<std::size_t>(std::floor(idx));
    const std::size_t hi = std::min(lo + 1u, v.size() - 1u);
    const double frac = idx - static_cast<double>(lo);
    return v[lo] * (1.0 - frac) + v[hi] * frac;
}

double quantile_u64(std::vector<uint64_t>& v, double p) noexcept {
    if (v.empty()) {
        return 0.0;
    }
    std::sort(v.begin(), v.end());
    const double idx = p * static_cast<double>(v.size() - 1u);
    const std::size_t lo = static_cast<std::size_t>(std::floor(idx));
    const std::size_t hi = std::min(lo + 1u, v.size() - 1u);
    const double frac = idx - static_cast<double>(lo);
    return static_cast<double>(v[lo]) * (1.0 - frac) + static_cast<double>(v[hi]) * frac;
}

struct SummaryStats {
    double median = 0.0;
    double iqr = 0.0;
    double rel_iqr_pct = 0.0;
    double ci95_lo = 0.0;
    double ci95_hi = 0.0;
    bool high_noise = false;
};

SummaryStats summarize_samples(std::vector<double> samples) {
    SummaryStats s{};
    if (samples.empty()) {
        return s;
    }
    std::sort(samples.begin(), samples.end());
    s.median = quantile_sorted(samples, 0.50);
    const double q25 = quantile_sorted(samples, 0.25);
    const double q75 = quantile_sorted(samples, 0.75);
    s.iqr = q75 - q25;
    s.rel_iqr_pct = (s.median > 0.0) ? (100.0 * s.iqr / s.median) : 0.0;
    s.high_noise = (s.rel_iqr_pct > 10.0);

    const double n = static_cast<double>(samples.size());
    const double mean = std::accumulate(samples.begin(), samples.end(), 0.0) / n;
    double var = 0.0;
    if (samples.size() > 1u) {
        for (double x : samples) {
            const double d = x - mean;
            var += d * d;
        }
        var /= (n - 1.0);
    }
    const double se = std::sqrt(var / n);
    const double half = 1.96 * se;
    s.ci95_lo = mean - half;
    s.ci95_hi = mean + half;
    return s;
}

static uint64_t calibrate_iters_per_ns(double& out_iters_per_ns) noexcept {
    constexpr uint64_t kProbeIters = 1000000ULL;
    volatile uint64_t sink = 0ULL;
    const uint64_t t0 = now_ns();
    uint64_t x = 0x9E3779B97F4A7C15ULL;
    for (uint64_t i = 0u; i < kProbeIters; ++i) {
        x ^= x >> 12;
        x ^= x << 25;
        x ^= x >> 27;
        x *= 0x2545F4914F6CDD1DULL;
    }
    sink = x;
    (void)sink;
    const uint64_t dt = now_ns() - t0;
    out_iters_per_ns = (dt > 0u) ? (static_cast<double>(kProbeIters) / static_cast<double>(dt)) : 0.25;
    return dt;
}

static inline void spin_xorshift64star(uint64_t iters, uint64_t seed) noexcept {
    if (iters == 0u) {
        return;
    }
    uint64_t x = seed | 1ULL;
    for (uint64_t i = 0u; i < iters; ++i) {
        x ^= x >> 12;
        x ^= x << 25;
        x ^= x >> 27;
        x *= 0x2545F4914F6CDD1DULL;
    }
    volatile uint64_t sink = x;
    (void)sink;
}

static inline void work_kernel(uint64_t target_ns, double iters_per_ns, uint64_t seed) noexcept {
    if (target_ns == 0u) {
        return;
    }
    if (target_ns >= 2000000ULL) {
        std::this_thread::sleep_for(std::chrono::nanoseconds(target_ns));
        return;
    }
    const uint64_t iters = std::max<uint64_t>(
        1u, static_cast<uint64_t>(std::llround(static_cast<double>(target_ns) * iters_per_ns)));
    spin_xorshift64star(iters, seed);
}

struct RunSample {
    double throughput_mops = 0.0;
    double submit_p50_ns = 0.0;
    double submit_p99_ns = 0.0;
    double submit_p99_9_ns = 0.0;
    double e2e_p50_ns = 0.0;
    double e2e_p99_ns = 0.0;
    double e2e_p99_9_ns = 0.0;
    uint64_t delta_malloc_enqueue = 0u;
    uint64_t delta_malloc_drain = 0u;
    uint64_t delta_free_drain = 0u;
};

struct GridRow {
    std::string suite;
    std::string backend;
    uint32_t threads = 0u;
    uint64_t work_ns = 0u;
    uint32_t batch_size = 0u;
    SummaryStats throughput_mops{};
    double speedup_vs_core = 1.0;
    double scaling_efficiency_pct = 100.0;
    double submit_p50_ns = 0.0;
    double submit_p99_ns = 0.0;
    double submit_p99_9_ns = 0.0;
    double e2e_p50_ns = 0.0;
    double e2e_p99_ns = 0.0;
    double e2e_p99_9_ns = 0.0;
    uint64_t delta_malloc_enqueue = 0u;
    uint64_t delta_malloc_drain = 0u;
    uint64_t delta_free_drain = 0u;
    bool zero_alloc_verified = false;
};

static std::string json_escape(const std::string& s) {
    std::string out;
    out.reserve(s.size() + 4u);
    for (char c : s) {
        switch (c) {
        case '"':  out += "\\\""; break;
        case '\\': out += "\\\\"; break;
        case '\n': out += "\\n"; break;
        case '\r': out += "\\r"; break;
        case '\t': out += "\\t"; break;
        default:   out.push_back(c); break;
        }
    }
    return out;
}

// ---------------------------------------------------------------------------
// Naive mutex + CV thread pool baseline
// ---------------------------------------------------------------------------
class NaiveMutexPool {
public:
    using Fn = void (*)(void*) noexcept;
    struct Item {
        Fn fn = nullptr;
        void* ctx = nullptr;
    };

    explicit NaiveMutexPool(uint32_t n_threads) {
        workers_.reserve(n_threads);
        for (uint32_t i = 0u; i < n_threads; ++i) {
            workers_.emplace_back([this]() { worker_loop(); });
        }
    }

    ~NaiveMutexPool() {
        {
            std::lock_guard<std::mutex> lk(mu_);
            stop_ = true;
        }
        cv_.notify_all();
        for (auto& th : workers_) {
            th.join();
        }
    }

    void post(Fn fn, void* ctx) noexcept {
        {
            std::lock_guard<std::mutex> lk(mu_);
            queue_.push_back(Item{fn, ctx});
        }
        cv_.notify_one();
    }

private:
    void worker_loop() {
        for (;;) {
            Item item{};
            {
                std::unique_lock<std::mutex> lk(mu_);
                cv_.wait(lk, [this]() { return stop_ || !queue_.empty(); });
                if (queue_.empty()) {
                    return;
                }
                item = queue_.front();
                queue_.pop_front();
            }
            item.fn(item.ctx);
        }
    }

    std::mutex mu_;
    std::condition_variable cv_;
    std::deque<Item> queue_;
    std::vector<std::thread> workers_;
    bool stop_ = false;
};

struct BenchTaskCtx {
    uint64_t work_ns = 0u;
    double iters_per_ns = 0.0;
    uint64_t seed = 0u;
    uint64_t enqueue_ns = 0u;
    uint64_t* e2e_ns_out = nullptr;
    std::atomic<uint32_t>* done_count = nullptr;
};

static void core_task_fn(uint32_t /*slot_id*/, void* /*ws*/, void* raw) noexcept {
    auto* c = static_cast<BenchTaskCtx*>(raw);
    work_kernel(c->work_ns, c->iters_per_ns, c->seed);
    if (c->e2e_ns_out != nullptr) {
        *c->e2e_ns_out = now_ns() - c->enqueue_ns;
    }
    c->done_count->fetch_add(1u, std::memory_order_release);
}

static void naive_task_fn(void* raw) noexcept {
    core_task_fn(0u, nullptr, raw);
}

#if SLUICE_MICRO_BENCH_ACTIVE
static void micro_task_fn(void* raw) noexcept {
    core_task_fn(0u, nullptr, raw);
}
#endif

static slc_engine_t create_engine(uint32_t threads) {
    slc_engine_options_t opts{};
    MICRO_BENCH_REQ_OK(slc_engine_options_init(&opts, sizeof(opts)));
    opts.compute_threads = threads;
    slc_engine_t eng = nullptr;
    MICRO_BENCH_REQ_OK(slc_engine_create(&opts, &eng));
    return eng;
}

static RunSample run_one_dispatch(const std::string& backend,
                                  uint32_t threads,
                                  uint32_t n_tasks,
                                  uint64_t work_ns,
                                  double iters_per_ns,
                                  uint64_t seed) {
    RunSample sample{};
    std::vector<BenchTaskCtx> ctxs(n_tasks);
    std::vector<uint64_t> submit_ns(n_tasks, 0u);
    std::vector<uint64_t> e2e_ns(n_tasks, 0u);
    std::vector<slc_task_node_t> nodes(n_tasks);
    std::atomic<uint32_t> done{0u};

    for (uint32_t i = 0u; i < n_tasks; ++i) {
        ctxs[i].work_ns = work_ns;
        ctxs[i].iters_per_ns = iters_per_ns;
        ctxs[i].seed = seed ^ (static_cast<uint64_t>(i) * 0x9E3779B97F4A7C15ULL);
        ctxs[i].e2e_ns_out = &e2e_ns[i];
        ctxs[i].done_count = &done;
        if (backend == "core_post_node") {
            MICRO_BENCH_REQ_OK(slc_task_node_init(&nodes[i], sizeof(nodes[i])));
        }
    }

    slc_engine_t eng = nullptr;
    NaiveMutexPool* naive = nullptr;
#if SLUICE_MICRO_BENCH_ACTIVE
    sluice::micro::MicroPool micro_pool{};
    std::unique_ptr<sluice::micro::MicroTaskNode[]> micro_nodes;
    std::vector<sluice::micro::MicroTask> micro_tasks;
    const bool is_micro = (backend == "micro_post" || backend == "micro_post_batch");
    if (is_micro) {
        sluice::micro::MicroPoolConfig mcfg{};
        mcfg.worker_count = threads;
        mcfg.deque_capacity = 4096u;
        mcfg.inbox_capacity = 4096u;
        mcfg.spin_iters = 32u;
        mcfg.yield_iters = 4u;
        mcfg.macos_user_initiated_qos = true;
        auto pool_res = sluice::micro::MicroPool::create(mcfg);
        if (!pool_res.has_value()) {
            abort_on_err("MicroPool::create", sluice::cxx::to_raw(pool_res.error()), __LINE__);
        }
        micro_pool = std::move(*pool_res);
        if (backend == "micro_post") {
            micro_nodes.reset(new sluice::micro::MicroTaskNode[n_tasks]);
            for (uint32_t i = 0u; i < n_tasks; ++i) {
                micro_nodes[i].fn = &micro_task_fn;
                micro_nodes[i].ctx = &ctxs[i];
            }
        } else {
            micro_tasks.resize(n_tasks);
            for (uint32_t i = 0u; i < n_tasks; ++i) {
                micro_tasks[i] = sluice::micro::MicroTask{&micro_task_fn, &ctxs[i]};
            }
        }
        // Warm up worker threads cleanly before interpose window
        (void)micro_pool.drain();
    }
#endif
    if (backend == "core_post" || backend == "core_post_node") {
        eng = create_engine(threads);
    } else if (backend == "naive_mutex_pool") {
        naive = new NaiveMutexPool(threads);
    }

    const int interpose = sluice_test_alloc_interpose_active();
    const uint64_t m0 = interpose ? sluice_test_malloc_calls() : 0u;
    const uint64_t f0 = interpose ? sluice_test_free_calls() : 0u;

    const uint64_t t_start = now_ns();
#if SLUICE_MICRO_BENCH_ACTIVE
    if (backend == "micro_post_batch") {
        uint32_t sent = 0u;
        while (sent < n_tasks) {
            const uint64_t ts = now_ns();
            for (uint32_t i = sent; i < n_tasks; ++i) {
                ctxs[i].enqueue_ns = ts;
            }
            const sluice::cxx::Span<const sluice::micro::MicroTask> span(
                micro_tasks.data() + sent, n_tasks - sent);
            auto res = micro_pool.try_post_batch(span);
            if (!res.has_value()) {
                if (res.error() == sluice::cxx::Error::overloaded) {
                    std::this_thread::yield();
                    continue;
                }
                abort_on_err("MicroPool::try_post_batch", sluice::cxx::to_raw(res.error()), __LINE__);
            }
            const std::size_t accepted = *res;
            const uint64_t dt = now_ns() - ts;
            const uint64_t per_task = (accepted > 0u) ? (dt / static_cast<uint64_t>(accepted)) : 0u;
            for (std::size_t k = 0u; k < accepted; ++k) {
                submit_ns[sent + static_cast<uint32_t>(k)] = per_task;
            }
            sent += static_cast<uint32_t>(accepted);
        }
    } else
#endif
    for (uint32_t i = 0u; i < n_tasks; ++i) {
        const uint64_t ts = now_ns();
        ctxs[i].enqueue_ns = ts;
        if (backend == "core_post") {
            MICRO_BENCH_REQ_OK(slc_engine_post(
                eng, SLC_PRIO_P1_COMPUTE, SLC_LANE_FAST, &core_task_fn, &ctxs[i], nullptr));
        } else if (backend == "core_post_node") {
            MICRO_BENCH_REQ_OK(slc_engine_post_node(
                eng, &nodes[i], SLC_PRIO_P1_COMPUTE, SLC_LANE_FAST, &core_task_fn, &ctxs[i], nullptr));
        } else if (backend == "naive_mutex_pool") {
            naive->post(&naive_task_fn, &ctxs[i]);
        }
#if SLUICE_MICRO_BENCH_ACTIVE
        else if (backend == "micro_post") {
            const auto st = micro_pool.post_node(micro_nodes[i]);
            if (!st.has_value()) {
                abort_on_err("MicroPool::post_node", sluice::cxx::to_raw(st.error()), __LINE__);
            }
        }
#endif
        submit_ns[i] = now_ns() - ts;
    }

    const uint64_t m1 = interpose ? sluice_test_malloc_calls() : 0u;

    while (done.load(std::memory_order_acquire) < n_tasks) {
        std::this_thread::yield();
    }
    const uint64_t t_end = now_ns();

    const uint64_t m2 = interpose ? sluice_test_malloc_calls() : 0u;
    const uint64_t f2 = interpose ? sluice_test_free_calls() : 0u;

#if SLUICE_MICRO_BENCH_ACTIVE
    if (is_micro) {
        if (interpose && ((m1 - m0) != 0u || (m2 - m1) != 0u || (f2 - f0) != 0u)) {
            std::fprintf(stderr,
                         "FATAL: zero-alloc violation in %s: dMalloc_enq=%" PRIu64
                         " dMalloc_drain=%" PRIu64 " dFree_drain=%" PRIu64 "\n",
                         backend.c_str(), m1 - m0, m2 - m1, f2 - f0);
            std::abort();
        }
        const auto st = micro_pool.close();
        if (!st.has_value()) {
            abort_on_err("MicroPool::close", sluice::cxx::to_raw(st.error()), __LINE__);
        }
    }
#endif
    if (eng != nullptr) {
        MICRO_BENCH_REQ_OK(slc_engine_destroy(eng, 5000u));
    }
    delete naive;

    const double wall_s = static_cast<double>(t_end - t_start) / 1e9;
    sample.throughput_mops = (wall_s > 0.0) ? (static_cast<double>(n_tasks) / wall_s / 1e6) : 0.0;
    sample.submit_p50_ns = quantile_u64(submit_ns, 0.50);
    sample.submit_p99_ns = quantile_u64(submit_ns, 0.99);
    sample.submit_p99_9_ns = quantile_u64(submit_ns, 0.999);
    sample.e2e_p50_ns = quantile_u64(e2e_ns, 0.50);
    sample.e2e_p99_ns = quantile_u64(e2e_ns, 0.99);
    sample.e2e_p99_9_ns = quantile_u64(e2e_ns, 0.999);
    sample.delta_malloc_enqueue = m1 - m0;
    sample.delta_malloc_drain = m2 - m1;
    sample.delta_free_drain = f2 - f0;
    return sample;
}

static GridRow run_grid_point(const std::string& suite,
                              const std::string& backend,
                              uint32_t threads,
                              uint32_t n_tasks,
                              uint64_t work_ns,
                              uint32_t batch_size,
                              const BenchCli& cli,
                              double iters_per_ns) {
    for (uint32_t w = 0u; w < cli.warmup; ++w) {
        (void)run_one_dispatch(backend, threads, n_tasks, work_ns, iters_per_ns, cli.seed + w);
    }

    std::vector<double> tputs, sp50, sp99, sp999, ep50, ep99, ep999;
    uint64_t max_m_enq = 0u, max_m_dr = 0u, max_f_dr = 0u;
    for (uint32_t r = 0u; r < cli.runs; ++r) {
        const RunSample s = run_one_dispatch(
            backend, threads, n_tasks, work_ns, iters_per_ns, cli.seed + 1000u + r);
        tputs.push_back(s.throughput_mops);
        sp50.push_back(s.submit_p50_ns);
        sp99.push_back(s.submit_p99_ns);
        sp999.push_back(s.submit_p99_9_ns);
        ep50.push_back(s.e2e_p50_ns);
        ep99.push_back(s.e2e_p99_ns);
        ep999.push_back(s.e2e_p99_9_ns);
        max_m_enq = std::max(max_m_enq, s.delta_malloc_enqueue);
        max_m_dr = std::max(max_m_dr, s.delta_malloc_drain);
        max_f_dr = std::max(max_f_dr, s.delta_free_drain);
    }

    GridRow row{};
    row.suite = suite;
    row.backend = backend;
    row.threads = threads;
    row.work_ns = work_ns;
    row.batch_size = batch_size;
    row.throughput_mops = summarize_samples(tputs);
    row.submit_p50_ns = summarize_samples(sp50).median;
    row.submit_p99_ns = summarize_samples(sp99).median;
    row.submit_p99_9_ns = summarize_samples(sp999).median;
    row.e2e_p50_ns = summarize_samples(ep50).median;
    row.e2e_p99_ns = summarize_samples(ep99).median;
    row.e2e_p99_9_ns = summarize_samples(ep999).median;
    row.delta_malloc_enqueue = max_m_enq;
    row.delta_malloc_drain = max_m_dr;
    row.delta_free_drain = max_f_dr;
    row.zero_alloc_verified = (sluice_test_alloc_interpose_active() != 0) &&
                              (max_m_enq == 0u && max_m_dr == 0u && max_f_dr == 0u);
    return row;
}

static GridRow run_contention_point(uint32_t threads, uint32_t ops_per_thread, const BenchCli& cli) {
    auto exec_once = [&]() -> RunSample {
        RunSample sample{};
        slc_engine_t eng = create_engine(threads);
        slc_gate_t gate = nullptr;
        MICRO_BENCH_REQ_OK(slc_gate_create(eng, 1024LL * 1024LL, 256LL * 1024LL, false, &gate));

        const uint32_t total_ops = threads * ops_per_thread;
        std::vector<uint64_t> lat_ns(total_ops, 0u);
        std::atomic<uint32_t> ready{0u};
        std::atomic<bool> go{false};

        const int interpose = sluice_test_alloc_interpose_active();
        const uint64_t m0 = interpose ? sluice_test_malloc_calls() : 0u;
        const uint64_t f0 = interpose ? sluice_test_free_calls() : 0u;

        std::vector<std::thread> workers;
        workers.reserve(threads);
        for (uint32_t t = 0u; t < threads; ++t) {
            workers.emplace_back([&, t]() {
                ready.fetch_add(1u, std::memory_order_release);
                while (!go.load(std::memory_order_acquire)) {
                    std::this_thread::yield();
                }
                const uint32_t base = t * ops_per_thread;
                for (uint32_t i = 0u; i < ops_per_thread; ++i) {
                    const uint64_t ts = now_ns();
                    slc_lease_token_t tok = 0u;
                    const slc_err_t rc = slc_gate_try_acquire(
                        gate, nullptr, i, SLC_LANE_FAST, 64, &tok);
                    if (rc == SLC_OK) {
                        MICRO_BENCH_REQ_OK(slc_gate_release(gate, tok));
                    }
                    lat_ns[base + i] = now_ns() - ts;
                }
            });
        }
        while (ready.load(std::memory_order_acquire) < threads) {
            std::this_thread::yield();
        }
        const uint64_t t0 = now_ns();
        go.store(true, std::memory_order_release);
        for (auto& w : workers) {
            w.join();
        }
        const uint64_t t1 = now_ns();

        const uint64_t m1 = interpose ? sluice_test_malloc_calls() : 0u;
        const uint64_t f1 = interpose ? sluice_test_free_calls() : 0u;

        MICRO_BENCH_REQ_OK(slc_gate_destroy(gate));
        MICRO_BENCH_REQ_OK(slc_engine_destroy(eng, 5000u));

        const double wall_s = static_cast<double>(t1 - t0) / 1e9;
        sample.throughput_mops = (wall_s > 0.0) ? (static_cast<double>(total_ops) / wall_s / 1e6) : 0.0;
        sample.submit_p50_ns = quantile_u64(lat_ns, 0.50);
        sample.submit_p99_ns = quantile_u64(lat_ns, 0.99);
        sample.submit_p99_9_ns = quantile_u64(lat_ns, 0.999);
        sample.e2e_p50_ns = sample.submit_p50_ns;
        sample.e2e_p99_ns = sample.submit_p99_ns;
        sample.e2e_p99_9_ns = sample.submit_p99_9_ns;
        sample.delta_malloc_enqueue = m1 - m0;
        sample.delta_free_drain = f1 - f0;
        return sample;
    };

    for (uint32_t w = 0u; w < cli.warmup; ++w) {
        (void)exec_once();
    }
    std::vector<double> tputs, p50, p99, p999;
    uint64_t max_m = 0u, max_f = 0u;
    for (uint32_t r = 0u; r < cli.runs; ++r) {
        const RunSample s = exec_once();
        tputs.push_back(s.throughput_mops);
        p50.push_back(s.submit_p50_ns);
        p99.push_back(s.submit_p99_ns);
        p999.push_back(s.submit_p99_9_ns);
        max_m = std::max(max_m, s.delta_malloc_enqueue);
        max_f = std::max(max_f, s.delta_free_drain);
    }

    GridRow row{};
    row.suite = "contention";
    row.backend = "core_bytegate_try_acquire";
    row.threads = threads;
    row.work_ns = 0u;
    row.batch_size = ops_per_thread;
    row.throughput_mops = summarize_samples(tputs);
    row.submit_p50_ns = summarize_samples(p50).median;
    row.submit_p99_ns = summarize_samples(p99).median;
    row.submit_p99_9_ns = summarize_samples(p999).median;
    row.e2e_p50_ns = row.submit_p50_ns;
    row.e2e_p99_ns = row.submit_p99_ns;
    row.e2e_p99_9_ns = row.submit_p99_9_ns;
    row.delta_malloc_enqueue = max_m;
    row.delta_free_drain = max_f;
    row.zero_alloc_verified = (sluice_test_alloc_interpose_active() != 0) && (max_m == 0u && max_f == 0u);
    return row;
}

#if SLUICE_MICRO_BENCH_ACTIVE
static GridRow run_sharded_contention_point(uint32_t threads, uint32_t ops_per_thread, const BenchCli& cli) {
    auto exec_once = [&]() -> RunSample {
        RunSample sample{};
        slc_engine_t eng = create_engine(threads);
        slc_gate_t gate = nullptr;
        MICRO_BENCH_REQ_OK(slc_gate_create(eng, 32LL * 1024LL * 1024LL, 8LL * 1024LL * 1024LL, false, &gate));

        sluice::micro::ShardedByteCacheConfig scfg{};
        scfg.shard_count = 0u;
        scfg.chunk_bytes = 64 * 1024;
        scfg.high_watermark_bytes = 128 * 1024;
        scfg.max_fast_alloc_bytes = 32 * 1024;
        auto cache_res = sluice::micro::ShardedByteCache::create(sluice::cxx::GateRef::from_native(gate), scfg);
        if (!cache_res.has_value()) {
            abort_on_err("ShardedByteCache::create", sluice::cxx::to_raw(cache_res.error()), __LINE__);
        }
        auto cache = std::move(*cache_res);

        const uint32_t total_ops = threads * ops_per_thread;
        std::vector<uint64_t> lat_ns(total_ops, 0u);
        std::atomic<uint32_t> ready{0u};
        std::atomic<bool> go{false};

        std::vector<std::thread> workers;
        workers.reserve(threads);
        for (uint32_t t = 0u; t < threads; ++t) {
            workers.emplace_back([&, t]() {
                // Warm thread shard before timing window
                {
                    auto warm = cache.try_acquire(sluice::cxx::LaneClass::fast, 256);
                    if (warm.has_value()) {
                        (void)warm->reset();
                    }
                }
                ready.fetch_add(1u, std::memory_order_release);
                while (!go.load(std::memory_order_acquire)) {
                    std::this_thread::yield();
                }
                const uint32_t base = t * ops_per_thread;
                for (uint32_t i = 0u; i < ops_per_thread; ++i) {
                    const uint64_t ts = now_ns();
                    auto lease = cache.try_acquire(sluice::cxx::LaneClass::fast, 256);
                    if (lease.has_value()) {
                        (void)lease->reset();
                    }
                    lat_ns[base + i] = now_ns() - ts;
                }
            });
        }
        while (ready.load(std::memory_order_acquire) < threads) {
            std::this_thread::yield();
        }
        const int interpose = sluice_test_alloc_interpose_active();
        const uint64_t m0 = interpose ? sluice_test_malloc_calls() : 0u;
        const uint64_t f0 = interpose ? sluice_test_free_calls() : 0u;
        const uint64_t t0 = now_ns();
        go.store(true, std::memory_order_release);
        for (auto& w : workers) {
            w.join();
        }
        const uint64_t t1 = now_ns();
        const uint64_t m1 = interpose ? sluice_test_malloc_calls() : 0u;
        const uint64_t f1 = interpose ? sluice_test_free_calls() : 0u;

        const auto cst = cache.close();
        if (!cst.has_value()) {
            abort_on_err("ShardedByteCache::close", sluice::cxx::to_raw(cst.error()), __LINE__);
        }
        MICRO_BENCH_REQ_OK(slc_gate_destroy(gate));
        MICRO_BENCH_REQ_OK(slc_engine_destroy(eng, 5000u));

        const double wall_s = static_cast<double>(t1 - t0) / 1e9;
        sample.throughput_mops = (wall_s > 0.0) ? (static_cast<double>(total_ops) / wall_s / 1e6) : 0.0;
        sample.submit_p50_ns = quantile_u64(lat_ns, 0.50);
        sample.submit_p99_ns = quantile_u64(lat_ns, 0.99);
        sample.submit_p99_9_ns = quantile_u64(lat_ns, 0.999);
        sample.e2e_p50_ns = sample.submit_p50_ns;
        sample.e2e_p99_ns = sample.submit_p99_ns;
        sample.e2e_p99_9_ns = sample.submit_p99_9_ns;
        sample.delta_malloc_enqueue = m1 - m0;
        sample.delta_free_drain = f1 - f0;
        return sample;
    };

    for (uint32_t w = 0u; w < cli.warmup; ++w) {
        (void)exec_once();
    }
    std::vector<double> tputs, p50, p99, p999;
    uint64_t max_m = 0u, max_f = 0u;
    for (uint32_t r = 0u; r < cli.runs; ++r) {
        const RunSample s = exec_once();
        tputs.push_back(s.throughput_mops);
        p50.push_back(s.submit_p50_ns);
        p99.push_back(s.submit_p99_ns);
        p999.push_back(s.submit_p99_9_ns);
        max_m = std::max(max_m, s.delta_malloc_enqueue);
        max_f = std::max(max_f, s.delta_free_drain);
    }

    GridRow row{};
    row.suite = "contention";
    row.backend = "sharded_byte_cache";
    row.threads = threads;
    row.work_ns = 0u;
    row.batch_size = ops_per_thread;
    row.throughput_mops = summarize_samples(tputs);
    row.submit_p50_ns = summarize_samples(p50).median;
    row.submit_p99_ns = summarize_samples(p99).median;
    row.submit_p99_9_ns = summarize_samples(p999).median;
    row.e2e_p50_ns = row.submit_p50_ns;
    row.e2e_p99_ns = row.submit_p99_ns;
    row.e2e_p99_9_ns = row.submit_p99_9_ns;
    row.delta_malloc_enqueue = max_m;
    row.delta_free_drain = max_f;
    row.zero_alloc_verified = (sluice_test_alloc_interpose_active() != 0) && (max_m == 0u && max_f == 0u);
    return row;
}
#endif

static void annotate_ratios(std::vector<GridRow>& rows) {
    for (auto& r : rows) {
        // speedup_vs_core = backend / core_post_node at matching (suite, threads, work_ns, batch_size)
        for (const auto& base : rows) {
            if (base.suite == r.suite && base.threads == r.threads &&
                base.work_ns == r.work_ns && base.batch_size == r.batch_size &&
                base.backend == "core_post_node" && base.throughput_mops.median > 0.0) {
                r.speedup_vs_core = r.throughput_mops.median / base.throughput_mops.median;
                break;
            }
        }
        // scaling_efficiency_pct = (tput(T) / (T * tput(1))) * 100
        if (r.threads > 0u) {
            for (const auto& base : rows) {
                if (base.suite == r.suite && base.backend == r.backend &&
                    base.work_ns == r.work_ns && base.batch_size == r.batch_size &&
                    base.threads == 1u && base.throughput_mops.median > 0.0) {
                    r.scaling_efficiency_pct =
                        100.0 * r.throughput_mops.median /
                        (static_cast<double>(r.threads) * base.throughput_mops.median);
                    break;
                }
            }
        }
    }
}

static void print_table(const MachineInfo& info, const std::vector<GridRow>& rows) {
    std::printf(
        "micro_vs_core_bench | %s %s | %s (%uP/%uL, %s) | %s (%s) | micro=%s | interpose=%s\n\n",
        info.os.c_str(),
        info.arch.c_str(),
        info.cpu_model.empty() ? "unknown" : info.cpu_model.c_str(),
        info.physical_cores,
        info.logical_cores,
        info.topology_note.c_str(),
        info.compiler.c_str(),
        info.build_type.c_str(),
        SLUICE_MICRO_BENCH_ACTIVE ? "ON" : "OFF (skeleton)",
        sluice_test_alloc_interpose_active() ? "ACTIVE" : "inactive");

    std::printf(
        "| Suite | Backend | T | Work (ns) | Batch | Mops/s (med) | RelIQR%% | Speedup vs node | ScaleEff%% | Sub P50/P99 (ns) | E2E P50/P99 (ns) | dMalloc/dFree | Noise |\n"
        "| :--- | :--- | ---: | ---: | ---: | ---: | ---: | ---: | ---: | :---: | :---: | :---: | :---: |\n");
    for (const auto& r : rows) {
        std::printf(
            "| %s | %s | %u | %" PRIu64 " | %u | %.3f | %.1f | %.2fx | %.1f | %.0f / %.0f | %.0f / %.0f | %" PRIu64 "/%" PRIu64 " | %s |\n",
            r.suite.c_str(),
            r.backend.c_str(),
            r.threads,
            r.work_ns,
            r.batch_size,
            r.throughput_mops.median,
            r.throughput_mops.rel_iqr_pct,
            r.speedup_vs_core,
            r.scaling_efficiency_pct,
            r.submit_p50_ns,
            r.submit_p99_ns,
            r.e2e_p50_ns,
            r.e2e_p99_ns,
            r.delta_malloc_enqueue + r.delta_malloc_drain,
            r.delta_free_drain,
            r.throughput_mops.high_noise ? "HIGH" : "ok");
    }
}

static void write_csv(const std::string& path, const std::vector<GridRow>& rows) {
    std::ofstream out(path);
    if (!out) {
        std::fprintf(stderr, "ERROR: cannot open --out-csv %s\n", path.c_str());
        std::abort();
    }
    out << "suite,backend,threads,work_ns,batch_size,throughput_mops,rel_iqr_pct,ci95_lo,ci95_hi,"
           "speedup_vs_core,scaling_efficiency_pct,submit_p50_ns,submit_p99_ns,submit_p99_9_ns,"
           "e2e_p50_ns,e2e_p99_ns,e2e_p99_9_ns,delta_malloc_enqueue,delta_malloc_drain,"
           "delta_free_drain,high_noise\n";
    out << std::fixed << std::setprecision(4);
    for (const auto& r : rows) {
        out << r.suite << ',' << r.backend << ',' << r.threads << ',' << r.work_ns << ','
            << r.batch_size << ',' << r.throughput_mops.median << ','
            << r.throughput_mops.rel_iqr_pct << ',' << r.throughput_mops.ci95_lo << ','
            << r.throughput_mops.ci95_hi << ',' << r.speedup_vs_core << ','
            << r.scaling_efficiency_pct << ',' << r.submit_p50_ns << ',' << r.submit_p99_ns << ','
            << r.submit_p99_9_ns << ',' << r.e2e_p50_ns << ',' << r.e2e_p99_ns << ','
            << r.e2e_p99_9_ns << ',' << r.delta_malloc_enqueue << ',' << r.delta_malloc_drain << ','
            << r.delta_free_drain << ',' << (r.throughput_mops.high_noise ? "true" : "false")
            << '\n';
    }
}

static void write_json(const std::string& path,
                       const MachineInfo& info,
                       const BenchCli& cli,
                       const std::vector<GridRow>& rows) {
    std::ofstream out(path);
    if (!out) {
        std::fprintf(stderr, "ERROR: cannot open --out-json %s\n", path.c_str());
        std::abort();
    }
    out << "{\n"
        << "  \"machine\": {\n"
        << "    \"os\": \"" << json_escape(info.os) << "\",\n"
        << "    \"arch\": \"" << json_escape(info.arch) << "\",\n"
        << "    \"cpu_model\": \"" << json_escape(info.cpu_model) << "\",\n"
        << "    \"physical_cores\": " << info.physical_cores << ",\n"
        << "    \"logical_cores\": " << info.logical_cores << ",\n"
        << "    \"p_cores\": " << info.p_cores << ",\n"
        << "    \"e_cores\": " << info.e_cores << ",\n"
        << "    \"topology_note\": \"" << json_escape(info.topology_note) << "\",\n"
        << "    \"compiler\": \"" << json_escape(info.compiler) << "\",\n"
        << "    \"build_type\": \"" << json_escape(info.build_type) << "\"\n"
        << "  },\n"
        << "  \"config\": {\n"
        << "    \"suite\": \"" << json_escape(cli.suite) << "\",\n"
        << "    \"runs\": " << cli.runs << ",\n"
        << "    \"warmup\": " << cli.warmup << ",\n"
        << "    \"seed\": " << cli.seed << ",\n"
        << "    \"smoke\": " << (cli.smoke ? "true" : "false") << ",\n"
        << "    \"has_micro\": " << (SLUICE_MICRO_BENCH_ACTIVE ? "true" : "false") << ",\n"
        << "    \"alloc_interpose_active\": " << (sluice_test_alloc_interpose_active() ? "true" : "false") << "\n"
        << "  },\n"
        << "  \"results\": [\n";
    out << std::fixed << std::setprecision(4);
    for (std::size_t i = 0u; i < rows.size(); ++i) {
        const auto& r = rows[i];
        out << "    {\"suite\":\"" << json_escape(r.suite)
            << "\",\"backend\":\"" << json_escape(r.backend)
            << "\",\"threads\":" << r.threads
            << ",\"work_ns\":" << r.work_ns
            << ",\"batch_size\":" << r.batch_size
            << ",\"throughput_mops\":" << r.throughput_mops.median
            << ",\"rel_iqr_pct\":" << r.throughput_mops.rel_iqr_pct
            << ",\"ci95_lo\":" << r.throughput_mops.ci95_lo
            << ",\"ci95_hi\":" << r.throughput_mops.ci95_hi
            << ",\"speedup_vs_core\":" << r.speedup_vs_core
            << ",\"scaling_efficiency_pct\":" << r.scaling_efficiency_pct
            << ",\"submit_p50_ns\":" << r.submit_p50_ns
            << ",\"submit_p99_ns\":" << r.submit_p99_ns
            << ",\"submit_p99_9_ns\":" << r.submit_p99_9_ns
            << ",\"e2e_p50_ns\":" << r.e2e_p50_ns
            << ",\"e2e_p99_ns\":" << r.e2e_p99_ns
            << ",\"e2e_p99_9_ns\":" << r.e2e_p99_9_ns
            << ",\"delta_malloc_enqueue\":" << r.delta_malloc_enqueue
            << ",\"delta_malloc_drain\":" << r.delta_malloc_drain
            << ",\"delta_free_drain\":" << r.delta_free_drain
            << ",\"high_noise\":" << (r.throughput_mops.high_noise ? "true" : "false")
            << '}' << (i + 1u < rows.size() ? "," : "") << '\n';
    }
    out << "  ]\n}\n";
}

static bool parse_u32(const char* s, uint32_t& out) noexcept {
    char* end = nullptr;
    errno = 0;
    const unsigned long v = std::strtoul(s, &end, 10);
    if (errno != 0 || end == s || *end != '\0' || v > 1000000UL) {
        return false;
    }
    out = static_cast<uint32_t>(v);
    return true;
}

static bool parse_u64(const char* s, uint64_t& out) noexcept {
    char* end = nullptr;
    errno = 0;
    const unsigned long long v = std::strtoull(s, &end, 10);
    if (errno != 0 || end == s || *end != '\0') {
        return false;
    }
    out = static_cast<uint64_t>(v);
    return true;
}

static bool parse_cli(int argc, char** argv, BenchCli& cli) {
    for (int i = 1; i < argc; ++i) {
        if (std::strcmp(argv[i], "--suite") == 0 && i + 1 < argc) {
            cli.suite = argv[++i];
        } else if (std::strcmp(argv[i], "--runs") == 0 && i + 1 < argc) {
            if (!parse_u32(argv[++i], cli.runs) || cli.runs == 0u) {
                return false;
            }
        } else if (std::strcmp(argv[i], "--warmup") == 0 && i + 1 < argc) {
            if (!parse_u32(argv[++i], cli.warmup)) {
                return false;
            }
        } else if (std::strcmp(argv[i], "--seed") == 0 && i + 1 < argc) {
            if (!parse_u64(argv[++i], cli.seed)) {
                return false;
            }
        } else if (std::strcmp(argv[i], "--out-json") == 0 && i + 1 < argc) {
            cli.out_json = argv[++i];
        } else if (std::strcmp(argv[i], "--out-csv") == 0 && i + 1 < argc) {
            cli.out_csv = argv[++i];
        } else if (std::strcmp(argv[i], "--smoke") == 0) {
            cli.smoke = true;
        } else if (std::strcmp(argv[i], "--help") == 0 || std::strcmp(argv[i], "-h") == 0) {
            std::printf(
                "Usage: %s [--suite all|granularity|scaling|burst|contention|v12_scaling] "
                "[--runs N] [--warmup W] [--smoke] [--seed S] "
                "[--out-json <path>] [--out-csv <path>]\n",
                argv[0]);
            std::exit(0);
        } else {
            return false;
        }
    }
    if (cli.smoke) {
        cli.runs = 2u;
        cli.warmup = 0u;
    }
    return cli.suite == "all" || cli.suite == "granularity" || cli.suite == "scaling" ||
           cli.suite == "burst" || cli.suite == "contention" || cli.suite == "v12_scaling";
}

} // namespace

int main(int argc, char** argv) {
    BenchCli cli{};
    if (!parse_cli(argc, argv, cli)) {
        std::fprintf(stderr, "ERROR: invalid arguments. Use --help.\n");
        return 2;
    }

    const MachineInfo info = detect_machine_info();
    double iters_per_ns = 0.25;
    (void)calibrate_iters_per_ns(iters_per_ns);

    std::vector<std::string> backends = {"core_post", "core_post_node", "naive_mutex_pool"};
#if SLUICE_MICRO_BENCH_ACTIVE
    backends.push_back("micro_post");
    backends.push_back("micro_post_batch");
#endif

    std::vector<GridRow> rows;
    const bool run_all = (cli.suite == "all");

    if (run_all || cli.suite == "granularity") {
        const std::vector<uint64_t> works_ns = cli.smoke
            ? std::vector<uint64_t>{0u, 200u, 2000u}
            : std::vector<uint64_t>{0u, 200u, 2000u, 20000u, 200000u, 2000000u};
        const uint32_t n_tasks = cli.smoke ? 64u : 512u;
        for (uint64_t wns : works_ns) {
            for (const auto& b : backends) {
                rows.push_back(run_grid_point("granularity", b, 4u, n_tasks, wns, n_tasks, cli, iters_per_ns));
            }
        }
    }

    if (run_all || cli.suite == "scaling") {
        const std::vector<uint32_t> thread_counts = cli.smoke
            ? std::vector<uint32_t>{1u, 4u}
            : std::vector<uint32_t>{1u, 2u, 4u, 8u};
        const std::vector<uint64_t> works_ns = cli.smoke
            ? std::vector<uint64_t>{0u, 2000u}
            : std::vector<uint64_t>{0u, 200u, 2000u, 20000u};
        const uint32_t n_tasks = cli.smoke ? 64u : 512u;
        for (uint64_t wns : works_ns) {
            for (uint32_t t : thread_counts) {
                for (const auto& b : backends) {
                    rows.push_back(run_grid_point("scaling", b, t, n_tasks, wns, n_tasks, cli, iters_per_ns));
                }
            }
        }
    }

    if (run_all || cli.suite == "burst") {
        const std::vector<uint32_t> batches = cli.smoke
            ? std::vector<uint32_t>{64u, 256u}
            : std::vector<uint32_t>{64u, 512u, 4096u};
        for (uint32_t bsz : batches) {
            for (const auto& b : backends) {
                rows.push_back(run_grid_point("burst", b, 4u, bsz, 0u, bsz, cli, iters_per_ns));
            }
        }
    }

    if (run_all || cli.suite == "contention") {
        const std::vector<uint32_t> thread_counts = cli.smoke
            ? std::vector<uint32_t>{1u, 4u}
            : std::vector<uint32_t>{1u, 2u, 4u, 8u};
        const uint32_t ops_per_thread = cli.smoke ? 200u : 2000u;
        for (uint32_t t : thread_counts) {
            rows.push_back(run_contention_point(t, ops_per_thread, cli));
#if SLUICE_MICRO_BENCH_ACTIVE
            rows.push_back(run_sharded_contention_point(t, ops_per_thread, cli));
#endif
        }
    }

    if (cli.suite == "v12_scaling") {
        const std::vector<uint32_t> thread_counts = cli.smoke
            ? std::vector<uint32_t>{4u, 8u}
            : std::vector<uint32_t>{4u, 8u, 16u};
        const std::vector<uint64_t> works_ns = cli.smoke
            ? std::vector<uint64_t>{0u}
            : std::vector<uint64_t>{0u, 2000u};
        const uint32_t n_tasks = cli.smoke ? 64u : 512u;
        std::vector<std::string> v12_backends = {"core_post_node"};
#if SLUICE_MICRO_BENCH_ACTIVE
        v12_backends.push_back("micro_post");
        v12_backends.push_back("micro_post_batch");
#endif
        for (uint64_t wns : works_ns) {
            for (uint32_t t : thread_counts) {
                for (const auto& b : v12_backends) {
                    rows.push_back(run_grid_point("v12_scaling", b, t, n_tasks, wns, n_tasks, cli, iters_per_ns));
                }
            }
        }
        const uint32_t ops_per_thread = cli.smoke ? 200u : 2000u;
        for (uint32_t t : thread_counts) {
            rows.push_back(run_contention_point(t, ops_per_thread, cli));
#if SLUICE_MICRO_BENCH_ACTIVE
            rows.push_back(run_sharded_contention_point(t, ops_per_thread, cli));
#endif
        }
    }

    annotate_ratios(rows);
    print_table(info, rows);

    if (!cli.out_csv.empty()) {
        write_csv(cli.out_csv, rows);
    }
    if (!cli.out_json.empty()) {
        write_json(cli.out_json, info, cli, rows);
    }

    return 0;
}
