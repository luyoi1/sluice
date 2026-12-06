#include <sluice/sluice_c.h>

#include <algorithm>
#include <atomic>
#include <chrono>
#include <cmath>
#include <condition_variable>
#include <cstddef>
#include <cstdint>
#include <cstdio>
#include <cstdlib>
#include <cstring>
#include <fstream>
#include <iomanip>
#include <mutex>
#include <new>
#include <numeric>
#include <sstream>
#include <string>
#include <thread>
#include <vector>

#if defined(__APPLE__)
extern "C" int sysctlbyname(const char* name, void* oldp, size_t* oldlenp,
                            void* newp, size_t newlen);
#endif
#if defined(__unix__) || defined(__APPLE__)
#  include <sys/utsname.h>
#endif

extern "C" uint64_t sluice_test_malloc_calls() noexcept;
extern "C" uint64_t sluice_test_free_calls() noexcept;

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

#define SLC_REQ_OK(expr)                                                     \
    do {                                                                     \
        const slc_err_t _rc = (expr);                                        \
        if (_rc != SLC_OK) {                                                 \
            abort_on_err(#expr, _rc, __LINE__);                              \
        }                                                                    \
    } while (0)

struct BenchCli {
    std::string suite = "all";
    uint32_t runs = 7u;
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
    uint32_t numa_nodes = 1u;
    std::string compiler;
    std::string build_type;
    std::string thread_binding_policy;
    std::string clock_note;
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
    info.thread_binding_policy =
        "macOS default QoS (Apple Silicon UMA: hard CPU pinning unsupported)";
    info.clock_note = "steady_clock (Apple Silicon CNTVCT_EL0 24MHz = 41.67ns tick)";
#elif defined(__linux__)
    info.os = "Linux";
    info.logical_cores = std::thread::hardware_concurrency();
    info.physical_cores = info.logical_cores;
    info.thread_binding_policy = "OS default scheduler";
    info.clock_note = "steady_clock (CLOCK_MONOTONIC)";
#else
    info.os = "Other";
    info.logical_cores = std::thread::hardware_concurrency();
    info.physical_cores = info.logical_cores;
    info.thread_binding_policy = "OS default scheduler";
    info.clock_note = "steady_clock";
#endif

#if defined(__unix__) || defined(__APPLE__)
    struct utsname uts {};
    if (::uname(&uts) == 0) {
        info.arch = uts.machine;
    }
#endif
#if defined(__APPLE__)
    if (sysctl_u32("sysctl.proc_translated") == 1u) {
        info.arch += " (Rosetta2 on arm64)";
    }
#endif
    if (info.arch.empty()) {
        info.arch = "unknown";
    }
    if (info.cpu_model.empty()) {
        info.cpu_model = "unknown";
    }
    if (info.logical_cores == 0u) {
        info.logical_cores = std::thread::hardware_concurrency();
    }
    if (info.physical_cores == 0u) {
        info.physical_cores = info.logical_cores;
    }

#if defined(__clang__)
    info.compiler = std::string("Clang ") + __clang_version__;
#elif defined(__GNUC__)
    info.compiler = "GCC";
#else
    info.compiler = "Unknown";
#endif

#if defined(NDEBUG)
    info.build_type = "Release (-DNDEBUG)";
#else
    info.build_type = "Non-Release";
#endif
    return info;
}

double quantile_sorted(const std::vector<double>& sorted, double q) noexcept {
    if (sorted.empty()) {
        return 0.0;
    }
    if (sorted.size() == 1u) {
        return sorted[0];
    }
    const double idx = q * static_cast<double>(sorted.size() - 1u);
    const size_t lo = static_cast<size_t>(std::floor(idx));
    const size_t hi = static_cast<size_t>(std::ceil(idx));
    const double frac = idx - static_cast<double>(lo);
    return sorted[lo] * (1.0 - frac) + sorted[hi] * frac;
}

double quantile_u64_sorted(const std::vector<uint64_t>& sorted, double q) noexcept {
    if (sorted.empty()) {
        return 0.0;
    }
    if (sorted.size() == 1u) {
        return static_cast<double>(sorted[0]);
    }
    const double idx = q * static_cast<double>(sorted.size() - 1u);
    const size_t lo = static_cast<size_t>(std::floor(idx));
    const size_t hi = static_cast<size_t>(std::ceil(idx));
    const double frac = idx - static_cast<double>(lo);
    return static_cast<double>(sorted[lo]) * (1.0 - frac) +
           static_cast<double>(sorted[hi]) * frac;
}

double t_crit_95(size_t n) noexcept {
    /* Two-sided 95% Student-t critical values for df = n - 1 */
    static constexpr double kTable[] = {
        0.0,      /* n=0 */
        12.7062,  /* n=2, df=1 */
        4.30265,  /* n=3, df=2 */
        3.18245,  /* n=4, df=3 */
        2.77645,  /* n=5, df=4 */
        2.57058,  /* n=6, df=5 */
        2.44691,  /* n=7, df=6 */
        2.36462,  /* n=8, df=7 */
        2.30600,  /* n=9, df=8 */
        2.26216,  /* n=10, df=9 */
        2.22814   /* n=11, df=10 */
    };
    if (n <= 1u) {
        return 0.0;
    }
    if (n < sizeof(kTable) / sizeof(kTable[0])) {
        return kTable[n - 1u];
    }
    return 1.96;
}

struct MetricSummary {
    std::string name;
    std::string unit;
    std::vector<double> raw;
    double median = 0.0;
    double q1 = 0.0;
    double q3 = 0.0;
    double iqr = 0.0;
    double rel_iqr_pct = 0.0;
    double mean = 0.0;
    double stddev = 0.0;
    double ci95_low = 0.0;
    double ci95_high = 0.0;
    bool high_noise = false;
};

MetricSummary summarize_metric(const std::string& name,
                               const std::string& unit,
                               const std::vector<double>& values) {
    MetricSummary s;
    s.name = name;
    s.unit = unit;
    s.raw = values;
    if (values.empty()) {
        return s;
    }
    std::vector<double> sorted = values;
    std::sort(sorted.begin(), sorted.end());
    s.median = quantile_sorted(sorted, 0.5);
    s.q1 = quantile_sorted(sorted, 0.25);
    s.q3 = quantile_sorted(sorted, 0.75);
    s.iqr = s.q3 - s.q1;
    s.rel_iqr_pct = (std::fabs(s.median) > 1e-12) ? (100.0 * s.iqr / std::fabs(s.median)) : 0.0;

    double sum = 0.0;
    for (double v : values) {
        sum += v;
    }
    s.mean = sum / static_cast<double>(values.size());
    if (values.size() > 1u) {
        double sq = 0.0;
        for (double v : values) {
            const double d = v - s.mean;
            sq += d * d;
        }
        s.stddev = std::sqrt(sq / static_cast<double>(values.size() - 1u));
        const double half =
            t_crit_95(values.size()) * s.stddev / std::sqrt(static_cast<double>(values.size()));
        s.ci95_low = s.mean - half;
        s.ci95_high = s.mean + half;
    } else {
        s.ci95_low = s.mean;
        s.ci95_high = s.mean;
    }
    s.high_noise = (s.rel_iqr_pct > 10.0);
    return s;
}

struct GridPointResult {
    std::string suite;
    std::string case_id;
    std::string description;
    std::vector<std::pair<std::string, std::string>> params;
    std::vector<MetricSummary> metrics;
    std::vector<std::string> assertions;
};

std::string json_escape(const std::string& s) {
    std::string out;
    out.reserve(s.size() + 8u);
    for (char c : s) {
        switch (c) {
            case '"': out += "\\\""; break;
            case '\\': out += "\\\\"; break;
            case '\n': out += "\\n"; break;
            case '\r': out += "\\r"; break;
            case '\t': out += "\\t"; break;
            default: out.push_back(c); break;
        }
    }
    return out;
}

std::string fmt_double(double v) {
    if (!std::isfinite(v)) {
        return "0.0";
    }
    std::ostringstream oss;
    oss << std::fixed << std::setprecision(4) << v;
    return oss.str();
}

void write_json_report(const std::string& path,
                       const MachineInfo& machine,
                       const BenchCli& cli,
                       const std::vector<GridPointResult>& results) {
    std::ofstream ofs(path, std::ios::out | std::ios::trunc);
    if (!ofs) {
        std::fprintf(stderr, "ERROR: cannot open JSON output path: %s\n", path.c_str());
        std::exit(1);
    }
    char abi_buf[16];
    std::snprintf(abi_buf, sizeof(abi_buf), "0x%08x", slc_abi_version());

    ofs << "{\n";
    ofs << "  \"benchmark\": \"Core-Bench-1\",\n";
    ofs << "  \"sluice_abi_version\": \"" << abi_buf << "\",\n";
    ofs << "  \"protocol\": {\n";
    ofs << "    \"warmup_runs\": " << cli.warmup << ",\n";
    ofs << "    \"measured_runs\": " << cli.runs << ",\n";
    ofs << "    \"seed\": " << cli.seed << ",\n";
    ofs << "    \"smoke\": " << (cli.smoke ? "true" : "false") << "\n";
    ofs << "  },\n";
    ofs << "  \"machine\": {\n";
    ofs << "    \"os\": \"" << json_escape(machine.os) << "\",\n";
    ofs << "    \"arch\": \"" << json_escape(machine.arch) << "\",\n";
    ofs << "    \"cpu_model\": \"" << json_escape(machine.cpu_model) << "\",\n";
    ofs << "    \"physical_cores\": " << machine.physical_cores << ",\n";
    ofs << "    \"logical_cores\": " << machine.logical_cores << ",\n";
    ofs << "    \"p_cores\": " << machine.p_cores << ",\n";
    ofs << "    \"e_cores\": " << machine.e_cores << ",\n";
    ofs << "    \"numa_nodes\": " << machine.numa_nodes << ",\n";
    ofs << "    \"compiler\": \"" << json_escape(machine.compiler) << "\",\n";
    ofs << "    \"build_type\": \"" << json_escape(machine.build_type) << "\",\n";
    ofs << "    \"thread_binding_policy\": \"" << json_escape(machine.thread_binding_policy) << "\",\n";
    ofs << "    \"clock_note\": \"" << json_escape(machine.clock_note) << "\"\n";
    ofs << "  },\n";
    ofs << "  \"results\": [\n";
    for (size_t i = 0; i < results.size(); ++i) {
        const auto& r = results[i];
        ofs << "    {\n";
        ofs << "      \"suite\": \"" << json_escape(r.suite) << "\",\n";
        ofs << "      \"case_id\": \"" << json_escape(r.case_id) << "\",\n";
        ofs << "      \"description\": \"" << json_escape(r.description) << "\",\n";
        ofs << "      \"params\": {";
        for (size_t p = 0; p < r.params.size(); ++p) {
            ofs << (p == 0 ? "" : ", ")
                << "\"" << json_escape(r.params[p].first) << "\": \""
                << json_escape(r.params[p].second) << "\"";
        }
        ofs << "},\n";
        ofs << "      \"assertions\": [";
        for (size_t a = 0; a < r.assertions.size(); ++a) {
            ofs << (a == 0 ? "" : ", ")
                << "\"" << json_escape(r.assertions[a]) << "\"";
        }
        ofs << "],\n";
        ofs << "      \"metrics\": {\n";
        for (size_t m = 0; m < r.metrics.size(); ++m) {
            const auto& ms = r.metrics[m];
            ofs << "        \"" << json_escape(ms.name) << "\": {\n";
            ofs << "          \"unit\": \"" << json_escape(ms.unit) << "\",\n";
            ofs << "          \"median\": " << fmt_double(ms.median) << ",\n";
            ofs << "          \"q1\": " << fmt_double(ms.q1) << ",\n";
            ofs << "          \"q3\": " << fmt_double(ms.q3) << ",\n";
            ofs << "          \"iqr\": " << fmt_double(ms.iqr) << ",\n";
            ofs << "          \"rel_iqr_pct\": " << fmt_double(ms.rel_iqr_pct) << ",\n";
            ofs << "          \"mean\": " << fmt_double(ms.mean) << ",\n";
            ofs << "          \"stddev\": " << fmt_double(ms.stddev) << ",\n";
            ofs << "          \"ci95_low\": " << fmt_double(ms.ci95_low) << ",\n";
            ofs << "          \"ci95_high\": " << fmt_double(ms.ci95_high) << ",\n";
            ofs << "          \"high_noise\": " << (ms.high_noise ? "true" : "false") << ",\n";
            ofs << "          \"raw\": [";
            for (size_t k = 0; k < ms.raw.size(); ++k) {
                ofs << (k == 0 ? "" : ", ") << fmt_double(ms.raw[k]);
            }
            ofs << "]\n";
            ofs << "        }" << (m + 1u < r.metrics.size() ? "," : "") << "\n";
        }
        ofs << "      }\n";
        ofs << "    }" << (i + 1u < results.size() ? "," : "") << "\n";
    }
    ofs << "  ]\n";
    ofs << "}\n";
    ofs.flush();
    if (!ofs) {
        std::fprintf(stderr, "ERROR: failed writing JSON to %s\n", path.c_str());
        std::exit(1);
    }
}

void write_csv_report(const std::string& path, const std::vector<GridPointResult>& results) {
    std::ofstream ofs(path, std::ios::out | std::ios::trunc);
    if (!ofs) {
        std::fprintf(stderr, "ERROR: cannot open CSV output path: %s\n", path.c_str());
        std::exit(1);
    }
    ofs << "suite,case_id,metric,unit,median,q1,q3,iqr,rel_iqr_pct,mean,stddev,ci95_low,ci95_high,high_noise,raw\n";
    for (const auto& r : results) {
        for (const auto& ms : r.metrics) {
            ofs << r.suite << "," << r.case_id << "," << ms.name << "," << ms.unit << ","
                << fmt_double(ms.median) << "," << fmt_double(ms.q1) << ","
                << fmt_double(ms.q3) << "," << fmt_double(ms.iqr) << ","
                << fmt_double(ms.rel_iqr_pct) << "," << fmt_double(ms.mean) << ","
                << fmt_double(ms.stddev) << "," << fmt_double(ms.ci95_low) << ","
                << fmt_double(ms.ci95_high) << "," << (ms.high_noise ? "true" : "false") << ",\"";
            for (size_t k = 0; k < ms.raw.size(); ++k) {
                ofs << (k == 0 ? "" : ";") << fmt_double(ms.raw[k]);
            }
            ofs << "\"\n";
        }
    }
}

/* Helper: simple spin/cv start barrier for benchmark threads */
struct StartBarrier {
    std::mutex mu;
    std::condition_variable cv;
    uint32_t target = 0u;
    uint32_t arrived = 0u;
    bool released = false;

    explicit StartBarrier(uint32_t n) noexcept : target(n) {}

    void arrive_and_wait() {
        std::unique_lock<std::mutex> lk(mu);
        ++arrived;
        if (arrived >= target) {
            released = true;
            cv.notify_all();
        } else {
            cv.wait(lk, [&]() { return released; });
        }
    }
};

/* Helper: lock-free SPSC token ring for Bench-1A cross-thread release */
struct SpscTokenRing {
    static constexpr size_t kCap = 1024u;
    alignas(64) std::atomic<size_t> head{0u};
    alignas(64) std::atomic<size_t> tail{0u};
    alignas(64) slc_lease_token_t buf[kCap]{};

    bool try_push(slc_lease_token_t tok) noexcept {
        const size_t t = tail.load(std::memory_order_relaxed);
        const size_t next = (t + 1u) & (kCap - 1u);
        if (next == head.load(std::memory_order_acquire)) {
            return false;
        }
        buf[t] = tok;
        tail.store(next, std::memory_order_release);
        return true;
    }

    bool try_pop(slc_lease_token_t* out) noexcept {
        const size_t h = head.load(std::memory_order_relaxed);
        if (h == tail.load(std::memory_order_acquire)) {
            return false;
        }
        *out = buf[h];
        head.store((h + 1u) & (kCap - 1u), std::memory_order_release);
        return true;
    }
};

/* Helper: user-space non-ABI G1 sharded credit cache reference prototype atop G0 ByteGate.
   Explicitly NOT ABI-equivalent to in-library slc_gate_cache_t; implements §2.1 (gen, state)
   single-atomic CAS slots + active_slot_count + Dekker pressure_flags_ reclaim for reference. */
struct UserG1Parent {
    slc_gate_t gate = nullptr;
    alignas(64) std::atomic<uint32_t> pressure_flags{0u};
    int64_t batch_bytes = 64 * 1024;
};

struct alignas(64) UserG1Shard {
    static constexpr size_t kSlots = 256u;
    static constexpr uint64_t kStateFree = 0u;
    static constexpr uint64_t kStateActive = 1u;
    static constexpr uint64_t kStateMask = 3u;

    struct Slot {
        int64_t bytes = 0;
        std::atomic<uint64_t> gen_state{1u << 2};
    };

    UserG1Parent* parent = nullptr;
    alignas(64) std::atomic<int64_t> stealable_avail{0};
    alignas(64) std::atomic<size_t> active_slot_count{0u};
    uint32_t next_hint = 0u;
    Slot slots[kSlots];
    std::vector<slc_lease_token_t> held_parent_leases;

    void init(UserG1Parent* p) {
        parent = p;
        stealable_avail.store(0, std::memory_order_relaxed);
        active_slot_count.store(0u, std::memory_order_relaxed);
        next_hint = 0u;
        held_parent_leases.reserve(512u);
        for (size_t i = 0u; i < kSlots; ++i) {
            slots[i].bytes = 0;
            slots[i].gen_state.store((1ULL << 2) | kStateFree, std::memory_order_relaxed);
        }
    }

    bool try_acquire(int64_t bytes, uint64_t* out_tok) noexcept {
        for (;;) {
            int64_t avail = stealable_avail.load(std::memory_order_relaxed);
            if (avail >= bytes) {
                if (stealable_avail.compare_exchange_weak(
                        avail, avail - bytes, std::memory_order_acq_rel, std::memory_order_relaxed)) {
                    break;
                }
                continue;
            }
            slc_lease_token_t ptok = 0u;
            if (slc_gate_acquire_sync(parent->gate, nullptr, 0u, SLC_LANE_FAST,
                                      parent->batch_bytes, &ptok) != SLC_OK) {
                parent->pressure_flags.store(1u, std::memory_order_seq_cst);
                return false;
            }
            held_parent_leases.push_back(ptok);
            stealable_avail.fetch_add(parent->batch_bytes, std::memory_order_seq_cst);
        }

        for (size_t k = 0u; k < kSlots; ++k) {
            const size_t idx = (next_hint + k) % kSlots;
            uint64_t gs = slots[idx].gen_state.load(std::memory_order_relaxed);
            if ((gs & kStateMask) == kStateFree) {
                const uint64_t gen = gs >> 2;
                slots[idx].bytes = bytes;
                active_slot_count.fetch_add(1u, std::memory_order_relaxed);
                slots[idx].gen_state.store((gen << 2) | kStateActive, std::memory_order_release);
                next_hint = static_cast<uint32_t>((idx + 1u) % kSlots);
                *out_tok = (gen << 16) | static_cast<uint64_t>(idx);
                return true;
            }
        }
        stealable_avail.fetch_add(bytes, std::memory_order_relaxed);
        return false;
    }

    bool release(uint64_t tok) noexcept {
        const size_t idx = static_cast<size_t>(tok & 0xFFFFu);
        const uint64_t gen = tok >> 16;
        if (idx >= kSlots || gen == 0u) {
            return false;
        }
        uint64_t expected = (gen << 2) | kStateActive;
        uint64_t next_gen = gen + 1u;
        if (next_gen == 0u) {
            next_gen = 1u;
        }
        if (!slots[idx].gen_state.compare_exchange_strong(
                expected, (next_gen << 2) | kStateFree,
                std::memory_order_acq_rel, std::memory_order_acquire)) {
            return false;
        }
        const int64_t b = slots[idx].bytes;
        active_slot_count.fetch_sub(1u, std::memory_order_release);
        stealable_avail.fetch_add(b, std::memory_order_seq_cst);
        if (parent->pressure_flags.load(std::memory_order_seq_cst) != 0u) {
            flush();
        }
        return true;
    }

    void flush() noexcept {
        (void)stealable_avail.exchange(0, std::memory_order_acq_rel);
        for (slc_lease_token_t ptok : held_parent_leases) {
            if (ptok != 0u) {
                (void)slc_gate_release(parent->gate, ptok);
            }
        }
        held_parent_leases.clear();
    }
};

slc_engine_t create_test_engine(uint32_t workers) {
    slc_engine_options_t opts{};
    SLC_REQ_OK(slc_engine_options_init(&opts, sizeof(opts)));
    opts.compute_threads = workers;
    slc_engine_t eng = nullptr;
    SLC_REQ_OK(slc_engine_create(&opts, &eng));
    return eng;
}

slc_gate_t create_test_gate(slc_engine_t eng,
                            int64_t total_bytes,
                            int64_t fast_reserve_bytes,
                            uint32_t deadline_mode) {
    slc_gate_options_t gopts{};
    SLC_REQ_OK(slc_gate_options_init(&gopts, sizeof(gopts)));
    gopts.total_bytes = total_bytes;
    gopts.fast_reserve_bytes = fast_reserve_bytes;
    gopts.clamp_oversized = 0u;
    gopts.max_waiters_total = 0u;
    gopts.max_waiters_slow = 0u;
    gopts.deadline_mode = deadline_mode;
    gopts.max_queued_bytes = 0;
    gopts.flags = 0u;
    slc_gate_t gate = nullptr;
    SLC_REQ_OK(slc_gate_create_ex(eng, &gopts, &gate));
    return gate;
}

/* ============================================================================
 * Bench-1A: ByteGate Multi-Core Small-Lease Lock Contention
 * ============================================================================ */
void run_bench_1a(const BenchCli& cli, std::vector<GridPointResult>& out) {
    std::printf("\n=== Bench-1A: ByteGate Multi-Core Small-Lease Contention ===\n");
    const uint32_t warmup_ms = cli.smoke ? 15u : 50u;
    const uint32_t steady_ms = cli.smoke ? 60u : 300u;
    const uint32_t thread_grid[] = {1u, 2u, 4u, 8u};
    const int64_t byte_grid[] = {256, 4096};

    double baseline_t1_tput[2] = {0.0, 0.0};

    /* A1: G0 Same-thread acquire + release */
    for (size_t b_idx = 0u; b_idx < 2u; ++b_idx) {
        const int64_t lease_bytes = byte_grid[b_idx];
        for (uint32_t T : thread_grid) {
            std::vector<double> tput_mops;
            std::vector<double> p50_ns, p95_ns, p99_ns, p999_ns;
            const uint32_t total_runs = cli.warmup + cli.runs;

            for (uint32_t r = 0u; r < total_runs; ++r) {
                slc_engine_t eng = create_test_engine(1u);
                slc_gate_t gate = create_test_gate(eng, 32LL * 1024 * 1024, 8LL * 1024 * 1024,
                                                   SLC_DEADLINE_MODE_LAZY);

                std::atomic<bool> stop_flag{false};
                std::atomic<bool> measure_flag{false};
                StartBarrier barrier(T + 1u);
                std::vector<uint64_t> thread_ops(T, 0ULL);
                std::vector<std::vector<uint64_t>> thread_lats(T);
                for (uint32_t t = 0u; t < T; ++t) {
                    thread_lats[t].reserve(200000u);
                }

                std::vector<std::thread> threads;
                threads.reserve(T);
                for (uint32_t t = 0u; t < T; ++t) {
                    threads.emplace_back([&, t]() {
                        barrier.arrive_and_wait();
                        uint64_t ops = 0ULL;
                        uint64_t iter = 0ULL;
                        while (!stop_flag.load(std::memory_order_relaxed)) {
                            const bool rec =
                                measure_flag.load(std::memory_order_relaxed) && ((iter & 15ULL) == 0ULL);
                            uint64_t t0 = 0ULL;
                            if (rec) {
                                t0 = now_ns();
                            }
                            slc_lease_token_t tok = 0u;
                            SLC_REQ_OK(slc_gate_acquire_sync(gate, nullptr, 0u, SLC_LANE_FAST,
                                                             lease_bytes, &tok));
                            SLC_REQ_OK(slc_gate_release(gate, tok));
                            if (rec) {
                                thread_lats[t].push_back(now_ns() - t0);
                            }
                            if (measure_flag.load(std::memory_order_relaxed)) {
                                ++ops;
                            }
                            ++iter;
                        }
                        thread_ops[t] = ops;
                    });
                }

                barrier.arrive_and_wait();
                std::this_thread::sleep_for(std::chrono::milliseconds(warmup_ms));
                const uint64_t m_start = now_ns();
                measure_flag.store(true, std::memory_order_release);
                std::this_thread::sleep_for(std::chrono::milliseconds(steady_ms));
                stop_flag.store(true, std::memory_order_release);
                const uint64_t m_end = now_ns();
                for (auto& th : threads) {
                    th.join();
                }

                SLC_REQ_OK(slc_gate_destroy(gate));
                SLC_REQ_OK(slc_engine_destroy(eng, 5000u));

                if (r >= cli.warmup) {
                    uint64_t total_ops = 0ULL;
                    std::vector<uint64_t> pooled;
                    for (uint32_t t = 0u; t < T; ++t) {
                        total_ops += thread_ops[t];
                        pooled.insert(pooled.end(), thread_lats[t].begin(), thread_lats[t].end());
                    }
                    std::sort(pooled.begin(), pooled.end());
                    const double sec = static_cast<double>(m_end - m_start) / 1e9;
                    tput_mops.push_back((static_cast<double>(total_ops) / sec) / 1e6);
                    p50_ns.push_back(quantile_u64_sorted(pooled, 0.50));
                    p95_ns.push_back(quantile_u64_sorted(pooled, 0.95));
                    p99_ns.push_back(quantile_u64_sorted(pooled, 0.99));
                    p999_ns.push_back(quantile_u64_sorted(pooled, 0.999));
                }
            }

            GridPointResult gpr;
            gpr.suite = "Bench-1A";
            gpr.case_id = "A1_g0_same_T" + std::to_string(T) + "_" + std::to_string(lease_bytes) + "B";
            gpr.description = "G0 current single-lock ByteGate same-thread acquire+release";
            gpr.params = {
                {"impl", "G0_single_lock"},
                {"release_mode", "same_thread"},
                {"threads", std::to_string(T)},
                {"lease_bytes", std::to_string(lease_bytes)},
                {"semantic_equivalent", "true"}
            };
            auto s_tput = summarize_metric("throughput_mops", "M ops/s", tput_mops);
            if (T == 1u) {
                baseline_t1_tput[b_idx] = s_tput.median;
            }
            std::vector<double> eff_vals;
            for (double v : tput_mops) {
                const double base = (baseline_t1_tput[b_idx] > 0.0) ? baseline_t1_tput[b_idx] : v;
                eff_vals.push_back(100.0 * v / (static_cast<double>(T) * base));
            }
            gpr.metrics.push_back(s_tput);
            gpr.metrics.push_back(summarize_metric("scaling_efficiency_pct", "%", eff_vals));
            gpr.metrics.push_back(summarize_metric("latency_p50_ns", "ns", p50_ns));
            gpr.metrics.push_back(summarize_metric("latency_p95_ns", "ns", p95_ns));
            gpr.metrics.push_back(summarize_metric("latency_p99_ns", "ns", p99_ns));
            gpr.metrics.push_back(summarize_metric("latency_p999_ns", "ns", p999_ns));
            std::printf("  [%-24s] med=%.3f Mops/s (IQR=%.2f%%) eff=%.1f%% P50=%.0fns P99=%.0fns\n",
                        gpr.case_id.c_str(), s_tput.median, s_tput.rel_iqr_pct,
                        gpr.metrics[1].median, gpr.metrics[2].median, gpr.metrics[4].median);
            out.push_back(std::move(gpr));
        }
    }

    /* A2: G0 Cross-thread release via SPSC ring across T threads (T in {2, 4, 8}) */
    for (uint32_t T : {2u, 4u, 8u}) {
        std::vector<double> tput_mops;
        std::vector<double> acq_p50_ns, acq_p99_ns;
        const uint32_t total_runs = cli.warmup + cli.runs;

        for (uint32_t r = 0u; r < total_runs; ++r) {
            slc_engine_t eng = create_test_engine(1u);
            slc_gate_t gate = create_test_gate(eng, 32LL * 1024 * 1024, 8LL * 1024 * 1024,
                                               SLC_DEADLINE_MODE_LAZY);
            std::vector<SpscTokenRing> rings(T);
            std::atomic<bool> stop_flag{false};
            std::atomic<bool> measure_flag{false};
            StartBarrier barrier(T + 1u);
            std::vector<uint64_t> thread_rels(T, 0ULL);
            std::vector<std::vector<uint64_t>> thread_lats(T);
            for (uint32_t t = 0u; t < T; ++t) {
                thread_lats[t].reserve(150000u);
            }

            std::vector<std::thread> threads;
            threads.reserve(T);
            for (uint32_t t = 0u; t < T; ++t) {
                threads.emplace_back([&, t]() {
                    SpscTokenRing& out_ring = rings[(t + 1u) % T];
                    SpscTokenRing& in_ring = rings[t];
                    barrier.arrive_and_wait();
                    uint64_t rels = 0ULL;
                    uint64_t iter = 0ULL;
                    slc_lease_token_t pending_tok = 0u;
                    while (!stop_flag.load(std::memory_order_relaxed)) {
                        if (pending_tok == 0u) {
                            const bool rec =
                                measure_flag.load(std::memory_order_relaxed) && ((iter & 15ULL) == 0ULL);
                            const uint64_t t0 = rec ? now_ns() : 0ULL;
                            SLC_REQ_OK(slc_gate_acquire_sync(gate, nullptr, 0u, SLC_LANE_FAST,
                                                             256, &pending_tok));
                            if (rec) {
                                thread_lats[t].push_back(now_ns() - t0);
                            }
                        }
                        if (pending_tok != 0u && out_ring.try_push(pending_tok)) {
                            pending_tok = 0u;
                        }
                        slc_lease_token_t rtok = 0u;
                        while (in_ring.try_pop(&rtok)) {
                            SLC_REQ_OK(slc_gate_release(gate, rtok));
                            if (measure_flag.load(std::memory_order_relaxed)) {
                                ++rels;
                            }
                        }
                        ++iter;
                    }
                    if (pending_tok != 0u) {
                        SLC_REQ_OK(slc_gate_release(gate, pending_tok));
                    }
                    thread_rels[t] = rels;
                });
            }

            barrier.arrive_and_wait();
            std::this_thread::sleep_for(std::chrono::milliseconds(warmup_ms));
            const uint64_t m_start = now_ns();
            measure_flag.store(true, std::memory_order_release);
            std::this_thread::sleep_for(std::chrono::milliseconds(steady_ms));
            stop_flag.store(true, std::memory_order_release);
            const uint64_t m_end = now_ns();
            for (auto& th : threads) {
                th.join();
            }
            for (uint32_t t = 0u; t < T; ++t) {
                slc_lease_token_t rtok = 0u;
                while (rings[t].try_pop(&rtok)) {
                    SLC_REQ_OK(slc_gate_release(gate, rtok));
                }
            }
            SLC_REQ_OK(slc_gate_destroy(gate));
            SLC_REQ_OK(slc_engine_destroy(eng, 5000u));

            if (r >= cli.warmup) {
                uint64_t total_ops = 0ULL;
                std::vector<uint64_t> pooled;
                for (uint32_t t = 0u; t < T; ++t) {
                    total_ops += thread_rels[t];
                    pooled.insert(pooled.end(), thread_lats[t].begin(), thread_lats[t].end());
                }
                std::sort(pooled.begin(), pooled.end());
                const double sec = static_cast<double>(m_end - m_start) / 1e9;
                tput_mops.push_back((static_cast<double>(total_ops) / sec) / 1e6);
                acq_p50_ns.push_back(quantile_u64_sorted(pooled, 0.50));
                acq_p99_ns.push_back(quantile_u64_sorted(pooled, 0.99));
            }
        }

        GridPointResult gpr;
        gpr.suite = "Bench-1A";
        gpr.case_id = "A2_g0_cross_T" + std::to_string(T) + "_256B";
        gpr.description = "G0 current single-lock ByteGate cross-thread ring release";
        gpr.params = {
            {"impl", "G0_single_lock"},
            {"release_mode", "cross_thread"},
            {"threads", std::to_string(T)},
            {"lease_bytes", "256"},
            {"semantic_equivalent", "true"}
        };
        auto s_tput = summarize_metric("throughput_mops", "M ops/s", tput_mops);
        gpr.metrics.push_back(s_tput);
        gpr.metrics.push_back(summarize_metric("acquire_p50_ns", "ns", acq_p50_ns));
        gpr.metrics.push_back(summarize_metric("acquire_p99_ns", "ns", acq_p99_ns));
        std::printf("  [%-24s] med=%.3f Mops/s (IQR=%.2f%%) acqP50=%.0fns acqP99=%.0fns\n",
                    gpr.case_id.c_str(), s_tput.median, s_tput.rel_iqr_pct,
                    gpr.metrics[1].median, gpr.metrics[2].median);
        out.push_back(std::move(gpr));
    }

    /* A3: Mixed Elephant (2MiB SLOW) + Mouse (1KiB FAST) Isolation under total=32MiB, reserve=8MiB */
    {
        constexpr int64_t kTotalBytes = 32LL * 1024 * 1024;
        constexpr int64_t kFastReserve = 8LL * 1024 * 1024;
        constexpr uint32_t kFastThreads = 4u;
        constexpr uint32_t kSlowThreads = 4u;
        std::vector<double> fast_mops, fast_p50, fast_p99, slow_p99, peak_used_mib;
        const uint32_t total_runs = cli.warmup + cli.runs;

        for (uint32_t r = 0u; r < total_runs; ++r) {
            slc_engine_t eng = create_test_engine(1u);
            slc_gate_t gate = create_test_gate(eng, kTotalBytes, kFastReserve, SLC_DEADLINE_MODE_LAZY);

            /* Hold 20 MiB baseline SLOW load (10 x 2 MiB) so 4 SLOW threads contend on remaining
               4 MiB SLOW headroom (24 MiB total SLOW headroom), while FAST threads use 8 MiB reserve. */
            std::vector<slc_lease_token_t> bg_slow_leases(10u, 0u);
            for (size_t i = 0u; i < bg_slow_leases.size(); ++i) {
                SLC_REQ_OK(slc_gate_acquire_sync(gate, nullptr, 0u, SLC_LANE_SLOW,
                                                 2LL * 1024 * 1024, &bg_slow_leases[i]));
            }

            std::atomic<bool> stop_flag{false};
            std::atomic<bool> measure_flag{false};
            std::atomic<int64_t> max_used_observed{0};
            StartBarrier barrier(kFastThreads + kSlowThreads + 2u);

            std::vector<uint64_t> fast_ops(kFastThreads, 0ULL);
            std::vector<std::vector<uint64_t>> fast_lats(kFastThreads), slow_lats(kSlowThreads);
            for (uint32_t i = 0u; i < kFastThreads; ++i) {
                fast_lats[i].reserve(150000u);
            }
            for (uint32_t i = 0u; i < kSlowThreads; ++i) {
                slow_lats[i].reserve(5000u);
            }

            std::vector<std::thread> threads;
            for (uint32_t t = 0u; t < kFastThreads; ++t) {
                threads.emplace_back([&, t]() {
                    barrier.arrive_and_wait();
                    uint64_t ops = 0ULL;
                    uint64_t iter = 0ULL;
                    while (!stop_flag.load(std::memory_order_relaxed)) {
                        const bool rec =
                            measure_flag.load(std::memory_order_relaxed) && ((iter & 15ULL) == 0ULL);
                        const uint64_t t0 = rec ? now_ns() : 0ULL;
                        slc_lease_token_t tok = 0u;
                        SLC_REQ_OK(slc_gate_acquire_sync(gate, nullptr, 0u, SLC_LANE_FAST, 1024, &tok));
                        SLC_REQ_OK(slc_gate_release(gate, tok));
                        if (rec) {
                            fast_lats[t].push_back(now_ns() - t0);
                        }
                        if (measure_flag.load(std::memory_order_relaxed)) {
                            ++ops;
                        }
                        ++iter;
                    }
                    fast_ops[t] = ops;
                });
            }
            for (uint32_t t = 0u; t < kSlowThreads; ++t) {
                threads.emplace_back([&, t]() {
                    barrier.arrive_and_wait();
                    while (!stop_flag.load(std::memory_order_relaxed)) {
                        const bool rec = measure_flag.load(std::memory_order_relaxed);
                        const uint64_t t0 = rec ? now_ns() : 0ULL;
                        slc_lease_token_t tok = 0u;
                        SLC_REQ_OK(slc_gate_acquire_sync(
                            gate, nullptr, 0u, SLC_LANE_SLOW, 2LL * 1024 * 1024, &tok));
                        if (rec) {
                            slow_lats[t].push_back(now_ns() - t0);
                        }
                        if (!stop_flag.load(std::memory_order_relaxed)) {
                            std::this_thread::sleep_for(std::chrono::microseconds(100));
                        }
                        SLC_REQ_OK(slc_gate_release(gate, tok));
                    }
                });
            }
            std::thread sampler([&]() {
                barrier.arrive_and_wait();
                slc_gate_stats_t gs{};
                gs.struct_size = static_cast<uint32_t>(sizeof(gs));
                gs.abi_version = SLC_GATE_STATS_ABI_VERSION;
                while (!stop_flag.load(std::memory_order_relaxed)) {
                    if (slc_gate_get_stats(gate, &gs) == SLC_OK) {
                        int64_t cur = max_used_observed.load(std::memory_order_relaxed);
                        while (gs.used_bytes > cur &&
                               !max_used_observed.compare_exchange_weak(cur, gs.used_bytes)) {
                        }
                    }
                    std::this_thread::yield();
                }
            });

            barrier.arrive_and_wait();
            std::this_thread::sleep_for(std::chrono::milliseconds(warmup_ms));
            const uint64_t m_start = now_ns();
            measure_flag.store(true, std::memory_order_release);
            std::this_thread::sleep_for(std::chrono::milliseconds(steady_ms));
            stop_flag.store(true, std::memory_order_release);
            const uint64_t m_end = now_ns();
            for (auto& th : threads) {
                th.join();
            }
            sampler.join();
            for (slc_lease_token_t btok : bg_slow_leases) {
                SLC_REQ_OK(slc_gate_release(gate, btok));
            }

            if (max_used_observed.load() > kTotalBytes) {
                std::fprintf(stderr, "FATAL: mixed gate exceeded total_bytes!\n");
                std::abort();
            }
            SLC_REQ_OK(slc_gate_destroy(gate));
            SLC_REQ_OK(slc_engine_destroy(eng, 5000u));

            if (r >= cli.warmup) {
                uint64_t fops = 0ULL;
                std::vector<uint64_t> pooled_fast, pooled_slow;
                for (uint32_t i = 0u; i < kFastThreads; ++i) {
                    fops += fast_ops[i];
                    pooled_fast.insert(pooled_fast.end(), fast_lats[i].begin(), fast_lats[i].end());
                }
                for (uint32_t i = 0u; i < kSlowThreads; ++i) {
                    pooled_slow.insert(pooled_slow.end(), slow_lats[i].begin(), slow_lats[i].end());
                }
                std::sort(pooled_fast.begin(), pooled_fast.end());
                std::sort(pooled_slow.begin(), pooled_slow.end());
                const double sec = static_cast<double>(m_end - m_start) / 1e9;
                fast_mops.push_back((static_cast<double>(fops) / sec) / 1e6);
                fast_p50.push_back(quantile_u64_sorted(pooled_fast, 0.50));
                fast_p99.push_back(quantile_u64_sorted(pooled_fast, 0.99));
                slow_p99.push_back(quantile_u64_sorted(pooled_slow, 0.99));
                peak_used_mib.push_back(static_cast<double>(max_used_observed.load()) / (1024.0 * 1024.0));
            }
        }

        GridPointResult gpr;
        gpr.suite = "Bench-1A";
        gpr.case_id = "A3_g0_mixed_elephant_mouse";
        gpr.description = "G0 mixed Elephant (2MiB SLOW) + Mouse (1KiB FAST) isolation at T=8";
        gpr.params = {
            {"impl", "G0_single_lock"},
            {"fast_threads", "4"},
            {"slow_threads", "4"},
            {"total_mib", "32"},
            {"fast_reserve_mib", "8"}
        };
        gpr.assertions.push_back("peak_used_bytes <= 32 MiB");
        gpr.metrics.push_back(summarize_metric("fast_throughput_mops", "M ops/s", fast_mops));
        gpr.metrics.push_back(summarize_metric("fast_p50_ns", "ns", fast_p50));
        gpr.metrics.push_back(summarize_metric("fast_p99_ns", "ns", fast_p99));
        gpr.metrics.push_back(summarize_metric("slow_p99_ns", "ns", slow_p99));
        gpr.metrics.push_back(summarize_metric("peak_used_mib", "MiB", peak_used_mib));
        std::printf("  [%-24s] fast=%.3f Mops/s fastP99=%.0fns slowP99=%.0fus peak=%.2f MiB\n",
                    gpr.case_id.c_str(), gpr.metrics[0].median, gpr.metrics[2].median,
                    gpr.metrics[3].median / 1000.0, gpr.metrics[4].median);
        out.push_back(std::move(gpr));
    }

    /* A4: User-space non-ABI G1 sharded credit cache reference prototype */
    double g1_t1_tput = 0.0;
    for (uint32_t T : thread_grid) {
        std::vector<double> tput_mops, p50_ns, p99_ns;
        const uint32_t total_runs = cli.warmup + cli.runs;
        for (uint32_t r = 0u; r < total_runs; ++r) {
            slc_engine_t eng = create_test_engine(1u);
            slc_gate_t gate = create_test_gate(eng, 32LL * 1024 * 1024, 8LL * 1024 * 1024,
                                               SLC_DEADLINE_MODE_LAZY);
            UserG1Parent parent;
            parent.gate = gate;
            std::vector<UserG1Shard> shards(T);
            for (uint32_t t = 0u; t < T; ++t) {
                shards[t].init(&parent);
            }

            std::atomic<bool> stop_flag{false};
            std::atomic<bool> measure_flag{false};
            StartBarrier barrier(T + 1u);
            std::vector<uint64_t> thread_ops(T, 0ULL);
            std::vector<std::vector<uint64_t>> thread_lats(T);
            for (uint32_t t = 0u; t < T; ++t) {
                thread_lats[t].reserve(200000u);
            }

            std::vector<std::thread> threads;
            threads.reserve(T);
            for (uint32_t t = 0u; t < T; ++t) {
                threads.emplace_back([&, t]() {
                    barrier.arrive_and_wait();
                    uint64_t ops = 0ULL;
                    uint64_t iter = 0ULL;
                    while (!stop_flag.load(std::memory_order_relaxed)) {
                        const bool rec =
                            measure_flag.load(std::memory_order_relaxed) && ((iter & 31ULL) == 0ULL);
                        const uint64_t t0 = rec ? now_ns() : 0ULL;
                        uint64_t tok = 0u;
                        if (shards[t].try_acquire(256, &tok)) {
                            shards[t].release(tok);
                        }
                        if (rec) {
                            thread_lats[t].push_back(now_ns() - t0);
                        }
                        if (measure_flag.load(std::memory_order_relaxed)) {
                            ++ops;
                        }
                        ++iter;
                    }
                    shards[t].flush();
                    thread_ops[t] = ops;
                });
            }

            barrier.arrive_and_wait();
            std::this_thread::sleep_for(std::chrono::milliseconds(warmup_ms));
            const uint64_t m_start = now_ns();
            measure_flag.store(true, std::memory_order_release);
            std::this_thread::sleep_for(std::chrono::milliseconds(steady_ms));
            stop_flag.store(true, std::memory_order_release);
            const uint64_t m_end = now_ns();
            for (auto& th : threads) {
                th.join();
            }

            for (uint32_t t = 0u; t < T; ++t) {
                if (shards[t].active_slot_count.load() != 0u) {
                    std::abort();
                }
            }
            SLC_REQ_OK(slc_gate_destroy(gate));
            SLC_REQ_OK(slc_engine_destroy(eng, 5000u));

            if (r >= cli.warmup) {
                uint64_t total_ops = 0ULL;
                std::vector<uint64_t> pooled;
                for (uint32_t t = 0u; t < T; ++t) {
                    total_ops += thread_ops[t];
                    pooled.insert(pooled.end(), thread_lats[t].begin(), thread_lats[t].end());
                }
                std::sort(pooled.begin(), pooled.end());
                const double sec = static_cast<double>(m_end - m_start) / 1e9;
                tput_mops.push_back((static_cast<double>(total_ops) / sec) / 1e6);
                p50_ns.push_back(quantile_u64_sorted(pooled, 0.50));
                p99_ns.push_back(quantile_u64_sorted(pooled, 0.99));
            }
        }

        GridPointResult gpr;
        gpr.suite = "Bench-1A";
        gpr.case_id = "A4_g1_user_proto_T" + std::to_string(T) + "_256B";
        gpr.description =
            "Non-ABI user-space G1 sharded-credit reference atop G0 (NOT equivalent to in-lib slc_gate_cache_t)";
        gpr.params = {
            {"impl", "G1_user_proto_non_abi"},
            {"release_mode", "same_thread"},
            {"threads", std::to_string(T)},
            {"lease_bytes", "256"},
            {"semantic_equivalent", "false"}
        };
        auto s_tput = summarize_metric("throughput_mops", "M ops/s", tput_mops);
        if (T == 1u) {
            g1_t1_tput = s_tput.median;
        }
        std::vector<double> eff_vals;
        for (double v : tput_mops) {
            const double base = (g1_t1_tput > 0.0) ? g1_t1_tput : v;
            eff_vals.push_back(100.0 * v / (static_cast<double>(T) * base));
        }
        gpr.metrics.push_back(s_tput);
        gpr.metrics.push_back(summarize_metric("scaling_efficiency_pct", "%", eff_vals));
        gpr.metrics.push_back(summarize_metric("latency_p50_ns", "ns", p50_ns));
        gpr.metrics.push_back(summarize_metric("latency_p99_ns", "ns", p99_ns));
        std::printf("  [%-24s] med=%.3f Mops/s (IQR=%.2f%%) eff=%.1f%% P50=%.0fns P99=%.0fns\n",
                    gpr.case_id.c_str(), s_tput.median, s_tput.rel_iqr_pct,
                    gpr.metrics[1].median, gpr.metrics[2].median, gpr.metrics[3].median);
        out.push_back(std::move(gpr));
    }
}

/* ============================================================================
 * Bench-1B: CompletionQueue MPSC Coalesced Wakeup Throughput & Latency
 * ============================================================================ */
struct alignas(64) CqProdNode {
    slc_cq_node_t cq_node{};
    uint64_t post_ns = 0ULL;
    std::atomic<bool> in_use{false};
};

struct CqWakeCtx {
    std::mutex mu;
    std::condition_variable cv;
    std::atomic<bool> notified{false};
    std::atomic<uint64_t> wake_calls{0ULL};
};

void cq_bench_wake_fn(void* raw) noexcept {
    auto* ctx = static_cast<CqWakeCtx*>(raw);
    ctx->wake_calls.fetch_add(1ULL, std::memory_order_relaxed);
    {
        std::lock_guard<std::mutex> lk(ctx->mu);
        ctx->notified.store(true, std::memory_order_release);
    }
    ctx->cv.notify_one();
}

void run_bench_1b_case(const BenchCli& cli,
                       uint32_t P,
                       size_t max_events,
                       bool use_wake_fn,
                       bool bursty_mode,
                       std::vector<GridPointResult>& out) {
    const uint32_t warmup_ms = cli.smoke ? 15u : 60u;
    const uint32_t steady_ms = cli.smoke ? 60u : 350u;
    constexpr size_t kNodesPerProd = 2048u;
    const uint32_t total_runs = cli.warmup + cli.runs;

    std::vector<double> tput_mev, avg_batch, coalesce_ratio, wake_per_ev, p50_us, p95_us, p99_us, trans_rate;

    for (uint32_t r = 0u; r < total_runs; ++r) {
        CqWakeCtx wake_ctx;
        slc_cq_options_t cq_opts{};
        SLC_REQ_OK(slc_cq_options_init(&cq_opts, sizeof(cq_opts)));
        cq_opts.wake_fn = use_wake_fn ? &cq_bench_wake_fn : nullptr;
        cq_opts.wake_ctx = use_wake_fn ? &wake_ctx : nullptr;
        slc_cq_t cq = nullptr;
        SLC_REQ_OK(slc_cq_create(&cq_opts, &cq));

        std::vector<std::vector<CqProdNode>> prod_nodes(P);
        for (uint32_t p = 0u; p < P; ++p) {
            prod_nodes[p] = std::vector<CqProdNode>(kNodesPerProd);
            for (size_t i = 0u; i < kNodesPerProd; ++i) {
                SLC_REQ_OK(slc_cq_node_init(&prod_nodes[p][i].cq_node, sizeof(slc_cq_node_t)));
            }
        }

        std::atomic<bool> stop_prod{false};
        std::atomic<bool> measure_flag{false};
        std::atomic<uint64_t> total_posted{0ULL};
        std::atomic<uint64_t> steady_posted{0ULL};
        std::atomic<uint32_t> active_prods{P};
        StartBarrier barrier(P + 2u);

        std::vector<std::thread> producers;
        producers.reserve(P);
        for (uint32_t p = 0u; p < P; ++p) {
            producers.emplace_back([&, p]() {
                auto& nodes = prod_nodes[p];
                size_t idx = 0u;
                uint64_t seq = 0ULL;
                barrier.arrive_and_wait();
                while (!stop_prod.load(std::memory_order_relaxed)) {
                    const uint32_t batch_lim = bursty_mode ? 64u : 1u;
                    for (uint32_t b = 0u; b < batch_lim; ++b) {
                        if (stop_prod.load(std::memory_order_relaxed)) {
                            break;
                        }
                        CqProdNode& pn = nodes[idx];
                        while (pn.in_use.load(std::memory_order_acquire)) {
                            if (stop_prod.load(std::memory_order_relaxed)) {
                                break;
                            }
                            std::this_thread::yield();
                        }
                        if (stop_prod.load(std::memory_order_relaxed)) {
                            break;
                        }
                        const bool meas = measure_flag.load(std::memory_order_relaxed);
                        pn.post_ns = (meas && ((seq & 7ULL) == 0ULL)) ? now_ns() : 0ULL;
                        pn.in_use.store(true, std::memory_order_release);
                        const slc_err_t prc =
                            slc_cq_post(cq, &pn.cq_node, &pn, meas ? 1ULL : 0ULL, SLC_OK);
                        if (prc != SLC_OK) {
                            pn.in_use.store(false, std::memory_order_release);
                            break;
                        }
                        total_posted.fetch_add(1ULL, std::memory_order_relaxed);
                        if (meas) {
                            steady_posted.fetch_add(1ULL, std::memory_order_relaxed);
                        }
                        idx = (idx + 1u) % kNodesPerProd;
                        ++seq;
                    }
                    if (bursty_mode && !stop_prod.load(std::memory_order_relaxed)) {
                        std::this_thread::sleep_for(std::chrono::microseconds(100));
                    }
                }
                active_prods.fetch_sub(1u, std::memory_order_release);
                if (use_wake_fn) {
                    cq_bench_wake_fn(&wake_ctx);
                }
            });
        }

        uint64_t drained_total = 0ULL;
        uint64_t steady_drained = 0ULL;
        uint64_t drain_calls = 0ULL;
        uint64_t nonempty_drains = 0ULL;
        uint64_t transient_empty_hits = 0ULL;
        uint64_t wake_calls_steady_start = 0ULL;
        uint64_t steady_drain_calls_start = 0ULL;
        uint64_t steady_nonempty_start = 0ULL;
        uint64_t steady_trans_start = 0ULL;
        uint64_t lost_wakeups = 0ULL;
        std::vector<uint64_t> e2e_lats;
        e2e_lats.reserve(250000u);

        std::thread consumer([&]() {
            std::vector<slc_cq_event_t> evs(max_events);
            barrier.arrive_and_wait();
            bool steady_latched = false;
            for (;;) {
                if (!steady_latched && measure_flag.load(std::memory_order_acquire)) {
                    steady_latched = true;
                    wake_calls_steady_start = wake_ctx.wake_calls.load(std::memory_order_relaxed);
                    steady_drain_calls_start = drain_calls;
                    steady_nonempty_start = nonempty_drains;
                    steady_trans_start = transient_empty_hits;
                }
                uint32_t flags = 0u;
                const size_t n = slc_cq_drain(cq, evs.data(), max_events, &flags);
                ++drain_calls;
                if (n > 0u) {
                    ++nonempty_drains;
                    drained_total += n;
                    const uint64_t t_drain = now_ns();
                    for (size_t i = 0u; i < n; ++i) {
                        if (evs[i].user_tag == 1ULL) {
                            ++steady_drained;
                        }
                        auto* pn = static_cast<CqProdNode*>(evs[i].user_ctx);
                        if (pn->post_ns != 0ULL && t_drain >= pn->post_ns) {
                            e2e_lats.push_back(t_drain - pn->post_ns);
                        }
                        pn->in_use.store(false, std::memory_order_release);
                    }
                    if ((flags & SLC_CQ_FLAG_MORE) != 0u) {
                        continue;
                    }
                } else {
                    if ((flags & SLC_CQ_FLAG_TRANSIENT_EMPTY) != 0u) {
                        ++transient_empty_hits;
                    }
                    if (active_prods.load(std::memory_order_acquire) == 0u &&
                        drained_total >= total_posted.load(std::memory_order_acquire)) {
                        break;
                    }
                    if (use_wake_fn) {
                        std::unique_lock<std::mutex> lk(wake_ctx.mu);
                        if (wake_ctx.notified.load(std::memory_order_acquire)) {
                            wake_ctx.notified.store(false, std::memory_order_release);
                            continue;
                        }
                        if (active_prods.load(std::memory_order_acquire) == 0u &&
                            drained_total >= total_posted.load(std::memory_order_acquire)) {
                            break;
                        }
                        const bool woke = wake_ctx.cv.wait_for(
                            lk, std::chrono::milliseconds(50), [&]() {
                                return wake_ctx.notified.load(std::memory_order_acquire) ||
                                       active_prods.load(std::memory_order_acquire) == 0u;
                            });
                        wake_ctx.notified.store(false, std::memory_order_release);
                        if (!woke && drained_total < total_posted.load(std::memory_order_acquire)) {
                            ++lost_wakeups;
                        }
                    } else {
                        for (int sp = 0; sp < 32; ++sp) {
                            std::atomic_signal_fence(std::memory_order_seq_cst);
                        }
                        std::this_thread::yield();
                    }
                }
            }
        });

        barrier.arrive_and_wait();
        std::this_thread::sleep_for(std::chrono::milliseconds(warmup_ms));
        const uint64_t m_start = now_ns();
        measure_flag.store(true, std::memory_order_release);
        std::this_thread::sleep_for(std::chrono::milliseconds(steady_ms));
        const uint64_t m_end = now_ns();
        const uint64_t wake_calls_end = wake_ctx.wake_calls.load(std::memory_order_relaxed);
        stop_prod.store(true, std::memory_order_release);
        for (auto& th : producers) {
            th.join();
        }
        consumer.join();

        if (lost_wakeups != 0ULL) {
            std::fprintf(stderr, "FATAL: Bench-1B detected lost wakeups!\n");
            std::abort();
        }
        SLC_REQ_OK(slc_cq_close(cq));
        SLC_REQ_OK(slc_cq_destroy(cq));

        if (r >= cli.warmup) {
            std::sort(e2e_lats.begin(), e2e_lats.end());
            const double sec = static_cast<double>(m_end - m_start) / 1e9;
            const uint64_t posted_s = steady_posted.load();
            const uint64_t wakes_s =
                (wake_calls_end >= wake_calls_steady_start)
                    ? (wake_calls_end - wake_calls_steady_start)
                    : 0ULL;
            const uint64_t ne_drains_s =
                (nonempty_drains > steady_nonempty_start) ? (nonempty_drains - steady_nonempty_start) : 1ULL;
            const uint64_t drains_s =
                (drain_calls > steady_drain_calls_start) ? (drain_calls - steady_drain_calls_start) : 1ULL;
            const uint64_t trans_s =
                (transient_empty_hits >= steady_trans_start)
                    ? (transient_empty_hits - steady_trans_start)
                    : 0ULL;

            tput_mev.push_back((static_cast<double>(posted_s) / sec) / 1e6);
            avg_batch.push_back(static_cast<double>(steady_drained) / static_cast<double>(ne_drains_s));
            coalesce_ratio.push_back(
                wakes_s > 0ULL ? static_cast<double>(posted_s) / static_cast<double>(wakes_s)
                               : static_cast<double>(posted_s));
            wake_per_ev.push_back(
                posted_s > 0ULL ? static_cast<double>(wakes_s) / static_cast<double>(posted_s) : 0.0);
            trans_rate.push_back(100.0 * static_cast<double>(trans_s) / static_cast<double>(drains_s));
            p50_us.push_back(quantile_u64_sorted(e2e_lats, 0.50) / 1000.0);
            p95_us.push_back(quantile_u64_sorted(e2e_lats, 0.95) / 1000.0);
            p99_us.push_back(quantile_u64_sorted(e2e_lats, 0.99) / 1000.0);
        }
    }

    const std::string mode_tag = !use_wake_fn ? "W0_poll" : (bursty_mode ? "W1_bursty" : "W1_sat");
    GridPointResult gpr;
    gpr.suite = "Bench-1B";
    gpr.case_id = "B_" + mode_tag + "_P" + std::to_string(P) + "_M" + std::to_string(max_events);
    gpr.description = "CompletionQueue MPSC post/drain throughput, batching & coalesced wakeup";
    gpr.params = {
        {"mode", mode_tag},
        {"producers", std::to_string(P)},
        {"max_events", std::to_string(max_events)}
    };
    gpr.assertions.push_back("lost_wakeups == 0");
    gpr.metrics.push_back(summarize_metric("throughput_mevents_s", "M events/s", tput_mev));
    gpr.metrics.push_back(summarize_metric("avg_batch_size", "events/drain", avg_batch));
    gpr.metrics.push_back(summarize_metric("coalescing_ratio", "events/wake", coalesce_ratio));
    gpr.metrics.push_back(summarize_metric("wake_per_event", "wakes/event", wake_per_ev));
    gpr.metrics.push_back(summarize_metric("transient_empty_pct", "%", trans_rate));
    gpr.metrics.push_back(summarize_metric("e2e_p50_us", "us", p50_us));
    gpr.metrics.push_back(summarize_metric("e2e_p95_us", "us", p95_us));
    gpr.metrics.push_back(summarize_metric("e2e_p99_us", "us", p99_us));
    std::printf("  [%-24s] med=%.3f Mev/s (IQR=%.2f%%) batch=%.1f coal=%.1fx P50=%.1fus P99=%.1fus\n",
                gpr.case_id.c_str(), gpr.metrics[0].median, gpr.metrics[0].rel_iqr_pct,
                gpr.metrics[1].median, gpr.metrics[2].median, gpr.metrics[5].median, gpr.metrics[7].median);
    out.push_back(std::move(gpr));
}

void run_bench_1b(const BenchCli& cli, std::vector<GridPointResult>& out) {
    std::printf("\n=== Bench-1B: CompletionQueue Coalesced Wakeup ===\n");
    for (uint32_t P : {1u, 2u, 4u, 8u}) {
        run_bench_1b_case(cli, P, 64u, false, false, out);
    }
    for (uint32_t P : {1u, 2u, 4u, 8u}) {
        run_bench_1b_case(cli, P, 64u, true, false, out);
    }
    for (uint32_t P : {4u, 8u}) {
        run_bench_1b_case(cli, P, 16u, true, false, out);
        run_bench_1b_case(cli, P, 256u, true, false, out);
    }
    for (uint32_t P : {1u, 2u, 4u, 8u}) {
        run_bench_1b_case(cli, P, 64u, true, true, out);
    }
}

/* ============================================================================
 * Bench-1C: ACTIVE Queue Deadline Scan Overhead & TimerHeap Cancel
 * ============================================================================ */
struct DeadlineOpRec {
    slc_op_storage_t storage{};
    slc_op_t op = nullptr;
    uint64_t target_ns = 0ULL;
    bool is_probe_target = false;
    std::atomic<uint64_t>* expired_count = nullptr;
    std::atomic<uint64_t>* completed_count = nullptr;
    uint64_t* jitter_slot_ns = nullptr;
};

void deadline_op_cb(void* raw, slc_err_t ec, slc_lease_token_t lease) noexcept {
    auto* rec = static_cast<DeadlineOpRec*>(raw);
    if (ec == SLC_OK && lease != 0u) {
        std::abort();
    }
    if (rec->is_probe_target && ec == SLC_ERR_DEADLINE_EXCEEDED) {
        const uint64_t t = now_ns();
        if (rec->jitter_slot_ns != nullptr) {
            *rec->jitter_slot_ns = (t >= rec->target_ns) ? (t - rec->target_ns) : 0ULL;
        }
        rec->expired_count->fetch_add(1ULL, std::memory_order_release);
    }
    rec->completed_count->fetch_add(1ULL, std::memory_order_release);
}

void run_bench_1c(const BenchCli& cli, std::vector<GridPointResult>& out) {
    std::printf("\n=== Bench-1C: ACTIVE Queue Deadline & TimerHeap Cancel ===\n");
    const uint32_t total_runs = cli.warmup + cli.runs;

    /* Baseline FAST probe latency with Q=0 (no queued waiters, no timer active) */
    {
        std::vector<double> base_p50_us, base_p99_us, base_max_us;
        for (uint32_t r = 0u; r < total_runs; ++r) {
            slc_engine_t eng = create_test_engine(1u);
            slc_gate_t gate = create_test_gate(eng, 1024LL * 1024, 512LL * 1024,
                                               SLC_DEADLINE_MODE_ACTIVE);
            std::vector<uint64_t> probes;
            probes.reserve(200000u);
            const uint64_t t_end = now_ns() + (cli.smoke ? 20000000ULL : 80000000ULL);
            while (now_ns() < t_end) {
                const uint64_t t0 = now_ns();
                slc_lease_token_t tok = 0u;
                SLC_REQ_OK(slc_gate_acquire_sync(gate, nullptr, 0u, SLC_LANE_FAST, 256, &tok));
                SLC_REQ_OK(slc_gate_release(gate, tok));
                probes.push_back(now_ns() - t0);
            }
            SLC_REQ_OK(slc_gate_destroy(gate));
            SLC_REQ_OK(slc_engine_destroy(eng, 5000u));
            if (r >= cli.warmup) {
                std::sort(probes.begin(), probes.end());
                base_p50_us.push_back(quantile_u64_sorted(probes, 0.50) / 1000.0);
                base_p99_us.push_back(quantile_u64_sorted(probes, 0.99) / 1000.0);
                base_max_us.push_back(static_cast<double>(probes.back()) / 1000.0);
            }
        }
        GridPointResult gpr;
        gpr.suite = "Bench-1C";
        gpr.case_id = "C1_gate_fast_baseline_Q0";
        gpr.description = "Quiescent FAST probe baseline on ACTIVE ByteGate with Q=0";
        gpr.params = {{"Q", "0"}};
        gpr.metrics.push_back(summarize_metric("fast_probe_p50_us", "us", base_p50_us));
        gpr.metrics.push_back(summarize_metric("fast_probe_p99_us", "us", base_p99_us));
        gpr.metrics.push_back(summarize_metric("fast_probe_max_us", "us", base_max_us));
        std::printf("  [%-24s] fastP50=%.2fus fastP99=%.2fus fastMax=%.2fus\n",
                    gpr.case_id.c_str(), gpr.metrics[0].median, gpr.metrics[1].median, gpr.metrics[2].median);
        out.push_back(std::move(gpr));
    }

    /* Scenario I: ByteGate ACTIVE deadline scan at Q in {1000, 5000, 10000} */
    for (uint32_t Q : {1000u, 5000u, 10000u}) {
        std::vector<double> jitter_p50_ms, jitter_p99_ms, tick_spread_us;
        std::vector<double> fast_p50_us, fast_p99_us, fast_p999_us, fast_max_us;
        const uint32_t kTicks = 10u;
        const uint32_t kOpsPerTick = 10u;
        const uint32_t kProbeTargets = kTicks * kOpsPerTick;

        for (uint32_t r = 0u; r < total_runs; ++r) {
            slc_engine_t eng = create_test_engine(1u);
            slc_gate_t gate = create_test_gate(eng, 1024LL * 1024, 512LL * 1024,
                                               SLC_DEADLINE_MODE_ACTIVE);

            /* Occupy entire SLOW headroom (512 KiB) so all subsequent SLOW ops queue */
            slc_lease_token_t blocker = 0u;
            SLC_REQ_OK(slc_gate_acquire_sync(gate, nullptr, 0u, SLC_LANE_SLOW, 512LL * 1024, &blocker));

            std::vector<DeadlineOpRec> ops(Q);
            std::vector<uint64_t> jitters_ns(kProbeTargets, 0ULL);
            std::atomic<uint64_t> expired_count{0ULL};
            std::atomic<uint64_t> completed_count{0ULL};

            slc_op_attrs_t attrs{};
            SLC_REQ_OK(slc_op_attrs_init(&attrs, sizeof(attrs)));

            /* First enqueue Q - kProbeTargets long-deadline ops (600ms) so queue depth stays ~Q */
            const uint32_t q_long = Q - kProbeTargets;
            attrs.queue_deadline_ms = cli.smoke ? 250u : 600u;
            for (uint32_t i = 0u; i < q_long; ++i) {
                ops[i].expired_count = &expired_count;
                ops[i].completed_count = &completed_count;
                slc_lease_token_t out_l = 0u;
                const slc_err_t rc = slc_gate_acquire_async_ex(
                    gate, nullptr, 0u, SLC_LANE_SLOW, 1024, &attrs,
                    &ops[i].storage, &deadline_op_cb, &ops[i], &out_l, &ops[i].op);
                if (rc != SLC_PENDING) {
                    abort_on_err("slc_gate_acquire_async_ex(long)", rc, __LINE__);
                }
            }

            /* Enqueue kProbeTargets staggered expiring ops across 10 ticks */
            for (uint32_t k = 0u; k < kProbeTargets; ++k) {
                const uint32_t idx = q_long + k;
                const uint32_t tick = k / kOpsPerTick;
                const uint64_t dl_ms = cli.smoke ? (20u + tick * 6u) : (40u + tick * 15u);
                attrs.queue_deadline_ms = dl_ms;
                ops[idx].is_probe_target = true;
                ops[idx].expired_count = &expired_count;
                ops[idx].completed_count = &completed_count;
                ops[idx].jitter_slot_ns = &jitters_ns[k];
                const uint64_t t_enq = now_ns();
                ops[idx].target_ns = t_enq + dl_ms * 1000000ULL;
                slc_lease_token_t out_l = 0u;
                const slc_err_t rc = slc_gate_acquire_async_ex(
                    gate, nullptr, 0u, SLC_LANE_SLOW, 1024, &attrs,
                    &ops[idx].storage, &deadline_op_cb, &ops[idx], &out_l, &ops[idx].op);
                if (rc != SLC_PENDING) {
                    abort_on_err("slc_gate_acquire_async_ex(target)", rc, __LINE__);
                }
            }

            /* Probe FAST fast-path continuously across all 10 deadline ticks */
            std::vector<uint64_t> fast_probes;
            fast_probes.reserve(500000u);
            const uint64_t window_end_ns =
                now_ns() + (cli.smoke ? 90000000ULL : 195000000ULL);
            while (now_ns() < window_end_ns ||
                   expired_count.load(std::memory_order_acquire) < kProbeTargets) {
                const uint64_t t0 = now_ns();
                slc_lease_token_t tok = 0u;
                SLC_REQ_OK(slc_gate_acquire_sync(gate, nullptr, 0u, SLC_LANE_FAST, 256, &tok));
                SLC_REQ_OK(slc_gate_release(gate, tok));
                fast_probes.push_back(now_ns() - t0);
                if (now_ns() > window_end_ns + 500000000ULL) {
                    break;
                }
            }

            /* Cancel remaining ops so gate cleans up immediately */
            for (uint32_t i = 0u; i < Q; ++i) {
                if (ops[i].op != nullptr) {
                    (void)slc_op_cancel(ops[i].op);
                }
            }
            const uint64_t drain_deadline_ns = now_ns() + 5000000000ULL;
            while (completed_count.load(std::memory_order_acquire) < Q) {
                if (now_ns() > drain_deadline_ns) {
                    std::fprintf(stderr, "FATAL: Bench-1C drain timeout (%llu / %u)\n",
                                 static_cast<unsigned long long>(completed_count.load()), Q);
                    std::abort();
                }
                std::this_thread::yield();
            }
            SLC_REQ_OK(slc_gate_release(gate, blocker));
            SLC_REQ_OK(slc_gate_destroy(gate));
            SLC_REQ_OK(slc_engine_destroy(eng, 5000u));

            if (r >= cli.warmup) {
                std::vector<double> tick_spreads;
                for (uint32_t tick = 0u; tick < kTicks; ++tick) {
                    uint64_t mn = UINT64_MAX;
                    uint64_t mx = 0ULL;
                    for (uint32_t j = 0u; j < kOpsPerTick; ++j) {
                        const uint64_t v = jitters_ns[tick * kOpsPerTick + j];
                        if (v < mn) mn = v;
                        if (v > mx) mx = v;
                    }
                    tick_spreads.push_back(static_cast<double>(mx - mn) / 1000.0);
                }
                std::sort(jitters_ns.begin(), jitters_ns.end());
                std::sort(fast_probes.begin(), fast_probes.end());
                std::sort(tick_spreads.begin(), tick_spreads.end());

                jitter_p50_ms.push_back(quantile_u64_sorted(jitters_ns, 0.50) / 1e6);
                jitter_p99_ms.push_back(quantile_u64_sorted(jitters_ns, 0.99) / 1e6);
                tick_spread_us.push_back(quantile_sorted(tick_spreads, 0.99));
                fast_p50_us.push_back(quantile_u64_sorted(fast_probes, 0.50) / 1000.0);
                fast_p99_us.push_back(quantile_u64_sorted(fast_probes, 0.99) / 1000.0);
                fast_p999_us.push_back(quantile_u64_sorted(fast_probes, 0.999) / 1000.0);
                fast_max_us.push_back(static_cast<double>(fast_probes.back()) / 1000.0);
            }
        }

        GridPointResult gpr;
        gpr.suite = "Bench-1C";
        gpr.case_id = "C1_active_gate_Q" + std::to_string(Q);
        gpr.description = "ByteGate ACTIVE deadline scan overhead & same-gate FAST blocking jitter";
        gpr.params = {{"Q", std::to_string(Q)}, {"ticks", "10"}};
        gpr.metrics.push_back(summarize_metric("deadline_jitter_p50_ms", "ms", jitter_p50_ms));
        gpr.metrics.push_back(summarize_metric("deadline_jitter_p99_ms", "ms", jitter_p99_ms));
        gpr.metrics.push_back(summarize_metric("batch_cb_spread_p99_us", "us", tick_spread_us));
        gpr.metrics.push_back(summarize_metric("fast_probe_p50_us", "us", fast_p50_us));
        gpr.metrics.push_back(summarize_metric("fast_probe_p99_us", "us", fast_p99_us));
        gpr.metrics.push_back(summarize_metric("fast_probe_p999_us", "us", fast_p999_us));
        gpr.metrics.push_back(summarize_metric("fast_probe_max_us", "us", fast_max_us));
        std::printf(
            "  [%-24s] jitP99=%.2fms fastP50=%.2fus fastP99=%.2fus fastP99.9=%.2fus fastMax=%.1fus (IQR=%.2f%%)\n",
            gpr.case_id.c_str(), gpr.metrics[1].median, gpr.metrics[3].median,
            gpr.metrics[4].median, gpr.metrics[5].median, gpr.metrics[6].median,
            gpr.metrics[4].rel_iqr_pct);
        out.push_back(std::move(gpr));
    }

    /* Scenario II: M concurrent TaskGroups TimerHeap::cancel latency at M in {1000, 5000, 10000} */
    for (uint32_t M : {1000u, 5000u, 10000u}) {
        std::vector<double> cancel_p50_us, cancel_p95_us, cancel_p99_us, cancel_top_half_p99_us;
        for (uint32_t r = 0u; r < total_runs; ++r) {
            slc_engine_t eng = create_test_engine(1u);
            std::vector<slc_group_t> grps(M, nullptr);
            std::vector<uint32_t> order(M, 0u);
            for (uint32_t i = 0u; i < M; ++i) {
                SLC_REQ_OK(slc_group_create(eng, SLC_LANE_FAST, 60000u + i, &grps[i]));
                SLC_REQ_OK(slc_group_seal(grps[i]));
                order[i] = i;
            }
            /* Deterministic Fisher-Yates shuffle so TimerHeap::cancel hits average-case O(M) scan */
            uint64_t rng = cli.seed ^ (static_cast<uint64_t>(M) * 0x9E3779B97F4A7C15ULL) ^ r;
            for (uint32_t i = M - 1u; i > 0u; --i) {
                rng += 0x9E3779B97F4A7C15ULL;
                uint64_t z = rng;
                z = (z ^ (z >> 30)) * 0xBF58476D1CE4E5B9ULL;
                z = (z ^ (z >> 27)) * 0x94D049BB133111EBULL;
                z ^= (z >> 31);
                const uint32_t j = static_cast<uint32_t>(z % static_cast<uint64_t>(i + 1u));
                std::swap(order[i], order[j]);
            }
            std::vector<uint64_t> cancel_ns(M, 0ULL);
            for (uint32_t k = 0u; k < M; ++k) {
                const uint64_t t0 = now_ns();
                SLC_REQ_OK(slc_group_destroy(grps[order[k]]));
                cancel_ns[k] = now_ns() - t0;
            }
            SLC_REQ_OK(slc_engine_destroy(eng, 5000u));

            if (r >= cli.warmup) {
                std::vector<uint64_t> top_half(cancel_ns.begin(), cancel_ns.begin() + M / 2u);
                std::sort(cancel_ns.begin(), cancel_ns.end());
                std::sort(top_half.begin(), top_half.end());
                cancel_p50_us.push_back(quantile_u64_sorted(cancel_ns, 0.50) / 1000.0);
                cancel_p95_us.push_back(quantile_u64_sorted(cancel_ns, 0.95) / 1000.0);
                cancel_p99_us.push_back(quantile_u64_sorted(cancel_ns, 0.99) / 1000.0);
                cancel_top_half_p99_us.push_back(quantile_u64_sorted(top_half, 0.99) / 1000.0);
            }
        }
        GridPointResult gpr;
        gpr.suite = "Bench-1C";
        gpr.case_id = "C2_timer_heap_cancel_M" + std::to_string(M);
        gpr.description = "M concurrent TaskGroups soft_deadline TimerHeap::cancel latency";
        gpr.params = {{"M", std::to_string(M)}};
        gpr.metrics.push_back(summarize_metric("cancel_p50_us", "us", cancel_p50_us));
        gpr.metrics.push_back(summarize_metric("cancel_p95_us", "us", cancel_p95_us));
        gpr.metrics.push_back(summarize_metric("cancel_p99_us", "us", cancel_p99_us));
        gpr.metrics.push_back(summarize_metric("cancel_top_half_p99_us", "us", cancel_top_half_p99_us));
        std::printf("  [%-24s] cancelP50=%.2fus P99=%.2fus topHalfP99=%.2fus (IQR=%.2f%%)\n",
                    gpr.case_id.c_str(), gpr.metrics[0].median, gpr.metrics[2].median,
                    gpr.metrics[3].median, gpr.metrics[2].rel_iqr_pct);
        out.push_back(std::move(gpr));
    }
}

/* ============================================================================
 * Bench-1D: Barrier-Controlled Burst delta_malloc / delta_free (M-05 Protocol)
 * ============================================================================ */
struct WorkerBarrierCtx {
    std::mutex mu;
    std::condition_variable cv;
    std::atomic<uint32_t> entered{0u};
    bool release = false;
};

void barrier_worker_fn(uint32_t /*slot_id*/, void* /*slot_ws*/, void* raw) noexcept {
    auto* ctx = static_cast<WorkerBarrierCtx*>(raw);
    std::unique_lock<std::mutex> lk(ctx->mu);
    ctx->entered.fetch_add(1u, std::memory_order_release);
    ctx->cv.wait(lk, [&]() { return ctx->release; });
}

void noop_work_fn(uint32_t /*slot_id*/, void* /*slot_ws*/, void* /*ctx*/) noexcept {}

void wait_engine_idle(slc_engine_t eng, uint64_t expected_completed) {
    slc_engine_stats_t st{};
    st.struct_size = static_cast<uint32_t>(sizeof(st));
    st.abi_version = SLC_ENGINE_STATS_ABI_VERSION;
    for (;;) {
        SLC_REQ_OK(slc_engine_get_stats(eng, &st));
        if (st.active_tasks == 0ULL && st.completed_tasks >= expected_completed) {
            return;
        }
        std::this_thread::yield();
    }
}

void run_bench_1d_case(const BenchCli& cli,
                       uint32_t B,
                       bool saturate_free_cache,
                       std::vector<GridPointResult>& out) {
    constexpr uint32_t kWorkers = 4u;
    const uint32_t total_runs = cli.warmup + cli.runs;

    std::vector<double> d_malloc_enq, d_free_enq, d_malloc_drain, d_free_drain;
    std::vector<double> post_p50_ns, post_p95_ns, post_p99_ns, peak_depths;

    for (uint32_t r = 0u; r < total_runs; ++r) {
        slc_engine_t eng = create_test_engine(kWorkers);
        uint64_t completed_so_far = 0ULL;

        /* Phase 1: Warmup & optional saturation of free_nodes_ up to kMaxCachedNodes=1024 */
        {
            WorkerBarrierCtx w_ctx;
            for (uint32_t w = 0u; w < kWorkers; ++w) {
                SLC_REQ_OK(slc_engine_post(eng, SLC_PRIO_P1_COMPUTE, SLC_LANE_FAST,
                                           &barrier_worker_fn, &w_ctx, nullptr));
            }
            while (w_ctx.entered.load(std::memory_order_acquire) < kWorkers) {
                std::this_thread::yield();
            }
            const uint32_t warm_burst = saturate_free_cache ? 1024u : 0u;
            for (uint32_t i = 0u; i < warm_burst; ++i) {
                SLC_REQ_OK(slc_engine_post(eng, SLC_PRIO_P1_COMPUTE, SLC_LANE_FAST,
                                           &noop_work_fn, nullptr, nullptr));
            }
            {
                std::lock_guard<std::mutex> lk(w_ctx.mu);
                w_ctx.release = true;
            }
            w_ctx.cv.notify_all();
            completed_so_far += static_cast<uint64_t>(kWorkers + warm_burst);
            wait_engine_idle(eng, completed_so_far);
        }

        /* Phase 2: Lock all W=4 workers behind barrier so queue drains 0 burst items during post */
        WorkerBarrierCtx b_ctx;
        for (uint32_t w = 0u; w < kWorkers; ++w) {
            SLC_REQ_OK(slc_engine_post(eng, SLC_PRIO_P1_COMPUTE, SLC_LANE_FAST,
                                       &barrier_worker_fn, &b_ctx, nullptr));
        }
        while (b_ctx.entered.load(std::memory_order_acquire) < kWorkers) {
            std::this_thread::yield();
        }

        /* Phase 3: Controlled burst of B tasks with preallocated latency buffer & alloc interposer */
        std::vector<uint64_t> post_lats(B, 0ULL);
        const uint64_t m0 = sluice_test_malloc_calls();
        const uint64_t f0 = sluice_test_free_calls();
        for (uint32_t i = 0u; i < B; ++i) {
            const uint64_t t0 = now_ns();
            SLC_REQ_OK(slc_engine_post(eng, SLC_PRIO_P1_COMPUTE, SLC_LANE_FAST,
                                       &noop_work_fn, nullptr, nullptr));
            post_lats[i] = now_ns() - t0;
        }
        const uint64_t m1 = sluice_test_malloc_calls();
        const uint64_t f1 = sluice_test_free_calls();

        slc_engine_stats_t st{};
        st.struct_size = static_cast<uint32_t>(sizeof(st));
        st.abi_version = SLC_ENGINE_STATS_ABI_VERSION;
        SLC_REQ_OK(slc_engine_get_stats(eng, &st));
        if (st.queued_p1_fast != static_cast<uint64_t>(B)) {
            std::fprintf(stderr, "FATAL: expected queue_peak_depth==%u, got %llu\n",
                         B, static_cast<unsigned long long>(st.queued_p1_fast));
            std::abort();
        }

        /* Phase 4: Release barrier and drain all B tasks, recording drain delta_free separately */
        const uint64_t m2 = sluice_test_malloc_calls();
        const uint64_t f2 = sluice_test_free_calls();
        {
            std::lock_guard<std::mutex> lk(b_ctx.mu);
            b_ctx.release = true;
        }
        b_ctx.cv.notify_all();
        completed_so_far += static_cast<uint64_t>(kWorkers + B);
        wait_engine_idle(eng, completed_so_far);
        const uint64_t m3 = sluice_test_malloc_calls();
        const uint64_t f3 = sluice_test_free_calls();

        SLC_REQ_OK(slc_engine_destroy(eng, 5000u));

        if (r >= cli.warmup) {
            std::sort(post_lats.begin(), post_lats.end());
            d_malloc_enq.push_back(static_cast<double>(m1 - m0));
            d_free_enq.push_back(static_cast<double>(f1 - f0));
            d_malloc_drain.push_back(static_cast<double>(m3 - m2));
            d_free_drain.push_back(static_cast<double>(f3 - f2));
            peak_depths.push_back(static_cast<double>(st.queued_p1_fast));
            post_p50_ns.push_back(quantile_u64_sorted(post_lats, 0.50));
            post_p95_ns.push_back(quantile_u64_sorted(post_lats, 0.95));
            post_p99_ns.push_back(quantile_u64_sorted(post_lats, 0.99));
        }
    }

    const uint32_t expected_avail = saturate_free_cache ? (1024u - kWorkers) : (16u * kWorkers - kWorkers);
    const uint32_t expected_dmalloc = (B > expected_avail) ? (B - expected_avail) : 0u;

    GridPointResult gpr;
    gpr.suite = "Bench-1D";
    gpr.case_id = std::string("D_") + (saturate_free_cache ? "sat1024" : "cold64") +
                  "_B" + std::to_string(B);
    gpr.description =
        "Worker-barrier controlled burst post delta_malloc/delta_free & post latency";
    gpr.params = {
        {"workers", "4"},
        {"burst_B", std::to_string(B)},
        {"cache_state", saturate_free_cache ? "saturated_1024_avail_1020" : "prewarm_64_avail_60"},
        {"idle_balance_after_barrier", std::to_string(expected_avail)},
        {"theoretical_delta_malloc", std::to_string(expected_dmalloc)}
    };
    gpr.assertions.push_back("queue_peak_depth == " + std::to_string(B));
    gpr.metrics.push_back(summarize_metric("delta_malloc_enqueue", "calls", d_malloc_enq));
    gpr.metrics.push_back(summarize_metric("delta_free_enqueue", "calls", d_free_enq));
    gpr.metrics.push_back(summarize_metric("delta_malloc_drain", "calls", d_malloc_drain));
    gpr.metrics.push_back(summarize_metric("delta_free_drain", "calls", d_free_drain));
    gpr.metrics.push_back(summarize_metric("queue_peak_depth", "tasks", peak_depths));
    gpr.metrics.push_back(summarize_metric("post_p50_ns", "ns", post_p50_ns));
    gpr.metrics.push_back(summarize_metric("post_p95_ns", "ns", post_p95_ns));
    gpr.metrics.push_back(summarize_metric("post_p99_ns", "ns", post_p99_ns));
    std::printf(
        "  [%-24s] avail=%u dMalloc=%.0f(exp=%u) dFreeDrain=%.0f postP50=%.0fns postP99=%.0fns\n",
        gpr.case_id.c_str(), expected_avail, gpr.metrics[0].median, expected_dmalloc,
        gpr.metrics[3].median, gpr.metrics[5].median, gpr.metrics[7].median);
    out.push_back(std::move(gpr));
}

void run_bench_1d(const BenchCli& cli, std::vector<GridPointResult>& out) {
    std::printf("\n=== Bench-1D: Barrier-Controlled Burst delta_malloc / delta_free ===\n");
    for (uint32_t B : {512u, 1024u, 2048u, 4096u}) {
        run_bench_1d_case(cli, B, true, out);
    }
    run_bench_1d_case(cli, 512u, false, out);
}

bool parse_args(int argc, char** argv, BenchCli& cli) {
    for (int i = 1; i < argc; ++i) {
        const std::string arg = argv[i];
        auto need_val = [&](const char* flag) -> const char* {
            if (i + 1 >= argc) {
                std::fprintf(stderr, "Missing value for %s\n", flag);
                std::exit(1);
            }
            return argv[++i];
        };
        if (arg == "--suite") {
            cli.suite = need_val("--suite");
        } else if (arg == "--runs") {
            cli.runs = static_cast<uint32_t>(std::strtoul(need_val("--runs"), nullptr, 10));
        } else if (arg == "--warmup") {
            cli.warmup = static_cast<uint32_t>(std::strtoul(need_val("--warmup"), nullptr, 10));
        } else if (arg == "--seed") {
            cli.seed = std::strtoull(need_val("--seed"), nullptr, 10);
        } else if (arg == "--out-json") {
            cli.out_json = need_val("--out-json");
        } else if (arg == "--out-csv") {
            cli.out_csv = need_val("--out-csv");
        } else if (arg == "--smoke") {
            cli.smoke = true;
        } else if (arg == "--help" || arg == "-h") {
            std::printf(
                "Usage: core_net_bench [--suite all|1a|1b|1c|1d] [--runs N] "
                "[--warmup W] [--seed S] [--out-json PATH] [--out-csv PATH] [--smoke]\n");
            return false;
        } else {
            std::fprintf(stderr, "Unknown argument: %s\n", arg.c_str());
            std::exit(1);
        }
    }
    if (cli.runs == 0u) {
        std::fprintf(stderr, "--runs must be >= 1\n");
        std::exit(1);
    }
    return true;
}

} // namespace

int main(int argc, char** argv) {
    std::setvbuf(stdout, nullptr, _IONBF, 0);
    BenchCli cli;
    if (!parse_args(argc, argv, cli)) {
        return 0;
    }
    const MachineInfo machine = detect_machine_info();
    std::printf("Core-Bench-1 | ABI=0x%08x | %s | %s | CPU=%s (%uP+%uE=%u phys) | %s | runs=%u+%u\n",
                slc_abi_version(), machine.os.c_str(), machine.arch.c_str(),
                machine.cpu_model.c_str(), machine.p_cores, machine.e_cores,
                machine.physical_cores, machine.build_type.c_str(), cli.warmup, cli.runs);

    std::vector<GridPointResult> results;
    if (cli.suite == "all" || cli.suite == "1a") {
        run_bench_1a(cli, results);
    }
    if (cli.suite == "all" || cli.suite == "1b") {
        run_bench_1b(cli, results);
    }
    if (cli.suite == "all" || cli.suite == "1c") {
        run_bench_1c(cli, results);
    }
    if (cli.suite == "all" || cli.suite == "1d") {
        run_bench_1d(cli, results);
    }

    if (!cli.out_json.empty()) {
        write_json_report(cli.out_json, machine, cli, results);
        std::printf("\nWrote JSON: %s\n", cli.out_json.c_str());
    }
    if (!cli.out_csv.empty()) {
        write_csv_report(cli.out_csv, results);
        std::printf("Wrote CSV:  %s\n", cli.out_csv.c_str());
    }
    return 0;
}
