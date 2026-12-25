#include <sluice/sluice_c.h>

#include <algorithm>
#include <atomic>
#include <cctype>
#include <cerrno>
#include <chrono>
#include <climits>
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
#include <set>
#include <sstream>
#include <string>
#include <thread>
#include <utility>
#include <vector>

#if defined(__APPLE__)
extern "C" int sysctlbyname(const char* name, void* oldp, size_t* oldlenp,
                            void* newp, size_t newlen);
#elif defined(__linux__)
#  include <sched.h>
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

#define SLC_REQ_OK(expr)                                                     \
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
    uint32_t numa_nodes = 0u;
    std::string numa_nodes_status = "ok";
    std::string power_governor = "unavailable";
    std::string compiler;
    std::string build_type;
    std::string thread_binding_policy;
    std::vector<int32_t> affinity_target_cpus;
    bool affinity_binding_ok = false;
    std::string affinity_binding_status = "not_measured";
    std::vector<std::string> affinity_binding_scope;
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

struct AffinityTracker {
    std::atomic<uint64_t> attempts{0ULL};
    std::atomic<uint64_t> failures{0ULL};

    void record(bool ok) noexcept {
        attempts.fetch_add(1ULL, std::memory_order_relaxed);
        if (!ok) {
            failures.fetch_add(1ULL, std::memory_order_relaxed);
        }
    }
};

bool pin_current_thread_to_physical_slot(const MachineInfo& machine, uint32_t slot) noexcept {
#if defined(__linux__)
    if (machine.affinity_target_cpus.empty()) {
        return false;
    }
    const int32_t cpu = machine.affinity_target_cpus[slot % machine.affinity_target_cpus.size()];
    if (cpu < 0 || static_cast<size_t>(cpu) >= CPU_SETSIZE) {
        return false;
    }
    cpu_set_t set;
    CPU_ZERO(&set);
    CPU_SET(static_cast<size_t>(cpu), &set);
    return ::sched_setaffinity(0, sizeof(set), &set) == 0;
#elif defined(_WIN32)
    if (machine.affinity_target_cpus.empty()) {
        return false;
    }
    const int32_t cpu = machine.affinity_target_cpus[slot % machine.affinity_target_cpus.size()];
    if (cpu < 0) {
        return false;
    }
    // Always bind via explicit (Group, Mask) so low-numbered targets never blindly inherit current thread group.
    constexpr uint32_t kMaskBits = static_cast<uint32_t>(sizeof(KAFFINITY) * 8u);
    const uint32_t ucpu = static_cast<uint32_t>(cpu);
    GROUP_AFFINITY ga{};
    ga.Group = static_cast<WORD>(ucpu / kMaskBits);
    ga.Mask = static_cast<KAFFINITY>(KAFFINITY{1} << (ucpu % kMaskBits));
    return ::SetThreadGroupAffinity(::GetCurrentThread(), &ga, nullptr) != 0;
#else
    (void)machine;
    (void)slot;
    return false;
#endif
}

void pin_and_record_thread(const MachineInfo& machine, AffinityTracker* tracker, uint32_t slot) noexcept {
#if defined(__linux__) || defined(_WIN32)
    // When no verifiable target CPU set exists (e.g., multi-group Windows or failed affinity query),
    // do not count a binding attempt so scope stays empty and status reports "not_measured" (R7-M12).
    if (machine.affinity_target_cpus.empty()) {
        return;
    }
#endif
    const bool ok = pin_current_thread_to_physical_slot(machine, slot);
    if (tracker != nullptr) {
        tracker->record(ok);
    }
}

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
    info.numa_nodes = 1u;
    info.numa_nodes_status = "uma_single_node";
    info.power_governor = "macOS managed (DVFS/QoS)";
    info.thread_binding_policy =
        "macOS default QoS (Apple Silicon UMA: hard CPU pinning unsupported)";
    info.affinity_binding_ok = false;
    info.clock_note = "steady_clock (Apple Silicon CNTVCT_EL0 24MHz = 41.67ns tick)";
#elif defined(__linux__)
    info.os = "Linux";
    info.logical_cores = std::thread::hardware_concurrency();
    {
        cpu_set_t allowed_mask;
        CPU_ZERO(&allowed_mask);
        const bool has_allowed = (::sched_getaffinity(0, sizeof(allowed_mask), &allowed_mask) == 0);
        std::set<std::pair<int32_t, int32_t>> seen_phys;
        for (uint32_t cpu = 0u; cpu < 1024u; ++cpu) {
            if (has_allowed && (static_cast<size_t>(cpu) >= CPU_SETSIZE || !CPU_ISSET(cpu, &allowed_mask))) {
                continue;
            }
            std::ifstream f_pkg("/sys/devices/system/cpu/cpu" + std::to_string(cpu) + "/topology/physical_package_id");
            std::ifstream f_core("/sys/devices/system/cpu/cpu" + std::to_string(cpu) + "/topology/core_id");
            int32_t pkg = -1, core = -1;
            if ((f_pkg >> pkg) && (f_core >> core)) {
                if (seen_phys.insert({pkg, core}).second) {
                    info.affinity_target_cpus.push_back(static_cast<int32_t>(cpu));
                }
            }
        }
        info.physical_cores = static_cast<uint32_t>(seen_phys.size());
    }
    {
        std::ifstream f_numa("/sys/devices/system/node/online");
        std::string line;
        if (std::getline(f_numa, line) && !line.empty()) {
            uint32_t cnt = 0u;
            std::istringstream iss(line);
            std::string tok;
            while (std::getline(iss, tok, ',')) {
                auto dash = tok.find('-');
                if (dash == std::string::npos) {
                    cnt += 1u;
                } else {
                    int lo = std::atoi(tok.substr(0, dash).c_str());
                    int hi = std::atoi(tok.substr(dash + 1).c_str());
                    if (hi >= lo) {
                        cnt += static_cast<uint32_t>(hi - lo + 1);
                    }
                }
            }
            info.numa_nodes = cnt;
            info.numa_nodes_status = (cnt > 0u) ? "ok" : "unavailable";
        } else {
            info.numa_nodes = 0u;
            info.numa_nodes_status = "unavailable";
        }
    }
    {
        std::ifstream f_gov("/sys/devices/system/cpu/cpu0/cpufreq/scaling_governor");
        std::string gov;
        if (std::getline(f_gov, gov) && !gov.empty()) {
            info.power_governor = gov;
        }
    }
    {
        std::ifstream f_cpu("/proc/cpuinfo");
        std::string line;
        while (std::getline(f_cpu, line)) {
            if (line.rfind("model name", 0) == 0) {
                auto pos = line.find(':');
                if (pos != std::string::npos) {
                    info.cpu_model = line.substr(pos + 1);
                    while (!info.cpu_model.empty() && info.cpu_model.front() == ' ') {
                        info.cpu_model.erase(info.cpu_model.begin());
                    }
                    break;
                }
            }
        }
    }
    if (!info.affinity_target_cpus.empty()) {
        info.thread_binding_policy = "Linux sched_setaffinity (allowed physical cores intersection, per-thread verified)";
        info.affinity_binding_ok = false; // Finalized from actual per-thread binding results (R7-M12)
    } else {
        info.thread_binding_policy = "OS default scheduler (topology unavailable)";
        info.affinity_binding_ok = false;
    }
    info.clock_note = "steady_clock (CLOCK_MONOTONIC)";
#elif defined(_WIN32)
    info.os = "Windows";
    info.logical_cores = std::thread::hardware_concurrency();
    {
        // Intersect physical cores with verifiable single-group process affinity mask (R7-M12).
        // Never mutate main-thread affinity via SetThreadGroupAffinity, never guess group 0,
        // and never admit whole groups when per-group process masks cannot be queried non-destructively.
        USHORT proc_group_count = 0u;
        (void)::GetProcessGroupAffinity(::GetCurrentProcess(), &proc_group_count, nullptr);
        std::vector<USHORT> proc_groups(proc_group_count);
        const bool has_proc_groups =
            (proc_group_count > 0u &&
             ::GetProcessGroupAffinity(::GetCurrentProcess(), &proc_group_count, proc_groups.data()) != 0);

        DWORD_PTR proc_mask = 0u;
        DWORD_PTR sys_mask = 0u;
        const bool has_proc_mask =
            (::GetProcessAffinityMask(::GetCurrentProcess(), &proc_mask, &sys_mask) != 0);

        const bool can_verify_win_mask =
            (has_proc_groups && proc_group_count == 1u && !proc_groups.empty() &&
             has_proc_mask && proc_mask != 0u);
        const WORD allowed_group = can_verify_win_mask ? static_cast<WORD>(proc_groups[0]) : static_cast<WORD>(0u);
        const KAFFINITY allowed_mask = can_verify_win_mask ? static_cast<KAFFINITY>(proc_mask) : KAFFINITY{0};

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
                constexpr int kMaskBits = static_cast<int>(sizeof(KAFFINITY) * 8u);
                DWORD off = 0u;
                while (off < len) {
                    auto* rec = reinterpret_cast<PSYSTEM_LOGICAL_PROCESSOR_INFORMATION_EX>(buf.data() + off);
                    if (rec->Size == 0u || rec->Size > len - off) {
                        break;
                    }
                    if (rec->Relationship == RelationProcessorCore) {
                        info.physical_cores += 1u;
                        eff_classes.push_back(rec->Processor.EfficiencyClass);
                        bool picked = false;
                        for (WORD gi = 0u; gi < rec->Processor.GroupCount; ++gi) {
                            const GROUP_AFFINITY& ga = rec->Processor.GroupMask[gi];
                            KAFFINITY bits = ga.Mask;
                            while (bits != 0u) {
                                bits &= (bits - KAFFINITY{1});
                                logical_sum += 1u;
                            }
                            if (can_verify_win_mask && !picked && ga.Group == allowed_group) {
                                const KAFFINITY eff_mask = ga.Mask & allowed_mask;
                                for (int b = 0; b < kMaskBits; ++b) {
                                    const KAFFINITY bit = (KAFFINITY{1} << b);
                                    if ((eff_mask & bit) != 0u) {
                                        const uint32_t encoded_cpu =
                                            static_cast<uint32_t>(ga.Group) * static_cast<uint32_t>(kMaskBits) +
                                            static_cast<uint32_t>(b);
                                        if (encoded_cpu <= static_cast<uint32_t>(std::numeric_limits<int32_t>::max())) {
                                            info.affinity_target_cpus.push_back(static_cast<int32_t>(encoded_cpu));
                                        }
                                        picked = true;
                                        break;
                                    }
                                }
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
                    } else {
                        info.p_cores = info.physical_cores;
                        info.e_cores = 0u;
                    }
                }
            }
        }
    }
    {
        DWORD len = 0u;
        (void)::GetLogicalProcessorInformationEx(RelationNumaNode, nullptr, &len);
        std::set<DWORD> numa_ids;
        if (len > 0u) {
            std::vector<unsigned char> buf(len);
            if (::GetLogicalProcessorInformationEx(
                    RelationNumaNode,
                    reinterpret_cast<PSYSTEM_LOGICAL_PROCESSOR_INFORMATION_EX>(buf.data()),
                    &len) != 0) {
                DWORD off = 0u;
                while (off < len) {
                    auto* rec = reinterpret_cast<PSYSTEM_LOGICAL_PROCESSOR_INFORMATION_EX>(buf.data() + off);
                    if (rec->Size == 0u || rec->Size > len - off) {
                        break;
                    }
                    if (rec->Relationship == RelationNumaNode) {
                        numa_ids.insert(rec->NumaNode.NodeNumber);
                    }
                    off += rec->Size;
                }
            }
        }
        info.numa_nodes = static_cast<uint32_t>(numa_ids.size());
        info.numa_nodes_status = (info.numa_nodes > 0u) ? "ok" : "unavailable";
    }
    info.power_governor = "Windows power plan (unavailable via non-admin API)";
    info.thread_binding_policy = info.affinity_target_cpus.empty()
        ? "OS default scheduler"
        : "Windows SetThreadAffinityMask/SetThreadGroupAffinity (per-thread verified)";
    info.affinity_binding_ok = false; // Finalized from actual per-thread binding results (R7-M12)
    info.clock_note = "steady_clock (QPC)";
#else
    info.os = "Other";
    info.logical_cores = std::thread::hardware_concurrency();
    info.numa_nodes = 0u;
    info.numa_nodes_status = "unavailable";
    info.thread_binding_policy = "OS default scheduler";
    info.clock_note = "steady_clock";
#endif

#if defined(__unix__) || defined(__APPLE__)
    struct utsname uts {};
    if (::uname(&uts) == 0) {
        info.arch = uts.machine;
    }
#elif defined(_M_X64) || defined(__x86_64__)
    info.arch = "x64";
#elif defined(_M_ARM64) || defined(__aarch64__)
    info.arch = "arm64";
#elif defined(_M_IX86) || defined(__i386__)
    info.arch = "x86";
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

#if defined(__clang__)
    info.compiler = std::string("Clang ") + __clang_version__;
#elif defined(__GNUC__)
    info.compiler = "GCC";
#elif defined(_MSC_VER)
    info.compiler = "MSVC " + std::to_string(_MSC_VER);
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
    bool has_steady_window = false;
    double warmup_ms = 0.0;
    uint64_t warmup_ops = 0ULL;
    double steady_duration_ms = 0.0;
    uint64_t steady_ops = 0ULL;
    bool all_runs_met_steady_window = true;
    double min_steady_duration_ms = 0.0;
    uint64_t min_steady_ops = 0ULL;
    bool has_interpose_meta = false;
    std::string alloc_interpose_status;
    bool delta_malloc_measured = false;
};

struct SteadyWindowTracker {
    bool initialized = false;
    bool all_met = true;
    double last_warm_ms = 0.0;
    uint64_t last_warm_ops = 0ULL;
    double last_steady_ms = 0.0;
    uint64_t last_steady_ops = 0ULL;
    double min_steady_ms = 0.0;
    uint64_t min_steady_ops = 0ULL;

    void record(const BenchCli& cli, double w_ms, uint64_t w_ops,
                double s_ms, uint64_t s_ops) noexcept {
        const bool met = cli.smoke
            ? (s_ms >= 50.0 || s_ops >= 10000ULL)
            : (s_ms >= 2000.0 || s_ops >= 1000000ULL);
        if (!met) {
            all_met = false;
        }
        if (!initialized) {
            initialized = true;
            min_steady_ms = s_ms;
            min_steady_ops = s_ops;
        } else {
            if (s_ms < min_steady_ms) min_steady_ms = s_ms;
            if (s_ops < min_steady_ops) min_steady_ops = s_ops;
        }
        last_warm_ms = w_ms;
        last_warm_ops = w_ops;
        last_steady_ms = s_ms;
        last_steady_ops = s_ops;
    }

    void apply(GridPointResult& gpr) const noexcept {
        gpr.has_steady_window = true;
        gpr.warmup_ms = last_warm_ms;
        gpr.warmup_ops = last_warm_ops;
        gpr.steady_duration_ms = last_steady_ms;
        gpr.steady_ops = last_steady_ops;
        gpr.all_runs_met_steady_window = all_met;
        gpr.min_steady_duration_ms = min_steady_ms;
        gpr.min_steady_ops = min_steady_ops;
    }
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

    const bool acceptance_eligible = (!cli.smoke && cli.runs >= 7u);
    struct HighNoiseEntry {
        std::string suite;
        std::string case_id;
        std::string metric;
        double rel_iqr_pct;
    };
    std::vector<HighNoiseEntry> high_noise_list;
    for (const auto& r : results) {
        for (const auto& ms : r.metrics) {
            if (ms.high_noise) {
                high_noise_list.push_back({r.suite, r.case_id, ms.name, ms.rel_iqr_pct});
            }
        }
    }

    ofs << "{\n";
    ofs << "  \"benchmark\": \"Core-Bench-1\",\n";
    ofs << "  \"sluice_abi_version\": \"" << abi_buf << "\",\n";
    ofs << "  \"protocol\": {\n";
    ofs << "    \"warmup_runs\": " << cli.warmup << ",\n";
    ofs << "    \"measured_runs\": " << cli.runs << ",\n";
    ofs << "    \"seed\": " << cli.seed << ",\n";
    ofs << "    \"smoke\": " << (cli.smoke ? "true" : "false") << ",\n";
    ofs << "    \"acceptance_eligible\": " << (acceptance_eligible ? "true" : "false") << "\n";
    ofs << "  },\n";
    ofs << "  \"noise_gate_status\": \"" << (high_noise_list.empty() ? "PASS" : "HIGH_NOISE_RETEST_REQUIRED") << "\",\n";
    ofs << "  \"high_noise_decision_metrics\": [\n";
    for (size_t h = 0; h < high_noise_list.size(); ++h) {
        const auto& hn = high_noise_list[h];
        ofs << "    {\"suite\": \"" << json_escape(hn.suite)
            << "\", \"case_id\": \"" << json_escape(hn.case_id)
            << "\", \"metric\": \"" << json_escape(hn.metric)
            << "\", \"rel_iqr_pct\": " << fmt_double(hn.rel_iqr_pct)
            << ", \"status\": \"HIGH_NOISE_RETEST_REQUIRED\"}"
            << (h + 1u < high_noise_list.size() ? "," : "") << "\n";
    }
    ofs << "  ],\n";
    ofs << "  \"machine\": {\n";
    ofs << "    \"os\": \"" << json_escape(machine.os) << "\",\n";
    ofs << "    \"arch\": \"" << json_escape(machine.arch) << "\",\n";
    ofs << "    \"cpu_model\": \"" << json_escape(machine.cpu_model) << "\",\n";
    ofs << "    \"physical_cores\": " << machine.physical_cores << ",\n";
    ofs << "    \"logical_cores\": " << machine.logical_cores << ",\n";
    ofs << "    \"p_cores\": " << machine.p_cores << ",\n";
    ofs << "    \"e_cores\": " << machine.e_cores << ",\n";
    ofs << "    \"numa_nodes\": " << machine.numa_nodes << ",\n";
    ofs << "    \"numa_nodes_status\": \"" << json_escape(machine.numa_nodes_status) << "\",\n";
    ofs << "    \"power_governor\": \"" << json_escape(machine.power_governor) << "\",\n";
    ofs << "    \"compiler\": \"" << json_escape(machine.compiler) << "\",\n";
    ofs << "    \"build_type\": \"" << json_escape(machine.build_type) << "\",\n";
    ofs << "    \"thread_binding_policy\": \"" << json_escape(machine.thread_binding_policy) << "\",\n";
    ofs << "    \"affinity_binding_ok\": " << (machine.affinity_binding_ok ? "true" : "false") << ",\n";
    ofs << "    \"affinity_binding_status\": \"" << json_escape(machine.affinity_binding_status) << "\",\n";
    ofs << "    \"affinity_binding_scope\": [";
    for (size_t s = 0; s < machine.affinity_binding_scope.size(); ++s) {
        ofs << (s == 0 ? "" : ", ") << "\"" << json_escape(machine.affinity_binding_scope[s]) << "\"";
    }
    ofs << "],\n";
    ofs << "    \"affinity_target_cpus\": [";
    for (size_t c = 0; c < machine.affinity_target_cpus.size(); ++c) {
        ofs << (c == 0 ? "" : ", ") << machine.affinity_target_cpus[c];
    }
    ofs << "],\n";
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
        if (r.has_steady_window) {
            ofs << "      \"warmup_ms\": " << fmt_double(r.warmup_ms) << ",\n";
            ofs << "      \"warmup_ops\": " << r.warmup_ops << ",\n";
            ofs << "      \"steady_duration_ms\": " << fmt_double(r.steady_duration_ms) << ",\n";
            ofs << "      \"steady_ops\": " << r.steady_ops << ",\n";
            ofs << "      \"all_runs_met_steady_window\": " << (r.all_runs_met_steady_window ? "true" : "false") << ",\n";
            ofs << "      \"min_steady_duration_ms\": " << fmt_double(r.min_steady_duration_ms) << ",\n";
            ofs << "      \"min_steady_ops\": " << r.min_steady_ops << ",\n";
        }
        if (r.has_interpose_meta) {
            ofs << "      \"alloc_interpose_status\": \"" << json_escape(r.alloc_interpose_status) << "\",\n";
            ofs << "      \"delta_malloc_measured\": " << (r.delta_malloc_measured ? "true" : "false") << ",\n";
        }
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

/* Calibrated warmup / steady-state controller:
 * Formal mode (!smoke): warmup until >= 1000ms OR >= 100k ops; steady until >= 2000ms OR >= 1M ops.
 * Smoke mode (smoke): warmup 15ms; steady 60ms. */
inline void wait_calibrated_window(const BenchCli& cli,
                                   bool is_warmup,
                                   const std::atomic<uint64_t>& live_ops,
                                   uint64_t base_ops,
                                   double* out_ms,
                                   uint64_t* out_ops) noexcept {
    const uint64_t t0 = now_ns();
    if (cli.smoke) {
        std::this_thread::sleep_for(std::chrono::milliseconds(is_warmup ? 15u : 60u));
    } else {
        const uint64_t min_ms = is_warmup ? 1000ULL : 2000ULL;
        const uint64_t min_ops = is_warmup ? 100000ULL : 1000000ULL;
        for (;;) {
            const uint64_t elapsed_ms = (now_ns() - t0) / 1000000ULL;
            const uint64_t cur = live_ops.load(std::memory_order_relaxed);
            const uint64_t done_ops = (cur >= base_ops) ? (cur - base_ops) : 0ULL;
            if (elapsed_ms >= min_ms || done_ops >= min_ops) {
                break;
            }
            std::this_thread::sleep_for(std::chrono::milliseconds(5));
        }
    }
    const uint64_t t1 = now_ns();
    const uint64_t cur = live_ops.load(std::memory_order_relaxed);
    if (out_ms != nullptr) {
        *out_ms = static_cast<double>(t1 - t0) / 1e6;
    }
    if (out_ops != nullptr) {
        *out_ops = (cur >= base_ops) ? (cur - base_ops) : 0ULL;
    }
}

/* ============================================================================
 * Bench-1A: ByteGate Multi-Core Small-Lease Lock Contention (G0 Baseline Only)
 * ============================================================================ */
void run_bench_1a(const BenchCli& cli,
                  const MachineInfo& machine,
                  AffinityTracker* affinity_tracker,
                  std::vector<GridPointResult>& out) {
    std::printf("\n=== Bench-1A: ByteGate Multi-Core Small-Lease Contention (G0) ===\n");
    const uint32_t thread_grid[] = {1u, 2u, 4u, 8u};
    const int64_t byte_grid[] = {256, 4096};

    double baseline_t1_tput[2] = {0.0, 0.0};

    /* A1: G0 Same-thread acquire + release */
    for (size_t b_idx = 0u; b_idx < 2u; ++b_idx) {
        const int64_t lease_bytes = byte_grid[b_idx];
        for (uint32_t T : thread_grid) {
            std::vector<double> tput_mops;
            std::vector<double> p50_ns, p95_ns, p99_ns, p999_ns;
            SteadyWindowTracker win;
            const uint32_t total_runs = cli.warmup + cli.runs;

            for (uint32_t r = 0u; r < total_runs; ++r) {
                slc_engine_t eng = create_test_engine(1u);
                slc_gate_t gate = create_test_gate(eng, 32LL * 1024 * 1024, 8LL * 1024 * 1024,
                                                   SLC_DEADLINE_MODE_LAZY);

                std::atomic<bool> stop_flag{false};
                std::atomic<bool> measure_flag{false};
                std::atomic<uint64_t> warm_live_ops{0ULL};
                std::atomic<uint64_t> steady_live_ops{0ULL};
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
                        pin_and_record_thread(machine, affinity_tracker, t);
                        barrier.arrive_and_wait();
                        uint64_t ops = 0ULL;
                        uint64_t iter = 0ULL;
                        while (!stop_flag.load(std::memory_order_relaxed)) {
                            const bool meas = measure_flag.load(std::memory_order_relaxed);
                            const bool rec = meas && ((iter & 15ULL) == 0ULL);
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
                            if (meas) {
                                ++ops;
                                if ((ops & 1023ULL) == 0ULL) {
                                    steady_live_ops.fetch_add(1024ULL, std::memory_order_relaxed);
                                }
                            } else {
                                if (((iter + 1ULL) & 1023ULL) == 0ULL) {
                                    warm_live_ops.fetch_add(1024ULL, std::memory_order_relaxed);
                                }
                            }
                            ++iter;
                        }
                        thread_ops[t] = ops;
                    });
                }

                barrier.arrive_and_wait();
                double w_ms = 0.0, s_ms = 0.0;
                uint64_t w_ops = 0ULL, s_ops_approx = 0ULL;
                wait_calibrated_window(cli, true, warm_live_ops, 0ULL, &w_ms, &w_ops);
                const uint64_t m_start = now_ns();
                measure_flag.store(true, std::memory_order_release);
                wait_calibrated_window(cli, false, steady_live_ops, 0ULL, &s_ms, &s_ops_approx);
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
                    win.record(cli, w_ms, w_ops, sec * 1000.0, total_ops);
                }
            }

            GridPointResult gpr;
            gpr.suite = "Bench-1A";
            gpr.case_id = "A1_g0_same_T" + std::to_string(T) + "_" + std::to_string(lease_bytes) + "B";
            gpr.description = "G0 current single-lock ByteGate same-thread acquire+release";
            win.apply(gpr);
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
        SteadyWindowTracker win;
        const uint32_t total_runs = cli.warmup + cli.runs;

        for (uint32_t r = 0u; r < total_runs; ++r) {
            slc_engine_t eng = create_test_engine(1u);
            slc_gate_t gate = create_test_gate(eng, 32LL * 1024 * 1024, 8LL * 1024 * 1024,
                                               SLC_DEADLINE_MODE_LAZY);
            std::vector<SpscTokenRing> rings(T);
            std::atomic<bool> stop_flag{false};
            std::atomic<bool> measure_flag{false};
            std::atomic<uint64_t> warm_live_ops{0ULL};
            std::atomic<uint64_t> steady_live_ops{0ULL};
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
                    pin_and_record_thread(machine, affinity_tracker, t);
                    SpscTokenRing& out_ring = rings[(t + 1u) % T];
                    SpscTokenRing& in_ring = rings[t];
                    barrier.arrive_and_wait();
                    uint64_t rels = 0ULL;
                    uint64_t total_rels = 0ULL;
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
                            ++total_rels;
                            if (measure_flag.load(std::memory_order_relaxed)) {
                                ++rels;
                                if ((rels & 1023ULL) == 0ULL) {
                                    steady_live_ops.fetch_add(1024ULL, std::memory_order_relaxed);
                                }
                            } else {
                                if ((total_rels & 1023ULL) == 0ULL) {
                                    warm_live_ops.fetch_add(1024ULL, std::memory_order_relaxed);
                                }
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
            double w_ms = 0.0, s_ms = 0.0;
            uint64_t w_ops = 0ULL, s_ops_approx = 0ULL;
            wait_calibrated_window(cli, true, warm_live_ops, 0ULL, &w_ms, &w_ops);
            const uint64_t m_start = now_ns();
            measure_flag.store(true, std::memory_order_release);
            wait_calibrated_window(cli, false, steady_live_ops, 0ULL, &s_ms, &s_ops_approx);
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
                win.record(cli, w_ms, w_ops, sec * 1000.0, total_ops);
            }
        }

        GridPointResult gpr;
        gpr.suite = "Bench-1A";
        gpr.case_id = "A2_g0_cross_T" + std::to_string(T) + "_256B";
        gpr.description = "G0 current single-lock ByteGate cross-thread ring release";
        win.apply(gpr);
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
        SteadyWindowTracker a3_win;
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

            std::vector<uint64_t> fast_warm_ops(kFastThreads, 0ULL);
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
                    pin_and_record_thread(machine, affinity_tracker, t);
                    barrier.arrive_and_wait();
                    uint64_t w_ops = 0ULL;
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
                        } else {
                            ++w_ops;
                        }
                        ++iter;
                    }
                    fast_warm_ops[t] = w_ops;
                    fast_ops[t] = ops;
                });
            }
            for (uint32_t t = 0u; t < kSlowThreads; ++t) {
                threads.emplace_back([&, t]() {
                    pin_and_record_thread(machine, affinity_tracker, kFastThreads + t);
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
                pin_and_record_thread(machine, affinity_tracker, kFastThreads + kSlowThreads);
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
            const uint64_t w_start = now_ns();
            std::this_thread::sleep_for(std::chrono::milliseconds(cli.smoke ? 15u : 1000u));
            const uint64_t m_start = now_ns();
            measure_flag.store(true, std::memory_order_release);
            std::this_thread::sleep_for(std::chrono::milliseconds(cli.smoke ? 60u : 2000u));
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
                uint64_t fwops = 0ULL;
                uint64_t fops = 0ULL;
                std::vector<uint64_t> pooled_fast, pooled_slow;
                for (uint32_t i = 0u; i < kFastThreads; ++i) {
                    fwops += fast_warm_ops[i];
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
                a3_win.record(cli, static_cast<double>(m_start - w_start) / 1e6, fwops, sec * 1000.0, fops);
            }
        }

        GridPointResult gpr;
        gpr.suite = "Bench-1A";
        gpr.case_id = "A3_g0_mixed_elephant_mouse";
        gpr.description = "G0 mixed Elephant (2MiB SLOW) + Mouse (1KiB FAST) isolation at T=8";
        a3_win.apply(gpr);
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
    std::atomic<uint64_t> wake_try_lock_miss{0ULL};
};

void cq_bench_wake_fn(void* raw) noexcept {
    auto* ctx = static_cast<CqWakeCtx*>(raw);
    ctx->wake_calls.fetch_add(1ULL, std::memory_order_relaxed);
    /* Contract (sluice_c.h): wake_fn MUST NOT block on any lock held by the consumer (R7-M03). */
    ctx->notified.store(true, std::memory_order_release);
    std::unique_lock<std::mutex> lk(ctx->mu, std::try_to_lock);
    if (!lk.owns_lock()) {
        ctx->wake_try_lock_miss.fetch_add(1ULL, std::memory_order_relaxed);
        return;
    }
    ctx->cv.notify_one();
}

void run_bench_1b_case(const BenchCli& cli,
                       const MachineInfo& machine,
                       AffinityTracker* affinity_tracker,
                       uint32_t P,
                       size_t max_events,
                       bool use_wake_fn,
                       bool bursty_mode,
                       std::vector<GridPointResult>& out) {
    constexpr size_t kNodesPerProd = 2048u;
    const uint32_t total_runs = cli.warmup + cli.runs;

    std::vector<double> tput_mev, avg_batch, coalesce_ratio, wake_per_ev, p50_us, p95_us, p99_us, trans_rate, try_lock_misses;
    SteadyWindowTracker win;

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
                pin_and_record_thread(machine, affinity_tracker, p + 1u);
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
            pin_and_record_thread(machine, affinity_tracker, 0u);
            std::vector<slc_cq_event_t> evs(max_events);
            barrier.arrive_and_wait();
            bool steady_latched = false;
            uint64_t last_seen_miss = 0ULL;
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
                        const uint64_t miss_now = wake_ctx.wake_try_lock_miss.load(std::memory_order_acquire);
                        if (wake_ctx.notified.load(std::memory_order_acquire) || miss_now != last_seen_miss) {
                            wake_ctx.notified.store(false, std::memory_order_release);
                            last_seen_miss = miss_now;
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
                        const uint64_t miss_after = wake_ctx.wake_try_lock_miss.load(std::memory_order_acquire);
                        /* Distinguish non-blocking try_lock contention from genuine lost wakeups (R7-M03). */
                        if (miss_after != last_seen_miss) {
                            last_seen_miss = miss_after;
                        } else if (!woke && drained_total < total_posted.load(std::memory_order_acquire)) {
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
        double w_ms = 0.0, s_ms = 0.0;
        uint64_t w_ops = 0ULL, s_ops_approx = 0ULL;
        wait_calibrated_window(cli, true, total_posted, 0ULL, &w_ms, &w_ops);
        const uint64_t base_s = total_posted.load(std::memory_order_relaxed);
        const uint64_t m_start = now_ns();
        measure_flag.store(true, std::memory_order_release);
        wait_calibrated_window(cli, false, total_posted, base_s, &s_ms, &s_ops_approx);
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
            try_lock_misses.push_back(static_cast<double>(wake_ctx.wake_try_lock_miss.load(std::memory_order_relaxed)));
            win.record(cli, w_ms, w_ops, sec * 1000.0, posted_s);
        }
    }

    const std::string mode_tag = !use_wake_fn ? "W0_poll" : (bursty_mode ? "W1_bursty" : "W1_sat");
    GridPointResult gpr;
    gpr.suite = "Bench-1B";
    gpr.case_id = "B_" + mode_tag + "_P" + std::to_string(P) + "_M" + std::to_string(max_events);
    gpr.description = "CompletionQueue MPSC post/drain throughput, batching & coalesced wakeup";
    win.apply(gpr);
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
    gpr.metrics.push_back(summarize_metric("wake_try_lock_miss", "misses", try_lock_misses));
    gpr.metrics.push_back(summarize_metric("transient_empty_pct", "%", trans_rate));
    gpr.metrics.push_back(summarize_metric("e2e_p50_us", "us", p50_us));
    gpr.metrics.push_back(summarize_metric("e2e_p95_us", "us", p95_us));
    gpr.metrics.push_back(summarize_metric("e2e_p99_us", "us", p99_us));
    std::printf("  [%-24s] med=%.3f Mev/s (IQR=%.2f%%) batch=%.1f coal=%.1fx P50=%.1fus P99=%.1fus\n",
                gpr.case_id.c_str(), gpr.metrics[0].median, gpr.metrics[0].rel_iqr_pct,
                gpr.metrics[1].median, gpr.metrics[2].median, gpr.metrics[6].median, gpr.metrics[8].median);
    out.push_back(std::move(gpr));
}

void run_bench_1b(const BenchCli& cli,
                  const MachineInfo& machine,
                  AffinityTracker* affinity_tracker,
                  std::vector<GridPointResult>& out) {
    std::printf("\n=== Bench-1B: CompletionQueue Coalesced Wakeup ===\n");
    for (uint32_t P : {1u, 2u, 4u, 8u}) {
        run_bench_1b_case(cli, machine, affinity_tracker, P, 64u, false, false, out);
    }
    for (uint32_t P : {1u, 2u, 4u, 8u}) {
        run_bench_1b_case(cli, machine, affinity_tracker, P, 64u, true, false, out);
    }
    for (uint32_t P : {4u, 8u}) {
        run_bench_1b_case(cli, machine, affinity_tracker, P, 16u, true, false, out);
        run_bench_1b_case(cli, machine, affinity_tracker, P, 256u, true, false, out);
    }
    for (uint32_t P : {1u, 2u, 4u, 8u}) {
        run_bench_1b_case(cli, machine, affinity_tracker, P, 64u, true, true, out);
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
        SteadyWindowTracker win;
        for (uint32_t r = 0u; r < total_runs; ++r) {
            slc_engine_t eng = create_test_engine(1u);
            slc_gate_t gate = create_test_gate(eng, 1024LL * 1024, 512LL * 1024,
                                               SLC_DEADLINE_MODE_ACTIVE);
            /* Calibrated warmup: >= 1000ms OR >= 100k ops (smoke: 15ms) */
            const uint64_t w_start = now_ns();
            const uint64_t w_min_ns = cli.smoke ? 15000000ULL : 1000000000ULL;
            const uint64_t w_min_ops = cli.smoke ? UINT64_MAX : 100000ULL;
            uint64_t w_ops = 0ULL;
            for (;;) {
                slc_lease_token_t tok = 0u;
                SLC_REQ_OK(slc_gate_acquire_sync(gate, nullptr, 0u, SLC_LANE_FAST, 256, &tok));
                SLC_REQ_OK(slc_gate_release(gate, tok));
                ++w_ops;
                if ((w_ops & 1023ULL) == 0ULL &&
                    (w_ops >= w_min_ops || (now_ns() - w_start) >= w_min_ns)) {
                    break;
                }
            }
            const uint64_t w_end = now_ns();

            /* Calibrated steady window: >= 2000ms OR >= 1M ops (smoke: 60ms) */
            std::vector<uint64_t> probes;
            probes.reserve(250000u);
            const uint64_t s_start = now_ns();
            const uint64_t s_min_ns = cli.smoke ? 60000000ULL : 2000000000ULL;
            const uint64_t s_min_ops = cli.smoke ? UINT64_MAX : 1000000ULL;
            uint64_t s_ops = 0ULL;
            for (;;) {
                const bool rec = ((s_ops & 3ULL) == 0ULL);
                const uint64_t t0 = rec ? now_ns() : 0ULL;
                slc_lease_token_t tok = 0u;
                SLC_REQ_OK(slc_gate_acquire_sync(gate, nullptr, 0u, SLC_LANE_FAST, 256, &tok));
                SLC_REQ_OK(slc_gate_release(gate, tok));
                if (rec) {
                    probes.push_back(now_ns() - t0);
                }
                ++s_ops;
                if ((s_ops & 1023ULL) == 0ULL &&
                    (s_ops >= s_min_ops || (now_ns() - s_start) >= s_min_ns)) {
                    break;
                }
            }
            const uint64_t s_end = now_ns();
            SLC_REQ_OK(slc_gate_destroy(gate));
            SLC_REQ_OK(slc_engine_destroy(eng, 5000u));
            if (r >= cli.warmup) {
                std::sort(probes.begin(), probes.end());
                base_p50_us.push_back(quantile_u64_sorted(probes, 0.50) / 1000.0);
                base_p99_us.push_back(quantile_u64_sorted(probes, 0.99) / 1000.0);
                base_max_us.push_back(static_cast<double>(probes.back()) / 1000.0);
                win.record(cli,
                           static_cast<double>(w_end - w_start) / 1e6, w_ops,
                           static_cast<double>(s_end - s_start) / 1e6, s_ops);
            }
        }
        GridPointResult gpr;
        gpr.suite = "Bench-1C";
        gpr.case_id = "C1_gate_fast_baseline_Q0";
        gpr.description = "Quiescent FAST probe baseline on ACTIVE ByteGate with Q=0";
        win.apply(gpr);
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
                       bool use_post_node,
                       std::vector<GridPointResult>& out) {
    constexpr uint32_t kWorkers = 4u;
    const uint32_t total_runs = cli.warmup + cli.runs;
    const bool interpose_active = (sluice_test_alloc_interpose_active() != 0);

    std::vector<double> d_malloc_enq, d_free_enq, d_malloc_drain, d_free_drain;
    std::vector<double> post_p50_ns, post_p95_ns, post_p99_ns, peak_depths;
    std::vector<double> measured_idle_balances;
    std::vector<std::string> per_run_balance_notes;
    bool all_runs_exhausted = true;
    bool any_run_exhausted = false;

    for (uint32_t r = 0u; r < total_runs; ++r) {
        slc_engine_t eng = create_test_engine(kWorkers);
        uint64_t completed_so_far = 0ULL;

        std::vector<slc_task_node_t> intrusive_nodes;
        if (use_post_node) {
            intrusive_nodes.resize(B);
            for (uint32_t i = 0u; i < B; ++i) {
                SLC_REQ_OK(slc_task_node_init(&intrusive_nodes[i], sizeof(slc_task_node_t)));
            }
        }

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
            const uint32_t warm_burst = (!use_post_node && saturate_free_cache) ? 1024u : 0u;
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
        const uint64_t m0 = interpose_active ? sluice_test_malloc_calls() : 0ULL;
        const uint64_t f0 = interpose_active ? sluice_test_free_calls() : 0ULL;
        uint32_t first_alloc_idx = B;
        for (uint32_t i = 0u; i < B; ++i) {
            const uint64_t t0 = now_ns();
            if (use_post_node) {
                SLC_REQ_OK(slc_engine_post_node(eng, &intrusive_nodes[i],
                                                SLC_PRIO_P1_COMPUTE, SLC_LANE_FAST,
                                                &noop_work_fn, nullptr, nullptr));
            } else {
                SLC_REQ_OK(slc_engine_post(eng, SLC_PRIO_P1_COMPUTE, SLC_LANE_FAST,
                                           &noop_work_fn, nullptr, nullptr));
            }
            post_lats[i] = now_ns() - t0;
            if (interpose_active && first_alloc_idx == B &&
                sluice_test_malloc_calls() > m0) {
                first_alloc_idx = i;
            }
        }
        const uint64_t m1 = interpose_active ? sluice_test_malloc_calls() : 0ULL;
        const uint64_t f1 = interpose_active ? sluice_test_free_calls() : 0ULL;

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
        const uint64_t m2 = interpose_active ? sluice_test_malloc_calls() : 0ULL;
        const uint64_t f2 = interpose_active ? sluice_test_free_calls() : 0ULL;
        {
            std::lock_guard<std::mutex> lk(b_ctx.mu);
            b_ctx.release = true;
        }
        b_ctx.cv.notify_all();
        completed_so_far += static_cast<uint64_t>(kWorkers + B);
        wait_engine_idle(eng, completed_so_far);
        const uint64_t m3 = interpose_active ? sluice_test_malloc_calls() : 0ULL;
        const uint64_t f3 = interpose_active ? sluice_test_free_calls() : 0ULL;

        SLC_REQ_OK(slc_engine_destroy(eng, 5000u));

        if (interpose_active && use_post_node) {
            if ((m1 - m0) != 0ULL || (f1 - f0) != 0ULL ||
                (m3 - m2) != 0ULL || (f3 - f2) != 0ULL) {
                std::fprintf(stderr,
                             "FATAL: post_node burst B=%u allocated/freed heap memory! "
                             "enq=(%llu,%llu) drain=(%llu,%llu)\n",
                             B,
                             static_cast<unsigned long long>(m1 - m0),
                             static_cast<unsigned long long>(f1 - f0),
                             static_cast<unsigned long long>(m3 - m2),
                             static_cast<unsigned long long>(f3 - f2));
                std::abort();
            }
        }

        if (r >= cli.warmup) {
            std::sort(post_lats.begin(), post_lats.end());
            d_malloc_enq.push_back(static_cast<double>(m1 - m0));
            d_free_enq.push_back(static_cast<double>(f1 - f0));
            d_malloc_drain.push_back(static_cast<double>(m3 - m2));
            d_free_drain.push_back(static_cast<double>(f3 - f2));
            peak_depths.push_back(static_cast<double>(st.queued_p1_fast));
            if (first_alloc_idx < B) {
                any_run_exhausted = true;
                measured_idle_balances.push_back(static_cast<double>(first_alloc_idx));
                per_run_balance_notes.push_back(std::to_string(first_alloc_idx));
            } else {
                all_runs_exhausted = false;
                per_run_balance_notes.push_back(">=" + std::to_string(B));
            }
            post_p50_ns.push_back(quantile_u64_sorted(post_lats, 0.50));
            post_p95_ns.push_back(quantile_u64_sorted(post_lats, 0.95));
            post_p99_ns.push_back(quantile_u64_sorted(post_lats, 0.99));
        }
    }

    const uint32_t model_expected_avail =
        use_post_node ? B
                      : (saturate_free_cache ? (1024u - kWorkers) : (16u * kWorkers - kWorkers));
    const uint32_t expected_dmalloc =
        use_post_node ? 0u : ((B > model_expected_avail) ? (B - model_expected_avail) : 0u);

    std::string balance_kind;
    std::string balance_label;
    MetricSummary s_measured_avail{};
    bool emit_exact_balance_metric = false;
    if (use_post_node) {
        balance_kind = "N/A";
        balance_label = "N/A";
    } else if (!interpose_active) {
        balance_kind = "SKIP";
        balance_label = "SKIP";
    } else if (all_runs_exhausted && measured_idle_balances.size() == cli.runs) {
        balance_kind = "exact";
        s_measured_avail = summarize_metric("measured_idle_balance_after_barrier", "nodes", measured_idle_balances);
        balance_label = std::to_string(static_cast<uint64_t>(s_measured_avail.median));
        emit_exact_balance_metric = true;
    } else if (!any_run_exhausted) {
        balance_kind = "lower_bound_not_exhausted";
        balance_label = ">=" + std::to_string(B) + " (not exhausted)";
    } else {
        // Mixed runs (some exhausted, some not): never collapse into a misleading single >=B bound (R7-M13)
        balance_kind = "mixed_exhaustion";
        std::string joined = "mixed[";
        for (size_t idx = 0u; idx < per_run_balance_notes.size(); ++idx) {
            if (idx > 0u) {
                joined += ",";
            }
            joined += per_run_balance_notes[idx];
        }
        joined += "]";
        balance_label = std::move(joined);
    }

    GridPointResult gpr;
    gpr.suite = "Bench-1D";
    if (use_post_node) {
        gpr.case_id = "D_post_node_B" + std::to_string(B);
        gpr.description = "Intrusive slc_engine_post_node zero-alloc burst & post latency";
    } else {
        gpr.case_id = std::string("D_") + (saturate_free_cache ? "sat1024" : "cold64") +
                      "_B" + std::to_string(B);
        gpr.description =
            "Worker-barrier controlled burst post delta_malloc/delta_free & post latency";
    }
    gpr.has_interpose_meta = true;
    gpr.delta_malloc_measured = interpose_active;
    gpr.alloc_interpose_status = interpose_active ? "OK" : "SKIP";
    gpr.params = {
        {"api", use_post_node ? "slc_engine_post_node" : "slc_engine_post"},
        {"workers", "4"},
        {"burst_B", std::to_string(B)},
        {"cache_state",
         use_post_node
             ? "intrusive_caller_owned"
             : (saturate_free_cache ? "saturated_1024_avail_1020" : "prewarm_64_avail_60")},
        {"model_expected_avail", std::to_string(model_expected_avail)},
        {"measured_idle_balance_kind", balance_kind},
        {"measured_idle_balance_after_barrier", balance_label},
        {"theoretical_delta_malloc", std::to_string(expected_dmalloc)}
    };
    gpr.assertions.push_back("queue_peak_depth == " + std::to_string(B));
    if (interpose_active && use_post_node) {
        gpr.assertions.push_back("delta_malloc == 0 && delta_free == 0");
    }
    const auto s_dmalloc_enq = summarize_metric("delta_malloc_enqueue", "calls", d_malloc_enq);
    const auto s_dfree_enq = summarize_metric("delta_free_enqueue", "calls", d_free_enq);
    const auto s_dmalloc_drain = summarize_metric("delta_malloc_drain", "calls", d_malloc_drain);
    const auto s_dfree_drain = summarize_metric("delta_free_drain", "calls", d_free_drain);
    const auto s_peak = summarize_metric("queue_peak_depth", "tasks", peak_depths);
    const auto s_p50 = summarize_metric("post_p50_ns", "ns", post_p50_ns);
    const auto s_p95 = summarize_metric("post_p95_ns", "ns", post_p95_ns);
    const auto s_p99 = summarize_metric("post_p99_ns", "ns", post_p99_ns);

    if (interpose_active) {
        gpr.metrics.push_back(s_dmalloc_enq);
        gpr.metrics.push_back(s_dfree_enq);
        gpr.metrics.push_back(s_dmalloc_drain);
        gpr.metrics.push_back(s_dfree_drain);
    }
    gpr.metrics.push_back(s_peak);
    if (emit_exact_balance_metric) {
        gpr.metrics.push_back(s_measured_avail);
    }
    gpr.metrics.push_back(s_p50);
    gpr.metrics.push_back(s_p95);
    gpr.metrics.push_back(s_p99);
    if (!interpose_active) {
        std::printf(
            "  [%-24s] [SKIP: alloc interposer unavailable] postP50=%.0fns postP99=%.0fns\n",
            gpr.case_id.c_str(), s_p50.median, s_p99.median);
    } else {
        std::printf(
            "  [%-24s] avail=%s(model=%u) dMalloc=%.0f(exp=%u) dFreeDrain=%.0f postP50=%.0fns postP99=%.0fns\n",
            gpr.case_id.c_str(), balance_label.c_str(), model_expected_avail,
            s_dmalloc_enq.median, expected_dmalloc, s_dfree_drain.median,
            s_p50.median, s_p99.median);
    }
    out.push_back(std::move(gpr));
}

void run_bench_1d(const BenchCli& cli, std::vector<GridPointResult>& out) {
    std::printf("\n=== Bench-1D: Barrier-Controlled Burst delta_malloc / delta_free (post vs post_node) ===\n");
    for (uint32_t B : {512u, 2048u, 8192u}) {
        run_bench_1d_case(cli, B, true, false, out);
    }
    for (uint32_t B : {512u, 2048u, 8192u}) {
        run_bench_1d_case(cli, B, false, false, out);
    }
    for (uint32_t B : {512u, 2048u, 8192u}) {
        run_bench_1d_case(cli, B, false, true, out);
    }
}

/* =========================================================================
 * Bench-1E: Native SLUICE_1.9 Batch & Multi-Slot Watch Benchmarks
 *   E1: slc_engine_post_batch vs slc_engine_post_node (B=64, T=4, intrusive)
 *   E2: slc_committer_complete_batch vs slc_committer_try_submit (B=64)
 *   E3: slc_committer_watch_window_ex (16 inline vs 4096 heap slots, high-slot O(1) check)
 * ========================================================================= */
struct Bench1eEngineDone {
    std::atomic<uint32_t> remaining{0u};
    bool done = false;
    std::mutex mu;
    std::condition_variable cv;
};

void bench1e_engine_work(uint32_t /*slot_id*/, void* /*ws*/, void* raw) noexcept {
    auto* st = static_cast<Bench1eEngineDone*>(raw);
    if (st->remaining.fetch_sub(1u, std::memory_order_acq_rel) == 1u) {
        std::lock_guard<std::mutex> lk(st->mu);
        st->done = true;
        st->cv.notify_all();
    }
}

slc_err_t bench1e_sink64(uint64_t /*ordinal*/, void* /*artifact*/, void* sink_ctx) noexcept {
    auto* cnt = static_cast<uint64_t*>(sink_ctx);
    *cnt += 1ULL;
    return SLC_OK;
}

void run_bench_1e_engine_case(const BenchCli& cli, bool use_batch, std::vector<GridPointResult>& out) {
    constexpr uint32_t kWorkers = 4u;
    constexpr uint32_t kBatch = 64u;
    const uint32_t total_ops = cli.smoke ? 4096u : 32768u;
    const uint32_t chunks = total_ops / kBatch;

    slc_engine_options_t eopts{};
    SLC_REQ_OK(slc_engine_options_init(&eopts, sizeof(eopts)));
    eopts.compute_threads = kWorkers;
    slc_engine_t eng = nullptr;
    SLC_REQ_OK(slc_engine_create(&eopts, &eng));

    std::vector<slc_task_node_t> nodes(total_ops);
    for (uint32_t i = 0u; i < total_ops; ++i) {
        SLC_REQ_OK(slc_task_node_init(&nodes[i], sizeof(nodes[i])));
    }
    std::vector<slc_engine_batch_item_t> batch_items(kBatch);

    const bool interpose_active = (sluice_test_alloc_interpose_active() != 0);
    std::vector<double> tput_mops, sub_mops, sub_p50_ns, sub_p99_ns, dm_vals, df_vals;

    const uint32_t total_iters = cli.warmup + cli.runs;
    for (uint32_t iter = 0u; iter < total_iters; ++iter) {
        Bench1eEngineDone done_st{};
        done_st.remaining.store(total_ops, std::memory_order_relaxed);
        std::vector<double> per_item_ns;
        per_item_ns.reserve(chunks);

        const uint64_t m0 = interpose_active ? sluice_test_malloc_calls() : 0ULL;
        const uint64_t f0 = interpose_active ? sluice_test_free_calls() : 0ULL;

        const uint64_t t0 = now_ns();
        for (uint32_t c = 0u; c < chunks; ++c) {
            const uint32_t base = c * kBatch;
            const uint64_t tc0 = now_ns();
            if (use_batch) {
                for (uint32_t j = 0u; j < kBatch; ++j) {
                    slc_engine_batch_item_t item{};
                    item.node_or_null = &nodes[base + j];
                    item.fn = &bench1e_engine_work;
                    item.task_ctx = &done_st;
                    item.destroy_ctx = nullptr;
                    item.prio = SLC_PRIO_P1_COMPUTE;
                    item.lane_cls = SLC_LANE_FAST;
                    batch_items[j] = item;
                }
                size_t submitted = 0u;
                SLC_REQ_OK(slc_engine_post_batch(eng, batch_items.data(), kBatch, &submitted));
                if (submitted != kBatch) {
                    std::fprintf(stderr, "FATAL: Bench-1E post_batch submitted %zu != %u\n",
                                 submitted, kBatch);
                    std::abort();
                }
            } else {
                for (uint32_t j = 0u; j < kBatch; ++j) {
                    SLC_REQ_OK(slc_engine_post_node(
                        eng, &nodes[base + j], SLC_PRIO_P1_COMPUTE, SLC_LANE_FAST,
                        &bench1e_engine_work, &done_st, nullptr));
                }
            }
            const uint64_t tc1 = now_ns();
            per_item_ns.push_back(static_cast<double>(tc1 - tc0) / static_cast<double>(kBatch));
        }
        const uint64_t t_sub = now_ns();
        {
            std::unique_lock<std::mutex> lk(done_st.mu);
            done_st.cv.wait(lk, [&]() {
                return done_st.done;
            });
        }
        const uint64_t t1 = now_ns();

        const uint64_t m1 = interpose_active ? sluice_test_malloc_calls() : 0ULL;
        const uint64_t f1 = interpose_active ? sluice_test_free_calls() : 0ULL;

        if (iter >= cli.warmup) {
            const double wall_s = std::max(1e-9, static_cast<double>(t1 - t0) / 1e9);
            const double sub_s = std::max(1e-9, static_cast<double>(t_sub - t0) / 1e9);
            std::sort(per_item_ns.begin(), per_item_ns.end());
            tput_mops.push_back((static_cast<double>(total_ops) / wall_s) / 1e6);
            sub_mops.push_back((static_cast<double>(total_ops) / sub_s) / 1e6);
            sub_p50_ns.push_back(quantile_sorted(per_item_ns, 0.50));
            sub_p99_ns.push_back(quantile_sorted(per_item_ns, 0.99));
            if (interpose_active) {
                dm_vals.push_back(static_cast<double>(m1 >= m0 ? (m1 - m0) : 0ULL));
                df_vals.push_back(static_cast<double>(f1 >= f0 ? (f1 - f0) : 0ULL));
            }
        }
    }

    SLC_REQ_OK(slc_engine_destroy(eng, 5000u));

    GridPointResult gpr;
    gpr.suite = "Bench-1E";
    gpr.case_id = use_batch ? "E1_engine_post_batch_b64" : "E1_engine_post_node_b64";
    gpr.description = use_batch
        ? "SLUICE_1.9 slc_engine_post_batch (intrusive, B=64, T=4)"
        : "Baseline slc_engine_post_node (intrusive, B=64 chunks, T=4)";
    gpr.has_interpose_meta = true;
    gpr.delta_malloc_measured = interpose_active;
    gpr.alloc_interpose_status = interpose_active ? "OK" : "SKIP";
    gpr.params = {
        {"api", use_batch ? "slc_engine_post_batch" : "slc_engine_post_node"},
        {"workers", std::to_string(kWorkers)},
        {"batch_B", std::to_string(kBatch)},
        {"ops", std::to_string(total_ops)},
    };
    auto s_tput = summarize_metric("throughput_mops", "M ops/s", tput_mops);
    auto s_sub = summarize_metric("submit_mops", "M ops/s", sub_mops);
    auto s_p50 = summarize_metric("submit_p50_ns", "ns", sub_p50_ns);
    auto s_p99 = summarize_metric("submit_p99_ns", "ns", sub_p99_ns);
    gpr.metrics.push_back(s_tput);
    gpr.metrics.push_back(s_sub);
    gpr.metrics.push_back(s_p50);
    gpr.metrics.push_back(s_p99);
    if (interpose_active) {
        gpr.metrics.push_back(summarize_metric("delta_malloc", "calls", dm_vals));
        gpr.metrics.push_back(summarize_metric("delta_free", "calls", df_vals));
    }
    std::printf("  %-30s tput=%.3f Mops/s (sub=%.3f Mops/s, subP50=%.0f ns, subP99=%.0f ns)\n",
                gpr.case_id.c_str(), s_tput.median, s_sub.median, s_p50.median, s_p99.median);
    out.push_back(std::move(gpr));
}

void run_bench_1e_committer_case(const BenchCli& cli, bool use_batch, std::vector<GridPointResult>& out) {
    constexpr uint32_t kBatch = 64u;
    const uint32_t total_ops = cli.smoke ? 16384u : 131072u;
    const uint32_t chunks = total_ops / kBatch;

    slc_engine_options_t eopts{};
    SLC_REQ_OK(slc_engine_options_init(&eopts, sizeof(eopts)));
    eopts.compute_threads = 1u;
    slc_engine_t eng = nullptr;
    SLC_REQ_OK(slc_engine_create(&eopts, &eng));

    std::vector<slc_committer_batch_item_t> batch_items(kBatch);
    std::vector<double> tput_mops, sub_p50_ns, sub_p99_ns;

    const uint32_t total_iters = cli.warmup + cli.runs;
    for (uint32_t iter = 0u; iter < total_iters; ++iter) {
        uint64_t sink_count = 0ULL;
        slc_committer_options_t copts{};
        SLC_REQ_OK(slc_committer_options_init(&copts, sizeof(copts)));
        copts.total_items = 0ULL;
        copts.max_reorder_window = 1024u;
        copts.drain_mode = SLC_COMMITTER_DRAIN_MANUAL_PULL;
        copts.sink_fn = &bench1e_sink64;
        copts.sink_ctx = &sink_count;

        slc_committer_t cm = nullptr;
        SLC_REQ_OK(slc_committer_create_ex(eng, &copts, &cm));

        std::vector<double> per_item_ns;
        per_item_ns.reserve(chunks);

        const uint64_t t0 = now_ns();
        for (uint32_t c = 0u; c < chunks; ++c) {
            const uint64_t base = static_cast<uint64_t>(c) * kBatch;
            const uint64_t tc0 = now_ns();
            if (use_batch) {
                for (uint32_t j = 0u; j < kBatch; ++j) {
                    batch_items[j].ordinal = base + j;
                    batch_items[j].artifact = nullptr;
                }
                size_t submitted = 0u;
                SLC_REQ_OK(slc_committer_complete_batch(cm, batch_items.data(), kBatch, &submitted));
                if (submitted != kBatch) {
                    std::fprintf(stderr, "FATAL: Bench-1E complete_batch submitted %zu != %u\n",
                                 submitted, kBatch);
                    std::abort();
                }
            } else {
                for (uint32_t j = 0u; j < kBatch; ++j) {
                    SLC_REQ_OK(slc_committer_try_submit(cm, base + j, nullptr));
                }
            }
            const uint64_t tc1 = now_ns();
            per_item_ns.push_back(static_cast<double>(tc1 - tc0) / static_cast<double>(kBatch));

            uint32_t drained = 0u;
            SLC_REQ_OK(slc_committer_drain_ready(cm, kBatch, &drained));
            if (drained != kBatch) {
                std::fprintf(stderr, "FATAL: Bench-1E drain_ready %u != %u\n", drained, kBatch);
                std::abort();
            }
        }
        const uint64_t t1 = now_ns();
        SLC_REQ_OK(slc_committer_finish(cm, total_ops));
        SLC_REQ_OK(slc_committer_destroy(cm));

        if (sink_count != total_ops) {
            std::fprintf(stderr, "FATAL: Bench-1E sink_count %llu != %u\n",
                         static_cast<unsigned long long>(sink_count), total_ops);
            std::abort();
        }

        if (iter >= cli.warmup) {
            const double wall_s = std::max(1e-9, static_cast<double>(t1 - t0) / 1e9);
            std::sort(per_item_ns.begin(), per_item_ns.end());
            tput_mops.push_back((static_cast<double>(total_ops) / wall_s) / 1e6);
            sub_p50_ns.push_back(quantile_sorted(per_item_ns, 0.50));
            sub_p99_ns.push_back(quantile_sorted(per_item_ns, 0.99));
        }
    }

    SLC_REQ_OK(slc_engine_destroy(eng, 5000u));

    GridPointResult gpr;
    gpr.suite = "Bench-1E";
    gpr.case_id = use_batch ? "E2_committer_complete_batch_b64" : "E2_committer_try_submit_b64";
    gpr.description = use_batch
        ? "SLUICE_1.9 slc_committer_complete_batch (MANUAL_PULL, B=64)"
        : "Baseline slc_committer_try_submit (MANUAL_PULL, B=64 chunks)";
    gpr.params = {
        {"api", use_batch ? "slc_committer_complete_batch" : "slc_committer_try_submit"},
        {"batch_B", std::to_string(kBatch)},
        {"ops", std::to_string(total_ops)},
    };
    auto s_tput = summarize_metric("throughput_mops", "M ops/s", tput_mops);
    auto s_p50 = summarize_metric("submit_p50_ns", "ns", sub_p50_ns);
    auto s_p99 = summarize_metric("submit_p99_ns", "ns", sub_p99_ns);
    gpr.metrics.push_back(s_tput);
    gpr.metrics.push_back(s_p50);
    gpr.metrics.push_back(s_p99);
    std::printf("  %-30s tput=%.3f Mops/s (subP50=%.1f ns, subP99=%.1f ns)\n",
                gpr.case_id.c_str(), s_tput.median, s_p50.median, s_p99.median);
    out.push_back(std::move(gpr));
}

void run_bench_1e_watch_case(const BenchCli& cli, uint32_t watch_cap, std::vector<GridPointResult>& out) {
    const uint32_t total_ops = cli.smoke ? 4096u : 32768u;

    slc_engine_options_t eopts{};
    SLC_REQ_OK(slc_engine_options_init(&eopts, sizeof(eopts)));
    eopts.compute_threads = 1u;
    slc_engine_t eng = nullptr;
    SLC_REQ_OK(slc_engine_create(&eopts, &eng));

    std::vector<slc_cq_node_t> watch_nodes(watch_cap);
    std::vector<slc_window_watch_token_t> watch_tokens(watch_cap, 0ULL);
    std::vector<double> tput_mops, adv_p50_ns, adv_p99_ns;

    const uint32_t total_iters = cli.warmup + cli.runs;
    for (uint32_t iter = 0u; iter < total_iters; ++iter) {
        slc_cq_options_t cq_opts{};
        SLC_REQ_OK(slc_cq_options_init(&cq_opts, sizeof(cq_opts)));
        slc_cq_t cq = nullptr;
        SLC_REQ_OK(slc_cq_create(&cq_opts, &cq));

        uint64_t sink_count = 0ULL;
        slc_committer_options_t copts{};
        SLC_REQ_OK(slc_committer_options_init(&copts, sizeof(copts)));
        copts.total_items = 0ULL;
        copts.max_reorder_window = 64u;
        copts.drain_mode = SLC_COMMITTER_DRAIN_MANUAL_PULL;
        copts.sink_fn = &bench1e_sink64;
        copts.sink_ctx = &sink_count;
        copts.max_window_watches = watch_cap;

        slc_committer_t cm = nullptr;
        SLC_REQ_OK(slc_committer_create_ex(eng, &copts, &cm));

        // Arm all watch_cap slots, then cancel 0..watch_cap-2 so a single active watch sits at the
        // highest slot index (exposing O(watch_cap) scan vs O(1) active-list pruning on every advance).
        for (uint32_t i = 0u; i < watch_cap; ++i) {
            SLC_REQ_OK(slc_cq_node_init(&watch_nodes[i], sizeof(watch_nodes[i])));
            const slc_err_t wrc = slc_committer_watch_window_ex(
                cm, 1000000000ULL + static_cast<uint64_t>(i), cq, &watch_nodes[i],
                nullptr, static_cast<uint64_t>(i), &watch_tokens[i]);
            if (wrc != SLC_PENDING || watch_tokens[i] == 0ULL) {
                std::fprintf(stderr, "FATAL: Bench-1E watch_window_ex slot %u returned %d (token=%llu)\n",
                             i, static_cast<int>(wrc), static_cast<unsigned long long>(watch_tokens[i]));
                std::abort();
            }
        }
        for (uint32_t i = 0u; i + 1u < watch_cap; ++i) {
            bool cancelled = false;
            SLC_REQ_OK(slc_committer_cancel_window_watch(cm, watch_tokens[i], &cancelled));
            if (!cancelled) {
                std::fprintf(stderr, "FATAL: Bench-1E failed to cancel watch slot %u\n", i);
                std::abort();
            }
        }

        std::vector<double> per_adv_ns;
        per_adv_ns.reserve(total_ops);

        const uint64_t t0 = now_ns();
        for (uint32_t ord = 0u; ord < total_ops; ++ord) {
            const uint64_t ta0 = now_ns();
            SLC_REQ_OK(slc_committer_try_submit(cm, static_cast<uint64_t>(ord), nullptr));
            uint32_t drained = 0u;
            SLC_REQ_OK(slc_committer_drain_ready(cm, 1u, &drained));
            const uint64_t ta1 = now_ns();
            if (drained != 1u) {
                std::fprintf(stderr, "FATAL: Bench-1E watch drain_ready %u != 1\n", drained);
                std::abort();
            }
            per_adv_ns.push_back(static_cast<double>(ta1 - ta0));
        }
        const uint64_t t1 = now_ns();

        bool last_cancelled = false;
        SLC_REQ_OK(slc_committer_cancel_window_watch(cm, watch_tokens[watch_cap - 1u], &last_cancelled));
        if (!last_cancelled) {
            std::fprintf(stderr, "FATAL: Bench-1E failed to cancel high-slot watch\n");
            std::abort();
        }
        SLC_REQ_OK(slc_committer_finish(cm, total_ops));
        SLC_REQ_OK(slc_committer_destroy(cm));

        uint64_t active_bindings = 0ULL;
        SLC_REQ_OK(slc_cq_close_and_quiesce(cq, &active_bindings));
        if (active_bindings != 0ULL) {
            std::fprintf(stderr, "FATAL: Bench-1E CQ active_bindings=%llu after cancel\n",
                         static_cast<unsigned long long>(active_bindings));
            std::abort();
        }
        SLC_REQ_OK(slc_cq_destroy(cq));

        if (iter >= cli.warmup) {
            const double wall_s = std::max(1e-9, static_cast<double>(t1 - t0) / 1e9);
            std::sort(per_adv_ns.begin(), per_adv_ns.end());
            tput_mops.push_back((static_cast<double>(total_ops) / wall_s) / 1e6);
            adv_p50_ns.push_back(quantile_sorted(per_adv_ns, 0.50));
            adv_p99_ns.push_back(quantile_sorted(per_adv_ns, 0.99));
        }
    }

    SLC_REQ_OK(slc_engine_destroy(eng, 5000u));

    GridPointResult gpr;
    gpr.suite = "Bench-1E";
    gpr.case_id = "E3_watch_window_ex_cap" + std::to_string(watch_cap);
    gpr.description = "SLUICE_1.9 watch_window_ex commit advance with 1 active watch at highest slot";
    gpr.params = {
        {"api", "slc_committer_watch_window_ex"},
        {"max_window_watches", std::to_string(watch_cap)},
        {"active_slot", std::to_string(watch_cap - 1u)},
        {"ops", std::to_string(total_ops)},
    };
    auto s_tput = summarize_metric("throughput_mops", "M ops/s", tput_mops);
    auto s_p50 = summarize_metric("commit_advance_p50_ns", "ns", adv_p50_ns);
    auto s_p99 = summarize_metric("commit_advance_p99_ns", "ns", adv_p99_ns);
    gpr.metrics.push_back(s_tput);
    gpr.metrics.push_back(s_p50);
    gpr.metrics.push_back(s_p99);
    std::printf("  %-30s tput=%.3f Mops/s (advP50=%.0f ns, advP99=%.0f ns)\n",
                gpr.case_id.c_str(), s_tput.median, s_p50.median, s_p99.median);
    out.push_back(std::move(gpr));
}

void run_bench_1e(const BenchCli& cli, std::vector<GridPointResult>& out) {
    std::printf("\n=== Bench-1E: Native SLUICE_1.9 (post_batch, complete_batch, watch_window_ex 16 vs 4096) ===\n");
    run_bench_1e_engine_case(cli, false, out);
    run_bench_1e_engine_case(cli, true, out);
    run_bench_1e_committer_case(cli, false, out);
    run_bench_1e_committer_case(cli, true, out);
    run_bench_1e_watch_case(cli, 16u, out);
    run_bench_1e_watch_case(cli, 4096u, out);
}

uint32_t parse_u32_strict(const char* raw, const char* flag, uint32_t max_val) {
    if (raw == nullptr || raw[0] == '\0' || !std::isdigit(static_cast<unsigned char>(raw[0]))) {
        std::fprintf(stderr, "ERROR: invalid unsigned integer for %s: '%s'\n", flag, raw ? raw : "");
        std::exit(1);
    }
    errno = 0;
    char* end = nullptr;
    const unsigned long long v = std::strtoull(raw, &end, 10);
    if (errno == ERANGE || end == raw || *end != '\0' || v > static_cast<unsigned long long>(max_val)) {
        std::fprintf(stderr, "ERROR: out-of-range or malformed integer for %s: '%s'\n", flag, raw);
        std::exit(1);
    }
    return static_cast<uint32_t>(v);
}

uint64_t parse_u64_strict(const char* raw, const char* flag) {
    if (raw == nullptr || raw[0] == '\0' || !std::isdigit(static_cast<unsigned char>(raw[0]))) {
        std::fprintf(stderr, "ERROR: invalid unsigned 64-bit integer for %s: '%s'\n", flag, raw ? raw : "");
        std::exit(1);
    }
    errno = 0;
    char* end = nullptr;
    const unsigned long long v = std::strtoull(raw, &end, 10);
    if (errno == ERANGE || end == raw || *end != '\0') {
        std::fprintf(stderr, "ERROR: out-of-range or malformed 64-bit integer for %s: '%s'\n", flag, raw);
        std::exit(1);
    }
    return static_cast<uint64_t>(v);
}

size_t expected_grid_points_for_suite(const std::string& suite) {
    if (suite == "1a") return 12u;
    if (suite == "1b") return 16u;
    if (suite == "1c") return 7u;
    if (suite == "1d") return 9u;
    if (suite == "1e") return 6u;
    if (suite == "all") return 50u;
    return 0u;
}

std::vector<std::string> required_metrics_for_grid_point(const GridPointResult& r) {
    if (r.suite == "Bench-1A") {
        if (r.case_id.rfind("A1_", 0) == 0) {
            return {"throughput_mops", "scaling_efficiency_pct",
                    "latency_p50_ns", "latency_p95_ns", "latency_p99_ns", "latency_p999_ns"};
        }
        if (r.case_id.rfind("A2_", 0) == 0) {
            return {"throughput_mops", "acquire_p50_ns", "acquire_p99_ns"};
        }
        if (r.case_id.rfind("A3_", 0) == 0) {
            return {"fast_throughput_mops", "fast_p50_ns", "fast_p99_ns", "slow_p99_ns", "peak_used_mib"};
        }
    } else if (r.suite == "Bench-1B") {
        return {"throughput_mevents_s", "avg_batch_size", "coalescing_ratio", "wake_per_event",
                "wake_try_lock_miss", "transient_empty_pct", "e2e_p50_us", "e2e_p95_us", "e2e_p99_us"};
    } else if (r.suite == "Bench-1C") {
        if (r.case_id.rfind("C1_gate_fast_baseline", 0) == 0) {
            return {"fast_probe_p50_us", "fast_probe_p99_us", "fast_probe_max_us"};
        }
        if (r.case_id.rfind("C1_active_gate", 0) == 0) {
            return {"deadline_jitter_p50_ms", "deadline_jitter_p99_ms", "batch_cb_spread_p99_us",
                    "fast_probe_p50_us", "fast_probe_p99_us", "fast_probe_p999_us", "fast_probe_max_us"};
        }
        if (r.case_id.rfind("C2_", 0) == 0) {
            return {"cancel_p50_us", "cancel_p95_us", "cancel_p99_us", "cancel_top_half_p99_us"};
        }
    } else if (r.suite == "Bench-1D") {
        std::vector<std::string> req = {"queue_peak_depth", "post_p50_ns", "post_p95_ns", "post_p99_ns"};
        if (r.delta_malloc_measured) {
            req.push_back("delta_malloc_enqueue");
            req.push_back("delta_free_enqueue");
            req.push_back("delta_malloc_drain");
            req.push_back("delta_free_drain");
        }
        for (const auto& kv : r.params) {
            if (kv.first == "measured_idle_balance_kind" && kv.second == "exact") {
                req.push_back("measured_idle_balance_after_barrier");
                break;
            }
        }
        return req;
    } else if (r.suite == "Bench-1E") {
        if (r.case_id.rfind("E1_", 0) == 0) {
            std::vector<std::string> req = {"throughput_mops", "submit_mops", "submit_p50_ns", "submit_p99_ns"};
            if (r.delta_malloc_measured) {
                req.push_back("delta_malloc");
                req.push_back("delta_free");
            }
            return req;
        }
        if (r.case_id.rfind("E2_", 0) == 0) {
            return {"throughput_mops", "submit_p50_ns", "submit_p99_ns"};
        }
        if (r.case_id.rfind("E3_", 0) == 0) {
            return {"throughput_mops", "commit_advance_p50_ns", "commit_advance_p99_ns"};
        }
    }
    return {};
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
            cli.runs = parse_u32_strict(need_val("--runs"), "--runs", 100000u);
        } else if (arg == "--warmup") {
            cli.warmup = parse_u32_strict(need_val("--warmup"), "--warmup", 100000u);
        } else if (arg == "--seed") {
            cli.seed = parse_u64_strict(need_val("--seed"), "--seed");
        } else if (arg == "--out-json") {
            cli.out_json = need_val("--out-json");
        } else if (arg == "--out-csv") {
            cli.out_csv = need_val("--out-csv");
        } else if (arg == "--smoke") {
            cli.smoke = true;
        } else if (arg == "--help" || arg == "-h") {
            std::printf(
                "Usage: core_net_bench [--suite all|1a|1b|1c|1d|1e] [--runs N] "
                "[--warmup W] [--seed S] [--out-json PATH] [--out-csv PATH] [--smoke]\n");
            return false;
        } else {
            std::fprintf(stderr, "Unknown argument: %s\n", arg.c_str());
            std::exit(1);
        }
    }
    if (expected_grid_points_for_suite(cli.suite) == 0u) {
        std::fprintf(stderr, "ERROR: unknown --suite '%s' (expected one of: all, 1a, 1b, 1c, 1d, 1e)\n",
                     cli.suite.c_str());
        std::exit(1);
    }
    if (cli.runs == 0u) {
        std::fprintf(stderr, "ERROR: --runs must be >= 1\n");
        std::exit(1);
    }
    if (cli.runs > UINT32_MAX - cli.warmup) {
        std::fprintf(stderr, "ERROR: --warmup + --runs overflows uint32_t\n");
        std::exit(1);
    }
    if (!cli.smoke && cli.runs < 7u) {
        std::fprintf(stderr,
                     "ERROR: formal acceptance requires --runs >= 7 (got %u); pass --smoke for quick sanity runs.\n",
                     cli.runs);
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
    MachineInfo machine = detect_machine_info();
    AffinityTracker affinity_tracker;
    std::printf("Core-Bench-1 | ABI=0x%08x | %s | %s | CPU=%s (%uP+%uE=%u phys) | %s | runs=%u+%u\n",
                slc_abi_version(), machine.os.c_str(), machine.arch.c_str(),
                machine.cpu_model.c_str(), machine.p_cores, machine.e_cores,
                machine.physical_cores, machine.build_type.c_str(), cli.warmup, cli.runs);

    std::vector<GridPointResult> results;
    if (cli.suite == "all" || cli.suite == "1a") {
        const uint64_t before = affinity_tracker.attempts.load(std::memory_order_relaxed);
        run_bench_1a(cli, machine, &affinity_tracker, results);
        if (affinity_tracker.attempts.load(std::memory_order_relaxed) > before) {
            machine.affinity_binding_scope.push_back("bench_1a");
        }
    }
    if (cli.suite == "all" || cli.suite == "1b") {
        const uint64_t before = affinity_tracker.attempts.load(std::memory_order_relaxed);
        run_bench_1b(cli, machine, &affinity_tracker, results);
        if (affinity_tracker.attempts.load(std::memory_order_relaxed) > before) {
            machine.affinity_binding_scope.push_back("bench_1b");
        }
    }
    if (cli.suite == "all" || cli.suite == "1c") {
        run_bench_1c(cli, results);
    }
    if (cli.suite == "all" || cli.suite == "1d") {
        run_bench_1d(cli, results);
    }
    if (cli.suite == "all" || cli.suite == "1e") {
        run_bench_1e(cli, results);
    }

    // Finalize affinity_binding_ok & affinity_binding_status from actual worker thread binding attempts (R7-M12).
    // Never substitute a post-hoc main-thread probe when 0 measured worker attempts occurred (e.g. --suite 1c/1d).
    const uint64_t aff_attempts = affinity_tracker.attempts.load(std::memory_order_relaxed);
    const uint64_t aff_failures = affinity_tracker.failures.load(std::memory_order_relaxed);
    if (aff_attempts == 0ULL) {
        machine.affinity_binding_ok = false;
        machine.affinity_binding_status = "not_measured";
    } else {
#if defined(__linux__) || defined(_WIN32)
        if (!machine.affinity_target_cpus.empty() && aff_failures == 0ULL) {
            machine.affinity_binding_ok = true;
            machine.affinity_binding_status = "ok";
        } else {
            machine.affinity_binding_ok = false;
            machine.affinity_binding_status = "failed";
        }
#else
        (void)aff_failures;
        machine.affinity_binding_ok = false;
        machine.affinity_binding_status = "unsupported";
#endif
    }

    // R7-M11 & m03: Verify expected grid, mandatory per-point metric checklist, exact sample counts, & steady windows
    const size_t expected_points = expected_grid_points_for_suite(cli.suite);
    if (results.empty() || results.size() != expected_points) {
        std::fprintf(stderr, "FATAL: expected %zu grid points for suite '%s', got %zu\n",
                     expected_points, cli.suite.c_str(), results.size());
        return 1;
    }
    for (const auto& r : results) {
        const auto req_metrics = required_metrics_for_grid_point(r);
        if (req_metrics.empty() || r.metrics.empty()) {
            std::fprintf(stderr, "FATAL: grid point %s has empty metric checklist or 0 metrics\n",
                         r.case_id.c_str());
            return 1;
        }
        std::set<std::string> present_names;
        for (const auto& ms : r.metrics) {
            present_names.insert(ms.name);
            if (ms.raw.size() != static_cast<size_t>(cli.runs)) {
                std::fprintf(stderr, "FATAL: grid point %s metric %s has %zu samples (expected %u)\n",
                             r.case_id.c_str(), ms.name.c_str(), ms.raw.size(), cli.runs);
                return 1;
            }
        }
        for (const auto& req_name : req_metrics) {
            if (present_names.find(req_name) == present_names.end()) {
                std::fprintf(stderr, "FATAL: grid point %s missing required metric '%s'\n",
                             r.case_id.c_str(), req_name.c_str());
                return 1;
            }
        }
        if (r.has_steady_window && !cli.smoke && !r.all_runs_met_steady_window) {
            std::fprintf(stderr,
                         "FATAL: grid point %s failed per-run steady window requirement "
                         "(min_ms=%.2f, min_ops=%llu)\n",
                         r.case_id.c_str(), r.min_steady_duration_ms,
                         static_cast<unsigned long long>(r.min_steady_ops));
            return 1;
        }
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
