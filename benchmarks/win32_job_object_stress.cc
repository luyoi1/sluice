/*
 * Standalone Windows Job Object CPU & Memory Stress Harness (W07 / #67)
 *
 * Tests real Win32 Job Objects created via CreateJobObjectW +
 * SetInformationJobObject + AssignProcessToJobObject:
 *
 *   1. CPU Hard Cap (JOB_OBJECT_CPU_RATE_CONTROL_HARD_CAP) and Min/Max Rate
 *      (JOB_OBJECT_CPU_RATE_CONTROL_MIN_MAX_RATE): verifies that Sluice's
 *      cgroup_topology.cc detect_concurrency() contracts slc_engine_stats_t::
 *      worker_count when compute_threads == 0.
 *
 *   2. Memory Limit (JOB_OBJECT_LIMIT_JOB_MEMORY): runs a real ByteGate
 *      backpressure workload whose cumulative touched working set exceeds the
 *      Job Object's hard memory limit (default 256 MiB cumulative across 64 x
 *      4 MiB tasks inside a 128 MiB Job Object, gated by a 32 MiB ByteGate),
 *      verifying bounded PeakJobMemoryUsed, zero OOM failures, and exact
 *      checksum/grant parity.
 *
 * Build standalone against an existing Sluice build (MSVC or MinGW-w64):
 *   MSVC:  cl /std:c++17 /O2 /W4 /WX /utf-8 /EHsc /I<repo>/include ^
 *             benchmarks/win32_job_object_stress.cc ^
 *             <build>/sluice.lib psapi.lib /Fe:win32_job_object_stress.exe
 *   MinGW: g++ -std=c++17 -O2 -Wall -Wextra -Werror -I<repo>/include ^
 *             benchmarks/win32_job_object_stress.cc ^
 *             -L<build> -lsluice -lpsapi -o win32_job_object_stress.exe
 */

#if !defined(_WIN32)
#include <cstdio>
int main() {
    std::fprintf(stderr, "win32_job_object_stress is Windows-only.\n");
    return 0;
}
#else

#ifndef WIN32_LEAN_AND_MEAN
#define WIN32_LEAN_AND_MEAN
#endif
#ifndef NOMINMAX
#define NOMINMAX
#endif
#include <windows.h>
#include <psapi.h>

#include <sluice/sluice_c.h>

#include <algorithm>
#include <atomic>
#include <chrono>
#include <cstdint>
#include <cstdio>
#include <cstdlib>
#include <cstring>
#include <fstream>
#include <iomanip>
#include <sstream>
#include <string>
#include <thread>
#include <vector>

namespace {

uint32_t query_total_cpus() noexcept {
    const DWORD active = ::GetActiveProcessorCount(ALL_PROCESSOR_GROUPS);
    if (active > 0u) {
        return static_cast<uint32_t>(active);
    }
    SYSTEM_INFO si{};
    ::GetSystemInfo(&si);
    return (si.dwNumberOfProcessors > 0u) ? static_cast<uint32_t>(si.dwNumberOfProcessors) : 1u;
}

uint32_t expected_quota_cpus(uint32_t total_cpus, DWORD rate_per_10000) noexcept {
    if (rate_per_10000 == 0u) {
        return std::max<uint32_t>(1u, total_cpus);
    }
    const uint64_t scaled =
        (static_cast<uint64_t>(total_cpus) * static_cast<uint64_t>(rate_per_10000) + 9999u) /
        10000u;
    return static_cast<uint32_t>(
        std::max<uint64_t>(1u, std::min<uint64_t>(scaled, total_cpus)));
}

std::wstring get_self_exe_path() {
    std::wstring buf(32768u, L'\0');
    const DWORD len = ::GetModuleFileNameW(nullptr, &buf[0], static_cast<DWORD>(buf.size()));
    buf.resize(len);
    return buf;
}

bool read_all_pipe(HANDLE h, std::string& out) {
    out.clear();
    char tmp[4096];
    DWORD got = 0u;
    while (::ReadFile(h, tmp, sizeof(tmp), &got, nullptr) != 0 && got > 0u) {
        out.append(tmp, got);
    }
    return true;
}

std::string json_kv(const std::string& line, const char* key) {
    const std::string needle = std::string(key) + "=";
    size_t pos = line.find(needle);
    if (pos == std::string::npos) {
        return "";
    }
    pos += needle.size();
    const size_t end = line.find_first_of(" \r\n", pos);
    return line.substr(pos, (end == std::string::npos) ? std::string::npos : (end - pos));
}

struct CpuCapCase {
    std::string name;
    std::string mode; // "uncapped", "hard_cap", "min_max"
    DWORD cpu_rate = 0u;
    DWORD min_rate = 0u;
    uint32_t total_cpus = 0u;
    uint32_t expected_workers = 0u;
    uint32_t observed_workers = 0u;
    DWORD observed_flags = 0u;
    DWORD observed_rate = 0u;
    uint64_t tasks_completed = 0u;
    double elapsed_ms = 0.0;
    DWORD exit_code = 1u;
    bool pass = false;
    std::string child_output;
};

struct MemLimitResult {
    uint64_t job_limit_bytes = 0u;
    uint64_t gate_budget_bytes = 0u;
    uint64_t gate_fast_reserve_bytes = 0u;
    uint32_t tasks = 0u;
    uint32_t chunk_mb = 0u;
    uint32_t workers = 0u;
    uint64_t cumulative_touched_bytes = 0u;
    uint64_t peak_gate_leased_bytes = 0u;
    uint64_t gate_total_grants = 0u;
    uint64_t gate_fast_skips = 0u;
    uint64_t child_peak_ws_bytes = 0u;
    uint64_t job_peak_process_mem_bytes = 0u;
    uint64_t job_peak_job_mem_bytes = 0u;
    uint64_t checksum = 0u;
    uint64_t expected_checksum = 0u;
    double elapsed_ms = 0.0;
    DWORD exit_code = 1u;
    bool pass = false;
    std::string child_output;
};

struct ChildSpawnResult {
    DWORD exit_code = 1u;
    std::string stdout_text;
    uint64_t job_peak_process_mem = 0u;
    uint64_t job_peak_job_mem = 0u;
    double elapsed_ms = 0.0;
    bool ok = false;
};

ChildSpawnResult run_child_in_job(HANDLE job_or_null, const std::wstring& args) {
    ChildSpawnResult res;
    SECURITY_ATTRIBUTES sa{};
    sa.nLength = sizeof(sa);
    sa.bInheritHandle = TRUE;

    HANDLE read_pipe = nullptr;
    HANDLE write_pipe = nullptr;
    if (::CreatePipe(&read_pipe, &write_pipe, &sa, 0u) == 0) {
        std::fprintf(stderr, "CreatePipe failed: %lu\n", ::GetLastError());
        return res;
    }
    ::SetHandleInformation(read_pipe, HANDLE_FLAG_INHERIT, 0u);

    STARTUPINFOW si{};
    si.cb = sizeof(si);
    si.dwFlags = STARTF_USESTDHANDLES;
    si.hStdOutput = write_pipe;
    si.hStdError = write_pipe;
    si.hStdInput = ::GetStdHandle(STD_INPUT_HANDLE);

    PROCESS_INFORMATION pi{};
    std::wstring cmd = L"\"" + get_self_exe_path() + L"\" " + args;
    const auto t0 = std::chrono::steady_clock::now();
    const BOOL created = ::CreateProcessW(
        nullptr,
        &cmd[0],
        nullptr,
        nullptr,
        TRUE,
        CREATE_SUSPENDED,
        nullptr,
        nullptr,
        &si,
        &pi);
    ::CloseHandle(write_pipe);

    if (!created) {
        std::fprintf(stderr, "CreateProcessW failed: %lu\n", ::GetLastError());
        ::CloseHandle(read_pipe);
        return res;
    }

    if (job_or_null != nullptr) {
        if (::AssignProcessToJobObject(job_or_null, pi.hProcess) == 0) {
            std::fprintf(stderr, "AssignProcessToJobObject failed: %lu\n", ::GetLastError());
            ::TerminateProcess(pi.hProcess, 99u);
            ::CloseHandle(pi.hThread);
            ::CloseHandle(pi.hProcess);
            ::CloseHandle(read_pipe);
            return res;
        }
    }

    ::ResumeThread(pi.hThread);
    ::CloseHandle(pi.hThread);

    read_all_pipe(read_pipe, res.stdout_text);
    ::CloseHandle(read_pipe);

    ::WaitForSingleObject(pi.hProcess, INFINITE);
    const auto t1 = std::chrono::steady_clock::now();
    res.elapsed_ms = std::chrono::duration<double, std::milli>(t1 - t0).count();
    ::GetExitCodeProcess(pi.hProcess, &res.exit_code);
    ::CloseHandle(pi.hProcess);

    if (job_or_null != nullptr) {
        JOBOBJECT_EXTENDED_LIMIT_INFORMATION eli{};
        if (::QueryInformationJobObject(
                job_or_null,
                JobObjectExtendedLimitInformation,
                &eli,
                sizeof(eli),
                nullptr) == 0) {
            std::fprintf(stderr,
                         "QueryInformationJobObject(JobObjectExtendedLimitInformation) failed: %lu\n",
                         ::GetLastError());
            return res;
        }
        res.job_peak_process_mem = static_cast<uint64_t>(eli.PeakProcessMemoryUsed);
        res.job_peak_job_mem = static_cast<uint64_t>(eli.PeakJobMemoryUsed);
    }

    res.ok = true;
    return res;
}

struct CpuTaskCtx {
    std::atomic<uint64_t>* done = nullptr;
};

void cpu_noop_task(uint32_t /*slot_id*/, void* /*slot_ws*/, void* ctx) {
    auto* c = static_cast<CpuTaskCtx*>(ctx);
    c->done->fetch_add(1u, std::memory_order_relaxed);
}

int run_child_cpu() {
    JOBOBJECT_CPU_RATE_CONTROL_INFORMATION info{};
    DWORD flags = 0u;
    DWORD rate = 0u;
    if (::QueryInformationJobObject(
            nullptr,
            JobObjectCpuRateControlInformation,
            &info,
            sizeof(info),
            nullptr) != 0) {
        flags = info.ControlFlags;
        if ((flags & JOB_OBJECT_CPU_RATE_CONTROL_ENABLE) != 0u) {
            if ((flags & JOB_OBJECT_CPU_RATE_CONTROL_HARD_CAP) != 0u) {
                rate = info.CpuRate;
            }
#if defined(JOB_OBJECT_CPU_RATE_CONTROL_MIN_MAX_RATE)
            else if ((flags & JOB_OBJECT_CPU_RATE_CONTROL_MIN_MAX_RATE) != 0u) {
#  if defined(__MINGW32__)
                static_assert(sizeof(info.CpuRate) == sizeof(DWORD) && sizeof(DWORD) == 4u,
                              "unexpected JOBOBJECT_CPU_RATE_CONTROL_INFORMATION rate size");
                rate = (info.CpuRate >> 16u) & 0xFFFFu;
#  else
                rate = static_cast<DWORD>(info.MaxRate);
#  endif
            }
#endif
        }
    } else {
        const DWORD err = ::GetLastError();
        if (err != ERROR_ACCESS_DENIED) {
            std::fprintf(stderr,
                         "QueryInformationJobObject(JobObjectCpuRateControlInformation) failed: %lu\n",
                         err);
            return 1;
        }
    }

    slc_engine_options_t opts{};
    if (slc_engine_options_init(&opts, sizeof(opts)) != SLC_OK) {
        std::fprintf(stderr, "slc_engine_options_init failed\n");
        return 2;
    }
    opts.compute_threads = 0u;

    slc_engine_t eng = nullptr;
    const slc_err_t rc = slc_engine_create(&opts, &eng);
    if (rc != SLC_OK || eng == nullptr) {
        std::fprintf(stderr, "slc_engine_create failed: %s\n", slc_err_str(rc));
        return 3;
    }

    slc_engine_stats_t est{};
    est.struct_size = static_cast<uint32_t>(sizeof(est));
    est.abi_version = SLC_ABI_VERSION_1_1;
    if (slc_engine_get_stats(eng, &est) != SLC_OK) {
        std::fprintf(stderr, "slc_engine_get_stats failed\n");
        slc_engine_destroy(eng, 5000u);
        return 4;
    }

    constexpr uint32_t kTasks = 256u;
    std::atomic<uint64_t> done{0u};
    CpuTaskCtx tctx{&done};
    for (uint32_t i = 0u; i < kTasks; ++i) {
        if (slc_engine_post(eng, SLC_PRIO_P1_COMPUTE, SLC_LANE_FAST, cpu_noop_task, &tctx, nullptr) != SLC_OK) {
            std::fprintf(stderr, "slc_engine_post failed at %u\n", i);
            slc_engine_destroy(eng, 5000u);
            return 5;
        }
    }
    while (done.load(std::memory_order_acquire) < kTasks) {
        std::this_thread::yield();
    }

    slc_engine_destroy(eng, 5000u);

    std::printf(
        "CHILD_CPU total_cpus=%u workers=%u flags=0x%lx rate=%lu tasks=%llu\n",
        query_total_cpus(),
        est.worker_count,
        static_cast<unsigned long>(flags),
        static_cast<unsigned long>(rate),
        static_cast<unsigned long long>(done.load()));
    return 0;
}

struct MemStressShared {
    slc_gate_t gate = nullptr;
    uint32_t chunk_mb = 4u;
    uint32_t hold_ms = 2u;
    std::atomic<int64_t> cur_leased{0};
    std::atomic<int64_t> peak_leased{0};
    std::atomic<uint64_t> checksum{0u};
    std::atomic<uint32_t> errors{0u};
    std::atomic<uint32_t> done{0u};
};

struct MemTaskCtx {
    MemStressShared* shared = nullptr;
    uint32_t ordinal = 0u;
    slc_lane_class_t cls = SLC_LANE_SLOW;
};

void mem_stress_task(uint32_t /*slot_id*/, void* /*slot_ws*/, void* raw) {
    auto* ctx = static_cast<MemTaskCtx*>(raw);
    auto* sh = ctx->shared;
    const int64_t need_bytes = static_cast<int64_t>(sh->chunk_mb) * 1024LL * 1024LL;

    slc_lease_token_t lease = 0u;
    const slc_err_t acq_rc =
        slc_gate_acquire_sync(sh->gate, nullptr, ctx->ordinal, ctx->cls, need_bytes, &lease);
    if (acq_rc != SLC_OK) {
        sh->errors.fetch_add(1u, std::memory_order_relaxed);
        sh->done.fetch_add(1u, std::memory_order_release);
        return;
    }

    const int64_t now_used = sh->cur_leased.fetch_add(need_bytes, std::memory_order_relaxed) + need_bytes;
    int64_t prev_peak = sh->peak_leased.load(std::memory_order_relaxed);
    while (now_used > prev_peak &&
           !sh->peak_leased.compare_exchange_weak(prev_peak, now_used, std::memory_order_relaxed)) {
    }

    uint8_t* buf = static_cast<uint8_t*>(std::malloc(static_cast<size_t>(need_bytes)));
    if (buf == nullptr) {
        sh->errors.fetch_add(1u, std::memory_order_relaxed);
    } else {
        volatile uint8_t* vbuf = buf;
        uint64_t local_sum = 0u;
        const uint8_t tag = static_cast<uint8_t>((ctx->ordinal & 0x7Fu) + 1u);
        for (size_t off = 0u; off < static_cast<size_t>(need_bytes); off += 4096u) {
            vbuf[off] = tag;
            local_sum += vbuf[off];
        }
        sh->checksum.fetch_add(local_sum, std::memory_order_relaxed);
        if (sh->hold_ms > 0u) {
            std::this_thread::sleep_for(std::chrono::milliseconds(sh->hold_ms));
        }
        std::free(buf);
    }

    sh->cur_leased.fetch_sub(need_bytes, std::memory_order_relaxed);
    if (slc_gate_release(sh->gate, lease) != SLC_OK) {
        sh->errors.fetch_add(1u, std::memory_order_relaxed);
    }
    sh->done.fetch_add(1u, std::memory_order_release);
}

int run_child_mem(uint32_t tasks, uint32_t chunk_mb, uint32_t budget_mb, uint32_t workers, uint32_t hold_ms) {
    const uint32_t fast_reserve_mb = std::min<uint32_t>(budget_mb / 4u, 16u);
    const int64_t total_bytes = static_cast<int64_t>(budget_mb) * 1024LL * 1024LL;
    const int64_t fast_bytes = static_cast<int64_t>(fast_reserve_mb) * 1024LL * 1024LL;

    slc_engine_options_t opts{};
    if (slc_engine_options_init(&opts, sizeof(opts)) != SLC_OK) {
        return 2;
    }
    opts.compute_threads = workers;

    slc_engine_t eng = nullptr;
    if (slc_engine_create(&opts, &eng) != SLC_OK) {
        return 3;
    }

    slc_gate_t gate = nullptr;
    if (slc_gate_create(eng, total_bytes, fast_bytes, false, &gate) != SLC_OK) {
        slc_engine_destroy(eng, 5000u);
        return 4;
    }

    MemStressShared sh;
    sh.gate = gate;
    sh.chunk_mb = chunk_mb;
    sh.hold_ms = hold_ms;

    std::vector<MemTaskCtx> ctxs(tasks);
    uint64_t expected_sum = 0u;
    const uint64_t pages_per_chunk = static_cast<uint64_t>(chunk_mb) * 256ULL;
    for (uint32_t i = 0u; i < tasks; ++i) {
        ctxs[i].shared = &sh;
        ctxs[i].ordinal = i;
        ctxs[i].cls = ((i % 4u) == 0u) ? SLC_LANE_FAST : SLC_LANE_SLOW;
        const uint8_t tag = static_cast<uint8_t>((i & 0x7Fu) + 1u);
        expected_sum += static_cast<uint64_t>(tag) * pages_per_chunk;
        const slc_priority_t prio = (ctxs[i].cls == SLC_LANE_FAST) ? SLC_PRIO_P1_COMPUTE : SLC_PRIO_P2_INGRESS;
        if (slc_engine_post(eng, prio, ctxs[i].cls, mem_stress_task, &ctxs[i], nullptr) != SLC_OK) {
            std::fprintf(stderr, "slc_engine_post failed at %u\n", i);
            sh.errors.fetch_add(1u, std::memory_order_relaxed);
            sh.done.fetch_add(1u, std::memory_order_release);
        }
    }

    while (sh.done.load(std::memory_order_acquire) < tasks) {
        std::this_thread::sleep_for(std::chrono::milliseconds(1));
    }

    slc_gate_stats_t gs{};
    gs.struct_size = static_cast<uint32_t>(sizeof(gs));
    gs.abi_version = SLC_GATE_STATS_ABI_VERSION;
    if (slc_gate_get_stats(gate, &gs) != SLC_OK) {
        sh.errors.fetch_add(1u, std::memory_order_relaxed);
    }

    PROCESS_MEMORY_COUNTERS pmc{};
    pmc.cb = sizeof(pmc);
    uint64_t peak_ws = 0u;
    if (::GetProcessMemoryInfo(::GetCurrentProcess(), &pmc, sizeof(pmc)) != 0) {
        peak_ws = static_cast<uint64_t>(pmc.PeakWorkingSetSize);
    }

    slc_gate_destroy(gate);
    slc_engine_destroy(eng, 5000u);

    std::printf(
        "CHILD_MEM peak_leased=%lld grants=%llu fast_skips=%llu peak_ws=%llu checksum=%llu expected=%llu errors=%u\n",
        static_cast<long long>(sh.peak_leased.load()),
        static_cast<unsigned long long>(gs.total_grants),
        static_cast<unsigned long long>(gs.fast_skips_observed),
        static_cast<unsigned long long>(peak_ws),
        static_cast<unsigned long long>(sh.checksum.load()),
        static_cast<unsigned long long>(expected_sum),
        sh.errors.load());

    return (sh.errors.load() == 0u && sh.checksum.load() == expected_sum) ? 0 : 1;
}

bool write_json(const std::string& path,
                uint32_t total_cpus,
                const std::vector<CpuCapCase>& cpu_cases,
                const MemLimitResult& mem_res) {
    std::ofstream ofs(path, std::ios::out | std::ios::trunc);
    if (!ofs) {
        std::fprintf(stderr, "Failed to open --out-json: %s\n", path.c_str());
        return false;
    }
    ofs << std::fixed << std::setprecision(3);
    ofs << "{\n";
    ofs << "  \"total_cpus\": " << total_cpus << ",\n";
    ofs << "  \"cpu_job_cases\": [\n";
    for (size_t i = 0u; i < cpu_cases.size(); ++i) {
        const auto& c = cpu_cases[i];
        ofs << "    {\n";
        ofs << "      \"name\": \"" << c.name << "\",\n";
        ofs << "      \"mode\": \"" << c.mode << "\",\n";
        ofs << "      \"cpu_rate\": " << c.cpu_rate << ",\n";
        ofs << "      \"min_rate\": " << c.min_rate << ",\n";
        ofs << "      \"expected_workers\": " << c.expected_workers << ",\n";
        ofs << "      \"observed_workers\": " << c.observed_workers << ",\n";
        ofs << "      \"observed_flags\": " << c.observed_flags << ",\n";
        ofs << "      \"observed_rate\": " << c.observed_rate << ",\n";
        ofs << "      \"tasks_completed\": " << c.tasks_completed << ",\n";
        ofs << "      \"elapsed_ms\": " << c.elapsed_ms << ",\n";
        ofs << "      \"exit_code\": " << c.exit_code << ",\n";
        ofs << "      \"pass\": " << (c.pass ? "true" : "false") << "\n";
        ofs << "    }" << ((i + 1u < cpu_cases.size()) ? "," : "") << "\n";
    }
    ofs << "  ],\n";
    ofs << "  \"memory_job_case\": {\n";
    ofs << "    \"job_limit_mib\": " << (static_cast<double>(mem_res.job_limit_bytes) / (1024.0 * 1024.0)) << ",\n";
    ofs << "    \"gate_budget_mib\": " << (static_cast<double>(mem_res.gate_budget_bytes) / (1024.0 * 1024.0)) << ",\n";
    ofs << "    \"gate_fast_reserve_mib\": " << (static_cast<double>(mem_res.gate_fast_reserve_bytes) / (1024.0 * 1024.0)) << ",\n";
    ofs << "    \"tasks\": " << mem_res.tasks << ",\n";
    ofs << "    \"chunk_mb\": " << mem_res.chunk_mb << ",\n";
    ofs << "    \"workers\": " << mem_res.workers << ",\n";
    ofs << "    \"cumulative_touched_mib\": " << (static_cast<double>(mem_res.cumulative_touched_bytes) / (1024.0 * 1024.0)) << ",\n";
    ofs << "    \"peak_gate_leased_mib\": " << (static_cast<double>(mem_res.peak_gate_leased_bytes) / (1024.0 * 1024.0)) << ",\n";
    ofs << "    \"gate_total_grants\": " << mem_res.gate_total_grants << ",\n";
    ofs << "    \"gate_fast_skips\": " << mem_res.gate_fast_skips << ",\n";
    ofs << "    \"child_peak_ws_mib\": " << (static_cast<double>(mem_res.child_peak_ws_bytes) / (1024.0 * 1024.0)) << ",\n";
    ofs << "    \"job_peak_process_mem_mib\": " << (static_cast<double>(mem_res.job_peak_process_mem_bytes) / (1024.0 * 1024.0)) << ",\n";
    ofs << "    \"job_peak_job_mem_mib\": " << (static_cast<double>(mem_res.job_peak_job_mem_bytes) / (1024.0 * 1024.0)) << ",\n";
    ofs << "    \"checksum_match\": " << ((mem_res.checksum == mem_res.expected_checksum) ? "true" : "false") << ",\n";
    ofs << "    \"elapsed_ms\": " << mem_res.elapsed_ms << ",\n";
    ofs << "    \"exit_code\": " << mem_res.exit_code << ",\n";
    ofs << "    \"pass\": " << (mem_res.pass ? "true" : "false") << "\n";
    ofs << "  }\n";
    ofs << "}\n";
    return !ofs.fail();
}

} // namespace

int main(int argc, char** argv) {
    bool child_cpu = false;
    bool child_mem = false;
    uint32_t tasks = 64u;
    uint32_t chunk_mb = 4u;
    uint32_t budget_mb = 32u;
    uint32_t job_mem_mb = 128u;
    uint32_t workers = 8u;
    uint32_t hold_ms = 2u;
    std::string out_json;

    for (int i = 1; i < argc; ++i) {
        const char* a = argv[i];
        if (std::strcmp(a, "--child-cpu") == 0) {
            child_cpu = true;
        } else if (std::strcmp(a, "--child-mem") == 0) {
            child_mem = true;
        } else if (std::strcmp(a, "--tasks") == 0 && i + 1 < argc) {
            tasks = static_cast<uint32_t>(std::strtoul(argv[++i], nullptr, 10));
        } else if (std::strcmp(a, "--chunk-mb") == 0 && i + 1 < argc) {
            chunk_mb = static_cast<uint32_t>(std::strtoul(argv[++i], nullptr, 10));
        } else if (std::strcmp(a, "--budget-mb") == 0 && i + 1 < argc) {
            budget_mb = static_cast<uint32_t>(std::strtoul(argv[++i], nullptr, 10));
        } else if (std::strcmp(a, "--job-mem-mb") == 0 && i + 1 < argc) {
            job_mem_mb = static_cast<uint32_t>(std::strtoul(argv[++i], nullptr, 10));
        } else if (std::strcmp(a, "--workers") == 0 && i + 1 < argc) {
            workers = static_cast<uint32_t>(std::strtoul(argv[++i], nullptr, 10));
        } else if (std::strcmp(a, "--hold-ms") == 0 && i + 1 < argc) {
            hold_ms = static_cast<uint32_t>(std::strtoul(argv[++i], nullptr, 10));
        } else if (std::strcmp(a, "--out-json") == 0 && i + 1 < argc) {
            out_json = argv[++i];
        } else {
            std::fprintf(stderr, "Unknown argument: %s\n", a);
            return 2;
        }
    }

    if (child_cpu) {
        return run_child_cpu();
    }
    if (child_mem) {
        return run_child_mem(tasks, chunk_mb, budget_mb, workers, hold_ms);
    }

    const uint32_t total_cpus = query_total_cpus();
    std::printf("=== Sluice Windows Job Object Stress Harness (total_cpus=%u) ===\n", total_cpus);

    struct Spec {
        const char* name;
        const char* mode;
        DWORD cpu_rate;
        DWORD min_rate;
    };
    const Spec specs[] = {
        {"uncapped", "uncapped", 0u, 0u},
        {"hard_cap_75pct", "hard_cap", 7500u, 0u},
        {"hard_cap_50pct", "hard_cap", 5000u, 0u},
        {"hard_cap_25pct", "hard_cap", 2500u, 0u},
        {"hard_cap_12pct", "hard_cap", 1200u, 0u},
#if defined(JOB_OBJECT_CPU_RATE_CONTROL_MIN_MAX_RATE)
        {"min_max_10_25pct", "min_max", 2500u, 1000u},
#endif
    };

    std::vector<CpuCapCase> cpu_cases;
    bool all_ok = true;

    for (const auto& sp : specs) {
        CpuCapCase c;
        c.name = sp.name;
        c.mode = sp.mode;
        c.cpu_rate = sp.cpu_rate;
        c.min_rate = sp.min_rate;
        c.total_cpus = total_cpus;
        c.expected_workers = expected_quota_cpus(total_cpus, sp.cpu_rate);

        HANDLE job = nullptr;
        if (std::strcmp(sp.mode, "uncapped") != 0) {
            job = ::CreateJobObjectW(nullptr, nullptr);
            if (job == nullptr) {
                std::fprintf(stderr, "CreateJobObjectW failed: %lu\n", ::GetLastError());
                all_ok = false;
                continue;
            }
            JOBOBJECT_CPU_RATE_CONTROL_INFORMATION info{};
            if (std::strcmp(sp.mode, "hard_cap") == 0) {
                info.ControlFlags = JOB_OBJECT_CPU_RATE_CONTROL_ENABLE |
                                    JOB_OBJECT_CPU_RATE_CONTROL_HARD_CAP;
                info.CpuRate = sp.cpu_rate;
            }
#if defined(JOB_OBJECT_CPU_RATE_CONTROL_MIN_MAX_RATE)
            else if (std::strcmp(sp.mode, "min_max") == 0) {
                info.ControlFlags = JOB_OBJECT_CPU_RATE_CONTROL_ENABLE |
                                    JOB_OBJECT_CPU_RATE_CONTROL_MIN_MAX_RATE;
#  if defined(__MINGW32__)
                info.CpuRate = (sp.min_rate & 0xFFFFu) | ((sp.cpu_rate & 0xFFFFu) << 16u);
#  else
                info.MinRate = static_cast<WORD>(sp.min_rate);
                info.MaxRate = static_cast<WORD>(sp.cpu_rate);
#  endif
            }
#endif
            if (::SetInformationJobObject(
                    job, JobObjectCpuRateControlInformation, &info, sizeof(info)) == 0) {
                std::fprintf(stderr, "SetInformationJobObject(CPU) failed for %s: %lu\n",
                             sp.name, ::GetLastError());
                ::CloseHandle(job);
                all_ok = false;
                continue;
            }
        }

        const ChildSpawnResult sr = run_child_in_job(job, L"--child-cpu");
        if (job != nullptr) {
            ::CloseHandle(job);
        }
        c.exit_code = sr.exit_code;
        c.elapsed_ms = sr.elapsed_ms;
        c.child_output = sr.stdout_text;
        const std::string w = json_kv(sr.stdout_text, "workers");
        const std::string fl = json_kv(sr.stdout_text, "flags");
        const std::string rt = json_kv(sr.stdout_text, "rate");
        const std::string tk = json_kv(sr.stdout_text, "tasks");
        if (!w.empty()) {
            c.observed_workers = static_cast<uint32_t>(std::strtoul(w.c_str(), nullptr, 10));
        }
        if (!fl.empty()) {
            c.observed_flags = static_cast<DWORD>(std::strtoul(fl.c_str(), nullptr, 16));
        }
        if (!rt.empty()) {
            c.observed_rate = static_cast<DWORD>(std::strtoul(rt.c_str(), nullptr, 10));
        }
        if (!tk.empty()) {
            c.tasks_completed = static_cast<uint64_t>(std::strtoull(tk.c_str(), nullptr, 10));
        }
        c.pass = sr.ok && sr.exit_code == 0u &&
                 c.observed_workers == c.expected_workers &&
                 c.tasks_completed == 256u;
        if (!c.pass) {
            all_ok = false;
        }
        std::printf(
            "[CPU] %-18s expected=%2u observed=%2u flags=0x%02lx rate=%5lu tasks=%llu %.2fms %s\n",
            c.name.c_str(),
            c.expected_workers,
            c.observed_workers,
            static_cast<unsigned long>(c.observed_flags),
            static_cast<unsigned long>(c.observed_rate),
            static_cast<unsigned long long>(c.tasks_completed),
            c.elapsed_ms,
            c.pass ? "PASS" : "FAIL");
        cpu_cases.push_back(std::move(c));
    }

    MemLimitResult mr;
    mr.job_limit_bytes = static_cast<uint64_t>(job_mem_mb) * 1024ULL * 1024ULL;
    mr.gate_budget_bytes = static_cast<uint64_t>(budget_mb) * 1024ULL * 1024ULL;
    mr.gate_fast_reserve_bytes = static_cast<uint64_t>(std::min<uint32_t>(budget_mb / 4u, 16u)) * 1024ULL * 1024ULL;
    mr.tasks = tasks;
    mr.chunk_mb = chunk_mb;
    mr.workers = workers;
    mr.cumulative_touched_bytes = static_cast<uint64_t>(tasks) * static_cast<uint64_t>(chunk_mb) * 1024ULL * 1024ULL;

    HANDLE mem_job = ::CreateJobObjectW(nullptr, nullptr);
    if (mem_job == nullptr) {
        std::fprintf(stderr, "CreateJobObjectW(mem) failed: %lu\n", ::GetLastError());
        return 1;
    }
    JOBOBJECT_EXTENDED_LIMIT_INFORMATION eli{};
    eli.BasicLimitInformation.LimitFlags = JOB_OBJECT_LIMIT_JOB_MEMORY;
    eli.JobMemoryLimit = static_cast<SIZE_T>(mr.job_limit_bytes);
    if (::SetInformationJobObject(
            mem_job, JobObjectExtendedLimitInformation, &eli, sizeof(eli)) == 0) {
        std::fprintf(stderr, "SetInformationJobObject(MEM) failed: %lu\n", ::GetLastError());
        ::CloseHandle(mem_job);
        return 1;
    }

    std::wostringstream mem_args;
    mem_args << L"--child-mem --tasks " << tasks
             << L" --chunk-mb " << chunk_mb
             << L" --budget-mb " << budget_mb
             << L" --workers " << workers
             << L" --hold-ms " << hold_ms;

    const ChildSpawnResult msr = run_child_in_job(mem_job, mem_args.str());
    ::CloseHandle(mem_job);

    mr.exit_code = msr.exit_code;
    mr.elapsed_ms = msr.elapsed_ms;
    mr.child_output = msr.stdout_text;
    mr.job_peak_process_mem_bytes = msr.job_peak_process_mem;
    mr.job_peak_job_mem_bytes = msr.job_peak_job_mem;

    const auto parse_u64 = [&](const char* k) -> uint64_t {
        const std::string s = json_kv(msr.stdout_text, k);
        return s.empty() ? 0u : static_cast<uint64_t>(std::strtoull(s.c_str(), nullptr, 10));
    };
    mr.peak_gate_leased_bytes = parse_u64("peak_leased");
    mr.gate_total_grants = parse_u64("grants");
    mr.gate_fast_skips = parse_u64("fast_skips");
    mr.child_peak_ws_bytes = parse_u64("peak_ws");
    mr.checksum = parse_u64("checksum");
    mr.expected_checksum = parse_u64("expected");

    mr.pass = msr.ok && msr.exit_code == 0u &&
              mr.gate_total_grants == tasks &&
              mr.peak_gate_leased_bytes <= mr.gate_budget_bytes &&
              mr.job_peak_job_mem_bytes > 0u &&
              mr.job_peak_job_mem_bytes <= mr.job_limit_bytes &&
              mr.checksum == mr.expected_checksum &&
              mr.expected_checksum > 0u;
    if (!mr.pass) {
        all_ok = false;
    }

    std::printf(
        "[MEM] job_limit=%.1f MiB gate_budget=%.1f MiB cumulative=%.1f MiB "
        "peak_leased=%.1f MiB child_peak_ws=%.1f MiB peak_job_mem=%.1f MiB "
        "grants=%llu fast_skips=%llu %.2fms %s\n",
        static_cast<double>(mr.job_limit_bytes) / (1024.0 * 1024.0),
        static_cast<double>(mr.gate_budget_bytes) / (1024.0 * 1024.0),
        static_cast<double>(mr.cumulative_touched_bytes) / (1024.0 * 1024.0),
        static_cast<double>(mr.peak_gate_leased_bytes) / (1024.0 * 1024.0),
        static_cast<double>(mr.child_peak_ws_bytes) / (1024.0 * 1024.0),
        static_cast<double>(mr.job_peak_job_mem_bytes) / (1024.0 * 1024.0),
        static_cast<unsigned long long>(mr.gate_total_grants),
        static_cast<unsigned long long>(mr.gate_fast_skips),
        mr.elapsed_ms,
        mr.pass ? "PASS" : "FAIL");

    if (!out_json.empty()) {
        if (!write_json(out_json, total_cpus, cpu_cases, mr)) {
            return 1;
        }
    }

    return all_ok ? 0 : 1;
}

#endif /* _WIN32 */
