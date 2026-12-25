#include "core/cgroup_topology.h"

#include <algorithm>
#include <cstdint>

#if defined(_WIN32)

#ifndef WIN32_LEAN_AND_MEAN
#define WIN32_LEAN_AND_MEAN
#endif
#ifndef NOMINMAX
#define NOMINMAX
#endif
#include <windows.h>

namespace sluice {
namespace core {

namespace {

uint32_t popcount_mask(DWORD_PTR mask) noexcept {
    uint32_t count = 0u;
    while (mask != 0u) {
        mask &= (mask - 1u);
        ++count;
    }
    return count;
}

uint32_t query_total_cpus() noexcept {
    const DWORD active = ::GetActiveProcessorCount(ALL_PROCESSOR_GROUPS);
    if (active > 0u) {
        return static_cast<uint32_t>(active);
    }
    SYSTEM_INFO si{};
    ::GetSystemInfo(&si);
    return (si.dwNumberOfProcessors > 0u) ? static_cast<uint32_t>(si.dwNumberOfProcessors) : 1u;
}

uint32_t query_affinity_cpus() noexcept {
    const HANDLE proc = ::GetCurrentProcess();
    USHORT groups[64]{};
    USHORT group_count = static_cast<USHORT>(sizeof(groups) / sizeof(groups[0]));
    if (::GetProcessGroupAffinity(proc, &group_count, groups) != 0 && group_count > 0u) {
        if (group_count == 1u) {
            DWORD_PTR proc_mask = 0u;
            DWORD_PTR sys_mask = 0u;
            if (::GetProcessAffinityMask(proc, &proc_mask, &sys_mask) != 0 && proc_mask != 0u) {
                const uint32_t proc_cnt = popcount_mask(proc_mask);
                if (proc_cnt > 0u) {
                    return proc_cnt;
                }
            }
            const DWORD active = ::GetActiveProcessorCount(groups[0]);
            if (active > 0u) {
                return static_cast<uint32_t>(active);
            }
        } else {
            uint64_t sum = 0u;
            for (USHORT i = 0u; i < group_count; ++i) {
                sum += static_cast<uint64_t>(::GetActiveProcessorCount(groups[i]));
            }
            if (sum > 0u) {
                return static_cast<uint32_t>(std::min<uint64_t>(sum, UINT32_MAX));
            }
        }
    }

    DWORD_PTR proc_mask = 0u;
    DWORD_PTR sys_mask = 0u;
    if (::GetProcessAffinityMask(proc, &proc_mask, &sys_mask) != 0 && proc_mask != 0u) {
        const uint32_t proc_cnt = popcount_mask(proc_mask);
        if (proc_cnt > 0u) {
            return proc_cnt;
        }
    }
    return query_total_cpus();
}

} // namespace

CgroupTopologyResult detect_concurrency(const char* /*proc_root*/,
                                        const char* /*cgroup_fs_root*/,
                                        uint32_t affinity_override) noexcept {
    CgroupTopologyResult res;
    res.affinity_cpus = (affinity_override > 0u) ? affinity_override : query_affinity_cpus();
    res.effective_cpus = std::max<uint32_t>(1u, res.affinity_cpus);

    /*
     * Query the immediate enclosing Job Object CPU rate control.
     * Supports HARD_CAP (CpuRate) and MIN_MAX_RATE (MaxRate); WEIGHT_BASED is not a hard cap.
     * Limitation: Win32 does not expose ancestor budgets in nested Job hierarchies; hosts
     * running under nested Job caps can explicitly set slc_engine_options_t::compute_threads.
     */
    JOBOBJECT_CPU_RATE_CONTROL_INFORMATION info{};
    if (::QueryInformationJobObject(
            nullptr,
            JobObjectCpuRateControlInformation,
            &info,
            sizeof(info),
            nullptr) != 0) {
        DWORD effective_rate = 0u;
        if ((info.ControlFlags & JOB_OBJECT_CPU_RATE_CONTROL_ENABLE) != 0u) {
            if ((info.ControlFlags & JOB_OBJECT_CPU_RATE_CONTROL_HARD_CAP) != 0u) {
                effective_rate = info.CpuRate;
            }
#if defined(JOB_OBJECT_CPU_RATE_CONTROL_MIN_MAX_RATE)
            else if ((info.ControlFlags & JOB_OBJECT_CPU_RATE_CONTROL_MIN_MAX_RATE) != 0u) {
#  if defined(__MINGW32__)
                // MinGW-w64 winnt.h omits the { WORD MinRate; WORD MaxRate; } union arm;
                // MaxRate occupies the upper 16 bits of the 32-bit rate union on little-endian Windows.
                static_assert(sizeof(info.CpuRate) == sizeof(DWORD) && sizeof(DWORD) == 4u,
                              "unexpected JOBOBJECT_CPU_RATE_CONTROL_INFORMATION rate size");
                effective_rate = (info.CpuRate >> 16u) & 0xFFFFu;
#  else
                effective_rate = static_cast<DWORD>(info.MaxRate);
#  endif
            }
#endif
        }
        if (effective_rate > 0u) {
            const uint32_t total = std::max<uint32_t>(1u, query_total_cpus());
            const uint64_t scaled =
                (static_cast<uint64_t>(total) * static_cast<uint64_t>(effective_rate) + 9999u) /
                10000u;
            const uint32_t quota_cpus = static_cast<uint32_t>(
                std::max<uint64_t>(1u, std::min<uint64_t>(scaled, UINT32_MAX)));
            res.cgroup_limited = true;
            res.cgroup_quota_cpus = quota_cpus;
            res.effective_cpus = std::max<uint32_t>(1u, std::min(res.affinity_cpus, quota_cpus));
        }
    }
    return res;
}

} // namespace core
} // namespace sluice

#else /* !defined(_WIN32) */

#include <cctype>
#include <cerrno>
#include <cstdio>
#include <cstdlib>
#include <cstring>
#include <sched.h>
#include <unistd.h>

namespace sluice {
namespace core {

namespace {

constexpr size_t kPathBufSize = 4096;
constexpr size_t kCgroupFileBufSize = 8192;
constexpr size_t kSmallFileBufSize = 256;

uint32_t query_affinity_cpus() noexcept {
#if defined(__linux__)
    /* Probe dynamically sized cpu_set_t so hosts with >1024 logical CPUs
     * (where fixed sizeof(cpu_set_t)==128 returns EINVAL) are counted accurately. */
    for (size_t ncpus = 1024u; ncpus <= 65536u; ncpus *= 2u) {
        cpu_set_t* set = CPU_ALLOC(ncpus);
        if (set == nullptr) {
            break;
        }
        const size_t sz = CPU_ALLOC_SIZE(ncpus);
        CPU_ZERO_S(sz, set);
        if (::sched_getaffinity(0, sz, set) == 0) {
            const int cnt = CPU_COUNT_S(sz, set);
            CPU_FREE(set);
            if (cnt > 0) {
                return static_cast<uint32_t>(cnt);
            }
            break;
        }
        const int err = errno;
        CPU_FREE(set);
        if (err != EINVAL) {
            break;
        }
    }
#endif
    long online = ::sysconf(_SC_NPROCESSORS_ONLN);
    return (online > 0) ? static_cast<uint32_t>(online) : 1u;
}

bool read_small_file(const char* path, char* out, size_t cap, size_t& out_len) noexcept {
    out_len = 0;
    if (path == nullptr || out == nullptr || cap == 0) {
        return false;
    }
    FILE* f = ::fopen(path, "r");
    if (f == nullptr) {
        return false;
    }
    size_t total = 0;
    while (total + 1 < cap) {
        size_t n = ::fread(out + total, 1, cap - 1 - total, f);
        if (n == 0) {
            break;
        }
        total += n;
    }
    bool truncated = false;
    if (total + 1 >= cap) {
        char extra = 0;
        if (::fread(&extra, 1, 1, f) != 0) {
            truncated = true;
        }
    }
    const bool read_err = (::ferror(f) != 0);
    (void)::fclose(f);
    if (read_err || truncated) {
        out[0] = '\0';
        return false;
    }
    out[total] = '\0';
    out_len = total;
    return true;
}

void trim_span(const char* s, size_t len, const char*& out_b, size_t& out_len) noexcept {
    size_t b = 0;
    while (b < len && std::isspace(static_cast<unsigned char>(s[b]))) {
        ++b;
    }
    size_t e = len;
    while (e > b && std::isspace(static_cast<unsigned char>(s[e - 1]))) {
        --e;
    }
    out_b = s + b;
    out_len = e - b;
}

bool span_equals(const char* a, size_t a_len, const char* b) noexcept {
    const size_t b_len = std::strlen(b);
    return a_len == b_len && (a_len == 0 || std::memcmp(a, b, a_len) == 0);
}

bool copy_span(const char* src, size_t len, char* dst, size_t dst_cap) noexcept {
    if (len >= dst_cap) {
        return false;
    }
    if (len > 0) {
        std::memcpy(dst, src, len);
    }
    dst[len] = '\0';
    return true;
}

bool join_path(const char* base, const char* rel, size_t rel_len,
               char* out, size_t out_cap) noexcept {
    const size_t base_len = std::strlen(base);
    if (rel_len == 0 || (rel_len == 1 && rel[0] == '/')) {
        return copy_span(base, base_len, out, out_cap);
    }
    if (base_len == 0) {
        return copy_span(rel, rel_len, out, out_cap);
    }
    const bool base_slash = (base[base_len - 1] == '/');
    const bool rel_slash = (rel[0] == '/');
    size_t pos = 0;
    if (base_len >= out_cap) {
        return false;
    }
    std::memcpy(out, base, base_len);
    pos = base_len;
    if (base_slash && rel_slash) {
        ++rel;
        --rel_len;
    } else if (!base_slash && !rel_slash) {
        if (pos + 1 >= out_cap) {
            return false;
        }
        out[pos++] = '/';
    }
    if (pos + rel_len >= out_cap) {
        return false;
    }
    if (rel_len > 0) {
        std::memcpy(out + pos, rel, rel_len);
    }
    out[pos + rel_len] = '\0';
    return true;
}

bool join_file(const char* dir, const char* filename, char* out, size_t out_cap) noexcept {
    const int n = std::snprintf(out, out_cap, "%s/%s", dir, filename);
    return n > 0 && static_cast<size_t>(n) < out_cap;
}

bool step_to_parent(char* rel, size_t& len) noexcept {
    if (len == 0 || (len == 1 && rel[0] == '/')) {
        return false;
    }
    while (len > 1 && rel[len - 1] == '/') {
        --len;
    }
    size_t slash = len;
    while (slash > 0) {
        --slash;
        if (rel[slash] == '/') {
            if (slash == 0) {
                rel[0] = '/';
                rel[1] = '\0';
                len = 1;
            } else {
                rel[slash] = '\0';
                len = slash;
            }
            return true;
        }
    }
    rel[0] = '/';
    rel[1] = '\0';
    len = 1;
    return true;
}

bool parse_u64(const char* s, uint64_t& out) noexcept {
    if (s == nullptr || *s < '0' || *s > '9') {
        return false;
    }
    errno = 0;
    char* end = nullptr;
    unsigned long long val = std::strtoull(s, &end, 10);
    if (errno == ERANGE || end == s || *end != '\0') {
        return false;
    }
    out = static_cast<uint64_t>(val);
    return true;
}

bool parse_i64(const char* s, int64_t& out) noexcept {
    if (s == nullptr) {
        return false;
    }
    const char* p = s;
    if (*p == '-') {
        ++p;
    }
    if (*p < '0' || *p > '9') {
        return false;
    }
    errno = 0;
    char* end = nullptr;
    long long val = std::strtoll(s, &end, 10);
    if (errno == ERANGE || end == s || *end != '\0') {
        return false;
    }
    out = static_cast<int64_t>(val);
    return true;
}

uint32_t ceil_cpu_ratio(uint64_t quota, uint64_t period) noexcept {
    const uint64_t ratio = (quota - 1u) / period + 1u;
    return static_cast<uint32_t>(std::min<uint64_t>(ratio, UINT32_MAX));
}

bool parse_v2_cpu_max(const char* content, size_t len, uint32_t& out_cpus) noexcept {
    const char* b = nullptr;
    size_t tlen = 0;
    trim_span(content, len, b, tlen);
    if (tlen == 0) {
        return false;
    }

    size_t sp = 0;
    while (sp < tlen && b[sp] != ' ' && b[sp] != '\t' && b[sp] != '\r' && b[sp] != '\n') {
        ++sp;
    }
    if (sp == tlen) {
        return false;
    }
    if (span_equals(b, sp, "max")) {
        return false;
    }

    char qbuf[64];
    if (!copy_span(b, sp, qbuf, sizeof(qbuf))) {
        return false;
    }

    const char* pb = nullptr;
    size_t plen = 0;
    trim_span(b + sp + 1, tlen - sp - 1, pb, plen);
    char pbuf[64];
    if (plen == 0 || !copy_span(pb, plen, pbuf, sizeof(pbuf))) {
        return false;
    }

    uint64_t quota = 0;
    uint64_t period = 0;
    if (!parse_u64(qbuf, quota) || !parse_u64(pbuf, period)) {
        return false;
    }
    if (period == 0 || quota == 0) {
        return false;
    }
    out_cpus = ceil_cpu_ratio(quota, period);
    return true;
}

bool parse_v1_cfs(const char* dir, uint32_t& out_cpus) noexcept {
    char quota_path[kPathBufSize];
    char period_path[kPathBufSize];
    if (!join_file(dir, "cpu.cfs_quota_us", quota_path, sizeof(quota_path)) ||
        !join_file(dir, "cpu.cfs_period_us", period_path, sizeof(period_path))) {
        return false;
    }

    char qraw[kSmallFileBufSize];
    char praw[kSmallFileBufSize];
    size_t qlen = 0;
    size_t plen = 0;
    if (!read_small_file(quota_path, qraw, sizeof(qraw), qlen) ||
        !read_small_file(period_path, praw, sizeof(praw), plen)) {
        return false;
    }

    const char* qb = nullptr;
    const char* pb = nullptr;
    size_t qtlen = 0;
    size_t ptlen = 0;
    trim_span(qraw, qlen, qb, qtlen);
    trim_span(praw, plen, pb, ptlen);

    char qbuf[64];
    char pbuf[64];
    if (!copy_span(qb, qtlen, qbuf, sizeof(qbuf)) ||
        !copy_span(pb, ptlen, pbuf, sizeof(pbuf))) {
        return false;
    }

    int64_t quota = 0;
    int64_t period = 0;
    if (!parse_i64(qbuf, quota) || !parse_i64(pbuf, period)) {
        return false;
    }
    if (quota <= 0 || period <= 0) {
        return false;
    }
    out_cpus = ceil_cpu_ratio(static_cast<uint64_t>(quota), static_cast<uint64_t>(period));
    return true;
}

bool has_cpu_controller(const char* ctrls, size_t len) noexcept {
    size_t pos = 0;
    while (pos <= len) {
        size_t comma = pos;
        while (comma < len && ctrls[comma] != ',') {
            ++comma;
        }
        if (span_equals(ctrls + pos, comma - pos, "cpu")) {
            return true;
        }
        if (comma >= len) {
            break;
        }
        pos = comma + 1;
    }
    return false;
}

void scan_v2_ancestors(const char* cg_root, const char* rel_path, size_t rel_len,
                       uint32_t& min_cpus, bool& found_limit) noexcept {
    char cur[kPathBufSize];
    size_t cur_len = 0;
    if (rel_len == 0) {
        cur[0] = '/';
        cur[1] = '\0';
        cur_len = 1;
    } else {
        if (!copy_span(rel_path, rel_len, cur, sizeof(cur))) {
            return;
        }
        cur_len = rel_len;
    }

    for (;;) {
        char dir[kPathBufSize];
        char file[kPathBufSize];
        if (join_path(cg_root, cur, cur_len, dir, sizeof(dir)) &&
            join_file(dir, "cpu.max", file, sizeof(file))) {
            char content[kSmallFileBufSize];
            size_t clen = 0;
            if (read_small_file(file, content, sizeof(content), clen)) {
                uint32_t lvl = 0;
                if (parse_v2_cpu_max(content, clen, lvl)) {
                    min_cpus = found_limit ? std::min(min_cpus, lvl) : lvl;
                    found_limit = true;
                }
            }
        }
        if (!step_to_parent(cur, cur_len)) {
            break;
        }
    }
}

void scan_v1_ancestors(const char* base_root, const char* rel_path, size_t rel_len,
                       uint32_t& min_cpus, bool& found_limit) noexcept {
    char cur[kPathBufSize];
    size_t cur_len = 0;
    if (rel_len == 0) {
        cur[0] = '/';
        cur[1] = '\0';
        cur_len = 1;
    } else {
        if (!copy_span(rel_path, rel_len, cur, sizeof(cur))) {
            return;
        }
        cur_len = rel_len;
    }

    for (;;) {
        char dir[kPathBufSize];
        if (join_path(base_root, cur, cur_len, dir, sizeof(dir))) {
            uint32_t lvl = 0;
            if (parse_v1_cfs(dir, lvl)) {
                min_cpus = found_limit ? std::min(min_cpus, lvl) : lvl;
                found_limit = true;
            }
        }
        if (!step_to_parent(cur, cur_len)) {
            break;
        }
    }
}

} // namespace

CgroupTopologyResult detect_concurrency(const char* proc_root,
                                        const char* cgroup_fs_root,
                                        uint32_t affinity_override) noexcept {
    CgroupTopologyResult res;
    res.affinity_cpus = (affinity_override > 0) ? affinity_override : query_affinity_cpus();
    res.effective_cpus = std::max<uint32_t>(1u, res.affinity_cpus);

    if (proc_root == nullptr || cgroup_fs_root == nullptr) {
        return res;
    }

    char proc_cgroup_path[kPathBufSize];
    if (!join_file(proc_root, "self/cgroup", proc_cgroup_path, sizeof(proc_cgroup_path))) {
        return res;
    }

    FILE* f = ::fopen(proc_cgroup_path, "r");
    if (f == nullptr) {
        return res;
    }

    char v2_rel[kPathBufSize]{};
    size_t v2_rel_len = 0;
    bool has_v2 = false;

    char v1_rel[kPathBufSize]{};
    size_t v1_rel_len = 0;
    char v1_ctrl[256]{};
    bool has_v1 = false;

    /* Stream /proc/self/cgroup line-by-line so files larger than 8 KiB never silently
     * truncate the trailing line into a bogus prefix path; over-long lines are skipped. */
    char line_buf[kCgroupFileBufSize];
    while (::fgets(line_buf, static_cast<int>(sizeof(line_buf)), f) != nullptr) {
        const size_t raw_len = std::strlen(line_buf);
        const bool has_nl = (raw_len > 0 && line_buf[raw_len - 1] == '\n');
        if (!has_nl && raw_len == sizeof(line_buf) - 1) {
            const int next_ch = ::fgetc(f);
            if (next_ch != EOF && next_ch != '\n') {
                int ch = 0;
                while ((ch = ::fgetc(f)) != EOF && ch != '\n') {
                }
                continue;
            }
        }
        const char* line = nullptr;
        size_t line_len = 0;
        trim_span(line_buf, raw_len, line, line_len);

        if (line_len > 0) {
            const char* c1 = static_cast<const char*>(std::memchr(line, ':', line_len));
            if (c1 != nullptr) {
                const size_t c1_off = static_cast<size_t>(c1 - line);
                const char* c2 = static_cast<const char*>(
                    std::memchr(line + c1_off + 1, ':', line_len - c1_off - 1));
                if (c2 != nullptr) {
                    const size_t c2_off = static_cast<size_t>(c2 - line);
                    const char* hid = line;
                    const size_t hid_len = c1_off;
                    const char* ctrls = line + c1_off + 1;
                    const size_t ctrls_len = c2_off - c1_off - 1;
                    const char* path = line + c2_off + 1;
                    const size_t path_len = line_len - c2_off - 1;

                    if (span_equals(hid, hid_len, "0") && ctrls_len == 0) {
                        if (copy_span(path, path_len, v2_rel, sizeof(v2_rel))) {
                            v2_rel_len = path_len;
                            has_v2 = true;
                        }
                    } else if (has_cpu_controller(ctrls, ctrls_len)) {
                        if (copy_span(ctrls, ctrls_len, v1_ctrl, sizeof(v1_ctrl)) &&
                            copy_span(path, path_len, v1_rel, sizeof(v1_rel))) {
                            v1_rel_len = path_len;
                            has_v1 = true;
                        }
                    }
                }
            }
        }
    }
    const bool cgroup_read_err = (::ferror(f) != 0);
    (void)::fclose(f);
    if (cgroup_read_err) {
        return res;
    }

    uint32_t min_cpus = 0;
    bool found_limit = false;

    if (has_v2) {
        scan_v2_ancestors(cgroup_fs_root, v2_rel, v2_rel_len, min_cpus, found_limit);
    }

    if (!found_limit && has_v1) {
        char base_dir[kPathBufSize];
        if (join_file(cgroup_fs_root, v1_ctrl, base_dir, sizeof(base_dir))) {
            scan_v1_ancestors(base_dir, v1_rel, v1_rel_len, min_cpus, found_limit);
        }
        if (!found_limit && std::strcmp(v1_ctrl, "cpu") != 0) {
            if (join_file(cgroup_fs_root, "cpu", base_dir, sizeof(base_dir))) {
                scan_v1_ancestors(base_dir, v1_rel, v1_rel_len, min_cpus, found_limit);
            }
        }
        if (!found_limit && std::strcmp(v1_ctrl, "cpu,cpuacct") != 0) {
            if (join_file(cgroup_fs_root, "cpu,cpuacct", base_dir, sizeof(base_dir))) {
                scan_v1_ancestors(base_dir, v1_rel, v1_rel_len, min_cpus, found_limit);
            }
        }
        if (!found_limit) {
            scan_v1_ancestors(cgroup_fs_root, v1_rel, v1_rel_len, min_cpus, found_limit);
        }
    }

    if (found_limit) {
        res.cgroup_limited = true;
        res.cgroup_quota_cpus = min_cpus;
        res.effective_cpus = std::max<uint32_t>(1u, std::min(res.affinity_cpus, min_cpus));
    }
    return res;
}

} // namespace core
} // namespace sluice

#endif /* defined(_WIN32) */
