#ifndef SLUICE_MICRO_CGROUP_H
#define SLUICE_MICRO_CGROUP_H

#include <algorithm>
#include <cstdint>

#if defined(_WIN32)
#  ifndef WIN32_LEAN_AND_MEAN
#    define WIN32_LEAN_AND_MEAN
#  endif
#  ifndef NOMINMAX
#    define NOMINMAX
#  endif
#  include <windows.h>
#else
#  include <cctype>
#  include <cerrno>
#  include <cstdio>
#  include <cstdlib>
#  include <cstring>
#  include <sched.h>
#  include <unistd.h>
#endif

namespace sluice {
namespace micro {
namespace detail {

struct MicroCgroupResult {
    uint32_t affinity_cpus = 1u;
    uint32_t cgroup_quota_cpus = 0u;
    uint32_t effective_cpus = 1u;
    bool cgroup_limited = false;
};

#if defined(_WIN32)

inline uint32_t micro_win_popcount_mask(DWORD_PTR mask) noexcept {
    uint32_t count = 0u;
    while (mask != 0u) {
        mask &= (mask - 1u);
        ++count;
    }
    return count;
}

inline uint32_t micro_win_total_cpus() noexcept {
    const DWORD active = ::GetActiveProcessorCount(ALL_PROCESSOR_GROUPS);
    if (active > 0u) {
        return static_cast<uint32_t>(active);
    }
    SYSTEM_INFO si{};
    ::GetSystemInfo(&si);
    return (si.dwNumberOfProcessors > 0u) ? static_cast<uint32_t>(si.dwNumberOfProcessors) : 1u;
}

inline uint32_t micro_win_affinity_cpus() noexcept {
    const HANDLE proc = ::GetCurrentProcess();
    USHORT groups[64]{};
    USHORT group_count = static_cast<USHORT>(sizeof(groups) / sizeof(groups[0]));
    if (::GetProcessGroupAffinity(proc, &group_count, groups) != 0 && group_count > 0u) {
        if (group_count == 1u) {
            DWORD_PTR proc_mask = 0u;
            DWORD_PTR sys_mask = 0u;
            if (::GetProcessAffinityMask(proc, &proc_mask, &sys_mask) != 0 && proc_mask != 0u) {
                const uint32_t cnt = micro_win_popcount_mask(proc_mask);
                if (cnt > 0u) {
                    return cnt;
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
        const uint32_t cnt = micro_win_popcount_mask(proc_mask);
        if (cnt > 0u) {
            return cnt;
        }
    }
    return micro_win_total_cpus();
}

inline MicroCgroupResult micro_detect_cgroup_cpus(
    const char* /*proc_root*/ = "/proc",
    const char* /*cgroup_fs_root*/ = "/sys/fs/cgroup",
    uint32_t affinity_override = 0u) noexcept {
    MicroCgroupResult res;
    res.affinity_cpus = (affinity_override > 0u) ? affinity_override : micro_win_affinity_cpus();
    res.effective_cpus = std::max<uint32_t>(1u, res.affinity_cpus);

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
                effective_rate = (info.CpuRate >> 16u) & 0xFFFFu;
#  else
                effective_rate = static_cast<DWORD>(info.MaxRate);
#  endif
            }
#endif
        }
        if (effective_rate > 0u) {
            const uint32_t total = std::max<uint32_t>(1u, micro_win_total_cpus());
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

#else // POSIX

namespace cg_detail {

inline constexpr std::size_t kPathBufSize = 4096u;
inline constexpr std::size_t kLineBufSize = 8192u;
inline constexpr std::size_t kSmallBufSize = 256u;

inline uint32_t query_affinity_cpus() noexcept {
#if defined(__linux__)
#  if defined(CPU_ALLOC) && defined(CPU_ALLOC_SIZE) && defined(CPU_COUNT_S) && defined(CPU_FREE)
    for (std::size_t ncpus = 1024u; ncpus <= 65536u; ncpus *= 2u) {
        cpu_set_t* set = CPU_ALLOC(ncpus);
        if (set == nullptr) {
            break;
        }
        const std::size_t sz = CPU_ALLOC_SIZE(ncpus);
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
#  else
    cpu_set_t set;
    CPU_ZERO(&set);
    if (::sched_getaffinity(0, sizeof(set), &set) == 0) {
        const int cnt = CPU_COUNT(&set);
        if (cnt > 0) {
            return static_cast<uint32_t>(cnt);
        }
    }
#  endif
#endif
    const long online = ::sysconf(_SC_NPROCESSORS_ONLN);
    return (online > 0) ? static_cast<uint32_t>(online) : 1u;
}

inline bool read_small_file(const char* path, char* out, std::size_t cap, std::size_t& out_len) noexcept {
    out_len = 0u;
    if (path == nullptr || out == nullptr || cap == 0u) {
        return false;
    }
    FILE* f = ::fopen(path, "r");
    if (f == nullptr) {
        return false;
    }
    std::size_t total = 0u;
    while (total + 1u < cap) {
        const std::size_t n = ::fread(out + total, 1u, cap - 1u - total, f);
        if (n == 0u) {
            break;
        }
        total += n;
    }
    bool truncated = false;
    if (total + 1u >= cap) {
        char extra = 0;
        if (::fread(&extra, 1u, 1u, f) != 0u) {
            truncated = true;
        }
    }
    const bool err = (::ferror(f) != 0);
    (void)::fclose(f);
    if (err || truncated) {
        out[0] = '\0';
        return false;
    }
    out[total] = '\0';
    out_len = total;
    return true;
}

inline void trim_span(const char* s, std::size_t len, const char*& out_b, std::size_t& out_len) noexcept {
    std::size_t b = 0u;
    while (b < len && std::isspace(static_cast<unsigned char>(s[b]))) {
        ++b;
    }
    std::size_t e = len;
    while (e > b && std::isspace(static_cast<unsigned char>(s[e - 1u]))) {
        --e;
    }
    out_b = s + b;
    out_len = e - b;
}

inline bool span_equals(const char* a, std::size_t a_len, const char* b) noexcept {
    const std::size_t b_len = std::strlen(b);
    return a_len == b_len && (a_len == 0u || std::memcmp(a, b, a_len) == 0);
}

inline bool copy_span(const char* src, std::size_t len, char* dst, std::size_t dst_cap) noexcept {
    if (len >= dst_cap) {
        return false;
    }
    if (len > 0u) {
        std::memcpy(dst, src, len);
    }
    dst[len] = '\0';
    return true;
}

inline bool join_path(const char* base, const char* rel, std::size_t rel_len,
                      char* out, std::size_t out_cap) noexcept {
    const std::size_t base_len = std::strlen(base);
    if (rel_len == 0u || (rel_len == 1u && rel[0] == '/')) {
        return copy_span(base, base_len, out, out_cap);
    }
    if (base_len == 0u) {
        return copy_span(rel, rel_len, out, out_cap);
    }
    const bool base_slash = (base[base_len - 1u] == '/');
    const bool rel_slash = (rel[0] == '/');
    if (base_len >= out_cap) {
        return false;
    }
    std::memcpy(out, base, base_len);
    std::size_t pos = base_len;
    if (base_slash && rel_slash) {
        ++rel;
        --rel_len;
    } else if (!base_slash && !rel_slash) {
        if (pos + 1u >= out_cap) {
            return false;
        }
        out[pos++] = '/';
    }
    if (pos + rel_len >= out_cap) {
        return false;
    }
    if (rel_len > 0u) {
        std::memcpy(out + pos, rel, rel_len);
    }
    out[pos + rel_len] = '\0';
    return true;
}

inline bool join_file(const char* dir, const char* filename, char* out, std::size_t out_cap) noexcept {
    const int n = std::snprintf(out, out_cap, "%s/%s", dir, filename);
    return n > 0 && static_cast<std::size_t>(n) < out_cap;
}

inline bool step_to_parent(char* rel, std::size_t& len) noexcept {
    if (len == 0u || (len == 1u && rel[0] == '/')) {
        return false;
    }
    while (len > 1u && rel[len - 1u] == '/') {
        --len;
    }
    std::size_t slash = len;
    while (slash > 0u) {
        --slash;
        if (rel[slash] == '/') {
            if (slash == 0u) {
                rel[0] = '/';
                rel[1] = '\0';
                len = 1u;
            } else {
                rel[slash] = '\0';
                len = slash;
            }
            return true;
        }
    }
    rel[0] = '/';
    rel[1] = '\0';
    len = 1u;
    return true;
}

inline bool parse_u64(const char* s, uint64_t& out) noexcept {
    if (s == nullptr || *s < '0' || *s > '9') {
        return false;
    }
    errno = 0;
    char* end = nullptr;
    const unsigned long long val = std::strtoull(s, &end, 10);
    if (errno == ERANGE || end == s || *end != '\0') {
        return false;
    }
    out = static_cast<uint64_t>(val);
    return true;
}

inline bool parse_i64(const char* s, int64_t& out) noexcept {
    if (s == nullptr) {
        return false;
    }
    const char* p = (*s == '-') ? (s + 1) : s;
    if (*p < '0' || *p > '9') {
        return false;
    }
    errno = 0;
    char* end = nullptr;
    const long long val = std::strtoll(s, &end, 10);
    if (errno == ERANGE || end == s || *end != '\0') {
        return false;
    }
    out = static_cast<int64_t>(val);
    return true;
}

inline uint32_t ceil_cpu_ratio(uint64_t quota, uint64_t period) noexcept {
    const uint64_t ratio = (quota - 1u) / period + 1u;
    return static_cast<uint32_t>(std::min<uint64_t>(ratio, UINT32_MAX));
}

inline bool parse_v2_cpu_max(const char* content, std::size_t len, uint32_t& out_cpus) noexcept {
    const char* b = nullptr;
    std::size_t tlen = 0u;
    trim_span(content, len, b, tlen);
    if (tlen == 0u) {
        return false;
    }
    std::size_t sp = 0u;
    while (sp < tlen && b[sp] != ' ' && b[sp] != '\t' && b[sp] != '\r' && b[sp] != '\n') {
        ++sp;
    }
    if (sp == tlen || span_equals(b, sp, "max")) {
        return false;
    }
    char qbuf[64]{};
    if (!copy_span(b, sp, qbuf, sizeof(qbuf))) {
        return false;
    }
    const char* pb = nullptr;
    std::size_t plen = 0u;
    trim_span(b + sp + 1u, tlen - sp - 1u, pb, plen);
    char pbuf[64]{};
    if (plen == 0u || !copy_span(pb, plen, pbuf, sizeof(pbuf))) {
        return false;
    }
    uint64_t quota = 0u;
    uint64_t period = 0u;
    if (!parse_u64(qbuf, quota) || !parse_u64(pbuf, period) || quota == 0u || period == 0u) {
        return false;
    }
    out_cpus = ceil_cpu_ratio(quota, period);
    return true;
}

inline bool parse_v1_cfs(const char* dir, uint32_t& out_cpus) noexcept {
    char quota_path[kPathBufSize]{};
    char period_path[kPathBufSize]{};
    if (!join_file(dir, "cpu.cfs_quota_us", quota_path, sizeof(quota_path)) ||
        !join_file(dir, "cpu.cfs_period_us", period_path, sizeof(period_path))) {
        return false;
    }
    char qraw[kSmallBufSize]{};
    char praw[kSmallBufSize]{};
    std::size_t qlen = 0u;
    std::size_t plen = 0u;
    if (!read_small_file(quota_path, qraw, sizeof(qraw), qlen) ||
        !read_small_file(period_path, praw, sizeof(praw), plen)) {
        return false;
    }
    const char* qb = nullptr;
    const char* pb = nullptr;
    std::size_t qtlen = 0u;
    std::size_t ptlen = 0u;
    trim_span(qraw, qlen, qb, qtlen);
    trim_span(praw, plen, pb, ptlen);
    char qbuf[64]{};
    char pbuf[64]{};
    if (!copy_span(qb, qtlen, qbuf, sizeof(qbuf)) ||
        !copy_span(pb, ptlen, pbuf, sizeof(pbuf))) {
        return false;
    }
    int64_t quota = 0;
    int64_t period = 0;
    if (!parse_i64(qbuf, quota) || !parse_i64(pbuf, period) || quota <= 0 || period <= 0) {
        return false;
    }
    out_cpus = ceil_cpu_ratio(static_cast<uint64_t>(quota), static_cast<uint64_t>(period));
    return true;
}

inline bool has_cpu_controller(const char* ctrls, std::size_t len) noexcept {
    std::size_t pos = 0u;
    while (pos <= len) {
        std::size_t comma = pos;
        while (comma < len && ctrls[comma] != ',') {
            ++comma;
        }
        if (span_equals(ctrls + pos, comma - pos, "cpu")) {
            return true;
        }
        if (comma >= len) {
            break;
        }
        pos = comma + 1u;
    }
    return false;
}

inline void scan_v2_ancestors(const char* cg_root, const char* rel_path, std::size_t rel_len,
                              uint32_t& min_cpus, bool& found_limit) noexcept {
    char cur[kPathBufSize]{};
    std::size_t cur_len = 0u;
    if (rel_len == 0u) {
        cur[0] = '/';
        cur[1] = '\0';
        cur_len = 1u;
    } else {
        if (!copy_span(rel_path, rel_len, cur, sizeof(cur))) {
            return;
        }
        cur_len = rel_len;
    }
    for (;;) {
        char dir[kPathBufSize]{};
        char file[kPathBufSize]{};
        if (join_path(cg_root, cur, cur_len, dir, sizeof(dir)) &&
            join_file(dir, "cpu.max", file, sizeof(file))) {
            char content[kSmallBufSize]{};
            std::size_t clen = 0u;
            if (read_small_file(file, content, sizeof(content), clen)) {
                uint32_t lvl = 0u;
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

inline void scan_v1_ancestors(const char* base_root, const char* rel_path, std::size_t rel_len,
                              uint32_t& min_cpus, bool& found_limit) noexcept {
    char cur[kPathBufSize]{};
    std::size_t cur_len = 0u;
    if (rel_len == 0u) {
        cur[0] = '/';
        cur[1] = '\0';
        cur_len = 1u;
    } else {
        if (!copy_span(rel_path, rel_len, cur, sizeof(cur))) {
            return;
        }
        cur_len = rel_len;
    }
    for (;;) {
        char dir[kPathBufSize]{};
        if (join_path(base_root, cur, cur_len, dir, sizeof(dir))) {
            uint32_t lvl = 0u;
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

} // namespace cg_detail

inline MicroCgroupResult micro_detect_cgroup_cpus(
    const char* proc_root = "/proc",
    const char* cgroup_fs_root = "/sys/fs/cgroup",
    uint32_t affinity_override = 0u) noexcept {
    MicroCgroupResult res;
    res.affinity_cpus =
        (affinity_override > 0u) ? affinity_override : cg_detail::query_affinity_cpus();
    res.effective_cpus = std::max<uint32_t>(1u, res.affinity_cpus);

    if (proc_root == nullptr || cgroup_fs_root == nullptr) {
        return res;
    }
    char proc_cgroup_path[cg_detail::kPathBufSize]{};
    if (!cg_detail::join_file(proc_root, "self/cgroup", proc_cgroup_path, sizeof(proc_cgroup_path))) {
        return res;
    }
    FILE* f = ::fopen(proc_cgroup_path, "r");
    if (f == nullptr) {
        return res;
    }

    char v2_rel[cg_detail::kPathBufSize]{};
    std::size_t v2_rel_len = 0u;
    bool has_v2 = false;

    char v1_rel[cg_detail::kPathBufSize]{};
    std::size_t v1_rel_len = 0u;
    char v1_ctrl[256]{};
    bool has_v1 = false;

    char line_buf[cg_detail::kLineBufSize]{};
    while (::fgets(line_buf, static_cast<int>(sizeof(line_buf)), f) != nullptr) {
        const std::size_t raw_len = std::strlen(line_buf);
        const bool has_nl = (raw_len > 0u && line_buf[raw_len - 1u] == '\n');
        if (!has_nl && raw_len == sizeof(line_buf) - 1u) {
            const int next_ch = ::fgetc(f);
            if (next_ch != EOF && next_ch != '\n') {
                int ch = 0;
                while ((ch = ::fgetc(f)) != EOF && ch != '\n') {
                }
                continue;
            }
        }
        const char* line = nullptr;
        std::size_t line_len = 0u;
        cg_detail::trim_span(line_buf, raw_len, line, line_len);
        if (line_len == 0u) {
            continue;
        }
        const char* c1 = static_cast<const char*>(std::memchr(line, ':', line_len));
        if (c1 == nullptr) {
            continue;
        }
        const std::size_t c1_off = static_cast<std::size_t>(c1 - line);
        const char* c2 = static_cast<const char*>(
            std::memchr(line + c1_off + 1u, ':', line_len - c1_off - 1u));
        if (c2 == nullptr) {
            continue;
        }
        const std::size_t c2_off = static_cast<std::size_t>(c2 - line);
        const char* hid = line;
        const std::size_t hid_len = c1_off;
        const char* ctrls = line + c1_off + 1u;
        const std::size_t ctrls_len = c2_off - c1_off - 1u;
        const char* path = line + c2_off + 1u;
        const std::size_t path_len = line_len - c2_off - 1u;

        if (cg_detail::span_equals(hid, hid_len, "0") && ctrls_len == 0u) {
            if (cg_detail::copy_span(path, path_len, v2_rel, sizeof(v2_rel))) {
                v2_rel_len = path_len;
                has_v2 = true;
            }
        } else if (cg_detail::has_cpu_controller(ctrls, ctrls_len)) {
            if (cg_detail::copy_span(ctrls, ctrls_len, v1_ctrl, sizeof(v1_ctrl)) &&
                cg_detail::copy_span(path, path_len, v1_rel, sizeof(v1_rel))) {
                v1_rel_len = path_len;
                has_v1 = true;
            }
        }
    }
    const bool read_err = (::ferror(f) != 0);
    (void)::fclose(f);
    if (read_err) {
        return res;
    }

    uint32_t min_cpus = 0u;
    bool found_limit = false;

    if (has_v2) {
        cg_detail::scan_v2_ancestors(cgroup_fs_root, v2_rel, v2_rel_len, min_cpus, found_limit);
    }
    if (!found_limit && has_v1) {
        char base_dir[cg_detail::kPathBufSize]{};
        if (cg_detail::join_file(cgroup_fs_root, v1_ctrl, base_dir, sizeof(base_dir))) {
            cg_detail::scan_v1_ancestors(base_dir, v1_rel, v1_rel_len, min_cpus, found_limit);
        }
        if (!found_limit && std::strcmp(v1_ctrl, "cpu") != 0) {
            if (cg_detail::join_file(cgroup_fs_root, "cpu", base_dir, sizeof(base_dir))) {
                cg_detail::scan_v1_ancestors(base_dir, v1_rel, v1_rel_len, min_cpus, found_limit);
            }
        }
        if (!found_limit && std::strcmp(v1_ctrl, "cpu,cpuacct") != 0) {
            if (cg_detail::join_file(cgroup_fs_root, "cpu,cpuacct", base_dir, sizeof(base_dir))) {
                cg_detail::scan_v1_ancestors(base_dir, v1_rel, v1_rel_len, min_cpus, found_limit);
            }
        }
        if (!found_limit) {
            cg_detail::scan_v1_ancestors(cgroup_fs_root, v1_rel, v1_rel_len, min_cpus, found_limit);
        }
    }

    if (found_limit) {
        res.cgroup_limited = true;
        res.cgroup_quota_cpus = min_cpus;
        res.effective_cpus = std::max<uint32_t>(1u, std::min(res.affinity_cpus, min_cpus));
    }
    return res;
}

#endif // defined(_WIN32)

} // namespace detail
} // namespace micro
} // namespace sluice

#endif // SLUICE_MICRO_CGROUP_H
