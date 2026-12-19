#include "core/cgroup_topology.h"
#include "fuzz_harness.h"

#include <algorithm>
#include <cstdint>
#include <cstdio>
#include <cstdlib>
#include <cstring>
#include <string>
#include <vector>

#if defined(_WIN32)
#ifndef WIN32_LEAN_AND_MEAN
#define WIN32_LEAN_AND_MEAN
#endif
#ifndef NOMINMAX
#define NOMINMAX
#endif
#include <windows.h>
#else
#include <cerrno>
#include <sys/stat.h>
#include <sys/types.h>
#include <unistd.h>
#endif

namespace {

using sluice::core::CgroupTopologyResult;
using sluice::core::detect_concurrency;
using sluice_fuzz::FuzzContext;
using sluice_fuzz::FuzzCursor;

#if !defined(_WIN32)

bool make_dir_if_needed(const std::string& path) noexcept {
    if (::mkdir(path.c_str(), 0700) == 0) {
        return true;
    }
    return errno == EEXIST;
}

bool make_dirs(const std::string& path) {
    if (path.empty()) {
        return false;
    }
    std::string cur;
    size_t pos = 0u;
    if (path[0] == '/') {
        cur = "/";
        pos = 1u;
    }
    while (pos <= path.size()) {
        const size_t slash = path.find('/', pos);
        const size_t end = (slash == std::string::npos) ? path.size() : slash;
        if (end > pos) {
            if (!cur.empty() && cur.back() != '/') {
                cur.push_back('/');
            }
            cur.append(path, pos, end - pos);
            if (!make_dir_if_needed(cur)) {
                return false;
            }
        }
        if (slash == std::string::npos) {
            break;
        }
        pos = slash + 1u;
    }
    return true;
}

bool write_raw_file(const std::string& path, const char* data, size_t len) noexcept {
    FILE* f = std::fopen(path.c_str(), "wb");
    if (f == nullptr) {
        return false;
    }
    bool ok = true;
    if (len > 0u) {
        ok = (std::fwrite(data, 1u, len, f) == len);
    }
    if (std::fclose(f) != 0) {
        ok = false;
    }
    return ok;
}

bool write_str_file(const std::string& path, const std::string& s) noexcept {
    return write_raw_file(path, s.data(), s.size());
}

void remove_file_quiet(const std::string& path) noexcept {
    (void)::unlink(path.c_str());
}

void remove_dir_quiet(const std::string& path) noexcept {
    (void)::rmdir(path.c_str());
}

struct TempTree {
    std::string root;
    std::string proc_root;
    std::string cg_root;
    std::vector<std::string> files;
    std::vector<std::string> dirs;

    bool init(FuzzContext& ctx) {
        char tmpl[] = "/tmp/sluice_fuzz_cg_XXXXXX";
        char* p = ::mkdtemp(tmpl);
        if (p == nullptr) {
            return false;
        }
        root = p;
        proc_root = root + "/proc";
        cg_root = root + "/sys/fs/cgroup";
        if (!make_dirs(proc_root + "/self") || !make_dirs(cg_root)) {
            ctx.trace("mkdtemp init failed");
            cleanup();
            return false;
        }
        dirs.push_back(root);
        dirs.push_back(proc_root);
        dirs.push_back(proc_root + "/self");
        dirs.push_back(root + "/sys");
        dirs.push_back(cg_root);
        return true;
    }

    void track_dir_chain(const std::string& rel_dir) {
        if (rel_dir.empty()) {
            return;
        }
        std::string cur = cg_root;
        size_t pos = 0u;
        while (pos < rel_dir.size()) {
            const size_t slash = rel_dir.find('/', pos);
            const size_t end = (slash == std::string::npos) ? rel_dir.size() : slash;
            if (end > pos) {
                cur.push_back('/');
                cur.append(rel_dir, pos, end - pos);
                if (std::find(dirs.begin(), dirs.end(), cur) == dirs.end()) {
                    dirs.push_back(cur);
                }
            }
            if (slash == std::string::npos) {
                break;
            }
            pos = slash + 1u;
        }
    }

    bool put_cg_file(const std::string& rel_dir, const char* name, const std::string& content) {
        const std::string dir = rel_dir.empty() ? cg_root : (cg_root + "/" + rel_dir);
        if (!make_dirs(dir)) {
            return false;
        }
        track_dir_chain(rel_dir);
        const std::string path = dir + "/" + name;
        if (!write_str_file(path, content)) {
            return false;
        }
        if (std::find(files.begin(), files.end(), path) == files.end()) {
            files.push_back(path);
        }
        return true;
    }

    bool put_proc_cgroup(const std::string& content) {
        const std::string path = proc_root + "/self/cgroup";
        if (!write_str_file(path, content)) {
            return false;
        }
        if (std::find(files.begin(), files.end(), path) == files.end()) {
            files.push_back(path);
        }
        return true;
    }

    void reset_contents() noexcept {
        for (auto it = files.rbegin(); it != files.rend(); ++it) {
            remove_file_quiet(*it);
        }
        files.clear();
        /* Remove any extra subdirs created under cg_root */
        for (auto it = dirs.rbegin(); it != dirs.rend(); ++it) {
            if (*it != root && *it != proc_root && *it != proc_root + "/self" &&
                *it != root + "/sys" && *it != cg_root) {
                remove_dir_quiet(*it);
            }
        }
        dirs.clear();
        dirs.push_back(root);
        dirs.push_back(proc_root);
        dirs.push_back(proc_root + "/self");
        dirs.push_back(root + "/sys");
        dirs.push_back(cg_root);
    }

    void cleanup() noexcept {
        for (auto it = files.rbegin(); it != files.rend(); ++it) {
            remove_file_quiet(*it);
        }
        files.clear();
        std::sort(dirs.begin(), dirs.end(),
                  [](const std::string& a, const std::string& b) {
                      return a.size() > b.size();
                  });
        for (const std::string& d : dirs) {
            remove_dir_quiet(d);
        }
        dirs.clear();
    }

    ~TempTree() noexcept { cleanup(); }
};

std::string gen_malformed_token(FuzzCursor& c) {
    static constexpr const char* kTokens[] = {
        "",
        "max",
        "max 100000\n",
        "0 100000\n",
        "100000 0\n",
        "-1 100000\n",
        "-1\n",
        "0\n",
        "1\n",
        "100000\n",
        "18446744073709551615 1\n",
        "18446744073709551616 1\n",
        "9223372036854775807\n",
        "9223372036854775808\n",
        "-9223372036854775808\n",
        "-9223372036854775809\n",
        "9999999999999999999999999999999999999999999999999999999999999999 100\n",
        "  250000\t100000 \r\n",
        "250000   \n",
        "250000 100000 extra\n",
        "123abc 100\n",
        "+100000 100000\n",
        "0x100 0x10\n",
        "1 1\n",
        "1 1000000000\n",
        "1000000000000000000 1\n",
        "\t\r\n  ",
        "max max\n",
    };
    const uint32_t mode = c.range_u32(0u, 9u);
    if (mode <= 6u) {
        return std::string(kTokens[c.range_u32(
            0u, static_cast<uint32_t>(sizeof(kTokens) / sizeof(kTokens[0]) - 1u))]);
    }
    if (mode == 7u) {
        /* Overlong > 256B truncation trigger */
        std::string s(c.range_u32(250u, 400u), '9');
        s += " 100000\n";
        return s;
    }
    if (mode == 8u) {
        /* Embedded NUL and binary bytes */
        std::string s = c.consume_string(80u);
        if (!s.empty()) {
            s[c.range_u32(0u, static_cast<uint32_t>(s.size() - 1u))] = '\0';
        }
        return s;
    }
    /* Random numeric pair */
    const uint64_t q = c.next_u64();
    const uint64_t p = c.next_u64();
    char buf[128];
    (void)std::snprintf(buf, sizeof(buf), "%llu %llu\n",
                        static_cast<unsigned long long>(q),
                        static_cast<unsigned long long>(p));
    return std::string(buf);
}

std::string gen_malformed_proc_cgroup(FuzzCursor& c) {
    const uint32_t variant = c.range_u32(0u, 7u);
    std::string out;
    if (variant == 0u) {
        /* Duplicate 0:: and overlong >8KiB line */
        out += "0::/a/b\n";
        out += "1:cpuset:/trap\n";
        out += "2:cpu,cpuacct:/" + std::string(c.range_u32(8200u, 9000u), 'x') + "\n";
        out += "0::/slice/leaf\n";
        return out;
    }
    if (variant == 1u) {
        /* Traversal ../ segments */
        out += "0::/a/../../b/c/../leaf\n";
        out += "3:cpu:/x/../../y\n";
        return out;
    }
    if (variant == 2u) {
        /* cpuset / cpuacct false-match traps */
        out += "1:cpuset:/wrong\n";
        out += "2:cpuacct:/also_wrong\n";
        out += "3:mycpushim:/still_wrong\n";
        out += "4:cpuset,cpuacct:/nope\n";
        if (c.next_bool()) {
            out += "5:cpu,cpuacct:/real_v1\n";
        }
        return out;
    }
    if (variant == 3u) {
        /* Missing colons, empty fields, embedded NUL */
        out += "garbage_no_colons\n";
        out += "0:/missing_second_colon\n";
        out += ":::\n";
        out += "0::\n";
        out += std::string("0::/a\0/b\n", 9u);
        out += "1:cpu:/v1\n";
        return out;
    }
    if (variant == 4u) {
        /* Hybrid v2 + v1 nested */
        out += "12:cpu,cpuacct:/v1/parent/child\n";
        out += "0::/v2/parent/child\n";
        return out;
    }
    if (variant == 5u) {
        /* Pure arbitrary bytes */
        return c.consume_string(c.range_u32(0u, 300u));
    }
    if (variant == 6u) {
        /* Trailing slashes and repeated slashes */
        out += "0::///v2//parent///child///\n";
        out += "1:cpu:///v1//child///\n";
        return out;
    }
    /* Deep path near kPathBufSize */
    std::string deep = "/";
    const uint32_t segs = c.range_u32(1u, 12u);
    for (uint32_t i = 0u; i < segs; ++i) {
        deep += "d" + std::to_string(i) + "/";
    }
    out += "0::" + deep + "\n";
    return out;
}

void check_common_invariants(FuzzContext& ctx,
                             const CgroupTopologyResult& r,
                             uint32_t affinity_override) noexcept {
    const uint32_t expected_aff = (affinity_override > 0u) ? affinity_override : r.affinity_cpus;
    FUZZ_CHECK_MSG(ctx, r.affinity_cpus >= 1u, "affinity_cpus=%u", r.affinity_cpus);
    FUZZ_CHECK_MSG(ctx, r.affinity_cpus == expected_aff,
                   "affinity_cpus=%u expected=%u", r.affinity_cpus, expected_aff);
    const uint32_t cap = std::max<uint32_t>(1u, r.affinity_cpus);
    FUZZ_CHECK_MSG(ctx, r.effective_cpus >= 1u && r.effective_cpus <= cap,
                   "effective_cpus=%u cap=%u", r.effective_cpus, cap);
    if (r.cgroup_limited) {
        FUZZ_CHECK_MSG(ctx, r.cgroup_quota_cpus >= 1u,
                       "limited=true but quota=%u", r.cgroup_quota_cpus);
        const uint32_t expected_eff =
            std::max<uint32_t>(1u, std::min(r.affinity_cpus, r.cgroup_quota_cpus));
        FUZZ_CHECK_MSG(ctx, r.effective_cpus == expected_eff,
                       "effective=%u expected=%u (aff=%u quota=%u)",
                       r.effective_cpus, expected_eff, r.affinity_cpus, r.cgroup_quota_cpus);
    } else {
        FUZZ_CHECK_MSG(ctx, r.cgroup_quota_cpus == 0u,
                       "limited=false but quota=%u", r.cgroup_quota_cpus);
        FUZZ_CHECK_MSG(ctx, r.effective_cpus == cap,
                       "limited=false effective=%u cap=%u", r.effective_cpus, cap);
    }
}

void run_fuzz(FuzzCursor& cursor, FuzzContext& ctx, uint64_t steps) {
    TempTree tree;
    if (!tree.init(ctx)) {
        FUZZ_CHECK_MSG(ctx, false, "failed to create temp directory for cgroup fuzzer");
    }

    /* Deterministic exact oracle checks run first on every seed */
    {
        ctx.step = 0u;
        ctx.trace("exact-oracle: v2 ancestor min");
        tree.reset_contents();
        (void)tree.put_proc_cgroup("0::/p/c\n");
        (void)tree.put_cg_file("", "cpu.max", "800000 100000\n");
        (void)tree.put_cg_file("p", "cpu.max", "250000 100000\n"); /* ceil = 3 */
        (void)tree.put_cg_file("p/c", "cpu.max", "max 100000\n");
        const CgroupTopologyResult r =
            detect_concurrency(tree.proc_root.c_str(), tree.cg_root.c_str(), 16u);
        check_common_invariants(ctx, r, 16u);
        FUZZ_CHECK_MSG(ctx, r.cgroup_limited && r.cgroup_quota_cpus == 3u && r.effective_cpus == 3u,
                       "v2 ancestor min mismatch: limited=%d quota=%u eff=%u",
                       r.cgroup_limited ? 1 : 0, r.cgroup_quota_cpus, r.effective_cpus);

        ctx.trace("exact-oracle: cpuset false-match ignored");
        tree.reset_contents();
        (void)tree.put_proc_cgroup("1:cpuset:/trap\n2:cpuacct:/trap\n");
        (void)tree.put_cg_file("cpuset/trap", "cpu.cfs_quota_us", "10000\n");
        (void)tree.put_cg_file("cpuset/trap", "cpu.cfs_period_us", "100000\n");
        (void)tree.put_cg_file("cpuacct/trap", "cpu.cfs_quota_us", "10000\n");
        (void)tree.put_cg_file("cpuacct/trap", "cpu.cfs_period_us", "100000\n");
        const CgroupTopologyResult r2 =
            detect_concurrency(tree.proc_root.c_str(), tree.cg_root.c_str(), 8u);
        check_common_invariants(ctx, r2, 8u);
        FUZZ_CHECK_MSG(ctx, !r2.cgroup_limited && r2.effective_cpus == 8u,
                       "cpuset/cpuacct false-match triggered limit");

        ctx.trace("exact-oracle: NULL roots safe fallback");
        const CgroupTopologyResult r3 = detect_concurrency(nullptr, nullptr, 4u);
        check_common_invariants(ctx, r3, 4u);
        FUZZ_CHECK_MSG(ctx, !r3.cgroup_limited && r3.effective_cpus == 4u,
                       "NULL roots did not fallback cleanly");
    }

    for (uint64_t step = 1u; step <= steps; ++step) {
        ctx.step = step;
        tree.reset_contents();

        const uint32_t kind = cursor.range_u32(0u, 9u);
        const uint32_t aff = (cursor.chance_pct(15u))
                                 ? 0u
                                 : cursor.range_u32(1u, 128u);

        if (kind <= 3u) {
            /* Exact oracle with generated valid v2 / v1 / hybrid hierarchy */
            const bool use_v2 = cursor.next_bool();
            const bool use_v1 = !use_v2 || cursor.chance_pct(40u);
            const uint32_t depth = cursor.range_u32(1u, 4u);
            std::string rel;
            std::vector<std::string> levels;
            levels.push_back("");
            for (uint32_t d = 0u; d < depth; ++d) {
                if (!rel.empty()) {
                    rel.push_back('/');
                }
                rel += "g" + std::to_string(d);
                levels.push_back(rel);
            }

            std::string proc_text;
            uint32_t expected_v2 = 0u;
            uint32_t expected_v1 = 0u;
            if (use_v2) {
                proc_text += "0::/" + rel + "\n";
                for (const std::string& lvl : levels) {
                    if (cursor.chance_pct(65u)) {
                        const uint64_t period = cursor.range_u64(1u, 1000000u);
                        const uint64_t quota = cursor.range_u64(1u, 16u * period);
                        const uint64_t ceil_q = (quota - 1u) / period + 1u;
                        const uint32_t exp_q = static_cast<uint32_t>(
                            std::min<uint64_t>(ceil_q, UINT32_MAX));
                        expected_v2 = (expected_v2 == 0u) ? exp_q : std::min(expected_v2, exp_q);
                        (void)tree.put_cg_file(
                            lvl, "cpu.max",
                            std::to_string(quota) + " " + std::to_string(period) + "\n");
                    } else if (cursor.chance_pct(50u)) {
                        (void)tree.put_cg_file(lvl, "cpu.max", "max 100000\n");
                    }
                }
            }
            if (use_v1) {
                const char* ctrl = cursor.next_bool() ? "cpu" : "cpu,cpuacct";
                proc_text += "2:" + std::string(ctrl) + ":/" + rel + "\n";
                for (const std::string& lvl : levels) {
                    const std::string v1_dir = std::string(ctrl) + (lvl.empty() ? "" : "/" + lvl);
                    if (cursor.chance_pct(65u)) {
                        const uint64_t period = cursor.range_u64(1u, 1000000u);
                        const uint64_t quota = cursor.range_u64(1u, 16u * period);
                        const uint64_t ceil_q = (quota - 1u) / period + 1u;
                        const uint32_t exp_q = static_cast<uint32_t>(
                            std::min<uint64_t>(ceil_q, UINT32_MAX));
                        expected_v1 = (expected_v1 == 0u) ? exp_q : std::min(expected_v1, exp_q);
                        (void)tree.put_cg_file(
                            v1_dir, "cpu.cfs_quota_us", std::to_string(quota) + "\n");
                        (void)tree.put_cg_file(
                            v1_dir, "cpu.cfs_period_us", std::to_string(period) + "\n");
                    } else if (cursor.chance_pct(50u)) {
                        (void)tree.put_cg_file(v1_dir, "cpu.cfs_quota_us", "-1\n");
                        (void)tree.put_cg_file(v1_dir, "cpu.cfs_period_us", "100000\n");
                    }
                }
            }
            (void)tree.put_proc_cgroup(proc_text);
            ctx.trace("valid v2=%d v1=%d depth=%u aff=%u ev2=%u ev1=%u",
                      use_v2 ? 1 : 0, use_v1 ? 1 : 0, depth, aff, expected_v2, expected_v1);
            const CgroupTopologyResult r =
                detect_concurrency(tree.proc_root.c_str(), tree.cg_root.c_str(), aff);
            check_common_invariants(ctx, r, aff);
            const uint32_t expected = (expected_v2 != 0u) ? expected_v2 : expected_v1;
            if (expected != 0u) {
                FUZZ_CHECK_MSG(ctx, r.cgroup_limited && r.cgroup_quota_cpus == expected,
                               "oracle mismatch: got limited=%d quota=%u expected=%u",
                               r.cgroup_limited ? 1 : 0, r.cgroup_quota_cpus, expected);
            } else {
                FUZZ_CHECK_MSG(ctx, !r.cgroup_limited,
                               "oracle mismatch: expected unlimited, got quota=%u",
                               r.cgroup_quota_cpus);
            }
        } else {
            /* Malformed / adversarial inputs */
            const std::string proc_text = gen_malformed_proc_cgroup(cursor);
            (void)tree.put_proc_cgroup(proc_text);

            static constexpr const char* kDirs[] = {
                "",
                "a",
                "a/b",
                "slice/leaf",
                "v2/parent/child",
                "v2/parent",
                "cpu",
                "cpu/v1",
                "cpu,cpuacct/v1/parent/child",
                "cpuset/trap",
            };
            const uint32_t n_files = cursor.range_u32(0u, 6u);
            for (uint32_t i = 0u; i < n_files; ++i) {
                const char* d = kDirs[cursor.range_u32(
                    0u, static_cast<uint32_t>(sizeof(kDirs) / sizeof(kDirs[0]) - 1u))];
                const uint32_t ft = cursor.range_u32(0u, 2u);
                const std::string val = gen_malformed_token(cursor);
                if (ft == 0u) {
                    (void)tree.put_cg_file(d, "cpu.max", val);
                } else if (ft == 1u) {
                    (void)tree.put_cg_file(d, "cpu.cfs_quota_us", val);
                } else {
                    (void)tree.put_cg_file(d, "cpu.cfs_period_us", val);
                }
            }
            ctx.trace("malformed aff=%u proc_len=%zu n_files=%u",
                      aff, proc_text.size(), n_files);
            const CgroupTopologyResult r =
                detect_concurrency(tree.proc_root.c_str(), tree.cg_root.c_str(), aff);
            check_common_invariants(ctx, r, aff);
        }
    }
}

#else /* defined(_WIN32) */

void run_fuzz(FuzzCursor& cursor, FuzzContext& ctx, uint64_t steps) {
    for (uint64_t step = 0u; step < steps; ++step) {
        ctx.step = step;
        const uint32_t aff = cursor.chance_pct(20u) ? 0u : cursor.range_u32(1u, 128u);
        const CgroupTopologyResult r = detect_concurrency(nullptr, nullptr, aff);
        FUZZ_CHECK_MSG(ctx, r.affinity_cpus >= 1u, "affinity_cpus=%u", r.affinity_cpus);
        if (aff > 0u) {
            FUZZ_CHECK_MSG(ctx, r.affinity_cpus == aff,
                           "affinity_cpus=%u expected=%u", r.affinity_cpus, aff);
        }
        FUZZ_CHECK_MSG(ctx, r.effective_cpus >= 1u && r.effective_cpus <= r.affinity_cpus,
                       "effective_cpus=%u aff=%u", r.effective_cpus, r.affinity_cpus);
    }
}

#endif /* defined(_WIN32) */

} // namespace

SLUICE_FUZZ_ENTRYPOINT("cgroup_topology",
                       UINT64_C(0xC6200F0100000001),
                       100u,
                       4u,
                       run_fuzz)
