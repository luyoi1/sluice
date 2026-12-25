#ifndef SLUICE_MICRO_NUMA_H
#define SLUICE_MICRO_NUMA_H

#include <sluice/micro/config.hpp>

#include <cctype>
#include <cerrno>
#include <cstdint>
#include <cstdio>
#include <cstdlib>
#include <cstring>

#if defined(__linux__)
#  include <dirent.h>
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

namespace sluice {
namespace micro {
namespace detail {

inline constexpr uint32_t kMaxNumaCpuMap = 4096u;
inline constexpr uint32_t kInvalidNumaNode = ~uint32_t{0u};

// Flat per-node worker index list: avoids O(W^2) storage (total size == worker_count <= 256).
struct MicroNumaWorkerGroups {
    uint32_t node_count = 1u;
    uint32_t worker_node[kMaxMicroWorkers]{};      // worker -> compact node id [0..node_count-1]
    uint32_t node_offset[kMaxMicroWorkers + 1u]{}; // prefix sum into node_workers[]
    uint32_t node_workers[kMaxMicroWorkers]{};     // workers grouped contiguously by compact node id
};

#if defined(__linux__)

namespace numa_detail {

inline bool parse_u32_span(const char* p, const char* end, uint32_t& out) noexcept {
    if (p >= end || *p < '0' || *p > '9') {
        return false;
    }
    uint64_t acc = 0u;
    while (p < end) {
        if (*p < '0' || *p > '9') {
            return false;
        }
        acc = acc * 10u + static_cast<uint64_t>(*p - '0');
        if (acc > UINT32_MAX) {
            return false;
        }
        ++p;
    }
    out = static_cast<uint32_t>(acc);
    return true;
}

// Parses Linux cpulist format (e.g. "0-3,8,10-11\n") and records cpu -> node_id.
inline void parse_cpulist_to_node(const char* buf,
                                  std::size_t len,
                                  uint32_t node_id,
                                  uint32_t* cpu_to_node,
                                  uint32_t max_cpus) noexcept {
    if (buf == nullptr || cpu_to_node == nullptr || max_cpus == 0u) {
        return;
    }
    const char* p = buf;
    const char* end = buf + len;
    while (p < end) {
        while (p < end && (*p == ',' || std::isspace(static_cast<unsigned char>(*p)))) {
            ++p;
        }
        if (p >= end) {
            break;
        }
        const char* tok_start = p;
        while (p < end && *p != ',' && !std::isspace(static_cast<unsigned char>(*p))) {
            ++p;
        }
        const char* tok_end = p;
        const char* dash = static_cast<const char*>(
            std::memchr(tok_start, '-', static_cast<std::size_t>(tok_end - tok_start)));
        if (dash == nullptr) {
            uint32_t cpu = 0u;
            if (parse_u32_span(tok_start, tok_end, cpu) && cpu < max_cpus) {
                cpu_to_node[cpu] = node_id;
            }
        } else {
            uint32_t lo = 0u;
            uint32_t hi = 0u;
            if (parse_u32_span(tok_start, dash, lo) &&
                parse_u32_span(dash + 1, tok_end, hi) && lo <= hi) {
                const uint32_t cap = (hi < max_cpus) ? hi : (max_cpus - 1u);
                for (uint32_t c = lo; c <= cap; ++c) {
                    cpu_to_node[c] = node_id;
                }
            }
        }
    }
}

inline bool read_node_cpulist(const char* path, char* out, std::size_t cap, std::size_t& out_len) noexcept {
    out_len = 0u;
    if (path == nullptr || out == nullptr || cap < 2u) {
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
    const bool err = (::ferror(f) != 0);
    (void)::fclose(f);
    if (err) {
        return false;
    }
    out[total] = '\0';
    out_len = total;
    return true;
}

} // namespace numa_detail

// Scans <sysfs_node_root>/node<N>/cpulist (0 external deps, no libnuma).
// Returns number of distinct NUMA node ID slots discovered (>= 1).
inline uint32_t micro_detect_cpu_numa_map(
    uint32_t* cpu_to_node,
    uint32_t max_cpus,
    const char* sysfs_node_root = "/sys/devices/system/node") noexcept {
    if (cpu_to_node == nullptr || max_cpus == 0u) {
        return 1u;
    }
    for (uint32_t c = 0u; c < max_cpus; ++c) {
        cpu_to_node[c] = 0u;
    }
    if (sysfs_node_root == nullptr) {
        return 1u;
    }
    DIR* dir = ::opendir(sysfs_node_root);
    if (dir == nullptr) {
        return 1u;
    }
    uint32_t max_node_seen = 0u;
    bool any_node = false;
    struct dirent* ent = nullptr;
    while ((ent = ::readdir(dir)) != nullptr) {
        const char* name = ent->d_name;
        if (std::strncmp(name, "node", 4u) != 0 || name[4] < '0' || name[4] > '9') {
            continue;
        }
        uint32_t nid = 0u;
        if (!numa_detail::parse_u32_span(name + 4, name + std::strlen(name), nid)) {
            continue;
        }
        char path[512]{};
        const int n = std::snprintf(path, sizeof(path), "%s/%s/cpulist", sysfs_node_root, name);
        if (n <= 0 || static_cast<std::size_t>(n) >= sizeof(path)) {
            continue;
        }
        char buf[1024]{};
        std::size_t blen = 0u;
        if (numa_detail::read_node_cpulist(path, buf, sizeof(buf), blen)) {
            numa_detail::parse_cpulist_to_node(buf, blen, nid, cpu_to_node, max_cpus);
            if (nid > max_node_seen) {
                max_node_seen = nid;
            }
            any_node = true;
        }
    }
    (void)::closedir(dir);
    return any_node ? (max_node_seen + 1u) : 1u;
}

// Pins current thread to `cpu_id` using dynamic CPU_ALLOC (>1024 CPUs supported, 0 leaks).
// Fails gracefully (returns false, zero crash) if cpu_id is offline or disallowed by cgroup/affinity.
inline bool micro_pin_current_thread_cpu(uint32_t cpu_id) noexcept {
#  if defined(CPU_ALLOC) && defined(CPU_ALLOC_SIZE) && defined(CPU_SET_S) && defined(CPU_FREE)
    std::size_t ncpus = 1024u;
    while (ncpus <= static_cast<std::size_t>(cpu_id)) {
        if (ncpus >= 65536u) {
            return false;
        }
        ncpus *= 2u;
    }
    cpu_set_t* set = CPU_ALLOC(ncpus);
    if (set == nullptr) {
        return false;
    }
    const std::size_t sz = CPU_ALLOC_SIZE(ncpus);
    CPU_ZERO_S(sz, set);
    CPU_SET_S(static_cast<std::size_t>(cpu_id), sz, set);
    const int rc = ::sched_setaffinity(0, sz, set);
    CPU_FREE(set);
    return rc == 0;
#  else
    if (cpu_id >= CPU_SETSIZE) {
        return false;
    }
    cpu_set_t set;
    CPU_ZERO(&set);
    CPU_SET(cpu_id, &set);
    return ::sched_setaffinity(0, sizeof(set), &set) == 0;
#  endif
}

#else // Non-Linux

inline uint32_t micro_detect_cpu_numa_map(
    uint32_t* cpu_to_node,
    uint32_t max_cpus,
    const char* /*sysfs_node_root*/ = nullptr) noexcept {
    if (cpu_to_node == nullptr || max_cpus == 0u) {
        return 1u;
    }
    for (uint32_t c = 0u; c < max_cpus; ++c) {
        cpu_to_node[c] = 0u;
    }
    return 1u;
}

inline bool micro_pin_current_thread_cpu(uint32_t cpu_id) noexcept {
#  if defined(_WIN32)
    if (cpu_id >= static_cast<uint32_t>(sizeof(DWORD_PTR) * 8u)) {
        return false;
    }
    const DWORD_PTR mask = DWORD_PTR{1u} << cpu_id;
    return ::SetThreadAffinityMask(::GetCurrentThread(), mask) != 0u;
#  else
    (void)cpu_id;
    return false;
#  endif
}

#endif // defined(__linux__)

// Groups `worker_count` workers by their assigned CPU's NUMA node into compact O(W) tables.
inline MicroNumaWorkerGroups micro_build_numa_groups(
    uint32_t worker_count,
    const uint32_t* worker_cpu_ids,
    const uint32_t* cpu_to_node,
    uint32_t max_cpus) noexcept {
    MicroNumaWorkerGroups g{};
    if (worker_count == 0u) {
        g.node_count = 0u;
        return g;
    }
    if (worker_count > kMaxMicroWorkers) {
        worker_count = kMaxMicroWorkers;
    }

    // Compact sparse OS NUMA node IDs (e.g. node 0, 2) into dense [0 .. node_count-1].
    uint32_t seen_os_nodes[kMaxMicroWorkers]{};
    uint32_t compact_count = 0u;
    uint32_t counts[kMaxMicroWorkers]{};

    for (uint32_t w = 0u; w < worker_count; ++w) {
        const uint32_t cpu = (worker_cpu_ids != nullptr) ? worker_cpu_ids[w] : w;
        const uint32_t os_node =
            (cpu_to_node != nullptr && cpu < max_cpus) ? cpu_to_node[cpu] : 0u;
        uint32_t cid = compact_count;
        for (uint32_t k = 0u; k < compact_count; ++k) {
            if (seen_os_nodes[k] == os_node) {
                cid = k;
                break;
            }
        }
        if (cid == compact_count) {
            seen_os_nodes[compact_count++] = os_node;
        }
        g.worker_node[w] = cid;
        ++counts[cid];
    }

    g.node_count = compact_count;
    uint32_t off = 0u;
    for (uint32_t n = 0u; n < compact_count; ++n) {
        g.node_offset[n] = off;
        off += counts[n];
    }
    g.node_offset[compact_count] = off;

    uint32_t cursor[kMaxMicroWorkers]{};
    for (uint32_t n = 0u; n < compact_count; ++n) {
        cursor[n] = g.node_offset[n];
    }
    for (uint32_t w = 0u; w < worker_count; ++w) {
        const uint32_t cid = g.worker_node[w];
        g.node_workers[cursor[cid]++] = w;
    }
    return g;
}

} // namespace detail
} // namespace micro
} // namespace sluice

#endif // SLUICE_MICRO_NUMA_H
