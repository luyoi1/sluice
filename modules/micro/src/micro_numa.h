#ifndef SLUICE_MICRO_NUMA_H
#define SLUICE_MICRO_NUMA_H

#include <sluice/micro/config.hpp>

#include <cctype>
#include <cerrno>
#include <cstddef>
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
#  if !defined(_WIN32_WINNT) || (_WIN32_WINNT < 0x0601)
#    undef _WIN32_WINNT
#    define _WIN32_WINNT 0x0A00
#  endif
#  include <windows.h>
#endif

namespace sluice {
namespace micro {
namespace detail {

inline constexpr uint32_t kMaxNumaCpuMap = 4096u;
inline constexpr uint32_t kInvalidNumaNode = ~uint32_t{0u};
inline constexpr uint32_t kMaxWin32ProcessorGroups = 64u;

// Flat per-node worker index list: avoids O(W^2) storage (total size == worker_count <= 256).
struct MicroNumaWorkerGroups {
    uint32_t node_count = 1u;
    uint32_t worker_node[kMaxMicroWorkers]{};      // worker -> compact node id [0..node_count-1]
    uint32_t node_offset[kMaxMicroWorkers + 1u]{}; // prefix sum into node_workers[]
    uint32_t node_workers[kMaxMicroWorkers]{};     // workers grouped contiguously by compact node id
};

// Flat logical CPU -> Win32 processor group (group, bit position) entry (>64 logical CPUs).
struct MicroCpuGroupEntry {
    uint16_t group = 0u;
    uint8_t number = 0u;
    uint8_t valid = 0u;
};

struct MicroWin32Topology {
    uint32_t total_cpus = 0u;
    uint32_t group_count = 0u;
    uint32_t group_cpu_base[kMaxWin32ProcessorGroups]{};
    MicroCpuGroupEntry cpu_group[kMaxNumaCpuMap]{};
};

// Wire-exact portable mirrors of Win32 SYSTEM_LOGICAL_PROCESSOR_INFORMATION_EX records so
// synthetic >64-CPU multi-group / RelationNumaNode[Ex] parser tests run deterministically
// on Windows (16C / x64 / x86), Linux, and macOS.
namespace win32_slpi {

inline constexpr uint32_t kRelNumaNode = 1u;
inline constexpr uint32_t kRelGroup = 4u;
inline constexpr uint32_t kRelNumaNodeEx = 6u;
inline constexpr uint32_t kBitsPerAffinityWord = static_cast<uint32_t>(sizeof(std::uintptr_t) * 8u);

struct SlpiExHeader {
    uint32_t relationship = 0u;
    uint32_t size = 0u;
};

struct GroupAffinity {
    std::uintptr_t mask = 0u;
    uint16_t group = 0u;
    uint16_t reserved[3]{};
};

struct ProcessorGroupInfo {
    uint8_t maximum_processor_count = 0u;
    uint8_t active_processor_count = 0u;
    uint8_t reserved[38]{};
    std::uintptr_t active_processor_mask = 0u;
};

struct GroupRelationshipHeader {
    uint16_t maximum_group_count = 0u;
    uint16_t active_group_count = 0u;
    uint8_t reserved[20]{};
};

struct NumaNodeRelationshipHeader {
    uint32_t node_number = 0u;
    uint8_t reserved[18]{};
    uint16_t group_count = 0u;
};

#if defined(_WIN32)
static_assert(sizeof(GroupAffinity) == sizeof(GROUP_AFFINITY),
              "GroupAffinity mirror size mismatch");
static_assert(sizeof(ProcessorGroupInfo) == sizeof(PROCESSOR_GROUP_INFO),
              "ProcessorGroupInfo mirror size mismatch");
static_assert(offsetof(SYSTEM_LOGICAL_PROCESSOR_INFORMATION_EX, Group) == sizeof(SlpiExHeader),
              "SLPI_EX Group offset mismatch");
static_assert(offsetof(SYSTEM_LOGICAL_PROCESSOR_INFORMATION_EX, NumaNode) == sizeof(SlpiExHeader),
              "SLPI_EX NumaNode offset mismatch");
static_assert(offsetof(GROUP_RELATIONSHIP, GroupInfo) == sizeof(GroupRelationshipHeader),
              "GROUP_RELATIONSHIP GroupInfo offset mismatch");
static_assert(offsetof(NUMA_NODE_RELATIONSHIP, GroupMask) == sizeof(NumaNodeRelationshipHeader),
              "NUMA_NODE_RELATIONSHIP GroupMask offset mismatch");
#endif

} // namespace win32_slpi

// Parses a raw SYSTEM_LOGICAL_PROCESSOR_INFORMATION_EX buffer containing RelationGroup records
// and builds a flat logical CPU -> (group, bit) table supporting >64 logical processors.
inline bool micro_parse_win32_group_buffer(const uint8_t* buf,
                                           std::size_t buf_len,
                                           MicroWin32Topology& out_topo) noexcept {
    out_topo = MicroWin32Topology{};
    if (buf == nullptr || buf_len < sizeof(win32_slpi::SlpiExHeader)) {
        return false;
    }

    uint32_t flat_cpu = 0u;
    bool found_group = false;
    std::size_t offset = 0u;
    while (offset + sizeof(win32_slpi::SlpiExHeader) <= buf_len) {
        win32_slpi::SlpiExHeader hdr{};
        std::memcpy(&hdr, buf + offset, sizeof(hdr));
        if (hdr.size < sizeof(win32_slpi::SlpiExHeader) || hdr.size > (buf_len - offset)) {
            break;
        }
        if (hdr.relationship == win32_slpi::kRelGroup &&
            hdr.size >= sizeof(win32_slpi::SlpiExHeader) + sizeof(win32_slpi::GroupRelationshipHeader)) {
            win32_slpi::GroupRelationshipHeader gr{};
            std::memcpy(&gr, buf + offset + sizeof(win32_slpi::SlpiExHeader), sizeof(gr));
            const uint32_t active_groups = static_cast<uint32_t>(gr.active_group_count);
            std::size_t entry_off =
                sizeof(win32_slpi::SlpiExHeader) + sizeof(win32_slpi::GroupRelationshipHeader);
            uint32_t parsed_groups = 0u;
            for (uint32_t g = 0u; g < active_groups; ++g) {
                if (entry_off + sizeof(win32_slpi::ProcessorGroupInfo) > hdr.size) {
                    break;
                }
                win32_slpi::ProcessorGroupInfo gi{};
                std::memcpy(&gi, buf + offset + entry_off, sizeof(gi));
                entry_off += sizeof(win32_slpi::ProcessorGroupInfo);

                if (g < kMaxWin32ProcessorGroups) {
                    out_topo.group_cpu_base[g] = flat_cpu;
                }
                for (uint32_t b = 0u; b < win32_slpi::kBitsPerAffinityWord; ++b) {
                    if ((gi.active_processor_mask & (std::uintptr_t{1u} << b)) != 0u) {
                        if (flat_cpu < kMaxNumaCpuMap) {
                            out_topo.cpu_group[flat_cpu].group = static_cast<uint16_t>(g);
                            out_topo.cpu_group[flat_cpu].number = static_cast<uint8_t>(b);
                            out_topo.cpu_group[flat_cpu].valid = 1u;
                        }
                        ++flat_cpu;
                    }
                }
                ++parsed_groups;
            }
            out_topo.group_count = parsed_groups;
            out_topo.total_cpus = (flat_cpu < kMaxNumaCpuMap) ? flat_cpu : kMaxNumaCpuMap;
            found_group = (parsed_groups > 0u && out_topo.total_cpus > 0u);
            break;
        }
        offset += hdr.size;
    }
    return found_group;
}

inline uint32_t micro_win32_lookup_flat_cpu(const MicroWin32Topology* topo,
                                            uint16_t group,
                                            uint32_t bit_pos) noexcept {
    if (topo != nullptr && topo->total_cpus > 0u) {
        if (group < topo->group_count && group < kMaxWin32ProcessorGroups) {
            const uint32_t base = topo->group_cpu_base[group];
            const uint32_t limit =
                (static_cast<uint32_t>(group) + 1u < topo->group_count &&
                 static_cast<uint32_t>(group) + 1u < kMaxWin32ProcessorGroups)
                    ? topo->group_cpu_base[static_cast<uint32_t>(group) + 1u]
                    : topo->total_cpus;
            const uint32_t end = (limit <= topo->total_cpus) ? limit : topo->total_cpus;
            for (uint32_t idx = base; idx < end; ++idx) {
                if (topo->cpu_group[idx].valid != 0u &&
                    topo->cpu_group[idx].group == group &&
                    static_cast<uint32_t>(topo->cpu_group[idx].number) == bit_pos) {
                    return idx;
                }
            }
        }
        // Fallback scan for groups >= kMaxWin32ProcessorGroups
        for (uint32_t idx = 0u; idx < topo->total_cpus; ++idx) {
            if (topo->cpu_group[idx].valid != 0u &&
                topo->cpu_group[idx].group == group &&
                static_cast<uint32_t>(topo->cpu_group[idx].number) == bit_pos) {
                return idx;
            }
        }
        return kMaxNumaCpuMap;
    }
    return static_cast<uint32_t>(group) * win32_slpi::kBitsPerAffinityWord + bit_pos;
}

// Parses a raw SYSTEM_LOGICAL_PROCESSOR_INFORMATION_EX buffer containing RelationNumaNode
// or RelationNumaNodeEx records into cpu_to_node[0..max_cpus-1].
// Returns number of distinct NUMA node ID slots discovered (>= 1).
inline uint32_t micro_parse_win32_numa_buffer(const uint8_t* buf,
                                              std::size_t buf_len,
                                              const MicroWin32Topology* topo,
                                              uint32_t* cpu_to_node,
                                              uint32_t max_cpus) noexcept {
    if (cpu_to_node == nullptr || max_cpus == 0u) {
        return 1u;
    }
    for (uint32_t c = 0u; c < max_cpus; ++c) {
        cpu_to_node[c] = 0u;
    }
    if (buf == nullptr || buf_len < sizeof(win32_slpi::SlpiExHeader)) {
        return 1u;
    }

    uint32_t max_node_seen = 0u;
    bool any_node = false;
    std::size_t offset = 0u;
    while (offset + sizeof(win32_slpi::SlpiExHeader) <= buf_len) {
        win32_slpi::SlpiExHeader hdr{};
        std::memcpy(&hdr, buf + offset, sizeof(hdr));
        if (hdr.size < sizeof(win32_slpi::SlpiExHeader) || hdr.size > (buf_len - offset)) {
            break;
        }
        if ((hdr.relationship == win32_slpi::kRelNumaNode ||
             hdr.relationship == win32_slpi::kRelNumaNodeEx) &&
            hdr.size >=
                sizeof(win32_slpi::SlpiExHeader) + sizeof(win32_slpi::NumaNodeRelationshipHeader)) {
            win32_slpi::NumaNodeRelationshipHeader nr{};
            std::memcpy(&nr, buf + offset + sizeof(win32_slpi::SlpiExHeader), sizeof(nr));
            const uint32_t ga_count =
                (nr.group_count > 0u) ? static_cast<uint32_t>(nr.group_count) : 1u;
            std::size_t ga_off =
                sizeof(win32_slpi::SlpiExHeader) + sizeof(win32_slpi::NumaNodeRelationshipHeader);
            for (uint32_t k = 0u; k < ga_count; ++k) {
                if (ga_off + sizeof(win32_slpi::GroupAffinity) > hdr.size) {
                    break;
                }
                win32_slpi::GroupAffinity ga{};
                std::memcpy(&ga, buf + offset + ga_off, sizeof(ga));
                ga_off += sizeof(win32_slpi::GroupAffinity);

                for (uint32_t b = 0u; b < win32_slpi::kBitsPerAffinityWord; ++b) {
                    if ((ga.mask & (std::uintptr_t{1u} << b)) != 0u) {
                        const uint32_t flat_cpu =
                            micro_win32_lookup_flat_cpu(topo, ga.group, b);
                        if (flat_cpu < max_cpus) {
                            cpu_to_node[flat_cpu] = nr.node_number;
                        }
                    }
                }
            }
            if (nr.node_number > max_node_seen) {
                max_node_seen = nr.node_number;
            }
            any_node = true;
        }
        offset += hdr.size;
    }
    return any_node ? (max_node_seen + 1u) : 1u;
}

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

#elif defined(_WIN32)

namespace win32_numa_detail {

inline bool query_slpi_ex(LOGICAL_PROCESSOR_RELATIONSHIP rel,
                          uint8_t* stack_buf,
                          std::size_t stack_cap,
                          uint8_t*& out_buf,
                          std::size_t& out_len,
                          bool& out_heap) noexcept {
    out_buf = nullptr;
    out_len = 0u;
    out_heap = false;

    DWORD len = static_cast<DWORD>(stack_cap);
    if (::GetLogicalProcessorInformationEx(
            rel, reinterpret_cast<PSYSTEM_LOGICAL_PROCESSOR_INFORMATION_EX>(stack_buf), &len)) {
        out_buf = stack_buf;
        out_len = static_cast<std::size_t>(len);
        return true;
    }
    if (::GetLastError() != ERROR_INSUFFICIENT_BUFFER || len == 0u || len > (4u * 1024u * 1024u)) {
        return false;
    }
    auto* heap_buf = static_cast<uint8_t*>(std::malloc(static_cast<std::size_t>(len)));
    if (heap_buf == nullptr) {
        return false;
    }
    if (!::GetLogicalProcessorInformationEx(
            rel, reinterpret_cast<PSYSTEM_LOGICAL_PROCESSOR_INFORMATION_EX>(heap_buf), &len)) {
        std::free(heap_buf);
        return false;
    }
    out_buf = heap_buf;
    out_len = static_cast<std::size_t>(len);
    out_heap = true;
    return true;
}

inline BOOL CALLBACK init_topology_once(PINIT_ONCE /*once*/, PVOID param, PVOID* /*ctx*/) {
    auto* topo = static_cast<MicroWin32Topology*>(param);
    uint8_t stack_buf[8192]{};
    uint8_t* buf = nullptr;
    std::size_t len = 0u;
    bool heap = false;
    if (query_slpi_ex(RelationGroup, stack_buf, sizeof(stack_buf), buf, len, heap)) {
        (void)micro_parse_win32_group_buffer(buf, len, *topo);
        if (heap) {
            std::free(buf);
        }
    }
    return TRUE;
}

} // namespace win32_numa_detail

inline const MicroWin32Topology& micro_win32_cached_topology() noexcept {
    static INIT_ONCE s_once = INIT_ONCE_STATIC_INIT;
    static MicroWin32Topology s_topo{};
    (void)::InitOnceExecuteOnce(&s_once, &win32_numa_detail::init_topology_once, &s_topo, nullptr);
    return s_topo;
}

// Queries Win32 GetLogicalProcessorInformationEx (RelationGroup + RelationNumaNodeEx with
// runtime fallback to RelationNumaNode for pre-20H2 Windows / MinGW headers).
// Returns number of distinct NUMA node ID slots discovered (>= 1).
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

    const MicroWin32Topology& topo = micro_win32_cached_topology();
    uint8_t stack_buf[8192]{};
    uint8_t* buf = nullptr;
    std::size_t len = 0u;
    bool heap = false;

    // Constant 6 == RelationNumaNodeEx (Win10 20H2+); cast avoids MinGW header enum gaps under -Werror.
    constexpr LOGICAL_PROCESSOR_RELATIONSHIP kRelNumaNodeEx =
        static_cast<LOGICAL_PROCESSOR_RELATIONSHIP>(win32_slpi::kRelNumaNodeEx);
    bool ok = win32_numa_detail::query_slpi_ex(
        kRelNumaNodeEx, stack_buf, sizeof(stack_buf), buf, len, heap);
    if (!ok) {
        ok = win32_numa_detail::query_slpi_ex(
            RelationNumaNode, stack_buf, sizeof(stack_buf), buf, len, heap);
    }
    if (!ok) {
        return 1u;
    }

    const uint32_t nodes = micro_parse_win32_numa_buffer(
        buf, len, (topo.total_cpus > 0u) ? &topo : nullptr, cpu_to_node, max_cpus);
    if (heap) {
        std::free(buf);
    }
    return nodes;
}

// Pins current thread to `cpu_id` using SetThreadGroupAffinity (>64 logical CPUs supported).
// Falls back to SetThreadAffinityMask only if processor group topology is unavailable.
inline bool micro_pin_current_thread_cpu(uint32_t cpu_id) noexcept {
    const MicroWin32Topology& topo = micro_win32_cached_topology();
    if (topo.total_cpus > 0u) {
        if (cpu_id >= topo.total_cpus || cpu_id >= kMaxNumaCpuMap ||
            topo.cpu_group[cpu_id].valid == 0u) {
            return false;
        }
        GROUP_AFFINITY ga{};
        ga.Group = topo.cpu_group[cpu_id].group;
        ga.Mask = KAFFINITY{1u} << topo.cpu_group[cpu_id].number;
        return ::SetThreadGroupAffinity(::GetCurrentThread(), &ga, nullptr) != 0;
    }
    if (cpu_id >= static_cast<uint32_t>(sizeof(DWORD_PTR) * 8u)) {
        return false;
    }
    const DWORD_PTR mask = DWORD_PTR{1u} << cpu_id;
    return ::SetThreadAffinityMask(::GetCurrentThread(), mask) != 0u;
}

#else // Non-Linux, Non-Windows (e.g. macOS)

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
    (void)cpu_id;
    return false;
}

#endif // defined(__linux__) / defined(_WIN32)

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

// Precomputes 256-bit worker masks per compact NUMA node [0..node_count-1].
inline void micro_build_node_worker_masks(
    const MicroNumaWorkerGroups& g,
    uint32_t worker_count,
    uint64_t (&out_masks)[kMaxMicroWorkers][4]) noexcept {
    if (worker_count > kMaxMicroWorkers) {
        worker_count = kMaxMicroWorkers;
    }
    const uint32_t nodes = (g.node_count <= kMaxMicroWorkers) ? g.node_count : kMaxMicroWorkers;
    for (uint32_t n = 0u; n < nodes; ++n) {
        out_masks[n][0] = 0u;
        out_masks[n][1] = 0u;
        out_masks[n][2] = 0u;
        out_masks[n][3] = 0u;
    }
    for (uint32_t w = 0u; w < worker_count; ++w) {
        const uint32_t nid = g.worker_node[w];
        if (nid < nodes) {
            out_masks[nid][w >> 6] |= (uint64_t{1u} << (w & 63u));
        }
    }
}

inline uint32_t micro_numa_ctz64_nz(uint64_t v) noexcept {
#if defined(__GNUC__) || defined(__clang__)
    return static_cast<uint32_t>(__builtin_ctzll(v));
#else
    uint32_t n = 0u;
    while ((v & 1u) == 0u) {
        v >>= 1;
        ++n;
    }
    return n;
#endif
}

// Pure rotating parked-worker scan over snapshot words with optional 256-bit filter_mask.
inline uint32_t micro_find_parked_in_words(const uint64_t* parked_words,
                                           uint32_t worker_count,
                                           uint32_t start_hint,
                                           const uint64_t* filter_mask = nullptr) noexcept {
    if (parked_words == nullptr || worker_count == 0u) {
        return worker_count;
    }
    const uint32_t start = start_hint % worker_count;
    const uint32_t nwords = (worker_count + 63u) >> 6;
    const uint32_t start_wi = start >> 6;
    const uint32_t start_bit = start & 63u;

    auto masked = [parked_words, filter_mask](uint32_t wi) noexcept -> uint64_t {
        const uint64_t w = parked_words[wi];
        return (filter_mask != nullptr) ? (w & filter_mask[wi]) : w;
    };

    // 1. Upper bits of start_wi: [start_bit .. 63]
    {
        const uint64_t m = masked(start_wi) & (~uint64_t{0u} << start_bit);
        if (m != 0u) {
            const uint32_t w = (start_wi << 6) + micro_numa_ctz64_nz(m);
            if (w < worker_count) {
                return w;
            }
        }
    }
    // 2. Remaining words wrapping around
    for (uint32_t step = 1u; step < nwords; ++step) {
        const uint32_t wi = (start_wi + step) % nwords;
        const uint64_t m = masked(wi);
        if (m != 0u) {
            const uint32_t w = (wi << 6) + micro_numa_ctz64_nz(m);
            if (w < worker_count) {
                return w;
            }
        }
    }
    // 3. Lower bits of start_wi: [0 .. start_bit - 1]
    if (start_bit > 0u) {
        const uint64_t low_mask = (uint64_t{1u} << start_bit) - 1u;
        const uint64_t m = masked(start_wi) & low_mask;
        if (m != 0u) {
            const uint32_t w = (start_wi << 6) + micro_numa_ctz64_nz(m);
            if (w < worker_count) {
                return w;
            }
        }
    }
    return worker_count;
}

// Pure NUMA-local-first rotating parked-worker selector with mandatory global fallback.
inline uint32_t micro_select_parked_worker_numa(const uint64_t* parked_words,
                                                uint32_t worker_count,
                                                uint32_t start_hint,
                                                uint32_t preferred_node,
                                                uint32_t node_count,
                                                const uint64_t (*node_masks)[4]) noexcept {
    if (SLUICE_MICRO_UNLIKELY(node_count > 1u) &&
        preferred_node < node_count &&
        node_masks != nullptr) {
        const uint32_t local_w = micro_find_parked_in_words(
            parked_words, worker_count, start_hint, node_masks[preferred_node]);
        if (local_w < worker_count) {
            return local_w;
        }
    }
    return micro_find_parked_in_words(parked_words, worker_count, start_hint, nullptr);
}

} // namespace detail
} // namespace micro
} // namespace sluice

#endif // SLUICE_MICRO_NUMA_H
