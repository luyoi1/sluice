#ifndef SLUICE_CORE_CGROUP_TOPOLOGY_H
#define SLUICE_CORE_CGROUP_TOPOLOGY_H

#include <cstdint>

namespace sluice {
namespace core {

struct CgroupTopologyResult {
    uint32_t affinity_cpus = 1;
    uint32_t cgroup_quota_cpus = 0; /* 0 = unlimited / unavailable */
    uint32_t effective_cpus = 1;
    bool     cgroup_limited = false;
};

CgroupTopologyResult detect_concurrency(const char* proc_root = "/proc",
                                        const char* cgroup_fs_root = "/sys/fs/cgroup",
                                        uint32_t affinity_override = 0) noexcept;

} // namespace core
} // namespace sluice

#endif // SLUICE_CORE_CGROUP_TOPOLOGY_H
