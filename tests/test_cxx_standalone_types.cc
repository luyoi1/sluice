#include <sluice/cxx/types.hpp>

int sluice_cxx_standalone_types_probe() noexcept {
    using namespace sluice::cxx;
    const uint32_t ver = abi_version();
    CqRef cq{};
    GroupRef grp{};
    const auto flags = PriorityFlags::scoped_slot | PriorityFlags::completion_drain;
    const auto raw_prio = to_raw_priority(Priority::p1_compute, flags);
    return (abi_major(ver) == 1u && !cq.valid() && !grp.valid() && raw_prio != 0u) ? 1 : 0;
}
