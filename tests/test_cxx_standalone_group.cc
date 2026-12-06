#include <sluice/cxx/group.hpp>

int sluice_cxx_standalone_group_probe() noexcept {
    using namespace sluice::cxx;
    TaskGroup grp;
    GroupRef ref = grp.ref();
    return (!grp.valid() && !ref.valid()) ? 1 : 0;
}
