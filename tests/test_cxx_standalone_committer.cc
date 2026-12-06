#include <sluice/cxx/committer.hpp>

int sluice_cxx_standalone_committer_probe() noexcept {
    using namespace sluice::cxx;
    OrderedCommitter comm;
    CommitterWaitFailure fail{};
    return (!comm.valid() && !fail.has_ordinal) ? 1 : 0;
}
