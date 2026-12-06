#include <sluice/cxx/committer.hpp>

int sluice_cxx_standalone_committer_probe() noexcept {
    using namespace sluice::cxx;
    OrderedCommitter comm;
    TypedOrderedCommitter<int, NoopDeleter<int>> tcomm;
    ValueSlot<int> vslot;
    ValueOrderedCommitter<int> vcomm;
    CommitterWaitFailure fail{};
    return (!comm.valid() && !tcomm.valid() && !vcomm.valid() &&
            vslot.is_retired() && !fail.has_ordinal)
               ? 1
               : 0;
}
