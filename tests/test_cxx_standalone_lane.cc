#include <sluice/cxx/lane.hpp>

int sluice_cxx_standalone_lane_probe() noexcept {
    using namespace sluice::cxx;
    ResourceLane lane;
    TypedResourceLane<int> tlane;
    LaneRef lref = lane.ref();
    TypedLaneRef<int> tlref = tlane.ref();
    int dummy = 42;
    int* casted = permit_cast_unchecked<int>(&dummy);
    LaneRunOutcome outcome = LaneRunOutcome::make_completed(SLC_OK);
    return (!lane.valid() && !tlane.valid() && !lref.valid() && !tlref.valid() &&
            casted == &dummy && outcome.is_completed() && outcome.result().leaf_ok())
               ? 1
               : 0;
}
