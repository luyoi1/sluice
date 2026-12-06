#include <sluice/cxx/lane.hpp>

int sluice_cxx_standalone_lane_probe() noexcept {
    using namespace sluice::cxx;
    ResourceLane lane;
    LaneRunOutcome outcome = LaneRunOutcome::make_completed(SLC_OK);
    return (!lane.valid() && outcome.is_completed() && outcome.result().leaf_ok()) ? 1 : 0;
}
