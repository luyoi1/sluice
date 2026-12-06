#include <sluice/cxx/config.hpp>

int sluice_cxx_standalone_config_probe() noexcept {
    using namespace sluice::cxx;
    EngineConfig ecfg{};
    slc_engine_options_t eraw{};
    GateConfig gcfg{};
    slc_gate_options_t graw{};
    LaneConfig lcfg{};
    slc_lane_options_t lraw{};
    CqConfig ccfg{};
    slc_cq_options_t craw{};
    OpAttrs attrs{};
    slc_op_attrs_t araw{};
    SlotWorkspaceOps ws_ops;
    LaneOps lane_ops;
    LatencyHist hist;
    return (ecfg.to_raw(eraw) && gcfg.to_raw(graw) && lcfg.to_raw(lraw) &&
            ccfg.to_raw(craw) && attrs.to_raw(araw) && ws_ops.raw() != nullptr &&
            lane_ops.raw() != nullptr && hist.buckets().size() == kLatencyBuckets)
               ? 1
               : 0;
}
