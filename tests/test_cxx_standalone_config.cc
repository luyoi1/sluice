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
    auto typed_ws = SlotWorkspaceOps::for_type<int>(0x1001ULL);
    auto typed_lane = LaneOps::for_permit<int>(0x1002ULL);
    LatencyHist hist;
    return (ecfg.to_raw(eraw) && gcfg.to_raw(graw) && lcfg.to_raw(lraw) &&
            ccfg.to_raw(craw) && attrs.to_raw(araw) && ws_ops.raw() != nullptr &&
            lane_ops.raw() != nullptr && typed_ws.raw() != nullptr &&
            typed_lane.raw() != nullptr && typed_ws.type_tag() == 0x1001ULL &&
            typed_lane.type_tag() == 0x1002ULL && hist.buckets().size() == kLatencyBuckets)
               ? 1
               : 0;
}
