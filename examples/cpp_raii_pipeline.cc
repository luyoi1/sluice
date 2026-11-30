#include <sluice/sluice.hpp>

#include <cstdint>
#include <cstdio>
#include <cstdlib>
#include <vector>

namespace {

constexpr uint64_t kSlotMagic = 0x534C434558303031ULL;

struct SlotBuffer {
    uint64_t magic = kSlotMagic;
    uint32_t reuse_count = 0;
};

slc_err_t init_slot_ws(uint32_t /*slot_id*/, void* /*user_ctx*/, void** out_ws) noexcept {
    *out_ws = new (std::nothrow) SlotBuffer{};
    return (*out_ws != nullptr) ? SLC_OK : SLC_ERR_NO_MEM;
}

void destroy_slot_ws(uint32_t /*slot_id*/, void* /*user_ctx*/, void* ws) noexcept {
    delete static_cast<SlotBuffer*>(ws);
}

struct PipelineArtifact {
    uint32_t ord = 0;
    uint32_t value = 0;
};

slc_err_t sink_commit(uint32_t ord, void* art, void* ctx) noexcept {
    auto* out = static_cast<std::vector<uint32_t>*>(ctx);
    auto* item = static_cast<PipelineArtifact*>(art);
    if (item == nullptr || item->ord != ord) {
        return SLC_ERR_INTERNAL;
    }
    out->push_back(item->value);
    return SLC_OK;
}

void destroy_artifact(void* art) noexcept {
    delete static_cast<PipelineArtifact*>(art);
}

} // namespace

int main() {
    slc_slot_workspace_ops_t ws_ops{};
    if (slc_slot_workspace_ops_init(&ws_ops, sizeof(ws_ops)) != SLC_OK) {
        return 1;
    }
    ws_ops.type_tag = kSlotMagic;
    ws_ops.workspace_bytes = sizeof(SlotBuffer);
    ws_ops.init = init_slot_ws;
    ws_ops.destroy = destroy_slot_ws;

    sluice::EngineOptions opts;
    opts.compute_threads(2).workspace_ops(&ws_ops);
    sluice::Engine eng;
    if (sluice::Engine::create(opts, eng) != SLC_OK) {
        return 1;
    }

    sluice::ByteGate gate;
    if (sluice::ByteGate::create(eng, 1024, 256, true, gate) != SLC_OK) {
        return 1;
    }

    sluice::ResourceLane lane;
    if (sluice::ResourceLane::create(eng, 2, 1, nullptr, lane) != SLC_OK) {
        return 1;
    }

    constexpr uint32_t kItems = 8;
    std::vector<uint32_t> committed;
    committed.reserve(kItems);

    sluice::OrderedCommitter committer;
    if (sluice::OrderedCommitter::create(
            eng, kItems, 4, sink_commit, destroy_artifact, &committed, committer) != SLC_OK) {
        return 1;
    }

    sluice::TaskGroup grp;
    if (sluice::TaskGroup::create(eng, SLC_LANE_FAST, 0, grp) != SLC_OK) {
        return 1;
    }

    for (uint32_t ord = 0; ord < kItems; ++ord) {
        slc_err_t rc = grp.submit(ord, SLC_PRIO_P1_COMPUTE, [&, ord]() noexcept {
            slc_lease_token_t tok = 0;
            if (slc_gate_acquire_sync(gate.native_handle(), nullptr, ord, SLC_LANE_FAST, 128, &tok) != SLC_OK) {
                return;
            }
            sluice::LeaseGuard lease(gate.native_handle(), tok);

            uint32_t val = 0;
            slc_err_t leaf_rc = SLC_OK;
            slc_err_t lrc = slc_lane_run_sync(
                lane.native_handle(), nullptr, ord, SLC_LANE_FAST,
                [](uint32_t, void*, void* out_ptr) noexcept -> slc_err_t {
                    *static_cast<uint32_t*>(out_ptr) = 42u;
                    return SLC_OK;
                },
                &val, &leaf_rc);
            if (lrc != SLC_OK || leaf_rc != SLC_OK) {
                return;
            }

            (void)sluice::with_current_slot<SlotBuffer>(
                eng, kSlotMagic, [&](uint32_t, SlotBuffer& buf) noexcept {
                    ++buf.reuse_count;
                    val += ord;
                });

            lease.reset();

            auto* art = new (std::nothrow) PipelineArtifact{ord, val};
            if (art == nullptr || committer.submit(ord, art) != SLC_OK) {
                delete art;
            }
        });
        if (rc != SLC_OK && rc != SLC_PENDING) {
            return 1;
        }
    }

    if (grp.seal() != SLC_OK || grp.wait_sync() != SLC_OK || committer.wait_all() != SLC_OK) {
        return 1;
    }
    if (committed.size() != kItems) {
        return 1;
    }

    slc_committer_stats_t cs{};
    slc_gate_stats_t gs{};
    if (committer.stats(cs) != SLC_OK || gate.stats(gs) != SLC_OK) {
        return 1;
    }

    std::printf("cpp_raii_pipeline: committed=%u total_grants=%llu\n",
                cs.next_commit_ord, static_cast<unsigned long long>(gs.total_grants));

    if (grp.close() != SLC_OK || committer.close() != SLC_OK ||
        lane.close() != SLC_OK || gate.close() != SLC_OK || eng.close(5000) != SLC_OK) {
        return 1;
    }
    return 0;
}
