#include "fuzz_harness.h"

#include <sluice/sluice_c.h>

#include <algorithm>
#include <array>
#include <cstdint>
#include <cstring>

namespace {

using sluice_fuzz::FuzzContext;
using sluice_fuzz::FuzzCursor;

uint32_t pick_abi_version(FuzzCursor& cursor) noexcept {
    static constexpr uint32_t kKnownVersions[] = {
        0u,
        SLC_ABI_VERSION_1,
        SLC_ABI_VERSION_1_1,
        SLC_ABI_VERSION_1_2,
        SLC_ABI_VERSION_1_3,
        SLC_ABI_VERSION_1_4,
        SLC_ABI_VERSION_1_5,
        SLC_ABI_VERSION_1_6,
        SLC_ABI_VERSION_1_7,
        SLC_ABI_VERSION_1_8,
        SLC_ABI_VERSION_1_9,
        SLC_ABI_VERSION_1_10,
        0x00010B00u, /* future minor within major 1 */
        0x00020000u, /* wrong major 2 */
        0x00000700u, /* wrong major 0 */
        0xFFFFFFFFu,
    };
    const uint32_t roll = cursor.range_u32(0u, 18u);
    if (roll < 16u) {
        return kKnownVersions[roll];
    }
    return cursor.next_u32();
}

uint32_t pick_struct_size(FuzzCursor& cursor, uint32_t natural_size) noexcept {
    const uint32_t roll = cursor.range_u32(0u, 11u);
    switch (roll) {
    case 0u: return 0u;
    case 1u: return 3u;
    case 2u: return 4u;
    case 3u: return 7u;
    case 4u: return 8u;
    case 5u: return (natural_size > 1u) ? (natural_size - 1u) : 0u;
    case 6u: return natural_size;
    case 7u: return natural_size + 1u;
    case 8u: return natural_size + 16u;
    case 9u: return 512u;
    case 10u: return cursor.range_u32(0u, 512u);
    default: return natural_size;
    }
}

uint32_t pick_flags(FuzzCursor& cursor) noexcept {
    const uint32_t roll = cursor.range_u32(0u, 5u);
    if (roll == 0u) return 0u;
    if (roll == 1u) return 1u;
    if (roll == 2u) return 0x80000000u;
    if (roll == 3u) return 0xFFFFFFFFu;
    return cursor.next_u32();
}

slc_err_t dummy_sink64(uint64_t /*ord*/, void* /*art*/, void* /*ctx*/) { return SLC_OK; }
void dummy_timer_cb(void* /*ctx*/, slc_err_t /*ec*/, uint64_t /*tag*/) {}
slc_err_t dummy_init_permit(uint32_t /*pid*/, void* /*uctx*/, void** out) {
    if (out != nullptr) *out = nullptr;
    return SLC_OK;
}
void dummy_destroy_permit(uint32_t /*pid*/, void* /*uctx*/, void* /*pctx*/) {}
slc_err_t dummy_ws_init(uint32_t /*sid*/, void* /*uctx*/, void** out) {
    if (out != nullptr) *out = nullptr;
    return SLC_OK;
}
void dummy_ws_destroy(uint32_t /*sid*/, void* /*uctx*/, void* /*ws*/) {}

void check_options_init_fuzz(FuzzCursor& cursor, FuzzContext& ctx) {
    alignas(8) uint8_t buf[512];
    const uint8_t fill = cursor.next_u8();
    constexpr uint32_t kMinHdr = sizeof(uint32_t) * 2u;

    {
        std::memset(buf, fill, sizeof(buf));
        const uint32_t sz = pick_struct_size(cursor, sizeof(slc_engine_options_t));
        const slc_err_t rc = slc_engine_options_init(
            reinterpret_cast<slc_engine_options_t*>(buf), sz);
        if (sz >= kMinHdr) {
            FUZZ_CHECK(ctx, rc == SLC_OK);
            uint32_t written_sz = 0;
            std::memcpy(&written_sz, buf, sizeof(written_sz));
            FUZZ_CHECK(ctx, written_sz == sz);
        } else {
            FUZZ_CHECK(ctx, rc == SLC_ERR_ABI_MISMATCH);
        }
        (void)slc_engine_options_init(nullptr, sz);
    }
    {
        std::memset(buf, fill, sizeof(buf));
        const uint32_t sz = pick_struct_size(cursor, sizeof(slc_cq_options_t));
        const slc_err_t rc = slc_cq_options_init(
            reinterpret_cast<slc_cq_options_t*>(buf), sz);
        if (sz >= kMinHdr) {
            FUZZ_CHECK(ctx, rc == SLC_OK);
        } else {
            FUZZ_CHECK(ctx, rc == SLC_ERR_ABI_MISMATCH);
        }
        (void)slc_cq_options_init(nullptr, sz);
    }
    {
        std::memset(buf, fill, sizeof(buf));
        const uint32_t sz = pick_struct_size(cursor, sizeof(slc_gate_options_t));
        const slc_err_t rc = slc_gate_options_init(
            reinterpret_cast<slc_gate_options_t*>(buf), sz);
        if (sz >= kMinHdr) {
            FUZZ_CHECK(ctx, rc == SLC_OK);
        } else {
            FUZZ_CHECK(ctx, rc == SLC_ERR_ABI_MISMATCH);
        }
        (void)slc_gate_options_init(nullptr, sz);
    }
    {
        std::memset(buf, fill, sizeof(buf));
        const uint32_t sz = pick_struct_size(cursor, sizeof(slc_lane_options_t));
        const slc_err_t rc = slc_lane_options_init(
            reinterpret_cast<slc_lane_options_t*>(buf), sz);
        if (sz >= kMinHdr) {
            FUZZ_CHECK(ctx, rc == SLC_OK);
        } else {
            FUZZ_CHECK(ctx, rc == SLC_ERR_ABI_MISMATCH);
        }
        (void)slc_lane_options_init(nullptr, sz);
    }
    {
        std::memset(buf, fill, sizeof(buf));
        const uint32_t sz = pick_struct_size(cursor, sizeof(slc_committer_options_t));
        const slc_err_t rc = slc_committer_options_init(
            reinterpret_cast<slc_committer_options_t*>(buf), sz);
        if (sz >= kMinHdr) {
            FUZZ_CHECK(ctx, rc == SLC_OK);
        } else {
            FUZZ_CHECK(ctx, rc == SLC_ERR_ABI_MISMATCH);
        }
        (void)slc_committer_options_init(nullptr, sz);
    }
    {
        std::memset(buf, fill, sizeof(buf));
        const uint32_t sz = pick_struct_size(cursor, sizeof(slc_timer_options_t));
        const slc_err_t rc = slc_timer_options_init(
            reinterpret_cast<slc_timer_options_t*>(buf), sz);
        if (sz >= kMinHdr) {
            FUZZ_CHECK(ctx, rc == SLC_OK);
        } else {
            FUZZ_CHECK(ctx, rc == SLC_ERR_ABI_MISMATCH);
        }
        (void)slc_timer_options_init(nullptr, sz);
    }
    {
        std::memset(buf, fill, sizeof(buf));
        const uint32_t sz = pick_struct_size(cursor, sizeof(slc_op_attrs_t));
        const slc_err_t rc = slc_op_attrs_init(
            reinterpret_cast<slc_op_attrs_t*>(buf), sz);
        if (sz >= kMinHdr) {
            FUZZ_CHECK(ctx, rc == SLC_OK);
        } else {
            FUZZ_CHECK(ctx, rc == SLC_ERR_ABI_MISMATCH);
        }
        (void)slc_op_attrs_init(nullptr, sz);
    }
    {
        std::memset(buf, fill, sizeof(buf));
        const uint32_t sz = pick_struct_size(cursor, sizeof(slc_lane_ops_t));
        const slc_err_t rc = slc_lane_ops_init(
            reinterpret_cast<slc_lane_ops_t*>(buf), sz);
        if (sz >= kMinHdr) {
            FUZZ_CHECK(ctx, rc == SLC_OK);
        } else {
            FUZZ_CHECK(ctx, rc == SLC_ERR_ABI_MISMATCH);
        }
        (void)slc_lane_ops_init(nullptr, sz);
    }
    {
        std::memset(buf, fill, sizeof(buf));
        const uint32_t sz = pick_struct_size(cursor, sizeof(slc_slot_workspace_ops_t));
        const slc_err_t rc = slc_slot_workspace_ops_init(
            reinterpret_cast<slc_slot_workspace_ops_t*>(buf), sz);
        if (sz >= kMinHdr) {
            FUZZ_CHECK(ctx, rc == SLC_OK);
        } else {
            FUZZ_CHECK(ctx, rc == SLC_ERR_ABI_MISMATCH);
        }
        (void)slc_slot_workspace_ops_init(nullptr, sz);
    }
}

void run_fuzz(FuzzCursor& cursor, FuzzContext& ctx, uint64_t steps) {
    /* Create one lightweight base engine + children to fuzz get_stats/get_latency and *_create_ex. */
    slc_engine_options_t base_eopts{};
    FUZZ_CHECK(ctx, slc_engine_options_init(&base_eopts, sizeof(base_eopts)) == SLC_OK);
    base_eopts.compute_threads = 1u;
    base_eopts.flags = SLC_FLAG_LATENCY_HIST;
    slc_engine_t eng = nullptr;
    FUZZ_CHECK(ctx, slc_engine_create(&base_eopts, &eng) == SLC_OK);

    slc_cq_options_t base_cqopts{};
    FUZZ_CHECK(ctx, slc_cq_options_init(&base_cqopts, sizeof(base_cqopts)) == SLC_OK);
    slc_cq_t cq = nullptr;
    FUZZ_CHECK(ctx, slc_cq_create(&base_cqopts, &cq) == SLC_OK);

    slc_gate_t gate = nullptr;
    FUZZ_CHECK(ctx, slc_gate_create(eng, 1024, 256, true, &gate) == SLC_OK);

    slc_lane_t lane = nullptr;
    FUZZ_CHECK(ctx, slc_lane_create(eng, 2u, 1u, nullptr, &lane) == SLC_OK);

    slc_committer_options_t base_copts{};
    FUZZ_CHECK(ctx, slc_committer_options_init(&base_copts, sizeof(base_copts)) == SLC_OK);
    base_copts.total_items = 4u;
    base_copts.max_reorder_window = 2u;
    base_copts.sink_fn = dummy_sink64;
    slc_committer_t comm = nullptr;
    FUZZ_CHECK(ctx, slc_committer_create_ex(eng, &base_copts, &comm) == SLC_OK);

    slc_group_t grp = nullptr;
    FUZZ_CHECK(ctx, slc_group_create(eng, SLC_LANE_FAST, 0u, &grp) == SLC_OK);

    const uint64_t iter_count = std::min<uint64_t>(steps, cursor.from_libfuzzer_bytes() ? 16u : 256u);
    for (uint64_t i = 0u; i < iter_count; ++i) {
        ctx.step = i;
        const uint32_t op = cursor.range_u32(0u, 9u);

        if (op == 0u) {
            check_options_init_fuzz(cursor, ctx);
        } else if (op == 1u) {
            /* Engine create ABI fuzz (keep compute_threads=1 when valid to bound RAM/threads). */
            alignas(8) uint8_t storage[512];
            std::memset(storage, 0, sizeof(storage));
            auto* o = reinterpret_cast<slc_engine_options_t*>(storage);
            const uint32_t sz = pick_struct_size(cursor, sizeof(slc_engine_options_t));
            const uint32_t ver = pick_abi_version(cursor);
            const uint32_t fl = pick_flags(cursor);
            const uint32_t r0 = cursor.chance_pct(50u) ? 0u : cursor.next_u32();
            const uint32_t rf = cursor.chance_pct(70u) ? 0u : cursor.next_u32();
            o->struct_size = sz;
            o->abi_version = ver;
            o->compute_threads = 1u;
            o->worker_stack_bytes = 0u;
            o->fast_slow_weight_ratio = 3u;
            o->aging_threshold_seq = 64u;
            o->reserved_flags = rf;
            o->flags = fl;
            o->reserved0 = r0;
            if (cursor.chance_pct(15u)) {
                slc_slot_workspace_ops_t ws{};
                (void)slc_slot_workspace_ops_init(&ws, sizeof(ws));
                ws.struct_size = pick_struct_size(cursor, sizeof(ws));
                ws.abi_version = pick_abi_version(cursor);
                ws.init = dummy_ws_init;
                ws.destroy = dummy_ws_destroy;
                o->workspace_ops = &ws;
                slc_engine_t e = reinterpret_cast<slc_engine_t>(uintptr_t{0xDEAD});
                const slc_err_t rc = slc_engine_create(o, &e);
                if (rc < 0) {
                    FUZZ_CHECK(ctx, e == nullptr);
                } else {
                    FUZZ_CHECK(ctx, e != nullptr);
                    FUZZ_CHECK(ctx, slc_engine_destroy(e, 2000u) == SLC_OK);
                }
            } else {
                slc_engine_t e = reinterpret_cast<slc_engine_t>(uintptr_t{0xDEAD});
                const slc_err_t rc = slc_engine_create(o, &e);
                if (rc < 0) {
                    FUZZ_CHECK(ctx, e == nullptr);
                } else {
                    FUZZ_CHECK(ctx, e != nullptr);
                    FUZZ_CHECK(ctx, slc_engine_destroy(e, 2000u) == SLC_OK);
                }
                if (sz >= sizeof(slc_engine_options_t) &&
                    ((fl & ~SLC_FLAG_LATENCY_HIST) != 0u || r0 != 0u || rf != 0u)) {
                    FUZZ_CHECK(ctx, rc < 0);
                }
            }
        } else if (op == 2u) {
            /* CQ create ABI fuzz */
            alignas(8) uint8_t storage[512];
            std::memset(storage, 0, sizeof(storage));
            auto* o = reinterpret_cast<slc_cq_options_t*>(storage);
            const uint32_t sz = pick_struct_size(cursor, sizeof(slc_cq_options_t));
            o->struct_size = sz;
            o->abi_version = pick_abi_version(cursor);
            o->flags = pick_flags(cursor);
            o->reserved0 = cursor.chance_pct(50u) ? 0u : cursor.next_u32();
            slc_cq_t out = reinterpret_cast<slc_cq_t>(uintptr_t{0xDEAD});
            const slc_err_t rc = slc_cq_create(o, &out);
            if (rc < 0) {
                FUZZ_CHECK(ctx, out == nullptr);
            } else {
                FUZZ_CHECK(ctx, out != nullptr);
                FUZZ_CHECK(ctx, slc_cq_close(out) == SLC_OK);
                FUZZ_CHECK(ctx, slc_cq_destroy(out) == SLC_OK);
            }
            if (sz >= sizeof(slc_cq_options_t) && (o->flags != 0u || o->reserved0 != 0u)) {
                FUZZ_CHECK(ctx, rc < 0);
            }
        } else if (op == 3u) {
            /* Gate create_ex ABI fuzz (including SLUICE_1.9 max_cancel_groups & reserved2) */
            alignas(8) uint8_t storage[512];
            std::memset(storage, 0, sizeof(storage));
            auto* o = reinterpret_cast<slc_gate_options_t*>(storage);
            const uint32_t sz = pick_struct_size(cursor, sizeof(slc_gate_options_t));
            o->struct_size = sz;
            o->abi_version = pick_abi_version(cursor);
            o->total_bytes = 256;
            o->fast_reserve_bytes = 64;
            o->clamp_oversized = cursor.next_bool() ? 1u : 0u;
            o->flags = pick_flags(cursor);
            o->reserved0 = cursor.chance_pct(50u) ? 0u : cursor.next_u32();
            o->prealloc_lease_slots = cursor.chance_pct(70u) ? 0u : cursor.range_u32(0u, 32u);
            o->reserved1 = cursor.chance_pct(50u) ? 0u : cursor.next_u32();
            o->max_cancel_groups = cursor.chance_pct(25u)
                                       ? ((1u << 20) + cursor.range_u32(1u, 16u))
                                       : cursor.range_u32(0u, 64u);
            o->reserved2 = cursor.chance_pct(55u) ? 0u : cursor.next_u32();
            slc_gate_t out = reinterpret_cast<slc_gate_t>(uintptr_t{0xDEAD});
            const slc_err_t rc = slc_gate_create_ex(eng, o, &out);
            if (rc < 0) {
                FUZZ_CHECK(ctx, out == nullptr);
            } else {
                FUZZ_CHECK(ctx, out != nullptr);
                FUZZ_CHECK(ctx, slc_gate_destroy(out) == SLC_OK);
            }
            if (sz >= sizeof(slc_gate_options_t) &&
                ((o->flags & ~SLC_FLAG_LATENCY_HIST) != 0u || o->reserved0 != 0u ||
                 o->reserved1 != 0u || o->reserved2 != 0u || o->max_cancel_groups > (1u << 20))) {
                FUZZ_CHECK(ctx, rc < 0);
            }
        } else if (op == 4u) {
            /* Lane create_ex ABI fuzz (including SLUICE_1.9 max_cancel_groups & reserved0) */
            alignas(8) uint8_t storage[512];
            std::memset(storage, 0, sizeof(storage));
            auto* o = reinterpret_cast<slc_lane_options_t*>(storage);
            const uint32_t sz = pick_struct_size(cursor, sizeof(slc_lane_options_t));
            o->struct_size = sz;
            o->abi_version = pick_abi_version(cursor);
            o->capacity_k = 2u;
            o->fast_reserve_k = 1u;
            o->flags = pick_flags(cursor);
            o->max_cancel_groups = cursor.chance_pct(25u)
                                       ? ((1u << 20) + cursor.range_u32(1u, 16u))
                                       : cursor.range_u32(0u, 64u);
            o->reserved0 = cursor.chance_pct(55u) ? 0u : cursor.next_u32();
            slc_lane_ops_t lops{};
            if (cursor.chance_pct(25u)) {
                (void)slc_lane_ops_init(&lops, sizeof(lops));
                lops.struct_size = pick_struct_size(cursor, sizeof(lops));
                lops.abi_version = pick_abi_version(cursor);
                lops.init_permit = dummy_init_permit;
                lops.destroy_permit = dummy_destroy_permit;
                o->ops = &lops;
            }
            slc_lane_t out = reinterpret_cast<slc_lane_t>(uintptr_t{0xDEAD});
            const slc_err_t rc = slc_lane_create_ex(eng, o, &out);
            if (rc < 0) {
                FUZZ_CHECK(ctx, out == nullptr);
            } else {
                FUZZ_CHECK(ctx, out != nullptr);
                FUZZ_CHECK(ctx, slc_lane_destroy(out) == SLC_OK);
            }
            if (sz >= sizeof(slc_lane_options_t) &&
                (o->reserved0 != 0u || o->max_cancel_groups > (1u << 20))) {
                FUZZ_CHECK(ctx, rc < 0);
            }
        } else if (op == 5u) {
            /* Committer create_ex ABI fuzz (including SLUICE_1.9 max_window_watches & reserved1) */
            alignas(8) uint8_t storage[512];
            std::memset(storage, 0, sizeof(storage));
            auto* o = reinterpret_cast<slc_committer_options_t*>(storage);
            const uint32_t sz = pick_struct_size(cursor, sizeof(slc_committer_options_t));
            o->struct_size = sz;
            o->abi_version = pick_abi_version(cursor);
            o->total_items = 2u;
            o->max_reorder_window = 1u;
            o->drain_mode = cursor.next_bool() ? SLC_COMMITTER_DRAIN_ENGINE_P0 : SLC_COMMITTER_DRAIN_MANUAL_PULL;
            o->sink_fn = dummy_sink64;
            o->flags = pick_flags(cursor);
            o->reserved0 = cursor.chance_pct(50u) ? 0u : cursor.next_u32();
            o->max_window_watches = cursor.chance_pct(25u)
                                        ? (4096u + cursor.range_u32(1u, 64u))
                                        : cursor.range_u32(0u, 64u);
            o->reserved1 = cursor.chance_pct(55u) ? 0u : cursor.next_u32();
            slc_committer_t out = reinterpret_cast<slc_committer_t>(uintptr_t{0xDEAD});
            const slc_err_t rc = slc_committer_create_ex(eng, o, &out);
            if (rc < 0) {
                FUZZ_CHECK(ctx, out == nullptr);
            } else {
                FUZZ_CHECK(ctx, out != nullptr);
                FUZZ_CHECK(ctx, slc_committer_destroy(out) == SLC_OK);
            }
            if (sz >= sizeof(slc_committer_options_t) &&
                (o->flags != 0u || o->reserved0 != 0u || o->reserved1 != 0u ||
                 o->max_window_watches > 4096u)) {
                FUZZ_CHECK(ctx, rc < 0);
            }
        } else if (op == 6u) {
            /* Timer create ABI fuzz */
            alignas(8) uint8_t storage[512];
            std::memset(storage, 0, sizeof(storage));
            auto* o = reinterpret_cast<slc_timer_options_t*>(storage);
            const uint32_t sz = pick_struct_size(cursor, sizeof(slc_timer_options_t));
            o->struct_size = sz;
            o->abi_version = pick_abi_version(cursor);
            o->cb_or_null = dummy_timer_cb;
            o->flags = pick_flags(cursor);
            o->reserved0 = cursor.chance_pct(50u) ? 0u : cursor.next_u32();
            slc_timer_t out = reinterpret_cast<slc_timer_t>(uintptr_t{0xDEAD});
            const slc_err_t rc = slc_timer_create(eng, o, &out);
            if (rc < 0) {
                FUZZ_CHECK(ctx, out == nullptr);
            } else {
                FUZZ_CHECK(ctx, out != nullptr);
                FUZZ_CHECK(ctx, slc_timer_destroy(out) == SLC_OK);
            }
            if (sz >= sizeof(slc_timer_options_t) && (o->flags != 0u || o->reserved0 != 0u)) {
                FUZZ_CHECK(ctx, rc < 0);
            }
        } else if (op == 7u) {
            /* All 6 slc_*_get_stats() ABI fuzz */
            alignas(8) uint8_t buf[512];
            std::memset(buf, 0xA5, sizeof(buf));
            auto write_hdr = [&](uint32_t sz, uint32_t ver) {
                std::memcpy(buf, &sz, sizeof(sz));
                std::memcpy(buf + 4u, &ver, sizeof(ver));
            };
            const uint32_t ver = pick_abi_version(cursor);

            write_hdr(pick_struct_size(cursor, sizeof(slc_engine_stats_t)), ver);
            (void)slc_engine_get_stats(eng, reinterpret_cast<slc_engine_stats_t*>(buf));

            write_hdr(pick_struct_size(cursor, sizeof(slc_gate_stats_t)), ver);
            (void)slc_gate_get_stats(gate, reinterpret_cast<slc_gate_stats_t*>(buf));

            write_hdr(pick_struct_size(cursor, sizeof(slc_lane_stats_t)), ver);
            (void)slc_lane_get_stats(lane, reinterpret_cast<slc_lane_stats_t*>(buf));

            write_hdr(pick_struct_size(cursor, sizeof(slc_committer_stats_t)), ver);
            (void)slc_committer_get_stats(comm, reinterpret_cast<slc_committer_stats_t*>(buf));

            write_hdr(pick_struct_size(cursor, sizeof(slc_group_stats_t)), ver);
            (void)slc_group_get_stats(grp, reinterpret_cast<slc_group_stats_t*>(buf));

            write_hdr(pick_struct_size(cursor, sizeof(slc_cq_stats_t)), ver);
            (void)slc_cq_get_stats(cq, reinterpret_cast<slc_cq_stats_t*>(buf));
        } else if (op == 8u) {
            /* All 3 slc_*_get_latency() ABI fuzz */
            alignas(8) uint8_t buf1[512];
            alignas(8) uint8_t buf2[512];
            std::memset(buf1, 0x5A, sizeof(buf1));
            std::memset(buf2, 0x5A, sizeof(buf2));
            const uint32_t sz1 = pick_struct_size(cursor, sizeof(slc_latency_hist_t));
            const uint32_t sz2 = pick_struct_size(cursor, sizeof(slc_latency_hist_t));
            const uint32_t v1 = pick_abi_version(cursor);
            const uint32_t v2 = pick_abi_version(cursor);
            std::memcpy(buf1, &sz1, sizeof(sz1));
            std::memcpy(buf1 + 4u, &v1, sizeof(v1));
            std::memcpy(buf2, &sz2, sizeof(sz2));
            std::memcpy(buf2 + 4u, &v2, sizeof(v2));

            (void)slc_engine_get_latency(
                eng,
                cursor.chance_pct(10u) ? nullptr : reinterpret_cast<slc_latency_hist_t*>(buf1),
                cursor.chance_pct(10u) ? nullptr : reinterpret_cast<slc_latency_hist_t*>(buf2));
            (void)slc_gate_get_latency(
                gate,
                cursor.chance_pct(10u) ? nullptr : reinterpret_cast<slc_latency_hist_t*>(buf1));
            (void)slc_lane_get_latency(
                lane,
                cursor.chance_pct(10u) ? nullptr : reinterpret_cast<slc_latency_hist_t*>(buf1),
                cursor.chance_pct(10u) ? nullptr : reinterpret_cast<slc_latency_hist_t*>(buf2));
        } else {
            /* SLUICE_1.9 slc_engine_batch_item_t (non-zero reserved/invalid fields) & slc_committer_batch_item_t */
            auto noop_work = +[](uint32_t, void*, void*) {};
            size_t sub = 99u;
            FUZZ_CHECK(ctx, slc_engine_post_batch(eng, nullptr, 0u, &sub) == SLC_OK && sub == 0u);
            FUZZ_CHECK(ctx, slc_engine_post_batch(eng, nullptr, 1u, &sub) == SLC_ERR_INVALID_ARG && sub == 0u);

            slc_engine_batch_item_t eitems[2]{};
            eitems[0].fn = noop_work;
            eitems[0].prio = SLC_PRIO_P1_COMPUTE;
            eitems[0].lane_cls = SLC_LANE_FAST;
            eitems[1] = eitems[0];
            const uint32_t emut = cursor.range_u32(0u, 4u);
            if (emut == 0u) {
                /* Non-zero reserved byte MUST be rejected with SLC_ERR_INVALID_ARG and 0 submitted */
                const size_t ridx = static_cast<size_t>(cursor.range_u32(0u, 5u));
                eitems[1].reserved[ridx] = static_cast<uint8_t>(cursor.range_u32(1u, 255u));
                sub = 99u;
                FUZZ_CHECK(ctx, slc_engine_post_batch(eng, eitems, 2u, &sub) == SLC_ERR_INVALID_ARG);
                FUZZ_CHECK(ctx, sub == 0u);
            } else if (emut == 1u) {
                /* NULL fn rejected */
                eitems[1].fn = nullptr;
                sub = 99u;
                FUZZ_CHECK(ctx, slc_engine_post_batch(eng, eitems, 2u, &sub) == SLC_ERR_INVALID_ARG);
                FUZZ_CHECK(ctx, sub == 0u);
            } else if (emut == 2u) {
                /* Invalid prio rejected */
                eitems[1].prio = static_cast<slc_priority_t>(cursor.range_u32(3u, 15u));
                sub = 99u;
                FUZZ_CHECK(ctx, slc_engine_post_batch(eng, eitems, 2u, &sub) == SLC_ERR_INVALID_ARG);
                FUZZ_CHECK(ctx, sub == 0u);
            } else if (emut == 3u) {
                /* Invalid lane_cls rejected */
                eitems[1].lane_cls = static_cast<slc_lane_class_t>(cursor.range_u32(2u, 15u));
                sub = 99u;
                FUZZ_CHECK(ctx, slc_engine_post_batch(eng, eitems, 2u, &sub) == SLC_ERR_INVALID_ARG);
                FUZZ_CHECK(ctx, sub == 0u);
            } else {
                /* Valid 1-item pooled batch */
                sub = 99u;
                FUZZ_CHECK(ctx, slc_engine_post_batch(eng, eitems, 1u, &sub) == SLC_OK && sub == 1u);
            }

            /* slc_committer_batch_item_t out-of-bounds / NULL / truncated mutations */
            sub = 99u;
            FUZZ_CHECK(ctx, slc_committer_complete_batch(comm, nullptr, 0u, &sub) == SLC_OK && sub == 0u);
            FUZZ_CHECK(ctx, slc_committer_complete_batch(comm, nullptr, 1u, &sub) == SLC_ERR_INVALID_ARG && sub == 0u);

            slc_committer_batch_item_t citems[2]{};
            const uint32_t cmut = cursor.range_u32(0u, 2u);
            if (cmut == 0u) {
                citems[0].ordinal = UINT64_MAX;
                citems[1].ordinal = 0u;
                sub = 99u;
                FUZZ_CHECK(ctx, slc_committer_complete_batch(comm, citems, 2u, &sub) == SLC_ERR_INVALID_ARG);
                FUZZ_CHECK(ctx, sub == 0u);
            } else if (cmut == 1u) {
                /* Exceeds base_copts.total_items (4) -> rejected with 0 submitted */
                citems[0].ordinal = 4u + static_cast<uint64_t>(cursor.range_u32(0u, 16u));
                sub = 99u;
                const slc_err_t crc = slc_committer_complete_batch(comm, citems, 1u, &sub);
                FUZZ_CHECK(ctx, crc < 0 && sub == 0u);
            } else {
                /* Exceeds base_copts.max_reorder_window (2) -> SLC_ERR_BUSY with 0 submitted */
                citems[0].ordinal = 2u;
                sub = 99u;
                const slc_err_t crc = slc_committer_complete_batch(comm, citems, 1u, &sub);
                FUZZ_CHECK(ctx, crc == SLC_ERR_BUSY && sub == 0u);
            }
        }
    }

    FUZZ_CHECK(ctx, slc_group_seal(grp) == SLC_OK);
    FUZZ_CHECK(ctx, slc_group_wait_sync(grp, nullptr, nullptr) == SLC_OK);
    FUZZ_CHECK(ctx, slc_group_destroy(grp) == SLC_OK);
    FUZZ_CHECK(ctx, slc_committer_destroy(comm) == SLC_OK);
    FUZZ_CHECK(ctx, slc_lane_destroy(lane) == SLC_OK);
    FUZZ_CHECK(ctx, slc_gate_destroy(gate) == SLC_OK);
    FUZZ_CHECK(ctx, slc_cq_close(cq) == SLC_OK);
    FUZZ_CHECK(ctx, slc_cq_destroy(cq) == SLC_OK);
    FUZZ_CHECK(ctx, slc_engine_destroy(eng, 5000u) == SLC_OK);
}

} // namespace

SLUICE_FUZZ_ENTRYPOINT("abi_negotiation",
                       UINT64_C(0xAB10000100000001),
                       64u,
                       8u,
                       run_fuzz)
