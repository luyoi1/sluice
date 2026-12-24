#ifndef SLUICE_CORE_INTERNAL_HELPERS_H
#define SLUICE_CORE_INTERNAL_HELPERS_H

#include "core/platform_thread.h"
#include "core/priority_pool.h"

#include <sluice/sluice_c.h>

#include <cassert>
#include <cstddef>
#include <cstdint>

namespace sluice {
namespace core {

/*
 * Valid versioned prefix sizes for caller-supplied slc_op_attrs_t across
 * ByteGate, ResourceLane, and EngineCore::timer_arm_op.
 */
inline constexpr size_t kOpAttrsBoundaries[] = {
    offsetof(slc_op_attrs_t, abi_version) + sizeof(uint32_t),
    offsetof(slc_op_attrs_t, priority_key) + sizeof(uint64_t),
    offsetof(slc_op_attrs_t, queue_deadline_ms) + sizeof(uint64_t),
    offsetof(slc_op_attrs_t, cq_or_null) + sizeof(slc_cq_t),
    offsetof(slc_op_attrs_t, user_tag) + sizeof(uint64_t),
    sizeof(slc_op_attrs_t),
};

inline uint64_t saturating_add_u64(uint64_t a, uint64_t b) noexcept {
    return (b > UINT64_MAX - a) ? UINT64_MAX : (a + b);
}

inline uint64_t saturating_add_ms(uint64_t now_ms, uint64_t delta_ms) noexcept {
    return saturating_add_u64(now_ms, delta_ms);
}

/*
 * Shared 20/24/20-bit generational tagged token layout used by both
 * ByteGate lease tokens (slc_lease_token_t) and ResourceLane permit tokens
 * (slc_permit_token_t):
 *   bits [63:44] : 20-bit non-zero instance tag (gate_tag / lane_tag)
 *   bits [43:20] : 24-bit non-zero generation counter
 *   bits [19:0]  : 20-bit slot / permit index (0 .. 2^20 - 1)
 */
inline constexpr uint32_t kTokenIdxBits  = 20u;
inline constexpr uint32_t kTokenGenBits  = 24u;
inline constexpr uint32_t kTokenTagBits  = 20u;
inline constexpr uint32_t kTokenIdxMask  = (1u << kTokenIdxBits) - 1u;
inline constexpr uint32_t kTokenGenMask  = (1u << kTokenGenBits) - 1u;
inline constexpr uint32_t kTokenTagMask  = (1u << kTokenTagBits) - 1u;
inline constexpr uint32_t kTokenGenShift = kTokenIdxBits;
inline constexpr uint32_t kTokenTagShift = kTokenIdxBits + kTokenGenBits;
inline constexpr uint32_t kTokenMaxSlots = (1u << kTokenIdxBits);

struct UnpackedTaggedToken {
    uint32_t tag;
    uint32_t gen;
    uint32_t idx;
};

inline uint32_t compute_nonzero_token_tag(uint32_t salt) noexcept {
    const uint32_t tag = salt & kTokenTagMask;
    return (tag == 0u) ? 1u : tag;
}

inline uint32_t initial_token_gen(uint32_t salt_or_tag, uint32_t idx) noexcept {
    const uint32_t perm = ((idx * 0x9E3779u) ^ salt_or_tag) & ((1u << 23u) - 1u);
    return (perm << 1u) | 1u;
}

inline uint32_t next_nonzero_token_gen(uint32_t gen) noexcept {
    const uint32_t next = (gen + 1u) & kTokenGenMask;
    return (next == 0u) ? 1u : next;
}

inline uint64_t pack_tagged_token(uint32_t tag, uint32_t idx, uint32_t gen) noexcept {
    assert(tag != 0u && tag <= kTokenTagMask);
    assert(gen != 0u && gen <= kTokenGenMask);
    assert(idx <= kTokenIdxMask);
    return (static_cast<uint64_t>(tag & kTokenTagMask) << kTokenTagShift) |
           (static_cast<uint64_t>(gen & kTokenGenMask) << kTokenGenShift) |
           static_cast<uint64_t>(idx & kTokenIdxMask);
}

inline UnpackedTaggedToken unpack_tagged_token(uint64_t token) noexcept {
    return UnpackedTaggedToken{
        static_cast<uint32_t>((token >> kTokenTagShift) & kTokenTagMask),
        static_cast<uint32_t>((token >> kTokenGenShift) & kTokenGenMask),
        static_cast<uint32_t>(token & kTokenIdxMask),
    };
}

/*
 * Shared zero-allocation TraceRing event emitters for core primitives.
 */
inline void emit_primitive_trace(EngineCore* engine,
                                 uint32_t mask_bit,
                                 uint8_t kind,
                                 uint8_t primitive,
                                 uint32_t obj_id,
                                 uint32_t grp_obj_id,
                                 uint32_t ordinal,
                                 uint64_t ticket_id,
                                 uint64_t cause_id,
                                 uint64_t trace_id,
                                 slc_err_t status_code,
                                 uint8_t wait_reason,
                                 uint8_t wake_reason,
                                 uint8_t cancel_src,
                                 uint8_t lane_cls,
                                 uint8_t flags,
                                 uint8_t prio = 0xFFu) noexcept {
    if (!engine->trace_enabled(mask_bit)) {
        return;
    }
    slc_trace_event_t ev{};
    ev.ts_ns = monotonic_now_ns();
    ev.ticket_id = ticket_id;
    ev.cause_id = cause_id;
    ev.trace_id = trace_id;
    ev.obj_id = obj_id;
    ev.group_id = grp_obj_id;
    ev.ordinal = ordinal;
    ev.status_code = status_code;
    ev.kind = kind;
    ev.primitive = primitive;
    ev.wait_reason = wait_reason;
    ev.wake_reason = wake_reason;
    ev.cancel_source = cancel_src;
    ev.lane_cls = lane_cls;
    ev.prio = prio;
    ev.flags = flags;
    engine->trace_emit(ev);
}

inline uint64_t emit_primitive_cancel_trigger(EngineCore* engine,
                                              uint8_t primitive,
                                              uint32_t obj_id,
                                              uint32_t grp_obj_id,
                                              uint32_t ordinal,
                                              uint64_t ticket_id,
                                              uint64_t trace_id,
                                              slc_err_t status_code,
                                              uint8_t cancel_src) noexcept {
    if (!engine->trace_enabled(SLC_TRACE_MASK_CANCEL)) {
        return 0u;
    }
    const uint64_t cause_id = engine->trace_next_cause_id();
    slc_trace_event_t ev{};
    ev.ts_ns = monotonic_now_ns();
    ev.ticket_id = ticket_id;
    ev.cause_id = cause_id;
    ev.trace_id = trace_id;
    ev.obj_id = obj_id;
    ev.group_id = grp_obj_id;
    ev.ordinal = ordinal;
    ev.status_code = status_code;
    ev.kind = SLC_TRACE_EV_CANCEL_TRIGGER;
    ev.primitive = primitive;
    ev.cancel_source = cancel_src;
    ev.lane_cls = 0xFFu;
    ev.prio = 0xFFu;
    engine->trace_emit(ev);
    return cause_id;
}

} // namespace core
} // namespace sluice

#endif // SLUICE_CORE_INTERNAL_HELPERS_H
