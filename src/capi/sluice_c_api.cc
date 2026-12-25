#include <sluice/sluice_c.h>

#include "core/abi_utils.h"
#include "core/byte_gate.h"
#include "core/completion_queue.h"
#include "core/group_core.h"
#include "core/op_state.h"
#include "core/ordered_committer.h"
#include "core/priority_pool.h"
#include "core/resource_lane.h"
#include "core/timer_core.h"
#include "core/worker_slot.h"

#include <algorithm>
#include <cstddef>
#include <cstdint>
#include <cstring>

static_assert(sizeof(slc_op_storage_t) == 256, "slc_op_storage_t must be 256 bytes");
static_assert(alignof(slc_op_storage_t) >= 8, "slc_op_storage_t must be at least 8-byte aligned");
static_assert(sizeof(slc_cq_node_t) == 48, "slc_cq_node_t must be 48 bytes");
static_assert(alignof(slc_cq_node_t) == 8, "slc_cq_node_t must be 8-byte aligned");
static_assert(sizeof(slc_cq_event_t) == 40, "slc_cq_event_t must be 40 bytes");
static_assert((sizeof(void*) == 8u && sizeof(slc_cq_options_t) == 32u) ||
              (sizeof(void*) == 4u && sizeof(slc_cq_options_t) == 24u),
              "slc_cq_options_t must be 32 bytes (64-bit) or 24 bytes (32-bit)");
static_assert(sizeof(slc_op_attrs_t) == 48, "slc_op_attrs_t must be 48 bytes in SLUICE_1.6");
constexpr size_t kOpAttrsV13Size =
    offsetof(slc_op_attrs_t, user_tag) + sizeof(uint64_t);
static_assert(kOpAttrsV13Size == 40u, "SLUICE_1.3 slc_op_attrs_t prefix must remain 40 bytes");
static_assert(offsetof(slc_op_attrs_t, trace_id) == 40u,
              "slc_op_attrs_t::trace_id must be at offset 40");
constexpr size_t kEngineOptsV10Size =
    offsetof(slc_engine_options_t, workspace_ops) + sizeof(const slc_slot_workspace_ops_t*);
constexpr size_t kEngineOptsV16Size =
    offsetof(slc_engine_options_t, trace_init_mask) + sizeof(uint32_t);
static_assert((sizeof(void*) == 8u && kEngineOptsV10Size == 64u &&
               offsetof(slc_engine_options_t, trace_ring_capacity) == 64u &&
               offsetof(slc_engine_options_t, trace_init_mask) == 68u &&
               kEngineOptsV16Size == 72u &&
               offsetof(slc_engine_options_t, flags) == 72u &&
               offsetof(slc_engine_options_t, reserved0) == 76u &&
               sizeof(slc_engine_options_t) == 80u) ||
              (sizeof(void*) == 4u && kEngineOptsV10Size == 40u &&
               offsetof(slc_engine_options_t, trace_ring_capacity) == 40u &&
               offsetof(slc_engine_options_t, trace_init_mask) == 44u &&
               kEngineOptsV16Size == 48u &&
               offsetof(slc_engine_options_t, flags) == 48u &&
               offsetof(slc_engine_options_t, reserved0) == 52u &&
               sizeof(slc_engine_options_t) == 56u),
              "slc_engine_options_t must have zero implicit padding on 32/64-bit ABIs");
static_assert((sizeof(void*) == 8u && sizeof(slc_timer_options_t) == 32u &&
               offsetof(slc_timer_options_t, cb_or_null) == 8u &&
               offsetof(slc_timer_options_t, cq_or_null) == 16u &&
               offsetof(slc_timer_options_t, flags) == 24u &&
               offsetof(slc_timer_options_t, reserved0) == 28u) ||
              (sizeof(void*) == 4u && sizeof(slc_timer_options_t) == 24u &&
               offsetof(slc_timer_options_t, cb_or_null) == 8u &&
               offsetof(slc_timer_options_t, cq_or_null) == 12u &&
               offsetof(slc_timer_options_t, flags) == 16u &&
               offsetof(slc_timer_options_t, reserved0) == 20u),
              "slc_timer_options_t must have zero implicit padding on 32/64-bit ABIs");
static_assert(sizeof(slc_cq_stats_t) == 72u && alignof(slc_cq_stats_t) == 8u,
              "slc_cq_stats_t must be fixed 72 bytes with 8-byte alignment");
static_assert(offsetof(slc_cq_stats_t, closed) == 8u &&
              offsetof(slc_cq_stats_t, reserved0) == 12u &&
              offsetof(slc_cq_stats_t, active_bindings) == 16u &&
              offsetof(slc_cq_stats_t, pending_events) == 24u &&
              offsetof(slc_cq_stats_t, posted_events) == 32u &&
              offsetof(slc_cq_stats_t, popped_events) == 40u &&
              offsetof(slc_cq_stats_t, dropped_events) == 48u &&
              offsetof(slc_cq_stats_t, wake_count) == 56u &&
              offsetof(slc_cq_stats_t, transient_empty_count) == 64u,
              "slc_cq_stats_t field offsets must match SLUICE_1.7 ABI");
static_assert(sizeof(slc_trace_event_t) == 64u && alignof(slc_trace_event_t) == 8u,
              "slc_trace_event_t must be fixed 64 bytes with 8-byte alignment");
static_assert(offsetof(slc_trace_event_t, event_seq) == 0u, "event_seq @0");
static_assert(offsetof(slc_trace_event_t, ts_ns) == 8u, "ts_ns @8");
static_assert(offsetof(slc_trace_event_t, ticket_id) == 16u, "ticket_id @16");
static_assert(offsetof(slc_trace_event_t, cause_id) == 24u, "cause_id @24");
static_assert(offsetof(slc_trace_event_t, trace_id) == 32u, "trace_id @32");
static_assert(offsetof(slc_trace_event_t, obj_id) == 40u, "obj_id @40");
static_assert(offsetof(slc_trace_event_t, group_id) == 44u, "group_id @44");
static_assert(offsetof(slc_trace_event_t, ordinal) == 48u, "ordinal @48");
static_assert(offsetof(slc_trace_event_t, status_code) == 52u, "status_code @52");
static_assert(offsetof(slc_trace_event_t, kind) == 56u, "kind @56");
static_assert(offsetof(slc_trace_event_t, primitive) == 57u, "primitive @57");
static_assert(offsetof(slc_trace_event_t, wait_reason) == 58u, "wait_reason @58");
static_assert(offsetof(slc_trace_event_t, wake_reason) == 59u, "wake_reason @59");
static_assert(offsetof(slc_trace_event_t, cancel_source) == 60u, "cancel_source @60");
static_assert(offsetof(slc_trace_event_t, lane_cls) == 61u, "lane_cls @61");
static_assert(offsetof(slc_trace_event_t, prio) == 62u, "prio @62");
static_assert(offsetof(slc_trace_event_t, flags) == 63u, "flags @63");
constexpr size_t kGateOptsV13Size =
    offsetof(slc_gate_options_t, reserved0) + sizeof(uint32_t);
constexpr size_t kGateOptsV14Size =
    offsetof(slc_gate_options_t, reserved1) + sizeof(uint32_t);
static_assert(kGateOptsV13Size == 56u, "SLUICE_1.3 slc_gate_options_t prefix must remain 56 bytes");
static_assert(offsetof(slc_gate_options_t, prealloc_lease_slots) == 56u,
              "slc_gate_options_t::prealloc_lease_slots must be at offset 56");
static_assert(offsetof(slc_gate_options_t, reserved1) == 60u,
              "slc_gate_options_t::reserved1 must be at offset 60");
static_assert(kGateOptsV14Size == 64u, "SLUICE_1.4 slc_gate_options_t prefix must remain 64 bytes");
static_assert(offsetof(slc_gate_options_t, max_cancel_groups) == 64u,
              "slc_gate_options_t::max_cancel_groups must be at offset 64");
static_assert(offsetof(slc_gate_options_t, reserved2) == 68u,
              "slc_gate_options_t::reserved2 must be at offset 68");
static_assert(sizeof(slc_gate_options_t) == 72u, "slc_gate_options_t must be 72 bytes in SLUICE_1.9");
static_assert(sizeof(slc_task_node_t) == 128u, "slc_task_node_t must be 128 bytes");
static_assert(alignof(slc_task_node_t) >= 8u, "slc_task_node_t must be at least 8-byte aligned");
static_assert(offsetof(slc_task_node_t, opaque_init_tag) == 0u,
              "slc_task_node_t::opaque_init_tag must be at offset 0");
static_assert(offsetof(slc_task_node_t, opaque_storage) == 8u,
              "slc_task_node_t::opaque_storage must be at offset 8");
static_assert((offsetof(slc_task_node_t, opaque_storage) % alignof(sluice::core::TaskNode)) == 0u,
              "opaque_storage offset must satisfy TaskNode alignment");
static_assert(offsetof(slc_lane_permit_t, token) == 0u,
              "slc_lane_permit_t::token must be at offset 0");
static_assert(offsetof(slc_lane_permit_t, permit_id) == 8u,
              "slc_lane_permit_t::permit_id must be at offset 8");
static_assert(offsetof(slc_lane_permit_t, reserved0) == 12u,
              "slc_lane_permit_t::reserved0 must be at offset 12");
static_assert(offsetof(slc_lane_permit_t, permit_ctx) == 16u,
              "slc_lane_permit_t::permit_ctx must be at offset 16");
static_assert(sizeof(slc_lane_permit_t) == 24u || sizeof(void*) != 8u,
              "slc_lane_permit_t must be 24 bytes on 64-bit platforms");
constexpr size_t kLaneOptsV13Size =
    offsetof(slc_lane_options_t, flags) + sizeof(uint32_t);
static_assert((sizeof(void*) == 8u && kLaneOptsV13Size == 40u &&
               offsetof(slc_lane_options_t, max_cancel_groups) == 40u &&
               offsetof(slc_lane_options_t, reserved0) == 44u &&
               sizeof(slc_lane_options_t) == 48u) ||
              (sizeof(void*) == 4u && kLaneOptsV13Size == 36u &&
               offsetof(slc_lane_options_t, max_cancel_groups) == 36u &&
               offsetof(slc_lane_options_t, reserved0) == 40u &&
               sizeof(slc_lane_options_t) == 44u),
              "slc_lane_options_t must be 48 bytes (64-bit) or 44 bytes (32-bit) in SLUICE_1.9");
static_assert(sizeof(slc_latency_hist_t) == 224, "slc_latency_hist_t must be 224 bytes");
static_assert(sizeof(slc_gate_stats_t) == 112, "slc_gate_stats_t must be 112 bytes");
static_assert(sizeof(slc_err_t) == sizeof(int32_t) && sizeof(slc_err_t) == 4u &&
              alignof(slc_err_t) == 4u, "slc_err_t must be fixed 4-byte int32_t");
static_assert(offsetof(slc_committer_options_t, total_items) == 8u, "total_items @8");
static_assert(offsetof(slc_committer_options_t, max_reorder_window) == 16u, "window @16");
static_assert(offsetof(slc_committer_options_t, drain_mode) == 20u, "drain_mode @20");
static_assert(offsetof(slc_committer_options_t, sink_fn) == 24u, "sink_fn @24");
constexpr size_t kCommitterOptsV15Size =
    offsetof(slc_committer_options_t, reserved0) + sizeof(uint32_t);
static_assert((sizeof(void*) == 8u && kCommitterOptsV15Size == 88u &&
               offsetof(slc_committer_options_t, ready_user_ctx) == 64u &&
               offsetof(slc_committer_options_t, ready_user_tag) == 72u &&
               offsetof(slc_committer_options_t, flags) == 80u &&
               offsetof(slc_committer_options_t, reserved0) == 84u &&
               offsetof(slc_committer_options_t, max_window_watches) == 88u &&
               offsetof(slc_committer_options_t, reserved1) == 92u &&
               sizeof(slc_committer_options_t) == 96u) ||
              (sizeof(void*) == 4u && kCommitterOptsV15Size == 64u &&
               offsetof(slc_committer_options_t, ready_user_ctx) == 44u &&
               offsetof(slc_committer_options_t, ready_user_tag) == 48u &&
               offsetof(slc_committer_options_t, flags) == 56u &&
               offsetof(slc_committer_options_t, reserved0) == 60u &&
               offsetof(slc_committer_options_t, max_window_watches) == 64u &&
               offsetof(slc_committer_options_t, reserved1) == 68u &&
               sizeof(slc_committer_options_t) == 72u),
              "slc_committer_options_t must have zero implicit padding on 32/64-bit ABIs");
static_assert((sizeof(void*) == 8u && sizeof(slc_engine_batch_item_t) == 40u &&
               offsetof(slc_engine_batch_item_t, fn) == 8u &&
               offsetof(slc_engine_batch_item_t, task_ctx) == 16u &&
               offsetof(slc_engine_batch_item_t, destroy_ctx) == 24u &&
               offsetof(slc_engine_batch_item_t, prio) == 32u &&
               offsetof(slc_engine_batch_item_t, lane_cls) == 33u &&
               offsetof(slc_engine_batch_item_t, reserved) == 34u) ||
              (sizeof(void*) == 4u && sizeof(slc_engine_batch_item_t) == 24u &&
               offsetof(slc_engine_batch_item_t, fn) == 4u &&
               offsetof(slc_engine_batch_item_t, task_ctx) == 8u &&
               offsetof(slc_engine_batch_item_t, destroy_ctx) == 12u &&
               offsetof(slc_engine_batch_item_t, prio) == 16u &&
               offsetof(slc_engine_batch_item_t, lane_cls) == 17u &&
               offsetof(slc_engine_batch_item_t, reserved) == 18u),
              "slc_engine_batch_item_t must have zero implicit padding on 32/64-bit ABIs");
static_assert((sizeof(void*) == 8u && sizeof(slc_committer_batch_item_t) == 16u &&
               offsetof(slc_committer_batch_item_t, ordinal) == 0u &&
               offsetof(slc_committer_batch_item_t, artifact) == 8u) ||
              (sizeof(void*) == 4u &&
               offsetof(slc_committer_batch_item_t, ordinal) == 0u &&
               offsetof(slc_committer_batch_item_t, artifact) == 8u),
              "slc_committer_batch_item_t layout must match SLUICE_1.9 ABI");
static_assert(offsetof(slc_committer_stats_t, done) + sizeof(uint32_t) == 32u,
              "1.1 committer_stats prefix must remain 32B");
static_assert(offsetof(slc_committer_stats_t, total_items_64) == 32u, "total_items_64 @32");
static_assert(offsetof(slc_committer_stats_t, next_commit_ord_64) == 40u, "next_commit_ord_64 @40");
static_assert(offsetof(slc_committer_stats_t, finished) == 48u, "finished @48");
static_assert(offsetof(slc_committer_stats_t, drain_mode) == 52u, "drain_mode @52");
static_assert(sizeof(slc_committer_stats_t) == 56u, "slc_committer_stats_t must be 56B");
static_assert(offsetof(slc_group_stats_t, completed_tasks) + sizeof(uint64_t) == 56u,
              "1.1 group_stats prefix must remain 56B");
static_assert(offsetof(slc_group_stats_t, reported_error_count) == 56u, "reported_error_count @56");
static_assert(offsetof(slc_group_stats_t, skipped_cancelled_tasks) == 64u, "skipped_cancelled_tasks @64");
static_assert(offsetof(slc_group_stats_t, min_task_err) == 72u, "min_task_err @72");
static_assert(offsetof(slc_group_stats_t, min_task_err_ord) == 76u, "min_task_err_ord @76");
static_assert(offsetof(slc_group_stats_t, first_task_err) == 80u, "first_task_err @80");
static_assert(offsetof(slc_group_stats_t, first_task_err_ord) == 84u, "first_task_err_ord @84");
static_assert(offsetof(slc_group_stats_t, term_reason) == 88u, "term_reason @88");
static_assert(offsetof(slc_group_stats_t, term_ord) == 92u, "term_ord @92");
static_assert(sizeof(slc_group_stats_t) == 96u, "slc_group_stats_t must be 96B");
static_assert(offsetof(slc_lane_stats_t, total_deadline_expired) + sizeof(uint64_t) == 72u,
              "1.3 lane_stats prefix must remain 72B");
static_assert(offsetof(slc_lane_stats_t, active_limit_k) == 72u, "active_limit_k @72");
static_assert(offsetof(slc_lane_stats_t, reserved1) == 76u, "reserved1 @76");
static_assert(sizeof(slc_lane_stats_t) == 80u, "slc_lane_stats_t must be 80B");

namespace {

inline sluice::core::EngineCore* as_engine(slc_engine_t h) noexcept {
    return reinterpret_cast<sluice::core::EngineCore*>(h);
}

inline slc_engine_t to_engine_handle(sluice::core::EngineCore* p) noexcept {
    return reinterpret_cast<slc_engine_t>(p);
}

inline sluice::core::GroupCore* as_group(slc_group_t h) noexcept {
    return reinterpret_cast<sluice::core::GroupCore*>(h);
}

inline slc_group_t to_group_handle(sluice::core::GroupCore* p) noexcept {
    return reinterpret_cast<slc_group_t>(p);
}

inline sluice::core::ByteGateCore* as_gate(slc_gate_t h) noexcept {
    return reinterpret_cast<sluice::core::ByteGateCore*>(h);
}

inline slc_gate_t to_gate_handle(sluice::core::ByteGateCore* p) noexcept {
    return reinterpret_cast<slc_gate_t>(p);
}

inline sluice::core::ResourceLaneCore* as_lane(slc_lane_t h) noexcept {
    return reinterpret_cast<sluice::core::ResourceLaneCore*>(h);
}

inline slc_lane_t to_lane_handle(sluice::core::ResourceLaneCore* p) noexcept {
    return reinterpret_cast<slc_lane_t>(p);
}

inline sluice::core::OrderedCommitterCore* as_committer(slc_committer_t h) noexcept {
    return reinterpret_cast<sluice::core::OrderedCommitterCore*>(h);
}

inline slc_committer_t to_committer_handle(sluice::core::OrderedCommitterCore* p) noexcept {
    return reinterpret_cast<slc_committer_t>(p);
}

inline sluice::core::CompletionQueueCore* as_cq(slc_cq_t h) noexcept {
    return reinterpret_cast<sluice::core::CompletionQueueCore*>(h);
}

inline slc_cq_t to_cq_handle(sluice::core::CompletionQueueCore* p) noexcept {
    return reinterpret_cast<slc_cq_t>(p);
}

inline sluice::core::TimerCore* as_timer(slc_timer_t h) noexcept {
    return reinterpret_cast<sluice::core::TimerCore*>(h);
}

inline slc_timer_t to_timer_handle(sluice::core::TimerCore* p) noexcept {
    return reinterpret_cast<slc_timer_t>(p);
}

constexpr size_t kEngineOptsBoundaries[] = {
    offsetof(slc_engine_options_t, abi_version) + sizeof(uint32_t),
    offsetof(slc_engine_options_t, compute_threads) + sizeof(uint32_t),
    offsetof(slc_engine_options_t, worker_stack_bytes) + sizeof(size_t),
    offsetof(slc_engine_options_t, fast_slow_weight_ratio) + sizeof(uint32_t),
    offsetof(slc_engine_options_t, aging_threshold_seq) + sizeof(uint32_t),
    offsetof(slc_engine_options_t, reserved_flags) + sizeof(uint32_t),
    offsetof(slc_engine_options_t, pin_cpu_ids) + sizeof(const int32_t*),
    offsetof(slc_engine_options_t, pin_cpu_count) + sizeof(uint32_t),
    kEngineOptsV10Size,
    offsetof(slc_engine_options_t, trace_ring_capacity) + sizeof(uint32_t),
    kEngineOptsV16Size,
    offsetof(slc_engine_options_t, flags) + sizeof(uint32_t),
    sizeof(slc_engine_options_t),
};

constexpr size_t kCqStatsBoundaries[] = {
    offsetof(slc_cq_stats_t, abi_version) + sizeof(uint32_t),
    offsetof(slc_cq_stats_t, closed) + sizeof(uint32_t),
    offsetof(slc_cq_stats_t, reserved0) + sizeof(uint32_t),
    offsetof(slc_cq_stats_t, active_bindings) + sizeof(uint64_t),
    offsetof(slc_cq_stats_t, pending_events) + sizeof(uint64_t),
    offsetof(slc_cq_stats_t, posted_events) + sizeof(uint64_t),
    offsetof(slc_cq_stats_t, popped_events) + sizeof(uint64_t),
    offsetof(slc_cq_stats_t, dropped_events) + sizeof(uint64_t),
    offsetof(slc_cq_stats_t, wake_count) + sizeof(uint64_t),
    sizeof(slc_cq_stats_t),
};

constexpr size_t kEngineStatsBoundaries[] = {
    offsetof(slc_engine_stats_t, abi_version) + sizeof(uint32_t),
    offsetof(slc_engine_stats_t, worker_count) + sizeof(uint32_t),
    offsetof(slc_engine_stats_t, closing) + sizeof(uint32_t),
    offsetof(slc_engine_stats_t, active_tasks) + sizeof(uint64_t),
    offsetof(slc_engine_stats_t, tracked_ops) + sizeof(uint64_t),
    offsetof(slc_engine_stats_t, queued_p0) + sizeof(uint64_t),
    offsetof(slc_engine_stats_t, queued_p1_fast) + sizeof(uint64_t),
    offsetof(slc_engine_stats_t, queued_p1_slow) + sizeof(uint64_t),
    offsetof(slc_engine_stats_t, queued_p2_fast) + sizeof(uint64_t),
    offsetof(slc_engine_stats_t, queued_p2_slow) + sizeof(uint64_t),
    sizeof(slc_engine_stats_t),
};

constexpr size_t kGateStatsV11Size =
    offsetof(slc_gate_stats_t, fast_skips_observed) + sizeof(uint64_t);
static_assert(kGateStatsV11Size == 80u, "SLUICE_1.1 slc_gate_stats_t size must remain 80B");

constexpr size_t kGateStatsBoundaries[] = {
    offsetof(slc_gate_stats_t, abi_version) + sizeof(uint32_t),
    offsetof(slc_gate_stats_t, total_bytes) + sizeof(int64_t),
    offsetof(slc_gate_stats_t, fast_reserve_bytes) + sizeof(int64_t),
    offsetof(slc_gate_stats_t, used_bytes) + sizeof(int64_t),
    offsetof(slc_gate_stats_t, active_leases) + sizeof(uint64_t),
    offsetof(slc_gate_stats_t, queued_fast) + sizeof(uint64_t),
    offsetof(slc_gate_stats_t, queued_slow) + sizeof(uint64_t),
    offsetof(slc_gate_stats_t, total_grants) + sizeof(uint64_t),
    offsetof(slc_gate_stats_t, total_cancellations) + sizeof(uint64_t),
    kGateStatsV11Size,
    offsetof(slc_gate_stats_t, used_slow_bytes) + sizeof(int64_t),
    offsetof(slc_gate_stats_t, queued_bytes) + sizeof(int64_t),
    offsetof(slc_gate_stats_t, total_overloaded) + sizeof(uint64_t),
    sizeof(slc_gate_stats_t),
};

constexpr size_t kLaneStatsV11Size =
    offsetof(slc_lane_stats_t, total_cancellations) + sizeof(uint64_t);
static_assert(kLaneStatsV11Size == 56u, "SLUICE_1.1 slc_lane_stats_t size must remain 56B");
constexpr size_t kLaneStatsV13Size =
    offsetof(slc_lane_stats_t, total_deadline_expired) + sizeof(uint64_t);
static_assert(kLaneStatsV13Size == 72u, "SLUICE_1.3 slc_lane_stats_t size must remain 72B");

constexpr size_t kLaneStatsBoundaries[] = {
    offsetof(slc_lane_stats_t, abi_version) + sizeof(uint32_t),
    offsetof(slc_lane_stats_t, capacity_k) + sizeof(uint32_t),
    offsetof(slc_lane_stats_t, fast_reserve_k) + sizeof(uint32_t),
    offsetof(slc_lane_stats_t, active_permits) + sizeof(uint32_t),
    offsetof(slc_lane_stats_t, reserved0) + sizeof(uint32_t),
    offsetof(slc_lane_stats_t, queued_fast) + sizeof(uint64_t),
    offsetof(slc_lane_stats_t, queued_slow) + sizeof(uint64_t),
    offsetof(slc_lane_stats_t, total_runs) + sizeof(uint64_t),
    kLaneStatsV11Size,
    offsetof(slc_lane_stats_t, total_overloaded) + sizeof(uint64_t),
    kLaneStatsV13Size,
    offsetof(slc_lane_stats_t, active_limit_k) + sizeof(uint32_t),
    sizeof(slc_lane_stats_t),
};

constexpr size_t kLatencyHistBoundaries[] = {
    offsetof(slc_latency_hist_t, abi_version) + sizeof(uint32_t),
    offsetof(slc_latency_hist_t, total_samples) + sizeof(uint64_t),
    offsetof(slc_latency_hist_t, sum_us) + sizeof(uint64_t),
    offsetof(slc_latency_hist_t, max_us) + sizeof(uint64_t),
    sizeof(slc_latency_hist_t),
};

constexpr size_t kCommitterStatsV11Size =
    offsetof(slc_committer_stats_t, done) + sizeof(uint32_t);
static_assert(kCommitterStatsV11Size == 32u, "SLUICE_1.1 slc_committer_stats_t size must remain 32B");

constexpr size_t kCommitterStatsBoundaries[] = {
    offsetof(slc_committer_stats_t, abi_version) + sizeof(uint32_t),
    offsetof(slc_committer_stats_t, total_items) + sizeof(uint32_t),
    offsetof(slc_committer_stats_t, window_size) + sizeof(uint32_t),
    offsetof(slc_committer_stats_t, next_commit_ord) + sizeof(uint32_t),
    offsetof(slc_committer_stats_t, buffered_items) + sizeof(uint32_t),
    offsetof(slc_committer_stats_t, failed) + sizeof(uint32_t),
    kCommitterStatsV11Size,
    offsetof(slc_committer_stats_t, total_items_64) + sizeof(uint64_t),
    offsetof(slc_committer_stats_t, next_commit_ord_64) + sizeof(uint64_t),
    offsetof(slc_committer_stats_t, finished) + sizeof(uint32_t),
    sizeof(slc_committer_stats_t),
};

constexpr size_t kGroupStatsV11Size =
    offsetof(slc_group_stats_t, completed_tasks) + sizeof(uint64_t);
static_assert(kGroupStatsV11Size == 56u, "SLUICE_1.1 slc_group_stats_t size must remain 56B");

constexpr size_t kGroupStatsBoundaries[] = {
    offsetof(slc_group_stats_t, abi_version) + sizeof(uint32_t),
    offsetof(slc_group_stats_t, state) + sizeof(uint32_t),
    offsetof(slc_group_stats_t, cancel_active) + sizeof(uint32_t),
    offsetof(slc_group_stats_t, cancel_from_ordinal) + sizeof(uint32_t),
    offsetof(slc_group_stats_t, has_task_err) + sizeof(uint32_t),
    offsetof(slc_group_stats_t, active_tickets) + sizeof(uint64_t),
    offsetof(slc_group_stats_t, pending_ops) + sizeof(uint64_t),
    offsetof(slc_group_stats_t, submitted_tasks) + sizeof(uint64_t),
    kGroupStatsV11Size,
    offsetof(slc_group_stats_t, reported_error_count) + sizeof(uint64_t),
    offsetof(slc_group_stats_t, skipped_cancelled_tasks) + sizeof(uint64_t),
    offsetof(slc_group_stats_t, min_task_err) + sizeof(slc_err_t),
    offsetof(slc_group_stats_t, min_task_err_ord) + sizeof(uint32_t),
    offsetof(slc_group_stats_t, first_task_err) + sizeof(slc_err_t),
    offsetof(slc_group_stats_t, first_task_err_ord) + sizeof(uint32_t),
    offsetof(slc_group_stats_t, term_reason) + sizeof(slc_err_t),
    sizeof(slc_group_stats_t),
};

template <typename CoreT, typename StatsT, size_t N>
inline slc_err_t read_versioned_stats_tiered(const CoreT* core, void* out_raw,
                                             const size_t (&boundaries)[N],
                                             size_t v11_size,
                                             size_t v13_size,
                                             uint32_t latest_ver) noexcept {
    if (core == nullptr || out_raw == nullptr) {
        return SLC_ERR_INVALID_ARG;
    }
    uint32_t caller_size = 0u;
    if (!sluice::core::validate_struct_header(out_raw, &caller_size)) {
        return SLC_ERR_ABI_MISMATCH;
    }
    StatsT local{};
    const slc_err_t rc = core->get_stats(local);
    if (rc != SLC_OK) {
        return rc;
    }
    const size_t copy_bytes = sluice::core::floor_struct_size(
        static_cast<size_t>(caller_size), sizeof(local), boundaries);
    local.struct_size = caller_size;
    if (copy_bytes <= v11_size) {
        local.abi_version = SLC_ABI_VERSION_1_1;
    } else if (v13_size > v11_size && copy_bytes <= v13_size) {
        local.abi_version = SLC_ABI_VERSION_1_3;
    } else {
        local.abi_version = latest_ver;
    }
    /* Bytewise writeback (align 1): protects legacy 4-mod-8 callers from alignment UB */
    std::memcpy(static_cast<unsigned char*>(out_raw), &local, copy_bytes);
    return SLC_OK;
}

} // namespace

extern "C" {

SLC_API uint32_t slc_abi_version(void) {
    return SLC_ABI_VERSION_1_10;
}

SLC_API const char* slc_err_str(slc_err_t code) {
    switch (code) {
    case SLC_OK:                     return "SLC_OK";
    case SLC_PENDING:                return "SLC_PENDING";
    case SLC_COMMIT_OWNERSHIP_TAKEN: return "SLC_COMMIT_OWNERSHIP_TAKEN";
    case SLC_ERR_INVALID_ARG:       return "SLC_ERR_INVALID_ARG";
    case SLC_ERR_NO_MEM:            return "SLC_ERR_NO_MEM";
    case SLC_ERR_BUSY:              return "SLC_ERR_BUSY";
    case SLC_ERR_CANCELLED:         return "SLC_ERR_CANCELLED";
    case SLC_ERR_TIMEOUT:           return "SLC_ERR_TIMEOUT";
    case SLC_ERR_OVER_BUDGET:       return "SLC_ERR_OVER_BUDGET";
    case SLC_ERR_ENGINE_CLOSING:    return "SLC_ERR_ENGINE_CLOSING";
    case SLC_ERR_SELF_DESTROY:      return "SLC_ERR_SELF_DESTROY";
    case SLC_ERR_FORK_POISONED:     return "SLC_ERR_FORK_POISONED";
    case SLC_ERR_WOULD_DEADLOCK:    return "SLC_ERR_WOULD_DEADLOCK";
    case SLC_ERR_THREAD_CREATE:     return "SLC_ERR_THREAD_CREATE";
    case SLC_ERR_ABI_MISMATCH:      return "SLC_ERR_ABI_MISMATCH";
    case SLC_ERR_TYPE_MISMATCH:     return "SLC_ERR_TYPE_MISMATCH";
    case SLC_ERR_INTERNAL:          return "SLC_ERR_INTERNAL";
    case SLC_ERR_OVERLOADED:        return "SLC_ERR_OVERLOADED";
    case SLC_ERR_DEADLINE_EXCEEDED: return "SLC_ERR_DEADLINE_EXCEEDED";
    default:                        return "SLC_ERR_UNKNOWN";
    }
}

SLC_API slc_err_t slc_engine_options_init(slc_engine_options_t* opts, size_t opts_size) {
    if (opts == nullptr || opts_size > UINT32_MAX) {
        return SLC_ERR_INVALID_ARG;
    }
    if (opts_size < sluice::core::kMinStructHeaderBytes) {
        return SLC_ERR_ABI_MISMATCH;
    }

    /* Explicit memset before assigning only non-zero defaults prevents compilers from
     * eliding zero-initialization of implicit struct padding bytes (GCC PR 71464/107764). */
    slc_engine_options_t defaults;
    std::memset(&defaults, 0, sizeof(defaults));
    defaults.struct_size = static_cast<uint32_t>(opts_size);
    if (opts_size <= kEngineOptsV10Size) {
        defaults.abi_version = SLC_ABI_VERSION_1;
    } else if (opts_size <= kEngineOptsV16Size) {
        defaults.abi_version = SLC_ABI_VERSION_1_6;
    } else {
        defaults.abi_version = SLC_ABI_VERSION_1_7;
    }
    defaults.fast_slow_weight_ratio = 3;
    defaults.aging_threshold_seq = 64;

    std::memset(opts, 0, opts_size);
    std::memcpy(opts, &defaults, std::min(opts_size, sizeof(defaults)));
    return SLC_OK;
}

SLC_API slc_err_t slc_slot_workspace_ops_init(slc_slot_workspace_ops_t* ops, size_t ops_size) {
    if (ops == nullptr || ops_size > UINT32_MAX) {
        return SLC_ERR_INVALID_ARG;
    }
    if (ops_size < sluice::core::kMinStructHeaderBytes) {
        return SLC_ERR_ABI_MISMATCH;
    }
    slc_slot_workspace_ops_t defaults{};
    defaults.struct_size = static_cast<uint32_t>(ops_size);
    defaults.abi_version = SLC_ABI_VERSION_1;
    std::memset(ops, 0, ops_size);
    std::memcpy(ops, &defaults, std::min(ops_size, sizeof(defaults)));
    return SLC_OK;
}

SLC_API slc_err_t slc_lane_ops_init(slc_lane_ops_t* ops, size_t ops_size) {
    if (ops == nullptr || ops_size > UINT32_MAX) {
        return SLC_ERR_INVALID_ARG;
    }
    if (ops_size < sluice::core::kMinStructHeaderBytes) {
        return SLC_ERR_ABI_MISMATCH;
    }
    slc_lane_ops_t defaults{};
    defaults.struct_size = static_cast<uint32_t>(ops_size);
    defaults.abi_version = SLC_ABI_VERSION_1;
    std::memset(ops, 0, ops_size);
    std::memcpy(ops, &defaults, std::min(ops_size, sizeof(defaults)));
    return SLC_OK;
}

SLC_API slc_err_t slc_engine_create(const slc_engine_options_t* opts, slc_engine_t* out_engine) {
    if (out_engine == nullptr) {
        return SLC_ERR_INVALID_ARG;
    }
    *out_engine = nullptr;

    slc_engine_options_t local_opts{};
    (void)slc_engine_options_init(&local_opts, sizeof(local_opts));

    if (opts != nullptr) {
        if (!sluice::core::copy_versioned_input_struct(opts, local_opts, kEngineOptsBoundaries)) {
            return SLC_ERR_ABI_MISMATCH;
        }
    }

    if (local_opts.reserved_flags != 0) {
        return SLC_ERR_INVALID_ARG;
    }
    constexpr uint32_t kAllowedEngineFlags =
        SLC_FLAG_LATENCY_HIST | SLC_FLAG_TRACE_OVERWRITE_OLDEST;
    if ((local_opts.trace_init_mask & ~SLC_TRACE_MASK_ALL) != 0u ||
        !sluice::core::is_valid_trace_ring_capacity(local_opts.trace_ring_capacity) ||
        (local_opts.trace_ring_capacity == 0u &&
         (local_opts.trace_init_mask != 0u ||
          (local_opts.flags & SLC_FLAG_TRACE_OVERWRITE_OLDEST) != 0u)) ||
        (local_opts.flags & ~kAllowedEngineFlags) != 0u ||
        local_opts.reserved0 != 0u) {
        return SLC_ERR_INVALID_ARG;
    }

    sluice::core::EngineCore* core = nullptr;
    slc_err_t rc = sluice::core::EngineCore::create(local_opts, &core);
    if (rc == SLC_OK) {
        *out_engine = to_engine_handle(core);
    }
    return rc;
}

SLC_API slc_err_t slc_engine_request_close(slc_engine_t engine) {
    if (engine == nullptr) {
        return SLC_ERR_INVALID_ARG;
    }
    return as_engine(engine)->request_close();
}

SLC_API slc_err_t slc_engine_destroy(slc_engine_t engine, uint64_t quiesce_timeout_ms) {
    if (engine == nullptr) {
        return SLC_ERR_INVALID_ARG;
    }
    return as_engine(engine)->destroy(quiesce_timeout_ms);
}

SLC_API uint32_t slc_engine_worker_count(slc_engine_t engine) {
    if (engine == nullptr) {
        return 0;
    }
    return as_engine(engine)->worker_count();
}

SLC_API bool slc_engine_in_worker_thread(slc_engine_t engine) {
    if (engine == nullptr) {
        return false;
    }
    return as_engine(engine)->in_worker_thread();
}

SLC_API slc_err_t slc_engine_track_op_begin(slc_engine_t engine) {
    if (engine == nullptr) {
        return SLC_ERR_INVALID_ARG;
    }
    return as_engine(engine)->track_op_begin();
}

SLC_API slc_err_t slc_engine_track_op_clone(slc_engine_t engine) {
    if (engine == nullptr) {
        return SLC_ERR_INVALID_ARG;
    }
    return as_engine(engine)->track_op_clone();
}

SLC_API slc_err_t slc_engine_track_op_end(slc_engine_t engine) {
    if (engine == nullptr) {
        return SLC_ERR_INVALID_ARG;
    }
    return as_engine(engine)->track_op_end();
}

SLC_API slc_err_t slc_engine_post(slc_engine_t engine, slc_priority_t prio, slc_lane_class_t lane_cls,
                                  slc_work_fn_t fn, void* task_ctx, void (*destroy_ctx)(void*)) {
    if (engine == nullptr) {
        return SLC_ERR_INVALID_ARG;
    }
    const bool pass_raw = (prio & SLC_PRIO_FLAG_SCOPED_SLOT) == 0;
    const bool allow_during_drain = (prio & SLC_PRIO_FLAG_COMPLETION_DRAIN) != 0;
    const slc_priority_t base_prio = static_cast<slc_priority_t>(
        prio & ~(SLC_PRIO_FLAG_SCOPED_SLOT | SLC_PRIO_FLAG_COMPLETION_DRAIN));
    return as_engine(engine)->post(base_prio, lane_cls, fn, task_ctx, destroy_ctx,
                                   nullptr, 0, pass_raw, allow_during_drain);
}

SLC_API slc_err_t slc_slot_borrow(slc_engine_t engine, uint64_t expected_type_tag,
                                  uint32_t* out_slot_id, void** out_workspace) {
    if (engine == nullptr) {
        return SLC_ERR_INVALID_ARG;
    }
    return as_engine(engine)->slot_borrow(expected_type_tag, out_slot_id, out_workspace);
}

SLC_API slc_err_t slc_slot_unborrow(slc_engine_t engine) {
    if (engine == nullptr) {
        return SLC_ERR_INVALID_ARG;
    }
    return as_engine(engine)->slot_unborrow();
}

/* --- Week 2 Classified ByteGate --- */

SLC_API slc_err_t slc_gate_create(slc_engine_t eng, int64_t total_bytes, int64_t fast_reserve_bytes,
                                  bool clamp_oversized, slc_gate_t* out_gate) {
    if (out_gate != nullptr) {
        *out_gate = nullptr;
    }
    if (eng == nullptr || out_gate == nullptr) {
        return SLC_ERR_INVALID_ARG;
    }
    sluice::core::ByteGateCore* gate = nullptr;
    slc_err_t rc = sluice::core::ByteGateCore::create(
        as_engine(eng), total_bytes, fast_reserve_bytes, clamp_oversized, &gate);
    if (rc == SLC_OK) {
        *out_gate = to_gate_handle(gate);
    }
    return rc;
}

SLC_API slc_err_t slc_gate_acquire_sync(slc_gate_t gate, slc_group_t grp_or_null, uint32_t ordinal,
                                        slc_lane_class_t cls, int64_t est_bytes,
                                        slc_lease_token_t* out_lease) {
    if (out_lease != nullptr) {
        *out_lease = 0;
    }
    if (gate == nullptr || out_lease == nullptr) {
        return SLC_ERR_INVALID_ARG;
    }
    return as_gate(gate)->acquire_sync(as_group(grp_or_null), ordinal, cls, est_bytes, out_lease);
}

SLC_API slc_err_t slc_gate_acquire_async(slc_gate_t gate, slc_group_t grp_or_null, uint32_t ordinal,
                                         slc_lane_class_t cls, int64_t est_bytes,
                                         slc_op_storage_t* storage, slc_gate_complete_fn_t cb, void* cb_ctx,
                                         slc_lease_token_t* out_lease_if_ok, slc_op_t* out_op) {
    if (out_lease_if_ok != nullptr) {
        *out_lease_if_ok = 0;
    }
    if (out_op != nullptr) {
        *out_op = nullptr;
    }
    if (gate == nullptr) {
        return SLC_ERR_INVALID_ARG;
    }
    return as_gate(gate)->acquire_async(
        as_group(grp_or_null), ordinal, cls, est_bytes, storage, cb, cb_ctx,
        out_lease_if_ok, out_op);
}

SLC_API slc_err_t slc_gate_release(slc_gate_t gate, slc_lease_token_t lease) {
    if (gate == nullptr || lease == 0) {
        return SLC_ERR_INVALID_ARG;
    }
    return as_gate(gate)->release(lease);
}

SLC_API slc_err_t slc_gate_shrink_lease(slc_gate_t gate, slc_lease_token_t lease, int64_t new_bytes) {
    if (gate == nullptr || lease == 0 || new_bytes < 0) {
        return SLC_ERR_INVALID_ARG;
    }
    return as_gate(gate)->shrink_lease(lease, new_bytes);
}

SLC_API slc_err_t slc_gate_destroy(slc_gate_t gate) {
    if (gate == nullptr) {
        return SLC_ERR_INVALID_ARG;
    }
    return as_gate(gate)->destroy();
}

/* --- Week 2 ResourceLane(0..K-1) --- */

SLC_API slc_err_t slc_lane_create(slc_engine_t eng, uint32_t capacity_k, uint32_t fast_reserve_k,
                                  const slc_lane_ops_t* ops, slc_lane_t* out_lane) {
    if (out_lane != nullptr) {
        *out_lane = nullptr;
    }
    if (eng == nullptr || out_lane == nullptr) {
        return SLC_ERR_INVALID_ARG;
    }
    sluice::core::ResourceLaneCore* lane = nullptr;
    slc_err_t rc = sluice::core::ResourceLaneCore::create(
        as_engine(eng), capacity_k, fast_reserve_k, ops, &lane);
    if (rc == SLC_OK) {
        *out_lane = to_lane_handle(lane);
    }
    return rc;
}

SLC_API slc_err_t slc_lane_run_sync(slc_lane_t lane, slc_group_t grp_or_null, uint32_t ordinal,
                                    slc_lane_class_t cls, slc_lane_leaf_fn_t leaf_fn, void* leaf_ctx,
                                    slc_err_t* out_leaf_rc) {
    if (out_leaf_rc != nullptr) {
        *out_leaf_rc = SLC_OK;
    }
    if (lane == nullptr) {
        return SLC_ERR_INVALID_ARG;
    }
    return as_lane(lane)->run_sync(as_group(grp_or_null), ordinal, cls, SLC_LANE_PRIO_DEFAULT,
                                   leaf_fn, leaf_ctx, out_leaf_rc);
}

SLC_API slc_err_t slc_lane_run_async(slc_lane_t lane, slc_group_t grp_or_null, uint32_t ordinal,
                                     slc_lane_class_t cls, slc_op_storage_t* storage,
                                     slc_lane_leaf_fn_t leaf_fn, void* leaf_ctx,
                                     slc_lane_done_fn_t done_cb, void* done_ctx,
                                     slc_err_t* out_leaf_rc_if_ok, slc_op_t* out_op) {
    if (out_leaf_rc_if_ok != nullptr) {
        *out_leaf_rc_if_ok = SLC_OK;
    }
    if (out_op != nullptr) {
        *out_op = nullptr;
    }
    if (lane == nullptr) {
        return SLC_ERR_INVALID_ARG;
    }
    return as_lane(lane)->run_async(
        as_group(grp_or_null), ordinal, cls, SLC_LANE_PRIO_DEFAULT, storage, leaf_fn, leaf_ctx,
        done_cb, done_ctx, out_leaf_rc_if_ok, out_op);
}

SLC_API slc_err_t slc_lane_run_sync_prio(slc_lane_t lane, slc_group_t grp_or_null, uint32_t ordinal,
                                         slc_lane_class_t cls, uint64_t priority_key,
                                         slc_lane_leaf_fn_t leaf_fn, void* leaf_ctx,
                                         slc_err_t* out_leaf_rc) {
    if (out_leaf_rc != nullptr) {
        *out_leaf_rc = SLC_OK;
    }
    if (lane == nullptr) {
        return SLC_ERR_INVALID_ARG;
    }
    return as_lane(lane)->run_sync(as_group(grp_or_null), ordinal, cls, priority_key,
                                   leaf_fn, leaf_ctx, out_leaf_rc);
}

SLC_API slc_err_t slc_lane_run_async_prio(slc_lane_t lane, slc_group_t grp_or_null, uint32_t ordinal,
                                          slc_lane_class_t cls, uint64_t priority_key,
                                          slc_op_storage_t* storage, slc_lane_leaf_fn_t leaf_fn,
                                          void* leaf_ctx, slc_lane_done_fn_t done_cb, void* done_ctx,
                                          slc_err_t* out_leaf_rc_if_ok, slc_op_t* out_op) {
    if (out_leaf_rc_if_ok != nullptr) {
        *out_leaf_rc_if_ok = SLC_OK;
    }
    if (out_op != nullptr) {
        *out_op = nullptr;
    }
    if (lane == nullptr) {
        return SLC_ERR_INVALID_ARG;
    }
    return as_lane(lane)->run_async(
        as_group(grp_or_null), ordinal, cls, priority_key, storage, leaf_fn, leaf_ctx,
        done_cb, done_ctx, out_leaf_rc_if_ok, out_op);
}

SLC_API slc_err_t slc_lane_destroy(slc_lane_t lane) {
    if (lane == nullptr) {
        return SLC_ERR_INVALID_ARG;
    }
    return as_lane(lane)->destroy();
}

#include "core/test_hooks.h"

#if defined(SLUICE_ENABLE_TEST_HOOKS)
SLUICE_DECLARE_TEST_HOOK(void, sluice_test_on_cancel_after_pin, (void* op))
#endif

/* --- Week 2 Universal Single-Op Cancellation --- */

SLC_API bool slc_op_cancel(slc_op_t op) {
    if (op == nullptr) {
        return false;
    }
    auto* state = reinterpret_cast<sluice::core::OpState*>(op);
    uint32_t w = state->sync_word.load(std::memory_order_acquire);
    for (;;) {
        if ((w & sluice::core::OpState::kPhaseMask) != sluice::core::OpState::kPhaseQueued) {
            return false;
        }
        if (state->sync_word.compare_exchange_weak(
                w, w + sluice::core::OpState::kCancelStep,
                std::memory_order_acq_rel, std::memory_order_acquire)) {
            break;
        }
    }

#if defined(SLUICE_ENABLE_TEST_HOOKS)
    if (auto fn = SLUICE_GET_TEST_HOOK(sluice_test_on_cancel_after_pin); fn != nullptr) {
        fn(op);
    }
#endif

    void* const owner = state->owner;
    const auto kind = state->owner_kind;
    if (kind == sluice::core::OpOwnerKind::ByteGate && owner != nullptr) {
        return static_cast<sluice::core::ByteGateCore*>(owner)->cancel_op_from_api(state);
    }
    if (kind == sluice::core::OpOwnerKind::ResourceLane && owner != nullptr) {
        return static_cast<sluice::core::ResourceLaneCore*>(owner)->cancel_op_from_api(state);
    }
    if (kind == sluice::core::OpOwnerKind::UserTimer && owner != nullptr) {
        return static_cast<sluice::core::EngineCore*>(owner)->cancel_timer_op_from_api(state);
    }

    state->sync_word.fetch_sub(sluice::core::OpState::kCancelStep, std::memory_order_acq_rel);
    return false;
}

/* --- Week 2 OrderedCommitter --- */

SLC_API slc_err_t slc_committer_create(slc_engine_t eng, uint32_t total_items, uint32_t max_reorder_window,
                                       slc_commit_sink_fn_t sink_fn, void (*destroy_artifact)(void*),
                                       void* sink_ctx, slc_committer_t* out_committer) {
    if (out_committer != nullptr) {
        *out_committer = nullptr;
    }
    if (eng == nullptr || out_committer == nullptr) {
        return SLC_ERR_INVALID_ARG;
    }
    sluice::core::OrderedCommitterCore* comm = nullptr;
    slc_err_t rc = sluice::core::OrderedCommitterCore::create(
        as_engine(eng), total_items, max_reorder_window, sink_fn, destroy_artifact, sink_ctx, &comm);
    if (rc == SLC_OK) {
        *out_committer = to_committer_handle(comm);
    }
    return rc;
}

SLC_API slc_err_t slc_committer_submit(slc_committer_t committer, uint32_t ordinal, void* artifact) {
    if (committer == nullptr) {
        return SLC_ERR_INVALID_ARG;
    }
    return as_committer(committer)->submit(ordinal, artifact);
}

SLC_API slc_err_t slc_committer_wait_all(slc_committer_t committer, uint32_t* out_err_ord, slc_err_t* out_err) {
    if (out_err_ord != nullptr) {
        *out_err_ord = 0;
    }
    if (out_err != nullptr) {
        *out_err = SLC_OK;
    }
    if (committer == nullptr) {
        return SLC_ERR_INVALID_ARG;
    }
    return as_committer(committer)->wait_all(out_err_ord, out_err);
}

SLC_API slc_err_t slc_committer_destroy(slc_committer_t committer) {
    if (committer == nullptr) {
        return SLC_ERR_INVALID_ARG;
    }
    return as_committer(committer)->destroy();
}

/* --- Structured TaskGroup --- */

SLC_API slc_err_t slc_group_create(slc_engine_t eng, slc_lane_class_t cls, uint64_t soft_deadline_ms,
                                   slc_group_t* out_group) {
    if (out_group == nullptr) {
        return SLC_ERR_INVALID_ARG;
    }
    *out_group = nullptr;
    if (eng == nullptr) {
        return SLC_ERR_INVALID_ARG;
    }
    sluice::core::GroupCore* grp = nullptr;
    slc_err_t rc = sluice::core::GroupCore::create(as_engine(eng), cls, soft_deadline_ms, &grp);
    if (rc == SLC_OK) {
        *out_group = to_group_handle(grp);
    }
    return rc;
}

SLC_API slc_err_t slc_group_submit(slc_group_t grp, uint32_t ordinal, slc_priority_t prio,
                                   slc_gate_t release_gate_or_null, slc_lease_token_t lease_to_release,
                                   slc_work_fn_t fn, void* task_ctx, void (*destroy_ctx)(void*)) {
    if (grp == nullptr) {
        return SLC_ERR_INVALID_ARG;
    }
    return as_group(grp)->submit(ordinal, prio, release_gate_or_null, lease_to_release,
                                 fn, task_ctx, destroy_ctx);
}

SLC_API slc_err_t slc_group_seal(slc_group_t grp) {
    if (grp == nullptr) {
        return SLC_ERR_INVALID_ARG;
    }
    return as_group(grp)->seal();
}

SLC_API slc_err_t slc_group_wait_sync(slc_group_t grp, slc_caller_poll_fn_t poll_or_null, void* poll_ctx) {
    if (grp == nullptr) {
        return SLC_ERR_INVALID_ARG;
    }
    return as_group(grp)->wait_sync(poll_or_null, poll_ctx);
}

SLC_API slc_err_t slc_group_request_cancel(slc_group_t grp, uint32_t from_ordinal, slc_err_t reason) {
    if (grp == nullptr) {
        return SLC_ERR_INVALID_ARG;
    }
    return as_group(grp)->request_cancel(from_ordinal, reason);
}

SLC_API slc_err_t slc_group_report_error(slc_group_t grp, uint32_t failing_ordinal, slc_err_t err) {
    if (grp == nullptr) {
        return SLC_ERR_INVALID_ARG;
    }
    return as_group(grp)->report_error(failing_ordinal, err);
}

SLC_API slc_err_t slc_group_min_error(slc_group_t grp, uint32_t* out_ord, slc_err_t* out_err) {
    if (grp == nullptr) {
        return SLC_ERR_INVALID_ARG;
    }
    return as_group(grp)->min_error(out_ord, out_err);
}

SLC_API slc_err_t slc_group_destroy(slc_group_t grp) {
    if (grp == nullptr) {
        return SLC_ERR_INVALID_ARG;
    }
    return as_group(grp)->destroy();
}

/* --- SLUICE_1.1 Lock-Free Observation Snapshots --- */

SLC_API slc_err_t slc_engine_get_stats(slc_engine_t engine, slc_engine_stats_t* out_stats) {
    return read_versioned_stats_tiered<sluice::core::EngineCore, slc_engine_stats_t>(
        as_engine(engine), static_cast<void*>(out_stats), kEngineStatsBoundaries,
        sizeof(slc_engine_stats_t), 0u, SLC_ENGINE_STATS_ABI_VERSION);
}

SLC_API slc_err_t slc_gate_get_stats(slc_gate_t gate, slc_gate_stats_t* out_stats) {
    return read_versioned_stats_tiered<sluice::core::ByteGateCore, slc_gate_stats_t>(
        as_gate(gate), static_cast<void*>(out_stats), kGateStatsBoundaries,
        kGateStatsV11Size, 0u, SLC_GATE_STATS_ABI_VERSION);
}

SLC_API slc_err_t slc_lane_get_stats(slc_lane_t lane, slc_lane_stats_t* out_stats) {
    return read_versioned_stats_tiered<sluice::core::ResourceLaneCore, slc_lane_stats_t>(
        as_lane(lane), static_cast<void*>(out_stats), kLaneStatsBoundaries,
        kLaneStatsV11Size, kLaneStatsV13Size, SLC_LANE_STATS_ABI_VERSION);
}

SLC_API slc_err_t slc_committer_get_stats(slc_committer_t committer, slc_committer_stats_t* out_stats) {
    return read_versioned_stats_tiered<sluice::core::OrderedCommitterCore, slc_committer_stats_t>(
        as_committer(committer), static_cast<void*>(out_stats), kCommitterStatsBoundaries,
        kCommitterStatsV11Size, 0u, SLC_COMMITTER_STATS_ABI_VERSION);
}

SLC_API slc_err_t slc_group_get_stats(slc_group_t grp, slc_group_stats_t* out_stats) {
    return read_versioned_stats_tiered<sluice::core::GroupCore, slc_group_stats_t>(
        as_group(grp), static_cast<void*>(out_stats), kGroupStatsBoundaries,
        kGroupStatsV11Size, 0u, SLC_GROUP_STATS_ABI_VERSION);
}

/* --- SLUICE_1.3 CompletionQueue, Overload/Deadline Extensions & Latency Histograms --- */

SLC_API slc_err_t slc_cq_options_init(slc_cq_options_t* opts, size_t opts_size) {
    if (opts == nullptr || opts_size > UINT32_MAX) {
        return SLC_ERR_INVALID_ARG;
    }
    if (opts_size < sluice::core::kMinStructHeaderBytes) {
        return SLC_ERR_ABI_MISMATCH;
    }
    slc_cq_options_t defaults{};
    defaults.struct_size = static_cast<uint32_t>(opts_size);
    defaults.abi_version = SLC_ABI_VERSION_1_3;
    std::memset(opts, 0, opts_size);
    std::memcpy(opts, &defaults, std::min(opts_size, sizeof(defaults)));
    return SLC_OK;
}

SLC_API slc_err_t slc_cq_node_init(slc_cq_node_t* node, size_t node_size) {
    return sluice::core::CompletionQueueCore::node_init(node, node_size);
}

SLC_API slc_err_t slc_cq_create(const slc_cq_options_t* opts, slc_cq_t* out_cq) {
    if (out_cq != nullptr) {
        *out_cq = nullptr;
    }
    if (out_cq == nullptr) {
        return SLC_ERR_INVALID_ARG;
    }
    sluice::core::CompletionQueueCore* cq = nullptr;
    slc_err_t rc = sluice::core::CompletionQueueCore::create(opts, &cq);
    if (rc == SLC_OK) {
        *out_cq = to_cq_handle(cq);
    }
    return rc;
}

SLC_API slc_err_t slc_cq_post(slc_cq_t cq, slc_cq_node_t* node, void* user_ctx,
                              uint64_t user_tag, slc_err_t op_ec) {
    if (cq == nullptr) {
        return SLC_ERR_INVALID_ARG;
    }
    return as_cq(cq)->post(node, user_ctx, user_tag, op_ec);
}

SLC_API size_t slc_cq_drain(slc_cq_t cq, slc_cq_event_t* out_events,
                            size_t max_events, uint32_t* out_flags) {
    if (out_flags != nullptr) {
        *out_flags = 0u;
    }
    if (cq == nullptr) {
        return 0u;
    }
    return as_cq(cq)->drain(out_events, max_events, out_flags);
}

SLC_API slc_err_t slc_cq_close(slc_cq_t cq) {
    if (cq == nullptr) {
        return SLC_ERR_INVALID_ARG;
    }
    return as_cq(cq)->close();
}

SLC_API slc_err_t slc_cq_destroy(slc_cq_t cq) {
    if (cq == nullptr) {
        return SLC_ERR_INVALID_ARG;
    }
    return as_cq(cq)->destroy();
}

SLC_API slc_err_t slc_op_attrs_init(slc_op_attrs_t* attrs, size_t attrs_size) {
    if (attrs == nullptr || attrs_size > UINT32_MAX) {
        return SLC_ERR_INVALID_ARG;
    }
    if (attrs_size < sluice::core::kMinStructHeaderBytes) {
        return SLC_ERR_ABI_MISMATCH;
    }
    slc_op_attrs_t defaults;
    std::memset(&defaults, 0, sizeof(defaults));
    defaults.struct_size = static_cast<uint32_t>(attrs_size);
    defaults.abi_version = (attrs_size <= kOpAttrsV13Size) ? SLC_ABI_VERSION_1_3 : SLC_ABI_VERSION_1_6;
    defaults.priority_key = SLC_LANE_PRIO_DEFAULT;
    std::memset(attrs, 0, attrs_size);
    std::memcpy(attrs, &defaults, std::min(attrs_size, sizeof(defaults)));
    return SLC_OK;
}

SLC_API slc_err_t slc_gate_options_init(slc_gate_options_t* opts, size_t opts_size) {
    if (opts == nullptr || opts_size > UINT32_MAX) {
        return SLC_ERR_INVALID_ARG;
    }
    if (opts_size < sluice::core::kMinStructHeaderBytes) {
        return SLC_ERR_ABI_MISMATCH;
    }
    slc_gate_options_t defaults{};
    defaults.struct_size = static_cast<uint32_t>(opts_size);
    defaults.abi_version = (opts_size <= kGateOptsV13Size)
        ? SLC_ABI_VERSION_1_3
        : ((opts_size <= kGateOptsV14Size) ? SLC_ABI_VERSION_1_4 : SLC_ABI_VERSION_1_9);
    std::memset(opts, 0, opts_size);
    std::memcpy(opts, &defaults, std::min(opts_size, sizeof(defaults)));
    return SLC_OK;
}

SLC_API slc_err_t slc_gate_create_ex(slc_engine_t eng, const slc_gate_options_t* opts,
                                     slc_gate_t* out_gate) {
    if (out_gate != nullptr) {
        *out_gate = nullptr;
    }
    if (eng == nullptr || opts == nullptr || out_gate == nullptr) {
        return SLC_ERR_INVALID_ARG;
    }
    sluice::core::ByteGateCore* gate = nullptr;
    slc_err_t rc = sluice::core::ByteGateCore::create_ex(as_engine(eng), opts, &gate);
    if (rc == SLC_OK) {
        *out_gate = to_gate_handle(gate);
    }
    return rc;
}

SLC_API slc_err_t slc_gate_acquire_async_ex(slc_gate_t gate, slc_group_t grp_or_null, uint32_t ordinal,
                                            slc_lane_class_t cls, int64_t est_bytes,
                                            const slc_op_attrs_t* attrs_or_null,
                                            slc_op_storage_t* storage,
                                            slc_gate_complete_fn_t cb_or_null, void* cb_or_cq_ctx,
                                            slc_lease_token_t* out_lease_if_ok, slc_op_t* out_op) {
    if (out_lease_if_ok != nullptr) {
        *out_lease_if_ok = 0;
    }
    if (out_op != nullptr) {
        *out_op = nullptr;
    }
    if (gate == nullptr) {
        return SLC_ERR_INVALID_ARG;
    }
    return as_gate(gate)->acquire_async_ex(
        as_group(grp_or_null), ordinal, cls, est_bytes, attrs_or_null, storage,
        cb_or_null, cb_or_cq_ctx, out_lease_if_ok, out_op);
}

SLC_API slc_err_t slc_lane_options_init(slc_lane_options_t* opts, size_t opts_size) {
    if (opts == nullptr || opts_size > UINT32_MAX) {
        return SLC_ERR_INVALID_ARG;
    }
    if (opts_size < sluice::core::kMinStructHeaderBytes) {
        return SLC_ERR_ABI_MISMATCH;
    }
    slc_lane_options_t defaults{};
    defaults.struct_size = static_cast<uint32_t>(opts_size);
    defaults.abi_version = (opts_size <= kLaneOptsV13Size) ? SLC_ABI_VERSION_1_3 : SLC_ABI_VERSION_1_9;
    std::memset(opts, 0, opts_size);
    std::memcpy(opts, &defaults, std::min(opts_size, sizeof(defaults)));
    return SLC_OK;
}

SLC_API slc_err_t slc_lane_create_ex(slc_engine_t eng, const slc_lane_options_t* opts,
                                     slc_lane_t* out_lane) {
    if (out_lane != nullptr) {
        *out_lane = nullptr;
    }
    if (eng == nullptr || opts == nullptr || out_lane == nullptr) {
        return SLC_ERR_INVALID_ARG;
    }
    sluice::core::ResourceLaneCore* lane = nullptr;
    slc_err_t rc = sluice::core::ResourceLaneCore::create_ex(as_engine(eng), opts, &lane);
    if (rc == SLC_OK) {
        *out_lane = to_lane_handle(lane);
    }
    return rc;
}

SLC_API slc_err_t slc_lane_run_async_ex(slc_lane_t lane, slc_group_t grp_or_null, uint32_t ordinal,
                                        slc_lane_class_t cls, const slc_op_attrs_t* attrs_or_null,
                                        slc_op_storage_t* storage, slc_lane_leaf_fn_t leaf_fn,
                                        void* leaf_ctx, slc_lane_done_fn_t done_cb_or_null,
                                        void* done_or_cq_ctx, slc_err_t* out_leaf_rc_if_ok,
                                        slc_op_t* out_op) {
    if (out_leaf_rc_if_ok != nullptr) {
        *out_leaf_rc_if_ok = SLC_OK;
    }
    if (out_op != nullptr) {
        *out_op = nullptr;
    }
    if (lane == nullptr) {
        return SLC_ERR_INVALID_ARG;
    }
    return as_lane(lane)->run_async_ex(
        as_group(grp_or_null), ordinal, cls, attrs_or_null, storage, leaf_fn, leaf_ctx,
        done_cb_or_null, done_or_cq_ctx, out_leaf_rc_if_ok, out_op);
}

SLC_API slc_err_t slc_group_notify_on_drained(slc_group_t grp, slc_cq_t cq, slc_cq_node_t* node,
                                              void* user_ctx, uint64_t user_tag) {
    if (grp == nullptr || cq == nullptr || node == nullptr) {
        return SLC_ERR_INVALID_ARG;
    }
    return as_group(grp)->notify_on_drained(as_cq(cq), node, user_ctx, user_tag);
}

SLC_API slc_err_t slc_committer_notify_on_done(slc_committer_t committer, slc_cq_t cq,
                                               slc_cq_node_t* node, void* user_ctx, uint64_t user_tag) {
    if (committer == nullptr || cq == nullptr || node == nullptr) {
        return SLC_ERR_INVALID_ARG;
    }
    return as_committer(committer)->notify_on_done(as_cq(cq), node, user_ctx, user_tag);
}

SLC_API slc_err_t slc_gate_get_latency(slc_gate_t gate, slc_latency_hist_t* out_wait_hist) {
    if (gate == nullptr || out_wait_hist == nullptr) {
        return SLC_ERR_INVALID_ARG;
    }
    uint32_t caller_size = 0;
    if (!sluice::core::validate_struct_header(out_wait_hist, &caller_size)) {
        return SLC_ERR_ABI_MISMATCH;
    }
    slc_latency_hist_t local{};
    slc_err_t rc = as_gate(gate)->get_latency(local);
    if (rc != SLC_OK) {
        return rc;
    }
    const size_t copy_bytes = sluice::core::floor_struct_size(
        static_cast<size_t>(caller_size), sizeof(local), kLatencyHistBoundaries);
    local.struct_size = caller_size;
    local.abi_version = SLC_LATENCY_HIST_ABI_VERSION;
    std::memcpy(out_wait_hist, &local, copy_bytes);
    return SLC_OK;
}

SLC_API slc_err_t slc_lane_get_latency(slc_lane_t lane, slc_latency_hist_t* out_wait_hist,
                                       slc_latency_hist_t* out_exec_hist) {
    if (lane == nullptr || (out_wait_hist == nullptr && out_exec_hist == nullptr)) {
        return SLC_ERR_INVALID_ARG;
    }
    uint32_t wait_size = 0;
    uint32_t exec_size = 0;
    if (out_wait_hist != nullptr &&
        !sluice::core::validate_struct_header(out_wait_hist, &wait_size)) {
        return SLC_ERR_ABI_MISMATCH;
    }
    if (out_exec_hist != nullptr &&
        !sluice::core::validate_struct_header(out_exec_hist, &exec_size)) {
        return SLC_ERR_ABI_MISMATCH;
    }
    slc_latency_hist_t local_wait{};
    slc_latency_hist_t local_exec{};
    slc_err_t rc = as_lane(lane)->get_latency(
        out_wait_hist != nullptr ? &local_wait : nullptr,
        out_exec_hist != nullptr ? &local_exec : nullptr);
    if (rc != SLC_OK) {
        return rc;
    }
    if (out_wait_hist != nullptr) {
        const size_t copy_bytes = sluice::core::floor_struct_size(
            static_cast<size_t>(wait_size), sizeof(local_wait), kLatencyHistBoundaries);
        local_wait.struct_size = wait_size;
        local_wait.abi_version = SLC_LATENCY_HIST_ABI_VERSION;
        std::memcpy(out_wait_hist, &local_wait, copy_bytes);
    }
    if (out_exec_hist != nullptr) {
        const size_t copy_bytes = sluice::core::floor_struct_size(
            static_cast<size_t>(exec_size), sizeof(local_exec), kLatencyHistBoundaries);
        local_exec.struct_size = exec_size;
        local_exec.abi_version = SLC_LATENCY_HIST_ABI_VERSION;
        std::memcpy(out_exec_hist, &local_exec, copy_bytes);
    }
    return SLC_OK;
}

SLC_API slc_err_t slc_task_node_init(slc_task_node_t* node, size_t node_size) {
    return sluice::core::EngineCore::task_node_init(node, node_size);
}

SLC_API slc_err_t slc_engine_post_node(slc_engine_t engine, slc_task_node_t* node,
                                       slc_priority_t prio, slc_lane_class_t lane_cls,
                                       slc_work_fn_t fn, void* task_ctx,
                                       void (*destroy_ctx)(void*)) {
    if (engine == nullptr) {
        return SLC_ERR_INVALID_ARG;
    }
    return as_engine(engine)->post_node(node, prio, lane_cls, fn, task_ctx, destroy_ctx);
}

SLC_API slc_err_t slc_group_submit_node(slc_group_t grp, slc_task_node_t* node,
                                        uint32_t ordinal, slc_priority_t prio,
                                        slc_gate_t release_gate_or_null,
                                        slc_lease_token_t lease_to_release,
                                        slc_work_fn_t fn, void* task_ctx,
                                        void (*destroy_ctx)(void*)) {
    if (grp == nullptr) {
        return SLC_ERR_INVALID_ARG;
    }
    return as_group(grp)->submit_node(
        node, ordinal, prio, as_gate(release_gate_or_null), lease_to_release,
        fn, task_ctx, destroy_ctx);
}

SLC_API slc_err_t slc_gate_try_acquire(slc_gate_t gate, slc_group_t grp_or_null, uint32_t ordinal,
                                       slc_lane_class_t cls, int64_t est_bytes,
                                       slc_lease_token_t* out_lease) {
    if (out_lease != nullptr) {
        *out_lease = 0u;
    }
    if (gate == nullptr) {
        return SLC_ERR_INVALID_ARG;
    }
    return as_gate(gate)->try_acquire(as_group(grp_or_null), ordinal, cls, est_bytes, out_lease);
}

SLC_API slc_err_t slc_lane_try_acquire_permit(slc_lane_t lane, slc_group_t grp_or_null,
                                              uint32_t ordinal, slc_lane_class_t cls,
                                              slc_lane_permit_t* out_permit) {
    if (out_permit != nullptr) {
        std::memset(out_permit, 0, sizeof(*out_permit));
    }
    if (lane == nullptr) {
        return SLC_ERR_INVALID_ARG;
    }
    return as_lane(lane)->try_acquire_permit(as_group(grp_or_null), ordinal, cls, out_permit);
}

SLC_API slc_err_t slc_lane_acquire_permit_async(slc_lane_t lane, slc_group_t grp_or_null,
                                                uint32_t ordinal, slc_lane_class_t cls,
                                                const slc_op_attrs_t* attrs,
                                                slc_op_storage_t* storage,
                                                void* cq_ctx,
                                                slc_lane_permit_t* out_permit_if_ok,
                                                slc_op_t* out_op) {
    if (out_permit_if_ok != nullptr) {
        std::memset(out_permit_if_ok, 0, sizeof(*out_permit_if_ok));
    }
    if (out_op != nullptr) {
        *out_op = nullptr;
    }
    if (lane == nullptr) {
        return SLC_ERR_INVALID_ARG;
    }
    return as_lane(lane)->acquire_permit_async(
        as_group(grp_or_null), ordinal, cls, attrs, storage, cq_ctx,
        out_permit_if_ok, out_op);
}

SLC_API slc_err_t slc_lane_release_permit(slc_lane_t lane, slc_permit_token_t token) {
    if (lane == nullptr) {
        return SLC_ERR_INVALID_ARG;
    }
    return as_lane(lane)->release_permit(token);
}

/* --- SLUICE_1.5 Streaming OrderedCommitter, Atomic Lease Resize, Dynamic Governance & Context Query --- */

SLC_API slc_err_t slc_committer_options_init(slc_committer_options_t* opts, size_t opts_size) {
    if (opts == nullptr || opts_size > UINT32_MAX) {
        return SLC_ERR_INVALID_ARG;
    }
    if (opts_size < sluice::core::kMinStructHeaderBytes) {
        return SLC_ERR_ABI_MISMATCH;
    }
    slc_committer_options_t defaults{};
    defaults.struct_size = static_cast<uint32_t>(opts_size);
    defaults.abi_version =
        (opts_size <= kCommitterOptsV15Size) ? SLC_ABI_VERSION_1_5 : SLC_ABI_VERSION_1_9;
    std::memset(opts, 0, opts_size);
    std::memcpy(opts, &defaults, std::min(opts_size, sizeof(defaults)));
    return SLC_OK;
}

SLC_API slc_err_t slc_committer_create_ex(slc_engine_t eng, const slc_committer_options_t* opts,
                                          slc_committer_t* out_committer) {
    if (out_committer != nullptr) {
        *out_committer = nullptr;
    }
    if (eng == nullptr || opts == nullptr || out_committer == nullptr) {
        return SLC_ERR_INVALID_ARG;
    }
    sluice::core::OrderedCommitterCore* comm = nullptr;
    const slc_err_t rc = sluice::core::OrderedCommitterCore::create_ex(as_engine(eng), opts, &comm);
    if (rc == SLC_OK) {
        *out_committer = to_committer_handle(comm);
    }
    return rc;
}

SLC_API slc_err_t slc_committer_try_submit(slc_committer_t committer, uint64_t ordinal, void* artifact) {
    if (committer == nullptr) {
        return SLC_ERR_INVALID_ARG;
    }
    return as_committer(committer)->try_submit(ordinal, artifact);
}

SLC_API slc_err_t slc_committer_finish(slc_committer_t committer, uint64_t final_total_items) {
    if (committer == nullptr) {
        return SLC_ERR_INVALID_ARG;
    }
    return as_committer(committer)->finish(final_total_items);
}

SLC_API slc_err_t slc_committer_drain_ready(slc_committer_t committer, uint32_t max_items,
                                            uint32_t* out_drained) {
    if (out_drained != nullptr) {
        *out_drained = 0u;
    }
    if (committer == nullptr) {
        return SLC_ERR_INVALID_ARG;
    }
    return as_committer(committer)->drain_ready(max_items, out_drained);
}

SLC_API slc_err_t slc_gate_try_resize_lease(slc_gate_t gate, slc_lease_token_t lease,
                                            slc_lane_class_t new_cls, int64_t new_bytes) {
    if (gate == nullptr) {
        return SLC_ERR_INVALID_ARG;
    }
    return as_gate(gate)->try_resize_lease(lease, new_cls, new_bytes);
}

SLC_API slc_err_t slc_gate_set_budget(slc_gate_t gate, int64_t new_total_bytes,
                                      int64_t new_fast_reserve_bytes) {
    if (gate == nullptr) {
        return SLC_ERR_INVALID_ARG;
    }
    return as_gate(gate)->set_budget(new_total_bytes, new_fast_reserve_bytes);
}

SLC_API slc_err_t slc_lane_set_limit(slc_lane_t lane, uint32_t new_active_limit,
                                     uint32_t new_fast_reserve_k) {
    if (lane == nullptr) {
        return SLC_ERR_INVALID_ARG;
    }
    return as_lane(lane)->set_limit(new_active_limit, new_fast_reserve_k);
}

SLC_API uint32_t slc_thread_context_flags(void) {
    return sluice::core::tls_thread_context_flags();
}

/* --- SLUICE_1.6 Lightweight Single-Ticket TraceRing & Wait/Wake Attribution --- */

SLC_API slc_err_t slc_engine_set_trace_mask(slc_engine_t engine, uint32_t mask) {
    if (engine == nullptr) {
        return SLC_ERR_INVALID_ARG;
    }
    return as_engine(engine)->set_trace_mask(mask);
}

SLC_API slc_err_t slc_engine_get_trace_mask(slc_engine_t engine, uint32_t* out_mask) {
    if (out_mask != nullptr) {
        *out_mask = 0u;
    }
    if (engine == nullptr || out_mask == nullptr) {
        return SLC_ERR_INVALID_ARG;
    }
    return as_engine(engine)->get_trace_mask(out_mask);
}

SLC_API slc_err_t slc_engine_drain_trace(slc_engine_t engine,
                                         slc_trace_event_t* out_events,
                                         size_t max_events,
                                         size_t* out_count,
                                         uint64_t* out_dropped_total,
                                         uint32_t* out_flags) {
    if (out_count != nullptr) {
        *out_count = 0u;
    }
    if (out_dropped_total != nullptr) {
        *out_dropped_total = 0u;
    }
    if (out_flags != nullptr) {
        *out_flags = 0u;
    }
    if (engine == nullptr || out_count == nullptr ||
        (max_events > 0u && out_events == nullptr)) {
        return SLC_ERR_INVALID_ARG;
    }
    return as_engine(engine)->drain_trace(
        out_events, max_events, out_count, out_dropped_total, out_flags);
}

/* --- SLUICE_1.7 Public One-Shot Timers, CQ Stats & Opt-In Engine Latency Histograms --- */

SLC_API uint64_t slc_monotonic_now_ns(void) {
    return sluice::core::monotonic_now_ns();
}

SLC_API slc_err_t slc_timer_options_init(slc_timer_options_t* opts, size_t opts_size) {
    if (opts == nullptr || opts_size > UINT32_MAX) {
        return SLC_ERR_INVALID_ARG;
    }
    if (opts_size < sluice::core::kMinStructHeaderBytes) {
        return SLC_ERR_ABI_MISMATCH;
    }
    slc_timer_options_t defaults;
    std::memset(&defaults, 0, sizeof(defaults));
    defaults.struct_size = static_cast<uint32_t>(opts_size);
    defaults.abi_version = SLC_ABI_VERSION_1_7;
    std::memset(opts, 0, opts_size);
    std::memcpy(opts, &defaults, std::min(opts_size, sizeof(defaults)));
    return SLC_OK;
}

SLC_API slc_err_t slc_timer_create(slc_engine_t eng,
                                   const slc_timer_options_t* opts,
                                   slc_timer_t* out_timer) {
    if (out_timer != nullptr) {
        *out_timer = nullptr;
    }
    if (eng == nullptr || opts == nullptr || out_timer == nullptr) {
        return SLC_ERR_INVALID_ARG;
    }
    sluice::core::TimerCore* timer = nullptr;
    const slc_err_t rc = sluice::core::TimerCore::create(as_engine(eng), opts, &timer);
    if (rc == SLC_OK) {
        *out_timer = to_timer_handle(timer);
    }
    return rc;
}

SLC_API slc_err_t slc_timer_arm_after_ms(slc_timer_t timer,
                                         uint64_t delay_ms,
                                         void* user_ctx,
                                         uint64_t user_tag) {
    if (timer == nullptr) {
        return SLC_ERR_INVALID_ARG;
    }
    return as_timer(timer)->arm_after_ms(delay_ms, user_ctx, user_tag);
}

SLC_API slc_err_t slc_timer_arm_at_ns(slc_timer_t timer,
                                      uint64_t deadline_abs_ns,
                                      void* user_ctx,
                                      uint64_t user_tag) {
    if (timer == nullptr) {
        return SLC_ERR_INVALID_ARG;
    }
    return as_timer(timer)->arm_at_ns(deadline_abs_ns, user_ctx, user_tag);
}

SLC_API slc_err_t slc_timer_cancel(slc_timer_t timer, bool* out_was_armed) {
    if (out_was_armed != nullptr) {
        *out_was_armed = false;
    }
    if (timer == nullptr) {
        return SLC_ERR_INVALID_ARG;
    }
    return as_timer(timer)->cancel(out_was_armed);
}

SLC_API slc_err_t slc_timer_destroy(slc_timer_t timer) {
    if (timer == nullptr) {
        return SLC_ERR_INVALID_ARG;
    }
    return as_timer(timer)->destroy();
}

SLC_API slc_err_t slc_timer_arm_op(slc_engine_t eng,
                                   uint64_t delay_ms_or_abs_ns,
                                   uint32_t arm_mode,
                                   const slc_op_attrs_t* attrs_or_null,
                                   slc_op_storage_t* storage,
                                   slc_timer_fire_fn_t cb_or_null,
                                   void* cb_or_cq_ctx,
                                   slc_op_t* out_op) {
    if (out_op != nullptr) {
        *out_op = nullptr;
    }
    if (eng == nullptr) {
        return SLC_ERR_INVALID_ARG;
    }
    return as_engine(eng)->timer_arm_op(
        delay_ms_or_abs_ns, arm_mode, attrs_or_null, storage, cb_or_null, cb_or_cq_ctx, out_op);
}

SLC_API slc_err_t slc_cq_get_stats(slc_cq_t cq, slc_cq_stats_t* out_stats) {
    if (cq == nullptr || out_stats == nullptr) {
        return SLC_ERR_INVALID_ARG;
    }
    uint32_t caller_size = 0u;
    if (!sluice::core::validate_struct_header(out_stats, &caller_size)) {
        return SLC_ERR_ABI_MISMATCH;
    }
    slc_cq_stats_t local{};
    const slc_err_t rc = as_cq(cq)->get_stats(local);
    if (rc != SLC_OK) {
        return rc;
    }
    const size_t copy_bytes = sluice::core::floor_struct_size(
        static_cast<size_t>(caller_size), sizeof(local), kCqStatsBoundaries);
    local.struct_size = caller_size;
    local.abi_version = SLC_CQ_STATS_ABI_VERSION;
    std::memcpy(static_cast<unsigned char*>(static_cast<void*>(out_stats)), &local, copy_bytes);
    return SLC_OK;
}

SLC_API slc_err_t slc_engine_get_latency(slc_engine_t engine,
                                         slc_latency_hist_t* out_queue_wait_hist,
                                         slc_latency_hist_t* out_exec_hist) {
    if (engine == nullptr || (out_queue_wait_hist == nullptr && out_exec_hist == nullptr)) {
        return SLC_ERR_INVALID_ARG;
    }
    uint32_t wait_size = 0u;
    uint32_t exec_size = 0u;
    if (out_queue_wait_hist != nullptr &&
        !sluice::core::validate_struct_header(out_queue_wait_hist, &wait_size)) {
        return SLC_ERR_ABI_MISMATCH;
    }
    if (out_exec_hist != nullptr &&
        !sluice::core::validate_struct_header(out_exec_hist, &exec_size)) {
        return SLC_ERR_ABI_MISMATCH;
    }
    slc_latency_hist_t local_wait{};
    slc_latency_hist_t local_exec{};
    const slc_err_t rc = as_engine(engine)->get_latency(
        out_queue_wait_hist != nullptr ? &local_wait : nullptr,
        out_exec_hist != nullptr ? &local_exec : nullptr);
    if (rc != SLC_OK) {
        return rc;
    }
    if (out_queue_wait_hist != nullptr) {
        const size_t copy_bytes = sluice::core::floor_struct_size(
            static_cast<size_t>(wait_size), sizeof(local_wait), kLatencyHistBoundaries);
        local_wait.struct_size = wait_size;
        local_wait.abi_version = SLC_LATENCY_HIST_ABI_VERSION;
        std::memcpy(static_cast<unsigned char*>(static_cast<void*>(out_queue_wait_hist)),
                    &local_wait, copy_bytes);
    }
    if (out_exec_hist != nullptr) {
        const size_t copy_bytes = sluice::core::floor_struct_size(
            static_cast<size_t>(exec_size), sizeof(local_exec), kLatencyHistBoundaries);
        local_exec.struct_size = exec_size;
        local_exec.abi_version = SLC_LATENCY_HIST_ABI_VERSION;
        std::memcpy(static_cast<unsigned char*>(static_cast<void*>(out_exec_hist)),
                    &local_exec, copy_bytes);
    }
    return SLC_OK;
}

/* --- SLUICE_1.8 OrderedCommitter One-Shot Producer Window-Entry Watch --- */

SLC_API slc_err_t slc_committer_watch_window(slc_committer_t committer,
                                             uint64_t target_ordinal,
                                             slc_cq_t cq,
                                             slc_cq_node_t* node,
                                             void* user_ctx,
                                             uint64_t user_tag) {
    if (committer == nullptr || cq == nullptr || node == nullptr) {
        return SLC_ERR_INVALID_ARG;
    }
    return as_committer(committer)->watch_window(
        target_ordinal, as_cq(cq), node, user_ctx, user_tag);
}

SLC_API slc_err_t slc_committer_disarm_window_watch(slc_committer_t committer,
                                                    bool* out_disarmed) {
    if (out_disarmed != nullptr) {
        *out_disarmed = false;
    }
    if (committer == nullptr) {
        return SLC_ERR_INVALID_ARG;
    }
    return as_committer(committer)->disarm_window_watch(out_disarmed);
}

/* --- SLUICE_1.9 Multi-Slot Window Watch, Exact CQ Quiesce & Core Batch Primitives --- */

SLC_API slc_err_t slc_committer_watch_window_ex(slc_committer_t committer,
                                                uint64_t target_ordinal,
                                                slc_cq_t cq,
                                                slc_cq_node_t* node,
                                                void* user_ctx,
                                                uint64_t user_tag,
                                                slc_window_watch_token_t* out_token) {
    if (out_token != nullptr) {
        *out_token = 0u;
    }
    if (committer == nullptr || cq == nullptr || node == nullptr || out_token == nullptr) {
        return SLC_ERR_INVALID_ARG;
    }
    return as_committer(committer)->watch_window_ex(
        target_ordinal, as_cq(cq), node, user_ctx, user_tag, out_token);
}

SLC_API slc_err_t slc_committer_cancel_window_watch(slc_committer_t committer,
                                                    slc_window_watch_token_t token,
                                                    bool* out_cancelled) {
    if (out_cancelled != nullptr) {
        *out_cancelled = false;
    }
    if (committer == nullptr) {
        return SLC_ERR_INVALID_ARG;
    }
    return as_committer(committer)->cancel_window_watch(token, out_cancelled);
}

SLC_API slc_err_t slc_cq_close_and_quiesce(slc_cq_t cq, uint64_t* out_active_bindings) {
    if (out_active_bindings != nullptr) {
        *out_active_bindings = 0u;
    }
    if (cq == nullptr) {
        return SLC_ERR_INVALID_ARG;
    }
    return as_cq(cq)->close_and_quiesce(out_active_bindings);
}

SLC_API slc_err_t slc_engine_post_batch(slc_engine_t engine,
                                        const slc_engine_batch_item_t* items,
                                        size_t count,
                                        size_t* out_submitted) {
    if (out_submitted != nullptr) {
        *out_submitted = 0u;
    }
    if (engine == nullptr) {
        return SLC_ERR_INVALID_ARG;
    }
    return as_engine(engine)->post_batch(items, count, out_submitted);
}

SLC_API slc_err_t slc_committer_complete_batch(slc_committer_t committer,
                                               const slc_committer_batch_item_t* items,
                                               size_t count,
                                               size_t* out_submitted) {
    if (out_submitted != nullptr) {
        *out_submitted = 0u;
    }
    if (committer == nullptr) {
        return SLC_ERR_INVALID_ARG;
    }
    return as_committer(committer)->complete_batch(items, count, out_submitted);
}

SLC_API slc_err_t slc_gate_release_batch(slc_gate_t gate,
                                         const slc_lease_token_t* leases,
                                         size_t count,
                                         size_t* out_released) {
    if (out_released != nullptr) {
        *out_released = 0u;
    }
    if (gate == nullptr) {
        return SLC_ERR_INVALID_ARG;
    }
    return as_gate(gate)->release_batch(leases, count, out_released);
}

SLC_API slc_err_t slc_lane_release_permit_batch(slc_lane_t lane,
                                                const slc_permit_token_t* tokens,
                                                size_t count,
                                                size_t* out_released) {
    if (out_released != nullptr) {
        *out_released = 0u;
    }
    if (lane == nullptr) {
        return SLC_ERR_INVALID_ARG;
    }
    return as_lane(lane)->release_permit_batch(tokens, count, out_released);
}

} // extern "C"
