//! Zero-dependency raw C99 FFI bindings for Sluice (`SLUICE_1.0..1.10`).

#![allow(non_camel_case_types)]
#![allow(non_snake_case)]
#![allow(dead_code)]

use core::ffi::{c_char, c_void};
use core::mem::{align_of, offset_of, size_of};

/* --------------------------------------------------------------------------
 * Version & ABI Constants
 * -------------------------------------------------------------------------- */
pub const SLC_ABI_VERSION_1: u32 = 0x0001_0000;
pub const SLC_ABI_VERSION_1_1: u32 = 0x0001_0100;
pub const SLC_ABI_VERSION_1_2: u32 = 0x0001_0200;
pub const SLC_ABI_VERSION_1_3: u32 = 0x0001_0300;
pub const SLC_ABI_VERSION_1_4: u32 = 0x0001_0400;
pub const SLC_ABI_VERSION_1_5: u32 = 0x0001_0500;
pub const SLC_ABI_VERSION_1_6: u32 = 0x0001_0600;
pub const SLC_ABI_VERSION_1_7: u32 = 0x0001_0700;
pub const SLC_ABI_VERSION_1_8: u32 = 0x0001_0800;
pub const SLC_ABI_VERSION_1_9: u32 = 0x0001_0900;
pub const SLC_ABI_VERSION_1_10: u32 = 0x0001_0A00;

pub const SLC_STATS_ABI_VERSION: u32 = SLC_ABI_VERSION_1_1;
pub const SLC_ENGINE_STATS_ABI_VERSION: u32 = SLC_ABI_VERSION_1_1;
pub const SLC_COMMITTER_STATS_ABI_VERSION: u32 = SLC_ABI_VERSION_1_5;
pub const SLC_GROUP_STATS_ABI_VERSION: u32 = SLC_ABI_VERSION_1_5;
pub const SLC_GATE_STATS_ABI_VERSION: u32 = SLC_ABI_VERSION_1_3;
pub const SLC_LANE_STATS_ABI_VERSION: u32 = SLC_ABI_VERSION_1_5;
pub const SLC_CQ_STATS_ABI_VERSION: u32 = SLC_ABI_VERSION_1_7;
pub const SLC_LATENCY_HIST_ABI_VERSION: u32 = SLC_ABI_VERSION_1_3;

#[inline]
pub const fn slc_abi_major(ver: u32) -> u32 {
    ver >> 16
}

pub const SLC_LANE_PRIO_DEFAULT: u64 = 0x7FFF_FFFF_FFFF_FFFF;

pub const SLC_GROUP_STATE_OPEN: u32 = 0;
pub const SLC_GROUP_STATE_SEALED: u32 = 1;
pub const SLC_GROUP_STATE_DRAINED: u32 = 2;

pub const SLC_CQ_EVENT_GATE: u32 = 1;
pub const SLC_CQ_EVENT_LANE: u32 = 2;
pub const SLC_CQ_EVENT_USER_NODE: u32 = 3;
pub const SLC_CQ_EVENT_GROUP_DRAINED: u32 = 4;
pub const SLC_CQ_EVENT_COMMITTER_DONE: u32 = 5;
pub const SLC_CQ_EVENT_LANE_PERMIT: u32 = 6;
pub const SLC_CQ_EVENT_COMMITTER_READY: u32 = 7;
pub const SLC_CQ_EVENT_TIMER: u32 = 8;
pub const SLC_CQ_EVENT_COMMITTER_WINDOW: u32 = 9;

pub const SLC_CQ_FLAG_MORE: u32 = 1 << 0;
pub const SLC_CQ_FLAG_TRANSIENT_EMPTY: u32 = 1 << 1;

pub const SLC_DEADLINE_MODE_LAZY: u32 = 0;
pub const SLC_DEADLINE_MODE_ACTIVE: u32 = 1;

pub const SLC_FLAG_LATENCY_HIST: u32 = 1 << 0;
pub const SLC_FLAG_TRACE_OVERWRITE_OLDEST: u32 = 1 << 1;
pub const SLC_LANE_FLAG_PERMIT_TOKEN: u32 = 1 << 1;
pub const SLC_LATENCY_BUCKETS: usize = 24;

/* --------------------------------------------------------------------------
 * Scalar typedefs & Error Codes
 * -------------------------------------------------------------------------- */
pub type slc_err_t = i32;
pub type slc_priority_t = u8;
pub type slc_lane_class_t = u8;
pub type slc_lease_token_t = u64;
pub type slc_permit_token_t = u64;
pub type slc_window_watch_token_t = u64;

pub const SLC_COMMITTER_WATCH_NEXT_ADVANCE: u64 = u64::MAX;

pub const SLC_OK: slc_err_t = 0;
pub const SLC_PENDING: slc_err_t = 1;
pub const SLC_COMMIT_OWNERSHIP_TAKEN: slc_err_t = 2;
pub const SLC_ERR_INVALID_ARG: slc_err_t = -1;
pub const SLC_ERR_NO_MEM: slc_err_t = -2;
pub const SLC_ERR_BUSY: slc_err_t = -3;
pub const SLC_ERR_CANCELLED: slc_err_t = -4;
pub const SLC_ERR_TIMEOUT: slc_err_t = -5;
pub const SLC_ERR_OVER_BUDGET: slc_err_t = -6;
pub const SLC_ERR_ENGINE_CLOSING: slc_err_t = -7;
pub const SLC_ERR_SELF_DESTROY: slc_err_t = -8;
pub const SLC_ERR_FORK_POISONED: slc_err_t = -9;
pub const SLC_ERR_WOULD_DEADLOCK: slc_err_t = -10;
pub const SLC_ERR_THREAD_CREATE: slc_err_t = -11;
pub const SLC_ERR_ABI_MISMATCH: slc_err_t = -12;
pub const SLC_ERR_TYPE_MISMATCH: slc_err_t = -13;
pub const SLC_ERR_INTERNAL: slc_err_t = -14;
pub const SLC_ERR_OVERLOADED: slc_err_t = -15;
pub const SLC_ERR_DEADLINE_EXCEEDED: slc_err_t = -16;

pub const SLC_PRIO_P0_EGRESS: slc_priority_t = 0;
pub const SLC_PRIO_P1_COMPUTE: slc_priority_t = 1;
pub const SLC_PRIO_P2_INGRESS: slc_priority_t = 2;
pub const SLC_PRIO_FLAG_SCOPED_SLOT: slc_priority_t = 0x80;
pub const SLC_PRIO_FLAG_COMPLETION_DRAIN: slc_priority_t = 0x40;

pub const SLC_LANE_FAST: slc_lane_class_t = 0;
pub const SLC_LANE_SLOW: slc_lane_class_t = 1;
pub const SLC_LANE_KEEP: slc_lane_class_t = 0xFF;

pub const SLC_COMMITTER_DRAIN_ENGINE_P0: u32 = 0;
pub const SLC_COMMITTER_DRAIN_MANUAL_PULL: u32 = 1;

pub const SLC_THREAD_CTX_IN_WORKER: u32 = 1 << 0;
pub const SLC_THREAD_CTX_IN_CALLBACK: u32 = 1 << 1;
pub const SLC_THREAD_CTX_IN_TIMER: u32 = 1 << 2;
pub const SLC_THREAD_CTX_IN_WAKE_FN: u32 = 1 << 3;
pub const SLC_THREAD_CTX_IN_COMMITTER_CB: u32 = 1 << 4;

/* --------------------------------------------------------------------------
 * SLUICE_1.6 Trace Constants
 * -------------------------------------------------------------------------- */
pub const SLC_TRACE_RING_MIN_CAPACITY: u32 = 64;
pub const SLC_TRACE_RING_MAX_CAPACITY: u32 = 1 << 20;

pub const SLC_TRACE_MASK_NONE: u32 = 0;
pub const SLC_TRACE_MASK_ENGINE: u32 = 1 << 0;
pub const SLC_TRACE_MASK_GATE: u32 = 1 << 1;
pub const SLC_TRACE_MASK_LANE: u32 = 1 << 2;
pub const SLC_TRACE_MASK_COMMITTER: u32 = 1 << 3;
pub const SLC_TRACE_MASK_CANCEL: u32 = 1 << 4;
pub const SLC_TRACE_MASK_FAST_PATH: u32 = 1 << 5;
pub const SLC_TRACE_MASK_WAIT_DIAG: u32 = 0x1F;
pub const SLC_TRACE_MASK_ALL: u32 = 0x3F;

pub const SLC_TRACE_EV_ENQUEUED: u8 = 1;
pub const SLC_TRACE_EV_RUNNABLE: u8 = 2;
pub const SLC_TRACE_EV_STARTED: u8 = 3;
pub const SLC_TRACE_EV_FINISHED: u8 = 4;
pub const SLC_TRACE_EV_WAITING: u8 = 5;
pub const SLC_TRACE_EV_WOKEN: u8 = 6;
pub const SLC_TRACE_EV_CANCEL_TRIGGER: u8 = 7;
pub const SLC_TRACE_EV_CANCELLED: u8 = 8;
pub const SLC_TRACE_EV_FAST_GRANT: u8 = 9;

pub const SLC_TRACE_PRIM_ENGINE: u8 = 1;
pub const SLC_TRACE_PRIM_GATE: u8 = 2;
pub const SLC_TRACE_PRIM_LANE: u8 = 3;
pub const SLC_TRACE_PRIM_COMMITTER: u8 = 4;
pub const SLC_TRACE_PRIM_GROUP: u8 = 5;
pub const SLC_TRACE_PRIM_TIMER: u8 = 6;

pub const SLC_WAIT_REASON_NONE: u8 = 0;
pub const SLC_WAIT_REASON_ENGINE_QUEUE: u8 = 1;
pub const SLC_WAIT_REASON_GATE_BUDGET: u8 = 2;
pub const SLC_WAIT_REASON_GATE_FIFO_OR_THROTTLE: u8 = 3;
pub const SLC_WAIT_REASON_LANE_PERMIT: u8 = 4;
pub const SLC_WAIT_REASON_LANE_FIFO_OR_THROTTLE: u8 = 5;
pub const SLC_WAIT_REASON_COMMITTER_WINDOW: u8 = 6;
pub const SLC_WAIT_REASON_COMMITTER_REORDER_GAP: u8 = 7;

pub const SLC_WAKE_REASON_NONE: u8 = 0;
pub const SLC_WAKE_REASON_WORKER_DEQUEUE: u8 = 1;
pub const SLC_WAKE_REASON_GATE_RELEASE: u8 = 2;
pub const SLC_WAKE_REASON_GATE_SHRINK_OR_RESIZE: u8 = 3;
pub const SLC_WAKE_REASON_GATE_SET_BUDGET: u8 = 4;
pub const SLC_WAKE_REASON_LANE_RELEASE: u8 = 5;
pub const SLC_WAKE_REASON_LANE_SET_LIMIT: u8 = 6;
pub const SLC_WAKE_REASON_COMMITTER_ADVANCE: u8 = 7;
pub const SLC_WAKE_REASON_OP_CANCEL_UNBLOCK: u8 = 8;

pub const SLC_CANCEL_SRC_NONE: u8 = 0;
pub const SLC_CANCEL_SRC_OP_CANCEL_API: u8 = 1;
pub const SLC_CANCEL_SRC_GROUP_CANCEL_API: u8 = 2;
pub const SLC_CANCEL_SRC_GROUP_REPORT_ERROR: u8 = 3;
pub const SLC_CANCEL_SRC_GROUP_SOFT_DEADLINE: u8 = 4;
pub const SLC_CANCEL_SRC_GROUP_POLL_CALLBACK: u8 = 5;
pub const SLC_CANCEL_SRC_OP_DEADLINE_ACTIVE: u8 = 6;
pub const SLC_CANCEL_SRC_OP_DEADLINE_LAZY: u8 = 7;
pub const SLC_CANCEL_SRC_GATE_BUDGET_SHRINK: u8 = 8;
pub const SLC_CANCEL_SRC_ENGINE_CLOSING: u8 = 9;
pub const SLC_CANCEL_SRC_COMMITTER_SINK_ERROR: u8 = 10;
pub const SLC_CANCEL_SRC_GROUP_DESTROY_CLEANUP: u8 = 11;

pub const SLC_TRACE_FLAG_ORD64_IN_TRACE_ID: u8 = 1 << 0;
pub const SLC_TRACE_FLAG_ORDINAL_SATURATED: u8 = 1 << 1;
pub const SLC_TRACE_FLAG_FAST_PATH: u8 = 1 << 2;
pub const SLC_TRACE_FLAG_TOKEN_MODE: u8 = 1 << 3;
pub const SLC_TRACE_FLAG_SYNC_WAITER: u8 = 1 << 4;
pub const SLC_TRACE_FLAG_SKIPPED_CANCELLED: u8 = 1 << 5;

pub const SLC_TRACE_DRAIN_FLAG_MORE: u32 = 1 << 0;
pub const SLC_TRACE_DRAIN_FLAG_TRANSIENT_GAP: u32 = 1 << 1;
pub const SLC_TRACE_DRAIN_FLAG_OVERWRITTEN: u32 = 1 << 2;

/* --------------------------------------------------------------------------
 * SLUICE_1.7 Timer Constants
 * -------------------------------------------------------------------------- */
pub const SLC_TIMER_ARM_RELATIVE_MS: u32 = 0;
pub const SLC_TIMER_ARM_ABSOLUTE_NS: u32 = 1;

/* --------------------------------------------------------------------------
 * Opaque Handles
 * -------------------------------------------------------------------------- */
#[repr(C)]
pub struct slc_engine_s {
    _private: [u8; 0],
}
#[repr(C)]
pub struct slc_gate_s {
    _private: [u8; 0],
}
#[repr(C)]
pub struct slc_lane_s {
    _private: [u8; 0],
}
#[repr(C)]
pub struct slc_group_s {
    _private: [u8; 0],
}
#[repr(C)]
pub struct slc_committer_s {
    _private: [u8; 0],
}
#[repr(C)]
pub struct slc_op_s {
    _private: [u8; 0],
}
#[repr(C)]
pub struct slc_cq_s {
    _private: [u8; 0],
}
#[repr(C)]
pub struct slc_timer_s {
    _private: [u8; 0],
}

pub type slc_engine_t = *mut slc_engine_s;
pub type slc_gate_t = *mut slc_gate_s;
pub type slc_lane_t = *mut slc_lane_s;
pub type slc_group_t = *mut slc_group_s;
pub type slc_committer_t = *mut slc_committer_s;
pub type slc_op_t = *mut slc_op_s;
pub type slc_cq_t = *mut slc_cq_s;
pub type slc_timer_t = *mut slc_timer_s;

/* --------------------------------------------------------------------------
 * Function Pointer Aliases
 * -------------------------------------------------------------------------- */
pub type slc_cq_wake_fn_t = Option<unsafe extern "C" fn(wake_ctx: *mut c_void)>;
pub type slc_work_fn_t =
    Option<unsafe extern "C" fn(slot_id: u32, slot_ws: *mut c_void, task_ctx: *mut c_void)>;
pub type slc_destroy_ctx_fn_t = Option<unsafe extern "C" fn(ctx: *mut c_void)>;
pub type slc_gate_complete_fn_t =
    Option<unsafe extern "C" fn(user_ctx: *mut c_void, ec: slc_err_t, lease: slc_lease_token_t)>;
pub type slc_lane_leaf_fn_t = Option<
    unsafe extern "C" fn(permit_id: u32, permit_ctx: *mut c_void, leaf_ctx: *mut c_void) -> slc_err_t,
>;
pub type slc_lane_done_fn_t =
    Option<unsafe extern "C" fn(user_ctx: *mut c_void, op_ec: slc_err_t, leaf_rc: slc_err_t)>;
pub type slc_commit_sink_fn_t = Option<
    unsafe extern "C" fn(ordinal: u32, artifact: *mut c_void, sink_ctx: *mut c_void) -> slc_err_t,
>;
pub type slc_commit_sink64_fn_t = Option<
    unsafe extern "C" fn(ordinal: u64, artifact: *mut c_void, sink_ctx: *mut c_void) -> slc_err_t,
>;
pub type slc_caller_poll_fn_t = Option<unsafe extern "C" fn(poll_ctx: *mut c_void) -> slc_err_t>;
pub type slc_timer_fire_fn_t =
    Option<unsafe extern "C" fn(user_ctx: *mut c_void, ec: slc_err_t, user_tag: u64)>;

/* --------------------------------------------------------------------------
 * 24 Public #[repr(C)] Structs
 * -------------------------------------------------------------------------- */
#[repr(C)]
#[derive(Clone, Copy)]
pub struct slc_op_storage_t {
    pub opaque: [u64; 32],
}

#[repr(C)]
#[derive(Clone, Copy)]
pub struct slc_cq_options_t {
    pub struct_size: u32,
    pub abi_version: u32,
    pub wake_fn: slc_cq_wake_fn_t,
    pub wake_ctx: *mut c_void,
    pub flags: u32,
    pub reserved0: u32,
}

#[repr(C, align(8))]
#[derive(Clone, Copy)]
pub struct slc_cq_node_t {
    pub storage: [u8; 48],
}

#[repr(C)]
#[derive(Clone, Copy)]
pub struct slc_cq_event_t {
    pub kind: u32,
    pub op_ec: slc_err_t,
    pub leaf_rc: slc_err_t,
    pub reserved: u32,
    pub lease: slc_lease_token_t,
    pub user_ctx: *mut c_void,
    pub user_tag: u64,
}

#[repr(C)]
#[derive(Clone, Copy)]
pub struct slc_op_attrs_t {
    pub struct_size: u32,
    pub abi_version: u32,
    pub priority_key: u64,
    pub queue_deadline_ms: u64,
    pub cq_or_null: slc_cq_t,
    pub user_tag: u64,
    pub trace_id: u64,
}

#[repr(C)]
#[derive(Clone, Copy, Default)]
pub struct slc_gate_options_t {
    pub struct_size: u32,
    pub abi_version: u32,
    pub total_bytes: i64,
    pub fast_reserve_bytes: i64,
    pub clamp_oversized: u32,
    pub max_waiters_total: u32,
    pub max_waiters_slow: u32,
    pub deadline_mode: u32,
    pub max_queued_bytes: i64,
    pub flags: u32,
    pub reserved0: u32,
    pub prealloc_lease_slots: u32,
    pub reserved1: u32,
    pub max_cancel_groups: u32,
    pub reserved2: u32,
}

#[repr(C)]
#[derive(Clone, Copy)]
pub struct slc_slot_workspace_ops_t {
    pub struct_size: u32,
    pub abi_version: u32,
    pub type_tag: u64,
    pub workspace_bytes: usize,
    pub user_ctx: *mut c_void,
    pub init: Option<
        unsafe extern "C" fn(
            slot_id: u32,
            user_ctx: *mut c_void,
            out_workspace: *mut *mut c_void,
        ) -> slc_err_t,
    >,
    pub destroy: Option<
        unsafe extern "C" fn(slot_id: u32, user_ctx: *mut c_void, workspace: *mut c_void),
    >,
    pub on_task_enter: Option<
        unsafe extern "C" fn(slot_id: u32, user_ctx: *mut c_void, workspace: *mut c_void),
    >,
    pub on_task_leave: Option<
        unsafe extern "C" fn(slot_id: u32, user_ctx: *mut c_void, workspace: *mut c_void),
    >,
}

#[repr(C)]
#[derive(Clone, Copy)]
pub struct slc_lane_ops_t {
    pub struct_size: u32,
    pub abi_version: u32,
    pub type_tag: u64,
    pub user_ctx: *mut c_void,
    pub init_permit: Option<
        unsafe extern "C" fn(
            permit_id: u32,
            user_ctx: *mut c_void,
            out_permit_ctx: *mut *mut c_void,
        ) -> slc_err_t,
    >,
    pub destroy_permit: Option<
        unsafe extern "C" fn(permit_id: u32, user_ctx: *mut c_void, permit_ctx: *mut c_void),
    >,
}

#[repr(C)]
#[derive(Clone, Copy)]
pub struct slc_lane_options_t {
    pub struct_size: u32,
    pub abi_version: u32,
    pub capacity_k: u32,
    pub fast_reserve_k: u32,
    pub ops: *const slc_lane_ops_t,
    pub max_waiters_total: u32,
    pub max_waiters_slow: u32,
    pub deadline_mode: u32,
    pub flags: u32,
    pub max_cancel_groups: u32,
    pub reserved0: u32,
}

#[repr(C)]
#[derive(Clone, Copy, Default)]
pub struct slc_latency_hist_t {
    pub struct_size: u32,
    pub abi_version: u32,
    pub total_samples: u64,
    pub sum_us: u64,
    pub max_us: u64,
    pub buckets: [u64; SLC_LATENCY_BUCKETS],
}

#[repr(C)]
#[derive(Clone, Copy)]
pub struct slc_engine_options_t {
    pub struct_size: u32,
    pub abi_version: u32,
    pub compute_threads: u32,
    pub worker_stack_bytes: usize,
    pub fast_slow_weight_ratio: u32,
    pub aging_threshold_seq: u32,
    pub reserved_flags: u32,
    pub pin_cpu_ids: *const i32,
    pub pin_cpu_count: u32,
    pub workspace_ops: *const slc_slot_workspace_ops_t,
    pub trace_ring_capacity: u32,
    pub trace_init_mask: u32,
    pub flags: u32,
    pub reserved0: u32,
}

#[repr(C)]
#[derive(Clone, Copy, Default)]
pub struct slc_engine_stats_t {
    pub struct_size: u32,
    pub abi_version: u32,
    pub worker_count: u32,
    pub closing: u32,
    pub active_tasks: u64,
    pub tracked_ops: u64,
    pub queued_p0: u64,
    pub queued_p1_fast: u64,
    pub queued_p1_slow: u64,
    pub queued_p2_fast: u64,
    pub queued_p2_slow: u64,
    pub completed_tasks: u64,
}

#[repr(C)]
#[derive(Clone, Copy, Default)]
pub struct slc_gate_stats_t {
    pub struct_size: u32,
    pub abi_version: u32,
    pub total_bytes: i64,
    pub fast_reserve_bytes: i64,
    pub used_bytes: i64,
    pub active_leases: u64,
    pub queued_fast: u64,
    pub queued_slow: u64,
    pub total_grants: u64,
    pub total_cancellations: u64,
    pub fast_skips_observed: u64,
    pub used_slow_bytes: i64,
    pub queued_bytes: i64,
    pub total_overloaded: u64,
    pub total_deadline_expired: u64,
}

#[repr(C)]
#[derive(Clone, Copy, Default)]
pub struct slc_lane_stats_t {
    pub struct_size: u32,
    pub abi_version: u32,
    pub capacity_k: u32,
    pub fast_reserve_k: u32,
    pub active_permits: u32,
    pub reserved0: u32,
    pub queued_fast: u64,
    pub queued_slow: u64,
    pub total_runs: u64,
    pub total_cancellations: u64,
    pub total_overloaded: u64,
    pub total_deadline_expired: u64,
    pub active_limit_k: u32,
    pub reserved1: u32,
}

#[repr(C)]
#[derive(Clone, Copy, Default)]
pub struct slc_committer_stats_t {
    pub struct_size: u32,
    pub abi_version: u32,
    pub total_items: u32,
    pub window_size: u32,
    pub next_commit_ord: u32,
    pub buffered_items: u32,
    pub failed: u32,
    pub done: u32,
    pub total_items_64: u64,
    pub next_commit_ord_64: u64,
    pub finished: u32,
    pub drain_mode: u32,
}

#[repr(C)]
#[derive(Clone, Copy, Default)]
pub struct slc_group_stats_t {
    pub struct_size: u32,
    pub abi_version: u32,
    pub state: u32,
    pub cancel_active: u32,
    pub cancel_from_ordinal: u32,
    pub has_task_err: u32,
    pub active_tickets: u64,
    pub pending_ops: u64,
    pub submitted_tasks: u64,
    pub completed_tasks: u64,
    pub reported_error_count: u64,
    pub skipped_cancelled_tasks: u64,
    pub min_task_err: slc_err_t,
    pub min_task_err_ord: u32,
    pub first_task_err: slc_err_t,
    pub first_task_err_ord: u32,
    pub term_reason: slc_err_t,
    pub term_ord: u32,
}

#[repr(C, align(8))]
#[derive(Clone, Copy)]
pub struct slc_task_node_t {
    pub opaque_init_tag: u64,
    pub opaque_storage: [u8; 120],
}

#[repr(C)]
#[derive(Clone, Copy)]
pub struct slc_lane_permit_t {
    pub token: slc_permit_token_t,
    pub permit_id: u32,
    pub reserved0: u32,
    pub permit_ctx: *mut c_void,
}

#[repr(C)]
#[derive(Clone, Copy)]
pub struct slc_committer_options_t {
    pub struct_size: u32,
    pub abi_version: u32,
    pub total_items: u64,
    pub max_reorder_window: u32,
    pub drain_mode: u32,
    pub sink_fn: slc_commit_sink64_fn_t,
    pub destroy_artifact: slc_destroy_ctx_fn_t,
    pub sink_ctx: *mut c_void,
    pub ready_cq_or_null: slc_cq_t,
    pub ready_node_or_null: *mut slc_cq_node_t,
    pub ready_user_ctx: *mut c_void,
    pub ready_user_tag: u64,
    pub flags: u32,
    pub reserved0: u32,
    pub max_window_watches: u32,
    pub reserved1: u32,
}

#[repr(C)]
#[derive(Clone, Copy, Debug, Default)]
pub struct slc_trace_event_t {
    pub event_seq: u64,
    pub ts_ns: u64,
    pub ticket_id: u64,
    pub cause_id: u64,
    pub trace_id: u64,
    pub obj_id: u32,
    pub group_id: u32,
    pub ordinal: u32,
    pub status_code: slc_err_t,
    pub kind: u8,
    pub primitive: u8,
    pub wait_reason: u8,
    pub wake_reason: u8,
    pub cancel_source: u8,
    pub lane_cls: u8,
    pub prio: u8,
    pub flags: u8,
}

#[repr(C)]
#[derive(Clone, Copy)]
pub struct slc_timer_options_t {
    pub struct_size: u32,
    pub abi_version: u32,
    pub cb_or_null: slc_timer_fire_fn_t,
    pub cq_or_null: slc_cq_t,
    pub flags: u32,
    pub reserved0: u32,
}

#[repr(C)]
#[derive(Clone, Copy, Default)]
pub struct slc_cq_stats_t {
    pub struct_size: u32,
    pub abi_version: u32,
    pub closed: u32,
    pub reserved0: u32,
    pub active_bindings: u64,
    pub pending_events: u64,
    pub posted_events: u64,
    pub popped_events: u64,
    pub dropped_events: u64,
    pub wake_count: u64,
    pub transient_empty_count: u64,
}

#[repr(C)]
#[derive(Clone, Copy)]
pub struct slc_engine_batch_item_t {
    pub node_or_null: *mut slc_task_node_t,
    pub fn_: slc_work_fn_t,
    pub task_ctx: *mut c_void,
    pub destroy_ctx: slc_destroy_ctx_fn_t,
    pub prio: slc_priority_t,
    pub lane_cls: slc_lane_class_t,
    pub reserved: [u8; 6],
}

#[repr(C)]
#[derive(Clone, Copy)]
pub struct slc_committer_batch_item_t {
    pub ordinal: u64,
    pub artifact: *mut c_void,
}

/* --------------------------------------------------------------------------
 * Zero-symbol inline helper translated from sluice_c.h
 * -------------------------------------------------------------------------- */
#[inline]
/// # Safety
///
/// If non-null, `ev` must point to a valid initialized `slc_cq_event_t` and
/// `out_permit` must point to writable memory for a `slc_lane_permit_t`.
pub unsafe fn slc_cq_event_extract_permit(
    ev: *const slc_cq_event_t,
    out_permit: *mut slc_lane_permit_t,
) -> slc_err_t {
    if !out_permit.is_null() {
        (*out_permit).token = 0;
        (*out_permit).permit_id = 0;
        (*out_permit).reserved0 = 0;
        (*out_permit).permit_ctx = core::ptr::null_mut();
    }
    if ev.is_null() || out_permit.is_null() || (*ev).kind != SLC_CQ_EVENT_LANE_PERMIT {
        return SLC_ERR_INVALID_ARG;
    }
    if (*ev).op_ec != SLC_OK {
        return (*ev).op_ec;
    }
    if (*ev).lease == 0 {
        return SLC_ERR_INVALID_ARG;
    }
    let lo32 = (*ev).leaf_rc as u32;
    let pbits = (lo32 as u64) | (((*ev).reserved as u64) << 32);
    (*out_permit).token = (*ev).lease;
    (*out_permit).permit_id = ((*ev).lease & 0xF_FFFF) as u32;
    (*out_permit).permit_ctx = pbits as usize as *mut c_void;
    SLC_OK
}

/* --------------------------------------------------------------------------
 * Compile-time Golden ABI Layout Assertions (matches tests/test_abi_layout_golden.c)
 * -------------------------------------------------------------------------- */
const _: () = {
    // Fixed pointer-size-independent assertions
    assert!(size_of::<slc_err_t>() == 4);
    assert!(size_of::<slc_lease_token_t>() == 8);
    assert!(size_of::<slc_permit_token_t>() == 8);
    assert!(size_of::<slc_window_watch_token_t>() == 8);

    assert!(size_of::<slc_op_storage_t>() == 256);
    assert!(align_of::<slc_op_storage_t>() == 8);

    assert!(size_of::<slc_cq_node_t>() == 48);
    assert!(align_of::<slc_cq_node_t>() == 8);

    assert!(size_of::<slc_task_node_t>() == 128);
    assert!(align_of::<slc_task_node_t>() == 8);
    assert!(offset_of!(slc_task_node_t, opaque_init_tag) == 0);
    assert!(offset_of!(slc_task_node_t, opaque_storage) == 8);

    assert!(size_of::<slc_gate_options_t>() == 72);
    assert!(offset_of!(slc_gate_options_t, total_bytes) == 8);
    assert!(offset_of!(slc_gate_options_t, fast_reserve_bytes) == 16);
    assert!(offset_of!(slc_gate_options_t, clamp_oversized) == 24);
    assert!(offset_of!(slc_gate_options_t, max_waiters_total) == 28);
    assert!(offset_of!(slc_gate_options_t, max_waiters_slow) == 32);
    assert!(offset_of!(slc_gate_options_t, deadline_mode) == 36);
    assert!(offset_of!(slc_gate_options_t, max_queued_bytes) == 40);
    assert!(offset_of!(slc_gate_options_t, flags) == 48);
    assert!(offset_of!(slc_gate_options_t, prealloc_lease_slots) == 56);
    assert!(offset_of!(slc_gate_options_t, reserved1) == 60);
    assert!(offset_of!(slc_gate_options_t, max_cancel_groups) == 64);
    assert!(offset_of!(slc_gate_options_t, reserved2) == 68);

    assert!(size_of::<slc_latency_hist_t>() == 224);
    assert!(offset_of!(slc_latency_hist_t, total_samples) == 8);
    assert!(offset_of!(slc_latency_hist_t, sum_us) == 16);
    assert!(offset_of!(slc_latency_hist_t, max_us) == 24);
    assert!(offset_of!(slc_latency_hist_t, buckets) == 32);

    assert!(size_of::<slc_engine_stats_t>() == 80);
    assert!(offset_of!(slc_engine_stats_t, worker_count) == 8);
    assert!(offset_of!(slc_engine_stats_t, closing) == 12);
    assert!(offset_of!(slc_engine_stats_t, active_tasks) == 16);
    assert!(offset_of!(slc_engine_stats_t, tracked_ops) == 24);
    assert!(offset_of!(slc_engine_stats_t, queued_p0) == 32);
    assert!(offset_of!(slc_engine_stats_t, queued_p1_fast) == 40);
    assert!(offset_of!(slc_engine_stats_t, queued_p1_slow) == 48);
    assert!(offset_of!(slc_engine_stats_t, queued_p2_fast) == 56);
    assert!(offset_of!(slc_engine_stats_t, queued_p2_slow) == 64);
    assert!(offset_of!(slc_engine_stats_t, completed_tasks) == 72);

    assert!(size_of::<slc_gate_stats_t>() == 112);
    assert!(offset_of!(slc_gate_stats_t, total_bytes) == 8);
    assert!(offset_of!(slc_gate_stats_t, fast_reserve_bytes) == 16);
    assert!(offset_of!(slc_gate_stats_t, used_bytes) == 24);
    assert!(offset_of!(slc_gate_stats_t, active_leases) == 32);
    assert!(offset_of!(slc_gate_stats_t, queued_fast) == 40);
    assert!(offset_of!(slc_gate_stats_t, queued_slow) == 48);
    assert!(offset_of!(slc_gate_stats_t, total_grants) == 56);
    assert!(offset_of!(slc_gate_stats_t, total_cancellations) == 64);
    assert!(offset_of!(slc_gate_stats_t, fast_skips_observed) == 72);
    assert!(offset_of!(slc_gate_stats_t, used_slow_bytes) == 80);
    assert!(offset_of!(slc_gate_stats_t, queued_bytes) == 88);
    assert!(offset_of!(slc_gate_stats_t, total_overloaded) == 96);
    assert!(offset_of!(slc_gate_stats_t, total_deadline_expired) == 104);

    assert!(size_of::<slc_lane_stats_t>() == 80);
    assert!(offset_of!(slc_lane_stats_t, capacity_k) == 8);
    assert!(offset_of!(slc_lane_stats_t, fast_reserve_k) == 12);
    assert!(offset_of!(slc_lane_stats_t, active_permits) == 16);
    assert!(offset_of!(slc_lane_stats_t, queued_fast) == 24);
    assert!(offset_of!(slc_lane_stats_t, queued_slow) == 32);
    assert!(offset_of!(slc_lane_stats_t, total_runs) == 40);
    assert!(offset_of!(slc_lane_stats_t, total_cancellations) == 48);
    assert!(offset_of!(slc_lane_stats_t, total_overloaded) == 56);
    assert!(offset_of!(slc_lane_stats_t, total_deadline_expired) == 64);
    assert!(offset_of!(slc_lane_stats_t, active_limit_k) == 72);
    assert!(offset_of!(slc_lane_stats_t, reserved1) == 76);

    assert!(size_of::<slc_committer_stats_t>() == 56);
    assert!(offset_of!(slc_committer_stats_t, total_items) == 8);
    assert!(offset_of!(slc_committer_stats_t, window_size) == 12);
    assert!(offset_of!(slc_committer_stats_t, next_commit_ord) == 16);
    assert!(offset_of!(slc_committer_stats_t, buffered_items) == 20);
    assert!(offset_of!(slc_committer_stats_t, failed) == 24);
    assert!(offset_of!(slc_committer_stats_t, done) == 28);
    assert!(offset_of!(slc_committer_stats_t, total_items_64) == 32);
    assert!(offset_of!(slc_committer_stats_t, next_commit_ord_64) == 40);
    assert!(offset_of!(slc_committer_stats_t, finished) == 48);
    assert!(offset_of!(slc_committer_stats_t, drain_mode) == 52);

    assert!(size_of::<slc_group_stats_t>() == 96);
    assert!(offset_of!(slc_group_stats_t, state) == 8);
    assert!(offset_of!(slc_group_stats_t, cancel_active) == 12);
    assert!(offset_of!(slc_group_stats_t, cancel_from_ordinal) == 16);
    assert!(offset_of!(slc_group_stats_t, has_task_err) == 20);
    assert!(offset_of!(slc_group_stats_t, active_tickets) == 24);
    assert!(offset_of!(slc_group_stats_t, pending_ops) == 32);
    assert!(offset_of!(slc_group_stats_t, submitted_tasks) == 40);
    assert!(offset_of!(slc_group_stats_t, completed_tasks) == 48);
    assert!(offset_of!(slc_group_stats_t, reported_error_count) == 56);
    assert!(offset_of!(slc_group_stats_t, skipped_cancelled_tasks) == 64);
    assert!(offset_of!(slc_group_stats_t, min_task_err) == 72);
    assert!(offset_of!(slc_group_stats_t, min_task_err_ord) == 76);
    assert!(offset_of!(slc_group_stats_t, first_task_err) == 80);
    assert!(offset_of!(slc_group_stats_t, first_task_err_ord) == 84);
    assert!(offset_of!(slc_group_stats_t, term_reason) == 88);
    assert!(offset_of!(slc_group_stats_t, term_ord) == 92);

    assert!(size_of::<slc_trace_event_t>() == 64);
    assert!(offset_of!(slc_trace_event_t, event_seq) == 0);
    assert!(offset_of!(slc_trace_event_t, ts_ns) == 8);
    assert!(offset_of!(slc_trace_event_t, ticket_id) == 16);
    assert!(offset_of!(slc_trace_event_t, cause_id) == 24);
    assert!(offset_of!(slc_trace_event_t, trace_id) == 32);
    assert!(offset_of!(slc_trace_event_t, obj_id) == 40);
    assert!(offset_of!(slc_trace_event_t, group_id) == 44);
    assert!(offset_of!(slc_trace_event_t, ordinal) == 48);
    assert!(offset_of!(slc_trace_event_t, status_code) == 52);
    assert!(offset_of!(slc_trace_event_t, kind) == 56);
    assert!(offset_of!(slc_trace_event_t, primitive) == 57);
    assert!(offset_of!(slc_trace_event_t, wait_reason) == 58);
    assert!(offset_of!(slc_trace_event_t, wake_reason) == 59);
    assert!(offset_of!(slc_trace_event_t, cancel_source) == 60);
    assert!(offset_of!(slc_trace_event_t, lane_cls) == 61);
    assert!(offset_of!(slc_trace_event_t, prio) == 62);
    assert!(offset_of!(slc_trace_event_t, flags) == 63);

    assert!(size_of::<slc_cq_stats_t>() == 72);
    assert!(offset_of!(slc_cq_stats_t, closed) == 8);
    assert!(offset_of!(slc_cq_stats_t, active_bindings) == 16);
    assert!(offset_of!(slc_cq_stats_t, pending_events) == 24);
    assert!(offset_of!(slc_cq_stats_t, posted_events) == 32);
    assert!(offset_of!(slc_cq_stats_t, popped_events) == 40);
    assert!(offset_of!(slc_cq_stats_t, dropped_events) == 48);
    assert!(offset_of!(slc_cq_stats_t, wake_count) == 56);
    assert!(offset_of!(slc_cq_stats_t, transient_empty_count) == 64);
};

#[cfg(target_pointer_width = "64")]
const _: () = {
    assert!(size_of::<slc_cq_options_t>() == 32);
    assert!(align_of::<slc_cq_options_t>() == 8);
    assert!(offset_of!(slc_cq_options_t, wake_fn) == 8);
    assert!(offset_of!(slc_cq_options_t, wake_ctx) == 16);
    assert!(offset_of!(slc_cq_options_t, flags) == 24);
    assert!(offset_of!(slc_cq_options_t, reserved0) == 28);

    assert!(size_of::<slc_cq_event_t>() == 40);
    assert!(align_of::<slc_cq_event_t>() == 8);
    assert!(offset_of!(slc_cq_event_t, lease) == 16);
    assert!(offset_of!(slc_cq_event_t, user_ctx) == 24);
    assert!(offset_of!(slc_cq_event_t, user_tag) == 32);

    assert!(size_of::<slc_op_attrs_t>() == 48);
    assert!(align_of::<slc_op_attrs_t>() == 8);
    assert!(offset_of!(slc_op_attrs_t, priority_key) == 8);
    assert!(offset_of!(slc_op_attrs_t, queue_deadline_ms) == 16);
    assert!(offset_of!(slc_op_attrs_t, cq_or_null) == 24);
    assert!(offset_of!(slc_op_attrs_t, user_tag) == 32);
    assert!(offset_of!(slc_op_attrs_t, trace_id) == 40);

    assert!(size_of::<slc_slot_workspace_ops_t>() == 64);
    assert!(align_of::<slc_slot_workspace_ops_t>() == 8);
    assert!(offset_of!(slc_slot_workspace_ops_t, type_tag) == 8);
    assert!(offset_of!(slc_slot_workspace_ops_t, workspace_bytes) == 16);
    assert!(offset_of!(slc_slot_workspace_ops_t, user_ctx) == 24);
    assert!(offset_of!(slc_slot_workspace_ops_t, init) == 32);
    assert!(offset_of!(slc_slot_workspace_ops_t, destroy) == 40);
    assert!(offset_of!(slc_slot_workspace_ops_t, on_task_enter) == 48);
    assert!(offset_of!(slc_slot_workspace_ops_t, on_task_leave) == 56);

    assert!(size_of::<slc_lane_ops_t>() == 40);
    assert!(align_of::<slc_lane_ops_t>() == 8);
    assert!(offset_of!(slc_lane_ops_t, type_tag) == 8);
    assert!(offset_of!(slc_lane_ops_t, user_ctx) == 16);
    assert!(offset_of!(slc_lane_ops_t, init_permit) == 24);
    assert!(offset_of!(slc_lane_ops_t, destroy_permit) == 32);

    assert!(size_of::<slc_lane_options_t>() == 48);
    assert!(align_of::<slc_lane_options_t>() == 8);
    assert!(offset_of!(slc_lane_options_t, ops) == 16);
    assert!(offset_of!(slc_lane_options_t, max_waiters_total) == 24);
    assert!(offset_of!(slc_lane_options_t, max_waiters_slow) == 28);
    assert!(offset_of!(slc_lane_options_t, deadline_mode) == 32);
    assert!(offset_of!(slc_lane_options_t, flags) == 36);
    assert!(offset_of!(slc_lane_options_t, max_cancel_groups) == 40);
    assert!(offset_of!(slc_lane_options_t, reserved0) == 44);

    assert!(size_of::<slc_engine_options_t>() == 80);
    assert!(align_of::<slc_engine_options_t>() == 8);
    assert!(offset_of!(slc_engine_options_t, worker_stack_bytes) == 16);
    assert!(offset_of!(slc_engine_options_t, pin_cpu_ids) == 40);
    assert!(offset_of!(slc_engine_options_t, pin_cpu_count) == 48);
    assert!(offset_of!(slc_engine_options_t, workspace_ops) == 56);
    assert!(offset_of!(slc_engine_options_t, trace_ring_capacity) == 64);
    assert!(offset_of!(slc_engine_options_t, trace_init_mask) == 68);
    assert!(offset_of!(slc_engine_options_t, flags) == 72);
    assert!(offset_of!(slc_engine_options_t, reserved0) == 76);

    assert!(size_of::<slc_lane_permit_t>() == 24);
    assert!(align_of::<slc_lane_permit_t>() == 8);
    assert!(offset_of!(slc_lane_permit_t, permit_id) == 8);
    assert!(offset_of!(slc_lane_permit_t, permit_ctx) == 16);

    assert!(size_of::<slc_committer_options_t>() == 96);
    assert!(align_of::<slc_committer_options_t>() == 8);
    assert!(offset_of!(slc_committer_options_t, total_items) == 8);
    assert!(offset_of!(slc_committer_options_t, max_reorder_window) == 16);
    assert!(offset_of!(slc_committer_options_t, drain_mode) == 20);
    assert!(offset_of!(slc_committer_options_t, sink_fn) == 24);
    assert!(offset_of!(slc_committer_options_t, destroy_artifact) == 32);
    assert!(offset_of!(slc_committer_options_t, sink_ctx) == 40);
    assert!(offset_of!(slc_committer_options_t, ready_cq_or_null) == 48);
    assert!(offset_of!(slc_committer_options_t, ready_node_or_null) == 56);
    assert!(offset_of!(slc_committer_options_t, ready_user_ctx) == 64);
    assert!(offset_of!(slc_committer_options_t, ready_user_tag) == 72);
    assert!(offset_of!(slc_committer_options_t, flags) == 80);
    assert!(offset_of!(slc_committer_options_t, reserved0) == 84);
    assert!(offset_of!(slc_committer_options_t, max_window_watches) == 88);
    assert!(offset_of!(slc_committer_options_t, reserved1) == 92);

    assert!(size_of::<slc_timer_options_t>() == 32);
    assert!(align_of::<slc_timer_options_t>() == 8);
    assert!(offset_of!(slc_timer_options_t, cb_or_null) == 8);
    assert!(offset_of!(slc_timer_options_t, cq_or_null) == 16);
    assert!(offset_of!(slc_timer_options_t, flags) == 24);
    assert!(offset_of!(slc_timer_options_t, reserved0) == 28);

    assert!(size_of::<slc_engine_batch_item_t>() == 40);
    assert!(align_of::<slc_engine_batch_item_t>() == 8);
    assert!(offset_of!(slc_engine_batch_item_t, node_or_null) == 0);
    assert!(offset_of!(slc_engine_batch_item_t, fn_) == 8);
    assert!(offset_of!(slc_engine_batch_item_t, task_ctx) == 16);
    assert!(offset_of!(slc_engine_batch_item_t, destroy_ctx) == 24);
    assert!(offset_of!(slc_engine_batch_item_t, prio) == 32);
    assert!(offset_of!(slc_engine_batch_item_t, lane_cls) == 33);
    assert!(offset_of!(slc_engine_batch_item_t, reserved) == 34);

    assert!(size_of::<slc_committer_batch_item_t>() == 16);
    assert!(align_of::<slc_committer_batch_item_t>() == 8);
    assert!(offset_of!(slc_committer_batch_item_t, ordinal) == 0);
    assert!(offset_of!(slc_committer_batch_item_t, artifact) == 8);
};

#[cfg(target_pointer_width = "32")]
const _: () = {
    assert!(size_of::<slc_lane_options_t>() == 44);
    assert!(offset_of!(slc_lane_options_t, max_cancel_groups) == 36);
    assert!(offset_of!(slc_lane_options_t, reserved0) == 40);

    assert!(size_of::<slc_committer_options_t>() == 72);
    assert!(offset_of!(slc_committer_options_t, max_window_watches) == 64);
    assert!(offset_of!(slc_committer_options_t, reserved1) == 68);

    assert!(size_of::<slc_engine_batch_item_t>() == 24);
    assert!(offset_of!(slc_engine_batch_item_t, prio) == 16);
    assert!(offset_of!(slc_engine_batch_item_t, lane_cls) == 17);
    assert!(offset_of!(slc_engine_batch_item_t, reserved) == 18);
};

/* --------------------------------------------------------------------------
 * All 102 SLUICE_1.0..1.10 extern "C" Functions
 * -------------------------------------------------------------------------- */
extern "C" {
    // Version & diagnostics (2)
    pub fn slc_abi_version() -> u32;
    pub fn slc_err_str(code: slc_err_t) -> *const c_char;

    // Initializers (11)
    pub fn slc_engine_options_init(opts: *mut slc_engine_options_t, opts_size: usize) -> slc_err_t;
    pub fn slc_slot_workspace_ops_init(
        ops: *mut slc_slot_workspace_ops_t,
        ops_size: usize,
    ) -> slc_err_t;
    pub fn slc_lane_ops_init(ops: *mut slc_lane_ops_t, ops_size: usize) -> slc_err_t;
    pub fn slc_cq_options_init(opts: *mut slc_cq_options_t, opts_size: usize) -> slc_err_t;
    pub fn slc_cq_node_init(node: *mut slc_cq_node_t, node_size: usize) -> slc_err_t;
    pub fn slc_op_attrs_init(attrs: *mut slc_op_attrs_t, attrs_size: usize) -> slc_err_t;
    pub fn slc_gate_options_init(opts: *mut slc_gate_options_t, opts_size: usize) -> slc_err_t;
    pub fn slc_lane_options_init(opts: *mut slc_lane_options_t, opts_size: usize) -> slc_err_t;
    pub fn slc_task_node_init(node: *mut slc_task_node_t, node_size: usize) -> slc_err_t;
    pub fn slc_committer_options_init(
        opts: *mut slc_committer_options_t,
        opts_size: usize,
    ) -> slc_err_t;
    pub fn slc_timer_options_init(opts: *mut slc_timer_options_t, opts_size: usize) -> slc_err_t;

    // Engine lifecycle, tracking & posting (11)
    pub fn slc_engine_create(
        opts: *const slc_engine_options_t,
        out_engine: *mut slc_engine_t,
    ) -> slc_err_t;
    pub fn slc_engine_request_close(engine: slc_engine_t) -> slc_err_t;
    pub fn slc_engine_destroy(engine: slc_engine_t, quiesce_timeout_ms: u64) -> slc_err_t;
    pub fn slc_engine_worker_count(engine: slc_engine_t) -> u32;
    pub fn slc_engine_in_worker_thread(engine: slc_engine_t) -> bool;
    pub fn slc_engine_track_op_begin(engine: slc_engine_t) -> slc_err_t;
    pub fn slc_engine_track_op_clone(engine: slc_engine_t) -> slc_err_t;
    pub fn slc_engine_track_op_end(engine: slc_engine_t) -> slc_err_t;
    pub fn slc_engine_post(
        engine: slc_engine_t,
        prio: slc_priority_t,
        lane_cls: slc_lane_class_t,
        fn_: slc_work_fn_t,
        task_ctx: *mut c_void,
        destroy_ctx: slc_destroy_ctx_fn_t,
    ) -> slc_err_t;
    pub fn slc_engine_post_node(
        engine: slc_engine_t,
        node: *mut slc_task_node_t,
        prio: slc_priority_t,
        lane_cls: slc_lane_class_t,
        fn_: slc_work_fn_t,
        task_ctx: *mut c_void,
        destroy_ctx: slc_destroy_ctx_fn_t,
    ) -> slc_err_t;
    pub fn slc_engine_post_batch(
        engine: slc_engine_t,
        items: *const slc_engine_batch_item_t,
        count: usize,
        out_submitted: *mut usize,
    ) -> slc_err_t;

    // WorkerSlot borrow (2)
    pub fn slc_slot_borrow(
        engine: slc_engine_t,
        expected_type_tag: u64,
        out_slot_id: *mut u32,
        out_workspace: *mut *mut c_void,
    ) -> slc_err_t;
    pub fn slc_slot_unborrow(engine: slc_engine_t) -> slc_err_t;

    // ByteGate (11)
    pub fn slc_gate_create(
        eng: slc_engine_t,
        total_bytes: i64,
        fast_reserve_bytes: i64,
        clamp_oversized: bool,
        out_gate: *mut slc_gate_t,
    ) -> slc_err_t;
    pub fn slc_gate_create_ex(
        eng: slc_engine_t,
        opts: *const slc_gate_options_t,
        out_gate: *mut slc_gate_t,
    ) -> slc_err_t;
    pub fn slc_gate_acquire_sync(
        gate: slc_gate_t,
        grp_or_null: slc_group_t,
        ordinal: u32,
        cls: slc_lane_class_t,
        est_bytes: i64,
        out_lease: *mut slc_lease_token_t,
    ) -> slc_err_t;
    pub fn slc_gate_acquire_async(
        gate: slc_gate_t,
        grp_or_null: slc_group_t,
        ordinal: u32,
        cls: slc_lane_class_t,
        est_bytes: i64,
        storage: *mut slc_op_storage_t,
        cb: slc_gate_complete_fn_t,
        cb_ctx: *mut c_void,
        out_lease_if_ok: *mut slc_lease_token_t,
        out_op: *mut slc_op_t,
    ) -> slc_err_t;
    pub fn slc_gate_acquire_async_ex(
        gate: slc_gate_t,
        grp_or_null: slc_group_t,
        ordinal: u32,
        cls: slc_lane_class_t,
        est_bytes: i64,
        attrs_or_null: *const slc_op_attrs_t,
        storage: *mut slc_op_storage_t,
        cb_or_null: slc_gate_complete_fn_t,
        cb_or_cq_ctx: *mut c_void,
        out_lease_if_ok: *mut slc_lease_token_t,
        out_op: *mut slc_op_t,
    ) -> slc_err_t;
    pub fn slc_gate_try_acquire(
        gate: slc_gate_t,
        grp_or_null: slc_group_t,
        ordinal: u32,
        cls: slc_lane_class_t,
        est_bytes: i64,
        out_lease: *mut slc_lease_token_t,
    ) -> slc_err_t;
    pub fn slc_gate_release(gate: slc_gate_t, lease: slc_lease_token_t) -> slc_err_t;
    pub fn slc_gate_release_batch(
        gate: slc_gate_t,
        leases: *const slc_lease_token_t,
        count: usize,
        out_released: *mut usize,
    ) -> slc_err_t;
    pub fn slc_gate_shrink_lease(
        gate: slc_gate_t,
        lease: slc_lease_token_t,
        new_bytes: i64,
    ) -> slc_err_t;
    pub fn slc_gate_try_resize_lease(
        gate: slc_gate_t,
        lease: slc_lease_token_t,
        new_cls: slc_lane_class_t,
        new_bytes: i64,
    ) -> slc_err_t;
    pub fn slc_gate_set_budget(
        gate: slc_gate_t,
        new_total_bytes: i64,
        new_fast_reserve_bytes: i64,
    ) -> slc_err_t;
    pub fn slc_gate_destroy(gate: slc_gate_t) -> slc_err_t;

    // ResourceLane (13)
    pub fn slc_lane_create(
        eng: slc_engine_t,
        capacity_k: u32,
        fast_reserve_k: u32,
        ops: *const slc_lane_ops_t,
        out_lane: *mut slc_lane_t,
    ) -> slc_err_t;
    pub fn slc_lane_create_ex(
        eng: slc_engine_t,
        opts: *const slc_lane_options_t,
        out_lane: *mut slc_lane_t,
    ) -> slc_err_t;
    pub fn slc_lane_run_sync(
        lane: slc_lane_t,
        grp_or_null: slc_group_t,
        ordinal: u32,
        cls: slc_lane_class_t,
        leaf_fn: slc_lane_leaf_fn_t,
        leaf_ctx: *mut c_void,
        out_leaf_rc: *mut slc_err_t,
    ) -> slc_err_t;
    pub fn slc_lane_run_async(
        lane: slc_lane_t,
        grp_or_null: slc_group_t,
        ordinal: u32,
        cls: slc_lane_class_t,
        storage: *mut slc_op_storage_t,
        leaf_fn: slc_lane_leaf_fn_t,
        leaf_ctx: *mut c_void,
        done_cb: slc_lane_done_fn_t,
        done_ctx: *mut c_void,
        out_leaf_rc_if_ok: *mut slc_err_t,
        out_op: *mut slc_op_t,
    ) -> slc_err_t;
    pub fn slc_lane_run_sync_prio(
        lane: slc_lane_t,
        grp_or_null: slc_group_t,
        ordinal: u32,
        cls: slc_lane_class_t,
        priority_key: u64,
        leaf_fn: slc_lane_leaf_fn_t,
        leaf_ctx: *mut c_void,
        out_leaf_rc: *mut slc_err_t,
    ) -> slc_err_t;
    pub fn slc_lane_run_async_prio(
        lane: slc_lane_t,
        grp_or_null: slc_group_t,
        ordinal: u32,
        cls: slc_lane_class_t,
        priority_key: u64,
        storage: *mut slc_op_storage_t,
        leaf_fn: slc_lane_leaf_fn_t,
        leaf_ctx: *mut c_void,
        done_cb: slc_lane_done_fn_t,
        done_ctx: *mut c_void,
        out_leaf_rc_if_ok: *mut slc_err_t,
        out_op: *mut slc_op_t,
    ) -> slc_err_t;
    pub fn slc_lane_run_async_ex(
        lane: slc_lane_t,
        grp_or_null: slc_group_t,
        ordinal: u32,
        cls: slc_lane_class_t,
        attrs_or_null: *const slc_op_attrs_t,
        storage: *mut slc_op_storage_t,
        leaf_fn: slc_lane_leaf_fn_t,
        leaf_ctx: *mut c_void,
        done_cb_or_null: slc_lane_done_fn_t,
        done_or_cq_ctx: *mut c_void,
        out_leaf_rc_if_ok: *mut slc_err_t,
        out_op: *mut slc_op_t,
    ) -> slc_err_t;
    pub fn slc_lane_try_acquire_permit(
        lane: slc_lane_t,
        grp_or_null: slc_group_t,
        ordinal: u32,
        cls: slc_lane_class_t,
        out_permit: *mut slc_lane_permit_t,
    ) -> slc_err_t;
    pub fn slc_lane_acquire_permit_async(
        lane: slc_lane_t,
        grp_or_null: slc_group_t,
        ordinal: u32,
        cls: slc_lane_class_t,
        attrs: *const slc_op_attrs_t,
        storage: *mut slc_op_storage_t,
        cq_ctx: *mut c_void,
        out_permit_if_ok: *mut slc_lane_permit_t,
        out_op: *mut slc_op_t,
    ) -> slc_err_t;
    pub fn slc_lane_release_permit(lane: slc_lane_t, token: slc_permit_token_t) -> slc_err_t;
    pub fn slc_lane_release_permit_batch(
        lane: slc_lane_t,
        tokens: *const slc_permit_token_t,
        count: usize,
        out_released: *mut usize,
    ) -> slc_err_t;
    pub fn slc_lane_set_limit(
        lane: slc_lane_t,
        new_active_limit: u32,
        new_fast_reserve_k: u32,
    ) -> slc_err_t;
    pub fn slc_lane_destroy(lane: slc_lane_t) -> slc_err_t;

    // Universal op cancel (1)
    pub fn slc_op_cancel(op: slc_op_t) -> bool;

    // OrderedCommitter (14)
    pub fn slc_committer_create(
        eng: slc_engine_t,
        total_items: u32,
        max_reorder_window: u32,
        sink_fn: slc_commit_sink_fn_t,
        destroy_artifact: slc_destroy_ctx_fn_t,
        sink_ctx: *mut c_void,
        out_committer: *mut slc_committer_t,
    ) -> slc_err_t;
    pub fn slc_committer_create_ex(
        eng: slc_engine_t,
        opts: *const slc_committer_options_t,
        out_committer: *mut slc_committer_t,
    ) -> slc_err_t;
    pub fn slc_committer_submit(
        committer: slc_committer_t,
        ordinal: u32,
        artifact: *mut c_void,
    ) -> slc_err_t;
    pub fn slc_committer_try_submit(
        committer: slc_committer_t,
        ordinal: u64,
        artifact: *mut c_void,
    ) -> slc_err_t;
    pub fn slc_committer_finish(committer: slc_committer_t, final_total_items: u64) -> slc_err_t;
    pub fn slc_committer_drain_ready(
        committer: slc_committer_t,
        max_items: u32,
        out_drained: *mut u32,
    ) -> slc_err_t;
    pub fn slc_committer_notify_on_done(
        committer: slc_committer_t,
        cq: slc_cq_t,
        node: *mut slc_cq_node_t,
        user_ctx: *mut c_void,
        user_tag: u64,
    ) -> slc_err_t;
    pub fn slc_committer_watch_window(
        committer: slc_committer_t,
        target_ordinal: u64,
        cq: slc_cq_t,
        node: *mut slc_cq_node_t,
        user_ctx: *mut c_void,
        user_tag: u64,
    ) -> slc_err_t;
    pub fn slc_committer_disarm_window_watch(
        committer: slc_committer_t,
        out_disarmed: *mut bool,
    ) -> slc_err_t;
    pub fn slc_committer_watch_window_ex(
        committer: slc_committer_t,
        target_ordinal: u64,
        cq: slc_cq_t,
        node: *mut slc_cq_node_t,
        user_ctx: *mut c_void,
        user_tag: u64,
        out_token: *mut slc_window_watch_token_t,
    ) -> slc_err_t;
    pub fn slc_committer_cancel_window_watch(
        committer: slc_committer_t,
        token: slc_window_watch_token_t,
        out_cancelled: *mut bool,
    ) -> slc_err_t;
    pub fn slc_committer_complete_batch(
        committer: slc_committer_t,
        items: *const slc_committer_batch_item_t,
        count: usize,
        out_submitted: *mut usize,
    ) -> slc_err_t;
    pub fn slc_committer_wait_all(
        committer: slc_committer_t,
        out_err_ord: *mut u32,
        out_err: *mut slc_err_t,
    ) -> slc_err_t;
    pub fn slc_committer_destroy(committer: slc_committer_t) -> slc_err_t;

    // TaskGroup (10)
    pub fn slc_group_create(
        eng: slc_engine_t,
        cls: slc_lane_class_t,
        soft_deadline_ms: u64,
        out_group: *mut slc_group_t,
    ) -> slc_err_t;
    pub fn slc_group_submit(
        grp: slc_group_t,
        ordinal: u32,
        prio: slc_priority_t,
        release_gate_or_null: slc_gate_t,
        lease_to_release: slc_lease_token_t,
        fn_: slc_work_fn_t,
        task_ctx: *mut c_void,
        destroy_ctx: slc_destroy_ctx_fn_t,
    ) -> slc_err_t;
    pub fn slc_group_submit_node(
        grp: slc_group_t,
        node: *mut slc_task_node_t,
        ordinal: u32,
        prio: slc_priority_t,
        release_gate_or_null: slc_gate_t,
        lease_to_release: slc_lease_token_t,
        fn_: slc_work_fn_t,
        task_ctx: *mut c_void,
        destroy_ctx: slc_destroy_ctx_fn_t,
    ) -> slc_err_t;
    pub fn slc_group_seal(grp: slc_group_t) -> slc_err_t;
    pub fn slc_group_wait_sync(
        grp: slc_group_t,
        poll_or_null: slc_caller_poll_fn_t,
        poll_ctx: *mut c_void,
    ) -> slc_err_t;
    pub fn slc_group_request_cancel(
        grp: slc_group_t,
        from_ordinal: u32,
        reason: slc_err_t,
    ) -> slc_err_t;
    pub fn slc_group_report_error(
        grp: slc_group_t,
        failing_ordinal: u32,
        err: slc_err_t,
    ) -> slc_err_t;
    pub fn slc_group_min_error(
        grp: slc_group_t,
        out_ord: *mut u32,
        out_err: *mut slc_err_t,
    ) -> slc_err_t;
    pub fn slc_group_notify_on_drained(
        grp: slc_group_t,
        cq: slc_cq_t,
        node: *mut slc_cq_node_t,
        user_ctx: *mut c_void,
        user_tag: u64,
    ) -> slc_err_t;
    pub fn slc_group_destroy(grp: slc_group_t) -> slc_err_t;

    // Stats & Latency Histograms (9)
    pub fn slc_engine_get_stats(engine: slc_engine_t, out_stats: *mut slc_engine_stats_t)
        -> slc_err_t;
    pub fn slc_gate_get_stats(gate: slc_gate_t, out_stats: *mut slc_gate_stats_t) -> slc_err_t;
    pub fn slc_lane_get_stats(lane: slc_lane_t, out_stats: *mut slc_lane_stats_t) -> slc_err_t;
    pub fn slc_committer_get_stats(
        committer: slc_committer_t,
        out_stats: *mut slc_committer_stats_t,
    ) -> slc_err_t;
    pub fn slc_group_get_stats(grp: slc_group_t, out_stats: *mut slc_group_stats_t) -> slc_err_t;
    pub fn slc_cq_get_stats(cq: slc_cq_t, out_stats: *mut slc_cq_stats_t) -> slc_err_t;
    pub fn slc_engine_get_latency(
        engine: slc_engine_t,
        out_queue_wait_hist: *mut slc_latency_hist_t,
        out_exec_hist: *mut slc_latency_hist_t,
    ) -> slc_err_t;
    pub fn slc_gate_get_latency(
        gate: slc_gate_t,
        out_wait_hist: *mut slc_latency_hist_t,
    ) -> slc_err_t;
    pub fn slc_lane_get_latency(
        lane: slc_lane_t,
        out_wait_hist: *mut slc_latency_hist_t,
        out_exec_hist: *mut slc_latency_hist_t,
    ) -> slc_err_t;

    // CompletionQueue (6)
    pub fn slc_cq_create(opts: *const slc_cq_options_t, out_cq: *mut slc_cq_t) -> slc_err_t;
    pub fn slc_cq_post(
        cq: slc_cq_t,
        node: *mut slc_cq_node_t,
        user_ctx: *mut c_void,
        user_tag: u64,
        op_ec: slc_err_t,
    ) -> slc_err_t;
    pub fn slc_cq_drain(
        cq: slc_cq_t,
        out_events: *mut slc_cq_event_t,
        max_events: usize,
        out_flags: *mut u32,
    ) -> usize;
    pub fn slc_cq_close(cq: slc_cq_t) -> slc_err_t;
    pub fn slc_cq_close_and_quiesce(
        cq: slc_cq_t,
        out_active_bindings: *mut u64,
    ) -> slc_err_t;
    pub fn slc_cq_destroy(cq: slc_cq_t) -> slc_err_t;

    // Thread context, TraceRing & Monotonic Clock (5)
    pub fn slc_thread_context_flags() -> u32;
    pub fn slc_engine_set_trace_mask(engine: slc_engine_t, mask: u32) -> slc_err_t;
    pub fn slc_engine_get_trace_mask(engine: slc_engine_t, out_mask: *mut u32) -> slc_err_t;
    pub fn slc_engine_drain_trace(
        engine: slc_engine_t,
        out_events: *mut slc_trace_event_t,
        max_events: usize,
        out_count: *mut usize,
        out_dropped_total: *mut u64,
        out_flags: *mut u32,
    ) -> slc_err_t;
    pub fn slc_monotonic_now_ns() -> u64;

    // Timers (6)
    pub fn slc_timer_create(
        eng: slc_engine_t,
        opts: *const slc_timer_options_t,
        out_timer: *mut slc_timer_t,
    ) -> slc_err_t;
    pub fn slc_timer_arm_after_ms(
        timer: slc_timer_t,
        delay_ms: u64,
        user_ctx: *mut c_void,
        user_tag: u64,
    ) -> slc_err_t;
    pub fn slc_timer_arm_at_ns(
        timer: slc_timer_t,
        deadline_abs_ns: u64,
        user_ctx: *mut c_void,
        user_tag: u64,
    ) -> slc_err_t;
    pub fn slc_timer_cancel(timer: slc_timer_t, out_was_armed: *mut bool) -> slc_err_t;
    pub fn slc_timer_destroy(timer: slc_timer_t) -> slc_err_t;
    pub fn slc_timer_arm_op(
        eng: slc_engine_t,
        delay_ms_or_abs_ns: u64,
        arm_mode: u32,
        attrs_or_null: *const slc_op_attrs_t,
        storage: *mut slc_op_storage_t,
        cb_or_null: slc_timer_fire_fn_t,
        cb_or_cq_ctx: *mut c_void,
        out_op: *mut slc_op_t,
    ) -> slc_err_t;
}
