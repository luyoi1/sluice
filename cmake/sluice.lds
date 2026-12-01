SLUICE_1.0 {
  global:
    slc_abi_version;
    slc_committer_create;
    slc_committer_destroy;
    slc_committer_submit;
    slc_committer_wait_all;
    slc_engine_create;
    slc_engine_destroy;
    slc_engine_in_worker_thread;
    slc_engine_options_init;
    slc_engine_post;
    slc_engine_request_close;
    slc_engine_track_op_begin;
    slc_engine_track_op_clone;
    slc_engine_track_op_end;
    slc_engine_worker_count;
    slc_err_str;
    slc_gate_acquire_async;
    slc_gate_acquire_sync;
    slc_gate_create;
    slc_gate_destroy;
    slc_gate_release;
    slc_group_create;
    slc_group_destroy;
    slc_group_min_error;
    slc_group_report_error;
    slc_group_request_cancel;
    slc_group_seal;
    slc_group_submit;
    slc_group_wait_sync;
    slc_lane_create;
    slc_lane_destroy;
    slc_lane_ops_init;
    slc_lane_run_async;
    slc_lane_run_sync;
    slc_op_cancel;
    slc_slot_borrow;
    slc_slot_unborrow;
    slc_slot_workspace_ops_init;
  local:
    *;
};

SLUICE_1.1 {
  global:
    slc_committer_get_stats;
    slc_engine_get_stats;
    slc_gate_get_stats;
    slc_group_get_stats;
    slc_lane_get_stats;
} SLUICE_1.0;

SLUICE_1.2 {
  global:
    slc_gate_shrink_lease;
    slc_lane_run_async_prio;
    slc_lane_run_sync_prio;
} SLUICE_1.1;
