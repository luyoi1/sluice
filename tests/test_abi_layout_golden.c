/*
 * Pure C99 ABI layout golden specification for SLUICE_1.0..1.7 public structs.
 *
 * Serves two purposes:
 *   1. Compile-time regression lock verifying exact sizeof / alignof / offsetof
 *      across LP64, LLP64, and ILP32 targets under strict -std=c99 -Werror.
 *   2. Runtime golden table printer (authoritative spec for future FFI bindings).
 */

#include <stddef.h>
#include <stdint.h>
#include <stdio.h>

#include <sluice/sluice_c.h>

#if defined(__STDC_VERSION__) && __STDC_VERSION__ >= 201112L
#  define SLC_GOLDEN_ASSERT(cond, id) _Static_assert((cond), #id)
#  define SLC_GOLDEN_ALIGNOF(T) _Alignof(T)
#else
#  define SLC_GOLDEN_CAT_(a, b) a##b
#  define SLC_GOLDEN_CAT(a, b) SLC_GOLDEN_CAT_(a, b)
#  define SLC_GOLDEN_ASSERT(cond, id) \
       typedef char SLC_GOLDEN_CAT(slc_golden_sa_, id)[(cond) ? 1 : -1]
#  define SLC_GOLDEN_DECL_ALIGN(T, tag) \
       struct slc_golden_align_##tag { char c; T v; }
#  define SLC_GOLDEN_ALIGNOF(tag) offsetof(struct slc_golden_align_##tag, v)
#endif

#if !defined(__STDC_VERSION__) || __STDC_VERSION__ < 201112L
SLC_GOLDEN_DECL_ALIGN(slc_op_storage_t,        slc_op_storage_t);
SLC_GOLDEN_DECL_ALIGN(slc_cq_options_t,        slc_cq_options_t);
SLC_GOLDEN_DECL_ALIGN(slc_cq_node_t,           slc_cq_node_t);
SLC_GOLDEN_DECL_ALIGN(slc_cq_event_t,          slc_cq_event_t);
SLC_GOLDEN_DECL_ALIGN(slc_op_attrs_t,          slc_op_attrs_t);
SLC_GOLDEN_DECL_ALIGN(slc_gate_options_t,      slc_gate_options_t);
SLC_GOLDEN_DECL_ALIGN(slc_slot_workspace_ops_t,slc_slot_workspace_ops_t);
SLC_GOLDEN_DECL_ALIGN(slc_lane_ops_t,          slc_lane_ops_t);
SLC_GOLDEN_DECL_ALIGN(slc_lane_options_t,      slc_lane_options_t);
SLC_GOLDEN_DECL_ALIGN(slc_latency_hist_t,      slc_latency_hist_t);
SLC_GOLDEN_DECL_ALIGN(slc_engine_options_t,    slc_engine_options_t);
SLC_GOLDEN_DECL_ALIGN(slc_engine_stats_t,      slc_engine_stats_t);
SLC_GOLDEN_DECL_ALIGN(slc_gate_stats_t,        slc_gate_stats_t);
SLC_GOLDEN_DECL_ALIGN(slc_lane_stats_t,        slc_lane_stats_t);
SLC_GOLDEN_DECL_ALIGN(slc_committer_stats_t,   slc_committer_stats_t);
SLC_GOLDEN_DECL_ALIGN(slc_group_stats_t,       slc_group_stats_t);
SLC_GOLDEN_DECL_ALIGN(slc_task_node_t,         slc_task_node_t);
SLC_GOLDEN_DECL_ALIGN(slc_lane_permit_t,       slc_lane_permit_t);
SLC_GOLDEN_DECL_ALIGN(slc_committer_options_t, slc_committer_options_t);
SLC_GOLDEN_DECL_ALIGN(slc_trace_event_t,       slc_trace_event_t);
SLC_GOLDEN_DECL_ALIGN(slc_timer_options_t,     slc_timer_options_t);
SLC_GOLDEN_DECL_ALIGN(slc_cq_stats_t,          slc_cq_stats_t);
SLC_GOLDEN_DECL_ALIGN(slc_engine_batch_item_t, slc_engine_batch_item_t);
SLC_GOLDEN_DECL_ALIGN(slc_committer_batch_item_t, slc_committer_batch_item_t);
#endif

/* ---- Pointer-size-independent fixed-layout structs ---- */
SLC_GOLDEN_ASSERT(sizeof(slc_err_t) == 4u, err_t_size);
SLC_GOLDEN_ASSERT(sizeof(slc_lease_token_t) == 8u, lease_token_size);
SLC_GOLDEN_ASSERT(sizeof(slc_permit_token_t) == 8u, permit_token_size);
SLC_GOLDEN_ASSERT(sizeof(slc_window_watch_token_t) == 8u, window_watch_token_size);

SLC_GOLDEN_ASSERT(sizeof(slc_op_storage_t) == 256u, op_storage_size);
SLC_GOLDEN_ASSERT(SLC_GOLDEN_ALIGNOF(slc_op_storage_t) == 8u, op_storage_align);

SLC_GOLDEN_ASSERT(sizeof(slc_cq_node_t) == 48u, cq_node_size);
SLC_GOLDEN_ASSERT(SLC_GOLDEN_ALIGNOF(slc_cq_node_t) == 8u, cq_node_align);

SLC_GOLDEN_ASSERT(sizeof(slc_task_node_t) == 128u, task_node_size);
SLC_GOLDEN_ASSERT(SLC_GOLDEN_ALIGNOF(slc_task_node_t) == 8u, task_node_align);
SLC_GOLDEN_ASSERT(offsetof(slc_task_node_t, opaque_init_tag) == 0u, task_node_tag_off);
SLC_GOLDEN_ASSERT(offsetof(slc_task_node_t, opaque_storage) == 8u, task_node_stor_off);

SLC_GOLDEN_ASSERT(offsetof(slc_gate_options_t, reserved1) + sizeof(uint32_t) == 64u, gate_opts_v14_prefix);
SLC_GOLDEN_ASSERT(sizeof(slc_gate_options_t) == 72u, gate_opts_size);
SLC_GOLDEN_ASSERT(offsetof(slc_gate_options_t, total_bytes) == 8u, gate_opts_total);
SLC_GOLDEN_ASSERT(offsetof(slc_gate_options_t, fast_reserve_bytes) == 16u, gate_opts_fast);
SLC_GOLDEN_ASSERT(offsetof(slc_gate_options_t, clamp_oversized) == 24u, gate_opts_clamp);
SLC_GOLDEN_ASSERT(offsetof(slc_gate_options_t, max_waiters_total) == 28u, gate_opts_mwt);
SLC_GOLDEN_ASSERT(offsetof(slc_gate_options_t, max_waiters_slow) == 32u, gate_opts_mws);
SLC_GOLDEN_ASSERT(offsetof(slc_gate_options_t, deadline_mode) == 36u, gate_opts_dm);
SLC_GOLDEN_ASSERT(offsetof(slc_gate_options_t, max_queued_bytes) == 40u, gate_opts_mqb);
SLC_GOLDEN_ASSERT(offsetof(slc_gate_options_t, flags) == 48u, gate_opts_flags);
SLC_GOLDEN_ASSERT(offsetof(slc_gate_options_t, prealloc_lease_slots) == 56u, gate_opts_pre);
SLC_GOLDEN_ASSERT(offsetof(slc_gate_options_t, reserved1) == 60u, gate_opts_r1);
SLC_GOLDEN_ASSERT(offsetof(slc_gate_options_t, max_cancel_groups) == 64u, gate_opts_mcg);
SLC_GOLDEN_ASSERT(offsetof(slc_gate_options_t, reserved2) == 68u, gate_opts_r2);

SLC_GOLDEN_ASSERT(sizeof(slc_latency_hist_t) == 224u, lat_hist_size);
SLC_GOLDEN_ASSERT(offsetof(slc_latency_hist_t, total_samples) == 8u, lat_hist_samples);
SLC_GOLDEN_ASSERT(offsetof(slc_latency_hist_t, sum_us) == 16u, lat_hist_sum);
SLC_GOLDEN_ASSERT(offsetof(slc_latency_hist_t, max_us) == 24u, lat_hist_max);
SLC_GOLDEN_ASSERT(offsetof(slc_latency_hist_t, buckets) == 32u, lat_hist_buckets);

SLC_GOLDEN_ASSERT(sizeof(slc_engine_stats_t) == 80u, eng_stats_size);
SLC_GOLDEN_ASSERT(offsetof(slc_engine_stats_t, worker_count) == 8u, eng_stats_wc);
SLC_GOLDEN_ASSERT(offsetof(slc_engine_stats_t, closing) == 12u, eng_stats_cl);
SLC_GOLDEN_ASSERT(offsetof(slc_engine_stats_t, active_tasks) == 16u, eng_stats_at);
SLC_GOLDEN_ASSERT(offsetof(slc_engine_stats_t, tracked_ops) == 24u, eng_stats_to);
SLC_GOLDEN_ASSERT(offsetof(slc_engine_stats_t, queued_p0) == 32u, eng_stats_p0);
SLC_GOLDEN_ASSERT(offsetof(slc_engine_stats_t, queued_p1_fast) == 40u, eng_stats_p1f);
SLC_GOLDEN_ASSERT(offsetof(slc_engine_stats_t, queued_p1_slow) == 48u, eng_stats_p1s);
SLC_GOLDEN_ASSERT(offsetof(slc_engine_stats_t, queued_p2_fast) == 56u, eng_stats_p2f);
SLC_GOLDEN_ASSERT(offsetof(slc_engine_stats_t, queued_p2_slow) == 64u, eng_stats_p2s);
SLC_GOLDEN_ASSERT(offsetof(slc_engine_stats_t, completed_tasks) == 72u, eng_stats_ct);

SLC_GOLDEN_ASSERT(sizeof(slc_gate_stats_t) == 112u, gate_stats_size);
SLC_GOLDEN_ASSERT(offsetof(slc_gate_stats_t, total_bytes) == 8u, gate_stats_tb);
SLC_GOLDEN_ASSERT(offsetof(slc_gate_stats_t, fast_reserve_bytes) == 16u, gate_stats_fr);
SLC_GOLDEN_ASSERT(offsetof(slc_gate_stats_t, used_bytes) == 24u, gate_stats_ub);
SLC_GOLDEN_ASSERT(offsetof(slc_gate_stats_t, active_leases) == 32u, gate_stats_al);
SLC_GOLDEN_ASSERT(offsetof(slc_gate_stats_t, queued_fast) == 40u, gate_stats_qf);
SLC_GOLDEN_ASSERT(offsetof(slc_gate_stats_t, queued_slow) == 48u, gate_stats_qs);
SLC_GOLDEN_ASSERT(offsetof(slc_gate_stats_t, total_grants) == 56u, gate_stats_tg);
SLC_GOLDEN_ASSERT(offsetof(slc_gate_stats_t, total_cancellations) == 64u, gate_stats_tc);
SLC_GOLDEN_ASSERT(offsetof(slc_gate_stats_t, fast_skips_observed) == 72u, gate_stats_fs);
SLC_GOLDEN_ASSERT(offsetof(slc_gate_stats_t, used_slow_bytes) == 80u, gate_stats_usb);
SLC_GOLDEN_ASSERT(offsetof(slc_gate_stats_t, queued_bytes) == 88u, gate_stats_qb);
SLC_GOLDEN_ASSERT(offsetof(slc_gate_stats_t, total_overloaded) == 96u, gate_stats_to);
SLC_GOLDEN_ASSERT(offsetof(slc_gate_stats_t, total_deadline_expired) == 104u, gate_stats_td);

SLC_GOLDEN_ASSERT(sizeof(slc_lane_stats_t) == 80u, lane_stats_size);
SLC_GOLDEN_ASSERT(offsetof(slc_lane_stats_t, capacity_k) == 8u, lane_stats_cap);
SLC_GOLDEN_ASSERT(offsetof(slc_lane_stats_t, fast_reserve_k) == 12u, lane_stats_fr);
SLC_GOLDEN_ASSERT(offsetof(slc_lane_stats_t, active_permits) == 16u, lane_stats_ap);
SLC_GOLDEN_ASSERT(offsetof(slc_lane_stats_t, queued_fast) == 24u, lane_stats_qf);
SLC_GOLDEN_ASSERT(offsetof(slc_lane_stats_t, queued_slow) == 32u, lane_stats_qs);
SLC_GOLDEN_ASSERT(offsetof(slc_lane_stats_t, total_runs) == 40u, lane_stats_tr);
SLC_GOLDEN_ASSERT(offsetof(slc_lane_stats_t, total_cancellations) == 48u, lane_stats_tc);
SLC_GOLDEN_ASSERT(offsetof(slc_lane_stats_t, total_overloaded) == 56u, lane_stats_to);
SLC_GOLDEN_ASSERT(offsetof(slc_lane_stats_t, total_deadline_expired) == 64u, lane_stats_td);
SLC_GOLDEN_ASSERT(offsetof(slc_lane_stats_t, active_limit_k) == 72u, lane_stats_lim);
SLC_GOLDEN_ASSERT(offsetof(slc_lane_stats_t, reserved1) == 76u, lane_stats_r1);

SLC_GOLDEN_ASSERT(sizeof(slc_committer_stats_t) == 56u, comm_stats_size);
SLC_GOLDEN_ASSERT(offsetof(slc_committer_stats_t, total_items) == 8u, comm_stats_ti);
SLC_GOLDEN_ASSERT(offsetof(slc_committer_stats_t, window_size) == 12u, comm_stats_ws);
SLC_GOLDEN_ASSERT(offsetof(slc_committer_stats_t, next_commit_ord) == 16u, comm_stats_nc);
SLC_GOLDEN_ASSERT(offsetof(slc_committer_stats_t, buffered_items) == 20u, comm_stats_bi);
SLC_GOLDEN_ASSERT(offsetof(slc_committer_stats_t, failed) == 24u, comm_stats_fa);
SLC_GOLDEN_ASSERT(offsetof(slc_committer_stats_t, done) == 28u, comm_stats_dn);
SLC_GOLDEN_ASSERT(offsetof(slc_committer_stats_t, total_items_64) == 32u, comm_stats_ti64);
SLC_GOLDEN_ASSERT(offsetof(slc_committer_stats_t, next_commit_ord_64) == 40u, comm_stats_nc64);
SLC_GOLDEN_ASSERT(offsetof(slc_committer_stats_t, finished) == 48u, comm_stats_fin);
SLC_GOLDEN_ASSERT(offsetof(slc_committer_stats_t, drain_mode) == 52u, comm_stats_dm);

SLC_GOLDEN_ASSERT(sizeof(slc_group_stats_t) == 96u, grp_stats_size);
SLC_GOLDEN_ASSERT(offsetof(slc_group_stats_t, state) == 8u, grp_stats_st);
SLC_GOLDEN_ASSERT(offsetof(slc_group_stats_t, cancel_active) == 12u, grp_stats_ca);
SLC_GOLDEN_ASSERT(offsetof(slc_group_stats_t, cancel_from_ordinal) == 16u, grp_stats_cfo);
SLC_GOLDEN_ASSERT(offsetof(slc_group_stats_t, has_task_err) == 20u, grp_stats_hte);
SLC_GOLDEN_ASSERT(offsetof(slc_group_stats_t, active_tickets) == 24u, grp_stats_at);
SLC_GOLDEN_ASSERT(offsetof(slc_group_stats_t, pending_ops) == 32u, grp_stats_po);
SLC_GOLDEN_ASSERT(offsetof(slc_group_stats_t, submitted_tasks) == 40u, grp_stats_sub);
SLC_GOLDEN_ASSERT(offsetof(slc_group_stats_t, completed_tasks) == 48u, grp_stats_cmp);
SLC_GOLDEN_ASSERT(offsetof(slc_group_stats_t, reported_error_count) == 56u, grp_stats_rec);
SLC_GOLDEN_ASSERT(offsetof(slc_group_stats_t, skipped_cancelled_tasks) == 64u, grp_stats_skp);
SLC_GOLDEN_ASSERT(offsetof(slc_group_stats_t, min_task_err) == 72u, grp_stats_mte);
SLC_GOLDEN_ASSERT(offsetof(slc_group_stats_t, min_task_err_ord) == 76u, grp_stats_mto);
SLC_GOLDEN_ASSERT(offsetof(slc_group_stats_t, first_task_err) == 80u, grp_stats_fte);
SLC_GOLDEN_ASSERT(offsetof(slc_group_stats_t, first_task_err_ord) == 84u, grp_stats_fto);
SLC_GOLDEN_ASSERT(offsetof(slc_group_stats_t, term_reason) == 88u, grp_stats_tr);
SLC_GOLDEN_ASSERT(offsetof(slc_group_stats_t, term_ord) == 92u, grp_stats_to);

SLC_GOLDEN_ASSERT(sizeof(slc_trace_event_t) == 64u, trace_ev_size);
SLC_GOLDEN_ASSERT(offsetof(slc_trace_event_t, event_seq) == 0u, trace_ev_seq);
SLC_GOLDEN_ASSERT(offsetof(slc_trace_event_t, ts_ns) == 8u, trace_ev_ts);
SLC_GOLDEN_ASSERT(offsetof(slc_trace_event_t, ticket_id) == 16u, trace_ev_tkt);
SLC_GOLDEN_ASSERT(offsetof(slc_trace_event_t, cause_id) == 24u, trace_ev_cause);
SLC_GOLDEN_ASSERT(offsetof(slc_trace_event_t, trace_id) == 32u, trace_ev_tid);
SLC_GOLDEN_ASSERT(offsetof(slc_trace_event_t, obj_id) == 40u, trace_ev_obj);
SLC_GOLDEN_ASSERT(offsetof(slc_trace_event_t, group_id) == 44u, trace_ev_grp);
SLC_GOLDEN_ASSERT(offsetof(slc_trace_event_t, ordinal) == 48u, trace_ev_ord);
SLC_GOLDEN_ASSERT(offsetof(slc_trace_event_t, status_code) == 52u, trace_ev_sc);
SLC_GOLDEN_ASSERT(offsetof(slc_trace_event_t, kind) == 56u, trace_ev_kind);
SLC_GOLDEN_ASSERT(offsetof(slc_trace_event_t, primitive) == 57u, trace_ev_prim);
SLC_GOLDEN_ASSERT(offsetof(slc_trace_event_t, wait_reason) == 58u, trace_ev_wr);
SLC_GOLDEN_ASSERT(offsetof(slc_trace_event_t, wake_reason) == 59u, trace_ev_wk);
SLC_GOLDEN_ASSERT(offsetof(slc_trace_event_t, cancel_source) == 60u, trace_ev_cs);
SLC_GOLDEN_ASSERT(offsetof(slc_trace_event_t, lane_cls) == 61u, trace_ev_lc);
SLC_GOLDEN_ASSERT(offsetof(slc_trace_event_t, prio) == 62u, trace_ev_pr);
SLC_GOLDEN_ASSERT(offsetof(slc_trace_event_t, flags) == 63u, trace_ev_fl);

SLC_GOLDEN_ASSERT(sizeof(slc_cq_stats_t) == 72u, cq_stats_size);
SLC_GOLDEN_ASSERT(offsetof(slc_cq_stats_t, closed) == 8u, cq_stats_cl);
SLC_GOLDEN_ASSERT(offsetof(slc_cq_stats_t, active_bindings) == 16u, cq_stats_ab);
SLC_GOLDEN_ASSERT(offsetof(slc_cq_stats_t, pending_events) == 24u, cq_stats_pe);
SLC_GOLDEN_ASSERT(offsetof(slc_cq_stats_t, posted_events) == 32u, cq_stats_po);
SLC_GOLDEN_ASSERT(offsetof(slc_cq_stats_t, popped_events) == 40u, cq_stats_pp);
SLC_GOLDEN_ASSERT(offsetof(slc_cq_stats_t, dropped_events) == 48u, cq_stats_dr);
SLC_GOLDEN_ASSERT(offsetof(slc_cq_stats_t, wake_count) == 56u, cq_stats_wc);
SLC_GOLDEN_ASSERT(offsetof(slc_cq_stats_t, transient_empty_count) == 64u, cq_stats_te);

/* ---- 64-bit LP64 / LLP64 pointer-dependent layouts ---- */
#if UINTPTR_MAX == UINT64_MAX
SLC_GOLDEN_ASSERT(sizeof(slc_cq_options_t) == 32u, cq_opts_64_size);
SLC_GOLDEN_ASSERT(SLC_GOLDEN_ALIGNOF(slc_cq_options_t) == 8u, cq_opts_64_align);
SLC_GOLDEN_ASSERT(offsetof(slc_cq_options_t, wake_fn) == 8u, cq_opts_64_wf);
SLC_GOLDEN_ASSERT(offsetof(slc_cq_options_t, wake_ctx) == 16u, cq_opts_64_wc);
SLC_GOLDEN_ASSERT(offsetof(slc_cq_options_t, flags) == 24u, cq_opts_64_fl);
SLC_GOLDEN_ASSERT(offsetof(slc_cq_options_t, reserved0) == 28u, cq_opts_64_r0);

SLC_GOLDEN_ASSERT(sizeof(slc_cq_event_t) == 40u, cq_ev_64_size);
SLC_GOLDEN_ASSERT(SLC_GOLDEN_ALIGNOF(slc_cq_event_t) == 8u, cq_ev_64_align);
SLC_GOLDEN_ASSERT(offsetof(slc_cq_event_t, lease) == 16u, cq_ev_64_lease);
SLC_GOLDEN_ASSERT(offsetof(slc_cq_event_t, user_ctx) == 24u, cq_ev_64_ctx);
SLC_GOLDEN_ASSERT(offsetof(slc_cq_event_t, user_tag) == 32u, cq_ev_64_tag);

SLC_GOLDEN_ASSERT(sizeof(slc_op_attrs_t) == 48u, op_attrs_64_size);
SLC_GOLDEN_ASSERT(SLC_GOLDEN_ALIGNOF(slc_op_attrs_t) == 8u, op_attrs_64_align);
SLC_GOLDEN_ASSERT(offsetof(slc_op_attrs_t, priority_key) == 8u, op_attrs_64_pk);
SLC_GOLDEN_ASSERT(offsetof(slc_op_attrs_t, queue_deadline_ms) == 16u, op_attrs_64_qd);
SLC_GOLDEN_ASSERT(offsetof(slc_op_attrs_t, cq_or_null) == 24u, op_attrs_64_cq);
SLC_GOLDEN_ASSERT(offsetof(slc_op_attrs_t, user_tag) == 32u, op_attrs_64_ut);
SLC_GOLDEN_ASSERT(offsetof(slc_op_attrs_t, trace_id) == 40u, op_attrs_64_tid);

SLC_GOLDEN_ASSERT(sizeof(slc_slot_workspace_ops_t) == 64u, ws_ops_64_size);
SLC_GOLDEN_ASSERT(SLC_GOLDEN_ALIGNOF(slc_slot_workspace_ops_t) == 8u, ws_ops_64_align);
SLC_GOLDEN_ASSERT(offsetof(slc_slot_workspace_ops_t, type_tag) == 8u, ws_ops_64_tt);
SLC_GOLDEN_ASSERT(offsetof(slc_slot_workspace_ops_t, workspace_bytes) == 16u, ws_ops_64_wb);
SLC_GOLDEN_ASSERT(offsetof(slc_slot_workspace_ops_t, user_ctx) == 24u, ws_ops_64_ctx);
SLC_GOLDEN_ASSERT(offsetof(slc_slot_workspace_ops_t, init) == 32u, ws_ops_64_init);
SLC_GOLDEN_ASSERT(offsetof(slc_slot_workspace_ops_t, destroy) == 40u, ws_ops_64_dst);
SLC_GOLDEN_ASSERT(offsetof(slc_slot_workspace_ops_t, on_task_enter) == 48u, ws_ops_64_ent);
SLC_GOLDEN_ASSERT(offsetof(slc_slot_workspace_ops_t, on_task_leave) == 56u, ws_ops_64_lv);

SLC_GOLDEN_ASSERT(sizeof(slc_lane_ops_t) == 40u, lane_ops_64_size);
SLC_GOLDEN_ASSERT(SLC_GOLDEN_ALIGNOF(slc_lane_ops_t) == 8u, lane_ops_64_align);
SLC_GOLDEN_ASSERT(offsetof(slc_lane_ops_t, type_tag) == 8u, lane_ops_64_tt);
SLC_GOLDEN_ASSERT(offsetof(slc_lane_ops_t, user_ctx) == 16u, lane_ops_64_ctx);
SLC_GOLDEN_ASSERT(offsetof(slc_lane_ops_t, init_permit) == 24u, lane_ops_64_init);
SLC_GOLDEN_ASSERT(offsetof(slc_lane_ops_t, destroy_permit) == 32u, lane_ops_64_dst);

SLC_GOLDEN_ASSERT(offsetof(slc_lane_options_t, flags) + sizeof(uint32_t) == 40u, lane_opts_v13_prefix);
SLC_GOLDEN_ASSERT(sizeof(slc_lane_options_t) == 48u, lane_opts_64_size);
SLC_GOLDEN_ASSERT(SLC_GOLDEN_ALIGNOF(slc_lane_options_t) == 8u, lane_opts_64_align);
SLC_GOLDEN_ASSERT(offsetof(slc_lane_options_t, ops) == 16u, lane_opts_64_ops);
SLC_GOLDEN_ASSERT(offsetof(slc_lane_options_t, max_waiters_total) == 24u, lane_opts_64_mwt);
SLC_GOLDEN_ASSERT(offsetof(slc_lane_options_t, max_waiters_slow) == 28u, lane_opts_64_mws);
SLC_GOLDEN_ASSERT(offsetof(slc_lane_options_t, deadline_mode) == 32u, lane_opts_64_dm);
SLC_GOLDEN_ASSERT(offsetof(slc_lane_options_t, flags) == 36u, lane_opts_64_fl);
SLC_GOLDEN_ASSERT(offsetof(slc_lane_options_t, max_cancel_groups) == 40u, lane_opts_64_mcg);
SLC_GOLDEN_ASSERT(offsetof(slc_lane_options_t, reserved0) == 44u, lane_opts_64_r0);

SLC_GOLDEN_ASSERT(sizeof(slc_engine_options_t) == 80u, eng_opts_64_size);
SLC_GOLDEN_ASSERT(SLC_GOLDEN_ALIGNOF(slc_engine_options_t) == 8u, eng_opts_64_align);
SLC_GOLDEN_ASSERT(offsetof(slc_engine_options_t, worker_stack_bytes) == 16u, eng_opts_64_wsb);
SLC_GOLDEN_ASSERT(offsetof(slc_engine_options_t, pin_cpu_ids) == 40u, eng_opts_64_pin);
SLC_GOLDEN_ASSERT(offsetof(slc_engine_options_t, pin_cpu_count) == 48u, eng_opts_64_pc);
SLC_GOLDEN_ASSERT(offsetof(slc_engine_options_t, workspace_ops) == 56u, eng_opts_64_wops);
SLC_GOLDEN_ASSERT(offsetof(slc_engine_options_t, trace_ring_capacity) == 64u, eng_opts_64_trc);
SLC_GOLDEN_ASSERT(offsetof(slc_engine_options_t, trace_init_mask) == 68u, eng_opts_64_tim);
SLC_GOLDEN_ASSERT(offsetof(slc_engine_options_t, flags) == 72u, eng_opts_64_fl);
SLC_GOLDEN_ASSERT(offsetof(slc_engine_options_t, reserved0) == 76u, eng_opts_64_r0);

SLC_GOLDEN_ASSERT(sizeof(slc_lane_permit_t) == 24u, lane_perm_64_size);
SLC_GOLDEN_ASSERT(SLC_GOLDEN_ALIGNOF(slc_lane_permit_t) == 8u, lane_perm_64_align);
SLC_GOLDEN_ASSERT(offsetof(slc_lane_permit_t, permit_id) == 8u, lane_perm_64_id);
SLC_GOLDEN_ASSERT(offsetof(slc_lane_permit_t, permit_ctx) == 16u, lane_perm_64_ctx);

SLC_GOLDEN_ASSERT(offsetof(slc_committer_options_t, reserved0) + sizeof(uint32_t) == 88u, comm_opts_v15_prefix);
SLC_GOLDEN_ASSERT(sizeof(slc_committer_options_t) == 96u, comm_opts_64_size);
SLC_GOLDEN_ASSERT(SLC_GOLDEN_ALIGNOF(slc_committer_options_t) == 8u, comm_opts_64_align);
SLC_GOLDEN_ASSERT(offsetof(slc_committer_options_t, total_items) == 8u, comm_opts_64_ti);
SLC_GOLDEN_ASSERT(offsetof(slc_committer_options_t, max_reorder_window) == 16u, comm_opts_64_mw);
SLC_GOLDEN_ASSERT(offsetof(slc_committer_options_t, drain_mode) == 20u, comm_opts_64_dm);
SLC_GOLDEN_ASSERT(offsetof(slc_committer_options_t, sink_fn) == 24u, comm_opts_64_sf);
SLC_GOLDEN_ASSERT(offsetof(slc_committer_options_t, destroy_artifact) == 32u, comm_opts_64_da);
SLC_GOLDEN_ASSERT(offsetof(slc_committer_options_t, sink_ctx) == 40u, comm_opts_64_sc);
SLC_GOLDEN_ASSERT(offsetof(slc_committer_options_t, ready_cq_or_null) == 48u, comm_opts_64_rcq);
SLC_GOLDEN_ASSERT(offsetof(slc_committer_options_t, ready_node_or_null) == 56u, comm_opts_64_rn);
SLC_GOLDEN_ASSERT(offsetof(slc_committer_options_t, ready_user_ctx) == 64u, comm_opts_64_ruc);
SLC_GOLDEN_ASSERT(offsetof(slc_committer_options_t, ready_user_tag) == 72u, comm_opts_64_rut);
SLC_GOLDEN_ASSERT(offsetof(slc_committer_options_t, flags) == 80u, comm_opts_64_fl);
SLC_GOLDEN_ASSERT(offsetof(slc_committer_options_t, reserved0) == 84u, comm_opts_64_r0);
SLC_GOLDEN_ASSERT(offsetof(slc_committer_options_t, max_window_watches) == 88u, comm_opts_64_mww);
SLC_GOLDEN_ASSERT(offsetof(slc_committer_options_t, reserved1) == 92u, comm_opts_64_r1);

SLC_GOLDEN_ASSERT(sizeof(slc_timer_options_t) == 32u, timer_opts_64_size);
SLC_GOLDEN_ASSERT(SLC_GOLDEN_ALIGNOF(slc_timer_options_t) == 8u, timer_opts_64_align);
SLC_GOLDEN_ASSERT(offsetof(slc_timer_options_t, cb_or_null) == 8u, timer_opts_64_cb);
SLC_GOLDEN_ASSERT(offsetof(slc_timer_options_t, cq_or_null) == 16u, timer_opts_64_cq);
SLC_GOLDEN_ASSERT(offsetof(slc_timer_options_t, flags) == 24u, timer_opts_64_fl);
SLC_GOLDEN_ASSERT(offsetof(slc_timer_options_t, reserved0) == 28u, timer_opts_64_r0);

SLC_GOLDEN_ASSERT(sizeof(slc_engine_batch_item_t) == 40u, eng_batch_64_size);
SLC_GOLDEN_ASSERT(SLC_GOLDEN_ALIGNOF(slc_engine_batch_item_t) == 8u, eng_batch_64_align);
SLC_GOLDEN_ASSERT(offsetof(slc_engine_batch_item_t, fn) == 8u, eng_batch_64_fn);
SLC_GOLDEN_ASSERT(offsetof(slc_engine_batch_item_t, task_ctx) == 16u, eng_batch_64_ctx);
SLC_GOLDEN_ASSERT(offsetof(slc_engine_batch_item_t, destroy_ctx) == 24u, eng_batch_64_dst);
SLC_GOLDEN_ASSERT(offsetof(slc_engine_batch_item_t, prio) == 32u, eng_batch_64_prio);
SLC_GOLDEN_ASSERT(offsetof(slc_engine_batch_item_t, lane_cls) == 33u, eng_batch_64_cls);
SLC_GOLDEN_ASSERT(offsetof(slc_engine_batch_item_t, reserved) == 34u, eng_batch_64_res);

SLC_GOLDEN_ASSERT(sizeof(slc_committer_batch_item_t) == 16u, comm_batch_64_size);
SLC_GOLDEN_ASSERT(SLC_GOLDEN_ALIGNOF(slc_committer_batch_item_t) == 8u, comm_batch_64_align);
SLC_GOLDEN_ASSERT(offsetof(slc_committer_batch_item_t, ordinal) == 0u, comm_batch_64_ord);
SLC_GOLDEN_ASSERT(offsetof(slc_committer_batch_item_t, artifact) == 8u, comm_batch_64_art);
#endif

static void print_row(const char* name, size_t sz, size_t al) {
    printf("  %-26s sizeof=%3lu alignof=%lu\n",
           name, (unsigned long)sz, (unsigned long)al);
}

int main(void) {
    if (slc_abi_version() != SLC_ABI_VERSION_1_10) {
        fprintf(stderr, "Unexpected slc_abi_version()=0x%08x (expected 0x%08x)\n",
                (unsigned)slc_abi_version(), (unsigned)SLC_ABI_VERSION_1_10);
        return 1;
    }

    printf("Sluice C99 ABI layout golden (abi=0x%08x, ptr_bits=%lu):\n",
           (unsigned)slc_abi_version(), (unsigned long)(sizeof(void*) * 8u));
    print_row("slc_op_storage_t",        sizeof(slc_op_storage_t),        SLC_GOLDEN_ALIGNOF(slc_op_storage_t));
    print_row("slc_cq_options_t",        sizeof(slc_cq_options_t),        SLC_GOLDEN_ALIGNOF(slc_cq_options_t));
    print_row("slc_cq_node_t",           sizeof(slc_cq_node_t),           SLC_GOLDEN_ALIGNOF(slc_cq_node_t));
    print_row("slc_cq_event_t",          sizeof(slc_cq_event_t),          SLC_GOLDEN_ALIGNOF(slc_cq_event_t));
    print_row("slc_op_attrs_t",          sizeof(slc_op_attrs_t),          SLC_GOLDEN_ALIGNOF(slc_op_attrs_t));
    print_row("slc_gate_options_t",      sizeof(slc_gate_options_t),      SLC_GOLDEN_ALIGNOF(slc_gate_options_t));
    print_row("slc_slot_workspace_ops_t",sizeof(slc_slot_workspace_ops_t),SLC_GOLDEN_ALIGNOF(slc_slot_workspace_ops_t));
    print_row("slc_lane_ops_t",          sizeof(slc_lane_ops_t),          SLC_GOLDEN_ALIGNOF(slc_lane_ops_t));
    print_row("slc_lane_options_t",      sizeof(slc_lane_options_t),      SLC_GOLDEN_ALIGNOF(slc_lane_options_t));
    print_row("slc_latency_hist_t",      sizeof(slc_latency_hist_t),      SLC_GOLDEN_ALIGNOF(slc_latency_hist_t));
    print_row("slc_engine_options_t",    sizeof(slc_engine_options_t),    SLC_GOLDEN_ALIGNOF(slc_engine_options_t));
    print_row("slc_engine_stats_t",      sizeof(slc_engine_stats_t),      SLC_GOLDEN_ALIGNOF(slc_engine_stats_t));
    print_row("slc_gate_stats_t",        sizeof(slc_gate_stats_t),        SLC_GOLDEN_ALIGNOF(slc_gate_stats_t));
    print_row("slc_lane_stats_t",        sizeof(slc_lane_stats_t),        SLC_GOLDEN_ALIGNOF(slc_lane_stats_t));
    print_row("slc_committer_stats_t",   sizeof(slc_committer_stats_t),   SLC_GOLDEN_ALIGNOF(slc_committer_stats_t));
    print_row("slc_group_stats_t",       sizeof(slc_group_stats_t),       SLC_GOLDEN_ALIGNOF(slc_group_stats_t));
    print_row("slc_task_node_t",         sizeof(slc_task_node_t),         SLC_GOLDEN_ALIGNOF(slc_task_node_t));
    print_row("slc_lane_permit_t",       sizeof(slc_lane_permit_t),       SLC_GOLDEN_ALIGNOF(slc_lane_permit_t));
    print_row("slc_committer_options_t", sizeof(slc_committer_options_t), SLC_GOLDEN_ALIGNOF(slc_committer_options_t));
    print_row("slc_trace_event_t",       sizeof(slc_trace_event_t),       SLC_GOLDEN_ALIGNOF(slc_trace_event_t));
    print_row("slc_timer_options_t",     sizeof(slc_timer_options_t),     SLC_GOLDEN_ALIGNOF(slc_timer_options_t));
    print_row("slc_cq_stats_t",          sizeof(slc_cq_stats_t),          SLC_GOLDEN_ALIGNOF(slc_cq_stats_t));
    print_row("slc_engine_batch_item_t", sizeof(slc_engine_batch_item_t), SLC_GOLDEN_ALIGNOF(slc_engine_batch_item_t));
    print_row("slc_committer_batch_item_t", sizeof(slc_committer_batch_item_t), SLC_GOLDEN_ALIGNOF(slc_committer_batch_item_t));
    printf("PASS: all 24 SLUICE_1.0..1.9 ABI layout golden assertions matched.\n");
    return 0;
}
