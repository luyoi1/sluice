#include <sluice/sluice_c.h>

#include <stdio.h>
#include <stdlib.h>
#include <string.h>

#define SLC_CHECK(cond)                                                          \
    do {                                                                         \
        if (!(cond)) {                                                           \
            fprintf(stderr, "CHECK FAILED at %s:%d: %s\n", __FILE__, __LINE__,   \
                    #cond);                                                      \
            abort();                                                             \
        }                                                                        \
    } while (0)

/* Simulated older caller header with smaller struct_size (only first 4 fields) */
typedef struct old_engine_options_v0_s {
    uint32_t struct_size;
    uint32_t abi_version;
    uint32_t compute_threads;
    size_t   worker_stack_bytes;
} old_engine_options_v0_t;

typedef struct post_ctx_s {
    int executed;
    int destroyed;
} post_ctx_t;

static void work_inc(uint32_t slot_id, void* slot_ws, void* task_ctx) {
    (void)slot_id;
    (void)slot_ws;
    post_ctx_t* ctx = (post_ctx_t*)task_ctx;
    ctx->executed += 1;
}

static void destroy_inc(void* task_ctx) {
    post_ctx_t* ctx = (post_ctx_t*)task_ctx;
    ctx->destroyed += 1;
}

typedef struct raw_ws_ctx_s {
    slc_engine_t eng;
    int ok;
} raw_ws_ctx_t;

static slc_err_t c_ws_init(uint32_t slot_id, void* user_ctx, void** out_ws) {
    (void)slot_id;
    (void)user_ctx;
    uint64_t* buf = (uint64_t*)malloc(sizeof(uint64_t) * 4);
    if (!buf) return SLC_ERR_NO_MEM;
    buf[0] = 0xCAFEBABEULL;
    *out_ws = buf;
    return SLC_OK;
}

static void c_ws_destroy(uint32_t slot_id, void* user_ctx, void* ws) {
    (void)slot_id;
    (void)user_ctx;
    free(ws);
}

static void raw_ws_work(uint32_t slot_id, void* slot_ws, void* task_ctx) {
    (void)slot_id;
    raw_ws_ctx_t* rctx = (raw_ws_ctx_t*)task_ctx;
    uint64_t* buf = (uint64_t*)slot_ws;
    SLC_CHECK(buf != NULL);
    SLC_CHECK(buf[0] == 0xCAFEBABEULL);

    uint32_t bid = 0;
    void* bws = NULL;
    SLC_CHECK(slc_slot_borrow(rctx->eng, 0x1234ULL, &bid, &bws) == SLC_OK);
    SLC_CHECK(bws == slot_ws);
    SLC_CHECK(slc_slot_unborrow(rctx->eng) == SLC_OK);

    /* Outer C parameter slot_ws MUST remain usable after inner borrow/unborrow */
    buf[1] = 0x11223344ULL;
    SLC_CHECK(buf[1] == 0x11223344ULL);
    rctx->ok = 1;
}

static void dummy_gate_cb(void* ctx, slc_err_t ec, slc_lease_token_t lease) {
    (void)ctx;
    (void)ec;
    (void)lease;
}

static slc_err_t dummy_commit_sink(uint32_t ordinal, void* artifact, void* sink_ctx) {
    (void)ordinal;
    (void)artifact;
    (void)sink_ctx;
    return SLC_OK;
}

static slc_err_t fail_commit_sink(uint32_t ordinal, void* artifact, void* sink_ctx) {
    (void)ordinal;
    (void)artifact;
    (void)sink_ctx;
    return SLC_ERR_INTERNAL;
}

static slc_err_t active_lane_leaf(uint32_t permit_id, void* permit_ctx, void* leaf_ctx) {
    (void)permit_id;
    (void)permit_ctx;
    slc_lane_t lane = (slc_lane_t)leaf_ctx;
    slc_lane_stats_t ls;
    memset(&ls, 0, sizeof(ls));
    ls.struct_size = sizeof(ls);
    ls.abi_version = SLC_ABI_VERSION_1_1;
    SLC_CHECK(slc_lane_get_stats(lane, &ls) == SLC_OK);
    SLC_CHECK(ls.active_permits == 1);
    return SLC_OK;
}

static slc_err_t dummy_lane_leaf(uint32_t permit_id, void* permit_ctx, void* leaf_ctx) {
    (void)permit_id;
    (void)permit_ctx;
    (void)leaf_ctx;
    return SLC_OK;
}

static void dummy_lane_done(void* ctx, slc_err_t op_ec, slc_err_t leaf_rc) {
    (void)ctx;
    (void)op_ec;
    (void)leaf_rc;
}

typedef struct slc_op_align_probe_s {
    char c;
    slc_op_storage_t s;
} slc_op_align_probe_t;

/* Compile-time pin of public slc_op_storage_t, slc_task_node_t & slc_gate_options_t layout */
typedef char slc_pin_op_storage_size[(sizeof(slc_op_storage_t) == 256u) ? 1 : -1];
typedef char slc_pin_op_storage_align[(offsetof(slc_op_align_probe_t, s) == 8u) ? 1 : -1];
typedef struct slc_task_node_align_probe_s {
    char c;
    slc_task_node_t n;
} slc_task_node_align_probe_t;
typedef char slc_pin_task_node_size[(sizeof(slc_task_node_t) == 128u) ? 1 : -1];
typedef char slc_pin_task_node_align[(offsetof(slc_task_node_align_probe_t, n) == 8u) ? 1 : -1];
typedef char slc_pin_task_node_tag_off[(offsetof(slc_task_node_t, opaque_init_tag) == 0u) ? 1 : -1];
typedef char slc_pin_task_node_storage_off[(offsetof(slc_task_node_t, opaque_storage) == 8u) ? 1 : -1];
typedef char slc_pin_gate_opts_v14_prefix[((offsetof(slc_gate_options_t, reserved1) + sizeof(uint32_t)) == 64u) ? 1 : -1];
typedef char slc_pin_gate_opts_size[(sizeof(slc_gate_options_t) == 72u) ? 1 : -1];
typedef char slc_pin_gate_opts_prealloc_off[(offsetof(slc_gate_options_t, prealloc_lease_slots) == 56u) ? 1 : -1];
typedef char slc_pin_gate_opts_res1_off[(offsetof(slc_gate_options_t, reserved1) == 60u) ? 1 : -1];
typedef char slc_pin_gate_opts_mcg_off[(offsetof(slc_gate_options_t, max_cancel_groups) == 64u) ? 1 : -1];
typedef char slc_pin_gate_opts_res2_off[(offsetof(slc_gate_options_t, reserved2) == 68u) ? 1 : -1];

/* SLUICE_1.5 C99 compile-time layout assertions (Hunk 7) */
#define SLC_C99_STATIC_ASSERT(name, cond) typedef char slc_c99_sa_##name[(cond) ? 1 : -1]
typedef struct slc_err_align_probe_s {
    char c;
    slc_err_t x;
} slc_err_align_probe_t;
SLC_C99_STATIC_ASSERT(err_t_size, sizeof(slc_err_t) == 4u && sizeof(slc_err_t) == sizeof(int32_t));
SLC_C99_STATIC_ASSERT(err_t_align, offsetof(slc_err_align_probe_t, x) == 4u);
SLC_C99_STATIC_ASSERT(comm_opts_total_off, offsetof(slc_committer_options_t, total_items) == 8u);
SLC_C99_STATIC_ASSERT(comm_opts_win_off, offsetof(slc_committer_options_t, max_reorder_window) == 16u);
SLC_C99_STATIC_ASSERT(comm_opts_mode_off, offsetof(slc_committer_options_t, drain_mode) == 20u);
SLC_C99_STATIC_ASSERT(comm_opts_sink_off, offsetof(slc_committer_options_t, sink_fn) == 24u);
SLC_C99_STATIC_ASSERT(comm_opts_size_zero_pad,
    (sizeof(void*) == 8u &&
     (offsetof(slc_committer_options_t, reserved0) + sizeof(uint32_t)) == 88u &&
     sizeof(slc_committer_options_t) == 96u &&
     offsetof(slc_committer_options_t, ready_user_ctx) == 64u &&
     offsetof(slc_committer_options_t, ready_user_tag) == 72u &&
     offsetof(slc_committer_options_t, flags) == 80u &&
     offsetof(slc_committer_options_t, reserved0) == 84u &&
     offsetof(slc_committer_options_t, max_window_watches) == 88u &&
     offsetof(slc_committer_options_t, reserved1) == 92u) ||
    (sizeof(void*) == 4u &&
     (offsetof(slc_committer_options_t, reserved0) + sizeof(uint32_t)) == 64u &&
     sizeof(slc_committer_options_t) == 72u &&
     offsetof(slc_committer_options_t, ready_user_ctx) == 44u &&
     offsetof(slc_committer_options_t, ready_user_tag) == 48u &&
     offsetof(slc_committer_options_t, flags) == 56u &&
     offsetof(slc_committer_options_t, reserved0) == 60u &&
     offsetof(slc_committer_options_t, max_window_watches) == 64u &&
     offsetof(slc_committer_options_t, reserved1) == 68u));
SLC_C99_STATIC_ASSERT(comm_stats_v11_prefix, offsetof(slc_committer_stats_t, done) + sizeof(uint32_t) == 32u);
SLC_C99_STATIC_ASSERT(comm_stats_total64, offsetof(slc_committer_stats_t, total_items_64) == 32u);
SLC_C99_STATIC_ASSERT(comm_stats_next64, offsetof(slc_committer_stats_t, next_commit_ord_64) == 40u);
SLC_C99_STATIC_ASSERT(comm_stats_finished, offsetof(slc_committer_stats_t, finished) == 48u);
SLC_C99_STATIC_ASSERT(comm_stats_mode, offsetof(slc_committer_stats_t, drain_mode) == 52u);
SLC_C99_STATIC_ASSERT(comm_stats_size, sizeof(slc_committer_stats_t) == 56u);
SLC_C99_STATIC_ASSERT(grp_stats_v11_prefix, offsetof(slc_group_stats_t, completed_tasks) + sizeof(uint64_t) == 56u);
SLC_C99_STATIC_ASSERT(grp_stats_rep_err, offsetof(slc_group_stats_t, reported_error_count) == 56u);
SLC_C99_STATIC_ASSERT(grp_stats_skipped, offsetof(slc_group_stats_t, skipped_cancelled_tasks) == 64u);
SLC_C99_STATIC_ASSERT(grp_stats_min_err, offsetof(slc_group_stats_t, min_task_err) == 72u);
SLC_C99_STATIC_ASSERT(grp_stats_min_ord, offsetof(slc_group_stats_t, min_task_err_ord) == 76u);
SLC_C99_STATIC_ASSERT(grp_stats_first_err, offsetof(slc_group_stats_t, first_task_err) == 80u);
SLC_C99_STATIC_ASSERT(grp_stats_first_ord, offsetof(slc_group_stats_t, first_task_err_ord) == 84u);
SLC_C99_STATIC_ASSERT(grp_stats_term_reason, offsetof(slc_group_stats_t, term_reason) == 88u);
SLC_C99_STATIC_ASSERT(grp_stats_term_ord, offsetof(slc_group_stats_t, term_ord) == 92u);
SLC_C99_STATIC_ASSERT(grp_stats_size, sizeof(slc_group_stats_t) == 96u);
SLC_C99_STATIC_ASSERT(lane_stats_v13_prefix, offsetof(slc_lane_stats_t, total_deadline_expired) + sizeof(uint64_t) == 72u);
SLC_C99_STATIC_ASSERT(lane_stats_active_lim, offsetof(slc_lane_stats_t, active_limit_k) == 72u);
SLC_C99_STATIC_ASSERT(lane_stats_res1, offsetof(slc_lane_stats_t, reserved1) == 76u);
SLC_C99_STATIC_ASSERT(lane_stats_size, sizeof(slc_lane_stats_t) == 80u);

int main(void) {
    SLC_CHECK(sizeof(slc_op_storage_t) == 256);
    SLC_CHECK(offsetof(slc_op_align_probe_t, s) == 8);
    SLC_CHECK(slc_abi_version() == SLC_ABI_VERSION_1_10);
    SLC_CHECK(SLC_VERSION_MAJOR == 1u && SLC_VERSION_MINOR == 6u && SLC_VERSION_PATCH == 0u);
    SLC_CHECK(strcmp(SLC_VERSION_STRING, "1.6.0") == 0);
    SLC_CHECK(SLC_ABI_MAJOR(slc_abi_version()) == 1u);
    SLC_CHECK(SLC_STATS_ABI_VERSION == SLC_ABI_VERSION_1_1);
    SLC_CHECK(SLC_COMMITTER_STATS_ABI_VERSION == SLC_ABI_VERSION_1_5);
    SLC_CHECK(SLC_GROUP_STATS_ABI_VERSION == SLC_ABI_VERSION_1_5);
    SLC_CHECK(SLC_GATE_STATS_ABI_VERSION == SLC_ABI_VERSION_1_3);
    SLC_CHECK(SLC_LANE_STATS_ABI_VERSION == SLC_ABI_VERSION_1_5);
    SLC_CHECK(SLC_LATENCY_HIST_ABI_VERSION == SLC_ABI_VERSION_1_3);
    SLC_CHECK(SLC_COMMIT_OWNERSHIP_TAKEN == 2);
    SLC_CHECK(strcmp(slc_err_str(SLC_COMMIT_OWNERSHIP_TAKEN), "SLC_COMMIT_OWNERSHIP_TAKEN") == 0);
    SLC_CHECK(SLC_LANE_PRIO_DEFAULT == UINT64_C(0x7FFFFFFFFFFFFFFF));
    SLC_CHECK(strcmp(slc_err_str(SLC_OK), "SLC_OK") == 0);
    SLC_CHECK(strcmp(slc_err_str(SLC_ERR_SELF_DESTROY), "SLC_ERR_SELF_DESTROY") == 0);
    SLC_CHECK(SLC_ERR_OVERLOADED == -15);
    SLC_CHECK(SLC_ERR_DEADLINE_EXCEEDED == -16);
    SLC_CHECK(strcmp(slc_err_str(SLC_ERR_OVERLOADED), "SLC_ERR_OVERLOADED") == 0);
    SLC_CHECK(strcmp(slc_err_str(SLC_ERR_DEADLINE_EXCEEDED), "SLC_ERR_DEADLINE_EXCEEDED") == 0);

    /* 1. Older smaller struct_size ABI compatibility */
    old_engine_options_v0_t old_opts;
    memset(&old_opts, 0xAA, sizeof(old_opts));
    slc_err_t rc = slc_engine_options_init((slc_engine_options_t*)&old_opts, sizeof(old_opts));
    SLC_CHECK(rc == SLC_OK);
    SLC_CHECK(old_opts.struct_size == sizeof(old_opts));
    SLC_CHECK(old_opts.abi_version == SLC_ABI_VERSION_1);
    SLC_CHECK(old_opts.compute_threads == 0);
    SLC_CHECK(old_opts.worker_stack_bytes == 0);

    /* Minor ABI bump within major 1 is accepted */
    old_opts.abi_version = SLC_ABI_VERSION_1 | 0x0001u;
    old_opts.compute_threads = 2;
    slc_engine_t eng = NULL;
    rc = slc_engine_create((const slc_engine_options_t*)&old_opts, &eng);
    SLC_CHECK(rc == SLC_OK);
    SLC_CHECK(eng != NULL);
    SLC_CHECK(slc_engine_worker_count(eng) == 2);

    /* 2. Bad struct_size / abi_version / reserved_flags / size overflow */
#if SIZE_MAX > UINT32_MAX
    SLC_CHECK(slc_engine_options_init((slc_engine_options_t*)&old_opts, (size_t)UINT32_MAX + 1u) == SLC_ERR_INVALID_ARG);
#endif
    old_engine_options_v0_t bad_opts;
    bad_opts.struct_size = 4;
    bad_opts.abi_version = SLC_ABI_VERSION_1;
    slc_engine_t bad_eng = NULL;
    SLC_CHECK(slc_engine_create((const slc_engine_options_t*)&bad_opts, &bad_eng) == SLC_ERR_ABI_MISMATCH);
    SLC_CHECK(bad_eng == NULL);

    bad_opts.struct_size = sizeof(bad_opts);
    bad_opts.abi_version = 0x99990000u;
    SLC_CHECK(slc_engine_create((const slc_engine_options_t*)&bad_opts, &bad_eng) == SLC_ERR_ABI_MISMATCH);

    slc_engine_options_t full_opts;
    SLC_CHECK(slc_engine_options_init(&full_opts, sizeof(full_opts)) == SLC_OK);
    full_opts.reserved_flags = 1u;
    SLC_CHECK(slc_engine_create(&full_opts, &bad_eng) == SLC_ERR_INVALID_ARG);

    /* Misaligned struct_size (half-pointer) safely floors to prior field boundary */
    full_opts.reserved_flags = 0u;
    full_opts.compute_threads = 1u;
    full_opts.workspace_ops = (const slc_slot_workspace_ops_t*)(uintptr_t)0xDEADBEEFULL;
    if (sizeof(slc_engine_options_t) > 60) {
        full_opts.struct_size = 60;
        SLC_CHECK(slc_engine_create(&full_opts, &bad_eng) == SLC_OK);
        SLC_CHECK(slc_engine_destroy(bad_eng, 5000) == SLC_OK);
    }

    /* 3. Group + Ownership contract + report_error/request_cancel */
    slc_group_t grp = NULL;
    SLC_CHECK(slc_group_create(eng, SLC_LANE_FAST, 0, &grp) == SLC_OK);
    post_ctx_t ctx = {0, 0};
    SLC_CHECK(slc_group_submit(grp, 0, SLC_PRIO_P1_COMPUTE, NULL, 0, work_inc, &ctx, destroy_inc) == SLC_OK);
    SLC_CHECK(slc_group_report_error(grp, 0, SLC_OK) == SLC_ERR_INVALID_ARG);
    SLC_CHECK(slc_group_report_error(grp, 1, SLC_ERR_OVER_BUDGET) == SLC_OK);
    SLC_CHECK(slc_group_request_cancel(grp, 0, SLC_ERR_CANCELLED) == SLC_OK);
    SLC_CHECK(slc_group_seal(grp) == SLC_OK);
    SLC_CHECK(slc_group_wait_sync(grp, NULL, NULL) == SLC_OK);
    uint32_t err_ord = 99;
    slc_err_t err_code = SLC_OK;
    SLC_CHECK(slc_group_min_error(grp, &err_ord, &err_code) == SLC_OK);
    SLC_CHECK(err_ord == 1 && err_code == SLC_ERR_OVER_BUDGET);

    /* Submitting to sealed/drained group fails without transferring ownership */
    post_ctx_t rejected_ctx = {0, 0};
    SLC_CHECK(slc_group_submit(grp, 1, SLC_PRIO_P1_COMPUTE, NULL, 0, work_inc, &rejected_ctx, destroy_inc) == SLC_ERR_BUSY);
    SLC_CHECK(rejected_ctx.executed == 0);
    SLC_CHECK(rejected_ctx.destroyed == 0);
    SLC_CHECK(slc_group_destroy(grp) == SLC_OK);

    /* 4. Week 2 C99 ABI validation & fast-path lifecycle for ByteGate / ResourceLane / OrderedCommitter */
    slc_gate_t gate = NULL;
    SLC_CHECK(slc_gate_create(eng, 0, 0, false, &gate) == SLC_ERR_INVALID_ARG);
    SLC_CHECK(slc_gate_create(eng, 1024, 128, false, &gate) == SLC_OK);
    SLC_CHECK(gate != NULL);
    SLC_CHECK(slc_gate_destroy(NULL) == SLC_ERR_INVALID_ARG);
    SLC_CHECK(slc_op_cancel(NULL) == false);

    slc_op_storage_t op_storage;
    memset(&op_storage, 0, sizeof(op_storage));
    slc_lease_token_t lease_if_ok = 77;
    slc_op_t op_out = (slc_op_t)(uintptr_t)0x1;
    SLC_CHECK(slc_gate_acquire_async(gate, NULL, 0, SLC_LANE_FAST, 64,
                                     &op_storage, dummy_gate_cb, NULL, NULL, &op_out) == SLC_ERR_INVALID_ARG);
    SLC_CHECK(slc_gate_acquire_async(gate, NULL, 0, SLC_LANE_FAST, 64,
                                     &op_storage, dummy_gate_cb, NULL, &lease_if_ok, &op_out) == SLC_OK);
    SLC_CHECK(lease_if_ok != 0 && op_out == NULL);
    /* SLUICE_1.2 slc_gate_shrink_lease C99 ABI check */
    SLC_CHECK(slc_gate_shrink_lease(NULL, lease_if_ok, 32) == SLC_ERR_INVALID_ARG);
    SLC_CHECK(slc_gate_shrink_lease(gate, 0, 32) == SLC_ERR_INVALID_ARG);
    SLC_CHECK(slc_gate_shrink_lease(gate, lease_if_ok, -1) == SLC_ERR_INVALID_ARG);
    SLC_CHECK(slc_gate_shrink_lease(gate, lease_if_ok, 65) == SLC_ERR_INVALID_ARG);
    SLC_CHECK(slc_gate_shrink_lease(gate, lease_if_ok, 64) == SLC_OK);
    SLC_CHECK(slc_gate_shrink_lease(gate, lease_if_ok, 32) == SLC_OK);
    SLC_CHECK(slc_gate_shrink_lease(gate, lease_if_ok, 0) == SLC_OK);
    SLC_CHECK(slc_gate_shrink_lease(gate, lease_if_ok, 0) == SLC_OK);
    SLC_CHECK(slc_gate_release(gate, lease_if_ok) == SLC_OK);
    SLC_CHECK(slc_gate_shrink_lease(gate, lease_if_ok, 0) == SLC_ERR_INVALID_ARG);
    SLC_CHECK(slc_gate_release(gate, lease_if_ok) == SLC_ERR_INVALID_ARG);
    SLC_CHECK(slc_gate_destroy(gate) == SLC_OK);

    slc_lane_ops_t lane_ops;
    SLC_CHECK(slc_lane_ops_init(&lane_ops, sizeof(lane_ops)) == SLC_OK);
    slc_lane_t lane = NULL;
    SLC_CHECK(slc_lane_create(eng, 0, 0, &lane_ops, &lane) == SLC_ERR_INVALID_ARG);
    SLC_CHECK(slc_lane_create(eng, 2, 1, &lane_ops, &lane) == SLC_OK);
    SLC_CHECK(lane != NULL);

    slc_err_t sync_leaf_rc = SLC_ERR_INTERNAL;
    SLC_CHECK(slc_lane_run_sync(NULL, NULL, 0, SLC_LANE_FAST, dummy_lane_leaf, NULL, &sync_leaf_rc) == SLC_ERR_INVALID_ARG);
    SLC_CHECK(sync_leaf_rc == SLC_OK);
    SLC_CHECK(slc_lane_run_sync(lane, NULL, 0, SLC_LANE_FAST, dummy_lane_leaf, NULL, &sync_leaf_rc) == SLC_OK);
    SLC_CHECK(sync_leaf_rc == SLC_OK);

    slc_err_t leaf_rc_if_ok = SLC_ERR_INTERNAL;
    SLC_CHECK(slc_lane_run_async(lane, NULL, 0, SLC_LANE_FAST,
                                 &op_storage, dummy_lane_leaf, NULL, dummy_lane_done, NULL,
                                 NULL, &op_out) == SLC_ERR_INVALID_ARG);
    SLC_CHECK(slc_lane_run_async(lane, NULL, 0, SLC_LANE_FAST,
                                 &op_storage, dummy_lane_leaf, NULL, dummy_lane_done, NULL,
                                 &leaf_rc_if_ok, &op_out) == SLC_OK);
    SLC_CHECK(leaf_rc_if_ok == SLC_OK && op_out == NULL);
    /* SLUICE_1.2 slc_lane_run_sync_prio / slc_lane_run_async_prio C99 ABI check */
    sync_leaf_rc = SLC_ERR_INTERNAL;
    SLC_CHECK(slc_lane_run_sync_prio(lane, NULL, 0, SLC_LANE_FAST, 0u, dummy_lane_leaf, NULL, &sync_leaf_rc) == SLC_OK);
    SLC_CHECK(sync_leaf_rc == SLC_OK);
    sync_leaf_rc = SLC_ERR_INTERNAL;
    SLC_CHECK(slc_lane_run_sync_prio(lane, NULL, 0, SLC_LANE_FAST, UINT64_MAX, dummy_lane_leaf, NULL, &sync_leaf_rc) == SLC_OK);
    SLC_CHECK(sync_leaf_rc == SLC_OK);
    leaf_rc_if_ok = SLC_ERR_INTERNAL;
    SLC_CHECK(slc_lane_run_async_prio(lane, NULL, 0, SLC_LANE_FAST, SLC_LANE_PRIO_DEFAULT,
                                      &op_storage, dummy_lane_leaf, NULL, dummy_lane_done, NULL,
                                      &leaf_rc_if_ok, &op_out) == SLC_OK);
    SLC_CHECK(leaf_rc_if_ok == SLC_OK && op_out == NULL);
    SLC_CHECK(slc_lane_destroy(lane) == SLC_OK);

    slc_committer_t comm = NULL;
    SLC_CHECK(slc_committer_create(eng, 0, 4, NULL, NULL, NULL, &comm) == SLC_ERR_INVALID_ARG);
    SLC_CHECK(slc_committer_create(eng, 1, 1, dummy_commit_sink, NULL, NULL, &comm) == SLC_OK);
    SLC_CHECK(slc_committer_submit(comm, 0, NULL) == SLC_OK);
    SLC_CHECK(slc_committer_wait_all(comm, NULL, NULL) == SLC_OK);
    SLC_CHECK(slc_committer_destroy(comm) == SLC_OK);

    /* 5. Tracked op drain + clean engine close */
    SLC_CHECK(slc_engine_track_op_begin(NULL) == SLC_ERR_INVALID_ARG);
    SLC_CHECK(slc_engine_track_op_clone(NULL) == SLC_ERR_INVALID_ARG);
    SLC_CHECK(slc_engine_track_op_end(NULL) == SLC_ERR_INVALID_ARG);
    SLC_CHECK(slc_engine_track_op_clone(eng) == SLC_ERR_INVALID_ARG);
    SLC_CHECK(slc_engine_track_op_begin(eng) == SLC_OK);
    SLC_CHECK(slc_engine_request_close(eng) == SLC_OK);
    SLC_CHECK(slc_engine_track_op_begin(eng) == SLC_ERR_ENGINE_CLOSING);
    SLC_CHECK(slc_engine_track_op_clone(eng) == SLC_OK);
    SLC_CHECK(slc_engine_post(eng, SLC_PRIO_P1_COMPUTE, SLC_LANE_FAST, work_inc, &rejected_ctx, destroy_inc) == SLC_ERR_ENGINE_CLOSING);
    SLC_CHECK(rejected_ctx.destroyed == 0);
    SLC_CHECK(slc_engine_destroy(eng, 0) == SLC_ERR_BUSY);

    /* Completion drain flag is accepted while tracked op keeps Phase 1 Quiesce open */
    post_ctx_t drain_ctx = {0, 0};
    SLC_CHECK(slc_engine_post(eng, (slc_priority_t)(SLC_PRIO_P0_EGRESS | SLC_PRIO_FLAG_COMPLETION_DRAIN),
                              SLC_LANE_FAST, work_inc, &drain_ctx, destroy_inc) == SLC_OK);
    SLC_CHECK(slc_engine_track_op_end(eng) == SLC_OK);
    SLC_CHECK(slc_engine_track_op_end(eng) == SLC_OK);
    SLC_CHECK(slc_engine_track_op_clone(eng) == SLC_ERR_ENGINE_CLOSING);
    SLC_CHECK(slc_engine_post(eng, (slc_priority_t)(SLC_PRIO_P0_EGRESS | SLC_PRIO_FLAG_COMPLETION_DRAIN),
                              SLC_LANE_FAST, work_inc, &rejected_ctx, destroy_inc) == SLC_ERR_ENGINE_CLOSING);
    SLC_CHECK(slc_engine_destroy(eng, 5000) == SLC_OK);
    SLC_CHECK(drain_ctx.executed == 1 && drain_ctx.destroyed == 1);

    /* 6. Native C slot_ws parameter stays unpoisoned across inner borrow/unborrow */
    {
        slc_slot_workspace_ops_t ws_ops;
        SLC_CHECK(slc_slot_workspace_ops_init(&ws_ops, sizeof(ws_ops)) == SLC_OK);
        ws_ops.type_tag = 0x1234ULL;
        ws_ops.workspace_bytes = sizeof(uint64_t) * 4;
        ws_ops.init = c_ws_init;
        ws_ops.destroy = c_ws_destroy;

        slc_engine_options_t ws_eng_opts;
        SLC_CHECK(slc_engine_options_init(&ws_eng_opts, sizeof(ws_eng_opts)) == SLC_OK);
        ws_eng_opts.compute_threads = 1;
        ws_eng_opts.workspace_ops = &ws_ops;

        slc_engine_t ws_eng = NULL;
        SLC_CHECK(slc_engine_create(&ws_eng_opts, &ws_eng) == SLC_OK);
        slc_group_t ws_grp = NULL;
        SLC_CHECK(slc_group_create(ws_eng, SLC_LANE_FAST, 0, &ws_grp) == SLC_OK);
        raw_ws_ctx_t rctx = {ws_eng, 0};
        SLC_CHECK(slc_group_submit(ws_grp, 0, SLC_PRIO_P1_COMPUTE, NULL, 0, raw_ws_work, &rctx, NULL) == SLC_OK);
        SLC_CHECK(slc_group_seal(ws_grp) == SLC_OK);
        SLC_CHECK(slc_group_wait_sync(ws_grp, NULL, NULL) == SLC_OK);
        SLC_CHECK(rctx.ok == 1);
        SLC_CHECK(slc_group_destroy(ws_grp) == SLC_OK);
        SLC_CHECK(slc_engine_destroy(ws_eng, 5000) == SLC_OK);
    }

    /* 7. SLUICE_1.1 lock-free read-only stats snapshots + forward/backward ABI checks */
    {
        slc_engine_stats_t es;
        slc_gate_stats_t gs;
        slc_lane_stats_t ls;
        slc_committer_stats_t cs;
        slc_group_stats_t grs;

        SLC_CHECK(SLC_ABI_MAJOR(slc_abi_version()) == 1u);

        memset(&es, 0, sizeof(es));
        es.struct_size = sizeof(es);
        es.abi_version = SLC_ABI_VERSION_1_1;
        SLC_CHECK(slc_engine_get_stats(NULL, &es) == SLC_ERR_INVALID_ARG);
        SLC_CHECK(slc_gate_get_stats(NULL, &gs) == SLC_ERR_INVALID_ARG);
        SLC_CHECK(slc_lane_get_stats(NULL, &ls) == SLC_ERR_INVALID_ARG);
        SLC_CHECK(slc_committer_get_stats(NULL, &cs) == SLC_ERR_INVALID_ARG);
        SLC_CHECK(slc_group_get_stats(NULL, &grs) == SLC_ERR_INVALID_ARG);

        slc_engine_options_t s_opts;
        SLC_CHECK(slc_engine_options_init(&s_opts, sizeof(s_opts)) == SLC_OK);
        s_opts.compute_threads = 2;
        slc_engine_t s_eng = NULL;
        SLC_CHECK(slc_engine_create(&s_opts, &s_eng) == SLC_OK);

        slc_gate_t s_gate = NULL;
        SLC_CHECK(slc_gate_create(s_eng, 1024, 256, true, &s_gate) == SLC_OK);
        slc_lane_ops_t s_lops;
        SLC_CHECK(slc_lane_ops_init(&s_lops, sizeof(s_lops)) == SLC_OK);
        slc_lane_t s_lane = NULL;
        SLC_CHECK(slc_lane_create(s_eng, 3, 1, &s_lops, &s_lane) == SLC_OK);
        slc_committer_t s_comm = NULL;
        SLC_CHECK(slc_committer_create(s_eng, 2, 2, dummy_commit_sink, NULL, NULL, &s_comm) == SLC_OK);
        slc_group_t s_grp = NULL;
        SLC_CHECK(slc_group_create(s_eng, SLC_LANE_FAST, 0, &s_grp) == SLC_OK);

        SLC_CHECK(slc_engine_get_stats(s_eng, NULL) == SLC_ERR_INVALID_ARG);
        SLC_CHECK(slc_gate_get_stats(s_gate, NULL) == SLC_ERR_INVALID_ARG);
        SLC_CHECK(slc_lane_get_stats(s_lane, NULL) == SLC_ERR_INVALID_ARG);
        SLC_CHECK(slc_committer_get_stats(s_comm, NULL) == SLC_ERR_INVALID_ARG);
        SLC_CHECK(slc_group_get_stats(s_grp, NULL) == SLC_ERR_INVALID_ARG);

        /* Exact 4-byte-only heap buffer (bytes [4, 8) poisoned under ASan): MUST NOT read abi_version */
        {
            uint32_t* exact_4b = (uint32_t*)malloc(sizeof(uint32_t));
            SLC_CHECK(exact_4b != NULL);
            *exact_4b = 4u;
            SLC_CHECK(slc_engine_get_stats(s_eng, (slc_engine_stats_t*)exact_4b) == SLC_ERR_ABI_MISMATCH);
            SLC_CHECK(*exact_4b == 4u);
            SLC_CHECK(slc_gate_get_stats(s_gate, (slc_gate_stats_t*)exact_4b) == SLC_ERR_ABI_MISMATCH);
            SLC_CHECK(*exact_4b == 4u);
            SLC_CHECK(slc_lane_get_stats(s_lane, (slc_lane_stats_t*)exact_4b) == SLC_ERR_ABI_MISMATCH);
            SLC_CHECK(*exact_4b == 4u);
            SLC_CHECK(slc_committer_get_stats(s_comm, (slc_committer_stats_t*)exact_4b) == SLC_ERR_ABI_MISMATCH);
            SLC_CHECK(*exact_4b == 4u);
            SLC_CHECK(slc_group_get_stats(s_grp, (slc_group_stats_t*)exact_4b) == SLC_ERR_ABI_MISMATCH);
            SLC_CHECK(*exact_4b == 4u);
            free(exact_4b);
        }

        /* Major mismatch -> SLC_ERR_ABI_MISMATCH */
        es.struct_size = sizeof(es);
        es.abi_version = 0x00020000u;
        SLC_CHECK(slc_engine_get_stats(s_eng, &es) == SLC_ERR_ABI_MISMATCH);

        /* Minor 0 (SLC_ABI_VERSION_1) and Minor 2 (SLC_ABI_VERSION_1_2) within major 1 are accepted;
         * library writes back SLC_STATS_ABI_VERSION (1.1) because stats layouts are unchanged in 1.2. */
        es.struct_size = sizeof(es);
        es.abi_version = SLC_ABI_VERSION_1;
        SLC_CHECK(slc_engine_get_stats(s_eng, &es) == SLC_OK);
        SLC_CHECK(es.worker_count == 2);
        SLC_CHECK(es.abi_version == SLC_STATS_ABI_VERSION);

        es.struct_size = sizeof(es);
        es.abi_version = SLC_ABI_VERSION_1_2;
        SLC_CHECK(slc_engine_get_stats(s_eng, &es) == SLC_OK);
        SLC_CHECK(es.worker_count == 2);
        SLC_CHECK(es.abi_version == SLC_STATS_ABI_VERSION);

        /* Mid-field truncation (+1 byte) & oversized (+8 bytes) 0x55 sentinel scan across all 5 structs */
        {
            union {
                slc_engine_stats_t hdr;
                uint8_t raw[sizeof(slc_engine_stats_t) + 8];
            } u_eng;
            size_t cut = offsetof(slc_engine_stats_t, active_tasks) + 1u;
            size_t i = 0;
            memset(u_eng.raw, 0x55, sizeof(u_eng.raw));
            u_eng.hdr.struct_size = (uint32_t)cut;
            u_eng.hdr.abi_version = SLC_ABI_VERSION_1_1;
            SLC_CHECK(slc_engine_get_stats(s_eng, &u_eng.hdr) == SLC_OK);
            SLC_CHECK(u_eng.hdr.struct_size == (uint32_t)cut);
            SLC_CHECK(u_eng.hdr.abi_version == SLC_ABI_VERSION_1_1);
            SLC_CHECK(u_eng.hdr.worker_count == 2);
            SLC_CHECK(u_eng.hdr.closing == 0);
            for (i = offsetof(slc_engine_stats_t, active_tasks); i < sizeof(u_eng.raw); ++i) {
                SLC_CHECK(u_eng.raw[i] == 0x55u);
            }

            /* Oversized buffer (sizeof + 8): tail 8 bytes stay 0x55 */
            memset(u_eng.raw, 0x55, sizeof(u_eng.raw));
            u_eng.hdr.struct_size = (uint32_t)sizeof(u_eng.raw);
            u_eng.hdr.abi_version = SLC_ABI_VERSION_1;
            SLC_CHECK(slc_engine_get_stats(s_eng, &u_eng.hdr) == SLC_OK);
            SLC_CHECK(u_eng.hdr.struct_size == (uint32_t)sizeof(u_eng.raw));
            SLC_CHECK(u_eng.hdr.abi_version == SLC_ABI_VERSION_1_1);
            for (i = sizeof(slc_engine_stats_t); i < sizeof(u_eng.raw); ++i) {
                SLC_CHECK(u_eng.raw[i] == 0x55u);
            }
        }
        {
            union {
                slc_gate_stats_t hdr;
                uint8_t raw[sizeof(slc_gate_stats_t) + 8];
            } u_gate;
            size_t cut = offsetof(slc_gate_stats_t, used_bytes) + 1u;
            size_t i = 0;
            memset(u_gate.raw, 0x55, sizeof(u_gate.raw));
            u_gate.hdr.struct_size = (uint32_t)cut;
            u_gate.hdr.abi_version = SLC_ABI_VERSION_1_1;
            SLC_CHECK(slc_gate_get_stats(s_gate, &u_gate.hdr) == SLC_OK);
            SLC_CHECK(u_gate.hdr.total_bytes == 1024);
            SLC_CHECK(u_gate.hdr.fast_reserve_bytes == 256);
            for (i = offsetof(slc_gate_stats_t, used_bytes); i < sizeof(u_gate.raw); ++i) {
                SLC_CHECK(u_gate.raw[i] == 0x55u);
            }
        }
        {
            union {
                slc_lane_stats_t hdr;
                uint8_t raw[sizeof(slc_lane_stats_t) + 8];
            } u_lane;
            size_t cut = offsetof(slc_lane_stats_t, active_permits) + 1u;
            size_t i = 0;
            memset(u_lane.raw, 0x55, sizeof(u_lane.raw));
            u_lane.hdr.struct_size = (uint32_t)cut;
            u_lane.hdr.abi_version = SLC_ABI_VERSION_1_1;
            SLC_CHECK(slc_lane_get_stats(s_lane, &u_lane.hdr) == SLC_OK);
            SLC_CHECK(u_lane.hdr.capacity_k == 3);
            SLC_CHECK(u_lane.hdr.fast_reserve_k == 1);
            for (i = offsetof(slc_lane_stats_t, active_permits); i < sizeof(u_lane.raw); ++i) {
                SLC_CHECK(u_lane.raw[i] == 0x55u);
            }
        }
        {
            union {
                slc_committer_stats_t hdr;
                uint8_t raw[sizeof(slc_committer_stats_t) + 8];
            } u_comm;
            size_t cut = offsetof(slc_committer_stats_t, buffered_items) + 1u;
            size_t i = 0;
            memset(u_comm.raw, 0x55, sizeof(u_comm.raw));
            u_comm.hdr.struct_size = (uint32_t)cut;
            u_comm.hdr.abi_version = SLC_ABI_VERSION_1_1;
            SLC_CHECK(slc_committer_get_stats(s_comm, &u_comm.hdr) == SLC_OK);
            SLC_CHECK(u_comm.hdr.total_items == 2);
            SLC_CHECK(u_comm.hdr.window_size == 2);
            for (i = offsetof(slc_committer_stats_t, buffered_items); i < sizeof(u_comm.raw); ++i) {
                SLC_CHECK(u_comm.raw[i] == 0x55u);
            }
        }
        {
            union {
                slc_group_stats_t hdr;
                uint8_t raw[sizeof(slc_group_stats_t) + 8];
            } u_grp;
            size_t cut = offsetof(slc_group_stats_t, active_tickets) + 1u;
            size_t i = 0;
            memset(u_grp.raw, 0x55, sizeof(u_grp.raw));
            u_grp.hdr.struct_size = (uint32_t)cut;
            u_grp.hdr.abi_version = SLC_ABI_VERSION_1_1;
            SLC_CHECK(slc_group_get_stats(s_grp, &u_grp.hdr) == SLC_OK);
            SLC_CHECK(u_grp.hdr.state == SLC_GROUP_STATE_OPEN);
            for (i = offsetof(slc_group_stats_t, active_tickets); i < sizeof(u_grp.raw); ++i) {
                SLC_CHECK(u_grp.raw[i] == 0x55u);
            }
        }

        /* Live non-zero gauges/counters across Gate (incl. queued_fast/queued_slow), Lane, Committer, Group, Engine */
        {
            slc_lease_token_t s_lease = 0;
            slc_op_storage_t qf_store;
            slc_op_storage_t qs_store;
            slc_lease_token_t dummy_tok = 0;
            slc_op_t qf_op = NULL;
            slc_op_t qs_op = NULL;
            SLC_CHECK(slc_gate_acquire_sync(s_gate, NULL, 0, SLC_LANE_FAST, 1024, &s_lease) == SLC_OK);
            SLC_CHECK(slc_gate_acquire_async(s_gate, NULL, 1, SLC_LANE_FAST, 128, &qf_store, dummy_gate_cb, NULL, &dummy_tok, &qf_op) == SLC_PENDING);
            SLC_CHECK(slc_gate_acquire_async(s_gate, NULL, 2, SLC_LANE_SLOW, 128, &qs_store, dummy_gate_cb, NULL, &dummy_tok, &qs_op) == SLC_PENDING);

            memset(&gs, 0, sizeof(gs));
            gs.struct_size = sizeof(gs);
            gs.abi_version = SLC_ABI_VERSION_1_1;
            SLC_CHECK(slc_gate_get_stats(s_gate, &gs) == SLC_OK);
            SLC_CHECK(gs.total_bytes == 1024);
            SLC_CHECK(gs.fast_reserve_bytes == 256);
            SLC_CHECK(gs.used_bytes == 1024);
            SLC_CHECK(gs.active_leases == 1);
            SLC_CHECK(gs.queued_fast == 1);
            SLC_CHECK(gs.queued_slow == 1);
            SLC_CHECK(gs.total_grants == 1);

            SLC_CHECK(slc_op_cancel(qf_op));
            SLC_CHECK(slc_op_cancel(qs_op));
            SLC_CHECK(slc_gate_release(s_gate, s_lease) == SLC_OK);

            memset(&gs, 0, sizeof(gs));
            gs.struct_size = sizeof(gs);
            gs.abi_version = SLC_ABI_VERSION_1_1;
            SLC_CHECK(slc_gate_get_stats(s_gate, &gs) == SLC_OK);
            SLC_CHECK(gs.total_cancellations == 2);
            SLC_CHECK(gs.used_bytes == 0);
            SLC_CHECK(gs.active_leases == 0);
        }

        {
            slc_err_t leaf_rc = SLC_ERR_INTERNAL;
            SLC_CHECK(slc_lane_run_sync(s_lane, NULL, 0, SLC_LANE_SLOW, active_lane_leaf, s_lane, &leaf_rc) == SLC_OK);
            SLC_CHECK(leaf_rc == SLC_OK);
            memset(&ls, 0, sizeof(ls));
            ls.struct_size = sizeof(ls);
            ls.abi_version = SLC_ABI_VERSION_1_1;
            SLC_CHECK(slc_lane_get_stats(s_lane, &ls) == SLC_OK);
            SLC_CHECK(ls.capacity_k == 3);
            SLC_CHECK(ls.fast_reserve_k == 1);
            SLC_CHECK(ls.active_permits == 0);
            SLC_CHECK(ls.total_runs == 1);
        }

        /* Committer live buffered_items == 1 before ordinal 0, then done == 1 */
        SLC_CHECK(slc_committer_submit(s_comm, 1, NULL) == SLC_OK);
        memset(&cs, 0, sizeof(cs));
        cs.struct_size = sizeof(cs);
        cs.abi_version = SLC_ABI_VERSION_1_1;
        SLC_CHECK(slc_committer_get_stats(s_comm, &cs) == SLC_OK);
        SLC_CHECK(cs.buffered_items == 1);
        SLC_CHECK(cs.done == 0);

        SLC_CHECK(slc_committer_submit(s_comm, 0, NULL) == SLC_OK);
        SLC_CHECK(slc_committer_wait_all(s_comm, NULL, NULL) == SLC_OK);
        memset(&cs, 0, sizeof(cs));
        cs.struct_size = sizeof(cs);
        cs.abi_version = SLC_ABI_VERSION_1_1;
        SLC_CHECK(slc_committer_get_stats(s_comm, &cs) == SLC_OK);
        SLC_CHECK(cs.total_items == 2);
        SLC_CHECK(cs.window_size == 2);
        SLC_CHECK(cs.next_commit_ord == 2);
        SLC_CHECK(cs.buffered_items == 0);
        SLC_CHECK(cs.failed == 0);
        SLC_CHECK(cs.done == 1);

        {
            slc_committer_t fail_comm = NULL;
            uint32_t ferr_ord = 99u;
            slc_err_t ferr = SLC_OK;
            SLC_CHECK(slc_committer_create(s_eng, 1, 1, fail_commit_sink, NULL, NULL, &fail_comm) == SLC_OK);
            SLC_CHECK(slc_committer_submit(fail_comm, 0, NULL) == SLC_OK);
            SLC_CHECK(slc_committer_wait_all(fail_comm, &ferr_ord, &ferr) == SLC_ERR_INTERNAL);
            memset(&cs, 0, sizeof(cs));
            cs.struct_size = sizeof(cs);
            cs.abi_version = SLC_ABI_VERSION_1_1;
            SLC_CHECK(slc_committer_get_stats(fail_comm, &cs) == SLC_OK);
            SLC_CHECK(cs.failed == 1);
            SLC_CHECK(cs.done == 1);
            SLC_CHECK(slc_committer_destroy(fail_comm) == SLC_OK);
        }

        /* Group live state/submitted/completed + cancel_active/cancel_from_ordinal */
        post_ctx_t grp_task_ctx = {0, 0};
        SLC_CHECK(slc_group_submit(s_grp, 0, SLC_PRIO_P1_COMPUTE, NULL, 0, work_inc, &grp_task_ctx, destroy_inc) == SLC_OK);
        SLC_CHECK(slc_group_request_cancel(s_grp, 1u, SLC_ERR_CANCELLED) == SLC_OK);
        SLC_CHECK(slc_group_submit(s_grp, 1u, SLC_PRIO_P1_COMPUTE, NULL, 0, work_inc, &grp_task_ctx, NULL) == SLC_ERR_CANCELLED);
        SLC_CHECK(slc_group_seal(s_grp) == SLC_OK);
        SLC_CHECK(slc_group_wait_sync(s_grp, NULL, NULL) == SLC_OK);
        memset(&grs, 0, sizeof(grs));
        grs.struct_size = sizeof(grs);
        grs.abi_version = SLC_ABI_VERSION_1_1;
        SLC_CHECK(slc_group_get_stats(s_grp, &grs) == SLC_OK);
        SLC_CHECK(grs.state == SLC_GROUP_STATE_DRAINED);
        SLC_CHECK(grs.cancel_active == 1);
        SLC_CHECK(grs.cancel_from_ordinal == 1u);
        SLC_CHECK(grs.submitted_tasks == 1);
        SLC_CHECK(grs.completed_tasks == 1);
        SLC_CHECK(grs.pending_ops == 0);

        memset(&es, 0, sizeof(es));
        es.struct_size = sizeof(es);
        es.abi_version = SLC_ABI_VERSION_1_1;
        SLC_CHECK(slc_engine_get_stats(s_eng, &es) == SLC_OK);
        SLC_CHECK(es.completed_tasks >= 1);

        SLC_CHECK(slc_group_destroy(s_grp) == SLC_OK);
        SLC_CHECK(slc_committer_destroy(s_comm) == SLC_OK);
        SLC_CHECK(slc_lane_destroy(s_lane) == SLC_OK);
        SLC_CHECK(slc_gate_destroy(s_gate) == SLC_OK);
        SLC_CHECK(slc_engine_destroy(s_eng, 5000) == SLC_OK);
    }

    printf("test_c_abi_compat passed\n");
    return 0;
}
