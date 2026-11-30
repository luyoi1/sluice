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

int main(void) {
    SLC_CHECK(sizeof(slc_op_storage_t) == 256);
    SLC_CHECK(offsetof(slc_op_align_probe_t, s) >= 8);
    SLC_CHECK(slc_abi_version() == SLC_ABI_VERSION_1);
    SLC_CHECK(strcmp(slc_err_str(SLC_OK), "SLC_OK") == 0);
    SLC_CHECK(strcmp(slc_err_str(SLC_ERR_SELF_DESTROY), "SLC_ERR_SELF_DESTROY") == 0);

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
    SLC_CHECK(slc_gate_release(gate, lease_if_ok) == SLC_OK);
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

    printf("test_c_abi_compat passed\n");
    return 0;
}
