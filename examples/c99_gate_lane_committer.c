#include <sluice/sluice_c.h>

#include <stdio.h>
#include <stdlib.h>
#include <string.h>

#define EX_CHECK(cond)                                                           \
    do {                                                                         \
        if (!(cond)) {                                                           \
            fprintf(stderr, "Example check failed at %s:%d: %s\n",               \
                    __FILE__, __LINE__, #cond);                                  \
            return 1;                                                            \
        }                                                                        \
    } while (0)

typedef struct ex_item_s {
    uint32_t ordinal;
    uint32_t value;
} ex_item_t;

typedef struct ex_shared_s {
    slc_gate_t gate;
    slc_lane_t lane;
    slc_committer_t committer;
    uint32_t item_ord;
} ex_shared_t;

typedef struct ex_sink_state_s {
    uint32_t expected_next;
    uint32_t committed;
} ex_sink_state_t;

static slc_err_t ex_leaf_compute(uint32_t permit_id, void* permit_ctx, void* leaf_ctx) {
    (void)permit_id;
    (void)permit_ctx;
    ex_item_t* item = (ex_item_t*)leaf_ctx;
    item->value = (item->ordinal + 1u) * 100u;
    return SLC_OK;
}

static void ex_stage_task(uint32_t slot_id, void* slot_ws, void* task_ctx) {
    (void)slot_id;
    (void)slot_ws;
    ex_shared_t* ctx = (ex_shared_t*)task_ctx;

    slc_lease_token_t lease = 0;
    if (slc_gate_acquire_sync(ctx->gate, NULL, ctx->item_ord, SLC_LANE_FAST, 128, &lease) != SLC_OK) {
        return;
    }

    ex_item_t* item = (ex_item_t*)malloc(sizeof(ex_item_t));
    if (item == NULL) {
        (void)slc_gate_release(ctx->gate, lease);
        return;
    }
    item->ordinal = ctx->item_ord;
    item->value = 0u;

    slc_err_t leaf_rc = SLC_OK;
    slc_err_t lane_rc = slc_lane_run_sync(
        ctx->lane, NULL, ctx->item_ord, SLC_LANE_FAST,
        ex_leaf_compute, item, &leaf_rc);

    (void)slc_gate_release(ctx->gate, lease);

    if (lane_rc != SLC_OK || leaf_rc != SLC_OK ||
        slc_committer_submit(ctx->committer, ctx->item_ord, item) != SLC_OK) {
        free(item);
    }
}

static void ex_destroy_task_ctx(void* task_ctx) {
    free(task_ctx);
}

static slc_err_t ex_commit_sink(uint32_t ordinal, void* artifact, void* sink_ctx) {
    ex_sink_state_t* st = (ex_sink_state_t*)sink_ctx;
    ex_item_t* item = (ex_item_t*)artifact;
    if (item == NULL || item->ordinal != ordinal || ordinal != st->expected_next) {
        return SLC_ERR_INTERNAL;
    }
    st->expected_next += 1u;
    st->committed += 1u;
    return SLC_OK;
}

static void ex_destroy_artifact(void* artifact) {
    free(artifact);
}

int main(void) {
    enum { K_ITEMS = 8 };

    slc_engine_options_t opts;
    EX_CHECK(slc_engine_options_init(&opts, sizeof(opts)) == SLC_OK);
    opts.compute_threads = 2;

    slc_engine_t eng = NULL;
    EX_CHECK(slc_engine_create(&opts, &eng) == SLC_OK);

    slc_gate_t gate = NULL;
    EX_CHECK(slc_gate_create(eng, 1024, 256, true, &gate) == SLC_OK);

    slc_lane_t lane = NULL;
    EX_CHECK(slc_lane_create(eng, 2, 1, NULL, &lane) == SLC_OK);

    ex_sink_state_t sink_state = {0u, 0u};
    slc_committer_t committer = NULL;
    EX_CHECK(slc_committer_create(
                 eng, K_ITEMS, 4, ex_commit_sink, ex_destroy_artifact,
                 &sink_state, &committer) == SLC_OK);

    slc_group_t grp = NULL;
    EX_CHECK(slc_group_create(eng, SLC_LANE_FAST, 0, &grp) == SLC_OK);

    for (uint32_t ord = 0; ord < K_ITEMS; ++ord) {
        ex_shared_t* ctx = (ex_shared_t*)malloc(sizeof(ex_shared_t));
        EX_CHECK(ctx != NULL);
        ctx->gate = gate;
        ctx->lane = lane;
        ctx->committer = committer;
        ctx->item_ord = ord;
        EX_CHECK(slc_group_submit(
                     grp, ord, SLC_PRIO_P1_COMPUTE, NULL, 0,
                     ex_stage_task, ctx, ex_destroy_task_ctx) == SLC_OK);
    }

    EX_CHECK(slc_group_seal(grp) == SLC_OK);
    EX_CHECK(slc_group_wait_sync(grp, NULL, NULL) == SLC_OK);
    EX_CHECK(slc_committer_wait_all(committer, NULL, NULL) == SLC_OK);
    EX_CHECK(sink_state.committed == K_ITEMS);

    slc_engine_stats_t es;
    memset(&es, 0, sizeof(es));
    es.struct_size = sizeof(es);
    es.abi_version = SLC_ABI_VERSION_1_1;
    EX_CHECK(slc_engine_get_stats(eng, &es) == SLC_OK);

    slc_gate_stats_t gs;
    memset(&gs, 0, sizeof(gs));
    gs.struct_size = sizeof(gs);
    gs.abi_version = SLC_ABI_VERSION_1_1;
    EX_CHECK(slc_gate_get_stats(gate, &gs) == SLC_OK);
    EX_CHECK(gs.used_bytes == 0);
    EX_CHECK(gs.total_grants == K_ITEMS);

    printf("c99_gate_lane_committer: committed=%u completed_tasks=%llu\n",
           sink_state.committed, (unsigned long long)es.completed_tasks);

    EX_CHECK(slc_group_destroy(grp) == SLC_OK);
    EX_CHECK(slc_committer_destroy(committer) == SLC_OK);
    EX_CHECK(slc_lane_destroy(lane) == SLC_OK);
    EX_CHECK(slc_gate_destroy(gate) == SLC_OK);
    EX_CHECK(slc_engine_destroy(eng, 5000) == SLC_OK);
    return 0;
}
