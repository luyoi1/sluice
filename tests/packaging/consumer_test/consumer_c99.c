#include <sluice/sluice_c.h>

#include <stdio.h>
#include <stdlib.h>
#include <string.h>

#define CONS_CHECK(cond)                                                         \
    do {                                                                         \
        if (!(cond)) {                                                           \
            fprintf(stderr, "CHECK FAILED at %s:%d: %s\n", __FILE__, __LINE__,   \
                    #cond);                                                      \
            abort();                                                             \
        }                                                                        \
    } while (0)

typedef struct c99_task_ctx_s {
    int ran;
} c99_task_ctx_t;

static void c99_work(uint32_t slot_id, void* slot_ws, void* task_ctx) {
    (void)slot_id;
    (void)slot_ws;
    ((c99_task_ctx_t*)task_ctx)->ran += 1;
}

int main(void) {
    uint32_t abi_ver = slc_abi_version();
    CONS_CHECK(SLC_ABI_MAJOR(abi_ver) == 1u && abi_ver >= SLC_ABI_VERSION_1_2);

    slc_engine_options_t opts;
    CONS_CHECK(slc_engine_options_init(&opts, sizeof(opts)) == SLC_OK);
    opts.compute_threads = 2;

    slc_engine_t eng = NULL;
    CONS_CHECK(slc_engine_create(&opts, &eng) == SLC_OK);

    slc_gate_t gate = NULL;
    CONS_CHECK(slc_gate_create(eng, 1024, 256, true, &gate) == SLC_OK);

    slc_lease_token_t lease = 0;
    CONS_CHECK(slc_gate_acquire_sync(gate, NULL, 0, SLC_LANE_FAST, 128, &lease) == SLC_OK);
    CONS_CHECK(slc_gate_release(gate, lease) == SLC_OK);

    slc_group_t grp = NULL;
    CONS_CHECK(slc_group_create(eng, SLC_LANE_FAST, 0, &grp) == SLC_OK);

    c99_task_ctx_t ctx = {0};
    CONS_CHECK(slc_group_submit(grp, 0, SLC_PRIO_P1_COMPUTE, NULL, 0, c99_work, &ctx, NULL) == SLC_OK);
    CONS_CHECK(slc_group_seal(grp) == SLC_OK);
    CONS_CHECK(slc_group_wait_sync(grp, NULL, NULL) == SLC_OK);
    CONS_CHECK(ctx.ran == 1);

    slc_engine_stats_t es;
    memset(&es, 0, sizeof(es));
    es.struct_size = sizeof(es);
    es.abi_version = SLC_STATS_ABI_VERSION;
    CONS_CHECK(slc_engine_get_stats(eng, &es) == SLC_OK);
    CONS_CHECK(es.abi_version == SLC_STATS_ABI_VERSION);
    CONS_CHECK(es.worker_count == 2);
    CONS_CHECK(es.completed_tasks >= 1);

    slc_group_stats_t grs;
    memset(&grs, 0, sizeof(grs));
    grs.struct_size = sizeof(grs);
    grs.abi_version = SLC_GROUP_STATS_ABI_VERSION;
    CONS_CHECK(slc_group_get_stats(grp, &grs) == SLC_OK);
    CONS_CHECK(grs.abi_version == SLC_GROUP_STATS_ABI_VERSION);
    CONS_CHECK(grs.state == 2);
    CONS_CHECK(grs.completed_tasks == 1);

    CONS_CHECK(slc_group_destroy(grp) == SLC_OK);
    CONS_CHECK(slc_gate_destroy(gate) == SLC_OK);
    CONS_CHECK(slc_engine_destroy(eng, 5000) == SLC_OK);

    printf("consumer_c99 passed\n");
    return 0;
}
