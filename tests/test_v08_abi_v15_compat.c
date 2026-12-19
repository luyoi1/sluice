/*
 * Frozen SLUICE_1.5 (v0.7.0) header -> SLUICE_1.6 DSO compatibility test.
 * Compiled in strict C99 against tests/abi/v1_5/sluice/sluice_c.h (80 symbols).
 */

#include <sluice/sluice_c.h>

#include <stddef.h>
#include <stdint.h>
#include <stdio.h>
#include <stdlib.h>
#include <string.h>

#define TEST_ABI_VERSION_1_5 UINT32_C(0x00010500)
#define TEST_ABI_VERSION_1_6 UINT32_C(0x00010600)

typedef char pin_v15_eng_opts_sz[
    ((sizeof(void*) == 8u && sizeof(slc_engine_options_t) == 64u) ||
     (sizeof(void*) == 4u && sizeof(slc_engine_options_t) == 40u)) ? 1 : -1];
typedef char pin_v15_op_attrs_sz[(sizeof(slc_op_attrs_t) == 40u) ? 1 : -1];

#define V15_CHECK(cond)                                                     \
    do {                                                                    \
        if (!(cond)) {                                                      \
            fprintf(stderr, "test_v08_abi_v15_compat FAILED at %s:%d: %s\n",\
                    __FILE__, __LINE__, #cond);                             \
            exit(1);                                                        \
        }                                                                   \
    } while (0)

static slc_err_t dummy_sink(uint64_t ord, void* art, void* ctx) {
    uint64_t* sum = (uint64_t*)ctx;
    (void)art;
    *sum += ord;
    return SLC_OK;
}

static void dummy_work(uint32_t slot_id, void* ws, void* ctx) {
    int* ran = (int*)ctx;
    (void)slot_id;
    (void)ws;
    *ran = 1;
}

int main(void) {
    slc_engine_options_t eopts;
    slc_op_attrs_t attrs;
    slc_engine_t eng = NULL;
    slc_gate_t gate = NULL;
    slc_lane_t lane = NULL;
    slc_group_t grp = NULL;
    slc_committer_options_t copts;
    slc_committer_t comm = NULL;
    slc_lease_token_t lease = 0u;
    slc_lane_options_t lopts;
    slc_lane_permit_t permit;
    uint64_t sum = 0u;
    int ran = 0;

    V15_CHECK(slc_abi_version() >= TEST_ABI_VERSION_1_5);
    V15_CHECK(slc_abi_version() == TEST_ABI_VERSION_1_6);
    V15_CHECK(SLC_ABI_MAJOR(slc_abi_version()) == 1u);

    /* Frozen v1.5 struct sizes MUST initialize to their respective legacy abi_version */
    V15_CHECK(slc_engine_options_init(&eopts, sizeof(eopts)) == SLC_OK);
    V15_CHECK(eopts.struct_size == sizeof(eopts));
    V15_CHECK(eopts.abi_version == SLC_ABI_VERSION_1);
    eopts.compute_threads = 2u;

    V15_CHECK(slc_op_attrs_init(&attrs, sizeof(attrs)) == SLC_OK);
    V15_CHECK(attrs.struct_size == sizeof(attrs));
    V15_CHECK(attrs.abi_version == SLC_ABI_VERSION_1_3);
    V15_CHECK(attrs.priority_key == SLC_LANE_PRIO_DEFAULT);

    V15_CHECK(slc_engine_create(&eopts, &eng) == SLC_OK);

    /* Gate fast-path + resize */
    V15_CHECK(slc_gate_create(eng, 1024, 256, 0, &gate) == SLC_OK);
    V15_CHECK(slc_gate_try_acquire(gate, NULL, 0u, SLC_LANE_FAST, 128, &lease) == SLC_OK);
    V15_CHECK(slc_gate_try_resize_lease(gate, lease, SLC_LANE_FAST, 256) == SLC_OK);
    V15_CHECK(slc_gate_release(gate, lease) == SLC_OK);
    V15_CHECK(slc_gate_destroy(gate) == SLC_OK);

    /* Token-mode Lane */
    V15_CHECK(slc_lane_options_init(&lopts, sizeof(lopts)) == SLC_OK);
    lopts.capacity_k = 2u;
    lopts.fast_reserve_k = 1u;
    lopts.flags = SLC_LANE_FLAG_PERMIT_TOKEN;
    V15_CHECK(slc_lane_create_ex(eng, &lopts, &lane) == SLC_OK);
    V15_CHECK(slc_lane_try_acquire_permit(lane, NULL, 0u, SLC_LANE_FAST, &permit) == SLC_OK);
    V15_CHECK(slc_lane_release_permit(lane, permit.token) == SLC_OK);
    V15_CHECK(slc_lane_destroy(lane) == SLC_OK);

    /* Group */
    V15_CHECK(slc_group_create(eng, SLC_LANE_FAST, 0u, &grp) == SLC_OK);
    V15_CHECK(slc_group_submit(grp, 0u, SLC_PRIO_P1_COMPUTE, NULL, 0u,
                               dummy_work, &ran, NULL) == SLC_OK);
    V15_CHECK(slc_group_seal(grp) == SLC_OK);
    V15_CHECK(slc_group_wait_sync(grp, NULL, NULL) == SLC_OK);
    V15_CHECK(ran == 1);
    V15_CHECK(slc_group_destroy(grp) == SLC_OK);

    /* Committer (ENGINE_P0, 64-bit) */
    V15_CHECK(slc_committer_options_init(&copts, sizeof(copts)) == SLC_OK);
    copts.total_items = 2u;
    copts.max_reorder_window = 2u;
    copts.drain_mode = SLC_COMMITTER_DRAIN_ENGINE_P0;
    copts.sink_fn = dummy_sink;
    copts.sink_ctx = &sum;
    V15_CHECK(slc_committer_create_ex(eng, &copts, &comm) == SLC_OK);
    V15_CHECK(slc_committer_try_submit(comm, 1u, NULL) == SLC_OK);
    V15_CHECK(slc_committer_try_submit(comm, 0u, NULL) == SLC_OK);
    V15_CHECK(slc_committer_wait_all(comm, NULL, NULL) == SLC_OK);
    V15_CHECK(sum == 1u);
    V15_CHECK(slc_committer_destroy(comm) == SLC_OK);

    V15_CHECK(slc_engine_destroy(eng, 5000u) == SLC_OK);
    printf("test_v08_abi_v15_compat passed\n");
    return 0;
}
