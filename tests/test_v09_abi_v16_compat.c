/*
 * Frozen SLUICE_1.6 (v0.8.2) header -> SLUICE_1.7 DSO compatibility test.
 * Compiled strictly with -I tests/abi/v1_6 under -std=c99 -Wall -Wextra -Wpedantic -Werror.
 */

#include <sluice/sluice_c.h>

#include <stdint.h>
#include <stdio.h>
#include <stdlib.h>
#include <string.h>

#define V16_CHECK(cond)                                                         \
    do {                                                                        \
        if (!(cond)) {                                                          \
            fprintf(stderr, "test_v09_abi_v16_compat FAILED %s:%d: %s\n",       \
                    __FILE__, __LINE__, #cond);                                 \
            abort();                                                            \
        }                                                                       \
    } while (0)

static void noop_work(uint32_t slot_id, void* ws, void* ctx) {
    (void)slot_id;
    (void)ws;
    (void)ctx;
}

int main(void) {
    slc_engine_options_t eopts;
    slc_engine_t eng = NULL;
    slc_op_attrs_t attrs;
    slc_trace_event_t evs[16];
    size_t cnt = 0u;
    uint64_t dropped = 0u;
    uint32_t flags = 0u;
    uint32_t mask = 0u;

    /* Frozen v1.6 header defines SLC_ABI_VERSION_1_6 (0x00010600u); runtime is >= 1.6 (1.7). */
    V16_CHECK(slc_abi_version() >= SLC_ABI_VERSION_1_6);
    V16_CHECK(SLC_ABI_MAJOR(slc_abi_version()) == 1u);

    /* Frozen 72B v1.6 slc_engine_options_t MUST initialize to SLC_ABI_VERSION_1_6 */
    V16_CHECK(slc_engine_options_init(&eopts, sizeof(eopts)) == SLC_OK);
    V16_CHECK(eopts.struct_size == sizeof(eopts));
    V16_CHECK(eopts.abi_version == SLC_ABI_VERSION_1_6);
    eopts.compute_threads = 2u;
    eopts.trace_ring_capacity = 64u;
    eopts.trace_init_mask = SLC_TRACE_MASK_ENGINE;
    V16_CHECK(slc_engine_create(&eopts, &eng) == SLC_OK);

    V16_CHECK(slc_op_attrs_init(&attrs, sizeof(attrs)) == SLC_OK);
    V16_CHECK(attrs.abi_version == SLC_ABI_VERSION_1_6);

    V16_CHECK(slc_engine_get_trace_mask(eng, &mask) == SLC_OK);
    V16_CHECK(mask == SLC_TRACE_MASK_ENGINE);
    V16_CHECK(slc_engine_post(eng, SLC_PRIO_P1_COMPUTE, SLC_LANE_FAST,
                              noop_work, NULL, NULL) == SLC_OK);
    V16_CHECK(slc_engine_drain_trace(eng, evs, 16u, &cnt, &dropped, &flags) == SLC_OK);
    V16_CHECK(slc_engine_destroy(eng, 2000u) == SLC_OK);

    printf("[PASS] test_v09_abi_v16_compat (ver=0x%08x)\n", (unsigned)slc_abi_version());
    return 0;
}
