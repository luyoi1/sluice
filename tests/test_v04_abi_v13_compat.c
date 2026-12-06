/*
 * SLUICE_1.3 56-byte slc_gate_options_t Binary Compatibility Test.
 * Compiled strictly against frozen tests/abi/v1_3/sluice/sluice_c.h (-I tests/abi/v1_3)
 * and linked against the SLUICE_1.4 shared library with ZERO SLUICE_1.4 symbol imports.
 */
#include <sluice/sluice_c.h>

#include <stdint.h>
#include <stdio.h>
#include <stdlib.h>
#include <string.h>

extern uint64_t sluice_test_malloc_calls(void);
extern uint64_t sluice_test_free_calls(void);
extern int sluice_test_alloc_interpose_active(void);

#define V13_CHECK(cond)                                                         \
    do {                                                                        \
        if (!(cond)) {                                                          \
            fprintf(stderr, "V13 CHECK FAILED at %s:%d: %s\n",                  \
                    __FILE__, __LINE__, #cond);                                 \
            abort();                                                            \
        }                                                                       \
    } while (0)

typedef char pin_v13_gate_opts_size[(sizeof(slc_gate_options_t) == 56u) ? 1 : -1];

static void v13_warmup_noop(uint32_t slot_id, void* slot_ws, void* ctx) {
    (void)slot_id;
    (void)slot_ws;
    (void)ctx;
}

int main(void) {
    slc_engine_options_t eopts;
    slc_engine_t eng = NULL;
    slc_gate_options_t gopts;
    slc_gate_t gate = NULL;
    slc_lease_token_t leases[65];
    slc_engine_stats_t estats;
    size_t i = 0u;

    V13_CHECK(sizeof(slc_gate_options_t) == 56u);
    V13_CHECK(slc_abi_version() >= SLC_ABI_VERSION_1_3);

    V13_CHECK(slc_engine_options_init(&eopts, sizeof(eopts)) == SLC_OK);
    eopts.compute_threads = 1u;
    V13_CHECK(slc_engine_create(&eopts, &eng) == SLC_OK);

    /* Ensure worker thread startup TLS allocations finish before sampling malloc counter */
    V13_CHECK(slc_engine_post(eng, SLC_PRIO_P1_COMPUTE, SLC_LANE_FAST, v13_warmup_noop, NULL, NULL) == SLC_OK);
    for (;;) {
        memset(&estats, 0, sizeof(estats));
        estats.struct_size = (uint32_t)sizeof(estats);
        estats.abi_version = SLC_ENGINE_STATS_ABI_VERSION;
        V13_CHECK(slc_engine_get_stats(eng, &estats) == SLC_OK);
        if (estats.completed_tasks >= 1u && estats.active_tasks == 0u) {
            break;
        }
    }

    /* Guard sentinel beyond 56B to ensure slc_gate_options_init never writes [56, 64) */
    {
        struct {
            slc_gate_options_t opts;
            uint64_t sentinel;
        } guarded;
        memset(&guarded, 0xCC, sizeof(guarded));
        guarded.sentinel = UINT64_C(0xA5A5A5A55A5A5A5A);
        V13_CHECK(slc_gate_options_init(&guarded.opts, sizeof(guarded.opts)) == SLC_OK);
        V13_CHECK(guarded.opts.struct_size == 56u);
        V13_CHECK(guarded.opts.abi_version == SLC_ABI_VERSION_1_3);
        V13_CHECK(guarded.sentinel == UINT64_C(0xA5A5A5A55A5A5A5A));
        gopts = guarded.opts;
    }

    gopts.total_bytes = 65000;
    gopts.fast_reserve_bytes = 0;
    V13_CHECK(slc_gate_create_ex(eng, &gopts, &gate) == SLC_OK);

    /* Warm up main-thread TLV (dyld lazy thread-local allocation on macOS) before sampling m0 */
    {
        slc_lease_token_t warm_tok = 0u;
        V13_CHECK(slc_gate_acquire_sync(gate, NULL, 0u, SLC_LANE_FAST, 100, &warm_tok) == SLC_OK);
        V13_CHECK(slc_gate_release(gate, warm_tok) == SLC_OK);
    }

    /* Verify default 64 preallocated lease slots via legacy 1.0 slc_gate_acquire_sync (0 1.4 imports) */
    memset(leases, 0, sizeof(leases));
    {
        const int interpose_on = sluice_test_alloc_interpose_active();
        const uint64_t m0 = sluice_test_malloc_calls();
        for (i = 0u; i < 64u; ++i) {
            V13_CHECK(slc_gate_acquire_sync(gate, NULL, (uint32_t)i, SLC_LANE_FAST, 100, &leases[i]) == SLC_OK);
            V13_CHECK(leases[i] != 0u);
        }
        const uint64_t m1 = sluice_test_malloc_calls();
        V13_CHECK(slc_gate_acquire_sync(gate, NULL, 64u, SLC_LANE_FAST, 100, &leases[64]) == SLC_OK);
        const uint64_t m2 = sluice_test_malloc_calls();

        if (interpose_on) {
            V13_CHECK((m1 - m0) == 0u);
            V13_CHECK((m2 - m1) > 0u);
        }
    }

    for (i = 0u; i < 65u; ++i) {
        V13_CHECK(slc_gate_release(gate, leases[i]) == SLC_OK);
    }

    V13_CHECK(slc_gate_destroy(gate) == SLC_OK);
    V13_CHECK(slc_engine_destroy(eng, 5000u) == SLC_OK);

    printf("test_v04_abi_v13_compat passed (sizeof(slc_gate_options_t)=%zu)\n",
           sizeof(slc_gate_options_t));
    return 0;
}
