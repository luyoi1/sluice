/*
 * Frozen SLUICE_1.7 (v0.12.0) header -> SLUICE_1.8 DSO compatibility test.
 * Compiled strictly with -I tests/abi/v1_7 under -std=c99 -Wall -Wextra -Wpedantic -Werror.
 */

#include <sluice/sluice_c.h>

#include <stdint.h>
#include <stdio.h>
#include <stdlib.h>
#include <string.h>

#define V17_CHECK(cond)                                                         \
    do {                                                                        \
        if (!(cond)) {                                                          \
            fprintf(stderr, "test_v013_abi_v17_compat FAILED %s:%d: %s\n",      \
                    __FILE__, __LINE__, #cond);                                 \
            abort();                                                            \
        }                                                                       \
    } while (0)

int main(void) {
    slc_engine_options_t eopts;
    slc_engine_t eng = NULL;
    slc_cq_options_t cq_opts;
    slc_cq_t cq = NULL;
    slc_cq_stats_t cq_stats;
    slc_timer_options_t topts;
    slc_timer_t timer = NULL;
    slc_latency_hist_t qhist;
    slc_latency_hist_t ehist;
    bool was_armed = false;

    /* Frozen v1.7 header defines SLC_ABI_VERSION_1_7 (0x00010700u); runtime is >= 1.7 (1.8). */
    V17_CHECK(slc_abi_version() >= SLC_ABI_VERSION_1_7);
    V17_CHECK(SLC_ABI_MAJOR(slc_abi_version()) == 1u);
    V17_CHECK(slc_monotonic_now_ns() > 0u);

    V17_CHECK(slc_engine_options_init(&eopts, sizeof(eopts)) == SLC_OK);
    V17_CHECK(eopts.abi_version == SLC_ABI_VERSION_1_7);
    eopts.compute_threads = 1u;
    eopts.flags = SLC_FLAG_LATENCY_HIST;
    V17_CHECK(slc_engine_create(&eopts, &eng) == SLC_OK);

    V17_CHECK(slc_cq_options_init(&cq_opts, sizeof(cq_opts)) == SLC_OK);
    V17_CHECK(slc_cq_create(&cq_opts, &cq) == SLC_OK);

    memset(&cq_stats, 0, sizeof(cq_stats));
    cq_stats.struct_size = (uint32_t)sizeof(cq_stats);
    cq_stats.abi_version = SLC_CQ_STATS_ABI_VERSION;
    V17_CHECK(slc_cq_get_stats(cq, &cq_stats) == SLC_OK);
    V17_CHECK(cq_stats.abi_version == SLC_ABI_VERSION_1_7);

    V17_CHECK(slc_timer_options_init(&topts, sizeof(topts)) == SLC_OK);
    topts.cq_or_null = cq;
    V17_CHECK(slc_timer_create(eng, &topts, &timer) == SLC_OK);
    V17_CHECK(slc_timer_arm_after_ms(timer, 5000u, NULL, 77u) == SLC_OK);
    V17_CHECK(slc_timer_cancel(timer, &was_armed) == SLC_OK);
    V17_CHECK(was_armed);
    V17_CHECK(slc_timer_destroy(timer) == SLC_OK);

    memset(&qhist, 0, sizeof(qhist));
    memset(&ehist, 0, sizeof(ehist));
    qhist.struct_size = (uint32_t)sizeof(qhist);
    qhist.abi_version = SLC_LATENCY_HIST_ABI_VERSION;
    ehist.struct_size = (uint32_t)sizeof(ehist);
    ehist.abi_version = SLC_LATENCY_HIST_ABI_VERSION;
    V17_CHECK(slc_engine_get_latency(eng, &qhist, &ehist) == SLC_OK);

    V17_CHECK(slc_cq_close(cq) == SLC_OK);
    V17_CHECK(slc_cq_destroy(cq) == SLC_OK);
    V17_CHECK(slc_engine_destroy(eng, 2000u) == SLC_OK);

    printf("test_v013_abi_v17_compat PASSED (runtime abi=0x%08x)\n",
           (unsigned)slc_abi_version());
    return 0;
}
