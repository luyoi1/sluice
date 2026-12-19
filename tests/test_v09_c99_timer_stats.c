/*
 * Strict C99 (-std=c99 -Werror) smoke & contract test for SLUICE_1.7 APIs:
 * - slc_monotonic_now_ns
 * - slc_timer_* handle API (callback & CQ modes) & slc_timer_arm_op
 * - slc_cq_get_stats
 * - slc_engine_options_t::flags (SLC_FLAG_LATENCY_HIST) & slc_engine_get_latency
 */

#include <sluice/sluice_c.h>

#include <stddef.h>
#include <stdint.h>
#include <stdio.h>
#include <stdlib.h>
#include <string.h>

#define C99_T17_CHECK(cond)                                                     \
    do {                                                                        \
        if (!(cond)) {                                                          \
            fprintf(stderr, "test_v09_c99_timer_stats FAILED %s:%d: %s\n",      \
                    __FILE__, __LINE__, #cond);                                 \
            abort();                                                            \
        }                                                                       \
    } while (0)

static void noop_work(uint32_t slot_id, void* ws, void* ctx) {
    int* p = (int*)ctx;
    (void)slot_id;
    (void)ws;
    if (p != NULL) {
        *p = 1;
    }
}

static void noop_timer(void* ctx, slc_err_t ec, uint64_t tag) {
    (void)ctx;
    (void)ec;
    (void)tag;
}

int main(void) {
    slc_engine_options_t eopts;
    slc_engine_t eng = NULL;
    slc_cq_options_t cq_opts;
    slc_cq_t cq = NULL;
    slc_cq_node_t node;
    slc_cq_event_t ev;
    slc_cq_stats_t cqs;
    slc_timer_options_t topts;
    slc_timer_t timer = NULL;
    slc_op_storage_t st;
    slc_op_t op = NULL;
    slc_latency_hist_t qw;
    slc_latency_hist_t ex;
    bool was_armed = false;
    uint64_t t0;
    uint64_t t1;
    int flag = 0;

    C99_T17_CHECK(slc_abi_version() == SLC_ABI_VERSION_1_7);
    t0 = slc_monotonic_now_ns();
    t1 = slc_monotonic_now_ns();
    C99_T17_CHECK(t1 >= t0);

    C99_T17_CHECK(slc_engine_options_init(&eopts, sizeof(eopts)) == SLC_OK);
    C99_T17_CHECK(eopts.abi_version == SLC_ABI_VERSION_1_7);
    C99_T17_CHECK(eopts.flags == 0u && eopts.reserved0 == 0u);
    eopts.compute_threads = 1u;
    eopts.flags = SLC_FLAG_LATENCY_HIST;
    C99_T17_CHECK(slc_engine_create(&eopts, &eng) == SLC_OK);

    C99_T17_CHECK(slc_cq_options_init(&cq_opts, sizeof(cq_opts)) == SLC_OK);
    C99_T17_CHECK(slc_cq_create(&cq_opts, &cq) == SLC_OK);
    C99_T17_CHECK(slc_cq_node_init(&node, sizeof(node)) == SLC_OK);
    C99_T17_CHECK(slc_cq_post(cq, &node, NULL, 123u, SLC_OK) == SLC_OK);

    memset(&cqs, 0, sizeof(cqs));
    cqs.struct_size = (uint32_t)sizeof(cqs);
    cqs.abi_version = SLC_CQ_STATS_ABI_VERSION;
    C99_T17_CHECK(slc_cq_get_stats(cq, &cqs) == SLC_OK);
    C99_T17_CHECK(cqs.posted_events == 1u && cqs.popped_events == 0u && cqs.pending_events == 1u);
    C99_T17_CHECK(slc_cq_drain(cq, &ev, 1u, NULL) == 1u);
    C99_T17_CHECK(ev.user_tag == 123u);
    C99_T17_CHECK(slc_cq_get_stats(cq, &cqs) == SLC_OK);
    C99_T17_CHECK(cqs.posted_events == 1u && cqs.popped_events == 1u && cqs.pending_events == 0u);

    C99_T17_CHECK(slc_timer_options_init(&topts, sizeof(topts)) == SLC_OK);
    topts.cb_or_null = noop_timer;
    C99_T17_CHECK(slc_timer_create(eng, &topts, &timer) == SLC_OK);
    C99_T17_CHECK(slc_timer_arm_after_ms(timer, 60000u, NULL, 1u) == SLC_OK);
    C99_T17_CHECK(slc_timer_cancel(timer, &was_armed) == SLC_OK);
    C99_T17_CHECK(was_armed);
    C99_T17_CHECK(slc_timer_destroy(timer) == SLC_OK);

    memset(&st, 0, sizeof(st));
    C99_T17_CHECK(slc_timer_arm_op(eng, 60000u, SLC_TIMER_ARM_RELATIVE_MS,
                                   NULL, &st, noop_timer, NULL, &op) == SLC_PENDING);
    C99_T17_CHECK(slc_op_cancel(op));

    C99_T17_CHECK(slc_engine_post(eng, SLC_PRIO_P1_COMPUTE, SLC_LANE_FAST,
                                  noop_work, &flag, NULL) == SLC_OK);

    memset(&qw, 0, sizeof(qw));
    memset(&ex, 0, sizeof(ex));
    qw.struct_size = (uint32_t)sizeof(qw);
    qw.abi_version = SLC_LATENCY_HIST_ABI_VERSION;
    ex.struct_size = (uint32_t)sizeof(ex);
    ex.abi_version = SLC_LATENCY_HIST_ABI_VERSION;
    C99_T17_CHECK(slc_engine_get_latency(eng, &qw, &ex) == SLC_OK);

    C99_T17_CHECK(slc_cq_destroy(cq) == SLC_OK);
    C99_T17_CHECK(slc_engine_destroy(eng, 2000u) == SLC_OK);

    printf("[PASS] test_v09_c99_timer_stats\n");
    return 0;
}
