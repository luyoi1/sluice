/*
 * Pure C99 (-std=c99 -Wall -Wextra -Wpedantic -Werror) contract test for SLUICE_1.10:
 *   1. slc_abi_version() == SLC_ABI_VERSION_1_10 (0x00010A00u)
 *   2. slc_gate_release_batch (empty, valid batch, duplicate-token prefix commit + single wake, NULL guards)
 *   3. slc_lane_release_permit_batch (non-token TYPE_MISMATCH, valid batch, duplicate-token prefix commit + wake)
 *   4. SLC_FLAG_TRACE_OVERWRITE_OLDEST (cap==0 INVALID_ARG, wrap-around sets SLC_TRACE_DRAIN_FLAG_OVERWRITTEN)
 */

#include <sluice/sluice_c.h>

#include <stdbool.h>
#include <stdint.h>
#include <stdio.h>
#include <stdlib.h>
#include <string.h>

#define C99_110_CHECK(cond)                                                    \
    do {                                                                       \
        if (!(cond)) {                                                         \
            fprintf(stderr, "test_v130_sluice_1_10 FAILED %s:%d: %s\n",        \
                    __FILE__, __LINE__, #cond);                                \
            abort();                                                           \
        }                                                                      \
    } while (0)

static void test_gate_release_batch(slc_engine_t eng) {
    slc_cq_options_t cq_opts;
    slc_cq_t cq = NULL;
    slc_gate_t gate = NULL;
    slc_lease_token_t leases[4] = {0u, 0u, 0u, 0u};
    slc_op_attrs_t attrs;
    slc_op_storage_t wst;
    slc_op_t wop = NULL;
    slc_lease_token_t dummy_lease = 0u;
    slc_cq_event_t ev;
    uint32_t flags = 0u;
    size_t released = 99u;
    int i;

    C99_110_CHECK(slc_gate_release_batch(NULL, NULL, 0u, &released) == SLC_ERR_INVALID_ARG);
    C99_110_CHECK(released == 0u);

    C99_110_CHECK(slc_cq_options_init(&cq_opts, sizeof(cq_opts)) == SLC_OK);
    C99_110_CHECK(slc_cq_create(&cq_opts, &cq) == SLC_OK);
    C99_110_CHECK(slc_gate_create(eng, 400, 100, false, &gate) == SLC_OK);

    /* Empty batch returns SLC_OK with released == 0 */
    released = 99u;
    C99_110_CHECK(slc_gate_release_batch(gate, NULL, 0u, &released) == SLC_OK);
    C99_110_CHECK(released == 0u);
    released = 99u;
    C99_110_CHECK(slc_gate_release_batch(gate, NULL, 1u, &released) == SLC_ERR_INVALID_ARG);
    C99_110_CHECK(released == 0u);

    /* Acquire 4 x 100 = 400 bytes (full budget), then enqueue 1 waiter needing 200 bytes */
    for (i = 0; i < 4; ++i) {
        C99_110_CHECK(slc_gate_try_acquire(gate, NULL, (uint32_t)i, SLC_LANE_FAST, 100, &leases[i]) == SLC_OK);
    }
    C99_110_CHECK(slc_op_attrs_init(&attrs, sizeof(attrs)) == SLC_OK);
    attrs.cq_or_null = cq;
    C99_110_CHECK(slc_gate_acquire_async_ex(gate, NULL, 10u, SLC_LANE_FAST, 200, &attrs,
                                            &wst, NULL, NULL, &dummy_lease, &wop) == SLC_PENDING);

    /* Partial failure batch: [leases[0], leases[1], leases[0] (duplicate!), leases[2]]
     * Prefix [0..1] (200 bytes) MUST commit and wake the 200B waiter; stops at duplicate index 2! */
    {
        slc_lease_token_t mixed[4];
        mixed[0] = leases[0];
        mixed[1] = leases[1];
        mixed[2] = leases[0]; /* duplicate */
        mixed[3] = leases[2];
        released = 99u;
        C99_110_CHECK(slc_gate_release_batch(gate, mixed, 4u, &released) == SLC_ERR_INVALID_ARG);
        C99_110_CHECK(released == 2u);
    }

    /* Waiter must have received its 200B lease via CQ */
    while (slc_cq_drain(cq, &ev, 1u, &flags) == 0u) {
    }
    C99_110_CHECK(ev.kind == SLC_CQ_EVENT_GATE && ev.op_ec == SLC_OK && ev.lease != 0u);

    /* Release remaining 3 valid leases (leases[2], leases[3], ev.lease) in one clean batch */
    {
        slc_lease_token_t rem[3];
        rem[0] = leases[2];
        rem[1] = leases[3];
        rem[2] = ev.lease;
        released = 99u;
        C99_110_CHECK(slc_gate_release_batch(gate, rem, 3u, &released) == SLC_OK);
        C99_110_CHECK(released == 3u);
    }

    C99_110_CHECK(slc_gate_destroy(gate) == SLC_OK);
    C99_110_CHECK(slc_cq_close_and_quiesce(cq, NULL) == SLC_OK);
    C99_110_CHECK(slc_cq_destroy(cq) == SLC_OK);
}

static void test_lane_release_permit_batch(slc_engine_t eng) {
    slc_cq_options_t cq_opts;
    slc_cq_t cq = NULL;
    slc_lane_t regular_lane = NULL;
    slc_lane_options_t lopts;
    slc_lane_t tlane = NULL;
    slc_lane_permit_t permits[3];
    slc_op_attrs_t attrs;
    slc_op_storage_t wst;
    slc_op_t wop = NULL;
    slc_lane_permit_t dummy_p;
    slc_cq_event_t ev;
    uint32_t flags = 0u;
    size_t released = 99u;
    int i;

    C99_110_CHECK(slc_lane_release_permit_batch(NULL, NULL, 0u, &released) == SLC_ERR_INVALID_ARG);
    C99_110_CHECK(released == 0u);

    /* Non-token lane MUST return SLC_ERR_TYPE_MISMATCH */
    C99_110_CHECK(slc_lane_create(eng, 2u, 1u, NULL, &regular_lane) == SLC_OK);
    released = 99u;
    C99_110_CHECK(slc_lane_release_permit_batch(regular_lane, NULL, 0u, &released) == SLC_ERR_TYPE_MISMATCH);
    C99_110_CHECK(released == 0u);
    C99_110_CHECK(slc_lane_destroy(regular_lane) == SLC_OK);

    C99_110_CHECK(slc_cq_options_init(&cq_opts, sizeof(cq_opts)) == SLC_OK);
    C99_110_CHECK(slc_cq_create(&cq_opts, &cq) == SLC_OK);

    C99_110_CHECK(slc_lane_options_init(&lopts, sizeof(lopts)) == SLC_OK);
    lopts.capacity_k = 3u;
    lopts.fast_reserve_k = 1u;
    lopts.flags = SLC_LANE_FLAG_PERMIT_TOKEN;
    C99_110_CHECK(slc_lane_create_ex(eng, &lopts, &tlane) == SLC_OK);

    /* Empty batch on token lane returns SLC_OK */
    released = 99u;
    C99_110_CHECK(slc_lane_release_permit_batch(tlane, NULL, 0u, &released) == SLC_OK);
    C99_110_CHECK(released == 0u);

    for (i = 0; i < 3; ++i) {
        C99_110_CHECK(slc_lane_try_acquire_permit(tlane, NULL, (uint32_t)i, SLC_LANE_FAST, &permits[i]) == SLC_OK);
    }

    C99_110_CHECK(slc_op_attrs_init(&attrs, sizeof(attrs)) == SLC_OK);
    attrs.cq_or_null = cq;
    memset(&dummy_p, 0, sizeof(dummy_p));
    C99_110_CHECK(slc_lane_acquire_permit_async(tlane, NULL, 9u, SLC_LANE_FAST, &attrs,
                                                &wst, NULL, &dummy_p, &wop) == SLC_PENDING);

    /* Duplicate token stops at index 1 after releasing permits[0] and waking waiter */
    {
        slc_permit_token_t bad[3];
        bad[0] = permits[0].token;
        bad[1] = permits[0].token; /* duplicate */
        bad[2] = permits[1].token;
        released = 99u;
        C99_110_CHECK(slc_lane_release_permit_batch(tlane, bad, 3u, &released) == SLC_ERR_INVALID_ARG);
        C99_110_CHECK(released == 1u);
    }

    while (slc_cq_drain(cq, &ev, 1u, &flags) == 0u) {
    }
    {
        slc_lane_permit_t woke_p;
        slc_permit_token_t rem[3];
        C99_110_CHECK(slc_cq_event_extract_permit(&ev, &woke_p) == SLC_OK);
        rem[0] = permits[1].token;
        rem[1] = permits[2].token;
        rem[2] = woke_p.token;
        released = 99u;
        C99_110_CHECK(slc_lane_release_permit_batch(tlane, rem, 3u, &released) == SLC_OK);
        C99_110_CHECK(released == 3u);
    }

    C99_110_CHECK(slc_lane_destroy(tlane) == SLC_OK);
    C99_110_CHECK(slc_cq_close_and_quiesce(cq, NULL) == SLC_OK);
    C99_110_CHECK(slc_cq_destroy(cq) == SLC_OK);
}

static void test_trace_overwrite_oldest_c99(void) {
    slc_engine_options_t eopts;
    slc_engine_t eng = NULL;
    slc_group_t grp = NULL;
    slc_trace_event_t evs[64];
    size_t cnt = 0u;
    uint64_t dropped = 0u;
    uint32_t flags = 0u;
    int i;

    /* SLC_FLAG_TRACE_OVERWRITE_OLDEST with trace_ring_capacity == 0 MUST be rejected */
    C99_110_CHECK(slc_engine_options_init(&eopts, sizeof(eopts)) == SLC_OK);
    eopts.compute_threads = 1u;
    eopts.trace_ring_capacity = 0u;
    eopts.flags = SLC_FLAG_TRACE_OVERWRITE_OLDEST;
    C99_110_CHECK(slc_engine_create(&eopts, &eng) == SLC_ERR_INVALID_ARG);
    C99_110_CHECK(eng == NULL);

    /* Valid 64-slot flight-recorder TraceRing */
    eopts.trace_ring_capacity = 64u;
    eopts.trace_init_mask = SLC_TRACE_MASK_CANCEL;
    C99_110_CHECK(slc_engine_create(&eopts, &eng) == SLC_OK);

    /* Emit 160 cancel trigger events to wrap the 64-slot ring >2x */
    C99_110_CHECK(slc_group_create(eng, SLC_LANE_FAST, 0u, &grp) == SLC_OK);
    for (i = 0; i < 160; ++i) {
        C99_110_CHECK(slc_group_request_cancel(grp, 0u, SLC_ERR_CANCELLED) == SLC_OK);
    }
    C99_110_CHECK(slc_group_destroy(grp) == SLC_OK);

    /* Drain MUST report SLC_TRACE_DRAIN_FLAG_OVERWRITTEN and return newest 64 events */
    C99_110_CHECK(slc_engine_drain_trace(eng, evs, 64u, &cnt, &dropped, &flags) == SLC_OK);
    C99_110_CHECK((flags & SLC_TRACE_DRAIN_FLAG_OVERWRITTEN) != 0u);
    C99_110_CHECK(cnt == 64u);
    C99_110_CHECK(dropped >= 96u);
    /* Verify monotonic event_seq of retained newest tail */
    for (i = 1; i < (int)cnt; ++i) {
        C99_110_CHECK(evs[i].event_seq > evs[i - 1].event_seq);
    }

    C99_110_CHECK(slc_engine_destroy(eng, 5000u) == SLC_OK);
}

int main(void) {
    slc_engine_options_t eopts;
    slc_engine_t eng = NULL;

    C99_110_CHECK(slc_abi_version() == SLC_ABI_VERSION_1_10);

    C99_110_CHECK(slc_engine_options_init(&eopts, sizeof(eopts)) == SLC_OK);
    eopts.compute_threads = 2u;
    C99_110_CHECK(slc_engine_create(&eopts, &eng) == SLC_OK);

    test_gate_release_batch(eng);
    test_lane_release_permit_batch(eng);
    C99_110_CHECK(slc_engine_destroy(eng, 5000u) == SLC_OK);

    test_trace_overwrite_oldest_c99();

    printf("test_v130_sluice_1_10_c99 PASSED\n");
    return 0;
}
