/*
 * Strict C99 (-std=c99 -Werror) smoke & contract test for SLUICE_1.6 TraceRing API.
 */

#include <sluice/sluice_c.h>

#include <stddef.h>
#include <stdint.h>
#include <stdio.h>
#include <stdlib.h>
#include <string.h>

typedef char pin_trace_ev_sz[(sizeof(slc_trace_event_t) == 64u) ? 1 : -1];
typedef char pin_op_attrs_sz[(sizeof(slc_op_attrs_t) == 48u) ? 1 : -1];
typedef char pin_eng_opts_sz[
    ((sizeof(void*) == 8u &&
      (offsetof(slc_engine_options_t, trace_init_mask) + sizeof(uint32_t)) == 72u &&
      sizeof(slc_engine_options_t) >= 72u) ||
     (sizeof(void*) == 4u &&
      (offsetof(slc_engine_options_t, trace_init_mask) + sizeof(uint32_t)) == 48u &&
      sizeof(slc_engine_options_t) >= 48u)) ? 1 : -1];

#define C99_CHECK(cond)                                                     \
    do {                                                                    \
        if (!(cond)) {                                                      \
            fprintf(stderr, "test_v08_c99_trace FAILED at %s:%d: %s\n",     \
                    __FILE__, __LINE__, #cond);                             \
            exit(1);                                                        \
        }                                                                   \
    } while (0)

typedef struct task_flag_s {
    int ran;
} task_flag_t;

static void simple_work(uint32_t slot_id, void* slot_ws, void* ctx) {
    task_flag_t* f = (task_flag_t*)ctx;
    (void)slot_id;
    (void)slot_ws;
    f->ran = 1;
}

static void noop_gate_cb(void* ctx, slc_err_t ec, slc_lease_token_t lease) {
    slc_err_t* out = (slc_err_t*)ctx;
    (void)lease;
    if (out != NULL) {
        *out = ec;
    }
}

int main(void) {
    slc_engine_options_t eopts;
    slc_engine_t eng = NULL;
    slc_gate_t gate = NULL;
    slc_op_attrs_t attrs;
    slc_op_storage_t st;
    slc_lease_token_t hold = 0u;
    slc_lease_token_t lease2 = 0u;
    slc_op_t op = NULL;
    slc_err_t cb_ec = SLC_OK;
    uint32_t mask = 0u;
    slc_trace_event_t evs[64];
    size_t count = 0u;
    uint64_t dropped = 0u;
    uint32_t flags = 0u;
    size_t i = 0u;
    int saw_engine_enq = 0;
    int saw_gate_wait = 0;
    int saw_cancel_trig = 0;
    int saw_cancelled = 0;
    uint64_t trig_cause = 0u;
    uint64_t cancel_cause = 0u;
    task_flag_t tf;
    tf.ran = 0;

    C99_CHECK(slc_abi_version() >= SLC_ABI_VERSION_1_6);
    C99_CHECK(slc_engine_options_init(&eopts, sizeof(eopts)) == SLC_OK);
    C99_CHECK(eopts.abi_version >= SLC_ABI_VERSION_1_6);
    C99_CHECK(eopts.trace_ring_capacity == 0u);
    C99_CHECK(eopts.trace_init_mask == SLC_TRACE_MASK_NONE);

    /* Invalid combo: mask != 0 with capacity == 0 */
    eopts.trace_init_mask = SLC_TRACE_MASK_WAIT_DIAG;
    C99_CHECK(slc_engine_create(&eopts, &eng) == SLC_ERR_INVALID_ARG);

    eopts.compute_threads = 2u;
    eopts.trace_ring_capacity = 128u;
    eopts.trace_init_mask = SLC_TRACE_MASK_WAIT_DIAG;
    C99_CHECK(slc_engine_create(&eopts, &eng) == SLC_OK);
    C99_CHECK(slc_engine_get_trace_mask(eng, &mask) == SLC_OK);
    C99_CHECK(mask == SLC_TRACE_MASK_WAIT_DIAG);

    /* Post one engine task */
    C99_CHECK(slc_engine_post(eng, SLC_PRIO_P1_COMPUTE, SLC_LANE_FAST,
                              simple_work, &tf, NULL) == SLC_OK);

    /* Queue one ByteGate waiter with custom trace_id and cancel it */
    C99_CHECK(slc_gate_create(eng, 100, 0, false, &gate) == SLC_OK);
    C99_CHECK(slc_gate_acquire_sync(gate, NULL, 0u, SLC_LANE_FAST, 100, &hold) == SLC_OK);
    C99_CHECK(slc_op_attrs_init(&attrs, sizeof(attrs)) == SLC_OK);
    C99_CHECK(attrs.abi_version == SLC_ABI_VERSION_1_6);
    attrs.trace_id = UINT64_C(0x123456789ABCDEF0);
    memset(&st, 0, sizeof(st));
    C99_CHECK(slc_gate_acquire_async_ex(gate, NULL, 1u, SLC_LANE_FAST, 50,
                                        &attrs, &st, noop_gate_cb, &cb_ec,
                                        &lease2, &op) == SLC_PENDING);
    C99_CHECK(slc_op_cancel(op));
    C99_CHECK(cb_ec == SLC_ERR_CANCELLED);
    C99_CHECK(slc_gate_release(gate, hold) == SLC_OK);
    C99_CHECK(slc_gate_destroy(gate) == SLC_OK);

    /* Query stats with max_events == 0 */
    C99_CHECK(slc_engine_drain_trace(eng, NULL, 0u, &count, &dropped, &flags) == SLC_OK);
    C99_CHECK(count == 0u);
    C99_CHECK(dropped == 0u);
    C99_CHECK((flags & SLC_TRACE_DRAIN_FLAG_MORE) != 0u);

    /* Drain and validate events */
    C99_CHECK(slc_engine_drain_trace(eng, evs, 64u, &count, &dropped, &flags) == SLC_OK);
    C99_CHECK(count > 0u);
    C99_CHECK(dropped == 0u);
    for (i = 0u; i < count; ++i) {
        if (i > 0u) {
            C99_CHECK(evs[i].event_seq > evs[i - 1u].event_seq);
        }
        if (evs[i].primitive == SLC_TRACE_PRIM_ENGINE && evs[i].kind == SLC_TRACE_EV_ENQUEUED) {
            C99_CHECK(evs[i].wait_reason == SLC_WAIT_REASON_ENGINE_QUEUE);
            saw_engine_enq = 1;
        }
        if (evs[i].primitive == SLC_TRACE_PRIM_GATE && evs[i].kind == SLC_TRACE_EV_WAITING) {
            C99_CHECK(evs[i].wait_reason == SLC_WAIT_REASON_GATE_BUDGET);
            C99_CHECK(evs[i].trace_id == UINT64_C(0x123456789ABCDEF0));
            saw_gate_wait = 1;
        }
        if (evs[i].kind == SLC_TRACE_EV_CANCEL_TRIGGER &&
            evs[i].cancel_source == SLC_CANCEL_SRC_OP_CANCEL_API) {
            saw_cancel_trig = 1;
            trig_cause = evs[i].cause_id;
        }
        if (evs[i].kind == SLC_TRACE_EV_CANCELLED &&
            evs[i].cancel_source == SLC_CANCEL_SRC_OP_CANCEL_API) {
            saw_cancelled = 1;
            cancel_cause = evs[i].cause_id;
        }
    }
    C99_CHECK(saw_engine_enq);
    C99_CHECK(saw_gate_wait);
    C99_CHECK(saw_cancel_trig);
    C99_CHECK(saw_cancelled);
    C99_CHECK(trig_cause != 0u && trig_cause == cancel_cause);

    C99_CHECK(slc_engine_set_trace_mask(eng, SLC_TRACE_MASK_NONE) == SLC_OK);
    C99_CHECK(slc_engine_get_trace_mask(eng, &mask) == SLC_OK);
    C99_CHECK(mask == SLC_TRACE_MASK_NONE);

    C99_CHECK(slc_engine_destroy(eng, 5000u) == SLC_OK);
    printf("test_v08_c99_trace passed (%zu events drained)\n", count);
    return 0;
}
