/*
 * Pure C99 (-std=c99 -Wall -Wextra -Wpedantic -Werror) test for SLUICE_1.9 (v1.1.0):
 *   1. slc_committer_watch_window_ex / slc_committer_cancel_window_watch + max_window_watches
 *   2. slc_cq_close_and_quiesce
 *   3. slc_gate_options_t::max_cancel_groups & slc_lane_options_t::max_cancel_groups
 *   4. slc_engine_post_batch
 *   5. slc_committer_complete_batch
 */

#include <sluice/sluice_c.h>

#include <stdbool.h>
#include <stdint.h>
#include <stdio.h>
#include <stdlib.h>
#include <string.h>

typedef char pin_v110_major[(SLC_VERSION_MAJOR == 1u) ? 1 : -1];
typedef char pin_v110_minor[(SLC_VERSION_MINOR == 4u) ? 1 : -1];
typedef char pin_v110_patch[(SLC_VERSION_PATCH == 0u) ? 1 : -1];

#define C99_19_CHECK(cond)                                                     \
    do {                                                                       \
        if (!(cond)) {                                                         \
            fprintf(stderr, "test_v110_c99_sluice_1_9 FAILED %s:%d: %s\n",     \
                    __FILE__, __LINE__, #cond);                                \
            abort();                                                           \
        }                                                                      \
    } while (0)

typedef struct batch_item_ctx_s {
    slc_cq_t      cq;
    slc_cq_node_t node;
    uint64_t      idx;
} batch_item_ctx_t;

static void batch_work_fn(uint32_t slot_id, void* slot_ws, void* task_ctx) {
    batch_item_ctx_t* b = (batch_item_ctx_t*)task_ctx;
    (void)slot_id;
    (void)slot_ws;
    C99_19_CHECK(slc_cq_post(b->cq, &b->node, NULL, b->idx, SLC_OK) == SLC_OK);
}

static slc_err_t c99_sink64(uint64_t ord, void* art, void* ctx) {
    uint64_t* next_expected = (uint64_t*)ctx;
    (void)art;
    C99_19_CHECK(ord == *next_expected);
    (*next_expected)++;
    return SLC_OK;
}

static void test_committer_multislot_watch_and_batch(slc_engine_t eng) {
    slc_cq_options_t cq_opts;
    slc_cq_t cq = NULL;
    slc_committer_options_t copts;
    slc_committer_t comm = NULL;
    slc_committer_t comm2 = NULL;
    slc_cq_node_t n0, n1, n2, n_legacy;
    slc_cq_event_t evs[4];
    slc_window_watch_token_t t0 = 0u, t1 = 0u, t2 = 0u, t_rearm = 0u;
    uint64_t committed = 0u;
    uint64_t committed2 = 0u;
    uint32_t drained = 0u;
    uint32_t flags = 0u;
    bool cancelled = false;
    bool disarmed = false;
    size_t submitted = 0u;

    C99_19_CHECK(slc_cq_options_init(&cq_opts, sizeof(cq_opts)) == SLC_OK);
    C99_19_CHECK(slc_cq_create(&cq_opts, &cq) == SLC_OK);
    C99_19_CHECK(slc_cq_node_init(&n0, sizeof(n0)) == SLC_OK);
    C99_19_CHECK(slc_cq_node_init(&n1, sizeof(n1)) == SLC_OK);
    C99_19_CHECK(slc_cq_node_init(&n2, sizeof(n2)) == SLC_OK);
    C99_19_CHECK(slc_cq_node_init(&n_legacy, sizeof(n_legacy)) == SLC_OK);

    /* Validate max_window_watches bounds and reserved1 */
    C99_19_CHECK(slc_committer_options_init(&copts, sizeof(copts)) == SLC_OK);
    C99_19_CHECK(copts.abi_version == SLC_ABI_VERSION_1_9);
    copts.total_items = 0u;
    copts.max_reorder_window = 2u;
    copts.drain_mode = SLC_COMMITTER_DRAIN_MANUAL_PULL;
    copts.sink_fn = c99_sink64;
    copts.sink_ctx = &committed;
    copts.max_window_watches = 4097u;
    C99_19_CHECK(slc_committer_create_ex(eng, &copts, &comm) == SLC_ERR_INVALID_ARG);
    copts.max_window_watches = 2u;
    copts.reserved1 = 1u;
    C99_19_CHECK(slc_committer_create_ex(eng, &copts, &comm) == SLC_ERR_INVALID_ARG);
    copts.reserved1 = 0u;
    C99_19_CHECK(slc_committer_create_ex(eng, &copts, &comm) == SLC_OK);

    /* Second committer for cross-instance token rejection */
    copts.sink_ctx = &committed2;
    C99_19_CHECK(slc_committer_create_ex(eng, &copts, &comm2) == SLC_OK);

    /* Immediate in-window returns SLC_OK and token == 0 */
    t0 = 123u;
    C99_19_CHECK(slc_committer_watch_window_ex(comm, 1u, cq, &n0, NULL, 10u, &t0) == SLC_OK);
    C99_19_CHECK(t0 == 0u);

    /* Arm slot 0 (specific ord=2) and slot 1 (WATCH_NEXT_ADVANCE) concurrently */
    C99_19_CHECK(slc_committer_watch_window_ex(comm, 2u, cq, &n0, (void*)0x11, 100u, &t0) == SLC_PENDING);
    C99_19_CHECK(t0 != 0u);
    C99_19_CHECK(slc_committer_watch_window_ex(
        comm, SLC_COMMITTER_WATCH_NEXT_ADVANCE, cq, &n1, (void*)0x22, 200u, &t1) == SLC_PENDING);
    C99_19_CHECK(t1 != 0u && t1 != t0);

    /* 3rd watch exceeds max_window_watches=2 -> SLC_ERR_BUSY */
    C99_19_CHECK(slc_committer_watch_window_ex(comm, 3u, cq, &n2, NULL, 300u, &t2) == SLC_ERR_BUSY);
    C99_19_CHECK(t2 == 0u);

    /* Coexistence with SLUICE_1.8 single-slot watch_window */
    C99_19_CHECK(slc_committer_watch_window(comm, 2u, cq, &n_legacy, (void*)0x33, 300u) == SLC_PENDING);

    /* Cross-committer token cancel -> SLC_ERR_INVALID_ARG */
    C99_19_CHECK(slc_committer_cancel_window_watch(comm2, t0, &cancelled) == SLC_ERR_INVALID_ARG);
    C99_19_CHECK(slc_committer_cancel_window_watch(comm, 0u, &cancelled) == SLC_ERR_INVALID_ARG);

    /* Cancel slot 0 -> node returns to Idle, re-arm gets a new generation token (ABA safety) */
    C99_19_CHECK(slc_committer_cancel_window_watch(comm, t0, &cancelled) == SLC_OK);
    C99_19_CHECK(cancelled == true);
    /* Re-arm slot 0 with n0 */
    C99_19_CHECK(slc_committer_watch_window_ex(comm, 2u, cq, &n0, (void*)0x11, 101u, &t_rearm) == SLC_PENDING);
    C99_19_CHECK(t_rearm != 0u && t_rearm != t0);
    /* Stale token t0 must NOT cancel t_rearm! */
    cancelled = true;
    C99_19_CHECK(slc_committer_cancel_window_watch(comm, t0, &cancelled) == SLC_OK);
    C99_19_CHECK(cancelled == false);

    /* complete_batch: submit [1, 0, 5] -> prefix [1, 0] succeeds, item 2 (ord=5) returns SLC_ERR_BUSY */
    {
        slc_committer_batch_item_t batch[3];
        batch[0].ordinal = 1u;
        batch[0].artifact = NULL;
        batch[1].ordinal = 0u;
        batch[1].artifact = NULL;
        batch[2].ordinal = 5u;
        batch[2].artifact = NULL;
        C99_19_CHECK(slc_committer_complete_batch(comm, batch, 3u, &submitted) == SLC_ERR_BUSY);
        C99_19_CHECK(submitted == 2u);
    }

    /* Drain 1 item (ord=0 -> next_commit_ord=1): fires n0 (ord=2 enters [1,3)), n1 (NEXT_ADVANCE), AND n_legacy */
    C99_19_CHECK(slc_committer_drain_ready(comm, 1u, &drained) == SLC_OK);
    C99_19_CHECK(drained == 1u && committed == 1u);

    C99_19_CHECK(slc_cq_drain(cq, evs, 4u, &flags) == 3u);
    {
        size_t i;
        bool saw_101 = false, saw_200 = false, saw_300 = false;
        for (i = 0u; i < 3u; ++i) {
            C99_19_CHECK(evs[i].kind == SLC_CQ_EVENT_COMMITTER_WINDOW);
            C99_19_CHECK(evs[i].op_ec == SLC_OK);
            if (evs[i].user_tag == 101u) saw_101 = true;
            if (evs[i].user_tag == 200u) saw_200 = true;
            if (evs[i].user_tag == 300u) saw_300 = true;
        }
        C99_19_CHECK(saw_101 && saw_200 && saw_300);
    }

    /* Legacy disarm returns false after already fired */
    C99_19_CHECK(slc_committer_disarm_window_watch(comm, &disarmed) == SLC_OK);
    C99_19_CHECK(disarmed == false);

    /* Drain ord=1 and finish(2) */
    C99_19_CHECK(slc_committer_drain_ready(comm, 1u, &drained) == SLC_OK);
    C99_19_CHECK(drained == 1u && committed == 2u);
    C99_19_CHECK(slc_committer_finish(comm, 2u) == SLC_OK);

    /* WATCH_NEXT_ADVANCE on already-done committer returns SLC_OK immediately */
    C99_19_CHECK(slc_committer_watch_window_ex(
        comm, SLC_COMMITTER_WATCH_NEXT_ADVANCE, cq, &n0, NULL, 0u, &t0) == SLC_OK);
    C99_19_CHECK(t0 == 0u);

    C99_19_CHECK(slc_committer_destroy(comm) == SLC_OK);
    C99_19_CHECK(slc_committer_destroy(comm2) == SLC_OK);
    C99_19_CHECK(slc_cq_close_and_quiesce(cq, NULL) == SLC_OK);
    C99_19_CHECK(slc_cq_destroy(cq) == SLC_OK);
}

static void test_cq_close_and_quiesce(void) {
    slc_cq_options_t cq_opts;
    slc_cq_t cq = NULL;
    slc_cq_node_t n0;
    slc_cq_event_t ev;
    uint64_t active = 99u;
    uint32_t flags = 0u;

    C99_19_CHECK(slc_cq_close_and_quiesce(NULL, &active) == SLC_ERR_INVALID_ARG);
    C99_19_CHECK(active == 0u);

    C99_19_CHECK(slc_cq_options_init(&cq_opts, sizeof(cq_opts)) == SLC_OK);
    C99_19_CHECK(slc_cq_create(&cq_opts, &cq) == SLC_OK);
    C99_19_CHECK(slc_cq_node_init(&n0, sizeof(n0)) == SLC_OK);

    /* Post an event so active_bindings == 1 */
    C99_19_CHECK(slc_cq_post(cq, &n0, (void*)0x42, 777u, SLC_OK) == SLC_OK);

    /* close_and_quiesce closes CQ and returns SLC_ERR_BUSY with active == 1 */
    C99_19_CHECK(slc_cq_close_and_quiesce(cq, &active) == SLC_ERR_BUSY);
    C99_19_CHECK(active == 1u);

    /* Subsequent posts must be rejected with SLC_ERR_ENGINE_CLOSING */
    {
        slc_cq_node_t n1;
        C99_19_CHECK(slc_cq_node_init(&n1, sizeof(n1)) == SLC_OK);
        C99_19_CHECK(slc_cq_post(cq, &n1, NULL, 0u, SLC_OK) == SLC_ERR_ENGINE_CLOSING);
    }

    /* Drain the event -> close_and_quiesce now returns SLC_OK with active == 0 */
    C99_19_CHECK(slc_cq_drain(cq, &ev, 1u, &flags) == 1u);
    C99_19_CHECK(ev.user_tag == 777u);
    C99_19_CHECK(slc_cq_close_and_quiesce(cq, &active) == SLC_OK);
    C99_19_CHECK(active == 0u);
    C99_19_CHECK(slc_cq_destroy(cq) == SLC_OK);
}

static void test_max_cancel_groups(slc_engine_t eng) {
    slc_gate_options_t gopts;
    slc_gate_t gate = NULL;
    slc_lane_options_t lopts;
    slc_lane_t lane = NULL;

    C99_19_CHECK(slc_gate_options_init(&gopts, sizeof(gopts)) == SLC_OK);
    C99_19_CHECK(gopts.abi_version == SLC_ABI_VERSION_1_9);
    gopts.total_bytes = 4096;
    gopts.max_cancel_groups = (1u << 20) + 1u;
    C99_19_CHECK(slc_gate_create_ex(eng, &gopts, &gate) == SLC_ERR_INVALID_ARG);
    gopts.max_cancel_groups = 128u;
    gopts.reserved2 = 1u;
    C99_19_CHECK(slc_gate_create_ex(eng, &gopts, &gate) == SLC_ERR_INVALID_ARG);
    gopts.reserved2 = 0u;
    C99_19_CHECK(slc_gate_create_ex(eng, &gopts, &gate) == SLC_OK);
    C99_19_CHECK(slc_gate_destroy(gate) == SLC_OK);

    C99_19_CHECK(slc_lane_options_init(&lopts, sizeof(lopts)) == SLC_OK);
    C99_19_CHECK(lopts.abi_version == SLC_ABI_VERSION_1_9);
    lopts.capacity_k = 4u;
    lopts.max_cancel_groups = (1u << 20) + 1u;
    C99_19_CHECK(slc_lane_create_ex(eng, &lopts, &lane) == SLC_ERR_INVALID_ARG);
    lopts.max_cancel_groups = 128u;
    lopts.reserved0 = 1u;
    C99_19_CHECK(slc_lane_create_ex(eng, &lopts, &lane) == SLC_ERR_INVALID_ARG);
    lopts.reserved0 = 0u;
    C99_19_CHECK(slc_lane_create_ex(eng, &lopts, &lane) == SLC_OK);
    C99_19_CHECK(slc_lane_destroy(lane) == SLC_OK);
}

static void test_engine_post_batch(slc_engine_t eng) {
    slc_cq_options_t cq_opts;
    slc_cq_t cq = NULL;
    slc_task_node_t nodes[3];
    batch_item_ctx_t ctxs[4];
    uint32_t seen[4] = {0u, 0u, 0u, 0u};
    slc_engine_batch_item_t items[4];
    slc_cq_event_t evs[4];
    uint32_t flags = 0u;
    size_t submitted = 99u;
    size_t drained_total = 0u;
    size_t i;

    C99_19_CHECK(slc_cq_options_init(&cq_opts, sizeof(cq_opts)) == SLC_OK);
    C99_19_CHECK(slc_cq_create(&cq_opts, &cq) == SLC_OK);
    for (i = 0u; i < 3u; ++i) {
        C99_19_CHECK(slc_task_node_init(&nodes[i], sizeof(nodes[i])) == SLC_OK);
    }
    for (i = 0u; i < 4u; ++i) {
        ctxs[i].cq = cq;
        C99_19_CHECK(slc_cq_node_init(&ctxs[i].node, sizeof(ctxs[i].node)) == SLC_OK);
        ctxs[i].idx = (uint64_t)i;
    }

    /* Empty batch */
    C99_19_CHECK(slc_engine_post_batch(eng, NULL, 0u, &submitted) == SLC_OK);
    C99_19_CHECK(submitted == 0u);
    C99_19_CHECK(slc_engine_post_batch(eng, NULL, 1u, &submitted) == SLC_ERR_INVALID_ARG);

    /* Duplicate intrusive node rolls back node[0] to Idle with 0 submitted */
    memset(items, 0, sizeof(items));
    items[0].node_or_null = &nodes[0];
    items[0].fn = batch_work_fn;
    items[0].task_ctx = &ctxs[0];
    items[0].prio = SLC_PRIO_P1_COMPUTE;
    items[0].lane_cls = SLC_LANE_FAST;
    items[1] = items[0]; /* duplicate node_or_null */
    C99_19_CHECK(slc_engine_post_batch(eng, items, 2u, &submitted) == SLC_ERR_BUSY);
    C99_19_CHECK(submitted == 0u);

    /* Non-zero reserved byte rolls back node[0] to Idle */
    items[1].node_or_null = &nodes[1];
    items[1].reserved[5] = 1u;
    C99_19_CHECK(slc_engine_post_batch(eng, items, 2u, &submitted) == SLC_ERR_INVALID_ARG);
    C99_19_CHECK(submitted == 0u);

    /* Valid mixed batch: 3 intrusive + 1 pooled */
    memset(items, 0, sizeof(items));
    for (i = 0u; i < 4u; ++i) {
        items[i].node_or_null = (i < 3u) ? &nodes[i] : NULL;
        items[i].fn = batch_work_fn;
        items[i].task_ctx = &ctxs[i];
        items[i].prio = SLC_PRIO_P1_COMPUTE;
        items[i].lane_cls = (i % 2u == 0u) ? SLC_LANE_FAST : SLC_LANE_SLOW;
    }
    C99_19_CHECK(slc_engine_post_batch(eng, items, 4u, &submitted) == SLC_OK);
    C99_19_CHECK(submitted == 4u);

    /* Drain all 4 completions via CompletionQueue (establishes full happens-before under TSan) */
    while (drained_total < 4u) {
        size_t n = slc_cq_drain(cq, evs, 4u, &flags);
        for (i = 0u; i < n; ++i) {
            C99_19_CHECK(evs[i].kind == SLC_CQ_EVENT_USER_NODE);
            C99_19_CHECK(evs[i].op_ec == SLC_OK);
            C99_19_CHECK(evs[i].user_tag < 4u);
            seen[evs[i].user_tag] = 1u;
        }
        drained_total += n;
    }
    for (i = 0u; i < 4u; ++i) {
        C99_19_CHECK(seen[i] == 1u);
    }
    while (slc_cq_close_and_quiesce(cq, NULL) == SLC_ERR_BUSY) {
    }
    C99_19_CHECK(slc_cq_close_and_quiesce(cq, NULL) == SLC_OK);
    C99_19_CHECK(slc_cq_destroy(cq) == SLC_OK);
}

static slc_cq_node_t g_c99_watch_nodes[4096];
static slc_window_watch_token_t g_c99_watch_tokens[4096];

static void test_committer_4096_high_slot_c99(slc_engine_t eng) {
    slc_cq_options_t cq_opts;
    slc_cq_t cq = NULL;
    slc_committer_options_t copts;
    slc_committer_t comm = NULL;
    uint64_t committed = 0u;
    uint32_t i;
    uint64_t ord;
    uint32_t drained = 0u;
    slc_cq_event_t evs[4];
    uint32_t flags = 0u;
    uint64_t active = 99u;

    C99_19_CHECK(slc_cq_options_init(&cq_opts, sizeof(cq_opts)) == SLC_OK);
    C99_19_CHECK(slc_cq_create(&cq_opts, &cq) == SLC_OK);

    C99_19_CHECK(slc_committer_options_init(&copts, sizeof(copts)) == SLC_OK);
    copts.total_items = 0u;
    copts.max_reorder_window = 4u;
    copts.drain_mode = SLC_COMMITTER_DRAIN_MANUAL_PULL;
    copts.sink_fn = c99_sink64;
    copts.sink_ctx = &committed;
    copts.max_window_watches = 4096u;
    C99_19_CHECK(slc_committer_create_ex(eng, &copts, &comm) == SLC_OK);

    /* Arm all 4096 slots at target=9999, then cancel 0..4094 leaving only slot 4095 active */
    for (i = 0u; i < 4096u; ++i) {
        C99_19_CHECK(slc_cq_node_init(&g_c99_watch_nodes[i], sizeof(g_c99_watch_nodes[i])) == SLC_OK);
        C99_19_CHECK(slc_committer_watch_window_ex(
            comm, 9999u, cq, &g_c99_watch_nodes[i], NULL, (uint64_t)(i + 1u),
            &g_c99_watch_tokens[i]) == SLC_PENDING);
        C99_19_CHECK(g_c99_watch_tokens[i] != 0u);
    }
    for (i = 0u; i < 4095u; ++i) {
        bool cancelled = false;
        C99_19_CHECK(slc_committer_cancel_window_watch(comm, g_c99_watch_tokens[i], &cancelled) == SLC_OK);
        C99_19_CHECK(cancelled == true);
    }

    /* Commit & drain 10,000 ordinals; slot 4095 must fire exactly when 9999 enters window */
    for (ord = 0u; ord < 10000u; ++ord) {
        C99_19_CHECK(slc_committer_try_submit(comm, ord, NULL) == SLC_OK);
        C99_19_CHECK(slc_committer_drain_ready(comm, 1u, &drained) == SLC_OK);
        C99_19_CHECK(drained == 1u);
    }
    C99_19_CHECK(committed == 10000u);

    C99_19_CHECK(slc_cq_drain(cq, evs, 4u, &flags) == 1u);
    C99_19_CHECK(evs[0].kind == SLC_CQ_EVENT_COMMITTER_WINDOW);
    C99_19_CHECK(evs[0].op_ec == SLC_OK);
    C99_19_CHECK(evs[0].user_tag == 4096u);

    C99_19_CHECK(slc_committer_finish(comm, 10000u) == SLC_OK);
    C99_19_CHECK(slc_committer_destroy(comm) == SLC_OK);
    C99_19_CHECK(slc_cq_close_and_quiesce(cq, &active) == SLC_OK);
    C99_19_CHECK(active == 0u);
    C99_19_CHECK(slc_cq_destroy(cq) == SLC_OK);
}

static void c99_closing_timer_cb(void* ctx, slc_err_t ec, uint64_t tag) {
    slc_err_t* out_ec = (slc_err_t*)ctx;
    (void)tag;
    *out_ec = ec;
}

static void test_lockfree_track_and_timer_quiesce_c99(void) {
    slc_engine_options_t eopts;
    slc_engine_t eng = NULL;
    slc_op_storage_t tst;
    slc_op_t top = NULL;
    slc_err_t timer_ec = SLC_OK;

    C99_19_CHECK(slc_engine_options_init(&eopts, sizeof(eopts)) == SLC_OK);
    eopts.compute_threads = 1u;
    C99_19_CHECK(slc_engine_create(&eopts, &eng) == SLC_OK);

    /* Lock-free track_op_begin/clone/end + timer_arm_op vs closing & destroy(0) */
    C99_19_CHECK(slc_engine_track_op_clone(eng) == SLC_ERR_INVALID_ARG);
    C99_19_CHECK(slc_engine_track_op_begin(eng) == SLC_OK);
    C99_19_CHECK(slc_engine_track_op_clone(eng) == SLC_OK);
    C99_19_CHECK(slc_timer_arm_op(eng, 60000u, SLC_TIMER_ARM_RELATIVE_MS, NULL,
                                  &tst, c99_closing_timer_cb, &timer_ec, &top) == SLC_PENDING);

    /* Zero-timeout destroy broadcasts closing (retiring pending timer_op with SLC_ERR_ENGINE_CLOSING),
     * sets ClosingBit, and returns SLC_ERR_BUSY while tracked_ops > 0. */
    C99_19_CHECK(slc_engine_destroy(eng, 0u) == SLC_ERR_BUSY);
    C99_19_CHECK(timer_ec == SLC_ERR_ENGINE_CLOSING);
    C99_19_CHECK(slc_engine_track_op_begin(eng) == SLC_ERR_ENGINE_CLOSING);
    C99_19_CHECK(slc_timer_arm_op(eng, 60000u, SLC_TIMER_ARM_RELATIVE_MS, NULL,
                                  &tst, c99_closing_timer_cb, &timer_ec, &top) == SLC_ERR_ENGINE_CLOSING);
    /* Clone while count > 0 still succeeds during closing */
    C99_19_CHECK(slc_engine_track_op_clone(eng) == SLC_OK);
    C99_19_CHECK(slc_engine_track_op_end(eng) == SLC_OK);
    C99_19_CHECK(slc_engine_track_op_end(eng) == SLC_OK);
    C99_19_CHECK(slc_engine_track_op_end(eng) == SLC_OK);
    /* After count drops to 0 while closing, clone returns SLC_ERR_ENGINE_CLOSING */
    C99_19_CHECK(slc_engine_track_op_clone(eng) == SLC_ERR_ENGINE_CLOSING);

    /* All Phase 1 counts are now 0 -> destroy succeeds cleanly */
    C99_19_CHECK(slc_engine_destroy(eng, 5000u) == SLC_OK);
}

int main(void) {
    slc_engine_options_t eopts;
    slc_engine_t eng = NULL;

    C99_19_CHECK(slc_abi_version() == SLC_ABI_VERSION_1_10);
    C99_19_CHECK(strcmp(SLC_VERSION_STRING, "1.4.0") == 0);

    C99_19_CHECK(slc_engine_options_init(&eopts, sizeof(eopts)) == SLC_OK);
    eopts.compute_threads = 2u;
    C99_19_CHECK(slc_engine_create(&eopts, &eng) == SLC_OK);

    test_committer_multislot_watch_and_batch(eng);
    test_cq_close_and_quiesce();
    test_max_cancel_groups(eng);
    test_engine_post_batch(eng);
    test_committer_4096_high_slot_c99(eng);

    C99_19_CHECK(slc_engine_request_close(eng) == SLC_OK);
    C99_19_CHECK(slc_engine_destroy(eng, 5000u) == SLC_OK);

    test_lockfree_track_and_timer_quiesce_c99();

    printf("test_v110_c99_sluice_1_9 PASSED\n");
    return 0;
}
