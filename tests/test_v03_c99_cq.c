#if defined(_WIN32)
#  ifndef WIN32_LEAN_AND_MEAN
#    define WIN32_LEAN_AND_MEAN
#  endif
#  include <windows.h>
#else
#  ifndef _POSIX_C_SOURCE
#    define _POSIX_C_SOURCE 200809L
#  endif
#  include <sched.h>
#  include <time.h>
#endif
#include <sluice/sluice_c.h>

#include <stdint.h>
#include <stdio.h>
#include <stdlib.h>
#include <string.h>

static size_t c99_drain_wait(slc_cq_t cq, slc_cq_event_t* evs, size_t max_ev, uint32_t* flags) {
#if defined(_WIN32)
    LARGE_INTEGER freq, t0, now;
    QueryPerformanceFrequency(&freq);
    QueryPerformanceCounter(&t0);
    for (;;) {
        size_t got = slc_cq_drain(cq, evs, max_ev, flags);
        if (got > 0u) {
            return got;
        }
        QueryPerformanceCounter(&now);
        long long elapsed_ms = (freq.QuadPart > 0)
            ? ((long long)(now.QuadPart - t0.QuadPart) * 1000LL) / (long long)freq.QuadPart
            : 5000LL;
        if (elapsed_ms >= 5000LL) {
            return 0u;
        }
        Sleep(0);
    }
#else
    struct timespec t0, now;
    clock_gettime(CLOCK_MONOTONIC, &t0);
    for (;;) {
        size_t got = slc_cq_drain(cq, evs, max_ev, flags);
        if (got > 0u) {
            return got;
        }
        clock_gettime(CLOCK_MONOTONIC, &now);
        long long elapsed_ms = (long long)(now.tv_sec - t0.tv_sec) * 1000LL +
                               (long long)(now.tv_nsec - t0.tv_nsec) / 1000000LL;
        if (elapsed_ms >= 5000LL) {
            return 0u;
        }
        sched_yield();
    }
#endif
}

#define CHECK(cond)                                                               \
    do {                                                                          \
        if (!(cond)) {                                                            \
            fprintf(stderr, "C99 CHECK FAILED at %s:%d: %s\n", __FILE__,          \
                    __LINE__, #cond);                                             \
            abort();                                                              \
        }                                                                         \
    } while (0)

typedef struct c99_wake_state_s {
    int wake_count;
} c99_wake_state_t;

static void c99_wake_cb(void* ctx) {
    c99_wake_state_t* st = (c99_wake_state_t*)ctx;
    st->wake_count += 1;
}

static slc_err_t c99_leaf_ok(uint32_t permit_id, void* permit_ctx, void* leaf_ctx) {
    (void)permit_id;
    (void)permit_ctx;
    if (leaf_ctx != NULL) {
        int* counter = (int*)leaf_ctx;
        *counter += 1;
    }
    return SLC_OK;
}

static slc_err_t c99_sink_ok(uint32_t ordinal, void* artifact, void* sink_ctx) {
    (void)ordinal;
    (void)artifact;
    if (sink_ctx != NULL) {
        int* counter = (int*)sink_ctx;
        *counter += 1;
    }
    return SLC_OK;
}

static void test_cq_node_and_reuse(void) {
    c99_wake_state_t wake_st;
    slc_cq_options_t cq_opts;
    slc_cq_t cq = NULL;
    slc_cq_node_t node;
    slc_cq_event_t evs[4];
    uint32_t flags = 0u;
    unsigned char raw_buf[sizeof(slc_cq_node_t) + 16u];
    slc_cq_node_t* unaligned_node = NULL;
    size_t n = 0u;
    int cycle = 0;

    wake_st.wake_count = 0;

    CHECK(slc_abi_version() == SLC_ABI_VERSION_1_3);
    CHECK(strcmp(slc_err_str(SLC_ERR_OVERLOADED), "SLC_ERR_OVERLOADED") == 0);
    CHECK(strcmp(slc_err_str(SLC_ERR_DEADLINE_EXCEEDED), "SLC_ERR_DEADLINE_EXCEEDED") == 0);

    /* node_init validation: NULL / unaligned -> INVALID_ARG; wrong size -> ABI_MISMATCH */
    CHECK(slc_cq_node_init(NULL, sizeof(slc_cq_node_t)) == SLC_ERR_INVALID_ARG);
    memset(raw_buf, 0, sizeof(raw_buf));
    unaligned_node = (slc_cq_node_t*)(raw_buf + (((uintptr_t)raw_buf % 8u == 0u) ? 1u : 0u));
    if (((uintptr_t)unaligned_node % 8u) == 0u) {
        unaligned_node = (slc_cq_node_t*)(raw_buf + 1u);
    }
    CHECK(slc_cq_node_init(unaligned_node, sizeof(slc_cq_node_t)) == SLC_ERR_INVALID_ARG);
    CHECK(slc_cq_node_init(&node, 0u) == SLC_ERR_ABI_MISMATCH);
    CHECK(slc_cq_node_init(&node, 4u) == SLC_ERR_ABI_MISMATCH);
    CHECK(slc_cq_node_init(&node, sizeof(slc_cq_node_t) - 1u) == SLC_ERR_ABI_MISMATCH);
    CHECK(slc_cq_node_init(&node, sizeof(slc_cq_node_t) + 1u) == SLC_ERR_ABI_MISMATCH);
    CHECK(slc_cq_node_init(&node, sizeof(slc_cq_node_t)) == SLC_OK);

    CHECK(slc_cq_options_init(&cq_opts, sizeof(cq_opts)) == SLC_OK);
    CHECK(cq_opts.struct_size == sizeof(slc_cq_options_t));
    CHECK(cq_opts.abi_version == SLC_ABI_VERSION_1_3);
    cq_opts.wake_fn = c99_wake_cb;
    cq_opts.wake_ctx = &wake_st;

    CHECK(slc_cq_create(&cq_opts, &cq) == SLC_OK);
    CHECK(cq != NULL);

    /* Post, duplicate post -> BUSY, drain, and reuse across multiple cycles */
    for (cycle = 0; cycle < 3; ++cycle) {
        void* expected_ctx = (void*)(uintptr_t)(0x1000u + (uintptr_t)cycle);
        uint64_t expected_tag = (uint64_t)(100u + (uint64_t)cycle);
        CHECK(slc_cq_post(cq, &node, expected_ctx, expected_tag, SLC_OK) == SLC_OK);
        CHECK(slc_cq_post(cq, &node, expected_ctx, expected_tag, SLC_OK) == SLC_ERR_BUSY);

        /* Cannot destroy while event is undrained */
        CHECK(slc_cq_destroy(cq) == SLC_ERR_BUSY);

        n = slc_cq_drain(cq, evs, 4u, &flags);
        CHECK(n == 1u);
        CHECK(flags == 0u);
        CHECK(evs[0].kind == SLC_CQ_EVENT_USER_NODE);
        CHECK(evs[0].op_ec == SLC_OK);
        CHECK(evs[0].leaf_rc == SLC_OK);
        CHECK(evs[0].lease == 0u);
        CHECK(evs[0].user_ctx == expected_ctx);
        CHECK(evs[0].user_tag == expected_tag);
    }

    CHECK(wake_st.wake_count >= 3);

    /* Idle node may also be re-initialized cleanly */
    CHECK(slc_cq_node_init(&node, sizeof(node)) == SLC_OK);

    CHECK(slc_cq_close(cq) == SLC_OK);
    CHECK(slc_cq_post(cq, &node, NULL, 1u, SLC_OK) == SLC_ERR_ENGINE_CLOSING);
    CHECK(slc_cq_destroy(cq) == SLC_OK);
}

static void test_c99_gate_lane_ex_and_latency(void) {
    slc_engine_options_t eng_opts;
    slc_engine_t eng = NULL;
    slc_cq_t cq = NULL;
    slc_gate_options_t gate_opts;
    slc_gate_t gate = NULL;
    slc_lane_options_t lane_opts;
    slc_lane_t lane = NULL;
    slc_group_t grp = NULL;
    slc_committer_t comm = NULL;
    slc_op_attrs_t attrs;
    slc_op_storage_t op_storage;
    slc_op_t op = NULL;
    slc_lease_token_t lease1 = 0u;
    slc_lease_token_t lease2 = 0u;
    slc_err_t leaf_rc = SLC_ERR_INTERNAL;
    slc_cq_event_t evs[8];
    uint32_t flags = 0u;
    size_t n = 0u;
    slc_latency_hist_t wait_hist;
    slc_latency_hist_t exec_hist;
    slc_gate_stats_t gstats;
    slc_lane_stats_t lstats;
    slc_cq_node_t grp_node;
    slc_cq_node_t comm_node;
    int leaf_runs = 0;
    int sink_runs = 0;

    CHECK(slc_engine_options_init(&eng_opts, sizeof(eng_opts)) == SLC_OK);
    eng_opts.compute_threads = 2u;
    CHECK(slc_engine_create(&eng_opts, &eng) == SLC_OK);
    CHECK(slc_cq_create(NULL, &cq) == SLC_OK);

    /* Gate create_ex with latency histogram enabled */
    CHECK(slc_gate_options_init(&gate_opts, sizeof(gate_opts)) == SLC_OK);
    gate_opts.total_bytes = 100;
    gate_opts.fast_reserve_bytes = 20;
    gate_opts.clamp_oversized = 1u;
    gate_opts.max_waiters_total = 4u;
    gate_opts.max_waiters_slow = 2u;
    gate_opts.deadline_mode = SLC_DEADLINE_MODE_LAZY;
    gate_opts.max_queued_bytes = 500;
    gate_opts.flags = SLC_FLAG_LATENCY_HIST;
    CHECK(slc_gate_create_ex(eng, &gate_opts, &gate) == SLC_OK);

    /* Occupy full gate, then enqueue one async_ex targeting CQ */
    CHECK(slc_gate_acquire_sync(gate, NULL, 0u, SLC_LANE_FAST, 100, &lease1) == SLC_OK);
    CHECK(lease1 != 0u);

    CHECK(slc_op_attrs_init(&attrs, sizeof(attrs)) == SLC_OK);
    CHECK(attrs.priority_key == SLC_LANE_PRIO_DEFAULT);
    attrs.cq_or_null = cq;
    attrs.user_tag = 0xCAFEu;

    CHECK(slc_gate_acquire_async_ex(gate, NULL, 1u, SLC_LANE_FAST, 50, &attrs,
                                    &op_storage, NULL, (void*)(uintptr_t)0xBEEFu,
                                    &lease2, &op) == SLC_PENDING);
    CHECK(lease2 == 0u);
    CHECK(op != NULL);

    CHECK(slc_gate_release(gate, lease1) == SLC_OK);

    n = 0u;
    for (int iter = 0; iter < 100000 && n == 0u; ++iter) {
        n = slc_cq_drain(cq, evs, 8u, &flags);
    }
    CHECK(n == 1u);
    CHECK(evs[0].kind == SLC_CQ_EVENT_GATE);
    CHECK(evs[0].op_ec == SLC_OK);
    CHECK(evs[0].lease != 0u);
    CHECK(evs[0].user_ctx == (void*)(uintptr_t)0xBEEFu);
    CHECK(evs[0].user_tag == 0xCAFEu);
    CHECK(slc_gate_release(gate, evs[0].lease) == SLC_OK);

    memset(&wait_hist, 0, sizeof(wait_hist));
    wait_hist.struct_size = (uint32_t)sizeof(wait_hist);
    wait_hist.abi_version = SLC_LATENCY_HIST_ABI_VERSION;
    CHECK(slc_gate_get_latency(gate, &wait_hist) == SLC_OK);
    CHECK(wait_hist.abi_version == SLC_LATENCY_HIST_ABI_VERSION);
    CHECK(wait_hist.total_samples >= 2u);

    memset(&gstats, 0, sizeof(gstats));
    gstats.struct_size = (uint32_t)sizeof(gstats);
    gstats.abi_version = SLC_GATE_STATS_ABI_VERSION;
    CHECK(slc_gate_get_stats(gate, &gstats) == SLC_OK);
    CHECK(gstats.abi_version == SLC_GATE_STATS_ABI_VERSION);
    CHECK(gstats.total_grants == 2u);

    /* Lane create_ex with latency histogram enabled */
    CHECK(slc_lane_options_init(&lane_opts, sizeof(lane_opts)) == SLC_OK);
    lane_opts.capacity_k = 1u;
    lane_opts.fast_reserve_k = 0u;
    lane_opts.max_waiters_total = 4u;
    lane_opts.max_waiters_slow = 2u;
    lane_opts.deadline_mode = SLC_DEADLINE_MODE_LAZY;
    lane_opts.flags = SLC_FLAG_LATENCY_HIST;
    CHECK(slc_lane_create_ex(eng, &lane_opts, &lane) == SLC_OK);

    /* Fast-path lane_run_async_ex returns SLC_OK immediately */
    CHECK(slc_lane_run_async_ex(lane, NULL, 0u, SLC_LANE_FAST, &attrs, &op_storage,
                                c99_leaf_ok, &leaf_runs, NULL, (void*)(uintptr_t)0x1234u,
                                &leaf_rc, &op) == SLC_OK);
    CHECK(leaf_rc == SLC_OK);
    CHECK(op == NULL);
    CHECK(leaf_runs == 1);

    memset(&wait_hist, 0, sizeof(wait_hist));
    wait_hist.struct_size = (uint32_t)sizeof(wait_hist);
    wait_hist.abi_version = SLC_LATENCY_HIST_ABI_VERSION;
    memset(&exec_hist, 0, sizeof(exec_hist));
    exec_hist.struct_size = (uint32_t)sizeof(exec_hist);
    exec_hist.abi_version = SLC_LATENCY_HIST_ABI_VERSION;
    CHECK(slc_lane_get_latency(lane, &wait_hist, &exec_hist) == SLC_OK);
    CHECK(wait_hist.total_samples == 1u);
    CHECK(exec_hist.total_samples == 1u);

    memset(&lstats, 0, sizeof(lstats));
    lstats.struct_size = (uint32_t)sizeof(lstats);
    lstats.abi_version = SLC_LANE_STATS_ABI_VERSION;
    CHECK(slc_lane_get_stats(lane, &lstats) == SLC_OK);
    CHECK(lstats.abi_version == SLC_LANE_STATS_ABI_VERSION);
    CHECK(lstats.total_runs == 1u);

    /* Group & Committer non-blocking CQ notifications in C99 */
    CHECK(slc_cq_node_init(&grp_node, sizeof(grp_node)) == SLC_OK);
    CHECK(slc_cq_node_init(&comm_node, sizeof(comm_node)) == SLC_OK);

    CHECK(slc_group_create(eng, SLC_LANE_FAST, 0u, &grp) == SLC_OK);
    CHECK(slc_group_notify_on_drained(grp, cq, &grp_node, (void*)(uintptr_t)0x77u, 77u) == SLC_OK);
    CHECK(slc_group_seal(grp) == SLC_OK);

    n = c99_drain_wait(cq, evs, 8u, &flags);
    CHECK(n == 1u);
    CHECK(evs[0].kind == SLC_CQ_EVENT_GROUP_DRAINED);
    CHECK(evs[0].op_ec == SLC_OK);
    CHECK(evs[0].user_ctx == (void*)(uintptr_t)0x77u);
    CHECK(evs[0].user_tag == 77u);

    CHECK(slc_committer_create(eng, 1u, 1u, c99_sink_ok, NULL, &sink_runs, &comm) == SLC_OK);
    CHECK(slc_committer_notify_on_done(comm, cq, &comm_node, (void*)(uintptr_t)0x88u, 88u) == SLC_OK);
    CHECK(slc_committer_submit(comm, 0u, NULL) == SLC_OK);
    CHECK(slc_committer_wait_all(comm, NULL, NULL) == SLC_OK);
    CHECK(sink_runs == 1);

    n = c99_drain_wait(cq, evs, 8u, &flags);
    CHECK(n == 1u);
    CHECK(evs[0].kind == SLC_CQ_EVENT_COMMITTER_DONE);
    CHECK(evs[0].op_ec == SLC_OK);
    CHECK(evs[0].user_ctx == (void*)(uintptr_t)0x88u);
    CHECK(evs[0].user_tag == 88u);

    CHECK(slc_committer_destroy(comm) == SLC_OK);
    CHECK(slc_group_destroy(grp) == SLC_OK);
    CHECK(slc_lane_destroy(lane) == SLC_OK);
    CHECK(slc_gate_destroy(gate) == SLC_OK);
    CHECK(slc_cq_close(cq) == SLC_OK);
    CHECK(slc_cq_destroy(cq) == SLC_OK);
    CHECK(slc_engine_destroy(eng, 5000u) == SLC_OK);
}

int main(void) {
    test_cq_node_and_reuse();
    test_c99_gate_lane_ex_and_latency();
    printf("test_v03_c99_cq: ALL PASSED\n");
    return 0;
}
