/*
 * Pure C99 (-std=c99 -Wall -Wextra -Wpedantic -Werror) test for SLUICE_1.8
 * OrderedCommitter one-shot producer window-entry watch APIs and SLC_VERSION_* macros.
 */

#include <sluice/sluice_c.h>

#include <stdint.h>
#include <stdio.h>
#include <stdlib.h>
#include <string.h>

typedef char pin_ver_major[(SLC_VERSION_MAJOR == 0u) ? 1 : -1];
typedef char pin_ver_minor[(SLC_VERSION_MINOR == 13u) ? 1 : -1];
typedef char pin_ver_patch[(SLC_VERSION_PATCH == 0u) ? 1 : -1];
typedef char pin_ev_window[(SLC_CQ_EVENT_COMMITTER_WINDOW == 9u) ? 1 : -1];

#define C99_W18_CHECK(cond)                                                     \
    do {                                                                        \
        if (!(cond)) {                                                          \
            fprintf(stderr, "test_v013_c99_window_watch FAILED %s:%d: %s\n",    \
                    __FILE__, __LINE__, #cond);                                 \
            abort();                                                            \
        }                                                                       \
    } while (0)

static slc_err_t c99_sink64(uint64_t ord, void* art, void* ctx) {
    uint64_t* count = (uint64_t*)ctx;
    (void)art;
    C99_W18_CHECK(ord == *count);
    (*count)++;
    return SLC_OK;
}

int main(void) {
    slc_engine_options_t eopts;
    slc_engine_t eng = NULL;
    slc_cq_options_t cq_opts;
    slc_cq_t cq = NULL;
    slc_cq_node_t node;
    slc_cq_event_t ev;
    slc_committer_options_t copts;
    slc_committer_t comm = NULL;
    uint64_t committed = 0u;
    uint32_t drained = 0u;
    uint32_t flags = 0u;
    bool disarmed = false;

    C99_W18_CHECK(slc_abi_version() == SLC_ABI_VERSION_1_8);
    C99_W18_CHECK(strcmp(SLC_VERSION_STRING, "0.13.0") == 0);

    C99_W18_CHECK(slc_engine_options_init(&eopts, sizeof(eopts)) == SLC_OK);
    eopts.compute_threads = 1u;
    C99_W18_CHECK(slc_engine_create(&eopts, &eng) == SLC_OK);

    C99_W18_CHECK(slc_cq_options_init(&cq_opts, sizeof(cq_opts)) == SLC_OK);
    C99_W18_CHECK(slc_cq_create(&cq_opts, &cq) == SLC_OK);
    C99_W18_CHECK(slc_cq_node_init(&node, sizeof(node)) == SLC_OK);

    /* Use MANUAL_PULL for deterministic single-thread C99 contract verification. */
    C99_W18_CHECK(slc_committer_options_init(&copts, sizeof(copts)) == SLC_OK);
    copts.total_items = 0u; /* unbounded */
    copts.max_reorder_window = 2u;
    copts.drain_mode = SLC_COMMITTER_DRAIN_MANUAL_PULL;
    copts.sink_fn = c99_sink64;
    copts.sink_ctx = &committed;
    C99_W18_CHECK(slc_committer_create_ex(eng, &copts, &comm) == SLC_OK);

    /* Argument validation */
    C99_W18_CHECK(slc_committer_watch_window(NULL, 2u, cq, &node, NULL, 1u) == SLC_ERR_INVALID_ARG);
    C99_W18_CHECK(slc_committer_watch_window(comm, UINT64_MAX, cq, &node, NULL, 1u) == SLC_ERR_INVALID_ARG);
    C99_W18_CHECK(slc_committer_disarm_window_watch(NULL, &disarmed) == SLC_ERR_INVALID_ARG);

    /* Target 1 is already within window [0, 2) -> SLC_OK immediately, 0 CQ events */
    C99_W18_CHECK(slc_committer_watch_window(comm, 1u, cq, &node, NULL, 10u) == SLC_OK);
    C99_W18_CHECK(slc_cq_drain(cq, &ev, 1u, &flags) == 0u);

    /* Submit 1 and 0, then target 2 is out of window [0, 2) -> BUSY, watch returns SLC_PENDING */
    C99_W18_CHECK(slc_committer_try_submit(comm, 1u, NULL) == SLC_OK);
    C99_W18_CHECK(slc_committer_try_submit(comm, 0u, NULL) == SLC_OK);
    C99_W18_CHECK(slc_committer_try_submit(comm, 2u, NULL) == SLC_ERR_BUSY);
    C99_W18_CHECK(slc_committer_watch_window(comm, 2u, cq, &node, (void*)0x1234, 42u) == SLC_PENDING);

    /* Duplicate watch rejected with SLC_ERR_BUSY */
    {
        slc_cq_node_t node2;
        C99_W18_CHECK(slc_cq_node_init(&node2, sizeof(node2)) == SLC_OK);
        C99_W18_CHECK(slc_committer_watch_window(comm, 3u, cq, &node2, NULL, 99u) == SLC_ERR_BUSY);
    }

    /* Drain 1 item (ord 0 -> frontier becomes 1) -> watch fires immediately! */
    C99_W18_CHECK(slc_committer_drain_ready(comm, 1u, &drained) == SLC_OK);
    C99_W18_CHECK(drained == 1u && committed == 1u);
    C99_W18_CHECK(slc_cq_drain(cq, &ev, 1u, &flags) == 1u);
    C99_W18_CHECK(ev.kind == SLC_CQ_EVENT_COMMITTER_WINDOW);
    C99_W18_CHECK(ev.op_ec == SLC_OK);
    C99_W18_CHECK(ev.user_ctx == (void*)0x1234);
    C99_W18_CHECK(ev.user_tag == 42u);

    /* Disarm after fire reports disarmed == false */
    disarmed = true;
    C99_W18_CHECK(slc_committer_disarm_window_watch(comm, &disarmed) == SLC_OK);
    C99_W18_CHECK(!disarmed);

    /* Submit 2 succeeds now, then arm watch for 5 and disarm cleanly */
    C99_W18_CHECK(slc_committer_try_submit(comm, 2u, NULL) == SLC_OK);
    C99_W18_CHECK(slc_committer_watch_window(comm, 5u, cq, &node, NULL, 55u) == SLC_PENDING);
    C99_W18_CHECK(slc_committer_disarm_window_watch(comm, &disarmed) == SLC_OK);
    C99_W18_CHECK(disarmed);
    C99_W18_CHECK(slc_cq_drain(cq, &ev, 1u, &flags) == 0u);

    /* Re-arm same retired node for 5, then finish(3) excludes 5 -> SLC_ERR_INVALID_ARG event */
    C99_W18_CHECK(slc_committer_watch_window(comm, 5u, cq, &node, NULL, 66u) == SLC_PENDING);
    C99_W18_CHECK(slc_committer_finish(comm, 3u) == SLC_OK);
    C99_W18_CHECK(slc_cq_drain(cq, &ev, 1u, &flags) == 1u);
    C99_W18_CHECK(ev.kind == SLC_CQ_EVENT_COMMITTER_WINDOW);
    C99_W18_CHECK(ev.op_ec == SLC_ERR_INVALID_ARG);
    C99_W18_CHECK(ev.user_tag == 66u);

    C99_W18_CHECK(slc_committer_drain_ready(comm, 4u, &drained) == SLC_OK);
    C99_W18_CHECK(drained == 2u && committed == 3u);
    C99_W18_CHECK(slc_committer_destroy(comm) == SLC_OK);
    C99_W18_CHECK(slc_cq_close(cq) == SLC_OK);
    C99_W18_CHECK(slc_cq_destroy(cq) == SLC_OK);
    C99_W18_CHECK(slc_engine_destroy(eng, 2000u) == SLC_OK);

    printf("test_v013_c99_window_watch PASSED\n");
    return 0;
}
