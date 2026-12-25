/*
 * Pure C99 (-std=c99 -Wall -Wextra -Wpedantic -Werror) frozen v1.2.0 (SLUICE_1.9)
 * compatibility consumer linked against SLUICE_1.10+ libsluice.so.1.
 * Must reference ONLY @SLUICE_1.0..1.9 symbols (ZERO @SLUICE_1.10 creep).
 */

#include <sluice/sluice_c.h>

#include <stdbool.h>
#include <stdint.h>
#include <stdio.h>
#include <stdlib.h>
#include <string.h>

#define V19_COMPAT_CHECK(cond)                                                 \
    do {                                                                       \
        if (!(cond)) {                                                         \
            fprintf(stderr, "test_v130_abi_v19_compat FAILED %s:%d: %s\n",     \
                    __FILE__, __LINE__, #cond);                                \
            abort();                                                           \
        }                                                                      \
    } while (0)

static slc_err_t v19_sink64(uint64_t ord, void* art, void* ctx) {
    uint64_t* next_ord = (uint64_t*)ctx;
    (void)art;
    V19_COMPAT_CHECK(ord == *next_ord);
    (*next_ord)++;
    return SLC_OK;
}

static void v19_batch_work(uint32_t slot_id, void* slot_ws, void* task_ctx) {
    slc_cq_node_t* node = (slc_cq_node_t*)task_ctx;
    (void)slot_id;
    (void)slot_ws;
    (void)node;
}

int main(void) {
    slc_engine_options_t eopts;
    slc_engine_t eng = NULL;
    slc_cq_options_t cq_opts;
    slc_cq_t cq = NULL;
    slc_committer_options_t copts;
    slc_committer_t comm = NULL;
    slc_cq_node_t wnode;
    slc_window_watch_token_t wtok = 0u;
    bool cancelled = false;
    uint64_t committed = 0u;
    uint32_t drained = 0u;
    size_t submitted = 0u;
    uint64_t active = 99u;

    /* Forward ABI compatibility: v1.9 consumer runs on SLUICE_1.10+ */
    V19_COMPAT_CHECK(SLC_ABI_MAJOR(slc_abi_version()) == 1u);
    V19_COMPAT_CHECK(slc_abi_version() >= SLC_ABI_VERSION_1_9);

    V19_COMPAT_CHECK(slc_engine_options_init(&eopts, sizeof(eopts)) == SLC_OK);
    eopts.compute_threads = 1u;
    V19_COMPAT_CHECK(slc_engine_create(&eopts, &eng) == SLC_OK);

    V19_COMPAT_CHECK(slc_cq_options_init(&cq_opts, sizeof(cq_opts)) == SLC_OK);
    V19_COMPAT_CHECK(slc_cq_create(&cq_opts, &cq) == SLC_OK);
    V19_COMPAT_CHECK(slc_cq_node_init(&wnode, sizeof(wnode)) == SLC_OK);

    /* Exercise SLUICE_1.9 Committer watch_window_ex / cancel_window_watch / complete_batch */
    V19_COMPAT_CHECK(slc_committer_options_init(&copts, sizeof(copts)) == SLC_OK);
    V19_COMPAT_CHECK(copts.abi_version == SLC_ABI_VERSION_1_9);
    copts.total_items = 0u;
    copts.max_reorder_window = 2u;
    copts.drain_mode = SLC_COMMITTER_DRAIN_MANUAL_PULL;
    copts.sink_fn = v19_sink64;
    copts.sink_ctx = &committed;
    V19_COMPAT_CHECK(slc_committer_create_ex(eng, &copts, &comm) == SLC_OK);

    V19_COMPAT_CHECK(slc_committer_watch_window_ex(comm, 4u, cq, &wnode, NULL, 77u, &wtok) == SLC_PENDING);
    V19_COMPAT_CHECK(wtok != 0u);
    V19_COMPAT_CHECK(slc_committer_cancel_window_watch(comm, wtok, &cancelled) == SLC_OK);
    V19_COMPAT_CHECK(cancelled == true);

    {
        slc_committer_batch_item_t batch[2];
        batch[0].ordinal = 1u;
        batch[0].artifact = NULL;
        batch[1].ordinal = 0u;
        batch[1].artifact = NULL;
        V19_COMPAT_CHECK(slc_committer_complete_batch(comm, batch, 2u, &submitted) == SLC_OK);
        V19_COMPAT_CHECK(submitted == 2u);
    }
    V19_COMPAT_CHECK(slc_committer_drain_ready(comm, 4u, &drained) == SLC_OK);
    V19_COMPAT_CHECK(drained == 2u && committed == 2u);
    V19_COMPAT_CHECK(slc_committer_finish(comm, 2u) == SLC_OK);
    V19_COMPAT_CHECK(slc_committer_destroy(comm) == SLC_OK);

    /* Exercise SLUICE_1.9 slc_engine_post_batch & slc_cq_close_and_quiesce */
    {
        slc_engine_batch_item_t item;
        memset(&item, 0, sizeof(item));
        item.fn = v19_batch_work;
        item.prio = SLC_PRIO_P1_COMPUTE;
        item.lane_cls = SLC_LANE_FAST;
        V19_COMPAT_CHECK(slc_engine_post_batch(eng, &item, 1u, &submitted) == SLC_OK);
        V19_COMPAT_CHECK(submitted == 1u);
    }
    V19_COMPAT_CHECK(slc_cq_close_and_quiesce(cq, &active) == SLC_OK);
    V19_COMPAT_CHECK(active == 0u);
    V19_COMPAT_CHECK(slc_cq_destroy(cq) == SLC_OK);
    V19_COMPAT_CHECK(slc_engine_destroy(eng, 5000u) == SLC_OK);

    printf("test_v130_abi_v19_compat PASSED (runtime abi=0x%08x)\n", (unsigned)slc_abi_version());
    return 0;
}
