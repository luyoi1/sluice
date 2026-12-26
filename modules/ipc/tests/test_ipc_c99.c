/*
 * Pure C99 (-std=c99 -Wall -Wextra -Werror) ABI & contract test for libsluice_ipc 1.2.
 * Exercises all 41 exported slc_ipc_* symbols (29 v1.0 + 10 v1.1 slab + 2 v1.2 owner_id)
 * with zero heap allocation on the hot path.
 */

#include <sluice/ipc/ipc_c.h>

#include <stdbool.h>
#include <stddef.h>
#include <stdint.h>
#include <stdio.h>
#include <stdlib.h>
#include <string.h>

#if !defined(_WIN32)
#  include <unistd.h>
#endif

static void check_true(bool cond, const char* msg, int line) {
    if (!cond) {
        fprintf(stderr, "test_ipc_c99 FAILED at line %d: %s\n", line, msg);
        fflush(stderr);
        abort();
    }
}

#define CHECK(expr) check_true((expr), #expr, __LINE__)

int main(void) {
    /* 1. Metadata (2 symbols) */
    CHECK(slc_ipc_abi_version() == SLC_IPC_ABI_VERSION_1_2);
    CHECK(sizeof(slc_ipc_buf_desc_t) == 24u);
    CHECK(slc_ipc_required_bytes(0u) == 0u);
    CHECK(slc_ipc_required_bytes(63u) == 0u);
    CHECK(slc_ipc_required_bytes(4096u) == 4096u + 256u);

    /* 2. Region lifecycle (8 symbols) */
    const uint64_t cap = 4096u;
    const size_t req_bytes = (size_t)slc_ipc_required_bytes(cap);
    slc_ipc_region_t reg = NULL;
    CHECK(slc_ipc_region_create_anonymous(req_bytes, "slc_c99_test", &reg) == SLC_OK);
    CHECK(reg != NULL);
    CHECK(slc_ipc_region_data(reg) != NULL);
    CHECK(slc_ipc_region_size(reg) >= req_bytes);

    int native_fd = slc_ipc_region_native_fd(reg);
#if !defined(_WIN32)
    CHECK(native_fd >= 0);
    slc_ipc_region_t reg_alias = NULL;
    CHECK(slc_ipc_region_from_fd(native_fd, req_bytes, false, &reg_alias) == SLC_OK);
    CHECK(reg_alias != NULL);
    CHECK(slc_ipc_region_data(reg_alias) != NULL);
    slc_ipc_region_destroy(reg_alias);
#else
    (void)native_fd;
    slc_ipc_region_t reg_bad = NULL;
    CHECK(slc_ipc_region_from_fd(-1, req_bytes, false, &reg_bad) == SLC_ERR_INVALID_ARG);
#endif

    /* Named region open + unlink */
    {
        char shm_name[64];
#if !defined(_WIN32)
        snprintf(shm_name, sizeof(shm_name), "/slc_c99_%ld", (long)getpid());
#else
        snprintf(shm_name, sizeof(shm_name), "/slc_c99_win");
#endif
        (void)slc_ipc_region_unlink_named(shm_name);
        slc_ipc_region_t named_reg = NULL;
        CHECK(slc_ipc_region_open_named(
                  shm_name, req_bytes, SLC_IPC_SHM_CREATE_EXCL, &named_reg) == SLC_OK);
        CHECK(named_reg != NULL);
        slc_ipc_region_destroy(named_reg);
        CHECK(slc_ipc_region_unlink_named(shm_name) == SLC_OK);
    }

    /* 3. Ring init/attach + ABI struct_size negotiation (5 symbols) */
    slc_ipc_config_t cfg;
    memset(&cfg, 0, sizeof(cfg));
    cfg.struct_size = (uint32_t)(sizeof(cfg) - 4u);
    cfg.flags = SLC_IPC_FLAG_SHARED_FUTEX | SLC_IPC_FLAG_PEER_LIVENESS;
    cfg.data_capacity = cap;

    slc_ipc_ring_t prod = NULL;
    CHECK(slc_ipc_ring_init(slc_ipc_region_data(reg), slc_ipc_region_size(reg), &cfg, &prod) ==
          SLC_ERR_ABI_MISMATCH);
    CHECK(prod == NULL);

    /* Reject unknown high flag bit */
    cfg.struct_size = (uint32_t)sizeof(cfg);
    cfg.flags = (1u << 31);
    CHECK(slc_ipc_ring_init(slc_ipc_region_data(reg), slc_ipc_region_size(reg), &cfg, &prod) ==
          SLC_ERR_INVALID_ARG);

    cfg.flags = SLC_IPC_FLAG_SHARED_FUTEX | SLC_IPC_FLAG_PEER_LIVENESS;
    CHECK(slc_ipc_ring_init(slc_ipc_region_data(reg), slc_ipc_region_size(reg), &cfg, &prod) ==
          SLC_OK);
    CHECK(prod != NULL);
    CHECK(slc_ipc_ring_capacity(prod) == cap);
    CHECK(slc_ipc_ring_max_payload_bytes(prod) == (cap / 2u) - 8u);

    slc_ipc_ring_t cons = NULL;
    CHECK(slc_ipc_ring_attach(slc_ipc_region_data(reg), slc_ipc_region_size(reg), &cons) == SLC_OK);
    CHECK(cons != NULL);
    CHECK(slc_ipc_ring_capacity(cons) == cap);

    /* 4. Hot-path zero-alloc data plane (4 symbols) */
    const char msg[] = "hello-sluice-ipc-c99";
    const uint32_t msg_len = (uint32_t)(sizeof(msg) - 1u);

    slc_ipc_reservation_t res;
    memset(&res, 0, sizeof(res));
    CHECK(slc_ipc_ring_try_reserve(prod, msg_len, 0xA0u, &res) == SLC_OK);
    CHECK(res.active == 1u);
    CHECK(res.payload != NULL);
    CHECK(res.payload_len == msg_len);
    memcpy(res.payload, msg, msg_len);
    CHECK(slc_ipc_ring_commit(prod, &res) == SLC_OK);
    CHECK(res.active == 0u);
    /* Double-commit must fail cleanly */
    CHECK(slc_ipc_ring_commit(prod, &res) == SLC_ERR_INVALID_ARG);

    CHECK(slc_ipc_ring_wait_readable(cons, 0u) == SLC_OK);
    CHECK(slc_ipc_ring_wait_writable(prod, 64u, 0u) == SLC_OK);

    slc_ipc_frame_view_t fv;
    memset(&fv, 0, sizeof(fv));
    CHECK(slc_ipc_ring_try_peek(cons, &fv) == SLC_OK);
    CHECK(fv.active == 1u);
    CHECK(fv.payload_len == msg_len);
    CHECK(fv.user_flags == 0xA0u);
    CHECK(memcmp(fv.payload, msg, msg_len) == 0);
    CHECK(slc_ipc_ring_consume(cons, &fv) == SLC_OK);
    CHECK(fv.active == 0u);
    CHECK(slc_ipc_ring_try_peek(cons, &fv) == SLC_ERR_BUSY);

    /* 5. Wake fds, liveness, stats, close, and reset_epoch (10 symbols) */
    CHECK(slc_ipc_ring_set_wake_fds(prod, -1, -1) == SLC_OK);
    CHECK(slc_ipc_ring_register_peer(prod, SLC_IPC_ROLE_PRODUCER, 12345u) == SLC_OK);
    CHECK(slc_ipc_ring_register_peer(cons, SLC_IPC_ROLE_CONSUMER, 67890u) == SLC_OK);
    CHECK(slc_ipc_ring_touch_heartbeat(prod, SLC_IPC_ROLE_PRODUCER, 1000000ULL) == SLC_OK);
    CHECK(slc_ipc_ring_touch_heartbeat(cons, SLC_IPC_ROLE_CONSUMER, 2000000ULL) == SLC_OK);

    slc_ipc_stats_t st;
    memset(&st, 0, sizeof(st));
    CHECK(slc_ipc_ring_stats(prod, &st) == SLC_ERR_ABI_MISMATCH);
    st.struct_size = (uint32_t)sizeof(st);
    CHECK(slc_ipc_ring_stats(prod, &st) == SLC_OK);
    CHECK(st.data_capacity == cap);
    CHECK(st.frames_committed == 1u);
    CHECK(st.frames_consumed == 1u);
    CHECK(st.epoch == 1u);
    CHECK(st.reset_gen == 0u);
    CHECK(st.producer_pid == 12345u);
    CHECK(st.consumer_pid == 67890u);
    CHECK(st.producer_heartbeat_ns == 1000000ULL);
    CHECK(st.consumer_heartbeat_ns == 2000000ULL);
    CHECK((st.liveness_flags & SLC_IPC_LIVENESS_PRODUCER_REGISTERED) != 0u);
    CHECK((st.liveness_flags & SLC_IPC_LIVENESS_CONSUMER_REGISTERED) != 0u);

    CHECK(slc_ipc_ring_mark_peer_dead(prod, SLC_IPC_ROLE_PRODUCER) == SLC_OK);
    CHECK(slc_ipc_ring_try_peek(cons, &fv) == SLC_ERR_ENGINE_CLOSING);
    CHECK(slc_ipc_ring_close_consumer(cons) == SLC_OK);
    CHECK(slc_ipc_ring_close_producer(prod) == SLC_OK);

    CHECK(slc_ipc_ring_reset_epoch(prod) == SLC_OK);
    st.struct_size = (uint32_t)sizeof(st);
    CHECK(slc_ipc_ring_stats(prod, &st) == SLC_OK);
    CHECK(st.epoch == 2u);
    CHECK(st.reset_gen == 1u);
    CHECK(st.producer_pid == 0u);
    CHECK(st.consumer_pid == 0u);
    CHECK(st.liveness_flags == 0u);
    CHECK(st.producer_closed == 0u);
    CHECK(st.consumer_closed == 0u);

    slc_ipc_ring_destroy(cons);
    slc_ipc_ring_destroy(prod);
    slc_ipc_region_destroy(reg);

    /* 6. SLUICE_IPC_1.1 ShmSlabPool (10 new symbols -> 39 total) */
    {
        const uint32_t slot_bytes = 4096u;
        const uint32_t slot_count = 4u;
        CHECK(slc_ipc_slab_required_bytes(32u, slot_count) == 0u);
        CHECK(slc_ipc_slab_required_bytes(slot_bytes, 0u) == 0u);
        const uint64_t slab_req = slc_ipc_slab_required_bytes(slot_bytes, slot_count);
        CHECK(slab_req >= 256u + (uint64_t)slot_bytes * (uint64_t)slot_count);

        slc_ipc_region_t slab_reg = NULL;
        CHECK(slc_ipc_region_create_anonymous((size_t)slab_req, "slc_c99_slab", &slab_reg) == SLC_OK);
        CHECK(slab_reg != NULL);

        slc_ipc_slab_config_t scfg;
        memset(&scfg, 0, sizeof(scfg));
        scfg.struct_size = (uint32_t)(sizeof(scfg) - 4u);
        scfg.pool_id = 7u;
        scfg.slot_bytes = slot_bytes;
        scfg.slot_count = slot_count;
        slc_ipc_slab_t slab_p = NULL;
        CHECK(slc_ipc_slab_init(
                  slc_ipc_region_data(slab_reg), slc_ipc_region_size(slab_reg), &scfg, &slab_p) ==
              SLC_ERR_ABI_MISMATCH);
        CHECK(slab_p == NULL);

        scfg.struct_size = (uint32_t)sizeof(scfg);
        CHECK(slc_ipc_slab_init(
                  slc_ipc_region_data(slab_reg), slc_ipc_region_size(slab_reg), &scfg, &slab_p) ==
              SLC_OK);
        CHECK(slab_p != NULL);

        slc_ipc_slab_t slab_c = NULL;
        CHECK(slc_ipc_slab_attach(
                  slc_ipc_region_data(slab_reg), slc_ipc_region_size(slab_reg), &slab_c) == SLC_OK);
        CHECK(slab_c != NULL);

        slc_ipc_buf_desc_t desc;
        void* wptr = NULL;
        CHECK(slc_ipc_slab_try_alloc(
                  slab_p,
                  SLC_IPC_ROLE_PRODUCER,
                  1024u,
                  SLC_IPC_BUF_FLAG_DLPACK_TENSOR,
                  &desc,
                  &wptr) == SLC_OK);
        CHECK(wptr != NULL);
        CHECK(desc.pool_id == 7u);
        CHECK(desc.generation != 0u);
        CHECK(desc.length == 1024u);
        memset(wptr, 0x5A, 1024u);

        void* rptr = NULL;
        CHECK(slc_ipc_slab_resolve(slab_c, &desc, &rptr) == SLC_OK);
        CHECK(rptr != NULL);
        CHECK(((const unsigned char*)rptr)[0] == 0x5Au);
        CHECK(((const unsigned char*)rptr)[1023] == 0x5Au);

        /* Multi-ref retain -> release -> release -> stale ABA reject */
        CHECK(slc_ipc_slab_retain(slab_c, &desc) == SLC_OK);
        CHECK(slc_ipc_slab_release(slab_p, &desc) == SLC_OK);
        CHECK(slc_ipc_slab_resolve(slab_c, &desc, &rptr) == SLC_OK);
        CHECK(slc_ipc_slab_release(slab_c, &desc) == SLC_OK);
        CHECK(slc_ipc_slab_resolve(slab_c, &desc, &rptr) == SLC_ERR_INVALID_ARG);

        /* Allocate 2 slots owned by consumer and reclaim them as dead peer */
        slc_ipc_buf_desc_t d1, d2;
        void* p1 = NULL;
        void* p2 = NULL;
        CHECK(slc_ipc_slab_try_alloc(slab_c, SLC_IPC_ROLE_CONSUMER, 512u, 0u, &d1, &p1) == SLC_OK);
        CHECK(slc_ipc_slab_try_alloc(slab_c, SLC_IPC_ROLE_CONSUMER, 512u, 0u, &d2, &p2) == SLC_OK);
        uint32_t reclaimed = 0u;
        CHECK(slc_ipc_slab_reclaim_dead_peer(slab_p, SLC_IPC_ROLE_CONSUMER, &reclaimed) == SLC_OK);
        CHECK(reclaimed == 2u);
        CHECK(slc_ipc_slab_resolve(slab_p, &d1, &rptr) == SLC_ERR_INVALID_ARG);

        slc_ipc_slab_stats_t sst;
        memset(&sst, 0, sizeof(sst));
        CHECK(slc_ipc_slab_stats(slab_p, &sst) == SLC_ERR_ABI_MISMATCH);
        sst.struct_size = (uint32_t)sizeof(sst);
        CHECK(slc_ipc_slab_stats(slab_p, &sst) == SLC_OK);
        CHECK(sst.pool_id == 7u);
        CHECK(sst.slot_bytes == slot_bytes);
        CHECK(sst.slot_count == slot_count);
        CHECK(sst.active_slots == 0u);
        CHECK(sst.alloc_count == 3u);
        CHECK(sst.release_count == 1u);
        CHECK(sst.reclaim_count == 2u);

        /* 7. SLUICE_IPC_1.2 per-worker owner_id isolation (2 new symbols -> 41 total) */
        {
            slc_ipc_buf_desc_t bad_desc;
            void* bad_ptr = (void*)0x1;
            memset(&bad_desc, 0xFF, sizeof(bad_desc));
            CHECK(slc_ipc_slab_try_alloc_owned(NULL, 42u, 64u, 0u, &bad_desc, &bad_ptr) ==
                  SLC_ERR_INVALID_ARG);
            CHECK(bad_desc.pool_id == 0u && bad_desc.generation == 0u);
            CHECK(bad_ptr == NULL);
            CHECK(slc_ipc_slab_try_alloc_owned(slab_p, 42u, 64u, 0u, NULL, &bad_ptr) ==
                  SLC_ERR_INVALID_ARG);
            CHECK(slc_ipc_slab_reclaim_owner(NULL, 42u, &reclaimed) == SLC_ERR_INVALID_ARG);

            /* Allocate 4 slots with distinct 8-bit owner_ids: 0, 1, 42, 255 */
            const uint8_t owners[4] = {0u, 1u, 42u, 255u};
            slc_ipc_buf_desc_t od[4];
            void* op[4] = {NULL, NULL, NULL, NULL};
            for (int i = 0; i < 4; ++i) {
                CHECK(slc_ipc_slab_try_alloc_owned(
                          slab_p, owners[i], 256u, 0u, &od[i], &op[i]) == SLC_OK);
                CHECK(op[i] != NULL);
                ((unsigned char*)op[i])[0] = owners[i];
            }

            /* Pool is full (4/4) -> busy and clears out_desc/out_ptr */
            bad_desc.pool_id = 999u;
            bad_ptr = (void*)0x1;
            CHECK(slc_ipc_slab_try_alloc_owned(slab_p, 7u, 256u, 0u, &bad_desc, &bad_ptr) ==
                  SLC_ERR_BUSY);
            CHECK(bad_desc.pool_id == 0u && bad_ptr == NULL);

            /* Reclaim owner 42 only -> 1 reclaimed, owners 0/1/255 untouched */
            reclaimed = 99u;
            CHECK(slc_ipc_slab_reclaim_owner(slab_p, 42u, &reclaimed) == SLC_OK);
            CHECK(reclaimed == 1u);
            CHECK(slc_ipc_slab_resolve(slab_c, &od[2], &rptr) == SLC_ERR_INVALID_ARG);
            CHECK(slc_ipc_slab_resolve(slab_c, &od[0], &rptr) == SLC_OK &&
                  ((const unsigned char*)rptr)[0] == 0u);
            CHECK(slc_ipc_slab_resolve(slab_c, &od[1], &rptr) == SLC_OK &&
                  ((const unsigned char*)rptr)[0] == 1u);
            CHECK(slc_ipc_slab_resolve(slab_c, &od[3], &rptr) == SLC_OK &&
                  ((const unsigned char*)rptr)[0] == 255u);

            /* Reclaim owner 255 with NULL out_reclaimed */
            CHECK(slc_ipc_slab_reclaim_owner(slab_p, 255u, NULL) == SLC_OK);
            CHECK(slc_ipc_slab_resolve(slab_c, &od[3], &rptr) == SLC_ERR_INVALID_ARG);
            CHECK(slc_ipc_slab_resolve(slab_c, &od[0], &rptr) == SLC_OK);
            CHECK(slc_ipc_slab_resolve(slab_c, &od[1], &rptr) == SLC_OK);

            /* Reclaim remaining owners 0 and 1 */
            CHECK(slc_ipc_slab_reclaim_owner(slab_p, 0u, &reclaimed) == SLC_OK && reclaimed == 1u);
            CHECK(slc_ipc_slab_reclaim_owner(slab_p, 1u, &reclaimed) == SLC_OK && reclaimed == 1u);

            sst.struct_size = (uint32_t)sizeof(sst);
            CHECK(slc_ipc_slab_stats(slab_p, &sst) == SLC_OK);
            CHECK(sst.active_slots == 0u);
            CHECK(sst.alloc_count == 7u);
            CHECK(sst.reclaim_count == 6u);
        }

        slc_ipc_slab_destroy(slab_c);
        slc_ipc_slab_destroy(slab_p);
        slc_ipc_region_destroy(slab_reg);
    }

    printf("PASS: test_ipc_c99 (all 41 slc_ipc_* symbols verified)\n");
    return 0;
}
