/*
 * Pure C99 (-std=c99 -Wall -Wextra -Werror) ABI & contract test for libsluice_ipc.
 * Exercises all 29 exported slc_ipc_* symbols with zero heap allocation on the hot path.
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
    CHECK(slc_ipc_abi_version() == SLC_IPC_ABI_VERSION_1_0);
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

    printf("PASS: test_ipc_c99 (all 29 slc_ipc_* symbols verified)\n");
    return 0;
}
