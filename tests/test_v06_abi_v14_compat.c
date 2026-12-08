/*
 * Frozen SLUICE_1.4 (v0.4.0) header -> SLUICE_1.5 (v0.6.0) DSO compatibility test.
 * Compiled in strict C99 against tests/abi/v1_4/sluice/sluice_c.h (71 symbols,
 * alignof(slc_committer_stats_t) == 4, sizeof == 32B).
 *
 * Covers:
 * - D-M1: uses test-private TEST_ABI_VERSION_1_5 (no v1.5 macro in frozen v1.4 header),
 *         independent 40B partial-prefix probes at BOTH p40_base (0 mod 8) and p40_base+4 (4 mod 8)
 * - D-m1: adjacent 36B (floors to 32B -> 1.1) vs 40B (first complete v1.5 field -> 1.5) probes
 * - D-M12: library-side bytewise (align 1) writeback safety on deterministic 4-mod-8 buffers
 *          (in this frozen v1.4 TU, slc_committer_stats_t has natural 4-byte alignment, so
 *           passing a 4-mod-8 pointer is strictly valid C99 §6.3.2.3p7)
 * - Three-tier Lane stats writeback (56B -> 1.1, 72B -> 1.3) and 56B Group stats (-> 1.1)
 */

#include <sluice/sluice_c.h>

#include <stddef.h>
#include <stdint.h>
#include <stdio.h>
#include <stdlib.h>
#include <string.h>

#define TEST_ABI_VERSION_1_5 UINT32_C(0x00010500)

typedef struct v14_comm_align_probe_s {
    char c;
    slc_committer_stats_t x;
} v14_comm_align_probe_t;
typedef char pin_v14_comm_sz[(sizeof(slc_committer_stats_t) == 32u) ? 1 : -1];
typedef char pin_v14_comm_al[(offsetof(v14_comm_align_probe_t, x) == 4u) ? 1 : -1];
typedef char pin_v14_grp_sz[(sizeof(slc_group_stats_t) == 56u) ? 1 : -1];
typedef char pin_v14_lane_sz[(sizeof(slc_lane_stats_t) == 72u) ? 1 : -1];

#define CHECK(cond)                                                              \
    do {                                                                         \
        if (!(cond)) {                                                           \
            fprintf(stderr, "test_v06_abi_v14_compat FAILED at %s:%d: %s\n",     \
                    __FILE__, __LINE__, #cond);                                  \
            exit(1);                                                             \
        }                                                                        \
    } while (0)

typedef struct v14_comm_wrap_s {
    uint64_t              pad_head;  /* offset 0,  8B */
    uint32_t              pad4;      /* offset 8,  4B */
    slc_committer_stats_t st;        /* offset 12, 32B: GUARANTEED 4 mod 8 when base is 0 mod 8 */
    uint8_t               guard[32]; /* offset 44, 32B: tail canary 0x55 */
} v14_comm_wrap_t;
typedef char pin_wrap_off[(offsetof(v14_comm_wrap_t, st) == 12u) ? 1 : -1];

typedef struct v14_grp_wrap_s {
    slc_group_stats_t st;        /* 56B */
    uint8_t           guard[48]; /* tail canary 0xA5 */
} v14_grp_wrap_t;

typedef struct v14_lane_wrap_s {
    slc_lane_stats_t st;         /* 72B */
    uint8_t          guard[32];  /* tail canary 0x5A */
} v14_lane_wrap_t;

static slc_err_t dummy_sink(uint32_t ord, void* art, void* ctx) {
    (void)ord;
    (void)art;
    (void)ctx;
    return SLC_OK;
}

static void check_canary(const uint8_t* buf, size_t len, uint8_t pat) {
    size_t i;
    for (i = 0; i < len; ++i) {
        CHECK(buf[i] == pat);
    }
}

static void probe_committer_prefix(slc_committer_t comm, uint8_t* ptr,
                                   uint32_t req_size, uint32_t expected_ver,
                                   uint64_t expected_total64) {
    uint32_t in_ver = TEST_ABI_VERSION_1_5;
    uint32_t out_sz = 0u;
    uint32_t out_ver = 0u;

    memset(ptr, 0x55, 64u);
    memcpy(ptr + 0u, &req_size, 4u);
    memcpy(ptr + 4u, &in_ver, 4u);

    /* Frozen v1.4 slc_committer_stats_t has 4-byte alignment; ptr is 4-byte aligned. */
    CHECK(slc_committer_get_stats(comm, (slc_committer_stats_t*)ptr) == SLC_OK);

    memcpy(&out_sz, ptr + 0u, 4u);
    memcpy(&out_ver, ptr + 4u, 4u);
    CHECK(out_sz == req_size);
    CHECK(out_ver == expected_ver);

    if (req_size < 40u) {
        /* 36B floors to 32B (1.1 endpoint): bytes [32, 64) MUST remain 0x55 untouched */
        check_canary(ptr + 32u, 32u, 0x55u);
    } else {
        /* 40B: bytes [32, 40) contain total_items_64; bytes [40, 64) remain 0x55 untouched */
        uint64_t t64 = 0u;
        memcpy(&t64, ptr + 32u, 8u);
        CHECK(t64 == expected_total64);
        check_canary(ptr + 40u, 24u, 0x55u);
    }
}

int main(void) {
    slc_engine_options_t eopts;
    slc_engine_t eng = NULL;
    slc_committer_t comm = NULL;
    slc_group_t grp = NULL;
    slc_lane_t lane = NULL;
    uint32_t err_ord = 0u;
    slc_err_t err_code = SLC_OK;

    CHECK(slc_abi_version() == TEST_ABI_VERSION_1_5);
    CHECK(SLC_ABI_MAJOR(slc_abi_version()) == 1u);

    CHECK(slc_engine_options_init(&eopts, sizeof(eopts)) == SLC_OK);
    eopts.compute_threads = 2u;
    CHECK(slc_engine_create(&eopts, &eng) == SLC_OK);

    /* 1. Committer: 32B deterministic 4-mod-8 + 36B vs 40B probes (both 0-mod-8 & 4-mod-8) */
    CHECK(slc_committer_create(eng, 4u, 2u, dummy_sink, NULL, NULL, &comm) == SLC_OK);
    CHECK(slc_committer_submit(comm, 0u, NULL) == SLC_OK);
    CHECK(slc_committer_submit(comm, 1u, NULL) == SLC_OK);
    CHECK(slc_committer_submit(comm, 2u, NULL) == SLC_OK);
    CHECK(slc_committer_submit(comm, 3u, NULL) == SLC_OK);
    CHECK(slc_committer_wait_all(comm, &err_ord, &err_code) == SLC_OK);

    /* 1a. Deterministic 4-mod-8 32B legacy probe across ALL ABIs (incl. ILP32) */
    {
        uint8_t* raw_buf = (uint8_t*)malloc(sizeof(v14_comm_wrap_t) + 7u);
        uintptr_t aligned8;
        v14_comm_wrap_t* wrap;
        CHECK(raw_buf != NULL);
        aligned8 = ((uintptr_t)raw_buf + 7u) & ~(uintptr_t)7u;
        wrap = (v14_comm_wrap_t*)aligned8;
        CHECK((((uintptr_t)&wrap->st) % 8u) == 4u);

        memset(&wrap->st, 0, sizeof(wrap->st));
        memset(wrap->guard, 0x55, sizeof(wrap->guard));
        wrap->st.struct_size = (uint32_t)sizeof(wrap->st); /* 32u */
        wrap->st.abi_version = SLC_ABI_VERSION_1_1;
        CHECK(slc_committer_get_stats(comm, &wrap->st) == SLC_OK);
        CHECK(wrap->st.struct_size == 32u);
        CHECK(wrap->st.abi_version == SLC_ABI_VERSION_1_1);
        CHECK(wrap->st.total_items == 4u);
        CHECK(wrap->st.next_commit_ord == 4u);
        CHECK(wrap->st.done == 1u);
        check_canary(wrap->guard, sizeof(wrap->guard), 0x55u);
        free(raw_buf);
    }

    /* 1b. D-M1 & D-m1: Independent 36B & 40B probes at BOTH p40_base (0 mod 8) & p40_base+4 (4 mod 8) */
    {
        uint8_t* raw_p40 = (uint8_t*)malloc(72u + 7u);
        uint8_t* p40_base;
        uint8_t* p40_misaligned;
        CHECK(raw_p40 != NULL);
        p40_base = (uint8_t*)(((uintptr_t)raw_p40 + 7u) & ~(uintptr_t)7u);
        p40_misaligned = p40_base + 4u;
        CHECK((((uintptr_t)p40_base) % 8u) == 0u);
        CHECK((((uintptr_t)p40_misaligned) % 8u) == 4u);

        /* 36B floors to 32B -> writes back 1.1 */
        probe_committer_prefix(comm, p40_base, 36u, SLC_ABI_VERSION_1_1, 4u);
        probe_committer_prefix(comm, p40_misaligned, 36u, SLC_ABI_VERSION_1_1, 4u);
        /* 40B covers total_items_64 -> writes back 1.5 */
        probe_committer_prefix(comm, p40_base, 40u, TEST_ABI_VERSION_1_5, 4u);
        probe_committer_prefix(comm, p40_misaligned, 40u, TEST_ABI_VERSION_1_5, 4u);

        free(raw_p40);
    }

    /* 2. Group: frozen 56B struct -> writes back 1.1, tail canary untouched */
    CHECK(slc_group_create(eng, SLC_LANE_FAST, 0u, &grp) == SLC_OK);
    CHECK(slc_group_seal(grp) == SLC_OK);
    CHECK(slc_group_wait_sync(grp, NULL, NULL) == SLC_OK);
    {
        v14_grp_wrap_t gw;
        memset(&gw.st, 0, sizeof(gw.st));
        memset(gw.guard, 0xA5, sizeof(gw.guard));
        gw.st.struct_size = (uint32_t)sizeof(gw.st); /* 56u */
        gw.st.abi_version = SLC_ABI_VERSION_1_1;
        CHECK(slc_group_get_stats(grp, &gw.st) == SLC_OK);
        CHECK(gw.st.struct_size == 56u);
        CHECK(gw.st.abi_version == SLC_ABI_VERSION_1_1);
        CHECK(gw.st.state == SLC_GROUP_STATE_DRAINED);
        check_canary(gw.guard, sizeof(gw.guard), 0xA5u);
    }

    /* 3. Lane: 56B (1.1 prefix) -> 1.1 AND 72B (1.3/1.4 prefix) -> 1.3, tail canary untouched */
    CHECK(slc_lane_create(eng, 4u, 1u, NULL, &lane) == SLC_OK);
    {
        v14_lane_wrap_t lw;
        /* 3a. 56B v1.1 prefix */
        memset(&lw, 0x5A, sizeof(lw));
        lw.st.struct_size = 56u;
        lw.st.abi_version = SLC_ABI_VERSION_1_1;
        CHECK(slc_lane_get_stats(lane, &lw.st) == SLC_OK);
        CHECK(lw.st.struct_size == 56u);
        CHECK(lw.st.abi_version == SLC_ABI_VERSION_1_1);
        CHECK(lw.st.capacity_k == 4u);
        CHECK(lw.st.fast_reserve_k == 1u);
        check_canary(((const uint8_t*)&lw) + 56u, sizeof(lw) - 56u, 0x5Au);

        /* 3b. 72B v1.3/v1.4 prefix */
        memset(&lw.st, 0, sizeof(lw.st));
        memset(lw.guard, 0x5A, sizeof(lw.guard));
        lw.st.struct_size = (uint32_t)sizeof(lw.st); /* 72u */
        lw.st.abi_version = SLC_ABI_VERSION_1_3;
        CHECK(slc_lane_get_stats(lane, &lw.st) == SLC_OK);
        CHECK(lw.st.struct_size == 72u);
        CHECK(lw.st.abi_version == SLC_ABI_VERSION_1_3);
        CHECK(lw.st.capacity_k == 4u);
        CHECK(lw.st.fast_reserve_k == 1u);
        check_canary(lw.guard, sizeof(lw.guard), 0x5Au);
    }

    CHECK(slc_lane_destroy(lane) == SLC_OK);
    CHECK(slc_group_destroy(grp) == SLC_OK);
    CHECK(slc_committer_destroy(comm) == SLC_OK);
    CHECK(slc_engine_destroy(eng, 5000u) == SLC_OK);

    printf("test_v06_abi_v14_compat passed\n");
    return 0;
}
