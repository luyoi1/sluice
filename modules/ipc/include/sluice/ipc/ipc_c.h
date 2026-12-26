#ifndef SLUICE_IPC_IPC_C_H
#define SLUICE_IPC_IPC_C_H

#include <sluice/sluice_c.h>

#include <stdbool.h>
#include <stddef.h>
#include <stdint.h>

#ifdef __cplusplus
extern "C" {
#endif

#if defined(SLUICE_IPC_STATIC)
#  define SLUICE_IPC_API
#elif defined(_WIN32) || defined(__CYGWIN__)
#  if defined(SLUICE_IPC_BUILDING_DLL)
#    define SLUICE_IPC_API __declspec(dllexport)
#  else
#    define SLUICE_IPC_API __declspec(dllimport)
#  endif
#else
#  if defined(__GNUC__) || defined(__clang__)
#    define SLUICE_IPC_API __attribute__((visibility("default")))
#  else
#    define SLUICE_IPC_API
#  endif
#endif

/*
 * Independent C99 ABI facade for libsluice_ipc (Sluice::ipc).
 * Zero Core libsluice.so ABI impact: all slc_ipc_* symbols are exported
 * exclusively from libsluice_ipc and reuse slc_err_t from <sluice/sluice_c.h>.
 */

#define SLC_IPC_ABI_VERSION_1_0 ((uint32_t)0x00010000u)
#define SLC_IPC_ABI_VERSION_1_1 ((uint32_t)0x00010100u)
#define SLC_IPC_ABI_VERSION_1_2 ((uint32_t)0x00010200u)

/* ShmRing configuration & header capability flags */
#define SLC_IPC_FLAG_SHARED_FUTEX  ((uint32_t)(1u << 1))
#define SLC_IPC_FLAG_PEER_LIVENESS ((uint32_t)(1u << 2))
#define SLC_IPC_FLAG_EVENTFD_WAKE  ((uint32_t)(1u << 3))
#define SLC_IPC_FLAG_URING_FUTEX   ((uint32_t)(1u << 4))

/* ShmBufDesc flags */
#define SLC_IPC_BUF_FLAG_READONLY      ((uint32_t)(1u << 0))
#define SLC_IPC_BUF_FLAG_DLPACK_TENSOR ((uint32_t)(1u << 1))
#define SLC_IPC_BUF_FLAG_ARROW_IPC     ((uint32_t)(1u << 2))

/* ShmRingHeader::liveness_flags bitmask */
#define SLC_IPC_LIVENESS_PRODUCER_REGISTERED ((uint32_t)(1u << 0))
#define SLC_IPC_LIVENESS_CONSUMER_REGISTERED ((uint32_t)(1u << 1))
#define SLC_IPC_LIVENESS_PRODUCER_DEAD       ((uint32_t)(1u << 2))
#define SLC_IPC_LIVENESS_CONSUMER_DEAD       ((uint32_t)(1u << 3))

/* Peer role selectors */
#define SLC_IPC_ROLE_PRODUCER ((uint32_t)0u)
#define SLC_IPC_ROLE_CONSUMER ((uint32_t)1u)

/* Named shared-memory open modes */
#define SLC_IPC_SHM_CREATE_EXCL    ((uint32_t)0u)
#define SLC_IPC_SHM_CREATE_OR_OPEN ((uint32_t)1u)
#define SLC_IPC_SHM_OPEN_EXISTING  ((uint32_t)2u)

/* Opaque handles (allocated once at creation, never on the hot path) */
typedef struct slc_ipc_region_s* slc_ipc_region_t;
typedef struct slc_ipc_ring_s*   slc_ipc_ring_t;

/* Stack-allocated configuration descriptor (struct_size negotiation required) */
typedef struct slc_ipc_config_s {
    uint32_t struct_size;
    uint32_t flags;
    uint64_t data_capacity;
} slc_ipc_config_t;

/* Zero-allocation stack-value producer reservation */
typedef struct slc_ipc_reservation_s {
    void*    payload;
    uint64_t start_w;
    uint64_t frame_offset;
    uint64_t next_write_pos;
    uint32_t payload_len;
    uint32_t user_flags;
    uint32_t skip_bytes;
    uint8_t  has_skip;
    uint8_t  active;
    uint8_t  reserved[2];
} slc_ipc_reservation_t;

/* Zero-allocation stack-value consumer frame view */
typedef struct slc_ipc_frame_view_s {
    const void* payload;
    uint64_t    next_read_pos;
    uint32_t    payload_len;
    uint32_t    user_flags;
    uint8_t     active;
    uint8_t     reserved[7];
} slc_ipc_frame_view_t;

/* Point-in-time ring & liveness statistics snapshot (struct_size negotiation required) */
typedef struct slc_ipc_stats_s {
    uint32_t struct_size;
    uint32_t reset_gen;
    uint64_t data_capacity;
    uint64_t write_pos;
    uint64_t read_pos;
    uint64_t used_bytes;
    uint64_t frames_committed;
    uint64_t bytes_committed;
    uint64_t frames_consumed;
    uint64_t bytes_consumed;
    uint64_t epoch;
    uint64_t producer_heartbeat_ns;
    uint64_t consumer_heartbeat_ns;
    uint32_t producer_pid;
    uint32_t consumer_pid;
    uint32_t liveness_flags;
    uint8_t  producer_closed;
    uint8_t  consumer_closed;
    uint8_t  reserved[2];
} slc_ipc_stats_t;

/* ---- Metadata (2 symbols) ---- */

SLUICE_IPC_API uint32_t slc_ipc_abi_version(void);
SLUICE_IPC_API uint64_t slc_ipc_required_bytes(uint64_t data_capacity);

/* ---- Shared Memory Region (8 symbols) ---- */

SLUICE_IPC_API slc_err_t slc_ipc_region_create_anonymous(
    size_t bytes, const char* debug_name, slc_ipc_region_t* out);

SLUICE_IPC_API slc_err_t slc_ipc_region_from_fd(
    int fd, size_t bytes, bool take_ownership, slc_ipc_region_t* out);

SLUICE_IPC_API slc_err_t slc_ipc_region_open_named(
    const char* name, size_t bytes, uint32_t mode, slc_ipc_region_t* out);

SLUICE_IPC_API slc_err_t slc_ipc_region_unlink_named(const char* name);

SLUICE_IPC_API void*  slc_ipc_region_data(slc_ipc_region_t region);
SLUICE_IPC_API size_t slc_ipc_region_size(slc_ipc_region_t region);
SLUICE_IPC_API int    slc_ipc_region_native_fd(slc_ipc_region_t region);
SLUICE_IPC_API void   slc_ipc_region_destroy(slc_ipc_region_t region);

/* ---- Ring Lifecycle (5 symbols) ---- */

SLUICE_IPC_API slc_err_t slc_ipc_ring_init(
    void* base, size_t bytes, const slc_ipc_config_t* cfg, slc_ipc_ring_t* out);

SLUICE_IPC_API slc_err_t slc_ipc_ring_attach(
    void* base, size_t bytes, slc_ipc_ring_t* out);

SLUICE_IPC_API void     slc_ipc_ring_destroy(slc_ipc_ring_t ring);
SLUICE_IPC_API uint64_t slc_ipc_ring_capacity(slc_ipc_ring_t ring);
SLUICE_IPC_API uint64_t slc_ipc_ring_max_payload_bytes(slc_ipc_ring_t ring);

/* ---- Hot-Path Zero-Allocation Data Plane (4 symbols) ---- */

SLUICE_IPC_API slc_err_t slc_ipc_ring_try_reserve(
    slc_ipc_ring_t ring, uint32_t len, uint32_t user_flags, slc_ipc_reservation_t* out);

SLUICE_IPC_API slc_err_t slc_ipc_ring_commit(
    slc_ipc_ring_t ring, slc_ipc_reservation_t* res);

SLUICE_IPC_API slc_err_t slc_ipc_ring_try_peek(
    slc_ipc_ring_t ring, slc_ipc_frame_view_t* out);

SLUICE_IPC_API slc_err_t slc_ipc_ring_consume(
    slc_ipc_ring_t ring, slc_ipc_frame_view_t* fv);

/* ---- Close / Wait / Async Wake / Stats (6 symbols) ---- */

SLUICE_IPC_API slc_err_t slc_ipc_ring_close_producer(slc_ipc_ring_t ring);
SLUICE_IPC_API slc_err_t slc_ipc_ring_close_consumer(slc_ipc_ring_t ring);

SLUICE_IPC_API slc_err_t slc_ipc_ring_wait_readable(
    slc_ipc_ring_t ring, uint64_t timeout_ns);

SLUICE_IPC_API slc_err_t slc_ipc_ring_wait_writable(
    slc_ipc_ring_t ring, uint64_t min_free_bytes, uint64_t timeout_ns);

SLUICE_IPC_API slc_err_t slc_ipc_ring_set_wake_fds(
    slc_ipc_ring_t ring, int wake_write_fd, int wake_read_fd);

SLUICE_IPC_API slc_err_t slc_ipc_ring_stats(
    slc_ipc_ring_t ring, slc_ipc_stats_t* out);

/* ---- Peer Liveness & Orphan Recovery (4 symbols) ---- */

SLUICE_IPC_API slc_err_t slc_ipc_ring_register_peer(
    slc_ipc_ring_t ring, uint32_t role, uint32_t pid);

SLUICE_IPC_API slc_err_t slc_ipc_ring_touch_heartbeat(
    slc_ipc_ring_t ring, uint32_t role, uint64_t now_ns);

SLUICE_IPC_API slc_err_t slc_ipc_ring_mark_peer_dead(
    slc_ipc_ring_t ring, uint32_t role);

SLUICE_IPC_API slc_err_t slc_ipc_ring_reset_epoch(slc_ipc_ring_t ring);

/* ---- SLUICE_IPC_1.1 Shared-Memory Slab Pool (10 symbols -> 39 total) ---- */

typedef struct slc_ipc_slab_s* slc_ipc_slab_t;

/* 24-byte cross-language zero-copy buffer descriptor (exact match with ShmBufDesc) */
typedef struct slc_ipc_buf_desc_s {
    uint32_t pool_id;
    uint32_t slot_idx;
    uint32_t generation;
    uint32_t flags;
    uint32_t offset;
    uint32_t length;
} slc_ipc_buf_desc_t;

typedef struct slc_ipc_slab_config_s {
    uint32_t struct_size;
    uint32_t pool_id;
    uint32_t slot_bytes;
    uint32_t slot_count;
    uint32_t flags;
    uint32_t reserved;
} slc_ipc_slab_config_t;

typedef struct slc_ipc_slab_stats_s {
    uint32_t struct_size;
    uint32_t pool_id;
    uint32_t slot_bytes;
    uint32_t slot_count;
    uint32_t active_slots;
    uint32_t reserved;
    uint64_t epoch;
    uint64_t alloc_count;
    uint64_t release_count;
    uint64_t reclaim_count;
} slc_ipc_slab_stats_t;

SLUICE_IPC_API uint64_t slc_ipc_slab_required_bytes(
    uint32_t slot_bytes, uint32_t slot_count);

SLUICE_IPC_API slc_err_t slc_ipc_slab_init(
    void* base, size_t bytes, const slc_ipc_slab_config_t* cfg, slc_ipc_slab_t* out);

SLUICE_IPC_API slc_err_t slc_ipc_slab_attach(
    void* base, size_t bytes, slc_ipc_slab_t* out);

SLUICE_IPC_API void slc_ipc_slab_destroy(slc_ipc_slab_t slab);

SLUICE_IPC_API slc_err_t slc_ipc_slab_try_alloc(
    slc_ipc_slab_t slab,
    uint32_t owner_role,
    uint32_t length,
    uint32_t flags,
    slc_ipc_buf_desc_t* out_desc,
    void** out_ptr);

SLUICE_IPC_API slc_err_t slc_ipc_slab_resolve(
    slc_ipc_slab_t slab,
    const slc_ipc_buf_desc_t* desc,
    void** out_ptr);

SLUICE_IPC_API slc_err_t slc_ipc_slab_retain(
    slc_ipc_slab_t slab, const slc_ipc_buf_desc_t* desc);

SLUICE_IPC_API slc_err_t slc_ipc_slab_release(
    slc_ipc_slab_t slab, const slc_ipc_buf_desc_t* desc);

SLUICE_IPC_API slc_err_t slc_ipc_slab_reclaim_dead_peer(
    slc_ipc_slab_t slab, uint32_t dead_role, uint32_t* out_reclaimed);

SLUICE_IPC_API slc_err_t slc_ipc_slab_stats(
    slc_ipc_slab_t slab, slc_ipc_slab_stats_t* out);

/* ---- SLUICE_IPC_1.2 Per-Worker Owner Isolation (2 symbols -> 41 total) ---- */

SLUICE_IPC_API slc_err_t slc_ipc_slab_try_alloc_owned(
    slc_ipc_slab_t slab,
    uint8_t owner_id,
    uint32_t length,
    uint32_t flags,
    slc_ipc_buf_desc_t* out_desc,
    void** out_ptr);

SLUICE_IPC_API slc_err_t slc_ipc_slab_reclaim_owner(
    slc_ipc_slab_t slab,
    uint8_t owner_id,
    uint32_t* out_reclaimed);

#ifdef __cplusplus
} /* extern "C" */
#endif

#endif /* SLUICE_IPC_IPC_C_H */
