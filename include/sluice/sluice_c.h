#ifndef SLUICE_SLUICE_C_H
#define SLUICE_SLUICE_C_H

#include <stdbool.h>
#include <stddef.h>
#include <stdint.h>

#ifdef __cplusplus
extern "C" {
#endif

#if defined(SLC_STATIC) || defined(SLUICE_STATIC)
#  define SLC_API
#elif defined(_WIN32) || defined(__CYGWIN__)
#  if defined(SLC_BUILDING_DLL) || defined(SLUICE_BUILDING_DLL)
#    define SLC_API __declspec(dllexport)
#  else
#    define SLC_API __declspec(dllimport)
#  endif
#else
#  if defined(__GNUC__) || defined(__clang__)
#    define SLC_API __attribute__((visibility("default")))
#  else
#    define SLC_API
#  endif
#endif

#define SLC_ABI_VERSION_1     0x00010000u
#define SLC_ABI_VERSION_1_1   0x00010100u
#define SLC_ABI_VERSION_1_2   0x00010200u
#define SLC_STATS_ABI_VERSION SLC_ABI_VERSION_1_1 /* Stats struct layout version; bumped only on layout change */
#define SLC_ABI_MAJOR(ver)    (((uint32_t)(ver)) >> 16)
#define SLC_LANE_PRIO_DEFAULT UINT64_C(0x7FFFFFFFFFFFFFFF) /* UINT64_MAX / 2 */

#define SLC_GROUP_STATE_OPEN    ((uint32_t)0u)
#define SLC_GROUP_STATE_SEALED  ((uint32_t)1u)
#define SLC_GROUP_STATE_DRAINED ((uint32_t)2u)

typedef int32_t  slc_err_t;
typedef uint8_t  slc_priority_t;
typedef uint8_t  slc_lane_class_t;
typedef uint64_t slc_lease_token_t; /* One-shot generational token; 0 = invalid */

/* Fixed-width error & status codes */
#define SLC_OK                        ((slc_err_t)0)
#define SLC_PENDING                   ((slc_err_t)1)   /* Async op accepted; complete_fn will fire exactly once */
#define SLC_ERR_INVALID_ARG           ((slc_err_t)-1)
#define SLC_ERR_NO_MEM                ((slc_err_t)-2)
#define SLC_ERR_BUSY                  ((slc_err_t)-3)
#define SLC_ERR_CANCELLED             ((slc_err_t)-4)
#define SLC_ERR_TIMEOUT               ((slc_err_t)-5)
#define SLC_ERR_OVER_BUDGET           ((slc_err_t)-6)
#define SLC_ERR_ENGINE_CLOSING        ((slc_err_t)-7)
#define SLC_ERR_SELF_DESTROY          ((slc_err_t)-8)
#define SLC_ERR_FORK_POISONED         ((slc_err_t)-9)
#define SLC_ERR_WOULD_DEADLOCK        ((slc_err_t)-10)
#define SLC_ERR_THREAD_CREATE         ((slc_err_t)-11)
#define SLC_ERR_ABI_MISMATCH          ((slc_err_t)-12)
#define SLC_ERR_TYPE_MISMATCH         ((slc_err_t)-13)
#define SLC_ERR_INTERNAL              ((slc_err_t)-14)

#define SLC_PRIO_P0_EGRESS            ((slc_priority_t)0)
#define SLC_PRIO_P1_COMPUTE           ((slc_priority_t)1)
#define SLC_PRIO_P2_INGRESS           ((slc_priority_t)2)
/* Flag bit for C++ wrappers (sluice.hpp/asio.hpp) that borrow slots explicitly via with_current_slot */
#define SLC_PRIO_FLAG_SCOPED_SLOT     ((slc_priority_t)0x80u)
/* Flag bit permitting completion drain tasks while engine is closing (RFC Phase 1 Quiesce) */
#define SLC_PRIO_FLAG_COMPLETION_DRAIN ((slc_priority_t)0x40u)

#define SLC_LANE_FAST                 ((slc_lane_class_t)0)
#define SLC_LANE_SLOW                 ((slc_lane_class_t)1)

/*
 * Ownership Four-State Contract:
 * 1. Submission returning SLC_OK or SLC_PENDING transfers ownership of task_ctx / artifact /
 *    lease_to_release into the library; destroy_ctx / destroy_artifact / gate release is
 *    guaranteed to happen exactly once.
 * 2. Submission returning < 0 transfers NO ownership; the caller retains responsibility for
 *    freeing task_ctx, artifact, and lease_to_release.
 * 3. All callbacks/work functions MUST be noexcept (never throw C++ exceptions across C ABI).
 * 4. slc_engine_options_t::pin_cpu_ids is deep-copied during slc_engine_create.
 */

/* Opaque Black-Box Handles */
typedef struct slc_engine_s*     slc_engine_t;
typedef struct slc_gate_s*       slc_gate_t;       /* Unified ByteGate (create 2 instances for Dual-Budget) */
typedef struct slc_lane_s*       slc_lane_t;       /* ResourceLane(0..K-1) */
typedef struct slc_group_s*      slc_group_t;      /* Open -> Sealed -> Drained structured task group */
typedef struct slc_committer_s*  slc_committer_t;  /* Library-owned OrderedCommitter */
typedef struct slc_op_s*         slc_op_t;         /* Cancellable async operation handle */

/* Caller-provided inline storage for zero-malloc async op (alignment 8, 256B) */
typedef struct slc_op_storage_s {
    uint64_t opaque[32];
} slc_op_storage_t;

typedef struct slc_slot_workspace_ops_s {
    uint32_t struct_size;
    uint32_t abi_version;
    uint64_t type_tag;         /* Runtime type guard against mismatched casts */
    size_t   workspace_bytes;  /* Optional size for ASan region poisoning outside borrow scope */
    void*    user_ctx;
    slc_err_t (*init)(uint32_t slot_id, void* user_ctx, void** out_workspace);
    void      (*destroy)(uint32_t slot_id, void* user_ctx, void* workspace);
    void      (*on_task_enter)(uint32_t slot_id, void* user_ctx, void* workspace);
    void      (*on_task_leave)(uint32_t slot_id, void* user_ctx, void* workspace);
} slc_slot_workspace_ops_t;

typedef struct slc_lane_ops_s {
    uint32_t struct_size;
    uint32_t abi_version;
    uint64_t type_tag;
    void*    user_ctx;
    slc_err_t (*init_permit)(uint32_t permit_id, void* user_ctx, void** out_permit_ctx);
    void      (*destroy_permit)(uint32_t permit_id, void* user_ctx, void* permit_ctx);
} slc_lane_ops_t;

typedef struct slc_engine_options_s {
    uint32_t struct_size;
    uint32_t abi_version;
    uint32_t compute_threads;          /* 0 = auto min(affinity, cgroup ancestor cpu.max) */
    size_t   worker_stack_bytes;       /* Default 8 MiB (0 = default; rounded to page size) */
    uint32_t fast_slow_weight_ratio;   /* Default 3 => 3:1 Fast:Slow */
    uint32_t aging_threshold_seq;      /* Default 64 */
    uint32_t reserved_flags;           /* Reserved for Phase 2 */
    const int32_t* pin_cpu_ids;        /* Deep-copied during create */
    uint32_t pin_cpu_count;
    const slc_slot_workspace_ops_t* workspace_ops; /* Pointer, not inline value, for ABI extensibility */
} slc_engine_options_t;

/* Version & diagnostics */
SLC_API uint32_t    slc_abi_version(void);
SLC_API const char* slc_err_str(slc_err_t code);

/* Explicit ABI-sized struct initializers */
SLC_API slc_err_t slc_engine_options_init(slc_engine_options_t* opts, size_t opts_size);
SLC_API slc_err_t slc_slot_workspace_ops_init(slc_slot_workspace_ops_t* ops, size_t ops_size);
SLC_API slc_err_t slc_lane_ops_init(slc_lane_ops_t* ops, size_t ops_size);

/*
 * Engine lifecycle (request_close concurrent-safe, destroy single-owner; all other calls happen-before destroy).
 * - Immediate precondition failures on slc_engine_destroy (SLC_ERR_SELF_DESTROY when called from a worker
 *   thread of the same engine, or immediate SLC_ERR_BUSY when child handles are still open at entry) do
 *   NOT transition the engine into the closing state (unless slc_engine_request_close was already called);
 *   the handle stays valid and normal posts remain accepted.
 * - Once preconditions pass and slc_engine_destroy enters Phase 1 Quiesce, the engine is in the closing
 *   state (plain slc_engine_post calls without SLC_PRIO_FLAG_COMPLETION_DRAIN and slc_engine_track_op_begin
 *   are rejected with SLC_ERR_ENGINE_CLOSING). If quiesce times out returning SLC_ERR_BUSY, the engine remains
 *   in the closing state and the handle stays valid and caller-owned until a subsequent slc_engine_destroy
 *   succeeds.
 * - Overlap with waiting slc_engine_destroy: while tracked_ops_ > 0 during Phase 1 Quiesce, callers holding
 *   or sharing an in-flight tracked operation may concurrently call slc_engine_track_op_clone and
 *   slc_engine_track_op_end, and any task posted with SLC_PRIO_FLAG_COMPLETION_DRAIN (including via
 *   sluice::asio::basic_executor) is accepted as long as tracked_ops_ > 0. Once tracked_ops_ == 0, all
 *   new posts (including completion-drain posts) and new track_op registrations are rejected immediately,
 *   while waiting slc_engine_destroy remains in Phase 1 Quiesce until active_tasks_ == 0 && tracked_ops_ == 0.
 *   No calls may occur once Phase 2 worker shutdown begins or after slc_engine_destroy returns SLC_OK.
 * - POSIX fork() contract: if fork() is called in a multi-threaded process (including inside a worker
 *   callback), the child process MUST call exec*() or _exit() promptly and MUST NOT use inherited
 *   Sluice handles (returns SLC_ERR_FORK_POISONED). If a worker callback returns in a forked child, the
 *   worker loop detects the fork generation mismatch and exits immediately without touching inherited
 *   locks or queues.
 */
SLC_API slc_err_t slc_engine_create(const slc_engine_options_t* opts, slc_engine_t* out_engine);
SLC_API slc_err_t slc_engine_request_close(slc_engine_t engine);
SLC_API slc_err_t slc_engine_destroy(slc_engine_t engine, uint64_t quiesce_timeout_ms);
SLC_API uint32_t  slc_engine_worker_count(slc_engine_t engine);
SLC_API bool      slc_engine_in_worker_thread(slc_engine_t engine);

/*
 * Tracked in-flight async operations (keeps Phase 1 Quiesce workers alive for completion drain):
 * - slc_engine_track_op_begin: registers a brand-new operation; rejected with SLC_ERR_ENGINE_CLOSING
 *   once request_close / destroy has started closing the engine.
 * - slc_engine_track_op_clone: increments tracked count only for an already-tracked operation
 *   (tracked_ops_ > 0 && !stop_workers_); returns SLC_ERR_INVALID_ARG if not closing and tracked_ops_ == 0,
 *   or SLC_ERR_ENGINE_CLOSING when closing/stopping with tracked_ops_ == 0.
 * - slc_engine_track_op_end: decrements tracked count and wakes quiesce when drained to 0.
 */
SLC_API slc_err_t slc_engine_track_op_begin(slc_engine_t engine);
SLC_API slc_err_t slc_engine_track_op_clone(slc_engine_t engine);
SLC_API slc_err_t slc_engine_track_op_end(slc_engine_t engine);

/*
 * Direct task posting (supports generic executor bridge for Asio & C callers).
 * Posts carrying SLC_PRIO_FLAG_COMPLETION_DRAIN are accepted while !closing_, or during Phase 1
 * Quiesce while closing_ && !stop_workers_ && tracked_ops_ > 0 (all basic_executor posts carry this
 * flag so asio::strand continuations never deadlock); once closing_ && tracked_ops_ == 0, all new
 * posts and new track_op registrations are rejected with SLC_ERR_ENGINE_CLOSING.
 */
typedef void (*slc_work_fn_t)(uint32_t slot_id, void* slot_ws, void* task_ctx);
SLC_API slc_err_t slc_engine_post(slc_engine_t engine, slc_priority_t prio, slc_lane_class_t lane_cls,
                                  slc_work_fn_t fn, void* task_ctx, void (*destroy_ctx)(void*));

/* Scoped WorkerSlot borrow (dynamic scope convention + runtime type_tag + ASan region poisoning) */
SLC_API slc_err_t slc_slot_borrow(slc_engine_t engine, uint64_t expected_type_tag,
                                  uint32_t* out_slot_id, void** out_workspace);
SLC_API slc_err_t slc_slot_unborrow(slc_engine_t engine);

/* Unified Classified ByteGate (both Sync and Zero-Malloc Async Callback APIs) */
typedef void (*slc_gate_complete_fn_t)(void* user_ctx, slc_err_t ec, slc_lease_token_t lease);
SLC_API slc_err_t slc_gate_create(slc_engine_t eng, int64_t total_bytes, int64_t fast_reserve_bytes,
                                  bool clamp_oversized, slc_gate_t* out_gate);
SLC_API slc_err_t slc_gate_acquire_sync(slc_gate_t gate, slc_group_t grp_or_null, uint32_t ordinal,
                                        slc_lane_class_t cls, int64_t est_bytes, slc_lease_token_t* out_lease);
/*
 * Async ByteGate acquire:
 * - SLC_OK: fast-path immediate grant; *out_lease_if_ok receives non-zero lease,
 *   *out_op = NULL, and cb will NOT be called.
 * - SLC_PENDING: queued; *out_lease_if_ok = 0, *out_op receives handle, cb fires once.
 * - < 0: initiation failed; *out_lease_if_ok = 0, *out_op = NULL, cb will NOT be called.
 */
SLC_API slc_err_t slc_gate_acquire_async(slc_gate_t gate, slc_group_t grp_or_null, uint32_t ordinal,
                                         slc_lane_class_t cls, int64_t est_bytes,
                                         slc_op_storage_t* storage, slc_gate_complete_fn_t cb, void* cb_ctx,
                                         slc_lease_token_t* out_lease_if_ok, slc_op_t* out_op);
SLC_API slc_err_t slc_gate_release(slc_gate_t gate, slc_lease_token_t lease);
/*
 * Shrink an active ByteGate lease in place (SLUICE_1.2):
 * - Upper bound: new_bytes is compared against the lease's current accounted byte count
 *   (eff_bytes = min(est_bytes, total_bytes) when clamp_oversized is true), NOT the raw
 *   requested est_bytes. Passing new_bytes > current accounted bytes (expansion), new_bytes < 0,
 *   or an invalid/stale/foreign lease token returns SLC_ERR_INVALID_ARG with zero state change.
 * - Idempotency: new_bytes == current accounted bytes (including 0 -> 0) returns SLC_OK without
 *   draining queued waiters.
 * - Zero-byte shrink: new_bytes == 0 keeps the lease slot active (active_leases stays held and
 *   slc_gate_destroy returns SLC_ERR_BUSY) until slc_gate_release() is called. For SLC_LANE_SLOW
 *   leases, shrinking to 0 zeroes this lease's byte contribution to used_bytes/used_slow_bytes
 *   (Slow isolation is a byte-quota constraint, not a concurrency-count constraint).
 * - Synchronous wakeup & re-entrancy: woken waiters' slc_gate_complete_fn_t callbacks execute
 *   synchronously on the calling thread after releasing the gate mutex. Callers MUST NOT hold
 *   user locks required by gate_cb. Re-entrant shrink/release/cancel inside gate_cb is lock-safe.
 */
SLC_API slc_err_t slc_gate_shrink_lease(slc_gate_t gate, slc_lease_token_t lease, int64_t new_bytes);
SLC_API slc_err_t slc_gate_destroy(slc_gate_t gate);

/* ResourceLane(0..K-1): Enforces leaf-only critical section via callback closure */
typedef slc_err_t (*slc_lane_leaf_fn_t)(uint32_t permit_id, void* permit_ctx, void* leaf_ctx);
typedef void      (*slc_lane_done_fn_t)(void* user_ctx, slc_err_t op_ec, slc_err_t leaf_rc);
SLC_API slc_err_t slc_lane_create(slc_engine_t eng, uint32_t capacity_k, uint32_t fast_reserve_k,
                                  const slc_lane_ops_t* ops, slc_lane_t* out_lane);
/*
 * Sync ResourceLane execution:
 * - Returns op_ec (SLC_OK if permit acquired & leaf_fn ran; < 0 if acquisition/cancel/close failed,
 *   in which case leaf_fn was NOT executed).
 * - If out_leaf_rc != NULL, *out_leaf_rc is initialized to SLC_OK and receives leaf_fn's return value
 *   when op_ec == SLC_OK.
 * - Thread ownership contract: queued slc_lane_run_sync() waiters always execute leaf_fn on their
 *   own initiating thread via permit handoff (never hijacking the permit-releasing thread). Note that
 *   if slc_lane_run_async() operations are mixed on the same lane, async completions still execute
 *   their leaf_fn inline on the permit-releasing thread.
 */
SLC_API slc_err_t slc_lane_run_sync(slc_lane_t lane, slc_group_t grp_or_null, uint32_t ordinal,
                                    slc_lane_class_t cls, slc_lane_leaf_fn_t leaf_fn, void* leaf_ctx,
                                    slc_err_t* out_leaf_rc);
/*
 * Async ResourceLane execution:
 * - SLC_OK: sync fast-path executed leaf_fn; its result is written to *out_leaf_rc_if_ok,
 *   *out_op = NULL, and done_cb will NOT be called.
 * - SLC_PENDING: queued; *out_leaf_rc_if_ok = SLC_OK, *out_op receives handle,
 *   done_cb(done_ctx, op_ec, leaf_rc) fires once (leaf_rc is valid iff op_ec == SLC_OK).
 * - < 0: initiation failed (leaf_fn NOT executed, no ownership transferred); *out_op = NULL, done_cb NOT called.
 */
SLC_API slc_err_t slc_lane_run_async(slc_lane_t lane, slc_group_t grp_or_null, uint32_t ordinal,
                                     slc_lane_class_t cls, slc_op_storage_t* storage,
                                     slc_lane_leaf_fn_t leaf_fn, void* leaf_ctx,
                                     slc_lane_done_fn_t done_cb, void* done_ctx,
                                     slc_err_t* out_leaf_rc_if_ok, slc_op_t* out_op);
/*
 * Priority-ordered ResourceLane execution (SLUICE_1.2):
 * - priority_key ordering: smaller numeric value = higher priority (min-key first). The entire
 *   uint64_t range [0, UINT64_MAX] is valid. Equal keys are dequeued strictly in FIFO enqueue order.
 * - Legacy slc_lane_run_sync() and slc_lane_run_async() use SLC_LANE_PRIO_DEFAULT.
 * - Priority governs queued permit grants only (never preempts an in-flight leaf_fn) and is
 *   bounded by intra-class anti-starvation (at most 8 consecutive higher-priority grants while
 *   an older same-class waiter remains continuously queued before serving the FIFO head).
 */
SLC_API slc_err_t slc_lane_run_sync_prio(slc_lane_t lane, slc_group_t grp_or_null, uint32_t ordinal,
                                         slc_lane_class_t cls, uint64_t priority_key,
                                         slc_lane_leaf_fn_t leaf_fn, void* leaf_ctx,
                                         slc_err_t* out_leaf_rc);
SLC_API slc_err_t slc_lane_run_async_prio(slc_lane_t lane, slc_group_t grp_or_null, uint32_t ordinal,
                                          slc_lane_class_t cls, uint64_t priority_key,
                                          slc_op_storage_t* storage, slc_lane_leaf_fn_t leaf_fn,
                                          void* leaf_ctx, slc_lane_done_fn_t done_cb, void* done_ctx,
                                          slc_err_t* out_leaf_rc_if_ok, slc_op_t* out_op);
SLC_API slc_err_t slc_lane_destroy(slc_lane_t lane);

/*
 * Universal single-op cancellation.
 * L0 Storage Lifetime Contract (3-clause unambiguous contract):
 * 1. Completion: L0 MUST finish all reads and writes to slc_op_storage_t on the completion path
 *    and detach all internal queue/op references BEFORE invoking complete_fn / done_cb; the
 *    completing thread MUST NEVER touch slc_op_storage_t afterwards.
 * 2. Cancellation: Calling slc_op_cancel(op) is valid at any time while slc_op_storage_t is alive
 *    (including concurrently with or after completion). If the operation has already completed,
 *    slc_op_cancel(op) safely returns false. While a slc_op_cancel(op) call is in progress, L0
 *    MAY read/write slc_op_storage_t, so the caller MUST keep slc_op_storage_t alive until
 *    slc_op_cancel(op) returns.
 * 3. Retirement: Once complete_fn / done_cb has been entered AND every concurrent slc_op_cancel(op)
 *    call has returned, L0 NEVER accesses slc_op_storage_t again and the caller may free it immediately.
 */
SLC_API bool slc_op_cancel(slc_op_t op);

/* OrderedCommitter: library-managed happens-before reorder buffer on P0_Egress */
typedef slc_err_t (*slc_commit_sink_fn_t)(uint32_t ordinal, void* artifact, void* sink_ctx);
SLC_API slc_err_t slc_committer_create(slc_engine_t eng, uint32_t total_items, uint32_t max_reorder_window,
                                       slc_commit_sink_fn_t sink_fn, void (*destroy_artifact)(void*),
                                       void* sink_ctx, slc_committer_t* out_committer);
SLC_API slc_err_t slc_committer_submit(slc_committer_t committer, uint32_t ordinal, void* artifact);
SLC_API slc_err_t slc_committer_wait_all(slc_committer_t committer, uint32_t* out_err_ord, slc_err_t* out_err);
SLC_API slc_err_t slc_committer_destroy(slc_committer_t committer);

/* Structured TaskGroup (Open -> Sealed -> Drained + Soft Deadline + MinOrdinalError) */
typedef slc_err_t (*slc_caller_poll_fn_t)(void* poll_ctx);
SLC_API slc_err_t slc_group_create(slc_engine_t eng, slc_lane_class_t cls, uint64_t soft_deadline_ms,
                                   slc_group_t* out_group);
SLC_API slc_err_t slc_group_submit(slc_group_t grp, uint32_t ordinal, slc_priority_t prio,
                                   slc_gate_t release_gate_or_null, slc_lease_token_t lease_to_release,
                                   slc_work_fn_t fn, void* task_ctx, void (*destroy_ctx)(void*));
SLC_API slc_err_t slc_group_seal(slc_group_t grp);
SLC_API slc_err_t slc_group_wait_sync(slc_group_t grp, slc_caller_poll_fn_t poll_or_null, void* poll_ctx);
/* External cancellation: prunes closed interval [from_ordinal, inf) and records external termination reason */
SLC_API slc_err_t slc_group_request_cancel(slc_group_t grp, uint32_t from_ordinal, slc_err_t reason);
/* Task error reporting: unconditionally updates MinOrdinalError and prunes (failing_ordinal, inf) */
SLC_API slc_err_t slc_group_report_error(slc_group_t grp, uint32_t failing_ordinal, slc_err_t err);
SLC_API slc_err_t slc_group_min_error(slc_group_t grp, uint32_t* out_ord, slc_err_t* out_err);
/* Single-owner destroy: all other API calls on grp must happen-before slc_group_destroy */
SLC_API slc_err_t slc_group_destroy(slc_group_t grp);

/*
 * SLUICE_1.1 Lock-Free Read-Only Observation Snapshots:
 * - When out_stats is non-NULL, it MUST point to at least 4 readable bytes for struct_size
 *   (and when struct_size >= 8, readable abi_version at offset [4, 8)). Callers SHOULD
 *   zero-initialize the struct and set struct_size = sizeof(*out_stats) and abi_version =
 *   SLC_STATS_ABI_VERSION (any major-1 version including 1.0, 1.1, and 1.2 is accepted:
 *   SLC_ABI_MAJOR(ver) == 1).
 * - abi_version is an in/out layout version field: the library writes back SLC_STATS_ABI_VERSION
 *   (SLC_ABI_VERSION_1_1, unchanged in 1.2) into the returned prefix, while struct_size is
 *   preserved unchanged and bytes beyond struct_size are untouched. Callers MUST NOT assert
 *   stats.abi_version == slc_abi_version().
 * - All slc_*_get_stats() functions are lock-free and allocation-free (safe to call from
 *   worker/sink/leaf callbacks or concurrent observer threads) and return best-effort
 *   point-in-time instantaneous snapshots (NOT cross-field linearization primitives; callers
 *   computing derived differences such as submitted_tasks - completed_tasks should use
 *   saturating subtraction).
 */
typedef struct slc_engine_stats_s {
    uint32_t struct_size;
    uint32_t abi_version;
    uint32_t worker_count;
    uint32_t closing;
    uint64_t active_tasks;
    uint64_t tracked_ops;
    uint64_t queued_p0;
    uint64_t queued_p1_fast;
    uint64_t queued_p1_slow;
    uint64_t queued_p2_fast;
    uint64_t queued_p2_slow;
    uint64_t completed_tasks;
} slc_engine_stats_t;

typedef struct slc_gate_stats_s {
    uint32_t struct_size;
    uint32_t abi_version;
    int64_t  total_bytes;
    int64_t  fast_reserve_bytes;
    int64_t  used_bytes;
    uint64_t active_leases;
    uint64_t queued_fast;
    uint64_t queued_slow;
    uint64_t total_grants;
    uint64_t total_cancellations;
    uint64_t fast_skips_observed;
} slc_gate_stats_t;

typedef struct slc_lane_stats_s {
    uint32_t struct_size;
    uint32_t abi_version;
    uint32_t capacity_k;
    uint32_t fast_reserve_k;
    uint32_t active_permits;
    uint32_t reserved0;
    uint64_t queued_fast;
    uint64_t queued_slow;
    uint64_t total_runs;
    uint64_t total_cancellations;
} slc_lane_stats_t;

typedef struct slc_committer_stats_s {
    uint32_t struct_size;
    uint32_t abi_version;
    uint32_t total_items;
    uint32_t window_size;
    uint32_t next_commit_ord;
    uint32_t buffered_items;
    uint32_t failed;
    uint32_t done;
} slc_committer_stats_t;

typedef struct slc_group_stats_s {
    uint32_t struct_size;
    uint32_t abi_version;
    uint32_t state;
    uint32_t cancel_active;
    uint32_t cancel_from_ordinal;
    uint32_t has_task_err;
    uint64_t active_tickets;
    uint64_t pending_ops;
    uint64_t submitted_tasks;
    uint64_t completed_tasks;
} slc_group_stats_t;

SLC_API slc_err_t slc_engine_get_stats(slc_engine_t engine, slc_engine_stats_t* out_stats);
SLC_API slc_err_t slc_gate_get_stats(slc_gate_t gate, slc_gate_stats_t* out_stats);
SLC_API slc_err_t slc_lane_get_stats(slc_lane_t lane, slc_lane_stats_t* out_stats);
SLC_API slc_err_t slc_committer_get_stats(slc_committer_t committer, slc_committer_stats_t* out_stats);
SLC_API slc_err_t slc_group_get_stats(slc_group_t grp, slc_group_stats_t* out_stats);

#ifdef __cplusplus
}
#endif

#endif /* SLUICE_SLUICE_C_H */
