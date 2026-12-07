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

#define SLC_ABI_VERSION_1               0x00010000u
#define SLC_ABI_VERSION_1_1             0x00010100u
#define SLC_ABI_VERSION_1_2             0x00010200u
#define SLC_ABI_VERSION_1_3             0x00010300u
#define SLC_ABI_VERSION_1_4             0x00010400u
#define SLC_STATS_ABI_VERSION           SLC_ABI_VERSION_1_1 /* Legacy stats layout version; kept 1.1 */
#define SLC_ENGINE_STATS_ABI_VERSION    SLC_ABI_VERSION_1_1
#define SLC_COMMITTER_STATS_ABI_VERSION SLC_ABI_VERSION_1_1
#define SLC_GROUP_STATS_ABI_VERSION     SLC_ABI_VERSION_1_1
#define SLC_GATE_STATS_ABI_VERSION      SLC_ABI_VERSION_1_3
#define SLC_LANE_STATS_ABI_VERSION      SLC_ABI_VERSION_1_3
#define SLC_LATENCY_HIST_ABI_VERSION    SLC_ABI_VERSION_1_3
#define SLC_ABI_MAJOR(ver)              (((uint32_t)(ver)) >> 16)
#define SLC_LANE_PRIO_DEFAULT           UINT64_C(0x7FFFFFFFFFFFFFFF) /* UINT64_MAX / 2 */

#define SLC_GROUP_STATE_OPEN    ((uint32_t)0u)
#define SLC_GROUP_STATE_SEALED  ((uint32_t)1u)
#define SLC_GROUP_STATE_DRAINED ((uint32_t)2u)

#define SLC_CQ_EVENT_GATE           ((uint32_t)1u)
#define SLC_CQ_EVENT_LANE           ((uint32_t)2u)
#define SLC_CQ_EVENT_USER_NODE      ((uint32_t)3u)
#define SLC_CQ_EVENT_GROUP_DRAINED  ((uint32_t)4u)
#define SLC_CQ_EVENT_COMMITTER_DONE ((uint32_t)5u)
#define SLC_CQ_EVENT_LANE_PERMIT    ((uint32_t)6u)

#define SLC_CQ_FLAG_MORE            ((uint32_t)(1u << 0))
#define SLC_CQ_FLAG_TRANSIENT_EMPTY ((uint32_t)(1u << 1))

#define SLC_DEADLINE_MODE_LAZY      ((uint32_t)0u)
#define SLC_DEADLINE_MODE_ACTIVE    ((uint32_t)1u)

#define SLC_FLAG_LATENCY_HIST       ((uint32_t)(1u << 0))
#define SLC_LANE_FLAG_PERMIT_TOKEN  ((uint32_t)(1u << 1)) /* ResourceLane dedicated token mode */
#define SLC_LATENCY_BUCKETS         24u

typedef int32_t  slc_err_t;
typedef uint8_t  slc_priority_t;
typedef uint8_t  slc_lane_class_t;
typedef uint64_t slc_lease_token_t; /* One-shot generational token; 0 = invalid */

/* Fixed-width error & status codes */
#define SLC_OK                        ((slc_err_t)0)
#define SLC_PENDING                   ((slc_err_t)1)   /* Async op accepted; delivers completion once via callback or bound CQ */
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
#define SLC_ERR_OVERLOADED            ((slc_err_t)-15)
#define SLC_ERR_DEADLINE_EXCEEDED     ((slc_err_t)-16)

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
typedef struct slc_cq_s*         slc_cq_t;         /* Lock-free MPSC CompletionQueue (SLUICE_1.3) */

typedef void (*slc_cq_wake_fn_t)(void* wake_ctx);

/* Caller-provided inline storage for zero-malloc async op (alignment 8, 256B) */
typedef struct slc_op_storage_s {
    uint64_t opaque[32];
} slc_op_storage_t;

typedef struct slc_cq_options_s {
    uint32_t         struct_size;
    uint32_t         abi_version;
    slc_cq_wake_fn_t wake_fn;
    void*            wake_ctx;
    uint32_t         flags;
    uint32_t         reserved0;
} slc_cq_options_t;

typedef struct slc_cq_node_s {
#if defined(__cplusplus)
    alignas(8) unsigned char storage[48];
#elif defined(__STDC_VERSION__) && __STDC_VERSION__ >= 201112L
    _Alignas(8) unsigned char storage[48];
#elif defined(__GNUC__) || defined(__clang__)
    unsigned char storage[48] __attribute__((aligned(8)));
#elif defined(_MSC_VER)
    __declspec(align(8)) unsigned char storage[48];
#else
#error "slc_cq_node_t requires C++11, C11, GCC/Clang, or MSVC aligned(8) support"
#endif
} slc_cq_node_t;

typedef struct slc_cq_event_s {
    uint32_t          kind;
    slc_err_t         op_ec;
    slc_err_t         leaf_rc;
    uint32_t          reserved;
    slc_lease_token_t lease;
    void*             user_ctx;
    uint64_t          user_tag;
} slc_cq_event_t;

typedef struct slc_op_attrs_s {
    uint32_t struct_size;
    uint32_t abi_version;
    uint64_t priority_key;
    uint64_t queue_deadline_ms;
    slc_cq_t cq_or_null;
    uint64_t user_tag;
} slc_op_attrs_t;

typedef struct slc_gate_options_s {
    uint32_t struct_size;
    uint32_t abi_version;
    int64_t  total_bytes;
    int64_t  fast_reserve_bytes;
    uint32_t clamp_oversized;
    uint32_t max_waiters_total;
    uint32_t max_waiters_slow;
    uint32_t deadline_mode;
    int64_t  max_queued_bytes;
    uint32_t flags;
    uint32_t reserved0;
    /* SLUICE_1.4 tail extensions (bytes [56, 64)) */
    uint32_t prealloc_lease_slots; /* 0 = default 64; [0, 1u << 20]; exact preallocation */
    uint32_t reserved1;            /* Must be 0 */
} slc_gate_options_t;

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

typedef struct slc_lane_options_s {
    uint32_t              struct_size;
    uint32_t              abi_version;
    uint32_t              capacity_k;
    uint32_t              fast_reserve_k;
    const slc_lane_ops_t* ops;
    uint32_t              max_waiters_total;
    uint32_t              max_waiters_slow;
    uint32_t              deadline_mode;
    uint32_t              flags;
} slc_lane_options_t;

typedef struct slc_latency_hist_s {
    uint32_t struct_size;
    uint32_t abi_version;
    uint64_t total_samples;
    uint64_t sum_us;
    uint64_t max_us;
    uint64_t buckets[SLC_LATENCY_BUCKETS];
} slc_latency_hist_t;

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
 * Universal Non-Blocking Callback & Worker-Wait Law (SLUICE_1.3):
 * Sluice enforces a uniform deadlock-prevention boundary across all Sluice-dispatched user callbacks
 * (WorkerSlot ops.init / ops.destroy / ops.on_task_enter / ops.on_task_leave, task destroy_ctx,
 * ByteGate complete_fn, ResourceLane leaf_fn / done_cb / init_permit / destroy_permit,
 * OrderedCommitter sink_fn / destroy_artifact, CompletionQueue wake_fn, TaskGroup poll_fn,
 * Engine broadcast_closing_to_children dispatch, and any TimerHeap thread):
 * - Class A (Destroy / Drain-Wait APIs): slc_engine_destroy, slc_group_wait_sync, slc_group_destroy,
 *   slc_committer_wait_all, slc_committer_destroy, slc_gate_destroy, slc_lane_destroy, and
 *   slc_cq_destroy MUST NOT be called from ANY Sluice worker thread or ANY Sluice callback /
 *   TimerHeap thread. After basic argument and fork validation, calling them from those contexts
 *   unconditionally returns SLC_ERR_WOULD_DEADLOCK without mutating state or waiting (even if the
 *   Group is already Drained or the Committer is already done), except same-engine worker/timer
 *   calling slc_engine_destroy which returns SLC_ERR_SELF_DESTROY.
 * - Class B (Blocking Acquire / Run / Submit APIs): slc_gate_acquire_sync, slc_lane_run_sync,
 *   slc_lane_run_sync_prio, and slc_committer_submit MUST NOT be called from ANY Sluice callback /
 *   TimerHeap thread (after basic argument and fork validation, returning SLC_ERR_WOULD_DEADLOCK;
 *   use async *_ex + CQ for follow-ups). Normal (non-callback) Engine worker tasks may call Class B APIs subject to the
 *   pool-starvation guards:
 *   (1) a foreign-engine worker attempting to block on a full OrderedCommitter window returns
 *       SLC_ERR_WOULD_DEADLOCK;
 *   (2) a worker whose slow-path block in slc_gate_acquire_sync, slc_lane_run_sync[_prio], or
 *       full-window slc_committer_submit would park the LAST unblocked worker of its Engine returns
 *       SLC_ERR_WOULD_DEADLOCK whenever the call requires P0 progress (full-window submit), another
 *       worker of that Engine is already blocked waiting on P0 progress, or that Engine already has
 *       queued P0 work (e.g., an enqueued OrderedCommitter drain task);
 *   (3) single-worker / all-worker parking in Gate/Lane slow paths is permitted only when no P0
 *       waiter or queued P0 task exists on that Engine, in which case the caller MUST guarantee
 *       forward progress (releasing the Gate lease / Lane permit) from outside that Engine's worker
 *       pool rather than via a P0 task posted after all workers have parked.
 * - Uniform C Exclusive-Ownership Destroy Contract: for slc_gate_destroy, slc_lane_destroy,
 *   slc_committer_destroy, slc_group_destroy, and slc_cq_destroy, callers MUST externally ensure
 *   that all bare-handle accesses have exited before destroy begins (except already-registered
 *   slc_committer_wait_all waiters and same-thread re-entry returning SLC_ERR_WOULD_DEADLOCK).
 */

/*
 * Engine lifecycle (request_close concurrent-safe, destroy single-owner; all other calls happen-before destroy).
 * - slc_engine_request_close(): pure non-blocking shutdown signal with respect to in-flight timer
 *   callbacks. Atomically transitions the engine to closing, broadcasts closing cancellation to
 *   registered children, and non-blockingly cancels all pending future timers, then returns SLC_OK
 *   immediately without waiting for in-flight timer callbacks (preventing cross-engine timer
 *   deadlocks). slc_engine_destroy() is the sole synchronous barrier joining worker and timer threads.
 * - Immediate precondition failures on slc_engine_destroy (SLC_ERR_SELF_DESTROY when called from a worker
 *   or timer thread of the same engine, SLC_ERR_WOULD_DEADLOCK when called from any foreign engine worker
 *   or any Sluice callback / timer thread, or immediate SLC_ERR_BUSY when child handles are still open at
 *   entry) do NOT transition the engine into the closing state (unless slc_engine_request_close was already
 *   called); the handle stays valid and normal posts remain accepted.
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
 *   Sluice handles (returns SLC_ERR_FORK_POISONED). If a worker task function, nested P0 drain
 *   callback (OrderedCommitter sink_fn / destroy_artifact), Engine closing-broadcast cleanup
 *   (Step 1/2/3), or CompletionQueue wake_fn returns in a forked child, the library detects the
 *   fork generation mismatch before running subsequent destructors or re-acquiring inherited
 *   locks/queues/CQ destroy state and unwinds immediately.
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
 *   own initiating thread via permit handoff (never hijacking the draining thread). Note that
 *   if slc_lane_run_async() operations are mixed on the same lane, async completions execute
 *   their leaf_fn inline on the draining thread that triggered the grant (release, cancel, or timer).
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
 * - Queued leaf_fn contract (thread ownership, work-conserving drain, delivery & stack bounds): for
 *   a queued async op (slc_lane_run_async, slc_lane_run_async_prio, and slc_lane_run_async_ex),
 *   leaf_fn runs inline on the draining thread that triggered the grant (permit-releasing thread,
 *   cancelling thread via slc_op_cancel/slc_group_request_cancel, or ACTIVE deadline timer thread)
 *   under strict work-conserving iterative drain (zero heap allocation, zero reserved-permit window)
 *   after group unlink and BEFORE Pass 2 callbacks (complete_fn / done_cb) and Pass 3 GROUP_DRAINED
 *   CQ notifications.
 *   * Delivery progression across any dispatch batch containing Lane successors: single-op CQ events
 *     (SLC_CQ_EVENT_GATE / SLC_CQ_EVENT_LANE) are enqueued immediately during Pass 1 as each op
 *     completes, whereas Pass 2 callbacks and Pass 3 GROUP_DRAINED notifications are held on thread-
 *     local lists and delivered once the dispatcher's internal iterative wave (nx_head) empties.
 *     Under continuous saturated concurrent production on ANY Lane configuration where permit release
 *     can perpetually feed another queued successor (e.g. capacity_k == 1, or capacity_k == 2 with
 *     fast_reserve_k == 1 under SLOW-only saturation), single-op CQ events continue to advance while
 *     deferred Pass 2 callbacks and Pass 3 GROUP_DRAINED notifications wait for a producer lull.
 *   * Constant-stack scope: the library's internal nx_head wave drain is strictly iterative (O(1)
 *     stack). Both leaf_fn and done_cb are governed by the Universal Non-Blocking Callback Law
 *     above (after argument and fork validation, Class A and Class B blocking APIs return
 *     SLC_ERR_WOULD_DEADLOCK, with the same-engine slc_engine_destroy SLC_ERR_SELF_DESTROY
 *     exception). However, because
 *     slc_lane_run_async*() is allowed inside callbacks and may take a synchronous fast path (SLC_OK,
 *     executing leaf_fn inline and dispatching follow-up completions before returning), unbounded
 *     user-initiated chains MUST be driven iteratively from a CQ consumer loop (including handling
 *     fast-path SLC_OK) rather than re-submitting recursively from done_cb.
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
 * 4. POSIX fork() safety: If the owning Engine is fork-poisoned in a child process, slc_op_cancel(op)
 *    does not acquire internal mutexes and safely returns false.
 */
SLC_API bool slc_op_cancel(slc_op_t op);

/*
 * OrderedCommitter: library-managed happens-before reorder buffer on P0_Egress.
 * Lifetime & Re-entrancy Contract:
 * - Exclusive-ownership destroy (standard C handle lifetime, matching slc_cq_destroy /
 *   slc_group_destroy / slc_gate_destroy / slc_lane_destroy / pthread_mutex_destroy): callers MUST
 *   externally ensure that all other bare-handle accesses (slc_committer_submit,
 *   slc_committer_notify_on_done, slc_committer_wait_all, slc_committer_get_stats, or a second
 *   slc_committer_destroy) have exited before slc_committer_destroy() begins, except:
 *   (1) slc_committer_wait_all() callers already registered inside the lock before destroy begins,
 *       which are safely woken after artifact cleanup finishes while destroy waits for waiters == 0;
 *   (2) same-thread re-entrant destroy/wait_all from destroy_artifact, which returns WOULD_DEADLOCK.
 * - Universal Non-Blocking Callback & Worker-Wait Law (see full Class A / Class B rules above,
 *   including the same-engine slc_engine_destroy SLC_ERR_SELF_DESTROY exception): after argument
 *   and fork validation, calling slc_committer_wait_all() or slc_committer_destroy() from ANY
 *   Sluice worker thread or ANY Sluice callback / TimerHeap thread unconditionally returns
 *   SLC_ERR_WOULD_DEADLOCK without mutating state or waiting (even if the committer is already
 *   done). Calling slc_committer_submit() from ANY Sluice callback / TimerHeap thread returns
 *   SLC_ERR_WOULD_DEADLOCK after argument and fork validation; calling it from a foreign-engine
 *   worker when the reorder window is full also returns SLC_ERR_WOULD_DEADLOCK.
 * - Sink return contract: slc_commit_sink_fn_t MUST return SLC_OK (0) on success or a negative
 *   slc_err_t (< 0) on failure. Any unsupported positive return value (such as SLC_PENDING) is
 *   treated as a sink failure and normalized to SLC_ERR_INTERNAL so subsequent slc_committer_submit()
 *   calls always return a negative error code (no artifact ownership transfer).
 */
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
 * - abi_version is an in/out layout version field: the library writes back the version
 *   matching the copied prefix, while struct_size is preserved unchanged and bytes beyond
 *   struct_size are untouched:
 *     - slc_engine_stats_t, slc_committer_stats_t, slc_group_stats_t: SLC_ABI_VERSION_1_1.
 *     - slc_gate_stats_t: SLC_ABI_VERSION_1_1 when copied prefix <= 80B (1.1 endpoint),
 *       SLC_ABI_VERSION_1_3 when copied prefix > 80B (1.3 tail extensions).
 *     - slc_lane_stats_t: SLC_ABI_VERSION_1_1 when copied prefix <= 56B (1.1 endpoint),
 *       SLC_ABI_VERSION_1_3 when copied prefix > 56B (1.3 tail extensions).
 *   Callers MUST NOT assert stats.abi_version == slc_abi_version().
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
    /* SLUICE_1.3 tail extensions (bytes [80, 112)) */
    int64_t  used_slow_bytes;
    int64_t  queued_bytes;
    uint64_t total_overloaded;
    uint64_t total_deadline_expired;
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
    /* SLUICE_1.3 tail extensions (bytes [56, 72)) */
    uint64_t total_overloaded;
    uint64_t total_deadline_expired;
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

/* --- SLUICE_1.3 CompletionQueue, Overload/Deadline Extensions & Latency Histograms --- */
/*
 * CompletionQueue (CQ) Safety Contracts:
 * 1. slc_cq_node_t (even if zero-initialized via {0}) MUST be initialized with slc_cq_node_init()
 *    before its first submission; once its event is drained from the CQ, the node is idle and
 *    may be reused without re-calling slc_cq_node_init().
 * 2. slc_cq_drain() is strictly single-consumer (never call concurrently from multiple threads).
 *    When (*out_flags & SLC_CQ_FLAG_MORE) != 0, the consumer MUST re-drain before parking.
 *    When (*out_flags & SLC_CQ_FLAG_TRANSIENT_EMPTY) != 0 and a wake_fn is registered, the
 *    consumer may park and rely on the producer's wakeup (or re-drain if no wake_fn is set).
 * 3. wake_fn MUST be noexcept, strictly non-blocking (never acquire locks that can block on the
 *    consumer), and MUST NOT re-enter any Sluice API (e.g. slc_cq_drain/post/close/destroy).
 *    wake_ctx MUST remain valid until slc_cq_destroy() returns SLC_OK.
 * 4. Before calling slc_cq_destroy(), callers MUST quiesce all external concurrent calls that
 *    read the raw slc_cq_t handle — including slc_cq_post/drain/close AND indirect admission APIs
 *    that inspect the CQ before acquiring a binding (slc_gate_acquire_async_ex,
 *    slc_lane_run_async_ex, slc_lane_acquire_permit_async, slc_group_notify_on_drained,
 *    slc_committer_notify_on_done) — and drain
 *    all bound operations/events (returns SLC_ERR_BUSY if any bound op or queued event remains).
 * 5. For Gate CQ events with ev.kind == SLC_CQ_EVENT_GATE && ev.op_ec == SLC_OK, ownership of
 *    ev.lease transfers to the draining consumer, who MUST release it via slc_gate_release().
 * 6. For Token-Mode Lane CQ events with ev.kind == SLC_CQ_EVENT_LANE_PERMIT && ev.op_ec == SLC_OK,
 *    permit ownership transfers to the draining consumer, who MUST release it via
 *    slc_lane_release_permit(). permit_ctx is valid strictly before slc_lane_release_permit().
 */
SLC_API slc_err_t slc_cq_options_init(slc_cq_options_t* opts, size_t opts_size);
SLC_API slc_err_t slc_cq_node_init(slc_cq_node_t* node, size_t node_size);
SLC_API slc_err_t slc_cq_create(const slc_cq_options_t* opts, slc_cq_t* out_cq);
SLC_API slc_err_t slc_cq_post(slc_cq_t cq, slc_cq_node_t* node, void* user_ctx,
                              uint64_t user_tag, slc_err_t op_ec);
SLC_API size_t    slc_cq_drain(slc_cq_t cq, slc_cq_event_t* out_events,
                               size_t max_events, uint32_t* out_flags);
SLC_API slc_err_t slc_cq_close(slc_cq_t cq);
SLC_API slc_err_t slc_cq_destroy(slc_cq_t cq);

/*
 * Extended Async Op (_async_ex) Storage & Completion Contracts:
 * - Exactly one of attrs->cq_or_null or callback (cb_or_null / done_cb_or_null) MUST be non-NULL.
 * - When returning SLC_PENDING, caller MUST keep `storage` alive until:
 *     (a) callback mode: the completion callback has been entered, OR
 *     (b) CQ mode: the corresponding event has been drained by slc_cq_drain(),
 *   AND all concurrent slc_op_cancel(*out_op) calls for that operation have returned.
 * - When returning SLC_OK or < 0, no callback/CQ event is emitted and `storage` is unused.
 * - Queued slc_lane_run_async_ex() leaf_fn obeys the same bounded short-leaf & re-entrancy contract
 *   as slc_lane_run_async() / slc_lane_run_async_prio(): MUST be bounded (for unbounded async
 *   chains, dispatch follow-ups from the CQ consumer) and MUST NOT call slc_group_destroy() on ANY
 *   group (own or cross-group), slc_committer_wait_all()/destroy(), or slc_engine_destroy().
 */
SLC_API slc_err_t slc_op_attrs_init(slc_op_attrs_t* attrs, size_t attrs_size);
SLC_API slc_err_t slc_gate_options_init(slc_gate_options_t* opts, size_t opts_size);
SLC_API slc_err_t slc_gate_create_ex(slc_engine_t eng, const slc_gate_options_t* opts,
                                     slc_gate_t* out_gate);
SLC_API slc_err_t slc_gate_acquire_async_ex(slc_gate_t gate, slc_group_t grp_or_null, uint32_t ordinal,
                                            slc_lane_class_t cls, int64_t est_bytes,
                                            const slc_op_attrs_t* attrs_or_null,
                                            slc_op_storage_t* storage,
                                            slc_gate_complete_fn_t cb_or_null, void* cb_or_cq_ctx,
                                            slc_lease_token_t* out_lease_if_ok, slc_op_t* out_op);

SLC_API slc_err_t slc_lane_options_init(slc_lane_options_t* opts, size_t opts_size);
SLC_API slc_err_t slc_lane_create_ex(slc_engine_t eng, const slc_lane_options_t* opts,
                                     slc_lane_t* out_lane);
SLC_API slc_err_t slc_lane_run_async_ex(slc_lane_t lane, slc_group_t grp_or_null, uint32_t ordinal,
                                        slc_lane_class_t cls, const slc_op_attrs_t* attrs_or_null,
                                        slc_op_storage_t* storage, slc_lane_leaf_fn_t leaf_fn,
                                        void* leaf_ctx, slc_lane_done_fn_t done_cb_or_null,
                                        void* done_or_cq_ctx, slc_err_t* out_leaf_rc_if_ok,
                                        slc_op_t* out_op);

SLC_API slc_err_t slc_group_notify_on_drained(slc_group_t grp, slc_cq_t cq, slc_cq_node_t* node,
                                              void* user_ctx, uint64_t user_tag);
SLC_API slc_err_t slc_committer_notify_on_done(slc_committer_t committer, slc_cq_t cq,
                                               slc_cq_node_t* node, void* user_ctx, uint64_t user_tag);

SLC_API slc_err_t slc_gate_get_latency(slc_gate_t gate, slc_latency_hist_t* out_wait_hist);
SLC_API slc_err_t slc_lane_get_latency(slc_lane_t lane, slc_latency_hist_t* out_wait_hist,
                                       slc_latency_hist_t* out_exec_hist);

/* --- SLUICE_1.4 Non-Blocking Probes, Intrusive Task Nodes & Dedicated Token-Mode ResourceLane --- */

/* Caller-provided inline intrusive task node for zero-malloc Engine/Group post (128B, align == 8).
 *
 * Initialization & Lifetime Contract:
 * 1. MUST be initialized exclusively (no concurrent init/post/submit on the same node) via
 *    slc_task_node_init(node, sizeof(*node)) before its first submission.
 * 2. Once initialized, MUST NOT be copied or moved by value (non-copyable / non-movable in place).
 *    Callers MUST NOT inspect or mutate internal opaque fields directly.
 * 3. Zero-initialized nodes (`slc_task_node_t n = {0};`) are safely rejected with SLC_ERR_INVALID_ARG.
 *    Passing uninitialized (indeterminate) bytes or forged bit patterns is unsupported and does NOT
 *    guarantee detection.
 *
 * Retirement & Failure Ownership Contract:
 * 4. On a successful submission (returning SLC_OK), the node storage itself is retired when a worker
 *    dequeues the task (before fn or destroy_ctx runs); once retired, the node is idle and reusable
 *    without re-calling slc_task_node_init().
 * 5. A negative return (< 0) from slc_engine_post_node() or slc_group_submit_node() transfers NO
 *    ownership of THIS call's task_ctx / destroy_ctx / lease_to_release. Only when THIS call itself
 *    armed the node and subsequently rolled back due to a later admission/enqueue failure does THIS
 *    call undo its own arm back to idle.
 * 6. CRITICAL: Receiving SLC_ERR_BUSY (or any negative error) NEVER proves that an earlier successful
 *    submission of the same node has retired! Submitting an already-armed node returns SLC_ERR_BUSY
 *    without modifying or retiring the earlier in-flight submission; callers MUST NOT free or reuse
 *    the node based on a failed submission return. Observe retirement of an earlier submission ONLY
 *    via worker entry into fn (or destroy_ctx on group cancel) or a later synchronized completion
 *    point (e.g., slc_group_wait_sync / SLC_CQ_EVENT_GROUP_DRAINED / slc_engine_destroy quiesce).
 * 7. Node retirement on worker dequeue covers ONLY the slc_task_node_t storage itself; task_ctx must
 *    remain valid until fn and destroy_ctx have completed. */
typedef struct slc_task_node_s {
    uint64_t opaque_init_tag; /* Read-only init marker (offset 0, 8B); never overlapped by placement-new */
#if defined(__cplusplus)
    alignas(8) unsigned char opaque_storage[120];
#elif defined(__STDC_VERSION__) && __STDC_VERSION__ >= 201112L
    _Alignas(8) unsigned char opaque_storage[120];
#elif defined(__GNUC__) || defined(__clang__)
    unsigned char opaque_storage[120] __attribute__((aligned(8)));
#elif defined(_MSC_VER)
    __declspec(align(8)) unsigned char opaque_storage[120];
#else
#error "slc_task_node_t requires C++11, C11, GCC/Clang, or MSVC aligned(8) support"
#endif
} slc_task_node_t;

SLC_API slc_err_t slc_task_node_init(slc_task_node_t* node, size_t node_size);
SLC_API slc_err_t slc_engine_post_node(slc_engine_t engine, slc_task_node_t* node,
                                       slc_priority_t prio, slc_lane_class_t lane_cls,
                                       slc_work_fn_t fn, void* task_ctx,
                                       void (*destroy_ctx)(void*));
SLC_API slc_err_t slc_group_submit_node(slc_group_t grp, slc_task_node_t* node,
                                        uint32_t ordinal, slc_priority_t prio,
                                        slc_gate_t release_gate_or_null,
                                        slc_lease_token_t lease_to_release,
                                        slc_work_fn_t fn, void* task_ctx,
                                        void (*destroy_ctx)(void*));

/* Bit layout: [63:44] 20b non-zero lane_tag | [43:20] 24b non-zero gen | [19:0] 20b permit_id.
 * 0 = invalid token. */
typedef uint64_t slc_permit_token_t;

typedef struct slc_lane_permit_s {
    slc_permit_token_t token;      /* offset 0,  8B */
    uint32_t           permit_id;  /* offset 8,  4B */
    uint32_t           reserved0;  /* offset 12, 4B (always 0) */
    void*              permit_ctx; /* offset 16, 8B (LP64/LLP64) / 4B (ILP32); valid strictly before release_permit */
} slc_lane_permit_t;

/* Zero-symbol C99 helper decoding (token, permit_id, permit_ctx) from SLC_CQ_EVENT_LANE_PERMIT.
 * - Pure, repeatable, NON-CONSUMING, NON-AUTHENTICATING decoder: takes `const slc_cq_event_t*`,
 *   does NOT mutate `*ev`, does NOT clear `ev->lease`, and does NOT verify token authenticity or
 *   lane ownership against any `slc_lane_t`.
 * - Zeroes *out_permit first if non-NULL.
 * - Returns SLC_ERR_INVALID_ARG if ev==NULL, out_permit==NULL, ev->kind!=SLC_CQ_EVENT_LANE_PERMIT,
 *   or (ev->op_ec == SLC_OK && ev->lease == 0u) [rejects zero-cleared / C++-consumed events; does
 *   NOT guard against re-decoding a retained non-zero copy — duplicate release is rejected by
 *   slc_lane_release_permit() with SLC_ERR_INVALID_ARG].
 * - Returns ev->op_ec (< 0) if the async acquire failed/cancelled/expired/closing.
 * - Returns SLC_OK with non-zero out_permit->token and stable out_permit->permit_ctx on grant. */
static inline slc_err_t slc_cq_event_extract_permit(const slc_cq_event_t* ev,
                                                    slc_lane_permit_t* out_permit) {
    if (out_permit != NULL) {
        out_permit->token = 0u;
        out_permit->permit_id = 0u;
        out_permit->reserved0 = 0u;
        out_permit->permit_ctx = NULL;
    }
    if (ev == NULL || out_permit == NULL || ev->kind != SLC_CQ_EVENT_LANE_PERMIT) {
        return SLC_ERR_INVALID_ARG;
    }
    if (ev->op_ec != SLC_OK) {
        return ev->op_ec;
    }
    if (ev->lease == 0u) {
        return SLC_ERR_INVALID_ARG;
    }
    {
        uint32_t lo32 = (uint32_t)ev->leaf_rc;
        uint64_t pbits = ((uint64_t)lo32) | (((uint64_t)ev->reserved) << 32);
        out_permit->token      = ev->lease;
        out_permit->permit_id  = (uint32_t)(ev->lease & UINT64_C(0xFFFFF));
        out_permit->permit_ctx = (void*)(uintptr_t)pbits;
    }
    return SLC_OK;
}

/* Strictly zero-wait (try_lock), zero-allocation, zero-callback probe (Class C; forbidden in wake_fn). */
SLC_API slc_err_t slc_gate_try_acquire(slc_gate_t gate, slc_group_t grp_or_null, uint32_t ordinal,
                                       slc_lane_class_t cls, int64_t est_bytes,
                                       slc_lease_token_t* out_lease);

/* Strictly zero-wait (try_lock), zero-allocation, zero-callback probe for Token-Mode Lane (Class C; forbidden in wake_fn). */
SLC_API slc_err_t slc_lane_try_acquire_permit(slc_lane_t lane, slc_group_t grp_or_null,
                                              uint32_t ordinal, slc_lane_class_t cls,
                                              slc_lane_permit_t* out_permit);

/* Zero-allocation CQ-only async permit acquisition for Token-Mode Lane (Class C; forbidden in wake_fn).
 * - Requires attrs != NULL && attrs->cq_or_null != NULL.
 * - Storage & CQ Lifetime Contracts:
 *   1. When returning SLC_PENDING, caller MUST keep `storage` alive until BOTH (a) the corresponding
 *      SLC_CQ_EVENT_LANE_PERMIT event has been drained via slc_cq_drain(), AND (b) all concurrent
 *      slc_op_cancel(*out_op) calls for that operation have returned.
 *   2. When returning SLC_OK or < 0, no CQ event is emitted and `storage` is unused.
 *   3. Before calling slc_cq_destroy(), callers MUST quiesce all un-bound concurrent calls to
 *      slc_lane_acquire_permit_async() targeting that CQ (in addition to all other CQ admission APIs).
 *   4. For SLC_CQ_EVENT_LANE_PERMIT with op_ec == SLC_OK, permit ownership transfers to the draining
 *      consumer, who MUST release it via slc_lane_release_permit(). `permit_ctx` is valid strictly
 *      before slc_lane_release_permit() is called. */
SLC_API slc_err_t slc_lane_acquire_permit_async(slc_lane_t lane, slc_group_t grp_or_null,
                                                uint32_t ordinal, slc_lane_class_t cls,
                                                const slc_op_attrs_t* attrs,
                                                slc_op_storage_t* storage,
                                                void* cq_ctx,
                                                slc_lane_permit_t* out_permit_if_ok,
                                                slc_op_t* out_op);

/* Releases a Token-Mode permit (Class C; forbidden in wake_fn).
 * - Runs 0 leaf_fn and 0 done_cb for this token op; each individual CQ wakeup link enqueue is O(1).
 * - NOT strictly zero-wait / wait-free or end-to-end O(1): acquires blocking Lane mutex, may sweep
 *   multiple cancelled/expired queued waiters in drain_fifo_locked(), and retirement may briefly yield
 *   for an in-flight slc_op_cancel() pin.
 * - Uniform C Exclusive-Ownership Destroy Contract applies to slc_lane_destroy(): callers MUST quiesce
 *   all bare-handle callers before destroying the lane handle. */
SLC_API slc_err_t slc_lane_release_permit(slc_lane_t lane, slc_permit_token_t token);

#ifdef __cplusplus
}
#endif

#endif /* SLUICE_SLUICE_C_H */
