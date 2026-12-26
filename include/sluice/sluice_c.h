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

#define SLC_VERSION_MAJOR               1u
#define SLC_VERSION_MINOR               4u
#define SLC_VERSION_PATCH               1u
#define SLC_VERSION_STRING              "1.4.1"

#define SLC_ABI_VERSION_1               0x00010000u
#define SLC_ABI_VERSION_1_1             0x00010100u
#define SLC_ABI_VERSION_1_2             0x00010200u
#define SLC_ABI_VERSION_1_3             0x00010300u
#define SLC_ABI_VERSION_1_4             0x00010400u
#define SLC_ABI_VERSION_1_5             0x00010500u
#define SLC_ABI_VERSION_1_6             0x00010600u
#define SLC_ABI_VERSION_1_7             0x00010700u
#define SLC_ABI_VERSION_1_8             0x00010800u
#define SLC_ABI_VERSION_1_9             0x00010900u
#define SLC_ABI_VERSION_1_10            0x00010A00u
#define SLC_STATS_ABI_VERSION           SLC_ABI_VERSION_1_1 /* Legacy stats layout version; kept 1.1 */
#define SLC_ENGINE_STATS_ABI_VERSION    SLC_ABI_VERSION_1_1
#define SLC_COMMITTER_STATS_ABI_VERSION SLC_ABI_VERSION_1_5 /* 1.1(32B) -> 1.5(56B) */
#define SLC_GROUP_STATS_ABI_VERSION     SLC_ABI_VERSION_1_5 /* 1.1(56B) -> 1.5(96B) */
#define SLC_GATE_STATS_ABI_VERSION      SLC_ABI_VERSION_1_3
#define SLC_LANE_STATS_ABI_VERSION      SLC_ABI_VERSION_1_5 /* 1.1(56B) -> 1.3(72B) -> 1.5(80B) */
#define SLC_CQ_STATS_ABI_VERSION        SLC_ABI_VERSION_1_7
#define SLC_LATENCY_HIST_ABI_VERSION    SLC_ABI_VERSION_1_3
#define SLC_ABI_MAJOR(ver)              (((uint32_t)(ver)) >> 16)
#define SLC_LANE_PRIO_DEFAULT           UINT64_C(0x7FFFFFFFFFFFFFFF) /* UINT64_MAX / 2 */

#define SLC_GROUP_STATE_OPEN    ((uint32_t)0u)
#define SLC_GROUP_STATE_SEALED  ((uint32_t)1u)
#define SLC_GROUP_STATE_DRAINED ((uint32_t)2u)

#define SLC_CQ_EVENT_GATE             ((uint32_t)1u)
#define SLC_CQ_EVENT_LANE             ((uint32_t)2u)
#define SLC_CQ_EVENT_USER_NODE        ((uint32_t)3u)
#define SLC_CQ_EVENT_GROUP_DRAINED    ((uint32_t)4u)
#define SLC_CQ_EVENT_COMMITTER_DONE   ((uint32_t)5u)
#define SLC_CQ_EVENT_LANE_PERMIT      ((uint32_t)6u)
#define SLC_CQ_EVENT_COMMITTER_READY  ((uint32_t)7u) /* SLUICE_1.5 MANUAL_PULL ready edge */
#define SLC_CQ_EVENT_TIMER            ((uint32_t)8u) /* SLUICE_1.7 one-shot timer fire/cancel/close */
#define SLC_CQ_EVENT_COMMITTER_WINDOW ((uint32_t)9u) /* SLUICE_1.8 one-shot producer window-entry watch */

#define SLC_CQ_FLAG_MORE            ((uint32_t)(1u << 0))
#define SLC_CQ_FLAG_TRANSIENT_EMPTY ((uint32_t)(1u << 1))

#define SLC_DEADLINE_MODE_LAZY      ((uint32_t)0u)
#define SLC_DEADLINE_MODE_ACTIVE    ((uint32_t)1u)

#define SLC_FLAG_LATENCY_HIST           ((uint32_t)(1u << 0))
#define SLC_FLAG_TRACE_OVERWRITE_OLDEST ((uint32_t)(1u << 1)) /* slc_engine_options_t::flags bit 1 (SLUICE_1.10) */
#define SLC_LANE_FLAG_PERMIT_TOKEN      ((uint32_t)(1u << 1)) /* ResourceLane dedicated token mode */
#define SLC_LATENCY_BUCKETS         24u

typedef int32_t  slc_err_t;         /* Fixed-width 4-byte signed status/error code on all ABIs */
typedef uint8_t  slc_priority_t;
typedef uint8_t  slc_lane_class_t;
typedef uint64_t slc_lease_token_t; /* One-shot generational token; 0 = invalid */

/* Fixed-width error & status codes */
#define SLC_OK                        ((slc_err_t)0)
#define SLC_PENDING                   ((slc_err_t)1)   /* Async op accepted; delivers completion once via callback or bound CQ */
#define SLC_COMMIT_OWNERSHIP_TAKEN    ((slc_err_t)2)   /* MANUAL_PULL sink_fn only: 1-to-1 artifact handoff to host */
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
#define SLC_LANE_KEEP                 ((slc_lane_class_t)0xFFu) /* For slc_gate_try_resize_lease: keep class */

/* SLUICE_1.5 OrderedCommitter drain modes */
#define SLC_COMMITTER_DRAIN_ENGINE_P0    ((uint32_t)0u)
#define SLC_COMMITTER_DRAIN_MANUAL_PULL  ((uint32_t)1u)

/* SLUICE_1.5 read-only thread context bitmask (returned by slc_thread_context_flags) */
#define SLC_THREAD_CTX_IN_WORKER         ((uint32_t)(1u << 0)) /* Current thread is an Engine worker (normal exec.fn has IN_WORKER only, NOT IN_CALLBACK) */
#define SLC_THREAD_CTX_IN_CALLBACK       ((uint32_t)(1u << 1)) /* Inside a Sluice-dispatched callback listed in the Universal Non-Blocking Callback Law (callback_depth > 0) */
#define SLC_THREAD_CTX_IN_TIMER          ((uint32_t)(1u << 2)) /* Current thread is an Engine TimerHeap thread */
#define SLC_THREAD_CTX_IN_WAKE_FN        ((uint32_t)(1u << 3)) /* Inside CompletionQueue wake_fn (implies IN_CALLBACK; no slc_* re-entry except slc_thread_context_flags) */
#define SLC_THREAD_CTX_IN_COMMITTER_CB   ((uint32_t)(1u << 4)) /* Inside OrderedCommitter sink_fn / destroy_artifact (implies IN_CALLBACK) */

/*
 * Ownership Four-State Contract:
 * 1. Submission returning SLC_OK or SLC_PENDING transfers ownership of task_ctx / artifact /
 *    lease_to_release into the library; each accepted item is retired exactly once:
 *    - task_ctx / lease_to_release / ENGINE_P0 artifact: retired exactly once by the library
 *      (gate lease released once; if a non-NULL destroy_ctx / destroy_artifact callback was
 *      supplied, it is invoked exactly once upon retirement; if NULL, the library invokes no
 *      destructor callback — callers with resources requiring cleanup on skip/close/destroy
 *      MUST supply a non-NULL destructor callback).
 *    - MANUAL_PULL OrderedCommitter artifact (SLUICE_1.5): retired exactly once either by the
 *      library (on SLC_OK, fatal sink error, close, or destroy — invoking destroy_artifact
 *      exactly once if non-NULL, or no-op if NULL) OR by sink_fn returning
 *      SLC_COMMIT_OWNERSHIP_TAKEN (2), which transfers 1-to-1 ownership to the host (library
 *      does NOT call destroy_artifact; host MUST destroy it).
 * 2. Submission returning < 0 transfers NO ownership; the caller retains responsibility for
 *    freeing task_ctx, artifact, and lease_to_release (exception: in a genuine POSIX fork() child
 *    process returning SLC_ERR_FORK_POISONED after wake_fn forked during MANUAL_PULL READY
 *    notification, the child MUST NOT re-adopt inherited artifacts and MUST call exec/_exit; in
 *    a normal non-forked process, slc_committer_try_submit() maps any pre-existing cached sink
 *    error of SLC_ERR_FORK_POISONED to SLC_ERR_INTERNAL so SLC_ERR_FORK_POISONED from
 *    try_submit() unambiguously indicates an actual forked child process).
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
typedef struct slc_timer_s*      slc_timer_t;      /* Reusable one-shot Timer handle (SLUICE_1.7) */

typedef void (*slc_cq_wake_fn_t)(void* wake_ctx);

/* Caller-provided inline storage for zero-malloc async op (alignment 8, 256B) */
typedef struct slc_op_storage_s {
#if defined(_MSC_VER) && defined(_M_IX86)
    __declspec(align(8)) uint64_t opaque[32];
#else
    uint64_t opaque[32];
#endif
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
    /* SLUICE_1.6 tail extension (bytes [40, 48)) */
    uint64_t trace_id;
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
    /* SLUICE_1.9 tail extensions (bytes [64, 72)) */
    uint32_t max_cancel_groups;    /* 0 = default (min(max_waiters_total, 4096), min 32); [1, 1u << 20] exact prealloc */
    uint32_t reserved2;            /* Must be 0 */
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
    /* SLUICE_1.9 tail extensions (bytes [40, 48) on LP64/LLP64, [36, 44) on ILP32) */
    uint32_t              max_cancel_groups; /* 0 = default (min(max_waiters_total, 4096), min 32); [1, 1u << 20] exact prealloc */
    uint32_t              reserved0;         /* Must be 0 */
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
    /* SLUICE_1.6 tail extensions (bytes [64, 72) on LP64/LLP64, [40, 48) on ILP32) */
    uint32_t trace_ring_capacity; /* 0 = disabled (0 alloc); else power-of-2 in [64, 1u << 20] */
    uint32_t trace_init_mask;     /* Initial SLC_TRACE_MASK_*; MUST be 0 when trace_ring_capacity == 0 */
    /* SLUICE_1.7 tail extensions (bytes [72, 80) on LP64/LLP64, [48, 56) on ILP32) */
    uint32_t flags;               /* 0 or SLC_FLAG_LATENCY_HIST (1u << 0) */
    uint32_t reserved0;           /* Must be 0 */
} slc_engine_options_t;

/* Version & diagnostics */
SLC_API uint32_t    slc_abi_version(void);
SLC_API const char* slc_err_str(slc_err_t code);

/* Explicit ABI-sized struct initializers */
SLC_API slc_err_t slc_engine_options_init(slc_engine_options_t* opts, size_t opts_size);
SLC_API slc_err_t slc_slot_workspace_ops_init(slc_slot_workspace_ops_t* ops, size_t ops_size);
SLC_API slc_err_t slc_lane_ops_init(slc_lane_ops_t* ops, size_t ops_size);

/*
 * Universal Non-Blocking Callback & Worker-Wait Law (SLUICE_1.3 / SLUICE_1.5):
 * Sluice enforces a uniform deadlock-prevention boundary across all Sluice-dispatched user callbacks
 * (WorkerSlot ops.init / ops.destroy / ops.on_task_enter / ops.on_task_leave, task destroy_ctx,
 * ByteGate complete_fn, ResourceLane leaf_fn / done_cb / init_permit / destroy_permit,
 * OrderedCommitter sink_fn / destroy_artifact, CompletionQueue wake_fn, TaskGroup poll_fn,
 * Engine broadcast_closing_to_children dispatch — all of which set SLC_THREAD_CTX_IN_CALLBACK —
 * and any TimerHeap thread, which sets SLC_THREAD_CTX_IN_TIMER).
 * Normal Engine worker task bodies (`slc_work_fn_t` posted via slc_engine_post[_node] or
 * slc_group_submit[_node]) are deliberately NOT Sluice callbacks: they run with
 * SLC_THREAD_CTX_IN_WORKER set and SLC_THREAD_CTX_IN_CALLBACK clear (0).
 * - Class A (Destroy / Drain-Wait APIs): slc_engine_destroy, slc_group_wait_sync, slc_group_destroy,
 *   slc_committer_wait_all, slc_committer_destroy, slc_gate_destroy, slc_lane_destroy, and
 *   slc_cq_destroy MUST NOT be called from ANY Sluice worker thread (IN_WORKER) or ANY Sluice
 *   callback / TimerHeap thread (IN_CALLBACK | IN_TIMER). After basic argument and fork validation,
 *   calling them from those contexts unconditionally returns SLC_ERR_WOULD_DEADLOCK without mutating
 *   state or waiting (even if already Drained/done), except same-engine worker/timer calling
 *   slc_engine_destroy which returns SLC_ERR_SELF_DESTROY.
 * - Class B (Blocking Acquire / Run / Submit APIs) & MANUAL_PULL Drain:
 *   slc_gate_acquire_sync, slc_lane_run_sync, slc_lane_run_sync_prio, slc_committer_submit, and
 *   slc_committer_drain_ready MUST NOT be called from ANY Sluice callback / TimerHeap thread
 *   ((slc_thread_context_flags() & (SLC_THREAD_CTX_IN_CALLBACK | SLC_THREAD_CTX_IN_TIMER)) != 0;
 *   returns SLC_ERR_WOULD_DEADLOCK after basic argument and fork validation).
 *   Normal (non-callback) Engine worker tasks (IN_WORKER only, IN_CALLBACK == 0) MAY call Class B
 *   APIs subject to the pool-starvation guards (1)-(3) below (and MAY call slc_committer_drain_ready
 *   since it never waits on cv_), preserving full SLUICE_1.0..1.4 backward compatibility:
 *   (1) a foreign-engine worker attempting to block on a full OrderedCommitter window returns
 *       SLC_ERR_WOULD_DEADLOCK;
 *   (2) a worker whose slow-path block in slc_gate_acquire_sync, slc_lane_run_sync[_prio], or
 *       full-window slc_committer_submit (for BOTH ENGINE_P0 and MANUAL_PULL modes) would park
 *       the LAST unblocked worker of its Engine returns SLC_ERR_WOULD_DEADLOCK whenever the call
 *       requires in-pool drain progress (any full-window slc_committer_submit, preventing deadlock
 *       against either a P0 drain task or a same-pool P1 MANUAL_PULL drainer; single-worker
 *       MANUAL_PULL producers should use non-blocking slc_committer_try_submit), another worker
 *       of that Engine is already blocked waiting on drain/P0 progress, or that Engine already
 *       has queued P0 work (e.g., an enqueued OrderedCommitter drain task);
 *   (3) single-worker / all-worker parking in Gate/Lane slow paths is permitted only when no
 *       committer/P0 waiter or queued P0 task exists on that Engine, in which case the caller MUST
 *       guarantee forward progress from outside that Engine's worker pool rather than via a task
 *       posted to that pool after all workers have parked.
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
 * - 64-bit error/stop ordinal narrowing (SLUICE_1.5): for 64-bit committers created with
 *   slc_committer_create_ex(), if a fatal sink error or engine close stops at an ordinal > UINT32_MAX,
 *   slc_committer_wait_all() saturates *out_err_ord to UINT32_MAX (never truncating low 32 bits).
 *   Callers obtain the exact 64-bit failing/stopped ordinal from terminal
 *   slc_committer_get_stats()->next_commit_ord_64 (not advanced on failure/close).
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
 * SLUICE_1.1 / 1.3 / 1.5 Lock-Free Read-Only Observation Snapshots:
 * - When out_stats is non-NULL, it MUST point to at least 4 readable bytes for struct_size
 *   (and when struct_size >= 8, readable abi_version at offset [4, 8)). Callers SHOULD
 *   zero-initialize the struct and set struct_size = sizeof(*out_stats) and abi_version =
 *   SLC_<TYPE>_STATS_ABI_VERSION (any major-1 version is accepted: SLC_ABI_MAJOR(ver) == 1).
 *   For ABI compatibility with legacy callers whose older slc_committer_stats_t (32B) had
 *   4-byte alignment, the library reads and writes caller stats buffers strictly bytewise
 *   (alignment 1 via memcpy) without assuming 8-byte alignment on the caller pointer.
 *   Note (C99 §6.3.2.3p7): library-side bytewise writeback protects pre-existing legacy ABI
 *   callers compiled against 4-byte-aligned v1.1..v1.4 headers; new C99 callers passing a
 *   freshly allocated buffer with the v1.5 slc_committer_stats_t* type should ensure natural
 *   8-byte alignment to avoid C99 pointer-cast alignment UB on the caller side.
 * - abi_version is an in/out layout version field: the library writes back the version
 *   matching the floored copied prefix (floored to the last complete field boundary <= struct_size),
 *   while struct_size is preserved unchanged and bytes beyond struct_size are untouched:
 *     - slc_engine_stats_t:    SLC_ABI_VERSION_1_1 (all copied prefixes).
 *     - slc_gate_stats_t:      SLC_ABI_VERSION_1_1 when copied prefix <= 80B,
 *                              SLC_ABI_VERSION_1_3 when copied prefix > 80B.
 *     - slc_committer_stats_t: SLC_ABI_VERSION_1_1 when copied prefix <= 32B (first complete
 *                              v1.5 extension field total_items_64 ends at 40B, so struct_size
 *                              in [33, 39] floors to 32B and still writes back 1.1),
 *                              SLC_ABI_VERSION_1_5 when copied prefix >= 40B (56B full layout).
 *     - slc_group_stats_t:     SLC_ABI_VERSION_1_1 when copied prefix <= 56B,
 *                              SLC_ABI_VERSION_1_5 when copied prefix > 56B (96B layout).
 *     - slc_lane_stats_t:      SLC_ABI_VERSION_1_1 when copied prefix <= 56B,
 *                              SLC_ABI_VERSION_1_3 when 56B < copied prefix <= 72B,
 *                              SLC_ABI_VERSION_1_5 when copied prefix > 72B (80B layout).
 *   Callers MUST NOT assert stats.abi_version == slc_abi_version().
 *   IMPORTANT (partial intermediate prefixes): the written-back abi_version identifies the layout
 *   generation of the copied prefix, NOT that the entire tail of that generation fit into
 *   struct_size (e.g., passing 40B for slc_committer_stats_t writes back SLC_ABI_VERSION_1_5
 *   while leaving [40, 56) unwritten, whereas passing 36B floors to 32B and writes back 1.1).
 *   Callers passing a partial intermediate struct_size MUST read an extension field ONLY when
 *   BOTH the written-back abi_version covers that generation AND
 *   (offsetof(T, field) + sizeof(field)) <= struct_size.
 * - All slc_*_get_stats() functions are lock-free and allocation-free (acquire NO library mutexes
 *   and perform ZERO heap allocations; safe to call from worker/sink/leaf callbacks or concurrent
 *   observer threads) and return best-effort point-in-time instantaneous snapshots (NOT cross-field
 *   linearization primitives across independent counters; callers computing derived differences
 *   such as submitted_tasks - completed_tasks MUST use saturating subtraction), with the following
 *   explicit pairwise/ordering guarantees:
 *     - slc_gate_stats_t: (total_bytes, fast_reserve_bytes) are read consistently via a lock-free
 *       pre-allocated two-slot double-buffered atomic snapshot (writer populates only the inactive
 *       slot under ByteGateCore::mu_ and release-publishes the active version; a preempted writer
 *       NEVER blocks readers, and a reader retries only if a concurrent writer completes a full
 *       set_budget publication), guaranteeing 0 <= fast_reserve_bytes <= total_bytes on every
 *       snapshot. F-4 set_budget() eviction of oversized ops due purely to SLC_ERR_OVER_BUDGET
 *       does NOT increment total_cancellations (only genuine op/group cancellations and closing
 *       increment total_cancellations).
 *     - slc_lane_stats_t: (active_limit_k, fast_reserve_k) are read tear-free from a single
 *       64-bit lock-free atomic, guaranteeing 0 <= fast_reserve_k <= active_limit_k <= capacity_k.
 *     - slc_group_stats_t: each (err, ord) pair (min_task_*, first_task_*, term_*) is read
 *       tear-free from a single 64-bit lock-free atomic; skipped_cancelled_tasks <= completed_tasks
 *       holds on every concurrent lock-free snapshot (writer increments completed before release-
 *       incrementing skipped; reader acquire-loads state, then acquire-loads skipped, then loads
 *       completed). All 5 transitions to SLC_GROUP_STATE_DRAINED release-publish state so a reader
 *       observing state == SLC_GROUP_STATE_DRAINED sees final completed_tasks and
 *       skipped_cancelled_tasks; however, submitted_tasks is incremented outside GroupCore::mu_
 *       after engine post returns, so a single snapshot's state == DRAINED alone does NOT prove
 *       quiescence of submitted_tasks. To assert the post-quiescence accounting equation
 *       (executed + skipped_cancelled_tasks == completed_tasks == submitted_tasks), callers MUST
 *       synchronize all concurrent submit/submit_node returns AND confirm drainage via
 *       slc_group_wait_sync() or SLC_CQ_EVENT_GROUP_DRAINED, and THEN take a subsequent
 *       slc_group_get_stats() snapshot.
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
    uint32_t struct_size;            /* offset 0,  4B */
    uint32_t abi_version;            /* offset 4,  4B */
    uint32_t capacity_k;             /* offset 8,  4B: fixed physical slot capacity */
    uint32_t fast_reserve_k;         /* offset 12, 4B: tear-free paired with active_limit_k */
    uint32_t active_permits;         /* offset 16, 4B */
    uint32_t reserved0;              /* offset 20, 4B */
    uint64_t queued_fast;            /* offset 24, 8B */
    uint64_t queued_slow;            /* offset 32, 8B */
    uint64_t total_runs;             /* offset 40, 8B */
    uint64_t total_cancellations;    /* offset 48, 8B (SLUICE_1.1 endpoint = 56B) */
    /* SLUICE_1.3 tail extensions (bytes [56, 72)) */
    uint64_t total_overloaded;       /* offset 56, 8B */
    uint64_t total_deadline_expired; /* offset 64, 8B (SLUICE_1.3 endpoint = 72B) */
    /* SLUICE_1.5 tail extensions (bytes [72, 80)) */
    uint32_t active_limit_k;         /* offset 72, 4B: current soft concurrency limit (<= capacity_k) */
    uint32_t reserved1;              /* offset 76, 4B: always 0 (SLUICE_1.5 endpoint = 80B) */
} slc_lane_stats_t;

typedef struct slc_committer_stats_s {
    uint32_t struct_size;            /* offset 0,  4B */
    uint32_t abi_version;            /* offset 4,  4B */
    uint32_t total_items;            /* offset 8,  4B: saturates to UINT32_MAX if total_items_64 > UINT32_MAX */
    uint32_t window_size;            /* offset 12, 4B */
    uint32_t next_commit_ord;        /* offset 16, 4B: saturates to UINT32_MAX if next_commit_ord_64 > UINT32_MAX */
    uint32_t buffered_items;         /* offset 20, 4B */
    uint32_t failed;                 /* offset 24, 4B */
    uint32_t done;                   /* offset 28, 4B (SLUICE_1.1 endpoint = 32B) */
    /* SLUICE_1.5 tail extensions (bytes [32, 56)) */
    uint64_t total_items_64;         /* offset 32, 8B: exact 64-bit bound (0 while unbounded & !finished) */
    uint64_t next_commit_ord_64;     /* offset 40, 8B: exact 64-bit next commit / terminal stop ordinal */
    uint32_t finished;               /* offset 48, 4B: 1 if bounded or slc_committer_finish() succeeded */
    uint32_t drain_mode;             /* offset 52, 4B: SLC_COMMITTER_DRAIN_ENGINE_P0(0) or MANUAL_PULL(1) (56B) */
} slc_committer_stats_t;

typedef struct slc_group_stats_s {
    uint32_t  struct_size;             /* offset 0,  4B */
    uint32_t  abi_version;             /* offset 4,  4B */
    uint32_t  state;                   /* offset 8,  4B */
    uint32_t  cancel_active;           /* offset 12, 4B */
    uint32_t  cancel_from_ordinal;     /* offset 16, 4B */
    uint32_t  has_task_err;            /* offset 20, 4B */
    uint64_t  active_tickets;          /* offset 24, 8B */
    uint64_t  pending_ops;             /* offset 32, 8B */
    uint64_t  submitted_tasks;         /* offset 40, 8B */
    uint64_t  completed_tasks;         /* offset 48, 8B (SLUICE_1.1 endpoint = 56B) */
    /* SLUICE_1.5 tail extensions (bytes [56, 96)) */
    uint64_t  reported_error_count;    /* offset 56, 8B: total valid slc_group_report_error() calls */
    uint64_t  skipped_cancelled_tasks; /* offset 64, 8B: completed tasks skipped at try_begin_task due to suffix cancel */
    slc_err_t min_task_err;            /* offset 72, 4B: min-ordinal task error (SLC_OK if none; tear-free with ord) */
    uint32_t  min_task_err_ord;        /* offset 76, 4B: ordinal of min_task_err (0 if none; first mutex winner on tie) */
    slc_err_t first_task_err;          /* offset 80, 4B: first task error recorded in GroupCore::mu_ linearization order */
    uint32_t  first_task_err_ord;      /* offset 84, 4B: ordinal of first_task_err (0 if none; tear-free with err) */
    slc_err_t term_reason;             /* offset 88, 4B: winning external cancel reason (TIMEOUT > others; SLC_OK if none) */
    uint32_t  term_ord;                /* offset 92, 4B: from_ordinal of winning term_reason (0 if none; 96B endpoint) */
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
 *    before its first submission or binding (including slc_committer_create_ex ready_node_or_null);
 *    once its event is drained from the CQ, an ordinary node is idle and may be reused without
 *    re-calling slc_cq_node_init(). EXCEPTION (SLUICE_1.5): a ready_node_or_null persistently
 *    bound to an OrderedCommitter via slc_committer_create_ex() MUST NOT be repurposed for any
 *    other operation even when idle/drained, until the committer's three-lifetime retirement
 *    protocol (see slc_committer_create_ex()) completes.
 * 2. slc_cq_drain() is strictly single-consumer (never call concurrently from multiple threads).
 *    When (*out_flags & SLC_CQ_FLAG_MORE) != 0, the consumer MUST re-drain before parking.
 *    When (*out_flags & SLC_CQ_FLAG_TRANSIENT_EMPTY) != 0 and a wake_fn is registered, the
 *    consumer may park and rely on the producer's wakeup (or re-drain if no wake_fn is set).
 * 3. wake_fn MUST be noexcept, strictly non-blocking (never acquire locks that can block on the
 *    consumer), and MUST NOT re-enter any Sluice API except read-only slc_thread_context_flags().
 *    Note: prohibiting Class C APIs (try_submit/finish/try_resize_lease/set_budget/set_limit)
 *    inside wake_fn (SLC_THREAD_CTX_IN_WAKE_FN) is a caller precondition (not runtime-rejected
 *    with SLC_ERR_WOULD_DEADLOCK; callers may query slc_thread_context_flags() if uncertain).
 *    wake_ctx MUST remain valid until slc_cq_destroy() returns SLC_OK.
 * 4. Before calling slc_cq_destroy(), callers MUST quiesce all external concurrent calls that
 *    read the raw slc_cq_t handle — including slc_cq_post/drain/close AND indirect admission APIs
 *    that inspect the CQ before acquiring a binding (slc_gate_acquire_async_ex,
 *    slc_lane_run_async_ex, slc_lane_acquire_permit_async, slc_group_notify_on_drained,
 *    slc_committer_notify_on_done, slc_committer_create_ex) — destroy any OrderedCommitter holding
 *    a long-lived ready_cq_or_null binding, and drain all bound operations/events (returns
 *    SLC_ERR_BUSY if any bound op, ready_cq_or_null committer binding, or queued event remains).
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

/* --- SLUICE_1.5 Streaming OrderedCommitter, Atomic Lease Resize, Dynamic Governance & Context Query --- */

typedef slc_err_t (*slc_commit_sink64_fn_t)(uint64_t ordinal, void* artifact, void* sink_ctx);

typedef struct slc_committer_options_s {
    uint32_t               struct_size;             /* offset 0,  4B */
    uint32_t               abi_version;             /* offset 4,  4B */
    uint64_t               total_items;             /* offset 8,  8B: 0 = unbounded until slc_committer_finish() */
    uint32_t               max_reorder_window;      /* offset 16, 4B: MUST be >= 1 */
    uint32_t               drain_mode;              /* offset 20, 4B: ENGINE_P0(0) or MANUAL_PULL(1) */
    slc_commit_sink64_fn_t sink_fn;                 /* offset 24 (64b/32b): MUST be non-NULL */
    void                 (*destroy_artifact)(void*);/* offset 32 (64b) / 28 (32b): optional */
    void*                  sink_ctx;                /* offset 40 (64b) / 32 (32b): optional */
    slc_cq_t               ready_cq_or_null;        /* offset 48 (64b) / 36 (32b): MANUAL_PULL only; paired with ready_node */
    slc_cq_node_t*         ready_node_or_null;      /* offset 56 (64b) / 40 (32b): initialized, pinned, dedicated to this committer */
    void*                  ready_user_ctx;          /* offset 64 (64b) / 44 (32b): delivered in SLC_CQ_EVENT_COMMITTER_READY */
    uint64_t               ready_user_tag;          /* offset 72 (64b) / 48 (32b): delivered in SLC_CQ_EVENT_COMMITTER_READY */
    uint32_t               flags;                   /* offset 80 (64b) / 56 (32b): MUST be 0 in SLUICE_1.5 */
    uint32_t               reserved0;               /* offset 84 (64b) / 60 (32b): MUST be 0 (88B LP64/LLP64, 64B ILP32) */
    /* SLUICE_1.9 tail extensions (bytes [88, 96) on LP64/LLP64, [64, 72) on ILP32) */
    uint32_t               max_window_watches;      /* 0 = default 16 inline slots (0 extra heap alloc); [1, 4096] preallocated at create_ex */
    uint32_t               reserved1;               /* Must be 0 */
} slc_committer_options_t;

/* 1-5) Streaming Unbounded & MANUAL_PULL OrderedCommitter
 *
 * MANUAL_PULL ready_cq_or_null / ready_node_or_null Exclusivity & Retirement Contract:
 * - Precondition (CQ Safety Contract #1): ready_node_or_null MUST have been initialized via
 *   slc_cq_node_init(node, sizeof(*node)), be 8-byte aligned, and be Idle prior to create_ex().
 * - Whole-binding exclusivity: from create_ex() until full retirement below, ready_node_or_null
 *   MUST remain at a fixed address and be dedicated EXCLUSIVELY to this single OrderedCommitter
 *   (MUST NOT be passed to slc_committer_notify_on_done(), slc_group_notify_on_drained(),
 *   slc_cq_post(), or another committer; same-instance notify_on_done() rejects it with
 *   SLC_ERR_INVALID_ARG).
 * - Long-lived CQ binding: create_ex() acquires a persistent binding on ready_cq_or_null (causing
 *   slc_cq_destroy() to return SLC_ERR_BUSY while the committer lives) and releases it inside
 *   slc_committer_destroy() after all drain_ready() / cleanup paths exit.
 * - Mandatory Three-Lifetime Retirement Protocol (NEVER conflate committer destroy,
 *   node last-access, host user_ctx dispatch completion, and publisher enqueue_link() P3-P4 exit!):
 *     (1) Quiesce bare-handle calls: stop and synchronize all concurrent committer calls
 *         (try_submit/submit/finish/drain_ready/stats/notify_on_done), then call
 *         slc_committer_destroy(comm) and verify SLC_OK.
 *         What destroy()==SLC_OK DOES guarantee: no new READY events will be armed/enqueued, the
 *         persistent ready_cq binding has been released, and if destroy() itself transitioned
 *         done_=true and a DONE node was successfully registered via slc_committer_notify_on_done(),
 *         it enqueued SLC_CQ_EVENT_COMMITTER_DONE before returning.
 *         What destroy()==SLC_OK does NOT guarantee: it does NOT wait for an earlier detached
 *         DONE publisher (drain_loop() or broadcast_closing_to_children() Step 2/3) to complete
 *         its out-of-lock enqueue_link(), nor does it guarantee previously enqueued READY/DONE
 *         events have been popped or finished host dispatch.
 *     (2) Lifetime A — Node library last-access (safe point to free/repurpose ready_node_or_null
 *         and done_node):
 *         (a) done_node: popping that exact SLC_CQ_EVENT_COMMITTER_DONE event from slc_cq_drain()
 *             proves CompletionQueueCore::enqueue_link() passed P2 (producer's last access to the
 *             node) AND fill_event_and_detach() wrote kIdle (library consumer's last access to
 *             the node). Note: popping DONE does NOT prove the publisher has returned from
 *             enqueue_link() P3 (wake_fn) or P4 (ww_ release)!
 *         (b) ready_node_or_null: after Step 1 destroy()==SLC_OK, either pop a post-destroy FIFO
 *             user fence posted via slc_cq_post() on ready_cq_or_null (works on shared or dedicated
 *             CQs — on a shared ready_cq, slc_cq_close() MUST NOT be called until ALL committers
 *             have successfully posted their retirement fences via slc_cq_post()), OR on a
 *             dedicated CQ drain until slc_cq_close() + slc_cq_destroy() == SLC_OK.
 *             Either proves every pre-destroy READY event has passed P2 and written kIdle.
 *     (3) Lifetime B — Host payload / user_ctx dispatch completion (safe point to free user_ctx):
 *         - Synchronous single-consumer FIFO host (a host drain loop that runs every event's
 *           callback synchronously in FIFO order before processing the next event): finishing
 *           synchronous dispatch of every registered DONE event AND the post-destroy FIFO fence
 *           on ready_cq_or_null proves all prior READY/DONE callbacks have exited (a dedicated
 *           CQ's slc_cq_destroy()==SLC_OK alone does NOT prove host dispatch completion because
 *           slc_cq_drain() decrements the active-node count when copying events out!).
 *         - Asynchronous handoff host (copies ev.user_ctx out of slc_cq_drain() and dispatches it
 *           on another thread/executor): neither a CQ FIFO fence nor slc_cq_destroy()==SLC_OK
 *           proves handed-off handlers have exited; the host MUST explicitly wait for / join all
 *           handed-off READY and DONE handlers before freeing user_ctx payloads.
 *     (4) Lifetime C — CQ handle, wake_ctx, and in-flight publisher P3/P4 exit (CQ Safety #3/#4):
 *         - Even after Steps 2 and 3, a publisher may still be executing enqueue_link() P3
 *           (wake_fn_(wake_ctx_)) or P4 (ww_ decrement). Note that slc_cq_destroy() returns
 *           SLC_ERR_BUSY immediately if (bs_ & ~kClosed) != 0 (i.e. any active binding or queued
 *           event remains; it does NOT wait for active bindings/events to drain — only once all
 *           bindings and queued events are drained so (bs_ & ~kClosed) == 0 does it wait for
 *           ww_ == 0). Calling slc_cq_close() (after all shared-CQ retirement fences are posted)
 *           and draining until slc_cq_destroy(cq) == SLC_OK is the SOLE sufficient proof that this
 *           CQ instance and its publishers will no longer access this CQ or wake_ctx. Freeing
 *           wake_ctx is safe only when wake_ctx is dedicated exclusively to this CQ (or every
 *           other CQ sharing wake_ctx has also returned SLC_OK from slc_cq_destroy()) AND all
 *           host-side in-flight references to wake_ctx have drained.
 */
SLC_API slc_err_t slc_committer_options_init(slc_committer_options_t* opts, size_t opts_size);
SLC_API slc_err_t slc_committer_create_ex(slc_engine_t eng, const slc_committer_options_t* opts,
                                          slc_committer_t* out_committer);

/* Zero-allocation, no-capacity-wait 64-bit submission (Class C; 0 cv_.wait, acquires short internal
 * mutex(es) — NOT lock-free/try_lock; forbidden in wake_fn).
 * - Works in BOTH ENGINE_P0 (embedded slc_task_node_t; 0 heap alloc; atomic post+commit under mu_)
 *   and MANUAL_PULL modes.
 * - Rejects ordinal == UINT64_MAX, duplicate, already-committed, in-flight, or >= total_items
 *   (once bounded/finished) with SLC_ERR_INVALID_ARG.
 * - Pre-commit rejection when committer already failed (zero ownership transfer): returns the
 *   stored fatal error err_, EXCEPT when err_ == SLC_ERR_FORK_POISONED (returned by an earlier
 *   sink_fn in a normal non-forked process), which try_submit() maps to SLC_ERR_INTERNAL so that
 *   SLC_ERR_FORK_POISONED from try_submit() exclusively indicates a real POSIX fork() child
 *   (terminal wait_all(), COMMITTER_DONE, drain_ready(), finish(), and legacy submit() preserve
 *   the original err_ unchanged).
 * - Returns SLC_ERR_BUSY when (ordinal - next_commit_ord) >= window_size (0 ownership transfer).
 * - Returns SLC_OK iff artifact ownership transferred to the committer. */
SLC_API slc_err_t slc_committer_try_submit(slc_committer_t committer, uint64_t ordinal, void* artifact);

/* Seals an unbounded (total_items == 0) committer with final_total_items (Class C; 0 heap alloc,
 * 0 cv_.wait, acquires short internal mutex; forbidden in wake_fn by caller precondition; safe inside sink_fn).
 * - Precedence: returns SLC_ERR_INVALID_ARG on bounded committers; otherwise if the committer has
 *   already failed, returns the cached fatal error first (without masking it even if called again
 *   with a different final_total_items); otherwise checks repeat sealing (idempotent returning
 *   SLC_OK when final_total_items matches, SLC_ERR_INVALID_ARG on mismatch), engine closing
 *   (SLC_ERR_ENGINE_CLOSING), and final_total_items < max_accepted_total (SLC_ERR_INVALID_ARG,
 *   zero state mutation).
 * - Immediately transitions to done (and, if a DONE node was successfully registered via
 *   slc_committer_notify_on_done(), emits SLC_CQ_EVENT_COMMITTER_DONE) when next_commit_ord ==
 *   final_total_items (including empty stream finish(0)) and no drain is currently active. */
SLC_API slc_err_t slc_committer_finish(slc_committer_t committer, uint64_t final_total_items);

/* Strictly single-consumer no-capacity-wait pull drain (MANUAL_PULL mode only; 0 heap alloc,
 * 0 cv_.wait, acquires short internal mutex outside sink_fn/destroy_artifact — NOT try_lock).
 * - max_items MUST be >= 1 (pass UINT32_MAX to drain all contiguous ready items); out_drained may be NULL.
 * - Returns SLC_ERR_INVALID_ARG on ENGINE_P0 committers or max_items == 0.
 * - Returns SLC_ERR_WOULD_DEADLOCK if called from ANY Sluice callback or TimerHeap thread.
 * - Acquires the short internal mutex; if it observes another active drain_ready() invocation
 *   (drain_active_ == true), releases the mutex and returns SLC_ERR_BUSY without mutating state
 *   (does not guarantee SLC_ERR_BUSY for arbitrary overlapping wall-clock intervals that serialize
 *   cleanly on the mutex). Also returns SLC_ERR_BUSY if sink_fn returns SLC_ERR_BUSY (transient
 *   backpressure: slot retained unchanged, cursor contract applies, 0 destroy_artifact, *out_drained
 *   reports items committed earlier in this call).
 * - Backpressure (SLC_ERR_BUSY) continuation contract: when sink_fn returns SLC_ERR_BUSY after
 *   the host consumed a READY edge, the library does NOT re-arm a new SLC_CQ_EVENT_COMMITTER_READY
 *   event (the head item was already ready). The host MUST re-invoke slc_committer_drain_ready()
 *   once downstream becomes writable again.
 * - Truncation re-arm & consumer continuation contract: when drain_ready() returns SLC_OK with
 *   *out_drained == max_items and the new head slot is already present (non-terminal), if
 *   ready_cq_or_null != NULL the library attempts to re-arm one SLC_CQ_EVENT_COMMITTER_READY edge
 *   (coalesced if a prior READY is still queued). Consumers SHOULD also loop/re-schedule without
 *   waiting for a new READY whenever return == SLC_OK && *out_drained == max_items (after checking
 *   cancellation/done), ensuring forward progress even without a READY CQ or under coalescing.
 * - Four-state MANUAL_PULL sink_fn contract:
 *     (1) SLC_OK: advance next_commit_ord, invoke destroy_artifact(art) once if non-NULL,
 *         ++*out_drained (consumes 1 batch unit), continue.
 *     (2) SLC_COMMIT_OWNERSHIP_TAKEN (2): advance next_commit_ord, DO NOT call destroy_artifact(art),
 *         ++*out_drained (consumes 1 batch unit — identical counting to SLC_OK; 1-to-1 ownership
 *         transfer; host MUST preserve outbound FIFO order for subsequent items).
 *     (3) SLC_ERR_BUSY: if slc_engine_request_close() has already taken effect (engine closing
 *         observed when drain_ready() re-acquires its internal lock after sink_fn returns, or
 *         closing broadcast already reached the committer), drain_ready() destroys all buffered
 *         slots once (if destroy_artifact != NULL), transitions to done (emitting
 *         SLC_CQ_EVENT_COMMITTER_DONE if a DONE node was registered), and returns
 *         SLC_ERR_ENGINE_CLOSING. Otherwise retains (ord, art) in the head slot without
 *         advancing/destroying/failing, stops, and returns SLC_ERR_BUSY without re-arming READY
 *         (any subsequent engine close cleans up the retained slot asynchronously via close
 *         broadcast). Callers MUST uphold zero-progress or artifact-persisted write_offset and
 *         re-call drain_ready() when downstream becomes writable again.
 *     (4) Any other < 0 or positive != 2: fatal sink error (normalized to SLC_ERR_INTERNAL if > 0);
 *         destroy current & all buffered artifacts once (if destroy_artifact != NULL), transition
 *         to failed/done, and if a DONE node was successfully registered via
 *         slc_committer_notify_on_done(), emit SLC_CQ_EVENT_COMMITTER_DONE. */
SLC_API slc_err_t slc_committer_drain_ready(slc_committer_t committer, uint32_t max_items,
                                            uint32_t* out_drained);

/* 6) Atomic in-place ByteGate lease resize & optional FAST<->SLOW migration (Class C; 0 heap alloc,
 *    0 cv_.wait, acquires short Gate mutex — NOT try_lock; forbidden in wake_fn).
 * - new_cls MUST be SLC_LANE_FAST, SLC_LANE_SLOW, or SLC_LANE_KEEP (0xFFu).
 * - Never queues waiting for bytes; pre-commit rejection (INVALID_ARG / OVER_BUDGET / BUSY /
 *   ENGINE_CLOSING / entry FORK_POISONED) performs 0 ledger or skip-counter mutation.
 * - Expanding bytes or claiming new positive SLOW bytes enforces target-class FIFO, bi-directional
 *   skip throttling, fast_reserve isolation, and fast_q_.empty() for sole giant-slow exemption,
 *   returning SLC_ERR_BUSY when unsatisfied and SLC_ERR_OVER_BUDGET when new_bytes > total_bytes
 *   (NEVER silently clamps even if clamp_oversized=true).
 * - Same-class pure shrink, non-expanding SLOW->FAST, and FAST->SLOW(0) always succeed (even during
 *   set_budget drain-down or closing). When total/slow usage drops OR class changes with queued
 *   waiters, synchronously dispatches woken waiters outside ByteGateCore::mu_ on the calling thread
 *   (callers MUST NOT hold user locks required by gate_cb or CQ wake_fn). */
SLC_API slc_err_t slc_gate_try_resize_lease(slc_gate_t gate, slc_lease_token_t lease,
                                            slc_lane_class_t new_cls, int64_t new_bytes);

/* 7) Dynamic runtime ByteGate budget reconfiguration (Class C; 0 heap alloc, 0 cv_.wait, acquires
 *    short Gate mutex — NOT try_lock; forbidden in wake_fn by caller precondition).
 * - Requires new_total_bytes > 0 and 0 <= new_fast_reserve_bytes <= new_total_bytes.
 * - Active leases are NEVER revoked (drain-down allows transient used_bytes > total_bytes).
 * - Concurrent observation ordering (expand vs shrink):
 *     * On expansion (new_total_bytes > old_total_bytes): the early-reject threshold is
 *       release-published before the stats version flips, so any caller observing the enlarged
 *       total_bytes via slc_gate_get_stats() is guaranteed not to hit a stale early
 *       SLC_ERR_OVER_BUDGET.
 *     * On shrink (new_total_bytes < old_total_bytes): early-reject may observe the reduced
 *       threshold slightly before slc_gate_get_stats() observes the flipped stats version (briefly
 *       permitting early SLC_ERR_OVER_BUDGET while get_stats() still shows the prior budget).
 * - On shrink (new_total_bytes < old_total_bytes):
 *     * !clamp_oversized: queued ops with eff_bytes > new_total_bytes are immediately dequeued and
 *       completed with SLC_ERR_OVER_BUDGET (does NOT increment slc_gate_stats_t::total_cancellations)
 *       or with the group's cancel reason from a single drain_gen snapshot shared with the
 *       subsequent FIFO drain (DOES increment total_cancellations), preventing permanent HOL deadlock.
 *     * clamp_oversized: queued ops with eff_bytes > new_total_bytes are clamped to new_total_bytes
 *       with queued_bytes adjusted in lockstep.
 * - Synchronously dispatches all evicted/woken waiters outside ByteGateCore::mu_ on the calling
 *   thread (callers MUST NOT hold user locks required by gate_cb or CQ wake_fn). */
SLC_API slc_err_t slc_gate_set_budget(slc_gate_t gate, int64_t new_total_bytes,
                                      int64_t new_fast_reserve_bytes);

/* 8) Dynamic ResourceLane soft concurrency limit within fixed capacity_k (Class C; 0 heap alloc,
 *    0 cv_.wait, acquires short Lane mutex — NOT try_lock; works on Legacy & Token Mode; forbidden in wake_fn).
 * - Requires 1 <= new_active_limit <= capacity_k and new_fast_reserve_k <= new_active_limit.
 * - Never reallocates permits_[] or invokes init_permit/destroy_permit; active permits are NEVER
 *   revoked (drain-down allows transient active_permits > active_limit_k <= capacity_k).
 * - Synchronously dispatches eligible woken waiters outside ResourceLaneCore::mu_ on the calling
 *   thread (callers MUST NOT hold user locks required by leaf_fn, done_cb, or CQ wake_fn; Token Mode
 *   guarantees 0 leaf_fn/done_cb execution but may still enqueue LANE_PERMIT and Pass-3 GROUP_DRAINED
 *   events and invoke target CQ wake_fn synchronously). */
SLC_API slc_err_t slc_lane_set_limit(slc_lane_t lane, uint32_t new_active_limit,
                                     uint32_t new_fast_reserve_k);

/* 9) Read-only query of current thread's Sluice execution context.
 * - Performs ZERO library heap allocations and acquires NO library locks.
 * - Platform cold-TLS note: on platforms with lazy dynamic TLS (e.g. Darwin Mach-O TLV), the very
 *   first touch of Sluice TLS on a brand-new non-Sluice thread may trigger one-time platform runtime
 *   TLS initialization/allocation; once TLS is initialized on that thread (after explicitly calling
 *   slc_thread_context_flags() once on that same thread before entering the hot path, and always on
 *   Sluice worker/TimerHeap threads), all subsequent calls are strictly 0-allocation and lock-free.
 * - Safe from ANY thread at ANY time, including inside CompletionQueue wake_fn and after POSIX fork()
 *   (returns 0 in a forked child process).
 * - Returns bitwise OR of SLC_THREAD_CTX_* flags (0 on ordinary non-Sluice threads).
 * - Class A/B blocking calls (and slc_committer_drain_ready) are forbidden whenever
 *   (flags & (SLC_THREAD_CTX_IN_CALLBACK | SLC_THREAD_CTX_IN_TIMER)) != 0;
 *   Class A destroy/wait calls are also forbidden whenever (flags & SLC_THREAD_CTX_IN_WORKER) != 0;
 *   normal Engine worker task bodies (exec.fn) report IN_WORKER with IN_CALLBACK clear (0). */
SLC_API uint32_t slc_thread_context_flags(void);

/* --- SLUICE_1.6 Lightweight Single-Ticket TraceRing & Wait/Wake Attribution --- */

#define SLC_TRACE_RING_MIN_CAPACITY     ((uint32_t)64u)
#define SLC_TRACE_RING_MAX_CAPACITY     ((uint32_t)(1u << 20))

/* Bitmask controlling which event categories are recorded into Engine TraceRing */
#define SLC_TRACE_MASK_NONE             ((uint32_t)0u)
#define SLC_TRACE_MASK_ENGINE           ((uint32_t)(1u << 0))
#define SLC_TRACE_MASK_GATE             ((uint32_t)(1u << 1))
#define SLC_TRACE_MASK_LANE             ((uint32_t)(1u << 2))
#define SLC_TRACE_MASK_COMMITTER        ((uint32_t)(1u << 3))
#define SLC_TRACE_MASK_CANCEL           ((uint32_t)(1u << 4))
#define SLC_TRACE_MASK_FAST_PATH        ((uint32_t)(1u << 5))
#define SLC_TRACE_MASK_WAIT_DIAG        ((uint32_t)0x1Fu)
#define SLC_TRACE_MASK_ALL              ((uint32_t)0x3Fu)

/* Trace event kinds */
#define SLC_TRACE_EV_ENQUEUED           ((uint8_t)1u)
#define SLC_TRACE_EV_RUNNABLE           ((uint8_t)2u)
#define SLC_TRACE_EV_STARTED            ((uint8_t)3u)
#define SLC_TRACE_EV_FINISHED           ((uint8_t)4u)
#define SLC_TRACE_EV_WAITING            ((uint8_t)5u)
#define SLC_TRACE_EV_WOKEN              ((uint8_t)6u)
#define SLC_TRACE_EV_CANCEL_TRIGGER     ((uint8_t)7u)
#define SLC_TRACE_EV_CANCELLED          ((uint8_t)8u)
#define SLC_TRACE_EV_FAST_GRANT         ((uint8_t)9u)

/* Trace primitive identifiers */
#define SLC_TRACE_PRIM_ENGINE           ((uint8_t)1u)
#define SLC_TRACE_PRIM_GATE             ((uint8_t)2u)
#define SLC_TRACE_PRIM_LANE             ((uint8_t)3u)
#define SLC_TRACE_PRIM_COMMITTER        ((uint8_t)4u)
#define SLC_TRACE_PRIM_GROUP            ((uint8_t)5u)
#define SLC_TRACE_PRIM_TIMER            ((uint8_t)6u)

/* Wait attribution reasons */
#define SLC_WAIT_REASON_NONE                  ((uint8_t)0u)
#define SLC_WAIT_REASON_ENGINE_QUEUE          ((uint8_t)1u)
#define SLC_WAIT_REASON_GATE_BUDGET           ((uint8_t)2u)
#define SLC_WAIT_REASON_GATE_FIFO_OR_THROTTLE ((uint8_t)3u)
#define SLC_WAIT_REASON_LANE_PERMIT           ((uint8_t)4u)
#define SLC_WAIT_REASON_LANE_FIFO_OR_THROTTLE ((uint8_t)5u)
#define SLC_WAIT_REASON_COMMITTER_WINDOW      ((uint8_t)6u)
#define SLC_WAIT_REASON_COMMITTER_REORDER_GAP ((uint8_t)7u)

/* Wake attribution reasons */
#define SLC_WAKE_REASON_NONE                  ((uint8_t)0u)
#define SLC_WAKE_REASON_WORKER_DEQUEUE        ((uint8_t)1u)
#define SLC_WAKE_REASON_GATE_RELEASE          ((uint8_t)2u)
#define SLC_WAKE_REASON_GATE_SHRINK_OR_RESIZE ((uint8_t)3u)
#define SLC_WAKE_REASON_GATE_SET_BUDGET       ((uint8_t)4u)
#define SLC_WAKE_REASON_LANE_RELEASE          ((uint8_t)5u)
#define SLC_WAKE_REASON_LANE_SET_LIMIT        ((uint8_t)6u)
#define SLC_WAKE_REASON_COMMITTER_ADVANCE     ((uint8_t)7u)
#define SLC_WAKE_REASON_OP_CANCEL_UNBLOCK     ((uint8_t)8u)

/* Cancellation / eviction / timeout sources */
#define SLC_CANCEL_SRC_NONE                   ((uint8_t)0u)
#define SLC_CANCEL_SRC_OP_CANCEL_API          ((uint8_t)1u)
#define SLC_CANCEL_SRC_GROUP_CANCEL_API       ((uint8_t)2u)
#define SLC_CANCEL_SRC_GROUP_REPORT_ERROR     ((uint8_t)3u)
#define SLC_CANCEL_SRC_GROUP_SOFT_DEADLINE    ((uint8_t)4u)
#define SLC_CANCEL_SRC_GROUP_POLL_CALLBACK    ((uint8_t)5u)
#define SLC_CANCEL_SRC_OP_DEADLINE_ACTIVE     ((uint8_t)6u)
#define SLC_CANCEL_SRC_OP_DEADLINE_LAZY       ((uint8_t)7u)
#define SLC_CANCEL_SRC_GATE_BUDGET_SHRINK     ((uint8_t)8u)
#define SLC_CANCEL_SRC_ENGINE_CLOSING         ((uint8_t)9u)
#define SLC_CANCEL_SRC_COMMITTER_SINK_ERROR   ((uint8_t)10u)
#define SLC_CANCEL_SRC_GROUP_DESTROY_CLEANUP  ((uint8_t)11u)

/* Per-event flag bits */
#define SLC_TRACE_FLAG_ORD64_IN_TRACE_ID      ((uint8_t)(1u << 0))
#define SLC_TRACE_FLAG_ORDINAL_SATURATED      ((uint8_t)(1u << 1))
#define SLC_TRACE_FLAG_FAST_PATH              ((uint8_t)(1u << 2))
#define SLC_TRACE_FLAG_TOKEN_MODE             ((uint8_t)(1u << 3))
#define SLC_TRACE_FLAG_SYNC_WAITER            ((uint8_t)(1u << 4))
#define SLC_TRACE_FLAG_SKIPPED_CANCELLED      ((uint8_t)(1u << 5))

/* Flags returned by slc_engine_drain_trace() */
#define SLC_TRACE_DRAIN_FLAG_MORE             ((uint32_t)(1u << 0))
#define SLC_TRACE_DRAIN_FLAG_TRANSIENT_GAP    ((uint32_t)(1u << 1))
#define SLC_TRACE_DRAIN_FLAG_OVERWRITTEN      ((uint32_t)(1u << 2)) /* SLUICE_1.10 overwrite-oldest ring wrapped */

/* Fixed 64-byte trace event record (align 8, zero implicit padding on 32/64-bit ABIs) */
typedef struct slc_trace_event_s {
    uint64_t  event_seq;     /* +0  (8B): 1-based strictly monotonic ring sequence */
    uint64_t  ts_ns;         /* +8  (8B): monotonic_now_ns() at emission */
    uint64_t  ticket_id;     /* +16 (8B): non-reusable per-Engine op/task ticket ID (0 for pure trigger) */
    uint64_t  cause_id;      /* +24 (8B): 1-to-N trigger/wake correlation ID (0 if none) */
    uint64_t  trace_id;      /* +32 (8B): caller trace_id (or exact 64-bit ordinal when FLAG_ORD64_IN_TRACE_ID set) */
    uint32_t  obj_id;        /* +40 (4B): non-reusable primitive instance ID (Engine=1, children>=2) */
    uint32_t  group_id;      /* +44 (4B): owning TaskGroup obj_id (0 if ungrouped) */
    uint32_t  ordinal;       /* +48 (4B): task/op ordinal (saturates to UINT32_MAX if > UINT32_MAX) */
    slc_err_t status_code;   /* +52 (4B): SLC_OK or negative slc_err_t */
    uint8_t   kind;          /* +56 (1B): SLC_TRACE_EV_* */
    uint8_t   primitive;     /* +57 (1B): SLC_TRACE_PRIM_* */
    uint8_t   wait_reason;   /* +58 (1B): SLC_WAIT_REASON_* */
    uint8_t   wake_reason;   /* +59 (1B): SLC_WAKE_REASON_* */
    uint8_t   cancel_source; /* +60 (1B): SLC_CANCEL_SRC_* */
    uint8_t   lane_cls;      /* +61 (1B): SLC_LANE_FAST(0) / SLC_LANE_SLOW(1) / 0xFF(N/A) */
    uint8_t   prio;          /* +62 (1B): SLC_PRIO_P0..P2 / 0xFF(N/A) */
    uint8_t   flags;         /* +63 (1B): SLC_TRACE_FLAG_* */
} slc_trace_event_t;

/*
 * Lock-free, allocation-free trace controls and single-consumer ring drain.
 * - Safe to call from any thread (including worker/callback threads), EXCEPT inside
 *   CompletionQueue wake_fn (SLC_THREAD_CTX_IN_WAKE_FN -> returns SLC_ERR_WOULD_DEADLOCK).
 * - In a forked child process, returns SLC_ERR_FORK_POISONED.
 * - Calling slc_engine_drain_trace(eng, NULL, 0, &cnt, &dropped, &flags) queries
 *   dropped_total and MORE flag without consuming events.
 * - Concurrent slc_engine_drain_trace() calls return SLC_ERR_BUSY immediately without blocking.
 */
SLC_API slc_err_t slc_engine_set_trace_mask(slc_engine_t engine, uint32_t mask);
SLC_API slc_err_t slc_engine_get_trace_mask(slc_engine_t engine, uint32_t* out_mask);
SLC_API slc_err_t slc_engine_drain_trace(slc_engine_t engine,
                                         slc_trace_event_t* out_events,
                                         size_t max_events,
                                         size_t* out_count,
                                         uint64_t* out_dropped_total,
                                         uint32_t* out_flags);

/* --- SLUICE_1.7 Public One-Shot Timers, CQ Stats & Opt-In Engine Latency Histograms --- */

#define SLC_TIMER_ARM_RELATIVE_MS ((uint32_t)0u)
#define SLC_TIMER_ARM_ABSOLUTE_NS ((uint32_t)1u)

/*
 * Monotonic clock in nanoseconds matching slc_trace_event_t::ts_ns and slc_timer_arm_at_ns.
 * Lock-free, 0-alloc, safe inside CompletionQueue wake_fn and after POSIX fork().
 */
SLC_API uint64_t slc_monotonic_now_ns(void);

typedef void (*slc_timer_fire_fn_t)(void* user_ctx, slc_err_t ec, uint64_t user_tag);

typedef struct slc_timer_options_s {
    uint32_t            struct_size; /* +0  (4B) */
    uint32_t            abi_version; /* +4  (4B): SLC_ABI_VERSION_1_7 */
    slc_timer_fire_fn_t cb_or_null;  /* +8  (8B/4B): mutually exclusive with cq_or_null */
    slc_cq_t            cq_or_null;  /* +16 (8B/4B): mutually exclusive with cb_or_null */
    uint32_t            flags;       /* +24 (4B) / +16 (4B): MUST be 0 in 1.7 */
    uint32_t            reserved0;   /* +28 (4B) / +20 (4B): MUST be 0 */
} slc_timer_options_t;

/*
 * Reusable handle-based one-shot timer backed by Engine's single TimerHeap (0 hidden threads).
 * Pre-reserves one TimerHeap slot on create so arm/cancel/fire perform zero heap allocations.
 * - Never invokes cb synchronously inside arm_* (even for delay == 0 or past deadline).
 * - Re-arming from inside callback cb succeeds (0-alloc).
 * - slc_timer_cancel is Class C (forbidden in wake_fn).
 * - slc_timer_destroy is Class A (forbidden in IN_WORKER | IN_CALLBACK | IN_TIMER -> WOULD_DEADLOCK).
 *   Returns SLC_ERR_BUSY while a close notification is in flight or a CQ timer event is undrained.
 */
SLC_API slc_err_t slc_timer_options_init(slc_timer_options_t* opts, size_t opts_size);
SLC_API slc_err_t slc_timer_create(slc_engine_t eng,
                                   const slc_timer_options_t* opts,
                                   slc_timer_t* out_timer);
SLC_API slc_err_t slc_timer_arm_after_ms(slc_timer_t timer,
                                         uint64_t delay_ms,
                                         void* user_ctx,
                                         uint64_t user_tag);
SLC_API slc_err_t slc_timer_arm_at_ns(slc_timer_t timer,
                                      uint64_t deadline_abs_ns,
                                      void* user_ctx,
                                      uint64_t user_tag);
SLC_API slc_err_t slc_timer_cancel(slc_timer_t timer, bool* out_was_armed);
SLC_API slc_err_t slc_timer_destroy(slc_timer_t timer);

/*
 * Zero-alloc inline one-shot timer operation backed by Engine's single DeadlineRbTree.
 * Supports concurrent sleeps via caller-owned slc_op_storage_t and cancellation via slc_op_cancel().
 * Delivers SLC_OK on fire, SLC_ERR_CANCELLED on cancel, SLC_ERR_ENGINE_CLOSING on Engine close.
 * Always returns SLC_PENDING on acceptance (never invokes cb synchronously).
 */
SLC_API slc_err_t slc_timer_arm_op(slc_engine_t eng,
                                   uint64_t delay_ms_or_abs_ns,
                                   uint32_t arm_mode,
                                   const slc_op_attrs_t* attrs_or_null,
                                   slc_op_storage_t* storage,
                                   slc_timer_fire_fn_t cb_or_null,
                                   void* cb_or_cq_ctx,
                                   slc_op_t* out_op);

/* Lock-free CompletionQueue observation snapshot (72B, align 8, zero implicit padding). */
typedef struct slc_cq_stats_s {
    uint32_t struct_size;           /* +0  (4B): caller sizeof(slc_cq_stats_t) */
    uint32_t abi_version;           /* +4  (4B): in/out SLC_ABI_VERSION_1_7 */
    uint32_t closed;                /* +8  (4B): 1 if slc_cq_close() called, else 0 */
    uint32_t reserved0;             /* +12 (4B): always 0 */
    uint64_t active_bindings;       /* +16 (8B): live bindings + undrained events */
    uint64_t pending_events;        /* +24 (8B): saturating(posted_events - popped_events) */
    uint64_t posted_events;         /* +32 (8B): total enqueue_link() commits */
    uint64_t popped_events;         /* +40 (8B): total events drained via slc_cq_drain() */
    uint64_t dropped_events;        /* +48 (8B): always 0 for unbounded intrusive MPSC */
    uint64_t wake_count;            /* +56 (8B): total wake_fn edge triggers */
    uint64_t transient_empty_count; /* +64 (8B): drain calls returning TRANSIENT_EMPTY */
} slc_cq_stats_t;

SLC_API slc_err_t slc_cq_get_stats(slc_cq_t cq, slc_cq_stats_t* out_stats);

/*
 * Lock-free Engine queue-wait and task-execution latency histograms.
 * Returns zeroed histograms with SLC_OK when SLC_FLAG_LATENCY_HIST was not enabled at create time.
 * Either output pointer may be NULL, but not both (returns SLC_ERR_INVALID_ARG).
 */
SLC_API slc_err_t slc_engine_get_latency(slc_engine_t engine,
                                         slc_latency_hist_t* out_queue_wait_hist,
                                         slc_latency_hist_t* out_exec_hist);

/* --- SLUICE_1.8 OrderedCommitter One-Shot Producer Window-Entry Watch --- */

/*
 * Atomically checks whether `target_ordinal` is inside the OrderedCommitter's logical reorder
 * window `[next_commit_ord_64, next_commit_ord_64 + window_size)` and, if not yet in range,
 * arms a single-slot one-shot CompletionQueue notification (`SLC_CQ_EVENT_COMMITTER_WINDOW`)
 * using caller-owned `node` (initialized via `slc_cq_node_init()`).
 *
 * Semantics & Lifetime:
 * - Zero heap allocation; zero per-item notification traffic when unused.
 * - Returns `SLC_OK` immediately if `target_ordinal` is ALREADY within the logical reorder window
 *   (no CQ event is enqueued and `node` remains idle). This fast-path check takes precedence over
 *   `SLC_ERR_BUSY` for an already-armed distinct watch slot; only a second *pending* watch returns
 *   `SLC_ERR_BUSY`.
 * - Returns `SLC_PENDING` if the watch was armed; exactly ONE `SLC_CQ_EVENT_COMMITTER_WINDOW`
 *   event will be enqueued onto `cq` (unless successfully disarmed before firing via
 *   `slc_committer_disarm_window_watch()`):
 *     - `op_ec == SLC_OK`: frontier advanced so `target_ordinal` entered the logical window
 *       (strictly AFTER the sink completed and `next_commit_ord_64` advanced; hint to retry
 *       `slc_committer_try_submit()`, NOT a slot reservation or ownership transfer).
 *     - `op_ec == SLC_ERR_INVALID_ARG`: `slc_committer_finish(N)` sealed the stream excluding
 *       `target_ordinal` (`target_ordinal >= N`).
 *     - `op_ec == <sink_err>`: committer encountered a fatal sink error.
 *     - `op_ec == SLC_ERR_ENGINE_CLOSING`: engine close or `slc_committer_destroy()` retired the
 *       armed watch before `target_ordinal` entered the window.
 * - Returns `< 0` without arming `node` (no CQ event posted):
 *     - `SLC_ERR_INVALID_ARG`: NULL args, uninitialized/unaligned `node`, `node == ready_node`,
 *       `target_ordinal == UINT64_MAX`, `target_ordinal < next_commit_ord_64`, in-flight ordinal,
 *       or `finished && target_ordinal >= total_items`.
 *     - `SLC_ERR_BUSY`: another pending window watch is already armed on this committer, or `node`
 *       is already armed.
 *     - `SLC_ERR_ENGINE_CLOSING`: committer/engine/CQ is closing or destroying.
 *     - `SLC_ERR_WOULD_DEADLOCK`: called inside a CompletionQueue `wake_fn` (`IN_WAKE_FN`).
 *     - `SLC_ERR_FORK_POISONED`: called in a forked child process.
 *     - `<sink_err>`: committer already failed (cached `SLC_ERR_FORK_POISONED` mapped to
 *       `SLC_ERR_INTERNAL`).
 * - Single-Slot Ownership & Retirement: the committer provides ONE committer-wide watch slot with
 *   no registration identity. Callers MUST externally serialize ownership of the watch slot across
 *   arm, disarm, and rearm through retirement (do not arm a new watch B while an earlier owner A
 *   may still call `slc_committer_disarm_window_watch()` without coordinating retirement). While
 *   `SLC_PENDING` is outstanding under serialized ownership, caller MUST keep `node` alive and
 *   pinned until either `slc_cq_drain()` pops the event OR `slc_committer_disarm_window_watch()`
 *   reports `*out_disarmed == true`.
 */
SLC_API slc_err_t slc_committer_watch_window(slc_committer_t committer,
                                             uint64_t target_ordinal,
                                             slc_cq_t cq,
                                             slc_cq_node_t* node,
                                             void* user_ctx,
                                             uint64_t user_tag);

/*
 * Attempts to disarm the currently armed window watch on `committer`.
 * - Precondition: caller must hold serialized ownership of the single committer-wide watch slot
 *   through retirement (this API cancels whichever pending watch is currently installed, with no
 *   per-registration token).
 * - If a watch was still armed, detaches it, resets `node` back to idle, releases its CQ binding,
 *   writes `*out_disarmed = true` (if non-NULL), and returns `SLC_OK`. No CQ event will arrive.
 * - If no watch was armed (never armed or already fired/enqueued onto `cq`), writes
 *   `*out_disarmed = false` (if non-NULL) and returns `SLC_OK`; if a prior `watch_window()`
 *   returned `SLC_PENDING`, the caller MUST wait to pop the event from `cq` before reusing `node`.
 * - Forbidden inside `wake_fn` (`SLC_ERR_WOULD_DEADLOCK`); returns `SLC_ERR_FORK_POISONED` after fork.
 */
SLC_API slc_err_t slc_committer_disarm_window_watch(slc_committer_t committer,
                                                    bool* out_disarmed);

/* --- SLUICE_1.9 Multi-Slot Window Watch, Exact CQ Quiesce & Core Batch Primitives --- */

typedef uint64_t slc_window_watch_token_t; /* 20/24/20 generational tagged token; 0 = invalid */
#define SLC_COMMITTER_WATCH_NEXT_ADVANCE UINT64_MAX /* Fire on next next_commit_ord_ advance (>= 1) or terminal */

/*
 * Multi-slot generational-token window watch on OrderedCommitter (Class C; zero heap alloc on
 * hot path; coexists independently with SLUICE_1.8 single-slot watch_window/disarm_window_watch).
 * - target_ordinal: specific ordinal OR SLC_COMMITTER_WATCH_NEXT_ADVANCE (UINT64_MAX).
 * - out_token: receives non-zero generational token iff returning SLC_PENDING; set to 0 otherwise.
 * - Returns SLC_OK immediately if target_ordinal is already within the logical reorder window
 *   (or stream is already done when watching SLC_COMMITTER_WATCH_NEXT_ADVANCE); node stays idle.
 * - Returns SLC_PENDING if armed; exactly one SLC_CQ_EVENT_COMMITTER_WINDOW event will be enqueued
 *   unless cancelled first via slc_committer_cancel_window_watch().
 * - Returns SLC_ERR_BUSY if all configured watch slots are occupied or node is already armed.
 */
SLC_API slc_err_t slc_committer_watch_window_ex(
    slc_committer_t committer,
    uint64_t target_ordinal,
    slc_cq_t cq,
    slc_cq_node_t* node,
    void* user_ctx,
    uint64_t user_tag,
    slc_window_watch_token_t* out_token);

/*
 * Cancels a specific multi-slot window watch identified by `token` (Class C; ABA-safe).
 * - Rejects NULL committer, token == 0, mismatched instance tag, or out-of-range slot index with
 *   SLC_ERR_INVALID_ARG.
 * - Idempotent on already-fired or already-cancelled tokens of this committer: returns SLC_OK with
 *   *out_cancelled = false.
 * - If still armed, disarms atomically, resets node to idle, releases its CQ binding, sets
 *   *out_cancelled = true (if non-NULL), and returns SLC_OK.
 */
SLC_API slc_err_t slc_committer_cancel_window_watch(
    slc_committer_t committer,
    slc_window_watch_token_t token,
    bool* out_cancelled);

/*
 * Atomically closes the CQ (idempotent, same as slc_cq_close) and performs a non-blocking
 * exact quiesce check across ALL bindings (including external L0 ops attached via native_cq())
 * and in-flight wake_fn invocations.
 * - SLC_OK: CQ is closed, active_bindings == 0, and no wake_fn is executing (safe to transition
 *   bridge to kStopped without destroying the CQ yet).
 * - SLC_ERR_BUSY: CQ is now closed, but active_bindings > 0 or a wake_fn is still unwinding;
 *   caller must drain / wait for external ops and retry.
 * - If out_active_bindings != NULL, receives the observed (bs_ & ~kClosed) count on SLC_OK or SLC_ERR_BUSY.
 */
SLC_API slc_err_t slc_cq_close_and_quiesce(slc_cq_t cq, uint64_t* out_active_bindings);

typedef struct slc_engine_batch_item_s {
    slc_task_node_t*  node_or_null; /* Non-NULL: zero-alloc intrusive node (slc_task_node_init'd); NULL: engine-pooled */
    slc_work_fn_t     fn;           /* Required non-NULL */
    void*             task_ctx;
    void            (*destroy_ctx)(void*);
    slc_priority_t    prio;         /* SLC_PRIO_P0_EGRESS..P2_INGRESS (+ optional SLC_PRIO_FLAG_*) */
    slc_lane_class_t  lane_cls;     /* SLC_LANE_FAST or SLC_LANE_SLOW */
    uint8_t           reserved[6];  /* Must be all 0 */
} slc_engine_batch_item_t;          /* 40B on LP64/LLP64, 24B on ILP32, align 8/4, zero implicit padding */

/*
 * Batched task submission onto `engine` (amortized lock acquisition and worker wakeup).
 * - Validates all items up front before enqueuing; invalid items or duplicate intrusive nodes roll
 *   back all armed intrusive nodes with 0 side effects (*out_submitted = 0).
 * - All-intrusive batches (node_or_null != NULL) perform 1 lock acquisition and 0 heap allocations.
 * - out_submitted (optional): receives exact count of accepted tasks in [0..count].
 */
SLC_API slc_err_t slc_engine_post_batch(
    slc_engine_t engine,
    const slc_engine_batch_item_t* items,
    size_t count,
    size_t* out_submitted);

typedef struct slc_committer_batch_item_s {
    uint64_t ordinal;
    void*    artifact;
} slc_committer_batch_item_t;       /* 16B on LP64/LLP64 (align 8), 16B padded on ILP32 (align 8) or 12B on x86-32 */

/*
 * Batched non-blocking 64-bit submission onto OrderedCommitter under a single mutex acquisition.
 * - Processes items[0..count-1] sequentially with try_submit() admission rules.
 * - Stops at the first failing item: prefix [0..*out_submitted-1] transferred ownership to the
 *   committer, suffix [*out_submitted..count-1] retains caller ownership.
 */
SLC_API slc_err_t slc_committer_complete_batch(
    slc_committer_t committer,
    const slc_committer_batch_item_t* items,
    size_t count,
    size_t* out_submitted);

/* --- SLUICE_1.10 Batched Lease/Permit Release & Flight-Recorder TraceRing --- */

/*
 * Batched release of ByteGate leases under a single mutex acquisition and single drain_fifo_locked().
 * - Always clears *out_released = 0 (when non-NULL) before validating arguments.
 * - Processes leases[0..count-1] sequentially; stops at the first invalid/stale/duplicate token,
 *   commits the released prefix [0..*out_released-1], drains waiters once, and returns SLC_ERR_INVALID_ARG.
 * - Zero heap allocation; Class C callback-safe (forbidden in wake_fn -> SLC_ERR_WOULD_DEADLOCK).
 */
SLC_API slc_err_t slc_gate_release_batch(
    slc_gate_t gate,
    const slc_lease_token_t* leases,
    size_t count,
    size_t* out_released);

/*
 * Batched release of Token-Mode ResourceLane permits under a single mutex acquisition and single drain.
 * - Always clears *out_released = 0 (when non-NULL); returns SLC_ERR_TYPE_MISMATCH on non-token lanes.
 * - Processes tokens[0..count-1] sequentially; stops at the first invalid/stale/duplicate token,
 *   commits the released prefix [0..*out_released-1], drains waiters once, and returns SLC_ERR_INVALID_ARG.
 * - Zero heap allocation; Class C callback-safe (forbidden in wake_fn -> SLC_ERR_WOULD_DEADLOCK).
 */
SLC_API slc_err_t slc_lane_release_permit_batch(
    slc_lane_t lane,
    const slc_permit_token_t* tokens,
    size_t count,
    size_t* out_released);

#ifdef __cplusplus
}
#endif

#endif /* SLUICE_SLUICE_C_H */
