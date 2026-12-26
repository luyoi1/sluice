#ifndef SLUICE_PY_INTERNAL_H
#define SLUICE_PY_INTERNAL_H

/*
 * Python 3.10-3.14 & 3.13t/3.14t MUST NOT define Py_LIMITED_API (incompatible
 * with Py_GIL_DISABLED prior to PEP 803). Only opt-in SLUICE_PYTHON_ABI3T on
 * Python >= 3.15 enables the PEP 803 abi3t limited API (0x030F0000).
 */
#if defined(SLUICE_PYTHON_ABI3T) && !defined(Py_LIMITED_API)
#  define Py_LIMITED_API 0x030F0000
#endif
#define PY_SSIZE_T_CLEAN
#include <Python.h>

#include <stdbool.h>
#include <stddef.h>
#include <stdint.h>
#include <string.h>

#if defined(_WIN32)
#  ifndef WIN32_LEAN_AND_MEAN
#    define WIN32_LEAN_AND_MEAN
#  endif
#  include <windows.h>
#else
#  include <errno.h>
#  include <pthread.h>
#  include <time.h>
#  include <unistd.h>
#endif

#if !defined(_MSC_VER) || (_MSC_VER >= 1935)
#  include <stdatomic.h>
#  define SLC_PY_USE_C11_ATOMIC 1
#else
#  error "C11 <stdatomic.h> is required (Clang, GCC, or MSVC 17.5+)"
#endif

#include <sluice/sluice_c.h>

/* Python 3.10-3.12 compatibility for critical sections (matches CPython 3.13 brace semantics). */
#ifndef Py_BEGIN_CRITICAL_SECTION
#  if defined(Py_GIL_DISABLED)
#    error "Py_GIL_DISABLED requires CPython critical-section API (Py_BEGIN_CRITICAL_SECTION)"
#  endif
#  define Py_BEGIN_CRITICAL_SECTION(op) {
#  define Py_END_CRITICAL_SECTION()     }
#endif

static inline PyObject *slc_py_type_alloc(PyTypeObject *tp, Py_ssize_t nitems) {
#if defined(Py_LIMITED_API) || defined(SLUICE_PYTHON_ABI3T)
    allocfunc fn = (allocfunc)PyType_GetSlot(tp, Py_tp_alloc);
    if (fn == NULL) {
        return NULL;
    }
    return fn(tp, nitems);
#else
    return tp->tp_alloc(tp, nitems);
#endif
}

static inline void slc_py_type_free(PyTypeObject *tp, void *ptr) {
#if defined(Py_LIMITED_API) || defined(SLUICE_PYTHON_ABI3T)
    freefunc fn = (freefunc)PyType_GetSlot(tp, Py_tp_free);
    if (fn != NULL) {
        fn(ptr);
    }
#else
    tp->tp_free(ptr);
#endif
}

#ifndef Py_TPFLAGS_IMMUTABLETYPE
#  define Py_TPFLAGS_IMMUTABLETYPE 0
#endif

#define SLC_PY_BASE_TPFLAGS \
    (Py_TPFLAGS_DEFAULT | Py_TPFLAGS_HAVE_GC | Py_TPFLAGS_IMMUTABLETYPE)

/* Reserved user_tag for Lifetime A OrderedCommitter ready_node FIFO fence posts. */
#define PY_CQ_INTERNAL_FENCE_TAG UINT64_C(0xFFFFFFFFFFFFFFFE)

/* Avoid -Wcast-function-type-mismatch on Clang 17+ / GCC for PyMethodDef casts. */
#define SLC_PY_CFUNC(fn) ((PyCFunction)(void (*)(void))(fn))

/* --------------------------------------------------------------------------
 * 64-bit Lock-Free Atomic Handle Use-Guard (solves 3.13t detach suspension).
 *
 * On Py_GIL_DISABLED, Py_BEGIN_ALLOW_THREADS detaches the thread state and
 * suspends any active Py_BEGIN_CRITICAL_SECTION locks. Every blocking or
 * concurrent C handle call MUST bracket its raw handle access with
 * slc_py_enter() / slc_py_leave(). close() checks active == 0 before
 * transitioning 0 -> CLOSING and calling slc_*_destroy().
 * -------------------------------------------------------------------------- */
#define SLC_PY_GUARD_CLOSING (UINT64_C(1) << 63)
#define SLC_PY_GUARD_CLOSED  (UINT64_C(1) << 62)
#define SLC_PY_GUARD_MASK    ((UINT64_C(1) << 62) - UINT64_C(1))

typedef struct slc_py_guard_s {
    _Atomic uint64_t state;
} slc_py_guard_t;

typedef enum slc_py_close_state_e {
    SLC_PY_CLOSE_BEGIN          = 0,
    SLC_PY_CLOSE_ALREADY_CLOSED = 1,
    SLC_PY_CLOSE_IN_PROGRESS    = 2,
    SLC_PY_CLOSE_BUSY_ACTIVE    = 3
} slc_py_close_state_t;

static inline void slc_py_guard_init(slc_py_guard_t *g) {
    atomic_init(&g->state, UINT64_C(0));
}

static inline bool slc_py_guard_is_closed(const slc_py_guard_t *g) {
    uint64_t s = atomic_load_explicit(&g->state, memory_order_acquire);
    return (s & SLC_PY_GUARD_CLOSED) != UINT64_C(0);
}

static inline bool slc_py_guard_enter(slc_py_guard_t *g) {
    uint64_t s = atomic_load_explicit(&g->state, memory_order_relaxed);
    for (;;) {
        if ((s & (SLC_PY_GUARD_CLOSING | SLC_PY_GUARD_CLOSED)) != UINT64_C(0)) {
            return false;
        }
        if (atomic_compare_exchange_weak_explicit(
                &g->state, &s, s + UINT64_C(1),
                memory_order_acquire, memory_order_relaxed)) {
            return true;
        }
    }
}

static inline void slc_py_guard_leave(slc_py_guard_t *g) {
    atomic_fetch_sub_explicit(&g->state, UINT64_C(1), memory_order_release);
}

static inline slc_py_close_state_t slc_py_guard_try_begin_close(slc_py_guard_t *g) {
    uint64_t s = atomic_load_explicit(&g->state, memory_order_acquire);
    for (;;) {
        if ((s & SLC_PY_GUARD_CLOSED) != UINT64_C(0)) {
            return SLC_PY_CLOSE_ALREADY_CLOSED;
        }
        if ((s & SLC_PY_GUARD_CLOSING) != UINT64_C(0)) {
            return SLC_PY_CLOSE_IN_PROGRESS;
        }
        if ((s & SLC_PY_GUARD_MASK) != UINT64_C(0)) {
            return SLC_PY_CLOSE_BUSY_ACTIVE;
        }
        if (atomic_compare_exchange_weak_explicit(
                &g->state, &s, SLC_PY_GUARD_CLOSING,
                memory_order_acq_rel, memory_order_acquire)) {
            return SLC_PY_CLOSE_BEGIN;
        }
    }
}

static inline void slc_py_guard_finish_closed(slc_py_guard_t *g) {
    atomic_store_explicit(&g->state, SLC_PY_GUARD_CLOSED, memory_order_release);
}

static inline void slc_py_guard_abort_close(slc_py_guard_t *g) {
    atomic_store_explicit(&g->state, UINT64_C(0), memory_order_release);
}

/* --------------------------------------------------------------------------
 * Per-module PEP 489 state (zero mutable C globals).
 * -------------------------------------------------------------------------- */
typedef struct sluice_mod_state_s {
    PyTypeObject *engine_type;
    PyTypeObject *gate_type;
    PyTypeObject *lease_type;
    PyTypeObject *lane_type;
    PyTypeObject *permit_type;
    PyTypeObject *committer_type;
    PyTypeObject *group_type;
    PyTypeObject *cq_type;
    PyTypeObject *timer_type;
    PyTypeObject *op_box_type;

    PyObject *err_base;
    PyObject *err_busy;
    PyObject *err_cancelled;
    PyObject *err_timeout;
    PyObject *err_over_budget;
    PyObject *err_engine_closing;
    PyObject *err_overloaded;
    PyObject *err_deadline;
    PyObject *err_fork_poisoned;
    PyObject *err_would_deadlock;

    PyObject *key_kind;
    PyObject *key_op_ec;
    PyObject *key_leaf_rc;
    PyObject *key_lease;
    PyObject *key_permit_id;
    PyObject *key_user_tag;
} sluice_mod_state_t;

/* --------------------------------------------------------------------------
 * Heap-boxed ready_node for OrderedCommitter MANUAL_PULL + ready_cq.
 * Freed strictly after Lifetime A FIFO fence is popped OR Lifetime C CQ destroy.
 * -------------------------------------------------------------------------- */
typedef struct py_ready_node_box_s {
    slc_cq_node_t ready_node;
    slc_cq_node_t fence_node;
    struct py_ready_node_box_s *next_retired;
} py_ready_node_box_t;

/* Refcounted registry for SLUICE_1.9 multi-slot watch_window_ex boxes (zero cycles). */
typedef struct py_cq_ctrl_s py_cq_ctrl_t;
typedef struct py_cq_node_box_s py_cq_node_box_t;

typedef struct py_watch_registry_s {
    _Atomic uint32_t  refcnt;
#if defined(_WIN32)
    CRITICAL_SECTION  mu;
#else
    pthread_mutex_t   mu;
#endif
    py_cq_node_box_t *head;
} py_watch_registry_t;

/* Heap-boxed one-shot CQ node for TaskGroup::notify_on_drained & Committer::watch_window(_ex). */
struct py_cq_node_box_s {
    slc_cq_node_t             node;
    slc_window_watch_token_t  token;   /* 0 for SLUICE_1.8 / group_drained; non-zero for watch_window_ex */
    py_watch_registry_t      *reg;     /* retained registry for watch_window_ex boxes; NULL otherwise */
    py_cq_ctrl_t             *cq_ctrl; /* retained per-watch CQ ctrl for watch_window_ex; NULL otherwise */
    py_cq_node_box_t         *prev;
    py_cq_node_box_t         *next;
};

/* --------------------------------------------------------------------------
 * Wake transport context for CompletionQueue.
 * wake_ctx stays alive until slc_cq_destroy() == SLC_OK (Lifetime C).
 * -------------------------------------------------------------------------- */
typedef struct py_cq_wake_ctx_s {
#if defined(_WIN32)
    uintptr_t        rfd;
    uintptr_t        wfd;
    int              wsa_inited;
#else
    int              rfd;
    int              wfd;
    pid_t            owner_pid;
#endif
    _Atomic uint32_t notified;
} py_cq_wake_ctx_t;

/* --------------------------------------------------------------------------
 * Refcounted C handle control blocks.
 *
 * Each Python wrapper owns 1 ref to its C control block. Child wrappers
 * (Lease, Permit, ByteGate, ResourceLane, Timer, OrderedCommitter, TaskGroup,
 * _OpBox) and pending CQ op pins retain C refs to parent control blocks.
 *
 * - Wrapper *_dealloc() never frees a guard/handle while active calls or
 *   child handles still reference it (zero UAF).
 * - If slc_*_destroy() would return SLC_ERR_BUSY during Python wrapper
 *   dealloc, the C control block stays alive until the last child ref drops
 *   to 0, at which point slc_*_destroy() succeeds cleanly (zero leaks, zero
 *   background threads, zero global mutable state).
 * -------------------------------------------------------------------------- */
typedef struct py_engine_ctrl_s {
    _Atomic uint32_t refcnt;
    slc_py_guard_t   guard;
    slc_engine_t     engine;
} py_engine_ctrl_t;

typedef struct py_cq_ctrl_s {
    _Atomic uint32_t  refcnt;
    slc_py_guard_t    guard;
    slc_cq_t          cq;
    py_cq_wake_ctx_t *wake_ctx;
    _Atomic uintptr_t retired_boxes; /* lock-free Treiber stack of py_ready_node_box_t* */
    _Atomic uint32_t  cq_closed;     /* 1 after slc_cq_close() invoked */
    _Atomic uint32_t  drain_busy;    /* single-consumer guard for MPSC slc_cq_drain() on 3.13t */
} py_cq_ctrl_t;

typedef struct py_gate_ctrl_s {
    _Atomic uint32_t  refcnt;
    slc_py_guard_t    guard;
    slc_gate_t        gate;
    py_engine_ctrl_t *engine_ctrl;
} py_gate_ctrl_t;

typedef struct py_lane_ctrl_s {
    _Atomic uint32_t  refcnt;
    slc_py_guard_t    guard;
    slc_lane_t        lane;
    py_engine_ctrl_t *engine_ctrl;
} py_lane_ctrl_t;

typedef struct py_timer_ctrl_s {
    _Atomic uint32_t  refcnt;
    slc_py_guard_t    guard;
    slc_timer_t       timer;
    py_engine_ctrl_t *engine_ctrl;
    py_cq_ctrl_t     *cq_ctrl;
} py_timer_ctrl_t;

typedef struct py_group_ctrl_s {
    _Atomic uint32_t  refcnt;
    slc_py_guard_t    guard;
    slc_group_t       grp;
    py_engine_ctrl_t *engine_ctrl;
    py_cq_ctrl_t     *notify_cq_ctrl; /* retained while notify_on_drained bound to CQ */
} py_group_ctrl_t;

typedef struct py_commit_entry_s {
    uint64_t ordinal;
    uint32_t slot_id;
    uint32_t reserved;
} py_commit_entry_t;

typedef struct py_commit_sink_buf_s {
    py_commit_entry_t *entries;
    size_t             cap;
    size_t             count;
} py_commit_sink_buf_t;

typedef struct py_committer_ctrl_s {
    _Atomic uint32_t      refcnt;
    slc_py_guard_t        guard;
    slc_committer_t       comm;
    py_engine_ctrl_t     *engine_ctrl;
    py_cq_ctrl_t         *cq_ctrl;
    py_ready_node_box_t  *ready_box;      /* heap-allocated if ready_cq attached */
    py_cq_node_box_t     *watch_box;      /* active SLUICE_1.8 window-watch node box (if armed) */
    py_cq_ctrl_t         *watch_cq_ctrl;  /* retained CQ control block for active/last window watch */
    uint64_t              watch_gen;      /* monotonic generation for conditional disarm */
    py_watch_registry_t  *watch_reg;      /* refcounted SLUICE_1.9 multi-slot watch box registry */
    py_commit_sink_buf_t  sink_buf;
} py_committer_ctrl_t;

typedef enum py_op_kind_e {
    PY_OP_KIND_GATE  = 1,
    PY_OP_KIND_LANE  = 2,
    PY_OP_KIND_TIMER = 3
} py_op_kind_t;

/* --------------------------------------------------------------------------
 * C-side refcounted pin for pending CQ-backed async operations.
 *
 * Holds slc_op_storage_t on the C heap so Python GC/dealloc of _OpBox while
 * SLC_PENDING never causes UAF. Freed strictly on a Python thread after BOTH
 * slc_cq_drain() pops the completion event AND all slc_op_cancel() calls
 * return. Never calls Python C-API on Sluice worker threads.
 * -------------------------------------------------------------------------- */
typedef struct py_op_pin_s {
    slc_op_storage_t   storage;
    _Atomic uintptr_t  op;           /* slc_op_t */
    _Atomic uint32_t   refcnt;       /* 1 for _OpBox + 1 for CQ (when pending) + temp cancel refs */
    _Atomic uint32_t   drained;      /* 0 -> 1 on CQ drain */
    _Atomic uint32_t   orphaned;     /* 1 if _OpBox deallocated while pending */
    uint32_t           kind;         /* py_op_kind_t */
    void              *target_ctrl;  /* py_gate_ctrl_t* / py_lane_ctrl_t* / py_engine_ctrl_t* */
    py_group_ctrl_t   *group_ctrl;   /* optional retained TaskGroup ctrl for pending group op */
} py_op_pin_t;

/* --------------------------------------------------------------------------
 * Python object structs.
 * -------------------------------------------------------------------------- */
typedef struct PySluiceEngine_s {
    PyObject_HEAD
    py_engine_ctrl_t *ctrl;
    uint32_t          trace_enabled;
    uint32_t          latency_enabled;
} PySluiceEngine;

typedef struct PySluiceGate_s {
    PyObject_HEAD
    py_gate_ctrl_t *ctrl;
} PySluiceGate;

typedef struct PySluiceLease_s {
    PyObject_HEAD
    _Atomic uint64_t  token;
    py_gate_ctrl_t   *gate_ctrl;
} PySluiceLease;

typedef struct PySluiceLane_s {
    PyObject_HEAD
    py_lane_ctrl_t *ctrl;
} PySluiceLane;

typedef struct PySluicePermit_s {
    PyObject_HEAD
    _Atomic uint64_t  token;
    uint32_t          permit_id;
    py_lane_ctrl_t   *lane_ctrl;
} PySluicePermit;

typedef struct PySluiceCommitter_s {
    PyObject_HEAD
    py_committer_ctrl_t *ctrl;
    uint32_t             window;
    uint32_t             free_top;
    uint32_t             slots_closed;
    /* Atomic pointer to (_Atomic uintptr_t[window+1]) storing PyObject* (1-based: 1..window).
     * Never freed until committer_dealloc() so tp_traverse is lock-free and UAF-free on 3.13t. */
    _Atomic uintptr_t    items;
    uint32_t            *free_stack;  /* length = window */
    _Atomic uint32_t     drain_busy;
} PySluiceCommitter;

typedef struct PySluiceGroup_s {
    PyObject_HEAD
    py_group_ctrl_t *ctrl;
} PySluiceGroup;

typedef struct PySluiceCQ_s {
    PyObject_HEAD
    py_cq_ctrl_t *ctrl;
} PySluiceCQ;

typedef struct PySluiceTimer_s {
    PyObject_HEAD
    py_timer_ctrl_t *ctrl;
} PySluiceTimer;

typedef struct PySluiceOpBox_s {
    PyObject_HEAD
    py_op_pin_t  *pin;
    py_cq_ctrl_t *cq_ctrl;
    uint64_t      op_id;
} PySluiceOpBox;

/* --------------------------------------------------------------------------
 * Shared helpers (implemented in _sluice_ext.c).
 * -------------------------------------------------------------------------- */
sluice_mod_state_t *slc_py_state_from_obj(PyObject *obj);
PyObject *slc_py_set_err(sluice_mod_state_t *st, slc_err_t code, const char *ctx);
PyObject *slc_py_err_obj(sluice_mod_state_t *st, slc_err_t code, const char *ctx);
PyObject *slc_py_set_closed_err(sluice_mod_state_t *st, const char *what);
PyObject *slc_py_latency_hist_to_dict(const slc_latency_hist_t *h);
void slc_py_sleep_ms(uint32_t ms);

/* Control block retain / release helpers. */
static inline void py_engine_ctrl_retain(py_engine_ctrl_t *c) {
    atomic_fetch_add_explicit(&c->refcnt, 1u, memory_order_relaxed);
}
void py_engine_ctrl_release(py_engine_ctrl_t *c);

static inline void py_cq_ctrl_retain(py_cq_ctrl_t *c) {
    atomic_fetch_add_explicit(&c->refcnt, 1u, memory_order_relaxed);
}
void py_cq_ctrl_release(py_cq_ctrl_t *c);

static inline void py_gate_ctrl_retain(py_gate_ctrl_t *c) {
    atomic_fetch_add_explicit(&c->refcnt, 1u, memory_order_relaxed);
}
void py_gate_ctrl_release(py_gate_ctrl_t *c);
void py_gate_ctrl_release_token_blocking(py_gate_ctrl_t *c, slc_lease_token_t tok);

static inline void py_lane_ctrl_retain(py_lane_ctrl_t *c) {
    atomic_fetch_add_explicit(&c->refcnt, 1u, memory_order_relaxed);
}
void py_lane_ctrl_release(py_lane_ctrl_t *c);
void py_lane_ctrl_release_token_blocking(py_lane_ctrl_t *c, slc_permit_token_t tok);

static inline void py_timer_ctrl_retain(py_timer_ctrl_t *c) {
    atomic_fetch_add_explicit(&c->refcnt, 1u, memory_order_relaxed);
}
void py_timer_ctrl_release(py_timer_ctrl_t *c);

static inline void py_group_ctrl_retain(py_group_ctrl_t *c) {
    atomic_fetch_add_explicit(&c->refcnt, 1u, memory_order_relaxed);
}
void py_group_ctrl_release(py_group_ctrl_t *c);

static inline void py_committer_ctrl_retain(py_committer_ctrl_t *c) {
    atomic_fetch_add_explicit(&c->refcnt, 1u, memory_order_relaxed);
}
void py_committer_ctrl_release(py_committer_ctrl_t *c);

static inline void py_op_pin_retain(py_op_pin_t *p) {
    atomic_fetch_add_explicit(&p->refcnt, 1u, memory_order_relaxed);
}
void py_op_pin_release(py_op_pin_t *p);

/* Internal cross-TU constructors & CQ retirement helpers. */
PyObject *slc_py_lease_new(sluice_mod_state_t *st, py_gate_ctrl_t *gate_ctrl, slc_lease_token_t tok);
PyObject *slc_py_permit_new(sluice_mod_state_t *st, py_lane_ctrl_t *lane_ctrl, const slc_lane_permit_t *p);
PySluiceOpBox *slc_py_op_box_new(sluice_mod_state_t *st, py_cq_ctrl_t *cq_ctrl,
                                 void *target_ctrl, uint64_t op_id, uint32_t kind);
void slc_py_cq_retire_ready_box(py_cq_ctrl_t *cq_ctrl, py_ready_node_box_t *box);
void slc_py_cq_drain_raw(py_cq_ctrl_t *cq_ctrl);
void slc_py_cq_node_box_free(py_cq_node_box_t *box);

/* Type specs initialized in sluice_mod_exec(). */
extern PyType_Spec slc_py_gate_spec;
extern PyType_Spec slc_py_lease_spec;
extern PyType_Spec slc_py_lane_spec;
extern PyType_Spec slc_py_permit_spec;
extern PyType_Spec slc_py_committer_spec;
extern PyType_Spec slc_py_group_spec;
extern PyType_Spec slc_py_cq_spec;
extern PyType_Spec slc_py_timer_spec;
extern PyType_Spec slc_py_op_box_spec;

#endif /* SLUICE_PY_INTERNAL_H */
