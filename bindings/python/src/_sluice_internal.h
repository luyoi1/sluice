#ifndef SLUICE_PY_INTERNAL_H
#define SLUICE_PY_INTERNAL_H

/* NEVER define Py_LIMITED_API: incompatible with Py_GIL_DISABLED (3.13t/3.14t). */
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
#  define Py_BEGIN_CRITICAL_SECTION(op) {
#  define Py_END_CRITICAL_SECTION()     }
#endif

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
 * Python object structs.
 * -------------------------------------------------------------------------- */
typedef struct PySluiceEngine_s {
    PyObject_HEAD
    slc_py_guard_t guard;
    slc_engine_t   engine;
    uint32_t       trace_enabled;
    uint32_t       latency_enabled;
} PySluiceEngine;

typedef struct PySluiceGate_s {
    PyObject_HEAD
    slc_py_guard_t guard;
    slc_gate_t     gate;
    PyObject      *engine_obj;
} PySluiceGate;

typedef struct PySluiceLease_s {
    PyObject_HEAD
    _Atomic uint64_t token;
    PyObject        *gate_obj;
} PySluiceLease;

typedef struct PySluiceLane_s {
    PyObject_HEAD
    slc_py_guard_t guard;
    slc_lane_t     lane;
    PyObject      *engine_obj;
} PySluiceLane;

typedef struct PySluicePermit_s {
    PyObject_HEAD
    _Atomic uint64_t token;
    uint32_t         permit_id;
    PyObject        *lane_obj;
} PySluicePermit;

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

typedef struct PySluiceCommitter_s {
    PyObject_HEAD
    slc_py_guard_t       guard;
    slc_committer_t      comm;
    PyObject            *engine_obj;
    PyObject            *cq_obj;
    uint32_t             window;
    uint32_t             free_top;
    PyObject           **items;       /* length = window + 1 (1-based: 1..window) */
    uint32_t            *free_stack;  /* length = window */
    _Atomic uint32_t     drain_busy;
    py_commit_sink_buf_t sink_buf;
    py_ready_node_box_t *ready_box;   /* heap-allocated if ready_cq attached */
} PySluiceCommitter;

typedef struct PySluiceCQ_s {
    PyObject_HEAD
    slc_py_guard_t       guard;
    slc_cq_t             cq;
    py_cq_wake_ctx_t    *wake_ctx;
    py_ready_node_box_t *retired_boxes; /* protected by Py_BEGIN_CRITICAL_SECTION */
    uint32_t             cq_closed;     /* 1 after slc_cq_close() invoked */
} PySluiceCQ;

typedef struct PySluiceTimer_s {
    PyObject_HEAD
    slc_py_guard_t guard;
    slc_timer_t    timer;
    PyObject      *engine_obj;
    PyObject      *cq_obj;
} PySluiceTimer;

typedef enum py_op_kind_e {
    PY_OP_KIND_GATE  = 1,
    PY_OP_KIND_LANE  = 2,
    PY_OP_KIND_TIMER = 3
} py_op_kind_t;

typedef struct PySluiceOpBox_s {
    PyObject_HEAD
    slc_op_storage_t storage;
    slc_op_t         op;
    PyObject        *cq_obj;
    PyObject        *target_obj;
    uint64_t         op_id;
    uint32_t         kind;
    _Atomic uint32_t drained;
    _Atomic uint32_t cancelling;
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

/* Internal cross-TU constructors & CQ retirement helpers. */
PyObject *slc_py_lease_new(sluice_mod_state_t *st, PyObject *gate_obj, slc_lease_token_t tok);
PyObject *slc_py_permit_new(sluice_mod_state_t *st, PyObject *lane_obj, const slc_lane_permit_t *p);
PySluiceOpBox *slc_py_op_box_new(sluice_mod_state_t *st, PyObject *cq_obj,
                                 PyObject *target_obj, uint64_t op_id, uint32_t kind);
void slc_py_cq_retire_ready_box(PySluiceCQ *cq_obj, py_ready_node_box_t *box);
void slc_py_cq_drain_fences_raw(PySluiceCQ *cq_obj);

/* Type specs initialized in sluice_mod_exec(). */
extern PyType_Spec slc_py_gate_spec;
extern PyType_Spec slc_py_lease_spec;
extern PyType_Spec slc_py_lane_spec;
extern PyType_Spec slc_py_permit_spec;
extern PyType_Spec slc_py_committer_spec;
extern PyType_Spec slc_py_cq_spec;
extern PyType_Spec slc_py_timer_spec;
extern PyType_Spec slc_py_op_box_spec;

#endif /* SLUICE_PY_INTERNAL_H */
