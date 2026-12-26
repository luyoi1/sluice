/*
 * sluice._ipc_ext — Zero-dependency pure C11 CPython C-API extension for libsluice_ipc.
 *
 * - Links strictly against libsluice_ipc (<sluice/ipc/ipc_c.h>, Contract 2), 0 C++ runtime dep.
 * - PEP 489 multi-phase init with Py_MOD_GIL_NOT_USED (Python 3.13t / 3.14t free-threaded safe).
 * - Zero-copy buffer protocol (Py_bf_getbuffer / Py_bf_releasebuffer) on ShmRegion,
 *   Reservation (writable), and FrameView (read-only).
 * - Lock-free 64-bit atomic view_state guard preventing commit()/consume()/close() while any
 *   memoryview, Arrow PyCapsule, or DLPack tensor is exported (zero UAF / zero wrap corruption).
 * - Zero-dependency Arrow C Data Interface (__arrow_c_array__) and DLPack v0.8/v1.0
 *   (__dlpack__ / __dlpack_device__) implemented purely in C11 without pyarrow/numpy/torch.
 */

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
#include <stdlib.h>
#include <string.h>

#if defined(_WIN32)
#  ifndef WIN32_LEAN_AND_MEAN
#    define WIN32_LEAN_AND_MEAN
#  endif
#  include <windows.h>
#else
#  include <unistd.h>
#endif

#if !defined(_MSC_VER) || (_MSC_VER >= 1935)
#  include <stdatomic.h>
#else
#  error "C11 <stdatomic.h> is required (Clang, GCC, or MSVC 17.5+)"
#endif

#include <sluice/ipc/ipc_c.h>

_Static_assert(sizeof(slc_ipc_buf_desc_t) == 24, "slc_ipc_buf_desc_t must be 24 bytes");

#ifndef Py_BEGIN_CRITICAL_SECTION
#  if defined(Py_GIL_DISABLED)
#    error "Py_GIL_DISABLED requires CPython critical-section API (Py_BEGIN_CRITICAL_SECTION)"
#  endif
#  define Py_BEGIN_CRITICAL_SECTION(op) {
#  define Py_END_CRITICAL_SECTION()     }
#endif

static inline PyObject *ipc_py_type_alloc(PyTypeObject *tp, Py_ssize_t nitems) {
#if defined(Py_LIMITED_API) || defined(SLUICE_PYTHON_ABI3T)
    allocfunc fn = (allocfunc)PyType_GetSlot(tp, Py_tp_alloc);
    return fn(tp, nitems);
#else
    return tp->tp_alloc(tp, nitems);
#endif
}

static inline void ipc_py_type_free(PyTypeObject *tp, void *ptr) {
#if defined(Py_LIMITED_API) || defined(SLUICE_PYTHON_ABI3T)
    freefunc fn = (freefunc)PyType_GetSlot(tp, Py_tp_free);
    fn(ptr);
#else
    tp->tp_free(ptr);
#endif
}

#ifndef Py_TPFLAGS_IMMUTABLETYPE
#  define Py_TPFLAGS_IMMUTABLETYPE 0
#endif

#define IPC_PY_BASE_TPFLAGS \
    (Py_TPFLAGS_DEFAULT | Py_TPFLAGS_HAVE_GC | Py_TPFLAGS_IMMUTABLETYPE)

#define IPC_PY_CFUNC(fn) ((PyCFunction)(void (*)(void))(fn))

/* --------------------------------------------------------------------------
 * 64-bit Lock-Free Atomic Handle Use-Guard (3.13t / 3.14t safe)
 * -------------------------------------------------------------------------- */
#define IPC_GUARD_CLOSING (UINT64_C(1) << 63)
#define IPC_GUARD_CLOSED  (UINT64_C(1) << 62)
#define IPC_GUARD_MASK    ((UINT64_C(1) << 62) - UINT64_C(1))

typedef struct ipc_py_guard_s {
    _Atomic uint64_t state;
} ipc_py_guard_t;

typedef enum ipc_py_close_state_e {
    IPC_CLOSE_BEGIN          = 0,
    IPC_CLOSE_ALREADY_CLOSED = 1,
    IPC_CLOSE_IN_PROGRESS    = 2,
    IPC_CLOSE_BUSY_ACTIVE    = 3
} ipc_py_close_state_t;

static inline void ipc_guard_init(ipc_py_guard_t *g) {
    atomic_init(&g->state, UINT64_C(0));
}

static inline bool ipc_guard_is_closed(const ipc_py_guard_t *g) {
    return (atomic_load_explicit(&g->state, memory_order_acquire) & IPC_GUARD_CLOSED) != UINT64_C(0);
}

static inline bool ipc_guard_enter(ipc_py_guard_t *g) {
    uint64_t s = atomic_load_explicit(&g->state, memory_order_relaxed);
    for (;;) {
        if ((s & (IPC_GUARD_CLOSING | IPC_GUARD_CLOSED)) != UINT64_C(0)) {
            return false;
        }
        if (atomic_compare_exchange_weak_explicit(
                &g->state, &s, s + UINT64_C(1),
                memory_order_acquire, memory_order_relaxed)) {
            return true;
        }
    }
}

static inline void ipc_guard_leave(ipc_py_guard_t *g) {
    atomic_fetch_sub_explicit(&g->state, UINT64_C(1), memory_order_release);
}

static inline ipc_py_close_state_t ipc_guard_try_begin_close(ipc_py_guard_t *g) {
    uint64_t s = atomic_load_explicit(&g->state, memory_order_acquire);
    for (;;) {
        if ((s & IPC_GUARD_CLOSED) != UINT64_C(0)) {
            return IPC_CLOSE_ALREADY_CLOSED;
        }
        if ((s & IPC_GUARD_CLOSING) != UINT64_C(0)) {
            return IPC_CLOSE_IN_PROGRESS;
        }
        if ((s & IPC_GUARD_MASK) != UINT64_C(0)) {
            return IPC_CLOSE_BUSY_ACTIVE;
        }
        if (atomic_compare_exchange_weak_explicit(
                &g->state, &s, IPC_GUARD_CLOSING,
                memory_order_acq_rel, memory_order_acquire)) {
            return IPC_CLOSE_BEGIN;
        }
    }
}

static inline void ipc_guard_finish_closed(ipc_py_guard_t *g) {
    atomic_store_explicit(&g->state, IPC_GUARD_CLOSED, memory_order_release);
}

static inline void ipc_guard_abort_close(ipc_py_guard_t *g) {
    atomic_store_explicit(&g->state, UINT64_C(0), memory_order_release);
}

/* --------------------------------------------------------------------------
 * 64-bit Lock-Free Atomic Export / Finalize State (for Reservation & FrameView)
 *
 * Bit 63: FINALIZED (committed / aborted / consumed)
 * Bits [0..62]: export_view_count (active memoryviews + Arrow + DLPack exports)
 * -------------------------------------------------------------------------- */
#define IPC_VIEW_FINALIZED (UINT64_C(1) << 63)
#define IPC_VIEW_COUNT_MASK ((UINT64_C(1) << 63) - UINT64_C(1))

typedef enum ipc_view_finalize_rc_e {
    IPC_VIEW_FIN_OK         = 0,
    IPC_VIEW_FIN_ALREADY    = 1,
    IPC_VIEW_FIN_EXPORTED   = 2
} ipc_view_finalize_rc_t;

static inline bool ipc_view_try_acquire_export(_Atomic uint64_t *vs) {
    uint64_t s = atomic_load_explicit(vs, memory_order_acquire);
    for (;;) {
        if ((s & IPC_VIEW_FINALIZED) != UINT64_C(0)) {
            return false;
        }
        if ((s & IPC_VIEW_COUNT_MASK) == IPC_VIEW_COUNT_MASK) {
            return false;
        }
        if (atomic_compare_exchange_weak_explicit(
                vs, &s, s + UINT64_C(1),
                memory_order_acq_rel, memory_order_acquire)) {
            return true;
        }
    }
}

static inline void ipc_view_release_export(_Atomic uint64_t *vs) {
    atomic_fetch_sub_explicit(vs, UINT64_C(1), memory_order_release);
}

static inline ipc_view_finalize_rc_t ipc_view_try_finalize(_Atomic uint64_t *vs) {
    uint64_t s = atomic_load_explicit(vs, memory_order_acquire);
    for (;;) {
        if ((s & IPC_VIEW_FINALIZED) != UINT64_C(0)) {
            return IPC_VIEW_FIN_ALREADY;
        }
        if ((s & IPC_VIEW_COUNT_MASK) != UINT64_C(0)) {
            return IPC_VIEW_FIN_EXPORTED;
        }
        if (atomic_compare_exchange_weak_explicit(
                vs, &s, IPC_VIEW_FINALIZED,
                memory_order_acq_rel, memory_order_acquire)) {
            return IPC_VIEW_FIN_OK;
        }
    }
}

static inline bool ipc_view_is_active(const _Atomic uint64_t *vs) {
    return (atomic_load_explicit(vs, memory_order_acquire) & IPC_VIEW_FINALIZED) == UINT64_C(0);
}

static inline uint64_t ipc_view_export_count(const _Atomic uint64_t *vs) {
    return atomic_load_explicit(vs, memory_order_acquire) & IPC_VIEW_COUNT_MASK;
}

/* --------------------------------------------------------------------------
 * Zero-Dependency Apache Arrow C Data Interface (ABI-exact C11 definitions)
 * https://arrow.apache.org/docs/format/CDataInterface.html
 * -------------------------------------------------------------------------- */
struct ArrowSchema {
    const char *format;
    const char *name;
    const char *metadata;
    int64_t flags;
    int64_t n_children;
    struct ArrowSchema **children;
    struct ArrowSchema *dictionary;
    void (*release)(struct ArrowSchema *);
    void *private_data;
};

struct ArrowArray {
    int64_t length;
    int64_t null_count;
    int64_t offset;
    int64_t n_buffers;
    int64_t n_children;
    const void **buffers;
    struct ArrowArray **children;
    struct ArrowArray *dictionary;
    void (*release)(struct ArrowArray *);
    void *private_data;
};

/* --------------------------------------------------------------------------
 * Zero-Dependency DLPack v0.8 / v1.0 C ABI Definitions
 * https://dmlc.github.io/dlpack/latest/c_api.html
 * -------------------------------------------------------------------------- */
#define IPC_DLPACK_MAJOR_VERSION 1u
#define IPC_DLPACK_MINOR_VERSION 0u
#define IPC_DL_MAX_NDIM          8
#define IPC_DL_CPU               1
#define IPC_DL_INT               0u
#define IPC_DL_UINT              1u
#define IPC_DL_FLOAT             2u
#define IPC_DL_BFLOAT            4u
#define IPC_DL_BOOL              6u
#define IPC_DLPACK_FLAG_READ_ONLY  (UINT64_C(1) << 0)
#define IPC_DLPACK_FLAG_IS_COPIED  (UINT64_C(1) << 1)

typedef struct ipc_dl_version_s {
    uint32_t major;
    uint32_t minor;
} ipc_dl_version_t;

typedef struct ipc_dl_device_s {
    int32_t device_type;
    int32_t device_id;
} ipc_dl_device_t;

typedef struct ipc_dl_dtype_s {
    uint8_t  code;
    uint8_t  bits;
    uint16_t lanes;
} ipc_dl_dtype_t;

typedef struct ipc_dl_tensor_s {
    void           *data;
    ipc_dl_device_t device;
    int32_t         ndim;
    ipc_dl_dtype_t  dtype;
    int64_t        *shape;
    int64_t        *strides;
    uint64_t        byte_offset;
} ipc_dl_tensor_t;

typedef struct ipc_dl_managed_tensor_s {
    ipc_dl_tensor_t dl_tensor;
    void           *manager_ctx;
    void          (*deleter)(struct ipc_dl_managed_tensor_s *self);
} ipc_dl_managed_tensor_t;

typedef struct ipc_dl_managed_tensor_v1_s {
    ipc_dl_version_t version;
    void            *manager_ctx;
    void           (*deleter)(struct ipc_dl_managed_tensor_v1_s *self);
    uint64_t         flags;
    ipc_dl_tensor_t  dl_tensor;
} ipc_dl_managed_tensor_v1_t;

/* --------------------------------------------------------------------------
 * Per-module PEP 489 state (zero mutable C globals)
 * -------------------------------------------------------------------------- */
typedef struct ipc_mod_state_s {
    PyTypeObject *region_type;
    PyTypeObject *ring_type;
    PyTypeObject *reservation_type;
    PyTypeObject *frame_view_type;
    PyTypeObject *slab_pool_type;
    PyTypeObject *slab_buf_type;
    PyTypeObject *slab_tensor_view_type;
    PyTypeObject *sharded_channel_type;
    PyTypeObject *broadcast_hub_type;

    /* Imported from sluice._sluice_ext for unified exception hierarchy. */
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
} ipc_mod_state_t;

static ipc_mod_state_t *ipc_state_from_obj(PyObject *obj) {
    return (ipc_mod_state_t *)PyType_GetModuleState(Py_TYPE(obj));
}

static ipc_mod_state_t *ipc_state_from_type(PyTypeObject *tp) {
    return (ipc_mod_state_t *)PyType_GetModuleState(tp);
}

static PyObject *ipc_err_cls(ipc_mod_state_t *st, slc_err_t code) {
    switch (code) {
        case SLC_ERR_BUSY:              return st->err_busy;
        case SLC_ERR_CANCELLED:         return st->err_cancelled;
        case SLC_ERR_TIMEOUT:           return st->err_timeout;
        case SLC_ERR_OVER_BUDGET:       return st->err_over_budget;
        case SLC_ERR_ENGINE_CLOSING:    return st->err_engine_closing;
        case SLC_ERR_OVERLOADED:        return st->err_overloaded;
        case SLC_ERR_DEADLINE_EXCEEDED: return st->err_deadline;
        case SLC_ERR_FORK_POISONED:     return st->err_fork_poisoned;
        case SLC_ERR_WOULD_DEADLOCK:    return st->err_would_deadlock;
        default:                        return st->err_base;
    }
}

static PyObject *ipc_set_err(ipc_mod_state_t *st, slc_err_t code, const char *ctx) {
    if (code == SLC_ERR_INVALID_ARG) {
        PyErr_Format(PyExc_ValueError, "%s: invalid argument (%d)", ctx ? ctx : "sluice.ipc", (int)code);
        return NULL;
    }
    if (code == SLC_ERR_NO_MEM) {
        return PyErr_NoMemory();
    }
    PyObject *cls = ipc_err_cls(st, code);
    if (cls == NULL) {
        cls = PyExc_RuntimeError;
    }
    const char *name = slc_err_str(code);
    PyObject *msg = (ctx != NULL && ctx[0] != '\0')
        ? PyUnicode_FromFormat("%s: %s (%d)", ctx, name ? name : "SLC_ERR", (int)code)
        : PyUnicode_FromFormat("%s (%d)", name ? name : "SLC_ERR", (int)code);
    if (msg == NULL) {
        return NULL;
    }
    PyObject *exc = PyObject_CallFunctionObjArgs(cls, msg, NULL);
    Py_DECREF(msg);
    if (exc == NULL) {
        return NULL;
    }
    PyObject *code_obj = PyLong_FromLong((long)code);
    if (code_obj != NULL) {
        (void)PyObject_SetAttrString(exc, "code", code_obj);
        Py_DECREF(code_obj);
    }
    PyErr_SetObject((PyObject *)Py_TYPE(exc), exc);
    Py_DECREF(exc);
    return NULL;
}

static PyObject *ipc_set_closed_err(ipc_mod_state_t *st, const char *what) {
    return ipc_set_err(st, SLC_ERR_ENGINE_CLOSING, what);
}

static int ipc_dict_set_u64(PyObject *d, const char *k, uint64_t v) {
    PyObject *o = PyLong_FromUnsignedLongLong(v);
    if (o == NULL) {
        return -1;
    }
    int rc = PyDict_SetItemString(d, k, o);
    Py_DECREF(o);
    return rc;
}

static int ipc_dict_set_bool(PyObject *d, const char *k, int v) {
    PyObject *o = PyBool_FromLong(v ? 1 : 0);
    if (o == NULL) {
        return -1;
    }
    int rc = PyDict_SetItemString(d, k, o);
    Py_DECREF(o);
    return rc;
}

static uint32_t ipc_current_pid(void) {
#if defined(_WIN32)
    return (uint32_t)GetCurrentProcessId();
#else
    return (uint32_t)getpid();
#endif
}

/* --------------------------------------------------------------------------
 * Refcounted C Control Blocks
 * -------------------------------------------------------------------------- */
typedef struct py_ipc_region_ctrl_s {
    _Atomic uint32_t  refcnt;
    ipc_py_guard_t    guard;
    slc_ipc_region_t  region;
    void             *data;
    size_t            size;
    _Atomic uint64_t  export_count; /* active memoryviews + attached ShmRings */
} py_ipc_region_ctrl_t;

typedef struct py_ipc_ring_ctrl_s {
    _Atomic uint32_t      refcnt;
    ipc_py_guard_t        guard;
    slc_ipc_ring_t        ring;
    py_ipc_region_ctrl_t *region_ctrl; /* retained so shm cannot unmap while ring/views exist */
    uint64_t              capacity;
    uint64_t              max_payload_bytes;
} py_ipc_ring_ctrl_t;

static inline void py_ipc_region_ctrl_retain(py_ipc_region_ctrl_t *c) {
    atomic_fetch_add_explicit(&c->refcnt, 1u, memory_order_relaxed);
}

static void py_ipc_region_ctrl_release(py_ipc_region_ctrl_t *c) {
    if (c == NULL) {
        return;
    }
    if (atomic_fetch_sub_explicit(&c->refcnt, 1u, memory_order_acq_rel) != 1u) {
        return;
    }
    if (c->region != NULL) {
        slc_ipc_region_t reg = c->region;
        c->region = NULL;
        c->data = NULL;
        slc_ipc_region_destroy(reg);
        ipc_guard_finish_closed(&c->guard);
    }
    PyMem_RawFree(c);
}

static inline void py_ipc_ring_ctrl_retain(py_ipc_ring_ctrl_t *c) {
    atomic_fetch_add_explicit(&c->refcnt, 1u, memory_order_relaxed);
}

static void py_ipc_ring_ctrl_release(py_ipc_ring_ctrl_t *c) {
    if (c == NULL) {
        return;
    }
    if (atomic_fetch_sub_explicit(&c->refcnt, 1u, memory_order_acq_rel) != 1u) {
        return;
    }
    if (c->ring != NULL) {
        slc_ipc_ring_t r = c->ring;
        c->ring = NULL;
        slc_ipc_ring_destroy(r);
        ipc_guard_finish_closed(&c->guard);
    }
    if (c->region_ctrl != NULL) {
        atomic_fetch_sub_explicit(&c->region_ctrl->export_count, UINT64_C(1), memory_order_release);
        py_ipc_region_ctrl_release(c->region_ctrl);
        c->region_ctrl = NULL;
    }
    PyMem_RawFree(c);
}

/* --------------------------------------------------------------------------
 * Python Object Structs
 * -------------------------------------------------------------------------- */
typedef struct PySluiceShmRegion_s {
    PyObject_HEAD
    py_ipc_region_ctrl_t *ctrl;
} PySluiceShmRegion;

typedef struct PySluiceShmRing_s {
    PyObject_HEAD
    py_ipc_ring_ctrl_t *ctrl;
} PySluiceShmRing;

typedef struct PySluiceReservation_s {
    PyObject_HEAD
    py_ipc_ring_ctrl_t    *ring_ctrl;
    slc_ipc_reservation_t  res;
    _Atomic uint64_t       view_state;
} PySluiceReservation;

typedef struct PySluiceFrameView_s {
    PyObject_HEAD
    py_ipc_ring_ctrl_t    *ring_ctrl;
    slc_ipc_frame_view_t   fv;
    _Atomic uint64_t       view_state;
} PySluiceFrameView;

/* --------------------------------------------------------------------------
 * Shared Zero-Dependency DLPack Exporter (1D & Multi-Dimensional)
 * -------------------------------------------------------------------------- */
typedef struct py_ipc_dlpack_ctx_s {
    PyObject         *owner;       /* NULL if is_copied == 1 */
    _Atomic uint64_t *view_state;  /* NULL if is_copied == 1 */
    void             *owned_copy;  /* non-NULL if copy=True */
    int64_t           shape[IPC_DL_MAX_NDIM];
    int64_t           strides[IPC_DL_MAX_NDIM];
} py_ipc_dlpack_ctx_t;

typedef struct ipc_dl_dtype_entry_s {
    const char *name;
    uint8_t     code;
    uint8_t     bits;
} ipc_dl_dtype_entry_t;

static const ipc_dl_dtype_entry_t k_ipc_dl_dtypes[] = {
    {"int8",     IPC_DL_INT,    8u},
    {"int16",    IPC_DL_INT,   16u},
    {"int32",    IPC_DL_INT,   32u},
    {"int64",    IPC_DL_INT,   64u},
    {"uint8",    IPC_DL_UINT,   8u},
    {"uint16",   IPC_DL_UINT,  16u},
    {"uint32",   IPC_DL_UINT,  32u},
    {"uint64",   IPC_DL_UINT,  64u},
    {"float16",  IPC_DL_FLOAT, 16u},
    {"float32",  IPC_DL_FLOAT, 32u},
    {"float64",  IPC_DL_FLOAT, 64u},
    {"bfloat16", IPC_DL_BFLOAT,16u},
    {"bool",     IPC_DL_BOOL,   8u},
};

typedef struct ipc_dl_tensor_spec_s {
    const char    *dtype_name;
    ipc_dl_dtype_t dtype;
    int32_t        ndim;
    int64_t        shape[IPC_DL_MAX_NDIM];
    int64_t        strides[IPC_DL_MAX_NDIM];
    uint64_t       nbytes;
} ipc_dl_tensor_spec_t;

static int ipc_dlpack_parse_dtype(
    PyObject *dtype_obj,
    const char **out_name,
    ipc_dl_dtype_t *out_dtype) {
    if (dtype_obj == NULL || dtype_obj == Py_None) {
        *out_name = "uint8";
        out_dtype->code = IPC_DL_UINT;
        out_dtype->bits = 8u;
        out_dtype->lanes = 1u;
        return 0;
    }
    if (!PyUnicode_Check(dtype_obj)) {
        PyErr_SetString(PyExc_TypeError, "dtype must be a string");
        return -1;
    }
    Py_ssize_t len = 0;
    const char *s = PyUnicode_AsUTF8AndSize(dtype_obj, &len);
    if (s == NULL) {
        return -1;
    }
    const size_t count = sizeof(k_ipc_dl_dtypes) / sizeof(k_ipc_dl_dtypes[0]);
    for (size_t i = 0u; i < count; ++i) {
        if (strlen(k_ipc_dl_dtypes[i].name) == (size_t)len &&
            memcmp(k_ipc_dl_dtypes[i].name, s, (size_t)len) == 0) {
            *out_name = k_ipc_dl_dtypes[i].name;
            out_dtype->code = k_ipc_dl_dtypes[i].code;
            out_dtype->bits = k_ipc_dl_dtypes[i].bits;
            out_dtype->lanes = 1u;
            return 0;
        }
    }
    PyErr_Format(PyExc_ValueError, "unsupported DLPack dtype: %U", dtype_obj);
    return -1;
}

static int ipc_dlpack_parse_int64_seq(
    PyObject *seq_obj,
    const char *field_name,
    int64_t *out_vals,
    int32_t *out_len) {
    if (PyUnicode_Check(seq_obj) || PyBytes_Check(seq_obj) || !PySequence_Check(seq_obj)) {
        PyErr_Format(PyExc_TypeError, "%s must be a sequence of non-negative integers", field_name);
        return -1;
    }
    Py_ssize_t n = PySequence_Size(seq_obj);
    if (n < 0) {
        return -1;
    }
    if (n < 1 || n > IPC_DL_MAX_NDIM) {
        PyErr_Format(
            PyExc_ValueError,
            "%s length must be in [1, %d], got %zd",
            field_name, IPC_DL_MAX_NDIM, n);
        return -1;
    }
    for (Py_ssize_t i = 0; i < n; ++i) {
        PyObject *item = PySequence_GetItem(seq_obj, i);
        if (item == NULL) {
            return -1;
        }
        if (PyBool_Check(item)) {
            Py_DECREF(item);
            PyErr_Format(PyExc_TypeError, "%s elements must be integers, not bool", field_name);
            return -1;
        }
        long long val = PyLong_AsLongLong(item);
        Py_DECREF(item);
        if (val == -1 && PyErr_Occurred()) {
            return -1;
        }
        if (val < 0) {
            PyErr_Format(PyExc_ValueError, "%s elements must be non-negative", field_name);
            return -1;
        }
        out_vals[i] = (int64_t)val;
    }
    *out_len = (int32_t)n;
    return 0;
}

static int ipc_dlpack_parse_tensor_spec(
    PyObject *dtype_obj,
    PyObject *shape_obj,
    PyObject *strides_obj,
    const void *payload,
    uint32_t payload_len,
    ipc_dl_tensor_spec_t *out) {
    memset(out, 0, sizeof(*out));
    if (ipc_dlpack_parse_dtype(dtype_obj, &out->dtype_name, &out->dtype) < 0) {
        return -1;
    }
    const uint32_t itemsize = (uint32_t)(out->dtype.bits / 8u);
    if (itemsize == 0u) {
        PyErr_SetString(PyExc_ValueError, "invalid dtype itemsize");
        return -1;
    }
    if (payload != NULL && (((uintptr_t)payload) % (uintptr_t)itemsize) != 0u) {
        PyErr_Format(
            PyExc_ValueError,
            "buffer pointer is not %u-byte aligned for dtype '%s'",
            (unsigned int)itemsize,
            out->dtype_name);
        return -1;
    }

    if (shape_obj == NULL || shape_obj == Py_None) {
        if ((payload_len % itemsize) != 0u) {
            PyErr_Format(
                PyExc_ValueError,
                "payload length (%u) is not divisible by itemsize (%u) for dtype '%s'",
                (unsigned int)payload_len,
                (unsigned int)itemsize,
                out->dtype_name);
            return -1;
        }
        out->ndim = 1;
        out->shape[0] = (int64_t)(payload_len / itemsize);
    } else {
        if (ipc_dlpack_parse_int64_seq(shape_obj, "shape", out->shape, &out->ndim) < 0) {
            return -1;
        }
    }

    bool has_zero_dim = false;
    uint64_t numel = 1u;
    for (int32_t i = 0; i < out->ndim; ++i) {
        if (out->shape[i] == 0) {
            has_zero_dim = true;
            numel = 0u;
        } else if (!has_zero_dim) {
            if ((uint64_t)out->shape[i] > (uint64_t)INT64_MAX / numel) {
                PyErr_SetString(PyExc_ValueError, "tensor shape element count overflows int64");
                return -1;
            }
            numel *= (uint64_t)out->shape[i];
        }
    }

    if (strides_obj == NULL || strides_obj == Py_None) {
        int64_t stride = 1;
        for (int32_t i = out->ndim - 1; i >= 0; --i) {
            out->strides[i] = stride;
            if (i > 0) {
                int64_t dim = out->shape[i];
                if (dim == 0) {
                    stride = 0;
                } else {
                    if (stride > 0 && dim > INT64_MAX / stride) {
                        PyErr_SetString(PyExc_ValueError, "tensor strides overflow int64");
                        return -1;
                    }
                    stride *= dim;
                }
            }
        }
    } else {
        int32_t stride_ndim = 0;
        if (ipc_dlpack_parse_int64_seq(strides_obj, "strides", out->strides, &stride_ndim) < 0) {
            return -1;
        }
        if (stride_ndim != out->ndim) {
            PyErr_Format(
                PyExc_ValueError,
                "strides length (%d) must match shape ndim (%d)",
                (int)stride_ndim,
                (int)out->ndim);
            return -1;
        }
    }

    if (!has_zero_dim) {
        if (numel > UINT64_MAX / (uint64_t)itemsize) {
            PyErr_SetString(PyExc_ValueError, "tensor nbytes overflows uint64");
            return -1;
        }
        out->nbytes = numel * (uint64_t)itemsize;

        uint64_t max_elem_offset = 0u;
        for (int32_t i = 0; i < out->ndim; ++i) {
            uint64_t extent = (uint64_t)(out->shape[i] - 1);
            uint64_t st_i = (uint64_t)out->strides[i];
            if (extent > 0u && st_i > 0u) {
                if (extent > (UINT64_MAX - max_elem_offset) / st_i) {
                    PyErr_SetString(PyExc_ValueError, "tensor strides overflow buffer bounds");
                    return -1;
                }
                max_elem_offset += extent * st_i;
            }
        }
        if (max_elem_offset > (UINT64_MAX - (uint64_t)itemsize) / (uint64_t)itemsize) {
            PyErr_SetString(PyExc_ValueError, "tensor byte span overflows uint64");
            return -1;
        }
        uint64_t required_bytes = max_elem_offset * (uint64_t)itemsize + (uint64_t)itemsize;
        if (required_bytes > (uint64_t)payload_len) {
            PyErr_Format(
                PyExc_ValueError,
                "tensor view requires %llu bytes but buffer payload is %u bytes",
                (unsigned long long)required_bytes,
                (unsigned int)payload_len);
            return -1;
        }
    } else {
        out->nbytes = 0u;
    }

    return 0;
}

static void ipc_dlpack_ctx_free(py_ipc_dlpack_ctx_t *ctx) {
    if (ctx == NULL) {
        return;
    }
    if (ctx->owned_copy != NULL) {
        free(ctx->owned_copy);
        ctx->owned_copy = NULL;
    }
    if (ctx->view_state != NULL) {
        ipc_view_release_export(ctx->view_state);
        ctx->view_state = NULL;
    }
    if (ctx->owner != NULL) {
        PyObject *owner = ctx->owner;
        ctx->owner = NULL;
        if (Py_IsInitialized()) {
            PyGILState_STATE gstate = PyGILState_Ensure();
            Py_DECREF(owner);
            PyGILState_Release(gstate);
        }
    }
    free(ctx);
}

static void ipc_dlpack_v0_deleter(ipc_dl_managed_tensor_t *mt) {
    if (mt == NULL) {
        return;
    }
    py_ipc_dlpack_ctx_t *ctx = (py_ipc_dlpack_ctx_t *)mt->manager_ctx;
    mt->manager_ctx = NULL;
    ipc_dlpack_ctx_free(ctx);
    free(mt);
}

static void ipc_dlpack_v1_deleter(ipc_dl_managed_tensor_v1_t *mt) {
    if (mt == NULL) {
        return;
    }
    py_ipc_dlpack_ctx_t *ctx = (py_ipc_dlpack_ctx_t *)mt->manager_ctx;
    mt->manager_ctx = NULL;
    ipc_dlpack_ctx_free(ctx);
    free(mt);
}

static void ipc_dlpack_v0_capsule_destructor(PyObject *cap) {
    if (PyCapsule_IsValid(cap, "dltensor")) {
        ipc_dl_managed_tensor_t *mt =
            (ipc_dl_managed_tensor_t *)PyCapsule_GetPointer(cap, "dltensor");
        if (mt != NULL && mt->deleter != NULL) {
            mt->deleter(mt);
        }
    }
}

static void ipc_dlpack_v1_capsule_destructor(PyObject *cap) {
    if (PyCapsule_IsValid(cap, "dltensor_versioned")) {
        ipc_dl_managed_tensor_v1_t *mt =
            (ipc_dl_managed_tensor_v1_t *)PyCapsule_GetPointer(cap, "dltensor_versioned");
        if (mt != NULL && mt->deleter != NULL) {
            mt->deleter(mt);
        }
    }
}

static PyObject *ipc_export_dlpack_core(
    PyObject *owner,
    _Atomic uint64_t *view_state,
    void *payload,
    uint32_t payload_len,
    bool readonly,
    const ipc_dl_tensor_spec_t *spec,
    PyObject *max_ver_obj,
    PyObject *dl_device_obj,
    PyObject *copy_obj,
    const char *inactive_msg) {
    if (dl_device_obj != Py_None) {
        long dev_type = 0;
        long dev_id = 0;
        if (!PyTuple_Check(dl_device_obj) || PyTuple_Size(dl_device_obj) != 2) {
            PyErr_SetString(PyExc_ValueError, "dl_device must be a (device_type, device_id) tuple");
            return NULL;
        }
        PyObject *dev_type_obj = PyTuple_GetItem(dl_device_obj, 0);
        PyObject *dev_id_obj = PyTuple_GetItem(dl_device_obj, 1);
        if (dev_type_obj == NULL || dev_id_obj == NULL) {
            return NULL;
        }
        dev_type = PyLong_AsLong(dev_type_obj);
        if (dev_type == -1 && PyErr_Occurred()) {
            return NULL;
        }
        dev_id = PyLong_AsLong(dev_id_obj);
        if (dev_id == -1 && PyErr_Occurred()) {
            return NULL;
        }
        if (dev_type != IPC_DL_CPU || dev_id != 0) {
            PyErr_SetString(PyExc_BufferError, "sluice.ipc only supports CPU DLPack device (1, 0)");
            return NULL;
        }
    }

    bool do_copy = false;
    if (copy_obj != Py_None) {
        int truth = PyObject_IsTrue(copy_obj);
        if (truth < 0) {
            return NULL;
        }
        do_copy = (truth != 0);
    }

    bool use_versioned = false;
    if (max_ver_obj != Py_None) {
        if (!PyTuple_Check(max_ver_obj) || PyTuple_Size(max_ver_obj) != 2) {
            PyErr_SetString(PyExc_ValueError, "max_version must be a (major, minor) tuple");
            return NULL;
        }
        PyObject *maj_obj = PyTuple_GetItem(max_ver_obj, 0);
        PyObject *min_obj = PyTuple_GetItem(max_ver_obj, 1);
        if (maj_obj == NULL || min_obj == NULL) {
            return NULL;
        }
        long major = PyLong_AsLong(maj_obj);
        if (major == -1 && PyErr_Occurred()) {
            return NULL;
        }
        long minor = PyLong_AsLong(min_obj);
        if (minor == -1 && PyErr_Occurred()) {
            return NULL;
        }
        (void)minor;
        if (major >= 1) {
            use_versioned = true;
        }
    }

    /* Acquire export pin BEFORE reading/exposing payload. */
    if (!ipc_view_try_acquire_export(view_state)) {
        PyErr_SetString(PyExc_ValueError, inactive_msg);
        return NULL;
    }

    py_ipc_dlpack_ctx_t *ctx = (py_ipc_dlpack_ctx_t *)calloc(1u, sizeof(py_ipc_dlpack_ctx_t));
    if (ctx == NULL) {
        ipc_view_release_export(view_state);
        return PyErr_NoMemory();
    }
    for (int32_t i = 0; i < spec->ndim; ++i) {
        ctx->shape[i] = spec->shape[i];
        ctx->strides[i] = spec->strides[i];
    }

    void *data_ptr = payload;
    if (do_copy) {
        size_t alloc_len = (payload_len > 0u) ? (size_t)payload_len : 1u;
        ctx->owned_copy = malloc(alloc_len);
        if (ctx->owned_copy == NULL) {
            free(ctx);
            ipc_view_release_export(view_state);
            return PyErr_NoMemory();
        }
        if (payload_len > 0u && payload != NULL) {
            memcpy(ctx->owned_copy, payload, (size_t)payload_len);
        }
        data_ptr = ctx->owned_copy;
        /* Copy complete: release export pin immediately so ring/slab can advance. */
        ipc_view_release_export(view_state);
        ctx->owner = NULL;
        ctx->view_state = NULL;
    } else {
        ctx->owner = Py_NewRef(owner);
        ctx->view_state = view_state;
    }

    ipc_dl_tensor_t tensor;
    memset(&tensor, 0, sizeof(tensor));
    tensor.data = data_ptr;
    tensor.device.device_type = IPC_DL_CPU;
    tensor.device.device_id = 0;
    tensor.ndim = spec->ndim;
    tensor.dtype = spec->dtype;
    tensor.shape = ctx->shape;
    tensor.strides = ctx->strides;
    tensor.byte_offset = 0u;

    if (use_versioned) {
        ipc_dl_managed_tensor_v1_t *mt =
            (ipc_dl_managed_tensor_v1_t *)calloc(1u, sizeof(ipc_dl_managed_tensor_v1_t));
        if (mt == NULL) {
            ipc_dlpack_ctx_free(ctx);
            return PyErr_NoMemory();
        }
        mt->version.major = IPC_DLPACK_MAJOR_VERSION;
        mt->version.minor = IPC_DLPACK_MINOR_VERSION;
        mt->manager_ctx = ctx;
        mt->deleter = ipc_dlpack_v1_deleter;
        mt->flags = (readonly && !do_copy ? IPC_DLPACK_FLAG_READ_ONLY : UINT64_C(0)) |
                    (do_copy ? IPC_DLPACK_FLAG_IS_COPIED : UINT64_C(0));
        mt->dl_tensor = tensor;

        PyObject *cap = PyCapsule_New(mt, "dltensor_versioned", ipc_dlpack_v1_capsule_destructor);
        if (cap == NULL) {
            ipc_dlpack_v1_deleter(mt);
            return NULL;
        }
        return cap;
    }

    ipc_dl_managed_tensor_t *mt =
        (ipc_dl_managed_tensor_t *)calloc(1u, sizeof(ipc_dl_managed_tensor_t));
    if (mt == NULL) {
        ipc_dlpack_ctx_free(ctx);
        return PyErr_NoMemory();
    }
    mt->dl_tensor = tensor;
    mt->manager_ctx = ctx;
    mt->deleter = ipc_dlpack_v0_deleter;

    PyObject *cap = PyCapsule_New(mt, "dltensor", ipc_dlpack_v0_capsule_destructor);
    if (cap == NULL) {
        ipc_dlpack_v0_deleter(mt);
        return NULL;
    }
    return cap;
}

static PyObject *ipc_export_dlpack(
    PyObject *owner,
    _Atomic uint64_t *view_state,
    void *payload,
    uint32_t payload_len,
    bool readonly,
    PyObject *args,
    PyObject *kwds) {
    static char *kwlist[] = {"stream", "max_version", "dl_device", "copy", NULL};
    PyObject *stream_obj = Py_None;
    PyObject *max_ver_obj = Py_None;
    PyObject *dl_device_obj = Py_None;
    PyObject *copy_obj = Py_None;

    if (!PyArg_ParseTupleAndKeywords(
            args, kwds, "|OOOO:__dlpack__", kwlist,
            &stream_obj, &max_ver_obj, &dl_device_obj, &copy_obj)) {
        return NULL;
    }
    (void)stream_obj;

    ipc_dl_tensor_spec_t spec;
    memset(&spec, 0, sizeof(spec));
    spec.dtype_name = "uint8";
    spec.dtype.code = IPC_DL_UINT;
    spec.dtype.bits = 8u;
    spec.dtype.lanes = 1u;
    spec.ndim = 1;
    spec.shape[0] = (int64_t)payload_len;
    spec.strides[0] = 1;
    spec.nbytes = (uint64_t)payload_len;

    return ipc_export_dlpack_core(
        owner, view_state, payload, payload_len, readonly,
        &spec, max_ver_obj, dl_device_obj, copy_obj,
        "Cannot export DLPack from an inactive Reservation/FrameView");
}

static PyObject *ipc_dlpack_device(PyObject *Py_UNUSED(self), PyObject *Py_UNUSED(ignored)) {
    return Py_BuildValue("(ii)", IPC_DL_CPU, 0);
}

/* --------------------------------------------------------------------------
 * Zero-Dependency Apache Arrow C Data Interface Exporter (for FrameView)
 * -------------------------------------------------------------------------- */
typedef struct py_ipc_arrow_ctx_s {
    PyObject         *owner;
    _Atomic uint64_t *view_state;
    const void       *buffers[2];
} py_ipc_arrow_ctx_t;

static void ipc_arrow_schema_release(struct ArrowSchema *schema) {
    if (schema == NULL || schema->release == NULL) {
        return;
    }
    schema->release = NULL;
}

static void ipc_arrow_schema_capsule_destructor(PyObject *cap) {
    if (!PyCapsule_IsValid(cap, "arrow_schema")) {
        return;
    }
    struct ArrowSchema *schema =
        (struct ArrowSchema *)PyCapsule_GetPointer(cap, "arrow_schema");
    if (schema != NULL) {
        if (schema->release != NULL) {
            schema->release(schema);
        }
        free(schema);
    }
}

static void ipc_arrow_array_release(struct ArrowArray *array) {
    if (array == NULL || array->release == NULL) {
        return;
    }
    array->release = NULL;
    py_ipc_arrow_ctx_t *ctx = (py_ipc_arrow_ctx_t *)array->private_data;
    array->private_data = NULL;
    array->buffers = NULL;
    if (ctx != NULL) {
        if (ctx->view_state != NULL) {
            ipc_view_release_export(ctx->view_state);
            ctx->view_state = NULL;
        }
        if (ctx->owner != NULL) {
            PyObject *owner = ctx->owner;
            ctx->owner = NULL;
            if (Py_IsInitialized()) {
                PyGILState_STATE gstate = PyGILState_Ensure();
                Py_DECREF(owner);
                PyGILState_Release(gstate);
            }
        }
        free(ctx);
    }
}

static void ipc_arrow_array_capsule_destructor(PyObject *cap) {
    if (!PyCapsule_IsValid(cap, "arrow_array")) {
        return;
    }
    struct ArrowArray *array =
        (struct ArrowArray *)PyCapsule_GetPointer(cap, "arrow_array");
    if (array != NULL) {
        if (array->release != NULL) {
            array->release(array);
        }
        free(array);
    }
}

static PyObject *ipc_export_arrow_c_array(
    PyObject *owner,
    _Atomic uint64_t *view_state,
    const void *payload,
    uint32_t payload_len,
    const char *inactive_msg,
    const char *schema_err_msg,
    PyObject *args,
    PyObject *kwds) {
    static char *kwlist[] = {"requested_schema", NULL};
    PyObject *requested_schema = Py_None;
    if (!PyArg_ParseTupleAndKeywords(
            args, kwds, "|O:__arrow_c_array__", kwlist, &requested_schema)) {
        return NULL;
    }
    if (requested_schema != Py_None) {
        PyErr_SetString(PyExc_NotImplementedError, schema_err_msg);
        return NULL;
    }
    if (!ipc_view_try_acquire_export(view_state)) {
        PyErr_SetString(PyExc_ValueError, inactive_msg);
        return NULL;
    }

    struct ArrowSchema *schema = (struct ArrowSchema *)calloc(1u, sizeof(struct ArrowSchema));
    struct ArrowArray *array = (struct ArrowArray *)calloc(1u, sizeof(struct ArrowArray));
    py_ipc_arrow_ctx_t *ctx = (py_ipc_arrow_ctx_t *)calloc(1u, sizeof(py_ipc_arrow_ctx_t));
    if (schema == NULL || array == NULL || ctx == NULL) {
        free(schema);
        free(array);
        free(ctx);
        ipc_view_release_export(view_state);
        return PyErr_NoMemory();
    }

    /* Arrow uint8 primitive schema: format = "C", non-nullable (flags = 0). */
    schema->format = "C";
    schema->name = "";
    schema->metadata = NULL;
    schema->flags = 0;
    schema->n_children = 0;
    schema->children = NULL;
    schema->dictionary = NULL;
    schema->release = ipc_arrow_schema_release;
    schema->private_data = NULL;

    /* Arrow uint8 primitive array: 2 buffers = [validity=NULL, data=payload]. */
    ctx->owner = Py_NewRef(owner);
    ctx->view_state = view_state;
    ctx->buffers[0] = NULL;
    ctx->buffers[1] = payload;

    array->length = (int64_t)payload_len;
    array->null_count = 0;
    array->offset = 0;
    array->n_buffers = 2;
    array->n_children = 0;
    array->buffers = ctx->buffers;
    array->children = NULL;
    array->dictionary = NULL;
    array->release = ipc_arrow_array_release;
    array->private_data = ctx;

    PyObject *schema_cap = PyCapsule_New(
        schema, "arrow_schema", ipc_arrow_schema_capsule_destructor);
    if (schema_cap == NULL) {
        ipc_arrow_schema_release(schema);
        free(schema);
        ipc_arrow_array_release(array);
        free(array);
        return NULL;
    }
    PyObject *array_cap = PyCapsule_New(
        array, "arrow_array", ipc_arrow_array_capsule_destructor);
    if (array_cap == NULL) {
        Py_DECREF(schema_cap);
        ipc_arrow_array_release(array);
        free(array);
        return NULL;
    }
    PyObject *tup = PyTuple_Pack(2, schema_cap, array_cap);
    Py_DECREF(schema_cap);
    Py_DECREF(array_cap);
    return tup;
}

/* --------------------------------------------------------------------------
 * ShmRegion Type
 * -------------------------------------------------------------------------- */
static int region_traverse(PySluiceShmRegion *self, visitproc visit, void *arg) {
    Py_VISIT(Py_TYPE((PyObject *)self));
    return 0;
}

static int region_clear(PySluiceShmRegion *Py_UNUSED(self)) {
    return 0;
}

static void region_dealloc(PySluiceShmRegion *self) {
    PyObject_GC_UnTrack(self);
    PyObject *et = NULL, *ev = NULL, *etb = NULL;
    PyErr_Fetch(&et, &ev, &etb);
    py_ipc_region_ctrl_t *ctrl = self->ctrl;
    self->ctrl = NULL;
    if (ctrl != NULL) {
        py_ipc_region_ctrl_release(ctrl);
    }
    PyErr_Restore(et, ev, etb);
    PyTypeObject *tp = Py_TYPE((PyObject *)self);
    ipc_py_type_free(tp, (PyObject *)self);
    Py_DECREF(tp);
}

static PyObject *region_wrap_handle(PyTypeObject *type, slc_ipc_region_t reg) {
    py_ipc_region_ctrl_t *ctrl =
        (py_ipc_region_ctrl_t *)PyMem_RawCalloc(1u, sizeof(py_ipc_region_ctrl_t));
    if (ctrl == NULL) {
        slc_ipc_region_destroy(reg);
        return PyErr_NoMemory();
    }
    atomic_init(&ctrl->refcnt, 1u);
    ipc_guard_init(&ctrl->guard);
    ctrl->region = reg;
    ctrl->data = slc_ipc_region_data(reg);
    ctrl->size = slc_ipc_region_size(reg);
    atomic_init(&ctrl->export_count, UINT64_C(0));

    PySluiceShmRegion *self = (PySluiceShmRegion *)ipc_py_type_alloc(type, 0);
    if (self == NULL) {
        py_ipc_region_ctrl_release(ctrl);
        return NULL;
    }
    self->ctrl = ctrl;
    return (PyObject *)self;
}

static PyObject *region_create_anonymous(PyTypeObject *type, PyObject *args, PyObject *kwds) {
    static char *kwlist[] = {"size", "debug_name", NULL};
    Py_ssize_t size = 0;
    const char *debug_name = NULL;
    ipc_mod_state_t *st = ipc_state_from_type(type);

    if (!PyArg_ParseTupleAndKeywords(args, kwds, "n|z:create_anonymous", kwlist, &size, &debug_name)) {
        return NULL;
    }
    if (size <= 0) {
        PyErr_SetString(PyExc_ValueError, "size must be > 0");
        return NULL;
    }
    slc_ipc_region_t reg = NULL;
    slc_err_t rc = slc_ipc_region_create_anonymous((size_t)size, debug_name, &reg);
    if (rc != SLC_OK) {
        return ipc_set_err(st, rc, "slc_ipc_region_create_anonymous");
    }
    return region_wrap_handle(type, reg);
}

static PyObject *region_from_fd(PyTypeObject *type, PyObject *args, PyObject *kwds) {
    static char *kwlist[] = {"fd", "size", "take_ownership", NULL};
    int fd = -1;
    Py_ssize_t size = 0;
    int take_ownership = 1;
    ipc_mod_state_t *st = ipc_state_from_type(type);

    if (!PyArg_ParseTupleAndKeywords(args, kwds, "in|p:from_fd", kwlist, &fd, &size, &take_ownership)) {
        return NULL;
    }
    if (fd < 0 || size <= 0) {
        PyErr_SetString(PyExc_ValueError, "fd must be >= 0 and size must be > 0");
        return NULL;
    }
    slc_ipc_region_t reg = NULL;
    slc_err_t rc = slc_ipc_region_from_fd(fd, (size_t)size, take_ownership != 0, &reg);
    if (rc != SLC_OK) {
        return ipc_set_err(st, rc, "slc_ipc_region_from_fd");
    }
    return region_wrap_handle(type, reg);
}

static PyObject *region_open_named(PyTypeObject *type, PyObject *args, PyObject *kwds) {
    static char *kwlist[] = {"name", "size", "mode", NULL};
    const char *name = NULL;
    Py_ssize_t size = 0;
    unsigned int mode = SLC_IPC_SHM_CREATE_OR_OPEN;
    ipc_mod_state_t *st = ipc_state_from_type(type);

    if (!PyArg_ParseTupleAndKeywords(args, kwds, "sn|I:open_named", kwlist, &name, &size, &mode)) {
        return NULL;
    }
    if (size <= 0) {
        PyErr_SetString(PyExc_ValueError, "size must be > 0");
        return NULL;
    }
    slc_ipc_region_t reg = NULL;
    slc_err_t rc = slc_ipc_region_open_named(name, (size_t)size, mode, &reg);
    if (rc != SLC_OK) {
        return ipc_set_err(st, rc, "slc_ipc_region_open_named");
    }
    return region_wrap_handle(type, reg);
}

static PyObject *region_unlink_named(PyObject *Py_UNUSED(cls), PyObject *args) {
    const char *name = NULL;
    if (!PyArg_ParseTuple(args, "s:unlink_named", &name)) {
        return NULL;
    }
    slc_err_t rc = slc_ipc_region_unlink_named(name);
    if (rc != SLC_OK) {
        PyErr_Format(PyExc_OSError, "slc_ipc_region_unlink_named failed (%d)", (int)rc);
        return NULL;
    }
    Py_RETURN_NONE;
}

static PyObject *region_get_size(PySluiceShmRegion *self, void *Py_UNUSED(closure)) {
    ipc_mod_state_t *st = ipc_state_from_obj((PyObject *)self);
    py_ipc_region_ctrl_t *ctrl = self->ctrl;
    if (ctrl == NULL || !ipc_guard_enter(&ctrl->guard)) {
        return ipc_set_closed_err(st, "ShmRegion is closed");
    }
    size_t sz = ctrl->size;
    ipc_guard_leave(&ctrl->guard);
    return PyLong_FromSize_t(sz);
}

static PyObject *region_get_native_fd(PySluiceShmRegion *self, void *Py_UNUSED(closure)) {
    ipc_mod_state_t *st = ipc_state_from_obj((PyObject *)self);
    py_ipc_region_ctrl_t *ctrl = self->ctrl;
    if (ctrl == NULL || !ipc_guard_enter(&ctrl->guard)) {
        return ipc_set_closed_err(st, "ShmRegion is closed");
    }
    int fd = slc_ipc_region_native_fd(ctrl->region);
    ipc_guard_leave(&ctrl->guard);
    return PyLong_FromLong((long)fd);
}

static PyObject *region_get_closed(PySluiceShmRegion *self, void *Py_UNUSED(closure)) {
    py_ipc_region_ctrl_t *ctrl = self->ctrl;
    return PyBool_FromLong((ctrl == NULL || ipc_guard_is_closed(&ctrl->guard)) ? 1 : 0);
}

static PyObject *region_close(PySluiceShmRegion *self, PyObject *Py_UNUSED(ignored)) {
    ipc_mod_state_t *st = ipc_state_from_obj((PyObject *)self);
    py_ipc_region_ctrl_t *ctrl = self->ctrl;
    if (ctrl == NULL || ipc_guard_is_closed(&ctrl->guard)) {
        Py_RETURN_NONE;
    }
    ipc_py_close_state_t cs = ipc_guard_try_begin_close(&ctrl->guard);
    if (cs == IPC_CLOSE_ALREADY_CLOSED) {
        Py_RETURN_NONE;
    }
    if (cs != IPC_CLOSE_BEGIN) {
        return ipc_set_err(st, SLC_ERR_BUSY, "ShmRegion is busy");
    }
    if (atomic_load_explicit(&ctrl->export_count, memory_order_acquire) != UINT64_C(0)) {
        ipc_guard_abort_close(&ctrl->guard);
        PyErr_SetString(PyExc_BufferError,
                        "Cannot close ShmRegion while exported memoryviews or attached ShmRings exist");
        return NULL;
    }
    slc_ipc_region_t reg = ctrl->region;
    ctrl->region = NULL;
    ctrl->data = NULL;
    if (reg != NULL) {
        slc_ipc_region_destroy(reg);
    }
    ipc_guard_finish_closed(&ctrl->guard);
    Py_RETURN_NONE;
}

static PyObject *region_enter(PySluiceShmRegion *self, PyObject *Py_UNUSED(ignored)) {
    return Py_NewRef((PyObject *)self);
}

static PyObject *region_exit(PySluiceShmRegion *self, PyObject *Py_UNUSED(args)) {
    return region_close(self, NULL);
}

static int region_getbuffer(PySluiceShmRegion *self, Py_buffer *view, int flags) {
    py_ipc_region_ctrl_t *ctrl = self->ctrl;
    if (ctrl == NULL || !ipc_guard_enter(&ctrl->guard)) {
        PyErr_SetString(PyExc_ValueError, "ShmRegion is closed");
        return -1;
    }
    if (ctrl->size > (size_t)PY_SSIZE_T_MAX) {
        ipc_guard_leave(&ctrl->guard);
        PyErr_SetString(PyExc_OverflowError, "ShmRegion exceeds PY_SSIZE_T_MAX");
        return -1;
    }
    atomic_fetch_add_explicit(&ctrl->export_count, UINT64_C(1), memory_order_acq_rel);
    void *data = ctrl->data;
    Py_ssize_t len = (Py_ssize_t)ctrl->size;
    ipc_guard_leave(&ctrl->guard);

    if (PyBuffer_FillInfo(view, (PyObject *)self, data, len, 0, flags) < 0) {
        atomic_fetch_sub_explicit(&ctrl->export_count, UINT64_C(1), memory_order_release);
        return -1;
    }
    return 0;
}

static void region_releasebuffer(PySluiceShmRegion *self, Py_buffer *Py_UNUSED(view)) {
    py_ipc_region_ctrl_t *ctrl = self->ctrl;
    if (ctrl != NULL) {
        atomic_fetch_sub_explicit(&ctrl->export_count, UINT64_C(1), memory_order_release);
    }
}

static PyGetSetDef region_getset[] = {
    {"size", (getter)region_get_size, NULL, "Mapped region size in bytes", NULL},
    {"native_fd", (getter)region_get_native_fd, NULL, "Underlying OS file descriptor (-1 if unsupported)", NULL},
    {"closed", (getter)region_get_closed, NULL, "True if ShmRegion has been closed", NULL},
    {NULL, NULL, NULL, NULL, NULL}
};

static PyMethodDef region_methods[] = {
    {"create_anonymous", IPC_PY_CFUNC(region_create_anonymous), METH_CLASS | METH_VARARGS | METH_KEYWORDS,
     "Create an anonymous shared-memory region"},
    {"from_fd", IPC_PY_CFUNC(region_from_fd), METH_CLASS | METH_VARARGS | METH_KEYWORDS,
     "Map an existing OS shared-memory file descriptor"},
    {"open_named", IPC_PY_CFUNC(region_open_named), METH_CLASS | METH_VARARGS | METH_KEYWORDS,
     "Open or create a named POSIX/Win32 shared-memory region"},
    {"unlink_named", IPC_PY_CFUNC(region_unlink_named), METH_STATIC | METH_VARARGS,
     "Unlink a named shared-memory region"},
    {"close", IPC_PY_CFUNC(region_close), METH_NOARGS, "Unmap and close the shared-memory region"},
    {"__enter__", IPC_PY_CFUNC(region_enter), METH_NOARGS, "Enter context manager"},
    {"__exit__", IPC_PY_CFUNC(region_exit), METH_VARARGS, "Exit context manager"},
    {NULL, NULL, 0, NULL}
};

static PyType_Slot region_slots[] = {
    {Py_tp_doc, (void *)"Cross-process shared memory region handle (libsluice_ipc)"},
    {Py_tp_dealloc, (void *)(uintptr_t)region_dealloc},
    {Py_tp_traverse, (void *)(uintptr_t)region_traverse},
    {Py_tp_clear, (void *)(uintptr_t)region_clear},
    {Py_tp_getset, region_getset},
    {Py_tp_methods, region_methods},
    {Py_bf_getbuffer, (void *)(uintptr_t)region_getbuffer},
    {Py_bf_releasebuffer, (void *)(uintptr_t)region_releasebuffer},
    {0, NULL}
};

static PyType_Spec region_spec = {
    .name = "sluice._ipc_ext.ShmRegion",
    .basicsize = sizeof(PySluiceShmRegion),
    .itemsize = 0,
    .flags = IPC_PY_BASE_TPFLAGS,
    .slots = region_slots,
};

/* --------------------------------------------------------------------------
 * Reservation Type (Zero-Copy Writable Buffer Protocol + DLPack)
 * -------------------------------------------------------------------------- */
static int reservation_traverse(PySluiceReservation *self, visitproc visit, void *arg) {
    Py_VISIT(Py_TYPE((PyObject *)self));
    return 0;
}

static int reservation_clear(PySluiceReservation *Py_UNUSED(self)) {
    return 0;
}

static void reservation_dealloc(PySluiceReservation *self) {
    PyObject_GC_UnTrack(self);
    PyObject *et = NULL, *ev = NULL, *etb = NULL;
    PyErr_Fetch(&et, &ev, &etb);
    /* Dropping an uncommitted Reservation safely aborts (write_pos never advanced). */
    atomic_store_explicit(&self->view_state, IPC_VIEW_FINALIZED, memory_order_release);
    py_ipc_ring_ctrl_t *rc = self->ring_ctrl;
    self->ring_ctrl = NULL;
    if (rc != NULL) {
        py_ipc_ring_ctrl_release(rc);
    }
    PyErr_Restore(et, ev, etb);
    PyTypeObject *tp = Py_TYPE((PyObject *)self);
    ipc_py_type_free(tp, (PyObject *)self);
    Py_DECREF(tp);
}

static PyObject *reservation_new_internal(
    ipc_mod_state_t *st,
    py_ipc_ring_ctrl_t *ring_ctrl,
    const slc_ipc_reservation_t *res) {
    /* Takes ownership of caller's pre-retained ring_ctrl reference. */
    PySluiceReservation *self =
        (PySluiceReservation *)ipc_py_type_alloc(st->reservation_type, 0);
    if (self == NULL) {
        py_ipc_ring_ctrl_release(ring_ctrl);
        return NULL;
    }
    self->ring_ctrl = ring_ctrl;
    self->res = *res;
    atomic_init(&self->view_state, UINT64_C(0));
    return (PyObject *)self;
}

static PyObject *reservation_commit(PySluiceReservation *self, PyObject *Py_UNUSED(ignored)) {
    ipc_mod_state_t *st = ipc_state_from_obj((PyObject *)self);
    ipc_view_finalize_rc_t frc = ipc_view_try_finalize(&self->view_state);
    if (frc == IPC_VIEW_FIN_EXPORTED) {
        PyErr_SetString(
            PyExc_BufferError,
            "Cannot commit Reservation while exported memoryviews or DLPack tensors are still alive");
        return NULL;
    }
    if (frc == IPC_VIEW_FIN_ALREADY) {
        PyErr_SetString(PyExc_ValueError, "Reservation has already been committed or aborted");
        return NULL;
    }
    py_ipc_ring_ctrl_t *rc = self->ring_ctrl;
    self->ring_ctrl = NULL;
    if (rc == NULL || !ipc_guard_enter(&rc->guard)) {
        if (rc != NULL) {
            py_ipc_ring_ctrl_release(rc);
        }
        return ipc_set_closed_err(st, "ShmRing is closed");
    }
    slc_err_t err = slc_ipc_ring_commit(rc->ring, &self->res);
    ipc_guard_leave(&rc->guard);
    py_ipc_ring_ctrl_release(rc);
    if (err != SLC_OK) {
        return ipc_set_err(st, err, "slc_ipc_ring_commit");
    }
    Py_RETURN_NONE;
}

static PyObject *reservation_abort(PySluiceReservation *self, PyObject *Py_UNUSED(ignored)) {
    ipc_view_finalize_rc_t frc = ipc_view_try_finalize(&self->view_state);
    if (frc == IPC_VIEW_FIN_EXPORTED) {
        PyErr_SetString(
            PyExc_BufferError,
            "Cannot abort Reservation while exported memoryviews or DLPack tensors are still alive");
        return NULL;
    }
    if (frc == IPC_VIEW_FIN_ALREADY) {
        Py_RETURN_NONE;
    }
    self->res.active = 0u;
    py_ipc_ring_ctrl_t *rc = self->ring_ctrl;
    self->ring_ctrl = NULL;
    if (rc != NULL) {
        py_ipc_ring_ctrl_release(rc);
    }
    Py_RETURN_NONE;
}

static PyObject *reservation_enter(PySluiceReservation *self, PyObject *Py_UNUSED(ignored)) {
    if (!ipc_view_is_active(&self->view_state)) {
        PyErr_SetString(PyExc_ValueError, "Reservation is no longer active");
        return NULL;
    }
    return Py_NewRef((PyObject *)self);
}

static PyObject *reservation_exit(PySluiceReservation *self, PyObject *args) {
    PyObject *exc_type = Py_None;
    PyObject *exc_val = Py_None;
    PyObject *exc_tb = Py_None;
    if (!PyArg_ParseTuple(args, "OOO:__exit__", &exc_type, &exc_val, &exc_tb)) {
        return NULL;
    }
    if (!ipc_view_is_active(&self->view_state)) {
        Py_RETURN_FALSE;
    }
    if (exc_type != Py_None) {
        /* Exception inside with-block: abort without committing. */
        PyObject *r = reservation_abort(self, NULL);
        if (r == NULL) {
            return NULL;
        }
        Py_DECREF(r);
        Py_RETURN_FALSE;
    }
    PyObject *r = reservation_commit(self, NULL);
    if (r == NULL) {
        return NULL;
    }
    Py_DECREF(r);
    Py_RETURN_FALSE;
}

static Py_ssize_t reservation_len(PySluiceReservation *self) {
    return (Py_ssize_t)self->res.payload_len;
}

static int reservation_getbuffer(PySluiceReservation *self, Py_buffer *view, int flags) {
    if (!ipc_view_try_acquire_export(&self->view_state)) {
        PyErr_SetString(PyExc_ValueError, "Reservation has already been committed or aborted");
        return -1;
    }
    if (PyBuffer_FillInfo(
            view, (PyObject *)self, self->res.payload,
            (Py_ssize_t)self->res.payload_len, 0 /* writable */, flags) < 0) {
        ipc_view_release_export(&self->view_state);
        return -1;
    }
    return 0;
}

static void reservation_releasebuffer(PySluiceReservation *self, Py_buffer *Py_UNUSED(view)) {
    ipc_view_release_export(&self->view_state);
}

static PyObject *reservation_dlpack(PySluiceReservation *self, PyObject *args, PyObject *kwds) {
    return ipc_export_dlpack(
        (PyObject *)self, &self->view_state,
        self->res.payload, self->res.payload_len,
        false /* writable */, args, kwds);
}

static PyObject *reservation_get_active(PySluiceReservation *self, void *Py_UNUSED(closure)) {
    return PyBool_FromLong(ipc_view_is_active(&self->view_state) ? 1 : 0);
}

static PyObject *reservation_get_length(PySluiceReservation *self, void *Py_UNUSED(closure)) {
    return PyLong_FromUnsignedLong(self->res.payload_len);
}

static PyObject *reservation_get_user_flags(PySluiceReservation *self, void *Py_UNUSED(closure)) {
    return PyLong_FromUnsignedLong(self->res.user_flags);
}

static PyObject *reservation_get_export_count(PySluiceReservation *self, void *Py_UNUSED(closure)) {
    return PyLong_FromUnsignedLongLong(ipc_view_export_count(&self->view_state));
}

static PyGetSetDef reservation_getset[] = {
    {"active", (getter)reservation_get_active, NULL, "True while reservation is uncommitted/unaborted", NULL},
    {"length", (getter)reservation_get_length, NULL, "Payload byte length", NULL},
    {"user_flags", (getter)reservation_get_user_flags, NULL, "User-defined frame flags", NULL},
    {"export_count", (getter)reservation_get_export_count, NULL, "Number of live exported views/capsules", NULL},
    {NULL, NULL, NULL, NULL, NULL}
};

static PyMethodDef reservation_methods[] = {
    {"commit", IPC_PY_CFUNC(reservation_commit), METH_NOARGS, "Commit reserved frame to the ring"},
    {"abort", IPC_PY_CFUNC(reservation_abort), METH_NOARGS, "Abort reservation without publishing"},
    {"__enter__", IPC_PY_CFUNC(reservation_enter), METH_NOARGS, "Enter RAII reservation context"},
    {"__exit__", IPC_PY_CFUNC(reservation_exit), METH_VARARGS, "Commit on normal exit or abort on exception"},
    {"__dlpack__", IPC_PY_CFUNC(reservation_dlpack), METH_VARARGS | METH_KEYWORDS,
     "Export zero-copy writable uint8 CPU DLPack capsule"},
    {"__dlpack_device__", IPC_PY_CFUNC(ipc_dlpack_device), METH_NOARGS,
     "Return DLPack CPU device tuple (1, 0)"},
    {NULL, NULL, 0, NULL}
};

static PyType_Slot reservation_slots[] = {
    {Py_tp_doc, (void *)"Zero-copy writable ShmRing producer reservation"},
    {Py_tp_dealloc, (void *)(uintptr_t)reservation_dealloc},
    {Py_tp_traverse, (void *)(uintptr_t)reservation_traverse},
    {Py_tp_clear, (void *)(uintptr_t)reservation_clear},
    {Py_tp_getset, reservation_getset},
    {Py_tp_methods, reservation_methods},
    {Py_sq_length, (void *)(uintptr_t)reservation_len},
    {Py_bf_getbuffer, (void *)(uintptr_t)reservation_getbuffer},
    {Py_bf_releasebuffer, (void *)(uintptr_t)reservation_releasebuffer},
    {0, NULL}
};

static PyType_Spec reservation_spec = {
    .name = "sluice._ipc_ext.Reservation",
    .basicsize = sizeof(PySluiceReservation),
    .itemsize = 0,
    .flags = IPC_PY_BASE_TPFLAGS,
    .slots = reservation_slots,
};

/* --------------------------------------------------------------------------
 * FrameView Type (Zero-Copy Read-Only Buffer + Arrow PyCapsule + DLPack)
 * -------------------------------------------------------------------------- */
static int frame_view_traverse(PySluiceFrameView *self, visitproc visit, void *arg) {
    Py_VISIT(Py_TYPE((PyObject *)self));
    return 0;
}

static int frame_view_clear(PySluiceFrameView *Py_UNUSED(self)) {
    return 0;
}

static void frame_view_dealloc(PySluiceFrameView *self) {
    PyObject_GC_UnTrack(self);
    PyObject *et = NULL, *ev = NULL, *etb = NULL;
    PyErr_Fetch(&et, &ev, &etb);
    atomic_store_explicit(&self->view_state, IPC_VIEW_FINALIZED, memory_order_release);
    py_ipc_ring_ctrl_t *rc = self->ring_ctrl;
    self->ring_ctrl = NULL;
    if (rc != NULL) {
        py_ipc_ring_ctrl_release(rc);
    }
    PyErr_Restore(et, ev, etb);
    PyTypeObject *tp = Py_TYPE((PyObject *)self);
    ipc_py_type_free(tp, (PyObject *)self);
    Py_DECREF(tp);
}

static PyObject *frame_view_new_internal(
    ipc_mod_state_t *st,
    py_ipc_ring_ctrl_t *ring_ctrl,
    const slc_ipc_frame_view_t *fv) {
    /* Takes ownership of caller's pre-retained ring_ctrl reference. */
    PySluiceFrameView *self =
        (PySluiceFrameView *)ipc_py_type_alloc(st->frame_view_type, 0);
    if (self == NULL) {
        py_ipc_ring_ctrl_release(ring_ctrl);
        return NULL;
    }
    self->ring_ctrl = ring_ctrl;
    self->fv = *fv;
    atomic_init(&self->view_state, UINT64_C(0));
    return (PyObject *)self;
}

static PyObject *frame_view_consume(PySluiceFrameView *self, PyObject *Py_UNUSED(ignored)) {
    ipc_mod_state_t *st = ipc_state_from_obj((PyObject *)self);
    ipc_view_finalize_rc_t frc = ipc_view_try_finalize(&self->view_state);
    if (frc == IPC_VIEW_FIN_EXPORTED) {
        PyErr_SetString(
            PyExc_BufferError,
            "Cannot consume FrameView while exported memoryviews, Arrow arrays, or DLPack tensors are still alive");
        return NULL;
    }
    if (frc == IPC_VIEW_FIN_ALREADY) {
        PyErr_SetString(PyExc_ValueError, "FrameView has already been consumed");
        return NULL;
    }
    py_ipc_ring_ctrl_t *rc = self->ring_ctrl;
    self->ring_ctrl = NULL;
    if (rc == NULL || !ipc_guard_enter(&rc->guard)) {
        if (rc != NULL) {
            py_ipc_ring_ctrl_release(rc);
        }
        return ipc_set_closed_err(st, "ShmRing is closed");
    }
    slc_err_t err = slc_ipc_ring_consume(rc->ring, &self->fv);
    ipc_guard_leave(&rc->guard);
    py_ipc_ring_ctrl_release(rc);
    if (err != SLC_OK) {
        return ipc_set_err(st, err, "slc_ipc_ring_consume");
    }
    Py_RETURN_NONE;
}

static PyObject *frame_view_enter(PySluiceFrameView *self, PyObject *Py_UNUSED(ignored)) {
    if (!ipc_view_is_active(&self->view_state)) {
        PyErr_SetString(PyExc_ValueError, "FrameView has already been consumed");
        return NULL;
    }
    return Py_NewRef((PyObject *)self);
}

static PyObject *frame_view_exit(PySluiceFrameView *self, PyObject *args) {
    PyObject *exc_type = Py_None;
    PyObject *exc_val = Py_None;
    PyObject *exc_tb = Py_None;
    if (!PyArg_ParseTuple(args, "OOO:__exit__", &exc_type, &exc_val, &exc_tb)) {
        return NULL;
    }
    if (!ipc_view_is_active(&self->view_state)) {
        Py_RETURN_FALSE;
    }
    PyObject *r = frame_view_consume(self, NULL);
    if (r == NULL) {
        return NULL;
    }
    Py_DECREF(r);
    Py_RETURN_FALSE;
}

static Py_ssize_t frame_view_len(PySluiceFrameView *self) {
    return (Py_ssize_t)self->fv.payload_len;
}

static int frame_view_getbuffer(PySluiceFrameView *self, Py_buffer *view, int flags) {
    if ((flags & PyBUF_WRITABLE) != 0) {
        PyErr_SetString(PyExc_BufferError, "FrameView buffer is read-only");
        return -1;
    }
    if (!ipc_view_try_acquire_export(&self->view_state)) {
        PyErr_SetString(PyExc_ValueError, "FrameView has already been consumed");
        return -1;
    }
    if (PyBuffer_FillInfo(
            view, (PyObject *)self, (void *)self->fv.payload,
            (Py_ssize_t)self->fv.payload_len, 1 /* readonly */, flags) < 0) {
        ipc_view_release_export(&self->view_state);
        return -1;
    }
    return 0;
}

static void frame_view_releasebuffer(PySluiceFrameView *self, Py_buffer *Py_UNUSED(view)) {
    ipc_view_release_export(&self->view_state);
}

static PyObject *frame_view_arrow_c_array(
    PySluiceFrameView *self, PyObject *args, PyObject *kwds) {
    return ipc_export_arrow_c_array(
        (PyObject *)self,
        &self->view_state,
        self->fv.payload,
        self->fv.payload_len,
        "FrameView has already been consumed",
        "FrameView.__arrow_c_array__ only exports non-nullable uint8 ('C') arrays",
        args,
        kwds);
}

static PyObject *frame_view_dlpack(PySluiceFrameView *self, PyObject *args, PyObject *kwds) {
    return ipc_export_dlpack(
        (PyObject *)self, &self->view_state,
        (void *)self->fv.payload, self->fv.payload_len,
        true /* readonly */, args, kwds);
}

static PyObject *frame_view_get_active(PySluiceFrameView *self, void *Py_UNUSED(closure)) {
    return PyBool_FromLong(ipc_view_is_active(&self->view_state) ? 1 : 0);
}

static PyObject *frame_view_get_length(PySluiceFrameView *self, void *Py_UNUSED(closure)) {
    return PyLong_FromUnsignedLong(self->fv.payload_len);
}

static PyObject *frame_view_get_user_flags(PySluiceFrameView *self, void *Py_UNUSED(closure)) {
    return PyLong_FromUnsignedLong(self->fv.user_flags);
}

static PyObject *frame_view_get_export_count(PySluiceFrameView *self, void *Py_UNUSED(closure)) {
    return PyLong_FromUnsignedLongLong(ipc_view_export_count(&self->view_state));
}

static PyGetSetDef frame_view_getset[] = {
    {"active", (getter)frame_view_get_active, NULL, "True while frame has not been consumed", NULL},
    {"length", (getter)frame_view_get_length, NULL, "Payload byte length", NULL},
    {"user_flags", (getter)frame_view_get_user_flags, NULL, "User-defined frame flags", NULL},
    {"export_count", (getter)frame_view_get_export_count, NULL, "Number of live exported views/capsules", NULL},
    {NULL, NULL, NULL, NULL, NULL}
};

static PyMethodDef frame_view_methods[] = {
    {"consume", IPC_PY_CFUNC(frame_view_consume), METH_NOARGS, "Consume frame and advance read_pos"},
    {"__enter__", IPC_PY_CFUNC(frame_view_enter), METH_NOARGS, "Enter RAII frame context"},
    {"__exit__", IPC_PY_CFUNC(frame_view_exit), METH_VARARGS, "Consume frame on context exit"},
    {"__arrow_c_array__", IPC_PY_CFUNC(frame_view_arrow_c_array), METH_VARARGS | METH_KEYWORDS,
     "Export zero-copy non-nullable uint8 Arrow C Data Interface PyCapsule pair"},
    {"__dlpack__", IPC_PY_CFUNC(frame_view_dlpack), METH_VARARGS | METH_KEYWORDS,
     "Export zero-copy read-only uint8 CPU DLPack capsule"},
    {"__dlpack_device__", IPC_PY_CFUNC(ipc_dlpack_device), METH_NOARGS,
     "Return DLPack CPU device tuple (1, 0)"},
    {NULL, NULL, 0, NULL}
};

static PyType_Slot frame_view_slots[] = {
    {Py_tp_doc, (void *)"Zero-copy read-only ShmRing consumer frame view"},
    {Py_tp_dealloc, (void *)(uintptr_t)frame_view_dealloc},
    {Py_tp_traverse, (void *)(uintptr_t)frame_view_traverse},
    {Py_tp_clear, (void *)(uintptr_t)frame_view_clear},
    {Py_tp_getset, frame_view_getset},
    {Py_tp_methods, frame_view_methods},
    {Py_sq_length, (void *)(uintptr_t)frame_view_len},
    {Py_bf_getbuffer, (void *)(uintptr_t)frame_view_getbuffer},
    {Py_bf_releasebuffer, (void *)(uintptr_t)frame_view_releasebuffer},
    {0, NULL}
};

static PyType_Spec frame_view_spec = {
    .name = "sluice._ipc_ext.FrameView",
    .basicsize = sizeof(PySluiceFrameView),
    .itemsize = 0,
    .flags = IPC_PY_BASE_TPFLAGS,
    .slots = frame_view_slots,
};

/* --------------------------------------------------------------------------
 * ShmRing Type
 * -------------------------------------------------------------------------- */
static int ring_traverse(PySluiceShmRing *self, visitproc visit, void *arg) {
    Py_VISIT(Py_TYPE((PyObject *)self));
    return 0;
}

static int ring_clear(PySluiceShmRing *Py_UNUSED(self)) {
    return 0;
}

static void ring_dealloc(PySluiceShmRing *self) {
    PyObject_GC_UnTrack(self);
    PyObject *et = NULL, *ev = NULL, *etb = NULL;
    PyErr_Fetch(&et, &ev, &etb);
    py_ipc_ring_ctrl_t *ctrl = self->ctrl;
    self->ctrl = NULL;
    if (ctrl != NULL) {
        py_ipc_ring_ctrl_release(ctrl);
    }
    PyErr_Restore(et, ev, etb);
    PyTypeObject *tp = Py_TYPE((PyObject *)self);
    ipc_py_type_free(tp, (PyObject *)self);
    Py_DECREF(tp);
}

static PyObject *ring_create_from_region(
    PyTypeObject *type,
    PyObject *region_obj,
    bool do_init,
    uint64_t data_capacity,
    uint32_t flags) {
    ipc_mod_state_t *st = ipc_state_from_type(type);
    if (!PyObject_TypeCheck(region_obj, st->region_type)) {
        PyErr_SetString(PyExc_TypeError, "region must be a sluice._ipc_ext.ShmRegion");
        return NULL;
    }
    PySluiceShmRegion *reg_py = (PySluiceShmRegion *)region_obj;
    py_ipc_region_ctrl_t *rctrl = reg_py->ctrl;
    if (rctrl == NULL || !ipc_guard_enter(&rctrl->guard)) {
        return ipc_set_closed_err(st, "ShmRegion is closed");
    }

    /* Pin region export_count so region.close() cannot unmap while ring is live. */
    atomic_fetch_add_explicit(&rctrl->export_count, UINT64_C(1), memory_order_acq_rel);
    py_ipc_region_ctrl_retain(rctrl);
    void *base = rctrl->data;
    size_t bytes = rctrl->size;
    ipc_guard_leave(&rctrl->guard);

    slc_ipc_ring_t ring = NULL;
    slc_err_t rc;
    if (do_init) {
        uint64_t eff_cap = data_capacity;
        if (eff_cap == UINT64_C(0) && bytes > 256u) {
            /* Default: infer largest power-of-two capacity fitting in (region.size - 256B header). */
            uint64_t avail = (uint64_t)(bytes - 256u);
            uint64_t pow2 = UINT64_C(1);
            while ((pow2 << 1u) != UINT64_C(0) && (pow2 << 1u) <= avail) {
                pow2 <<= 1u;
            }
            eff_cap = pow2;
        }
        slc_ipc_config_t cfg;
        memset(&cfg, 0, sizeof(cfg));
        cfg.struct_size = (uint32_t)sizeof(cfg);
        cfg.flags = flags;
        cfg.data_capacity = eff_cap;
        rc = slc_ipc_ring_init(base, bytes, &cfg, &ring);
    } else {
        rc = slc_ipc_ring_attach(base, bytes, &ring);
    }

    if (rc != SLC_OK) {
        atomic_fetch_sub_explicit(&rctrl->export_count, UINT64_C(1), memory_order_release);
        py_ipc_region_ctrl_release(rctrl);
        return ipc_set_err(st, rc, do_init ? "slc_ipc_ring_init" : "slc_ipc_ring_attach");
    }

    py_ipc_ring_ctrl_t *ctrl =
        (py_ipc_ring_ctrl_t *)PyMem_RawCalloc(1u, sizeof(py_ipc_ring_ctrl_t));
    if (ctrl == NULL) {
        slc_ipc_ring_destroy(ring);
        atomic_fetch_sub_explicit(&rctrl->export_count, UINT64_C(1), memory_order_release);
        py_ipc_region_ctrl_release(rctrl);
        return PyErr_NoMemory();
    }
    atomic_init(&ctrl->refcnt, 1u);
    ipc_guard_init(&ctrl->guard);
    ctrl->ring = ring;
    ctrl->region_ctrl = rctrl; /* transfers retained ref + export_count pin */
    ctrl->capacity = slc_ipc_ring_capacity(ring);
    ctrl->max_payload_bytes = slc_ipc_ring_max_payload_bytes(ring);

    PySluiceShmRing *self = (PySluiceShmRing *)ipc_py_type_alloc(type, 0);
    if (self == NULL) {
        py_ipc_ring_ctrl_release(ctrl);
        return NULL;
    }
    self->ctrl = ctrl;
    return (PyObject *)self;
}

static PyObject *ring_init_cls(PyTypeObject *type, PyObject *args, PyObject *kwds) {
    static char *kwlist[] = {"region", "data_capacity", "flags", NULL};
    PyObject *region_obj = NULL;
    unsigned long long data_capacity = 0ULL;
    unsigned int flags = (unsigned int)(SLC_IPC_FLAG_SHARED_FUTEX | SLC_IPC_FLAG_PEER_LIVENESS);
    if (!PyArg_ParseTupleAndKeywords(
            args, kwds, "O|KI:init", kwlist, &region_obj, &data_capacity, &flags)) {
        return NULL;
    }
    return ring_create_from_region(type, region_obj, true, (uint64_t)data_capacity, (uint32_t)flags);
}

static PyObject *ring_attach_cls(PyTypeObject *type, PyObject *args, PyObject *kwds) {
    static char *kwlist[] = {"region", NULL};
    PyObject *region_obj = NULL;
    if (!PyArg_ParseTupleAndKeywords(args, kwds, "O:attach", kwlist, &region_obj)) {
        return NULL;
    }
    return ring_create_from_region(type, region_obj, false, UINT64_C(0), 0u);
}

static PyObject *ring_try_reserve(PySluiceShmRing *self, PyObject *args, PyObject *kwds) {
    static char *kwlist[] = {"length", "user_flags", NULL};
    unsigned int length = 0u;
    unsigned int user_flags = 0u;
    ipc_mod_state_t *st = ipc_state_from_obj((PyObject *)self);
    if (!PyArg_ParseTupleAndKeywords(
            args, kwds, "I|I:try_reserve", kwlist, &length, &user_flags)) {
        return NULL;
    }
    py_ipc_ring_ctrl_t *ctrl = self->ctrl;
    if (ctrl == NULL || !ipc_guard_enter(&ctrl->guard)) {
        return ipc_set_closed_err(st, "ShmRing is closed");
    }
    slc_ipc_reservation_t res;
    memset(&res, 0, sizeof(res));
    slc_err_t rc = slc_ipc_ring_try_reserve(ctrl->ring, (uint32_t)length, (uint32_t)user_flags, &res);
    if (rc == SLC_OK) {
        /* Retain ring_ctrl BEFORE leaving guard so concurrent ring.close() sees refcnt > 1. */
        py_ipc_ring_ctrl_retain(ctrl);
    }
    ipc_guard_leave(&ctrl->guard);

    if (rc == SLC_ERR_BUSY) {
        Py_RETURN_NONE;
    }
    if (rc != SLC_OK) {
        return ipc_set_err(st, rc, "slc_ipc_ring_try_reserve");
    }
    return reservation_new_internal(st, ctrl, &res);
}

static PyObject *ring_try_peek(PySluiceShmRing *self, PyObject *Py_UNUSED(ignored)) {
    ipc_mod_state_t *st = ipc_state_from_obj((PyObject *)self);
    py_ipc_ring_ctrl_t *ctrl = self->ctrl;
    if (ctrl == NULL || !ipc_guard_enter(&ctrl->guard)) {
        return ipc_set_closed_err(st, "ShmRing is closed");
    }
    slc_ipc_frame_view_t fv;
    memset(&fv, 0, sizeof(fv));
    slc_err_t rc = slc_ipc_ring_try_peek(ctrl->ring, &fv);
    if (rc == SLC_OK) {
        /* Retain ring_ctrl BEFORE leaving guard so concurrent ring.close() sees refcnt > 1. */
        py_ipc_ring_ctrl_retain(ctrl);
    }
    ipc_guard_leave(&ctrl->guard);

    if (rc == SLC_ERR_BUSY) {
        Py_RETURN_NONE;
    }
    if (rc != SLC_OK) {
        return ipc_set_err(st, rc, "slc_ipc_ring_try_peek");
    }
    return frame_view_new_internal(st, ctrl, &fv);
}

static PyObject *ring_wait_readable(PySluiceShmRing *self, PyObject *args, PyObject *kwds) {
    static char *kwlist[] = {"timeout_ns", NULL};
    unsigned long long timeout_ns = 0ULL;
    ipc_mod_state_t *st = ipc_state_from_obj((PyObject *)self);
    if (!PyArg_ParseTupleAndKeywords(args, kwds, "|K:wait_readable", kwlist, &timeout_ns)) {
        return NULL;
    }
    py_ipc_ring_ctrl_t *ctrl = self->ctrl;
    if (ctrl == NULL || !ipc_guard_enter(&ctrl->guard)) {
        return ipc_set_closed_err(st, "ShmRing is closed");
    }
    slc_err_t rc;
    Py_BEGIN_ALLOW_THREADS
    rc = slc_ipc_ring_wait_readable(ctrl->ring, (uint64_t)timeout_ns);
    Py_END_ALLOW_THREADS
    ipc_guard_leave(&ctrl->guard);

    if (rc == SLC_OK) {
        Py_RETURN_TRUE;
    }
    if (rc == SLC_ERR_TIMEOUT) {
        Py_RETURN_FALSE;
    }
    return ipc_set_err(st, rc, "slc_ipc_ring_wait_readable");
}

static PyObject *ring_wait_writable(PySluiceShmRing *self, PyObject *args, PyObject *kwds) {
    static char *kwlist[] = {"min_free_bytes", "timeout_ns", NULL};
    unsigned long long min_free_bytes = 0ULL;
    unsigned long long timeout_ns = 0ULL;
    ipc_mod_state_t *st = ipc_state_from_obj((PyObject *)self);
    if (!PyArg_ParseTupleAndKeywords(
            args, kwds, "K|K:wait_writable", kwlist, &min_free_bytes, &timeout_ns)) {
        return NULL;
    }
    py_ipc_ring_ctrl_t *ctrl = self->ctrl;
    if (ctrl == NULL || !ipc_guard_enter(&ctrl->guard)) {
        return ipc_set_closed_err(st, "ShmRing is closed");
    }
    slc_err_t rc;
    Py_BEGIN_ALLOW_THREADS
    rc = slc_ipc_ring_wait_writable(ctrl->ring, (uint64_t)min_free_bytes, (uint64_t)timeout_ns);
    Py_END_ALLOW_THREADS
    ipc_guard_leave(&ctrl->guard);

    if (rc == SLC_OK) {
        Py_RETURN_TRUE;
    }
    if (rc == SLC_ERR_TIMEOUT) {
        Py_RETURN_FALSE;
    }
    return ipc_set_err(st, rc, "slc_ipc_ring_wait_writable");
}

static PyObject *ring_close_producer(PySluiceShmRing *self, PyObject *Py_UNUSED(ignored)) {
    ipc_mod_state_t *st = ipc_state_from_obj((PyObject *)self);
    py_ipc_ring_ctrl_t *ctrl = self->ctrl;
    if (ctrl == NULL || !ipc_guard_enter(&ctrl->guard)) {
        return ipc_set_closed_err(st, "ShmRing is closed");
    }
    slc_err_t rc = slc_ipc_ring_close_producer(ctrl->ring);
    ipc_guard_leave(&ctrl->guard);
    if (rc != SLC_OK) {
        return ipc_set_err(st, rc, "slc_ipc_ring_close_producer");
    }
    Py_RETURN_NONE;
}

static PyObject *ring_close_consumer(PySluiceShmRing *self, PyObject *Py_UNUSED(ignored)) {
    ipc_mod_state_t *st = ipc_state_from_obj((PyObject *)self);
    py_ipc_ring_ctrl_t *ctrl = self->ctrl;
    if (ctrl == NULL || !ipc_guard_enter(&ctrl->guard)) {
        return ipc_set_closed_err(st, "ShmRing is closed");
    }
    slc_err_t rc = slc_ipc_ring_close_consumer(ctrl->ring);
    ipc_guard_leave(&ctrl->guard);
    if (rc != SLC_OK) {
        return ipc_set_err(st, rc, "slc_ipc_ring_close_consumer");
    }
    Py_RETURN_NONE;
}

static PyObject *ring_set_wake_fds(PySluiceShmRing *self, PyObject *args, PyObject *kwds) {
    static char *kwlist[] = {"wake_write_fd", "wake_read_fd", NULL};
    int wake_write_fd = -1;
    int wake_read_fd = -1;
    ipc_mod_state_t *st = ipc_state_from_obj((PyObject *)self);
    if (!PyArg_ParseTupleAndKeywords(
            args, kwds, "|ii:set_wake_fds", kwlist, &wake_write_fd, &wake_read_fd)) {
        return NULL;
    }
    py_ipc_ring_ctrl_t *ctrl = self->ctrl;
    if (ctrl == NULL || !ipc_guard_enter(&ctrl->guard)) {
        return ipc_set_closed_err(st, "ShmRing is closed");
    }
    slc_err_t rc = slc_ipc_ring_set_wake_fds(ctrl->ring, wake_write_fd, wake_read_fd);
    ipc_guard_leave(&ctrl->guard);
    if (rc != SLC_OK) {
        return ipc_set_err(st, rc, "slc_ipc_ring_set_wake_fds");
    }
    Py_RETURN_NONE;
}

static PyObject *ring_register_peer(PySluiceShmRing *self, PyObject *args, PyObject *kwds) {
    static char *kwlist[] = {"role", "pid", NULL};
    unsigned int role = 0u;
    unsigned int pid = 0u;
    ipc_mod_state_t *st = ipc_state_from_obj((PyObject *)self);
    if (!PyArg_ParseTupleAndKeywords(args, kwds, "I|I:register_peer", kwlist, &role, &pid)) {
        return NULL;
    }
    if (pid == 0u) {
        pid = ipc_current_pid();
    }
    py_ipc_ring_ctrl_t *ctrl = self->ctrl;
    if (ctrl == NULL || !ipc_guard_enter(&ctrl->guard)) {
        return ipc_set_closed_err(st, "ShmRing is closed");
    }
    slc_err_t rc = slc_ipc_ring_register_peer(ctrl->ring, (uint32_t)role, (uint32_t)pid);
    ipc_guard_leave(&ctrl->guard);
    if (rc != SLC_OK) {
        return ipc_set_err(st, rc, "slc_ipc_ring_register_peer");
    }
    Py_RETURN_NONE;
}

static PyObject *ring_touch_heartbeat(PySluiceShmRing *self, PyObject *args, PyObject *kwds) {
    static char *kwlist[] = {"role", "now_ns", NULL};
    unsigned int role = 0u;
    unsigned long long now_ns = 0ULL;
    ipc_mod_state_t *st = ipc_state_from_obj((PyObject *)self);
    if (!PyArg_ParseTupleAndKeywords(args, kwds, "I|K:touch_heartbeat", kwlist, &role, &now_ns)) {
        return NULL;
    }
    if (now_ns == 0ULL) {
        now_ns = (unsigned long long)slc_monotonic_now_ns();
    }
    py_ipc_ring_ctrl_t *ctrl = self->ctrl;
    if (ctrl == NULL || !ipc_guard_enter(&ctrl->guard)) {
        return ipc_set_closed_err(st, "ShmRing is closed");
    }
    slc_err_t rc = slc_ipc_ring_touch_heartbeat(ctrl->ring, (uint32_t)role, (uint64_t)now_ns);
    ipc_guard_leave(&ctrl->guard);
    if (rc != SLC_OK) {
        return ipc_set_err(st, rc, "slc_ipc_ring_touch_heartbeat");
    }
    Py_RETURN_NONE;
}

static PyObject *ring_mark_peer_dead(PySluiceShmRing *self, PyObject *args) {
    unsigned int role = 0u;
    ipc_mod_state_t *st = ipc_state_from_obj((PyObject *)self);
    if (!PyArg_ParseTuple(args, "I:mark_peer_dead", &role)) {
        return NULL;
    }
    py_ipc_ring_ctrl_t *ctrl = self->ctrl;
    if (ctrl == NULL || !ipc_guard_enter(&ctrl->guard)) {
        return ipc_set_closed_err(st, "ShmRing is closed");
    }
    slc_err_t rc = slc_ipc_ring_mark_peer_dead(ctrl->ring, (uint32_t)role);
    ipc_guard_leave(&ctrl->guard);
    if (rc != SLC_OK) {
        return ipc_set_err(st, rc, "slc_ipc_ring_mark_peer_dead");
    }
    Py_RETURN_NONE;
}

static PyObject *ring_reset_epoch(PySluiceShmRing *self, PyObject *Py_UNUSED(ignored)) {
    ipc_mod_state_t *st = ipc_state_from_obj((PyObject *)self);
    py_ipc_ring_ctrl_t *ctrl = self->ctrl;
    if (ctrl == NULL || !ipc_guard_enter(&ctrl->guard)) {
        return ipc_set_closed_err(st, "ShmRing is closed");
    }
    slc_err_t rc = slc_ipc_ring_reset_epoch(ctrl->ring);
    ipc_guard_leave(&ctrl->guard);
    if (rc != SLC_OK) {
        return ipc_set_err(st, rc, "slc_ipc_ring_reset_epoch");
    }
    Py_RETURN_NONE;
}

static PyObject *ring_stats(PySluiceShmRing *self, PyObject *Py_UNUSED(ignored)) {
    ipc_mod_state_t *st = ipc_state_from_obj((PyObject *)self);
    py_ipc_ring_ctrl_t *ctrl = self->ctrl;
    if (ctrl == NULL || !ipc_guard_enter(&ctrl->guard)) {
        return ipc_set_closed_err(st, "ShmRing is closed");
    }
    slc_ipc_stats_t s;
    memset(&s, 0, sizeof(s));
    s.struct_size = (uint32_t)sizeof(s);
    slc_err_t rc = slc_ipc_ring_stats(ctrl->ring, &s);
    ipc_guard_leave(&ctrl->guard);
    if (rc != SLC_OK) {
        return ipc_set_err(st, rc, "slc_ipc_ring_stats");
    }
    PyObject *d = PyDict_New();
    if (d == NULL) {
        return NULL;
    }
    if (ipc_dict_set_u64(d, "data_capacity", s.data_capacity) < 0 ||
        ipc_dict_set_u64(d, "write_pos", s.write_pos) < 0 ||
        ipc_dict_set_u64(d, "read_pos", s.read_pos) < 0 ||
        ipc_dict_set_u64(d, "used_bytes", s.used_bytes) < 0 ||
        ipc_dict_set_u64(d, "frames_committed", s.frames_committed) < 0 ||
        ipc_dict_set_u64(d, "bytes_committed", s.bytes_committed) < 0 ||
        ipc_dict_set_u64(d, "frames_consumed", s.frames_consumed) < 0 ||
        ipc_dict_set_u64(d, "bytes_consumed", s.bytes_consumed) < 0 ||
        ipc_dict_set_u64(d, "epoch", s.epoch) < 0 ||
        ipc_dict_set_u64(d, "reset_gen", s.reset_gen) < 0 ||
        ipc_dict_set_u64(d, "producer_pid", s.producer_pid) < 0 ||
        ipc_dict_set_u64(d, "consumer_pid", s.consumer_pid) < 0 ||
        ipc_dict_set_u64(d, "producer_heartbeat_ns", s.producer_heartbeat_ns) < 0 ||
        ipc_dict_set_u64(d, "consumer_heartbeat_ns", s.consumer_heartbeat_ns) < 0 ||
        ipc_dict_set_u64(d, "liveness_flags", s.liveness_flags) < 0 ||
        ipc_dict_set_bool(d, "producer_closed", s.producer_closed) < 0 ||
        ipc_dict_set_bool(d, "consumer_closed", s.consumer_closed) < 0) {
        Py_DECREF(d);
        return NULL;
    }
    return d;
}

static PyObject *ring_close(PySluiceShmRing *self, PyObject *Py_UNUSED(ignored)) {
    ipc_mod_state_t *st = ipc_state_from_obj((PyObject *)self);
    py_ipc_ring_ctrl_t *ctrl = self->ctrl;
    if (ctrl == NULL || ipc_guard_is_closed(&ctrl->guard)) {
        Py_RETURN_NONE;
    }
    ipc_py_close_state_t cs = ipc_guard_try_begin_close(&ctrl->guard);
    if (cs == IPC_CLOSE_ALREADY_CLOSED) {
        Py_RETURN_NONE;
    }
    if (cs != IPC_CLOSE_BEGIN) {
        return ipc_set_err(st, SLC_ERR_BUSY, "ShmRing has active concurrent operations");
    }
    /* Refcount > 1 means outstanding Reservation/FrameView objects still hold ring_ctrl. */
    if (atomic_load_explicit(&ctrl->refcnt, memory_order_acquire) > 1u) {
        ipc_guard_abort_close(&ctrl->guard);
        PyErr_SetString(
            PyExc_BufferError,
            "Cannot close ShmRing while Reservation or FrameView handles are still alive");
        return NULL;
    }
    slc_ipc_ring_t r = ctrl->ring;
    ctrl->ring = NULL;
    if (r != NULL) {
        slc_ipc_ring_destroy(r);
    }
    if (ctrl->region_ctrl != NULL) {
        atomic_fetch_sub_explicit(&ctrl->region_ctrl->export_count, UINT64_C(1), memory_order_release);
        py_ipc_region_ctrl_release(ctrl->region_ctrl);
        ctrl->region_ctrl = NULL;
    }
    ipc_guard_finish_closed(&ctrl->guard);
    Py_RETURN_NONE;
}

static PyObject *ring_enter(PySluiceShmRing *self, PyObject *Py_UNUSED(ignored)) {
    return Py_NewRef((PyObject *)self);
}

static PyObject *ring_exit(PySluiceShmRing *self, PyObject *Py_UNUSED(args)) {
    return ring_close(self, NULL);
}

static PyObject *ring_get_capacity(PySluiceShmRing *self, void *Py_UNUSED(closure)) {
    py_ipc_ring_ctrl_t *ctrl = self->ctrl;
    return PyLong_FromUnsignedLongLong(ctrl != NULL ? ctrl->capacity : UINT64_C(0));
}

static PyObject *ring_get_max_payload_bytes(PySluiceShmRing *self, void *Py_UNUSED(closure)) {
    py_ipc_ring_ctrl_t *ctrl = self->ctrl;
    return PyLong_FromUnsignedLongLong(ctrl != NULL ? ctrl->max_payload_bytes : UINT64_C(0));
}

static PyObject *ring_get_closed(PySluiceShmRing *self, void *Py_UNUSED(closure)) {
    py_ipc_ring_ctrl_t *ctrl = self->ctrl;
    return PyBool_FromLong((ctrl == NULL || ipc_guard_is_closed(&ctrl->guard)) ? 1 : 0);
}

static PyGetSetDef ring_getset[] = {
    {"capacity", (getter)ring_get_capacity, NULL, "Ring data buffer capacity in bytes", NULL},
    {"max_payload_bytes", (getter)ring_get_max_payload_bytes, NULL, "Maximum single frame payload bytes", NULL},
    {"closed", (getter)ring_get_closed, NULL, "True if ShmRing has been closed", NULL},
    {NULL, NULL, NULL, NULL, NULL}
};

static PyMethodDef ring_methods[] = {
    {"init", IPC_PY_CFUNC(ring_init_cls), METH_CLASS | METH_VARARGS | METH_KEYWORDS,
     "Initialize a new ShmRing header inside a ShmRegion"},
    {"attach", IPC_PY_CFUNC(ring_attach_cls), METH_CLASS | METH_VARARGS | METH_KEYWORDS,
     "Attach to an existing ShmRing inside a ShmRegion"},
    {"try_reserve", IPC_PY_CFUNC(ring_try_reserve), METH_VARARGS | METH_KEYWORDS,
     "Non-blocking reserve of `length` payload bytes -> Reservation | None"},
    {"try_peek", IPC_PY_CFUNC(ring_try_peek), METH_NOARGS,
     "Non-blocking peek of next committed frame -> FrameView | None"},
    {"wait_readable", IPC_PY_CFUNC(ring_wait_readable), METH_VARARGS | METH_KEYWORDS,
     "Wait until readable (GIL released) -> bool (False on timeout)"},
    {"wait_writable", IPC_PY_CFUNC(ring_wait_writable), METH_VARARGS | METH_KEYWORDS,
     "Wait until `min_free_bytes` available (GIL released) -> bool (False on timeout)"},
    {"close_producer", IPC_PY_CFUNC(ring_close_producer), METH_NOARGS, "Signal EOF from producer side"},
    {"close_consumer", IPC_PY_CFUNC(ring_close_consumer), METH_NOARGS, "Signal shutdown from consumer side"},
    {"set_wake_fds", IPC_PY_CFUNC(ring_set_wake_fds), METH_VARARGS | METH_KEYWORDS,
     "Bind optional external eventfd/pipe wake fds"},
    {"register_peer", IPC_PY_CFUNC(ring_register_peer), METH_VARARGS | METH_KEYWORDS,
     "Register producer/consumer PID in Line 3 liveness header"},
    {"touch_heartbeat", IPC_PY_CFUNC(ring_touch_heartbeat), METH_VARARGS | METH_KEYWORDS,
     "Update monotonic heartbeat timestamp in Line 3 liveness header"},
    {"mark_peer_dead", IPC_PY_CFUNC(ring_mark_peer_dead), METH_VARARGS,
     "Mark peer dead and wake blocked waiters"},
    {"reset_epoch", IPC_PY_CFUNC(ring_reset_epoch), METH_NOARGS,
     "Reset quiescent/orphaned ring epoch and increment reset_gen"},
    {"stats", IPC_PY_CFUNC(ring_stats), METH_NOARGS, "Return ring statistics & liveness snapshot dict"},
    {"close", IPC_PY_CFUNC(ring_close), METH_NOARGS, "Destroy ring handle and release ShmRegion pin"},
    {"__enter__", IPC_PY_CFUNC(ring_enter), METH_NOARGS, "Enter context manager"},
    {"__exit__", IPC_PY_CFUNC(ring_exit), METH_VARARGS, "Exit context manager"},
    {NULL, NULL, 0, NULL}
};

static PyType_Slot ring_slots[] = {
    {Py_tp_doc, (void *)"Cross-process zero-copy SPSC ShmRing handle (libsluice_ipc)"},
    {Py_tp_dealloc, (void *)(uintptr_t)ring_dealloc},
    {Py_tp_traverse, (void *)(uintptr_t)ring_traverse},
    {Py_tp_clear, (void *)(uintptr_t)ring_clear},
    {Py_tp_getset, ring_getset},
    {Py_tp_methods, ring_methods},
    {0, NULL}
};

static PyType_Spec ring_spec = {
    .name = "sluice._ipc_ext.ShmRing",
    .basicsize = sizeof(PySluiceShmRing),
    .itemsize = 0,
    .flags = IPC_PY_BASE_TPFLAGS,
    .slots = ring_slots,
};

/* --------------------------------------------------------------------------
 * Refcounted Slab Control Block & Types (SLUICE_IPC_1.1: 10/10 slc_ipc_slab_*)
 * -------------------------------------------------------------------------- */
typedef struct py_ipc_slab_ctrl_s {
    _Atomic uint32_t      refcnt;
    ipc_py_guard_t        guard;
    slc_ipc_slab_t        slab;
    py_ipc_region_ctrl_t *region_ctrl; /* retained + export_count pinned */
    uint32_t              pool_id;
    uint32_t              slot_bytes;
    uint32_t              slot_count;
} py_ipc_slab_ctrl_t;

typedef struct PySluiceShmSlabPool_s {
    PyObject_HEAD
    py_ipc_slab_ctrl_t *ctrl;
} PySluiceShmSlabPool;

typedef struct PySluiceSlabBuffer_s {
    PyObject_HEAD
    py_ipc_slab_ctrl_t *slab_ctrl;
    slc_ipc_buf_desc_t  desc;
    void               *ptr;
    bool                readonly;
    _Atomic uint64_t    view_state; /* Bit 63: released; Bits [0..62]: export_view_count */
} PySluiceSlabBuffer;

static inline void py_ipc_slab_ctrl_retain(py_ipc_slab_ctrl_t *c) {
    atomic_fetch_add_explicit(&c->refcnt, 1u, memory_order_relaxed);
}

static void py_ipc_slab_ctrl_release(py_ipc_slab_ctrl_t *c) {
    if (c == NULL) {
        return;
    }
    if (atomic_fetch_sub_explicit(&c->refcnt, 1u, memory_order_acq_rel) != 1u) {
        return;
    }
    if (c->slab != NULL) {
        slc_ipc_slab_t s = c->slab;
        c->slab = NULL;
        slc_ipc_slab_destroy(s);
        ipc_guard_finish_closed(&c->guard);
    }
    if (c->region_ctrl != NULL) {
        atomic_fetch_sub_explicit(&c->region_ctrl->export_count, UINT64_C(1), memory_order_release);
        py_ipc_region_ctrl_release(c->region_ctrl);
        c->region_ctrl = NULL;
    }
    PyMem_RawFree(c);
}

/* --------------------------------------------------------------------------
 * SlabBuffer Type (1:1 Refcount Ownership + Buffer Protocol + Arrow + DLPack)
 * -------------------------------------------------------------------------- */
static int slab_buf_traverse(PySluiceSlabBuffer *self, visitproc visit, void *arg) {
    Py_VISIT(Py_TYPE((PyObject *)self));
    return 0;
}

static int slab_buf_clear(PySluiceSlabBuffer *Py_UNUSED(self)) {
    return 0;
}

static void slab_buf_dealloc(PySluiceSlabBuffer *self) {
    PyObject_GC_UnTrack(self);
    PyObject *et = NULL, *ev = NULL, *etb = NULL;
    PyErr_Fetch(&et, &ev, &etb);
    if (ipc_view_try_finalize(&self->view_state) == IPC_VIEW_FIN_OK) {
        py_ipc_slab_ctrl_t *sc = self->slab_ctrl;
        self->slab_ctrl = NULL;
        if (sc != NULL) {
            if (ipc_guard_enter(&sc->guard)) {
                (void)slc_ipc_slab_release(sc->slab, &self->desc);
                ipc_guard_leave(&sc->guard);
            }
            py_ipc_slab_ctrl_release(sc);
        }
    } else if (self->slab_ctrl != NULL) {
        py_ipc_slab_ctrl_t *sc = self->slab_ctrl;
        self->slab_ctrl = NULL;
        py_ipc_slab_ctrl_release(sc);
    }
    PyErr_Restore(et, ev, etb);
    PyTypeObject *tp = Py_TYPE((PyObject *)self);
    ipc_py_type_free(tp, (PyObject *)self);
    Py_DECREF(tp);
}

static PyObject *slab_buf_new_internal(
    PyTypeObject *slab_buf_type,
    py_ipc_slab_ctrl_t *slab_ctrl, /* takes ownership of pre-retained ref */
    const slc_ipc_buf_desc_t *desc,
    void *ptr,
    bool readonly) {
    PySluiceSlabBuffer *self =
        (PySluiceSlabBuffer *)ipc_py_type_alloc(slab_buf_type, 0);
    if (self == NULL) {
        if (ipc_guard_enter(&slab_ctrl->guard)) {
            (void)slc_ipc_slab_release(slab_ctrl->slab, desc);
            ipc_guard_leave(&slab_ctrl->guard);
        }
        py_ipc_slab_ctrl_release(slab_ctrl);
        return NULL;
    }
    self->slab_ctrl = slab_ctrl;
    self->desc = *desc;
    self->ptr = ptr;
    self->readonly = readonly;
    atomic_init(&self->view_state, UINT64_C(0));
    return (PyObject *)self;
}

static PyObject *slab_buf_desc_bytes(PySluiceSlabBuffer *self, PyObject *Py_UNUSED(ignored)) {
    /* Exact 24-byte native-endian ShmBufDesc wire representation for ShmRing handoff. */
    return PyBytes_FromStringAndSize((const char *)&self->desc, (Py_ssize_t)sizeof(slc_ipc_buf_desc_t));
}

static PyObject *slab_buf_retain(PySluiceSlabBuffer *self, PyObject *Py_UNUSED(ignored)) {
    /* Increments underlying slab refcount and returns a NEW SlabBuffer owning that refcount. */
    ipc_mod_state_t *st = ipc_state_from_obj((PyObject *)self);
    if (!ipc_view_try_acquire_export(&self->view_state)) {
        PyErr_SetString(PyExc_ValueError, "SlabBuffer has already been released");
        return NULL;
    }
    py_ipc_slab_ctrl_t *sc = self->slab_ctrl;
    if (sc == NULL || !ipc_guard_enter(&sc->guard)) {
        ipc_view_release_export(&self->view_state);
        return ipc_set_closed_err(st, "ShmSlabPool is closed");
    }
    slc_err_t rc = slc_ipc_slab_retain(sc->slab, &self->desc);
    if (rc == SLC_OK) {
        py_ipc_slab_ctrl_retain(sc);
    }
    ipc_guard_leave(&sc->guard);
    ipc_view_release_export(&self->view_state);
    if (rc != SLC_OK) {
        return ipc_set_err(st, rc, "slc_ipc_slab_retain");
    }
    return slab_buf_new_internal(st->slab_buf_type, sc, &self->desc, self->ptr, self->readonly);
}

static PyObject *slab_buf_release(PySluiceSlabBuffer *self, PyObject *Py_UNUSED(ignored)) {
    ipc_mod_state_t *st = ipc_state_from_obj((PyObject *)self);
    ipc_view_finalize_rc_t frc = ipc_view_try_finalize(&self->view_state);
    if (frc == IPC_VIEW_FIN_EXPORTED) {
        PyErr_SetString(
            PyExc_BufferError,
            "Cannot release SlabBuffer while exported memoryviews, Arrow arrays, or DLPack tensors are alive");
        return NULL;
    }
    if (frc == IPC_VIEW_FIN_ALREADY) {
        Py_RETURN_NONE;
    }
    py_ipc_slab_ctrl_t *sc = self->slab_ctrl;
    self->slab_ctrl = NULL;
    if (sc == NULL || !ipc_guard_enter(&sc->guard)) {
        if (sc != NULL) {
            py_ipc_slab_ctrl_release(sc);
        }
        return ipc_set_closed_err(st, "ShmSlabPool is closed");
    }
    slc_err_t rc = slc_ipc_slab_release(sc->slab, &self->desc);
    ipc_guard_leave(&sc->guard);
    py_ipc_slab_ctrl_release(sc);
    if (rc != SLC_OK) {
        return ipc_set_err(st, rc, "slc_ipc_slab_release");
    }
    Py_RETURN_NONE;
}

static PyObject *slab_buf_enter(PySluiceSlabBuffer *self, PyObject *Py_UNUSED(ignored)) {
    if (!ipc_view_is_active(&self->view_state)) {
        PyErr_SetString(PyExc_ValueError, "SlabBuffer has already been released");
        return NULL;
    }
    return Py_NewRef((PyObject *)self);
}

static PyObject *slab_buf_exit(PySluiceSlabBuffer *self, PyObject *args) {
    PyObject *exc_type = Py_None;
    PyObject *exc_val = Py_None;
    PyObject *exc_tb = Py_None;
    if (!PyArg_ParseTuple(args, "OOO:__exit__", &exc_type, &exc_val, &exc_tb)) {
        return NULL;
    }
    if (!ipc_view_is_active(&self->view_state)) {
        Py_RETURN_FALSE;
    }
    PyObject *r = slab_buf_release(self, NULL);
    if (r == NULL) {
        return NULL;
    }
    Py_DECREF(r);
    Py_RETURN_FALSE;
}

static Py_ssize_t slab_buf_len(PySluiceSlabBuffer *self) {
    return (Py_ssize_t)self->desc.length;
}

static int slab_buf_getbuffer(PySluiceSlabBuffer *self, Py_buffer *view, int flags) {
    if (self->readonly && (flags & PyBUF_WRITABLE) != 0) {
        PyErr_SetString(PyExc_BufferError, "SlabBuffer is read-only");
        return -1;
    }
    if (!ipc_view_try_acquire_export(&self->view_state)) {
        PyErr_SetString(PyExc_ValueError, "SlabBuffer has already been released");
        return -1;
    }
    if (PyBuffer_FillInfo(
            view, (PyObject *)self, self->ptr,
            (Py_ssize_t)self->desc.length, self->readonly ? 1 : 0, flags) < 0) {
        ipc_view_release_export(&self->view_state);
        return -1;
    }
    return 0;
}

static void slab_buf_releasebuffer(PySluiceSlabBuffer *self, Py_buffer *Py_UNUSED(view)) {
    ipc_view_release_export(&self->view_state);
}

static PyObject *slab_buf_arrow_c_array(
    PySluiceSlabBuffer *self, PyObject *args, PyObject *kwds) {
    return ipc_export_arrow_c_array(
        (PyObject *)self,
        &self->view_state,
        self->ptr,
        self->desc.length,
        "SlabBuffer has already been released",
        "SlabBuffer.__arrow_c_array__ only exports non-nullable uint8 ('C') arrays",
        args,
        kwds);
}

typedef struct PySluiceSlabTensorView_s {
    PyObject_HEAD
    PySluiceSlabBuffer  *buf;
    ipc_dl_tensor_spec_t spec;
} PySluiceSlabTensorView;

static int slab_tensor_view_traverse(PySluiceSlabTensorView *self, visitproc visit, void *arg) {
    Py_VISIT(Py_TYPE((PyObject *)self));
    Py_VISIT(self->buf);
    return 0;
}

static int slab_tensor_view_clear(PySluiceSlabTensorView *self) {
    Py_CLEAR(self->buf);
    return 0;
}

static void slab_tensor_view_dealloc(PySluiceSlabTensorView *self) {
    PyObject_GC_UnTrack(self);
    Py_XDECREF((PyObject *)self->buf);
    self->buf = NULL;
    PyTypeObject *tp = Py_TYPE((PyObject *)self);
    ipc_py_type_free(tp, (PyObject *)self);
    Py_DECREF(tp);
}

static PyObject *slab_tensor_view_dlpack(
    PySluiceSlabTensorView *self, PyObject *args, PyObject *kwds) {
    static char *kwlist[] = {"stream", "max_version", "dl_device", "copy", NULL};
    PyObject *stream_obj = Py_None;
    PyObject *max_ver_obj = Py_None;
    PyObject *dl_device_obj = Py_None;
    PyObject *copy_obj = Py_None;

    if (!PyArg_ParseTupleAndKeywords(
            args, kwds, "|OOOO:__dlpack__", kwlist,
            &stream_obj, &max_ver_obj, &dl_device_obj, &copy_obj)) {
        return NULL;
    }
    (void)stream_obj;

    if (self->buf == NULL) {
        PyErr_SetString(PyExc_ValueError, "SlabTensorView has been cleared");
        return NULL;
    }
    return ipc_export_dlpack_core(
        (PyObject *)self->buf,
        &self->buf->view_state,
        self->buf->ptr,
        self->buf->desc.length,
        self->buf->readonly,
        &self->spec,
        max_ver_obj,
        dl_device_obj,
        copy_obj,
        "Cannot export DLPack from a released SlabBuffer");
}

static PyObject *slab_tensor_view_get_dtype(PySluiceSlabTensorView *self, void *Py_UNUSED(closure)) {
    return PyUnicode_FromString(self->spec.dtype_name != NULL ? self->spec.dtype_name : "uint8");
}

static PyObject *slab_tensor_view_get_shape(PySluiceSlabTensorView *self, void *Py_UNUSED(closure)) {
    PyObject *tup = PyTuple_New((Py_ssize_t)self->spec.ndim);
    if (tup == NULL) {
        return NULL;
    }
    for (int32_t i = 0; i < self->spec.ndim; ++i) {
        PyObject *v = PyLong_FromLongLong((long long)self->spec.shape[i]);
        if (v == NULL) {
            Py_DECREF(tup);
            return NULL;
        }
        if (PyTuple_SetItem(tup, (Py_ssize_t)i, v) < 0) {
            Py_DECREF(tup);
            return NULL;
        }
    }
    return tup;
}

static PyObject *slab_tensor_view_get_strides(PySluiceSlabTensorView *self, void *Py_UNUSED(closure)) {
    PyObject *tup = PyTuple_New((Py_ssize_t)self->spec.ndim);
    if (tup == NULL) {
        return NULL;
    }
    for (int32_t i = 0; i < self->spec.ndim; ++i) {
        PyObject *v = PyLong_FromLongLong((long long)self->spec.strides[i]);
        if (v == NULL) {
            Py_DECREF(tup);
            return NULL;
        }
        if (PyTuple_SetItem(tup, (Py_ssize_t)i, v) < 0) {
            Py_DECREF(tup);
            return NULL;
        }
    }
    return tup;
}

static PyObject *slab_tensor_view_get_nbytes(PySluiceSlabTensorView *self, void *Py_UNUSED(closure)) {
    return PyLong_FromUnsignedLongLong((unsigned long long)self->spec.nbytes);
}

static PyObject *slab_tensor_view_get_readonly(PySluiceSlabTensorView *self, void *Py_UNUSED(closure)) {
    return PyBool_FromLong((self->buf == NULL || self->buf->readonly) ? 1 : 0);
}

static PyGetSetDef slab_tensor_view_getset[] = {
    {"dtype", (getter)slab_tensor_view_get_dtype, NULL, "DLPack element dtype name", NULL},
    {"shape", (getter)slab_tensor_view_get_shape, NULL, "Tensor shape tuple (1..8 dims)", NULL},
    {"strides", (getter)slab_tensor_view_get_strides, NULL, "Element strides tuple", NULL},
    {"nbytes", (getter)slab_tensor_view_get_nbytes, NULL, "Logical tensor byte count", NULL},
    {"readonly", (getter)slab_tensor_view_get_readonly, NULL, "True if underlying SlabBuffer is read-only", NULL},
    {NULL, NULL, NULL, NULL, NULL}
};

static PyMethodDef slab_tensor_view_methods[] = {
    {"__dlpack__", IPC_PY_CFUNC(slab_tensor_view_dlpack), METH_VARARGS | METH_KEYWORDS,
     "Export zero-copy multi-dimensional CPU DLPack capsule"},
    {"__dlpack_device__", IPC_PY_CFUNC(ipc_dlpack_device), METH_NOARGS,
     "Return DLPack CPU device tuple (1, 0)"},
    {NULL, NULL, 0, NULL}
};

static PyType_Slot slab_tensor_view_slots[] = {
    {Py_tp_doc, (void *)"Zero-copy multi-dimensional DLPack tensor view over a SlabBuffer"},
    {Py_tp_dealloc, (void *)(uintptr_t)slab_tensor_view_dealloc},
    {Py_tp_traverse, (void *)(uintptr_t)slab_tensor_view_traverse},
    {Py_tp_clear, (void *)(uintptr_t)slab_tensor_view_clear},
    {Py_tp_getset, slab_tensor_view_getset},
    {Py_tp_methods, slab_tensor_view_methods},
    {0, NULL}
};

static PyType_Spec slab_tensor_view_spec = {
    .name = "sluice._ipc_ext.SlabTensorView",
    .basicsize = sizeof(PySluiceSlabTensorView),
    .itemsize = 0,
    .flags = IPC_PY_BASE_TPFLAGS,
    .slots = slab_tensor_view_slots,
};

static PyObject *slab_buf_dlpack(PySluiceSlabBuffer *self, PyObject *args, PyObject *kwds) {
    static char *kwlist[] = {
        "stream", "max_version", "dl_device", "copy", "dtype", "shape", "strides", NULL
    };
    PyObject *stream_obj = Py_None;
    PyObject *max_ver_obj = Py_None;
    PyObject *dl_device_obj = Py_None;
    PyObject *copy_obj = Py_None;
    PyObject *dtype_obj = Py_None;
    PyObject *shape_obj = Py_None;
    PyObject *strides_obj = Py_None;

    if (!PyArg_ParseTupleAndKeywords(
            args, kwds, "|OOOO$OOO:__dlpack__", kwlist,
            &stream_obj, &max_ver_obj, &dl_device_obj, &copy_obj,
            &dtype_obj, &shape_obj, &strides_obj)) {
        return NULL;
    }
    (void)stream_obj;

    ipc_dl_tensor_spec_t spec;
    if (ipc_dlpack_parse_tensor_spec(
            dtype_obj, shape_obj, strides_obj,
            self->ptr, self->desc.length, &spec) < 0) {
        return NULL;
    }
    return ipc_export_dlpack_core(
        (PyObject *)self, &self->view_state,
        self->ptr, self->desc.length, self->readonly,
        &spec, max_ver_obj, dl_device_obj, copy_obj,
        "Cannot export DLPack from a released SlabBuffer");
}

static PyObject *slab_buf_tensor_view(PySluiceSlabBuffer *self, PyObject *args, PyObject *kwds) {
    static char *kwlist[] = {"dtype", "shape", "strides", NULL};
    PyObject *dtype_obj = Py_None;
    PyObject *shape_obj = Py_None;
    PyObject *strides_obj = Py_None;

    if (!PyArg_ParseTupleAndKeywords(
            args, kwds, "|OOO:tensor_view", kwlist,
            &dtype_obj, &shape_obj, &strides_obj)) {
        return NULL;
    }
    if (!ipc_view_is_active(&self->view_state)) {
        PyErr_SetString(PyExc_ValueError, "SlabBuffer has already been released");
        return NULL;
    }

    ipc_dl_tensor_spec_t spec;
    if (ipc_dlpack_parse_tensor_spec(
            dtype_obj, shape_obj, strides_obj,
            self->ptr, self->desc.length, &spec) < 0) {
        return NULL;
    }

    ipc_mod_state_t *st = ipc_state_from_obj((PyObject *)self);
    PySluiceSlabTensorView *view = (PySluiceSlabTensorView *)
        ipc_py_type_alloc(st->slab_tensor_view_type, 0);
    if (view == NULL) {
        return NULL;
    }
    view->buf = (PySluiceSlabBuffer *)Py_NewRef((PyObject *)self);
    view->spec = spec;
    return (PyObject *)view;
}

static PyObject *slab_buf_get_active(PySluiceSlabBuffer *self, void *Py_UNUSED(closure)) {
    return PyBool_FromLong(ipc_view_is_active(&self->view_state) ? 1 : 0);
}

static PyObject *slab_buf_get_length(PySluiceSlabBuffer *self, void *Py_UNUSED(closure)) {
    return PyLong_FromUnsignedLong(self->desc.length);
}

static PyObject *slab_buf_get_pool_id(PySluiceSlabBuffer *self, void *Py_UNUSED(closure)) {
    return PyLong_FromUnsignedLong(self->desc.pool_id);
}

static PyObject *slab_buf_get_slot_idx(PySluiceSlabBuffer *self, void *Py_UNUSED(closure)) {
    return PyLong_FromUnsignedLong(self->desc.slot_idx);
}

static PyObject *slab_buf_get_generation(PySluiceSlabBuffer *self, void *Py_UNUSED(closure)) {
    return PyLong_FromUnsignedLong(self->desc.generation);
}

static PyObject *slab_buf_get_flags(PySluiceSlabBuffer *self, void *Py_UNUSED(closure)) {
    return PyLong_FromUnsignedLong(self->desc.flags);
}

static PyObject *slab_buf_get_offset(PySluiceSlabBuffer *self, void *Py_UNUSED(closure)) {
    return PyLong_FromUnsignedLong(self->desc.offset);
}

static PyObject *slab_buf_get_readonly(PySluiceSlabBuffer *self, void *Py_UNUSED(closure)) {
    return PyBool_FromLong(self->readonly ? 1 : 0);
}

static PyObject *slab_buf_get_export_count(PySluiceSlabBuffer *self, void *Py_UNUSED(closure)) {
    return PyLong_FromUnsignedLongLong(ipc_view_export_count(&self->view_state));
}

static PyGetSetDef slab_buf_getset[] = {
    {"active", (getter)slab_buf_get_active, NULL, "True while SlabBuffer has not been released", NULL},
    {"length", (getter)slab_buf_get_length, NULL, "Payload byte length", NULL},
    {"pool_id", (getter)slab_buf_get_pool_id, NULL, "Owning ShmSlabPool identifier", NULL},
    {"slot_idx", (getter)slab_buf_get_slot_idx, NULL, "Slab slot index", NULL},
    {"generation", (getter)slab_buf_get_generation, NULL, "Non-zero slot generation counter", NULL},
    {"flags", (getter)slab_buf_get_flags, NULL, "ShmBufDesc flags bitmask", NULL},
    {"offset", (getter)slab_buf_get_offset, NULL, "Byte offset within slab slot", NULL},
    {"readonly", (getter)slab_buf_get_readonly, NULL, "True if buffer is read-only", NULL},
    {"export_count", (getter)slab_buf_get_export_count, NULL, "Number of live exported views/capsules", NULL},
    {NULL, NULL, NULL, NULL, NULL}
};

static PyMethodDef slab_buf_methods[] = {
    {"desc_bytes", IPC_PY_CFUNC(slab_buf_desc_bytes), METH_NOARGS,
     "Return exact 24-byte ShmBufDesc wire representation for ShmRing handoff"},
    {"retain", IPC_PY_CFUNC(slab_buf_retain), METH_NOARGS,
     "Increment slab refcount and return a new SlabBuffer owning that refcount"},
    {"release", IPC_PY_CFUNC(slab_buf_release), METH_NOARGS,
     "Release this SlabBuffer refcount (raises BufferError if views/capsules are alive)"},
    {"tensor_view", IPC_PY_CFUNC(slab_buf_tensor_view), METH_VARARGS | METH_KEYWORDS,
     "Create a zero-copy multi-dimensional DLPack SlabTensorView over this buffer"},
    {"__enter__", IPC_PY_CFUNC(slab_buf_enter), METH_NOARGS, "Enter RAII slab buffer context"},
    {"__exit__", IPC_PY_CFUNC(slab_buf_exit), METH_VARARGS, "Release slab buffer on context exit"},
    {"__arrow_c_array__", IPC_PY_CFUNC(slab_buf_arrow_c_array), METH_VARARGS | METH_KEYWORDS,
     "Export zero-copy non-nullable uint8 Arrow C Data Interface PyCapsule pair"},
    {"__dlpack__", IPC_PY_CFUNC(slab_buf_dlpack), METH_VARARGS | METH_KEYWORDS,
     "Export zero-copy CPU DLPack capsule (optional dtype/shape/strides)"},
    {"__dlpack_device__", IPC_PY_CFUNC(ipc_dlpack_device), METH_NOARGS,
     "Return DLPack CPU device tuple (1, 0)"},
    {NULL, NULL, 0, NULL}
};

static PyType_Slot slab_buf_slots[] = {
    {Py_tp_doc, (void *)"Zero-copy refcounted ShmSlabPool buffer handle (libsluice_ipc 1.1)"},
    {Py_tp_dealloc, (void *)(uintptr_t)slab_buf_dealloc},
    {Py_tp_traverse, (void *)(uintptr_t)slab_buf_traverse},
    {Py_tp_clear, (void *)(uintptr_t)slab_buf_clear},
    {Py_tp_getset, slab_buf_getset},
    {Py_tp_methods, slab_buf_methods},
    {Py_sq_length, (void *)(uintptr_t)slab_buf_len},
    {Py_bf_getbuffer, (void *)(uintptr_t)slab_buf_getbuffer},
    {Py_bf_releasebuffer, (void *)(uintptr_t)slab_buf_releasebuffer},
    {0, NULL}
};

static PyType_Spec slab_buf_spec = {
    .name = "sluice._ipc_ext.SlabBuffer",
    .basicsize = sizeof(PySluiceSlabBuffer),
    .itemsize = 0,
    .flags = IPC_PY_BASE_TPFLAGS,
    .slots = slab_buf_slots,
};

/* --------------------------------------------------------------------------
 * ShmSlabPool Type (init / attach / try_alloc / resolve / reclaim / stats)
 * -------------------------------------------------------------------------- */
static int slab_pool_traverse(PySluiceShmSlabPool *self, visitproc visit, void *arg) {
    Py_VISIT(Py_TYPE((PyObject *)self));
    return 0;
}

static int slab_pool_clear(PySluiceShmSlabPool *Py_UNUSED(self)) {
    return 0;
}

static void slab_pool_dealloc(PySluiceShmSlabPool *self) {
    PyObject_GC_UnTrack(self);
    PyObject *et = NULL, *ev = NULL, *etb = NULL;
    PyErr_Fetch(&et, &ev, &etb);
    py_ipc_slab_ctrl_t *ctrl = self->ctrl;
    self->ctrl = NULL;
    if (ctrl != NULL) {
        py_ipc_slab_ctrl_release(ctrl);
    }
    PyErr_Restore(et, ev, etb);
    PyTypeObject *tp = Py_TYPE((PyObject *)self);
    ipc_py_type_free(tp, (PyObject *)self);
    Py_DECREF(tp);
}

static PyObject *slab_pool_create_from_region(
    PyTypeObject *type,
    PyObject *region_obj,
    bool do_init,
    uint32_t pool_id,
    uint32_t slot_bytes,
    uint32_t slot_count,
    uint32_t flags) {
    ipc_mod_state_t *st = ipc_state_from_type(type);
    if (!PyObject_TypeCheck(region_obj, st->region_type)) {
        PyErr_SetString(PyExc_TypeError, "region must be a sluice._ipc_ext.ShmRegion");
        return NULL;
    }
    PySluiceShmRegion *reg_py = (PySluiceShmRegion *)region_obj;
    py_ipc_region_ctrl_t *rctrl = reg_py->ctrl;
    if (rctrl == NULL || !ipc_guard_enter(&rctrl->guard)) {
        return ipc_set_closed_err(st, "ShmRegion is closed");
    }
    atomic_fetch_add_explicit(&rctrl->export_count, UINT64_C(1), memory_order_acq_rel);
    py_ipc_region_ctrl_retain(rctrl);
    void *base = rctrl->data;
    size_t bytes = rctrl->size;
    ipc_guard_leave(&rctrl->guard);

    slc_ipc_slab_t slab = NULL;
    slc_err_t rc;
    if (do_init) {
        slc_ipc_slab_config_t cfg;
        memset(&cfg, 0, sizeof(cfg));
        cfg.struct_size = (uint32_t)sizeof(cfg);
        cfg.pool_id = pool_id;
        cfg.slot_bytes = slot_bytes;
        cfg.slot_count = slot_count;
        cfg.flags = flags;
        rc = slc_ipc_slab_init(base, bytes, &cfg, &slab);
    } else {
        rc = slc_ipc_slab_attach(base, bytes, &slab);
    }

    if (rc != SLC_OK) {
        atomic_fetch_sub_explicit(&rctrl->export_count, UINT64_C(1), memory_order_release);
        py_ipc_region_ctrl_release(rctrl);
        return ipc_set_err(st, rc, do_init ? "slc_ipc_slab_init" : "slc_ipc_slab_attach");
    }

    slc_ipc_slab_stats_t s;
    memset(&s, 0, sizeof(s));
    s.struct_size = (uint32_t)sizeof(s);
    (void)slc_ipc_slab_stats(slab, &s);

    py_ipc_slab_ctrl_t *ctrl =
        (py_ipc_slab_ctrl_t *)PyMem_RawCalloc(1u, sizeof(py_ipc_slab_ctrl_t));
    if (ctrl == NULL) {
        slc_ipc_slab_destroy(slab);
        atomic_fetch_sub_explicit(&rctrl->export_count, UINT64_C(1), memory_order_release);
        py_ipc_region_ctrl_release(rctrl);
        return PyErr_NoMemory();
    }
    atomic_init(&ctrl->refcnt, 1u);
    ipc_guard_init(&ctrl->guard);
    ctrl->slab = slab;
    ctrl->region_ctrl = rctrl;
    ctrl->pool_id = s.pool_id;
    ctrl->slot_bytes = s.slot_bytes;
    ctrl->slot_count = s.slot_count;

    PySluiceShmSlabPool *self = (PySluiceShmSlabPool *)ipc_py_type_alloc(type, 0);
    if (self == NULL) {
        py_ipc_slab_ctrl_release(ctrl);
        return NULL;
    }
    self->ctrl = ctrl;
    return (PyObject *)self;
}

static PyObject *slab_pool_init_cls(PyTypeObject *type, PyObject *args, PyObject *kwds) {
    static char *kwlist[] = {"region", "slot_bytes", "slot_count", "pool_id", "flags", NULL};
    PyObject *region_obj = NULL;
    unsigned int slot_bytes = 0u;
    unsigned int slot_count = 0u;
    unsigned int pool_id = 1u;
    unsigned int flags = 0u;
    if (!PyArg_ParseTupleAndKeywords(
            args, kwds, "OII|II:init", kwlist,
            &region_obj, &slot_bytes, &slot_count, &pool_id, &flags)) {
        return NULL;
    }
    return slab_pool_create_from_region(
        type, region_obj, true, (uint32_t)pool_id, (uint32_t)slot_bytes, (uint32_t)slot_count, (uint32_t)flags);
}

static PyObject *slab_pool_attach_cls(PyTypeObject *type, PyObject *args, PyObject *kwds) {
    static char *kwlist[] = {"region", NULL};
    PyObject *region_obj = NULL;
    if (!PyArg_ParseTupleAndKeywords(args, kwds, "O:attach", kwlist, &region_obj)) {
        return NULL;
    }
    return slab_pool_create_from_region(type, region_obj, false, 0u, 0u, 0u, 0u);
}

static PyObject *slab_pool_try_alloc(PySluiceShmSlabPool *self, PyObject *args, PyObject *kwds) {
    static char *kwlist[] = {"length", "owner_role", "flags", NULL};
    unsigned int length = 0u;
    unsigned int owner_role = SLC_IPC_ROLE_PRODUCER;
    unsigned int flags = 0u;
    ipc_mod_state_t *st = ipc_state_from_obj((PyObject *)self);
    if (!PyArg_ParseTupleAndKeywords(
            args, kwds, "I|II:try_alloc", kwlist, &length, &owner_role, &flags)) {
        return NULL;
    }
    py_ipc_slab_ctrl_t *ctrl = self->ctrl;
    if (ctrl == NULL || !ipc_guard_enter(&ctrl->guard)) {
        return ipc_set_closed_err(st, "ShmSlabPool is closed");
    }
    slc_ipc_buf_desc_t desc;
    memset(&desc, 0, sizeof(desc));
    void *ptr = NULL;
    slc_err_t rc = slc_ipc_slab_try_alloc(
        ctrl->slab, (uint32_t)owner_role, (uint32_t)length, (uint32_t)flags, &desc, &ptr);
    if (rc == SLC_OK) {
        py_ipc_slab_ctrl_retain(ctrl);
    }
    ipc_guard_leave(&ctrl->guard);

    if (rc == SLC_ERR_BUSY) {
        Py_RETURN_NONE;
    }
    if (rc != SLC_OK) {
        return ipc_set_err(st, rc, "slc_ipc_slab_try_alloc");
    }
    const bool ro = (desc.flags & SLC_IPC_BUF_FLAG_READONLY) != 0u;
    return slab_buf_new_internal(st->slab_buf_type, ctrl, &desc, ptr, ro);
}

static PyObject *slab_pool_resolve_desc(PySluiceShmSlabPool *self, PyObject *args, PyObject *kwds) {
    static char *kwlist[] = {"desc_bytes", "readonly", "take_ownership", NULL};
    Py_buffer view;
    int readonly = 1;
    int take_ownership = 1;
    ipc_mod_state_t *st = ipc_state_from_obj((PyObject *)self);
    if (!PyArg_ParseTupleAndKeywords(
            args, kwds, "y*|pp:resolve_desc", kwlist, &view, &readonly, &take_ownership)) {
        return NULL;
    }
    if (view.len != (Py_ssize_t)sizeof(slc_ipc_buf_desc_t)) {
        PyBuffer_Release(&view);
        PyErr_SetString(PyExc_ValueError, "desc_bytes must be exactly 24 bytes (ShmBufDesc)");
        return NULL;
    }
    slc_ipc_buf_desc_t desc;
    memcpy(&desc, view.buf, sizeof(desc));
    PyBuffer_Release(&view);

    py_ipc_slab_ctrl_t *ctrl = self->ctrl;
    if (ctrl == NULL || !ipc_guard_enter(&ctrl->guard)) {
        return ipc_set_closed_err(st, "ShmSlabPool is closed");
    }
    void *ptr = NULL;
    slc_err_t rc = slc_ipc_slab_resolve(ctrl->slab, &desc, &ptr);
    if (rc == SLC_OK && !take_ownership) {
        /* Borrowed/shared resolve: acquire our own refcount so release() never double-frees. */
        rc = slc_ipc_slab_retain(ctrl->slab, &desc);
    }
    if (rc == SLC_OK) {
        py_ipc_slab_ctrl_retain(ctrl);
    }
    ipc_guard_leave(&ctrl->guard);
    if (rc != SLC_OK) {
        return ipc_set_err(st, rc, "slc_ipc_slab_resolve");
    }
    const bool ro = (readonly != 0) || ((desc.flags & SLC_IPC_BUF_FLAG_READONLY) != 0u);
    return slab_buf_new_internal(st->slab_buf_type, ctrl, &desc, ptr, ro);
}

static PyObject *slab_pool_try_alloc_owned(
    PySluiceShmSlabPool *self, PyObject *args, PyObject *kwds) {
    static char *kwlist[] = {"length", "owner_id", "flags", NULL};
    unsigned int length = 0u;
    int owner_id = 0;
    unsigned int flags = 0u;
    ipc_mod_state_t *st = ipc_state_from_obj((PyObject *)self);
    if (!PyArg_ParseTupleAndKeywords(
            args, kwds, "Ii|I:try_alloc_owned", kwlist, &length, &owner_id, &flags)) {
        return NULL;
    }
    if (owner_id < 0 || owner_id > 255) {
        PyErr_SetString(PyExc_ValueError, "owner_id must be in range [0, 255]");
        return NULL;
    }
    py_ipc_slab_ctrl_t *ctrl = self->ctrl;
    if (ctrl == NULL || !ipc_guard_enter(&ctrl->guard)) {
        return ipc_set_closed_err(st, "ShmSlabPool is closed");
    }
    slc_ipc_buf_desc_t desc;
    memset(&desc, 0, sizeof(desc));
    void *ptr = NULL;
    slc_err_t rc = slc_ipc_slab_try_alloc_owned(
        ctrl->slab, (uint8_t)owner_id, (uint32_t)length, (uint32_t)flags, &desc, &ptr);
    if (rc == SLC_OK) {
        py_ipc_slab_ctrl_retain(ctrl);
    }
    ipc_guard_leave(&ctrl->guard);

    if (rc == SLC_ERR_BUSY) {
        Py_RETURN_NONE;
    }
    if (rc != SLC_OK) {
        return ipc_set_err(st, rc, "slc_ipc_slab_try_alloc_owned");
    }
    const bool ro = (desc.flags & SLC_IPC_BUF_FLAG_READONLY) != 0u;
    return slab_buf_new_internal(st->slab_buf_type, ctrl, &desc, ptr, ro);
}

static PyObject *slab_pool_reclaim_dead_peer(PySluiceShmSlabPool *self, PyObject *args) {
    unsigned int dead_role = SLC_IPC_ROLE_PRODUCER;
    ipc_mod_state_t *st = ipc_state_from_obj((PyObject *)self);
    if (!PyArg_ParseTuple(args, "I:reclaim_dead_peer", &dead_role)) {
        return NULL;
    }
    py_ipc_slab_ctrl_t *ctrl = self->ctrl;
    if (ctrl == NULL || !ipc_guard_enter(&ctrl->guard)) {
        return ipc_set_closed_err(st, "ShmSlabPool is closed");
    }
    uint32_t reclaimed = 0u;
    slc_err_t rc = slc_ipc_slab_reclaim_dead_peer(ctrl->slab, (uint32_t)dead_role, &reclaimed);
    ipc_guard_leave(&ctrl->guard);
    if (rc != SLC_OK) {
        return ipc_set_err(st, rc, "slc_ipc_slab_reclaim_dead_peer");
    }
    return PyLong_FromUnsignedLong(reclaimed);
}

static PyObject *slab_pool_reclaim_owner(
    PySluiceShmSlabPool *self, PyObject *args, PyObject *kwds) {
    static char *kwlist[] = {"owner_id", NULL};
    int owner_id = 0;
    ipc_mod_state_t *st = ipc_state_from_obj((PyObject *)self);
    if (!PyArg_ParseTupleAndKeywords(args, kwds, "i:reclaim_owner", kwlist, &owner_id)) {
        return NULL;
    }
    if (owner_id < 0 || owner_id > 255) {
        PyErr_SetString(PyExc_ValueError, "owner_id must be in range [0, 255]");
        return NULL;
    }
    py_ipc_slab_ctrl_t *ctrl = self->ctrl;
    if (ctrl == NULL || !ipc_guard_enter(&ctrl->guard)) {
        return ipc_set_closed_err(st, "ShmSlabPool is closed");
    }
    uint32_t reclaimed = 0u;
    slc_err_t rc = slc_ipc_slab_reclaim_owner(ctrl->slab, (uint8_t)owner_id, &reclaimed);
    ipc_guard_leave(&ctrl->guard);
    if (rc != SLC_OK) {
        return ipc_set_err(st, rc, "slc_ipc_slab_reclaim_owner");
    }
    return PyLong_FromUnsignedLong(reclaimed);
}

static PyObject *slab_pool_stats(PySluiceShmSlabPool *self, PyObject *Py_UNUSED(ignored)) {
    ipc_mod_state_t *st = ipc_state_from_obj((PyObject *)self);
    py_ipc_slab_ctrl_t *ctrl = self->ctrl;
    if (ctrl == NULL || !ipc_guard_enter(&ctrl->guard)) {
        return ipc_set_closed_err(st, "ShmSlabPool is closed");
    }
    slc_ipc_slab_stats_t s;
    memset(&s, 0, sizeof(s));
    s.struct_size = (uint32_t)sizeof(s);
    slc_err_t rc = slc_ipc_slab_stats(ctrl->slab, &s);
    ipc_guard_leave(&ctrl->guard);
    if (rc != SLC_OK) {
        return ipc_set_err(st, rc, "slc_ipc_slab_stats");
    }
    PyObject *d = PyDict_New();
    if (d == NULL) {
        return NULL;
    }
    if (ipc_dict_set_u64(d, "pool_id", s.pool_id) < 0 ||
        ipc_dict_set_u64(d, "slot_bytes", s.slot_bytes) < 0 ||
        ipc_dict_set_u64(d, "slot_count", s.slot_count) < 0 ||
        ipc_dict_set_u64(d, "active_slots", s.active_slots) < 0 ||
        ipc_dict_set_u64(d, "epoch", s.epoch) < 0 ||
        ipc_dict_set_u64(d, "alloc_count", s.alloc_count) < 0 ||
        ipc_dict_set_u64(d, "release_count", s.release_count) < 0 ||
        ipc_dict_set_u64(d, "reclaim_count", s.reclaim_count) < 0) {
        Py_DECREF(d);
        return NULL;
    }
    return d;
}

static PyObject *slab_pool_close(PySluiceShmSlabPool *self, PyObject *Py_UNUSED(ignored)) {
    ipc_mod_state_t *st = ipc_state_from_obj((PyObject *)self);
    py_ipc_slab_ctrl_t *ctrl = self->ctrl;
    if (ctrl == NULL || ipc_guard_is_closed(&ctrl->guard)) {
        Py_RETURN_NONE;
    }
    ipc_py_close_state_t cs = ipc_guard_try_begin_close(&ctrl->guard);
    if (cs == IPC_CLOSE_ALREADY_CLOSED) {
        Py_RETURN_NONE;
    }
    if (cs != IPC_CLOSE_BEGIN) {
        return ipc_set_err(st, SLC_ERR_BUSY, "ShmSlabPool has active concurrent operations");
    }
    if (atomic_load_explicit(&ctrl->refcnt, memory_order_acquire) > 1u) {
        ipc_guard_abort_close(&ctrl->guard);
        PyErr_SetString(
            PyExc_BufferError,
            "Cannot close ShmSlabPool while SlabBuffer handles are still alive");
        return NULL;
    }
    slc_ipc_slab_t s = ctrl->slab;
    ctrl->slab = NULL;
    if (s != NULL) {
        slc_ipc_slab_destroy(s);
    }
    if (ctrl->region_ctrl != NULL) {
        atomic_fetch_sub_explicit(&ctrl->region_ctrl->export_count, UINT64_C(1), memory_order_release);
        py_ipc_region_ctrl_release(ctrl->region_ctrl);
        ctrl->region_ctrl = NULL;
    }
    ipc_guard_finish_closed(&ctrl->guard);
    Py_RETURN_NONE;
}

static PyObject *slab_pool_enter(PySluiceShmSlabPool *self, PyObject *Py_UNUSED(ignored)) {
    return Py_NewRef((PyObject *)self);
}

static PyObject *slab_pool_exit(PySluiceShmSlabPool *self, PyObject *Py_UNUSED(args)) {
    return slab_pool_close(self, NULL);
}

static PyObject *slab_pool_get_pool_id(PySluiceShmSlabPool *self, void *Py_UNUSED(closure)) {
    py_ipc_slab_ctrl_t *ctrl = self->ctrl;
    return PyLong_FromUnsignedLong(ctrl != NULL ? ctrl->pool_id : 0u);
}

static PyObject *slab_pool_get_slot_bytes(PySluiceShmSlabPool *self, void *Py_UNUSED(closure)) {
    py_ipc_slab_ctrl_t *ctrl = self->ctrl;
    return PyLong_FromUnsignedLong(ctrl != NULL ? ctrl->slot_bytes : 0u);
}

static PyObject *slab_pool_get_slot_count(PySluiceShmSlabPool *self, void *Py_UNUSED(closure)) {
    py_ipc_slab_ctrl_t *ctrl = self->ctrl;
    return PyLong_FromUnsignedLong(ctrl != NULL ? ctrl->slot_count : 0u);
}

static PyObject *slab_pool_get_closed(PySluiceShmSlabPool *self, void *Py_UNUSED(closure)) {
    py_ipc_slab_ctrl_t *ctrl = self->ctrl;
    return PyBool_FromLong((ctrl == NULL || ipc_guard_is_closed(&ctrl->guard)) ? 1 : 0);
}

static PyGetSetDef slab_pool_getset[] = {
    {"pool_id", (getter)slab_pool_get_pool_id, NULL, "Slab pool identifier", NULL},
    {"slot_bytes", (getter)slab_pool_get_slot_bytes, NULL, "Slot payload size in bytes", NULL},
    {"slot_count", (getter)slab_pool_get_slot_count, NULL, "Number of fixed-size slots in pool", NULL},
    {"closed", (getter)slab_pool_get_closed, NULL, "True if ShmSlabPool has been closed", NULL},
    {NULL, NULL, NULL, NULL, NULL}
};

static PyMethodDef slab_pool_methods[] = {
    {"init", IPC_PY_CFUNC(slab_pool_init_cls), METH_CLASS | METH_VARARGS | METH_KEYWORDS,
     "Initialize a new ShmSlabPool header inside a ShmRegion"},
    {"attach", IPC_PY_CFUNC(slab_pool_attach_cls), METH_CLASS | METH_VARARGS | METH_KEYWORDS,
     "Attach to an existing ShmSlabPool inside a ShmRegion"},
    {"try_alloc", IPC_PY_CFUNC(slab_pool_try_alloc), METH_VARARGS | METH_KEYWORDS,
     "Non-blocking allocate of a slab slot -> SlabBuffer | None"},
    {"try_alloc_owned", IPC_PY_CFUNC(slab_pool_try_alloc_owned), METH_VARARGS | METH_KEYWORDS,
     "Non-blocking allocate of a slab slot tagged with 8-bit owner_id -> SlabBuffer | None"},
    {"resolve_desc", IPC_PY_CFUNC(slab_pool_resolve_desc), METH_VARARGS | METH_KEYWORDS,
     "Resolve 24-byte ShmBufDesc wire bytes into a SlabBuffer"},
    {"reclaim_dead_peer", IPC_PY_CFUNC(slab_pool_reclaim_dead_peer), METH_VARARGS,
     "Reclaim orphaned slab slots owned by a dead peer role -> reclaimed count"},
    {"reclaim_owner", IPC_PY_CFUNC(slab_pool_reclaim_owner), METH_VARARGS | METH_KEYWORDS,
     "Reclaim orphaned slab slots tagged with 8-bit owner_id -> reclaimed count"},
    {"stats", IPC_PY_CFUNC(slab_pool_stats), METH_NOARGS, "Return slab pool statistics dict"},
    {"close", IPC_PY_CFUNC(slab_pool_close), METH_NOARGS, "Destroy slab pool handle and release ShmRegion pin"},
    {"__enter__", IPC_PY_CFUNC(slab_pool_enter), METH_NOARGS, "Enter context manager"},
    {"__exit__", IPC_PY_CFUNC(slab_pool_exit), METH_VARARGS, "Exit context manager"},
    {NULL, NULL, 0, NULL}
};

static PyType_Slot slab_pool_slots[] = {
    {Py_tp_doc, (void *)"Cross-process zero-copy ShmSlabPool handle (libsluice_ipc 1.2)"},
    {Py_tp_dealloc, (void *)(uintptr_t)slab_pool_dealloc},
    {Py_tp_traverse, (void *)(uintptr_t)slab_pool_traverse},
    {Py_tp_clear, (void *)(uintptr_t)slab_pool_clear},
    {Py_tp_getset, slab_pool_getset},
    {Py_tp_methods, slab_pool_methods},
    {0, NULL}
};

static PyType_Spec slab_pool_spec = {
    .name = "sluice._ipc_ext.ShmSlabPool",
    .basicsize = sizeof(PySluiceShmSlabPool),
    .itemsize = 0,
    .flags = IPC_PY_BASE_TPFLAGS,
    .slots = slab_pool_slots,
};

/* --------------------------------------------------------------------------
 * ShmShardedChannel Type (pure C11 1..64 ShmRing fanout/round-robin router)
 * -------------------------------------------------------------------------- */
#define IPC_SHARDED_MAX_SHARDS 64u

typedef struct PySluiceShmShardedChannel_s {
    PyObject_HEAD
    uint32_t          shard_count;
    uint32_t          tx_cursor;
    uint32_t          rx_cursor;
    _Atomic uint64_t  active_mask;
    _Atomic uint64_t  dead_mask;
    _Atomic bool      closed;
    PySluiceShmRing  *shards[IPC_SHARDED_MAX_SHARDS];
} PySluiceShmShardedChannel;

static int sharded_traverse(PySluiceShmShardedChannel *self, visitproc visit, void *arg) {
    Py_VISIT(Py_TYPE((PyObject *)self));
    for (uint32_t i = 0u; i < IPC_SHARDED_MAX_SHARDS; ++i) {
        Py_VISIT(self->shards[i]);
    }
    return 0;
}

static int sharded_clear(PySluiceShmShardedChannel *self) {
    PySluiceShmRing *local[IPC_SHARDED_MAX_SHARDS];
    Py_BEGIN_CRITICAL_SECTION(self);
    for (uint32_t i = 0u; i < IPC_SHARDED_MAX_SHARDS; ++i) {
        local[i] = self->shards[i];
        self->shards[i] = NULL;
    }
    atomic_store_explicit(&self->active_mask, UINT64_C(0), memory_order_release);
    atomic_store_explicit(&self->dead_mask, UINT64_C(0), memory_order_release);
    Py_END_CRITICAL_SECTION();
    for (uint32_t i = 0u; i < IPC_SHARDED_MAX_SHARDS; ++i) {
        Py_XDECREF((PyObject *)local[i]);
    }
    return 0;
}

static void sharded_dealloc(PySluiceShmShardedChannel *self) {
    PyObject_GC_UnTrack(self);
    for (uint32_t i = 0u; i < IPC_SHARDED_MAX_SHARDS; ++i) {
        Py_XDECREF((PyObject *)self->shards[i]);
        self->shards[i] = NULL;
    }
    PyTypeObject *tp = Py_TYPE((PyObject *)self);
    ipc_py_type_free(tp, (PyObject *)self);
    Py_DECREF(tp);
}

static PyObject *sharded_new(PyTypeObject *type, PyObject *Py_UNUSED(args), PyObject *Py_UNUSED(kwds)) {
    PySluiceShmShardedChannel *self = (PySluiceShmShardedChannel *)ipc_py_type_alloc(type, 0);
    if (self != NULL) {
        self->shard_count = 0u;
        self->tx_cursor = 0u;
        self->rx_cursor = 0u;
        atomic_init(&self->active_mask, UINT64_C(0));
        atomic_init(&self->dead_mask, UINT64_C(0));
        atomic_init(&self->closed, false);
        memset(self->shards, 0, sizeof(self->shards));
    }
    return (PyObject *)self;
}

static int sharded_init(PySluiceShmShardedChannel *self, PyObject *args, PyObject *kwds) {
    static char *kwlist[] = {"num_shards", NULL};
    int num_shards = 0;
    if (!PyArg_ParseTupleAndKeywords(args, kwds, "i:ShmShardedChannel", kwlist, &num_shards)) {
        return -1;
    }
    if (num_shards < 1 || num_shards > (int)IPC_SHARDED_MAX_SHARDS) {
        PyErr_SetString(PyExc_ValueError, "num_shards must be in range [1, 64]");
        return -1;
    }
    bool already = false;
    Py_BEGIN_CRITICAL_SECTION(self);
    if (self->shard_count != 0u) {
        already = true;
    } else {
        self->shard_count = (uint32_t)num_shards;
        self->tx_cursor = 0u;
        self->rx_cursor = 0u;
        atomic_store_explicit(&self->active_mask, UINT64_C(0), memory_order_release);
        atomic_store_explicit(&self->dead_mask, UINT64_C(0), memory_order_release);
        atomic_store_explicit(&self->closed, false, memory_order_release);
    }
    Py_END_CRITICAL_SECTION();
    if (already) {
        PyErr_SetString(PyExc_RuntimeError, "ShmShardedChannel is already initialized");
        return -1;
    }
    return 0;
}

static int sharded_validate_idx(PySluiceShmShardedChannel *self, int idx) {
    if (self->shard_count == 0u) {
        PyErr_SetString(PyExc_RuntimeError, "ShmShardedChannel is not initialized");
        return -1;
    }
    if (idx < 0 || (uint32_t)idx >= self->shard_count) {
        PyErr_Format(
            PyExc_ValueError,
            "shard index %d out of range [0, %u)",
            idx,
            (unsigned int)self->shard_count);
        return -1;
    }
    return 0;
}

static PyObject *sharded_attach_shard(
    PySluiceShmShardedChannel *self, PyObject *args, PyObject *kwds) {
    static char *kwlist[] = {"idx", "ring", NULL};
    int idx = 0;
    PyObject *ring_obj = NULL;
    ipc_mod_state_t *st = ipc_state_from_obj((PyObject *)self);
    if (!PyArg_ParseTupleAndKeywords(args, kwds, "iO:attach_shard", kwlist, &idx, &ring_obj)) {
        return NULL;
    }
    if (sharded_validate_idx(self, idx) < 0) {
        return NULL;
    }
    if (!PyObject_TypeCheck(ring_obj, st->ring_type)) {
        PyErr_SetString(PyExc_TypeError, "ring must be a sluice._ipc_ext.ShmRing");
        return NULL;
    }
    PySluiceShmRing *old = NULL;
    bool is_closed = false;
    Py_BEGIN_CRITICAL_SECTION(self);
    if (atomic_load_explicit(&self->closed, memory_order_acquire)) {
        is_closed = true;
    } else {
        old = self->shards[idx];
        self->shards[idx] = (PySluiceShmRing *)Py_NewRef(ring_obj);
        const uint64_t bit = UINT64_C(1) << (unsigned)idx;
        atomic_fetch_or_explicit(&self->active_mask, bit, memory_order_release);
        atomic_fetch_and_explicit(&self->dead_mask, ~bit, memory_order_release);
    }
    Py_END_CRITICAL_SECTION();
    Py_XDECREF((PyObject *)old);
    if (is_closed) {
        return ipc_set_closed_err(st, "ShmShardedChannel is closed");
    }
    Py_RETURN_NONE;
}

static PyObject *sharded_shard(PySluiceShmShardedChannel *self, PyObject *args, PyObject *kwds) {
    static char *kwlist[] = {"idx", NULL};
    int idx = 0;
    if (!PyArg_ParseTupleAndKeywords(args, kwds, "i:shard", kwlist, &idx)) {
        return NULL;
    }
    if (sharded_validate_idx(self, idx) < 0) {
        return NULL;
    }
    PyObject *res = NULL;
    Py_BEGIN_CRITICAL_SECTION(self);
    res = (PyObject *)self->shards[idx];
    Py_XINCREF(res);
    Py_END_CRITICAL_SECTION();
    if (res == NULL) {
        Py_RETURN_NONE;
    }
    return res;
}

static PyObject *sharded_mark_shard_dead(
    PySluiceShmShardedChannel *self, PyObject *args, PyObject *kwds) {
    static char *kwlist[] = {"idx", "dead_role", NULL};
    int idx = 0;
    unsigned int dead_role = 0u;
    ipc_mod_state_t *st = ipc_state_from_obj((PyObject *)self);
    if (!PyArg_ParseTupleAndKeywords(
            args, kwds, "iI:mark_shard_dead", kwlist, &idx, &dead_role)) {
        return NULL;
    }
    if (sharded_validate_idx(self, idx) < 0) {
        return NULL;
    }
    if (atomic_load_explicit(&self->closed, memory_order_acquire)) {
        return ipc_set_closed_err(st, "ShmShardedChannel is closed");
    }
    PySluiceShmRing *ring = NULL;
    Py_BEGIN_CRITICAL_SECTION(self);
    ring = self->shards[idx];
    if (ring != NULL) {
        Py_INCREF((PyObject *)ring);
        atomic_fetch_or_explicit(
            &self->dead_mask, UINT64_C(1) << (unsigned)idx, memory_order_release);
    }
    Py_END_CRITICAL_SECTION();
    if (ring == NULL) {
        PyErr_Format(PyExc_ValueError, "shard %d is not attached", idx);
        return NULL;
    }
    py_ipc_ring_ctrl_t *ctrl = ring->ctrl;
    slc_err_t rc = SLC_OK;
    if (ctrl == NULL || !ipc_guard_enter(&ctrl->guard)) {
        Py_DECREF((PyObject *)ring);
        return ipc_set_closed_err(st, "ShmRing is closed");
    }
    rc = slc_ipc_ring_mark_peer_dead(ctrl->ring, (uint32_t)dead_role);
    ipc_guard_leave(&ctrl->guard);
    Py_DECREF((PyObject *)ring);
    if (rc != SLC_OK) {
        return ipc_set_err(st, rc, "slc_ipc_ring_mark_peer_dead");
    }
    Py_RETURN_NONE;
}

static PyObject *sharded_recover_shard(
    PySluiceShmShardedChannel *self, PyObject *args, PyObject *kwds) {
    static char *kwlist[] = {"idx", NULL};
    int idx = 0;
    ipc_mod_state_t *st = ipc_state_from_obj((PyObject *)self);
    if (!PyArg_ParseTupleAndKeywords(args, kwds, "i:recover_shard", kwlist, &idx)) {
        return NULL;
    }
    if (sharded_validate_idx(self, idx) < 0) {
        return NULL;
    }
    if (atomic_load_explicit(&self->closed, memory_order_acquire)) {
        return ipc_set_closed_err(st, "ShmShardedChannel is closed");
    }
    PySluiceShmRing *ring = NULL;
    Py_BEGIN_CRITICAL_SECTION(self);
    ring = self->shards[idx];
    Py_XINCREF((PyObject *)ring);
    Py_END_CRITICAL_SECTION();
    if (ring == NULL) {
        PyErr_Format(PyExc_ValueError, "shard %d is not attached", idx);
        return NULL;
    }
    py_ipc_ring_ctrl_t *ctrl = ring->ctrl;
    if (ctrl == NULL || !ipc_guard_enter(&ctrl->guard)) {
        Py_DECREF((PyObject *)ring);
        return ipc_set_closed_err(st, "ShmRing is closed");
    }
    slc_err_t rc = slc_ipc_ring_reset_epoch(ctrl->ring);
    ipc_guard_leave(&ctrl->guard);
    Py_DECREF((PyObject *)ring);
    if (rc != SLC_OK) {
        return ipc_set_err(st, rc, "slc_ipc_ring_reset_epoch");
    }
    atomic_fetch_and_explicit(
        &self->dead_mask, ~(UINT64_C(1) << (unsigned)idx), memory_order_release);
    Py_RETURN_NONE;
}

static PyObject *sharded_try_reserve_rr(
    PySluiceShmShardedChannel *self, PyObject *args, PyObject *kwds) {
    static char *kwlist[] = {"length", "user_flags", NULL};
    unsigned int length = 0u;
    unsigned int user_flags = 0u;
    ipc_mod_state_t *st = ipc_state_from_obj((PyObject *)self);
    if (!PyArg_ParseTupleAndKeywords(
            args, kwds, "I|I:try_reserve_round_robin", kwlist, &length, &user_flags)) {
        return NULL;
    }
    if (self->shard_count == 0u) {
        PyErr_SetString(PyExc_RuntimeError, "ShmShardedChannel is not initialized");
        return NULL;
    }
    if (atomic_load_explicit(&self->closed, memory_order_acquire)) {
        return ipc_set_closed_err(st, "ShmShardedChannel is closed");
    }

    uint32_t chosen_idx = 0u;
    py_ipc_ring_ctrl_t *chosen_ctrl = NULL;
    slc_ipc_reservation_t chosen_res;
    memset(&chosen_res, 0, sizeof(chosen_res));
    slc_err_t err_rc = SLC_OK;
    bool found = false;

    Py_BEGIN_CRITICAL_SECTION(self);
    if (!atomic_load_explicit(&self->closed, memory_order_acquire)) {
        const uint64_t live =
            atomic_load_explicit(&self->active_mask, memory_order_acquire) &
            ~atomic_load_explicit(&self->dead_mask, memory_order_acquire);
        const uint32_t n = self->shard_count;
        const uint32_t start = self->tx_cursor % n;
        for (uint32_t step = 0u; step < n; ++step) {
            const uint32_t idx = (start + step) % n;
            if ((live & (UINT64_C(1) << (unsigned)idx)) == UINT64_C(0)) {
                continue;
            }
            PySluiceShmRing *ring = self->shards[idx];
            if (ring == NULL || ring->ctrl == NULL) {
                continue;
            }
            py_ipc_ring_ctrl_t *ctrl = ring->ctrl;
            if (!ipc_guard_enter(&ctrl->guard)) {
                continue;
            }
            slc_ipc_reservation_t res;
            memset(&res, 0, sizeof(res));
            slc_err_t rc = slc_ipc_ring_try_reserve(
                ctrl->ring, (uint32_t)length, (uint32_t)user_flags, &res);
            if (rc == SLC_OK) {
                py_ipc_ring_ctrl_retain(ctrl);
                ipc_guard_leave(&ctrl->guard);
                self->tx_cursor = (idx + 1u) % n;
                chosen_idx = idx;
                chosen_ctrl = ctrl;
                chosen_res = res;
                found = true;
                break;
            }
            ipc_guard_leave(&ctrl->guard);
            if (rc != SLC_ERR_BUSY && rc != SLC_ERR_ENGINE_CLOSING) {
                err_rc = rc;
                break;
            }
        }
    }
    Py_END_CRITICAL_SECTION();

    if (err_rc != SLC_OK) {
        return ipc_set_err(st, err_rc, "slc_ipc_ring_try_reserve");
    }
    if (!found) {
        Py_RETURN_NONE;
    }
    PyObject *res_obj = reservation_new_internal(st, chosen_ctrl, &chosen_res);
    if (res_obj == NULL) {
        return NULL;
    }
    PyObject *idx_obj = PyLong_FromUnsignedLong(chosen_idx);
    if (idx_obj == NULL) {
        Py_DECREF(res_obj);
        return NULL;
    }
    PyObject *pair = PyTuple_Pack(2, idx_obj, res_obj);
    Py_DECREF(idx_obj);
    Py_DECREF(res_obj);
    return pair;
}

static PyObject *sharded_try_peek_rr(
    PySluiceShmShardedChannel *self, PyObject *Py_UNUSED(ignored)) {
    ipc_mod_state_t *st = ipc_state_from_obj((PyObject *)self);
    if (self->shard_count == 0u) {
        PyErr_SetString(PyExc_RuntimeError, "ShmShardedChannel is not initialized");
        return NULL;
    }
    if (atomic_load_explicit(&self->closed, memory_order_acquire)) {
        return ipc_set_closed_err(st, "ShmShardedChannel is closed");
    }

    uint32_t chosen_idx = 0u;
    py_ipc_ring_ctrl_t *chosen_ctrl = NULL;
    slc_ipc_frame_view_t chosen_fv;
    memset(&chosen_fv, 0, sizeof(chosen_fv));
    slc_err_t err_rc = SLC_OK;
    bool found = false;

    Py_BEGIN_CRITICAL_SECTION(self);
    if (!atomic_load_explicit(&self->closed, memory_order_acquire)) {
        const uint64_t live =
            atomic_load_explicit(&self->active_mask, memory_order_acquire) &
            ~atomic_load_explicit(&self->dead_mask, memory_order_acquire);
        const uint32_t n = self->shard_count;
        const uint32_t start = self->rx_cursor % n;
        for (uint32_t step = 0u; step < n; ++step) {
            const uint32_t idx = (start + step) % n;
            if ((live & (UINT64_C(1) << (unsigned)idx)) == UINT64_C(0)) {
                continue;
            }
            PySluiceShmRing *ring = self->shards[idx];
            if (ring == NULL || ring->ctrl == NULL) {
                continue;
            }
            py_ipc_ring_ctrl_t *ctrl = ring->ctrl;
            if (!ipc_guard_enter(&ctrl->guard)) {
                continue;
            }
            slc_ipc_frame_view_t fv;
            memset(&fv, 0, sizeof(fv));
            slc_err_t rc = slc_ipc_ring_try_peek(ctrl->ring, &fv);
            if (rc == SLC_OK) {
                py_ipc_ring_ctrl_retain(ctrl);
                ipc_guard_leave(&ctrl->guard);
                self->rx_cursor = (idx + 1u) % n;
                chosen_idx = idx;
                chosen_ctrl = ctrl;
                chosen_fv = fv;
                found = true;
                break;
            }
            ipc_guard_leave(&ctrl->guard);
            if (rc != SLC_ERR_BUSY && rc != SLC_ERR_ENGINE_CLOSING) {
                err_rc = rc;
                break;
            }
        }
    }
    Py_END_CRITICAL_SECTION();

    if (err_rc != SLC_OK) {
        return ipc_set_err(st, err_rc, "slc_ipc_ring_try_peek");
    }
    if (!found) {
        Py_RETURN_NONE;
    }
    PyObject *fv_obj = frame_view_new_internal(st, chosen_ctrl, &chosen_fv);
    if (fv_obj == NULL) {
        return NULL;
    }
    PyObject *idx_obj = PyLong_FromUnsignedLong(chosen_idx);
    if (idx_obj == NULL) {
        Py_DECREF(fv_obj);
        return NULL;
    }
    PyObject *pair = PyTuple_Pack(2, idx_obj, fv_obj);
    Py_DECREF(idx_obj);
    Py_DECREF(fv_obj);
    return pair;
}

static PyObject *sharded_close(PySluiceShmShardedChannel *self, PyObject *Py_UNUSED(ignored)) {
    if (atomic_exchange_explicit(&self->closed, true, memory_order_acq_rel)) {
        Py_RETURN_NONE;
    }
    (void)sharded_clear(self);
    Py_RETURN_NONE;
}

static PyObject *sharded_enter(PySluiceShmShardedChannel *self, PyObject *Py_UNUSED(ignored)) {
    return Py_NewRef((PyObject *)self);
}

static PyObject *sharded_exit(PySluiceShmShardedChannel *self, PyObject *Py_UNUSED(args)) {
    return sharded_close(self, NULL);
}

static PyObject *sharded_get_shard_count(PySluiceShmShardedChannel *self, void *Py_UNUSED(closure)) {
    return PyLong_FromUnsignedLong(self->shard_count);
}

static PyObject *sharded_get_active_mask(PySluiceShmShardedChannel *self, void *Py_UNUSED(closure)) {
    return PyLong_FromUnsignedLongLong(
        atomic_load_explicit(&self->active_mask, memory_order_acquire));
}

static PyObject *sharded_get_dead_mask(PySluiceShmShardedChannel *self, void *Py_UNUSED(closure)) {
    return PyLong_FromUnsignedLongLong(
        atomic_load_explicit(&self->dead_mask, memory_order_acquire));
}

static PyObject *sharded_get_closed(PySluiceShmShardedChannel *self, void *Py_UNUSED(closure)) {
    return PyBool_FromLong(atomic_load_explicit(&self->closed, memory_order_acquire) ? 1 : 0);
}

static PyGetSetDef sharded_getset[] = {
    {"shard_count", (getter)sharded_get_shard_count, NULL, "Configured number of shards (1..64)", NULL},
    {"active_mask", (getter)sharded_get_active_mask, NULL, "Bitmask of attached shards", NULL},
    {"dead_mask", (getter)sharded_get_dead_mask, NULL, "Bitmask of shards marked dead", NULL},
    {"closed", (getter)sharded_get_closed, NULL, "True if ShmShardedChannel has been closed", NULL},
    {NULL, NULL, NULL, NULL, NULL}
};

static PyMethodDef sharded_methods[] = {
    {"attach_shard", IPC_PY_CFUNC(sharded_attach_shard), METH_VARARGS | METH_KEYWORDS,
     "Attach a ShmRing to shard index idx"},
    {"shard", IPC_PY_CFUNC(sharded_shard), METH_VARARGS | METH_KEYWORDS,
     "Return attached ShmRing at idx or None"},
    {"mark_shard_dead", IPC_PY_CFUNC(sharded_mark_shard_dead), METH_VARARGS | METH_KEYWORDS,
     "Mark shard idx dead and propagate mark_peer_dead(dead_role) to its ShmRing"},
    {"recover_shard", IPC_PY_CFUNC(sharded_recover_shard), METH_VARARGS | METH_KEYWORDS,
     "Reset shard epoch and clear dead bit for shard idx"},
    {"try_reserve_round_robin", IPC_PY_CFUNC(sharded_try_reserve_rr), METH_VARARGS | METH_KEYWORDS,
     "Round-robin try_reserve across live shards -> (shard_idx, Reservation) | None"},
    {"try_peek_round_robin", IPC_PY_CFUNC(sharded_try_peek_rr), METH_NOARGS,
     "Round-robin try_peek across live shards -> (shard_idx, FrameView) | None"},
    {"close", IPC_PY_CFUNC(sharded_close), METH_NOARGS, "Detach all shards and close channel"},
    {"__enter__", IPC_PY_CFUNC(sharded_enter), METH_NOARGS, "Enter context manager"},
    {"__exit__", IPC_PY_CFUNC(sharded_exit), METH_VARARGS, "Exit context manager"},
    {NULL, NULL, 0, NULL}
};

static PyType_Slot sharded_slots[] = {
    {Py_tp_doc, (void *)"Pure C11 1..64 ShmRing sharded round-robin channel (free-threaded safe)"},
    {Py_tp_new, (void *)(uintptr_t)sharded_new},
    {Py_tp_init, (void *)(uintptr_t)sharded_init},
    {Py_tp_dealloc, (void *)(uintptr_t)sharded_dealloc},
    {Py_tp_traverse, (void *)(uintptr_t)sharded_traverse},
    {Py_tp_clear, (void *)(uintptr_t)sharded_clear},
    {Py_tp_getset, sharded_getset},
    {Py_tp_methods, sharded_methods},
    {0, NULL}
};

static PyType_Spec sharded_spec = {
    .name = "sluice._ipc_ext.ShmShardedChannel",
    .basicsize = sizeof(PySluiceShmShardedChannel),
    .itemsize = 0,
    .flags = IPC_PY_BASE_TPFLAGS,
    .slots = sharded_slots,
};

/* --------------------------------------------------------------------------
 * ShmBroadcastHub (pure C11 1..64 subscriber fan-out hub; 0 libsluice_ipc ABI)
 * -------------------------------------------------------------------------- */
#define IPC_BROADCAST_MAX_SUBSCRIBERS 64u

typedef struct PySluiceShmBroadcastHub_s {
    PyObject_HEAD
    uint32_t subscriber_count;
    _Atomic uint64_t active_mask;
    _Atomic uint64_t dead_mask;
    _Atomic bool closed;
    PySluiceShmRing *subscribers[IPC_BROADCAST_MAX_SUBSCRIBERS];
} PySluiceShmBroadcastHub;

static int hub_dict_set_u64(PyObject *d, const char *k, uint64_t v) {
    PyObject *o = PyLong_FromUnsignedLongLong((unsigned long long)v);
    if (o == NULL) {
        return -1;
    }
    int rc = PyDict_SetItemString(d, k, o);
    Py_DECREF(o);
    return rc;
}

static int hub_traverse(PySluiceShmBroadcastHub *self, visitproc visit, void *arg) {
    Py_VISIT(Py_TYPE((PyObject *)self));
    for (uint32_t i = 0u; i < IPC_BROADCAST_MAX_SUBSCRIBERS; ++i) {
        Py_VISIT((PyObject *)self->subscribers[i]);
    }
    return 0;
}

static int hub_clear(PySluiceShmBroadcastHub *self) {
    PySluiceShmRing *detached[IPC_BROADCAST_MAX_SUBSCRIBERS];
    memset(detached, 0, sizeof(detached));
    Py_BEGIN_CRITICAL_SECTION(self);
    for (uint32_t i = 0u; i < IPC_BROADCAST_MAX_SUBSCRIBERS; ++i) {
        detached[i] = self->subscribers[i];
        self->subscribers[i] = NULL;
    }
    atomic_store_explicit(&self->active_mask, UINT64_C(0), memory_order_release);
    atomic_store_explicit(&self->dead_mask, UINT64_C(0), memory_order_release);
    Py_END_CRITICAL_SECTION();
    for (uint32_t i = 0u; i < IPC_BROADCAST_MAX_SUBSCRIBERS; ++i) {
        Py_XDECREF((PyObject *)detached[i]);
    }
    return 0;
}

static void hub_dealloc(PySluiceShmBroadcastHub *self) {
    PyObject_GC_UnTrack(self);
    atomic_store_explicit(&self->closed, true, memory_order_release);
    (void)hub_clear(self);
    PyTypeObject *tp = Py_TYPE((PyObject *)self);
    ipc_py_type_free(tp, self);
    Py_DECREF(tp);
}

static PyObject *hub_new(PyTypeObject *type, PyObject *Py_UNUSED(args), PyObject *Py_UNUSED(kwds)) {
    PySluiceShmBroadcastHub *self = (PySluiceShmBroadcastHub *)ipc_py_type_alloc(type, 0);
    if (self != NULL) {
        self->subscriber_count = 0u;
        atomic_init(&self->active_mask, UINT64_C(0));
        atomic_init(&self->dead_mask, UINT64_C(0));
        atomic_init(&self->closed, false);
        memset(self->subscribers, 0, sizeof(self->subscribers));
    }
    return (PyObject *)self;
}

static int hub_init(PySluiceShmBroadcastHub *self, PyObject *args, PyObject *kwds) {
    static char *kwlist[] = {"max_subscribers", NULL};
    int max_subscribers = 0;
    if (!PyArg_ParseTupleAndKeywords(
            args, kwds, "i:ShmBroadcastHub", kwlist, &max_subscribers)) {
        return -1;
    }
    if (max_subscribers < 1 || max_subscribers > (int)IPC_BROADCAST_MAX_SUBSCRIBERS) {
        PyErr_SetString(PyExc_ValueError, "max_subscribers must be in range [1, 64]");
        return -1;
    }
    bool already = false;
    Py_BEGIN_CRITICAL_SECTION(self);
    if (self->subscriber_count != 0u) {
        already = true;
    } else {
        self->subscriber_count = (uint32_t)max_subscribers;
        atomic_store_explicit(&self->active_mask, UINT64_C(0), memory_order_release);
        atomic_store_explicit(&self->dead_mask, UINT64_C(0), memory_order_release);
        atomic_store_explicit(&self->closed, false, memory_order_release);
    }
    Py_END_CRITICAL_SECTION();
    if (already) {
        PyErr_SetString(PyExc_RuntimeError, "ShmBroadcastHub is already initialized");
        return -1;
    }
    return 0;
}

static int hub_validate_idx(PySluiceShmBroadcastHub *self, int idx) {
    if (self->subscriber_count == 0u) {
        PyErr_SetString(PyExc_RuntimeError, "ShmBroadcastHub is not initialized");
        return -1;
    }
    if (idx < 0 || (uint32_t)idx >= self->subscriber_count) {
        PyErr_Format(
            PyExc_ValueError,
            "subscriber index %d out of range [0, %u)",
            idx,
            (unsigned int)self->subscriber_count);
        return -1;
    }
    return 0;
}

static PyObject *hub_attach_subscriber(
    PySluiceShmBroadcastHub *self, PyObject *args, PyObject *kwds) {
    static char *kwlist[] = {"idx", "ring", NULL};
    int idx = 0;
    PyObject *ring_obj = NULL;
    ipc_mod_state_t *st = ipc_state_from_obj((PyObject *)self);
    if (!PyArg_ParseTupleAndKeywords(
            args, kwds, "iO:attach_subscriber", kwlist, &idx, &ring_obj)) {
        return NULL;
    }
    if (hub_validate_idx(self, idx) < 0) {
        return NULL;
    }
    if (!PyObject_TypeCheck(ring_obj, st->ring_type)) {
        PyErr_SetString(PyExc_TypeError, "ring must be a sluice._ipc_ext.ShmRing");
        return NULL;
    }
    PySluiceShmRing *new_ring = (PySluiceShmRing *)ring_obj;
    PySluiceShmRing *old = NULL;
    bool is_closed = false;
    bool is_dup = false;
    Py_BEGIN_CRITICAL_SECTION(self);
    if (atomic_load_explicit(&self->closed, memory_order_acquire)) {
        is_closed = true;
    } else {
        for (uint32_t i = 0u; i < self->subscriber_count; ++i) {
            if (i == (uint32_t)idx) {
                continue;
            }
            PySluiceShmRing *existing = self->subscribers[i];
            if (existing != NULL &&
                (existing == new_ring ||
                 (new_ring->ctrl != NULL && existing->ctrl == new_ring->ctrl))) {
                is_dup = true;
                break;
            }
        }
        if (!is_dup) {
            old = self->subscribers[idx];
            self->subscribers[idx] = (PySluiceShmRing *)Py_NewRef(ring_obj);
            const uint64_t bit = UINT64_C(1) << (unsigned)idx;
            atomic_fetch_and_explicit(&self->dead_mask, ~bit, memory_order_acq_rel);
            atomic_fetch_or_explicit(&self->active_mask, bit, memory_order_release);
        }
    }
    Py_END_CRITICAL_SECTION();
    Py_XDECREF((PyObject *)old);
    if (is_closed) {
        return ipc_set_closed_err(st, "ShmBroadcastHub is closed");
    }
    if (is_dup) {
        PyErr_SetString(
            PyExc_ValueError,
            "ShmRing is already attached to another subscriber slot");
        return NULL;
    }
    Py_RETURN_NONE;
}

static PyObject *hub_detach_subscriber(
    PySluiceShmBroadcastHub *self, PyObject *args, PyObject *kwds) {
    static char *kwlist[] = {"idx", NULL};
    int idx = 0;
    ipc_mod_state_t *st = ipc_state_from_obj((PyObject *)self);
    if (!PyArg_ParseTupleAndKeywords(args, kwds, "i:detach_subscriber", kwlist, &idx)) {
        return NULL;
    }
    if (hub_validate_idx(self, idx) < 0) {
        return NULL;
    }
    PySluiceShmRing *old = NULL;
    bool is_closed = false;
    Py_BEGIN_CRITICAL_SECTION(self);
    if (atomic_load_explicit(&self->closed, memory_order_acquire)) {
        is_closed = true;
    } else {
        const uint64_t bit = UINT64_C(1) << (unsigned)idx;
        atomic_fetch_and_explicit(&self->active_mask, ~bit, memory_order_acq_rel);
        atomic_fetch_and_explicit(&self->dead_mask, ~bit, memory_order_release);
        old = self->subscribers[idx];
        self->subscribers[idx] = NULL;
    }
    Py_END_CRITICAL_SECTION();
    Py_XDECREF((PyObject *)old);
    if (is_closed) {
        return ipc_set_closed_err(st, "ShmBroadcastHub is closed");
    }
    Py_RETURN_NONE;
}

static PyObject *hub_subscriber(
    PySluiceShmBroadcastHub *self, PyObject *args, PyObject *kwds) {
    static char *kwlist[] = {"idx", NULL};
    int idx = 0;
    if (!PyArg_ParseTupleAndKeywords(args, kwds, "i:subscriber", kwlist, &idx)) {
        return NULL;
    }
    if (hub_validate_idx(self, idx) < 0) {
        return NULL;
    }
    PyObject *res = NULL;
    Py_BEGIN_CRITICAL_SECTION(self);
    res = (PyObject *)self->subscribers[idx];
    Py_XINCREF(res);
    Py_END_CRITICAL_SECTION();
    if (res == NULL) {
        Py_RETURN_NONE;
    }
    return res;
}

static PyObject *hub_mark_subscriber_dead(
    PySluiceShmBroadcastHub *self, PyObject *args, PyObject *kwds) {
    static char *kwlist[] = {"idx", "dead_role", NULL};
    int idx = 0;
    unsigned int dead_role = (unsigned int)SLC_IPC_ROLE_CONSUMER;
    ipc_mod_state_t *st = ipc_state_from_obj((PyObject *)self);
    if (!PyArg_ParseTupleAndKeywords(
            args, kwds, "i|I:mark_subscriber_dead", kwlist, &idx, &dead_role)) {
        return NULL;
    }
    if (hub_validate_idx(self, idx) < 0) {
        return NULL;
    }
    if (atomic_load_explicit(&self->closed, memory_order_acquire)) {
        return ipc_set_closed_err(st, "ShmBroadcastHub is closed");
    }
    PySluiceShmRing *ring = NULL;
    Py_BEGIN_CRITICAL_SECTION(self);
    ring = self->subscribers[idx];
    if (ring != NULL) {
        Py_INCREF((PyObject *)ring);
        atomic_fetch_or_explicit(
            &self->dead_mask, UINT64_C(1) << (unsigned)idx, memory_order_acq_rel);
    }
    Py_END_CRITICAL_SECTION();
    if (ring == NULL) {
        PyErr_Format(PyExc_ValueError, "subscriber %d is not attached", idx);
        return NULL;
    }
    py_ipc_ring_ctrl_t *ctrl = ring->ctrl;
    if (ctrl == NULL || !ipc_guard_enter(&ctrl->guard)) {
        Py_DECREF((PyObject *)ring);
        return ipc_set_closed_err(st, "ShmRing is closed");
    }
    slc_err_t rc = slc_ipc_ring_mark_peer_dead(ctrl->ring, (uint32_t)dead_role);
    ipc_guard_leave(&ctrl->guard);
    Py_DECREF((PyObject *)ring);
    if (rc != SLC_OK) {
        return ipc_set_err(st, rc, "slc_ipc_ring_mark_peer_dead");
    }
    Py_RETURN_NONE;
}

static PyObject *hub_recover_subscriber(
    PySluiceShmBroadcastHub *self, PyObject *args, PyObject *kwds) {
    static char *kwlist[] = {"idx", NULL};
    int idx = 0;
    ipc_mod_state_t *st = ipc_state_from_obj((PyObject *)self);
    if (!PyArg_ParseTupleAndKeywords(args, kwds, "i:recover_subscriber", kwlist, &idx)) {
        return NULL;
    }
    if (hub_validate_idx(self, idx) < 0) {
        return NULL;
    }
    if (atomic_load_explicit(&self->closed, memory_order_acquire)) {
        return ipc_set_closed_err(st, "ShmBroadcastHub is closed");
    }
    PySluiceShmRing *ring = NULL;
    Py_BEGIN_CRITICAL_SECTION(self);
    ring = self->subscribers[idx];
    Py_XINCREF((PyObject *)ring);
    Py_END_CRITICAL_SECTION();
    if (ring == NULL) {
        PyErr_Format(PyExc_ValueError, "subscriber %d is not attached", idx);
        return NULL;
    }
    py_ipc_ring_ctrl_t *ctrl = ring->ctrl;
    if (ctrl == NULL || !ipc_guard_enter(&ctrl->guard)) {
        Py_DECREF((PyObject *)ring);
        return ipc_set_closed_err(st, "ShmRing is closed");
    }
    slc_err_t rc = slc_ipc_ring_reset_epoch(ctrl->ring);
    ipc_guard_leave(&ctrl->guard);
    Py_DECREF((PyObject *)ring);
    if (rc != SLC_OK) {
        return ipc_set_err(st, rc, "slc_ipc_ring_reset_epoch");
    }
    atomic_fetch_and_explicit(
        &self->dead_mask, ~(UINT64_C(1) << (unsigned)idx), memory_order_release);
    Py_RETURN_NONE;
}

static PyObject *hub_broadcast(
    PySluiceShmBroadcastHub *self, PyObject *args, PyObject *kwds) {
    static char *kwlist[] = {"payload", "user_flags", "policy", "pool", NULL};
    PyObject *payload_obj = NULL;
    unsigned int user_flags = 0u;
    const char *policy_str = "skip_busy";
    PyObject *pool_obj = Py_None;
    ipc_mod_state_t *st = ipc_state_from_obj((PyObject *)self);

    if (!PyArg_ParseTupleAndKeywords(
            args, kwds, "O|IsO:broadcast", kwlist,
            &payload_obj, &user_flags, &policy_str, &pool_obj)) {
        return NULL;
    }
    if (self->subscriber_count == 0u) {
        PyErr_SetString(PyExc_RuntimeError, "ShmBroadcastHub is not initialized");
        return NULL;
    }
    if (atomic_load_explicit(&self->closed, memory_order_acquire)) {
        return ipc_set_closed_err(st, "ShmBroadcastHub is closed");
    }

    int all_or_nothing = 0;
    if (strcmp(policy_str, "skip_busy") == 0) {
        all_or_nothing = 0;
    } else if (strcmp(policy_str, "all_or_nothing") == 0) {
        all_or_nothing = 1;
    } else {
        PyErr_SetString(PyExc_ValueError, "policy must be 'skip_busy' or 'all_or_nothing'");
        return NULL;
    }

    bool use_slab = false;
    py_ipc_slab_ctrl_t *slab_ctrl = NULL;
    PySluiceSlabBuffer *pinned_sb = NULL;
    slc_ipc_buf_desc_t slab_desc;
    memset(&slab_desc, 0, sizeof(slab_desc));
    Py_buffer view;
    memset(&view, 0, sizeof(view));
    bool has_view = false;
    const void *data_ptr = NULL;
    uint32_t data_len = 0u;

    if (PyObject_TypeCheck(payload_obj, st->slab_buf_type)) {
        PySluiceSlabBuffer *sb = (PySluiceSlabBuffer *)payload_obj;
        if (!ipc_view_try_acquire_export(&sb->view_state)) {
            PyErr_SetString(PyExc_ValueError, "SlabBuffer has already been released");
            return NULL;
        }
        pinned_sb = sb;
        if (sb->slab_ctrl == NULL) {
            ipc_view_release_export(&pinned_sb->view_state);
            PyErr_SetString(PyExc_ValueError, "SlabBuffer has already been released");
            return NULL;
        }
        slab_ctrl = sb->slab_ctrl;
        slab_desc = sb->desc;
        if (pool_obj != Py_None) {
            if (!PyObject_TypeCheck(pool_obj, st->slab_pool_type)) {
                ipc_view_release_export(&pinned_sb->view_state);
                PyErr_SetString(PyExc_TypeError, "pool must be a sluice._ipc_ext.ShmSlabPool");
                return NULL;
            }
            PySluiceShmSlabPool *sp = (PySluiceShmSlabPool *)pool_obj;
            if (sp->ctrl == NULL || sp->ctrl->pool_id != slab_desc.pool_id) {
                ipc_view_release_export(&pinned_sb->view_state);
                PyErr_SetString(PyExc_ValueError, "SlabBuffer pool_id does not match pool");
                return NULL;
            }
            slab_ctrl = sp->ctrl;
        }
        if (slab_desc.generation == 0u) {
            ipc_view_release_export(&pinned_sb->view_state);
            PyErr_SetString(PyExc_ValueError, "invalid SlabBuffer descriptor generation");
            return NULL;
        }
        use_slab = true;
        data_ptr = &slab_desc;
        data_len = (uint32_t)sizeof(slc_ipc_buf_desc_t);
    } else {
        if (PyObject_GetBuffer(payload_obj, &view, PyBUF_SIMPLE) < 0) {
            return NULL;
        }
        has_view = true;
        if (pool_obj != Py_None) {
            if (!PyObject_TypeCheck(pool_obj, st->slab_pool_type)) {
                PyBuffer_Release(&view);
                PyErr_SetString(PyExc_TypeError, "pool must be a sluice._ipc_ext.ShmSlabPool");
                return NULL;
            }
            if (view.len != (Py_ssize_t)sizeof(slc_ipc_buf_desc_t)) {
                PyBuffer_Release(&view);
                PyErr_Format(
                    PyExc_ValueError,
                    "slab descriptor payload must be exactly %zu bytes",
                    sizeof(slc_ipc_buf_desc_t));
                return NULL;
            }
            PySluiceShmSlabPool *sp = (PySluiceShmSlabPool *)pool_obj;
            if (sp->ctrl == NULL) {
                PyBuffer_Release(&view);
                return ipc_set_closed_err(st, "ShmSlabPool is closed");
            }
            memcpy(&slab_desc, view.buf, sizeof(slc_ipc_buf_desc_t));
            if (slab_desc.pool_id != sp->ctrl->pool_id || slab_desc.generation == 0u) {
                PyBuffer_Release(&view);
                PyErr_SetString(PyExc_ValueError, "invalid ShmBufDesc for given ShmSlabPool");
                return NULL;
            }
            slab_ctrl = sp->ctrl;
            use_slab = true;
            data_ptr = &slab_desc;
            data_len = (uint32_t)sizeof(slc_ipc_buf_desc_t);
        } else {
            if (view.len < 0 || (uint64_t)view.len > (uint64_t)UINT32_MAX) {
                PyBuffer_Release(&view);
                PyErr_SetString(PyExc_ValueError, "payload length out of uint32 range");
                return NULL;
            }
            data_ptr = view.buf;
            data_len = (uint32_t)view.len;
        }
    }

    if (use_slab) {
        if (!ipc_guard_enter(&slab_ctrl->guard)) {
            if (pinned_sb != NULL) {
                ipc_view_release_export(&pinned_sb->view_state);
            }
            if (has_view) {
                PyBuffer_Release(&view);
            }
            return ipc_set_closed_err(st, "ShmSlabPool is closed");
        }
    }

    uint32_t delivered_count = 0u;
    uint32_t dropped_busy_count = 0u;
    uint32_t closed_count = 0u;
    uint64_t delivered_mask = UINT64_C(0);
    uint64_t dropped_busy_mask = UINT64_C(0);
    slc_err_t err_rc = SLC_OK;
    const char *err_ctx = "slc_ipc_ring_try_reserve";

    Py_BEGIN_CRITICAL_SECTION(self);
    if (atomic_load_explicit(&self->closed, memory_order_acquire)) {
        err_rc = SLC_ERR_ENGINE_CLOSING;
        err_ctx = "ShmBroadcastHub";
    } else {
        const uint64_t live =
            atomic_load_explicit(&self->active_mask, memory_order_acquire) &
            ~atomic_load_explicit(&self->dead_mask, memory_order_acquire);
        if (live == UINT64_C(0)) {
            err_rc = SLC_ERR_ENGINE_CLOSING;
            err_ctx = "ShmBroadcastHub";
        } else if (!all_or_nothing) {
            const uint32_t n = self->subscriber_count;
            for (uint32_t idx = 0u; idx < n; ++idx) {
                const uint64_t bit = UINT64_C(1) << (unsigned)idx;
                if ((live & bit) == UINT64_C(0)) {
                    continue;
                }
                PySluiceShmRing *ring = self->subscribers[idx];
                if (ring == NULL || ring->ctrl == NULL) {
                    ++closed_count;
                    continue;
                }
                py_ipc_ring_ctrl_t *ctrl = ring->ctrl;
                if (!ipc_guard_enter(&ctrl->guard)) {
                    ++closed_count;
                    continue;
                }
                slc_ipc_reservation_t res;
                memset(&res, 0, sizeof(res));
                slc_err_t rc = slc_ipc_ring_try_reserve(
                    ctrl->ring, data_len, (uint32_t)user_flags, &res);
                if (rc != SLC_OK) {
                    ipc_guard_leave(&ctrl->guard);
                    if (rc == SLC_ERR_BUSY) {
                        ++dropped_busy_count;
                        dropped_busy_mask |= bit;
                        continue;
                    }
                    if (rc == SLC_ERR_ENGINE_CLOSING) {
                        ++closed_count;
                        continue;
                    }
                    err_rc = rc;
                    err_ctx = "slc_ipc_ring_try_reserve";
                    break;
                }
                if (use_slab) {
                    slc_err_t ret_rc = slc_ipc_slab_retain(slab_ctrl->slab, &slab_desc);
                    if (ret_rc != SLC_OK) {
                        ipc_guard_leave(&ctrl->guard);
                        err_rc = ret_rc;
                        err_ctx = "slc_ipc_slab_retain";
                        break;
                    }
                }
                if (data_len > 0u) {
                    memcpy(res.payload, data_ptr, (size_t)data_len);
                }
                slc_err_t cm_rc = slc_ipc_ring_commit(ctrl->ring, &res);
                ipc_guard_leave(&ctrl->guard);
                if (cm_rc != SLC_OK) {
                    if (use_slab) {
                        (void)slc_ipc_slab_release(slab_ctrl->slab, &slab_desc);
                    }
                    err_rc = cm_rc;
                    err_ctx = "slc_ipc_ring_commit";
                    break;
                }
                ++delivered_count;
                delivered_mask |= bit;
            }
        } else {
            /* all_or_nothing:
             * Phase 1: enter guards & stack-stage reservations for every live subscriber. */
            slc_ipc_reservation_t staged[IPC_BROADCAST_MAX_SUBSCRIBERS];
            py_ipc_ring_ctrl_t *staged_ctrls[IPC_BROADCAST_MAX_SUBSCRIBERS];
            uint32_t staged_indices[IPC_BROADCAST_MAX_SUBSCRIBERS];
            uint32_t staged_count = 0u;
            const uint32_t n = self->subscriber_count;

            for (uint32_t idx = 0u; idx < n; ++idx) {
                const uint64_t bit = UINT64_C(1) << (unsigned)idx;
                if ((live & bit) == UINT64_C(0)) {
                    continue;
                }
                PySluiceShmRing *ring = self->subscribers[idx];
                if (ring == NULL || ring->ctrl == NULL) {
                    err_rc = SLC_ERR_ENGINE_CLOSING;
                    err_ctx = "ShmRing";
                    break;
                }
                py_ipc_ring_ctrl_t *ctrl = ring->ctrl;
                if (!ipc_guard_enter(&ctrl->guard)) {
                    err_rc = SLC_ERR_ENGINE_CLOSING;
                    err_ctx = "ShmRing";
                    break;
                }
                slc_ipc_reservation_t res;
                memset(&res, 0, sizeof(res));
                slc_err_t rc = slc_ipc_ring_try_reserve(
                    ctrl->ring, data_len, (uint32_t)user_flags, &res);
                if (rc != SLC_OK) {
                    ipc_guard_leave(&ctrl->guard);
                    err_rc = rc;
                    err_ctx = "slc_ipc_ring_try_reserve";
                    break;
                }
                staged[staged_count] = res;
                staged_ctrls[staged_count] = ctrl;
                staged_indices[staged_count] = idx;
                ++staged_count;
            }

            /* Phase 2: retain slab slot for every staged subscriber (with full rollback). */
            if (err_rc == SLC_OK && use_slab) {
                for (uint32_t j = 0u; j < staged_count; ++j) {
                    slc_err_t ret_rc = slc_ipc_slab_retain(slab_ctrl->slab, &slab_desc);
                    if (ret_rc != SLC_OK) {
                        for (uint32_t k = 0u; k < j; ++k) {
                            (void)slc_ipc_slab_release(slab_ctrl->slab, &slab_desc);
                        }
                        err_rc = ret_rc;
                        err_ctx = "slc_ipc_slab_retain";
                        break;
                    }
                }
            }

            /* Phase 3: copy payload and commit every staged reservation (or leave guards on error). */
            if (err_rc == SLC_OK) {
                for (uint32_t j = 0u; j < staged_count; ++j) {
                    if (data_len > 0u) {
                        memcpy(staged[j].payload, data_ptr, (size_t)data_len);
                    }
                    (void)slc_ipc_ring_commit(staged_ctrls[j]->ring, &staged[j]);
                    ipc_guard_leave(&staged_ctrls[j]->guard);
                    ++delivered_count;
                    delivered_mask |= (UINT64_C(1) << (unsigned)staged_indices[j]);
                }
            } else {
                for (uint32_t j = 0u; j < staged_count; ++j) {
                    ipc_guard_leave(&staged_ctrls[j]->guard);
                }
            }
        }
    }
    Py_END_CRITICAL_SECTION();

    if (use_slab) {
        ipc_guard_leave(&slab_ctrl->guard);
    }
    if (pinned_sb != NULL) {
        ipc_view_release_export(&pinned_sb->view_state);
    }
    if (has_view) {
        PyBuffer_Release(&view);
    }

    if (err_rc != SLC_OK) {
        return ipc_set_err(st, err_rc, err_ctx);
    }

    PyObject *d = PyDict_New();
    if (d == NULL) {
        return NULL;
    }
    if (hub_dict_set_u64(d, "delivered_count", delivered_count) < 0 ||
        hub_dict_set_u64(d, "dropped_busy_count", dropped_busy_count) < 0 ||
        hub_dict_set_u64(d, "closed_count", closed_count) < 0 ||
        hub_dict_set_u64(d, "delivered_mask", delivered_mask) < 0 ||
        hub_dict_set_u64(d, "dropped_busy_mask", dropped_busy_mask) < 0) {
        Py_DECREF(d);
        return NULL;
    }
    return d;
}

static PyObject *hub_close(PySluiceShmBroadcastHub *self, PyObject *Py_UNUSED(ignored)) {
    if (atomic_exchange_explicit(&self->closed, true, memory_order_acq_rel)) {
        Py_RETURN_NONE;
    }
    (void)hub_clear(self);
    Py_RETURN_NONE;
}

static PyObject *hub_enter(PySluiceShmBroadcastHub *self, PyObject *Py_UNUSED(ignored)) {
    return Py_NewRef((PyObject *)self);
}

static PyObject *hub_exit(PySluiceShmBroadcastHub *self, PyObject *Py_UNUSED(args)) {
    return hub_close(self, NULL);
}

static PyObject *hub_get_subscriber_count(
    PySluiceShmBroadcastHub *self, void *Py_UNUSED(closure)) {
    return PyLong_FromUnsignedLong(self->subscriber_count);
}

static PyObject *hub_get_active_mask(
    PySluiceShmBroadcastHub *self, void *Py_UNUSED(closure)) {
    return PyLong_FromUnsignedLongLong(
        atomic_load_explicit(&self->active_mask, memory_order_acquire));
}

static PyObject *hub_get_dead_mask(
    PySluiceShmBroadcastHub *self, void *Py_UNUSED(closure)) {
    return PyLong_FromUnsignedLongLong(
        atomic_load_explicit(&self->dead_mask, memory_order_acquire));
}

static PyObject *hub_get_closed(
    PySluiceShmBroadcastHub *self, void *Py_UNUSED(closure)) {
    return PyBool_FromLong(atomic_load_explicit(&self->closed, memory_order_acquire) ? 1 : 0);
}

static PyGetSetDef hub_getset[] = {
    {"subscriber_count", (getter)hub_get_subscriber_count, NULL,
     "Configured maximum number of subscribers (1..64)", NULL},
    {"active_mask", (getter)hub_get_active_mask, NULL,
     "Bitmask of attached subscribers", NULL},
    {"dead_mask", (getter)hub_get_dead_mask, NULL,
     "Bitmask of subscribers marked dead", NULL},
    {"closed", (getter)hub_get_closed, NULL,
     "True if ShmBroadcastHub has been closed", NULL},
    {NULL, NULL, NULL, NULL, NULL}
};

static PyMethodDef hub_methods[] = {
    {"attach_subscriber", IPC_PY_CFUNC(hub_attach_subscriber), METH_VARARGS | METH_KEYWORDS,
     "Attach a ShmRing to subscriber slot idx"},
    {"detach_subscriber", IPC_PY_CFUNC(hub_detach_subscriber), METH_VARARGS | METH_KEYWORDS,
     "Detach subscriber slot idx"},
    {"subscriber", IPC_PY_CFUNC(hub_subscriber), METH_VARARGS | METH_KEYWORDS,
     "Return attached ShmRing at idx or None"},
    {"mark_subscriber_dead", IPC_PY_CFUNC(hub_mark_subscriber_dead), METH_VARARGS | METH_KEYWORDS,
     "Mark subscriber idx dead and propagate mark_peer_dead(dead_role) to its ShmRing"},
    {"recover_subscriber", IPC_PY_CFUNC(hub_recover_subscriber), METH_VARARGS | METH_KEYWORDS,
     "Reset subscriber ring epoch and clear dead bit for subscriber idx"},
    {"broadcast", IPC_PY_CFUNC(hub_broadcast), METH_VARARGS | METH_KEYWORDS,
     "Fan-out broadcast a bytes/buffer payload or SlabBuffer to all live subscribers"},
    {"close", IPC_PY_CFUNC(hub_close), METH_NOARGS, "Detach all subscribers and close hub"},
    {"__enter__", IPC_PY_CFUNC(hub_enter), METH_NOARGS, "Enter context manager"},
    {"__exit__", IPC_PY_CFUNC(hub_exit), METH_VARARGS, "Exit context manager"},
    {NULL, NULL, 0, NULL}
};

static PyType_Slot hub_slots[] = {
    {Py_tp_doc, (void *)"Pure C11 1..64 ShmRing fan-out broadcast hub (zero-ABI, free-threaded safe)"},
    {Py_tp_new, (void *)(uintptr_t)hub_new},
    {Py_tp_init, (void *)(uintptr_t)hub_init},
    {Py_tp_dealloc, (void *)(uintptr_t)hub_dealloc},
    {Py_tp_traverse, (void *)(uintptr_t)hub_traverse},
    {Py_tp_clear, (void *)(uintptr_t)hub_clear},
    {Py_tp_getset, hub_getset},
    {Py_tp_methods, hub_methods},
    {0, NULL}
};

static PyType_Spec broadcast_hub_spec = {
    .name = "sluice._ipc_ext.ShmBroadcastHub",
    .basicsize = sizeof(PySluiceShmBroadcastHub),
    .itemsize = 0,
    .flags = IPC_PY_BASE_TPFLAGS,
    .slots = hub_slots,
};

/* --------------------------------------------------------------------------
 * Module-Level Functions & PEP 489 Multi-Phase Init
 * -------------------------------------------------------------------------- */
static PyObject *ipc_mod_abi_version(PyObject *Py_UNUSED(self), PyObject *Py_UNUSED(ignored)) {
    return PyLong_FromUnsignedLong(slc_ipc_abi_version());
}

static PyObject *ipc_mod_required_bytes(PyObject *Py_UNUSED(self), PyObject *args) {
    unsigned long long data_capacity = 0ULL;
    if (!PyArg_ParseTuple(args, "K:required_bytes", &data_capacity)) {
        return NULL;
    }
    return PyLong_FromUnsignedLongLong(slc_ipc_required_bytes((uint64_t)data_capacity));
}

static PyObject *slab_mod_required_bytes(PyObject *Py_UNUSED(self), PyObject *args) {
    unsigned int slot_bytes = 0u;
    unsigned int slot_count = 0u;
    if (!PyArg_ParseTuple(args, "II:slab_required_bytes", &slot_bytes, &slot_count)) {
        return NULL;
    }
    return PyLong_FromUnsignedLongLong(
        slc_ipc_slab_required_bytes((uint32_t)slot_bytes, (uint32_t)slot_count));
}

static PyMethodDef ipc_module_methods[] = {
    {"abi_version", ipc_mod_abi_version, METH_NOARGS, "Return linked libsluice_ipc ABI version"},
    {"required_bytes", ipc_mod_required_bytes, METH_VARARGS,
     "Return total shared-memory bytes required for `data_capacity`"},
    {"slab_required_bytes", slab_mod_required_bytes, METH_VARARGS,
     "Return total shared-memory bytes required for ShmSlabPool(slot_bytes, slot_count)"},
    {NULL, NULL, 0, NULL}
};

static int ipc_add_type(
    PyObject *mod, PyTypeObject **slot, PyType_Spec *spec, const char *attr_name) {
    PyObject *tp = PyType_FromModuleAndSpec(mod, spec, NULL);
    if (tp == NULL) {
        return -1;
    }
    *slot = (PyTypeObject *)tp;
    if (PyModule_AddObjectRef(mod, attr_name, tp) < 0) {
        return -1;
    }
    return 0;
}

static PyObject *ipc_import_exc(PyObject *core_mod, const char *name, PyObject *fallback) {
    if (core_mod != NULL) {
        PyObject *attr = PyObject_GetAttrString(core_mod, name);
        if (attr != NULL) {
            return attr;
        }
        PyErr_Clear();
    }
    return Py_NewRef(fallback);
}

static int ipc_mod_exec(PyObject *mod) {
    ipc_mod_state_t *st = (ipc_mod_state_t *)PyModule_GetState(mod);
    if (st == NULL) {
        return -1;
    }

    PyObject *core_mod = PyImport_ImportModule("sluice._sluice_ext");
    if (core_mod == NULL) {
        PyErr_Clear();
    }
    st->err_base = ipc_import_exc(core_mod, "SluiceError", PyExc_RuntimeError);
    st->err_busy = ipc_import_exc(core_mod, "SluiceBusyError", st->err_base);
    st->err_cancelled = ipc_import_exc(core_mod, "SluiceCancelledError", st->err_base);
    st->err_timeout = ipc_import_exc(core_mod, "SluiceTimeoutError", st->err_base);
    st->err_over_budget = ipc_import_exc(core_mod, "SluiceOverBudgetError", st->err_base);
    st->err_engine_closing = ipc_import_exc(core_mod, "SluiceEngineClosingError", st->err_base);
    st->err_overloaded = ipc_import_exc(core_mod, "SluiceOverloadedError", st->err_base);
    st->err_deadline = ipc_import_exc(core_mod, "SluiceDeadlineExceededError", st->err_base);
    st->err_fork_poisoned = ipc_import_exc(core_mod, "SluiceForkPoisonedError", st->err_base);
    st->err_would_deadlock = ipc_import_exc(core_mod, "SluiceWouldDeadlockError", st->err_base);
    Py_XDECREF(core_mod);

    if (ipc_add_type(mod, &st->region_type, &region_spec, "ShmRegion") < 0 ||
        ipc_add_type(mod, &st->ring_type, &ring_spec, "ShmRing") < 0 ||
        ipc_add_type(mod, &st->reservation_type, &reservation_spec, "Reservation") < 0 ||
        ipc_add_type(mod, &st->frame_view_type, &frame_view_spec, "FrameView") < 0 ||
        ipc_add_type(mod, &st->slab_pool_type, &slab_pool_spec, "ShmSlabPool") < 0 ||
        ipc_add_type(mod, &st->slab_buf_type, &slab_buf_spec, "SlabBuffer") < 0 ||
        ipc_add_type(mod, &st->slab_tensor_view_type, &slab_tensor_view_spec, "SlabTensorView") < 0 ||
        ipc_add_type(mod, &st->sharded_channel_type, &sharded_spec, "ShmShardedChannel") < 0 ||
        ipc_add_type(mod, &st->broadcast_hub_type, &broadcast_hub_spec, "ShmBroadcastHub") < 0) {
        return -1;
    }

    if (PyModule_AddIntConstant(mod, "ROLE_PRODUCER", (long)SLC_IPC_ROLE_PRODUCER) < 0 ||
        PyModule_AddIntConstant(mod, "ROLE_CONSUMER", (long)SLC_IPC_ROLE_CONSUMER) < 0 ||
        PyModule_AddIntConstant(mod, "SHM_CREATE_EXCL", (long)SLC_IPC_SHM_CREATE_EXCL) < 0 ||
        PyModule_AddIntConstant(mod, "SHM_CREATE_OR_OPEN", (long)SLC_IPC_SHM_CREATE_OR_OPEN) < 0 ||
        PyModule_AddIntConstant(mod, "SHM_OPEN_EXISTING", (long)SLC_IPC_SHM_OPEN_EXISTING) < 0 ||
        /* Header read-only initialized bit (not passed to ShmRing.init config flags). */
        PyModule_AddIntConstant(mod, "FLAG_INITIALIZED", 1L << 0) < 0 ||
        PyModule_AddIntConstant(mod, "FLAG_SHARED_FUTEX", (long)SLC_IPC_FLAG_SHARED_FUTEX) < 0 ||
        PyModule_AddIntConstant(mod, "FLAG_PEER_LIVENESS", (long)SLC_IPC_FLAG_PEER_LIVENESS) < 0 ||
        PyModule_AddIntConstant(mod, "FLAG_EVENTFD_WAKE", (long)SLC_IPC_FLAG_EVENTFD_WAKE) < 0 ||
        PyModule_AddIntConstant(mod, "FLAG_URING_FUTEX", (long)SLC_IPC_FLAG_URING_FUTEX) < 0 ||
        PyModule_AddIntConstant(mod, "BUF_FLAG_READONLY", (long)SLC_IPC_BUF_FLAG_READONLY) < 0 ||
        PyModule_AddIntConstant(mod, "BUF_FLAG_DLPACK_TENSOR", (long)SLC_IPC_BUF_FLAG_DLPACK_TENSOR) < 0 ||
        PyModule_AddIntConstant(mod, "BUF_FLAG_ARROW_IPC", (long)SLC_IPC_BUF_FLAG_ARROW_IPC) < 0 ||
        PyModule_AddIntConstant(mod, "BUF_DESC_BYTES", (long)sizeof(slc_ipc_buf_desc_t)) < 0 ||
        PyModule_AddIntConstant(mod, "LIVENESS_PRODUCER_REGISTERED", (long)SLC_IPC_LIVENESS_PRODUCER_REGISTERED) < 0 ||
        PyModule_AddIntConstant(mod, "LIVENESS_CONSUMER_REGISTERED", (long)SLC_IPC_LIVENESS_CONSUMER_REGISTERED) < 0 ||
        PyModule_AddIntConstant(mod, "LIVENESS_PRODUCER_DEAD", (long)SLC_IPC_LIVENESS_PRODUCER_DEAD) < 0 ||
        PyModule_AddIntConstant(mod, "LIVENESS_CONSUMER_DEAD", (long)SLC_IPC_LIVENESS_CONSUMER_DEAD) < 0) {
        return -1;
    }
    return 0;
}

static int ipc_mod_traverse(PyObject *mod, visitproc visit, void *arg) {
    ipc_mod_state_t *st = (ipc_mod_state_t *)PyModule_GetState(mod);
    if (st == NULL) {
        return 0;
    }
    Py_VISIT(st->region_type);
    Py_VISIT(st->ring_type);
    Py_VISIT(st->reservation_type);
    Py_VISIT(st->frame_view_type);
    Py_VISIT(st->slab_pool_type);
    Py_VISIT(st->slab_buf_type);
    Py_VISIT(st->slab_tensor_view_type);
    Py_VISIT(st->sharded_channel_type);
    Py_VISIT(st->broadcast_hub_type);
    Py_VISIT(st->err_base);
    Py_VISIT(st->err_busy);
    Py_VISIT(st->err_cancelled);
    Py_VISIT(st->err_timeout);
    Py_VISIT(st->err_over_budget);
    Py_VISIT(st->err_engine_closing);
    Py_VISIT(st->err_overloaded);
    Py_VISIT(st->err_deadline);
    Py_VISIT(st->err_fork_poisoned);
    Py_VISIT(st->err_would_deadlock);
    return 0;
}

static int ipc_mod_clear(PyObject *mod) {
    ipc_mod_state_t *st = (ipc_mod_state_t *)PyModule_GetState(mod);
    if (st == NULL) {
        return 0;
    }
    Py_CLEAR(st->region_type);
    Py_CLEAR(st->ring_type);
    Py_CLEAR(st->reservation_type);
    Py_CLEAR(st->frame_view_type);
    Py_CLEAR(st->slab_pool_type);
    Py_CLEAR(st->slab_buf_type);
    Py_CLEAR(st->slab_tensor_view_type);
    Py_CLEAR(st->sharded_channel_type);
    Py_CLEAR(st->broadcast_hub_type);
    Py_CLEAR(st->err_base);
    Py_CLEAR(st->err_busy);
    Py_CLEAR(st->err_cancelled);
    Py_CLEAR(st->err_timeout);
    Py_CLEAR(st->err_over_budget);
    Py_CLEAR(st->err_engine_closing);
    Py_CLEAR(st->err_overloaded);
    Py_CLEAR(st->err_deadline);
    Py_CLEAR(st->err_fork_poisoned);
    Py_CLEAR(st->err_would_deadlock);
    return 0;
}

static void ipc_mod_free(void *mod) {
    (void)ipc_mod_clear((PyObject *)mod);
}

static PyModuleDef_Slot ipc_mod_slots[] = {
    {Py_mod_exec, (void *)(uintptr_t)ipc_mod_exec},
#ifdef Py_mod_multiple_interpreters
    {Py_mod_multiple_interpreters, Py_MOD_PER_INTERPRETER_GIL_SUPPORTED},
#endif
#ifdef Py_mod_gil
    {Py_mod_gil, Py_MOD_GIL_NOT_USED},
#endif
    {0, NULL}
};

static struct PyModuleDef ipc_module_def = {
    .m_base = PyModuleDef_HEAD_INIT,
    .m_name = "sluice._ipc_ext",
    .m_doc = "Zero-dependency pure C11 CPython C-API extension for libsluice_ipc.",
    .m_size = sizeof(ipc_mod_state_t),
    .m_methods = ipc_module_methods,
    .m_slots = ipc_mod_slots,
    .m_traverse = ipc_mod_traverse,
    .m_clear = ipc_mod_clear,
    .m_free = ipc_mod_free,
};

PyMODINIT_FUNC PyInit__ipc_ext(void) {
    return PyModuleDef_Init(&ipc_module_def);
}

#if defined(SLUICE_PYTHON_ABI3T) && defined(PyMODEXPORT_FUNC) && defined(Py_mod_name)
/* PEP 793 + PEP 803 unified abi3t export entry point (Python >= 3.15). */
static PyModuleDef_Slot ipc_mod_export_slots[] = {
    {Py_mod_name, (void *)"sluice._ipc_ext"},
    {Py_mod_doc, (void *)"Zero-dependency pure C11 CPython C-API extension for libsluice_ipc."},
    {Py_mod_state_size, (void *)(uintptr_t)sizeof(ipc_mod_state_t)},
    {Py_mod_methods, (void *)ipc_module_methods},
    {Py_mod_state_traverse, (void *)(uintptr_t)ipc_mod_traverse},
    {Py_mod_state_clear, (void *)(uintptr_t)ipc_mod_clear},
    {Py_mod_state_free, (void *)(uintptr_t)ipc_mod_free},
    {Py_mod_exec, (void *)(uintptr_t)ipc_mod_exec},
#ifdef Py_mod_multiple_interpreters
    {Py_mod_multiple_interpreters, Py_MOD_PER_INTERPRETER_GIL_SUPPORTED},
#endif
#ifdef Py_mod_gil
    {Py_mod_gil, Py_MOD_GIL_NOT_USED},
#endif
    {0, NULL}
};

PyMODEXPORT_FUNC PyModExport__ipc_ext(void) {
    return ipc_mod_export_slots;
}
#endif
