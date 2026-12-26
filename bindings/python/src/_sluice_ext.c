#include "_sluice_internal.h"
#include "_sluice_capi_bridge.h"

#include <stdio.h>
#include <stdlib.h>

_Static_assert(sizeof(slc_trace_event_t) == 64, "slc_trace_event_t must be 64 bytes");

/* --------------------------------------------------------------------------
 * Shared helpers
 * -------------------------------------------------------------------------- */
sluice_mod_state_t *slc_py_state_from_obj(PyObject *obj) {
    return (sluice_mod_state_t *)PyType_GetModuleState(Py_TYPE(obj));
}

static PyObject *slc_py_err_cls(sluice_mod_state_t *st, slc_err_t code) {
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

PyObject *slc_py_err_obj(sluice_mod_state_t *st, slc_err_t code, const char *ctx) {
    PyObject *cls = slc_py_err_cls(st, code);
    const char *name = slc_err_str(code);
    PyObject *msg = NULL;
    PyObject *exc = NULL;
    PyObject *code_obj = NULL;

    if (ctx != NULL && ctx[0] != '\0') {
        msg = PyUnicode_FromFormat("%s: %s (%d)", ctx, name ? name : "SLC_ERR", (int)code);
    } else {
        msg = PyUnicode_FromFormat("%s (%d)", name ? name : "SLC_ERR", (int)code);
    }
    if (msg == NULL) {
        return NULL;
    }

    exc = PyObject_CallFunctionObjArgs(cls, msg, NULL);
    Py_DECREF(msg);
    if (exc == NULL) {
        return NULL;
    }

    code_obj = PyLong_FromLong((long)code);
    if (code_obj == NULL) {
        Py_DECREF(exc);
        return NULL;
    }
    if (PyObject_SetAttrString(exc, "code", code_obj) < 0) {
        Py_DECREF(code_obj);
        Py_DECREF(exc);
        return NULL;
    }
    Py_DECREF(code_obj);
    return exc;
}

PyObject *slc_py_set_err(sluice_mod_state_t *st, slc_err_t code, const char *ctx) {
    PyObject *exc = slc_py_err_obj(st, code, ctx);
    if (exc != NULL) {
        PyErr_SetObject((PyObject *)Py_TYPE(exc), exc);
        Py_DECREF(exc);
    }
    return NULL;
}

PyObject *slc_py_set_closed_err(sluice_mod_state_t *st, const char *what) {
    return slc_py_set_err(st, SLC_ERR_ENGINE_CLOSING, what);
}

void slc_py_sleep_ms(uint32_t ms) {
#if defined(_WIN32)
    Sleep((DWORD)ms);
#else
    struct timespec ts;
    ts.tv_sec = (time_t)(ms / 1000u);
    ts.tv_nsec = (long)((ms % 1000u) * 1000000u);
    while (nanosleep(&ts, &ts) == -1 && errno == EINTR) {
    }
#endif
}

static int dict_set_u64(PyObject *d, const char *k, uint64_t v) {
    PyObject *o = PyLong_FromUnsignedLongLong(v);
    if (o == NULL) {
        return -1;
    }
    int rc = PyDict_SetItemString(d, k, o);
    Py_DECREF(o);
    return rc;
}

static int dict_set_i64(PyObject *d, const char *k, int64_t v) {
    PyObject *o = PyLong_FromLongLong(v);
    if (o == NULL) {
        return -1;
    }
    int rc = PyDict_SetItemString(d, k, o);
    Py_DECREF(o);
    return rc;
}

PyObject *slc_py_latency_hist_to_dict(const slc_latency_hist_t *h) {
    PyObject *d = PyDict_New();
    PyObject *buckets = NULL;
    if (d == NULL) {
        return NULL;
    }
    if (dict_set_u64(d, "total_samples", h->total_samples) < 0 ||
        dict_set_u64(d, "sum_us", h->sum_us) < 0 ||
        dict_set_u64(d, "max_us", h->max_us) < 0) {
        Py_DECREF(d);
        return NULL;
    }
    buckets = PyList_New((Py_ssize_t)SLC_LATENCY_BUCKETS);
    if (buckets == NULL) {
        Py_DECREF(d);
        return NULL;
    }
    for (size_t i = 0; i < SLC_LATENCY_BUCKETS; ++i) {
        PyObject *v = PyLong_FromUnsignedLongLong(h->buckets[i]);
        if (v == NULL) {
            Py_DECREF(buckets);
            Py_DECREF(d);
            return NULL;
        }
        if (PyList_SetItem(buckets, (Py_ssize_t)i, v) < 0) {
            Py_DECREF(buckets);
            Py_DECREF(d);
            return NULL;
        }
    }
    if (PyDict_SetItemString(d, "buckets", buckets) < 0) {
        Py_DECREF(buckets);
        Py_DECREF(d);
        return NULL;
    }
    Py_DECREF(buckets);
    return d;
}

/* --------------------------------------------------------------------------
 * Engine control block & type
 * -------------------------------------------------------------------------- */
void py_engine_ctrl_release(py_engine_ctrl_t *c) {
    if (c == NULL) {
        return;
    }
    if (atomic_fetch_sub_explicit(&c->refcnt, 1u, memory_order_acq_rel) != 1u) {
        return;
    }
    if (c->engine != NULL) {
        slc_engine_t eng = c->engine;
        c->engine = NULL;
        Py_BEGIN_ALLOW_THREADS
        (void)slc_engine_request_close(eng);
        (void)slc_engine_destroy(eng, 5000u);
        Py_END_ALLOW_THREADS
        slc_py_guard_finish_closed(&c->guard);
    }
    PyMem_RawFree(c);
}

static int engine_traverse(PySluiceEngine *self, visitproc visit, void *arg) {
    Py_VISIT(Py_TYPE((PyObject *)self));
    return 0;
}

static int engine_clear(PySluiceEngine *Py_UNUSED(self)) {
    return 0;
}

static void engine_dealloc(PySluiceEngine *self) {
    PyObject_GC_UnTrack(self);
    PyObject *exc_t = NULL, *exc_v = NULL, *exc_tb = NULL;
    PyErr_Fetch(&exc_t, &exc_v, &exc_tb);
    py_engine_ctrl_t *ctrl = self->ctrl;
    self->ctrl = NULL;
    if (ctrl != NULL) {
        py_engine_ctrl_release(ctrl);
    }
    PyErr_Restore(exc_t, exc_v, exc_tb);
    PyTypeObject *tp = Py_TYPE((PyObject *)self);
    slc_py_type_free(tp, (PyObject *)self);
    Py_DECREF(tp);
}

static PyObject *engine_new(PyTypeObject *type, PyObject *Py_UNUSED(args), PyObject *Py_UNUSED(kwds)) {
    PySluiceEngine *self = (PySluiceEngine *)slc_py_type_alloc(type, 0);
    if (self != NULL) {
        self->ctrl = NULL;
        self->trace_enabled = 0u;
        self->latency_enabled = 0u;
    }
    return (PyObject *)self;
}

static int engine_init(PySluiceEngine *self, PyObject *args, PyObject *kwds) {
    static char *kwlist[] = {
        "compute_threads",
        "worker_stack_bytes",
        "fast_slow_weight_ratio",
        "aging_threshold_seq",
        "pin_cpu_ids",
        "trace_ring_capacity",
        "trace_init_mask",
        "enable_latency_hist",
        "trace_overwrite_oldest",
        NULL
    };
    unsigned int compute_threads = 0u;
    Py_ssize_t worker_stack_bytes = 0;
    unsigned int fast_slow_ratio = 3u;
    unsigned int aging_threshold = 64u;
    PyObject *pin_obj = Py_None;
    unsigned int trace_cap = 0u;
    unsigned int trace_mask = 0u;
    int enable_latency = 0;
    int trace_overwrite = 0;

    sluice_mod_state_t *st = slc_py_state_from_obj((PyObject *)self);
    if (self->ctrl != NULL) {
        PyErr_SetString(PyExc_RuntimeError, "Engine is already initialized");
        return -1;
    }

    if (!PyArg_ParseTupleAndKeywords(
            args, kwds, "|InIIOIIpp:Engine", kwlist,
            &compute_threads,
            &worker_stack_bytes,
            &fast_slow_ratio,
            &aging_threshold,
            &pin_obj,
            &trace_cap,
            &trace_mask,
            &enable_latency,
            &trace_overwrite)) {
        return -1;
    }
    if (worker_stack_bytes < 0) {
        PyErr_SetString(PyExc_ValueError, "worker_stack_bytes must be >= 0");
        return -1;
    }

    int32_t *pins = NULL;
    uint32_t pin_count = 0u;
    if (pin_obj != Py_None) {
#if defined(Py_LIMITED_API) || defined(SLUICE_PYTHON_ABI3T)
        PyObject *seq = PySequence_Tuple(pin_obj);
        if (seq == NULL) {
            return -1;
        }
        Py_ssize_t n = PyTuple_Size(seq);
        if (n < 0) {
            Py_DECREF(seq);
            return -1;
        }
#else
        PyObject *seq = PySequence_Fast(pin_obj, "pin_cpu_ids must be a sequence of ints");
        if (seq == NULL) {
            return -1;
        }
        Py_ssize_t n = PySequence_Fast_GET_SIZE(seq);
#endif
        if (n > 0) {
            if ((uint64_t)n > UINT32_MAX) {
                Py_DECREF(seq);
                PyErr_SetString(PyExc_ValueError, "pin_cpu_ids too long");
                return -1;
            }
            pins = (int32_t *)PyMem_Malloc((size_t)n * sizeof(int32_t));
            if (pins == NULL) {
                Py_DECREF(seq);
                PyErr_NoMemory();
                return -1;
            }
            for (Py_ssize_t i = 0; i < n; ++i) {
#if defined(Py_LIMITED_API) || defined(SLUICE_PYTHON_ABI3T)
                PyObject *item = PyTuple_GetItem(seq, i);
                if (item == NULL) {
                    PyMem_Free(pins);
                    Py_DECREF(seq);
                    return -1;
                }
#else
                PyObject *item = PySequence_Fast_GET_ITEM(seq, i);
#endif
                long v = PyLong_AsLong(item);
                if (v == -1 && PyErr_Occurred()) {
                    PyMem_Free(pins);
                    Py_DECREF(seq);
                    return -1;
                }
                if (v < INT32_MIN || v > INT32_MAX) {
                    PyMem_Free(pins);
                    Py_DECREF(seq);
                    PyErr_SetString(PyExc_ValueError, "pin_cpu_ids entry out of int32 range");
                    return -1;
                }
                pins[i] = (int32_t)v;
            }
            pin_count = (uint32_t)n;
        }
        Py_DECREF(seq);
    }

    py_engine_ctrl_t *ctrl = (py_engine_ctrl_t *)PyMem_RawCalloc(1u, sizeof(py_engine_ctrl_t));
    if (ctrl == NULL) {
        if (pins != NULL) PyMem_Free(pins);
        PyErr_NoMemory();
        return -1;
    }
    atomic_init(&ctrl->refcnt, 1u);
    slc_py_guard_init(&ctrl->guard);
    ctrl->engine = NULL;

    slc_engine_options_t opts;
    slc_err_t rc = slc_engine_options_init(&opts, sizeof(opts));
    if (rc != SLC_OK) {
        PyMem_RawFree(ctrl);
        if (pins != NULL) PyMem_Free(pins);
        slc_py_set_err(st, rc, "slc_engine_options_init");
        return -1;
    }
    opts.compute_threads = compute_threads;
    opts.worker_stack_bytes = (size_t)worker_stack_bytes;
    opts.fast_slow_weight_ratio = fast_slow_ratio;
    opts.aging_threshold_seq = aging_threshold;
    opts.pin_cpu_ids = pins;
    opts.pin_cpu_count = pin_count;
    opts.trace_ring_capacity = trace_cap;
    opts.trace_init_mask = trace_mask;
    opts.flags = (enable_latency ? SLC_FLAG_LATENCY_HIST : 0u) |
                 (trace_overwrite ? SLC_FLAG_TRACE_OVERWRITE_OLDEST : 0u);

    slc_engine_t eng = NULL;
    Py_BEGIN_ALLOW_THREADS
    rc = slc_engine_create(&opts, &eng);
    Py_END_ALLOW_THREADS

    if (pins != NULL) {
        PyMem_Free(pins);
    }
    if (rc != SLC_OK) {
        PyMem_RawFree(ctrl);
        slc_py_set_err(st, rc, "slc_engine_create");
        return -1;
    }

    ctrl->engine = eng;
    self->ctrl = ctrl;
    self->trace_enabled = (trace_cap > 0u) ? 1u : 0u;
    self->latency_enabled = enable_latency ? 1u : 0u;
    return 0;
}

static PyObject *engine_get_worker_count(PySluiceEngine *self, void *Py_UNUSED(closure)) {
    sluice_mod_state_t *st = slc_py_state_from_obj((PyObject *)self);
    py_engine_ctrl_t *ctrl = self->ctrl;
    if (ctrl == NULL || !slc_py_guard_enter(&ctrl->guard)) {
        return slc_py_set_closed_err(st, "Engine is closed");
    }
    uint32_t wc = slc_engine_worker_count(ctrl->engine);
    slc_py_guard_leave(&ctrl->guard);
    return PyLong_FromUnsignedLong(wc);
}

static PyObject *engine_get_closed(PySluiceEngine *self, void *Py_UNUSED(closure)) {
    py_engine_ctrl_t *ctrl = self->ctrl;
    return PyBool_FromLong((ctrl == NULL || slc_py_guard_is_closed(&ctrl->guard)) ? 1 : 0);
}

static PyObject *engine_request_close(PySluiceEngine *self, PyObject *Py_UNUSED(ignored)) {
    sluice_mod_state_t *st = slc_py_state_from_obj((PyObject *)self);
    py_engine_ctrl_t *ctrl = self->ctrl;
    if (ctrl == NULL || !slc_py_guard_enter(&ctrl->guard)) {
        Py_RETURN_NONE;
    }
    slc_err_t rc = slc_engine_request_close(ctrl->engine);
    slc_py_guard_leave(&ctrl->guard);
    if (rc != SLC_OK) {
        return slc_py_set_err(st, rc, "slc_engine_request_close");
    }
    Py_RETURN_NONE;
}

static PyObject *engine_close(PySluiceEngine *self, PyObject *args, PyObject *kwds) {
    static char *kwlist[] = {"timeout_ms", NULL};
    unsigned long long timeout_ms = 5000ULL;
    sluice_mod_state_t *st = slc_py_state_from_obj((PyObject *)self);

    if (!PyArg_ParseTupleAndKeywords(args, kwds, "|K:close", kwlist, &timeout_ms)) {
        return NULL;
    }

    py_engine_ctrl_t *ctrl = self->ctrl;
    if (ctrl == NULL || slc_py_guard_is_closed(&ctrl->guard)) {
        Py_RETURN_NONE;
    }

    /* Wake any blocked sync callers first so active_calls drains promptly. */
    if (slc_py_guard_enter(&ctrl->guard)) {
        slc_err_t req_rc = slc_engine_request_close(ctrl->engine);
        slc_py_guard_leave(&ctrl->guard);
        if (req_rc == SLC_ERR_FORK_POISONED) {
            if (slc_py_guard_try_begin_close(&ctrl->guard) == SLC_PY_CLOSE_BEGIN) {
                ctrl->engine = NULL;
                slc_py_guard_finish_closed(&ctrl->guard);
            }
            Py_RETURN_NONE;
        }
    }

    uint64_t start_ns = slc_monotonic_now_ns();
    uint64_t budget_ns = (uint64_t)timeout_ms * UINT64_C(1000000);
    for (;;) {
        slc_py_close_state_t cs = slc_py_guard_try_begin_close(&ctrl->guard);
        if (cs == SLC_PY_CLOSE_ALREADY_CLOSED) {
            Py_RETURN_NONE;
        }
        if (cs == SLC_PY_CLOSE_IN_PROGRESS) {
            return slc_py_set_err(st, SLC_ERR_BUSY, "Engine close already in progress");
        }
        if (cs == SLC_PY_CLOSE_BUSY_ACTIVE) {
            uint64_t elapsed_ns = slc_monotonic_now_ns() - start_ns;
            if (elapsed_ns >= budget_ns) {
                return slc_py_set_err(st, SLC_ERR_BUSY, "Engine close timed out waiting for active calls");
            }
            Py_BEGIN_ALLOW_THREADS
            slc_py_sleep_ms(1u);
            Py_END_ALLOW_THREADS
            continue;
        }
        break;
    }

    uint64_t elapsed_ns = slc_monotonic_now_ns() - start_ns;
    uint64_t remaining_ms = (elapsed_ns < budget_ns)
        ? ((budget_ns - elapsed_ns) / UINT64_C(1000000))
        : UINT64_C(0);

    slc_engine_t eng = ctrl->engine;
    slc_err_t rc;
    Py_BEGIN_ALLOW_THREADS
    rc = slc_engine_destroy(eng, remaining_ms);
    Py_END_ALLOW_THREADS

    if (rc == SLC_OK || rc == SLC_ERR_FORK_POISONED) {
        ctrl->engine = NULL;
        slc_py_guard_finish_closed(&ctrl->guard);
        Py_RETURN_NONE;
    }

    /* Engine still alive (e.g. SLC_ERR_BUSY due to open child handles). */
    slc_py_guard_abort_close(&ctrl->guard);
    return slc_py_set_err(st, rc, "slc_engine_destroy");
}

static PyObject *engine_enter(PySluiceEngine *self, PyObject *Py_UNUSED(ignored)) {
    return Py_NewRef((PyObject *)self);
}

static PyObject *engine_exit(PySluiceEngine *self, PyObject *Py_UNUSED(args)) {
    PyObject *empty_args = PyTuple_New(0);
    if (empty_args == NULL) {
        return NULL;
    }
    PyObject *res = engine_close(self, empty_args, NULL);
    Py_DECREF(empty_args);
    if (res == NULL) {
        return NULL;
    }
    Py_DECREF(res);
    Py_RETURN_NONE;
}

static PyObject *engine_stats(PySluiceEngine *self, PyObject *Py_UNUSED(ignored)) {
    sluice_mod_state_t *st = slc_py_state_from_obj((PyObject *)self);
    py_engine_ctrl_t *ctrl = self->ctrl;
    if (ctrl == NULL || !slc_py_guard_enter(&ctrl->guard)) {
        return slc_py_set_closed_err(st, "Engine is closed");
    }
    slc_engine_stats_t s;
    memset(&s, 0, sizeof(s));
    s.struct_size = (uint32_t)sizeof(s);
    s.abi_version = SLC_ENGINE_STATS_ABI_VERSION;
    slc_err_t rc = slc_engine_get_stats(ctrl->engine, &s);
    slc_py_guard_leave(&ctrl->guard);
    if (rc != SLC_OK) {
        return slc_py_set_err(st, rc, "slc_engine_get_stats");
    }

    PyObject *d = PyDict_New();
    if (d == NULL) {
        return NULL;
    }
    if (dict_set_u64(d, "worker_count", s.worker_count) < 0 ||
        dict_set_u64(d, "closing", s.closing) < 0 ||
        dict_set_u64(d, "active_tasks", s.active_tasks) < 0 ||
        dict_set_u64(d, "tracked_ops", s.tracked_ops) < 0 ||
        dict_set_u64(d, "queued_p0", s.queued_p0) < 0 ||
        dict_set_u64(d, "queued_p1_fast", s.queued_p1_fast) < 0 ||
        dict_set_u64(d, "queued_p1_slow", s.queued_p1_slow) < 0 ||
        dict_set_u64(d, "queued_p2_fast", s.queued_p2_fast) < 0 ||
        dict_set_u64(d, "queued_p2_slow", s.queued_p2_slow) < 0 ||
        dict_set_u64(d, "completed_tasks", s.completed_tasks) < 0) {
        Py_DECREF(d);
        return NULL;
    }
    return d;
}

static PyObject *engine_latency(PySluiceEngine *self, PyObject *Py_UNUSED(ignored)) {
    sluice_mod_state_t *st = slc_py_state_from_obj((PyObject *)self);
    py_engine_ctrl_t *ctrl = self->ctrl;
    if (ctrl == NULL || !slc_py_guard_enter(&ctrl->guard)) {
        return slc_py_set_closed_err(st, "Engine is closed");
    }
    slc_latency_hist_t qhist, ehist;
    memset(&qhist, 0, sizeof(qhist));
    memset(&ehist, 0, sizeof(ehist));
    qhist.struct_size = (uint32_t)sizeof(qhist);
    qhist.abi_version = SLC_LATENCY_HIST_ABI_VERSION;
    ehist.struct_size = (uint32_t)sizeof(ehist);
    ehist.abi_version = SLC_LATENCY_HIST_ABI_VERSION;
    slc_err_t rc = slc_engine_get_latency(ctrl->engine, &qhist, &ehist);
    slc_py_guard_leave(&ctrl->guard);
    if (rc != SLC_OK) {
        return slc_py_set_err(st, rc, "slc_engine_get_latency");
    }

    PyObject *qd = slc_py_latency_hist_to_dict(&qhist);
    if (qd == NULL) {
        return NULL;
    }
    PyObject *ed = slc_py_latency_hist_to_dict(&ehist);
    if (ed == NULL) {
        Py_DECREF(qd);
        return NULL;
    }
    PyObject *tup = PyTuple_Pack(2, qd, ed);
    Py_DECREF(qd);
    Py_DECREF(ed);
    return tup;
}

static PyObject *engine_set_trace_mask(PySluiceEngine *self, PyObject *args) {
    unsigned int mask = 0u;
    sluice_mod_state_t *st = slc_py_state_from_obj((PyObject *)self);
    if (!PyArg_ParseTuple(args, "I:set_trace_mask", &mask)) {
        return NULL;
    }
    py_engine_ctrl_t *ctrl = self->ctrl;
    if (ctrl == NULL || !slc_py_guard_enter(&ctrl->guard)) {
        return slc_py_set_closed_err(st, "Engine is closed");
    }
    slc_err_t rc = slc_engine_set_trace_mask(ctrl->engine, mask);
    slc_py_guard_leave(&ctrl->guard);
    if (rc != SLC_OK) {
        return slc_py_set_err(st, rc, "slc_engine_set_trace_mask");
    }
    Py_RETURN_NONE;
}

static PyObject *engine_get_trace_mask(PySluiceEngine *self, PyObject *Py_UNUSED(ignored)) {
    uint32_t mask = 0u;
    sluice_mod_state_t *st = slc_py_state_from_obj((PyObject *)self);
    py_engine_ctrl_t *ctrl = self->ctrl;
    if (ctrl == NULL || !slc_py_guard_enter(&ctrl->guard)) {
        return slc_py_set_closed_err(st, "Engine is closed");
    }
    slc_err_t rc = slc_engine_get_trace_mask(ctrl->engine, &mask);
    slc_py_guard_leave(&ctrl->guard);
    if (rc != SLC_OK) {
        return slc_py_set_err(st, rc, "slc_engine_get_trace_mask");
    }
    return PyLong_FromUnsignedLong(mask);
}

static PyObject *trace_event_to_dict(const slc_trace_event_t *ev) {
    PyObject *d = PyDict_New();
    if (d == NULL) {
        return NULL;
    }
    if (dict_set_u64(d, "event_seq", ev->event_seq) < 0 ||
        dict_set_u64(d, "ts_ns", ev->ts_ns) < 0 ||
        dict_set_u64(d, "ticket_id", ev->ticket_id) < 0 ||
        dict_set_u64(d, "cause_id", ev->cause_id) < 0 ||
        dict_set_u64(d, "trace_id", ev->trace_id) < 0 ||
        dict_set_u64(d, "obj_id", ev->obj_id) < 0 ||
        dict_set_u64(d, "group_id", ev->group_id) < 0 ||
        dict_set_u64(d, "ordinal", ev->ordinal) < 0 ||
        dict_set_i64(d, "status_code", ev->status_code) < 0 ||
        dict_set_u64(d, "kind", ev->kind) < 0 ||
        dict_set_u64(d, "primitive", ev->primitive) < 0 ||
        dict_set_u64(d, "wait_reason", ev->wait_reason) < 0 ||
        dict_set_u64(d, "wake_reason", ev->wake_reason) < 0 ||
        dict_set_u64(d, "cancel_source", ev->cancel_source) < 0 ||
        dict_set_u64(d, "lane_cls", ev->lane_cls) < 0 ||
        dict_set_u64(d, "prio", ev->prio) < 0 ||
        dict_set_u64(d, "flags", ev->flags) < 0) {
        Py_DECREF(d);
        return NULL;
    }
    return d;
}

static PyObject *engine_drain_trace(PySluiceEngine *self, PyObject *args, PyObject *kwds) {
    static char *kwlist[] = {"max_events", "raw", NULL};
    Py_ssize_t max_events = 4096;
    int raw = 0;
    sluice_mod_state_t *st = slc_py_state_from_obj((PyObject *)self);

    if (!PyArg_ParseTupleAndKeywords(args, kwds, "|np:drain_trace", kwlist, &max_events, &raw)) {
        return NULL;
    }
    if (max_events < 0) {
        PyErr_SetString(PyExc_ValueError, "max_events must be >= 0");
        return NULL;
    }
    if ((size_t)max_events > SIZE_MAX / sizeof(slc_trace_event_t)) {
        return PyErr_NoMemory();
    }
    py_engine_ctrl_t *ctrl = self->ctrl;
    if (ctrl == NULL || !slc_py_guard_enter(&ctrl->guard)) {
        return slc_py_set_closed_err(st, "Engine is closed");
    }

    size_t count = 0u;
    uint64_t dropped = 0u;
    uint32_t flags = 0u;
    slc_trace_event_t *buf = NULL;
    slc_err_t rc;

    if (max_events > 0) {
        buf = (slc_trace_event_t *)PyMem_Calloc((size_t)max_events, sizeof(slc_trace_event_t));
        if (buf == NULL) {
            slc_py_guard_leave(&ctrl->guard);
            return PyErr_NoMemory();
        }
    }

    rc = slc_engine_drain_trace(ctrl->engine, buf, (size_t)max_events, &count, &dropped, &flags);
    slc_py_guard_leave(&ctrl->guard);

    if (rc != SLC_OK) {
        if (buf != NULL) PyMem_Free(buf);
        return slc_py_set_err(st, rc, "slc_engine_drain_trace");
    }

    PyObject *payload = NULL;
    if (raw) {
        if (count > (size_t)PY_SSIZE_T_MAX / sizeof(slc_trace_event_t)) {
            if (buf != NULL) PyMem_Free(buf);
            return PyErr_NoMemory();
        }
        payload = PyBytes_FromStringAndSize(
            buf != NULL ? (const char *)buf : "",
            (Py_ssize_t)(count * sizeof(slc_trace_event_t)));
    } else {
        if (count > (size_t)PY_SSIZE_T_MAX) {
            if (buf != NULL) PyMem_Free(buf);
            return PyErr_NoMemory();
        }
        payload = PyList_New((Py_ssize_t)count);
        if (payload != NULL) {
            for (size_t i = 0; i < count; ++i) {
                PyObject *d = trace_event_to_dict(&buf[i]);
                if (d == NULL) {
                    Py_DECREF(payload);
                    payload = NULL;
                    break;
                }
                if (PyList_SetItem(payload, (Py_ssize_t)i, d) < 0) {
                    Py_DECREF(payload);
                    payload = NULL;
                    break;
                }
            }
        }
    }
    if (buf != NULL) {
        PyMem_Free(buf);
    }
    if (payload == NULL) {
        return NULL;
    }

    PyObject *dropped_obj = PyLong_FromUnsignedLongLong(dropped);
    PyObject *flags_obj = PyLong_FromUnsignedLong(flags);
    if (dropped_obj == NULL || flags_obj == NULL) {
        Py_XDECREF(dropped_obj);
        Py_XDECREF(flags_obj);
        Py_DECREF(payload);
        return NULL;
    }
    PyObject *res = PyTuple_Pack(3, payload, dropped_obj, flags_obj);
    Py_DECREF(payload);
    Py_DECREF(dropped_obj);
    Py_DECREF(flags_obj);
    return res;
}

static PyGetSetDef engine_getset[] = {
    {"worker_count", (getter)engine_get_worker_count, NULL, "Number of compute worker threads", NULL},
    {"closed", (getter)engine_get_closed, NULL, "True if the Engine has been closed", NULL},
    {NULL, NULL, NULL, NULL, NULL}
};

static PyMethodDef engine_methods[] = {
    {"request_close", SLC_PY_CFUNC(engine_request_close), METH_NOARGS, "Signal non-blocking engine shutdown"},
    {"close", SLC_PY_CFUNC(engine_close), METH_VARARGS | METH_KEYWORDS, "Quiesce and destroy the Engine"},
    {"stats", SLC_PY_CFUNC(engine_stats), METH_NOARGS, "Return lock-free engine stats snapshot dict"},
    {"latency", SLC_PY_CFUNC(engine_latency), METH_NOARGS, "Return (queue_wait_hist, exec_hist) dicts"},
    {"set_trace_mask", SLC_PY_CFUNC(engine_set_trace_mask), METH_VARARGS, "Set TraceRing category bitmask"},
    {"get_trace_mask", SLC_PY_CFUNC(engine_get_trace_mask), METH_NOARGS, "Get TraceRing category bitmask"},
    {"drain_trace", SLC_PY_CFUNC(engine_drain_trace), METH_VARARGS | METH_KEYWORDS,
     "Drain TraceRing events -> (list[dict]|bytes, dropped_total, flags)"},
    {"__enter__", SLC_PY_CFUNC(engine_enter), METH_NOARGS, "Enter context manager"},
    {"__exit__", SLC_PY_CFUNC(engine_exit), METH_VARARGS, "Exit context manager"},
    {NULL, NULL, 0, NULL}
};

static PyType_Slot engine_slots[] = {
    {Py_tp_doc, (void *)"Sluice deterministic concurrency Engine handle"},
    {Py_tp_new, (void *)(uintptr_t)engine_new},
    {Py_tp_init, (void *)(uintptr_t)engine_init},
    {Py_tp_dealloc, (void *)(uintptr_t)engine_dealloc},
    {Py_tp_traverse, (void *)(uintptr_t)engine_traverse},
    {Py_tp_clear, (void *)(uintptr_t)engine_clear},
    {Py_tp_getset, engine_getset},
    {Py_tp_methods, engine_methods},
    {0, NULL}
};

static PyType_Spec engine_spec = {
    .name = "sluice._sluice_ext.Engine",
    .basicsize = sizeof(PySluiceEngine),
    .itemsize = 0,
    .flags = SLC_PY_BASE_TPFLAGS,
    .slots = engine_slots,
};

/* --------------------------------------------------------------------------
 * Module utility functions
 * -------------------------------------------------------------------------- */
static PyObject *mod_abi_version(PyObject *Py_UNUSED(self), PyObject *Py_UNUSED(ignored)) {
    return PyLong_FromUnsignedLong(slc_abi_version());
}

static PyObject *mod_err_str(PyObject *Py_UNUSED(self), PyObject *args) {
    int code = 0;
    if (!PyArg_ParseTuple(args, "i:err_str", &code)) {
        return NULL;
    }
    const char *s = slc_err_str((slc_err_t)code);
    return PyUnicode_FromString(s != NULL ? s : "SLC_ERR_UNKNOWN");
}

static PyObject *mod_monotonic_now_ns(PyObject *Py_UNUSED(self), PyObject *Py_UNUSED(ignored)) {
    return PyLong_FromUnsignedLongLong(slc_monotonic_now_ns());
}

static PyObject *mod_thread_context_flags(PyObject *Py_UNUSED(self), PyObject *Py_UNUSED(ignored)) {
    return PyLong_FromUnsignedLong(slc_thread_context_flags());
}

static PyMethodDef module_methods[] = {
    {"abi_version", mod_abi_version, METH_NOARGS, "Return linked libsluice ABI version"},
    {"err_str", mod_err_str, METH_VARARGS, "Return symbolic string for an slc_err_t code"},
    {"monotonic_now_ns", mod_monotonic_now_ns, METH_NOARGS, "Return monotonic clock in nanoseconds"},
    {"thread_context_flags", mod_thread_context_flags, METH_NOARGS, "Return SLC_THREAD_CTX_* flags"},
    {NULL, NULL, 0, NULL}
};

/* --------------------------------------------------------------------------
 * PEP 489 Multi-Phase Module Initialization
 * -------------------------------------------------------------------------- */
static int add_exc(PyObject *mod, PyObject **slot, const char *full_name,
                   const char *attr_name, PyObject *base, const char *doc) {
    PyObject *exc = PyErr_NewExceptionWithDoc(full_name, doc, base, NULL);
    if (exc == NULL) {
        return -1;
    }
    *slot = exc;
    if (PyModule_AddObjectRef(mod, attr_name, exc) < 0) {
        return -1;
    }
    return 0;
}

static int add_type(PyObject *mod, PyTypeObject **slot, PyType_Spec *spec, const char *attr_name) {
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

/* --------------------------------------------------------------------------
 * Guarded lock-free snapshot bridge for optional C++17 extensions (_C_API)
 * -------------------------------------------------------------------------- */
static struct PyModuleDef sluice_module_def;

static sluice_mod_state_t *slc_py_checked_state(PyObject *obj, const char *expected_tp_name) {
    if (obj == NULL || Py_TYPE(obj) == NULL) {
        return NULL;
    }
#if !defined(Py_LIMITED_API) && !defined(SLUICE_PYTHON_ABI3T)
    if (Py_TYPE(obj)->tp_name == NULL ||
        strcmp(Py_TYPE(obj)->tp_name, expected_tp_name) != 0) {
        return NULL;
    }
#else
    (void)expected_tp_name;
#endif
    PyObject *mod = PyType_GetModule(Py_TYPE(obj));
    if (mod == NULL || PyModule_GetDef(mod) != &sluice_module_def) {
        PyErr_Clear();
        return NULL;
    }
    return (sluice_mod_state_t *)PyModule_GetState(mod);
}

static int capi_snapshot_engine(PyObject *eng_obj,
                                slc_engine_stats_t *out_stats,
                                slc_latency_hist_t *out_qwait,
                                slc_latency_hist_t *out_exec,
                                int *out_has_latency,
                                uint64_t *out_trace_dropped,
                                int *out_has_trace_dropped) {
    sluice_mod_state_t *st = slc_py_checked_state(eng_obj, "sluice._sluice_ext.Engine");
    if (st == NULL || !PyObject_TypeCheck(eng_obj, st->engine_type)) {
        PyErr_SetString(PyExc_TypeError, "engine must be a sluice.Engine");
        return -1;
    }
    PySluiceEngine *self = (PySluiceEngine *)eng_obj;
    py_engine_ctrl_t *ctrl = self->ctrl;
    if (ctrl == NULL || !slc_py_guard_enter(&ctrl->guard)) {
        slc_py_set_closed_err(st, "Engine is closed");
        return -1;
    }
    memset(out_stats, 0, sizeof(*out_stats));
    out_stats->struct_size = (uint32_t)sizeof(*out_stats);
    out_stats->abi_version = SLC_ENGINE_STATS_ABI_VERSION;
    slc_err_t rc = slc_engine_get_stats(ctrl->engine, out_stats);
    if (rc == SLC_OK) {
        if (out_has_latency != NULL) {
            *out_has_latency = 0;
        }
        if (out_qwait != NULL && out_exec != NULL) {
            memset(out_qwait, 0, sizeof(*out_qwait));
            memset(out_exec, 0, sizeof(*out_exec));
            out_qwait->struct_size = (uint32_t)sizeof(*out_qwait);
            out_qwait->abi_version = SLC_LATENCY_HIST_ABI_VERSION;
            out_exec->struct_size = (uint32_t)sizeof(*out_exec);
            out_exec->abi_version = SLC_LATENCY_HIST_ABI_VERSION;
            if (slc_engine_get_latency(ctrl->engine, out_qwait, out_exec) == SLC_OK &&
                out_has_latency != NULL) {
                *out_has_latency = 1;
            }
        }
        if (out_has_trace_dropped != NULL) {
            *out_has_trace_dropped = 0;
        }
        if (out_trace_dropped != NULL) {
            size_t cnt = 0u;
            uint64_t dropped = 0u;
            uint32_t flags = 0u;
            if (slc_engine_drain_trace(ctrl->engine, NULL, 0u, &cnt, &dropped, &flags) == SLC_OK) {
                *out_trace_dropped = dropped;
                if (out_has_trace_dropped != NULL) {
                    *out_has_trace_dropped = 1;
                }
            }
        }
    }
    slc_py_guard_leave(&ctrl->guard);
    if (rc != SLC_OK) {
        slc_py_set_err(st, rc, "slc_engine_get_stats");
        return -1;
    }
    return 0;
}

static int capi_snapshot_gate(PyObject *gate_obj,
                              slc_gate_stats_t *out_stats,
                              slc_latency_hist_t *out_wait,
                              int *out_has_latency) {
    sluice_mod_state_t *st = slc_py_checked_state(gate_obj, "sluice._sluice_ext.ByteGate");
    if (st == NULL || !PyObject_TypeCheck(gate_obj, st->gate_type)) {
        PyErr_SetString(PyExc_TypeError, "gate must be a sluice.ByteGate");
        return -1;
    }
    PySluiceGate *self = (PySluiceGate *)gate_obj;
    py_gate_ctrl_t *ctrl = self->ctrl;
    if (ctrl == NULL || !slc_py_guard_enter(&ctrl->guard)) {
        slc_py_set_closed_err(st, "ByteGate is closed");
        return -1;
    }
    memset(out_stats, 0, sizeof(*out_stats));
    out_stats->struct_size = (uint32_t)sizeof(*out_stats);
    out_stats->abi_version = SLC_GATE_STATS_ABI_VERSION;
    slc_err_t rc = slc_gate_get_stats(ctrl->gate, out_stats);
    if (rc == SLC_OK) {
        if (out_has_latency != NULL) {
            *out_has_latency = 0;
        }
        if (out_wait != NULL) {
            memset(out_wait, 0, sizeof(*out_wait));
            out_wait->struct_size = (uint32_t)sizeof(*out_wait);
            out_wait->abi_version = SLC_LATENCY_HIST_ABI_VERSION;
            if (slc_gate_get_latency(ctrl->gate, out_wait) == SLC_OK &&
                out_has_latency != NULL) {
                *out_has_latency = 1;
            }
        }
    }
    slc_py_guard_leave(&ctrl->guard);
    if (rc != SLC_OK) {
        slc_py_set_err(st, rc, "slc_gate_get_stats");
        return -1;
    }
    return 0;
}

static int capi_snapshot_lane(PyObject *lane_obj,
                              slc_lane_stats_t *out_stats,
                              slc_latency_hist_t *out_wait,
                              slc_latency_hist_t *out_exec,
                              int *out_has_latency) {
    sluice_mod_state_t *st = slc_py_checked_state(lane_obj, "sluice._sluice_ext.ResourceLane");
    if (st == NULL || !PyObject_TypeCheck(lane_obj, st->lane_type)) {
        PyErr_SetString(PyExc_TypeError, "lane must be a sluice.ResourceLane");
        return -1;
    }
    PySluiceLane *self = (PySluiceLane *)lane_obj;
    py_lane_ctrl_t *ctrl = self->ctrl;
    if (ctrl == NULL || !slc_py_guard_enter(&ctrl->guard)) {
        slc_py_set_closed_err(st, "ResourceLane is closed");
        return -1;
    }
    memset(out_stats, 0, sizeof(*out_stats));
    out_stats->struct_size = (uint32_t)sizeof(*out_stats);
    out_stats->abi_version = SLC_LANE_STATS_ABI_VERSION;
    slc_err_t rc = slc_lane_get_stats(ctrl->lane, out_stats);
    if (rc == SLC_OK) {
        if (out_has_latency != NULL) {
            *out_has_latency = 0;
        }
        if (out_wait != NULL && out_exec != NULL) {
            memset(out_wait, 0, sizeof(*out_wait));
            memset(out_exec, 0, sizeof(*out_exec));
            out_wait->struct_size = (uint32_t)sizeof(*out_wait);
            out_wait->abi_version = SLC_LATENCY_HIST_ABI_VERSION;
            out_exec->struct_size = (uint32_t)sizeof(*out_exec);
            out_exec->abi_version = SLC_LATENCY_HIST_ABI_VERSION;
            if (slc_lane_get_latency(ctrl->lane, out_wait, out_exec) == SLC_OK &&
                out_has_latency != NULL) {
                *out_has_latency = 1;
            }
        }
    }
    slc_py_guard_leave(&ctrl->guard);
    if (rc != SLC_OK) {
        slc_py_set_err(st, rc, "slc_lane_get_stats");
        return -1;
    }
    return 0;
}

static int capi_snapshot_committer(PyObject *comm_obj,
                                   slc_committer_stats_t *out_stats) {
    sluice_mod_state_t *st = slc_py_checked_state(comm_obj, "sluice._sluice_ext.OrderedCommitter");
    if (st == NULL || !PyObject_TypeCheck(comm_obj, st->committer_type)) {
        PyErr_SetString(PyExc_TypeError, "committer must be a sluice.OrderedCommitter");
        return -1;
    }
    PySluiceCommitter *self = (PySluiceCommitter *)comm_obj;
    py_committer_ctrl_t *ctrl = self->ctrl;
    if (ctrl == NULL || !slc_py_guard_enter(&ctrl->guard)) {
        slc_py_set_closed_err(st, "OrderedCommitter is closed");
        return -1;
    }
    memset(out_stats, 0, sizeof(*out_stats));
    out_stats->struct_size = (uint32_t)sizeof(*out_stats);
    out_stats->abi_version = SLC_COMMITTER_STATS_ABI_VERSION;
    slc_err_t rc = slc_committer_get_stats(ctrl->comm, out_stats);
    slc_py_guard_leave(&ctrl->guard);
    if (rc != SLC_OK) {
        slc_py_set_err(st, rc, "slc_committer_get_stats");
        return -1;
    }
    return 0;
}

static int capi_snapshot_cq(PyObject *cq_obj,
                            slc_cq_stats_t *out_stats) {
    sluice_mod_state_t *st = slc_py_checked_state(cq_obj, "sluice._sluice_ext.CompletionQueue");
    if (st == NULL || !PyObject_TypeCheck(cq_obj, st->cq_type)) {
        PyErr_SetString(PyExc_TypeError, "cq must be a sluice.CompletionQueue");
        return -1;
    }
    PySluiceCQ *self = (PySluiceCQ *)cq_obj;
    py_cq_ctrl_t *ctrl = self->ctrl;
    if (ctrl == NULL || !slc_py_guard_enter(&ctrl->guard)) {
        slc_py_set_closed_err(st, "CompletionQueue is closed");
        return -1;
    }
    memset(out_stats, 0, sizeof(*out_stats));
    out_stats->struct_size = (uint32_t)sizeof(*out_stats);
    out_stats->abi_version = SLC_CQ_STATS_ABI_VERSION;
    slc_err_t rc = slc_cq_get_stats(ctrl->cq, out_stats);
    slc_py_guard_leave(&ctrl->guard);
    if (rc != SLC_OK) {
        slc_py_set_err(st, rc, "slc_cq_get_stats");
        return -1;
    }
    return 0;
}

static const slc_py_c_api_t k_slc_py_c_api = {
    .version = SLC_PY_C_API_VERSION,
    .snapshot_engine = capi_snapshot_engine,
    .snapshot_gate = capi_snapshot_gate,
    .snapshot_lane = capi_snapshot_lane,
    .snapshot_committer = capi_snapshot_committer,
    .snapshot_cq = capi_snapshot_cq,
};

static int sluice_mod_exec(PyObject *mod) {
    sluice_mod_state_t *st = (sluice_mod_state_t *)PyModule_GetState(mod);
    if (st == NULL) {
        return -1;
    }

    if (add_exc(mod, &st->err_base, "sluice.SluiceError", "SluiceError",
                PyExc_Exception, "Base exception for Sluice runtime errors.") < 0 ||
        add_exc(mod, &st->err_busy, "sluice.SluiceBusyError", "SluiceBusyError",
                st->err_base, "Raised on SLC_ERR_BUSY.") < 0 ||
        add_exc(mod, &st->err_cancelled, "sluice.SluiceCancelledError", "SluiceCancelledError",
                st->err_base, "Raised on SLC_ERR_CANCELLED.") < 0 ||
        add_exc(mod, &st->err_timeout, "sluice.SluiceTimeoutError", "SluiceTimeoutError",
                st->err_base, "Raised on SLC_ERR_TIMEOUT.") < 0 ||
        add_exc(mod, &st->err_over_budget, "sluice.SluiceOverBudgetError", "SluiceOverBudgetError",
                st->err_base, "Raised on SLC_ERR_OVER_BUDGET.") < 0 ||
        add_exc(mod, &st->err_engine_closing, "sluice.SluiceEngineClosingError", "SluiceEngineClosingError",
                st->err_base, "Raised on SLC_ERR_ENGINE_CLOSING or closed handle.") < 0 ||
        add_exc(mod, &st->err_overloaded, "sluice.SluiceOverloadedError", "SluiceOverloadedError",
                st->err_base, "Raised on SLC_ERR_OVERLOADED.") < 0 ||
        add_exc(mod, &st->err_deadline, "sluice.SluiceDeadlineExceededError", "SluiceDeadlineExceededError",
                st->err_base, "Raised on SLC_ERR_DEADLINE_EXCEEDED.") < 0 ||
        add_exc(mod, &st->err_fork_poisoned, "sluice.SluiceForkPoisonedError", "SluiceForkPoisonedError",
                st->err_base, "Raised on SLC_ERR_FORK_POISONED.") < 0 ||
        add_exc(mod, &st->err_would_deadlock, "sluice.SluiceWouldDeadlockError", "SluiceWouldDeadlockError",
                st->err_base, "Raised on SLC_ERR_WOULD_DEADLOCK.") < 0) {
        return -1;
    }

    if (add_type(mod, &st->engine_type, &engine_spec, "Engine") < 0 ||
        add_type(mod, &st->gate_type, &slc_py_gate_spec, "ByteGate") < 0 ||
        add_type(mod, &st->lease_type, &slc_py_lease_spec, "Lease") < 0 ||
        add_type(mod, &st->lane_type, &slc_py_lane_spec, "ResourceLane") < 0 ||
        add_type(mod, &st->permit_type, &slc_py_permit_spec, "Permit") < 0 ||
        add_type(mod, &st->committer_type, &slc_py_committer_spec, "OrderedCommitter") < 0 ||
        add_type(mod, &st->group_type, &slc_py_group_spec, "TaskGroup") < 0 ||
        add_type(mod, &st->cq_type, &slc_py_cq_spec, "CompletionQueue") < 0 ||
        add_type(mod, &st->timer_type, &slc_py_timer_spec, "Timer") < 0 ||
        add_type(mod, &st->op_box_type, &slc_py_op_box_spec, "_OpBox") < 0) {
        return -1;
    }

    if ((st->key_kind = PyUnicode_InternFromString("kind")) == NULL ||
        (st->key_op_ec = PyUnicode_InternFromString("op_ec")) == NULL ||
        (st->key_leaf_rc = PyUnicode_InternFromString("leaf_rc")) == NULL ||
        (st->key_lease = PyUnicode_InternFromString("lease")) == NULL ||
        (st->key_permit_id = PyUnicode_InternFromString("permit_id")) == NULL ||
        (st->key_user_tag = PyUnicode_InternFromString("user_tag")) == NULL) {
        return -1;
    }

    PyObject *prio_def = PyLong_FromUnsignedLongLong(SLC_LANE_PRIO_DEFAULT);
    if (prio_def == NULL) {
        return -1;
    }
    if (PyModule_AddObject(mod, "SLC_LANE_PRIO_DEFAULT", prio_def) < 0) {
        Py_DECREF(prio_def);
        return -1;
    }

    PyObject *watch_next = PyLong_FromUnsignedLongLong(SLC_COMMITTER_WATCH_NEXT_ADVANCE);
    if (watch_next == NULL) {
        return -1;
    }
    if (PyModule_AddObject(mod, "SLC_COMMITTER_WATCH_NEXT_ADVANCE", watch_next) < 0) {
        Py_DECREF(watch_next);
        return -1;
    }

    PyObject *c_api = PyCapsule_New((void *)&k_slc_py_c_api, SLC_PY_C_API_CAPSULE_NAME, NULL);
    if (c_api == NULL) {
        return -1;
    }
    if (PyModule_AddObject(mod, "_C_API", c_api) < 0) {
        Py_DECREF(c_api);
        return -1;
    }

    return 0;
}

static int sluice_mod_traverse(PyObject *mod, visitproc visit, void *arg) {
    sluice_mod_state_t *st = (sluice_mod_state_t *)PyModule_GetState(mod);
    if (st == NULL) {
        return 0;
    }
    Py_VISIT(st->engine_type);
    Py_VISIT(st->gate_type);
    Py_VISIT(st->lease_type);
    Py_VISIT(st->lane_type);
    Py_VISIT(st->permit_type);
    Py_VISIT(st->committer_type);
    Py_VISIT(st->group_type);
    Py_VISIT(st->cq_type);
    Py_VISIT(st->timer_type);
    Py_VISIT(st->op_box_type);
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

static int sluice_mod_clear(PyObject *mod) {
    sluice_mod_state_t *st = (sluice_mod_state_t *)PyModule_GetState(mod);
    if (st == NULL) {
        return 0;
    }
    Py_CLEAR(st->engine_type);
    Py_CLEAR(st->gate_type);
    Py_CLEAR(st->lease_type);
    Py_CLEAR(st->lane_type);
    Py_CLEAR(st->permit_type);
    Py_CLEAR(st->committer_type);
    Py_CLEAR(st->group_type);
    Py_CLEAR(st->cq_type);
    Py_CLEAR(st->timer_type);
    Py_CLEAR(st->op_box_type);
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

static void sluice_mod_free(void *mod) {
    (void)sluice_mod_clear((PyObject *)mod);
    sluice_mod_state_t *st = (sluice_mod_state_t *)PyModule_GetState((PyObject *)mod);
    if (st != NULL) {
        Py_CLEAR(st->key_kind);
        Py_CLEAR(st->key_op_ec);
        Py_CLEAR(st->key_leaf_rc);
        Py_CLEAR(st->key_lease);
        Py_CLEAR(st->key_permit_id);
        Py_CLEAR(st->key_user_tag);
    }
}

static PyModuleDef_Slot sluice_mod_slots[] = {
    {Py_mod_exec, (void *)(uintptr_t)sluice_mod_exec},
#ifdef Py_mod_multiple_interpreters
    {Py_mod_multiple_interpreters, Py_MOD_PER_INTERPRETER_GIL_SUPPORTED},
#endif
#ifdef Py_mod_gil
    {Py_mod_gil, Py_MOD_GIL_NOT_USED},
#endif
    {0, NULL}
};

static struct PyModuleDef sluice_module_def = {
    .m_base = PyModuleDef_HEAD_INIT,
    .m_name = "sluice._sluice_ext",
    .m_doc = "Zero-dependency pure C11 CPython C-API extension for Sluice (SLUICE_1.0..1.9).",
    .m_size = sizeof(sluice_mod_state_t),
    .m_methods = module_methods,
    .m_slots = sluice_mod_slots,
    .m_traverse = sluice_mod_traverse,
    .m_clear = sluice_mod_clear,
    .m_free = sluice_mod_free,
};

PyMODINIT_FUNC PyInit__sluice_ext(void) {
    return PyModuleDef_Init(&sluice_module_def);
}

#if defined(SLUICE_PYTHON_ABI3T) && defined(PyMODEXPORT_FUNC) && defined(Py_mod_name)
/* PEP 793 + PEP 803 unified abi3t export entry point (Python >= 3.15). */
static PyModuleDef_Slot sluice_mod_export_slots[] = {
    {Py_mod_name, (void *)"sluice._sluice_ext"},
    {Py_mod_doc, (void *)"Zero-dependency pure C11 CPython C-API extension for Sluice (SLUICE_1.0..1.10)."},
    {Py_mod_state_size, (void *)(uintptr_t)sizeof(sluice_mod_state_t)},
    {Py_mod_methods, (void *)module_methods},
    {Py_mod_state_traverse, (void *)(uintptr_t)sluice_mod_traverse},
    {Py_mod_state_clear, (void *)(uintptr_t)sluice_mod_clear},
    {Py_mod_state_free, (void *)(uintptr_t)sluice_mod_free},
    {Py_mod_exec, (void *)(uintptr_t)sluice_mod_exec},
#ifdef Py_mod_multiple_interpreters
    {Py_mod_multiple_interpreters, Py_MOD_PER_INTERPRETER_GIL_SUPPORTED},
#endif
#ifdef Py_mod_gil
    {Py_mod_gil, Py_MOD_GIL_NOT_USED},
#endif
    {0, NULL}
};

PyMODEXPORT_FUNC PyModExport__sluice_ext(void) {
    return sluice_mod_export_slots;
}
#endif
