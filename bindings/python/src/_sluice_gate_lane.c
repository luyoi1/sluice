#include "_sluice_internal.h"

static int dict_set_u64_gl(PyObject *d, const char *k, uint64_t v) {
    PyObject *o = PyLong_FromUnsignedLongLong(v);
    if (o == NULL) return -1;
    int rc = PyDict_SetItemString(d, k, o);
    Py_DECREF(o);
    return rc;
}

static int dict_set_i64_gl(PyObject *d, const char *k, int64_t v) {
    PyObject *o = PyLong_FromLongLong(v);
    if (o == NULL) return -1;
    int rc = PyDict_SetItemString(d, k, o);
    Py_DECREF(o);
    return rc;
}

/* --------------------------------------------------------------------------
 * ByteGate control block helpers
 * -------------------------------------------------------------------------- */
void py_gate_ctrl_release(py_gate_ctrl_t *c) {
    if (c == NULL) {
        return;
    }
    if (atomic_fetch_sub_explicit(&c->refcnt, 1u, memory_order_acq_rel) != 1u) {
        return;
    }
    if (c->gate != NULL) {
        slc_gate_t g = c->gate;
        c->gate = NULL;
        (void)slc_gate_destroy(g);
        slc_py_guard_finish_closed(&c->guard);
    }
    py_engine_ctrl_t *ec = c->engine_ctrl;
    c->engine_ctrl = NULL;
    py_engine_ctrl_release(ec);
    PyMem_RawFree(c);
}

void py_gate_ctrl_release_token_blocking(py_gate_ctrl_t *c, slc_lease_token_t tok) {
    if (c == NULL || tok == UINT64_C(0)) {
        return;
    }
    for (;;) {
        if (slc_py_guard_enter(&c->guard)) {
            (void)slc_gate_release(c->gate, tok);
            slc_py_guard_leave(&c->guard);
            return;
        }
        if (slc_py_guard_is_closed(&c->guard)) {
            return;
        }
        Py_BEGIN_ALLOW_THREADS
        slc_py_sleep_ms(1u);
        Py_END_ALLOW_THREADS
    }
}

/* --------------------------------------------------------------------------
 * Lease
 * -------------------------------------------------------------------------- */
static int lease_traverse(PySluiceLease *self, visitproc visit, void *arg) {
    Py_VISIT(Py_TYPE((PyObject *)self));
    return 0;
}

static int lease_clear(PySluiceLease *self) {
    py_gate_ctrl_t *ctrl = self->gate_ctrl;
    if (ctrl != NULL &&
        atomic_load_explicit(&self->token, memory_order_acquire) != UINT64_C(0)) {
        if (slc_py_guard_enter(&ctrl->guard)) {
            uint64_t tok = atomic_exchange_explicit(&self->token, UINT64_C(0), memory_order_acq_rel);
            if (tok != UINT64_C(0)) {
                (void)slc_gate_release(ctrl->gate, (slc_lease_token_t)tok);
            }
            slc_py_guard_leave(&ctrl->guard);
        }
        /* If guard_enter failed (transient CLOSING), keep token & gate_ctrl intact for dealloc. */
    }
    return 0;
}

static void lease_dealloc(PySluiceLease *self) {
    PyObject_GC_UnTrack(self);
    PyObject *exc_t = NULL, *exc_v = NULL, *exc_tb = NULL;
    PyErr_Fetch(&exc_t, &exc_v, &exc_tb);
    py_gate_ctrl_t *ctrl = self->gate_ctrl;
    self->gate_ctrl = NULL;
    if (ctrl != NULL) {
        if (atomic_load_explicit(&self->token, memory_order_acquire) != UINT64_C(0)) {
            for (;;) {
                if (slc_py_guard_enter(&ctrl->guard)) {
                    uint64_t tok = atomic_exchange_explicit(&self->token, UINT64_C(0), memory_order_acq_rel);
                    if (tok != UINT64_C(0)) {
                        (void)slc_gate_release(ctrl->gate, (slc_lease_token_t)tok);
                    }
                    slc_py_guard_leave(&ctrl->guard);
                    break;
                }
                if (slc_py_guard_is_closed(&ctrl->guard)) {
                    atomic_store_explicit(&self->token, UINT64_C(0), memory_order_release);
                    break;
                }
                Py_BEGIN_ALLOW_THREADS
                slc_py_sleep_ms(1u);
                Py_END_ALLOW_THREADS
            }
        }
        py_gate_ctrl_release(ctrl);
    }
    PyErr_Restore(exc_t, exc_v, exc_tb);
    PyTypeObject *tp = Py_TYPE((PyObject *)self);
    slc_py_type_free(tp, (PyObject *)self);
    Py_DECREF(tp);
}

PyObject *slc_py_lease_new(sluice_mod_state_t *st, py_gate_ctrl_t *gate_ctrl, slc_lease_token_t tok) {
    PySluiceLease *self = (PySluiceLease *)slc_py_type_alloc(st->lease_type, 0);
    if (self == NULL) {
        return NULL;
    }
    atomic_init(&self->token, (uint64_t)tok);
    py_gate_ctrl_retain(gate_ctrl);
    self->gate_ctrl = gate_ctrl;
    return (PyObject *)self;
}

static PyObject *lease_get_token(PySluiceLease *self, void *Py_UNUSED(closure)) {
    return PyLong_FromUnsignedLongLong(atomic_load_explicit(&self->token, memory_order_acquire));
}

static PyObject *lease_get_active(PySluiceLease *self, void *Py_UNUSED(closure)) {
    uint64_t tok = atomic_load_explicit(&self->token, memory_order_acquire);
    return PyBool_FromLong(tok != UINT64_C(0) ? 1 : 0);
}

static PyObject *lease_release(PySluiceLease *self, PyObject *Py_UNUSED(ignored)) {
    sluice_mod_state_t *st = slc_py_state_from_obj((PyObject *)self);
    py_gate_ctrl_t *ctrl = self->gate_ctrl;
    if (atomic_load_explicit(&self->token, memory_order_acquire) == UINT64_C(0) ||
        ctrl == NULL) {
        Py_RETURN_FALSE;
    }
    if (!slc_py_guard_enter(&ctrl->guard)) {
        return slc_py_set_closed_err(st, "ByteGate is closed");
    }
    uint64_t tok = atomic_exchange_explicit(&self->token, UINT64_C(0), memory_order_acq_rel);
    if (tok == UINT64_C(0)) {
        slc_py_guard_leave(&ctrl->guard);
        Py_RETURN_FALSE;
    }
    slc_err_t rc;
    Py_BEGIN_ALLOW_THREADS
    rc = slc_gate_release(ctrl->gate, (slc_lease_token_t)tok);
    Py_END_ALLOW_THREADS
    slc_py_guard_leave(&ctrl->guard);
    if (rc != SLC_OK) {
        return slc_py_set_err(st, rc, "slc_gate_release");
    }
    Py_RETURN_TRUE;
}

static PyObject *lease_shrink(PySluiceLease *self, PyObject *args) {
    long long new_bytes = 0;
    sluice_mod_state_t *st = slc_py_state_from_obj((PyObject *)self);
    if (!PyArg_ParseTuple(args, "L:shrink", &new_bytes)) {
        return NULL;
    }
    py_gate_ctrl_t *ctrl = self->gate_ctrl;
    uint64_t tok = atomic_load_explicit(&self->token, memory_order_acquire);
    if (tok == UINT64_C(0) || ctrl == NULL) {
        return slc_py_set_err(st, SLC_ERR_INVALID_ARG, "Lease already released");
    }
    if (!slc_py_guard_enter(&ctrl->guard)) {
        return slc_py_set_closed_err(st, "ByteGate is closed");
    }
    slc_err_t rc;
    Py_BEGIN_ALLOW_THREADS
    rc = slc_gate_shrink_lease(ctrl->gate, (slc_lease_token_t)tok, (int64_t)new_bytes);
    Py_END_ALLOW_THREADS
    slc_py_guard_leave(&ctrl->guard);
    if (rc != SLC_OK) {
        return slc_py_set_err(st, rc, "slc_gate_shrink_lease");
    }
    Py_RETURN_NONE;
}

static PyObject *lease_try_resize(PySluiceLease *self, PyObject *args, PyObject *kwds) {
    static char *kwlist[] = {"new_bytes", "new_cls", NULL};
    long long new_bytes = 0;
    unsigned int new_cls = (unsigned int)SLC_LANE_KEEP;
    sluice_mod_state_t *st = slc_py_state_from_obj((PyObject *)self);

    if (!PyArg_ParseTupleAndKeywords(args, kwds, "L|I:try_resize", kwlist, &new_bytes, &new_cls)) {
        return NULL;
    }
    py_gate_ctrl_t *ctrl = self->gate_ctrl;
    uint64_t tok = atomic_load_explicit(&self->token, memory_order_acquire);
    if (tok == UINT64_C(0) || ctrl == NULL) {
        return slc_py_set_err(st, SLC_ERR_INVALID_ARG, "Lease already released");
    }
    if (!slc_py_guard_enter(&ctrl->guard)) {
        return slc_py_set_closed_err(st, "ByteGate is closed");
    }
    slc_err_t rc;
    Py_BEGIN_ALLOW_THREADS
    rc = slc_gate_try_resize_lease(ctrl->gate, (slc_lease_token_t)tok,
                                   (slc_lane_class_t)new_cls, (int64_t)new_bytes);
    Py_END_ALLOW_THREADS
    slc_py_guard_leave(&ctrl->guard);
    if (rc == SLC_OK) {
        Py_RETURN_TRUE;
    }
    if (rc == SLC_ERR_BUSY) {
        Py_RETURN_FALSE;
    }
    return slc_py_set_err(st, rc, "slc_gate_try_resize_lease");
}

static PyObject *lease_enter(PySluiceLease *self, PyObject *Py_UNUSED(ignored)) {
    return Py_NewRef((PyObject *)self);
}

static PyObject *lease_exit(PySluiceLease *self, PyObject *Py_UNUSED(args)) {
    PyObject *r = lease_release(self, NULL);
    if (r == NULL) {
        return NULL;
    }
    Py_DECREF(r);
    Py_RETURN_NONE;
}

static PyGetSetDef lease_getset[] = {
    {"token", (getter)lease_get_token, NULL, "One-shot lease token (0 if released)", NULL},
    {"active", (getter)lease_get_active, NULL, "True while the lease has not been released", NULL},
    {NULL, NULL, NULL, NULL, NULL}
};

static PyMethodDef lease_methods[] = {
    {"release", SLC_PY_CFUNC(lease_release), METH_NOARGS, "Idempotently release the lease"},
    {"shrink", SLC_PY_CFUNC(lease_shrink), METH_VARARGS, "Shrink accounted bytes in place"},
    {"try_resize", SLC_PY_CFUNC(lease_try_resize), METH_VARARGS | METH_KEYWORDS,
     "Atomically resize lease bytes and optionally migrate lane class"},
    {"__enter__", SLC_PY_CFUNC(lease_enter), METH_NOARGS, "Enter context manager"},
    {"__exit__", SLC_PY_CFUNC(lease_exit), METH_VARARGS, "Exit context manager"},
    {NULL, NULL, 0, NULL}
};

static PyType_Slot lease_slots[] = {
    {Py_tp_doc, (void *)"RAII ByteGate Lease handle (atomic at-most-once release)"},
    {Py_tp_dealloc, (void *)(uintptr_t)lease_dealloc},
    {Py_tp_traverse, (void *)(uintptr_t)lease_traverse},
    {Py_tp_clear, (void *)(uintptr_t)lease_clear},
    {Py_tp_getset, lease_getset},
    {Py_tp_methods, lease_methods},
    {0, NULL}
};

PyType_Spec slc_py_lease_spec = {
    .name = "sluice._sluice_ext.Lease",
    .basicsize = sizeof(PySluiceLease),
    .itemsize = 0,
    .flags = SLC_PY_BASE_TPFLAGS,
    .slots = lease_slots,
};

/* --------------------------------------------------------------------------
 * ByteGate
 * -------------------------------------------------------------------------- */
static int gate_traverse(PySluiceGate *self, visitproc visit, void *arg) {
    Py_VISIT(Py_TYPE((PyObject *)self));
    return 0;
}

static int gate_clear(PySluiceGate *Py_UNUSED(self)) {
    return 0;
}

static void gate_dealloc(PySluiceGate *self) {
    PyObject_GC_UnTrack(self);
    PyObject *exc_t = NULL, *exc_v = NULL, *exc_tb = NULL;
    PyErr_Fetch(&exc_t, &exc_v, &exc_tb);
    py_gate_ctrl_t *ctrl = self->ctrl;
    self->ctrl = NULL;
    if (ctrl != NULL) {
        py_gate_ctrl_release(ctrl);
    }
    PyErr_Restore(exc_t, exc_v, exc_tb);
    PyTypeObject *tp = Py_TYPE((PyObject *)self);
    slc_py_type_free(tp, (PyObject *)self);
    Py_DECREF(tp);
}

static PyObject *gate_new(PyTypeObject *type, PyObject *Py_UNUSED(args), PyObject *Py_UNUSED(kwds)) {
    PySluiceGate *self = (PySluiceGate *)slc_py_type_alloc(type, 0);
    if (self != NULL) {
        self->ctrl = NULL;
    }
    return (PyObject *)self;
}

static int gate_init(PySluiceGate *self, PyObject *args, PyObject *kwds) {
    static char *kwlist[] = {
        "engine",
        "total_bytes",
        "fast_reserve_bytes",
        "clamp_oversized",
        "max_waiters_total",
        "max_waiters_slow",
        "deadline_mode",
        "max_queued_bytes",
        "enable_latency_hist",
        "prealloc_lease_slots",
        "max_cancel_groups",
        NULL
    };
    PyObject *eng_obj = NULL;
    long long total_bytes = 0;
    long long fast_reserve_bytes = 0;
    int clamp_oversized = 0;
    unsigned int max_waiters_total = 0u;
    unsigned int max_waiters_slow = 0u;
    unsigned int deadline_mode = SLC_DEADLINE_MODE_LAZY;
    long long max_queued_bytes = 0;
    int enable_latency = 0;
    unsigned int prealloc_lease_slots = 0u;
    unsigned int max_cancel_groups = 0u;

    sluice_mod_state_t *st = slc_py_state_from_obj((PyObject *)self);
    if (self->ctrl != NULL) {
        PyErr_SetString(PyExc_RuntimeError, "ByteGate is already initialized");
        return -1;
    }
    if (!PyArg_ParseTupleAndKeywords(
            args, kwds, "OL|LpIIILpII:ByteGate", kwlist,
            &eng_obj,
            &total_bytes,
            &fast_reserve_bytes,
            &clamp_oversized,
            &max_waiters_total,
            &max_waiters_slow,
            &deadline_mode,
            &max_queued_bytes,
            &enable_latency,
            &prealloc_lease_slots,
            &max_cancel_groups)) {
        return -1;
    }
    if (!PyObject_TypeCheck(eng_obj, st->engine_type)) {
        PyErr_SetString(PyExc_TypeError, "engine must be a sluice.Engine");
        return -1;
    }

    py_engine_ctrl_t *eng_ctrl = ((PySluiceEngine *)eng_obj)->ctrl;
    if (eng_ctrl == NULL || !slc_py_guard_enter(&eng_ctrl->guard)) {
        slc_py_set_closed_err(st, "Engine is closed");
        return -1;
    }

    py_gate_ctrl_t *ctrl = (py_gate_ctrl_t *)PyMem_RawCalloc(1u, sizeof(py_gate_ctrl_t));
    if (ctrl == NULL) {
        slc_py_guard_leave(&eng_ctrl->guard);
        PyErr_NoMemory();
        return -1;
    }
    atomic_init(&ctrl->refcnt, 1u);
    slc_py_guard_init(&ctrl->guard);
    ctrl->gate = NULL;
    ctrl->engine_ctrl = NULL;

    slc_gate_options_t opts;
    slc_err_t rc = slc_gate_options_init(&opts, sizeof(opts));
    if (rc != SLC_OK) {
        slc_py_guard_leave(&eng_ctrl->guard);
        PyMem_RawFree(ctrl);
        slc_py_set_err(st, rc, "slc_gate_options_init");
        return -1;
    }
    opts.total_bytes = (int64_t)total_bytes;
    opts.fast_reserve_bytes = (int64_t)fast_reserve_bytes;
    opts.clamp_oversized = clamp_oversized ? 1u : 0u;
    opts.max_waiters_total = max_waiters_total;
    opts.max_waiters_slow = max_waiters_slow;
    opts.deadline_mode = deadline_mode;
    opts.max_queued_bytes = (int64_t)max_queued_bytes;
    opts.flags = enable_latency ? SLC_FLAG_LATENCY_HIST : 0u;
    opts.prealloc_lease_slots = prealloc_lease_slots;
    opts.max_cancel_groups = max_cancel_groups;

    slc_gate_t g = NULL;
    rc = slc_gate_create_ex(eng_ctrl->engine, &opts, &g);
    slc_py_guard_leave(&eng_ctrl->guard);
    if (rc != SLC_OK) {
        PyMem_RawFree(ctrl);
        slc_py_set_err(st, rc, "slc_gate_create_ex");
        return -1;
    }

    py_engine_ctrl_retain(eng_ctrl);
    ctrl->gate = g;
    ctrl->engine_ctrl = eng_ctrl;
    self->ctrl = ctrl;
    return 0;
}

static PyObject *gate_get_closed(PySluiceGate *self, void *Py_UNUSED(closure)) {
    py_gate_ctrl_t *ctrl = self->ctrl;
    return PyBool_FromLong((ctrl == NULL || slc_py_guard_is_closed(&ctrl->guard)) ? 1 : 0);
}

static PyObject *gate_acquire(PySluiceGate *self, PyObject *args, PyObject *kwds) {
    static char *kwlist[] = {"est_bytes", "cls", "ordinal", "group", NULL};
    long long est_bytes = 0;
    unsigned int cls = SLC_LANE_FAST;
    unsigned int ordinal = 0u;
    PyObject *grp_obj = Py_None;
    sluice_mod_state_t *st = slc_py_state_from_obj((PyObject *)self);

    if (!PyArg_ParseTupleAndKeywords(args, kwds, "L|IIO:acquire", kwlist,
                                     &est_bytes, &cls, &ordinal, &grp_obj)) {
        return NULL;
    }
    py_group_ctrl_t *grp_ctrl = NULL;
    if (grp_obj != Py_None) {
        if (!PyObject_TypeCheck(grp_obj, st->group_type)) {
            PyErr_SetString(PyExc_TypeError, "group must be a sluice.TaskGroup or None");
            return NULL;
        }
        grp_ctrl = ((PySluiceGroup *)grp_obj)->ctrl;
    }
    py_gate_ctrl_t *ctrl = self->ctrl;
    if (ctrl == NULL || !slc_py_guard_enter(&ctrl->guard)) {
        return slc_py_set_closed_err(st, "ByteGate is closed");
    }
    if (grp_obj != Py_None && (grp_ctrl == NULL || !slc_py_guard_enter(&grp_ctrl->guard))) {
        slc_py_guard_leave(&ctrl->guard);
        return slc_py_set_closed_err(st, "TaskGroup is closed");
    }

    slc_lease_token_t tok = 0u;
    slc_err_t rc;
    Py_BEGIN_ALLOW_THREADS
    rc = slc_gate_acquire_sync(ctrl->gate, grp_ctrl ? grp_ctrl->grp : NULL, ordinal,
                               (slc_lane_class_t)cls, (int64_t)est_bytes, &tok);
    Py_END_ALLOW_THREADS
    if (grp_ctrl != NULL) {
        slc_py_guard_leave(&grp_ctrl->guard);
    }
    slc_py_guard_leave(&ctrl->guard);

    if (rc != SLC_OK) {
        return slc_py_set_err(st, rc, "slc_gate_acquire_sync");
    }
    PyObject *lease = slc_py_lease_new(st, ctrl, tok);
    if (lease == NULL) {
        py_gate_ctrl_release_token_blocking(ctrl, tok);
        return NULL;
    }
    return lease;
}

static PyObject *gate_try_acquire(PySluiceGate *self, PyObject *args, PyObject *kwds) {
    static char *kwlist[] = {"est_bytes", "cls", "ordinal", "group", NULL};
    long long est_bytes = 0;
    unsigned int cls = SLC_LANE_FAST;
    unsigned int ordinal = 0u;
    PyObject *grp_obj = Py_None;
    sluice_mod_state_t *st = slc_py_state_from_obj((PyObject *)self);

    if (!PyArg_ParseTupleAndKeywords(args, kwds, "L|IIO:try_acquire", kwlist,
                                     &est_bytes, &cls, &ordinal, &grp_obj)) {
        return NULL;
    }
    py_group_ctrl_t *grp_ctrl = NULL;
    if (grp_obj != Py_None) {
        if (!PyObject_TypeCheck(grp_obj, st->group_type)) {
            PyErr_SetString(PyExc_TypeError, "group must be a sluice.TaskGroup or None");
            return NULL;
        }
        grp_ctrl = ((PySluiceGroup *)grp_obj)->ctrl;
    }
    py_gate_ctrl_t *ctrl = self->ctrl;
    if (ctrl == NULL || !slc_py_guard_enter(&ctrl->guard)) {
        return slc_py_set_closed_err(st, "ByteGate is closed");
    }
    if (grp_obj != Py_None && (grp_ctrl == NULL || !slc_py_guard_enter(&grp_ctrl->guard))) {
        slc_py_guard_leave(&ctrl->guard);
        return slc_py_set_closed_err(st, "TaskGroup is closed");
    }
    slc_lease_token_t tok = 0u;
    slc_err_t rc = slc_gate_try_acquire(ctrl->gate, grp_ctrl ? grp_ctrl->grp : NULL, ordinal,
                                        (slc_lane_class_t)cls, (int64_t)est_bytes, &tok);
    if (grp_ctrl != NULL) {
        slc_py_guard_leave(&grp_ctrl->guard);
    }
    slc_py_guard_leave(&ctrl->guard);
    if (rc == SLC_ERR_BUSY) {
        Py_RETURN_NONE;
    }
    if (rc != SLC_OK) {
        return slc_py_set_err(st, rc, "slc_gate_try_acquire");
    }
    PyObject *lease = slc_py_lease_new(st, ctrl, tok);
    if (lease == NULL) {
        py_gate_ctrl_release_token_blocking(ctrl, tok);
        return NULL;
    }
    return lease;
}

static PyObject *gate_acquire_async_cq(PySluiceGate *self, PyObject *args, PyObject *kwds) {
    static char *kwlist[] = {
        "est_bytes", "cq", "op_id", "cls", "ordinal",
        "priority_key", "queue_deadline_ms", "trace_id", "group", NULL
    };
    long long est_bytes = 0;
    PyObject *cq_obj = NULL;
    unsigned long long op_id = 0ULL;
    unsigned int cls = SLC_LANE_FAST;
    unsigned int ordinal = 0u;
    unsigned long long priority_key = (unsigned long long)SLC_LANE_PRIO_DEFAULT;
    unsigned long long queue_deadline_ms = 0ULL;
    unsigned long long trace_id = 0ULL;
    PyObject *grp_obj = Py_None;
    sluice_mod_state_t *st = slc_py_state_from_obj((PyObject *)self);

    if (!PyArg_ParseTupleAndKeywords(
            args, kwds, "LOK|IIKKKO:_acquire_async_cq", kwlist,
            &est_bytes, &cq_obj, &op_id, &cls, &ordinal,
            &priority_key, &queue_deadline_ms, &trace_id, &grp_obj)) {
        return NULL;
    }
    if (!PyObject_TypeCheck(cq_obj, st->cq_type)) {
        PyErr_SetString(PyExc_TypeError, "cq must be a sluice.CompletionQueue");
        return NULL;
    }
    py_group_ctrl_t *grp_ctrl = NULL;
    if (grp_obj != Py_None) {
        if (!PyObject_TypeCheck(grp_obj, st->group_type)) {
            PyErr_SetString(PyExc_TypeError, "group must be a sluice.TaskGroup or None");
            return NULL;
        }
        grp_ctrl = ((PySluiceGroup *)grp_obj)->ctrl;
    }
    if (op_id == 0ULL || op_id == (unsigned long long)PY_CQ_INTERNAL_FENCE_TAG) {
        PyErr_SetString(PyExc_ValueError, "invalid op_id");
        return NULL;
    }

    py_gate_ctrl_t *ctrl = self->ctrl;
    py_cq_ctrl_t *cq_ctrl = ((PySluiceCQ *)cq_obj)->ctrl;
    if (ctrl == NULL || !slc_py_guard_enter(&ctrl->guard)) {
        return slc_py_set_closed_err(st, "ByteGate is closed");
    }
    if (cq_ctrl == NULL || !slc_py_guard_enter(&cq_ctrl->guard)) {
        slc_py_guard_leave(&ctrl->guard);
        return slc_py_set_closed_err(st, "CompletionQueue is closed");
    }
    if (grp_obj != Py_None && (grp_ctrl == NULL || !slc_py_guard_enter(&grp_ctrl->guard))) {
        slc_py_guard_leave(&cq_ctrl->guard);
        slc_py_guard_leave(&ctrl->guard);
        return slc_py_set_closed_err(st, "TaskGroup is closed");
    }

    PySluiceOpBox *box = slc_py_op_box_new(st, cq_ctrl, (void *)ctrl,
                                           (uint64_t)op_id, PY_OP_KIND_GATE);
    if (box == NULL) {
        if (grp_ctrl != NULL) slc_py_guard_leave(&grp_ctrl->guard);
        slc_py_guard_leave(&cq_ctrl->guard);
        slc_py_guard_leave(&ctrl->guard);
        return NULL;
    }

    py_op_pin_t *pin = box->pin;
    if (grp_ctrl != NULL) {
        py_group_ctrl_retain(grp_ctrl);
        pin->group_ctrl = grp_ctrl;
    }
    /* Retain CQ-owned pin ref BEFORE submitting so concurrent cq.drain() cannot UAF. */
    py_op_pin_retain(pin);

    slc_op_attrs_t attrs;
    slc_err_t rc = slc_op_attrs_init(&attrs, sizeof(attrs));
    if (rc == SLC_OK) {
        attrs.priority_key = (uint64_t)priority_key;
        attrs.queue_deadline_ms = (uint64_t)queue_deadline_ms;
        attrs.cq_or_null = cq_ctrl->cq;
        attrs.user_tag = (uint64_t)op_id;
        attrs.trace_id = (uint64_t)trace_id;
    }

    slc_lease_token_t tok = 0u;
    slc_op_t op = NULL;
    if (rc == SLC_OK) {
        rc = slc_gate_acquire_async_ex(
            ctrl->gate, grp_ctrl ? grp_ctrl->grp : NULL, ordinal, (slc_lane_class_t)cls,
            (int64_t)est_bytes, &attrs, &pin->storage, NULL, (void *)pin, &tok, &op);
    }
    if (grp_ctrl != NULL) slc_py_guard_leave(&grp_ctrl->guard);
    slc_py_guard_leave(&cq_ctrl->guard);
    slc_py_guard_leave(&ctrl->guard);

    if (rc == SLC_OK) {
        atomic_store_explicit(&pin->drained, 1u, memory_order_release);
        py_op_pin_release(pin); /* release unused CQ ref */
        Py_DECREF(box);
        PyObject *lease = slc_py_lease_new(st, ctrl, tok);
        if (lease == NULL) {
            py_gate_ctrl_release_token_blocking(ctrl, tok);
            return NULL;
        }
        PyObject *res = PyTuple_Pack(2, lease, Py_None);
        Py_DECREF(lease);
        return res;
    }
    if (rc == SLC_PENDING) {
        atomic_store_explicit(&pin->op, (uintptr_t)op, memory_order_release);
        PyObject *res = PyTuple_Pack(2, Py_None, (PyObject *)box);
        Py_DECREF(box);
        return res;
    }

    atomic_store_explicit(&pin->drained, 1u, memory_order_release);
    py_op_pin_release(pin); /* release unused CQ ref */
    Py_DECREF(box);
    return slc_py_set_err(st, rc, "slc_gate_acquire_async_ex");
}

static PyObject *gate_set_budget(PySluiceGate *self, PyObject *args) {
    long long total_bytes = 0;
    long long fast_reserve_bytes = 0;
    sluice_mod_state_t *st = slc_py_state_from_obj((PyObject *)self);
    if (!PyArg_ParseTuple(args, "LL:set_budget", &total_bytes, &fast_reserve_bytes)) {
        return NULL;
    }
    py_gate_ctrl_t *ctrl = self->ctrl;
    if (ctrl == NULL || !slc_py_guard_enter(&ctrl->guard)) {
        return slc_py_set_closed_err(st, "ByteGate is closed");
    }
    slc_err_t rc;
    Py_BEGIN_ALLOW_THREADS
    rc = slc_gate_set_budget(ctrl->gate, (int64_t)total_bytes, (int64_t)fast_reserve_bytes);
    Py_END_ALLOW_THREADS
    slc_py_guard_leave(&ctrl->guard);
    if (rc != SLC_OK) {
        return slc_py_set_err(st, rc, "slc_gate_set_budget");
    }
    Py_RETURN_NONE;
}

static PyObject *gate_stats(PySluiceGate *self, PyObject *Py_UNUSED(ignored)) {
    sluice_mod_state_t *st = slc_py_state_from_obj((PyObject *)self);
    py_gate_ctrl_t *ctrl = self->ctrl;
    if (ctrl == NULL || !slc_py_guard_enter(&ctrl->guard)) {
        return slc_py_set_closed_err(st, "ByteGate is closed");
    }
    slc_gate_stats_t s;
    memset(&s, 0, sizeof(s));
    s.struct_size = (uint32_t)sizeof(s);
    s.abi_version = SLC_GATE_STATS_ABI_VERSION;
    slc_err_t rc = slc_gate_get_stats(ctrl->gate, &s);
    slc_py_guard_leave(&ctrl->guard);
    if (rc != SLC_OK) {
        return slc_py_set_err(st, rc, "slc_gate_get_stats");
    }
    PyObject *d = PyDict_New();
    if (d == NULL) return NULL;
    if (dict_set_i64_gl(d, "total_bytes", s.total_bytes) < 0 ||
        dict_set_i64_gl(d, "fast_reserve_bytes", s.fast_reserve_bytes) < 0 ||
        dict_set_i64_gl(d, "used_bytes", s.used_bytes) < 0 ||
        dict_set_u64_gl(d, "active_leases", s.active_leases) < 0 ||
        dict_set_u64_gl(d, "queued_fast", s.queued_fast) < 0 ||
        dict_set_u64_gl(d, "queued_slow", s.queued_slow) < 0 ||
        dict_set_u64_gl(d, "total_grants", s.total_grants) < 0 ||
        dict_set_u64_gl(d, "total_cancellations", s.total_cancellations) < 0 ||
        dict_set_u64_gl(d, "fast_skips_observed", s.fast_skips_observed) < 0 ||
        dict_set_i64_gl(d, "used_slow_bytes", s.used_slow_bytes) < 0 ||
        dict_set_i64_gl(d, "queued_bytes", s.queued_bytes) < 0 ||
        dict_set_u64_gl(d, "total_overloaded", s.total_overloaded) < 0 ||
        dict_set_u64_gl(d, "total_deadline_expired", s.total_deadline_expired) < 0) {
        Py_DECREF(d);
        return NULL;
    }
    return d;
}

static PyObject *gate_latency(PySluiceGate *self, PyObject *Py_UNUSED(ignored)) {
    sluice_mod_state_t *st = slc_py_state_from_obj((PyObject *)self);
    py_gate_ctrl_t *ctrl = self->ctrl;
    if (ctrl == NULL || !slc_py_guard_enter(&ctrl->guard)) {
        return slc_py_set_closed_err(st, "ByteGate is closed");
    }
    slc_latency_hist_t h;
    memset(&h, 0, sizeof(h));
    h.struct_size = (uint32_t)sizeof(h);
    h.abi_version = SLC_LATENCY_HIST_ABI_VERSION;
    slc_err_t rc = slc_gate_get_latency(ctrl->gate, &h);
    slc_py_guard_leave(&ctrl->guard);
    if (rc != SLC_OK) {
        return slc_py_set_err(st, rc, "slc_gate_get_latency");
    }
    return slc_py_latency_hist_to_dict(&h);
}

static PyObject *gate_close(PySluiceGate *self, PyObject *Py_UNUSED(ignored)) {
    sluice_mod_state_t *st = slc_py_state_from_obj((PyObject *)self);
    py_gate_ctrl_t *ctrl = self->ctrl;
    if (ctrl == NULL) {
        Py_RETURN_NONE;
    }
    slc_py_close_state_t cs = slc_py_guard_try_begin_close(&ctrl->guard);
    if (cs == SLC_PY_CLOSE_ALREADY_CLOSED) {
        Py_RETURN_NONE;
    }
    if (cs != SLC_PY_CLOSE_BEGIN) {
        return slc_py_set_err(st, SLC_ERR_BUSY,
                              "cannot close ByteGate while concurrent operations are in flight");
    }
    slc_err_t rc = slc_gate_destroy(ctrl->gate);
    if (rc == SLC_OK || rc == SLC_ERR_FORK_POISONED) {
        ctrl->gate = NULL;
        py_engine_ctrl_t *ec = ctrl->engine_ctrl;
        ctrl->engine_ctrl = NULL;
        slc_py_guard_finish_closed(&ctrl->guard);
        py_engine_ctrl_release(ec);
        Py_RETURN_NONE;
    }
    slc_py_guard_abort_close(&ctrl->guard);
    return slc_py_set_err(st, rc, "slc_gate_destroy");
}

static PyObject *gate_enter(PySluiceGate *self, PyObject *Py_UNUSED(ignored)) {
    return Py_NewRef((PyObject *)self);
}

static PyObject *gate_exit(PySluiceGate *self, PyObject *Py_UNUSED(args)) {
    PyObject *r = gate_close(self, NULL);
    if (r == NULL) return NULL;
    Py_DECREF(r);
    Py_RETURN_NONE;
}

static PyGetSetDef gate_getset[] = {
    {"closed", (getter)gate_get_closed, NULL, "True if ByteGate has been closed", NULL},
    {NULL, NULL, NULL, NULL, NULL}
};

static PyObject *gate_wrap_lease(PySluiceGate *self, PyObject *args) {
    unsigned long long tok = 0ULL;
    sluice_mod_state_t *st = slc_py_state_from_obj((PyObject *)self);
    if (!PyArg_ParseTuple(args, "K:_wrap_lease", &tok)) {
        return NULL;
    }
    if (tok == 0ULL) {
        PyErr_SetString(PyExc_ValueError, "lease token must be non-zero");
        return NULL;
    }
    if (self->ctrl == NULL) {
        return slc_py_set_closed_err(st, "ByteGate is closed");
    }
    return slc_py_lease_new(st, self->ctrl, (slc_lease_token_t)tok);
}

static PyObject *gate_release_batch(PySluiceGate *self, PyObject *arg) {
    sluice_mod_state_t *st = slc_py_state_from_obj((PyObject *)self);
    py_gate_ctrl_t *ctrl = self->ctrl;
    if (ctrl == NULL || !slc_py_guard_enter(&ctrl->guard)) {
        return slc_py_set_closed_err(st, "ByteGate is closed");
    }

    /* Immutable tuple snapshot: 3.13t-safe locking for mutable lists, O(1) for tuples,
     * and guarantees every Lease in objs[] remains strongly referenced across GIL release. */
    PyObject *tup = PySequence_Tuple(arg);
    if (tup == NULL) {
        slc_py_guard_leave(&ctrl->guard);
        return NULL;
    }
    Py_ssize_t n = PyTuple_Size(tup);
    if (n < 0) {
        Py_DECREF(tup);
        slc_py_guard_leave(&ctrl->guard);
        return NULL;
    }
    if (n == 0) {
        Py_DECREF(tup);
        slc_py_guard_leave(&ctrl->guard);
        return PyLong_FromSize_t(0u);
    }

    /* Phase 1: Validate all elements before mutating any Lease token. */
    for (Py_ssize_t i = 0; i < n; ++i) {
        PyObject *item = PyTuple_GetItem(tup, i);
        if (item == NULL) {
            Py_DECREF(tup);
            slc_py_guard_leave(&ctrl->guard);
            return NULL;
        }
        if (!PyObject_TypeCheck(item, st->lease_type)) {
            Py_DECREF(tup);
            slc_py_guard_leave(&ctrl->guard);
            PyErr_SetString(PyExc_TypeError, "leases must contain only sluice.Lease instances");
            return NULL;
        }
        PySluiceLease *ls = (PySluiceLease *)item;
        if (ls->gate_ctrl != NULL && ls->gate_ctrl != ctrl) {
            Py_DECREF(tup);
            slc_py_guard_leave(&ctrl->guard);
            PyErr_SetString(PyExc_ValueError, "Lease belongs to a different ByteGate");
            return NULL;
        }
    }

    slc_lease_token_t stack_toks[64];
    PySluiceLease *stack_objs[64];
    slc_lease_token_t *toks = stack_toks;
    PySluiceLease **objs = stack_objs;

    if ((size_t)n > 64u) {
        toks = (slc_lease_token_t *)PyMem_Malloc((size_t)n * sizeof(slc_lease_token_t));
        objs = (PySluiceLease **)PyMem_Malloc((size_t)n * sizeof(PySluiceLease *));
        if (toks == NULL || objs == NULL) {
            if (toks != NULL && toks != stack_toks) PyMem_Free(toks);
            if (objs != NULL && objs != stack_objs) PyMem_Free(objs);
            Py_DECREF(tup);
            slc_py_guard_leave(&ctrl->guard);
            return PyErr_NoMemory();
        }
    }

    /* Phase 2: Atomically claim active tokens (idempotent on already-released leases). */
    size_t n_active = 0u;
    for (Py_ssize_t i = 0; i < n; ++i) {
        PySluiceLease *ls = (PySluiceLease *)PyTuple_GetItem(tup, i);
        uint64_t tok = atomic_exchange_explicit(&ls->token, UINT64_C(0), memory_order_acq_rel);
        if (tok != UINT64_C(0)) {
            toks[n_active] = (slc_lease_token_t)tok;
            objs[n_active] = ls;
            ++n_active;
        }
    }

    size_t released = 0u;
    slc_err_t rc = SLC_OK;
    if (n_active > 0u) {
        Py_BEGIN_ALLOW_THREADS
        rc = slc_gate_release_batch(ctrl->gate, toks, n_active, &released);
        Py_END_ALLOW_THREADS
    }

    /* Phase 3: Restore unprocessed suffix tokens on error so active leases never leak. */
    if (rc != SLC_OK && released < n_active) {
        size_t restore_start = (rc == SLC_ERR_INVALID_ARG) ? (released + 1u) : released;
        for (size_t i = restore_start; i < n_active; ++i) {
            uint64_t expected = UINT64_C(0);
            (void)atomic_compare_exchange_strong_explicit(
                &objs[i]->token, &expected, (uint64_t)toks[i],
                memory_order_release, memory_order_relaxed);
        }
    }

    if (toks != stack_toks) PyMem_Free(toks);
    if (objs != stack_objs) PyMem_Free(objs);
    Py_DECREF(tup);
    slc_py_guard_leave(&ctrl->guard);

    if (rc != SLC_OK) {
        return slc_py_set_err(st, rc, "slc_gate_release_batch");
    }
    return PyLong_FromSize_t(released);
}

static PyMethodDef gate_methods[] = {
    {"acquire", SLC_PY_CFUNC(gate_acquire), METH_VARARGS | METH_KEYWORDS,
     "Blocking GIL-released byte lease acquire"},
    {"try_acquire", SLC_PY_CFUNC(gate_try_acquire), METH_VARARGS | METH_KEYWORDS,
     "Non-blocking byte lease probe (returns Lease or None)"},
    {"release_batch", SLC_PY_CFUNC(gate_release_batch), METH_O,
     "Single-lock batch release of Lease sequence -> released count (SLUICE_1.10)"},
    {"_acquire_async_cq", SLC_PY_CFUNC(gate_acquire_async_cq), METH_VARARGS | METH_KEYWORDS,
     "Internal CQ-backed async acquire returning (Lease, None) or (None, _OpBox)"},
    {"_wrap_lease", SLC_PY_CFUNC(gate_wrap_lease), METH_VARARGS,
     "Internal: wrap a CQ-drained lease token in an RAII Lease object"},
    {"set_budget", SLC_PY_CFUNC(gate_set_budget), METH_VARARGS,
     "Dynamically update (total_bytes, fast_reserve_bytes)"},
    {"stats", SLC_PY_CFUNC(gate_stats), METH_NOARGS, "Return lock-free ByteGate stats dict"},
    {"latency", SLC_PY_CFUNC(gate_latency), METH_NOARGS, "Return ByteGate wait latency histogram dict"},
    {"close", SLC_PY_CFUNC(gate_close), METH_NOARGS, "Destroy the ByteGate handle"},
    {"__enter__", SLC_PY_CFUNC(gate_enter), METH_NOARGS, "Enter context manager"},
    {"__exit__", SLC_PY_CFUNC(gate_exit), METH_VARARGS, "Exit context manager"},
    {NULL, NULL, 0, NULL}
};

static PyType_Slot gate_slots[] = {
    {Py_tp_doc, (void *)"Sluice ByteGate admission control handle"},
    {Py_tp_new, (void *)(uintptr_t)gate_new},
    {Py_tp_init, (void *)(uintptr_t)gate_init},
    {Py_tp_dealloc, (void *)(uintptr_t)gate_dealloc},
    {Py_tp_traverse, (void *)(uintptr_t)gate_traverse},
    {Py_tp_clear, (void *)(uintptr_t)gate_clear},
    {Py_tp_getset, gate_getset},
    {Py_tp_methods, gate_methods},
    {0, NULL}
};

PyType_Spec slc_py_gate_spec = {
    .name = "sluice._sluice_ext.ByteGate",
    .basicsize = sizeof(PySluiceGate),
    .itemsize = 0,
    .flags = SLC_PY_BASE_TPFLAGS,
    .slots = gate_slots,
};

/* --------------------------------------------------------------------------
 * ResourceLane control block helpers
 * -------------------------------------------------------------------------- */
void py_lane_ctrl_release(py_lane_ctrl_t *c) {
    if (c == NULL) {
        return;
    }
    if (atomic_fetch_sub_explicit(&c->refcnt, 1u, memory_order_acq_rel) != 1u) {
        return;
    }
    if (c->lane != NULL) {
        slc_lane_t ln = c->lane;
        c->lane = NULL;
        (void)slc_lane_destroy(ln);
        slc_py_guard_finish_closed(&c->guard);
    }
    py_engine_ctrl_t *ec = c->engine_ctrl;
    c->engine_ctrl = NULL;
    py_engine_ctrl_release(ec);
    PyMem_RawFree(c);
}

void py_lane_ctrl_release_token_blocking(py_lane_ctrl_t *c, slc_permit_token_t tok) {
    if (c == NULL || tok == UINT64_C(0)) {
        return;
    }
    for (;;) {
        if (slc_py_guard_enter(&c->guard)) {
            (void)slc_lane_release_permit(c->lane, tok);
            slc_py_guard_leave(&c->guard);
            return;
        }
        if (slc_py_guard_is_closed(&c->guard)) {
            return;
        }
        Py_BEGIN_ALLOW_THREADS
        slc_py_sleep_ms(1u);
        Py_END_ALLOW_THREADS
    }
}

/* --------------------------------------------------------------------------
 * Permit
 * -------------------------------------------------------------------------- */
static int permit_traverse(PySluicePermit *self, visitproc visit, void *arg) {
    Py_VISIT(Py_TYPE((PyObject *)self));
    return 0;
}

static int permit_clear(PySluicePermit *self) {
    py_lane_ctrl_t *ctrl = self->lane_ctrl;
    if (ctrl != NULL &&
        atomic_load_explicit(&self->token, memory_order_acquire) != UINT64_C(0)) {
        if (slc_py_guard_enter(&ctrl->guard)) {
            uint64_t tok = atomic_exchange_explicit(&self->token, UINT64_C(0), memory_order_acq_rel);
            if (tok != UINT64_C(0)) {
                (void)slc_lane_release_permit(ctrl->lane, (slc_permit_token_t)tok);
            }
            slc_py_guard_leave(&ctrl->guard);
        }
        /* If guard_enter failed (transient CLOSING), keep token & lane_ctrl intact for dealloc. */
    }
    return 0;
}

static void permit_dealloc(PySluicePermit *self) {
    PyObject_GC_UnTrack(self);
    PyObject *exc_t = NULL, *exc_v = NULL, *exc_tb = NULL;
    PyErr_Fetch(&exc_t, &exc_v, &exc_tb);
    py_lane_ctrl_t *ctrl = self->lane_ctrl;
    self->lane_ctrl = NULL;
    if (ctrl != NULL) {
        if (atomic_load_explicit(&self->token, memory_order_acquire) != UINT64_C(0)) {
            for (;;) {
                if (slc_py_guard_enter(&ctrl->guard)) {
                    uint64_t tok = atomic_exchange_explicit(&self->token, UINT64_C(0), memory_order_acq_rel);
                    if (tok != UINT64_C(0)) {
                        (void)slc_lane_release_permit(ctrl->lane, (slc_permit_token_t)tok);
                    }
                    slc_py_guard_leave(&ctrl->guard);
                    break;
                }
                if (slc_py_guard_is_closed(&ctrl->guard)) {
                    atomic_store_explicit(&self->token, UINT64_C(0), memory_order_release);
                    break;
                }
                Py_BEGIN_ALLOW_THREADS
                slc_py_sleep_ms(1u);
                Py_END_ALLOW_THREADS
            }
        }
        py_lane_ctrl_release(ctrl);
    }
    PyErr_Restore(exc_t, exc_v, exc_tb);
    PyTypeObject *tp = Py_TYPE((PyObject *)self);
    slc_py_type_free(tp, (PyObject *)self);
    Py_DECREF(tp);
}

PyObject *slc_py_permit_new(sluice_mod_state_t *st, py_lane_ctrl_t *lane_ctrl, const slc_lane_permit_t *p) {
    PySluicePermit *self = (PySluicePermit *)slc_py_type_alloc(st->permit_type, 0);
    if (self == NULL) {
        return NULL;
    }
    atomic_init(&self->token, (uint64_t)p->token);
    self->permit_id = p->permit_id;
    py_lane_ctrl_retain(lane_ctrl);
    self->lane_ctrl = lane_ctrl;
    return (PyObject *)self;
}

static PyObject *permit_get_token(PySluicePermit *self, void *Py_UNUSED(closure)) {
    return PyLong_FromUnsignedLongLong(atomic_load_explicit(&self->token, memory_order_acquire));
}

static PyObject *permit_get_permit_id(PySluicePermit *self, void *Py_UNUSED(closure)) {
    return PyLong_FromUnsignedLong(self->permit_id);
}

static PyObject *permit_get_active(PySluicePermit *self, void *Py_UNUSED(closure)) {
    uint64_t tok = atomic_load_explicit(&self->token, memory_order_acquire);
    return PyBool_FromLong(tok != UINT64_C(0) ? 1 : 0);
}

static PyObject *permit_release(PySluicePermit *self, PyObject *Py_UNUSED(ignored)) {
    sluice_mod_state_t *st = slc_py_state_from_obj((PyObject *)self);
    py_lane_ctrl_t *ctrl = self->lane_ctrl;
    if (atomic_load_explicit(&self->token, memory_order_acquire) == UINT64_C(0) ||
        ctrl == NULL) {
        Py_RETURN_FALSE;
    }
    if (!slc_py_guard_enter(&ctrl->guard)) {
        return slc_py_set_closed_err(st, "ResourceLane is closed");
    }
    uint64_t tok = atomic_exchange_explicit(&self->token, UINT64_C(0), memory_order_acq_rel);
    if (tok == UINT64_C(0)) {
        slc_py_guard_leave(&ctrl->guard);
        Py_RETURN_FALSE;
    }
    slc_err_t rc;
    Py_BEGIN_ALLOW_THREADS
    rc = slc_lane_release_permit(ctrl->lane, (slc_permit_token_t)tok);
    Py_END_ALLOW_THREADS
    slc_py_guard_leave(&ctrl->guard);
    if (rc != SLC_OK) {
        return slc_py_set_err(st, rc, "slc_lane_release_permit");
    }
    Py_RETURN_TRUE;
}

static PyObject *permit_enter(PySluicePermit *self, PyObject *Py_UNUSED(ignored)) {
    return Py_NewRef((PyObject *)self);
}

static PyObject *permit_exit(PySluicePermit *self, PyObject *Py_UNUSED(args)) {
    PyObject *r = permit_release(self, NULL);
    if (r == NULL) return NULL;
    Py_DECREF(r);
    Py_RETURN_NONE;
}

static PyGetSetDef permit_getset[] = {
    {"token", (getter)permit_get_token, NULL, "One-shot permit token (0 if released)", NULL},
    {"permit_id", (getter)permit_get_permit_id, NULL, "Permit slot index in [0, capacity_k)", NULL},
    {"active", (getter)permit_get_active, NULL, "True while the permit has not been released", NULL},
    {NULL, NULL, NULL, NULL, NULL}
};

static PyMethodDef permit_methods[] = {
    {"release", SLC_PY_CFUNC(permit_release), METH_NOARGS, "Idempotently release the permit"},
    {"__enter__", SLC_PY_CFUNC(permit_enter), METH_NOARGS, "Enter context manager"},
    {"__exit__", SLC_PY_CFUNC(permit_exit), METH_VARARGS, "Exit context manager"},
    {NULL, NULL, 0, NULL}
};

static PyType_Slot permit_slots[] = {
    {Py_tp_doc, (void *)"RAII ResourceLane Permit handle (Token Mode)"},
    {Py_tp_dealloc, (void *)(uintptr_t)permit_dealloc},
    {Py_tp_traverse, (void *)(uintptr_t)permit_traverse},
    {Py_tp_clear, (void *)(uintptr_t)permit_clear},
    {Py_tp_getset, permit_getset},
    {Py_tp_methods, permit_methods},
    {0, NULL}
};

PyType_Spec slc_py_permit_spec = {
    .name = "sluice._sluice_ext.Permit",
    .basicsize = sizeof(PySluicePermit),
    .itemsize = 0,
    .flags = SLC_PY_BASE_TPFLAGS,
    .slots = permit_slots,
};

/* --------------------------------------------------------------------------
 * Sync one-shot wake helper for ResourceLane.acquire_permit()
 * Strictly zero Python C-API and zero slc_* calls inside wake_fn.
 * -------------------------------------------------------------------------- */
typedef struct sync_permit_waiter_s {
#if defined(_WIN32)
    CRITICAL_SECTION   mu;
    CONDITION_VARIABLE cv;
#else
    pthread_mutex_t    mu;
    pthread_cond_t     cv;
    pid_t              owner_pid;
#endif
    int                woken;
} sync_permit_waiter_t;

static void sync_permit_wake_fn(void *ctx) {
    sync_permit_waiter_t *w = (sync_permit_waiter_t *)ctx;
#if defined(_WIN32)
    EnterCriticalSection(&w->mu);
    w->woken = 1;
    WakeConditionVariable(&w->cv);
    LeaveCriticalSection(&w->mu);
#else
    if (getpid() != w->owner_pid) {
        return;
    }
    pthread_mutex_lock(&w->mu);
    w->woken = 1;
    pthread_cond_signal(&w->cv);
    pthread_mutex_unlock(&w->mu);
#endif
}

static int sync_permit_waiter_init(sync_permit_waiter_t *w) {
    memset(w, 0, sizeof(*w));
#if defined(_WIN32)
    InitializeCriticalSection(&w->mu);
    InitializeConditionVariable(&w->cv);
    return 0;
#else
    w->owner_pid = getpid();
    if (pthread_mutex_init(&w->mu, NULL) != 0) {
        return -1;
    }
    if (pthread_cond_init(&w->cv, NULL) != 0) {
        pthread_mutex_destroy(&w->mu);
        return -1;
    }
    return 0;
#endif
}

static void sync_permit_waiter_destroy(sync_permit_waiter_t *w) {
#if defined(_WIN32)
    DeleteCriticalSection(&w->mu);
#else
    pthread_cond_destroy(&w->cv);
    pthread_mutex_destroy(&w->mu);
#endif
}

static void sync_permit_waiter_wait(sync_permit_waiter_t *w) {
#if defined(_WIN32)
    EnterCriticalSection(&w->mu);
    while (!w->woken) {
        SleepConditionVariableCS(&w->cv, &w->mu, INFINITE);
    }
    w->woken = 0;
    LeaveCriticalSection(&w->mu);
#else
    pthread_mutex_lock(&w->mu);
    while (!w->woken) {
        pthread_cond_wait(&w->cv, &w->mu);
    }
    w->woken = 0;
    pthread_mutex_unlock(&w->mu);
#endif
}

/* --------------------------------------------------------------------------
 * ResourceLane (Token Mode only — zero Python callbacks on Sluice threads)
 * -------------------------------------------------------------------------- */
static int lane_traverse(PySluiceLane *self, visitproc visit, void *arg) {
    Py_VISIT(Py_TYPE((PyObject *)self));
    return 0;
}

static int lane_clear(PySluiceLane *Py_UNUSED(self)) {
    return 0;
}

static void lane_dealloc(PySluiceLane *self) {
    PyObject_GC_UnTrack(self);
    PyObject *exc_t = NULL, *exc_v = NULL, *exc_tb = NULL;
    PyErr_Fetch(&exc_t, &exc_v, &exc_tb);
    py_lane_ctrl_t *ctrl = self->ctrl;
    self->ctrl = NULL;
    if (ctrl != NULL) {
        py_lane_ctrl_release(ctrl);
    }
    PyErr_Restore(exc_t, exc_v, exc_tb);
    PyTypeObject *tp = Py_TYPE((PyObject *)self);
    slc_py_type_free(tp, (PyObject *)self);
    Py_DECREF(tp);
}

static PyObject *lane_new(PyTypeObject *type, PyObject *Py_UNUSED(args), PyObject *Py_UNUSED(kwds)) {
    PySluiceLane *self = (PySluiceLane *)slc_py_type_alloc(type, 0);
    if (self != NULL) {
        self->ctrl = NULL;
    }
    return (PyObject *)self;
}

static int lane_init(PySluiceLane *self, PyObject *args, PyObject *kwds) {
    static char *kwlist[] = {
        "engine",
        "capacity_k",
        "fast_reserve_k",
        "max_waiters_total",
        "max_waiters_slow",
        "deadline_mode",
        "enable_latency_hist",
        "max_cancel_groups",
        NULL
    };
    PyObject *eng_obj = NULL;
    unsigned int capacity_k = 0u;
    unsigned int fast_reserve_k = 0u;
    unsigned int max_waiters_total = 0u;
    unsigned int max_waiters_slow = 0u;
    unsigned int deadline_mode = SLC_DEADLINE_MODE_LAZY;
    int enable_latency = 0;
    unsigned int max_cancel_groups = 0u;

    sluice_mod_state_t *st = slc_py_state_from_obj((PyObject *)self);
    if (self->ctrl != NULL) {
        PyErr_SetString(PyExc_RuntimeError, "ResourceLane is already initialized");
        return -1;
    }
    if (!PyArg_ParseTupleAndKeywords(
            args, kwds, "OI|IIIIpI:ResourceLane", kwlist,
            &eng_obj, &capacity_k, &fast_reserve_k,
            &max_waiters_total, &max_waiters_slow,
            &deadline_mode, &enable_latency, &max_cancel_groups)) {
        return -1;
    }
    if (!PyObject_TypeCheck(eng_obj, st->engine_type)) {
        PyErr_SetString(PyExc_TypeError, "engine must be a sluice.Engine");
        return -1;
    }

    py_engine_ctrl_t *eng_ctrl = ((PySluiceEngine *)eng_obj)->ctrl;
    if (eng_ctrl == NULL || !slc_py_guard_enter(&eng_ctrl->guard)) {
        slc_py_set_closed_err(st, "Engine is closed");
        return -1;
    }

    py_lane_ctrl_t *ctrl = (py_lane_ctrl_t *)PyMem_RawCalloc(1u, sizeof(py_lane_ctrl_t));
    if (ctrl == NULL) {
        slc_py_guard_leave(&eng_ctrl->guard);
        PyErr_NoMemory();
        return -1;
    }
    atomic_init(&ctrl->refcnt, 1u);
    slc_py_guard_init(&ctrl->guard);
    ctrl->lane = NULL;
    ctrl->engine_ctrl = NULL;

    slc_lane_options_t opts;
    slc_err_t rc = slc_lane_options_init(&opts, sizeof(opts));
    if (rc != SLC_OK) {
        slc_py_guard_leave(&eng_ctrl->guard);
        PyMem_RawFree(ctrl);
        slc_py_set_err(st, rc, "slc_lane_options_init");
        return -1;
    }
    opts.capacity_k = capacity_k;
    opts.fast_reserve_k = fast_reserve_k;
    opts.ops = NULL;
    opts.max_waiters_total = max_waiters_total;
    opts.max_waiters_slow = max_waiters_slow;
    opts.deadline_mode = deadline_mode;
    opts.flags = SLC_LANE_FLAG_PERMIT_TOKEN | (enable_latency ? SLC_FLAG_LATENCY_HIST : 0u);
    opts.max_cancel_groups = max_cancel_groups;

    slc_lane_t ln = NULL;
    rc = slc_lane_create_ex(eng_ctrl->engine, &opts, &ln);
    slc_py_guard_leave(&eng_ctrl->guard);
    if (rc != SLC_OK) {
        PyMem_RawFree(ctrl);
        slc_py_set_err(st, rc, "slc_lane_create_ex");
        return -1;
    }

    py_engine_ctrl_retain(eng_ctrl);
    ctrl->lane = ln;
    ctrl->engine_ctrl = eng_ctrl;
    self->ctrl = ctrl;
    return 0;
}

static PyObject *lane_get_closed(PySluiceLane *self, void *Py_UNUSED(closure)) {
    py_lane_ctrl_t *ctrl = self->ctrl;
    return PyBool_FromLong((ctrl == NULL || slc_py_guard_is_closed(&ctrl->guard)) ? 1 : 0);
}

static PyObject *lane_try_acquire_permit(PySluiceLane *self, PyObject *args, PyObject *kwds) {
    static char *kwlist[] = {"cls", "ordinal", "group", NULL};
    unsigned int cls = SLC_LANE_FAST;
    unsigned int ordinal = 0u;
    PyObject *grp_obj = Py_None;
    sluice_mod_state_t *st = slc_py_state_from_obj((PyObject *)self);

    if (!PyArg_ParseTupleAndKeywords(args, kwds, "|IIO:try_acquire_permit", kwlist,
                                     &cls, &ordinal, &grp_obj)) {
        return NULL;
    }
    py_group_ctrl_t *grp_ctrl = NULL;
    if (grp_obj != Py_None) {
        if (!PyObject_TypeCheck(grp_obj, st->group_type)) {
            PyErr_SetString(PyExc_TypeError, "group must be a sluice.TaskGroup or None");
            return NULL;
        }
        grp_ctrl = ((PySluiceGroup *)grp_obj)->ctrl;
    }
    py_lane_ctrl_t *ctrl = self->ctrl;
    if (ctrl == NULL || !slc_py_guard_enter(&ctrl->guard)) {
        return slc_py_set_closed_err(st, "ResourceLane is closed");
    }
    if (grp_obj != Py_None && (grp_ctrl == NULL || !slc_py_guard_enter(&grp_ctrl->guard))) {
        slc_py_guard_leave(&ctrl->guard);
        return slc_py_set_closed_err(st, "TaskGroup is closed");
    }
    slc_lane_permit_t p;
    memset(&p, 0, sizeof(p));
    slc_err_t rc = slc_lane_try_acquire_permit(ctrl->lane, grp_ctrl ? grp_ctrl->grp : NULL,
                                               ordinal, (slc_lane_class_t)cls, &p);
    if (grp_ctrl != NULL) {
        slc_py_guard_leave(&grp_ctrl->guard);
    }
    slc_py_guard_leave(&ctrl->guard);
    if (rc == SLC_ERR_BUSY) {
        Py_RETURN_NONE;
    }
    if (rc != SLC_OK) {
        return slc_py_set_err(st, rc, "slc_lane_try_acquire_permit");
    }
    PyObject *obj = slc_py_permit_new(st, ctrl, &p);
    if (obj == NULL) {
        py_lane_ctrl_release_token_blocking(ctrl, p.token);
        return NULL;
    }
    return obj;
}

static PyObject *lane_acquire_permit(PySluiceLane *self, PyObject *args, PyObject *kwds) {
    static char *kwlist[] = {
        "cls", "ordinal", "priority_key", "queue_deadline_ms", "trace_id", "group", NULL
    };
    unsigned int cls = SLC_LANE_FAST;
    unsigned int ordinal = 0u;
    unsigned long long priority_key = (unsigned long long)SLC_LANE_PRIO_DEFAULT;
    unsigned long long queue_deadline_ms = 0ULL;
    unsigned long long trace_id = 0ULL;
    PyObject *grp_obj = Py_None;
    sluice_mod_state_t *st = slc_py_state_from_obj((PyObject *)self);

    if (!PyArg_ParseTupleAndKeywords(
            args, kwds, "|IIKKKO:acquire_permit", kwlist,
            &cls, &ordinal, &priority_key, &queue_deadline_ms, &trace_id, &grp_obj)) {
        return NULL;
    }
    py_group_ctrl_t *grp_ctrl = NULL;
    if (grp_obj != Py_None) {
        if (!PyObject_TypeCheck(grp_obj, st->group_type)) {
            PyErr_SetString(PyExc_TypeError, "group must be a sluice.TaskGroup or None");
            return NULL;
        }
        grp_ctrl = ((PySluiceGroup *)grp_obj)->ctrl;
    }
    py_lane_ctrl_t *ctrl = self->ctrl;
    if (ctrl == NULL || !slc_py_guard_enter(&ctrl->guard)) {
        return slc_py_set_closed_err(st, "ResourceLane is closed");
    }
    if (grp_obj != Py_None && (grp_ctrl == NULL || !slc_py_guard_enter(&grp_ctrl->guard))) {
        slc_py_guard_leave(&ctrl->guard);
        return slc_py_set_closed_err(st, "TaskGroup is closed");
    }

    slc_group_t grp_raw = grp_ctrl ? grp_ctrl->grp : NULL;
    slc_lane_permit_t p;
    memset(&p, 0, sizeof(p));
    slc_err_t rc = SLC_OK;
    int wait_init_err = 0;

    Py_BEGIN_ALLOW_THREADS
    rc = slc_lane_try_acquire_permit(ctrl->lane, grp_raw, ordinal, (slc_lane_class_t)cls, &p);
    if (rc == SLC_ERR_BUSY) {
        sync_permit_waiter_t waiter;
        if (sync_permit_waiter_init(&waiter) != 0) {
            wait_init_err = 1;
        } else {
            slc_cq_options_t cq_opts;
            slc_cq_t tmp_cq = NULL;
            rc = slc_cq_options_init(&cq_opts, sizeof(cq_opts));
            if (rc == SLC_OK) {
                cq_opts.wake_fn = sync_permit_wake_fn;
                cq_opts.wake_ctx = &waiter;
                rc = slc_cq_create(&cq_opts, &tmp_cq);
            }
            if (rc == SLC_OK) {
                slc_op_attrs_t attrs;
                slc_op_storage_t storage;
                slc_op_t op = NULL;
                rc = slc_op_attrs_init(&attrs, sizeof(attrs));
                if (rc == SLC_OK) {
                    attrs.priority_key = (uint64_t)priority_key;
                    attrs.queue_deadline_ms = (uint64_t)queue_deadline_ms;
                    attrs.cq_or_null = tmp_cq;
                    attrs.user_tag = UINT64_C(1);
                    attrs.trace_id = (uint64_t)trace_id;
                    rc = slc_lane_acquire_permit_async(
                        ctrl->lane, grp_raw, ordinal, (slc_lane_class_t)cls,
                        &attrs, &storage, NULL, &p, &op);
                }
                if (rc == SLC_PENDING) {
                    slc_cq_event_t ev;
                    memset(&ev, 0, sizeof(ev));
                    for (;;) {
                        uint32_t dflags = 0u;
                        size_t n = slc_cq_drain(tmp_cq, &ev, 1u, &dflags);
                        if (n == 1u) {
                            break;
                        }
                        if ((dflags & SLC_CQ_FLAG_MORE) != 0u) {
                            continue;
                        }
                        sync_permit_waiter_wait(&waiter);
                    }
                    rc = slc_cq_event_extract_permit(&ev, &p);
                }
                (void)slc_cq_close(tmp_cq);
                while (slc_cq_destroy(tmp_cq) == SLC_ERR_BUSY) {
                    slc_cq_event_t dummy;
                    uint32_t dflags = 0u;
                    if (slc_cq_drain(tmp_cq, &dummy, 1u, &dflags) == 0u) {
                        slc_py_sleep_ms(1u);
                    }
                }
            }
            /* Lifetime C: safe to destroy mutex/cond strictly after slc_cq_destroy == SLC_OK. */
            sync_permit_waiter_destroy(&waiter);
        }
    }
    Py_END_ALLOW_THREADS

    if (grp_ctrl != NULL) {
        slc_py_guard_leave(&grp_ctrl->guard);
    }
    slc_py_guard_leave(&ctrl->guard);

    if (wait_init_err) {
        PyErr_SetString(PyExc_RuntimeError, "failed to initialize sync permit waiter");
        return NULL;
    }
    if (rc != SLC_OK) {
        return slc_py_set_err(st, rc, "acquire_permit");
    }
    PyObject *obj = slc_py_permit_new(st, ctrl, &p);
    if (obj == NULL) {
        py_lane_ctrl_release_token_blocking(ctrl, p.token);
        return NULL;
    }
    return obj;
}

static PyObject *lane_acquire_permit_async_cq(PySluiceLane *self, PyObject *args, PyObject *kwds) {
    static char *kwlist[] = {
        "cq", "op_id", "cls", "ordinal",
        "priority_key", "queue_deadline_ms", "trace_id", "group", NULL
    };
    PyObject *cq_obj = NULL;
    unsigned long long op_id = 0ULL;
    unsigned int cls = SLC_LANE_FAST;
    unsigned int ordinal = 0u;
    unsigned long long priority_key = (unsigned long long)SLC_LANE_PRIO_DEFAULT;
    unsigned long long queue_deadline_ms = 0ULL;
    unsigned long long trace_id = 0ULL;
    PyObject *grp_obj = Py_None;
    sluice_mod_state_t *st = slc_py_state_from_obj((PyObject *)self);

    if (!PyArg_ParseTupleAndKeywords(
            args, kwds, "OK|IIKKKO:_acquire_permit_async_cq", kwlist,
            &cq_obj, &op_id, &cls, &ordinal,
            &priority_key, &queue_deadline_ms, &trace_id, &grp_obj)) {
        return NULL;
    }
    if (!PyObject_TypeCheck(cq_obj, st->cq_type)) {
        PyErr_SetString(PyExc_TypeError, "cq must be a sluice.CompletionQueue");
        return NULL;
    }
    py_group_ctrl_t *grp_ctrl = NULL;
    if (grp_obj != Py_None) {
        if (!PyObject_TypeCheck(grp_obj, st->group_type)) {
            PyErr_SetString(PyExc_TypeError, "group must be a sluice.TaskGroup or None");
            return NULL;
        }
        grp_ctrl = ((PySluiceGroup *)grp_obj)->ctrl;
    }
    if (op_id == 0ULL || op_id == (unsigned long long)PY_CQ_INTERNAL_FENCE_TAG) {
        PyErr_SetString(PyExc_ValueError, "invalid op_id");
        return NULL;
    }

    py_lane_ctrl_t *ctrl = self->ctrl;
    py_cq_ctrl_t *cq_ctrl = ((PySluiceCQ *)cq_obj)->ctrl;
    if (ctrl == NULL || !slc_py_guard_enter(&ctrl->guard)) {
        return slc_py_set_closed_err(st, "ResourceLane is closed");
    }
    if (cq_ctrl == NULL || !slc_py_guard_enter(&cq_ctrl->guard)) {
        slc_py_guard_leave(&ctrl->guard);
        return slc_py_set_closed_err(st, "CompletionQueue is closed");
    }
    if (grp_obj != Py_None && (grp_ctrl == NULL || !slc_py_guard_enter(&grp_ctrl->guard))) {
        slc_py_guard_leave(&cq_ctrl->guard);
        slc_py_guard_leave(&ctrl->guard);
        return slc_py_set_closed_err(st, "TaskGroup is closed");
    }

    PySluiceOpBox *box = slc_py_op_box_new(st, cq_ctrl, (void *)ctrl,
                                           (uint64_t)op_id, PY_OP_KIND_LANE);
    if (box == NULL) {
        if (grp_ctrl != NULL) slc_py_guard_leave(&grp_ctrl->guard);
        slc_py_guard_leave(&cq_ctrl->guard);
        slc_py_guard_leave(&ctrl->guard);
        return NULL;
    }

    py_op_pin_t *pin = box->pin;
    if (grp_ctrl != NULL) {
        py_group_ctrl_retain(grp_ctrl);
        pin->group_ctrl = grp_ctrl;
    }
    /* Retain CQ-owned pin ref BEFORE submitting so concurrent cq.drain() cannot UAF. */
    py_op_pin_retain(pin);

    slc_op_attrs_t attrs;
    slc_err_t rc = slc_op_attrs_init(&attrs, sizeof(attrs));
    if (rc == SLC_OK) {
        attrs.priority_key = (uint64_t)priority_key;
        attrs.queue_deadline_ms = (uint64_t)queue_deadline_ms;
        attrs.cq_or_null = cq_ctrl->cq;
        attrs.user_tag = (uint64_t)op_id;
        attrs.trace_id = (uint64_t)trace_id;
    }

    slc_lane_permit_t p;
    memset(&p, 0, sizeof(p));
    slc_op_t op = NULL;
    if (rc == SLC_OK) {
        rc = slc_lane_acquire_permit_async(
            ctrl->lane, grp_ctrl ? grp_ctrl->grp : NULL, ordinal, (slc_lane_class_t)cls,
            &attrs, &pin->storage, (void *)pin, &p, &op);
    }
    if (grp_ctrl != NULL) slc_py_guard_leave(&grp_ctrl->guard);
    slc_py_guard_leave(&cq_ctrl->guard);
    slc_py_guard_leave(&ctrl->guard);

    if (rc == SLC_OK) {
        atomic_store_explicit(&pin->drained, 1u, memory_order_release);
        py_op_pin_release(pin); /* release unused CQ ref */
        Py_DECREF(box);
        PyObject *permit = slc_py_permit_new(st, ctrl, &p);
        if (permit == NULL) {
            py_lane_ctrl_release_token_blocking(ctrl, p.token);
            return NULL;
        }
        PyObject *res = PyTuple_Pack(2, permit, Py_None);
        Py_DECREF(permit);
        return res;
    }
    if (rc == SLC_PENDING) {
        atomic_store_explicit(&pin->op, (uintptr_t)op, memory_order_release);
        PyObject *res = PyTuple_Pack(2, Py_None, (PyObject *)box);
        Py_DECREF(box);
        return res;
    }

    atomic_store_explicit(&pin->drained, 1u, memory_order_release);
    py_op_pin_release(pin); /* release unused CQ ref */
    Py_DECREF(box);
    return slc_py_set_err(st, rc, "slc_lane_acquire_permit_async");
}

static PyObject *lane_set_limit(PySluiceLane *self, PyObject *args) {
    unsigned int active_limit = 0u;
    unsigned int fast_reserve = 0u;
    sluice_mod_state_t *st = slc_py_state_from_obj((PyObject *)self);
    if (!PyArg_ParseTuple(args, "II:set_limit", &active_limit, &fast_reserve)) {
        return NULL;
    }
    py_lane_ctrl_t *ctrl = self->ctrl;
    if (ctrl == NULL || !slc_py_guard_enter(&ctrl->guard)) {
        return slc_py_set_closed_err(st, "ResourceLane is closed");
    }
    slc_err_t rc;
    Py_BEGIN_ALLOW_THREADS
    rc = slc_lane_set_limit(ctrl->lane, active_limit, fast_reserve);
    Py_END_ALLOW_THREADS
    slc_py_guard_leave(&ctrl->guard);
    if (rc != SLC_OK) {
        return slc_py_set_err(st, rc, "slc_lane_set_limit");
    }
    Py_RETURN_NONE;
}

static PyObject *lane_stats(PySluiceLane *self, PyObject *Py_UNUSED(ignored)) {
    sluice_mod_state_t *st = slc_py_state_from_obj((PyObject *)self);
    py_lane_ctrl_t *ctrl = self->ctrl;
    if (ctrl == NULL || !slc_py_guard_enter(&ctrl->guard)) {
        return slc_py_set_closed_err(st, "ResourceLane is closed");
    }
    slc_lane_stats_t s;
    memset(&s, 0, sizeof(s));
    s.struct_size = (uint32_t)sizeof(s);
    s.abi_version = SLC_LANE_STATS_ABI_VERSION;
    slc_err_t rc = slc_lane_get_stats(ctrl->lane, &s);
    slc_py_guard_leave(&ctrl->guard);
    if (rc != SLC_OK) {
        return slc_py_set_err(st, rc, "slc_lane_get_stats");
    }
    PyObject *d = PyDict_New();
    if (d == NULL) return NULL;
    if (dict_set_u64_gl(d, "capacity_k", s.capacity_k) < 0 ||
        dict_set_u64_gl(d, "fast_reserve_k", s.fast_reserve_k) < 0 ||
        dict_set_u64_gl(d, "active_permits", s.active_permits) < 0 ||
        dict_set_u64_gl(d, "queued_fast", s.queued_fast) < 0 ||
        dict_set_u64_gl(d, "queued_slow", s.queued_slow) < 0 ||
        dict_set_u64_gl(d, "total_runs", s.total_runs) < 0 ||
        dict_set_u64_gl(d, "total_cancellations", s.total_cancellations) < 0 ||
        dict_set_u64_gl(d, "total_overloaded", s.total_overloaded) < 0 ||
        dict_set_u64_gl(d, "total_deadline_expired", s.total_deadline_expired) < 0 ||
        dict_set_u64_gl(d, "active_limit_k", s.active_limit_k) < 0) {
        Py_DECREF(d);
        return NULL;
    }
    return d;
}

static PyObject *lane_latency(PySluiceLane *self, PyObject *Py_UNUSED(ignored)) {
    sluice_mod_state_t *st = slc_py_state_from_obj((PyObject *)self);
    py_lane_ctrl_t *ctrl = self->ctrl;
    if (ctrl == NULL || !slc_py_guard_enter(&ctrl->guard)) {
        return slc_py_set_closed_err(st, "ResourceLane is closed");
    }
    slc_latency_hist_t wh, eh;
    memset(&wh, 0, sizeof(wh));
    memset(&eh, 0, sizeof(eh));
    wh.struct_size = (uint32_t)sizeof(wh);
    wh.abi_version = SLC_LATENCY_HIST_ABI_VERSION;
    eh.struct_size = (uint32_t)sizeof(eh);
    eh.abi_version = SLC_LATENCY_HIST_ABI_VERSION;
    slc_err_t rc = slc_lane_get_latency(ctrl->lane, &wh, &eh);
    slc_py_guard_leave(&ctrl->guard);
    if (rc != SLC_OK) {
        return slc_py_set_err(st, rc, "slc_lane_get_latency");
    }
    PyObject *wd = slc_py_latency_hist_to_dict(&wh);
    if (wd == NULL) return NULL;
    PyObject *ed = slc_py_latency_hist_to_dict(&eh);
    if (ed == NULL) {
        Py_DECREF(wd);
        return NULL;
    }
    PyObject *tup = PyTuple_Pack(2, wd, ed);
    Py_DECREF(wd);
    Py_DECREF(ed);
    return tup;
}

static PyObject *lane_close(PySluiceLane *self, PyObject *Py_UNUSED(ignored)) {
    sluice_mod_state_t *st = slc_py_state_from_obj((PyObject *)self);
    py_lane_ctrl_t *ctrl = self->ctrl;
    if (ctrl == NULL) {
        Py_RETURN_NONE;
    }
    slc_py_close_state_t cs = slc_py_guard_try_begin_close(&ctrl->guard);
    if (cs == SLC_PY_CLOSE_ALREADY_CLOSED) {
        Py_RETURN_NONE;
    }
    if (cs != SLC_PY_CLOSE_BEGIN) {
        return slc_py_set_err(st, SLC_ERR_BUSY,
                              "cannot close ResourceLane while concurrent operations are in flight");
    }
    slc_err_t rc = slc_lane_destroy(ctrl->lane);
    if (rc == SLC_OK || rc == SLC_ERR_FORK_POISONED) {
        ctrl->lane = NULL;
        py_engine_ctrl_t *ec = ctrl->engine_ctrl;
        ctrl->engine_ctrl = NULL;
        slc_py_guard_finish_closed(&ctrl->guard);
        py_engine_ctrl_release(ec);
        Py_RETURN_NONE;
    }
    slc_py_guard_abort_close(&ctrl->guard);
    return slc_py_set_err(st, rc, "slc_lane_destroy");
}

static PyObject *lane_enter(PySluiceLane *self, PyObject *Py_UNUSED(ignored)) {
    return Py_NewRef((PyObject *)self);
}

static PyObject *lane_exit(PySluiceLane *self, PyObject *Py_UNUSED(args)) {
    PyObject *r = lane_close(self, NULL);
    if (r == NULL) return NULL;
    Py_DECREF(r);
    Py_RETURN_NONE;
}

static PyGetSetDef lane_getset[] = {
    {"closed", (getter)lane_get_closed, NULL, "True if ResourceLane has been closed", NULL},
    {NULL, NULL, NULL, NULL, NULL}
};

static PyObject *lane_wrap_permit(PySluiceLane *self, PyObject *args) {
    unsigned long long tok = 0ULL;
    unsigned int permit_id = 0u;
    sluice_mod_state_t *st = slc_py_state_from_obj((PyObject *)self);
    if (!PyArg_ParseTuple(args, "KI:_wrap_permit", &tok, &permit_id)) {
        return NULL;
    }
    if (tok == 0ULL) {
        PyErr_SetString(PyExc_ValueError, "permit token must be non-zero");
        return NULL;
    }
    if (self->ctrl == NULL) {
        return slc_py_set_closed_err(st, "ResourceLane is closed");
    }
    slc_lane_permit_t p;
    memset(&p, 0, sizeof(p));
    p.token = (slc_permit_token_t)tok;
    p.permit_id = permit_id;
    return slc_py_permit_new(st, self->ctrl, &p);
}

static PyObject *lane_release_permit_batch(PySluiceLane *self, PyObject *arg) {
    sluice_mod_state_t *st = slc_py_state_from_obj((PyObject *)self);
    py_lane_ctrl_t *ctrl = self->ctrl;
    if (ctrl == NULL || !slc_py_guard_enter(&ctrl->guard)) {
        return slc_py_set_closed_err(st, "ResourceLane is closed");
    }

    /* Immutable tuple snapshot: 3.13t-safe locking for mutable lists, O(1) for tuples,
     * and guarantees every Permit in objs[] remains strongly referenced across GIL release. */
    PyObject *tup = PySequence_Tuple(arg);
    if (tup == NULL) {
        slc_py_guard_leave(&ctrl->guard);
        return NULL;
    }
    Py_ssize_t n = PyTuple_Size(tup);
    if (n < 0) {
        Py_DECREF(tup);
        slc_py_guard_leave(&ctrl->guard);
        return NULL;
    }
    if (n == 0) {
        Py_DECREF(tup);
        slc_py_guard_leave(&ctrl->guard);
        return PyLong_FromSize_t(0u);
    }

    /* Phase 1: Validate all elements before mutating any Permit token. */
    for (Py_ssize_t i = 0; i < n; ++i) {
        PyObject *item = PyTuple_GetItem(tup, i);
        if (item == NULL) {
            Py_DECREF(tup);
            slc_py_guard_leave(&ctrl->guard);
            return NULL;
        }
        if (!PyObject_TypeCheck(item, st->permit_type)) {
            Py_DECREF(tup);
            slc_py_guard_leave(&ctrl->guard);
            PyErr_SetString(PyExc_TypeError, "permits must contain only sluice.Permit instances");
            return NULL;
        }
        PySluicePermit *pm = (PySluicePermit *)item;
        if (pm->lane_ctrl != NULL && pm->lane_ctrl != ctrl) {
            Py_DECREF(tup);
            slc_py_guard_leave(&ctrl->guard);
            PyErr_SetString(PyExc_ValueError, "Permit belongs to a different ResourceLane");
            return NULL;
        }
    }

    slc_permit_token_t stack_toks[64];
    PySluicePermit *stack_objs[64];
    slc_permit_token_t *toks = stack_toks;
    PySluicePermit **objs = stack_objs;

    if ((size_t)n > 64u) {
        toks = (slc_permit_token_t *)PyMem_Malloc((size_t)n * sizeof(slc_permit_token_t));
        objs = (PySluicePermit **)PyMem_Malloc((size_t)n * sizeof(PySluicePermit *));
        if (toks == NULL || objs == NULL) {
            if (toks != NULL && toks != stack_toks) PyMem_Free(toks);
            if (objs != NULL && objs != stack_objs) PyMem_Free(objs);
            Py_DECREF(tup);
            slc_py_guard_leave(&ctrl->guard);
            return PyErr_NoMemory();
        }
    }

    /* Phase 2: Atomically claim active tokens (idempotent on already-released permits). */
    size_t n_active = 0u;
    for (Py_ssize_t i = 0; i < n; ++i) {
        PySluicePermit *pm = (PySluicePermit *)PyTuple_GetItem(tup, i);
        uint64_t tok = atomic_exchange_explicit(&pm->token, UINT64_C(0), memory_order_acq_rel);
        if (tok != UINT64_C(0)) {
            toks[n_active] = (slc_permit_token_t)tok;
            objs[n_active] = pm;
            ++n_active;
        }
    }

    size_t released = 0u;
    slc_err_t rc = SLC_OK;
    if (n_active > 0u) {
        Py_BEGIN_ALLOW_THREADS
        rc = slc_lane_release_permit_batch(ctrl->lane, toks, n_active, &released);
        Py_END_ALLOW_THREADS
    }

    /* Phase 3: Restore unprocessed suffix tokens on error so active permits never leak. */
    if (rc != SLC_OK && released < n_active) {
        size_t restore_start = (rc == SLC_ERR_INVALID_ARG) ? (released + 1u) : released;
        for (size_t i = restore_start; i < n_active; ++i) {
            uint64_t expected = UINT64_C(0);
            (void)atomic_compare_exchange_strong_explicit(
                &objs[i]->token, &expected, (uint64_t)toks[i],
                memory_order_release, memory_order_relaxed);
        }
    }

    if (toks != stack_toks) PyMem_Free(toks);
    if (objs != stack_objs) PyMem_Free(objs);
    Py_DECREF(tup);
    slc_py_guard_leave(&ctrl->guard);

    if (rc != SLC_OK) {
        return slc_py_set_err(st, rc, "slc_lane_release_permit_batch");
    }
    return PyLong_FromSize_t(released);
}

static PyMethodDef lane_methods[] = {
    {"try_acquire_permit", SLC_PY_CFUNC(lane_try_acquire_permit), METH_VARARGS | METH_KEYWORDS,
     "Non-blocking permit probe (returns Permit or None)"},
    {"acquire_permit", SLC_PY_CFUNC(lane_acquire_permit), METH_VARARGS | METH_KEYWORDS,
     "Blocking GIL-released Token-Mode permit acquire"},
    {"release_permit_batch", SLC_PY_CFUNC(lane_release_permit_batch), METH_O,
     "Single-lock batch release of Token-Mode Permit sequence -> released count (SLUICE_1.10)"},
    {"_acquire_permit_async_cq", SLC_PY_CFUNC(lane_acquire_permit_async_cq),
     METH_VARARGS | METH_KEYWORDS,
     "Internal CQ-backed async permit acquire returning (Permit, None) or (None, _OpBox)"},
    {"_wrap_permit", SLC_PY_CFUNC(lane_wrap_permit), METH_VARARGS,
     "Internal: wrap a CQ-drained permit token in an RAII Permit object"},
    {"set_limit", SLC_PY_CFUNC(lane_set_limit), METH_VARARGS,
     "Dynamically update (active_limit_k, fast_reserve_k)"},
    {"stats", SLC_PY_CFUNC(lane_stats), METH_NOARGS, "Return lock-free ResourceLane stats dict"},
    {"latency", SLC_PY_CFUNC(lane_latency), METH_NOARGS,
     "Return (wait_hist, exec_hist) latency dicts"},
    {"close", SLC_PY_CFUNC(lane_close), METH_NOARGS, "Destroy the ResourceLane handle"},
    {"__enter__", SLC_PY_CFUNC(lane_enter), METH_NOARGS, "Enter context manager"},
    {"__exit__", SLC_PY_CFUNC(lane_exit), METH_VARARGS, "Exit context manager"},
    {NULL, NULL, 0, NULL}
};

static PyType_Slot lane_slots[] = {
    {Py_tp_doc, (void *)"Sluice Token-Mode ResourceLane handle"},
    {Py_tp_new, (void *)(uintptr_t)lane_new},
    {Py_tp_init, (void *)(uintptr_t)lane_init},
    {Py_tp_dealloc, (void *)(uintptr_t)lane_dealloc},
    {Py_tp_traverse, (void *)(uintptr_t)lane_traverse},
    {Py_tp_clear, (void *)(uintptr_t)lane_clear},
    {Py_tp_getset, lane_getset},
    {Py_tp_methods, lane_methods},
    {0, NULL}
};

PyType_Spec slc_py_lane_spec = {
    .name = "sluice._sluice_ext.ResourceLane",
    .basicsize = sizeof(PySluiceLane),
    .itemsize = 0,
    .flags = SLC_PY_BASE_TPFLAGS,
    .slots = lane_slots,
};
