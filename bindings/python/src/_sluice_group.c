#include "_sluice_internal.h"

static int dict_set_u64_grp(PyObject *d, const char *k, uint64_t v) {
    PyObject *o = PyLong_FromUnsignedLongLong(v);
    if (o == NULL) return -1;
    int rc = PyDict_SetItemString(d, k, o);
    Py_DECREF(o);
    return rc;
}

static int dict_set_i64_grp(PyObject *d, const char *k, int64_t v) {
    PyObject *o = PyLong_FromLongLong(v);
    if (o == NULL) return -1;
    int rc = PyDict_SetItemString(d, k, o);
    Py_DECREF(o);
    return rc;
}

/* --------------------------------------------------------------------------
 * TaskGroup control block & type (ZERO Python C-API calls on Sluice threads)
 * -------------------------------------------------------------------------- */
void py_group_ctrl_release(py_group_ctrl_t *c) {
    if (c == NULL) {
        return;
    }
    if (atomic_fetch_sub_explicit(&c->refcnt, 1u, memory_order_acq_rel) != 1u) {
        return;
    }
    if (c->grp != NULL) {
        slc_group_t grp = c->grp;
        c->grp = NULL;
        Py_BEGIN_ALLOW_THREADS
        (void)slc_group_request_cancel(grp, 0u, SLC_ERR_CANCELLED);
        (void)slc_group_seal(grp);
        (void)slc_group_wait_sync(grp, NULL, NULL);
        (void)slc_group_destroy(grp);
        Py_END_ALLOW_THREADS
        slc_py_guard_finish_closed(&c->guard);
    }
    py_cq_ctrl_t *ncqc = c->notify_cq_ctrl;
    c->notify_cq_ctrl = NULL;
    py_cq_ctrl_release(ncqc);
    py_engine_ctrl_t *ec = c->engine_ctrl;
    c->engine_ctrl = NULL;
    py_engine_ctrl_release(ec);
    PyMem_RawFree(c);
}

static int group_traverse(PySluiceGroup *self, visitproc visit, void *arg) {
    Py_VISIT(Py_TYPE((PyObject *)self));
    return 0;
}

static int group_clear(PySluiceGroup *Py_UNUSED(self)) {
    return 0;
}

static void group_dealloc(PySluiceGroup *self) {
    PyObject_GC_UnTrack(self);
    PyObject *exc_t = NULL, *exc_v = NULL, *exc_tb = NULL;
    PyErr_Fetch(&exc_t, &exc_v, &exc_tb);
    py_group_ctrl_t *ctrl = self->ctrl;
    self->ctrl = NULL;
    if (ctrl != NULL) {
        py_group_ctrl_release(ctrl);
    }
    PyErr_Restore(exc_t, exc_v, exc_tb);
    PyTypeObject *tp = Py_TYPE((PyObject *)self);
    slc_py_type_free(tp, (PyObject *)self);
    Py_DECREF(tp);
}

static PyObject *group_new(PyTypeObject *type, PyObject *Py_UNUSED(args), PyObject *Py_UNUSED(kwds)) {
    PySluiceGroup *self = (PySluiceGroup *)slc_py_type_alloc(type, 0);
    if (self != NULL) {
        self->ctrl = NULL;
    }
    return (PyObject *)self;
}

static int group_init(PySluiceGroup *self, PyObject *args, PyObject *kwds) {
    static char *kwlist[] = {"engine", "cls", "soft_deadline_ms", NULL};
    PyObject *eng_obj = NULL;
    unsigned int cls = SLC_LANE_FAST;
    unsigned long long soft_deadline_ms = 0ULL;
    sluice_mod_state_t *st = slc_py_state_from_obj((PyObject *)self);

    if (self->ctrl != NULL) {
        PyErr_SetString(PyExc_RuntimeError, "TaskGroup is already initialized");
        return -1;
    }
    if (!PyArg_ParseTupleAndKeywords(
            args, kwds, "O|IK:TaskGroup", kwlist,
            &eng_obj, &cls, &soft_deadline_ms)) {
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

    py_group_ctrl_t *ctrl = (py_group_ctrl_t *)PyMem_RawCalloc(1u, sizeof(py_group_ctrl_t));
    if (ctrl == NULL) {
        slc_py_guard_leave(&eng_ctrl->guard);
        PyErr_NoMemory();
        return -1;
    }
    atomic_init(&ctrl->refcnt, 1u);
    slc_py_guard_init(&ctrl->guard);

    slc_group_t grp = NULL;
    slc_err_t rc = slc_group_create(eng_ctrl->engine, (slc_lane_class_t)cls,
                                    (uint64_t)soft_deadline_ms, &grp);
    slc_py_guard_leave(&eng_ctrl->guard);

    if (rc != SLC_OK) {
        PyMem_RawFree(ctrl);
        slc_py_set_err(st, rc, "slc_group_create");
        return -1;
    }

    py_engine_ctrl_retain(eng_ctrl);
    ctrl->grp = grp;
    ctrl->engine_ctrl = eng_ctrl;
    self->ctrl = ctrl;
    return 0;
}

static PyObject *group_get_closed(PySluiceGroup *self, void *Py_UNUSED(closure)) {
    py_group_ctrl_t *ctrl = self->ctrl;
    return PyBool_FromLong((ctrl == NULL || slc_py_guard_is_closed(&ctrl->guard)) ? 1 : 0);
}

static PyObject *group_seal(PySluiceGroup *self, PyObject *Py_UNUSED(ignored)) {
    sluice_mod_state_t *st = slc_py_state_from_obj((PyObject *)self);
    py_group_ctrl_t *ctrl = self->ctrl;
    if (ctrl == NULL || !slc_py_guard_enter(&ctrl->guard)) {
        return slc_py_set_closed_err(st, "TaskGroup is closed");
    }
    slc_err_t rc;
    Py_BEGIN_ALLOW_THREADS
    rc = slc_group_seal(ctrl->grp);
    Py_END_ALLOW_THREADS
    slc_py_guard_leave(&ctrl->guard);
    if (rc != SLC_OK) {
        return slc_py_set_err(st, rc, "slc_group_seal");
    }
    Py_RETURN_NONE;
}

static PyObject *group_request_cancel(PySluiceGroup *self, PyObject *args, PyObject *kwds) {
    static char *kwlist[] = {"from_ordinal", "reason", NULL};
    unsigned int from_ordinal = 0u;
    int reason = (int)SLC_ERR_CANCELLED;
    sluice_mod_state_t *st = slc_py_state_from_obj((PyObject *)self);

    if (!PyArg_ParseTupleAndKeywords(
            args, kwds, "|Ii:request_cancel", kwlist, &from_ordinal, &reason)) {
        return NULL;
    }
    py_group_ctrl_t *ctrl = self->ctrl;
    if (ctrl == NULL || !slc_py_guard_enter(&ctrl->guard)) {
        return slc_py_set_closed_err(st, "TaskGroup is closed");
    }
    slc_err_t rc;
    Py_BEGIN_ALLOW_THREADS
    rc = slc_group_request_cancel(ctrl->grp, (uint32_t)from_ordinal, (slc_err_t)reason);
    Py_END_ALLOW_THREADS
    slc_py_guard_leave(&ctrl->guard);
    if (rc != SLC_OK) {
        return slc_py_set_err(st, rc, "slc_group_request_cancel");
    }
    Py_RETURN_NONE;
}

static PyObject *group_report_error(PySluiceGroup *self, PyObject *args, PyObject *kwds) {
    static char *kwlist[] = {"failing_ordinal", "err", NULL};
    unsigned int failing_ordinal = 0u;
    int err = (int)SLC_ERR_INTERNAL;
    sluice_mod_state_t *st = slc_py_state_from_obj((PyObject *)self);

    if (!PyArg_ParseTupleAndKeywords(
            args, kwds, "Ii:report_error", kwlist, &failing_ordinal, &err)) {
        return NULL;
    }
    py_group_ctrl_t *ctrl = self->ctrl;
    if (ctrl == NULL || !slc_py_guard_enter(&ctrl->guard)) {
        return slc_py_set_closed_err(st, "TaskGroup is closed");
    }
    slc_err_t rc;
    Py_BEGIN_ALLOW_THREADS
    rc = slc_group_report_error(ctrl->grp, (uint32_t)failing_ordinal, (slc_err_t)err);
    Py_END_ALLOW_THREADS
    slc_py_guard_leave(&ctrl->guard);
    if (rc != SLC_OK) {
        return slc_py_set_err(st, rc, "slc_group_report_error");
    }
    Py_RETURN_NONE;
}

static PyObject *group_min_error(PySluiceGroup *self, PyObject *Py_UNUSED(ignored)) {
    sluice_mod_state_t *st = slc_py_state_from_obj((PyObject *)self);
    py_group_ctrl_t *ctrl = self->ctrl;
    if (ctrl == NULL || !slc_py_guard_enter(&ctrl->guard)) {
        return slc_py_set_closed_err(st, "TaskGroup is closed");
    }
    uint32_t ord = 0u;
    slc_err_t err = SLC_OK;
    slc_err_t rc = slc_group_min_error(ctrl->grp, &ord, &err);
    slc_py_guard_leave(&ctrl->guard);
    if (rc != SLC_OK) {
        return slc_py_set_err(st, rc, "slc_group_min_error");
    }
    return Py_BuildValue("(Ii)", (unsigned int)ord, (int)err);
}

static PyObject *group_wait_sync(PySluiceGroup *self, PyObject *Py_UNUSED(ignored)) {
    sluice_mod_state_t *st = slc_py_state_from_obj((PyObject *)self);
    py_group_ctrl_t *ctrl = self->ctrl;
    if (ctrl == NULL || !slc_py_guard_enter(&ctrl->guard)) {
        return slc_py_set_closed_err(st, "TaskGroup is closed");
    }
    slc_err_t rc;
    Py_BEGIN_ALLOW_THREADS
    rc = slc_group_wait_sync(ctrl->grp, NULL, NULL);
    Py_END_ALLOW_THREADS
    slc_py_guard_leave(&ctrl->guard);
    if (rc != SLC_OK) {
        return slc_py_set_err(st, rc, "slc_group_wait_sync");
    }
    Py_RETURN_NONE;
}

static PyObject *group_notify_on_drained(PySluiceGroup *self, PyObject *args, PyObject *kwds) {
    static char *kwlist[] = {"cq", "user_tag", NULL};
    PyObject *cq_obj = NULL;
    unsigned long long user_tag = 0ULL;
    sluice_mod_state_t *st = slc_py_state_from_obj((PyObject *)self);

    if (!PyArg_ParseTupleAndKeywords(
            args, kwds, "O|K:notify_on_drained", kwlist, &cq_obj, &user_tag)) {
        return NULL;
    }
    if (!PyObject_TypeCheck(cq_obj, st->cq_type)) {
        PyErr_SetString(PyExc_TypeError, "cq must be a sluice.CompletionQueue");
        return NULL;
    }

    py_group_ctrl_t *ctrl = self->ctrl;
    py_cq_ctrl_t *cq_ctrl = ((PySluiceCQ *)cq_obj)->ctrl;
    if (ctrl == NULL || !slc_py_guard_enter(&ctrl->guard)) {
        return slc_py_set_closed_err(st, "TaskGroup is closed");
    }
    if (cq_ctrl == NULL || !slc_py_guard_enter(&cq_ctrl->guard)) {
        slc_py_guard_leave(&ctrl->guard);
        return slc_py_set_closed_err(st, "CompletionQueue is closed");
    }

    py_cq_node_box_t *box = (py_cq_node_box_t *)PyMem_RawCalloc(1u, sizeof(py_cq_node_box_t));
    if (box == NULL) {
        slc_py_guard_leave(&cq_ctrl->guard);
        slc_py_guard_leave(&ctrl->guard);
        return PyErr_NoMemory();
    }
    slc_err_t rc = slc_cq_node_init(&box->node, sizeof(box->node));
    py_cq_ctrl_t *old_cqc = NULL;
    if (rc == SLC_OK) {
        Py_BEGIN_CRITICAL_SECTION(self);
        rc = slc_group_notify_on_drained(ctrl->grp, cq_ctrl->cq, &box->node, (void *)box, (uint64_t)user_tag);
        if (rc == SLC_OK) {
            py_cq_ctrl_retain(cq_ctrl);
            old_cqc = ctrl->notify_cq_ctrl;
            ctrl->notify_cq_ctrl = cq_ctrl;
        }
        Py_END_CRITICAL_SECTION();
    }
    slc_py_guard_leave(&cq_ctrl->guard);
    slc_py_guard_leave(&ctrl->guard);
    if (old_cqc != NULL) {
        py_cq_ctrl_release(old_cqc);
    }

    if (rc != SLC_OK) {
        PyMem_RawFree(box);
        return slc_py_set_err(st, rc, "slc_group_notify_on_drained");
    }
    /* box is owned by the CQ event and freed infallibly inside cq_drain(). */
    Py_RETURN_NONE;
}

static PyObject *group_stats(PySluiceGroup *self, PyObject *Py_UNUSED(ignored)) {
    sluice_mod_state_t *st = slc_py_state_from_obj((PyObject *)self);
    py_group_ctrl_t *ctrl = self->ctrl;
    if (ctrl == NULL || !slc_py_guard_enter(&ctrl->guard)) {
        return slc_py_set_closed_err(st, "TaskGroup is closed");
    }
    slc_group_stats_t s;
    memset(&s, 0, sizeof(s));
    s.struct_size = (uint32_t)sizeof(s);
    s.abi_version = SLC_GROUP_STATS_ABI_VERSION;
    slc_err_t rc = slc_group_get_stats(ctrl->grp, &s);
    slc_py_guard_leave(&ctrl->guard);
    if (rc != SLC_OK) {
        return slc_py_set_err(st, rc, "slc_group_get_stats");
    }
    PyObject *d = PyDict_New();
    if (d == NULL) return NULL;
    if (dict_set_u64_grp(d, "state", s.state) < 0 ||
        dict_set_u64_grp(d, "cancel_active", s.cancel_active) < 0 ||
        dict_set_u64_grp(d, "cancel_from_ordinal", s.cancel_from_ordinal) < 0 ||
        dict_set_u64_grp(d, "has_task_err", s.has_task_err) < 0 ||
        dict_set_u64_grp(d, "active_tickets", s.active_tickets) < 0 ||
        dict_set_u64_grp(d, "pending_ops", s.pending_ops) < 0 ||
        dict_set_u64_grp(d, "submitted_tasks", s.submitted_tasks) < 0 ||
        dict_set_u64_grp(d, "completed_tasks", s.completed_tasks) < 0 ||
        dict_set_u64_grp(d, "reported_error_count", s.reported_error_count) < 0 ||
        dict_set_u64_grp(d, "skipped_cancelled_tasks", s.skipped_cancelled_tasks) < 0 ||
        dict_set_i64_grp(d, "min_task_err", s.min_task_err) < 0 ||
        dict_set_u64_grp(d, "min_task_err_ord", s.min_task_err_ord) < 0 ||
        dict_set_i64_grp(d, "first_task_err", s.first_task_err) < 0 ||
        dict_set_u64_grp(d, "first_task_err_ord", s.first_task_err_ord) < 0 ||
        dict_set_i64_grp(d, "term_reason", s.term_reason) < 0 ||
        dict_set_u64_grp(d, "term_ord", s.term_ord) < 0) {
        Py_DECREF(d);
        return NULL;
    }
    return d;
}

static PyObject *group_close(PySluiceGroup *self, PyObject *Py_UNUSED(ignored)) {
    sluice_mod_state_t *st = slc_py_state_from_obj((PyObject *)self);
    py_group_ctrl_t *ctrl = self->ctrl;
    if (ctrl == NULL) {
        Py_RETURN_NONE;
    }
    slc_py_close_state_t cs = slc_py_guard_try_begin_close(&ctrl->guard);
    if (cs == SLC_PY_CLOSE_ALREADY_CLOSED) {
        Py_RETURN_NONE;
    }
    if (cs != SLC_PY_CLOSE_BEGIN) {
        return slc_py_set_err(st, SLC_ERR_BUSY,
                              "cannot close TaskGroup while concurrent operations are in flight");
    }

    slc_err_t rc;
    Py_BEGIN_ALLOW_THREADS
    rc = slc_group_destroy(ctrl->grp);
    Py_END_ALLOW_THREADS
    if (rc == SLC_OK || rc == SLC_ERR_FORK_POISONED) {
        ctrl->grp = NULL;
        py_cq_ctrl_t *ncqc = ctrl->notify_cq_ctrl;
        ctrl->notify_cq_ctrl = NULL;
        py_engine_ctrl_t *ec = ctrl->engine_ctrl;
        ctrl->engine_ctrl = NULL;
        slc_py_guard_finish_closed(&ctrl->guard);
        py_cq_ctrl_release(ncqc);
        py_engine_ctrl_release(ec);
        Py_RETURN_NONE;
    }
    slc_py_guard_abort_close(&ctrl->guard);
    return slc_py_set_err(st, rc, "slc_group_destroy");
}

static PyObject *group_enter(PySluiceGroup *self, PyObject *Py_UNUSED(ignored)) {
    return Py_NewRef((PyObject *)self);
}

static PyObject *group_exit(PySluiceGroup *self, PyObject *Py_UNUSED(args)) {
    PyObject *r = group_close(self, NULL);
    if (r == NULL) return NULL;
    Py_DECREF(r);
    Py_RETURN_NONE;
}

static PyGetSetDef group_getset[] = {
    {"closed", (getter)group_get_closed, NULL, "True if TaskGroup is closed", NULL},
    {NULL, NULL, NULL, NULL, NULL}
};

static PyMethodDef group_methods[] = {
    {"seal", SLC_PY_CFUNC(group_seal), METH_NOARGS,
     "Transition TaskGroup from Open to Sealed (drains when active task tickets reach 0)"},
    {"request_cancel", SLC_PY_CFUNC(group_request_cancel), METH_VARARGS | METH_KEYWORDS,
     "Prune [from_ordinal, inf) and cancel queued group operations"},
    {"report_error", SLC_PY_CFUNC(group_report_error), METH_VARARGS | METH_KEYWORDS,
     "Record MinOrdinalError at failing_ordinal and prune (failing_ordinal, inf)"},
    {"min_error", SLC_PY_CFUNC(group_min_error), METH_NOARGS,
     "Return (min_ordinal, min_err_code) tuple"},
    {"wait_sync", SLC_PY_CFUNC(group_wait_sync), METH_NOARGS,
     "Block with GIL released until active task tickets drain (for queued op delivery use notify_on_drained/wait_group_drained)"},
    {"notify_on_drained", SLC_PY_CFUNC(group_notify_on_drained), METH_VARARGS | METH_KEYWORDS,
     "Register one-shot GROUP_DRAINED notification on a CompletionQueue"},
    {"stats", SLC_PY_CFUNC(group_stats), METH_NOARGS,
     "Return lock-free TaskGroup stats dict"},
    {"close", SLC_PY_CFUNC(group_close), METH_NOARGS,
     "Destroy the drained TaskGroup handle"},
    {"__enter__", SLC_PY_CFUNC(group_enter), METH_NOARGS, "Enter context manager"},
    {"__exit__", SLC_PY_CFUNC(group_exit), METH_VARARGS, "Exit context manager"},
    {NULL, NULL, 0, NULL}
};

static PyType_Slot group_slots[] = {
    {Py_tp_doc, (void *)"Sluice structured TaskGroup (zero Python C-API on Sluice threads)"},
    {Py_tp_new, (void *)(uintptr_t)group_new},
    {Py_tp_init, (void *)(uintptr_t)group_init},
    {Py_tp_dealloc, (void *)(uintptr_t)group_dealloc},
    {Py_tp_traverse, (void *)(uintptr_t)group_traverse},
    {Py_tp_clear, (void *)(uintptr_t)group_clear},
    {Py_tp_getset, group_getset},
    {Py_tp_methods, group_methods},
    {0, NULL}
};

PyType_Spec slc_py_group_spec = {
    .name = "sluice._sluice_ext.TaskGroup",
    .basicsize = sizeof(PySluiceGroup),
    .itemsize = 0,
    .flags = SLC_PY_BASE_TPFLAGS,
    .slots = group_slots,
};
