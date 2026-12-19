#include "_sluice_internal.h"

static int dict_set_u64_cm(PyObject *d, const char *k, uint64_t v) {
    PyObject *o = PyLong_FromUnsignedLongLong(v);
    if (o == NULL) return -1;
    int rc = PyDict_SetItemString(d, k, o);
    Py_DECREF(o);
    return rc;
}

/* --------------------------------------------------------------------------
 * MANUAL_PULL collector sink — ZERO Python C-API calls.
 * Runs synchronously inside slc_committer_drain_ready() on the calling Python
 * thread. destroy_artifact is NULL; all Py_DECREF happens after return.
 * -------------------------------------------------------------------------- */
static slc_err_t py_committer_collect_sink(uint64_t ord, void *art, void *ctx) {
    py_commit_sink_buf_t *buf = (py_commit_sink_buf_t *)ctx;
    if (buf == NULL || buf->entries == NULL || buf->count >= buf->cap) {
        return SLC_ERR_BUSY;
    }
    buf->entries[buf->count].ordinal = ord;
    buf->entries[buf->count].slot_id = (uint32_t)(uintptr_t)art;
    buf->entries[buf->count].reserved = 0u;
    buf->count += 1u;
    return SLC_OK;
}

static void committer_release_slot_table(PySluiceCommitter *self) {
    PyObject **old_items = NULL;
    uint32_t *old_free = NULL;
    uint32_t win = self->window;

    Py_BEGIN_CRITICAL_SECTION(self);
    old_items = self->items;
    old_free = self->free_stack;
    self->items = NULL;
    self->free_stack = NULL;
    self->free_top = 0u;
    Py_END_CRITICAL_SECTION();

    if (old_items != NULL) {
        for (uint32_t i = 1u; i <= win; ++i) {
            Py_XDECREF(old_items[i]);
        }
        PyMem_Free(old_items);
    }
    if (old_free != NULL) {
        PyMem_Free(old_free);
    }
}

static int committer_traverse(PySluiceCommitter *self, visitproc visit, void *arg) {
    Py_VISIT(Py_TYPE(self));
    Py_VISIT(self->engine_obj);
    Py_VISIT(self->cq_obj);
    if (self->items != NULL) {
        for (uint32_t i = 1u; i <= self->window; ++i) {
            Py_VISIT(self->items[i]);
        }
    }
    return 0;
}

static int committer_clear(PySluiceCommitter *self) {
    if (self->comm != NULL) {
        if (slc_py_guard_try_begin_close(&self->guard) == SLC_PY_CLOSE_BEGIN) {
            slc_err_t rc = slc_committer_destroy(self->comm);
            if (rc == SLC_OK || rc == SLC_ERR_FORK_POISONED) {
                self->comm = NULL;
                if (self->ready_box != NULL) {
                    py_ready_node_box_t *box = self->ready_box;
                    self->ready_box = NULL;
                    if (self->cq_obj != NULL) {
                        slc_py_cq_retire_ready_box((PySluiceCQ *)self->cq_obj, box);
                    } else {
                        PyMem_RawFree(box);
                    }
                }
                committer_release_slot_table(self);
                slc_py_guard_finish_closed(&self->guard);
            } else {
                slc_py_guard_abort_close(&self->guard);
            }
        }
    }
    if (self->comm == NULL) {
        committer_release_slot_table(self);
        Py_CLEAR(self->cq_obj);
        Py_CLEAR(self->engine_obj);
    }
    return 0;
}

static void committer_dealloc(PySluiceCommitter *self) {
    PyObject_GC_UnTrack(self);
    PyObject *exc_t = NULL, *exc_v = NULL, *exc_tb = NULL;
    PyErr_Fetch(&exc_t, &exc_v, &exc_tb);
    (void)committer_clear(self);
    if (self->ready_box != NULL) {
        py_ready_node_box_t *box = self->ready_box;
        self->ready_box = NULL;
        if (self->cq_obj != NULL) {
            slc_py_cq_retire_ready_box((PySluiceCQ *)self->cq_obj, box);
        } else {
            PyMem_RawFree(box);
        }
    }
    committer_release_slot_table(self);
    Py_CLEAR(self->cq_obj);
    Py_CLEAR(self->engine_obj);
    PyErr_Restore(exc_t, exc_v, exc_tb);
    PyTypeObject *tp = Py_TYPE(self);
    tp->tp_free((PyObject *)self);
    Py_DECREF(tp);
}

static PyObject *committer_new(PyTypeObject *type, PyObject *args, PyObject *kwds) {
    PySluiceCommitter *self = (PySluiceCommitter *)type->tp_alloc(type, 0);
    if (self != NULL) {
        slc_py_guard_init(&self->guard);
        self->comm = NULL;
        self->engine_obj = NULL;
        self->cq_obj = NULL;
        self->window = 0u;
        self->free_top = 0u;
        self->items = NULL;
        self->free_stack = NULL;
        atomic_init(&self->drain_busy, 0u);
        memset(&self->sink_buf, 0, sizeof(self->sink_buf));
        self->ready_box = NULL;
    }
    return (PyObject *)self;
}

static int committer_init(PySluiceCommitter *self, PyObject *args, PyObject *kwds) {
    static char *kwlist[] = {
        "engine", "max_reorder_window", "total_items",
        "ready_cq", "ready_user_tag", NULL
    };
    PyObject *eng_obj = NULL;
    unsigned int window = 0u;
    unsigned long long total_items = 0ULL;
    PyObject *cq_obj = Py_None;
    unsigned long long ready_user_tag = 0ULL;
    sluice_mod_state_t *st = slc_py_state_from_obj((PyObject *)self);

    if (self->comm != NULL) {
        PyErr_SetString(PyExc_RuntimeError, "OrderedCommitter is already initialized");
        return -1;
    }
    if (!PyArg_ParseTupleAndKeywords(
            args, kwds, "OI|KOK:OrderedCommitter", kwlist,
            &eng_obj, &window, &total_items, &cq_obj, &ready_user_tag)) {
        return -1;
    }
    if (!PyObject_TypeCheck(eng_obj, st->engine_type)) {
        PyErr_SetString(PyExc_TypeError, "engine must be a sluice.Engine");
        return -1;
    }
    if (window < 1u) {
        PyErr_SetString(PyExc_ValueError, "max_reorder_window must be >= 1");
        return -1;
    }
    if (cq_obj != Py_None && !PyObject_TypeCheck(cq_obj, st->cq_type)) {
        PyErr_SetString(PyExc_TypeError, "ready_cq must be a sluice.CompletionQueue or None");
        return -1;
    }

    PyObject **items = (PyObject **)PyMem_Calloc((size_t)window + 1u, sizeof(PyObject *));
    uint32_t *free_stack = (uint32_t *)PyMem_Malloc((size_t)window * sizeof(uint32_t));
    if (items == NULL || free_stack == NULL) {
        if (items != NULL) PyMem_Free(items);
        if (free_stack != NULL) PyMem_Free(free_stack);
        PyErr_NoMemory();
        return -1;
    }
    for (uint32_t i = 0u; i < window; ++i) {
        free_stack[i] = window - i; /* pop order: 1, 2, ..., window */
    }

    py_ready_node_box_t *box = NULL;
    if (cq_obj != Py_None) {
        box = (py_ready_node_box_t *)PyMem_RawCalloc(1u, sizeof(py_ready_node_box_t));
        if (box == NULL) {
            PyMem_Free(items);
            PyMem_Free(free_stack);
            PyErr_NoMemory();
            return -1;
        }
        slc_err_t nr = slc_cq_node_init(&box->ready_node, sizeof(box->ready_node));
        if (nr == SLC_OK) {
            nr = slc_cq_node_init(&box->fence_node, sizeof(box->fence_node));
        }
        if (nr != SLC_OK) {
            PyMem_RawFree(box);
            PyMem_Free(items);
            PyMem_Free(free_stack);
            slc_py_set_err(st, nr, "slc_cq_node_init");
            return -1;
        }
    }

    PySluiceEngine *eng = (PySluiceEngine *)eng_obj;
    PySluiceCQ *cq = (cq_obj != Py_None) ? (PySluiceCQ *)cq_obj : NULL;

    if (!slc_py_guard_enter(&eng->guard)) {
        if (box != NULL) PyMem_RawFree(box);
        PyMem_Free(items);
        PyMem_Free(free_stack);
        slc_py_set_closed_err(st, "Engine is closed");
        return -1;
    }
    if (cq != NULL && !slc_py_guard_enter(&cq->guard)) {
        slc_py_guard_leave(&eng->guard);
        PyMem_RawFree(box);
        PyMem_Free(items);
        PyMem_Free(free_stack);
        slc_py_set_closed_err(st, "CompletionQueue is closed");
        return -1;
    }

    slc_committer_options_t opts;
    slc_err_t rc = slc_committer_options_init(&opts, sizeof(opts));
    if (rc == SLC_OK) {
        opts.total_items = (uint64_t)total_items;
        opts.max_reorder_window = window;
        opts.drain_mode = SLC_COMMITTER_DRAIN_MANUAL_PULL;
        opts.sink_fn = py_committer_collect_sink;
        opts.destroy_artifact = NULL; /* ZERO Py_DECREF on Sluice threads! */
        opts.sink_ctx = &self->sink_buf;
        if (cq != NULL) {
            opts.ready_cq_or_null = cq->cq;
            opts.ready_node_or_null = &box->ready_node;
            opts.ready_user_ctx = NULL;
            opts.ready_user_tag = (uint64_t)ready_user_tag;
        }
        slc_committer_t comm = NULL;
        rc = slc_committer_create_ex(eng->engine, &opts, &comm);
        if (rc == SLC_OK) {
            self->comm = comm;
        }
    }

    if (cq != NULL) slc_py_guard_leave(&cq->guard);
    slc_py_guard_leave(&eng->guard);

    if (rc != SLC_OK) {
        if (box != NULL) PyMem_RawFree(box);
        PyMem_Free(items);
        PyMem_Free(free_stack);
        slc_py_set_err(st, rc, "slc_committer_create_ex");
        return -1;
    }

    self->window = window;
    self->free_top = window;
    self->items = items;
    self->free_stack = free_stack;
    self->ready_box = box;
    self->engine_obj = Py_NewRef(eng_obj);
    self->cq_obj = (cq_obj != Py_None) ? Py_NewRef(cq_obj) : NULL;
    slc_py_guard_init(&self->guard);
    return 0;
}

static PyObject *committer_get_closed(PySluiceCommitter *self, void *closure) {
    return PyBool_FromLong(slc_py_guard_is_closed(&self->guard) ? 1 : 0);
}

static PyObject *committer_try_submit(PySluiceCommitter *self, PyObject *args) {
    unsigned long long ordinal = 0ULL;
    PyObject *obj = NULL;
    sluice_mod_state_t *st = slc_py_state_from_obj((PyObject *)self);

    if (!PyArg_ParseTuple(args, "KO:try_submit", &ordinal, &obj)) {
        return NULL;
    }
    if (!slc_py_guard_enter(&self->guard)) {
        return slc_py_set_closed_err(st, "OrderedCommitter is closed");
    }

    slc_err_t rc = SLC_OK;
    PyObject *rollback = NULL;
    int full = 0;
    int closed_inner = 0;

    Py_BEGIN_CRITICAL_SECTION(self);
    if (self->items == NULL || self->free_stack == NULL) {
        closed_inner = 1;
    } else if (self->free_top == 0u) {
        full = 1;
    } else {
        uint32_t sid = self->free_stack[--self->free_top];
        self->items[sid] = Py_NewRef(obj);
        rc = slc_committer_try_submit(self->comm, (uint64_t)ordinal, (void *)(uintptr_t)sid);
        if (rc != SLC_OK) {
            rollback = self->items[sid];
            self->items[sid] = NULL;
            self->free_stack[self->free_top++] = sid;
        }
    }
    Py_END_CRITICAL_SECTION();

    slc_py_guard_leave(&self->guard);
    Py_XDECREF(rollback);

    if (closed_inner) {
        return slc_py_set_closed_err(st, "OrderedCommitter is closed");
    }
    if (full || rc == SLC_ERR_BUSY) {
        Py_RETURN_FALSE;
    }
    if (rc != SLC_OK) {
        return slc_py_set_err(st, rc, "slc_committer_try_submit");
    }
    Py_RETURN_TRUE;
}

static PyObject *committer_finish(PySluiceCommitter *self, PyObject *args) {
    unsigned long long final_total = 0ULL;
    sluice_mod_state_t *st = slc_py_state_from_obj((PyObject *)self);
    if (!PyArg_ParseTuple(args, "K:finish", &final_total)) {
        return NULL;
    }
    if (!slc_py_guard_enter(&self->guard)) {
        return slc_py_set_closed_err(st, "OrderedCommitter is closed");
    }
    slc_err_t rc = slc_committer_finish(self->comm, (uint64_t)final_total);
    slc_py_guard_leave(&self->guard);
    if (rc != SLC_OK) {
        return slc_py_set_err(st, rc, "slc_committer_finish");
    }
    Py_RETURN_NONE;
}

static PyObject *committer_drain_ready(PySluiceCommitter *self, PyObject *args, PyObject *kwds) {
    static char *kwlist[] = {"max_items", NULL};
    PyObject *max_obj = Py_None;
    sluice_mod_state_t *st = slc_py_state_from_obj((PyObject *)self);

    if (!PyArg_ParseTupleAndKeywords(args, kwds, "|O:drain_ready", kwlist, &max_obj)) {
        return NULL;
    }
    if (!slc_py_guard_enter(&self->guard)) {
        return slc_py_set_closed_err(st, "OrderedCommitter is closed");
    }

    uint32_t cap = self->window;
    if (max_obj != Py_None) {
        long long m = PyLong_AsLongLong(max_obj);
        if (m == -1 && PyErr_Occurred()) {
            slc_py_guard_leave(&self->guard);
            return NULL;
        }
        if (m < 1) {
            slc_py_guard_leave(&self->guard);
            PyErr_SetString(PyExc_ValueError, "max_items must be >= 1");
            return NULL;
        }
        if ((uint64_t)m < (uint64_t)cap) {
            cap = (uint32_t)m;
        }
    }

    if (atomic_exchange_explicit(&self->drain_busy, 1u, memory_order_acq_rel) != 0u) {
        slc_py_guard_leave(&self->guard);
        return slc_py_set_err(st, SLC_ERR_BUSY, "concurrent drain_ready() in progress");
    }

    py_commit_entry_t stack_entries[64];
    py_commit_entry_t *entries = stack_entries;
    int entries_heap = 0;
    if (cap > 64u) {
        entries = (py_commit_entry_t *)PyMem_Malloc((size_t)cap * sizeof(py_commit_entry_t));
        if (entries == NULL) {
            atomic_store_explicit(&self->drain_busy, 0u, memory_order_release);
            slc_py_guard_leave(&self->guard);
            return PyErr_NoMemory();
        }
        entries_heap = 1;
    }

    self->sink_buf.entries = entries;
    self->sink_buf.cap = (size_t)cap;
    self->sink_buf.count = 0u;

    uint32_t drained = 0u;
    slc_err_t rc = slc_committer_drain_ready(self->comm, cap, &drained);
    size_t got = self->sink_buf.count;
    self->sink_buf.entries = NULL;
    self->sink_buf.cap = 0u;
    self->sink_buf.count = 0u;

    PyObject *stack_popped[64];
    PyObject **popped = stack_popped;
    int popped_heap = 0;
    if (got > 64u) {
        popped = (PyObject **)PyMem_Malloc(got * sizeof(PyObject *));
        if (popped == NULL) {
            /* Drain and decref items one-by-one outside CS to prevent leaks on OOM. */
            for (size_t i = 0u; i < got; ++i) {
                PyObject *tmp = NULL;
                uint32_t sid = entries[i].slot_id;
                Py_BEGIN_CRITICAL_SECTION(self);
                if (self->items != NULL && self->free_stack != NULL &&
                    sid >= 1u && sid <= self->window) {
                    tmp = self->items[sid];
                    self->items[sid] = NULL;
                    self->free_stack[self->free_top++] = sid;
                }
                Py_END_CRITICAL_SECTION();
                Py_XDECREF(tmp);
            }
            atomic_store_explicit(&self->drain_busy, 0u, memory_order_release);
            slc_py_guard_leave(&self->guard);
            if (entries_heap) PyMem_Free(entries);
            return PyErr_NoMemory();
        }
        popped_heap = 1;
    }

    Py_BEGIN_CRITICAL_SECTION(self);
    for (size_t i = 0u; i < got; ++i) {
        uint32_t sid = entries[i].slot_id;
        if (self->items != NULL && self->free_stack != NULL &&
            sid >= 1u && sid <= self->window) {
            popped[i] = self->items[sid];
            self->items[sid] = NULL;
            self->free_stack[self->free_top++] = sid;
        } else {
            popped[i] = NULL;
        }
    }
    Py_END_CRITICAL_SECTION();

    atomic_store_explicit(&self->drain_busy, 0u, memory_order_release);
    slc_py_guard_leave(&self->guard);

    if (rc != SLC_OK) {
        for (size_t i = 0u; i < got; ++i) {
            Py_XDECREF(popped[i]);
        }
        if (popped_heap) PyMem_Free(popped);
        if (entries_heap) PyMem_Free(entries);
        return slc_py_set_err(st, rc, "slc_committer_drain_ready");
    }

    PyObject *list = PyList_New((Py_ssize_t)got);
    if (list == NULL) {
        for (size_t i = 0u; i < got; ++i) {
            Py_XDECREF(popped[i]);
        }
        if (popped_heap) PyMem_Free(popped);
        if (entries_heap) PyMem_Free(entries);
        return NULL;
    }

    for (size_t i = 0u; i < got; ++i) {
        PyObject *ord_obj = PyLong_FromUnsignedLongLong(entries[i].ordinal);
        PyObject *item = popped[i] != NULL ? popped[i] : Py_NewRef(Py_None);
        popped[i] = NULL;
        PyObject *tup = (ord_obj != NULL) ? PyTuple_New(2) : NULL;
        if (ord_obj == NULL || tup == NULL) {
            Py_XDECREF(ord_obj);
            Py_DECREF(item);
            Py_XDECREF(tup);
            for (size_t j = i + 1u; j < got; ++j) {
                Py_XDECREF(popped[j]);
            }
            Py_DECREF(list);
            if (popped_heap) PyMem_Free(popped);
            if (entries_heap) PyMem_Free(entries);
            return NULL;
        }
        PyTuple_SET_ITEM(tup, 0, ord_obj);
        PyTuple_SET_ITEM(tup, 1, item); /* steals ref */
        PyList_SET_ITEM(list, (Py_ssize_t)i, tup);
    }

    if (popped_heap) PyMem_Free(popped);
    if (entries_heap) PyMem_Free(entries);
    return list;
}

static PyObject *committer_stats(PySluiceCommitter *self, PyObject *Py_UNUSED(ignored)) {
    sluice_mod_state_t *st = slc_py_state_from_obj((PyObject *)self);
    if (!slc_py_guard_enter(&self->guard)) {
        return slc_py_set_closed_err(st, "OrderedCommitter is closed");
    }
    slc_committer_stats_t s;
    memset(&s, 0, sizeof(s));
    s.struct_size = (uint32_t)sizeof(s);
    s.abi_version = SLC_COMMITTER_STATS_ABI_VERSION;
    slc_err_t rc = slc_committer_get_stats(self->comm, &s);
    slc_py_guard_leave(&self->guard);
    if (rc != SLC_OK) {
        return slc_py_set_err(st, rc, "slc_committer_get_stats");
    }
    PyObject *d = PyDict_New();
    if (d == NULL) return NULL;
    if (dict_set_u64_cm(d, "total_items", s.total_items) < 0 ||
        dict_set_u64_cm(d, "window_size", s.window_size) < 0 ||
        dict_set_u64_cm(d, "next_commit_ord", s.next_commit_ord) < 0 ||
        dict_set_u64_cm(d, "buffered_items", s.buffered_items) < 0 ||
        dict_set_u64_cm(d, "failed", s.failed) < 0 ||
        dict_set_u64_cm(d, "done", s.done) < 0 ||
        dict_set_u64_cm(d, "total_items_64", s.total_items_64) < 0 ||
        dict_set_u64_cm(d, "next_commit_ord_64", s.next_commit_ord_64) < 0 ||
        dict_set_u64_cm(d, "finished", s.finished) < 0 ||
        dict_set_u64_cm(d, "drain_mode", s.drain_mode) < 0) {
        Py_DECREF(d);
        return NULL;
    }
    return d;
}

static PyObject *committer_close(PySluiceCommitter *self, PyObject *Py_UNUSED(ignored)) {
    sluice_mod_state_t *st = slc_py_state_from_obj((PyObject *)self);
    slc_py_close_state_t cs = slc_py_guard_try_begin_close(&self->guard);
    if (cs == SLC_PY_CLOSE_ALREADY_CLOSED) {
        Py_RETURN_NONE;
    }
    if (cs != SLC_PY_CLOSE_BEGIN) {
        return slc_py_set_err(st, SLC_ERR_BUSY,
                              "cannot close OrderedCommitter while concurrent operations are in flight");
    }

    slc_err_t rc = slc_committer_destroy(self->comm);
    if (rc == SLC_OK || rc == SLC_ERR_FORK_POISONED) {
        self->comm = NULL;
        /* Lifetime A: retire ready_node_box via FIFO fence on ready_cq (or CQ destroy list). */
        if (self->ready_box != NULL) {
            py_ready_node_box_t *box = self->ready_box;
            self->ready_box = NULL;
            if (self->cq_obj != NULL) {
                slc_py_cq_retire_ready_box((PySluiceCQ *)self->cq_obj, box);
            } else {
                PyMem_RawFree(box);
            }
        }
        /* All Py_DECREF run strictly on the calling Python thread. */
        committer_release_slot_table(self);
        slc_py_guard_finish_closed(&self->guard);
        Py_RETURN_NONE;
    }

    slc_py_guard_abort_close(&self->guard);
    return slc_py_set_err(st, rc, "slc_committer_destroy");
}

static PyObject *committer_enter(PySluiceCommitter *self, PyObject *Py_UNUSED(ignored)) {
    return Py_NewRef((PyObject *)self);
}

static PyObject *committer_exit(PySluiceCommitter *self, PyObject *args) {
    PyObject *r = committer_close(self, NULL);
    if (r == NULL) return NULL;
    Py_DECREF(r);
    Py_RETURN_NONE;
}

static PyGetSetDef committer_getset[] = {
    {"closed", (getter)committer_get_closed, NULL, "True if OrderedCommitter is closed", NULL},
    {NULL, NULL, NULL, NULL, NULL}
};

static PyMethodDef committer_methods[] = {
    {"try_submit", SLC_PY_CFUNC(committer_try_submit), METH_VARARGS,
     "Non-blocking submit(ordinal, item) -> bool (False on full window)"},
    {"finish", SLC_PY_CFUNC(committer_finish), METH_VARARGS,
     "Seal an unbounded committer with final_total_items"},
    {"drain_ready", SLC_PY_CFUNC(committer_drain_ready), METH_VARARGS | METH_KEYWORDS,
     "Pull contiguous ready items as list[(ordinal, item)]"},
    {"stats", SLC_PY_CFUNC(committer_stats), METH_NOARGS,
     "Return lock-free OrderedCommitter stats dict"},
    {"close", SLC_PY_CFUNC(committer_close), METH_NOARGS,
     "Destroy the committer and release buffered Python objects on this thread"},
    {"__enter__", SLC_PY_CFUNC(committer_enter), METH_NOARGS, "Enter context manager"},
    {"__exit__", SLC_PY_CFUNC(committer_exit), METH_VARARGS, "Exit context manager"},
    {NULL, NULL, 0, NULL}
};

static PyType_Slot committer_slots[] = {
    {Py_tp_doc, (void *)"Sluice MANUAL_PULL OrderedCommitter (zero Python C-API on Sluice threads)"},
    {Py_tp_new, (void *)(uintptr_t)committer_new},
    {Py_tp_init, (void *)(uintptr_t)committer_init},
    {Py_tp_dealloc, (void *)(uintptr_t)committer_dealloc},
    {Py_tp_traverse, (void *)(uintptr_t)committer_traverse},
    {Py_tp_clear, (void *)(uintptr_t)committer_clear},
    {Py_tp_getset, committer_getset},
    {Py_tp_methods, committer_methods},
    {0, NULL}
};

PyType_Spec slc_py_committer_spec = {
    .name = "sluice._sluice_ext.OrderedCommitter",
    .basicsize = sizeof(PySluiceCommitter),
    .itemsize = 0,
    .flags = SLC_PY_BASE_TPFLAGS,
    .slots = committer_slots,
};
