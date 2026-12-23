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

/* --------------------------------------------------------------------------
 * OrderedCommitter control block helpers
 * -------------------------------------------------------------------------- */
void py_committer_ctrl_release(py_committer_ctrl_t *c) {
    if (c == NULL) {
        return;
    }
    if (atomic_fetch_sub_explicit(&c->refcnt, 1u, memory_order_acq_rel) != 1u) {
        return;
    }
    if (c->comm != NULL) {
        slc_committer_t comm = c->comm;
        c->comm = NULL;
        (void)slc_committer_destroy(comm);
        slc_py_guard_finish_closed(&c->guard);
    }
    if (c->ready_box != NULL) {
        py_ready_node_box_t *box = c->ready_box;
        c->ready_box = NULL;
        if (c->cq_ctrl != NULL) {
            slc_py_cq_retire_ready_box(c->cq_ctrl, box);
        } else {
            PyMem_RawFree(box);
        }
    }
    py_cq_ctrl_t *wcqc = c->watch_cq_ctrl;
    c->watch_cq_ctrl = NULL;
    py_cq_ctrl_release(wcqc);
    py_cq_ctrl_t *cqc = c->cq_ctrl;
    c->cq_ctrl = NULL;
    py_cq_ctrl_release(cqc);
    py_engine_ctrl_t *ec = c->engine_ctrl;
    c->engine_ctrl = NULL;
    py_engine_ctrl_release(ec);
    PyMem_RawFree(c);
}

/* --------------------------------------------------------------------------
 * 3.13t GC-safe slot table management:
 * - self->items (atomic pointer to _Atomic uintptr_t[window+1]) is allocated
 *   once in committer_init() and NEVER freed until committer_dealloc() (after
 *   PyObject_GC_UnTrack when refcount == 0).
 * - committer_traverse() reads self->items and each slot atomically with
 *   acquire ordering and ZERO locks (deadlock-free during STW GC, race-free
 *   and UAF-free against concurrent close() / gc.get_referents() on 3.13t).
 * - committer_release_slot_table() clears slots inside Py_BEGIN_CRITICAL_SECTION
 *   and Py_XDECREFs them outside the critical section.
 * -------------------------------------------------------------------------- */
static void committer_release_slot_table(PySluiceCommitter *self) {
    _Atomic uintptr_t *items = (_Atomic uintptr_t *)atomic_load_explicit(
        &self->items, memory_order_acquire);
    uint32_t win = self->window;
    if (items == NULL || win == 0u) {
        Py_BEGIN_CRITICAL_SECTION(self);
        self->slots_closed = 1u;
        self->free_top = 0u;
        Py_END_CRITICAL_SECTION();
        return;
    }

    PyObject *stack_tmp[64];
    PyObject **tmp = stack_tmp;
    int tmp_heap = 0;
    if (win > 64u) {
        tmp = (PyObject **)PyMem_Malloc((size_t)win * sizeof(PyObject *));
        if (tmp != NULL) {
            tmp_heap = 1;
        }
    }

    if (tmp != NULL) {
        size_t count = 0u;
        Py_BEGIN_CRITICAL_SECTION(self);
        self->slots_closed = 1u;
        self->free_top = 0u;
        for (uint32_t i = 1u; i <= win; ++i) {
            PyObject *obj = (PyObject *)atomic_exchange_explicit(
                &items[i], (uintptr_t)0, memory_order_acq_rel);
            if (obj != NULL) {
                tmp[count++] = obj;
            }
        }
        Py_END_CRITICAL_SECTION();

        for (size_t i = 0u; i < count; ++i) {
            Py_DECREF(tmp[i]);
        }
        if (tmp_heap) {
            PyMem_Free(tmp);
        }
    } else {
        /* OOM fallback: pop slots one-by-one outside critical section. */
        Py_BEGIN_CRITICAL_SECTION(self);
        self->slots_closed = 1u;
        self->free_top = 0u;
        Py_END_CRITICAL_SECTION();
        for (uint32_t i = 1u; i <= win; ++i) {
            PyObject *obj = NULL;
            Py_BEGIN_CRITICAL_SECTION(self);
            obj = (PyObject *)atomic_exchange_explicit(
                &items[i], (uintptr_t)0, memory_order_acq_rel);
            Py_END_CRITICAL_SECTION();
            Py_XDECREF(obj);
        }
    }
}

static int committer_traverse(PySluiceCommitter *self, visitproc visit, void *arg) {
    Py_VISIT(Py_TYPE(self));
    _Atomic uintptr_t *items = (_Atomic uintptr_t *)atomic_load_explicit(
        &self->items, memory_order_acquire);
    if (items != NULL) {
        uint32_t win = self->window;
        for (uint32_t i = 1u; i <= win; ++i) {
            PyObject *obj = (PyObject *)atomic_load_explicit(
                &items[i], memory_order_acquire);
            Py_VISIT(obj);
        }
    }
    return 0;
}

static int committer_clear(PySluiceCommitter *self) {
    committer_release_slot_table(self);
    return 0;
}

static void committer_dealloc(PySluiceCommitter *self) {
    PyObject_GC_UnTrack(self);
    PyObject *exc_t = NULL, *exc_v = NULL, *exc_tb = NULL;
    PyErr_Fetch(&exc_t, &exc_v, &exc_tb);
    py_committer_ctrl_t *ctrl = self->ctrl;
    self->ctrl = NULL;
    if (ctrl != NULL) {
        py_committer_ctrl_release(ctrl);
    }
    committer_release_slot_table(self);
    _Atomic uintptr_t *items = (_Atomic uintptr_t *)atomic_exchange_explicit(
        &self->items, (uintptr_t)0, memory_order_acq_rel);
    if (items != NULL) {
        PyMem_Free((void *)items);
    }
    if (self->free_stack != NULL) {
        PyMem_Free(self->free_stack);
        self->free_stack = NULL;
    }
    PyErr_Restore(exc_t, exc_v, exc_tb);
    PyTypeObject *tp = Py_TYPE(self);
    tp->tp_free((PyObject *)self);
    Py_DECREF(tp);
}

static PyObject *committer_new(PyTypeObject *type, PyObject *args, PyObject *kwds) {
    PySluiceCommitter *self = (PySluiceCommitter *)type->tp_alloc(type, 0);
    if (self != NULL) {
        self->ctrl = NULL;
        self->window = 0u;
        self->free_top = 0u;
        self->slots_closed = 0u;
        atomic_init(&self->items, (uintptr_t)0);
        self->free_stack = NULL;
        atomic_init(&self->drain_busy, 0u);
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

    if (self->ctrl != NULL) {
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

    _Atomic uintptr_t *items = (_Atomic uintptr_t *)PyMem_Calloc(
        (size_t)window + 1u, sizeof(_Atomic uintptr_t));
    uint32_t *free_stack = (uint32_t *)PyMem_Malloc((size_t)window * sizeof(uint32_t));
    if (items == NULL || free_stack == NULL) {
        if (items != NULL) PyMem_Free((void *)items);
        if (free_stack != NULL) PyMem_Free(free_stack);
        PyErr_NoMemory();
        return -1;
    }
    for (uint32_t i = 0u; i <= window; ++i) {
        atomic_init(&items[i], (uintptr_t)0);
    }
    for (uint32_t i = 0u; i < window; ++i) {
        free_stack[i] = window - i; /* pop order: 1, 2, ..., window */
    }

    py_ready_node_box_t *box = NULL;
    if (cq_obj != Py_None) {
        box = (py_ready_node_box_t *)PyMem_RawCalloc(1u, sizeof(py_ready_node_box_t));
        if (box == NULL) {
            PyMem_Free((void *)items);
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
            PyMem_Free((void *)items);
            PyMem_Free(free_stack);
            slc_py_set_err(st, nr, "slc_cq_node_init");
            return -1;
        }
    }

    py_committer_ctrl_t *ctrl = (py_committer_ctrl_t *)PyMem_RawCalloc(1u, sizeof(py_committer_ctrl_t));
    if (ctrl == NULL) {
        if (box != NULL) PyMem_RawFree(box);
        PyMem_Free((void *)items);
        PyMem_Free(free_stack);
        PyErr_NoMemory();
        return -1;
    }
    atomic_init(&ctrl->refcnt, 1u);
    slc_py_guard_init(&ctrl->guard);

    py_engine_ctrl_t *eng_ctrl = ((PySluiceEngine *)eng_obj)->ctrl;
    py_cq_ctrl_t *cq_ctrl = (cq_obj != Py_None) ? ((PySluiceCQ *)cq_obj)->ctrl : NULL;

    if (eng_ctrl == NULL || !slc_py_guard_enter(&eng_ctrl->guard)) {
        PyMem_RawFree(ctrl);
        if (box != NULL) PyMem_RawFree(box);
        PyMem_Free((void *)items);
        PyMem_Free(free_stack);
        slc_py_set_closed_err(st, "Engine is closed");
        return -1;
    }
    if (cq_obj != Py_None && (cq_ctrl == NULL || !slc_py_guard_enter(&cq_ctrl->guard))) {
        slc_py_guard_leave(&eng_ctrl->guard);
        PyMem_RawFree(ctrl);
        PyMem_RawFree(box);
        PyMem_Free((void *)items);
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
        opts.sink_ctx = &ctrl->sink_buf;
        if (cq_ctrl != NULL) {
            opts.ready_cq_or_null = cq_ctrl->cq;
            opts.ready_node_or_null = &box->ready_node;
            opts.ready_user_ctx = NULL;
            opts.ready_user_tag = (uint64_t)ready_user_tag;
        }
        slc_committer_t comm = NULL;
        rc = slc_committer_create_ex(eng_ctrl->engine, &opts, &comm);
        if (rc == SLC_OK) {
            ctrl->comm = comm;
        }
    }

    if (cq_ctrl != NULL) slc_py_guard_leave(&cq_ctrl->guard);
    slc_py_guard_leave(&eng_ctrl->guard);

    if (rc != SLC_OK) {
        PyMem_RawFree(ctrl);
        if (box != NULL) PyMem_RawFree(box);
        PyMem_Free((void *)items);
        PyMem_Free(free_stack);
        slc_py_set_err(st, rc, "slc_committer_create_ex");
        return -1;
    }

    py_engine_ctrl_retain(eng_ctrl);
    ctrl->engine_ctrl = eng_ctrl;
    if (cq_ctrl != NULL) {
        py_cq_ctrl_retain(cq_ctrl);
        ctrl->cq_ctrl = cq_ctrl;
    }
    ctrl->ready_box = box;

    /* Publish window before items (release) so committer_traverse() sees valid window. */
    self->window = window;
    self->free_top = window;
    self->slots_closed = 0u;
    self->free_stack = free_stack;
    atomic_store_explicit(&self->items, (uintptr_t)items, memory_order_release);
    self->ctrl = ctrl;
    return 0;
}

static PyObject *committer_get_closed(PySluiceCommitter *self, void *closure) {
    py_committer_ctrl_t *ctrl = self->ctrl;
    return PyBool_FromLong((ctrl == NULL || slc_py_guard_is_closed(&ctrl->guard)) ? 1 : 0);
}

static PyObject *committer_try_submit(PySluiceCommitter *self, PyObject *args) {
    unsigned long long ordinal = 0ULL;
    PyObject *obj = NULL;
    sluice_mod_state_t *st = slc_py_state_from_obj((PyObject *)self);

    if (!PyArg_ParseTuple(args, "KO:try_submit", &ordinal, &obj)) {
        return NULL;
    }
    py_committer_ctrl_t *ctrl = self->ctrl;
    if (ctrl == NULL || !slc_py_guard_enter(&ctrl->guard)) {
        return slc_py_set_closed_err(st, "OrderedCommitter is closed");
    }

    slc_err_t rc = SLC_OK;
    PyObject *rollback = NULL;
    int full = 0;
    int closed_inner = 0;
    _Atomic uintptr_t *items = (_Atomic uintptr_t *)atomic_load_explicit(
        &self->items, memory_order_acquire);

    Py_BEGIN_CRITICAL_SECTION(self);
    if (self->slots_closed != 0u || items == NULL || self->free_stack == NULL) {
        closed_inner = 1;
    } else if (self->free_top == 0u) {
        full = 1;
    } else {
        uint32_t sid = self->free_stack[--self->free_top];
        atomic_store_explicit(&items[sid], (uintptr_t)Py_NewRef(obj), memory_order_release);
        rc = slc_committer_try_submit(ctrl->comm, (uint64_t)ordinal, (void *)(uintptr_t)sid);
        if (rc != SLC_OK) {
            rollback = (PyObject *)atomic_exchange_explicit(
                &items[sid], (uintptr_t)0, memory_order_acq_rel);
            self->free_stack[self->free_top++] = sid;
        }
    }
    Py_END_CRITICAL_SECTION();

    slc_py_guard_leave(&ctrl->guard);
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
    py_committer_ctrl_t *ctrl = self->ctrl;
    if (ctrl == NULL || !slc_py_guard_enter(&ctrl->guard)) {
        return slc_py_set_closed_err(st, "OrderedCommitter is closed");
    }
    slc_err_t rc = slc_committer_finish(ctrl->comm, (uint64_t)final_total);
    slc_py_guard_leave(&ctrl->guard);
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
    py_committer_ctrl_t *ctrl = self->ctrl;
    if (ctrl == NULL || !slc_py_guard_enter(&ctrl->guard)) {
        return slc_py_set_closed_err(st, "OrderedCommitter is closed");
    }

    uint32_t cap = self->window;
    if (max_obj != Py_None) {
        long long m = PyLong_AsLongLong(max_obj);
        if (m == -1 && PyErr_Occurred()) {
            slc_py_guard_leave(&ctrl->guard);
            return NULL;
        }
        if (m < 1) {
            slc_py_guard_leave(&ctrl->guard);
            PyErr_SetString(PyExc_ValueError, "max_items must be >= 1");
            return NULL;
        }
        if ((uint64_t)m < (uint64_t)cap) {
            cap = (uint32_t)m;
        }
    }

    if (atomic_exchange_explicit(&self->drain_busy, 1u, memory_order_acq_rel) != 0u) {
        slc_py_guard_leave(&ctrl->guard);
        return slc_py_set_err(st, SLC_ERR_BUSY, "concurrent drain_ready() in progress");
    }

    py_commit_entry_t stack_entries[64];
    py_commit_entry_t *entries = stack_entries;
    int entries_heap = 0;
    if (cap > 64u) {
        entries = (py_commit_entry_t *)PyMem_Malloc((size_t)cap * sizeof(py_commit_entry_t));
        if (entries == NULL) {
            atomic_store_explicit(&self->drain_busy, 0u, memory_order_release);
            slc_py_guard_leave(&ctrl->guard);
            return PyErr_NoMemory();
        }
        entries_heap = 1;
    }

    ctrl->sink_buf.entries = entries;
    ctrl->sink_buf.cap = (size_t)cap;
    ctrl->sink_buf.count = 0u;

    uint32_t drained = 0u;
    slc_err_t rc = slc_committer_drain_ready(ctrl->comm, cap, &drained);
    size_t got = ctrl->sink_buf.count;
    ctrl->sink_buf.entries = NULL;
    ctrl->sink_buf.cap = 0u;
    ctrl->sink_buf.count = 0u;

    _Atomic uintptr_t *items = (_Atomic uintptr_t *)atomic_load_explicit(
        &self->items, memory_order_acquire);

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
                if (self->slots_closed == 0u && items != NULL && self->free_stack != NULL &&
                    sid >= 1u && sid <= self->window) {
                    tmp = (PyObject *)atomic_exchange_explicit(
                        &items[sid], (uintptr_t)0, memory_order_acq_rel);
                    self->free_stack[self->free_top++] = sid;
                }
                Py_END_CRITICAL_SECTION();
                Py_XDECREF(tmp);
            }
            atomic_store_explicit(&self->drain_busy, 0u, memory_order_release);
            slc_py_guard_leave(&ctrl->guard);
            if (entries_heap) PyMem_Free(entries);
            return PyErr_NoMemory();
        }
        popped_heap = 1;
    }

    Py_BEGIN_CRITICAL_SECTION(self);
    for (size_t i = 0u; i < got; ++i) {
        uint32_t sid = entries[i].slot_id;
        if (self->slots_closed == 0u && items != NULL && self->free_stack != NULL &&
            sid >= 1u && sid <= self->window) {
            popped[i] = (PyObject *)atomic_exchange_explicit(
                &items[sid], (uintptr_t)0, memory_order_acq_rel);
            self->free_stack[self->free_top++] = sid;
        } else {
            popped[i] = NULL;
        }
    }
    Py_END_CRITICAL_SECTION();

    atomic_store_explicit(&self->drain_busy, 0u, memory_order_release);
    slc_py_guard_leave(&ctrl->guard);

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
    py_committer_ctrl_t *ctrl = self->ctrl;
    if (ctrl == NULL || !slc_py_guard_enter(&ctrl->guard)) {
        return slc_py_set_closed_err(st, "OrderedCommitter is closed");
    }
    slc_committer_stats_t s;
    memset(&s, 0, sizeof(s));
    s.struct_size = (uint32_t)sizeof(s);
    s.abi_version = SLC_COMMITTER_STATS_ABI_VERSION;
    slc_err_t rc = slc_committer_get_stats(ctrl->comm, &s);
    slc_py_guard_leave(&ctrl->guard);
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

static PyObject *committer_watch_window_impl(PySluiceCommitter *self,
                                             PyObject *args,
                                             PyObject *kwds,
                                             int return_gen) {
    static char *kwlist[] = {"target_ordinal", "cq", "user_tag", NULL};
    unsigned long long target_ordinal = 0ULL;
    PyObject *cq_obj = NULL;
    unsigned long long user_tag = 0ULL;
    sluice_mod_state_t *st = slc_py_state_from_obj((PyObject *)self);

    if (!PyArg_ParseTupleAndKeywords(
            args, kwds, "KO|K:watch_window", kwlist,
            &target_ordinal, &cq_obj, &user_tag)) {
        return NULL;
    }
    if (!PyObject_TypeCheck(cq_obj, st->cq_type)) {
        PyErr_SetString(PyExc_TypeError, "cq must be a sluice.CompletionQueue");
        return NULL;
    }

    py_committer_ctrl_t *ctrl = self->ctrl;
    py_cq_ctrl_t *cq_ctrl = ((PySluiceCQ *)cq_obj)->ctrl;
    if (ctrl == NULL || !slc_py_guard_enter(&ctrl->guard)) {
        return slc_py_set_closed_err(st, "OrderedCommitter is closed");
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
    py_cq_ctrl_t *old_watch_cq = NULL;
    uint64_t armed_gen = 0u;
    if (rc == SLC_OK) {
        Py_BEGIN_CRITICAL_SECTION(self);
        rc = slc_committer_watch_window(
            ctrl->comm, (uint64_t)target_ordinal, cq_ctrl->cq,
            &box->node, (void *)box, (uint64_t)user_tag);
        if (rc == SLC_PENDING) {
            ctrl->watch_box = box;
            ctrl->watch_gen += 1u;
            armed_gen = ctrl->watch_gen;
            py_cq_ctrl_retain(cq_ctrl);
            old_watch_cq = ctrl->watch_cq_ctrl;
            ctrl->watch_cq_ctrl = cq_ctrl;
        }
        Py_END_CRITICAL_SECTION();
    }
    slc_py_guard_leave(&cq_ctrl->guard);
    slc_py_guard_leave(&ctrl->guard);
    if (old_watch_cq != NULL) {
        py_cq_ctrl_release(old_watch_cq);
    }

    if (rc == SLC_PENDING) {
        if (return_gen) {
            return Py_BuildValue("(OK)", Py_True, (unsigned long long)armed_gen);
        }
        Py_RETURN_TRUE; /* Armed: one-shot COMMITTER_WINDOW event will fire on cq (or disarm frees box). */
    }
    PyMem_RawFree(box);
    if (rc == SLC_OK) {
        if (return_gen) {
            return Py_BuildValue("(OK)", Py_False, 0ULL);
        }
        Py_RETURN_FALSE; /* Already in window synchronously (0 CQ events). */
    }
    return slc_py_set_err(st, rc, "slc_committer_watch_window");
}

static PyObject *committer_watch_window(PySluiceCommitter *self, PyObject *args, PyObject *kwds) {
    return committer_watch_window_impl(self, args, kwds, 0);
}

static PyObject *committer_watch_window_gen(PySluiceCommitter *self, PyObject *args, PyObject *kwds) {
    return committer_watch_window_impl(self, args, kwds, 1);
}

static PyObject *committer_disarm_impl(PySluiceCommitter *self, int check_gen, uint64_t expected_gen) {
    sluice_mod_state_t *st = slc_py_state_from_obj((PyObject *)self);
    py_committer_ctrl_t *ctrl = self->ctrl;
    if (ctrl == NULL || !slc_py_guard_enter(&ctrl->guard)) {
        return slc_py_set_closed_err(st, "OrderedCommitter is closed");
    }
    bool disarmed = false;
    py_cq_node_box_t *to_free = NULL;
    py_cq_ctrl_t *old_watch_cq = NULL;
    slc_err_t rc = SLC_OK;
    Py_BEGIN_CRITICAL_SECTION(self);
    if (!check_gen || (ctrl->watch_box != NULL && ctrl->watch_gen == expected_gen)) {
        rc = slc_committer_disarm_window_watch(ctrl->comm, &disarmed);
        if (rc == SLC_OK) {
            if (disarmed) {
                to_free = ctrl->watch_box;
                old_watch_cq = ctrl->watch_cq_ctrl;
                ctrl->watch_cq_ctrl = NULL;
            }
            ctrl->watch_box = NULL;
        }
    }
    Py_END_CRITICAL_SECTION();
    slc_py_guard_leave(&ctrl->guard);
    if (to_free != NULL) {
        PyMem_RawFree(to_free);
    }
    if (old_watch_cq != NULL) {
        py_cq_ctrl_release(old_watch_cq);
    }
    if (rc != SLC_OK) {
        return slc_py_set_err(st, rc, "slc_committer_disarm_window_watch");
    }
    return PyBool_FromLong(disarmed ? 1 : 0);
}

static PyObject *committer_disarm_window_watch(PySluiceCommitter *self, PyObject *Py_UNUSED(ignored)) {
    return committer_disarm_impl(self, 0, 0u);
}

static PyObject *committer_disarm_window_watch_if_gen(PySluiceCommitter *self, PyObject *args) {
    unsigned long long expected_gen = 0ULL;
    if (!PyArg_ParseTuple(args, "K:_disarm_window_watch_if_gen", &expected_gen)) {
        return NULL;
    }
    return committer_disarm_impl(self, 1, (uint64_t)expected_gen);
}

static PyObject *committer_close(PySluiceCommitter *self, PyObject *Py_UNUSED(ignored)) {
    sluice_mod_state_t *st = slc_py_state_from_obj((PyObject *)self);
    py_committer_ctrl_t *ctrl = self->ctrl;
    if (ctrl == NULL) {
        Py_RETURN_NONE;
    }
    slc_py_close_state_t cs = slc_py_guard_try_begin_close(&ctrl->guard);
    if (cs == SLC_PY_CLOSE_ALREADY_CLOSED) {
        Py_RETURN_NONE;
    }
    if (cs != SLC_PY_CLOSE_BEGIN) {
        return slc_py_set_err(st, SLC_ERR_BUSY,
                              "cannot close OrderedCommitter while concurrent operations are in flight");
    }

    slc_err_t rc = slc_committer_destroy(ctrl->comm);
    if (rc == SLC_OK || rc == SLC_ERR_FORK_POISONED) {
        ctrl->comm = NULL;
        ctrl->watch_box = NULL; /* Any armed watch was posted to CQ by destroy() and freed on cq.drain(). */
        py_cq_ctrl_t *wcqc = ctrl->watch_cq_ctrl;
        ctrl->watch_cq_ctrl = NULL;
        /* Lifetime A: retire ready_node_box via FIFO fence on ready_cq (or CQ destroy list). */
        py_ready_node_box_t *box = ctrl->ready_box;
        ctrl->ready_box = NULL;
        py_cq_ctrl_t *cqc = ctrl->cq_ctrl;
        ctrl->cq_ctrl = NULL;
        py_engine_ctrl_t *ec = ctrl->engine_ctrl;
        ctrl->engine_ctrl = NULL;

        if (box != NULL) {
            if (cqc != NULL) {
                slc_py_cq_retire_ready_box(cqc, box);
            } else {
                PyMem_RawFree(box);
            }
        }
        /* All Py_DECREF run strictly on the calling Python thread. */
        committer_release_slot_table(self);
        slc_py_guard_finish_closed(&ctrl->guard);
        py_cq_ctrl_release(wcqc);
        py_cq_ctrl_release(cqc);
        py_engine_ctrl_release(ec);
        Py_RETURN_NONE;
    }

    slc_py_guard_abort_close(&ctrl->guard);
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
    {"watch_window", SLC_PY_CFUNC(committer_watch_window), METH_VARARGS | METH_KEYWORDS,
     "Arm one-shot SLUICE_1.8 window-entry watch on cq -> bool (True=armed, False=in_window)"},
    {"_watch_window_gen", SLC_PY_CFUNC(committer_watch_window_gen), METH_VARARGS | METH_KEYWORDS,
     "Internal: arm window watch and return (armed, generation)"},
    {"disarm_window_watch", SLC_PY_CFUNC(committer_disarm_window_watch), METH_NOARGS,
     "Disarm armed SLUICE_1.8 window-entry watch -> bool (True if disarmed before fire)"},
    {"_disarm_window_watch_if_gen", SLC_PY_CFUNC(committer_disarm_window_watch_if_gen), METH_VARARGS,
     "Internal: disarm window watch only if its generation matches expected_gen"},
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
