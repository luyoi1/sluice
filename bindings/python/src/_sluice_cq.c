#include "_sluice_internal.h"

#if defined(__linux__)
#  include <sys/eventfd.h>
#  define SLC_PY_USE_EVENTFD 1
#elif !defined(_WIN32)
#  include <fcntl.h>
#  define SLC_PY_USE_PIPE 1
#else
#  include <winsock2.h>
#  include <ws2tcpip.h>
#  pragma comment(lib, "ws2_32.lib")
#  define SLC_PY_USE_WINSOCK 1
#endif

static int dict_set_u64_cq(PyObject *d, const char *k, uint64_t v) {
    PyObject *o = PyLong_FromUnsignedLongLong(v);
    if (o == NULL) return -1;
    int rc = PyDict_SetItemString(d, k, o);
    Py_DECREF(o);
    return rc;
}

static int dict_set_i64_cq(PyObject *d, const char *k, int64_t v) {
    PyObject *o = PyLong_FromLongLong(v);
    if (o == NULL) return -1;
    int rc = PyDict_SetItemString(d, k, o);
    Py_DECREF(o);
    return rc;
}

/* --------------------------------------------------------------------------
 * Wake transport (eventfd / pipe / Windows loopback socketpair)
 * -------------------------------------------------------------------------- */
static void py_cq_wake_fn(void *ctx) {
    py_cq_wake_ctx_t *w = (py_cq_wake_ctx_t *)ctx;
#if !defined(_WIN32)
    if (getpid() != w->owner_pid) {
        return; /* Forked child must never signal parent's wake fd. */
    }
#endif
    if (atomic_exchange_explicit(&w->notified, 1u, memory_order_acq_rel) == 0u) {
#if defined(SLC_PY_USE_EVENTFD)
        uint64_t val = UINT64_C(1);
        ssize_t r;
        do {
            r = write(w->wfd, &val, sizeof(val));
        } while (r < 0 && errno == EINTR);
        (void)r;
#elif defined(SLC_PY_USE_PIPE)
        unsigned char b = 1u;
        ssize_t r;
        do {
            r = write(w->wfd, &b, 1u);
        } while (r < 0 && errno == EINTR);
        (void)r;
#elif defined(SLC_PY_USE_WINSOCK)
        char b = 1;
        (void)send((SOCKET)w->wfd, &b, 1, 0);
#endif
    }
}

static void py_cq_wake_drain_fd(py_cq_wake_ctx_t *w) {
#if !defined(_WIN32)
    if (getpid() != w->owner_pid) {
        return;
    }
    unsigned char buf[128];
    for (;;) {
        ssize_t r = read(w->rfd, buf, sizeof(buf));
        if (r > 0) {
            if ((size_t)r < sizeof(buf)) {
                break;
            }
            continue;
        }
        if (r < 0 && errno == EINTR) {
            continue;
        }
        break; /* EAGAIN / EWOULDBLOCK / EOF */
    }
#else
    char buf[128];
    for (;;) {
        int r = recv((SOCKET)w->rfd, buf, (int)sizeof(buf), 0);
        if (r <= 0) {
            break;
        }
    }
#endif
}

static int py_cq_wake_create(py_cq_wake_ctx_t **out_w) {
    py_cq_wake_ctx_t *w = (py_cq_wake_ctx_t *)PyMem_RawCalloc(1u, sizeof(py_cq_wake_ctx_t));
    if (w == NULL) {
        return -1;
    }
    atomic_init(&w->notified, 0u);
#if defined(SLC_PY_USE_EVENTFD)
    int efd = eventfd(0, EFD_NONBLOCK | EFD_CLOEXEC);
    if (efd < 0) {
        PyMem_RawFree(w);
        return -1;
    }
    w->rfd = efd;
    w->wfd = efd;
    w->owner_pid = getpid();
#elif defined(SLC_PY_USE_PIPE)
    int fds[2] = {-1, -1};
    if (pipe(fds) != 0) {
        PyMem_RawFree(w);
        return -1;
    }
    for (int i = 0; i < 2; ++i) {
        int fd_flags = fcntl(fds[i], F_GETFD);
        int fl_flags = fcntl(fds[i], F_GETFL);
        if (fd_flags < 0 || fl_flags < 0 ||
            fcntl(fds[i], F_SETFD, fd_flags | FD_CLOEXEC) < 0 ||
            fcntl(fds[i], F_SETFL, fl_flags | O_NONBLOCK) < 0) {
            close(fds[0]);
            close(fds[1]);
            PyMem_RawFree(w);
            return -1;
        }
    }
    w->rfd = fds[0];
    w->wfd = fds[1];
    w->owner_pid = getpid();
#elif defined(SLC_PY_USE_WINSOCK)
    WSADATA wsa;
    if (WSAStartup(MAKEWORD(2, 2), &wsa) != 0) {
        PyMem_RawFree(w);
        return -1;
    }
    w->wsa_inited = 1;
    SOCKET listener = WSASocketW(AF_INET, SOCK_STREAM, IPPROTO_TCP, NULL, 0, WSA_FLAG_NO_HANDLE_INHERIT);
    SOCKET client = WSASocketW(AF_INET, SOCK_STREAM, IPPROTO_TCP, NULL, 0, WSA_FLAG_NO_HANDLE_INHERIT);
    if (listener == INVALID_SOCKET || client == INVALID_SOCKET) {
        if (listener != INVALID_SOCKET) closesocket(listener);
        if (client != INVALID_SOCKET) closesocket(client);
        WSACleanup();
        PyMem_RawFree(w);
        return -1;
    }
    struct sockaddr_in addr;
    memset(&addr, 0, sizeof(addr));
    addr.sin_family = AF_INET;
    addr.sin_addr.s_addr = htonl(INADDR_LOOPBACK);
    addr.sin_port = 0;
    int addrlen = (int)sizeof(addr);
    if (bind(listener, (struct sockaddr *)&addr, addrlen) != 0 ||
        listen(listener, 1) != 0 ||
        getsockname(listener, (struct sockaddr *)&addr, &addrlen) != 0 ||
        connect(client, (struct sockaddr *)&addr, addrlen) != 0) {
        closesocket(listener);
        closesocket(client);
        WSACleanup();
        PyMem_RawFree(w);
        return -1;
    }
    SOCKET server = accept(listener, NULL, NULL);
    closesocket(listener);
    if (server == INVALID_SOCKET) {
        closesocket(client);
        WSACleanup();
        PyMem_RawFree(w);
        return -1;
    }
    u_long nb = 1u;
    ioctlsocket(client, FIONBIO, &nb);
    ioctlsocket(server, FIONBIO, &nb);
    w->rfd = (uintptr_t)server;
    w->wfd = (uintptr_t)client;
#endif
    *out_w = w;
    return 0;
}

static void py_cq_wake_destroy(py_cq_wake_ctx_t *w) {
    if (w == NULL) {
        return;
    }
#if defined(_WIN32)
    closesocket((SOCKET)w->rfd);
    closesocket((SOCKET)w->wfd);
    if (w->wsa_inited) {
        WSACleanup();
    }
#else
    if (w->wfd >= 0 && w->wfd != w->rfd) {
        close(w->wfd);
    }
    if (w->rfd >= 0) {
        close(w->rfd);
    }
#endif
    PyMem_RawFree(w);
}

/* --------------------------------------------------------------------------
 * Lifetime A / C retirement helpers for OrderedCommitter ready_node_box
 * -------------------------------------------------------------------------- */
void slc_py_cq_retire_ready_box(PySluiceCQ *cq_obj, py_ready_node_box_t *box) {
    if (box == NULL) {
        return;
    }
    if (cq_obj != NULL && slc_py_guard_enter(&cq_obj->guard)) {
        slc_err_t rc = slc_cq_post(cq_obj->cq, &box->fence_node, box,
                                   PY_CQ_INTERNAL_FENCE_TAG, SLC_OK);
        slc_py_guard_leave(&cq_obj->guard);
        if (rc == SLC_OK) {
            return; /* Will be freed when FIFO fence event is popped in cq.drain()! */
        }
    }
    /* CQ already closed or unavailable: defer free until after slc_cq_destroy() == SLC_OK. */
    if (cq_obj != NULL && !slc_py_guard_is_closed(&cq_obj->guard)) {
        Py_BEGIN_CRITICAL_SECTION(cq_obj);
        box->next_retired = cq_obj->retired_boxes;
        cq_obj->retired_boxes = box;
        Py_END_CRITICAL_SECTION();
    } else {
        PyMem_RawFree(box);
    }
}

static void cq_free_retired_boxes(PySluiceCQ *self) {
    py_ready_node_box_t *head = NULL;
    Py_BEGIN_CRITICAL_SECTION(self);
    head = self->retired_boxes;
    self->retired_boxes = NULL;
    Py_END_CRITICAL_SECTION();

    while (head != NULL) {
        py_ready_node_box_t *next = head->next_retired;
        PyMem_RawFree(head);
        head = next;
    }
}

void slc_py_cq_drain_fences_raw(PySluiceCQ *self) {
    if (self->cq == NULL) {
        return;
    }
    slc_cq_event_t evs[32];
    for (;;) {
        uint32_t flags = 0u;
        size_t n = slc_cq_drain(self->cq, evs, 32u, &flags);
        for (size_t i = 0u; i < n; ++i) {
            if (evs[i].kind == SLC_CQ_EVENT_USER_NODE &&
                evs[i].user_tag == PY_CQ_INTERNAL_FENCE_TAG &&
                evs[i].user_ctx != NULL) {
                PyMem_RawFree((py_ready_node_box_t *)evs[i].user_ctx);
            }
        }
        if (n == 0u && (flags & SLC_CQ_FLAG_MORE) == 0u) {
            break;
        }
    }
}

/* --------------------------------------------------------------------------
 * _OpBox (pins slc_op_storage_t until BOTH drained==1 AND cancelling==0)
 * -------------------------------------------------------------------------- */
static int op_box_traverse(PySluiceOpBox *self, visitproc visit, void *arg) {
    Py_VISIT(Py_TYPE(self));
    Py_VISIT(self->cq_obj);
    Py_VISIT(self->target_obj);
    return 0;
}

static int op_box_clear(PySluiceOpBox *self) {
    if (atomic_load_explicit(&self->drained, memory_order_acquire) != 0u &&
        atomic_load_explicit(&self->cancelling, memory_order_acquire) == 0u) {
        Py_CLEAR(self->cq_obj);
        Py_CLEAR(self->target_obj);
    }
    return 0;
}

static void op_box_dealloc(PySluiceOpBox *self) {
    PyObject_GC_UnTrack(self);
    Py_CLEAR(self->cq_obj);
    Py_CLEAR(self->target_obj);
    PyTypeObject *tp = Py_TYPE(self);
    tp->tp_free((PyObject *)self);
    Py_DECREF(tp);
}

PySluiceOpBox *slc_py_op_box_new(sluice_mod_state_t *st, PyObject *cq_obj,
                                 PyObject *target_obj, uint64_t op_id, uint32_t kind) {
    PySluiceOpBox *self = (PySluiceOpBox *)st->op_box_type->tp_alloc(st->op_box_type, 0);
    if (self == NULL) {
        return NULL;
    }
    memset(&self->storage, 0, sizeof(self->storage));
    self->op = NULL;
    self->cq_obj = Py_NewRef(cq_obj);
    self->target_obj = Py_NewRef(target_obj);
    self->op_id = op_id;
    self->kind = kind;
    atomic_init(&self->drained, 0u);
    atomic_init(&self->cancelling, 0u);
    return self;
}

static PyObject *op_box_cancel(PySluiceOpBox *self, PyObject *Py_UNUSED(ignored)) {
    Py_INCREF(self);
    atomic_fetch_add_explicit(&self->cancelling, 1u, memory_order_acq_rel);
    bool cancelled = false;
    slc_op_t op = self->op;
    if (op != NULL) {
        cancelled = slc_op_cancel(op);
    }
    atomic_fetch_sub_explicit(&self->cancelling, 1u, memory_order_release);
    Py_DECREF(self);
    return PyBool_FromLong(cancelled ? 1 : 0);
}

static PyObject *op_box_get_op_id(PySluiceOpBox *self, void *closure) {
    return PyLong_FromUnsignedLongLong(self->op_id);
}

static PyObject *op_box_get_drained(PySluiceOpBox *self, void *closure) {
    uint32_t d = atomic_load_explicit(&self->drained, memory_order_acquire);
    return PyBool_FromLong(d != 0u ? 1 : 0);
}

static PyGetSetDef op_box_getset[] = {
    {"op_id", (getter)op_box_get_op_id, NULL, "Unique monotonic operation id (user_tag)", NULL},
    {"drained", (getter)op_box_get_drained, NULL, "True once popped by slc_cq_drain()", NULL},
    {NULL, NULL, NULL, NULL, NULL}
};

static PyMethodDef op_box_methods[] = {
    {"cancel", SLC_PY_CFUNC(op_box_cancel), METH_NOARGS, "Invoke slc_op_cancel() safely"},
    {NULL, NULL, 0, NULL}
};

static PyType_Slot op_box_slots[] = {
    {Py_tp_doc, (void *)"Internal pinned async operation storage box"},
    {Py_tp_dealloc, (void *)(uintptr_t)op_box_dealloc},
    {Py_tp_traverse, (void *)(uintptr_t)op_box_traverse},
    {Py_tp_clear, (void *)(uintptr_t)op_box_clear},
    {Py_tp_getset, op_box_getset},
    {Py_tp_methods, op_box_methods},
    {0, NULL}
};

PyType_Spec slc_py_op_box_spec = {
    .name = "sluice._sluice_ext._OpBox",
    .basicsize = sizeof(PySluiceOpBox),
    .itemsize = 0,
    .flags = SLC_PY_BASE_TPFLAGS,
    .slots = op_box_slots,
};

/* --------------------------------------------------------------------------
 * CompletionQueue
 * -------------------------------------------------------------------------- */
static int cq_traverse(PySluiceCQ *self, visitproc visit, void *arg) {
    Py_VISIT(Py_TYPE(self));
    return 0;
}

static int cq_clear(PySluiceCQ *self) {
    return 0;
}

static void cq_dealloc(PySluiceCQ *self) {
    PyObject_GC_UnTrack(self);
    if (self->cq != NULL) {
        PyObject *exc_t = NULL, *exc_v = NULL, *exc_tb = NULL;
        PyErr_Fetch(&exc_t, &exc_v, &exc_tb);
        if (slc_py_guard_try_begin_close(&self->guard) == SLC_PY_CLOSE_BEGIN) {
            (void)slc_cq_close(self->cq);
            slc_py_cq_drain_fences_raw(self);
            slc_err_t rc = slc_cq_destroy(self->cq);
            if (rc == SLC_OK || rc == SLC_ERR_FORK_POISONED) {
                self->cq = NULL;
                cq_free_retired_boxes(self);
                py_cq_wake_destroy(self->wake_ctx);
                self->wake_ctx = NULL;
                slc_py_guard_finish_closed(&self->guard);
            } else {
                slc_py_guard_abort_close(&self->guard);
            }
        }
        PyErr_Restore(exc_t, exc_v, exc_tb);
    } else if (self->wake_ctx != NULL) {
        cq_free_retired_boxes(self);
        py_cq_wake_destroy(self->wake_ctx);
        self->wake_ctx = NULL;
    }
    PyTypeObject *tp = Py_TYPE(self);
    tp->tp_free((PyObject *)self);
    Py_DECREF(tp);
}

static PyObject *cq_new(PyTypeObject *type, PyObject *args, PyObject *kwds) {
    PySluiceCQ *self = (PySluiceCQ *)type->tp_alloc(type, 0);
    if (self != NULL) {
        slc_py_guard_init(&self->guard);
        self->cq = NULL;
        self->wake_ctx = NULL;
        self->retired_boxes = NULL;
        self->cq_closed = 0u;
    }
    return (PyObject *)self;
}

static int cq_init(PySluiceCQ *self, PyObject *args, PyObject *kwds) {
    sluice_mod_state_t *st = slc_py_state_from_obj((PyObject *)self);
    if (self->cq != NULL) {
        PyErr_SetString(PyExc_RuntimeError, "CompletionQueue is already initialized");
        return -1;
    }
    if (!PyArg_ParseTuple(args, ":CompletionQueue")) {
        return -1;
    }

    py_cq_wake_ctx_t *w = NULL;
    if (py_cq_wake_create(&w) != 0) {
        PyErr_SetString(PyExc_OSError, "failed to create CompletionQueue wake fd");
        return -1;
    }

    slc_cq_options_t opts;
    slc_err_t rc = slc_cq_options_init(&opts, sizeof(opts));
    if (rc != SLC_OK) {
        py_cq_wake_destroy(w);
        slc_py_set_err(st, rc, "slc_cq_options_init");
        return -1;
    }
    opts.wake_fn = py_cq_wake_fn;
    opts.wake_ctx = w;

    slc_cq_t cq = NULL;
    rc = slc_cq_create(&opts, &cq);
    if (rc != SLC_OK) {
        py_cq_wake_destroy(w);
        slc_py_set_err(st, rc, "slc_cq_create");
        return -1;
    }

    self->cq = cq;
    self->wake_ctx = w;
    self->cq_closed = 0u;
    slc_py_guard_init(&self->guard);
    return 0;
}

static PyObject *cq_fileno(PySluiceCQ *self, PyObject *Py_UNUSED(ignored)) {
    sluice_mod_state_t *st = slc_py_state_from_obj((PyObject *)self);
    if (!slc_py_guard_enter(&self->guard)) {
        return slc_py_set_closed_err(st, "CompletionQueue is closed");
    }
    if (self->wake_ctx == NULL) {
        slc_py_guard_leave(&self->guard);
        return slc_py_set_closed_err(st, "CompletionQueue is closed");
    }
#if defined(_WIN32)
    uintptr_t rfd = self->wake_ctx->rfd;
    slc_py_guard_leave(&self->guard);
    return PyLong_FromUnsignedLongLong((unsigned long long)rfd);
#else
    int rfd = self->wake_ctx->rfd;
    slc_py_guard_leave(&self->guard);
    return PyLong_FromLong((long)rfd);
#endif
}

static PyObject *cq_get_closed(PySluiceCQ *self, void *closure) {
    return PyBool_FromLong(slc_py_guard_is_closed(&self->guard) ? 1 : 0);
}

static PyObject *cq_drain(PySluiceCQ *self, PyObject *args, PyObject *kwds) {
    static char *kwlist[] = {"max_events", NULL};
    Py_ssize_t max_events = 64;
    sluice_mod_state_t *st = slc_py_state_from_obj((PyObject *)self);

    if (!PyArg_ParseTupleAndKeywords(args, kwds, "|n:drain", kwlist, &max_events)) {
        return NULL;
    }
    if (max_events < 1) {
        PyErr_SetString(PyExc_ValueError, "max_events must be >= 1");
        return NULL;
    }
    if (!slc_py_guard_enter(&self->guard)) {
        return slc_py_set_closed_err(st, "CompletionQueue is closed");
    }

    /* Strict 3-step lost-wakeup-free edge coalescing:
     * 1) Drain rfd to EAGAIN
     * 2) seq_cst exchange notified -> 0
     * 3) slc_cq_drain()
     */
    py_cq_wake_drain_fd(self->wake_ctx);
    (void)atomic_exchange_explicit(&self->wake_ctx->notified, 0u, memory_order_seq_cst);

    slc_cq_event_t stack_evs[64];
    slc_cq_event_t *evs = stack_evs;
    int evs_heap = 0;
    if (max_events > 64) {
        evs = (slc_cq_event_t *)PyMem_Malloc((size_t)max_events * sizeof(slc_cq_event_t));
        if (evs == NULL) {
            slc_py_guard_leave(&self->guard);
            return PyErr_NoMemory();
        }
        evs_heap = 1;
    }

    uint32_t flags = 0u;
    size_t n = slc_cq_drain(self->cq, evs, (size_t)max_events, &flags);
    slc_py_guard_leave(&self->guard);

    PyObject *out_list = PyList_New(0);
    if (out_list == NULL) {
        /* Still mark boxes drained & free fences before returning OOM. */
        for (size_t i = 0u; i < n; ++i) {
            if (evs[i].kind == SLC_CQ_EVENT_USER_NODE &&
                evs[i].user_tag == PY_CQ_INTERNAL_FENCE_TAG &&
                evs[i].user_ctx != NULL) {
                PyMem_RawFree((py_ready_node_box_t *)evs[i].user_ctx);
            }
        }
        if (evs_heap) PyMem_Free(evs);
        return NULL;
    }

    for (size_t i = 0u; i < n; ++i) {
        const slc_cq_event_t *ev = &evs[i];

        /* Internal Lifetime A FIFO fence node: free box, never expose to Python. */
        if (ev->kind == SLC_CQ_EVENT_USER_NODE &&
            ev->user_tag == PY_CQ_INTERNAL_FENCE_TAG &&
            ev->user_ctx != NULL) {
            PyMem_RawFree((py_ready_node_box_t *)ev->user_ctx);
            continue;
        }

        /* Mark pinned PyOpBox as drained immediately on event pop. */
        if ((ev->kind == SLC_CQ_EVENT_GATE ||
             ev->kind == SLC_CQ_EVENT_LANE_PERMIT ||
             ev->kind == SLC_CQ_EVENT_TIMER) &&
            ev->user_ctx != NULL) {
            PySluiceOpBox *box = (PySluiceOpBox *)ev->user_ctx;
            atomic_store_explicit(&box->drained, 1u, memory_order_release);
        }

        uint32_t permit_id = 0u;
        uint64_t lease_or_token = (uint64_t)ev->lease;
        if (ev->kind == SLC_CQ_EVENT_LANE_PERMIT && ev->op_ec == SLC_OK) {
            slc_lane_permit_t p;
            if (slc_cq_event_extract_permit(ev, &p) == SLC_OK) {
                lease_or_token = (uint64_t)p.token;
                permit_id = p.permit_id;
            }
        }

        PyObject *d = PyDict_New();
        if (d == NULL) {
            Py_DECREF(out_list);
            if (evs_heap) PyMem_Free(evs);
            return NULL;
        }
        if (dict_set_u64_cq(d, "kind", ev->kind) < 0 ||
            dict_set_i64_cq(d, "op_ec", ev->op_ec) < 0 ||
            dict_set_i64_cq(d, "leaf_rc", ev->leaf_rc) < 0 ||
            dict_set_u64_cq(d, "lease", lease_or_token) < 0 ||
            dict_set_u64_cq(d, "permit_id", permit_id) < 0 ||
            dict_set_u64_cq(d, "user_tag", ev->user_tag) < 0) {
            Py_DECREF(d);
            Py_DECREF(out_list);
            if (evs_heap) PyMem_Free(evs);
            return NULL;
        }
        if (PyList_Append(out_list, d) < 0) {
            Py_DECREF(d);
            Py_DECREF(out_list);
            if (evs_heap) PyMem_Free(evs);
            return NULL;
        }
        Py_DECREF(d);
    }

    if (evs_heap) PyMem_Free(evs);
    PyObject *flags_obj = PyLong_FromUnsignedLong(flags);
    if (flags_obj == NULL) {
        Py_DECREF(out_list);
        return NULL;
    }
    PyObject *tup = PyTuple_Pack(2, out_list, flags_obj);
    Py_DECREF(out_list);
    Py_DECREF(flags_obj);
    return tup;
}

static PyObject *cq_stats(PySluiceCQ *self, PyObject *Py_UNUSED(ignored)) {
    sluice_mod_state_t *st = slc_py_state_from_obj((PyObject *)self);
    if (!slc_py_guard_enter(&self->guard)) {
        return slc_py_set_closed_err(st, "CompletionQueue is closed");
    }
    slc_cq_stats_t s;
    memset(&s, 0, sizeof(s));
    s.struct_size = (uint32_t)sizeof(s);
    s.abi_version = SLC_CQ_STATS_ABI_VERSION;
    slc_err_t rc = slc_cq_get_stats(self->cq, &s);
    slc_py_guard_leave(&self->guard);
    if (rc != SLC_OK) {
        return slc_py_set_err(st, rc, "slc_cq_get_stats");
    }
    PyObject *d = PyDict_New();
    if (d == NULL) return NULL;
    if (dict_set_u64_cq(d, "closed", s.closed) < 0 ||
        dict_set_u64_cq(d, "active_bindings", s.active_bindings) < 0 ||
        dict_set_u64_cq(d, "pending_events", s.pending_events) < 0 ||
        dict_set_u64_cq(d, "posted_events", s.posted_events) < 0 ||
        dict_set_u64_cq(d, "popped_events", s.popped_events) < 0 ||
        dict_set_u64_cq(d, "dropped_events", s.dropped_events) < 0 ||
        dict_set_u64_cq(d, "wake_count", s.wake_count) < 0 ||
        dict_set_u64_cq(d, "transient_empty_count", s.transient_empty_count) < 0) {
        Py_DECREF(d);
        return NULL;
    }
    return d;
}

static PyObject *cq_begin_close(PySluiceCQ *self, PyObject *Py_UNUSED(ignored)) {
    sluice_mod_state_t *st = slc_py_state_from_obj((PyObject *)self);
    if (!slc_py_guard_enter(&self->guard)) {
        Py_RETURN_NONE;
    }
    slc_err_t rc = slc_cq_close(self->cq);
    self->cq_closed = 1u;
    slc_py_guard_leave(&self->guard);
    if (rc != SLC_OK && rc != SLC_ERR_FORK_POISONED) {
        return slc_py_set_err(st, rc, "slc_cq_close");
    }
    Py_RETURN_NONE;
}

static PyObject *cq_close(PySluiceCQ *self, PyObject *Py_UNUSED(ignored)) {
    sluice_mod_state_t *st = slc_py_state_from_obj((PyObject *)self);
    slc_py_close_state_t cs = slc_py_guard_try_begin_close(&self->guard);
    if (cs == SLC_PY_CLOSE_ALREADY_CLOSED) {
        Py_RETURN_NONE;
    }
    if (cs != SLC_PY_CLOSE_BEGIN) {
        return slc_py_set_err(st, SLC_ERR_BUSY,
                              "cannot close CompletionQueue while concurrent operations are in flight");
    }

    (void)slc_cq_close(self->cq);
    self->cq_closed = 1u;
    slc_err_t rc;
    Py_BEGIN_ALLOW_THREADS
    rc = slc_cq_destroy(self->cq);
    Py_END_ALLOW_THREADS

    if (rc == SLC_OK || rc == SLC_ERR_FORK_POISONED) {
        /* Lifetime C proven: all wake_fn(wake_ctx) P3/P4 have exited. */
        self->cq = NULL;
        cq_free_retired_boxes(self);
        py_cq_wake_destroy(self->wake_ctx);
        self->wake_ctx = NULL;
        slc_py_guard_finish_closed(&self->guard);
        Py_RETURN_NONE;
    }

    /* Still busy (e.g. open Timer / OrderedCommitter or undrained events); preserve wake_ctx & fds! */
    slc_py_guard_abort_close(&self->guard);
    return slc_py_set_err(st, rc, "slc_cq_destroy");
}

static PyObject *cq_enter(PySluiceCQ *self, PyObject *Py_UNUSED(ignored)) {
    return Py_NewRef((PyObject *)self);
}

static PyObject *cq_exit(PySluiceCQ *self, PyObject *args) {
    PyObject *r = cq_close(self, NULL);
    if (r == NULL) return NULL;
    Py_DECREF(r);
    Py_RETURN_NONE;
}

static PyGetSetDef cq_getset[] = {
    {"closed", (getter)cq_get_closed, NULL, "True if CompletionQueue has been destroyed", NULL},
    {NULL, NULL, NULL, NULL, NULL}
};

static PyMethodDef cq_methods[] = {
    {"fileno", SLC_PY_CFUNC(cq_fileno), METH_NOARGS, "Return non-blocking read wake fd"},
    {"drain", SLC_PY_CFUNC(cq_drain), METH_VARARGS | METH_KEYWORDS,
     "Drain queued CQ events -> (list[dict], flags)"},
    {"stats", SLC_PY_CFUNC(cq_stats), METH_NOARGS, "Return lock-free CompletionQueue stats dict"},
    {"begin_close", SLC_PY_CFUNC(cq_begin_close), METH_NOARGS,
     "Call slc_cq_close() without destroying yet (for AsyncCompletionQueue drain)"},
    {"close", SLC_PY_CFUNC(cq_close), METH_NOARGS,
     "Destroy CQ, verify Lifetime C, free retired nodes, and close wake fds"},
    {"__enter__", SLC_PY_CFUNC(cq_enter), METH_NOARGS, "Enter context manager"},
    {"__exit__", SLC_PY_CFUNC(cq_exit), METH_VARARGS, "Exit context manager"},
    {NULL, NULL, 0, NULL}
};

static PyType_Slot cq_slots[] = {
    {Py_tp_doc, (void *)"Sluice lock-free MPSC CompletionQueue with OS wake fd"},
    {Py_tp_new, (void *)(uintptr_t)cq_new},
    {Py_tp_init, (void *)(uintptr_t)cq_init},
    {Py_tp_dealloc, (void *)(uintptr_t)cq_dealloc},
    {Py_tp_traverse, (void *)(uintptr_t)cq_traverse},
    {Py_tp_clear, (void *)(uintptr_t)cq_clear},
    {Py_tp_getset, cq_getset},
    {Py_tp_methods, cq_methods},
    {0, NULL}
};

PyType_Spec slc_py_cq_spec = {
    .name = "sluice._sluice_ext.CompletionQueue",
    .basicsize = sizeof(PySluiceCQ),
    .itemsize = 0,
    .flags = SLC_PY_BASE_TPFLAGS,
    .slots = cq_slots,
};

/* --------------------------------------------------------------------------
 * Timer (SLUICE_1.7 reusable handle + _arm_timer_op_cq helper)
 * -------------------------------------------------------------------------- */
static int timer_traverse(PySluiceTimer *self, visitproc visit, void *arg) {
    Py_VISIT(Py_TYPE(self));
    Py_VISIT(self->engine_obj);
    Py_VISIT(self->cq_obj);
    return 0;
}

static int timer_clear(PySluiceTimer *self) {
    if (self->timer != NULL) {
        if (slc_py_guard_try_begin_close(&self->guard) == SLC_PY_CLOSE_BEGIN) {
            slc_err_t rc = slc_timer_destroy(self->timer);
            if (rc == SLC_OK || rc == SLC_ERR_FORK_POISONED) {
                self->timer = NULL;
                slc_py_guard_finish_closed(&self->guard);
            } else {
                slc_py_guard_abort_close(&self->guard);
            }
        }
    }
    if (self->timer == NULL) {
        Py_CLEAR(self->cq_obj);
        Py_CLEAR(self->engine_obj);
    }
    return 0;
}

static void timer_dealloc(PySluiceTimer *self) {
    PyObject_GC_UnTrack(self);
    PyObject *exc_t = NULL, *exc_v = NULL, *exc_tb = NULL;
    PyErr_Fetch(&exc_t, &exc_v, &exc_tb);
    (void)timer_clear(self);
    Py_CLEAR(self->cq_obj);
    Py_CLEAR(self->engine_obj);
    PyErr_Restore(exc_t, exc_v, exc_tb);
    PyTypeObject *tp = Py_TYPE(self);
    tp->tp_free((PyObject *)self);
    Py_DECREF(tp);
}

static PyObject *timer_new(PyTypeObject *type, PyObject *args, PyObject *kwds) {
    PySluiceTimer *self = (PySluiceTimer *)type->tp_alloc(type, 0);
    if (self != NULL) {
        slc_py_guard_init(&self->guard);
        self->timer = NULL;
        self->engine_obj = NULL;
        self->cq_obj = NULL;
    }
    return (PyObject *)self;
}

static int timer_init(PySluiceTimer *self, PyObject *args, PyObject *kwds) {
    static char *kwlist[] = {"engine", "cq", NULL};
    PyObject *eng_obj = NULL;
    PyObject *cq_obj = NULL;
    sluice_mod_state_t *st = slc_py_state_from_obj((PyObject *)self);

    if (self->timer != NULL) {
        PyErr_SetString(PyExc_RuntimeError, "Timer is already initialized");
        return -1;
    }
    if (!PyArg_ParseTupleAndKeywords(args, kwds, "OO:Timer", kwlist, &eng_obj, &cq_obj)) {
        return -1;
    }
    if (!PyObject_TypeCheck(eng_obj, st->engine_type)) {
        PyErr_SetString(PyExc_TypeError, "engine must be a sluice.Engine");
        return -1;
    }
    if (!PyObject_TypeCheck(cq_obj, st->cq_type)) {
        PyErr_SetString(PyExc_TypeError, "cq must be a sluice.CompletionQueue");
        return -1;
    }

    PySluiceEngine *eng = (PySluiceEngine *)eng_obj;
    PySluiceCQ *cq = (PySluiceCQ *)cq_obj;
    if (!slc_py_guard_enter(&eng->guard)) {
        slc_py_set_closed_err(st, "Engine is closed");
        return -1;
    }
    if (!slc_py_guard_enter(&cq->guard)) {
        slc_py_guard_leave(&eng->guard);
        slc_py_set_closed_err(st, "CompletionQueue is closed");
        return -1;
    }

    slc_timer_options_t opts;
    slc_err_t rc = slc_timer_options_init(&opts, sizeof(opts));
    slc_timer_t tm = NULL;
    if (rc == SLC_OK) {
        opts.cb_or_null = NULL;
        opts.cq_or_null = cq->cq;
        rc = slc_timer_create(eng->engine, &opts, &tm);
    }
    slc_py_guard_leave(&cq->guard);
    slc_py_guard_leave(&eng->guard);
    if (rc != SLC_OK) {
        slc_py_set_err(st, rc, "slc_timer_create");
        return -1;
    }

    self->timer = tm;
    self->engine_obj = Py_NewRef(eng_obj);
    self->cq_obj = Py_NewRef(cq_obj);
    slc_py_guard_init(&self->guard);
    return 0;
}

static PyObject *timer_get_closed(PySluiceTimer *self, void *closure) {
    return PyBool_FromLong(slc_py_guard_is_closed(&self->guard) ? 1 : 0);
}

static PyObject *timer_arm_after_ms(PySluiceTimer *self, PyObject *args, PyObject *kwds) {
    static char *kwlist[] = {"delay_ms", "user_tag", NULL};
    unsigned long long delay_ms = 0ULL;
    unsigned long long user_tag = 0ULL;
    sluice_mod_state_t *st = slc_py_state_from_obj((PyObject *)self);
    if (!PyArg_ParseTupleAndKeywords(args, kwds, "K|K:arm_after_ms", kwlist,
                                     &delay_ms, &user_tag)) {
        return NULL;
    }
    if (!slc_py_guard_enter(&self->guard)) {
        return slc_py_set_closed_err(st, "Timer is closed");
    }
    slc_err_t rc = slc_timer_arm_after_ms(self->timer, (uint64_t)delay_ms, NULL, (uint64_t)user_tag);
    slc_py_guard_leave(&self->guard);
    if (rc != SLC_OK) {
        return slc_py_set_err(st, rc, "slc_timer_arm_after_ms");
    }
    Py_RETURN_NONE;
}

static PyObject *timer_arm_at_ns(PySluiceTimer *self, PyObject *args, PyObject *kwds) {
    static char *kwlist[] = {"deadline_abs_ns", "user_tag", NULL};
    unsigned long long abs_ns = 0ULL;
    unsigned long long user_tag = 0ULL;
    sluice_mod_state_t *st = slc_py_state_from_obj((PyObject *)self);
    if (!PyArg_ParseTupleAndKeywords(args, kwds, "K|K:arm_at_ns", kwlist,
                                     &abs_ns, &user_tag)) {
        return NULL;
    }
    if (!slc_py_guard_enter(&self->guard)) {
        return slc_py_set_closed_err(st, "Timer is closed");
    }
    slc_err_t rc = slc_timer_arm_at_ns(self->timer, (uint64_t)abs_ns, NULL, (uint64_t)user_tag);
    slc_py_guard_leave(&self->guard);
    if (rc != SLC_OK) {
        return slc_py_set_err(st, rc, "slc_timer_arm_at_ns");
    }
    Py_RETURN_NONE;
}

static PyObject *timer_cancel(PySluiceTimer *self, PyObject *Py_UNUSED(ignored)) {
    sluice_mod_state_t *st = slc_py_state_from_obj((PyObject *)self);
    if (!slc_py_guard_enter(&self->guard)) {
        return slc_py_set_closed_err(st, "Timer is closed");
    }
    bool was_armed = false;
    slc_err_t rc = slc_timer_cancel(self->timer, &was_armed);
    slc_py_guard_leave(&self->guard);
    if (rc != SLC_OK) {
        return slc_py_set_err(st, rc, "slc_timer_cancel");
    }
    return PyBool_FromLong(was_armed ? 1 : 0);
}

static PyObject *timer_arm_op_cq(PyObject *cls, PyObject *args, PyObject *kwds) {
    static char *kwlist[] = {
        "engine", "cq", "delay_or_abs_ns", "arm_mode", "op_id", "trace_id", NULL
    };
    PyObject *eng_obj = NULL;
    PyObject *cq_obj = NULL;
    unsigned long long val = 0ULL;
    unsigned int arm_mode = SLC_TIMER_ARM_RELATIVE_MS;
    unsigned long long op_id = 0ULL;
    unsigned long long trace_id = 0ULL;
    sluice_mod_state_t *st = (sluice_mod_state_t *)PyType_GetModuleState((PyTypeObject *)cls);

    if (!PyArg_ParseTupleAndKeywords(
            args, kwds, "OOKIK|K:_arm_op_cq", kwlist,
            &eng_obj, &cq_obj, &val, &arm_mode, &op_id, &trace_id)) {
        return NULL;
    }
    if (!PyObject_TypeCheck(eng_obj, st->engine_type)) {
        PyErr_SetString(PyExc_TypeError, "engine must be a sluice.Engine");
        return NULL;
    }
    if (!PyObject_TypeCheck(cq_obj, st->cq_type)) {
        PyErr_SetString(PyExc_TypeError, "cq must be a sluice.CompletionQueue");
        return NULL;
    }
    if (op_id == 0ULL || op_id == (unsigned long long)PY_CQ_INTERNAL_FENCE_TAG) {
        PyErr_SetString(PyExc_ValueError, "invalid op_id");
        return NULL;
    }

    PySluiceEngine *eng = (PySluiceEngine *)eng_obj;
    PySluiceCQ *cq = (PySluiceCQ *)cq_obj;
    PySluiceOpBox *box = slc_py_op_box_new(st, cq_obj, eng_obj, (uint64_t)op_id, PY_OP_KIND_TIMER);
    if (box == NULL) {
        return NULL;
    }

    if (!slc_py_guard_enter(&eng->guard)) {
        atomic_store_explicit(&box->drained, 1u, memory_order_release);
        Py_DECREF(box);
        return slc_py_set_closed_err(st, "Engine is closed");
    }
    if (!slc_py_guard_enter(&cq->guard)) {
        slc_py_guard_leave(&eng->guard);
        atomic_store_explicit(&box->drained, 1u, memory_order_release);
        Py_DECREF(box);
        return slc_py_set_closed_err(st, "CompletionQueue is closed");
    }

    slc_op_attrs_t attrs;
    slc_err_t rc = slc_op_attrs_init(&attrs, sizeof(attrs));
    slc_op_t op = NULL;
    if (rc == SLC_OK) {
        attrs.cq_or_null = cq->cq;
        attrs.user_tag = (uint64_t)op_id;
        attrs.trace_id = (uint64_t)trace_id;
        rc = slc_timer_arm_op(eng->engine, (uint64_t)val, arm_mode, &attrs,
                              &box->storage, NULL, (void *)box, &op);
    }
    slc_py_guard_leave(&cq->guard);
    slc_py_guard_leave(&eng->guard);

    if (rc == SLC_PENDING) {
        box->op = op;
        return (PyObject *)box;
    }
    atomic_store_explicit(&box->drained, 1u, memory_order_release);
    Py_DECREF(box);
    return slc_py_set_err(st, rc, "slc_timer_arm_op");
}

static PyObject *timer_close(PySluiceTimer *self, PyObject *Py_UNUSED(ignored)) {
    sluice_mod_state_t *st = slc_py_state_from_obj((PyObject *)self);
    slc_py_close_state_t cs = slc_py_guard_try_begin_close(&self->guard);
    if (cs == SLC_PY_CLOSE_ALREADY_CLOSED) {
        Py_RETURN_NONE;
    }
    if (cs != SLC_PY_CLOSE_BEGIN) {
        return slc_py_set_err(st, SLC_ERR_BUSY,
                              "cannot close Timer while concurrent operations are in flight");
    }
    slc_err_t rc = slc_timer_destroy(self->timer);
    if (rc == SLC_OK || rc == SLC_ERR_FORK_POISONED) {
        self->timer = NULL;
        slc_py_guard_finish_closed(&self->guard);
        Py_RETURN_NONE;
    }
    slc_py_guard_abort_close(&self->guard);
    return slc_py_set_err(st, rc, "slc_timer_destroy");
}

static PyObject *timer_enter(PySluiceTimer *self, PyObject *Py_UNUSED(ignored)) {
    return Py_NewRef((PyObject *)self);
}

static PyObject *timer_exit(PySluiceTimer *self, PyObject *args) {
    PyObject *r = timer_close(self, NULL);
    if (r == NULL) return NULL;
    Py_DECREF(r);
    Py_RETURN_NONE;
}

static PyGetSetDef timer_getset[] = {
    {"closed", (getter)timer_get_closed, NULL, "True if Timer has been closed", NULL},
    {NULL, NULL, NULL, NULL, NULL}
};

static PyMethodDef timer_methods[] = {
    {"arm_after_ms", SLC_PY_CFUNC(timer_arm_after_ms), METH_VARARGS | METH_KEYWORDS,
     "Arm one-shot timer relative to now in milliseconds"},
    {"arm_at_ns", SLC_PY_CFUNC(timer_arm_at_ns), METH_VARARGS | METH_KEYWORDS,
     "Arm one-shot timer at absolute monotonic nanosecond deadline"},
    {"cancel", SLC_PY_CFUNC(timer_cancel), METH_NOARGS,
     "Cancel armed timer -> bool (True if was armed)"},
    {"_arm_op_cq", SLC_PY_CFUNC(timer_arm_op_cq), METH_CLASS | METH_VARARGS | METH_KEYWORDS,
     "Internal CQ-backed one-shot slc_timer_arm_op returning _OpBox"},
    {"close", SLC_PY_CFUNC(timer_close), METH_NOARGS, "Destroy the Timer handle"},
    {"__enter__", SLC_PY_CFUNC(timer_enter), METH_NOARGS, "Enter context manager"},
    {"__exit__", SLC_PY_CFUNC(timer_exit), METH_VARARGS, "Exit context manager"},
    {NULL, NULL, 0, NULL}
};

static PyType_Slot timer_slots[] = {
    {Py_tp_doc, (void *)"Sluice SLUICE_1.7 reusable CQ-backed one-shot Timer"},
    {Py_tp_new, (void *)(uintptr_t)timer_new},
    {Py_tp_init, (void *)(uintptr_t)timer_init},
    {Py_tp_dealloc, (void *)(uintptr_t)timer_dealloc},
    {Py_tp_traverse, (void *)(uintptr_t)timer_traverse},
    {Py_tp_clear, (void *)(uintptr_t)timer_clear},
    {Py_tp_getset, timer_getset},
    {Py_tp_methods, timer_methods},
    {0, NULL}
};

PyType_Spec slc_py_timer_spec = {
    .name = "sluice._sluice_ext.Timer",
    .basicsize = sizeof(PySluiceTimer),
    .itemsize = 0,
    .flags = SLC_PY_BASE_TPFLAGS,
    .slots = timer_slots,
};
