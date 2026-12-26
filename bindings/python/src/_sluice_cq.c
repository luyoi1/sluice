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
#  if defined(_MSC_VER)
#    pragma comment(lib, "ws2_32.lib")
#  endif
#  define SLC_PY_USE_WINSOCK 1
#endif

static int dict_set_u64_cq(PyObject *d, const char *k, uint64_t v) {
    PyObject *o = PyLong_FromUnsignedLongLong(v);
    if (o == NULL) return -1;
    int rc = PyDict_SetItemString(d, k, o);
    Py_DECREF(o);
    return rc;
}

static int dict_set_u64_key(PyObject *d, PyObject *k, uint64_t v) {
    PyObject *o = PyLong_FromUnsignedLongLong(v);
    if (o == NULL) return -1;
    int rc = PyDict_SetItem(d, k, o);
    Py_DECREF(o);
    return rc;
}

static int dict_set_i64_key(PyObject *d, PyObject *k, int64_t v) {
    PyObject *o = PyLong_FromLongLong(v);
    if (o == NULL) return -1;
    int rc = PyDict_SetItem(d, k, o);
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
        int r = send((SOCKET)w->wfd, &b, 1, 0);
        if (r == SOCKET_ERROR) {
            int err = WSAGetLastError();
            if (err == WSAEWOULDBLOCK) {
                /* Non-blocking wake socket already has unread wake bytes. */
            }
        }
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
        if (r > 0) {
            /* Keep draining until WSAEWOULDBLOCK so WSAEventSelect(FD_READ)
             * always re-arms reliably even when a short read < 128 bytes
             * leaves queued bytes or races with WSAResetEvent. */
            continue;
        }
        if (r == SOCKET_ERROR) {
            int err = WSAGetLastError();
            if (err == WSAEINTR) {
                continue;
            }
            if (err == WSAEWOULDBLOCK) {
                break;
            }
        }
        break;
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
#  if defined(SLC_PY_HAVE_PIPE2) && SLC_PY_HAVE_PIPE2
    if (pipe2(fds, O_CLOEXEC | O_NONBLOCK) != 0) {
        PyMem_RawFree(w);
        return -1;
    }
#  else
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
#  endif
    w->rfd = fds[0];
    w->wfd = fds[1];
    w->owner_pid = getpid();
#elif defined(SLC_PY_USE_WINSOCK)
    w->rfd = (uintptr_t)INVALID_SOCKET;
    w->wfd = (uintptr_t)INVALID_SOCKET;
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
    (void)SetHandleInformation((HANDLE)server, HANDLE_FLAG_INHERIT, 0);
    u_long nb = 1u;
    if (ioctlsocket(client, FIONBIO, &nb) != 0 ||
        ioctlsocket(server, FIONBIO, &nb) != 0) {
        closesocket(server);
        closesocket(client);
        WSACleanup();
        PyMem_RawFree(w);
        return -1;
    }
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
    if (w->rfd != (uintptr_t)INVALID_SOCKET) {
        closesocket((SOCKET)w->rfd);
        w->rfd = (uintptr_t)INVALID_SOCKET;
    }
    if (w->wfd != (uintptr_t)INVALID_SOCKET) {
        closesocket((SOCKET)w->wfd);
        w->wfd = (uintptr_t)INVALID_SOCKET;
    }
    if (w->wsa_inited) {
        WSACleanup();
        w->wsa_inited = 0;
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
 * C-side py_op_pin_t helpers (always freed on Python threads, never Sluice threads)
 * -------------------------------------------------------------------------- */
static void py_op_pin_retain_target(uint32_t kind, void *target_ctrl) {
    if (target_ctrl == NULL) {
        return;
    }
    if (kind == PY_OP_KIND_GATE) {
        py_gate_ctrl_retain((py_gate_ctrl_t *)target_ctrl);
    } else if (kind == PY_OP_KIND_LANE) {
        py_lane_ctrl_retain((py_lane_ctrl_t *)target_ctrl);
    } else if (kind == PY_OP_KIND_TIMER) {
        py_engine_ctrl_retain((py_engine_ctrl_t *)target_ctrl);
    }
}

static void py_op_pin_release_target(uint32_t kind, void *target_ctrl) {
    if (target_ctrl == NULL) {
        return;
    }
    if (kind == PY_OP_KIND_GATE) {
        py_gate_ctrl_release((py_gate_ctrl_t *)target_ctrl);
    } else if (kind == PY_OP_KIND_LANE) {
        py_lane_ctrl_release((py_lane_ctrl_t *)target_ctrl);
    } else if (kind == PY_OP_KIND_TIMER) {
        py_engine_ctrl_release((py_engine_ctrl_t *)target_ctrl);
    }
}

static void py_op_pin_release_granted_token(py_op_pin_t *pin, const slc_cq_event_t *ev) {
    if (pin == NULL || ev == NULL || ev->op_ec != SLC_OK) {
        return;
    }
    if (pin->kind == PY_OP_KIND_GATE && ev->kind == SLC_CQ_EVENT_GATE && ev->lease != UINT64_C(0)) {
        py_gate_ctrl_release_token_blocking((py_gate_ctrl_t *)pin->target_ctrl, ev->lease);
    } else if (pin->kind == PY_OP_KIND_LANE && ev->kind == SLC_CQ_EVENT_LANE_PERMIT) {
        slc_lane_permit_t p;
        if (slc_cq_event_extract_permit(ev, &p) == SLC_OK && p.token != UINT64_C(0)) {
            py_lane_ctrl_release_token_blocking((py_lane_ctrl_t *)pin->target_ctrl, p.token);
        }
    }
}

void py_op_pin_release(py_op_pin_t *p) {
    if (p == NULL) {
        return;
    }
    if (atomic_fetch_sub_explicit(&p->refcnt, 1u, memory_order_acq_rel) != 1u) {
        return;
    }
    void *target = p->target_ctrl;
    uint32_t kind = p->kind;
    py_group_ctrl_t *grp_ctrl = p->group_ctrl;
    p->target_ctrl = NULL;
    p->group_ctrl = NULL;
    PyMem_RawFree(p);
    py_group_ctrl_release(grp_ctrl);
    py_op_pin_release_target(kind, target);
}

static bool cq_event_has_op_pin(const slc_cq_event_t *ev) {
    return ((ev->kind == SLC_CQ_EVENT_GATE ||
             ev->kind == SLC_CQ_EVENT_LANE_PERMIT ||
             ev->kind == SLC_CQ_EVENT_TIMER) &&
            ev->user_ctx != NULL);
}

static bool cq_event_has_oneshot_node_box(const slc_cq_event_t *ev) {
    return ((ev->kind == SLC_CQ_EVENT_GROUP_DRAINED ||
             ev->kind == SLC_CQ_EVENT_COMMITTER_WINDOW) &&
            ev->user_ctx != NULL);
}

/* --------------------------------------------------------------------------
 * Lifetime A / C retirement helpers for OrderedCommitter ready_node_box & CQ
 * -------------------------------------------------------------------------- */
void slc_py_cq_retire_ready_box(py_cq_ctrl_t *cq_ctrl, py_ready_node_box_t *box) {
    if (box == NULL) {
        return;
    }
    if (cq_ctrl != NULL && slc_py_guard_enter(&cq_ctrl->guard)) {
        slc_err_t rc = slc_cq_post(cq_ctrl->cq, &box->fence_node, box,
                                   PY_CQ_INTERNAL_FENCE_TAG, SLC_OK);
        slc_py_guard_leave(&cq_ctrl->guard);
        if (rc == SLC_OK) {
            return; /* Will be freed when FIFO fence event is popped in cq.drain()! */
        }
    }
    /* CQ already closed or unavailable: defer free until after slc_cq_destroy() == SLC_OK. */
    if (cq_ctrl != NULL && !slc_py_guard_is_closed(&cq_ctrl->guard)) {
        uintptr_t old_head = atomic_load_explicit(&cq_ctrl->retired_boxes, memory_order_relaxed);
        for (;;) {
            box->next_retired = (py_ready_node_box_t *)old_head;
            if (atomic_compare_exchange_weak_explicit(
                    &cq_ctrl->retired_boxes, &old_head, (uintptr_t)box,
                    memory_order_release, memory_order_relaxed)) {
                break;
            }
        }
    } else {
        PyMem_RawFree(box);
    }
}

static void cq_free_retired_boxes(py_cq_ctrl_t *ctrl) {
    py_ready_node_box_t *head = (py_ready_node_box_t *)atomic_exchange_explicit(
        &ctrl->retired_boxes, (uintptr_t)0, memory_order_acq_rel);
    while (head != NULL) {
        py_ready_node_box_t *next = head->next_retired;
        PyMem_RawFree(head);
        head = next;
    }
}

void slc_py_cq_drain_raw(py_cq_ctrl_t *ctrl) {
    if (ctrl == NULL || ctrl->cq == NULL) {
        return;
    }
    slc_cq_event_t evs[32];
    for (;;) {
        uint32_t flags = 0u;
        size_t n = slc_cq_drain(ctrl->cq, evs, 32u, &flags);
        for (size_t i = 0u; i < n; ++i) {
            if (evs[i].kind == SLC_CQ_EVENT_USER_NODE &&
                evs[i].user_tag == PY_CQ_INTERNAL_FENCE_TAG &&
                evs[i].user_ctx != NULL) {
                PyMem_RawFree((py_ready_node_box_t *)evs[i].user_ctx);
            } else if (cq_event_has_oneshot_node_box(&evs[i])) {
                slc_py_cq_node_box_free((py_cq_node_box_t *)evs[i].user_ctx);
                evs[i].user_ctx = NULL;
            } else if (cq_event_has_op_pin(&evs[i])) {
                py_op_pin_t *pin = (py_op_pin_t *)evs[i].user_ctx;
                atomic_store_explicit(&pin->drained, 1u, memory_order_release);
                py_op_pin_release_granted_token(pin, &evs[i]);
                py_op_pin_release(pin);
            }
        }
        if (n == 0u && (flags & SLC_CQ_FLAG_MORE) == 0u) {
            break;
        }
    }
}

void py_cq_ctrl_release(py_cq_ctrl_t *c) {
    if (c == NULL) {
        return;
    }
    if (atomic_fetch_sub_explicit(&c->refcnt, 1u, memory_order_acq_rel) != 1u) {
        return;
    }
    if (c->cq != NULL) {
        slc_cq_t cq = c->cq;
        (void)slc_cq_close(cq);
        atomic_store_explicit(&c->cq_closed, 1u, memory_order_release);
        slc_err_t rc = SLC_ERR_BUSY;
        for (int attempt = 0; attempt < 5000; ++attempt) {
            slc_py_cq_drain_raw(c);
            Py_BEGIN_ALLOW_THREADS
            rc = slc_cq_destroy(cq);
            if (rc == SLC_ERR_BUSY) {
                slc_py_sleep_ms(1u);
            }
            Py_END_ALLOW_THREADS
            if (rc != SLC_ERR_BUSY) {
                break;
            }
        }
        c->cq = NULL;
        slc_py_guard_finish_closed(&c->guard);
        if (rc == SLC_OK || rc == SLC_ERR_FORK_POISONED) {
            cq_free_retired_boxes(c);
            py_cq_wake_destroy(c->wake_ctx);
            c->wake_ctx = NULL;
        }
    } else if (c->wake_ctx != NULL) {
        slc_py_guard_finish_closed(&c->guard);
        cq_free_retired_boxes(c);
        py_cq_wake_destroy(c->wake_ctx);
        c->wake_ctx = NULL;
    } else {
        cq_free_retired_boxes(c);
    }
    PyMem_RawFree(c);
}

/* --------------------------------------------------------------------------
 * _OpBox (Python view of C-heap py_op_pin_t; safe to GC while SLC_PENDING)
 * -------------------------------------------------------------------------- */
static int op_box_traverse(PySluiceOpBox *self, visitproc visit, void *arg) {
    Py_VISIT(Py_TYPE((PyObject *)self));
    return 0;
}

static int op_box_clear(PySluiceOpBox *Py_UNUSED(self)) {
    return 0;
}

static void op_box_dealloc(PySluiceOpBox *self) {
    PyObject_GC_UnTrack(self);
    PyObject *exc_t = NULL, *exc_v = NULL, *exc_tb = NULL;
    PyErr_Fetch(&exc_t, &exc_v, &exc_tb);
    py_op_pin_t *pin = self->pin;
    self->pin = NULL;
    py_cq_ctrl_t *cq_ctrl = self->cq_ctrl;
    self->cq_ctrl = NULL;
    if (pin != NULL) {
        /* seq_cst Dekker pair with cq_drain_impl() prevents Store-Load reordering on weak memory orders. */
        atomic_store_explicit(&pin->orphaned, 1u, memory_order_seq_cst);
        if (atomic_load_explicit(&pin->drained, memory_order_seq_cst) == 0u) {
            slc_op_t op = (slc_op_t)atomic_load_explicit(&pin->op, memory_order_acquire);
            if (op != NULL) {
                (void)slc_op_cancel(op);
            }
        }
        py_op_pin_release(pin);
    }
    if (cq_ctrl != NULL) {
        py_cq_ctrl_release(cq_ctrl);
    }
    PyErr_Restore(exc_t, exc_v, exc_tb);
    PyTypeObject *tp = Py_TYPE((PyObject *)self);
    slc_py_type_free(tp, (PyObject *)self);
    Py_DECREF(tp);
}

PySluiceOpBox *slc_py_op_box_new(sluice_mod_state_t *st, py_cq_ctrl_t *cq_ctrl,
                                 void *target_ctrl, uint64_t op_id, uint32_t kind) {
    py_op_pin_t *pin = (py_op_pin_t *)PyMem_RawCalloc(1u, sizeof(py_op_pin_t));
    if (pin == NULL) {
        PyErr_NoMemory();
        return NULL;
    }
    atomic_init(&pin->op, (uintptr_t)0);
    atomic_init(&pin->refcnt, 1u);
    atomic_init(&pin->drained, 0u);
    atomic_init(&pin->orphaned, 0u);
    pin->kind = kind;
    pin->target_ctrl = target_ctrl;
    py_op_pin_retain_target(kind, target_ctrl);

    PySluiceOpBox *self = (PySluiceOpBox *)slc_py_type_alloc(st->op_box_type, 0);
    if (self == NULL) {
        py_op_pin_release(pin);
        return NULL;
    }
    self->pin = pin;
    py_cq_ctrl_retain(cq_ctrl);
    self->cq_ctrl = cq_ctrl;
    self->op_id = op_id;
    return self;
}

static PyObject *op_box_cancel(PySluiceOpBox *self, PyObject *Py_UNUSED(ignored)) {
    py_op_pin_t *pin = self->pin;
    if (pin == NULL) {
        Py_RETURN_FALSE;
    }
    py_op_pin_retain(pin);
    bool cancelled = false;
    slc_op_t op = (slc_op_t)atomic_load_explicit(&pin->op, memory_order_acquire);
    if (op != NULL) {
        cancelled = slc_op_cancel(op);
    }
    py_op_pin_release(pin);
    return PyBool_FromLong(cancelled ? 1 : 0);
}

static PyObject *op_box_get_op_id(PySluiceOpBox *self, void *Py_UNUSED(closure)) {
    return PyLong_FromUnsignedLongLong(self->op_id);
}

static PyObject *op_box_get_drained(PySluiceOpBox *self, void *Py_UNUSED(closure)) {
    py_op_pin_t *pin = self->pin;
    uint32_t d = (pin != NULL) ? atomic_load_explicit(&pin->drained, memory_order_acquire) : 1u;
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
    Py_VISIT(Py_TYPE((PyObject *)self));
    return 0;
}

static int cq_clear(PySluiceCQ *Py_UNUSED(self)) {
    return 0;
}

static void cq_dealloc(PySluiceCQ *self) {
    PyObject_GC_UnTrack(self);
    PyObject *exc_t = NULL, *exc_v = NULL, *exc_tb = NULL;
    PyErr_Fetch(&exc_t, &exc_v, &exc_tb);
    py_cq_ctrl_t *ctrl = self->ctrl;
    self->ctrl = NULL;
    if (ctrl != NULL) {
        py_cq_ctrl_release(ctrl);
    }
    PyErr_Restore(exc_t, exc_v, exc_tb);
    PyTypeObject *tp = Py_TYPE((PyObject *)self);
    slc_py_type_free(tp, (PyObject *)self);
    Py_DECREF(tp);
}

static PyObject *cq_new(PyTypeObject *type, PyObject *Py_UNUSED(args), PyObject *Py_UNUSED(kwds)) {
    PySluiceCQ *self = (PySluiceCQ *)slc_py_type_alloc(type, 0);
    if (self != NULL) {
        self->ctrl = NULL;
    }
    return (PyObject *)self;
}

static int cq_init(PySluiceCQ *self, PyObject *args, PyObject *kwds) {
    sluice_mod_state_t *st = slc_py_state_from_obj((PyObject *)self);
    if (self->ctrl != NULL) {
        PyErr_SetString(PyExc_RuntimeError, "CompletionQueue is already initialized");
        return -1;
    }
    if (kwds != NULL && PyDict_Size(kwds) != 0) {
        PyErr_SetString(PyExc_TypeError, "CompletionQueue() takes no keyword arguments");
        return -1;
    }
    if (!PyArg_ParseTuple(args, ":CompletionQueue")) {
        return -1;
    }

    py_cq_ctrl_t *ctrl = (py_cq_ctrl_t *)PyMem_RawCalloc(1u, sizeof(py_cq_ctrl_t));
    if (ctrl == NULL) {
        PyErr_NoMemory();
        return -1;
    }
    atomic_init(&ctrl->refcnt, 1u);
    slc_py_guard_init(&ctrl->guard);
    atomic_init(&ctrl->retired_boxes, (uintptr_t)0);
    atomic_init(&ctrl->cq_closed, 0u);
    atomic_init(&ctrl->drain_busy, 0u);

    py_cq_wake_ctx_t *w = NULL;
    if (py_cq_wake_create(&w) != 0) {
        PyMem_RawFree(ctrl);
        PyErr_SetString(PyExc_OSError, "failed to create CompletionQueue wake fd");
        return -1;
    }

    slc_cq_options_t opts;
    slc_err_t rc = slc_cq_options_init(&opts, sizeof(opts));
    if (rc != SLC_OK) {
        py_cq_wake_destroy(w);
        PyMem_RawFree(ctrl);
        slc_py_set_err(st, rc, "slc_cq_options_init");
        return -1;
    }
    opts.wake_fn = py_cq_wake_fn;
    opts.wake_ctx = w;

    slc_cq_t cq = NULL;
    rc = slc_cq_create(&opts, &cq);
    if (rc != SLC_OK) {
        py_cq_wake_destroy(w);
        PyMem_RawFree(ctrl);
        slc_py_set_err(st, rc, "slc_cq_create");
        return -1;
    }

    ctrl->cq = cq;
    ctrl->wake_ctx = w;
    self->ctrl = ctrl;
    return 0;
}

static PyObject *cq_fileno(PySluiceCQ *self, PyObject *Py_UNUSED(ignored)) {
    sluice_mod_state_t *st = slc_py_state_from_obj((PyObject *)self);
    py_cq_ctrl_t *ctrl = self->ctrl;
    if (ctrl == NULL || !slc_py_guard_enter(&ctrl->guard)) {
        return slc_py_set_closed_err(st, "CompletionQueue is closed");
    }
    if (ctrl->wake_ctx == NULL) {
        slc_py_guard_leave(&ctrl->guard);
        return slc_py_set_closed_err(st, "CompletionQueue is closed");
    }
#if defined(_WIN32)
    uintptr_t rfd = ctrl->wake_ctx->rfd;
    slc_py_guard_leave(&ctrl->guard);
    return PyLong_FromUnsignedLongLong((unsigned long long)rfd);
#else
    int rfd = ctrl->wake_ctx->rfd;
    slc_py_guard_leave(&ctrl->guard);
    return PyLong_FromLong((long)rfd);
#endif
}

static PyObject *cq_get_closed(PySluiceCQ *self, void *Py_UNUSED(closure)) {
    py_cq_ctrl_t *ctrl = self->ctrl;
    return PyBool_FromLong((ctrl == NULL || slc_py_guard_is_closed(&ctrl->guard)) ? 1 : 0);
}

/*
 * 3-pass OOM-safe CQ drain:
 * - Pass 1 (pure C, infallible): free all internal Lifetime A fence boxes,
 *   mark every op pin drained=1, and release any granted lease/permit whose
 *   _OpBox was already GC'd (orphaned).
 * - Pass 2 (Python allocation): build output list of dicts. On any OOM
 *   (or injected OOM when fail_after >= 0), release every unreturned granted
 *   lease/permit so Sluice core never leaks active resources.
 * - Pass 3 (always runs): release every CQ-owned py_op_pin_t ref and free
 *   temporary heap buffer.
 */
static PyObject *cq_drain_impl(PySluiceCQ *self, Py_ssize_t max_events, Py_ssize_t fail_after) {
    sluice_mod_state_t *st = slc_py_state_from_obj((PyObject *)self);
    if (max_events < 1) {
        PyErr_SetString(PyExc_ValueError, "max_events must be >= 1");
        return NULL;
    }
    if ((size_t)max_events > SIZE_MAX / sizeof(slc_cq_event_t)) {
        return PyErr_NoMemory();
    }
    py_cq_ctrl_t *ctrl = self->ctrl;
    if (ctrl == NULL || !slc_py_guard_enter(&ctrl->guard)) {
        return slc_py_set_closed_err(st, "CompletionQueue is closed");
    }
    if (atomic_exchange_explicit(&ctrl->drain_busy, 1u, memory_order_acq_rel) != 0u) {
        slc_py_guard_leave(&ctrl->guard);
        return slc_py_set_err(st, SLC_ERR_BUSY, "concurrent CompletionQueue.drain() in progress");
    }

    slc_cq_event_t stack_evs[64];
    slc_cq_event_t *evs = stack_evs;
    int evs_heap = 0;
    if (max_events > 64) {
        evs = (slc_cq_event_t *)PyMem_Calloc((size_t)max_events, sizeof(slc_cq_event_t));
        if (evs == NULL) {
            atomic_store_explicit(&ctrl->drain_busy, 0u, memory_order_release);
            slc_py_guard_leave(&ctrl->guard);
            return PyErr_NoMemory();
        }
        evs_heap = 1;
    }

    /* Strict 3-step lost-wakeup-free edge coalescing:
     * 1) Drain rfd to EAGAIN
     * 2) seq_cst exchange notified -> 0
     * 3) slc_cq_drain()
     */
    uint32_t flags = 0u;
    size_t n = 0u;
    Py_BEGIN_ALLOW_THREADS
    py_cq_wake_drain_fd(ctrl->wake_ctx);
    (void)atomic_exchange_explicit(&ctrl->wake_ctx->notified, 0u, memory_order_seq_cst);
    n = slc_cq_drain(ctrl->cq, evs, (size_t)max_events, &flags);
    Py_END_ALLOW_THREADS
    atomic_store_explicit(&ctrl->drain_busy, 0u, memory_order_release);
    slc_py_guard_leave(&ctrl->guard);

    /* Pass 1: infallibly free internal fences, mark op pins drained, and handle orphaned grants. */
    for (size_t i = 0u; i < n; ++i) {
        slc_cq_event_t *ev = &evs[i];
        if (ev->kind == SLC_CQ_EVENT_USER_NODE &&
            ev->user_tag == PY_CQ_INTERNAL_FENCE_TAG &&
            ev->user_ctx != NULL) {
            PyMem_RawFree((py_ready_node_box_t *)ev->user_ctx);
            ev->user_ctx = NULL;
            ev->kind = 0u; /* sentinel: skip in Pass 2 */
            continue;
        }
        if (cq_event_has_oneshot_node_box(ev)) {
            slc_py_cq_node_box_free((py_cq_node_box_t *)ev->user_ctx);
            ev->user_ctx = NULL;
            continue;
        }
        if (cq_event_has_op_pin(ev)) {
            py_op_pin_t *pin = (py_op_pin_t *)ev->user_ctx;
            /* seq_cst Dekker pair with op_box_dealloc() prevents Store-Load reordering on weak memory orders. */
            atomic_store_explicit(&pin->drained, 1u, memory_order_seq_cst);
            if (atomic_load_explicit(&pin->orphaned, memory_order_seq_cst) != 0u &&
                ev->op_ec == SLC_OK) {
                py_op_pin_release_granted_token(pin, ev);
                ev->op_ec = SLC_ERR_CANCELLED;
                ev->lease = UINT64_C(0);
            }
        }
    }

    /* Pass 2: materialize Python list[dict]. */
    PyObject *result = NULL;
    PyObject *out_list = NULL;
    Py_ssize_t alloc_step = 0;

    if (st == NULL || st->key_kind == NULL || st->key_op_ec == NULL ||
        st->key_leaf_rc == NULL || st->key_lease == NULL ||
        st->key_permit_id == NULL || st->key_user_tag == NULL) {
        PyErr_SetString(PyExc_RuntimeError, "sluice module state is not initialized");
        goto oom_cleanup;
    }

    if (fail_after >= 0 && alloc_step == fail_after) {
        PyErr_NoMemory();
        goto oom_cleanup;
    }
    alloc_step++;
    out_list = PyList_New(0);
    if (out_list == NULL) {
        goto oom_cleanup;
    }

    for (size_t i = 0u; i < n; ++i) {
        const slc_cq_event_t *ev = &evs[i];
        if (ev->kind == 0u) {
            continue; /* internal fence already freed in Pass 1 */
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

        if (fail_after >= 0 && alloc_step == fail_after) {
            PyErr_NoMemory();
            goto oom_cleanup;
        }
        alloc_step++;
        PyObject *d = PyDict_New();
        if (d == NULL) {
            goto oom_cleanup;
        }
        if (dict_set_u64_key(d, st->key_kind, ev->kind) < 0 ||
            dict_set_i64_key(d, st->key_op_ec, ev->op_ec) < 0 ||
            dict_set_i64_key(d, st->key_leaf_rc, ev->leaf_rc) < 0 ||
            dict_set_u64_key(d, st->key_lease, lease_or_token) < 0 ||
            dict_set_u64_key(d, st->key_permit_id, permit_id) < 0 ||
            dict_set_u64_key(d, st->key_user_tag, ev->user_tag) < 0) {
            Py_DECREF(d);
            goto oom_cleanup;
        }
        if (PyList_Append(out_list, d) < 0) {
            Py_DECREF(d);
            goto oom_cleanup;
        }
        Py_DECREF(d);
    }

    if (fail_after >= 0 && alloc_step == fail_after) {
        PyErr_NoMemory();
        goto oom_cleanup;
    }
    PyObject *flags_obj = PyLong_FromUnsignedLong(flags);
    if (flags_obj == NULL) {
        goto oom_cleanup;
    }
    result = PyTuple_Pack(2, out_list, flags_obj);
    Py_DECREF(flags_obj);
    if (result == NULL) {
        goto oom_cleanup;
    }
    Py_DECREF(out_list);
    out_list = NULL;
    goto done;

oom_cleanup:
    Py_XDECREF(out_list);
    out_list = NULL;
    /* Release any granted leases/permits that will NOT be returned to Python. */
    for (size_t i = 0u; i < n; ++i) {
        if (cq_event_has_op_pin(&evs[i])) {
            py_op_pin_t *pin = (py_op_pin_t *)evs[i].user_ctx;
            py_op_pin_release_granted_token(pin, &evs[i]);
        }
    }

done:
    /* Pass 3: always release CQ-owned py_op_pin_t refs. */
    for (size_t i = 0u; i < n; ++i) {
        if (cq_event_has_op_pin(&evs[i])) {
            py_op_pin_release((py_op_pin_t *)evs[i].user_ctx);
        }
    }
    if (evs_heap) {
        PyMem_Free(evs);
    }
    return result;
}

static PyObject *cq_drain(PySluiceCQ *self, PyObject *args, PyObject *kwds) {
    static char *kwlist[] = {"max_events", NULL};
    Py_ssize_t max_events = 64;

    if (!PyArg_ParseTupleAndKeywords(args, kwds, "|n:drain", kwlist, &max_events)) {
        return NULL;
    }
    return cq_drain_impl(self, max_events, -1);
}

static PyObject *cq_drain_oom_test(PySluiceCQ *self, PyObject *args, PyObject *kwds) {
    static char *kwlist[] = {"max_events", "fail_after", NULL};
    Py_ssize_t max_events = 64;
    Py_ssize_t fail_after = 0;

    if (!PyArg_ParseTupleAndKeywords(args, kwds, "|nn:_drain_oom_test", kwlist,
                                     &max_events, &fail_after)) {
        return NULL;
    }
    if (fail_after < 0) {
        PyErr_SetString(PyExc_ValueError, "fail_after must be >= 0");
        return NULL;
    }
    return cq_drain_impl(self, max_events, fail_after);
}

static PyObject *cq_stats(PySluiceCQ *self, PyObject *Py_UNUSED(ignored)) {
    sluice_mod_state_t *st = slc_py_state_from_obj((PyObject *)self);
    py_cq_ctrl_t *ctrl = self->ctrl;
    if (ctrl == NULL || !slc_py_guard_enter(&ctrl->guard)) {
        return slc_py_set_closed_err(st, "CompletionQueue is closed");
    }
    slc_cq_stats_t s;
    memset(&s, 0, sizeof(s));
    s.struct_size = (uint32_t)sizeof(s);
    s.abi_version = SLC_CQ_STATS_ABI_VERSION;
    slc_err_t rc = slc_cq_get_stats(ctrl->cq, &s);
    slc_py_guard_leave(&ctrl->guard);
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
    py_cq_ctrl_t *ctrl = self->ctrl;
    if (ctrl == NULL || !slc_py_guard_enter(&ctrl->guard)) {
        Py_RETURN_NONE;
    }
    slc_err_t rc = slc_cq_close(ctrl->cq);
    atomic_store_explicit(&ctrl->cq_closed, 1u, memory_order_release);
    slc_py_guard_leave(&ctrl->guard);
    if (rc != SLC_OK && rc != SLC_ERR_FORK_POISONED) {
        return slc_py_set_err(st, rc, "slc_cq_close");
    }
    Py_RETURN_NONE;
}

static PyObject *cq_close_and_quiesce(PySluiceCQ *self, PyObject *Py_UNUSED(ignored)) {
    sluice_mod_state_t *st = slc_py_state_from_obj((PyObject *)self);
    py_cq_ctrl_t *ctrl = self->ctrl;
    if (ctrl == NULL || !slc_py_guard_enter(&ctrl->guard)) {
        return Py_BuildValue("(OK)", Py_True, 0ULL);
    }
    uint64_t active_bindings = 0u;
    slc_err_t rc;
    Py_BEGIN_ALLOW_THREADS
    rc = slc_cq_close_and_quiesce(ctrl->cq, &active_bindings);
    Py_END_ALLOW_THREADS
    atomic_store_explicit(&ctrl->cq_closed, 1u, memory_order_release);
    slc_py_guard_leave(&ctrl->guard);
    if (rc == SLC_OK) {
        return Py_BuildValue("(OK)", Py_True, (unsigned long long)active_bindings);
    }
    if (rc == SLC_ERR_BUSY) {
        return Py_BuildValue("(OK)", Py_False, (unsigned long long)active_bindings);
    }
    return slc_py_set_err(st, rc, "slc_cq_close_and_quiesce");
}

static PyObject *cq_close(PySluiceCQ *self, PyObject *Py_UNUSED(ignored)) {
    sluice_mod_state_t *st = slc_py_state_from_obj((PyObject *)self);
    py_cq_ctrl_t *ctrl = self->ctrl;
    if (ctrl == NULL) {
        Py_RETURN_NONE;
    }
    slc_py_close_state_t cs = slc_py_guard_try_begin_close(&ctrl->guard);
    if (cs == SLC_PY_CLOSE_ALREADY_CLOSED) {
        Py_RETURN_NONE;
    }
    if (cs != SLC_PY_CLOSE_BEGIN) {
        return slc_py_set_err(st, SLC_ERR_BUSY,
                              "cannot close CompletionQueue while concurrent operations are in flight");
    }

    (void)slc_cq_close(ctrl->cq);
    atomic_store_explicit(&ctrl->cq_closed, 1u, memory_order_release);
    slc_py_cq_drain_raw(ctrl);
    slc_err_t rc;
    Py_BEGIN_ALLOW_THREADS
    rc = slc_cq_destroy(ctrl->cq);
    Py_END_ALLOW_THREADS

    if (rc == SLC_OK || rc == SLC_ERR_FORK_POISONED) {
        /* Lifetime C proven: all wake_fn(wake_ctx) P3/P4 have exited. */
        ctrl->cq = NULL;
        slc_py_guard_finish_closed(&ctrl->guard);
        cq_free_retired_boxes(ctrl);
        py_cq_wake_destroy(ctrl->wake_ctx);
        ctrl->wake_ctx = NULL;
        Py_RETURN_NONE;
    }

    /* Still busy (e.g. open Timer / OrderedCommitter or undrained events); preserve wake_ctx & fds! */
    slc_py_guard_abort_close(&ctrl->guard);
    return slc_py_set_err(st, rc, "slc_cq_destroy");
}

static PyObject *cq_enter(PySluiceCQ *self, PyObject *Py_UNUSED(ignored)) {
    return Py_NewRef((PyObject *)self);
}

static PyObject *cq_exit(PySluiceCQ *self, PyObject *Py_UNUSED(args)) {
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
    {"_drain_oom_test", SLC_PY_CFUNC(cq_drain_oom_test), METH_VARARGS | METH_KEYWORDS,
     "Internal test hook: exercise CQ drain OOM cleanup path"},
    {"stats", SLC_PY_CFUNC(cq_stats), METH_NOARGS, "Return lock-free CompletionQueue stats dict"},
    {"begin_close", SLC_PY_CFUNC(cq_begin_close), METH_NOARGS,
     "Call slc_cq_close() without destroying yet (for AsyncCompletionQueue drain)"},
    {"close_and_quiesce", SLC_PY_CFUNC(cq_close_and_quiesce), METH_NOARGS,
     "Atomically close CQ and check exact quiesce -> (quiesced, active_bindings)"},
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
 * Timer control block & type (SLUICE_1.7 reusable handle + _arm_op_cq helper)
 * -------------------------------------------------------------------------- */
void py_timer_ctrl_release(py_timer_ctrl_t *c) {
    if (c == NULL) {
        return;
    }
    if (atomic_fetch_sub_explicit(&c->refcnt, 1u, memory_order_acq_rel) != 1u) {
        return;
    }
    if (c->timer != NULL) {
        slc_timer_t tm = c->timer;
        c->timer = NULL;
        (void)slc_timer_destroy(tm);
        slc_py_guard_finish_closed(&c->guard);
    }
    py_cq_ctrl_t *cqc = c->cq_ctrl;
    c->cq_ctrl = NULL;
    py_cq_ctrl_release(cqc);
    py_engine_ctrl_t *ec = c->engine_ctrl;
    c->engine_ctrl = NULL;
    py_engine_ctrl_release(ec);
    PyMem_RawFree(c);
}

static int timer_traverse(PySluiceTimer *self, visitproc visit, void *arg) {
    Py_VISIT(Py_TYPE((PyObject *)self));
    return 0;
}

static int timer_clear(PySluiceTimer *Py_UNUSED(self)) {
    return 0;
}

static void timer_dealloc(PySluiceTimer *self) {
    PyObject_GC_UnTrack(self);
    PyObject *exc_t = NULL, *exc_v = NULL, *exc_tb = NULL;
    PyErr_Fetch(&exc_t, &exc_v, &exc_tb);
    py_timer_ctrl_t *ctrl = self->ctrl;
    self->ctrl = NULL;
    if (ctrl != NULL) {
        py_timer_ctrl_release(ctrl);
    }
    PyErr_Restore(exc_t, exc_v, exc_tb);
    PyTypeObject *tp = Py_TYPE((PyObject *)self);
    slc_py_type_free(tp, (PyObject *)self);
    Py_DECREF(tp);
}

static PyObject *timer_new(PyTypeObject *type, PyObject *Py_UNUSED(args), PyObject *Py_UNUSED(kwds)) {
    PySluiceTimer *self = (PySluiceTimer *)slc_py_type_alloc(type, 0);
    if (self != NULL) {
        self->ctrl = NULL;
    }
    return (PyObject *)self;
}

static int timer_init(PySluiceTimer *self, PyObject *args, PyObject *kwds) {
    static char *kwlist[] = {"engine", "cq", NULL};
    PyObject *eng_obj = NULL;
    PyObject *cq_obj = NULL;
    sluice_mod_state_t *st = slc_py_state_from_obj((PyObject *)self);

    if (self->ctrl != NULL) {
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

    py_engine_ctrl_t *eng_ctrl = ((PySluiceEngine *)eng_obj)->ctrl;
    py_cq_ctrl_t *cq_ctrl = ((PySluiceCQ *)cq_obj)->ctrl;
    if (eng_ctrl == NULL || !slc_py_guard_enter(&eng_ctrl->guard)) {
        slc_py_set_closed_err(st, "Engine is closed");
        return -1;
    }
    if (cq_ctrl == NULL || !slc_py_guard_enter(&cq_ctrl->guard)) {
        slc_py_guard_leave(&eng_ctrl->guard);
        slc_py_set_closed_err(st, "CompletionQueue is closed");
        return -1;
    }

    py_timer_ctrl_t *ctrl = (py_timer_ctrl_t *)PyMem_RawCalloc(1u, sizeof(py_timer_ctrl_t));
    if (ctrl == NULL) {
        slc_py_guard_leave(&cq_ctrl->guard);
        slc_py_guard_leave(&eng_ctrl->guard);
        PyErr_NoMemory();
        return -1;
    }
    atomic_init(&ctrl->refcnt, 1u);
    slc_py_guard_init(&ctrl->guard);

    slc_timer_options_t opts;
    slc_err_t rc = slc_timer_options_init(&opts, sizeof(opts));
    slc_timer_t tm = NULL;
    if (rc == SLC_OK) {
        opts.cb_or_null = NULL;
        opts.cq_or_null = cq_ctrl->cq;
        rc = slc_timer_create(eng_ctrl->engine, &opts, &tm);
    }
    slc_py_guard_leave(&cq_ctrl->guard);
    slc_py_guard_leave(&eng_ctrl->guard);
    if (rc != SLC_OK) {
        PyMem_RawFree(ctrl);
        slc_py_set_err(st, rc, "slc_timer_create");
        return -1;
    }

    py_engine_ctrl_retain(eng_ctrl);
    py_cq_ctrl_retain(cq_ctrl);
    ctrl->timer = tm;
    ctrl->engine_ctrl = eng_ctrl;
    ctrl->cq_ctrl = cq_ctrl;
    self->ctrl = ctrl;
    return 0;
}

static PyObject *timer_get_closed(PySluiceTimer *self, void *Py_UNUSED(closure)) {
    py_timer_ctrl_t *ctrl = self->ctrl;
    return PyBool_FromLong((ctrl == NULL || slc_py_guard_is_closed(&ctrl->guard)) ? 1 : 0);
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
    py_timer_ctrl_t *ctrl = self->ctrl;
    if (ctrl == NULL || !slc_py_guard_enter(&ctrl->guard)) {
        return slc_py_set_closed_err(st, "Timer is closed");
    }
    slc_err_t rc = slc_timer_arm_after_ms(ctrl->timer, (uint64_t)delay_ms, NULL, (uint64_t)user_tag);
    slc_py_guard_leave(&ctrl->guard);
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
    py_timer_ctrl_t *ctrl = self->ctrl;
    if (ctrl == NULL || !slc_py_guard_enter(&ctrl->guard)) {
        return slc_py_set_closed_err(st, "Timer is closed");
    }
    slc_err_t rc = slc_timer_arm_at_ns(ctrl->timer, (uint64_t)abs_ns, NULL, (uint64_t)user_tag);
    slc_py_guard_leave(&ctrl->guard);
    if (rc != SLC_OK) {
        return slc_py_set_err(st, rc, "slc_timer_arm_at_ns");
    }
    Py_RETURN_NONE;
}

static PyObject *timer_cancel(PySluiceTimer *self, PyObject *Py_UNUSED(ignored)) {
    sluice_mod_state_t *st = slc_py_state_from_obj((PyObject *)self);
    py_timer_ctrl_t *ctrl = self->ctrl;
    if (ctrl == NULL || !slc_py_guard_enter(&ctrl->guard)) {
        return slc_py_set_closed_err(st, "Timer is closed");
    }
    bool was_armed = false;
    slc_err_t rc = slc_timer_cancel(ctrl->timer, &was_armed);
    slc_py_guard_leave(&ctrl->guard);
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

    py_engine_ctrl_t *eng_ctrl = ((PySluiceEngine *)eng_obj)->ctrl;
    py_cq_ctrl_t *cq_ctrl = ((PySluiceCQ *)cq_obj)->ctrl;
    if (eng_ctrl == NULL || !slc_py_guard_enter(&eng_ctrl->guard)) {
        return slc_py_set_closed_err(st, "Engine is closed");
    }
    if (cq_ctrl == NULL || !slc_py_guard_enter(&cq_ctrl->guard)) {
        slc_py_guard_leave(&eng_ctrl->guard);
        return slc_py_set_closed_err(st, "CompletionQueue is closed");
    }

    PySluiceOpBox *box = slc_py_op_box_new(st, cq_ctrl, (void *)eng_ctrl,
                                           (uint64_t)op_id, PY_OP_KIND_TIMER);
    if (box == NULL) {
        slc_py_guard_leave(&cq_ctrl->guard);
        slc_py_guard_leave(&eng_ctrl->guard);
        return NULL;
    }

    py_op_pin_t *pin = box->pin;
    /* Retain CQ-owned pin ref BEFORE arming so concurrent cq.drain() cannot UAF. */
    py_op_pin_retain(pin);

    slc_op_attrs_t attrs;
    slc_err_t rc = slc_op_attrs_init(&attrs, sizeof(attrs));
    slc_op_t op = NULL;
    if (rc == SLC_OK) {
        attrs.cq_or_null = cq_ctrl->cq;
        attrs.user_tag = (uint64_t)op_id;
        attrs.trace_id = (uint64_t)trace_id;
        rc = slc_timer_arm_op(eng_ctrl->engine, (uint64_t)val, arm_mode, &attrs,
                              &pin->storage, NULL, (void *)pin, &op);
    }
    slc_py_guard_leave(&cq_ctrl->guard);
    slc_py_guard_leave(&eng_ctrl->guard);

    if (rc == SLC_PENDING) {
        atomic_store_explicit(&pin->op, (uintptr_t)op, memory_order_release);
        return (PyObject *)box;
    }
    atomic_store_explicit(&pin->drained, 1u, memory_order_release);
    py_op_pin_release(pin); /* release unused CQ ref */
    Py_DECREF(box);
    return slc_py_set_err(st, rc, "slc_timer_arm_op");
}

static PyObject *timer_close(PySluiceTimer *self, PyObject *Py_UNUSED(ignored)) {
    sluice_mod_state_t *st = slc_py_state_from_obj((PyObject *)self);
    py_timer_ctrl_t *ctrl = self->ctrl;
    if (ctrl == NULL) {
        Py_RETURN_NONE;
    }
    slc_py_close_state_t cs = slc_py_guard_try_begin_close(&ctrl->guard);
    if (cs == SLC_PY_CLOSE_ALREADY_CLOSED) {
        Py_RETURN_NONE;
    }
    if (cs != SLC_PY_CLOSE_BEGIN) {
        return slc_py_set_err(st, SLC_ERR_BUSY,
                              "cannot close Timer while concurrent operations are in flight");
    }
    slc_err_t rc = slc_timer_destroy(ctrl->timer);
    if (rc == SLC_OK || rc == SLC_ERR_FORK_POISONED) {
        ctrl->timer = NULL;
        py_cq_ctrl_t *cqc = ctrl->cq_ctrl;
        ctrl->cq_ctrl = NULL;
        py_engine_ctrl_t *ec = ctrl->engine_ctrl;
        ctrl->engine_ctrl = NULL;
        slc_py_guard_finish_closed(&ctrl->guard);
        py_cq_ctrl_release(cqc);
        py_engine_ctrl_release(ec);
        Py_RETURN_NONE;
    }
    slc_py_guard_abort_close(&ctrl->guard);
    return slc_py_set_err(st, rc, "slc_timer_destroy");
}

static PyObject *timer_enter(PySluiceTimer *self, PyObject *Py_UNUSED(ignored)) {
    return Py_NewRef((PyObject *)self);
}

static PyObject *timer_exit(PySluiceTimer *self, PyObject *Py_UNUSED(args)) {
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
