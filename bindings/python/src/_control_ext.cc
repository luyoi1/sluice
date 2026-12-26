/*
 * Optional C++17 CPython C-API extension: sluice._control_ext
 *
 * Wraps Sluice::control (GcraRateLimiter, CircuitBreaker, RetryBudget,
 * AimdPolicy, GradientPolicy, AdaptiveConcurrency) with:
 * - {Py_mod_gil, Py_MOD_GIL_NOT_USED} (Python 3.13t/3.14t free-threaded safe)
 * - -fno-exceptions -fno-rtti (zero C++ exceptions across CPython boundary)
 * - Zero hidden background threads, zero mutable C++ globals
 */
#if defined(SLUICE_PYTHON_ABI3T) && !defined(Py_LIMITED_API)
#  define Py_LIMITED_API 0x030F0000
#endif
#define PY_SSIZE_T_CLEAN
#include <Python.h>

#include "_sluice_capi_bridge.h"

#include <sluice/control/adaptive.hpp>
#include <sluice/control/circuit_breaker.hpp>
#include <sluice/control/codel.hpp>
#include <sluice/control/committer_ingress.hpp>
#include <sluice/control/fair_quota.hpp>
#include <sluice/control/gcra.hpp>
#include <sluice/control/hedge.hpp>
#include <sluice/control/priority_shedder.hpp>
#include <sluice/control/retry_budget.hpp>
#include <sluice/control/tenant_quota.hpp>
#include <sluice/sluice_c.h>

#include <atomic>
#include <cmath>
#include <cstdint>
#include <cstring>
#include <limits>
#include <mutex>
#include <new>

#ifndef Py_BEGIN_CRITICAL_SECTION
#  if defined(Py_GIL_DISABLED)
#    error "Py_GIL_DISABLED requires CPython critical-section API (Py_BEGIN_CRITICAL_SECTION)"
#  endif
#  define Py_BEGIN_CRITICAL_SECTION(op) {
#  define Py_END_CRITICAL_SECTION()     }
#endif

#ifndef Py_TPFLAGS_IMMUTABLETYPE
#  define Py_TPFLAGS_IMMUTABLETYPE 0
#endif

#define SLC_CTRL_BASE_TPFLAGS \
    (Py_TPFLAGS_DEFAULT | Py_TPFLAGS_HAVE_GC | Py_TPFLAGS_IMMUTABLETYPE)

#define SLC_CTRL_CFUNC(fn) ((PyCFunction)(void (*)(void))(fn))

namespace {

inline PyObject* slc_ctrl_type_alloc(PyTypeObject* tp, Py_ssize_t nitems) noexcept {
#if defined(Py_LIMITED_API) || defined(SLUICE_PYTHON_ABI3T)
    auto fn = reinterpret_cast<allocfunc>(PyType_GetSlot(tp, Py_tp_alloc));
    return fn(tp, nitems);
#else
    return tp->tp_alloc(tp, nitems);
#endif
}

inline void slc_ctrl_type_free(PyTypeObject* tp, void* ptr) noexcept {
#if defined(Py_LIMITED_API) || defined(SLUICE_PYTHON_ABI3T)
    auto fn = reinterpret_cast<freefunc>(PyType_GetSlot(tp, Py_tp_free));
    fn(ptr);
#else
    tp->tp_free(ptr);
#endif
}

struct ControlModState {
    std::atomic<const slc_py_c_api_t*> c_api;
    PyTypeObject* gcra_type;
    PyTypeObject* breaker_type;
    PyTypeObject* breaker_permit_type;
    PyTypeObject* retry_budget_type;
    PyTypeObject* aimd_type;
    PyTypeObject* gradient_type;
    PyTypeObject* adaptive_type;
    PyTypeObject* codel_type;
    PyTypeObject* fair_quota_type;
    PyTypeObject* pid_type;
    PyTypeObject* committer_ingress_type;
    PyTypeObject* priority_shedder_type;
    PyTypeObject* tenant_quota_type;
    PyTypeObject* hedge_type;
    PyTypeObject* adaptive_lane_type;
    PyTypeObject* adaptive_gate_type;
};

ControlModState* state_from_obj(PyObject* obj) noexcept {
    return static_cast<ControlModState*>(PyType_GetModuleState(Py_TYPE(obj)));
}

const slc_py_c_api_t* ctrl_get_c_api(ControlModState* st) noexcept {
    if (st == nullptr) {
        PyErr_SetString(PyExc_RuntimeError, "control module state is not initialized");
        return nullptr;
    }
    const slc_py_c_api_t* cached = st->c_api.load(std::memory_order_acquire);
    if (cached == nullptr) {
        const void* ptr = PyCapsule_Import(SLC_PY_C_API_CAPSULE_NAME, 0);
        if (ptr == nullptr) {
            return nullptr;
        }
        const auto* api = static_cast<const slc_py_c_api_t*>(ptr);
        if (api->version != SLC_PY_C_API_VERSION) {
            PyErr_SetString(PyExc_RuntimeError, "sluice._sluice_ext._C_API version mismatch");
            return nullptr;
        }
        st->c_api.store(api, std::memory_order_release);
        cached = api;
    }
    return cached;
}

int dict_set_u64(PyObject* d, const char* k, uint64_t v) noexcept {
    PyObject* o = PyLong_FromUnsignedLongLong(static_cast<unsigned long long>(v));
    if (o == nullptr) {
        return -1;
    }
    const int rc = PyDict_SetItemString(d, k, o);
    Py_DECREF(o);
    return rc;
}

int ctrl_dict_set_i64(PyObject* d, const char* k, int64_t v) noexcept {
    PyObject* o = PyLong_FromLongLong(static_cast<long long>(v));
    if (o == nullptr) {
        return -1;
    }
    const int rc = PyDict_SetItemString(d, k, o);
    Py_DECREF(o);
    return rc;
}

int ctrl_dict_set_bool(PyObject* d, const char* k, bool v) noexcept {
    PyObject* o = PyBool_FromLong(v ? 1 : 0);
    if (o == nullptr) {
        return -1;
    }
    const int rc = PyDict_SetItemString(d, k, o);
    Py_DECREF(o);
    return rc;
}

int ctrl_dict_set_double(PyObject* d, const char* k, double v) noexcept {
    PyObject* o = PyFloat_FromDouble(v);
    if (o == nullptr) {
        return -1;
    }
    const int rc = PyDict_SetItemString(d, k, o);
    Py_DECREF(o);
    return rc;
}

int parse_optional_now_ns(PyObject* obj, uint64_t* out_ns) noexcept {
    if (obj == nullptr || obj == Py_None) {
        *out_ns = slc_monotonic_now_ns();
        return 0;
    }
    const unsigned long long val = PyLong_AsUnsignedLongLong(obj);
    if (val == static_cast<unsigned long long>(-1) && PyErr_Occurred()) {
        return -1;
    }
    *out_ns = static_cast<uint64_t>(val);
    return 0;
}

bool safe_round_to_u64(double x, uint64_t* out) noexcept {
    if (!std::isfinite(x) || x < 0.0 || x >= 18446744073709551616.0) {
        return false;
    }
    const double r = std::round(x);
    if (!std::isfinite(r) || r < 0.0 || r >= 18446744073709551616.0) {
        return false;
    }
    *out = static_cast<uint64_t>(r);
    return true;
}

/* ==========================================================================
 * 1. GcraRateLimiter (aliased as TokenBucket)
 * ========================================================================== */
struct PyGcraRateLimiter {
    PyObject_HEAD
    std::atomic<sluice::control::GcraRateLimiter*> impl;
    uint64_t scale;
    uint64_t rate_units;
    uint64_t period_ns;
};

int gcra_traverse(PyGcraRateLimiter* self, visitproc visit, void* arg) {
    Py_VISIT(Py_TYPE(reinterpret_cast<PyObject*>(self)));
    return 0;
}

int gcra_clear(PyGcraRateLimiter* Py_UNUSED(self)) {
    return 0;
}

void gcra_dealloc(PyGcraRateLimiter* self) {
    PyObject_GC_UnTrack(self);
    auto* lim = self->impl.exchange(nullptr, std::memory_order_acq_rel);
    delete lim;
    PyTypeObject* tp = Py_TYPE(reinterpret_cast<PyObject*>(self));
    slc_ctrl_type_free(tp, reinterpret_cast<PyObject*>(self));
    Py_DECREF(tp);
}

PyObject* gcra_new(PyTypeObject* type, PyObject* Py_UNUSED(args), PyObject* Py_UNUSED(kwds)) {
    auto* self = reinterpret_cast<PyGcraRateLimiter*>(slc_ctrl_type_alloc(type, 0));
    if (self != nullptr) {
        new (&self->impl) std::atomic<sluice::control::GcraRateLimiter*>(nullptr);
        self->scale = 1u;
        self->rate_units = 0u;
        self->period_ns = 1000000000ULL;
    }
    return reinterpret_cast<PyObject*>(self);
}

int gcra_init(PyGcraRateLimiter* self, PyObject* args, PyObject* kwds) {
    static char* kwlist[] = {
        const_cast<char*>("rate_per_sec"),
        const_cast<char*>("burst"),
        nullptr
    };
    double rate_per_sec = 0.0;
    double burst = 1.0;

    if (self->impl.load(std::memory_order_acquire) != nullptr) {
        PyErr_SetString(PyExc_RuntimeError, "GcraRateLimiter is already initialized");
        return -1;
    }
    if (!PyArg_ParseTupleAndKeywords(args, kwds, "d|d:GcraRateLimiter", kwlist,
                                     &rate_per_sec, &burst)) {
        return -1;
    }
    if (!std::isfinite(rate_per_sec) || rate_per_sec <= 0.0 ||
        !std::isfinite(burst) || burst <= 0.0) {
        PyErr_SetString(PyExc_ValueError, "rate_per_sec and burst must be finite positive numbers");
        return -1;
    }

    uint64_t scale = 1000000ULL;
    if (rate_per_sec > 1.0e9 || burst > 1.0e9) {
        scale = 1000ULL;
    }
    if (rate_per_sec > 1.0e12 || burst > 1.0e12) {
        scale = 1ULL;
    }
    uint64_t rate_units = 0u;
    uint64_t burst_units = 0u;
    if (!safe_round_to_u64(rate_per_sec * static_cast<double>(scale), &rate_units) ||
        !safe_round_to_u64(burst * static_cast<double>(scale), &burst_units)) {
        PyErr_SetString(PyExc_OverflowError, "rate_per_sec or burst exceeds uint64 range");
        return -1;
    }
    if (rate_units == 0u || burst_units == 0u) {
        PyErr_SetString(PyExc_ValueError, "rate_per_sec or burst rounds to zero");
        return -1;
    }

    sluice::control::GcraConfig cfg{};
    cfg.rate_units = rate_units;
    cfg.period_ns = 1000000000ULL;
    cfg.burst_units = burst_units;

    auto* lim = new (std::nothrow) sluice::control::GcraRateLimiter();
    if (lim == nullptr) {
        PyErr_NoMemory();
        return -1;
    }
    const auto st = lim->init(cfg);
    if (!st) {
        delete lim;
        PyErr_SetString(PyExc_ValueError, "invalid GcraRateLimiter configuration");
        return -1;
    }

    bool already = false;
    Py_BEGIN_CRITICAL_SECTION(self);
    if (self->impl.load(std::memory_order_relaxed) != nullptr) {
        already = true;
    } else {
        /* Publish metadata BEFORE release-storing impl so concurrent 3.13t readers never see rate_units == 0. */
        self->scale = scale;
        self->rate_units = rate_units;
        self->period_ns = cfg.period_ns;
        self->impl.store(lim, std::memory_order_release);
    }
    Py_END_CRITICAL_SECTION();

    if (already) {
        delete lim;
        PyErr_SetString(PyExc_RuntimeError, "GcraRateLimiter is already initialized");
        return -1;
    }
    return 0;
}

PyObject* gcra_try_acquire(PyGcraRateLimiter* self, PyObject* args, PyObject* kwds) {
    static char* kwlist[] = {
        const_cast<char*>("cost"),
        const_cast<char*>("now_ns"),
        nullptr
    };
    double cost = 1.0;
    PyObject* now_obj = Py_None;

    auto* lim = self->impl.load(std::memory_order_acquire);
    if (lim == nullptr) {
        PyErr_SetString(PyExc_RuntimeError, "GcraRateLimiter is not initialized");
        return nullptr;
    }
    if (!PyArg_ParseTupleAndKeywords(args, kwds, "|dO:try_acquire", kwlist,
                                     &cost, &now_obj)) {
        return nullptr;
    }
    if (!std::isfinite(cost) || cost < 0.0) {
        PyErr_SetString(PyExc_ValueError, "cost must be a finite non-negative number");
        return nullptr;
    }
    uint64_t now_ns = 0u;
    if (parse_optional_now_ns(now_obj, &now_ns) < 0) {
        return nullptr;
    }

    uint64_t cost_units = 0u;
    if (cost > 0.0) {
        if (!safe_round_to_u64(cost * static_cast<double>(self->scale), &cost_units)) {
            return Py_BuildValue("(OK)", Py_False, static_cast<unsigned long long>(UINT64_MAX));
        }
        if (cost_units == 0u) {
            cost_units = 1u;
        }
    }

    sluice::control::GcraDecision dec{};
    Py_BEGIN_ALLOW_THREADS
    dec = lim->try_acquire(now_ns, cost_units);
    Py_END_ALLOW_THREADS

    return Py_BuildValue("(OK)", dec.allowed ? Py_True : Py_False,
                         static_cast<unsigned long long>(dec.retry_after_ns));
}

PyObject* gcra_reset(PyGcraRateLimiter* self, PyObject* args, PyObject* kwds) {
    static char* kwlist[] = {const_cast<char*>("tat_ns"), nullptr};
    unsigned long long tat_ns = 0ULL;
    auto* lim = self->impl.load(std::memory_order_acquire);
    if (lim == nullptr) {
        PyErr_SetString(PyExc_RuntimeError, "GcraRateLimiter is not initialized");
        return nullptr;
    }
    if (!PyArg_ParseTupleAndKeywords(args, kwds, "|K:reset", kwlist, &tat_ns)) {
        return nullptr;
    }
    Py_BEGIN_ALLOW_THREADS
    lim->reset(static_cast<uint64_t>(tat_ns));
    Py_END_ALLOW_THREADS
    Py_RETURN_NONE;
}

PyObject* gcra_stats(PyGcraRateLimiter* self, PyObject* args, PyObject* kwds) {
    static char* kwlist[] = {const_cast<char*>("now_ns"), nullptr};
    PyObject* now_obj = Py_None;
    auto* lim = self->impl.load(std::memory_order_acquire);
    if (lim == nullptr) {
        PyErr_SetString(PyExc_RuntimeError, "GcraRateLimiter is not initialized");
        return nullptr;
    }
    if (!PyArg_ParseTupleAndKeywords(args, kwds, "|O:stats", kwlist, &now_obj)) {
        return nullptr;
    }
    uint64_t now_ns = 0u;
    if (parse_optional_now_ns(now_obj, &now_ns) < 0) {
        return nullptr;
    }

    sluice::control::GcraStats s{};
    Py_BEGIN_ALLOW_THREADS
    s = lim->stats(now_ns);
    Py_END_ALLOW_THREADS

    const auto unit_ei = sluice::control::detail::mul_div_ceil_u128(
        self->scale, self->period_ns, self->rate_units);
    const uint64_t ei_ns = unit_ei.ok ? unit_ei.value : s.emission_interval_ns;
    const uint64_t rem_units = (self->scale > 0u) ? (s.remaining_burst_units / self->scale) : 0u;

    PyObject* d = PyDict_New();
    if (d == nullptr) {
        return nullptr;
    }
    if (dict_set_u64(d, "tat_ns", s.tat_ns) < 0 ||
        dict_set_u64(d, "debt_ns", s.debt_ns) < 0 ||
        dict_set_u64(d, "remaining_burst_units", rem_units) < 0 ||
        dict_set_u64(d, "emission_interval_ns", ei_ns) < 0 ||
        dict_set_u64(d, "burst_tolerance_ns", s.burst_tolerance_ns) < 0) {
        Py_DECREF(d);
        return nullptr;
    }
    return d;
}

PyMethodDef gcra_methods[] = {
    {"try_acquire", SLC_CTRL_CFUNC(gcra_try_acquire), METH_VARARGS | METH_KEYWORDS,
     "Try to acquire cost units -> (allowed, retry_after_ns)"},
    {"reset", SLC_CTRL_CFUNC(gcra_reset), METH_VARARGS | METH_KEYWORDS,
     "Reset theoretical arrival time (TAT)"},
    {"stats", SLC_CTRL_CFUNC(gcra_stats), METH_VARARGS | METH_KEYWORDS,
     "Return lock-free GCRA stats snapshot dict"},
    {nullptr, nullptr, 0, nullptr}
};

PyType_Slot gcra_slots[] = {
    {Py_tp_doc, const_cast<char*>("Lock-free GCRA rate limiter (TokenBucket equivalent)")},
    {Py_tp_new, reinterpret_cast<void*>(gcra_new)},
    {Py_tp_init, reinterpret_cast<void*>(gcra_init)},
    {Py_tp_dealloc, reinterpret_cast<void*>(gcra_dealloc)},
    {Py_tp_traverse, reinterpret_cast<void*>(gcra_traverse)},
    {Py_tp_clear, reinterpret_cast<void*>(gcra_clear)},
    {Py_tp_methods, gcra_methods},
    {0, nullptr}
};

PyType_Spec gcra_spec = {
    "sluice._control_ext.GcraRateLimiter",
    sizeof(PyGcraRateLimiter),
    0,
    SLC_CTRL_BASE_TPFLAGS,
    gcra_slots
};

/* ==========================================================================
 * 2. CircuitBreaker & BreakerPermit
 * ========================================================================== */
struct PyCircuitBreaker {
    PyObject_HEAD
    std::atomic<sluice::control::CircuitBreaker*> impl;
};

struct PyBreakerPermit {
    PyObject_HEAD
    PyCircuitBreaker* owner;
    sluice::control::BreakerPermit* permit;
};

int breaker_permit_traverse(PyBreakerPermit* self, visitproc visit, void* arg) {
    Py_VISIT(Py_TYPE(reinterpret_cast<PyObject*>(self)));
    Py_VISIT(self->owner);
    return 0;
}

int breaker_permit_clear(PyBreakerPermit* self) {
    Py_BEGIN_CRITICAL_SECTION(self);
    if (self->permit != nullptr) {
        self->permit->release_neutral();
    }
    Py_END_CRITICAL_SECTION();
    Py_CLEAR(self->owner);
    return 0;
}

void breaker_permit_dealloc(PyBreakerPermit* self) {
    PyObject_GC_UnTrack(self);
    if (self->permit != nullptr) {
        self->permit->release_neutral();
        delete self->permit;
        self->permit = nullptr;
    }
    Py_XDECREF(reinterpret_cast<PyObject*>(self->owner));
    self->owner = nullptr;
    PyTypeObject* tp = Py_TYPE(reinterpret_cast<PyObject*>(self));
    slc_ctrl_type_free(tp, reinterpret_cast<PyObject*>(self));
    Py_DECREF(tp);
}

PyObject* breaker_permit_record_success(PyBreakerPermit* self, PyObject* args, PyObject* kwds) {
    static char* kwlist[] = {const_cast<char*>("now_ns"), nullptr};
    PyObject* now_obj = Py_None;
    if (!PyArg_ParseTupleAndKeywords(args, kwds, "|O:record_success", kwlist, &now_obj)) {
        return nullptr;
    }
    uint64_t now_ns = 0u;
    if (parse_optional_now_ns(now_obj, &now_ns) < 0) {
        return nullptr;
    }
    Py_BEGIN_CRITICAL_SECTION(self);
    if (self->permit != nullptr) {
        self->permit->record_success(now_ns);
    }
    Py_END_CRITICAL_SECTION();
    Py_RETURN_NONE;
}

PyObject* breaker_permit_record_failure(PyBreakerPermit* self, PyObject* args, PyObject* kwds) {
    static char* kwlist[] = {const_cast<char*>("now_ns"), nullptr};
    PyObject* now_obj = Py_None;
    if (!PyArg_ParseTupleAndKeywords(args, kwds, "|O:record_failure", kwlist, &now_obj)) {
        return nullptr;
    }
    uint64_t now_ns = 0u;
    if (parse_optional_now_ns(now_obj, &now_ns) < 0) {
        return nullptr;
    }
    Py_BEGIN_CRITICAL_SECTION(self);
    if (self->permit != nullptr) {
        self->permit->record_failure(now_ns);
    }
    Py_END_CRITICAL_SECTION();
    Py_RETURN_NONE;
}

PyObject* breaker_permit_record_success_with_duration(
    PyBreakerPermit* self, PyObject* args, PyObject* kwds) {
    static char* kwlist[] = {
        const_cast<char*>("duration_ns"),
        const_cast<char*>("now_ns"),
        nullptr
    };
    unsigned long long duration_ns = 0ULL;
    PyObject* now_obj = Py_None;
    if (!PyArg_ParseTupleAndKeywords(
            args, kwds, "K|O:record_success_with_duration", kwlist,
            &duration_ns, &now_obj)) {
        return nullptr;
    }
    uint64_t now_ns = 0u;
    if (parse_optional_now_ns(now_obj, &now_ns) < 0) {
        return nullptr;
    }
    Py_BEGIN_CRITICAL_SECTION(self);
    if (self->permit != nullptr) {
        self->permit->record_success_with_duration(
            static_cast<uint64_t>(duration_ns), now_ns);
    }
    Py_END_CRITICAL_SECTION();
    Py_RETURN_NONE;
}

PyObject* breaker_permit_record_failure_with_duration(
    PyBreakerPermit* self, PyObject* args, PyObject* kwds) {
    static char* kwlist[] = {
        const_cast<char*>("duration_ns"),
        const_cast<char*>("now_ns"),
        nullptr
    };
    unsigned long long duration_ns = 0ULL;
    PyObject* now_obj = Py_None;
    if (!PyArg_ParseTupleAndKeywords(
            args, kwds, "K|O:record_failure_with_duration", kwlist,
            &duration_ns, &now_obj)) {
        return nullptr;
    }
    uint64_t now_ns = 0u;
    if (parse_optional_now_ns(now_obj, &now_ns) < 0) {
        return nullptr;
    }
    Py_BEGIN_CRITICAL_SECTION(self);
    if (self->permit != nullptr) {
        self->permit->record_failure_with_duration(
            static_cast<uint64_t>(duration_ns), now_ns);
    }
    Py_END_CRITICAL_SECTION();
    Py_RETURN_NONE;
}

PyObject* breaker_permit_release(PyBreakerPermit* self, PyObject* Py_UNUSED(ignored)) {
    Py_BEGIN_CRITICAL_SECTION(self);
    if (self->permit != nullptr) {
        self->permit->release_neutral();
    }
    Py_END_CRITICAL_SECTION();
    Py_RETURN_NONE;
}

PyObject* breaker_permit_get_active(PyBreakerPermit* self, void* Py_UNUSED(closure)) {
    bool active = false;
    Py_BEGIN_CRITICAL_SECTION(self);
    active = (self->permit != nullptr && self->permit->allowed());
    Py_END_CRITICAL_SECTION();
    return PyBool_FromLong(active ? 1 : 0);
}

PyObject* breaker_permit_get_is_probe(PyBreakerPermit* self, void* Py_UNUSED(closure)) {
    bool probe = false;
    Py_BEGIN_CRITICAL_SECTION(self);
    probe = (self->permit != nullptr && self->permit->is_half_open_probe());
    Py_END_CRITICAL_SECTION();
    return PyBool_FromLong(probe ? 1 : 0);
}

PyObject* breaker_permit_enter(PyBreakerPermit* self, PyObject* Py_UNUSED(ignored)) {
    return Py_NewRef(reinterpret_cast<PyObject*>(self));
}

PyObject* breaker_permit_exit(PyBreakerPermit* self, PyObject* args) {
    PyObject* exc_type = Py_None;
    PyObject* exc_val = Py_None;
    PyObject* exc_tb = Py_None;
    if (!PyArg_ParseTuple(args, "OOO:__exit__", &exc_type, &exc_val, &exc_tb)) {
        return nullptr;
    }
    const uint64_t now_ns = slc_monotonic_now_ns();
    Py_BEGIN_CRITICAL_SECTION(self);
    if (self->permit != nullptr && self->permit->allowed()) {
        if (exc_type == Py_None) {
            self->permit->record_success(now_ns);
        } else {
            self->permit->record_failure(now_ns);
        }
    }
    Py_END_CRITICAL_SECTION();
    Py_RETURN_FALSE;
}

PyGetSetDef breaker_permit_getset[] = {
    {"active", reinterpret_cast<getter>(breaker_permit_get_active), nullptr,
     "True if permit has not yet recorded an outcome or been released", nullptr},
    {"is_half_open_probe", reinterpret_cast<getter>(breaker_permit_get_is_probe), nullptr,
     "True if this permit was granted as a HalfOpen probe", nullptr},
    {nullptr, nullptr, nullptr, nullptr, nullptr}
};

PyMethodDef breaker_permit_methods[] = {
    {"record_success", SLC_CTRL_CFUNC(breaker_permit_record_success), METH_VARARGS | METH_KEYWORDS,
     "Record a successful request outcome"},
    {"record_failure", SLC_CTRL_CFUNC(breaker_permit_record_failure), METH_VARARGS | METH_KEYWORDS,
     "Record a failed request outcome"},
    {"record_success_with_duration", SLC_CTRL_CFUNC(breaker_permit_record_success_with_duration),
     METH_VARARGS | METH_KEYWORDS,
     "Record a successful request outcome with call duration_ns for slow-call tripping"},
    {"record_failure_with_duration", SLC_CTRL_CFUNC(breaker_permit_record_failure_with_duration),
     METH_VARARGS | METH_KEYWORDS,
     "Record a failed request outcome with call duration_ns for slow-call tripping"},
    {"release", SLC_CTRL_CFUNC(breaker_permit_release), METH_NOARGS,
     "Release permit neutrally without recording success or failure"},
    {"__enter__", SLC_CTRL_CFUNC(breaker_permit_enter), METH_NOARGS, "Enter context manager"},
    {"__exit__", SLC_CTRL_CFUNC(breaker_permit_exit), METH_VARARGS,
     "Record success if no exception, else record failure"},
    {nullptr, nullptr, 0, nullptr}
};

PyType_Slot breaker_permit_slots[] = {
    {Py_tp_doc, const_cast<char*>("RAII permit returned by CircuitBreaker.try_acquire()")},
    {Py_tp_dealloc, reinterpret_cast<void*>(breaker_permit_dealloc)},
    {Py_tp_traverse, reinterpret_cast<void*>(breaker_permit_traverse)},
    {Py_tp_clear, reinterpret_cast<void*>(breaker_permit_clear)},
    {Py_tp_getset, breaker_permit_getset},
    {Py_tp_methods, breaker_permit_methods},
    {0, nullptr}
};

PyType_Spec breaker_permit_spec = {
    "sluice._control_ext.BreakerPermit",
    sizeof(PyBreakerPermit),
    0,
    SLC_CTRL_BASE_TPFLAGS,
    breaker_permit_slots
};

int breaker_traverse(PyCircuitBreaker* self, visitproc visit, void* arg) {
    Py_VISIT(Py_TYPE(reinterpret_cast<PyObject*>(self)));
    return 0;
}

int breaker_clear(PyCircuitBreaker* Py_UNUSED(self)) {
    return 0;
}

void breaker_dealloc(PyCircuitBreaker* self) {
    PyObject_GC_UnTrack(self);
    auto* cb = self->impl.exchange(nullptr, std::memory_order_acq_rel);
    delete cb;
    PyTypeObject* tp = Py_TYPE(reinterpret_cast<PyObject*>(self));
    slc_ctrl_type_free(tp, reinterpret_cast<PyObject*>(self));
    Py_DECREF(tp);
}

PyObject* breaker_new(PyTypeObject* type, PyObject* Py_UNUSED(args), PyObject* Py_UNUSED(kwds)) {
    auto* self = reinterpret_cast<PyCircuitBreaker*>(slc_ctrl_type_alloc(type, 0));
    if (self != nullptr) {
        new (&self->impl) std::atomic<sluice::control::CircuitBreaker*>(nullptr);
    }
    return reinterpret_cast<PyObject*>(self);
}

int breaker_init(PyCircuitBreaker* self, PyObject* args, PyObject* kwds) {
    static char* kwlist[] = {
        const_cast<char*>("failure_threshold"),
        const_cast<char*>("open_duration_ms"),
        const_cast<char*>("half_open_max_probes"),
        const_cast<char*>("bucket_duration_ms"),
        const_cast<char*>("bucket_count"),
        const_cast<char*>("failure_rate_permille"),
        const_cast<char*>("half_open_success_threshold"),
        const_cast<char*>("slow_call_duration_ns"),
        const_cast<char*>("slow_call_rate_permille"),
        const_cast<char*>("half_open_warmup_probes"),
        nullptr
    };
    unsigned int failure_threshold = 5u;
    unsigned long long open_duration_ms = 10000ULL;
    unsigned int half_open_max_probes = 1u;
    unsigned long long bucket_duration_ms = 100ULL;
    unsigned int bucket_count = 10u;
    unsigned int failure_rate_permille = 500u;
    unsigned int half_open_success_threshold = 1u;
    unsigned long long slow_call_duration_ns = 0ULL;
    unsigned int slow_call_rate_permille = 0u;
    unsigned int half_open_warmup_probes = 0u;

    if (self->impl.load(std::memory_order_acquire) != nullptr) {
        PyErr_SetString(PyExc_RuntimeError, "CircuitBreaker is already initialized");
        return -1;
    }
    if (!PyArg_ParseTupleAndKeywords(
            args, kwds, "|IKIKIIIKII:CircuitBreaker", kwlist,
            &failure_threshold,
            &open_duration_ms,
            &half_open_max_probes,
            &bucket_duration_ms,
            &bucket_count,
            &failure_rate_permille,
            &half_open_success_threshold,
            &slow_call_duration_ns,
            &slow_call_rate_permille,
            &half_open_warmup_probes)) {
        return -1;
    }
    if (open_duration_ms == 0ULL || bucket_duration_ms == 0ULL ||
        open_duration_ms > UINT64_MAX / 1000000ULL ||
        bucket_duration_ms > UINT64_MAX / 1000000ULL) {
        PyErr_SetString(PyExc_ValueError, "open_duration_ms and bucket_duration_ms must be positive");
        return -1;
    }

    sluice::control::CircuitBreakerConfig cfg{};
    cfg.bucket_duration_ns = static_cast<uint64_t>(bucket_duration_ms) * 1000000ULL;
    cfg.bucket_count = bucket_count;
    cfg.min_requests = failure_threshold;
    cfg.failure_rate_permille = failure_rate_permille;
    cfg.open_duration_ns = static_cast<uint64_t>(open_duration_ms) * 1000000ULL;
    cfg.max_half_open_probes = half_open_max_probes;
    cfg.half_open_success_threshold = half_open_success_threshold;
    cfg.slow_call_duration_ns = static_cast<uint64_t>(slow_call_duration_ns);
    cfg.slow_call_rate_permille = slow_call_rate_permille;
    cfg.half_open_warmup_probes = half_open_warmup_probes;

    auto* cb = new (std::nothrow) sluice::control::CircuitBreaker();
    if (cb == nullptr) {
        PyErr_NoMemory();
        return -1;
    }
    if (!cb->init(cfg)) {
        delete cb;
        PyErr_SetString(PyExc_ValueError, "invalid CircuitBreaker configuration");
        return -1;
    }

    bool already = false;
    Py_BEGIN_CRITICAL_SECTION(self);
    if (self->impl.load(std::memory_order_relaxed) != nullptr) {
        already = true;
    } else {
        self->impl.store(cb, std::memory_order_release);
    }
    Py_END_CRITICAL_SECTION();

    if (already) {
        delete cb;
        PyErr_SetString(PyExc_RuntimeError, "CircuitBreaker is already initialized");
        return -1;
    }
    return 0;
}

PyObject* breaker_try_acquire(PyCircuitBreaker* self, PyObject* args, PyObject* kwds) {
    static char* kwlist[] = {const_cast<char*>("now_ns"), nullptr};
    PyObject* now_obj = Py_None;
    auto* cb = self->impl.load(std::memory_order_acquire);
    if (cb == nullptr) {
        PyErr_SetString(PyExc_RuntimeError, "CircuitBreaker is not initialized");
        return nullptr;
    }
    if (!PyArg_ParseTupleAndKeywords(args, kwds, "|O:try_acquire", kwlist, &now_obj)) {
        return nullptr;
    }
    uint64_t now_ns = 0u;
    if (parse_optional_now_ns(now_obj, &now_ns) < 0) {
        return nullptr;
    }

    sluice::control::BreakerPermit raw_permit;
    Py_BEGIN_ALLOW_THREADS
    raw_permit = cb->try_enter(now_ns);
    Py_END_ALLOW_THREADS

    if (!raw_permit.allowed()) {
        Py_RETURN_NONE;
    }

    ControlModState* st = state_from_obj(reinterpret_cast<PyObject*>(self));
    auto* py_permit = reinterpret_cast<PyBreakerPermit*>(
        slc_ctrl_type_alloc(st->breaker_permit_type, 0));
    if (py_permit == nullptr) {
        raw_permit.release_neutral();
        return nullptr;
    }
    auto* heap_permit = new (std::nothrow) sluice::control::BreakerPermit(std::move(raw_permit));
    if (heap_permit == nullptr) {
        raw_permit.release_neutral();
        Py_DECREF(py_permit);
        return PyErr_NoMemory();
    }
    py_permit->owner = reinterpret_cast<PyCircuitBreaker*>(
        Py_NewRef(reinterpret_cast<PyObject*>(self)));
    py_permit->permit = heap_permit;
    return reinterpret_cast<PyObject*>(py_permit);
}

const char* breaker_state_str(sluice::control::BreakerState s) noexcept {
    switch (s) {
        case sluice::control::BreakerState::closed:    return "closed";
        case sluice::control::BreakerState::open:      return "open";
        case sluice::control::BreakerState::half_open: return "half_open";
    }
    return "unknown";
}

PyObject* breaker_state(PyCircuitBreaker* self, PyObject* Py_UNUSED(ignored)) {
    auto* cb = self->impl.load(std::memory_order_acquire);
    if (cb == nullptr) {
        PyErr_SetString(PyExc_RuntimeError, "CircuitBreaker is not initialized");
        return nullptr;
    }
    return PyUnicode_FromString(breaker_state_str(cb->state()));
}

PyObject* breaker_force_open(PyCircuitBreaker* self, PyObject* args, PyObject* kwds) {
    static char* kwlist[] = {const_cast<char*>("now_ns"), nullptr};
    PyObject* now_obj = Py_None;
    auto* cb = self->impl.load(std::memory_order_acquire);
    if (cb == nullptr) {
        PyErr_SetString(PyExc_RuntimeError, "CircuitBreaker is not initialized");
        return nullptr;
    }
    if (!PyArg_ParseTupleAndKeywords(args, kwds, "|O:force_open", kwlist, &now_obj)) {
        return nullptr;
    }
    uint64_t now_ns = 0u;
    if (parse_optional_now_ns(now_obj, &now_ns) < 0) {
        return nullptr;
    }
    Py_BEGIN_ALLOW_THREADS
    cb->force_open(now_ns);
    Py_END_ALLOW_THREADS
    Py_RETURN_NONE;
}

PyObject* breaker_reset(PyCircuitBreaker* self, PyObject* Py_UNUSED(ignored)) {
    auto* cb = self->impl.load(std::memory_order_acquire);
    if (cb == nullptr) {
        PyErr_SetString(PyExc_RuntimeError, "CircuitBreaker is not initialized");
        return nullptr;
    }
    Py_BEGIN_ALLOW_THREADS
    cb->reset();
    Py_END_ALLOW_THREADS
    Py_RETURN_NONE;
}

PyObject* breaker_stats(PyCircuitBreaker* self, PyObject* Py_UNUSED(ignored)) {
    auto* cb = self->impl.load(std::memory_order_acquire);
    if (cb == nullptr) {
        PyErr_SetString(PyExc_RuntimeError, "CircuitBreaker is not initialized");
        return nullptr;
    }
    sluice::control::CircuitBreakerStats s{};
    Py_BEGIN_ALLOW_THREADS
    s = cb->stats();
    Py_END_ALLOW_THREADS

    PyObject* d = PyDict_New();
    if (d == nullptr) {
        return nullptr;
    }
    if (dict_set_u64(d, "state", static_cast<uint64_t>(s.state)) < 0 ||
        dict_set_u64(d, "half_open_inflight", s.half_open_inflight) < 0 ||
        dict_set_u64(d, "open_gen", s.open_gen) < 0 ||
        dict_set_u64(d, "transitions_to_open", s.transitions_to_open) < 0 ||
        dict_set_u64(d, "transitions_to_closed", s.transitions_to_closed) < 0 ||
        dict_set_u64(d, "rejected_open", s.rejected_open) < 0 ||
        dict_set_u64(d, "rejected_half_open_full", s.rejected_half_open_full) < 0 ||
        dict_set_u64(d, "probes_succeeded", s.probes_succeeded) < 0 ||
        dict_set_u64(d, "probes_failed", s.probes_failed) < 0 ||
        dict_set_u64(d, "probes_aborted", s.probes_aborted) < 0 ||
        dict_set_u64(d, "slow_calls_recorded", s.slow_calls_recorded) < 0 ||
        dict_set_u64(d, "slow_call_trips", s.slow_call_trips) < 0 ||
        dict_set_u64(d, "current_warmup_cap", s.current_warmup_cap) < 0) {
        Py_DECREF(d);
        return nullptr;
    }
    return d;
}

PyMethodDef breaker_methods[] = {
    {"try_acquire", SLC_CTRL_CFUNC(breaker_try_acquire), METH_VARARGS | METH_KEYWORDS,
     "Attempt entry -> BreakerPermit or None"},
    {"state", SLC_CTRL_CFUNC(breaker_state), METH_NOARGS,
     "Return current breaker state ('closed', 'open', or 'half_open')"},
    {"force_open", SLC_CTRL_CFUNC(breaker_force_open), METH_VARARGS | METH_KEYWORDS,
     "Manually trip breaker open"},
    {"reset", SLC_CTRL_CFUNC(breaker_reset), METH_NOARGS,
     "Reset breaker back to closed state"},
    {"stats", SLC_CTRL_CFUNC(breaker_stats), METH_NOARGS,
     "Return lock-free CircuitBreaker stats dict"},
    {nullptr, nullptr, 0, nullptr}
};

PyType_Slot breaker_slots[] = {
    {Py_tp_doc, const_cast<char*>("Lock-free 3-state CircuitBreaker (Closed / Open / HalfOpen)")},
    {Py_tp_new, reinterpret_cast<void*>(breaker_new)},
    {Py_tp_init, reinterpret_cast<void*>(breaker_init)},
    {Py_tp_dealloc, reinterpret_cast<void*>(breaker_dealloc)},
    {Py_tp_traverse, reinterpret_cast<void*>(breaker_traverse)},
    {Py_tp_clear, reinterpret_cast<void*>(breaker_clear)},
    {Py_tp_methods, breaker_methods},
    {0, nullptr}
};

PyType_Spec breaker_spec = {
    "sluice._control_ext.CircuitBreaker",
    sizeof(PyCircuitBreaker),
    0,
    SLC_CTRL_BASE_TPFLAGS,
    breaker_slots
};

/* ==========================================================================
 * 3. RetryBudget
 * ========================================================================== */
struct PyRetryBudget {
    PyObject_HEAD
    std::atomic<sluice::control::RetryBudget*> impl;
};

int retry_traverse(PyRetryBudget* self, visitproc visit, void* arg) {
    Py_VISIT(Py_TYPE(reinterpret_cast<PyObject*>(self)));
    return 0;
}

int retry_clear(PyRetryBudget* Py_UNUSED(self)) {
    return 0;
}

void retry_dealloc(PyRetryBudget* self) {
    PyObject_GC_UnTrack(self);
    auto* rb = self->impl.exchange(nullptr, std::memory_order_acq_rel);
    delete rb;
    PyTypeObject* tp = Py_TYPE(reinterpret_cast<PyObject*>(self));
    slc_ctrl_type_free(tp, reinterpret_cast<PyObject*>(self));
    Py_DECREF(tp);
}

PyObject* retry_new(PyTypeObject* type, PyObject* Py_UNUSED(args), PyObject* Py_UNUSED(kwds)) {
    auto* self = reinterpret_cast<PyRetryBudget*>(slc_ctrl_type_alloc(type, 0));
    if (self != nullptr) {
        new (&self->impl) std::atomic<sluice::control::RetryBudget*>(nullptr);
    }
    return reinterpret_cast<PyObject*>(self);
}

int retry_init(PyRetryBudget* self, PyObject* args, PyObject* kwds) {
    static char* kwlist[] = {
        const_cast<char*>("min_retries_per_sec"),
        const_cast<char*>("retry_ratio"),
        const_cast<char*>("window_ms"),
        const_cast<char*>("max_tokens"),
        const_cast<char*>("initial_tokens"),
        nullptr
    };
    double min_retries_per_sec = 10.0;
    double retry_ratio = 0.2;
    unsigned long long window_ms = 10000ULL;
    PyObject* max_tokens_obj = Py_None;
    unsigned long long initial_tokens = 0ULL;

    if (self->impl.load(std::memory_order_acquire) != nullptr) {
        PyErr_SetString(PyExc_RuntimeError, "RetryBudget is already initialized");
        return -1;
    }
    if (!PyArg_ParseTupleAndKeywords(
            args, kwds, "|ddKOK:RetryBudget", kwlist,
            &min_retries_per_sec, &retry_ratio, &window_ms,
            &max_tokens_obj, &initial_tokens)) {
        return -1;
    }
    if (!std::isfinite(min_retries_per_sec) || min_retries_per_sec < 0.0 ||
        !std::isfinite(retry_ratio) || retry_ratio <= 0.0 || retry_ratio > 1.0 ||
        window_ms == 0ULL) {
        PyErr_SetString(PyExc_ValueError,
                        "min_retries_per_sec >= 0, 0 < retry_ratio <= 1, window_ms > 0 required");
        return -1;
    }

    const uint64_t deposit = 1000ULL;
    uint64_t cost = 0u;
    if (!safe_round_to_u64(1000.0 / retry_ratio, &cost) || cost > (UINT64_MAX / 100ULL)) {
        PyErr_SetString(PyExc_OverflowError, "retry_ratio is too small (cost_per_retry overflows uint64)");
        return -1;
    }
    if (cost == 0u) {
        cost = 1u;
    }
    uint64_t max_tokens = cost * 100ULL;
    if (max_tokens_obj != Py_None) {
        const unsigned long long mt = PyLong_AsUnsignedLongLong(max_tokens_obj);
        if (mt == static_cast<unsigned long long>(-1) && PyErr_Occurred()) {
            return -1;
        }
        max_tokens = static_cast<uint64_t>(mt);
    }
    if (max_tokens < cost) {
        max_tokens = cost;
    }

    sluice::control::RetryBudgetConfig cfg{};
    cfg.deposit_per_request = deposit;
    cfg.cost_per_retry = cost;
    cfg.max_tokens = max_tokens;
    cfg.initial_tokens = static_cast<uint64_t>(initial_tokens);
    if (min_retries_per_sec > 0.0) {
        uint64_t floor_rate = 0u;
        if (!safe_round_to_u64(min_retries_per_sec, &floor_rate)) {
            PyErr_SetString(PyExc_OverflowError, "min_retries_per_sec exceeds uint64 range");
            return -1;
        }
        cfg.min_retries_per_period = (floor_rate > 0u) ? floor_rate : 1u;
        cfg.min_retries_period_ns = 1000000000ULL;
        cfg.min_retries_burst = (cfg.min_retries_per_period >= 5u)
                                    ? (cfg.min_retries_per_period / 5u)
                                    : 1u;
    } else {
        cfg.min_retries_per_period = 0u;
    }

    auto* rb = new (std::nothrow) sluice::control::RetryBudget();
    if (rb == nullptr) {
        PyErr_NoMemory();
        return -1;
    }
    if (!rb->init(cfg)) {
        delete rb;
        PyErr_SetString(PyExc_ValueError, "invalid RetryBudget configuration");
        return -1;
    }

    bool already = false;
    Py_BEGIN_CRITICAL_SECTION(self);
    if (self->impl.load(std::memory_order_relaxed) != nullptr) {
        already = true;
    } else {
        self->impl.store(rb, std::memory_order_release);
    }
    Py_END_CRITICAL_SECTION();

    if (already) {
        delete rb;
        PyErr_SetString(PyExc_RuntimeError, "RetryBudget is already initialized");
        return -1;
    }
    return 0;
}

PyObject* retry_record_request(PyRetryBudget* self, PyObject* args, PyObject* kwds) {
    static char* kwlist[] = {const_cast<char*>("now_ns"), nullptr};
    PyObject* now_obj = Py_None;
    auto* rb = self->impl.load(std::memory_order_acquire);
    if (rb == nullptr) {
        PyErr_SetString(PyExc_RuntimeError, "RetryBudget is not initialized");
        return nullptr;
    }
    if (!PyArg_ParseTupleAndKeywords(args, kwds, "|O:record_request", kwlist, &now_obj)) {
        return nullptr;
    }
    Py_BEGIN_ALLOW_THREADS
    rb->deposit_request();
    Py_END_ALLOW_THREADS
    Py_RETURN_NONE;
}

PyObject* retry_try_acquire_retry(PyRetryBudget* self, PyObject* args, PyObject* kwds) {
    static char* kwlist[] = {const_cast<char*>("now_ns"), nullptr};
    PyObject* now_obj = Py_None;
    auto* rb = self->impl.load(std::memory_order_acquire);
    if (rb == nullptr) {
        PyErr_SetString(PyExc_RuntimeError, "RetryBudget is not initialized");
        return nullptr;
    }
    if (!PyArg_ParseTupleAndKeywords(args, kwds, "|O:try_acquire_retry", kwlist, &now_obj)) {
        return nullptr;
    }
    uint64_t now_ns = 0u;
    if (parse_optional_now_ns(now_obj, &now_ns) < 0) {
        return nullptr;
    }
    bool ok = false;
    Py_BEGIN_ALLOW_THREADS
    ok = rb->try_consume_retry(now_ns);
    Py_END_ALLOW_THREADS
    return PyBool_FromLong(ok ? 1 : 0);
}

PyObject* retry_reset(PyRetryBudget* self, PyObject* Py_UNUSED(ignored)) {
    auto* rb = self->impl.load(std::memory_order_acquire);
    if (rb == nullptr) {
        PyErr_SetString(PyExc_RuntimeError, "RetryBudget is not initialized");
        return nullptr;
    }
    Py_BEGIN_ALLOW_THREADS
    rb->reset();
    Py_END_ALLOW_THREADS
    Py_RETURN_NONE;
}

PyObject* retry_stats(PyRetryBudget* self, PyObject* Py_UNUSED(ignored)) {
    auto* rb = self->impl.load(std::memory_order_acquire);
    if (rb == nullptr) {
        PyErr_SetString(PyExc_RuntimeError, "RetryBudget is not initialized");
        return nullptr;
    }
    sluice::control::RetryBudgetStats s{};
    Py_BEGIN_ALLOW_THREADS
    s = rb->stats();
    Py_END_ALLOW_THREADS

    PyObject* d = PyDict_New();
    if (d == nullptr) {
        return nullptr;
    }
    if (dict_set_u64(d, "tokens", s.tokens) < 0 ||
        dict_set_u64(d, "deposits", s.deposits) < 0 ||
        dict_set_u64(d, "retries_allowed_budget", s.retries_allowed_budget) < 0 ||
        dict_set_u64(d, "retries_allowed_floor", s.retries_allowed_floor) < 0 ||
        dict_set_u64(d, "retries_rejected", s.retries_rejected) < 0) {
        Py_DECREF(d);
        return nullptr;
    }
    return d;
}

PyMethodDef retry_methods[] = {
    {"record_request", SLC_CTRL_CFUNC(retry_record_request), METH_VARARGS | METH_KEYWORDS,
     "Credit normal request tokens into the retry budget"},
    {"try_acquire_retry", SLC_CTRL_CFUNC(retry_try_acquire_retry), METH_VARARGS | METH_KEYWORDS,
     "Consume retry tokens (or GCRA low-QPS floor) -> bool"},
    {"reset", SLC_CTRL_CFUNC(retry_reset), METH_NOARGS, "Reset retry budget counters"},
    {"stats", SLC_CTRL_CFUNC(retry_stats), METH_NOARGS, "Return lock-free RetryBudget stats dict"},
    {nullptr, nullptr, 0, nullptr}
};

PyType_Slot retry_slots[] = {
    {Py_tp_doc, const_cast<char*>("Lock-free token-bank RetryBudget with GCRA floor")},
    {Py_tp_new, reinterpret_cast<void*>(retry_new)},
    {Py_tp_init, reinterpret_cast<void*>(retry_init)},
    {Py_tp_dealloc, reinterpret_cast<void*>(retry_dealloc)},
    {Py_tp_traverse, reinterpret_cast<void*>(retry_traverse)},
    {Py_tp_clear, reinterpret_cast<void*>(retry_clear)},
    {Py_tp_methods, retry_methods},
    {0, nullptr}
};

PyType_Spec retry_budget_spec = {
    "sluice._control_ext.RetryBudget",
    sizeof(PyRetryBudget),
    0,
    SLC_CTRL_BASE_TPFLAGS,
    retry_slots
};

/* ==========================================================================
 * 4. AimdPolicy & GradientPolicy
 * ========================================================================== */
struct AimdState {
    std::mutex mu;
    sluice::control::AimdPolicy policy;
    uint64_t current_limit = 16u;
    uint64_t initial_limit = 16u;
    uint64_t min_limit = 1u;
    uint64_t max_limit = 1024u;
};

struct PyAimdPolicy {
    PyObject_HEAD
    std::atomic<AimdState*> state;
};

int aimd_traverse(PyAimdPolicy* self, visitproc visit, void* arg) {
    Py_VISIT(Py_TYPE(reinterpret_cast<PyObject*>(self)));
    return 0;
}

int aimd_clear(PyAimdPolicy* Py_UNUSED(self)) {
    return 0;
}

void aimd_dealloc(PyAimdPolicy* self) {
    PyObject_GC_UnTrack(self);
    auto* st = self->state.exchange(nullptr, std::memory_order_acq_rel);
    delete st;
    PyTypeObject* tp = Py_TYPE(reinterpret_cast<PyObject*>(self));
    slc_ctrl_type_free(tp, reinterpret_cast<PyObject*>(self));
    Py_DECREF(tp);
}

PyObject* aimd_new(PyTypeObject* type, PyObject* Py_UNUSED(args), PyObject* Py_UNUSED(kwds)) {
    auto* self = reinterpret_cast<PyAimdPolicy*>(slc_ctrl_type_alloc(type, 0));
    if (self != nullptr) {
        new (&self->state) std::atomic<AimdState*>(nullptr);
    }
    return reinterpret_cast<PyObject*>(self);
}

int aimd_init(PyAimdPolicy* self, PyObject* args, PyObject* kwds) {
    static char* kwlist[] = {
        const_cast<char*>("initial_limit"),
        const_cast<char*>("min_limit"),
        const_cast<char*>("max_limit"),
        const_cast<char*>("target_latency_us"),
        const_cast<char*>("step_up"),
        const_cast<char*>("backoff_ratio"),
        const_cast<char*>("min_utilization"),
        nullptr
    };
    unsigned long long initial_limit = 16ULL;
    unsigned long long min_limit = 1ULL;
    unsigned long long max_limit = 1024ULL;
    double target_latency_us = 5000.0;
    unsigned long long step_up = 1ULL;
    double backoff_ratio = 0.9;
    double min_utilization = 0.0;

    if (self->state.load(std::memory_order_acquire) != nullptr) {
        PyErr_SetString(PyExc_RuntimeError, "AimdPolicy is already initialized");
        return -1;
    }
    if (!PyArg_ParseTupleAndKeywords(
            args, kwds, "|KKKdKdd:AimdPolicy", kwlist,
            &initial_limit, &min_limit, &max_limit,
            &target_latency_us, &step_up, &backoff_ratio, &min_utilization)) {
        return -1;
    }
    if (min_limit == 0ULL || max_limit < min_limit ||
        !std::isfinite(backoff_ratio) || backoff_ratio <= 0.0 || backoff_ratio >= 1.0) {
        PyErr_SetString(PyExc_ValueError, "invalid AimdPolicy bounds or backoff_ratio");
        return -1;
    }

    sluice::control::AimdConfig cfg{};
    cfg.target_latency_us = target_latency_us;
    cfg.min_utilization = min_utilization;
    cfg.min_samples = 1u;
    cfg.step_up = static_cast<uint64_t>(step_up);
    cfg.backoff_den = 1000u;
    uint64_t bnum = 0u;
    (void)safe_round_to_u64(backoff_ratio * 1000.0, &bnum);
    cfg.backoff_num = bnum;
    if (cfg.backoff_num == 0u) cfg.backoff_num = 1u;
    if (cfg.backoff_num >= cfg.backoff_den) cfg.backoff_num = cfg.backoff_den - 1u;

    auto* st = new (std::nothrow) AimdState();
    if (st == nullptr) {
        PyErr_NoMemory();
        return -1;
    }
    if (!st->policy.init(cfg)) {
        delete st;
        PyErr_SetString(PyExc_ValueError, "invalid AimdPolicy configuration");
        return -1;
    }
    st->min_limit = static_cast<uint64_t>(min_limit);
    st->max_limit = static_cast<uint64_t>(max_limit);
    st->initial_limit = sluice::control::detail::clamp_u64(
        static_cast<uint64_t>(initial_limit), st->min_limit, st->max_limit);
    st->current_limit = st->initial_limit;

    bool already = false;
    Py_BEGIN_CRITICAL_SECTION(self);
    if (self->state.load(std::memory_order_relaxed) != nullptr) {
        already = true;
    } else {
        self->state.store(st, std::memory_order_release);
    }
    Py_END_CRITICAL_SECTION();

    if (already) {
        delete st;
        PyErr_SetString(PyExc_RuntimeError, "AimdPolicy is already initialized");
        return -1;
    }
    return 0;
}

PyObject* aimd_on_sample(PyAimdPolicy* self, PyObject* args, PyObject* kwds) {
    static char* kwlist[] = {
        const_cast<char*>("rtt_ns"),
        const_cast<char*>("inflight"),
        const_cast<char*>("dropped"),
        nullptr
    };
    unsigned long long rtt_ns = 0ULL;
    unsigned long long inflight = 0ULL;
    int dropped = 0;

    auto* st = self->state.load(std::memory_order_acquire);
    if (st == nullptr) {
        PyErr_SetString(PyExc_RuntimeError, "AimdPolicy is not initialized");
        return nullptr;
    }
    if (!PyArg_ParseTupleAndKeywords(args, kwds, "KK|p:on_sample", kwlist,
                                     &rtt_ns, &inflight, &dropped)) {
        return nullptr;
    }

    uint64_t updated = 0u;
    Py_BEGIN_ALLOW_THREADS
    std::lock_guard<std::mutex> lk(st->mu);
    sluice::control::PolicySample ps{};
    ps.observed_latency_us = static_cast<double>(rtt_ns) / 1000.0;
    ps.sample_count = 1u;
    ps.utilization = (st->current_limit > 0u)
                         ? (static_cast<double>(inflight) /
                            static_cast<double>(st->current_limit))
                         : 0.0;
    ps.delta_overloaded = dropped ? 1u : 0u;
    ps.delta_deadline_expired = 0u;
    ps.current_limit = st->current_limit;
    ps.min_limit = st->min_limit;
    ps.max_limit = st->max_limit;
    updated = st->policy.compute(ps);
    st->current_limit = updated;
    Py_END_ALLOW_THREADS

    return PyLong_FromUnsignedLongLong(static_cast<unsigned long long>(updated));
}

PyObject* aimd_limit(PyAimdPolicy* self, PyObject* Py_UNUSED(ignored)) {
    auto* st = self->state.load(std::memory_order_acquire);
    if (st == nullptr) {
        PyErr_SetString(PyExc_RuntimeError, "AimdPolicy is not initialized");
        return nullptr;
    }
    uint64_t lim = 0u;
    Py_BEGIN_ALLOW_THREADS
    std::lock_guard<std::mutex> lk(st->mu);
    lim = st->current_limit;
    Py_END_ALLOW_THREADS
    return PyLong_FromUnsignedLongLong(static_cast<unsigned long long>(lim));
}

PyObject* aimd_reset(PyAimdPolicy* self, PyObject* args, PyObject* kwds) {
    static char* kwlist[] = {const_cast<char*>("limit"), nullptr};
    PyObject* lim_obj = Py_None;
    auto* st = self->state.load(std::memory_order_acquire);
    if (st == nullptr) {
        PyErr_SetString(PyExc_RuntimeError, "AimdPolicy is not initialized");
        return nullptr;
    }
    if (!PyArg_ParseTupleAndKeywords(args, kwds, "|O:reset", kwlist, &lim_obj)) {
        return nullptr;
    }
    bool has_lim = false;
    uint64_t new_lim = 0u;
    if (lim_obj != Py_None) {
        const unsigned long long v = PyLong_AsUnsignedLongLong(lim_obj);
        if (v == static_cast<unsigned long long>(-1) && PyErr_Occurred()) {
            return nullptr;
        }
        has_lim = true;
        new_lim = static_cast<uint64_t>(v);
    }
    Py_BEGIN_ALLOW_THREADS
    std::lock_guard<std::mutex> lk(st->mu);
    st->policy.reset();
    st->current_limit = has_lim
        ? sluice::control::detail::clamp_u64(new_lim, st->min_limit, st->max_limit)
        : st->initial_limit;
    Py_END_ALLOW_THREADS
    Py_RETURN_NONE;
}

PyMethodDef aimd_methods[] = {
    {"on_sample", SLC_CTRL_CFUNC(aimd_on_sample), METH_VARARGS | METH_KEYWORDS,
     "Update limit from (rtt_ns, inflight, dropped=False) -> new_limit"},
    {"limit", SLC_CTRL_CFUNC(aimd_limit), METH_NOARGS, "Return current concurrency limit"},
    {"reset", SLC_CTRL_CFUNC(aimd_reset), METH_VARARGS | METH_KEYWORDS, "Reset policy state"},
    {nullptr, nullptr, 0, nullptr}
};

PyType_Slot aimd_slots[] = {
    {Py_tp_doc, const_cast<char*>("AIMD adaptive concurrency policy")},
    {Py_tp_new, reinterpret_cast<void*>(aimd_new)},
    {Py_tp_init, reinterpret_cast<void*>(aimd_init)},
    {Py_tp_dealloc, reinterpret_cast<void*>(aimd_dealloc)},
    {Py_tp_traverse, reinterpret_cast<void*>(aimd_traverse)},
    {Py_tp_clear, reinterpret_cast<void*>(aimd_clear)},
    {Py_tp_methods, aimd_methods},
    {0, nullptr}
};

PyType_Spec aimd_spec = {
    "sluice._control_ext.AimdPolicy",
    sizeof(PyAimdPolicy),
    0,
    SLC_CTRL_BASE_TPFLAGS,
    aimd_slots
};

struct GradientState {
    std::mutex mu;
    sluice::control::GradientPolicy policy;
    uint64_t current_limit = 16u;
    uint64_t initial_limit = 16u;
    uint64_t min_limit = 1u;
    uint64_t max_limit = 1024u;
};

struct PyGradientPolicy {
    PyObject_HEAD
    std::atomic<GradientState*> state;
};

int grad_traverse(PyGradientPolicy* self, visitproc visit, void* arg) {
    Py_VISIT(Py_TYPE(reinterpret_cast<PyObject*>(self)));
    return 0;
}

int grad_clear(PyGradientPolicy* Py_UNUSED(self)) {
    return 0;
}

void grad_dealloc(PyGradientPolicy* self) {
    PyObject_GC_UnTrack(self);
    auto* st = self->state.exchange(nullptr, std::memory_order_acq_rel);
    delete st;
    PyTypeObject* tp = Py_TYPE(reinterpret_cast<PyObject*>(self));
    slc_ctrl_type_free(tp, reinterpret_cast<PyObject*>(self));
    Py_DECREF(tp);
}

PyObject* grad_new(PyTypeObject* type, PyObject* Py_UNUSED(args), PyObject* Py_UNUSED(kwds)) {
    auto* self = reinterpret_cast<PyGradientPolicy*>(slc_ctrl_type_alloc(type, 0));
    if (self != nullptr) {
        new (&self->state) std::atomic<GradientState*>(nullptr);
    }
    return reinterpret_cast<PyObject*>(self);
}

int grad_init(PyGradientPolicy* self, PyObject* args, PyObject* kwds) {
    static char* kwlist[] = {
        const_cast<char*>("initial_limit"),
        const_cast<char*>("min_limit"),
        const_cast<char*>("max_limit"),
        const_cast<char*>("smoothing"),
        const_cast<char*>("tolerance"),
        const_cast<char*>("min_gradient"),
        const_cast<char*>("queue_headroom_scale"),
        nullptr
    };
    unsigned long long initial_limit = 16ULL;
    unsigned long long min_limit = 1ULL;
    unsigned long long max_limit = 1024ULL;
    double smoothing = 0.2;
    double tolerance = 1.0;
    double min_gradient = 0.5;
    double queue_headroom_scale = 1.0;

    if (self->state.load(std::memory_order_acquire) != nullptr) {
        PyErr_SetString(PyExc_RuntimeError, "GradientPolicy is already initialized");
        return -1;
    }
    if (!PyArg_ParseTupleAndKeywords(
            args, kwds, "|KKKdddd:GradientPolicy", kwlist,
            &initial_limit, &min_limit, &max_limit,
            &smoothing, &tolerance, &min_gradient, &queue_headroom_scale)) {
        return -1;
    }
    if (min_limit == 0ULL || max_limit < min_limit) {
        PyErr_SetString(PyExc_ValueError, "min_limit >= 1 and max_limit >= min_limit required");
        return -1;
    }

    sluice::control::GradientConfig cfg{};
    cfg.smoothing = smoothing;
    cfg.tolerance = tolerance;
    cfg.min_gradient = min_gradient;
    cfg.queue_headroom_scale = queue_headroom_scale;
    cfg.min_samples = 1u;

    auto* st = new (std::nothrow) GradientState();
    if (st == nullptr) {
        PyErr_NoMemory();
        return -1;
    }
    if (!st->policy.init(cfg)) {
        delete st;
        PyErr_SetString(PyExc_ValueError, "invalid GradientPolicy configuration");
        return -1;
    }
    st->min_limit = static_cast<uint64_t>(min_limit);
    st->max_limit = static_cast<uint64_t>(max_limit);
    st->initial_limit = sluice::control::detail::clamp_u64(
        static_cast<uint64_t>(initial_limit), st->min_limit, st->max_limit);
    st->current_limit = st->initial_limit;

    bool already = false;
    Py_BEGIN_CRITICAL_SECTION(self);
    if (self->state.load(std::memory_order_relaxed) != nullptr) {
        already = true;
    } else {
        self->state.store(st, std::memory_order_release);
    }
    Py_END_CRITICAL_SECTION();

    if (already) {
        delete st;
        PyErr_SetString(PyExc_RuntimeError, "GradientPolicy is already initialized");
        return -1;
    }
    return 0;
}

PyObject* grad_on_sample(PyGradientPolicy* self, PyObject* args, PyObject* kwds) {
    static char* kwlist[] = {
        const_cast<char*>("rtt_ns"),
        const_cast<char*>("inflight"),
        const_cast<char*>("dropped"),
        nullptr
    };
    unsigned long long rtt_ns = 0ULL;
    unsigned long long inflight = 0ULL;
    int dropped = 0;

    auto* st = self->state.load(std::memory_order_acquire);
    if (st == nullptr) {
        PyErr_SetString(PyExc_RuntimeError, "GradientPolicy is not initialized");
        return nullptr;
    }
    if (!PyArg_ParseTupleAndKeywords(args, kwds, "KK|p:on_sample", kwlist,
                                     &rtt_ns, &inflight, &dropped)) {
        return nullptr;
    }

    uint64_t updated = 0u;
    Py_BEGIN_ALLOW_THREADS
    std::lock_guard<std::mutex> lk(st->mu);
    sluice::control::PolicySample ps{};
    ps.observed_latency_us = static_cast<double>(rtt_ns) / 1000.0;
    ps.sample_count = 1u;
    ps.utilization = (st->current_limit > 0u)
                         ? (static_cast<double>(inflight) /
                            static_cast<double>(st->current_limit))
                         : 0.0;
    ps.delta_overloaded = dropped ? 1u : 0u;
    ps.delta_deadline_expired = 0u;
    ps.current_limit = st->current_limit;
    ps.min_limit = st->min_limit;
    ps.max_limit = st->max_limit;
    updated = st->policy.compute(ps);
    st->current_limit = updated;
    Py_END_ALLOW_THREADS

    return PyLong_FromUnsignedLongLong(static_cast<unsigned long long>(updated));
}

PyObject* grad_limit(PyGradientPolicy* self, PyObject* Py_UNUSED(ignored)) {
    auto* st = self->state.load(std::memory_order_acquire);
    if (st == nullptr) {
        PyErr_SetString(PyExc_RuntimeError, "GradientPolicy is not initialized");
        return nullptr;
    }
    uint64_t lim = 0u;
    Py_BEGIN_ALLOW_THREADS
    std::lock_guard<std::mutex> lk(st->mu);
    lim = st->current_limit;
    Py_END_ALLOW_THREADS
    return PyLong_FromUnsignedLongLong(static_cast<unsigned long long>(lim));
}

PyObject* grad_reset(PyGradientPolicy* self, PyObject* args, PyObject* kwds) {
    static char* kwlist[] = {const_cast<char*>("limit"), nullptr};
    PyObject* lim_obj = Py_None;
    auto* st = self->state.load(std::memory_order_acquire);
    if (st == nullptr) {
        PyErr_SetString(PyExc_RuntimeError, "GradientPolicy is not initialized");
        return nullptr;
    }
    if (!PyArg_ParseTupleAndKeywords(args, kwds, "|O:reset", kwlist, &lim_obj)) {
        return nullptr;
    }
    bool has_lim = false;
    uint64_t new_lim = 0u;
    if (lim_obj != Py_None) {
        const unsigned long long v = PyLong_AsUnsignedLongLong(lim_obj);
        if (v == static_cast<unsigned long long>(-1) && PyErr_Occurred()) {
            return nullptr;
        }
        has_lim = true;
        new_lim = static_cast<uint64_t>(v);
    }
    Py_BEGIN_ALLOW_THREADS
    std::lock_guard<std::mutex> lk(st->mu);
    st->policy.reset();
    st->current_limit = has_lim
        ? sluice::control::detail::clamp_u64(new_lim, st->min_limit, st->max_limit)
        : st->initial_limit;
    Py_END_ALLOW_THREADS
    Py_RETURN_NONE;
}

PyMethodDef grad_methods[] = {
    {"on_sample", SLC_CTRL_CFUNC(grad_on_sample), METH_VARARGS | METH_KEYWORDS,
     "Update limit from (rtt_ns, inflight, dropped=False) -> new_limit"},
    {"limit", SLC_CTRL_CFUNC(grad_limit), METH_NOARGS, "Return current concurrency limit"},
    {"reset", SLC_CTRL_CFUNC(grad_reset), METH_VARARGS | METH_KEYWORDS, "Reset policy state"},
    {nullptr, nullptr, 0, nullptr}
};

PyType_Slot grad_slots[] = {
    {Py_tp_doc, const_cast<char*>("Vegas/Gradient2 adaptive concurrency policy")},
    {Py_tp_new, reinterpret_cast<void*>(grad_new)},
    {Py_tp_init, reinterpret_cast<void*>(grad_init)},
    {Py_tp_dealloc, reinterpret_cast<void*>(grad_dealloc)},
    {Py_tp_traverse, reinterpret_cast<void*>(grad_traverse)},
    {Py_tp_clear, reinterpret_cast<void*>(grad_clear)},
    {Py_tp_methods, grad_methods},
    {0, nullptr}
};

PyType_Spec gradient_spec = {
    "sluice._control_ext.GradientPolicy",
    sizeof(PyGradientPolicy),
    0,
    SLC_CTRL_BASE_TPFLAGS,
    grad_slots
};

/* ==========================================================================
 * 5. AdaptiveConcurrency (Python-friendly facade combining policy + atomics)
 * ========================================================================== */
struct AdaptiveState {
    std::mutex mu;
    bool use_gradient = false;
    sluice::control::AimdPolicy aimd;
    sluice::control::GradientPolicy gradient;
    uint64_t min_limit = 1u;
    uint64_t max_limit = 1024u;
    std::atomic<uint64_t> limit{16u};
    std::atomic<uint64_t> inflight{0u};
    std::atomic<uint64_t> accepted{0u};
    std::atomic<uint64_t> rejected{0u};
    std::atomic<uint64_t> samples{0u};

    uint64_t update_policy(uint64_t rtt_ns, uint64_t cur_inflight, bool dropped) noexcept {
        std::lock_guard<std::mutex> lk(mu);
        const uint64_t cur_lim = limit.load(std::memory_order_relaxed);
        sluice::control::PolicySample ps{};
        ps.observed_latency_us = static_cast<double>(rtt_ns) / 1000.0;
        ps.sample_count = 1u;
        ps.utilization = (cur_lim > 0u)
                             ? (static_cast<double>(cur_inflight) / static_cast<double>(cur_lim))
                             : 0.0;
        ps.delta_overloaded = dropped ? 1u : 0u;
        ps.delta_deadline_expired = 0u;
        ps.current_limit = cur_lim;
        ps.min_limit = min_limit;
        ps.max_limit = max_limit;
        const uint64_t next_lim = use_gradient ? gradient.compute(ps) : aimd.compute(ps);
        limit.store(next_lim, std::memory_order_release);
        samples.fetch_add(1u, std::memory_order_relaxed);
        return next_lim;
    }
};

struct PyAdaptiveConcurrency {
    PyObject_HEAD
    std::atomic<AdaptiveState*> state;
};

int adapt_traverse(PyAdaptiveConcurrency* self, visitproc visit, void* arg) {
    Py_VISIT(Py_TYPE(reinterpret_cast<PyObject*>(self)));
    return 0;
}

int adapt_clear(PyAdaptiveConcurrency* Py_UNUSED(self)) {
    return 0;
}

void adapt_dealloc(PyAdaptiveConcurrency* self) {
    PyObject_GC_UnTrack(self);
    auto* st = self->state.exchange(nullptr, std::memory_order_acq_rel);
    delete st;
    PyTypeObject* tp = Py_TYPE(reinterpret_cast<PyObject*>(self));
    slc_ctrl_type_free(tp, reinterpret_cast<PyObject*>(self));
    Py_DECREF(tp);
}

PyObject* adapt_new(PyTypeObject* type, PyObject* Py_UNUSED(args), PyObject* Py_UNUSED(kwds)) {
    auto* self = reinterpret_cast<PyAdaptiveConcurrency*>(slc_ctrl_type_alloc(type, 0));
    if (self != nullptr) {
        new (&self->state) std::atomic<AdaptiveState*>(nullptr);
    }
    return reinterpret_cast<PyObject*>(self);
}

int adapt_init(PyAdaptiveConcurrency* self, PyObject* args, PyObject* kwds) {
    static char* kwlist[] = {
        const_cast<char*>("mode"),
        const_cast<char*>("initial_limit"),
        const_cast<char*>("min_limit"),
        const_cast<char*>("max_limit"),
        const_cast<char*>("target_latency_us"),
        nullptr
    };
    const char* mode = "aimd";
    unsigned long long initial_limit = 16ULL;
    unsigned long long min_limit = 1ULL;
    unsigned long long max_limit = 1024ULL;
    double target_latency_us = 5000.0;

    if (self->state.load(std::memory_order_acquire) != nullptr) {
        PyErr_SetString(PyExc_RuntimeError, "AdaptiveConcurrency is already initialized");
        return -1;
    }
    if (!PyArg_ParseTupleAndKeywords(
            args, kwds, "|sKKKd:AdaptiveConcurrency", kwlist,
            &mode, &initial_limit, &min_limit, &max_limit, &target_latency_us)) {
        return -1;
    }
    if (min_limit == 0ULL || max_limit < min_limit) {
        PyErr_SetString(PyExc_ValueError, "min_limit >= 1 and max_limit >= min_limit required");
        return -1;
    }
    bool use_gradient = false;
    if (std::strcmp(mode, "aimd") == 0) {
        use_gradient = false;
    } else if (std::strcmp(mode, "gradient") == 0) {
        use_gradient = true;
    } else {
        PyErr_SetString(PyExc_ValueError, "mode must be 'aimd' or 'gradient'");
        return -1;
    }

    auto* st = new (std::nothrow) AdaptiveState();
    if (st == nullptr) {
        PyErr_NoMemory();
        return -1;
    }
    st->use_gradient = use_gradient;
    st->min_limit = static_cast<uint64_t>(min_limit);
    st->max_limit = static_cast<uint64_t>(max_limit);

    if (use_gradient) {
        sluice::control::GradientConfig gcfg{};
        gcfg.min_samples = 1u;
        if (!st->gradient.init(gcfg)) {
            delete st;
            PyErr_SetString(PyExc_ValueError, "invalid gradient configuration");
            return -1;
        }
    } else {
        sluice::control::AimdConfig acfg{};
        acfg.target_latency_us = target_latency_us;
        acfg.min_utilization = 0.0;
        acfg.min_samples = 1u;
        if (!st->aimd.init(acfg)) {
            delete st;
            PyErr_SetString(PyExc_ValueError, "invalid aimd configuration");
            return -1;
        }
    }
    const uint64_t init_clamped = sluice::control::detail::clamp_u64(
        static_cast<uint64_t>(initial_limit), st->min_limit, st->max_limit);
    st->limit.store(init_clamped, std::memory_order_release);

    bool already = false;
    Py_BEGIN_CRITICAL_SECTION(self);
    if (self->state.load(std::memory_order_relaxed) != nullptr) {
        already = true;
    } else {
        self->state.store(st, std::memory_order_release);
    }
    Py_END_CRITICAL_SECTION();

    if (already) {
        delete st;
        PyErr_SetString(PyExc_RuntimeError, "AdaptiveConcurrency is already initialized");
        return -1;
    }
    return 0;
}

PyObject* adapt_try_acquire(PyAdaptiveConcurrency* self, PyObject* Py_UNUSED(ignored)) {
    auto* st = self->state.load(std::memory_order_acquire);
    if (st == nullptr) {
        PyErr_SetString(PyExc_RuntimeError, "AdaptiveConcurrency is not initialized");
        return nullptr;
    }
    bool acquired = false;
    Py_BEGIN_ALLOW_THREADS
    uint64_t cur = st->inflight.load(std::memory_order_relaxed);
    for (;;) {
        const uint64_t lim = st->limit.load(std::memory_order_acquire);
        if (cur >= lim) {
            st->rejected.fetch_add(1u, std::memory_order_relaxed);
            acquired = false;
            break;
        }
        if (st->inflight.compare_exchange_weak(
                cur, cur + 1u, std::memory_order_acq_rel, std::memory_order_relaxed)) {
            st->accepted.fetch_add(1u, std::memory_order_relaxed);
            acquired = true;
            break;
        }
    }
    Py_END_ALLOW_THREADS
    return PyBool_FromLong(acquired ? 1 : 0);
}

PyObject* adapt_release(PyAdaptiveConcurrency* self, PyObject* args, PyObject* kwds) {
    static char* kwlist[] = {
        const_cast<char*>("rtt_ns"),
        const_cast<char*>("dropped"),
        nullptr
    };
    PyObject* rtt_obj = Py_None;
    int dropped = 0;

    auto* st = self->state.load(std::memory_order_acquire);
    if (st == nullptr) {
        PyErr_SetString(PyExc_RuntimeError, "AdaptiveConcurrency is not initialized");
        return nullptr;
    }
    if (!PyArg_ParseTupleAndKeywords(args, kwds, "|Op:release", kwlist, &rtt_obj, &dropped)) {
        return nullptr;
    }
    bool has_rtt = false;
    uint64_t rtt_ns = 0u;
    if (rtt_obj != Py_None) {
        const unsigned long long v = PyLong_AsUnsignedLongLong(rtt_obj);
        if (v == static_cast<unsigned long long>(-1) && PyErr_Occurred()) {
            return nullptr;
        }
        has_rtt = true;
        rtt_ns = static_cast<uint64_t>(v);
    }

    uint64_t cur_lim = 0u;
    Py_BEGIN_ALLOW_THREADS
    uint64_t prev_inf = st->inflight.load(std::memory_order_relaxed);
    while (prev_inf > 0u && !st->inflight.compare_exchange_weak(
                                prev_inf, prev_inf - 1u,
                                std::memory_order_acq_rel, std::memory_order_relaxed)) {
    }
    if (has_rtt || dropped) {
        cur_lim = st->update_policy(rtt_ns, prev_inf, dropped != 0);
    } else {
        cur_lim = st->limit.load(std::memory_order_acquire);
    }
    Py_END_ALLOW_THREADS

    return PyLong_FromUnsignedLongLong(static_cast<unsigned long long>(cur_lim));
}

PyObject* adapt_on_sample(PyAdaptiveConcurrency* self, PyObject* args, PyObject* kwds) {
    static char* kwlist[] = {
        const_cast<char*>("rtt_ns"),
        const_cast<char*>("inflight"),
        const_cast<char*>("dropped"),
        nullptr
    };
    unsigned long long rtt_ns = 0ULL;
    PyObject* inf_obj = Py_None;
    int dropped = 0;

    auto* st = self->state.load(std::memory_order_acquire);
    if (st == nullptr) {
        PyErr_SetString(PyExc_RuntimeError, "AdaptiveConcurrency is not initialized");
        return nullptr;
    }
    if (!PyArg_ParseTupleAndKeywords(args, kwds, "K|Op:on_sample", kwlist,
                                     &rtt_ns, &inf_obj, &dropped)) {
        return nullptr;
    }
    uint64_t inf = 0u;
    if (inf_obj == Py_None) {
        inf = st->inflight.load(std::memory_order_acquire);
    } else {
        const unsigned long long v = PyLong_AsUnsignedLongLong(inf_obj);
        if (v == static_cast<unsigned long long>(-1) && PyErr_Occurred()) {
            return nullptr;
        }
        inf = static_cast<uint64_t>(v);
    }

    uint64_t next_lim = 0u;
    Py_BEGIN_ALLOW_THREADS
    next_lim = st->update_policy(static_cast<uint64_t>(rtt_ns), inf, dropped != 0);
    Py_END_ALLOW_THREADS
    return PyLong_FromUnsignedLongLong(static_cast<unsigned long long>(next_lim));
}

PyObject* adapt_limit(PyAdaptiveConcurrency* self, PyObject* Py_UNUSED(ignored)) {
    auto* st = self->state.load(std::memory_order_acquire);
    if (st == nullptr) {
        PyErr_SetString(PyExc_RuntimeError, "AdaptiveConcurrency is not initialized");
        return nullptr;
    }
    return PyLong_FromUnsignedLongLong(
        static_cast<unsigned long long>(st->limit.load(std::memory_order_acquire)));
}

PyObject* adapt_inflight(PyAdaptiveConcurrency* self, PyObject* Py_UNUSED(ignored)) {
    auto* st = self->state.load(std::memory_order_acquire);
    if (st == nullptr) {
        PyErr_SetString(PyExc_RuntimeError, "AdaptiveConcurrency is not initialized");
        return nullptr;
    }
    return PyLong_FromUnsignedLongLong(
        static_cast<unsigned long long>(st->inflight.load(std::memory_order_acquire)));
}

PyObject* adapt_stats(PyAdaptiveConcurrency* self, PyObject* Py_UNUSED(ignored)) {
    auto* st = self->state.load(std::memory_order_acquire);
    if (st == nullptr) {
        PyErr_SetString(PyExc_RuntimeError, "AdaptiveConcurrency is not initialized");
        return nullptr;
    }
    PyObject* d = PyDict_New();
    if (d == nullptr) {
        return nullptr;
    }
    if (dict_set_u64(d, "limit", st->limit.load(std::memory_order_acquire)) < 0 ||
        dict_set_u64(d, "inflight", st->inflight.load(std::memory_order_acquire)) < 0 ||
        dict_set_u64(d, "min_limit", st->min_limit) < 0 ||
        dict_set_u64(d, "max_limit", st->max_limit) < 0 ||
        dict_set_u64(d, "accepted", st->accepted.load(std::memory_order_relaxed)) < 0 ||
        dict_set_u64(d, "rejected", st->rejected.load(std::memory_order_relaxed)) < 0 ||
        dict_set_u64(d, "samples", st->samples.load(std::memory_order_relaxed)) < 0) {
        Py_DECREF(d);
        return nullptr;
    }
    return d;
}

PyMethodDef adapt_methods[] = {
    {"try_acquire", SLC_CTRL_CFUNC(adapt_try_acquire), METH_NOARGS,
     "Atomically acquire an inflight slot if inflight < limit -> bool"},
    {"release", SLC_CTRL_CFUNC(adapt_release), METH_VARARGS | METH_KEYWORDS,
     "Release an inflight slot and optionally record (rtt_ns, dropped) -> limit"},
    {"on_sample", SLC_CTRL_CFUNC(adapt_on_sample), METH_VARARGS | METH_KEYWORDS,
     "Feed latency sample into the underlying policy -> limit"},
    {"limit", SLC_CTRL_CFUNC(adapt_limit), METH_NOARGS, "Return current concurrency limit"},
    {"inflight", SLC_CTRL_CFUNC(adapt_inflight), METH_NOARGS, "Return current inflight count"},
    {"stats", SLC_CTRL_CFUNC(adapt_stats), METH_NOARGS, "Return read-only stats snapshot dict"},
    {nullptr, nullptr, 0, nullptr}
};

PyType_Slot adapt_slots[] = {
    {Py_tp_doc, const_cast<char*>("Adaptive concurrency limiter (AIMD / Gradient)")},
    {Py_tp_new, reinterpret_cast<void*>(adapt_new)},
    {Py_tp_init, reinterpret_cast<void*>(adapt_init)},
    {Py_tp_dealloc, reinterpret_cast<void*>(adapt_dealloc)},
    {Py_tp_traverse, reinterpret_cast<void*>(adapt_traverse)},
    {Py_tp_clear, reinterpret_cast<void*>(adapt_clear)},
    {Py_tp_methods, adapt_methods},
    {0, nullptr}
};

PyType_Spec adaptive_spec = {
    "sluice._control_ext.AdaptiveConcurrency",
    sizeof(PyAdaptiveConcurrency),
    0,
    SLC_CTRL_BASE_TPFLAGS,
    adapt_slots
};

/* ==========================================================================
 * 6. CodelShedder (RFC 8289 Controlled Delay + Adaptive LIFO)
 * ========================================================================== */
int dict_set_bool(PyObject* d, const char* k, bool v) noexcept {
    PyObject* o = PyBool_FromLong(v ? 1 : 0);
    if (o == nullptr) {
        return -1;
    }
    const int rc = PyDict_SetItemString(d, k, o);
    Py_DECREF(o);
    return rc;
}

struct CodelState {
    std::mutex mu;
    sluice::control::CodelShedder shedder;
};

struct PyCodelShedder {
    PyObject_HEAD
    std::atomic<CodelState*> state;
};

int codel_traverse(PyCodelShedder* self, visitproc visit, void* arg) {
    Py_VISIT(Py_TYPE(reinterpret_cast<PyObject*>(self)));
    return 0;
}

int codel_clear(PyCodelShedder* Py_UNUSED(self)) {
    return 0;
}

void codel_dealloc(PyCodelShedder* self) {
    PyObject_GC_UnTrack(self);
    auto* st = self->state.exchange(nullptr, std::memory_order_acq_rel);
    delete st;
    PyTypeObject* tp = Py_TYPE(reinterpret_cast<PyObject*>(self));
    slc_ctrl_type_free(tp, reinterpret_cast<PyObject*>(self));
    Py_DECREF(tp);
}

PyObject* codel_new(PyTypeObject* type, PyObject* Py_UNUSED(args), PyObject* Py_UNUSED(kwds)) {
    auto* self = reinterpret_cast<PyCodelShedder*>(slc_ctrl_type_alloc(type, 0));
    if (self != nullptr) {
        new (&self->state) std::atomic<CodelState*>(nullptr);
    }
    return reinterpret_cast<PyObject*>(self);
}

int codel_init(PyCodelShedder* self, PyObject* args, PyObject* kwds) {
    static char* kwlist[] = {
        const_cast<char*>("target_ns"),
        const_cast<char*>("interval_ns"),
        const_cast<char*>("enable_adaptive_lifo"),
        nullptr
    };
    unsigned long long target_ns = 5000000ULL;
    unsigned long long interval_ns = 100000000ULL;
    int enable_adaptive_lifo = 1;

    if (self->state.load(std::memory_order_acquire) != nullptr) {
        PyErr_SetString(PyExc_RuntimeError, "CodelShedder is already initialized");
        return -1;
    }
    if (!PyArg_ParseTupleAndKeywords(
            args, kwds, "|KKp:CodelShedder", kwlist,
            &target_ns, &interval_ns, &enable_adaptive_lifo)) {
        return -1;
    }

    sluice::control::CodelConfig cfg{};
    cfg.target_ns = static_cast<uint64_t>(target_ns);
    cfg.interval_ns = static_cast<uint64_t>(interval_ns);
    cfg.enable_adaptive_lifo = (enable_adaptive_lifo != 0);

    auto* st = new (std::nothrow) CodelState();
    if (st == nullptr) {
        PyErr_NoMemory();
        return -1;
    }
    if (!st->shedder.init(cfg)) {
        delete st;
        PyErr_SetString(PyExc_ValueError, "invalid CodelShedder configuration (require 0 < target_ns <= interval_ns)");
        return -1;
    }

    bool already = false;
    Py_BEGIN_CRITICAL_SECTION(self);
    if (self->state.load(std::memory_order_relaxed) != nullptr) {
        already = true;
    } else {
        self->state.store(st, std::memory_order_release);
    }
    Py_END_CRITICAL_SECTION();

    if (already) {
        delete st;
        PyErr_SetString(PyExc_RuntimeError, "CodelShedder is already initialized");
        return -1;
    }
    return 0;
}

PyObject* codel_on_dequeue(PyCodelShedder* self, PyObject* args, PyObject* kwds) {
    static char* kwlist[] = {
        const_cast<char*>("sojourn_ns"),
        const_cast<char*>("now_ns"),
        nullptr
    };
    unsigned long long sojourn_ns = 0ULL;
    PyObject* now_obj = Py_None;
    auto* st = self->state.load(std::memory_order_acquire);
    if (st == nullptr) {
        PyErr_SetString(PyExc_RuntimeError, "CodelShedder is not initialized");
        return nullptr;
    }
    if (!PyArg_ParseTupleAndKeywords(args, kwds, "K|O:on_dequeue", kwlist, &sojourn_ns, &now_obj)) {
        return nullptr;
    }
    uint64_t now_ns = 0u;
    if (parse_optional_now_ns(now_obj, &now_ns) < 0) {
        return nullptr;
    }

    sluice::control::CodelDecision dec{};
    Py_BEGIN_ALLOW_THREADS
    std::lock_guard<std::mutex> lk(st->mu);
    dec = st->shedder.on_dequeue(static_cast<uint64_t>(sojourn_ns), now_ns);
    Py_END_ALLOW_THREADS

    const char* action_str = "accept";
    if (dec.action == sluice::control::ShedAction::shed) {
        action_str = "shed";
    } else if (dec.action == sluice::control::ShedAction::prefer_lifo) {
        action_str = "prefer_lifo";
    }
    PyObject* act_obj = PyUnicode_FromString(action_str);
    PyObject* drop_obj = PyBool_FromLong(dec.dropping ? 1 : 0);
    PyObject* cnt_obj = PyLong_FromUnsignedLong(static_cast<unsigned long>(dec.drop_count));
    PyObject* min_obj = PyLong_FromUnsignedLongLong(static_cast<unsigned long long>(dec.min_sojourn_ns));
    if (act_obj == nullptr || drop_obj == nullptr || cnt_obj == nullptr || min_obj == nullptr) {
        Py_XDECREF(act_obj);
        Py_XDECREF(drop_obj);
        Py_XDECREF(cnt_obj);
        Py_XDECREF(min_obj);
        return nullptr;
    }
    PyObject* tup = PyTuple_Pack(4, act_obj, drop_obj, cnt_obj, min_obj);
    Py_DECREF(act_obj);
    Py_DECREF(drop_obj);
    Py_DECREF(cnt_obj);
    Py_DECREF(min_obj);
    return tup;
}

PyObject* codel_is_dropping(PyCodelShedder* self, PyObject* Py_UNUSED(ignored)) {
    auto* st = self->state.load(std::memory_order_acquire);
    if (st == nullptr) {
        PyErr_SetString(PyExc_RuntimeError, "CodelShedder is not initialized");
        return nullptr;
    }
    bool dropping = false;
    Py_BEGIN_ALLOW_THREADS
    std::lock_guard<std::mutex> lk(st->mu);
    dropping = st->shedder.is_dropping();
    Py_END_ALLOW_THREADS
    return PyBool_FromLong(dropping ? 1 : 0);
}

PyObject* codel_reset(PyCodelShedder* self, PyObject* Py_UNUSED(ignored)) {
    auto* st = self->state.load(std::memory_order_acquire);
    if (st == nullptr) {
        PyErr_SetString(PyExc_RuntimeError, "CodelShedder is not initialized");
        return nullptr;
    }
    Py_BEGIN_ALLOW_THREADS
    std::lock_guard<std::mutex> lk(st->mu);
    st->shedder.reset();
    Py_END_ALLOW_THREADS
    Py_RETURN_NONE;
}

PyObject* codel_stats(PyCodelShedder* self, PyObject* Py_UNUSED(ignored)) {
    auto* st = self->state.load(std::memory_order_acquire);
    if (st == nullptr) {
        PyErr_SetString(PyExc_RuntimeError, "CodelShedder is not initialized");
        return nullptr;
    }
    sluice::control::CodelStats s{};
    Py_BEGIN_ALLOW_THREADS
    std::lock_guard<std::mutex> lk(st->mu);
    s = st->shedder.stats();
    Py_END_ALLOW_THREADS

    PyObject* d = PyDict_New();
    if (d == nullptr) {
        return nullptr;
    }
    if (dict_set_bool(d, "dropping", s.dropping) < 0 ||
        dict_set_u64(d, "drop_count", s.drop_count) < 0 ||
        dict_set_u64(d, "last_count", s.last_count) < 0 ||
        dict_set_u64(d, "min_sojourn_ns", s.min_sojourn_ns) < 0 ||
        dict_set_u64(d, "total_dequeued", s.total_dequeued) < 0 ||
        dict_set_u64(d, "total_accepted", s.total_accepted) < 0 ||
        dict_set_u64(d, "total_shed", s.total_shed) < 0 ||
        dict_set_u64(d, "total_prefer_lifo", s.total_prefer_lifo) < 0 ||
        dict_set_u64(d, "drop_state_entries", s.drop_state_entries) < 0 ||
        dict_set_u64(d, "drop_state_exits", s.drop_state_exits) < 0) {
        Py_DECREF(d);
        return nullptr;
    }
    return d;
}

PyMethodDef codel_methods[] = {
    {"on_dequeue", SLC_CTRL_CFUNC(codel_on_dequeue), METH_VARARGS | METH_KEYWORDS,
     "Evaluate dequeued item sojourn_ns -> (action, dropping, drop_count, min_sojourn_ns)"},
    {"is_dropping", SLC_CTRL_CFUNC(codel_is_dropping), METH_NOARGS,
     "Return True if CoDel is currently in dropping state"},
    {"reset", SLC_CTRL_CFUNC(codel_reset), METH_NOARGS, "Reset CoDel state and counters"},
    {"stats", SLC_CTRL_CFUNC(codel_stats), METH_NOARGS, "Return CoDel stats dict"},
    {nullptr, nullptr, 0, nullptr}
};

PyType_Slot codel_slots[] = {
    {Py_tp_doc, const_cast<char*>("RFC 8289 CoDel queue sojourn load shedder with adaptive LIFO")},
    {Py_tp_new, reinterpret_cast<void*>(codel_new)},
    {Py_tp_init, reinterpret_cast<void*>(codel_init)},
    {Py_tp_dealloc, reinterpret_cast<void*>(codel_dealloc)},
    {Py_tp_traverse, reinterpret_cast<void*>(codel_traverse)},
    {Py_tp_clear, reinterpret_cast<void*>(codel_clear)},
    {Py_tp_methods, codel_methods},
    {0, nullptr}
};

PyType_Spec codel_spec = {
    "sluice._control_ext.CodelShedder",
    sizeof(PyCodelShedder),
    0,
    SLC_CTRL_BASE_TPFLAGS,
    codel_slots
};

/* ==========================================================================
 * 7. WeightedFairQuota (64-tenant work-conserving weighted fair quota)
 * ========================================================================== */
constexpr std::size_t kPyFairQuotaMaxTenants = 64u;

struct FairQuotaState {
    std::mutex mu;
    sluice::control::WeightedFairQuota<kPyFairQuotaMaxTenants> quota;
};

struct PyWeightedFairQuota {
    PyObject_HEAD
    std::atomic<FairQuotaState*> state;
};

int wfq_traverse(PyWeightedFairQuota* self, visitproc visit, void* arg) {
    Py_VISIT(Py_TYPE(reinterpret_cast<PyObject*>(self)));
    return 0;
}

int wfq_clear(PyWeightedFairQuota* Py_UNUSED(self)) {
    return 0;
}

void wfq_dealloc(PyWeightedFairQuota* self) {
    PyObject_GC_UnTrack(self);
    auto* st = self->state.exchange(nullptr, std::memory_order_acq_rel);
    delete st;
    PyTypeObject* tp = Py_TYPE(reinterpret_cast<PyObject*>(self));
    slc_ctrl_type_free(tp, reinterpret_cast<PyObject*>(self));
    Py_DECREF(tp);
}

PyObject* wfq_new(PyTypeObject* type, PyObject* Py_UNUSED(args), PyObject* Py_UNUSED(kwds)) {
    auto* self = reinterpret_cast<PyWeightedFairQuota*>(slc_ctrl_type_alloc(type, 0));
    if (self != nullptr) {
        new (&self->state) std::atomic<FairQuotaState*>(nullptr);
    }
    return reinterpret_cast<PyObject*>(self);
}

int wfq_init(PyWeightedFairQuota* self, PyObject* args, PyObject* kwds) {
    static char* kwlist[] = {
        const_cast<char*>("total_units_per_sec"),
        const_cast<char*>("shared_burst_units"),
        const_cast<char*>("work_conserving"),
        nullptr
    };
    unsigned long long total_units_per_sec = 1000ULL;
    unsigned long long shared_burst_units = 1000ULL;
    int work_conserving = 1;

    if (self->state.load(std::memory_order_acquire) != nullptr) {
        PyErr_SetString(PyExc_RuntimeError, "WeightedFairQuota is already initialized");
        return -1;
    }
    if (!PyArg_ParseTupleAndKeywords(
            args, kwds, "|KKp:WeightedFairQuota", kwlist,
            &total_units_per_sec, &shared_burst_units, &work_conserving)) {
        return -1;
    }

    sluice::control::FairQuotaConfig cfg{};
    cfg.total_units_per_sec = static_cast<uint64_t>(total_units_per_sec);
    cfg.shared_burst_units = static_cast<uint64_t>(shared_burst_units);
    cfg.work_conserving = (work_conserving != 0);

    auto* st = new (std::nothrow) FairQuotaState();
    if (st == nullptr) {
        PyErr_NoMemory();
        return -1;
    }
    if (!st->quota.init(cfg)) {
        delete st;
        PyErr_SetString(PyExc_ValueError, "invalid WeightedFairQuota configuration");
        return -1;
    }

    bool already = false;
    Py_BEGIN_CRITICAL_SECTION(self);
    if (self->state.load(std::memory_order_relaxed) != nullptr) {
        already = true;
    } else {
        self->state.store(st, std::memory_order_release);
    }
    Py_END_CRITICAL_SECTION();

    if (already) {
        delete st;
        PyErr_SetString(PyExc_RuntimeError, "WeightedFairQuota is already initialized");
        return -1;
    }
    return 0;
}

PyObject* wfq_configure_tenant(PyWeightedFairQuota* self, PyObject* args, PyObject* kwds) {
    static char* kwlist[] = {
        const_cast<char*>("tenant_id"),
        const_cast<char*>("weight"),
        const_cast<char*>("guaranteed_units_per_sec"),
        const_cast<char*>("max_burst_units"),
        nullptr
    };
    unsigned int tenant_id = 0u;
    unsigned int weight = 1u;
    unsigned long long guaranteed = 0ULL;
    unsigned long long max_burst = 100ULL;

    auto* st = self->state.load(std::memory_order_acquire);
    if (st == nullptr) {
        PyErr_SetString(PyExc_RuntimeError, "WeightedFairQuota is not initialized");
        return nullptr;
    }
    if (!PyArg_ParseTupleAndKeywords(
            args, kwds, "I|IKK:configure_tenant", kwlist,
            &tenant_id, &weight, &guaranteed, &max_burst)) {
        return nullptr;
    }

    sluice::control::TenantQuotaConfig tcfg{};
    tcfg.weight = static_cast<uint32_t>(weight);
    tcfg.guaranteed_units_per_sec = static_cast<uint64_t>(guaranteed);
    tcfg.max_burst_units = static_cast<uint64_t>(max_burst);

    bool ok = false;
    Py_BEGIN_ALLOW_THREADS
    std::lock_guard<std::mutex> lk(st->mu);
    ok = static_cast<bool>(st->quota.configure_tenant(static_cast<uint32_t>(tenant_id), tcfg));
    Py_END_ALLOW_THREADS

    if (!ok) {
        PyErr_SetString(PyExc_ValueError, "invalid tenant_id or TenantQuotaConfig");
        return nullptr;
    }
    Py_RETURN_NONE;
}

PyObject* wfq_remove_tenant(PyWeightedFairQuota* self, PyObject* args) {
    unsigned int tenant_id = 0u;
    auto* st = self->state.load(std::memory_order_acquire);
    if (st == nullptr) {
        PyErr_SetString(PyExc_RuntimeError, "WeightedFairQuota is not initialized");
        return nullptr;
    }
    if (!PyArg_ParseTuple(args, "I:remove_tenant", &tenant_id)) {
        return nullptr;
    }
    bool ok = false;
    Py_BEGIN_ALLOW_THREADS
    std::lock_guard<std::mutex> lk(st->mu);
    ok = static_cast<bool>(st->quota.remove_tenant(static_cast<uint32_t>(tenant_id)));
    Py_END_ALLOW_THREADS
    if (!ok) {
        PyErr_SetString(PyExc_ValueError, "tenant_id is out of range or not registered");
        return nullptr;
    }
    Py_RETURN_NONE;
}

PyObject* wfq_try_acquire(PyWeightedFairQuota* self, PyObject* args, PyObject* kwds) {
    static char* kwlist[] = {
        const_cast<char*>("tenant_id"),
        const_cast<char*>("cost"),
        const_cast<char*>("now_ns"),
        nullptr
    };
    unsigned int tenant_id = 0u;
    unsigned long long cost = 1ULL;
    PyObject* now_obj = Py_None;

    auto* st = self->state.load(std::memory_order_acquire);
    if (st == nullptr) {
        PyErr_SetString(PyExc_RuntimeError, "WeightedFairQuota is not initialized");
        return nullptr;
    }
    if (!PyArg_ParseTupleAndKeywords(
            args, kwds, "I|KO:try_acquire", kwlist, &tenant_id, &cost, &now_obj)) {
        return nullptr;
    }
    uint64_t now_ns = 0u;
    if (parse_optional_now_ns(now_obj, &now_ns) < 0) {
        return nullptr;
    }

    bool granted = false;
    Py_BEGIN_ALLOW_THREADS
    std::lock_guard<std::mutex> lk(st->mu);
    granted = st->quota.try_acquire(
        static_cast<uint32_t>(tenant_id), static_cast<uint64_t>(cost), now_ns);
    Py_END_ALLOW_THREADS
    return PyBool_FromLong(granted ? 1 : 0);
}

PyObject* wfq_tenant_stats(PyWeightedFairQuota* self, PyObject* args, PyObject* kwds) {
    static char* kwlist[] = {
        const_cast<char*>("tenant_id"),
        const_cast<char*>("now_ns"),
        nullptr
    };
    unsigned int tenant_id = 0u;
    PyObject* now_obj = Py_None;

    auto* st = self->state.load(std::memory_order_acquire);
    if (st == nullptr) {
        PyErr_SetString(PyExc_RuntimeError, "WeightedFairQuota is not initialized");
        return nullptr;
    }
    if (!PyArg_ParseTupleAndKeywords(
            args, kwds, "I|O:tenant_stats", kwlist, &tenant_id, &now_obj)) {
        return nullptr;
    }
    const bool has_now = (now_obj != nullptr && now_obj != Py_None);
    uint64_t now_ns = 0u;
    if (has_now && parse_optional_now_ns(now_obj, &now_ns) < 0) {
        return nullptr;
    }

    sluice::control::TenantQuotaStats s{};
    Py_BEGIN_ALLOW_THREADS
    std::lock_guard<std::mutex> lk(st->mu);
    s = has_now ? st->quota.stats(static_cast<uint32_t>(tenant_id), now_ns)
                : st->quota.stats(static_cast<uint32_t>(tenant_id));
    Py_END_ALLOW_THREADS

    PyObject* d = PyDict_New();
    if (d == nullptr) {
        return nullptr;
    }
    if (dict_set_bool(d, "registered", s.registered) < 0 ||
        dict_set_u64(d, "weight", s.weight) < 0 ||
        dict_set_u64(d, "guaranteed_units_per_sec", s.guaranteed_units_per_sec) < 0 ||
        dict_set_u64(d, "effective_rate_per_sec", s.effective_rate_per_sec) < 0 ||
        dict_set_u64(d, "max_burst_units", s.max_burst_units) < 0 ||
        dict_set_u64(d, "available_units", s.available_units) < 0 ||
        dict_set_u64(d, "acquired_units", s.acquired_units) < 0 ||
        dict_set_u64(d, "borrowed_units", s.borrowed_units) < 0 ||
        dict_set_u64(d, "rejected_requests", s.rejected_requests) < 0) {
        Py_DECREF(d);
        return nullptr;
    }
    return d;
}

PyObject* wfq_reset(PyWeightedFairQuota* self, PyObject* Py_UNUSED(ignored)) {
    auto* st = self->state.load(std::memory_order_acquire);
    if (st == nullptr) {
        PyErr_SetString(PyExc_RuntimeError, "WeightedFairQuota is not initialized");
        return nullptr;
    }
    Py_BEGIN_ALLOW_THREADS
    std::lock_guard<std::mutex> lk(st->mu);
    st->quota.reset();
    Py_END_ALLOW_THREADS
    Py_RETURN_NONE;
}

PyObject* wfq_active_tenants(PyWeightedFairQuota* self, PyObject* Py_UNUSED(ignored)) {
    auto* st = self->state.load(std::memory_order_acquire);
    if (st == nullptr) {
        PyErr_SetString(PyExc_RuntimeError, "WeightedFairQuota is not initialized");
        return nullptr;
    }
    std::size_t n = 0u;
    Py_BEGIN_ALLOW_THREADS
    std::lock_guard<std::mutex> lk(st->mu);
    n = st->quota.active_tenants();
    Py_END_ALLOW_THREADS
    return PyLong_FromSize_t(n);
}

PyObject* wfq_total_weight(PyWeightedFairQuota* self, PyObject* Py_UNUSED(ignored)) {
    auto* st = self->state.load(std::memory_order_acquire);
    if (st == nullptr) {
        PyErr_SetString(PyExc_RuntimeError, "WeightedFairQuota is not initialized");
        return nullptr;
    }
    uint64_t w = 0u;
    Py_BEGIN_ALLOW_THREADS
    std::lock_guard<std::mutex> lk(st->mu);
    w = st->quota.total_weight();
    Py_END_ALLOW_THREADS
    return PyLong_FromUnsignedLongLong(static_cast<unsigned long long>(w));
}

PyObject* wfq_shared_debt(PyWeightedFairQuota* self, PyObject* Py_UNUSED(ignored)) {
    auto* st = self->state.load(std::memory_order_acquire);
    if (st == nullptr) {
        PyErr_SetString(PyExc_RuntimeError, "WeightedFairQuota is not initialized");
        return nullptr;
    }
    uint64_t debt = 0u;
    Py_BEGIN_ALLOW_THREADS
    std::lock_guard<std::mutex> lk(st->mu);
    debt = st->quota.shared_debt();
    Py_END_ALLOW_THREADS
    return PyLong_FromUnsignedLongLong(static_cast<unsigned long long>(debt));
}

PyObject* wfq_get_max_tenants(PyWeightedFairQuota* Py_UNUSED(self), void* Py_UNUSED(closure)) {
    return PyLong_FromSize_t(kPyFairQuotaMaxTenants);
}

PyGetSetDef wfq_getset[] = {
    {"max_tenants", reinterpret_cast<getter>(wfq_get_max_tenants), nullptr,
     "Fixed inline maximum tenant capacity (64)", nullptr},
    {nullptr, nullptr, nullptr, nullptr, nullptr}
};

PyObject* wfq_try_acquire_ex(PyWeightedFairQuota* self, PyObject* args, PyObject* kwds) {
    static char* kwlist[] = {
        const_cast<char*>("tenant_id"),
        const_cast<char*>("cost"),
        const_cast<char*>("now_ns"),
        nullptr
    };
    unsigned int tenant_id = 0u;
    unsigned long long cost = 1ULL;
    PyObject* now_obj = Py_None;

    auto* st = self->state.load(std::memory_order_acquire);
    if (st == nullptr) {
        PyErr_SetString(PyExc_RuntimeError, "WeightedFairQuota is not initialized");
        return nullptr;
    }
    if (!PyArg_ParseTupleAndKeywords(
            args, kwds, "I|KO:try_acquire_ex", kwlist, &tenant_id, &cost, &now_obj)) {
        return nullptr;
    }
    uint64_t now_ns = 0u;
    if (parse_optional_now_ns(now_obj, &now_ns) < 0) {
        return nullptr;
    }

    sluice::control::WeightedFairQuota<kPyFairQuotaMaxTenants>::AcquireResult res{};
    Py_BEGIN_ALLOW_THREADS
    std::lock_guard<std::mutex> lk(st->mu);
    res = st->quota.try_acquire_ex(
        static_cast<uint32_t>(tenant_id), static_cast<uint64_t>(cost), now_ns);
    Py_END_ALLOW_THREADS

    PyObject* ok_obj = PyBool_FromLong(res.allowed ? 1 : 0);
    PyObject* retry_obj = PyLong_FromUnsignedLongLong(static_cast<unsigned long long>(res.retry_after_ns));
    if (ok_obj == nullptr || retry_obj == nullptr) {
        Py_XDECREF(ok_obj);
        Py_XDECREF(retry_obj);
        return nullptr;
    }
    PyObject* tup = PyTuple_Pack(2, ok_obj, retry_obj);
    Py_DECREF(ok_obj);
    Py_DECREF(retry_obj);
    return tup;
}

PyMethodDef wfq_methods_v130[] = {
    {"configure_tenant", SLC_CTRL_CFUNC(wfq_configure_tenant), METH_VARARGS | METH_KEYWORDS,
     "Register or update tenant_id in [0, 64)"},
    {"remove_tenant", SLC_CTRL_CFUNC(wfq_remove_tenant), METH_VARARGS,
     "Remove a registered tenant"},
    {"try_acquire", SLC_CTRL_CFUNC(wfq_try_acquire), METH_VARARGS | METH_KEYWORDS,
     "O(1) lazy-refill admission check -> bool"},
    {"try_acquire_ex", SLC_CTRL_CFUNC(wfq_try_acquire_ex), METH_VARARGS | METH_KEYWORDS,
     "O(1) lazy-refill admission check -> (granted, retry_after_ns)"},
    {"tenant_stats", SLC_CTRL_CFUNC(wfq_tenant_stats), METH_VARARGS | METH_KEYWORDS,
     "Return per-tenant quota stats dict"},
    {"reset", SLC_CTRL_CFUNC(wfq_reset), METH_NOARGS,
     "Reset buckets and counters while preserving tenant configs"},
    {"active_tenants", SLC_CTRL_CFUNC(wfq_active_tenants), METH_NOARGS,
     "Return number of registered tenants"},
    {"total_weight", SLC_CTRL_CFUNC(wfq_total_weight), METH_NOARGS,
     "Return sum of registered tenant weights"},
    {"shared_debt", SLC_CTRL_CFUNC(wfq_shared_debt), METH_NOARGS,
     "Return current work-conserving shared overdraft debt"},
    {nullptr, nullptr, 0, nullptr}
};

PyType_Slot wfq_slots[] = {
    {Py_tp_doc, const_cast<char*>("Work-conserving multi-tenant WeightedFairQuota<64>")},
    {Py_tp_new, reinterpret_cast<void*>(wfq_new)},
    {Py_tp_init, reinterpret_cast<void*>(wfq_init)},
    {Py_tp_dealloc, reinterpret_cast<void*>(wfq_dealloc)},
    {Py_tp_traverse, reinterpret_cast<void*>(wfq_traverse)},
    {Py_tp_clear, reinterpret_cast<void*>(wfq_clear)},
    {Py_tp_getset, wfq_getset},
    {Py_tp_methods, wfq_methods_v130},
    {0, nullptr}
};

PyType_Spec fair_quota_spec = {
    "sluice._control_ext.WeightedFairQuota",
    sizeof(PyWeightedFairQuota),
    0,
    SLC_CTRL_BASE_TPFLAGS,
    wfq_slots
};

/* ==========================================================================
 * 8. PidPolicy (anti-windup derivative-on-measurement discrete PID)
 * ========================================================================== */
struct PidState {
    std::mutex mu;
    sluice::control::PidPolicy policy;
};

struct PyPidPolicy {
    PyObject_HEAD
    std::atomic<PidState*> state;
};

int pid_traverse(PyPidPolicy* self, visitproc visit, void* arg) {
    Py_VISIT(Py_TYPE(reinterpret_cast<PyObject*>(self)));
    return 0;
}

int pid_clear(PyPidPolicy* Py_UNUSED(self)) {
    return 0;
}

void pid_dealloc(PyPidPolicy* self) {
    PyObject_GC_UnTrack(self);
    auto* st = self->state.exchange(nullptr, std::memory_order_acq_rel);
    delete st;
    PyTypeObject* tp = Py_TYPE(reinterpret_cast<PyObject*>(self));
    slc_ctrl_type_free(tp, reinterpret_cast<PyObject*>(self));
    Py_DECREF(tp);
}

PyObject* pid_new(PyTypeObject* type, PyObject* Py_UNUSED(args), PyObject* Py_UNUSED(kwds)) {
    auto* self = reinterpret_cast<PyPidPolicy*>(slc_ctrl_type_alloc(type, 0));
    if (self != nullptr) {
        new (&self->state) std::atomic<PidState*>(nullptr);
    }
    return reinterpret_cast<PyObject*>(self);
}

int pid_init(PyPidPolicy* self, PyObject* args, PyObject* kwds) {
    static char* kwlist[] = {
        const_cast<char*>("initial_limit"),
        const_cast<char*>("min_limit"),
        const_cast<char*>("max_limit"),
        const_cast<char*>("target_latency_us"),
        const_cast<char*>("kp"),
        const_cast<char*>("ki"),
        const_cast<char*>("kd"),
        const_cast<char*>("integral_clamp"),
        nullptr
    };
    unsigned long long initial_limit = 16ULL;
    unsigned long long min_limit = 1ULL;
    unsigned long long max_limit = 1024ULL;
    double target_us = 5000.0;
    double kp = 0.5;
    double ki = 0.05;
    double kd = 0.1;
    double integral_clamp = 128.0;

    if (self->state.load(std::memory_order_acquire) != nullptr) {
        PyErr_SetString(PyExc_RuntimeError, "PidPolicy is already initialized");
        return -1;
    }
    if (!PyArg_ParseTupleAndKeywords(
            args, kwds, "|KKKddddd:PidPolicy", kwlist,
            &initial_limit, &min_limit, &max_limit,
            &target_us, &kp, &ki, &kd, &integral_clamp)) {
        return -1;
    }

    sluice::control::PidConfig cfg{};
    cfg.initial_limit = static_cast<uint64_t>(initial_limit);
    cfg.min_limit = static_cast<uint64_t>(min_limit);
    cfg.max_limit = static_cast<uint64_t>(max_limit);
    cfg.target_latency_us = target_us;
    cfg.kp = kp;
    cfg.ki = ki;
    cfg.kd = kd;
    cfg.integral_clamp = integral_clamp;

    auto* st = new (std::nothrow) PidState();
    if (st == nullptr) {
        PyErr_NoMemory();
        return -1;
    }
    if (!st->policy.init(cfg)) {
        delete st;
        PyErr_SetString(PyExc_ValueError, "invalid PidPolicy configuration");
        return -1;
    }

    bool already = false;
    Py_BEGIN_CRITICAL_SECTION(self);
    if (self->state.load(std::memory_order_relaxed) != nullptr) {
        already = true;
    } else {
        self->state.store(st, std::memory_order_release);
    }
    Py_END_CRITICAL_SECTION();

    if (already) {
        delete st;
        PyErr_SetString(PyExc_RuntimeError, "PidPolicy is already initialized");
        return -1;
    }
    return 0;
}

PyObject* pid_on_sample(PyPidPolicy* self, PyObject* args, PyObject* kwds) {
    static char* kwlist[] = {
        const_cast<char*>("rtt_ns"),
        const_cast<char*>("inflight"),
        const_cast<char*>("dropped"),
        nullptr
    };
    unsigned long long rtt_ns = 0ULL;
    unsigned long long inflight = 0ULL;
    int dropped = 0;

    auto* st = self->state.load(std::memory_order_acquire);
    if (st == nullptr) {
        PyErr_SetString(PyExc_RuntimeError, "PidPolicy is not initialized");
        return nullptr;
    }
    if (!PyArg_ParseTupleAndKeywords(
            args, kwds, "KK|p:on_sample", kwlist, &rtt_ns, &inflight, &dropped)) {
        return nullptr;
    }
    uint64_t lim = 0u;
    Py_BEGIN_ALLOW_THREADS
    std::lock_guard<std::mutex> lk(st->mu);
    lim = st->policy.on_sample(
        static_cast<uint64_t>(rtt_ns), static_cast<uint64_t>(inflight), dropped != 0);
    Py_END_ALLOW_THREADS
    return PyLong_FromUnsignedLongLong(static_cast<unsigned long long>(lim));
}

PyObject* pid_limit(PyPidPolicy* self, PyObject* Py_UNUSED(ignored)) {
    auto* st = self->state.load(std::memory_order_acquire);
    if (st == nullptr) {
        PyErr_SetString(PyExc_RuntimeError, "PidPolicy is not initialized");
        return nullptr;
    }
    uint64_t lim = 0u;
    Py_BEGIN_ALLOW_THREADS
    std::lock_guard<std::mutex> lk(st->mu);
    lim = st->policy.limit();
    Py_END_ALLOW_THREADS
    return PyLong_FromUnsignedLongLong(static_cast<unsigned long long>(lim));
}

PyObject* pid_reset(PyPidPolicy* self, PyObject* args, PyObject* kwds) {
    static char* kwlist[] = {const_cast<char*>("limit"), nullptr};
    PyObject* limit_obj = Py_None;
    auto* st = self->state.load(std::memory_order_acquire);
    if (st == nullptr) {
        PyErr_SetString(PyExc_RuntimeError, "PidPolicy is not initialized");
        return nullptr;
    }
    if (!PyArg_ParseTupleAndKeywords(args, kwds, "|O:reset", kwlist, &limit_obj)) {
        return nullptr;
    }
    bool has_override = (limit_obj != nullptr && limit_obj != Py_None);
    uint64_t override_val = 0u;
    if (has_override) {
        const unsigned long long v = PyLong_AsUnsignedLongLong(limit_obj);
        if (v == static_cast<unsigned long long>(-1) && PyErr_Occurred()) {
            return nullptr;
        }
        override_val = static_cast<uint64_t>(v);
    }
    Py_BEGIN_ALLOW_THREADS
    std::lock_guard<std::mutex> lk(st->mu);
    if (has_override) {
        st->policy.reset(override_val);
    } else {
        st->policy.reset();
    }
    Py_END_ALLOW_THREADS
    Py_RETURN_NONE;
}

PyMethodDef pid_methods[] = {
    {"on_sample", SLC_CTRL_CFUNC(pid_on_sample), METH_VARARGS | METH_KEYWORDS,
     "Feed (rtt_ns, inflight, dropped) -> updated limit"},
    {"limit", SLC_CTRL_CFUNC(pid_limit), METH_NOARGS, "Return current concurrency limit"},
    {"reset", SLC_CTRL_CFUNC(pid_reset), METH_VARARGS | METH_KEYWORDS,
     "Reset PID state and optional limit override"},
    {nullptr, nullptr, 0, nullptr}
};

PyType_Slot pid_slots[] = {
    {Py_tp_doc, const_cast<char*>("Anti-windup derivative-on-measurement discrete PidPolicy")},
    {Py_tp_new, reinterpret_cast<void*>(pid_new)},
    {Py_tp_init, reinterpret_cast<void*>(pid_init)},
    {Py_tp_dealloc, reinterpret_cast<void*>(pid_dealloc)},
    {Py_tp_traverse, reinterpret_cast<void*>(pid_traverse)},
    {Py_tp_clear, reinterpret_cast<void*>(pid_clear)},
    {Py_tp_methods, pid_methods},
    {0, nullptr}
};

PyType_Spec pid_policy_spec = {
    "sluice._control_ext.PidPolicy",
    sizeof(PyPidPolicy),
    0,
    SLC_CTRL_BASE_TPFLAGS,
    pid_slots
};

/* ==========================================================================
 * 9. CommitterIngressController (HOL self-healing ingress controller)
 * ========================================================================== */
struct CommitterIngressState {
    std::mutex mu;
    sluice::control::CommitterIngressController ctrl;
};

struct PyCommitterIngressController {
    PyObject_HEAD
    std::atomic<CommitterIngressState*> state;
};

int cing_traverse(PyCommitterIngressController* self, visitproc visit, void* arg) {
    Py_VISIT(Py_TYPE(reinterpret_cast<PyObject*>(self)));
    return 0;
}

int cing_clear(PyCommitterIngressController* Py_UNUSED(self)) {
    return 0;
}

void cing_dealloc(PyCommitterIngressController* self) {
    PyObject_GC_UnTrack(self);
    auto* st = self->state.exchange(nullptr, std::memory_order_acq_rel);
    delete st;
    PyTypeObject* tp = Py_TYPE(reinterpret_cast<PyObject*>(self));
    slc_ctrl_type_free(tp, reinterpret_cast<PyObject*>(self));
    Py_DECREF(tp);
}

PyObject* cing_new(PyTypeObject* type, PyObject* Py_UNUSED(args), PyObject* Py_UNUSED(kwds)) {
    auto* self = reinterpret_cast<PyCommitterIngressController*>(slc_ctrl_type_alloc(type, 0));
    if (self != nullptr) {
        new (&self->state) std::atomic<CommitterIngressState*>(nullptr);
    }
    return reinterpret_cast<PyObject*>(self);
}

int cing_init(PyCommitterIngressController* self, PyObject* args, PyObject* kwds) {
    static char* kwlist[] = {
        const_cast<char*>("fast_reserve_min"),
        const_cast<char*>("fast_reserve_max"),
        const_cast<char*>("stall_threshold_ns"),
        const_cast<char*>("window_high_water_permille"),
        const_cast<char*>("min_slow_scale_permille"),
        nullptr
    };
    unsigned long long fast_min = 0ULL;
    unsigned long long fast_max = 0ULL;
    unsigned long long stall_ns = 50000000ULL;
    unsigned int high_water = 750u;
    unsigned int min_scale = 100u;

    if (self->state.load(std::memory_order_acquire) != nullptr) {
        PyErr_SetString(PyExc_RuntimeError, "CommitterIngressController is already initialized");
        return -1;
    }
    if (!PyArg_ParseTupleAndKeywords(
            args, kwds, "|KKKII:CommitterIngressController", kwlist,
            &fast_min, &fast_max, &stall_ns, &high_water, &min_scale)) {
        return -1;
    }

    sluice::control::CommitterIngressConfig cfg{};
    cfg.fast_reserve_min = static_cast<uint64_t>(fast_min);
    cfg.fast_reserve_max = static_cast<uint64_t>(fast_max);
    cfg.stall_threshold_ns = static_cast<uint64_t>(stall_ns);
    cfg.window_high_water_permille = static_cast<uint32_t>(high_water);
    cfg.min_slow_scale_permille = static_cast<uint32_t>(min_scale);

    auto* st = new (std::nothrow) CommitterIngressState();
    if (st == nullptr) {
        PyErr_NoMemory();
        return -1;
    }
    if (!st->ctrl.init(cfg)) {
        delete st;
        PyErr_SetString(PyExc_ValueError, "invalid CommitterIngressController configuration");
        return -1;
    }

    bool already = false;
    Py_BEGIN_CRITICAL_SECTION(self);
    if (self->state.load(std::memory_order_relaxed) != nullptr) {
        already = true;
    } else {
        self->state.store(st, std::memory_order_release);
    }
    Py_END_CRITICAL_SECTION();

    if (already) {
        delete st;
        PyErr_SetString(PyExc_RuntimeError, "CommitterIngressController is already initialized");
        return -1;
    }
    return 0;
}

PyObject* cing_evaluate_raw(PyCommitterIngressController* self, PyObject* args, PyObject* kwds) {
    static char* kwlist[] = {
        const_cast<char*>("pending_count"),
        const_cast<char*>("max_reorder_window"),
        const_cast<char*>("next_commit_ord"),
        const_cast<char*>("now_ns"),
        nullptr
    };
    unsigned long long pending_count = 0ULL;
    unsigned long long max_window = 0ULL;
    unsigned long long next_ord = 0ULL;
    PyObject* now_obj = Py_None;

    auto* st = self->state.load(std::memory_order_acquire);
    if (st == nullptr) {
        PyErr_SetString(PyExc_RuntimeError, "CommitterIngressController is not initialized");
        return nullptr;
    }
    if (!PyArg_ParseTupleAndKeywords(
            args, kwds, "KKK|O:evaluate_raw", kwlist,
            &pending_count, &max_window, &next_ord, &now_obj)) {
        return nullptr;
    }
    uint64_t now_ns = 0u;
    if (parse_optional_now_ns(now_obj, &now_ns) < 0) {
        return nullptr;
    }

    sluice::control::CommitterIngressDecision dec{};
    Py_BEGIN_ALLOW_THREADS
    std::lock_guard<std::mutex> lk(st->mu);
    dec = st->ctrl.evaluate_raw(
        static_cast<uint64_t>(pending_count),
        static_cast<uint64_t>(max_window),
        static_cast<uint64_t>(next_ord),
        now_ns);
    Py_END_ALLOW_THREADS

    PyObject* d = PyDict_New();
    if (d == nullptr) {
        return nullptr;
    }
    if (dict_set_u64(d, "slow_budget_scale_permille", dec.slow_budget_scale_permille) < 0 ||
        dict_set_u64(d, "recommended_fast_reserve_bytes", dec.recommended_fast_reserve_bytes) < 0 ||
        dict_set_bool(d, "hol_stalled", dec.hol_stalled) < 0 ||
        dict_set_u64(d, "stall_ns", dec.stall_ns) < 0 ||
        dict_set_u64(d, "window_occupancy_permille", dec.window_occupancy_permille) < 0) {
        Py_DECREF(d);
        return nullptr;
    }
    return d;
}

PyObject* cing_reset(PyCommitterIngressController* self, PyObject* Py_UNUSED(ignored)) {
    auto* st = self->state.load(std::memory_order_acquire);
    if (st == nullptr) {
        PyErr_SetString(PyExc_RuntimeError, "CommitterIngressController is not initialized");
        return nullptr;
    }
    Py_BEGIN_ALLOW_THREADS
    std::lock_guard<std::mutex> lk(st->mu);
    st->ctrl.reset();
    Py_END_ALLOW_THREADS
    Py_RETURN_NONE;
}

PyMethodDef cing_methods[] = {
    {"evaluate_raw", SLC_CTRL_CFUNC(cing_evaluate_raw), METH_VARARGS | METH_KEYWORDS,
     "Evaluate (pending_count, max_reorder_window, next_commit_ord, now_ns) -> decision dict"},
    {"reset", SLC_CTRL_CFUNC(cing_reset), METH_NOARGS, "Reset stall tracking state"},
    {nullptr, nullptr, 0, nullptr}
};

PyType_Slot cing_slots[] = {
    {Py_tp_doc, const_cast<char*>("OrderedCommitter HOL self-healing ingress controller")},
    {Py_tp_new, reinterpret_cast<void*>(cing_new)},
    {Py_tp_init, reinterpret_cast<void*>(cing_init)},
    {Py_tp_dealloc, reinterpret_cast<void*>(cing_dealloc)},
    {Py_tp_traverse, reinterpret_cast<void*>(cing_traverse)},
    {Py_tp_clear, reinterpret_cast<void*>(cing_clear)},
    {Py_tp_methods, cing_methods},
    {0, nullptr}
};

PyType_Spec committer_ingress_spec = {
    "sluice._control_ext.CommitterIngressController",
    sizeof(PyCommitterIngressController),
    0,
    SLC_CTRL_BASE_TPFLAGS,
    cing_slots
};

/* ==========================================================================
 * 10. PriorityLoadShedder (1-to-8 tier CoDel stepped shedder)
 * ========================================================================== */
struct PriorityShedderState {
    std::mutex mu;
    sluice::control::PriorityLoadShedder shedder;
};

struct PyPriorityLoadShedder {
    PyObject_HEAD
    std::atomic<PriorityShedderState*> state;
};

int pshed_traverse(PyPriorityLoadShedder* self, visitproc visit, void* arg) {
    Py_VISIT(Py_TYPE(reinterpret_cast<PyObject*>(self)));
    return 0;
}

int pshed_clear(PyPriorityLoadShedder* Py_UNUSED(self)) {
    return 0;
}

void pshed_dealloc(PyPriorityLoadShedder* self) {
    PyObject_GC_UnTrack(self);
    auto* st = self->state.exchange(nullptr, std::memory_order_acq_rel);
    delete st;
    PyTypeObject* tp = Py_TYPE(reinterpret_cast<PyObject*>(self));
    slc_ctrl_type_free(tp, reinterpret_cast<PyObject*>(self));
    Py_DECREF(tp);
}

PyObject* pshed_new(PyTypeObject* type, PyObject* Py_UNUSED(args), PyObject* Py_UNUSED(kwds)) {
    auto* self = reinterpret_cast<PyPriorityLoadShedder*>(slc_ctrl_type_alloc(type, 0));
    if (self != nullptr) {
        new (&self->state) std::atomic<PriorityShedderState*>(nullptr);
    }
    return reinterpret_cast<PyObject*>(self);
}

int pshed_init(PyPriorityLoadShedder* self, PyObject* args, PyObject* kwds) {
    static char* kwlist[] = {
        const_cast<char*>("num_levels"),
        const_cast<char*>("target_ns"),
        const_cast<char*>("interval_ns"),
        const_cast<char*>("enable_adaptive_lifo"),
        nullptr
    };
    unsigned int num_levels = 4u;
    unsigned long long target_ns = 5000000ULL;
    unsigned long long interval_ns = 100000000ULL;
    int enable_lifo = 1;

    if (self->state.load(std::memory_order_acquire) != nullptr) {
        PyErr_SetString(PyExc_RuntimeError, "PriorityLoadShedder is already initialized");
        return -1;
    }
    if (!PyArg_ParseTupleAndKeywords(
            args, kwds, "|IKKp:PriorityLoadShedder", kwlist,
            &num_levels, &target_ns, &interval_ns, &enable_lifo)) {
        return -1;
    }
    if (num_levels < 1u || num_levels > 8u) {
        PyErr_SetString(PyExc_ValueError, "num_levels must be in [1, 8]");
        return -1;
    }

    sluice::control::PriorityLoadShedderConfig cfg{};
    cfg.num_levels = static_cast<uint8_t>(num_levels);
    cfg.target_ns = static_cast<uint64_t>(target_ns);
    cfg.interval_ns = static_cast<uint64_t>(interval_ns);
    cfg.enable_adaptive_lifo = (enable_lifo != 0);

    auto* st = new (std::nothrow) PriorityShedderState();
    if (st == nullptr) {
        PyErr_NoMemory();
        return -1;
    }
    if (!st->shedder.init(cfg)) {
        delete st;
        PyErr_SetString(PyExc_ValueError, "invalid PriorityLoadShedder configuration");
        return -1;
    }

    bool already = false;
    Py_BEGIN_CRITICAL_SECTION(self);
    if (self->state.load(std::memory_order_relaxed) != nullptr) {
        already = true;
    } else {
        self->state.store(st, std::memory_order_release);
    }
    Py_END_CRITICAL_SECTION();

    if (already) {
        delete st;
        PyErr_SetString(PyExc_RuntimeError, "PriorityLoadShedder is already initialized");
        return -1;
    }
    return 0;
}

PyObject* pshed_on_dequeue(PyPriorityLoadShedder* self, PyObject* args, PyObject* kwds) {
    static char* kwlist[] = {
        const_cast<char*>("priority"),
        const_cast<char*>("sojourn_ns"),
        const_cast<char*>("now_ns"),
        nullptr
    };
    unsigned int priority = 0u;
    unsigned long long sojourn_ns = 0ULL;
    PyObject* now_obj = Py_None;

    auto* st = self->state.load(std::memory_order_acquire);
    if (st == nullptr) {
        PyErr_SetString(PyExc_RuntimeError, "PriorityLoadShedder is not initialized");
        return nullptr;
    }
    if (!PyArg_ParseTupleAndKeywords(
            args, kwds, "IK|O:on_dequeue", kwlist, &priority, &sojourn_ns, &now_obj)) {
        return nullptr;
    }
    uint64_t now_ns = 0u;
    if (parse_optional_now_ns(now_obj, &now_ns) < 0) {
        return nullptr;
    }

    sluice::control::CodelDecision dec{};
    Py_BEGIN_ALLOW_THREADS
    std::lock_guard<std::mutex> lk(st->mu);
    dec = st->shedder.on_dequeue(
        static_cast<uint8_t>(priority > 255u ? 255u : priority),
        static_cast<uint64_t>(sojourn_ns),
        now_ns);
    Py_END_ALLOW_THREADS

    const char* action_str = "accept";
    if (dec.action == sluice::control::ShedAction::shed) {
        action_str = "shed";
    } else if (dec.action == sluice::control::ShedAction::prefer_lifo) {
        action_str = "prefer_lifo";
    }
    PyObject* act_obj = PyUnicode_FromString(action_str);
    PyObject* drop_obj = PyBool_FromLong(dec.dropping ? 1 : 0);
    PyObject* cnt_obj = PyLong_FromUnsignedLong(static_cast<unsigned long>(dec.drop_count));
    PyObject* min_obj = PyLong_FromUnsignedLongLong(static_cast<unsigned long long>(dec.min_sojourn_ns));
    if (act_obj == nullptr || drop_obj == nullptr || cnt_obj == nullptr || min_obj == nullptr) {
        Py_XDECREF(act_obj);
        Py_XDECREF(drop_obj);
        Py_XDECREF(cnt_obj);
        Py_XDECREF(min_obj);
        return nullptr;
    }
    PyObject* tup = PyTuple_Pack(4, act_obj, drop_obj, cnt_obj, min_obj);
    Py_DECREF(act_obj);
    Py_DECREF(drop_obj);
    Py_DECREF(cnt_obj);
    Py_DECREF(min_obj);
    return tup;
}

PyObject* pshed_stats(PyPriorityLoadShedder* self, PyObject* Py_UNUSED(ignored)) {
    auto* st = self->state.load(std::memory_order_acquire);
    if (st == nullptr) {
        PyErr_SetString(PyExc_RuntimeError, "PriorityLoadShedder is not initialized");
        return nullptr;
    }
    sluice::control::PriorityShedderStats s{};
    uint8_t levels = 0u;
    Py_BEGIN_ALLOW_THREADS
    std::lock_guard<std::mutex> lk(st->mu);
    s = st->shedder.stats();
    levels = st->shedder.num_levels();
    Py_END_ALLOW_THREADS

    PyObject* d = PyDict_New();
    PyObject* by_lvl = PyList_New(static_cast<Py_ssize_t>(levels));
    if (d == nullptr || by_lvl == nullptr) {
        Py_XDECREF(d);
        Py_XDECREF(by_lvl);
        return nullptr;
    }
    for (uint8_t i = 0u; i < levels; ++i) {
        PyObject* v = PyLong_FromUnsignedLongLong(static_cast<unsigned long long>(s.shed_by_level[i]));
        if (v == nullptr) {
            Py_DECREF(d);
            Py_DECREF(by_lvl);
            return nullptr;
        }
        if (PyList_SetItem(by_lvl, static_cast<Py_ssize_t>(i), v) < 0) {
            Py_DECREF(d);
            Py_DECREF(by_lvl);
            return nullptr;
        }
    }
    if (dict_set_u64(d, "total_dequeued", s.total_dequeued) < 0 ||
        dict_set_u64(d, "total_accepted", s.total_accepted) < 0 ||
        dict_set_u64(d, "total_shed", s.total_shed) < 0 ||
        dict_set_u64(d, "total_prefer_lifo", s.total_prefer_lifo) < 0 ||
        PyDict_SetItemString(d, "shed_by_level", by_lvl) < 0) {
        Py_DECREF(d);
        Py_DECREF(by_lvl);
        return nullptr;
    }
    Py_DECREF(by_lvl);
    return d;
}

PyObject* pshed_reset(PyPriorityLoadShedder* self, PyObject* Py_UNUSED(ignored)) {
    auto* st = self->state.load(std::memory_order_acquire);
    if (st == nullptr) {
        PyErr_SetString(PyExc_RuntimeError, "PriorityLoadShedder is not initialized");
        return nullptr;
    }
    Py_BEGIN_ALLOW_THREADS
    std::lock_guard<std::mutex> lk(st->mu);
    st->shedder.reset();
    Py_END_ALLOW_THREADS
    Py_RETURN_NONE;
}

PyMethodDef pshed_methods[] = {
    {"on_dequeue", SLC_CTRL_CFUNC(pshed_on_dequeue), METH_VARARGS | METH_KEYWORDS,
     "Evaluate (priority, sojourn_ns, now_ns) -> (action, dropping, drop_count, min_sojourn_ns)"},
    {"stats", SLC_CTRL_CFUNC(pshed_stats), METH_NOARGS, "Return aggregated shedder stats dict"},
    {"reset", SLC_CTRL_CFUNC(pshed_reset), METH_NOARGS, "Reset all criticality levels"},
    {nullptr, nullptr, 0, nullptr}
};

PyType_Slot pshed_slots[] = {
    {Py_tp_doc, const_cast<char*>("Multi-level criticality CoDel stepped PriorityLoadShedder")},
    {Py_tp_new, reinterpret_cast<void*>(pshed_new)},
    {Py_tp_init, reinterpret_cast<void*>(pshed_init)},
    {Py_tp_dealloc, reinterpret_cast<void*>(pshed_dealloc)},
    {Py_tp_traverse, reinterpret_cast<void*>(pshed_traverse)},
    {Py_tp_clear, reinterpret_cast<void*>(pshed_clear)},
    {Py_tp_methods, pshed_methods},
    {0, nullptr}
};

PyType_Spec priority_shedder_spec = {
    "sluice._control_ext.PriorityLoadShedder",
    sizeof(PyPriorityLoadShedder),
    0,
    SLC_CTRL_BASE_TPFLAGS,
    pshed_slots
};

/* ==========================================================================
 * 11. TenantConcurrencyQuota (lock-free 64-tenant inflight/bytes cap)
 * ========================================================================== */
constexpr std::size_t kPyTenantQuotaMax = 64u;

struct PyTenantConcurrencyQuota {
    PyObject_HEAD
    std::atomic<sluice::control::TenantConcurrencyQuota<kPyTenantQuotaMax>*> impl;
};

int tcq_traverse(PyTenantConcurrencyQuota* self, visitproc visit, void* arg) {
    Py_VISIT(Py_TYPE(reinterpret_cast<PyObject*>(self)));
    return 0;
}

int tcq_clear(PyTenantConcurrencyQuota* Py_UNUSED(self)) {
    return 0;
}

void tcq_dealloc(PyTenantConcurrencyQuota* self) {
    PyObject_GC_UnTrack(self);
    auto* q = self->impl.exchange(nullptr, std::memory_order_acq_rel);
    delete q;
    PyTypeObject* tp = Py_TYPE(reinterpret_cast<PyObject*>(self));
    slc_ctrl_type_free(tp, reinterpret_cast<PyObject*>(self));
    Py_DECREF(tp);
}

PyObject* tcq_new(PyTypeObject* type, PyObject* Py_UNUSED(args), PyObject* Py_UNUSED(kwds)) {
    auto* self = reinterpret_cast<PyTenantConcurrencyQuota*>(slc_ctrl_type_alloc(type, 0));
    if (self != nullptr) {
        new (&self->impl) std::atomic<sluice::control::TenantConcurrencyQuota<kPyTenantQuotaMax>*>(nullptr);
    }
    return reinterpret_cast<PyObject*>(self);
}

int tcq_init(PyTenantConcurrencyQuota* self, PyObject* args, PyObject* kwds) {
    static char* kwlist[] = {
        const_cast<char*>("total_max_inflight"),
        const_cast<char*>("total_max_bytes"),
        nullptr
    };
    unsigned long long total_inflight = 0ULL;
    unsigned long long total_bytes = 0ULL;

    if (self->impl.load(std::memory_order_acquire) != nullptr) {
        PyErr_SetString(PyExc_RuntimeError, "TenantConcurrencyQuota is already initialized");
        return -1;
    }
    if (!PyArg_ParseTupleAndKeywords(
            args, kwds, "K|K:TenantConcurrencyQuota", kwlist, &total_inflight, &total_bytes)) {
        return -1;
    }

    auto* q = new (std::nothrow) sluice::control::TenantConcurrencyQuota<kPyTenantQuotaMax>();
    if (q == nullptr) {
        PyErr_NoMemory();
        return -1;
    }
    if (!q->init(static_cast<uint64_t>(total_inflight), static_cast<uint64_t>(total_bytes))) {
        delete q;
        PyErr_SetString(PyExc_ValueError, "total_max_inflight must be > 0");
        return -1;
    }

    bool already = false;
    Py_BEGIN_CRITICAL_SECTION(self);
    if (self->impl.load(std::memory_order_relaxed) != nullptr) {
        already = true;
    } else {
        self->impl.store(q, std::memory_order_release);
    }
    Py_END_CRITICAL_SECTION();

    if (already) {
        delete q;
        PyErr_SetString(PyExc_RuntimeError, "TenantConcurrencyQuota is already initialized");
        return -1;
    }
    return 0;
}

PyObject* tcq_configure_tenant(PyTenantConcurrencyQuota* self, PyObject* args, PyObject* kwds) {
    static char* kwlist[] = {
        const_cast<char*>("tenant_id"),
        const_cast<char*>("max_inflight"),
        const_cast<char*>("max_bytes"),
        nullptr
    };
    unsigned int tenant_id = 0u;
    unsigned long long max_inflight = 0ULL;
    unsigned long long max_bytes = 0ULL;

    auto* q = self->impl.load(std::memory_order_acquire);
    if (q == nullptr) {
        PyErr_SetString(PyExc_RuntimeError, "TenantConcurrencyQuota is not initialized");
        return nullptr;
    }
    if (!PyArg_ParseTupleAndKeywords(
            args, kwds, "IK|K:configure_tenant", kwlist, &tenant_id, &max_inflight, &max_bytes)) {
        return nullptr;
    }
    if (!q->configure_tenant(tenant_id, static_cast<uint64_t>(max_inflight), static_cast<uint64_t>(max_bytes))) {
        PyErr_SetString(PyExc_ValueError, "invalid tenant_id or max_inflight");
        return nullptr;
    }
    Py_RETURN_NONE;
}

PyObject* tcq_try_acquire(PyTenantConcurrencyQuota* self, PyObject* args, PyObject* kwds) {
    static char* kwlist[] = {
        const_cast<char*>("tenant_id"),
        const_cast<char*>("nbytes"),
        nullptr
    };
    unsigned int tenant_id = 0u;
    unsigned long long nbytes = 0ULL;
    auto* q = self->impl.load(std::memory_order_acquire);
    if (q == nullptr) {
        PyErr_SetString(PyExc_RuntimeError, "TenantConcurrencyQuota is not initialized");
        return nullptr;
    }
    if (!PyArg_ParseTupleAndKeywords(args, kwds, "I|K:try_acquire", kwlist, &tenant_id, &nbytes)) {
        return nullptr;
    }
    bool ok = false;
    Py_BEGIN_ALLOW_THREADS
    ok = q->try_acquire(tenant_id, static_cast<uint64_t>(nbytes));
    Py_END_ALLOW_THREADS
    return PyBool_FromLong(ok ? 1 : 0);
}

PyObject* tcq_release(PyTenantConcurrencyQuota* self, PyObject* args, PyObject* kwds) {
    static char* kwlist[] = {
        const_cast<char*>("tenant_id"),
        const_cast<char*>("nbytes"),
        nullptr
    };
    unsigned int tenant_id = 0u;
    unsigned long long nbytes = 0ULL;
    auto* q = self->impl.load(std::memory_order_acquire);
    if (q == nullptr) {
        PyErr_SetString(PyExc_RuntimeError, "TenantConcurrencyQuota is not initialized");
        return nullptr;
    }
    if (!PyArg_ParseTupleAndKeywords(args, kwds, "I|K:release", kwlist, &tenant_id, &nbytes)) {
        return nullptr;
    }
    Py_BEGIN_ALLOW_THREADS
    q->release(tenant_id, static_cast<uint64_t>(nbytes));
    Py_END_ALLOW_THREADS
    Py_RETURN_NONE;
}

PyObject* tcq_tenant_stats(PyTenantConcurrencyQuota* self, PyObject* args) {
    unsigned int tenant_id = 0u;
    auto* q = self->impl.load(std::memory_order_acquire);
    if (q == nullptr) {
        PyErr_SetString(PyExc_RuntimeError, "TenantConcurrencyQuota is not initialized");
        return nullptr;
    }
    if (!PyArg_ParseTuple(args, "I:tenant_stats", &tenant_id)) {
        return nullptr;
    }
    const auto s = q->tenant_stats(tenant_id);
    PyObject* d = PyDict_New();
    if (d == nullptr) {
        return nullptr;
    }
    if (dict_set_bool(d, "registered", s.registered) < 0 ||
        dict_set_u64(d, "max_inflight", s.max_inflight) < 0 ||
        dict_set_u64(d, "max_bytes", s.max_bytes) < 0 ||
        dict_set_u64(d, "current_inflight", s.current_inflight) < 0 ||
        dict_set_u64(d, "current_bytes", s.current_bytes) < 0 ||
        dict_set_u64(d, "rejected_requests", s.rejected_requests) < 0) {
        Py_DECREF(d);
        return nullptr;
    }
    return d;
}

PyObject* tcq_total_inflight(PyTenantConcurrencyQuota* self, PyObject* Py_UNUSED(ignored)) {
    auto* q = self->impl.load(std::memory_order_acquire);
    if (q == nullptr) {
        PyErr_SetString(PyExc_RuntimeError, "TenantConcurrencyQuota is not initialized");
        return nullptr;
    }
    return PyLong_FromUnsignedLongLong(static_cast<unsigned long long>(q->total_inflight()));
}

PyObject* tcq_total_bytes(PyTenantConcurrencyQuota* self, PyObject* Py_UNUSED(ignored)) {
    auto* q = self->impl.load(std::memory_order_acquire);
    if (q == nullptr) {
        PyErr_SetString(PyExc_RuntimeError, "TenantConcurrencyQuota is not initialized");
        return nullptr;
    }
    return PyLong_FromUnsignedLongLong(static_cast<unsigned long long>(q->total_bytes()));
}

PyObject* tcq_reset(PyTenantConcurrencyQuota* self, PyObject* Py_UNUSED(ignored)) {
    auto* q = self->impl.load(std::memory_order_acquire);
    if (q == nullptr) {
        PyErr_SetString(PyExc_RuntimeError, "TenantConcurrencyQuota is not initialized");
        return nullptr;
    }
    q->reset();
    Py_RETURN_NONE;
}

PyObject* tcq_get_max_tenants(PyTenantConcurrencyQuota* Py_UNUSED(self), void* Py_UNUSED(closure)) {
    return PyLong_FromSize_t(kPyTenantQuotaMax);
}

PyGetSetDef tcq_getset[] = {
    {"max_tenants", reinterpret_cast<getter>(tcq_get_max_tenants), nullptr,
     "Fixed inline maximum tenant capacity (64)", nullptr},
    {nullptr, nullptr, nullptr, nullptr, nullptr}
};

PyMethodDef tcq_methods[] = {
    {"configure_tenant", SLC_CTRL_CFUNC(tcq_configure_tenant), METH_VARARGS | METH_KEYWORDS,
     "Configure per-tenant max_inflight and optional max_bytes"},
    {"try_acquire", SLC_CTRL_CFUNC(tcq_try_acquire), METH_VARARGS | METH_KEYWORDS,
     "Lock-free atomic reservation of 1 inflight slot + nbytes -> bool"},
    {"release", SLC_CTRL_CFUNC(tcq_release), METH_VARARGS | METH_KEYWORDS,
     "Release 1 inflight slot + nbytes"},
    {"tenant_stats", SLC_CTRL_CFUNC(tcq_tenant_stats), METH_VARARGS,
     "Return per-tenant concurrency stats dict"},
    {"total_inflight", SLC_CTRL_CFUNC(tcq_total_inflight), METH_NOARGS,
     "Return aggregate in-flight count"},
    {"total_bytes", SLC_CTRL_CFUNC(tcq_total_bytes), METH_NOARGS,
     "Return aggregate in-flight bytes"},
    {"reset", SLC_CTRL_CFUNC(tcq_reset), METH_NOARGS, "Reset inflight/bytes/rejected counters"},
    {nullptr, nullptr, 0, nullptr}
};

PyType_Slot tcq_slots[] = {
    {Py_tp_doc, const_cast<char*>("Lock-free per-tenant TenantConcurrencyQuota<64>")},
    {Py_tp_new, reinterpret_cast<void*>(tcq_new)},
    {Py_tp_init, reinterpret_cast<void*>(tcq_init)},
    {Py_tp_dealloc, reinterpret_cast<void*>(tcq_dealloc)},
    {Py_tp_traverse, reinterpret_cast<void*>(tcq_traverse)},
    {Py_tp_clear, reinterpret_cast<void*>(tcq_clear)},
    {Py_tp_getset, tcq_getset},
    {Py_tp_methods, tcq_methods},
    {0, nullptr}
};

PyType_Spec tenant_quota_spec = {
    "sluice._control_ext.TenantConcurrencyQuota",
    sizeof(PyTenantConcurrencyQuota),
    0,
    SLC_CTRL_BASE_TPFLAGS,
    tcq_slots
};

/* ==========================================================================
 * 12. HedgeController
 * ========================================================================== */
struct PyHedgeController {
    PyObject_HEAD
    std::atomic<sluice::control::HedgeController*> impl;
};

int hedge_traverse(PyHedgeController* self, visitproc visit, void* arg) {
    Py_VISIT(Py_TYPE(reinterpret_cast<PyObject*>(self)));
    return 0;
}

int hedge_clear(PyHedgeController* Py_UNUSED(self)) {
    return 0;
}

void hedge_dealloc(PyHedgeController* self) {
    PyObject_GC_UnTrack(self);
    auto* hc = self->impl.exchange(nullptr, std::memory_order_acq_rel);
    delete hc;
    PyTypeObject* tp = Py_TYPE(reinterpret_cast<PyObject*>(self));
    slc_ctrl_type_free(tp, reinterpret_cast<PyObject*>(self));
    Py_DECREF(tp);
}

PyObject* hedge_new(PyTypeObject* type, PyObject* Py_UNUSED(args), PyObject* Py_UNUSED(kwds)) {
    auto* self = reinterpret_cast<PyHedgeController*>(slc_ctrl_type_alloc(type, 0));
    if (self != nullptr) {
        new (&self->impl) std::atomic<sluice::control::HedgeController*>(nullptr);
    }
    return reinterpret_cast<PyObject*>(self);
}

int hedge_init(PyHedgeController* self, PyObject* args, PyObject* kwds) {
    static char* kwlist[] = {
        const_cast<char*>("hedge_delay_ns"),
        const_cast<char*>("max_hedges_per_req"),
        const_cast<char*>("max_hedge_ratio"),
        const_cast<char*>("min_hedges_per_window"),
        const_cast<char*>("window_ns"),
        nullptr
    };
    unsigned long long hedge_delay_ns = 10000000ULL;
    unsigned int max_hedges_per_req = 1u;
    double max_hedge_ratio = 0.05;
    unsigned long long min_hedges_per_window = 1ULL;
    unsigned long long window_ns = 10000000000ULL;

    if (self->impl.load(std::memory_order_acquire) != nullptr) {
        PyErr_SetString(PyExc_RuntimeError, "HedgeController is already initialized");
        return -1;
    }
    if (!PyArg_ParseTupleAndKeywords(
            args, kwds, "|KIdKK:HedgeController", kwlist,
            &hedge_delay_ns, &max_hedges_per_req, &max_hedge_ratio,
            &min_hedges_per_window, &window_ns)) {
        return -1;
    }

    sluice::control::HedgeConfig cfg{};
    cfg.hedge_delay_ns = static_cast<uint64_t>(hedge_delay_ns);
    cfg.max_hedges_per_req = static_cast<uint32_t>(max_hedges_per_req);
    cfg.max_hedge_ratio = max_hedge_ratio;
    cfg.min_hedges_per_window = static_cast<uint64_t>(min_hedges_per_window);
    cfg.window_ns = static_cast<uint64_t>(window_ns);

    auto* hc = new (std::nothrow) sluice::control::HedgeController();
    if (hc == nullptr) {
        PyErr_NoMemory();
        return -1;
    }
    if (!hc->init(cfg)) {
        delete hc;
        PyErr_SetString(PyExc_ValueError, "invalid HedgeController configuration");
        return -1;
    }

    bool already = false;
    Py_BEGIN_CRITICAL_SECTION(self);
    if (self->impl.load(std::memory_order_relaxed) != nullptr) {
        already = true;
    } else {
        self->impl.store(hc, std::memory_order_release);
    }
    Py_END_CRITICAL_SECTION();

    if (already) {
        delete hc;
        PyErr_SetString(PyExc_RuntimeError, "HedgeController is already initialized");
        return -1;
    }
    return 0;
}

PyObject* hedge_record_primary(PyHedgeController* self, PyObject* args, PyObject* kwds) {
    static char* kwlist[] = {const_cast<char*>("now_ns"), nullptr};
    PyObject* now_obj = Py_None;
    auto* hc = self->impl.load(std::memory_order_acquire);
    if (hc == nullptr) {
        PyErr_SetString(PyExc_RuntimeError, "HedgeController is not initialized");
        return nullptr;
    }
    if (!PyArg_ParseTupleAndKeywords(args, kwds, "|O:record_primary", kwlist, &now_obj)) {
        return nullptr;
    }
    uint64_t now_ns = 0u;
    if (parse_optional_now_ns(now_obj, &now_ns) < 0) {
        return nullptr;
    }
    Py_BEGIN_ALLOW_THREADS
    hc->record_primary(now_ns);
    Py_END_ALLOW_THREADS
    Py_RETURN_NONE;
}

PyObject* hedge_try_allow_hedge(PyHedgeController* self, PyObject* args, PyObject* kwds) {
    static char* kwlist[] = {const_cast<char*>("now_ns"), nullptr};
    PyObject* now_obj = Py_None;
    auto* hc = self->impl.load(std::memory_order_acquire);
    if (hc == nullptr) {
        PyErr_SetString(PyExc_RuntimeError, "HedgeController is not initialized");
        return nullptr;
    }
    if (!PyArg_ParseTupleAndKeywords(args, kwds, "|O:try_allow_hedge", kwlist, &now_obj)) {
        return nullptr;
    }
    uint64_t now_ns = 0u;
    if (parse_optional_now_ns(now_obj, &now_ns) < 0) {
        return nullptr;
    }
    bool allowed = false;
    Py_BEGIN_ALLOW_THREADS
    allowed = hc->try_acquire_hedge(now_ns);
    Py_END_ALLOW_THREADS
    return PyBool_FromLong(allowed ? 1 : 0);
}

PyObject* hedge_reset(PyHedgeController* self, PyObject* Py_UNUSED(ignored)) {
    auto* hc = self->impl.load(std::memory_order_acquire);
    if (hc == nullptr) {
        PyErr_SetString(PyExc_RuntimeError, "HedgeController is not initialized");
        return nullptr;
    }
    Py_BEGIN_ALLOW_THREADS
    hc->reset();
    Py_END_ALLOW_THREADS
    Py_RETURN_NONE;
}

PyObject* hedge_stats(PyHedgeController* self, PyObject* Py_UNUSED(ignored)) {
    auto* hc = self->impl.load(std::memory_order_acquire);
    if (hc == nullptr) {
        PyErr_SetString(PyExc_RuntimeError, "HedgeController is not initialized");
        return nullptr;
    }
    sluice::control::HedgeStats s{};
    Py_BEGIN_ALLOW_THREADS
    s = hc->stats();
    Py_END_ALLOW_THREADS

    PyObject* d = PyDict_New();
    if (d == nullptr) {
        return nullptr;
    }
    if (dict_set_u64(d, "primary_recorded", s.primary_recorded) < 0 ||
        dict_set_u64(d, "hedges_allowed_budget", s.hedges_allowed_budget) < 0 ||
        dict_set_u64(d, "hedges_allowed_floor", s.hedges_allowed_floor) < 0 ||
        dict_set_u64(d, "hedges_rejected", s.hedges_rejected) < 0 ||
        dict_set_u64(d, "current_tokens", s.current_tokens) < 0 ||
        dict_set_u64(d, "hedge_delay_ns", s.hedge_delay_ns) < 0 ||
        dict_set_u64(d, "max_hedges_per_req", s.max_hedges_per_req) < 0) {
        Py_DECREF(d);
        return nullptr;
    }
    return d;
}

PyObject* hedge_get_delay_ns(PyHedgeController* self, void* Py_UNUSED(closure)) {
    auto* hc = self->impl.load(std::memory_order_acquire);
    if (hc == nullptr) {
        PyErr_SetString(PyExc_RuntimeError, "HedgeController is not initialized");
        return nullptr;
    }
    return PyLong_FromUnsignedLongLong(static_cast<unsigned long long>(hc->hedge_delay_ns()));
}

PyObject* hedge_get_max_hedges(PyHedgeController* self, void* Py_UNUSED(closure)) {
    auto* hc = self->impl.load(std::memory_order_acquire);
    if (hc == nullptr) {
        PyErr_SetString(PyExc_RuntimeError, "HedgeController is not initialized");
        return nullptr;
    }
    return PyLong_FromUnsignedLong(static_cast<unsigned long>(hc->max_hedges_per_req()));
}

PyGetSetDef hedge_getset[] = {
    {"hedge_delay_ns", reinterpret_cast<getter>(hedge_get_delay_ns), nullptr,
     "Configured hedge trigger delay in nanoseconds", nullptr},
    {"max_hedges_per_req", reinterpret_cast<getter>(hedge_get_max_hedges), nullptr,
     "Configured max extra hedge copies per primary request", nullptr},
    {nullptr, nullptr, nullptr, nullptr, nullptr}
};

PyMethodDef hedge_methods[] = {
    {"record_primary", SLC_CTRL_CFUNC(hedge_record_primary), METH_VARARGS | METH_KEYWORDS,
     "Record a primary request, depositing hedge ratio tokens"},
    {"try_allow_hedge", SLC_CTRL_CFUNC(hedge_try_allow_hedge), METH_VARARGS | METH_KEYWORDS,
     "Attempt to acquire budget for a hedged request -> bool"},
    {"try_acquire_hedge", SLC_CTRL_CFUNC(hedge_try_allow_hedge), METH_VARARGS | METH_KEYWORDS,
     "Alias for try_allow_hedge(now_ns=None) -> bool"},
    {"reset", SLC_CTRL_CFUNC(hedge_reset), METH_NOARGS, "Reset hedge budget counters"},
    {"stats", SLC_CTRL_CFUNC(hedge_stats), METH_NOARGS, "Return lock-free HedgeStats dict"},
    {nullptr, nullptr, 0, nullptr}
};

PyType_Slot hedge_slots[] = {
    {Py_tp_doc, const_cast<char*>("Lock-free budgeted HedgeController (RetryBudget + GCRA floor)")},
    {Py_tp_new, reinterpret_cast<void*>(hedge_new)},
    {Py_tp_init, reinterpret_cast<void*>(hedge_init)},
    {Py_tp_dealloc, reinterpret_cast<void*>(hedge_dealloc)},
    {Py_tp_traverse, reinterpret_cast<void*>(hedge_traverse)},
    {Py_tp_clear, reinterpret_cast<void*>(hedge_clear)},
    {Py_tp_getset, hedge_getset},
    {Py_tp_methods, hedge_methods},
    {0, nullptr}
};

PyType_Spec hedge_spec = {
    "sluice._control_ext.HedgeController",
    sizeof(PyHedgeController),
    0,
    SLC_CTRL_BASE_TPFLAGS,
    hedge_slots
};

/* ==========================================================================
 * 13. AdaptiveLaneController & AdaptiveGateController (closed-loop actuators)
 * ========================================================================== */
bool parse_latency_signal(const char* name, sluice::control::LatencySignal* out) noexcept {
    if (name == nullptr) {
        return false;
    }
    if (std::strcmp(name, "mean_us") == 0) {
        *out = sluice::control::LatencySignal::mean_us;
        return true;
    }
    if (std::strcmp(name, "p50_us") == 0) {
        *out = sluice::control::LatencySignal::p50_us;
        return true;
    }
    if (std::strcmp(name, "p90_us") == 0) {
        *out = sluice::control::LatencySignal::p90_us;
        return true;
    }
    if (std::strcmp(name, "p95_us") == 0) {
        *out = sluice::control::LatencySignal::p95_us;
        return true;
    }
    if (std::strcmp(name, "p99_us") == 0) {
        *out = sluice::control::LatencySignal::p99_us;
        return true;
    }
    return false;
}

bool parse_combine_mode(const char* name, sluice::control::CombineMode* out) noexcept {
    if (name == nullptr) {
        return false;
    }
    if (std::strcmp(name, "independent_sum") == 0) {
        *out = sluice::control::CombineMode::independent_sum;
        return true;
    }
    if (std::strcmp(name, "pooled_mix") == 0) {
        *out = sluice::control::CombineMode::pooled_mix;
        return true;
    }
    return false;
}

bool parse_policy_kind(const char* name, int* out) noexcept {
    if (name == nullptr) {
        return false;
    }
    if (std::strcmp(name, "aimd") == 0) {
        *out = 0;
        return true;
    }
    if (std::strcmp(name, "gradient") == 0) {
        *out = 1;
        return true;
    }
    if (std::strcmp(name, "pid") == 0) {
        *out = 2;
        return true;
    }
    return false;
}

PyObject* build_adaptive_stats_dict(const sluice::control::AdaptiveControllerStats& s) noexcept {
    PyObject* d = PyDict_New();
    if (d == nullptr) {
        return nullptr;
    }
    if (dict_set_u64(d, "current_limit", s.current_limit) < 0 ||
        dict_set_u64(d, "prev_limit", s.prev_limit) < 0 ||
        dict_set_u64(d, "min_limit", s.min_limit) < 0 ||
        dict_set_u64(d, "max_limit", s.max_limit) < 0 ||
        dict_set_u64(d, "fast_reserve", s.fast_reserve) < 0 ||
        ctrl_dict_set_double(d, "observed_latency_us", s.observed_latency_us) < 0 ||
        dict_set_u64(d, "delta_samples", s.delta_samples) < 0 ||
        dict_set_u64(d, "delta_overloaded", s.delta_overloaded) < 0 ||
        dict_set_u64(d, "delta_deadline_expired", s.delta_deadline_expired) < 0 ||
        dict_set_u64(d, "total_steps", s.total_steps) < 0 ||
        dict_set_u64(d, "total_applied", s.total_applied) < 0 ||
        dict_set_u64(d, "total_increases", s.total_increases) < 0 ||
        dict_set_u64(d, "total_decreases", s.total_decreases) < 0 ||
        dict_set_u64(d, "total_throttled", s.total_throttled) < 0) {
        Py_DECREF(d);
        return nullptr;
    }
    return d;
}

struct AdaptiveLaneState {
    std::mutex mu;
    int policy_kind = 0; // 0=aimd, 1=gradient, 2=pid
    sluice::control::AimdPolicy aimd;
    sluice::control::GradientPolicy gradient;
    sluice::control::PidPolicy pid;
    uint32_t min_limit = 1u;
    uint32_t max_limit = 1u;
    uint32_t fast_reserve_num = 0u;
    uint32_t fast_reserve_den = 1u;
    uint64_t min_interval_ns = 0u;
    sluice::control::LatencySignal signal = sluice::control::LatencySignal::p99_us;
    bool use_wait_latency = false;
    sluice::control::CombineMode combine_mode = sluice::control::CombineMode::independent_sum;
    bool use_engine_latency = false;
    slc_latency_hist_t prev_exec_hist{};
    slc_latency_hist_t prev_wait_hist{};
    uint64_t prev_overloaded = 0u;
    uint64_t prev_deadline_expired = 0u;
    uint64_t last_step_ns = 0u;
    sluice::control::AdaptiveControllerStats stats{};
    bool has_stepped = false;

    uint64_t compute_policy(const sluice::control::PolicySample& ps) noexcept {
        if (policy_kind == 1) {
            return gradient.compute(ps);
        }
        if (policy_kind == 2) {
            return pid.compute(ps);
        }
        return aimd.compute(ps);
    }

    void reset_policy() noexcept {
        if (policy_kind == 1) {
            gradient.reset();
        } else if (policy_kind == 2) {
            pid.reset();
        } else {
            aimd.reset();
        }
    }
};

struct PyAdaptiveLaneController {
    PyObject_HEAD
    PyObject* lane;
    PyObject* engine;
    std::atomic<AdaptiveLaneState*> state;
};

int adapt_lane_traverse(PyAdaptiveLaneController* self, visitproc visit, void* arg) {
    Py_VISIT(Py_TYPE(reinterpret_cast<PyObject*>(self)));
    Py_VISIT(self->lane);
    Py_VISIT(self->engine);
    return 0;
}

int adapt_lane_clear(PyAdaptiveLaneController* self) {
    Py_CLEAR(self->lane);
    Py_CLEAR(self->engine);
    return 0;
}

void adapt_lane_dealloc(PyAdaptiveLaneController* self) {
    PyObject_GC_UnTrack(self);
    auto* st = self->state.exchange(nullptr, std::memory_order_acq_rel);
    delete st;
    Py_CLEAR(self->lane);
    Py_CLEAR(self->engine);
    PyTypeObject* tp = Py_TYPE(reinterpret_cast<PyObject*>(self));
    slc_ctrl_type_free(tp, reinterpret_cast<PyObject*>(self));
    Py_DECREF(tp);
}

PyObject* adapt_lane_new(PyTypeObject* type, PyObject* Py_UNUSED(args), PyObject* Py_UNUSED(kwds)) {
    auto* self = reinterpret_cast<PyAdaptiveLaneController*>(slc_ctrl_type_alloc(type, 0));
    if (self != nullptr) {
        self->lane = nullptr;
        self->engine = nullptr;
        new (&self->state) std::atomic<AdaptiveLaneState*>(nullptr);
    }
    return reinterpret_cast<PyObject*>(self);
}

int adapt_lane_init(PyAdaptiveLaneController* self, PyObject* args, PyObject* kwds) {
    static char* kwlist[] = {
        const_cast<char*>("lane"),
        const_cast<char*>("min_limit"),
        const_cast<char*>("max_limit"),
        const_cast<char*>("fast_reserve_num"),
        const_cast<char*>("fast_reserve_den"),
        const_cast<char*>("min_interval_ns"),
        const_cast<char*>("signal"),
        const_cast<char*>("use_wait_latency"),
        const_cast<char*>("combine_mode"),
        const_cast<char*>("engine"),
        const_cast<char*>("use_engine_latency"),
        const_cast<char*>("policy"),
        const_cast<char*>("target_latency_us"),
        const_cast<char*>("min_utilization"),
        const_cast<char*>("min_samples"),
        const_cast<char*>("step_up"),
        const_cast<char*>("backoff_ratio"),
        nullptr
    };
    PyObject* lane_obj = nullptr;
    unsigned int min_limit = 1u;
    PyObject* max_limit_obj = Py_None;
    unsigned int fast_reserve_num = 0u;
    unsigned int fast_reserve_den = 1u;
    unsigned long long min_interval_ns = 0ULL;
    const char* signal_str = "p99_us";
    int use_wait_latency = 0;
    const char* combine_str = "independent_sum";
    PyObject* engine_obj = Py_None;
    int use_engine_latency = 0;
    const char* policy_str = "aimd";
    double target_latency_us = 5000.0;
    double min_utilization = 0.5;
    unsigned long long min_samples = 16ULL;
    unsigned long long step_up = 1ULL;
    double backoff_ratio = 0.9;

    if (self->state.load(std::memory_order_acquire) != nullptr) {
        PyErr_SetString(PyExc_RuntimeError, "AdaptiveLaneController is already initialized");
        return -1;
    }
    if (!PyArg_ParseTupleAndKeywords(
            args, kwds, "O|IOIIKspsOpsddKKd:AdaptiveLaneController", kwlist,
            &lane_obj, &min_limit, &max_limit_obj,
            &fast_reserve_num, &fast_reserve_den, &min_interval_ns,
            &signal_str, &use_wait_latency, &combine_str,
            &engine_obj, &use_engine_latency, &policy_str,
            &target_latency_us, &min_utilization, &min_samples,
            &step_up, &backoff_ratio)) {
        return -1;
    }

    sluice::control::LatencySignal sig = sluice::control::LatencySignal::p99_us;
    sluice::control::CombineMode cmode = sluice::control::CombineMode::independent_sum;
    int pkind = 0;
    if (!parse_latency_signal(signal_str, &sig)) {
        PyErr_SetString(PyExc_ValueError, "signal must be 'mean_us', 'p50_us', 'p90_us', 'p95_us', or 'p99_us'");
        return -1;
    }
    if (!parse_combine_mode(combine_str, &cmode)) {
        PyErr_SetString(PyExc_ValueError, "combine_mode must be 'independent_sum' or 'pooled_mix'");
        return -1;
    }
    if (!parse_policy_kind(policy_str, &pkind)) {
        PyErr_SetString(PyExc_ValueError, "policy must be 'aimd', 'gradient', or 'pid'");
        return -1;
    }
    if (min_limit == 0u || fast_reserve_den == 0u || fast_reserve_num > fast_reserve_den) {
        PyErr_SetString(PyExc_ValueError, "invalid AdaptiveLaneController bounds or fast_reserve ratio");
        return -1;
    }
    if (use_engine_latency && (engine_obj == nullptr || engine_obj == Py_None)) {
        PyErr_SetString(PyExc_ValueError, "use_engine_latency=True requires engine");
        return -1;
    }
    if (!std::isfinite(target_latency_us) || target_latency_us <= 0.0 ||
        !std::isfinite(min_utilization) || min_utilization < 0.0 || min_utilization > 1.0 ||
        !std::isfinite(backoff_ratio) || backoff_ratio <= 0.0 || backoff_ratio >= 1.0 ||
        step_up == 0ULL) {
        PyErr_SetString(PyExc_ValueError, "invalid policy parameters");
        return -1;
    }

    ControlModState* mod_st = state_from_obj(reinterpret_cast<PyObject*>(self));
    const slc_py_c_api_t* api = ctrl_get_c_api(mod_st);
    if (api == nullptr) {
        return -1;
    }

    slc_lane_stats_t ls{};
    slc_latency_hist_t lane_wait{};
    slc_latency_hist_t lane_exec{};
    int has_lane_lat = 0;
    if (api->snapshot_lane(lane_obj, &ls, &lane_wait, &lane_exec, &has_lane_lat) < 0) {
        return -1;
    }

    uint32_t max_limit = ls.capacity_k;
    if (max_limit_obj != nullptr && max_limit_obj != Py_None) {
        const unsigned long long v = PyLong_AsUnsignedLongLong(max_limit_obj);
        if (v == static_cast<unsigned long long>(-1) && PyErr_Occurred()) {
            return -1;
        }
        if (v > static_cast<unsigned long long>(UINT32_MAX)) {
            PyErr_SetString(PyExc_ValueError, "max_limit exceeds uint32 range");
            return -1;
        }
        max_limit = static_cast<uint32_t>(v);
    }
    if (max_limit < min_limit || max_limit > ls.capacity_k) {
        PyErr_SetString(PyExc_ValueError, "max_limit must satisfy min_limit <= max_limit <= lane.capacity_k");
        return -1;
    }

    slc_latency_hist_t init_exec{};
    slc_latency_hist_t init_wait{};
    if (use_engine_latency) {
        slc_engine_stats_t es{};
        slc_latency_hist_t eng_qwait{};
        slc_latency_hist_t eng_exec{};
        int has_eng_lat = 0;
        uint64_t dropped = 0u;
        int has_drop = 0;
        if (api->snapshot_engine(engine_obj, &es, &eng_qwait, &eng_exec, &has_eng_lat,
                                 &dropped, &has_drop) < 0) {
            return -1;
        }
        if (!has_eng_lat) {
            PyErr_SetString(PyExc_ValueError, "Engine must have enable_latency_hist=True");
            return -1;
        }
        init_exec = eng_exec;
        init_wait = eng_qwait;
    } else {
        if (!has_lane_lat) {
            PyErr_SetString(PyExc_ValueError, "ResourceLane must have enable_latency_hist=True");
            return -1;
        }
        init_exec = lane_exec;
        init_wait = lane_wait;
    }

    auto* st = new (std::nothrow) AdaptiveLaneState();
    if (st == nullptr) {
        PyErr_NoMemory();
        return -1;
    }
    st->policy_kind = pkind;
    if (pkind == 0) {
        sluice::control::AimdConfig ac{};
        ac.target_latency_us = target_latency_us;
        ac.min_utilization = min_utilization;
        ac.min_samples = static_cast<uint64_t>(min_samples);
        ac.step_up = static_cast<uint64_t>(step_up);
        ac.backoff_den = 1000u;
        uint64_t bnum = 0u;
        (void)safe_round_to_u64(backoff_ratio * 1000.0, &bnum);
        if (bnum == 0u) bnum = 1u;
        if (bnum >= ac.backoff_den) bnum = ac.backoff_den - 1u;
        ac.backoff_num = bnum;
        if (!st->aimd.init(ac)) {
            delete st;
            PyErr_SetString(PyExc_ValueError, "invalid AimdConfig");
            return -1;
        }
    } else if (pkind == 1) {
        sluice::control::GradientConfig gc{};
        gc.min_samples = static_cast<uint64_t>(min_samples);
        gc.min_utilization = min_utilization;
        if (!st->gradient.init(gc)) {
            delete st;
            PyErr_SetString(PyExc_ValueError, "invalid GradientConfig");
            return -1;
        }
    } else {
        sluice::control::PidConfig pc{};
        pc.target_latency_us = target_latency_us;
        pc.min_limit = min_limit;
        pc.max_limit = max_limit;
        pc.initial_limit = (ls.active_limit_k > 0u) ? ls.active_limit_k : ls.capacity_k;
        if (!st->pid.init(pc)) {
            delete st;
            PyErr_SetString(PyExc_ValueError, "invalid PidConfig");
            return -1;
        }
    }

    st->min_limit = min_limit;
    st->max_limit = max_limit;
    st->fast_reserve_num = fast_reserve_num;
    st->fast_reserve_den = fast_reserve_den;
    st->min_interval_ns = static_cast<uint64_t>(min_interval_ns);
    st->signal = sig;
    st->use_wait_latency = (use_wait_latency != 0);
    st->combine_mode = cmode;
    st->use_engine_latency = (use_engine_latency != 0);
    st->prev_exec_hist = init_exec;
    st->prev_wait_hist = init_wait;
    st->prev_overloaded = ls.total_overloaded;
    st->prev_deadline_expired = ls.total_deadline_expired;
    st->stats.current_limit = (ls.active_limit_k > 0u) ? ls.active_limit_k : ls.capacity_k;
    st->stats.prev_limit = st->stats.current_limit;
    st->stats.min_limit = min_limit;
    st->stats.max_limit = max_limit;
    st->stats.fast_reserve = ls.fast_reserve_k;

    bool already = false;
    Py_BEGIN_CRITICAL_SECTION(self);
    if (self->state.load(std::memory_order_relaxed) != nullptr) {
        already = true;
    } else {
        self->lane = Py_NewRef(lane_obj);
        self->engine = (engine_obj != nullptr && engine_obj != Py_None) ? Py_NewRef(engine_obj) : nullptr;
        self->state.store(st, std::memory_order_release);
    }
    Py_END_CRITICAL_SECTION();

    if (already) {
        delete st;
        PyErr_SetString(PyExc_RuntimeError, "AdaptiveLaneController is already initialized");
        return -1;
    }
    return 0;
}

PyObject* adapt_lane_step(PyAdaptiveLaneController* self, PyObject* args, PyObject* kwds) {
    static char* kwlist[] = {const_cast<char*>("now_ns"), nullptr};
    PyObject* now_obj = Py_None;
    auto* st = self->state.load(std::memory_order_acquire);
    if (st == nullptr || self->lane == nullptr) {
        PyErr_SetString(PyExc_RuntimeError, "AdaptiveLaneController is not initialized");
        return nullptr;
    }
    if (!PyArg_ParseTupleAndKeywords(args, kwds, "|O:step", kwlist, &now_obj)) {
        return nullptr;
    }
    uint64_t now_ns = 0u;
    if (parse_optional_now_ns(now_obj, &now_ns) < 0) {
        return nullptr;
    }
    if (!sluice::control::detail::check_actuator_thread_context()) {
        PyErr_SetString(PyExc_RuntimeError, "cannot call AdaptiveLaneController.step() from wake_fn or TimerHeap thread");
        return nullptr;
    }

    ControlModState* mod_st = state_from_obj(reinterpret_cast<PyObject*>(self));
    const slc_py_c_api_t* api = ctrl_get_c_api(mod_st);
    if (api == nullptr) {
        return nullptr;
    }

    bool throttled = false;
    uint32_t throttled_lim = 0u;
    uint32_t throttled_res = 0u;
    double throttled_obs = 0.0;
    {
        std::lock_guard<std::mutex> lk(st->mu);
        if (st->has_stepped && st->min_interval_ns > 0u &&
            (now_ns < st->last_step_ns || (now_ns - st->last_step_ns) < st->min_interval_ns)) {
            ++st->stats.total_throttled;
            throttled = true;
            throttled_lim = static_cast<uint32_t>(st->stats.current_limit);
            throttled_res = static_cast<uint32_t>(st->stats.fast_reserve);
            throttled_obs = st->stats.observed_latency_us;
        }
    }
    if (throttled) {
        PyObject* d = PyDict_New();
        if (d == nullptr) {
            return nullptr;
        }
        if (ctrl_dict_set_bool(d, "applied", false) < 0 ||
            ctrl_dict_set_bool(d, "throttled", true) < 0 ||
            dict_set_u64(d, "prev_limit", throttled_lim) < 0 ||
            dict_set_u64(d, "new_limit", throttled_lim) < 0 ||
            dict_set_u64(d, "new_fast_reserve", throttled_res) < 0 ||
            ctrl_dict_set_double(d, "observed_latency_us", throttled_obs) < 0 ||
            dict_set_u64(d, "delta_samples", 0u) < 0 ||
            dict_set_u64(d, "delta_overloaded", 0u) < 0 ||
            dict_set_u64(d, "delta_deadline_expired", 0u) < 0) {
            Py_DECREF(d);
            return nullptr;
        }
        return d;
    }

    slc_lane_stats_t ls{};
    slc_latency_hist_t cur_wait{};
    slc_latency_hist_t cur_exec{};
    int has_lane_lat = 0;
    if (api->snapshot_lane(self->lane, &ls, &cur_wait, &cur_exec, &has_lane_lat) < 0) {
        return nullptr;
    }
    if (st->use_engine_latency) {
        slc_engine_stats_t es{};
        int has_eng_lat = 0;
        uint64_t dropped = 0u;
        int has_drop = 0;
        if (api->snapshot_engine(self->engine, &es, &cur_wait, &cur_exec, &has_eng_lat,
                                 &dropped, &has_drop) < 0) {
            return nullptr;
        }
        if (!has_eng_lat) {
            PyErr_SetString(PyExc_RuntimeError, "Engine latency histograms are disabled");
            return nullptr;
        }
    } else if (!has_lane_lat) {
        PyErr_SetString(PyExc_RuntimeError, "ResourceLane latency histograms are disabled");
        return nullptr;
    }

    sluice::control::AdaptiveLaneStep out{};
    uint32_t eff_min = 1u;
    uint32_t eff_max = 1u;
    bool need_apply = false;
    {
        std::lock_guard<std::mutex> lk(st->mu);
        const auto exec_delta = sluice::control::HistogramDelta::diff(st->prev_exec_hist, cur_exec);
        uint64_t effective_samples = exec_delta.count;
        double obs_us = sluice::control::extract_latency_signal(exec_delta, st->signal);
        if (st->use_wait_latency) {
            const auto wait_delta = sluice::control::HistogramDelta::diff(st->prev_wait_hist, cur_wait);
            obs_us = sluice::control::extract_combined_latency_signal(
                wait_delta, exec_delta, st->signal, st->combine_mode, effective_samples);
        }
        const uint64_t d_overload =
            sluice::control::detail::sat_sub_u64(ls.total_overloaded, st->prev_overloaded);
        const uint64_t d_expired =
            sluice::control::detail::sat_sub_u64(ls.total_deadline_expired, st->prev_deadline_expired);

        st->prev_exec_hist = cur_exec;
        st->prev_wait_hist = cur_wait;
        st->prev_overloaded = ls.total_overloaded;
        st->prev_deadline_expired = ls.total_deadline_expired;
        st->last_step_ns = now_ns;
        st->has_stepped = true;

        eff_max = (st->max_limit <= ls.capacity_k) ? st->max_limit : ls.capacity_k;
        eff_min = (st->min_limit <= eff_max) ? st->min_limit : eff_max;
        const uint32_t cur_limit = (ls.active_limit_k > 0u) ? ls.active_limit_k : ls.capacity_k;
        const double inflight = static_cast<double>(ls.active_permits) +
                                static_cast<double>(ls.queued_fast) +
                                static_cast<double>(ls.queued_slow);
        const double util = (cur_limit > 0u) ? (inflight / static_cast<double>(cur_limit)) : 0.0;

        sluice::control::PolicySample ps{};
        ps.observed_latency_us = obs_us;
        ps.sample_count = effective_samples;
        ps.utilization = util;
        ps.delta_overloaded = d_overload;
        ps.delta_deadline_expired = d_expired;
        ps.current_limit = cur_limit;
        ps.min_limit = eff_min;
        ps.max_limit = eff_max;

        const uint32_t new_limit = static_cast<uint32_t>(
            sluice::control::detail::clamp_u64(st->compute_policy(ps), eff_min, eff_max));
        uint32_t new_reserve = static_cast<uint32_t>(
            sluice::control::detail::mul_ratio_floor_sat(
                new_limit, st->fast_reserve_num, st->fast_reserve_den));
        if (new_reserve > new_limit) {
            new_reserve = new_limit;
        }

        out.prev_limit = cur_limit;
        out.new_limit = new_limit;
        out.new_fast_reserve = new_reserve;
        out.observed_latency_us = obs_us;
        out.delta_samples = effective_samples;
        out.delta_overloaded = d_overload;
        out.delta_deadline_expired = d_expired;
        need_apply = (new_limit != ls.active_limit_k || new_reserve != ls.fast_reserve_k);
    }

    if (need_apply) {
        PyObject* ret = PyObject_CallMethod(
            self->lane, "set_limit", "II",
            static_cast<unsigned int>(out.new_limit),
            static_cast<unsigned int>(out.new_fast_reserve));
        if (ret == nullptr) {
            return nullptr;
        }
        Py_DECREF(ret);
        out.applied = true;
    }

    {
        std::lock_guard<std::mutex> lk(st->mu);
        if (out.applied) {
            ++st->stats.total_applied;
            if (out.new_limit > out.prev_limit) {
                ++st->stats.total_increases;
            } else if (out.new_limit < out.prev_limit) {
                ++st->stats.total_decreases;
            }
        }
        ++st->stats.total_steps;
        st->stats.prev_limit = out.prev_limit;
        st->stats.current_limit = out.new_limit;
        st->stats.min_limit = eff_min;
        st->stats.max_limit = eff_max;
        st->stats.fast_reserve = out.new_fast_reserve;
        st->stats.observed_latency_us = out.observed_latency_us;
        st->stats.delta_samples = out.delta_samples;
        st->stats.delta_overloaded = out.delta_overloaded;
        st->stats.delta_deadline_expired = out.delta_deadline_expired;
    }

    PyObject* d = PyDict_New();
    if (d == nullptr) {
        return nullptr;
    }
    if (ctrl_dict_set_bool(d, "applied", out.applied) < 0 ||
        ctrl_dict_set_bool(d, "throttled", out.throttled) < 0 ||
        dict_set_u64(d, "prev_limit", out.prev_limit) < 0 ||
        dict_set_u64(d, "new_limit", out.new_limit) < 0 ||
        dict_set_u64(d, "new_fast_reserve", out.new_fast_reserve) < 0 ||
        ctrl_dict_set_double(d, "observed_latency_us", out.observed_latency_us) < 0 ||
        dict_set_u64(d, "delta_samples", out.delta_samples) < 0 ||
        dict_set_u64(d, "delta_overloaded", out.delta_overloaded) < 0 ||
        dict_set_u64(d, "delta_deadline_expired", out.delta_deadline_expired) < 0) {
        Py_DECREF(d);
        return nullptr;
    }
    return d;
}

PyObject* adapt_lane_stats(PyAdaptiveLaneController* self, PyObject* Py_UNUSED(ignored)) {
    auto* st = self->state.load(std::memory_order_acquire);
    if (st == nullptr) {
        PyErr_SetString(PyExc_RuntimeError, "AdaptiveLaneController is not initialized");
        return nullptr;
    }
    sluice::control::AdaptiveControllerStats s{};
    {
        std::lock_guard<std::mutex> lk(st->mu);
        s = st->stats;
    }
    return build_adaptive_stats_dict(s);
}

PyObject* adapt_lane_reset(PyAdaptiveLaneController* self, PyObject* Py_UNUSED(ignored)) {
    auto* st = self->state.load(std::memory_order_acquire);
    if (st == nullptr) {
        PyErr_SetString(PyExc_RuntimeError, "AdaptiveLaneController is not initialized");
        return nullptr;
    }
    {
        std::lock_guard<std::mutex> lk(st->mu);
        st->reset_policy();
        st->has_stepped = false;
        st->last_step_ns = 0u;
        st->stats.delta_samples = 0u;
        st->stats.delta_overloaded = 0u;
        st->stats.delta_deadline_expired = 0u;
        st->stats.observed_latency_us = 0.0;
        st->stats.total_steps = 0u;
        st->stats.total_applied = 0u;
        st->stats.total_increases = 0u;
        st->stats.total_decreases = 0u;
        st->stats.total_throttled = 0u;
    }
    Py_RETURN_NONE;
}

PyMethodDef adapt_lane_methods[] = {
    {"step", SLC_CTRL_CFUNC(adapt_lane_step), METH_VARARGS | METH_KEYWORDS,
     "Execute one closed-loop control step on the bound ResourceLane -> AdaptiveLaneStepDict"},
    {"stats", SLC_CTRL_CFUNC(adapt_lane_stats), METH_NOARGS,
     "Return cumulative AdaptiveControllerStats dict"},
    {"reset", SLC_CTRL_CFUNC(adapt_lane_reset), METH_NOARGS,
     "Reset policy state and cumulative step counters"},
    {nullptr, nullptr, 0, nullptr}
};

PyType_Slot adapt_lane_slots[] = {
    {Py_tp_doc, const_cast<char*>("Closed-loop AdaptiveLaneController actuator for ResourceLane.set_limit()")},
    {Py_tp_new, reinterpret_cast<void*>(adapt_lane_new)},
    {Py_tp_init, reinterpret_cast<void*>(adapt_lane_init)},
    {Py_tp_dealloc, reinterpret_cast<void*>(adapt_lane_dealloc)},
    {Py_tp_traverse, reinterpret_cast<void*>(adapt_lane_traverse)},
    {Py_tp_clear, reinterpret_cast<void*>(adapt_lane_clear)},
    {Py_tp_methods, adapt_lane_methods},
    {0, nullptr}
};

PyType_Spec adaptive_lane_spec = {
    "sluice._control_ext.AdaptiveLaneController",
    sizeof(PyAdaptiveLaneController),
    0,
    SLC_CTRL_BASE_TPFLAGS,
    adapt_lane_slots
};

struct AdaptiveGateState {
    std::mutex mu;
    int policy_kind = 0; // 0=aimd, 1=gradient, 2=pid
    sluice::control::AimdPolicy aimd;
    sluice::control::GradientPolicy gradient;
    sluice::control::PidPolicy pid;
    int64_t min_budget_bytes = 1;
    int64_t max_budget_bytes = 1;
    int64_t fast_reserve_num = 0;
    int64_t fast_reserve_den = 1;
    int64_t unit_quantum_bytes = 1;
    uint64_t min_interval_ns = 0u;
    sluice::control::LatencySignal signal = sluice::control::LatencySignal::p99_us;
    bool include_wait_latency = true;
    sluice::control::CombineMode combine_mode = sluice::control::CombineMode::independent_sum;
    bool use_engine_exec_latency = true;
    slc_latency_hist_t prev_wait_hist{};
    slc_latency_hist_t prev_engine_exec_hist{};
    uint64_t prev_overloaded = 0u;
    uint64_t prev_deadline_expired = 0u;
    uint64_t last_step_ns = 0u;
    sluice::control::AdaptiveControllerStats stats{};
    bool has_stepped = false;

    uint64_t compute_policy(const sluice::control::PolicySample& ps) noexcept {
        if (policy_kind == 1) {
            return gradient.compute(ps);
        }
        if (policy_kind == 2) {
            return pid.compute(ps);
        }
        return aimd.compute(ps);
    }

    void reset_policy() noexcept {
        if (policy_kind == 1) {
            gradient.reset();
        } else if (policy_kind == 2) {
            pid.reset();
        } else {
            aimd.reset();
        }
    }
};

struct PyAdaptiveGateController {
    PyObject_HEAD
    PyObject* gate;
    PyObject* engine;
    std::atomic<AdaptiveGateState*> state;
};

int adapt_gate_traverse(PyAdaptiveGateController* self, visitproc visit, void* arg) {
    Py_VISIT(Py_TYPE(reinterpret_cast<PyObject*>(self)));
    Py_VISIT(self->gate);
    Py_VISIT(self->engine);
    return 0;
}

int adapt_gate_clear(PyAdaptiveGateController* self) {
    Py_CLEAR(self->gate);
    Py_CLEAR(self->engine);
    return 0;
}

void adapt_gate_dealloc(PyAdaptiveGateController* self) {
    PyObject_GC_UnTrack(self);
    auto* st = self->state.exchange(nullptr, std::memory_order_acq_rel);
    delete st;
    Py_CLEAR(self->gate);
    Py_CLEAR(self->engine);
    PyTypeObject* tp = Py_TYPE(reinterpret_cast<PyObject*>(self));
    slc_ctrl_type_free(tp, reinterpret_cast<PyObject*>(self));
    Py_DECREF(tp);
}

PyObject* adapt_gate_new(PyTypeObject* type, PyObject* Py_UNUSED(args), PyObject* Py_UNUSED(kwds)) {
    auto* self = reinterpret_cast<PyAdaptiveGateController*>(slc_ctrl_type_alloc(type, 0));
    if (self != nullptr) {
        self->gate = nullptr;
        self->engine = nullptr;
        new (&self->state) std::atomic<AdaptiveGateState*>(nullptr);
    }
    return reinterpret_cast<PyObject*>(self);
}

int adapt_gate_init(PyAdaptiveGateController* self, PyObject* args, PyObject* kwds) {
    static char* kwlist[] = {
        const_cast<char*>("gate"),
        const_cast<char*>("min_budget_bytes"),
        const_cast<char*>("max_budget_bytes"),
        const_cast<char*>("fast_reserve_num"),
        const_cast<char*>("fast_reserve_den"),
        const_cast<char*>("unit_quantum_bytes"),
        const_cast<char*>("min_interval_ns"),
        const_cast<char*>("signal"),
        const_cast<char*>("include_wait_latency"),
        const_cast<char*>("combine_mode"),
        const_cast<char*>("engine"),
        const_cast<char*>("use_engine_exec_latency"),
        const_cast<char*>("policy"),
        const_cast<char*>("target_latency_us"),
        const_cast<char*>("min_utilization"),
        const_cast<char*>("min_samples"),
        const_cast<char*>("step_up"),
        const_cast<char*>("backoff_ratio"),
        nullptr
    };
    PyObject* gate_obj = nullptr;
    long long min_budget_bytes = 0LL;
    long long max_budget_bytes = 0LL;
    long long fast_reserve_num = 0LL;
    long long fast_reserve_den = 1LL;
    long long unit_quantum_bytes = 1LL;
    unsigned long long min_interval_ns = 0ULL;
    const char* signal_str = "p99_us";
    int include_wait_latency = 1;
    const char* combine_str = "independent_sum";
    PyObject* engine_obj = Py_None;
    int use_engine_exec_latency = 1;
    const char* policy_str = "aimd";
    double target_latency_us = 5000.0;
    double min_utilization = 0.5;
    unsigned long long min_samples = 16ULL;
    unsigned long long step_up = 1ULL;
    double backoff_ratio = 0.9;

    if (self->state.load(std::memory_order_acquire) != nullptr) {
        PyErr_SetString(PyExc_RuntimeError, "AdaptiveGateController is already initialized");
        return -1;
    }
    if (!PyArg_ParseTupleAndKeywords(
            args, kwds, "OLL|LLLKspsOpsddKKd:AdaptiveGateController", kwlist,
            &gate_obj, &min_budget_bytes, &max_budget_bytes,
            &fast_reserve_num, &fast_reserve_den, &unit_quantum_bytes, &min_interval_ns,
            &signal_str, &include_wait_latency, &combine_str,
            &engine_obj, &use_engine_exec_latency, &policy_str,
            &target_latency_us, &min_utilization, &min_samples,
            &step_up, &backoff_ratio)) {
        return -1;
    }

    sluice::control::LatencySignal sig = sluice::control::LatencySignal::p99_us;
    sluice::control::CombineMode cmode = sluice::control::CombineMode::independent_sum;
    int pkind = 0;
    if (!parse_latency_signal(signal_str, &sig)) {
        PyErr_SetString(PyExc_ValueError, "signal must be 'mean_us', 'p50_us', 'p90_us', 'p95_us', or 'p99_us'");
        return -1;
    }
    if (!parse_combine_mode(combine_str, &cmode)) {
        PyErr_SetString(PyExc_ValueError, "combine_mode must be 'independent_sum' or 'pooled_mix'");
        return -1;
    }
    if (!parse_policy_kind(policy_str, &pkind)) {
        PyErr_SetString(PyExc_ValueError, "policy must be 'aimd', 'gradient', or 'pid'");
        return -1;
    }
    if (min_budget_bytes <= 0LL || max_budget_bytes < min_budget_bytes ||
        fast_reserve_den <= 0LL || fast_reserve_num < 0LL ||
        fast_reserve_num > fast_reserve_den || unit_quantum_bytes <= 0LL) {
        PyErr_SetString(PyExc_ValueError, "invalid AdaptiveGateController budget bounds or quantum");
        return -1;
    }
    const bool has_engine = (engine_obj != nullptr && engine_obj != Py_None);
    if (!include_wait_latency && !(has_engine && use_engine_exec_latency)) {
        PyErr_SetString(PyExc_ValueError, "AdaptiveGateController requires include_wait_latency=True or an engine with use_engine_exec_latency=True");
        return -1;
    }
    if (!std::isfinite(target_latency_us) || target_latency_us <= 0.0 ||
        !std::isfinite(min_utilization) || min_utilization < 0.0 || min_utilization > 1.0 ||
        !std::isfinite(backoff_ratio) || backoff_ratio <= 0.0 || backoff_ratio >= 1.0 ||
        step_up == 0ULL) {
        PyErr_SetString(PyExc_ValueError, "invalid policy parameters");
        return -1;
    }

    ControlModState* mod_st = state_from_obj(reinterpret_cast<PyObject*>(self));
    const slc_py_c_api_t* api = ctrl_get_c_api(mod_st);
    if (api == nullptr) {
        return -1;
    }

    slc_gate_stats_t gs{};
    slc_latency_hist_t gate_wait{};
    int has_gate_lat = 0;
    if (api->snapshot_gate(gate_obj, &gs, &gate_wait, &has_gate_lat) < 0) {
        return -1;
    }
    if (include_wait_latency && !has_gate_lat) {
        PyErr_SetString(PyExc_ValueError, "ByteGate must have enable_latency_hist=True");
        return -1;
    }

    slc_latency_hist_t eng_exec{};
    if (has_engine && use_engine_exec_latency) {
        slc_engine_stats_t es{};
        slc_latency_hist_t eng_qwait{};
        int has_eng_lat = 0;
        uint64_t dropped = 0u;
        int has_drop = 0;
        if (api->snapshot_engine(engine_obj, &es, &eng_qwait, &eng_exec, &has_eng_lat,
                                 &dropped, &has_drop) < 0) {
            return -1;
        }
        if (!has_eng_lat) {
            PyErr_SetString(PyExc_ValueError, "Engine must have enable_latency_hist=True");
            return -1;
        }
    }

    auto* st = new (std::nothrow) AdaptiveGateState();
    if (st == nullptr) {
        PyErr_NoMemory();
        return -1;
    }
    st->policy_kind = pkind;
    const uint64_t quantum = (unit_quantum_bytes > 1LL)
                                 ? static_cast<uint64_t>(unit_quantum_bytes)
                                 : 1u;
    const uint64_t min_q = (static_cast<uint64_t>(min_budget_bytes) / quantum > 0u)
                               ? (static_cast<uint64_t>(min_budget_bytes) / quantum)
                               : 1u;
    const uint64_t max_q_raw = static_cast<uint64_t>(max_budget_bytes) / quantum;
    const uint64_t max_q = (max_q_raw >= min_q) ? max_q_raw : min_q;
    const uint64_t init_q = sluice::control::detail::clamp_u64(
        (gs.total_bytes > 0 ? static_cast<uint64_t>(gs.total_bytes) : static_cast<uint64_t>(min_budget_bytes)) / quantum,
        min_q, max_q);

    if (pkind == 0) {
        sluice::control::AimdConfig ac{};
        ac.target_latency_us = target_latency_us;
        ac.min_utilization = min_utilization;
        ac.min_samples = static_cast<uint64_t>(min_samples);
        ac.step_up = static_cast<uint64_t>(step_up);
        ac.backoff_den = 1000u;
        uint64_t bnum = 0u;
        (void)safe_round_to_u64(backoff_ratio * 1000.0, &bnum);
        if (bnum == 0u) bnum = 1u;
        if (bnum >= ac.backoff_den) bnum = ac.backoff_den - 1u;
        ac.backoff_num = bnum;
        if (!st->aimd.init(ac)) {
            delete st;
            PyErr_SetString(PyExc_ValueError, "invalid AimdConfig");
            return -1;
        }
    } else if (pkind == 1) {
        sluice::control::GradientConfig gc{};
        gc.min_samples = static_cast<uint64_t>(min_samples);
        gc.min_utilization = min_utilization;
        if (!st->gradient.init(gc)) {
            delete st;
            PyErr_SetString(PyExc_ValueError, "invalid GradientConfig");
            return -1;
        }
    } else {
        sluice::control::PidConfig pc{};
        pc.target_latency_us = target_latency_us;
        pc.min_limit = min_q;
        pc.max_limit = max_q;
        pc.initial_limit = init_q;
        if (!st->pid.init(pc)) {
            delete st;
            PyErr_SetString(PyExc_ValueError, "invalid PidConfig");
            return -1;
        }
    }

    st->min_budget_bytes = static_cast<int64_t>(min_budget_bytes);
    st->max_budget_bytes = static_cast<int64_t>(max_budget_bytes);
    st->fast_reserve_num = static_cast<int64_t>(fast_reserve_num);
    st->fast_reserve_den = static_cast<int64_t>(fast_reserve_den);
    st->unit_quantum_bytes = static_cast<int64_t>(unit_quantum_bytes);
    st->min_interval_ns = static_cast<uint64_t>(min_interval_ns);
    st->signal = sig;
    st->include_wait_latency = (include_wait_latency != 0);
    st->combine_mode = cmode;
    st->use_engine_exec_latency = (use_engine_exec_latency != 0);
    st->prev_wait_hist = gate_wait;
    st->prev_engine_exec_hist = eng_exec;
    st->prev_overloaded = gs.total_overloaded;
    st->prev_deadline_expired = gs.total_deadline_expired;
    st->stats.current_limit = (gs.total_bytes > 0) ? static_cast<uint64_t>(gs.total_bytes) : 0u;
    st->stats.prev_limit = st->stats.current_limit;
    st->stats.min_limit = static_cast<uint64_t>(min_budget_bytes);
    st->stats.max_limit = static_cast<uint64_t>(max_budget_bytes);
    st->stats.fast_reserve = (gs.fast_reserve_bytes > 0) ? static_cast<uint64_t>(gs.fast_reserve_bytes) : 0u;

    bool already = false;
    Py_BEGIN_CRITICAL_SECTION(self);
    if (self->state.load(std::memory_order_relaxed) != nullptr) {
        already = true;
    } else {
        self->gate = Py_NewRef(gate_obj);
        self->engine = has_engine ? Py_NewRef(engine_obj) : nullptr;
        self->state.store(st, std::memory_order_release);
    }
    Py_END_CRITICAL_SECTION();

    if (already) {
        delete st;
        PyErr_SetString(PyExc_RuntimeError, "AdaptiveGateController is already initialized");
        return -1;
    }
    return 0;
}

PyObject* adapt_gate_step(PyAdaptiveGateController* self, PyObject* args, PyObject* kwds) {
    static char* kwlist[] = {const_cast<char*>("now_ns"), nullptr};
    PyObject* now_obj = Py_None;
    auto* st = self->state.load(std::memory_order_acquire);
    if (st == nullptr || self->gate == nullptr) {
        PyErr_SetString(PyExc_RuntimeError, "AdaptiveGateController is not initialized");
        return nullptr;
    }
    if (!PyArg_ParseTupleAndKeywords(args, kwds, "|O:step", kwlist, &now_obj)) {
        return nullptr;
    }
    uint64_t now_ns = 0u;
    if (parse_optional_now_ns(now_obj, &now_ns) < 0) {
        return nullptr;
    }
    if (!sluice::control::detail::check_actuator_thread_context()) {
        PyErr_SetString(PyExc_RuntimeError, "cannot call AdaptiveGateController.step() from wake_fn or TimerHeap thread");
        return nullptr;
    }

    ControlModState* mod_st = state_from_obj(reinterpret_cast<PyObject*>(self));
    const slc_py_c_api_t* api = ctrl_get_c_api(mod_st);
    if (api == nullptr) {
        return nullptr;
    }

    bool throttled = false;
    int64_t throttled_bud = 0;
    int64_t throttled_res = 0;
    double throttled_obs = 0.0;
    {
        std::lock_guard<std::mutex> lk(st->mu);
        if (st->has_stepped && st->min_interval_ns > 0u &&
            (now_ns < st->last_step_ns || (now_ns - st->last_step_ns) < st->min_interval_ns)) {
            ++st->stats.total_throttled;
            throttled = true;
            throttled_bud = static_cast<int64_t>(st->stats.current_limit);
            throttled_res = static_cast<int64_t>(st->stats.fast_reserve);
            throttled_obs = st->stats.observed_latency_us;
        }
    }
    if (throttled) {
        PyObject* d = PyDict_New();
        if (d == nullptr) {
            return nullptr;
        }
        if (ctrl_dict_set_bool(d, "applied", false) < 0 ||
            ctrl_dict_set_bool(d, "throttled", true) < 0 ||
            ctrl_dict_set_i64(d, "prev_budget_bytes", throttled_bud) < 0 ||
            ctrl_dict_set_i64(d, "new_budget_bytes", throttled_bud) < 0 ||
            ctrl_dict_set_i64(d, "new_fast_reserve_bytes", throttled_res) < 0 ||
            ctrl_dict_set_double(d, "observed_latency_us", throttled_obs) < 0 ||
            dict_set_u64(d, "delta_samples", 0u) < 0 ||
            dict_set_u64(d, "delta_overloaded", 0u) < 0 ||
            dict_set_u64(d, "delta_deadline_expired", 0u) < 0) {
            Py_DECREF(d);
            return nullptr;
        }
        return d;
    }

    slc_gate_stats_t gs{};
    slc_latency_hist_t cur_wait{};
    int has_gate_lat = 0;
    if (api->snapshot_gate(self->gate, &gs, &cur_wait, &has_gate_lat) < 0) {
        return nullptr;
    }
    const bool has_wait = st->include_wait_latency;
    const bool has_exec = (self->engine != nullptr && st->use_engine_exec_latency);
    if (has_wait && !has_gate_lat) {
        PyErr_SetString(PyExc_RuntimeError, "ByteGate latency histograms are disabled");
        return nullptr;
    }
    slc_latency_hist_t cur_exec{};
    if (has_exec) {
        slc_engine_stats_t es{};
        slc_latency_hist_t eng_qwait{};
        int has_eng_lat = 0;
        uint64_t dropped = 0u;
        int has_drop = 0;
        if (api->snapshot_engine(self->engine, &es, &eng_qwait, &cur_exec, &has_eng_lat,
                                 &dropped, &has_drop) < 0) {
            return nullptr;
        }
        if (!has_eng_lat) {
            PyErr_SetString(PyExc_RuntimeError, "Engine latency histograms are disabled");
            return nullptr;
        }
    }

    sluice::control::AdaptiveGateStep out{};
    bool need_apply = false;
    {
        std::lock_guard<std::mutex> lk(st->mu);
        sluice::control::HistogramDelta wait_delta{};
        sluice::control::HistogramDelta exec_delta{};
        if (has_wait) {
            wait_delta = sluice::control::HistogramDelta::diff(st->prev_wait_hist, cur_wait);
        }
        if (has_exec) {
            exec_delta = sluice::control::HistogramDelta::diff(st->prev_engine_exec_hist, cur_exec);
        }
        uint64_t effective_samples = 0u;
        double obs_us = 0.0;
        if (has_wait && has_exec) {
            obs_us = sluice::control::extract_combined_latency_signal(
                wait_delta, exec_delta, st->signal, st->combine_mode, effective_samples);
        } else if (has_wait) {
            effective_samples = wait_delta.count;
            obs_us = sluice::control::extract_latency_signal(wait_delta, st->signal);
        } else if (has_exec) {
            effective_samples = exec_delta.count;
            obs_us = sluice::control::extract_latency_signal(exec_delta, st->signal);
        }

        const uint64_t d_overload =
            sluice::control::detail::sat_sub_u64(gs.total_overloaded, st->prev_overloaded);
        const uint64_t d_expired =
            sluice::control::detail::sat_sub_u64(gs.total_deadline_expired, st->prev_deadline_expired);

        if (has_wait) {
            st->prev_wait_hist = cur_wait;
        }
        if (has_exec) {
            st->prev_engine_exec_hist = cur_exec;
        }
        st->prev_overloaded = gs.total_overloaded;
        st->prev_deadline_expired = gs.total_deadline_expired;
        st->last_step_ns = now_ns;
        st->has_stepped = true;

        const uint64_t cur_budget_u =
            (gs.total_bytes > 0) ? static_cast<uint64_t>(gs.total_bytes)
                                 : static_cast<uint64_t>(st->min_budget_bytes);
        const double inflight_bytes =
            static_cast<double>(gs.used_bytes > 0 ? gs.used_bytes : 0) +
            static_cast<double>(gs.queued_bytes > 0 ? gs.queued_bytes : 0);
        const double util =
            (gs.total_bytes > 0) ? (inflight_bytes / static_cast<double>(gs.total_bytes)) : 0.0;

        const uint64_t quantum = (st->unit_quantum_bytes > 1)
                                     ? static_cast<uint64_t>(st->unit_quantum_bytes)
                                     : 1u;
        const uint64_t min_q = (static_cast<uint64_t>(st->min_budget_bytes) / quantum > 0u)
                                   ? (static_cast<uint64_t>(st->min_budget_bytes) / quantum)
                                   : 1u;
        const uint64_t max_q_raw = static_cast<uint64_t>(st->max_budget_bytes) / quantum;
        const uint64_t max_q = (max_q_raw >= min_q) ? max_q_raw : min_q;
        const uint64_t cur_q = sluice::control::detail::clamp_u64(cur_budget_u / quantum, min_q, max_q);

        sluice::control::PolicySample ps{};
        ps.observed_latency_us = obs_us;
        ps.sample_count = effective_samples;
        ps.utilization = util;
        ps.delta_overloaded = d_overload;
        ps.delta_deadline_expired = d_expired;
        ps.current_limit = cur_q;
        ps.min_limit = min_q;
        ps.max_limit = max_q;

        const uint64_t next_q = sluice::control::detail::clamp_u64(st->compute_policy(ps), min_q, max_q);
        constexpr uint64_t kMaxI64U = static_cast<uint64_t>((std::numeric_limits<int64_t>::max)());
        const uint64_t raw_next =
            (quantum > 1u && next_q > (kMaxI64U / quantum)) ? kMaxI64U : (next_q * quantum);
        const int64_t new_budget = sluice::control::detail::clamp_i64(
            static_cast<int64_t>(sluice::control::detail::clamp_u64(
                raw_next,
                static_cast<uint64_t>(st->min_budget_bytes),
                static_cast<uint64_t>(st->max_budget_bytes))),
            st->min_budget_bytes,
            st->max_budget_bytes);
        const uint64_t raw_reserve = sluice::control::detail::mul_ratio_floor_sat(
            static_cast<uint64_t>(new_budget),
            static_cast<uint64_t>(st->fast_reserve_num),
            static_cast<uint64_t>(st->fast_reserve_den));
        const int64_t new_reserve = (raw_reserve > static_cast<uint64_t>(new_budget))
                                        ? new_budget
                                        : static_cast<int64_t>(raw_reserve);

        out.prev_budget_bytes = gs.total_bytes;
        out.new_budget_bytes = new_budget;
        out.new_fast_reserve_bytes = new_reserve;
        out.observed_latency_us = obs_us;
        out.delta_samples = effective_samples;
        out.delta_overloaded = d_overload;
        out.delta_deadline_expired = d_expired;
        need_apply = (new_budget != gs.total_bytes || new_reserve != gs.fast_reserve_bytes);
    }

    if (need_apply) {
        PyObject* ret = PyObject_CallMethod(
            self->gate, "set_budget", "LL",
            static_cast<long long>(out.new_budget_bytes),
            static_cast<long long>(out.new_fast_reserve_bytes));
        if (ret == nullptr) {
            return nullptr;
        }
        Py_DECREF(ret);
        out.applied = true;
    }

    {
        std::lock_guard<std::mutex> lk(st->mu);
        if (out.applied) {
            ++st->stats.total_applied;
            if (out.new_budget_bytes > out.prev_budget_bytes) {
                ++st->stats.total_increases;
            } else if (out.new_budget_bytes < out.prev_budget_bytes) {
                ++st->stats.total_decreases;
            }
        }
        ++st->stats.total_steps;
        st->stats.prev_limit = (out.prev_budget_bytes > 0) ? static_cast<uint64_t>(out.prev_budget_bytes) : 0u;
        st->stats.current_limit = static_cast<uint64_t>(out.new_budget_bytes);
        st->stats.min_limit = static_cast<uint64_t>(st->min_budget_bytes);
        st->stats.max_limit = static_cast<uint64_t>(st->max_budget_bytes);
        st->stats.fast_reserve = static_cast<uint64_t>(out.new_fast_reserve_bytes);
        st->stats.observed_latency_us = out.observed_latency_us;
        st->stats.delta_samples = out.delta_samples;
        st->stats.delta_overloaded = out.delta_overloaded;
        st->stats.delta_deadline_expired = out.delta_deadline_expired;
    }

    PyObject* d = PyDict_New();
    if (d == nullptr) {
        return nullptr;
    }
    if (ctrl_dict_set_bool(d, "applied", out.applied) < 0 ||
        ctrl_dict_set_bool(d, "throttled", out.throttled) < 0 ||
        ctrl_dict_set_i64(d, "prev_budget_bytes", out.prev_budget_bytes) < 0 ||
        ctrl_dict_set_i64(d, "new_budget_bytes", out.new_budget_bytes) < 0 ||
        ctrl_dict_set_i64(d, "new_fast_reserve_bytes", out.new_fast_reserve_bytes) < 0 ||
        ctrl_dict_set_double(d, "observed_latency_us", out.observed_latency_us) < 0 ||
        dict_set_u64(d, "delta_samples", out.delta_samples) < 0 ||
        dict_set_u64(d, "delta_overloaded", out.delta_overloaded) < 0 ||
        dict_set_u64(d, "delta_deadline_expired", out.delta_deadline_expired) < 0) {
        Py_DECREF(d);
        return nullptr;
    }
    return d;
}

PyObject* adapt_gate_stats(PyAdaptiveGateController* self, PyObject* Py_UNUSED(ignored)) {
    auto* st = self->state.load(std::memory_order_acquire);
    if (st == nullptr) {
        PyErr_SetString(PyExc_RuntimeError, "AdaptiveGateController is not initialized");
        return nullptr;
    }
    sluice::control::AdaptiveControllerStats s{};
    {
        std::lock_guard<std::mutex> lk(st->mu);
        s = st->stats;
    }
    return build_adaptive_stats_dict(s);
}

PyObject* adapt_gate_reset(PyAdaptiveGateController* self, PyObject* Py_UNUSED(ignored)) {
    auto* st = self->state.load(std::memory_order_acquire);
    if (st == nullptr) {
        PyErr_SetString(PyExc_RuntimeError, "AdaptiveGateController is not initialized");
        return nullptr;
    }
    {
        std::lock_guard<std::mutex> lk(st->mu);
        st->reset_policy();
        st->has_stepped = false;
        st->last_step_ns = 0u;
        st->stats.delta_samples = 0u;
        st->stats.delta_overloaded = 0u;
        st->stats.delta_deadline_expired = 0u;
        st->stats.observed_latency_us = 0.0;
        st->stats.total_steps = 0u;
        st->stats.total_applied = 0u;
        st->stats.total_increases = 0u;
        st->stats.total_decreases = 0u;
        st->stats.total_throttled = 0u;
    }
    Py_RETURN_NONE;
}

PyMethodDef adapt_gate_methods[] = {
    {"step", SLC_CTRL_CFUNC(adapt_gate_step), METH_VARARGS | METH_KEYWORDS,
     "Execute one closed-loop control step on the bound ByteGate -> AdaptiveGateStepDict"},
    {"stats", SLC_CTRL_CFUNC(adapt_gate_stats), METH_NOARGS,
     "Return cumulative AdaptiveControllerStats dict"},
    {"reset", SLC_CTRL_CFUNC(adapt_gate_reset), METH_NOARGS,
     "Reset policy state and cumulative step counters"},
    {nullptr, nullptr, 0, nullptr}
};

PyType_Slot adapt_gate_slots[] = {
    {Py_tp_doc, const_cast<char*>("Closed-loop AdaptiveGateController actuator for ByteGate.set_budget()")},
    {Py_tp_new, reinterpret_cast<void*>(adapt_gate_new)},
    {Py_tp_init, reinterpret_cast<void*>(adapt_gate_init)},
    {Py_tp_dealloc, reinterpret_cast<void*>(adapt_gate_dealloc)},
    {Py_tp_traverse, reinterpret_cast<void*>(adapt_gate_traverse)},
    {Py_tp_clear, reinterpret_cast<void*>(adapt_gate_clear)},
    {Py_tp_methods, adapt_gate_methods},
    {0, nullptr}
};

PyType_Spec adaptive_gate_spec = {
    "sluice._control_ext.AdaptiveGateController",
    sizeof(PyAdaptiveGateController),
    0,
    SLC_CTRL_BASE_TPFLAGS,
    adapt_gate_slots
};

/* ==========================================================================
 * PEP 489 Module Initialization
 * ========================================================================== */
int add_type(PyObject* mod, PyTypeObject** slot, PyType_Spec* spec, const char* name) {
    PyObject* tp = PyType_FromModuleAndSpec(mod, spec, nullptr);
    if (tp == nullptr) {
        return -1;
    }
    *slot = reinterpret_cast<PyTypeObject*>(tp);
    if (PyModule_AddObjectRef(mod, name, tp) < 0) {
        return -1;
    }
    return 0;
}

int control_mod_exec(PyObject* mod) {
    auto* st = static_cast<ControlModState*>(PyModule_GetState(mod));
    if (st == nullptr) {
        return -1;
    }
    new (&st->c_api) std::atomic<const slc_py_c_api_t*>(nullptr);
    if (add_type(mod, &st->gcra_type, &gcra_spec, "GcraRateLimiter") < 0 ||
        add_type(mod, &st->breaker_type, &breaker_spec, "CircuitBreaker") < 0 ||
        add_type(mod, &st->breaker_permit_type, &breaker_permit_spec, "BreakerPermit") < 0 ||
        add_type(mod, &st->retry_budget_type, &retry_budget_spec, "RetryBudget") < 0 ||
        add_type(mod, &st->aimd_type, &aimd_spec, "AimdPolicy") < 0 ||
        add_type(mod, &st->gradient_type, &gradient_spec, "GradientPolicy") < 0 ||
        add_type(mod, &st->adaptive_type, &adaptive_spec, "AdaptiveConcurrency") < 0 ||
        add_type(mod, &st->codel_type, &codel_spec, "CodelShedder") < 0 ||
        add_type(mod, &st->fair_quota_type, &fair_quota_spec, "WeightedFairQuota") < 0 ||
        add_type(mod, &st->pid_type, &pid_policy_spec, "PidPolicy") < 0 ||
        add_type(mod, &st->committer_ingress_type, &committer_ingress_spec, "CommitterIngressController") < 0 ||
        add_type(mod, &st->priority_shedder_type, &priority_shedder_spec, "PriorityLoadShedder") < 0 ||
        add_type(mod, &st->tenant_quota_type, &tenant_quota_spec, "TenantConcurrencyQuota") < 0 ||
        add_type(mod, &st->hedge_type, &hedge_spec, "HedgeController") < 0 ||
        add_type(mod, &st->adaptive_lane_type, &adaptive_lane_spec, "AdaptiveLaneController") < 0 ||
        add_type(mod, &st->adaptive_gate_type, &adaptive_gate_spec, "AdaptiveGateController") < 0) {
        return -1;
    }
    if (PyModule_AddObjectRef(mod, "TokenBucket",
                              reinterpret_cast<PyObject*>(st->gcra_type)) < 0 ||
        PyModule_AddIntConstant(mod, "FAIR_QUOTA_MAX_TENANTS",
                                static_cast<long>(kPyFairQuotaMaxTenants)) < 0) {
        return -1;
    }
    return 0;
}

int control_mod_traverse(PyObject* mod, visitproc visit, void* arg) {
    auto* st = static_cast<ControlModState*>(PyModule_GetState(mod));
    if (st == nullptr) {
        return 0;
    }
    Py_VISIT(st->gcra_type);
    Py_VISIT(st->breaker_type);
    Py_VISIT(st->breaker_permit_type);
    Py_VISIT(st->retry_budget_type);
    Py_VISIT(st->aimd_type);
    Py_VISIT(st->gradient_type);
    Py_VISIT(st->adaptive_type);
    Py_VISIT(st->codel_type);
    Py_VISIT(st->fair_quota_type);
    Py_VISIT(st->pid_type);
    Py_VISIT(st->committer_ingress_type);
    Py_VISIT(st->priority_shedder_type);
    Py_VISIT(st->tenant_quota_type);
    Py_VISIT(st->hedge_type);
    Py_VISIT(st->adaptive_lane_type);
    Py_VISIT(st->adaptive_gate_type);
    return 0;
}

int control_mod_clear(PyObject* mod) {
    auto* st = static_cast<ControlModState*>(PyModule_GetState(mod));
    if (st == nullptr) {
        return 0;
    }
    st->c_api.store(nullptr, std::memory_order_release);
    Py_CLEAR(st->gcra_type);
    Py_CLEAR(st->breaker_type);
    Py_CLEAR(st->breaker_permit_type);
    Py_CLEAR(st->retry_budget_type);
    Py_CLEAR(st->aimd_type);
    Py_CLEAR(st->gradient_type);
    Py_CLEAR(st->adaptive_type);
    Py_CLEAR(st->codel_type);
    Py_CLEAR(st->fair_quota_type);
    Py_CLEAR(st->pid_type);
    Py_CLEAR(st->committer_ingress_type);
    Py_CLEAR(st->priority_shedder_type);
    Py_CLEAR(st->tenant_quota_type);
    Py_CLEAR(st->hedge_type);
    Py_CLEAR(st->adaptive_lane_type);
    Py_CLEAR(st->adaptive_gate_type);
    return 0;
}

void control_mod_free(void* mod) {
    (void)control_mod_clear(static_cast<PyObject*>(mod));
}

PyModuleDef_Slot control_mod_slots[] = {
    {Py_mod_exec, reinterpret_cast<void*>(control_mod_exec)},
#ifdef Py_mod_multiple_interpreters
    {Py_mod_multiple_interpreters, Py_MOD_PER_INTERPRETER_GIL_SUPPORTED},
#endif
#ifdef Py_mod_gil
    {Py_mod_gil, Py_MOD_GIL_NOT_USED},
#endif
    {0, nullptr}
};

PyModuleDef control_module_def = {
    PyModuleDef_HEAD_INIT,
    "sluice._control_ext",
    "Optional C++17 deterministic control primitives for Sluice (no-exceptions, Py_MOD_GIL_NOT_USED).",
    sizeof(ControlModState),
    nullptr,
    control_mod_slots,
    control_mod_traverse,
    control_mod_clear,
    control_mod_free
};

} // namespace

PyMODINIT_FUNC PyInit__control_ext(void) {
    return PyModuleDef_Init(&control_module_def);
}

#if defined(SLUICE_PYTHON_ABI3T) && defined(PyMODEXPORT_FUNC) && defined(Py_mod_name)
/* PEP 793 + PEP 803 unified abi3t export entry point (Python >= 3.15). */
namespace {
PyModuleDef_Slot control_mod_export_slots[] = {
    {Py_mod_name, const_cast<char*>("sluice._control_ext")},
    {Py_mod_doc, const_cast<char*>("Optional C++17 deterministic control primitives for Sluice (no-exceptions, Py_MOD_GIL_NOT_USED).")},
    {Py_mod_state_size, reinterpret_cast<void*>(static_cast<uintptr_t>(sizeof(ControlModState)))},
    {Py_mod_state_traverse, reinterpret_cast<void*>(control_mod_traverse)},
    {Py_mod_state_clear, reinterpret_cast<void*>(control_mod_clear)},
    {Py_mod_state_free, reinterpret_cast<void*>(control_mod_free)},
    {Py_mod_exec, reinterpret_cast<void*>(control_mod_exec)},
#ifdef Py_mod_multiple_interpreters
    {Py_mod_multiple_interpreters, Py_MOD_PER_INTERPRETER_GIL_SUPPORTED},
#endif
#ifdef Py_mod_gil
    {Py_mod_gil, Py_MOD_GIL_NOT_USED},
#endif
    {0, nullptr}
};
} // namespace

PyMODEXPORT_FUNC PyModExport__control_ext(void) {
    return control_mod_export_slots;
}
#endif
