/*
 * Optional C++17 CPython C-API extension: sluice._telemetry_ext
 *
 * Wraps Sluice::telemetry (Prometheus text formatter, Perfetto .pftrace
 * encoder & streaming writer, OTLP protobuf metrics/traces encoder) with:
 * - {Py_mod_gil, Py_MOD_GIL_NOT_USED} (Python 3.13t/3.14t free-threaded safe)
 * - -fno-exceptions -fno-rtti (zero C++ exceptions across CPython boundary)
 * - Zero hidden background threads, zero built-in network push clients
 * - Guarded snapshot reads via sluice._sluice_ext._C_API capsule (zero UAF)
 */
#if defined(SLUICE_PYTHON_ABI3T) && !defined(Py_LIMITED_API)
#  define Py_LIMITED_API 0x030F0000
#endif
#define PY_SSIZE_T_CLEAN
#include <Python.h>

#include "_sluice_capi_bridge.h"

#include <sluice/sluice_c.h>
#include <sluice/telemetry/hdr_histogram.hpp>
#include <sluice/telemetry/live_analyzer.hpp>
#include <sluice/telemetry/otlp.hpp>
#include <sluice/telemetry/pftrace.hpp>
#include <sluice/telemetry/prometheus.hpp>

#include <atomic>
#include <chrono>
#include <cmath>
#include <cstddef>
#include <cstdint>
#include <cstring>
#include <functional>
#include <mutex>
#include <new>
#include <string>
#include <string_view>
#include <vector>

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

#define SLC_TEL_BASE_TPFLAGS \
    (Py_TPFLAGS_DEFAULT | Py_TPFLAGS_HAVE_GC | Py_TPFLAGS_IMMUTABLETYPE)

#define SLC_TEL_CFUNC(fn) ((PyCFunction)(void (*)(void))(fn))

namespace {

inline PyObject* slc_tel_type_alloc(PyTypeObject* tp, Py_ssize_t nitems) noexcept {
#if defined(Py_LIMITED_API) || defined(SLUICE_PYTHON_ABI3T)
    auto fn = reinterpret_cast<allocfunc>(PyType_GetSlot(tp, Py_tp_alloc));
    return fn(tp, nitems);
#else
    return tp->tp_alloc(tp, nitems);
#endif
}

inline void slc_tel_type_free(PyTypeObject* tp, void* ptr) noexcept {
#if defined(Py_LIMITED_API) || defined(SLUICE_PYTHON_ABI3T)
    auto fn = reinterpret_cast<freefunc>(PyType_GetSlot(tp, Py_tp_free));
    fn(ptr);
#else
    tp->tp_free(ptr);
#endif
}

uint64_t unix_now_ns() noexcept {
    const auto dur = std::chrono::system_clock::now().time_since_epoch();
    const auto ns = std::chrono::duration_cast<std::chrono::nanoseconds>(dur).count();
    return (ns > 0) ? static_cast<uint64_t>(ns) : 0u;
}

struct TelemetryModState {
    std::atomic<const slc_py_c_api_t*> c_api;
    PyTypeObject* pftrace_writer_type;
    PyTypeObject* live_analyzer_type;
    PyTypeObject* hdr_histogram_type;
};

const slc_py_c_api_t* get_c_api(PyObject* mod) noexcept {
    auto* st = static_cast<TelemetryModState*>(PyModule_GetState(mod));
    if (st == nullptr) {
        PyErr_SetString(PyExc_RuntimeError, "telemetry module state is not initialized");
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

int parse_named_pairs(PyObject* seq_obj,
                      const char* arg_name,
                      std::vector<std::pair<std::string, PyObject*>>& out_pairs) {
    if (seq_obj == nullptr || seq_obj == Py_None) {
        return 0;
    }
#if defined(Py_LIMITED_API) || defined(SLUICE_PYTHON_ABI3T)
    PyObject* seq = PySequence_Tuple(seq_obj);
    if (seq == nullptr) {
        return -1;
    }
    const Py_ssize_t n = PySequence_Size(seq);
#else
    PyObject* seq = PySequence_Fast(seq_obj, "expected a sequence of (name, handle) pairs");
    if (seq == nullptr) {
        return -1;
    }
    const Py_ssize_t n = PySequence_Fast_GET_SIZE(seq);
#endif
    if (n < 0) {
        Py_DECREF(seq);
        return -1;
    }
    out_pairs.reserve(static_cast<std::size_t>(n > 0 ? n : 0));
    for (Py_ssize_t i = 0; i < n; ++i) {
#if defined(Py_LIMITED_API) || defined(SLUICE_PYTHON_ABI3T)
        PyObject* item = PySequence_GetItem(seq, i);
        if (item == nullptr) {
            Py_DECREF(seq);
            return -1;
        }
        PyObject* pair = PySequence_Tuple(item);
        Py_DECREF(item);
        if (pair == nullptr) {
            Py_DECREF(seq);
            return -1;
        }
        const Py_ssize_t pair_len = PySequence_Size(pair);
        if (pair_len != 2) {
            Py_DECREF(pair);
            Py_DECREF(seq);
            PyErr_Format(PyExc_ValueError, "%s entries must be (name, handle) 2-tuples", arg_name);
            return -1;
        }
        PyObject* name_obj = PySequence_GetItem(pair, 0);
        PyObject* handle_obj = PySequence_GetItem(pair, 1);
        Py_DECREF(pair);
        if (name_obj == nullptr || handle_obj == nullptr) {
            Py_XDECREF(name_obj);
            Py_XDECREF(handle_obj);
            Py_DECREF(seq);
            return -1;
        }
        Py_ssize_t name_len = 0;
        const char* name_ptr = PyUnicode_AsUTF8AndSize(name_obj, &name_len);
        if (name_ptr == nullptr) {
            Py_DECREF(name_obj);
            Py_DECREF(handle_obj);
            Py_DECREF(seq);
            return -1;
        }
        out_pairs.emplace_back(std::string(name_ptr, static_cast<std::size_t>(name_len)),
                               handle_obj);
        Py_DECREF(name_obj);
#else
        PyObject* item = PySequence_Fast_GET_ITEM(seq, i);
        PyObject* pair = PySequence_Fast(item, "each entry must be a 2-tuple (name, handle)");
        if (pair == nullptr) {
            Py_DECREF(seq);
            return -1;
        }
        if (PySequence_Fast_GET_SIZE(pair) != 2) {
            Py_DECREF(pair);
            Py_DECREF(seq);
            PyErr_Format(PyExc_ValueError, "%s entries must be (name, handle) 2-tuples", arg_name);
            return -1;
        }
        PyObject* name_obj = PySequence_Fast_GET_ITEM(pair, 0);
        PyObject* handle_obj = PySequence_Fast_GET_ITEM(pair, 1);
        Py_ssize_t name_len = 0;
        const char* name_ptr = PyUnicode_AsUTF8AndSize(name_obj, &name_len);
        if (name_ptr == nullptr) {
            Py_DECREF(pair);
            Py_DECREF(seq);
            return -1;
        }
        Py_INCREF(handle_obj);
        out_pairs.emplace_back(std::string(name_ptr, static_cast<std::size_t>(name_len)),
                               handle_obj);
        Py_DECREF(pair);
#endif
    }
    Py_DECREF(seq);
    return 0;
}

void decref_pairs(std::vector<std::pair<std::string, PyObject*>>& pairs) noexcept {
    for (auto& p : pairs) {
        Py_XDECREF(p.second);
        p.second = nullptr;
    }
    pairs.clear();
}

int populate_snapshot(const slc_py_c_api_t* api,
                      PyObject* eng_obj,
                      PyObject* gates_obj,
                      PyObject* lanes_obj,
                      PyObject* committers_obj,
                      PyObject* cqs_obj,
                      sluice::telemetry::TelemetrySnapshot& snap) {
    sluice::telemetry::TelemetrySnapshot::EngineEntry ee{};
    ee.name = "default";
    int has_lat = 0;
    int has_drop = 0;
    uint64_t dropped = 0u;
    if (api->snapshot_engine(eng_obj, &ee.stats,
                             &ee.latency.queue_wait, &ee.latency.exec,
                             &has_lat, &dropped, &has_drop) < 0) {
        return -1;
    }
    ee.has_latency = (has_lat != 0);
    ee.has_trace_dropped = (has_drop != 0);
    ee.trace_dropped_events = dropped;
    snap.engines.push_back(std::move(ee));

    std::vector<std::pair<std::string, PyObject*>> gate_pairs;
    std::vector<std::pair<std::string, PyObject*>> lane_pairs;
    std::vector<std::pair<std::string, PyObject*>> comm_pairs;
    std::vector<std::pair<std::string, PyObject*>> cq_pairs;

    int rc = 0;
    if (parse_named_pairs(gates_obj, "gates", gate_pairs) < 0 ||
        parse_named_pairs(lanes_obj, "lanes", lane_pairs) < 0 ||
        parse_named_pairs(committers_obj, "committers", comm_pairs) < 0 ||
        parse_named_pairs(cqs_obj, "cqs", cq_pairs) < 0) {
        rc = -1;
    }

    for (std::size_t i = 0; rc == 0 && i < gate_pairs.size(); ++i) {
        sluice::telemetry::TelemetrySnapshot::GateEntry ge{};
        ge.name = gate_pairs[i].first;
        int glat = 0;
        if (api->snapshot_gate(gate_pairs[i].second, &ge.stats, &ge.wait_hist, &glat) < 0) {
            rc = -1;
            break;
        }
        ge.has_latency = (glat != 0);
        snap.gates.push_back(std::move(ge));
    }

    for (std::size_t i = 0; rc == 0 && i < lane_pairs.size(); ++i) {
        sluice::telemetry::TelemetrySnapshot::LaneEntry le{};
        le.name = lane_pairs[i].first;
        int llat = 0;
        if (api->snapshot_lane(lane_pairs[i].second, &le.stats,
                               &le.latency.wait, &le.latency.exec, &llat) < 0) {
            rc = -1;
            break;
        }
        le.has_latency = (llat != 0);
        snap.lanes.push_back(std::move(le));
    }

    for (std::size_t i = 0; rc == 0 && i < comm_pairs.size(); ++i) {
        sluice::telemetry::TelemetrySnapshot::CommitterEntry ce{};
        ce.name = comm_pairs[i].first;
        if (api->snapshot_committer(comm_pairs[i].second, &ce.stats) < 0) {
            rc = -1;
            break;
        }
        snap.committers.push_back(std::move(ce));
    }

    for (std::size_t i = 0; rc == 0 && i < cq_pairs.size(); ++i) {
        sluice::telemetry::TelemetrySnapshot::CqEntry qe{};
        qe.name = cq_pairs[i].first;
        if (api->snapshot_cq(cq_pairs[i].second, &qe.stats) < 0) {
            rc = -1;
            break;
        }
        snap.cqs.push_back(std::move(qe));
    }

    decref_pairs(gate_pairs);
    decref_pairs(lane_pairs);
    decref_pairs(comm_pairs);
    decref_pairs(cq_pairs);
    return rc;
}

/* ==========================================================================
 * 16/16 Module Snapshot Parsers (zero third-party deps, abi3t-safe)
 * ========================================================================== */
bool snap_check_container(PyObject* obj) noexcept {
    if (obj == nullptr || obj == Py_None ||
        PyLong_Check(obj) || PyFloat_Check(obj) ||
        PyUnicode_Check(obj) || PyBytes_Check(obj)) {
        PyErr_SetString(PyExc_TypeError, "module snapshot must be a mapping (dict) or snapshot object");
        return false;
    }
    return true;
}

PyObject* snap_lookup_field(PyObject* obj, const char* key, bool* found) noexcept {
    *found = false;
    if (PyMapping_Check(obj)) {
        const int has = PyMapping_HasKeyString(obj, const_cast<char*>(key));
        if (has < 0) {
            return nullptr;
        }
        if (has == 0) {
            return nullptr;
        }
        *found = true;
        return PyMapping_GetItemString(obj, const_cast<char*>(key));
    }
    if (PyObject_HasAttrString(obj, key)) {
        *found = true;
        return PyObject_GetAttrString(obj, key);
    }
    return nullptr;
}

PyObject* snap_lookup_with_alias(PyObject* obj, const char* key, const char* alias, bool* found) noexcept {
    PyObject* val = snap_lookup_field(obj, key, found);
    if (*found || PyErr_Occurred()) {
        return val;
    }
    if (alias != nullptr) {
        return snap_lookup_field(obj, alias, found);
    }
    return nullptr;
}

int snap_read_u64(PyObject* obj, const char* key, uint64_t* out, const char* alias = nullptr) noexcept {
    bool found = false;
    PyObject* val = snap_lookup_with_alias(obj, key, alias, &found);
    if (!found) {
        return PyErr_Occurred() ? -1 : 0;
    }
    if (val == nullptr) {
        return -1;
    }
    const unsigned long long v = PyLong_AsUnsignedLongLong(val);
    Py_DECREF(val);
    if (v == static_cast<unsigned long long>(-1) && PyErr_Occurred()) {
        return -1;
    }
    *out = static_cast<uint64_t>(v);
    return 0;
}

int snap_read_u32(PyObject* obj, const char* key, uint32_t* out, const char* alias = nullptr) noexcept {
    uint64_t v = static_cast<uint64_t>(*out);
    if (snap_read_u64(obj, key, &v, alias) < 0) {
        return -1;
    }
    if (v > static_cast<uint64_t>(UINT32_MAX)) {
        PyErr_Format(PyExc_OverflowError, "snapshot field '%s' exceeds uint32 range", key);
        return -1;
    }
    *out = static_cast<uint32_t>(v);
    return 0;
}

int snap_read_i64(PyObject* obj, const char* key, int64_t* out, const char* alias = nullptr) noexcept {
    bool found = false;
    PyObject* val = snap_lookup_with_alias(obj, key, alias, &found);
    if (!found) {
        return PyErr_Occurred() ? -1 : 0;
    }
    if (val == nullptr) {
        return -1;
    }
    const long long v = PyLong_AsLongLong(val);
    Py_DECREF(val);
    if (v == -1LL && PyErr_Occurred()) {
        return -1;
    }
    *out = static_cast<int64_t>(v);
    return 0;
}

int snap_read_bool(PyObject* obj, const char* key, bool* out, const char* alias = nullptr) noexcept {
    bool found = false;
    PyObject* val = snap_lookup_with_alias(obj, key, alias, &found);
    if (!found) {
        return PyErr_Occurred() ? -1 : 0;
    }
    if (val == nullptr) {
        return -1;
    }
    const int truth = PyObject_IsTrue(val);
    Py_DECREF(val);
    if (truth < 0) {
        return -1;
    }
    *out = (truth != 0);
    return 0;
}

int snap_read_double(PyObject* obj, const char* key, double* out, const char* alias = nullptr) noexcept {
    bool found = false;
    PyObject* val = snap_lookup_with_alias(obj, key, alias, &found);
    if (!found) {
        return PyErr_Occurred() ? -1 : 0;
    }
    if (val == nullptr) {
        return -1;
    }
    const double v = PyFloat_AsDouble(val);
    Py_DECREF(val);
    if (v == -1.0 && PyErr_Occurred()) {
        return -1;
    }
    *out = v;
    return 0;
}

int snap_read_u64_array8(PyObject* obj, const char* key, std::array<uint64_t, 8>& out) noexcept {
    bool found = false;
    PyObject* val = snap_lookup_field(obj, key, &found);
    if (!found) {
        return PyErr_Occurred() ? -1 : 0;
    }
    if (val == nullptr) {
        return -1;
    }
    PyObject* seq = PySequence_Tuple(val);
    Py_DECREF(val);
    if (seq == nullptr) {
        return -1;
    }
    const Py_ssize_t n = PySequence_Size(seq);
    if (n < 0) {
        Py_DECREF(seq);
        return -1;
    }
    const Py_ssize_t limit = (n < 8) ? n : 8;
    for (Py_ssize_t i = 0; i < limit; ++i) {
        PyObject* item = PySequence_GetItem(seq, i);
        if (item == nullptr) {
            Py_DECREF(seq);
            return -1;
        }
        const unsigned long long v = PyLong_AsUnsignedLongLong(item);
        Py_DECREF(item);
        if (v == static_cast<unsigned long long>(-1) && PyErr_Occurred()) {
            Py_DECREF(seq);
            return -1;
        }
        out[static_cast<std::size_t>(i)] = static_cast<uint64_t>(v);
    }
    Py_DECREF(seq);
    return 0;
}

int parse_micro_pool_snapshot(PyObject* obj, sluice::telemetry::MicroPoolSnapshot& s) noexcept {
    if (!snap_check_container(obj)) return -1;
    if (snap_read_u32(obj, "worker_count", &s.worker_count) < 0 ||
        snap_read_u32(obj, "deque_capacity", &s.deque_capacity) < 0 ||
        snap_read_u32(obj, "inbox_capacity", &s.inbox_capacity) < 0 ||
        snap_read_u32(obj, "parked_workers", &s.parked_workers) < 0 ||
        snap_read_u32(obj, "active_searchers", &s.active_searchers) < 0 ||
        snap_read_bool(obj, "closing", &s.closing) < 0 ||
        snap_read_u64(obj, "tasks_executed", &s.tasks_executed) < 0 ||
        snap_read_u64(obj, "steals_succeeded", &s.steals_succeeded) < 0 ||
        snap_read_u64(obj, "lifo_hits", &s.lifo_hits) < 0 ||
        snap_read_u64(obj, "parks", &s.parks) < 0 ||
        snap_read_u64(obj, "wakeups", &s.wakeups) < 0 ||
        snap_read_u64(obj, "tasks_pushed", &s.tasks_pushed) < 0 ||
        snap_read_u64(obj, "batch_posts", &s.batch_posts) < 0 ||
        snap_read_u64(obj, "post_overloaded", &s.post_overloaded) < 0 ||
        snap_read_u64(obj, "external_help_executed", &s.external_help_executed) < 0) {
        return -1;
    }
    return 0;
}

int parse_sharded_byte_cache_snapshot(
    PyObject* obj, sluice::telemetry::ShardedByteCacheSnapshot& s) noexcept {
    if (!snap_check_container(obj)) return -1;
    if (snap_read_u32(obj, "shard_count", &s.shard_count) < 0 ||
        snap_read_i64(obj, "total_backing_bytes", &s.total_backing_bytes) < 0 ||
        snap_read_i64(obj, "total_cached_idle", &s.total_cached_idle) < 0 ||
        snap_read_u64(obj, "active_direct_leases", &s.active_direct_leases) < 0 ||
        snap_read_u64(obj, "fast_hits", &s.fast_hits) < 0 ||
        snap_read_u64(obj, "core_refills", &s.core_refills) < 0 ||
        snap_read_u64(obj, "core_shrinks", &s.core_shrinks) < 0 ||
        snap_read_u64(obj, "core_bypasses", &s.core_bypasses) < 0 ||
        snap_read_u64(obj, "peer_reclaims", &s.peer_reclaims) < 0 ||
        snap_read_u64(obj, "remote_returns", &s.remote_returns) < 0 ||
        snap_read_u64(obj, "refill_fallbacks", &s.refill_fallbacks) < 0) {
        return -1;
    }
    return 0;
}

int parse_net_loop_snapshot(PyObject* obj, sluice::telemetry::NetLoopSnapshot& s) noexcept {
    if (!snap_check_container(obj)) return -1;
    if (snap_read_u32(obj, "slot_capacity", &s.slot_capacity) < 0 ||
        snap_read_u32(obj, "active_fds", &s.active_fds) < 0 ||
        snap_read_u32(obj, "active_ops", &s.active_ops) < 0 ||
        snap_read_u32(obj, "inflight_external_refs", &s.inflight_external_refs) < 0 ||
        snap_read_u64(obj, "kevent_polls", &s.kevent_polls) < 0 ||
        snap_read_u64(obj, "kevent_events_dispatched", &s.kevent_events_dispatched) < 0 ||
        snap_read_u64(obj, "wake_triggers", &s.wake_triggers) < 0 ||
        snap_read_u64(obj, "wake_events_received", &s.wake_events_received) < 0 ||
        snap_read_u64(obj, "bytes_read", &s.bytes_read) < 0 ||
        snap_read_u64(obj, "bytes_written", &s.bytes_written) < 0 ||
        snap_read_u64(obj, "read_throttles", &s.read_throttles) < 0 ||
        snap_read_u64(obj, "read_resumes", &s.read_resumes) < 0 ||
        snap_read_u64(obj, "ops_cancelled", &s.ops_cancelled) < 0 ||
        snap_read_u64(obj, "stale_event_drops", &s.stale_event_drops) < 0 ||
        snap_read_u64(obj, "cq_events_drained", &s.cq_events_drained) < 0 ||
        snap_read_u64(obj, "resume_nodes_drained", &s.resume_nodes_drained) < 0) {
        return -1;
    }
    return 0;
}

int parse_circuit_breaker_snapshot(
    PyObject* obj, sluice::telemetry::CircuitBreakerSnapshot& s) noexcept {
    if (!snap_check_container(obj)) return -1;
    bool has_state = false;
    PyObject* st_obj = snap_lookup_field(obj, "state", &has_state);
    if (has_state) {
        if (st_obj == nullptr) return -1;
        if (PyUnicode_Check(st_obj)) {
            const char* st_str = PyUnicode_AsUTF8(st_obj);
            if (st_str == nullptr) {
                Py_DECREF(st_obj);
                return -1;
            }
            if (std::strcmp(st_str, "closed") == 0) {
                s.state = 0u;
            } else if (std::strcmp(st_str, "open") == 0) {
                s.state = 1u;
            } else if (std::strcmp(st_str, "half_open") == 0) {
                s.state = 2u;
            } else {
                Py_DECREF(st_obj);
                PyErr_SetString(PyExc_ValueError, "CircuitBreaker state must be 0/1/2 or 'closed'/'open'/'half_open'");
                return -1;
            }
            Py_DECREF(st_obj);
        } else {
            const unsigned long long v = PyLong_AsUnsignedLongLong(st_obj);
            Py_DECREF(st_obj);
            if (v == static_cast<unsigned long long>(-1) && PyErr_Occurred()) {
                return -1;
            }
            s.state = static_cast<uint8_t>(v);
        }
    } else if (PyErr_Occurred()) {
        return -1;
    }
    if (snap_read_u32(obj, "half_open_inflight", &s.half_open_inflight) < 0 ||
        snap_read_u64(obj, "open_gen", &s.open_gen) < 0 ||
        snap_read_u64(obj, "transitions_to_open", &s.transitions_to_open) < 0 ||
        snap_read_u64(obj, "transitions_to_closed", &s.transitions_to_closed) < 0 ||
        snap_read_u64(obj, "rejected_open", &s.rejected_open) < 0 ||
        snap_read_u64(obj, "rejected_half_open_full", &s.rejected_half_open_full) < 0 ||
        snap_read_u64(obj, "probes_succeeded", &s.probes_succeeded) < 0 ||
        snap_read_u64(obj, "probes_failed", &s.probes_failed) < 0 ||
        snap_read_u64(obj, "probes_aborted", &s.probes_aborted) < 0) {
        return -1;
    }
    return 0;
}

int parse_retry_budget_snapshot(
    PyObject* obj, sluice::telemetry::RetryBudgetSnapshot& s) noexcept {
    if (!snap_check_container(obj)) return -1;
    if (snap_read_u64(obj, "tokens", &s.tokens) < 0 ||
        snap_read_u64(obj, "deposits", &s.deposits) < 0 ||
        snap_read_u64(obj, "retries_allowed_budget", &s.retries_allowed_budget) < 0 ||
        snap_read_u64(obj, "retries_allowed_floor", &s.retries_allowed_floor) < 0 ||
        snap_read_u64(obj, "retries_rejected", &s.retries_rejected) < 0) {
        return -1;
    }
    return 0;
}

int parse_gcra_rate_limiter_snapshot(
    PyObject* obj, sluice::telemetry::GcraRateLimiterSnapshot& s) noexcept {
    if (!snap_check_container(obj)) return -1;
    if (snap_read_u64(obj, "rate_units", &s.rate_units) < 0 ||
        snap_read_u64(obj, "period_ns", &s.period_ns) < 0 ||
        snap_read_u64(obj, "burst_units", &s.burst_units) < 0 ||
        snap_read_u64(obj, "emission_interval_ns", &s.emission_interval_ns) < 0 ||
        snap_read_u64(obj, "burst_tolerance_ns", &s.burst_tolerance_ns) < 0 ||
        snap_read_u64(obj, "tat_ns", &s.tat_ns) < 0 ||
        snap_read_u64(obj, "debt_ns", &s.debt_ns) < 0 ||
        snap_read_u64(obj, "remaining_burst_units", &s.remaining_burst_units) < 0) {
        return -1;
    }
    return 0;
}

int parse_adaptive_controller_snapshot(
    PyObject* obj, sluice::telemetry::AdaptiveControllerSnapshot& s) noexcept {
    if (!snap_check_container(obj)) return -1;
    if (snap_read_u64(obj, "current_limit", &s.current_limit, "new_limit") < 0 ||
        snap_read_u64(obj, "prev_limit", &s.prev_limit) < 0 ||
        snap_read_u64(obj, "min_limit", &s.min_limit) < 0 ||
        snap_read_u64(obj, "max_limit", &s.max_limit) < 0 ||
        snap_read_u64(obj, "fast_reserve", &s.fast_reserve, "new_fast_reserve") < 0 ||
        snap_read_double(obj, "observed_latency_us", &s.observed_latency_us) < 0 ||
        snap_read_u64(obj, "delta_samples", &s.delta_samples) < 0 ||
        snap_read_u64(obj, "delta_overloaded", &s.delta_overloaded) < 0 ||
        snap_read_u64(obj, "delta_deadline_expired", &s.delta_deadline_expired) < 0 ||
        snap_read_u64(obj, "total_steps", &s.total_steps) < 0 ||
        snap_read_u64(obj, "total_applied", &s.total_applied) < 0 ||
        snap_read_u64(obj, "total_increases", &s.total_increases) < 0 ||
        snap_read_u64(obj, "total_decreases", &s.total_decreases) < 0 ||
        snap_read_u64(obj, "total_throttled", &s.total_throttled) < 0) {
        return -1;
    }
    return 0;
}

int parse_codel_shedder_snapshot(
    PyObject* obj, sluice::telemetry::CodelShedderSnapshot& s) noexcept {
    if (!snap_check_container(obj)) return -1;
    if (snap_read_bool(obj, "dropping", &s.dropping) < 0 ||
        snap_read_u32(obj, "drop_count", &s.drop_count) < 0 ||
        snap_read_u64(obj, "min_sojourn_ns", &s.min_sojourn_ns) < 0 ||
        snap_read_u64(obj, "total_dequeued", &s.total_dequeued) < 0 ||
        snap_read_u64(obj, "total_accepted", &s.total_accepted) < 0 ||
        snap_read_u64(obj, "total_shed", &s.total_shed) < 0 ||
        snap_read_u64(obj, "total_lifo_preferred", &s.total_lifo_preferred, "total_prefer_lifo") < 0 ||
        snap_read_u64(obj, "drop_transitions", &s.drop_transitions, "drop_state_entries") < 0) {
        return -1;
    }
    return 0;
}

int parse_hedge_controller_snapshot(
    PyObject* obj, sluice::telemetry::HedgeControllerSnapshot& s) noexcept {
    if (!snap_check_container(obj)) return -1;
    if (snap_read_u64(obj, "primary_recorded", &s.primary_recorded) < 0 ||
        snap_read_u64(obj, "hedges_rejected", &s.hedges_rejected) < 0 ||
        snap_read_u64(obj, "tokens_available", &s.tokens_available, "current_tokens") < 0 ||
        snap_read_u64(obj, "active_window_hedges", &s.active_window_hedges) < 0) {
        return -1;
    }
    bool has_allowed = false;
    PyObject* allowed_obj = snap_lookup_field(obj, "hedges_allowed", &has_allowed);
    if (has_allowed) {
        if (allowed_obj == nullptr) return -1;
        const unsigned long long v = PyLong_AsUnsignedLongLong(allowed_obj);
        Py_DECREF(allowed_obj);
        if (v == static_cast<unsigned long long>(-1) && PyErr_Occurred()) return -1;
        s.hedges_allowed = static_cast<uint64_t>(v);
    } else if (PyErr_Occurred()) {
        return -1;
    } else {
        uint64_t b = 0u;
        uint64_t f = 0u;
        if (snap_read_u64(obj, "hedges_allowed_budget", &b) < 0 ||
            snap_read_u64(obj, "hedges_allowed_floor", &f) < 0) {
            return -1;
        }
        s.hedges_allowed = (b > UINT64_MAX - f) ? UINT64_MAX : (b + f);
    }
    return 0;
}

int parse_ipc_ring_snapshot(PyObject* obj, sluice::telemetry::IpcRingSnapshot& s) noexcept {
    if (!snap_check_container(obj)) return -1;
    if (snap_read_u64(obj, "data_capacity", &s.data_capacity) < 0 ||
        snap_read_u64(obj, "write_pos", &s.write_pos) < 0 ||
        snap_read_u64(obj, "read_pos", &s.read_pos) < 0 ||
        snap_read_u64(obj, "used_bytes", &s.used_bytes) < 0 ||
        snap_read_u64(obj, "frames_committed", &s.frames_committed) < 0 ||
        snap_read_u64(obj, "bytes_committed", &s.bytes_committed) < 0 ||
        snap_read_u64(obj, "frames_consumed", &s.frames_consumed) < 0 ||
        snap_read_u64(obj, "bytes_consumed", &s.bytes_consumed) < 0 ||
        snap_read_u64(obj, "epoch", &s.epoch) < 0 ||
        snap_read_bool(obj, "producer_closed", &s.producer_closed) < 0 ||
        snap_read_bool(obj, "consumer_closed", &s.consumer_closed) < 0) {
        return -1;
    }
    return 0;
}

int parse_weighted_fair_quota_snapshot(
    PyObject* obj, sluice::telemetry::WeightedFairQuotaSnapshot& s) noexcept {
    if (!snap_check_container(obj)) return -1;
    if (snap_read_u64(obj, "total_units_per_sec", &s.total_units_per_sec) < 0 ||
        snap_read_u64(obj, "shared_burst_units", &s.shared_burst_units) < 0 ||
        snap_read_u32(obj, "registered_tenants", &s.registered_tenants) < 0 ||
        snap_read_bool(obj, "work_conserving", &s.work_conserving) < 0 ||
        snap_read_u64(obj, "total_acquired_units", &s.total_acquired_units, "acquired_units") < 0 ||
        snap_read_u64(obj, "total_borrowed_units", &s.total_borrowed_units, "borrowed_units") < 0 ||
        snap_read_u64(obj, "total_rejected_requests", &s.total_rejected_requests, "rejected_requests") < 0) {
        return -1;
    }
    return 0;
}

int parse_tenant_concurrency_quota_snapshot(
    PyObject* obj, sluice::telemetry::TenantConcurrencyQuotaSnapshot& s) noexcept {
    if (!snap_check_container(obj)) return -1;
    if (snap_read_bool(obj, "registered", &s.registered) < 0 ||
        snap_read_u64(obj, "max_inflight", &s.max_inflight) < 0 ||
        snap_read_u64(obj, "max_bytes", &s.max_bytes) < 0 ||
        snap_read_u64(obj, "current_inflight", &s.current_inflight) < 0 ||
        snap_read_u64(obj, "current_bytes", &s.current_bytes) < 0 ||
        snap_read_u64(obj, "rejected_requests", &s.rejected_requests) < 0) {
        return -1;
    }
    return 0;
}

int parse_priority_load_shedder_snapshot(
    PyObject* obj, sluice::telemetry::PriorityLoadShedderSnapshot& s) noexcept {
    if (!snap_check_container(obj)) return -1;
    if (snap_read_u64(obj, "total_dequeued", &s.total_dequeued) < 0 ||
        snap_read_u64(obj, "total_accepted", &s.total_accepted) < 0 ||
        snap_read_u64(obj, "total_shed", &s.total_shed) < 0 ||
        snap_read_u64(obj, "total_prefer_lifo", &s.total_prefer_lifo) < 0 ||
        snap_read_u64_array8(obj, "shed_by_level", s.shed_by_level) < 0) {
        return -1;
    }
    return 0;
}

int parse_committer_ingress_snapshot(
    PyObject* obj, sluice::telemetry::CommitterIngressSnapshot& s) noexcept {
    if (!snap_check_container(obj)) return -1;
    if (snap_read_u32(obj, "slow_budget_scale_permille", &s.slow_budget_scale_permille) < 0 ||
        snap_read_u64(obj, "recommended_fast_reserve_bytes", &s.recommended_fast_reserve_bytes) < 0 ||
        snap_read_bool(obj, "hol_stalled", &s.hol_stalled) < 0 ||
        snap_read_u64(obj, "stall_ns", &s.stall_ns) < 0 ||
        snap_read_u32(obj, "window_occupancy_permille", &s.window_occupancy_permille) < 0) {
        return -1;
    }
    return 0;
}

int parse_shm_slab_pool_snapshot(
    PyObject* obj, sluice::telemetry::ShmSlabPoolSnapshot& s) noexcept {
    if (!snap_check_container(obj)) return -1;
    if (snap_read_u32(obj, "pool_id", &s.pool_id) < 0 ||
        snap_read_u32(obj, "slot_bytes", &s.slot_bytes) < 0 ||
        snap_read_u32(obj, "slot_count", &s.slot_count) < 0 ||
        snap_read_u32(obj, "active_slots", &s.active_slots) < 0 ||
        snap_read_u64(obj, "epoch", &s.epoch) < 0 ||
        snap_read_u64(obj, "alloc_count", &s.alloc_count) < 0 ||
        snap_read_u64(obj, "release_count", &s.release_count) < 0 ||
        snap_read_u64(obj, "reclaim_count", &s.reclaim_count) < 0) {
        return -1;
    }
    return 0;
}

int parse_task_group_snapshot(PyObject* obj, sluice::telemetry::TaskGroupSnapshot& s) noexcept {
    if (!snap_check_container(obj)) return -1;
    if (snap_read_u32(obj, "group_id", &s.group_id) < 0 ||
        snap_read_u32(obj, "active_tasks", &s.active_tasks) < 0 ||
        snap_read_u64(obj, "completed_tasks", &s.completed_tasks) < 0 ||
        snap_read_u64(obj, "cancelled_tasks", &s.cancelled_tasks) < 0 ||
        snap_read_bool(obj, "cancelled", &s.cancelled) < 0 ||
        snap_read_bool(obj, "has_error", &s.has_error) < 0) {
        return -1;
    }
    return 0;
}

template <typename SnapT, typename ParseFn, typename AddFn>
int append_module_snapshot_pairs(PyObject* seq_obj,
                                 const char* arg_name,
                                 ParseFn parse_fn,
                                 AddFn add_fn) {
    if (seq_obj == nullptr || seq_obj == Py_None) {
        return 0;
    }
    std::vector<std::pair<std::string, PyObject*>> pairs;
    if (parse_named_pairs(seq_obj, arg_name, pairs) < 0) {
        return -1;
    }
    int rc = 0;
    for (std::size_t i = 0u; i < pairs.size(); ++i) {
        SnapT s{};
        if (parse_fn(pairs[i].second, s) < 0) {
            rc = -1;
            break;
        }
        add_fn(std::move(pairs[i].first), s);
    }
    decref_pairs(pairs);
    return rc;
}

struct ModuleSnapshotArgs {
    PyObject* micro_pools = Py_None;
    PyObject* byte_caches = Py_None;
    PyObject* net_loops = Py_None;
    PyObject* circuit_breakers = Py_None;
    PyObject* retry_budgets = Py_None;
    PyObject* gcra_limiters = Py_None;
    PyObject* adaptive_controllers = Py_None;
    PyObject* codel_shedders = Py_None;
    PyObject* hedge_controllers = Py_None;
    PyObject* ipc_rings = Py_None;
    PyObject* fair_quotas = Py_None;
    PyObject* tenant_quotas = Py_None;
    PyObject* priority_shedders = Py_None;
    PyObject* committer_ingresses = Py_None;
    PyObject* shm_slab_pools = Py_None;
    PyObject* task_groups = Py_None;
};

int populate_module_snapshots(const ModuleSnapshotArgs& m,
                              sluice::telemetry::TelemetrySnapshot& snap) {
    if (append_module_snapshot_pairs<sluice::telemetry::MicroPoolSnapshot>(
            m.micro_pools, "micro_pools", parse_micro_pool_snapshot,
            [&](std::string name, const auto& s) { snap.add_micro_pool(std::move(name), s); }) < 0 ||
        append_module_snapshot_pairs<sluice::telemetry::ShardedByteCacheSnapshot>(
            m.byte_caches, "byte_caches", parse_sharded_byte_cache_snapshot,
            [&](std::string name, const auto& s) { snap.add_sharded_byte_cache(std::move(name), s); }) < 0 ||
        append_module_snapshot_pairs<sluice::telemetry::NetLoopSnapshot>(
            m.net_loops, "net_loops", parse_net_loop_snapshot,
            [&](std::string name, const auto& s) { snap.add_net_loop(std::move(name), s); }) < 0 ||
        append_module_snapshot_pairs<sluice::telemetry::CircuitBreakerSnapshot>(
            m.circuit_breakers, "circuit_breakers", parse_circuit_breaker_snapshot,
            [&](std::string name, const auto& s) { snap.add_circuit_breaker(std::move(name), s); }) < 0 ||
        append_module_snapshot_pairs<sluice::telemetry::RetryBudgetSnapshot>(
            m.retry_budgets, "retry_budgets", parse_retry_budget_snapshot,
            [&](std::string name, const auto& s) { snap.add_retry_budget(std::move(name), s); }) < 0 ||
        append_module_snapshot_pairs<sluice::telemetry::GcraRateLimiterSnapshot>(
            m.gcra_limiters, "gcra_limiters", parse_gcra_rate_limiter_snapshot,
            [&](std::string name, const auto& s) { snap.add_gcra_rate_limiter(std::move(name), s); }) < 0 ||
        append_module_snapshot_pairs<sluice::telemetry::AdaptiveControllerSnapshot>(
            m.adaptive_controllers, "adaptive_controllers", parse_adaptive_controller_snapshot,
            [&](std::string name, const auto& s) { snap.add_adaptive_controller(std::move(name), s); }) < 0 ||
        append_module_snapshot_pairs<sluice::telemetry::CodelShedderSnapshot>(
            m.codel_shedders, "codel_shedders", parse_codel_shedder_snapshot,
            [&](std::string name, const auto& s) { snap.add_codel_shedder(std::move(name), s); }) < 0 ||
        append_module_snapshot_pairs<sluice::telemetry::HedgeControllerSnapshot>(
            m.hedge_controllers, "hedge_controllers", parse_hedge_controller_snapshot,
            [&](std::string name, const auto& s) { snap.add_hedge_controller(std::move(name), s); }) < 0 ||
        append_module_snapshot_pairs<sluice::telemetry::IpcRingSnapshot>(
            m.ipc_rings, "ipc_rings", parse_ipc_ring_snapshot,
            [&](std::string name, const auto& s) { snap.add_ipc_ring(std::move(name), s); }) < 0 ||
        append_module_snapshot_pairs<sluice::telemetry::WeightedFairQuotaSnapshot>(
            m.fair_quotas, "fair_quotas", parse_weighted_fair_quota_snapshot,
            [&](std::string name, const auto& s) { snap.add_weighted_fair_quota(std::move(name), s); }) < 0 ||
        append_module_snapshot_pairs<sluice::telemetry::TenantConcurrencyQuotaSnapshot>(
            m.tenant_quotas, "tenant_quotas", parse_tenant_concurrency_quota_snapshot,
            [&](std::string name, const auto& s) { snap.add_tenant_concurrency_quota(std::move(name), s); }) < 0 ||
        append_module_snapshot_pairs<sluice::telemetry::PriorityLoadShedderSnapshot>(
            m.priority_shedders, "priority_shedders", parse_priority_load_shedder_snapshot,
            [&](std::string name, const auto& s) { snap.add_priority_load_shedder(std::move(name), s); }) < 0 ||
        append_module_snapshot_pairs<sluice::telemetry::CommitterIngressSnapshot>(
            m.committer_ingresses, "committer_ingresses", parse_committer_ingress_snapshot,
            [&](std::string name, const auto& s) { snap.add_committer_ingress(std::move(name), s); }) < 0 ||
        append_module_snapshot_pairs<sluice::telemetry::ShmSlabPoolSnapshot>(
            m.shm_slab_pools, "shm_slab_pools", parse_shm_slab_pool_snapshot,
            [&](std::string name, const auto& s) { snap.add_shm_slab_pool(std::move(name), s); }) < 0 ||
        append_module_snapshot_pairs<sluice::telemetry::TaskGroupSnapshot>(
            m.task_groups, "task_groups", parse_task_group_snapshot,
            [&](std::string name, const auto& s) { snap.add_task_group(std::move(name), s); }) < 0) {
        return -1;
    }
    return 0;
}

std::string apply_prom_prefix(const std::string& text, std::string_view prefix) {
    if (prefix.empty() || prefix == "sluice") {
        return text;
    }
    std::string out;
    out.reserve(text.size() + 256u);
    std::size_t pos = 0u;
    while (pos < text.size()) {
        std::size_t nl = text.find('\n', pos);
        const std::size_t end = (nl == std::string::npos) ? text.size() : (nl + 1u);
        std::string_view line(text.data() + pos, end - pos);
        if (line.size() >= 14u && line.substr(0u, 14u) == "# HELP sluice_") {
            out.append("# HELP ");
            out.append(prefix);
            out.push_back('_');
            out.append(line.substr(14u));
        } else if (line.size() >= 14u && line.substr(0u, 14u) == "# TYPE sluice_") {
            out.append("# TYPE ");
            out.append(prefix);
            out.push_back('_');
            out.append(line.substr(14u));
        } else if (line.size() >= 7u && line.substr(0u, 7u) == "sluice_") {
            out.append(prefix);
            out.push_back('_');
            out.append(line.substr(7u));
        } else {
            out.append(line);
        }
        pos = end;
    }
    return out;
}

/* ==========================================================================
 * 1. render_prometheus
 * ========================================================================== */
PyObject* mod_render_prometheus(PyObject* mod, PyObject* args, PyObject* kwds) {
    static char* kwlist[] = {
        const_cast<char*>("engine"),
        const_cast<char*>("gates"),
        const_cast<char*>("lanes"),
        const_cast<char*>("committers"),
        const_cast<char*>("cqs"),
        const_cast<char*>("prefix"),
        const_cast<char*>("micro_pools"),
        const_cast<char*>("byte_caches"),
        const_cast<char*>("net_loops"),
        const_cast<char*>("circuit_breakers"),
        const_cast<char*>("retry_budgets"),
        const_cast<char*>("gcra_limiters"),
        const_cast<char*>("adaptive_controllers"),
        const_cast<char*>("codel_shedders"),
        const_cast<char*>("hedge_controllers"),
        const_cast<char*>("ipc_rings"),
        const_cast<char*>("fair_quotas"),
        const_cast<char*>("tenant_quotas"),
        const_cast<char*>("priority_shedders"),
        const_cast<char*>("committer_ingresses"),
        const_cast<char*>("shm_slab_pools"),
        const_cast<char*>("task_groups"),
        nullptr
    };
    PyObject* eng_obj = nullptr;
    PyObject* gates_obj = Py_None;
    PyObject* lanes_obj = Py_None;
    PyObject* committers_obj = Py_None;
    PyObject* cqs_obj = Py_None;
    const char* prefix_cstr = "sluice";
    Py_ssize_t prefix_len = 6;
    ModuleSnapshotArgs m{};

    if (!PyArg_ParseTupleAndKeywords(
            args, kwds, "O|$OOOOs#OOOOOOOOOOOOOOOO:render_prometheus", kwlist,
            &eng_obj, &gates_obj, &lanes_obj, &committers_obj, &cqs_obj,
            &prefix_cstr, &prefix_len,
            &m.micro_pools, &m.byte_caches, &m.net_loops, &m.circuit_breakers,
            &m.retry_budgets, &m.gcra_limiters, &m.adaptive_controllers, &m.codel_shedders,
            &m.hedge_controllers, &m.ipc_rings, &m.fair_quotas, &m.tenant_quotas,
            &m.priority_shedders, &m.committer_ingresses, &m.shm_slab_pools, &m.task_groups)) {
        return nullptr;
    }

    const slc_py_c_api_t* api = get_c_api(mod);
    if (api == nullptr) {
        return nullptr;
    }

    sluice::telemetry::TelemetrySnapshot snap{};
    snap.time_unix_ns = unix_now_ns();
    if (populate_snapshot(api, eng_obj, gates_obj, lanes_obj, committers_obj, cqs_obj, snap) < 0 ||
        populate_module_snapshots(m, snap) < 0) {
        return nullptr;
    }

    std::string rendered;
    const std::string_view prefix_sv(prefix_cstr, static_cast<std::size_t>(prefix_len));
    Py_BEGIN_ALLOW_THREADS
    rendered = sluice::telemetry::format_prometheus(snap);
    if (!prefix_sv.empty() && prefix_sv != "sluice") {
        rendered = apply_prom_prefix(rendered, prefix_sv);
    }
    Py_END_ALLOW_THREADS

    return PyUnicode_FromStringAndSize(rendered.data(), static_cast<Py_ssize_t>(rendered.size()));
}

/* ==========================================================================
 * 2. encode_pftrace & PftraceStreamWriter
 * ========================================================================== */
PyObject* mod_encode_pftrace(PyObject* Py_UNUSED(mod), PyObject* args, PyObject* kwds) {
    static char* kwlist[] = {
        const_cast<char*>("raw_trace_bytes"),
        const_cast<char*>("process_name"),
        nullptr
    };
    Py_buffer view{};
    const char* proc_name = "sluice";
    Py_ssize_t proc_len = 6;
    if (!PyArg_ParseTupleAndKeywords(
            args, kwds, "y*|$s#:encode_pftrace", kwlist,
            &view, &proc_name, &proc_len)) {
        return nullptr;
    }
    if (view.len < 0 || (static_cast<std::size_t>(view.len) % sizeof(slc_trace_event_t)) != 0u) {
        PyBuffer_Release(&view);
        PyErr_SetString(PyExc_ValueError,
                        "raw_trace_bytes length must be a multiple of 64 bytes (sizeof(slc_trace_event_t))");
        return nullptr;
    }

    const std::size_t count = static_cast<std::size_t>(view.len) / sizeof(slc_trace_event_t);
    const std::string_view proc_sv(proc_name, static_cast<std::size_t>(proc_len));
    std::string encoded;
    Py_BEGIN_ALLOW_THREADS
    sluice::telemetry::PftraceBuilder builder;
    uint64_t base_ts = 0u;
    if (count > 0u) {
        std::vector<slc_trace_event_t> events(count);
        std::memcpy(events.data(), view.buf, count * sizeof(slc_trace_event_t));
        base_ts = events[0].ts_ns;
        for (const auto& ev : events) {
            if (ev.ts_ns < base_ts) {
                base_ts = ev.ts_ns;
            }
        }
        builder.add_events(events.data(), count);
    }
    encoded = builder.build();
    if (!proc_sv.empty() && proc_sv != "sluice" && !encoded.empty()) {
        sluice::telemetry::WireWriter proc;
        proc.write_int32(1u, 1);
        proc.write_string(6u, proc_sv);

        sluice::telemetry::WireWriter td;
        td.write_uint64(1u, sluice::telemetry::pftrace_detail::kProcUuid);
        td.write_string(2u, proc_sv);
        td.write_message(3u, proc);

        sluice::telemetry::WireWriter pkt;
        pkt.write_uint64(8u, base_ts);
        pkt.write_uint32(10u, sluice::telemetry::pftrace_detail::kTrustedSeqId);
        pkt.write_uint32(58u, sluice::telemetry::pftrace_detail::kClockMonotonic);
        pkt.write_message(60u, td);

        sluice::telemetry::WireWriter extra;
        extra.write_trace_packet(pkt);
        encoded.append(extra.data());
    }
    Py_END_ALLOW_THREADS

    PyBuffer_Release(&view);
    return PyBytes_FromStringAndSize(encoded.data(), static_cast<Py_ssize_t>(encoded.size()));
}

struct PftraceWriterState {
    std::mutex mu;
    sluice::telemetry::PftraceStreamWriter writer;
    std::size_t max_bytes = 0u;

    PftraceWriterState(const char* process_name, std::size_t max_b)
        : writer(process_name), max_bytes(max_b) {}
};

struct PyPftraceStreamWriter {
    PyObject_HEAD
    std::atomic<PftraceWriterState*> state;
};

int pfwriter_traverse(PyPftraceStreamWriter* self, visitproc visit, void* arg) {
    Py_VISIT(Py_TYPE(reinterpret_cast<PyObject*>(self)));
    return 0;
}

int pfwriter_clear(PyPftraceStreamWriter* Py_UNUSED(self)) {
    return 0;
}

void pfwriter_dealloc(PyPftraceStreamWriter* self) {
    PyObject_GC_UnTrack(self);
    PftraceWriterState* st = self->state.exchange(nullptr, std::memory_order_acq_rel);
    delete st;
    PyTypeObject* tp = Py_TYPE(reinterpret_cast<PyObject*>(self));
    slc_tel_type_free(tp, reinterpret_cast<PyObject*>(self));
    Py_DECREF(tp);
}

PyObject* pfwriter_new(PyTypeObject* type, PyObject* Py_UNUSED(args), PyObject* Py_UNUSED(kwds)) {
    auto* self = reinterpret_cast<PyPftraceStreamWriter*>(slc_tel_type_alloc(type, 0));
    if (self != nullptr) {
        new (&self->state) std::atomic<PftraceWriterState*>(nullptr);
    }
    return reinterpret_cast<PyObject*>(self);
}

int pfwriter_init(PyPftraceStreamWriter* self, PyObject* args, PyObject* kwds) {
    static char* kwlist[] = {
        const_cast<char*>("max_bytes"),
        const_cast<char*>("process_name"),
        nullptr
    };
    Py_ssize_t max_bytes = 0;
    const char* process_name = "sluice";

    if (self->state.load(std::memory_order_acquire) != nullptr) {
        PyErr_SetString(PyExc_RuntimeError, "PftraceStreamWriter is already initialized");
        return -1;
    }
    if (!PyArg_ParseTupleAndKeywords(
            args, kwds, "|ns:PftraceStreamWriter", kwlist, &max_bytes, &process_name)) {
        return -1;
    }
    if (max_bytes < 0) {
        PyErr_SetString(PyExc_ValueError, "max_bytes must be >= 0");
        return -1;
    }

    auto* st = new (std::nothrow) PftraceWriterState(process_name, static_cast<std::size_t>(max_bytes));
    if (st == nullptr) {
        PyErr_NoMemory();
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
        PyErr_SetString(PyExc_RuntimeError, "PftraceStreamWriter is already initialized");
        return -1;
    }
    return 0;
}

PyObject* pfwriter_write_raw(PyPftraceStreamWriter* self, PyObject* args) {
    Py_buffer view{};
    PftraceWriterState* st = self->state.load(std::memory_order_acquire);
    if (st == nullptr) {
        PyErr_SetString(PyExc_RuntimeError, "PftraceStreamWriter is not initialized");
        return nullptr;
    }
    if (!PyArg_ParseTuple(args, "y*:write_raw", &view)) {
        return nullptr;
    }
    if (view.len < 0 || (static_cast<std::size_t>(view.len) % sizeof(slc_trace_event_t)) != 0u) {
        PyBuffer_Release(&view);
        PyErr_SetString(PyExc_ValueError,
                        "raw_trace_bytes length must be a multiple of 64 bytes");
        return nullptr;
    }

    const std::size_t count = static_cast<std::size_t>(view.len) / sizeof(slc_trace_event_t);
    std::size_t written = 0u;
    Py_BEGIN_ALLOW_THREADS
    std::lock_guard<std::mutex> lk(st->mu);
    const auto* raw_ptr = static_cast<const uint8_t*>(view.buf);
    for (std::size_t i = 0u; i < count; ++i) {
        if (st->max_bytes > 0u &&
            st->writer.data().size() >= st->max_bytes) {
            break;
        }
        slc_trace_event_t ev{};
        std::memcpy(&ev, raw_ptr + i * sizeof(slc_trace_event_t), sizeof(slc_trace_event_t));
        st->writer.record_trace_event(ev);
        ++written;
    }
    Py_END_ALLOW_THREADS

    PyBuffer_Release(&view);
    return PyLong_FromSize_t(written);
}

PyObject* pfwriter_flush(PyPftraceStreamWriter* self, PyObject* Py_UNUSED(ignored)) {
    PftraceWriterState* st = self->state.load(std::memory_order_acquire);
    if (st == nullptr) {
        PyErr_SetString(PyExc_RuntimeError, "PftraceStreamWriter is not initialized");
        return nullptr;
    }
    std::string chunk;
    Py_BEGIN_ALLOW_THREADS
    std::lock_guard<std::mutex> lk(st->mu);
    chunk = st->writer.take();
    Py_END_ALLOW_THREADS
    return PyBytes_FromStringAndSize(chunk.data(), static_cast<Py_ssize_t>(chunk.size()));
}

PyObject* pfwriter_finish(PyPftraceStreamWriter* self, PyObject* Py_UNUSED(ignored)) {
    PftraceWriterState* st = self->state.load(std::memory_order_acquire);
    if (st == nullptr) {
        PyErr_SetString(PyExc_RuntimeError, "PftraceStreamWriter is not initialized");
        return nullptr;
    }
    std::string chunk;
    Py_BEGIN_ALLOW_THREADS
    std::lock_guard<std::mutex> lk(st->mu);
    chunk = st->writer.take();
    st->writer.reset();
    Py_END_ALLOW_THREADS
    return PyBytes_FromStringAndSize(chunk.data(), static_cast<Py_ssize_t>(chunk.size()));
}

PyObject* pfwriter_reset(PyPftraceStreamWriter* self, PyObject* Py_UNUSED(ignored)) {
    PftraceWriterState* st = self->state.load(std::memory_order_acquire);
    if (st == nullptr) {
        PyErr_SetString(PyExc_RuntimeError, "PftraceStreamWriter is not initialized");
        return nullptr;
    }
    Py_BEGIN_ALLOW_THREADS
    std::lock_guard<std::mutex> lk(st->mu);
    st->writer.reset();
    Py_END_ALLOW_THREADS
    Py_RETURN_NONE;
}

PyObject* pfwriter_size(PyPftraceStreamWriter* self, PyObject* Py_UNUSED(ignored)) {
    PftraceWriterState* st = self->state.load(std::memory_order_acquire);
    if (st == nullptr) {
        PyErr_SetString(PyExc_RuntimeError, "PftraceStreamWriter is not initialized");
        return nullptr;
    }
    std::size_t sz = 0u;
    Py_BEGIN_ALLOW_THREADS
    std::lock_guard<std::mutex> lk(st->mu);
    sz = st->writer.data().size();
    Py_END_ALLOW_THREADS
    return PyLong_FromSize_t(sz);
}

template <typename SnapT, typename ParseFn, typename RecordFn>
PyObject* pfwriter_record_typed_snapshot(PyPftraceStreamWriter* self,
                                         PyObject* args,
                                         PyObject* kwds,
                                         const char* method_name,
                                         ParseFn parse_fn,
                                         RecordFn record_fn) {
    static char* kwlist[] = {
        const_cast<char*>("ts_ns"),
        const_cast<char*>("obj_id"),
        const_cast<char*>("snapshot"),
        nullptr
    };
    unsigned long long ts_ns = 0ULL;
    unsigned int obj_id = 0u;
    PyObject* snap_obj = nullptr;
    PftraceWriterState* st = self->state.load(std::memory_order_acquire);
    if (st == nullptr) {
        PyErr_SetString(PyExc_RuntimeError, "PftraceStreamWriter is not initialized");
        return nullptr;
    }
    if (!PyArg_ParseTupleAndKeywords(
            args, kwds, "KIO", kwlist, &ts_ns, &obj_id, &snap_obj)) {
        (void)method_name;
        return nullptr;
    }
    SnapT snap{};
    if (parse_fn(snap_obj, snap) < 0) {
        return nullptr;
    }
    bool written = false;
    Py_BEGIN_ALLOW_THREADS
    std::lock_guard<std::mutex> lk(st->mu);
    if (st->max_bytes == 0u || st->writer.data().size() < st->max_bytes) {
        record_fn(st->writer, static_cast<uint64_t>(ts_ns), static_cast<uint32_t>(obj_id), snap);
        written = true;
    }
    Py_END_ALLOW_THREADS
    return PyBool_FromLong(written ? 1 : 0);
}

#define SLC_TEL_PF_METHOD(FnName, SnapType, ParseFn, WriterMethod)                                 \
    PyObject* FnName(PyPftraceStreamWriter* self, PyObject* args, PyObject* kwds) {                \
        return pfwriter_record_typed_snapshot<sluice::telemetry::SnapType>(                        \
            self, args, kwds, #FnName, ParseFn,                                                    \
            [](sluice::telemetry::PftraceStreamWriter& w, uint64_t ts, uint32_t id,                \
               const sluice::telemetry::SnapType& s) { w.WriterMethod(ts, id, s); });              \
    }

SLC_TEL_PF_METHOD(pfwriter_record_micro_pool, MicroPoolSnapshot,
                  parse_micro_pool_snapshot, record_micro_pool_stats)
SLC_TEL_PF_METHOD(pfwriter_record_sharded_byte_cache, ShardedByteCacheSnapshot,
                  parse_sharded_byte_cache_snapshot, record_sharded_byte_cache_stats)
SLC_TEL_PF_METHOD(pfwriter_record_net_loop, NetLoopSnapshot,
                  parse_net_loop_snapshot, record_net_loop_stats)
SLC_TEL_PF_METHOD(pfwriter_record_circuit_breaker, CircuitBreakerSnapshot,
                  parse_circuit_breaker_snapshot, record_circuit_breaker_stats)
SLC_TEL_PF_METHOD(pfwriter_record_retry_budget, RetryBudgetSnapshot,
                  parse_retry_budget_snapshot, record_retry_budget_stats)
SLC_TEL_PF_METHOD(pfwriter_record_gcra_rate_limiter, GcraRateLimiterSnapshot,
                  parse_gcra_rate_limiter_snapshot, record_gcra_rate_limiter_stats)
SLC_TEL_PF_METHOD(pfwriter_record_adaptive_controller, AdaptiveControllerSnapshot,
                  parse_adaptive_controller_snapshot, record_adaptive_controller_stats)
SLC_TEL_PF_METHOD(pfwriter_record_codel_shedder, CodelShedderSnapshot,
                  parse_codel_shedder_snapshot, record_codel_shedder_stats)
SLC_TEL_PF_METHOD(pfwriter_record_hedge_controller, HedgeControllerSnapshot,
                  parse_hedge_controller_snapshot, record_hedge_controller_stats)
SLC_TEL_PF_METHOD(pfwriter_record_ipc_ring, IpcRingSnapshot,
                  parse_ipc_ring_snapshot, record_ipc_ring_stats)
SLC_TEL_PF_METHOD(pfwriter_record_weighted_fair_quota, WeightedFairQuotaSnapshot,
                  parse_weighted_fair_quota_snapshot, record_weighted_fair_quota_stats)
SLC_TEL_PF_METHOD(pfwriter_record_tenant_concurrency_quota, TenantConcurrencyQuotaSnapshot,
                  parse_tenant_concurrency_quota_snapshot, record_tenant_concurrency_quota_stats)
SLC_TEL_PF_METHOD(pfwriter_record_priority_load_shedder, PriorityLoadShedderSnapshot,
                  parse_priority_load_shedder_snapshot, record_priority_load_shedder_stats)
SLC_TEL_PF_METHOD(pfwriter_record_committer_ingress, CommitterIngressSnapshot,
                  parse_committer_ingress_snapshot, record_committer_ingress_stats)
SLC_TEL_PF_METHOD(pfwriter_record_shm_slab_pool, ShmSlabPoolSnapshot,
                  parse_shm_slab_pool_snapshot, record_shm_slab_pool_stats)
SLC_TEL_PF_METHOD(pfwriter_record_task_group, TaskGroupSnapshot,
                  parse_task_group_snapshot, record_task_group_stats)

#undef SLC_TEL_PF_METHOD

PyObject* pfwriter_record_module_snapshot(
    PyPftraceStreamWriter* self, PyObject* args, PyObject* kwds) {
    static char* kwlist[] = {
        const_cast<char*>("kind"),
        const_cast<char*>("ts_ns"),
        const_cast<char*>("obj_id"),
        const_cast<char*>("snapshot"),
        nullptr
    };
    const char* kind = nullptr;
    unsigned long long ts_ns = 0ULL;
    unsigned int obj_id = 0u;
    PyObject* snap_obj = nullptr;
    PftraceWriterState* st = self->state.load(std::memory_order_acquire);
    if (st == nullptr) {
        PyErr_SetString(PyExc_RuntimeError, "PftraceStreamWriter is not initialized");
        return nullptr;
    }
    if (!PyArg_ParseTupleAndKeywords(
            args, kwds, "sKIO:record_module_snapshot", kwlist,
            &kind, &ts_ns, &obj_id, &snap_obj)) {
        return nullptr;
    }

    auto dispatch = [&](auto snap_val, auto parse_fn, auto record_fn) -> PyObject* {
        if (parse_fn(snap_obj, snap_val) < 0) {
            return nullptr;
        }
        bool written = false;
        Py_BEGIN_ALLOW_THREADS
        std::lock_guard<std::mutex> lk(st->mu);
        if (st->max_bytes == 0u || st->writer.data().size() < st->max_bytes) {
            record_fn(st->writer, static_cast<uint64_t>(ts_ns), static_cast<uint32_t>(obj_id), snap_val);
            written = true;
        }
        Py_END_ALLOW_THREADS
        return PyBool_FromLong(written ? 1 : 0);
    };

    if (std::strcmp(kind, "micro_pool") == 0) {
        return dispatch(sluice::telemetry::MicroPoolSnapshot{}, parse_micro_pool_snapshot,
                        [](auto& w, uint64_t t, uint32_t id, const auto& s) { w.record_micro_pool_stats(t, id, s); });
    }
    if (std::strcmp(kind, "sharded_byte_cache") == 0) {
        return dispatch(sluice::telemetry::ShardedByteCacheSnapshot{}, parse_sharded_byte_cache_snapshot,
                        [](auto& w, uint64_t t, uint32_t id, const auto& s) { w.record_sharded_byte_cache_stats(t, id, s); });
    }
    if (std::strcmp(kind, "net_loop") == 0) {
        return dispatch(sluice::telemetry::NetLoopSnapshot{}, parse_net_loop_snapshot,
                        [](auto& w, uint64_t t, uint32_t id, const auto& s) { w.record_net_loop_stats(t, id, s); });
    }
    if (std::strcmp(kind, "circuit_breaker") == 0) {
        return dispatch(sluice::telemetry::CircuitBreakerSnapshot{}, parse_circuit_breaker_snapshot,
                        [](auto& w, uint64_t t, uint32_t id, const auto& s) { w.record_circuit_breaker_stats(t, id, s); });
    }
    if (std::strcmp(kind, "retry_budget") == 0) {
        return dispatch(sluice::telemetry::RetryBudgetSnapshot{}, parse_retry_budget_snapshot,
                        [](auto& w, uint64_t t, uint32_t id, const auto& s) { w.record_retry_budget_stats(t, id, s); });
    }
    if (std::strcmp(kind, "gcra_rate_limiter") == 0) {
        return dispatch(sluice::telemetry::GcraRateLimiterSnapshot{}, parse_gcra_rate_limiter_snapshot,
                        [](auto& w, uint64_t t, uint32_t id, const auto& s) { w.record_gcra_rate_limiter_stats(t, id, s); });
    }
    if (std::strcmp(kind, "adaptive_controller") == 0) {
        return dispatch(sluice::telemetry::AdaptiveControllerSnapshot{}, parse_adaptive_controller_snapshot,
                        [](auto& w, uint64_t t, uint32_t id, const auto& s) { w.record_adaptive_controller_stats(t, id, s); });
    }
    if (std::strcmp(kind, "codel_shedder") == 0) {
        return dispatch(sluice::telemetry::CodelShedderSnapshot{}, parse_codel_shedder_snapshot,
                        [](auto& w, uint64_t t, uint32_t id, const auto& s) { w.record_codel_shedder_stats(t, id, s); });
    }
    if (std::strcmp(kind, "hedge_controller") == 0) {
        return dispatch(sluice::telemetry::HedgeControllerSnapshot{}, parse_hedge_controller_snapshot,
                        [](auto& w, uint64_t t, uint32_t id, const auto& s) { w.record_hedge_controller_stats(t, id, s); });
    }
    if (std::strcmp(kind, "ipc_ring") == 0) {
        return dispatch(sluice::telemetry::IpcRingSnapshot{}, parse_ipc_ring_snapshot,
                        [](auto& w, uint64_t t, uint32_t id, const auto& s) { w.record_ipc_ring_stats(t, id, s); });
    }
    if (std::strcmp(kind, "weighted_fair_quota") == 0) {
        return dispatch(sluice::telemetry::WeightedFairQuotaSnapshot{}, parse_weighted_fair_quota_snapshot,
                        [](auto& w, uint64_t t, uint32_t id, const auto& s) { w.record_weighted_fair_quota_stats(t, id, s); });
    }
    if (std::strcmp(kind, "tenant_concurrency_quota") == 0) {
        return dispatch(sluice::telemetry::TenantConcurrencyQuotaSnapshot{}, parse_tenant_concurrency_quota_snapshot,
                        [](auto& w, uint64_t t, uint32_t id, const auto& s) { w.record_tenant_concurrency_quota_stats(t, id, s); });
    }
    if (std::strcmp(kind, "priority_load_shedder") == 0) {
        return dispatch(sluice::telemetry::PriorityLoadShedderSnapshot{}, parse_priority_load_shedder_snapshot,
                        [](auto& w, uint64_t t, uint32_t id, const auto& s) { w.record_priority_load_shedder_stats(t, id, s); });
    }
    if (std::strcmp(kind, "committer_ingress") == 0) {
        return dispatch(sluice::telemetry::CommitterIngressSnapshot{}, parse_committer_ingress_snapshot,
                        [](auto& w, uint64_t t, uint32_t id, const auto& s) { w.record_committer_ingress_stats(t, id, s); });
    }
    if (std::strcmp(kind, "shm_slab_pool") == 0) {
        return dispatch(sluice::telemetry::ShmSlabPoolSnapshot{}, parse_shm_slab_pool_snapshot,
                        [](auto& w, uint64_t t, uint32_t id, const auto& s) { w.record_shm_slab_pool_stats(t, id, s); });
    }
    if (std::strcmp(kind, "task_group") == 0) {
        return dispatch(sluice::telemetry::TaskGroupSnapshot{}, parse_task_group_snapshot,
                        [](auto& w, uint64_t t, uint32_t id, const auto& s) { w.record_task_group_stats(t, id, s); });
    }
    PyErr_Format(PyExc_ValueError, "unknown module snapshot kind: '%s'", kind);
    return nullptr;
}

PyMethodDef pfwriter_methods[] = {
    {"write_raw", SLC_TEL_CFUNC(pfwriter_write_raw), METH_VARARGS,
     "Write 64-byte slc_trace_event_t records -> number of events written"},
    {"record_module_snapshot", SLC_TEL_CFUNC(pfwriter_record_module_snapshot),
     METH_VARARGS | METH_KEYWORDS,
     "Record any of the 16 module snapshots by kind name -> bool"},
    {"record_micro_pool_stats", SLC_TEL_CFUNC(pfwriter_record_micro_pool),
     METH_VARARGS | METH_KEYWORDS, "Record MicroPoolSnapshot counters -> bool"},
    {"record_sharded_byte_cache_stats", SLC_TEL_CFUNC(pfwriter_record_sharded_byte_cache),
     METH_VARARGS | METH_KEYWORDS, "Record ShardedByteCacheSnapshot counters -> bool"},
    {"record_net_loop_stats", SLC_TEL_CFUNC(pfwriter_record_net_loop),
     METH_VARARGS | METH_KEYWORDS, "Record NetLoopSnapshot counters -> bool"},
    {"record_circuit_breaker_stats", SLC_TEL_CFUNC(pfwriter_record_circuit_breaker),
     METH_VARARGS | METH_KEYWORDS, "Record CircuitBreakerSnapshot counters -> bool"},
    {"record_retry_budget_stats", SLC_TEL_CFUNC(pfwriter_record_retry_budget),
     METH_VARARGS | METH_KEYWORDS, "Record RetryBudgetSnapshot counters -> bool"},
    {"record_gcra_rate_limiter_stats", SLC_TEL_CFUNC(pfwriter_record_gcra_rate_limiter),
     METH_VARARGS | METH_KEYWORDS, "Record GcraRateLimiterSnapshot counters -> bool"},
    {"record_adaptive_controller_stats", SLC_TEL_CFUNC(pfwriter_record_adaptive_controller),
     METH_VARARGS | METH_KEYWORDS, "Record AdaptiveControllerSnapshot counters -> bool"},
    {"record_codel_shedder_stats", SLC_TEL_CFUNC(pfwriter_record_codel_shedder),
     METH_VARARGS | METH_KEYWORDS, "Record CodelShedderSnapshot counters -> bool"},
    {"record_hedge_controller_stats", SLC_TEL_CFUNC(pfwriter_record_hedge_controller),
     METH_VARARGS | METH_KEYWORDS, "Record HedgeControllerSnapshot counters -> bool"},
    {"record_ipc_ring_stats", SLC_TEL_CFUNC(pfwriter_record_ipc_ring),
     METH_VARARGS | METH_KEYWORDS, "Record IpcRingSnapshot counters -> bool"},
    {"record_weighted_fair_quota_stats", SLC_TEL_CFUNC(pfwriter_record_weighted_fair_quota),
     METH_VARARGS | METH_KEYWORDS, "Record WeightedFairQuotaSnapshot counters -> bool"},
    {"record_tenant_concurrency_quota_stats", SLC_TEL_CFUNC(pfwriter_record_tenant_concurrency_quota),
     METH_VARARGS | METH_KEYWORDS, "Record TenantConcurrencyQuotaSnapshot counters -> bool"},
    {"record_priority_load_shedder_stats", SLC_TEL_CFUNC(pfwriter_record_priority_load_shedder),
     METH_VARARGS | METH_KEYWORDS, "Record PriorityLoadShedderSnapshot counters -> bool"},
    {"record_committer_ingress_stats", SLC_TEL_CFUNC(pfwriter_record_committer_ingress),
     METH_VARARGS | METH_KEYWORDS, "Record CommitterIngressSnapshot counters -> bool"},
    {"record_shm_slab_pool_stats", SLC_TEL_CFUNC(pfwriter_record_shm_slab_pool),
     METH_VARARGS | METH_KEYWORDS, "Record ShmSlabPoolSnapshot counters -> bool"},
    {"record_task_group_stats", SLC_TEL_CFUNC(pfwriter_record_task_group),
     METH_VARARGS | METH_KEYWORDS, "Record TaskGroupSnapshot counters -> bool"},
    {"flush", SLC_TEL_CFUNC(pfwriter_flush), METH_NOARGS,
     "Drain buffered .pftrace bytes while keeping incremental track descriptor state"},
    {"finish", SLC_TEL_CFUNC(pfwriter_finish), METH_NOARGS,
     "Drain remaining .pftrace bytes and reset the stream writer"},
    {"reset", SLC_TEL_CFUNC(pfwriter_reset), METH_NOARGS,
     "Clear buffered bytes and descriptor cache"},
    {"size", SLC_TEL_CFUNC(pfwriter_size), METH_NOARGS,
     "Return current buffered byte count"},
    {nullptr, nullptr, 0, nullptr}
};

PyType_Slot pfwriter_slots[] = {
    {Py_tp_doc, const_cast<char*>("Bounded incremental Perfetto .pftrace stream writer (O(1) UUID cache)")},
    {Py_tp_new, reinterpret_cast<void*>(pfwriter_new)},
    {Py_tp_init, reinterpret_cast<void*>(pfwriter_init)},
    {Py_tp_dealloc, reinterpret_cast<void*>(pfwriter_dealloc)},
    {Py_tp_traverse, reinterpret_cast<void*>(pfwriter_traverse)},
    {Py_tp_clear, reinterpret_cast<void*>(pfwriter_clear)},
    {Py_tp_methods, pfwriter_methods},
    {0, nullptr}
};

PyType_Spec pfwriter_spec = {
    "sluice._telemetry_ext.PftraceStreamWriter",
    sizeof(PyPftraceStreamWriter),
    0,
    SLC_TEL_BASE_TPFLAGS,
    pfwriter_slots
};

/* ==========================================================================
 * 3. encode_otlp_metrics & encode_otlp_traces
 * ========================================================================== */
PyObject* mod_encode_otlp_metrics(PyObject* mod, PyObject* args, PyObject* kwds) {
    static char* kwlist[] = {
        const_cast<char*>("engine"),
        const_cast<char*>("gates"),
        const_cast<char*>("lanes"),
        const_cast<char*>("committers"),
        const_cast<char*>("cqs"),
        const_cast<char*>("service_name"),
        const_cast<char*>("micro_pools"),
        const_cast<char*>("byte_caches"),
        const_cast<char*>("net_loops"),
        const_cast<char*>("circuit_breakers"),
        const_cast<char*>("retry_budgets"),
        const_cast<char*>("gcra_limiters"),
        const_cast<char*>("adaptive_controllers"),
        const_cast<char*>("codel_shedders"),
        const_cast<char*>("hedge_controllers"),
        const_cast<char*>("ipc_rings"),
        const_cast<char*>("fair_quotas"),
        const_cast<char*>("tenant_quotas"),
        const_cast<char*>("priority_shedders"),
        const_cast<char*>("committer_ingresses"),
        const_cast<char*>("shm_slab_pools"),
        const_cast<char*>("task_groups"),
        nullptr
    };
    PyObject* eng_obj = nullptr;
    PyObject* gates_obj = Py_None;
    PyObject* lanes_obj = Py_None;
    PyObject* committers_obj = Py_None;
    PyObject* cqs_obj = Py_None;
    const char* svc_name = "sluice";
    Py_ssize_t svc_len = 6;
    ModuleSnapshotArgs m{};

    if (!PyArg_ParseTupleAndKeywords(
            args, kwds, "O|$OOOOs#OOOOOOOOOOOOOOOO:encode_otlp_metrics", kwlist,
            &eng_obj, &gates_obj, &lanes_obj, &committers_obj, &cqs_obj,
            &svc_name, &svc_len,
            &m.micro_pools, &m.byte_caches, &m.net_loops, &m.circuit_breakers,
            &m.retry_budgets, &m.gcra_limiters, &m.adaptive_controllers, &m.codel_shedders,
            &m.hedge_controllers, &m.ipc_rings, &m.fair_quotas, &m.tenant_quotas,
            &m.priority_shedders, &m.committer_ingresses, &m.shm_slab_pools, &m.task_groups)) {
        return nullptr;
    }

    const slc_py_c_api_t* api = get_c_api(mod);
    if (api == nullptr) {
        return nullptr;
    }

    sluice::telemetry::TelemetrySnapshot snap{};
    snap.service_name.assign(svc_name, static_cast<std::size_t>(svc_len));
    snap.time_unix_ns = unix_now_ns();
    if (populate_snapshot(api, eng_obj, gates_obj, lanes_obj, committers_obj, cqs_obj, snap) < 0 ||
        populate_module_snapshots(m, snap) < 0) {
        return nullptr;
    }

    std::string encoded;
    Py_BEGIN_ALLOW_THREADS
    encoded = sluice::telemetry::encode_otlp_metrics_protobuf(snap);
    Py_END_ALLOW_THREADS

    return PyBytes_FromStringAndSize(encoded.data(), static_cast<Py_ssize_t>(encoded.size()));
}

PyObject* mod_encode_otlp_traces(PyObject* Py_UNUSED(mod), PyObject* args, PyObject* kwds) {
    static char* kwlist[] = {
        const_cast<char*>("raw_trace_bytes"),
        const_cast<char*>("service_name"),
        const_cast<char*>("wall_clock_offset_ns"),
        nullptr
    };
    Py_buffer view{};
    const char* svc_name = "sluice";
    Py_ssize_t svc_len = 6;
    long long wall_clock_offset_ns = 0LL;

    if (!PyArg_ParseTupleAndKeywords(
            args, kwds, "y*|$s#L:encode_otlp_traces", kwlist,
            &view, &svc_name, &svc_len, &wall_clock_offset_ns)) {
        return nullptr;
    }
    if (view.len < 0 || (static_cast<std::size_t>(view.len) % sizeof(slc_trace_event_t)) != 0u) {
        PyBuffer_Release(&view);
        PyErr_SetString(PyExc_ValueError,
                        "raw_trace_bytes length must be a multiple of 64 bytes");
        return nullptr;
    }

    const std::size_t count = static_cast<std::size_t>(view.len) / sizeof(slc_trace_event_t);
    const std::string_view svc_sv(svc_name, static_cast<std::size_t>(svc_len));
    std::string encoded;
    Py_BEGIN_ALLOW_THREADS
    std::vector<slc_trace_event_t> events(count);
    if (count > 0u) {
        std::memcpy(events.data(), view.buf, count * sizeof(slc_trace_event_t));
    }
    encoded = sluice::telemetry::encode_otlp_traces_protobuf(
        events.empty() ? nullptr : events.data(),
        count,
        svc_sv,
        0u,
        static_cast<int64_t>(wall_clock_offset_ns));
    Py_END_ALLOW_THREADS

    PyBuffer_Release(&view);
    return PyBytes_FromStringAndSize(encoded.data(), static_cast<Py_ssize_t>(encoded.size()));
}

/* ==========================================================================
 * 4. LiveTraceAnalyzer (zero-heap open-addressing incremental trace analyzer)
 * ========================================================================== */
int tel_dict_set_u64(PyObject* d, const char* k, uint64_t v) noexcept {
    PyObject* o = PyLong_FromUnsignedLongLong(static_cast<unsigned long long>(v));
    if (o == nullptr) {
        return -1;
    }
    const int rc = PyDict_SetItemString(d, k, o);
    Py_DECREF(o);
    return rc;
}

int tel_dict_set_bool(PyObject* d, const char* k, bool v) noexcept {
    PyObject* o = PyBool_FromLong(v ? 1 : 0);
    if (o == nullptr) {
        return -1;
    }
    const int rc = PyDict_SetItemString(d, k, o);
    Py_DECREF(o);
    return rc;
}

struct LiveAnalyzerState {
    std::mutex mu;
    sluice::telemetry::LiveTraceAnalyzer<1024u> analyzer;

    explicit LiveAnalyzerState(const sluice::telemetry::LiveAnalyzerConfig& cfg) noexcept
        : analyzer(cfg) {}
};

struct PyLiveTraceAnalyzer {
    PyObject_HEAD
    std::atomic<LiveAnalyzerState*> state;
};

int live_analyzer_traverse(PyLiveTraceAnalyzer* self, visitproc visit, void* arg) {
    Py_VISIT(Py_TYPE(reinterpret_cast<PyObject*>(self)));
    return 0;
}

int live_analyzer_clear(PyLiveTraceAnalyzer* Py_UNUSED(self)) {
    return 0;
}

void live_analyzer_dealloc(PyLiveTraceAnalyzer* self) {
    PyObject_GC_UnTrack(self);
    LiveAnalyzerState* st = self->state.exchange(nullptr, std::memory_order_acq_rel);
    delete st;
    PyTypeObject* tp = Py_TYPE(reinterpret_cast<PyObject*>(self));
    slc_tel_type_free(tp, reinterpret_cast<PyObject*>(self));
    Py_DECREF(tp);
}

PyObject* live_analyzer_new(PyTypeObject* type, PyObject* Py_UNUSED(args), PyObject* Py_UNUSED(kwds)) {
    auto* self = reinterpret_cast<PyLiveTraceAnalyzer*>(slc_tel_type_alloc(type, 0));
    if (self != nullptr) {
        new (&self->state) std::atomic<LiveAnalyzerState*>(nullptr);
    }
    return reinterpret_cast<PyObject*>(self);
}

int live_analyzer_init(PyLiveTraceAnalyzer* self, PyObject* args, PyObject* kwds) {
    static char* kwlist[] = {
        const_cast<char*>("hol_stall_threshold_ns"),
        const_cast<char*>("cancel_storm_threshold"),
        const_cast<char*>("wait_p99_threshold_ns"),
        nullptr
    };
    unsigned long long hol_stall_ns = 10000000ULL;
    unsigned long long cancel_thresh = 32ULL;
    unsigned long long wait_p99_ns = 50000000ULL;

    if (self->state.load(std::memory_order_acquire) != nullptr) {
        PyErr_SetString(PyExc_RuntimeError, "LiveTraceAnalyzer is already initialized");
        return -1;
    }
    if (!PyArg_ParseTupleAndKeywords(
            args, kwds, "|KKK:LiveTraceAnalyzer", kwlist,
            &hol_stall_ns, &cancel_thresh, &wait_p99_ns)) {
        return -1;
    }

    sluice::telemetry::LiveAnalyzerConfig cfg{};
    cfg.hol_stall_threshold_ns = static_cast<uint64_t>(hol_stall_ns);
    cfg.cancel_storm_threshold = static_cast<uint64_t>(cancel_thresh);
    cfg.wait_p99_threshold_ns = static_cast<uint64_t>(wait_p99_ns);

    auto* st = new (std::nothrow) LiveAnalyzerState(cfg);
    if (st == nullptr) {
        PyErr_NoMemory();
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
        PyErr_SetString(PyExc_RuntimeError, "LiveTraceAnalyzer is already initialized");
        return -1;
    }
    return 0;
}

PyObject* live_analyzer_ingest_raw(PyLiveTraceAnalyzer* self, PyObject* args) {
    Py_buffer view{};
    LiveAnalyzerState* st = self->state.load(std::memory_order_acquire);
    if (st == nullptr) {
        PyErr_SetString(PyExc_RuntimeError, "LiveTraceAnalyzer is not initialized");
        return nullptr;
    }
    if (!PyArg_ParseTuple(args, "y*:ingest_raw", &view)) {
        return nullptr;
    }
    if (view.len < 0 || (static_cast<std::size_t>(view.len) % sizeof(slc_trace_event_t)) != 0u) {
        PyBuffer_Release(&view);
        PyErr_SetString(PyExc_ValueError,
                        "raw_trace_bytes length must be a multiple of 64 bytes");
        return nullptr;
    }

    const std::size_t count = static_cast<std::size_t>(view.len) / sizeof(slc_trace_event_t);
    std::size_t ingested = 0u;
    Py_BEGIN_ALLOW_THREADS
    std::lock_guard<std::mutex> lk(st->mu);
    const auto* raw_ptr = static_cast<const uint8_t*>(view.buf);
    slc_trace_event_t batch[64]{};
    std::size_t offset = 0u;
    while (offset < count) {
        const std::size_t chunk = ((count - offset) < 64u) ? (count - offset) : 64u;
        std::memcpy(batch, raw_ptr + offset * sizeof(slc_trace_event_t),
                    chunk * sizeof(slc_trace_event_t));
        ingested += st->analyzer.ingest(batch, chunk);
        offset += chunk;
    }
    Py_END_ALLOW_THREADS

    PyBuffer_Release(&view);
    return PyLong_FromSize_t(ingested);
}

PyObject* live_analyzer_snapshot(PyLiveTraceAnalyzer* self, PyObject* args, PyObject* kwds) {
    static char* kwlist[] = {const_cast<char*>("now_ns"), nullptr};
    PyObject* now_obj = Py_None;
    LiveAnalyzerState* st = self->state.load(std::memory_order_acquire);
    if (st == nullptr) {
        PyErr_SetString(PyExc_RuntimeError, "LiveTraceAnalyzer is not initialized");
        return nullptr;
    }
    if (!PyArg_ParseTupleAndKeywords(args, kwds, "|O:snapshot", kwlist, &now_obj)) {
        return nullptr;
    }
    uint64_t now_ns = 0u;
    if (now_obj != nullptr && now_obj != Py_None) {
        const unsigned long long v = PyLong_AsUnsignedLongLong(now_obj);
        if (v == static_cast<unsigned long long>(-1) && PyErr_Occurred()) {
            return nullptr;
        }
        now_ns = static_cast<uint64_t>(v);
    }

    sluice::telemetry::LiveAnalysisSnapshot snap{};
    Py_BEGIN_ALLOW_THREADS
    std::lock_guard<std::mutex> lk(st->mu);
    snap = st->analyzer.snapshot(now_ns);
    Py_END_ALLOW_THREADS

    PyObject* root = PyDict_New();
    PyObject* wait_dict = PyDict_New();
    PyObject* hol_dict = PyDict_New();
    PyObject* cancel_list = PyList_New(static_cast<Py_ssize_t>(snap.cancel_storm_len));
    if (root == nullptr || wait_dict == nullptr || hol_dict == nullptr || cancel_list == nullptr) {
        Py_XDECREF(root);
        Py_XDECREF(wait_dict);
        Py_XDECREF(hol_dict);
        Py_XDECREF(cancel_list);
        return nullptr;
    }

    for (std::size_t r = 0u; r < sluice::telemetry::LiveAnalysisSnapshot::kWaitReasonCount; ++r) {
        if (snap.wait_reason_samples[r] > 0u) {
            PyObject* rk = PyLong_FromSize_t(r);
            PyObject* rv = PyLong_FromUnsignedLongLong(
                static_cast<unsigned long long>(snap.wait_reason_p99_us[r]));
            if (rk == nullptr || rv == nullptr || PyDict_SetItem(wait_dict, rk, rv) < 0) {
                Py_XDECREF(rk);
                Py_XDECREF(rv);
                Py_DECREF(root);
                Py_DECREF(wait_dict);
                Py_DECREF(hol_dict);
                Py_DECREF(cancel_list);
                return nullptr;
            }
            Py_DECREF(rk);
            Py_DECREF(rv);
        }
    }

    for (std::size_t i = 0u; i < snap.cancel_storm_len; ++i) {
        PyObject* cid = PyLong_FromUnsignedLongLong(
            static_cast<unsigned long long>(snap.cancel_storm_top[i].cause_id));
        PyObject* cnt = PyLong_FromUnsignedLongLong(
            static_cast<unsigned long long>(snap.cancel_storm_top[i].count));
        if (cid == nullptr || cnt == nullptr) {
            Py_XDECREF(cid);
            Py_XDECREF(cnt);
            Py_DECREF(root);
            Py_DECREF(wait_dict);
            Py_DECREF(hol_dict);
            Py_DECREF(cancel_list);
            return nullptr;
        }
        PyObject* pair = PyTuple_Pack(2, cid, cnt);
        Py_DECREF(cid);
        Py_DECREF(cnt);
        if (pair == nullptr) {
            Py_DECREF(root);
            Py_DECREF(wait_dict);
            Py_DECREF(hol_dict);
            Py_DECREF(cancel_list);
            return nullptr;
        }
        if (PyList_SetItem(cancel_list, static_cast<Py_ssize_t>(i), pair) < 0) {
            Py_DECREF(root);
            Py_DECREF(wait_dict);
            Py_DECREF(hol_dict);
            Py_DECREF(cancel_list);
            return nullptr;
        }
    }

    if (tel_dict_set_bool(hol_dict, "stalled", snap.committer_hol.stalled) < 0 ||
        tel_dict_set_u64(hol_dict, "obj_id", snap.committer_hol.obj_id) < 0 ||
        tel_dict_set_u64(hol_dict, "ordinal", snap.committer_hol.ordinal) < 0 ||
        tel_dict_set_u64(hol_dict, "ticket_id", snap.committer_hol.ticket_id) < 0 ||
        tel_dict_set_u64(hol_dict, "stall_ns", snap.committer_hol.stall_ns) < 0 ||
        tel_dict_set_u64(hol_dict, "blocked_waiters", snap.committer_hol.blocked_waiters) < 0 ||
        tel_dict_set_u64(root, "events_processed", snap.events_processed) < 0 ||
        tel_dict_set_u64(root, "table_evictions", snap.table_evictions) < 0 ||
        tel_dict_set_bool(root, "alert_triggered", snap.alert_triggered) < 0 ||
        tel_dict_set_u64(root, "alert_reason_mask", snap.alert_reason_mask) < 0 ||
        PyDict_SetItemString(root, "wait_reason_p99_us", wait_dict) < 0 ||
        PyDict_SetItemString(root, "committer_hol", hol_dict) < 0 ||
        PyDict_SetItemString(root, "cancel_storm_top", cancel_list) < 0) {
        Py_DECREF(root);
        Py_DECREF(wait_dict);
        Py_DECREF(hol_dict);
        Py_DECREF(cancel_list);
        return nullptr;
    }
    Py_DECREF(wait_dict);
    Py_DECREF(hol_dict);
    Py_DECREF(cancel_list);
    return root;
}

PyObject* live_analyzer_reset(PyLiveTraceAnalyzer* self, PyObject* Py_UNUSED(ignored)) {
    LiveAnalyzerState* st = self->state.load(std::memory_order_acquire);
    if (st == nullptr) {
        PyErr_SetString(PyExc_RuntimeError, "LiveTraceAnalyzer is not initialized");
        return nullptr;
    }
    Py_BEGIN_ALLOW_THREADS
    std::lock_guard<std::mutex> lk(st->mu);
    st->analyzer.reset();
    Py_END_ALLOW_THREADS
    Py_RETURN_NONE;
}

PyMethodDef live_analyzer_methods[] = {
    {"ingest_raw", SLC_TEL_CFUNC(live_analyzer_ingest_raw), METH_VARARGS,
     "Zero-heap incremental ingest of 64-byte slc_trace_event_t buffer -> count"},
    {"snapshot", SLC_TEL_CFUNC(live_analyzer_snapshot), METH_VARARGS | METH_KEYWORDS,
     "Return structured wait-reason P99, committer HOL, and cancel-storm snapshot dict"},
    {"reset", SLC_TEL_CFUNC(live_analyzer_reset), METH_NOARGS,
     "Reset analyzer tables, histograms, and alert latches"},
    {nullptr, nullptr, 0, nullptr}
};

PyType_Slot live_analyzer_slots[] = {
    {Py_tp_doc, const_cast<char*>("Zero-heap incremental LiveTraceAnalyzer<1024>")},
    {Py_tp_new, reinterpret_cast<void*>(live_analyzer_new)},
    {Py_tp_init, reinterpret_cast<void*>(live_analyzer_init)},
    {Py_tp_dealloc, reinterpret_cast<void*>(live_analyzer_dealloc)},
    {Py_tp_traverse, reinterpret_cast<void*>(live_analyzer_traverse)},
    {Py_tp_clear, reinterpret_cast<void*>(live_analyzer_clear)},
    {Py_tp_methods, live_analyzer_methods},
    {0, nullptr}
};

PyType_Spec live_analyzer_spec = {
    "sluice._telemetry_ext.LiveTraceAnalyzer",
    sizeof(PyLiveTraceAnalyzer),
    0,
    SLC_TEL_BASE_TPFLAGS,
    live_analyzer_slots
};

/* ==========================================================================
 * 5. HdrHistogram (HdrHistogram<3, 36> + std::mutex, free-threaded safe)
 * ========================================================================== */
struct HdrHistogramState {
    std::mutex mu;
    sluice::telemetry::HdrHistogram<3u, 36u> hist;
};

struct PyHdrHistogram {
    PyObject_HEAD
    std::atomic<HdrHistogramState*> state;
};

int hdr_traverse(PyHdrHistogram* self, visitproc visit, void* arg) {
    Py_VISIT(Py_TYPE(reinterpret_cast<PyObject*>(self)));
    return 0;
}

int hdr_clear(PyHdrHistogram* Py_UNUSED(self)) {
    return 0;
}

void hdr_dealloc(PyHdrHistogram* self) {
    PyObject_GC_UnTrack(self);
    HdrHistogramState* st = self->state.exchange(nullptr, std::memory_order_acq_rel);
    delete st;
    PyTypeObject* tp = Py_TYPE(reinterpret_cast<PyObject*>(self));
    slc_tel_type_free(tp, reinterpret_cast<PyObject*>(self));
    Py_DECREF(tp);
}

PyObject* hdr_new(PyTypeObject* type, PyObject* Py_UNUSED(args), PyObject* Py_UNUSED(kwds)) {
    auto* self = reinterpret_cast<PyHdrHistogram*>(slc_tel_type_alloc(type, 0));
    if (self != nullptr) {
        new (&self->state) std::atomic<HdrHistogramState*>(nullptr);
    }
    return reinterpret_cast<PyObject*>(self);
}

int hdr_init(PyHdrHistogram* self, PyObject* args, PyObject* kwds) {
    static char* kwlist[] = {nullptr};
    if (!PyArg_ParseTupleAndKeywords(args, kwds, ":HdrHistogram", kwlist)) {
        return -1;
    }
    if (self->state.load(std::memory_order_acquire) != nullptr) {
        PyErr_SetString(PyExc_RuntimeError, "HdrHistogram is already initialized");
        return -1;
    }
    auto* st = new (std::nothrow) HdrHistogramState();
    if (st == nullptr) {
        PyErr_NoMemory();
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
        PyErr_SetString(PyExc_RuntimeError, "HdrHistogram is already initialized");
        return -1;
    }
    return 0;
}

HdrHistogramState* hdr_require_state(PyHdrHistogram* self) noexcept {
    HdrHistogramState* st = self->state.load(std::memory_order_acquire);
    if (st == nullptr) {
        PyErr_SetString(PyExc_RuntimeError, "HdrHistogram is not initialized");
    }
    return st;
}

PyObject* hdr_record(PyHdrHistogram* self, PyObject* args, PyObject* kwds) {
    static char* kwlist[] = {const_cast<char*>("value_ns"), nullptr};
    unsigned long long value_ns = 0ULL;
    HdrHistogramState* st = hdr_require_state(self);
    if (st == nullptr) {
        return nullptr;
    }
    if (!PyArg_ParseTupleAndKeywords(args, kwds, "K:record", kwlist, &value_ns)) {
        return nullptr;
    }
    Py_BEGIN_ALLOW_THREADS
    std::lock_guard<std::mutex> lk(st->mu);
    st->hist.record(static_cast<uint64_t>(value_ns));
    Py_END_ALLOW_THREADS
    Py_RETURN_NONE;
}

PyObject* hdr_record_n(PyHdrHistogram* self, PyObject* args, PyObject* kwds) {
    static char* kwlist[] = {const_cast<char*>("value_ns"), const_cast<char*>("count"), nullptr};
    unsigned long long value_ns = 0ULL;
    unsigned long long count = 0ULL;
    HdrHistogramState* st = hdr_require_state(self);
    if (st == nullptr) {
        return nullptr;
    }
    if (!PyArg_ParseTupleAndKeywords(args, kwds, "KK:record_n", kwlist, &value_ns, &count)) {
        return nullptr;
    }
    Py_BEGIN_ALLOW_THREADS
    std::lock_guard<std::mutex> lk(st->mu);
    st->hist.record_n(static_cast<uint64_t>(value_ns), static_cast<uint64_t>(count));
    Py_END_ALLOW_THREADS
    Py_RETURN_NONE;
}

PyObject* hdr_reset(PyHdrHistogram* self, PyObject* Py_UNUSED(ignored)) {
    HdrHistogramState* st = hdr_require_state(self);
    if (st == nullptr) {
        return nullptr;
    }
    Py_BEGIN_ALLOW_THREADS
    std::lock_guard<std::mutex> lk(st->mu);
    st->hist.reset();
    Py_END_ALLOW_THREADS
    Py_RETURN_NONE;
}

PyObject* hdr_merge(PyHdrHistogram* self, PyObject* args, PyObject* kwds) {
    static char* kwlist[] = {const_cast<char*>("other"), nullptr};
    PyObject* other_obj = nullptr;
    HdrHistogramState* st = hdr_require_state(self);
    if (st == nullptr) {
        return nullptr;
    }
    if (!PyArg_ParseTupleAndKeywords(args, kwds, "O:merge", kwlist, &other_obj)) {
        return nullptr;
    }
    auto* mod_st = static_cast<TelemetryModState*>(PyType_GetModuleState(Py_TYPE(reinterpret_cast<PyObject*>(self))));
    if (mod_st == nullptr || !PyObject_TypeCheck(other_obj, mod_st->hdr_histogram_type)) {
        PyErr_SetString(PyExc_TypeError, "other must be an HdrHistogram");
        return nullptr;
    }
    HdrHistogramState* other_st = hdr_require_state(reinterpret_cast<PyHdrHistogram*>(other_obj));
    if (other_st == nullptr) {
        return nullptr;
    }
    Py_BEGIN_ALLOW_THREADS
    if (st == other_st) {
        std::lock_guard<std::mutex> lk(st->mu);
        const auto copy = st->hist;
        st->hist.merge(copy);
    } else if (std::less<std::mutex*>{}(&st->mu, &other_st->mu)) {
        std::lock_guard<std::mutex> lk1(st->mu);
        std::lock_guard<std::mutex> lk2(other_st->mu);
        st->hist.merge(other_st->hist);
    } else {
        std::lock_guard<std::mutex> lk1(other_st->mu);
        std::lock_guard<std::mutex> lk2(st->mu);
        st->hist.merge(other_st->hist);
    }
    Py_END_ALLOW_THREADS
    Py_RETURN_NONE;
}

PyObject* hdr_diff(PyHdrHistogram* self, PyObject* args, PyObject* kwds) {
    static char* kwlist[] = {const_cast<char*>("earlier"), nullptr};
    PyObject* earlier_obj = nullptr;
    HdrHistogramState* st = hdr_require_state(self);
    if (st == nullptr) {
        return nullptr;
    }
    if (!PyArg_ParseTupleAndKeywords(args, kwds, "O:diff", kwlist, &earlier_obj)) {
        return nullptr;
    }
    auto* mod_st = static_cast<TelemetryModState*>(PyType_GetModuleState(Py_TYPE(reinterpret_cast<PyObject*>(self))));
    if (mod_st == nullptr || !PyObject_TypeCheck(earlier_obj, mod_st->hdr_histogram_type)) {
        PyErr_SetString(PyExc_TypeError, "earlier must be an HdrHistogram");
        return nullptr;
    }
    HdrHistogramState* earlier_st =
        hdr_require_state(reinterpret_cast<PyHdrHistogram*>(earlier_obj));
    if (earlier_st == nullptr) {
        return nullptr;
    }

    sluice::telemetry::HdrHistogram<3u, 36u> delta;
    Py_BEGIN_ALLOW_THREADS
    if (st == earlier_st) {
        std::lock_guard<std::mutex> lk(st->mu);
        delta = st->hist.diff(st->hist);
    } else if (std::less<std::mutex*>{}(&st->mu, &earlier_st->mu)) {
        std::lock_guard<std::mutex> lk1(st->mu);
        std::lock_guard<std::mutex> lk2(earlier_st->mu);
        delta = st->hist.diff(earlier_st->hist);
    } else {
        std::lock_guard<std::mutex> lk1(earlier_st->mu);
        std::lock_guard<std::mutex> lk2(st->mu);
        delta = st->hist.diff(earlier_st->hist);
    }
    Py_END_ALLOW_THREADS

    auto* out = reinterpret_cast<PyHdrHistogram*>(
        slc_tel_type_alloc(mod_st->hdr_histogram_type, 0));
    if (out == nullptr) {
        return nullptr;
    }
    new (&out->state) std::atomic<HdrHistogramState*>(nullptr);
    auto* out_st = new (std::nothrow) HdrHistogramState();
    if (out_st == nullptr) {
        Py_DECREF(out);
        return PyErr_NoMemory();
    }
    out_st->hist = delta;
    out->state.store(out_st, std::memory_order_release);
    return reinterpret_cast<PyObject*>(out);
}

PyObject* hdr_percentile(PyHdrHistogram* self, PyObject* args, PyObject* kwds) {
    static char* kwlist[] = {const_cast<char*>("q"), nullptr};
    double q = 0.0;
    HdrHistogramState* st = hdr_require_state(self);
    if (st == nullptr) {
        return nullptr;
    }
    if (!PyArg_ParseTupleAndKeywords(args, kwds, "d:percentile", kwlist, &q)) {
        return nullptr;
    }
    if (!std::isfinite(q) || q < 0.0 || q > 1.0) {
        PyErr_SetString(PyExc_ValueError, "q must be a finite float in [0.0, 1.0]");
        return nullptr;
    }
    uint64_t val = 0u;
    Py_BEGIN_ALLOW_THREADS
    std::lock_guard<std::mutex> lk(st->mu);
    val = st->hist.percentile(q);
    Py_END_ALLOW_THREADS
    return PyLong_FromUnsignedLongLong(static_cast<unsigned long long>(val));
}

PyObject* hdr_encode_otlp_exponential(PyHdrHistogram* self, PyObject* args, PyObject* kwds) {
    static char* kwlist[] = {
        const_cast<char*>("name"),
        const_cast<char*>("description"),
        const_cast<char*>("unit"),
        const_cast<char*>("start_time_unix_ns"),
        const_cast<char*>("time_unix_ns"),
        nullptr
    };
    const char* name_cstr = nullptr;
    Py_ssize_t name_len = 0;
    const char* desc_cstr = "";
    Py_ssize_t desc_len = 0;
    const char* unit_cstr = "ns";
    Py_ssize_t unit_len = 2;
    unsigned long long start_ns = 0ULL;
    unsigned long long time_ns = 0ULL;

    HdrHistogramState* st = hdr_require_state(self);
    if (st == nullptr) {
        return nullptr;
    }
    if (!PyArg_ParseTupleAndKeywords(
            args, kwds, "s#|$s#s#KK:encode_otlp_exponential", kwlist,
            &name_cstr, &name_len,
            &desc_cstr, &desc_len,
            &unit_cstr, &unit_len,
            &start_ns, &time_ns)) {
        return nullptr;
    }

    const std::string_view name_sv(name_cstr, static_cast<std::size_t>(name_len));
    const std::string_view desc_sv(desc_cstr, static_cast<std::size_t>(desc_len));
    const std::string_view unit_sv(unit_cstr, static_cast<std::size_t>(unit_len));

    std::string encoded;
    Py_BEGIN_ALLOW_THREADS
    sluice::telemetry::HdrHistogram<3u, 36u> snap;
    {
        std::lock_guard<std::mutex> lk(st->mu);
        snap = st->hist;
    }
    encoded = sluice::telemetry::encode_exponential_histogram(
        name_sv,
        desc_sv,
        snap,
        {},
        unit_sv,
        "sluice",
        static_cast<uint64_t>(start_ns),
        static_cast<uint64_t>(time_ns));
    Py_END_ALLOW_THREADS

    return PyBytes_FromStringAndSize(encoded.data(), static_cast<Py_ssize_t>(encoded.size()));
}

PyObject* hdr_get_count(PyHdrHistogram* self, void* Py_UNUSED(closure)) {
    HdrHistogramState* st = hdr_require_state(self);
    if (st == nullptr) return nullptr;
    uint64_t v = 0u;
    Py_BEGIN_ALLOW_THREADS
    std::lock_guard<std::mutex> lk(st->mu);
    v = st->hist.count();
    Py_END_ALLOW_THREADS
    return PyLong_FromUnsignedLongLong(static_cast<unsigned long long>(v));
}

PyObject* hdr_get_sum(PyHdrHistogram* self, void* Py_UNUSED(closure)) {
    HdrHistogramState* st = hdr_require_state(self);
    if (st == nullptr) return nullptr;
    uint64_t v = 0u;
    Py_BEGIN_ALLOW_THREADS
    std::lock_guard<std::mutex> lk(st->mu);
    v = st->hist.sum();
    Py_END_ALLOW_THREADS
    return PyLong_FromUnsignedLongLong(static_cast<unsigned long long>(v));
}

PyObject* hdr_get_min_value(PyHdrHistogram* self, void* Py_UNUSED(closure)) {
    HdrHistogramState* st = hdr_require_state(self);
    if (st == nullptr) return nullptr;
    uint64_t v = 0u;
    Py_BEGIN_ALLOW_THREADS
    std::lock_guard<std::mutex> lk(st->mu);
    v = st->hist.min_value();
    Py_END_ALLOW_THREADS
    return PyLong_FromUnsignedLongLong(static_cast<unsigned long long>(v));
}

PyObject* hdr_get_max_value(PyHdrHistogram* self, void* Py_UNUSED(closure)) {
    HdrHistogramState* st = hdr_require_state(self);
    if (st == nullptr) return nullptr;
    uint64_t v = 0u;
    Py_BEGIN_ALLOW_THREADS
    std::lock_guard<std::mutex> lk(st->mu);
    v = st->hist.max_value();
    Py_END_ALLOW_THREADS
    return PyLong_FromUnsignedLongLong(static_cast<unsigned long long>(v));
}

PyObject* hdr_get_mean(PyHdrHistogram* self, void* Py_UNUSED(closure)) {
    HdrHistogramState* st = hdr_require_state(self);
    if (st == nullptr) return nullptr;
    double v = 0.0;
    Py_BEGIN_ALLOW_THREADS
    std::lock_guard<std::mutex> lk(st->mu);
    v = st->hist.mean();
    Py_END_ALLOW_THREADS
    return PyFloat_FromDouble(v);
}

PyObject* hdr_get_p50(PyHdrHistogram* self, void* Py_UNUSED(closure)) {
    HdrHistogramState* st = hdr_require_state(self);
    if (st == nullptr) return nullptr;
    uint64_t v = 0u;
    Py_BEGIN_ALLOW_THREADS
    std::lock_guard<std::mutex> lk(st->mu);
    v = st->hist.p50();
    Py_END_ALLOW_THREADS
    return PyLong_FromUnsignedLongLong(static_cast<unsigned long long>(v));
}

PyObject* hdr_get_p90(PyHdrHistogram* self, void* Py_UNUSED(closure)) {
    HdrHistogramState* st = hdr_require_state(self);
    if (st == nullptr) return nullptr;
    uint64_t v = 0u;
    Py_BEGIN_ALLOW_THREADS
    std::lock_guard<std::mutex> lk(st->mu);
    v = st->hist.p90();
    Py_END_ALLOW_THREADS
    return PyLong_FromUnsignedLongLong(static_cast<unsigned long long>(v));
}

PyObject* hdr_get_p95(PyHdrHistogram* self, void* Py_UNUSED(closure)) {
    HdrHistogramState* st = hdr_require_state(self);
    if (st == nullptr) return nullptr;
    uint64_t v = 0u;
    Py_BEGIN_ALLOW_THREADS
    std::lock_guard<std::mutex> lk(st->mu);
    v = st->hist.p95();
    Py_END_ALLOW_THREADS
    return PyLong_FromUnsignedLongLong(static_cast<unsigned long long>(v));
}

PyObject* hdr_get_p99(PyHdrHistogram* self, void* Py_UNUSED(closure)) {
    HdrHistogramState* st = hdr_require_state(self);
    if (st == nullptr) return nullptr;
    uint64_t v = 0u;
    Py_BEGIN_ALLOW_THREADS
    std::lock_guard<std::mutex> lk(st->mu);
    v = st->hist.p99();
    Py_END_ALLOW_THREADS
    return PyLong_FromUnsignedLongLong(static_cast<unsigned long long>(v));
}

PyObject* hdr_get_p999(PyHdrHistogram* self, void* Py_UNUSED(closure)) {
    HdrHistogramState* st = hdr_require_state(self);
    if (st == nullptr) return nullptr;
    uint64_t v = 0u;
    Py_BEGIN_ALLOW_THREADS
    std::lock_guard<std::mutex> lk(st->mu);
    v = st->hist.p999();
    Py_END_ALLOW_THREADS
    return PyLong_FromUnsignedLongLong(static_cast<unsigned long long>(v));
}

PyObject* hdr_get_num_buckets(PyHdrHistogram* self, void* Py_UNUSED(closure)) {
    (void)self;
    return PyLong_FromSize_t(sluice::telemetry::HdrHistogram<3u, 36u>::num_buckets());
}

PyGetSetDef hdr_getset[] = {
    {"count", reinterpret_cast<getter>(hdr_get_count), nullptr, "Total recorded sample count", nullptr},
    {"sum", reinterpret_cast<getter>(hdr_get_sum), nullptr, "Saturating sum of recorded samples (ns)", nullptr},
    {"min_value", reinterpret_cast<getter>(hdr_get_min_value), nullptr, "Minimum recorded sample (ns)", nullptr},
    {"max_value", reinterpret_cast<getter>(hdr_get_max_value), nullptr, "Maximum recorded sample (ns)", nullptr},
    {"mean", reinterpret_cast<getter>(hdr_get_mean), nullptr, "Arithmetic mean of recorded samples (ns)", nullptr},
    {"p50", reinterpret_cast<getter>(hdr_get_p50), nullptr, "50th percentile estimate (ns)", nullptr},
    {"p90", reinterpret_cast<getter>(hdr_get_p90), nullptr, "90th percentile estimate (ns)", nullptr},
    {"p95", reinterpret_cast<getter>(hdr_get_p95), nullptr, "95th percentile estimate (ns)", nullptr},
    {"p99", reinterpret_cast<getter>(hdr_get_p99), nullptr, "99th percentile estimate (ns)", nullptr},
    {"p999", reinterpret_cast<getter>(hdr_get_p999), nullptr, "99.9th percentile estimate (ns)", nullptr},
    {"num_buckets", reinterpret_cast<getter>(hdr_get_num_buckets), nullptr, "Total histogram bucket count (272)", nullptr},
    {nullptr, nullptr, nullptr, nullptr, nullptr}
};

PyMethodDef hdr_methods[] = {
    {"record", SLC_TEL_CFUNC(hdr_record), METH_VARARGS | METH_KEYWORDS,
     "Record a single sample in nanoseconds"},
    {"record_n", SLC_TEL_CFUNC(hdr_record_n), METH_VARARGS | METH_KEYWORDS,
     "Record count identical samples in nanoseconds"},
    {"reset", SLC_TEL_CFUNC(hdr_reset), METH_NOARGS,
     "Clear all buckets and summary statistics"},
    {"merge", SLC_TEL_CFUNC(hdr_merge), METH_VARARGS | METH_KEYWORDS,
     "Merge another HdrHistogram into this one (deadlock-safe address-ordered lock)"},
    {"diff", SLC_TEL_CFUNC(hdr_diff), METH_VARARGS | METH_KEYWORDS,
     "Return saturating delta HdrHistogram (self - earlier)"},
    {"percentile", SLC_TEL_CFUNC(hdr_percentile), METH_VARARGS | METH_KEYWORDS,
     "Query nearest-rank quantile estimate for q in [0.0, 1.0]"},
    {"encode_otlp_exponential", SLC_TEL_CFUNC(hdr_encode_otlp_exponential),
     METH_VARARGS | METH_KEYWORDS,
     "Encode as OTLP ExportMetricsServiceRequest ExponentialHistogram protobuf bytes"},
    {nullptr, nullptr, 0, nullptr}
};

PyType_Slot hdr_slots[] = {
    {Py_tp_doc, const_cast<char*>("Zero-allocation log-linear HdrHistogram<3, 36> (free-threaded safe)")},
    {Py_tp_new, reinterpret_cast<void*>(hdr_new)},
    {Py_tp_init, reinterpret_cast<void*>(hdr_init)},
    {Py_tp_dealloc, reinterpret_cast<void*>(hdr_dealloc)},
    {Py_tp_traverse, reinterpret_cast<void*>(hdr_traverse)},
    {Py_tp_clear, reinterpret_cast<void*>(hdr_clear)},
    {Py_tp_getset, hdr_getset},
    {Py_tp_methods, hdr_methods},
    {0, nullptr}
};

PyType_Spec hdr_spec = {
    "sluice._telemetry_ext.HdrHistogram",
    sizeof(PyHdrHistogram),
    0,
    SLC_TEL_BASE_TPFLAGS,
    hdr_slots
};

PyObject* mod_otlp_wall_clock_offset_ns(PyObject* Py_UNUSED(mod), PyObject* Py_UNUSED(ignored)) {
    const int64_t offset = sluice::telemetry::otlp_wall_clock_offset_ns();
    return PyLong_FromLongLong(static_cast<long long>(offset));
}

PyMethodDef telemetry_methods[] = {
    {"render_prometheus", SLC_TEL_CFUNC(mod_render_prometheus), METH_VARARGS | METH_KEYWORDS,
     "Render lock-free Sluice snapshots as Prometheus text v0.0.4"},
    {"encode_pftrace", SLC_TEL_CFUNC(mod_encode_pftrace), METH_VARARGS | METH_KEYWORDS,
     "Encode raw 64-byte slc_trace_event_t bytes as Perfetto .pftrace protobuf bytes"},
    {"encode_otlp_metrics", SLC_TEL_CFUNC(mod_encode_otlp_metrics), METH_VARARGS | METH_KEYWORDS,
     "Encode lock-free Sluice snapshots as OTLP ExportMetricsServiceRequest protobuf bytes"},
    {"encode_otlp_traces", SLC_TEL_CFUNC(mod_encode_otlp_traces), METH_VARARGS | METH_KEYWORDS,
     "Encode raw 64-byte slc_trace_event_t bytes as OTLP ExportTraceServiceRequest protobuf bytes"},
    {"otlp_wall_clock_offset_ns", SLC_TEL_CFUNC(mod_otlp_wall_clock_offset_ns), METH_NOARGS,
     "Calibrate (unix_epoch_ns - slc_monotonic_now_ns()) via midpoint bracketing"},
    {nullptr, nullptr, 0, nullptr}
};

/* ==========================================================================
 * PEP 489 Module Initialization
 * ========================================================================== */
int telemetry_mod_exec(PyObject* mod) {
    auto* st = static_cast<TelemetryModState*>(PyModule_GetState(mod));
    if (st == nullptr) {
        return -1;
    }
    new (&st->c_api) std::atomic<const slc_py_c_api_t*>(nullptr);
    PyObject* tp = PyType_FromModuleAndSpec(mod, &pfwriter_spec, nullptr);
    if (tp == nullptr) {
        return -1;
    }
    st->pftrace_writer_type = reinterpret_cast<PyTypeObject*>(tp);
    if (PyModule_AddObjectRef(mod, "PftraceStreamWriter", tp) < 0) {
        return -1;
    }
    PyObject* la_tp = PyType_FromModuleAndSpec(mod, &live_analyzer_spec, nullptr);
    if (la_tp == nullptr) {
        return -1;
    }
    st->live_analyzer_type = reinterpret_cast<PyTypeObject*>(la_tp);
    if (PyModule_AddObjectRef(mod, "LiveTraceAnalyzer", la_tp) < 0) {
        return -1;
    }
    PyObject* hdr_tp = PyType_FromModuleAndSpec(mod, &hdr_spec, nullptr);
    if (hdr_tp == nullptr) {
        return -1;
    }
    st->hdr_histogram_type = reinterpret_cast<PyTypeObject*>(hdr_tp);
    if (PyModule_AddObjectRef(mod, "HdrHistogram", hdr_tp) < 0) {
        return -1;
    }
    static const char* const kSnapshotKinds[16] = {
        "micro_pool",
        "sharded_byte_cache",
        "net_loop",
        "circuit_breaker",
        "retry_budget",
        "gcra_rate_limiter",
        "adaptive_controller",
        "codel_shedder",
        "hedge_controller",
        "ipc_ring",
        "weighted_fair_quota",
        "tenant_concurrency_quota",
        "priority_load_shedder",
        "committer_ingress",
        "shm_slab_pool",
        "task_group",
    };
    PyObject* kinds_tuple = PyTuple_New(16);
    if (kinds_tuple == nullptr) {
        return -1;
    }
    for (Py_ssize_t i = 0; i < 16; ++i) {
        PyObject* s = PyUnicode_FromString(kSnapshotKinds[i]);
        if (s == nullptr) {
            Py_DECREF(kinds_tuple);
            return -1;
        }
        PyTuple_SetItem(kinds_tuple, i, s);
    }
    const int add_rc = PyModule_AddObjectRef(mod, "MODULE_SNAPSHOT_KINDS", kinds_tuple);
    Py_DECREF(kinds_tuple);
    if (add_rc < 0) {
        return -1;
    }
    return 0;
}

int telemetry_mod_traverse(PyObject* mod, visitproc visit, void* arg) {
    auto* st = static_cast<TelemetryModState*>(PyModule_GetState(mod));
    if (st == nullptr) {
        return 0;
    }
    Py_VISIT(st->pftrace_writer_type);
    Py_VISIT(st->live_analyzer_type);
    Py_VISIT(st->hdr_histogram_type);
    return 0;
}

int telemetry_mod_clear(PyObject* mod) {
    auto* st = static_cast<TelemetryModState*>(PyModule_GetState(mod));
    if (st == nullptr) {
        return 0;
    }
    Py_CLEAR(st->pftrace_writer_type);
    Py_CLEAR(st->live_analyzer_type);
    Py_CLEAR(st->hdr_histogram_type);
    st->c_api.store(nullptr, std::memory_order_release);
    return 0;
}

void telemetry_mod_free(void* mod) {
    (void)telemetry_mod_clear(static_cast<PyObject*>(mod));
}

PyModuleDef_Slot telemetry_mod_slots[] = {
    {Py_mod_exec, reinterpret_cast<void*>(telemetry_mod_exec)},
#ifdef Py_mod_multiple_interpreters
    {Py_mod_multiple_interpreters, Py_MOD_PER_INTERPRETER_GIL_SUPPORTED},
#endif
#ifdef Py_mod_gil
    {Py_mod_gil, Py_MOD_GIL_NOT_USED},
#endif
    {0, nullptr}
};

PyModuleDef telemetry_module_def = {
    PyModuleDef_HEAD_INIT,
    "sluice._telemetry_ext",
    "Optional C++17 telemetry exporters for Sluice (Prometheus, Perfetto .pftrace, OTLP).",
    sizeof(TelemetryModState),
    telemetry_methods,
    telemetry_mod_slots,
    telemetry_mod_traverse,
    telemetry_mod_clear,
    telemetry_mod_free
};

} // namespace

PyMODINIT_FUNC PyInit__telemetry_ext(void) {
    return PyModuleDef_Init(&telemetry_module_def);
}

#if defined(SLUICE_PYTHON_ABI3T) && defined(PyMODEXPORT_FUNC) && defined(Py_mod_name)
/* PEP 793 + PEP 803 unified abi3t export entry point (Python >= 3.15). */
namespace {
PyModuleDef_Slot telemetry_mod_export_slots[] = {
    {Py_mod_name, const_cast<char*>("sluice._telemetry_ext")},
    {Py_mod_doc, const_cast<char*>("Optional C++17 telemetry exporters for Sluice (Prometheus, Perfetto .pftrace, OTLP).")},
    {Py_mod_state_size, reinterpret_cast<void*>(static_cast<uintptr_t>(sizeof(TelemetryModState)))},
    {Py_mod_methods, telemetry_methods},
    {Py_mod_state_traverse, reinterpret_cast<void*>(telemetry_mod_traverse)},
    {Py_mod_state_clear, reinterpret_cast<void*>(telemetry_mod_clear)},
    {Py_mod_state_free, reinterpret_cast<void*>(telemetry_mod_free)},
    {Py_mod_exec, reinterpret_cast<void*>(telemetry_mod_exec)},
#ifdef Py_mod_multiple_interpreters
    {Py_mod_multiple_interpreters, Py_MOD_PER_INTERPRETER_GIL_SUPPORTED},
#endif
#ifdef Py_mod_gil
    {Py_mod_gil, Py_MOD_GIL_NOT_USED},
#endif
    {0, nullptr}
};
} // namespace

PyMODEXPORT_FUNC PyModExport__telemetry_ext(void) {
    return telemetry_mod_export_slots;
}
#endif
