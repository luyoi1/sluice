#ifndef SLUICE_PY_CAPI_BRIDGE_H
#define SLUICE_PY_CAPI_BRIDGE_H

#include <Python.h>
#include <sluice/sluice_c.h>
#include <stdint.h>

#ifdef __cplusplus
extern "C" {
#endif

#define SLC_PY_C_API_CAPSULE_NAME "sluice._sluice_ext._C_API"
#define SLC_PY_C_API_VERSION      1u

/*
 * Guarded lock-free snapshot bridge exported via PyCapsule by sluice._sluice_ext.
 *
 * Allows optional C++17 extension modules (e.g. sluice._telemetry_ext) to read
 * Sluice C stats/latency snapshots safely under slc_py_guard_enter/leave without
 * ever escaping raw slc_* handles or allocating intermediate Python dicts.
 *
 * Every function returns 0 on success, or -1 with a Python exception set.
 */
typedef struct slc_py_c_api_s {
    uint32_t version;
    int (*snapshot_engine)(PyObject *eng_obj,
                           slc_engine_stats_t *out_stats,
                           slc_latency_hist_t *out_qwait,
                           slc_latency_hist_t *out_exec,
                           int *out_has_latency,
                           uint64_t *out_trace_dropped,
                           int *out_has_trace_dropped);
    int (*snapshot_gate)(PyObject *gate_obj,
                         slc_gate_stats_t *out_stats,
                         slc_latency_hist_t *out_wait,
                         int *out_has_latency);
    int (*snapshot_lane)(PyObject *lane_obj,
                         slc_lane_stats_t *out_stats,
                         slc_latency_hist_t *out_wait,
                         slc_latency_hist_t *out_exec,
                         int *out_has_latency);
    int (*snapshot_committer)(PyObject *comm_obj,
                              slc_committer_stats_t *out_stats);
    int (*snapshot_cq)(PyObject *cq_obj,
                       slc_cq_stats_t *out_stats);
} slc_py_c_api_t;

#ifdef __cplusplus
}
#endif

#endif /* SLUICE_PY_CAPI_BRIDGE_H */
