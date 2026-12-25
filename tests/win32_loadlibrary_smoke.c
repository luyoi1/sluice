#ifndef WIN32_LEAN_AND_MEAN
#define WIN32_LEAN_AND_MEAN
#endif
#include <windows.h>

#include <stddef.h>
#include <stdint.h>
#include <stdio.h>

#define SLUICE_EXPECTED_ABI_VERSION 0x00010A00u

static const char* const kExpectedExports[102] = {
    "slc_abi_version",
    "slc_committer_cancel_window_watch",
    "slc_committer_complete_batch",
    "slc_committer_create",
    "slc_committer_create_ex",
    "slc_committer_destroy",
    "slc_committer_disarm_window_watch",
    "slc_committer_drain_ready",
    "slc_committer_finish",
    "slc_committer_get_stats",
    "slc_committer_notify_on_done",
    "slc_committer_options_init",
    "slc_committer_submit",
    "slc_committer_try_submit",
    "slc_committer_wait_all",
    "slc_committer_watch_window",
    "slc_committer_watch_window_ex",
    "slc_cq_close",
    "slc_cq_close_and_quiesce",
    "slc_cq_create",
    "slc_cq_destroy",
    "slc_cq_drain",
    "slc_cq_get_stats",
    "slc_cq_node_init",
    "slc_cq_options_init",
    "slc_cq_post",
    "slc_engine_create",
    "slc_engine_destroy",
    "slc_engine_drain_trace",
    "slc_engine_get_latency",
    "slc_engine_get_stats",
    "slc_engine_get_trace_mask",
    "slc_engine_in_worker_thread",
    "slc_engine_options_init",
    "slc_engine_post",
    "slc_engine_post_batch",
    "slc_engine_post_node",
    "slc_engine_request_close",
    "slc_engine_set_trace_mask",
    "slc_engine_track_op_begin",
    "slc_engine_track_op_clone",
    "slc_engine_track_op_end",
    "slc_engine_worker_count",
    "slc_err_str",
    "slc_gate_acquire_async",
    "slc_gate_acquire_async_ex",
    "slc_gate_acquire_sync",
    "slc_gate_create",
    "slc_gate_create_ex",
    "slc_gate_destroy",
    "slc_gate_get_latency",
    "slc_gate_get_stats",
    "slc_gate_options_init",
    "slc_gate_release",
    "slc_gate_release_batch",
    "slc_gate_set_budget",
    "slc_gate_shrink_lease",
    "slc_gate_try_acquire",
    "slc_gate_try_resize_lease",
    "slc_group_create",
    "slc_group_destroy",
    "slc_group_get_stats",
    "slc_group_min_error",
    "slc_group_notify_on_drained",
    "slc_group_report_error",
    "slc_group_request_cancel",
    "slc_group_seal",
    "slc_group_submit",
    "slc_group_submit_node",
    "slc_group_wait_sync",
    "slc_lane_acquire_permit_async",
    "slc_lane_create",
    "slc_lane_create_ex",
    "slc_lane_destroy",
    "slc_lane_get_latency",
    "slc_lane_get_stats",
    "slc_lane_ops_init",
    "slc_lane_options_init",
    "slc_lane_release_permit",
    "slc_lane_release_permit_batch",
    "slc_lane_run_async",
    "slc_lane_run_async_ex",
    "slc_lane_run_async_prio",
    "slc_lane_run_sync",
    "slc_lane_run_sync_prio",
    "slc_lane_set_limit",
    "slc_lane_try_acquire_permit",
    "slc_monotonic_now_ns",
    "slc_op_attrs_init",
    "slc_op_cancel",
    "slc_slot_borrow",
    "slc_slot_unborrow",
    "slc_slot_workspace_ops_init",
    "slc_task_node_init",
    "slc_thread_context_flags",
    "slc_timer_arm_after_ms",
    "slc_timer_arm_at_ns",
    "slc_timer_arm_op",
    "slc_timer_cancel",
    "slc_timer_create",
    "slc_timer_destroy",
    "slc_timer_options_init",
};

int wmain(int argc, wchar_t** argv) {
    if (argc < 2) {
        fprintf(stderr, "usage: win32_loadlibrary_smoke <path-to-sluice.dll>\n");
        return 2;
    }

    HMODULE mod = LoadLibraryW(argv[1]);
    if (mod == NULL) {
        fprintf(stderr, "LoadLibraryW failed: %lu\n", (unsigned long)GetLastError());
        return 1;
    }

    const size_t total = sizeof(kExpectedExports) / sizeof(kExpectedExports[0]);
    FARPROC abi_proc = NULL;
    for (size_t i = 0; i < total; ++i) {
        FARPROC p = GetProcAddress(mod, kExpectedExports[i]);
        if (p == NULL) {
            fprintf(stderr, "GetProcAddress(%s) failed: %lu\n",
                    kExpectedExports[i], (unsigned long)GetLastError());
            (void)FreeLibrary(mod);
            return 1;
        }
        if (i == 0) {
            abi_proc = p;
        }
    }

    typedef uint32_t (*abi_fn_t)(void);
    union {
        FARPROC raw;
        abi_fn_t fn;
    } sym;
    sym.raw = abi_proc;

    uint32_t ver = sym.fn();
    if (ver != SLUICE_EXPECTED_ABI_VERSION) {
        fprintf(stderr, "unexpected slc_abi_version: 0x%08x (expected 0x%08x)\n",
                (unsigned)ver, (unsigned)SLUICE_EXPECTED_ABI_VERSION);
        (void)FreeLibrary(mod);
        return 1;
    }

    if (!FreeLibrary(mod)) {
        fprintf(stderr, "FreeLibrary failed: %lu\n", (unsigned long)GetLastError());
        return 1;
    }

    printf("Windows LoadLibraryW smoke passed: %zu/%zu symbols resolved, abi=0x%08x\n",
           total, total, (unsigned)ver);
    return 0;
}
