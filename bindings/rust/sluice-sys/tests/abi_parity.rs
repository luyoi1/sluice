use std::ffi::CStr;
use std::fs;
use std::path::PathBuf;

use sluice_sys::*;

#[test]
fn test_abi_version_and_err_str() {
    unsafe {
        assert_eq!(slc_abi_version(), SLC_ABI_VERSION_1_10);
        let ok_str = CStr::from_ptr(slc_err_str(SLC_OK))
            .to_str()
            .expect("utf8");
        assert!(ok_str.contains("OK"), "unexpected ok string: {ok_str}");
        let busy_str = CStr::from_ptr(slc_err_str(SLC_ERR_BUSY))
            .to_str()
            .expect("utf8");
        assert!(busy_str.contains("BUSY"), "unexpected busy string: {busy_str}");
        assert!(slc_monotonic_now_ns() > 0);
        assert_eq!(slc_thread_context_flags(), 0);
    }
}

#[test]
fn test_all_102_exports_whitelist_parity_and_linkable() {
    let manifest_dir = PathBuf::from(env!("CARGO_MANIFEST_DIR"));
    let vendor_wl = manifest_dir
        .join("vendor")
        .join("sluice")
        .join("cmake")
        .join("exports_whitelist.txt");
    let repo_wl = manifest_dir
        .join("..")
        .join("..")
        .join("..")
        .join("cmake")
        .join("exports_whitelist.txt");
    let whitelist_opt = if vendor_wl.is_file() {
        Some(fs::read_to_string(&vendor_wl).expect("read vendor exports_whitelist.txt"))
    } else if repo_wl.is_file() {
        Some(fs::read_to_string(&repo_wl).expect("read repo exports_whitelist.txt"))
    } else {
        None
    };

    if let Some(whitelist) = whitelist_opt {
        let lib_rs = fs::read_to_string(manifest_dir.join("src").join("lib.rs"))
            .expect("failed to read src/lib.rs");

        let mut symbols = Vec::new();
        for line in whitelist.lines() {
            let trimmed = line.trim();
            if trimmed.is_empty() || trimmed.starts_with('#') {
                continue;
            }
            let sym = trimmed.split_whitespace().next().unwrap();
            symbols.push(sym.to_string());
        }
        assert_eq!(symbols.len(), 102, "expected 102 exported C symbols");

        let mut missing = Vec::new();
        for sym in &symbols {
            let needle = format!("pub fn {sym}(");
            if !lib_rs.contains(&needle) {
                missing.push(sym.as_str());
            }
        }
        assert!(
            missing.is_empty(),
            "symbols missing from sluice-sys/src/lib.rs: {missing:?}"
        );
    }

    // Force linker resolution of all 102 symbols as function pointers.
    let ptrs: [usize; 102] = [
        slc_abi_version as *const () as usize,
        slc_committer_cancel_window_watch as *const () as usize,
        slc_committer_complete_batch as *const () as usize,
        slc_committer_create as *const () as usize,
        slc_committer_create_ex as *const () as usize,
        slc_committer_destroy as *const () as usize,
        slc_committer_disarm_window_watch as *const () as usize,
        slc_committer_drain_ready as *const () as usize,
        slc_committer_finish as *const () as usize,
        slc_committer_get_stats as *const () as usize,
        slc_committer_notify_on_done as *const () as usize,
        slc_committer_options_init as *const () as usize,
        slc_committer_submit as *const () as usize,
        slc_committer_try_submit as *const () as usize,
        slc_committer_wait_all as *const () as usize,
        slc_committer_watch_window as *const () as usize,
        slc_committer_watch_window_ex as *const () as usize,
        slc_cq_close as *const () as usize,
        slc_cq_close_and_quiesce as *const () as usize,
        slc_cq_create as *const () as usize,
        slc_cq_destroy as *const () as usize,
        slc_cq_drain as *const () as usize,
        slc_cq_get_stats as *const () as usize,
        slc_cq_node_init as *const () as usize,
        slc_cq_options_init as *const () as usize,
        slc_cq_post as *const () as usize,
        slc_engine_create as *const () as usize,
        slc_engine_destroy as *const () as usize,
        slc_engine_drain_trace as *const () as usize,
        slc_engine_get_latency as *const () as usize,
        slc_engine_get_stats as *const () as usize,
        slc_engine_get_trace_mask as *const () as usize,
        slc_engine_in_worker_thread as *const () as usize,
        slc_engine_options_init as *const () as usize,
        slc_engine_post as *const () as usize,
        slc_engine_post_batch as *const () as usize,
        slc_engine_post_node as *const () as usize,
        slc_engine_request_close as *const () as usize,
        slc_engine_set_trace_mask as *const () as usize,
        slc_engine_track_op_begin as *const () as usize,
        slc_engine_track_op_clone as *const () as usize,
        slc_engine_track_op_end as *const () as usize,
        slc_engine_worker_count as *const () as usize,
        slc_err_str as *const () as usize,
        slc_gate_acquire_async as *const () as usize,
        slc_gate_acquire_async_ex as *const () as usize,
        slc_gate_acquire_sync as *const () as usize,
        slc_gate_create as *const () as usize,
        slc_gate_create_ex as *const () as usize,
        slc_gate_destroy as *const () as usize,
        slc_gate_get_latency as *const () as usize,
        slc_gate_get_stats as *const () as usize,
        slc_gate_options_init as *const () as usize,
        slc_gate_release as *const () as usize,
        slc_gate_release_batch as *const () as usize,
        slc_gate_set_budget as *const () as usize,
        slc_gate_shrink_lease as *const () as usize,
        slc_gate_try_acquire as *const () as usize,
        slc_gate_try_resize_lease as *const () as usize,
        slc_group_create as *const () as usize,
        slc_group_destroy as *const () as usize,
        slc_group_get_stats as *const () as usize,
        slc_group_min_error as *const () as usize,
        slc_group_notify_on_drained as *const () as usize,
        slc_group_report_error as *const () as usize,
        slc_group_request_cancel as *const () as usize,
        slc_group_seal as *const () as usize,
        slc_group_submit as *const () as usize,
        slc_group_submit_node as *const () as usize,
        slc_group_wait_sync as *const () as usize,
        slc_lane_acquire_permit_async as *const () as usize,
        slc_lane_create as *const () as usize,
        slc_lane_create_ex as *const () as usize,
        slc_lane_destroy as *const () as usize,
        slc_lane_get_latency as *const () as usize,
        slc_lane_get_stats as *const () as usize,
        slc_lane_ops_init as *const () as usize,
        slc_lane_options_init as *const () as usize,
        slc_lane_release_permit as *const () as usize,
        slc_lane_release_permit_batch as *const () as usize,
        slc_lane_run_async as *const () as usize,
        slc_lane_run_async_ex as *const () as usize,
        slc_lane_run_async_prio as *const () as usize,
        slc_lane_run_sync as *const () as usize,
        slc_lane_run_sync_prio as *const () as usize,
        slc_lane_set_limit as *const () as usize,
        slc_lane_try_acquire_permit as *const () as usize,
        slc_monotonic_now_ns as *const () as usize,
        slc_op_attrs_init as *const () as usize,
        slc_op_cancel as *const () as usize,
        slc_slot_borrow as *const () as usize,
        slc_slot_unborrow as *const () as usize,
        slc_slot_workspace_ops_init as *const () as usize,
        slc_task_node_init as *const () as usize,
        slc_thread_context_flags as *const () as usize,
        slc_timer_arm_after_ms as *const () as usize,
        slc_timer_arm_at_ns as *const () as usize,
        slc_timer_arm_op as *const () as usize,
        slc_timer_cancel as *const () as usize,
        slc_timer_create as *const () as usize,
        slc_timer_destroy as *const () as usize,
        slc_timer_options_init as *const () as usize,
    ];
    for p in ptrs {
        assert_ne!(p, 0);
    }
}
