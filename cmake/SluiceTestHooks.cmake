include_guard(GLOBAL)

# macOS dynamic lookup whitelist for SLUICE_ENABLE_TEST_HOOKS fault injection symbols.
function(sluice_apply_macos_test_hooks target_name)
    if(APPLE AND SLUICE_ENABLE_TEST_HOOKS)
        target_link_options(${target_name} PRIVATE
            "-Wl,-U,_sluice_test_monotonic_now_ms"
            "-Wl,-U,_sluice_test_monotonic_now_ns"
            "-Wl,-U,_sluice_test_should_fail_thread_start"
            "-Wl,-U,_sluice_test_on_quiesce_wait_enter"
            "-Wl,-U,_sluice_test_on_gate_release_drained"
            "-Wl,-U,_sluice_test_on_drain_before_op_check"
            "-Wl,-U,_sluice_test_on_drain_op_granted"
            "-Wl,-U,_sluice_test_on_group_cancel_pass1_step"
            "-Wl,-U,_sluice_test_on_group_cancel_watermark_published"
            "-Wl,-U,_sluice_test_on_cq_push_mid"
            "-Wl,-U,_sluice_test_on_cq_before_push_stub"
            "-Wl,-U,_sluice_test_on_timer_before_target_fire"
            "-Wl,-U,_sluice_test_on_timer_cancel_sync_wait"
            "-Wl,-U,_sluice_test_on_timer_upsert"
            "-Wl,-U,_sluice_test_on_op_unlinked_before_cq_enqueue"
            "-Wl,-U,_sluice_test_on_committer_before_post"
            "-Wl,-U,_sluice_test_on_committer_wait_enter"
            "-Wl,-U,_sluice_test_on_group_destroy_wait_enter"
            "-Wl,-U,_sluice_test_should_fail_registry_grow"
            "-Wl,-U,_sluice_test_on_cancel_after_pin"
            "-Wl,-U,_sluice_test_on_gate_deadline_timer_locked"
            "-Wl,-U,_sluice_test_on_lane_deadline_timer_locked"
            "-Wl,-U,_sluice_test_on_cancel_snap_overflow"
            "-Wl,-U,_sluice_test_on_committer_drain_ready_before_sink"
            "-Wl,-U,_sluice_test_on_committer_after_arm_before_post"
            "-Wl,-U,_sluice_test_on_group_finish_between_counters"
            "-Wl,-U,_sluice_test_should_fail_atfork"
        )
    endif()
endfunction()
