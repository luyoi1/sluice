# Domain CMake module: Core runtime & isolation tests.

# L1 header isolation under C++17 and C++20 without Asio include path
add_executable(test_header_isolation_cxx17 "${PROJECT_SOURCE_DIR}/tests/test_header_isolation.cc")
target_link_libraries(test_header_isolation_cxx17 PRIVATE sluice)
set_target_properties(test_header_isolation_cxx17 PROPERTIES
    CXX_STANDARD 17
    CXX_STANDARD_REQUIRED ON
    CXX_EXTENSIONS OFF
)
target_compile_options(test_header_isolation_cxx17 PRIVATE ${SLUICE_TEST_COMPILE_OPTIONS})
add_test(NAME test_header_isolation_cxx17 COMMAND test_header_isolation_cxx17)

add_executable(test_header_isolation_cxx20 "${PROJECT_SOURCE_DIR}/tests/test_header_isolation.cc")
target_link_libraries(test_header_isolation_cxx20 PRIVATE sluice)
set_target_properties(test_header_isolation_cxx20 PROPERTIES
    CXX_STANDARD 20
    CXX_STANDARD_REQUIRED ON
    CXX_EXTENSIONS OFF
)
target_compile_options(test_header_isolation_cxx20 PRIVATE ${SLUICE_TEST_COMPILE_OPTIONS})
add_test(NAME test_header_isolation_cxx20 COMMAND test_header_isolation_cxx20)

# Week 1 core tests (also compiles cgroup_topology.cc directly to test internal parser without exporting it)
add_executable(test_week1_core
    "${PROJECT_SOURCE_DIR}/tests/test_week1_core.cc"
    "${PROJECT_SOURCE_DIR}/src/core/cgroup_topology.cc"
)
target_link_libraries(test_week1_core PRIVATE sluice Threads::Threads)
target_include_directories(test_week1_core PRIVATE "${PROJECT_SOURCE_DIR}/src")
set_target_properties(test_week1_core PROPERTIES
    CXX_STANDARD 17
    CXX_STANDARD_REQUIRED ON
    CXX_EXTENSIONS OFF
    ENABLE_EXPORTS ON
)
target_compile_options(test_week1_core PRIVATE ${SLUICE_TEST_COMPILE_OPTIONS})
if(SLUICE_ENABLE_TEST_HOOKS)
    target_compile_definitions(test_week1_core PRIVATE SLUICE_ENABLE_TEST_HOOKS=1)
endif()
add_test(NAME test_week1_core COMMAND test_week1_core)

add_executable(test_week2_primitives "${PROJECT_SOURCE_DIR}/tests/test_week2_primitives.cc")
target_link_libraries(test_week2_primitives PRIVATE sluice Threads::Threads)
set_target_properties(test_week2_primitives PROPERTIES
    CXX_STANDARD 17
    CXX_STANDARD_REQUIRED ON
    CXX_EXTENSIONS OFF
    ENABLE_EXPORTS ON
)
target_compile_options(test_week2_primitives PRIVATE ${SLUICE_TEST_COMPILE_OPTIONS})
if(SLUICE_ENABLE_TEST_HOOKS)
    target_compile_definitions(test_week2_primitives PRIVATE SLUICE_ENABLE_TEST_HOOKS=1)
endif()
add_test(NAME test_week2_primitives COMMAND test_week2_primitives)
set_tests_properties(test_week2_primitives PROPERTIES TIMEOUT 60)

add_executable(test_week3_chaos "${PROJECT_SOURCE_DIR}/tests/test_week3_chaos.cc")
target_link_libraries(test_week3_chaos PRIVATE sluice Threads::Threads)
set_target_properties(test_week3_chaos PROPERTIES
    CXX_STANDARD 17
    CXX_STANDARD_REQUIRED ON
    CXX_EXTENSIONS OFF
)
target_compile_options(test_week3_chaos PRIVATE ${SLUICE_TEST_COMPILE_OPTIONS})
add_test(NAME test_week3_chaos COMMAND test_week3_chaos)

add_executable(test_v02_features
    "${PROJECT_SOURCE_DIR}/tests/test_v02_features.cc"
    "${PROJECT_SOURCE_DIR}/tests/test_v02_alloc_interpose.cc"
    "${PROJECT_SOURCE_DIR}/src/core/platform_thread.cc"
)
target_link_libraries(test_v02_features PRIVATE sluice Threads::Threads ${CMAKE_DL_LIBS})
target_include_directories(test_v02_features PRIVATE "${PROJECT_SOURCE_DIR}/src")
set_target_properties(test_v02_features PROPERTIES
    CXX_STANDARD 17
    CXX_STANDARD_REQUIRED ON
    CXX_EXTENSIONS OFF
    ENABLE_EXPORTS ON
)
target_compile_options(test_v02_features PRIVATE ${SLUICE_TEST_COMPILE_OPTIONS})
if(SLUICE_ENABLE_TEST_HOOKS)
    target_compile_definitions(test_v02_features PRIVATE SLUICE_ENABLE_TEST_HOOKS=1)
    if(APPLE)
        target_link_options(test_v02_features PRIVATE
            "-Wl,-U,_sluice_test_monotonic_now_ms"
            "-Wl,-U,_sluice_test_monotonic_now_ns"
        )
    endif()
endif()
add_test(NAME test_v02_features COMMAND test_v02_features)
set_tests_properties(test_v02_features PROPERTIES TIMEOUT 60)

# SLUICE_1.3 L0 concurrency, ABI, deadline, overload, CQ & zero-malloc test suite
add_executable(test_v03_l0_features
    "${PROJECT_SOURCE_DIR}/tests/test_v03_l0_features.cc"
    "${PROJECT_SOURCE_DIR}/tests/test_v02_alloc_interpose.cc"
)
target_link_libraries(test_v03_l0_features PRIVATE sluice Threads::Threads ${CMAKE_DL_LIBS})
target_include_directories(test_v03_l0_features PRIVATE "${PROJECT_SOURCE_DIR}/src")
set_target_properties(test_v03_l0_features PROPERTIES
    CXX_STANDARD 17
    CXX_STANDARD_REQUIRED ON
    CXX_EXTENSIONS OFF
    ENABLE_EXPORTS ON
)
target_compile_options(test_v03_l0_features PRIVATE ${SLUICE_TEST_COMPILE_OPTIONS})
if(SLUICE_ENABLE_TEST_HOOKS)
    target_compile_definitions(test_v03_l0_features PRIVATE SLUICE_ENABLE_TEST_HOOKS=1)
endif()
add_test(NAME test_v03_l0_features COMMAND test_v03_l0_features)
set_tests_properties(test_v03_l0_features PROPERTIES TIMEOUT 90)

# P1 0-ABI DeadlineRbTree, OpState union & TimerHeap reverse-index test suite
add_executable(test_p1_deadline_rbtree
    "${PROJECT_SOURCE_DIR}/tests/test_p1_deadline_rbtree.cc"
    "${PROJECT_SOURCE_DIR}/tests/test_v02_alloc_interpose.cc"
)
target_link_libraries(test_p1_deadline_rbtree PRIVATE sluice Threads::Threads ${CMAKE_DL_LIBS})
target_include_directories(test_p1_deadline_rbtree PRIVATE "${PROJECT_SOURCE_DIR}/src")
set_target_properties(test_p1_deadline_rbtree PROPERTIES
    CXX_STANDARD 17
    CXX_STANDARD_REQUIRED ON
    CXX_EXTENSIONS OFF
    ENABLE_EXPORTS ON
)
target_compile_options(test_p1_deadline_rbtree PRIVATE ${SLUICE_TEST_COMPILE_OPTIONS})
if(SLUICE_ENABLE_TEST_HOOKS)
    target_compile_definitions(test_p1_deadline_rbtree PRIVATE SLUICE_ENABLE_TEST_HOOKS=1)
endif()
add_test(NAME test_p1_deadline_rbtree COMMAND test_p1_deadline_rbtree)
set_tests_properties(test_p1_deadline_rbtree PROPERTIES TIMEOUT 90)

# SLUICE_1.4 Wave 1 core & host patterns tests
add_executable(test_v04_wave1_core
    "${PROJECT_SOURCE_DIR}/tests/test_v04_wave1_core.cc"
    "${PROJECT_SOURCE_DIR}/tests/test_v02_alloc_interpose.cc"
)
target_link_libraries(test_v04_wave1_core PRIVATE sluice Threads::Threads ${CMAKE_DL_LIBS})
target_include_directories(test_v04_wave1_core PRIVATE "${PROJECT_SOURCE_DIR}/src")
set_target_properties(test_v04_wave1_core PROPERTIES
    CXX_STANDARD 17
    CXX_STANDARD_REQUIRED ON
    CXX_EXTENSIONS OFF
    ENABLE_EXPORTS ON
)
target_compile_options(test_v04_wave1_core PRIVATE ${SLUICE_TEST_COMPILE_OPTIONS})
if(SLUICE_ENABLE_TEST_HOOKS)
    target_compile_definitions(test_v04_wave1_core PRIVATE SLUICE_ENABLE_TEST_HOOKS=1)
endif()
add_test(NAME test_v04_wave1_core COMMAND test_v04_wave1_core)
set_tests_properties(test_v04_wave1_core PROPERTIES TIMEOUT 90)

add_executable(test_v04_wave1_host_patterns "${PROJECT_SOURCE_DIR}/tests/test_v04_wave1_host_patterns.cc")
target_link_libraries(test_v04_wave1_host_patterns PRIVATE sluice Threads::Threads)
set_target_properties(test_v04_wave1_host_patterns PROPERTIES
    CXX_STANDARD 17
    CXX_STANDARD_REQUIRED ON
    CXX_EXTENSIONS OFF
)
target_compile_options(test_v04_wave1_host_patterns PRIVATE ${SLUICE_TEST_COMPILE_OPTIONS})
add_test(NAME test_v04_wave1_host_patterns COMMAND test_v04_wave1_host_patterns)
set_tests_properties(test_v04_wave1_host_patterns PROPERTIES TIMEOUT 60)

# SLUICE_1.5 Wave C pure-core C99 ABI tests
add_executable(test_v06_sluice15_core
    "${PROJECT_SOURCE_DIR}/tests/test_v06_sluice15_core.cc"
    "${PROJECT_SOURCE_DIR}/tests/test_v02_alloc_interpose.cc"
)
target_link_libraries(test_v06_sluice15_core PRIVATE sluice Threads::Threads ${CMAKE_DL_LIBS})
target_include_directories(test_v06_sluice15_core PRIVATE "${PROJECT_SOURCE_DIR}/src")
set_target_properties(test_v06_sluice15_core PROPERTIES
    CXX_STANDARD 17
    CXX_STANDARD_REQUIRED ON
    CXX_EXTENSIONS OFF
    ENABLE_EXPORTS ON
)
target_compile_options(test_v06_sluice15_core PRIVATE ${SLUICE_TEST_COMPILE_OPTIONS})
if(SLUICE_ENABLE_TEST_HOOKS)
    target_compile_definitions(test_v06_sluice15_core PRIVATE SLUICE_ENABLE_TEST_HOOKS=1)
endif()
add_test(NAME test_v06_sluice15_core COMMAND test_v06_sluice15_core)
set_tests_properties(test_v06_sluice15_core PROPERTIES TIMEOUT 90)

# v0.7.0 PR-1 (#34 Opt-2) cancel snapshot table zero-alloc & overflow chain tests
add_executable(test_v07_opt2_cancel_table
    "${PROJECT_SOURCE_DIR}/tests/test_v07_opt2_cancel_table.cc"
    "${PROJECT_SOURCE_DIR}/tests/test_v02_alloc_interpose.cc"
)
target_link_libraries(test_v07_opt2_cancel_table PRIVATE sluice Threads::Threads ${CMAKE_DL_LIBS})
target_include_directories(test_v07_opt2_cancel_table PRIVATE "${PROJECT_SOURCE_DIR}/src")
set_target_properties(test_v07_opt2_cancel_table PROPERTIES
    CXX_STANDARD 17
    CXX_STANDARD_REQUIRED ON
    CXX_EXTENSIONS OFF
    ENABLE_EXPORTS ON
)
target_compile_options(test_v07_opt2_cancel_table PRIVATE ${SLUICE_TEST_COMPILE_OPTIONS})
if(SLUICE_ENABLE_TEST_HOOKS)
    target_compile_definitions(test_v07_opt2_cancel_table PRIVATE SLUICE_ENABLE_TEST_HOOKS=1)
endif()
add_test(NAME test_v07_opt2_cancel_table COMMAND test_v07_opt2_cancel_table)
set_tests_properties(test_v07_opt2_cancel_table PROPERTIES TIMEOUT 90)

# v0.7.0 PR-2 (#35 Opt-1 + Opt-4) cacheline layout, RMW removal, short-circuit, sharded hist tests
add_executable(test_v07_opt1_opt4 "${PROJECT_SOURCE_DIR}/tests/test_v07_opt1_opt4.cc")
target_link_libraries(test_v07_opt1_opt4 PRIVATE sluice Threads::Threads ${CMAKE_DL_LIBS})
target_include_directories(test_v07_opt1_opt4 PRIVATE "${PROJECT_SOURCE_DIR}/src")
set_target_properties(test_v07_opt1_opt4 PROPERTIES
    CXX_STANDARD 17
    CXX_STANDARD_REQUIRED ON
    CXX_EXTENSIONS OFF
    ENABLE_EXPORTS ON
)
target_compile_options(test_v07_opt1_opt4 PRIVATE ${SLUICE_TEST_COMPILE_OPTIONS})
if(SLUICE_ENABLE_TEST_HOOKS)
    target_compile_definitions(test_v07_opt1_opt4 PRIVATE SLUICE_ENABLE_TEST_HOOKS=1)
endif()
add_test(NAME test_v07_opt1_opt4 COMMAND test_v07_opt1_opt4)
set_tests_properties(test_v07_opt1_opt4 PROPERTIES TIMEOUT 90)

# v0.7.0 PR-3 (#36 Opt-3) EngineCore wakeup gating, active_notifiers_ quiesce fence & fusion tests
add_executable(test_v07_opt3_engine_wakeup "${PROJECT_SOURCE_DIR}/tests/test_v07_opt3_engine_wakeup.cc")
target_link_libraries(test_v07_opt3_engine_wakeup PRIVATE sluice Threads::Threads ${CMAKE_DL_LIBS})
target_include_directories(test_v07_opt3_engine_wakeup PRIVATE "${PROJECT_SOURCE_DIR}/src")
set_target_properties(test_v07_opt3_engine_wakeup PROPERTIES
    CXX_STANDARD 17
    CXX_STANDARD_REQUIRED ON
    CXX_EXTENSIONS OFF
)
target_compile_options(test_v07_opt3_engine_wakeup PRIVATE ${SLUICE_TEST_COMPILE_OPTIONS})
add_test(NAME test_v07_opt3_engine_wakeup COMMAND test_v07_opt3_engine_wakeup)
set_tests_properties(test_v07_opt3_engine_wakeup PROPERTIES TIMEOUT 90)

# Wave 2 (SLUICE_1.6 TraceRing) core test
add_executable(test_v08_sluice16_trace_core
    "${PROJECT_SOURCE_DIR}/tests/test_v08_sluice16_trace_core.cc"
    "${PROJECT_SOURCE_DIR}/tests/test_v02_alloc_interpose.cc"
)
target_link_libraries(test_v08_sluice16_trace_core PRIVATE sluice Threads::Threads ${CMAKE_DL_LIBS})
set_target_properties(test_v08_sluice16_trace_core PROPERTIES
    CXX_STANDARD 17
    CXX_STANDARD_REQUIRED ON
    CXX_EXTENSIONS OFF
    ENABLE_EXPORTS ON
)
target_compile_options(test_v08_sluice16_trace_core PRIVATE
    ${SLUICE_TEST_COMPILE_OPTIONS}
    $<$<BOOL:${MSVC}>:/WX>
)
add_test(NAME test_v08_sluice16_trace_core COMMAND test_v08_sluice16_trace_core)
set_tests_properties(test_v08_sluice16_trace_core PROPERTIES TIMEOUT 90)

# SLUICE_1.7 (v0.9.0) Timer, CQ stats, Engine latency core test
add_executable(test_v09_sluice17_core
    "${PROJECT_SOURCE_DIR}/tests/test_v09_sluice17_core.cc"
    "${PROJECT_SOURCE_DIR}/tests/test_v02_alloc_interpose.cc"
)
target_link_libraries(test_v09_sluice17_core PRIVATE sluice Threads::Threads ${CMAKE_DL_LIBS})
set_target_properties(test_v09_sluice17_core PROPERTIES
    CXX_STANDARD 17
    CXX_STANDARD_REQUIRED ON
    CXX_EXTENSIONS OFF
    ENABLE_EXPORTS ON
)
target_compile_options(test_v09_sluice17_core PRIVATE
    ${SLUICE_TEST_COMPILE_OPTIONS}
    $<$<BOOL:${MSVC}>:/WX>
)
add_test(NAME test_v09_sluice17_core COMMAND test_v09_sluice17_core)
set_tests_properties(test_v09_sluice17_core PROPERTIES TIMEOUT 90)

# v0.8.0 Core vulnerability/concurrency regression tests
add_executable(test_v08_core_vuln_fixes "${PROJECT_SOURCE_DIR}/tests/test_v08_core_vuln_fixes.cc")
target_link_libraries(test_v08_core_vuln_fixes PRIVATE sluice Threads::Threads)
set_target_properties(test_v08_core_vuln_fixes PROPERTIES
    CXX_STANDARD 17
    CXX_STANDARD_REQUIRED ON
    CXX_EXTENSIONS OFF
)
target_compile_options(test_v08_core_vuln_fixes PRIVATE ${SLUICE_TEST_COMPILE_OPTIONS})
add_test(NAME test_v08_core_vuln_fixes COMMAND test_v08_core_vuln_fixes)
set_tests_properties(test_v08_core_vuln_fixes PROPERTIES TIMEOUT 90)

# SLUICE_1.8 (v0.13.0) OrderedCommitter one-shot producer window-entry watch (Issue #39)
add_executable(test_v013_committer_window_watch
    "${PROJECT_SOURCE_DIR}/tests/test_v013_committer_window_watch.cc"
    "${PROJECT_SOURCE_DIR}/tests/test_v02_alloc_interpose.cc"
)
target_link_libraries(test_v013_committer_window_watch PRIVATE Sluice::cxx Threads::Threads ${CMAKE_DL_LIBS})
target_compile_definitions(test_v013_committer_window_watch PRIVATE SLUICE_CXX_FORBID_HEAP_ALLOC=1)
set_target_properties(test_v013_committer_window_watch PROPERTIES
    CXX_STANDARD 17
    CXX_STANDARD_REQUIRED ON
    CXX_EXTENSIONS OFF
    ENABLE_EXPORTS ON
)
target_compile_options(test_v013_committer_window_watch PRIVATE ${SLUICE_CXX_NOEXCEPT_COMPILE_OPTIONS})
add_test(NAME test_v013_committer_window_watch COMMAND test_v013_committer_window_watch)
set_tests_properties(test_v013_committer_window_watch PROPERTIES TIMEOUT 90)

# SLUICE_1.9 (v1.1.0) multi-slot window watch, exact CQ quiesce, max_cancel_groups, batch primitives
add_executable(test_v110_cxx_sluice_1_9
    "${PROJECT_SOURCE_DIR}/tests/test_v110_cxx_sluice_1_9.cc"
    "${PROJECT_SOURCE_DIR}/tests/test_v02_alloc_interpose.cc"
)
target_link_libraries(test_v110_cxx_sluice_1_9 PRIVATE Sluice::cxx Threads::Threads ${CMAKE_DL_LIBS})
target_compile_definitions(test_v110_cxx_sluice_1_9 PRIVATE SLUICE_CXX_FORBID_HEAP_ALLOC=1)
set_target_properties(test_v110_cxx_sluice_1_9 PROPERTIES
    CXX_STANDARD 17
    CXX_STANDARD_REQUIRED ON
    CXX_EXTENSIONS OFF
    ENABLE_EXPORTS ON
)
target_compile_options(test_v110_cxx_sluice_1_9 PRIVATE ${SLUICE_CXX_NOEXCEPT_COMPILE_OPTIONS})
add_test(NAME test_v110_cxx_sluice_1_9 COMMAND test_v110_cxx_sluice_1_9)
set_tests_properties(test_v110_cxx_sluice_1_9 PROPERTIES TIMEOUT 90)

# v1.2.0 Core scalability: CQ Z1 split, GroupCore lock-free finish_task, >1024 CPU affinity, SlotLocalPool
add_executable(test_v120_core_scalability
    "${PROJECT_SOURCE_DIR}/tests/test_v120_core_scalability.cc"
)
target_link_libraries(test_v120_core_scalability PRIVATE Sluice::cxx Threads::Threads)
target_compile_definitions(test_v120_core_scalability PRIVATE SLUICE_CXX_FORBID_HEAP_ALLOC=1)
set_target_properties(test_v120_core_scalability PROPERTIES
    CXX_STANDARD 17
    CXX_STANDARD_REQUIRED ON
    CXX_EXTENSIONS OFF
)
target_compile_options(test_v120_core_scalability PRIVATE ${SLUICE_CXX_NOEXCEPT_COMPILE_OPTIONS})
add_test(NAME test_v120_core_scalability COMMAND test_v120_core_scalability)
set_tests_properties(test_v120_core_scalability PROPERTIES TIMEOUT 90)

# SLUICE_1.10 (v1.3.0): slc_gate_release_batch, slc_lane_release_permit_batch, TraceRing overwrite-oldest
add_executable(test_v130_sluice_1_10_c99
    "${PROJECT_SOURCE_DIR}/tests/test_v130_sluice_1_10.c"
)
target_link_libraries(test_v130_sluice_1_10_c99 PRIVATE Sluice::c)
set_target_properties(test_v130_sluice_1_10_c99 PROPERTIES
    C_STANDARD 99
    C_STANDARD_REQUIRED ON
    C_EXTENSIONS OFF
)
target_compile_options(test_v130_sluice_1_10_c99 PRIVATE ${SLUICE_C99_STRICT_OPTIONS})
add_test(NAME test_v130_sluice_1_10_c99 COMMAND test_v130_sluice_1_10_c99)
set_tests_properties(test_v130_sluice_1_10_c99 PROPERTIES TIMEOUT 90)

add_executable(test_v130_sluice_1_10
    "${PROJECT_SOURCE_DIR}/tests/test_v130_sluice_1_10.cc"
)
target_link_libraries(test_v130_sluice_1_10 PRIVATE Sluice::c Threads::Threads)
set_target_properties(test_v130_sluice_1_10 PROPERTIES
    CXX_STANDARD 17
    CXX_STANDARD_REQUIRED ON
    CXX_EXTENSIONS OFF
)
target_compile_options(test_v130_sluice_1_10 PRIVATE ${SLUICE_CXX_NOEXCEPT_COMPILE_OPTIONS})
add_test(NAME test_v130_sluice_1_10 COMMAND test_v130_sluice_1_10)
set_tests_properties(test_v130_sluice_1_10 PROPERTIES TIMEOUT 120)

add_executable(test_v130_abi_v19_compat
    "${PROJECT_SOURCE_DIR}/tests/test_v130_abi_v19_compat.c"
)
target_include_directories(test_v130_abi_v19_compat BEFORE PRIVATE "${PROJECT_SOURCE_DIR}/tests/abi/v1_9")
target_link_libraries(test_v130_abi_v19_compat PRIVATE Sluice::c)
set_target_properties(test_v130_abi_v19_compat PROPERTIES
    C_STANDARD 99
    C_STANDARD_REQUIRED ON
    C_EXTENSIONS OFF
)
target_compile_options(test_v130_abi_v19_compat PRIVATE ${SLUICE_C99_STRICT_OPTIONS})
add_test(NAME test_v130_abi_v19_compat COMMAND test_v130_abi_v19_compat)
set_tests_properties(test_v130_abi_v19_compat PROPERTIES TIMEOUT 90)

# v1.7.0 W1-CORE-TIMER (C6-Core) 0-ABI TimerHeap / timer_op_mu_ lock optimization tests
add_executable(test_v170_timer_heap_opt
    "${PROJECT_SOURCE_DIR}/tests/test_v170_timer_heap_opt.cc"
)
target_link_libraries(test_v170_timer_heap_opt PRIVATE Sluice::c Threads::Threads)
set_target_properties(test_v170_timer_heap_opt PROPERTIES
    CXX_STANDARD 17
    CXX_STANDARD_REQUIRED ON
    CXX_EXTENSIONS OFF
)
target_compile_options(test_v170_timer_heap_opt PRIVATE ${SLUICE_TEST_COMPILE_OPTIONS})
add_test(NAME test_v170_timer_heap_opt COMMAND test_v170_timer_heap_opt)
set_tests_properties(test_v170_timer_heap_opt PROPERTIES TIMEOUT 120)
