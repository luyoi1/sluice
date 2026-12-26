# Included from root CMakeLists.txt so executables remain in ${PROJECT_BINARY_DIR}
# (preserving CI paths like ./build/synthetic_doc_bench and ./build/core_net_bench).

add_executable(synthetic_doc_bench "${PROJECT_SOURCE_DIR}/benchmarks/synthetic_doc_bench.cc")
target_link_libraries(synthetic_doc_bench PRIVATE sluice Threads::Threads)
set_target_properties(synthetic_doc_bench PROPERTIES
    CXX_STANDARD 17
    CXX_STANDARD_REQUIRED ON
    CXX_EXTENSIONS OFF
)
target_compile_options(synthetic_doc_bench PRIVATE ${SLUICE_TEST_COMPILE_OPTIONS})
if(SLUICE_BUILD_TESTS)
    add_test(
        NAME synthetic_doc_bench_smoke
        COMMAND synthetic_doc_bench --scale-ms 1
    )
    set_tests_properties(synthetic_doc_bench_smoke PROPERTIES
        LABELS "bench"
        TIMEOUT 120
    )
endif()

add_executable(core_net_bench
    "${PROJECT_SOURCE_DIR}/benchmarks/core_net_bench.cc"
    "${PROJECT_SOURCE_DIR}/tests/test_v02_alloc_interpose.cc"
)
target_link_libraries(core_net_bench PRIVATE sluice Threads::Threads ${CMAKE_DL_LIBS})
set_target_properties(core_net_bench PROPERTIES
    CXX_STANDARD 17
    CXX_STANDARD_REQUIRED ON
    CXX_EXTENSIONS OFF
    ENABLE_EXPORTS ON
)
target_compile_options(core_net_bench PRIVATE ${SLUICE_TEST_COMPILE_OPTIONS})

add_executable(micro_vs_core_bench
    "${PROJECT_SOURCE_DIR}/benchmarks/micro_vs_core_bench.cc"
    "${PROJECT_SOURCE_DIR}/tests/test_v02_alloc_interpose.cc"
)
target_link_libraries(micro_vs_core_bench PRIVATE sluice Threads::Threads ${CMAKE_DL_LIBS})
if(SLUICE_BUILD_MODULE_MICRO)
    target_link_libraries(micro_vs_core_bench PRIVATE Sluice::micro)
    target_compile_definitions(micro_vs_core_bench PRIVATE SLUICE_HAS_MICRO=1)
endif()
set_target_properties(micro_vs_core_bench PROPERTIES
    CXX_STANDARD 17
    CXX_STANDARD_REQUIRED ON
    CXX_EXTENSIONS OFF
    ENABLE_EXPORTS ON
)
target_compile_options(micro_vs_core_bench PRIVATE ${SLUICE_TEST_COMPILE_OPTIONS})
if(SLUICE_BUILD_TESTS)
    add_test(NAME micro_vs_core_bench_smoke COMMAND micro_vs_core_bench --smoke)
    set_tests_properties(micro_vs_core_bench_smoke PROPERTIES LABELS "bench" TIMEOUT 60)
    if(WIN32 AND SLUICE_BUILD_SHARED AND CMAKE_VERSION VERSION_GREATER_EQUAL "3.22")
        set(_sluice_micro_bench_path "PATH=path_list_prepend:$<TARGET_FILE_DIR:sluice>")
        if(SLUICE_BUILD_MODULE_MICRO AND TARGET sluice_micro)
            list(APPEND _sluice_micro_bench_path "PATH=path_list_prepend:$<TARGET_FILE_DIR:sluice_micro>")
        endif()
        set_tests_properties(micro_vs_core_bench_smoke PROPERTIES
            ENVIRONMENT_MODIFICATION "${_sluice_micro_bench_path}"
        )
    endif()
endif()

if(SLUICE_BUILD_MODULE_NET AND CMAKE_SYSTEM_NAME STREQUAL "Linux")
    add_executable(net_ablation_bench
        "${PROJECT_SOURCE_DIR}/benchmarks/net_ablation_bench.cc"
    )
    target_link_libraries(net_ablation_bench PRIVATE Sluice::net Threads::Threads)
    set_target_properties(net_ablation_bench PROPERTIES
        CXX_STANDARD 20
        CXX_STANDARD_REQUIRED ON
        CXX_EXTENSIONS OFF
    )
    target_compile_options(net_ablation_bench PRIVATE ${SLUICE_TEST_COMPILE_OPTIONS})
    if(SLUICE_BUILD_TESTS)
        add_test(NAME net_ablation_bench_smoke COMMAND net_ablation_bench --smoke --json)
        set_tests_properties(net_ablation_bench_smoke PROPERTIES LABELS "bench" TIMEOUT 60)
    endif()

    add_executable(net_c10k_bench
        "${PROJECT_SOURCE_DIR}/benchmarks/net_c10k_bench.cc"
    )
    target_link_libraries(net_c10k_bench PRIVATE Sluice::net Threads::Threads)
    set_target_properties(net_c10k_bench PROPERTIES
        CXX_STANDARD 20
        CXX_STANDARD_REQUIRED ON
        CXX_EXTENSIONS OFF
    )
    target_compile_options(net_c10k_bench PRIVATE ${SLUICE_TEST_COMPILE_OPTIONS})
    if(SLUICE_BUILD_TESTS)
        add_test(NAME net_c10k_bench_smoke COMMAND net_c10k_bench --smoke --json)
        set_tests_properties(net_c10k_bench_smoke PROPERTIES LABELS "bench" TIMEOUT 60)
    endif()
endif()

if(SLUICE_BUILD_MODULE_IPC AND CMAKE_SYSTEM_NAME STREQUAL "Linux")
    add_executable(ipc_cross_proc_bench
        "${PROJECT_SOURCE_DIR}/benchmarks/ipc_cross_proc_bench.cc"
    )
    target_link_libraries(ipc_cross_proc_bench PRIVATE Sluice::ipc sluice Threads::Threads)
    set_target_properties(ipc_cross_proc_bench PROPERTIES
        CXX_STANDARD 20
        CXX_STANDARD_REQUIRED ON
        CXX_EXTENSIONS OFF
    )
    target_compile_options(ipc_cross_proc_bench PRIVATE ${SLUICE_TEST_COMPILE_OPTIONS})
    if(SLUICE_BUILD_TESTS)
        add_test(NAME ipc_cross_proc_bench_smoke COMMAND ipc_cross_proc_bench --smoke --json)
        set_tests_properties(ipc_cross_proc_bench_smoke PROPERTIES LABELS "bench" TIMEOUT 60)
    endif()
endif()

add_executable(gate_release_batch_bench
    "${PROJECT_SOURCE_DIR}/benchmarks/gate_release_batch_bench.cc"
    "${PROJECT_SOURCE_DIR}/tests/test_v02_alloc_interpose.cc"
)
target_link_libraries(gate_release_batch_bench PRIVATE sluice Threads::Threads ${CMAKE_DL_LIBS})
set_target_properties(gate_release_batch_bench PROPERTIES
    CXX_STANDARD 20
    CXX_STANDARD_REQUIRED ON
    CXX_EXTENSIONS OFF
    ENABLE_EXPORTS ON
)
target_compile_options(gate_release_batch_bench PRIVATE ${SLUICE_TEST_COMPILE_OPTIONS})
if(SLUICE_BUILD_TESTS)
    add_test(NAME gate_release_batch_bench_smoke COMMAND gate_release_batch_bench --smoke --json)
    set_tests_properties(gate_release_batch_bench_smoke PROPERTIES LABELS "bench" TIMEOUT 60)
endif()

if(SLUICE_BUILD_MODULE_TELEMETRY)
    add_executable(live_trace_analyzer_bench
        "${PROJECT_SOURCE_DIR}/benchmarks/live_trace_analyzer_bench.cc"
        "${PROJECT_SOURCE_DIR}/tests/test_v02_alloc_interpose.cc"
    )
    target_link_libraries(live_trace_analyzer_bench PRIVATE Sluice::telemetry sluice Threads::Threads ${CMAKE_DL_LIBS})
    set_target_properties(live_trace_analyzer_bench PROPERTIES
        CXX_STANDARD 20
        CXX_STANDARD_REQUIRED ON
        CXX_EXTENSIONS OFF
        ENABLE_EXPORTS ON
    )
    target_compile_options(live_trace_analyzer_bench PRIVATE ${SLUICE_TEST_COMPILE_OPTIONS})
    if(SLUICE_BUILD_TESTS)
        add_test(NAME live_trace_analyzer_bench_smoke COMMAND live_trace_analyzer_bench --smoke --json)
        set_tests_properties(live_trace_analyzer_bench_smoke PROPERTIES LABELS "bench" TIMEOUT 60)
    endif()
endif()

if(SLUICE_BUILD_MODULE_NET AND CMAKE_SYSTEM_NAME STREQUAL "Linux")
    add_executable(v140_epoll_et_bench
        "${PROJECT_SOURCE_DIR}/benchmarks/v140_epoll_et_bench.cc"
    )
    target_link_libraries(v140_epoll_et_bench PRIVATE Sluice::net Threads::Threads)
    set_target_properties(v140_epoll_et_bench PROPERTIES
        CXX_STANDARD 20
        CXX_STANDARD_REQUIRED ON
        CXX_EXTENSIONS OFF
    )
    target_compile_options(v140_epoll_et_bench PRIVATE ${SLUICE_TEST_COMPILE_OPTIONS} -fno-exceptions -fno-rtti)
    if(SLUICE_BUILD_TESTS)
        add_test(NAME v140_epoll_et_bench_smoke COMMAND v140_epoll_et_bench --smoke --json)
        set_tests_properties(v140_epoll_et_bench_smoke PROPERTIES LABELS "bench" TIMEOUT 60)
    endif()

    add_executable(v140_fixed_zc_bench
        "${PROJECT_SOURCE_DIR}/benchmarks/v140_fixed_zc_bench.cc"
    )
    target_link_libraries(v140_fixed_zc_bench PRIVATE Sluice::net Threads::Threads)
    set_target_properties(v140_fixed_zc_bench PROPERTIES
        CXX_STANDARD 20
        CXX_STANDARD_REQUIRED ON
        CXX_EXTENSIONS OFF
    )
    target_compile_options(v140_fixed_zc_bench PRIVATE ${SLUICE_TEST_COMPILE_OPTIONS} -fno-exceptions -fno-rtti)
    if(SLUICE_BUILD_TESTS)
        add_test(NAME v140_fixed_zc_bench_smoke COMMAND v140_fixed_zc_bench --smoke --json)
        set_tests_properties(v140_fixed_zc_bench_smoke PROPERTIES LABELS "bench" TIMEOUT 60)
    endif()
endif()

if(SLUICE_BUILD_MODULE_IPC AND CMAKE_SYSTEM_NAME STREQUAL "Linux")
    add_executable(v140_slab_16m_bench
        "${PROJECT_SOURCE_DIR}/benchmarks/v140_slab_16m_bench.cc"
    )
    target_link_libraries(v140_slab_16m_bench PRIVATE Sluice::ipc sluice Threads::Threads)
    set_target_properties(v140_slab_16m_bench PROPERTIES
        CXX_STANDARD 20
        CXX_STANDARD_REQUIRED ON
        CXX_EXTENSIONS OFF
    )
    target_compile_options(v140_slab_16m_bench PRIVATE ${SLUICE_TEST_COMPILE_OPTIONS} -fno-exceptions -fno-rtti)
    if(SLUICE_BUILD_TESTS)
        add_test(NAME v140_slab_16m_bench_smoke COMMAND v140_slab_16m_bench --smoke --json)
        set_tests_properties(v140_slab_16m_bench_smoke PROPERTIES LABELS "bench" TIMEOUT 60)
    endif()
endif()

if(SLUICE_BUILD_MODULE_NET AND SLUICE_BUILD_MODULE_IPC AND CMAKE_SYSTEM_NAME STREQUAL "Linux")
    add_executable(v140_futex_64ring_bench
        "${PROJECT_SOURCE_DIR}/benchmarks/v140_futex_64ring_bench.cc"
    )
    target_link_libraries(v140_futex_64ring_bench PRIVATE Sluice::ipc Sluice::net sluice Threads::Threads)
    set_target_properties(v140_futex_64ring_bench PROPERTIES
        CXX_STANDARD 20
        CXX_STANDARD_REQUIRED ON
        CXX_EXTENSIONS OFF
    )
    target_compile_options(v140_futex_64ring_bench PRIVATE ${SLUICE_TEST_COMPILE_OPTIONS} -fno-exceptions -fno-rtti)
    if(SLUICE_BUILD_TESTS)
        add_test(NAME v140_futex_64ring_bench_smoke COMMAND v140_futex_64ring_bench --smoke --json)
        set_tests_properties(v140_futex_64ring_bench_smoke PROPERTIES LABELS "bench" TIMEOUT 60)
    endif()

    add_executable(v140_soak_bench
        "${PROJECT_SOURCE_DIR}/benchmarks/v140_soak_bench.cc"
    )
    target_link_libraries(v140_soak_bench PRIVATE Sluice::ipc Sluice::net sluice Threads::Threads)
    if(SLUICE_BUILD_MODULE_CONTROL)
        target_link_libraries(v140_soak_bench PRIVATE Sluice::control)
        target_compile_definitions(v140_soak_bench PRIVATE SLUICE_HAS_CONTROL=1)
    endif()
    if(SLUICE_BUILD_MODULE_CORO_EXT)
        target_link_libraries(v140_soak_bench PRIVATE Sluice::coro_ext)
        target_compile_definitions(v140_soak_bench PRIVATE SLUICE_HAS_CORO_EXT=1)
    endif()
    set_target_properties(v140_soak_bench PROPERTIES
        CXX_STANDARD 20
        CXX_STANDARD_REQUIRED ON
        CXX_EXTENSIONS OFF
    )
    target_compile_options(v140_soak_bench PRIVATE ${SLUICE_TEST_COMPILE_OPTIONS} -fno-exceptions -fno-rtti)
    if(SLUICE_BUILD_TESTS)
        add_test(NAME v140_soak_bench_smoke COMMAND v140_soak_bench --duration-sec 5 --json)
        set_tests_properties(v140_soak_bench_smoke PROPERTIES LABELS "bench" TIMEOUT 60)
    endif()
endif()

# v1.7.0 W1-CORE-TIMER 10K active short-timeout benchmark
add_executable(v170_timer_10k_bench
    "${PROJECT_SOURCE_DIR}/benchmarks/v170_timer_10k_bench.cc"
)
target_link_libraries(v170_timer_10k_bench PRIVATE sluice Threads::Threads)
set_target_properties(v170_timer_10k_bench PROPERTIES
    CXX_STANDARD 17
    CXX_STANDARD_REQUIRED ON
    CXX_EXTENSIONS OFF
)
target_compile_options(v170_timer_10k_bench PRIVATE ${SLUICE_TEST_COMPILE_OPTIONS})
if(SLUICE_BUILD_TESTS)
    add_test(NAME v170_timer_10k_bench_smoke COMMAND v170_timer_10k_bench --smoke --json)
    set_tests_properties(v170_timer_10k_bench_smoke PROPERTIES LABELS "bench" TIMEOUT 60)
endif()
