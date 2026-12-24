# Domain CMake module: Track 2B deterministic model-driven fuzz/soak suite.

foreach(_fuzz_tgt IN ITEMS
    ordered_committer
    gate_lane
    trace_ring)
    add_executable(test_v081_fuzz_${_fuzz_tgt} "${PROJECT_SOURCE_DIR}/tests/fuzz/fuzz_${_fuzz_tgt}.cc")
    target_link_libraries(test_v081_fuzz_${_fuzz_tgt} PRIVATE sluice Threads::Threads)
    set_target_properties(test_v081_fuzz_${_fuzz_tgt} PROPERTIES
        CXX_STANDARD 17
        CXX_STANDARD_REQUIRED ON
        CXX_EXTENSIONS OFF
    )
    target_compile_options(test_v081_fuzz_${_fuzz_tgt} PRIVATE ${SLUICE_TEST_COMPILE_OPTIONS})
    add_test(NAME test_v081_fuzz_${_fuzz_tgt} COMMAND test_v081_fuzz_${_fuzz_tgt})
    set_tests_properties(test_v081_fuzz_${_fuzz_tgt} PROPERTIES TIMEOUT 60)
endforeach()

add_executable(test_v081_fuzz_cgroup_topology
    "${PROJECT_SOURCE_DIR}/tests/fuzz/fuzz_cgroup_topology.cc"
    "${PROJECT_SOURCE_DIR}/src/core/cgroup_topology.cc"
)
target_include_directories(test_v081_fuzz_cgroup_topology PRIVATE
    "${PROJECT_SOURCE_DIR}/src"
    "${PROJECT_SOURCE_DIR}/tests/fuzz"
)
target_link_libraries(test_v081_fuzz_cgroup_topology PRIVATE Threads::Threads)
set_target_properties(test_v081_fuzz_cgroup_topology PROPERTIES
    CXX_STANDARD 17
    CXX_STANDARD_REQUIRED ON
    CXX_EXTENSIONS OFF
)
target_compile_options(test_v081_fuzz_cgroup_topology PRIVATE ${SLUICE_TEST_COMPILE_OPTIONS})
add_test(NAME test_v081_fuzz_cgroup_topology COMMAND test_v081_fuzz_cgroup_topology)
set_tests_properties(test_v081_fuzz_cgroup_topology PROPERTIES TIMEOUT 60)

option(SLUICE_BUILD_FUZZERS "Build additional standalone CTest fuzz drivers (ABI, telemetry, net)" OFF)
if(SLUICE_BUILD_FUZZERS)
    add_executable(test_fuzz_abi_negotiation "${PROJECT_SOURCE_DIR}/tests/fuzz/fuzz_abi_negotiation.cc")
    target_link_libraries(test_fuzz_abi_negotiation PRIVATE sluice Threads::Threads)
    set_target_properties(test_fuzz_abi_negotiation PROPERTIES
        CXX_STANDARD 17
        CXX_STANDARD_REQUIRED ON
        CXX_EXTENSIONS OFF
    )
    target_compile_options(test_fuzz_abi_negotiation PRIVATE ${SLUICE_TEST_COMPILE_OPTIONS})
    add_test(NAME test_fuzz_abi_negotiation COMMAND test_fuzz_abi_negotiation)
    set_tests_properties(test_fuzz_abi_negotiation PROPERTIES TIMEOUT 60)

    foreach(_beh_fuzz_tgt IN ITEMS
        timer_core
        group_core
        priority_pool)
        add_executable(test_fuzz_${_beh_fuzz_tgt} "${PROJECT_SOURCE_DIR}/tests/fuzz/fuzz_${_beh_fuzz_tgt}.cc")
        target_link_libraries(test_fuzz_${_beh_fuzz_tgt} PRIVATE sluice Threads::Threads)
        set_target_properties(test_fuzz_${_beh_fuzz_tgt} PROPERTIES
            CXX_STANDARD 17
            CXX_STANDARD_REQUIRED ON
            CXX_EXTENSIONS OFF
        )
        target_compile_options(test_fuzz_${_beh_fuzz_tgt} PRIVATE ${SLUICE_TEST_COMPILE_OPTIONS})
        add_test(NAME test_fuzz_${_beh_fuzz_tgt} COMMAND test_fuzz_${_beh_fuzz_tgt})
        set_tests_properties(test_fuzz_${_beh_fuzz_tgt} PROPERTIES TIMEOUT 60)
    endforeach()

    add_executable(test_fuzz_pftrace_otlp "${PROJECT_SOURCE_DIR}/modules/telemetry/fuzz/fuzz_pftrace_otlp.cc")
    target_include_directories(test_fuzz_pftrace_otlp PRIVATE
        "${PROJECT_SOURCE_DIR}/tests/fuzz"
        "${PROJECT_SOURCE_DIR}/modules/telemetry/include"
    )
    target_link_libraries(test_fuzz_pftrace_otlp PRIVATE sluice Threads::Threads)
    set_target_properties(test_fuzz_pftrace_otlp PROPERTIES
        CXX_STANDARD 20
        CXX_STANDARD_REQUIRED ON
        CXX_EXTENSIONS OFF
    )
    target_compile_options(test_fuzz_pftrace_otlp PRIVATE ${SLUICE_TEST_COMPILE_OPTIONS})
    add_test(NAME test_fuzz_pftrace_otlp COMMAND test_fuzz_pftrace_otlp)
    set_tests_properties(test_fuzz_pftrace_otlp PROPERTIES TIMEOUT 60)

    add_executable(test_fuzz_http_framed_parser "${PROJECT_SOURCE_DIR}/modules/net/fuzz/fuzz_http_framed_parser.cc")
    target_include_directories(test_fuzz_http_framed_parser PRIVATE
        "${PROJECT_SOURCE_DIR}/tests/fuzz"
        "${PROJECT_SOURCE_DIR}/modules/net/include"
    )
    target_link_libraries(test_fuzz_http_framed_parser PRIVATE sluice Threads::Threads)
    set_target_properties(test_fuzz_http_framed_parser PROPERTIES
        CXX_STANDARD 20
        CXX_STANDARD_REQUIRED ON
        CXX_EXTENSIONS OFF
    )
    if(MSVC)
        target_compile_options(test_fuzz_http_framed_parser PRIVATE ${SLUICE_TEST_COMPILE_OPTIONS} /EHs-c- /GR-)
    else()
        target_compile_options(test_fuzz_http_framed_parser PRIVATE ${SLUICE_TEST_COMPILE_OPTIONS} -fno-exceptions -fno-rtti)
    endif()
    add_test(NAME test_fuzz_http_framed_parser COMMAND test_fuzz_http_framed_parser)
    set_tests_properties(test_fuzz_http_framed_parser PROPERTIES TIMEOUT 60)
endif()

