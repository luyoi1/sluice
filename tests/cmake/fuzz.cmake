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
