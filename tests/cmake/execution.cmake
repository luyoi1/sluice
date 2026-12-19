# Domain CMake module: Zero-alloc P2300 Sender/Receiver adapter (Sluice::execution) tests.

add_executable(test_v082_execution "${PROJECT_SOURCE_DIR}/tests/test_v082_execution.cc")
target_link_libraries(test_v082_execution PRIVATE Sluice::execution Threads::Threads)
set_target_properties(test_v082_execution PROPERTIES
    CXX_STANDARD 20
    CXX_STANDARD_REQUIRED ON
    CXX_EXTENSIONS OFF
)
target_compile_options(test_v082_execution PRIVATE
    ${SLUICE_CXX_NOEXCEPT_COMPILE_OPTIONS}
    $<$<BOOL:${MSVC}>:/WX>
)
target_compile_definitions(test_v082_execution PRIVATE SLUICE_CXX_FORBID_HEAP_ALLOC=1)
add_test(NAME test_v082_execution COMMAND test_v082_execution)
set_tests_properties(test_v082_execution PROPERTIES TIMEOUT 90)

add_executable(test_v082_execution_exc "${PROJECT_SOURCE_DIR}/tests/test_v082_execution.cc")
target_link_libraries(test_v082_execution_exc PRIVATE Sluice::execution Threads::Threads)
set_target_properties(test_v082_execution_exc PROPERTIES
    CXX_STANDARD 20
    CXX_STANDARD_REQUIRED ON
    CXX_EXTENSIONS OFF
)
target_compile_options(test_v082_execution_exc PRIVATE
    ${SLUICE_TEST_COMPILE_OPTIONS}
    $<$<BOOL:${MSVC}>:/WX>
)
add_test(NAME test_v082_execution_exc COMMAND test_v082_execution_exc)
set_tests_properties(test_v082_execution_exc PROPERTIES TIMEOUT 90)

# v0.10.0 Phase B: Sluice::execution environments, inplace_stop_token,
# 3-clause cancellation bridge, combinators, and P3149 counting_scope
add_executable(test_v010_execution_phaseb "${PROJECT_SOURCE_DIR}/tests/test_v010_execution_phaseb.cc")
target_link_libraries(test_v010_execution_phaseb PRIVATE Sluice::execution Threads::Threads)
set_target_properties(test_v010_execution_phaseb PROPERTIES
    CXX_STANDARD 20
    CXX_STANDARD_REQUIRED ON
    CXX_EXTENSIONS OFF
)
target_compile_options(test_v010_execution_phaseb PRIVATE
    ${SLUICE_CXX_NOEXCEPT_COMPILE_OPTIONS}
    $<$<BOOL:${MSVC}>:/WX>
)
target_compile_definitions(test_v010_execution_phaseb PRIVATE SLUICE_CXX_FORBID_HEAP_ALLOC=1)
add_test(NAME test_v010_execution_phaseb COMMAND test_v010_execution_phaseb)
set_tests_properties(test_v010_execution_phaseb PROPERTIES TIMEOUT 90)

add_executable(test_v010_execution_phaseb_exc "${PROJECT_SOURCE_DIR}/tests/test_v010_execution_phaseb.cc")
target_link_libraries(test_v010_execution_phaseb_exc PRIVATE Sluice::execution Threads::Threads)
set_target_properties(test_v010_execution_phaseb_exc PROPERTIES
    CXX_STANDARD 20
    CXX_STANDARD_REQUIRED ON
    CXX_EXTENSIONS OFF
)
target_compile_options(test_v010_execution_phaseb_exc PRIVATE
    ${SLUICE_TEST_COMPILE_OPTIONS}
    $<$<BOOL:${MSVC}>:/WX>
)
add_test(NAME test_v010_execution_phaseb_exc COMMAND test_v010_execution_phaseb_exc)
set_tests_properties(test_v010_execution_phaseb_exc PROPERTIES TIMEOUT 90)
