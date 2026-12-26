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

# v1.1.0 Wave 2A: Default-mode (SLUICE_EXEC_STD_INTEROP=0, zero external deps)
# P3164 check_sender_contract() & zero-alloc as_expected() contract tests
add_executable(test_v110_execution_contract "${PROJECT_SOURCE_DIR}/tests/test_v110_stdexec_interop.cc")
target_link_libraries(test_v110_execution_contract PRIVATE Sluice::execution Threads::Threads)
set_target_properties(test_v110_execution_contract PROPERTIES
    CXX_STANDARD 20
    CXX_STANDARD_REQUIRED ON
    CXX_EXTENSIONS OFF
)
target_compile_options(test_v110_execution_contract PRIVATE
    ${SLUICE_CXX_NOEXCEPT_COMPILE_OPTIONS}
    $<$<BOOL:${MSVC}>:/WX>
)
target_compile_definitions(test_v110_execution_contract PRIVATE
    SLUICE_EXEC_STD_INTEROP=0
    SLUICE_CXX_FORBID_HEAP_ALLOC=1
)
add_test(NAME test_v110_execution_contract COMMAND test_v110_execution_contract)
set_tests_properties(test_v110_execution_contract PROPERTIES TIMEOUT 90)

add_executable(test_v110_execution_contract_exc "${PROJECT_SOURCE_DIR}/tests/test_v110_stdexec_interop.cc")
target_link_libraries(test_v110_execution_contract_exc PRIVATE Sluice::execution Threads::Threads)
set_target_properties(test_v110_execution_contract_exc PROPERTIES
    CXX_STANDARD 20
    CXX_STANDARD_REQUIRED ON
    CXX_EXTENSIONS OFF
)
target_compile_options(test_v110_execution_contract_exc PRIVATE
    ${SLUICE_TEST_COMPILE_OPTIONS}
    $<$<BOOL:${MSVC}>:/WX>
)
target_compile_definitions(test_v110_execution_contract_exc PRIVATE SLUICE_EXEC_STD_INTEROP=0)
add_test(NAME test_v110_execution_contract_exc COMMAND test_v110_execution_contract_exc)
set_tests_properties(test_v110_execution_contract_exc PROPERTIES TIMEOUT 90)

# Opt-in real NVIDIA/stdexec interop tests (OFF by default; zero external deps when unset)
set(SLUICE_STDEXEC_INCLUDE_DIR "" CACHE PATH
    "Optional path to NVIDIA/stdexec include directory to build SLUICE_EXEC_STD_INTEROP=1 tests")
if(SLUICE_STDEXEC_INCLUDE_DIR)
    if(NOT EXISTS "${SLUICE_STDEXEC_INCLUDE_DIR}/stdexec/execution.hpp")
        message(FATAL_ERROR
            "SLUICE_STDEXEC_INCLUDE_DIR='${SLUICE_STDEXEC_INCLUDE_DIR}' does not contain stdexec/execution.hpp")
    endif()

    add_executable(test_v110_stdexec_interop "${PROJECT_SOURCE_DIR}/tests/test_v110_stdexec_interop.cc")
    target_link_libraries(test_v110_stdexec_interop PRIVATE Sluice::execution Threads::Threads)
    target_include_directories(test_v110_stdexec_interop SYSTEM PRIVATE "${SLUICE_STDEXEC_INCLUDE_DIR}")
    set_target_properties(test_v110_stdexec_interop PROPERTIES
        CXX_STANDARD 20
        CXX_STANDARD_REQUIRED ON
        CXX_EXTENSIONS OFF
    )
    target_compile_options(test_v110_stdexec_interop PRIVATE
        ${SLUICE_CXX_NOEXCEPT_COMPILE_OPTIONS}
        $<$<BOOL:${MSVC}>:/WX>
    )
    target_compile_definitions(test_v110_stdexec_interop PRIVATE
        SLUICE_EXEC_STD_INTEROP=1
        SLUICE_EXEC_INTEROP_BACKEND_STDEXEC=1
    )
    add_test(NAME test_v110_stdexec_interop COMMAND test_v110_stdexec_interop)
    set_tests_properties(test_v110_stdexec_interop PROPERTIES TIMEOUT 90)

    add_executable(test_v110_stdexec_interop_exc "${PROJECT_SOURCE_DIR}/tests/test_v110_stdexec_interop.cc")
    target_link_libraries(test_v110_stdexec_interop_exc PRIVATE Sluice::execution Threads::Threads)
    target_include_directories(test_v110_stdexec_interop_exc SYSTEM PRIVATE "${SLUICE_STDEXEC_INCLUDE_DIR}")
    set_target_properties(test_v110_stdexec_interop_exc PROPERTIES
        CXX_STANDARD 20
        CXX_STANDARD_REQUIRED ON
        CXX_EXTENSIONS OFF
    )
    target_compile_options(test_v110_stdexec_interop_exc PRIVATE
        ${SLUICE_TEST_COMPILE_OPTIONS}
        $<$<BOOL:${MSVC}>:/WX>
    )
    target_compile_definitions(test_v110_stdexec_interop_exc PRIVATE
        SLUICE_EXEC_STD_INTEROP=1
        SLUICE_EXEC_INTEROP_BACKEND_STDEXEC=1
    )
    add_test(NAME test_v110_stdexec_interop_exc COMMAND test_v110_stdexec_interop_exc)
    set_tests_properties(test_v110_stdexec_interop_exc PROPERTIES TIMEOUT 90)
endif()

# v1.1.0 Wave 4D: Modern C++23/26 opt-in interop (<sluice/cxx/std_compat.hpp>)
# + full declarative operator| execution pipelines + libstdc++ hardening gate
add_executable(test_v110_cpp23_modern "${PROJECT_SOURCE_DIR}/tests/test_v110_cpp23_modern.cc")
target_link_libraries(test_v110_cpp23_modern PRIVATE Sluice::execution Threads::Threads)
set_target_properties(test_v110_cpp23_modern PROPERTIES
    CXX_STANDARD 23
    CXX_STANDARD_REQUIRED ON
    CXX_EXTENSIONS OFF
)
target_compile_options(test_v110_cpp23_modern PRIVATE
    ${SLUICE_CXX_NOEXCEPT_COMPILE_OPTIONS}
    $<$<BOOL:${MSVC}>:/WX>
)
target_compile_definitions(test_v110_cpp23_modern PRIVATE
    SLUICE_CXX_FORBID_HEAP_ALLOC=1
    $<$<NOT:$<BOOL:${MSVC}>>:_GLIBCXX_ASSERTIONS>
)
add_test(NAME test_v110_cpp23_modern COMMAND test_v110_cpp23_modern)
set_tests_properties(test_v110_cpp23_modern PROPERTIES TIMEOUT 90)

add_executable(test_v110_cpp23_modern_exc "${PROJECT_SOURCE_DIR}/tests/test_v110_cpp23_modern.cc")
target_link_libraries(test_v110_cpp23_modern_exc PRIVATE Sluice::execution Threads::Threads)
set_target_properties(test_v110_cpp23_modern_exc PROPERTIES
    CXX_STANDARD 23
    CXX_STANDARD_REQUIRED ON
    CXX_EXTENSIONS OFF
)
target_compile_options(test_v110_cpp23_modern_exc PRIVATE
    ${SLUICE_TEST_COMPILE_OPTIONS}
    $<$<BOOL:${MSVC}>:/WX>
)
target_compile_definitions(test_v110_cpp23_modern_exc PRIVATE
    $<$<NOT:$<BOOL:${MSVC}>>:_GLIBCXX_ASSERTIONS>
)
add_test(NAME test_v110_cpp23_modern_exc COMMAND test_v110_cpp23_modern_exc)
set_tests_properties(test_v110_cpp23_modern_exc PROPERTIES TIMEOUT 90)

# v1.3.0 V13-T5: Physical header split + execution.hpp expansion + execution_coro.hpp bridge
add_executable(test_v130_cxx_split "${PROJECT_SOURCE_DIR}/tests/test_v130_cxx_split.cc")
target_link_libraries(test_v130_cxx_split PRIVATE Sluice::cxx_coro Threads::Threads)
set_target_properties(test_v130_cxx_split PROPERTIES
    CXX_STANDARD 20
    CXX_STANDARD_REQUIRED ON
    CXX_EXTENSIONS OFF
)
target_compile_options(test_v130_cxx_split PRIVATE
    ${SLUICE_CXX_NOEXCEPT_COMPILE_OPTIONS}
    $<$<BOOL:${MSVC}>:/WX>
)
target_compile_definitions(test_v130_cxx_split PRIVATE SLUICE_CXX_FORBID_HEAP_ALLOC=1)
add_test(NAME test_v130_cxx_split COMMAND test_v130_cxx_split)
set_tests_properties(test_v130_cxx_split PROPERTIES TIMEOUT 90)

add_executable(test_v130_execution_ext "${PROJECT_SOURCE_DIR}/tests/test_v130_execution_ext.cc")
target_link_libraries(test_v130_execution_ext PRIVATE Sluice::execution Threads::Threads)
set_target_properties(test_v130_execution_ext PROPERTIES
    CXX_STANDARD 20
    CXX_STANDARD_REQUIRED ON
    CXX_EXTENSIONS OFF
)
target_compile_options(test_v130_execution_ext PRIVATE
    ${SLUICE_CXX_NOEXCEPT_COMPILE_OPTIONS}
    $<$<BOOL:${MSVC}>:/WX>
)
target_compile_definitions(test_v130_execution_ext PRIVATE SLUICE_CXX_FORBID_HEAP_ALLOC=1)
add_test(NAME test_v130_execution_ext COMMAND test_v130_execution_ext)
set_tests_properties(test_v130_execution_ext PROPERTIES TIMEOUT 90)

add_executable(test_v130_execution_coro "${PROJECT_SOURCE_DIR}/tests/test_v130_execution_coro.cc")
target_link_libraries(test_v130_execution_coro PRIVATE Sluice::execution Sluice::cxx_coro Threads::Threads)
set_target_properties(test_v130_execution_coro PROPERTIES
    CXX_STANDARD 20
    CXX_STANDARD_REQUIRED ON
    CXX_EXTENSIONS OFF
)
target_compile_options(test_v130_execution_coro PRIVATE
    ${SLUICE_CXX_NOEXCEPT_COMPILE_OPTIONS}
    $<$<BOOL:${MSVC}>:/WX>
)
target_compile_definitions(test_v130_execution_coro PRIVATE SLUICE_CXX_FORBID_HEAP_ALLOC=1)
add_test(NAME test_v130_execution_coro COMMAND test_v130_execution_coro)
set_tests_properties(test_v130_execution_coro PROPERTIES TIMEOUT 90)

# v1.7.0 W1-EXEC-SPLIT: 6-subheader execution DAG split + read_env + sender_adaptor_closure
add_executable(test_v170_execution_split "${PROJECT_SOURCE_DIR}/tests/test_v170_execution_split.cc")
target_link_libraries(test_v170_execution_split PRIVATE Sluice::execution Sluice::cxx_coro Threads::Threads)
set_target_properties(test_v170_execution_split PROPERTIES
    CXX_STANDARD 20
    CXX_STANDARD_REQUIRED ON
    CXX_EXTENSIONS OFF
)
target_compile_options(test_v170_execution_split PRIVATE
    ${SLUICE_CXX_NOEXCEPT_COMPILE_OPTIONS}
    $<$<BOOL:${MSVC}>:/WX>
)
target_compile_definitions(test_v170_execution_split PRIVATE SLUICE_CXX_FORBID_HEAP_ALLOC=1)
add_test(NAME test_v170_execution_split COMMAND test_v170_execution_split)
set_tests_properties(test_v170_execution_split PROPERTIES TIMEOUT 90)

add_executable(test_v170_execution_split_exc "${PROJECT_SOURCE_DIR}/tests/test_v170_execution_split.cc")
target_link_libraries(test_v170_execution_split_exc PRIVATE Sluice::execution Sluice::cxx_coro Threads::Threads)
set_target_properties(test_v170_execution_split_exc PROPERTIES
    CXX_STANDARD 20
    CXX_STANDARD_REQUIRED ON
    CXX_EXTENSIONS OFF
)
target_compile_options(test_v170_execution_split_exc PRIVATE
    ${SLUICE_TEST_COMPILE_OPTIONS}
    $<$<BOOL:${MSVC}>:/WX>
)
add_test(NAME test_v170_execution_split_exc COMMAND test_v170_execution_split_exc)
set_tests_properties(test_v170_execution_split_exc PROPERTIES TIMEOUT 90)
