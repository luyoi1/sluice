# Domain CMake module: First-class C++17/20 header tests (non-coro) & include policy check.

add_executable(test_v06_cxx_noexcept_cxx17 "${PROJECT_SOURCE_DIR}/tests/test_v06_cxx_noexcept.cc")
target_link_libraries(test_v06_cxx_noexcept_cxx17 PRIVATE Sluice::cxx Threads::Threads)
set_target_properties(test_v06_cxx_noexcept_cxx17 PROPERTIES
    CXX_STANDARD 17
    CXX_STANDARD_REQUIRED ON
    CXX_EXTENSIONS OFF
)
target_compile_options(test_v06_cxx_noexcept_cxx17 PRIVATE
    ${SLUICE_CXX_NOEXCEPT_COMPILE_OPTIONS}
    $<$<BOOL:${MSVC}>:/WX>
)
target_compile_definitions(test_v06_cxx_noexcept_cxx17 PRIVATE SLUICE_CXX_FORBID_HEAP_ALLOC=1)
add_test(NAME test_v06_cxx_noexcept_cxx17 COMMAND test_v06_cxx_noexcept_cxx17)

add_executable(test_v04_wave1_cxx_noexcept_cxx17 "${PROJECT_SOURCE_DIR}/tests/test_v04_wave1_cxx_noexcept.cc")
target_link_libraries(test_v04_wave1_cxx_noexcept_cxx17 PRIVATE Sluice::cxx Threads::Threads)
set_target_properties(test_v04_wave1_cxx_noexcept_cxx17 PROPERTIES
    CXX_STANDARD 17
    CXX_STANDARD_REQUIRED ON
    CXX_EXTENSIONS OFF
)
target_compile_options(test_v04_wave1_cxx_noexcept_cxx17 PRIVATE
    ${SLUICE_CXX_NOEXCEPT_COMPILE_OPTIONS}
    $<$<BOOL:${MSVC}>:/WX>
)
target_compile_definitions(test_v04_wave1_cxx_noexcept_cxx17 PRIVATE SLUICE_CXX_FORBID_HEAP_ALLOC=1)
add_test(NAME test_v04_wave1_cxx_noexcept_cxx17 COMMAND test_v04_wave1_cxx_noexcept_cxx17)

add_executable(test_v04_wave1_cxx_noexcept_cxx20 "${PROJECT_SOURCE_DIR}/tests/test_v04_wave1_cxx_noexcept.cc")
target_link_libraries(test_v04_wave1_cxx_noexcept_cxx20 PRIVATE Sluice::cxx Threads::Threads)
set_target_properties(test_v04_wave1_cxx_noexcept_cxx20 PROPERTIES
    CXX_STANDARD 20
    CXX_STANDARD_REQUIRED ON
    CXX_EXTENSIONS OFF
)
target_compile_options(test_v04_wave1_cxx_noexcept_cxx20 PRIVATE
    ${SLUICE_CXX_NOEXCEPT_COMPILE_OPTIONS}
    $<$<BOOL:${MSVC}>:/WX>
)
target_compile_definitions(test_v04_wave1_cxx_noexcept_cxx20 PRIVATE SLUICE_CXX_FORBID_HEAP_ALLOC=1)
add_test(NAME test_v04_wave1_cxx_noexcept_cxx20 COMMAND test_v04_wave1_cxx_noexcept_cxx20)

add_executable(test_v04_wave1_cxx_runtime
    "${PROJECT_SOURCE_DIR}/tests/test_v04_wave1_cxx_runtime.cc"
    "${PROJECT_SOURCE_DIR}/tests/test_v02_alloc_interpose.cc"
)
target_link_libraries(test_v04_wave1_cxx_runtime PRIVATE Sluice::cxx Threads::Threads ${CMAKE_DL_LIBS})
set_target_properties(test_v04_wave1_cxx_runtime PROPERTIES
    CXX_STANDARD 17
    CXX_STANDARD_REQUIRED ON
    CXX_EXTENSIONS OFF
    ENABLE_EXPORTS ON
)
target_compile_options(test_v04_wave1_cxx_runtime PRIVATE
    ${SLUICE_TEST_COMPILE_OPTIONS}
    $<$<BOOL:${MSVC}>:/WX>
)
add_test(NAME test_v04_wave1_cxx_runtime COMMAND test_v04_wave1_cxx_runtime)
set_tests_properties(test_v04_wave1_cxx_runtime PROPERTIES TIMEOUT 90)

# Wave 1 (0-ABI C++17 RAII layer) runtime tests (C++17 & C++20, -fno-exceptions -fno-rtti -DSLUICE_CXX_FORBID_HEAP_ALLOC=1)
foreach(_w1_std 17 20)
    set(_w1_tgt "test_v08_wave1_raii_runtime_cxx${_w1_std}")
    add_executable(${_w1_tgt}
        "${PROJECT_SOURCE_DIR}/tests/test_v08_wave1_raii_runtime.cc"
        "${PROJECT_SOURCE_DIR}/tests/test_v02_alloc_interpose.cc"
    )
    target_link_libraries(${_w1_tgt} PRIVATE Sluice::cxx Threads::Threads ${CMAKE_DL_LIBS})
    set_target_properties(${_w1_tgt} PROPERTIES
        CXX_STANDARD ${_w1_std}
        CXX_STANDARD_REQUIRED ON
        CXX_EXTENSIONS OFF
        ENABLE_EXPORTS ON
    )
    target_compile_options(${_w1_tgt} PRIVATE
        ${SLUICE_CXX_NOEXCEPT_COMPILE_OPTIONS}
        $<$<BOOL:${MSVC}>:/WX>
    )
    target_compile_definitions(${_w1_tgt} PRIVATE SLUICE_CXX_FORBID_HEAP_ALLOC=1)
    add_test(NAME ${_w1_tgt} COMMAND ${_w1_tgt})
    set_tests_properties(${_w1_tgt} PROPERTIES TIMEOUT 90)
endforeach()

# Wave 1 negative compile guards (exact repo OBJECT EXCLUDE_FROM_ALL + run_neg_compile.cmake pattern)
set(_w1_neg_specs
    "group_copy:tests/test_v08_wave1_raii_neg_group_copy.cc:deleted:error C2280"
    "session_move:tests/test_v08_wave1_raii_neg_session_move.cc:deleted:error C2280"
    "handoff:tests/test_v08_wave1_raii_neg_handoff.cc:deleted:error C2280"
    "sink_ret:tests/test_v08_wave1_raii_neg_sink_ret.cc:no matching:error C2672"
    "cq_handler:tests/test_v08_wave1_raii_neg_cq_handler.cc:noexcept:"
    "cq_closer_move:tests/test_v08_wave1_raii_neg_cq_closer_move.cc:deleted:error C2280"
)
foreach(_spec ${_w1_neg_specs})
    string(REPLACE ":" ";" _parts "${_spec}")
    list(GET _parts 0 _name)
    list(GET _parts 1 _src)
    list(GET _parts 2 _substr)
    list(GET _parts 3 _substr_alt)
    set(_neg_tgt "sluice_v08_wave1_raii_neg_${_name}")
    add_library(${_neg_tgt} OBJECT EXCLUDE_FROM_ALL "${PROJECT_SOURCE_DIR}/${_src}")
    target_link_libraries(${_neg_tgt} PRIVATE Sluice::cxx)
    set_target_properties(${_neg_tgt} PROPERTIES
        CXX_STANDARD 17
        CXX_STANDARD_REQUIRED ON
        CXX_EXTENSIONS OFF
    )
    target_compile_options(${_neg_tgt} PRIVATE ${SLUICE_CXX_NOEXCEPT_COMPILE_OPTIONS})
    target_compile_definitions(${_neg_tgt} PRIVATE SLUICE_CXX_FORBID_HEAP_ALLOC=1)
    set(_neg_cmd
        "${CMAKE_COMMAND}"
        "-DBUILD_DIR=${CMAKE_BINARY_DIR}"
        "-DTARGET_NAME=${_neg_tgt}"
        "-DCONFIG=$<CONFIG>"
        "-DEXPECTED_SUBSTR=${_substr}"
    )
    if(MSVC AND NOT _substr_alt STREQUAL "")
        list(APPEND _neg_cmd "-DEXPECTED_SUBSTR_ALT=${_substr_alt}")
    endif()
    list(APPEND _neg_cmd -P "${PROJECT_SOURCE_DIR}/tests/scripts/run_neg_compile.cmake")
    add_test(NAME "test_v08_wave1_raii_neg_${_name}" COMMAND ${_neg_cmd})
endforeach()

foreach(_w2_std 17 20)
    set(_w2_tgt "test_v08_cxx_trace_cxx${_w2_std}")
    add_executable(${_w2_tgt}
        "${PROJECT_SOURCE_DIR}/tests/test_v08_cxx_trace.cc"
        "${PROJECT_SOURCE_DIR}/tests/test_v02_alloc_interpose.cc"
    )
    target_link_libraries(${_w2_tgt} PRIVATE Sluice::cxx Threads::Threads ${CMAKE_DL_LIBS})
    set_target_properties(${_w2_tgt} PROPERTIES
        CXX_STANDARD ${_w2_std}
        CXX_STANDARD_REQUIRED ON
        CXX_EXTENSIONS OFF
        ENABLE_EXPORTS ON
    )
    target_compile_options(${_w2_tgt} PRIVATE
        ${SLUICE_CXX_NOEXCEPT_COMPILE_OPTIONS}
        $<$<BOOL:${MSVC}>:/WX>
    )
    target_compile_definitions(${_w2_tgt} PRIVATE SLUICE_CXX_FORBID_HEAP_ALLOC=1)
    add_test(NAME ${_w2_tgt} COMMAND ${_w2_tgt})
    set_tests_properties(${_w2_tgt} PROPERTIES TIMEOUT 90)
endforeach()

# v0.8.0 M1: C++17/20 Sluice::cxx modernization & Expected bugfixes
foreach(_m1_std 17 20)
    set(_m1_tgt "test_v08_m1_cxx_modern_cxx${_m1_std}")
    add_executable(${_m1_tgt}
        "${PROJECT_SOURCE_DIR}/tests/test_v08_m1_cxx_modern.cc"
        "${PROJECT_SOURCE_DIR}/tests/test_v02_alloc_interpose.cc"
    )
    target_link_libraries(${_m1_tgt} PRIVATE Sluice::cxx Threads::Threads ${CMAKE_DL_LIBS})
    set_target_properties(${_m1_tgt} PROPERTIES
        CXX_STANDARD ${_m1_std}
        CXX_STANDARD_REQUIRED ON
        CXX_EXTENSIONS OFF
        ENABLE_EXPORTS ON
    )
    target_compile_options(${_m1_tgt} PRIVATE
        ${SLUICE_CXX_NOEXCEPT_COMPILE_OPTIONS}
        $<$<BOOL:${MSVC}>:/WX>
    )
    target_compile_definitions(${_m1_tgt} PRIVATE SLUICE_CXX_FORBID_HEAP_ALLOC=1)
    add_test(NAME ${_m1_tgt} COMMAND ${_m1_tgt})
    set_tests_properties(${_m1_tgt} PROPERTIES TIMEOUT 90)
endforeach()

# First-class C++17 API Phase 1 tests
add_library(sluice_cxx_standalone_objs OBJECT
    "${PROJECT_SOURCE_DIR}/tests/test_cxx_standalone_error.cc"
    "${PROJECT_SOURCE_DIR}/tests/test_cxx_standalone_span.cc"
    "${PROJECT_SOURCE_DIR}/tests/test_cxx_standalone_expected.cc"
    "${PROJECT_SOURCE_DIR}/tests/test_cxx_standalone_types.cc"
    "${PROJECT_SOURCE_DIR}/tests/test_cxx_standalone_config.cc"
    "${PROJECT_SOURCE_DIR}/tests/test_cxx_standalone_op.cc"
    "${PROJECT_SOURCE_DIR}/tests/test_cxx_standalone_engine.cc"
    "${PROJECT_SOURCE_DIR}/tests/test_cxx_standalone_gate.cc"
    "${PROJECT_SOURCE_DIR}/tests/test_cxx_standalone_lane.cc"
    "${PROJECT_SOURCE_DIR}/tests/test_cxx_standalone_cq.cc"
    "${PROJECT_SOURCE_DIR}/tests/test_cxx_standalone_committer.cc"
    "${PROJECT_SOURCE_DIR}/tests/test_cxx_standalone_group.cc"
)
target_link_libraries(sluice_cxx_standalone_objs PRIVATE Sluice::cxx)
set_target_properties(sluice_cxx_standalone_objs PROPERTIES
    CXX_STANDARD 17
    CXX_STANDARD_REQUIRED ON
    CXX_EXTENSIONS OFF
)
target_compile_options(sluice_cxx_standalone_objs PRIVATE ${SLUICE_CXX_NOEXCEPT_COMPILE_OPTIONS})
target_compile_definitions(sluice_cxx_standalone_objs PRIVATE SLUICE_CXX_FORBID_HEAP_ALLOC=1)

add_executable(test_cxx_header_standalone
    "${PROJECT_SOURCE_DIR}/tests/test_cxx_header_standalone.cc"
    $<TARGET_OBJECTS:sluice_cxx_standalone_objs>
)
target_link_libraries(test_cxx_header_standalone PRIVATE Sluice::cxx Threads::Threads)
set_target_properties(test_cxx_header_standalone PROPERTIES
    CXX_STANDARD 17
    CXX_STANDARD_REQUIRED ON
    CXX_EXTENSIONS OFF
)
target_compile_options(test_cxx_header_standalone PRIVATE ${SLUICE_CXX_NOEXCEPT_COMPILE_OPTIONS})
target_compile_definitions(test_cxx_header_standalone PRIVATE SLUICE_CXX_FORBID_HEAP_ALLOC=1)
add_test(NAME test_cxx_header_standalone COMMAND test_cxx_header_standalone)

add_executable(test_cxx_noexcept_nortti_cxx17 "${PROJECT_SOURCE_DIR}/tests/test_cxx_noexcept_nortti.cc")
target_link_libraries(test_cxx_noexcept_nortti_cxx17 PRIVATE Sluice::cxx Threads::Threads)
set_target_properties(test_cxx_noexcept_nortti_cxx17 PROPERTIES
    CXX_STANDARD 17
    CXX_STANDARD_REQUIRED ON
    CXX_EXTENSIONS OFF
)
target_compile_options(test_cxx_noexcept_nortti_cxx17 PRIVATE ${SLUICE_CXX_NOEXCEPT_COMPILE_OPTIONS})
target_compile_definitions(test_cxx_noexcept_nortti_cxx17 PRIVATE SLUICE_CXX_FORBID_HEAP_ALLOC=1)
add_test(NAME test_cxx_noexcept_nortti_cxx17 COMMAND test_cxx_noexcept_nortti_cxx17)

add_executable(test_cxx_noexcept_nortti_cxx20 "${PROJECT_SOURCE_DIR}/tests/test_cxx_noexcept_nortti.cc")
target_link_libraries(test_cxx_noexcept_nortti_cxx20 PRIVATE Sluice::cxx Threads::Threads)
set_target_properties(test_cxx_noexcept_nortti_cxx20 PROPERTIES
    CXX_STANDARD 20
    CXX_STANDARD_REQUIRED ON
    CXX_EXTENSIONS OFF
)
target_compile_options(test_cxx_noexcept_nortti_cxx20 PRIVATE ${SLUICE_CXX_NOEXCEPT_COMPILE_OPTIONS})
target_compile_definitions(test_cxx_noexcept_nortti_cxx20 PRIVATE SLUICE_CXX_FORBID_HEAP_ALLOC=1)
add_test(NAME test_cxx_noexcept_nortti_cxx20 COMMAND test_cxx_noexcept_nortti_cxx20)

add_executable(test_cxx_api_64_coverage
    "${PROJECT_SOURCE_DIR}/tests/test_cxx_api_64_coverage.cc"
    "${PROJECT_SOURCE_DIR}/tests/test_v02_alloc_interpose.cc"
)
target_link_libraries(test_cxx_api_64_coverage PRIVATE Sluice::cxx Threads::Threads ${CMAKE_DL_LIBS})
set_target_properties(test_cxx_api_64_coverage PROPERTIES
    CXX_STANDARD 17
    CXX_STANDARD_REQUIRED ON
    CXX_EXTENSIONS OFF
    ENABLE_EXPORTS ON
)
target_compile_options(test_cxx_api_64_coverage PRIVATE ${SLUICE_TEST_COMPILE_OPTIONS})
add_test(NAME test_cxx_api_64_coverage COMMAND test_cxx_api_64_coverage)
set_tests_properties(test_cxx_api_64_coverage PROPERTIES TIMEOUT 90)

add_executable(test_cxx_dtor_error_hook "${PROJECT_SOURCE_DIR}/tests/test_cxx_dtor_error_hook.cc")
target_link_libraries(test_cxx_dtor_error_hook PRIVATE Sluice::cxx Threads::Threads)
set_target_properties(test_cxx_dtor_error_hook PROPERTIES
    CXX_STANDARD 17
    CXX_STANDARD_REQUIRED ON
    CXX_EXTENSIONS OFF
)
target_compile_options(test_cxx_dtor_error_hook PRIVATE ${SLUICE_TEST_COMPILE_OPTIONS})
if(UNIX)
    add_test(NAME test_cxx_dtor_error_hook COMMAND test_cxx_dtor_error_hook)
endif()

# Exception-enabled consumer test verifying Expected<T, E> throwing ctor/emplace lifetime safety
add_executable(test_cxx_expected_exceptions "${PROJECT_SOURCE_DIR}/tests/test_cxx_expected_exceptions.cc")
target_link_libraries(test_cxx_expected_exceptions PRIVATE Sluice::cxx)
set_target_properties(test_cxx_expected_exceptions PROPERTIES
    CXX_STANDARD 17
    CXX_STANDARD_REQUIRED ON
    CXX_EXTENSIONS OFF
)
target_compile_options(test_cxx_expected_exceptions PRIVATE ${SLUICE_TEST_COMPILE_OPTIONS})
add_test(NAME test_cxx_expected_exceptions COMMAND test_cxx_expected_exceptions)

# First-class C++17/C++20 API Phase 2 tests
add_executable(test_cxx_phase2_noexcept_cxx17 "${PROJECT_SOURCE_DIR}/tests/test_cxx_phase2_noexcept.cc")
target_link_libraries(test_cxx_phase2_noexcept_cxx17 PRIVATE Sluice::cxx Threads::Threads)
set_target_properties(test_cxx_phase2_noexcept_cxx17 PROPERTIES
    CXX_STANDARD 17
    CXX_STANDARD_REQUIRED ON
    CXX_EXTENSIONS OFF
)
target_compile_options(test_cxx_phase2_noexcept_cxx17 PRIVATE ${SLUICE_CXX_NOEXCEPT_COMPILE_OPTIONS})
target_compile_definitions(test_cxx_phase2_noexcept_cxx17 PRIVATE SLUICE_CXX_FORBID_HEAP_ALLOC=1)
add_test(NAME test_cxx_phase2_noexcept_cxx17 COMMAND test_cxx_phase2_noexcept_cxx17)

add_executable(test_cxx_phase2_noexcept_cxx20 "${PROJECT_SOURCE_DIR}/tests/test_cxx_phase2_noexcept.cc")
target_link_libraries(test_cxx_phase2_noexcept_cxx20 PRIVATE Sluice::cxx Threads::Threads)
set_target_properties(test_cxx_phase2_noexcept_cxx20 PROPERTIES
    CXX_STANDARD 20
    CXX_STANDARD_REQUIRED ON
    CXX_EXTENSIONS OFF
)
target_compile_options(test_cxx_phase2_noexcept_cxx20 PRIVATE ${SLUICE_CXX_NOEXCEPT_COMPILE_OPTIONS})
target_compile_definitions(test_cxx_phase2_noexcept_cxx20 PRIVATE SLUICE_CXX_FORBID_HEAP_ALLOC=1)
add_test(NAME test_cxx_phase2_noexcept_cxx20 COMMAND test_cxx_phase2_noexcept_cxx20)

add_executable(test_cxx_phase2_runtime
    "${PROJECT_SOURCE_DIR}/tests/test_cxx_phase2_runtime.cc"
    "${PROJECT_SOURCE_DIR}/tests/test_v02_alloc_interpose.cc"
)
target_link_libraries(test_cxx_phase2_runtime PRIVATE Sluice::cxx Threads::Threads ${CMAKE_DL_LIBS})
set_target_properties(test_cxx_phase2_runtime PROPERTIES
    CXX_STANDARD 17
    CXX_STANDARD_REQUIRED ON
    CXX_EXTENSIONS OFF
    ENABLE_EXPORTS ON
)
target_compile_options(test_cxx_phase2_runtime PRIVATE
    ${SLUICE_TEST_COMPILE_OPTIONS}
    $<$<BOOL:${MSVC}>:/WX>
)
target_compile_definitions(test_cxx_phase2_runtime PRIVATE
    SLUICE_TEST_SHARED_BUILD=$<IF:$<BOOL:${SLUICE_BUILD_SHARED}>,1,0>
    SLUICE_CXX_IS_RELEASE_CONFIG=$<IF:$<CONFIG:Release>,1,0>
)
add_test(NAME test_cxx_phase2_runtime COMMAND test_cxx_phase2_runtime)
set_tests_properties(test_cxx_phase2_runtime PROPERTIES TIMEOUT 90)

add_executable(test_cxx_exceptions
    "${PROJECT_SOURCE_DIR}/tests/test_cxx_exceptions.cc"
    "${PROJECT_SOURCE_DIR}/tests/test_cxx_umbrella_no_exceptions_leak.cc"
)
target_link_libraries(test_cxx_exceptions PRIVATE Sluice::cxx Threads::Threads)
set_target_properties(test_cxx_exceptions PROPERTIES
    CXX_STANDARD 17
    CXX_STANDARD_REQUIRED ON
    CXX_EXTENSIONS OFF
)
target_compile_options(test_cxx_exceptions PRIVATE
    ${SLUICE_TEST_COMPILE_OPTIONS}
    $<$<BOOL:${MSVC}>:/WX>
)
add_test(NAME test_cxx_exceptions COMMAND test_cxx_exceptions)

add_library(sluice_cxx_exceptions_noexcept_neg OBJECT EXCLUDE_FROM_ALL
    "${PROJECT_SOURCE_DIR}/tests/test_cxx_exceptions_noexcept_neg.cc"
)
target_link_libraries(sluice_cxx_exceptions_noexcept_neg PRIVATE Sluice::cxx)
set_target_properties(sluice_cxx_exceptions_noexcept_neg PROPERTIES
    CXX_STANDARD 17
    CXX_STANDARD_REQUIRED ON
    CXX_EXTENSIONS OFF
)
target_compile_options(sluice_cxx_exceptions_noexcept_neg PRIVATE ${SLUICE_CXX_NOEXCEPT_COMPILE_OPTIONS})
add_test(
    NAME test_cxx_exceptions_noexcept_guard
    COMMAND "${CMAKE_COMMAND}"
            "-DBUILD_DIR=${CMAKE_BINARY_DIR}"
            "-DTARGET_NAME=sluice_cxx_exceptions_noexcept_neg"
            "-DCONFIG=$<CONFIG>"
            "-DEXPECTED_SUBSTR=requires C++ exceptions to be enabled"
            -P "${PROJECT_SOURCE_DIR}/tests/scripts/run_neg_compile.cmake"
)

find_package(Python3 COMPONENTS Interpreter QUIET)
if(Python3_Interpreter_FOUND)
    add_test(
        NAME test_cxx_includes
        COMMAND "${Python3_EXECUTABLE}"
                "${PROJECT_SOURCE_DIR}/tests/scripts/check_cxx_includes.py"
    )
endif()
