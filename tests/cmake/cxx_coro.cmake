# Domain CMake module: C++20 coroutine tests & negative compile guards.

add_executable(test_v06_cxx_noexcept_cxx20 "${PROJECT_SOURCE_DIR}/tests/test_v06_cxx_noexcept.cc")
target_link_libraries(test_v06_cxx_noexcept_cxx20 PRIVATE Sluice::cxx_coro Threads::Threads)
set_target_properties(test_v06_cxx_noexcept_cxx20 PROPERTIES
    CXX_STANDARD 20
    CXX_STANDARD_REQUIRED ON
    CXX_EXTENSIONS OFF
)
target_compile_options(test_v06_cxx_noexcept_cxx20 PRIVATE
    ${SLUICE_CXX_NOEXCEPT_COMPILE_OPTIONS}
    $<$<BOOL:${MSVC}>:/WX>
)
target_compile_definitions(test_v06_cxx_noexcept_cxx20 PRIVATE SLUICE_CXX_FORBID_HEAP_ALLOC=1)
sluice_apply_coro_ubsan_workaround(test_v06_cxx_noexcept_cxx20)
add_test(NAME test_v06_cxx_noexcept_cxx20 COMMAND test_v06_cxx_noexcept_cxx20)

add_executable(test_v06_cxx_runtime
    "${PROJECT_SOURCE_DIR}/tests/test_v06_cxx_runtime.cc"
    "${PROJECT_SOURCE_DIR}/tests/test_v02_alloc_interpose.cc"
)
target_link_libraries(test_v06_cxx_runtime PRIVATE Sluice::cxx_coro Threads::Threads ${CMAKE_DL_LIBS})
set_target_properties(test_v06_cxx_runtime PROPERTIES
    CXX_STANDARD 20
    CXX_STANDARD_REQUIRED ON
    CXX_EXTENSIONS OFF
    ENABLE_EXPORTS ON
)
target_compile_options(test_v06_cxx_runtime PRIVATE
    ${SLUICE_TEST_COMPILE_OPTIONS}
    $<$<BOOL:${MSVC}>:/WX>
)
sluice_apply_coro_ubsan_workaround(test_v06_cxx_runtime)
add_test(NAME test_v06_cxx_runtime COMMAND test_v06_cxx_runtime)
set_tests_properties(test_v06_cxx_runtime PROPERTIES TIMEOUT 90)

# v0.8.0 M2: C++20 coroutine concepts, zero-alloc when_any & CoroManualPullBridge
add_executable(test_v08_m2_coro_modern "${PROJECT_SOURCE_DIR}/tests/test_v08_m2_coro_modern.cc")
target_link_libraries(test_v08_m2_coro_modern PRIVATE Sluice::cxx_coro Threads::Threads)
set_target_properties(test_v08_m2_coro_modern PROPERTIES
    CXX_STANDARD 20
    CXX_STANDARD_REQUIRED ON
    CXX_EXTENSIONS OFF
)
target_compile_options(test_v08_m2_coro_modern PRIVATE
    ${SLUICE_CXX_NOEXCEPT_COMPILE_OPTIONS}
    $<$<BOOL:${MSVC}>:/WX>
)
target_compile_definitions(test_v08_m2_coro_modern PRIVATE SLUICE_CXX_FORBID_HEAP_ALLOC=1)
sluice_apply_coro_ubsan_workaround(test_v08_m2_coro_modern)
add_test(NAME test_v08_m2_coro_modern COMMAND test_v08_m2_coro_modern)
set_tests_properties(test_v08_m2_coro_modern PROPERTIES TIMEOUT 90)

add_executable(test_v08_m2_coro_modern_exc "${PROJECT_SOURCE_DIR}/tests/test_v08_m2_coro_modern.cc")
target_link_libraries(test_v08_m2_coro_modern_exc PRIVATE Sluice::cxx_coro Threads::Threads)
set_target_properties(test_v08_m2_coro_modern_exc PROPERTIES
    CXX_STANDARD 20
    CXX_STANDARD_REQUIRED ON
    CXX_EXTENSIONS OFF
)
target_compile_options(test_v08_m2_coro_modern_exc PRIVATE
    ${SLUICE_TEST_COMPILE_OPTIONS}
    $<$<BOOL:${MSVC}>:/WX>
)
sluice_apply_coro_ubsan_workaround(test_v08_m2_coro_modern_exc)
add_test(NAME test_v08_m2_coro_modern_exc COMMAND test_v08_m2_coro_modern_exc)
set_tests_properties(test_v08_m2_coro_modern_exc PROPERTIES TIMEOUT 90)

# v0.8.2 Track 3A: Modern C++20 coroutine upgrades (0-ABI)
add_executable(test_v082_coro_modern "${PROJECT_SOURCE_DIR}/tests/test_v082_coro_modern.cc")
target_link_libraries(test_v082_coro_modern PRIVATE Sluice::cxx_coro Threads::Threads)
set_target_properties(test_v082_coro_modern PROPERTIES
    CXX_STANDARD 20
    CXX_STANDARD_REQUIRED ON
    CXX_EXTENSIONS OFF
)
target_compile_options(test_v082_coro_modern PRIVATE
    ${SLUICE_CXX_NOEXCEPT_COMPILE_OPTIONS}
    $<$<BOOL:${MSVC}>:/WX>
)
target_compile_definitions(test_v082_coro_modern PRIVATE SLUICE_CXX_FORBID_HEAP_ALLOC=1)
sluice_apply_coro_ubsan_workaround(test_v082_coro_modern)
add_test(NAME test_v082_coro_modern COMMAND test_v082_coro_modern)
set_tests_properties(test_v082_coro_modern PROPERTIES TIMEOUT 90)

add_executable(test_v082_coro_modern_exc "${PROJECT_SOURCE_DIR}/tests/test_v082_coro_modern.cc")
target_link_libraries(test_v082_coro_modern_exc PRIVATE Sluice::cxx_coro Threads::Threads)
set_target_properties(test_v082_coro_modern_exc PROPERTIES
    CXX_STANDARD 20
    CXX_STANDARD_REQUIRED ON
    CXX_EXTENSIONS OFF
)
target_compile_options(test_v082_coro_modern_exc PRIVATE
    ${SLUICE_TEST_COMPILE_OPTIONS}
    $<$<BOOL:${MSVC}>:/WX>
)
sluice_apply_coro_ubsan_workaround(test_v082_coro_modern_exc)
add_test(NAME test_v082_coro_modern_exc COMMAND test_v082_coro_modern_exc)
set_tests_properties(test_v082_coro_modern_exc PROPERTIES TIMEOUT 90)

# v0.9.0 Track 6C: First-class C++17/20 SLUICE_1.7 Timer, CqStats, Engine latency & Coro/Execution timers
add_executable(test_v09_cxx_timer_coro "${PROJECT_SOURCE_DIR}/tests/test_v09_cxx_timer_coro.cc")
target_link_libraries(test_v09_cxx_timer_coro PRIVATE Sluice::cxx_coro Sluice::execution Threads::Threads)
set_target_properties(test_v09_cxx_timer_coro PROPERTIES
    CXX_STANDARD 20
    CXX_STANDARD_REQUIRED ON
    CXX_EXTENSIONS OFF
)
target_compile_options(test_v09_cxx_timer_coro PRIVATE
    ${SLUICE_CXX_NOEXCEPT_COMPILE_OPTIONS}
    $<$<BOOL:${MSVC}>:/WX>
)
target_compile_definitions(test_v09_cxx_timer_coro PRIVATE SLUICE_CXX_FORBID_HEAP_ALLOC=1)
sluice_apply_coro_ubsan_workaround(test_v09_cxx_timer_coro)
add_test(NAME test_v09_cxx_timer_coro COMMAND test_v09_cxx_timer_coro)
set_tests_properties(test_v09_cxx_timer_coro PROPERTIES TIMEOUT 90)

add_executable(test_v09_cxx_timer_coro_exc "${PROJECT_SOURCE_DIR}/tests/test_v09_cxx_timer_coro.cc")
target_link_libraries(test_v09_cxx_timer_coro_exc PRIVATE Sluice::cxx_coro Sluice::execution Threads::Threads)
set_target_properties(test_v09_cxx_timer_coro_exc PROPERTIES
    CXX_STANDARD 20
    CXX_STANDARD_REQUIRED ON
    CXX_EXTENSIONS OFF
)
target_compile_options(test_v09_cxx_timer_coro_exc PRIVATE
    ${SLUICE_TEST_COMPILE_OPTIONS}
    $<$<BOOL:${MSVC}>:/WX>
)
sluice_apply_coro_ubsan_workaround(test_v09_cxx_timer_coro_exc)
add_test(NAME test_v09_cxx_timer_coro_exc COMMAND test_v09_cxx_timer_coro_exc)
set_tests_properties(test_v09_cxx_timer_coro_exc PROPERTIES TIMEOUT 90)

# First-class C++20 API standalone object test
add_library(sluice_cxx_standalone_cxx20_objs OBJECT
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
    "${PROJECT_SOURCE_DIR}/tests/test_cxx_standalone_coro.cc"
)
target_link_libraries(sluice_cxx_standalone_cxx20_objs PRIVATE Sluice::cxx_coro)
set_target_properties(sluice_cxx_standalone_cxx20_objs PROPERTIES
    CXX_STANDARD 20
    CXX_STANDARD_REQUIRED ON
    CXX_EXTENSIONS OFF
)
target_compile_options(sluice_cxx_standalone_cxx20_objs PRIVATE ${SLUICE_CXX_NOEXCEPT_COMPILE_OPTIONS})
target_compile_definitions(sluice_cxx_standalone_cxx20_objs PRIVATE SLUICE_CXX_FORBID_HEAP_ALLOC=1)
sluice_apply_coro_ubsan_workaround(sluice_cxx_standalone_cxx20_objs)

add_executable(test_cxx_header_standalone_cxx20
    "${PROJECT_SOURCE_DIR}/tests/test_cxx_header_standalone.cc"
    $<TARGET_OBJECTS:sluice_cxx_standalone_cxx20_objs>
)
target_link_libraries(test_cxx_header_standalone_cxx20 PRIVATE Sluice::cxx Threads::Threads)
set_target_properties(test_cxx_header_standalone_cxx20 PROPERTIES
    CXX_STANDARD 20
    CXX_STANDARD_REQUIRED ON
    CXX_EXTENSIONS OFF
)
target_compile_options(test_cxx_header_standalone_cxx20 PRIVATE ${SLUICE_CXX_NOEXCEPT_COMPILE_OPTIONS})
target_compile_definitions(test_cxx_header_standalone_cxx20 PRIVATE SLUICE_CXX_FORBID_HEAP_ALLOC=1)
sluice_apply_coro_ubsan_workaround(test_cxx_header_standalone_cxx20)
add_test(NAME test_cxx_header_standalone_cxx20 COMMAND test_cxx_header_standalone_cxx20)

# v0.5.0 Wave A (Issue #23): Native C++20 Coroutines tests & negative compile guards
add_executable(test_v05_coro_noexcept "${PROJECT_SOURCE_DIR}/tests/test_v05_coro_noexcept.cc")
target_link_libraries(test_v05_coro_noexcept PRIVATE Sluice::cxx_coro Threads::Threads)
set_target_properties(test_v05_coro_noexcept PROPERTIES
    CXX_STANDARD 20
    CXX_STANDARD_REQUIRED ON
    CXX_EXTENSIONS OFF
)
target_compile_options(test_v05_coro_noexcept PRIVATE
    ${SLUICE_CXX_NOEXCEPT_COMPILE_OPTIONS}
    $<$<BOOL:${MSVC}>:/WX>
)
target_compile_definitions(test_v05_coro_noexcept PRIVATE SLUICE_CXX_FORBID_HEAP_ALLOC=1)
sluice_apply_coro_ubsan_workaround(test_v05_coro_noexcept)
add_test(NAME test_v05_coro_noexcept COMMAND test_v05_coro_noexcept)
set_tests_properties(test_v05_coro_noexcept PROPERTIES TIMEOUT 90)

add_executable(test_v05_coro_runtime
    "${PROJECT_SOURCE_DIR}/tests/test_v05_coro_runtime.cc"
    "${PROJECT_SOURCE_DIR}/tests/test_v02_alloc_interpose.cc"
)
if(UNIX)
    # Integ-F4: Separate test-only DSO (zero SLUICE_1.x ABI impact) that issues aligned
    # allocations from inside a shared library for cross-DSO interposition verification.
    add_library(sluice_test_aligned_dso_probe SHARED "${PROJECT_SOURCE_DIR}/tests/test_v05_coro_runtime.cc")
    set_target_properties(sluice_test_aligned_dso_probe PROPERTIES
        CXX_STANDARD 20
        CXX_STANDARD_REQUIRED ON
        CXX_EXTENSIONS OFF
    )
    target_compile_definitions(sluice_test_aligned_dso_probe PRIVATE
        SLUICE_TEST_ALIGNED_DSO_PROBE=1
    )
    target_link_libraries(test_v05_coro_runtime PRIVATE
        Sluice::cxx_coro sluice_test_aligned_dso_probe Threads::Threads ${CMAKE_DL_LIBS}
    )
    target_compile_definitions(test_v05_coro_runtime PRIVATE
        SLUICE_TEST_HAS_ALIGNED_DSO_PROBE=1
    )
else()
    target_link_libraries(test_v05_coro_runtime PRIVATE Sluice::cxx_coro Threads::Threads ${CMAKE_DL_LIBS})
    target_compile_definitions(test_v05_coro_runtime PRIVATE
        SLUICE_TEST_HAS_ALIGNED_DSO_PROBE=0
    )
endif()
set_target_properties(test_v05_coro_runtime PROPERTIES
    CXX_STANDARD 20
    CXX_STANDARD_REQUIRED ON
    CXX_EXTENSIONS OFF
    ENABLE_EXPORTS ON
)
target_compile_options(test_v05_coro_runtime PRIVATE
    ${SLUICE_TEST_COMPILE_OPTIONS}
    $<$<BOOL:${MSVC}>:/WX>
)
target_compile_definitions(test_v05_coro_runtime PRIVATE
    SLUICE_TEST_SHARED_BUILD=$<IF:$<BOOL:${SLUICE_BUILD_SHARED}>,1,0>
    SLUICE_CXX_IS_RELEASE_CONFIG=$<IF:$<CONFIG:Release>,1,0>
)
sluice_apply_coro_ubsan_workaround(test_v05_coro_runtime)
add_test(NAME test_v05_coro_runtime COMMAND test_v05_coro_runtime)
set_tests_properties(test_v05_coro_runtime PROPERTIES TIMEOUT 90)

add_executable(test_v05_coro_exceptions "${PROJECT_SOURCE_DIR}/tests/test_v05_coro_exceptions.cc")
target_link_libraries(test_v05_coro_exceptions PRIVATE Sluice::cxx_coro Threads::Threads)
set_target_properties(test_v05_coro_exceptions PROPERTIES
    CXX_STANDARD 20
    CXX_STANDARD_REQUIRED ON
    CXX_EXTENSIONS OFF
)
target_compile_options(test_v05_coro_exceptions PRIVATE
    ${SLUICE_TEST_COMPILE_OPTIONS}
    $<$<BOOL:${MSVC}>:/WX>
)
sluice_apply_coro_ubsan_workaround(test_v05_coro_exceptions)
add_test(NAME test_v05_coro_exceptions COMMAND test_v05_coro_exceptions)
set_tests_properties(test_v05_coro_exceptions PROPERTIES TIMEOUT 90)

add_executable(test_v05_coro_chaos "${PROJECT_SOURCE_DIR}/tests/test_v05_coro_chaos.cc")
target_link_libraries(test_v05_coro_chaos PRIVATE Sluice::cxx_coro Threads::Threads)
set_target_properties(test_v05_coro_chaos PROPERTIES
    CXX_STANDARD 20
    CXX_STANDARD_REQUIRED ON
    CXX_EXTENSIONS OFF
)
target_compile_options(test_v05_coro_chaos PRIVATE
    ${SLUICE_TEST_COMPILE_OPTIONS}
    $<$<BOOL:${MSVC}>:/WX>
)
sluice_apply_coro_ubsan_workaround(test_v05_coro_chaos)
add_test(NAME test_v05_coro_chaos COMMAND test_v05_coro_chaos)
set_tests_properties(test_v05_coro_chaos PROPERTIES TIMEOUT 120)

# Negative compile guards for coro.hpp / coro_exceptions.hpp
add_library(sluice_cxx_coro_cxx17_neg OBJECT EXCLUDE_FROM_ALL
    "${PROJECT_SOURCE_DIR}/tests/test_cxx_coro_cxx17_neg.cc"
)
target_link_libraries(sluice_cxx_coro_cxx17_neg PRIVATE Sluice::cxx)
set_target_properties(sluice_cxx_coro_cxx17_neg PROPERTIES
    CXX_STANDARD 17
    CXX_STANDARD_REQUIRED ON
    CXX_EXTENSIONS OFF
)
target_compile_options(sluice_cxx_coro_cxx17_neg PRIVATE ${SLUICE_CXX_NOEXCEPT_COMPILE_OPTIONS})
add_test(
    NAME test_cxx_coro_cxx17_guard
    COMMAND "${CMAKE_COMMAND}"
            "-DBUILD_DIR=${CMAKE_BINARY_DIR}"
            "-DTARGET_NAME=sluice_cxx_coro_cxx17_neg"
            "-DCONFIG=$<CONFIG>"
            "-DEXPECTED_SUBSTR=requires C++20 coroutines"
            -P "${PROJECT_SOURCE_DIR}/tests/scripts/run_neg_compile.cmake"
)

add_library(sluice_cxx_coro_exceptions_noexcept_neg OBJECT EXCLUDE_FROM_ALL
    "${PROJECT_SOURCE_DIR}/tests/test_cxx_coro_exceptions_noexcept_neg.cc"
)
target_link_libraries(sluice_cxx_coro_exceptions_noexcept_neg PRIVATE Sluice::cxx_coro)
set_target_properties(sluice_cxx_coro_exceptions_noexcept_neg PROPERTIES
    CXX_STANDARD 20
    CXX_STANDARD_REQUIRED ON
    CXX_EXTENSIONS OFF
)
target_compile_options(sluice_cxx_coro_exceptions_noexcept_neg PRIVATE ${SLUICE_CXX_NOEXCEPT_COMPILE_OPTIONS})
add_test(
    NAME test_cxx_coro_exceptions_noexcept_guard
    COMMAND "${CMAKE_COMMAND}"
            "-DBUILD_DIR=${CMAKE_BINARY_DIR}"
            "-DTARGET_NAME=sluice_cxx_coro_exceptions_noexcept_neg"
            "-DCONFIG=$<CONFIG>"
            "-DEXPECTED_SUBSTR=requires C++ exceptions to be enabled"
            -P "${PROJECT_SOURCE_DIR}/tests/scripts/run_neg_compile.cmake"
)

add_library(sluice_cxx_coro_align128_pool_neg OBJECT EXCLUDE_FROM_ALL
    "${PROJECT_SOURCE_DIR}/tests/test_cxx_coro_align128_pool_neg.cc"
)
target_link_libraries(sluice_cxx_coro_align128_pool_neg PRIVATE Sluice::cxx_coro)
set_target_properties(sluice_cxx_coro_align128_pool_neg PROPERTIES
    CXX_STANDARD 20
    CXX_STANDARD_REQUIRED ON
    CXX_EXTENSIONS OFF
)
target_compile_options(sluice_cxx_coro_align128_pool_neg PRIVATE ${SLUICE_CXX_NOEXCEPT_COMPILE_OPTIONS})
target_compile_definitions(sluice_cxx_coro_align128_pool_neg PRIVATE SLUICE_CXX_FORBID_HEAP_ALLOC=1)
add_test(
    NAME test_cxx_coro_align128_pool_guard
    COMMAND "${CMAKE_COMMAND}"
            "-DBUILD_DIR=${CMAKE_BINARY_DIR}"
            "-DTARGET_NAME=sluice_cxx_coro_align128_pool_neg"
            "-DCONFIG=$<CONFIG>"
            "-DEXPECTED_SUBSTR=exceeds kMaxFrameAlignment"
            -P "${PROJECT_SOURCE_DIR}/tests/scripts/run_neg_compile.cmake"
)

add_library(sluice_cxx_coro_align128_heap_neg OBJECT EXCLUDE_FROM_ALL
    "${PROJECT_SOURCE_DIR}/tests/test_cxx_coro_align128_heap_neg.cc"
)
target_link_libraries(sluice_cxx_coro_align128_heap_neg PRIVATE Sluice::cxx_coro)
set_target_properties(sluice_cxx_coro_align128_heap_neg PROPERTIES
    CXX_STANDARD 20
    CXX_STANDARD_REQUIRED ON
    CXX_EXTENSIONS OFF
)
target_compile_options(sluice_cxx_coro_align128_heap_neg PRIVATE ${SLUICE_TEST_COMPILE_OPTIONS})
add_test(
    NAME test_cxx_coro_align128_heap_guard
    COMMAND "${CMAKE_COMMAND}"
            "-DBUILD_DIR=${CMAKE_BINARY_DIR}"
            "-DTARGET_NAME=sluice_cxx_coro_align128_heap_neg"
            "-DCONFIG=$<CONFIG>"
            "-DEXPECTED_SUBSTR=exceeds kMaxFrameAlignment"
            -P "${PROJECT_SOURCE_DIR}/tests/scripts/run_neg_compile.cmake"
)

add_library(sluice_cxx_coro_align128_throwing_neg OBJECT EXCLUDE_FROM_ALL
    "${PROJECT_SOURCE_DIR}/tests/test_cxx_coro_align128_throwing_neg.cc"
)
target_link_libraries(sluice_cxx_coro_align128_throwing_neg PRIVATE Sluice::cxx_coro)
set_target_properties(sluice_cxx_coro_align128_throwing_neg PROPERTIES
    CXX_STANDARD 20
    CXX_STANDARD_REQUIRED ON
    CXX_EXTENSIONS OFF
)
target_compile_options(sluice_cxx_coro_align128_throwing_neg PRIVATE ${SLUICE_TEST_COMPILE_OPTIONS})
add_test(
    NAME test_cxx_coro_align128_throwing_guard
    COMMAND "${CMAKE_COMMAND}"
            "-DBUILD_DIR=${CMAKE_BINARY_DIR}"
            "-DTARGET_NAME=sluice_cxx_coro_align128_throwing_neg"
            "-DCONFIG=$<CONFIG>"
            "-DEXPECTED_SUBSTR=exceeds kMaxFrameAlignment"
            -P "${PROJECT_SOURCE_DIR}/tests/scripts/run_neg_compile.cmake"
)

add_library(sluice_cxx_coro_b05_force_enable_neg OBJECT EXCLUDE_FROM_ALL
    "${PROJECT_SOURCE_DIR}/tests/test_cxx_coro_b05_force_enable_neg.cc"
)
target_link_libraries(sluice_cxx_coro_b05_force_enable_neg PRIVATE Sluice::cxx_coro)
set_target_properties(sluice_cxx_coro_b05_force_enable_neg PROPERTIES
    CXX_STANDARD 20
    CXX_STANDARD_REQUIRED ON
    CXX_EXTENSIONS OFF
)
target_compile_options(sluice_cxx_coro_b05_force_enable_neg PRIVATE ${SLUICE_CXX_NOEXCEPT_COMPILE_OPTIONS})
target_compile_definitions(sluice_cxx_coro_b05_force_enable_neg PRIVATE SLUICE_CXX_HAS_LOCKFREE_WAKE_NOTIFY=1)
add_test(
    NAME test_cxx_coro_b05_force_enable_guard
    COMMAND "${CMAKE_COMMAND}"
            "-DBUILD_DIR=${CMAKE_BINARY_DIR}"
            "-DTARGET_NAME=sluice_cxx_coro_b05_force_enable_neg"
            "-DCONFIG=$<CONFIG>"
            "-DEXPECTED_SUBSTR=Do not predefine SLUICE_CXX_HAS_LOCKFREE_WAKE_NOTIFY"
            -P "${PROJECT_SOURCE_DIR}/tests/scripts/run_neg_compile.cmake"
)

add_library(sluice_cxx_coro_throw_in_task_neg OBJECT EXCLUDE_FROM_ALL
    "${PROJECT_SOURCE_DIR}/tests/test_cxx_coro_throw_in_task_neg.cc"
)
target_link_libraries(sluice_cxx_coro_throw_in_task_neg PRIVATE Sluice::cxx_coro)
set_target_properties(sluice_cxx_coro_throw_in_task_neg PROPERTIES
    CXX_STANDARD 20
    CXX_STANDARD_REQUIRED ON
    CXX_EXTENSIONS OFF
)
target_compile_options(sluice_cxx_coro_throw_in_task_neg PRIVATE
    ${SLUICE_TEST_COMPILE_OPTIONS}
    $<$<CXX_COMPILER_ID:GNU>:-fconcepts-diagnostics-depth=2>
)
add_test(
    NAME test_cxx_coro_throw_in_task_guard
    COMMAND "${CMAKE_COMMAND}"
            "-DBUILD_DIR=${CMAKE_BINARY_DIR}"
            "-DTARGET_NAME=sluice_cxx_coro_throw_in_task_neg"
            "-DCONFIG=$<CONFIG>"
            "-DEXPECTED_SUBSTR=await_transform"
            -P "${PROJECT_SOURCE_DIR}/tests/scripts/run_neg_compile.cmake"
)

add_library(sluice_cxx_coro_forbid_heap_neg OBJECT EXCLUDE_FROM_ALL
    "${PROJECT_SOURCE_DIR}/tests/test_cxx_coro_forbid_heap_neg.cc"
)
target_link_libraries(sluice_cxx_coro_forbid_heap_neg PRIVATE Sluice::cxx_coro)
set_target_properties(sluice_cxx_coro_forbid_heap_neg PROPERTIES
    CXX_STANDARD 20
    CXX_STANDARD_REQUIRED ON
    CXX_EXTENSIONS OFF
)
target_compile_options(sluice_cxx_coro_forbid_heap_neg PRIVATE ${SLUICE_CXX_NOEXCEPT_COMPILE_OPTIONS})
target_compile_definitions(sluice_cxx_coro_forbid_heap_neg PRIVATE SLUICE_CXX_FORBID_HEAP_ALLOC=1)
add_test(
    NAME test_cxx_coro_forbid_heap_guard
    COMMAND "${CMAKE_COMMAND}"
            "-DBUILD_DIR=${CMAKE_BINARY_DIR}"
            "-DTARGET_NAME=sluice_cxx_coro_forbid_heap_neg"
            "-DCONFIG=$<CONFIG>"
            "-DEXPECTED_SUBSTR=Default heap allocation"
            -P "${PROJECT_SOURCE_DIR}/tests/scripts/run_neg_compile.cmake"
)

# P3-02: ThrowingTask forbid-heap negative & positive control (exceptions enabled + FORBID_HEAP_ALLOC=1)
add_library(sluice_cxx_coro_forbid_heap_throwing_neg OBJECT EXCLUDE_FROM_ALL
    "${PROJECT_SOURCE_DIR}/tests/test_cxx_coro_forbid_heap_throwing_neg.cc"
)
target_link_libraries(sluice_cxx_coro_forbid_heap_throwing_neg PRIVATE Sluice::cxx_coro)
set_target_properties(sluice_cxx_coro_forbid_heap_throwing_neg PROPERTIES
    CXX_STANDARD 20
    CXX_STANDARD_REQUIRED ON
    CXX_EXTENSIONS OFF
)
target_compile_options(sluice_cxx_coro_forbid_heap_throwing_neg PRIVATE ${SLUICE_TEST_COMPILE_OPTIONS})
target_compile_definitions(sluice_cxx_coro_forbid_heap_throwing_neg PRIVATE SLUICE_CXX_FORBID_HEAP_ALLOC=1)
add_test(
    NAME test_cxx_coro_forbid_heap_throwing_guard
    COMMAND "${CMAKE_COMMAND}"
            "-DBUILD_DIR=${CMAKE_BINARY_DIR}"
            "-DTARGET_NAME=sluice_cxx_coro_forbid_heap_throwing_neg"
            "-DCONFIG=$<CONFIG>"
            "-DEXPECTED_SUBSTR=Default heap allocation for sluice::cxx::coro::ThrowingTask"
            -P "${PROJECT_SOURCE_DIR}/tests/scripts/run_neg_compile.cmake"
)

add_executable(test_cxx_coro_forbid_heap_throwing_pos
    "${PROJECT_SOURCE_DIR}/tests/test_cxx_coro_forbid_heap_throwing_pos.cc"
)
target_link_libraries(test_cxx_coro_forbid_heap_throwing_pos PRIVATE Sluice::cxx_coro)
set_target_properties(test_cxx_coro_forbid_heap_throwing_pos PROPERTIES
    CXX_STANDARD 20
    CXX_STANDARD_REQUIRED ON
    CXX_EXTENSIONS OFF
)
target_compile_options(test_cxx_coro_forbid_heap_throwing_pos PRIVATE ${SLUICE_TEST_COMPILE_OPTIONS})
target_compile_definitions(test_cxx_coro_forbid_heap_throwing_pos PRIVATE SLUICE_CXX_FORBID_HEAP_ALLOC=1)
sluice_apply_coro_ubsan_workaround(test_cxx_coro_forbid_heap_throwing_pos)
add_test(NAME test_cxx_coro_forbid_heap_throwing_pos COMMAND test_cxx_coro_forbid_heap_throwing_pos)

# P1-B2: Reject by-value Arena and Arena&& in std::coroutine_traits (even when heap is enabled)
add_library(sluice_cxx_coro_arena_by_value_neg OBJECT EXCLUDE_FROM_ALL
    "${PROJECT_SOURCE_DIR}/tests/test_cxx_coro_arena_by_value_neg.cc"
)
target_link_libraries(sluice_cxx_coro_arena_by_value_neg PRIVATE Sluice::cxx_coro)
set_target_properties(sluice_cxx_coro_arena_by_value_neg PROPERTIES
    CXX_STANDARD 20
    CXX_STANDARD_REQUIRED ON
    CXX_EXTENSIONS OFF
)
target_compile_options(sluice_cxx_coro_arena_by_value_neg PRIVATE ${SLUICE_CXX_NOEXCEPT_COMPILE_OPTIONS})
add_test(
    NAME test_cxx_coro_arena_by_value_guard
    COMMAND "${CMAKE_COMMAND}"
            "-DBUILD_DIR=${CMAKE_BINARY_DIR}"
            "-DTARGET_NAME=sluice_cxx_coro_arena_by_value_neg"
            "-DCONFIG=$<CONFIG>"
            "-DEXPECTED_SUBSTR=non-const lvalue reference"
            -P "${PROJECT_SOURCE_DIR}/tests/scripts/run_neg_compile.cmake"
)

add_library(sluice_cxx_coro_arena_rvalue_neg OBJECT EXCLUDE_FROM_ALL
    "${PROJECT_SOURCE_DIR}/tests/test_cxx_coro_arena_rvalue_neg.cc"
)
target_link_libraries(sluice_cxx_coro_arena_rvalue_neg PRIVATE Sluice::cxx_coro)
set_target_properties(sluice_cxx_coro_arena_rvalue_neg PROPERTIES
    CXX_STANDARD 20
    CXX_STANDARD_REQUIRED ON
    CXX_EXTENSIONS OFF
)
target_compile_options(sluice_cxx_coro_arena_rvalue_neg PRIVATE ${SLUICE_CXX_NOEXCEPT_COMPILE_OPTIONS})
add_test(
    NAME test_cxx_coro_arena_rvalue_guard
    COMMAND "${CMAKE_COMMAND}"
            "-DBUILD_DIR=${CMAKE_BINARY_DIR}"
            "-DTARGET_NAME=sluice_cxx_coro_arena_rvalue_neg"
            "-DCONFIG=$<CONFIG>"
            "-DEXPECTED_SUBSTR=non-const lvalue reference"
            -P "${PROJECT_SOURCE_DIR}/tests/scripts/run_neg_compile.cmake"
)

add_executable(test_cq_dispatcher_sharded
    "${PROJECT_SOURCE_DIR}/tests/test_cq_dispatcher_sharded.cc"
)
target_link_libraries(test_cq_dispatcher_sharded PRIVATE Sluice::cxx_coro Sluice::execution Threads::Threads)
set_target_properties(test_cq_dispatcher_sharded PROPERTIES
    CXX_STANDARD 20
    CXX_STANDARD_REQUIRED ON
    CXX_EXTENSIONS OFF
)
target_compile_options(test_cq_dispatcher_sharded PRIVATE
    ${SLUICE_TEST_COMPILE_OPTIONS}
    $<$<BOOL:${MSVC}>:/WX>
)
sluice_apply_coro_ubsan_workaround(test_cq_dispatcher_sharded)
add_test(NAME test_cq_dispatcher_sharded COMMAND test_cq_dispatcher_sharded)
set_tests_properties(test_cq_dispatcher_sharded PROPERTIES TIMEOUT 90)

add_executable(test_cq_dispatcher_sharded_noexcept
    "${PROJECT_SOURCE_DIR}/tests/test_cq_dispatcher_sharded.cc"
)
target_link_libraries(test_cq_dispatcher_sharded_noexcept PRIVATE Sluice::cxx_coro Sluice::execution Threads::Threads)
set_target_properties(test_cq_dispatcher_sharded_noexcept PROPERTIES
    CXX_STANDARD 20
    CXX_STANDARD_REQUIRED ON
    CXX_EXTENSIONS OFF
)
target_compile_options(test_cq_dispatcher_sharded_noexcept PRIVATE
    ${SLUICE_CXX_NOEXCEPT_COMPILE_OPTIONS}
    $<$<BOOL:${MSVC}>:/WX>
)
sluice_apply_coro_ubsan_workaround(test_cq_dispatcher_sharded_noexcept)
add_test(NAME test_cq_dispatcher_sharded_noexcept COMMAND test_cq_dispatcher_sharded_noexcept)
set_tests_properties(test_cq_dispatcher_sharded_noexcept PROPERTIES TIMEOUT 90)

