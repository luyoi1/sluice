# Included from root CMakeLists.txt so executables remain in ${PROJECT_BINARY_DIR}
# (preserving Ninja Multi-Config <Config>/<exe> and CI paths).

include("${PROJECT_SOURCE_DIR}/tests/cmake/abi_c99.cmake")
include("${PROJECT_SOURCE_DIR}/tests/cmake/core_runtime.cmake")
include("${PROJECT_SOURCE_DIR}/tests/cmake/cxx_headers.cmake")
include("${PROJECT_SOURCE_DIR}/tests/cmake/cxx_coro.cmake")
include("${PROJECT_SOURCE_DIR}/tests/cmake/execution.cmake")
include("${PROJECT_SOURCE_DIR}/tests/cmake/asio.cmake")
include("${PROJECT_SOURCE_DIR}/tests/cmake/fuzz.cmake")
include("${PROJECT_SOURCE_DIR}/tests/cmake/usdt.cmake")

# Deterministic malloc OOM fault-injection sweep across all core std::nothrow sites
add_executable(test_v013_oom_fault_injection
    "${PROJECT_SOURCE_DIR}/tests/test_v013_oom_fault_injection.cc"
    "${PROJECT_SOURCE_DIR}/tests/test_v02_alloc_interpose.cc"
)
target_link_libraries(test_v013_oom_fault_injection PRIVATE sluice Threads::Threads ${CMAKE_DL_LIBS})
set_target_properties(test_v013_oom_fault_injection PROPERTIES
    CXX_STANDARD 17
    CXX_STANDARD_REQUIRED ON
    CXX_EXTENSIONS OFF
    ENABLE_EXPORTS ON
)
target_compile_options(test_v013_oom_fault_injection PRIVATE
    ${SLUICE_TEST_COMPILE_OPTIONS}
    $<$<BOOL:${MSVC}>:/WX>
    $<$<NOT:$<BOOL:${MSVC}>>:-fno-builtin-malloc;-fno-builtin-calloc;-fno-builtin-realloc>
)
add_test(NAME test_v013_oom_fault_injection COMMAND test_v013_oom_fault_injection)
set_tests_properties(test_v013_oom_fault_injection PROPERTIES TIMEOUT 90)
