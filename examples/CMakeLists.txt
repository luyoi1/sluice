# Included from root CMakeLists.txt so executables remain in ${PROJECT_BINARY_DIR}
# (preserving Ninja Multi-Config <Config>/<exe> and test_install_package.sh probes).

add_executable(example_c99_gate_lane_committer "${PROJECT_SOURCE_DIR}/examples/c99_gate_lane_committer.c")
target_link_libraries(example_c99_gate_lane_committer PRIVATE sluice)
set_target_properties(example_c99_gate_lane_committer PROPERTIES
    C_STANDARD 99
    C_STANDARD_REQUIRED ON
    C_EXTENSIONS OFF
)
_sluice_apply_c99_ubsan_linker(example_c99_gate_lane_committer)
target_compile_options(example_c99_gate_lane_committer PRIVATE ${SLUICE_TEST_COMPILE_OPTIONS})
add_test(NAME example_c99_gate_lane_committer COMMAND example_c99_gate_lane_committer)

add_executable(example_cpp_raii_pipeline "${PROJECT_SOURCE_DIR}/examples/cpp_raii_pipeline.cc")
target_link_libraries(example_cpp_raii_pipeline PRIVATE sluice Threads::Threads)
set_target_properties(example_cpp_raii_pipeline PROPERTIES
    CXX_STANDARD 17
    CXX_STANDARD_REQUIRED ON
    CXX_EXTENSIONS OFF
)
target_compile_options(example_cpp_raii_pipeline PRIVATE ${SLUICE_TEST_COMPILE_OPTIONS})
add_test(NAME example_cpp_raii_pipeline COMMAND example_cpp_raii_pipeline)

add_executable(example_cxx_sync_pipeline "${PROJECT_SOURCE_DIR}/examples/cxx_sync_pipeline.cc")
target_link_libraries(example_cxx_sync_pipeline PRIVATE Sluice::cxx Threads::Threads)
set_target_properties(example_cxx_sync_pipeline PROPERTIES
    CXX_STANDARD 17
    CXX_STANDARD_REQUIRED ON
    CXX_EXTENSIONS OFF
)
target_compile_options(example_cxx_sync_pipeline PRIVATE
    ${SLUICE_TEST_COMPILE_OPTIONS}
    $<$<BOOL:${MSVC}>:/WX>
)
add_test(NAME example_cxx_sync_pipeline COMMAND example_cxx_sync_pipeline)

add_executable(example_cxx_zero_alloc_cq "${PROJECT_SOURCE_DIR}/examples/cxx_zero_alloc_cq.cc")
target_link_libraries(example_cxx_zero_alloc_cq PRIVATE Sluice::cxx Threads::Threads)
set_target_properties(example_cxx_zero_alloc_cq PROPERTIES
    CXX_STANDARD 20
    CXX_STANDARD_REQUIRED ON
    CXX_EXTENSIONS OFF
)
target_compile_options(example_cxx_zero_alloc_cq PRIVATE ${SLUICE_CXX_NOEXCEPT_COMPILE_OPTIONS})
target_compile_definitions(example_cxx_zero_alloc_cq PRIVATE SLUICE_CXX_FORBID_HEAP_ALLOC=1)
add_test(NAME example_cxx_zero_alloc_cq COMMAND example_cxx_zero_alloc_cq)

add_executable(example_c99_host_backpressure_cq "${PROJECT_SOURCE_DIR}/examples/c99_host_backpressure_cq.c")
target_link_libraries(example_c99_host_backpressure_cq PRIVATE Sluice::c Threads::Threads)
set_target_properties(example_c99_host_backpressure_cq PROPERTIES
    C_STANDARD 99
    C_STANDARD_REQUIRED ON
    C_EXTENSIONS OFF
)
_sluice_apply_c99_ubsan_linker(example_c99_host_backpressure_cq)
target_compile_options(example_c99_host_backpressure_cq PRIVATE
    ${SLUICE_TEST_COMPILE_OPTIONS}
    $<$<BOOL:${MSVC}>:/WX>
)
add_test(NAME example_c99_host_backpressure_cq COMMAND example_c99_host_backpressure_cq)

add_executable(example_cxx_host_token_lane_pool "${PROJECT_SOURCE_DIR}/examples/cxx_host_token_lane_pool.cc")
target_link_libraries(example_cxx_host_token_lane_pool PRIVATE Sluice::cxx Threads::Threads)
set_target_properties(example_cxx_host_token_lane_pool PROPERTIES
    CXX_STANDARD 20
    CXX_STANDARD_REQUIRED ON
    CXX_EXTENSIONS OFF
)
target_compile_options(example_cxx_host_token_lane_pool PRIVATE
    ${SLUICE_CXX_NOEXCEPT_COMPILE_OPTIONS}
    $<$<BOOL:${MSVC}>:/WX>
)
target_compile_definitions(example_cxx_host_token_lane_pool PRIVATE SLUICE_CXX_FORBID_HEAP_ALLOC=1)
add_test(NAME example_cxx_host_token_lane_pool COMMAND example_cxx_host_token_lane_pool)

add_executable(example_cxx20_coro_pipeline "${PROJECT_SOURCE_DIR}/examples/cxx20_coro_pipeline.cc")
target_link_libraries(example_cxx20_coro_pipeline PRIVATE Sluice::cxx_coro Threads::Threads)
set_target_properties(example_cxx20_coro_pipeline PROPERTIES
    CXX_STANDARD 20
    CXX_STANDARD_REQUIRED ON
    CXX_EXTENSIONS OFF
)
target_compile_options(example_cxx20_coro_pipeline PRIVATE
    ${SLUICE_CXX_NOEXCEPT_COMPILE_OPTIONS}
    $<$<BOOL:${MSVC}>:/WX>
)
target_compile_definitions(example_cxx20_coro_pipeline PRIVATE SLUICE_CXX_FORBID_HEAP_ALLOC=1)
sluice_apply_coro_ubsan_workaround(example_cxx20_coro_pipeline)
add_test(NAME example_cxx20_coro_pipeline COMMAND example_cxx20_coro_pipeline)

add_executable(example_cxx_streaming_committer_resize "${PROJECT_SOURCE_DIR}/examples/cxx_streaming_committer_resize.cc")
target_link_libraries(example_cxx_streaming_committer_resize PRIVATE Sluice::cxx_coro Threads::Threads)
set_target_properties(example_cxx_streaming_committer_resize PROPERTIES
    CXX_STANDARD 20
    CXX_STANDARD_REQUIRED ON
    CXX_EXTENSIONS OFF
)
target_compile_options(example_cxx_streaming_committer_resize PRIVATE
    ${SLUICE_TEST_COMPILE_OPTIONS}
    $<$<BOOL:${MSVC}>:/WX>
)
sluice_apply_coro_ubsan_workaround(example_cxx_streaming_committer_resize)
add_test(NAME example_cxx_streaming_committer_resize COMMAND example_cxx_streaming_committer_resize)

add_executable(example_trace_chrome_json_export "${PROJECT_SOURCE_DIR}/examples/trace_chrome_json_export.cc")
target_link_libraries(example_trace_chrome_json_export PRIVATE Sluice::c)
set_target_properties(example_trace_chrome_json_export PROPERTIES
    CXX_STANDARD 17
    CXX_STANDARD_REQUIRED ON
    CXX_EXTENSIONS OFF
)
target_compile_options(example_trace_chrome_json_export PRIVATE
    ${SLUICE_TEST_COMPILE_OPTIONS}
    $<$<BOOL:${MSVC}>:/WX>
)
add_test(NAME example_trace_chrome_json_export COMMAND example_trace_chrome_json_export)

add_executable(example_cxx17_raii_manual_pull_scope "${PROJECT_SOURCE_DIR}/examples/cxx17_raii_manual_pull_scope.cc")
target_link_libraries(example_cxx17_raii_manual_pull_scope PRIVATE Sluice::cxx Threads::Threads)
set_target_properties(example_cxx17_raii_manual_pull_scope PROPERTIES
    CXX_STANDARD 17
    CXX_STANDARD_REQUIRED ON
    CXX_EXTENSIONS OFF
)
target_compile_options(example_cxx17_raii_manual_pull_scope PRIVATE
    ${SLUICE_CXX_NOEXCEPT_COMPILE_OPTIONS}
    $<$<BOOL:${MSVC}>:/WX>
)
target_compile_definitions(example_cxx17_raii_manual_pull_scope PRIVATE SLUICE_CXX_FORBID_HEAP_ALLOC=1)
add_test(NAME example_cxx17_raii_manual_pull_scope COMMAND example_cxx17_raii_manual_pull_scope)

add_executable(example_pipeline_backpressure_trace_demo "${PROJECT_SOURCE_DIR}/examples/pipeline_backpressure_trace_demo.cc")
target_link_libraries(example_pipeline_backpressure_trace_demo PRIVATE Sluice::cxx Threads::Threads)
set_target_properties(example_pipeline_backpressure_trace_demo PROPERTIES
    CXX_STANDARD 17
    CXX_STANDARD_REQUIRED ON
    CXX_EXTENSIONS OFF
)
target_compile_options(example_pipeline_backpressure_trace_demo PRIVATE
    ${SLUICE_TEST_COMPILE_OPTIONS}
    $<$<BOOL:${MSVC}>:/WX>
)
add_test(NAME example_pipeline_backpressure_trace_demo COMMAND example_pipeline_backpressure_trace_demo)

add_executable(example_demo_before_after_cpp "${PROJECT_SOURCE_DIR}/examples/demo_before_after_cpp.cc")
target_link_libraries(example_demo_before_after_cpp PRIVATE Sluice::cxx Threads::Threads)
set_target_properties(example_demo_before_after_cpp PROPERTIES
    CXX_STANDARD 17
    CXX_STANDARD_REQUIRED ON
    CXX_EXTENSIONS OFF
)
target_compile_options(example_demo_before_after_cpp PRIVATE
    ${SLUICE_CXX_NOEXCEPT_COMPILE_OPTIONS}
    $<$<BOOL:${MSVC}>:/WX>
)
add_test(NAME example_demo_before_after_cpp COMMAND example_demo_before_after_cpp)

add_executable(example_flagship_streaming_pipeline "${PROJECT_SOURCE_DIR}/examples/flagship_streaming_pipeline.cc")
target_link_libraries(example_flagship_streaming_pipeline PRIVATE Sluice::cxx_coro Threads::Threads)
if(TARGET Sluice::telemetry)
    target_link_libraries(example_flagship_streaming_pipeline PRIVATE Sluice::telemetry)
    target_compile_definitions(example_flagship_streaming_pipeline PRIVATE SLUICE_HAS_TELEMETRY=1)
endif()
set_target_properties(example_flagship_streaming_pipeline PROPERTIES
    CXX_STANDARD 20
    CXX_STANDARD_REQUIRED ON
    CXX_EXTENSIONS OFF
)
target_compile_options(example_flagship_streaming_pipeline PRIVATE
    ${SLUICE_CXX_NOEXCEPT_COMPILE_OPTIONS}
    $<$<BOOL:${MSVC}>:/WX>
)
sluice_apply_coro_ubsan_workaround(example_flagship_streaming_pipeline)
add_test(NAME example_flagship_streaming_pipeline COMMAND example_flagship_streaming_pipeline)

find_package(Python3 COMPONENTS Interpreter QUIET)
if(Python3_Interpreter_FOUND)
    add_test(
        NAME test_v082_trace_pipeline_e2e
        COMMAND "${Python3_EXECUTABLE}"
            "${PROJECT_SOURCE_DIR}/tests/scripts/test_trace_pipeline_e2e.py"
            --demo-bin "$<TARGET_FILE:example_pipeline_backpressure_trace_demo>"
            --compat-bin "$<TARGET_FILE:example_trace_chrome_json_export>"
            --analyzer "${PROJECT_SOURCE_DIR}/tools/sluice_trace_analyze.py"
            --flagship-bin "$<TARGET_FILE:example_flagship_streaming_pipeline>"
            --pftrace-cli "${PROJECT_SOURCE_DIR}/modules/telemetry/tests/test_pftrace_cli.py"
    )
    set_tests_properties(test_v082_trace_pipeline_e2e PROPERTIES TIMEOUT 60 RUN_SERIAL TRUE)
endif()

if(SLUICE_BUILD_ASIO_TESTS)
    add_executable(example_asio_coro_pipeline "${PROJECT_SOURCE_DIR}/examples/asio_coro_pipeline.cc")
    target_link_libraries(example_asio_coro_pipeline PRIVATE sluice ${_sluice_asio_link_target} Threads::Threads)
    set_target_properties(example_asio_coro_pipeline PROPERTIES
        CXX_STANDARD 20
        CXX_STANDARD_REQUIRED ON
        CXX_EXTENSIONS OFF
    )
    target_compile_options(example_asio_coro_pipeline PRIVATE ${SLUICE_TEST_COMPILE_OPTIONS})
    sluice_apply_coro_ubsan_workaround(example_asio_coro_pipeline)
    add_test(NAME example_asio_coro_pipeline COMMAND example_asio_coro_pipeline)
endif()

if(TARGET Sluice::net AND TARGET Sluice::micro AND TARGET Sluice::coro_ext AND TARGET Sluice::telemetry AND TARGET Sluice::control)
    add_executable(example_fullstack_edge_gateway "${PROJECT_SOURCE_DIR}/examples/fullstack_edge_gateway_demo.cc")
    target_link_libraries(example_fullstack_edge_gateway PRIVATE
        Sluice::net Sluice::micro Sluice::coro_ext Sluice::telemetry Sluice::control Threads::Threads)
    set_target_properties(example_fullstack_edge_gateway PROPERTIES
        CXX_STANDARD 20 CXX_STANDARD_REQUIRED ON CXX_EXTENSIONS OFF)
    target_compile_options(example_fullstack_edge_gateway PRIVATE
        ${SLUICE_CXX_NOEXCEPT_COMPILE_OPTIONS} $<$<BOOL:${MSVC}>:/WX>)
    sluice_apply_coro_ubsan_workaround(example_fullstack_edge_gateway)
    add_test(NAME example_fullstack_edge_gateway COMMAND example_fullstack_edge_gateway)
    set_tests_properties(example_fullstack_edge_gateway PROPERTIES LABELS "mod_fullstack" TIMEOUT 30)
    if(WIN32 AND SLUICE_BUILD_SHARED AND CMAKE_VERSION VERSION_GREATER_EQUAL "3.22")
        set(_fs_dll_mods "")
        foreach(_fs_dep sluice sluice_micro sluice_net)
            if(TARGET ${_fs_dep})
                list(APPEND _fs_dll_mods "PATH=path_list_prepend:$<TARGET_FILE_DIR:${_fs_dep}>")
            endif()
        endforeach()
        if(_fs_dll_mods)
            set_tests_properties(example_fullstack_edge_gateway PROPERTIES
                ENVIRONMENT_MODIFICATION "${_fs_dll_mods}"
            )
        endif()
    endif()
endif()

if(TARGET Sluice::ipc AND TARGET Sluice::control AND TARGET Sluice::telemetry)
    add_executable(example_ai_streaming_gateway "${PROJECT_SOURCE_DIR}/examples/ai_streaming_gateway_demo.cc")
    target_link_libraries(example_ai_streaming_gateway PRIVATE
        Sluice::ipc Sluice::control Sluice::telemetry Threads::Threads)
    set_target_properties(example_ai_streaming_gateway PROPERTIES
        CXX_STANDARD 17 CXX_STANDARD_REQUIRED ON CXX_EXTENSIONS OFF)
    target_compile_options(example_ai_streaming_gateway PRIVATE
        ${SLUICE_CXX_NOEXCEPT_COMPILE_OPTIONS} $<$<BOOL:${MSVC}>:/WX>)
    add_test(NAME example_ai_streaming_gateway COMMAND example_ai_streaming_gateway)
    set_tests_properties(example_ai_streaming_gateway PROPERTIES LABELS "mod_ipc;mod_ai_gateway" TIMEOUT 30)
    if(WIN32 AND SLUICE_BUILD_SHARED AND CMAKE_VERSION VERSION_GREATER_EQUAL "3.22")
        set(_ai_dll_mods "")
        foreach(_ai_dep sluice sluice_ipc)
            if(TARGET ${_ai_dep})
                list(APPEND _ai_dll_mods "PATH=path_list_prepend:$<TARGET_FILE_DIR:${_ai_dep}>")
            endif()
        endforeach()
        if(_ai_dll_mods)
            set_tests_properties(example_ai_streaming_gateway PROPERTIES
                ENVIRONMENT_MODIFICATION "${_ai_dll_mods}"
            )
        endif()
    endif()
endif()

