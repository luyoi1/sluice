cmake_minimum_required(VERSION 3.20)
project(sluice VERSION 0.3.0 LANGUAGES C CXX)

option(SLUICE_BUILD_SHARED "Build libsluice as a shared library" ON)
option(SLUICE_BUILD_TESTS "Build Sluice unit and ABI tests" ON)
option(SLUICE_BUILD_ASIO_TESTS "Build Standalone Asio integration smoke tests" OFF)
option(SLUICE_BUILD_EXAMPLES "Build Sluice example programs" OFF)
option(SLUICE_BUILD_BENCHMARKS "Build Sluice synthetic benchmarks" OFF)
option(SLUICE_ENABLE_TEST_HOOKS "Enable test-only fault injection hooks" OFF)
option(SLUICE_ENABLE_ASSERTS "Keep runtime assert() enabled (-UNDEBUG) in optimized/sanitizer builds" OFF)

if(SLUICE_ENABLE_ASSERTS OR CMAKE_CXX_FLAGS MATCHES "fsanitize=address" OR CMAKE_C_FLAGS MATCHES "fsanitize=address")
    if(MSVC)
        add_compile_options(/UNDEBUG)
    else()
        add_compile_options(-UNDEBUG)
    endif()
endif()

find_package(Threads REQUIRED)

set(SLUICE_CORE_SOURCES
    src/core/platform_thread.cc
    src/core/cgroup_topology.cc
    src/core/fork_guard.cc
    src/core/worker_slot.cc
    src/core/priority_pool.cc
    src/core/completion_queue.cc
    src/core/op_state.cc
    src/core/timer_heap.cc
    src/core/byte_gate.cc
    src/core/resource_lane.cc
    src/core/ordered_committer.cc
    src/core/group_core.cc
    src/capi/sluice_c_api.cc
)

set(_sluice_c99_use_cxx_linker OFF)
if(SLUICE_BUILD_SHARED)
    add_library(sluice SHARED ${SLUICE_CORE_SOURCES})
    target_compile_definitions(sluice PRIVATE SLC_BUILDING_DLL=1 SLUICE_BUILDING_DLL=1)
    set_target_properties(sluice PROPERTIES
        VERSION ${PROJECT_VERSION}
        SOVERSION 0
    )
    if(UNIX AND NOT APPLE)
        target_link_options(sluice PRIVATE
            "-Wl,--version-script=${CMAKE_CURRENT_SOURCE_DIR}/cmake/sluice.lds"
            "-Wl,-z,nodelete"
        )
        # Sanitizer runtimes (e.g. Clang ASan/UBSan/TSan static runtimes) are linked into
        # the final executable rather than shared libraries unless -shared-libasan is used,
        # so skip -Wl,--no-undefined when any -fsanitize= instrumentation is active.
        set(_sluice_san_flags "${CMAKE_C_FLAGS} ${CMAKE_CXX_FLAGS} ${CMAKE_SHARED_LINKER_FLAGS}")
        if(CMAKE_BUILD_TYPE)
            string(TOUPPER "${CMAKE_BUILD_TYPE}" _sluice_bt_upper)
            string(APPEND _sluice_san_flags
                " ${CMAKE_C_FLAGS_${_sluice_bt_upper}} ${CMAKE_CXX_FLAGS_${_sluice_bt_upper}} ${CMAKE_SHARED_LINKER_FLAGS_${_sluice_bt_upper}}")
        endif()
        if(NOT _sluice_san_flags MATCHES "(^|[ \t;])-fsanitize=")
            target_link_options(sluice PRIVATE "-Wl,--no-undefined")
        elseif(CMAKE_CXX_COMPILER_ID MATCHES "Clang" AND
               _sluice_san_flags MATCHES "(^|[ \t;])-fsanitize=[^ \t;]*(undefined|function)")
            # libsluice.so is C++, so Clang UBSan emits C++ handler calls (e.g.
            # __ubsan_handle_function_type_mismatch_v1_abort) defined in
            # libclang_rt.{asan,ubsan_standalone}_cxx.a, which only clang++ links.
            # Pure-C99 targets still compile strictly as -std=c99 -Werror.
            set(_sluice_c99_use_cxx_linker ON)
        endif()
        set_target_properties(sluice PROPERTIES
            LINK_DEPENDS "${CMAKE_CURRENT_SOURCE_DIR}/cmake/sluice.lds"
        )
    elseif(APPLE)
        set(SLUICE_WHITELIST_FILE "${CMAKE_CURRENT_SOURCE_DIR}/cmake/exports_whitelist.txt")
        set(SLUICE_MACOS_EXP "${CMAKE_CURRENT_BINARY_DIR}/sluice_macos.exp")
        set_property(DIRECTORY APPEND PROPERTY CMAKE_CONFIGURE_DEPENDS "${SLUICE_WHITELIST_FILE}")
        file(STRINGS "${SLUICE_WHITELIST_FILE}" SLUICE_WL_LINES)
        set(SLUICE_EXP_CONTENT "")
        foreach(_line IN LISTS SLUICE_WL_LINES)
            string(STRIP "${_line}" _trimmed)
            if(NOT _trimmed STREQUAL "")
                string(REGEX REPLACE "[ \t]+.*$" "" _sym "${_trimmed}")
                string(APPEND SLUICE_EXP_CONTENT "_${_sym}\n")
            endif()
        endforeach()
        file(WRITE "${SLUICE_MACOS_EXP}" "${SLUICE_EXP_CONTENT}")

        target_link_options(sluice PRIVATE
            "-Wl,-exported_symbols_list,${SLUICE_MACOS_EXP}"
            "-Wl,-undefined,error"
        )
        if(SLUICE_ENABLE_TEST_HOOKS)
            target_link_options(sluice PRIVATE
                "-Wl,-U,_sluice_test_monotonic_now_ms"
                "-Wl,-U,_sluice_test_monotonic_now_ns"
                "-Wl,-U,_sluice_test_should_fail_thread_start"
                "-Wl,-U,_sluice_test_on_quiesce_wait_enter"
                "-Wl,-U,_sluice_test_on_gate_release_drained"
                "-Wl,-U,_sluice_test_on_drain_before_op_check"
                "-Wl,-U,_sluice_test_on_drain_op_granted"
                "-Wl,-U,_sluice_test_on_group_cancel_pass1_step"
                "-Wl,-U,_sluice_test_on_group_cancel_watermark_published"
                "-Wl,-U,_sluice_test_on_cq_push_mid"
                "-Wl,-U,_sluice_test_on_cq_before_push_stub"
                "-Wl,-U,_sluice_test_on_timer_before_target_fire"
                "-Wl,-U,_sluice_test_on_timer_cancel_sync_wait"
                "-Wl,-U,_sluice_test_on_timer_upsert"
                "-Wl,-U,_sluice_test_on_op_unlinked_before_cq_enqueue"
                "-Wl,-U,_sluice_test_on_committer_before_post"
                "-Wl,-U,_sluice_test_on_committer_wait_enter"
                "-Wl,-U,_sluice_test_on_group_destroy_wait_enter"
                "-Wl,-U,_sluice_test_should_fail_registry_grow"
                "-Wl,-U,_sluice_test_on_cancel_after_pin"
            )
        endif()
        set_target_properties(sluice PROPERTIES
            MACHO_COMPATIBILITY_VERSION 1.0.0
            MACHO_CURRENT_VERSION 1.3.0
            INSTALL_NAME_DIR "@rpath"
            LINK_DEPENDS "${SLUICE_MACOS_EXP}"
        )
    elseif(WIN32)
        target_sources(sluice PRIVATE "${CMAKE_CURRENT_SOURCE_DIR}/cmake/sluice.def")
        set_target_properties(sluice PROPERTIES
            LINK_DEPENDS "${CMAKE_CURRENT_SOURCE_DIR}/cmake/sluice.def"
        )
    endif()
else()
    add_library(sluice STATIC ${SLUICE_CORE_SOURCES})
    target_compile_definitions(sluice PUBLIC SLC_STATIC=1 SLUICE_STATIC=1)
endif()

add_library(Sluice::sluice ALIAS sluice)

target_include_directories(sluice
    PUBLIC
        $<BUILD_INTERFACE:${CMAKE_CURRENT_SOURCE_DIR}/include>
        $<INSTALL_INTERFACE:include>
    PRIVATE
        ${CMAKE_CURRENT_SOURCE_DIR}/src
)

target_compile_features(sluice PRIVATE cxx_std_17)
set_target_properties(sluice PROPERTIES
    CXX_STANDARD 17
    CXX_STANDARD_REQUIRED ON
    CXX_EXTENSIONS OFF
    C_VISIBILITY_PRESET hidden
    CXX_VISIBILITY_PRESET hidden
    VISIBILITY_INLINES_HIDDEN ON
    POSITION_INDEPENDENT_CODE ON
)

if(MSVC)
    target_compile_options(sluice PRIVATE
        /W4 /wd4324
        $<$<COMPILE_LANGUAGE:CXX>:/EHs-c->
        $<$<COMPILE_LANGUAGE:CXX>:/GR->
    )
    target_compile_definitions(sluice PRIVATE
        _CRT_SECURE_NO_WARNINGS
        WIN32_LEAN_AND_MEAN
        NOMINMAX
        $<$<COMPILE_LANGUAGE:CXX>:_HAS_EXCEPTIONS=0>
    )
    set(SLUICE_TEST_COMPILE_OPTIONS
        /W4 /wd4324
        $<$<COMPILE_LANGUAGE:CXX>:/EHsc>
        /D_CRT_SECURE_NO_WARNINGS
    )
else()
    target_compile_options(sluice PRIVATE
        -Wall -Wextra -Wpedantic -Werror
        $<$<COMPILE_LANGUAGE:CXX>:-fno-rtti -fno-exceptions>
    )
    if(WIN32)
        target_compile_definitions(sluice PRIVATE
            WIN32_LEAN_AND_MEAN
            NOMINMAX
        )
    endif()
    set(SLUICE_TEST_COMPILE_OPTIONS -Wall -Wextra -Wpedantic -Werror)
endif()
if(SLUICE_ENABLE_TEST_HOOKS)
    target_compile_definitions(sluice PRIVATE SLUICE_ENABLE_TEST_HOOKS=1)
endif()

target_link_libraries(sluice PRIVATE Threads::Threads)

include(CMakePackageConfigHelpers)
include(GNUInstallDirs)

configure_package_config_file(
    ${CMAKE_CURRENT_SOURCE_DIR}/cmake/SluiceConfig.cmake.in
    ${CMAKE_CURRENT_BINARY_DIR}/SluiceConfig.cmake
    INSTALL_DESTINATION ${CMAKE_INSTALL_LIBDIR}/cmake/Sluice
)

write_basic_package_version_file(
    ${CMAKE_CURRENT_BINARY_DIR}/SluiceConfigVersion.cmake
    VERSION ${PROJECT_VERSION}
    COMPATIBILITY SameMajorVersion
)

install(TARGETS sluice
    EXPORT SluiceTargets
    LIBRARY DESTINATION ${CMAKE_INSTALL_LIBDIR}
    ARCHIVE DESTINATION ${CMAKE_INSTALL_LIBDIR}
    RUNTIME DESTINATION ${CMAKE_INSTALL_BINDIR}
)
install(DIRECTORY include/ DESTINATION ${CMAKE_INSTALL_INCLUDEDIR})
install(EXPORT SluiceTargets
    FILE SluiceTargets.cmake
    NAMESPACE Sluice::
    DESTINATION ${CMAKE_INSTALL_LIBDIR}/cmake/Sluice
)
install(FILES
    "${CMAKE_CURRENT_BINARY_DIR}/SluiceConfig.cmake"
    "${CMAKE_CURRENT_BINARY_DIR}/SluiceConfigVersion.cmake"
    DESTINATION ${CMAKE_INSTALL_LIBDIR}/cmake/Sluice
)
export(EXPORT SluiceTargets
    FILE "${CMAKE_CURRENT_BINARY_DIR}/SluiceTargets.cmake"
    NAMESPACE Sluice::
)

if(SLUICE_BUILD_TESTS)
    enable_testing()

    # L0 pure C99 strict ABI compatibility test (no C++ headers, -std=c99 -Werror)
    add_executable(test_c_abi_compat tests/test_c_abi_compat.c)
    target_link_libraries(test_c_abi_compat PRIVATE sluice)
    set_target_properties(test_c_abi_compat PROPERTIES
        C_STANDARD 99
        C_STANDARD_REQUIRED ON
        C_EXTENSIONS OFF
    )
    if(_sluice_c99_use_cxx_linker)
        set_target_properties(test_c_abi_compat PROPERTIES LINKER_LANGUAGE CXX)
    endif()
    target_compile_options(test_c_abi_compat PRIVATE ${SLUICE_TEST_COMPILE_OPTIONS})
    add_test(NAME test_c_abi_compat COMMAND test_c_abi_compat)

    # L1 header isolation under C++17 and C++20 without Asio include path
    add_executable(test_header_isolation_cxx17 tests/test_header_isolation.cc)
    target_link_libraries(test_header_isolation_cxx17 PRIVATE sluice)
    set_target_properties(test_header_isolation_cxx17 PROPERTIES
        CXX_STANDARD 17
        CXX_STANDARD_REQUIRED ON
        CXX_EXTENSIONS OFF
    )
    target_compile_options(test_header_isolation_cxx17 PRIVATE ${SLUICE_TEST_COMPILE_OPTIONS})
    add_test(NAME test_header_isolation_cxx17 COMMAND test_header_isolation_cxx17)

    add_executable(test_header_isolation_cxx20 tests/test_header_isolation.cc)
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
        tests/test_week1_core.cc
        src/core/cgroup_topology.cc
    )
    target_link_libraries(test_week1_core PRIVATE sluice Threads::Threads)
    target_include_directories(test_week1_core PRIVATE ${CMAKE_CURRENT_SOURCE_DIR}/src)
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

    add_executable(test_week2_primitives tests/test_week2_primitives.cc)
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

    add_executable(test_week3_chaos tests/test_week3_chaos.cc)
    target_link_libraries(test_week3_chaos PRIVATE sluice Threads::Threads)
    set_target_properties(test_week3_chaos PROPERTIES
        CXX_STANDARD 17
        CXX_STANDARD_REQUIRED ON
        CXX_EXTENSIONS OFF
    )
    target_compile_options(test_week3_chaos PRIVATE ${SLUICE_TEST_COMPILE_OPTIONS})
    add_test(NAME test_week3_chaos COMMAND test_week3_chaos)

    add_executable(test_v02_features
        tests/test_v02_features.cc
        tests/test_v02_alloc_interpose.cc
        src/core/platform_thread.cc
    )
    target_link_libraries(test_v02_features PRIVATE sluice Threads::Threads ${CMAKE_DL_LIBS})
    target_include_directories(test_v02_features PRIVATE ${CMAKE_CURRENT_SOURCE_DIR}/src)
    set_target_properties(test_v02_features PROPERTIES
        CXX_STANDARD 17
        CXX_STANDARD_REQUIRED ON
        CXX_EXTENSIONS OFF
        ENABLE_EXPORTS ON
    )
    target_compile_options(test_v02_features PRIVATE ${SLUICE_TEST_COMPILE_OPTIONS})
    if(SLUICE_ENABLE_TEST_HOOKS)
        target_compile_definitions(test_v02_features PRIVATE SLUICE_ENABLE_TEST_HOOKS=1)
    endif()
    add_test(NAME test_v02_features COMMAND test_v02_features)
    set_tests_properties(test_v02_features PROPERTIES TIMEOUT 60)

    # SLUICE_1.3 pure C99 CompletionQueue & _ex API test
    add_executable(test_v03_c99_cq tests/test_v03_c99_cq.c)
    target_link_libraries(test_v03_c99_cq PRIVATE sluice)
    set_target_properties(test_v03_c99_cq PROPERTIES
        C_STANDARD 99
        C_STANDARD_REQUIRED ON
        C_EXTENSIONS OFF
    )
    if(_sluice_c99_use_cxx_linker)
        set_target_properties(test_v03_c99_cq PROPERTIES LINKER_LANGUAGE CXX)
    endif()
    target_compile_options(test_v03_c99_cq PRIVATE ${SLUICE_TEST_COMPILE_OPTIONS})
    add_test(NAME test_v03_c99_cq COMMAND test_v03_c99_cq)

    # SLUICE_1.3 L0 concurrency, ABI, deadline, overload, CQ & zero-malloc test suite
    add_executable(test_v03_l0_features
        tests/test_v03_l0_features.cc
        tests/test_v02_alloc_interpose.cc
    )
    target_link_libraries(test_v03_l0_features PRIVATE sluice Threads::Threads ${CMAKE_DL_LIBS})
    target_include_directories(test_v03_l0_features PRIVATE ${CMAKE_CURRENT_SOURCE_DIR}/src)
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

    if(SLUICE_BUILD_SHARED AND UNIX AND NOT APPLE)
        add_test(
            NAME audit_symbols
            COMMAND bash "${CMAKE_CURRENT_SOURCE_DIR}/tests/scripts/audit_symbols.sh"
                    "$<TARGET_FILE:sluice>"
                    "${CMAKE_CURRENT_SOURCE_DIR}/cmake/exports_whitelist.txt"
        )
    endif()

    if(SLUICE_BUILD_ASIO_TESTS)
        find_package(asio CONFIG REQUIRED)
        add_executable(test_asio_executor_smoke tests/test_asio_executor_smoke.cc)
        target_link_libraries(test_asio_executor_smoke PRIVATE sluice asio::asio Threads::Threads)
        set_target_properties(test_asio_executor_smoke PROPERTIES
            CXX_STANDARD 20
            CXX_STANDARD_REQUIRED ON
            CXX_EXTENSIONS OFF
        )
        target_compile_options(test_asio_executor_smoke PRIVATE ${SLUICE_TEST_COMPILE_OPTIONS})
        add_test(NAME test_asio_executor_smoke COMMAND test_asio_executor_smoke)

        # test_asio_l2_contract relies on dynamic symbol interposition for 7 local
        # slc_* stubs while linking real slc_engine_* / slc_group_* / slc_err_str
        # from libsluice, so it requires SLUICE_BUILD_SHARED=ON.
        if(SLUICE_BUILD_SHARED)
            add_executable(test_asio_l2_contract tests/test_asio_l2_contract.cc)
            target_link_libraries(test_asio_l2_contract PRIVATE sluice asio::asio Threads::Threads)
            set_target_properties(test_asio_l2_contract PROPERTIES
                CXX_STANDARD 20
                CXX_STANDARD_REQUIRED ON
                CXX_EXTENSIONS OFF
                ENABLE_EXPORTS ON
            )
            target_compile_options(test_asio_l2_contract PRIVATE ${SLUICE_TEST_COMPILE_OPTIONS})
            if(WIN32)
                # Defines 7 local slc_* C API stubs while linking sluice for slc_engine_*;
                # suppress dllimport on Windows shared builds so MSVC /WX accepts local definitions.
                target_compile_definitions(test_asio_l2_contract PRIVATE SLUICE_STATIC=1 SLC_STATIC=1)
            endif()
            if(SLUICE_ENABLE_TEST_HOOKS)
                target_compile_definitions(test_asio_l2_contract PRIVATE SLUICE_ENABLE_TEST_HOOKS=1)
            endif()
            add_test(NAME test_asio_l2_contract COMMAND test_asio_l2_contract)

            add_executable(test_asio_l2_contract_cxx17 tests/test_asio_l2_contract.cc)
            target_link_libraries(test_asio_l2_contract_cxx17 PRIVATE sluice asio::asio Threads::Threads)
            set_target_properties(test_asio_l2_contract_cxx17 PROPERTIES
                CXX_STANDARD 17
                CXX_STANDARD_REQUIRED ON
                CXX_EXTENSIONS OFF
                ENABLE_EXPORTS ON
            )
            target_compile_options(test_asio_l2_contract_cxx17 PRIVATE ${SLUICE_TEST_COMPILE_OPTIONS})
            if(WIN32)
                target_compile_definitions(test_asio_l2_contract_cxx17 PRIVATE SLUICE_STATIC=1 SLC_STATIC=1)
            endif()
            if(SLUICE_ENABLE_TEST_HOOKS)
                target_compile_definitions(test_asio_l2_contract_cxx17 PRIVATE SLUICE_ENABLE_TEST_HOOKS=1)
            endif()
            add_test(NAME test_asio_l2_contract_cxx17 COMMAND test_asio_l2_contract_cxx17)
        endif()

        add_executable(test_asio_real_l0 tests/test_asio_real_l0.cc)
        target_link_libraries(test_asio_real_l0 PRIVATE sluice asio::asio Threads::Threads)
        set_target_properties(test_asio_real_l0 PROPERTIES
            CXX_STANDARD 20
            CXX_STANDARD_REQUIRED ON
            CXX_EXTENSIONS OFF
        )
        target_compile_options(test_asio_real_l0 PRIVATE ${SLUICE_TEST_COMPILE_OPTIONS})
        add_test(NAME test_asio_real_l0 COMMAND test_asio_real_l0)

        add_executable(test_asio_chaos tests/test_asio_chaos.cc)
        target_link_libraries(test_asio_chaos PRIVATE sluice asio::asio Threads::Threads)
        set_target_properties(test_asio_chaos PROPERTIES
            CXX_STANDARD 20
            CXX_STANDARD_REQUIRED ON
            CXX_EXTENSIONS OFF
        )
        target_compile_options(test_asio_chaos PRIVATE ${SLUICE_TEST_COMPILE_OPTIONS})
        add_test(NAME test_asio_chaos COMMAND test_asio_chaos)
    endif()
endif()

if(SLUICE_BUILD_EXAMPLES)
    enable_testing()

    add_executable(example_c99_gate_lane_committer examples/c99_gate_lane_committer.c)
    target_link_libraries(example_c99_gate_lane_committer PRIVATE sluice)
    set_target_properties(example_c99_gate_lane_committer PROPERTIES
        C_STANDARD 99
        C_STANDARD_REQUIRED ON
        C_EXTENSIONS OFF
    )
    if(_sluice_c99_use_cxx_linker)
        set_target_properties(example_c99_gate_lane_committer PROPERTIES LINKER_LANGUAGE CXX)
    endif()
    target_compile_options(example_c99_gate_lane_committer PRIVATE ${SLUICE_TEST_COMPILE_OPTIONS})
    add_test(NAME example_c99_gate_lane_committer COMMAND example_c99_gate_lane_committer)

    add_executable(example_cpp_raii_pipeline examples/cpp_raii_pipeline.cc)
    target_link_libraries(example_cpp_raii_pipeline PRIVATE sluice Threads::Threads)
    set_target_properties(example_cpp_raii_pipeline PROPERTIES
        CXX_STANDARD 17
        CXX_STANDARD_REQUIRED ON
        CXX_EXTENSIONS OFF
    )
    target_compile_options(example_cpp_raii_pipeline PRIVATE ${SLUICE_TEST_COMPILE_OPTIONS})
    add_test(NAME example_cpp_raii_pipeline COMMAND example_cpp_raii_pipeline)

    if(SLUICE_BUILD_ASIO_TESTS)
        if(NOT TARGET asio::asio)
            find_package(asio CONFIG REQUIRED)
        endif()
        add_executable(example_asio_coro_pipeline examples/asio_coro_pipeline.cc)
        target_link_libraries(example_asio_coro_pipeline PRIVATE sluice asio::asio Threads::Threads)
        set_target_properties(example_asio_coro_pipeline PROPERTIES
            CXX_STANDARD 20
            CXX_STANDARD_REQUIRED ON
            CXX_EXTENSIONS OFF
        )
        target_compile_options(example_asio_coro_pipeline PRIVATE ${SLUICE_TEST_COMPILE_OPTIONS})
        add_test(NAME example_asio_coro_pipeline COMMAND example_asio_coro_pipeline)
    endif()
endif()

if(SLUICE_BUILD_BENCHMARKS)
    add_executable(synthetic_doc_bench benchmarks/synthetic_doc_bench.cc)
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
endif()
