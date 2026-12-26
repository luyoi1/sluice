# Header-only opt-in telemetry module (Sluice::telemetry)
# Zero external dependencies; depends strictly on public Sluice::cxx / Sluice::c APIs.

include(GNUInstallDirs)

add_library(sluice_telemetry INTERFACE)
add_library(Sluice::telemetry ALIAS sluice_telemetry)

target_include_directories(sluice_telemetry
    INTERFACE
        $<BUILD_INTERFACE:${CMAKE_CURRENT_SOURCE_DIR}/include>
        $<INSTALL_INTERFACE:${CMAKE_INSTALL_INCLUDEDIR}>
)
target_compile_features(sluice_telemetry INTERFACE cxx_std_17)
target_link_libraries(sluice_telemetry INTERFACE Sluice::cxx)
if(SLUICE_ENABLE_USDT AND CMAKE_SYSTEM_NAME STREQUAL "Linux")
    target_compile_definitions(sluice_telemetry INTERFACE SLUICE_ENABLE_USDT=1)
endif()

# Install/export strictly when SLUICE_INSTALL is ON (or undefined in standalone builds)
if(NOT DEFINED SLUICE_INSTALL OR SLUICE_INSTALL)
    if(COMMAND sluice_install_module)
        sluice_install_module(
            NAME telemetry
            TARGET sluice_telemetry
            PC_NAME telemetry
            HEADER_ONLY
            DESCRIPTION "Optional header-only telemetry exporter for Sluice (Prometheus, OTLP, Perfetto .pftrace)"
        )
    else()
        include(GNUInstallDirs)
        install(TARGETS sluice_telemetry
            EXPORT SluiceTargetsTelemetry
        )
        install(DIRECTORY "${CMAKE_CURRENT_SOURCE_DIR}/include/"
            DESTINATION "${CMAKE_INSTALL_INCLUDEDIR}"
        )
        install(EXPORT SluiceTargetsTelemetry
            FILE SluiceTargets-telemetry.cmake
            NAMESPACE Sluice::
            DESTINATION "${CMAKE_INSTALL_LIBDIR}/cmake/Sluice"
        )
        if(EXISTS "${CMAKE_SOURCE_DIR}/cmake/sluice-module.pc.in")
            set(SLUICE_MOD_PC_NAME "telemetry")
            set(SLUICE_MOD_DESCRIPTION "Optional header-only telemetry exporter for Sluice (Prometheus, OTLP, Perfetto .pftrace)")
            set(SLUICE_MOD_PC_REQUIRES "sluice = ${PROJECT_VERSION}")
            set(SLUICE_MOD_PC_LIBS "")
            set(SLUICE_MOD_PC_LIBS_PRIVATE "")
            set(SLUICE_MOD_PC_CFLAGS "-I\${includedir}")
            if(IS_ABSOLUTE "${CMAKE_INSTALL_LIBDIR}")
                set(SLUICE_PC_PREFIX "${CMAKE_INSTALL_PREFIX}")
                set(SLUICE_PC_LIBDIR "${CMAKE_INSTALL_LIBDIR}")
            else()
                file(TO_CMAKE_PATH "${CMAKE_INSTALL_LIBDIR}" _slc_tel_libdir_norm)
                string(REGEX REPLACE "^/+|/+$" "" _slc_tel_libdir_norm "${_slc_tel_libdir_norm}")
                set(_slc_tel_prefix "\${pcfiledir}/..")
                if(_slc_tel_libdir_norm)
                    string(REPLACE "/" ";" _slc_tel_parts "${_slc_tel_libdir_norm}")
                    foreach(_p IN LISTS _slc_tel_parts)
                        if(NOT _p STREQUAL "" AND NOT _p STREQUAL ".")
                            string(APPEND _slc_tel_prefix "/..")
                        endif()
                    endforeach()
                endif()
                set(SLUICE_PC_PREFIX "${_slc_tel_prefix}")
                set(SLUICE_PC_LIBDIR "\${exec_prefix}/${CMAKE_INSTALL_LIBDIR}")
            endif()
            if(IS_ABSOLUTE "${CMAKE_INSTALL_INCLUDEDIR}")
                set(SLUICE_PC_INCLUDEDIR "${CMAKE_INSTALL_INCLUDEDIR}")
            else()
                set(SLUICE_PC_INCLUDEDIR "\${prefix}/${CMAKE_INSTALL_INCLUDEDIR}")
            endif()
            configure_file(
                "${CMAKE_SOURCE_DIR}/cmake/sluice-module.pc.in"
                "${CMAKE_CURRENT_BINARY_DIR}/sluice-telemetry.pc"
                @ONLY
            )
        else()
            if(IS_ABSOLUTE "${CMAKE_INSTALL_LIBDIR}")
                set(_slc_tel_prefix "${CMAKE_INSTALL_PREFIX}")
                set(_slc_tel_libdir "${CMAKE_INSTALL_LIBDIR}")
            else()
                file(TO_CMAKE_PATH "${CMAKE_INSTALL_LIBDIR}" _slc_tel_libdir_norm)
                string(REGEX REPLACE "^/+|/+$" "" _slc_tel_libdir_norm "${_slc_tel_libdir_norm}")
                set(_slc_tel_prefix "\${pcfiledir}/..")
                if(_slc_tel_libdir_norm)
                    string(REPLACE "/" ";" _slc_tel_parts "${_slc_tel_libdir_norm}")
                    foreach(_p IN LISTS _slc_tel_parts)
                        if(NOT _p STREQUAL "" AND NOT _p STREQUAL ".")
                            string(APPEND _slc_tel_prefix "/..")
                        endif()
                    endforeach()
                endif()
                set(_slc_tel_libdir "\${exec_prefix}/${CMAKE_INSTALL_LIBDIR}")
            endif()
            if(IS_ABSOLUTE "${CMAKE_INSTALL_INCLUDEDIR}")
                set(_slc_tel_includedir "${CMAKE_INSTALL_INCLUDEDIR}")
            else()
                set(_slc_tel_includedir "\${prefix}/${CMAKE_INSTALL_INCLUDEDIR}")
            endif()
            file(WRITE "${CMAKE_CURRENT_BINARY_DIR}/sluice-telemetry.pc"
                "prefix=${_slc_tel_prefix}\n"
                "exec_prefix=\${prefix}\n"
                "libdir=${_slc_tel_libdir}\n"
                "includedir=${_slc_tel_includedir}\n"
                "\n"
                "Name: sluice-telemetry\n"
                "Description: Optional header-only telemetry exporter for Sluice (Prometheus, OTLP, Perfetto .pftrace)\n"
                "Version: ${PROJECT_VERSION}\n"
                "URL: https://github.com/luyoi1/sluice\n"
                "Requires: sluice = ${PROJECT_VERSION}\n"
                "Libs:\n"
                "Libs.private:\n"
                "Cflags: -I\${includedir}\n"
            )
        endif()
        install(FILES "${CMAKE_CURRENT_BINARY_DIR}/sluice-telemetry.pc"
            DESTINATION "${CMAKE_INSTALL_LIBDIR}/pkgconfig"
        )
    endif()
endif()

if(SLUICE_BUILD_TESTS)
    function(_sluice_telemetry_no_exc_opts tgt)
        if(MSVC)
            target_compile_options(${tgt} PRIVATE /EHs-c- /GR- /W4 /WX /wd4324 /utf-8 /D_HAS_EXCEPTIONS=0)
        else()
            target_compile_options(${tgt} PRIVATE -fno-exceptions -fno-rtti -Wall -Wextra -Wpedantic -Werror)
        endif()
    endfunction()

    function(_sluice_telemetry_set_win_dll_path test_name)
        if(WIN32 AND SLUICE_BUILD_SHARED AND TARGET sluice AND CMAKE_VERSION VERSION_GREATER_EQUAL "3.22")
            set_tests_properties(${test_name} PROPERTIES
                ENVIRONMENT_MODIFICATION "PATH=path_list_prepend:$<TARGET_FILE_DIR:sluice>"
            )
        endif()
    endfunction()

    add_executable(test_telemetry_prometheus tests/test_telemetry_prometheus.cc)
    target_link_libraries(test_telemetry_prometheus PRIVATE Sluice::telemetry)
    _sluice_telemetry_no_exc_opts(test_telemetry_prometheus)
    add_test(NAME telemetry_prometheus COMMAND test_telemetry_prometheus)
    set_tests_properties(telemetry_prometheus PROPERTIES LABELS "mod_telemetry")
    _sluice_telemetry_set_win_dll_path(telemetry_prometheus)

    add_executable(test_telemetry_otlp tests/test_telemetry_otlp.cc)
    target_link_libraries(test_telemetry_otlp PRIVATE Sluice::telemetry)
    _sluice_telemetry_no_exc_opts(test_telemetry_otlp)
    add_test(NAME telemetry_otlp COMMAND test_telemetry_otlp)
    set_tests_properties(telemetry_otlp PROPERTIES LABELS "mod_telemetry")
    _sluice_telemetry_set_win_dll_path(telemetry_otlp)

    add_executable(test_telemetry_pftrace tests/test_telemetry_pftrace.cc)
    target_link_libraries(test_telemetry_pftrace PRIVATE Sluice::telemetry)
    _sluice_telemetry_no_exc_opts(test_telemetry_pftrace)
    add_test(NAME telemetry_pftrace COMMAND test_telemetry_pftrace)
    set_tests_properties(telemetry_pftrace PROPERTIES LABELS "mod_telemetry")
    _sluice_telemetry_set_win_dll_path(telemetry_pftrace)

    add_executable(test_telemetry_pftrace_bounded tests/test_telemetry_pftrace_bounded.cc)
    target_link_libraries(test_telemetry_pftrace_bounded PRIVATE Sluice::telemetry)
    _sluice_telemetry_no_exc_opts(test_telemetry_pftrace_bounded)
    add_test(NAME telemetry_pftrace_bounded COMMAND test_telemetry_pftrace_bounded)
    set_tests_properties(telemetry_pftrace_bounded PROPERTIES LABELS "mod_telemetry" TIMEOUT 60)
    _sluice_telemetry_set_win_dll_path(telemetry_pftrace_bounded)

    add_executable(test_telemetry_module_snapshots tests/test_telemetry_module_snapshots.cc)
    target_link_libraries(test_telemetry_module_snapshots PRIVATE Sluice::telemetry)
    if(EXISTS "${CMAKE_CURRENT_SOURCE_DIR}/../control/include/sluice/control/adaptive.hpp")
        target_include_directories(test_telemetry_module_snapshots PRIVATE "${CMAKE_CURRENT_SOURCE_DIR}/../control/include")
        target_compile_definitions(test_telemetry_module_snapshots PRIVATE SLUICE_TELEMETRY_TEST_HAS_CONTROL=1)
    endif()
    if(EXISTS "${CMAKE_CURRENT_SOURCE_DIR}/../ipc/include/sluice/ipc/config.hpp")
        target_include_directories(test_telemetry_module_snapshots PRIVATE "${CMAKE_CURRENT_SOURCE_DIR}/../ipc/include")
        target_compile_definitions(test_telemetry_module_snapshots PRIVATE SLUICE_TELEMETRY_TEST_HAS_IPC=1)
    endif()
    _sluice_telemetry_no_exc_opts(test_telemetry_module_snapshots)
    add_test(NAME telemetry_module_snapshots COMMAND test_telemetry_module_snapshots)
    set_tests_properties(telemetry_module_snapshots PROPERTIES LABELS "mod_telemetry")
    _sluice_telemetry_set_win_dll_path(telemetry_module_snapshots)

    find_package(Threads REQUIRED)
    add_executable(test_telemetry_hdr_histogram tests/test_telemetry_hdr_histogram.cc)
    target_link_libraries(test_telemetry_hdr_histogram PRIVATE Sluice::telemetry Threads::Threads)
    target_compile_definitions(test_telemetry_hdr_histogram PRIVATE SLUICE_CXX_FORBID_HEAP_ALLOC=1)
    _sluice_telemetry_no_exc_opts(test_telemetry_hdr_histogram)
    add_test(NAME telemetry_hdr_histogram COMMAND test_telemetry_hdr_histogram)
    set_tests_properties(telemetry_hdr_histogram PROPERTIES LABELS "mod_telemetry")
    _sluice_telemetry_set_win_dll_path(telemetry_hdr_histogram)

    add_executable(test_telemetry_v130 tests/test_telemetry_v130.cc)
    target_link_libraries(test_telemetry_v130 PRIVATE Sluice::telemetry Threads::Threads)
    target_compile_definitions(test_telemetry_v130 PRIVATE SLUICE_CXX_FORBID_HEAP_ALLOC=1)
    _sluice_telemetry_no_exc_opts(test_telemetry_v130)
    add_test(NAME telemetry_v130 COMMAND test_telemetry_v130)
    set_tests_properties(telemetry_v130 PROPERTIES LABELS "mod_telemetry")
    _sluice_telemetry_set_win_dll_path(telemetry_v130)

    add_executable(test_telemetry_module_usdt tests/test_telemetry_module_usdt.cc)
    target_link_libraries(test_telemetry_module_usdt PRIVATE Sluice::telemetry)
    if(EXISTS "${CMAKE_CURRENT_SOURCE_DIR}/../control/include/sluice/control/circuit_breaker.hpp")
        target_include_directories(test_telemetry_module_usdt PRIVATE "${CMAKE_CURRENT_SOURCE_DIR}/../control/include")
        target_compile_definitions(test_telemetry_module_usdt PRIVATE SLUICE_TELEMETRY_TEST_HAS_CONTROL=1)
    endif()
    target_compile_definitions(test_telemetry_module_usdt PRIVATE SLUICE_CXX_FORBID_HEAP_ALLOC=1)
    _sluice_telemetry_no_exc_opts(test_telemetry_module_usdt)
    add_test(NAME telemetry_module_usdt COMMAND test_telemetry_module_usdt)
    set_tests_properties(telemetry_module_usdt PROPERTIES LABELS "mod_telemetry")
    _sluice_telemetry_set_win_dll_path(telemetry_module_usdt)

    find_package(Python3 COMPONENTS Interpreter)
    if(Python3_FOUND)
        add_test(
            NAME telemetry_pftrace_cli
            COMMAND "${Python3_EXECUTABLE}"
                    "${CMAKE_CURRENT_SOURCE_DIR}/tests/test_pftrace_cli.py"
                    --analyzer "${CMAKE_SOURCE_DIR}/tools/sluice_trace_analyze.py"
        )
        set_tests_properties(telemetry_pftrace_cli PROPERTIES LABELS "mod_telemetry")

        set(_slc_usdt_expect_active 0)
        if(SLUICE_ENABLE_USDT AND CMAKE_SYSTEM_NAME STREQUAL "Linux")
            set(_slc_usdt_expect_active 1)
        endif()
        add_test(
            NAME telemetry_module_usdt_symbols
            COMMAND "${Python3_EXECUTABLE}"
                    "${CMAKE_CURRENT_SOURCE_DIR}/tests/check_module_usdt_binary.py"
                    --header "${CMAKE_CURRENT_SOURCE_DIR}/include/sluice/telemetry/module_usdt.hpp"
                    --binary "$<TARGET_FILE:test_telemetry_module_usdt>"
                    --expect-active "${_slc_usdt_expect_active}"
        )
        set_tests_properties(telemetry_module_usdt_symbols PROPERTIES LABELS "mod_telemetry")

        if(EXISTS "${CMAKE_SOURCE_DIR}/tools/ebpf/check_ebpf_probes.py")
            add_test(
                NAME telemetry_ebpf_probes
                COMMAND "${Python3_EXECUTABLE}"
                        "${CMAKE_SOURCE_DIR}/tools/ebpf/check_ebpf_probes.py"
                        --repo-root "${CMAKE_SOURCE_DIR}"
            )
            set_tests_properties(telemetry_ebpf_probes PROPERTIES LABELS "mod_telemetry")
        endif()
    endif()

    # Include-order-independent USDT regression test (control/ipc included BEFORE module_usdt.hpp).
    # Note: modules/CMakeLists.txt adds telemetry before control/ipc, so also check SLUICE_BUILD_MODULE_*.
    if(TARGET sluice_control OR SLUICE_BUILD_MODULE_CONTROL)
        if(EXISTS "${CMAKE_CURRENT_SOURCE_DIR}/../control/include/sluice/control/circuit_breaker.hpp")
            add_executable(test_telemetry_usdt_order tests/test_telemetry_usdt_order.cc)
            target_link_libraries(test_telemetry_usdt_order PRIVATE Sluice::telemetry)
            if(TARGET sluice_control)
                target_link_libraries(test_telemetry_usdt_order PRIVATE Sluice::control)
            else()
                target_include_directories(test_telemetry_usdt_order PRIVATE
                    "${CMAKE_CURRENT_SOURCE_DIR}/../control/include"
                )
            endif()
            target_compile_definitions(test_telemetry_usdt_order PRIVATE
                SLUICE_TELEMETRY_TEST_HAS_CONTROL=1
                SLUICE_CXX_FORBID_HEAP_ALLOC=1
            )
            set(_slc_usdt_order_labels "mod_telemetry;mod_control")
            set(_slc_usdt_order_providers "--provider" "sluice_control")
            if(TARGET sluice_ipc OR SLUICE_BUILD_MODULE_IPC)
                if(EXISTS "${CMAKE_CURRENT_SOURCE_DIR}/../ipc/include/sluice/ipc/shm_slab.hpp")
                    target_link_libraries(test_telemetry_usdt_order PRIVATE sluice_ipc)
                    target_compile_definitions(test_telemetry_usdt_order PRIVATE
                        SLUICE_TELEMETRY_TEST_HAS_IPC=1
                    )
                    list(APPEND _slc_usdt_order_labels "mod_ipc")
                    list(APPEND _slc_usdt_order_providers "--provider" "sluice_ipc")
                endif()
            endif()
            _sluice_telemetry_no_exc_opts(test_telemetry_usdt_order)
            add_test(NAME telemetry_usdt_order COMMAND test_telemetry_usdt_order)
            set_tests_properties(telemetry_usdt_order PROPERTIES LABELS "${_slc_usdt_order_labels}")
            if(WIN32 AND SLUICE_BUILD_SHARED AND CMAKE_VERSION VERSION_GREATER_EQUAL "3.22")
                if(TARGET sluice_ipc OR SLUICE_BUILD_MODULE_IPC)
                    set_tests_properties(telemetry_usdt_order PROPERTIES
                        ENVIRONMENT_MODIFICATION
                            "PATH=path_list_prepend:$<TARGET_FILE_DIR:sluice_ipc>;PATH=path_list_prepend:$<TARGET_FILE_DIR:sluice>"
                    )
                else()
                    _sluice_telemetry_set_win_dll_path(telemetry_usdt_order)
                endif()
            endif()

            if(Python3_FOUND)
                add_test(
                    NAME telemetry_usdt_order_symbols
                    COMMAND "${Python3_EXECUTABLE}"
                            "${CMAKE_CURRENT_SOURCE_DIR}/tests/check_module_usdt_binary.py"
                            --header "${CMAKE_CURRENT_SOURCE_DIR}/include/sluice/telemetry/module_usdt.hpp"
                            --binary "$<TARGET_FILE:test_telemetry_usdt_order>"
                            ${_slc_usdt_order_providers}
                            --expect-active "${_slc_usdt_expect_active}"
                )
                set_tests_properties(telemetry_usdt_order_symbols PROPERTIES
                    LABELS "${_slc_usdt_order_labels}"
                )
            endif()
        endif()
    endif()
endif()
