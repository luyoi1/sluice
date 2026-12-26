# Opt-in cross-platform async networking module (Sluice::net)
# Zero modifications to core libsluice ABI/exports; depends strictly on public Sluice::cxx_coro.

include(GNUInstallDirs)

set(_sluice_net_win32_libs)
set(_sluice_net_pc_libs_private)
set(_sluice_net_linux_is_io_uring 0)

if(APPLE)
    set(_sluice_net_sources
        src/fork_guard_net.cc
        src/posix_socket.cc
        src/kqueue_reactor.cc
    )
elseif(CMAKE_SYSTEM_NAME STREQUAL "Linux")
    set(SLUICE_NET_LINUX_BACKEND "EPOLL" CACHE STRING "Linux reactor backend for Sluice::net (AUTO|EPOLL|IO_URING)")
    set_property(CACHE SLUICE_NET_LINUX_BACKEND PROPERTY STRINGS AUTO EPOLL IO_URING)
    string(TOUPPER "${SLUICE_NET_LINUX_BACKEND}" _sluice_net_linux_backend_upper)
    if(_sluice_net_linux_backend_upper STREQUAL "IO_URING")
        if(NOT EXISTS "/usr/include/linux/io_uring.h")
            message(FATAL_ERROR "SLUICE_NET_LINUX_BACKEND=IO_URING requested but /usr/include/linux/io_uring.h was not found")
        endif()
        set(_sluice_net_reactor_src src/io_uring_reactor.cc)
        set(_sluice_net_linux_is_io_uring 1)
    elseif(_sluice_net_linux_backend_upper STREQUAL "AUTO")
        if(EXISTS "/usr/include/linux/io_uring.h")
            set(_sluice_net_reactor_src src/io_uring_reactor.cc)
            set(_sluice_net_linux_is_io_uring 1)
        else()
            set(_sluice_net_reactor_src src/epoll_reactor.cc)
        endif()
    elseif(_sluice_net_linux_backend_upper STREQUAL "EPOLL")
        set(_sluice_net_reactor_src src/epoll_reactor.cc)
    else()
        message(FATAL_ERROR "Invalid SLUICE_NET_LINUX_BACKEND='${SLUICE_NET_LINUX_BACKEND}' (expected AUTO, EPOLL, or IO_URING)")
    endif()
    set(_sluice_net_sources
        src/fork_guard_net.cc
        src/posix_socket.cc
        ${_sluice_net_reactor_src}
    )
    message(STATUS "Sluice::net Linux backend: ${_sluice_net_linux_backend_upper} (${_sluice_net_reactor_src})")
elseif(WIN32)
    set(SLUICE_NET_WIN32_BACKEND "IOCP" CACHE STRING
        "Windows Sluice::net reactor backend (IOCP or WSAPOLL)")
    set_property(CACHE SLUICE_NET_WIN32_BACKEND PROPERTY STRINGS IOCP WSAPOLL)
    string(TOUPPER "${SLUICE_NET_WIN32_BACKEND}" _sluice_net_win32_backend_upper)
    if(_sluice_net_win32_backend_upper STREQUAL "IOCP")
        set(_sluice_net_sources
            src/fork_guard_net.cc
            src/reactor_common.cc
            src/win32_socket.cc
            src/iocp_reactor.cc
        )
        list(APPEND _sluice_net_win32_libs ws2_32 mswsock)
        list(APPEND _sluice_net_pc_libs_private -lws2_32 -lmswsock)
    elseif(_sluice_net_win32_backend_upper STREQUAL "WSAPOLL")
        set(_sluice_net_sources
            src/fork_guard_net.cc
            src/reactor_common.cc
            src/win32_socket.cc
            src/wsapoll_reactor.cc
        )
        list(APPEND _sluice_net_win32_libs ws2_32)
        list(APPEND _sluice_net_pc_libs_private -lws2_32)
    else()
        message(FATAL_ERROR
            "Unsupported SLUICE_NET_WIN32_BACKEND='${SLUICE_NET_WIN32_BACKEND}' (expected IOCP or WSAPOLL)")
    endif()
    message(STATUS "Sluice::net Windows backend: ${_sluice_net_win32_backend_upper}")
else()
    message(FATAL_ERROR "Sluice::net currently supports macOS (kqueue), Linux (epoll/io_uring), and Windows (IOCP/WSAPoll) backends")
endif()

if(SLUICE_BUILD_SHARED)
    add_library(sluice_net SHARED ${_sluice_net_sources})
    target_compile_definitions(sluice_net PRIVATE SLUICE_NET_BUILDING_DLL=1)
else()
    add_library(sluice_net STATIC ${_sluice_net_sources})
    target_compile_definitions(sluice_net PUBLIC SLUICE_NET_STATIC=1)
endif()

add_library(Sluice::net ALIAS sluice_net)

set_target_properties(sluice_net PROPERTIES
    OUTPUT_NAME "sluice_net"
    POSITION_INDEPENDENT_CODE ON
    CXX_VISIBILITY_PRESET hidden
    VISIBILITY_INLINES_HIDDEN ON
    CXX_STANDARD 20
    CXX_STANDARD_REQUIRED ON
    CXX_EXTENSIONS OFF
)

if(_sluice_net_linux_is_io_uring)
    target_compile_definitions(sluice_net PRIVATE SLUICE_NET_BACKEND_IO_URING=1)
endif()

if(SLUICE_ENABLE_USDT AND CMAKE_SYSTEM_NAME STREQUAL "Linux")
    target_compile_definitions(sluice_net PRIVATE SLUICE_ENABLE_USDT=1)
    if(EXISTS "${CMAKE_CURRENT_SOURCE_DIR}/../telemetry/include/sluice/telemetry/module_usdt.hpp")
        target_include_directories(sluice_net PRIVATE "${CMAKE_CURRENT_SOURCE_DIR}/../telemetry/include")
    endif()
endif()

if(APPLE AND SLUICE_BUILD_SHARED)
    set_target_properties(sluice_net PROPERTIES INSTALL_NAME_DIR "@rpath")
endif()

if(WIN32 AND SLUICE_BUILD_SHARED)
    set_target_properties(sluice_net PROPERTIES
        RUNTIME_OUTPUT_DIRECTORY "${PROJECT_BINARY_DIR}"
    )
endif()

target_include_directories(sluice_net
    PUBLIC
        $<BUILD_INTERFACE:${CMAKE_CURRENT_SOURCE_DIR}/include>
        $<INSTALL_INTERFACE:${CMAKE_INSTALL_INCLUDEDIR}>
    PRIVATE
        ${CMAKE_CURRENT_SOURCE_DIR}/src
)

target_compile_features(sluice_net PUBLIC cxx_std_20)

if(MSVC)
    target_compile_options(sluice_net PRIVATE /W4 /WX /wd4324 /utf-8 /EHs-c- /GR-)
    target_compile_definitions(sluice_net PRIVATE
        WIN32_LEAN_AND_MEAN
        NOMINMAX
        _CRT_SECURE_NO_WARNINGS
        _HAS_EXCEPTIONS=0
        _WIN32_WINNT=0x0A00
    )
else()
    target_compile_options(sluice_net PRIVATE -fno-exceptions -fno-rtti -Wall -Wextra -Wpedantic -Werror)
    if(WIN32)
        target_compile_definitions(sluice_net PRIVATE
            WIN32_LEAN_AND_MEAN
            NOMINMAX
            _WIN32_WINNT=0x0A00
        )
    endif()
endif()

target_link_libraries(sluice_net
    PUBLIC
        Sluice::cxx_coro
    PRIVATE
        Threads::Threads
        ${_sluice_net_win32_libs}
)

if(COMMAND sluice_install_module)
    set(_sluice_net_pc_args)
    if(NOT SLUICE_BUILD_SHARED)
        list(APPEND _sluice_net_pc_args EXTRA_CFLAGS "-DSLUICE_NET_STATIC=1")
    endif()
    if(_sluice_net_pc_libs_private)
        list(APPEND _sluice_net_pc_args LIBS_PRIVATE ${_sluice_net_pc_libs_private})
    endif()
    sluice_install_module(
        NAME net
        TARGET sluice_net
        PC_NAME net
        ${_sluice_net_pc_args}
        DESCRIPTION "Optional cross-platform async networking module for Sluice (macOS kqueue, Linux epoll/io_uring, Windows IOCP/WSAPoll)"
    )
endif()

function(_sluice_net_configure_exe tgt)
    target_link_libraries(${tgt} PRIVATE Sluice::net Threads::Threads)
    set_target_properties(${tgt} PROPERTIES
        CXX_STANDARD 20
        CXX_STANDARD_REQUIRED ON
        CXX_EXTENSIONS OFF
    )
    if(WIN32 AND SLUICE_BUILD_SHARED)
        set_target_properties(${tgt} PROPERTIES
            RUNTIME_OUTPUT_DIRECTORY "${PROJECT_BINARY_DIR}"
        )
    endif()
    if(MSVC)
        target_compile_options(${tgt} PRIVATE /W4 /WX /wd4324 /utf-8 /EHs-c- /GR-)
        target_compile_definitions(${tgt} PRIVATE
            WIN32_LEAN_AND_MEAN
            NOMINMAX
            _CRT_SECURE_NO_WARNINGS
            _HAS_EXCEPTIONS=0
        )
    else()
        target_compile_options(${tgt} PRIVATE -fno-exceptions -fno-rtti -Wall -Wextra -Wpedantic -Werror)
        if(WIN32)
            target_compile_definitions(${tgt} PRIVATE
                WIN32_LEAN_AND_MEAN
                NOMINMAX
            )
        endif()
    endif()
    if(COMMAND sluice_apply_coro_ubsan_workaround)
        sluice_apply_coro_ubsan_workaround(${tgt})
    endif()
endfunction()

if(SLUICE_BUILD_EXAMPLES)
    add_executable(net_leased_echo_server examples/net_leased_echo_server.cc)
    _sluice_net_configure_exe(net_leased_echo_server)

    find_package(OpenSSL QUIET)
    if(OpenSSL_FOUND)
        add_executable(net_openssl_bio_example examples/net_openssl_bio_example.cc)
        _sluice_net_configure_exe(net_openssl_bio_example)
        target_link_libraries(net_openssl_bio_example PRIVATE OpenSSL::SSL OpenSSL::Crypto)
    endif()
endif()

if(SLUICE_BUILD_TESTS)
    add_executable(test_net_kqueue_unit tests/test_net_kqueue_unit.cc)
    _sluice_net_configure_exe(test_net_kqueue_unit)
    add_test(NAME test_net_kqueue_unit COMMAND test_net_kqueue_unit)
    set_tests_properties(test_net_kqueue_unit PROPERTIES LABELS "mod_net" TIMEOUT 60)

    if(WIN32)
        add_executable(test_net_noexcept_zero_alloc tests/test_net_noexcept_zero_alloc.cc)
        _sluice_net_configure_exe(test_net_noexcept_zero_alloc)
    else()
        add_executable(test_net_noexcept_zero_alloc
            tests/test_net_noexcept_zero_alloc.cc
            "${PROJECT_SOURCE_DIR}/tests/test_v02_alloc_interpose.cc"
        )
        _sluice_net_configure_exe(test_net_noexcept_zero_alloc)
        target_link_libraries(test_net_noexcept_zero_alloc PRIVATE ${CMAKE_DL_LIBS})
        set_target_properties(test_net_noexcept_zero_alloc PROPERTIES ENABLE_EXPORTS ON)
    endif()
    target_compile_definitions(test_net_noexcept_zero_alloc PRIVATE SLUICE_CXX_FORBID_HEAP_ALLOC=1)
    add_test(NAME test_net_noexcept_zero_alloc COMMAND test_net_noexcept_zero_alloc)
    set_tests_properties(test_net_noexcept_zero_alloc PROPERTIES LABELS "mod_net" TIMEOUT 60)

    add_executable(test_net_backpressure_stress tests/test_net_backpressure_stress.cc)
    _sluice_net_configure_exe(test_net_backpressure_stress)
    add_test(NAME test_net_backpressure_stress COMMAND test_net_backpressure_stress)
    set_tests_properties(test_net_backpressure_stress PROPERTIES LABELS "mod_net" TIMEOUT 120)

    add_executable(test_net_ordered_egress_rpc tests/test_net_ordered_egress_rpc.cc)
    _sluice_net_configure_exe(test_net_ordered_egress_rpc)
    add_test(NAME test_net_ordered_egress_rpc COMMAND test_net_ordered_egress_rpc)
    set_tests_properties(test_net_ordered_egress_rpc PROPERTIES LABELS "mod_net" TIMEOUT 120)

    add_executable(test_net_timeout_cancel_chaos tests/test_net_timeout_cancel_chaos.cc)
    _sluice_net_configure_exe(test_net_timeout_cancel_chaos)
    add_test(NAME test_net_timeout_cancel_chaos COMMAND test_net_timeout_cancel_chaos)
    set_tests_properties(test_net_timeout_cancel_chaos PROPERTIES LABELS "mod_net" TIMEOUT 120)

    add_executable(test_net_fork_guard tests/test_net_fork_guard.cc)
    _sluice_net_configure_exe(test_net_fork_guard)
    add_test(NAME test_net_fork_guard COMMAND test_net_fork_guard)
    set_tests_properties(test_net_fork_guard PROPERTIES LABELS "mod_net" TIMEOUT 60)

    add_executable(test_net_fork_guard_no_getpid tests/test_net_fork_guard_no_getpid.cc)
    _sluice_net_configure_exe(test_net_fork_guard_no_getpid)
    if(NOT WIN32)
        target_link_libraries(test_net_fork_guard_no_getpid PRIVATE ${CMAKE_DL_LIBS})
        set_target_properties(test_net_fork_guard_no_getpid PROPERTIES ENABLE_EXPORTS ON)
    endif()
    add_test(NAME test_net_fork_guard_no_getpid COMMAND test_net_fork_guard_no_getpid)
    set_tests_properties(test_net_fork_guard_no_getpid PROPERTIES LABELS "mod_net" TIMEOUT 60)

    add_executable(test_net_uds_udp tests/test_net_uds_udp.cc)
    _sluice_net_configure_exe(test_net_uds_udp)
    add_test(NAME test_net_uds_udp COMMAND test_net_uds_udp)
    set_tests_properties(test_net_uds_udp PROPERTIES LABELS "mod_net" TIMEOUT 60)

    add_executable(test_net_framed_http tests/test_net_framed_http.cc)
    _sluice_net_configure_exe(test_net_framed_http)
    add_test(NAME test_net_framed_http COMMAND test_net_framed_http)
    set_tests_properties(test_net_framed_http PROPERTIES LABELS "mod_net" TIMEOUT 60)

    add_executable(test_net_io_uring_zc tests/test_net_io_uring_zc.cc)
    _sluice_net_configure_exe(test_net_io_uring_zc)
    add_test(NAME test_net_io_uring_zc COMMAND test_net_io_uring_zc)
    set_tests_properties(test_net_io_uring_zc PROPERTIES LABELS "mod_net" TIMEOUT 60)

    add_executable(test_net_cancel_close_stress tests/test_net_cancel_close_stress.cc)
    _sluice_net_configure_exe(test_net_cancel_close_stress)
    add_test(NAME test_net_cancel_close_stress COMMAND test_net_cancel_close_stress)
    set_tests_properties(test_net_cancel_close_stress PROPERTIES LABELS "mod_net" TIMEOUT 120)

    add_executable(test_net_bio_transport tests/test_net_bio_transport.cc)
    _sluice_net_configure_exe(test_net_bio_transport)
    add_test(NAME test_net_bio_transport COMMAND test_net_bio_transport)
    set_tests_properties(test_net_bio_transport PROPERTIES LABELS "mod_net" TIMEOUT 60)

    add_executable(test_net_v140_features tests/test_net_v140_features.cc)
    _sluice_net_configure_exe(test_net_v140_features)
    add_test(NAME test_net_v140_features COMMAND test_net_v140_features)
    set_tests_properties(test_net_v140_features PROPERTIES LABELS "mod_net" TIMEOUT 120)

    add_executable(test_net_tcp_pool tests/test_net_tcp_pool.cc)
    _sluice_net_configure_exe(test_net_tcp_pool)
    add_test(NAME test_net_tcp_pool COMMAND test_net_tcp_pool)
    set_tests_properties(test_net_tcp_pool PROPERTIES LABELS "mod_net" TIMEOUT 120)

    if(CMAKE_SYSTEM_NAME STREQUAL "Linux")
        add_executable(test_net_io_uring_modern tests/test_net_io_uring_modern.cc)
        _sluice_net_configure_exe(test_net_io_uring_modern)
        add_test(NAME test_net_io_uring_modern COMMAND test_net_io_uring_modern)
        set_tests_properties(test_net_io_uring_modern PROPERTIES LABELS "mod_net" TIMEOUT 120)

        add_executable(test_net_io_uring_multishot tests/test_net_io_uring_multishot.cc)
        _sluice_net_configure_exe(test_net_io_uring_multishot)
        add_test(NAME test_net_io_uring_multishot COMMAND test_net_io_uring_multishot)
        set_tests_properties(test_net_io_uring_multishot PROPERTIES LABELS "mod_net" TIMEOUT 120)

        add_executable(test_net_uring_high_max_fds tests/test_net_uring_high_max_fds.cc)
        _sluice_net_configure_exe(test_net_uring_high_max_fds)
        add_test(NAME test_net_uring_high_max_fds COMMAND test_net_uring_high_max_fds)
        set_tests_properties(test_net_uring_high_max_fds PROPERTIES LABELS "mod_net" TIMEOUT 120)

        add_executable(test_net_v170_uring_deep tests/test_net_v170_uring_deep.cc)
        _sluice_net_configure_exe(test_net_v170_uring_deep)
        add_test(NAME test_net_v170_uring_deep COMMAND test_net_v170_uring_deep)
        set_tests_properties(test_net_v170_uring_deep PROPERTIES LABELS "mod_net" TIMEOUT 120)

        add_executable(net_linux_backend_bench benchmarks/net_linux_backend_bench.cc)
        _sluice_net_configure_exe(net_linux_backend_bench)
        add_test(NAME test_net_linux_backend_bench_smoke COMMAND net_linux_backend_bench --smoke)
        set_tests_properties(test_net_linux_backend_bench_smoke PROPERTIES LABELS "mod_net" TIMEOUT 60)

        add_executable(net_uring_burst_bench benchmarks/net_uring_burst_bench.cc)
        _sluice_net_configure_exe(net_uring_burst_bench)
        add_test(NAME test_net_uring_burst_bench_smoke COMMAND net_uring_burst_bench --smoke)
        set_tests_properties(test_net_uring_burst_bench_smoke PROPERTIES LABELS "mod_net" TIMEOUT 60)
    endif()

    find_package(Python3 COMPONENTS Interpreter)
    if(Python3_FOUND)
        add_test(
            NAME test_net_header_hygiene
            COMMAND "${Python3_EXECUTABLE}"
                    "${CMAKE_CURRENT_SOURCE_DIR}/tests/check_net_includes.py"
        )
        set_tests_properties(test_net_header_hygiene PROPERTIES LABELS "mod_net" TIMEOUT 30)

        add_test(
            NAME test_net_formal_op_lifecycle
            COMMAND "${Python3_EXECUTABLE}"
                    "${CMAKE_CURRENT_SOURCE_DIR}/formal/check_net_op_lifecycle.py"
                    --self-test
        )
        set_tests_properties(test_net_formal_op_lifecycle PROPERTIES LABELS "mod_net" TIMEOUT 30)

        add_test(
            NAME test_net_formal_tcp_pool
            COMMAND "${Python3_EXECUTABLE}"
                    "${CMAKE_CURRENT_SOURCE_DIR}/formal/check_net_tcp_pool.py"
                    --self-test
        )
        set_tests_properties(test_net_formal_tcp_pool PROPERTIES LABELS "mod_net" TIMEOUT 30)
    endif()
endif()
