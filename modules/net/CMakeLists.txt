# Opt-in macOS kqueue networking module (Sluice::net)
# Zero modifications to core libsluice ABI/exports; depends strictly on public Sluice::cxx_coro.

include(GNUInstallDirs)

if(APPLE)
    set(_sluice_net_reactor_src src/kqueue_reactor.cc)
elseif(CMAKE_SYSTEM_NAME STREQUAL "Linux")
    set(SLUICE_NET_LINUX_BACKEND "EPOLL" CACHE STRING "Linux reactor backend for Sluice::net (AUTO|EPOLL|IO_URING)")
    set_property(CACHE SLUICE_NET_LINUX_BACKEND PROPERTY STRINGS AUTO EPOLL IO_URING)
    string(TOUPPER "${SLUICE_NET_LINUX_BACKEND}" _sluice_net_linux_backend_upper)
    if(_sluice_net_linux_backend_upper STREQUAL "IO_URING")
        if(NOT EXISTS "/usr/include/linux/io_uring.h")
            message(FATAL_ERROR "SLUICE_NET_LINUX_BACKEND=IO_URING requested but /usr/include/linux/io_uring.h was not found")
        endif()
        set(_sluice_net_reactor_src src/io_uring_reactor.cc)
    elseif(_sluice_net_linux_backend_upper STREQUAL "AUTO")
        if(EXISTS "/usr/include/linux/io_uring.h")
            set(_sluice_net_reactor_src src/io_uring_reactor.cc)
        else()
            set(_sluice_net_reactor_src src/epoll_reactor.cc)
        endif()
    elseif(_sluice_net_linux_backend_upper STREQUAL "EPOLL")
        set(_sluice_net_reactor_src src/epoll_reactor.cc)
    else()
        message(FATAL_ERROR "Invalid SLUICE_NET_LINUX_BACKEND='${SLUICE_NET_LINUX_BACKEND}' (expected AUTO, EPOLL, or IO_URING)")
    endif()
    message(STATUS "Sluice::net Linux backend: ${_sluice_net_linux_backend_upper} (${_sluice_net_reactor_src})")
else()
    message(FATAL_ERROR "Sluice::net currently supports macOS (kqueue) and Linux (epoll/eventfd or io_uring) backends")
endif()

set(_sluice_net_sources
    src/fork_guard_net.cc
    src/posix_socket.cc
    ${_sluice_net_reactor_src}
)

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

if(APPLE AND SLUICE_BUILD_SHARED)
    set_target_properties(sluice_net PROPERTIES INSTALL_NAME_DIR "@rpath")
endif()

target_include_directories(sluice_net
    PUBLIC
        $<BUILD_INTERFACE:${CMAKE_CURRENT_SOURCE_DIR}/include>
        $<INSTALL_INTERFACE:${CMAKE_INSTALL_INCLUDEDIR}>
    PRIVATE
        ${CMAKE_CURRENT_SOURCE_DIR}/src
)

target_compile_features(sluice_net PUBLIC cxx_std_20)
target_compile_options(sluice_net PRIVATE -fno-exceptions -fno-rtti -Wall -Wextra -Wpedantic -Werror)
target_link_libraries(sluice_net
    PUBLIC
        Sluice::cxx_coro
    PRIVATE
        Threads::Threads
)

if(COMMAND sluice_install_module)
    sluice_install_module(
        NAME net
        TARGET sluice_net
        PC_NAME net
        DESCRIPTION "Optional macOS kqueue / Linux epoll+eventfd networking module for Sluice (TcpListener, TcpStream, Uds, Udp, ByteGate leased I/O, MANUAL_PULL ordered egress, SLUICE_1.7 timeouts)"
    )
endif()

function(_sluice_net_configure_exe tgt)
    target_link_libraries(${tgt} PRIVATE Sluice::net Threads::Threads)
    set_target_properties(${tgt} PROPERTIES
        CXX_STANDARD 20
        CXX_STANDARD_REQUIRED ON
        CXX_EXTENSIONS OFF
    )
    target_compile_options(${tgt} PRIVATE -fno-exceptions -fno-rtti -Wall -Wextra -Wpedantic -Werror)
    if(COMMAND sluice_apply_coro_ubsan_workaround)
        sluice_apply_coro_ubsan_workaround(${tgt})
    endif()
endfunction()

if(SLUICE_BUILD_EXAMPLES)
    add_executable(net_leased_echo_server examples/net_leased_echo_server.cc)
    _sluice_net_configure_exe(net_leased_echo_server)
endif()

if(SLUICE_BUILD_TESTS)
    add_executable(test_net_kqueue_unit tests/test_net_kqueue_unit.cc)
    _sluice_net_configure_exe(test_net_kqueue_unit)
    add_test(NAME test_net_kqueue_unit COMMAND test_net_kqueue_unit)
    set_tests_properties(test_net_kqueue_unit PROPERTIES LABELS "mod_net" TIMEOUT 60)

    add_executable(test_net_noexcept_zero_alloc
        tests/test_net_noexcept_zero_alloc.cc
        "${PROJECT_SOURCE_DIR}/tests/test_v02_alloc_interpose.cc"
    )
    _sluice_net_configure_exe(test_net_noexcept_zero_alloc)
    target_compile_definitions(test_net_noexcept_zero_alloc PRIVATE SLUICE_CXX_FORBID_HEAP_ALLOC=1)
    target_link_libraries(test_net_noexcept_zero_alloc PRIVATE ${CMAKE_DL_LIBS})
    set_target_properties(test_net_noexcept_zero_alloc PROPERTIES ENABLE_EXPORTS ON)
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

    if(CMAKE_SYSTEM_NAME STREQUAL "Linux")
        add_executable(test_net_uring_high_max_fds tests/test_net_uring_high_max_fds.cc)
        _sluice_net_configure_exe(test_net_uring_high_max_fds)
        add_test(NAME test_net_uring_high_max_fds COMMAND test_net_uring_high_max_fds)
        set_tests_properties(test_net_uring_high_max_fds PROPERTIES LABELS "mod_net" TIMEOUT 120)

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
    endif()
endif()
