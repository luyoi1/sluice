cmake_minimum_required(VERSION 3.18)
project(sluice_cross_lib_benchmarks LANGUAGES CXX)

# Standalone, completely isolated cross-library benchmark project.
# Never added to the root Sluice CMakeLists.txt so Sluice's default zero-dependency
# build remains 100% untouched.

set(SLUICE_SOURCE_DIR "${CMAKE_CURRENT_SOURCE_DIR}/../.." CACHE PATH "Path to Sluice repository root")
set(SLUICE_BUILD_DIR "" CACHE PATH "Path to a built Sluice directory containing libsluice")
set(SLUICE_NET_BUILD_DIR "" CACHE PATH "Optional path to a built Sluice directory containing modules/net/libsluice_net")
set(ASIO_INCLUDE_DIR "" CACHE PATH "Optional path to standalone Asio include directory")
set(LIBUV_INCLUDE_DIR "" CACHE PATH "Optional path to libuv include directory")
set(LIBUV_LIBRARY "" CACHE FILEPATH "Optional path to libuv static/shared library")
set(STDEXEC_INCLUDE_DIR "" CACHE PATH "Optional path to NVIDIA/stdexec include directory")

find_package(Threads REQUIRED)

if(NOT SLUICE_BUILD_DIR)
    message(FATAL_ERROR "SLUICE_BUILD_DIR must be set (e.g. -DSLUICE_BUILD_DIR=/tmp/sluice-w2-gcc-full)")
endif()

find_library(SLUICE_CORE_LIB
    NAMES sluice libsluice
    PATHS "${SLUICE_BUILD_DIR}"
    NO_DEFAULT_PATH
    REQUIRED
)

set(_net_search_dirs "${SLUICE_BUILD_DIR}/modules/net")
if(SLUICE_NET_BUILD_DIR)
    list(PREPEND _net_search_dirs "${SLUICE_NET_BUILD_DIR}/modules/net" "${SLUICE_NET_BUILD_DIR}")
endif()
find_library(SLUICE_NET_LIB
    NAMES sluice_net libsluice_net
    PATHS ${_net_search_dirs}
    NO_DEFAULT_PATH
)

# ---------------------------------------------------------------------------
# Suite 1: Mixed Fast/Slow + Hard Byte Budget + Ordered Commit (Sluice vs Asio)
# ---------------------------------------------------------------------------
add_executable(suite1_mixed_backpressure_bench
    "${CMAKE_CURRENT_SOURCE_DIR}/suite1_mixed_backpressure_bench.cc"
    "${SLUICE_SOURCE_DIR}/tests/test_v02_alloc_interpose.cc"
)
target_include_directories(suite1_mixed_backpressure_bench PRIVATE
    "${SLUICE_SOURCE_DIR}/include"
)
target_link_libraries(suite1_mixed_backpressure_bench PRIVATE
    "${SLUICE_CORE_LIB}"
    Threads::Threads
    ${CMAKE_DL_LIBS}
)
set_target_properties(suite1_mixed_backpressure_bench PROPERTIES
    CXX_STANDARD 17
    CXX_STANDARD_REQUIRED ON
    CXX_EXTENSIONS OFF
    ENABLE_EXPORTS ON
    BUILD_RPATH "${SLUICE_BUILD_DIR}"
)
target_compile_options(suite1_mixed_backpressure_bench PRIVATE -Wall -Wextra -O2)

if(ASIO_INCLUDE_DIR AND EXISTS "${ASIO_INCLUDE_DIR}/asio.hpp")
    target_include_directories(suite1_mixed_backpressure_bench SYSTEM PRIVATE "${ASIO_INCLUDE_DIR}")
    target_compile_definitions(suite1_mixed_backpressure_bench PRIVATE
        SLUICE_CROSS_HAS_ASIO=1
        ASIO_STANDALONE=1
        ASIO_NO_DEPRECATED=1
    )
    message(STATUS "[cross_lib] Suite 1: Standalone Asio ENABLED (${ASIO_INCLUDE_DIR})")
else()
    target_compile_definitions(suite1_mixed_backpressure_bench PRIVATE SLUICE_CROSS_HAS_ASIO=0)
    message(STATUS "[cross_lib] Suite 1: Standalone Asio disabled (ASIO_INCLUDE_DIR not set)")
endif()

# ---------------------------------------------------------------------------
# Suite 2: 4 KiB & 64 KiB Loopback Echo (Sluice modules/net io_uring vs libuv)
# ---------------------------------------------------------------------------
if(SLUICE_NET_LIB OR (LIBUV_INCLUDE_DIR AND LIBUV_LIBRARY))
    add_executable(suite2_net_echo_bench
        "${CMAKE_CURRENT_SOURCE_DIR}/suite2_net_echo_bench.cc"
    )
    target_include_directories(suite2_net_echo_bench PRIVATE
        "${SLUICE_SOURCE_DIR}/include"
        "${SLUICE_SOURCE_DIR}/modules/net/include"
    )
    target_link_libraries(suite2_net_echo_bench PRIVATE
        "${SLUICE_CORE_LIB}"
        Threads::Threads
    )
    set(_suite2_rpath "${SLUICE_BUILD_DIR}")
    if(SLUICE_NET_LIB)
        get_filename_component(_net_dir "${SLUICE_NET_LIB}" DIRECTORY)
        list(APPEND _suite2_rpath "${_net_dir}")
        target_link_libraries(suite2_net_echo_bench PRIVATE "${SLUICE_NET_LIB}")
        target_compile_definitions(suite2_net_echo_bench PRIVATE SLUICE_CROSS_HAS_NET=1)
        message(STATUS "[cross_lib] Suite 2: Sluice::net ENABLED (${SLUICE_NET_LIB})")
    else()
        target_compile_definitions(suite2_net_echo_bench PRIVATE SLUICE_CROSS_HAS_NET=0)
    endif()
    if(LIBUV_INCLUDE_DIR AND LIBUV_LIBRARY AND EXISTS "${LIBUV_INCLUDE_DIR}/uv.h")
        target_include_directories(suite2_net_echo_bench SYSTEM PRIVATE "${LIBUV_INCLUDE_DIR}")
        target_link_libraries(suite2_net_echo_bench PRIVATE "${LIBUV_LIBRARY}")
        target_compile_definitions(suite2_net_echo_bench PRIVATE SLUICE_CROSS_HAS_LIBUV=1)
        message(STATUS "[cross_lib] Suite 2: libuv ENABLED (${LIBUV_LIBRARY})")
    else()
        target_compile_definitions(suite2_net_echo_bench PRIVATE SLUICE_CROSS_HAS_LIBUV=0)
    endif()
    set_target_properties(suite2_net_echo_bench PROPERTIES
        CXX_STANDARD 20
        CXX_STANDARD_REQUIRED ON
        CXX_EXTENSIONS OFF
        BUILD_RPATH "${_suite2_rpath}"
    )
    target_compile_options(suite2_net_echo_bench PRIVATE -Wall -Wextra -O2 -fno-exceptions -fno-rtti)
endif()

# ---------------------------------------------------------------------------
# Suite 3: C++26 Sender Scheduling Overhead (Sluice M0, Sluice M1, stdexec)
# ---------------------------------------------------------------------------
add_executable(suite3_sender_sluice_m0
    "${CMAKE_CURRENT_SOURCE_DIR}/suite3_sender_bench.cc"
)
target_include_directories(suite3_sender_sluice_m0 PRIVATE "${SLUICE_SOURCE_DIR}/include")
target_link_libraries(suite3_sender_sluice_m0 PRIVATE "${SLUICE_CORE_LIB}" Threads::Threads)
target_compile_definitions(suite3_sender_sluice_m0 PRIVATE
    SUITE3_MODE=0
    SLUICE_EXEC_STD_INTEROP=0
)
set_target_properties(suite3_sender_sluice_m0 PROPERTIES
    CXX_STANDARD 20
    CXX_STANDARD_REQUIRED ON
    CXX_EXTENSIONS OFF
    BUILD_RPATH "${SLUICE_BUILD_DIR}"
)
target_compile_options(suite3_sender_sluice_m0 PRIVATE -Wall -Wextra -O2 -fno-exceptions -fno-rtti)

if(STDEXEC_INCLUDE_DIR AND EXISTS "${STDEXEC_INCLUDE_DIR}/stdexec/execution.hpp")
    add_executable(suite3_sender_sluice_m1
        "${CMAKE_CURRENT_SOURCE_DIR}/suite3_sender_bench.cc"
    )
    target_include_directories(suite3_sender_sluice_m1 PRIVATE "${SLUICE_SOURCE_DIR}/include")
    target_include_directories(suite3_sender_sluice_m1 SYSTEM PRIVATE "${STDEXEC_INCLUDE_DIR}")
    target_link_libraries(suite3_sender_sluice_m1 PRIVATE "${SLUICE_CORE_LIB}" Threads::Threads)
    target_compile_definitions(suite3_sender_sluice_m1 PRIVATE
        SUITE3_MODE=1
        SLUICE_EXEC_STD_INTEROP=1
    )
    set_target_properties(suite3_sender_sluice_m1 PROPERTIES
        CXX_STANDARD 20
        CXX_STANDARD_REQUIRED ON
        CXX_EXTENSIONS OFF
        BUILD_RPATH "${SLUICE_BUILD_DIR}"
    )
    target_compile_options(suite3_sender_sluice_m1 PRIVATE -Wall -Wextra -O2)

    add_executable(suite3_sender_stdexec
        "${CMAKE_CURRENT_SOURCE_DIR}/suite3_sender_bench.cc"
    )
    target_include_directories(suite3_sender_stdexec SYSTEM PRIVATE "${STDEXEC_INCLUDE_DIR}")
    target_link_libraries(suite3_sender_stdexec PRIVATE Threads::Threads)
    target_compile_definitions(suite3_sender_stdexec PRIVATE SUITE3_MODE=2)
    set_target_properties(suite3_sender_stdexec PROPERTIES
        CXX_STANDARD 20
        CXX_STANDARD_REQUIRED ON
        CXX_EXTENSIONS OFF
    )
    target_compile_options(suite3_sender_stdexec PRIVATE -Wall -Wextra -O2)
    message(STATUS "[cross_lib] Suite 3: NVIDIA/stdexec ENABLED (${STDEXEC_INCLUDE_DIR})")
else()
    message(STATUS "[cross_lib] Suite 3: NVIDIA/stdexec disabled (STDEXEC_INCLUDE_DIR not set)")
endif()
