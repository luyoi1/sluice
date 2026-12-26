# Opt-in shared-memory zero-copy IPC module (Sluice::ipc).
# Zero core ABI impact; links strictly against public Sluice::cxx and Threads::Threads.

include(GNUInstallDirs)
include(CheckSymbolExists)
include(CheckLibraryExists)

if(SLUICE_BUILD_SHARED)
    add_library(sluice_ipc SHARED)
    target_compile_definitions(sluice_ipc PRIVATE SLUICE_IPC_BUILDING_DLL=1)
else()
    add_library(sluice_ipc STATIC)
    target_compile_definitions(sluice_ipc PUBLIC SLUICE_IPC_STATIC=1)
endif()

add_library(Sluice::ipc ALIAS sluice_ipc)

target_sources(sluice_ipc
    PRIVATE
        src/shm_region.cc
        src/shm_ring.cc
        src/shm_slab.cc
        src/peer_liveness.cc
        src/handshake.cc
        src/wake_channel.cc
        src/native_wake.cc
        src/ipc_c.cc
)

if(SLUICE_BUILD_SHARED)
    if(WIN32 AND MSVC)
        target_sources(sluice_ipc PRIVATE "${CMAKE_CURRENT_SOURCE_DIR}/cmake/sluice_ipc.def")
        set_property(TARGET sluice_ipc APPEND PROPERTY
            LINK_DEPENDS "${CMAKE_CURRENT_SOURCE_DIR}/cmake/sluice_ipc.def"
        )
    elseif(UNIX AND NOT APPLE)
        target_link_options(sluice_ipc PRIVATE
            "-Wl,--version-script=${CMAKE_CURRENT_SOURCE_DIR}/cmake/sluice_ipc.lds"
        )
        set_property(TARGET sluice_ipc APPEND PROPERTY
            LINK_DEPENDS "${CMAKE_CURRENT_SOURCE_DIR}/cmake/sluice_ipc.lds"
        )
    endif()
endif()

target_include_directories(sluice_ipc
    PUBLIC
        $<BUILD_INTERFACE:${CMAKE_CURRENT_SOURCE_DIR}/include>
        $<INSTALL_INTERFACE:${CMAKE_INSTALL_INCLUDEDIR}>
    PRIVATE
        ${CMAKE_CURRENT_SOURCE_DIR}/src
)

target_compile_features(sluice_ipc PUBLIC cxx_std_17)
target_link_libraries(sluice_ipc
    PUBLIC
        Sluice::cxx
    PRIVATE
        Threads::Threads
)

if(SLUICE_ENABLE_USDT AND CMAKE_SYSTEM_NAME STREQUAL "Linux")
    target_compile_definitions(sluice_ipc PUBLIC SLUICE_ENABLE_USDT=1)
    if(EXISTS "${CMAKE_CURRENT_SOURCE_DIR}/../telemetry/include/sluice/telemetry/module_usdt.hpp")
        target_include_directories(sluice_ipc PRIVATE "${CMAKE_CURRENT_SOURCE_DIR}/../telemetry/include")
    endif()
endif()

set(_sluice_ipc_needs_rt FALSE)
if(UNIX AND NOT APPLE)
    check_symbol_exists(shm_open "sys/mman.h;fcntl.h" SLUICE_IPC_SHM_OPEN_IN_LIBC)
    if(NOT SLUICE_IPC_SHM_OPEN_IN_LIBC)
        check_library_exists(rt shm_open "" SLUICE_IPC_SHM_OPEN_IN_RT)
        if(SLUICE_IPC_SHM_OPEN_IN_RT)
            target_link_libraries(sluice_ipc PRIVATE rt)
            set(_sluice_ipc_needs_rt TRUE)
        endif()
    endif()
endif()

set_target_properties(sluice_ipc PROPERTIES
    CXX_STANDARD 17
    CXX_STANDARD_REQUIRED ON
    CXX_EXTENSIONS OFF
    CXX_VISIBILITY_PRESET hidden
    VISIBILITY_INLINES_HIDDEN ON
    POSITION_INDEPENDENT_CODE ON
    OUTPUT_NAME sluice_ipc
)

if(SLUICE_BUILD_SHARED)
    set_target_properties(sluice_ipc PROPERTIES
        VERSION ${PROJECT_VERSION}
        SOVERSION 1
    )
endif()

if(APPLE AND SLUICE_BUILD_SHARED)
    set_target_properties(sluice_ipc PROPERTIES
        MACHO_COMPATIBILITY_VERSION 1.0.0
        MACHO_CURRENT_VERSION 1.2.0
        INSTALL_NAME_DIR "@rpath"
    )
endif()

if(MSVC)
    target_compile_options(sluice_ipc PRIVATE /W4 /WX /wd4324 /utf-8 /EHs-c- /GR- /D_HAS_EXCEPTIONS=0)
    target_compile_definitions(sluice_ipc PRIVATE WIN32_LEAN_AND_MEAN NOMINMAX _HAS_EXCEPTIONS=0)
else()
    target_compile_options(sluice_ipc PRIVATE -Wall -Wextra -Wpedantic -Werror -fno-exceptions -fno-rtti)
    if(WIN32)
        target_compile_definitions(sluice_ipc PRIVATE WIN32_LEAN_AND_MEAN NOMINMAX)
    endif()
endif()

# Standard install/export (SluiceTargets-ipc.cmake & sluice-ipc.pc).
if(COMMAND sluice_install_module)
    set(_sluice_ipc_pc_args)
    if(NOT SLUICE_BUILD_SHARED)
        list(APPEND _sluice_ipc_pc_args EXTRA_CFLAGS "-DSLUICE_IPC_STATIC=1")
    endif()
    if(_sluice_ipc_needs_rt)
        list(APPEND _sluice_ipc_pc_args LIBS_PRIVATE "-lrt")
    endif()
    sluice_install_module(
        NAME ipc
        TARGET sluice_ipc
        PC_NAME ipc
        ${_sluice_ipc_pc_args}
        DESCRIPTION "Optional shared-memory zero-copy SPSC ring and ByteGate/OrderedCommitter IPC bridge for Sluice"
    )
else()
    set_target_properties(sluice_ipc PROPERTIES EXPORT_NAME ipc)
endif()

if(SLUICE_BUILD_TESTS OR SLUICE_BUILD_BENCHMARKS)
    add_executable(ipc_ring_bench benchmarks/ipc_ring_bench.cc)
    target_link_libraries(ipc_ring_bench PRIVATE Sluice::ipc Threads::Threads)
    set_target_properties(ipc_ring_bench PROPERTIES
        CXX_STANDARD 17
        CXX_STANDARD_REQUIRED ON
        CXX_EXTENSIONS OFF
    )
    if(MSVC)
        target_compile_options(ipc_ring_bench PRIVATE /W4 /WX /wd4324 /utf-8 /EHs-c- /GR- /D_HAS_EXCEPTIONS=0)
    else()
        target_compile_options(ipc_ring_bench PRIVATE -Wall -Wextra -Wpedantic -Werror -fno-exceptions -fno-rtti)
    endif()
endif()

if(SLUICE_BUILD_TESTS)
    if(MSVC)
        set(_slc_ipc_test_opts /W4 /WX /wd4324 /utf-8 /EHs-c- /GR- /D_HAS_EXCEPTIONS=0 /D_CRT_SECURE_NO_WARNINGS)
    else()
        set(_slc_ipc_test_opts -Wall -Wextra -Wpedantic -Werror -fno-exceptions -fno-rtti)
    endif()

    function(_sluice_ipc_set_win_dll_path test_name)
        if(WIN32 AND SLUICE_BUILD_SHARED AND CMAKE_VERSION VERSION_GREATER_EQUAL "3.22")
            set_tests_properties(${test_name} PROPERTIES
                ENVIRONMENT_MODIFICATION
                    "PATH=path_list_prepend:$<TARGET_FILE_DIR:sluice_ipc>;PATH=path_list_prepend:$<TARGET_FILE_DIR:sluice>"
            )
        endif()
    endfunction()

    # Zero-alloc + SPSC ring stress + corrupted header defense
    add_executable(test_ipc_shm_ring
        tests/test_ipc_shm_ring.cc
        "${PROJECT_SOURCE_DIR}/tests/test_v02_alloc_interpose.cc"
    )
    target_link_libraries(test_ipc_shm_ring PRIVATE Sluice::ipc Threads::Threads)
    if(NOT WIN32)
        target_link_libraries(test_ipc_shm_ring PRIVATE ${CMAKE_DL_LIBS})
        set_target_properties(test_ipc_shm_ring PROPERTIES ENABLE_EXPORTS ON)
    endif()
    target_compile_definitions(test_ipc_shm_ring PRIVATE SLUICE_CXX_FORBID_HEAP_ALLOC=1)
    set_target_properties(test_ipc_shm_ring PROPERTIES
        CXX_STANDARD 17
        CXX_STANDARD_REQUIRED ON
        CXX_EXTENSIONS OFF
    )
    target_compile_options(test_ipc_shm_ring PRIVATE ${_slc_ipc_test_opts})
    add_test(NAME test_ipc_shm_ring COMMAND test_ipc_shm_ring)
    set_tests_properties(test_ipc_shm_ring PROPERTIES LABELS "mod_ipc" TIMEOUT 60)
    _sluice_ipc_set_win_dll_path(test_ipc_shm_ring)

    # Real POSIX fork() + memfd_create + shm_open multiprocess test
    add_executable(test_ipc_multiprocess tests/test_ipc_multiprocess.cc)
    target_link_libraries(test_ipc_multiprocess PRIVATE Sluice::ipc Threads::Threads)
    set_target_properties(test_ipc_multiprocess PROPERTIES
        CXX_STANDARD 17
        CXX_STANDARD_REQUIRED ON
        CXX_EXTENSIONS OFF
    )
    target_compile_options(test_ipc_multiprocess PRIVATE ${_slc_ipc_test_opts})
    add_test(NAME test_ipc_multiprocess COMMAND test_ipc_multiprocess)
    set_tests_properties(test_ipc_multiprocess PROPERTIES LABELS "mod_ipc" TIMEOUT 60)
    _sluice_ipc_set_win_dll_path(test_ipc_multiprocess)

    # IpcGateBridge + SLUICE_1.9 OrderedCommitter (complete_batch + watch_window_ex)
    add_executable(test_ipc_bridge tests/test_ipc_bridge.cc)
    target_link_libraries(test_ipc_bridge PRIVATE Sluice::ipc Threads::Threads)
    set_target_properties(test_ipc_bridge PROPERTIES
        CXX_STANDARD 17
        CXX_STANDARD_REQUIRED ON
        CXX_EXTENSIONS OFF
    )
    target_compile_options(test_ipc_bridge PRIVATE ${_slc_ipc_test_opts})
    add_test(NAME test_ipc_bridge COMMAND test_ipc_bridge)
    set_tests_properties(test_ipc_bridge PROPERTIES LABELS "mod_ipc" TIMEOUT 60)
    _sluice_ipc_set_win_dll_path(test_ipc_bridge)

    # Dual-mode untrusted shared-memory fuzz target (standalone CTest + libFuzzer)
    add_executable(test_ipc_fuzz_shm_ring fuzz/fuzz_shm_ring_untrusted.cc)
    target_include_directories(test_ipc_fuzz_shm_ring PRIVATE
        "${PROJECT_SOURCE_DIR}/tests/fuzz"
    )
    target_link_libraries(test_ipc_fuzz_shm_ring PRIVATE Sluice::ipc Threads::Threads)
    set_target_properties(test_ipc_fuzz_shm_ring PROPERTIES
        CXX_STANDARD 17
        CXX_STANDARD_REQUIRED ON
        CXX_EXTENSIONS OFF
    )
    target_compile_options(test_ipc_fuzz_shm_ring PRIVATE ${_slc_ipc_test_opts})
    add_test(NAME test_ipc_fuzz_shm_ring COMMAND test_ipc_fuzz_shm_ring)
    set_tests_properties(test_ipc_fuzz_shm_ring PROPERTIES LABELS "mod_ipc" TIMEOUT 60)
    _sluice_ipc_set_win_dll_path(test_ipc_fuzz_shm_ring)

    # Pure C99 (-std=c99 -Wall -Wextra -Werror) ABI & 29-symbol contract test
    add_executable(test_ipc_c99 tests/test_ipc_c99.c)
    target_link_libraries(test_ipc_c99 PRIVATE Sluice::ipc)
    set_target_properties(test_ipc_c99 PROPERTIES
        C_STANDARD 99
        C_STANDARD_REQUIRED ON
        C_EXTENSIONS OFF
    )
    if(MSVC)
        target_compile_options(test_ipc_c99 PRIVATE /W4 /WX /utf-8)
    else()
        target_compile_options(test_ipc_c99 PRIVATE -Wall -Wextra -Wpedantic -Werror)
    endif()
    add_test(NAME test_ipc_c99 COMMAND test_ipc_c99)
    set_tests_properties(test_ipc_c99 PROPERTIES LABELS "mod_ipc" TIMEOUT 60)
    _sluice_ipc_set_win_dll_path(test_ipc_c99)

    # v1.2.0 Line 3 liveness, OS SIGKILL probe, SCM_RIGHTS handshake, eventfd wake, Anti-HOL pump
    add_executable(test_ipc_v120 tests/test_ipc_v120.cc)
    target_link_libraries(test_ipc_v120 PRIVATE Sluice::ipc Threads::Threads)
    set_target_properties(test_ipc_v120 PROPERTIES
        CXX_STANDARD 17
        CXX_STANDARD_REQUIRED ON
        CXX_EXTENSIONS OFF
    )
    target_compile_options(test_ipc_v120 PRIVATE ${_slc_ipc_test_opts})
    add_test(NAME test_ipc_v120 COMMAND test_ipc_v120)
    set_tests_properties(test_ipc_v120 PROPERTIES LABELS "mod_ipc" TIMEOUT 60)
    _sluice_ipc_set_win_dll_path(test_ipc_v120)

    # Seam 3 C++ cross-language ShmRing + ShmHandshake driver (invoked by run_trilang_interop.py)
    add_executable(test_ipc_trilang_driver tests/test_ipc_trilang_driver.cc)
    target_link_libraries(test_ipc_trilang_driver PRIVATE Sluice::ipc Threads::Threads)
    set_target_properties(test_ipc_trilang_driver PROPERTIES
        CXX_STANDARD 17
        CXX_STANDARD_REQUIRED ON
        CXX_EXTENSIONS OFF
    )
    target_compile_options(test_ipc_trilang_driver PRIVATE ${_slc_ipc_test_opts})

    # v1.4.0 Contract A & B: ShmSlabPool + ShmCreditLedger + ShmShardedChannel + NativeWakeEvent + ShmRingNetBridge
    add_executable(test_ipc_slab_and_sharded tests/test_ipc_slab_and_sharded.cc)
    target_link_libraries(test_ipc_slab_and_sharded PRIVATE Sluice::ipc Threads::Threads)
    set_target_properties(test_ipc_slab_and_sharded PROPERTIES
        CXX_STANDARD 17
        CXX_STANDARD_REQUIRED ON
        CXX_EXTENSIONS OFF
    )
    target_compile_options(test_ipc_slab_and_sharded PRIVATE ${_slc_ipc_test_opts})
    add_test(NAME test_ipc_slab_and_sharded COMMAND test_ipc_slab_and_sharded)
    set_tests_properties(test_ipc_slab_and_sharded PROPERTIES LABELS "mod_ipc" TIMEOUT 60)
    _sluice_ipc_set_win_dll_path(test_ipc_slab_and_sharded)

    # Seam 2 Net x IPC integration tests (conditionally enabled only when sluice_net is built;
    # Sluice::ipc itself maintains ZERO link dependency on Sluice::net).
    if(TARGET sluice_net)
        add_executable(test_ipc_net_seam2 tests/test_ipc_net_seam2.cc)
        target_link_libraries(test_ipc_net_seam2 PRIVATE Sluice::ipc Sluice::net Threads::Threads)
        set_target_properties(test_ipc_net_seam2 PROPERTIES
            CXX_STANDARD 20
            CXX_STANDARD_REQUIRED ON
            CXX_EXTENSIONS OFF
        )
        target_compile_options(test_ipc_net_seam2 PRIVATE ${_slc_ipc_test_opts})
        add_test(NAME test_ipc_net_seam2 COMMAND test_ipc_net_seam2)
        set_tests_properties(test_ipc_net_seam2 PROPERTIES LABELS "mod_ipc;mod_net" TIMEOUT 60)
        _sluice_ipc_set_win_dll_path(test_ipc_net_seam2)

        add_executable(test_ipc_uring_futex_64ring tests/test_ipc_uring_futex_64ring.cc)
        target_link_libraries(test_ipc_uring_futex_64ring PRIVATE Sluice::ipc Sluice::net Threads::Threads)
        set_target_properties(test_ipc_uring_futex_64ring PROPERTIES
            CXX_STANDARD 20
            CXX_STANDARD_REQUIRED ON
            CXX_EXTENSIONS OFF
        )
        target_compile_options(test_ipc_uring_futex_64ring PRIVATE ${_slc_ipc_test_opts})
        add_test(NAME test_ipc_uring_futex_64ring COMMAND test_ipc_uring_futex_64ring)
        set_tests_properties(test_ipc_uring_futex_64ring PROPERTIES LABELS "mod_ipc;mod_net" TIMEOUT 60)
        _sluice_ipc_set_win_dll_path(test_ipc_uring_futex_64ring)
    endif()

    find_package(Python3 COMPONENTS Interpreter)
    if(Python3_FOUND)
        add_test(
            NAME test_ipc_includes
            COMMAND "${Python3_EXECUTABLE}"
                    "${CMAKE_CURRENT_SOURCE_DIR}/tests/check_ipc_includes.py"
        )
        set_tests_properties(test_ipc_includes PROPERTIES LABELS "mod_ipc" TIMEOUT 30)

        add_test(
            NAME test_ipc_formal_ring
            COMMAND "${Python3_EXECUTABLE}"
                    "${CMAKE_CURRENT_SOURCE_DIR}/formal/check_ipc_ring.py"
                    --run-self-test
        )
        set_tests_properties(test_ipc_formal_ring PROPERTIES LABELS "mod_ipc" TIMEOUT 30)

        if(SLUICE_BUILD_SHARED AND UNIX)
            add_test(
                NAME test_ipc_symbols
                COMMAND "${Python3_EXECUTABLE}"
                        "${CMAKE_CURRENT_SOURCE_DIR}/tests/check_ipc_symbols.py"
                        --ipc-lib "$<TARGET_FILE:sluice_ipc>"
                        --core-lib "$<TARGET_FILE:sluice>"
            )
            set_tests_properties(test_ipc_symbols PROPERTIES LABELS "mod_ipc" TIMEOUT 30)
        endif()
    endif()
endif()
