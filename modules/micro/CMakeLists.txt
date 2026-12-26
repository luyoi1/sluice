# Opt-in ultra-low-latency work-stealing & sharded byte-cache module (Sluice::micro).
# Zero core ABI impact; links strictly against public Sluice::cxx and Threads::Threads.

include(GNUInstallDirs)

if(SLUICE_BUILD_SHARED)
    add_library(sluice_micro SHARED)
    target_compile_definitions(sluice_micro PRIVATE SLUICE_MICRO_BUILDING_DLL=1)
else()
    add_library(sluice_micro STATIC)
    target_compile_definitions(sluice_micro PUBLIC SLUICE_MICRO_STATIC=1)
endif()

add_library(Sluice::micro ALIAS sluice_micro)

target_sources(sluice_micro
    PRIVATE
        src/micro_fork_guard.cc
        src/micro_pool.cc
        src/sharded_byte_cache.cc
)

target_include_directories(sluice_micro
    PUBLIC
        $<BUILD_INTERFACE:${CMAKE_CURRENT_SOURCE_DIR}/include>
        $<INSTALL_INTERFACE:${CMAKE_INSTALL_INCLUDEDIR}>
    PRIVATE
        ${CMAKE_CURRENT_SOURCE_DIR}/src
)

target_compile_features(sluice_micro PUBLIC cxx_std_17)
target_link_libraries(sluice_micro
    PUBLIC
        Sluice::cxx
    PRIVATE
        Threads::Threads
)

if(SLUICE_ENABLE_USDT AND CMAKE_SYSTEM_NAME STREQUAL "Linux")
    target_compile_definitions(sluice_micro PRIVATE SLUICE_ENABLE_USDT=1)
    if(EXISTS "${CMAKE_CURRENT_SOURCE_DIR}/../telemetry/include/sluice/telemetry/module_usdt.hpp")
        target_include_directories(sluice_micro PRIVATE "${CMAKE_CURRENT_SOURCE_DIR}/../telemetry/include")
    endif()
endif()

set_target_properties(sluice_micro PROPERTIES
    CXX_STANDARD 17
    CXX_STANDARD_REQUIRED ON
    CXX_EXTENSIONS OFF
    CXX_VISIBILITY_PRESET hidden
    VISIBILITY_INLINES_HIDDEN ON
    POSITION_INDEPENDENT_CODE ON
    OUTPUT_NAME sluice_micro
)

if(APPLE AND SLUICE_BUILD_SHARED)
    set_target_properties(sluice_micro PROPERTIES
        INSTALL_NAME_DIR "@rpath"
    )
endif()

if(MSVC)
    target_compile_options(sluice_micro PRIVATE /W4 /WX /wd4324 /utf-8 /EHs-c- /GR- /D_HAS_EXCEPTIONS=0)
    target_compile_definitions(sluice_micro PRIVATE WIN32_LEAN_AND_MEAN NOMINMAX _HAS_EXCEPTIONS=0 _WIN32_WINNT=0x0A00)
else()
    target_compile_options(sluice_micro PRIVATE -Wall -Wextra -Wpedantic -Werror -fno-exceptions -fno-rtti)
    if(WIN32)
        target_compile_definitions(sluice_micro PRIVATE WIN32_LEAN_AND_MEAN NOMINMAX _WIN32_WINNT=0x0A00)
    endif()
endif()

# Synchronize OS wait-on-address linkage on Windows
if(WIN32)
    target_link_libraries(sluice_micro PRIVATE Synchronization)
endif()

# Standard install/export (controls SluiceTargets-micro.cmake & sluice-micro.pc).
# Do NOT pass -Wl,-exported_symbols_list with unmangled C++ names on macOS;
# shared visibility is enforced via CXX_VISIBILITY_PRESET hidden + SLUICE_MICRO_API.
if(COMMAND sluice_install_module)
    set(_sluice_micro_pc_args)
    if(NOT SLUICE_BUILD_SHARED)
        list(APPEND _sluice_micro_pc_args EXTRA_CFLAGS "-DSLUICE_MICRO_STATIC=1")
    endif()
    if(WIN32)
        list(APPEND _sluice_micro_pc_args LIBS_PRIVATE "-lsynchronization")
    endif()
    sluice_install_module(
        NAME micro
        TARGET sluice_micro
        PC_NAME micro
        ${_sluice_micro_pc_args}
        DESCRIPTION "Optional ultra-low-latency Chase-Lev work-stealing pool and sharded ByteGate cache for Sluice"
    )
else()
    set_target_properties(sluice_micro PROPERTIES EXPORT_NAME micro)
endif()

if(SLUICE_BUILD_TESTS)
    if(MSVC)
        set(_slc_micro_test_opts /W4 /WX /wd4324 /utf-8 /EHs-c- /GR- /D_HAS_EXCEPTIONS=0)
    else()
        set(_slc_micro_test_opts -Wall -Wextra -Wpedantic -Werror -fno-exceptions -fno-rtti)
    endif()

    function(_sluice_micro_set_win_dll_path test_name)
        if(WIN32 AND SLUICE_BUILD_SHARED AND CMAKE_VERSION VERSION_GREATER_EQUAL "3.22")
            set_tests_properties(${test_name} PROPERTIES
                ENVIRONMENT_MODIFICATION
                    "PATH=path_list_prepend:$<TARGET_FILE_DIR:sluice_micro>;PATH=path_list_prepend:$<TARGET_FILE_DIR:sluice>"
            )
        endif()
    endfunction()

    function(_sluice_micro_add_test tgt src)
        add_executable(${tgt} "${src}")
        target_link_libraries(${tgt} PRIVATE Sluice::micro Threads::Threads)
        set_target_properties(${tgt} PROPERTIES
            CXX_STANDARD 17
            CXX_STANDARD_REQUIRED ON
            CXX_EXTENSIONS OFF
        )
        target_compile_options(${tgt} PRIVATE ${_slc_micro_test_opts})
        add_test(NAME ${tgt} COMMAND ${tgt})
        set_tests_properties(${tgt} PROPERTIES LABELS "mod_micro" TIMEOUT 60)
        _sluice_micro_set_win_dll_path(${tgt})
    endfunction()

    _sluice_micro_add_test(test_micro_deque tests/test_micro_deque.cc)
    _sluice_micro_add_test(test_micro_park_stress tests/test_micro_park_stress.cc)
    _sluice_micro_add_test(test_micro_sharded_gate tests/test_micro_sharded_gate.cc)
    _sluice_micro_add_test(test_micro_bridge_safety tests/test_micro_bridge_safety.cc)
    _sluice_micro_add_test(test_micro_v120_scalability tests/test_micro_v120_scalability.cc)
    _sluice_micro_add_test(test_micro_v130_batch_release tests/test_micro_v130_batch_release.cc)

    add_executable(test_micro_fork_guard_no_getpid tests/test_micro_fork_guard_no_getpid.cc)
    target_link_libraries(test_micro_fork_guard_no_getpid PRIVATE Sluice::micro Threads::Threads)
    set_target_properties(test_micro_fork_guard_no_getpid PROPERTIES
        CXX_STANDARD 17
        CXX_STANDARD_REQUIRED ON
        CXX_EXTENSIONS OFF
    )
    if(NOT WIN32)
        target_link_libraries(test_micro_fork_guard_no_getpid PRIVATE ${CMAKE_DL_LIBS})
        set_target_properties(test_micro_fork_guard_no_getpid PROPERTIES ENABLE_EXPORTS ON)
    endif()
    target_compile_options(test_micro_fork_guard_no_getpid PRIVATE ${_slc_micro_test_opts})
    add_test(NAME test_micro_fork_guard_no_getpid COMMAND test_micro_fork_guard_no_getpid)
    set_tests_properties(test_micro_fork_guard_no_getpid PROPERTIES LABELS "mod_micro" TIMEOUT 60)
    _sluice_micro_set_win_dll_path(test_micro_fork_guard_no_getpid)

    # Zero-alloc verification with -DSLUICE_CXX_FORBID_HEAP_ALLOC=1 and malloc interposition
    add_executable(test_micro_pool_zero_alloc
        tests/test_micro_pool_zero_alloc.cc
        "${PROJECT_SOURCE_DIR}/tests/test_v02_alloc_interpose.cc"
    )
    target_link_libraries(test_micro_pool_zero_alloc PRIVATE Sluice::micro Threads::Threads ${CMAKE_DL_LIBS})
    target_compile_definitions(test_micro_pool_zero_alloc PRIVATE SLUICE_CXX_FORBID_HEAP_ALLOC=1)
    set_target_properties(test_micro_pool_zero_alloc PROPERTIES
        CXX_STANDARD 17
        CXX_STANDARD_REQUIRED ON
        CXX_EXTENSIONS OFF
        ENABLE_EXPORTS ON
    )
    if(DEFINED SLUICE_CXX_NOEXCEPT_COMPILE_OPTIONS)
        target_compile_options(test_micro_pool_zero_alloc PRIVATE ${SLUICE_CXX_NOEXCEPT_COMPILE_OPTIONS})
    else()
        target_compile_options(test_micro_pool_zero_alloc PRIVATE ${_slc_micro_test_opts})
    endif()
    add_test(NAME test_micro_pool_zero_alloc COMMAND test_micro_pool_zero_alloc)
    set_tests_properties(test_micro_pool_zero_alloc PROPERTIES LABELS "mod_micro" TIMEOUT 60)
    _sluice_micro_set_win_dll_path(test_micro_pool_zero_alloc)

    # C++20 zero-alloc CoroCqDispatcher offload bridge test
    add_executable(test_micro_coro_offload tests/test_micro_coro_offload.cc)
    target_link_libraries(test_micro_coro_offload PRIVATE Sluice::micro Sluice::cxx_coro Threads::Threads)
    target_compile_definitions(test_micro_coro_offload PRIVATE SLUICE_CXX_FORBID_HEAP_ALLOC=1)
    set_target_properties(test_micro_coro_offload PROPERTIES
        CXX_STANDARD 20
        CXX_STANDARD_REQUIRED ON
        CXX_EXTENSIONS OFF
    )
    if(DEFINED SLUICE_CXX_NOEXCEPT_COMPILE_OPTIONS)
        target_compile_options(test_micro_coro_offload PRIVATE ${SLUICE_CXX_NOEXCEPT_COMPILE_OPTIONS})
    else()
        target_compile_options(test_micro_coro_offload PRIVATE ${_slc_micro_test_opts})
    endif()
    if(COMMAND sluice_apply_coro_ubsan_workaround)
        sluice_apply_coro_ubsan_workaround(test_micro_coro_offload)
    endif()
    add_test(NAME test_micro_coro_offload COMMAND test_micro_coro_offload)
    set_tests_properties(test_micro_coro_offload PROPERTIES LABELS "mod_micro" TIMEOUT 60)
    _sluice_micro_set_win_dll_path(test_micro_coro_offload)

    # C++20 v1.4.0 NUMA-local-first stealing, P2300 MicroScheduler, and Telemetry adapter test
    add_executable(test_micro_v140_numa_and_p2300 tests/test_micro_v140_numa_and_p2300.cc)
    target_include_directories(test_micro_v140_numa_and_p2300 PRIVATE
        "${CMAKE_CURRENT_SOURCE_DIR}/src"
    )
    target_link_libraries(test_micro_v140_numa_and_p2300 PRIVATE Sluice::micro Threads::Threads)
    if(WIN32)
        target_compile_definitions(test_micro_v140_numa_and_p2300 PRIVATE
            WIN32_LEAN_AND_MEAN NOMINMAX _WIN32_WINNT=0x0A00
        )
    endif()
    set_target_properties(test_micro_v140_numa_and_p2300 PROPERTIES
        CXX_STANDARD 20
        CXX_STANDARD_REQUIRED ON
        CXX_EXTENSIONS OFF
    )
    if(DEFINED SLUICE_CXX_NOEXCEPT_COMPILE_OPTIONS)
        target_compile_options(test_micro_v140_numa_and_p2300 PRIVATE ${SLUICE_CXX_NOEXCEPT_COMPILE_OPTIONS})
    else()
        target_compile_options(test_micro_v140_numa_and_p2300 PRIVATE ${_slc_micro_test_opts})
    endif()
    add_test(NAME test_micro_v140_numa_and_p2300 COMMAND test_micro_v140_numa_and_p2300)
    set_tests_properties(test_micro_v140_numa_and_p2300 PROPERTIES LABELS "mod_micro" TIMEOUT 60)
    _sluice_micro_set_win_dll_path(test_micro_v140_numa_and_p2300)

    # C++20 v1.7.0 P2300 MicroScheduler piped micro_bulk, per-iteration cancel, & zero-thread schedule_after/at
    add_executable(test_micro_v170_p2300_ext tests/test_micro_v170_p2300_ext.cc)
    target_link_libraries(test_micro_v170_p2300_ext PRIVATE Sluice::micro Sluice::execution Threads::Threads)
    if(WIN32)
        target_compile_definitions(test_micro_v170_p2300_ext PRIVATE
            WIN32_LEAN_AND_MEAN NOMINMAX _WIN32_WINNT=0x0A00
        )
    endif()
    set_target_properties(test_micro_v170_p2300_ext PROPERTIES
        CXX_STANDARD 20
        CXX_STANDARD_REQUIRED ON
        CXX_EXTENSIONS OFF
    )
    if(DEFINED SLUICE_CXX_NOEXCEPT_COMPILE_OPTIONS)
        target_compile_options(test_micro_v170_p2300_ext PRIVATE ${SLUICE_CXX_NOEXCEPT_COMPILE_OPTIONS})
    else()
        target_compile_options(test_micro_v170_p2300_ext PRIVATE ${_slc_micro_test_opts})
    endif()
    target_compile_definitions(test_micro_v170_p2300_ext PRIVATE SLUICE_CXX_FORBID_HEAP_ALLOC=1)
    add_test(NAME test_micro_v170_p2300_ext COMMAND test_micro_v170_p2300_ext)
    set_tests_properties(test_micro_v170_p2300_ext PROPERTIES LABELS "mod_micro" TIMEOUT 60)
    _sluice_micro_set_win_dll_path(test_micro_v170_p2300_ext)

    # Negative-compile guard: WorkFn alignment > cxx::coro::kMaxFrameAlignment (64B)
    add_library(sluice_micro_coro_offload_align_neg OBJECT EXCLUDE_FROM_ALL
        "${CMAKE_CURRENT_SOURCE_DIR}/tests/test_micro_coro_offload_align_neg.cc"
    )
    target_link_libraries(sluice_micro_coro_offload_align_neg PRIVATE Sluice::micro Sluice::cxx_coro)
    set_target_properties(sluice_micro_coro_offload_align_neg PROPERTIES
        CXX_STANDARD 20
        CXX_STANDARD_REQUIRED ON
        CXX_EXTENSIONS OFF
    )
    if(DEFINED SLUICE_CXX_NOEXCEPT_COMPILE_OPTIONS)
        target_compile_options(sluice_micro_coro_offload_align_neg PRIVATE ${SLUICE_CXX_NOEXCEPT_COMPILE_OPTIONS})
    else()
        target_compile_options(sluice_micro_coro_offload_align_neg PRIVATE ${_slc_micro_test_opts})
    endif()
    add_test(
        NAME test_micro_coro_offload_align_neg
        COMMAND "${CMAKE_COMMAND}"
                "-DBUILD_DIR=${CMAKE_BINARY_DIR}"
                "-DTARGET_NAME=sluice_micro_coro_offload_align_neg"
                "-DCONFIG=$<CONFIG>"
                "-DEXPECTED_SUBSTR=WorkFn alignment must not exceed"
                -P "${PROJECT_SOURCE_DIR}/tests/scripts/run_neg_compile.cmake"
    )
    set_tests_properties(test_micro_coro_offload_align_neg PROPERTIES LABELS "mod_micro" TIMEOUT 90)

    find_package(Python3 COMPONENTS Interpreter)
    if(Python3_FOUND)
        add_test(
            NAME test_micro_includes
            COMMAND "${Python3_EXECUTABLE}"
                    "${CMAKE_CURRENT_SOURCE_DIR}/tests/check_micro_includes.py"
        )
        set_tests_properties(test_micro_includes PROPERTIES LABELS "mod_micro" TIMEOUT 30)

        add_test(
            NAME test_micro_formal_deque
            COMMAND "${Python3_EXECUTABLE}"
                    "${CMAKE_CURRENT_SOURCE_DIR}/formal/check_micro_deque.py"
                    --run-self-test
        )
        set_tests_properties(test_micro_formal_deque PROPERTIES LABELS "mod_micro" TIMEOUT 30)

        add_test(
            NAME test_micro_formal_byte_cache
            COMMAND "${Python3_EXECUTABLE}"
                    "${CMAKE_CURRENT_SOURCE_DIR}/formal/check_sharded_byte_cache.py"
                    --run-self-test
        )
        set_tests_properties(test_micro_formal_byte_cache PROPERTIES LABELS "mod_micro" TIMEOUT 30)

        add_test(
            NAME test_micro_formal_pool_park
            COMMAND "${Python3_EXECUTABLE}"
                    "${CMAKE_CURRENT_SOURCE_DIR}/formal/check_micro_pool_park.py"
                    --run-self-test
        )
        set_tests_properties(test_micro_formal_pool_park PROPERTIES LABELS "mod_micro" TIMEOUT 30)
    endif()
endif()
