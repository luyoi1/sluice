cmake_minimum_required(VERSION 3.20)
project(sluice VERSION 0.4.0 LANGUAGES C CXX)

option(SLUICE_BUILD_SHARED "Build libsluice as a shared library" ON)
option(SLUICE_BUILD_TESTS "Build Sluice unit and ABI tests" ON)
option(SLUICE_ENABLE_ASIO "Create build-tree Sluice::asio target (requires Standalone Asio)" OFF)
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

# Shared helper (P3-M2 + P3-m1): Inspect raw flags/options and per-config
# CMAKE_<LANG>_FLAGS_<CFG> without stripping $<$<CONFIG:...>:...> conditions into
# unconditional flags, and iterate actual CMAKE_CONFIGURATION_TYPES when Multi-Config.
function(_sluice_inspect_sanitizer_configs raw_flags prefixes san_re out_uncond out_cfgs)
    set(_uncond_scan "${raw_flags}")
    set(_cfg_genex_pairs "")
    set(_genex_cfg_re "\\$<\\$<CONFIG:([^<>]*)>:([^<>]*)>")
    while(_uncond_scan MATCHES "${_genex_cfg_re}")
        set(_matched_full "${CMAKE_MATCH_0}")
        set(_matched_cfgs "${CMAKE_MATCH_1}")
        set(_matched_body "${CMAKE_MATCH_2}")
        if(_matched_body MATCHES "${san_re}")
            string(REPLACE "," ";" _split_cfgs "${_matched_cfgs}")
            foreach(_gc IN LISTS _split_cfgs)
                string(STRIP "${_gc}" _gc_trimmed)
                if(_gc_trimmed)
                    string(TOUPPER "${_gc_trimmed}" _gc_upper)
                    list(APPEND _cfg_genex_pairs "${_gc_trimmed}|${_gc_upper}")
                endif()
            endforeach()
        endif()
        string(REPLACE "${_matched_full}" " " _uncond_scan "${_uncond_scan}")
    endwhile()

    set(_genex_and_re "\\$<\\$<AND:(\\$<[^<>]*>|[^<>])*\\$<CONFIG:([^<>]*)>(\\$<[^<>]*>|[^<>])*>:([^<>]*)>")
    while(_uncond_scan MATCHES "${_genex_and_re}")
        set(_matched_full "${CMAKE_MATCH_0}")
        set(_matched_cfgs "${CMAKE_MATCH_2}")
        set(_matched_body "${CMAKE_MATCH_4}")
        if(_matched_body MATCHES "${san_re}")
            string(REPLACE "," ";" _split_cfgs "${_matched_cfgs}")
            foreach(_gc IN LISTS _split_cfgs)
                string(STRIP "${_gc}" _gc_trimmed)
                if(_gc_trimmed)
                    string(TOUPPER "${_gc_trimmed}" _gc_upper)
                    list(APPEND _cfg_genex_pairs "${_gc_trimmed}|${_gc_upper}")
                endif()
            endforeach()
        endif()
        string(REPLACE "${_matched_full}" " " _uncond_scan "${_uncond_scan}")
    endwhile()

    if(_uncond_scan MATCHES "${san_re}")
        set(${out_uncond} TRUE PARENT_SCOPE)
        set(${out_cfgs} "" PARENT_SCOPE)
        return()
    endif()

    set(_active_cfgs "")
    if(CMAKE_CONFIGURATION_TYPES)
        set(_active_cfgs "${CMAKE_CONFIGURATION_TYPES}")
    elseif(CMAKE_BUILD_TYPE)
        set(_active_cfgs "${CMAKE_BUILD_TYPE}")
    endif()

    set(_matched_list "")
    foreach(_cfg IN LISTS _active_cfgs)
        string(TOUPPER "${_cfg}" _cfg_upper)
        set(_cfg_flags "")
        foreach(_pfx IN LISTS prefixes)
            if(DEFINED ${_pfx}_${_cfg_upper})
                string(APPEND _cfg_flags " ${${_pfx}_${_cfg_upper}}")
            endif()
        endforeach()
        set(_cfg_hit FALSE)
        if(_cfg_flags MATCHES "${san_re}")
            set(_cfg_hit TRUE)
        endif()
        if(NOT _cfg_hit)
            foreach(_pair IN LISTS _cfg_genex_pairs)
                string(REPLACE "|" ";" _parts "${_pair}")
                list(GET _parts 1 _pair_upper)
                if(_pair_upper STREQUAL "${_cfg_upper}")
                    set(_cfg_hit TRUE)
                    break()
                endif()
            endforeach()
        endif()
        if(_cfg_hit)
            list(APPEND _matched_list "${_cfg}")
        endif()
    endforeach()

    set(${out_uncond} FALSE PARENT_SCOPE)
    set(${out_cfgs} "${_matched_list}" PARENT_SCOPE)
endfunction()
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
        # so skip -Wl,--no-undefined for configurations where -fsanitize= is active.
        get_directory_property(_sluice_dir_comp_opts COMPILE_OPTIONS)
        get_directory_property(_sluice_dir_link_opts LINK_OPTIONS)
        get_target_property(_sluice_tgt_comp_opts sluice COMPILE_OPTIONS)
        get_target_property(_sluice_tgt_link_opts sluice LINK_OPTIONS)
        if(NOT _sluice_tgt_comp_opts)
            set(_sluice_tgt_comp_opts "")
        endif()
        if(NOT _sluice_tgt_link_opts)
            set(_sluice_tgt_link_opts "")
        endif()
        set(_sluice_raw_san_flags
            "${CMAKE_C_FLAGS} ${CMAKE_CXX_FLAGS} ${CMAKE_SHARED_LINKER_FLAGS} ${_sluice_dir_comp_opts} ${_sluice_dir_link_opts} ${_sluice_tgt_comp_opts} ${_sluice_tgt_link_opts}")
        set(_sluice_san_prefixes "CMAKE_C_FLAGS;CMAKE_CXX_FLAGS;CMAKE_SHARED_LINKER_FLAGS")

        _sluice_inspect_sanitizer_configs(
            "${_sluice_raw_san_flags}"
            "${_sluice_san_prefixes}"
            "(^|[ \t;:])-fsanitize="
            _sluice_any_san_uncond
            _sluice_any_san_cfgs)

        if(NOT _sluice_any_san_uncond)
            if(NOT _sluice_any_san_cfgs)
                target_link_options(sluice PRIVATE "-Wl,--no-undefined")
            elseif(CMAKE_CONFIGURATION_TYPES)
                foreach(_cfg IN LISTS CMAKE_CONFIGURATION_TYPES)
                    if(NOT _cfg IN_LIST _sluice_any_san_cfgs)
                        target_link_options(sluice PRIVATE $<$<CONFIG:${_cfg}>:-Wl,--no-undefined>)
                    endif()
                endforeach()
            endif()
        endif()

        if(CMAKE_CXX_COMPILER_ID MATCHES "Clang")
            _sluice_inspect_sanitizer_configs(
                "${_sluice_raw_san_flags}"
                "${_sluice_san_prefixes}"
                "(^|[ \t;:])-fsanitize=[^ \t;>]*(undefined|function)"
                _sluice_ubsan_uncond
                _sluice_ubsan_cfgs)
            if(_sluice_ubsan_uncond OR _sluice_ubsan_cfgs)
                # libsluice.so is C++, so Clang UBSan emits C++ handler calls (e.g.
                # __ubsan_handle_function_type_mismatch_v1_abort) defined in
                # libclang_rt.{asan,ubsan_standalone}_cxx.a, which only clang++ links.
                # Pure-C99 targets still compile strictly as -std=c99 -Werror.
                set(_sluice_c99_use_cxx_linker ON)
            endif()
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
                "-Wl,-U,_sluice_test_on_gate_deadline_timer_locked"
                "-Wl,-U,_sluice_test_on_lane_deadline_timer_locked"
                "-Wl,-U,_sluice_test_on_cancel_snap_overflow"
            )
        endif()
        set_target_properties(sluice PROPERTIES
            MACHO_COMPATIBILITY_VERSION 1.0.0
            MACHO_CURRENT_VERSION 1.4.0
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

include(CMakePackageConfigHelpers)
include(CheckCXXCompilerFlag)
include(GNUInstallDirs)

# Clang 14/15 Linux x86_64 UBSan (-fsanitize=function) fails to lower C++20 coroutine frames
# with "error: Cannot represent a difference across sections". Apply -fno-sanitize=function
# to C++20 coroutine targets when UBSan/function sanitizer is active on Clang.
# P3-05: Covers global CMAKE_CXX_FLAGS, single-config CMAKE_BUILD_TYPE, Multi-Config per-config
# flags via generator expressions, directory/target COMPILE_OPTIONS, and explicit cache override.
option(SLUICE_CORO_WORKAROUND_CLANG_UBSAN
    "Force -fno-sanitize=function on Clang C++20 coroutine targets (Clang 14/15 UBSan workaround)"
    OFF)

function(sluice_apply_coro_ubsan_workaround target_name)
    if(CMAKE_CXX_COMPILER_ID MATCHES "Clang")
        set(_ubsan_re "(^|[ \t;:])-fsanitize=[^ \t;>]*(undefined|function)")
        get_directory_property(_dir_opts COMPILE_OPTIONS)
        get_target_property(_tgt_opts ${target_name} COMPILE_OPTIONS)
        if(NOT _tgt_opts)
            set(_tgt_opts "")
        endif()
        set(_raw_flags "${CMAKE_CXX_FLAGS} ${_dir_opts} ${_tgt_opts}")

        if(SLUICE_CORO_WORKAROUND_CLANG_UBSAN)
            set(_need_uncond TRUE)
            set(_per_cfg_list "")
        else()
            _sluice_inspect_sanitizer_configs(
                "${_raw_flags}"
                "CMAKE_CXX_FLAGS"
                "${_ubsan_re}"
                _need_uncond
                _per_cfg_list)
        endif()

        if(_need_uncond OR _per_cfg_list)
            check_cxx_compiler_flag("-fno-sanitize=function" SLUICE_HAS_NO_SANITIZE_FUNCTION)
            if(SLUICE_HAS_NO_SANITIZE_FUNCTION)
                if(_need_uncond)
                    target_compile_options(${target_name} PRIVATE -fno-sanitize=function)
                else()
                    foreach(_cfg IN LISTS _per_cfg_list)
                        target_compile_options(${target_name} PRIVATE
                            $<$<CONFIG:${_cfg}>:-fno-sanitize=function>)
                    endforeach()
                endif()
            endif()
        endif()
    endif()
endfunction()

target_include_directories(sluice
    PUBLIC
        $<BUILD_INTERFACE:${CMAKE_CURRENT_SOURCE_DIR}/include>
        $<INSTALL_INTERFACE:${CMAKE_INSTALL_INCLUDEDIR}>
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
    set(SLUICE_CXX_NOEXCEPT_COMPILE_OPTIONS
        /W4 /WX /wd4324
        $<$<COMPILE_LANGUAGE:CXX>:/EHs-c->
        $<$<COMPILE_LANGUAGE:CXX>:/GR->
        $<$<COMPILE_LANGUAGE:CXX>:/D_HAS_EXCEPTIONS=0>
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
    set(SLUICE_CXX_NOEXCEPT_COMPILE_OPTIONS
        -Wall -Wextra -Wpedantic -Werror
        $<$<COMPILE_LANGUAGE:CXX>:-fno-exceptions>
        $<$<COMPILE_LANGUAGE:CXX>:-fno-rtti>
    )
endif()
if(SLUICE_ENABLE_TEST_HOOKS)
    target_compile_definitions(sluice PRIVATE SLUICE_ENABLE_TEST_HOOKS=1)
endif()

target_link_libraries(sluice PRIVATE Threads::Threads)
if(NOT SLUICE_BUILD_SHARED AND NOT MSVC)
    if(APPLE OR "c++" IN_LIST CMAKE_CXX_IMPLICIT_LINK_LIBRARIES)
        target_link_libraries(sluice PRIVATE "$<$<LINK_LANGUAGE:C>:-lc++>")
    else()
        target_link_libraries(sluice PRIVATE "$<$<LINK_LANGUAGE:C>:-lstdc++>")
    endif()
endif()

add_library(sluice_c INTERFACE)
add_library(Sluice::c ALIAS sluice_c)
set_target_properties(sluice_c PROPERTIES EXPORT_NAME c)
target_link_libraries(sluice_c INTERFACE sluice)
target_compile_features(sluice_c INTERFACE c_std_99)

add_library(sluice_cxx INTERFACE)
add_library(Sluice::cxx ALIAS sluice_cxx)
set_target_properties(sluice_cxx PROPERTIES EXPORT_NAME cxx)
target_link_libraries(sluice_cxx INTERFACE sluice)
target_compile_features(sluice_cxx INTERFACE cxx_std_17)

add_library(sluice_cxx_coro INTERFACE)
add_library(Sluice::cxx_coro ALIAS sluice_cxx_coro)
set_target_properties(sluice_cxx_coro PROPERTIES EXPORT_NAME cxx_coro)
target_link_libraries(sluice_cxx_coro INTERFACE sluice_cxx)
target_compile_features(sluice_cxx_coro INTERFACE cxx_std_20)

if(SLUICE_ENABLE_ASIO OR SLUICE_BUILD_ASIO_TESTS)
    find_package(asio CONFIG REQUIRED)
    add_library(sluice_asio INTERFACE)
    add_library(Sluice::asio ALIAS sluice_asio)
    target_link_libraries(sluice_asio INTERFACE sluice_cxx asio::asio)
endif()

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

install(TARGETS sluice sluice_c sluice_cxx sluice_cxx_coro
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

if(IS_ABSOLUTE "${CMAKE_INSTALL_LIBDIR}")
    set(SLUICE_PC_PREFIX "${CMAKE_INSTALL_PREFIX}")
    set(SLUICE_PC_LIBDIR "${CMAKE_INSTALL_LIBDIR}")
else()
    file(TO_CMAKE_PATH "${CMAKE_INSTALL_LIBDIR}" _sluice_libdir_norm)
    string(REGEX REPLACE "^/+|/+$" "" _sluice_libdir_norm "${_sluice_libdir_norm}")
    set(_sluice_pc_prefix "\${pcfiledir}/..")
    if(_sluice_libdir_norm)
        string(REPLACE "/" ";" _sluice_libdir_parts "${_sluice_libdir_norm}")
        foreach(_part IN LISTS _sluice_libdir_parts)
            if(NOT _part STREQUAL "" AND NOT _part STREQUAL ".")
                string(APPEND _sluice_pc_prefix "/..")
            endif()
        endforeach()
    endif()
    set(SLUICE_PC_PREFIX "${_sluice_pc_prefix}")
    set(SLUICE_PC_LIBDIR "\${exec_prefix}/${CMAKE_INSTALL_LIBDIR}")
endif()
if(IS_ABSOLUTE "${CMAKE_INSTALL_INCLUDEDIR}")
    set(SLUICE_PC_INCLUDEDIR "${CMAKE_INSTALL_INCLUDEDIR}")
else()
    set(SLUICE_PC_INCLUDEDIR "\${prefix}/${CMAKE_INSTALL_INCLUDEDIR}")
endif()

set(_sluice_pc_static_deps "")
if(APPLE)
    list(APPEND _sluice_pc_static_deps "-lc++")
elseif(UNIX)
    if("c++" IN_LIST CMAKE_CXX_IMPLICIT_LINK_LIBRARIES)
        list(APPEND _sluice_pc_static_deps "-lc++")
    else()
        list(APPEND _sluice_pc_static_deps "-lstdc++")
    endif()
    if(CMAKE_THREAD_LIBS_INIT)
        list(APPEND _sluice_pc_static_deps "${CMAKE_THREAD_LIBS_INIT}")
    else()
        list(APPEND _sluice_pc_static_deps "-lpthread")
    endif()
elseif(MINGW)
    if("c++" IN_LIST CMAKE_CXX_IMPLICIT_LINK_LIBRARIES)
        list(APPEND _sluice_pc_static_deps "-lc++")
    else()
        list(APPEND _sluice_pc_static_deps "-lstdc++")
    endif()
    if(CMAKE_THREAD_LIBS_INIT)
        list(APPEND _sluice_pc_static_deps "${CMAKE_THREAD_LIBS_INIT}")
    endif()
endif()
list(JOIN _sluice_pc_static_deps " " _sluice_pc_static_deps_str)

if(SLUICE_BUILD_SHARED)
    set(SLUICE_PC_LIBS_EXTRA "")
    set(SLUICE_PC_LIBS_PRIVATE "")
    set(SLUICE_PC_CFLAGS_EXTRA "")
else()
    if(_sluice_pc_static_deps_str)
        set(SLUICE_PC_LIBS_EXTRA " ${_sluice_pc_static_deps_str}")
        set(SLUICE_PC_LIBS_PRIVATE "${_sluice_pc_static_deps_str}")
    else()
        set(SLUICE_PC_LIBS_EXTRA "")
        set(SLUICE_PC_LIBS_PRIVATE "")
    endif()
    set(SLUICE_PC_CFLAGS_EXTRA " -DSLC_STATIC=1 -DSLUICE_STATIC=1")
endif()

configure_file(
    "${CMAKE_CURRENT_SOURCE_DIR}/cmake/sluice.pc.in"
    "${CMAKE_CURRENT_BINARY_DIR}/sluice.pc"
    @ONLY
)
install(FILES "${CMAKE_CURRENT_BINARY_DIR}/sluice.pc"
    DESTINATION "${CMAKE_INSTALL_LIBDIR}/pkgconfig"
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
        if(APPLE)
            target_link_options(test_v02_features PRIVATE
                "-Wl,-U,_sluice_test_monotonic_now_ms"
                "-Wl,-U,_sluice_test_monotonic_now_ns"
            )
        endif()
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

    # P1 0-ABI DeadlineRbTree, OpState union & TimerHeap reverse-index test suite
    add_executable(test_p1_deadline_rbtree
        tests/test_p1_deadline_rbtree.cc
        tests/test_v02_alloc_interpose.cc
    )
    target_link_libraries(test_p1_deadline_rbtree PRIVATE sluice Threads::Threads ${CMAKE_DL_LIBS})
    target_include_directories(test_p1_deadline_rbtree PRIVATE ${CMAKE_CURRENT_SOURCE_DIR}/src)
    set_target_properties(test_p1_deadline_rbtree PROPERTIES
        CXX_STANDARD 17
        CXX_STANDARD_REQUIRED ON
        CXX_EXTENSIONS OFF
        ENABLE_EXPORTS ON
    )
    target_compile_options(test_p1_deadline_rbtree PRIVATE ${SLUICE_TEST_COMPILE_OPTIONS})
    if(SLUICE_ENABLE_TEST_HOOKS)
        target_compile_definitions(test_p1_deadline_rbtree PRIVATE SLUICE_ENABLE_TEST_HOOKS=1)
    endif()
    add_test(NAME test_p1_deadline_rbtree COMMAND test_p1_deadline_rbtree)
    set_tests_properties(test_p1_deadline_rbtree PROPERTIES TIMEOUT 90)

    # SLUICE_1.4 Wave 1 core, host patterns, v1.3 ABI compat & C++ tests
    add_executable(test_v04_wave1_core
        tests/test_v04_wave1_core.cc
        tests/test_v02_alloc_interpose.cc
    )
    target_link_libraries(test_v04_wave1_core PRIVATE sluice Threads::Threads ${CMAKE_DL_LIBS})
    target_include_directories(test_v04_wave1_core PRIVATE ${CMAKE_CURRENT_SOURCE_DIR}/src)
    set_target_properties(test_v04_wave1_core PROPERTIES
        CXX_STANDARD 17
        CXX_STANDARD_REQUIRED ON
        CXX_EXTENSIONS OFF
        ENABLE_EXPORTS ON
    )
    target_compile_options(test_v04_wave1_core PRIVATE ${SLUICE_TEST_COMPILE_OPTIONS})
    if(SLUICE_ENABLE_TEST_HOOKS)
        target_compile_definitions(test_v04_wave1_core PRIVATE SLUICE_ENABLE_TEST_HOOKS=1)
    endif()
    add_test(NAME test_v04_wave1_core COMMAND test_v04_wave1_core)
    set_tests_properties(test_v04_wave1_core PROPERTIES TIMEOUT 90)

    add_executable(test_v04_wave1_host_patterns tests/test_v04_wave1_host_patterns.cc)
    target_link_libraries(test_v04_wave1_host_patterns PRIVATE sluice Threads::Threads)
    set_target_properties(test_v04_wave1_host_patterns PROPERTIES
        CXX_STANDARD 17
        CXX_STANDARD_REQUIRED ON
        CXX_EXTENSIONS OFF
    )
    target_compile_options(test_v04_wave1_host_patterns PRIVATE ${SLUICE_TEST_COMPILE_OPTIONS})
    add_test(NAME test_v04_wave1_host_patterns COMMAND test_v04_wave1_host_patterns)
    set_tests_properties(test_v04_wave1_host_patterns PROPERTIES TIMEOUT 60)

    add_executable(test_v04_abi_v13_compat
        tests/test_v04_abi_v13_compat.c
        tests/test_v02_alloc_interpose.cc
    )
    target_include_directories(test_v04_abi_v13_compat BEFORE PRIVATE ${CMAKE_CURRENT_SOURCE_DIR}/tests/abi/v1_3)
    target_link_libraries(test_v04_abi_v13_compat PRIVATE sluice ${CMAKE_DL_LIBS})
    set_target_properties(test_v04_abi_v13_compat PROPERTIES
        C_STANDARD 99
        C_STANDARD_REQUIRED ON
        C_EXTENSIONS OFF
        CXX_STANDARD 17
        CXX_STANDARD_REQUIRED ON
        CXX_EXTENSIONS OFF
        ENABLE_EXPORTS ON
    )
    target_compile_options(test_v04_abi_v13_compat PRIVATE ${SLUICE_TEST_COMPILE_OPTIONS})
    add_test(NAME test_v04_abi_v13_compat COMMAND test_v04_abi_v13_compat)

    add_executable(test_v04_wave1_cxx_noexcept_cxx17 tests/test_v04_wave1_cxx_noexcept.cc)
    target_link_libraries(test_v04_wave1_cxx_noexcept_cxx17 PRIVATE Sluice::cxx Threads::Threads)
    set_target_properties(test_v04_wave1_cxx_noexcept_cxx17 PROPERTIES
        CXX_STANDARD 17
        CXX_STANDARD_REQUIRED ON
        CXX_EXTENSIONS OFF
    )
    target_compile_options(test_v04_wave1_cxx_noexcept_cxx17 PRIVATE
        ${SLUICE_CXX_NOEXCEPT_COMPILE_OPTIONS}
        $<$<BOOL:${MSVC}>:/WX>
    )
    target_compile_definitions(test_v04_wave1_cxx_noexcept_cxx17 PRIVATE SLUICE_CXX_FORBID_HEAP_ALLOC=1)
    add_test(NAME test_v04_wave1_cxx_noexcept_cxx17 COMMAND test_v04_wave1_cxx_noexcept_cxx17)

    add_executable(test_v04_wave1_cxx_noexcept_cxx20 tests/test_v04_wave1_cxx_noexcept.cc)
    target_link_libraries(test_v04_wave1_cxx_noexcept_cxx20 PRIVATE Sluice::cxx Threads::Threads)
    set_target_properties(test_v04_wave1_cxx_noexcept_cxx20 PROPERTIES
        CXX_STANDARD 20
        CXX_STANDARD_REQUIRED ON
        CXX_EXTENSIONS OFF
    )
    target_compile_options(test_v04_wave1_cxx_noexcept_cxx20 PRIVATE
        ${SLUICE_CXX_NOEXCEPT_COMPILE_OPTIONS}
        $<$<BOOL:${MSVC}>:/WX>
    )
    target_compile_definitions(test_v04_wave1_cxx_noexcept_cxx20 PRIVATE SLUICE_CXX_FORBID_HEAP_ALLOC=1)
    add_test(NAME test_v04_wave1_cxx_noexcept_cxx20 COMMAND test_v04_wave1_cxx_noexcept_cxx20)

    add_executable(test_v04_wave1_cxx_runtime
        tests/test_v04_wave1_cxx_runtime.cc
        tests/test_v02_alloc_interpose.cc
    )
    target_link_libraries(test_v04_wave1_cxx_runtime PRIVATE Sluice::cxx Threads::Threads ${CMAKE_DL_LIBS})
    set_target_properties(test_v04_wave1_cxx_runtime PROPERTIES
        CXX_STANDARD 17
        CXX_STANDARD_REQUIRED ON
        CXX_EXTENSIONS OFF
        ENABLE_EXPORTS ON
    )
    target_compile_options(test_v04_wave1_cxx_runtime PRIVATE
        ${SLUICE_TEST_COMPILE_OPTIONS}
        $<$<BOOL:${MSVC}>:/WX>
    )
    add_test(NAME test_v04_wave1_cxx_runtime COMMAND test_v04_wave1_cxx_runtime)
    set_tests_properties(test_v04_wave1_cxx_runtime PROPERTIES TIMEOUT 90)

    # First-class C++17/C++20 API Phase 1 tests
    add_library(sluice_cxx_standalone_objs OBJECT
        tests/test_cxx_standalone_error.cc
        tests/test_cxx_standalone_span.cc
        tests/test_cxx_standalone_expected.cc
        tests/test_cxx_standalone_types.cc
        tests/test_cxx_standalone_config.cc
        tests/test_cxx_standalone_op.cc
        tests/test_cxx_standalone_engine.cc
        tests/test_cxx_standalone_gate.cc
        tests/test_cxx_standalone_lane.cc
        tests/test_cxx_standalone_cq.cc
        tests/test_cxx_standalone_committer.cc
        tests/test_cxx_standalone_group.cc
    )
    target_link_libraries(sluice_cxx_standalone_objs PRIVATE Sluice::cxx)
    set_target_properties(sluice_cxx_standalone_objs PROPERTIES
        CXX_STANDARD 17
        CXX_STANDARD_REQUIRED ON
        CXX_EXTENSIONS OFF
    )
    target_compile_options(sluice_cxx_standalone_objs PRIVATE ${SLUICE_CXX_NOEXCEPT_COMPILE_OPTIONS})
    target_compile_definitions(sluice_cxx_standalone_objs PRIVATE SLUICE_CXX_FORBID_HEAP_ALLOC=1)

    add_executable(test_cxx_header_standalone
        tests/test_cxx_header_standalone.cc
        $<TARGET_OBJECTS:sluice_cxx_standalone_objs>
    )
    target_link_libraries(test_cxx_header_standalone PRIVATE Sluice::cxx Threads::Threads)
    set_target_properties(test_cxx_header_standalone PROPERTIES
        CXX_STANDARD 17
        CXX_STANDARD_REQUIRED ON
        CXX_EXTENSIONS OFF
    )
    target_compile_options(test_cxx_header_standalone PRIVATE ${SLUICE_CXX_NOEXCEPT_COMPILE_OPTIONS})
    target_compile_definitions(test_cxx_header_standalone PRIVATE SLUICE_CXX_FORBID_HEAP_ALLOC=1)
    add_test(NAME test_cxx_header_standalone COMMAND test_cxx_header_standalone)

    add_library(sluice_cxx_standalone_cxx20_objs OBJECT
        tests/test_cxx_standalone_error.cc
        tests/test_cxx_standalone_span.cc
        tests/test_cxx_standalone_expected.cc
        tests/test_cxx_standalone_types.cc
        tests/test_cxx_standalone_config.cc
        tests/test_cxx_standalone_op.cc
        tests/test_cxx_standalone_engine.cc
        tests/test_cxx_standalone_gate.cc
        tests/test_cxx_standalone_lane.cc
        tests/test_cxx_standalone_cq.cc
        tests/test_cxx_standalone_committer.cc
        tests/test_cxx_standalone_group.cc
        tests/test_cxx_standalone_coro.cc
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
        tests/test_cxx_header_standalone.cc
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

    add_executable(test_cxx_noexcept_nortti_cxx17 tests/test_cxx_noexcept_nortti.cc)
    target_link_libraries(test_cxx_noexcept_nortti_cxx17 PRIVATE Sluice::cxx Threads::Threads)
    set_target_properties(test_cxx_noexcept_nortti_cxx17 PROPERTIES
        CXX_STANDARD 17
        CXX_STANDARD_REQUIRED ON
        CXX_EXTENSIONS OFF
    )
    target_compile_options(test_cxx_noexcept_nortti_cxx17 PRIVATE ${SLUICE_CXX_NOEXCEPT_COMPILE_OPTIONS})
    target_compile_definitions(test_cxx_noexcept_nortti_cxx17 PRIVATE SLUICE_CXX_FORBID_HEAP_ALLOC=1)
    add_test(NAME test_cxx_noexcept_nortti_cxx17 COMMAND test_cxx_noexcept_nortti_cxx17)

    add_executable(test_cxx_noexcept_nortti_cxx20 tests/test_cxx_noexcept_nortti.cc)
    target_link_libraries(test_cxx_noexcept_nortti_cxx20 PRIVATE Sluice::cxx Threads::Threads)
    set_target_properties(test_cxx_noexcept_nortti_cxx20 PROPERTIES
        CXX_STANDARD 20
        CXX_STANDARD_REQUIRED ON
        CXX_EXTENSIONS OFF
    )
    target_compile_options(test_cxx_noexcept_nortti_cxx20 PRIVATE ${SLUICE_CXX_NOEXCEPT_COMPILE_OPTIONS})
    target_compile_definitions(test_cxx_noexcept_nortti_cxx20 PRIVATE SLUICE_CXX_FORBID_HEAP_ALLOC=1)
    add_test(NAME test_cxx_noexcept_nortti_cxx20 COMMAND test_cxx_noexcept_nortti_cxx20)

    add_executable(test_cxx_api_64_coverage
        tests/test_cxx_api_64_coverage.cc
        tests/test_v02_alloc_interpose.cc
    )
    target_link_libraries(test_cxx_api_64_coverage PRIVATE Sluice::cxx Threads::Threads ${CMAKE_DL_LIBS})
    set_target_properties(test_cxx_api_64_coverage PROPERTIES
        CXX_STANDARD 17
        CXX_STANDARD_REQUIRED ON
        CXX_EXTENSIONS OFF
        ENABLE_EXPORTS ON
    )
    target_compile_options(test_cxx_api_64_coverage PRIVATE ${SLUICE_TEST_COMPILE_OPTIONS})
    add_test(NAME test_cxx_api_64_coverage COMMAND test_cxx_api_64_coverage)
    set_tests_properties(test_cxx_api_64_coverage PROPERTIES TIMEOUT 90)

    add_executable(test_cxx_dtor_error_hook tests/test_cxx_dtor_error_hook.cc)
    target_link_libraries(test_cxx_dtor_error_hook PRIVATE Sluice::cxx Threads::Threads)
    set_target_properties(test_cxx_dtor_error_hook PROPERTIES
        CXX_STANDARD 17
        CXX_STANDARD_REQUIRED ON
        CXX_EXTENSIONS OFF
    )
    target_compile_options(test_cxx_dtor_error_hook PRIVATE ${SLUICE_TEST_COMPILE_OPTIONS})
    if(UNIX)
        add_test(NAME test_cxx_dtor_error_hook COMMAND test_cxx_dtor_error_hook)
    endif()

    # Exception-enabled consumer test verifying Expected<T, E> throwing ctor/emplace lifetime safety
    add_executable(test_cxx_expected_exceptions tests/test_cxx_expected_exceptions.cc)
    target_link_libraries(test_cxx_expected_exceptions PRIVATE Sluice::cxx)
    set_target_properties(test_cxx_expected_exceptions PROPERTIES
        CXX_STANDARD 17
        CXX_STANDARD_REQUIRED ON
        CXX_EXTENSIONS OFF
    )
    target_compile_options(test_cxx_expected_exceptions PRIVATE ${SLUICE_TEST_COMPILE_OPTIONS})
    add_test(NAME test_cxx_expected_exceptions COMMAND test_cxx_expected_exceptions)

    # First-class C++17/C++20 API Phase 2 tests
    add_executable(test_cxx_phase2_noexcept_cxx17 tests/test_cxx_phase2_noexcept.cc)
    target_link_libraries(test_cxx_phase2_noexcept_cxx17 PRIVATE Sluice::cxx Threads::Threads)
    set_target_properties(test_cxx_phase2_noexcept_cxx17 PROPERTIES
        CXX_STANDARD 17
        CXX_STANDARD_REQUIRED ON
        CXX_EXTENSIONS OFF
    )
    target_compile_options(test_cxx_phase2_noexcept_cxx17 PRIVATE ${SLUICE_CXX_NOEXCEPT_COMPILE_OPTIONS})
    target_compile_definitions(test_cxx_phase2_noexcept_cxx17 PRIVATE SLUICE_CXX_FORBID_HEAP_ALLOC=1)
    add_test(NAME test_cxx_phase2_noexcept_cxx17 COMMAND test_cxx_phase2_noexcept_cxx17)

    add_executable(test_cxx_phase2_noexcept_cxx20 tests/test_cxx_phase2_noexcept.cc)
    target_link_libraries(test_cxx_phase2_noexcept_cxx20 PRIVATE Sluice::cxx Threads::Threads)
    set_target_properties(test_cxx_phase2_noexcept_cxx20 PROPERTIES
        CXX_STANDARD 20
        CXX_STANDARD_REQUIRED ON
        CXX_EXTENSIONS OFF
    )
    target_compile_options(test_cxx_phase2_noexcept_cxx20 PRIVATE ${SLUICE_CXX_NOEXCEPT_COMPILE_OPTIONS})
    target_compile_definitions(test_cxx_phase2_noexcept_cxx20 PRIVATE SLUICE_CXX_FORBID_HEAP_ALLOC=1)
    add_test(NAME test_cxx_phase2_noexcept_cxx20 COMMAND test_cxx_phase2_noexcept_cxx20)

    add_executable(test_cxx_phase2_runtime
        tests/test_cxx_phase2_runtime.cc
        tests/test_v02_alloc_interpose.cc
    )
    target_link_libraries(test_cxx_phase2_runtime PRIVATE Sluice::cxx Threads::Threads ${CMAKE_DL_LIBS})
    set_target_properties(test_cxx_phase2_runtime PROPERTIES
        CXX_STANDARD 17
        CXX_STANDARD_REQUIRED ON
        CXX_EXTENSIONS OFF
        ENABLE_EXPORTS ON
    )
    target_compile_options(test_cxx_phase2_runtime PRIVATE
        ${SLUICE_TEST_COMPILE_OPTIONS}
        $<$<BOOL:${MSVC}>:/WX>
    )
    target_compile_definitions(test_cxx_phase2_runtime PRIVATE
        SLUICE_TEST_SHARED_BUILD=$<IF:$<BOOL:${SLUICE_BUILD_SHARED}>,1,0>
        SLUICE_CXX_IS_RELEASE_CONFIG=$<IF:$<CONFIG:Release>,1,0>
    )
    add_test(NAME test_cxx_phase2_runtime COMMAND test_cxx_phase2_runtime)
    set_tests_properties(test_cxx_phase2_runtime PROPERTIES TIMEOUT 90)

    add_executable(test_cxx_exceptions
        tests/test_cxx_exceptions.cc
        tests/test_cxx_umbrella_no_exceptions_leak.cc
    )
    target_link_libraries(test_cxx_exceptions PRIVATE Sluice::cxx Threads::Threads)
    set_target_properties(test_cxx_exceptions PROPERTIES
        CXX_STANDARD 17
        CXX_STANDARD_REQUIRED ON
        CXX_EXTENSIONS OFF
    )
    target_compile_options(test_cxx_exceptions PRIVATE
        ${SLUICE_TEST_COMPILE_OPTIONS}
        $<$<BOOL:${MSVC}>:/WX>
    )
    add_test(NAME test_cxx_exceptions COMMAND test_cxx_exceptions)

    add_library(sluice_cxx_exceptions_noexcept_neg OBJECT EXCLUDE_FROM_ALL
        tests/test_cxx_exceptions_noexcept_neg.cc
    )
    target_link_libraries(sluice_cxx_exceptions_noexcept_neg PRIVATE Sluice::cxx)
    set_target_properties(sluice_cxx_exceptions_noexcept_neg PROPERTIES
        CXX_STANDARD 17
        CXX_STANDARD_REQUIRED ON
        CXX_EXTENSIONS OFF
    )
    target_compile_options(sluice_cxx_exceptions_noexcept_neg PRIVATE ${SLUICE_CXX_NOEXCEPT_COMPILE_OPTIONS})
    add_test(
        NAME test_cxx_exceptions_noexcept_guard
        COMMAND "${CMAKE_COMMAND}"
                "-DBUILD_DIR=${CMAKE_BINARY_DIR}"
                "-DTARGET_NAME=sluice_cxx_exceptions_noexcept_neg"
                "-DCONFIG=$<CONFIG>"
                "-DEXPECTED_SUBSTR=requires C++ exceptions to be enabled"
                -P "${CMAKE_CURRENT_SOURCE_DIR}/tests/scripts/run_neg_compile.cmake"
    )

    # v0.5.0 Wave A (Issue #23): Native C++20 Coroutines tests & negative compile guards
    add_executable(test_v05_coro_noexcept tests/test_v05_coro_noexcept.cc)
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
        tests/test_v05_coro_runtime.cc
        tests/test_v02_alloc_interpose.cc
    )
    if(UNIX)
        # Integ-F4: Separate test-only DSO (zero SLUICE_1.x ABI impact) that issues aligned
        # allocations from inside a shared library for cross-DSO interposition verification.
        add_library(sluice_test_aligned_dso_probe SHARED tests/test_v05_coro_runtime.cc)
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

    add_executable(test_v05_coro_exceptions tests/test_v05_coro_exceptions.cc)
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

    add_executable(test_v05_coro_chaos tests/test_v05_coro_chaos.cc)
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
        tests/test_cxx_coro_cxx17_neg.cc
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
                -P "${CMAKE_CURRENT_SOURCE_DIR}/tests/scripts/run_neg_compile.cmake"
    )

    add_library(sluice_cxx_coro_exceptions_noexcept_neg OBJECT EXCLUDE_FROM_ALL
        tests/test_cxx_coro_exceptions_noexcept_neg.cc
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
                -P "${CMAKE_CURRENT_SOURCE_DIR}/tests/scripts/run_neg_compile.cmake"
    )

    add_library(sluice_cxx_coro_align128_pool_neg OBJECT EXCLUDE_FROM_ALL
        tests/test_cxx_coro_align128_pool_neg.cc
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
                -P "${CMAKE_CURRENT_SOURCE_DIR}/tests/scripts/run_neg_compile.cmake"
    )

    add_library(sluice_cxx_coro_align128_heap_neg OBJECT EXCLUDE_FROM_ALL
        tests/test_cxx_coro_align128_heap_neg.cc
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
                -P "${CMAKE_CURRENT_SOURCE_DIR}/tests/scripts/run_neg_compile.cmake"
    )

    add_library(sluice_cxx_coro_align128_throwing_neg OBJECT EXCLUDE_FROM_ALL
        tests/test_cxx_coro_align128_throwing_neg.cc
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
                -P "${CMAKE_CURRENT_SOURCE_DIR}/tests/scripts/run_neg_compile.cmake"
    )

    add_library(sluice_cxx_coro_b05_force_enable_neg OBJECT EXCLUDE_FROM_ALL
        tests/test_cxx_coro_b05_force_enable_neg.cc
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
                -P "${CMAKE_CURRENT_SOURCE_DIR}/tests/scripts/run_neg_compile.cmake"
    )

    add_library(sluice_cxx_coro_throw_in_task_neg OBJECT EXCLUDE_FROM_ALL
        tests/test_cxx_coro_throw_in_task_neg.cc
    )
    target_link_libraries(sluice_cxx_coro_throw_in_task_neg PRIVATE Sluice::cxx_coro)
    set_target_properties(sluice_cxx_coro_throw_in_task_neg PROPERTIES
        CXX_STANDARD 20
        CXX_STANDARD_REQUIRED ON
        CXX_EXTENSIONS OFF
    )
    target_compile_options(sluice_cxx_coro_throw_in_task_neg PRIVATE ${SLUICE_TEST_COMPILE_OPTIONS})
    add_test(
        NAME test_cxx_coro_throw_in_task_guard
        COMMAND "${CMAKE_COMMAND}"
                "-DBUILD_DIR=${CMAKE_BINARY_DIR}"
                "-DTARGET_NAME=sluice_cxx_coro_throw_in_task_neg"
                "-DCONFIG=$<CONFIG>"
                "-DEXPECTED_SUBSTR=await_ready"
                -P "${CMAKE_CURRENT_SOURCE_DIR}/tests/scripts/run_neg_compile.cmake"
    )

    add_library(sluice_cxx_coro_forbid_heap_neg OBJECT EXCLUDE_FROM_ALL
        tests/test_cxx_coro_forbid_heap_neg.cc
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
                -P "${CMAKE_CURRENT_SOURCE_DIR}/tests/scripts/run_neg_compile.cmake"
    )

    # P3-02: ThrowingTask forbid-heap negative & positive control (exceptions enabled + FORBID_HEAP_ALLOC=1)
    add_library(sluice_cxx_coro_forbid_heap_throwing_neg OBJECT EXCLUDE_FROM_ALL
        tests/test_cxx_coro_forbid_heap_throwing_neg.cc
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
                -P "${CMAKE_CURRENT_SOURCE_DIR}/tests/scripts/run_neg_compile.cmake"
    )

    add_executable(test_cxx_coro_forbid_heap_throwing_pos
        tests/test_cxx_coro_forbid_heap_throwing_pos.cc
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
        tests/test_cxx_coro_arena_by_value_neg.cc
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
                -P "${CMAKE_CURRENT_SOURCE_DIR}/tests/scripts/run_neg_compile.cmake"
    )

    add_library(sluice_cxx_coro_arena_rvalue_neg OBJECT EXCLUDE_FROM_ALL
        tests/test_cxx_coro_arena_rvalue_neg.cc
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
                -P "${CMAKE_CURRENT_SOURCE_DIR}/tests/scripts/run_neg_compile.cmake"
    )

    find_package(Python3 COMPONENTS Interpreter QUIET)
    if(Python3_Interpreter_FOUND)
        add_test(
            NAME test_cxx_includes
            COMMAND "${Python3_EXECUTABLE}"
                    "${CMAKE_CURRENT_SOURCE_DIR}/tests/scripts/check_cxx_includes.py"
        )
    endif()

    if(SLUICE_BUILD_SHARED AND UNIX AND NOT APPLE)
        add_test(
            NAME audit_symbols
            COMMAND bash "${CMAKE_CURRENT_SOURCE_DIR}/tests/scripts/audit_symbols.sh"
                    "$<TARGET_FILE:sluice>"
                    "${CMAKE_CURRENT_SOURCE_DIR}/cmake/exports_whitelist.txt"
        )
    endif()

    if(SLUICE_BUILD_ASIO_TESTS)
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

    add_executable(example_cxx_sync_pipeline examples/cxx_sync_pipeline.cc)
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

    add_executable(example_cxx_zero_alloc_cq examples/cxx_zero_alloc_cq.cc)
    target_link_libraries(example_cxx_zero_alloc_cq PRIVATE Sluice::cxx Threads::Threads)
    set_target_properties(example_cxx_zero_alloc_cq PROPERTIES
        CXX_STANDARD 20
        CXX_STANDARD_REQUIRED ON
        CXX_EXTENSIONS OFF
    )
    target_compile_options(example_cxx_zero_alloc_cq PRIVATE ${SLUICE_CXX_NOEXCEPT_COMPILE_OPTIONS})
    target_compile_definitions(example_cxx_zero_alloc_cq PRIVATE SLUICE_CXX_FORBID_HEAP_ALLOC=1)
    add_test(NAME example_cxx_zero_alloc_cq COMMAND example_cxx_zero_alloc_cq)

    add_executable(example_c99_host_backpressure_cq examples/c99_host_backpressure_cq.c)
    target_link_libraries(example_c99_host_backpressure_cq PRIVATE Sluice::c Threads::Threads)
    set_target_properties(example_c99_host_backpressure_cq PROPERTIES
        C_STANDARD 99
        C_STANDARD_REQUIRED ON
        C_EXTENSIONS OFF
    )
    if(_sluice_c99_use_cxx_linker)
        set_target_properties(example_c99_host_backpressure_cq PROPERTIES LINKER_LANGUAGE CXX)
    endif()
    target_compile_options(example_c99_host_backpressure_cq PRIVATE
        ${SLUICE_TEST_COMPILE_OPTIONS}
        $<$<BOOL:${MSVC}>:/WX>
    )
    add_test(NAME example_c99_host_backpressure_cq COMMAND example_c99_host_backpressure_cq)

    add_executable(example_cxx_host_token_lane_pool examples/cxx_host_token_lane_pool.cc)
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

    add_executable(example_cxx20_coro_pipeline examples/cxx20_coro_pipeline.cc)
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

    add_executable(core_net_bench
        benchmarks/core_net_bench.cc
        tests/test_v02_alloc_interpose.cc
    )
    target_link_libraries(core_net_bench PRIVATE sluice Threads::Threads ${CMAKE_DL_LIBS})
    set_target_properties(core_net_bench PROPERTIES
        CXX_STANDARD 17
        CXX_STANDARD_REQUIRED ON
        CXX_EXTENSIONS OFF
        ENABLE_EXPORTS ON
    )
    target_compile_options(core_net_bench PRIVATE ${SLUICE_TEST_COMPILE_OPTIONS})
endif()
