cmake_minimum_required(VERSION 3.20)
project(sluice VERSION 0.9.0 LANGUAGES C CXX)

option(SLUICE_BUILD_SHARED "Build libsluice as a shared library" ON)
option(SLUICE_BUILD_TESTS "Build Sluice unit and ABI tests" ON)
option(SLUICE_ENABLE_ASIO "Create build-tree Sluice::asio target (requires Standalone Asio)" OFF)
option(SLUICE_BUILD_ASIO_TESTS "Build Standalone Asio integration smoke tests" OFF)
option(SLUICE_BUILD_ASIO_MOCK_TESTS "Build offline Asio adapter unit & chaos tests using clean-room test shim" OFF)
set(SLUICE_ASIO_INCLUDE_DIR "" CACHE PATH "Optional include directory for Standalone Asio >= 1.38.2")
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
    src/core/timer_core.cc
    src/core/timer_heap.cc
    src/core/byte_gate.cc
    src/core/resource_lane.cc
    src/core/ordered_committer.cc
    src/core/group_core.cc
    src/capi/sluice_c_api.cc
)

include(CheckLinkerFlag)

# R5-P2-B02: Depth-aware generator-expression recombining & per-config option evaluator
# shared by both shared-library/C99 sanitizer detection and sluice_apply_coro_ubsan_workaround.
# Preserves semicolon-delimited multi-value genex payloads such as:
#   $<$<CONFIG:Debug,RelWithDebInfo>:-fsanitize=undefined;-fno-omit-frame-pointer>
function(_sluice_recombine_genex_list _in_list_var _out_list_var)
    set(_res "")
    set(_buf "")
    set(_depth 0)
    foreach(_tok IN LISTS ${_in_list_var})
        if(_depth GREATER 0)
            string(APPEND _buf ";${_tok}")
        else()
            set(_buf "${_tok}")
        endif()
        string(REGEX MATCHALL "\\$<" _opens "${_tok}")
        string(REGEX MATCHALL ">" _closes "${_tok}")
        list(LENGTH _opens _n_open)
        list(LENGTH _closes _n_close)
        math(EXPR _depth "${_depth} + ${_n_open} - ${_n_close}")
        if(_depth LESS 0)
            set(_depth 0)
        endif()
        if(_depth EQUAL 0)
            string(REPLACE ";" "__SLUICE_SEMI__" _encoded "${_buf}")
            list(APPEND _res "${_encoded}")
            set(_buf "")
        endif()
    endforeach()
    if(NOT "${_buf}" STREQUAL "")
        string(REPLACE ";" "__SLUICE_SEMI__" _encoded "${_buf}")
        list(APPEND _res "${_encoded}")
    endif()
    set(${_out_list_var} "${_res}" PARENT_SCOPE)
endfunction()

function(_sluice_cfg_list_matches _cfgs_csv _cfg_lower _out_bool_var)
    set(_matched FALSE)
    string(REPLACE "," ";" _cfg_list "${_cfgs_csv}")
    foreach(_oc IN LISTS _cfg_list)
        string(STRIP "${_oc}" _oc)
        string(TOLOWER "${_oc}" _oc_l)
        if(_oc_l STREQUAL "${_cfg_lower}")
            set(_matched TRUE)
            break()
        endif()
    endforeach()
    set(${_out_bool_var} "${_matched}" PARENT_SCOPE)
endfunction()

# R6-P2-B02: Exact static evaluation for per-config $<CONFIG:...>, $<NOT:$<CONFIG:...>>,
# and $<OR:$<CONFIG:...>,...> generator expressions. Never flatten/guess unknown genexes
# containing -fsanitize=; fail closed with an actionable FATAL_ERROR instead.
function(_sluice_eval_opts_for_cfg _raw_opts_var _cfg_lower _out_flags_var)
    set(_flags "${${_out_flags_var}}")
    _sluice_recombine_genex_list(${_raw_opts_var} _balanced_opts)
    foreach(_enc IN LISTS _balanced_opts)
        string(REPLACE "__SLUICE_SEMI__" ";" _opt "${_enc}")
        if(_opt MATCHES "^\\$<\\$<CONFIG:([^<>]+)>:([^<>]*)>$")
            set(_opt_cfgs_raw "${CMAKE_MATCH_1}")
            set(_opt_val "${CMAKE_MATCH_2}")
            _sluice_cfg_list_matches("${_opt_cfgs_raw}" "${_cfg_lower}" _applies)
            if(_applies)
                string(REPLACE ";" " " _opt_val_sp "${_opt_val}")
                string(APPEND _flags " ${_opt_val_sp}")
            endif()
        elseif(_opt MATCHES "^\\$<\\$<NOT:\\$<CONFIG:([^<>]+)>>:([^<>]*)>$")
            set(_opt_cfgs_raw "${CMAKE_MATCH_1}")
            set(_opt_val "${CMAKE_MATCH_2}")
            _sluice_cfg_list_matches("${_opt_cfgs_raw}" "${_cfg_lower}" _neg_match)
            if(NOT _neg_match)
                string(REPLACE ";" " " _opt_val_sp "${_opt_val}")
                string(APPEND _flags " ${_opt_val_sp}")
            endif()
        elseif(_opt MATCHES "^\\$<\\$<OR:(\\$<CONFIG:[^<>]+>([ \t]*,[ \t]*\\$<CONFIG:[^<>]+>)*)>:([^<>]*)>$")
            set(_or_body "${CMAKE_MATCH_1}")
            set(_opt_val "${CMAKE_MATCH_3}")
            set(_applies FALSE)
            string(REGEX MATCHALL "\\$<CONFIG:([^<>]+)>" _or_terms "${_or_body}")
            foreach(_term IN LISTS _or_terms)
                if(_term MATCHES "^\\$<CONFIG:([^<>]+)>$")
                    _sluice_cfg_list_matches("${CMAKE_MATCH_1}" "${_cfg_lower}" _t_match)
                    if(_t_match)
                        set(_applies TRUE)
                        break()
                    endif()
                endif()
            endforeach()
            if(_applies)
                string(REPLACE ";" " " _opt_val_sp "${_opt_val}")
                string(APPEND _flags " ${_opt_val_sp}")
            endif()
        elseif(_opt MATCHES "\\$<")
            if(_opt MATCHES "-fsanitize=")
                message(FATAL_ERROR
                    "Sluice: cannot statically evaluate sanitizer generator expression '${_opt}' "
                    "for configuration '${_cfg_lower}'. Please use per-config $<CONFIG:...>, "
                    "$<NOT:$<CONFIG:...>>, $<OR:$<CONFIG:...>,...> forms or CMAKE_<LANG>_FLAGS_<CONFIG>.")
            endif()
        else()
            string(APPEND _flags " ${_opt}")
        endif()
    endforeach()
    set(${_out_flags_var} "${_flags}" PARENT_SCOPE)
endfunction()

# R6-P2-M02: Preserve exact -fsanitize= / -fno-sanitize= override ordering (collapse only
# consecutive identical tokens so later overrides are never dropped by first-seen dedup).
function(_sluice_extract_san_tokens _flags_str _out_list_var)
    set(_toks "")
    set(_last_tok "")
    string(REGEX REPLACE "[;>:]" " " _flat "${_flags_str}")
    string(REGEX MATCHALL "(^|[ \t])(-f(no-)?sanitize=[^ \t]+)" _matches "${_flat}")
    foreach(_m IN LISTS _matches)
        string(STRIP "${_m}" _m)
        if(NOT "${_m}" STREQUAL "" AND NOT "${_m}" STREQUAL "${_last_tok}")
            list(APPEND _toks "${_m}")
            set(_last_tok "${_m}")
        endif()
    endforeach()
    set(${_out_list_var} "${_toks}" PARENT_SCOPE)
endfunction()

set(_sluice_c99_single_san_flags "")
set(_sluice_c99_single_needs_cxx_rt OFF)
set(_sluice_c99_san_cfgs "")
set(_sluice_c99_ubsan_cxx_cfgs "")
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
        # P2-R2-M04 / P2-R3-M04 / R5-P2-B02 / R5-P2-B03: handle single-config, multi-config,
        # AND semicolon-delimited multi-value generator expressions faithfully.
        set(_sluice_base_san_flags "${CMAKE_C_FLAGS} ${CMAKE_CXX_FLAGS} ${CMAKE_SHARED_LINKER_FLAGS}")
        get_directory_property(_sluice_dir_copts COMPILE_OPTIONS)
        get_directory_property(_sluice_dir_lopts LINK_OPTIONS)
        set(_sluice_dir_raw_opts "")
        if(_sluice_dir_copts)
            list(APPEND _sluice_dir_raw_opts ${_sluice_dir_copts})
        endif()
        if(_sluice_dir_lopts)
            list(APPEND _sluice_dir_raw_opts ${_sluice_dir_lopts})
        endif()
        if(CMAKE_CONFIGURATION_TYPES)
            foreach(_cfg IN LISTS CMAKE_CONFIGURATION_TYPES)
                string(TOUPPER "${_cfg}" _cfg_upper)
                string(TOLOWER "${_cfg}" _cfg_l)
                set(_cfg_san_flags "${_sluice_base_san_flags} ${CMAKE_C_FLAGS_${_cfg_upper}} ${CMAKE_CXX_FLAGS_${_cfg_upper}} ${CMAKE_SHARED_LINKER_FLAGS_${_cfg_upper}}")
                _sluice_eval_opts_for_cfg(_sluice_dir_raw_opts "${_cfg_l}" _cfg_san_flags)
                if(NOT _cfg_san_flags MATCHES "(^|[ \t;>:])-fsanitize=")
                    target_link_options(sluice PRIVATE "$<$<CONFIG:${_cfg}>:-Wl,--no-undefined>")
                else()
                    _sluice_extract_san_tokens("${_cfg_san_flags}" _cfg_san_toks)
                    if(_cfg_san_toks)
                        list(APPEND _sluice_c99_san_cfgs "${_cfg}")
                        set(_sluice_c99_san_flags_${_cfg} "${_cfg_san_toks}")
                        if(CMAKE_CXX_COMPILER_ID MATCHES "Clang" AND
                           _cfg_san_flags MATCHES "(^|[ \t;>:])-fsanitize=[^ \t;>]*(undefined|function)")
                            list(APPEND _sluice_c99_ubsan_cxx_cfgs "${_cfg}")
                        endif()
                    endif()
                endif()
            endforeach()
        else()
            set(_sluice_san_flags "${_sluice_base_san_flags}")
            set(_sluice_cur_cfg "${CMAKE_BUILD_TYPE}")
            string(TOLOWER "${_sluice_cur_cfg}" _cfg_l)
            if(_sluice_cur_cfg)
                string(TOUPPER "${_sluice_cur_cfg}" _sluice_bt_upper)
                string(APPEND _sluice_san_flags
                    " ${CMAKE_C_FLAGS_${_sluice_bt_upper}} ${CMAKE_CXX_FLAGS_${_sluice_bt_upper}} ${CMAKE_SHARED_LINKER_FLAGS_${_sluice_bt_upper}}")
            endif()
            _sluice_eval_opts_for_cfg(_sluice_dir_raw_opts "${_cfg_l}" _sluice_san_flags)
            if(NOT _sluice_san_flags MATCHES "(^|[ \t;>:])-fsanitize=")
                target_link_options(sluice PRIVATE "-Wl,--no-undefined")
            else()
                _sluice_extract_san_tokens("${_sluice_san_flags}" _sluice_c99_single_san_flags)
                if(CMAKE_CXX_COMPILER_ID MATCHES "Clang" AND
                   _sluice_san_flags MATCHES "(^|[ \t;>:])-fsanitize=[^ \t;>]*(undefined|function)")
                    set(_sluice_c99_single_needs_cxx_rt ON)
                endif()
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
                "-Wl,-U,_sluice_test_on_committer_drain_ready_before_sink"
                "-Wl,-U,_sluice_test_on_committer_after_arm_before_post"
                "-Wl,-U,_sluice_test_on_group_finish_between_counters"
                "-Wl,-U,_sluice_test_should_fail_atfork"
            )
        endif()
        set_target_properties(sluice PROPERTIES
            MACHO_COMPATIBILITY_VERSION 1.0.0
            MACHO_CURRENT_VERSION 1.7.0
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
        set(_raw_opts "")
        get_directory_property(_dir_opts COMPILE_OPTIONS)
        if(_dir_opts)
            list(APPEND _raw_opts ${_dir_opts})
        endif()
        get_target_property(_tgt_opts ${target_name} COMPILE_OPTIONS)
        if(_tgt_opts)
            list(APPEND _raw_opts ${_tgt_opts})
        endif()

        if(SLUICE_CORO_WORKAROUND_CLANG_UBSAN)
            check_cxx_compiler_flag("-fno-sanitize=function" SLUICE_HAS_NO_SANITIZE_FUNCTION)
            if(SLUICE_HAS_NO_SANITIZE_FUNCTION)
                target_compile_options(${target_name} PRIVATE -fno-sanitize=function)
            endif()
        elseif(CMAKE_CONFIGURATION_TYPES)
            set(_matched_cfgs "")
            foreach(_cfg IN LISTS CMAKE_CONFIGURATION_TYPES)
                string(TOUPPER "${_cfg}" _cfg_upper)
                string(TOLOWER "${_cfg}" _cfg_l)
                set(_cfg_san_flags "${CMAKE_CXX_FLAGS}")
                if(DEFINED CMAKE_CXX_FLAGS_${_cfg_upper})
                    string(APPEND _cfg_san_flags " ${CMAKE_CXX_FLAGS_${_cfg_upper}}")
                endif()
                _sluice_eval_opts_for_cfg(_raw_opts "${_cfg_l}" _cfg_san_flags)
                if(_cfg_san_flags MATCHES "(^|[ \t;>:])-fsanitize=[^ \t;>]*(undefined|function)")
                    list(APPEND _matched_cfgs "${_cfg}")
                endif()
            endforeach()
            if(_matched_cfgs)
                check_cxx_compiler_flag("-fno-sanitize=function" SLUICE_HAS_NO_SANITIZE_FUNCTION)
                if(SLUICE_HAS_NO_SANITIZE_FUNCTION)
                    foreach(_cfg IN LISTS _matched_cfgs)
                        target_compile_options(${target_name} PRIVATE "$<$<CONFIG:${_cfg}>:-fno-sanitize=function>")
                    endforeach()
                endif()
            endif()
        else()
            set(_coro_san_flags "${CMAKE_CXX_FLAGS}")
            set(_cur_cfg "${CMAKE_BUILD_TYPE}")
            string(TOLOWER "${_cur_cfg}" _cfg_l)
            if(_cur_cfg)
                string(TOUPPER "${_cur_cfg}" _coro_bt_upper)
                string(APPEND _coro_san_flags " ${CMAKE_CXX_FLAGS_${_coro_bt_upper}}")
            endif()
            _sluice_eval_opts_for_cfg(_raw_opts "${_cfg_l}" _coro_san_flags)
            if(_coro_san_flags MATCHES "(^|[ \t;>:])-fsanitize=[^ \t;>]*(undefined|function)")
                check_cxx_compiler_flag("-fno-sanitize=function" SLUICE_HAS_NO_SANITIZE_FUNCTION)
                if(SLUICE_HAS_NO_SANITIZE_FUNCTION)
                    target_compile_options(${target_name} PRIVATE -fno-sanitize=function)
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

add_library(sluice_execution INTERFACE)
add_library(Sluice::execution ALIAS sluice_execution)
set_target_properties(sluice_execution PROPERTIES EXPORT_NAME execution)
target_link_libraries(sluice_execution INTERFACE sluice_cxx)
target_compile_features(sluice_execution INTERFACE cxx_std_20)

if(SLUICE_ENABLE_ASIO OR SLUICE_BUILD_ASIO_TESTS)
    set(_sluice_asio_ok FALSE)
    set(_sluice_asio_err_msg "")
    set(_sluice_asio_explicit_dir "")
    set(_sluice_asio_link_target "")

    if(DEFINED SLUICE_ASIO_INCLUDE_DIR AND NOT "${SLUICE_ASIO_INCLUDE_DIR}" STREQUAL "")
        set(_sluice_asio_explicit_dir "${SLUICE_ASIO_INCLUDE_DIR}")
    elseif(DEFINED ENV{SLUICE_ASIO_INCLUDE_DIR} AND NOT "$ENV{SLUICE_ASIO_INCLUDE_DIR}" STREQUAL "")
        set(_sluice_asio_explicit_dir "$ENV{SLUICE_ASIO_INCLUDE_DIR}")
    endif()

    # Helper macro: validate literal directory contains asio/version.hpp with ASIO_VERSION >= 103802
    macro(_sluice_validate_asio_dir _dir_in _out_ok _out_err)
        set(${_out_ok} FALSE)
        set(${_out_err} "")
        if(NOT EXISTS "${_dir_in}/asio/version.hpp")
            set(${_out_err} "Could not locate asio/version.hpp in directory: ${_dir_in}")
        else()
            file(STRINGS "${_dir_in}/asio/version.hpp" _ver_lines
                 REGEX "^[ \t]*#[ \t]*define[ \t]+ASIO_VERSION[ \t]+[0-9]+")
            set(_ver_val "")
            foreach(_vl IN LISTS _ver_lines)
                if(_vl MATCHES "^[ \t]*#[ \t]*define[ \t]+ASIO_VERSION[ \t]+([0-9]+)")
                    set(_ver_val "${CMAKE_MATCH_1}")
                    break()
                endif()
            endforeach()
            if("${_ver_val}" STREQUAL "")
                set(${_out_err} "Failed to parse ASIO_VERSION from ${_dir_in}/asio/version.hpp")
            elseif(_ver_val LESS 103802)
                set(${_out_err} "Found ASIO_VERSION=${_ver_val} in ${_dir_in}/asio/version.hpp, requires >= 103802 (Standalone Asio 1.38.2)")
            else()
                set(${_out_ok} TRUE)
            endif()
        endif()
    endmacro()

    # P2-R4-B01 + R5-P2-B01: Recursively collect ALL ordered INTERFACE_INCLUDE_DIRECTORIES
    # (actual search paths) and GLOBAL INTERFACE_SYSTEM_INCLUDE_DIRECTORIES markers across the
    # entire transitive closure first, then classify ordinary (-I) before system (-isystem) once
    # traversal completes. Also detects IMPORTED sub-targets whose implicit SYSTEM semantics
    # cannot be faithfully reconstructed for an ordinary root target.
    function(_sluice_collect_transitive_includes _tgt _visited_var _out_all_inc_var _out_sys_markers_var _out_unres_var _out_imp_deps_var)
        set(_visited "${${_visited_var}}")
        get_target_property(_real ${_tgt} ALIASED_TARGET)
        if(NOT _real)
            set(_real "${_tgt}")
        endif()
        list(FIND _visited "${_real}" _idx)
        if(NOT _idx EQUAL -1)
            return()
        endif()
        list(APPEND _visited "${_real}")

        set(_all_inc "${${_out_all_inc_var}}")
        set(_sys_markers "${${_out_sys_markers_var}}")
        set(_unres "${${_out_unres_var}}")
        set(_imp_deps "${${_out_imp_deps_var}}")

        get_target_property(_sub_imported "${_real}" IMPORTED)
        if(_sub_imported)
            list(APPEND _imp_deps "${_real}")
            set(${_visited_var} "${_visited}" PARENT_SCOPE)
            set(${_out_all_inc_var} "${_all_inc}" PARENT_SCOPE)
            set(${_out_sys_markers_var} "${_sys_markers}" PARENT_SCOPE)
            set(${_out_unres_var} "${_unres}" PARENT_SCOPE)
            set(${_out_imp_deps_var} "${_imp_deps}" PARENT_SCOPE)
            return()
        endif()

        get_target_property(_raw_sys "${_real}" INTERFACE_SYSTEM_INCLUDE_DIRECTORIES)
        if(_raw_sys)
            foreach(_d IN LISTS _raw_sys)
                if(_d MATCHES "^\\$<INSTALL_INTERFACE:.*>$")
                    continue()
                elseif(_d MATCHES "^\\$<BUILD_INTERFACE:(.*)>$")
                    set(_inner "${CMAKE_MATCH_1}")
                    if(_inner MATCHES "\\$<")
                        list(APPEND _unres "${_d}")
                    else()
                        get_filename_component(_norm "${_inner}" REALPATH)
                        list(APPEND _sys_markers "${_inner}" "${_norm}")
                    endif()
                elseif(_d MATCHES "\\$<")
                    list(APPEND _unres "${_d}")
                else()
                    get_filename_component(_norm "${_d}" REALPATH)
                    list(APPEND _sys_markers "${_d}" "${_norm}")
                endif()
            endforeach()
        endif()

        # R6-P2-B01: CMake 3.25+ target property SYSTEM=TRUE treats all of this target's
        # INTERFACE_INCLUDE_DIRECTORIES as system (-isystem) directories for consumers.
        get_target_property(_tgt_sys "${_real}" SYSTEM)
        if(_tgt_sys MATCHES "\\$<")
            list(APPEND _unres "SYSTEM=${_tgt_sys}")
        endif()

        get_target_property(_raw_inc "${_real}" INTERFACE_INCLUDE_DIRECTORIES)
        if(_raw_inc)
            foreach(_d IN LISTS _raw_inc)
                if(_d MATCHES "^\\$<INSTALL_INTERFACE:.*>$")
                    continue()
                elseif(_d MATCHES "^\\$<BUILD_INTERFACE:(.*)>$")
                    set(_inner "${CMAKE_MATCH_1}")
                    if(_inner MATCHES "\\$<")
                        list(APPEND _unres "${_d}")
                    else()
                        list(APPEND _all_inc "${_inner}")
                        if(_tgt_sys)
                            get_filename_component(_norm "${_inner}" REALPATH)
                            list(APPEND _sys_markers "${_inner}" "${_norm}")
                        endif()
                    endif()
                elseif(_d MATCHES "\\$<")
                    list(APPEND _unres "${_d}")
                else()
                    list(APPEND _all_inc "${_d}")
                    if(_tgt_sys)
                        get_filename_component(_norm "${_d}" REALPATH)
                        list(APPEND _sys_markers "${_d}" "${_norm}")
                    endif()
                endif()
            endforeach()
        endif()

        get_target_property(_links "${_real}" INTERFACE_LINK_LIBRARIES)
        if(_links)
            foreach(_dep IN LISTS _links)
                if(_dep MATCHES "^\\$<INSTALL_INTERFACE:.*>$")
                    continue()
                elseif(_dep MATCHES "^\\$<BUILD_INTERFACE:(.*)>$")
                    set(_dep "${CMAKE_MATCH_1}")
                endif()
                if(_dep MATCHES "\\$<")
                    list(APPEND _unres "${_dep}")
                elseif(TARGET "${_dep}")
                    _sluice_collect_transitive_includes(
                        "${_dep}" _visited _all_inc _sys_markers _unres _imp_deps)
                endif()
            endforeach()
        endif()

        set(${_visited_var} "${_visited}" PARENT_SCOPE)
        set(${_out_all_inc_var} "${_all_inc}" PARENT_SCOPE)
        set(${_out_sys_markers_var} "${_sys_markers}" PARENT_SCOPE)
        set(${_out_unres_var} "${_unres}" PARENT_SCOPE)
        set(${_out_imp_deps_var} "${_imp_deps}" PARENT_SCOPE)
    endfunction()

    # Helper function: validate an existing/config TARGET asio::asio
    # P2-R4-B01 / R5-P2-B01 / P2-R3-M01 / P2-R3-M02: dereference ALIASED_TARGET, preserve
    # cross-target normal (-I) before system (-isystem) include precedence, reject SYSTEM-only
    # targets with no INTERFACE_INCLUDE_DIRECTORIES and ordinary targets linking IMPORTED
    # sub-targets with unfaithful implicit SYSTEM semantics, pass ${_real_tgt} for IMPORTED
    # targets, and emit bracketed diagnostic markers.
    function(_sluice_validate_asio_target _tgt_in _out_ok _out_err)
        set(_ok FALSE)
        set(_err "")
        get_target_property(_real_tgt ${_tgt_in} ALIASED_TARGET)
        if(NOT _real_tgt)
            set(_real_tgt ${_tgt_in})
        endif()
        get_target_property(_is_imported ${_real_tgt} IMPORTED)

        set(_visited "")
        set(_all_inc_dirs "")
        set(_sys_markers "")
        set(_normal_inc_dirs "")
        set(_sys_inc_dirs "")
        set(_resolved_inc_dirs "")
        set(_unresolvable_genex "")
        set(_imported_deps "")
        if(NOT _is_imported)
            _sluice_collect_transitive_includes(
                "${_real_tgt}" _visited _all_inc_dirs _sys_markers _unresolvable_genex _imported_deps)
            if(_unresolvable_genex)
                set(_err "Target ${_tgt_in} has unresolvable generator expressions (${_unresolvable_genex}); cannot verify ASIO_VERSION faithfully — please specify SLUICE_ASIO_INCLUDE_DIR")
                set(${_out_ok} FALSE PARENT_SCOPE)
                set(${_out_err} "${_err}" PARENT_SCOPE)
                return()
            endif()
            if(_imported_deps)
                set(_err "Target ${_tgt_in} transitively links IMPORTED sub-target(s) (${_imported_deps}) whose implicit SYSTEM include semantics cannot be faithfully reconstructed for an ordinary target — please specify SLUICE_ASIO_INCLUDE_DIR")
                set(${_out_ok} FALSE PARENT_SCOPE)
                set(${_out_err} "${_err}" PARENT_SCOPE)
                return()
            endif()
            # Classify every search dir against the GLOBAL transitive _sys_markers set (R5-P2-B01).
            foreach(_d IN LISTS _all_inc_dirs)
                get_filename_component(_norm "${_d}" REALPATH)
                list(FIND _sys_markers "${_d}" _sidx1)
                list(FIND _sys_markers "${_norm}" _sidx2)
                if(NOT _sidx1 EQUAL -1 OR NOT _sidx2 EQUAL -1)
                    list(APPEND _sys_inc_dirs "${_d}")
                else()
                    list(APPEND _normal_inc_dirs "${_d}")
                endif()
            endforeach()
            # Compiler searches all ordinary (-I) include dirs BEFORE any system (-isystem) dirs.
            set(_resolved_inc_dirs ${_normal_inc_dirs} ${_sys_inc_dirs})
            if(NOT _resolved_inc_dirs)
                set(_err "Target ${_tgt_in} provides no verifiable include directories (including transitive INTERFACE_LINK_LIBRARIES; INTERFACE_SYSTEM_INCLUDE_DIRECTORIES alone does not add search paths); please specify SLUICE_ASIO_INCLUDE_DIR")
                set(${_out_ok} FALSE PARENT_SCOPE)
                set(${_out_err} "${_err}" PARENT_SCOPE)
                return()
            endif()
            set(_lit_ver_file "")
            foreach(_d IN LISTS _resolved_inc_dirs)
                if(EXISTS "${_d}/asio/version.hpp")
                    set(_lit_ver_file "${_d}/asio/version.hpp")
                    break()
                endif()
            endforeach()
            if(NOT "${_lit_ver_file}" STREQUAL "")
                get_filename_component(_lit_dir "${_lit_ver_file}" DIRECTORY)
                get_filename_component(_lit_root "${_lit_dir}" DIRECTORY)
                _sluice_validate_asio_dir("${_lit_root}" _ok _err)
                if(NOT _ok AND _err MATCHES "requires >= 103802")
                    string(APPEND _err " [SLUICE_ASIO_PROBE_VERSION_TOO_OLD]")
                endif()
                set(${_out_ok} "${_ok}" PARENT_SCOPE)
                set(${_out_err} "${_err}" PARENT_SCOPE)
                return()
            endif()
        endif()

        set(_probe_src "${CMAKE_CURRENT_BINARY_DIR}/sluice_asio_ver_probe.cc")
        file(WRITE "${_probe_src}"
            "#include <asio/version.hpp>\n"
            "#if !defined(ASIO_VERSION)\n"
            "#  error \"SLUICE_ASIO_PROBE_MISSING_MACRO: ASIO_VERSION not defined\"\n"
            "#elif ASIO_VERSION < 103802\n"
            "#  error \"SLUICE_ASIO_PROBE_VERSION_TOO_OLD: Standalone Asio >= 1.38.2 (ASIO_VERSION >= 103802) required\"\n"
            "#endif\n"
            "void sluice_asio_ver_probe_ok() {}\n")
        set(_had_try_type FALSE)
        if(DEFINED CMAKE_TRY_COMPILE_TARGET_TYPE)
            set(_had_try_type TRUE)
            set(_saved_try_type "${CMAKE_TRY_COMPILE_TARGET_TYPE}")
        endif()
        set(CMAKE_TRY_COMPILE_TARGET_TYPE STATIC_LIBRARY)
        unset(_sluice_asio_probe_ok CACHE)
        set(_probe_out "")
        if(_is_imported)
            try_compile(_sluice_asio_probe_ok
                "${CMAKE_CURRENT_BINARY_DIR}/sluice_asio_ver_probe_build"
                SOURCES "${_probe_src}"
                LINK_LIBRARIES ${_real_tgt}
                CXX_STANDARD 17
                CXX_STANDARD_REQUIRED ON
                OUTPUT_VARIABLE _probe_out)
        else()
            try_compile(_sluice_asio_probe_ok
                "${CMAKE_CURRENT_BINARY_DIR}/sluice_asio_ver_probe_build"
                SOURCES "${_probe_src}"
                CMAKE_FLAGS "-DINCLUDE_DIRECTORIES=${_resolved_inc_dirs}"
                CXX_STANDARD 17
                CXX_STANDARD_REQUIRED ON
                OUTPUT_VARIABLE _probe_out)
        endif()
        set(_probe_result "${_sluice_asio_probe_ok}")
        unset(_sluice_asio_probe_ok CACHE)
        if(_had_try_type)
            set(CMAKE_TRY_COMPILE_TARGET_TYPE "${_saved_try_type}")
        else()
            unset(CMAKE_TRY_COMPILE_TARGET_TYPE)
        endif()
        if(_probe_result)
            set(_ok TRUE)
        else()
            if(_probe_out MATCHES "SLUICE_ASIO_PROBE_VERSION_TOO_OLD")
                set(_err "Target ${_tgt_in} failed version check [SLUICE_ASIO_PROBE_VERSION_TOO_OLD] (requires ASIO_VERSION >= 103802). Probe output:\n${_probe_out}")
            elseif(_probe_out MATCHES "SLUICE_ASIO_PROBE_MISSING_MACRO")
                set(_err "Target ${_tgt_in} header lacks ASIO_VERSION [SLUICE_ASIO_PROBE_MISSING_MACRO]. Probe output:\n${_probe_out}")
            else()
                set(_err "Target ${_tgt_in} failed to compile/include <asio/version.hpp> [SLUICE_ASIO_PROBE_COMPILE_ERROR]. Probe output:\n${_probe_out}")
            endif()
        endif()
        set(${_out_ok} "${_ok}" PARENT_SCOPE)
        set(${_out_err} "${_err}" PARENT_SCOPE)
    endfunction()

    set(_sluice_asio_backend_id "")

    # 4-step Asio resolution order (P3-B1 / P3-B2 / P3-B3 / P2-R3-B02):
    # Step 1: Explicit SLUICE_ASIO_INCLUDE_DIR (highest priority; never falls back on failure)
    if(NOT "${_sluice_asio_explicit_dir}" STREQUAL "")
        _sluice_validate_asio_dir("${_sluice_asio_explicit_dir}" _sluice_asio_ok _sluice_asio_err_msg)
        if(_sluice_asio_ok)
            get_filename_component(_sluice_asio_real_dir "${_sluice_asio_explicit_dir}" REALPATH)
            set(_sluice_asio_backend_id "DIR:${_sluice_asio_real_dir}")
            if(NOT TARGET asio::asio)
                add_library(asio::asio INTERFACE IMPORTED)
                set_target_properties(asio::asio PROPERTIES
                    INTERFACE_INCLUDE_DIRECTORIES "${_sluice_asio_explicit_dir}"
                    INTERFACE_COMPILE_DEFINITIONS "ASIO_STANDALONE"
                    SLUICE_ASIO_BACKEND_ID "${_sluice_asio_backend_id}"
                )
                if(WIN32)
                    set_target_properties(asio::asio PROPERTIES
                        INTERFACE_LINK_LIBRARIES "Threads::Threads;ws2_32;mswsock"
                    )
                else()
                    set_target_properties(asio::asio PROPERTIES
                        INTERFACE_LINK_LIBRARIES "Threads::Threads"
                    )
                endif()
                set(_sluice_asio_link_target asio::asio)
            else()
                # Existing parent asio::asio target: keep it untouched and bind Sluice::asio
                # to an isolated explicit target so explicit SLUICE_ASIO_INCLUDE_DIR wins!
                if(NOT TARGET sluice_asio_explicit_backend)
                    add_library(sluice_asio_explicit_backend INTERFACE IMPORTED)
                    set_target_properties(sluice_asio_explicit_backend PROPERTIES
                        INTERFACE_INCLUDE_DIRECTORIES "${_sluice_asio_explicit_dir}"
                        INTERFACE_COMPILE_DEFINITIONS "ASIO_STANDALONE"
                        SLUICE_ASIO_BACKEND_ID "${_sluice_asio_backend_id}"
                    )
                    if(WIN32)
                        set_target_properties(sluice_asio_explicit_backend PROPERTIES
                            INTERFACE_LINK_LIBRARIES "Threads::Threads;ws2_32;mswsock"
                        )
                    else()
                        set_target_properties(sluice_asio_explicit_backend PROPERTIES
                            INTERFACE_LINK_LIBRARIES "Threads::Threads"
                        )
                    endif()
                endif()
                set(_sluice_asio_link_target sluice_asio_explicit_backend)
            endif()
        endif()
    # Step 2: Existing TARGET asio::asio
    elseif(TARGET asio::asio)
        _sluice_validate_asio_target(asio::asio _sluice_asio_ok _sluice_asio_err_msg)
        if(_sluice_asio_ok)
            set(_sluice_asio_link_target asio::asio)
            get_target_property(_sluice_existing_id asio::asio SLUICE_ASIO_BACKEND_ID)
            if(_sluice_existing_id)
                set(_sluice_asio_backend_id "${_sluice_existing_id}")
            else()
                set(_sluice_asio_backend_id "TARGET:asio::asio")
            endif()
        endif()
    else()
        # Step 3: find_package(asio CONFIG QUIET)
        find_package(asio CONFIG QUIET)
        if(TARGET asio::asio)
            _sluice_validate_asio_target(asio::asio _sluice_asio_ok _sluice_asio_err_msg)
            if(_sluice_asio_ok)
                set(_sluice_asio_link_target asio::asio)
                get_target_property(_sluice_existing_id asio::asio SLUICE_ASIO_BACKEND_ID)
                if(_sluice_existing_id)
                    set(_sluice_asio_backend_id "${_sluice_existing_id}")
                else()
                    set(_sluice_asio_backend_id "TARGET:asio::asio")
                endif()
            endif()
        else()
            # Step 4: find_path fallback for header-only Asio installs (P3-B3)
            unset(_sluice_asio_found_dir CACHE)
            find_path(_sluice_asio_found_dir
                NAMES asio/version.hpp
                PATH_SUFFIXES include)
            if(_sluice_asio_found_dir)
                _sluice_validate_asio_dir("${_sluice_asio_found_dir}" _sluice_asio_ok _sluice_asio_err_msg)
                if(_sluice_asio_ok)
                    get_filename_component(_sluice_asio_real_dir "${_sluice_asio_found_dir}" REALPATH)
                    set(_sluice_asio_backend_id "DIR:${_sluice_asio_real_dir}")
                    add_library(asio::asio INTERFACE IMPORTED)
                    set_target_properties(asio::asio PROPERTIES
                        INTERFACE_INCLUDE_DIRECTORIES "${_sluice_asio_found_dir}"
                        INTERFACE_COMPILE_DEFINITIONS "ASIO_STANDALONE"
                        SLUICE_ASIO_BACKEND_ID "${_sluice_asio_backend_id}"
                    )
                    if(WIN32)
                        set_target_properties(asio::asio PROPERTIES
                            INTERFACE_LINK_LIBRARIES "Threads::Threads;ws2_32;mswsock"
                        )
                    else()
                        set_target_properties(asio::asio PROPERTIES
                            INTERFACE_LINK_LIBRARIES "Threads::Threads"
                        )
                    endif()
                    set(_sluice_asio_link_target asio::asio)
                endif()
            else()
                set(_sluice_asio_err_msg
                    "SLUICE_ENABLE_ASIO / SLUICE_BUILD_ASIO_TESTS requires Standalone Asio >= 1.38.2 (provide -DSLUICE_ASIO_INCLUDE_DIR=<dir>, target asio::asio, asio-config.cmake, or install asio/version.hpp in CMAKE_PREFIX_PATH)")
            endif()
            unset(_sluice_asio_found_dir CACHE)
        endif()
    endif()

    if(NOT _sluice_asio_ok)
        message(FATAL_ERROR "${_sluice_asio_err_msg}")
    endif()

    add_library(sluice_asio INTERFACE)
    add_library(Sluice::asio ALIAS sluice_asio)
    target_link_libraries(sluice_asio INTERFACE sluice_cxx ${_sluice_asio_link_target})
    set_target_properties(sluice_asio PROPERTIES SLUICE_ASIO_BACKEND_ID "${_sluice_asio_backend_id}")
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

install(TARGETS sluice sluice_c sluice_cxx sluice_cxx_coro sluice_execution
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
        # Keep runtime deps in Libs: so pure-C `cc` consumers link without --static;
        # leave Libs.private: empty to avoid duplicating -lc++/-lstdc++ under --static.
        set(SLUICE_PC_LIBS_EXTRA " ${_sluice_pc_static_deps_str}")
        set(SLUICE_PC_LIBS_PRIVATE "")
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

# R5-P2-B03 + R6-P2-B03: Never GLOB_RECURSE / blind-pick libclang_rt.*_cxx*.a across architectures.
# Pass the exact detected sanitizer link options per matching config (plus Clang's
# -fsanitize-link-c++-runtime when supported by the C driver via check_linker_flag with
# semicolon-separated CMake list and per-config+flags cache variable), keeping non-sanitizer
# configs (e.g. Release) on pure C linking with zero sanitizer runtime.
function(_sluice_apply_c99_ubsan_linker target_name)
    if(_sluice_c99_san_cfgs)
        foreach(_ucfg IN LISTS _sluice_c99_san_cfgs)
            set(_cfg_flags "${_sluice_c99_san_flags_${_ucfg}}")
            foreach(_sf IN LISTS _cfg_flags)
                target_link_options(${target_name} PRIVATE "$<$<CONFIG:${_ucfg}>:${_sf}>")
            endforeach()
            list(FIND _sluice_c99_ubsan_cxx_cfgs "${_ucfg}" _needs_cxx_rt)
            if(NOT _needs_cxx_rt EQUAL -1)
                set(_probe_flags ${_cfg_flags} "-fsanitize-link-c++-runtime")
                string(MD5 _probe_hash "${_ucfg};${_probe_flags}")
                set(_cache_var "_sluice_c_san_cxx_rt_${_probe_hash}")
                check_linker_flag(C "${_probe_flags}" "${_cache_var}")
                if(${_cache_var})
                    target_link_options(${target_name} PRIVATE "$<$<CONFIG:${_ucfg}>:-fsanitize-link-c++-runtime>")
                else()
                    # Linux Clang <= 14 C driver requires explicit C++ stdlib when linking
                    # UBSan's C++ runtime archive into a C99 target; probe per-config so
                    # non-UBSan configs (e.g. Release) remain zero-C++-dependency.
                    set(_matched_cxx_stdlib "")
                    foreach(_cxx_stdlib IN ITEMS "-lstdc++" "-lc++")
                        set(_fb_probe_flags ${_cfg_flags} "-fsanitize-link-c++-runtime" "${_cxx_stdlib}")
                        string(MD5 _fb_probe_hash "${_ucfg};${_fb_probe_flags}")
                        set(_fb_cache_var "_sluice_c_san_cxx_rt_${_fb_probe_hash}")
                        check_linker_flag(C "${_fb_probe_flags}" "${_fb_cache_var}")
                        if(${_fb_cache_var})
                            set(_matched_cxx_stdlib "${_cxx_stdlib}")
                            break()
                        endif()
                    endforeach()
                    if(_matched_cxx_stdlib)
                        target_link_options(${target_name} PRIVATE
                            "$<$<CONFIG:${_ucfg}>:-fsanitize-link-c++-runtime>"
                            "$<$<CONFIG:${_ucfg}>:${_matched_cxx_stdlib}>"
                        )
                    else()
                        message(FATAL_ERROR
                            "Sluice: C driver '${CMAKE_C_COMPILER_ID}' does not support "
                            "(${_probe_flags}) or -lstdc++/-lc++ fallbacks for Multi-Config UBSan config '${_ucfg}' on ${target_name}; "
                            "cannot link C99 example with Clang C++ UBSan runtime cleanly.")
                    endif()
                endif()
            endif()
        endforeach()
    elseif(_sluice_c99_single_san_flags OR _sluice_c99_single_needs_cxx_rt)
        if(_sluice_c99_single_needs_cxx_rt)
            set(_probe_flags ${_sluice_c99_single_san_flags} "-fsanitize-link-c++-runtime")
            string(MD5 _probe_hash "single;${CMAKE_BUILD_TYPE};${_probe_flags}")
            set(_cache_var "_sluice_c_san_cxx_rt_${_probe_hash}")
            check_linker_flag(C "${_probe_flags}" "${_cache_var}")
            if(${_cache_var})
                target_link_options(${target_name} PRIVATE ${_sluice_c99_single_san_flags} "-fsanitize-link-c++-runtime")
            else()
                set_target_properties(${target_name} PROPERTIES LINKER_LANGUAGE CXX)
                if(_sluice_c99_single_san_flags)
                    target_link_options(${target_name} PRIVATE ${_sluice_c99_single_san_flags})
                endif()
            endif()
        else()
            target_link_options(${target_name} PRIVATE ${_sluice_c99_single_san_flags})
        endif()
    endif()
endfunction()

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
    _sluice_apply_c99_ubsan_linker(test_c_abi_compat)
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
    _sluice_apply_c99_ubsan_linker(test_v03_c99_cq)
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

    # SLUICE_1.5 Wave C pure-core C99 ABI & frozen v1.4 compatibility tests
    add_executable(test_v06_sluice15_core
        tests/test_v06_sluice15_core.cc
        tests/test_v02_alloc_interpose.cc
    )
    target_link_libraries(test_v06_sluice15_core PRIVATE sluice Threads::Threads ${CMAKE_DL_LIBS})
    target_include_directories(test_v06_sluice15_core PRIVATE ${CMAKE_CURRENT_SOURCE_DIR}/src)
    set_target_properties(test_v06_sluice15_core PROPERTIES
        CXX_STANDARD 17
        CXX_STANDARD_REQUIRED ON
        CXX_EXTENSIONS OFF
        ENABLE_EXPORTS ON
    )
    target_compile_options(test_v06_sluice15_core PRIVATE ${SLUICE_TEST_COMPILE_OPTIONS})
    if(SLUICE_ENABLE_TEST_HOOKS)
        target_compile_definitions(test_v06_sluice15_core PRIVATE SLUICE_ENABLE_TEST_HOOKS=1)
    endif()
    add_test(NAME test_v06_sluice15_core COMMAND test_v06_sluice15_core)
    set_tests_properties(test_v06_sluice15_core PROPERTIES TIMEOUT 90)

    # v0.7.0 PR-1 (#34 Opt-2) cancel snapshot table zero-alloc & overflow chain tests
    add_executable(test_v07_opt2_cancel_table
        tests/test_v07_opt2_cancel_table.cc
        tests/test_v02_alloc_interpose.cc
    )
    target_link_libraries(test_v07_opt2_cancel_table PRIVATE sluice Threads::Threads ${CMAKE_DL_LIBS})
    target_include_directories(test_v07_opt2_cancel_table PRIVATE ${CMAKE_CURRENT_SOURCE_DIR}/src)
    set_target_properties(test_v07_opt2_cancel_table PROPERTIES
        CXX_STANDARD 17
        CXX_STANDARD_REQUIRED ON
        CXX_EXTENSIONS OFF
        ENABLE_EXPORTS ON
    )
    target_compile_options(test_v07_opt2_cancel_table PRIVATE ${SLUICE_TEST_COMPILE_OPTIONS})
    if(SLUICE_ENABLE_TEST_HOOKS)
        target_compile_definitions(test_v07_opt2_cancel_table PRIVATE SLUICE_ENABLE_TEST_HOOKS=1)
    endif()
    add_test(NAME test_v07_opt2_cancel_table COMMAND test_v07_opt2_cancel_table)
    set_tests_properties(test_v07_opt2_cancel_table PROPERTIES TIMEOUT 90)

    # v0.7.0 PR-2 (#35 Opt-1 + Opt-4) cacheline layout, RMW removal, short-circuit, sharded hist tests
    add_executable(test_v07_opt1_opt4
        tests/test_v07_opt1_opt4.cc
    )
    target_link_libraries(test_v07_opt1_opt4 PRIVATE sluice Threads::Threads ${CMAKE_DL_LIBS})
    target_include_directories(test_v07_opt1_opt4 PRIVATE ${CMAKE_CURRENT_SOURCE_DIR}/src)
    set_target_properties(test_v07_opt1_opt4 PROPERTIES
        CXX_STANDARD 17
        CXX_STANDARD_REQUIRED ON
        CXX_EXTENSIONS OFF
    )
    target_compile_options(test_v07_opt1_opt4 PRIVATE ${SLUICE_TEST_COMPILE_OPTIONS})
    add_test(NAME test_v07_opt1_opt4 COMMAND test_v07_opt1_opt4)
    set_tests_properties(test_v07_opt1_opt4 PROPERTIES TIMEOUT 90)

    # v0.7.0 PR-3 (#36 Opt-3) EngineCore wakeup gating, active_notifiers_ quiesce fence & fusion tests
    add_executable(test_v07_opt3_engine_wakeup
        tests/test_v07_opt3_engine_wakeup.cc
    )
    target_link_libraries(test_v07_opt3_engine_wakeup PRIVATE sluice Threads::Threads ${CMAKE_DL_LIBS})
    target_include_directories(test_v07_opt3_engine_wakeup PRIVATE ${CMAKE_CURRENT_SOURCE_DIR}/src)
    set_target_properties(test_v07_opt3_engine_wakeup PROPERTIES
        CXX_STANDARD 17
        CXX_STANDARD_REQUIRED ON
        CXX_EXTENSIONS OFF
    )
    target_compile_options(test_v07_opt3_engine_wakeup PRIVATE ${SLUICE_TEST_COMPILE_OPTIONS})
    add_test(NAME test_v07_opt3_engine_wakeup COMMAND test_v07_opt3_engine_wakeup)
    set_tests_properties(test_v07_opt3_engine_wakeup PROPERTIES TIMEOUT 90)

    add_executable(test_v06_abi_v14_compat
        tests/test_v06_abi_v14_compat.c
        tests/test_v02_alloc_interpose.cc
    )
    target_include_directories(test_v06_abi_v14_compat BEFORE PRIVATE ${CMAKE_CURRENT_SOURCE_DIR}/tests/abi/v1_4)
    target_link_libraries(test_v06_abi_v14_compat PRIVATE sluice ${CMAKE_DL_LIBS})
    set_target_properties(test_v06_abi_v14_compat PROPERTIES
        C_STANDARD 99
        C_STANDARD_REQUIRED ON
        C_EXTENSIONS OFF
        CXX_STANDARD 17
        CXX_STANDARD_REQUIRED ON
        CXX_EXTENSIONS OFF
        ENABLE_EXPORTS ON
    )
    target_compile_options(test_v06_abi_v14_compat PRIVATE ${SLUICE_TEST_COMPILE_OPTIONS})
    add_test(NAME test_v06_abi_v14_compat COMMAND test_v06_abi_v14_compat)

    add_executable(test_v06_cxx_noexcept_cxx17 tests/test_v06_cxx_noexcept.cc)
    target_link_libraries(test_v06_cxx_noexcept_cxx17 PRIVATE Sluice::cxx Threads::Threads)
    set_target_properties(test_v06_cxx_noexcept_cxx17 PROPERTIES
        CXX_STANDARD 17
        CXX_STANDARD_REQUIRED ON
        CXX_EXTENSIONS OFF
    )
    target_compile_options(test_v06_cxx_noexcept_cxx17 PRIVATE
        ${SLUICE_CXX_NOEXCEPT_COMPILE_OPTIONS}
        $<$<BOOL:${MSVC}>:/WX>
    )
    target_compile_definitions(test_v06_cxx_noexcept_cxx17 PRIVATE SLUICE_CXX_FORBID_HEAP_ALLOC=1)
    add_test(NAME test_v06_cxx_noexcept_cxx17 COMMAND test_v06_cxx_noexcept_cxx17)

    add_executable(test_v06_cxx_noexcept_cxx20 tests/test_v06_cxx_noexcept.cc)
    target_link_libraries(test_v06_cxx_noexcept_cxx20 PRIVATE Sluice::cxx_coro Threads::Threads)
    set_target_properties(test_v06_cxx_noexcept_cxx20 PROPERTIES
        CXX_STANDARD 20
        CXX_STANDARD_REQUIRED ON
        CXX_EXTENSIONS OFF
    )
    target_compile_options(test_v06_cxx_noexcept_cxx20 PRIVATE
        ${SLUICE_CXX_NOEXCEPT_COMPILE_OPTIONS}
        $<$<BOOL:${MSVC}>:/WX>
    )
    target_compile_definitions(test_v06_cxx_noexcept_cxx20 PRIVATE SLUICE_CXX_FORBID_HEAP_ALLOC=1)
    sluice_apply_coro_ubsan_workaround(test_v06_cxx_noexcept_cxx20)
    add_test(NAME test_v06_cxx_noexcept_cxx20 COMMAND test_v06_cxx_noexcept_cxx20)

    add_executable(test_v06_cxx_runtime
        tests/test_v06_cxx_runtime.cc
        tests/test_v02_alloc_interpose.cc
    )
    target_link_libraries(test_v06_cxx_runtime PRIVATE Sluice::cxx_coro Threads::Threads ${CMAKE_DL_LIBS})
    set_target_properties(test_v06_cxx_runtime PROPERTIES
        CXX_STANDARD 20
        CXX_STANDARD_REQUIRED ON
        CXX_EXTENSIONS OFF
        ENABLE_EXPORTS ON
    )
    target_compile_options(test_v06_cxx_runtime PRIVATE
        ${SLUICE_TEST_COMPILE_OPTIONS}
        $<$<BOOL:${MSVC}>:/WX>
    )
    sluice_apply_coro_ubsan_workaround(test_v06_cxx_runtime)
    add_test(NAME test_v06_cxx_runtime COMMAND test_v06_cxx_runtime)
    set_tests_properties(test_v06_cxx_runtime PROPERTIES TIMEOUT 90)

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

    # Wave 1 (0-ABI C++17 RAII layer) runtime tests (C++17 & C++20, -fno-exceptions -fno-rtti -DSLUICE_CXX_FORBID_HEAP_ALLOC=1)
    foreach(_w1_std 17 20)
        set(_w1_tgt "test_v08_wave1_raii_runtime_cxx${_w1_std}")
        add_executable(${_w1_tgt}
            tests/test_v08_wave1_raii_runtime.cc
            tests/test_v02_alloc_interpose.cc
        )
        target_link_libraries(${_w1_tgt} PRIVATE Sluice::cxx Threads::Threads ${CMAKE_DL_LIBS})
        set_target_properties(${_w1_tgt} PROPERTIES
            CXX_STANDARD ${_w1_std}
            CXX_STANDARD_REQUIRED ON
            CXX_EXTENSIONS OFF
            ENABLE_EXPORTS ON
        )
        target_compile_options(${_w1_tgt} PRIVATE
            ${SLUICE_CXX_NOEXCEPT_COMPILE_OPTIONS}
            $<$<BOOL:${MSVC}>:/WX>
        )
        target_compile_definitions(${_w1_tgt} PRIVATE SLUICE_CXX_FORBID_HEAP_ALLOC=1)
        add_test(NAME ${_w1_tgt} COMMAND ${_w1_tgt})
        set_tests_properties(${_w1_tgt} PROPERTIES TIMEOUT 90)
    endforeach()

    # Wave 1 negative compile guards (exact repo OBJECT EXCLUDE_FROM_ALL + run_neg_compile.cmake pattern)
    set(_w1_neg_specs
        "group_copy:tests/test_v08_wave1_raii_neg_group_copy.cc:deleted"
        "session_move:tests/test_v08_wave1_raii_neg_session_move.cc:deleted"
        "handoff:tests/test_v08_wave1_raii_neg_handoff.cc:deleted"
        "sink_ret:tests/test_v08_wave1_raii_neg_sink_ret.cc:no matching"
        "cq_handler:tests/test_v08_wave1_raii_neg_cq_handler.cc:noexcept"
        "cq_closer_move:tests/test_v08_wave1_raii_neg_cq_closer_move.cc:deleted"
    )
    foreach(_spec ${_w1_neg_specs})
        string(REPLACE ":" ";" _parts "${_spec}")
        list(GET _parts 0 _name)
        list(GET _parts 1 _src)
        list(GET _parts 2 _substr)
        set(_neg_tgt "sluice_v08_wave1_raii_neg_${_name}")
        add_library(${_neg_tgt} OBJECT EXCLUDE_FROM_ALL "${_src}")
        target_link_libraries(${_neg_tgt} PRIVATE Sluice::cxx)
        set_target_properties(${_neg_tgt} PROPERTIES
            CXX_STANDARD 17
            CXX_STANDARD_REQUIRED ON
            CXX_EXTENSIONS OFF
        )
        target_compile_options(${_neg_tgt} PRIVATE ${SLUICE_CXX_NOEXCEPT_COMPILE_OPTIONS})
        target_compile_definitions(${_neg_tgt} PRIVATE SLUICE_CXX_FORBID_HEAP_ALLOC=1)
        add_test(
            NAME "test_v08_wave1_raii_neg_${_name}"
            COMMAND "${CMAKE_COMMAND}"
                    "-DBUILD_DIR=${CMAKE_BINARY_DIR}"
                    "-DTARGET_NAME=${_neg_tgt}"
                    "-DCONFIG=$<CONFIG>"
                    "-DEXPECTED_SUBSTR=${_substr}"
                    -P "${CMAKE_CURRENT_SOURCE_DIR}/tests/scripts/run_neg_compile.cmake"
        )
    endforeach()

    # Wave 2 (SLUICE_1.6 TraceRing) tests
    add_executable(test_v08_sluice16_trace_core
        tests/test_v08_sluice16_trace_core.cc
        tests/test_v02_alloc_interpose.cc
    )
    target_link_libraries(test_v08_sluice16_trace_core PRIVATE sluice Threads::Threads ${CMAKE_DL_LIBS})
    set_target_properties(test_v08_sluice16_trace_core PROPERTIES
        CXX_STANDARD 17
        CXX_STANDARD_REQUIRED ON
        CXX_EXTENSIONS OFF
        ENABLE_EXPORTS ON
    )
    target_compile_options(test_v08_sluice16_trace_core PRIVATE
        ${SLUICE_TEST_COMPILE_OPTIONS}
        $<$<BOOL:${MSVC}>:/WX>
    )
    add_test(NAME test_v08_sluice16_trace_core COMMAND test_v08_sluice16_trace_core)
    set_tests_properties(test_v08_sluice16_trace_core PROPERTIES TIMEOUT 90)

    add_executable(test_v08_c99_trace tests/test_v08_c99_trace.c)
    target_link_libraries(test_v08_c99_trace PRIVATE Sluice::c)
    set_target_properties(test_v08_c99_trace PROPERTIES
        C_STANDARD 99
        C_STANDARD_REQUIRED ON
        C_EXTENSIONS OFF
    )
    target_compile_options(test_v08_c99_trace PRIVATE ${SLUICE_C99_STRICT_OPTIONS})
    add_test(NAME test_v08_c99_trace COMMAND test_v08_c99_trace)

    add_executable(test_v08_abi_v15_compat tests/test_v08_abi_v15_compat.c)
    target_include_directories(test_v08_abi_v15_compat BEFORE PRIVATE ${CMAKE_CURRENT_SOURCE_DIR}/tests/abi/v1_5)
    target_link_libraries(test_v08_abi_v15_compat PRIVATE sluice ${CMAKE_DL_LIBS})
    set_target_properties(test_v08_abi_v15_compat PROPERTIES
        C_STANDARD 99
        C_STANDARD_REQUIRED ON
        C_EXTENSIONS OFF
    )
    target_compile_options(test_v08_abi_v15_compat PRIVATE ${SLUICE_C99_STRICT_OPTIONS})
    add_test(NAME test_v08_abi_v15_compat COMMAND test_v08_abi_v15_compat)

    # SLUICE_1.7 (v0.9.0) Timer, CQ stats, Engine latency & v1.6 compat tests
    add_executable(test_v09_sluice17_core
        tests/test_v09_sluice17_core.cc
        tests/test_v02_alloc_interpose.cc
    )
    target_link_libraries(test_v09_sluice17_core PRIVATE sluice Threads::Threads ${CMAKE_DL_LIBS})
    set_target_properties(test_v09_sluice17_core PROPERTIES
        CXX_STANDARD 17
        CXX_STANDARD_REQUIRED ON
        CXX_EXTENSIONS OFF
        ENABLE_EXPORTS ON
    )
    target_compile_options(test_v09_sluice17_core PRIVATE
        ${SLUICE_TEST_COMPILE_OPTIONS}
        $<$<BOOL:${MSVC}>:/WX>
    )
    add_test(NAME test_v09_sluice17_core COMMAND test_v09_sluice17_core)
    set_tests_properties(test_v09_sluice17_core PROPERTIES TIMEOUT 90)

    add_executable(test_v09_c99_timer_stats tests/test_v09_c99_timer_stats.c)
    target_link_libraries(test_v09_c99_timer_stats PRIVATE Sluice::c)
    set_target_properties(test_v09_c99_timer_stats PROPERTIES
        C_STANDARD 99
        C_STANDARD_REQUIRED ON
        C_EXTENSIONS OFF
    )
    target_compile_options(test_v09_c99_timer_stats PRIVATE ${SLUICE_C99_STRICT_OPTIONS})
    add_test(NAME test_v09_c99_timer_stats COMMAND test_v09_c99_timer_stats)

    add_executable(test_v09_abi_v16_compat tests/test_v09_abi_v16_compat.c)
    target_include_directories(test_v09_abi_v16_compat BEFORE PRIVATE ${CMAKE_CURRENT_SOURCE_DIR}/tests/abi/v1_6)
    target_link_libraries(test_v09_abi_v16_compat PRIVATE sluice ${CMAKE_DL_LIBS})
    set_target_properties(test_v09_abi_v16_compat PROPERTIES
        C_STANDARD 99
        C_STANDARD_REQUIRED ON
        C_EXTENSIONS OFF
    )
    target_compile_options(test_v09_abi_v16_compat PRIVATE ${SLUICE_C99_STRICT_OPTIONS})
    add_test(NAME test_v09_abi_v16_compat COMMAND test_v09_abi_v16_compat)

    foreach(_w2_std 17 20)
        set(_w2_tgt "test_v08_cxx_trace_cxx${_w2_std}")
        add_executable(${_w2_tgt}
            tests/test_v08_cxx_trace.cc
            tests/test_v02_alloc_interpose.cc
        )
        target_link_libraries(${_w2_tgt} PRIVATE Sluice::cxx Threads::Threads ${CMAKE_DL_LIBS})
        set_target_properties(${_w2_tgt} PROPERTIES
            CXX_STANDARD ${_w2_std}
            CXX_STANDARD_REQUIRED ON
            CXX_EXTENSIONS OFF
            ENABLE_EXPORTS ON
        )
        target_compile_options(${_w2_tgt} PRIVATE
            ${SLUICE_CXX_NOEXCEPT_COMPILE_OPTIONS}
            $<$<BOOL:${MSVC}>:/WX>
        )
        target_compile_definitions(${_w2_tgt} PRIVATE SLUICE_CXX_FORBID_HEAP_ALLOC=1)
        add_test(NAME ${_w2_tgt} COMMAND ${_w2_tgt})
        set_tests_properties(${_w2_tgt} PROPERTIES TIMEOUT 90)
    endforeach()

    # v0.8.0 Core vulnerability/concurrency regression tests
    add_executable(test_v08_core_vuln_fixes tests/test_v08_core_vuln_fixes.cc)
    target_link_libraries(test_v08_core_vuln_fixes PRIVATE sluice Threads::Threads)
    set_target_properties(test_v08_core_vuln_fixes PROPERTIES
        CXX_STANDARD 17
        CXX_STANDARD_REQUIRED ON
        CXX_EXTENSIONS OFF
    )
    target_compile_options(test_v08_core_vuln_fixes PRIVATE ${SLUICE_TEST_COMPILE_OPTIONS})
    add_test(NAME test_v08_core_vuln_fixes COMMAND test_v08_core_vuln_fixes)
    set_tests_properties(test_v08_core_vuln_fixes PROPERTIES TIMEOUT 90)

    # v0.8.0 M1: C++17/20 Sluice::cxx modernization & Expected bugfixes
    foreach(_m1_std 17 20)
        set(_m1_tgt "test_v08_m1_cxx_modern_cxx${_m1_std}")
        add_executable(${_m1_tgt}
            tests/test_v08_m1_cxx_modern.cc
            tests/test_v02_alloc_interpose.cc
        )
        target_link_libraries(${_m1_tgt} PRIVATE Sluice::cxx Threads::Threads ${CMAKE_DL_LIBS})
        set_target_properties(${_m1_tgt} PROPERTIES
            CXX_STANDARD ${_m1_std}
            CXX_STANDARD_REQUIRED ON
            CXX_EXTENSIONS OFF
            ENABLE_EXPORTS ON
        )
        target_compile_options(${_m1_tgt} PRIVATE
            ${SLUICE_CXX_NOEXCEPT_COMPILE_OPTIONS}
            $<$<BOOL:${MSVC}>:/WX>
        )
        target_compile_definitions(${_m1_tgt} PRIVATE SLUICE_CXX_FORBID_HEAP_ALLOC=1)
        add_test(NAME ${_m1_tgt} COMMAND ${_m1_tgt})
        set_tests_properties(${_m1_tgt} PROPERTIES TIMEOUT 90)
    endforeach()

    # v0.8.0 M2: C++20 coroutine concepts, zero-alloc when_any & CoroManualPullBridge
    add_executable(test_v08_m2_coro_modern tests/test_v08_m2_coro_modern.cc)
    target_link_libraries(test_v08_m2_coro_modern PRIVATE Sluice::cxx_coro Threads::Threads)
    set_target_properties(test_v08_m2_coro_modern PROPERTIES
        CXX_STANDARD 20
        CXX_STANDARD_REQUIRED ON
        CXX_EXTENSIONS OFF
    )
    target_compile_options(test_v08_m2_coro_modern PRIVATE
        ${SLUICE_CXX_NOEXCEPT_COMPILE_OPTIONS}
        $<$<BOOL:${MSVC}>:/WX>
    )
    target_compile_definitions(test_v08_m2_coro_modern PRIVATE SLUICE_CXX_FORBID_HEAP_ALLOC=1)
    sluice_apply_coro_ubsan_workaround(test_v08_m2_coro_modern)
    add_test(NAME test_v08_m2_coro_modern COMMAND test_v08_m2_coro_modern)
    set_tests_properties(test_v08_m2_coro_modern PROPERTIES TIMEOUT 90)

    add_executable(test_v08_m2_coro_modern_exc tests/test_v08_m2_coro_modern.cc)
    target_link_libraries(test_v08_m2_coro_modern_exc PRIVATE Sluice::cxx_coro Threads::Threads)
    set_target_properties(test_v08_m2_coro_modern_exc PROPERTIES
        CXX_STANDARD 20
        CXX_STANDARD_REQUIRED ON
        CXX_EXTENSIONS OFF
    )
    target_compile_options(test_v08_m2_coro_modern_exc PRIVATE
        ${SLUICE_TEST_COMPILE_OPTIONS}
        $<$<BOOL:${MSVC}>:/WX>
    )
    sluice_apply_coro_ubsan_workaround(test_v08_m2_coro_modern_exc)
    add_test(NAME test_v08_m2_coro_modern_exc COMMAND test_v08_m2_coro_modern_exc)
    set_tests_properties(test_v08_m2_coro_modern_exc PROPERTIES TIMEOUT 90)

    # v0.8.2 Track 3A: Modern C++20 coroutine upgrades (0-ABI)
    add_executable(test_v082_coro_modern tests/test_v082_coro_modern.cc)
    target_link_libraries(test_v082_coro_modern PRIVATE Sluice::cxx_coro Threads::Threads)
    set_target_properties(test_v082_coro_modern PROPERTIES
        CXX_STANDARD 20
        CXX_STANDARD_REQUIRED ON
        CXX_EXTENSIONS OFF
    )
    target_compile_options(test_v082_coro_modern PRIVATE
        ${SLUICE_CXX_NOEXCEPT_COMPILE_OPTIONS}
        $<$<BOOL:${MSVC}>:/WX>
    )
    target_compile_definitions(test_v082_coro_modern PRIVATE SLUICE_CXX_FORBID_HEAP_ALLOC=1)
    sluice_apply_coro_ubsan_workaround(test_v082_coro_modern)
    add_test(NAME test_v082_coro_modern COMMAND test_v082_coro_modern)
    set_tests_properties(test_v082_coro_modern PROPERTIES TIMEOUT 90)

    add_executable(test_v082_coro_modern_exc tests/test_v082_coro_modern.cc)
    target_link_libraries(test_v082_coro_modern_exc PRIVATE Sluice::cxx_coro Threads::Threads)
    set_target_properties(test_v082_coro_modern_exc PROPERTIES
        CXX_STANDARD 20
        CXX_STANDARD_REQUIRED ON
        CXX_EXTENSIONS OFF
    )
    target_compile_options(test_v082_coro_modern_exc PRIVATE
        ${SLUICE_TEST_COMPILE_OPTIONS}
        $<$<BOOL:${MSVC}>:/WX>
    )
    sluice_apply_coro_ubsan_workaround(test_v082_coro_modern_exc)
    add_test(NAME test_v082_coro_modern_exc COMMAND test_v082_coro_modern_exc)
    set_tests_properties(test_v082_coro_modern_exc PROPERTIES TIMEOUT 90)

    # v0.8.2 Track 3B: Zero-alloc P2300 Sender/Receiver adapter (Sluice::execution)
    add_executable(test_v082_execution tests/test_v082_execution.cc)
    target_link_libraries(test_v082_execution PRIVATE Sluice::execution Threads::Threads)
    set_target_properties(test_v082_execution PROPERTIES
        CXX_STANDARD 20
        CXX_STANDARD_REQUIRED ON
        CXX_EXTENSIONS OFF
    )
    target_compile_options(test_v082_execution PRIVATE
        ${SLUICE_CXX_NOEXCEPT_COMPILE_OPTIONS}
        $<$<BOOL:${MSVC}>:/WX>
    )
    target_compile_definitions(test_v082_execution PRIVATE SLUICE_CXX_FORBID_HEAP_ALLOC=1)
    add_test(NAME test_v082_execution COMMAND test_v082_execution)
    set_tests_properties(test_v082_execution PROPERTIES TIMEOUT 90)

    add_executable(test_v082_execution_exc tests/test_v082_execution.cc)
    target_link_libraries(test_v082_execution_exc PRIVATE Sluice::execution Threads::Threads)
    set_target_properties(test_v082_execution_exc PROPERTIES
        CXX_STANDARD 20
        CXX_STANDARD_REQUIRED ON
        CXX_EXTENSIONS OFF
    )
    target_compile_options(test_v082_execution_exc PRIVATE
        ${SLUICE_TEST_COMPILE_OPTIONS}
        $<$<BOOL:${MSVC}>:/WX>
    )
    add_test(NAME test_v082_execution_exc COMMAND test_v082_execution_exc)
    set_tests_properties(test_v082_execution_exc PROPERTIES TIMEOUT 90)

    # v0.9.0 Track 6C: First-class C++17/20 SLUICE_1.7 Timer, CqStats, Engine latency & Coro/Execution timers
    add_executable(test_v09_cxx_timer_coro tests/test_v09_cxx_timer_coro.cc)
    target_link_libraries(test_v09_cxx_timer_coro PRIVATE Sluice::cxx_coro Sluice::execution Threads::Threads)
    set_target_properties(test_v09_cxx_timer_coro PROPERTIES
        CXX_STANDARD 20
        CXX_STANDARD_REQUIRED ON
        CXX_EXTENSIONS OFF
    )
    target_compile_options(test_v09_cxx_timer_coro PRIVATE
        ${SLUICE_CXX_NOEXCEPT_COMPILE_OPTIONS}
        $<$<BOOL:${MSVC}>:/WX>
    )
    target_compile_definitions(test_v09_cxx_timer_coro PRIVATE SLUICE_CXX_FORBID_HEAP_ALLOC=1)
    sluice_apply_coro_ubsan_workaround(test_v09_cxx_timer_coro)
    add_test(NAME test_v09_cxx_timer_coro COMMAND test_v09_cxx_timer_coro)
    set_tests_properties(test_v09_cxx_timer_coro PROPERTIES TIMEOUT 90)

    add_executable(test_v09_cxx_timer_coro_exc tests/test_v09_cxx_timer_coro.cc)
    target_link_libraries(test_v09_cxx_timer_coro_exc PRIVATE Sluice::cxx_coro Sluice::execution Threads::Threads)
    set_target_properties(test_v09_cxx_timer_coro_exc PROPERTIES
        CXX_STANDARD 20
        CXX_STANDARD_REQUIRED ON
        CXX_EXTENSIONS OFF
    )
    target_compile_options(test_v09_cxx_timer_coro_exc PRIVATE
        ${SLUICE_TEST_COMPILE_OPTIONS}
        $<$<BOOL:${MSVC}>:/WX>
    )
    sluice_apply_coro_ubsan_workaround(test_v09_cxx_timer_coro_exc)
    add_test(NAME test_v09_cxx_timer_coro_exc COMMAND test_v09_cxx_timer_coro_exc)
    set_tests_properties(test_v09_cxx_timer_coro_exc PROPERTIES TIMEOUT 90)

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
        target_link_libraries(test_asio_executor_smoke PRIVATE sluice ${_sluice_asio_link_target} Threads::Threads)
        set_target_properties(test_asio_executor_smoke PROPERTIES
            CXX_STANDARD 20
            CXX_STANDARD_REQUIRED ON
            CXX_EXTENSIONS OFF
        )
        target_compile_options(test_asio_executor_smoke PRIVATE ${SLUICE_TEST_COMPILE_OPTIONS})
        sluice_apply_coro_ubsan_workaround(test_asio_executor_smoke)
        add_test(NAME test_asio_executor_smoke COMMAND test_asio_executor_smoke)

        # test_asio_l2_contract relies on dynamic symbol interposition for 7 local
        # slc_* stubs while linking real slc_engine_* / slc_group_* / slc_err_str
        # from libsluice, so it requires SLUICE_BUILD_SHARED=ON.
        if(SLUICE_BUILD_SHARED)
            add_executable(test_asio_l2_contract tests/test_asio_l2_contract.cc)
            target_link_libraries(test_asio_l2_contract PRIVATE sluice ${_sluice_asio_link_target} Threads::Threads)
            set_target_properties(test_asio_l2_contract PROPERTIES
                CXX_STANDARD 20
                CXX_STANDARD_REQUIRED ON
                CXX_EXTENSIONS OFF
                ENABLE_EXPORTS ON
            )
            target_compile_options(test_asio_l2_contract PRIVATE ${SLUICE_TEST_COMPILE_OPTIONS})
            sluice_apply_coro_ubsan_workaround(test_asio_l2_contract)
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
            target_link_libraries(test_asio_l2_contract_cxx17 PRIVATE sluice ${_sluice_asio_link_target} Threads::Threads)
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
        target_link_libraries(test_asio_real_l0 PRIVATE sluice ${_sluice_asio_link_target} Threads::Threads)
        set_target_properties(test_asio_real_l0 PROPERTIES
            CXX_STANDARD 20
            CXX_STANDARD_REQUIRED ON
            CXX_EXTENSIONS OFF
        )
        target_compile_options(test_asio_real_l0 PRIVATE ${SLUICE_TEST_COMPILE_OPTIONS})
        sluice_apply_coro_ubsan_workaround(test_asio_real_l0)
        add_test(NAME test_asio_real_l0 COMMAND test_asio_real_l0)

        add_executable(test_asio_chaos tests/test_asio_chaos.cc)
        target_link_libraries(test_asio_chaos PRIVATE sluice ${_sluice_asio_link_target} Threads::Threads)
        set_target_properties(test_asio_chaos PROPERTIES
            CXX_STANDARD 20
            CXX_STANDARD_REQUIRED ON
            CXX_EXTENSIONS OFF
        )
        target_compile_options(test_asio_chaos PRIVATE ${SLUICE_TEST_COMPILE_OPTIONS})
        sluice_apply_coro_ubsan_workaround(test_asio_chaos)
        add_test(NAME test_asio_chaos COMMAND test_asio_chaos)

        add_executable(test_v05_asio_upgrade_cxx20
            tests/test_v05_asio_upgrade.cc
            tests/test_v02_alloc_interpose.cc
        )
        target_link_libraries(test_v05_asio_upgrade_cxx20 PRIVATE sluice ${_sluice_asio_link_target} Threads::Threads ${CMAKE_DL_LIBS})
        set_target_properties(test_v05_asio_upgrade_cxx20 PROPERTIES
            CXX_STANDARD 20
            CXX_STANDARD_REQUIRED ON
            CXX_EXTENSIONS OFF
            ENABLE_EXPORTS ON
        )
        target_compile_options(test_v05_asio_upgrade_cxx20 PRIVATE ${SLUICE_TEST_COMPILE_OPTIONS})
        sluice_apply_coro_ubsan_workaround(test_v05_asio_upgrade_cxx20)
        if(SLUICE_ENABLE_TEST_HOOKS)
            target_compile_definitions(test_v05_asio_upgrade_cxx20 PRIVATE SLUICE_ENABLE_TEST_HOOKS=1)
        endif()
        add_test(NAME test_v05_asio_upgrade_cxx20 COMMAND test_v05_asio_upgrade_cxx20)

        add_executable(test_v05_asio_upgrade_cxx17
            tests/test_v05_asio_upgrade.cc
            tests/test_v02_alloc_interpose.cc
        )
        target_link_libraries(test_v05_asio_upgrade_cxx17 PRIVATE sluice ${_sluice_asio_link_target} Threads::Threads ${CMAKE_DL_LIBS})
        set_target_properties(test_v05_asio_upgrade_cxx17 PROPERTIES
            CXX_STANDARD 17
            CXX_STANDARD_REQUIRED ON
            CXX_EXTENSIONS OFF
            ENABLE_EXPORTS ON
        )
        target_compile_options(test_v05_asio_upgrade_cxx17 PRIVATE ${SLUICE_TEST_COMPILE_OPTIONS})
        if(SLUICE_ENABLE_TEST_HOOKS)
            target_compile_definitions(test_v05_asio_upgrade_cxx17 PRIVATE SLUICE_ENABLE_TEST_HOOKS=1)
        endif()
        add_test(NAME test_v05_asio_upgrade_cxx17 COMMAND test_v05_asio_upgrade_cxx17)

        add_executable(test_v05_asio_cq_bridge_chaos tests/test_v05_asio_cq_bridge_chaos.cc)
        target_link_libraries(test_v05_asio_cq_bridge_chaos PRIVATE sluice ${_sluice_asio_link_target} Threads::Threads)
        set_target_properties(test_v05_asio_cq_bridge_chaos PROPERTIES
            CXX_STANDARD 20
            CXX_STANDARD_REQUIRED ON
            CXX_EXTENSIONS OFF
        )
        target_compile_options(test_v05_asio_cq_bridge_chaos PRIVATE ${SLUICE_TEST_COMPILE_OPTIONS})
        sluice_apply_coro_ubsan_workaround(test_v05_asio_cq_bridge_chaos)
        if(SLUICE_ENABLE_TEST_HOOKS)
            target_compile_definitions(test_v05_asio_cq_bridge_chaos PRIVATE SLUICE_ENABLE_TEST_HOOKS=1)
        endif()
        add_test(NAME test_v05_asio_cq_bridge_chaos COMMAND test_v05_asio_cq_bridge_chaos)

        add_executable(test_v05_asio_nortti tests/test_v05_asio_nortti.cc)
        target_link_libraries(test_v05_asio_nortti PRIVATE sluice ${_sluice_asio_link_target} Threads::Threads)
        set_target_properties(test_v05_asio_nortti PROPERTIES
            CXX_STANDARD 20
            CXX_STANDARD_REQUIRED ON
            CXX_EXTENSIONS OFF
        )
        if(MSVC)
            target_compile_options(test_v05_asio_nortti PRIVATE ${SLUICE_TEST_COMPILE_OPTIONS} /GR-)
        else()
            target_compile_options(test_v05_asio_nortti PRIVATE ${SLUICE_TEST_COMPILE_OPTIONS} -fno-rtti)
        endif()
        sluice_apply_coro_ubsan_workaround(test_v05_asio_nortti)
        add_test(NAME test_v05_asio_nortti COMMAND test_v05_asio_nortti)
    endif()

    if(SLUICE_BUILD_ASIO_MOCK_TESTS)
        add_library(sluice_asio_mock INTERFACE)
        target_include_directories(sluice_asio_mock INTERFACE "${CMAKE_CURRENT_SOURCE_DIR}/tests/asio_mock/include")
        target_compile_definitions(sluice_asio_mock INTERFACE
            ASIO_STANDALONE=1
            SLUICE_ASIO_DISABLE_LEGACY_DEFERRED_ADAPTER=1
        )
        target_link_libraries(sluice_asio_mock INTERFACE sluice Threads::Threads)

        add_executable(test_v05_asio_upgrade_mock_cxx20
            tests/test_v05_asio_upgrade.cc
            tests/test_v02_alloc_interpose.cc
        )
        target_link_libraries(test_v05_asio_upgrade_mock_cxx20 PRIVATE sluice_asio_mock ${CMAKE_DL_LIBS})
        set_target_properties(test_v05_asio_upgrade_mock_cxx20 PROPERTIES
            CXX_STANDARD 20
            CXX_STANDARD_REQUIRED ON
            CXX_EXTENSIONS OFF
            ENABLE_EXPORTS ON
        )
        target_compile_options(test_v05_asio_upgrade_mock_cxx20 PRIVATE ${SLUICE_TEST_COMPILE_OPTIONS})
        sluice_apply_coro_ubsan_workaround(test_v05_asio_upgrade_mock_cxx20)
        if(SLUICE_ENABLE_TEST_HOOKS)
            target_compile_definitions(test_v05_asio_upgrade_mock_cxx20 PRIVATE SLUICE_ENABLE_TEST_HOOKS=1)
        endif()
        add_test(NAME test_v05_asio_upgrade_mock_cxx20 COMMAND test_v05_asio_upgrade_mock_cxx20)

        add_executable(test_v05_asio_upgrade_mock_cxx17
            tests/test_v05_asio_upgrade.cc
            tests/test_v02_alloc_interpose.cc
        )
        target_link_libraries(test_v05_asio_upgrade_mock_cxx17 PRIVATE sluice_asio_mock ${CMAKE_DL_LIBS})
        set_target_properties(test_v05_asio_upgrade_mock_cxx17 PROPERTIES
            CXX_STANDARD 17
            CXX_STANDARD_REQUIRED ON
            CXX_EXTENSIONS OFF
            ENABLE_EXPORTS ON
        )
        target_compile_options(test_v05_asio_upgrade_mock_cxx17 PRIVATE ${SLUICE_TEST_COMPILE_OPTIONS})
        if(SLUICE_ENABLE_TEST_HOOKS)
            target_compile_definitions(test_v05_asio_upgrade_mock_cxx17 PRIVATE SLUICE_ENABLE_TEST_HOOKS=1)
        endif()
        add_test(NAME test_v05_asio_upgrade_mock_cxx17 COMMAND test_v05_asio_upgrade_mock_cxx17)

        add_executable(test_v05_asio_cq_bridge_chaos_mock tests/test_v05_asio_cq_bridge_chaos.cc)
        target_link_libraries(test_v05_asio_cq_bridge_chaos_mock PRIVATE sluice_asio_mock)
        set_target_properties(test_v05_asio_cq_bridge_chaos_mock PROPERTIES
            CXX_STANDARD 20
            CXX_STANDARD_REQUIRED ON
            CXX_EXTENSIONS OFF
        )
        target_compile_options(test_v05_asio_cq_bridge_chaos_mock PRIVATE ${SLUICE_TEST_COMPILE_OPTIONS})
        sluice_apply_coro_ubsan_workaround(test_v05_asio_cq_bridge_chaos_mock)
        if(SLUICE_ENABLE_TEST_HOOKS)
            target_compile_definitions(test_v05_asio_cq_bridge_chaos_mock PRIVATE SLUICE_ENABLE_TEST_HOOKS=1)
        endif()
        add_test(NAME test_v05_asio_cq_bridge_chaos_mock COMMAND test_v05_asio_cq_bridge_chaos_mock)

        add_executable(test_v05_asio_nortti_mock tests/test_v05_asio_nortti.cc)
        target_link_libraries(test_v05_asio_nortti_mock PRIVATE sluice_asio_mock)
        set_target_properties(test_v05_asio_nortti_mock PROPERTIES
            CXX_STANDARD 20
            CXX_STANDARD_REQUIRED ON
            CXX_EXTENSIONS OFF
        )
        if(MSVC)
            target_compile_options(test_v05_asio_nortti_mock PRIVATE ${SLUICE_TEST_COMPILE_OPTIONS} /GR-)
        else()
            target_compile_options(test_v05_asio_nortti_mock PRIVATE ${SLUICE_TEST_COMPILE_OPTIONS} -fno-rtti)
        endif()
        sluice_apply_coro_ubsan_workaround(test_v05_asio_nortti_mock)
        add_test(NAME test_v05_asio_nortti_mock COMMAND test_v05_asio_nortti_mock)

        # v0.8.0 M3: Asio SLUICE_1.5 parity wrappers & basic_manual_pull_committer
        add_executable(test_v08_m3_asio_v15_mock_cxx17 tests/test_v08_m3_asio_v15_mock.cc)
        target_link_libraries(test_v08_m3_asio_v15_mock_cxx17 PRIVATE sluice_asio_mock)
        set_target_properties(test_v08_m3_asio_v15_mock_cxx17 PROPERTIES
            CXX_STANDARD 17
            CXX_STANDARD_REQUIRED ON
            CXX_EXTENSIONS OFF
        )
        target_compile_options(test_v08_m3_asio_v15_mock_cxx17 PRIVATE ${SLUICE_TEST_COMPILE_OPTIONS})
        add_test(NAME test_v08_m3_asio_v15_mock_cxx17 COMMAND test_v08_m3_asio_v15_mock_cxx17)

        add_executable(test_v08_m3_asio_v15_mock_cxx20 tests/test_v08_m3_asio_v15_mock.cc)
        target_link_libraries(test_v08_m3_asio_v15_mock_cxx20 PRIVATE sluice_asio_mock)
        set_target_properties(test_v08_m3_asio_v15_mock_cxx20 PROPERTIES
            CXX_STANDARD 20
            CXX_STANDARD_REQUIRED ON
            CXX_EXTENSIONS OFF
        )
        target_compile_options(test_v08_m3_asio_v15_mock_cxx20 PRIVATE ${SLUICE_TEST_COMPILE_OPTIONS})
        sluice_apply_coro_ubsan_workaround(test_v08_m3_asio_v15_mock_cxx20)
        add_test(NAME test_v08_m3_asio_v15_mock_cxx20 COMMAND test_v08_m3_asio_v15_mock_cxx20)

        add_executable(test_v08_m3_asio_v15_mock_nortti tests/test_v08_m3_asio_v15_mock.cc)
        target_link_libraries(test_v08_m3_asio_v15_mock_nortti PRIVATE sluice_asio_mock)
        set_target_properties(test_v08_m3_asio_v15_mock_nortti PROPERTIES
            CXX_STANDARD 20
            CXX_STANDARD_REQUIRED ON
            CXX_EXTENSIONS OFF
        )
        if(MSVC)
            target_compile_options(test_v08_m3_asio_v15_mock_nortti PRIVATE ${SLUICE_TEST_COMPILE_OPTIONS} /GR-)
        else()
            target_compile_options(test_v08_m3_asio_v15_mock_nortti PRIVATE ${SLUICE_TEST_COMPILE_OPTIONS} -fno-rtti)
        endif()
        sluice_apply_coro_ubsan_workaround(test_v08_m3_asio_v15_mock_nortti)
        add_test(NAME test_v08_m3_asio_v15_mock_nortti COMMAND test_v08_m3_asio_v15_mock_nortti)

        if(SLUICE_BUILD_SHARED)
            add_executable(test_asio_l2_contract_mock_cxx20 tests/test_asio_l2_contract.cc)
            target_link_libraries(test_asio_l2_contract_mock_cxx20 PRIVATE sluice_asio_mock)
            set_target_properties(test_asio_l2_contract_mock_cxx20 PROPERTIES
                CXX_STANDARD 20
                CXX_STANDARD_REQUIRED ON
                CXX_EXTENSIONS OFF
                ENABLE_EXPORTS ON
            )
            target_compile_options(test_asio_l2_contract_mock_cxx20 PRIVATE ${SLUICE_TEST_COMPILE_OPTIONS})
            sluice_apply_coro_ubsan_workaround(test_asio_l2_contract_mock_cxx20)
            if(WIN32)
                target_compile_definitions(test_asio_l2_contract_mock_cxx20 PRIVATE SLUICE_STATIC=1 SLC_STATIC=1)
            endif()
            if(SLUICE_ENABLE_TEST_HOOKS)
                target_compile_definitions(test_asio_l2_contract_mock_cxx20 PRIVATE SLUICE_ENABLE_TEST_HOOKS=1)
            endif()
            add_test(NAME test_asio_l2_contract_mock_cxx20 COMMAND test_asio_l2_contract_mock_cxx20)

            add_executable(test_asio_l2_contract_mock_cxx17 tests/test_asio_l2_contract.cc)
            target_link_libraries(test_asio_l2_contract_mock_cxx17 PRIVATE sluice_asio_mock)
            set_target_properties(test_asio_l2_contract_mock_cxx17 PROPERTIES
                CXX_STANDARD 17
                CXX_STANDARD_REQUIRED ON
                CXX_EXTENSIONS OFF
                ENABLE_EXPORTS ON
            )
            target_compile_options(test_asio_l2_contract_mock_cxx17 PRIVATE ${SLUICE_TEST_COMPILE_OPTIONS})
            if(WIN32)
                target_compile_definitions(test_asio_l2_contract_mock_cxx17 PRIVATE SLUICE_STATIC=1 SLC_STATIC=1)
            endif()
            if(SLUICE_ENABLE_TEST_HOOKS)
                target_compile_definitions(test_asio_l2_contract_mock_cxx17 PRIVATE SLUICE_ENABLE_TEST_HOOKS=1)
            endif()
            add_test(NAME test_asio_l2_contract_mock_cxx17 COMMAND test_asio_l2_contract_mock_cxx17)
        endif()
    endif()

    # Track 2B (v0.8.1): Deterministic model-driven fuzz/soak suite (0-ABI, zero external deps)
    foreach(_fuzz_tgt IN ITEMS
        ordered_committer
        gate_lane
        trace_ring)
        add_executable(test_v081_fuzz_${_fuzz_tgt} tests/fuzz/fuzz_${_fuzz_tgt}.cc)
        target_link_libraries(test_v081_fuzz_${_fuzz_tgt} PRIVATE sluice Threads::Threads)
        set_target_properties(test_v081_fuzz_${_fuzz_tgt} PROPERTIES
            CXX_STANDARD 17
            CXX_STANDARD_REQUIRED ON
            CXX_EXTENSIONS OFF
        )
        target_compile_options(test_v081_fuzz_${_fuzz_tgt} PRIVATE ${SLUICE_TEST_COMPILE_OPTIONS})
        add_test(NAME test_v081_fuzz_${_fuzz_tgt} COMMAND test_v081_fuzz_${_fuzz_tgt})
        set_tests_properties(test_v081_fuzz_${_fuzz_tgt} PROPERTIES TIMEOUT 60)
    endforeach()

    add_executable(test_v081_fuzz_cgroup_topology
        tests/fuzz/fuzz_cgroup_topology.cc
        src/core/cgroup_topology.cc
    )
    target_include_directories(test_v081_fuzz_cgroup_topology PRIVATE
        ${CMAKE_CURRENT_SOURCE_DIR}/src
        ${CMAKE_CURRENT_SOURCE_DIR}/tests/fuzz
    )
    target_link_libraries(test_v081_fuzz_cgroup_topology PRIVATE Threads::Threads)
    set_target_properties(test_v081_fuzz_cgroup_topology PROPERTIES
        CXX_STANDARD 17
        CXX_STANDARD_REQUIRED ON
        CXX_EXTENSIONS OFF
    )
    target_compile_options(test_v081_fuzz_cgroup_topology PRIVATE ${SLUICE_TEST_COMPILE_OPTIONS})
    add_test(NAME test_v081_fuzz_cgroup_topology COMMAND test_v081_fuzz_cgroup_topology)
    set_tests_properties(test_v081_fuzz_cgroup_topology PROPERTIES TIMEOUT 60)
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
    _sluice_apply_c99_ubsan_linker(example_c99_gate_lane_committer)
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
    _sluice_apply_c99_ubsan_linker(example_c99_host_backpressure_cq)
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

    add_executable(example_cxx_streaming_committer_resize examples/cxx_streaming_committer_resize.cc)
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

    add_executable(example_trace_chrome_json_export examples/trace_chrome_json_export.cc)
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

    add_executable(example_cxx17_raii_manual_pull_scope examples/cxx17_raii_manual_pull_scope.cc)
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

    add_executable(example_pipeline_backpressure_trace_demo examples/pipeline_backpressure_trace_demo.cc)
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

    find_package(Python3 COMPONENTS Interpreter QUIET)
    if(Python3_Interpreter_FOUND)
        add_test(
            NAME test_v082_trace_pipeline_e2e
            COMMAND "${Python3_EXECUTABLE}"
                "${CMAKE_CURRENT_SOURCE_DIR}/tests/scripts/test_trace_pipeline_e2e.py"
                --demo-bin "$<TARGET_FILE:example_pipeline_backpressure_trace_demo>"
                --compat-bin "$<TARGET_FILE:example_trace_chrome_json_export>"
                --analyzer "${CMAKE_CURRENT_SOURCE_DIR}/tools/sluice_trace_analyze.py"
        )
        set_tests_properties(test_v082_trace_pipeline_e2e PROPERTIES TIMEOUT 60)
    endif()

    if(SLUICE_BUILD_ASIO_TESTS)
        add_executable(example_asio_coro_pipeline examples/asio_coro_pipeline.cc)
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
