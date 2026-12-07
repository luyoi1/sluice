cmake_minimum_required(VERSION 3.20)
project(sluice_consumer_test LANGUAGES C CXX)
include(CheckCXXCompilerFlag)

option(ENABLE_ASIO "Build C++20 Standalone Asio consumer test" OFF)

find_package(Sluice CONFIG REQUIRED)
if(NOT ENABLE_ASIO AND TARGET Sluice::asio)
    message(FATAL_ERROR "Sluice::asio must not be defined unless COMPONENTS Asio is requested")
endif()

find_package(Sluice CONFIG REQUIRED COMPONENTS C CXX cxx_coro)
if(NOT Sluice_c_FOUND OR NOT Sluice_cxx_FOUND OR NOT Sluice_cxx_coro_FOUND)
    message(FATAL_ERROR "Sluice components C, CXX, and cxx_coro must be reported found")
endif()

if(NOT ENABLE_ASIO)
    find_package(Sluice CONFIG REQUIRED OPTIONAL_COMPONENTS Asio)
    if(NOT Sluice_FOUND)
        message(FATAL_ERROR "find_package(Sluice OPTIONAL_COMPONENTS Asio) must succeed")
    endif()
    if(NOT TARGET asio::asio AND (Sluice_Asio_FOUND OR TARGET Sluice::asio))
        message(FATAL_ERROR "Sluice::asio must not be created when asio::asio is absent")
    endif()
endif()

if(MSVC)
    set(CONS_COMMON_WARN /W4 /WX /wd4324 /D_CRT_SECURE_NO_WARNINGS)
    set(CONS_NOEXCEPT_FLAGS /W4 /WX /wd4324 /EHs-c- /GR- /D_HAS_EXCEPTIONS=0 /D_CRT_SECURE_NO_WARNINGS)
else()
    set(CONS_COMMON_WARN -Wall -Wextra -Wpedantic -Werror)
    set(CONS_NOEXCEPT_FLAGS -Wall -Wextra -Wpedantic -Werror -fno-exceptions -fno-rtti)
endif()

add_executable(consumer_c99 consumer_c99.c)
target_link_libraries(consumer_c99 PRIVATE Sluice::sluice)
set_target_properties(consumer_c99 PROPERTIES
    C_STANDARD 99
    C_STANDARD_REQUIRED ON
    C_EXTENSIONS OFF
)
target_compile_options(consumer_c99 PRIVATE ${CONS_COMMON_WARN})

add_executable(consumer_cxx17 consumer_cxx17.cc)
target_link_libraries(consumer_cxx17 PRIVATE Sluice::sluice)
set_target_properties(consumer_cxx17 PROPERTIES
    CXX_STANDARD 17
    CXX_STANDARD_REQUIRED ON
    CXX_EXTENSIONS OFF
)
target_compile_options(consumer_cxx17 PRIVATE ${CONS_COMMON_WARN})

add_executable(consumer_target_c consumer_c99.c)
target_link_libraries(consumer_target_c PRIVATE Sluice::c)
target_compile_options(consumer_target_c PRIVATE ${CONS_COMMON_WARN})

add_executable(consumer_target_cxx17 consumer_cxx_v2.cc)
target_link_libraries(consumer_target_cxx17 PRIVATE Sluice::cxx)
set_target_properties(consumer_target_cxx17 PROPERTIES
    CXX_STANDARD 17
    CXX_STANDARD_REQUIRED ON
    CXX_EXTENSIONS OFF
)
target_compile_options(consumer_target_cxx17 PRIVATE ${CONS_NOEXCEPT_FLAGS})
target_compile_definitions(consumer_target_cxx17 PRIVATE SLUICE_CXX_FORBID_HEAP_ALLOC=1)

add_executable(consumer_target_cxx20 consumer_cxx_v2.cc)
target_link_libraries(consumer_target_cxx20 PRIVATE Sluice::cxx)
set_target_properties(consumer_target_cxx20 PROPERTIES
    CXX_STANDARD 20
    CXX_STANDARD_REQUIRED ON
    CXX_EXTENSIONS OFF
)
target_compile_options(consumer_target_cxx20 PRIVATE ${CONS_NOEXCEPT_FLAGS})
target_compile_definitions(consumer_target_cxx20 PRIVATE SLUICE_CXX_FORBID_HEAP_ALLOC=1)

add_executable(consumer_target_cxx_exceptions consumer_cxx_exceptions.cc)
target_link_libraries(consumer_target_cxx_exceptions PRIVATE Sluice::cxx)
set_target_properties(consumer_target_cxx_exceptions PROPERTIES
    CXX_STANDARD 17
    CXX_STANDARD_REQUIRED ON
    CXX_EXTENSIONS OFF
)
target_compile_options(consumer_target_cxx_exceptions PRIVATE
    ${CONS_COMMON_WARN}
    $<$<BOOL:${MSVC}>:/EHsc>
)

# P3-05: Downstream opt-in workaround for Clang 14/15 Linux x86_64 UBSan (-fsanitize=function)
# with C++20 coroutines; Sluice::cxx_coro intentionally does NOT export -fno-sanitize=function.
option(CONSUMER_CORO_UBSAN_WORKAROUND
    "Apply -fno-sanitize=function on Clang C++20 coroutine consumer targets when UBSan is enabled"
    OFF)

add_executable(consumer_cxx20_coro consumer_cxx20_coro.cc)
target_link_libraries(consumer_cxx20_coro PRIVATE Sluice::cxx_coro)
set_target_properties(consumer_cxx20_coro PROPERTIES
    CXX_STANDARD 20
    CXX_STANDARD_REQUIRED ON
    CXX_EXTENSIONS OFF
)
target_compile_options(consumer_cxx20_coro PRIVATE ${CONS_NOEXCEPT_FLAGS})
target_compile_definitions(consumer_cxx20_coro PRIVATE SLUICE_CXX_FORBID_HEAP_ALLOC=1)

add_executable(consumer_cxx20_coro_exceptions consumer_cxx20_coro_exceptions.cc)
target_link_libraries(consumer_cxx20_coro_exceptions PRIVATE Sluice::cxx_coro)
set_target_properties(consumer_cxx20_coro_exceptions PROPERTIES
    CXX_STANDARD 20
    CXX_STANDARD_REQUIRED ON
    CXX_EXTENSIONS OFF
)
target_compile_options(consumer_cxx20_coro_exceptions PRIVATE
    ${CONS_COMMON_WARN}
    $<$<BOOL:${MSVC}>:/EHsc>
)

function(_consumer_inspect_sanitizer_configs raw_flags san_re out_uncond out_cfgs)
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
        set(_cfg_hit FALSE)
        if(DEFINED CMAKE_CXX_FLAGS_${_cfg_upper} AND CMAKE_CXX_FLAGS_${_cfg_upper} MATCHES "${san_re}")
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

function(consumer_apply_coro_ubsan_workaround target_name)
    if(CMAKE_CXX_COMPILER_ID MATCHES "Clang")
        set(_cons_ubsan_re "(^|[ \t;:])-fsanitize=[^ \t;>]*(undefined|function)")
        get_directory_property(_cons_dir_opts COMPILE_OPTIONS)
        get_target_property(_cons_tgt_opts ${target_name} COMPILE_OPTIONS)
        if(NOT _cons_tgt_opts)
            set(_cons_tgt_opts "")
        endif()
        set(_cons_raw_flags "${CMAKE_CXX_FLAGS} ${_cons_dir_opts} ${_cons_tgt_opts}")

        if(CONSUMER_CORO_UBSAN_WORKAROUND)
            set(_cons_need_uncond TRUE)
            set(_cons_per_cfg_list "")
        else()
            _consumer_inspect_sanitizer_configs(
                "${_cons_raw_flags}"
                "${_cons_ubsan_re}"
                _cons_need_uncond
                _cons_per_cfg_list)
        endif()

        if(_cons_need_uncond OR _cons_per_cfg_list)
            check_cxx_compiler_flag("-fno-sanitize=function" CONSUMER_HAS_NO_SANITIZE_FUNCTION)
            if(CONSUMER_HAS_NO_SANITIZE_FUNCTION)
                if(_cons_need_uncond)
                    target_compile_options(${target_name} PRIVATE -fno-sanitize=function)
                else()
                    foreach(_cfg IN LISTS _cons_per_cfg_list)
                        target_compile_options(${target_name} PRIVATE
                            $<$<CONFIG:${_cfg}>:-fno-sanitize=function>)
                    endforeach()
                endif()
            endif()
        endif()
    endif()
endfunction()

consumer_apply_coro_ubsan_workaround(consumer_cxx20_coro)
consumer_apply_coro_ubsan_workaround(consumer_cxx20_coro_exceptions)

if(ENABLE_ASIO)
    find_package(asio CONFIG REQUIRED)
    add_executable(consumer_asio consumer_asio.cc)
    target_link_libraries(consumer_asio PRIVATE Sluice::sluice asio::asio)
    set_target_properties(consumer_asio PROPERTIES
        CXX_STANDARD 20
        CXX_STANDARD_REQUIRED ON
        CXX_EXTENSIONS OFF
    )
    target_compile_options(consumer_asio PRIVATE ${CONS_COMMON_WARN})

    find_package(Sluice CONFIG REQUIRED COMPONENTS Asio)
    if(NOT Sluice_Asio_FOUND OR NOT TARGET Sluice::asio)
        message(FATAL_ERROR "Sluice::asio component target must be created when Asio is requested")
    endif()
    add_executable(consumer_target_asio consumer_asio.cc)
    target_link_libraries(consumer_target_asio PRIVATE Sluice::asio)
    set_target_properties(consumer_target_asio PROPERTIES
        CXX_STANDARD 20
        CXX_STANDARD_REQUIRED ON
        CXX_EXTENSIONS OFF
    )
    target_compile_options(consumer_target_asio PRIVATE ${CONS_COMMON_WARN})
endif()
