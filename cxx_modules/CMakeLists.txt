# Sluice C++20 Named Modules (promoted in v1.3.0; guarded by SLUICE_BUILD_CXX_MODULES=OFF default).
# Requires CMake >= 3.28, Ninja (or Visual Studio 17), and Clang >= 16 (with
# clang-scan-deps), GCC >= 14, or MSVC 17+. Gracefully skips on unsupported
# toolchains (e.g. GCC 13 or AppleClang) without breaking configure.

if(CMAKE_VERSION VERSION_LESS "3.28")
    message(WARNING
        "SLUICE_BUILD_CXX_MODULES=ON requires CMake >= 3.28 (found ${CMAKE_VERSION}); "
        "skipping C++20 named modules.")
    return()
endif()

if(NOT (CMAKE_GENERATOR MATCHES "^Ninja" OR CMAKE_GENERATOR MATCHES "^Visual Studio 17"))
    message(WARNING
        "SLUICE_BUILD_CXX_MODULES=ON requires Ninja or Visual Studio 17 generator "
        "(found '${CMAKE_GENERATOR}'); skipping C++20 named modules.")
    return()
endif()

option(SLUICE_CXX_MODULES_ALLOW_MINGW
    "Allow experimental C++20 named modules on MinGW-w64 GCC despite upstream .gcm defects"
    OFF)

if(CMAKE_CXX_COMPILER_ID STREQUAL "GNU")
    if(CMAKE_CXX_COMPILER_VERSION VERSION_LESS "14.0")
        message(STATUS
            "SLUICE_BUILD_CXX_MODULES=ON: GCC ${CMAKE_CXX_COMPILER_VERSION} < 14 lacks "
            "CMake P1689 C++20 module scanning support; skipping C++20 named modules.")
        return()
    endif()
    if((MINGW OR WIN32) AND NOT SLUICE_CXX_MODULES_ALLOW_MINGW)
        message(WARNING
            "SLUICE_BUILD_CXX_MODULES=ON: MinGW-w64 GCC ${CMAKE_CXX_COMPILER_VERSION} has "
            "known upstream C++20 module (.gcm) compiler/driver defects on Windows "
            "(see KNOWN_LIMITATIONS.md); skipping C++20 named modules. "
            "Set -DSLUICE_CXX_MODULES_ALLOW_MINGW=ON to override.")
        return()
    endif()
elseif(CMAKE_CXX_COMPILER_ID STREQUAL "Clang")
    # NB-9: Strictly match LLVM Clang (exclude AppleClang).
    if(CMAKE_CXX_COMPILER_VERSION VERSION_LESS "16.0")
        message(WARNING
            "SLUICE_BUILD_CXX_MODULES=ON: Clang ${CMAKE_CXX_COMPILER_VERSION} < 16 is not "
            "supported; skipping C++20 named modules.")
        return()
    endif()
    if(NOT CMAKE_CXX_COMPILER_CLANG_SCAN_DEPS)
        string(REGEX MATCH "^[0-9]+" _sluice_clang_major "${CMAKE_CXX_COMPILER_VERSION}")
        find_program(_sluice_clang_scan_deps
            NAMES "clang-scan-deps-${_sluice_clang_major}" clang-scan-deps)
        if(NOT _sluice_clang_scan_deps)
            message(WARNING
                "SLUICE_BUILD_CXX_MODULES=ON: clang-scan-deps not found for Clang "
                "${CMAKE_CXX_COMPILER_VERSION}; skipping C++20 named modules.")
            return()
        endif()
        set(CMAKE_CXX_COMPILER_CLANG_SCAN_DEPS "${_sluice_clang_scan_deps}"
            CACHE FILEPATH "clang-scan-deps tool for C++20 modules" FORCE)
    endif()
elseif(NOT MSVC)
    message(WARNING
        "SLUICE_BUILD_CXX_MODULES=ON: unsupported compiler '${CMAKE_CXX_COMPILER_ID}'; "
        "skipping C++20 named modules.")
    return()
endif()

# NB-10: Never force -fno-exceptions -fno-rtti onto exception-enabled downstream
# hosts by default; expose an explicit opt-in option aligned across GCC/Clang/MSVC.
option(SLUICE_CXX_MODULES_NO_EXCEPTIONS
    "Build Sluice C++20 named modules with exceptions and RTTI disabled"
    OFF)

message(STATUS
    "SLUICE_BUILD_CXX_MODULES=ON: enabling C++20 named modules "
    "(${CMAKE_CXX_COMPILER_ID} ${CMAKE_CXX_COMPILER_VERSION}, ${CMAKE_GENERATOR}, "
    "NO_EXCEPTIONS=${SLUICE_CXX_MODULES_NO_EXCEPTIONS})")

function(_sluice_configure_cxx_module_target target_name alias_name export_name export_set mod_file)
    add_library(${target_name} STATIC)
    add_library(${alias_name} ALIAS ${target_name})

    target_sources(${target_name}
        PUBLIC
            FILE_SET CXX_MODULES
            BASE_DIRS "${CMAKE_CURRENT_SOURCE_DIR}"
            FILES "${CMAKE_CURRENT_SOURCE_DIR}/${mod_file}"
    )

    target_include_directories(${target_name}
        PUBLIC
            $<BUILD_INTERFACE:${PROJECT_SOURCE_DIR}/include>
            $<INSTALL_INTERFACE:${CMAKE_INSTALL_INCLUDEDIR}>
    )

    target_compile_features(${target_name} PUBLIC cxx_std_20)
    set_target_properties(${target_name} PROPERTIES
        EXPORT_NAME "${export_name}"
        CXX_STANDARD 20
        CXX_STANDARD_REQUIRED ON
        CXX_EXTENSIONS OFF
        CXX_SCAN_FOR_MODULES ON
    )

    target_compile_options(${target_name} PUBLIC
        $<$<AND:$<COMPILE_LANGUAGE:CXX>,$<CXX_COMPILER_ID:MSVC>>:/utf-8>
    )

    if(SLUICE_CXX_MODULES_NO_EXCEPTIONS)
        if(MSVC)
            target_compile_options(${target_name} PUBLIC /EHs-c- /GR- /D_HAS_EXCEPTIONS=0)
        else()
            target_compile_options(${target_name} PUBLIC -fno-exceptions -fno-rtti)
        endif()
    endif()

    if(SLUICE_INSTALL)
        install(TARGETS ${target_name}
            EXPORT ${export_set}
            ARCHIVE DESTINATION "${CMAKE_INSTALL_LIBDIR}"
            LIBRARY DESTINATION "${CMAKE_INSTALL_LIBDIR}"
            RUNTIME DESTINATION "${CMAKE_INSTALL_BINDIR}"
            FILE_SET CXX_MODULES DESTINATION "${CMAKE_INSTALL_INCLUDEDIR}/sluice/cxx_modules"
        )
        if(NOT export_set STREQUAL "SluiceTargets")
            set(_mod_cxx_modules_args "")
            if(SLUICE_BUILD_CXX_MODULES AND CMAKE_VERSION VERSION_GREATER_EQUAL "3.28")
                set(_mod_cxx_modules_args CXX_MODULES_DIRECTORY "cxx-modules/${export_name}")
            endif()
            install(EXPORT ${export_set}
                FILE "SluiceModuleTargets-${export_name}.cmake"
                NAMESPACE Sluice::
                DESTINATION "${CMAKE_INSTALL_LIBDIR}/cmake/Sluice"
                ${_mod_cxx_modules_args}
            )
        endif()
    endif()
endfunction()

# 1. Primary module: `sluice` (core cxx + std_compat + execution; zero <coroutine>)
_sluice_configure_cxx_module_target(sluice_module Sluice::module module SluiceTargets "sluice.cppm")
target_link_libraries(sluice_module PUBLIC Sluice::execution)

# 2. Coroutine module: `sluice.coro` (coro.hpp + execution_coro.hpp)
_sluice_configure_cxx_module_target(sluice_module_coro Sluice::module_coro module_coro SluiceTargets "sluice_coro.cppm")
target_link_libraries(sluice_module_coro PUBLIC Sluice::module Sluice::cxx_coro)

# 3. Optional layered modules (activated strictly when SLUICE_BUILD_MODULE_*=ON;
#    each exported into its own SluiceModuleTargets-module_<mod>.cmake to avoid polluting SluiceTargets)
if(SLUICE_BUILD_MODULE_CONTROL AND TARGET Sluice::control)
    _sluice_configure_cxx_module_target(sluice_module_control Sluice::module_control module_control SluiceTargetsModuleControl "sluice_control.cppm")
    target_link_libraries(sluice_module_control PUBLIC Sluice::module Sluice::control)
endif()

if(SLUICE_BUILD_MODULE_CORO_EXT AND TARGET Sluice::coro_ext)
    _sluice_configure_cxx_module_target(sluice_module_coro_ext Sluice::module_coro_ext module_coro_ext SluiceTargetsModuleCoroExt "sluice_coro_ext.cppm")
    target_link_libraries(sluice_module_coro_ext PUBLIC Sluice::module_coro Sluice::coro_ext)
endif()

if(SLUICE_BUILD_MODULE_IPC AND TARGET Sluice::ipc)
    _sluice_configure_cxx_module_target(sluice_module_ipc Sluice::module_ipc module_ipc SluiceTargetsModuleIpc "sluice_ipc.cppm")
    target_link_libraries(sluice_module_ipc PUBLIC Sluice::module Sluice::ipc)
endif()

if(SLUICE_BUILD_MODULE_MICRO AND TARGET Sluice::micro)
    _sluice_configure_cxx_module_target(sluice_module_micro Sluice::module_micro module_micro SluiceTargetsModuleMicro "sluice_micro.cppm")
    target_link_libraries(sluice_module_micro PUBLIC Sluice::module Sluice::micro)
endif()

if(SLUICE_BUILD_MODULE_NET AND TARGET Sluice::net)
    _sluice_configure_cxx_module_target(sluice_module_net Sluice::module_net module_net SluiceTargetsModuleNet "sluice_net.cppm")
    target_link_libraries(sluice_module_net PUBLIC Sluice::module_coro Sluice::net)
endif()

if(SLUICE_BUILD_MODULE_TELEMETRY AND TARGET Sluice::telemetry)
    _sluice_configure_cxx_module_target(sluice_module_telemetry Sluice::module_telemetry module_telemetry SluiceTargetsModuleTelemetry "sluice_telemetry.cppm")
    target_link_libraries(sluice_module_telemetry PUBLIC Sluice::module Sluice::telemetry)
endif()

if(SLUICE_BUILD_TESTS)
    find_package(Threads REQUIRED)

    add_executable(test_exp_cxx20_module "${PROJECT_SOURCE_DIR}/tests/test_exp_cxx20_module.cc")
    target_link_libraries(test_exp_cxx20_module PRIVATE Sluice::module Threads::Threads)
    set_target_properties(test_exp_cxx20_module PROPERTIES
        CXX_STANDARD 20
        CXX_STANDARD_REQUIRED ON
        CXX_EXTENSIONS OFF
        CXX_SCAN_FOR_MODULES ON
    )
    if(NOT MSVC)
        target_compile_options(test_exp_cxx20_module PRIVATE -Wall -Wextra -Werror)
    endif()
    add_test(NAME test_exp_cxx20_module COMMAND test_exp_cxx20_module)
    set_tests_properties(test_exp_cxx20_module PROPERTIES TIMEOUT 90)

    add_executable(test_exp_cxx20_module_mixed "${PROJECT_SOURCE_DIR}/tests/test_exp_cxx20_module_mixed.cc")
    target_link_libraries(test_exp_cxx20_module_mixed PRIVATE Sluice::module Sluice::module_coro Threads::Threads)
    set_target_properties(test_exp_cxx20_module_mixed PROPERTIES
        CXX_STANDARD 20
        CXX_STANDARD_REQUIRED ON
        CXX_EXTENSIONS OFF
        CXX_SCAN_FOR_MODULES ON
    )
    if(NOT MSVC)
        target_compile_options(test_exp_cxx20_module_mixed PRIVATE -Wall -Wextra -Werror)
    endif()
    add_test(NAME test_exp_cxx20_module_mixed COMMAND test_exp_cxx20_module_mixed)
    set_tests_properties(test_exp_cxx20_module_mixed PROPERTIES TIMEOUT 90)

    add_executable(test_v150_cxx20_all_modules "${PROJECT_SOURCE_DIR}/tests/test_v150_cxx20_all_modules.cc")
    target_link_libraries(test_v150_cxx20_all_modules PRIVATE Sluice::module Sluice::module_coro Threads::Threads)
    if(TARGET Sluice::module_control)
        target_link_libraries(test_v150_cxx20_all_modules PRIVATE Sluice::module_control)
        target_compile_definitions(test_v150_cxx20_all_modules PRIVATE SLUICE_MOD_HAS_CONTROL=1)
    endif()
    if(TARGET Sluice::module_coro_ext)
        target_link_libraries(test_v150_cxx20_all_modules PRIVATE Sluice::module_coro_ext)
        target_compile_definitions(test_v150_cxx20_all_modules PRIVATE SLUICE_MOD_HAS_CORO_EXT=1)
    endif()
    if(TARGET Sluice::module_ipc)
        target_link_libraries(test_v150_cxx20_all_modules PRIVATE Sluice::module_ipc)
        target_compile_definitions(test_v150_cxx20_all_modules PRIVATE SLUICE_MOD_HAS_IPC=1)
    endif()
    if(TARGET Sluice::module_micro)
        target_link_libraries(test_v150_cxx20_all_modules PRIVATE Sluice::module_micro)
        target_compile_definitions(test_v150_cxx20_all_modules PRIVATE SLUICE_MOD_HAS_MICRO=1)
    endif()
    if(TARGET Sluice::module_net)
        target_link_libraries(test_v150_cxx20_all_modules PRIVATE Sluice::module_net)
        target_compile_definitions(test_v150_cxx20_all_modules PRIVATE SLUICE_MOD_HAS_NET=1)
    endif()
    if(TARGET Sluice::module_telemetry)
        target_link_libraries(test_v150_cxx20_all_modules PRIVATE Sluice::module_telemetry)
        target_compile_definitions(test_v150_cxx20_all_modules PRIVATE SLUICE_MOD_HAS_TELEMETRY=1)
    endif()
    set_target_properties(test_v150_cxx20_all_modules PROPERTIES
        CXX_STANDARD 20
        CXX_STANDARD_REQUIRED ON
        CXX_EXTENSIONS OFF
        CXX_SCAN_FOR_MODULES ON
    )
    if(NOT MSVC)
        target_compile_options(test_v150_cxx20_all_modules PRIVATE -Wall -Wextra -Werror)
    endif()
    add_test(NAME test_v150_cxx20_all_modules COMMAND test_v150_cxx20_all_modules)
    set_tests_properties(test_v150_cxx20_all_modules PROPERTIES TIMEOUT 90)
endif()
