cmake_minimum_required(VERSION 3.20)
project(sluice VERSION 1.6.0 LANGUAGES C CXX)

# CMake 3.20 predates PROJECT_IS_TOP_LEVEL (added in 3.21).
set(_sluice_is_top_level OFF)
if(CMAKE_SOURCE_DIR STREQUAL PROJECT_SOURCE_DIR)
    set(_sluice_is_top_level ON)
endif()

# Honor standard BUILD_SHARED_LIBS when SLUICE_BUILD_SHARED is not explicitly set.
if(DEFINED BUILD_SHARED_LIBS)
    set(_sluice_default_shared "${BUILD_SHARED_LIBS}")
else()
    set(_sluice_default_shared ON)
endif()

option(SLUICE_BUILD_SHARED "Build libsluice as a shared library" ${_sluice_default_shared})
option(SLUICE_BUILD_TESTS "Build Sluice unit and ABI tests" ${_sluice_is_top_level})
option(SLUICE_INSTALL "Install Sluice libraries, headers, CMake package, and pkg-config files" ${_sluice_is_top_level})
option(SLUICE_ENABLE_ASIO "Create build-tree Sluice::asio target (requires Standalone Asio)" OFF)
option(SLUICE_BUILD_ASIO_TESTS "Build Standalone Asio integration smoke tests" OFF)
option(SLUICE_BUILD_ASIO_MOCK_TESTS "Build offline Asio adapter unit & chaos tests using clean-room test shim" OFF)
set(SLUICE_ASIO_INCLUDE_DIR "" CACHE PATH "Optional include directory for Standalone Asio >= 1.38.2")
option(SLUICE_BUILD_EXAMPLES "Build Sluice example programs" OFF)
option(SLUICE_BUILD_BENCHMARKS "Build Sluice synthetic benchmarks" OFF)
option(SLUICE_ENABLE_TEST_HOOKS "Enable test-only fault injection hooks" OFF)
option(SLUICE_ENABLE_ASSERTS "Keep runtime assert() enabled (-UNDEBUG) in optimized/sanitizer builds" OFF)
option(SLUICE_ENABLE_USDT "Enable compile-time Linux <sys/sdt.h> USDT control-plane probes (0-ABI, .note.stapsdt)" OFF)

if(SLUICE_ENABLE_ASSERTS OR CMAKE_CXX_FLAGS MATCHES "fsanitize=address" OR CMAKE_C_FLAGS MATCHES "fsanitize=address")
    if(MSVC)
        add_compile_options(/UNDEBUG)
    else()
        add_compile_options(-UNDEBUG)
    endif()
endif()

find_package(Threads REQUIRED)
include(CMakePackageConfigHelpers)
include(GNUInstallDirs)

include("${PROJECT_SOURCE_DIR}/cmake/SluiceSanitizers.cmake")
include("${PROJECT_SOURCE_DIR}/cmake/SluiceTestHooks.cmake")
include("${PROJECT_SOURCE_DIR}/cmake/SluicePkgConfig.cmake")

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

set(_sluice_c99_single_san_flags "")
set(_sluice_c99_single_needs_cxx_rt OFF)
set(_sluice_c99_san_cfgs "")
set(_sluice_c99_ubsan_cxx_cfgs "")

if(SLUICE_BUILD_SHARED)
    add_library(sluice SHARED ${SLUICE_CORE_SOURCES})
    target_compile_definitions(sluice PRIVATE SLC_BUILDING_DLL=1 SLUICE_BUILDING_DLL=1)
    set_target_properties(sluice PROPERTIES
        VERSION ${PROJECT_VERSION}
        SOVERSION 1
    )
    if(UNIX AND NOT APPLE)
        target_link_options(sluice PRIVATE
            "-Wl,--version-script=${CMAKE_CURRENT_SOURCE_DIR}/cmake/sluice.lds"
            "-Wl,-z,nodelete"
        )
        sluice_detect_shared_sanitizers(sluice)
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
        sluice_apply_macos_test_hooks(sluice)
        set_target_properties(sluice PROPERTIES
            MACHO_COMPATIBILITY_VERSION 1.0.0
            MACHO_CURRENT_VERSION 1.10.0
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
        /W4 /wd4324 /utf-8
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
        /W4 /wd4324 /utf-8
        $<$<COMPILE_LANGUAGE:CXX>:/EHsc>
        /D_CRT_SECURE_NO_WARNINGS
    )
    set(SLUICE_C99_STRICT_OPTIONS
        /W4 /WX /wd4324 /utf-8
        /D_CRT_SECURE_NO_WARNINGS
    )
    set(SLUICE_CXX_NOEXCEPT_COMPILE_OPTIONS
        /W4 /WX /wd4324 /utf-8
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
    set(SLUICE_C99_STRICT_OPTIONS -Wall -Wextra -Wpedantic -Werror)
    set(SLUICE_CXX_NOEXCEPT_COMPILE_OPTIONS
        -Wall -Wextra -Wpedantic -Werror
        $<$<COMPILE_LANGUAGE:CXX>:-fno-exceptions>
        $<$<COMPILE_LANGUAGE:CXX>:-fno-rtti>
    )
endif()

if(SLUICE_ENABLE_TEST_HOOKS)
    target_compile_definitions(sluice PRIVATE SLUICE_ENABLE_TEST_HOOKS=1)
endif()

if(SLUICE_ENABLE_USDT)
    if(CMAKE_SYSTEM_NAME STREQUAL "Linux")
        include(CheckIncludeFileCXX)
        check_include_file_cxx("sys/sdt.h" SLUICE_HAVE_SYS_SDT_H)
        if(NOT SLUICE_HAVE_SYS_SDT_H)
            message(FATAL_ERROR
                "SLUICE_ENABLE_USDT=ON requires <sys/sdt.h> (install systemtap-sdt-dev).")
        endif()
        target_compile_definitions(sluice PRIVATE SLUICE_ENABLE_USDT=1)
    else()
        message(WARNING
            "SLUICE_ENABLE_USDT=ON is only supported on Linux; probes disabled on ${CMAKE_SYSTEM_NAME}.")
    endif()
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

set(_sluice_asio_link_target "")
if(SLUICE_ENABLE_ASIO OR SLUICE_BUILD_ASIO_TESTS)
    include("${PROJECT_SOURCE_DIR}/cmake/SluiceAsioResolve.cmake")
    sluice_resolve_asio_build_tree()
endif()

if(SLUICE_BUILD_TESTS OR SLUICE_BUILD_EXAMPLES)
    enable_testing()
endif()

# Opt-in modules (all OFF by default); must precede SluiceConfig.cmake generation
# so SLUICE_ENABLED_MODULES is populated.
add_subdirectory(modules)

# Opt-in C++20 named modules (OFF by default); must precede install(EXPORT SluiceTargets).
option(SLUICE_BUILD_CXX_MODULES "Build optional C++20 named modules (sluice, sluice.coro, ...)" OFF)
if(SLUICE_BUILD_CXX_MODULES)
    add_subdirectory(cxx_modules)
endif()

if(SLUICE_INSTALL)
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
    set(_sluice_cxx_modules_dir_args "")
    if(SLUICE_BUILD_CXX_MODULES AND CMAKE_VERSION VERSION_GREATER_EQUAL "3.28" AND TARGET sluice_module)
        set(_sluice_cxx_modules_dir_args CXX_MODULES_DIRECTORY "cxx-modules/core")
    endif()
    install(EXPORT SluiceTargets
        FILE SluiceTargets.cmake
        NAMESPACE Sluice::
        DESTINATION ${CMAKE_INSTALL_LIBDIR}/cmake/Sluice
        ${_sluice_cxx_modules_dir_args}
    )
    install(FILES
        "${CMAKE_CURRENT_BINARY_DIR}/SluiceConfig.cmake"
        "${CMAKE_CURRENT_BINARY_DIR}/SluiceConfigVersion.cmake"
        "${CMAKE_CURRENT_SOURCE_DIR}/cmake/SluiceAsioResolve.cmake"
        DESTINATION ${CMAKE_INSTALL_LIBDIR}/cmake/Sluice
    )
    export(EXPORT SluiceTargets
        FILE "${CMAKE_CURRENT_BINARY_DIR}/SluiceTargets.cmake"
        NAMESPACE Sluice::
        ${_sluice_cxx_modules_dir_args}
    )

    sluice_configure_core_pkgconfig()
endif()

option(SLUICE_BUILD_PYTHON "Build optional CPython C-API binding" OFF)
if(SLUICE_BUILD_PYTHON)
    if(EXISTS "${CMAKE_CURRENT_SOURCE_DIR}/bindings/python/CMakeLists.txt")
        add_subdirectory(bindings/python)
    else()
        message(WARNING
            "SLUICE_BUILD_PYTHON=ON requested, but bindings/python/CMakeLists.txt does not exist; skipping.")
    endif()
endif()

if(SLUICE_BUILD_TESTS)
    include("${PROJECT_SOURCE_DIR}/tests/CMakeLists.txt")
endif()

if(SLUICE_BUILD_EXAMPLES)
    include("${PROJECT_SOURCE_DIR}/examples/CMakeLists.txt")
endif()

if(SLUICE_BUILD_BENCHMARKS)
    include("${PROJECT_SOURCE_DIR}/benchmarks/CMakeLists.txt")
endif()
