cmake_minimum_required(VERSION 3.20)
project(sluice_python VERSION 1.6.0 LANGUAGES C)

# Prefer active virtualenv / Homebrew / pyenv Python over macOS Xcode CLT Python 3.9.
set(Python3_FIND_FRAMEWORK LAST)
set(Python3_FIND_VIRTUALENV FIRST)
find_package(Python3 3.10 COMPONENTS Interpreter REQUIRED)

execute_process(
    COMMAND "${Python3_EXECUTABLE}" -c "import sysconfig; print(sysconfig.get_config_var('Py_GIL_DISABLED') or 0)"
    OUTPUT_VARIABLE _slc_py_gil_disabled
    OUTPUT_STRIP_TRAILING_WHITESPACE
    ERROR_QUIET
)
if(_slc_py_gil_disabled STREQUAL "1")
    if(WIN32 AND CMAKE_VERSION VERSION_LESS "3.31" AND NOT Python3_LIBRARY AND NOT Python3_LIBRARY_RELEASE)
        message(FATAL_ERROR
            "Free-threaded Python on Windows (Py_GIL_DISABLED=1) requires CMake >= 3.31 for "
            "automatic python313t.lib discovery, or pass -DPython3_LIBRARY=<path/to/python313t.lib>."
        )
    endif()
    if(CMAKE_VERSION VERSION_GREATER_EQUAL "3.30")
        # CMake 3.30+ defines Python3_FIND_ABI as a 4-tuple (pydebug, pymalloc, unicode, gil_disabled);
        # omitting the 4th element defaults gil_disabled to OFF and rejects free-threaded 3.13t+.
        set(Python3_FIND_ABI "ANY" "ANY" "ANY" "ANY")
    else()
        # CMake < 3.30 only knows a 3-tuple without "t"; leave Python3_FIND_ABI unset and seed
        # Python3_INCLUDE_DIR from sysconfig so include/python3.13t is discovered cleanly on POSIX.
        unset(Python3_FIND_ABI)
        if(NOT Python3_INCLUDE_DIR)
            execute_process(
                COMMAND "${Python3_EXECUTABLE}" -c "import sysconfig; print(sysconfig.get_path('include') or '')"
                OUTPUT_VARIABLE _slc_py_inc_dir
                OUTPUT_STRIP_TRAILING_WHITESPACE
                ERROR_QUIET
            )
            if(_slc_py_inc_dir AND EXISTS "${_slc_py_inc_dir}/Python.h")
                set(Python3_INCLUDE_DIR "${_slc_py_inc_dir}")
            endif()
        endif()
    endif()
endif()
find_package(Python3 3.10 COMPONENTS Interpreter Development.Module REQUIRED)

# CMake 3.20 compatible top-level check (PROJECT_IS_TOP_LEVEL was added in 3.21).
set(_slc_py_top_level OFF)
if(CMAKE_SOURCE_DIR STREQUAL PROJECT_SOURCE_DIR)
    set(_slc_py_top_level ON)
endif()

option(SLUICE_BUNDLE_LIB "Bundle libsluice runtime library inside installed sluice Python package" ${_slc_py_top_level})
option(SLUICE_BUILD_PYTHON_IPC "Build optional pure-C11 sluice._ipc_ext (requires Sluice::ipc)" OFF)
option(SLUICE_BUILD_PYTHON_CONTROL
    "Build optional C++17 sluice._control_ext (requires Sluice::control)" OFF)
option(SLUICE_BUILD_PYTHON_TELEMETRY
    "Build optional C++17 sluice._telemetry_ext (requires Sluice::telemetry)" OFF)
option(SLUICE_PYTHON_ABI3T "Enable PEP 803/793 cp315-abi3.abi3t unified wheel ABI (Python >= 3.15)" OFF)
if(SLUICE_PYTHON_ABI3T AND Python3_VERSION VERSION_LESS "3.15")
    message(FATAL_ERROR
        "SLUICE_PYTHON_ABI3T=ON requires Python >= 3.15 (PEP 803/793); "
        "found Python ${Python3_VERSION}. Python 3.10-3.14 / 3.13t-3.14t must keep SLUICE_PYTHON_ABI3T=OFF."
    )
endif()

# Multi-mode Sluice::c resolution:
#   1. In-tree build (add_subdirectory from root CMakeLists.txt with SLUICE_BUILD_PYTHON=ON)
#   2. Standalone build against prebuilt libsluice (-DSLUICE_ROOT=... -DSLUICE_LIB_DIR=...)
#   3. Standalone / wheel / sdist build from Sluice source tree (builds shared libsluice via add_subdirectory)
#   4. Standalone build via find_package(Sluice CONFIG REQUIRED)
set(_slc_bundle_target "")
set(_slc_bundle_file "")
set(_slc_bundle_soname "")

if(TARGET Sluice::c AND TARGET sluice)
    set(_slc_link_target Sluice::c)
    set(_slc_build_rpath "$<TARGET_FILE_DIR:sluice>")
    set(_slc_repo_root "${CMAKE_SOURCE_DIR}")
    set(_slc_bundle_target sluice)
else()
    if(EXISTS "${CMAKE_CURRENT_SOURCE_DIR}/_sluice_src/CMakeLists.txt")
        set(_slc_default_root "${CMAKE_CURRENT_SOURCE_DIR}/_sluice_src")
    else()
        set(_slc_default_root "${CMAKE_CURRENT_SOURCE_DIR}/../..")
    endif()
    set(SLUICE_ROOT "${_slc_default_root}" CACHE PATH "Path to Sluice repository root")
    set(SLUICE_LIB_DIR "" CACHE PATH "Directory containing built libsluice")
    set(SLUICE_IPC_LIB_DIR "" CACHE PATH "Directory containing built libsluice_ipc")
    if(SLUICE_LIB_DIR)
        find_library(SLUICE_LIBRARY NAMES sluice PATHS "${SLUICE_LIB_DIR}" NO_DEFAULT_PATH REQUIRED)
        add_library(_sluice_prebuilt UNKNOWN IMPORTED)
        set_target_properties(_sluice_prebuilt PROPERTIES
            IMPORTED_LOCATION "${SLUICE_LIBRARY}"
            INTERFACE_INCLUDE_DIRECTORIES "${SLUICE_ROOT}/include"
        )
        set(_slc_link_target _sluice_prebuilt)
        get_filename_component(_slc_build_rpath "${SLUICE_LIBRARY}" DIRECTORY)
        if(SLUICE_BUNDLE_LIB AND NOT SLUICE_LIBRARY MATCHES "\\.(a|lib)$")
            file(REAL_PATH "${SLUICE_LIBRARY}" _slc_bundle_file)
            if(APPLE)
                file(GLOB _slc_soname_matches "${_slc_build_rpath}/libsluice.[0-9]*.dylib")
                list(FILTER _slc_soname_matches INCLUDE REGEX "/libsluice\\.[0-9]+\\.dylib$")
                if(_slc_soname_matches)
                    list(GET _slc_soname_matches 0 _slc_soname_path)
                    get_filename_component(_slc_bundle_soname "${_slc_soname_path}" NAME)
                else()
                    get_filename_component(_slc_bundle_soname "${SLUICE_LIBRARY}" NAME)
                endif()
            elseif(UNIX)
                file(GLOB _slc_soname_matches "${_slc_build_rpath}/libsluice.so.[0-9]*")
                list(FILTER _slc_soname_matches INCLUDE REGEX "/libsluice\\.so\\.[0-9]+$")
                if(_slc_soname_matches)
                    list(GET _slc_soname_matches 0 _slc_soname_path)
                    get_filename_component(_slc_bundle_soname "${_slc_soname_path}" NAME)
                else()
                    get_filename_component(_slc_bundle_soname "${SLUICE_LIBRARY}" NAME)
                endif()
            else()
                get_filename_component(_slc_bundle_soname "${_slc_bundle_file}" NAME)
            endif()
        endif()
    elseif(EXISTS "${SLUICE_ROOT}/CMakeLists.txt" AND EXISTS "${SLUICE_ROOT}/src/capi/sluice_c_api.cc")
        set(SLUICE_BUILD_SHARED ON CACHE BOOL "Build libsluice as a shared library" FORCE)
        set(SLUICE_BUILD_TESTS OFF CACHE BOOL "Build Sluice unit and ABI tests" FORCE)
        set(SLUICE_INSTALL OFF CACHE BOOL "Install Sluice libraries" FORCE)
        set(SLUICE_BUILD_PYTHON OFF CACHE BOOL "Build optional CPython C-API binding" FORCE)
        if(SLUICE_BUILD_PYTHON_IPC)
            set(SLUICE_BUILD_MODULE_IPC ON CACHE BOOL "Build optional shared-memory IPC module" FORCE)
        endif()
        if(SLUICE_BUILD_PYTHON_CONTROL)
            set(SLUICE_BUILD_MODULE_CONTROL ON CACHE BOOL "Build optional adaptive control module" FORCE)
        endif()
        if(SLUICE_BUILD_PYTHON_TELEMETRY)
            set(SLUICE_BUILD_MODULE_TELEMETRY ON CACHE BOOL "Build optional telemetry module" FORCE)
        endif()
        enable_language(CXX)
        add_subdirectory("${SLUICE_ROOT}" "${CMAKE_CURRENT_BINARY_DIR}/sluice_core" EXCLUDE_FROM_ALL)
        set(_slc_link_target Sluice::c)
        set(_slc_build_rpath "$<TARGET_FILE_DIR:sluice>")
        set(_slc_bundle_target sluice)
    else()
        set(_slc_find_components "")
        if(SLUICE_BUILD_PYTHON_IPC)
            list(APPEND _slc_find_components ipc)
        endif()
        if(SLUICE_BUILD_PYTHON_CONTROL)
            list(APPEND _slc_find_components control)
        endif()
        if(SLUICE_BUILD_PYTHON_TELEMETRY)
            list(APPEND _slc_find_components telemetry)
        endif()
        if(_slc_find_components)
            find_package(Sluice CONFIG REQUIRED COMPONENTS ${_slc_find_components})
        else()
            find_package(Sluice CONFIG REQUIRED)
        endif()
        set(_slc_link_target Sluice::c)
        set(_slc_build_rpath "")
        if(TARGET Sluice::sluice)
            set(_slc_build_rpath "$<TARGET_FILE_DIR:Sluice::sluice>")
            set(_slc_bundle_target Sluice::sluice)
        endif()
    endif()
    set(_slc_repo_root "${SLUICE_ROOT}")
endif()

set(_py_stage_dir "${CMAKE_CURRENT_BINARY_DIR}/python")
set(_py_pkg_dir "${_py_stage_dir}/sluice")

# Python 3.10-3.14 & 3.13t/3.14t MUST NOT define Py_LIMITED_API (incompatible with Py_GIL_DISABLED).
# Opt-in SLUICE_PYTHON_ABI3T=ON (Python >= 3.15) enables PEP 803/793 abi3t.
Python3_add_library(_sluice_ext MODULE WITH_SOABI
    src/_sluice_ext.c
    src/_sluice_gate_lane.c
    src/_sluice_committer.c
    src/_sluice_group.c
    src/_sluice_cq.c
)

target_link_libraries(_sluice_ext PRIVATE "${_slc_link_target}")
if(SLUICE_PYTHON_ABI3T)
    target_compile_definitions(_sluice_ext PRIVATE SLUICE_PYTHON_ABI3T=1 Py_LIMITED_API=0x030F0000)
endif()
if(WIN32)
    target_link_libraries(_sluice_ext PRIVATE ws2_32)
    if(_slc_py_gil_disabled STREQUAL "1")
        target_compile_definitions(_sluice_ext PRIVATE Py_GIL_DISABLED=1)
    endif()
endif()
target_include_directories(_sluice_ext PRIVATE "${CMAKE_CURRENT_SOURCE_DIR}/src")

include(CheckSymbolExists)
if(UNIX AND NOT APPLE AND NOT CMAKE_SYSTEM_NAME STREQUAL "Linux")
    check_symbol_exists(pipe2 "fcntl.h;unistd.h" SLC_PY_HAVE_PIPE2)
    if(SLC_PY_HAVE_PIPE2)
        target_compile_definitions(_sluice_ext PRIVATE SLC_PY_HAVE_PIPE2=1)
    endif()
endif()

set_target_properties(_sluice_ext PROPERTIES
    C_STANDARD 11
    C_STANDARD_REQUIRED ON
    C_EXTENSIONS OFF
    C_VISIBILITY_PRESET hidden
    LIBRARY_OUTPUT_DIRECTORY "$<1:${_py_pkg_dir}>"
    RUNTIME_OUTPUT_DIRECTORY "$<1:${_py_pkg_dir}>"
)

# macOS SIP strips DYLD_LIBRARY_PATH; always embed BUILD_RPATH and INSTALL_RPATH.
if(APPLE)
    set_target_properties(_sluice_ext PROPERTIES
        BUILD_RPATH "${_slc_build_rpath}"
        INSTALL_RPATH "@loader_path;@loader_path/.."
    )
elseif(UNIX)
    set_target_properties(_sluice_ext PROPERTIES
        BUILD_RPATH "${_slc_build_rpath}"
        INSTALL_RPATH "$ORIGIN:$ORIGIN/.."
    )
endif()

# Do NOT enable -Wpedantic on CPython C-API TUs (PyModuleDef_Slot / PyMethodDef casts).
if(MSVC)
    target_compile_options(_sluice_ext PRIVATE /W4 /WX /wd4100 /utf-8)
    if(NOT CMAKE_C_COMPILER_ID STREQUAL "Clang")
        target_compile_options(_sluice_ext PRIVATE /experimental:c11atomics)
    endif()
else()
    target_compile_options(_sluice_ext PRIVATE -Wall -Wextra -Werror -Wno-unused-parameter)
    if(CMAKE_C_COMPILER_ID STREQUAL "GNU")
        target_compile_options(_sluice_ext PRIVATE -Wno-cast-function-type)
    endif()
endif()

# Resolve Windows runtime DLL (sluice.dll / libsluice.dll) so build-tree tests
# and scikit-build-core wheels work standalone without relying on global PATH.
set(_slc_runtime_dll "")
if(WIN32)
    if(TARGET sluice)
        get_target_property(_slc_target_type sluice TYPE)
        if(_slc_target_type STREQUAL "SHARED_LIBRARY")
            set(_slc_runtime_dll "$<TARGET_FILE:sluice>")
        endif()
    elseif(TARGET Sluice::sluice)
        get_target_property(_slc_target_type Sluice::sluice TYPE)
        if(_slc_target_type STREQUAL "SHARED_LIBRARY")
            set(_slc_runtime_dll "$<TARGET_FILE:Sluice::sluice>")
        endif()
    elseif(_slc_build_rpath)
        foreach(_dll_dir IN ITEMS "${_slc_build_rpath}" "${_slc_build_rpath}/../bin")
            foreach(_dll_name IN ITEMS "sluice.dll" "libsluice.dll")
                if(EXISTS "${_dll_dir}/${_dll_name}")
                    set(_slc_runtime_dll "${_dll_dir}/${_dll_name}")
                    break()
                endif()
            endforeach()
            if(_slc_runtime_dll)
                break()
            endif()
        endforeach()
    endif()
endif()

# Stage pure-Python package files and PEP 561 typing stubs into build tree (zero in-source build pollution).
foreach(_py_file IN ITEMS __init__.py anyio.py anyio.pyi asyncio.py asyncio.pyi ipc.py ipc.pyi py.typed _sluice_ext.pyi)
    add_custom_command(TARGET _sluice_ext POST_BUILD
        COMMAND "${CMAKE_COMMAND}" -E make_directory "${_py_pkg_dir}"
        COMMAND "${CMAKE_COMMAND}" -E copy_if_different
            "${CMAKE_CURRENT_SOURCE_DIR}/sluice/${_py_file}"
            "${_py_pkg_dir}/${_py_file}"
    )
endforeach()

if(WIN32 AND _slc_runtime_dll)
    add_custom_command(TARGET _sluice_ext POST_BUILD
        COMMAND "${CMAKE_COMMAND}" -E make_directory "${_py_pkg_dir}"
        COMMAND "${CMAKE_COMMAND}" -E copy_if_different
            "${_slc_runtime_dll}"
            "${_py_pkg_dir}"
    )
endif()

# Optional C++17 extension submodules (options declared above; zero core ABI drift, Py_MOD_GIL_NOT_USED).

function(_sluice_py_configure_cxx_ext tgt stub_file)
    if(SLUICE_PYTHON_ABI3T)
        target_compile_definitions(${tgt} PRIVATE SLUICE_PYTHON_ABI3T=1 Py_LIMITED_API=0x030F0000)
    endif()
    if(WIN32 AND _slc_py_gil_disabled STREQUAL "1")
        target_compile_definitions(${tgt} PRIVATE Py_GIL_DISABLED=1)
    endif()
    target_include_directories(${tgt} PRIVATE "${CMAKE_CURRENT_SOURCE_DIR}/src")
    set_target_properties(${tgt} PROPERTIES
        CXX_STANDARD 17
        CXX_STANDARD_REQUIRED ON
        CXX_EXTENSIONS OFF
        CXX_VISIBILITY_PRESET hidden
        VISIBILITY_INLINES_HIDDEN ON
        LIBRARY_OUTPUT_DIRECTORY "$<1:${_py_pkg_dir}>"
        RUNTIME_OUTPUT_DIRECTORY "$<1:${_py_pkg_dir}>"
    )
    if(APPLE)
        set_target_properties(${tgt} PROPERTIES
            BUILD_RPATH "${_slc_build_rpath}"
            INSTALL_RPATH "@loader_path;@loader_path/.."
        )
    elseif(UNIX)
        set_target_properties(${tgt} PROPERTIES
            BUILD_RPATH "${_slc_build_rpath}"
            INSTALL_RPATH "$ORIGIN:$ORIGIN/.."
        )
    endif()
    if(MSVC)
        target_compile_options(${tgt} PRIVATE /EHs-c- /GR- /W4 /WX /wd4100 /wd4324 /utf-8 /D_HAS_EXCEPTIONS=0)
    else()
        target_compile_options(${tgt} PRIVATE -fno-exceptions -fno-rtti -Wall -Wextra -Werror -Wno-unused-parameter)
        if(CMAKE_CXX_COMPILER_ID STREQUAL "GNU")
            target_compile_options(${tgt} PRIVATE -Wno-cast-function-type)
        endif()
    endif()
    add_custom_command(TARGET ${tgt} POST_BUILD
        COMMAND "${CMAKE_COMMAND}" -E make_directory "${_py_pkg_dir}"
        COMMAND "${CMAKE_COMMAND}" -E copy_if_different
            "${CMAKE_CURRENT_SOURCE_DIR}/sluice/${stub_file}"
            "${_py_pkg_dir}/${stub_file}"
    )
    install(TARGETS ${tgt}
        LIBRARY DESTINATION sluice
        RUNTIME DESTINATION sluice
    )
    install(FILES "${CMAKE_CURRENT_SOURCE_DIR}/sluice/${stub_file}"
        DESTINATION sluice
    )
endfunction()

if(SLUICE_BUILD_PYTHON_CONTROL OR SLUICE_BUILD_PYTHON_TELEMETRY)
    enable_language(CXX)
endif()

if(SLUICE_BUILD_PYTHON_CONTROL)
    Python3_add_library(_control_ext MODULE WITH_SOABI src/_control_ext.cc)
    if(TARGET Sluice::control)
        target_link_libraries(_control_ext PRIVATE Sluice::control)
    elseif(EXISTS "${_slc_repo_root}/modules/control/include/sluice/control.hpp")
        target_include_directories(_control_ext PRIVATE
            "${_slc_repo_root}/modules/control/include"
            "${_slc_repo_root}/include"
        )
        target_link_libraries(_control_ext PRIVATE "${_slc_link_target}")
    else()
        message(FATAL_ERROR "SLUICE_BUILD_PYTHON_CONTROL=ON requires SLUICE_BUILD_MODULE_CONTROL=ON (Sluice::control)")
    endif()
    _sluice_py_configure_cxx_ext(_control_ext _control_ext.pyi)
endif()

if(SLUICE_BUILD_PYTHON_TELEMETRY)
    Python3_add_library(_telemetry_ext MODULE WITH_SOABI src/_telemetry_ext.cc)
    if(TARGET Sluice::telemetry)
        target_link_libraries(_telemetry_ext PRIVATE Sluice::telemetry)
    elseif(EXISTS "${_slc_repo_root}/modules/telemetry/include/sluice/telemetry.hpp")
        target_include_directories(_telemetry_ext PRIVATE
            "${_slc_repo_root}/modules/telemetry/include"
            "${_slc_repo_root}/include"
        )
        target_link_libraries(_telemetry_ext PRIVATE "${_slc_link_target}")
    else()
        message(FATAL_ERROR "SLUICE_BUILD_PYTHON_TELEMETRY=ON requires SLUICE_BUILD_MODULE_TELEMETRY=ON (Sluice::telemetry)")
    endif()
    _sluice_py_configure_cxx_ext(_telemetry_ext _telemetry_ext.pyi)
endif()

if(SLUICE_BUILD_PYTHON_IPC)
    Python3_add_library(_ipc_ext MODULE WITH_SOABI src/_ipc_ext.c)
    set(_slc_ipc_build_rpath "${_slc_build_rpath}")
    set(_slc_ipc_bundle_target "")
    if(TARGET Sluice::ipc)
        target_link_libraries(_ipc_ext PRIVATE Sluice::ipc "${_slc_link_target}")
        if(TARGET sluice_ipc)
            set(_slc_ipc_bundle_target sluice_ipc)
        else()
            set(_slc_ipc_bundle_target Sluice::ipc)
        endif()
        if(_slc_ipc_build_rpath)
            set(_slc_ipc_build_rpath "${_slc_ipc_build_rpath};$<TARGET_FILE_DIR:${_slc_ipc_bundle_target}>")
        else()
            set(_slc_ipc_build_rpath "$<TARGET_FILE_DIR:${_slc_ipc_bundle_target}>")
        endif()
    elseif(SLUICE_IPC_LIB_DIR)
        find_library(SLUICE_IPC_LIBRARY NAMES sluice_ipc PATHS "${SLUICE_IPC_LIB_DIR}" NO_DEFAULT_PATH REQUIRED)
        add_library(_sluice_ipc_prebuilt UNKNOWN IMPORTED)
        set_target_properties(_sluice_ipc_prebuilt PROPERTIES
            IMPORTED_LOCATION "${SLUICE_IPC_LIBRARY}"
            INTERFACE_INCLUDE_DIRECTORIES "${_slc_repo_root}/modules/ipc/include"
        )
        target_link_libraries(_ipc_ext PRIVATE _sluice_ipc_prebuilt "${_slc_link_target}")
        get_filename_component(_slc_ipc_dir "${SLUICE_IPC_LIBRARY}" DIRECTORY)
        if(_slc_ipc_build_rpath)
            set(_slc_ipc_build_rpath "${_slc_ipc_build_rpath};${_slc_ipc_dir}")
        else()
            set(_slc_ipc_build_rpath "${_slc_ipc_dir}")
        endif()
    else()
        message(FATAL_ERROR "SLUICE_BUILD_PYTHON_IPC=ON requires SLUICE_BUILD_MODULE_IPC=ON (Sluice::ipc) or -DSLUICE_IPC_LIB_DIR=...")
    endif()
    if(SLUICE_PYTHON_ABI3T)
        target_compile_definitions(_ipc_ext PRIVATE SLUICE_PYTHON_ABI3T=1 Py_LIMITED_API=0x030F0000)
    endif()
    if(WIN32 AND _slc_py_gil_disabled STREQUAL "1")
        target_compile_definitions(_ipc_ext PRIVATE Py_GIL_DISABLED=1)
    endif()
    target_include_directories(_ipc_ext PRIVATE "${CMAKE_CURRENT_SOURCE_DIR}/src")
    set_target_properties(_ipc_ext PROPERTIES
        C_STANDARD 11
        C_STANDARD_REQUIRED ON
        C_EXTENSIONS OFF
        C_VISIBILITY_PRESET hidden
        LIBRARY_OUTPUT_DIRECTORY "$<1:${_py_pkg_dir}>"
        RUNTIME_OUTPUT_DIRECTORY "$<1:${_py_pkg_dir}>"
    )
    if(APPLE)
        set_target_properties(_ipc_ext PROPERTIES
            BUILD_RPATH "${_slc_ipc_build_rpath}"
            INSTALL_RPATH "@loader_path;@loader_path/.."
        )
    elseif(UNIX)
        set_target_properties(_ipc_ext PROPERTIES
            BUILD_RPATH "${_slc_ipc_build_rpath}"
            INSTALL_RPATH "$ORIGIN:$ORIGIN/.."
        )
    endif()
    if(MSVC)
        target_compile_options(_ipc_ext PRIVATE /W4 /WX /wd4100 /utf-8)
        if(NOT CMAKE_C_COMPILER_ID STREQUAL "Clang")
            target_compile_options(_ipc_ext PRIVATE /experimental:c11atomics)
        endif()
    else()
        target_compile_options(_ipc_ext PRIVATE -Wall -Wextra -Werror -Wno-unused-parameter)
        if(CMAKE_C_COMPILER_ID STREQUAL "GNU")
            target_compile_options(_ipc_ext PRIVATE -Wno-cast-function-type)
        endif()
    endif()
    add_custom_command(TARGET _ipc_ext POST_BUILD
        COMMAND "${CMAKE_COMMAND}" -E make_directory "${_py_pkg_dir}"
        COMMAND "${CMAKE_COMMAND}" -E copy_if_different
            "${CMAKE_CURRENT_SOURCE_DIR}/sluice/_ipc_ext.pyi"
            "${_py_pkg_dir}/_ipc_ext.pyi"
    )
    if(WIN32 AND _slc_ipc_bundle_target)
        get_target_property(_slc_ipc_type "${_slc_ipc_bundle_target}" TYPE)
        if(_slc_ipc_type STREQUAL "SHARED_LIBRARY")
            add_custom_command(TARGET _ipc_ext POST_BUILD
                COMMAND "${CMAKE_COMMAND}" -E copy_if_different
                    "$<TARGET_FILE:${_slc_ipc_bundle_target}>"
                    "${_py_pkg_dir}"
            )
        endif()
    endif()
    install(TARGETS _ipc_ext
        LIBRARY DESTINATION sluice
        RUNTIME DESTINATION sluice
    )
    install(FILES "${CMAKE_CURRENT_SOURCE_DIR}/sluice/_ipc_ext.pyi"
        DESTINATION sluice
    )
    if(SLUICE_BUNDLE_LIB AND _slc_ipc_bundle_target)
        get_target_property(_slc_ipc_type "${_slc_ipc_bundle_target}" TYPE)
        if(_slc_ipc_type STREQUAL "SHARED_LIBRARY")
            if(WIN32)
                install(FILES "$<TARGET_FILE:${_slc_ipc_bundle_target}>"
                    DESTINATION sluice
                )
            else()
                install(FILES "$<TARGET_FILE:${_slc_ipc_bundle_target}>"
                    DESTINATION sluice
                    RENAME "$<TARGET_SONAME_FILE_NAME:${_slc_ipc_bundle_target}>"
                )
            endif()
        endif()
    endif()
endif()

# Install rules for CMake install & scikit-build-core wheel builds.
install(TARGETS _sluice_ext
    LIBRARY DESTINATION sluice
    RUNTIME DESTINATION sluice
)
install(FILES
    "${CMAKE_CURRENT_SOURCE_DIR}/sluice/__init__.py"
    "${CMAKE_CURRENT_SOURCE_DIR}/sluice/anyio.py"
    "${CMAKE_CURRENT_SOURCE_DIR}/sluice/anyio.pyi"
    "${CMAKE_CURRENT_SOURCE_DIR}/sluice/asyncio.py"
    "${CMAKE_CURRENT_SOURCE_DIR}/sluice/asyncio.pyi"
    "${CMAKE_CURRENT_SOURCE_DIR}/sluice/ipc.py"
    "${CMAKE_CURRENT_SOURCE_DIR}/sluice/ipc.pyi"
    "${CMAKE_CURRENT_SOURCE_DIR}/sluice/py.typed"
    "${CMAKE_CURRENT_SOURCE_DIR}/sluice/_sluice_ext.pyi"
    DESTINATION sluice
)
# Bundle shared libsluice inside sluice/ for self-contained wheel installs.
if(SLUICE_BUNDLE_LIB)
    if(_slc_bundle_target)
        get_target_property(_slc_target_type "${_slc_bundle_target}" TYPE)
        if(_slc_target_type STREQUAL "SHARED_LIBRARY")
            if(WIN32)
                install(FILES "$<TARGET_FILE:${_slc_bundle_target}>"
                    DESTINATION sluice
                )
            else()
                install(FILES "$<TARGET_FILE:${_slc_bundle_target}>"
                    DESTINATION sluice
                    RENAME "$<TARGET_SONAME_FILE_NAME:${_slc_bundle_target}>"
                )
            endif()
        endif()
    elseif(WIN32 AND _slc_runtime_dll)
        install(FILES "${_slc_runtime_dll}" DESTINATION sluice)
    elseif(_slc_bundle_file AND _slc_bundle_soname)
        install(FILES "${_slc_bundle_file}"
            DESTINATION sluice
            RENAME "${_slc_bundle_soname}"
        )
    endif()
endif()

# Standalone builds need enable_testing() / include(CTest).
if(_slc_py_top_level)
    include(CTest)
endif()

if(SLUICE_BUILD_TESTS OR BUILD_TESTING)
    set(_sluice_py_env
        "PYTHONPATH=${_py_stage_dir}"
        "SLUICE_REPO_ROOT=${_slc_repo_root}"
        "PYTHONDONTWRITEBYTECODE=1"
    )
    if(SLUICE_BUILD_PYTHON_CONTROL)
        list(APPEND _sluice_py_env "SLUICE_EXPECT_CONTROL_EXT=1")
    endif()
    if(SLUICE_BUILD_PYTHON_TELEMETRY)
        list(APPEND _sluice_py_env "SLUICE_EXPECT_TELEMETRY_EXT=1")
    endif()
    if(SLUICE_BUILD_PYTHON_IPC)
        list(APPEND _sluice_py_env "SLUICE_EXPECT_IPC_EXT=1")
    endif()
    set(_sluice_py_env_mod "")
    if(WIN32)
        set(_slc_dll_search_dirs "${_py_pkg_dir}")
        if(_slc_build_rpath)
            list(APPEND _slc_dll_search_dirs "${_slc_build_rpath}")
        endif()
        if(MINGW)
            get_filename_component(_slc_cc_bin_dir "${CMAKE_C_COMPILER}" DIRECTORY)
            list(APPEND _slc_dll_search_dirs "${_slc_cc_bin_dir}")
        endif()
        list(REMOVE_DUPLICATES _slc_dll_search_dirs)
        if(CMAKE_VERSION VERSION_GREATER_EQUAL 3.22)
            foreach(_d IN LISTS _slc_dll_search_dirs)
                list(APPEND _sluice_py_env_mod "PATH=path_list_prepend:${_d}")
            endforeach()
        else()
            string(REPLACE ";" "\\;" _slc_prepend_path "${_slc_dll_search_dirs}")
            string(REPLACE ";" "\\;" _slc_existing_path "$ENV{PATH}")
            list(APPEND _sluice_py_env "PATH=${_slc_prepend_path}\\;${_slc_existing_path}")
        endif()
    endif()
    set(_sluice_py_suites
        "test_python_core_sync:test_sluice_py.TestCoreSync"
        "test_python_committer:test_sluice_py.TestOrderedCommitter"
        "test_python_asyncio_cq:test_sluice_py.TestAsyncioCQ"
        "test_python_mt_stress:test_sluice_py.TestMTStressAndFork"
        "test_python_trace_e2e:test_sluice_py.TestTraceE2E"
        "test_python_lifetime_hardening:test_sluice_py.TestLifetimeAndHardening"
        "test_python_task_group:test_sluice_py.TestTaskGroupAndTyping"
        "test_python_wave2c_sluice19:test_wave2c.TestWave2C_SLUICE19"
        "test_python_wave2c_control:test_wave2c.TestWave2C_ControlExt"
        "test_python_wave2c_telemetry:test_wave2c.TestWave2C_TelemetryExt"
        "test_python_ipc:test_ipc.TestSluiceIpc"
        "test_python_v130_sluice110:test_v130_sluice_1_10.TestV130Sluice110"
        "test_python_v130_control_telemetry:test_v130_control_telemetry.TestV130ControlTelemetry"
        "test_python_v140_slab:test_v140_slab_and_anyio.TestV140SlabPool"
        "test_python_v140_anyio:test_v140_slab_and_anyio.TestV140AnyioAndTyping"
        "test_python_v150_dataplane:test_v150_dataplane"
        "test_python_v170_parity:test_v170_py_parity"
    )
    foreach(_entry IN LISTS _sluice_py_suites)
        string(REPLACE ":" ";" _parts "${_entry}")
        list(GET _parts 0 _test_name)
        list(GET _parts 1 _test_target)
        add_test(
            NAME "${_test_name}"
            COMMAND "${Python3_EXECUTABLE}" -m unittest
                "${_test_target}" -v
            WORKING_DIRECTORY "${CMAKE_CURRENT_SOURCE_DIR}/tests"
        )
        set_tests_properties("${_test_name}" PROPERTIES
            LABELS "binding_python"
            ENVIRONMENT "${_sluice_py_env}"
            TIMEOUT 120
        )
        if(_sluice_py_env_mod)
            set_tests_properties("${_test_name}" PROPERTIES
                ENVIRONMENT_MODIFICATION "${_sluice_py_env_mod}"
            )
        endif()
    endforeach()
endif()
