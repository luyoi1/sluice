cmake_minimum_required(VERSION 3.20)
project(sluice_fetchcontent_smoke LANGUAGES C CXX)

include(FetchContent)

set(SLUICE_SRC_DIR "" CACHE PATH "Path to local Sluice source tree (offline smoke test)")
if(NOT SLUICE_SRC_DIR OR NOT EXISTS "${SLUICE_SRC_DIR}/CMakeLists.txt")
    message(FATAL_ERROR "SLUICE_SRC_DIR must point to a valid Sluice source directory")
endif()

# Exercise offline FetchContent_Declare + FetchContent_MakeAvailable with zero network.
FetchContent_Declare(
    sluice
    SOURCE_DIR "${SLUICE_SRC_DIR}"
)
FetchContent_MakeAvailable(sluice)

# Verify _sluice_is_top_level defaulted tests and install rules to OFF.
if(SLUICE_BUILD_TESTS)
    message(FATAL_ERROR "FetchContent consumer must default SLUICE_BUILD_TESTS to OFF")
endif()
if(SLUICE_INSTALL)
    message(FATAL_ERROR "FetchContent consumer must default SLUICE_INSTALL to OFF")
endif()

# Verify BUILD_SHARED_LIBS interop when caller requested static or shared.
if(DEFINED BUILD_SHARED_LIBS)
    if(BUILD_SHARED_LIBS AND NOT SLUICE_BUILD_SHARED)
        message(FATAL_ERROR "BUILD_SHARED_LIBS=ON did not propagate to SLUICE_BUILD_SHARED")
    elseif(NOT BUILD_SHARED_LIBS AND SLUICE_BUILD_SHARED)
        message(FATAL_ERROR "BUILD_SHARED_LIBS=OFF did not propagate to SLUICE_BUILD_SHARED")
    endif()
endif()

foreach(_tgt IN ITEMS Sluice::c Sluice::cxx Sluice::cxx_coro Sluice::execution)
    if(NOT TARGET "${_tgt}")
        message(FATAL_ERROR "FetchContent smoke missing core target ${_tgt}")
    endif()
endforeach()

add_executable(fetchcontent_smoke main.cc)
target_link_libraries(fetchcontent_smoke PRIVATE
    Sluice::c
    Sluice::cxx
    Sluice::cxx_coro
    Sluice::execution
)
set_target_properties(fetchcontent_smoke PROPERTIES
    CXX_STANDARD 20
    CXX_STANDARD_REQUIRED ON
    CXX_EXTENSIONS OFF
)
if(MSVC)
    target_compile_options(fetchcontent_smoke PRIVATE /W4 /WX /EHs-c- /GR- /D_HAS_EXCEPTIONS=0)
else()
    target_compile_options(fetchcontent_smoke PRIVATE -Wall -Wextra -Wpedantic -Werror -fno-exceptions -fno-rtti)
endif()
target_compile_definitions(fetchcontent_smoke PRIVATE SLUICE_CXX_FORBID_HEAP_ALLOC=1)

# Optional module assertions when caller enables SLUICE_BUILD_MODULE_*.
foreach(_mod_spec IN ITEMS
    "telemetry:TELEMETRY"
    "micro:MICRO"
    "net:NET"
    "coro_ext:CORO_EXT"
    "control:CONTROL"
    "ipc:IPC")
    string(REPLACE ":" ";" _parts "${_mod_spec}")
    list(GET _parts 0 _mod)
    list(GET _parts 1 _upper)
    if(SLUICE_BUILD_MODULE_${_upper})
        if(NOT TARGET "Sluice::${_mod}")
            message(FATAL_ERROR "SLUICE_BUILD_MODULE_${_upper}=ON but Sluice::${_mod} target missing")
        endif()
    else()
        if(TARGET "Sluice::${_mod}")
            message(FATAL_ERROR "SLUICE_BUILD_MODULE_${_upper}=OFF but Sluice::${_mod} leaked")
        endif()
    endif()
endforeach()

if(SLUICE_BUILD_MODULE_IPC)
    add_executable(fetchcontent_ipc_c_smoke ipc_c_smoke.c)
    target_link_libraries(fetchcontent_ipc_c_smoke PRIVATE Sluice::ipc)
    set_target_properties(fetchcontent_ipc_c_smoke PROPERTIES
        C_STANDARD 99
        C_STANDARD_REQUIRED ON
        C_EXTENSIONS OFF
    )
    if(MSVC)
        target_compile_options(fetchcontent_ipc_c_smoke PRIVATE /W4 /WX)
    else()
        target_compile_options(fetchcontent_ipc_c_smoke PRIVATE -Wall -Wextra -Wpedantic -Werror)
    endif()
endif()
