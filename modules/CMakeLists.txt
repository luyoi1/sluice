# Opt-in Sluice module discovery & toggles (all OFF by default).
# Core libsluice ABI, headers, and sluice.pc stay 100% untouched when disabled.

option(SLUICE_BUILD_MODULE_TELEMETRY "Build opt-in Sluice::telemetry module (Prometheus/OTLP/Perfetto)" OFF)
option(SLUICE_BUILD_MODULE_MICRO "Build opt-in Sluice::micro module" OFF)
option(SLUICE_BUILD_MODULE_NET "Build opt-in Sluice::net module" OFF)
option(SLUICE_BUILD_MODULE_CORO_EXT "Build opt-in Sluice::coro_ext module" OFF)
option(SLUICE_BUILD_MODULE_CONTROL "Build opt-in Sluice::control module" OFF)
option(SLUICE_BUILD_MODULE_IPC "Build opt-in Sluice::ipc module (shared-memory zero-copy ring & ByteGate/Committer bridge)" OFF)

set(_sluice_enabled_modules "")
foreach(_mod_spec IN ITEMS
    "telemetry:TELEMETRY"
    "micro:MICRO"
    "net:NET"
    "coro_ext:CORO_EXT"
    "control:CONTROL"
    "ipc:IPC")
    string(REPLACE ":" ";" _parts "${_mod_spec}")
    list(GET _parts 0 _mod_name)
    list(GET _parts 1 _mod_upper)
    if(SLUICE_BUILD_MODULE_${_mod_upper})
        if(EXISTS "${CMAKE_CURRENT_SOURCE_DIR}/${_mod_name}/CMakeLists.txt")
            add_subdirectory("${_mod_name}")
            list(APPEND _sluice_enabled_modules "${_mod_name}")
        else()
            message(WARNING
                "SLUICE_BUILD_MODULE_${_mod_upper}=ON requested, but modules/${_mod_name}/CMakeLists.txt does not exist; skipping.")
        endif()
    endif()
endforeach()

set(SLUICE_ENABLED_MODULES "${_sluice_enabled_modules}" PARENT_SCOPE)
