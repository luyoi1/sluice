include_guard(GLOBAL)

include(GNUInstallDirs)

# Compute relocatable ${pcfiledir}-relative prefix/libdir/includedir variables
# matching the exact core sluice.pc contract.
function(sluice_compute_pkgconfig_paths)
    if(IS_ABSOLUTE "${CMAKE_INSTALL_LIBDIR}")
        set(_pc_prefix "${CMAKE_INSTALL_PREFIX}")
        set(_pc_libdir "${CMAKE_INSTALL_LIBDIR}")
    else()
        file(TO_CMAKE_PATH "${CMAKE_INSTALL_LIBDIR}" _sluice_libdir_norm)
        string(REGEX REPLACE "^/+|/+$" "" _sluice_libdir_norm "${_sluice_libdir_norm}")
        set(_pc_prefix "\${pcfiledir}/..")
        if(_sluice_libdir_norm)
            string(REPLACE "/" ";" _sluice_libdir_parts "${_sluice_libdir_norm}")
            foreach(_part IN LISTS _sluice_libdir_parts)
                if(NOT _part STREQUAL "" AND NOT _part STREQUAL ".")
                    string(APPEND _pc_prefix "/..")
                endif()
            endforeach()
        endif()
        set(_pc_libdir "\${exec_prefix}/${CMAKE_INSTALL_LIBDIR}")
    endif()
    if(IS_ABSOLUTE "${CMAKE_INSTALL_INCLUDEDIR}")
        set(_pc_incdir "${CMAKE_INSTALL_INCLUDEDIR}")
    else()
        set(_pc_incdir "\${prefix}/${CMAKE_INSTALL_INCLUDEDIR}")
    endif()

    set(SLUICE_PC_PREFIX "${_pc_prefix}" PARENT_SCOPE)
    set(SLUICE_PC_LIBDIR "${_pc_libdir}" PARENT_SCOPE)
    set(SLUICE_PC_INCLUDEDIR "${_pc_incdir}" PARENT_SCOPE)
endfunction()

# Generic pkg-config generator using a specified template file.
function(sluice_configure_pkgconfig)
    cmake_parse_arguments(ARG "" "TEMPLATE;OUT_FILE" "" ${ARGN})
    if(NOT ARG_TEMPLATE OR NOT ARG_OUT_FILE)
        message(FATAL_ERROR "sluice_configure_pkgconfig requires TEMPLATE and OUT_FILE")
    endif()
    sluice_compute_pkgconfig_paths()
    configure_file("${ARG_TEMPLATE}" "${ARG_OUT_FILE}" @ONLY)
endfunction()

# Configure and install core sluice.pc from the untouched cmake/sluice.pc.in template.
function(sluice_configure_core_pkgconfig)
    sluice_compute_pkgconfig_paths()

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
        "${PROJECT_SOURCE_DIR}/cmake/sluice.pc.in"
        "${PROJECT_BINARY_DIR}/sluice.pc"
        @ONLY
    )
    install(FILES "${PROJECT_BINARY_DIR}/sluice.pc"
        DESTINATION "${CMAKE_INSTALL_LIBDIR}/pkgconfig"
    )
endfunction()

# Standardized install/export helper for opt-in modules under modules/<mod>/.
#
# Usage:
#   sluice_install_module(
#       NAME <mod>
#       TARGET <tgt>
#       PC_NAME <pc_name>
#       [HEADER_ONLY]
#       [DESCRIPTION <desc>]
#       [INCLUDE_DIR <dir>]
#       [EXTRA_CFLAGS <flag>...]
#       [EXTRA_LIBS <lib>...]
#       [LIBS_PRIVATE <lib>...]
#       [REQUIRES <req>...]
#   )
#
# Behavior:
#   - Always sets EXPORT_NAME on <tgt> to <mod> (so NAMESPACE Sluice:: yields Sluice::<mod>).
#   - When SLUICE_INSTALL is ON:
#       1. Adds <tgt> to EXPORT SluiceTargets and installs runtime/library/archive artifacts
#          (using SluiceTargets guarantees native cross-platform export properties and zero
#          cross-export dependency errors when linking Sluice::c / Sluice::cxx / Sluice::cxx_coro).
#       2. Emits & installs ${CMAKE_INSTALL_LIBDIR}/cmake/Sluice/SluiceTargets-<mod>.cmake
#          so SluiceConfig.cmake can verify and load per-module presence cleanly.
#       3. Installs ${INCLUDE_DIR}/ (default: ${CMAKE_CURRENT_SOURCE_DIR}/include/) to
#          ${CMAKE_INSTALL_INCLUDEDIR} when the directory exists.
#       4. Configures & installs sluice-<pc_name>.pc from cmake/sluice-module.pc.in.
function(sluice_install_module)
    cmake_parse_arguments(ARG
        "HEADER_ONLY"
        "NAME;TARGET;PC_NAME;DESCRIPTION;INCLUDE_DIR"
        "EXTRA_CFLAGS;EXTRA_LIBS;LIBS_PRIVATE;REQUIRES"
        ${ARGN})

    if(NOT ARG_NAME OR NOT ARG_TARGET)
        message(FATAL_ERROR "sluice_install_module requires NAME and TARGET")
    endif()
    if(NOT ARG_PC_NAME)
        string(REPLACE "_" "-" ARG_PC_NAME "${ARG_NAME}")
    endif()
    if(NOT ARG_DESCRIPTION)
        set(ARG_DESCRIPTION "Sluice optional module '${ARG_NAME}'")
    endif()
    if(NOT ARG_INCLUDE_DIR)
        set(ARG_INCLUDE_DIR "${CMAKE_CURRENT_SOURCE_DIR}/include")
    endif()
    if(NOT ARG_REQUIRES)
        set(ARG_REQUIRES "sluice = ${PROJECT_VERSION}")
    endif()

    set_target_properties(${ARG_TARGET} PROPERTIES EXPORT_NAME "${ARG_NAME}")

    if(NOT SLUICE_INSTALL)
        return()
    endif()

    install(TARGETS ${ARG_TARGET}
        EXPORT SluiceTargets
        LIBRARY DESTINATION ${CMAKE_INSTALL_LIBDIR}
        ARCHIVE DESTINATION ${CMAKE_INSTALL_LIBDIR}
        RUNTIME DESTINATION ${CMAKE_INSTALL_BINDIR}
    )

    if(EXISTS "${ARG_INCLUDE_DIR}")
        install(DIRECTORY "${ARG_INCLUDE_DIR}/"
            DESTINATION "${CMAKE_INSTALL_INCLUDEDIR}"
        )
    endif()

    # Emit per-module presence/loader marker file SluiceTargets-<mod>.cmake.
    set(_mod_export_file "${PROJECT_BINARY_DIR}/SluiceTargets-${ARG_NAME}.cmake")
    file(WRITE "${_mod_export_file}"
        "# Generated by sluice_install_module() for optional module '${ARG_NAME}'.\n"
        "# Target Sluice::${ARG_NAME} is exported in SluiceTargets.cmake.\n"
        "if(NOT TARGET Sluice::${ARG_NAME})\n"
        "    include(\"\${CMAKE_CURRENT_LIST_DIR}/SluiceTargets.cmake\")\n"
        "endif()\n"
    )
    install(FILES "${_mod_export_file}"
        DESTINATION "${CMAKE_INSTALL_LIBDIR}/cmake/Sluice"
    )

    # Configure & install relocatable sluice-<pc_name>.pc.
    sluice_compute_pkgconfig_paths()
    set(SLUICE_MOD_PC_NAME "${ARG_PC_NAME}")
    set(SLUICE_MOD_DESCRIPTION "${ARG_DESCRIPTION}")
    list(JOIN ARG_REQUIRES ", " SLUICE_MOD_PC_REQUIRES)

    set(_cflags_parts "-I\${includedir}")
    if(ARG_EXTRA_CFLAGS)
        list(APPEND _cflags_parts ${ARG_EXTRA_CFLAGS})
    endif()
    list(JOIN _cflags_parts " " SLUICE_MOD_PC_CFLAGS)

    set(_libs_parts "")
    if(NOT ARG_HEADER_ONLY)
        get_target_property(_mod_out_name "${ARG_TARGET}" OUTPUT_NAME)
        if(NOT _mod_out_name)
            set(_mod_out_name "${ARG_TARGET}")
        endif()
        list(APPEND _libs_parts "-L\${libdir}" "-l${_mod_out_name}")
    endif()
    if(ARG_EXTRA_LIBS)
        list(APPEND _libs_parts ${ARG_EXTRA_LIBS})
    endif()
    list(JOIN _libs_parts " " SLUICE_MOD_PC_LIBS)

    if(ARG_LIBS_PRIVATE)
        list(JOIN ARG_LIBS_PRIVATE " " SLUICE_MOD_PC_LIBS_PRIVATE)
    else()
        set(SLUICE_MOD_PC_LIBS_PRIVATE "")
    endif()

    set(_mod_pc_file "${PROJECT_BINARY_DIR}/sluice-${ARG_PC_NAME}.pc")
    configure_file(
        "${PROJECT_SOURCE_DIR}/cmake/sluice-module.pc.in"
        "${_mod_pc_file}"
        @ONLY
    )
    install(FILES "${_mod_pc_file}"
        DESTINATION "${CMAKE_INSTALL_LIBDIR}/pkgconfig"
    )
endfunction()
