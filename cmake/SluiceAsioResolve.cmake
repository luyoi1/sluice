include_guard(GLOBAL)

# Shared Standalone Asio (>= 1.38.2) resolver used by both the build tree
# (CMakeLists.txt) and installed package config (SluiceConfig.cmake).
#
# P2-R3-M03: All logic is encapsulated in functions so callers' variables
# (including _sluice_want_asio, _inc_dirs, CMAKE_TRY_COMPILE_TARGET_TYPE) are
# never polluted or unset.

function(_sluice_asio_validate_dir _dir_in _err_prefix _out_ok _out_err)
    set(_ok FALSE)
    set(_err "")
    if(NOT EXISTS "${_dir_in}/asio/version.hpp")
        if(_err_prefix)
            set(_err "${_err_prefix}could not locate asio/version.hpp in directory: ${_dir_in}")
        else()
            set(_err "Could not locate asio/version.hpp in directory: ${_dir_in}")
        endif()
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
            if(_err_prefix)
                set(_err "${_err_prefix}failed to parse ASIO_VERSION from ${_dir_in}/asio/version.hpp")
            else()
                set(_err "Failed to parse ASIO_VERSION from ${_dir_in}/asio/version.hpp")
            endif()
        elseif(_ver_val LESS 103802)
            if(_err_prefix)
                set(_err "${_err_prefix}found ASIO_VERSION=${_ver_val} in ${_dir_in}/asio/version.hpp, requires >= 103802 (Standalone Asio 1.38.2)")
            else()
                set(_err "Found ASIO_VERSION=${_ver_val} in ${_dir_in}/asio/version.hpp, requires >= 103802 (Standalone Asio 1.38.2)")
            endif()
        else()
            set(_ok TRUE)
        endif()
    endif()
    set(${_out_ok} "${_ok}" PARENT_SCOPE)
    set(${_out_err} "${_err}" PARENT_SCOPE)
endfunction()

# P2-R4-B01 + R5-P2-B01: Recursively collect ALL ordered INTERFACE_INCLUDE_DIRECTORIES
# (actual search paths) and GLOBAL INTERFACE_SYSTEM_INCLUDE_DIRECTORIES markers across the
# entire transitive closure first, then classify ordinary (-I) before system (-isystem) once
# traversal completes. Also detects IMPORTED sub-targets whose implicit SYSTEM semantics
# cannot be faithfully reconstructed for an ordinary root target.
function(_sluice_asio_collect_transitive_includes _tgt _visited_var _out_all_inc_var _out_sys_markers_var _out_unres_var _out_imp_deps_var)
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
                _sluice_asio_collect_transitive_includes(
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

function(_sluice_asio_validate_target _tgt_in _err_prefix _probe_dir _probe_prefix _out_ok _out_err)
    set(_ok FALSE)
    set(_err "")
    if(_err_prefix)
        set(_tgt_pfx "${_err_prefix}: ")
        set(_tgt_word "ordinary target")
    else()
        set(_tgt_pfx "")
        set(_tgt_word "Target")
    endif()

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
        _sluice_asio_collect_transitive_includes(
            "${_real_tgt}" _visited _all_inc_dirs _sys_markers _unresolvable_genex _imported_deps)
        if(_unresolvable_genex)
            set(_err "${_tgt_pfx}${_tgt_word} ${_tgt_in} has unresolvable generator expressions (${_unresolvable_genex}); cannot verify ASIO_VERSION faithfully — please specify SLUICE_ASIO_INCLUDE_DIR")
            set(${_out_ok} FALSE PARENT_SCOPE)
            set(${_out_err} "${_err}" PARENT_SCOPE)
            return()
        endif()
        if(_imported_deps)
            set(_err "${_tgt_pfx}${_tgt_word} ${_tgt_in} transitively links IMPORTED sub-target(s) (${_imported_deps}) whose implicit SYSTEM include semantics cannot be faithfully reconstructed — please specify SLUICE_ASIO_INCLUDE_DIR")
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
            set(_err "${_tgt_pfx}${_tgt_word} ${_tgt_in} provides no verifiable include directories (including transitive INTERFACE_LINK_LIBRARIES; INTERFACE_SYSTEM_INCLUDE_DIRECTORIES alone does not add search paths); please specify SLUICE_ASIO_INCLUDE_DIR")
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
            _sluice_asio_validate_dir("${_lit_root}" "${_err_prefix}" _ok _err)
            if(NOT _ok AND _err MATCHES "requires >= 103802")
                string(APPEND _err " [SLUICE_ASIO_PROBE_VERSION_TOO_OLD]")
            endif()
            set(${_out_ok} "${_ok}" PARENT_SCOPE)
            set(${_out_err} "${_err}" PARENT_SCOPE)
            return()
        endif()
    endif()

    # Compile-time probe (IMPORTED targets or ordinary targets needing compiler header lookup)
    set(_probe_src "${_probe_dir}/${_probe_prefix}.cc")
    file(WRITE "${_probe_src}"
        "#include <asio/version.hpp>\n"
        "#if !defined(ASIO_VERSION)\n"
        "#  error \"SLUICE_ASIO_PROBE_MISSING_MACRO: ASIO_VERSION not defined\"\n"
        "#elif ASIO_VERSION < 103802\n"
        "#  error \"SLUICE_ASIO_PROBE_VERSION_TOO_OLD: Standalone Asio >= 1.38.2 (ASIO_VERSION >= 103802) required\"\n"
        "#endif\n"
        "void ${_probe_prefix}_ok() {}\n")
    set(_had_try_type FALSE)
    if(DEFINED CMAKE_TRY_COMPILE_TARGET_TYPE)
        set(_had_try_type TRUE)
        set(_saved_try_type "${CMAKE_TRY_COMPILE_TARGET_TYPE}")
    endif()
    set(CMAKE_TRY_COMPILE_TARGET_TYPE STATIC_LIBRARY)
    unset(_sluice_asio_probe_ok CACHE)
    set(_probe_out "")
    if(_is_imported)
        # P2-R3-M01: pass dereferenced ${_real_tgt} so imported-target ALIAS works on CMake 3.20+.
        try_compile(_sluice_asio_probe_ok
            "${_probe_dir}/${_probe_prefix}_build"
            SOURCES "${_probe_src}"
            LINK_LIBRARIES ${_real_tgt}
            CXX_STANDARD 17
            CXX_STANDARD_REQUIRED ON
            OUTPUT_VARIABLE _probe_out)
    else()
        try_compile(_sluice_asio_probe_ok
            "${_probe_dir}/${_probe_prefix}_build"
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
        # P2-R3-M02: Distinguish version-too-old vs missing macro vs header/compile error.
        if(_probe_out MATCHES "SLUICE_ASIO_PROBE_VERSION_TOO_OLD")
            set(_err "${_tgt_pfx}target ${_tgt_in} failed version check [SLUICE_ASIO_PROBE_VERSION_TOO_OLD] (requires ASIO_VERSION >= 103802). Probe output:\n${_probe_out}")
        elseif(_probe_out MATCHES "SLUICE_ASIO_PROBE_MISSING_MACRO")
            set(_err "${_tgt_pfx}target ${_tgt_in} header lacks ASIO_VERSION [SLUICE_ASIO_PROBE_MISSING_MACRO]. Probe output:\n${_probe_out}")
        else()
            set(_err "${_tgt_pfx}target ${_tgt_in} failed to compile/include <asio/version.hpp> [SLUICE_ASIO_PROBE_COMPILE_ERROR]. Probe output:\n${_probe_out}")
        endif()
    endif()
    set(${_out_ok} "${_ok}" PARENT_SCOPE)
    set(${_out_err} "${_err}" PARENT_SCOPE)
endfunction()

function(_sluice_asio_create_imported_backend _tgt_name _inc_dir _backend_id)
    if(NOT TARGET "${_tgt_name}")
        add_library("${_tgt_name}" INTERFACE IMPORTED)
        set_target_properties("${_tgt_name}" PROPERTIES
            INTERFACE_INCLUDE_DIRECTORIES "${_inc_dir}"
            INTERFACE_COMPILE_DEFINITIONS "ASIO_STANDALONE"
            SLUICE_ASIO_BACKEND_ID "${_backend_id}"
        )
        if(WIN32)
            set_target_properties("${_tgt_name}" PROPERTIES
                INTERFACE_LINK_LIBRARIES "Threads::Threads;ws2_32;mswsock"
            )
        else()
            set_target_properties("${_tgt_name}" PROPERTIES
                INTERFACE_LINK_LIBRARIES "Threads::Threads"
            )
        endif()
    endif()
endfunction()

# 4-step Asio resolution order (P3-B1 / P3-B2 / P3-B3 / P2-R3-B02):
#   1. Explicit SLUICE_ASIO_INCLUDE_DIR (cache or env; never falls back on failure)
#   2. Existing TARGET asio::asio
#   3. find_package(asio CONFIG QUIET)
#   4. find_path fallback for header-only Asio installs
function(_sluice_asio_resolve_backend _err_prefix _explicit_tgt_name _probe_dir _probe_prefix _not_found_msg _out_ok _out_err _out_link_tgt _out_backend_id)
    set(_ok FALSE)
    set(_err_msg "")
    set(_explicit_dir "")
    set(_link_target "")
    set(_backend_id "")

    if(DEFINED SLUICE_ASIO_INCLUDE_DIR AND NOT "${SLUICE_ASIO_INCLUDE_DIR}" STREQUAL "")
        set(_explicit_dir "${SLUICE_ASIO_INCLUDE_DIR}")
    elseif(DEFINED ENV{SLUICE_ASIO_INCLUDE_DIR} AND NOT "$ENV{SLUICE_ASIO_INCLUDE_DIR}" STREQUAL "")
        set(_explicit_dir "$ENV{SLUICE_ASIO_INCLUDE_DIR}")
    endif()

    if(NOT "${_explicit_dir}" STREQUAL "")
        _sluice_asio_validate_dir("${_explicit_dir}" "${_err_prefix}" _ok _err_msg)
        if(_ok)
            get_filename_component(_real_dir "${_explicit_dir}" REALPATH)
            set(_backend_id "DIR:${_real_dir}")
            if(NOT TARGET asio::asio)
                _sluice_asio_create_imported_backend(asio::asio "${_explicit_dir}" "${_backend_id}")
                set(_link_target asio::asio)
            else()
                _sluice_asio_create_imported_backend("${_explicit_tgt_name}" "${_explicit_dir}" "${_backend_id}")
                set(_link_target "${_explicit_tgt_name}")
            endif()
        endif()
    elseif(TARGET asio::asio)
        _sluice_asio_validate_target(asio::asio "${_err_prefix}" "${_probe_dir}" "${_probe_prefix}" _ok _err_msg)
        if(_ok)
            set(_link_target asio::asio)
            get_target_property(_existing_asio_id asio::asio SLUICE_ASIO_BACKEND_ID)
            if(_existing_asio_id)
                set(_backend_id "${_existing_asio_id}")
            else()
                set(_backend_id "TARGET:asio::asio")
            endif()
        endif()
    else()
        find_package(asio CONFIG QUIET)
        if(TARGET asio::asio)
            _sluice_asio_validate_target(asio::asio "${_err_prefix}" "${_probe_dir}" "${_probe_prefix}" _ok _err_msg)
            if(_ok)
                set(_link_target asio::asio)
                get_target_property(_existing_asio_id asio::asio SLUICE_ASIO_BACKEND_ID)
                if(_existing_asio_id)
                    set(_backend_id "${_existing_asio_id}")
                else()
                    set(_backend_id "TARGET:asio::asio")
                endif()
            endif()
        else()
            unset(_sluice_asio_found_dir CACHE)
            find_path(_sluice_asio_found_dir
                NAMES asio/version.hpp
                PATH_SUFFIXES include)
            if(_sluice_asio_found_dir)
                _sluice_asio_validate_dir("${_sluice_asio_found_dir}" "${_err_prefix}" _ok _err_msg)
                if(_ok)
                    get_filename_component(_real_dir "${_sluice_asio_found_dir}" REALPATH)
                    set(_backend_id "DIR:${_real_dir}")
                    _sluice_asio_create_imported_backend(asio::asio "${_sluice_asio_found_dir}" "${_backend_id}")
                    set(_link_target asio::asio)
                endif()
            else()
                set(_err_msg "${_not_found_msg}")
            endif()
            unset(_sluice_asio_found_dir CACHE)
        endif()
    endif()

    set(${_out_ok} "${_ok}" PARENT_SCOPE)
    set(${_out_err} "${_err_msg}" PARENT_SCOPE)
    set(${_out_link_tgt} "${_link_target}" PARENT_SCOPE)
    set(${_out_backend_id} "${_backend_id}" PARENT_SCOPE)
endfunction()

# Build-tree entry point (called from root CMakeLists.txt).
# Sets _sluice_asio_link_target in caller scope and defines sluice_asio / Sluice::asio.
function(sluice_resolve_asio_build_tree)
    _sluice_asio_resolve_backend(
        ""
        "sluice_asio_explicit_backend"
        "${PROJECT_BINARY_DIR}"
        "sluice_asio_ver_probe"
        "SLUICE_ENABLE_ASIO / SLUICE_BUILD_ASIO_TESTS requires Standalone Asio >= 1.38.2 (provide -DSLUICE_ASIO_INCLUDE_DIR=<dir>, target asio::asio, asio-config.cmake, or install asio/version.hpp in CMAKE_PREFIX_PATH)"
        _ok _err_msg _link_target _backend_id
    )
    if(NOT _ok)
        message(FATAL_ERROR "${_err_msg}")
    endif()

    add_library(sluice_asio INTERFACE)
    add_library(Sluice::asio ALIAS sluice_asio)
    target_link_libraries(sluice_asio INTERFACE sluice_cxx ${_link_target})
    set_target_properties(sluice_asio PROPERTIES SLUICE_ASIO_BACKEND_ID "${_backend_id}")
    set(_sluice_asio_link_target "${_link_target}" PARENT_SCOPE)
endfunction()

# Installed-package entry point (called from SluiceConfig.cmake).
function(sluice_resolve_asio_config)
    set(_want_asio FALSE)
    foreach(_c IN LISTS Sluice_FIND_COMPONENTS)
        if(_c STREQUAL "Asio" OR _c STREQUAL "asio")
            set(_want_asio TRUE)
        endif()
    endforeach()
    if(NOT _want_asio)
        return()
    endif()

    _sluice_asio_resolve_backend(
        "Sluice component 'Asio' "
        "Sluice::_asio_explicit"
        "${CMAKE_BINARY_DIR}"
        "sluice_cfg_asio_ver_probe"
        "Sluice component 'Asio' requires Standalone Asio >= 1.38.2 (provide SLUICE_ASIO_INCLUDE_DIR, target asio::asio, asio-config.cmake, or install asio/version.hpp in CMAKE_PREFIX_PATH)"
        _ok _err_msg _link_target _backend_id
    )

    if(_ok)
        if(NOT TARGET Sluice::asio)
            add_library(Sluice::asio INTERFACE IMPORTED)
            set_target_properties(Sluice::asio PROPERTIES
                INTERFACE_LINK_LIBRARIES "Sluice::cxx;${_link_target}"
                SLUICE_ASIO_BACKEND_ID "${_backend_id}"
            )
            set(Sluice_Asio_FOUND TRUE PARENT_SCOPE)
            set(Sluice_asio_FOUND TRUE PARENT_SCOPE)
        else()
            # P2-R3-B02: Resolve alias if Sluice::asio is a build-tree ALIAS, and ALWAYS require
            # a matching SLUICE_ASIO_BACKEND_ID (an existing target without an ID is rejected!).
            get_target_property(_real_sluice_asio Sluice::asio ALIASED_TARGET)
            if(NOT _real_sluice_asio)
                set(_real_sluice_asio Sluice::asio)
            endif()
            get_target_property(_prev_backend "${_real_sluice_asio}" SLUICE_ASIO_BACKEND_ID)
            if(NOT _prev_backend)
                set(_err_msg
                    "Sluice component 'Asio' conflict: pre-existing Sluice::asio target has no SLUICE_ASIO_BACKEND_ID and cannot be verified against '${_backend_id}'")
                set(Sluice_Asio_FOUND FALSE PARENT_SCOPE)
                set(Sluice_asio_FOUND FALSE PARENT_SCOPE)
                if(Sluice_FIND_REQUIRED_Asio OR Sluice_FIND_REQUIRED_asio)
                    set(Sluice_NOT_FOUND_MESSAGE "${_err_msg}" PARENT_SCOPE)
                endif()
            elseif(NOT "${_prev_backend}" STREQUAL "${_backend_id}")
                set(_err_msg
                    "Sluice component 'Asio' conflict: Sluice::asio is already bound to '${_prev_backend}' and cannot be rebound to '${_backend_id}'")
                set(Sluice_Asio_FOUND FALSE PARENT_SCOPE)
                set(Sluice_asio_FOUND FALSE PARENT_SCOPE)
                if(Sluice_FIND_REQUIRED_Asio OR Sluice_FIND_REQUIRED_asio)
                    set(Sluice_NOT_FOUND_MESSAGE "${_err_msg}" PARENT_SCOPE)
                endif()
            else()
                set(Sluice_Asio_FOUND TRUE PARENT_SCOPE)
                set(Sluice_asio_FOUND TRUE PARENT_SCOPE)
            endif()
        endif()
    else()
        set(Sluice_Asio_FOUND FALSE PARENT_SCOPE)
        set(Sluice_asio_FOUND FALSE PARENT_SCOPE)
        if(Sluice_FIND_REQUIRED_Asio OR Sluice_FIND_REQUIRED_asio)
            set(Sluice_NOT_FOUND_MESSAGE "${_err_msg}" PARENT_SCOPE)
        endif()
    endif()
endfunction()
