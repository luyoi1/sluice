if(NOT DEFINED BUILD_DIR OR BUILD_DIR STREQUAL "")
    message(FATAL_ERROR "run_neg_compile.cmake requires -DBUILD_DIR=<path>")
endif()
if(NOT DEFINED TARGET_NAME OR TARGET_NAME STREQUAL "")
    message(FATAL_ERROR "run_neg_compile.cmake requires -DTARGET_NAME=<target>")
endif()
if(NOT DEFINED EXPECTED_SUBSTR OR EXPECTED_SUBSTR STREQUAL "")
    message(FATAL_ERROR "run_neg_compile.cmake requires -DEXPECTED_SUBSTR=<literal>")
endif()

set(_build_cmd "${CMAKE_COMMAND}" --build "${BUILD_DIR}" --target "${TARGET_NAME}")
if(DEFINED CONFIG AND NOT CONFIG STREQUAL "")
    list(APPEND _build_cmd --config "${CONFIG}")
endif()

set(ENV{VSLANG} "1033")

execute_process(
    COMMAND ${_build_cmd}
    RESULT_VARIABLE _rc
    OUTPUT_VARIABLE _stdout
    ERROR_VARIABLE _stderr
)

set(_combined "${_stdout}\n${_stderr}")
if(_rc EQUAL 0)
    message(FATAL_ERROR
        "Negative compile target '${TARGET_NAME}' unexpectedly succeeded!\nOutput:\n${_combined}")
endif()

set(_matched_token "")
string(FIND "${_combined}" "${EXPECTED_SUBSTR}" _match_idx)
if(NOT _match_idx EQUAL -1)
    set(_matched_token "${EXPECTED_SUBSTR}")
elseif(DEFINED EXPECTED_SUBSTR_ALT AND NOT EXPECTED_SUBSTR_ALT STREQUAL "")
    string(FIND "${_combined}" "${EXPECTED_SUBSTR_ALT}" _alt_idx)
    if(NOT _alt_idx EQUAL -1)
        set(_matched_token "${EXPECTED_SUBSTR_ALT}")
    endif()
endif()

if(_matched_token STREQUAL "")
    set(_expected_desc "'${EXPECTED_SUBSTR}'")
    if(DEFINED EXPECTED_SUBSTR_ALT AND NOT EXPECTED_SUBSTR_ALT STREQUAL "")
        string(APPEND _expected_desc " or '${EXPECTED_SUBSTR_ALT}'")
    endif()
    message(FATAL_ERROR
        "Negative compile target '${TARGET_NAME}' failed (rc=${_rc}), "
        "but output did not contain expected substring ${_expected_desc}.\n"
        "Output:\n${_combined}")
endif()

message(STATUS "Negative compile verified for '${TARGET_NAME}' (rc=${_rc}, matched='${_matched_token}')")
