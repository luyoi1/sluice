# Domain CMake module: L0 C99 ABI & version compatibility tests + Linux symbol audit.

add_executable(test_c_abi_compat "${PROJECT_SOURCE_DIR}/tests/test_c_abi_compat.c")
target_link_libraries(test_c_abi_compat PRIVATE sluice)
set_target_properties(test_c_abi_compat PROPERTIES
    C_STANDARD 99
    C_STANDARD_REQUIRED ON
    C_EXTENSIONS OFF
)
_sluice_apply_c99_ubsan_linker(test_c_abi_compat)
target_compile_options(test_c_abi_compat PRIVATE ${SLUICE_TEST_COMPILE_OPTIONS})
add_test(NAME test_c_abi_compat COMMAND test_c_abi_compat)

# SLUICE_1.3 pure C99 CompletionQueue & _ex API test
add_executable(test_v03_c99_cq "${PROJECT_SOURCE_DIR}/tests/test_v03_c99_cq.c")
target_link_libraries(test_v03_c99_cq PRIVATE sluice)
set_target_properties(test_v03_c99_cq PROPERTIES
    C_STANDARD 99
    C_STANDARD_REQUIRED ON
    C_EXTENSIONS OFF
)
_sluice_apply_c99_ubsan_linker(test_v03_c99_cq)
target_compile_options(test_v03_c99_cq PRIVATE ${SLUICE_TEST_COMPILE_OPTIONS})
add_test(NAME test_v03_c99_cq COMMAND test_v03_c99_cq)

add_executable(test_v04_abi_v13_compat
    "${PROJECT_SOURCE_DIR}/tests/test_v04_abi_v13_compat.c"
    "${PROJECT_SOURCE_DIR}/tests/test_v02_alloc_interpose.cc"
)
target_include_directories(test_v04_abi_v13_compat BEFORE PRIVATE "${PROJECT_SOURCE_DIR}/tests/abi/v1_3")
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

add_executable(test_v06_abi_v14_compat
    "${PROJECT_SOURCE_DIR}/tests/test_v06_abi_v14_compat.c"
    "${PROJECT_SOURCE_DIR}/tests/test_v02_alloc_interpose.cc"
)
target_include_directories(test_v06_abi_v14_compat BEFORE PRIVATE "${PROJECT_SOURCE_DIR}/tests/abi/v1_4")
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

add_executable(test_v08_c99_trace "${PROJECT_SOURCE_DIR}/tests/test_v08_c99_trace.c")
target_link_libraries(test_v08_c99_trace PRIVATE Sluice::c)
set_target_properties(test_v08_c99_trace PROPERTIES
    C_STANDARD 99
    C_STANDARD_REQUIRED ON
    C_EXTENSIONS OFF
)
target_compile_options(test_v08_c99_trace PRIVATE ${SLUICE_C99_STRICT_OPTIONS})
add_test(NAME test_v08_c99_trace COMMAND test_v08_c99_trace)

add_executable(test_v08_abi_v15_compat "${PROJECT_SOURCE_DIR}/tests/test_v08_abi_v15_compat.c")
target_include_directories(test_v08_abi_v15_compat BEFORE PRIVATE "${PROJECT_SOURCE_DIR}/tests/abi/v1_5")
target_link_libraries(test_v08_abi_v15_compat PRIVATE sluice ${CMAKE_DL_LIBS})
set_target_properties(test_v08_abi_v15_compat PROPERTIES
    C_STANDARD 99
    C_STANDARD_REQUIRED ON
    C_EXTENSIONS OFF
)
target_compile_options(test_v08_abi_v15_compat PRIVATE ${SLUICE_C99_STRICT_OPTIONS})
add_test(NAME test_v08_abi_v15_compat COMMAND test_v08_abi_v15_compat)

add_executable(test_v09_c99_timer_stats "${PROJECT_SOURCE_DIR}/tests/test_v09_c99_timer_stats.c")
target_link_libraries(test_v09_c99_timer_stats PRIVATE Sluice::c)
set_target_properties(test_v09_c99_timer_stats PROPERTIES
    C_STANDARD 99
    C_STANDARD_REQUIRED ON
    C_EXTENSIONS OFF
)
target_compile_options(test_v09_c99_timer_stats PRIVATE ${SLUICE_C99_STRICT_OPTIONS})
add_test(NAME test_v09_c99_timer_stats COMMAND test_v09_c99_timer_stats)

add_executable(test_v09_abi_v16_compat "${PROJECT_SOURCE_DIR}/tests/test_v09_abi_v16_compat.c")
target_include_directories(test_v09_abi_v16_compat BEFORE PRIVATE "${PROJECT_SOURCE_DIR}/tests/abi/v1_6")
target_link_libraries(test_v09_abi_v16_compat PRIVATE sluice ${CMAKE_DL_LIBS})
set_target_properties(test_v09_abi_v16_compat PROPERTIES
    C_STANDARD 99
    C_STANDARD_REQUIRED ON
    C_EXTENSIONS OFF
)
target_compile_options(test_v09_abi_v16_compat PRIVATE ${SLUICE_C99_STRICT_OPTIONS})
add_test(NAME test_v09_abi_v16_compat COMMAND test_v09_abi_v16_compat)

add_executable(test_v013_c99_window_watch "${PROJECT_SOURCE_DIR}/tests/test_v013_c99_window_watch.c")
target_link_libraries(test_v013_c99_window_watch PRIVATE Sluice::c)
set_target_properties(test_v013_c99_window_watch PROPERTIES
    C_STANDARD 99
    C_STANDARD_REQUIRED ON
    C_EXTENSIONS OFF
)
target_compile_options(test_v013_c99_window_watch PRIVATE ${SLUICE_C99_STRICT_OPTIONS})
add_test(NAME test_v013_c99_window_watch COMMAND test_v013_c99_window_watch)

add_executable(test_v110_c99_sluice_1_9 "${PROJECT_SOURCE_DIR}/tests/test_v110_c99_sluice_1_9.c")
target_link_libraries(test_v110_c99_sluice_1_9 PRIVATE Sluice::c)
set_target_properties(test_v110_c99_sluice_1_9 PROPERTIES
    C_STANDARD 99
    C_STANDARD_REQUIRED ON
    C_EXTENSIONS OFF
)
target_compile_options(test_v110_c99_sluice_1_9 PRIVATE ${SLUICE_C99_STRICT_OPTIONS})
add_test(NAME test_v110_c99_sluice_1_9 COMMAND test_v110_c99_sluice_1_9)

add_executable(test_v013_abi_v17_compat "${PROJECT_SOURCE_DIR}/tests/test_v013_abi_v17_compat.c")
target_include_directories(test_v013_abi_v17_compat BEFORE PRIVATE "${PROJECT_SOURCE_DIR}/tests/abi/v1_7")
target_link_libraries(test_v013_abi_v17_compat PRIVATE sluice ${CMAKE_DL_LIBS})
set_target_properties(test_v013_abi_v17_compat PROPERTIES
    C_STANDARD 99
    C_STANDARD_REQUIRED ON
    C_EXTENSIONS OFF
)
target_compile_options(test_v013_abi_v17_compat PRIVATE ${SLUICE_C99_STRICT_OPTIONS})
add_test(NAME test_v013_abi_v17_compat COMMAND test_v013_abi_v17_compat)

add_executable(test_abi_layout_golden "${PROJECT_SOURCE_DIR}/tests/test_abi_layout_golden.c")
target_link_libraries(test_abi_layout_golden PRIVATE Sluice::c)
set_target_properties(test_abi_layout_golden PROPERTIES
    C_STANDARD 99
    C_STANDARD_REQUIRED ON
    C_EXTENSIONS OFF
)
target_compile_options(test_abi_layout_golden PRIVATE ${SLUICE_C99_STRICT_OPTIONS})
add_test(NAME test_abi_layout_golden COMMAND test_abi_layout_golden)

if(SLUICE_BUILD_SHARED AND UNIX AND NOT APPLE)
    add_test(
        NAME audit_symbols
        COMMAND bash "${PROJECT_SOURCE_DIR}/tests/scripts/audit_symbols.sh"
                "$<TARGET_FILE:sluice>"
                "${PROJECT_SOURCE_DIR}/cmake/exports_whitelist.txt"
    )
endif()
