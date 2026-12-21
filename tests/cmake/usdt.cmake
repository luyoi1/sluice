if(SLUICE_ENABLE_USDT AND CMAKE_SYSTEM_NAME STREQUAL "Linux" AND SLUICE_BUILD_SHARED)
    add_executable(test_usdt_probes "${PROJECT_SOURCE_DIR}/tests/test_usdt_probes.cc")
    target_link_libraries(test_usdt_probes PRIVATE sluice Threads::Threads)
    set_target_properties(test_usdt_probes PROPERTIES
        CXX_STANDARD 17
        CXX_STANDARD_REQUIRED ON
        CXX_EXTENSIONS OFF
    )
    target_compile_options(test_usdt_probes PRIVATE ${SLUICE_TEST_COMPILE_OPTIONS})
    add_test(
        NAME test_usdt_probes
        COMMAND test_usdt_probes "$<TARGET_FILE:sluice>"
    )
    set_tests_properties(test_usdt_probes PROPERTIES TIMEOUT 30)
endif()
