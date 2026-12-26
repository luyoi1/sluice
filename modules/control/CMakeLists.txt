# Header-only opt-in deterministic control module (Sluice::control)
# Zero external dependencies; depends strictly on public Sluice::cxx APIs.

include(GNUInstallDirs)

add_library(sluice_control INTERFACE)
add_library(Sluice::control ALIAS sluice_control)

target_include_directories(sluice_control
    INTERFACE
        $<BUILD_INTERFACE:${CMAKE_CURRENT_SOURCE_DIR}/include>
        $<INSTALL_INTERFACE:${CMAKE_INSTALL_INCLUDEDIR}>
)
target_compile_features(sluice_control INTERFACE cxx_std_17)
target_link_libraries(sluice_control INTERFACE Sluice::cxx)
if(SLUICE_ENABLE_USDT AND CMAKE_SYSTEM_NAME STREQUAL "Linux")
    target_compile_definitions(sluice_control INTERFACE SLUICE_ENABLE_USDT=1)
endif()

if(COMMAND sluice_install_module)
    sluice_install_module(
        NAME control
        TARGET sluice_control
        PC_NAME control
        HEADER_ONLY
        DESCRIPTION "Sluice deterministic adaptive control and rate limiting"
    )
endif()

if(SLUICE_BUILD_TESTS)
    find_package(Threads REQUIRED)

    function(_sluice_control_add_test_pair base_name src_file)
        # No-exceptions, no-RTTI, zero-heap-alloc variant
        add_executable(${base_name} "${CMAKE_CURRENT_SOURCE_DIR}/${src_file}")
        target_link_libraries(${base_name} PRIVATE Sluice::control Threads::Threads)
        set_target_properties(${base_name} PROPERTIES
            CXX_STANDARD 17
            CXX_STANDARD_REQUIRED ON
            CXX_EXTENSIONS OFF
        )
        if(DEFINED SLUICE_CXX_NOEXCEPT_COMPILE_OPTIONS)
            target_compile_options(${base_name} PRIVATE ${SLUICE_CXX_NOEXCEPT_COMPILE_OPTIONS})
        elseif(MSVC)
            target_compile_options(${base_name} PRIVATE /W4 /WX /utf-8 /EHs-c- /GR- /D_HAS_EXCEPTIONS=0)
        else()
            target_compile_options(${base_name} PRIVATE -Wall -Wextra -Wpedantic -Werror -fno-exceptions -fno-rtti)
        endif()
        target_compile_definitions(${base_name} PRIVATE SLUICE_CXX_FORBID_HEAP_ALLOC=1)
        add_test(NAME ${base_name} COMMAND ${base_name})
        set_tests_properties(${base_name} PROPERTIES LABELS "mod_control" TIMEOUT 60)
        if(WIN32 AND SLUICE_BUILD_SHARED AND TARGET sluice AND CMAKE_VERSION VERSION_GREATER_EQUAL "3.22")
            set_tests_properties(${base_name} PROPERTIES
                ENVIRONMENT_MODIFICATION "PATH=path_list_prepend:$<TARGET_FILE_DIR:sluice>"
            )
        endif()

        # Standard / exceptions-enabled parity variant
        set(exc_name "${base_name}_exc")
        add_executable(${exc_name} "${CMAKE_CURRENT_SOURCE_DIR}/${src_file}")
        target_link_libraries(${exc_name} PRIVATE Sluice::control Threads::Threads)
        set_target_properties(${exc_name} PROPERTIES
            CXX_STANDARD 17
            CXX_STANDARD_REQUIRED ON
            CXX_EXTENSIONS OFF
        )
        if(DEFINED SLUICE_TEST_COMPILE_OPTIONS)
            target_compile_options(${exc_name} PRIVATE
                ${SLUICE_TEST_COMPILE_OPTIONS}
                $<$<BOOL:${MSVC}>:/WX>
            )
        elseif(MSVC)
            target_compile_options(${exc_name} PRIVATE /W4 /WX /utf-8)
        else()
            target_compile_options(${exc_name} PRIVATE -Wall -Wextra -Wpedantic -Werror)
        endif()
        add_test(NAME ${exc_name} COMMAND ${exc_name})
        set_tests_properties(${exc_name} PROPERTIES LABELS "mod_control" TIMEOUT 60)
        if(WIN32 AND SLUICE_BUILD_SHARED AND TARGET sluice AND CMAKE_VERSION VERSION_GREATER_EQUAL "3.22")
            set_tests_properties(${exc_name} PROPERTIES
                ENVIRONMENT_MODIFICATION "PATH=path_list_prepend:$<TARGET_FILE_DIR:sluice>"
            )
        endif()
    endfunction()

    _sluice_control_add_test_pair(test_control_gcra "tests/test_control_gcra.cc")
    _sluice_control_add_test_pair(test_control_adaptive "tests/test_control_adaptive.cc")
    _sluice_control_add_test_pair(test_control_breaker "tests/test_control_breaker.cc")
    _sluice_control_add_test_pair(test_control_properties "tests/test_control_properties.cc")
    _sluice_control_add_test_pair(test_control_codel "tests/test_control_codel.cc")
    _sluice_control_add_test_pair(test_control_hedge_wfq "tests/test_control_hedge_wfq.cc")
    _sluice_control_add_test_pair(test_control_v130 "tests/test_control_v130.cc")
    _sluice_control_add_test_pair(test_control_v140 "tests/test_control_v140.cc")

    find_package(Python3 COMPONENTS Interpreter)
    if(Python3_FOUND)
        add_test(
            NAME test_control_includes
            COMMAND "${Python3_EXECUTABLE}"
                    "${CMAKE_CURRENT_SOURCE_DIR}/tests/check_control_includes.py"
        )
        set_tests_properties(test_control_includes PROPERTIES LABELS "mod_control" TIMEOUT 30)

        add_test(
            NAME test_control_formal_fsm
            COMMAND "${Python3_EXECUTABLE}"
                    "${CMAKE_CURRENT_SOURCE_DIR}/formal/check_control_fsm.py"
                    --self-test
        )
        set_tests_properties(test_control_formal_fsm PROPERTIES LABELS "mod_control" TIMEOUT 30)

        add_test(
            NAME test_control_formal_tenant_quota
            COMMAND "${Python3_EXECUTABLE}"
                    "${CMAKE_CURRENT_SOURCE_DIR}/formal/check_control_tenant_quota.py"
                    --self-test
        )
        set_tests_properties(test_control_formal_tenant_quota PROPERTIES LABELS "mod_control" TIMEOUT 30)

        add_test(
            NAME test_control_formal_codel
            COMMAND "${Python3_EXECUTABLE}"
                    "${CMAKE_CURRENT_SOURCE_DIR}/formal/check_control_codel.py"
                    --self-test
        )
        set_tests_properties(test_control_formal_codel PROPERTIES LABELS "mod_control" TIMEOUT 30)

        add_test(
            NAME test_control_formal_fair_quota
            COMMAND "${Python3_EXECUTABLE}"
                    "${CMAKE_CURRENT_SOURCE_DIR}/formal/check_control_fair_quota.py"
                    --self-test
        )
        set_tests_properties(test_control_formal_fair_quota PROPERTIES LABELS "mod_control" TIMEOUT 30)
    endif()
endif()
