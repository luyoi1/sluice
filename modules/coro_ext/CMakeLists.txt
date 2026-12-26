# Header-only opt-in C++20 coroutine extension module (Sluice::coro_ext)
# Zero external dependencies; depends strictly on public Sluice::cxx_coro.

include(GNUInstallDirs)

add_library(sluice_coro_ext INTERFACE)
add_library(Sluice::coro_ext ALIAS sluice_coro_ext)

target_include_directories(sluice_coro_ext
    INTERFACE
        $<BUILD_INTERFACE:${CMAKE_CURRENT_SOURCE_DIR}/include>
        $<INSTALL_INTERFACE:${CMAKE_INSTALL_INCLUDEDIR}>
)
target_compile_features(sluice_coro_ext INTERFACE cxx_std_20)
target_link_libraries(sluice_coro_ext INTERFACE Sluice::cxx_coro)

sluice_install_module(
    NAME coro_ext
    TARGET sluice_coro_ext
    PC_NAME coro-ext
    HEADER_ONLY
    DESCRIPTION "Sluice optional zero-alloc C++20 coroutine channels and generators"
)

if(SLUICE_BUILD_TESTS)
    find_package(Threads REQUIRED)

    function(_sluice_coro_ext_add_test_pair base_name src_file)
        # No-exceptions, no-RTTI, zero-heap-alloc variant
        add_executable(${base_name} "${CMAKE_CURRENT_SOURCE_DIR}/${src_file}")
        target_link_libraries(${base_name} PRIVATE Sluice::coro_ext Threads::Threads)
        set_target_properties(${base_name} PROPERTIES
            CXX_STANDARD 20
            CXX_STANDARD_REQUIRED ON
            CXX_EXTENSIONS OFF
        )
        target_compile_options(${base_name} PRIVATE ${SLUICE_CXX_NOEXCEPT_COMPILE_OPTIONS})
        target_compile_definitions(${base_name} PRIVATE SLUICE_CXX_FORBID_HEAP_ALLOC=1)
        sluice_apply_coro_ubsan_workaround(${base_name})
        add_test(NAME ${base_name} COMMAND ${base_name})
        set_tests_properties(${base_name} PROPERTIES LABELS "mod_coro_ext" TIMEOUT 90)
        if(WIN32 AND SLUICE_BUILD_SHARED AND TARGET sluice AND CMAKE_VERSION VERSION_GREATER_EQUAL "3.22")
            set_tests_properties(${base_name} PROPERTIES
                ENVIRONMENT_MODIFICATION "PATH=path_list_prepend:$<TARGET_FILE_DIR:sluice>"
            )
        endif()

        # Exceptions-enabled parity variant
        set(exc_name "${base_name}_exc")
        add_executable(${exc_name} "${CMAKE_CURRENT_SOURCE_DIR}/${src_file}")
        target_link_libraries(${exc_name} PRIVATE Sluice::coro_ext Threads::Threads)
        set_target_properties(${exc_name} PROPERTIES
            CXX_STANDARD 20
            CXX_STANDARD_REQUIRED ON
            CXX_EXTENSIONS OFF
        )
        target_compile_options(${exc_name} PRIVATE
            ${SLUICE_TEST_COMPILE_OPTIONS}
            $<$<BOOL:${MSVC}>:/WX>
        )
        sluice_apply_coro_ubsan_workaround(${exc_name})
        add_test(NAME ${exc_name} COMMAND ${exc_name})
        set_tests_properties(${exc_name} PROPERTIES LABELS "mod_coro_ext" TIMEOUT 90)
        if(WIN32 AND SLUICE_BUILD_SHARED AND TARGET sluice AND CMAKE_VERSION VERSION_GREATER_EQUAL "3.22")
            set_tests_properties(${exc_name} PROPERTIES
                ENVIRONMENT_MODIFICATION "PATH=path_list_prepend:$<TARGET_FILE_DIR:sluice>"
            )
        endif()
    endfunction()

    _sluice_coro_ext_add_test_pair(test_v011_coro_channel "tests/test_v011_coro_channel.cc")
    _sluice_coro_ext_add_test_pair(test_v011_coro_generator "tests/test_v011_coro_generator.cc")
    _sluice_coro_ext_add_test_pair(test_v012_coro_select "tests/test_v012_coro_select.cc")
    _sluice_coro_ext_add_test_pair(test_v012_coro_watch_batch "tests/test_v012_coro_watch_batch.cc")
    _sluice_coro_ext_add_test_pair(test_v110_coro_scope "tests/test_v110_coro_scope.cc")
    _sluice_coro_ext_add_test_pair(test_v110_coro_combinators "tests/test_v110_coro_combinators.cc")
    _sluice_coro_ext_add_test_pair(test_v130_coro_ext "tests/test_v130_coro_ext.cc")
    _sluice_coro_ext_add_test_pair(test_v140_coro_ext "tests/test_v140_coro_ext.cc")

    # Real cross-module integration tests (coro_ext x control).
    # Sluice::coro_ext itself maintains ZERO header or CMake dependency on Sluice::control.
    # Note: modules/CMakeLists.txt adds coro_ext before control, so also check SLUICE_BUILD_MODULE_CONTROL.
    if(TARGET sluice_control OR SLUICE_BUILD_MODULE_CONTROL)
        if(EXISTS "${CMAKE_CURRENT_SOURCE_DIR}/../control/include/sluice/control.hpp")
            _sluice_coro_ext_add_test_pair(
                test_v141_coro_control_interop
                "tests/test_v141_coro_control_interop.cc"
            )
            if(TARGET sluice_control)
                target_link_libraries(test_v141_coro_control_interop PRIVATE Sluice::control)
                target_link_libraries(test_v141_coro_control_interop_exc PRIVATE Sluice::control)
            else()
                target_include_directories(test_v141_coro_control_interop PRIVATE
                    "${CMAKE_CURRENT_SOURCE_DIR}/../control/include"
                )
                target_include_directories(test_v141_coro_control_interop_exc PRIVATE
                    "${CMAKE_CURRENT_SOURCE_DIR}/../control/include"
                )
                if(SLUICE_ENABLE_USDT AND CMAKE_SYSTEM_NAME STREQUAL "Linux")
                    target_compile_definitions(test_v141_coro_control_interop PRIVATE SLUICE_ENABLE_USDT=1)
                    target_compile_definitions(test_v141_coro_control_interop_exc PRIVATE SLUICE_ENABLE_USDT=1)
                endif()
            endif()
            set_tests_properties(test_v141_coro_control_interop PROPERTIES
                LABELS "mod_coro_ext;mod_control"
            )
            set_tests_properties(test_v141_coro_control_interop_exc PROPERTIES
                LABELS "mod_coro_ext;mod_control"
            )
        endif()
    endif()

    # Negative-compile guards
    add_library(sluice_coro_ext_cap0_neg OBJECT EXCLUDE_FROM_ALL
        "${CMAKE_CURRENT_SOURCE_DIR}/tests/test_v011_coro_ext_cap0_neg.cc"
    )
    target_link_libraries(sluice_coro_ext_cap0_neg PRIVATE Sluice::coro_ext)
    set_target_properties(sluice_coro_ext_cap0_neg PROPERTIES
        CXX_STANDARD 20
        CXX_STANDARD_REQUIRED ON
        CXX_EXTENSIONS OFF
    )
    target_compile_options(sluice_coro_ext_cap0_neg PRIVATE ${SLUICE_CXX_NOEXCEPT_COMPILE_OPTIONS})
    add_test(
        NAME test_v011_coro_ext_cap0_neg
        COMMAND "${CMAKE_COMMAND}"
                "-DBUILD_DIR=${CMAKE_BINARY_DIR}"
                "-DTARGET_NAME=sluice_coro_ext_cap0_neg"
                "-DCONFIG=$<CONFIG>"
                "-DEXPECTED_SUBSTR=Capacity must be >= 1"
                -P "${PROJECT_SOURCE_DIR}/tests/scripts/run_neg_compile.cmake"
    )
    set_tests_properties(test_v011_coro_ext_cap0_neg PROPERTIES LABELS "mod_coro_ext" TIMEOUT 90)

    add_library(sluice_coro_ext_heap_neg OBJECT EXCLUDE_FROM_ALL
        "${CMAKE_CURRENT_SOURCE_DIR}/tests/test_v011_coro_ext_heap_neg.cc"
    )
    target_link_libraries(sluice_coro_ext_heap_neg PRIVATE Sluice::coro_ext)
    set_target_properties(sluice_coro_ext_heap_neg PROPERTIES
        CXX_STANDARD 20
        CXX_STANDARD_REQUIRED ON
        CXX_EXTENSIONS OFF
    )
    target_compile_options(sluice_coro_ext_heap_neg PRIVATE ${SLUICE_CXX_NOEXCEPT_COMPILE_OPTIONS})
    target_compile_definitions(sluice_coro_ext_heap_neg PRIVATE SLUICE_CXX_FORBID_HEAP_ALLOC=1)
    add_test(
        NAME test_v011_coro_ext_heap_neg
        COMMAND "${CMAKE_COMMAND}"
                "-DBUILD_DIR=${CMAKE_BINARY_DIR}"
                "-DTARGET_NAME=sluice_coro_ext_heap_neg"
                "-DCONFIG=$<CONFIG>"
                "-DEXPECTED_SUBSTR=Default heap allocation for sluice::coro_ext::AsyncGenerator is disabled"
                -P "${PROJECT_SOURCE_DIR}/tests/scripts/run_neg_compile.cmake"
    )
    set_tests_properties(test_v011_coro_ext_heap_neg PROPERTIES LABELS "mod_coro_ext" TIMEOUT 90)

    add_library(sluice_coro_ext_select_empty_neg OBJECT EXCLUDE_FROM_ALL
        "${CMAKE_CURRENT_SOURCE_DIR}/tests/test_v012_coro_select_empty_neg.cc"
    )
    target_link_libraries(sluice_coro_ext_select_empty_neg PRIVATE Sluice::coro_ext)
    set_target_properties(sluice_coro_ext_select_empty_neg PROPERTIES
        CXX_STANDARD 20
        CXX_STANDARD_REQUIRED ON
        CXX_EXTENSIONS OFF
    )
    target_compile_options(sluice_coro_ext_select_empty_neg PRIVATE ${SLUICE_CXX_NOEXCEPT_COMPILE_OPTIONS})
    target_compile_definitions(sluice_coro_ext_select_empty_neg PRIVATE SLUICE_CXX_FORBID_HEAP_ALLOC=1)
    add_test(
        NAME test_v012_coro_select_empty_neg
        COMMAND "${CMAKE_COMMAND}"
                "-DBUILD_DIR=${CMAKE_BINARY_DIR}"
                "-DTARGET_NAME=sluice_coro_ext_select_empty_neg"
                "-DCONFIG=$<CONFIG>"
                "-DEXPECTED_SUBSTR=select requires at least one branch"
                -P "${PROJECT_SOURCE_DIR}/tests/scripts/run_neg_compile.cmake"
    )
    set_tests_properties(test_v012_coro_select_empty_neg PROPERTIES LABELS "mod_coro_ext" TIMEOUT 90)

    add_library(sluice_coro_ext_select_align_neg OBJECT EXCLUDE_FROM_ALL
        "${CMAKE_CURRENT_SOURCE_DIR}/tests/test_v012_coro_select_align_neg.cc"
    )
    target_link_libraries(sluice_coro_ext_select_align_neg PRIVATE Sluice::coro_ext)
    set_target_properties(sluice_coro_ext_select_align_neg PROPERTIES
        CXX_STANDARD 20
        CXX_STANDARD_REQUIRED ON
        CXX_EXTENSIONS OFF
    )
    target_compile_options(sluice_coro_ext_select_align_neg PRIVATE ${SLUICE_CXX_NOEXCEPT_COMPILE_OPTIONS})
    target_compile_definitions(sluice_coro_ext_select_align_neg PRIVATE SLUICE_CXX_FORBID_HEAP_ALLOC=1)
    add_test(
        NAME test_v012_coro_select_align_neg
        COMMAND "${CMAKE_COMMAND}"
                "-DBUILD_DIR=${CMAKE_BINARY_DIR}"
                "-DTARGET_NAME=sluice_coro_ext_select_align_neg"
                "-DCONFIG=$<CONFIG>"
                "-DEXPECTED_SUBSTR=SelectBranchTraits::state_type alignment exceeds kMaxFrameAlignment"
                -P "${PROJECT_SOURCE_DIR}/tests/scripts/run_neg_compile.cmake"
    )
    set_tests_properties(test_v012_coro_select_align_neg PROPERTIES LABELS "mod_coro_ext" TIMEOUT 90)

    # Formal BFS lifecycle checkers
    find_package(Python3 COMPONENTS Interpreter)
    if(Python3_FOUND)
        add_test(
            NAME test_v012_coro_select_lifecycle_formal
            COMMAND "${Python3_EXECUTABLE}"
                    "${CMAKE_CURRENT_SOURCE_DIR}/formal/check_coro_select_lifecycle.py"
                    --self-test
        )
        set_tests_properties(test_v012_coro_select_lifecycle_formal PROPERTIES
            LABELS "mod_coro_ext"
            TIMEOUT 60
        )

        add_test(
            NAME test_v012_coro_watch_batch_lifecycle_formal
            COMMAND "${Python3_EXECUTABLE}"
                    "${CMAKE_CURRENT_SOURCE_DIR}/formal/check_coro_watch_batch_lifecycle.py"
                    --self-test
        )
        set_tests_properties(test_v012_coro_watch_batch_lifecycle_formal PROPERTIES
            LABELS "mod_coro_ext"
            TIMEOUT 60
        )

        add_test(
            NAME test_v110_coro_scope_lifecycle_formal
            COMMAND "${Python3_EXECUTABLE}"
                    "${CMAKE_CURRENT_SOURCE_DIR}/formal/check_coro_scope_lifecycle.py"
                    --self-test
        )
        set_tests_properties(test_v110_coro_scope_lifecycle_formal PROPERTIES
            LABELS "mod_coro_ext"
            TIMEOUT 60
        )

        add_test(
            NAME test_v130_coro_combinators_formal
            COMMAND "${Python3_EXECUTABLE}"
                    "${CMAKE_CURRENT_SOURCE_DIR}/formal/check_coro_combinators.py"
                    --self-test
        )
        set_tests_properties(test_v130_coro_combinators_formal PROPERTIES
            LABELS "mod_coro_ext"
            TIMEOUT 60
        )

        add_test(
            NAME test_v140_coro_broadcast_formal
            COMMAND "${Python3_EXECUTABLE}"
                    "${CMAKE_CURRENT_SOURCE_DIR}/formal/check_coro_broadcast.py"
                    --self-test
        )
        set_tests_properties(test_v140_coro_broadcast_formal PROPERTIES
            LABELS "mod_coro_ext"
            TIMEOUT 60
        )
    endif()
endif()
