# Domain CMake module: Standalone Asio integration & offline mock adapter tests.

if(SLUICE_BUILD_ASIO_TESTS)
    add_executable(test_asio_executor_smoke "${PROJECT_SOURCE_DIR}/tests/test_asio_executor_smoke.cc")
    target_link_libraries(test_asio_executor_smoke PRIVATE sluice ${_sluice_asio_link_target} Threads::Threads)
    set_target_properties(test_asio_executor_smoke PROPERTIES
        CXX_STANDARD 20
        CXX_STANDARD_REQUIRED ON
        CXX_EXTENSIONS OFF
    )
    target_compile_options(test_asio_executor_smoke PRIVATE ${SLUICE_TEST_COMPILE_OPTIONS})
    sluice_apply_coro_ubsan_workaround(test_asio_executor_smoke)
    add_test(NAME test_asio_executor_smoke COMMAND test_asio_executor_smoke)

    # test_asio_l2_contract relies on dynamic symbol interposition for 7 local
    # slc_* stubs while linking real slc_engine_* / slc_group_* / slc_err_str
    # from libsluice, so it requires SLUICE_BUILD_SHARED=ON.
    if(SLUICE_BUILD_SHARED)
        add_executable(test_asio_l2_contract "${PROJECT_SOURCE_DIR}/tests/test_asio_l2_contract.cc")
        target_link_libraries(test_asio_l2_contract PRIVATE sluice ${_sluice_asio_link_target} Threads::Threads)
        set_target_properties(test_asio_l2_contract PROPERTIES
            CXX_STANDARD 20
            CXX_STANDARD_REQUIRED ON
            CXX_EXTENSIONS OFF
            ENABLE_EXPORTS ON
        )
        target_compile_options(test_asio_l2_contract PRIVATE ${SLUICE_TEST_COMPILE_OPTIONS})
        sluice_apply_coro_ubsan_workaround(test_asio_l2_contract)
        if(WIN32)
            # Defines 7 local slc_* C API stubs while linking sluice for slc_engine_*;
            # suppress dllimport on Windows shared builds so MSVC /WX accepts local definitions.
            target_compile_definitions(test_asio_l2_contract PRIVATE SLUICE_STATIC=1 SLC_STATIC=1)
        endif()
        if(SLUICE_ENABLE_TEST_HOOKS)
            target_compile_definitions(test_asio_l2_contract PRIVATE SLUICE_ENABLE_TEST_HOOKS=1)
        endif()
        add_test(NAME test_asio_l2_contract COMMAND test_asio_l2_contract)

        add_executable(test_asio_l2_contract_cxx17 "${PROJECT_SOURCE_DIR}/tests/test_asio_l2_contract.cc")
        target_link_libraries(test_asio_l2_contract_cxx17 PRIVATE sluice ${_sluice_asio_link_target} Threads::Threads)
        set_target_properties(test_asio_l2_contract_cxx17 PROPERTIES
            CXX_STANDARD 17
            CXX_STANDARD_REQUIRED ON
            CXX_EXTENSIONS OFF
            ENABLE_EXPORTS ON
        )
        target_compile_options(test_asio_l2_contract_cxx17 PRIVATE ${SLUICE_TEST_COMPILE_OPTIONS})
        if(WIN32)
            target_compile_definitions(test_asio_l2_contract_cxx17 PRIVATE SLUICE_STATIC=1 SLC_STATIC=1)
        endif()
        if(SLUICE_ENABLE_TEST_HOOKS)
            target_compile_definitions(test_asio_l2_contract_cxx17 PRIVATE SLUICE_ENABLE_TEST_HOOKS=1)
        endif()
        add_test(NAME test_asio_l2_contract_cxx17 COMMAND test_asio_l2_contract_cxx17)
    endif()

    add_executable(test_asio_real_l0 "${PROJECT_SOURCE_DIR}/tests/test_asio_real_l0.cc")
    target_link_libraries(test_asio_real_l0 PRIVATE sluice ${_sluice_asio_link_target} Threads::Threads)
    set_target_properties(test_asio_real_l0 PROPERTIES
        CXX_STANDARD 20
        CXX_STANDARD_REQUIRED ON
        CXX_EXTENSIONS OFF
    )
    target_compile_options(test_asio_real_l0 PRIVATE ${SLUICE_TEST_COMPILE_OPTIONS})
    sluice_apply_coro_ubsan_workaround(test_asio_real_l0)
    add_test(NAME test_asio_real_l0 COMMAND test_asio_real_l0)

    add_executable(test_asio_chaos "${PROJECT_SOURCE_DIR}/tests/test_asio_chaos.cc")
    target_link_libraries(test_asio_chaos PRIVATE sluice ${_sluice_asio_link_target} Threads::Threads)
    set_target_properties(test_asio_chaos PROPERTIES
        CXX_STANDARD 20
        CXX_STANDARD_REQUIRED ON
        CXX_EXTENSIONS OFF
    )
    target_compile_options(test_asio_chaos PRIVATE ${SLUICE_TEST_COMPILE_OPTIONS})
    sluice_apply_coro_ubsan_workaround(test_asio_chaos)
    add_test(NAME test_asio_chaos COMMAND test_asio_chaos)

    add_executable(test_v05_asio_upgrade_cxx20
        "${PROJECT_SOURCE_DIR}/tests/test_v05_asio_upgrade.cc"
        "${PROJECT_SOURCE_DIR}/tests/test_v02_alloc_interpose.cc"
    )
    target_link_libraries(test_v05_asio_upgrade_cxx20 PRIVATE sluice ${_sluice_asio_link_target} Threads::Threads ${CMAKE_DL_LIBS})
    set_target_properties(test_v05_asio_upgrade_cxx20 PROPERTIES
        CXX_STANDARD 20
        CXX_STANDARD_REQUIRED ON
        CXX_EXTENSIONS OFF
        ENABLE_EXPORTS ON
    )
    target_compile_options(test_v05_asio_upgrade_cxx20 PRIVATE ${SLUICE_TEST_COMPILE_OPTIONS})
    sluice_apply_coro_ubsan_workaround(test_v05_asio_upgrade_cxx20)
    if(SLUICE_ENABLE_TEST_HOOKS)
        target_compile_definitions(test_v05_asio_upgrade_cxx20 PRIVATE SLUICE_ENABLE_TEST_HOOKS=1)
    endif()
    add_test(NAME test_v05_asio_upgrade_cxx20 COMMAND test_v05_asio_upgrade_cxx20)

    add_executable(test_v05_asio_upgrade_cxx17
        "${PROJECT_SOURCE_DIR}/tests/test_v05_asio_upgrade.cc"
        "${PROJECT_SOURCE_DIR}/tests/test_v02_alloc_interpose.cc"
    )
    target_link_libraries(test_v05_asio_upgrade_cxx17 PRIVATE sluice ${_sluice_asio_link_target} Threads::Threads ${CMAKE_DL_LIBS})
    set_target_properties(test_v05_asio_upgrade_cxx17 PROPERTIES
        CXX_STANDARD 17
        CXX_STANDARD_REQUIRED ON
        CXX_EXTENSIONS OFF
        ENABLE_EXPORTS ON
    )
    target_compile_options(test_v05_asio_upgrade_cxx17 PRIVATE ${SLUICE_TEST_COMPILE_OPTIONS})
    if(SLUICE_ENABLE_TEST_HOOKS)
        target_compile_definitions(test_v05_asio_upgrade_cxx17 PRIVATE SLUICE_ENABLE_TEST_HOOKS=1)
    endif()
    add_test(NAME test_v05_asio_upgrade_cxx17 COMMAND test_v05_asio_upgrade_cxx17)

    add_executable(test_v05_asio_cq_bridge_chaos "${PROJECT_SOURCE_DIR}/tests/test_v05_asio_cq_bridge_chaos.cc")
    target_link_libraries(test_v05_asio_cq_bridge_chaos PRIVATE sluice ${_sluice_asio_link_target} Threads::Threads)
    set_target_properties(test_v05_asio_cq_bridge_chaos PROPERTIES
        CXX_STANDARD 20
        CXX_STANDARD_REQUIRED ON
        CXX_EXTENSIONS OFF
    )
    target_compile_options(test_v05_asio_cq_bridge_chaos PRIVATE ${SLUICE_TEST_COMPILE_OPTIONS})
    sluice_apply_coro_ubsan_workaround(test_v05_asio_cq_bridge_chaos)
    if(SLUICE_ENABLE_TEST_HOOKS)
        target_compile_definitions(test_v05_asio_cq_bridge_chaos PRIVATE SLUICE_ENABLE_TEST_HOOKS=1)
    endif()
    add_test(NAME test_v05_asio_cq_bridge_chaos COMMAND test_v05_asio_cq_bridge_chaos)

    add_executable(test_v05_asio_nortti "${PROJECT_SOURCE_DIR}/tests/test_v05_asio_nortti.cc")
    target_link_libraries(test_v05_asio_nortti PRIVATE sluice ${_sluice_asio_link_target} Threads::Threads)
    set_target_properties(test_v05_asio_nortti PROPERTIES
        CXX_STANDARD 20
        CXX_STANDARD_REQUIRED ON
        CXX_EXTENSIONS OFF
    )
    if(MSVC)
        target_compile_options(test_v05_asio_nortti PRIVATE ${SLUICE_TEST_COMPILE_OPTIONS} /GR-)
    else()
        target_compile_options(test_v05_asio_nortti PRIVATE ${SLUICE_TEST_COMPILE_OPTIONS} -fno-rtti)
    endif()
    sluice_apply_coro_ubsan_workaround(test_v05_asio_nortti)
    add_test(NAME test_v05_asio_nortti COMMAND test_v05_asio_nortti)
endif()

if(SLUICE_BUILD_ASIO_MOCK_TESTS)
    add_library(sluice_asio_mock INTERFACE)
    target_include_directories(sluice_asio_mock INTERFACE "${PROJECT_SOURCE_DIR}/tests/asio_mock/include")
    target_compile_definitions(sluice_asio_mock INTERFACE
        ASIO_STANDALONE=1
        SLUICE_ASIO_DISABLE_LEGACY_DEFERRED_ADAPTER=1
    )
    target_link_libraries(sluice_asio_mock INTERFACE sluice Threads::Threads)

    add_executable(test_v05_asio_upgrade_mock_cxx20
        "${PROJECT_SOURCE_DIR}/tests/test_v05_asio_upgrade.cc"
        "${PROJECT_SOURCE_DIR}/tests/test_v02_alloc_interpose.cc"
    )
    target_link_libraries(test_v05_asio_upgrade_mock_cxx20 PRIVATE sluice_asio_mock ${CMAKE_DL_LIBS})
    set_target_properties(test_v05_asio_upgrade_mock_cxx20 PROPERTIES
        CXX_STANDARD 20
        CXX_STANDARD_REQUIRED ON
        CXX_EXTENSIONS OFF
        ENABLE_EXPORTS ON
    )
    target_compile_options(test_v05_asio_upgrade_mock_cxx20 PRIVATE ${SLUICE_TEST_COMPILE_OPTIONS})
    sluice_apply_coro_ubsan_workaround(test_v05_asio_upgrade_mock_cxx20)
    if(SLUICE_ENABLE_TEST_HOOKS)
        target_compile_definitions(test_v05_asio_upgrade_mock_cxx20 PRIVATE SLUICE_ENABLE_TEST_HOOKS=1)
    endif()
    add_test(NAME test_v05_asio_upgrade_mock_cxx20 COMMAND test_v05_asio_upgrade_mock_cxx20)

    add_executable(test_v05_asio_upgrade_mock_cxx17
        "${PROJECT_SOURCE_DIR}/tests/test_v05_asio_upgrade.cc"
        "${PROJECT_SOURCE_DIR}/tests/test_v02_alloc_interpose.cc"
    )
    target_link_libraries(test_v05_asio_upgrade_mock_cxx17 PRIVATE sluice_asio_mock ${CMAKE_DL_LIBS})
    set_target_properties(test_v05_asio_upgrade_mock_cxx17 PROPERTIES
        CXX_STANDARD 17
        CXX_STANDARD_REQUIRED ON
        CXX_EXTENSIONS OFF
        ENABLE_EXPORTS ON
    )
    target_compile_options(test_v05_asio_upgrade_mock_cxx17 PRIVATE ${SLUICE_TEST_COMPILE_OPTIONS})
    if(SLUICE_ENABLE_TEST_HOOKS)
        target_compile_definitions(test_v05_asio_upgrade_mock_cxx17 PRIVATE SLUICE_ENABLE_TEST_HOOKS=1)
    endif()
    add_test(NAME test_v05_asio_upgrade_mock_cxx17 COMMAND test_v05_asio_upgrade_mock_cxx17)

    add_executable(test_v05_asio_cq_bridge_chaos_mock "${PROJECT_SOURCE_DIR}/tests/test_v05_asio_cq_bridge_chaos.cc")
    target_link_libraries(test_v05_asio_cq_bridge_chaos_mock PRIVATE sluice_asio_mock)
    set_target_properties(test_v05_asio_cq_bridge_chaos_mock PROPERTIES
        CXX_STANDARD 20
        CXX_STANDARD_REQUIRED ON
        CXX_EXTENSIONS OFF
    )
    target_compile_options(test_v05_asio_cq_bridge_chaos_mock PRIVATE ${SLUICE_TEST_COMPILE_OPTIONS})
    sluice_apply_coro_ubsan_workaround(test_v05_asio_cq_bridge_chaos_mock)
    if(SLUICE_ENABLE_TEST_HOOKS)
        target_compile_definitions(test_v05_asio_cq_bridge_chaos_mock PRIVATE SLUICE_ENABLE_TEST_HOOKS=1)
    endif()
    add_test(NAME test_v05_asio_cq_bridge_chaos_mock COMMAND test_v05_asio_cq_bridge_chaos_mock)

    add_executable(test_v05_asio_nortti_mock "${PROJECT_SOURCE_DIR}/tests/test_v05_asio_nortti.cc")
    target_link_libraries(test_v05_asio_nortti_mock PRIVATE sluice_asio_mock)
    set_target_properties(test_v05_asio_nortti_mock PROPERTIES
        CXX_STANDARD 20
        CXX_STANDARD_REQUIRED ON
        CXX_EXTENSIONS OFF
    )
    if(MSVC)
        target_compile_options(test_v05_asio_nortti_mock PRIVATE ${SLUICE_TEST_COMPILE_OPTIONS} /GR-)
    else()
        target_compile_options(test_v05_asio_nortti_mock PRIVATE ${SLUICE_TEST_COMPILE_OPTIONS} -fno-rtti)
    endif()
    sluice_apply_coro_ubsan_workaround(test_v05_asio_nortti_mock)
    add_test(NAME test_v05_asio_nortti_mock COMMAND test_v05_asio_nortti_mock)

    # v0.8.0 M3: Asio SLUICE_1.5 parity wrappers & basic_manual_pull_committer
    add_executable(test_v08_m3_asio_v15_mock_cxx17 "${PROJECT_SOURCE_DIR}/tests/test_v08_m3_asio_v15_mock.cc")
    target_link_libraries(test_v08_m3_asio_v15_mock_cxx17 PRIVATE sluice_asio_mock)
    set_target_properties(test_v08_m3_asio_v15_mock_cxx17 PROPERTIES
        CXX_STANDARD 17
        CXX_STANDARD_REQUIRED ON
        CXX_EXTENSIONS OFF
    )
    target_compile_options(test_v08_m3_asio_v15_mock_cxx17 PRIVATE ${SLUICE_TEST_COMPILE_OPTIONS})
    add_test(NAME test_v08_m3_asio_v15_mock_cxx17 COMMAND test_v08_m3_asio_v15_mock_cxx17)

    add_executable(test_v08_m3_asio_v15_mock_cxx20 "${PROJECT_SOURCE_DIR}/tests/test_v08_m3_asio_v15_mock.cc")
    target_link_libraries(test_v08_m3_asio_v15_mock_cxx20 PRIVATE sluice_asio_mock)
    set_target_properties(test_v08_m3_asio_v15_mock_cxx20 PROPERTIES
        CXX_STANDARD 20
        CXX_STANDARD_REQUIRED ON
        CXX_EXTENSIONS OFF
    )
    target_compile_options(test_v08_m3_asio_v15_mock_cxx20 PRIVATE ${SLUICE_TEST_COMPILE_OPTIONS})
    sluice_apply_coro_ubsan_workaround(test_v08_m3_asio_v15_mock_cxx20)
    add_test(NAME test_v08_m3_asio_v15_mock_cxx20 COMMAND test_v08_m3_asio_v15_mock_cxx20)

    add_executable(test_v08_m3_asio_v15_mock_nortti "${PROJECT_SOURCE_DIR}/tests/test_v08_m3_asio_v15_mock.cc")
    target_link_libraries(test_v08_m3_asio_v15_mock_nortti PRIVATE sluice_asio_mock)
    set_target_properties(test_v08_m3_asio_v15_mock_nortti PROPERTIES
        CXX_STANDARD 20
        CXX_STANDARD_REQUIRED ON
        CXX_EXTENSIONS OFF
    )
    if(MSVC)
        target_compile_options(test_v08_m3_asio_v15_mock_nortti PRIVATE ${SLUICE_TEST_COMPILE_OPTIONS} /GR-)
    else()
        target_compile_options(test_v08_m3_asio_v15_mock_nortti PRIVATE ${SLUICE_TEST_COMPILE_OPTIONS} -fno-rtti)
    endif()
    sluice_apply_coro_ubsan_workaround(test_v08_m3_asio_v15_mock_nortti)
    add_test(NAME test_v08_m3_asio_v15_mock_nortti COMMAND test_v08_m3_asio_v15_mock_nortti)

    # v0.10.0: Asio SLUICE_1.6/1.7 zero-ABI free-function wrappers
    add_executable(test_v010_asio_v17_mock_cxx17 "${PROJECT_SOURCE_DIR}/tests/test_v010_asio_v17_mock.cc")
    target_link_libraries(test_v010_asio_v17_mock_cxx17 PRIVATE sluice_asio_mock)
    set_target_properties(test_v010_asio_v17_mock_cxx17 PROPERTIES
        CXX_STANDARD 17
        CXX_STANDARD_REQUIRED ON
        CXX_EXTENSIONS OFF
    )
    target_compile_options(test_v010_asio_v17_mock_cxx17 PRIVATE ${SLUICE_TEST_COMPILE_OPTIONS})
    add_test(NAME test_v010_asio_v17_mock_cxx17 COMMAND test_v010_asio_v17_mock_cxx17)

    add_executable(test_v010_asio_v17_mock_cxx20 "${PROJECT_SOURCE_DIR}/tests/test_v010_asio_v17_mock.cc")
    target_link_libraries(test_v010_asio_v17_mock_cxx20 PRIVATE sluice_asio_mock)
    set_target_properties(test_v010_asio_v17_mock_cxx20 PROPERTIES
        CXX_STANDARD 20
        CXX_STANDARD_REQUIRED ON
        CXX_EXTENSIONS OFF
    )
    target_compile_options(test_v010_asio_v17_mock_cxx20 PRIVATE ${SLUICE_TEST_COMPILE_OPTIONS})
    sluice_apply_coro_ubsan_workaround(test_v010_asio_v17_mock_cxx20)
    add_test(NAME test_v010_asio_v17_mock_cxx20 COMMAND test_v010_asio_v17_mock_cxx20)

    if(SLUICE_BUILD_SHARED)
        add_executable(test_asio_l2_contract_mock_cxx20 "${PROJECT_SOURCE_DIR}/tests/test_asio_l2_contract.cc")
        target_link_libraries(test_asio_l2_contract_mock_cxx20 PRIVATE sluice_asio_mock)
        set_target_properties(test_asio_l2_contract_mock_cxx20 PROPERTIES
            CXX_STANDARD 20
            CXX_STANDARD_REQUIRED ON
            CXX_EXTENSIONS OFF
            ENABLE_EXPORTS ON
        )
        target_compile_options(test_asio_l2_contract_mock_cxx20 PRIVATE ${SLUICE_TEST_COMPILE_OPTIONS})
        sluice_apply_coro_ubsan_workaround(test_asio_l2_contract_mock_cxx20)
        if(WIN32)
            target_compile_definitions(test_asio_l2_contract_mock_cxx20 PRIVATE SLUICE_STATIC=1 SLC_STATIC=1)
        endif()
        if(SLUICE_ENABLE_TEST_HOOKS)
            target_compile_definitions(test_asio_l2_contract_mock_cxx20 PRIVATE SLUICE_ENABLE_TEST_HOOKS=1)
        endif()
        add_test(NAME test_asio_l2_contract_mock_cxx20 COMMAND test_asio_l2_contract_mock_cxx20)

        add_executable(test_asio_l2_contract_mock_cxx17 "${PROJECT_SOURCE_DIR}/tests/test_asio_l2_contract.cc")
        target_link_libraries(test_asio_l2_contract_mock_cxx17 PRIVATE sluice_asio_mock)
        set_target_properties(test_asio_l2_contract_mock_cxx17 PROPERTIES
            CXX_STANDARD 17
            CXX_STANDARD_REQUIRED ON
            CXX_EXTENSIONS OFF
            ENABLE_EXPORTS ON
        )
        target_compile_options(test_asio_l2_contract_mock_cxx17 PRIVATE ${SLUICE_TEST_COMPILE_OPTIONS})
        if(WIN32)
            target_compile_definitions(test_asio_l2_contract_mock_cxx17 PRIVATE SLUICE_STATIC=1 SLC_STATIC=1)
        endif()
        if(SLUICE_ENABLE_TEST_HOOKS)
            target_compile_definitions(test_asio_l2_contract_mock_cxx17 PRIVATE SLUICE_ENABLE_TEST_HOOKS=1)
        endif()
        add_test(NAME test_asio_l2_contract_mock_cxx17 COMMAND test_asio_l2_contract_mock_cxx17)
    endif()
endif()
