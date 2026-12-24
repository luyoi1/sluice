# Release checklist: replace SHA512 0 with the actual SHA-512 of the immutable
# GitHub release archive for tag v${VERSION} before publishing to vcpkg registry.
vcpkg_from_github(
    OUT_SOURCE_PATH SOURCE_PATH
    REPO luyoi1/sluice
    REF "v${VERSION}"
    SHA512 0
    HEAD_REF main
)

vcpkg_check_features(OUT_FEATURE_OPTIONS FEATURE_OPTIONS
    FEATURES
        asio      SLUICE_ENABLE_ASIO
        micro     SLUICE_BUILD_MODULE_MICRO
        net       SLUICE_BUILD_MODULE_NET
        telemetry SLUICE_BUILD_MODULE_TELEMETRY
        coro-ext  SLUICE_BUILD_MODULE_CORO_EXT
        control   SLUICE_BUILD_MODULE_CONTROL
)

vcpkg_cmake_configure(
    SOURCE_PATH "${SOURCE_PATH}"
    OPTIONS
        ${FEATURE_OPTIONS}
        -DSLUICE_BUILD_TESTS=OFF
        -DSLUICE_BUILD_EXAMPLES=OFF
        -DSLUICE_BUILD_BENCHMARKS=OFF
        -DSLUICE_BUILD_ASIO_TESTS=OFF
        -DSLUICE_BUILD_ASIO_MOCK_TESTS=OFF
        -DSLUICE_BUILD_PYTHON=OFF
        -DSLUICE_INSTALL=ON
)

vcpkg_cmake_install()

vcpkg_cmake_config_fixup(
    PACKAGE_NAME Sluice
    CONFIG_PATH lib/cmake/Sluice
)

vcpkg_fixup_pkgconfig()

file(REMOVE_RECURSE "${CURRENT_PACKAGES_DIR}/debug/include")
file(REMOVE_RECURSE "${CURRENT_PACKAGES_DIR}/debug/share")

vcpkg_install_copyright(FILE_LIST "${SOURCE_PATH}/LICENSE")
