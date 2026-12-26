# Pending v1.7.0 tag: replace SHA512 with the immutable v1.7.0 GitHub release archive hash when cutting tag v1.7.0 (currently holds the v1.6.0 archive hash).
# Update whenever vcpkg.json version is bumped for a new tagged release.
vcpkg_from_github(
    OUT_SOURCE_PATH SOURCE_PATH
    REPO luyoi1/sluice
    REF "v${VERSION}"
    SHA512 806a85b3faad500af343adddb3a1b66e0fab9b345a09ce8720c8b298638d4f612338c0e9dc1767f7975ed821cdb826248f566699f6e3edbb357274ed2cbc670b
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
        ipc       SLUICE_BUILD_MODULE_IPC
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
