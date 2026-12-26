# Pending v1.5.0 tag: replace SHA512 with the immutable v1.5.0 GitHub release archive hash when cutting tag v1.5.0 (currently holds the v1.4.0 archive hash).
# Update whenever vcpkg.json version is bumped for a new tagged release.
vcpkg_from_github(
    OUT_SOURCE_PATH SOURCE_PATH
    REPO luyoi1/sluice
    REF "v${VERSION}"
    SHA512 ebb9d14feeea412e00b3e9b82e4de510cb02d9e8116a77b70c747845fcb4241d4721a6ed613a20c81f1025bd73e89327b6343a6bc9fe6e4bacfed232eafb8513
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
