# Included from root CMakeLists.txt so executables remain in ${PROJECT_BINARY_DIR}
# (preserving Ninja Multi-Config <Config>/<exe> and CI paths).

include("${PROJECT_SOURCE_DIR}/tests/cmake/abi_c99.cmake")
include("${PROJECT_SOURCE_DIR}/tests/cmake/core_runtime.cmake")
include("${PROJECT_SOURCE_DIR}/tests/cmake/cxx_headers.cmake")
include("${PROJECT_SOURCE_DIR}/tests/cmake/cxx_coro.cmake")
include("${PROJECT_SOURCE_DIR}/tests/cmake/execution.cmake")
include("${PROJECT_SOURCE_DIR}/tests/cmake/asio.cmake")
include("${PROJECT_SOURCE_DIR}/tests/cmake/fuzz.cmake")
include("${PROJECT_SOURCE_DIR}/tests/cmake/usdt.cmake")
