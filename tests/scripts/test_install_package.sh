#!/usr/bin/env bash
set -euo pipefail

# Packaging verification script:
# 1. Configures, builds, and installs Sluice to a temporary prefix (both Shared and Static),
#    then relocates via `cmake --install --prefix` with custom CMAKE_INSTALL_INCLUDEDIR.
# 2. Configures, builds, and runs tests/packaging/consumer_test and pure-C consumer_c_only
#    via find_package(Sluice CONFIG REQUIRED), including @rpath execution without DYLD_LIBRARY_PATH.
# 3. Verifies installed sluice.pc (including relocatable prefix via ${pcfiledir}), compiles/runs
#    C99 (`cc` final link) + C++17 (-fno-exceptions -fno-rtti) consumers via pkg-config.
# NOTE: Never uses rm -rf; cleanup relies strictly on Python shutil.rmtree.

SCRIPT_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
SRC_DIR="$(cd "$SCRIPT_DIR/../.." && pwd)"
CONSUMER_DIR="$SRC_DIR/tests/packaging/consumer_test"
C_ONLY_DIR="$SRC_DIR/tests/packaging/consumer_c_only"
NO_ASIO_PROBE_DIR="$SRC_DIR/tests/packaging/consumer_no_asio_probe"
ASIO_INC_ONLY_DIR="$SRC_DIR/tests/packaging/consumer_asio_include_only"
FETCHCONTENT_SMOKE_DIR="$SRC_DIR/tests/packaging/fetchcontent_smoke"

ENABLE_ASIO="${SLUICE_TEST_INSTALL_ASIO:-OFF}"
EXTRA_PREFIX_PATH="${CMAKE_PREFIX_PATH:-}"
ASIO_PREFIX_DIR=""
ASIO_INCLUDE_DIR=""
MODULES_CSV="${SLUICE_TEST_INSTALL_MODULES:-}"
RUN_FETCHCONTENT="OFF"
RUN_CXX_MODULES="OFF"

while [[ $# -gt 0 ]]; do
  case "$1" in
    --with-asio)
      ENABLE_ASIO="ON"
      shift
      ;;
    --asio-prefix)
      ENABLE_ASIO="ON"
      ASIO_PREFIX_DIR="$2"
      EXTRA_PREFIX_PATH="${2}${EXTRA_PREFIX_PATH:+;$EXTRA_PREFIX_PATH}"
      if [[ -z "$ASIO_INCLUDE_DIR" && -d "$2/include" ]]; then
        ASIO_INCLUDE_DIR="$2/include"
      fi
      shift 2
      ;;
    --asio-include)
      ASIO_INCLUDE_DIR="$2"
      shift 2
      ;;
    --with-modules)
      MODULES_CSV="$2"
      shift 2
      ;;
    --with-fetchcontent)
      RUN_FETCHCONTENT="ON"
      shift
      ;;
    --with-cxx-modules)
      RUN_CXX_MODULES="ON"
      shift
      ;;
    *)
      echo "Unknown option: $1" >&2
      exit 2
      ;;
  esac
done

KNOWN_MODULES="telemetry micro net coro_ext control ipc"

mod_upper() {
  printf '%s' "$1" | tr '[:lower:]-' '[:upper:]_'
}

mod_pc_name() {
  printf '%s' "$1" | tr '_' '-'
}

csv_contains_mod() {
  local csv="$1"
  local needle="$2"
  [[ -z "$csv" ]] && return 1
  local IFS=','
  local item
  for item in $csv; do
    item="${item//-/_}"
    if [[ "$item" == "$needle" ]]; then
      return 0
    fi
  done
  return 1
}

WORK_DIR="$(mktemp -d)"
cleanup_dir() {
  local d="$1"
  if [[ -n "$d" && -d "$d" ]]; then
    python3 -c 'import shutil, sys; shutil.rmtree(sys.argv[1], ignore_errors=True)' "$d"
  fi
}
trap 'cleanup_dir "$WORK_DIR"' EXIT

JOBS="$(nproc 2>/dev/null || sysctl -n hw.ncpu 2>/dev/null || echo 4)"
PROJECT_VER="$(sed -n 's/^project(sluice VERSION \([0-9][0-9.]*\).*/\1/p' "$SRC_DIR/CMakeLists.txt" | head -n1)"
if [[ -z "$PROJECT_VER" ]]; then
  echo "Failed to parse project version from $SRC_DIR/CMakeLists.txt" >&2
  exit 1
fi

run_pkg_config_check() {
  local mode="$1"
  local shared_flag="$2"
  local prefix_dir="$3"
  local expected_incdir="$4"
  local pc_dir=""

  if [[ -f "$prefix_dir/lib/pkgconfig/sluice.pc" ]]; then
    pc_dir="$prefix_dir/lib/pkgconfig"
  elif [[ -f "$prefix_dir/lib64/pkgconfig/sluice.pc" ]]; then
    pc_dir="$prefix_dir/lib64/pkgconfig"
  else
    echo "Installed sluice.pc not found under $prefix_dir/{lib,lib64}/pkgconfig" >&2
    return 1
  fi

  if ! command -v pkg-config >/dev/null 2>&1; then
    echo "SKIP: pkg-config binary not installed (verified sluice.pc exists at $pc_dir/sluice.pc)"
    return 0
  fi

  local pc_ver pc_prefix pc_inc pc_prefix_canon pc_inc_canon exp_prefix_canon exp_inc_canon
  pc_ver="$(PKG_CONFIG_PATH="$pc_dir" pkg-config --modversion sluice)"
  if [[ "$pc_ver" != "$PROJECT_VER" ]]; then
    echo "pkg-config --modversion mismatch: expected '$PROJECT_VER', got '$pc_ver'" >&2
    return 1
  fi
  pc_prefix="$(PKG_CONFIG_PATH="$pc_dir" pkg-config --variable=prefix sluice)"
  pc_prefix_canon="$(cd "$pc_prefix" && pwd -P)"
  exp_prefix_canon="$(cd "$prefix_dir" && pwd -P)"
  if [[ "$pc_prefix_canon" != "$exp_prefix_canon" ]]; then
    echo "pkg-config relocatable prefix mismatch: expected '$exp_prefix_canon', got '$pc_prefix_canon' (raw='$pc_prefix')" >&2
    return 1
  fi
  pc_inc="$(PKG_CONFIG_PATH="$pc_dir" pkg-config --variable=includedir sluice)"
  pc_inc_canon="$(cd "$pc_inc" && pwd -P)"
  exp_inc_canon="$(cd "$expected_incdir" && pwd -P)"
  if [[ "$pc_inc_canon" != "$exp_inc_canon" ]]; then
    echo "pkg-config includedir mismatch: expected '$exp_inc_canon', got '$pc_inc_canon' (raw='$pc_inc')" >&2
    return 1
  fi

  local cc_bin="${CC:-cc}"
  local cxx_bin="${CXX:-c++}"
  local lib_path="$prefix_dir/lib:$prefix_dir/lib64"
  local pc_out="$WORK_DIR/pc_${mode}"
  mkdir -p "$pc_out"

  local pc_cflags pc_libs
  pc_cflags="$(PKG_CONFIG_PATH="$pc_dir" pkg-config --cflags sluice)"
  pc_libs="$(PKG_CONFIG_PATH="$pc_dir" pkg-config --libs sluice)"

  # 1. Pure C99 consumer final-linked with cc via pkg-config
  "$cc_bin" -std=c99 -Wall -Wextra -Wpedantic -Werror \
    $pc_cflags "$CONSUMER_DIR/consumer_c99.c" $pc_libs -o "$pc_out/pc_c99"
  # 2. First-class C++17 (-fno-exceptions -fno-rtti) consumer via pkg-config
  "$cxx_bin" -std=c++17 -Wall -Wextra -Wpedantic -Werror -fno-exceptions -fno-rtti \
    -DSLUICE_CXX_FORBID_HEAP_ALLOC=1 \
    $pc_cflags "$CONSUMER_DIR/consumer_cxx_v2.cc" $pc_libs -o "$pc_out/pc_cxx17"
  # 3. First-class C++20 coroutine (-fno-exceptions -fno-rtti) consumer via pkg-config
  "$cxx_bin" -std=c++20 -Wall -Wextra -Wpedantic -Werror -fno-exceptions -fno-rtti \
    -DSLUICE_CXX_FORBID_HEAP_ALLOC=1 \
    $pc_cflags "$CONSUMER_DIR/consumer_cxx20_coro.cc" $pc_libs -o "$pc_out/pc_cxx20_coro"

  if [[ "$shared_flag" == "ON" ]]; then
    LD_LIBRARY_PATH="$lib_path${LD_LIBRARY_PATH:+:$LD_LIBRARY_PATH}" \
    DYLD_LIBRARY_PATH="$lib_path${DYLD_LIBRARY_PATH:+:$DYLD_LIBRARY_PATH}" \
      "$pc_out/pc_c99"
    LD_LIBRARY_PATH="$lib_path${LD_LIBRARY_PATH:+:$LD_LIBRARY_PATH}" \
    DYLD_LIBRARY_PATH="$lib_path${DYLD_LIBRARY_PATH:+:$DYLD_LIBRARY_PATH}" \
      "$pc_out/pc_cxx17"
    LD_LIBRARY_PATH="$lib_path${LD_LIBRARY_PATH:+:$LD_LIBRARY_PATH}" \
    DYLD_LIBRARY_PATH="$lib_path${DYLD_LIBRARY_PATH:+:$DYLD_LIBRARY_PATH}" \
      "$pc_out/pc_cxx20_coro"

    if [[ "$(uname -s)" == "Darwin" ]]; then
      "$cc_bin" -std=c99 -Wall -Wextra -Wpedantic -Werror \
        $pc_cflags "$CONSUMER_DIR/consumer_c99.c" $pc_libs \
        -Wl,-rpath,"$prefix_dir/lib" -o "$pc_out/pc_c99_rpath"
      env -u DYLD_LIBRARY_PATH -u LD_LIBRARY_PATH "$pc_out/pc_c99_rpath"
    fi
  else
    "$pc_out/pc_c99"
    "$pc_out/pc_cxx17"
    "$pc_out/pc_cxx20_coro"

    # Static mode must also pass with --static and must not depend on a shared libsluice
    local pc_static_libs
    pc_static_libs="$(PKG_CONFIG_PATH="$pc_dir" pkg-config --static --libs sluice)"
    "$cc_bin" -std=c99 -Wall -Wextra -Wpedantic -Werror \
      $pc_cflags "$CONSUMER_DIR/consumer_c99.c" $pc_static_libs -o "$pc_out/pc_c99_static"
    "$cxx_bin" -std=c++17 -Wall -Wextra -Wpedantic -Werror -fno-exceptions -fno-rtti \
      -DSLUICE_CXX_FORBID_HEAP_ALLOC=1 \
      $pc_cflags "$CONSUMER_DIR/consumer_cxx_v2.cc" $pc_static_libs -o "$pc_out/pc_cxx17_static"
    "$pc_out/pc_c99_static"
    "$pc_out/pc_cxx17_static"

    if [[ "$(uname -s)" == "Darwin" ]]; then
      if otool -L "$pc_out/pc_cxx17" | grep -q 'libsluice'; then
        echo "Static pkg-config binary unexpectedly depends on libsluice dylib" >&2
        return 1
      fi
    elif command -v ldd >/dev/null 2>&1; then
      if ldd "$pc_out/pc_cxx17" | grep -q 'libsluice'; then
        echo "Static pkg-config binary unexpectedly depends on libsluice.so" >&2
        return 1
      fi
    fi
  fi
  echo "pkg-config consumer checks passed (mode=$mode, version=$pc_ver, prefix=$pc_prefix)"
}

verify_consumers_against_prefix() {
  local tag="$1"
  local shared_flag="$2"
  local prefix_dir="$3"
  local expected_incdir="$4"
  local cons_bld="$WORK_DIR/${tag}_consumer_build"
  local c_only_bld="$WORK_DIR/${tag}_c_only_build"

  local prefix_arg="$prefix_dir"
  if [[ -n "$EXTRA_PREFIX_PATH" ]]; then
    prefix_arg="$prefix_dir;$EXTRA_PREFIX_PATH"
  fi

  local rpath_arg="$prefix_dir/lib;$prefix_dir/lib64"
  cmake -S "$CONSUMER_DIR" -B "$cons_bld" \
    -DCMAKE_BUILD_TYPE=Release \
    -DCMAKE_PREFIX_PATH="$prefix_arg" \
    -DCMAKE_BUILD_RPATH="$rpath_arg" \
    -DENABLE_ASIO="$ENABLE_ASIO"
  cmake --build "$cons_bld" -j"$JOBS"

  # Pure LANGUAGES C consumer project (final link with C toolchain)
  cmake -S "$C_ONLY_DIR" -B "$c_only_bld" \
    -DCMAKE_BUILD_TYPE=Release \
    -DCMAKE_PREFIX_PATH="$prefix_dir" \
    -DCMAKE_BUILD_RPATH="$rpath_arg"
  cmake --build "$c_only_bld" -j"$JOBS"

  local lib_path="$prefix_dir/lib:$prefix_dir/lib64"
  for bin_name in consumer_c99 consumer_cxx17 consumer_target_c consumer_target_cxx17 consumer_target_cxx20 consumer_target_cxx_exceptions consumer_cxx20_coro consumer_cxx20_coro_exceptions; do
    LD_LIBRARY_PATH="$lib_path${LD_LIBRARY_PATH:+:$LD_LIBRARY_PATH}" \
    DYLD_LIBRARY_PATH="$lib_path${DYLD_LIBRARY_PATH:+:$DYLD_LIBRARY_PATH}" \
      "$cons_bld/$bin_name"
  done
  LD_LIBRARY_PATH="$lib_path${LD_LIBRARY_PATH:+:$LD_LIBRARY_PATH}" \
  DYLD_LIBRARY_PATH="$lib_path${DYLD_LIBRARY_PATH:+:$DYLD_LIBRARY_PATH}" \
    "$c_only_bld/consumer_c_only"

  # Verify @rpath works on macOS with DYLD_LIBRARY_PATH explicitly cleared
  if [[ "$shared_flag" == "ON" ]] && [[ "$(uname -s)" == "Darwin" ]]; then
    env -u DYLD_LIBRARY_PATH -u LD_LIBRARY_PATH "$cons_bld/consumer_target_cxx17"
    env -u DYLD_LIBRARY_PATH -u LD_LIBRARY_PATH "$cons_bld/consumer_target_cxx_exceptions"
    env -u DYLD_LIBRARY_PATH -u LD_LIBRARY_PATH "$cons_bld/consumer_cxx20_coro"
    env -u DYLD_LIBRARY_PATH -u LD_LIBRARY_PATH "$cons_bld/consumer_cxx20_coro_exceptions"
    env -u DYLD_LIBRARY_PATH -u LD_LIBRARY_PATH "$c_only_bld/consumer_c_only"
  fi

  if [[ "$ENABLE_ASIO" == "ON" ]]; then
    for bin_name in consumer_asio consumer_target_asio; do
      LD_LIBRARY_PATH="$lib_path${LD_LIBRARY_PATH:+:$LD_LIBRARY_PATH}" \
      DYLD_LIBRARY_PATH="$lib_path${DYLD_LIBRARY_PATH:+:$DYLD_LIBRARY_PATH}" \
        "$cons_bld/$bin_name"
    done
  fi

  # Isolated pure C / CXX consumer MUST NOT probe poisoned asio-config.cmake
  local poison_dir="$WORK_DIR/${tag}_poison_asio"
  mkdir -p "$poison_dir"
  cat > "$poison_dir/asio-config.cmake" <<'EOF'
message(FATAL_ERROR "POISON: include-only must not probe asio-config.cmake!")
EOF
  local no_probe_bld="$WORK_DIR/${tag}_no_asio_probe_build"
  cmake -S "$NO_ASIO_PROBE_DIR" -B "$no_probe_bld" \
    -DCMAKE_BUILD_TYPE=Release \
    -DCMAKE_PREFIX_PATH="$prefix_dir;$poison_dir" \
    -Dasio_DIR="$poison_dir" \
    -DCMAKE_BUILD_RPATH="$rpath_arg"
  cmake --build "$no_probe_bld" -j"$JOBS"
  LD_LIBRARY_PATH="$lib_path${LD_LIBRARY_PATH:+:$LD_LIBRARY_PATH}" \
  DYLD_LIBRARY_PATH="$lib_path${DYLD_LIBRARY_PATH:+:$DYLD_LIBRARY_PATH}" \
    "$no_probe_bld/consumer_no_asio_c"
  LD_LIBRARY_PATH="$lib_path${LD_LIBRARY_PATH:+:$LD_LIBRARY_PATH}" \
  DYLD_LIBRARY_PATH="$lib_path${DYLD_LIBRARY_PATH:+:$DYLD_LIBRARY_PATH}" \
    "$no_probe_bld/consumer_no_asio_cxx"

  # Isolated include-only Asio consumer & version negative controls (when ASIO_INCLUDE_DIR is available)
  if [[ -n "$ASIO_INCLUDE_DIR" ]]; then
    # 2a: Poisoned asio_DIR must NOT be probed when SLUICE_ASIO_INCLUDE_DIR is explicitly given
    local inc_poison_bld="$WORK_DIR/${tag}_inc_poison_build"
    cmake -S "$ASIO_INC_ONLY_DIR" -B "$inc_poison_bld" \
      -DCMAKE_BUILD_TYPE=Release \
      -DCMAKE_PREFIX_PATH="$prefix_dir;$poison_dir" \
      -Dasio_DIR="$poison_dir" \
      -DSLUICE_ASIO_INCLUDE_DIR="$ASIO_INCLUDE_DIR" \
      -DCMAKE_BUILD_RPATH="$rpath_arg"
    cmake --build "$inc_poison_bld" -j"$JOBS"
    LD_LIBRARY_PATH="$lib_path${LD_LIBRARY_PATH:+:$LD_LIBRARY_PATH}" \
    DYLD_LIBRARY_PATH="$lib_path${DYLD_LIBRARY_PATH:+:$DYLD_LIBRARY_PATH}" \
      "$inc_poison_bld/consumer_asio_inc_cxx17"
    LD_LIBRARY_PATH="$lib_path${LD_LIBRARY_PATH:+:$LD_LIBRARY_PATH}" \
    DYLD_LIBRARY_PATH="$lib_path${DYLD_LIBRARY_PATH:+:$DYLD_LIBRARY_PATH}" \
      "$inc_poison_bld/consumer_asio_inc_cxx20"

    # 2a-control (P3-F9): Removing -D AND clearing env SLUICE_ASIO_INCLUDE_DIR MUST hit poison asio-config.cmake
    local inc_ctrl_bld="$WORK_DIR/${tag}_inc_poison_ctrl_build"
    local ctrl_log="$WORK_DIR/${tag}_inc_poison_ctrl.log"
    if env -u SLUICE_ASIO_INCLUDE_DIR cmake -S "$ASIO_INC_ONLY_DIR" -B "$inc_ctrl_bld" \
        -DCMAKE_BUILD_TYPE=Release \
        -DCMAKE_PREFIX_PATH="$prefix_dir;$poison_dir" \
        -Dasio_DIR="$poison_dir" >"$ctrl_log" 2>&1; then
      echo "FAIL: 2a-control unexpectedly succeeded without hitting poison asio-config.cmake" >&2
      return 1
    fi
    if ! grep -q "POISON: include-only must not probe asio-config.cmake!" "$ctrl_log"; then
      echo "FAIL: 2a-control did not hit expected poison message" >&2
      cat "$ctrl_log" >&2
      return 1
    fi

    # 2a-env (P3-F9): Env-only SLUICE_ASIO_INCLUDE_DIR positive control (no -D flag)
    local inc_env_bld="$WORK_DIR/${tag}_inc_env_only_build"
    SLUICE_ASIO_INCLUDE_DIR="$ASIO_INCLUDE_DIR" cmake -S "$ASIO_INC_ONLY_DIR" -B "$inc_env_bld" \
      -DCMAKE_BUILD_TYPE=Release \
      -DCMAKE_PREFIX_PATH="$prefix_dir;$poison_dir" \
      -Dasio_DIR="$poison_dir" \
      -DCMAKE_BUILD_RPATH="$rpath_arg"
    cmake --build "$inc_env_bld" -j"$JOBS"
    LD_LIBRARY_PATH="$lib_path${LD_LIBRARY_PATH:+:$LD_LIBRARY_PATH}" \
    DYLD_LIBRARY_PATH="$lib_path${DYLD_LIBRARY_PATH:+:$DYLD_LIBRARY_PATH}" \
      "$inc_env_bld/consumer_asio_inc_cxx17"

    # 2c (P3-B1 / P3-B2 / P3-B3): 4-step resolution order, genex compile probe, and find_path fallback
    local p3_probe_src="$WORK_DIR/${tag}_p3_res_probe"
    mkdir -p "$p3_probe_src"
    cat > "$p3_probe_src/probe.cc" <<'EOF'
#include <sluice/asio.hpp>
int main() { return 0; }
EOF
    local fake_old_inc2="$WORK_DIR/${tag}_p3_old_asio"
    mkdir -p "$fake_old_inc2/asio"
    printf '#define ASIO_VERSION 102400\n' > "$fake_old_inc2/asio/version.hpp"

    # P3-B1a: explicit OLD dir + existing NEW target asio::asio -> MUST FAIL with version diagnostic (P2-R2-M03)
    cat > "$p3_probe_src/CMakeLists.txt" <<EOF
cmake_minimum_required(VERSION 3.20)
project(p3_b1a LANGUAGES C CXX)
add_library(asio::asio INTERFACE IMPORTED)
set_target_properties(asio::asio PROPERTIES INTERFACE_INCLUDE_DIRECTORIES "$ASIO_INCLUDE_DIR")
find_package(Sluice CONFIG REQUIRED COMPONENTS Asio)
EOF
    if cmake -S "$p3_probe_src" -B "$WORK_DIR/${tag}_p3_b1a_bld" \
        -DCMAKE_PREFIX_PATH="$prefix_dir" \
        -DSLUICE_ASIO_INCLUDE_DIR="$fake_old_inc2" >"$WORK_DIR/${tag}_p3_b1a.log" 2>&1; then
      echo "FAIL: P3-B1a explicit old dir was overridden by existing asio::asio target" >&2
      return 1
    fi
    if ! grep -qE "102400|ASIO_VERSION" "$WORK_DIR/${tag}_p3_b1a.log"; then
      echo "FAIL: P3-B1a failed without ASIO_VERSION=102400 diagnostic:" >&2
      cat "$WORK_DIR/${tag}_p3_b1a.log" >&2
      return 1
    fi

    # P3-B1b: explicit NEW dir + existing OLD target asio::asio -> MUST SUCCEED and compile with explicit NEW!
    cat > "$p3_probe_src/CMakeLists.txt" <<EOF
cmake_minimum_required(VERSION 3.20)
project(p3_b1b LANGUAGES C CXX)
add_library(asio::asio INTERFACE IMPORTED)
set_target_properties(asio::asio PROPERTIES INTERFACE_INCLUDE_DIRECTORIES "$fake_old_inc2")
find_package(Sluice CONFIG REQUIRED COMPONENTS Asio)
add_executable(p3_b1b_exe probe.cc)
target_link_libraries(p3_b1b_exe PRIVATE Sluice::asio)
set_target_properties(p3_b1b_exe PROPERTIES CXX_STANDARD 17 CXX_STANDARD_REQUIRED ON)
EOF
    cmake -S "$p3_probe_src" -B "$WORK_DIR/${tag}_p3_b1b_bld" \
      -DCMAKE_PREFIX_PATH="$prefix_dir" \
      -DSLUICE_ASIO_INCLUDE_DIR="$ASIO_INCLUDE_DIR"
    cmake --build "$WORK_DIR/${tag}_p3_b1b_bld" -j"$JOBS"

    # P3-B2a + P2-R3-M03: existing target asio::asio with $<BUILD_INTERFACE:...> genex (NEW -> MUST SUCCEED)
    # Pre-set sentinel caller variables and verify SluiceConfig preserves them verbatim (no leak/unset).
    cat > "$p3_probe_src/CMakeLists.txt" <<EOF
cmake_minimum_required(VERSION 3.20)
project(p3_b2a LANGUAGES C CXX)
set(_sluice_want_asio "CALLER_SENTINEL_WANT")
set(_inc_dirs "CALLER_SENTINEL_INC")
set(CMAKE_TRY_COMPILE_TARGET_TYPE "EXECUTABLE")
add_library(asio::asio INTERFACE IMPORTED)
set_target_properties(asio::asio PROPERTIES
  INTERFACE_INCLUDE_DIRECTORIES "\$<BUILD_INTERFACE:$ASIO_INCLUDE_DIR>"
  INTERFACE_COMPILE_DEFINITIONS "ASIO_STANDALONE")
find_package(Sluice CONFIG REQUIRED COMPONENTS Asio)
if(NOT "\${_sluice_want_asio}" STREQUAL "CALLER_SENTINEL_WANT" OR
   NOT "\${_inc_dirs}" STREQUAL "CALLER_SENTINEL_INC" OR
   NOT "\${CMAKE_TRY_COMPILE_TARGET_TYPE}" STREQUAL "EXECUTABLE")
  message(FATAL_ERROR "P2-R3-M03: SluiceConfig clobbered caller variables: _sluice_want_asio='\${_sluice_want_asio}', _inc_dirs='\${_inc_dirs}', CMAKE_TRY_COMPILE_TARGET_TYPE='\${CMAKE_TRY_COMPILE_TARGET_TYPE}'")
endif()
EOF
    env -u SLUICE_ASIO_INCLUDE_DIR cmake -S "$p3_probe_src" -B "$WORK_DIR/${tag}_p3_b2a_bld" \
      -DCMAKE_PREFIX_PATH="$prefix_dir"

    # P3-B2b + P2-R3-M02: existing target asio::asio with $<BUILD_INTERFACE:...> genex (OLD 102400 -> MUST FAIL with SLUICE_ASIO_PROBE_VERSION_TOO_OLD)
    cat > "$p3_probe_src/CMakeLists.txt" <<EOF
cmake_minimum_required(VERSION 3.20)
project(p3_b2b LANGUAGES C CXX)
add_library(asio::asio INTERFACE IMPORTED)
set_target_properties(asio::asio PROPERTIES
  INTERFACE_INCLUDE_DIRECTORIES "\$<BUILD_INTERFACE:$fake_old_inc2>"
  INTERFACE_COMPILE_DEFINITIONS "ASIO_STANDALONE")
find_package(Sluice CONFIG REQUIRED COMPONENTS Asio)
EOF
    if env -u SLUICE_ASIO_INCLUDE_DIR cmake -S "$p3_probe_src" -B "$WORK_DIR/${tag}_p3_b2b_bld" \
        -DCMAKE_PREFIX_PATH="$prefix_dir" >"$WORK_DIR/${tag}_p3_b2b.log" 2>&1; then
      echo "FAIL: P3-B2b genex old ASIO_VERSION=102400 unexpectedly succeeded" >&2
      return 1
    fi
    if ! grep -qF "[SLUICE_ASIO_PROBE_VERSION_TOO_OLD]" "$WORK_DIR/${tag}_p3_b2b.log"; then
      echo "FAIL: P3-B2b failed without [SLUICE_ASIO_PROBE_VERSION_TOO_OLD] bracketed classification marker:" >&2
      cat "$WORK_DIR/${tag}_p3_b2b.log" >&2
      return 1
    fi

    # P2-R2-B02 + P2-R3-B03: ordinary non-IMPORTED INTERFACE + ALIAS asio::asio with
    # TRANSITIVE INTERFACE_LINK_LIBRARIES (asio_headers -> parent_plain_asio -> ALIAS asio::asio)
    cat > "$p3_probe_src/CMakeLists.txt" <<EOF
cmake_minimum_required(VERSION 3.20)
project(p3_b2c_pos LANGUAGES C CXX)
add_library(parent_asio_headers INTERFACE)
target_include_directories(parent_asio_headers INTERFACE "\$<BUILD_INTERFACE:$ASIO_INCLUDE_DIR>" "\$<INSTALL_INTERFACE:include>")
target_compile_definitions(parent_asio_headers INTERFACE ASIO_STANDALONE)
add_library(parent_plain_asio INTERFACE)
target_link_libraries(parent_plain_asio INTERFACE parent_asio_headers)
add_library(asio::asio ALIAS parent_plain_asio)
find_package(Sluice CONFIG REQUIRED COMPONENTS Asio)
add_executable(p3_b2c_exe probe.cc)
target_link_libraries(p3_b2c_exe PRIVATE Sluice::asio)
set_target_properties(p3_b2c_exe PROPERTIES CXX_STANDARD 17 CXX_STANDARD_REQUIRED ON)
EOF
    env -u SLUICE_ASIO_INCLUDE_DIR cmake -S "$p3_probe_src" -B "$WORK_DIR/${tag}_p3_b2c_pos_bld" \
      -DCMAKE_PREFIX_PATH="$prefix_dir"
    cmake --build "$WORK_DIR/${tag}_p3_b2c_pos_bld" -j"$JOBS"

    cat > "$p3_probe_src/CMakeLists.txt" <<EOF
cmake_minimum_required(VERSION 3.20)
project(p3_b2c_neg LANGUAGES C CXX)
add_library(parent_asio_headers INTERFACE)
target_include_directories(parent_asio_headers INTERFACE "\$<BUILD_INTERFACE:$fake_old_inc2>" "\$<INSTALL_INTERFACE:include>")
target_compile_definitions(parent_asio_headers INTERFACE ASIO_STANDALONE)
add_library(parent_plain_asio INTERFACE)
target_link_libraries(parent_plain_asio INTERFACE parent_asio_headers)
add_library(asio::asio ALIAS parent_plain_asio)
find_package(Sluice CONFIG REQUIRED COMPONENTS Asio)
EOF
    if env -u SLUICE_ASIO_INCLUDE_DIR cmake -S "$p3_probe_src" -B "$WORK_DIR/${tag}_p3_b2c_neg_bld" \
        -DCMAKE_PREFIX_PATH="$prefix_dir" >"$WORK_DIR/${tag}_p3_b2c_neg.log" 2>&1; then
      echo "FAIL: P2-R3-B03 transitive ordinary ALIAS old ASIO_VERSION=102400 unexpectedly succeeded" >&2
      return 1
    fi
    if ! grep -qF "[SLUICE_ASIO_PROBE_VERSION_TOO_OLD]" "$WORK_DIR/${tag}_p3_b2c_neg.log"; then
      echo "FAIL: P2-R3-B03 transitive ordinary ALIAS failed without [SLUICE_ASIO_PROBE_VERSION_TOO_OLD] marker:" >&2
      cat "$WORK_DIR/${tag}_p3_b2c_neg.log" >&2
      return 1
    fi

    # P2-R4-B01 neg 1: SYSTEM INTERFACE (1.38.2) + ordinary INTERFACE (1.24.0) MUST FAIL
    # because compilers search ordinary (-I) before system (-isystem) directories!
    cat > "$p3_probe_src/CMakeLists.txt" <<EOF
cmake_minimum_required(VERSION 3.20)
project(p3_r4_b01_sys_vs_norm LANGUAGES C CXX)
add_library(parent_headers INTERFACE)
target_include_directories(parent_headers SYSTEM INTERFACE "$ASIO_INCLUDE_DIR")
target_include_directories(parent_headers INTERFACE "$fake_old_inc2")
add_library(asio::asio ALIAS parent_headers)
find_package(Sluice CONFIG REQUIRED COMPONENTS Asio)
EOF
    if env -u SLUICE_ASIO_INCLUDE_DIR cmake -S "$p3_probe_src" -B "$WORK_DIR/${tag}_p3_r4_b01_sysnorm_bld" \
        -DCMAKE_PREFIX_PATH="$prefix_dir" >"$WORK_DIR/${tag}_p3_r4_b01_sysnorm.log" 2>&1; then
      echo "FAIL: P2-R4-B01 SYSTEM 1.38.2 + ordinary 1.24.0 unexpectedly passed probe!" >&2
      return 1
    fi
    if ! grep -qF "[SLUICE_ASIO_PROBE_VERSION_TOO_OLD]" "$WORK_DIR/${tag}_p3_r4_b01_sysnorm.log"; then
      echo "FAIL: P2-R4-B01 SYSTEM 1.38.2 + ordinary 1.24.0 missing [SLUICE_ASIO_PROBE_VERSION_TOO_OLD]:" >&2
      cat "$WORK_DIR/${tag}_p3_r4_b01_sysnorm.log" >&2
      return 1
    fi

    # P2-R4-B01 neg 2: setting INTERFACE_SYSTEM_INCLUDE_DIRECTORIES alone (without
    # INTERFACE_INCLUDE_DIRECTORIES) does NOT add compiler search paths -> MUST NOT report FOUND!
    cat > "$p3_probe_src/CMakeLists.txt" <<EOF
cmake_minimum_required(VERSION 3.20)
project(p3_r4_b01_sys_only LANGUAGES C CXX)
add_library(parent_sys_only INTERFACE)
set_target_properties(parent_sys_only PROPERTIES
  INTERFACE_SYSTEM_INCLUDE_DIRECTORIES "$ASIO_INCLUDE_DIR")
add_library(asio::asio ALIAS parent_sys_only)
find_package(Sluice CONFIG REQUIRED COMPONENTS Asio)
EOF
    if env -u SLUICE_ASIO_INCLUDE_DIR cmake -S "$p3_probe_src" -B "$WORK_DIR/${tag}_p3_r4_b01_sysonly_bld" \
        -DCMAKE_PREFIX_PATH="$prefix_dir" >"$WORK_DIR/${tag}_p3_r4_b01_sysonly.log" 2>&1; then
      echo "FAIL: P2-R4-B01 INTERFACE_SYSTEM_INCLUDE_DIRECTORIES-only target unexpectedly passed!" >&2
      return 1
    fi
    if ! grep -qF "INTERFACE_SYSTEM_INCLUDE_DIRECTORIES alone does not add search paths" "$WORK_DIR/${tag}_p3_r4_b01_sysonly.log"; then
      echo "FAIL: P2-R4-B01 SYSTEM-only target failed without expected search-path diagnostic:" >&2
      cat "$WORK_DIR/${tag}_p3_r4_b01_sysonly.log" >&2
      return 1
    fi

    # R5-P2-B01 neg 1 (install-tree): cross-target wrapper(SYSTEM NEW) -> headers(NEW;OLD)
    # MUST FAIL with [SLUICE_ASIO_PROBE_VERSION_TOO_OLD] because global SYSTEM marking demotes
    # NEW below ordinary OLD!
    cat > "$p3_probe_src/CMakeLists.txt" <<EOF
cmake_minimum_required(VERSION 3.20)
project(p3_r5_b01_cross_target LANGUAGES C CXX)
add_library(headers INTERFACE)
target_include_directories(headers INTERFACE "$ASIO_INCLUDE_DIR" "$fake_old_inc2")
add_library(wrapper INTERFACE)
set_property(TARGET wrapper PROPERTY INTERFACE_SYSTEM_INCLUDE_DIRECTORIES "$ASIO_INCLUDE_DIR")
target_link_libraries(wrapper INTERFACE headers)
add_library(asio::asio ALIAS wrapper)
find_package(Sluice CONFIG REQUIRED COMPONENTS Asio)
EOF
    if env -u SLUICE_ASIO_INCLUDE_DIR cmake -S "$p3_probe_src" -B "$WORK_DIR/${tag}_p3_r5_b01_cross_bld" \
        -DCMAKE_PREFIX_PATH="$prefix_dir" >"$WORK_DIR/${tag}_p3_r5_b01_cross.log" 2>&1; then
      echo "FAIL: R5-P2-B01 install-tree cross-target wrapper(SYSTEM NEW)->headers(NEW;OLD) unexpectedly passed!" >&2
      return 1
    fi
    if ! grep -qF "[SLUICE_ASIO_PROBE_VERSION_TOO_OLD]" "$WORK_DIR/${tag}_p3_r5_b01_cross.log"; then
      echo "FAIL: R5-P2-B01 install-tree cross-target missing [SLUICE_ASIO_PROBE_VERSION_TOO_OLD]:" >&2
      cat "$WORK_DIR/${tag}_p3_r5_b01_cross.log" >&2
      return 1
    fi

    # R6-P2-B01 neg (install-tree): ordinary target with SYSTEM=TRUE (CMake 3.25+) demotes its
    # INTERFACE_INCLUDE_DIRECTORIES below ordinary old_h -> MUST FAIL with [SLUICE_ASIO_PROBE_VERSION_TOO_OLD]!
    cat > "$p3_probe_src/CMakeLists.txt" <<EOF
cmake_minimum_required(VERSION 3.20)
project(p3_r6_b01_tgt_sys LANGUAGES C CXX)
add_library(new_h INTERFACE)
target_include_directories(new_h INTERFACE "$ASIO_INCLUDE_DIR")
set_property(TARGET new_h PROPERTY SYSTEM TRUE)
add_library(old_h INTERFACE)
target_include_directories(old_h INTERFACE "$fake_old_inc2")
add_library(wrapper INTERFACE)
target_link_libraries(wrapper INTERFACE new_h old_h)
add_library(asio::asio ALIAS wrapper)
find_package(Sluice CONFIG REQUIRED COMPONENTS Asio)
EOF
    if env -u SLUICE_ASIO_INCLUDE_DIR cmake -S "$p3_probe_src" -B "$WORK_DIR/${tag}_p3_r6_b01_tgtsys_bld" \
        -DCMAKE_PREFIX_PATH="$prefix_dir" >"$WORK_DIR/${tag}_p3_r6_b01_tgtsys.log" 2>&1; then
      echo "FAIL: R6-P2-B01 install-tree target SYSTEM=TRUE(new_h)+old_h unexpectedly passed!" >&2
      return 1
    fi
    if ! grep -qF "[SLUICE_ASIO_PROBE_VERSION_TOO_OLD]" "$WORK_DIR/${tag}_p3_r6_b01_tgtsys.log"; then
      echo "FAIL: R6-P2-B01 install-tree target SYSTEM=TRUE missing [SLUICE_ASIO_PROBE_VERSION_TOO_OLD]:" >&2
      cat "$WORK_DIR/${tag}_p3_r6_b01_tgtsys.log" >&2
      return 1
    fi

    # R5-P2-B01 + R6-P2-M01 neg 2 (install-tree): ordinary root (even with valid own NEW dir) linking
    # IMPORTED sub-target MUST be rejected naming imp_asio_sub and prompting SLUICE_ASIO_INCLUDE_DIR.
    cat > "$p3_probe_src/CMakeLists.txt" <<EOF
cmake_minimum_required(VERSION 3.20)
project(p3_r5_b01_imp_sub LANGUAGES C CXX)
add_library(imp_asio_sub INTERFACE IMPORTED)
set_target_properties(imp_asio_sub PROPERTIES INTERFACE_INCLUDE_DIRECTORIES "$ASIO_INCLUDE_DIR")
add_library(ord_root INTERFACE)
target_include_directories(ord_root INTERFACE "$ASIO_INCLUDE_DIR")
target_link_libraries(ord_root INTERFACE imp_asio_sub)
add_library(asio::asio ALIAS ord_root)
find_package(Sluice CONFIG REQUIRED COMPONENTS Asio)
EOF
    if env -u SLUICE_ASIO_INCLUDE_DIR cmake -S "$p3_probe_src" -B "$WORK_DIR/${tag}_p3_r5_b01_impsub_bld" \
        -DCMAKE_PREFIX_PATH="$prefix_dir" >"$WORK_DIR/${tag}_p3_r5_b01_impsub.log" 2>&1; then
      echo "FAIL: R5-P2-B01 install-tree ordinary->IMPORTED sub-target unexpectedly passed!" >&2
      return 1
    fi
    if ! grep -qF "imp_asio_sub" "$WORK_DIR/${tag}_p3_r5_b01_impsub.log" || \
       ! grep -qF "SLUICE_ASIO_INCLUDE_DIR" "$WORK_DIR/${tag}_p3_r5_b01_impsub.log"; then
      echo "FAIL: R5-P2-B01 install-tree ordinary->IMPORTED sub-target missing imp_asio_sub/SLUICE_ASIO_INCLUDE_DIR diagnostic:" >&2
      cat "$WORK_DIR/${tag}_p3_r5_b01_impsub.log" >&2
      return 1
    fi

    # P2-R3-B02: pre-existing Sluice::asio WITHOUT SLUICE_ASIO_BACKEND_ID MUST be rejected (no silent FOUND=TRUE)
    cat > "$p3_probe_src/CMakeLists.txt" <<EOF
cmake_minimum_required(VERSION 3.20)
project(p3_b02_no_id LANGUAGES C CXX)
add_library(Sluice::asio INTERFACE IMPORTED)
set(SLUICE_ASIO_INCLUDE_DIR "$ASIO_INCLUDE_DIR")
find_package(Sluice CONFIG REQUIRED COMPONENTS Asio)
EOF
    if env -u SLUICE_ASIO_INCLUDE_DIR cmake -S "$p3_probe_src" -B "$WORK_DIR/${tag}_p3_b02_noid_bld" \
        -DCMAKE_PREFIX_PATH="$prefix_dir" >"$WORK_DIR/${tag}_p3_b02_noid.log" 2>&1; then
      echo "FAIL: P2-R3-B02 pre-existing Sluice::asio without SLUICE_ASIO_BACKEND_ID unexpectedly succeeded" >&2
      return 1
    fi
    if ! grep -qi "SLUICE_ASIO_BACKEND_ID" "$WORK_DIR/${tag}_p3_b02_noid.log"; then
      echo "FAIL: P2-R3-B02 missing SLUICE_ASIO_BACKEND_ID conflict diagnostic:" >&2
      cat "$WORK_DIR/${tag}_p3_b02_noid.log" >&2
      return 1
    fi

    # P2-R2-M01: duplicate find_package(Sluice COMPONENTS Asio) with conflicting backend MUST FAIL
    local alt_asio_dir="$WORK_DIR/${tag}_alt_asio_dir"
    mkdir -p "$alt_asio_dir"
    cp -R "$ASIO_INCLUDE_DIR/asio" "$alt_asio_dir/asio"
    cat > "$p3_probe_src/CMakeLists.txt" <<EOF
cmake_minimum_required(VERSION 3.20)
project(p3_m01_conflict LANGUAGES C CXX)
set(SLUICE_ASIO_INCLUDE_DIR "$ASIO_INCLUDE_DIR")
find_package(Sluice CONFIG REQUIRED COMPONENTS Asio)
set(SLUICE_ASIO_INCLUDE_DIR "$alt_asio_dir")
find_package(Sluice CONFIG REQUIRED COMPONENTS Asio)
EOF
    if env -u SLUICE_ASIO_INCLUDE_DIR cmake -S "$p3_probe_src" -B "$WORK_DIR/${tag}_p3_m01_bld" \
        -DCMAKE_PREFIX_PATH="$prefix_dir" >"$WORK_DIR/${tag}_p3_m01.log" 2>&1; then
      echo "FAIL: P2-R2-M01 conflicting second find_package(Sluice COMPONENTS Asio) unexpectedly succeeded" >&2
      return 1
    fi
    if ! grep -qi "conflict" "$WORK_DIR/${tag}_p3_m01.log"; then
      echo "FAIL: P2-R2-M01 error missing 'conflict' diagnostic:" >&2
      cat "$WORK_DIR/${tag}_p3_m01.log" >&2
      return 1
    fi

    # P3-B3 / P2-R2-M03 / P2-R3-B02: Step 4 find_path fallback via header-only prefix in CMAKE_PREFIX_PATH,
    # PLUS consecutive duplicate find_package(Sluice CONFIG REQUIRED COMPONENTS Asio) MUST SUCCEED!
    local hdr_only_prefix="$WORK_DIR/${tag}_hdr_only_asio_prefix"
    mkdir -p "$hdr_only_prefix/include"
    cp -R "$ASIO_INCLUDE_DIR/asio" "$hdr_only_prefix/include/asio"
    cat > "$p3_probe_src/CMakeLists.txt" <<EOF
cmake_minimum_required(VERSION 3.20)
project(p3_b3 LANGUAGES C CXX)
find_package(Sluice CONFIG REQUIRED COMPONENTS Asio)
find_package(Sluice CONFIG REQUIRED COMPONENTS Asio)
get_target_property(_got_inc asio::asio INTERFACE_INCLUDE_DIRECTORIES)
get_filename_component(_got_real "\${_got_inc}" REALPATH)
get_filename_component(_exp_real "$hdr_only_prefix/include" REALPATH)
if(NOT "\${_got_real}" STREQUAL "\${_exp_real}")
  message(FATAL_ERROR "P3-B3: expected header-only include '\${_exp_real}', got '\${_got_real}'")
endif()
add_executable(p3_b3_exe probe.cc)
target_link_libraries(p3_b3_exe PRIVATE Sluice::asio)
set_target_properties(p3_b3_exe PROPERTIES CXX_STANDARD 17 CXX_STANDARD_REQUIRED ON)
EOF
    env -u SLUICE_ASIO_INCLUDE_DIR cmake -S "$p3_probe_src" -B "$WORK_DIR/${tag}_p3_b3_bld" \
      -DCMAKE_DISABLE_FIND_PACKAGE_asio=TRUE \
      -DCMAKE_PREFIX_PATH="$prefix_dir;$hdr_only_prefix"
    cmake --build "$WORK_DIR/${tag}_p3_b3_bld" -j"$JOBS"

    # 2b: CMAKE_DISABLE_FIND_PACKAGE_asio=TRUE with SLUICE_ASIO_INCLUDE_DIR must succeed
    local inc_dis_bld="$WORK_DIR/${tag}_inc_disabled_build"
    cmake -S "$ASIO_INC_ONLY_DIR" -B "$inc_dis_bld" \
      -DCMAKE_BUILD_TYPE=Release \
      -DCMAKE_PREFIX_PATH="$prefix_dir" \
      -DCMAKE_DISABLE_FIND_PACKAGE_asio=TRUE \
      -DSLUICE_ASIO_INCLUDE_DIR="$ASIO_INCLUDE_DIR" \
      -DCMAKE_BUILD_RPATH="$rpath_arg"
    cmake --build "$inc_dis_bld" -j"$JOBS"
    LD_LIBRARY_PATH="$lib_path${LD_LIBRARY_PATH:+:$LD_LIBRARY_PATH}" \
    DYLD_LIBRARY_PATH="$lib_path${DYLD_LIBRARY_PATH:+:$DYLD_LIBRARY_PATH}" \
      "$inc_dis_bld/consumer_asio_inc_cxx17"
    LD_LIBRARY_PATH="$lib_path${LD_LIBRARY_PATH:+:$LD_LIBRARY_PATH}" \
    DYLD_LIBRARY_PATH="$lib_path${DYLD_LIBRARY_PATH:+:$DYLD_LIBRARY_PATH}" \
      "$inc_dis_bld/consumer_asio_inc_cxx20"

    # Installed-package old ASIO_VERSION=102400 negative control (must fail without falling back)
    local fake_old_inc="$WORK_DIR/${tag}_fake_old_asio_inc"
    mkdir -p "$fake_old_inc/asio"
    printf '#define ASIO_VERSION 102400\n' > "$fake_old_inc/asio/version.hpp"
    local old_inc_bld="$WORK_DIR/${tag}_old_asio_inc_build"
    local old_inc_log="$WORK_DIR/${tag}_old_asio_inc.log"
    if cmake -S "$ASIO_INC_ONLY_DIR" -B "$old_inc_bld" \
        -DCMAKE_BUILD_TYPE=Release \
        -DCMAKE_PREFIX_PATH="$prefix_dir${ASIO_PREFIX_DIR:+;$ASIO_PREFIX_DIR}" \
        -DSLUICE_ASIO_INCLUDE_DIR="$fake_old_inc" >"$old_inc_log" 2>&1; then
      echo "FAIL: installed consumer unexpectedly accepted ASIO_VERSION=102400" >&2
      return 1
    fi
    if ! grep -q "102400" "$old_inc_log"; then
      echo "FAIL: old ASIO_VERSION error message missing 102400" >&2
      cat "$old_inc_log" >&2
      return 1
    fi
  fi

  run_pkg_config_check "$tag" "$shared_flag" "$prefix_dir" "$expected_incdir"

  # Fast negative probe for disabled optional module component (always runs).
  if ! csv_contains_mod "$MODULES_CSV" "micro"; then
    local neg_mod_src="$WORK_DIR/${tag}_neg_mod_src"
    local neg_mod_log="$WORK_DIR/${tag}_neg_mod.log"
    mkdir -p "$neg_mod_src"
    cat > "$neg_mod_src/CMakeLists.txt" <<EOF
cmake_minimum_required(VERSION 3.20)
project(neg_mod_probe LANGUAGES C CXX)
find_package(Sluice CONFIG REQUIRED COMPONENTS micro)
EOF
    if cmake -S "$neg_mod_src" -B "$WORK_DIR/${tag}_neg_mod_bld" \
        -DCMAKE_PREFIX_PATH="$prefix_dir" >"$neg_mod_log" 2>&1; then
      echo "FAIL: find_package(Sluice REQUIRED COMPONENTS micro) unexpectedly succeeded when disabled" >&2
      return 1
    fi
    if ! grep -qE "not enabled|Sluice_micro_FOUND|micro" "$neg_mod_log"; then
      echo "FAIL: disabled module probe missing diagnostic:" >&2
      cat "$neg_mod_log" >&2
      return 1
    fi
  fi

  # Positive component + relocated pkg-config probes for enabled optional modules.
  if [[ -n "$MODULES_CSV" ]]; then
    local pc_dir=""
    if [[ -f "$prefix_dir/lib/pkgconfig/sluice.pc" ]]; then
      pc_dir="$prefix_dir/lib/pkgconfig"
    elif [[ -f "$prefix_dir/lib64/pkgconfig/sluice.pc" ]]; then
      pc_dir="$prefix_dir/lib64/pkgconfig"
    fi
    local mod
    for mod in $KNOWN_MODULES; do
      if ! csv_contains_mod "$MODULES_CSV" "$mod"; then
        continue
      fi
      local pc_name
      pc_name="$(mod_pc_name "$mod")"
      local pos_mod_src="$WORK_DIR/${tag}_pos_mod_${mod}_src"
      mkdir -p "$pos_mod_src"
      cat > "$pos_mod_src/CMakeLists.txt" <<EOF
cmake_minimum_required(VERSION 3.20)
project(pos_mod_${mod}_probe LANGUAGES C CXX)
find_package(Sluice CONFIG REQUIRED COMPONENTS ${mod})
if(NOT Sluice_${mod}_FOUND OR NOT TARGET Sluice::${mod})
  message(FATAL_ERROR "Expected Sluice_${mod}_FOUND=TRUE and TARGET Sluice::${mod}")
endif()
EOF
      if [[ "$mod" == "ipc" ]]; then
        cat > "$pos_mod_src/ipc_probe.cc" <<'EOF'
#include <sluice/ipc/ipc_c.h>
int main() {
    return (slc_ipc_abi_version() == SLC_IPC_ABI_VERSION_1_2) ? 0 : 1;
}
EOF
        cat >> "$pos_mod_src/CMakeLists.txt" <<'EOF'
add_executable(ipc_probe ipc_probe.cc)
target_link_libraries(ipc_probe PRIVATE Sluice::ipc)
set_target_properties(ipc_probe PROPERTIES CXX_STANDARD 17 CXX_STANDARD_REQUIRED ON)
EOF
        cmake -S "$pos_mod_src" -B "$WORK_DIR/${tag}_pos_mod_${mod}_bld" \
          -DCMAKE_PREFIX_PATH="$prefix_dir" \
          -DCMAKE_BUILD_RPATH="$rpath_arg" >/dev/null
        cmake --build "$WORK_DIR/${tag}_pos_mod_${mod}_bld" -j"$JOBS" >/dev/null
        LD_LIBRARY_PATH="$lib_path${LD_LIBRARY_PATH:+:$LD_LIBRARY_PATH}" \
        DYLD_LIBRARY_PATH="$lib_path${DYLD_LIBRARY_PATH:+:$DYLD_LIBRARY_PATH}" \
          "$WORK_DIR/${tag}_pos_mod_${mod}_bld/ipc_probe"
      else
        cmake -S "$pos_mod_src" -B "$WORK_DIR/${tag}_pos_mod_${mod}_bld" \
          -DCMAKE_PREFIX_PATH="$prefix_dir" >/dev/null
      fi
      if command -v pkg-config >/dev/null 2>&1 && [[ -n "$pc_dir" ]]; then
        local m_ver m_prefix m_prefix_canon exp_prefix_canon
        m_ver="$(PKG_CONFIG_PATH="$pc_dir" pkg-config --modversion "sluice-${pc_name}")"
        if [[ "$m_ver" != "$PROJECT_VER" ]]; then
          echo "FAIL: pkg-config --modversion sluice-${pc_name} expected '$PROJECT_VER', got '$m_ver'" >&2
          return 1
        fi
        m_prefix="$(PKG_CONFIG_PATH="$pc_dir" pkg-config --variable=prefix "sluice-${pc_name}")"
        m_prefix_canon="$(cd "$m_prefix" && pwd -P)"
        exp_prefix_canon="$(cd "$prefix_dir" && pwd -P)"
        if [[ "$m_prefix_canon" != "$exp_prefix_canon" ]]; then
          echo "FAIL: pkg-config sluice-${pc_name} prefix mismatch: expected '$exp_prefix_canon', got '$m_prefix_canon'" >&2
          return 1
        fi
        PKG_CONFIG_PATH="$pc_dir" pkg-config --cflags --libs "sluice-${pc_name}" >/dev/null
        if [[ "$mod" == "ipc" ]]; then
          local ipc_pc_cflags ipc_pc_libs ipc_pc_bin
          ipc_pc_cflags="$(PKG_CONFIG_PATH="$pc_dir" pkg-config --cflags "sluice-${pc_name}")"
          if [[ "$shared_flag" == "ON" ]]; then
            ipc_pc_libs="$(PKG_CONFIG_PATH="$pc_dir" pkg-config --libs "sluice-${pc_name}")"
          else
            ipc_pc_libs="$(PKG_CONFIG_PATH="$pc_dir" pkg-config --static --libs "sluice-${pc_name}")"
          fi
          ipc_pc_bin="$WORK_DIR/${tag}_pos_mod_ipc_pc_probe"
          "${CXX:-c++}" -std=c++17 -Wall -Wextra -Werror -fno-exceptions -fno-rtti \
            $ipc_pc_cflags "$pos_mod_src/ipc_probe.cc" $ipc_pc_libs -o "$ipc_pc_bin"
          LD_LIBRARY_PATH="$lib_path${LD_LIBRARY_PATH:+:$LD_LIBRARY_PATH}" \
          DYLD_LIBRARY_PATH="$lib_path${DYLD_LIBRARY_PATH:+:$DYLD_LIBRARY_PATH}" \
            "$ipc_pc_bin"
        fi
      fi
    done
  fi
}

run_mode() {
  local mode="$1"
  local shared_flag="$2"
  local mode_dir="$WORK_DIR/$mode"
  local sluice_bld="$mode_dir/sluice_build"
  local prefix_dir="$mode_dir/install_prefix"
  local reloc_prefix_dir="$mode_dir/relocated_prefix"
  local custom_inc="include/sluice_custom"

  echo "=== [Packaging Test: $mode (SLUICE_BUILD_SHARED=$shared_flag, ENABLE_ASIO=$ENABLE_ASIO, MODULES=${MODULES_CSV:-OFF})] ==="

  local mod_cmake_args=("-DSLUICE_INSTALL=ON" "-DSLUICE_BUILD_PYTHON=OFF")
  local mod
  for mod in $KNOWN_MODULES; do
    local upper
    upper="$(mod_upper "$mod")"
    if csv_contains_mod "$MODULES_CSV" "$mod"; then
      mod_cmake_args+=("-DSLUICE_BUILD_MODULE_${upper}=ON")
    else
      mod_cmake_args+=("-DSLUICE_BUILD_MODULE_${upper}=OFF")
    fi
  done

  cmake -S "$SRC_DIR" -B "$sluice_bld" \
    -DCMAKE_BUILD_TYPE=Release \
    -DSLUICE_BUILD_SHARED="$shared_flag" \
    -DSLUICE_BUILD_TESTS=OFF \
    -DSLUICE_BUILD_EXAMPLES=OFF \
    -DCMAKE_INSTALL_INCLUDEDIR="$custom_inc" \
    -DCMAKE_INSTALL_PREFIX="$prefix_dir" \
    "${mod_cmake_args[@]}"

  cmake --build "$sluice_bld" -j"$JOBS"
  cmake --install "$sluice_bld"

  # Verify custom CMAKE_INSTALL_INCLUDEDIR took effect and zero asio_mock files leaked into install prefix
  if [[ ! -f "$prefix_dir/$custom_inc/sluice/cxx.hpp" ]]; then
    echo "Custom CMAKE_INSTALL_INCLUDEDIR missing sluice/cxx.hpp: $prefix_dir/$custom_inc" >&2
    return 1
  fi
  if find "$prefix_dir" -iname '*asio_mock*' | grep -q .; then
    echo "Install prefix leaked asio_mock files!" >&2
    return 1
  fi
  # P3-F4: forbid any top-level asio/ directory or asio.hpp outside sluice/asio.hpp,
  # and verify exported .cmake/.pc files never reference asio_mock.
  if [[ -d "$prefix_dir/$custom_inc/asio" || -f "$prefix_dir/$custom_inc/asio.hpp" || \
        -d "$prefix_dir/include/asio" || -f "$prefix_dir/include/asio.hpp" ]]; then
    echo "Install prefix leaked top-level asio/ or asio.hpp headers!" >&2
    return 1
  fi
  # P2-R2-M02 / P2-R3-M06: verify .cmake and .pc files separately, check find exit code explicitly,
  # and distinguish grep rc 0/1/>1.
  local cmake_manifest="$mode_dir/exported_cmake.list"
  local pc_manifest="$mode_dir/exported_pc.list"
  find "$prefix_dir" -type f -name '*.cmake' > "$cmake_manifest" || {
    echo "FAIL: find *.cmake failed under $prefix_dir" >&2
    return 1
  }
  find "$prefix_dir" -type f -name '*.pc' > "$pc_manifest" || {
    echo "FAIL: find *.pc failed under $prefix_dir" >&2
    return 1
  }
  local exported_files=()
  local cmake_count=0
  local pc_count=0
  local f
  while IFS= read -r f; do
    [[ -n "$f" ]] || continue
    exported_files+=("$f")
    cmake_count=$((cmake_count + 1))
  done < "$cmake_manifest"
  while IFS= read -r f; do
    [[ -n "$f" ]] || continue
    exported_files+=("$f")
    pc_count=$((pc_count + 1))
  done < "$pc_manifest"
  if [[ "$cmake_count" -eq 0 ]]; then
    echo "FAIL: no exported .cmake files found under $prefix_dir" >&2
    return 1
  fi
  if [[ "$pc_count" -eq 0 ]]; then
    echo "FAIL: no exported .pc files found under $prefix_dir" >&2
    return 1
  fi
  local grep_rc=0
  grep -n "asio_mock" "${exported_files[@]}" >/dev/null 2>&1 || grep_rc=$?
  if [[ "$grep_rc" -eq 0 ]]; then
    echo "Exported cmake/pkgconfig files leaked asio_mock reference!" >&2
    grep -n "asio_mock" "${exported_files[@]}" >&2 || true
    return 1
  elif [[ "$grep_rc" -gt 1 ]]; then
    echo "FAIL: grep scan error (rc=$grep_rc) checking exported files under $prefix_dir" >&2
    return 1
  fi

  # Verify optional module install isolation (zero leaks when OFF, exact artifacts when ON).
  if [[ -z "$MODULES_CSV" ]]; then
    if find "$prefix_dir" -type f -name 'sluice-*.pc' | grep -q .; then
      echo "FAIL: install prefix leaked sluice-*.pc while all modules are OFF!" >&2
      find "$prefix_dir" -type f -name 'sluice-*.pc' >&2
      return 1
    fi
  fi
  for mod in $KNOWN_MODULES; do
    local pc_name
    pc_name="$(mod_pc_name "$mod")"
    if csv_contains_mod "$MODULES_CSV" "$mod"; then
      if [[ ! -f "$prefix_dir/lib/cmake/Sluice/SluiceTargets-${mod}.cmake" && \
            ! -f "$prefix_dir/lib64/cmake/Sluice/SluiceTargets-${mod}.cmake" ]]; then
        echo "FAIL: enabled module '$mod' missing SluiceTargets-${mod}.cmake under $prefix_dir" >&2
        return 1
      fi
      if [[ ! -f "$prefix_dir/lib/pkgconfig/sluice-${pc_name}.pc" && \
            ! -f "$prefix_dir/lib64/pkgconfig/sluice-${pc_name}.pc" ]]; then
        echo "FAIL: enabled module '$mod' missing sluice-${pc_name}.pc under $prefix_dir" >&2
        return 1
      fi
    else
      if [[ -f "$prefix_dir/lib/cmake/Sluice/SluiceTargets-${mod}.cmake" || \
            -f "$prefix_dir/lib64/cmake/Sluice/SluiceTargets-${mod}.cmake" ]]; then
        echo "FAIL: disabled module '$mod' leaked SluiceTargets-${mod}.cmake!" >&2
        return 1
      fi
      if [[ -f "$prefix_dir/lib/pkgconfig/sluice-${pc_name}.pc" || \
            -f "$prefix_dir/lib64/pkgconfig/sluice-${pc_name}.pc" ]]; then
        echo "FAIL: disabled module '$mod' leaked sluice-${pc_name}.pc!" >&2
        return 1
      fi
      if [[ -e "$prefix_dir/$custom_inc/sluice/${mod}.hpp" || \
            -d "$prefix_dir/$custom_inc/sluice/${mod}" ]]; then
        echo "FAIL: disabled module '$mod' leaked headers into $prefix_dir/$custom_inc/sluice/!" >&2
        return 1
      fi
    fi
  done

  # Verify libsluice_ipc SOVERSION 1 SONAME & symlinks when shared ipc is installed (Seam S-1).
  if [[ "$shared_flag" == "ON" ]] && csv_contains_mod "$MODULES_CSV" "ipc"; then
    local ipc_libdir=""
    if [[ -d "$prefix_dir/lib" ]]; then
      ipc_libdir="$prefix_dir/lib"
    elif [[ -d "$prefix_dir/lib64" ]]; then
      ipc_libdir="$prefix_dir/lib64"
    fi
    if [[ "$(uname -s)" == "Linux" ]]; then
      local ipc_so_1="$ipc_libdir/libsluice_ipc.so.1"
      local ipc_so_link="$ipc_libdir/libsluice_ipc.so"
      if [[ ! -f "$ipc_so_1" && ! -L "$ipc_so_1" ]]; then
        echo "FAIL: shared ipc install missing libsluice_ipc.so.1 under $ipc_libdir" >&2
        return 1
      fi
      if [[ ! -L "$ipc_so_link" ]]; then
        echo "FAIL: shared ipc install missing libsluice_ipc.so symlink under $ipc_libdir" >&2
        return 1
      fi
      if command -v readelf >/dev/null 2>&1; then
        if ! readelf -d "$ipc_so_1" | grep -qE 'SONAME.*\[libsluice_ipc\.so\.1\]'; then
          echo "FAIL: libsluice_ipc.so.1 missing expected SONAME [libsluice_ipc.so.1]" >&2
          readelf -d "$ipc_so_1" | grep SONAME >&2 || true
          return 1
        fi
      fi
    elif [[ "$(uname -s)" == "Darwin" ]]; then
      local ipc_dylib_1="$ipc_libdir/libsluice_ipc.1.dylib"
      local ipc_dylib_link="$ipc_libdir/libsluice_ipc.dylib"
      if [[ ! -f "$ipc_dylib_1" && ! -L "$ipc_dylib_1" ]]; then
        echo "FAIL: shared ipc install missing libsluice_ipc.1.dylib under $ipc_libdir" >&2
        return 1
      fi
      if [[ ! -L "$ipc_dylib_link" ]]; then
        echo "FAIL: shared ipc install missing libsluice_ipc.dylib symlink under $ipc_libdir" >&2
        return 1
      fi
      if command -v otool >/dev/null 2>&1; then
        local ipc_id
        ipc_id="$(otool -D "$ipc_dylib_1" | tail -n 1)"
        if [[ "$ipc_id" != "@rpath/libsluice_ipc.1.dylib" ]]; then
          echo "FAIL: libsluice_ipc.1.dylib install_name mismatch: got '$ipc_id', expected '@rpath/libsluice_ipc.1.dylib'" >&2
          return 1
        fi
      fi
    fi
  fi

  # Verify Python bindings never leak into the install prefix when SLUICE_BUILD_PYTHON=OFF.
  if find "$prefix_dir" \( -name '*.py' -o -name '*.pyc' -o -name '_sluice_ext*.so' -o -name '_sluice_ext*.pyd' -o -name '*sluice_py*' -o -path '*site-packages*' \) | grep -q .; then
    echo "FAIL: install prefix leaked Python binding artifacts while SLUICE_BUILD_PYTHON=OFF!" >&2
    find "$prefix_dir" \( -name '*.py' -o -name '*.pyc' -o -name '_sluice_ext*.so' -o -name '_sluice_ext*.pyd' -o -name '*sluice_py*' -o -path '*site-packages*' \) >&2
    return 1
  fi

  verify_consumers_against_prefix "${mode}_orig" "$shared_flag" "$prefix_dir" "$prefix_dir/$custom_inc"

  # P2-R3-M05: True relocation test via `mv` of the FIRST install tree (WITHOUT reinstalling!),
  # in addition to `cmake --install --prefix` to a second directory.
  local mv_reloc_dir="$mode_dir/install_moved_reloc"
  mv "$prefix_dir" "$mv_reloc_dir"
  verify_consumers_against_prefix "${mode}_mv_reloc" "$shared_flag" "$mv_reloc_dir" "$mv_reloc_dir/$custom_inc"

  cmake --install "$sluice_bld" --prefix "$reloc_prefix_dir"
  verify_consumers_against_prefix "${mode}_reloc" "$shared_flag" "$reloc_prefix_dir" "$reloc_prefix_dir/$custom_inc"

  # P2-R2-B04: Verify installed headers + installed artifacts (both shared and static!)
  if [[ "$ENABLE_ASIO" == "ON" ]]; then
    if [[ "$ASIO_INCLUDE_DIR" == "$SRC_DIR/tests/asio_mock/include" ]]; then
      python3 "$SCRIPT_DIR/check_asio_1_0_symbols.py" \
        --sluice-include "$reloc_prefix_dir/$custom_inc" \
        --allow-mock-asio
    else
      python3 "$SCRIPT_DIR/check_asio_1_0_symbols.py" \
        --sluice-include "$reloc_prefix_dir/$custom_inc" \
        --asio-include "$ASIO_INCLUDE_DIR"
    fi
  fi

  if [[ "$shared_flag" == "ON" ]] && [[ "$(uname -s)" == "Linux" ]]; then
    local installed_so=""
    if [[ -f "$reloc_prefix_dir/lib/libsluice.so.1" ]]; then
      installed_so="$reloc_prefix_dir/lib/libsluice.so.1"
    elif [[ -f "$reloc_prefix_dir/lib64/libsluice.so.1" ]]; then
      installed_so="$reloc_prefix_dir/lib64/libsluice.so.1"
    fi
    if [[ -z "$installed_so" ]]; then
      echo "Installed libsluice.so.1 not found under $reloc_prefix_dir" >&2
      return 1
    fi
    local compat_args=("$installed_so" "--sluice-include" "$reloc_prefix_dir/$custom_inc")
    if [[ "$ENABLE_ASIO" == "ON" ]]; then
      if [[ "$ASIO_INCLUDE_DIR" == "$SRC_DIR/tests/asio_mock/include" ]]; then
        compat_args+=("--allow-mock-asio" "--require-part3c")
      else
        compat_args+=("--asio-include" "$ASIO_INCLUDE_DIR" "--require-part3c")
      fi
    fi
    echo "Running SLUICE_1.0 -> SLUICE_1.4 compat + Part 3c check against $installed_so (installed headers)"
    bash "$SCRIPT_DIR/test_abi_1_0_compat.sh" "${compat_args[@]}"
  elif [[ "$shared_flag" == "OFF" ]] && [[ "$ENABLE_ASIO" == "ON" ]]; then
    # Static install archive probe: compile & link installed libsluice.a + installed headers (P2-R2-B04)
    local installed_a=""
    if [[ -f "$reloc_prefix_dir/lib/libsluice.a" ]]; then
      installed_a="$reloc_prefix_dir/lib/libsluice.a"
    elif [[ -f "$reloc_prefix_dir/lib64/libsluice.a" ]]; then
      installed_a="$reloc_prefix_dir/lib64/libsluice.a"
    fi
    if [[ -z "$installed_a" ]]; then
      echo "Installed libsluice.a not found under $reloc_prefix_dir" >&2
      return 1
    fi
    local static_probe_src="$mode_dir/static_part3c_probe.cc"
    local static_probe_bin="$mode_dir/static_part3c_probe"
    cat > "$static_probe_src" <<'EOF'
#include <sluice/asio.hpp>
#include <asio/io_context.hpp>
#include <cstdio>
int main() {
    auto eng = sluice::cxx::Engine::create({});
    if (!eng.has_value()) return 1;
    auto gate = sluice::cxx::ByteGate::create(*eng, 512, 128, true);
    if (!gate.has_value()) return 1;
    auto tr = sluice::asio::try_acquire(*gate, sluice::cxx::LaneClass::fast, 64);
    if (!tr.has_value() || !tr->valid()) return 1;
    (void)tr->reset();
    (void)gate->close();
    (void)eng->request_close();
    (void)eng->close();
    std::printf("static_part3c_probe passed\n");
    return 0;
}
EOF
    local cxx_bin="${CXX:-c++}"
    # P2-R3-M07: initialize with -DASIO_STANDALONE=1 so macOS Bash 3.2 `set -u` never fails on empty array.
    local extra_defs=("-DASIO_STANDALONE=1")
    if [[ "$ASIO_INCLUDE_DIR" == "$SRC_DIR/tests/asio_mock/include" ]]; then
      extra_defs+=("-DSLUICE_ASIO_DISABLE_LEGACY_DEFERRED_ADAPTER=1")
    fi
    "$cxx_bin" -std=c++20 -O2 -Wall -Wextra -Wpedantic -Werror \
      "${extra_defs[@]}" -I"$reloc_prefix_dir/$custom_inc" -I"$ASIO_INCLUDE_DIR" \
      "$static_probe_src" "$installed_a" -pthread -o "$static_probe_bin"
    "$static_probe_bin"
  elif [[ "$shared_flag" == "ON" ]]; then
    echo "SKIP: test_abi_1_0_compat ELF runtime (non-Linux host; installed-header .o gate already ran)"
  fi
}

run_mode "shared" "ON"
run_mode "static" "OFF"

# Top-level explicit SLUICE_ENABLE_ASIO=ON with old ASIO_VERSION=102400 must FATAL_ERROR
# and NEVER silently succeed or fall back to a valid asio-config.cmake in CMAKE_PREFIX_PATH.
FAKE_TOP_OLD="$WORK_DIR/fake_top_old_asio"
mkdir -p "$FAKE_TOP_OLD/asio"
printf '#define ASIO_VERSION 102400\n' > "$FAKE_TOP_OLD/asio/version.hpp"
TOP_OLD_LOG="$WORK_DIR/top_old_asio.log"
if cmake -S "$SRC_DIR" -B "$WORK_DIR/top_old_asio_bld" \
    -DSLUICE_ENABLE_ASIO=ON -DSLUICE_BUILD_ASIO_TESTS=OFF -DSLUICE_BUILD_TESTS=OFF \
    -DSLUICE_ASIO_INCLUDE_DIR="$FAKE_TOP_OLD" \
    ${ASIO_PREFIX_DIR:+-DCMAKE_PREFIX_PATH="$ASIO_PREFIX_DIR"} >"$TOP_OLD_LOG" 2>&1; then
  echo "FAIL: top-level SLUICE_ENABLE_ASIO=ON unexpectedly accepted ASIO_VERSION=102400" >&2
  exit 1
fi
if ! grep -q "102400" "$TOP_OLD_LOG"; then
  echo "FAIL: top-level old ASIO_VERSION error missing 102400" >&2
  cat "$TOP_OLD_LOG" >&2
  exit 1
fi

# R5-P2-B01 + R6-P2-B01 build-tree neg 1..3: add_subdirectory(sluice) with cross-target
# wrapper(SYSTEM NEW)->headers(NEW;OLD), target SYSTEM=TRUE(new_h)+old_h, AND ordinary->IMPORTED
# sub-target MUST be rejected identically to install-tree!
BT_ASIO_STATUS="SKIP"
if [[ "$ENABLE_ASIO" == "ON" ]]; then
  BT_CROSS_SRC="$WORK_DIR/bt_r5_b01_cross_src"
  mkdir -p "$BT_CROSS_SRC"
  cat > "$BT_CROSS_SRC/CMakeLists.txt" <<EOF
cmake_minimum_required(VERSION 3.20)
project(bt_r5_b01_cross LANGUAGES C CXX)
add_library(headers INTERFACE)
target_include_directories(headers INTERFACE "$ASIO_INCLUDE_DIR" "$FAKE_TOP_OLD")
add_library(wrapper INTERFACE)
set_property(TARGET wrapper PROPERTY INTERFACE_SYSTEM_INCLUDE_DIRECTORIES "$ASIO_INCLUDE_DIR")
target_link_libraries(wrapper INTERFACE headers)
add_library(asio::asio ALIAS wrapper)
set(SLUICE_ENABLE_ASIO ON CACHE BOOL "" FORCE)
set(SLUICE_BUILD_TESTS OFF CACHE BOOL "" FORCE)
add_subdirectory("$SRC_DIR" sluice_sub)
EOF
  BT_CROSS_LOG="$WORK_DIR/bt_r5_b01_cross.log"
  if env -u SLUICE_ASIO_INCLUDE_DIR cmake -S "$BT_CROSS_SRC" -B "$WORK_DIR/bt_r5_b01_cross_bld" >"$BT_CROSS_LOG" 2>&1; then
    echo "FAIL: R5-P2-B01 build-tree cross-target wrapper(SYSTEM NEW)->headers(NEW;OLD) unexpectedly passed!" >&2
    exit 1
  fi
  if ! grep -qF "[SLUICE_ASIO_PROBE_VERSION_TOO_OLD]" "$BT_CROSS_LOG"; then
    echo "FAIL: R5-P2-B01 build-tree cross-target missing [SLUICE_ASIO_PROBE_VERSION_TOO_OLD]:" >&2
    cat "$BT_CROSS_LOG" >&2
    exit 1
  fi

  BT_TGTSYS_SRC="$WORK_DIR/bt_r6_b01_tgtsys_src"
  mkdir -p "$BT_TGTSYS_SRC"
  cat > "$BT_TGTSYS_SRC/CMakeLists.txt" <<EOF
cmake_minimum_required(VERSION 3.20)
project(bt_r6_b01_tgtsys LANGUAGES C CXX)
add_library(new_h INTERFACE)
target_include_directories(new_h INTERFACE "$ASIO_INCLUDE_DIR")
set_property(TARGET new_h PROPERTY SYSTEM TRUE)
add_library(old_h INTERFACE)
target_include_directories(old_h INTERFACE "$FAKE_TOP_OLD")
add_library(wrapper INTERFACE)
target_link_libraries(wrapper INTERFACE new_h old_h)
add_library(asio::asio ALIAS wrapper)
set(SLUICE_ENABLE_ASIO ON CACHE BOOL "" FORCE)
set(SLUICE_BUILD_TESTS OFF CACHE BOOL "" FORCE)
add_subdirectory("$SRC_DIR" sluice_sub)
EOF
  BT_TGTSYS_LOG="$WORK_DIR/bt_r6_b01_tgtsys.log"
  if env -u SLUICE_ASIO_INCLUDE_DIR cmake -S "$BT_TGTSYS_SRC" -B "$WORK_DIR/bt_r6_b01_tgtsys_bld" >"$BT_TGTSYS_LOG" 2>&1; then
    echo "FAIL: R6-P2-B01 build-tree target SYSTEM=TRUE(new_h)+old_h unexpectedly passed!" >&2
    exit 1
  fi
  if ! grep -qF "[SLUICE_ASIO_PROBE_VERSION_TOO_OLD]" "$BT_TGTSYS_LOG"; then
    echo "FAIL: R6-P2-B01 build-tree target SYSTEM=TRUE missing [SLUICE_ASIO_PROBE_VERSION_TOO_OLD]:" >&2
    cat "$BT_TGTSYS_LOG" >&2
    exit 1
  fi

  BT_IMP_SRC="$WORK_DIR/bt_r5_b01_imp_src"
  mkdir -p "$BT_IMP_SRC"
  cat > "$BT_IMP_SRC/CMakeLists.txt" <<EOF
cmake_minimum_required(VERSION 3.20)
project(bt_r5_b01_imp LANGUAGES C CXX)
add_library(imp_asio_sub INTERFACE IMPORTED)
set_target_properties(imp_asio_sub PROPERTIES INTERFACE_INCLUDE_DIRECTORIES "$ASIO_INCLUDE_DIR")
add_library(ord_root INTERFACE)
target_include_directories(ord_root INTERFACE "$ASIO_INCLUDE_DIR")
target_link_libraries(ord_root INTERFACE imp_asio_sub)
add_library(asio::asio ALIAS ord_root)
set(SLUICE_ENABLE_ASIO ON CACHE BOOL "" FORCE)
set(SLUICE_BUILD_TESTS OFF CACHE BOOL "" FORCE)
add_subdirectory("$SRC_DIR" sluice_sub)
EOF
  BT_IMP_LOG="$WORK_DIR/bt_r5_b01_imp.log"
  if env -u SLUICE_ASIO_INCLUDE_DIR cmake -S "$BT_IMP_SRC" -B "$WORK_DIR/bt_r5_b01_imp_bld" >"$BT_IMP_LOG" 2>&1; then
    echo "FAIL: R5-P2-B01 build-tree ordinary->IMPORTED sub-target unexpectedly passed!" >&2
    exit 1
  fi
  if ! grep -qF "imp_asio_sub" "$BT_IMP_LOG" || \
     ! grep -qF "SLUICE_ASIO_INCLUDE_DIR" "$BT_IMP_LOG"; then
    echo "FAIL: R5-P2-B01 build-tree ordinary->IMPORTED sub-target missing imp_asio_sub/SLUICE_ASIO_INCLUDE_DIR diagnostic:" >&2
    cat "$BT_IMP_LOG" >&2
    exit 1
  fi
  BT_ASIO_STATUS="PASS"
fi

# R6-P2-B04 helper: inspect exact final Ninja Release link command for a C99 example target,
# proving ZERO -fsanitize= flags AND that the C link driver (not CXX driver) is used.
verify_release_c99_link_cmd() {
  local bld="$1"
  local tgt="$2"
  local c_compiler cxx_compiler link_cmd
  c_compiler="$(grep '^CMAKE_C_COMPILER:FILEPATH=' "$bld/CMakeCache.txt" | cut -d= -f2-)"
  cxx_compiler="$(grep '^CMAKE_CXX_COMPILER:FILEPATH=' "$bld/CMakeCache.txt" | cut -d= -f2-)"
  link_cmd="$(ninja -C "$bld" -f build-Release.ninja -t commands "$tgt" | grep -E "[[:space:]]-o[[:space:]]+[^[:space:]]*${tgt}([[:space:]]|$)" | tail -n 1)"
  if [[ -z "$link_cmd" ]]; then
    echo "FAIL: R6-P2-B04 could not locate Release final link command for $tgt in $bld" >&2
    ninja -C "$bld" -f build-Release.ninja -t commands "$tgt" | tail -n 5 >&2
    exit 1
  fi
  if printf '%s\n' "$link_cmd" | grep -q -- "-fsanitize="; then
    echo "FAIL: R6-P2-B04 Release final link command for $tgt contains -fsanitize=: $link_cmd" >&2
    exit 1
  fi
  if [[ -n "$c_compiler" ]] && ! printf '%s\n' "$link_cmd" | grep -qF "$c_compiler"; then
    echo "FAIL: R6-P2-B04 Release final link command for $tgt did not use C driver ($c_compiler): $link_cmd" >&2
    exit 1
  fi
  if [[ -n "$cxx_compiler" && "$cxx_compiler" != "$c_compiler" ]] && \
     printf '%s\n' "$link_cmd" | grep -qF "$cxx_compiler"; then
    echo "FAIL: R6-P2-B04 Release final link command for $tgt unexpectedly used CXX driver ($cxx_compiler): $link_cmd" >&2
    exit 1
  fi
}

# R5-P2-B02/B03 & R6-P2-B02/B04: Ninja Multi-Config CONFIG / NOT / OR / unsupported genex + C99 UBSan regression
MC_STATUS="SKIP"
if command -v ninja >/dev/null 2>&1; then
  run_mc_genex_case() {
    local case_name="$1"
    local genex_opt="$2"
    local src_dir="$WORK_DIR/${case_name}_src"
    local bld_dir="$WORK_DIR/${case_name}_bld"
    mkdir -p "$src_dir"
    cat > "$src_dir/CMakeLists.txt" <<EOF
cmake_minimum_required(VERSION 3.20)
project(${case_name}_test LANGUAGES C CXX)
add_compile_options("${genex_opt}")
set(SLUICE_BUILD_TESTS ON CACHE BOOL "" FORCE)
set(SLUICE_BUILD_EXAMPLES ON CACHE BOOL "" FORCE)
set(SLUICE_ENABLE_ASIO OFF CACHE BOOL "" FORCE)
set(SLUICE_BUILD_ASIO_TESTS OFF CACHE BOOL "" FORCE)
set(SLUICE_BUILD_ASIO_MOCK_TESTS ON CACHE BOOL "" FORCE)
add_subdirectory("$SRC_DIR" sluice_sub)
get_target_property(_coro_opts test_v05_asio_upgrade_mock_cxx20 COMPILE_OPTIONS)
if(CMAKE_CXX_COMPILER_ID MATCHES "Clang")
  string(JOIN ";" _coro_str \${_coro_opts})
  string(FIND "\${_coro_str}" "\$<\$<CONFIG:Debug>:-fno-sanitize=function>" _dbg_pos)
  string(FIND "\${_coro_str}" "\$<\$<CONFIG:RelWithDebInfo>:-fno-sanitize=function>" _rwdi_pos)
  string(FIND "\${_coro_str}" "\$<\$<CONFIG:Release>:-fno-sanitize=function>" _rel_pos)
  if(_dbg_pos EQUAL -1)
    message(FATAL_ERROR "${case_name}: missing Debug -fno-sanitize=function on test_v05_asio_upgrade_mock_cxx20: \${_coro_str}")
  endif()
  if(_rwdi_pos EQUAL -1)
    message(FATAL_ERROR "${case_name}: missing RelWithDebInfo -fno-sanitize=function on test_v05_asio_upgrade_mock_cxx20: \${_coro_str}")
  endif()
  if(NOT _rel_pos EQUAL -1)
    message(FATAL_ERROR "${case_name}: Release unexpectedly inherited -fno-sanitize=function: \${_coro_str}")
  endif()
endif()
EOF
    if ! cmake -G "Ninja Multi-Config" -S "$src_dir" -B "$bld_dir" \
      -DCMAKE_CONFIGURATION_TYPES="Debug;RelWithDebInfo;Release" >"$WORK_DIR/${case_name}.log" 2>&1; then
      echo "FAIL: ${case_name} Ninja Multi-Config configure failed:" >&2
      cat "$WORK_DIR/${case_name}.log" >&2
      exit 1
    fi
    verify_release_c99_link_cmd "$bld_dir" example_c99_gate_lane_committer
    verify_release_c99_link_cmd "$bld_dir" example_c99_host_backpressure_cq
  }

  # 1) R5-P2-B02 + R6-P2-B04: semicolon multi-value $<CONFIG:Debug,RelWithDebInfo> WITHOUT add_link_options fallback
  run_mc_genex_case "mc_r5_b02_cfg" "\$<\$<CONFIG:Debug,RelWithDebInfo>:-fsanitize=undefined;-fno-omit-frame-pointer>"
  # 2) R6-P2-B02: $<NOT:$<CONFIG:Release>> MUST enable Debug & RelWithDebInfo and exclude Release!
  run_mc_genex_case "mc_r6_b02_not" "\$<\$<NOT:\$<CONFIG:Release>>:-fsanitize=undefined;-fno-omit-frame-pointer>"
  # 3) R6-P2-B02: $<OR:$<CONFIG:Debug>,$<CONFIG:RelWithDebInfo>> MUST enable BOTH Debug & RelWithDebInfo and exclude Release!
  run_mc_genex_case "mc_r6_b02_or" "\$<\$<OR:\$<CONFIG:Debug>,\$<CONFIG:RelWithDebInfo>>:-fsanitize=undefined;-fno-omit-frame-pointer>"

  # 4) R6-P2-B02 negative: unparseable sanitizer genex MUST fail closed with FATAL_ERROR (never guess!)
  MC_UNSUP_SRC="$WORK_DIR/mc_r6_b02_unsup_src"
  MC_UNSUP_BLD="$WORK_DIR/mc_r6_b02_unsup_bld"
  mkdir -p "$MC_UNSUP_SRC"
  cat > "$MC_UNSUP_SRC/CMakeLists.txt" <<EOF
cmake_minimum_required(VERSION 3.20)
project(mc_r6_b02_unsup_test LANGUAGES C CXX)
add_compile_options("\$<\$<AND:\$<COMPILE_LANGUAGE:CXX>,\$<CONFIG:Debug>>:-fsanitize=undefined>")
set(SLUICE_BUILD_TESTS ON CACHE BOOL "" FORCE)
set(SLUICE_BUILD_EXAMPLES OFF CACHE BOOL "" FORCE)
set(SLUICE_ENABLE_ASIO OFF CACHE BOOL "" FORCE)
set(SLUICE_BUILD_ASIO_TESTS OFF CACHE BOOL "" FORCE)
set(SLUICE_BUILD_ASIO_MOCK_TESTS ON CACHE BOOL "" FORCE)
add_subdirectory("$SRC_DIR" sluice_sub)
EOF
  if cmake -G "Ninja Multi-Config" -S "$MC_UNSUP_SRC" -B "$MC_UNSUP_BLD" \
    -DCMAKE_CONFIGURATION_TYPES="Debug;Release" >"$WORK_DIR/mc_r6_b02_unsup.log" 2>&1; then
    echo "FAIL: R6-P2-B02 unsupported sanitizer genex unexpectedly passed configure!" >&2
    exit 1
  fi
  if ! grep -qF "cannot statically evaluate sanitizer generator expression" "$WORK_DIR/mc_r6_b02_unsup.log"; then
    echo "FAIL: R6-P2-B02 unsupported sanitizer genex failed without expected FATAL_ERROR:" >&2
    cat "$WORK_DIR/mc_r6_b02_unsup.log" >&2
    exit 1
  fi

  # R5-P2-B03 + R6-P2-B04: Verify Ninja Multi-Config with CMAKE_CXX_FLAGS_DEBUG=-fsanitize=undefined ONLY
  # actually builds & runs BOTH C99 examples in Debug AND Release, keeping Release pure C with 0 sanitizer!
  MC_B03_BLD="$WORK_DIR/mc_r5_b03_bld"
  if ! cmake -G "Ninja Multi-Config" -S "$SRC_DIR" -B "$MC_B03_BLD" \
    -DCMAKE_CONFIGURATION_TYPES="Debug;Release" \
    -DCMAKE_CXX_FLAGS_DEBUG="-fsanitize=undefined" \
    -DSLUICE_BUILD_SHARED=ON \
    -DSLUICE_BUILD_TESTS=OFF \
    -DSLUICE_BUILD_EXAMPLES=ON >"$WORK_DIR/mc_r5_b03_cfg.log" 2>&1; then
    echo "FAIL: R5-P2-B03 Ninja Multi-Config configure failed:" >&2
    cat "$WORK_DIR/mc_r5_b03_cfg.log" >&2
    exit 1
  fi
  if ! cmake --build "$MC_B03_BLD" --config Debug --target example_c99_gate_lane_committer example_c99_host_backpressure_cq -j 4 >"$WORK_DIR/mc_r5_b03_dbg.log" 2>&1; then
    echo "FAIL: R5-P2-B03 Ninja Multi-Config Debug build failed:" >&2
    cat "$WORK_DIR/mc_r5_b03_dbg.log" >&2
    exit 1
  fi
  if ! cmake --build "$MC_B03_BLD" --config Release --target example_c99_gate_lane_committer example_c99_host_backpressure_cq -j 4 >"$WORK_DIR/mc_r5_b03_rel.log" 2>&1; then
    echo "FAIL: R5-P2-B03 Ninja Multi-Config Release build failed:" >&2
    cat "$WORK_DIR/mc_r5_b03_rel.log" >&2
    exit 1
  fi
  verify_release_c99_link_cmd "$MC_B03_BLD" example_c99_gate_lane_committer
  verify_release_c99_link_cmd "$MC_B03_BLD" example_c99_host_backpressure_cq
  "$MC_B03_BLD/Debug/example_c99_gate_lane_committer" >/dev/null
  "$MC_B03_BLD/Debug/example_c99_host_backpressure_cq" >/dev/null
  "$MC_B03_BLD/Release/example_c99_gate_lane_committer" >/dev/null
  "$MC_B03_BLD/Release/example_c99_host_backpressure_cq" >/dev/null
  MC_STATUS="PASS"
fi

FC_STATUS="SKIP"
if [[ "$RUN_FETCHCONTENT" == "ON" ]]; then
  echo "=== [FetchContent offline smoke + BUILD_SHARED_LIBS interop] ==="
  FC_BLD="$WORK_DIR/fetchcontent_smoke_bld"
  cmake -S "$FETCHCONTENT_SMOKE_DIR" -B "$FC_BLD" \
    -DCMAKE_BUILD_TYPE=Release \
    -DBUILD_SHARED_LIBS=OFF \
    -DSLUICE_SRC_DIR="$SRC_DIR"
  cmake --build "$FC_BLD" -j"$JOBS"
  "$FC_BLD/fetchcontent_smoke"

  # Fresh BUILD_SHARED_LIBS=OFF -> SLUICE_BUILD_SHARED=OFF; explicit override wins.
  BSL_OFF_BLD="$WORK_DIR/bsl_off_bld"
  cmake -S "$SRC_DIR" -B "$BSL_OFF_BLD" -DBUILD_SHARED_LIBS=OFF -DSLUICE_BUILD_TESTS=OFF >/dev/null
  if ! grep -q '^SLUICE_BUILD_SHARED:BOOL=OFF$' "$BSL_OFF_BLD/CMakeCache.txt"; then
    echo "FAIL: fresh -DBUILD_SHARED_LIBS=OFF did not default SLUICE_BUILD_SHARED=OFF" >&2
    exit 1
  fi
  BSL_OVR_BLD="$WORK_DIR/bsl_ovr_bld"
  cmake -S "$SRC_DIR" -B "$BSL_OVR_BLD" -DBUILD_SHARED_LIBS=OFF -DSLUICE_BUILD_SHARED=ON -DSLUICE_BUILD_TESTS=OFF >/dev/null
  if ! grep -q '^SLUICE_BUILD_SHARED:BOOL=ON$' "$BSL_OVR_BLD/CMakeCache.txt"; then
    echo "FAIL: explicit -DSLUICE_BUILD_SHARED=ON did not override -DBUILD_SHARED_LIBS=OFF" >&2
    exit 1
  fi
  FC_STATUS="PASS"
fi

CXXMOD_STATUS="SKIP"
if [[ "$RUN_CXX_MODULES" == "ON" ]]; then
  if ! command -v ninja >/dev/null 2>&1; then
    echo "FAIL: --with-cxx-modules requires ninja in PATH" >&2
    exit 1
  fi
  CXXMOD_MODULES_CSV="${MODULES_CSV:-telemetry,micro,net,coro_ext,control,ipc}"
  for no_exc in OFF ON; do
    echo "=== [C++20 External find_package 8-Module Gate (NO_EXCEPTIONS=${no_exc}, MODULES=${CXXMOD_MODULES_CSV})] ==="
    cxxmod_tag="cxxmod_noexc_${no_exc}"
    cxxmod_bld="$WORK_DIR/${cxxmod_tag}_sluice_bld"
    cxxmod_pfx="$WORK_DIR/${cxxmod_tag}_install_prefix"
    cxxmod_cons_src="$WORK_DIR/${cxxmod_tag}_consumer_src"
    cxxmod_cons_bld="$WORK_DIR/${cxxmod_tag}_consumer_bld"

    cxxmod_cmake_args=(
      "-G" "Ninja"
      "-DCMAKE_BUILD_TYPE=Release"
      "-DSLUICE_BUILD_SHARED=ON"
      "-DSLUICE_BUILD_TESTS=OFF"
      "-DSLUICE_BUILD_EXAMPLES=OFF"
      "-DSLUICE_BUILD_BENCHMARKS=OFF"
      "-DSLUICE_BUILD_PYTHON=OFF"
      "-DSLUICE_INSTALL=ON"
      "-DSLUICE_BUILD_CXX_MODULES=ON"
      "-DSLUICE_CXX_MODULES_NO_EXCEPTIONS=${no_exc}"
      "-DCMAKE_INSTALL_PREFIX=${cxxmod_pfx}"
    )
    if [[ -n "${CMAKE_CXX_COMPILER_CLANG_SCAN_DEPS:-}" ]]; then
      cxxmod_cmake_args+=("-DCMAKE_CXX_COMPILER_CLANG_SCAN_DEPS=${CMAKE_CXX_COMPILER_CLANG_SCAN_DEPS}")
    fi

    cxxmod_components=("module" "module_coro")
    cxxmod_link_targets=("Sluice::module" "Sluice::module_coro")
    cxxmod_defs=()
    for mod in $KNOWN_MODULES; do
      upper="$(mod_upper "$mod")"
      if csv_contains_mod "$CXXMOD_MODULES_CSV" "$mod"; then
        cxxmod_cmake_args+=("-DSLUICE_BUILD_MODULE_${upper}=ON")
        cxxmod_components+=("module_${mod}")
        cxxmod_link_targets+=("Sluice::module_${mod}")
        cxxmod_defs+=("SLUICE_MOD_HAS_${upper}=1")
      else
        cxxmod_cmake_args+=("-DSLUICE_BUILD_MODULE_${upper}=OFF")
      fi
    done

    cmake -S "$SRC_DIR" -B "$cxxmod_bld" "${cxxmod_cmake_args[@]}"
    cmake --build "$cxxmod_bld" -j"$JOBS"
    cmake --install "$cxxmod_bld"

    # Verify non-overlapping CXX_MODULES_DIRECTORY layout in installed CMake package.
    cxxmod_cmake_dir=""
    if [[ -d "$cxxmod_pfx/lib/cmake/Sluice" ]]; then
      cxxmod_cmake_dir="$cxxmod_pfx/lib/cmake/Sluice"
    elif [[ -d "$cxxmod_pfx/lib64/cmake/Sluice" ]]; then
      cxxmod_cmake_dir="$cxxmod_pfx/lib64/cmake/Sluice"
    else
      echo "FAIL: installed CMake package directory missing under $cxxmod_pfx" >&2
      exit 1
    fi
    if [[ ! -d "$cxxmod_cmake_dir/cxx-modules/core" ]]; then
      echo "FAIL: missing installed cxx-modules/core directory under $cxxmod_cmake_dir" >&2
      exit 1
    fi
    for mod in $KNOWN_MODULES; do
      if csv_contains_mod "$CXXMOD_MODULES_CSV" "$mod"; then
        if [[ ! -d "$cxxmod_cmake_dir/cxx-modules/module_${mod}" ]]; then
          echo "FAIL: missing installed cxx-modules/module_${mod} directory under $cxxmod_cmake_dir" >&2
          exit 1
        fi
      fi
    done

    mkdir -p "$cxxmod_cons_src"
    cp "$SRC_DIR/tests/test_v150_cxx20_all_modules.cc" "$cxxmod_cons_src/main.cc"
    cat > "$cxxmod_cons_src/CMakeLists.txt" <<EOF
cmake_minimum_required(VERSION 3.28)
project(sluice_ext_cxxmod_consumer LANGUAGES C CXX)
find_package(Sluice CONFIG REQUIRED COMPONENTS ${cxxmod_components[*]})
add_executable(ext_cxxmod_all main.cc)
target_link_libraries(ext_cxxmod_all PRIVATE ${cxxmod_link_targets[*]})
target_compile_definitions(ext_cxxmod_all PRIVATE ${cxxmod_defs[*]})
set_target_properties(ext_cxxmod_all PROPERTIES
    CXX_STANDARD 20
    CXX_STANDARD_REQUIRED ON
    CXX_EXTENSIONS OFF
    CXX_SCAN_FOR_MODULES ON
)
EOF
    cons_cmake_args=(
      "-G" "Ninja"
      "-DCMAKE_BUILD_TYPE=Release"
      "-DCMAKE_PREFIX_PATH=${cxxmod_pfx}"
      "-DCMAKE_BUILD_RPATH=${cxxmod_pfx}/lib;${cxxmod_pfx}/lib64"
    )
    if [[ -n "${CMAKE_CXX_COMPILER_CLANG_SCAN_DEPS:-}" ]]; then
      cons_cmake_args+=("-DCMAKE_CXX_COMPILER_CLANG_SCAN_DEPS=${CMAKE_CXX_COMPILER_CLANG_SCAN_DEPS}")
    fi
    cmake -S "$cxxmod_cons_src" -B "$cxxmod_cons_bld" "${cons_cmake_args[@]}"
    cmake --build "$cxxmod_cons_bld" -j"$JOBS"

    cxxmod_lib_path="${cxxmod_pfx}/lib:${cxxmod_pfx}/lib64"
    LD_LIBRARY_PATH="${cxxmod_lib_path}${LD_LIBRARY_PATH:+:$LD_LIBRARY_PATH}" \
    DYLD_LIBRARY_PATH="${cxxmod_lib_path}${DYLD_LIBRARY_PATH:+:$DYLD_LIBRARY_PATH}" \
      "$cxxmod_cons_bld/ext_cxxmod_all"
  done
  CXXMOD_STATUS="PASS"
fi

echo "test_install_package passed (shared+static+relocated+pureC+zero-probe=PASS; modules=${MODULES_CSV:-OFF}; cxx-modules=${CXXMOD_STATUS}; fetchcontent=${FC_STATUS}; build-tree-asio=${BT_ASIO_STATUS}; multi-config-genex-c99=${MC_STATUS})"
