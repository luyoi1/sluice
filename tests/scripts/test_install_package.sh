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

ENABLE_ASIO="${SLUICE_TEST_INSTALL_ASIO:-OFF}"
EXTRA_PREFIX_PATH="${CMAKE_PREFIX_PATH:-}"

while [[ $# -gt 0 ]]; do
  case "$1" in
    --with-asio)
      ENABLE_ASIO="ON"
      shift
      ;;
    --asio-prefix)
      ENABLE_ASIO="ON"
      EXTRA_PREFIX_PATH="${2}${EXTRA_PREFIX_PATH:+;$EXTRA_PREFIX_PATH}"
      shift 2
      ;;
    *)
      echo "Unknown option: $1" >&2
      exit 2
      ;;
  esac
done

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

  run_pkg_config_check "$tag" "$shared_flag" "$prefix_dir" "$expected_incdir"
}

run_mode() {
  local mode="$1"
  local shared_flag="$2"
  local mode_dir="$WORK_DIR/$mode"
  local sluice_bld="$mode_dir/sluice_build"
  local prefix_dir="$mode_dir/install_prefix"
  local reloc_prefix_dir="$mode_dir/relocated_prefix"
  local custom_inc="include/sluice_custom"

  echo "=== [Packaging Test: $mode (SLUICE_BUILD_SHARED=$shared_flag, ENABLE_ASIO=$ENABLE_ASIO)] ==="

  cmake -S "$SRC_DIR" -B "$sluice_bld" \
    -DCMAKE_BUILD_TYPE=Release \
    -DSLUICE_BUILD_SHARED="$shared_flag" \
    -DSLUICE_BUILD_TESTS=OFF \
    -DSLUICE_BUILD_EXAMPLES=OFF \
    -DCMAKE_INSTALL_INCLUDEDIR="$custom_inc" \
    -DCMAKE_INSTALL_PREFIX="$prefix_dir"

  cmake --build "$sluice_bld" -j"$JOBS"
  cmake --install "$sluice_bld"

  # Verify custom CMAKE_INSTALL_INCLUDEDIR took effect
  if [[ ! -f "$prefix_dir/$custom_inc/sluice/cxx.hpp" ]]; then
    echo "Custom CMAKE_INSTALL_INCLUDEDIR missing sluice/cxx.hpp: $prefix_dir/$custom_inc" >&2
    return 1
  fi

  verify_consumers_against_prefix "${mode}_orig" "$shared_flag" "$prefix_dir" "$prefix_dir/$custom_inc"

  # Relocate install using `cmake --install --prefix` to a different directory
  cmake --install "$sluice_bld" --prefix "$reloc_prefix_dir"
  verify_consumers_against_prefix "${mode}_reloc" "$shared_flag" "$reloc_prefix_dir" "$reloc_prefix_dir/$custom_inc"

  if [[ "$shared_flag" == "ON" ]] && [[ "$(uname -s)" == "Linux" ]]; then
    local installed_so=""
    if [[ -f "$reloc_prefix_dir/lib/libsluice.so.0" ]]; then
      installed_so="$reloc_prefix_dir/lib/libsluice.so.0"
    elif [[ -f "$reloc_prefix_dir/lib64/libsluice.so.0" ]]; then
      installed_so="$reloc_prefix_dir/lib64/libsluice.so.0"
    fi
    if [[ -z "$installed_so" ]]; then
      echo "Installed libsluice.so.0 not found under $reloc_prefix_dir" >&2
      return 1
    fi
    echo "Running SLUICE_1.0 -> SLUICE_1.3 compat check against $installed_so (frozen v1.0 header)"
    bash "$SCRIPT_DIR/test_abi_1_0_compat.sh" "$installed_so"
  elif [[ "$shared_flag" == "ON" ]]; then
    echo "SKIP: test_abi_1_0_compat (non-Linux host)"
  fi
}

run_mode "shared" "ON"
run_mode "static" "OFF"

echo "test_install_package passed (shared + static + relocated prefix + pure C)"
