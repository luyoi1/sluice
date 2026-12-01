#!/usr/bin/env bash
set -euo pipefail

# Packaging verification script:
# 1. Configures, builds, and installs Sluice to a temporary prefix (both Shared and Static).
# 2. Configures, builds, and runs tests/packaging/consumer_test via find_package(Sluice CONFIG REQUIRED).
# NOTE: Never uses rm -rf; cleanup relies strictly on Python shutil.rmtree.

SCRIPT_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
SRC_DIR="$(cd "$SCRIPT_DIR/../.." && pwd)"
CONSUMER_DIR="$SRC_DIR/tests/packaging/consumer_test"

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

run_mode() {
  local mode="$1"
  local shared_flag="$2"
  local mode_dir="$WORK_DIR/$mode"
  local sluice_bld="$mode_dir/sluice_build"
  local prefix_dir="$mode_dir/install_prefix"
  local cons_bld="$mode_dir/consumer_build"

  echo "=== [Packaging Test: $mode (SLUICE_BUILD_SHARED=$shared_flag, ENABLE_ASIO=$ENABLE_ASIO)] ==="

  cmake -S "$SRC_DIR" -B "$sluice_bld" \
    -DCMAKE_BUILD_TYPE=Release \
    -DSLUICE_BUILD_SHARED="$shared_flag" \
    -DSLUICE_BUILD_TESTS=OFF \
    -DSLUICE_BUILD_EXAMPLES=OFF \
    -DCMAKE_INSTALL_PREFIX="$prefix_dir"

  cmake --build "$sluice_bld" -j"$JOBS"
  cmake --install "$sluice_bld"

  local prefix_arg="$prefix_dir"
  if [[ -n "$EXTRA_PREFIX_PATH" ]]; then
    prefix_arg="$prefix_dir;$EXTRA_PREFIX_PATH"
  fi

  cmake -S "$CONSUMER_DIR" -B "$cons_bld" \
    -DCMAKE_BUILD_TYPE=Release \
    -DCMAKE_PREFIX_PATH="$prefix_arg" \
    -DENABLE_ASIO="$ENABLE_ASIO"

  cmake --build "$cons_bld" -j"$JOBS"

  local lib_path="$prefix_dir/lib:$prefix_dir/lib64"
  LD_LIBRARY_PATH="$lib_path${LD_LIBRARY_PATH:+:$LD_LIBRARY_PATH}" \
  DYLD_LIBRARY_PATH="$lib_path${DYLD_LIBRARY_PATH:+:$DYLD_LIBRARY_PATH}" \
    "$cons_bld/consumer_c99"

  LD_LIBRARY_PATH="$lib_path${LD_LIBRARY_PATH:+:$LD_LIBRARY_PATH}" \
  DYLD_LIBRARY_PATH="$lib_path${DYLD_LIBRARY_PATH:+:$DYLD_LIBRARY_PATH}" \
    "$cons_bld/consumer_cxx17"

  if [[ "$ENABLE_ASIO" == "ON" ]]; then
    LD_LIBRARY_PATH="$lib_path${LD_LIBRARY_PATH:+:$LD_LIBRARY_PATH}" \
    DYLD_LIBRARY_PATH="$lib_path${DYLD_LIBRARY_PATH:+:$DYLD_LIBRARY_PATH}" \
      "$cons_bld/consumer_asio"
  fi

  if [[ "$shared_flag" == "ON" ]] && [[ "$(uname -s)" == "Linux" ]]; then
    local installed_so=""
    if [[ -f "$prefix_dir/lib/libsluice.so.0" ]]; then
      installed_so="$prefix_dir/lib/libsluice.so.0"
    elif [[ -f "$prefix_dir/lib64/libsluice.so.0" ]]; then
      installed_so="$prefix_dir/lib64/libsluice.so.0"
    fi
    if [[ -z "$installed_so" ]]; then
      echo "Installed libsluice.so.0 not found under $prefix_dir" >&2
      return 1
    fi
    echo "Running SLUICE_1.0 -> SLUICE_1.1 compat check against $installed_so (frozen v1.0 header)"
    bash "$SCRIPT_DIR/test_abi_1_0_compat.sh" "$installed_so"
  elif [[ "$shared_flag" == "ON" ]]; then
    echo "SKIP: test_abi_1_0_compat (non-Linux host)"
  fi
}

run_mode "shared" "ON"
run_mode "static" "OFF"

echo "test_install_package passed (shared + static)"
