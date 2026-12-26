#!/usr/bin/env bash
# Out-of-tree C/C++ code coverage runner for Sluice core (`src/core/`, `src/capi/`).
#
# Builds exclusively in /tmp/sluice-cov-build (never writing .gcno/.gcda/.gcov
# artifacts into the repository), runs core test suites, and prints a concise
# per-file and total line-coverage summary using gcovr, gcov, or llvm-cov.
#
# Usage:
#   tools/run_coverage.sh [options]
#
# Options:
#   --build-dir <dir>   Out-of-tree build directory (default: /tmp/sluice-cov-build)
#   --jobs <N>          Parallel build jobs (default: 2)
#   --tool <mode>       Coverage backend: auto | gcovr | gcov | llvm-cov (default: auto)
#   --regex <pattern>   Custom CTest -R regex (builds all test targets)
#   --all               Build & run all CTest targets (excluding audit_symbols)
#   --include-modules   Enable all 6 opt-in modules and include modules/ in coverage summary
#   --include-headers   Include public C++ headers (include/sluice/cxx/) in coverage summary
#   --clean             Remove build directory after printing summary
#   -h, --help          Show this help text

set -euo pipefail

SCRIPT_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
REPO_ROOT="$(cd "${SCRIPT_DIR}/.." && pwd)"

BUILD_DIR="${BUILD_DIR:-/tmp/sluice-cov-build}"
JOBS="${JOBS:-2}"
TOOL="auto"
CUSTOM_REGEX=""
RUN_ALL=0
INCLUDE_MODULES=0
INCLUDE_HEADERS=0
CLEAN_AFTER=0

CORE_TEST_TARGETS=(
    test_c_abi_compat
    test_abi_layout_golden
    test_week1_core
    test_week2_primitives
    test_v02_features
    test_v03_c99_cq
    test_v03_l0_features
    test_p1_deadline_rbtree
    test_v04_wave1_core
    test_v06_sluice15_core
    test_v07_opt1_opt4
    test_v07_opt2_cancel_table
    test_v07_opt3_engine_wakeup
    test_v08_sluice16_trace_core
    test_v08_c99_trace
    test_v08_core_vuln_fixes
    test_v09_sluice17_core
    test_v09_c99_timer_stats
    test_v013_c99_window_watch
    test_v013_committer_window_watch
    test_v013_oom_fault_injection
    test_v110_c99_sluice_1_9
    test_v110_cxx_sluice_1_9
    test_v120_core_scalability
    test_v130_sluice_1_10_c99
    test_v130_sluice_1_10
    test_v130_abi_v19_compat
    test_cq_dispatcher_sharded
    test_cq_dispatcher_sharded_noexcept
)

usage() {
    sed -n '2,20p' "${BASH_SOURCE[0]}" | sed 's/^# \{0,1\}//'
}

while [[ $# -gt 0 ]]; do
    case "$1" in
        --build-dir)
            if [[ $# -lt 2 || -z "$2" ]]; then
                echo "ERROR: --build-dir requires a non-empty path" >&2
                exit 2
            fi
            BUILD_DIR="$2"
            shift 2
            ;;
        --jobs|-j)
            JOBS="$2"
            shift 2
            ;;
        --tool)
            TOOL="$2"
            shift 2
            ;;
        --regex)
            CUSTOM_REGEX="$2"
            shift 2
            ;;
        --all)
            RUN_ALL=1
            shift
            ;;
        --include-modules)
            INCLUDE_MODULES=1
            shift
            ;;
        --include-headers)
            INCLUDE_HEADERS=1
            shift
            ;;
        --clean)
            CLEAN_AFTER=1
            shift
            ;;
        -h|--help)
            usage
            exit 0
            ;;
        *)
            echo "ERROR: unknown option: $1" >&2
            usage >&2
            exit 2
            ;;
    esac
done

if [[ -z "${BUILD_DIR}" ]]; then
    echo "ERROR: --build-dir must be a non-empty out-of-tree path" >&2
    exit 2
fi
CANON_REPO_ROOT="$(python3 -c 'import os, sys; print(os.path.realpath(sys.argv[1]))' "${REPO_ROOT}")"
CANON_BUILD_DIR="$(python3 -c 'import os, sys; print(os.path.realpath(sys.argv[1]))' "${BUILD_DIR}")"
if [[ "${CANON_BUILD_DIR}" == "/" ]]; then
    echo "ERROR: --build-dir must not be the filesystem root '/'" >&2
    exit 2
fi
case "${CANON_BUILD_DIR}" in
    "${CANON_REPO_ROOT}"|"${CANON_REPO_ROOT}"/*)
        echo "ERROR: --build-dir must be out-of-tree (outside ${CANON_REPO_ROOT})" >&2
        exit 2
        ;;
esac
BUILD_DIR="${CANON_BUILD_DIR}"

if [[ "${CLEAN_AFTER}" -eq 1 ]]; then
    trap 'rm -rf "${BUILD_DIR}"' EXIT
fi

if [[ "${TOOL}" == "auto" ]]; then
    if command -v gcovr >/dev/null 2>&1; then
        TOOL="gcovr"
    elif command -v gcov >/dev/null 2>&1; then
        TOOL="gcov"
    elif command -v llvm-cov >/dev/null 2>&1 && command -v llvm-profdata >/dev/null 2>&1; then
        TOOL="llvm-cov"
    else
        echo "ERROR: none of gcovr, gcov, or llvm-cov+llvm-profdata found on PATH" >&2
        exit 1
    fi
fi

CMAKE_GEN_ARGS=()
if command -v ninja >/dev/null 2>&1; then
    CMAKE_GEN_ARGS=(-G Ninja)
fi

CMAKE_EXTRA_ARGS=()
if [[ "${TOOL}" == "llvm-cov" ]]; then
    if ! command -v clang++ >/dev/null 2>&1 || ! command -v clang >/dev/null 2>&1; then
        echo "ERROR: --tool llvm-cov requires clang and clang++ on PATH" >&2
        exit 1
    fi
    COV_FLAGS="-O0 -g -fprofile-instr-generate -fcoverage-mapping"
    CMAKE_EXTRA_ARGS+=(
        -DCMAKE_C_COMPILER=clang
        -DCMAKE_CXX_COMPILER=clang++
    )
else
    COV_FLAGS="-O0 -g --coverage"
fi

if [[ "${INCLUDE_MODULES}" -eq 1 ]]; then
    CMAKE_EXTRA_ARGS+=(
        -DSLUICE_BUILD_MODULE_MICRO=ON
        -DSLUICE_BUILD_MODULE_NET=ON
        -DSLUICE_BUILD_MODULE_TELEMETRY=ON
        -DSLUICE_BUILD_MODULE_CORO_EXT=ON
        -DSLUICE_BUILD_MODULE_CONTROL=ON
        -DSLUICE_BUILD_MODULE_IPC=ON
    )
fi

echo "==> Configuring out-of-tree coverage build in ${BUILD_DIR} (tool=${TOOL}, jobs=${JOBS}, modules=${INCLUDE_MODULES}, headers=${INCLUDE_HEADERS})"
cmake -S "${REPO_ROOT}" -B "${BUILD_DIR}" "${CMAKE_GEN_ARGS[@]}" \
    -DCMAKE_BUILD_TYPE=Debug \
    -DSLUICE_BUILD_SHARED=ON \
    -DSLUICE_BUILD_TESTS=ON \
    -DSLUICE_BUILD_EXAMPLES=OFF \
    -DSLUICE_BUILD_BENCHMARKS=OFF \
    -DCMAKE_C_FLAGS="${COV_FLAGS}" \
    -DCMAKE_CXX_FLAGS="${COV_FLAGS}" \
    -DCMAKE_EXE_LINKER_FLAGS="${COV_FLAGS}" \
    -DCMAKE_SHARED_LINKER_FLAGS="${COV_FLAGS}" \
    "${CMAKE_EXTRA_ARGS[@]}"

if [[ "${RUN_ALL}" -eq 1 || "${INCLUDE_MODULES}" -eq 1 || -n "${CUSTOM_REGEX}" ]]; then
    echo "==> Building all test targets (-j${JOBS})"
    cmake --build "${BUILD_DIR}" -j "${JOBS}"
else
    echo "==> Building sluice + ${#CORE_TEST_TARGETS[@]} core test targets (-j${JOBS})"
    cmake --build "${BUILD_DIR}" --target sluice "${CORE_TEST_TARGETS[@]}" -j "${JOBS}"
fi

# Clear stale counters from prior runs in the same BUILD_DIR.
find "${BUILD_DIR}" -type f \( -name '*.gcda' -o -name '*.profraw' \) -delete

CTEST_ARGS=(--test-dir "${BUILD_DIR}" --output-on-failure -j "${JOBS}")
if [[ -n "${CUSTOM_REGEX}" ]]; then
    CTEST_ARGS+=(-R "${CUSTOM_REGEX}")
elif [[ "${RUN_ALL}" -eq 1 || "${INCLUDE_MODULES}" -eq 1 ]]; then
    # audit_symbols checks clean .bss/.data, which coverage counters intentionally populate.
    CTEST_ARGS+=(-E '^audit_symbols$')
else
    CORE_REGEX="^($(IFS='|'; echo "${CORE_TEST_TARGETS[*]}"))$"
    CTEST_ARGS+=(-R "${CORE_REGEX}")
fi

echo "==> Running tests"
if [[ "${TOOL}" == "llvm-cov" ]]; then
    export LLVM_PROFILE_FILE="${BUILD_DIR}/profraw/sluice-%p-%m.profraw"
    mkdir -p "${BUILD_DIR}/profraw"
fi
ctest "${CTEST_ARGS[@]}"

SCOPE_LABEL="src/"
if [[ "${INCLUDE_HEADERS}" -eq 1 && "${INCLUDE_MODULES}" -eq 1 ]]; then
    SCOPE_LABEL="src/ + include/sluice/cxx/ + modules/"
elif [[ "${INCLUDE_HEADERS}" -eq 1 ]]; then
    SCOPE_LABEL="src/ + include/sluice/cxx/"
elif [[ "${INCLUDE_MODULES}" -eq 1 ]]; then
    SCOPE_LABEL="src/ + modules/"
fi

echo ""
echo "==> Coverage Summary (${TOOL}; scope=${SCOPE_LABEL})"
if [[ "${TOOL}" == "gcovr" ]]; then
    GCOVR_ARGS=(
        --root "${REPO_ROOT}"
        --filter "${REPO_ROOT}/src/"
        --exclude-unreachable-branches
        --exclude-throw-branches
    )
    if [[ "${INCLUDE_HEADERS}" -eq 1 ]]; then
        GCOVR_ARGS+=(--filter "${REPO_ROOT}/include/sluice/cxx/")
    fi
    if [[ "${INCLUDE_MODULES}" -eq 1 ]]; then
        GCOVR_ARGS+=(
            --filter "${REPO_ROOT}/modules/"
            --exclude "${REPO_ROOT}/modules/.*/(tests|benchmarks|fuzz)/"
        )
    fi
    gcovr "${GCOVR_ARGS[@]}" "${BUILD_DIR}"
elif [[ "${TOOL}" == "llvm-cov" ]]; then
    PROFDATA="${BUILD_DIR}/sluice.profdata"
    llvm-profdata merge -sparse "${BUILD_DIR}"/profraw/*.profraw -o "${PROFDATA}"
    LIB_BIN="$(find "${BUILD_DIR}" -maxdepth 1 -type f \( -name 'libsluice.so*' -o -name 'libsluice*.dylib' \) | head -n 1)"
    LLVM_COV_OBJS=()
    if [[ "${INCLUDE_MODULES}" -eq 1 ]]; then
        while IFS= read -r mod_lib; do
            [[ -n "${mod_lib}" ]] && LLVM_COV_OBJS+=(-object "${mod_lib}")
        done < <(find "${BUILD_DIR}/modules" -type f \( -name 'libsluice_*.so*' -o -name 'libsluice_*.dylib' \) 2>/dev/null | sort)
    fi
    LLVM_COV_SRCS=("${REPO_ROOT}/src")
    if [[ "${INCLUDE_HEADERS}" -eq 1 ]]; then
        LLVM_COV_SRCS+=("${REPO_ROOT}/include/sluice/cxx")
    fi
    if [[ "${INCLUDE_MODULES}" -eq 1 ]]; then
        LLVM_COV_SRCS+=("${REPO_ROOT}/modules")
    fi
    llvm-cov report "${LIB_BIN}" "${LLVM_COV_OBJS[@]}" \
        -instr-profile="${PROFDATA}" \
        -ignore-filename-regex='modules/.*/(tests|benchmarks|fuzz)/' \
        "${LLVM_COV_SRCS[@]}"
else
    GCOV_DIR="${BUILD_DIR}/gcov_out"
    rm -rf "${GCOV_DIR}"
    mkdir -p "${GCOV_DIR}"

    python3 - "${REPO_ROOT}" "${BUILD_DIR}" "${GCOV_DIR}" "${INCLUDE_MODULES}" "${INCLUDE_HEADERS}" "${SCOPE_LABEL}" <<'PY'
import json
import pathlib
import subprocess
import sys

repo_root = pathlib.Path(sys.argv[1]).resolve()
build_dir = pathlib.Path(sys.argv[2]).resolve()
gcov_dir = pathlib.Path(sys.argv[3]).resolve()
include_modules = sys.argv[4] == "1"
include_headers = sys.argv[5] == "1"
scope_label = sys.argv[6]

if include_modules or include_headers:
    gcno_files = sorted(build_dir.rglob("*.gcno"))
else:
    obj_root = build_dir / "CMakeFiles" / "sluice.dir" / "src"
    gcno_files = sorted(obj_root.rglob("*.gcno"))
if not gcno_files:
    print(f"ERROR: no .gcno files found under {build_dir}", file=sys.stderr)
    sys.exit(1)

# Map repo-relative path -> {line_number: max_count_across_TUs}
file_lines: dict[str, dict[int, int]] = {}

def norm_src_rel(raw_path: str) -> str | None:
    p = pathlib.Path(raw_path)
    p = (build_dir / p).resolve() if not p.is_absolute() else p.resolve()
    try:
        rel = p.relative_to(repo_root).as_posix()
    except ValueError:
        return None
    if rel.startswith("src/"):
        return rel
    if include_headers and rel.startswith("include/sluice/cxx/"):
        return rel
    if include_modules and rel.startswith("modules/"):
        parts = rel.split("/")
        if len(parts) >= 3 and parts[2] in ("tests", "benchmarks", "fuzz", "formal"):
            return None
        return rel
    return None

use_json = True
for gcno in gcno_files:
    if use_json:
        proc = subprocess.run(
            ["gcov", "-j", "-t", str(gcno)],
            cwd=str(gcov_dir),
            stdout=subprocess.PIPE,
            stderr=subprocess.PIPE,
            text=True,
        )
        if proc.returncode != 0:
            use_json = False
        else:
            for raw_doc in proc.stdout.splitlines():
                raw_doc = raw_doc.strip()
                if not raw_doc:
                    continue
                doc = json.loads(raw_doc)
                for fobj in doc.get("files", []):
                    rel = norm_src_rel(fobj.get("file", ""))
                    if rel is None:
                        continue
                    lmap = file_lines.setdefault(rel, {})
                    for lobj in fobj.get("lines", []):
                        lno = int(lobj["line_number"])
                        cnt = int(lobj["count"])
                        if lno not in lmap or cnt > lmap[lno]:
                            lmap[lno] = cnt
            continue

    # Fallback for gcov versions without `-j -t`: emit .gcov files in gcov_dir.
    subprocess.run(
        ["gcov", "-p", str(gcno)],
        cwd=str(gcov_dir),
        stdout=subprocess.DEVNULL,
        stderr=subprocess.DEVNULL,
        check=True,
    )
    for gcov_file in gcov_dir.glob("*.gcov"):
        rel = None
        with gcov_file.open("r", encoding="utf-8", errors="ignore") as fh:
            for line in fh:
                parts = line.split(":", 2)
                if len(parts) < 3:
                    continue
                cnt_s, lno_s, text = parts[0].strip(), parts[1].strip(), parts[2]
                if lno_s == "0" and text.startswith("Source:"):
                    rel = norm_src_rel(text[len("Source:"):].strip())
                    continue
                if rel is None or cnt_s == "-":
                    continue
                try:
                    lno = int(lno_s)
                except ValueError:
                    continue
                if lno <= 0:
                    continue
                cnt = 0 if cnt_s.startswith("#") or cnt_s.startswith("=") else int(cnt_s.rstrip("*"))
                lmap = file_lines.setdefault(rel, {})
                if lno not in lmap or cnt > lmap[lno]:
                    lmap[lno] = cnt
        gcov_file.unlink(missing_ok=True)

if not file_lines:
    print(f"ERROR: failed to parse any coverage data for {scope_label} from gcov", file=sys.stderr)
    sys.exit(1)

print(f"{'File':<50} {'Lines':>10} {'Exec':>10} {'Cover':>9}")
print("-" * 82)
sum_exec = 0
sum_tot = 0
for rel in sorted(file_lines):
    lmap = file_lines[rel]
    tot = len(lmap)
    if tot == 0:
        continue
    ex = sum(1 for c in lmap.values() if c > 0)
    sum_exec += ex
    sum_tot += tot
    pct = 100.0 * ex / tot
    print(f"{rel:<50} {tot:>10d} {ex:>10d} {pct:>8.2f}%")
print("-" * 82)
tot_pct = (100.0 * sum_exec / sum_tot) if sum_tot else 0.0
print(f"{f'TOTAL ({scope_label})':<50} {sum_tot:>10d} {sum_exec:>10d} {tot_pct:>8.2f}%")
PY
fi
