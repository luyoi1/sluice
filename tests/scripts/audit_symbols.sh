#!/usr/bin/env bash
set -euo pipefail
export LC_ALL=C

SCRIPT_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
REPO_ROOT="$(cd "$SCRIPT_DIR/../.." && pwd)"

is_valid_ver() {
  [[ "$1" =~ ^[0-9]+(\.[0-9]+)*$ ]]
}

ver_gt_shell() {
  awk -v actual="$1" -v limit="$2" 'BEGIN {
    na = split(actual, a, ".")
    nl = split(limit, l, ".")
    n = (na > nl ? na : nl)
    for (i = 1; i <= n; ++i) {
      av = (i <= na ? a[i] + 0 : 0)
      lv = (i <= nl ? l[i] + 0 : 0)
      if (av > lv) exit 0
      if (av < lv) exit 1
    }
    exit 1
  }'
}

parse_cli_and_caps() {
  RELEASE_PROFILE=""
  EXPECT_STATIC_CPP=0
  local -a POSITIONAL=()

  while [[ $# -gt 0 ]]; do
    case "$1" in
      --release-profile)
        if [[ $# -lt 2 || -z "$2" ]]; then
          echo "Empty or missing argument for --release-profile" >&2
          exit 2
        fi
        RELEASE_PROFILE="$2"
        shift 2
        ;;
      --release-profile=*)
        RELEASE_PROFILE="${1#*=}"
        if [[ -z "$RELEASE_PROFILE" ]]; then
          echo "Empty argument for --release-profile" >&2
          exit 2
        fi
        shift
        ;;
      --expect-static-cpp)
        EXPECT_STATIC_CPP=1
        shift
        ;;
      -h|--help)
        echo "Usage: $0 [--release-profile bullseye] [--expect-static-cpp] <path/to/libsluice.so> [exports_whitelist.txt]" >&2
        exit 0
        ;;
      --*)
        echo "Unknown option: $1" >&2
        exit 2
        ;;
      *)
        POSITIONAL+=("$1")
        shift
        ;;
    esac
  done

  SO_PATH="${POSITIONAL[0]:-}"
  WHITELIST="${POSITIONAL[1]:-$REPO_ROOT/cmake/exports_whitelist.txt}"

  if [[ -z "$SO_PATH" || ! -f "$SO_PATH" ]]; then
    echo "Usage: $0 [--release-profile bullseye] [--expect-static-cpp] <path/to/libsluice.so> [exports_whitelist.txt]" >&2
    exit 2
  fi

  if [[ ! -f "$WHITELIST" ]]; then
    echo "Whitelist not found: $WHITELIST" >&2
    exit 2
  fi

  CHECK_VER_NEEDS=0
  ENV_MAX_GLIBC="${SLUICE_MAX_GLIBC_VERSION:-}"
  MAX_GLIBC=""
  MAX_GLIBCXX=""
  MAX_CXXABI=""
  MAX_GCC=""

  if [[ -n "$ENV_MAX_GLIBC" ]] && ! is_valid_ver "$ENV_MAX_GLIBC"; then
    echo "Invalid SLUICE_MAX_GLIBC_VERSION format: '$ENV_MAX_GLIBC' (expected numeric dotted version)" >&2
    exit 2
  fi

  if [[ -n "$RELEASE_PROFILE" ]]; then
    case "$RELEASE_PROFILE" in
      bullseye)
        CHECK_VER_NEEDS=1
        local PROFILE_MAX_GLIBC="2.31"
        if [[ -n "$ENV_MAX_GLIBC" ]]; then
          if ver_gt_shell "$ENV_MAX_GLIBC" "$PROFILE_MAX_GLIBC"; then
            echo "SLUICE_MAX_GLIBC_VERSION ($ENV_MAX_GLIBC) cannot relax --release-profile bullseye ceiling ($PROFILE_MAX_GLIBC)" >&2
            exit 2
          fi
          MAX_GLIBC="$ENV_MAX_GLIBC"
        else
          MAX_GLIBC="$PROFILE_MAX_GLIBC"
        fi
        MAX_GLIBCXX="3.4.28"
        MAX_CXXABI="1.3.12"
        MAX_GCC="7.0.0"
        ;;
      *)
        echo "Unknown --release-profile: $RELEASE_PROFILE (supported: bullseye)" >&2
        exit 2
        ;;
    esac
  elif [[ -n "$ENV_MAX_GLIBC" ]]; then
    CHECK_VER_NEEDS=1
    MAX_GLIBC="$ENV_MAX_GLIBC"
    MAX_GLIBCXX="3.4.28"
    MAX_CXXABI="1.3.12"
    MAX_GCC="7.0.0"
  fi
}

format_audit_summary() {
  if [[ "$CHECK_VER_NEEDS" -eq 1 ]]; then
    if [[ "$RELEASE_PROFILE" == "bullseye" ]]; then
      echo "ALL SYMBOL AUDITS PASSED (profile=bullseye, GLIBC<=$MAX_GLIBC, GLIBCXX<=$MAX_GLIBCXX, CXXABI<=$MAX_CXXABI, GCC<=$MAX_GCC)."
    else
      echo "NON-RELEASE SYMBOL AUDITS PASSED (profile=env-cap, GLIBC<=$MAX_GLIBC, GLIBCXX<=$MAX_GLIBCXX, CXXABI<=$MAX_CXXABI, GCC<=$MAX_GCC)."
    fi
  else
    echo "NON-RELEASE SYMBOL AUDITS PASSED ([SKIP] version-needs check)."
  fi
}

parse_cli_and_caps "$@"

cleanup_dir() {
  local d="$1"
  if [[ -n "$d" && -d "$d" ]]; then
    rm -f "$d"/*
    rmdir "$d"
  fi
}

# Audits `readelf -W --version-info` text (.gnu.version_r Version needs section).
# Enforces GLIBC ceiling unconditionally (both static and dynamic C++ builds),
# enforces GLIBCXX/CXXABI/GCC ceilings for any present needs, and rejects any
# unknown or non-numeric version need (e.g., GLIBC_ABI_DT_RELR, GLIBC_PRIVATE).
audit_version_needs_text() {
  local ver_text="$1"
  local max_glibc="$2"
  local max_glibcxx="$3"
  local max_cxxabi="$4"
  local max_gcc="$5"

  printf '%s\n' "$ver_text" | awk \
    -v max_glibc="$max_glibc" \
    -v max_glibcxx="$max_glibcxx" \
    -v max_cxxabi="$max_cxxabi" \
    -v max_gcc="$max_gcc" '
    function ver_gt(actual, limit,    a, l, na, nl, n, i, av, lv) {
      na = split(actual, a, ".")
      nl = split(limit, l, ".")
      n = (na > nl ? na : nl)
      for (i = 1; i <= n; ++i) {
        av = (i <= na ? a[i] + 0 : 0)
        lv = (i <= nl ? l[i] + 0 : 0)
        if (av > lv) return 1
        if (av < lv) return 0
      }
      return 0
    }
    BEGIN {
      in_needs = 0
      bad = 0
    }
    /^Version needs section/ {
      in_needs = 1
      next
    }
    /^Version (symbols|definition) section/ {
      in_needs = 0
      next
    }
    in_needs && /Name:[[:space:]]+/ {
      line = $0
      sub(/.*Name:[[:space:]]+/, "", line)
      sub(/[[:space:]].*/, "", line)
      if (line == "") next

      if (line ~ /^GLIBC_[0-9]+(\.[0-9]+)*$/) {
        v = line; sub(/^GLIBC_/, "", v)
        if (max_glibc != "" && ver_gt(v, max_glibc)) {
          printf("  [FAIL] Version need exceeds ceiling: %s > GLIBC_%s\n", line, max_glibc)
          bad = 1
        }
      } else if (line ~ /^GLIBCXX_[0-9]+(\.[0-9]+)*$/) {
        v = line; sub(/^GLIBCXX_/, "", v)
        if (max_glibcxx != "" && ver_gt(v, max_glibcxx)) {
          printf("  [FAIL] Version need exceeds ceiling: %s > GLIBCXX_%s\n", line, max_glibcxx)
          bad = 1
        }
      } else if (line ~ /^CXXABI_[0-9]+(\.[0-9]+)*$/) {
        v = line; sub(/^CXXABI_/, "", v)
        if (max_cxxabi != "" && ver_gt(v, max_cxxabi)) {
          printf("  [FAIL] Version need exceeds ceiling: %s > CXXABI_%s\n", line, max_cxxabi)
          bad = 1
        }
      } else if (line ~ /^GCC_[0-9]+(\.[0-9]+)*$/) {
        v = line; sub(/^GCC_/, "", v)
        if (max_gcc != "" && ver_gt(v, max_gcc)) {
          printf("  [FAIL] Version need exceeds ceiling: %s > GCC_%s\n", line, max_gcc)
          bad = 1
        }
      } else {
        printf("  [FAIL] Forbidden/unknown version need in .gnu.version_r: %s\n", line)
        bad = 1
      }
    }
    END { exit (bad ? 1 : 0) }
  '
}

audit_one_so() {
  local so="$1"
  local wl="$2"
  local expect_pass="$3"        # "pass" or "fail"
  local ver_suffix="$4"         # e.g. "@@SLUICE_1.0"
  local expected_soname="${5:-libsluice.so.0}"
  local check_ver_needs="${6:-0}"
  local max_glibc="${7:-}"
  local max_glibcxx="${8:-}"
  local max_cxxabi="${9:-}"
  local max_gcc="${10:-}"
  local expect_static_cpp="${11:-0}"
  local reject_sanitizers="${12:-0}"

  local tmp_dir
  tmp_dir="$(mktemp -d)"

  local dyn_info
  local dyn_syms
  local sec_hdrs
  local all_syms
  dyn_info="$(readelf -Wd "$so")"
  dyn_syms="$(readelf --dyn-syms -W "$so")"
  sec_hdrs="$(readelf -SW "$so")"
  all_syms="$(readelf -sW "$so")"

  local failed=0

  # 0. Verify DT_SONAME matches expected soname (e.g. libsluice.so.0)
  if [[ -n "$expected_soname" ]]; then
    local actual_soname
    actual_soname="$(printf '%s\n' "$dyn_info" | awk '
      /\(SONAME\)/ {
        line = $0
        sub(/.*\[/, "", line)
        sub(/\].*/, "", line)
        print line
      }
    ')"
    if [[ "$actual_soname" != "$expected_soname" ]]; then
      echo "  [FAIL] DT_SONAME mismatch in $so: expected '$expected_soname', got '${actual_soname:-<none>}'"
      failed=1
    fi
  fi

  # 1. Verify -Wl,-z,nodelete specifically on the (FLAGS_1) line
  if ! printf '%s\n' "$dyn_info" | awk '/\(FLAGS_1\)/ && /NODELETE/ { found=1 } END { exit (found ? 0 : 1) }'; then
    echo "  [FAIL] NODELETE flag missing in DT_FLAGS_1 of $so"
    failed=1
  fi

  # 2. Verify DT_NEEDED contains only anchored system/sanitizer libraries (zero third-party libs;
  # reject libasan/libtsan/libubsan when --release-profile is explicitly set)
  local bad_needed
  bad_needed="$(printf '%s\n' "$dyn_info" | awk -v static_cpp="$expect_static_cpp" -v reject_san="$reject_sanitizers" '
    /\(NEEDED\)/ {
      line = $0
      sub(/.*\[/, "", line)
      sub(/\].*/, "", line)
      if (static_cpp == 1 && (line == "libstdc++.so.6" || line == "libgcc_s.so.1")) {
        print line
        next
      }
      if (reject_san == 1 && line ~ /^(libasan\.so\.[0-9]+|libtsan\.so\.[0-9]+|libubsan\.so\.[0-9]+)$/) {
        print line
        next
      }
      if (line !~ /^(libstdc\+\+\.so\.6|libc\.so\.6|libgcc_s\.so\.1|libpthread\.so\.0|libm\.so\.6|libdl\.so\.2|librt\.so\.1|ld-linux-x86-64\.so\.2|ld-linux-aarch64\.so\.1|ld-linux\.so\.[0-9]+|ld-musl-[a-z0-9_-]+\.so\.1|libasan\.so\.[0-9]+|libtsan\.so\.[0-9]+|libubsan\.so\.[0-9]+)$/) {
        print line
      }
    }
  ')"
  if [[ -n "$bad_needed" ]]; then
    echo "  [FAIL] Forbidden third-party DT_NEEDED library in $so: $bad_needed"
    failed=1
  fi

  # 2b. Verify .gnu.version_r ceilings (applies to BOTH static-C++ and dynamic-C++ ELFs)
  if [[ "$check_ver_needs" -eq 1 ]]; then
    local ver_info
    ver_info="$(readelf -W --version-info "$so")"
    if ! audit_version_needs_text "$ver_info" "$max_glibc" "$max_glibcxx" "$max_cxxabi" "$max_gcc"; then
      failed=1
    fi
  fi

  # 3. Bidirectional exact export whitelist check WITH version suffix (e.g. @@SLUICE_1.0)
  printf '%s\n' "$dyn_syms" | awk '
    NR > 3 && NF >= 8 {
      ndx = $7
      name = $8
      if (ndx != "UND" && ndx != "ABS" && name != "") {
        print name
      }
    }
  ' | sort -u > "$tmp_dir/actual_exports.txt"

  if ! awk -v suf="$ver_suffix" '
    NF == 0 { next }
    NF == 1 { print $1 suf; next }
    NF == 2 { print $1 $2; next }
    {
      printf("  [FAIL] Malformed whitelist line %d (expected 1 or 2 columns, got %d): %s\n", NR, NF, $0) > "/dev/stderr"
      bad = 1
    }
    END { if (bad) exit 1 }
  ' "$wl" > "$tmp_dir/expected_raw.txt"; then
    failed=1
  fi
  sort -u "$tmp_dir/expected_raw.txt" > "$tmp_dir/expected_exports.txt"
  if ! diff -u "$tmp_dir/expected_exports.txt" "$tmp_dir/actual_exports.txt" > "$tmp_dir/exports.diff"; then
    echo "  [FAIL] Exported dynamic symbols mismatch whitelist:"
    cat "$tmp_dir/exports.diff"
    failed=1
  fi

  # 4. Zero undefined references to __cxa_thread_atexit* or pthread_key_create
  local bad_tls_refs
  bad_tls_refs="$(printf '%s\n' "$dyn_syms" | awk '
    NR > 3 && NF >= 8 {
      name = $8
      sub(/@.*/, "", name)
      if (name == "__cxa_thread_atexit" || name == "__cxa_thread_atexit_impl" || name == "pthread_key_create") {
        print name
      }
    }
  ')"
  if [[ -n "$bad_tls_refs" ]]; then
    echo "  [FAIL] Forbidden TLS runtime references found: $bad_tls_refs"
    failed=1
  fi

  # 4b. Zero dlsym/dlopen/basic_string/__throw_length_error/__cxa_throw/__gxx_personality_v0 in .dynsym
  local raw_dyn_syms
  raw_dyn_syms="$(printf '%s\n' "$dyn_syms" | awk '
    NR > 3 && NF >= 8 && $8 != "" {
      name = $8
      sub(/@.*/, "", name)
      if (name != "") print name
    }
  ')"
  local paired_dyn_syms
  if [[ -n "$raw_dyn_syms" ]] && command -v c++filt >/dev/null 2>&1; then
    paired_dyn_syms="$(paste -d $'\t' <(printf '%s\n' "$raw_dyn_syms") <(printf '%s\n' "$raw_dyn_syms" | c++filt))"
  elif [[ -n "$raw_dyn_syms" ]]; then
    paired_dyn_syms="$(paste -d $'\t' <(printf '%s\n' "$raw_dyn_syms") <(printf '%s\n' "$raw_dyn_syms"))"
  else
    paired_dyn_syms=""
  fi
  local bad_dyn_syms
  bad_dyn_syms="$(printf '%s\n' "$paired_dyn_syms" | awk -F'\t' '
    NF >= 1 && $1 != "" {
      name = $1
      dem = (NF >= 2 ? $2 : $1)
      if (name == "dlsym" || name == "dlopen" ||
          name == "__cxa_throw" || name == "__gxx_personality_v0" ||
          index(name, "basic_string") > 0 || index(dem, "basic_string") > 0 ||
          name ~ /^_ZNSs/ || name ~ /^_ZNKSs/ ||
          index(name, "__throw_length_error") > 0 || index(dem, "__throw_length_error") > 0) {
        print name
      }
    }
  ' | tr '\n' ' ' | sed 's/[[:space:]]*$//')"
  if [[ -n "$bad_dyn_syms" ]]; then
    echo "  [FAIL] Forbidden dynamic symbol(s) found: $bad_dyn_syms"
    failed=1
  fi

  # 5. Assert .symtab exists (reject stripped artifacts) and audit writable state (.data/.bss/.tdata/.tbss)
  if ! printf '%s\n' "$sec_hdrs" | awk '
    {
      line = $0
      sub(/^[[:space:]]*\[[[:space:]]*[0-9]+\][[:space:]]+/, "", line)
      if (line ~ /^\.symtab[[:space:]]/) {
        found = 1
      }
    }
    END { exit (found ? 0 : 1) }
  '; then
    echo "  [FAIL] .symtab section missing (stripped binary rejected): $so"
    failed=1
  else
    local writable_sec_indices
    writable_sec_indices="$(printf '%s\n' "$sec_hdrs" | awk '
      {
        line = $0
        sub(/^[[:space:]]*\[[[:space:]]*/, "", line)
        if (line ~ /^[0-9]+\][[:space:]]+(\.data|\.bss|\.tdata|\.tbss)[[:space:]]/) {
          idx = line
          sub(/\].*/, "", idx)
          print idx
        }
      }
    ' | tr '\n' ' ')"

    cat > "$tmp_dir/writable_whitelist.txt" <<'EOF'
_ZN6sluice4core10g_tls_slotE
_ZN6sluice4core12_GLOBAL__N_110g_fork_genE
_ZN6sluice4core12_GLOBAL__N_111g_fork_onceE
_ZZN6sluice4core10EngineCore13next_lane_tagEvE15g_lane_salt_seq
_ZZN6sluice4core10EngineCore14next_gate_saltEvE15g_gate_salt_seq
__TMC_END__
__bss_start
__dso_handle
_edata
_end
EOF

    printf '%s\n' "$all_syms" | awk -v secs="$writable_sec_indices" '
      BEGIN {
        split(secs, arr, " ")
        for (i in arr) {
          if (arr[i] != "") target[arr[i]] = 1
        }
      }
      NF >= 8 {
        type = $4
        ndx = $7
        name = $8
        if ((ndx in target) && type != "SECTION") {
          sub(/@.*/, "", name)
          if (name ~ /^completed\.[0-9]+$/ || name ~ /^dtor_idx\.[0-9]+$/ || name == "") {
            next
          }
          print name
        }
      }
    ' | sort -u > "$tmp_dir/actual_writable.txt"

    while IFS= read -r sym; do
      [[ -z "$sym" ]] && continue
      if ! grep -qxF "$sym" "$tmp_dir/writable_whitelist.txt"; then
        echo "  [FAIL] Unexpected writable/TLS symbol in .data/.bss/.tdata/.tbss: $sym"
        failed=1
      fi
    done < "$tmp_dir/actual_writable.txt"
  fi

  cleanup_dir "$tmp_dir"

  if [[ "$expect_pass" == "pass" && "$failed" -ne 0 ]]; then
    return 1
  fi
  if [[ "$expect_pass" == "fail" && "$failed" -eq 0 ]]; then
    echo "  [FAIL] Negative control unexpectedly passed!"
    return 1
  fi
  return 0
}

run_negative_case() {
  local label="$1"
  local so="$2"
  local wl="$3"
  local ver_suffix="$4"
  local expected_msg="$5"
  local log_file="$6"
  local allow_multi_fail="${7:-0}"
  local expected_detail="${8:-}"
  local check_ver="${9:-0}"
  local max_glibc="${10:-}"
  local expect_static_cpp="${11:-0}"

  if ! audit_one_so "$so" "$wl" "fail" "$ver_suffix" "libsluice.so.0" \
      "$check_ver" "$max_glibc" "3.4.28" "1.3.12" "7.0.0" "$expect_static_cpp" > "$log_file" 2>&1; then
    echo "  [FAIL] Negative control ($label) failed to reject!"
    cat "$log_file"
    exit 1
  fi

  if ! grep -qF "$expected_msg" "$log_file"; then
    echo "  [FAIL] Negative control ($label) did not emit expected message: $expected_msg"
    cat "$log_file"
    exit 1
  fi

  if [[ -n "$expected_detail" ]] && ! grep -qxF -- "$expected_detail" "$log_file"; then
    echo "  [FAIL] Negative control ($label) did not emit expected detail line: $expected_detail"
    cat "$log_file"
    exit 1
  fi

  local fail_lines
  fail_lines="$(grep -c '\[FAIL\]' "$log_file" || true)"
  if [[ "$allow_multi_fail" -eq 0 && "$fail_lines" -ne 1 ]]; then
    echo "  [FAIL] Negative control ($label) expected exactly 1 [FAIL] line, got $fail_lines:"
    cat "$log_file"
    exit 1
  fi

  echo "  [PASS] Negative control ($label): caught '$expected_msg'"
}

run_ver_needs_negative() {
  local label="$1"
  local text="$2"
  local expected_msg="$3"
  local log_file="$4"

  if audit_version_needs_text "$text" "2.31" "3.4.28" "1.3.12" "7.0.0" > "$log_file" 2>&1; then
    echo "  [FAIL] Version-needs negative control ($label) unexpectedly passed!"
    cat "$log_file"
    exit 1
  fi
  if ! grep -qF "$expected_msg" "$log_file"; then
    echo "  [FAIL] Version-needs negative control ($label) missing expected message: $expected_msg"
    cat "$log_file"
    exit 1
  fi
  echo "  [PASS] Negative control ($label): caught '$expected_msg'"
}

if [[ "$CHECK_VER_NEEDS" -eq 1 ]]; then
  echo "[1/2] Auditing target shared library: $SO_PATH (profile=${RELEASE_PROFILE:-env-cap}, GLIBC<=$MAX_GLIBC, GLIBCXX<=$MAX_GLIBCXX, CXXABI<=$MAX_CXXABI, GCC<=$MAX_GCC)"
else
  echo "[1/2] Auditing target shared library: $SO_PATH [SKIP] version-needs check (non-release mode)"
fi
REJECT_SANITIZERS=0
if [[ -n "$RELEASE_PROFILE" ]]; then
  REJECT_SANITIZERS=1
fi
audit_one_so "$SO_PATH" "$WHITELIST" "pass" "@@SLUICE_1.0" "libsluice.so.0" \
  "$CHECK_VER_NEEDS" "$MAX_GLIBC" "$MAX_GLIBCXX" "$MAX_CXXABI" "$MAX_GCC" "$EXPECT_STATIC_CPP" "$REJECT_SANITIZERS"
echo "  [PASS] Primary symbol (@@SLUICE_1.0/1.1/1.2/1.3), DT_SONAME, DT_NEEDED, FLAGS_1 NODELETE, zero dlsym/basic_string/__throw_length_error, .symtab & writable-state audit passed."

echo "[2/2] Running named negative-control libraries and version-needs self-tests..."
NEG_DIR="$(mktemp -d)"
trap 'cleanup_dir "$NEG_DIR"' EXIT

cat > "$NEG_DIR/neg_ver_1.lds" <<'EOF'
SLUICE_1.0 {
  global:
    slc_neg_dummy_export;
    slc_neg_extra_export;
  local:
    *;
};
EOF

printf 'slc_neg_dummy_export\n' > "$NEG_DIR/neg_wl_1.txt"
printf 'slc_neg_dummy_export\nslc_neg_missing_export\n' > "$NEG_DIR/neg_wl_2.txt"

# Neg 1: Extra export ONLY
cat > "$NEG_DIR/neg_extra_export.c" <<'EOF'
__attribute__((visibility("default"))) int slc_neg_dummy_export(void) { return 1; }
__attribute__((visibility("default"))) int slc_neg_extra_export(void) { return 42; }
EOF
cc -shared -fPIC -fvisibility=hidden -Wl,-soname,libsluice.so.0 -Wl,-z,nodelete -Wl,--version-script="$NEG_DIR/neg_ver_1.lds" \
  "$NEG_DIR/neg_extra_export.c" -o "$NEG_DIR/libneg_extra_export.so"
run_negative_case "extra-export-only" "$NEG_DIR/libneg_extra_export.so" "$NEG_DIR/neg_wl_1.txt" "@@SLUICE_1.0" \
  "[FAIL] Exported dynamic symbols mismatch whitelist:" "$NEG_DIR/neg_extra_export.log" 0 \
  "+slc_neg_extra_export@@SLUICE_1.0"

# Neg 2: Missing export ONLY
cat > "$NEG_DIR/neg_base.c" <<'EOF'
__attribute__((visibility("default"))) int slc_neg_dummy_export(void) { return 1; }
EOF
cc -shared -fPIC -fvisibility=hidden -Wl,-soname,libsluice.so.0 -Wl,-z,nodelete -Wl,--version-script="$NEG_DIR/neg_ver_1.lds" \
  "$NEG_DIR/neg_base.c" -o "$NEG_DIR/libneg_missing_export.so"
run_negative_case "missing-export-only" "$NEG_DIR/libneg_missing_export.so" "$NEG_DIR/neg_wl_2.txt" "@@SLUICE_1.0" \
  "[FAIL] Exported dynamic symbols mismatch whitelist:" "$NEG_DIR/neg_missing_export.log" 0 \
  "-slc_neg_missing_export@@SLUICE_1.0"

# Neg 3: Writable global leak ONLY
cat > "$NEG_DIR/neg_writable.c" <<'EOF'
int g_deliberate_writable_leak = 42;
__attribute__((visibility("default"))) int slc_neg_dummy_export(void) {
    return g_deliberate_writable_leak;
}
EOF
cc -shared -fPIC -fvisibility=hidden -Wl,-soname,libsluice.so.0 -Wl,-z,nodelete -Wl,--version-script="$NEG_DIR/neg_ver_1.lds" \
  "$NEG_DIR/neg_writable.c" -o "$NEG_DIR/libneg_writable.so"
run_negative_case "writable-global-only" "$NEG_DIR/libneg_writable.so" "$NEG_DIR/neg_wl_1.txt" "@@SLUICE_1.0" \
  "[FAIL] Unexpected writable/TLS symbol in .data/.bss/.tdata/.tbss: g_deliberate_writable_leak" "$NEG_DIR/neg_writable.log"

# Neg 4: Missing NODELETE ONLY
cc -shared -fPIC -fvisibility=hidden -Wl,-soname,libsluice.so.0 -Wl,--version-script="$NEG_DIR/neg_ver_1.lds" \
  "$NEG_DIR/neg_base.c" -o "$NEG_DIR/libneg_no_nodelete.so"
run_negative_case "missing-nodelete-only" "$NEG_DIR/libneg_no_nodelete.so" "$NEG_DIR/neg_wl_1.txt" "@@SLUICE_1.0" \
  "[FAIL] NODELETE flag missing in DT_FLAGS_1" "$NEG_DIR/neg_no_nodelete.log"

# Neg 5a: Forbidden DT_NEEDED ONLY
cat > "$NEG_DIR/neg_dummy_dep.c" <<'EOF'
__attribute__((visibility("default"))) int slc_dummy_dep_fn(void) { return 9; }
EOF
cc -shared -fPIC "$NEG_DIR/neg_dummy_dep.c" -o "$NEG_DIR/libneg_dummy_dep.so"
cc -shared -fPIC -fvisibility=hidden -Wl,-soname,libsluice.so.0 -Wl,-z,nodelete -Wl,--version-script="$NEG_DIR/neg_ver_1.lds" \
  -Wl,--no-as-needed "$NEG_DIR/neg_base.c" "$NEG_DIR/libneg_dummy_dep.so" -Wl,-rpath,"$NEG_DIR" \
  -o "$NEG_DIR/libneg_bad_needed.so"
run_negative_case "forbidden-dt-needed-only" "$NEG_DIR/libneg_bad_needed.so" "$NEG_DIR/neg_wl_1.txt" "@@SLUICE_1.0" \
  "[FAIL] Forbidden third-party DT_NEEDED library in $NEG_DIR/libneg_bad_needed.so: $NEG_DIR/libneg_dummy_dep.so" "$NEG_DIR/neg_bad_needed.log"

# Neg 5b: Non-trivial thread_local destructor triggering __cxa_thread_atexit*
cat > "$NEG_DIR/neg_tls_dtor.cc" <<'EOF'
struct TlsObj {
    int v = 7;
    ~TlsObj() noexcept { v = 0; }
};
extern "C" __attribute__((visibility("default"))) int slc_neg_dummy_export() {
    thread_local TlsObj obj;
    return obj.v;
}
EOF
c++ -std=c++17 -shared -fPIC -fvisibility=hidden -Wl,-soname,libsluice.so.0 -Wl,-z,nodelete -Wl,--version-script="$NEG_DIR/neg_ver_1.lds" \
  "$NEG_DIR/neg_tls_dtor.cc" -o "$NEG_DIR/libneg_tls_dtor.so"
run_negative_case "forbidden-tls-dtor" "$NEG_DIR/libneg_tls_dtor.so" "$NEG_DIR/neg_wl_1.txt" "@@SLUICE_1.0" \
  "[FAIL] Forbidden TLS runtime references found: __cxa_thread_atexit" "$NEG_DIR/neg_tls_dtor.log" 1

# Neg 6: Stripped binary check (.symtab missing ONLY)
cc -shared -fPIC -fvisibility=hidden -Wl,-soname,libsluice.so.0 -Wl,-z,nodelete -Wl,--version-script="$NEG_DIR/neg_ver_1.lds" \
  "$NEG_DIR/neg_base.c" -o "$NEG_DIR/libneg_stripped.so"
strip --strip-all "$NEG_DIR/libneg_stripped.so"
run_negative_case "stripped-symtab-missing" "$NEG_DIR/libneg_stripped.so" "$NEG_DIR/neg_wl_1.txt" "@@SLUICE_1.0" \
  "[FAIL] .symtab section missing (stripped binary rejected):" "$NEG_DIR/neg_stripped.log"

# Neg 7: Forbidden dlsym reference ONLY
cat > "$NEG_DIR/neg_dlsym.c" <<'EOF'
extern void* dlsym(void* handle, const char* symbol);
__attribute__((visibility("default"))) int slc_neg_dummy_export(void) {
    return dlsym((void*)0, "slc_neg_dummy_export") != (void*)0 ? 1 : 0;
}
EOF
cc -shared -fPIC -fvisibility=hidden -Wl,-soname,libsluice.so.0 -Wl,-z,nodelete -Wl,--version-script="$NEG_DIR/neg_ver_1.lds" \
  "$NEG_DIR/neg_dlsym.c" -o "$NEG_DIR/libneg_dlsym.so"
run_negative_case "forbidden-dlsym-only" "$NEG_DIR/libneg_dlsym.so" "$NEG_DIR/neg_wl_1.txt" "@@SLUICE_1.0" \
  "[FAIL] Forbidden dynamic symbol(s) found: dlsym" "$NEG_DIR/neg_dlsym.log"

# Neg 8a: Forbidden C++11 ABI basic_string reference ONLY
cat > "$NEG_DIR/neg_basic_string.cc" <<'EOF'
#include <string>
extern "C" __attribute__((visibility("default"))) int slc_neg_dummy_export() {
    std::string s("sluice");
    s.reserve(64);
    return static_cast<int>(s.size());
}
EOF
c++ -std=c++17 -O2 -fno-exceptions -fno-rtti -shared -fPIC -fvisibility=hidden -Wl,-soname,libsluice.so.0 -Wl,-z,nodelete \
  -Wl,--version-script="$NEG_DIR/neg_ver_1.lds" \
  "$NEG_DIR/neg_basic_string.cc" -o "$NEG_DIR/libneg_basic_string.so"
run_negative_case "forbidden-basic-string-only" "$NEG_DIR/libneg_basic_string.so" "$NEG_DIR/neg_wl_1.txt" "@@SLUICE_1.0" \
  "[FAIL] Forbidden dynamic symbol(s) found: _ZNSt7__cxx1112basic_string" "$NEG_DIR/neg_basic_string.log"

# Neg 8b: Forbidden old-ABI const basic_string member (_ZNKSs...) caught by prefix + c++filt
cat > "$NEG_DIR/neg_old_abi_const_string.cc" <<'EOF'
#include <cstdint>
#include <string>
__attribute__((noinline)) static int call_const_find(const std::string* p) {
    return static_cast<int>(p->find("lu", 0));
}
extern "C" __attribute__((visibility("default"))) int slc_neg_dummy_export() {
    volatile uintptr_t addr = 0;
    const std::string* p = reinterpret_cast<const std::string*>(addr);
    return p != nullptr ? call_const_find(p) : 1;
}
EOF
c++ -std=c++17 -O2 -fno-exceptions -fno-rtti -D_GLIBCXX_USE_CXX11_ABI=0 -shared -fPIC -fvisibility=hidden -Wl,-soname,libsluice.so.0 -Wl,-z,nodelete \
  -Wl,--version-script="$NEG_DIR/neg_ver_1.lds" \
  "$NEG_DIR/neg_old_abi_const_string.cc" -o "$NEG_DIR/libneg_old_abi_const_string.so"
run_negative_case "forbidden-old-abi-const-string" "$NEG_DIR/libneg_old_abi_const_string.so" "$NEG_DIR/neg_wl_1.txt" "@@SLUICE_1.0" \
  "[FAIL] Forbidden dynamic symbol(s) found: _ZNKSs4findEPKcmm" "$NEG_DIR/neg_old_abi_const_string.log"

# Neg 9: Wrong DT_SONAME ONLY
cc -shared -fPIC -fvisibility=hidden -Wl,-soname,libsluice.so.99 -Wl,-z,nodelete -Wl,--version-script="$NEG_DIR/neg_ver_1.lds" \
  "$NEG_DIR/neg_base.c" -o "$NEG_DIR/libneg_bad_soname.so"
run_negative_case "wrong-soname-only" "$NEG_DIR/libneg_bad_soname.so" "$NEG_DIR/neg_wl_1.txt" "@@SLUICE_1.0" \
  "[FAIL] DT_SONAME mismatch" "$NEG_DIR/neg_bad_soname.log"

# Neg 10: Pure C (zero dynamic C++ DT_NEEDED) ELF with GLIBC version exceeding ceiling (Astra R2-M4)
cat > "$NEG_DIR/neg_glibc_cap.c" <<'EOF'
#include <stdlib.h>
__attribute__((visibility("default"))) int slc_neg_dummy_export(void) {
    volatile const char* s = "42";
    return (int)strtol((const char*)s, (char**)0, 10);
}
EOF
cc -shared -fPIC -fvisibility=hidden -Wl,-soname,libsluice.so.0 -Wl,-z,nodelete -Wl,--version-script="$NEG_DIR/neg_ver_1.lds" \
  "$NEG_DIR/neg_glibc_cap.c" -o "$NEG_DIR/libneg_glibc_cap.so"
# Pre-assert fixture truly has zero dynamic C++ / libgcc_s DT_NEEDED so GLIBC over-cap is the sole failure
if readelf -Wd "$NEG_DIR/libneg_glibc_cap.so" | grep -E '\(NEEDED\).*\[(libstdc\+\+\.so\.6|libgcc_s\.so\.1)\]' >/dev/null; then
  echo "  [FAIL] Precondition failed: libneg_glibc_cap.so unexpectedly links libstdc++/libgcc_s"
  exit 1
fi
run_negative_case "static-cpp-glibc-over-cap" "$NEG_DIR/libneg_glibc_cap.so" "$NEG_DIR/neg_wl_1.txt" "@@SLUICE_1.0" \
  "[FAIL] Version need exceeds ceiling: GLIBC_" "$NEG_DIR/neg_glibc_cap.log" 0 "" 1 "2.1" 1

# Neg 10b: --expect-static-cpp rejects dynamic libstdc++.so.6 DT_NEEDED
cat > "$NEG_DIR/neg_dyn_stdcxx.cc" <<'EOF'
extern "C" __attribute__((visibility("default"))) int slc_neg_dummy_export() { return 1; }
EOF
c++ -std=c++17 -O2 -fno-exceptions -fno-rtti -shared -fPIC -fvisibility=hidden \
  -Wl,-soname,libsluice.so.0 -Wl,-z,nodelete -Wl,--version-script="$NEG_DIR/neg_ver_1.lds" \
  -Wl,--no-as-needed "$NEG_DIR/neg_dyn_stdcxx.cc" -lstdc++ -o "$NEG_DIR/libneg_dyn_stdcxx.so"
if ! readelf -Wd "$NEG_DIR/libneg_dyn_stdcxx.so" | grep -q 'libstdc++\.so\.6'; then
  echo "  [FAIL] Precondition failed: libneg_dyn_stdcxx.so missing libstdc++.so.6 DT_NEEDED"
  exit 1
fi
run_negative_case "expect-static-cpp-rejects-libstdcxx" "$NEG_DIR/libneg_dyn_stdcxx.so" "$NEG_DIR/neg_wl_1.txt" "@@SLUICE_1.0" \
  "libstdc++.so.6" "$NEG_DIR/neg_dyn_stdcxx.log" 0 "" 0 "" 1

# Neg 11-14: Synthetic .gnu.version_r parser negative controls
run_ver_needs_negative "ver-needs-static-cpp-glibc-2.34" \
"Version needs section '.gnu.version_r' contains 1 entry:
  000000: Version: 1  File: libc.so.6  Cnt: 2
  0x0010:   Name: GLIBC_2.2.5  Flags: none  Version: 2
  0x0020:   Name: GLIBC_2.34  Flags: none  Version: 3" \
  "[FAIL] Version need exceeds ceiling: GLIBC_2.34 > GLIBC_2.31" "$NEG_DIR/neg_ver_glibc234.log"

run_ver_needs_negative "ver-needs-non-numeric-dt-relr" \
"Version needs section '.gnu.version_r' contains 1 entry:
  000000: Version: 1  File: libc.so.6  Cnt: 2
  0x0010:   Name: GLIBC_2.2.5  Flags: none  Version: 2
  0x0020:   Name: GLIBC_ABI_DT_RELR  Flags: none  Version: 3" \
  "[FAIL] Forbidden/unknown version need in .gnu.version_r: GLIBC_ABI_DT_RELR" "$NEG_DIR/neg_ver_relr.log"

run_ver_needs_negative "ver-needs-glibcxx-3.4.29" \
"Version needs section '.gnu.version_r' contains 1 entry:
  000000: Version: 1  File: libstdc++.so.6  Cnt: 1
  0x0010:   Name: GLIBCXX_3.4.29  Flags: none  Version: 2" \
  "[FAIL] Version need exceeds ceiling: GLIBCXX_3.4.29 > GLIBCXX_3.4.28" "$NEG_DIR/neg_ver_glibcxx.log"

run_ver_needs_negative "ver-needs-gcc-10.0.0" \
"Version needs section '.gnu.version_r' contains 1 entry:
  000000: Version: 1  File: libgcc_s.so.1  Cnt: 1
  0x0010:   Name: GCC_10.0.0  Flags: none  Version: 2" \
  "[FAIL] Version need exceeds ceiling: GCC_10.0.0 > GCC_7.0.0" "$NEG_DIR/neg_ver_gcc10.log"

# Neg 15: --release-profile bullseye MUST reject SLUICE_MAX_GLIBC_VERSION=2.34 relaxation (exit 2)
# Invoke parse_cli_and_caps in a subshell (never re-exec "$0") so a guard regression fails immediately.
set +e
( SLUICE_MAX_GLIBC_VERSION=2.34 parse_cli_and_caps --release-profile bullseye "$SO_PATH" "$WHITELIST" ) > "$NEG_DIR/neg_env_relax.log" 2>&1
neg_rc=$?
set -e
if [[ "$neg_rc" -ne 2 ]] || ! grep -qF "cannot relax --release-profile bullseye ceiling" "$NEG_DIR/neg_env_relax.log"; then
  echo "  [FAIL] Negative control (bullseye-env-relax) expected exit 2, got $neg_rc:"
  cat "$NEG_DIR/neg_env_relax.log"
  exit 1
fi
echo "  [PASS] Negative control (bullseye-env-relax): rejected SLUICE_MAX_GLIBC_VERSION=2.34 with exit 2"

# Neg 16: --release-profile= (empty) MUST fail with exit 2
set +e
( parse_cli_and_caps --release-profile= "$SO_PATH" "$WHITELIST" ) > "$NEG_DIR/neg_empty_profile.log" 2>&1
neg_rc=$?
set -e
if [[ "$neg_rc" -ne 2 ]] || ! grep -qF "Empty argument for --release-profile" "$NEG_DIR/neg_empty_profile.log"; then
  echo "  [FAIL] Negative control (empty-release-profile) expected exit 2, got $neg_rc:"
  cat "$NEG_DIR/neg_empty_profile.log"
  exit 1
fi
echo "  [PASS] Negative control (empty-release-profile): rejected --release-profile= with exit 2"

# Neg 17: Omitting --release-profile with SLUICE_MAX_GLIBC_VERSION MUST use NON-RELEASE summary prefix (Astra R2 m1)
set +e
(
  SLUICE_MAX_GLIBC_VERSION=2.34 parse_cli_and_caps "$SO_PATH" "$WHITELIST" &&
  format_audit_summary
) > "$NEG_DIR/neg_omitted_profile.log" 2>&1
neg_rc=$?
set -e
if [[ "$neg_rc" -ne 0 ]] || \
   ! grep -qF "NON-RELEASE SYMBOL AUDITS PASSED (profile=env-cap, GLIBC<=2.34," "$NEG_DIR/neg_omitted_profile.log" || \
   grep -qF "ALL SYMBOL AUDITS PASSED" "$NEG_DIR/neg_omitted_profile.log"; then
  echo "  [FAIL] Entry assertion (omitted-profile-env-cap-non-release) failed (rc=$neg_rc):"
  cat "$NEG_DIR/neg_omitted_profile.log"
  exit 1
fi
echo "  [PASS] Entry assertion (omitted-profile-env-cap-non-release): omitted --release-profile uses NON-RELEASE prefix"

format_audit_summary
