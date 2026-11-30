#!/usr/bin/env bash
set -euo pipefail
export LC_ALL=C

SCRIPT_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
REPO_ROOT="$(cd "$SCRIPT_DIR/../.." && pwd)"
WHITELIST="${2:-$REPO_ROOT/cmake/exports_whitelist.txt}"
SO_PATH="${1:-}"

if [[ -z "$SO_PATH" || ! -f "$SO_PATH" ]]; then
  echo "Usage: $0 <path/to/libsluice.so> [exports_whitelist.txt]" >&2
  exit 2
fi

if [[ ! -f "$WHITELIST" ]]; then
  echo "Whitelist not found: $WHITELIST" >&2
  exit 2
fi

cleanup_dir() {
  local d="$1"
  if [[ -n "$d" && -d "$d" ]]; then
    rm -f "$d"/*
    rmdir "$d"
  fi
}

audit_one_so() {
  local so="$1"
  local wl="$2"
  local expect_pass="$3"   # "pass" or "fail"
  local ver_suffix="$4"    # e.g. "@@SLUICE_1.0"
  local tmp_dir
  tmp_dir="$(mktemp -d)"

  local dyn_info
  local dyn_syms
  local sec_hdrs
  local all_syms
  dyn_info="$(readelf -dW "$so")"
  dyn_syms="$(readelf --dyn-syms -W "$so")"
  sec_hdrs="$(readelf -SW "$so")"
  all_syms="$(readelf -sW "$so")"

  local failed=0

  # 1. Verify -Wl,-z,nodelete specifically on the (FLAGS_1) line
  if ! printf '%s\n' "$dyn_info" | awk '/\(FLAGS_1\)/ && /NODELETE/ { found=1 } END { exit (found ? 0 : 1) }'; then
    echo "  [FAIL] NODELETE flag missing in DT_FLAGS_1 of $so"
    failed=1
  fi

  # 2. Verify DT_NEEDED contains only anchored system/sanitizer libraries (zero third-party libs)
  local bad_needed
  bad_needed="$(printf '%s\n' "$dyn_info" | awk '
    /\(NEEDED\)/ {
      line = $0
      sub(/.*\[/, "", line)
      sub(/\].*/, "", line)
      if (line !~ /^(libstdc\+\+\.so\.6|libc\.so\.6|libgcc_s\.so\.1|libpthread\.so\.0|libm\.so\.6|libdl\.so\.2|librt\.so\.1|ld-linux-x86-64\.so\.2|ld-linux-aarch64\.so\.1|ld-linux\.so\.[0-9]+|ld-musl-[a-z0-9_-]+\.so\.1|libasan\.so\.[0-9]+|libtsan\.so\.[0-9]+|libubsan\.so\.[0-9]+)$/) {
        print line
      }
    }
  ')"
  if [[ -n "$bad_needed" ]]; then
    echo "  [FAIL] Forbidden third-party DT_NEEDED library in $so: $bad_needed"
    failed=1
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
  #     Use c++filt demangling + _ZNSs/_ZNKSs prefix checks so old-ABI const members (e.g. _ZNKSs4sizeEv)
  #     are never missed.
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

  if ! audit_one_so "$so" "$wl" "fail" "$ver_suffix" > "$log_file" 2>&1; then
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

echo "[1/2] Auditing target shared library: $SO_PATH"
audit_one_so "$SO_PATH" "$WHITELIST" "pass" "@@SLUICE_1.0"
echo "  [PASS] Primary symbol (@@SLUICE_1.0 & @@SLUICE_1.1), DT_NEEDED, FLAGS_1 NODELETE, zero dlsym/basic_string/__throw_length_error, .symtab & writable-state audit passed."

echo "[2/2] Running 10 named negative-control libraries (9 strict single-FAIL + 1 TLS-diagnostic)..."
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

# Neg 1: Extra export ONLY (baseline legitimate symbol + 1 extra symbol against 1-symbol whitelist)
cat > "$NEG_DIR/neg_extra_export.c" <<'EOF'
__attribute__((visibility("default"))) int slc_neg_dummy_export(void) { return 1; }
__attribute__((visibility("default"))) int slc_neg_extra_export(void) { return 42; }
EOF
cc -shared -fPIC -fvisibility=hidden -Wl,-z,nodelete -Wl,--version-script="$NEG_DIR/neg_ver_1.lds" \
  "$NEG_DIR/neg_extra_export.c" -o "$NEG_DIR/libneg_extra_export.so"
run_negative_case "extra-export-only" "$NEG_DIR/libneg_extra_export.so" "$NEG_DIR/neg_wl_1.txt" "@@SLUICE_1.0" \
  "[FAIL] Exported dynamic symbols mismatch whitelist:" "$NEG_DIR/neg_extra_export.log" 0 \
  "+slc_neg_extra_export@@SLUICE_1.0"

# Neg 2: Missing export ONLY (1 exported symbol against 2-symbol whitelist)
cat > "$NEG_DIR/neg_base.c" <<'EOF'
__attribute__((visibility("default"))) int slc_neg_dummy_export(void) { return 1; }
EOF
cc -shared -fPIC -fvisibility=hidden -Wl,-z,nodelete -Wl,--version-script="$NEG_DIR/neg_ver_1.lds" \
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
cc -shared -fPIC -fvisibility=hidden -Wl,-z,nodelete -Wl,--version-script="$NEG_DIR/neg_ver_1.lds" \
  "$NEG_DIR/neg_writable.c" -o "$NEG_DIR/libneg_writable.so"
run_negative_case "writable-global-only" "$NEG_DIR/libneg_writable.so" "$NEG_DIR/neg_wl_1.txt" "@@SLUICE_1.0" \
  "[FAIL] Unexpected writable/TLS symbol in .data/.bss/.tdata/.tbss: g_deliberate_writable_leak" "$NEG_DIR/neg_writable.log"

# Neg 4: Missing NODELETE ONLY
cc -shared -fPIC -fvisibility=hidden -Wl,--version-script="$NEG_DIR/neg_ver_1.lds" \
  "$NEG_DIR/neg_base.c" -o "$NEG_DIR/libneg_no_nodelete.so"
run_negative_case "missing-nodelete-only" "$NEG_DIR/libneg_no_nodelete.so" "$NEG_DIR/neg_wl_1.txt" "@@SLUICE_1.0" \
  "[FAIL] NODELETE flag missing in DT_FLAGS_1" "$NEG_DIR/neg_no_nodelete.log"

# Neg 5a: Forbidden DT_NEEDED ONLY (links self-built dummy .so)
cat > "$NEG_DIR/neg_dummy_dep.c" <<'EOF'
__attribute__((visibility("default"))) int slc_dummy_dep_fn(void) { return 9; }
EOF
cc -shared -fPIC "$NEG_DIR/neg_dummy_dep.c" -o "$NEG_DIR/libneg_dummy_dep.so"
cc -shared -fPIC -fvisibility=hidden -Wl,-z,nodelete -Wl,--version-script="$NEG_DIR/neg_ver_1.lds" \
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
c++ -std=c++17 -shared -fPIC -fvisibility=hidden -Wl,-z,nodelete -Wl,--version-script="$NEG_DIR/neg_ver_1.lds" \
  "$NEG_DIR/neg_tls_dtor.cc" -o "$NEG_DIR/libneg_tls_dtor.so"
run_negative_case "forbidden-tls-dtor" "$NEG_DIR/libneg_tls_dtor.so" "$NEG_DIR/neg_wl_1.txt" "@@SLUICE_1.0" \
  "[FAIL] Forbidden TLS runtime references found: __cxa_thread_atexit" "$NEG_DIR/neg_tls_dtor.log" 1

# Neg 6: Stripped binary check (.symtab missing ONLY)
cc -shared -fPIC -fvisibility=hidden -Wl,-z,nodelete -Wl,--version-script="$NEG_DIR/neg_ver_1.lds" \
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
cc -shared -fPIC -fvisibility=hidden -Wl,-z,nodelete -Wl,--version-script="$NEG_DIR/neg_ver_1.lds" \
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
c++ -std=c++17 -O2 -fno-exceptions -fno-rtti -shared -fPIC -fvisibility=hidden -Wl,-z,nodelete \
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
c++ -std=c++17 -O2 -fno-exceptions -fno-rtti -D_GLIBCXX_USE_CXX11_ABI=0 -shared -fPIC -fvisibility=hidden -Wl,-z,nodelete \
  -Wl,--version-script="$NEG_DIR/neg_ver_1.lds" \
  "$NEG_DIR/neg_old_abi_const_string.cc" -o "$NEG_DIR/libneg_old_abi_const_string.so"
run_negative_case "forbidden-old-abi-const-string" "$NEG_DIR/libneg_old_abi_const_string.so" "$NEG_DIR/neg_wl_1.txt" "@@SLUICE_1.0" \
  "[FAIL] Forbidden dynamic symbol(s) found: _ZNKSs4findEPKcmm" "$NEG_DIR/neg_old_abi_const_string.log"

echo "ALL SYMBOL AUDITS PASSED."
