#!/usr/bin/env bash
set -euo pipefail
export LC_ALL=C

# Verifies SLUICE_1.0 -> SLUICE_1.3, SLUICE_1.1 -> SLUICE_1.3, and frozen SLUICE_1.2
# drop-in binary compatibility WITHOUT relinking:
# 1. Builds a link-time stub libsluice.so.1 exporting ONLY SLUICE_1.0 symbols.
# 2. Compiles a strict C99 consumer executable (-std=c99 -Werror) against the frozen SLUICE_1.0
#    header snapshot (tests/abi/v1_0) and the 1.0 stub.
# 3. Deletes the stub .so and verifies via readelf --dyn-syms -W / -V that the consumer references ONLY
#    @SLUICE_1.0 symbols (zero SLUICE_1.1/1.2/1.3 references).
# 4. Runs the un-relinked binary in an isolated symlink dir (env -u LD_PRELOAD, LD_LIBRARY_PATH=$RUN_LIB_DIR)
#    loading the target SLUICE_1.3 libsluice.so.1, verifies loaded path via dladdr()+realpath(),
#    and executes the full Engine/Gate/Lane/Committer/Group lifecycle.
# 5. Repeats frozen-header stub-linked probes for SLUICE_1.1 (tests/abi/v1_1 + v0.1.0 consumer_c99.c),
#    frozen SLUICE_1.2 (tests/abi/v1_2), and frozen d3ae3b2 v0.2 C++17 consumer (Part 4b, LD_BIND_NOW=1);
#    also builds a current-header C++17 legacy-names-only consumer directly linked against $TARGET_REAL (Part 3).
# NOTE: Never uses rm -rf; cleanup uses Python shutil.rmtree.

SCRIPT_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
REPO_ROOT="$(cd "$SCRIPT_DIR/../.." && pwd)"
SO_PATH=""
INCLUDE_DIR=""
SLUICE_INCLUDE_DIR=""
ASIO_INCLUDE_DIR=""
ALLOW_MOCK_ASIO="OFF"
REQUIRE_PART3C="OFF"
SELF_TEST_ELF="OFF"

while [[ $# -gt 0 ]]; do
  case "$1" in
    --self-test-elf-verifier)
      SELF_TEST_ELF="ON"
      shift
      ;;
    --asio-include)
      ASIO_INCLUDE_DIR="$2"
      shift 2
      ;;
    --sluice-include)
      SLUICE_INCLUDE_DIR="$2"
      shift 2
      ;;
    --allow-mock-asio)
      ALLOW_MOCK_ASIO="ON"
      shift
      ;;
    --require-part3c)
      REQUIRE_PART3C="ON"
      shift
      ;;
    *)
      if [[ -z "$SO_PATH" ]]; then
        SO_PATH="$1"
      elif [[ -z "$INCLUDE_DIR" ]]; then
        INCLUDE_DIR="$1"
      else
        echo "Unexpected argument: $1" >&2
        exit 2
      fi
      shift
      ;;
  esac
done

INCLUDE_DIR="${INCLUDE_DIR:-$REPO_ROOT/tests/abi/v1_0}"
SLUICE_INCLUDE_DIR="${SLUICE_INCLUDE_DIR:-$REPO_ROOT/include}"

# P2-R3-B01: Single shared ELF bucket verifier helper (used by both offline self-test and Linux Part 3c).
emit_elf_verifier_py() {
  local out_py="$1"
  cat > "$out_py" <<'PYEOF'
import re
import sys


def parse_whitelist(wl_path: str) -> dict:
    wl = {}
    ver_re = re.compile(r"^@@(SLUICE_1\.[0-9]+)$")
    with open(wl_path, encoding="utf-8") as f:
        for lineno, line in enumerate(f, 1):
            s = line.strip()
            if not s or s.startswith("#"):
                continue
            parts = s.split()
            if len(parts) != 2:
                raise ValueError(f"Malformed whitelist line {lineno}: {line!r}")
            sym, raw_ver = parts
            m = ver_re.match(raw_ver)
            if not m:
                raise ValueError(f"Invalid whitelist version token at line {lineno}: {raw_ver!r}")
            if sym in wl:
                raise ValueError(f"Duplicate whitelist symbol at line {lineno}: {sym}")
            wl[sym] = m.group(1)
    if not wl:
        raise ValueError("Empty whitelist")
    if len(wl) != 102:
        raise ValueError(f"Expected 102 frozen symbols, got {len(wl)}")
    return wl


def check_elf_buckets(wl: dict, label: str, allowed_re: str, req_syms_s: str,
                      dynsyms_out: str, verinfo_out: str) -> tuple:
    allowed_pat = re.compile(f"^({allowed_re})$")
    und_pairs = []
    for line in dynsyms_out.splitlines():
        cols = line.split()
        if len(cols) >= 8 and cols[6] == "UND" and cols[7].startswith("slc_"):
            symver = cols[7]
            if "@" not in symver:
                return False, f"[FAIL] {label}: unversioned UND symbol {symver}"
            sym, ver = symver.split("@", 1)
            ver = ver.lstrip("@")
            und_pairs.append((sym, ver))

    if not und_pairs:
        return False, f"[FAIL] {label}: zero UND slc_* symbols found"

    found_syms = {}
    for sym, ver in und_pairs:
        if sym not in wl:
            return False, f"[FAIL] {label}: unknown non-whitelisted UND symbol {sym}@{ver}"
        expected_ver = wl[sym]
        if ver != expected_ver:
            return False, (f"[FAIL] {label}: symbol {sym} bound to wrong bucket @{ver} "
                           f"(frozen whitelist requires @{expected_ver})")
        if not allowed_pat.match(ver):
            return False, f"[FAIL] {label}: forbidden symbol version {sym}@{ver} (allowed: {allowed_re})"
        found_syms[sym] = ver

    in_sluice_provider = False
    sluice_needs = set()
    for line in verinfo_out.splitlines():
        m_file = re.search(r"File:\s+(\S+)", line)
        if m_file:
            in_sluice_provider = (m_file.group(1) == "libsluice.so.1")
            continue
        if in_sluice_provider:
            m_name = re.search(r"Name:\s+(\S+)", line)
            if m_name:
                sluice_needs.add(m_name.group(1))

    if not sluice_needs:
        return False, f"[FAIL] {label}: no libsluice.so.1 Version needs entries found in --version-info"

    for v in sorted(sluice_needs):
        if not allowed_pat.match(v):
            return False, f"[FAIL] {label}: forbidden libsluice.so.1 version-need {v} (allowed: {allowed_re})"

    needed_by_syms = set(found_syms.values())
    if not needed_by_syms.issubset(sluice_needs):
        return False, (f"[FAIL] {label}: version-needs {sluice_needs} missing symbol buckets "
                       f"{needed_by_syms - sluice_needs}")

    for req in req_syms_s.split():
        if req not in found_syms:
            return False, f"[FAIL] {label}: required symbol {req} missing from UND dyn-syms"

    return True, "OK"


def _require(cond: bool, msg: str) -> None:
    if not cond:
        raise RuntimeError(msg)


def run_self_test(wl_path: str) -> None:
    wl = parse_whitelist(wl_path)
    _require(len(wl) == 102, f"Expected 102 frozen symbols, got {len(wl)}")
    _require(wl["slc_gate_release_batch"] == "SLUICE_1.10", f"unexpected: {wl['slc_gate_release_batch']}")
    _require(wl["slc_lane_release_permit_batch"] == "SLUICE_1.10", f"unexpected: {wl['slc_lane_release_permit_batch']}")
    _require(wl["slc_committer_watch_window_ex"] == "SLUICE_1.9", f"unexpected: {wl['slc_committer_watch_window_ex']}")
    _require(wl["slc_committer_cancel_window_watch"] == "SLUICE_1.9", f"unexpected: {wl['slc_committer_cancel_window_watch']}")
    _require(wl["slc_cq_close_and_quiesce"] == "SLUICE_1.9", f"unexpected: {wl['slc_cq_close_and_quiesce']}")
    _require(wl["slc_engine_post_batch"] == "SLUICE_1.9", f"unexpected: {wl['slc_engine_post_batch']}")
    _require(wl["slc_committer_complete_batch"] == "SLUICE_1.9", f"unexpected: {wl['slc_committer_complete_batch']}")
    _require(wl["slc_committer_watch_window"] == "SLUICE_1.8", f"unexpected: {wl['slc_committer_watch_window']}")
    _require(wl["slc_committer_disarm_window_watch"] == "SLUICE_1.8", f"unexpected: {wl['slc_committer_disarm_window_watch']}")
    _require(wl["slc_timer_create"] == "SLUICE_1.7", f"unexpected: {wl['slc_timer_create']}")
    _require(wl["slc_timer_arm_op"] == "SLUICE_1.7", f"unexpected: {wl['slc_timer_arm_op']}")
    _require(wl["slc_cq_get_stats"] == "SLUICE_1.7", f"unexpected: {wl['slc_cq_get_stats']}")
    _require(wl["slc_engine_get_latency"] == "SLUICE_1.7", f"unexpected: {wl['slc_engine_get_latency']}")
    _require(wl["slc_monotonic_now_ns"] == "SLUICE_1.7", f"unexpected: {wl['slc_monotonic_now_ns']}")
    _require(wl["slc_engine_drain_trace"] == "SLUICE_1.6", f"unexpected: {wl['slc_engine_drain_trace']}")
    _require(wl["slc_engine_set_trace_mask"] == "SLUICE_1.6", f"unexpected: {wl['slc_engine_set_trace_mask']}")
    _require(wl["slc_engine_get_trace_mask"] == "SLUICE_1.6", f"unexpected: {wl['slc_engine_get_trace_mask']}")
    _require(wl["slc_gate_try_acquire"] == "SLUICE_1.4", f"unexpected: {wl['slc_gate_try_acquire']}")
    _require(wl["slc_engine_create"] == "SLUICE_1.0", f"unexpected: {wl['slc_engine_create']}")
    _require(wl["slc_cq_create"] == "SLUICE_1.3", f"unexpected: {wl['slc_cq_create']}")

    verinfo_ok = (
        "Version needs section '.gnu.version_r' contains 1 entry:\n"
        "  0x0000: Version: 1  File: libsluice.so.1  Cnt: 3\n"
        "  0x0010:   Name: SLUICE_1.0  Flags: none  Version: 2\n"
        "  0x0020:   Name: SLUICE_1.3  Flags: none  Version: 3\n"
        "  0x0030:   Name: SLUICE_1.4  Flags: none  Version: 4\n"
    )
    dynsyms_pos = (
        "   1: 0000000000000000     0 FUNC    GLOBAL DEFAULT  UND slc_engine_create@SLUICE_1.0\n"
        "   2: 0000000000000000     0 FUNC    GLOBAL DEFAULT  UND slc_cq_create@SLUICE_1.3\n"
        "   3: 0000000000000000     0 FUNC    GLOBAL DEFAULT  UND slc_gate_try_acquire@SLUICE_1.4\n"
    )
    ok, msg = check_elf_buckets(
        wl, "selftest_pos", "SLUICE_1.0|SLUICE_1.3|SLUICE_1.4",
        "slc_engine_create slc_cq_create slc_gate_try_acquire", dynsyms_pos, verinfo_ok)
    _require(ok, f"Expected positive ELF self-test to pass, got: {msg}")

    # Negative control: slc_gate_try_acquire bound to @SLUICE_1.3 (in allowed_re, but wrong bucket!)
    dynsyms_neg = (
        "   1: 0000000000000000     0 FUNC    GLOBAL DEFAULT  UND slc_engine_create@SLUICE_1.0\n"
        "   2: 0000000000000000     0 FUNC    GLOBAL DEFAULT  UND slc_gate_try_acquire@SLUICE_1.3\n"
    )
    ok_neg, msg_neg = check_elf_buckets(
        wl, "selftest_neg", "SLUICE_1.0|SLUICE_1.3|SLUICE_1.4",
        "slc_engine_create slc_gate_try_acquire", dynsyms_neg, verinfo_ok)
    _require((not ok_neg) and ("wrong bucket" in msg_neg),
             f"Expected wrong-bucket rejection, got: {ok_neg}, {msg_neg}")

    # Negative control 2: unexpected Name: token in libsluice.so.1 version-needs
    verinfo_bad_need = verinfo_ok + "  0x0040:   Name: SLUICE_9.9  Flags: none  Version: 5\n"
    ok_need, msg_need = check_elf_buckets(
        wl, "selftest_bad_need", "SLUICE_1.0|SLUICE_1.3|SLUICE_1.4",
        "slc_engine_create slc_cq_create slc_gate_try_acquire", dynsyms_pos, verinfo_bad_need)
    _require((not ok_need) and ("forbidden libsluice.so.1 version-need" in msg_need),
             f"got: {ok_need}, {msg_need}")


if __name__ == "__main__":
    if len(sys.argv) == 3 and sys.argv[1] == "--self-test":
        run_self_test(sys.argv[2])
        sys.exit(0)
    wl_path, label, allowed_re, req_syms_s, dynsyms_out, verinfo_out = sys.argv[1:7]
    wl = parse_whitelist(wl_path)
    ok, msg = check_elf_buckets(wl, label, allowed_re, req_syms_s, dynsyms_out, verinfo_out)
    if not ok:
        print(msg, file=sys.stderr)
        sys.exit(1)
PYEOF
}

if [[ "$SELF_TEST_ELF" == "ON" ]]; then
  ST_DIR="$(mktemp -d "${TMPDIR:-/tmp}/sluice_elf_selftest.XXXXXX")"
  trap 'python3 -c "import shutil,sys; shutil.rmtree(sys.argv[1], ignore_errors=True)" "$ST_DIR"' EXIT
  emit_elf_verifier_py "$ST_DIR/verify_elf_buckets.py"
  python3 "$ST_DIR/verify_elf_buckets.py" --self-test "$REPO_ROOT/cmake/exports_whitelist.txt"
  echo "[PASS] test_abi_1_0_compat ELF bucket verifier offline self-test (95-symbol whitelist, 3-symbol pos + 2 neg controls)"
  exit 0
fi

if [[ -z "$SO_PATH" || ! -f "$SO_PATH" ]]; then
  echo "Usage: $0 <path/to/libsluice.so[.1[.x.y]]> [frozen_1_0_include_dir] [--asio-include <dir>]" >&2
  exit 2
fi

if [[ ! -f "$INCLUDE_DIR/sluice/sluice_c.h" ]]; then
  echo "Frozen 1.0 header not found: $INCLUDE_DIR/sluice/sluice_c.h" >&2
  exit 2
fi

CC_BIN="${CC:-cc}"
for tool in readelf python3 awk realpath sha256sum git "$CC_BIN"; do
  if ! command -v "$tool" >/dev/null 2>&1; then
    echo "Required tool not found: $tool" >&2
    exit 2
  fi
done

TARGET_REAL="$(realpath "$SO_PATH")"
if [[ ! -f "$TARGET_REAL" ]]; then
  echo "Resolved shared library does not exist: $TARGET_REAL" >&2
  exit 2
fi
TARGET_SHA="$(sha256sum "$TARGET_REAL" | awk '{print $1}')"
echo "Target shared library: $TARGET_REAL (sha256=$TARGET_SHA)"

# Verify target shared library actually provides SLUICE_1.1, SLUICE_1.2, and SLUICE_1.3 symbols alongside SLUICE_1.0
LIB_DYNSYMS="$(readelf --dyn-syms -W "$TARGET_REAL")"
if ! grep -Eq '@@SLUICE_1\.1($|[[:space:]])' <<<"$LIB_DYNSYMS"; then
  echo "[FAIL] Target library does not export @@SLUICE_1.1 symbols: $TARGET_REAL" >&2
  exit 1
fi
if ! grep -Eq '@@SLUICE_1\.2($|[[:space:]])' <<<"$LIB_DYNSYMS"; then
  echo "[FAIL] Target library does not export @@SLUICE_1.2 symbols: $TARGET_REAL" >&2
  exit 1
fi
V13_COUNT="$(grep -Ec '@@SLUICE_1\.3($|[[:space:]])' <<<"$LIB_DYNSYMS" || true)"
if [[ "$V13_COUNT" -ne 18 ]]; then
  echo "[FAIL] Target library expected 18 @@SLUICE_1.3 symbols, found $V13_COUNT: $TARGET_REAL" >&2
  exit 1
fi
V14_COUNT="$(grep -Ec '@@SLUICE_1\.4($|[[:space:]])' <<<"$LIB_DYNSYMS" || true)"
if [[ "$V14_COUNT" -ne 7 ]]; then
  echo "[FAIL] Target library expected 7 @@SLUICE_1.4 symbols, found $V14_COUNT: $TARGET_REAL" >&2
  exit 1
fi
V15_COUNT="$(grep -Ec '@@SLUICE_1\.5($|[[:space:]])' <<<"$LIB_DYNSYMS" || true)"
if [[ "$V15_COUNT" -ne 9 ]]; then
  echo "[FAIL] Target library expected 9 @@SLUICE_1.5 symbols, found $V15_COUNT: $TARGET_REAL" >&2
  exit 1
fi
V16_COUNT="$(grep -Ec '@@SLUICE_1\.6($|[[:space:]])' <<<"$LIB_DYNSYMS" || true)"
if [[ "$V16_COUNT" -ne 3 ]]; then
  echo "[FAIL] Target library expected 3 @@SLUICE_1.6 symbols, found $V16_COUNT: $TARGET_REAL" >&2
  exit 1
fi
V17_COUNT="$(grep -Ec '@@SLUICE_1\.7($|[[:space:]])' <<<"$LIB_DYNSYMS" || true)"
if [[ "$V17_COUNT" -ne 10 ]]; then
  echo "[FAIL] Target library expected 10 @@SLUICE_1.7 symbols, found $V17_COUNT: $TARGET_REAL" >&2
  exit 1
fi

WORK_DIR="$(mktemp -d)"
cleanup_dir() {
  local d="$1"
  if [[ -n "$d" && -d "$d" ]]; then
    python3 -c 'import shutil, sys; shutil.rmtree(sys.argv[1], ignore_errors=True)' "$d"
  fi
}
trap 'cleanup_dir "$WORK_DIR"' EXIT

STUB_DIR="$WORK_DIR/stub_1_0"
RUN_LIB_DIR="$WORK_DIR/run_lib"
mkdir -p "$STUB_DIR" "$RUN_LIB_DIR"
ln -s "$TARGET_REAL" "$RUN_LIB_DIR/libsluice.so.1"

# Generate SLUICE_1.0-only version script and stub library (no SLUICE_1.1 symbols exist at link time)
cat > "$STUB_DIR/sluice_1_0.lds" <<'EOF'
SLUICE_1.0 {
  global:
    slc_abi_version;
    slc_committer_create;
    slc_committer_destroy;
    slc_committer_submit;
    slc_committer_wait_all;
    slc_engine_create;
    slc_engine_destroy;
    slc_engine_in_worker_thread;
    slc_engine_options_init;
    slc_engine_post;
    slc_engine_request_close;
    slc_engine_track_op_begin;
    slc_engine_track_op_clone;
    slc_engine_track_op_end;
    slc_engine_worker_count;
    slc_err_str;
    slc_gate_acquire_async;
    slc_gate_acquire_sync;
    slc_gate_create;
    slc_gate_destroy;
    slc_gate_release;
    slc_group_create;
    slc_group_destroy;
    slc_group_min_error;
    slc_group_report_error;
    slc_group_request_cancel;
    slc_group_seal;
    slc_group_submit;
    slc_group_wait_sync;
    slc_lane_create;
    slc_lane_destroy;
    slc_lane_ops_init;
    slc_lane_run_async;
    slc_lane_run_sync;
    slc_op_cancel;
    slc_slot_borrow;
    slc_slot_unborrow;
    slc_slot_workspace_ops_init;
  local:
    *;
};
EOF

cat > "$STUB_DIR/stub_1_0.c" <<'EOF'
void slc_abi_version(void) {}
void slc_committer_create(void) {}
void slc_committer_destroy(void) {}
void slc_committer_submit(void) {}
void slc_committer_wait_all(void) {}
void slc_engine_create(void) {}
void slc_engine_destroy(void) {}
void slc_engine_in_worker_thread(void) {}
void slc_engine_options_init(void) {}
void slc_engine_post(void) {}
void slc_engine_request_close(void) {}
void slc_engine_track_op_begin(void) {}
void slc_engine_track_op_clone(void) {}
void slc_engine_track_op_end(void) {}
void slc_engine_worker_count(void) {}
void slc_err_str(void) {}
void slc_gate_acquire_async(void) {}
void slc_gate_acquire_sync(void) {}
void slc_gate_create(void) {}
void slc_gate_destroy(void) {}
void slc_gate_release(void) {}
void slc_group_create(void) {}
void slc_group_destroy(void) {}
void slc_group_min_error(void) {}
void slc_group_report_error(void) {}
void slc_group_request_cancel(void) {}
void slc_group_seal(void) {}
void slc_group_submit(void) {}
void slc_group_wait_sync(void) {}
void slc_lane_create(void) {}
void slc_lane_destroy(void) {}
void slc_lane_ops_init(void) {}
void slc_lane_run_async(void) {}
void slc_lane_run_sync(void) {}
void slc_op_cancel(void) {}
void slc_slot_borrow(void) {}
void slc_slot_unborrow(void) {}
void slc_slot_workspace_ops_init(void) {}
EOF

"$CC_BIN" -shared -fPIC -w -Wl,-soname,libsluice.so.1 \
  -Wl,--version-script="$STUB_DIR/sluice_1_0.lds" \
  "$STUB_DIR/stub_1_0.c" -o "$STUB_DIR/libsluice.so.1"
ln -sf "libsluice.so.1" "$STUB_DIR/libsluice.so"

cat > "$WORK_DIR/consumer_1_0.c" <<'EOF'
#define _GNU_SOURCE
#include <sluice/sluice_c.h>

#include <dlfcn.h>
#include <limits.h>
#include <stdio.h>
#include <stdlib.h>
#include <string.h>

#define COMPAT_CHECK(cond)                                                       \
    do {                                                                         \
        if (!(cond)) {                                                           \
            fprintf(stderr, "COMPAT CHECK FAILED at %s:%d: %s\n",                \
                    __FILE__, __LINE__, #cond);                                  \
            abort();                                                             \
        }                                                                        \
    } while (0)

/* Pin frozen SLUICE_1.0 struct sizes at compile time */
typedef char slc_pin_op_storage_sz[(sizeof(slc_op_storage_t) == 256u) ? 1 : -1];
#if defined(__LP64__) || defined(_LP64)
typedef char slc_pin_eng_opts_sz[(sizeof(slc_engine_options_t) == 64u) ? 1 : -1];
typedef char slc_pin_ws_ops_sz[(sizeof(slc_slot_workspace_ops_t) == 64u) ? 1 : -1];
typedef char slc_pin_lane_ops_sz[(sizeof(slc_lane_ops_t) == 40u) ? 1 : -1];
#endif

enum { K_ITEMS = 8 };

typedef struct compat_artifact_s {
    uint32_t ordinal;
    uint32_t value;
} compat_artifact_t;

typedef struct compat_task_ctx_s {
    slc_engine_t eng;
    slc_gate_t gate;
    slc_lane_t lane;
    slc_committer_t committer;
    uint32_t ordinal;
} compat_task_ctx_t;

typedef struct compat_sink_state_s {
    uint32_t next_expected;
    uint32_t committed;
} compat_sink_state_t;

static slc_err_t compat_ws_init(uint32_t slot_id, void* user_ctx, void** out_ws) {
    (void)slot_id;
    (void)user_ctx;
    uint64_t* val = (uint64_t*)malloc(sizeof(uint64_t));
    if (val == NULL) {
        return SLC_ERR_NO_MEM;
    }
    *val = 0x534C4331ULL;
    *out_ws = val;
    return SLC_OK;
}

static void compat_ws_destroy(uint32_t slot_id, void* user_ctx, void* ws) {
    (void)slot_id;
    (void)user_ctx;
    free(ws);
}

static slc_err_t compat_lane_leaf(uint32_t permit_id, void* permit_ctx, void* leaf_ctx) {
    (void)permit_id;
    (void)permit_ctx;
    compat_artifact_t* art = (compat_artifact_t*)leaf_ctx;
    art->value = (art->ordinal + 1u) * 10u;
    return SLC_OK;
}

typedef struct compat_gate_cb_state_s {
    int called;
    slc_err_t ec;
} compat_gate_cb_state_t;

static void compat_gate_noop_cb(void* ctx, slc_err_t ec, slc_lease_token_t lease) {
    compat_gate_cb_state_t* st = (compat_gate_cb_state_t*)ctx;
    COMPAT_CHECK(lease == 0);
    st->called += 1;
    st->ec = ec;
}

static void compat_task_fn(uint32_t slot_id, void* slot_ws, void* raw_ctx) {
    (void)slot_id;
    (void)slot_ws;
    compat_task_ctx_t* ctx = (compat_task_ctx_t*)raw_ctx;

    COMPAT_CHECK(slc_engine_in_worker_thread(ctx->eng));

    uint32_t borrowed_id = 0;
    void* borrowed_ws = NULL;
    COMPAT_CHECK(slc_slot_borrow(ctx->eng, 0x1010ULL, &borrowed_id, &borrowed_ws) == SLC_OK);
    COMPAT_CHECK(borrowed_ws != NULL);
    COMPAT_CHECK(*(uint64_t*)borrowed_ws == 0x534C4331ULL);
    COMPAT_CHECK(slc_slot_unborrow(ctx->eng) == SLC_OK);

    slc_lease_token_t lease = 0;
    COMPAT_CHECK(slc_gate_acquire_sync(
        ctx->gate, NULL, ctx->ordinal, SLC_LANE_FAST, 128, &lease) == SLC_OK);
    COMPAT_CHECK(lease != 0);

    compat_artifact_t* art = (compat_artifact_t*)malloc(sizeof(compat_artifact_t));
    COMPAT_CHECK(art != NULL);
    art->ordinal = ctx->ordinal;
    art->value = 0u;

    slc_err_t leaf_rc = SLC_ERR_INTERNAL;
    COMPAT_CHECK(slc_lane_run_sync(
        ctx->lane, NULL, ctx->ordinal, SLC_LANE_FAST,
        compat_lane_leaf, art, &leaf_rc) == SLC_OK);
    COMPAT_CHECK(leaf_rc == SLC_OK);

    COMPAT_CHECK(slc_gate_release(ctx->gate, lease) == SLC_OK);
    COMPAT_CHECK(slc_committer_submit(ctx->committer, ctx->ordinal, art) == SLC_OK);
}

static void compat_destroy_task_ctx(void* raw_ctx) {
    free(raw_ctx);
}

static slc_err_t compat_sink_fn(uint32_t ordinal, void* artifact, void* sink_ctx) {
    compat_sink_state_t* st = (compat_sink_state_t*)sink_ctx;
    compat_artifact_t* art = (compat_artifact_t*)artifact;
    if (art == NULL || art->ordinal != ordinal || ordinal != st->next_expected) {
        return SLC_ERR_INTERNAL;
    }
    if (art->value != (ordinal + 1u) * 10u) {
        return SLC_ERR_INTERNAL;
    }
    st->next_expected += 1u;
    st->committed += 1u;
    return SLC_OK;
}

static void compat_destroy_artifact(void* artifact) {
    free(artifact);
}

int main(void) {
    const char* expect_so = getenv("SLUICE_EXPECT_SO");
    COMPAT_CHECK(expect_so != NULL && expect_so[0] != '\0');

    uint32_t (*abi_fn)(void) = &slc_abi_version;
    uintptr_t fn_addr = 0;
    memcpy(&fn_addr, &abi_fn, sizeof(fn_addr));
    Dl_info dl_info;
    memset(&dl_info, 0, sizeof(dl_info));
    COMPAT_CHECK(dladdr((const void*)fn_addr, &dl_info) != 0);
    COMPAT_CHECK(dl_info.dli_fname != NULL);
    char resolved_so[PATH_MAX];
    COMPAT_CHECK(realpath(dl_info.dli_fname, resolved_so) != NULL);
    COMPAT_CHECK(strcmp(resolved_so, expect_so) == 0);

    uint32_t ver = slc_abi_version();
    COMPAT_CHECK((ver >> 16) == 1u);
    COMPAT_CHECK(ver >= 0x00010100u);
    COMPAT_CHECK(strcmp(slc_err_str(SLC_OK), "SLC_OK") == 0);

    slc_op_storage_t cancel_op_storage;
    memset(&cancel_op_storage, 0, sizeof(cancel_op_storage));
    compat_gate_cb_state_t cancel_cb_state = {0, SLC_OK};

    slc_slot_workspace_ops_t ws_ops;
    COMPAT_CHECK(slc_slot_workspace_ops_init(&ws_ops, sizeof(ws_ops)) == SLC_OK);
    ws_ops.type_tag = 0x1010ULL;
    ws_ops.workspace_bytes = sizeof(uint64_t);
    ws_ops.init = compat_ws_init;
    ws_ops.destroy = compat_ws_destroy;

    slc_engine_options_t opts;
    COMPAT_CHECK(slc_engine_options_init(&opts, sizeof(opts)) == SLC_OK);
    opts.compute_threads = 2u;
    opts.workspace_ops = &ws_ops;

    slc_engine_t eng = NULL;
    COMPAT_CHECK(slc_engine_create(&opts, &eng) == SLC_OK);
    COMPAT_CHECK(slc_engine_worker_count(eng) == 2u);
    COMPAT_CHECK(!slc_engine_in_worker_thread(eng));

    slc_gate_t gate = NULL;
    COMPAT_CHECK(slc_gate_create(eng, 1024, 256, true, &gate) == SLC_OK);

    /* Exercise async acquire + cancel on SLUICE_1.0 ABI (storage & cb_state live at main scope) */
    {
        slc_lease_token_t hold = 0;
        COMPAT_CHECK(slc_gate_acquire_sync(gate, NULL, 0u, SLC_LANE_SLOW, 1024, &hold) == SLC_OK);
        slc_lease_token_t dummy_tok = 0;
        slc_op_t op = NULL;
        COMPAT_CHECK(slc_gate_acquire_async(
            gate, NULL, 1u, SLC_LANE_FAST, 128, &cancel_op_storage,
            compat_gate_noop_cb, &cancel_cb_state, &dummy_tok, &op) == SLC_PENDING);
        COMPAT_CHECK(slc_op_cancel(op));
        COMPAT_CHECK(slc_gate_release(gate, hold) == SLC_OK);
    }

    slc_lane_ops_t lane_ops;
    COMPAT_CHECK(slc_lane_ops_init(&lane_ops, sizeof(lane_ops)) == SLC_OK);
    slc_lane_t lane = NULL;
    COMPAT_CHECK(slc_lane_create(eng, 2u, 1u, &lane_ops, &lane) == SLC_OK);

    compat_sink_state_t sink_state = {0u, 0u};
    slc_committer_t comm = NULL;
    COMPAT_CHECK(slc_committer_create(
        eng, K_ITEMS, 4u, compat_sink_fn, compat_destroy_artifact, &sink_state, &comm) == SLC_OK);

    slc_group_t grp = NULL;
    COMPAT_CHECK(slc_group_create(eng, SLC_LANE_FAST, 0u, &grp) == SLC_OK);

    for (uint32_t i = 0; i < K_ITEMS; ++i) {
        compat_task_ctx_t* tctx = (compat_task_ctx_t*)malloc(sizeof(compat_task_ctx_t));
        COMPAT_CHECK(tctx != NULL);
        tctx->eng = eng;
        tctx->gate = gate;
        tctx->lane = lane;
        tctx->committer = comm;
        tctx->ordinal = i;
        COMPAT_CHECK(slc_group_submit(
            grp, i, SLC_PRIO_P1_COMPUTE, NULL, 0,
            compat_task_fn, tctx, compat_destroy_task_ctx) == SLC_OK);
    }

    COMPAT_CHECK(slc_group_seal(grp) == SLC_OK);
    COMPAT_CHECK(slc_group_wait_sync(grp, NULL, NULL) == SLC_OK);

    uint32_t err_ord = 99u;
    slc_err_t err_code = SLC_ERR_INTERNAL;
    COMPAT_CHECK(slc_group_min_error(grp, &err_ord, &err_code) == SLC_OK);
    COMPAT_CHECK(err_code == SLC_OK);

    COMPAT_CHECK(slc_committer_wait_all(comm, &err_ord, &err_code) == SLC_OK);
    COMPAT_CHECK(err_code == SLC_OK);
    COMPAT_CHECK(sink_state.next_expected == K_ITEMS);
    COMPAT_CHECK(sink_state.committed == K_ITEMS);

    COMPAT_CHECK(slc_group_destroy(grp) == SLC_OK);
    COMPAT_CHECK(slc_committer_destroy(comm) == SLC_OK);
    COMPAT_CHECK(slc_lane_destroy(lane) == SLC_OK);
    COMPAT_CHECK(slc_gate_destroy(gate) == SLC_OK);
    COMPAT_CHECK(slc_engine_request_close(eng) == SLC_OK);
    COMPAT_CHECK(slc_engine_destroy(eng, 5000u) == SLC_OK);

    COMPAT_CHECK(cancel_cb_state.called == 1);
    COMPAT_CHECK(cancel_cb_state.ec == SLC_ERR_CANCELLED);

    printf("test_abi_1_0_compat passed (loaded=%s abi=0x%08x)\n", resolved_so, ver);
    return 0;
}
EOF

"$CC_BIN" -std=c99 -Wall -Wextra -Wpedantic -Werror -O2 \
  -I"$INCLUDE_DIR" "$WORK_DIR/consumer_1_0.c" \
  -L"$STUB_DIR" -lsluice -ldl -o "$WORK_DIR/consumer_1_0"

# Remove stub library completely so consumer_1_0 can only load the real 1.3 library
cleanup_dir "$STUB_DIR"
if [[ -e "$STUB_DIR" ]]; then
  echo "[FAIL] Failed to delete stub dir: $STUB_DIR" >&2
  exit 1
fi

# Verify ELF dynamic symbols and version requirements on consumer_1_0
SYMS_OUT="$(readelf --dyn-syms -W "$WORK_DIR/consumer_1_0")"
BAD_SYMS="$(printf '%s\n' "$SYMS_OUT" | awk '
  {
    for (i = 1; i <= NF; ++i) {
      if ($i ~ /^slc_/) {
        sym = $i
        if (sym !~ /^slc_[a-z0-9_]+@SLUICE_1\.0$/ || sym ~ /get_stats/) {
          print sym
        }
      }
    }
  }
')"
if [[ -n "$BAD_SYMS" ]]; then
  echo "[FAIL] consumer_1_0 has non-SLUICE_1.0 symbol references:" >&2
  printf '%s\n' "$BAD_SYMS" >&2
  exit 1
fi

SLC_10_COUNT="$(printf '%s\n' "$SYMS_OUT" | awk '
  {
    for (i = 1; i <= NF; ++i) {
      if ($i ~ /^slc_[a-z0-9_]+@SLUICE_1\.0$/) {
        seen[$i] = 1
      }
    }
  }
  END { print length(seen) }
')"
if [[ "$SLC_10_COUNT" -lt 31 ]]; then
  echo "[FAIL] Expected at least 31 @SLUICE_1.0 references in consumer_1_0, got $SLC_10_COUNT" >&2
  exit 1
fi

VER_OUT="$(readelf -V "$WORK_DIR/consumer_1_0")"
if ! grep -q 'Name: SLUICE_1\.0' <<<"$VER_OUT"; then
  echo "[FAIL] SLUICE_1.0 version requirement missing from consumer_1_0" >&2
  exit 1
fi
if grep -q 'SLUICE_1\.1' <<<"$VER_OUT"; then
  echo "[FAIL] Forbidden SLUICE_1.1 version requirement found in consumer_1_0" >&2
  exit 1
fi
if grep -q 'SLUICE_1\.2' <<<"$VER_OUT"; then
  echo "[FAIL] Forbidden SLUICE_1.2 version requirement found in consumer_1_0" >&2
  exit 1
fi
if grep -q 'SLUICE_1\.3' <<<"$VER_OUT"; then
  echo "[FAIL] Forbidden SLUICE_1.3 version requirement found in consumer_1_0" >&2
  exit 1
fi
if grep -q 'SLUICE_1\.4' <<<"$VER_OUT"; then
  echo "[FAIL] Forbidden SLUICE_1.4 version requirement found in consumer_1_0" >&2
  exit 1
fi
if grep -q 'SLUICE_1\.5' <<<"$VER_OUT"; then
  echo "[FAIL] Forbidden SLUICE_1.5 version requirement found in consumer_1_0" >&2
  exit 1
fi
if grep -q 'SLUICE_1\.6' <<<"$VER_OUT"; then
  echo "[FAIL] Forbidden SLUICE_1.6 version requirement found in consumer_1_0" >&2
  exit 1
fi
if grep -q 'SLUICE_1\.7' <<<"$VER_OUT"; then
  echo "[FAIL] Forbidden SLUICE_1.7 version requirement found in consumer_1_0" >&2
  exit 1
fi

# Run the un-relinked SLUICE_1.0 binary against the isolated SLUICE_1.3 shared library symlink
if command -v timeout >/dev/null 2>&1; then
  env -u LD_PRELOAD LD_LIBRARY_PATH="$RUN_LIB_DIR" SLUICE_EXPECT_SO="$TARGET_REAL" \
    timeout 60 "$WORK_DIR/consumer_1_0"
else
  env -u LD_PRELOAD LD_LIBRARY_PATH="$RUN_LIB_DIR" SLUICE_EXPECT_SO="$TARGET_REAL" \
    "$WORK_DIR/consumer_1_0"
fi
echo "SLUICE_1.0 -> SLUICE_1.3 binary compatibility check passed ($SLC_10_COUNT @SLUICE_1.0 symbols verified)"

# ==============================================================================
# Part 2: Compatibility probe built against frozen v0.1.0 header
#         (tests/abi/v1_1/sluice/sluice_c.h from v0.1.0 tag b286803)
#         Verifies all 5/5 SLUICE_1.1 get_stats exports drop-in on SLUICE_1.3.
# ==============================================================================
INCLUDE_1_1_DIR="$REPO_ROOT/tests/abi/v1_1"
if [[ ! -f "$INCLUDE_1_1_DIR/sluice/sluice_c.h" ]]; then
  echo "[FAIL] Frozen 1.1 header not found: $INCLUDE_1_1_DIR/sluice/sluice_c.h" >&2
  exit 1
fi
EXPECTED_FROZEN_1_1_SHA="583e3fdb45a3c790fb7e5bd9b54f62acb0b90a3bad64977c468e6e093a1a13e6"
FROZEN_1_1_SHA="$(sha256sum "$INCLUDE_1_1_DIR/sluice/sluice_c.h" | awk '{print $1}')"
if [[ "$FROZEN_1_1_SHA" != "$EXPECTED_FROZEN_1_1_SHA" ]]; then
  echo "[FAIL] Frozen 1.1 header SHA-256 mismatch: expected $EXPECTED_FROZEN_1_1_SHA, got $FROZEN_1_1_SHA" >&2
  exit 1
fi
echo "Frozen 1.1 header verified: $INCLUDE_1_1_DIR/sluice/sluice_c.h (sha256=$FROZEN_1_1_SHA)"

STUB_1_1_DIR="$WORK_DIR/stub_1_1"
mkdir -p "$STUB_1_1_DIR"
cat > "$STUB_1_1_DIR/sluice_1_1.lds" <<'EOF'
SLUICE_1.0 {
  global:
    slc_abi_version;
    slc_committer_create;
    slc_committer_destroy;
    slc_engine_create;
    slc_engine_destroy;
    slc_engine_options_init;
    slc_gate_acquire_sync;
    slc_gate_create;
    slc_gate_destroy;
    slc_gate_release;
    slc_group_create;
    slc_group_destroy;
    slc_group_seal;
    slc_group_submit;
    slc_group_wait_sync;
    slc_lane_create;
    slc_lane_destroy;
    slc_lane_ops_init;
    slc_lane_run_sync;
    slc_lane_run_async;
  local:
    *;
};
SLUICE_1.1 {
  global:
    slc_engine_get_stats;
    slc_gate_get_stats;
    slc_lane_get_stats;
    slc_group_get_stats;
    slc_committer_get_stats;
} SLUICE_1.0;
EOF
cat > "$STUB_1_1_DIR/stub_1_1.c" <<'EOF'
void slc_abi_version(void) {}
void slc_committer_create(void) {}
void slc_committer_destroy(void) {}
void slc_engine_create(void) {}
void slc_engine_destroy(void) {}
void slc_engine_options_init(void) {}
void slc_gate_acquire_sync(void) {}
void slc_gate_create(void) {}
void slc_gate_destroy(void) {}
void slc_gate_release(void) {}
void slc_group_create(void) {}
void slc_group_destroy(void) {}
void slc_group_seal(void) {}
void slc_group_submit(void) {}
void slc_group_wait_sync(void) {}
void slc_lane_create(void) {}
void slc_lane_destroy(void) {}
void slc_lane_ops_init(void) {}
void slc_lane_run_sync(void) {}
void slc_lane_run_async(void) {}
void slc_engine_get_stats(void) {}
void slc_gate_get_stats(void) {}
void slc_lane_get_stats(void) {}
void slc_group_get_stats(void) {}
void slc_committer_get_stats(void) {}
EOF
"$CC_BIN" -shared -fPIC -w -Wl,-soname,libsluice.so.1 \
  -Wl,--version-script="$STUB_1_1_DIR/sluice_1_1.lds" \
  "$STUB_1_1_DIR/stub_1_1.c" -o "$STUB_1_1_DIR/libsluice.so.1"
ln -sf "libsluice.so.1" "$STUB_1_1_DIR/libsluice.so"

cat > "$WORK_DIR/consumer_1_1.c" <<'EOF'
#include <sluice/sluice_c.h>
#include <stdio.h>
#include <stdlib.h>
#include <string.h>

#define CHECK11(cond) do { if (!(cond)) { fprintf(stderr, "1.1 CHECK FAILED %d: %s\n", __LINE__, #cond); abort(); } } while (0)

static slc_err_t probe_sink_fn(uint32_t ordinal, void* artifact, void* sink_ctx) {
    (void)ordinal;
    (void)artifact;
    (void)sink_ctx;
    return SLC_OK;
}

static void probe_destroy_artifact(void* artifact) {
    (void)artifact;
}

int main(void) {
    uint32_t ver = slc_abi_version();
    CHECK11(SLC_ABI_MAJOR(ver) == 1u && ver >= SLC_ABI_VERSION_1_1);

    slc_engine_options_t opts;
    CHECK11(slc_engine_options_init(&opts, sizeof(opts)) == SLC_OK);
    opts.compute_threads = 1u;
    slc_engine_t eng = NULL;
    CHECK11(slc_engine_create(&opts, &eng) == SLC_OK);

    slc_engine_stats_t es;
    memset(&es, 0, sizeof(es));
    es.struct_size = sizeof(es);
    es.abi_version = SLC_ABI_VERSION_1_1;
    CHECK11(slc_engine_get_stats(eng, &es) == SLC_OK);
    CHECK11(es.abi_version == SLC_ABI_VERSION_1_1);
    CHECK11(es.worker_count == 1u);

    slc_gate_t gate = NULL;
    CHECK11(slc_gate_create(eng, 512, 128, true, &gate) == SLC_OK);
    slc_gate_stats_t gs;
    memset(&gs, 0, sizeof(gs));
    gs.struct_size = sizeof(gs);
    gs.abi_version = SLC_ABI_VERSION_1_1;
    CHECK11(slc_gate_get_stats(gate, &gs) == SLC_OK);
    CHECK11(gs.abi_version == SLC_ABI_VERSION_1_1 && gs.total_bytes == 512);

    slc_lane_ops_t lops;
    CHECK11(slc_lane_ops_init(&lops, sizeof(lops)) == SLC_OK);
    slc_lane_t lane = NULL;
    CHECK11(slc_lane_create(eng, 2, 1, &lops, &lane) == SLC_OK);
    slc_lane_stats_t ls;
    memset(&ls, 0, sizeof(ls));
    ls.struct_size = sizeof(ls);
    ls.abi_version = SLC_ABI_VERSION_1_1;
    CHECK11(slc_lane_get_stats(lane, &ls) == SLC_OK);
    CHECK11(ls.abi_version == SLC_ABI_VERSION_1_1 && ls.capacity_k == 2u);

    slc_group_t grp = NULL;
    CHECK11(slc_group_create(eng, SLC_LANE_FAST, 0u, &grp) == SLC_OK);
    slc_group_stats_t grps;
    memset(&grps, 0, sizeof(grps));
    grps.struct_size = sizeof(grps);
    grps.abi_version = SLC_ABI_VERSION_1_1;
    CHECK11(slc_group_get_stats(grp, &grps) == SLC_OK);
    CHECK11(grps.abi_version == SLC_ABI_VERSION_1_1);

    slc_committer_t comm = NULL;
    CHECK11(slc_committer_create(eng, 4u, 2u, probe_sink_fn, probe_destroy_artifact, NULL, &comm) == SLC_OK);
    slc_committer_stats_t cs;
    memset(&cs, 0, sizeof(cs));
    cs.struct_size = sizeof(cs);
    cs.abi_version = SLC_ABI_VERSION_1_1;
    CHECK11(slc_committer_get_stats(comm, &cs) == SLC_OK);
    CHECK11(cs.abi_version == SLC_ABI_VERSION_1_1 && cs.total_items == 4u);

    CHECK11(slc_committer_destroy(comm) == SLC_OK);
    CHECK11(slc_group_destroy(grp) == SLC_OK);
    CHECK11(slc_lane_destroy(lane) == SLC_OK);
    CHECK11(slc_gate_destroy(gate) == SLC_OK);
    CHECK11(slc_engine_destroy(eng, 5000u) == SLC_OK);
    printf("frozen-v0.1.0-header 1.1 probe passed (5/5 get_stats, abi=0x%08x)\n", ver);
    return 0;
}
EOF
"$CC_BIN" -std=c99 -Wall -Wextra -Wpedantic -Werror -O2 \
  -I"$INCLUDE_1_1_DIR" "$WORK_DIR/consumer_1_1.c" \
  -L"$STUB_1_1_DIR" -lsluice -o "$WORK_DIR/consumer_1_1"

# Also compile the unmodified historical v0.1.0 (tag b286803) consumer_c99.c against the 1.1 stub
ORIG_C99_COMMIT="b286803"
ORIG_C99_PATH="tests/packaging/consumer_test/consumer_c99.c"
EXPECTED_ORIG_C99_SHA="35736990637aacea96670e476ddad57f7ece1929f6a2879ca031bc9f3d05de25"
git -C "$REPO_ROOT" show "${ORIG_C99_COMMIT}:${ORIG_C99_PATH}" > "$WORK_DIR/orig_v010_consumer_c99.c"
ORIG_C99_SRC_SHA="$(sha256sum "$WORK_DIR/orig_v010_consumer_c99.c" | awk '{print $1}')"
if [[ "$ORIG_C99_SRC_SHA" != "$EXPECTED_ORIG_C99_SHA" ]]; then
  echo "[FAIL] Unmodified v0.1.0 consumer_c99.c SHA-256 mismatch: expected $EXPECTED_ORIG_C99_SHA, got $ORIG_C99_SRC_SHA" >&2
  exit 1
fi
"$CC_BIN" -std=c99 -Wall -Wextra -Wpedantic -Werror -O2 \
  -I"$INCLUDE_1_1_DIR" "$WORK_DIR/orig_v010_consumer_c99.c" \
  -L"$STUB_1_1_DIR" -lsluice -o "$WORK_DIR/orig_v010_consumer_c99"
ORIG_C99_ELF_SHA="$(sha256sum "$WORK_DIR/orig_v010_consumer_c99" | awk '{print $1}')"
cleanup_dir "$STUB_1_1_DIR"

SYMS_1_1_OUT="$(readelf --dyn-syms -W "$WORK_DIR/consumer_1_1")"
for sym11 in slc_engine_get_stats slc_gate_get_stats slc_lane_get_stats slc_group_get_stats slc_committer_get_stats; do
  if ! grep -q "${sym11}@SLUICE_1\.1" <<<"$SYMS_1_1_OUT"; then
    echo "[FAIL] consumer_1_1 missing ${sym11}@SLUICE_1.1 import" >&2
    exit 1
  fi
done
VER_1_1_OUT="$(readelf -W --version-info "$WORK_DIR/consumer_1_1")"
if ! grep -q 'Name: SLUICE_1\.1' <<<"$VER_1_1_OUT"; then
  echo "[FAIL] SLUICE_1.1 version requirement missing from consumer_1_1" >&2
  exit 1
fi
if grep -q 'SLUICE_1\.2' <<<"$VER_1_1_OUT"; then
  echo "[FAIL] Forbidden SLUICE_1.2 version requirement found in consumer_1_1" >&2
  exit 1
fi
if grep -q 'SLUICE_1\.3' <<<"$VER_1_1_OUT"; then
  echo "[FAIL] Forbidden SLUICE_1.3 version requirement found in consumer_1_1" >&2
  exit 1
fi
if grep -q 'SLUICE_1\.4' <<<"$VER_1_1_OUT"; then
  echo "[FAIL] Forbidden SLUICE_1.4 version requirement found in consumer_1_1" >&2
  exit 1
fi
if grep -q 'SLUICE_1\.5' <<<"$VER_1_1_OUT"; then
  echo "[FAIL] Forbidden SLUICE_1.5 version requirement found in consumer_1_1" >&2
  exit 1
fi
if grep -q 'SLUICE_1\.6' <<<"$VER_1_1_OUT"; then
  echo "[FAIL] Forbidden SLUICE_1.6 version requirement found in consumer_1_1" >&2
  exit 1
fi
if grep -q 'SLUICE_1\.7' <<<"$VER_1_1_OUT"; then
  echo "[FAIL] Forbidden SLUICE_1.7 version requirement found in consumer_1_1" >&2
  exit 1
fi
env -u LD_PRELOAD LD_BIND_NOW=1 LD_LIBRARY_PATH="$RUN_LIB_DIR" "$WORK_DIR/consumer_1_1" > "$WORK_DIR/consumer_1_1.log" 2>&1
cat "$WORK_DIR/consumer_1_1.log"
OBSERVED_ABI_HEX="$(grep -oE '0x[0-9a-fA-F]+' "$WORK_DIR/consumer_1_1.log" | head -n1 || true)"
if [[ -z "$OBSERVED_ABI_HEX" ]]; then
  echo "[FAIL] Failed to extract observed ABI version hex from consumer_1_1.log" >&2
  exit 1
fi
echo "Frozen v0.1.0 header SLUICE_1.1 -> SLUICE_1.3 compatibility probe passed (5/5 get_stats verified, observed_abi=${OBSERVED_ABI_HEX}, LD_BIND_NOW=1)"

# Verify unmodified historical v0.1.0 consumer_c99 ELF imports @SLUICE_1.0/@SLUICE_1.1 (zero SLUICE_1.2/1.3)
# and loads with LD_BIND_NOW=1 on SLUICE_1.3: dynamic load + symbol binding succeed; unmodified app exits
# non-zero at its deliberate strict equality check slc_abi_version() == SLC_ABI_VERSION_1_1.
ORIG_SYMS_OUT="$(readelf --dyn-syms -W "$WORK_DIR/orig_v010_consumer_c99")"
for sym_orig in slc_engine_get_stats@SLUICE_1.1 slc_group_get_stats@SLUICE_1.1 slc_abi_version@SLUICE_1.0; do
  if ! grep -q "$sym_orig" <<<"$ORIG_SYMS_OUT"; then
    echo "[FAIL] orig_v010_consumer_c99 missing $sym_orig import" >&2
    exit 1
  fi
done
ORIG_VER_OUT="$(readelf -W --version-info "$WORK_DIR/orig_v010_consumer_c99")"
if grep -q 'SLUICE_1\.2' <<<"$ORIG_VER_OUT"; then
  echo "[FAIL] orig_v010_consumer_c99 unexpectedly references SLUICE_1.2" >&2
  exit 1
fi
if grep -q 'SLUICE_1\.3' <<<"$ORIG_VER_OUT"; then
  echo "[FAIL] orig_v010_consumer_c99 unexpectedly references SLUICE_1.3" >&2
  exit 1
fi
if grep -q 'SLUICE_1\.4' <<<"$ORIG_VER_OUT"; then
  echo "[FAIL] orig_v010_consumer_c99 unexpectedly references SLUICE_1.4" >&2
  exit 1
fi
if grep -q 'SLUICE_1\.5' <<<"$ORIG_VER_OUT"; then
  echo "[FAIL] orig_v010_consumer_c99 unexpectedly references SLUICE_1.5" >&2
  exit 1
fi
if grep -q 'SLUICE_1\.6' <<<"$ORIG_VER_OUT"; then
  echo "[FAIL] orig_v010_consumer_c99 unexpectedly references SLUICE_1.6" >&2
  exit 1
fi
if grep -q 'SLUICE_1\.7' <<<"$ORIG_VER_OUT"; then
  echo "[FAIL] orig_v010_consumer_c99 unexpectedly references SLUICE_1.7" >&2
  exit 1
fi
set +e
(
  ulimit -c 0
  env -u LD_PRELOAD LD_BIND_NOW=1 LD_LIBRARY_PATH="$RUN_LIB_DIR" "$WORK_DIR/orig_v010_consumer_c99"
) > "$WORK_DIR/orig_v010.log" 2>&1
ORIG_RC=$?
set -e
if [[ "$ORIG_RC" -ne 134 ]]; then
  echo "[FAIL] Unmodified v0.1.0 consumer_c99 exited with rc=${ORIG_RC} (expected SIGABRT rc=134 at == SLC_ABI_VERSION_1_1 check)" >&2
  cat "$WORK_DIR/orig_v010.log" >&2
  exit 1
fi
if grep -qiE 'symbol lookup error|undefined symbol|version .* not found|error while loading shared libraries' "$WORK_DIR/orig_v010.log"; then
  echo "[FAIL] Dynamic linker/symbol binding failed for unmodified v0.1.0 consumer_c99:" >&2
  cat "$WORK_DIR/orig_v010.log" >&2
  exit 1
fi
if ! grep -qF 'slc_abi_version() == SLC_ABI_VERSION_1_1' "$WORK_DIR/orig_v010.log"; then
  echo "[FAIL] Unmodified v0.1.0 consumer_c99 failed at unexpected location (expected strict == SLC_ABI_VERSION_1_1 check):" >&2
  cat "$WORK_DIR/orig_v010.log" >&2
  exit 1
fi
echo "Historical v0.1.0 (${ORIG_C99_COMMIT}:${ORIG_C99_PATH}, src_sha256=${ORIG_C99_SRC_SHA}, elf_sha256=${ORIG_C99_ELF_SHA}): [LOAD/BIND=PASS] LD_BIND_NOW=1 dynamic load & symbol binding succeeded on ${TARGET_REAL} (sha256=${TARGET_SHA}, target_abi=${OBSERVED_ABI_HEX}); [APP_EXIT=EXPECTED_NONZERO rc=${ORIG_RC}] unmodified app exited at strict 'slc_abi_version() == SLC_ABI_VERSION_1_1' assertion (${OBSERVED_ABI_HEX} != 0x00010100): $(tr '\n' ' ' < "$WORK_DIR/orig_v010.log")"

# ==============================================================================
# Part 3: Independent current-header C++17 legacy-names-only consumer
#         Calls ONLY ResourceLane::run_sync and ResourceLane::run_async using
#         current include/sluice/sluice.hpp, linked directly against the target
#         SLUICE_1.3 DSO; MUST bind 100% @SLUICE_1.0 with ZERO SLUICE_1.1,
#         SLUICE_1.2, and SLUICE_1.3 requirements (plus negative control).
#         (Frozen d3ae3b2 v0.2 C++17 drop-in compat using frozen headers + stub
#         is verified separately in Part 4b.)
# ==============================================================================
verify_elf_1_0_version_only() {
  local bin="$1"
  local syms_out ver_out bad_slc
  syms_out="$(readelf --dyn-syms -W "$bin")"
  bad_slc="$(printf '%s\n' "$syms_out" | awk '
    NR > 3 && NF >= 8 && $7 == "UND" {
      sym = $8
      if (sym ~ /^slc_/ && sym !~ /^slc_[a-z0-9_]+@SLUICE_1\.0$/) {
        print sym
      }
    }
  ')"
  if [[ -n "$bad_slc" ]]; then
    echo "[FAIL] $bin has non-SLUICE_1.0 UND slc_* symbol(s): $bad_slc" >&2
    return 1
  fi
  ver_out="$(readelf -W --version-info "$bin")"
  if ! grep -q 'Name: SLUICE_1\.0' <<<"$ver_out"; then
    echo "[FAIL] $bin missing SLUICE_1.0 version requirement" >&2
    return 1
  fi
  if grep -q 'SLUICE_1\.1' <<<"$ver_out"; then
    echo "[FAIL] $bin unexpectedly requires SLUICE_1.1!" >&2
    return 1
  fi
  if grep -q 'SLUICE_1\.2' <<<"$ver_out"; then
    echo "[FAIL] $bin unexpectedly requires SLUICE_1.2!" >&2
    return 1
  fi
  if grep -q 'SLUICE_1\.3' <<<"$ver_out"; then
    echo "[FAIL] $bin unexpectedly requires SLUICE_1.3!" >&2
    return 1
  fi
  if grep -q 'SLUICE_1\.4' <<<"$ver_out"; then
    echo "[FAIL] $bin unexpectedly requires SLUICE_1.4!" >&2
    return 1
  fi
  if grep -q 'SLUICE_1\.5' <<<"$ver_out"; then
    echo "[FAIL] $bin unexpectedly requires SLUICE_1.5!" >&2
    return 1
  fi
  if grep -q 'SLUICE_1\.6' <<<"$ver_out"; then
    echo "[FAIL] $bin unexpectedly requires SLUICE_1.6!" >&2
    return 1
  fi
  if grep -q 'SLUICE_1\.7' <<<"$ver_out"; then
    echo "[FAIL] $bin unexpectedly requires SLUICE_1.7!" >&2
    return 1
  fi
  return 0
}

verify_cxx_legacy_1_0_only() {
  local bin="$1"
  local syms_out
  syms_out="$(readelf --dyn-syms -W "$bin")"
  if ! grep -q 'slc_lane_run_sync@SLUICE_1\.0' <<<"$syms_out"; then
    echo "[FAIL] $bin missing slc_lane_run_sync@SLUICE_1.0" >&2
    return 1
  fi
  if ! grep -q 'slc_lane_run_async@SLUICE_1\.0' <<<"$syms_out"; then
    echo "[FAIL] $bin missing slc_lane_run_async@SLUICE_1.0" >&2
    return 1
  fi
  verify_elf_1_0_version_only "$bin"
}

CXX_BIN="${CXX:-c++}"
cat > "$WORK_DIR/consumer_cxx_legacy_names.cc" <<'EOF'
#include <sluice/sluice.hpp>
#include <cstdio>
#include <cstdlib>

static slc_err_t leaf_fn(uint32_t, void*, void* ctx) noexcept {
    *static_cast<int*>(ctx) += 1;
    return SLC_OK;
}
static void done_fn(void*, slc_err_t, slc_err_t) noexcept {}

int main() {
    sluice::EngineOptions opts;
    opts.compute_threads(1);
    sluice::Engine eng;
    if (sluice::Engine::create(opts, eng) != SLC_OK) std::abort();
    sluice::ResourceLane lane;
    if (sluice::ResourceLane::create(eng, 2, 1, nullptr, lane) != SLC_OK) std::abort();
    int ran = 0;
    slc_err_t lrc = SLC_ERR_INTERNAL;
    if (lane.run_sync(nullptr, 0, SLC_LANE_FAST, &leaf_fn, &ran, &lrc) != SLC_OK || ran != 1) std::abort();
    slc_op_storage_t st{};
    slc_op_t op = nullptr;
    if (lane.run_async(nullptr, 1, SLC_LANE_FAST, &st, &leaf_fn, &ran, &done_fn, nullptr, &lrc, &op) != SLC_OK || ran != 2) std::abort();
    if (lane.close() != SLC_OK) std::abort();
    if (eng.close(5000) != SLC_OK) std::abort();
    std::printf("consumer_cxx_legacy_names passed\n");
    return 0;
}
EOF
"$CXX_BIN" -std=c++17 -Wall -Wextra -Wpedantic -Werror -O2 \
  -I"$REPO_ROOT/include" "$WORK_DIR/consumer_cxx_legacy_names.cc" \
  -L"$RUN_LIB_DIR" -Wl,--no-as-needed "$TARGET_REAL" -o "$WORK_DIR/consumer_cxx_legacy_names"

verify_cxx_legacy_1_0_only "$WORK_DIR/consumer_cxx_legacy_names"
env -u LD_PRELOAD LD_LIBRARY_PATH="$RUN_LIB_DIR" "$WORK_DIR/consumer_cxx_legacy_names"

# Negative control for Part 3: importing a single @SLUICE_1.1 symbol MUST be rejected
cat > "$WORK_DIR/consumer_cxx_neg_1_1.cc" <<'EOF'
#include <sluice/sluice.hpp>
#include <cstdlib>
#include <cstring>

static slc_err_t leaf_fn(uint32_t, void*, void*) noexcept { return SLC_OK; }
static void done_fn(void*, slc_err_t, slc_err_t) noexcept {}

int main() {
    sluice::EngineOptions opts;
    opts.compute_threads(1);
    sluice::Engine eng;
    if (sluice::Engine::create(opts, eng) != SLC_OK) std::abort();
    sluice::ResourceLane lane;
    if (sluice::ResourceLane::create(eng, 2, 1, nullptr, lane) != SLC_OK) std::abort();
    slc_err_t lrc = SLC_ERR_INTERNAL;
    (void)lane.run_sync(nullptr, 0, SLC_LANE_FAST, &leaf_fn, nullptr, &lrc);
    slc_op_storage_t st{};
    slc_op_t op = nullptr;
    (void)lane.run_async(nullptr, 1, SLC_LANE_FAST, &st, &leaf_fn, nullptr, &done_fn, nullptr, &lrc, &op);
    slc_lane_stats_t ls{};
    ls.struct_size = sizeof(ls);
    ls.abi_version = SLC_STATS_ABI_VERSION;
    (void)slc_lane_get_stats(lane.native_handle(), &ls);
    (void)lane.close();
    (void)eng.close(5000);
    return 0;
}
EOF
"$CXX_BIN" -std=c++17 -Wall -Wextra -Wpedantic -Werror -O2 \
  -I"$REPO_ROOT/include" "$WORK_DIR/consumer_cxx_neg_1_1.cc" \
  -L"$RUN_LIB_DIR" -Wl,--no-as-needed "$TARGET_REAL" -o "$WORK_DIR/consumer_cxx_neg_1_1"
if verify_cxx_legacy_1_0_only "$WORK_DIR/consumer_cxx_neg_1_1" > "$WORK_DIR/neg_1_1.log" 2>&1; then
  echo "[FAIL] Part 3 negative control (importing @SLUICE_1.1) unexpectedly passed!" >&2
  exit 1
fi
if ! grep -q 'slc_lane_get_stats@SLUICE_1\.1' "$WORK_DIR/neg_1_1.log"; then
  echo "[FAIL] Part 3 negative control failed for unexpected reason:" >&2
  cat "$WORK_DIR/neg_1_1.log" >&2
  exit 1
fi
echo "Current-header (v0.3) C++17 legacy-names-only consumer verified: 100% @SLUICE_1.0 only (ZERO SLUICE_1.1/1.2/1.3, negative control caught @SLUICE_1.1)"

# ==============================================================================
# Part 3b: First-class <sluice/cxx.hpp> 1.0-only zero symbol-version creep probe
#          Compiled across C++17/C++20 and -O0/-O2 with -fno-exceptions -fno-rtti
#          -Wall -Wextra -Wpedantic -Werror directly against $TARGET_REAL;
#          BOTH .o undefined names and final ELF @SLUICE_1.0 imports MUST equal
#          the exact 38-symbol SLUICE_1.0 whitelist (ZERO 1.1/1.2/1.3, plus 1.2 neg).
# ==============================================================================
awk '$2 == "@@SLUICE_1.0" { print $1 }' "$REPO_ROOT/cmake/exports_whitelist.txt" | sort -u > "$WORK_DIR/expected_1_0_38.txt"
WL_1_0_CNT="$(wc -l < "$WORK_DIR/expected_1_0_38.txt" | tr -d ' ')"
if [[ "$WL_1_0_CNT" -ne 38 ]]; then
  echo "[FAIL] Expected 38 @@SLUICE_1.0 symbols in exports_whitelist.txt, got $WL_1_0_CNT" >&2
  exit 1
fi

verify_cxx_v2_obj_and_elf_38() {
  local obj="$1"
  local bin="$2"
  local obj_syms elf_syms
  obj_syms="$(readelf --syms -W "$obj" | awk '$7 == "UND" && $8 ~ /^slc_/ { sub(/@.*$/, "", $8); print $8 }' | sort -u)"
  printf '%s\n' "$obj_syms" > "$WORK_DIR/actual_obj_slc.txt"
  if ! diff -u "$WORK_DIR/expected_1_0_38.txt" "$WORK_DIR/actual_obj_slc.txt"; then
    echo "[FAIL] $obj undefined slc_* symbols do not match exact 38 SLUICE_1.0 set!" >&2
    return 1
  fi
  verify_cxx_legacy_1_0_only "$bin"
  elf_syms="$(readelf --dyn-syms -W "$bin" | awk '$7 == "UND" && $8 ~ /^slc_[a-z0-9_]+@SLUICE_1\.0$/ { sub(/@SLUICE_1\.0$/, "", $8); print $8 }' | sort -u)"
  printf '%s\n' "$elf_syms" > "$WORK_DIR/actual_elf_slc.txt"
  if ! diff -u "$WORK_DIR/expected_1_0_38.txt" "$WORK_DIR/actual_elf_slc.txt"; then
    echo "[FAIL] $bin @SLUICE_1.0 dynamic symbols do not match exact 38 SLUICE_1.0 set!" >&2
    return 1
  fi
  return 0
}

cat > "$WORK_DIR/consumer_cxx_v2_1_0_only.cc" <<'EOF'
#include <sluice/cxx.hpp>
#include <atomic>
#include <cstdio>
#include <cstdlib>
#include <memory>

#define V2_CHECK(cond)                                                          \
    do {                                                                        \
        if (!(cond)) {                                                          \
            std::fprintf(stderr, "Part 3b CHECK FAILED %d: %s\n", __LINE__,     \
                         #cond);                                                \
            std::abort();                                                       \
        }                                                                       \
    } while (0)

struct V2Ws {
    uint64_t tag = 0x5632ULL;
    uint32_t enters = 0u;
    uint32_t leaves = 0u;
};
struct V2Permit {
    uint32_t calls = 0u;
};

namespace sluice {
namespace cxx {
template <>
struct slot_type_tag<V2Ws> {
    static constexpr uint64_t value = 0x2020ULL;
};
} // namespace cxx
} // namespace sluice

static void v2_ws_enter(uint32_t, V2Ws& ws) noexcept { ws.enters += 1u; }
static void v2_ws_leave(uint32_t, V2Ws& ws) noexcept { ws.leaves += 1u; }
static void v2_gate_cb(void* ctx, slc_err_t ec, slc_lease_token_t) noexcept {
    *static_cast<slc_err_t*>(ctx) = ec;
}
static slc_err_t v2_leaf_fn(uint32_t, void*, void* ctx) noexcept {
    *static_cast<int*>(ctx) += 1;
    return SLC_OK;
}
static sluice::cxx::Status v2_typed_leaf_fn(uint32_t, V2Permit& p) noexcept {
    p.calls += 1u;
    return sluice::cxx::Status::ok();
}
static void v2_done_fn(void*, slc_err_t, slc_err_t) noexcept {}
static slc_err_t v2_sink_fn(uint32_t, void* art, void* ctx) noexcept {
    (void)art;
    *static_cast<int*>(ctx) += 1;
    return SLC_OK;
}
static sluice::cxx::Status v2_typed_sink_fn(uint32_t, int& val) noexcept {
    val += 1;
    return sluice::cxx::Status::ok();
}
static sluice::cxx::Status v2_val_sink_fn(uint32_t, int& val) noexcept {
    val += 10;
    return sluice::cxx::Status::ok();
}

int main() {
    using namespace sluice::cxx;
    V2_CHECK(abi_major(abi_version()) == 1u);
    V2_CHECK(error_string(Error::cancelled) != nullptr);

    auto ws_ops = SlotWorkspaceOps::for_type<V2Ws>()
                      .on_task_enter<&v2_ws_enter>()
                      .on_task_leave<&v2_ws_leave>();
    auto lane_ops = LaneOps::for_permit<V2Permit>();

    EngineConfig ecfg{};
    ecfg.compute_threads = 1u;
    auto eng_r = Engine::create(ecfg, ws_ops);
    V2_CHECK(eng_r.has_value());
    Engine eng = std::move(*eng_r);
    V2_CHECK(eng.worker_count() == 1u);
    V2_CHECK(!eng.in_worker_thread());

    auto tr_r = eng.track_op();
    V2_CHECK(tr_r.has_value());
    auto tr2_r = tr_r->clone();
    V2_CHECK(tr2_r.has_value());
    V2_CHECK(tr2_r->end().has_value());
    V2_CHECK(tr_r->end().has_value());

    std::atomic<int> slot_ran{0};
    InPlaceTaskStorage<64> post_slot;
    V2_CHECK(eng.post_in_place(post_slot, Priority::p1_compute, LaneClass::fast,
                               [&eng, &slot_ran]() noexcept {
        V2_CHECK(with_current_slot<V2Ws>(eng, [](uint32_t, V2Ws& ws) noexcept {
            V2_CHECK(ws.tag == 0x5632ULL && ws.enters >= 1u);
        }).has_value());
        slot_ran.fetch_add(1, std::memory_order_release);
    }).has_value());
    while (slot_ran.load(std::memory_order_acquire) == 0) {}

    auto gate_r = ByteGate::create(eng, 256, 64, true);
    V2_CHECK(gate_r.has_value());
    ByteGate gate = std::move(*gate_r);
    GateRef gref = gate.ref();
    auto lease_r = gate.acquire_sync(LaneClass::fast, 256);
    V2_CHECK(lease_r.has_value());
    Lease lease = std::move(*lease_r);

    OpStorage g_st;
    slc_err_t g_ec = SLC_OK;
    auto g_async = gref.acquire_async(LaneClass::fast, 64, g_st, &v2_gate_cb, &g_ec);
    V2_CHECK(g_async.has_value() && g_async->is_pending());
    V2_CHECK(g_async->op().cancel());
    V2_CHECK(gref.release_raw(lease.detach()).has_value());
    V2_CHECK(lease.reset().has_value());

    auto lane_r = TypedResourceLane<V2Permit>::create(eng, 2u, 1u, lane_ops);
    V2_CHECK(lane_r.has_value());
    TypedResourceLane<V2Permit> lane = std::move(*lane_r);
    TypedLaneRef<V2Permit> tlref = lane.ref();
    LaneRef lref = lane.untyped_ref();
    int ran = 0;
    auto ls = lane.run_sync(LaneClass::fast, [&ran](uint32_t, V2Permit& p) noexcept -> Status {
        p.calls += 1u;
        ran += 1;
        return Status::ok();
    });
    V2_CHECK(ls.has_value() && ls->leaf_ok() && ran == 1);
    OpStorage l_st;
    auto la = lref.run_async(LaneClass::fast, l_st, &v2_leaf_fn, &ran, &v2_done_fn, nullptr);
    V2_CHECK(la.has_value() && la->is_completed() && ran == 2);
    OpStorage tl_st;
    auto tla = tlref.run_async<&v2_typed_leaf_fn>(LaneClass::fast, tl_st, &v2_done_fn, nullptr);
    V2_CHECK(tla.has_value() && tla->is_completed() && tla->result().leaf_ok());

    int committed = 0;
    auto comm_r = OrderedCommitter::create(eng, 1u, 1u, &v2_sink_fn, nullptr, &committed);
    V2_CHECK(comm_r.has_value());
    OrderedCommitter comm = std::move(*comm_r);
    V2_CHECK(comm.submit(0u, nullptr).has_value());
    V2_CHECK(comm.wait_all().has_value());
    V2_CHECK(committed == 1);

    int typed_item = 10;
    auto tcomm_r = TypedOrderedCommitter<int, NoopDeleter<int>>::create<&v2_typed_sink_fn>(eng, 1u, 1u);
    V2_CHECK(tcomm_r.has_value());
    std::unique_ptr<int, NoopDeleter<int>> tptr(&typed_item);
    V2_CHECK(tcomm_r->submit(0u, tptr).has_value());
    V2_CHECK(tcomm_r->wait_all().has_value());
    V2_CHECK(typed_item == 11);

    ValueSlot<int> vslot;
    auto vcomm_r = ValueOrderedCommitter<int>::create<&v2_val_sink_fn>(eng, 1u, 1u);
    V2_CHECK(vcomm_r.has_value());
    V2_CHECK(vcomm_r->submit_in_place(vslot, 0u, 5).has_value());
    V2_CHECK(vcomm_r->wait_all().has_value());

    auto grp_r = TaskGroup::create(eng, LaneClass::fast);
    V2_CHECK(grp_r.has_value());
    TaskGroup grp = std::move(*grp_r);
    InPlaceTaskStorage<64> g_slot;
    int g_done = 0;
    V2_CHECK(grp.submit_in_place(g_slot, 0u, Priority::p1_compute, [&g_done]() noexcept {
        g_done += 1;
    }).has_value());
    V2_CHECK(grp.report_error(1u, Error::over_budget).has_value());
    V2_CHECK(grp.request_cancel(2u, Error::cancelled).has_value());
    auto me = grp.min_error();
    V2_CHECK(me.has_value() && me->has_error() &&
             me->ordinal == 1u && me->error() == Error::over_budget);
    V2_CHECK(grp.seal().has_value());
    V2_CHECK(grp.wait_sync([]() noexcept -> Status { return Status::ok(); }).has_value());
    V2_CHECK(g_done == 1);

    V2_CHECK(grp.close().has_value());
    V2_CHECK(vcomm_r->close().has_value());
    V2_CHECK(tcomm_r->close().has_value());
    V2_CHECK(comm.close().has_value());
    V2_CHECK(lane.close().has_value());
    V2_CHECK(gate.close().has_value());
    V2_CHECK(eng.request_close().has_value());
    V2_CHECK(eng.close().has_value());
    std::printf("consumer_cxx_v2_1_0_only passed\n");
    return 0;
}
EOF

for cxx_std in c++17 c++20; do
  for opt_lvl in -O0 -O2; do
    tag="${cxx_std}_${opt_lvl#-}"
    obj_file="$WORK_DIR/consumer_cxx_v2_1_0_${tag}.o"
    bin_file="$WORK_DIR/consumer_cxx_v2_1_0_${tag}"
    "$CXX_BIN" -std="$cxx_std" "$opt_lvl" -fno-exceptions -fno-rtti -Wall -Wextra -Wpedantic -Werror \
      -I"$REPO_ROOT/include" -c "$WORK_DIR/consumer_cxx_v2_1_0_only.cc" -o "$obj_file"
    "$CXX_BIN" "$obj_file" -L"$RUN_LIB_DIR" -Wl,--no-as-needed "$TARGET_REAL" -o "$bin_file"
    verify_cxx_v2_obj_and_elf_38 "$obj_file" "$bin_file"
    env -u LD_PRELOAD LD_LIBRARY_PATH="$RUN_LIB_DIR" "$bin_file"
  done
done

# Opt-in <sluice/cxx/exceptions.hpp> 1.0-only subset probe (exceptions enabled, C++17/20 x -O0/-O2)
cat > "$WORK_DIR/consumer_cxx_v2_exceptions_1_0_subset.cc" <<'EOF'
#include <sluice/cxx/exceptions.hpp>
#include <cstdio>
#include <cstdlib>
#include <cstring>

int main() {
    using namespace sluice::cxx;
    std::error_code ec = Error::busy;
    if (std::strcmp(error_category().name(), "sluice") != 0 || ec.message().empty()) {
        std::abort();
    }
    bool caught = false;
    try {
        or_throw(Status(Error::over_budget), "probe");
    } catch (const SluiceError& ex) {
        caught = (ex.error() == Error::over_budget);
    }
    if (!caught) {
        std::abort();
    }
    int unwrapped = or_throw(Expected<int, Error>(7));
    if (unwrapped != 7) {
        std::abort();
    }
    std::printf("consumer_cxx_v2_exceptions_1_0_subset passed\n");
    return 0;
}
EOF

verify_cxx_v2_exceptions_subset_1_0() {
  local obj="$1"
  local bin="$2"
  local obj_syms elf_syms extra_syms extra_elf_syms
  obj_syms="$(readelf --syms -W "$obj" | awk '$7 == "UND" && $8 ~ /^slc_/ { sub(/@.*$/, "", $8); print $8 }' | sort -u)"
  if [[ -z "$obj_syms" ]]; then
    echo "[FAIL] $obj has no undefined slc_* symbols (expected non-empty SLUICE_1.0 subset)" >&2
    return 1
  fi
  printf '%s\n' "$obj_syms" > "$WORK_DIR/actual_exc_obj_slc.txt"
  if ! grep -qx 'slc_err_str' "$WORK_DIR/actual_exc_obj_slc.txt"; then
    echo "[FAIL] $obj missing expected slc_err_str in exceptions.hpp probe" >&2
    return 1
  fi
  extra_syms="$(comm -23 "$WORK_DIR/actual_exc_obj_slc.txt" "$WORK_DIR/expected_1_0_38.txt")"
  if [[ -n "$extra_syms" ]]; then
    echo "[FAIL] $obj imports non-SLUICE_1.0 symbols: $extra_syms" >&2
    return 1
  fi
  verify_elf_1_0_version_only "$bin"
  elf_syms="$(readelf --dyn-syms -W "$bin" | awk '$7 == "UND" && $8 ~ /^slc_[a-z0-9_]+@SLUICE_1\.0$/ { sub(/@SLUICE_1\.0$/, "", $8); print $8 }' | sort -u)"
  if [[ -z "$elf_syms" ]]; then
    echo "[FAIL] $bin has no @SLUICE_1.0 dynamic slc_* symbols" >&2
    return 1
  fi
  printf '%s\n' "$elf_syms" > "$WORK_DIR/actual_exc_elf_slc.txt"
  if ! grep -qx 'slc_err_str' "$WORK_DIR/actual_exc_elf_slc.txt"; then
    echo "[FAIL] $bin missing expected slc_err_str@SLUICE_1.0 in exceptions.hpp probe" >&2
    return 1
  fi
  extra_elf_syms="$(comm -23 "$WORK_DIR/actual_exc_elf_slc.txt" "$WORK_DIR/expected_1_0_38.txt")"
  if [[ -n "$extra_elf_syms" ]]; then
    echo "[FAIL] $bin @SLUICE_1.0 dynamic symbols outside 38-symbol whitelist: $extra_elf_syms" >&2
    return 1
  fi
  return 0
}

for cxx_std in c++17 c++20; do
  for opt_lvl in -O0 -O2; do
    tag="${cxx_std}_${opt_lvl#-}"
    obj_file="$WORK_DIR/consumer_cxx_v2_exc_${tag}.o"
    bin_file="$WORK_DIR/consumer_cxx_v2_exc_${tag}"
    "$CXX_BIN" -std="$cxx_std" "$opt_lvl" -Wall -Wextra -Wpedantic -Werror \
      -I"$REPO_ROOT/include" -c "$WORK_DIR/consumer_cxx_v2_exceptions_1_0_subset.cc" -o "$obj_file"
    "$CXX_BIN" "$obj_file" -L"$RUN_LIB_DIR" -Wl,--no-as-needed "$TARGET_REAL" -o "$bin_file"
    verify_cxx_v2_exceptions_subset_1_0 "$obj_file" "$bin_file"
    env -u LD_PRELOAD LD_LIBRARY_PATH="$RUN_LIB_DIR" "$bin_file"
  done
done

# Negative control for Part 3b: adding V2_CHECK(lease.shrink(128).has_value()) BEFORE detach()
# MUST trigger both .o (slc_gate_shrink_lease) and ELF (@SLUICE_1.2) detection even under -O2.
sed 's/V2_CHECK(gref\.release_raw(lease\.detach())\.has_value());/V2_CHECK(lease.shrink(128).has_value()); V2_CHECK(gref.release_raw(lease.detach()).has_value());/' \
  "$WORK_DIR/consumer_cxx_v2_1_0_only.cc" > "$WORK_DIR/consumer_cxx_v2_neg_1_2.cc"
if ! grep -qF 'lease.shrink(128)' "$WORK_DIR/consumer_cxx_v2_neg_1_2.cc"; then
  echo "[FAIL] Part 3b negative control sed failed to inject lease.shrink(128)!" >&2
  exit 1
fi
"$CXX_BIN" -std=c++17 -fno-exceptions -fno-rtti -Wall -Wextra -Wpedantic -Werror -O2 \
  -I"$REPO_ROOT/include" -c "$WORK_DIR/consumer_cxx_v2_neg_1_2.cc" \
  -o "$WORK_DIR/consumer_cxx_v2_neg_1_2.o"
readelf --syms -W "$WORK_DIR/consumer_cxx_v2_neg_1_2.o" | awk '$7 == "UND" && $8 ~ /^slc_/ { sub(/@.*$/, "", $8); print $8 }' | sort -u > "$WORK_DIR/actual_neg_obj_slc.txt"
if diff -u "$WORK_DIR/expected_1_0_38.txt" "$WORK_DIR/actual_neg_obj_slc.txt" >/dev/null 2>&1; then
  echo "[FAIL] Part 3b negative control .o unexpectedly matched 38 SLUICE_1.0 symbols!" >&2
  exit 1
fi
if ! grep -qx 'slc_gate_shrink_lease' "$WORK_DIR/actual_neg_obj_slc.txt"; then
  echo "[FAIL] Part 3b negative control .o missing expected slc_gate_shrink_lease!" >&2
  cat "$WORK_DIR/actual_neg_obj_slc.txt" >&2
  exit 1
fi
"$CXX_BIN" "$WORK_DIR/consumer_cxx_v2_neg_1_2.o" \
  -L"$RUN_LIB_DIR" -Wl,--no-as-needed "$TARGET_REAL" -o "$WORK_DIR/consumer_cxx_v2_neg_1_2"
if verify_cxx_legacy_1_0_only "$WORK_DIR/consumer_cxx_v2_neg_1_2" > "$WORK_DIR/v2_neg_1_2.log" 2>&1; then
  echo "[FAIL] Part 3b negative control (importing @SLUICE_1.2) unexpectedly passed!" >&2
  exit 1
fi
if ! grep -q 'slc_gate_shrink_lease@SLUICE_1\.2' "$WORK_DIR/v2_neg_1_2.log"; then
  echo "[FAIL] Part 3b negative control failed for unexpected reason:" >&2
  cat "$WORK_DIR/v2_neg_1_2.log" >&2
  exit 1
fi
# Additional Part 3b negative control: importing a single @SLUICE_1.4 symbol (gate.try_acquire) MUST be caught
sed 's/V2_CHECK(gref\.release_raw(lease\.detach())\.has_value());/auto try_r = gate.try_acquire(LaneClass::fast, 16); (void)try_r; V2_CHECK(gref.release_raw(lease.detach()).has_value());/' \
  "$WORK_DIR/consumer_cxx_v2_1_0_only.cc" > "$WORK_DIR/consumer_cxx_v2_neg_1_4.cc"
"$CXX_BIN" -std=c++17 -fno-exceptions -fno-rtti -Wall -Wextra -Wpedantic -Werror -O2 \
  -I"$REPO_ROOT/include" -c "$WORK_DIR/consumer_cxx_v2_neg_1_4.cc" \
  -o "$WORK_DIR/consumer_cxx_v2_neg_1_4.o"
"$CXX_BIN" "$WORK_DIR/consumer_cxx_v2_neg_1_4.o" \
  -L"$RUN_LIB_DIR" -Wl,--no-as-needed "$TARGET_REAL" -o "$WORK_DIR/consumer_cxx_v2_neg_1_4"
if verify_cxx_legacy_1_0_only "$WORK_DIR/consumer_cxx_v2_neg_1_4" > "$WORK_DIR/v2_neg_1_4.log" 2>&1; then
  echo "[FAIL] Part 3b negative control (importing @SLUICE_1.4) unexpectedly passed!" >&2
  exit 1
fi
if ! grep -q 'slc_gate_try_acquire@SLUICE_1\.4' "$WORK_DIR/v2_neg_1_4.log"; then
  echo "[FAIL] Part 3b 1.4 negative control failed for unexpected reason:" >&2
  cat "$WORK_DIR/v2_neg_1_4.log" >&2
  exit 1
fi
# Wave C Part 3b negative control: importing a single @SLUICE_1.5 C symbol MUST be caught
sed 's/V2_CHECK(gref\.release_raw(lease\.detach())\.has_value());/volatile uint32_t ctx_f = slc_thread_context_flags(); (void)ctx_f; V2_CHECK(gref.release_raw(lease.detach()).has_value());/' \
  "$WORK_DIR/consumer_cxx_v2_1_0_only.cc" > "$WORK_DIR/consumer_cxx_v2_neg_1_5.cc"
"$CXX_BIN" -std=c++17 -fno-exceptions -fno-rtti -Wall -Wextra -Wpedantic -Werror -O2 \
  -I"$REPO_ROOT/include" -c "$WORK_DIR/consumer_cxx_v2_neg_1_5.cc" \
  -o "$WORK_DIR/consumer_cxx_v2_neg_1_5.o"
"$CXX_BIN" "$WORK_DIR/consumer_cxx_v2_neg_1_5.o" \
  -L"$RUN_LIB_DIR" -Wl,--no-as-needed "$TARGET_REAL" -o "$WORK_DIR/consumer_cxx_v2_neg_1_5"
if verify_cxx_legacy_1_0_only "$WORK_DIR/consumer_cxx_v2_neg_1_5" > "$WORK_DIR/v2_neg_1_5.log" 2>&1; then
  echo "[FAIL] Part 3b negative control (importing @SLUICE_1.5) unexpectedly passed!" >&2
  exit 1
fi
if ! grep -q 'slc_thread_context_flags@SLUICE_1\.5' "$WORK_DIR/v2_neg_1_5.log"; then
  echo "[FAIL] Part 3b 1.5 negative control failed for unexpected reason:" >&2
  cat "$WORK_DIR/v2_neg_1_5.log" >&2
  exit 1
fi
# Wave 2 Part 3b negative control: importing a single @SLUICE_1.6 C symbol MUST be caught
sed 's/V2_CHECK(gref\.release_raw(lease\.detach())\.has_value());/uint32_t tm = 0u; (void)slc_engine_get_trace_mask(eng.native_handle(), \&tm); V2_CHECK(gref.release_raw(lease.detach()).has_value());/' \
  "$WORK_DIR/consumer_cxx_v2_1_0_only.cc" > "$WORK_DIR/consumer_cxx_v2_neg_1_6.cc"
"$CXX_BIN" -std=c++17 -fno-exceptions -fno-rtti -Wall -Wextra -Wpedantic -Werror -O2 \
  -I"$REPO_ROOT/include" -c "$WORK_DIR/consumer_cxx_v2_neg_1_6.cc" \
  -o "$WORK_DIR/consumer_cxx_v2_neg_1_6.o"
"$CXX_BIN" "$WORK_DIR/consumer_cxx_v2_neg_1_6.o" \
  -L"$RUN_LIB_DIR" -Wl,--no-as-needed "$TARGET_REAL" -o "$WORK_DIR/consumer_cxx_v2_neg_1_6"
if verify_cxx_legacy_1_0_only "$WORK_DIR/consumer_cxx_v2_neg_1_6" > "$WORK_DIR/v2_neg_1_6.log" 2>&1; then
  echo "[FAIL] Part 3b negative control (importing @SLUICE_1.6) unexpectedly passed!" >&2
  exit 1
fi
if ! grep -q 'slc_engine_get_trace_mask@SLUICE_1\.6' "$WORK_DIR/v2_neg_1_6.log"; then
  echo "[FAIL] Part 3b 1.6 negative control failed for unexpected reason:" >&2
  cat "$WORK_DIR/v2_neg_1_6.log" >&2
  exit 1
fi

# Wave D Part 3b + M10 + R2-M3: default coro::sync_wait (all 4 Task/ThrowingTask x no-disp/with-disp
# overloads) MUST have ZERO @SLUICE_1.5 symbol-version creep even at -O0 -fno-inline (R3-M8/D-M13),
# while each of the 8 individual (Task/ThrowingTask x no-disp/with-disp x sync_wait_checked/macro)
# negative-control binaries MUST independently import UND slc_thread_context_flags@SLUICE_1.5.
# Always capture readelf output and anchor version tokens to whitespace or end-of-line.
check_dynsym_no_v15() {
  local bin="$1"
  local label="$2"
  local out_file="$3"
  if ! readelf -W --dyn-syms "$bin" > "$out_file" 2>&1; then
    echo "[FAIL] readelf failed on $label ($bin)!" >&2
    cat "$out_file" >&2
    exit 1
  fi
  if ! grep -Eq 'UND[[:space:]]+slc_engine_create@SLUICE_1\.0([[:space:]]|$)' "$out_file"; then
    echo "[FAIL] $label dynsym missing expected UND slc_engine_create@SLUICE_1.0!" >&2
    cat "$out_file" >&2
    exit 1
  fi
  if grep -Eq 'SLUICE_1\.5([[:space:]]|$)' "$out_file"; then
    echo "[FAIL] $label at -O0 -fno-inline unexpectedly imported @SLUICE_1.5!" >&2
    grep 'SLUICE_' "$out_file" >&2 || true
    exit 1
  fi
}

check_dynsym_has_v15_ctx() {
  local bin="$1"
  local label="$2"
  local out_file="$3"
  if ! readelf -W --dyn-syms "$bin" > "$out_file" 2>&1; then
    echo "[FAIL] readelf failed on $label ($bin)!" >&2
    cat "$out_file" >&2
    exit 1
  fi
  if ! grep -Eq 'UND[[:space:]]+slc_thread_context_flags@SLUICE_1\.5([[:space:]]|$)' "$out_file"; then
    echo "[FAIL] $label did not import UND slc_thread_context_flags@SLUICE_1.5!" >&2
    grep 'SLUICE_' "$out_file" >&2 || true
    exit 1
  fi
}

cat > "$WORK_DIR/probe_coro_sync_wait_1_0.cc" <<'EOF'
#include <sluice/cxx/coro.hpp>
static sluice::cxx::coro::StatusTask trivial_task() { co_return sluice::cxx::Status::ok(); }
int main() {
    auto eng_r = sluice::cxx::Engine::create({1u});
    if (!eng_r) return 1;
    sluice::cxx::coro::CoroCqDispatcher disp;
    if (!disp.init()) return 2;
    auto st1 = sluice::cxx::coro::sync_wait(*eng_r, trivial_task());
    auto st2 = sluice::cxx::coro::sync_wait(*eng_r, trivial_task(), disp);
    (void)disp.shutdown();
    return (st1.has_value() && st2.has_value()) ? 0 : 3;
}
EOF
"$CXX_BIN" -std=c++20 -fno-exceptions -fno-rtti -Wall -Wextra -Wpedantic -Werror -O0 -fno-inline \
  -I"$REPO_ROOT/include" "$WORK_DIR/probe_coro_sync_wait_1_0.cc" \
  -L"$RUN_LIB_DIR" -Wl,--no-as-needed "$TARGET_REAL" -pthread -o "$WORK_DIR/probe_coro_sync_wait_1_0"
check_dynsym_no_v15 "$WORK_DIR/probe_coro_sync_wait_1_0" "coro::sync_wait(Task, no-disp/with-disp)" \
  "$WORK_DIR/probe_coro_sync_wait_1_0.dynsym"

cat > "$WORK_DIR/probe_coro_throwing_sync_wait_1_0.cc" <<'EOF'
#include <sluice/cxx/coro_exceptions.hpp>
static sluice::cxx::coro::ThrowingTask<int> trivial_throwing() { co_return 7; }
int main() {
    auto eng_r = sluice::cxx::Engine::create({1u});
    if (!eng_r) return 1;
    sluice::cxx::coro::CoroCqDispatcher disp;
    if (!disp.init()) return 2;
    const int r1 = sluice::cxx::coro::sync_wait(*eng_r, trivial_throwing());
    const int r2 = sluice::cxx::coro::sync_wait(*eng_r, trivial_throwing(), disp);
    (void)disp.shutdown();
    return (r1 == 7 && r2 == 7) ? 0 : 3;
}
EOF
"$CXX_BIN" -std=c++20 -Wall -Wextra -Wpedantic -Werror -O0 -fno-inline \
  -I"$REPO_ROOT/include" "$WORK_DIR/probe_coro_throwing_sync_wait_1_0.cc" \
  -L"$RUN_LIB_DIR" -Wl,--no-as-needed "$TARGET_REAL" -pthread -o "$WORK_DIR/probe_coro_throwing_sync_wait_1_0"
check_dynsym_no_v15 "$WORK_DIR/probe_coro_throwing_sync_wait_1_0" "coro::sync_wait(ThrowingTask, no-disp/with-disp)" \
  "$WORK_DIR/probe_coro_throwing_sync_wait_1_0.dynsym"

# R2-M3: 8 independent per-overload negative-control binaries (Task/ThrowingTask x no-disp/with-disp x
# sync_wait_checked / SLUICE_CXX_SYNC_WAIT_USE_V15_CONTEXT=1) so no overload can mask another!
cat > "$WORK_DIR/probe_task_nodisp_base.cc" <<'EOF'
#include <sluice/cxx/coro.hpp>
static sluice::cxx::coro::StatusTask trivial_task() { co_return sluice::cxx::Status::ok(); }
int main() {
    auto eng_r = sluice::cxx::Engine::create({1u});
    if (!eng_r) return 1;
    auto st = sluice::cxx::coro::SYNC_WAIT_CALL(*eng_r, trivial_task());
    return st.has_value() ? 0 : 2;
}
EOF
cat > "$WORK_DIR/probe_task_disp_base.cc" <<'EOF'
#include <sluice/cxx/coro.hpp>
static sluice::cxx::coro::StatusTask trivial_task() { co_return sluice::cxx::Status::ok(); }
int main() {
    auto eng_r = sluice::cxx::Engine::create({1u});
    if (!eng_r) return 1;
    sluice::cxx::coro::CoroCqDispatcher disp;
    if (!disp.init()) return 2;
    auto st = sluice::cxx::coro::SYNC_WAIT_CALL(*eng_r, trivial_task(), disp);
    (void)disp.shutdown();
    return st.has_value() ? 0 : 3;
}
EOF
cat > "$WORK_DIR/probe_throwing_nodisp_base.cc" <<'EOF'
#include <sluice/cxx/coro_exceptions.hpp>
static sluice::cxx::coro::ThrowingTask<int> trivial_throwing() { co_return 7; }
int main() {
    auto eng_r = sluice::cxx::Engine::create({1u});
    if (!eng_r) return 1;
    const int r = sluice::cxx::coro::SYNC_WAIT_CALL(*eng_r, trivial_throwing());
    return (r == 7) ? 0 : 2;
}
EOF
cat > "$WORK_DIR/probe_throwing_disp_base.cc" <<'EOF'
#include <sluice/cxx/coro_exceptions.hpp>
static sluice::cxx::coro::ThrowingTask<int> trivial_throwing() { co_return 7; }
int main() {
    auto eng_r = sluice::cxx::Engine::create({1u});
    if (!eng_r) return 1;
    sluice::cxx::coro::CoroCqDispatcher disp;
    if (!disp.init()) return 2;
    const int r = sluice::cxx::coro::SYNC_WAIT_CALL(*eng_r, trivial_throwing(), disp);
    (void)disp.shutdown();
    return (r == 7) ? 0 : 3;
}
EOF

# 1-4: sync_wait_checked per overload (4 independent binaries)
for spec in \
  "task_nodisp:probe_task_nodisp_base.cc:-fno-exceptions -fno-rtti" \
  "task_disp:probe_task_disp_base.cc:-fno-exceptions -fno-rtti" \
  "throwing_nodisp:probe_throwing_nodisp_base.cc:" \
  "throwing_disp:probe_throwing_disp_base.cc:"; do
  IFS=':' read -r tag src extra_flags <<< "$spec"
  # shellcheck disable=SC2086
  "$CXX_BIN" -std=c++20 $extra_flags -DSYNC_WAIT_CALL=sync_wait_checked \
    -Wall -Wextra -Wpedantic -Werror -O0 -fno-inline \
    -I"$REPO_ROOT/include" "$WORK_DIR/$src" \
    -L"$RUN_LIB_DIR" -Wl,--no-as-needed "$TARGET_REAL" -pthread \
    -o "$WORK_DIR/probe_${tag}_checked"
  check_dynsym_has_v15_ctx "$WORK_DIR/probe_${tag}_checked" \
    "coro::sync_wait_checked(${tag})" "$WORK_DIR/probe_${tag}_checked.dynsym"
done

# 5-8: SLUICE_CXX_SYNC_WAIT_USE_V15_CONTEXT=1 per overload (4 independent binaries)
for spec in \
  "task_nodisp:probe_task_nodisp_base.cc:-fno-exceptions -fno-rtti" \
  "task_disp:probe_task_disp_base.cc:-fno-exceptions -fno-rtti" \
  "throwing_nodisp:probe_throwing_nodisp_base.cc:" \
  "throwing_disp:probe_throwing_disp_base.cc:"; do
  IFS=':' read -r tag src extra_flags <<< "$spec"
  # shellcheck disable=SC2086
  "$CXX_BIN" -std=c++20 $extra_flags -DSYNC_WAIT_CALL=sync_wait -DSLUICE_CXX_SYNC_WAIT_USE_V15_CONTEXT=1 \
    -Wall -Wextra -Wpedantic -Werror -O0 -fno-inline \
    -I"$REPO_ROOT/include" "$WORK_DIR/$src" \
    -L"$RUN_LIB_DIR" -Wl,--no-as-needed "$TARGET_REAL" -pthread \
    -o "$WORK_DIR/probe_${tag}_v15_macro"
  check_dynsym_has_v15_ctx "$WORK_DIR/probe_${tag}_v15_macro" \
    "SLUICE_CXX_SYNC_WAIT_USE_V15_CONTEXT=1 (${tag})" "$WORK_DIR/probe_${tag}_v15_macro.dynsym"
done

echo "Part 3b (<sluice/cxx.hpp> 1.0-only zero symbol-version creep) verified across C++17/20 & -O0/-O2: no-exception TU exact 38/38 @SLUICE_1.0, exception TU non-empty @SLUICE_1.0 subset, 2 default coro::sync_wait + 8 isolated per-overload sync_wait_checked/v15-macro binaries verified at -O0 -fno-inline (negative controls caught @SLUICE_1.2, @SLUICE_1.4 & @SLUICE_1.5)"

# ==============================================================================
# Part 4: Frozen v0.2.0 header probe (tests/abi/v1_2/sluice/sluice_c.h)
#         Verifies all 3 SLUICE_1.2 exports (slc_gate_shrink_lease,
#         slc_lane_run_sync_prio, slc_lane_run_async_prio) against stub-linked
#         C99 consumer with LD_BIND_NOW=1 on target libsluice.so.1.
# ==============================================================================
INCLUDE_1_2_DIR="$REPO_ROOT/tests/abi/v1_2"
if [[ ! -f "$INCLUDE_1_2_DIR/sluice/sluice_c.h" ]]; then
  echo "[FAIL] Frozen 1.2 header not found: $INCLUDE_1_2_DIR/sluice/sluice_c.h" >&2
  exit 1
fi
EXPECTED_FROZEN_1_2_SHA="3e706d37110bb7e5f7b81f7b127030678e45e92e6edee91e0d7fa7683cbf4b64"
FROZEN_1_2_SHA="$(sha256sum "$INCLUDE_1_2_DIR/sluice/sluice_c.h" | awk '{print $1}')"
if [[ "$FROZEN_1_2_SHA" != "$EXPECTED_FROZEN_1_2_SHA" ]]; then
  echo "[FAIL] Frozen 1.2 header SHA-256 mismatch: expected $EXPECTED_FROZEN_1_2_SHA, got $FROZEN_1_2_SHA" >&2
  exit 1
fi
echo "Frozen 1.2 header verified: $INCLUDE_1_2_DIR/sluice/sluice_c.h (sha256=$FROZEN_1_2_SHA)"

STUB_1_2_DIR="$WORK_DIR/stub_1_2"
mkdir -p "$STUB_1_2_DIR"
cat > "$STUB_1_2_DIR/sluice_1_2.lds" <<'EOF'
SLUICE_1.0 {
  global:
    slc_abi_version;
    slc_committer_create;
    slc_committer_destroy;
    slc_committer_submit;
    slc_committer_wait_all;
    slc_engine_create;
    slc_engine_destroy;
    slc_engine_in_worker_thread;
    slc_engine_options_init;
    slc_engine_post;
    slc_engine_request_close;
    slc_engine_track_op_begin;
    slc_engine_track_op_clone;
    slc_engine_track_op_end;
    slc_engine_worker_count;
    slc_err_str;
    slc_gate_acquire_async;
    slc_gate_acquire_sync;
    slc_gate_create;
    slc_gate_destroy;
    slc_gate_release;
    slc_group_create;
    slc_group_destroy;
    slc_group_min_error;
    slc_group_report_error;
    slc_group_request_cancel;
    slc_group_seal;
    slc_group_submit;
    slc_group_wait_sync;
    slc_lane_create;
    slc_lane_destroy;
    slc_lane_ops_init;
    slc_lane_run_async;
    slc_lane_run_sync;
    slc_op_cancel;
    slc_slot_borrow;
    slc_slot_unborrow;
    slc_slot_workspace_ops_init;
  local:
    *;
};

SLUICE_1.1 {
  global:
    slc_committer_get_stats;
    slc_engine_get_stats;
    slc_gate_get_stats;
    slc_group_get_stats;
    slc_lane_get_stats;
} SLUICE_1.0;

SLUICE_1.2 {
  global:
    slc_gate_shrink_lease;
    slc_lane_run_async_prio;
    slc_lane_run_sync_prio;
} SLUICE_1.1;
EOF
awk '
  /slc_[a-z0-9_]+;/ {
    sym = $1
    sub(/;/, "", sym)
    printf "void %s(void) {}\n", sym
  }
' "$STUB_1_2_DIR/sluice_1_2.lds" > "$STUB_1_2_DIR/stub_1_2.c"

"$CC_BIN" -shared -fPIC -w -Wl,-soname,libsluice.so.1 \
  -Wl,--version-script="$STUB_1_2_DIR/sluice_1_2.lds" \
  "$STUB_1_2_DIR/stub_1_2.c" -o "$STUB_1_2_DIR/libsluice.so.1"
ln -sf "libsluice.so.1" "$STUB_1_2_DIR/libsluice.so"

cat > "$WORK_DIR/consumer_1_2.c" <<'EOF'
#include <sluice/sluice_c.h>
#include <stdio.h>
#include <stdlib.h>
#include <string.h>

#define CHECK12(cond) do { if (!(cond)) { fprintf(stderr, "1.2 CHECK FAILED %d: %s\n", __LINE__, #cond); abort(); } } while (0)

typedef struct prio_probe_ctx_s {
    int ran;
    int done;
} prio_probe_ctx_t;

static slc_err_t prio_leaf_fn(uint32_t permit_id, void* permit_ctx, void* leaf_ctx) {
    (void)permit_id;
    (void)permit_ctx;
    ((prio_probe_ctx_t*)leaf_ctx)->ran += 1;
    return SLC_OK;
}

static void prio_done_fn(void* user_ctx, slc_err_t op_ec, slc_err_t leaf_rc) {
    (void)op_ec;
    (void)leaf_rc;
    ((prio_probe_ctx_t*)user_ctx)->done += 1;
}

int main(void) {
    uint32_t ver = slc_abi_version();
    CHECK12(SLC_ABI_MAJOR(ver) == 1u && ver >= SLC_ABI_VERSION_1_2);

    slc_engine_options_t opts;
    CHECK12(slc_engine_options_init(&opts, sizeof(opts)) == SLC_OK);
    opts.compute_threads = 1u;
    slc_engine_t eng = NULL;
    CHECK12(slc_engine_create(&opts, &eng) == SLC_OK);

    slc_gate_t gate = NULL;
    CHECK12(slc_gate_create(eng, 1024, 256, true, &gate) == SLC_OK);
    slc_lease_token_t lease = 0;
    CHECK12(slc_gate_acquire_sync(gate, NULL, 0u, SLC_LANE_FAST, 512, &lease) == SLC_OK);
    CHECK12(lease != 0u);
    CHECK12(slc_gate_shrink_lease(gate, lease, 128) == SLC_OK);
    slc_gate_stats_t gs;
    memset(&gs, 0, sizeof(gs));
    gs.struct_size = sizeof(gs);
    gs.abi_version = SLC_STATS_ABI_VERSION;
    CHECK12(slc_gate_get_stats(gate, &gs) == SLC_OK);
    CHECK12(gs.used_bytes == 128 && gs.active_leases == 1u);
    CHECK12(slc_gate_shrink_lease(gate, lease, 0) == SLC_OK);
    CHECK12(slc_gate_release(gate, lease) == SLC_OK);

    slc_lane_ops_t lops;
    CHECK12(slc_lane_ops_init(&lops, sizeof(lops)) == SLC_OK);
    slc_lane_t lane = NULL;
    CHECK12(slc_lane_create(eng, 2u, 1u, &lops, &lane) == SLC_OK);

    prio_probe_ctx_t pctx = {0, 0};
    slc_err_t leaf_rc = SLC_ERR_INTERNAL;
    CHECK12(slc_lane_run_sync_prio(
        lane, NULL, 0u, SLC_LANE_FAST, 10u, prio_leaf_fn, &pctx, &leaf_rc) == SLC_OK);
    CHECK12(leaf_rc == SLC_OK && pctx.ran == 1);

    slc_op_storage_t op_st;
    memset(&op_st, 0, sizeof(op_st));
    slc_op_t op = NULL;
    leaf_rc = SLC_ERR_INTERNAL;
    slc_err_t arc = slc_lane_run_async_prio(
        lane, NULL, 1u, SLC_LANE_FAST, 5u, &op_st,
        prio_leaf_fn, &pctx, prio_done_fn, &pctx, &leaf_rc, &op);
    CHECK12(arc == SLC_OK && leaf_rc == SLC_OK && op == NULL && pctx.ran == 2);

    CHECK12(slc_lane_destroy(lane) == SLC_OK);
    CHECK12(slc_gate_destroy(gate) == SLC_OK);
    CHECK12(slc_engine_destroy(eng, 5000u) == SLC_OK);
    printf("frozen-v0.2.0-header 1.2 probe passed (3/3 SLUICE_1.2 symbols, abi=0x%08x)\n", ver);
    return 0;
}
EOF

"$CC_BIN" -std=c99 -Wall -Wextra -Wpedantic -Werror -O2 \
  -I"$INCLUDE_1_2_DIR" "$WORK_DIR/consumer_1_2.c" \
  -L"$STUB_1_2_DIR" -lsluice -o "$WORK_DIR/consumer_1_2"

# Part 4b (N5): TRUE frozen v0.2 (d3ae3b2) C++17 consumer built against frozen v0.2 headers
# and linked ONLY against the frozen v0.2 (SLUICE_1.0/1.1/1.2) stub DSO, then stub is deleted
# and binary is run drop-in against target libsluice.so.1 with LD_BIND_NOW=1.
FROZEN_V02_COMMIT="d3ae3b2"
FROZEN_V02_INC="$WORK_DIR/frozen_v02_inc"
mkdir -p "$FROZEN_V02_INC/sluice"
git -C "$REPO_ROOT" show "${FROZEN_V02_COMMIT}:include/sluice/sluice_c.h" > "$FROZEN_V02_INC/sluice/sluice_c.h"
git -C "$REPO_ROOT" show "${FROZEN_V02_COMMIT}:include/sluice/sluice.hpp" > "$FROZEN_V02_INC/sluice/sluice.hpp"
"$CXX_BIN" -std=c++17 -Wall -Wextra -Wpedantic -Werror -O2 \
  -I"$FROZEN_V02_INC" "$WORK_DIR/consumer_cxx_legacy_names.cc" \
  -L"$STUB_1_2_DIR" -Wl,--no-as-needed -lsluice -o "$WORK_DIR/consumer_frozen_v02_cxx17"

cleanup_dir "$STUB_1_2_DIR"

verify_cxx_legacy_1_0_only "$WORK_DIR/consumer_frozen_v02_cxx17"
env -u LD_PRELOAD LD_BIND_NOW=1 LD_LIBRARY_PATH="$RUN_LIB_DIR" "$WORK_DIR/consumer_frozen_v02_cxx17"
echo "Frozen v0.2 (${FROZEN_V02_COMMIT}) C++17 consumer drop-in binary compatibility verified (stub-linked @SLUICE_1.0, LD_BIND_NOW=1 on target DSO)"

SYMS_1_2_OUT="$(readelf --dyn-syms -W "$WORK_DIR/consumer_1_2")"
for sym12 in slc_gate_shrink_lease slc_lane_run_sync_prio slc_lane_run_async_prio; do
  if ! grep -q "${sym12}@SLUICE_1\.2" <<<"$SYMS_1_2_OUT"; then
    echo "[FAIL] consumer_1_2 missing ${sym12}@SLUICE_1.2 import" >&2
    exit 1
  fi
done
VER_1_2_OUT="$(readelf -W --version-info "$WORK_DIR/consumer_1_2")"
for vreq in SLUICE_1.0 SLUICE_1.1 SLUICE_1.2; do
  if ! grep -q "Name: ${vreq}" <<<"$VER_1_2_OUT"; then
    echo "[FAIL] ${vreq} version requirement missing from consumer_1_2" >&2
    exit 1
  fi
done
if grep -q 'SLUICE_1\.3' <<<"$VER_1_2_OUT"; then
  echo "[FAIL] Forbidden SLUICE_1.3 version requirement found in consumer_1_2" >&2
  exit 1
fi
if grep -q 'SLUICE_1\.4' <<<"$VER_1_2_OUT"; then
  echo "[FAIL] Forbidden SLUICE_1.4 version requirement found in consumer_1_2" >&2
  exit 1
fi
if grep -q 'SLUICE_1\.5' <<<"$VER_1_2_OUT"; then
  echo "[FAIL] Forbidden SLUICE_1.5 version requirement found in consumer_1_2" >&2
  exit 1
fi
if grep -q 'SLUICE_1\.6' <<<"$VER_1_2_OUT"; then
  echo "[FAIL] Forbidden SLUICE_1.6 version requirement found in consumer_1_2" >&2
  exit 1
fi
if grep -q 'SLUICE_1\.7' <<<"$VER_1_2_OUT"; then
  echo "[FAIL] Forbidden SLUICE_1.7 version requirement found in consumer_1_2" >&2
  exit 1
fi
env -u LD_PRELOAD LD_BIND_NOW=1 LD_LIBRARY_PATH="$RUN_LIB_DIR" "$WORK_DIR/consumer_1_2"
echo "Frozen v0.2.0 header SLUICE_1.2 -> SLUICE_1.6 compatibility probe passed (3/3 SLUICE_1.2 exports verified, ZERO SLUICE_1.3/1.4/1.5/1.6, LD_BIND_NOW=1)"

# ==============================================================================
# Part 5: Frozen v0.3.0 (SLUICE_1.3) 56B slc_gate_options_t header probe
#         (tests/abi/v1_3/sluice/sluice_c.h -> SLUICE_1.4 DSO, ZERO SLUICE_1.4 refs)
# ==============================================================================
INCLUDE_1_3_DIR="$REPO_ROOT/tests/abi/v1_3"
if [[ ! -f "$INCLUDE_1_3_DIR/sluice/sluice_c.h" ]]; then
  echo "[FAIL] Frozen 1.3 header not found: $INCLUDE_1_3_DIR/sluice/sluice_c.h" >&2
  exit 1
fi
EXPECTED_FROZEN_1_3_SHA="0e71ef2fed11112ea10617dfd710b3bef9d235c5185cf61eb199a939edf09e58"
FROZEN_1_3_SHA="$(sha256sum "$INCLUDE_1_3_DIR/sluice/sluice_c.h" | awk '{print $1}')"
if [[ "$FROZEN_1_3_SHA" != "$EXPECTED_FROZEN_1_3_SHA" ]]; then
  echo "[FAIL] Frozen 1.3 header SHA-256 mismatch: expected $EXPECTED_FROZEN_1_3_SHA, got $FROZEN_1_3_SHA" >&2
  exit 1
fi
echo "Frozen 1.3 header verified: $INCLUDE_1_3_DIR/sluice/sluice_c.h (sha256=$FROZEN_1_3_SHA)"

STUB_1_3_DIR="$WORK_DIR/stub_1_3"
mkdir -p "$STUB_1_3_DIR"
awk '
  /^SLUICE_1\.4 \{/ { exit }
  { print }
' "$REPO_ROOT/cmake/sluice.lds" > "$STUB_1_3_DIR/sluice_1_3.lds"
awk '
  /slc_[a-z0-9_]+;/ {
    sym = $1
    sub(/;/, "", sym)
    printf "void %s(void) {}\n", sym
  }
' "$STUB_1_3_DIR/sluice_1_3.lds" > "$STUB_1_3_DIR/stub_1_3.c"

"$CC_BIN" -shared -fPIC -w -Wl,-soname,libsluice.so.1 \
  -Wl,--version-script="$STUB_1_3_DIR/sluice_1_3.lds" \
  "$STUB_1_3_DIR/stub_1_3.c" -o "$STUB_1_3_DIR/libsluice.so.1"
ln -sf "libsluice.so.1" "$STUB_1_3_DIR/libsluice.so"

cat > "$WORK_DIR/consumer_1_3.c" <<'EOF'
#include <sluice/sluice_c.h>
#include <stdio.h>
#include <stdlib.h>
#include <string.h>

#define CHECK13(cond) do { if (!(cond)) { fprintf(stderr, "1.3 CHECK FAILED %d: %s\n", __LINE__, #cond); abort(); } } while (0)
typedef char pin_v13_gate_opts_56b[(sizeof(slc_gate_options_t) == 56u) ? 1 : -1];

static slc_err_t leaf13(uint32_t id, void* pctx, void* lctx) {
    (void)id; (void)pctx; (void)lctx; return SLC_OK;
}
static slc_err_t sink13(uint32_t ord, void* art, void* ctx) {
    (void)ord; (void)art; (void)ctx; return SLC_OK;
}

int main(void) {
    uint32_t ver = slc_abi_version();
    CHECK13(SLC_ABI_MAJOR(ver) == 1u && ver >= SLC_ABI_VERSION_1_3);

    slc_engine_options_t eopts;
    CHECK13(slc_engine_options_init(&eopts, sizeof(eopts)) == SLC_OK);
    eopts.compute_threads = 1u;
    slc_engine_t eng = NULL;
    CHECK13(slc_engine_create(&eopts, &eng) == SLC_OK);

    slc_cq_options_t cq_opts;
    CHECK13(slc_cq_options_init(&cq_opts, sizeof(cq_opts)) == SLC_OK);
    slc_cq_t cq = NULL;
    CHECK13(slc_cq_create(&cq_opts, &cq) == SLC_OK);
    slc_cq_node_t unode;
    CHECK13(slc_cq_node_init(&unode, sizeof(unode)) == SLC_OK);
    CHECK13(slc_cq_post(cq, &unode, NULL, 1u, SLC_OK) == SLC_OK);
    slc_cq_event_t ev;
    uint32_t fl = 0u;
    CHECK13(slc_cq_drain(cq, &ev, 1u, &fl) == 1u);

    slc_gate_options_t gopts;
    CHECK13(slc_gate_options_init(&gopts, sizeof(gopts)) == SLC_OK);
    CHECK13(gopts.struct_size == 56u && gopts.abi_version == SLC_ABI_VERSION_1_3);
    gopts.total_bytes = 1024;
    gopts.flags = SLC_FLAG_LATENCY_HIST;
    slc_gate_t gate = NULL;
    CHECK13(slc_gate_create_ex(eng, &gopts, &gate) == SLC_OK);

    slc_op_attrs_t attrs;
    CHECK13(slc_op_attrs_init(&attrs, sizeof(attrs)) == SLC_OK);
    attrs.cq_or_null = cq;
    slc_op_storage_t gstor;
    slc_lease_token_t lease = 0u;
    slc_op_t op = NULL;
    CHECK13(slc_gate_acquire_async_ex(gate, NULL, 0u, SLC_LANE_FAST, 64, &attrs, &gstor, NULL, NULL, &lease, &op) == SLC_OK);
    CHECK13(slc_gate_release(gate, lease) == SLC_OK);
    slc_latency_hist_t ghist;
    memset(&ghist, 0, sizeof(ghist));
    ghist.struct_size = sizeof(ghist);
    ghist.abi_version = SLC_LATENCY_HIST_ABI_VERSION;
    CHECK13(slc_gate_get_latency(gate, &ghist) == SLC_OK);

    slc_lane_options_t lopts;
    CHECK13(slc_lane_options_init(&lopts, sizeof(lopts)) == SLC_OK);
    lopts.capacity_k = 1u;
    lopts.flags = SLC_FLAG_LATENCY_HIST;
    slc_lane_t lane = NULL;
    CHECK13(slc_lane_create_ex(eng, &lopts, &lane) == SLC_OK);
    slc_err_t lrc = SLC_ERR_INTERNAL;
    CHECK13(slc_lane_run_async_ex(lane, NULL, 0u, SLC_LANE_FAST, &attrs, &gstor, leaf13, NULL, NULL, NULL, &lrc, &op) == SLC_OK);
    CHECK13(slc_lane_get_latency(lane, &ghist, NULL) == SLC_OK);

    slc_group_t grp = NULL;
    CHECK13(slc_group_create(eng, SLC_LANE_FAST, 0u, &grp) == SLC_OK);
    CHECK13(slc_group_notify_on_drained(grp, cq, &unode, NULL, 2u) == SLC_OK);
    CHECK13(slc_group_seal(grp) == SLC_OK);
    CHECK13(slc_cq_drain(cq, &ev, 1u, &fl) == 1u);

    slc_committer_t comm = NULL;
    CHECK13(slc_committer_create(eng, 1u, 1u, sink13, NULL, NULL, &comm) == SLC_OK);
    CHECK13(slc_committer_notify_on_done(comm, cq, &unode, NULL, 3u) == SLC_OK);
    CHECK13(slc_committer_submit(comm, 0u, NULL) == SLC_OK);
    CHECK13(slc_committer_wait_all(comm, NULL, NULL) == SLC_OK);
    while (slc_cq_drain(cq, &ev, 1u, &fl) == 0u) {}

    CHECK13(slc_cq_close(cq) == SLC_OK);
    CHECK13(slc_cq_destroy(cq) == SLC_OK);
    CHECK13(slc_committer_destroy(comm) == SLC_OK);
    CHECK13(slc_group_destroy(grp) == SLC_OK);
    CHECK13(slc_lane_destroy(lane) == SLC_OK);
    CHECK13(slc_gate_destroy(gate) == SLC_OK);
    CHECK13(slc_engine_destroy(eng, 5000u) == SLC_OK);
    printf("frozen-v0.3.0-header 1.3 probe passed (18/18 SLUICE_1.3 symbols, sizeof(gate_opts)=56, abi=0x%08x)\n", ver);
    return 0;
}
EOF

"$CC_BIN" -std=c99 -Wall -Wextra -Wpedantic -Werror -O2 \
  -I"$INCLUDE_1_3_DIR" "$WORK_DIR/consumer_1_3.c" \
  -L"$STUB_1_3_DIR" -lsluice -o "$WORK_DIR/consumer_1_3"
cleanup_dir "$STUB_1_3_DIR"

SYMS_1_3_OUT="$(readelf --dyn-syms -W "$WORK_DIR/consumer_1_3")"
ACTUAL_1_3_SYMS="$WORK_DIR/actual_1_3_syms.txt"
EXPECTED_1_3_SYMS="$WORK_DIR/expected_1_3_syms.txt"
printf '%s\n' "$SYMS_1_3_OUT" | awk '
  $7 == "UND" {
    for (i = 1; i <= NF; ++i) {
      if ($i ~ /^slc_[a-z0-9_]+@SLUICE_1\.3$/) {
        print $i
      }
    }
  }
' | sort -u > "$ACTUAL_1_3_SYMS"
cat > "$EXPECTED_1_3_SYMS" <<'EOF'
slc_committer_notify_on_done@SLUICE_1.3
slc_cq_close@SLUICE_1.3
slc_cq_create@SLUICE_1.3
slc_cq_destroy@SLUICE_1.3
slc_cq_drain@SLUICE_1.3
slc_cq_node_init@SLUICE_1.3
slc_cq_options_init@SLUICE_1.3
slc_cq_post@SLUICE_1.3
slc_gate_acquire_async_ex@SLUICE_1.3
slc_gate_create_ex@SLUICE_1.3
slc_gate_get_latency@SLUICE_1.3
slc_gate_options_init@SLUICE_1.3
slc_group_notify_on_drained@SLUICE_1.3
slc_lane_create_ex@SLUICE_1.3
slc_lane_get_latency@SLUICE_1.3
slc_lane_options_init@SLUICE_1.3
slc_lane_run_async_ex@SLUICE_1.3
slc_op_attrs_init@SLUICE_1.3
EOF
if ! diff -u "$EXPECTED_1_3_SYMS" "$ACTUAL_1_3_SYMS"; then
  echo "[FAIL] consumer_1_3 UND @SLUICE_1.3 symbol set mismatch against exact 18-symbol list" >&2
  exit 1
fi
SLC_1_3_COUNT="$(wc -l < "$ACTUAL_1_3_SYMS" | tr -d ' ')"
if [[ "$SLC_1_3_COUNT" -ne 18 ]]; then
  echo "[FAIL] Expected exactly 18 UND @SLUICE_1.3 symbols in consumer_1_3, got $SLC_1_3_COUNT" >&2
  exit 1
fi
BAD_1_4_SYMS="$(printf '%s\n' "$SYMS_1_3_OUT" | awk '
  {
    for (i = 1; i <= NF; ++i) {
      if ($i ~ /^slc_[a-z0-9_]+@SLUICE_1\.4$/) {
        print $i
      }
    }
  }
')"
if [[ -n "$BAD_1_4_SYMS" ]]; then
  echo "[FAIL] Forbidden @SLUICE_1.4 symbol references in consumer_1_3:" >&2
  printf '%s\n' "$BAD_1_4_SYMS" >&2
  exit 1
fi

VER_1_3_OUT="$(readelf -W --version-info "$WORK_DIR/consumer_1_3")"
if ! grep -q 'Name: SLUICE_1\.3' <<<"$VER_1_3_OUT"; then
  echo "[FAIL] SLUICE_1.3 version requirement missing from consumer_1_3" >&2
  exit 1
fi
if grep -q 'SLUICE_1\.4' <<<"$VER_1_3_OUT"; then
  echo "[FAIL] Forbidden SLUICE_1.4 version requirement found in consumer_1_3" >&2
  exit 1
fi
if grep -q 'SLUICE_1\.5' <<<"$VER_1_3_OUT"; then
  echo "[FAIL] Forbidden SLUICE_1.5 version requirement found in consumer_1_3" >&2
  exit 1
fi
if grep -q 'SLUICE_1\.6' <<<"$VER_1_3_OUT"; then
  echo "[FAIL] Forbidden SLUICE_1.6 version requirement found in consumer_1_3" >&2
  exit 1
fi
if grep -q 'SLUICE_1\.7' <<<"$VER_1_3_OUT"; then
  echo "[FAIL] Forbidden SLUICE_1.7 version requirement found in consumer_1_3" >&2
  exit 1
fi
env -u LD_PRELOAD LD_BIND_NOW=1 LD_LIBRARY_PATH="$RUN_LIB_DIR" "$WORK_DIR/consumer_1_3"
echo "Frozen v0.3.0 header SLUICE_1.3 -> SLUICE_1.6 compatibility probe passed (${SLC_1_3_COUNT}/18 SLUICE_1.3 UND exports diff-verified, ZERO SLUICE_1.4/1.5/1.6, LD_BIND_NOW=1)"

# ==============================================================================
# Part 6: Frozen v0.4.0 (SLUICE_1.4) 71-symbol header probe
#         (tests/abi/v1_4/sluice/sluice_c.h -> SLUICE_1.5 DSO, ZERO SLUICE_1.5 refs,
#          deterministic 4-mod-8 32B & independent 36B/40B partial-prefix probes)
# ==============================================================================
INCLUDE_1_4_DIR="$REPO_ROOT/tests/abi/v1_4"
if [[ ! -f "$INCLUDE_1_4_DIR/sluice/sluice_c.h" ]]; then
  echo "[FAIL] Missing frozen v1.4 header snapshot: $INCLUDE_1_4_DIR/sluice/sluice_c.h" >&2
  exit 1
fi
V14_HDR_SHA="$(python3 -c 'import hashlib,sys; print(hashlib.sha256(open(sys.argv[1],"rb").read()).hexdigest())' "$INCLUDE_1_4_DIR/sluice/sluice_c.h")"
if [[ "$V14_HDR_SHA" != "c453aa173796b40db66da7c7e4a1bcc87e0982228ac2f3f6b814c491fde24eb0" ]]; then
  echo "[FAIL] Frozen v1.4 header SHA-256 mismatch: $V14_HDR_SHA" >&2
  exit 1
fi

STUB_1_4_DIR="$WORK_DIR/stub_1_4"
mkdir -p "$STUB_1_4_DIR"
python3 - "$STUB_1_4_DIR/stub_1_4.c" "$STUB_1_4_DIR/stub_1_4.lds" \
  "$WORK_DIR/expected_v14_71_exports.txt" "$WORK_DIR/expected_v14_71_names.txt" <<'PYEOF'
import sys

c_path, lds_path, exp_exports_path, exp_names_path = sys.argv[1:5]

# Frozen v0.4.0 (SLUICE_1.4) independent 71-symbol name@version manifest
# (never derived dynamically from current cmake/exports_whitelist.txt).
FROZEN_V14_SYMBOLS = [
    ("slc_abi_version", "SLUICE_1.0"),
    ("slc_committer_create", "SLUICE_1.0"),
    ("slc_committer_destroy", "SLUICE_1.0"),
    ("slc_committer_get_stats", "SLUICE_1.1"),
    ("slc_committer_notify_on_done", "SLUICE_1.3"),
    ("slc_committer_submit", "SLUICE_1.0"),
    ("slc_committer_wait_all", "SLUICE_1.0"),
    ("slc_cq_close", "SLUICE_1.3"),
    ("slc_cq_create", "SLUICE_1.3"),
    ("slc_cq_destroy", "SLUICE_1.3"),
    ("slc_cq_drain", "SLUICE_1.3"),
    ("slc_cq_node_init", "SLUICE_1.3"),
    ("slc_cq_options_init", "SLUICE_1.3"),
    ("slc_cq_post", "SLUICE_1.3"),
    ("slc_engine_create", "SLUICE_1.0"),
    ("slc_engine_destroy", "SLUICE_1.0"),
    ("slc_engine_get_stats", "SLUICE_1.1"),
    ("slc_engine_in_worker_thread", "SLUICE_1.0"),
    ("slc_engine_options_init", "SLUICE_1.0"),
    ("slc_engine_post", "SLUICE_1.0"),
    ("slc_engine_post_node", "SLUICE_1.4"),
    ("slc_engine_request_close", "SLUICE_1.0"),
    ("slc_engine_track_op_begin", "SLUICE_1.0"),
    ("slc_engine_track_op_clone", "SLUICE_1.0"),
    ("slc_engine_track_op_end", "SLUICE_1.0"),
    ("slc_engine_worker_count", "SLUICE_1.0"),
    ("slc_err_str", "SLUICE_1.0"),
    ("slc_gate_acquire_async", "SLUICE_1.0"),
    ("slc_gate_acquire_async_ex", "SLUICE_1.3"),
    ("slc_gate_acquire_sync", "SLUICE_1.0"),
    ("slc_gate_create", "SLUICE_1.0"),
    ("slc_gate_create_ex", "SLUICE_1.3"),
    ("slc_gate_destroy", "SLUICE_1.0"),
    ("slc_gate_get_latency", "SLUICE_1.3"),
    ("slc_gate_get_stats", "SLUICE_1.1"),
    ("slc_gate_options_init", "SLUICE_1.3"),
    ("slc_gate_release", "SLUICE_1.0"),
    ("slc_gate_shrink_lease", "SLUICE_1.2"),
    ("slc_gate_try_acquire", "SLUICE_1.4"),
    ("slc_group_create", "SLUICE_1.0"),
    ("slc_group_destroy", "SLUICE_1.0"),
    ("slc_group_get_stats", "SLUICE_1.1"),
    ("slc_group_min_error", "SLUICE_1.0"),
    ("slc_group_notify_on_drained", "SLUICE_1.3"),
    ("slc_group_report_error", "SLUICE_1.0"),
    ("slc_group_request_cancel", "SLUICE_1.0"),
    ("slc_group_seal", "SLUICE_1.0"),
    ("slc_group_submit", "SLUICE_1.0"),
    ("slc_group_submit_node", "SLUICE_1.4"),
    ("slc_group_wait_sync", "SLUICE_1.0"),
    ("slc_lane_acquire_permit_async", "SLUICE_1.4"),
    ("slc_lane_create", "SLUICE_1.0"),
    ("slc_lane_create_ex", "SLUICE_1.3"),
    ("slc_lane_destroy", "SLUICE_1.0"),
    ("slc_lane_get_latency", "SLUICE_1.3"),
    ("slc_lane_get_stats", "SLUICE_1.1"),
    ("slc_lane_ops_init", "SLUICE_1.0"),
    ("slc_lane_options_init", "SLUICE_1.3"),
    ("slc_lane_release_permit", "SLUICE_1.4"),
    ("slc_lane_run_async", "SLUICE_1.0"),
    ("slc_lane_run_async_ex", "SLUICE_1.3"),
    ("slc_lane_run_async_prio", "SLUICE_1.2"),
    ("slc_lane_run_sync", "SLUICE_1.0"),
    ("slc_lane_run_sync_prio", "SLUICE_1.2"),
    ("slc_lane_try_acquire_permit", "SLUICE_1.4"),
    ("slc_op_attrs_init", "SLUICE_1.3"),
    ("slc_op_cancel", "SLUICE_1.0"),
    ("slc_slot_borrow", "SLUICE_1.0"),
    ("slc_slot_unborrow", "SLUICE_1.0"),
    ("slc_slot_workspace_ops_init", "SLUICE_1.0"),
    ("slc_task_node_init", "SLUICE_1.4"),
]

groups = {v: [] for v in ("SLUICE_1.0", "SLUICE_1.1", "SLUICE_1.2", "SLUICE_1.3", "SLUICE_1.4")}
for sym, ver in FROZEN_V14_SYMBOLS:
    groups[ver].append(sym)
total = sum(len(v) for v in groups.values())
assert total == 71, f"Expected 71 frozen v1.4 symbols, got {total}"
with open(c_path, "w", encoding="utf-8") as fc:
    for ver in ("SLUICE_1.0", "SLUICE_1.1", "SLUICE_1.2", "SLUICE_1.3", "SLUICE_1.4"):
        for sym in groups[ver]:
            fc.write(f"void {sym}(void) {{}}\n")
with open(lds_path, "w", encoding="utf-8") as fl:
    prev = None
    for ver in ("SLUICE_1.0", "SLUICE_1.1", "SLUICE_1.2", "SLUICE_1.3", "SLUICE_1.4"):
        fl.write(f"{ver} {{\n  global:\n")
        for sym in groups[ver]:
            fl.write(f"    {sym};\n")
        if prev is None:
            fl.write("  local:\n    *;\n};\n")
        else:
            fl.write(f"}} {prev};\n")
        prev = ver
with open(exp_exports_path, "w", encoding="utf-8") as fe:
    for sym, ver in sorted(FROZEN_V14_SYMBOLS):
        fe.write(f"{sym}@@{ver}\n")
with open(exp_names_path, "w", encoding="utf-8") as fn:
    for sym, _ in sorted(FROZEN_V14_SYMBOLS):
        fn.write(f"{sym}\n")
PYEOF

"$CC_BIN" -shared -fPIC "$STUB_1_4_DIR/stub_1_4.c" \
  -Wl,--soname,libsluice.so.1 \
  -Wl,--version-script="$STUB_1_4_DIR/stub_1_4.lds" \
  -o "$STUB_1_4_DIR/libsluice.so.1"
ln -sf libsluice.so.1 "$STUB_1_4_DIR/libsluice.so"

cat > "$WORK_DIR/consumer_1_4.c" <<'CEOF'
#define _POSIX_C_SOURCE 200809L
#include <sluice/sluice_c.h>
#include <stddef.h>
#include <stdint.h>
#include <stdio.h>
#include <stdlib.h>
#include <string.h>

#define TEST_ABI_VERSION_1_5 UINT32_C(0x00010500)
typedef struct v14_comm_align_probe_s { char c; slc_committer_stats_t x; } v14_comm_align_probe_t;
typedef char pin_v14_comm_sz[(sizeof(slc_committer_stats_t) == 32u) ? 1 : -1];
typedef char pin_v14_comm_al[(offsetof(v14_comm_align_probe_t, x) == 4u) ? 1 : -1];
typedef char pin_v14_grp_sz[(sizeof(slc_group_stats_t) == 56u) ? 1 : -1];
typedef char pin_v14_lane_sz[(sizeof(slc_lane_stats_t) == 72u) ? 1 : -1];

#define P6_CHECK(c) do { if (!(c)) { fprintf(stderr, "Part6 FAIL L%d: %s\n", __LINE__, #c); exit(1); } } while (0)

typedef struct v14_comm_wrap_s {
    uint64_t pad_head;
    uint32_t pad4;
    slc_committer_stats_t st;
    uint8_t guard[32];
} v14_comm_wrap_t;
typedef char pin_wrap_off[(offsetof(v14_comm_wrap_t, st) == 12u) ? 1 : -1];

static slc_err_t dummy_sink(uint32_t ord, void* art, void* ctx) {
    (void)ord; (void)art; (void)ctx; return SLC_OK;
}
static void dummy_work(uint32_t sid, void* ws, void* ctx) {
    (void)sid; (void)ws; (void)ctx;
}

static void check_prefix(slc_committer_t comm, uint8_t* ptr, uint32_t sz, uint32_t exp_ver, uint64_t exp_t64) {
    uint32_t in_ver = TEST_ABI_VERSION_1_5, out_sz = 0u, out_ver = 0u;
    size_t i;
    memset(ptr, 0x55, 64u);
    memcpy(ptr + 0u, &sz, 4u);
    memcpy(ptr + 4u, &in_ver, 4u);
    P6_CHECK(slc_committer_get_stats(comm, (slc_committer_stats_t*)ptr) == SLC_OK);
    memcpy(&out_sz, ptr + 0u, 4u);
    memcpy(&out_ver, ptr + 4u, 4u);
    P6_CHECK(out_sz == sz && out_ver == exp_ver);
    if (sz < 40u) {
        for (i = 32u; i < 64u; ++i) P6_CHECK(ptr[i] == 0x55u);
    } else {
        uint64_t t64 = 0u;
        memcpy(&t64, ptr + 32u, 8u);
        P6_CHECK(t64 == exp_t64);
        for (i = 40u; i < 64u; ++i) P6_CHECK(ptr[i] == 0x55u);
    }
}

int main(void) {
    slc_engine_options_t eopts;
    slc_engine_t eng = NULL;
    slc_gate_t gate = NULL;
    slc_lane_options_t lopts;
    slc_lane_t lane = NULL;
    slc_group_t grp = NULL;
    slc_committer_t comm = NULL;
    slc_cq_t cq = NULL;
    slc_task_node_t tnode1, tnode2;
    slc_lease_token_t lease = 0u;
    slc_lane_permit_t perm1, perm2;
    slc_op_attrs_t attrs;
    slc_op_storage_t st;
    slc_op_t op = NULL;

    P6_CHECK(slc_abi_version() >= TEST_ABI_VERSION_1_5);
    P6_CHECK(slc_engine_options_init(&eopts, sizeof(eopts)) == SLC_OK);
    eopts.compute_threads = 2u;
    P6_CHECK(slc_engine_create(&eopts, &eng) == SLC_OK);

    /* Exercise ALL 7 @SLUICE_1.4 exports */
    P6_CHECK(slc_task_node_init(&tnode1, sizeof(tnode1)) == SLC_OK);
    P6_CHECK(slc_engine_post_node(eng, &tnode1, SLC_PRIO_P1_COMPUTE, SLC_LANE_FAST, dummy_work, NULL, NULL) == SLC_OK);

    P6_CHECK(slc_gate_create(eng, 1024, 256, false, &gate) == SLC_OK);
    P6_CHECK(slc_gate_try_acquire(gate, NULL, 0u, SLC_LANE_FAST, 64, &lease) == SLC_OK);
    P6_CHECK(slc_gate_release(gate, lease) == SLC_OK);

    P6_CHECK(slc_group_create(eng, SLC_LANE_FAST, 0u, &grp) == SLC_OK);
    P6_CHECK(slc_task_node_init(&tnode2, sizeof(tnode2)) == SLC_OK);
    P6_CHECK(slc_group_submit_node(grp, &tnode2, 0u, SLC_PRIO_P1_COMPUTE, NULL, 0u, dummy_work, NULL, NULL) == SLC_OK);
    P6_CHECK(slc_group_seal(grp) == SLC_OK);
    P6_CHECK(slc_group_wait_sync(grp, NULL, NULL) == SLC_OK);

    P6_CHECK(slc_cq_create(NULL, &cq) == SLC_OK);
    P6_CHECK(slc_lane_options_init(&lopts, sizeof(lopts)) == SLC_OK);
    lopts.capacity_k = 2u;
    lopts.fast_reserve_k = 1u;
    lopts.flags = SLC_LANE_FLAG_PERMIT_TOKEN;
    P6_CHECK(slc_lane_create_ex(eng, &lopts, &lane) == SLC_OK);
    P6_CHECK(slc_lane_try_acquire_permit(lane, NULL, 0u, SLC_LANE_FAST, &perm1) == SLC_OK);
    P6_CHECK(slc_op_attrs_init(&attrs, sizeof(attrs)) == SLC_OK);
    attrs.cq_or_null = cq;
    P6_CHECK(slc_lane_acquire_permit_async(lane, NULL, 1u, SLC_LANE_FAST, &attrs, &st, NULL, &perm2, &op) == SLC_OK);
    P6_CHECK(slc_lane_release_permit(lane, perm1.token) == SLC_OK);
    P6_CHECK(slc_lane_release_permit(lane, perm2.token) == SLC_OK);

    /* Deterministic 4-mod-8 32B + independent 36B/40B probes at p40_base & p40_base+4 */
    P6_CHECK(slc_committer_create(eng, 2u, 2u, dummy_sink, NULL, NULL, &comm) == SLC_OK);
    P6_CHECK(slc_committer_submit(comm, 0u, NULL) == SLC_OK);
    P6_CHECK(slc_committer_submit(comm, 1u, NULL) == SLC_OK);
    P6_CHECK(slc_committer_wait_all(comm, NULL, NULL) == SLC_OK);

    {
        uint8_t* raw_buf = (uint8_t*)malloc(sizeof(v14_comm_wrap_t) + 7u);
        uintptr_t aligned8;
        v14_comm_wrap_t* wrap;
        size_t i;
        P6_CHECK(raw_buf != NULL);
        aligned8 = ((uintptr_t)raw_buf + 7u) & ~(uintptr_t)7u;
        wrap = (v14_comm_wrap_t*)aligned8;
        P6_CHECK((((uintptr_t)&wrap->st) % 8u) == 4u);
        memset(&wrap->st, 0, sizeof(wrap->st));
        memset(wrap->guard, 0x55, sizeof(wrap->guard));
        wrap->st.struct_size = (uint32_t)sizeof(wrap->st);
        wrap->st.abi_version = SLC_ABI_VERSION_1_1;
        P6_CHECK(slc_committer_get_stats(comm, &wrap->st) == SLC_OK);
        P6_CHECK(wrap->st.abi_version == SLC_ABI_VERSION_1_1);
        for (i = 0; i < sizeof(wrap->guard); ++i) P6_CHECK(wrap->guard[i] == 0x55u);
        free(raw_buf);
    }
    {
        uint8_t* raw_p40 = (uint8_t*)malloc(72u + 7u);
        uint8_t* p40_base;
        P6_CHECK(raw_p40 != NULL);
        p40_base = (uint8_t*)(((uintptr_t)raw_p40 + 7u) & ~(uintptr_t)7u);
        check_prefix(comm, p40_base, 36u, SLC_ABI_VERSION_1_1, 2u);
        check_prefix(comm, p40_base + 4u, 36u, SLC_ABI_VERSION_1_1, 2u);
        check_prefix(comm, p40_base, 40u, TEST_ABI_VERSION_1_5, 2u);
        check_prefix(comm, p40_base + 4u, 40u, TEST_ABI_VERSION_1_5, 2u);
        free(raw_p40);
    }

    P6_CHECK(slc_committer_destroy(comm) == SLC_OK);
    P6_CHECK(slc_lane_destroy(lane) == SLC_OK);
    P6_CHECK(slc_cq_close(cq) == SLC_OK);
    P6_CHECK(slc_cq_destroy(cq) == SLC_OK);
    P6_CHECK(slc_group_destroy(grp) == SLC_OK);
    P6_CHECK(slc_gate_destroy(gate) == SLC_OK);
    P6_CHECK(slc_engine_destroy(eng, 5000u) == SLC_OK);
    return 0;
}
CEOF

"$CC_BIN" -std=c99 -Wall -Wextra -Wpedantic -Werror -O2 \
  -I"$INCLUDE_1_4_DIR" "$WORK_DIR/consumer_1_4.c" \
  -L"$STUB_1_4_DIR" -Wl,--no-as-needed -lsluice -o "$WORK_DIR/consumer_1_4"
cleanup_dir "$STUB_1_4_DIR"

SYMS_1_4_OUT="$(readelf --dyn-syms -W "$WORK_DIR/consumer_1_4")"
ACTUAL_1_4_SYMS="$WORK_DIR/actual_1_4_syms.txt"
EXPECTED_1_4_SYMS="$WORK_DIR/expected_1_4_syms.txt"
printf '%s\n' "$SYMS_1_4_OUT" | awk '
  $7 == "UND" {
    for (i = 1; i <= NF; ++i) {
      if ($i ~ /^slc_[a-z0-9_]+@SLUICE_1\.4$/) {
        print $i
      }
    }
  }
' | sort -u > "$ACTUAL_1_4_SYMS"
cat > "$EXPECTED_1_4_SYMS" <<'EOF'
slc_engine_post_node@SLUICE_1.4
slc_gate_try_acquire@SLUICE_1.4
slc_group_submit_node@SLUICE_1.4
slc_lane_acquire_permit_async@SLUICE_1.4
slc_lane_release_permit@SLUICE_1.4
slc_lane_try_acquire_permit@SLUICE_1.4
slc_task_node_init@SLUICE_1.4
EOF
if ! diff -u "$EXPECTED_1_4_SYMS" "$ACTUAL_1_4_SYMS"; then
  echo "[FAIL] Part 6 consumer_1_4 UND @SLUICE_1.4 symbol set mismatch against exact 7-symbol list" >&2
  exit 1
fi
SLC_1_4_COUNT="$(wc -l < "$ACTUAL_1_4_SYMS" | tr -d ' ')"
if [[ "$SLC_1_4_COUNT" -ne 7 ]]; then
  echo "[FAIL] Part 6 consumer_1_4 expected 7 @SLUICE_1.4 UND symbols, found $SLC_1_4_COUNT" >&2
  exit 1
fi
BAD_1_5_SYMS="$(printf '%s\n' "$SYMS_1_4_OUT" | awk '
  {
    for (i = 1; i <= NF; ++i) {
      if ($i ~ /^slc_[a-z0-9_]+@SLUICE_1\.5$/) {
        print $i
      }
    }
  }
')"
if [[ -n "$BAD_1_5_SYMS" ]]; then
  echo "[FAIL] Forbidden @SLUICE_1.5 symbol references in consumer_1_4:" >&2
  printf '%s\n' "$BAD_1_5_SYMS" >&2
  exit 1
fi
VER_1_4_OUT="$(readelf -W --version-info "$WORK_DIR/consumer_1_4")"
if ! grep -q 'Name: SLUICE_1\.4' <<<"$VER_1_4_OUT"; then
  echo "[FAIL] SLUICE_1.4 version requirement missing from consumer_1_4" >&2
  exit 1
fi
if grep -q 'SLUICE_1\.5' <<<"$VER_1_4_OUT"; then
  echo "[FAIL] Forbidden SLUICE_1.5 version requirement found in consumer_1_4" >&2
  exit 1
fi
if grep -q 'SLUICE_1\.6' <<<"$VER_1_4_OUT"; then
  echo "[FAIL] Forbidden SLUICE_1.6 version requirement found in consumer_1_4" >&2
  exit 1
fi
if grep -q 'SLUICE_1\.7' <<<"$VER_1_4_OUT"; then
  echo "[FAIL] Forbidden SLUICE_1.7 version requirement found in consumer_1_4" >&2
  exit 1
fi
env -u LD_PRELOAD LD_BIND_NOW=1 LD_LIBRARY_PATH="$RUN_LIB_DIR" "$WORK_DIR/consumer_1_4"

# Also link frozen v1.4 consumer directly against TARGET_REAL to verify ZERO SLUICE_1.5 version creep
"$CC_BIN" -std=c99 -Wall -Wextra -Wpedantic -Werror -O2 \
  -I"$INCLUDE_1_4_DIR" "$WORK_DIR/consumer_1_4.c" \
  -L"$RUN_LIB_DIR" -Wl,--no-as-needed "$TARGET_REAL" -o "$WORK_DIR/consumer_1_4_direct"
SYMS_1_4_DIRECT_OUT="$(readelf --dyn-syms -W "$WORK_DIR/consumer_1_4_direct")"
ACTUAL_1_4_DIRECT_SYMS="$WORK_DIR/actual_1_4_direct_syms.txt"
printf '%s\n' "$SYMS_1_4_DIRECT_OUT" | awk '
  $7 == "UND" {
    for (i = 1; i <= NF; ++i) {
      if ($i ~ /^slc_[a-z0-9_]+@SLUICE_1\.4$/) {
        print $i
      }
    }
  }
' | sort -u > "$ACTUAL_1_4_DIRECT_SYMS"
if ! diff -u "$EXPECTED_1_4_SYMS" "$ACTUAL_1_4_DIRECT_SYMS"; then
  echo "[FAIL] Part 6 consumer_1_4_direct UND @SLUICE_1.4 symbol set mismatch" >&2
  exit 1
fi
VER_1_4_DIRECT_OUT="$(readelf -W --version-info "$WORK_DIR/consumer_1_4_direct")"
if grep -q 'SLUICE_1\.5' <<<"$VER_1_4_DIRECT_OUT"; then
  echo "[FAIL] Forbidden SLUICE_1.5 version creep found in consumer_1_4_direct (linked against TARGET_REAL)" >&2
  exit 1
fi
if grep -q 'SLUICE_1\.6' <<<"$VER_1_4_DIRECT_OUT"; then
  echo "[FAIL] Forbidden SLUICE_1.6 version creep found in consumer_1_4_direct (linked against TARGET_REAL)" >&2
  exit 1
fi
if grep -q 'SLUICE_1\.7' <<<"$VER_1_4_DIRECT_OUT"; then
  echo "[FAIL] Forbidden SLUICE_1.7 version creep found in consumer_1_4_direct (linked against TARGET_REAL)" >&2
  exit 1
fi
env -u LD_PRELOAD LD_BIND_NOW=1 LD_LIBRARY_PATH="$RUN_LIB_DIR" "$WORK_DIR/consumer_1_4_direct"

# R2-M5: Verify TARGET_REAL exports all 71 frozen v1.4 symbols with exact default name@@version (no version drift)
ACTUAL_V14_71_EXPORTS="$WORK_DIR/actual_v14_71_exports.txt"
readelf --dyn-syms -W "$TARGET_REAL" | awk '
  NR == FNR { want[$1] = 1; next }
  $7 != "UND" {
    for (i = 1; i <= NF; ++i) {
      if ($i ~ /^slc_[a-z0-9_]+@@?SLUICE_/) {
        sym = $i
        sub(/@@?SLUICE_.*$/, "", sym)
        if (sym in want) {
          print $i
        }
      }
    }
  }
' "$WORK_DIR/expected_v14_71_names.txt" - | sort -u > "$ACTUAL_V14_71_EXPORTS"
if ! diff -u "$WORK_DIR/expected_v14_71_exports.txt" "$ACTUAL_V14_71_EXPORTS"; then
  echo "[FAIL] Part 6 TARGET_REAL defined 71 frozen v1.4 symbol name@@version mismatch" >&2
  exit 1
fi
V14_71_COUNT="$(wc -l < "$ACTUAL_V14_71_EXPORTS" | tr -d ' ')"
if [[ "$V14_71_COUNT" -ne 71 ]]; then
  echo "[FAIL] Part 6 TARGET_REAL expected 71 frozen v1.4 defined exports, found $V14_71_COUNT" >&2
  exit 1
fi
echo "Frozen v0.4.0 header SLUICE_1.4 -> SLUICE_1.6 compatibility probe passed (${SLC_1_4_COUNT}/7 SLUICE_1.4 UND exports + ${V14_71_COUNT}/71 TARGET_REAL name@@version diff-verified, direct TARGET_REAL link ZERO SLUICE_1.5/1.6 creep, deterministic 4-mod-8 & 36B/40B probes, LD_BIND_NOW=1)"

# Part 7: Frozen v0.7.0 (SLUICE_1.5) 80-symbol header -> SLUICE_1.10 (102-symbol) compatibility probe
if [[ -f "$REPO_ROOT/tests/abi/v1_5/sluice/sluice_c.h" ]]; then
  "$CC_BIN" -std=c99 -Wall -Wextra -Wpedantic -Werror \
    -I"$REPO_ROOT/tests/abi/v1_5" \
    "$REPO_ROOT/tests/test_v08_abi_v15_compat.c" \
    -L"$RUN_LIB_DIR" -Wl,--no-as-needed "$TARGET_REAL" -pthread \
    -o "$WORK_DIR/consumer_1_5_direct"
  P7_DYNSYMS="$(readelf -W --dyn-syms "$WORK_DIR/consumer_1_5_direct")"
  if grep -Eq '@@?SLUICE_1\.([6789]|10)($|[[:space:]])' <<<"$P7_DYNSYMS"; then
    echo "[FAIL] Part 7 consumer_1_5_direct unexpectedly referenced SLUICE_1.6..1.10 symbols!" >&2
    exit 1
  fi
  timeout 30 env -u LD_PRELOAD LD_BIND_NOW=1 LD_LIBRARY_PATH="$RUN_LIB_DIR" "$WORK_DIR/consumer_1_5_direct"

  TOTAL_EXPORTS="$(grep -Ec '@@SLUICE_1\.[0-9]+($|[[:space:]])' <<<"$LIB_DYNSYMS" || true)"
  if [[ "$TOTAL_EXPORTS" -ne 102 ]]; then
    echo "[FAIL] Part 7 TARGET_REAL expected 102 total versioned exports, found $TOTAL_EXPORTS" >&2
    exit 1
  fi
  echo "Frozen v0.7.0 header SLUICE_1.5 -> SLUICE_1.10 compatibility probe passed (${TOTAL_EXPORTS}/102 versioned exports, ZERO SLUICE_1.6..1.10 creep, LD_BIND_NOW=1)"
else
  echo "[FAIL] Part 7 frozen v1.5 header missing: $REPO_ROOT/tests/abi/v1_5/sluice/sluice_c.h" >&2
  exit 1
fi

# Part 8: Frozen v0.8.2 (SLUICE_1.6) 83-symbol header -> SLUICE_1.10 (102-symbol) compatibility probe
V16_HDR="$REPO_ROOT/tests/abi/v1_6/sluice/sluice_c.h"
V16_EXPECTED_SHA256="9fc33bb90a4478ab3efaf49f9ed5953219575076685ff9f2cbdeef9b01f4c1a1"
if [[ -f "$V16_HDR" ]]; then
  V16_ACTUAL_SHA256="$(sha256sum "$V16_HDR" | awk '{print $1}')"
  if [[ "$V16_ACTUAL_SHA256" != "$V16_EXPECTED_SHA256" ]]; then
    echo "[FAIL] Part 8 frozen v1.6 header SHA-256 mismatch: got $V16_ACTUAL_SHA256, expected $V16_EXPECTED_SHA256" >&2
    exit 1
  fi
  "$CC_BIN" -std=c99 -Wall -Wextra -Wpedantic -Werror \
    -I"$REPO_ROOT/tests/abi/v1_6" \
    "$REPO_ROOT/tests/test_v09_abi_v16_compat.c" \
    -L"$RUN_LIB_DIR" -Wl,--no-as-needed "$TARGET_REAL" -pthread \
    -o "$WORK_DIR/consumer_1_6_direct"
  P8_DYNSYMS="$(readelf -W --dyn-syms "$WORK_DIR/consumer_1_6_direct")"
  if grep -Eq '@@?SLUICE_1\.([789]|10)($|[[:space:]])' <<<"$P8_DYNSYMS"; then
    echo "[FAIL] Part 8 consumer_1_6_direct unexpectedly referenced SLUICE_1.7..1.10 symbols!" >&2
    exit 1
  fi
  timeout 30 env -u LD_PRELOAD LD_BIND_NOW=1 LD_LIBRARY_PATH="$RUN_LIB_DIR" "$WORK_DIR/consumer_1_6_direct"

  TOTAL_EXPORTS_P8="$(grep -Ec '@@SLUICE_1\.[0-9]+($|[[:space:]])' <<<"$LIB_DYNSYMS" || true)"
  if [[ "$TOTAL_EXPORTS_P8" -ne 102 ]]; then
    echo "[FAIL] Part 8 TARGET_REAL expected 102 total versioned exports, found $TOTAL_EXPORTS_P8" >&2
    exit 1
  fi
  echo "Frozen v0.8.2 header SLUICE_1.6 -> SLUICE_1.10 compatibility probe passed (${TOTAL_EXPORTS_P8}/102 versioned exports, ZERO SLUICE_1.7..1.10 creep, LD_BIND_NOW=1)"
else
  echo "[FAIL] Part 8 frozen v1.6 header missing: $V16_HDR" >&2
  exit 1
fi

# Part 9: Frozen v0.12.0 (SLUICE_1.7) 93-symbol header -> SLUICE_1.10 (102-symbol) compatibility probe
V17_HDR="$REPO_ROOT/tests/abi/v1_7/sluice/sluice_c.h"
V17_EXPECTED_SHA256="80105f1c38a72bbf7b20af31a5b09c4b5318b8b1b424cd051824610f849642a4"
if [[ -f "$V17_HDR" ]]; then
  V17_ACTUAL_SHA256="$(sha256sum "$V17_HDR" | awk '{print $1}')"
  if [[ "$V17_ACTUAL_SHA256" != "$V17_EXPECTED_SHA256" ]]; then
    echo "[FAIL] Part 9 frozen v1.7 header SHA-256 mismatch: got $V17_ACTUAL_SHA256, expected $V17_EXPECTED_SHA256" >&2
    exit 1
  fi
  "$CC_BIN" -std=c99 -Wall -Wextra -Wpedantic -Werror \
    -I"$REPO_ROOT/tests/abi/v1_7" \
    "$REPO_ROOT/tests/test_v013_abi_v17_compat.c" \
    -L"$RUN_LIB_DIR" -Wl,--no-as-needed "$TARGET_REAL" -pthread \
    -o "$WORK_DIR/consumer_1_7_direct"
  P9_DYNSYMS="$(readelf -W --dyn-syms "$WORK_DIR/consumer_1_7_direct")"
  if grep -Eq '@@?SLUICE_1\.([89]|10)($|[[:space:]])' <<<"$P9_DYNSYMS"; then
    echo "[FAIL] Part 9 consumer_1_7_direct unexpectedly referenced SLUICE_1.8..1.10 symbols!" >&2
    exit 1
  fi
  timeout 30 env -u LD_PRELOAD LD_BIND_NOW=1 LD_LIBRARY_PATH="$RUN_LIB_DIR" "$WORK_DIR/consumer_1_7_direct"

  TOTAL_EXPORTS_P9="$(grep -Ec '@@SLUICE_1\.[0-9]+($|[[:space:]])' <<<"$LIB_DYNSYMS" || true)"
  if [[ "$TOTAL_EXPORTS_P9" -ne 102 ]]; then
    echo "[FAIL] Part 9 TARGET_REAL expected 102 total versioned exports, found $TOTAL_EXPORTS_P9" >&2
    exit 1
  fi
  echo "Frozen v0.12.0 header SLUICE_1.7 -> SLUICE_1.10 compatibility probe passed (${TOTAL_EXPORTS_P9}/102 versioned exports, ZERO SLUICE_1.8..1.10 creep, LD_BIND_NOW=1)"
else
  echo "[FAIL] Part 9 frozen v1.7 header missing: $V17_HDR" >&2
  exit 1
fi

# Part 10: Frozen v1.2.0 (SLUICE_1.9) 100-symbol header -> SLUICE_1.10 (102-symbol) compatibility probe
V19_HDR="$REPO_ROOT/tests/abi/v1_9/sluice/sluice_c.h"
V19_EXPECTED_SHA256="4a789b0a8667e8724ac7248fb2e7393211cbd7d565fadae9e6a6db8c687d87a6"
if [[ -f "$V19_HDR" ]]; then
  V19_ACTUAL_SHA256="$(sha256sum "$V19_HDR" | awk '{print $1}')"
  if [[ "$V19_ACTUAL_SHA256" != "$V19_EXPECTED_SHA256" ]]; then
    echo "[FAIL] Part 10 frozen v1.9 header SHA-256 mismatch: got $V19_ACTUAL_SHA256, expected $V19_EXPECTED_SHA256" >&2
    exit 1
  fi
  "$CC_BIN" -std=c99 -Wall -Wextra -Wpedantic -Werror \
    -I"$REPO_ROOT/tests/abi/v1_9" \
    "$REPO_ROOT/tests/test_v130_abi_v19_compat.c" \
    -L"$RUN_LIB_DIR" -Wl,--no-as-needed "$TARGET_REAL" -pthread \
    -o "$WORK_DIR/consumer_1_9_direct"
  P10_DYNSYMS="$(readelf -W --dyn-syms "$WORK_DIR/consumer_1_9_direct")"
  if grep -Eq '@@?SLUICE_1\.10($|[[:space:]])' <<<"$P10_DYNSYMS"; then
    echo "[FAIL] Part 10 consumer_1_9_direct unexpectedly referenced SLUICE_1.10 symbols!" >&2
    exit 1
  fi
  timeout 30 env -u LD_PRELOAD LD_BIND_NOW=1 LD_LIBRARY_PATH="$RUN_LIB_DIR" "$WORK_DIR/consumer_1_9_direct"

  TOTAL_EXPORTS_P10="$(grep -Ec '@@SLUICE_1\.[0-9]+($|[[:space:]])' <<<"$LIB_DYNSYMS" || true)"
  if [[ "$TOTAL_EXPORTS_P10" -ne 102 ]]; then
    echo "[FAIL] Part 10 TARGET_REAL expected 102 total versioned exports, found $TOTAL_EXPORTS_P10" >&2
    exit 1
  fi
  echo "Frozen v1.2.0 header SLUICE_1.9 -> SLUICE_1.10 compatibility probe passed (${TOTAL_EXPORTS_P10}/102 versioned exports, ZERO SLUICE_1.10 creep, LD_BIND_NOW=1)"
else
  echo "[FAIL] Part 10 frozen v1.9 header missing: $V19_HDR" >&2
  exit 1
fi

# Part 3c: include/sluice/asio.hpp ELF symbol-version creep gate (4 positive TUs + 7 negative controls).
# Release gate requires --asio-include <real_asio_dir>; never silently falls back to mock.
if [[ -n "$ASIO_INCLUDE_DIR" || "$ALLOW_MOCK_ASIO" == "ON" ]]; then
  ASIO_PART3C_FLAGS=()
  if [[ -n "$ASIO_INCLUDE_DIR" ]]; then
    ASIO_INC_EFF="$ASIO_INCLUDE_DIR"
  else
    ASIO_INC_EFF="$REPO_ROOT/tests/asio_mock/include"
    ASIO_PART3C_FLAGS+=("-DSLUICE_ASIO_DISABLE_LEGACY_DEFERRED_ADAPTER=1")
    echo "[OFFLINE MOCK PRE-CHECK — NOT A RELEASE GATE]"
  fi
  if [[ ! -f "$ASIO_INC_EFF/asio/version.hpp" ]]; then
    echo "[FAIL] Part 3c: asio/version.hpp not found under $ASIO_INC_EFF" >&2
    exit 1
  fi

  # First run cross-platform .o whitelist bucket check (4 positive TUs x 4 configs + 7 negative controls)
  if [[ -n "$ASIO_INCLUDE_DIR" ]]; then
    CXX="$CXX_BIN" python3 "$SCRIPT_DIR/check_asio_1_0_symbols.py" \
      --sluice-include "$SLUICE_INCLUDE_DIR" --asio-include "$ASIO_INC_EFF"
  else
    CXX="$CXX_BIN" python3 "$SCRIPT_DIR/check_asio_1_0_symbols.py" \
      --sluice-include "$SLUICE_INCLUDE_DIR" --allow-mock-asio
  fi

  # Then verify linked Linux ELF dynamic symbols (@SLUICE_1.x) and --version-info for TU-1..TU-4
  # P3-MC3: use real sluice.hpp 1.0 out-parameter Engine::create / ByteGate::create / ResourceLane::create
  #         and explicit operator bool() on LeaseGuard; P3-F10: bounded deadline instead of infinite spin.
  cat > "$WORK_DIR/part3c_tu1_1_0.cc" <<'EOF'
#include <sluice/asio.hpp>
#include <asio/bind_allocator.hpp>
#include <asio/bind_cancellation_slot.hpp>
#include <asio/bind_executor.hpp>
#include <asio/cancellation_signal.hpp>
#include <asio/deferred.hpp>
#include <asio/io_context.hpp>
#include <asio/strand.hpp>
#if defined(ASIO_HAS_CO_AWAIT)
#  include <asio/co_spawn.hpp>
#  include <asio/use_awaitable.hpp>
#endif
#include <atomic>
#include <chrono>
#include <cstdio>
#include <cstdlib>
#include <thread>

int main() {
    sluice::EngineOptions eopts;
    eopts.compute_threads(2u);
    sluice::Engine eng;
    if (sluice::Engine::create(eopts, eng) != SLC_OK) {
        std::fprintf(stderr, "part3c_tu1_1_0: Engine::create failed\n");
        return 1;
    }
    sluice::ByteGate gate;
    if (sluice::ByteGate::create(eng, 1024, 256, true, gate) != SLC_OK) {
        std::fprintf(stderr, "part3c_tu1_1_0: ByteGate::create failed\n");
        return 1;
    }
    sluice::ResourceLane lane;
    if (sluice::ResourceLane::create(eng, 2u, 1u, nullptr, lane) != SLC_OK) {
        std::fprintf(stderr, "part3c_tu1_1_0: ResourceLane::create failed\n");
        return 1;
    }

    auto ex = sluice::asio::make_executor(eng);
    ::asio::any_io_executor nested(::asio::make_strand(::asio::any_io_executor(ex)));
    ::asio::cancellation_signal sig;
    std::atomic<int> done{0};
    sluice::asio::async_acquire(
        gate, nullptr, 0u, SLC_LANE_FAST, 64,
        ::asio::bind_executor(
            nested,
            ::asio::bind_cancellation_slot(
                sig.slot(),
                [&done](slc_err_t ec, sluice::LeaseGuard l) {
                    if (ec != SLC_OK || !l) std::abort();
                    l.reset();
                    done.fetch_add(1, std::memory_order_release);
                })));
    sluice::asio::async_with_permit(
        lane, nullptr, 0u, SLC_LANE_FAST,
        [](uint32_t, void*) noexcept -> slc_err_t { return SLC_OK; },
        ::asio::bind_executor(
            ex,
            [&done](slc_err_t ec, slc_err_t lrc) {
                if (ec != SLC_OK || lrc != SLC_OK) std::abort();
                done.fetch_add(1, std::memory_order_release);
            }));
    const auto deadline = std::chrono::steady_clock::now() + std::chrono::seconds(10);
    while (done.load(std::memory_order_acquire) < 2) {
        if (std::chrono::steady_clock::now() > deadline) {
            std::fprintf(stderr, "part3c_tu1_1_0: timeout waiting for completions (done=%d)\n",
                         done.load(std::memory_order_acquire));
            std::abort();
        }
        std::this_thread::yield();
    }
    (void)lane.close();
    (void)gate.close();
    (void)eng.request_close();
    (void)eng.close();
    std::printf("part3c_tu1_1_0 passed\n");
    return 0;
}
EOF

  cat > "$WORK_DIR/part3c_tu2_1_3_cb.cc" <<'EOF'
#include <sluice/asio.hpp>
#include <asio/bind_executor.hpp>
#include <asio/io_context.hpp>
#include <cstdio>
#include <cstdlib>

int main() {
    auto eng = sluice::cxx::Engine::create({});
    if (!eng.has_value()) { std::fprintf(stderr, "part3c_tu2: Engine::create failed\n"); return 1; }
    auto gate = sluice::cxx::ByteGate::create(*eng, 1024, 256, true);
    if (!gate.has_value()) { std::fprintf(stderr, "part3c_tu2: ByteGate::create failed\n"); return 1; }
    auto lane = sluice::cxx::ResourceLane::create(*eng, 2u, 1u);
    if (!lane.has_value()) { std::fprintf(stderr, "part3c_tu2: ResourceLane::create failed\n"); return 1; }
    ::asio::io_context ioc;
    sluice::asio::AcquireExOptions ao{};
    bool gok = false, lok = false;
    sluice::asio::async_acquire_ex(
        *gate, sluice::cxx::LaneClass::fast, 64, ao,
        ::asio::bind_executor(ioc.get_executor(), [&](std::error_code ec, sluice::cxx::Lease l) {
            if (ec || !l.valid()) std::abort();
            (void)l.reset();
            gok = true;
        }));
    sluice::asio::LaneExOptions lo{};
    sluice::asio::async_with_permit_ex(
        *lane, sluice::cxx::LaneClass::fast, lo,
        [](uint32_t, void*) noexcept -> sluice::cxx::Status { return sluice::cxx::Status::ok(); },
        ::asio::bind_executor(ioc.get_executor(), [&](std::error_code ec, slc_err_t lrc) {
            if (ec || lrc != SLC_OK) std::abort();
            lok = true;
        }));
    ioc.run();
    if (!gok || !lok) {
        std::fprintf(stderr, "part3c_tu2: incomplete gok=%d lok=%d\n", (int)gok, (int)lok);
        return 1;
    }
    (void)lane->close();
    (void)gate->close();
    (void)eng->request_close();
    (void)eng->close();
    std::printf("part3c_tu2_1_3_cb passed\n");
    return 0;
}
EOF

  cat > "$WORK_DIR/part3c_tu3_1_3_cq.cc" <<'EOF'
#include <sluice/asio.hpp>
#include <asio/bind_executor.hpp>
#include <asio/io_context.hpp>
#include <cstdio>
#include <cstdlib>

int main() {
    auto eng = sluice::cxx::Engine::create({});
    if (!eng.has_value()) { std::fprintf(stderr, "part3c_tu3: Engine::create failed\n"); return 1; }
    auto gate = sluice::cxx::ByteGate::create(*eng, 1024, 256, true);
    if (!gate.has_value()) { std::fprintf(stderr, "part3c_tu3: ByteGate::create failed\n"); return 1; }
    ::asio::io_context ioc;
    auto br = sluice::asio::make_cq_bridge(ioc);
    if (!br.has_value()) { std::fprintf(stderr, "part3c_tu3: make_cq_bridge failed\n"); return 1; }
    bool ok = false;
    sluice::asio::AcquireExOptions ao{};
    sluice::asio::async_acquire_ex(
        *gate, *br, sluice::cxx::LaneClass::fast, 64, ao,
        ::asio::bind_executor(ioc.get_executor(), [&](std::error_code ec, sluice::cxx::Lease l) {
            if (ec || !l.valid()) std::abort();
            (void)l.reset();
            ok = true;
        }));
    ioc.run();
    if (!ok) { std::fprintf(stderr, "part3c_tu3: acquire not completed\n"); return 1; }
    ioc.restart();
    bool shut = false;
    br->async_shutdown([&](std::error_code ec) {
        if (ec) std::abort();
        shut = true;
    });
    ioc.run();
    if (!shut) { std::fprintf(stderr, "part3c_tu3: shutdown not completed\n"); return 1; }
    (void)gate->close();
    (void)eng->request_close();
    (void)eng->close();
    std::printf("part3c_tu3_1_3_cq passed\n");
    return 0;
}
EOF

  cat > "$WORK_DIR/part3c_tu4_1_4.cc" <<'EOF'
#include <sluice/asio.hpp>
#include <asio/bind_executor.hpp>
#include <asio/io_context.hpp>
#include <atomic>
#include <chrono>
#include <cstdio>
#include <cstdlib>
#include <thread>

int main() {
    auto eng = sluice::cxx::Engine::create({});
    if (!eng.has_value()) { std::fprintf(stderr, "part3c_tu4: Engine::create failed\n"); return 1; }
    auto gate = sluice::cxx::ByteGate::create(*eng, 1024, 256, true);
    if (!gate.has_value()) { std::fprintf(stderr, "part3c_tu4: ByteGate::create failed\n"); return 1; }
    sluice::cxx::LaneConfig tcfg{};
    tcfg.capacity_k = 2u;
    tcfg.fast_reserve_k = 1u;
    auto tlane = sluice::cxx::TokenResourceLane::create_ex(*eng, tcfg);
    if (!tlane.has_value()) { std::fprintf(stderr, "part3c_tu4: TokenResourceLane::create failed\n"); return 1; }

    auto tr = sluice::asio::try_acquire(*gate, sluice::cxx::LaneClass::fast, 64);
    if (!tr.has_value() || !tr->valid()) { std::fprintf(stderr, "part3c_tu4: try_acquire failed\n"); return 1; }
    (void)tr->reset();

    std::atomic<bool> exec_done{false};
    sluice::asio::make_intrusive_executor(*eng).execute([&]() noexcept {
        exec_done.store(true, std::memory_order_release);
    });
    const auto dl = std::chrono::steady_clock::now() + std::chrono::seconds(10);
    while (!exec_done.load(std::memory_order_acquire)) {
        if (std::chrono::steady_clock::now() > dl) {
            std::fprintf(stderr, "part3c_tu4: intrusive_executor timeout\n");
            std::abort();
        }
        std::this_thread::yield();
    }

    ::asio::io_context ioc;
    auto br = sluice::asio::make_cq_bridge(ioc);
    if (!br.has_value()) { std::fprintf(stderr, "part3c_tu4: make_cq_bridge failed\n"); return 1; }
    bool perm_ok = false;
    sluice::asio::PermitAcquireOptions po{};
    sluice::asio::async_acquire_permit(
        *tlane, *br, sluice::cxx::LaneClass::fast, po,
        ::asio::bind_executor(ioc.get_executor(), [&](std::error_code ec, sluice::cxx::PermitGuard pg) {
            if (ec || !pg.valid()) std::abort();
            (void)pg.reset();
            perm_ok = true;
        }));
    ioc.run();
    if (!perm_ok) { std::fprintf(stderr, "part3c_tu4: async_acquire_permit not completed\n"); return 1; }
    ioc.restart();
    bool shut = false;
    br->async_shutdown([&](std::error_code ec) {
        if (ec) std::abort();
        shut = true;
    });
    ioc.run();
    if (!shut) { std::fprintf(stderr, "part3c_tu4: shutdown not completed\n"); return 1; }
    (void)tlane->close();
    (void)gate->close();
    (void)eng->request_close();
    (void)eng->close();
    std::printf("part3c_tu4_1_4 passed\n");
    return 0;
}
EOF

  # P3-B4 / P3-F2 / P2-R2-B03 / P2-R3-B01: strict ELF dyn-syms + version-info checker
  # using the single shared emit_elf_verifier_py() implementation.
  ELF_VERIFIER_PY="$WORK_DIR/verify_elf_buckets.py"
  emit_elf_verifier_py "$ELF_VERIFIER_PY"

  verify_elf_buckets() {
    local bin="$1"
    local label="$2"
    local allowed_re="$3"
    local req_syms="$4"
    local dynsyms_out verinfo_out
    if ! dynsyms_out="$(readelf -W --dyn-syms "$bin")"; then
      echo "[FAIL] $label: readelf --dyn-syms failed on $bin" >&2
      return 1
    fi
    if ! verinfo_out="$(readelf -W --version-info "$bin")"; then
      echo "[FAIL] $label: readelf --version-info failed on $bin" >&2
      return 1
    fi
    python3 "$ELF_VERIFIER_PY" "$REPO_ROOT/cmake/exports_whitelist.txt" \
      "$label" "$allowed_re" "$req_syms" "$dynsyms_out" "$verinfo_out"
  }

  # Run shared verifier self-test (positive + wrong-bucket negative control) against real whitelist!
  if ! python3 "$ELF_VERIFIER_PY" --self-test "$REPO_ROOT/cmake/exports_whitelist.txt"; then
    echo "[FAIL] Part 3c verifier positive/negative self-test failed" >&2
    exit 1
  fi

  for cxx_std in c++17 c++20; do
    for opt_lvl in -O0 -O2; do
      tag="${cxx_std}_${opt_lvl#-}"
      b1="$WORK_DIR/part3c_tu1_${tag}"
      b2="$WORK_DIR/part3c_tu2_${tag}"
      b3="$WORK_DIR/part3c_tu3_${tag}"
      b4="$WORK_DIR/part3c_tu4_${tag}"
      "$CXX_BIN" -std="$cxx_std" "$opt_lvl" -Wall -Wextra -Wpedantic -Werror -DASIO_STANDALONE=1 \
        "${ASIO_PART3C_FLAGS[@]}" -I"$SLUICE_INCLUDE_DIR" -I"$ASIO_INC_EFF" \
        "$WORK_DIR/part3c_tu1_1_0.cc" -L"$RUN_LIB_DIR" -Wl,--no-as-needed "$TARGET_REAL" -pthread -o "$b1"
      "$CXX_BIN" -std="$cxx_std" "$opt_lvl" -Wall -Wextra -Wpedantic -Werror -DASIO_STANDALONE=1 \
        "${ASIO_PART3C_FLAGS[@]}" -I"$SLUICE_INCLUDE_DIR" -I"$ASIO_INC_EFF" \
        "$WORK_DIR/part3c_tu2_1_3_cb.cc" -L"$RUN_LIB_DIR" -Wl,--no-as-needed "$TARGET_REAL" -pthread -o "$b2"
      "$CXX_BIN" -std="$cxx_std" "$opt_lvl" -Wall -Wextra -Wpedantic -Werror -DASIO_STANDALONE=1 \
        "${ASIO_PART3C_FLAGS[@]}" -I"$SLUICE_INCLUDE_DIR" -I"$ASIO_INC_EFF" \
        "$WORK_DIR/part3c_tu3_1_3_cq.cc" -L"$RUN_LIB_DIR" -Wl,--no-as-needed "$TARGET_REAL" -pthread -o "$b3"
      "$CXX_BIN" -std="$cxx_std" "$opt_lvl" -Wall -Wextra -Wpedantic -Werror -DASIO_STANDALONE=1 \
        "${ASIO_PART3C_FLAGS[@]}" -I"$SLUICE_INCLUDE_DIR" -I"$ASIO_INC_EFF" \
        "$WORK_DIR/part3c_tu4_1_4.cc" -L"$RUN_LIB_DIR" -Wl,--no-as-needed "$TARGET_REAL" -pthread -o "$b4"

      verify_elf_buckets "$b1" "Part 3c TU-1 ($tag)" 'SLUICE_1\.0' \
        "slc_engine_post slc_gate_acquire_async slc_lane_run_async slc_op_cancel"
      verify_elf_buckets "$b2" "Part 3c TU-2 ($tag)" 'SLUICE_1\.0|SLUICE_1\.3' \
        "slc_op_attrs_init slc_gate_acquire_async_ex slc_lane_run_async_ex"
      verify_elf_buckets "$b3" "Part 3c TU-3 ($tag)" 'SLUICE_1\.0|SLUICE_1\.3' \
        "slc_cq_create slc_cq_drain slc_gate_acquire_async_ex"
      verify_elf_buckets "$b4" "Part 3c TU-4 ($tag)" 'SLUICE_1\.0|SLUICE_1\.3|SLUICE_1\.4' \
        "slc_gate_try_acquire slc_task_node_init slc_engine_post_node slc_lane_acquire_permit_async slc_lane_release_permit"

      timeout 30 env -u LD_PRELOAD LD_BIND_NOW=1 LD_LIBRARY_PATH="$RUN_LIB_DIR" "$b1"
      timeout 30 env -u LD_PRELOAD LD_BIND_NOW=1 LD_LIBRARY_PATH="$RUN_LIB_DIR" "$b2"
      timeout 30 env -u LD_PRELOAD LD_BIND_NOW=1 LD_LIBRARY_PATH="$RUN_LIB_DIR" "$b3"
      timeout 30 env -u LD_PRELOAD LD_BIND_NOW=1 LD_LIBRARY_PATH="$RUN_LIB_DIR" "$b4"
    done
  done
  echo "Part 3c Asio ELF symbol-version creep gate passed (TU-1 1.0, TU-2 1.3-cb, TU-3 1.3-cq, TU-4 1.4 x C++17/20 x -O0/-O2, headers=$SLUICE_INCLUDE_DIR)"
elif [[ "$REQUIRE_PART3C" == "ON" ]]; then
  echo "[FAIL] --require-part3c was set, but neither --asio-include nor --allow-mock-asio was provided!" >&2
  exit 1
else
  echo "Part 3c SKIPPED (neither --asio-include nor --allow-mock-asio provided)"
fi
