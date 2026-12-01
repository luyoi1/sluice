#!/usr/bin/env bash
set -euo pipefail
export LC_ALL=C

# Verifies SLUICE_1.0 -> SLUICE_1.1 drop-in binary compatibility WITHOUT relinking:
# 1. Builds a link-time stub libsluice.so.0 exporting ONLY SLUICE_1.0 symbols.
# 2. Compiles a strict C99 consumer executable (-std=c99 -Werror) against the frozen SLUICE_1.0
#    header snapshot (tests/abi/v1_0) and the 1.0 stub.
# 3. Deletes the stub .so and verifies via readelf --dyn-syms -W / -V that the consumer references ONLY
#    @SLUICE_1.0 symbols (zero SLUICE_1.1 references).
# 4. Runs the un-relinked binary in an isolated symlink dir (env -u LD_PRELOAD, LD_LIBRARY_PATH=$RUN_LIB_DIR)
#    loading the target SLUICE_1.1 libsluice.so.0, verifies loaded path via dladdr()+realpath(),
#    and executes the full Engine/Gate/Lane/Committer/Group lifecycle.
# NOTE: Never uses rm -rf; cleanup uses Python shutil.rmtree.

SCRIPT_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
REPO_ROOT="$(cd "$SCRIPT_DIR/../.." && pwd)"
SO_PATH="${1:-}"
INCLUDE_DIR="${2:-$REPO_ROOT/tests/abi/v1_0}"

if [[ -z "$SO_PATH" || ! -f "$SO_PATH" ]]; then
  echo "Usage: $0 <path/to/libsluice.so[.0[.x.y]]> [frozen_1_0_include_dir]" >&2
  exit 2
fi

if [[ ! -f "$INCLUDE_DIR/sluice/sluice_c.h" ]]; then
  echo "Frozen 1.0 header not found: $INCLUDE_DIR/sluice/sluice_c.h" >&2
  exit 2
fi

CC_BIN="${CC:-cc}"
for tool in readelf python3 awk realpath "$CC_BIN"; do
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

# Verify target shared library actually provides SLUICE_1.1 symbols alongside SLUICE_1.0
LIB_DYNSYMS="$(readelf --dyn-syms -W "$TARGET_REAL")"
if ! grep -q '@@SLUICE_1\.1' <<<"$LIB_DYNSYMS"; then
  echo "[FAIL] Target library does not export @@SLUICE_1.1 symbols: $TARGET_REAL" >&2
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
ln -s "$TARGET_REAL" "$RUN_LIB_DIR/libsluice.so.0"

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

"$CC_BIN" -shared -fPIC -w -Wl,-soname,libsluice.so.0 \
  -Wl,--version-script="$STUB_DIR/sluice_1_0.lds" \
  "$STUB_DIR/stub_1_0.c" -o "$STUB_DIR/libsluice.so.0"
ln -sf "libsluice.so.0" "$STUB_DIR/libsluice.so"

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

# Remove stub library completely so consumer_1_0 can only load the real 1.1 library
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

# Run the un-relinked SLUICE_1.0 binary against the isolated SLUICE_1.1 shared library symlink
if command -v timeout >/dev/null 2>&1; then
  env -u LD_PRELOAD LD_LIBRARY_PATH="$RUN_LIB_DIR" SLUICE_EXPECT_SO="$TARGET_REAL" \
    timeout 60 "$WORK_DIR/consumer_1_0"
else
  env -u LD_PRELOAD LD_LIBRARY_PATH="$RUN_LIB_DIR" SLUICE_EXPECT_SO="$TARGET_REAL" \
    "$WORK_DIR/consumer_1_0"
fi

echo "SLUICE_1.0 -> SLUICE_1.1 binary compatibility check passed ($SLC_10_COUNT @SLUICE_1.0 symbols verified)"
