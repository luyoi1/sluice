#!/usr/bin/env bash
set -euo pipefail

# Lightweight libabigail structural ABI diff wrapper for libsluice.so.1 and libsluice_ipc.so.1.
# Compares a baseline .so or .abi XML against the candidate shared library
# using tests/abi/abidiff.supp (Core) or tests/abi/abidiff_ipc.supp (IPC).
# Architecture-aware (x86_64 / aarch64) and fails closed with --require-baseline
# or SLUICE_ABIDIFF_REQUIRE_BASELINE=1 when a baseline is missing.

SCRIPT_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
REPO_ROOT="$(cd "$SCRIPT_DIR/../.." && pwd)"

normalize_arch() {
  local raw="${1:-$(uname -m)}"
  case "$raw" in
    x86_64|amd64) printf 'x86_64\n' ;;
    aarch64|arm64) printf 'aarch64\n' ;;
    *) printf '%s\n' "$raw" ;;
  esac
}

HOST_ARCH="$(normalize_arch "${SLUICE_ABIDIFF_ARCH:-$(uname -m)}")"

IPC_MODE=0
case "${SLUICE_ABIDIFF_REQUIRE_BASELINE:-0}" in
  1|true|TRUE|ON|on|yes|YES) REQUIRE_BASELINE=1 ;;
  *) REQUIRE_BASELINE=0 ;;
esac

POSITIONAL=()
while [[ $# -gt 0 ]]; do
  case "$1" in
    --ipc)
      IPC_MODE=1
      shift
      ;;
    --require-baseline)
      REQUIRE_BASELINE=1
      shift
      ;;
    *)
      POSITIONAL+=("$1")
      shift
      ;;
  esac
done
set -- "${POSITIONAL[@]+"${POSITIONAL[@]}"}"

if [[ "$IPC_MODE" -eq 1 ]]; then
  HEADERS_DIR="$REPO_ROOT/modules/ipc/include"
  DEFAULT_BASELINE="$REPO_ROOT/tests/abi/baseline/libsluice_ipc_1_2_${HOST_ARCH}.xml"
  EXACT_BASELINE="$DEFAULT_BASELINE"
  GA_BASELINE=""
  SUPP_FILE="${SLUICE_ABIDIFF_SUPP:-$REPO_ROOT/tests/abi/abidiff_ipc.supp}"
  COMPAT_1_0_SUPP=""
  ABI_LABEL="SLUICE_IPC_1.2"
else
  HEADERS_DIR="$REPO_ROOT/include"
  GA_BASELINE="$REPO_ROOT/tests/abi/baseline/libsluice_1_0_ga_${HOST_ARCH}.xml"
  EXACT_BASELINE="$REPO_ROOT/tests/abi/baseline/libsluice_1_10_${HOST_ARCH}.xml"
  DEFAULT_BASELINE="$GA_BASELINE"
  SUPP_FILE="${SLUICE_ABIDIFF_SUPP:-$REPO_ROOT/tests/abi/abidiff.supp}"
  COMPAT_1_0_SUPP="$REPO_ROOT/tests/abi/abidiff_1_0_compat.supp"
  ABI_LABEL="SLUICE_1.0..1.10"
fi

usage() {
  cat >&2 <<EOF
Usage:
  $0 [--ipc] --generate-baseline <candidate.so> [out.xml]
  $0 [--require-baseline] --dual-gate <libsluice.so>
  $0 [--ipc] [--require-baseline] <candidate.so>
  $0 [--ipc] <baseline.so|baseline.xml> <candidate.so> [abidiff.supp]
EOF
  exit 2
}

if [[ $# -lt 1 ]]; then
  usage
fi

is_xml_or_abi() {
  case "$1" in
    *.xml|*.abi) return 0 ;;
    *) return 1 ;;
  esac
}

run_abidiff() {
  local baseline="$1"
  local candidate="$2"
  local supp="$3"
  local extra_args="${4:-}"
  local use_compat_1_0="${5:-0}"

  if [[ ! -f "$baseline" ]]; then
    echo "ERROR: baseline not found: $baseline" >&2
    exit 2
  fi
  if [[ ! -f "$candidate" ]]; then
    echo "ERROR: candidate not found: $candidate" >&2
    exit 2
  fi
  if [[ ! -f "$supp" ]]; then
    echo "ERROR: suppression file not found: $supp" >&2
    exit 2
  fi

  if ! command -v abidiff >/dev/null 2>&1; then
    echo "SKIP: abidiff (abigail-tools) not installed in PATH." >&2
    return 0
  fi

  local abidiff_args=(
    --suppressions "$supp"
    --drop-private-types
  )

  # Only apply v1.0.0 GA trailing struct_size extension suppression for Core
  # backward-compat checks against libsluice_1_0_ga_*.xml with --no-added-syms;
  # NEVER for exact SLUICE_1.10 or libsluice_ipc 1.2 gates.
  if [[ "$IPC_MODE" -eq 0 && -n "$COMPAT_1_0_SUPP" ]]; then
    if [[ "$use_compat_1_0" -eq 1 ]] || \
       [[ "$(basename "$baseline")" == libsluice_1_0_ga_*.xml && " $extra_args " == *" --no-added-syms "* ]]; then
      if [[ ! -f "$COMPAT_1_0_SUPP" ]]; then
        echo "ERROR: v1.0.0 GA compat suppression file not found: $COMPAT_1_0_SUPP" >&2
        exit 2
      fi
      abidiff_args+=(--suppressions "$COMPAT_1_0_SUPP")
    fi
  fi

  if [[ -n "$extra_args" ]]; then
    local _extra_abidiff_args=()
    read -r -a _extra_abidiff_args <<< "$extra_args"
    if [[ ${#_extra_abidiff_args[@]} -gt 0 ]]; then
      abidiff_args+=("${_extra_abidiff_args[@]}")
    fi
  fi

  # Only pass --headers-dir1/--headers-dir2 for .so-vs-.so comparisons.
  # XML baselines generated with `abidw --no-show-locs` omit filepath attributes,
  # and passing --headers-dir2 against an XML baseline causes abidiff 2.4+ to
  # filter out public struct layout changes.
  if ! is_xml_or_abi "$baseline" && ! is_xml_or_abi "$candidate"; then
    abidiff_args+=(--headers-dir1 "$HEADERS_DIR" --headers-dir2 "$HEADERS_DIR")
  fi

  abidiff "${abidiff_args[@]}" "$baseline" "$candidate"
}

if [[ "$1" == "--dual-gate" ]]; then
  if [[ "$IPC_MODE" -eq 1 || $# -ne 2 ]]; then
    usage
  fi
  CANDIDATE="$2"
  if [[ ! -f "$EXACT_BASELINE" ]]; then
    if [[ "$REQUIRE_BASELINE" -eq 1 ]]; then
      echo "ERROR: missing required $ABI_LABEL exact baseline for host arch '$HOST_ARCH': $EXACT_BASELINE" >&2
      exit 2
    fi
    echo "SKIP: missing ${HOST_ARCH} baseline: $EXACT_BASELINE" >&2
    exit 0
  fi
  if ! command -v abidiff >/dev/null 2>&1; then
    echo "SKIP: abidiff (abigail-tools) not installed in PATH." >&2
    exit 0
  fi
  if [[ -f "$GA_BASELINE" ]]; then
    echo "=== [ABI Dual-Gate 1/2] Backward-compat vs v1.0.0 GA (${HOST_ARCH}, --no-added-syms) ==="
    run_abidiff "$GA_BASELINE" "$CANDIDATE" "$SUPP_FILE" "--no-added-syms${SLUICE_ABIDIFF_EXTRA_ARGS:+ $SLUICE_ABIDIFF_EXTRA_ARGS}" 1
    echo "=== [ABI Dual-Gate 2/2] Exact lock vs SLUICE_1.10 (${HOST_ARCH}, strict 102 symbols) ==="
    run_abidiff "$EXACT_BASELINE" "$CANDIDATE" "$SUPP_FILE" "${SLUICE_ABIDIFF_EXTRA_ARGS:-}" 0
    echo "PASS: Core ABI dual-gate passed (${HOST_ARCH}: 1.0 GA backward-compat + 1.10 exact lock)"
  else
    echo "NOTE: no historical v1.0.0 GA baseline for ${HOST_ARCH} ($GA_BASELINE); skipping Step 1 and running SLUICE_1.10 exact lock." >&2
    echo "=== [ABI Dual-Gate 2/2] Exact lock vs SLUICE_1.10 (${HOST_ARCH}, strict 102 symbols) ==="
    run_abidiff "$EXACT_BASELINE" "$CANDIDATE" "$SUPP_FILE" "${SLUICE_ABIDIFF_EXTRA_ARGS:-}" 0
    echo "PASS: Core ABI exact-lock gate passed (${HOST_ARCH}: 1.10 exact lock; no historical 1.0 GA baseline)"
  fi
  exit 0
fi

if [[ "$1" == "--generate-baseline" ]]; then
  if [[ $# -lt 2 || $# -gt 3 ]]; then
    usage
  fi
  CANDIDATE="$2"
  if [[ "$IPC_MODE" -eq 1 ]]; then
    OUT_XML="${3:-$DEFAULT_BASELINE}"
  else
    OUT_XML="${3:-$EXACT_BASELINE}"
  fi
  if [[ ! -f "$CANDIDATE" ]]; then
    echo "ERROR: candidate not found: $CANDIDATE" >&2
    exit 2
  fi
  if ! command -v abidw >/dev/null 2>&1; then
    echo "ERROR: abidw (abigail-tools) not installed in PATH." >&2
    exit 2
  fi
  mkdir -p "$(dirname "$OUT_XML")"
  abidw \
    --headers-dir "$HEADERS_DIR" \
    --drop-private-types \
    --no-corpus-path \
    --no-comp-dir-path \
    --no-show-locs \
    --out-file "$OUT_XML" \
    "$CANDIDATE"
  # abidw 2.x still emits absolute or out-of-tree relative source paths in <abi-instr path='...'>;
  # strip the repo root prefix (including leading ../ traversals) so committed baselines stay machine-independent.
  python3 - "$OUT_XML" "$REPO_ROOT" <<'PY'
import re, sys
path, repo_root = sys.argv[1], sys.argv[2].rstrip("/")
stripped_no_lead = repo_root.lstrip("/")
pattern = re.compile(
    r"""(path=['"])(?:\.\./)*""" + re.escape(stripped_no_lead) + r"/"
)
pattern_abs = re.compile(
    r"""(path=['"])""" + re.escape(repo_root) + r"/"
)
with open(path, "r", encoding="utf-8") as f:
    text = f.read()
text = pattern_abs.sub(r"\1", text)
text = pattern.sub(r"\1", text)
with open(path, "w", encoding="utf-8") as f:
    f.write(text)
PY
  echo "Generated ABI baseline: $OUT_XML"
  exit 0
fi

if [[ $# -eq 1 ]]; then
  if [[ "$IPC_MODE" -eq 1 ]]; then
    BASELINE="$DEFAULT_BASELINE"
  elif [[ -f "$DEFAULT_BASELINE" ]]; then
    BASELINE="$DEFAULT_BASELINE"
  else
    BASELINE="$EXACT_BASELINE"
  fi
  if [[ ! -f "$BASELINE" ]]; then
    if [[ "$REQUIRE_BASELINE" -eq 1 ]]; then
      echo "ERROR: missing required $ABI_LABEL baseline for host arch '$HOST_ARCH': $BASELINE" >&2
      exit 2
    fi
    echo "SKIP: missing ${HOST_ARCH} baseline: $BASELINE (pass an explicit baseline path or --require-baseline)." >&2
    exit 0
  fi
  CANDIDATE="$1"
elif [[ $# -ge 2 && $# -le 3 ]]; then
  BASELINE="$1"
  CANDIDATE="$2"
  if [[ $# -eq 3 ]]; then
    SUPP_FILE="$3"
  fi
else
  usage
fi

run_abidiff "$BASELINE" "$CANDIDATE" "$SUPP_FILE" "${SLUICE_ABIDIFF_EXTRA_ARGS:-}"
