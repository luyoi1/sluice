#!/usr/bin/env bash
set -euo pipefail

# Lightweight libabigail structural ABI diff wrapper for libsluice.so.1.
# Compares a baseline .so or .abi XML against the candidate shared library
# using tests/abi/abidiff.supp. Fails closed if baseline/candidate are missing.

SCRIPT_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
REPO_ROOT="$(cd "$SCRIPT_DIR/../.." && pwd)"
DEFAULT_BASELINE="$REPO_ROOT/tests/abi/baseline/libsluice_1_0_ga_x86_64.xml"
SUPP_FILE="${SLUICE_ABIDIFF_SUPP:-$REPO_ROOT/tests/abi/abidiff.supp}"

usage() {
  cat >&2 <<EOF
Usage:
  $0 --generate-baseline <candidate.so> [out.xml]
  $0 <candidate.so>
  $0 <baseline.so|baseline.xml> <candidate.so> [abidiff.supp]
EOF
  exit 2
}

if [[ $# -lt 1 ]]; then
  usage
fi

if [[ "$1" == "--generate-baseline" ]]; then
  if [[ $# -lt 2 || $# -gt 3 ]]; then
    usage
  fi
  CANDIDATE="$2"
  OUT_XML="${3:-$DEFAULT_BASELINE}"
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
    --headers-dir "$REPO_ROOT/include" \
    --drop-private-types \
    --no-corpus-path \
    --no-comp-dir-path \
    --no-show-locs \
    --out-file "$OUT_XML" \
    "$CANDIDATE"
  # abidw 2.2 still emits absolute source paths in <abi-instr path='...'>;
  # strip the repo root prefix so committed baselines stay machine-independent.
  python3 - "$OUT_XML" "$REPO_ROOT/" <<'PY'
import sys
path, prefix = sys.argv[1], sys.argv[2]
with open(path, "r", encoding="utf-8") as f:
    text = f.read()
text = text.replace(f"path='{prefix}", "path='").replace(f'path="{prefix}', 'path="')
with open(path, "w", encoding="utf-8") as f:
    f.write(text)
PY
  echo "Generated ABI baseline: $OUT_XML"
  exit 0
fi

if [[ $# -eq 1 ]]; then
  HOST_ARCH="$(uname -m)"
  if [[ "$HOST_ARCH" != "x86_64" && "$HOST_ARCH" != "amd64" ]]; then
    echo "SKIP: default SLUICE_1.8 baseline is x86_64-only (host arch: $HOST_ARCH); pass an explicit baseline path." >&2
    exit 0
  fi
  BASELINE="$DEFAULT_BASELINE"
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

if [[ ! -f "$BASELINE" ]]; then
  echo "ERROR: baseline not found: $BASELINE" >&2
  exit 2
fi
if [[ ! -f "$CANDIDATE" ]]; then
  echo "ERROR: candidate not found: $CANDIDATE" >&2
  exit 2
fi
if [[ ! -f "$SUPP_FILE" ]]; then
  echo "ERROR: suppression file not found: $SUPP_FILE" >&2
  exit 2
fi

if ! command -v abidiff >/dev/null 2>&1; then
  echo "SKIP: abidiff (abigail-tools) not installed in PATH." >&2
  exit 0
fi

ABIDIFF_ARGS=(
  --suppressions "$SUPP_FILE"
  --drop-private-types
)
if [[ -n "${SLUICE_ABIDIFF_EXTRA_ARGS:-}" ]]; then
  read -r -a _extra_abidiff_args <<< "$SLUICE_ABIDIFF_EXTRA_ARGS"
  ABIDIFF_ARGS+=("${_extra_abidiff_args[@]}")
fi
case "$BASELINE" in
  *.xml|*.abi) ;;
  *) ABIDIFF_ARGS+=(--headers-dir1 "$REPO_ROOT/include") ;;
esac
case "$CANDIDATE" in
  *.xml|*.abi) ;;
  *) ABIDIFF_ARGS+=(--headers-dir2 "$REPO_ROOT/include") ;;
esac

abidiff "${ABIDIFF_ARGS[@]}" "$BASELINE" "$CANDIDATE"
