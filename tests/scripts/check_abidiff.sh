#!/usr/bin/env bash
set -euo pipefail

# Lightweight libabigail structural ABI diff wrapper for libsluice.so.0.
# Compares a baseline .so or .abi XML against the candidate shared library
# using tests/abi/abidiff.supp. Fails closed if baseline/candidate are missing.

SCRIPT_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
REPO_ROOT="$(cd "$SCRIPT_DIR/../.." && pwd)"
SUPP_FILE="${SLUICE_ABIDIFF_SUPP:-$REPO_ROOT/tests/abi/abidiff.supp}"

if [[ $# -lt 2 ]]; then
  echo "Usage: $0 <baseline.so|baseline.abi> <candidate.so> [abidiff.supp]" >&2
  exit 2
fi

BASELINE="$1"
CANDIDATE="$2"
if [[ $# -ge 3 ]]; then
  SUPP_FILE="$3"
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

abidiff \
  --suppressions "$SUPP_FILE" \
  --drop-private-types \
  --headers-dir1 "$REPO_ROOT/include" \
  --headers-dir2 "$REPO_ROOT/include" \
  "$BASELINE" \
  "$CANDIDATE"
