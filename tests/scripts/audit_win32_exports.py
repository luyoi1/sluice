#!/usr/bin/env python3
"""Audit `dumpbin /EXPORTS` output for Windows sluice.dll against exports_whitelist.txt.

Verifies:
  - Header reports `number of functions == number of names == len(whitelist)`.
  - Every non-empty line in the export table is a strict 4-column named export row.
  - Any `[NONAME]` / ordinal-only export or unrecognized table line fails non-zero.
  - No duplicate ordinals, no duplicate names, and no `sluice_test_*` leaks.
  - Exact set equality against `cmake/exports_whitelist.txt`.

Never relies on Python `assert` (safe under `python -O`).
"""

from __future__ import annotations

import argparse
import pathlib
import re
import sys
from typing import List, Optional, Tuple


class AuditError(RuntimeError):
    """Raised when dumpbin export audit fails."""


_RE_NUM_FUNCS = re.compile(r"^\s*(\d+)\s+number of functions\s*$")
_RE_NUM_NAMES = re.compile(r"^\s*(\d+)\s+number of names\s*$")
_RE_TABLE_HEADER = re.compile(r"^\s*ordinal\s+hint\s+RVA\s+name\s*$")
_RE_SUMMARY = re.compile(r"^\s*Summary\s*$")
_RE_EXPORT_ROW = re.compile(
    r"^\s*(\d+)\s+([0-9A-Fa-f]+)\s+([0-9A-Fa-f]+)\s+([A-Za-z_][A-Za-z0-9_]*)(?:\s+=\s+\S+)?\s*$"
)
_RE_OBJDUMP_NUM_IN = re.compile(r"^\s*Number in:\s*$")
_RE_OBJDUMP_EAT_COUNT = re.compile(r"^\s*Export Address Table\s+([0-9A-Fa-f]+)\s*$")
_RE_OBJDUMP_NAME_COUNT = re.compile(r"^\s*\[Name Pointer/Ordinal\] Table\s+([0-9A-Fa-f]+)\s*$")
_RE_OBJDUMP_EAT_HEADER = re.compile(r"^\s*Export Address Table\s+--\s+Ordinal Base\s+\d+\s*$")
_RE_OBJDUMP_EAT_COL_HEADER = re.compile(
    r"^\s*Ordinal\s+(?:Address|RVA)\s+Type\s*$", re.IGNORECASE
)
_RE_OBJDUMP_EAT_ROW = re.compile(
    r"^\s*\[\s*(\d+)\]\s+\+base\[\s*(\d+)\]\s+([0-9A-Fa-f]+)\s+(?:Export RVA|Forwarder RVA\b.*|--\s*\(unused\))\s*$"
)
_RE_OBJDUMP_OTHER_BRACKET_HEADER = re.compile(r"^\s*\[[A-Za-z][^\]]*\]\s+Table\b.*$")
_RE_OBJDUMP_NAME_HEADER = re.compile(
    r"^\s*\[Ordinal/Name Pointer\] Table(?:\s+--\s+\S.*)?\s*$"
)
_RE_OBJDUMP_NAME_COL_HEADER = re.compile(
    r"^\s*Ordinal\s+(?:Hint\s+)?Name(?:\s+Pointer)?\s*$", re.IGNORECASE
)
_RE_OBJDUMP_NAME_ROW = re.compile(
    r"^\s*\[\s*(?P<ord>\d+)\](?:\s+\+base\[\s*\d+\](?:\s+[0-9A-Fa-f]+)?)?\s+(?P<name>[A-Za-z_][A-Za-z0-9_]*)\s*$"
)


def load_whitelist(path: pathlib.Path) -> List[str]:
    if not path.is_file():
        raise AuditError(f"whitelist not found: {path}")
    names: List[str] = []
    seen = set()
    for raw in path.read_text(encoding="utf-8").splitlines():
        stripped = raw.strip()
        if not stripped or stripped.startswith("#"):
            continue
        sym = stripped.split()[0]
        if sym in seen:
            raise AuditError(f"duplicate symbol in whitelist: {sym}")
        seen.add(sym)
        names.append(sym)
    if not names:
        raise AuditError(f"whitelist is empty: {path}")
    return sorted(names)


def audit_dumpbin_text(text: str, whitelist: List[str]) -> Tuple[int, List[str]]:
    num_functions: Optional[int] = None
    num_names: Optional[int] = None
    saw_header = False
    in_table = False

    ordinals = set()
    actual_names: List[str] = []
    seen_names = set()

    for lineno, line in enumerate(text.splitlines(), start=1):
        if not in_table:
            m_fn = _RE_NUM_FUNCS.match(line)
            if m_fn:
                num_functions = int(m_fn.group(1))
                continue
            m_nm = _RE_NUM_NAMES.match(line)
            if m_nm:
                num_names = int(m_nm.group(1))
                continue
            if _RE_TABLE_HEADER.match(line):
                saw_header = True
                in_table = True
                continue
            continue

        if _RE_SUMMARY.match(line):
            in_table = False
            break

        if not line.strip():
            continue

        if "[NONAME]" in line:
            raise AuditError(
                f"line {lineno}: ordinal-only [NONAME] export detected: {line.strip()}"
            )

        m_row = _RE_EXPORT_ROW.match(line)
        if not m_row:
            raise AuditError(
                f"line {lineno}: unrecognized export table line: {line.strip()}"
            )

        ordinal = int(m_row.group(1))
        sym_name = m_row.group(4)

        if ordinal in ordinals:
            raise AuditError(f"line {lineno}: duplicate ordinal {ordinal}")
        ordinals.add(ordinal)

        if sym_name in seen_names:
            raise AuditError(f"line {lineno}: duplicate exported symbol {sym_name}")
        seen_names.add(sym_name)

        if sym_name.startswith("sluice_test_"):
            raise AuditError(f"line {lineno}: forbidden test hook exported: {sym_name}")

        actual_names.append(sym_name)

    if not saw_header:
        raise AuditError("missing 'ordinal hint RVA name' export table header")

    expected_count = len(whitelist)
    if num_functions is None or num_names is None:
        raise AuditError(
            f"missing header counts (number of functions={num_functions}, number of names={num_names})"
        )

    if num_functions != expected_count or num_names != expected_count:
        raise AuditError(
            f"header count mismatch: number of functions={num_functions}, "
            f"number of names={num_names}, expected={expected_count}"
        )

    if len(ordinals) != num_functions or len(actual_names) != num_names:
        raise AuditError(
            f"parsed row count mismatch: ordinals={len(ordinals)}, "
            f"names={len(actual_names)}, header=({num_functions}, {num_names})"
        )

    actual_sorted = sorted(actual_names)
    if actual_sorted != whitelist:
        extra = sorted(set(actual_sorted) - set(whitelist))
        missing = sorted(set(whitelist) - set(actual_sorted))
        raise AuditError(f"export set mismatch: extra={extra}, missing={missing}")

    return len(actual_sorted), actual_sorted


def audit_mingw_objdump_text(text: str, whitelist: List[str]) -> Tuple[int, List[str]]:
    """Audit GNU binutils `objdump -p <dll>` PE export tables against whitelist.

    Verifies:
      - `Number in:` reports `Export Address Table == [Name Pointer/Ordinal] Table == len(whitelist)`.
      - Every non-zero RVA entry in `Export Address Table -- Ordinal Base` maps 1-to-1 to a named
        export in `[Ordinal/Name Pointer] Table` (rejects extra NONAME ordinal-only EAT exports).
      - No duplicate EAT indices, no duplicate names, no `sluice_test_*` leaks, exact whitelist match.
    """
    num_functions: Optional[int] = None
    num_names: Optional[int] = None
    saw_number_in = False
    saw_eat_header = False
    saw_eat_col_header = False
    saw_name_header = False
    saw_name_col_header = False

    state = "scan"  # scan | number_in | eat | names
    eat_seen_indices = set()
    eat_nonzero_indices = set()
    named_ordinals = set()
    actual_names: List[str] = []
    seen_names = set()

    for lineno, line in enumerate(text.splitlines(), start=1):
        if _RE_OBJDUMP_NUM_IN.match(line):
            saw_number_in = True
            state = "number_in"
            continue
        if _RE_OBJDUMP_EAT_HEADER.match(line):
            saw_eat_header = True
            saw_eat_col_header = False
            state = "eat"
            continue
        if _RE_OBJDUMP_NAME_HEADER.match(line):
            saw_name_header = True
            saw_name_col_header = False
            state = "names"
            continue

        if state == "number_in":
            if not line.strip():
                state = "scan"
                continue
            m_eat = _RE_OBJDUMP_EAT_COUNT.match(line)
            if m_eat:
                num_functions = int(m_eat.group(1), 16)
                continue
            m_nm = _RE_OBJDUMP_NAME_COUNT.match(line)
            if m_nm:
                num_names = int(m_nm.group(1), 16)
                continue
            state = "scan"
            continue

        if state == "eat":
            # Keep state == "eat" across blank lines until the next explicit section header
            # (e.g. `[Ordinal/Name Pointer] Table` or another `[...] Table` header) so stray
            # EAT rows separated by blank lines cannot slip past the audit.
            if not line.strip():
                continue
            if not eat_seen_indices and not saw_eat_col_header and _RE_OBJDUMP_EAT_COL_HEADER.match(line):
                saw_eat_col_header = True
                continue
            if _RE_OBJDUMP_OTHER_BRACKET_HEADER.match(line):
                state = "scan"
                continue
            m_row = _RE_OBJDUMP_EAT_ROW.match(line)
            if not m_row:
                raise AuditError(f"line {lineno}: unrecognized objdump EAT row: {line.strip()}")
            eat_idx = int(m_row.group(1))
            rva_val = int(m_row.group(3), 16)
            if eat_idx in eat_seen_indices:
                raise AuditError(f"line {lineno}: duplicate objdump EAT index {eat_idx}")
            eat_seen_indices.add(eat_idx)
            if rva_val != 0:
                eat_nonzero_indices.add(eat_idx)
            continue

        if state == "names":
            if not line.strip():
                state = "scan"
                continue
            if not named_ordinals and not saw_name_col_header and _RE_OBJDUMP_NAME_COL_HEADER.match(line):
                saw_name_col_header = True
                continue
            m_row = _RE_OBJDUMP_NAME_ROW.match(line)
            if not m_row:
                raise AuditError(f"line {lineno}: unrecognized objdump name row: {line.strip()}")
            ord_idx = int(m_row.group("ord"))
            sym_name = m_row.group("name")
            if ord_idx in named_ordinals:
                raise AuditError(f"line {lineno}: duplicate objdump ordinal index {ord_idx}")
            named_ordinals.add(ord_idx)
            if sym_name in seen_names:
                raise AuditError(f"line {lineno}: duplicate objdump exported symbol {sym_name}")
            seen_names.add(sym_name)
            if sym_name.startswith("sluice_test_"):
                raise AuditError(f"line {lineno}: forbidden test hook exported: {sym_name}")
            actual_names.append(sym_name)
            continue

    if not saw_number_in or not saw_eat_header or not saw_name_header:
        raise AuditError(
            f"missing objdump export section(s) (number_in={saw_number_in}, "
            f"eat={saw_eat_header}, names={saw_name_header})"
        )

    expected_count = len(whitelist)
    if num_functions is None or num_names is None:
        raise AuditError(
            f"missing objdump header counts (eat={num_functions}, names={num_names})"
        )
    if num_functions != expected_count or num_names != expected_count:
        raise AuditError(
            f"objdump header count mismatch: eat={num_functions}, names={num_names}, "
            f"expected={expected_count}"
        )
    bad_eat_indices = sorted(idx for idx in eat_seen_indices if idx < 0 or idx >= num_functions)
    if bad_eat_indices:
        raise AuditError(
            f"objdump EAT index out of bounds [0, {num_functions}): {bad_eat_indices}"
        )
    bad_name_indices = sorted(idx for idx in named_ordinals if idx < 0 or idx >= num_functions)
    if bad_name_indices:
        raise AuditError(
            f"objdump Name table ordinal index out of bounds [0, {num_functions}): {bad_name_indices}"
        )
    if len(eat_nonzero_indices) != expected_count:
        raise AuditError(
            f"objdump non-zero EAT entry count mismatch: actual={len(eat_nonzero_indices)}, "
            f"expected={expected_count}"
        )
    if named_ordinals != eat_nonzero_indices:
        unnamed = sorted(eat_nonzero_indices - named_ordinals)
        dangling = sorted(named_ordinals - eat_nonzero_indices)
        raise AuditError(
            f"objdump EAT vs Name table mismatch (ordinal-only NONAME exports?): "
            f"unnamed_eat_indices={unnamed}, dangling_name_indices={dangling}"
        )

    actual_sorted = sorted(actual_names)
    if actual_sorted != whitelist:
        extra = sorted(set(actual_sorted) - set(whitelist))
        missing = sorted(set(whitelist) - set(actual_sorted))
        raise AuditError(f"objdump export set mismatch: extra={extra}, missing={missing}")

    return len(actual_sorted), actual_sorted


def _build_synthetic_dumpbin(
    names: List[str],
    num_functions: Optional[int] = None,
    num_names: Optional[int] = None,
    extra_rows: Optional[List[str]] = None,
) -> str:
    nf = len(names) if num_functions is None else num_functions
    nn = len(names) if num_names is None else num_names
    lines = [
        "Microsoft (R) COFF/PE Dumper Version 14.40.33811.0",
        "Dump of file sluice.dll",
        "File Type: DLL",
        "  Section contains the following exports for sluice.dll",
        f"          {nf} number of functions",
        f"          {nn} number of names",
        "",
        "    ordinal hint RVA      name",
        "",
    ]
    for idx, sym in enumerate(names):
        lines.append(f"        {idx + 1:3d}   {idx:2X} {0x00001000 + idx * 16:08X} {sym}")
    if extra_rows:
        lines.extend(extra_rows)
    lines.extend(["", "  Summary", "", "        1000 .text"])
    return "\n".join(lines) + "\n"


def run_self_test(whitelist_path: pathlib.Path) -> int:
    whitelist = load_whitelist(whitelist_path)

    # Case 1: valid 64-symbol whitelist table must pass.
    valid_text = _build_synthetic_dumpbin(whitelist)
    count, _ = audit_dumpbin_text(valid_text, whitelist)
    if count != len(whitelist):
        print(f"[FAIL] self-test case 1: expected {len(whitelist)}, got {count}", file=sys.stderr)
        return 1

    # Case 2: extra ordinal-only [NONAME] row must fail.
    noname_text = _build_synthetic_dumpbin(
        whitelist,
        num_functions=len(whitelist) + 1,
        num_names=len(whitelist),
        extra_rows=[f"        {len(whitelist) + 1:3d}      00001000 [NONAME]"],
    )
    try:
        audit_dumpbin_text(noname_text, whitelist)
        print("[FAIL] self-test case 2: [NONAME] ordinal-only export was not rejected", file=sys.stderr)
        return 1
    except AuditError:
        pass

    # Case 3: extra named test hook export must fail.
    hook_text = _build_synthetic_dumpbin(
        whitelist + ["sluice_test_monotonic_now_ms"],
        num_functions=len(whitelist) + 1,
        num_names=len(whitelist) + 1,
    )
    try:
        audit_dumpbin_text(hook_text, whitelist)
        print("[FAIL] self-test case 3: sluice_test_* export was not rejected", file=sys.stderr)
        return 1
    except AuditError:
        pass

    # Case 4: unrecognized 2-column row inside export table must fail.
    malformed_text = _build_synthetic_dumpbin(
        whitelist,
        num_functions=len(whitelist) + 1,
        num_names=len(whitelist),
        extra_rows=[f"        {len(whitelist) + 1:3d}      00001000"],
    )
    try:
        audit_dumpbin_text(malformed_text, whitelist)
        print("[FAIL] self-test case 4: unrecognized export row was not rejected", file=sys.stderr)
        return 1
    except AuditError:
        pass

    # Case 5: missing symbol must fail.
    missing_text = _build_synthetic_dumpbin(whitelist[:-1])
    try:
        audit_dumpbin_text(missing_text, whitelist)
        print("[FAIL] self-test case 5: missing symbol was not rejected", file=sys.stderr)
        return 1
    except AuditError:
        pass

    # Case 6: corrupted 4th-column token ("43 2A 00001000 slc_op_cancel=typo") must fail.
    if "slc_op_cancel" in whitelist:
        typo_lines = valid_text.splitlines()
        replaced = False
        for i, line in enumerate(typo_lines):
            if line.strip().endswith(" slc_op_cancel"):
                typo_lines[i] = line + "=typo"
                replaced = True
                break
        if not replaced:
            print("[FAIL] self-test case 6: failed to construct slc_op_cancel=typo row", file=sys.stderr)
            return 1
        typo_text = "\n".join(typo_lines) + "\n"
        expected_bad_token = "slc_op_cancel=typo"
    else:
        typo_text = _build_synthetic_dumpbin([f"{whitelist[0]}=typo"] + whitelist[1:])
        expected_bad_token = f"{whitelist[0]}=typo"
    try:
        audit_dumpbin_text(typo_text, whitelist)
        print("[FAIL] self-test case 6: '=typo' symbol suffix was not rejected", file=sys.stderr)
        return 1
    except AuditError as exc:
        if expected_bad_token not in str(exc):
            print(
                f"[FAIL] self-test case 6: unexpected failure reason: {exc}",
                file=sys.stderr,
            )
            return 1

    # Case 7: unexpected trailing garbage after symbol name must fail.
    trailing_lines = valid_text.splitlines()
    replaced_trailing = False
    for i, line in enumerate(trailing_lines):
        if line.strip().endswith(f" {whitelist[0]}"):
            trailing_lines[i] = line + " unexpected_trailing_token"
            replaced_trailing = True
            break
    if not replaced_trailing:
        print("[FAIL] self-test case 7: failed to construct trailing-token row", file=sys.stderr)
        return 1
    trailing_text = "\n".join(trailing_lines) + "\n"
    try:
        audit_dumpbin_text(trailing_text, whitelist)
        print("[FAIL] self-test case 7: trailing garbage after symbol name was not rejected", file=sys.stderr)
        return 1
    except AuditError:
        pass

    def _build_synthetic_objdump(
        names: List[str],
        num_functions: Optional[int] = None,
        num_names: Optional[int] = None,
        extra_eat_rows: Optional[List[str]] = None,
        eat_col_header: Optional[str] = None,
        name_header: str = "[Ordinal/Name Pointer] Table",
        name_col_header: Optional[str] = None,
        name_row_with_base: bool = False,
        indices: Optional[List[int]] = None,
        extra_name_rows: Optional[List[str]] = None,
    ) -> str:
        nf = len(names) if num_functions is None else num_functions
        nn = len(names) if num_names is None else num_names
        row_indices = list(range(len(names))) if indices is None else indices
        lines = [
            "build-mingw/libsluice.dll:     file format pei-x86-64",
            "",
            "Number in:",
            f"\tExport Address Table \t\t{nf:08x}",
            f"\t[Name Pointer/Ordinal] Table\t{nn:08x}",
            "",
            "Table Addresses",
            "\tExport Address Table \t\t00001000",
            "\tName Pointer Table \t\t00002000",
            "\tOrdinal Table \t\t\t00003000",
            "",
            "Export Address Table -- Ordinal Base 1",
        ]
        if eat_col_header is not None:
            lines.append(eat_col_header)
        for idx in row_indices:
            lines.append(f"\t[{idx:4d}] +base[{idx + 1:4d}] {0x1000 + idx * 16:04x} Export RVA")
        if extra_eat_rows:
            lines.extend(extra_eat_rows)
        lines.extend(["", name_header])
        if name_col_header is not None:
            lines.append(name_col_header)
        for hint_idx, (idx, sym) in enumerate(zip(row_indices, names)):
            if name_row_with_base:
                lines.append(f"\t[{idx:4d}] +base[{idx + 1:4d}]  {hint_idx:04x}  {sym}")
            else:
                lines.append(f"\t[{idx:4d}] {sym}")
        if extra_name_rows:
            lines.extend(extra_name_rows)
        lines.append("")
        return "\n".join(lines)

    # Case 8: valid 64-symbol MinGW objdump -p output must pass.
    valid_objdump = _build_synthetic_objdump(whitelist)
    obj_count, _ = audit_mingw_objdump_text(valid_objdump, whitelist)
    if obj_count != len(whitelist):
        print(f"[FAIL] self-test case 8: expected {len(whitelist)}, got {obj_count}", file=sys.stderr)
        return 1

    # Case 9: extra non-zero EAT entry (ordinal-only NONAME export) in MinGW objdump -p must fail.
    extra_idx = len(whitelist)
    noname_objdump = _build_synthetic_objdump(
        whitelist,
        num_functions=len(whitelist) + 1,
        num_names=len(whitelist),
        extra_eat_rows=[f"\t[{extra_idx:4d}] +base[{extra_idx + 1:4d}] 9000 Export RVA"],
    )
    try:
        audit_mingw_objdump_text(noname_objdump, whitelist)
        print("[FAIL] self-test case 9: extra non-zero MinGW EAT entry was not rejected", file=sys.stderr)
        return 1
    except AuditError:
        pass

    # Case 10: spoofed header count matching 64 but extra non-zero EAT row present must also fail.
    spoof_objdump = _build_synthetic_objdump(
        whitelist,
        num_functions=len(whitelist),
        num_names=len(whitelist),
        extra_eat_rows=[f"\t[{extra_idx:4d}] +base[{extra_idx + 1:4d}] 9000 Export RVA"],
    )
    try:
        audit_mingw_objdump_text(spoof_objdump, whitelist)
        print("[FAIL] self-test case 10: extra non-zero EAT row with spoofed header was not rejected", file=sys.stderr)
        return 1
    except AuditError:
        pass

    # Case 11: valid GNU objdump -p with EAT column header, suffixed name header, and +base/hint rows must pass.
    col_header_objdump = _build_synthetic_objdump(
        whitelist,
        eat_col_header="\tOrdinal  Address  Type",
        name_header="[Ordinal/Name Pointer] Table -- Ordinal Base 1",
        name_row_with_base=True,
    )
    col_count, _ = audit_mingw_objdump_text(col_header_objdump, whitelist)
    if col_count != len(whitelist):
        print(f"[FAIL] self-test case 11: expected {len(whitelist)}, got {col_count}", file=sys.stderr)
        return 1

    # Case 12: out-of-bounds 0-based index (last pair 63 -> 64 when num_functions == 64) must fail.
    oob_indices = list(range(len(whitelist)))
    oob_indices[-1] = len(whitelist)
    oob_objdump = _build_synthetic_objdump(
        whitelist,
        num_functions=len(whitelist),
        num_names=len(whitelist),
        eat_col_header="\tOrdinal  Address  Type",
        name_header="[Ordinal/Name Pointer] Table -- Ordinal Base 1",
        name_row_with_base=True,
        indices=oob_indices,
    )
    try:
        audit_mingw_objdump_text(oob_objdump, whitelist)
        print("[FAIL] self-test case 12: out-of-bounds EAT/Name index (>= num_functions) was not rejected", file=sys.stderr)
        return 1
    except AuditError:
        pass

    # Case 13: stray EAT row after a blank line before [Ordinal/Name Pointer] Table must fail.
    stray_after_blank_objdump = _build_synthetic_objdump(
        whitelist,
        num_functions=len(whitelist),
        num_names=len(whitelist),
        extra_eat_rows=["", f"\t[{extra_idx:4d}] +base[{extra_idx + 1:4d}] 9000 Export RVA"],
    )
    try:
        audit_mingw_objdump_text(stray_after_blank_objdump, whitelist)
        print("[FAIL] self-test case 13: stray EAT row after blank line was not rejected", file=sys.stderr)
        return 1
    except AuditError:
        pass

    # Case 14: malformed +base/hint name row or misplaced EAT column header must fail.
    bad_name_objdump = _build_synthetic_objdump(
        whitelist[:-1],
        num_functions=len(whitelist),
        num_names=len(whitelist),
        eat_col_header="\tOrdinal  Address  Type",
        name_header="[Ordinal/Name Pointer] Table -- Ordinal Base 1",
        name_row_with_base=True,
        extra_name_rows=[f"\t[{len(whitelist) - 1:4d}] +base[{len(whitelist):4d}]  003f  {whitelist[-1]} garbage"],
    )
    try:
        audit_mingw_objdump_text(bad_name_objdump, whitelist)
        print("[FAIL] self-test case 14a: malformed +base/hint name row was not rejected", file=sys.stderr)
        return 1
    except AuditError:
        pass

    misplaced_col_objdump = _build_synthetic_objdump(
        whitelist,
        eat_col_header="\tOrdinal  Address  Type",
        extra_eat_rows=["\tOrdinal  Address  Type"],
    )
    try:
        audit_mingw_objdump_text(misplaced_col_objdump, whitelist)
        print("[FAIL] self-test case 14b: misplaced EAT column header after data row was not rejected", file=sys.stderr)
        return 1
    except AuditError:
        pass

    print(f"[PASS] audit_win32_exports self-test (14/14 cases, whitelist={len(whitelist)} symbols)")
    return 0


def main(argv: List[str]) -> int:
    parser = argparse.ArgumentParser(
        description="Audit dumpbin /EXPORTS or MinGW objdump -p output against Sluice's exports_whitelist.txt."
    )
    parser.add_argument(
        "--self-test",
        action="store_true",
        help="Run built-in positive and negative control self-tests (dumpbin + MinGW objdump).",
    )
    parser.add_argument(
        "--format",
        choices=("dumpbin", "objdump"),
        default="dumpbin",
        help="Input dump format: 'dumpbin' (MSVC dumpbin /EXPORTS, default) or 'objdump' (MinGW objdump -p).",
    )
    parser.add_argument(
        "dumpbin_file",
        nargs="?",
        help="Path to dumpbin /EXPORTS or objdump -p text file (or optional whitelist_file with --self-test).",
    )
    parser.add_argument(
        "whitelist_file",
        nargs="?",
        help="Path to cmake/exports_whitelist.txt.",
    )
    args = parser.parse_args(argv)

    default_wl = pathlib.Path(__file__).resolve().parents[2] / "cmake" / "exports_whitelist.txt"

    if args.self_test:
        if args.whitelist_file is not None:
            parser.error("--self-test accepts at most one optional whitelist_file argument")
        wl_path = pathlib.Path(args.dumpbin_file) if args.dumpbin_file else default_wl
        try:
            return run_self_test(wl_path)
        except AuditError as exc:
            print(f"[FAIL] self-test error: {exc}", file=sys.stderr)
            return 1

    if not args.dumpbin_file or not args.whitelist_file:
        parser.error("dumpbin_file and whitelist_file are required unless --self-test is set")

    dumpbin_path = pathlib.Path(args.dumpbin_file)
    wl_path = pathlib.Path(args.whitelist_file)
    if not dumpbin_path.is_file():
        print(f"[FAIL] export dump file not found: {dumpbin_path}", file=sys.stderr)
        return 1

    try:
        whitelist = load_whitelist(wl_path)
        text = dumpbin_path.read_text(encoding="utf-8", errors="replace")
        if args.format == "objdump":
            count, _ = audit_mingw_objdump_text(text, whitelist)
        else:
            count, _ = audit_dumpbin_text(text, whitelist)
    except AuditError as exc:
        print(f"[FAIL] Win32 DLL export audit ({args.format}) failed: {exc}", file=sys.stderr)
        return 1

    print(
        f"[PASS] Win32 DLL export audit ({args.format}) passed: "
        f"{count} exact whitelisted symbols (0 [NONAME], 0 extras)"
    )
    return 0


if __name__ == "__main__":
    sys.exit(main(sys.argv[1:]))
