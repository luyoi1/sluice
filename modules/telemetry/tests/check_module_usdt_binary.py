#!/usr/bin/env python3
"""
Verify zero-writable-global / zero-semaphore USDT invariants for
modules/telemetry/include/sluice/telemetry/module_usdt.hpp and an optional
compiled test binary.

Checks:
1. Static header audit of module_usdt.hpp:
   - No USDT semaphore macros (*_ENABLED, _semaphore, DTRACE_PROBE*_ENABLED).
   - No writable global / static variable declarations.
   - Canonical 13 module probes present (4 sluice_net, 3 sluice_ipc, 2 sluice_control,
     2 sluice_micro, 2 sluice_coro_ext).
2. Binary ELF audit (when --binary is provided on Linux with nm/readelf):
   - nm --defined-only confirms ZERO writable global symbols (B/b/D/d/G/g/S/s/C)
     associated with USDT/semaphore/module providers.
   - readelf -n confirms:
       * When --expect-active 0: ZERO .note.stapsdt entries for sluice_net /
         sluice_ipc / sluice_control / sluice_micro / sluice_coro_ext.
       * When --expect-active 1: ALL 13 canonical probes exist in .note.stapsdt
         with ZERO non-zero Semaphore addresses.
"""

from __future__ import annotations

import argparse
from pathlib import Path
import platform
import re
import shutil
import subprocess
import sys
from typing import Dict, List, Set, Tuple


EXPECTED_MODULE_PROBES: Dict[str, Set[str]] = {
    "sluice_net": {
        "pbuf_enobufs",
        "multishot_fallback",
        "send_zc_notif",
        "tcp_pool_exhausted",
    },
    "sluice_ipc": {
        "slab_alloc_exhausted",
        "slab_orphan_reclaimed",
        "ring_peer_dead",
    },
    "sluice_control": {
        "breaker_tripped",
        "codel_shed",
    },
    "sluice_micro": {
        "post_overloaded",
        "external_help",
    },
    "sluice_coro_ext": {
        "channel_full_reject",
        "scope_cancel_cascade",
    },
}

WRITABLE_NM_TYPES = {"B", "b", "D", "d", "G", "g", "S", "s", "C"}


def strip_cpp_comments(src: str) -> str:
    src = re.sub(r"/\*.*?\*/", "", src, flags=re.DOTALL)
    src = re.sub(r"//[^\n]*", "", src)
    return src


def check_header(header_path: Path) -> List[str]:
    errors: List[str] = []
    if not header_path.is_file():
        return [f"missing header: {header_path}"]

    raw = header_path.read_text(encoding="utf-8")
    code = strip_cpp_comments(raw)

    # 1. Forbid semaphore / *_ENABLED patterns in code
    forbidden = [
        (r"\bSTAP_PROBE[0-9V]*_ENABLED\b", "STAP_PROBE*_ENABLED (semaphore)"),
        (r"\bDTRACE_PROBE[0-9]*_ENABLED\b", "DTRACE_PROBE*_ENABLED (semaphore)"),
        (r"\b_SDT_HAS_SEMAPHORES\b", "_SDT_HAS_SEMAPHORES"),
        (r"_semaphore\b", "*_semaphore symbol"),
    ]
    for pattern, label in forbidden:
        if re.search(pattern, code):
            errors.append(f"{header_path}: forbidden semaphore construct {label}")

    # 2. Forbid non-macro writable globals / static declarations in header
    #    (module_usdt.hpp must be pure preprocessor macros + #include <cstdint>)
    non_pp_lines = []
    in_continuation = False
    for line in code.splitlines():
        stripped = line.strip()
        if in_continuation:
            in_continuation = stripped.endswith("\\")
            continue
        if stripped.startswith("#"):
            in_continuation = stripped.endswith("\\")
            continue
        if stripped:
            non_pp_lines.append(stripped)
    if non_pp_lines:
        errors.append(
            f"{header_path}: unexpected non-preprocessor declarations (expected pure macros, 0 globals): "
            f"{non_pp_lines[:3]}"
        )

    # 3. Verify exact canonical module probes
    found: Dict[str, Set[str]] = {}
    for m in re.finditer(
        r"SLUICE_MODULE_USDT_PROBE([0-4])\s*\(\s*([A-Za-z0-9_]+)\s*,\s*([A-Za-z0-9_]+)",
        code,
    ):
        provider, probe = m.group(2), m.group(3)
        if provider == "provider" and probe == "name":
            continue
        found.setdefault(provider, set()).add(probe)

    if found != EXPECTED_MODULE_PROBES:
        errors.append(
            f"{header_path}: canonical module probe mismatch.\n"
            f"  expected: {EXPECTED_MODULE_PROBES}\n"
            f"  found:    {found}"
        )

    return errors


def check_binary(
    binary_path: Path, expect_active: int, providers: List[str] | None = None
) -> List[str]:
    errors: List[str] = []
    if not binary_path.is_file():
        return [f"missing binary: {binary_path}"]

    if providers:
        unknown = [p for p in providers if p not in EXPECTED_MODULE_PROBES]
        if unknown:
            return [f"unknown --provider value(s): {unknown}"]
        expected_map = {p: EXPECTED_MODULE_PROBES[p] for p in providers}
    else:
        expected_map = EXPECTED_MODULE_PROBES

    if platform.system() != "Linux":
        print(f"SKIP ELF symbol/note audit on non-Linux host ({platform.system()})")
        return []

    nm_bin = shutil.which("nm")
    readelf_bin = shutil.which("readelf")

    if nm_bin is None:
        errors.append("nm not found on PATH on Linux")
    else:
        proc = subprocess.run(
            [nm_bin, "--defined-only", str(binary_path)],
            capture_output=True,
            text=True,
            check=False,
        )
        if proc.returncode != 0:
            errors.append(f"nm failed ({proc.returncode}): {proc.stderr.strip()}")
        else:
            suspicious_re = re.compile(
                r"(semaphore|sluice_net|sluice_ipc|sluice_control|sluice_micro|sluice_coro_ext|usdt)",
                re.IGNORECASE,
            )
            for line in proc.stdout.splitlines():
                parts = line.split()
                if len(parts) < 3:
                    continue
                sym_type, sym_name = parts[-2], parts[-1]
                if sym_type in WRITABLE_NM_TYPES and suspicious_re.search(sym_name):
                    errors.append(
                        f"{binary_path}: forbidden writable USDT/semaphore global symbol: "
                        f"{sym_type} {sym_name}"
                    )

    if readelf_bin is None:
        errors.append("readelf not found on PATH on Linux")
    else:
        proc = subprocess.run(
            [readelf_bin, "-n", str(binary_path)],
            capture_output=True,
            text=True,
            check=False,
        )
        if proc.returncode != 0:
            errors.append(f"readelf -n failed ({proc.returncode}): {proc.stderr.strip()}")
        else:
            notes = proc.stdout
            found_notes: Dict[str, Set[str]] = {}
            cur_provider: str | None = None
            for line in notes.splitlines():
                m_prov = re.search(r"Provider:\s*(\S+)", line)
                if m_prov:
                    cur_provider = m_prov.group(1)
                    continue
                m_name = re.search(r"Name:\s*(\S+)", line)
                if m_name and cur_provider in expected_map:
                    found_notes.setdefault(cur_provider, set()).add(m_name.group(1))
                    continue
                m_sem = re.search(r"Semaphore:\s*(0x[0-9a-fA-F]+)", line)
                if m_sem and cur_provider in expected_map:
                    if int(m_sem.group(1), 16) != 0:
                        errors.append(
                            f"{binary_path}: non-zero USDT semaphore {m_sem.group(1)} "
                            f"for provider {cur_provider}"
                        )

            if expect_active == 0:
                if found_notes:
                    errors.append(
                        f"{binary_path}: expected 0 .note.stapsdt module probes when "
                        f"SLUICE_ENABLE_USDT=OFF, found {found_notes}"
                    )
            else:
                if found_notes != expected_map:
                    errors.append(
                        f"{binary_path}: .note.stapsdt mismatch when SLUICE_ENABLE_USDT=ON.\n"
                        f"  expected: {expected_map}\n"
                        f"  found:    {found_notes}"
                    )

    return errors


def main(argv: List[str]) -> int:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument(
        "--header",
        type=Path,
        default=Path("modules/telemetry/include/sluice/telemetry/module_usdt.hpp"),
        help="Path to module_usdt.hpp",
    )
    parser.add_argument(
        "--binary",
        type=Path,
        default=None,
        help="Optional path to compiled binary or shared library (e.g. libsluice_net.so)",
    )
    parser.add_argument(
        "--provider",
        action="append",
        default=None,
        help="Optional provider filter for --binary (repeatable: sluice_net, sluice_ipc, sluice_control)",
    )
    parser.add_argument(
        "--expect-active",
        type=int,
        choices=(0, 1),
        default=0,
        help="Expected SLUICE_MODULE_USDT_ACTIVE value for --binary (0=OFF, 1=ON)",
    )
    args = parser.parse_args(argv)

    errors: List[str] = []
    errors.extend(check_header(args.header))
    if args.binary is not None:
        errors.extend(check_binary(args.binary, args.expect_active, args.provider))

    if errors:
        for e in errors:
            print(f"FAIL: {e}", file=sys.stderr)
        return 1

    print(
        f"PASS: module_usdt zero-writable-global / zero-semaphore check "
        f"(header={args.header}, binary={args.binary}, providers={args.provider or 'all'}, "
        f"expect_active={args.expect_active})"
    )
    return 0


if __name__ == "__main__":
    raise SystemExit(main(sys.argv[1:]))
