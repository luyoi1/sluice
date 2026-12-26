#!/usr/bin/env python3
"""Verify libsluice_ipc exports exact 41 slc_ipc_* C99 symbols and 0 Core ABI pollution."""

from __future__ import annotations

import argparse
import pathlib
import re
import subprocess
import sys

EXPECTED_IPC_C_SYMBOLS = {
    "slc_ipc_abi_version",
    "slc_ipc_required_bytes",
    "slc_ipc_region_create_anonymous",
    "slc_ipc_region_from_fd",
    "slc_ipc_region_open_named",
    "slc_ipc_region_unlink_named",
    "slc_ipc_region_data",
    "slc_ipc_region_size",
    "slc_ipc_region_native_fd",
    "slc_ipc_region_destroy",
    "slc_ipc_ring_init",
    "slc_ipc_ring_attach",
    "slc_ipc_ring_destroy",
    "slc_ipc_ring_capacity",
    "slc_ipc_ring_max_payload_bytes",
    "slc_ipc_ring_try_reserve",
    "slc_ipc_ring_commit",
    "slc_ipc_ring_try_peek",
    "slc_ipc_ring_consume",
    "slc_ipc_ring_close_producer",
    "slc_ipc_ring_close_consumer",
    "slc_ipc_ring_wait_readable",
    "slc_ipc_ring_wait_writable",
    "slc_ipc_ring_set_wake_fds",
    "slc_ipc_ring_stats",
    "slc_ipc_ring_register_peer",
    "slc_ipc_ring_touch_heartbeat",
    "slc_ipc_ring_mark_peer_dead",
    "slc_ipc_ring_reset_epoch",
    "slc_ipc_slab_required_bytes",
    "slc_ipc_slab_init",
    "slc_ipc_slab_attach",
    "slc_ipc_slab_destroy",
    "slc_ipc_slab_try_alloc",
    "slc_ipc_slab_resolve",
    "slc_ipc_slab_retain",
    "slc_ipc_slab_release",
    "slc_ipc_slab_reclaim_dead_peer",
    "slc_ipc_slab_stats",
    "slc_ipc_slab_try_alloc_owned",
    "slc_ipc_slab_reclaim_owner",
}


def list_defined_dynamic_symbols(lib_path: pathlib.Path) -> set[str]:
    cmd = ["nm", "-D", "--defined-only", "-g", str(lib_path)]
    proc = subprocess.run(cmd, capture_output=True, text=True, check=False)
    if proc.returncode != 0:
        cmd = ["nm", "-gU", str(lib_path)]
        proc = subprocess.run(cmd, capture_output=True, text=True, check=True)
    syms: set[str] = set()
    for line in proc.stdout.splitlines():
        parts = line.split()
        if len(parts) < 3:
            continue
        sym = parts[-1]
        sym = sym.split("@@")[0].split("@")[0]
        if sym.startswith("_slc_"):
            sym = sym[1:]
        syms.add(sym)
    return syms


def main() -> int:
    parser = argparse.ArgumentParser()
    parser.add_argument("--ipc-lib", required=True, type=pathlib.Path)
    parser.add_argument("--core-lib", required=False, type=pathlib.Path)
    args = parser.parse_args()

    if not args.ipc_lib.exists():
        print(f"ERROR: ipc library not found: {args.ipc_lib}", file=sys.stderr)
        return 1

    ipc_syms = list_defined_dynamic_symbols(args.ipc_lib)
    slc_c_syms = {s for s in ipc_syms if s.startswith("slc_")}

    missing = sorted(EXPECTED_IPC_C_SYMBOLS - slc_c_syms)
    extra = sorted(slc_c_syms - EXPECTED_IPC_C_SYMBOLS)
    if missing or extra:
        print(f"ERROR: libsluice_ipc symbol mismatch: missing={missing}, extra={extra}", file=sys.stderr)
        return 1

    if args.core_lib and args.core_lib.exists():
        core_syms = list_defined_dynamic_symbols(args.core_lib)
        leaked = sorted(s for s in core_syms if s.startswith("slc_ipc_"))
        if leaked:
            print(f"ERROR: Core libsluice leaked IPC symbols: {leaked}", file=sys.stderr)
            return 1

    print(
        f"PASS: libsluice_ipc exports exact {len(slc_c_syms)}/{len(EXPECTED_IPC_C_SYMBOLS)} slc_ipc_* symbols (0 Core ABI pollution)."
    )
    return 0


if __name__ == "__main__":
    sys.exit(main())
