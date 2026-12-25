#!/usr/bin/env python3
"""
Sluice v1.4.0 Linux Performance & 600s Soak Benchmark Runner.

Runs the full v1.4.0 benchmark suite against:
  - an io_uring Release build (--uring-build-dir):
      1. v140_futex_64ring_bench (64-Ring IORING_OP_FUTEX_WAIT vs eventfd)
      2. v140_slab_16m_bench     (16 MiB ShmSlabPool cross-process vs memcpy)
      3. v140_fixed_zc_bench     (256 KiB FIXED_BUF+SEND_ZC vs plain SEND)
      4. v140_soak_bench         (default 600s steady-state Soak)
  - an epoll Release build (--epoll-build-dir, optional if only testing one backend):
      5. v140_epoll_et_bench     (Persistent EPOLLET epoll_ctl reduction)

Writes individual JSON files plus a combined v140_summary.json to --out-dir.
"""

from __future__ import annotations

import argparse
import datetime
import json
import os
import platform
import subprocess
import sys
from pathlib import Path
from typing import Any


def run_json_cmd(cmd: list[str], timeout_sec: int) -> tuple[int, dict[str, Any], str]:
    proc = subprocess.run(
        cmd,
        stdout=subprocess.PIPE,
        stderr=subprocess.PIPE,
        text=True,
        timeout=timeout_sec,
        check=False,
    )
    raw = proc.stdout.strip()
    parsed: dict[str, Any] = {}
    if raw:
        try:
            parsed = json.loads(raw)
        except json.JSONDecodeError as exc:
            parsed = {"parse_error": str(exc), "raw_stdout": raw}
    return proc.returncode, parsed, proc.stderr.strip()


def main() -> int:
    parser = argparse.ArgumentParser(description="Run Sluice v1.4.0 Linux benchmarks and Soak.")
    parser.add_argument("--uring-build-dir", required=True, help="CMake Release build dir (IO_URING backend)")
    parser.add_argument("--epoll-build-dir", default="", help="CMake Release build dir (EPOLL backend)")
    parser.add_argument("--out-dir", required=True, help="Directory to store JSON outputs")
    parser.add_argument("--soak-duration-sec", type=int, default=600, help="Soak duration in seconds (default 600)")
    parser.add_argument("--smoke", action="store_true", help="Run fast smoke mode for all benchmarks")
    parser.add_argument("--skip-soak", action="store_true", help="Skip the soak benchmark")
    parser.add_argument("--check-gates", action="store_true", help="Pass --check-gates to perf benchmarks")
    args = parser.parse_args()

    uring_dir = Path(args.uring_build_dir)
    epoll_dir = Path(args.epoll_build_dir) if args.epoll_build_dir else None
    out_dir = Path(args.out_dir)
    out_dir.mkdir(parents=True, exist_ok=True)

    summary: dict[str, Any] = {
        "timestamp_utc": datetime.datetime.now(datetime.timezone.utc).isoformat(),
        "platform": platform.platform(),
        "machine": platform.machine(),
        "cpu_count": os.cpu_count(),
        "smoke": args.smoke,
        "soak_duration_sec": 5 if args.smoke else args.soak_duration_sec,
        "results": {},
        "all_ok": True,
    }

    extra = ["--json"]
    if args.smoke:
        extra.append("--smoke")
    if args.check_gates:
        extra.append("--check-gates")

    tasks: list[tuple[str, list[str], int]] = [
        ("futex_64ring", [str(uring_dir / "v140_futex_64ring_bench"), *extra], 120),
        ("slab_16m", [str(uring_dir / "v140_slab_16m_bench"), *extra], 120),
        ("fixed_zc", [str(uring_dir / "v140_fixed_zc_bench"), *extra], 180),
    ]

    if epoll_dir is not None:
        tasks.append(("epoll_et", [str(epoll_dir / "v140_epoll_et_bench"), *extra], 120))
    else:
        epoll_bin = uring_dir / "v140_epoll_et_bench"
        if epoll_bin.exists():
            tasks.append(("epoll_et", [str(epoll_bin), *extra], 120))

    if not args.skip_soak:
        soak_sec = 5 if args.smoke else args.soak_duration_sec
        soak_cmd = [str(uring_dir / "v140_soak_bench"), "--duration-sec", str(soak_sec), "--json"]
        tasks.append(("soak", soak_cmd, soak_sec + 120))

    for name, cmd, timeout_s in tasks:
        print(f"[v140-bench] running {name}: {' '.join(cmd)}", flush=True)
        rc, data, err = run_json_cmd(cmd, timeout_s)
        out_path = out_dir / f"{name}.json"
        out_path.write_text(json.dumps(data, indent=2) + "\n", encoding="utf-8")
        summary["results"][name] = {
            "command": cmd,
            "exit_code": rc,
            "json_file": str(out_path),
            "stderr": err,
            "data": data,
        }
        if rc != 0:
            summary["all_ok"] = False
            print(f"[v140-bench] {name} FAILED (rc={rc}): {err}", file=sys.stderr, flush=True)
        else:
            print(f"[v140-bench] {name} OK -> {out_path}", flush=True)

    summary_path = out_dir / "v140_summary.json"
    summary_path.write_text(json.dumps(summary, indent=2) + "\n", encoding="utf-8")
    print(f"[v140-bench] summary written to {summary_path} (all_ok={summary['all_ok']})", flush=True)
    return 0 if summary["all_ok"] else 1


if __name__ == "__main__":
    raise SystemExit(main())
