#!/usr/bin/env python3
"""Sluice v1.3.0 Comprehensive Linux Benchmark Runner (zero third-party deps).

Writes raw JSON artifacts to /tmp/sluice-heavy-v130-bench/:
  - gate_release_batch.json  (slc_gate_release_batch(b=32) vs single slc_gate_release 4T/8T)
  - live_trace_analyzer.json (LiveTraceAnalyzer<1024> 100k+ ev/s zero-alloc interpose + HOL)
  - header_split_compile.json (coro/task.hpp vs coro.hpp, asio/executor.hpp vs asio.hpp)
  - rust_tower_mixed.json    (sluice-tower ByteGateLayer+TokenLaneLayer vs FIFO limit P99)
  - v130_summary.json        (combined metadata & artifact index)
"""

from __future__ import annotations

import argparse
import datetime
import json
import os
import platform
import shutil
import subprocess
import sys
from pathlib import Path
from typing import Any


def _run_cmd(
    cmd: list[str],
    *,
    cwd: Path | None = None,
    env_overrides: dict[str, str] | None = None,
    timeout_s: int = 180,
) -> subprocess.CompletedProcess[str]:
    env = os.environ.copy()
    if env_overrides:
        env.update(env_overrides)
    return subprocess.run(
        cmd,
        cwd=str(cwd) if cwd else None,
        env=env,
        text=True,
        capture_output=True,
        timeout=timeout_s,
    )


def _find_first_exec(candidates: list[str]) -> str:
    for c in candidates:
        if c and Path(c).is_file() and os.access(c, os.X_OK):
            return c
    return ""


def _run_self_test() -> int:
    assert _find_first_exec(["/nonexistent_sluice_bin"]) == ""
    print("run_v130_benchmarks.py --self-test PASS")
    return 0


def main() -> int:
    repo_root = Path(__file__).resolve().parents[2]
    ap = argparse.ArgumentParser(description="Sluice v1.3.0 comprehensive Linux benchmark runner")
    ap.add_argument("--build-dir", default="", help="Sluice build directory with benchmarks + telemetry")
    ap.add_argument("--out-dir", default="/tmp/sluice-heavy-v130-bench")
    ap.add_argument("--rust-target-dir", default="/tmp/sluice-v130-rust-tower-bench")
    ap.add_argument("--asio-dir", default="/tmp/sluice-ext/asio/asio/include")
    ap.add_argument("--cxx", default=os.environ.get("CXX", "g++"))
    ap.add_argument("--smoke", action="store_true")
    ap.add_argument("--self-test", action="store_true")
    args = ap.parse_args()

    if args.self_test:
        return _run_self_test()

    out_dir = Path(args.out_dir)
    out_dir.mkdir(parents=True, exist_ok=True)
    bdir = args.build_dir
    smoke_flag = ["--smoke"] if args.smoke else []

    meta = {
        "timestamp_utc": datetime.datetime.now(datetime.timezone.utc).isoformat(),
        "platform": platform.platform(),
        "kernel": platform.release(),
        "machine": platform.machine(),
        "cpu_count": os.cpu_count(),
        "cxx": args.cxx,
        "smoke": args.smoke,
        "build_dir": bdir,
    }
    artifacts: dict[str, str] = {}

    # 1. slc_gate_release_batch(b=32) vs single slc_gate_release 4T/8T
    gate_bin = _find_first_exec([
        str(Path(bdir) / "gate_release_batch_bench") if bdir else "",
        str(repo_root / "build" / "gate_release_batch_bench"),
    ])
    gate_path = out_dir / "gate_release_batch.json"
    if gate_bin:
        gcmd = [gate_bin, "--json"] + smoke_flag
        gp = _run_cmd(gcmd, timeout_s=120)
        if gp.returncode != 0:
            raise RuntimeError(f"gate_release_batch_bench failed (rc={gp.returncode}): {gp.stderr.strip()}")
        gate_data = json.loads(gp.stdout.strip().splitlines()[-1])
        gate_path.write_text(
            json.dumps({"meta": meta, "command": gcmd, "gate_release_batch": gate_data}, indent=2),
            encoding="utf-8",
        )
        artifacts["gate_release_batch"] = str(gate_path)
    else:
        gate_path.write_text(json.dumps({"skipped": True, "reason": "gate_release_batch_bench not found"}), encoding="utf-8")

    # 2. LiveTraceAnalyzer<1024> 100k+ ev/s zero-alloc + HOL detection
    live_bin = _find_first_exec([
        str(Path(bdir) / "live_trace_analyzer_bench") if bdir else "",
        str(repo_root / "build" / "live_trace_analyzer_bench"),
    ])
    live_path = out_dir / "live_trace_analyzer.json"
    if live_bin:
        lcmd = [live_bin, "--json"] + smoke_flag
        lp = _run_cmd(lcmd, timeout_s=120)
        if lp.returncode != 0:
            raise RuntimeError(f"live_trace_analyzer_bench failed (rc={lp.returncode}): {lp.stderr.strip()}")
        live_data = json.loads(lp.stdout.strip().splitlines()[-1])
        live_path.write_text(
            json.dumps({"meta": meta, "command": lcmd, "live_trace_analyzer": live_data}, indent=2),
            encoding="utf-8",
        )
        artifacts["live_trace_analyzer"] = str(live_path)
    else:
        live_path.write_text(json.dumps({"skipped": True, "reason": "live_trace_analyzer_bench not found"}), encoding="utf-8")

    # 3. Single-TU split-header compile time comparison
    hdr_script = Path(__file__).resolve().parent / "header_split_compile_bench.py"
    hdr_path = out_dir / "header_split_compile.json"
    if hdr_script.is_file():
        hcmd = [
            sys.executable, str(hdr_script),
            "--repo-root", str(repo_root),
            "--cxx", args.cxx,
            "--asio-dir", args.asio_dir,
            "--out-json", str(hdr_path),
        ] + smoke_flag
        hp = _run_cmd(hcmd, timeout_s=180)
        if hp.returncode != 0:
            raise RuntimeError(f"header_split_compile_bench failed (rc={hp.returncode}): {hp.stderr.strip()}")
        artifacts["header_split_compile"] = str(hdr_path)
    else:
        hdr_path.write_text(json.dumps({"skipped": True, "reason": "header_split_compile_bench.py not found"}), encoding="utf-8")

    # 4. Rust sluice-tower mixed Fast/Slow P99 benchmark
    tower_dir = repo_root / "benchmarks" / "cross_lib" / "rust_tower_bench"
    tower_path = out_dir / "rust_tower_mixed.json"
    if shutil.which("cargo") and (tower_dir / "Cargo.toml").exists():
        tcmd = ["cargo", "run", "--release", "--offline", "--quiet", "--"] + smoke_flag
        tp = _run_cmd(
            tcmd,
            cwd=tower_dir,
            env_overrides={"CARGO_TARGET_DIR": args.rust_target_dir},
            timeout_s=180,
        )
        if tp.returncode != 0:
            raise RuntimeError(f"rust_tower_bench failed (rc={tp.returncode}): {tp.stderr.strip()}")
        tower_data = json.loads(tp.stdout.strip().splitlines()[-1])
        tower_path.write_text(
            json.dumps({"meta": meta, "command": tcmd, "rust_tower_mixed": tower_data}, indent=2),
            encoding="utf-8",
        )
        artifacts["rust_tower_mixed"] = str(tower_path)
    else:
        tower_path.write_text(json.dumps({"skipped": True, "reason": "cargo or rust_tower_bench missing"}), encoding="utf-8")

    summary_path = out_dir / "v130_summary.json"
    summary_path.write_text(
        json.dumps({"meta": meta, "artifacts": artifacts}, indent=2),
        encoding="utf-8",
    )
    print(f"Wrote v1.3.0 benchmark artifacts to {out_dir}")
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
