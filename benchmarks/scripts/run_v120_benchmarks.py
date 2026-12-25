#!/usr/bin/env python3
"""Sluice v1.2.0 Comprehensive Linux Benchmark Runner (zero third-party deps).

Writes raw JSON artifacts to /tmp/sluice-heavy-v120-bench/:
  - net_c10k_defer.json     (modules/net C1K/C10K adaptive RLIMIT_NOFILE + 4K/64K DEFER on/off)
  - micro_v12_scaling.json  (modules/micro T=4/8/16 MicroPool + ShardedByteCache)
  - ipc_cross_proc_cpp.json (C++ cross-process ShmRing vs POSIX pipe vs AF_UNIX UDS)
  - ipc_cross_proc_rust.json (Rust cross-process sluice-ipc ShmRing)
  - py_mt_and_ipc.json      (Python 1T/2T/4T/8T MT scaling + Python cross-process ShmRing vs pipe/UDS)
  - v120_summary.json       (combined metadata & artifact index)
"""

from __future__ import annotations

import argparse
import datetime
import json
import os
import platform
import resource
import shutil
import statistics
import subprocess
import sys
from pathlib import Path
from typing import Any


def _median(vals: list[float]) -> float:
    return float(statistics.median(vals)) if vals else 0.0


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


def _summarize_c10k(runs: list[dict[str, Any]]) -> dict[str, Any]:
    if not runs:
        return {}
    r0 = runs[0]
    return {
        "mode": r0.get("mode", ""),
        "requested_conns": r0.get("requested_conns", 0),
        "effective_conns": r0.get("effective_conns", 0),
        "capped_by_rlimit": bool(r0.get("capped_by_rlimit", False)),
        "rlimit_nofile_soft": r0.get("rlimit_nofile_soft", 0),
        "rlimit_nofile_hard": r0.get("rlimit_nofile_hard", 0),
        "payload_bytes": r0.get("payload_bytes", 0),
        "msgs_per_conn": r0.get("msgs_per_conn", 0),
        "total_msgs": r0.get("total_msgs", 0),
        "repeats": len(runs),
        "elapsed_ms_median": round(_median([float(r["elapsed_ms"]) for r in runs]), 3),
        "msg_per_s_median": round(_median([float(r["msg_per_s"]) for r in runs]), 1),
        "mb_per_s_median": round(_median([float(r["mb_per_s"]) for r in runs]), 2),
        "p50_us_median": round(_median([float(r["p50_us"]) for r in runs]), 2),
        "p95_us_median": round(_median([float(r["p95_us"]) for r in runs]), 2),
        "p99_us_median": round(_median([float(r["p99_us"]) for r in runs]), 2),
        "p999_us_median": round(_median([float(r["p999_us"]) for r in runs]), 2),
        "caps": r0.get("caps", {}),
        "mshot": r0.get("mshot", {}),
    }


def _net_c10k_plan(smoke: bool) -> list[tuple[str, int, int, int, list[str]]]:
    if smoke:
        return [
            ("4k_c32_defer_on", 4096, 32, 16, []),
            ("64k_c8_defer_on", 65536, 8, 16, []),
            ("64k_c8_defer_off", 65536, 8, 16, ["--disable-defer"]),
        ]
    return [
        # C1K / C10K scaling at 4 KiB (modern io_uring with DEFER=on vs DEFER=off)
        ("4k_c1_defer_on", 4096, 1, 2000, []),
        ("4k_c8_defer_on", 4096, 8, 250, []),
        ("4k_c32_defer_on", 4096, 32, 64, []),
        ("4k_c256_defer_on", 4096, 256, 16, []),
        ("4k_c1000_defer_on", 4096, 1000, 10, []),
        ("4k_c10000_adaptive_defer_on", 4096, 10000, 6, []),
        ("4k_c8_defer_off", 4096, 8, 250, ["--disable-defer"]),
        ("4k_c32_defer_off", 4096, 32, 64, ["--disable-defer"]),
        ("4k_c1000_defer_off", 4096, 1000, 10, ["--disable-defer"]),
        # 64 KiB bulk streaming DEFER=on vs DEFER=off comparison
        ("64k_c1_defer_on", 65536, 1, 1000, []),
        ("64k_c1_defer_off", 65536, 1, 1000, ["--disable-defer"]),
        ("64k_c8_defer_on", 65536, 8, 125, []),
        ("64k_c8_defer_off", 65536, 8, 125, ["--disable-defer"]),
        ("64k_c32_defer_on", 65536, 32, 32, []),
        ("64k_c32_defer_off", 65536, 32, 32, ["--disable-defer"]),
        ("64k_c256_defer_on", 65536, 256, 8, []),
        ("64k_c256_defer_off", 65536, 256, 8, ["--disable-defer"]),
    ]


def run_net_c10k(net_bin: str, *, smoke: bool, repeats: int) -> dict[str, Any]:
    if not net_bin:
        return {"skipped": True, "reason": "net_c10k_bench not found"}
    entries: list[dict[str, Any]] = []
    for cid, payload, conns, msgs, extra in _net_c10k_plan(smoke):
        cmd = [
            net_bin,
            "--conns", str(conns),
            "--msgs-per-conn", str(msgs),
            "--payload-bytes", str(payload),
            "--json",
        ] + extra
        runs: list[dict[str, Any]] = []
        for _ in range(repeats):
            p = _run_cmd(cmd)
            if p.returncode != 0:
                raise RuntimeError(f"net_c10k {cid} failed (rc={p.returncode}): {p.stderr.strip()}")
            runs.append(json.loads(p.stdout.strip().splitlines()[-1]))
        entries.append({
            "case_id": cid,
            "command": cmd,
            "summary": _summarize_c10k(runs),
            "raw_runs": runs,
        })
    return {"skipped": False, "bin": net_bin, "repeats": repeats, "cases": entries}


def _run_self_test() -> int:
    plan_full = _net_c10k_plan(False)
    plan_smoke = _net_c10k_plan(True)
    assert len(plan_full) >= 15
    assert any(p[2] == 1000 for p in plan_full)
    assert any(p[2] == 10000 for p in plan_full)
    assert any(p[1] == 65536 and "--disable-defer" in p[4] for p in plan_full)
    assert len(plan_smoke) == 3
    sample = [{
        "mode": "io_uring(modern)", "requested_conns": 1000, "effective_conns": 1000,
        "capped_by_rlimit": False, "rlimit_nofile_soft": 4096, "rlimit_nofile_hard": 4096,
        "payload_bytes": 4096, "msgs_per_conn": 10, "total_msgs": 10000,
        "elapsed_ms": 100.0, "msg_per_s": 100000.0, "mb_per_s": 781.25,
        "p50_us": 500.0, "p95_us": 800.0, "p99_us": 1000.0, "p999_us": 1500.0,
        "caps": {}, "mshot": {},
    }]
    s = _summarize_c10k(sample)
    assert s["msg_per_s_median"] == 100000.0
    print("run_v120_benchmarks.py --self-test PASS")
    return 0


def main() -> int:
    repo_root = Path(__file__).resolve().parents[2]
    ap = argparse.ArgumentParser(description="Sluice v1.2.0 comprehensive Linux benchmark runner")
    ap.add_argument("--build-dir", default="", help="Sluice build directory with benchmarks + net + micro + ipc")
    ap.add_argument("--python-dir", default="", help="Directory containing built sluice Python package")
    ap.add_argument("--rust-target-dir", default="/tmp/sluice-v120-rust-ipc-bench")
    ap.add_argument("--out-dir", default="/tmp/sluice-heavy-v120-bench")
    ap.add_argument("--repeats", type=int, default=0)
    ap.add_argument("--smoke", action="store_true")
    ap.add_argument("--self-test", action="store_true")
    args = ap.parse_args()

    if args.self_test:
        return _run_self_test()

    repeats = args.repeats if args.repeats > 0 else (1 if args.smoke else 3)
    out_dir = Path(args.out_dir)
    out_dir.mkdir(parents=True, exist_ok=True)

    bdir = args.build_dir
    net_bin = _find_first_exec([
        str(Path(bdir) / "net_c10k_bench") if bdir else "",
        str(repo_root / "build" / "net_c10k_bench"),
    ])
    micro_bin = _find_first_exec([
        str(Path(bdir) / "micro_vs_core_bench") if bdir else "",
        str(repo_root / "build" / "micro_vs_core_bench"),
    ])
    ipc_cpp_bin = _find_first_exec([
        str(Path(bdir) / "ipc_cross_proc_bench") if bdir else "",
        str(repo_root / "build" / "ipc_cross_proc_bench"),
    ])
    py_dir = args.python_dir or (
        str(Path(bdir) / "bindings" / "python" / "python")
        if bdir and (Path(bdir) / "bindings" / "python" / "python").is_dir()
        else ""
    )

    soft_nofile, hard_nofile = resource.getrlimit(resource.RLIMIT_NOFILE)
    meta = {
        "timestamp_utc": datetime.datetime.now(datetime.timezone.utc).isoformat(),
        "platform": platform.platform(),
        "kernel": platform.release(),
        "machine": platform.machine(),
        "cpu_count": os.cpu_count(),
        "rlimit_nofile_soft": soft_nofile,
        "rlimit_nofile_hard": hard_nofile,
        "python_version": sys.version,
        "smoke": args.smoke,
        "repeats": repeats,
        "build_dir": bdir,
        "python_dir": py_dir,
    }
    artifacts: dict[str, str] = {}

    # 1. modules/net C1K/C10K + DEFER on/off
    net_res = run_net_c10k(net_bin, smoke=args.smoke, repeats=repeats)
    net_path = out_dir / "net_c10k_defer.json"
    net_path.write_text(json.dumps({"meta": meta, "net_c10k": net_res}, indent=2), encoding="utf-8")
    artifacts["net_c10k_defer"] = str(net_path)

    # 2. modules/micro T=4/8/16 MicroPool + ShardedByteCache
    micro_path = out_dir / "micro_v12_scaling.json"
    if micro_bin:
        mcmd = [
            micro_bin, "--suite", "v12_scaling",
            "--runs", "2" if args.smoke else "5",
            "--warmup", "0" if args.smoke else "1",
            "--out-json", str(micro_path),
        ] + (["--smoke"] if args.smoke else [])
        mp = _run_cmd(mcmd, timeout_s=240)
        if mp.returncode != 0:
            raise RuntimeError(f"micro_vs_core_bench failed (rc={mp.returncode}): {mp.stderr.strip()}")
        artifacts["micro_v12_scaling"] = str(micro_path)
    else:
        micro_path.write_text(json.dumps({"skipped": True, "reason": "micro_vs_core_bench not found"}), encoding="utf-8")

    # 3. C++ cross-process ShmRing vs pipe/UDS
    ipc_cpp_path = out_dir / "ipc_cross_proc_cpp.json"
    if ipc_cpp_bin:
        icmd = [ipc_cpp_bin, "--json"] + (["--smoke"] if args.smoke else [])
        ip = _run_cmd(icmd, timeout_s=180)
        if ip.returncode != 0:
            raise RuntimeError(f"ipc_cross_proc_bench failed (rc={ip.returncode}): {ip.stderr.strip()}")
        ipc_cpp_data = json.loads(ip.stdout.strip().splitlines()[-1])
        ipc_cpp_path.write_text(
            json.dumps({"meta": meta, "command": icmd, "ipc_cpp": ipc_cpp_data}, indent=2),
            encoding="utf-8",
        )
        artifacts["ipc_cross_proc_cpp"] = str(ipc_cpp_path)
    else:
        ipc_cpp_path.write_text(json.dumps({"skipped": True, "reason": "ipc_cross_proc_bench not found"}), encoding="utf-8")

    # 4. Rust cross-process sluice-ipc
    ipc_rust_path = out_dir / "ipc_cross_proc_rust.json"
    rust_bench_dir = repo_root / "benchmarks" / "cross_lib" / "rust_ipc_bench"
    if shutil.which("cargo") and (rust_bench_dir / "Cargo.toml").exists():
        rcmd = ["cargo", "run", "--release", "--offline", "--quiet", "--"] + (["--smoke"] if args.smoke else [])
        rp = _run_cmd(rcmd, cwd=rust_bench_dir, env_overrides={"CARGO_TARGET_DIR": args.rust_target_dir}, timeout_s=180)
        if rp.returncode != 0:
            raise RuntimeError(f"rust_ipc_bench failed (rc={rp.returncode}): {rp.stderr.strip()}")
        ipc_rust_data = json.loads(rp.stdout.strip().splitlines()[-1])
        ipc_rust_path.write_text(
            json.dumps({"meta": meta, "command": rcmd, "ipc_rust": ipc_rust_data}, indent=2),
            encoding="utf-8",
        )
        artifacts["ipc_cross_proc_rust"] = str(ipc_rust_path)
    else:
        ipc_rust_path.write_text(json.dumps({"skipped": True, "reason": "cargo or rust_ipc_bench missing"}), encoding="utf-8")

    # 5. Python MT scaling + Python cross-process IPC
    py_path = out_dir / "py_mt_and_ipc.json"
    py_script = Path(__file__).resolve().parent / "py_mt_scaling_bench.py"
    if py_dir:
        pcmd = [
            sys.executable, str(py_script),
            "--python-dir", py_dir,
            "--out-json", str(py_path),
        ] + (["--smoke"] if args.smoke else [])
        pp = _run_cmd(pcmd, timeout_s=180)
        if pp.returncode != 0:
            raise RuntimeError(f"py_mt_scaling_bench failed (rc={pp.returncode}): {pp.stderr.strip()}")
        artifacts["py_mt_and_ipc"] = str(py_path)
    else:
        py_path.write_text(json.dumps({"skipped": True, "reason": "python_dir not found"}), encoding="utf-8")

    summary_path = out_dir / "v120_summary.json"
    summary_path.write_text(
        json.dumps({"meta": meta, "artifacts": artifacts}, indent=2),
        encoding="utf-8",
    )
    print(f"Wrote v1.2.0 benchmark artifacts to {out_dir}")
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
