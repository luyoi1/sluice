#!/usr/bin/env python3
"""Sluice v1.7.0 Linux Benchmark Runner (zero third-party dependencies).

Collects reproducible measurements for docs/benchmarks/v170_linux_benchmark.md:
  1. W1-EXEC-SPLIT single-TU compile-time comparison (CCACHE_DISABLE=1):
     <sluice/execution.hpp> vs <sluice/execution/core.hpp>,
     <sluice/execution_coro.hpp>, and <sluice/micro/execution_scheduler.hpp>.
  2. W1-CORE-TIMER 10K short-timeout benchmark (v170_timer_10k_bench --json).
  3. W1-URING-DEEP 3-tier fallback verification (test_net_v170_uring_deep under
     default / DISABLE_DEFER=1 / FORCE_LEGACY=1) + v140_fixed_zc_bench +
     v140_futex_64ring_bench.
Writes individual JSON files plus combined v170_summary.json to --out-dir.
"""

from __future__ import annotations

import argparse
import datetime
import json
import os
import platform
import statistics
import subprocess
import sys
import tempfile
import time
from pathlib import Path
from typing import Any

REPO_ROOT = Path(__file__).resolve().parents[2]


def _median(vals: list[float]) -> float:
    return float(statistics.median(vals)) if vals else 0.0


def _measure_tu(
    cxx: str,
    code: str,
    include_dirs: list[str],
    repeats: int,
) -> dict[str, Any]:
    env = os.environ.copy()
    env["CCACHE_DISABLE"] = "1"
    with tempfile.NamedTemporaryFile("w", suffix=".cc", delete=False, encoding="utf-8") as tf:
        tf.write(code)
        src_path = Path(tf.name)
    try:
        inc_flags = [f"-I{d}" for d in include_dirs if d]
        compile_cmd = [
            cxx, "-O2", "-std=c++20", "-fno-exceptions", "-fno-rtti",
            "-Wall", "-Wextra", "-Werror",
            *inc_flags, "-c", str(src_path), "-o", os.devnull,
        ]
        times_ms: list[float] = []
        for _ in range(repeats):
            t0 = time.perf_counter_ns()
            p = subprocess.run(compile_cmd, env=env, text=True, capture_output=True, timeout=120)
            t1 = time.perf_counter_ns()
            if p.returncode != 0:
                return {"ok": False, "error": p.stderr.strip(), "command": compile_cmd}
            times_ms.append((t1 - t0) / 1e6)

        pp_cmd = [
            cxx, "-std=c++20", "-fno-exceptions", "-fno-rtti",
            "-E", *inc_flags, str(src_path),
        ]
        pp = subprocess.run(pp_cmd, env=env, text=True, capture_output=True, timeout=120)
        pp_lines = len(pp.stdout.splitlines()) if pp.returncode == 0 else 0
        return {
            "ok": True,
            "repeats": repeats,
            "times_ms": [round(x, 2) for x in times_ms],
            "median_ms": round(_median(times_ms), 2),
            "pp_lines": pp_lines,
            "command": compile_cmd,
        }
    finally:
        src_path.unlink(missing_ok=True)


def run_compile_bench(cxx: str, repeats: int, repo_root: Path) -> dict[str, Any]:
    inc_dirs = [
        str(repo_root / "include"),
        str(repo_root / "modules" / "micro" / "include"),
    ]
    tus = {
        "execution_umbrella": "#include <sluice/execution.hpp>\nint main() { return 0; }\n",
        "execution_core": "#include <sluice/execution/core.hpp>\nint main() { return 0; }\n",
        "execution_coro": "#include <sluice/execution_coro.hpp>\nint main() { return 0; }\n",
        "micro_execution_scheduler": (
            "#include <sluice/micro/execution_scheduler.hpp>\nint main() { return 0; }\n"
        ),
    }
    out: dict[str, Any] = {"cxx": cxx, "tus": {}}
    for name, code in tus.items():
        out["tus"][name] = _measure_tu(cxx, code, inc_dirs, repeats)

    base_ms = out["tus"]["execution_umbrella"].get("median_ms", 0.0)
    if base_ms > 0.0:
        for name, res in out["tus"].items():
            if res.get("ok") and name != "execution_umbrella":
                med = res["median_ms"]
                res["reduction_pct"] = round((1.0 - med / base_ms) * 100.0, 2)
    return out


def run_json_cmd(
    cmd: list[str],
    timeout_sec: int,
    env_override: dict[str, str] | None = None,
) -> tuple[int, dict[str, Any], str]:
    env = os.environ.copy()
    if env_override:
        env.update(env_override)
    proc = subprocess.run(
        cmd,
        env=env,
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
    parser = argparse.ArgumentParser(description="Run Sluice v1.7.0 benchmarks.")
    parser.add_argument("--build-dir", required=True, help="CMake Release build directory")
    parser.add_argument("--out-dir", required=True, help="Output directory for JSON results")
    parser.add_argument("--repo-root", default=str(REPO_ROOT), help="Path to Sluice repository root")
    parser.add_argument("--cxx", default="g++", help="Primary C++ compiler for compile-time bench")
    parser.add_argument("--extra-cxx", default="", help="Optional second C++ compiler (e.g. clang++)")
    parser.add_argument("--repeats", type=int, default=5, help="Repeats for compile-time bench")
    parser.add_argument("--compile-only", action="store_true", help="Only run compile-time bench")
    parser.add_argument("--smoke", action="store_true", help="Pass --smoke to runtime benchmarks")
    args = parser.parse_args()

    repo_root = Path(args.repo_root).resolve()
    build_dir = Path(args.build_dir)
    out_dir = Path(args.out_dir)
    out_dir.mkdir(parents=True, exist_ok=True)

    summary: dict[str, Any] = {
        "timestamp_utc": datetime.datetime.now(datetime.timezone.utc).isoformat(),
        "platform": platform.platform(),
        "machine": platform.machine(),
        "cpu_count": os.cpu_count(),
        "smoke": args.smoke,
        "compile_bench": {},
        "runtime_bench": {},
        "uring_tiers": {},
        "all_ok": True,
    }

    compilers = [args.cxx] + ([args.extra_cxx] if args.extra_cxx else [])
    for cxx in compilers:
        print(f"[v170-bench] compile-time bench with {cxx} (repeats={args.repeats})", flush=True)
        res = run_compile_bench(cxx, args.repeats, repo_root)
        summary["compile_bench"][cxx] = res
        for tu_name, tu_res in res["tus"].items():
            if not tu_res.get("ok"):
                summary["all_ok"] = False
                print(f"[v170-bench] compile {cxx}/{tu_name} FAILED", file=sys.stderr, flush=True)

    (out_dir / "compile_bench.json").write_text(
        json.dumps(summary["compile_bench"], indent=2) + "\n", encoding="utf-8"
    )

    if not args.compile_only:
        extra = ["--json"] + (["--smoke"] if args.smoke else [])
        bins = [
            ("v170_timer_10k", build_dir / "v170_timer_10k_bench", 120),
            ("v140_fixed_zc", build_dir / "v140_fixed_zc_bench", 180),
            ("v140_futex_64ring", build_dir / "v140_futex_64ring_bench", 120),
        ]
        for name, bin_path, timeout_s in bins:
            if not bin_path.is_file():
                print(f"[v170-bench] skipping missing binary: {bin_path}", flush=True)
                continue
            cmd = [str(bin_path), *extra]
            print(f"[v170-bench] running {name}: {' '.join(cmd)}", flush=True)
            rc, data, err = run_json_cmd(cmd, timeout_s)
            out_path = out_dir / f"{name}.json"
            out_path.write_text(json.dumps(data, indent=2) + "\n", encoding="utf-8")
            summary["runtime_bench"][name] = {
                "command": cmd,
                "exit_code": rc,
                "json_file": str(out_path),
                "stderr": err,
                "data": data,
            }
            if rc != 0:
                summary["all_ok"] = False

        uring_test = build_dir / "modules" / "net" / "test_net_v170_uring_deep"
        if not uring_test.is_file():
            uring_test = build_dir / "test_net_v170_uring_deep"
        if uring_test.is_file() and sys.platform.startswith("linux"):
            tiers = [
                ("tier1_defer_taskrun", {}),
                ("tier2_coop_taskrun", {"SLUICE_NET_URING_DISABLE_DEFER": "1"}),
                ("tier3_legacy_clamp", {"SLUICE_NET_URING_FORCE_LEGACY": "1"}),
            ]
            for tname, env_ov in tiers:
                t0 = time.perf_counter_ns()
                rc, _, err = run_json_cmd([str(uring_test)], 120, env_override=env_ov)
                dur_ms = round((time.perf_counter_ns() - t0) / 1e6, 2)
                summary["uring_tiers"][tname] = {
                    "env": env_ov,
                    "exit_code": rc,
                    "duration_ms": dur_ms,
                    "stderr": err,
                }
                if rc != 0:
                    summary["all_ok"] = False
            (out_dir / "uring_deep_tiers.json").write_text(
                json.dumps(summary["uring_tiers"], indent=2) + "\n", encoding="utf-8"
            )

    summary_path = out_dir / "v170_summary.json"
    summary_path.write_text(json.dumps(summary, indent=2) + "\n", encoding="utf-8")
    print(f"[v170-bench] summary written to {summary_path} (all_ok={summary['all_ok']})", flush=True)
    return 0 if summary["all_ok"] else 1


if __name__ == "__main__":
    raise SystemExit(main())
