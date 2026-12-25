#!/usr/bin/env python3
"""Single-TU compile-time comparison for v1.3.0 split headers (zero third-party deps).

Measures real wall-clock compile time (CCACHE_DISABLE=1, -O2 -std=c++20 -fno-exceptions -fno-rtti)
and preprocessed line count (-E) for:
  1. <sluice/cxx/coro/task.hpp> vs <sluice/cxx/coro.hpp>
  2. <sluice/asio/executor.hpp> vs <sluice/asio.hpp> (when asio/executor.hpp & Asio/mock headers exist)
"""

from __future__ import annotations

import argparse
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


def _median(vals: list[float]) -> float:
    return float(statistics.median(vals)) if vals else 0.0


def _measure_tu(
    cxx: str,
    code: str,
    include_dirs: list[str],
    extra_flags: list[str],
    repeats: int,
    *,
    no_exceptions: bool = True,
) -> dict[str, Any]:
    env = os.environ.copy()
    env["CCACHE_DISABLE"] = "1"

    with tempfile.NamedTemporaryFile("w", suffix=".cc", delete=False, encoding="utf-8") as tf:
        tf.write(code)
        src_path = Path(tf.name)

    try:
        inc_flags = [f"-I{d}" for d in include_dirs if d]
        exc_flags = ["-fno-exceptions", "-fno-rtti"] if no_exceptions else []
        compile_cmd = [
            cxx, "-O2", "-std=c++20",
        ] + exc_flags + [
            "-Wall", "-Wextra", "-Werror",
        ] + extra_flags + inc_flags + ["-c", str(src_path), "-o", os.devnull]

        times_ms: list[float] = []
        for _ in range(repeats):
            t0 = time.perf_counter_ns()
            p = subprocess.run(compile_cmd, env=env, text=True, capture_output=True, timeout=120)
            t1 = time.perf_counter_ns()
            if p.returncode != 0:
                return {
                    "ok": False,
                    "error": p.stderr.strip(),
                    "command": compile_cmd,
                }
            times_ms.append((t1 - t0) / 1e6)

        # Preprocessed line count (-E)
        pp_cmd = [
            cxx, "-std=c++20",
        ] + exc_flags + ["-E"] + extra_flags + inc_flags + [str(src_path)]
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


def _compare_pair(
    name: str,
    cxx: str,
    full_code: str,
    split_code: str,
    include_dirs: list[str],
    extra_flags: list[str],
    repeats: int,
    *,
    no_exceptions: bool = True,
) -> dict[str, Any]:
    full_res = _measure_tu(cxx, full_code, include_dirs, extra_flags, repeats, no_exceptions=no_exceptions)
    split_res = _measure_tu(cxx, split_code, include_dirs, extra_flags, repeats, no_exceptions=no_exceptions)
    ok = bool(full_res.get("ok")) and bool(split_res.get("ok"))
    reduction_pct = 0.0
    pp_reduction_pct = 0.0
    if ok and full_res["median_ms"] > 0.0:
        reduction_pct = round(
            (1.0 - split_res["median_ms"] / full_res["median_ms"]) * 100.0, 2
        )
    if ok and full_res["pp_lines"] > 0:
        pp_reduction_pct = round(
            (1.0 - split_res["pp_lines"] / full_res["pp_lines"]) * 100.0, 2
        )
    return {
        "pair": name,
        "ok": ok,
        "full": full_res,
        "split": split_res,
        "compile_time_reduction_pct": reduction_pct,
        "pp_lines_reduction_pct": pp_reduction_pct,
    }


def _run_self_test() -> int:
    assert _median([100.0, 200.0, 150.0]) == 150.0
    print("header_split_compile_bench.py --self-test PASS")
    return 0


def main() -> int:
    ap = argparse.ArgumentParser(description="Sluice v1.3.0 split-header single-TU compile benchmark")
    ap.add_argument("--repo-root", default=str(Path(__file__).resolve().parents[2]))
    ap.add_argument("--cxx", default=os.environ.get("CXX", "g++"))
    ap.add_argument("--asio-dir", default="/tmp/sluice-ext/asio/asio/include")
    ap.add_argument("--repeats", type=int, default=0)
    ap.add_argument("--out-json", default="")
    ap.add_argument("--smoke", action="store_true")
    ap.add_argument("--self-test", action="store_true")
    args = ap.parse_args()

    if args.self_test:
        return _run_self_test()

    repeats = args.repeats if args.repeats > 0 else (1 if args.smoke else 3)
    repo = Path(args.repo_root)
    inc_root = str(repo / "include")

    pairs: list[dict[str, Any]] = []

    # 1. coro/task.hpp vs coro.hpp
    coro_split_hdr = repo / "include" / "sluice" / "cxx" / "coro" / "task.hpp"
    if coro_split_hdr.is_file():
        full_coro_code = (
            "#include <sluice/cxx/coro.hpp>\n"
            "sluice::cxx::coro::ExpectedTask<int> f() noexcept { co_return 42; }\n"
        )
        split_coro_code = (
            "#include <sluice/cxx/coro/task.hpp>\n"
            "sluice::cxx::coro::ExpectedTask<int> f() noexcept { co_return 42; }\n"
        )
        pairs.append(_compare_pair(
            "coro_task_vs_coro_umbrella",
            args.cxx, full_coro_code, split_coro_code,
            [inc_root], [], repeats, no_exceptions=True,
        ))

    # 2. asio/executor.hpp vs asio.hpp (prefer standalone Asio; fallback to repo tests/asio_mock/include)
    asio_split_hdr = repo / "include" / "sluice" / "asio" / "executor.hpp"
    asio_inc = ""
    asio_kind = "none"
    if args.asio_dir and Path(args.asio_dir).is_dir():
        asio_inc = args.asio_dir
        asio_kind = "standalone"
    elif (repo / "tests" / "asio_mock" / "include").is_dir():
        asio_inc = str(repo / "tests" / "asio_mock" / "include")
        asio_kind = "asio_mock"

    if asio_split_hdr.is_file() and asio_inc:
        asio_flags = ["-DASIO_STANDALONE"]
        full_asio_code = (
            "#include <sluice/asio.hpp>\n"
            "void f(sluice::asio::basic_executor<>* p) noexcept { (void)p; }\n"
        )
        split_asio_code = (
            "#include <sluice/asio/executor.hpp>\n"
            "void f(sluice::asio::basic_executor<>* p) noexcept { (void)p; }\n"
        )
        pair_res = _compare_pair(
            "asio_executor_vs_asio_umbrella",
            args.cxx, full_asio_code, split_asio_code,
            [inc_root, asio_inc], asio_flags, repeats, no_exceptions=False,
        )
        pair_res["asio_headers_kind"] = asio_kind
        pairs.append(pair_res)
    else:
        pairs.append({
            "pair": "asio_executor_vs_asio_umbrella",
            "skipped": True,
            "reason": f"asio_split_exists={asio_split_hdr.is_file()}, asio_inc={asio_inc!r}",
        })

    report = {
        "benchmark": "header_split_compile",
        "meta": {
            "platform": platform.platform(),
            "cxx": args.cxx,
            "repeats": repeats,
            "smoke": args.smoke,
            "repo_root": str(repo),
        },
        "pairs": pairs,
        "all_ok": all(p.get("ok", True) for p in pairs if not p.get("skipped")),
    }
    text = json.dumps(report, indent=2)
    if args.out_json:
        Path(args.out_json).parent.mkdir(parents=True, exist_ok=True)
        Path(args.out_json).write_text(text, encoding="utf-8")
    else:
        print(text)
    return 0 if report["all_ok"] else 1


if __name__ == "__main__":
    raise SystemExit(main())
