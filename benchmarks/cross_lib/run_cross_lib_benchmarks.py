#!/usr/bin/env python3
"""One-click orchestrator for Sluice Wave 3B cross-library benchmarks (Suites 1-4).

Builds the isolated benchmarks/cross_lib CMake project into a temporary build
directory (never touching the main Sluice build), runs Suites 1-4, measures
Suite 3 single-TU -O2 compile time and binary size, and emits both JSON and
Markdown reports.
"""

from __future__ import annotations

import argparse
import json
import os
from pathlib import Path
import platform
import shutil
import subprocess
import sys
import time
from typing import Any


def _run_cmd(
    cmd: list[str],
    *,
    cwd: Path | None = None,
    env: dict[str, str] | None = None,
) -> subprocess.CompletedProcess[str]:
    return subprocess.run(
        cmd,
        cwd=str(cwd) if cwd else None,
        env=env,
        text=True,
        capture_output=True,
        check=False,
    )


def _find_first_existing(candidates: list[str]) -> str:
    for c in candidates:
        if c and Path(c).exists():
            return c
    return ""


def _measure_suite3_compile(
    cxx: str,
    src_file: Path,
    sluice_inc: Path,
    sluice_build: Path,
    stdexec_inc: str,
    tmp_dir: Path,
) -> list[dict[str, Any]]:
    modes: list[tuple[str, list[str]]] = [
        (
            "sluice_exec_mode0",
            [
                cxx, "-std=c++20", "-O2", "-fno-exceptions", "-fno-rtti",
                "-DSUITE3_MODE=0", "-DSLUICE_EXEC_STD_INTEROP=0",
                f"-I{sluice_inc}", str(src_file),
                f"-L{sluice_build}", f"-Wl,-rpath,{sluice_build}",
                "-lsluice", "-pthread",
            ],
        ),
    ]
    if stdexec_inc and Path(stdexec_inc, "stdexec", "execution.hpp").exists():
        modes.append(
            (
                "sluice_exec_mode1_stdexec",
                [
                    cxx, "-std=c++20", "-O2",
                    "-DSUITE3_MODE=1", "-DSLUICE_EXEC_STD_INTEROP=1",
                    f"-I{sluice_inc}", f"-isystem{stdexec_inc}", str(src_file),
                    f"-L{sluice_build}", f"-Wl,-rpath,{sluice_build}",
                    "-lsluice", "-pthread",
                ],
            )
        )
        modes.append(
            (
                "stdexec_static_thread_pool",
                [
                    cxx, "-std=c++20", "-O2",
                    "-DSUITE3_MODE=2",
                    f"-isystem{stdexec_inc}", str(src_file),
                    "-pthread",
                ],
            )
        )

    out: list[dict[str, Any]] = []
    for name, base_cmd in modes:
        bin_path = tmp_dir / f"compile_probe_{name}"
        if bin_path.exists():
            bin_path.unlink()
        cmd = base_cmd + ["-o", str(bin_path)]
        t0 = time.perf_counter()
        proc = _run_cmd(cmd)
        dt_s = time.perf_counter() - t0
        size_bytes = bin_path.stat().st_size if bin_path.exists() else 0
        out.append(
            {
                "mode": name,
                "compile_s": round(dt_s, 3),
                "binary_bytes": size_bytes,
                "binary_kib": round(size_bytes / 1024.0, 1),
                "ok": proc.returncode == 0,
                "stderr": proc.stderr.strip() if proc.returncode != 0 else "",
            }
        )
    return out


def _render_markdown(report: dict[str, Any]) -> str:
    lines: list[str] = []
    meta = report["meta"]
    lines.append("# Sluice Wave 3B Cross-Library Benchmark Summary")
    lines.append("")
    lines.append(f"- **Host**: `{meta['platform']}` (`{meta['machine']}`)")
    lines.append(f"- **Compiler**: `{meta['cxx']}`")
    lines.append(f"- **Mode**: `{'smoke' if meta['smoke'] else 'full'}`")
    lines.append("")

    # Suite 1
    lines.append("## Suite 1 — Mixed Fast/Slow + Hard 4 MiB Budget + Ordered Commit")
    lines.append("")
    lines.append("| Backend | Threads | Tasks | Throughput (req/s) | Short E2E P50/P99 (us) | Large E2E P50/P99 (us) | Peak RSS (MiB) | Steady dMalloc/dFree | Hash OK |")
    lines.append("| :--- | ---: | ---: | ---: | :---: | :---: | ---: | :---: | :---: |")
    for r in report.get("suite1", []):
        lines.append(
            f"| `{r['backend']}` | {r['threads']} | {r['total_tasks']} | {r['throughput_rps']:.1f} | "
            f"{r['short_e2e_p50_us']:.1f} / {r['short_e2e_p99_us']:.1f} | "
            f"{r['large_e2e_p50_us']:.1f} / {r['large_e2e_p99_us']:.1f} | "
            f"{r['peak_rss_mib']:.2f} | {r['delta_malloc']}/{r['delta_free']} | "
            f"{'PASS' if r['ok'] else 'FAIL'} |"
        )
    lines.append("")

    # Suite 2
    lines.append("## Suite 2 — TCP Loopback Echo (Sluice `modules/net` vs `libuv`)")
    lines.append("")
    lines.append("| Backend | Payload (B) | Messages | Msg/s | MiB/s | RTT P50/P99 (us) | Capabilities |")
    lines.append("| :--- | ---: | ---: | ---: | ---: | :---: | :--- |")
    for r in report.get("suite2", []):
        lines.append(
            f"| `{r['backend']}` | {r['payload_bytes']} | {r['messages']} | {r['msg_per_s']:.1f} | "
            f"{r['mb_per_s']:.2f} | {r['rtt_p50_us']:.1f} / {r['rtt_p99_us']:.1f} | `{r['caps']}` |"
        )
    lines.append("")

    # Suite 3
    lines.append("## Suite 3 — C++26 Sender Scheduling & Single-TU Compile Cost")
    lines.append("")
    lines.append("| Mode | Empty Sender (ops/s) | Empty (ns/op) | Light 200ns (ops/s) | Light (ns/op) | -O2 Compile (s) | Binary (KiB) |")
    lines.append("| :--- | ---: | ---: | ---: | ---: | ---: | ---: |")
    comp_map = {c["mode"]: c for c in report.get("suite3_compile", [])}
    for r in report.get("suite3", []):
        cm = comp_map.get(r["mode"], {})
        lines.append(
            f"| `{r['mode']}` | {r['empty_ops_per_s']:.0f} | {r['empty_ns_per_op']:.1f} | "
            f"{r['light_ops_per_s']:.0f} | {r['light_ns_per_op']:.1f} | "
            f"{cm.get('compile_s', 0.0):.3f} | {cm.get('binary_kib', 0.0):.1f} |"
        )
    lines.append("")

    # Suite 4
    s4 = report.get("suite4", {})
    lines.append("## Suite 4 — Python Concurrency & Rate Limiting")
    lines.append("")
    lines.append(f"- **Python**: `{s4.get('python_version', 'n/a')}` | **GIL**: `{s4.get('gil_status', 'n/a')}`")
    lines.append("")
    lines.append("| Backend | Gate/Sem (ops/s) | Gate P50/P99 (us) | Commit Batch (ops/s) | Rate Limiter (ops/s) | RL P50/P99 (us) |")
    lines.append("| :--- | ---: | :---: | ---: | ---: | :---: |")
    for r in s4.get("results", []):
        lines.append(
            f"| `{r['backend']}` | {r['gate_ops_per_s']:.0f} | "
            f"{r['gate_p50_us']:.2f} / {r['gate_p99_us']:.2f} | "
            f"{r['commit_batch_ops_per_s']:.0f} | {r['rate_limiter_ops_per_s']:.0f} | "
            f"{r['rate_limiter_p50_us']:.2f} / {r['rate_limiter_p99_us']:.2f} |"
        )
    lines.append("")
    return "\n".join(lines)


def main() -> int:
    script_dir = Path(__file__).resolve().parent
    repo_root = script_dir.parent.parent

    ap = argparse.ArgumentParser(description="Run Sluice Wave 3B cross-library benchmarks")
    ap.add_argument("--sluice-build", default="", help="Path to built Sluice directory (libsluice)")
    ap.add_argument("--sluice-net-build", default="", help="Optional path to built Sluice directory with modules/net")
    ap.add_argument("--asio-dir", default="/tmp/sluice-ext/asio/asio/include")
    ap.add_argument("--libuv-dir", default="/tmp/sluice-ext/libuv/include")
    ap.add_argument("--libuv-lib", default="")
    ap.add_argument("--stdexec-dir", default="/tmp/sluice-ext/stdexec/include")
    ap.add_argument("--python-dir", default="", help="Directory containing built sluice Python package")
    ap.add_argument("--build-dir", default="/tmp/sluice-cross-lib-build")
    ap.add_argument("--rust-target-dir", default="/tmp/sluice-cross-lib-rust")
    ap.add_argument("--cxx", default=os.environ.get("CXX", "g++"))
    ap.add_argument("--out-json", default="")
    ap.add_argument("--out-md", default="")
    ap.add_argument("--smoke", action="store_true")
    args = ap.parse_args()

    sluice_build = args.sluice_build or _find_first_existing(
        ["/tmp/sluice-w2-gcc-full", "/tmp/sluice-w1-gcc-rel", str(repo_root / "build")]
    )
    if not sluice_build:
        print("ERROR: --sluice-build not specified and no default build found", file=sys.stderr)
        return 2

    sluice_net_build = args.sluice_net_build or _find_first_existing(
        [
            sluice_build if Path(sluice_build, "modules", "net", "libsluice_net.so").exists() else "",
            "/tmp/sluice-w1-gcc-rel",
        ]
    )
    libuv_lib = args.libuv_lib or _find_first_existing(
        ["/tmp/sluice-ext/libuv-build/libuv.a", "/tmp/sluice-ext/libuv-build/libuv_a.a"]
    )
    python_dir = args.python_dir or _find_first_existing(
        [
            str(Path(sluice_build) / "bindings" / "python" / "python"),
            "/tmp/sluice-w2-gcc-full/bindings/python/python",
        ]
    )

    build_dir = Path(args.build_dir)
    build_dir.mkdir(parents=True, exist_ok=True)

    # 1. Configure & build isolated CMake project
    cmake_cmd = [
        "cmake",
        "-S", str(script_dir),
        "-B", str(build_dir),
        f"-DCMAKE_CXX_COMPILER={args.cxx}",
        f"-DSLUICE_SOURCE_DIR={repo_root}",
        f"-DSLUICE_BUILD_DIR={sluice_build}",
    ]
    if shutil.which("ninja"):
        cmake_cmd += ["-G", "Ninja"]
    if sluice_net_build:
        cmake_cmd.append(f"-DSLUICE_NET_BUILD_DIR={sluice_net_build}")
    if Path(args.asio_dir).exists():
        cmake_cmd.append(f"-DASIO_INCLUDE_DIR={args.asio_dir}")
    if Path(args.libuv_dir).exists() and libuv_lib:
        cmake_cmd.append(f"-DLIBUV_INCLUDE_DIR={args.libuv_dir}")
        cmake_cmd.append(f"-DLIBUV_LIBRARY={libuv_lib}")
    if Path(args.stdexec_dir).exists():
        cmake_cmd.append(f"-DSTDEXEC_INCLUDE_DIR={args.stdexec_dir}")

    cfg_proc = _run_cmd(cmake_cmd)
    if cfg_proc.returncode != 0:
        print(cfg_proc.stdout, file=sys.stderr)
        print(cfg_proc.stderr, file=sys.stderr)
        return 1

    bld_proc = _run_cmd(["cmake", "--build", str(build_dir), "-j", str(os.cpu_count() or 4)])
    if bld_proc.returncode != 0:
        print(bld_proc.stdout, file=sys.stderr)
        print(bld_proc.stderr, file=sys.stderr)
        return 1

    smoke_flag = ["--smoke"] if args.smoke else []
    report: dict[str, Any] = {
        "meta": {
            "platform": platform.platform(),
            "machine": platform.machine(),
            "cxx": args.cxx,
            "smoke": args.smoke,
            "sluice_build": sluice_build,
            "sluice_net_build": sluice_net_build,
        },
        "suite1": [],
        "suite2": [],
        "suite3": [],
        "suite3_compile": [],
        "suite4": {},
    }

    # 2. Suite 1: Sluice & Standalone Asio in separate processes (prevents VmHWM contamination)
    s1_bin = build_dir / "suite1_mixed_backpressure_bench"
    for s1_mode in ("sluice", "asio"):
        p1 = _run_cmd([str(s1_bin), "--mode", s1_mode, "--iters-per-us", "80"] + smoke_flag)
        if p1.returncode != 0:
            print(f"Suite 1 C++ ({s1_mode}) failed:\n{p1.stderr}", file=sys.stderr)
            return 1
        res_list = json.loads(p1.stdout).get("results", [])
        report["suite1"].extend(res_list)

    # Verify commit_hash parity between sluice and standalone_asio
    if len(report["suite1"]) >= 2:
        hashes = {r["backend"]: r["commit_hash"] for r in report["suite1"] if r.get("ok")}
        if len(set(hashes.values())) > 1:
            print(f"ERROR: Suite 1 commit_hash mismatch: {hashes}", file=sys.stderr)
            return 1

    # 2b. Suite 1: Rust Tokio baseline
    rust_dir = script_dir / "rust_tokio_suite1"
    if shutil.which("cargo") and (rust_dir / "Cargo.toml").exists():
        rust_env = os.environ.copy()
        rust_env["CARGO_TARGET_DIR"] = args.rust_target_dir
        rust_cmd = ["cargo", "run", "--release", "--offline", "--quiet", "--", "--iters-per-us", "80"] + smoke_flag
        pr = _run_cmd(rust_cmd, cwd=rust_dir, env=rust_env)
        if pr.returncode != 0:
            # Retry without --offline if cache needs resolution
            rust_cmd = ["cargo", "run", "--release", "--quiet", "--", "--iters-per-us", "80"] + smoke_flag
            pr = _run_cmd(rust_cmd, cwd=rust_dir, env=rust_env)
        if pr.returncode == 0 and pr.stdout.strip():
            report["suite1"].append(json.loads(pr.stdout.strip().splitlines()[-1]))
        else:
            print(f"WARNING: Rust Tokio Suite 1 skipped/failed: {pr.stderr.strip()}", file=sys.stderr)

    # 3. Suite 2: Sluice modules/net vs libuv
    s2_bin = build_dir / "suite2_net_echo_bench"
    if s2_bin.exists():
        p2 = _run_cmd([str(s2_bin)] + smoke_flag)
        if p2.returncode != 0:
            print(f"Suite 2 failed:\n{p2.stderr}", file=sys.stderr)
            return 1
        report["suite2"] = json.loads(p2.stdout)["results"]

    # 4. Suite 3: Sender runtime + single-TU -O2 compile time / binary size
    for bname in ("suite3_sender_sluice_m0", "suite3_sender_sluice_m1", "suite3_sender_stdexec"):
        s3_bin = build_dir / bname
        if s3_bin.exists():
            p3 = _run_cmd([str(s3_bin)] + smoke_flag)
            if p3.returncode != 0:
                print(f"Suite 3 ({bname}) failed:\n{p3.stderr}", file=sys.stderr)
                return 1
            report["suite3"].append(json.loads(p3.stdout))

    report["suite3_compile"] = _measure_suite3_compile(
        args.cxx,
        script_dir / "suite3_sender_bench.cc",
        repo_root / "include",
        Path(sluice_build),
        args.stdexec_dir,
        build_dir,
    )

    # 5. Suite 4: Python concurrency & rate limiting
    if python_dir and Path(python_dir, "sluice").exists():
        py_env = os.environ.copy()
        py_env["PYTHONPATH"] = f"{python_dir}:{py_env.get('PYTHONPATH', '')}".rstrip(":")
        ld_paths = [sluice_build, str(Path(sluice_build) / "modules" / "control"), str(Path(sluice_build) / "modules" / "telemetry")]
        py_env["LD_LIBRARY_PATH"] = ":".join(ld_paths + ([py_env["LD_LIBRARY_PATH"]] if py_env.get("LD_LIBRARY_PATH") else []))
        p4 = _run_cmd([sys.executable, str(script_dir / "py_cross_lib_bench.py")] + smoke_flag, env=py_env)
        if p4.returncode != 0:
            print(f"Suite 4 failed:\n{p4.stderr}", file=sys.stderr)
            return 1
        report["suite4"] = json.loads(p4.stdout)

    md_text = _render_markdown(report)
    if args.out_json:
        Path(args.out_json).parent.mkdir(parents=True, exist_ok=True)
        Path(args.out_json).write_text(json.dumps(report, indent=2) + "\n", encoding="utf-8")
    if args.out_md:
        Path(args.out_md).parent.mkdir(parents=True, exist_ok=True)
        Path(args.out_md).write_text(md_text + "\n", encoding="utf-8")

    print(md_text)
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
