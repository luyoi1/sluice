#!/usr/bin/env python3
"""v1.1.1 Performance Root-Cause Diagnosis Runner (zero third-party dependencies).

Produces raw JSON artifacts under /tmp/sluice-heavy-diag/ covering:
  - Suspense A: Linux net backend ablation matrix
      (epoll / io_uring(legacy) / io_uring(modern) + single-feature disables
       DEFER / MSG_RING / FIXED_FILES / MULTISHOT) x (4K / 64K / 256K) x (C=1 / 8 / 32)
      plus exact 5,000-msg C=1 replication for 4 KiB & 64 KiB.
  - Suspense B: Suite 1 mixed fast/slow backpressure ablation
      (fast_reserve_pct=25, R=1) vs (0%, R=1) vs (25%, R=0) vs (0%, R=0)
      with per-stage breakdown (ByteGate / PriorityPool / ResourceLane / Compute / OrderedCommitter),
      plus standalone_asio & rust_tokio baselines in the same host window.
"""

from __future__ import annotations

import argparse
import datetime
import json
import os
import platform
import shutil
import statistics
import subprocess
import sys
from pathlib import Path
from typing import Any


def _median(vals: list[float]) -> float:
    if not vals:
        return 0.0
    return float(statistics.median(vals))


def _summarize_net_runs(runs: list[dict[str, Any]]) -> dict[str, Any]:
    if not runs:
        return {}
    first = runs[0]
    return {
        "mode": first.get("mode", ""),
        "conns": first.get("conns", 0),
        "msgs_per_conn": first.get("msgs_per_conn", 0),
        "total_msgs": first.get("total_msgs", 0),
        "payload_bytes": first.get("payload_bytes", 0),
        "repeats": len(runs),
        "elapsed_ms_median": round(_median([float(r["elapsed_ms"]) for r in runs]), 3),
        "msg_per_s_median": round(_median([float(r["msg_per_s"]) for r in runs]), 1),
        "mb_per_s_median": round(_median([float(r["mb_per_s"]) for r in runs]), 2),
        "p50_us_median": round(_median([float(r["p50_us"]) for r in runs]), 2),
        "p95_us_median": round(_median([float(r["p95_us"]) for r in runs]), 2),
        "p99_us_median": round(_median([float(r["p99_us"]) for r in runs]), 2),
        "caps": first.get("caps", {}),
        "mshot": first.get("mshot", {}),
    }


def _summarize_suite1_runs(runs: list[dict[str, Any]]) -> dict[str, Any]:
    if not runs:
        return {}
    first = runs[0]
    out: dict[str, Any] = {
        "backend": first.get("backend", ""),
        "threads": first.get("threads", 0),
        "total_tasks": first.get("total_tasks", 0),
        "repeats": len(runs),
        "wall_ms_median": round(_median([float(r["wall_ms"]) for r in runs]), 2),
        "throughput_rps_median": round(_median([float(r["throughput_rps"]) for r in runs]), 2),
        "short_e2e_p50_us_median": round(_median([float(r["short_e2e_p50_us"]) for r in runs]), 2),
        "short_e2e_p99_us_median": round(_median([float(r["short_e2e_p99_us"]) for r in runs]), 2),
        "large_e2e_p50_us_median": round(_median([float(r["large_e2e_p50_us"]) for r in runs]), 2),
        "large_e2e_p99_us_median": round(_median([float(r["large_e2e_p99_us"]) for r in runs]), 2),
        "peak_rss_mib_median": round(_median([float(r["peak_rss_mib"]) for r in runs]), 2),
        "delta_malloc_median": int(round(_median([float(r["delta_malloc"]) for r in runs]))),
        "delta_free_median": int(round(_median([float(r["delta_free"]) for r in runs]))),
        "commit_hash": first.get("commit_hash"),
        "all_ok": all(bool(r.get("ok")) for r in runs),
    }
    if "breakdown" in first:
        b0 = first["breakdown"]
        bd_summary: dict[str, Any] = {
            "fast_reserve_pct": b0.get("fast_reserve_pct"),
            "fast_reserve_lanes": b0.get("fast_reserve_lanes"),
            "fast_reserve_bytes": b0.get("fast_reserve_bytes"),
            "sum_compute_ms_median": round(
                _median([float(r["breakdown"]["sum_compute_ms"]) for r in runs]), 2
            ),
            "worker_utilization_pct_median": round(
                _median([float(r["breakdown"]["worker_utilization_pct"]) for r in runs]), 2
            ),
            "committer_tail_wait_ms_median": round(
                _median([float(r["breakdown"]["committer_tail_wait_ms"]) for r in runs]), 2
            ),
        }
        for bucket in ("all", "short", "large"):
            bs = [r["breakdown"][bucket] for r in runs]
            bd_summary[bucket] = {
                k: round(_median([float(b[k]) for b in bs]), 2)
                for k in (
                    "e2e_avg_us",
                    "gate_wait_avg_us",
                    "gate_wait_p50_us",
                    "gate_wait_p99_us",
                    "gate_wait_pct_of_e2e",
                    "pool_queue_avg_us",
                    "pool_queue_p50_us",
                    "pool_queue_p99_us",
                    "pool_queue_pct_of_e2e",
                    "lane_wait_avg_us",
                    "lane_wait_p50_us",
                    "lane_wait_p99_us",
                    "lane_wait_pct_of_e2e",
                    "compute_avg_us",
                    "compute_p50_us",
                    "compute_p99_us",
                    "compute_pct_of_e2e",
                    "commit_submit_avg_us",
                    "commit_submit_p50_us",
                    "commit_submit_p99_us",
                    "commit_reorder_wait_avg_us",
                    "commit_reorder_wait_p99_us",
                )
            }
        out["breakdown"] = bd_summary
    return out


def _run_cmd(
    cmd: list[str],
    *,
    env_overrides: dict[str, str] | None = None,
    cwd: Path | None = None,
    timeout_s: int = 120,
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


def _find_first_executable(candidates: list[str]) -> str:
    for c in candidates:
        if c and Path(c).is_file() and os.access(c, os.X_OK):
            return c
    return ""


def _net_ablation_configs(uring_bin: str, epoll_bin: str) -> list[dict[str, Any]]:
    configs: list[dict[str, Any]] = []
    if epoll_bin:
        configs.append({
            "id": "epoll",
            "bin": epoll_bin,
            "env": {},
            "extra_args": [],
        })
    if uring_bin:
        configs.extend([
            {
                "id": "io_uring_legacy",
                "bin": uring_bin,
                "env": {"SLUICE_NET_URING_FORCE_LEGACY": "1"},
                "extra_args": [],
            },
            {
                "id": "io_uring_modern",
                "bin": uring_bin,
                "env": {},
                "extra_args": [],
            },
            {
                "id": "io_uring_disable_defer",
                "bin": uring_bin,
                "env": {"SLUICE_NET_URING_DISABLE_DEFER": "1"},
                "extra_args": [],
            },
            {
                "id": "io_uring_disable_msg_ring",
                "bin": uring_bin,
                "env": {"SLUICE_NET_URING_DISABLE_MSG_RING": "1"},
                "extra_args": [],
            },
            {
                "id": "io_uring_disable_fixed_files",
                "bin": uring_bin,
                "env": {"SLUICE_NET_URING_DISABLE_FIXED_FILES": "1"},
                "extra_args": [],
            },
            {
                "id": "io_uring_disable_multishot",
                "bin": uring_bin,
                "env": {"SLUICE_NET_URING_DISABLE_MULTISHOT": "1"},
                "extra_args": [],
            },
        ])
    return configs


def _msgs_per_conn_for_cell(payload_bytes: int, conns: int, smoke: bool) -> int:
    if smoke:
        return max(8, 32 // max(1, conns))
    target_total = 2000 if payload_bytes <= 4096 else (1000 if payload_bytes <= 65536 else 400)
    return max(16, (target_total + conns - 1) // conns)


def run_suspense_a(
    uring_bin: str,
    epoll_bin: str,
    *,
    smoke: bool,
    repeats: int,
) -> dict[str, Any]:
    configs = _net_ablation_configs(uring_bin, epoll_bin)
    if not configs:
        return {"skipped": True, "reason": "No net_ablation_bench binary found"}

    payloads = [4096, 65536] if smoke else [4096, 65536, 262144]
    conns_list = [1, 8] if smoke else [1, 8, 32]

    matrix_results: list[dict[str, Any]] = []
    for payload in payloads:
        for conns in conns_list:
            msgs = _msgs_per_conn_for_cell(payload, conns, smoke)
            for cfg in configs:
                cmd = [
                    cfg["bin"],
                    "--conns", str(conns),
                    "--messages", str(msgs),
                    "--payload-bytes", str(payload),
                    "--json",
                ] + cfg["extra_args"]
                runs: list[dict[str, Any]] = []
                for _ in range(repeats):
                    proc = _run_cmd(cmd, env_overrides=cfg["env"])
                    if proc.returncode != 0:
                        raise RuntimeError(
                            f"Suspense A cell {cfg['id']} p={payload} c={conns} failed "
                            f"(rc={proc.returncode}): {proc.stderr.strip()}"
                        )
                    line = proc.stdout.strip().splitlines()[-1]
                    runs.append(json.loads(line))
                matrix_results.append({
                    "config_id": cfg["id"],
                    "payload_bytes": payload,
                    "conns": conns,
                    "msgs_per_conn": msgs,
                    "command": cmd,
                    "env_overrides": cfg["env"],
                    "summary": _summarize_net_runs(runs),
                    "raw_runs": runs,
                })

    # Exact v1.1.0 C=1 5,000-msg replication for 4 KiB & 64 KiB (skipped in --smoke)
    v110_replication: list[dict[str, Any]] = []
    if not smoke:
        for payload in (4096, 65536):
            for cfg in configs:
                cmd = [
                    cfg["bin"],
                    "--conns", "1",
                    "--messages", "5000",
                    "--payload-bytes", str(payload),
                    "--json",
                ] + cfg["extra_args"]
                runs = []
                for _ in range(repeats):
                    proc = _run_cmd(cmd, env_overrides=cfg["env"])
                    if proc.returncode != 0:
                        raise RuntimeError(
                            f"Suspense A v110_rep {cfg['id']} p={payload} failed "
                            f"(rc={proc.returncode}): {proc.stderr.strip()}"
                        )
                    runs.append(json.loads(proc.stdout.strip().splitlines()[-1]))
                v110_replication.append({
                    "config_id": cfg["id"],
                    "payload_bytes": payload,
                    "conns": 1,
                    "msgs_per_conn": 5000,
                    "command": cmd,
                    "env_overrides": cfg["env"],
                    "summary": _summarize_net_runs(runs),
                    "raw_runs": runs,
                })

    return {
        "skipped": False,
        "uring_bin": uring_bin,
        "epoll_bin": epoll_bin,
        "repeats": repeats,
        "matrix": matrix_results,
        "v110_5k_replication": v110_replication,
    }


def run_suspense_b(
    suite1_bin: str,
    rust_dir: Path,
    rust_target_dir: str,
    *,
    smoke: bool,
    repeats: int,
    iters_per_us: int,
) -> dict[str, Any]:
    if not suite1_bin:
        return {"skipped": True, "reason": "No suite1_mixed_backpressure_bench binary found"}

    tasks = 100 if smoke else 400
    configs: list[dict[str, Any]] = [
        {
            "id": "sluice_reserve_25pct_R1",
            "kind": "cpp",
            "cmd": [
                suite1_bin, "--mode", "sluice",
                "--tasks", str(tasks), "--workers", "4",
                "--iters-per-us", str(iters_per_us),
                "--fast-reserve-pct", "25", "--fast-reserve-lanes", "1",
                "--print-breakdown",
            ],
        },
        {
            "id": "sluice_reserve_0pct_R1",
            "kind": "cpp",
            "cmd": [
                suite1_bin, "--mode", "sluice",
                "--tasks", str(tasks), "--workers", "4",
                "--iters-per-us", str(iters_per_us),
                "--fast-reserve-pct", "0", "--fast-reserve-lanes", "1",
                "--print-breakdown",
            ],
        },
        {
            "id": "sluice_reserve_25pct_R0",
            "kind": "cpp",
            "cmd": [
                suite1_bin, "--mode", "sluice",
                "--tasks", str(tasks), "--workers", "4",
                "--iters-per-us", str(iters_per_us),
                "--fast-reserve-pct", "25", "--fast-reserve-lanes", "0",
                "--print-breakdown",
            ],
        },
        {
            "id": "sluice_reserve_0pct_R0",
            "kind": "cpp",
            "cmd": [
                suite1_bin, "--mode", "sluice",
                "--tasks", str(tasks), "--workers", "4",
                "--iters-per-us", str(iters_per_us),
                "--fast-reserve-pct", "0", "--fast-reserve-lanes", "0",
                "--print-breakdown",
            ],
        },
        {
            "id": "standalone_asio",
            "kind": "cpp_optional",
            "cmd": [
                suite1_bin, "--mode", "asio",
                "--tasks", str(tasks), "--workers", "4",
                "--iters-per-us", str(iters_per_us),
            ],
        },
    ]

    entries: list[dict[str, Any]] = []
    seen_hashes: dict[str, int] = {}

    for cfg in configs:
        runs: list[dict[str, Any]] = []
        skipped_optional = False
        for _ in range(repeats):
            proc = _run_cmd(cfg["cmd"])
            if proc.returncode != 0:
                if cfg["kind"] == "cpp_optional":
                    skipped_optional = True
                    break
                raise RuntimeError(
                    f"Suspense B {cfg['id']} failed (rc={proc.returncode}): {proc.stderr.strip()}"
                )
            parsed = json.loads(proc.stdout.strip().splitlines()[-1])
            res_list = parsed.get("results", [])
            if not res_list:
                if cfg["kind"] == "cpp_optional":
                    skipped_optional = True
                    break
                raise RuntimeError(f"Suspense B {cfg['id']} returned empty results")
            runs.append(res_list[0])
        if skipped_optional:
            continue
        summary = _summarize_suite1_runs(runs)
        if summary.get("commit_hash") is not None:
            seen_hashes[cfg["id"]] = int(summary["commit_hash"])
        entries.append({
            "config_id": cfg["id"],
            "command": cfg["cmd"],
            "summary": summary,
            "raw_runs": runs,
        })

    # Optional Rust Tokio baseline in the same window
    if shutil.which("cargo") and (rust_dir / "Cargo.toml").exists():
        rust_env = {"CARGO_TARGET_DIR": rust_target_dir}
        rust_cmd = [
            "cargo", "run", "--release", "--offline", "--quiet", "--",
            "--tasks", str(tasks), "--workers", "4", "--iters-per-us", str(iters_per_us),
        ]
        probe = _run_cmd(rust_cmd, cwd=rust_dir, env_overrides=rust_env)
        if probe.returncode != 0:
            rust_cmd = [
                "cargo", "run", "--release", "--quiet", "--",
                "--tasks", str(tasks), "--workers", "4", "--iters-per-us", str(iters_per_us),
            ]
            probe = _run_cmd(rust_cmd, cwd=rust_dir, env_overrides=rust_env)
        if probe.returncode == 0 and probe.stdout.strip():
            runs = [json.loads(probe.stdout.strip().splitlines()[-1])]
            for _ in range(repeats - 1):
                pr = _run_cmd(rust_cmd, cwd=rust_dir, env_overrides=rust_env)
                if pr.returncode != 0 or not pr.stdout.strip():
                    raise RuntimeError(f"Rust Tokio repeat failed: {pr.stderr.strip()}")
                runs.append(json.loads(pr.stdout.strip().splitlines()[-1]))
            summary = _summarize_suite1_runs(runs)
            if summary.get("commit_hash") is not None:
                seen_hashes["rust_tokio"] = int(summary["commit_hash"])
            entries.append({
                "config_id": "rust_tokio",
                "command": rust_cmd,
                "cwd": str(rust_dir),
                "summary": summary,
                "raw_runs": runs,
            })

    unique_hashes = set(seen_hashes.values())
    hash_parity_ok = (len(unique_hashes) == 1) if seen_hashes else False
    if seen_hashes and not hash_parity_ok:
        raise RuntimeError(f"Suspense B commit_hash mismatch across configs: {seen_hashes}")

    return {
        "skipped": False,
        "suite1_bin": suite1_bin,
        "tasks": tasks,
        "iters_per_us": iters_per_us,
        "repeats": repeats,
        "commit_hash_parity_ok": hash_parity_ok,
        "commit_hashes": seen_hashes,
        "configs": entries,
    }


def _run_self_test() -> int:
    sample_net = [
        {
            "mode": "io_uring(modern)", "conns": 1, "msgs_per_conn": 100,
            "total_msgs": 100, "payload_bytes": 65536, "elapsed_ms": 5.0,
            "msg_per_s": 20000.0, "mb_per_s": 2500.0, "p50_us": 40.0, "p95_us": 80.0, "p99_us": 120.0,
            "caps": {"defer": 1}, "mshot": {"acc": 0, "rcv": 0, "enobufs": 0},
        },
        {
            "mode": "io_uring(modern)", "conns": 1, "msgs_per_conn": 100,
            "total_msgs": 100, "payload_bytes": 65536, "elapsed_ms": 4.0,
            "msg_per_s": 25000.0, "mb_per_s": 3125.0, "p50_us": 35.0, "p95_us": 70.0, "p99_us": 100.0,
            "caps": {"defer": 1}, "mshot": {"acc": 0, "rcv": 0, "enobufs": 0},
        },
        {
            "mode": "io_uring(modern)", "conns": 1, "msgs_per_conn": 100,
            "total_msgs": 100, "payload_bytes": 65536, "elapsed_ms": 4.5,
            "msg_per_s": 22222.2, "mb_per_s": 2777.8, "p50_us": 38.0, "p95_us": 75.0, "p99_us": 110.0,
            "caps": {"defer": 1}, "mshot": {"acc": 0, "rcv": 0, "enobufs": 0},
        },
    ]
    sn = _summarize_net_runs(sample_net)
    assert sn["msg_per_s_median"] == 22222.2, sn
    assert sn["p99_us_median"] == 110.0, sn

    cfgs = _net_ablation_configs("/bin/true", "/bin/true")
    ids = [c["id"] for c in cfgs]
    expected_ids = [
        "epoll",
        "io_uring_legacy",
        "io_uring_modern",
        "io_uring_disable_defer",
        "io_uring_disable_msg_ring",
        "io_uring_disable_fixed_files",
        "io_uring_disable_multishot",
    ]
    assert ids == expected_ids, f"unexpected ablation config ids: {ids}"
    assert _msgs_per_conn_for_cell(4096, 1, False) == 2000
    assert _msgs_per_conn_for_cell(65536, 32, False) == 32
    assert _msgs_per_conn_for_cell(4096, 8, True) == 8

    print("diag_v111_perf.py --self-test PASS")
    return 0


def main() -> int:
    repo_root = Path(__file__).resolve().parents[2]
    ap = argparse.ArgumentParser(description="Sluice v1.1.1 performance root-cause diagnosis runner")
    ap.add_argument("--out-dir", default="/tmp/sluice-heavy-diag", help="Output directory for raw JSON")
    ap.add_argument("--uring-bin", default="", help="Path to IO_URING net_ablation_bench executable")
    ap.add_argument("--epoll-bin", default="", help="Path to EPOLL net_ablation_bench executable")
    ap.add_argument("--suite1-bin", default="", help="Path to suite1_mixed_backpressure_bench executable")
    ap.add_argument("--rust-target-dir", default="/tmp/sluice-cross-lib-rust")
    ap.add_argument("--repeats", type=int, default=0, help="Repeats per cell (default: 3 full, 1 smoke)")
    ap.add_argument("--iters-per-us", type=int, default=80, help="Suite 1 deterministic compute iters/us")
    ap.add_argument("--smoke", action="store_true", help="Fast smoke run")
    ap.add_argument("--skip-a", action="store_true", help="Skip Suspense A (net backend ablation)")
    ap.add_argument("--skip-b", action="store_true", help="Skip Suspense B (Suite 1 breakdown)")
    ap.add_argument("--self-test", action="store_true", help="Run pure-Python self-test and exit")
    args = ap.parse_args()

    if args.self_test:
        return _run_self_test()

    repeats = args.repeats if args.repeats > 0 else (1 if args.smoke else 3)
    suite1_repeats = args.repeats if args.repeats > 0 else (1 if args.smoke else 5)

    uring_bin = args.uring_bin or _find_first_executable([
        "/tmp/sluice-heavy-uring/net_ablation_bench",
        "/tmp/sluice-heavy-gcc/net_ablation_bench",
        "/tmp/sluice-w1-gcc-rel/net_ablation_bench",
        str(repo_root / "build" / "net_ablation_bench"),
    ])
    epoll_bin = args.epoll_bin or _find_first_executable([
        "/tmp/sluice-heavy-epoll/net_ablation_bench",
        "/tmp/sluice-w1-epoll/net_ablation_bench",
    ])
    suite1_bin = args.suite1_bin or _find_first_executable([
        "/tmp/sluice-cross-lib-build/suite1_mixed_backpressure_bench",
        "/tmp/sluice-heavy-cross/suite1_mixed_backpressure_bench",
    ])

    out_dir = Path(args.out_dir)
    out_dir.mkdir(parents=True, exist_ok=True)

    meta = {
        "timestamp_utc": datetime.datetime.now(datetime.timezone.utc).isoformat(),
        "platform": platform.platform(),
        "kernel": platform.release(),
        "machine": platform.machine(),
        "cpu_count": os.cpu_count(),
        "smoke": args.smoke,
        "repeats_a": repeats,
        "repeats_b": suite1_repeats,
    }

    suspense_a: dict[str, Any] = {"skipped": True, "reason": "--skip-a"}
    suspense_b: dict[str, Any] = {"skipped": True, "reason": "--skip-b"}

    if not args.skip_a:
        suspense_a = run_suspense_a(uring_bin, epoll_bin, smoke=args.smoke, repeats=repeats)
        (out_dir / "suspense_a_net.json").write_text(
            json.dumps({"meta": meta, "suspense_a": suspense_a}, indent=2),
            encoding="utf-8",
        )

    if not args.skip_b:
        rust_dir = repo_root / "benchmarks" / "cross_lib" / "rust_tokio_suite1"
        suspense_b = run_suspense_b(
            suite1_bin,
            rust_dir,
            args.rust_target_dir,
            smoke=args.smoke,
            repeats=suite1_repeats,
            iters_per_us=args.iters_per_us,
        )
        (out_dir / "suspense_b_suite1.json").write_text(
            json.dumps({"meta": meta, "suspense_b": suspense_b}, indent=2),
            encoding="utf-8",
        )

    summary = {
        "meta": meta,
        "suspense_a": suspense_a,
        "suspense_b": suspense_b,
    }
    summary_path = out_dir / "diag_v111_summary.json"
    summary_path.write_text(json.dumps(summary, indent=2), encoding="utf-8")
    print(f"Wrote v1.1.1 performance diagnosis artifacts to {out_dir}")
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
