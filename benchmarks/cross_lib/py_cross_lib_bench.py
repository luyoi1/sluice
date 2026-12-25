#!/usr/bin/env python3
"""Suite 4 Cross-Library Benchmark (Python):
Compares Sluice Python bindings (ByteGate + OrderedCommitter.complete_batch +
_control_ext.GcraRateLimiter) against Python stdlib (asyncio.Semaphore +
ThreadPoolExecutor + dict reorder + pure-Python token bucket).

Outputs machine-readable JSON to stdout.
"""

from __future__ import annotations

import argparse
import asyncio
from concurrent.futures import ThreadPoolExecutor
import json
import sys
import threading
import time
from typing import Any


def _gil_status() -> str:
    fn = getattr(sys, "_is_gil_enabled", None)
    if fn is None:
        return "enabled (legacy CPython)"
    return "enabled" if fn() else "disabled (free-threaded)"


def _percentile_us(ns_vals: list[int], q: float) -> float:
    if not ns_vals:
        return 0.0
    s = sorted(ns_vals)
    idx = int((len(s) - 1) * q)
    return s[idx] / 1000.0


def bench_sluice(iters: int, batch_size: int, threads: int) -> dict[str, Any]:
    import sluice
    from sluice import ByteGate, Engine, HAS_CONTROL_EXT, OrderedCommitter

    # 1. ByteGate try_acquire/release (multi-threaded)
    with Engine(compute_threads=1) as eng, ByteGate(eng, total_bytes=1 << 30) as gate:
        per_t = iters // threads
        barrier = threading.Barrier(threads)
        lats_all: list[list[int]] = [[] for _ in range(threads)]

        def gate_worker(tid: int) -> None:
            local_lats = lats_all[tid]
            barrier.wait()
            for _ in range(per_t):
                t0 = time.perf_counter_ns()
                lease = gate.try_acquire(64)
                while lease is None:
                    lease = gate.try_acquire(64)
                lease.release()
                local_lats.append(time.perf_counter_ns() - t0)

        ths = [threading.Thread(target=gate_worker, args=(i,)) for i in range(threads)]
        t_start = time.perf_counter()
        for th in ths:
            th.start()
        for th in ths:
            th.join()
        gate_dt = time.perf_counter() - t_start
        merged = [x for sub in lats_all for x in sub]
        gate_ops = (per_t * threads) / gate_dt if gate_dt > 0 else 0.0
        gate_p50 = _percentile_us(merged, 0.50)
        gate_p99 = _percentile_us(merged, 0.99)

    # 2. OrderedCommitter.complete_batch + drain_ready throughput
    with Engine(compute_threads=1) as eng:
        window = max(batch_size * 4, 512)
        with OrderedCommitter(eng, window) as comm:
            committed = 0
            t0 = time.perf_counter()
            ord_idx = 0
            while ord_idx < iters:
                n = min(batch_size, iters - ord_idx)
                batch = [(ord_idx + k, None) for k in range(n)]
                accepted, _ec = comm.complete_batch(batch)
                assert accepted == n
                ready = comm.drain_ready()
                committed += len(ready)
                ord_idx += n
            comm.finish(iters)
            ready = comm.drain_ready()
            committed += len(ready)
            comm_dt = time.perf_counter() - t0
            assert committed == iters
            comm_ops = iters / comm_dt if comm_dt > 0 else 0.0

    # 3. _control_ext.GcraRateLimiter throughput (if built)
    rl_ops = 0.0
    rl_p50 = 0.0
    rl_p99 = 0.0
    if HAS_CONTROL_EXT:
        limiter = sluice._control_ext.GcraRateLimiter(rate_per_sec=1e12, burst=1e9)
        rl_lats: list[int] = []
        t0 = time.perf_counter()
        for _ in range(iters):
            ts = time.perf_counter_ns()
            ok, _ = limiter.try_acquire(1.0)
            assert ok
            rl_lats.append(time.perf_counter_ns() - ts)
        rl_dt = time.perf_counter() - t0
        rl_ops = iters / rl_dt if rl_dt > 0 else 0.0
        rl_p50 = _percentile_us(rl_lats, 0.50)
        rl_p99 = _percentile_us(rl_lats, 0.99)

    return {
        "backend": "sluice_python",
        "has_control_ext": HAS_CONTROL_EXT,
        "threads": threads,
        "iters": iters,
        "gate_ops_per_s": round(gate_ops, 2),
        "gate_p50_us": round(gate_p50, 3),
        "gate_p99_us": round(gate_p99, 3),
        "commit_batch_ops_per_s": round(comm_ops, 2),
        "rate_limiter_ops_per_s": round(rl_ops, 2),
        "rate_limiter_p50_us": round(rl_p50, 3),
        "rate_limiter_p99_us": round(rl_p99, 3),
        "ok": True,
    }


def bench_python_stdlib(iters: int, batch_size: int, threads: int) -> dict[str, Any]:
    # 1. asyncio.Semaphore + ThreadPoolExecutor budget acquire/release
    async def run_async_sem() -> tuple[float, float, float]:
        sem = asyncio.Semaphore(1024)
        lats: list[int] = []

        async def worker(n: int) -> None:
            for _ in range(n):
                t0 = time.perf_counter_ns()
                async with sem:
                    pass
                lats.append(time.perf_counter_ns() - t0)

        per_t = iters // threads
        t_start = time.perf_counter()
        await asyncio.gather(*(worker(per_t) for _ in range(threads)))
        dt = time.perf_counter() - t_start
        ops = (per_t * threads) / dt if dt > 0 else 0.0
        return ops, _percentile_us(lats, 0.50), _percentile_us(lats, 0.99)

    gate_ops, gate_p50, gate_p99 = asyncio.run(run_async_sem())

    # 2. Pure-Python dict ordered commit + ThreadPoolExecutor baseline
    reorder: dict[int, None] = {}
    next_ord = 0
    committed = 0
    mu = threading.Lock()
    with ThreadPoolExecutor(max_workers=1) as _pool:
        t0 = time.perf_counter()
        ord_idx = 0
        while ord_idx < iters:
            n = min(batch_size, iters - ord_idx)
            with mu:
                for k in range(n):
                    reorder[ord_idx + k] = None
                while next_ord in reorder:
                    del reorder[next_ord]
                    next_ord += 1
                    committed += 1
            ord_idx += n
        comm_dt = time.perf_counter() - t0
    assert committed == iters
    comm_ops = iters / comm_dt if comm_dt > 0 else 0.0

    # 3. Pure-Python thread-safe GCRA rate limiter baseline
    rl_mu = threading.Lock()
    tat = 0.0
    emission = 1.0 / 1e12
    burst = 1e9 * emission
    rl_lats: list[int] = []
    t0 = time.perf_counter()
    for _ in range(iters):
        ts = time.perf_counter_ns()
        now = ts * 1e-9
        with rl_mu:
            new_tat = max(now, tat) + emission
            if new_tat - now <= burst:
                tat = new_tat
        rl_lats.append(time.perf_counter_ns() - ts)
    rl_dt = time.perf_counter() - t0
    rl_ops = iters / rl_dt if rl_dt > 0 else 0.0

    return {
        "backend": "python_stdlib",
        "has_control_ext": False,
        "threads": threads,
        "iters": iters,
        "gate_ops_per_s": round(gate_ops, 2),
        "gate_p50_us": round(gate_p50, 3),
        "gate_p99_us": round(gate_p99, 3),
        "commit_batch_ops_per_s": round(comm_ops, 2),
        "rate_limiter_ops_per_s": round(rl_ops, 2),
        "rate_limiter_p50_us": round(_percentile_us(rl_lats, 0.50), 3),
        "rate_limiter_p99_us": round(_percentile_us(rl_lats, 0.99), 3),
        "ok": True,
    }


def main() -> int:
    ap = argparse.ArgumentParser(description="Suite 4 Python cross-library benchmark")
    ap.add_argument("--iters", type=int, default=40_000)
    ap.add_argument("--batch-size", type=int, default=64)
    ap.add_argument("--threads", type=int, default=4)
    ap.add_argument("--smoke", action="store_true")
    args = ap.parse_args()

    iters = 4_000 if args.smoke else args.iters
    out = {
        "suite": "suite4_python_concurrency",
        "python_version": sys.version.split()[0],
        "gil_status": _gil_status(),
        "results": [
            bench_sluice(iters, args.batch_size, args.threads),
            bench_python_stdlib(iters, args.batch_size, args.threads),
        ],
    }
    print(json.dumps(out))
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
