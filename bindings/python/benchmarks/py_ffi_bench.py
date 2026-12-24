#!/usr/bin/env python3
"""Python FFI throughput & tail-latency benchmark for Sluice Wave 2C.

Measures:
  1. ByteGate.try_acquire + release single-thread & multi-thread throughput.
  2. OrderedCommitter.complete_batch vs try_submit throughput.
  3. AsyncCompletionQueue.watch_committer_window end-to-end latency (P50 / P99).
  4. Optional _control_ext.GcraRateLimiter single-thread & multi-thread throughput.
  5. Verifies sys._is_gil_enabled() is False when running under Py_GIL_DISABLED=1.
"""

from __future__ import annotations

import asyncio
import sys
import sysconfig
import threading
import time

import sluice
from sluice import (
    ByteGate,
    Engine,
    HAS_CONTROL_EXT,
    OrderedCommitter,
)
from sluice.asyncio import AsyncCompletionQueue


def _percentile(sorted_vals: list[float], pct: float) -> float:
    if not sorted_vals:
        return 0.0
    idx = int(len(sorted_vals) * pct)
    if idx >= len(sorted_vals):
        idx = len(sorted_vals) - 1
    return sorted_vals[idx]


def bench_bytegate_try_acquire(iters: int = 100_000, threads: int = 4) -> None:
    with Engine(compute_threads=1) as eng, ByteGate(eng, total_bytes=1 << 30) as gate:
        t0 = time.perf_counter()
        for _ in range(iters):
            lease = gate.try_acquire(64)
            assert lease is not None
            lease.release()
        dt = time.perf_counter() - t0
        print(f"ByteGate.try_acquire (1T): {iters / dt:,.0f} ops/s ({dt * 1e6 / iters:.2f} us/op)")

        per_thread = iters // threads
        barrier = threading.Barrier(threads)

        def worker() -> None:
            barrier.wait()
            for _ in range(per_thread):
                lease = gate.try_acquire(64)
                while lease is None:
                    lease = gate.try_acquire(64)
                lease.release()

        ths = [threading.Thread(target=worker) for _ in range(threads)]
        t0 = time.perf_counter()
        for th in ths:
            th.start()
        for th in ths:
            th.join()
        dt_mt = time.perf_counter() - t0
        total = per_thread * threads
        print(f"ByteGate.try_acquire ({threads}T): {total / dt_mt:,.0f} ops/s ({dt_mt * 1e6 / total:.2f} us/op)")


def bench_committer_batch_vs_single(total_items: int = 65_536, batch_size: int = 64) -> None:
    payload = object()
    with Engine(compute_threads=1) as eng:
        with OrderedCommitter(eng, max_reorder_window=batch_size * 2) as comm:
            t0 = time.perf_counter()
            for base in range(0, total_items, batch_size):
                for off in range(batch_size):
                    ok = comm.try_submit(base + off, payload)
                    assert ok
                comm.drain_ready()
            dt_single = time.perf_counter() - t0

        with OrderedCommitter(eng, max_reorder_window=batch_size * 2) as comm:
            t0 = time.perf_counter()
            for base in range(0, total_items, batch_size):
                batch = [(base + off, payload) for off in range(batch_size)]
                sub, rc = comm.complete_batch(batch)
                assert sub == batch_size and rc == 0
                comm.drain_ready()
            dt_batch = time.perf_counter() - t0

    single_ops = total_items / dt_single
    batch_ops = total_items / dt_batch
    print(f"OrderedCommitter.try_submit:     {single_ops:,.0f} items/s")
    print(f"OrderedCommitter.complete_batch: {batch_ops:,.0f} items/s ({batch_ops / single_ops:.2f}x)")


def bench_asyncio_watch_window(iters: int = 1000) -> None:
    async def _run() -> list[float]:
        lat_us: list[float] = []
        with Engine(compute_threads=1) as eng:
            with OrderedCommitter(eng, max_reorder_window=2, max_window_watches=8) as comm:
                async with AsyncCompletionQueue() as ac:
                    for i in range(iters):
                        target = i + 2
                        fut = asyncio.create_task(ac.watch_committer_window(comm, target))
                        await asyncio.sleep(0)
                        t0 = time.perf_counter()
                        assert comm.try_submit(i, i)
                        comm.drain_ready()
                        await fut
                        lat_us.append((time.perf_counter() - t0) * 1e6)
        return lat_us

    lat_us = sorted(asyncio.run(_run()))
    p50 = _percentile(lat_us, 0.50)
    p99 = _percentile(lat_us, 0.99)
    print(f"AsyncCQ.watch_committer_window ({iters} iters): P50={p50:.1f} us, P99={p99:.1f} us")


def bench_gcra_control_ext(iters: int = 200_000, threads: int = 4) -> None:
    if not HAS_CONTROL_EXT or sluice._control_ext is None:
        print("GcraRateLimiter: skipped (_control_ext not built)")
        return
    lim = sluice._control_ext.GcraRateLimiter(rate_per_sec=1e12, burst=1e9)
    t0 = time.perf_counter()
    for _ in range(iters):
        lim.try_acquire(1.0)
    dt = time.perf_counter() - t0
    print(f"GcraRateLimiter.try_acquire (1T): {iters / dt:,.0f} ops/s ({dt * 1e6 / iters:.2f} us/op)")

    per_thread = iters // threads
    barrier = threading.Barrier(threads)

    def worker() -> None:
        barrier.wait()
        for _ in range(per_thread):
            lim.try_acquire(1.0)

    ths = [threading.Thread(target=worker) for _ in range(threads)]
    t0 = time.perf_counter()
    for th in ths:
        th.start()
    for th in ths:
        th.join()
    dt_mt = time.perf_counter() - t0
    total = per_thread * threads
    print(f"GcraRateLimiter.try_acquire ({threads}T): {total / dt_mt:,.0f} ops/s ({dt_mt * 1e6 / total:.2f} us/op)")


def main() -> None:
    gil_disabled_build = bool(sysconfig.get_config_var("Py_GIL_DISABLED"))
    is_gil_enabled_fn = getattr(sys, "_is_gil_enabled", None)
    gil_enabled = is_gil_enabled_fn() if callable(is_gil_enabled_fn) else True
    print(
        f"Python {sys.version.split()[0]} | Py_GIL_DISABLED={int(gil_disabled_build)} "
        f"| gil_enabled={gil_enabled} | abi=0x{sluice.abi_version():08x} "
        f"| control_ext={HAS_CONTROL_EXT} | telemetry_ext={sluice.HAS_TELEMETRY_EXT}"
    )
    if gil_disabled_build:
        assert gil_enabled is False, "Expected GIL to remain disabled after importing sluice extensions"

    bench_bytegate_try_acquire()
    bench_committer_batch_vs_single()
    bench_asyncio_watch_window()
    bench_gcra_control_ext()


if __name__ == "__main__":
    main()
