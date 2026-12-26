#!/usr/bin/env python3
"""Offline Before/After Python asyncio demo (stdlib + sluice, <= 120 lines)."""

from __future__ import annotations

import asyncio
import time

from sluice import (
    ByteGate,
    DeadlineMode,
    Engine,
    LaneClass,
    SluiceDeadlineExceededError,
    SluiceOverloadedError,
)
from sluice.asyncio import AsyncCompletionQueue

BUDGET, FAST_RESERVE = 256 * 1024, 64 * 1024
SLOW_BYTES, FAST_BYTES = 64 * 1024, 64
SLOW_N, FAST_N = 24, 24


def _p99_ms(samples: list[float]) -> float:
    ordered = sorted(samples)
    return ordered[min(len(ordered) - 1, int(len(ordered) * 0.99))]


async def run_before() -> tuple[int, float, int, int]:
    cur = peak = 0
    fast_lat: list[float] = []

    async def slow_stream() -> None:
        nonlocal cur, peak
        cur += SLOW_BYTES
        peak = max(peak, cur)
        await asyncio.sleep(0.03)
        cur -= SLOW_BYTES

    async def fast_req() -> None:
        nonlocal cur, peak
        t0 = time.perf_counter()
        cur += FAST_BYTES
        peak = max(peak, cur)
        await asyncio.sleep(0.001)
        cur -= FAST_BYTES
        fast_lat.append((time.perf_counter() - t0) * 1000.0)

    slow_tasks = [asyncio.create_task(slow_stream()) for _ in range(SLOW_N)]
    await asyncio.sleep(0.005)
    fast_tasks = [asyncio.create_task(fast_req()) for _ in range(FAST_N)]
    await asyncio.gather(*slow_tasks, *fast_tasks)
    return peak, _p99_ms(fast_lat), 0, len(fast_lat)


async def run_after() -> tuple[int, float, int, int]:
    cur = peak = rejected = 0
    fast_lat: list[float] = []

    with Engine(compute_threads=2) as eng, ByteGate(
        eng,
        total_bytes=BUDGET,
        fast_reserve_bytes=FAST_RESERVE,
        max_waiters_total=4,
        deadline_mode=DeadlineMode.ACTIVE,
    ) as gate:
        async with AsyncCompletionQueue() as ac:
            async def slow_stream() -> None:
                nonlocal cur, peak, rejected
                try:
                    async with ac.lease(gate, SLOW_BYTES, cls=LaneClass.SLOW, queue_deadline_ms=15):
                        cur += SLOW_BYTES
                        peak = max(peak, cur)
                        await asyncio.sleep(0.03)
                        cur -= SLOW_BYTES
                except (SluiceOverloadedError, SluiceDeadlineExceededError):
                    rejected += 1

            async def fast_req() -> None:
                nonlocal cur, peak
                t0 = time.perf_counter()
                async with ac.lease(gate, FAST_BYTES, cls=LaneClass.FAST, queue_deadline_ms=150):
                    cur += FAST_BYTES
                    peak = max(peak, cur)
                    await asyncio.sleep(0.001)
                    cur -= FAST_BYTES
                fast_lat.append((time.perf_counter() - t0) * 1000.0)

            slow_tasks = [asyncio.create_task(slow_stream()) for _ in range(SLOW_N)]
            await asyncio.sleep(0.005)
            fast_tasks = [asyncio.create_task(fast_req()) for _ in range(FAST_N)]
            await asyncio.gather(*slow_tasks, *fast_tasks)

    return peak, _p99_ms(fast_lat), rejected, len(fast_lat)


async def main() -> None:
    b_peak, b_p99, b_rej, b_fast = await run_before()
    a_peak, a_p99, a_rej, a_fast = await run_after()
    print(f"{'Mode':<8} | {'Peak Bytes':>10} | {'Fast P99 (ms)':>13} | {'Shed':>4} | {'Fast OK':>7}")
    print(f"{'Before':<8} | {b_peak:>10} | {b_p99:>13.2f} | {b_rej:>4} | {b_fast:>7}")
    print(f"{'After':<8} | {a_peak:>10} | {a_p99:>13.2f} | {a_rej:>4} | {a_fast:>7}")
    assert a_peak <= BUDGET, f"peak {a_peak} exceeded budget {BUDGET}"
    assert a_peak < b_peak, f"expected bounded peak ({a_peak} < {b_peak})"
    assert a_rej > 0, "expected excess slow tasks to be gracefully shed"
    assert a_fast == FAST_N, f"expected all {FAST_N} fast requests to succeed"


if __name__ == "__main__":
    asyncio.run(main())
