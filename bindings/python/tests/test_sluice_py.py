"""Zero-dependency stdlib unittest suite for Sluice Python binding (5 suites)."""

from __future__ import annotations

import asyncio
import gc
import json
import os
from pathlib import Path
import struct
import subprocess
import sys
import tempfile
import threading
import time
import unittest
import weakref

import sluice
from sluice import (
    ByteGate,
    CompletionQueue,
    CqEventKind,
    CqFlag,
    DeadlineMode,
    Engine,
    ErrCode,
    LaneClass,
    OrderedCommitter,
    ResourceLane,
    SluiceBusyError,
    SluiceDeadlineExceededError,
    SluiceEngineClosingError,
    SluiceError,
    SluiceForkPoisonedError,
    SluiceOverBudgetError,
    TRACE_EVENT_SIZE,
    TRACE_EVENT_STRUCT_FORMAT,
    Timer,
    TraceMask,
    abi_version,
    err_str,
    monotonic_now_ns,
    thread_context_flags,
    write_trace_jsonl,
)
from sluice.asyncio import AsyncCompletionQueue


def _count_open_fds() -> int:
    if sys.platform == "win32":
        import ctypes
        from ctypes import wintypes

        kernel32 = ctypes.WinDLL("kernel32", use_last_error=True)
        get_current_process = kernel32.GetCurrentProcess
        get_current_process.argtypes = []
        get_current_process.restype = wintypes.HANDLE
        get_handle_count = kernel32.GetProcessHandleCount
        get_handle_count.argtypes = [wintypes.HANDLE, ctypes.POINTER(wintypes.DWORD)]
        get_handle_count.restype = wintypes.BOOL
        count = wintypes.DWORD(0)
        if get_handle_count(get_current_process(), ctypes.byref(count)):
            return int(count.value)
        return -1
    for candidate in ("/proc/self/fd", "/dev/fd"):
        fd_dir = Path(candidate)
        if fd_dir.is_dir():
            return len(os.listdir(fd_dir))
    return -1


def _find_repo_root() -> Path:
    env = os.environ.get("SLUICE_REPO_ROOT")
    if env:
        p = Path(env)
        if (p / "tools" / "sluice_trace_analyze.py").is_file():
            return p
    return Path(__file__).resolve().parents[3]


class TestCoreSync(unittest.TestCase):
    """Suite 1: utilities, Engine, ByteGate/Lease, ResourceLane (Token Mode)/Permit."""

    def test_utilities(self) -> None:
        self.assertGreaterEqual(abi_version(), 0x00010700)
        self.assertIn("OK", err_str(ErrCode.OK))
        t0 = monotonic_now_ns()
        t1 = monotonic_now_ns()
        self.assertGreaterEqual(t1, t0)
        self.assertEqual(thread_context_flags(), 0)

    def test_free_threaded_gil_remains_disabled(self) -> None:
        import sysconfig

        if sysconfig.get_config_var("Py_GIL_DISABLED") == 1 and hasattr(sys, "_is_gil_enabled"):
            self.assertFalse(
                sys._is_gil_enabled(),
                "sluice extension unexpectedly re-enabled the GIL on a Py_GIL_DISABLED build",
            )

    def test_engine_lifecycle_and_busy_guard(self) -> None:
        with Engine(compute_threads=2, enable_latency_hist=True) as eng:
            self.assertEqual(eng.worker_count, 2)
            self.assertFalse(eng.closed)
            st = eng.stats()
            self.assertEqual(st["worker_count"], 2)
            self.assertEqual(st["closing"], 0)
            q_hist, e_hist = eng.latency()
            self.assertEqual(len(q_hist["buckets"]), 24)
            self.assertEqual(len(e_hist["buckets"]), 24)

            gate = ByteGate(eng, total_bytes=1024, fast_reserve_bytes=256)
            with self.assertRaises(SluiceBusyError):
                eng.close(timeout_ms=100)
            self.assertFalse(eng.closed)
            gate.close()
            self.assertTrue(gate.closed)
        self.assertTrue(eng.closed)
        eng.close()  # idempotent

    def test_byte_gate_and_lease(self) -> None:
        with Engine(compute_threads=2) as eng:
            gate = ByteGate(
                eng,
                total_bytes=100,
                fast_reserve_bytes=40,
                enable_latency_hist=True,
            )
            # Slow can only consume up to 60 bytes (100 - 40 fast reserve).
            slow1 = gate.try_acquire(60, cls=LaneClass.SLOW, ordinal=1)
            self.assertIsNotNone(slow1)
            self.assertTrue(slow1.active)
            self.assertGreater(slow1.token, 0)
            self.assertIsNone(gate.try_acquire(10, cls=LaneClass.SLOW, ordinal=2))

            # Fast can still use its reserved 40 bytes.
            fast1 = gate.try_acquire(40, cls=LaneClass.FAST, ordinal=3)
            self.assertIsNotNone(fast1)
            self.assertEqual(gate.stats()["used_bytes"], 100)
            self.assertEqual(gate.stats()["active_leases"], 2)

            # Shrink-to-0 keeps active_leases == 2 while freeing bytes.
            slow1.shrink(0)
            self.assertEqual(gate.stats()["active_leases"], 2)
            self.assertEqual(gate.stats()["used_bytes"], 40)

            # Resize & class migration.
            self.assertTrue(slow1.try_resize(20, new_cls=LaneClass.FAST))
            self.assertEqual(gate.stats()["used_bytes"], 60)
            with self.assertRaises(SluiceOverBudgetError):
                slow1.try_resize(200)

            # Dynamic budget expand/shrink.
            gate.set_budget(200, 50)
            self.assertEqual(gate.stats()["total_bytes"], 200)
            self.assertEqual(gate.stats()["fast_reserve_bytes"], 50)
            self.assertGreaterEqual(gate.latency()["total_samples"], 0)

            # Double release idempotency.
            self.assertTrue(slow1.release())
            self.assertFalse(slow1.release())
            self.assertFalse(slow1.active)
            self.assertTrue(fast1.release())

            # GC auto-release on unclosed lease.
            leaked = gate.acquire(10, cls=LaneClass.FAST)
            self.assertEqual(gate.stats()["active_leases"], 1)
            del leaked
            gc.collect()
            self.assertEqual(gate.stats()["active_leases"], 0)
            gate.close()

    def test_resource_lane_token_mode_and_deadline(self) -> None:
        with Engine(compute_threads=2) as eng:
            lane = ResourceLane(
                eng,
                capacity_k=2,
                fast_reserve_k=1,
                deadline_mode=DeadlineMode.ACTIVE,
                enable_latency_hist=True,
            )
            p1 = lane.try_acquire_permit(cls=LaneClass.SLOW, ordinal=0)
            self.assertIsNotNone(p1)
            # Second slow blocked due to fast_reserve_k == 1.
            self.assertIsNone(lane.try_acquire_permit(cls=LaneClass.SLOW, ordinal=1))
            p2 = lane.acquire_permit(cls=LaneClass.FAST, ordinal=2)
            self.assertNotEqual(p1.permit_id, p2.permit_id)
            self.assertEqual(lane.stats()["active_permits"], 2)

            # Blocking acquire with short active deadline expires cleanly.
            with self.assertRaises(SluiceDeadlineExceededError):
                lane.acquire_permit(cls=LaneClass.FAST, queue_deadline_ms=25)

            self.assertTrue(p2.release())
            self.assertFalse(p2.release())
            self.assertTrue(p1.release())

            # Dynamic soft limit shrink/expand.
            lane.set_limit(1, 0)
            self.assertEqual(lane.stats()["active_limit_k"], 1)
            p3 = lane.try_acquire_permit(cls=LaneClass.FAST)
            self.assertIsNotNone(p3)
            self.assertIsNone(lane.try_acquire_permit(cls=LaneClass.FAST))
            p3.release()
            lane.set_limit(2, 0)
            w_hist, e_hist = lane.latency()
            self.assertEqual(len(w_hist["buckets"]), 24)
            self.assertEqual(len(e_hist["buckets"]), 24)
            lane.close()


class _TrackedItem:
    def __init__(self, value: int, expected_tid: int, freed_log: list[tuple[int, int]]) -> None:
        self.value = value
        self._expected_tid = expected_tid
        self._freed_log = freed_log

    def __del__(self) -> None:
        self._freed_log.append((self.value, threading.get_ident()))
        if threading.get_ident() != self._expected_tid:
            raise AssertionError(
                f"__del__ ran on non-main thread {threading.get_ident()} != {self._expected_tid}"
            )


class TestOrderedCommitter(unittest.TestCase):
    """Suite 2: MANUAL_PULL reordering, backpressure, zero-Sluice-thread __del__, Lifetime A."""

    def test_reorder_backpressure_and_unbounded_finish(self) -> None:
        with Engine(compute_threads=2) as eng:
            # Bounded out-of-order.
            comm = OrderedCommitter(eng, max_reorder_window=4, total_items=4)
            self.assertTrue(comm.try_submit(3, "item3"))
            self.assertTrue(comm.try_submit(1, "item1"))
            self.assertEqual(comm.drain_ready(), [])
            with self.assertRaises(SluiceError):
                comm.try_submit(4, "oob")  # ordinal >= total_items (4) -> INVALID_ARG
            self.assertTrue(comm.try_submit(0, "item0"))
            self.assertEqual(comm.drain_ready(max_items=1), [(0, "item0")])
            self.assertEqual(comm.drain_ready(), [(1, "item1")])
            self.assertTrue(comm.try_submit(2, "item2"))
            self.assertEqual(comm.drain_ready(), [(2, "item2"), (3, "item3")])
            st = comm.stats()
            self.assertEqual(st["done"], 1)
            self.assertEqual(st["next_commit_ord_64"], 4)
            comm.close()

            # Window backpressure on unbounded stream.
            comm2 = OrderedCommitter(eng, max_reorder_window=2, total_items=0)
            self.assertTrue(comm2.try_submit(0, "a"))
            self.assertTrue(comm2.try_submit(1, "b"))
            self.assertFalse(comm2.try_submit(2, "c"))  # window full
            self.assertEqual(comm2.drain_ready(max_items=1), [(0, "a")])
            self.assertTrue(comm2.try_submit(2, "c"))
            comm2.finish(3)
            self.assertEqual(comm2.drain_ready(), [(1, "b"), (2, "c")])
            self.assertEqual(comm2.stats()["done"], 1)
            comm2.close()

            # Empty unbounded stream finish(0).
            empty = OrderedCommitter(eng, max_reorder_window=2, total_items=0)
            empty.finish(0)
            self.assertEqual(empty.stats()["done"], 1)
            empty.close()

    def test_zero_sluice_thread_decref_and_no_leak(self) -> None:
        main_tid = threading.get_ident()
        for trigger_engine_close in (False, True):
            freed_log: list[tuple[int, int]] = []
            refs: list[weakref.ReferenceType[_TrackedItem]] = []
            with Engine(compute_threads=2) as eng:
                comm = OrderedCommitter(eng, max_reorder_window=8, total_items=0)
                for idx in (1, 3, 5):  # gaps keep items buffered
                    obj = _TrackedItem(idx, main_tid, freed_log)
                    refs.append(weakref.ref(obj))
                    self.assertTrue(comm.try_submit(idx, obj))
                    del obj
                if trigger_engine_close:
                    eng.request_close()
                # Buffered items must NOT be freed yet on Sluice threads.
                comm.close()
                gc.collect()
                self.assertEqual(sum(1 for r in refs if r() is not None), 0)
                self.assertEqual(len(freed_log), 3)
                for _val, tid in freed_log:
                    self.assertEqual(tid, main_tid)

    def test_ready_cq_lifetime_a_fence(self) -> None:
        with Engine(compute_threads=2) as eng:
            cq = CompletionQueue()
            comm = OrderedCommitter(
                eng,
                max_reorder_window=4,
                total_items=2,
                ready_cq=cq,
                ready_user_tag=4242,
            )
            self.assertTrue(comm.try_submit(0, "zero"))
            # Intentionally close committer BEFORE draining READY event from shared CQ.
            comm.close()
            self.assertTrue(comm.closed)

            seen_ready = False
            while True:
                evs, flags = cq.drain(64)
                for ev in evs:
                    # Internal Lifetime A fence must NEVER leak to Python callers.
                    self.assertNotEqual(ev["kind"], int(CqEventKind.USER_NODE))
                    if ev["kind"] == int(CqEventKind.COMMITTER_READY) and ev["user_tag"] == 4242:
                        seen_ready = True
                if not evs and (flags & int(CqFlag.MORE)) == 0:
                    break
            self.assertTrue(seen_ready)
            cq.close()


class TestAsyncioCQ(unittest.TestCase):
    """Suite 3: asyncio CQ bridge, 500-iter CancelledError race, timers, Lifetime C fd leak."""

    def test_gather_contention_and_cancel_chaos(self) -> None:
        async def _run() -> None:
            with Engine(compute_threads=2) as eng:
                gate = ByteGate(eng, total_bytes=100, fast_reserve_bytes=20)
                lane = ResourceLane(eng, capacity_k=2, fast_reserve_k=1)
                async with AsyncCompletionQueue() as ac:
                    # 1. 200 concurrent tasks competing for ByteGate + ResourceLane.
                    completed = 0

                    async def _worker(i: int) -> None:
                        nonlocal completed
                        cls = LaneClass.FAST if (i % 3 == 0) else LaneClass.SLOW
                        lease = await ac.acquire_lease(gate, 30, cls=cls, ordinal=i)
                        try:
                            permit = await ac.acquire_permit(lane, cls=cls, ordinal=i)
                            try:
                                await asyncio.sleep(0)
                                completed += 1
                            finally:
                                permit.release()
                        finally:
                            lease.release()

                    await asyncio.gather(*(_worker(i) for i in range(200)))
                    self.assertEqual(completed, 200)

                    # 2. 500-iteration CancelledError & cancel-vs-grant race chaos.
                    for i in range(500):
                        blocker_l = gate.acquire(100, cls=LaneClass.FAST)
                        blocker_p1 = lane.acquire_permit(cls=LaneClass.FAST)
                        blocker_p2 = lane.acquire_permit(cls=LaneClass.FAST)

                        t_gate = asyncio.create_task(
                            ac.acquire_lease(gate, 50, cls=LaneClass.FAST, ordinal=i)
                        )
                        t_lane = asyncio.create_task(
                            ac.acquire_permit(lane, cls=LaneClass.FAST, ordinal=i)
                        )
                        await asyncio.sleep(0)

                        if i % 2 == 0:
                            t_gate.cancel()
                            t_lane.cancel()
                            blocker_l.release()
                            blocker_p1.release()
                            blocker_p2.release()
                        else:
                            blocker_l.release()
                            blocker_p1.release()
                            blocker_p2.release()
                            t_gate.cancel()
                            t_lane.cancel()

                        for t in (t_gate, t_lane):
                            try:
                                res = await t
                                if res is not None:
                                    res.release()
                            except asyncio.CancelledError:
                                pass

                        # Do not block synchronously on the event-loop thread while
                        # cancelled-vs-granted CQ completions are still awaiting drain.
                        drain_deadline = time.monotonic() + 2.0
                        while ac._inflight:
                            self.assertLess(
                                time.monotonic(),
                                drain_deadline,
                                f"inflight ops failed to drain on iter {i}: {ac.stats()}",
                            )
                            await asyncio.sleep(0.001)

                    # Let event loop flush any final wake notifications.
                    for _ in range(5):
                        await asyncio.sleep(0)

                    self.assertEqual(gate.stats()["active_leases"], 0)
                    self.assertEqual(gate.stats()["used_bytes"], 0)
                    self.assertEqual(lane.stats()["active_permits"], 0)
                    self.assertEqual(len(ac._inflight), 0)
                    self.assertEqual(ac.stats()["pending_events"], 0)

                lane.close()
                gate.close()

        asyncio.run(_run())

    def test_timers_and_lifetime_c_fd_leak(self) -> None:
        with Engine(compute_threads=2) as eng:
            if sys.platform == "win32":
                # Warm up one-time WinSock / Win32 process handles before strict == check.
                async def _warmup_run() -> None:
                    async with AsyncCompletionQueue() as _warmup:
                        await _warmup.sleep_ms(eng, 1)

                asyncio.run(_warmup_run())
                gc.collect()
            fd_before = _count_open_fds()

            async def _run() -> None:
                timer_events: list[dict[str, int]] = []
                ac = AsyncCompletionQueue(on_event=timer_events.append)

                # 50 concurrent sleep_ms with half cancelled mid-flight.
                tasks = [
                    asyncio.create_task(ac.sleep_ms(eng, 10 + (i % 5)))
                    for i in range(50)
                ]
                await asyncio.sleep(0.002)
                for i in range(0, 50, 2):
                    tasks[i].cancel()
                results = await asyncio.gather(*tasks, return_exceptions=True)
                self.assertTrue(any(isinstance(r, asyncio.CancelledError) for r in results))
                self.assertTrue(any(r is None for r in results))

                # Reusable Timer handle: arm, cancel, re-arm, fire, close.
                tm = Timer(eng, ac.cq)
                tm.arm_after_ms(5000, user_tag=101)
                self.assertTrue(tm.cancel())
                tm.arm_at_ns(monotonic_now_ns() + 10_000_000, user_tag=202)
                deadline = time.monotonic() + 2.0
                while not any(ev["user_tag"] == 202 for ev in timer_events):
                    self.assertLess(time.monotonic(), deadline)
                    await asyncio.sleep(0.005)
                tm.close()

                # Close AsyncCompletionQueue while ops are still pending (Lifetime C).
                pending = asyncio.create_task(ac.sleep_ms(eng, 5000))
                await asyncio.sleep(0)
                ac.close()
                with self.assertRaises((asyncio.CancelledError, SluiceError)):
                    await pending

            asyncio.run(_run())
            # Collect loop/frame refs (Python 3.12 threading.Lock holds 1 OS handle until GC).
            gc.collect()
            if fd_before >= 0:
                fd_after = _count_open_fds()
                self.assertEqual(fd_after, fd_before)

    def test_eventfd_repeated_cycles_no_fd_leak(self) -> None:
        async def _run() -> None:
            with Engine(compute_threads=2) as eng:
                if sys.platform == "win32":
                    async with AsyncCompletionQueue() as _warmup:
                        await _warmup.sleep_ms(eng, 1)
                    del _warmup
                    gc.collect()
                fd_before = _count_open_fds()
                for cycle in range(30):
                    seen_tags: set[int] = set()
                    async with AsyncCompletionQueue(
                        on_event=lambda ev, _s=seen_tags: _s.add(ev["user_tag"])
                    ) as ac:
                        await ac.sleep_ms(eng, 1)
                        # Exercise raw Timer + drain cycle too (wait for fire on Windows tick).
                        tag = 1000 + cycle
                        tm = Timer(eng, ac.cq)
                        tm.arm_after_ms(1, user_tag=tag)
                        deadline = time.monotonic() + 2.0
                        while tag not in seen_tags:
                            self.assertLess(time.monotonic(), deadline)
                            await asyncio.sleep(0.005)
                            ac._drain_and_dispatch()
                        tm.close()
                del ac
                gc.collect()
                if fd_before >= 0:
                    fd_after = _count_open_fds()
                    self.assertEqual(fd_after, fd_before)

        asyncio.run(_run())

    def test_drain_and_dispatch_partial_and_full_batches(self) -> None:
        async def _run() -> None:
            with Engine(compute_threads=2) as eng:
                gate = ByteGate(eng, total_bytes=2048)
                async with AsyncCompletionQueue() as ac:
                    orig_cq = ac._cq
                    drain_log: list[tuple[int, int]] = []

                    class _CountingCQ:
                        def drain(self, max_events: int = 64) -> tuple[list[dict[str, int]], int]:
                            evs, flags = orig_cq.drain(max_events)
                            drain_log.append((len(evs), flags))
                            return evs, flags

                        def __getattr__(self, name: str) -> object:
                            return getattr(orig_cq, name)

                    counting_cq = _CountingCQ()
                    orig_drain_and_dispatch = ac._drain_and_dispatch

                    def _wrapped_drain_and_dispatch() -> None:
                        ac._cq = counting_cq  # type: ignore[assignment]
                        try:
                            orig_drain_and_dispatch()
                        finally:
                            ac._cq = orig_cq

                    ac._drain_and_dispatch = _wrapped_drain_and_dispatch  # type: ignore[method-assign]
                    try:
                        # Partial batches (< 64): must drain exactly once per wakeup.
                        for count in (1, 10):
                            blocker = gate.acquire(2048)
                            tasks = [
                                asyncio.create_task(ac.acquire_lease(gate, 1))
                                for _ in range(count)
                            ]
                            await asyncio.sleep(0)
                            drain_log.clear()
                            blocker.release()
                            leases = await asyncio.gather(*tasks)
                            for lease in leases:
                                lease.release()
                            self.assertEqual(len(drain_log), 1, f"partial batch ({count}) drained multiple times: {drain_log}")
                            self.assertEqual(drain_log[0][0], count)
                            self.assertEqual(drain_log[0][1] & int(CqFlag.MORE), 0)

                        # Full batches (>= 64): must loop until CqFlag.MORE clears.
                        for count, expected_sizes in (
                            (64, [64, 0]),
                            (70, [64, 6]),
                            (130, [64, 64, 2]),
                        ):
                            blocker = gate.acquire(2048)
                            tasks = [
                                asyncio.create_task(ac.acquire_lease(gate, 1))
                                for _ in range(count)
                            ]
                            await asyncio.sleep(0)
                            drain_log.clear()
                            blocker.release()
                            leases = await asyncio.gather(*tasks)
                            for lease in leases:
                                lease.release()
                            self.assertEqual([sz for sz, _ in drain_log], expected_sizes)
                            for _sz, fl in drain_log[:-1]:
                                self.assertNotEqual(fl & int(CqFlag.MORE), 0)
                            self.assertEqual(drain_log[-1][1] & int(CqFlag.MORE), 0)
                    finally:
                        ac._drain_and_dispatch = orig_drain_and_dispatch  # type: ignore[method-assign]

                    self.assertEqual(gate.stats()["active_leases"], 0)
                    self.assertEqual(ac.stats()["pending_events"], 0)

                gate.close()

        asyncio.run(_run())

    def test_close_drains_chained_and_transient_empty_events(self) -> None:
        async def _run() -> None:
            with Engine(compute_threads=2) as eng:
                # 1. Verify close() loops past CqFlag.TRANSIENT_EMPTY and chained events
                #    enqueued synchronously during dispatch after reader removal.
                gate = ByteGate(eng, total_bytes=64)
                blocker = gate.acquire(64)
                seen_tags: list[int] = []

                def _on_event(ev: dict[str, int]) -> None:
                    seen_tags.append(ev["user_tag"])
                    if ev["user_tag"] == 1001 and blocker.active:
                        blocker.release()

                ac = AsyncCompletionQueue(on_event=_on_event)
                t1 = asyncio.create_task(ac.acquire_lease(gate, 64))
                await asyncio.sleep(0)

                orig_cq = ac._cq
                transient_injected = False
                synthetic_injected = False
                drain_calls = 0

                class _CloseEdgeCaseCQ:
                    def drain(self, max_events: int = 64) -> tuple[list[dict[str, int]], int]:
                        nonlocal transient_injected, synthetic_injected, drain_calls
                        drain_calls += 1
                        if not transient_injected:
                            transient_injected = True
                            return [], int(CqFlag.TRANSIENT_EMPTY)
                        if not synthetic_injected:
                            synthetic_injected = True
                            return (
                                [
                                    {
                                        "kind": int(CqEventKind.USER_NODE),
                                        "op_ec": 0,
                                        "leaf_rc": 0,
                                        "lease": 0,
                                        "permit_id": 0,
                                        "user_tag": 1001,
                                    }
                                ],
                                0,
                            )
                        return orig_cq.drain(max_events)

                    def __getattr__(self, name: str) -> object:
                        return getattr(orig_cq, name)

                ac._cq = _CloseEdgeCaseCQ()  # type: ignore[assignment]
                try:
                    ac.close()
                finally:
                    ac._cq = orig_cq

                self.assertEqual(seen_tags, [1001])
                self.assertFalse(blocker.active)
                self.assertGreaterEqual(drain_calls, 3)
                self.assertEqual(ac._inflight, {})
                self.assertEqual(gate.stats()["active_leases"], 0)
                with self.assertRaises(asyncio.CancelledError):
                    await t1
                gate.close()

        asyncio.run(_run())

    def test_cq_drain_during_interpreter_shutdown(self) -> None:
        script = r"""
import atexit, gc, time
import sluice

eng = sluice.Engine(compute_threads=1)
gate = sluice.ByteGate(eng, total_bytes=64)
cq = sluice.CompletionQueue()
tm = sluice.Timer(eng, cq)

def _on_exit() -> None:
    gc.collect()
    tm.arm_after_ms(0, user_tag=42)
    evs = []
    deadline = time.monotonic() + 2.0
    while not evs and time.monotonic() < deadline:
        batch, _ = cq.drain(16)
        if batch:
            evs.extend(batch)
            break
        time.sleep(0.001)
    assert len(evs) >= 1 and evs[0]["user_tag"] == 42, f"unexpected evs: {evs!r}"
    tm.close()
    cq.close()
    gate.close()
    eng.close()

atexit.register(_on_exit)
"""
        proc = subprocess.run(
            [sys.executable, "-c", script],
            env=os.environ.copy(),
            capture_output=True,
            text=True,
            timeout=30,
        )
        self.assertEqual(proc.returncode, 0, f"stdout={proc.stdout}\nstderr={proc.stderr}")

    @unittest.skipUnless(sys.platform == "win32", "Windows SelectorEventLoop regression check")
    def test_windows_selector_event_loop_compat(self) -> None:
        async def _run() -> None:
            self.assertIsInstance(asyncio.get_running_loop(), asyncio.SelectorEventLoop)
            with Engine(compute_threads=2) as eng:
                gate = ByteGate(eng, total_bytes=64, fast_reserve_bytes=16)
                lane = ResourceLane(eng, capacity_k=2, fast_reserve_k=1)
                async with AsyncCompletionQueue() as _warmup:
                    await _warmup.sleep_ms(eng, 1)
                del _warmup
                gc.collect()
                fd_before = _count_open_fds()
                async with AsyncCompletionQueue() as ac:
                    self.assertTrue(ac._reader_installed)
                    self.assertIsNone(ac._proactor_bridge)
                    lease = await ac.acquire_lease(gate, 16, cls=LaneClass.FAST)
                    permit = await ac.acquire_permit(lane, cls=LaneClass.FAST)
                    await ac.sleep_ms(eng, 5)
                    permit.release()
                    lease.release()
                    self.assertEqual(gate.stats()["active_leases"], 0)
                    self.assertEqual(lane.stats()["active_permits"], 0)
                del ac
                gc.collect()
                if fd_before >= 0:
                    self.assertEqual(_count_open_fds(), fd_before)
                lane.close()
                gate.close()

        if sys.version_info >= (3, 12):
            asyncio.run(_run(), loop_factory=asyncio.SelectorEventLoop)
        else:
            loop = asyncio.SelectorEventLoop()
            try:
                loop.run_until_complete(_run())
            finally:
                loop.close()

    @unittest.skipUnless(sys.platform == "win32", "Windows ProactorEventLoop bridge GC check")
    def test_proactor_bridge_no_strong_cycle_after_wakeup(self) -> None:
        from sluice.asyncio import _Win32ProactorRelay

        async def _run() -> None:
            with Engine(compute_threads=1) as eng:
                ac = AsyncCompletionQueue()
                self.assertIsNotNone(ac._proactor_bridge)
                bridge = ac._proactor_bridge
                assert bridge is not None
                shard = bridge._shard
                self.assertIsNotNone(shard)
                assert shard is not None
                relay_thread = shard._thread
                self.assertIsNotNone(relay_thread)
                entry_id = bridge._entry_id
                r_ac = weakref.ref(ac)
                r_bridge = weakref.ref(bridge)

                # Trigger at least one wakeup so _relay_loop runs past owner = entry.owner_ref().
                await ac.sleep_ms(eng, 1)
                await asyncio.sleep(0)

                # Drop ac WITHOUT close(): relay thread & queued callbacks must not retain strong ref to ac.
                del ac
                gc.collect()
                self.assertIsNone(r_ac())

                # Drop bridge WITHOUT stop(): __del__ must be reachable and unregister from shared shard.
                del bridge
                gc.collect()
                self.assertIsNone(r_bridge())
                self.assertNotIn(entry_id, shard._entries)
                if relay_thread is not None and not shard._entries:
                    relay_thread.join(timeout=5.0)
                    self.assertFalse(relay_thread.is_alive())
                    self.assertTrue(shard._stopped)
                del shard, relay_thread
                for s in list(_Win32ProactorRelay._shards):
                    t = s._thread
                    if t is not None and not s._entries:
                        t.join(timeout=5.0)

        asyncio.run(_run())

    @unittest.skipUnless(sys.platform == "win32", "Windows ProactorEventLoop concurrency checks")
    def test_proactor_bridge_concurrent_close_and_stop(self) -> None:
        from sluice.asyncio import _Win32ProactorRelay

        def _drain_idle_relay_threads() -> None:
            for s in list(_Win32ProactorRelay._shards):
                t = s._thread
                if t is not None and not s._entries:
                    t.join(timeout=5.0)

        async def _run() -> None:
            with Engine(compute_threads=2) as eng:
                # Warm up WinSock / Win32 process handles before strict handle-count check.
                async with AsyncCompletionQueue() as _warmup:
                    await _warmup.sleep_ms(eng, 1)
                del _warmup
                _drain_idle_relay_threads()
                _t = threading.Thread(target=lambda: None)
                _t.start()
                _t.join()
                del _t
                gc.collect()
                fd_before = _count_open_fds()

                # 1. Concurrent ac.close() across 8 threads (covers 3.13t free-threaded races).
                for _cycle in range(25):
                    ac = AsyncCompletionQueue()
                    bridge = ac._proactor_bridge
                    self.assertIsNotNone(bridge)
                    assert bridge is not None
                    shard = bridge._shard
                    self.assertIsNotNone(shard)
                    assert shard is not None
                    entry_id = bridge._entry_id
                    relay_thread = shard._thread
                    pending = asyncio.create_task(ac.sleep_ms(eng, 5000))
                    await asyncio.sleep(0)

                    barrier = threading.Barrier(8)
                    errors: list[BaseException] = []
                    err_lock = threading.Lock()

                    def _closer() -> None:
                        try:
                            barrier.wait()
                            ac.close()
                        except BaseException as exc:
                            with err_lock:
                                errors.append(exc)

                    threads = [threading.Thread(target=_closer) for _ in range(8)]
                    for t in threads:
                        t.start()
                    for t in threads:
                        t.join(timeout=10.0)
                        self.assertFalse(t.is_alive())
                    del threads, t

                    self.assertEqual(errors, [])
                    self.assertTrue(ac.closed)
                    self.assertTrue(bridge._stopped)
                    self.assertNotIn(entry_id, shard._entries)
                    if relay_thread is not None and not shard._entries:
                        relay_thread.join(timeout=5.0)
                        self.assertFalse(relay_thread.is_alive())
                    with self.assertRaises((asyncio.CancelledError, SluiceError)):
                        await pending
                    del pending, bridge, shard, relay_thread, ac, _closer, barrier, errors, err_lock

                # 2. Direct concurrent bridge.stop() across 8 threads.
                for _cycle in range(15):
                    ac = AsyncCompletionQueue()
                    bridge = ac._proactor_bridge
                    self.assertIsNotNone(bridge)
                    assert bridge is not None
                    shard = bridge._shard
                    self.assertIsNotNone(shard)
                    assert shard is not None
                    entry_id = bridge._entry_id
                    relay_thread = shard._thread

                    barrier = threading.Barrier(8)
                    errors = []
                    err_lock = threading.Lock()

                    def _stopper() -> None:
                        try:
                            barrier.wait()
                            bridge.stop()
                        except BaseException as exc:
                            with err_lock:
                                errors.append(exc)

                    threads = [threading.Thread(target=_stopper) for _ in range(8)]
                    for t in threads:
                        t.start()
                    for t in threads:
                        t.join(timeout=10.0)
                        self.assertFalse(t.is_alive())
                    del threads, t

                    self.assertEqual(errors, [])
                    self.assertTrue(bridge._stopped)
                    self.assertNotIn(entry_id, shard._entries)
                    if relay_thread is not None and not shard._entries:
                        relay_thread.join(timeout=5.0)
                        self.assertFalse(relay_thread.is_alive())
                    ac.close()
                    del bridge, shard, relay_thread, ac, _stopper, barrier, errors, err_lock

                # 3. bridge.stop() must skip WSAEventSelect when cq is already closed.
                ac = AsyncCompletionQueue()
                bridge = ac._proactor_bridge
                self.assertIsNotNone(bridge)
                assert bridge is not None
                shard = bridge._shard
                self.assertIsNotNone(shard)
                assert shard is not None
                relay_thread = shard._thread
                wsa_calls: list[tuple[object, ...]] = []
                orig_wsa_select = shard._ws2.WSAEventSelect

                def _spy_wsa_select(*args: object) -> int:
                    wsa_calls.append(args)
                    return int(orig_wsa_select(*args))

                shard._ws2.WSAEventSelect = _spy_wsa_select
                try:
                    ac._cq.begin_close()
                    ac._cq.close()
                    bridge.stop()
                finally:
                    shard._ws2.WSAEventSelect = orig_wsa_select
                self.assertEqual(wsa_calls, [])
                if relay_thread is not None and not shard._entries:
                    relay_thread.join(timeout=5.0)
                    self.assertFalse(relay_thread.is_alive())
                del bridge, shard, relay_thread, ac, _spy_wsa_select, orig_wsa_select

                _drain_idle_relay_threads()
                gc.collect()
                if fd_before >= 0:
                    self.assertEqual(_count_open_fds(), fd_before)

        asyncio.run(_run())

    @unittest.skipUnless(sys.platform == "win32", "Windows ProactorEventLoop start-failure cleanup")
    def test_proactor_bridge_thread_start_failure_cleanup(self) -> None:
        from unittest import mock
        from sluice.asyncio import _Win32ProactorRelay

        async def _run() -> None:
            with Engine(compute_threads=1) as eng:
                async with AsyncCompletionQueue() as _warmup:
                    await _warmup.sleep_ms(eng, 1)
                del _warmup
                for s in list(_Win32ProactorRelay._shards):
                    t = s._thread
                    if t is not None and not s._entries:
                        t.join(timeout=5.0)
                gc.collect()
                fd_before = _count_open_fds()

                orig_start = threading.Thread.start

                def _failing_start(thread_self: threading.Thread) -> None:
                    if thread_self.name == "sluice-cq-proactor-relay":
                        raise RuntimeError("simulated thread start failure")
                    orig_start(thread_self)

                with mock.patch.object(threading.Thread, "start", _failing_start):
                    with self.assertRaisesRegex(RuntimeError, "simulated thread start failure"):
                        AsyncCompletionQueue()

                gc.collect()
                if fd_before >= 0:
                    self.assertEqual(_count_open_fds(), fd_before)

        asyncio.run(_run())


class TestMTStressAndFork(unittest.TestCase):
    """Suite 4: GIL-release concurrency, close-vs-op stress, release race, POSIX fork()."""

    def test_gil_release_concurrency_and_release_race(self) -> None:
        with Engine(compute_threads=2) as eng:
            gate = ByteGate(eng, total_bytes=40, fast_reserve_bytes=0)
            lane = ResourceLane(eng, capacity_k=2, fast_reserve_k=0)

            # 8 threads performing 250 blocking ops each (2,000 total).
            # Would deadlock immediately if GIL were held across acquire().
            def _worker() -> None:
                for _ in range(250):
                    with gate.acquire(10, cls=LaneClass.FAST):
                        with lane.acquire_permit(cls=LaneClass.FAST):
                            pass

            threads = [threading.Thread(target=_worker) for _ in range(8)]
            for t in threads:
                t.start()
            for t in threads:
                t.join(timeout=30.0)
                self.assertFalse(t.is_alive())

            self.assertEqual(gate.stats()["active_leases"], 0)
            self.assertEqual(lane.stats()["active_permits"], 0)

            # Concurrent Lease.release() / Permit.release() race: exactly 1 True.
            lease = gate.acquire(10)
            permit = lane.acquire_permit()
            l_results: list[bool] = []
            p_results: list[bool] = []
            barrier = threading.Barrier(4)

            def _racer() -> None:
                barrier.wait()
                l_results.append(lease.release())
                p_results.append(permit.release())

            racers = [threading.Thread(target=_racer) for _ in range(4)]
            for t in racers:
                t.start()
            for t in racers:
                t.join(timeout=10.0)

            self.assertEqual(sum(1 for x in l_results if x), 1)
            self.assertEqual(sum(1 for x in p_results if x), 1)
            self.assertEqual(gate.stats()["active_leases"], 0)
            self.assertEqual(lane.stats()["active_permits"], 0)

            lane.close()
            gate.close()

    def test_concurrent_close_vs_active_op_adversarial(self) -> None:
        with Engine(compute_threads=2) as eng:
            for _ in range(20):
                gate = ByteGate(eng, total_bytes=100)
                stop = threading.Event()
                errors: list[BaseException] = []

                def _hammer() -> None:
                    while not stop.is_set():
                        try:
                            st = gate.stats()
                            _ = st["used_bytes"]
                            lease = gate.try_acquire(10)
                        except (SluiceBusyError, SluiceEngineClosingError):
                            return
                        except BaseException as exc:  # pragma: no cover
                            errors.append(exc)
                            return
                        if lease is not None:
                            for _ in range(100):
                                try:
                                    lease.release()
                                    break
                                except (SluiceBusyError, SluiceEngineClosingError):
                                    time.sleep(0.0001)

                t = threading.Thread(target=_hammer)
                t.start()
                time.sleep(0.001)
                for _attempt in range(100):
                    try:
                        gate.close()
                        break
                    except SluiceBusyError:
                        continue
                stop.set()
                t.join(timeout=10.0)
                gate.close()
                self.assertEqual(errors, [])

    def test_eight_thread_mixed_stress_and_cq_close_race(self) -> None:
        if sys.platform == "win32":
            _t = threading.Thread(target=lambda: None)
            _t.start()
            _t.join()
            del _t
            _w = CompletionQueue()
            _w.close()
            del _w
            gc.collect()
        fd_before = _count_open_fds()
        with Engine(compute_threads=2) as eng:
            gate = ByteGate(eng, total_bytes=160, fast_reserve_bytes=40)
            lane = ResourceLane(eng, capacity_k=4, fast_reserve_k=1)
            total_per_thread = 120
            total_items = 8 * total_per_thread
            comm = OrderedCommitter(eng, max_reorder_window=total_items, total_items=total_items)
            errors: list[BaseException] = []
            errors_lock = threading.Lock()
            drained_items: list[tuple[int, int]] = []
            drain_stop = threading.Event()

            def _drainer() -> None:
                try:
                    while not drain_stop.is_set():
                        chunk = comm.drain_ready(max_items=64)
                        if chunk:
                            drained_items.extend(chunk)
                        else:
                            time.sleep(0.0005)
                    while True:
                        chunk = comm.drain_ready(max_items=256)
                        if not chunk:
                            break
                        drained_items.extend(chunk)
                except BaseException as exc:
                    with errors_lock:
                        errors.append(exc)

            def _producer(tid: int) -> None:
                try:
                    for i in range(total_per_thread):
                        ord_val = tid * total_per_thread + i
                        cls = LaneClass.FAST if (i % 2 == 0) else LaneClass.SLOW
                        with gate.acquire(10, cls=cls, ordinal=ord_val):
                            with lane.acquire_permit(cls=cls, ordinal=ord_val):
                                while not comm.try_submit(ord_val, ord_val):
                                    time.sleep(0.0002)
                except BaseException as exc:
                    with errors_lock:
                        errors.append(exc)

            drainer = threading.Thread(target=_drainer)
            producers = [threading.Thread(target=_producer, args=(tid,)) for tid in range(8)]
            drainer.start()
            for t in producers:
                t.start()
            for t in producers:
                t.join(timeout=30.0)
                self.assertFalse(t.is_alive())
            drain_stop.set()
            drainer.join(timeout=30.0)
            self.assertFalse(drainer.is_alive())
            # Release completed Thread objects (Python 3.12 on Windows retains an
            # OS handle on Thread until the object is collected).
            del drainer, producers, t

            self.assertEqual(errors, [])
            self.assertEqual(len(drained_items), total_items)
            self.assertEqual([k for k, _ in drained_items], list(range(total_items)))
            self.assertEqual(gate.stats()["active_leases"], 0)
            self.assertEqual(gate.stats()["used_bytes"], 0)
            self.assertEqual(lane.stats()["active_permits"], 0)
            comm.close()

            # Concurrent CQ.close() racing 8 threads calling stats()/drain()/fileno().
            for _ in range(15):
                cq = CompletionQueue()
                cq_stop = threading.Event()
                cq_errors: list[BaseException] = []

                def _cq_hammer() -> None:
                    while not cq_stop.is_set():
                        try:
                            _ = cq.stats()
                            _ = cq.drain(8)
                        except (SluiceBusyError, SluiceEngineClosingError):
                            return
                        except BaseException as exc:
                            cq_errors.append(exc)
                            return

                hammers = [threading.Thread(target=_cq_hammer) for _ in range(8)]
                for t in hammers:
                    t.start()
                time.sleep(0.001)
                for _attempt in range(200):
                    try:
                        cq.close()
                        break
                    except SluiceBusyError:
                        continue
                cq_stop.set()
                for t in hammers:
                    t.join(timeout=10.0)
                cq.close()
                self.assertEqual(cq_errors, [])
                del hammers, t, cq, cq_stop

            lane.close()
            gate.close()
        del _cq_hammer, _drainer, _producer, drain_stop, errors_lock
        gc.collect()
        if fd_before >= 0:
            self.assertEqual(_count_open_fds(), fd_before)

    @unittest.skipUnless(hasattr(os, "fork"), "POSIX fork() required")
    def test_fork_cloexec_and_poisoned_child(self) -> None:
        script = r"""
import os, sys, time
import sluice

eng = sluice.Engine(compute_threads=1)
gate = sluice.ByteGate(eng, total_bytes=128)
cq = sluice.CompletionQueue()
assert os.get_inheritable(cq.fileno()) is False

r_fd, w_fd = os.pipe()
pid = os.fork()
if pid == 0:
    os.close(r_fd)
    ok = True
    try:
        try:
            eng.stats()
            ok = False
        except sluice.SluiceForkPoisonedError:
            pass
        try:
            gate.try_acquire(16)
            ok = False
        except sluice.SluiceForkPoisonedError:
            pass
    except BaseException:
        ok = False
    os.write(w_fd, b"OK" if ok else b"NG")
    os.close(w_fd)
    os._exit(0)

os.close(w_fd)
res = os.read(r_fd, 16)
os.close(r_fd)
_, status = os.waitpid(pid, 0)
assert os.WIFEXITED(status) and os.WEXITSTATUS(status) == 0
assert res == b"OK", f"child failed: {res!r}"

# Parent Engine/ByteGate/CQ remain healthy after child exits.
with gate.acquire(16) as lease:
    assert lease.active
assert gate.stats()["active_leases"] == 0
tm = sluice.Timer(eng, cq)
tm.arm_after_ms(5, user_tag=7)
seen = False
deadline = time.monotonic() + 2.0
while not seen and time.monotonic() < deadline:
    evs, _ = cq.drain(16)
    seen = any(ev["user_tag"] == 7 for ev in evs)
    if not seen:
        time.sleep(0.005)
assert seen, "parent CQ failed to wake after child fork"
tm.close()
cq.close()
gate.close()
eng.close()
"""
        env = os.environ.copy()
        proc = subprocess.run(
            [sys.executable, "-c", script],
            env=env,
            capture_output=True,
            text=True,
            timeout=30,
        )
        self.assertEqual(proc.returncode, 0, f"stdout={proc.stdout}\nstderr={proc.stderr}")


class TestTraceE2E(unittest.TestCase):
    """Suite 5: Engine.drain_trace() (dict & raw 64B) -> tools/sluice_trace_analyze.py --pftrace."""

    def test_trace_ring_to_pftrace_e2e(self) -> None:
        repo_root = _find_repo_root()
        analyzer = repo_root / "tools" / "sluice_trace_analyze.py"
        self.assertTrue(analyzer.is_file(), f"missing {analyzer}")

        with Engine(
            compute_threads=2,
            trace_ring_capacity=4096,
            trace_init_mask=int(TraceMask.ALL),
            enable_latency_hist=True,
        ) as eng:
            gate = ByteGate(eng, total_bytes=100, fast_reserve_bytes=20)
            lane = ResourceLane(eng, capacity_k=2, fast_reserve_k=1)
            comm = OrderedCommitter(eng, max_reorder_window=8, total_items=4)

            # Generate mixed contention + reorder events.
            l1 = gate.acquire(80, cls=LaneClass.SLOW, ordinal=1)
            l2 = gate.acquire(20, cls=LaneClass.FAST, ordinal=2)
            p1 = lane.acquire_permit(cls=LaneClass.FAST, ordinal=1)
            p2 = lane.acquire_permit(cls=LaneClass.FAST, ordinal=2)
            p1.release()
            p2.release()
            l1.shrink(10)
            l2.release()
            l1.release()

            self.assertTrue(comm.try_submit(2, "b"))
            self.assertTrue(comm.try_submit(0, "z"))
            self.assertTrue(comm.try_submit(1, "a"))
            self.assertTrue(comm.try_submit(3, "c"))
            self.assertEqual(len(comm.drain_ready()), 4)

            comm.close()
            lane.close()
            gate.close()

            # Peek mode (max_events=0) does not consume events.
            peek_evs, peek_dropped, _peek_flags = eng.drain_trace(0)
            self.assertEqual(peek_evs, [])
            self.assertEqual(peek_dropped, 0)

            events, dropped, _flags = eng.drain_trace(4096, raw=False)
            self.assertEqual(dropped, 0)
            self.assertGreater(len(events), 0)

            # Verify raw=True binary layout parity.
            with Engine(
                compute_threads=1,
                trace_ring_capacity=256,
                trace_init_mask=int(TraceMask.ALL),
            ) as gate_eng_raw:
                g2 = ByteGate(gate_eng_raw, total_bytes=64)
                with g2.acquire(16):
                    pass
                g2.close()
                raw_buf, raw_dropped, _raw_flags = gate_eng_raw.drain_trace(256, raw=True)
                self.assertEqual(raw_dropped, 0)
                self.assertIsInstance(raw_buf, bytes)
                self.assertEqual(len(raw_buf) % TRACE_EVENT_SIZE, 0)
                unpacked = list(struct.iter_unpack(TRACE_EVENT_STRUCT_FORMAT, raw_buf))
                self.assertGreater(len(unpacked), 0)

            with tempfile.TemporaryDirectory() as tmp:
                tmp_path = Path(tmp)
                trace_jsonl = tmp_path / "trace.jsonl"
                out_pftrace = tmp_path / "out.pftrace"
                out_html = tmp_path / "out.html"
                out_json = tmp_path / "out.json"

                write_trace_jsonl(
                    trace_jsonl,
                    events,
                    dropped_total=dropped,
                    ring_capacity=4096,
                    trace_mask=int(TraceMask.ALL),
                )
                subprocess.run(
                    [
                        sys.executable,
                        str(analyzer),
                        str(trace_jsonl),
                        "--pftrace",
                        str(out_pftrace),
                        "--html",
                        str(out_html),
                        "--json-out",
                        str(out_json),
                        "--fail-on-dropped",
                        "--quiet",
                    ],
                    check=True,
                    capture_output=True,
                    text=True,
                    timeout=30,
                )

                pf_bytes = out_pftrace.read_bytes()
                self.assertGreater(len(pf_bytes), 0)
                self.assertEqual(pf_bytes[0], 0x0A)

                html_text = out_html.read_text(encoding="utf-8")
                self.assertIn("<html", html_text.lower())
                self.assertNotIn("http://", html_text)
                self.assertNotIn("https://", html_text)

                report = json.loads(out_json.read_text(encoding="utf-8"))
                self.assertEqual(report["health"]["dropped_total"], 0)
                self.assertEqual(report["health"]["total_events"], len(events))


class TestLifetimeAndHardening(unittest.TestCase):
    """Suite 6: Issue #70 regressions (_OpBox C-pin, dealloc/close races, OOM drain, 3.13t GC)."""

    def test_pending_op_box_gc_drop_no_uaf_no_leak(self) -> None:
        fd_before = _count_open_fds()
        with Engine(compute_threads=2) as eng:
            gate = ByteGate(eng, total_bytes=100)
            lane = ResourceLane(eng, capacity_k=1)

            # 1. Pending Gate, Lane, and Timer _OpBox dropped and GC'd before drain.
            cq = CompletionQueue()
            blocker_l = gate.acquire(100)
            blocker_p = lane.acquire_permit()

            lease_imm, g_box = gate._acquire_async_cq(50, cq, 1001)
            self.assertIsNone(lease_imm)
            self.assertIsNotNone(g_box)

            perm_imm, l_box = lane._acquire_permit_async_cq(cq, 1002)
            self.assertIsNone(perm_imm)
            self.assertIsNotNone(l_box)

            t_box = Timer._arm_op_cq(eng, cq, 5000, int(sluice.TimerArmMode.RELATIVE_MS), 1003)
            self.assertIsNotNone(t_box)

            # Drop all _OpBox references while ops are still SLC_PENDING.
            del g_box, l_box, t_box
            gc.collect()

            # Release blockers (exercises cancel-vs-grant race after _OpBox GC).
            blocker_l.release()
            blocker_p.release()

            # Drain CQ; orphaned grants must be auto-released and pins freed cleanly.
            deadline = time.monotonic() + 2.0
            drained_tags: set[int] = set()
            while len(drained_tags) < 3 and time.monotonic() < deadline:
                evs, flags = cq.drain(64)
                for ev in evs:
                    drained_tags.add(ev["user_tag"])
                if not evs and (flags & int(CqFlag.MORE)) == 0:
                    time.sleep(0.002)

            self.assertEqual(gate.stats()["active_leases"], 0)
            self.assertEqual(lane.stats()["active_permits"], 0)
            cq.close()

            # 2. Drop both CQ and pending _OpBox in both orders without explicit close/drain.
            for drop_cq_first in (False, True):
                cq2 = CompletionQueue()
                bl = gate.acquire(100)
                _, box2 = gate._acquire_async_cq(50, cq2, 2001)
                t_box2 = Timer._arm_op_cq(eng, cq2, 5000, int(sluice.TimerArmMode.RELATIVE_MS), 2002)
                if drop_cq_first:
                    del cq2
                    gc.collect()
                    del box2, t_box2
                else:
                    del box2, t_box2
                    gc.collect()
                    del cq2
                gc.collect()
                bl.release()
                gc.collect()

            self.assertEqual(gate.stats()["active_leases"], 0)
            self.assertEqual(lane.stats()["active_permits"], 0)
            lane.close()
            gate.close()

        gc.collect()
        if fd_before >= 0:
            self.assertEqual(_count_open_fds(), fd_before)

    def test_wrapper_dealloc_while_children_or_tokens_alive(self) -> None:
        fd_before = _count_open_fds()
        # 1. Drop Gate while Lease is held, drop Lane while Permit is held.
        with Engine(compute_threads=2) as eng:
            gate = ByteGate(eng, total_bytes=64)
            lease = gate.acquire(32)
            lane = ResourceLane(eng, capacity_k=1)
            permit = lane.acquire_permit()

            del gate, lane
            gc.collect()

            # Lease and Permit must still work safely via their retained C control blocks.
            lease.shrink(16)
            self.assertTrue(lease.release())
            self.assertTrue(permit.release())
            del lease, permit
            gc.collect()
            # Engine.close() (on __exit__) must succeed (proving gate/lane were destroyed, not leaked).

        # 2. Drop Engine and CQ while children (Gate, Lane, Timer, OrderedCommitter) are still alive.
        eng2 = Engine(compute_threads=1)
        cq2 = CompletionQueue()
        gate2 = ByteGate(eng2, total_bytes=64)
        lane2 = ResourceLane(eng2, capacity_k=1)
        tm2 = Timer(eng2, cq2)
        comm2 = OrderedCommitter(eng2, max_reorder_window=4, total_items=2, ready_cq=cq2, ready_user_tag=99)
        comm2.try_submit(0, "hello")

        del eng2, cq2
        gc.collect()

        # Children remain usable and clean up parent C control blocks on their own teardown.
        with gate2.acquire(16):
            pass
        with lane2.acquire_permit():
            pass
        tm2.arm_after_ms(5000, user_tag=12)
        tm2.cancel()
        del comm2, tm2, lane2, gate2
        gc.collect()

        if fd_before >= 0:
            self.assertEqual(_count_open_fds(), fd_before)

    def test_lease_and_permit_gc_under_concurrent_close_race(self) -> None:
        with Engine(compute_threads=2) as eng:
            for _ in range(25):
                gate = ByteGate(eng, total_bytes=128)
                lane = ResourceLane(eng, capacity_k=4)
                stop = threading.Event()
                errors: list[BaseException] = []

                def _closer() -> None:
                    while not stop.is_set():
                        for obj in (gate, lane):
                            try:
                                obj.close()
                            except SluiceBusyError:
                                pass
                            except BaseException as exc:
                                errors.append(exc)
                                return
                        time.sleep(0.0001)

                t = threading.Thread(target=_closer)
                t.start()
                try:
                    for _i in range(40):
                        try:
                            l_obj = gate.try_acquire(16)
                        except (SluiceBusyError, SluiceEngineClosingError):
                            l_obj = None
                        try:
                            p_obj = lane.try_acquire_permit()
                        except (SluiceBusyError, SluiceEngineClosingError):
                            p_obj = None
                        # Put into reference cycle with a list so cyclic GC exercises tp_clear + dealloc.
                        cycle: list[object] = [l_obj, p_obj]
                        cycle.append(cycle)
                        del l_obj, p_obj, cycle
                        if _i % 10 == 0:
                            gc.collect()
                finally:
                    stop.set()
                    t.join(timeout=10.0)

                gc.collect()
                if not gate.closed:
                    self.assertEqual(gate.stats()["active_leases"], 0)
                    gate.close()
                if not lane.closed:
                    self.assertEqual(lane.stats()["active_permits"], 0)
                    lane.close()
                self.assertEqual(errors, [])

    def test_cq_drain_oom_cleanup(self) -> None:
        fd_before = _count_open_fds()
        with Engine(compute_threads=2) as eng:
            gate = ByteGate(eng, total_bytes=100)
            lane = ResourceLane(eng, capacity_k=1)

            for fail_after in (0, 1, 2, 3):
                cq = CompletionQueue()

                # Queue an internal Lifetime A fence by closing a ready_cq committer.
                comm = OrderedCommitter(eng, max_reorder_window=2, total_items=1, ready_cq=cq, ready_user_tag=77)
                comm.try_submit(0, "x")
                comm.close()

                # Queue a pending Gate acquire and Lane permit acquire, then release blockers so grants land in CQ.
                bl = gate.acquire(100)
                bp = lane.acquire_permit()
                _, g_box = gate._acquire_async_cq(50, cq, 3001)
                _, l_box = lane._acquire_permit_async_cq(cq, 3002)
                t_box = Timer._arm_op_cq(eng, cq, 1, int(sluice.TimerArmMode.RELATIVE_MS), 3003)

                bl.release()
                bp.release()

                # Wait until all 5 events (COMMITTER_READY + fence + gate + lane + timer) are posted.
                deadline = time.monotonic() + 2.0
                while cq.stats()["pending_events"] < 5 and time.monotonic() < deadline:
                    time.sleep(0.002)

                with self.assertRaises(MemoryError):
                    cq._drain_oom_test(64, fail_after)

                # Even after OOM, every popped op pin must be marked drained and every granted
                # lease/permit must have been released back to Sluice core.
                self.assertTrue(g_box.drained)
                self.assertTrue(l_box.drained)
                self.assertTrue(t_box.drained)
                self.assertEqual(gate.stats()["active_leases"], 0)
                self.assertEqual(lane.stats()["active_permits"], 0)

                del g_box, l_box, t_box
                gc.collect()
                cq.close()

            lane.close()
            gate.close()

        gc.collect()
        if fd_before >= 0:
            self.assertEqual(_count_open_fds(), fd_before)

    def test_cq_drain_max_events_overflow(self) -> None:
        oversized = (1 << 64) // 40 + 1
        with Engine(compute_threads=1) as eng:
            cq = CompletionQueue()
            comm = OrderedCommitter(
                eng, max_reorder_window=2, total_items=1, ready_cq=cq, ready_user_tag=99
            )
            self.assertTrue(comm.try_submit(0, "x"))

            deadline = time.monotonic() + 2.0
            while cq.stats()["pending_events"] < 1 and time.monotonic() < deadline:
                time.sleep(0.002)

            with self.assertRaises((MemoryError, OverflowError)):
                cq.drain(oversized)

            with self.assertRaises((MemoryError, OverflowError)):
                cq._drain_oom_test(oversized, 0)

            # Verify drain_busy and handle guard were released and the queued event is still intact.
            evs, _flags = cq.drain(64)
            self.assertEqual(len(evs), 1)
            self.assertEqual(evs[0]["user_tag"], 99)

            comm.close()
            # Drain internal Lifetime A fence posted by comm.close().
            cq.drain(64)
            cq.close()

    def test_engine_drain_trace_max_events_overflow(self) -> None:
        oversized = (1 << 58) + 1
        with Engine(
            compute_threads=1,
            trace_ring_capacity=256,
            trace_init_mask=int(TraceMask.ALL),
        ) as eng:
            gate = ByteGate(eng, total_bytes=64)
            l1 = gate.acquire(16)
            l2 = gate.acquire(16)
            l1.release()
            l2.release()
            gate.close()

            with self.assertRaises((MemoryError, OverflowError)):
                eng.drain_trace(oversized)

            with self.assertRaises((MemoryError, OverflowError)):
                eng.drain_trace(oversized, raw=True)

            # Verify engine guard was released and recorded trace events are still drainable.
            events, dropped, _flags = eng.drain_trace(256)
            self.assertEqual(dropped, 0)
            self.assertGreaterEqual(len(events), 2)

    def test_committer_concurrent_traverse_and_close_313t(self) -> None:
        with Engine(compute_threads=2) as eng:
            for _ in range(15):
                comm = OrderedCommitter(eng, max_reorder_window=32, total_items=0)
                stop = threading.Event()
                errors: list[BaseException] = []
                err_lock = threading.Lock()

                def _worker() -> None:
                    ord_val = 0
                    while not stop.is_set():
                        try:
                            comm.try_submit(ord_val, {"k": ord_val})
                            ord_val += 1
                            comm.drain_ready(max_items=8)
                        except (SluiceBusyError, SluiceEngineClosingError):
                            return
                        except SluiceError:
                            return
                        except BaseException as exc:
                            with err_lock:
                                errors.append(exc)
                            return

                def _traverser() -> None:
                    while not stop.is_set():
                        try:
                            _ = gc.get_referents(comm)
                        except BaseException as exc:
                            with err_lock:
                                errors.append(exc)
                            return

                workers = [threading.Thread(target=_worker) for _ in range(2)]
                traversers = [threading.Thread(target=_traverser) for _ in range(2)]
                for t in workers + traversers:
                    t.start()

                time.sleep(0.003)
                for _attempt in range(200):
                    try:
                        comm.close()
                        break
                    except SluiceBusyError:
                        time.sleep(0.0002)

                stop.set()
                for t in workers + traversers:
                    t.join(timeout=10.0)
                comm.close()
                gc.collect()
                self.assertEqual(errors, [])

    def test_cq_concurrent_drainers_mpsc_guard(self) -> None:
        with Engine(compute_threads=2) as eng:
            gate = ByteGate(eng, total_bytes=100)
            cq = CompletionQueue()
            blocker = gate.acquire(100)
            stop = threading.Event()
            errors: list[BaseException] = []
            err_lock = threading.Lock()
            next_op_id = [1]
            id_lock = threading.Lock()

            def _alloc_id() -> int:
                with id_lock:
                    val = next_op_id[0]
                    next_op_id[0] += 1
                    return val

            def _submitter(tid: int) -> None:
                try:
                    for i in range(150):
                        op_id = _alloc_id()
                        if i % 2 == 0:
                            lease, box = gate._acquire_async_cq(50, cq, op_id)
                            if lease is not None:
                                lease.release()
                            elif box is not None:
                                if i % 4 == 0:
                                    box.cancel()
                                del box
                        else:
                            t_box = Timer._arm_op_cq(
                                eng, cq, 5000, int(sluice.TimerArmMode.RELATIVE_MS), op_id
                            )
                            if i % 3 == 0:
                                t_box.cancel()
                            del t_box
                        if i % 30 == 0:
                            gc.collect()
                except BaseException as exc:
                    with err_lock:
                        errors.append(exc)

            def _drainer() -> None:
                try:
                    while not stop.is_set():
                        try:
                            evs, _flags = cq.drain(64)
                            for ev in evs:
                                if ev["kind"] == int(CqEventKind.GATE) and ev["op_ec"] == int(ErrCode.OK):
                                    tok = ev["lease"]
                                    if tok:
                                        gate._wrap_lease(tok).release()
                        except SluiceBusyError:
                            # Expected when another drainer holds the MPSC single-consumer guard.
                            continue
                except BaseException as exc:
                    with err_lock:
                        errors.append(exc)

            drainers = [threading.Thread(target=_drainer) for _ in range(2)]
            submitters = [threading.Thread(target=_submitter, args=(i,)) for i in range(4)]
            for t in drainers + submitters:
                t.start()
            for t in submitters:
                t.join(timeout=30.0)
                self.assertFalse(t.is_alive())

            gc.collect()
            blocker.release()
            time.sleep(0.02)
            stop.set()
            for t in drainers:
                t.join(timeout=10.0)
                self.assertFalse(t.is_alive())

            # Final single-threaded drain to flush any trailing events.
            deadline = time.monotonic() + 2.0
            while time.monotonic() < deadline:
                evs, flags = cq.drain(64)
                for ev in evs:
                    if ev["kind"] == int(CqEventKind.GATE) and ev["op_ec"] == int(ErrCode.OK):
                        tok = ev["lease"]
                        if tok:
                            gate._wrap_lease(tok).release()
                if not evs and (flags & int(CqFlag.MORE)) == 0 and cq.stats()["pending_events"] == 0:
                    break
                time.sleep(0.002)

            self.assertEqual(errors, [])
            st = cq.stats()
            self.assertEqual(st["closed"], 0)
            self.assertEqual(st["active_bindings"], 0)
            self.assertEqual(st["posted_events"], st["popped_events"])
            self.assertEqual(gate.stats()["active_leases"], 0)
            cq.close()
            gate.close()


class TestTaskGroupAndTyping(unittest.TestCase):
    """Suite 7: TaskGroup binding, SLUICE_1.8 window watch, and PEP 561 typing stubs."""

    def test_abi_1_8_and_exports(self) -> None:
        self.assertGreaterEqual(abi_version(), 0x00010800)
        self.assertEqual(int(CqEventKind.COMMITTER_WINDOW), 9)
        self.assertEqual(int(sluice.GroupState.OPEN), 0)
        self.assertEqual(int(sluice.GroupState.SEALED), 1)
        self.assertEqual(int(sluice.GroupState.DRAINED), 2)

    def test_task_group_sync_and_error_reporting(self) -> None:
        with Engine(compute_threads=2) as eng:
            grp = sluice.TaskGroup(eng, cls=LaneClass.FAST, soft_deadline_ms=0)
            self.assertFalse(grp.closed)
            st = grp.stats()
            self.assertEqual(st["state"], int(sluice.GroupState.OPEN))
            self.assertEqual(st["cancel_active"], 0)

            # Report out-of-order errors: MinOrdinalError must track lowest ordinal.
            grp.report_error(10, int(ErrCode.TIMEOUT))
            grp.report_error(4, int(ErrCode.OVER_BUDGET))
            grp.report_error(7, int(ErrCode.INTERNAL))
            min_ord, min_err = grp.min_error()
            self.assertEqual(min_ord, 4)
            self.assertEqual(min_err, int(ErrCode.OVER_BUDGET))

            # ByteGate / ResourceLane ordinal >= 4 must be pruned immediately.
            gate = ByteGate(eng, total_bytes=128)
            lane = ResourceLane(eng, capacity_k=2)
            with self.assertRaises(sluice.SluiceCancelledError):
                gate.try_acquire(16, cls=LaneClass.FAST, ordinal=5, group=grp)
            with self.assertRaises(sluice.SluiceCancelledError):
                lane.try_acquire_permit(cls=LaneClass.FAST, ordinal=5, group=grp)

            # Lower ordinal (2 < 4) is still allowed while group is open.
            lease = gate.try_acquire(16, cls=LaneClass.FAST, ordinal=2, group=grp)
            self.assertIsNotNone(lease)
            lease.release()
            permit = lane.try_acquire_permit(cls=LaneClass.FAST, ordinal=2, group=grp)
            self.assertIsNotNone(permit)
            permit.release()

            grp.seal()
            grp.wait_sync()
            self.assertEqual(grp.stats()["state"], int(sluice.GroupState.DRAINED))
            grp.close()
            self.assertTrue(grp.closed)
            grp.close()  # idempotent

            with self.assertRaises(SluiceEngineClosingError):
                grp.stats()

            lane.close()
            gate.close()

    def test_task_group_asyncio_cancel_and_drain(self) -> None:
        async def _run() -> None:
            with Engine(compute_threads=2) as eng:
                gate = ByteGate(eng, total_bytes=64)
                lane = ResourceLane(eng, capacity_k=1)
                grp = sluice.TaskGroup(eng)
                async with AsyncCompletionQueue() as ac:
                    # Exhaust both gate and lane so group-tagged ops enqueue.
                    g_hold = gate.acquire(64)
                    l_hold = lane.acquire_permit()

                    t_gate_hi = asyncio.create_task(
                        ac.acquire_lease(gate, 32, ordinal=10, group=grp)
                    )
                    t_lane_hi = asyncio.create_task(
                        ac.acquire_permit(lane, ordinal=12, group=grp)
                    )
                    t_gate_lo = asyncio.create_task(
                        ac.acquire_lease(gate, 32, ordinal=2, group=grp)
                    )
                    await asyncio.sleep(0.01)

                    # Prune [5, inf) -> ordinals 10 & 12 cancelled, ordinal 2 survives.
                    grp.request_cancel(from_ordinal=5, reason=int(ErrCode.CANCELLED))
                    with self.assertRaises(sluice.SluiceCancelledError):
                        await t_gate_hi
                    with self.assertRaises(sluice.SluiceCancelledError):
                        await t_lane_hi

                    # Arm wait_group_drained BEFORE sealing & releasing ordinal 2.
                    drain_task = asyncio.create_task(ac.wait_group_drained(grp))
                    await asyncio.sleep(0.005)
                    grp.seal()
                    g_hold.release()
                    l_hold.release()

                    lease_lo = await t_gate_lo
                    self.assertTrue(lease_lo.active)
                    lease_lo.release()

                    drain_ec = await asyncio.wait_for(drain_task, timeout=2.0)
                    self.assertEqual(drain_ec, int(ErrCode.CANCELLED))
                    self.assertEqual(grp.stats()["state"], int(sluice.GroupState.DRAINED))

                    # Cleanly drained group returns ErrCode.OK.
                    grp_ok = sluice.TaskGroup(eng)
                    grp_ok.seal()
                    ok_ec = await asyncio.wait_for(ac.wait_group_drained(grp_ok), timeout=2.0)
                    self.assertEqual(ok_ec, int(ErrCode.OK))
                    grp_ok.close()

                grp.close()
                lane.close()
                gate.close()

        asyncio.run(_run())

    def test_committer_watch_window_sync_and_asyncio(self) -> None:
        async def _run() -> None:
            with Engine(compute_threads=2) as eng:
                cq = CompletionQueue()
                comm = OrderedCommitter(eng, max_reorder_window=2, total_items=6)

                # Already in window [0, 2) -> False (0 CQ events).
                self.assertFalse(comm.watch_window(1, cq, user_tag=101))
                evs, _ = cq.drain(16)
                self.assertEqual(evs, [])

                # Out of window (ordinal 3 >= 0 + 2) -> armed (True).
                self.assertTrue(comm.watch_window(3, cq, user_tag=202))
                # Second concurrent watch fails with BUSY.
                with self.assertRaises(SluiceBusyError):
                    comm.watch_window(4, cq, user_tag=203)
                # Disarm before firing returns True; second disarm returns False.
                self.assertTrue(comm.disarm_window_watch())
                self.assertFalse(comm.disarm_window_watch())

                # Re-arm and advance window via drain_ready().
                self.assertTrue(comm.watch_window(3, cq, user_tag=303))
                self.assertTrue(comm.try_submit(0, "a"))
                self.assertTrue(comm.try_submit(1, "b"))
                self.assertEqual(comm.drain_ready(), [(0, "a"), (1, "b")])
                evs, _ = cq.drain(16)
                self.assertEqual(len(evs), 1)
                self.assertEqual(evs[0]["kind"], int(CqEventKind.COMMITTER_WINDOW))
                self.assertEqual(evs[0]["op_ec"], int(ErrCode.OK))
                self.assertEqual(evs[0]["user_tag"], 303)
                # Already fired -> disarm returns False.
                self.assertFalse(comm.disarm_window_watch())
                comm.close()
                cq.close()

                # Asyncio wait_committer_window + cancellation disarm + ac.close() teardown.
                comm2 = OrderedCommitter(eng, max_reorder_window=2, total_items=6)
                async with AsyncCompletionQueue() as ac:
                    # Immediate return when already in window.
                    await ac.wait_committer_window(comm2, 0)

                    # Cancellation cleanly disarms the watch so a subsequent watch succeeds.
                    w_cancel = asyncio.create_task(ac.wait_committer_window(comm2, 4))
                    await asyncio.sleep(0.005)
                    w_cancel.cancel()
                    with self.assertRaises(asyncio.CancelledError):
                        await w_cancel

                    # Real wait awakened by drain_ready().
                    w_real = asyncio.create_task(ac.wait_committer_window(comm2, 2))
                    await asyncio.sleep(0.005)
                    self.assertFalse(w_real.done())
                    self.assertTrue(comm2.try_submit(0, "x"))
                    self.assertEqual(comm2.drain_ready(), [(0, "x")])
                    await asyncio.wait_for(w_real, timeout=2.0)

                    # Pending watch when ac.close() runs must disarm cleanly (zero leaks/BUSY).
                    w_close = asyncio.create_task(ac.wait_committer_window(comm2, 5))
                    await asyncio.sleep(0.005)

                with self.assertRaises(asyncio.CancelledError):
                    await w_close
                comm2.close()

                # Regression 3A-B1: cancelling stale watch A after it fired must NOT disarm new watch B.
                comm3 = OrderedCommitter(eng, max_reorder_window=2, total_items=6)
                cq_gen = CompletionQueue()
                armed_a, gen_a = comm3._watch_window_gen(2, cq_gen, user_tag=11)
                self.assertTrue(armed_a and gen_a >= 1)
                self.assertTrue(comm3.try_submit(0, "g0"))
                self.assertEqual(comm3.drain_ready(), [(0, "g0")])
                # Watch A fired into cq_gen (not yet drained); arm Watch B immediately.
                armed_b, gen_b = comm3._watch_window_gen(3, cq_gen, user_tag=22)
                self.assertTrue(armed_b and gen_b > gen_a)
                # Stale cancel of gen_a must return False and leave Watch B armed!
                self.assertFalse(comm3._disarm_window_watch_if_gen(gen_a))
                self.assertTrue(comm3._disarm_window_watch_if_gen(gen_b))
                evs, _ = cq_gen.drain(16)
                self.assertEqual(len(evs), 1)
                self.assertEqual(evs[0]["user_tag"], 11)
                comm3.close()
                cq_gen.close()

                # Regression 3A-B2: COMMITTER_READY on same CQ must not mis-resolve wait_committer_window.
                ready_seen: list[int] = []
                async with AsyncCompletionQueue(on_event=lambda e: ready_seen.append(e["kind"])) as ac2:
                    comm4 = OrderedCommitter(
                        eng, max_reorder_window=2, total_items=6,
                        ready_cq=ac2.cq, ready_user_tag=1,
                    )
                    w4 = asyncio.create_task(ac2.wait_committer_window(comm4, 3))
                    await asyncio.sleep(0.005)
                    # Submit ordinal 0 -> emits COMMITTER_READY (user_tag=1); must NOT resolve w4!
                    self.assertTrue(comm4.try_submit(0, "r0"))
                    await asyncio.sleep(0.01)
                    self.assertFalse(w4.done())
                    self.assertIn(int(CqEventKind.COMMITTER_READY), ready_seen)
                    self.assertEqual(comm4.drain_ready(), [(0, "r0")])
                    self.assertTrue(comm4.try_submit(1, "r1"))
                    self.assertEqual(comm4.drain_ready(), [(1, "r1")])
                    await asyncio.wait_for(w4, timeout=2.0)
                    comm4.close()

                # Regression 3A-B3: cancelling wait_group_drained must allow retry & safe close().
                grp_retry = sluice.TaskGroup(eng)
                ac3 = AsyncCompletionQueue()
                try:
                    t_c1 = asyncio.create_task(ac3.wait_group_drained(grp_retry))
                    await asyncio.sleep(0.005)
                    t_c1.cancel()
                    with self.assertRaises(asyncio.CancelledError):
                        await t_c1
                    # Closing ac3 while grp_retry is still open must raise BUSY without dismantling ac3.
                    with self.assertRaises(SluiceBusyError):
                        ac3.close()
                    self.assertFalse(ac3.closed)
                    # Retrying wait_group_drained on the same group must reuse the registration cleanly.
                    t_c2 = asyncio.create_task(ac3.wait_group_drained(grp_retry))
                    await asyncio.sleep(0.005)
                    grp_retry.seal()
                    ec_retry = await asyncio.wait_for(t_c2, timeout=2.0)
                    self.assertEqual(ec_retry, int(ErrCode.OK))
                finally:
                    ac3.close()
                    grp_retry.close()

                # Regression 3A-B4: dropping standalone CQ while watch/group pending must not hang/spin.
                import gc
                t0 = time.monotonic()
                with self.assertRaises(TypeError):
                    CompletionQueue(unexpected=1)  # type: ignore[call-arg]
                cq_drop1 = CompletionQueue()
                grp_drop = sluice.TaskGroup(eng)
                grp_drop.notify_on_drained(cq_drop1, user_tag=77)
                del cq_drop1
                gc.collect()
                grp_drop.seal()
                grp_drop.close()

                cq_drop2 = CompletionQueue()
                comm_drop = OrderedCommitter(eng, max_reorder_window=2, total_items=6)
                self.assertTrue(comm_drop.watch_window(4, cq_drop2, user_tag=88))
                del cq_drop2
                gc.collect()
                comm_drop.close()
                self.assertLess(time.monotonic() - t0, 2.0)

        asyncio.run(_run())

    def test_pep561_py_typed_and_stub_parity(self) -> None:
        import ast
        from sluice import _sluice_ext

        pkg_dir = Path(sluice.__file__).resolve().parent
        py_typed = pkg_dir / "py.typed"
        stub_path = pkg_dir / "_sluice_ext.pyi"
        self.assertTrue(py_typed.is_file(), f"missing PEP 561 marker: {py_typed}")
        self.assertTrue(stub_path.is_file(), f"missing typing stub: {stub_path}")

        tree = ast.parse(stub_path.read_text(encoding="utf-8"), filename=str(stub_path))
        stub_top: set[str] = set()
        stub_cls_members: dict[str, set[str]] = {}
        for node in tree.body:
            if isinstance(node, ast.ClassDef):
                stub_top.add(node.name)
                members: set[str] = set()
                for item in node.body:
                    if isinstance(item, (ast.FunctionDef, ast.AsyncFunctionDef)):
                        members.add(item.name)
                    elif isinstance(item, ast.AnnAssign) and isinstance(item.target, ast.Name):
                        members.add(item.target.id)
                stub_cls_members[node.name] = members
            elif isinstance(node, (ast.FunctionDef, ast.AsyncFunctionDef)):
                stub_top.add(node.name)
            elif isinstance(node, ast.AnnAssign) and isinstance(node.target, ast.Name):
                stub_top.add(node.target.id)

        # Every public top-level symbol in _sluice_ext must be present in _sluice_ext.pyi.
        runtime_top = {
            name for name in dir(_sluice_ext) if not name.startswith("__")
        }
        missing_top = runtime_top - stub_top
        self.assertEqual(missing_top, set(), f"symbols missing from _sluice_ext.pyi: {missing_top}")

        # Every public method/property of every C extension class must be declared in _sluice_ext.pyi.
        for cls_name in (
            "Engine",
            "ByteGate",
            "Lease",
            "ResourceLane",
            "Permit",
            "OrderedCommitter",
            "TaskGroup",
            "CompletionQueue",
            "Timer",
            "_OpBox",
        ):
            cls_obj = getattr(_sluice_ext, cls_name)
            rt_members = {
                m for m in cls_obj.__dict__.keys()
                if not (m.startswith("__") and m.endswith("__"))
            }
            missing_members = rt_members - stub_cls_members.get(cls_name, set())
            self.assertEqual(
                missing_members,
                set(),
                f"{cls_name} members missing from _sluice_ext.pyi: {missing_members}",
            )


if __name__ == "__main__":
    unittest.main()
