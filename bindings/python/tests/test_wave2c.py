"""Wave 2C unit & concurrency tests: SLUICE_1.9, _control_ext, and _telemetry_ext."""

from __future__ import annotations

import asyncio
import ctypes
import gc
import os
import struct
import sys
import threading
import time
from typing import Any
import unittest
import weakref

import sluice
from sluice import (
    ByteGate,
    CompletionQueue,
    CqEventKind,
    Engine,
    ErrCode,
    HAS_CONTROL_EXT,
    HAS_TELEMETRY_EXT,
    OrderedCommitter,
    ResourceLane,
    SLC_COMMITTER_WATCH_NEXT_ADVANCE,
    SluiceBusyError,
    SluiceEngineClosingError,
    SluiceError,
    Timer,
    TraceMask,
    abi_version,
)
from sluice.asyncio import AsyncCompletionQueue


class TestWave2C_SLUICE19(unittest.TestCase):
    def test_abi_version_and_constants(self) -> None:
        self.assertGreaterEqual(abi_version(), 0x00010900)
        self.assertEqual(SLC_COMMITTER_WATCH_NEXT_ADVANCE, (1 << 64) - 1)

    def test_max_cancel_groups_and_max_window_watches_options(self) -> None:
        with Engine(compute_threads=2) as eng:
            with ByteGate(eng, total_bytes=1024, max_cancel_groups=64) as gate:
                lease = gate.try_acquire(128)
                self.assertIsNotNone(lease)
                assert lease is not None
                lease.release()
            with ResourceLane(eng, capacity_k=4, max_cancel_groups=64) as lane:
                permit = lane.try_acquire_permit()
                self.assertIsNotNone(permit)
                assert permit is not None
                permit.release()
            with OrderedCommitter(
                eng, max_reorder_window=8, max_window_watches=32
            ) as comm:
                self.assertEqual(comm.stats()["window_size"], 8)

    def test_watch_window_ex_multi_slot_and_selective_cancel(self) -> None:
        with Engine(compute_threads=1) as eng, CompletionQueue() as cq:
            with OrderedCommitter(
                eng, max_reorder_window=4, max_window_watches=8
            ) as comm:
                # Ordinal 2 is already in window [0..3]
                ready, tok0 = comm.watch_window_ex(2, cq, user_tag=100)
                self.assertTrue(ready)
                self.assertEqual(tok0, 0)

                # Arm 3 concurrent watches beyond window [0..3]
                ready1, tok1 = comm.watch_window_ex(4, cq, user_tag=101)
                ready2, tok2 = comm.watch_window_ex(5, cq, user_tag=102)
                ready3, tok3 = comm.watch_window_ex(
                    SLC_COMMITTER_WATCH_NEXT_ADVANCE, cq, user_tag=103
                )
                self.assertFalse(ready1)
                self.assertFalse(ready2)
                self.assertFalse(ready3)
                self.assertNotEqual(tok1, 0)
                self.assertNotEqual(tok2, 0)
                self.assertNotEqual(tok3, 0)
                self.assertEqual(len({tok1, tok2, tok3}), 3)

                # Cancel tok2 selectively; tok1 & tok3 remain armed
                self.assertTrue(comm.cancel_window_watch(tok2))
                # Idempotent second cancel returns False
                self.assertFalse(comm.cancel_window_watch(tok2))

                # Submit ordinal 0 and drain -> next_commit_ord advances to 1 (window [1..4])
                # Both tok1 (target 4) and tok3 (NEXT_ADVANCE) must fire!
                self.assertTrue(comm.try_submit(0, "zero"))
                self.assertEqual(comm.drain_ready(), [(0, "zero")])

                evs, _ = cq.drain(16)
                fired_tags = sorted(
                    ev["user_tag"]
                    for ev in evs
                    if ev["kind"] == int(CqEventKind.COMMITTER_WINDOW)
                )
                self.assertEqual(fired_tags, [101, 103])
                # Cancelling already-fired token returns False
                self.assertFalse(comm.cancel_window_watch(tok1))

    def test_complete_batch_full_partial_and_zero_refcount_leak(self) -> None:
        class Payload:
            pass

        with Engine(compute_threads=1) as eng:
            with OrderedCommitter(eng, max_reorder_window=4) as comm:
                # Empty batch
                self.assertEqual(comm.complete_batch([]), (0, int(ErrCode.OK)))

                # Full batch of 4 items (out of order)
                p_objs = [Payload() for _ in range(6)]
                refs = [weakref.ref(p) for p in p_objs]

                submitted, rc = comm.complete_batch(
                    [(2, p_objs[2]), (0, p_objs[0]), (3, p_objs[3]), (1, p_objs[1])]
                )
                self.assertEqual(submitted, 4)
                self.assertEqual(rc, int(ErrCode.OK))

                # Window is now full (4/4); next batch must submit 0 with BUSY and zero ref leaks
                submitted2, rc2 = comm.complete_batch(
                    [(4, p_objs[4]), (5, p_objs[5])]
                )
                self.assertEqual(submitted2, 0)
                self.assertEqual(rc2, int(ErrCode.BUSY))

                # Drain 2 items -> frees 2 slots, then submit 3 items -> partial 2 accepted + 1 rolled back
                drained = comm.drain_ready(max_items=2)
                self.assertEqual([o for o, _ in drained], [0, 1])

                p_extra = Payload()
                ref_extra = weakref.ref(p_extra)
                submitted3, rc3 = comm.complete_batch(
                    [(4, p_objs[4]), (5, p_objs[5]), (6, p_extra)]
                )
                self.assertEqual(submitted3, 2)
                self.assertEqual(rc3, int(ErrCode.BUSY))

                # Drop local ref to unsubmitted p_extra -> must be GC'd immediately (zero leak!)
                del p_extra
                gc.collect()
                self.assertIsNone(ref_extra())

                # Drain remaining items and verify all payloads collected cleanly
                rest = comm.drain_ready()
                self.assertEqual([o for o, _ in rest], [2, 3, 4, 5])
                del drained, rest, p_objs
                gc.collect()
                for r in refs:
                    self.assertIsNone(r())

    def test_cq_close_and_quiesce(self) -> None:
        with Engine(compute_threads=1) as eng:
            # Idle CQ quiesces immediately with 0 active bindings
            cq_idle = CompletionQueue()
            quiesced, active = cq_idle.close_and_quiesce()
            self.assertTrue(quiesced)
            self.assertEqual(active, 0)
            cq_idle.close()

            # CQ with an armed window watch binding reports (False, >= 1) until cancelled
            cq_busy = CompletionQueue()
            with OrderedCommitter(eng, max_reorder_window=2, max_window_watches=4) as comm:
                ready, tok = comm.watch_window_ex(4, cq_busy, user_tag=77)
                self.assertFalse(ready)
                self.assertNotEqual(tok, 0)
                try:
                    quiesced_b, active_b = cq_busy.close_and_quiesce()
                    self.assertFalse(quiesced_b)
                    self.assertGreaterEqual(active_b, 1)
                finally:
                    comm.cancel_window_watch(tok)
                    cq_busy.drain(16)
            quiesced_after, active_after = cq_busy.close_and_quiesce()
            self.assertTrue(quiesced_after)
            self.assertEqual(active_after, 0)
            cq_busy.close()

    def test_asyncio_multi_watch_committer_window_and_cancel(self) -> None:
        async def _run() -> None:
            with Engine(compute_threads=1) as eng:
                with OrderedCommitter(
                    eng, max_reorder_window=2, max_window_watches=8
                ) as comm:
                    async with AsyncCompletionQueue() as ac:
                        t_keep = asyncio.create_task(
                            ac.watch_committer_window(comm, 2)
                        )
                        t_cancel = asyncio.create_task(
                            ac.watch_committer_window(comm, 3)
                        )
                        t_next = asyncio.create_task(
                            ac.watch_committer_window(
                                comm, SLC_COMMITTER_WATCH_NEXT_ADVANCE
                            )
                        )
                        await asyncio.sleep(0.01)

                        # Cancel t_cancel selectively; t_keep and t_next must still succeed
                        t_cancel.cancel()
                        with self.assertRaises(asyncio.CancelledError):
                            await t_cancel

                        self.assertTrue(comm.try_submit(0, "a"))
                        self.assertEqual(comm.drain_ready(), [(0, "a")])
                        await asyncio.wait_for(
                            asyncio.gather(t_keep, t_next), timeout=2.0
                        )

        asyncio.run(_run())

    def test_watch_window_ex_multi_cq_drop_no_hang_or_leak(self) -> None:
        """RB-3 regression: arming watch_window_ex on two CQs + disarming SLUICE_1.8 must not drop cq1 ref."""
        with Engine(compute_threads=1) as eng:
            comm = OrderedCommitter(eng, max_reorder_window=2, max_window_watches=8)
            cq1 = CompletionQueue()
            cq2 = CompletionQueue()
            r1, tok1 = comm.watch_window_ex(4, cq1, user_tag=201)
            r2, tok2 = comm.watch_window_ex(5, cq2, user_tag=202)
            self.assertFalse(r1)
            self.assertFalse(r2)
            self.assertNotEqual(tok1, 0)
            self.assertNotEqual(tok2, 0)

            # SLUICE_1.8 disarm must not release SLUICE_1.9 per-watch CQ refs.
            comm.disarm_window_watch()

            # Drop Python refs to both CQs while watches are still armed; must NOT spin 5s.
            t0 = time.monotonic()
            del cq1, cq2
            gc.collect()
            self.assertLess(time.monotonic() - t0, 1.0)

            # Closing committer detaches and releases both CQs cleanly without hang or leak.
            t1 = time.monotonic()
            comm.close()
            self.assertLess(time.monotonic() - t1, 1.0)

    def test_asyncio_watch_cancel_on_closing_committer(self) -> None:
        """RB-6 regression: SluiceEngineClosingError in _WindowWatchExCancelHandle.cancel() must not abort ac.close()."""
        async def _run() -> None:
            with Engine(compute_threads=1) as eng:
                comm = OrderedCommitter(eng, max_reorder_window=2, max_window_watches=8)
                ac = AsyncCompletionQueue()
                task = asyncio.create_task(ac.watch_committer_window(comm, 10))
                await asyncio.sleep(0.01)

                # Simulate closing-race: wrap cancel_window_watch or close committer before ac.close().
                # First verify direct handle behavior if committer raises SluiceEngineClosingError:
                class _ClosingProxy:
                    closed = False

                    def cancel_window_watch(self, _tok: int) -> bool:
                        raise SluiceEngineClosingError("closing")

                for box, _fut, _target, kind in list(ac._inflight.values()):
                    if kind == "committer_window" and box is not None:
                        orig = box._committer
                        box._committer = _ClosingProxy()
                        self.assertFalse(box.cancel())
                        box._committer = orig

                # Now close committer first, then close AsyncCompletionQueue; teardown must complete cleanly.
                comm.close()
                ac.close()
                self.assertTrue(ac.closed)
                self.assertTrue(ac.cq.closed)
                with self.assertRaises((asyncio.CancelledError, SluiceEngineClosingError)):
                    await task

        asyncio.run(_run())

    def test_nb8_win32_relay_shard_wait_failed_isolates_bad_slot(self) -> None:
        """NB-8 regression: WAIT_FAILED isolates only the invalid handle and keeps healthy CQs running."""
        from sluice.asyncio import _Win32ProactorRelayShard

        class _FakeWintypes:
            HANDLE = ctypes.c_void_p

        class _FakeCq:
            closed = False

        class _FakeOwner:
            def __init__(self) -> None:
                self._cq = _FakeCq()
                self.closed = False
                self.readable_event = threading.Event()
                self.readable_count = 0

            def _on_readable(self) -> None:
                self.readable_count += 1
                self.readable_event.set()

        class _FakeLoop:
            def is_closed(self) -> bool:
                return False

            def call_soon_threadsafe(self, cb: Any, *args: Any) -> None:
                cb(*args)

        class _FakeWinState:
            def __init__(self) -> None:
                self.cond = threading.Condition()
                self.next_handle = 1000
                self.signaled: set[int] = set()
                self.invalid: set[int] = set()
                self.closed: list[int] = []
                self.waiting_count = 0

            def alloc_handle(self) -> int:
                with self.cond:
                    h = self.next_handle
                    self.next_handle += 1
                    return h

            def set_event(self, h: int) -> int:
                with self.cond:
                    self.signaled.add(int(h))
                    self.cond.notify_all()
                return 1

            def reset_event(self, h: int) -> int:
                with self.cond:
                    self.signaled.discard(int(h))
                return 1

            def close_handle(self, h: int) -> int:
                with self.cond:
                    self.closed.append(int(h))
                return 1

            def invalidate(self, h: int) -> None:
                with self.cond:
                    self.invalid.add(int(h))
                    self.cond.notify_all()

            def wait_for_multiple(
                self, n: int, handles: Any, _wait_all: bool, timeout: int
            ) -> int:
                hs = [int(handles[i]) for i in range(int(n))]
                with self.cond:
                    if timeout == 0:
                        for i, h in enumerate(hs):
                            if h in self.invalid:
                                return 0xFFFFFFFF
                            if h in self.signaled:
                                return i
                        return 0x00000102
                    self.waiting_count += 1
                    self.cond.notify_all()
                    while True:
                        if any(h in self.invalid for h in hs):
                            return 0xFFFFFFFF
                        for i, h in enumerate(hs):
                            if h in self.signaled:
                                return i
                        self.cond.wait(timeout=0.5)

        class _FakeWs2:
            def __init__(self, st: _FakeWinState) -> None:
                self._st = st

            def WSACreateEvent(self) -> int:
                return self._st.alloc_handle()

            def WSAEventSelect(self, _sock: int, _ev: Any, _flags: int) -> int:
                return 0

            def WSAResetEvent(self, ev: int) -> int:
                return self._st.reset_event(ev)

            def WSACloseEvent(self, ev: int) -> int:
                return self._st.close_handle(ev)

        class _FakeK32:
            def __init__(self, st: _FakeWinState) -> None:
                self._st = st

            def CreateEventW(
                self, _sa: Any, _manual: bool, _init: bool, _name: Any
            ) -> int:
                return self._st.alloc_handle()

            def SetEvent(self, ev: int) -> int:
                return self._st.set_event(ev)

            def ResetEvent(self, ev: int) -> int:
                return self._st.reset_event(ev)

            def CloseHandle(self, ev: int) -> int:
                return self._st.close_handle(ev)

            def WaitForMultipleObjects(
                self, n: int, handles: Any, wait_all: bool, timeout: int
            ) -> int:
                return self._st.wait_for_multiple(n, handles, wait_all, timeout)

        # Case 1: One bad CQ handle triggers WAIT_FAILED; shard isolates only
        # that slot and continues delivering events to the two healthy CQs.
        st = _FakeWinState()
        ws2 = _FakeWs2(st)
        k32 = _FakeK32(st)
        shard = _Win32ProactorRelayShard(ctypes, _FakeWintypes, ws2, k32)
        loop: Any = _FakeLoop()
        ok1 = _FakeOwner()
        bad = _FakeOwner()
        ok2 = _FakeOwner()

        self.assertTrue(shard.try_register(1, 101, loop, ok1))  # type: ignore[arg-type]
        self.assertTrue(shard.try_register(2, 102, loop, bad))  # type: ignore[arg-type]
        self.assertTrue(shard.try_register(3, 103, loop, ok2))  # type: ignore[arg-type]

        with shard._lock:
            ev_ok1 = shard._entries[1].read_ev
            ev_bad = shard._entries[2].read_ev
            ev_ok2 = shard._entries[3].read_ev
            thread = shard._thread
        self.assertIsNotNone(thread)
        assert thread is not None

        # Wait until relay loop has entered WaitForMultipleObjects, then corrupt slot 2.
        with st.cond:
            st.cond.wait_for(lambda: st.waiting_count >= 1, timeout=2.0)
        st.invalidate(ev_bad)

        # Signal both healthy CQs; both must still be dispatched!
        st.set_event(ev_ok1)
        st.set_event(ev_ok2)
        self.assertTrue(ok1.readable_event.wait(timeout=2.0))
        self.assertTrue(ok2.readable_event.wait(timeout=2.0))
        self.assertEqual(bad.readable_count, 0)

        with shard._lock:
            self.assertFalse(shard._stopped)
            self.assertNotIn(2, shard._entries)
            self.assertIn(1, shard._entries)
            self.assertIn(3, shard._entries)

        # Isolated handle must NOT have been closed by the relay thread, and
        # late unregister(2) must return immediately without hanging.
        self.assertNotIn(ev_bad, st.closed)
        shard.unregister(2)
        shard.unregister(1)
        shard.unregister(3)
        thread.join(timeout=2.0)
        self.assertFalse(thread.is_alive())
        self.assertTrue(shard._stopped)

        # Case 2: If ctrl_ev itself becomes invalid, shard unwinds cleanly without spinning.
        st2 = _FakeWinState()
        shard2 = _Win32ProactorRelayShard(
            ctypes, _FakeWintypes, _FakeWs2(st2), _FakeK32(st2)
        )
        ctrl_ev2 = shard2._ctrl_ev
        ok3 = _FakeOwner()
        self.assertTrue(shard2.try_register(10, 201, loop, ok3))  # type: ignore[arg-type]
        with shard2._lock:
            thread2 = shard2._thread
        assert thread2 is not None
        with st2.cond:
            st2.cond.wait_for(lambda: st2.waiting_count >= 1, timeout=2.0)
        st2.invalidate(ctrl_ev2)
        thread2.join(timeout=2.0)
        self.assertFalse(thread2.is_alive())
        self.assertTrue(shard2._stopped)


class TestWave2C_ControlExt(unittest.TestCase):
    def setUp(self) -> None:
        if os.environ.get("SLUICE_EXPECT_CONTROL_EXT") == "1":
            self.assertTrue(
                HAS_CONTROL_EXT,
                "SLUICE_EXPECT_CONTROL_EXT=1 but sluice._control_ext failed to import",
            )
        if not HAS_CONTROL_EXT:
            self.skipTest("sluice._control_ext not built (SLUICE_BUILD_PYTHON_CONTROL=OFF)")
        self.ctrl = sluice._control_ext
        assert self.ctrl is not None

    def test_gcra_rate_limiter_and_alias(self) -> None:
        self.assertIs(self.ctrl.TokenBucket, self.ctrl.GcraRateLimiter)
        lim = self.ctrl.GcraRateLimiter(rate_per_sec=100.0, burst=5.0)
        t0 = 1_000_000_000
        for _ in range(5):
            ok, retry_ns = lim.try_acquire(1.0, now_ns=t0)
            self.assertTrue(ok)
            self.assertEqual(retry_ns, 0)
        ok, retry_ns = lim.try_acquire(1.0, now_ns=t0)
        self.assertFalse(ok)
        self.assertGreater(retry_ns, 0)

        # Advance past retry_after_ns -> admitted again
        ok2, retry2 = lim.try_acquire(1.0, now_ns=t0 + retry_ns)
        self.assertTrue(ok2)
        self.assertEqual(retry2, 0)
        st = lim.stats(now_ns=t0 + retry_ns)
        self.assertIn("tat_ns", st)
        self.assertIn("remaining_burst_units", st)

        with self.assertRaises(ValueError):
            self.ctrl.GcraRateLimiter(rate_per_sec=-1.0, burst=1.0)

    def test_circuit_breaker_lifecycle_and_context_manager(self) -> None:
        cb = self.ctrl.CircuitBreaker(
            failure_threshold=4,
            open_duration_ms=500,
            half_open_max_probes=1,
            half_open_success_threshold=1,
        )
        self.assertEqual(cb.state(), "closed")
        t = 10_000_000_000

        # 4 failures trip the breaker open
        for _ in range(4):
            p = cb.try_acquire(now_ns=t)
            self.assertIsNotNone(p)
            assert p is not None
            p.record_failure(now_ns=t)
        self.assertEqual(cb.state(), "open")
        self.assertIsNone(cb.try_acquire(now_ns=t + 100_000_000))

        # After cooldown, transitions to half_open with 1 probe allowed
        t_probe = t + 600_000_000
        probe = cb.try_acquire(now_ns=t_probe)
        self.assertIsNotNone(probe)
        assert probe is not None
        self.assertTrue(probe.is_half_open_probe)
        self.assertEqual(cb.state(), "half_open")
        # Second concurrent probe rejected
        self.assertIsNone(cb.try_acquire(now_ns=t_probe))
        probe.record_success(now_ns=t_probe)
        self.assertEqual(cb.state(), "closed")

        # Context manager records success on clean exit, failure on exception
        p_cm = cb.try_acquire()
        self.assertIsNotNone(p_cm)
        assert p_cm is not None
        with p_cm:
            self.assertTrue(p_cm.active)
        self.assertFalse(p_cm.active)
        st = cb.stats()
        self.assertGreaterEqual(st["transitions_to_open"], 1)
        self.assertGreaterEqual(st["transitions_to_closed"], 1)

    def test_retry_budget(self) -> None:
        rb = self.ctrl.RetryBudget(
            min_retries_per_sec=0.0, retry_ratio=0.2, window_ms=10000
        )
        t = 5_000_000_000
        self.assertFalse(rb.try_acquire_retry(now_ns=t))
        for _ in range(5):
            rb.record_request(now_ns=t)
        self.assertTrue(rb.try_acquire_retry(now_ns=t))
        self.assertFalse(rb.try_acquire_retry(now_ns=t))
        st = rb.stats()
        self.assertEqual(st["deposits"], 5)
        self.assertEqual(st["retries_allowed_budget"], 1)
        self.assertEqual(st["retries_rejected"], 2)

    def test_aimd_gradient_and_adaptive_concurrency(self) -> None:
        aimd = self.ctrl.AimdPolicy(
            initial_limit=10, min_limit=2, max_limit=32, target_latency_us=5000.0
        )
        self.assertEqual(aimd.limit(), 10)
        self.assertGreater(aimd.on_sample(1_000_000, 8, False), 10)  # 1ms < 5ms -> increase
        after_drop = aimd.on_sample(1_000_000, 8, True)
        self.assertLess(after_drop, 11)

        grad = self.ctrl.GradientPolicy(initial_limit=16, min_limit=2, max_limit=64)
        self.assertEqual(grad.limit(), 16)
        grad.on_sample(2_000_000, 10, False)
        grad.on_sample(2_000_000, 10, False)
        self.assertGreaterEqual(grad.limit(), 16)
        grad.on_sample(50_000_000, 16, True)
        self.assertLessEqual(grad.limit(), 16)

        ac = self.ctrl.AdaptiveConcurrency(mode="aimd", initial_limit=4, min_limit=1, max_limit=16)
        for _ in range(4):
            self.assertTrue(ac.try_acquire())
        self.assertFalse(ac.try_acquire())
        self.assertEqual(ac.inflight(), 4)
        ac.release(rtt_ns=1_000_000, dropped=False)
        self.assertEqual(ac.inflight(), 3)
        st = ac.stats()
        self.assertEqual(st["accepted"], 4)
        self.assertEqual(st["rejected"], 1)

    def test_control_mt_stress(self) -> None:
        lim = self.ctrl.GcraRateLimiter(rate_per_sec=1_000_000.0, burst=1000.0)
        cb = self.ctrl.CircuitBreaker(failure_threshold=100, open_duration_ms=1000)
        ac = self.ctrl.AdaptiveConcurrency(mode="gradient", initial_limit=16, min_limit=2, max_limit=64)
        errors: list[BaseException] = []

        def worker() -> None:
            try:
                for _ in range(500):
                    lim.try_acquire(1.0)
                    p = cb.try_acquire()
                    if p is not None:
                        p.record_success()
                    if ac.try_acquire():
                        ac.release(rtt_ns=500_000)
            except BaseException as exc:
                errors.append(exc)

        threads = [threading.Thread(target=worker) for _ in range(6)]
        for th in threads:
            th.start()
        for th in threads:
            th.join()
        self.assertEqual(errors, [])

    def test_control_overflow_bounds_and_double_init_guard(self) -> None:
        """RB-4 regression: safe double->uint64 bounds (no llround UB) & double-__init__ rejection."""
        # Out-of-range rate/burst above uint64 must raise OverflowError
        with self.assertRaises(OverflowError):
            self.ctrl.GcraRateLimiter(rate_per_sec=1e20, burst=1.0)
        with self.assertRaises(OverflowError):
            self.ctrl.GcraRateLimiter(rate_per_sec=100.0, burst=1e20)

        # Value in (LLONG_MAX, UINT64_MAX) must work or raise cleanly without signed UB
        lim_hi = self.ctrl.GcraRateLimiter(rate_per_sec=1.2e19, burst=1.2e19)
        ok, retry = lim_hi.try_acquire(cost=1e20)
        self.assertFalse(ok)
        self.assertEqual(retry, (1 << 64) - 1)

        # RetryBudget overflow guards
        with self.assertRaises(OverflowError):
            self.ctrl.RetryBudget(retry_ratio=1e-20)
        with self.assertRaises(OverflowError):
            self.ctrl.RetryBudget(min_retries_per_sec=1e20)

        # Double __init__ must raise RuntimeError without leaking
        lim = self.ctrl.GcraRateLimiter(rate_per_sec=10.0, burst=2.0)
        with self.assertRaises(RuntimeError):
            lim.__init__(rate_per_sec=20.0, burst=4.0)
        cb = self.ctrl.CircuitBreaker()
        with self.assertRaises(RuntimeError):
            cb.__init__()
        rb = self.ctrl.RetryBudget()
        with self.assertRaises(RuntimeError):
            rb.__init__()
        aimd = self.ctrl.AimdPolicy()
        with self.assertRaises(RuntimeError):
            aimd.__init__()
        grad = self.ctrl.GradientPolicy()
        with self.assertRaises(RuntimeError):
            grad.__init__()
        ac = self.ctrl.AdaptiveConcurrency()
        with self.assertRaises(RuntimeError):
            ac.__init__()

    def test_nb7_dropped_does_not_double_count_deadline_expired(self) -> None:
        """NB-7 regression: dropped=True sets delta_overloaded=1 only (delta_deadline_expired=0)."""
        # GradientPolicy: under flat RTT (gradient == 1.0), delta_overloaded=1 suppresses
        # headroom growth (limit holds at 20) instead of triggering deadline_backoff halving.
        grad = self.ctrl.GradientPolicy(
            initial_limit=20,
            min_limit=2,
            max_limit=64,
            smoothing=0.5,
            min_gradient=0.5,
        )
        self.assertEqual(grad.on_sample(2_000_000, 16, False), 20)
        self.assertEqual(grad.on_sample(2_000_000, 16, True), 20)
        self.assertGreater(grad.on_sample(2_000_000, 16, False), 20)

        # AdaptiveConcurrency(mode="gradient") must match GradientPolicy dropped=True semantics.
        ac_grad = self.ctrl.AdaptiveConcurrency(
            mode="gradient", initial_limit=20, min_limit=2, max_limit=64
        )
        self.assertEqual(ac_grad.on_sample(2_000_000, 16, False), 20)
        self.assertEqual(ac_grad.on_sample(2_000_000, 16, True), 20)
        self.assertGreater(ac_grad.on_sample(2_000_000, 16, False), 20)

        # AdaptiveConcurrency(mode="aimd") must match AimdPolicy on identical sample sequences.
        aimd = self.ctrl.AimdPolicy(
            initial_limit=10, min_limit=2, max_limit=32, target_latency_us=5000.0
        )
        ac_aimd = self.ctrl.AdaptiveConcurrency(
            mode="aimd",
            initial_limit=10,
            min_limit=2,
            max_limit=32,
            target_latency_us=5000.0,
        )
        for rtt_ns, inflight, dropped in [
            (1_000_000, 8, False),
            (1_000_000, 8, True),
            (1_000_000, 8, False),
            (10_000_000, 8, True),
        ]:
            self.assertEqual(
                ac_aimd.on_sample(rtt_ns, inflight, dropped),
                aimd.on_sample(rtt_ns, inflight, dropped),
            )

    def test_codel_shedder_and_weighted_fair_quota(self) -> None:
        codel = self.ctrl.CodelShedder(
            target_ns=5_000_000, interval_ns=100_000_000, enable_adaptive_lifo=True
        )
        act, dropping, cnt, _ = codel.on_dequeue(1_000_000, now_ns=1_000_000_000)
        self.assertEqual(act, "accept")
        self.assertFalse(dropping)
        self.assertEqual(cnt, 0)

        act2, dropping2, _, _ = codel.on_dequeue(10_000_000, now_ns=1_010_000_000)
        self.assertEqual(act2, "prefer_lifo")
        self.assertFalse(dropping2)

        act3, dropping3, cnt3, _ = codel.on_dequeue(10_000_000, now_ns=1_120_000_000)
        self.assertEqual(act3, "shed")
        self.assertTrue(dropping3)
        self.assertGreaterEqual(cnt3, 1)
        self.assertTrue(codel.is_dropping())
        st = codel.stats()
        self.assertEqual(st["total_dequeued"], 3)
        self.assertEqual(st["total_shed"], 1)
        codel.reset()
        self.assertFalse(codel.is_dropping())

        wfq = self.ctrl.WeightedFairQuota(
            total_units_per_sec=1000, shared_burst_units=100, work_conserving=True
        )
        self.assertEqual(wfq.max_tenants, 64)
        self.assertEqual(self.ctrl.FAIR_QUOTA_MAX_TENANTS, 64)
        wfq.configure_tenant(0, weight=3, guaranteed_units_per_sec=200, max_burst_units=50)
        wfq.configure_tenant(1, weight=1, guaranteed_units_per_sec=100, max_burst_units=20)
        self.assertEqual(wfq.active_tenants(), 2)
        self.assertEqual(wfq.total_weight(), 4)
        self.assertTrue(wfq.try_acquire(0, cost=30, now_ns=1_000_000_000))
        ts = wfq.tenant_stats(0)
        self.assertTrue(ts["registered"])
        self.assertEqual(ts["acquired_units"], 30)
        wfq.remove_tenant(1)
        self.assertEqual(wfq.active_tenants(), 1)
        wfq.reset()

    def test_asyncio_lease_and_permit_context_managers(self) -> None:
        async def _run() -> None:
            with Engine(compute_threads=1) as eng:
                with ByteGate(eng, total_bytes=1024) as gate:
                    with ResourceLane(eng, 2) as lane:
                        async with AsyncCompletionQueue() as ac:
                            async with ac.lease(gate, 256) as lease:
                                self.assertTrue(lease.active)
                                async with ac.permit(lane) as permit:
                                    self.assertTrue(permit.active)
                                self.assertFalse(permit.active)
                            self.assertFalse(lease.active)

        asyncio.run(_run())


class TestWave2C_TelemetryExt(unittest.TestCase):
    def setUp(self) -> None:
        if os.environ.get("SLUICE_EXPECT_TELEMETRY_EXT") == "1":
            self.assertTrue(
                HAS_TELEMETRY_EXT,
                "SLUICE_EXPECT_TELEMETRY_EXT=1 but sluice._telemetry_ext failed to import",
            )
        if not HAS_TELEMETRY_EXT:
            self.skipTest("sluice._telemetry_ext not built (SLUICE_BUILD_PYTHON_TELEMETRY=OFF)")
        self.tel = sluice._telemetry_ext
        assert self.tel is not None

    def test_render_prometheus_default_and_custom_prefix(self) -> None:
        with Engine(compute_threads=2, enable_latency_hist=True) as eng:
            with ByteGate(eng, total_bytes=4096, enable_latency_hist=True) as gate, \
                 ResourceLane(eng, capacity_k=4, enable_latency_hist=True) as lane, \
                 OrderedCommitter(eng, max_reorder_window=8) as comm, \
                 CompletionQueue() as cq:
                prom = self.tel.render_prometheus(
                    eng,
                    gates=[("ingress", gate)],
                    lanes=[("worker", lane)],
                    committers=[("out", comm)],
                    cqs=[("main", cq)],
                )
                self.assertIn("sluice_engine_worker_count", prom)
                self.assertIn('gate="ingress"', prom)
                self.assertIn('lane_name="worker"', prom)
                self.assertIn('committer="out"', prom)
                self.assertIn('cq="main"', prom)

                custom = self.tel.render_prometheus(eng, prefix="myapp")
                self.assertIn("myapp_engine_worker_count", custom)
                self.assertNotIn("sluice_engine_worker_count", custom)

        # Closed engine raises SluiceEngineClosingError cleanly (zero UAF)
        with self.assertRaises(SluiceEngineClosingError):
            self.tel.render_prometheus(eng)

        # Wrong type raises TypeError
        with self.assertRaises(TypeError):
            self.tel.render_prometheus("not-an-engine")  # type: ignore[arg-type]

    def test_pftrace_encode_and_stream_writer(self) -> None:
        with Engine(
            compute_threads=1,
            trace_ring_capacity=128,
            trace_init_mask=int(TraceMask.ALL),
        ) as eng:
            with ByteGate(eng, total_bytes=1024) as gate:
                for _ in range(5):
                    lease = gate.try_acquire(64)
                    assert lease is not None
                    lease.release()
            raw, _dropped, _flags = eng.drain_trace(max_events=256, raw=True)
            self.assertGreater(len(raw), 0)
            self.assertEqual(len(raw) % 64, 0)

            pf = self.tel.encode_pftrace(raw, process_name="sluice_py_test")
            self.assertIsInstance(pf, bytes)
            self.assertGreater(len(pf), 0)
            self.assertIn(b"sluice_py_test", pf)

            # Streaming writer with incremental flush and finish
            sw = self.tel.PftraceStreamWriter(max_bytes=0)
            with self.assertRaises(RuntimeError):
                sw.__init__(max_bytes=0)
            written = sw.write_raw(raw)
            self.assertEqual(written, len(raw) // 64)
            self.assertGreater(sw.size(), 0)
            chunk1 = sw.flush()
            self.assertGreater(len(chunk1), 0)
            self.assertEqual(sw.size(), 0)
            sw.write_raw(raw)
            chunk2 = sw.finish()
            self.assertGreater(len(chunk2), 0)
            self.assertEqual(sw.size(), 0)

            # Invalid alignment raises ValueError
            with self.assertRaises(ValueError):
                self.tel.encode_pftrace(b"123")
            with self.assertRaises(ValueError):
                sw.write_raw(b"123")

    def test_otlp_metrics_and_traces_encoding(self) -> None:
        with Engine(
            compute_threads=1,
            trace_ring_capacity=64,
            trace_init_mask=int(TraceMask.ALL),
            enable_latency_hist=True,
        ) as eng:
            with ByteGate(eng, total_bytes=1024) as gate:
                lease = gate.try_acquire(128)
                assert lease is not None
                lease.release()
                before_ns = time.time_ns() - 5_000_000_000
                otlp_m = self.tel.encode_otlp_metrics(
                    eng, gates=[("g0", gate)], service_name="sluice-py-svc"
                )
                after_ns = time.time_ns() + 5_000_000_000
                self.assertIsInstance(otlp_m, bytes)
                self.assertGreater(len(otlp_m), 0)
                self.assertIn(b"sluice-py-svc", otlp_m)

                # RB-5 regression: verify OTLP DataPoint.time_unix_nano (field 3, wire type 1 -> tag 0x19)
                # carries a real Unix-epoch timestamp rather than monotonic uptime near 1970.
                found_unix_ts = False
                for idx in range(len(otlp_m) - 8):
                    if otlp_m[idx] == 0x19:
                        ts_val = struct.unpack_from("<Q", otlp_m, idx + 1)[0]
                        if before_ns <= ts_val <= after_ns:
                            found_unix_ts = True
                            break
                self.assertTrue(
                    found_unix_ts,
                    "encode_otlp_metrics did not emit a Unix-epoch time_unix_nano timestamp",
                )

            raw, _, _ = eng.drain_trace(max_events=64, raw=True)
            otlp_t = self.tel.encode_otlp_traces(raw, service_name="sluice-py-trace")
            self.assertIsInstance(otlp_t, bytes)
            self.assertGreater(len(otlp_t), 0)
            self.assertIn(b"sluice-py-trace", otlp_t)

    def test_telemetry_mt_stress(self) -> None:
        with Engine(compute_threads=2, enable_latency_hist=True) as eng:
            with ByteGate(eng, total_bytes=4096) as gate:
                errors: list[BaseException] = []

                def worker() -> None:
                    try:
                        for _ in range(50):
                            txt = self.tel.render_prometheus(eng, gates=[("g", gate)])
                            assert "sluice_engine_worker_count" in txt
                            pb = self.tel.encode_otlp_metrics(eng, gates=[("g", gate)])
                            assert len(pb) > 0
                    except BaseException as exc:
                        errors.append(exc)

                threads = [threading.Thread(target=worker) for _ in range(4)]
                for th in threads:
                    th.start()
                for th in threads:
                    th.join()
                self.assertEqual(errors, [])

    def test_pftrace_process_name_and_otlp_wall_clock_offset(self) -> None:
        with Engine(
            compute_threads=1,
            trace_ring_capacity=64,
            trace_init_mask=int(TraceMask.ALL),
        ) as eng:
            with ByteGate(eng, total_bytes=1024) as gate:
                lease = gate.try_acquire(64)
                assert lease is not None
                lease.release()
            raw, _, _ = eng.drain_trace(max_events=64, raw=True)
            self.assertGreater(len(raw), 0)

            sw = self.tel.PftraceStreamWriter(max_bytes=0, process_name="sluice-custom-proc")
            written = sw.write_raw(raw)
            self.assertGreater(written, 0)
            out = sw.finish()
            self.assertIn(b"sluice-custom-proc", out)

            offset_ns = 1_700_000_000_000_000_000
            otlp_t = self.tel.encode_otlp_traces(
                raw, service_name="sluice-offset-svc", wall_clock_offset_ns=offset_ns
            )
            self.assertIn(b"sluice-offset-svc", otlp_t)
            self.assertGreater(len(otlp_t), 0)


if __name__ == "__main__":
    unittest.main()
