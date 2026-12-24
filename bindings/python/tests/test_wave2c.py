"""Wave 2C unit & concurrency tests: SLUICE_1.9, _control_ext, and _telemetry_ext."""

from __future__ import annotations

import asyncio
import gc
import os
import sys
import threading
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

            # Streaming writer with incremental flush and finish
            sw = self.tel.PftraceStreamWriter(max_bytes=0)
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
                otlp_m = self.tel.encode_otlp_metrics(
                    eng, gates=[("g0", gate)], service_name="sluice-py-svc"
                )
                self.assertIsInstance(otlp_m, bytes)
                self.assertGreater(len(otlp_m), 0)
                self.assertIn(b"sluice-py-svc", otlp_m)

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


if __name__ == "__main__":
    unittest.main()
