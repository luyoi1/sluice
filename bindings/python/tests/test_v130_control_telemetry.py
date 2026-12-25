"""Unit tests for v1.3.0 _control_ext and _telemetry_ext Python bindings."""

from __future__ import annotations

import os
import unittest

from sluice import (
    ByteGate,
    Engine,
    HAS_CONTROL_EXT,
    HAS_TELEMETRY_EXT,
    TraceMask,
    _control_ext,
    _telemetry_ext,
)


class TestV130ControlTelemetry(unittest.TestCase):
    def test_v130_control_primitives(self) -> None:
        if not HAS_CONTROL_EXT or _control_ext is None:
            if os.environ.get("SLUICE_EXPECT_CONTROL_EXT") == "1":
                self.fail("SLUICE_EXPECT_CONTROL_EXT=1 but _control_ext not built")
            self.skipTest("sluice._control_ext not built")

        # 1. PidPolicy
        pid = _control_ext.PidPolicy(
            initial_limit=16, min_limit=2, max_limit=64, target_latency_us=5000.0
        )
        self.assertEqual(pid.limit(), 16)
        low_lim = pid.on_sample(25_000_000, 16, dropped=True)
        self.assertLessEqual(low_lim, 16)
        pid.reset(20)
        self.assertEqual(pid.limit(), 20)

        # 2. CommitterIngressController
        cing = _control_ext.CommitterIngressController(
            fast_reserve_min=1024,
            fast_reserve_max=8192,
            stall_threshold_ns=50_000_000,
            window_high_water_permille=750,
            min_slow_scale_permille=200,
        )
        d0 = cing.evaluate_raw(0, 64, 1, now_ns=1_000_000_000)
        self.assertFalse(d0["hol_stalled"])
        self.assertEqual(d0["slow_budget_scale_permille"], 1000)
        d1 = cing.evaluate_raw(56, 64, 1, now_ns=1_000_000_000)
        self.assertFalse(d1["hol_stalled"])
        d2 = cing.evaluate_raw(56, 64, 1, now_ns=1_100_000_000)
        self.assertTrue(d2["hol_stalled"])
        self.assertLess(d2["slow_budget_scale_permille"], 1000)
        self.assertGreater(d2["recommended_fast_reserve_bytes"], 1024)
        cing.reset()

        # 3. PriorityLoadShedder (4-tuple CodelDecision)
        pshed = _control_ext.PriorityLoadShedder(
            num_levels=4, target_ns=4_000_000, interval_ns=40_000_000
        )
        act0, drop0, cnt0, _min0 = pshed.on_dequeue(0, 1_000_000, now_ns=1_000_000_000)
        self.assertEqual(act0, "accept")
        self.assertFalse(drop0)
        self.assertEqual(cnt0, 0)
        # Level 3 has target = 1ms, interval = 10ms -> sheds sooner than level 0
        pshed.on_dequeue(3, 2_000_000, now_ns=1_000_000_000)
        act3, drop3, cnt3, _min3 = pshed.on_dequeue(3, 2_000_000, now_ns=1_020_000_000)
        self.assertEqual(act3, "shed")
        self.assertTrue(drop3)
        self.assertGreaterEqual(cnt3, 1)
        st = pshed.stats()
        self.assertEqual(st["total_shed"], 1)
        self.assertEqual(len(st["shed_by_level"]), 4)
        pshed.reset()

        # 4. TenantConcurrencyQuota
        tcq = _control_ext.TenantConcurrencyQuota(total_max_inflight=4, total_max_bytes=1024)
        self.assertEqual(tcq.max_tenants, 64)
        tcq.configure_tenant(0, max_inflight=2, max_bytes=512)
        self.assertTrue(tcq.try_acquire(0, 256))
        self.assertTrue(tcq.try_acquire(0, 256))
        self.assertFalse(tcq.try_acquire(0, 1))
        self.assertEqual(tcq.total_inflight(), 2)
        self.assertEqual(tcq.total_bytes(), 512)
        ts = tcq.tenant_stats(0)
        self.assertEqual(ts["current_inflight"], 2)
        self.assertEqual(ts["rejected_requests"], 1)
        tcq.release(0, 256)
        tcq.release(0, 256)
        self.assertEqual(tcq.total_inflight(), 0)
        tcq.reset()

        # 5. WeightedFairQuota.try_acquire_ex
        wfq = _control_ext.WeightedFairQuota(
            total_units_per_sec=100, shared_burst_units=10, work_conserving=False
        )
        wfq.configure_tenant(0, weight=1, guaranteed_units_per_sec=100, max_burst_units=10)
        ok, retry_ns = wfq.try_acquire_ex(0, cost=10, now_ns=1_000_000_000)
        self.assertTrue(ok)
        self.assertEqual(retry_ns, 0)
        ok2, retry_ns2 = wfq.try_acquire_ex(0, cost=5, now_ns=1_000_000_000)
        self.assertFalse(ok2)
        self.assertGreater(retry_ns2, 0)

    def test_v130_live_trace_analyzer(self) -> None:
        if not HAS_TELEMETRY_EXT or _telemetry_ext is None:
            if os.environ.get("SLUICE_EXPECT_TELEMETRY_EXT") == "1":
                self.fail("SLUICE_EXPECT_TELEMETRY_EXT=1 but _telemetry_ext not built")
            self.skipTest("sluice._telemetry_ext not built")

        analyzer = _telemetry_ext.LiveTraceAnalyzer(
            hol_stall_threshold_ns=10_000_000,
            cancel_storm_threshold=8,
            wait_p99_threshold_ns=50_000_000,
        )
        with Engine(
            compute_threads=1,
            trace_ring_capacity=64,
            trace_init_mask=int(TraceMask.ALL),
        ) as eng:
            with ByteGate(eng, total_bytes=1024) as gate:
                ls = gate.try_acquire(128)
                assert ls is not None
                ls.release()
            raw, _, _ = eng.drain_trace(max_events=64, raw=True)
            self.assertGreater(len(raw), 0)
            ingested = analyzer.ingest_raw(raw)
            self.assertEqual(ingested, len(raw) // 64)
            snap = analyzer.snapshot()
            self.assertEqual(snap["events_processed"], ingested)
            self.assertIn("committer_hol", snap)
            self.assertIn("wait_reason_p99_us", snap)
            self.assertIn("cancel_storm_top", snap)
            analyzer.reset()
            self.assertEqual(analyzer.snapshot()["events_processed"], 0)

        with self.assertRaises(ValueError):
            analyzer.ingest_raw(b"bad-len")


if __name__ == "__main__":
    unittest.main()
