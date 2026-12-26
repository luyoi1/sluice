"""Unit tests for v1.7.0 W2-PY-PARITY (Python 4-extension parity + asyncio.pyi)."""

from __future__ import annotations

import ast
from dataclasses import dataclass
import os
from pathlib import Path
import threading
import unittest
from typing import Any

from sluice import (
    ByteGate,
    Engine,
    HAS_CONTROL_EXT,
    HAS_IPC_EXT,
    HAS_TELEMETRY_EXT,
    ResourceLane,
    SluiceBusyError,
    SluiceEngineClosingError,
    _control_ext,
    _ipc_ext,
    _telemetry_ext,
)


@dataclass
class _DummyMicroPoolSnap:
    worker_count: int = 4
    parked_workers: int = 1
    active_searchers: int = 0
    tasks_executed: int = 42
    steals_succeeded: int = 7


class TestV170PyParity(unittest.TestCase):
    def _require_control(self) -> Any:
        if not HAS_CONTROL_EXT or _control_ext is None:
            if os.environ.get("SLUICE_EXPECT_CONTROL_EXT") == "1":
                self.fail("SLUICE_EXPECT_CONTROL_EXT=1 but _control_ext not built")
            self.skipTest("sluice._control_ext not built")
        return _control_ext

    def _require_ipc(self) -> Any:
        if not HAS_IPC_EXT or _ipc_ext is None:
            if os.environ.get("SLUICE_EXPECT_IPC_EXT") == "1":
                self.fail("SLUICE_EXPECT_IPC_EXT=1 but _ipc_ext not built")
            self.skipTest("sluice._ipc_ext not built")
        return _ipc_ext

    def _require_telemetry(self) -> Any:
        if not HAS_TELEMETRY_EXT or _telemetry_ext is None:
            if os.environ.get("SLUICE_EXPECT_TELEMETRY_EXT") == "1":
                self.fail("SLUICE_EXPECT_TELEMETRY_EXT=1 but _telemetry_ext not built")
            self.skipTest("sluice._telemetry_ext not built")
        return _telemetry_ext

    # ------------------------------------------------------------------
    # 1. _control_ext: CircuitBreaker slow-call, HedgeController, Adaptive*
    # ------------------------------------------------------------------
    def test_circuit_breaker_slow_call_tripping(self) -> None:
        ctrl = self._require_control()

        # Invalid slow-call config (rate > 0 without duration_ns > 0) must raise ValueError.
        with self.assertRaises(ValueError):
            ctrl.CircuitBreaker(slow_call_duration_ns=0, slow_call_rate_permille=500)

        cb = ctrl.CircuitBreaker(
            failure_threshold=4,
            open_duration_ms=5000,
            half_open_max_probes=2,
            bucket_duration_ms=100,
            bucket_count=10,
            failure_rate_permille=500,
            half_open_success_threshold=1,
            slow_call_duration_ns=10_000_000,  # 10 ms
            slow_call_rate_permille=500,  # 50%
        )
        t0 = 1_000_000_000
        # 2 fast successes + 2 slow successes = 50% slow >= 500 permille -> trips Open.
        for i in range(2):
            p = cb.try_acquire(now_ns=t0 + i * 1_000)
            self.assertIsNotNone(p)
            p.record_success_with_duration(1_000_000, now_ns=t0 + i * 1_000)
        self.assertEqual(cb.state(), "closed")

        for i in range(2):
            p = cb.try_acquire(now_ns=t0 + 10_000 + i * 1_000)
            self.assertIsNotNone(p)
            p.record_success_with_duration(20_000_000, now_ns=t0 + 10_000 + i * 1_000)

        self.assertEqual(cb.state(), "open")
        st = cb.stats()
        self.assertGreaterEqual(st["slow_calls_recorded"], 2)
        self.assertGreaterEqual(st["slow_call_trips"], 1)
        self.assertIn("current_warmup_cap", st)

        # Also exercise record_failure_with_duration after reset.
        cb.reset()
        self.assertEqual(cb.state(), "closed")
        p = cb.try_acquire(now_ns=t0 + 100_000)
        self.assertIsNotNone(p)
        p.record_failure_with_duration(15_000_000, now_ns=t0 + 100_000)
        self.assertGreaterEqual(cb.stats()["slow_calls_recorded"], 1)

    def test_hedge_controller(self) -> None:
        ctrl = self._require_control()

        with self.assertRaises(ValueError):
            ctrl.HedgeController(max_hedges_per_req=0)
        with self.assertRaises(ValueError):
            ctrl.HedgeController(max_hedge_ratio=0.0)
        with self.assertRaises(ValueError):
            ctrl.HedgeController(window_ns=0)

        hc = ctrl.HedgeController(
            hedge_delay_ns=5_000_000,
            max_hedges_per_req=2,
            max_hedge_ratio=0.10,
            min_hedges_per_window=1,
            window_ns=1_000_000_000,
        )
        self.assertEqual(hc.hedge_delay_ns, 5_000_000)
        self.assertEqual(hc.max_hedges_per_req, 2)

        t0 = 1_000_000_000
        # 10 primary requests at 10% ratio deposits 1 full hedge token.
        for i in range(10):
            hc.record_primary(now_ns=t0 + i)
        self.assertTrue(hc.try_allow_hedge(now_ns=t0 + 100))
        # Second hedge uses GCRA floor (min_hedges_per_window=1).
        self.assertTrue(hc.try_acquire_hedge(now_ns=t0 + 200))
        # Third immediate hedge should be rejected (budget + floor exhausted).
        self.assertFalse(hc.try_allow_hedge(now_ns=t0 + 300))

        st = hc.stats()
        self.assertEqual(st["primary_recorded"], 10)
        self.assertEqual(st["hedges_allowed_budget"], 1)
        self.assertEqual(st["hedges_allowed_floor"], 1)
        self.assertEqual(st["hedges_rejected"], 1)
        self.assertEqual(st["hedge_delay_ns"], 5_000_000)
        self.assertEqual(st["max_hedges_per_req"], 2)

        hc.reset()
        self.assertEqual(hc.stats()["primary_recorded"], 0)

    def test_adaptive_lane_and_gate_controllers(self) -> None:
        ctrl = self._require_control()

        with Engine(compute_threads=2, enable_latency_hist=True) as eng:
            # Invalid bounds (max_limit > capacity_k or min_limit > max_limit) must raise ValueError.
            with ResourceLane(eng, capacity_k=8, enable_latency_hist=True) as lane_small:
                with self.assertRaises(ValueError):
                    ctrl.AdaptiveLaneController(lane_small, min_limit=1, max_limit=16)
                with self.assertRaises(ValueError):
                    ctrl.AdaptiveLaneController(lane_small, min_limit=6, max_limit=4)

            with ResourceLane(eng, capacity_k=16, fast_reserve_k=2, enable_latency_hist=True) as lane:
                # Start below max so step() can adjust.
                lane.set_limit(8, 2)
                lc = ctrl.AdaptiveLaneController(
                    lane,
                    min_limit=2,
                    max_limit=16,
                    fast_reserve_num=1,
                    fast_reserve_den=4,
                    min_interval_ns=1_000_000,
                    signal="p99_us",
                    policy="aimd",
                    target_latency_us=5000.0,
                    min_utilization=0.0,
                    min_samples=1,
                    step_up=2,
                )
                # Exercise permits to populate latency histogram.
                for _ in range(4):
                    p = lane.try_acquire_permit()
                    self.assertIsNotNone(p)
                    p.release()

                step1 = lc.step(now_ns=10_000_000)
                self.assertFalse(step1["throttled"])
                self.assertGreaterEqual(step1["new_limit"], 2)
                self.assertLessEqual(step1["new_limit"], 16)

                # Immediate step within min_interval_ns must be throttled.
                step2 = lc.step(now_ns=10_100_000)
                self.assertTrue(step2["throttled"])
                self.assertFalse(step2["applied"])

                st = lc.stats()
                self.assertEqual(st["total_steps"], 1)
                self.assertEqual(st["total_throttled"], 1)
                self.assertEqual(st["min_limit"], 2)
                self.assertEqual(st["max_limit"], 16)

                lc.reset()
                self.assertEqual(lc.stats()["total_steps"], 0)

            with ByteGate(eng, total_bytes=65536, fast_reserve_bytes=8192, enable_latency_hist=True) as gate:
                gc = ctrl.AdaptiveGateController(
                    gate,
                    min_budget_bytes=16384,
                    max_budget_bytes=131072,
                    fast_reserve_num=1,
                    fast_reserve_den=4,
                    unit_quantum_bytes=4096,
                    min_interval_ns=1_000_000,
                    signal="p95_us",
                    include_wait_latency=True,
                    engine=eng,
                    use_engine_exec_latency=True,
                    policy="pid",
                    target_latency_us=5000.0,
                )
                for _ in range(4):
                    ls = gate.try_acquire(1024)
                    self.assertIsNotNone(ls)
                    ls.release()

                gstep1 = gc.step(now_ns=20_000_000)
                self.assertFalse(gstep1["throttled"])
                self.assertGreaterEqual(gstep1["new_budget_bytes"], 16384)
                self.assertLessEqual(gstep1["new_budget_bytes"], 131072)

                gstep2 = gc.step(now_ns=20_100_000)
                self.assertTrue(gstep2["throttled"])
                self.assertFalse(gstep2["applied"])

                gst = gc.stats()
                self.assertEqual(gst["total_steps"], 1)
                self.assertEqual(gst["total_throttled"], 1)
                gc.reset()
                self.assertEqual(gc.stats()["total_steps"], 0)

    # ------------------------------------------------------------------
    # 2. _ipc_ext: ShmBroadcastHub (0-IPC-ABI)
    # ------------------------------------------------------------------
    def test_shm_broadcast_hub_raw_and_slow_isolation(self) -> None:
        ipc = self._require_ipc()

        with self.assertRaises(ValueError):
            ipc.ShmBroadcastHub(0)
        with self.assertRaises(ValueError):
            ipc.ShmBroadcastHub(65)

        cap = 256
        req = ipc.required_bytes(cap)
        regions = [ipc.ShmRegion.create_anonymous(req) for _ in range(3)]
        rings = [ipc.ShmRing.init(r, cap) for r in regions]
        try:
            with ipc.ShmBroadcastHub(3) as hub:
                self.assertEqual(hub.subscriber_count, 3)
                self.assertEqual(hub.active_mask, 0)
                self.assertEqual(hub.dead_mask, 0)

                # Broadcast with 0 live subscribers must raise SluiceEngineClosingError.
                with self.assertRaises(SluiceEngineClosingError):
                    hub.broadcast(b"hello")

                for i, ring in enumerate(rings):
                    hub.attach_subscriber(i, ring)
                self.assertEqual(hub.active_mask, 0b111)
                self.assertIs(hub.subscriber(1), rings[1])

                # Attaching the same ShmRing to a different slot must raise ValueError (BLOCK-2).
                with self.assertRaises(ValueError):
                    hub.attach_subscriber(1, rings[0])
                self.assertIs(hub.subscriber(1), rings[1])
                self.assertEqual(hub.active_mask, 0b111)

                # Re-attaching the same ShmRing to the same slot remains valid.
                hub.attach_subscriber(0, rings[0])
                self.assertIs(hub.subscriber(0), rings[0])

                # Normal fan-out to all 3 subscribers (bit 0 is reserved kFrameFlagSkipWrap).
                res = hub.broadcast(b"msg-1", user_flags=6)
                self.assertEqual(res["delivered_count"], 3)
                self.assertEqual(res["dropped_busy_count"], 0)
                self.assertEqual(res["delivered_mask"], 0b111)

                for ring in rings:
                    fv = ring.try_peek()
                    self.assertIsNotNone(fv)
                    with fv:
                        self.assertEqual(bytes(memoryview(fv)), b"msg-1")
                        self.assertEqual(fv.user_flags, 6)
                        fv.consume()

                # Fill subscriber 1 completely so it becomes slow/busy.
                while True:
                    rsv = rings[1].try_reserve(64)
                    if rsv is None:
                        break
                    rsv.commit()

                # skip_busy isolates slow subscriber 1 and delivers to 0 & 2.
                res_skip = hub.broadcast(b"x" * 64, policy="skip_busy")
                self.assertEqual(res_skip["delivered_count"], 2)
                self.assertEqual(res_skip["dropped_busy_count"], 1)
                self.assertEqual(res_skip["delivered_mask"], 0b101)
                self.assertEqual(res_skip["dropped_busy_mask"], 0b010)

                # Drain 0 & 2.
                for idx in (0, 2):
                    fv = rings[idx].try_peek()
                    self.assertIsNotNone(fv)
                    fv.consume()

                # all_or_nothing aborts with 0 partial deliveries when subscriber 1 is full.
                with self.assertRaises(SluiceBusyError):
                    hub.broadcast(b"y" * 64, policy="all_or_nothing")
                self.assertIsNone(rings[0].try_peek())
                self.assertIsNone(rings[2].try_peek())

                # Mark subscriber 1 dead and verify it is excluded.
                hub.mark_subscriber_dead(1)
                self.assertEqual(hub.dead_mask, 0b010)
                res_after_dead = hub.broadcast(b"alive-only", policy="all_or_nothing")
                self.assertEqual(res_after_dead["delivered_count"], 2)
                self.assertEqual(res_after_dead["delivered_mask"], 0b101)

                # Recover subscriber 1 and detach subscriber 2.
                hub.recover_subscriber(1)
                self.assertEqual(hub.dead_mask, 0)
                hub.detach_subscriber(2)
                self.assertEqual(hub.active_mask, 0b011)
                self.assertIsNone(hub.subscriber(2))
        finally:
            for ring in rings:
                ring.close()
            for reg in regions:
                reg.close()

    def test_shm_broadcast_hub_slab_refcount_conservation(self) -> None:
        ipc = self._require_ipc()

        cap = 256
        ring_req = ipc.required_bytes(cap)
        slab_req = ipc.slab_required_bytes(128, 4)
        reg_slab = ipc.ShmRegion.create_anonymous(slab_req)
        regs = [ipc.ShmRegion.create_anonymous(ring_req) for _ in range(2)]
        pool = ipc.ShmSlabPool.init(reg_slab, slot_bytes=128, slot_count=4, pool_id=42)
        rings = [ipc.ShmRing.init(r, cap) for r in regs]
        try:
            with ipc.ShmBroadcastHub(2) as hub:
                hub.attach_subscriber(0, rings[0])
                hub.attach_subscriber(1, rings[1])

                buf = pool.try_alloc(16)
                self.assertIsNotNone(buf)
                with memoryview(buf) as mv:
                    mv[:16] = b"0123456789abcdef"

                res = hub.broadcast(buf, policy="all_or_nothing")
                self.assertEqual(res["delivered_count"], 2)
                self.assertEqual(res["delivered_mask"], 0b11)
                # Publisher releases its initial ref; slot stays alive for both subscribers.
                buf.release()
                self.assertEqual(pool.stats()["active_slots"], 1)

                # Each subscriber resolves its descriptor and releases its reference.
                for ring in rings:
                    fv = ring.try_peek()
                    self.assertIsNotNone(fv)
                    with fv:
                        desc = bytes(memoryview(fv))
                        fv.consume()
                    sbuf = pool.resolve_desc(desc, readonly=True, take_ownership=True)
                    with memoryview(sbuf) as smv:
                        self.assertEqual(bytes(smv[:16]), b"0123456789abcdef")
                    sbuf.release()

                # Strict refcount conservation: 0 leaked slots.
                self.assertEqual(pool.stats()["active_slots"], 0)
        finally:
            for ring in rings:
                ring.close()
            pool.close()
            for reg in regs:
                reg.close()
            reg_slab.close()

    def test_shm_broadcast_hub_concurrent_slab_broadcast_vs_release(self) -> None:
        ipc = self._require_ipc()

        cap = 512
        ring_req = ipc.required_bytes(cap)
        slab_req = ipc.slab_required_bytes(128, 8)
        reg_slab = ipc.ShmRegion.create_anonymous(slab_req)
        regs = [ipc.ShmRegion.create_anonymous(ring_req) for _ in range(2)]
        pool = ipc.ShmSlabPool.init(reg_slab, slot_bytes=128, slot_count=8, pool_id=77)
        rings = [ipc.ShmRing.init(r, cap) for r in regs]
        try:
            with ipc.ShmBroadcastHub(2) as hub:
                hub.attach_subscriber(0, rings[0])
                hub.attach_subscriber(1, rings[1])

                for _ in range(64):
                    buf = pool.try_alloc(16)
                    self.assertIsNotNone(buf)
                    barrier = threading.Barrier(2)
                    errors: list[BaseException] = []

                    def _do_broadcast() -> None:
                        try:
                            barrier.wait()
                            try:
                                hub.broadcast(buf, policy="skip_busy")
                            except ValueError:
                                # Concurrent release won the race before export pin.
                                pass
                        except BaseException as exc:
                            errors.append(exc)

                    def _do_release() -> None:
                        try:
                            barrier.wait()
                            try:
                                buf.release()
                            except BufferError:
                                # Concurrent broadcast held the export pin; release after join.
                                pass
                        except BaseException as exc:
                            errors.append(exc)

                    t1 = threading.Thread(target=_do_broadcast)
                    t2 = threading.Thread(target=_do_release)
                    t1.start()
                    t2.start()
                    t1.join()
                    t2.join()
                    self.assertEqual(errors, [])

                    if buf.active:
                        buf.release()

                    for ring in rings:
                        while True:
                            fv = ring.try_peek()
                            if fv is None:
                                break
                            with fv:
                                desc = bytes(memoryview(fv))
                                fv.consume()
                            sbuf = pool.resolve_desc(desc, readonly=True, take_ownership=True)
                            sbuf.release()

                    self.assertEqual(pool.stats()["active_slots"], 0)
        finally:
            for ring in rings:
                ring.close()
            pool.close()
            for reg in regs:
                reg.close()
            reg_slab.close()

    # ------------------------------------------------------------------
    # 3. _telemetry_ext: 16/16 module snapshots across Prom / OTLP / Pftrace
    # ------------------------------------------------------------------
    def test_telemetry_all_16_module_snapshots(self) -> None:
        tel = self._require_telemetry()

        self.assertEqual(len(tel.MODULE_SNAPSHOT_KINDS), 16)

        snapshots: dict[str, Any] = {
            "micro_pool": _DummyMicroPoolSnap(),
            "sharded_byte_cache": {
                "shard_count": 8,
                "total_backing_bytes": 65536,
                "total_cached_idle": 4096,
                "fast_hits": 123,
            },
            "net_loop": {
                "slot_capacity": 1024,
                "active_fds": 12,
                "active_ops": 5,
                "bytes_read": 4096,
                "bytes_written": 8192,
                "read_throttles": 2,
            },
            "circuit_breaker": {
                "state": "half_open",
                "half_open_inflight": 1,
                "transitions_to_open": 3,
                "rejected_open": 9,
            },
            "retry_budget": {
                "tokens": 500,
                "deposits": 1000,
                "retries_allowed_budget": 10,
                "retries_rejected": 2,
            },
            "gcra_rate_limiter": {
                "rate_units": 1000,
                "burst_units": 50,
                "remaining_burst_units": 25,
                "debt_ns": 1000,
            },
            "adaptive_controller": {
                "current_limit": 32,
                "min_limit": 4,
                "max_limit": 64,
                "fast_reserve": 8,
                "observed_latency_us": 420.5,
                "total_applied": 7,
            },
            "codel_shedder": {
                "dropping": True,
                "drop_count": 3,
                "min_sojourn_ns": 2_000_000,
                "total_dequeued": 100,
                "total_accepted": 90,
                "total_shed": 10,
                "total_prefer_lifo": 4,
                "drop_state_entries": 2,
            },
            "hedge_controller": {
                "primary_recorded": 200,
                "hedges_allowed_budget": 5,
                "hedges_allowed_floor": 1,
                "hedges_rejected": 2,
                "current_tokens": 300,
                "active_window_hedges": 6,
            },
            "ipc_ring": {
                "data_capacity": 4096,
                "used_bytes": 128,
                "frames_committed": 15,
                "frames_consumed": 14,
                "epoch": 2,
            },
            "weighted_fair_quota": {
                "total_units_per_sec": 1000,
                "shared_burst_units": 200,
                "registered_tenants": 4,
                "total_acquired_units": 800,
                "total_borrowed_units": 50,
                "total_rejected_requests": 3,
            },
            "tenant_concurrency_quota": {
                "registered": True,
                "max_inflight": 16,
                "max_bytes": 65536,
                "current_inflight": 5,
                "current_bytes": 8192,
                "rejected_requests": 1,
            },
            "priority_load_shedder": {
                "total_dequeued": 50,
                "total_accepted": 45,
                "total_shed": 5,
                "total_prefer_lifo": 2,
                "shed_by_level": [0, 1, 2, 2],
            },
            "committer_ingress": {
                "slow_budget_scale_permille": 750,
                "recommended_fast_reserve_bytes": 4096,
                "hol_stalled": True,
                "stall_ns": 55_000_000,
                "window_occupancy_permille": 820,
            },
            "shm_slab_pool": {
                "pool_id": 1,
                "slot_bytes": 4096,
                "slot_count": 32,
                "active_slots": 6,
                "epoch": 1,
                "alloc_count": 20,
                "release_count": 14,
                "reclaim_count": 0,
            },
            "task_group": {
                "group_id": 7,
                "active_tasks": 3,
                "completed_tasks": 12,
                "cancelled_tasks": 1,
                "cancelled": False,
                "has_error": False,
            },
        }

        with Engine(compute_threads=1) as eng:
            kw = {
                "micro_pools": [("mp0", snapshots["micro_pool"])],
                "byte_caches": [("bc0", snapshots["sharded_byte_cache"])],
                "net_loops": [("nl0", snapshots["net_loop"])],
                "circuit_breakers": [("cb0", snapshots["circuit_breaker"])],
                "retry_budgets": [("rb0", snapshots["retry_budget"])],
                "gcra_limiters": [("gcra0", snapshots["gcra_rate_limiter"])],
                "adaptive_controllers": [("ac0", snapshots["adaptive_controller"])],
                "codel_shedders": [("cd0", snapshots["codel_shedder"])],
                "hedge_controllers": [("hc0", snapshots["hedge_controller"])],
                "ipc_rings": [("ir0", snapshots["ipc_ring"])],
                "fair_quotas": [("wfq0", snapshots["weighted_fair_quota"])],
                "tenant_quotas": [("tq0", snapshots["tenant_concurrency_quota"])],
                "priority_shedders": [("ps0", snapshots["priority_load_shedder"])],
                "committer_ingresses": [("ci0", snapshots["committer_ingress"])],
                "shm_slab_pools": [("sp0", snapshots["shm_slab_pool"])],
                "task_groups": [("tg0", snapshots["task_group"])],
            }

            prom = tel.render_prometheus(eng, **kw)
            expected_prom_markers = [
                "sluice_micro_pool_tasks_executed_total",
                "sluice_byte_cache_fast_hits_total",
                "sluice_net_loop_bytes_read_total",
                "sluice_control_circuit_breaker_state",
                "sluice_control_retry_budget_tokens",
                "sluice_control_gcra_remaining_burst_units",
                "sluice_control_adaptive_current_limit",
                "sluice_control_codel_shed_total",
                "sluice_control_hedge_allowed_total",
                "sluice_ipc_ring_used_bytes",
                "sluice_fair_quota_acquired_units_total",
                "sluice_tenant_quota_current_inflight",
                "sluice_priority_shedder_shed_total",
                "sluice_committer_ingress_hol_stalled",
                "sluice_shm_slab_active_slots",
                "sluice_task_group_completed_tasks_total",
            ]
            for marker in expected_prom_markers:
                self.assertIn(marker, prom, f"missing Prometheus metric family {marker}")

            otlp_base = tel.encode_otlp_metrics(eng)
            otlp_full = tel.encode_otlp_metrics(eng, **kw)
            self.assertGreater(len(otlp_full), len(otlp_base) + 500)

        # PftraceStreamWriter 16/16 via generic record_module_snapshot + typed methods.
        writer = tel.PftraceStreamWriter(process_name="v170-py-parity")
        ts = 1_000_000_000
        for idx, kind in enumerate(tel.MODULE_SNAPSHOT_KINDS, start=1):
            ok = writer.record_module_snapshot(kind, ts + idx * 1000, idx, snapshots[kind])
            self.assertTrue(ok)
        pf_bytes = writer.finish()
        self.assertGreater(len(pf_bytes), 512)
        for label in (
            b"MicroPool#1",
            b"ShardedByteCache#2",
            b"NetLoop#3",
            b"CircuitBreaker#4",
            b"RetryBudget#5",
            b"GcraRateLimiter#6",
            b"AdaptiveController#7",
            b"CodelShedder#8",
            b"HedgeController#9",
            b"IpcShmRing#10",
            b"WeightedFairQuota#11",
            b"TenantConcurrencyQuota#12",
            b"PriorityLoadShedder#13",
            b"CommitterIngress#14",
            b"ShmSlabPool#15",
            b"TaskGroupSnapshot#16",
        ):
            self.assertIn(label, pf_bytes, f"missing pftrace track descriptor {label!r}")

        # Unknown kind raises ValueError.
        with self.assertRaises(ValueError):
            writer.record_module_snapshot("nonexistent_kind", ts, 1, {})  # type: ignore[arg-type]

        # Bounded max_bytes stops accepting once full.
        bounded = tel.PftraceStreamWriter(max_bytes=128)
        self.assertTrue(bounded.record_micro_pool_stats(ts, 1, snapshots["micro_pool"]))
        self.assertFalse(bounded.record_task_group_stats(ts + 1000, 2, snapshots["task_group"]))
        self.assertGreater(len(bounded.finish()), 0)

    # ------------------------------------------------------------------
    # 4. asyncio.pyi stub presence & syntax
    # ------------------------------------------------------------------
    def test_asyncio_pyi_stub_valid(self) -> None:
        pkg_dir = Path(__file__).resolve().parent.parent / "sluice"
        stub = pkg_dir / "asyncio.pyi"
        self.assertTrue(stub.is_file(), f"missing typing stub: {stub}")
        tree = ast.parse(stub.read_text(encoding="utf-8"), filename=str(stub))
        class_names = {
            node.name for node in tree.body if isinstance(node, ast.ClassDef)
        }
        self.assertIn("AsyncCompletionQueue", class_names)


if __name__ == "__main__":
    unittest.main()
