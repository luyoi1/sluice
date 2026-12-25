"""Unit tests for SLUICE_1.10 Python C-API bindings (release_batch, release_permit_batch, trace_overwrite_oldest)."""

from __future__ import annotations

import threading
import unittest

import sluice
from sluice import (
    ByteGate,
    Engine,
    ResourceLane,
    SluiceError,
    TraceDrainFlag,
    TraceMask,
)


class TestV130Sluice110(unittest.TestCase):
    def test_abi_version_1_10(self) -> None:
        self.assertGreaterEqual(sluice.abi_version(), 0x00010A00)

    def test_gate_release_batch_stack_heap_and_errors(self) -> None:
        with Engine(compute_threads=2) as eng:
            with ByteGate(eng, total_bytes=1024 * 1024, prealloc_lease_slots=128) as gate:
                with ByteGate(eng, total_bytes=4096) as other_gate:
                    # Empty batch
                    self.assertEqual(gate.release_batch([]), 0)

                    # Stack fast path (<= 64)
                    leases = [gate.try_acquire(64) for _ in range(32)]
                    active_leases = [ls for ls in leases if ls is not None]
                    self.assertEqual(len(active_leases), 32)
                    self.assertEqual(gate.release_batch(active_leases), 32)
                    self.assertTrue(all(not ls.active for ls in active_leases))
                    # Idempotent re-release of already released leases
                    self.assertEqual(gate.release_batch(active_leases), 0)
                    self.assertEqual(gate.stats()["used_bytes"], 0)

                    # Heap path (> 64)
                    big = [gate.try_acquire(64) for _ in range(96)]
                    big_active = [ls for ls in big if ls is not None]
                    self.assertEqual(len(big_active), 96)
                    self.assertEqual(gate.release_batch(big_active), 96)
                    self.assertEqual(gate.stats()["used_bytes"], 0)

                    # TypeError / cross-gate ValueError must not mutate any valid lease
                    l1 = gate.try_acquire(128)
                    l_other = other_gate.try_acquire(128)
                    assert l1 is not None and l_other is not None
                    with self.assertRaises(TypeError):
                        gate.release_batch([l1, "not-a-lease"])  # type: ignore[list-item]
                    self.assertTrue(l1.active)
                    with self.assertRaises(ValueError):
                        gate.release_batch([l1, l_other])
                    self.assertTrue(l1.active)
                    self.assertTrue(l_other.active)
                    self.assertEqual(gate.release_batch([l1]), 1)
                    self.assertEqual(other_gate.release_batch([l_other]), 1)

                    # Partial error (SLC_ERR_INVALID_ARG): prefix committed, bad dropped, suffix restored
                    la = gate.try_acquire(128)
                    lb = gate.try_acquire(128)
                    assert la is not None and lb is not None
                    bad_lease = gate._wrap_lease(0xDEADBEEF)
                    with self.assertRaises(SluiceError):
                        gate.release_batch([la, bad_lease, lb])
                    self.assertFalse(la.active)
                    self.assertFalse(bad_lease.active)
                    self.assertTrue(lb.active)
                    self.assertEqual(gate.stats()["used_bytes"], 128)
                    self.assertEqual(gate.release_batch([lb]), 1)
                    self.assertEqual(gate.stats()["used_bytes"], 0)

    def test_lane_release_permit_batch_stack_heap_and_errors(self) -> None:
        with Engine(compute_threads=2) as eng:
            with ResourceLane(eng, 128) as lane:
                with ResourceLane(eng, 4) as other_lane:
                    self.assertEqual(lane.release_permit_batch([]), 0)

                    # Stack path (<= 64)
                    permits = [lane.try_acquire_permit() for _ in range(16)]
                    active_p = [p for p in permits if p is not None]
                    self.assertEqual(len(active_p), 16)
                    self.assertEqual(lane.release_permit_batch(active_p), 16)
                    self.assertTrue(all(not p.active for p in active_p))
                    self.assertEqual(lane.release_permit_batch(active_p), 0)
                    self.assertEqual(lane.stats()["active_permits"], 0)

                    # Heap path (> 64)
                    big = [lane.try_acquire_permit() for _ in range(80)]
                    big_p = [p for p in big if p is not None]
                    self.assertEqual(len(big_p), 80)
                    self.assertEqual(lane.release_permit_batch(big_p), 80)
                    self.assertEqual(lane.stats()["active_permits"], 0)

                    # Cross-lane rejection leaves permits intact
                    p1 = lane.try_acquire_permit()
                    p_other = other_lane.try_acquire_permit()
                    assert p1 is not None and p_other is not None
                    with self.assertRaises(TypeError):
                        lane.release_permit_batch([p1, 123])  # type: ignore[list-item]
                    self.assertTrue(p1.active)
                    with self.assertRaises(ValueError):
                        lane.release_permit_batch([p1, p_other])
                    self.assertTrue(p1.active)
                    self.assertTrue(p_other.active)
                    self.assertEqual(lane.release_permit_batch([p1]), 1)
                    self.assertEqual(other_lane.release_permit_batch([p_other]), 1)

                    # Partial error (SLC_ERR_INVALID_ARG): prefix committed, bad dropped, suffix restored
                    pa = lane.try_acquire_permit()
                    pb = lane.try_acquire_permit()
                    assert pa is not None and pb is not None
                    bad_permit = lane._wrap_permit(0xDEADBEEF, 0)
                    with self.assertRaises(SluiceError):
                        lane.release_permit_batch([pa, bad_permit, pb])
                    self.assertFalse(pa.active)
                    self.assertFalse(bad_permit.active)
                    self.assertTrue(pb.active)
                    self.assertEqual(lane.stats()["active_permits"], 1)
                    self.assertEqual(lane.release_permit_batch([pb]), 1)
                    self.assertEqual(lane.stats()["active_permits"], 0)

    def test_trace_overwrite_oldest_flight_recorder(self) -> None:
        # trace_overwrite_oldest=True with trace_ring_capacity=0 must fail with SluiceError
        with self.assertRaises(SluiceError):
            Engine(compute_threads=1, trace_ring_capacity=0, trace_overwrite_oldest=True)

        with Engine(
            compute_threads=2,
            trace_ring_capacity=64,
            trace_init_mask=int(TraceMask.ALL),
            trace_overwrite_oldest=True,
        ) as eng:
            with ByteGate(eng, total_bytes=65536) as gate:
                for _ in range(160):
                    ls = gate.try_acquire(64)
                    assert ls is not None
                    ls.release()
            events, dropped, flags = eng.drain_trace(max_events=128)
            self.assertGreater(len(events), 0)
            self.assertGreater(dropped, 0)
            self.assertTrue(bool(flags & int(TraceDrainFlag.OVERWRITTEN)))
            seqs = [ev["event_seq"] for ev in events]
            self.assertEqual(seqs, sorted(seqs))

    def test_mt_batch_release_stress(self) -> None:
        with Engine(compute_threads=2) as eng:
            with ByteGate(eng, total_bytes=1024 * 1024) as gate:
                errors: list[BaseException] = []

                def worker() -> None:
                    try:
                        for _ in range(25):
                            batch = []
                            for _ in range(16):
                                ls = gate.try_acquire(128)
                                if ls is not None:
                                    batch.append(ls)
                            if batch:
                                n = gate.release_batch(batch)
                                assert n == len(batch)
                    except BaseException as exc:
                        errors.append(exc)

                threads = [threading.Thread(target=worker) for _ in range(4)]
                for th in threads:
                    th.start()
                for th in threads:
                    th.join()
                self.assertEqual(errors, [])
                self.assertEqual(gate.stats()["used_bytes"], 0)


if __name__ == "__main__":
    unittest.main()
