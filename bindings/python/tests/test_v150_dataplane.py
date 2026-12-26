"""Regression unit tests for v1.5.0 Track V4 Python dataplane features.

Covers all 6 deliverables from SPEC_V150 §3.4:
  1. Multi-dimensional zero-copy DLPack (SlabTensorView & SlabBuffer.__dlpack__)
  2. ShmSlabPool 8-bit owner_id fault-isolation reclaim (libsluice_ipc 1.2)
  3. Pure-C11 ShmShardedChannel (round-robin, mark_shard_dead, recover_shard)
  4. _telemetry_ext HdrHistogram + otlp_wall_clock_offset_ns()
  5. sluice.anyio completeness (4 CQ methods + AnyioShmRing on asyncio & trio)
  6. PEP 803/793 PyModExport_ abi3t guards in _control_ext.cc & _telemetry_ext.cc
"""

from __future__ import annotations

import asyncio
import contextlib
import ctypes
import gc
import os
from pathlib import Path
import struct
import sys
import time
import types
import unittest
from typing import Any

import sluice
from sluice import anyio as sanyio
from sluice import ipc as sipc

_EXPECT_IPC = os.environ.get("SLUICE_EXPECT_IPC_EXT") == "1"
_EXPECT_TELEMETRY = os.environ.get("SLUICE_EXPECT_TELEMETRY_EXT") == "1"


class _DLPackVersionC(ctypes.Structure):
    _fields_ = [
        ("major", ctypes.c_uint32),
        ("minor", ctypes.c_uint32),
    ]


class _DLDeviceC(ctypes.Structure):
    _fields_ = [
        ("device_type", ctypes.c_int32),
        ("device_id", ctypes.c_int32),
    ]


class _DLDataTypeC(ctypes.Structure):
    _fields_ = [
        ("code", ctypes.c_uint8),
        ("bits", ctypes.c_uint8),
        ("lanes", ctypes.c_uint16),
    ]


class _DLTensorC(ctypes.Structure):
    _fields_ = [
        ("data", ctypes.c_void_p),
        ("device", _DLDeviceC),
        ("ndim", ctypes.c_int32),
        ("dtype", _DLDataTypeC),
        ("shape", ctypes.POINTER(ctypes.c_int64)),
        ("strides", ctypes.POINTER(ctypes.c_int64)),
        ("byte_offset", ctypes.c_uint64),
    ]


class _DLManagedTensorVersionedC(ctypes.Structure):
    _fields_ = [
        ("version", _DLPackVersionC),
        ("manager_ctx", ctypes.c_void_p),
        ("deleter", ctypes.c_void_p),
        ("flags", ctypes.c_uint64),
        ("dl_tensor", _DLTensorC),
    ]


def _capsule_ptr(cap: object, name: bytes) -> int:
    fn = ctypes.pythonapi.PyCapsule_GetPointer
    fn.argtypes = [ctypes.py_object, ctypes.c_char_p]
    fn.restype = ctypes.c_void_p
    ptr = fn(cap, name)
    assert ptr is not None and ptr != 0
    return int(ptr)


class TestV150IpcDataplane(unittest.TestCase):
    def _require_ipc_ext(self) -> None:
        if not sipc.HAS_IPC_EXT:
            if _EXPECT_IPC:
                self.fail("SLUICE_EXPECT_IPC_EXT=1 but sluice._ipc_ext is not built")
            self.skipTest("sluice._ipc_ext not built")

    def test_multidim_dlpack_tensor_view_and_direct_export(self) -> None:
        self._require_ipc_ext()
        slab_bytes = sipc.ipc_slab_required_bytes(4096, 2)
        with sipc.ShmRegion.create_anonymous(slab_bytes, "v150_dlpack_nd") as reg:
            with sipc.ShmSlabPool.init(reg, 4096, 2, pool_id=21) as pool:
                buf = pool.try_alloc(128, flags=sipc.SlabBufFlag.DLPACK_TENSOR)
                self.assertIsNotNone(buf)
                assert buf is not None

                # Obtain true underlying buffer address via ctypes.
                mv = memoryview(buf)
                raw_arr = (ctypes.c_uint8 * 128).from_buffer(mv)
                buf_addr = ctypes.addressof(raw_arr)
                struct.pack_into("<f", mv, 0, 3.25)
                del raw_arr
                mv.release()

                # 2D float32 tensor_view: 4 x 8 x 4 = 128 bytes
                tv = buf.tensor_view("float32", (4, 8))
                self.assertIsInstance(tv, sipc.SlabTensorView)
                self.assertEqual(tv.dtype, "float32")
                self.assertEqual(tv.shape, (4, 8))
                self.assertEqual(tv.strides, (8, 1))
                self.assertEqual(tv.nbytes, 128)
                self.assertFalse(tv.readonly)
                self.assertEqual(tv.__dlpack_device__(), (1, 0))

                cap = tv.__dlpack__(max_version=(1, 0))
                self.assertEqual(buf.export_count, 1)
                with self.assertRaises(BufferError):
                    buf.release()

                mt = _DLManagedTensorVersionedC.from_address(
                    _capsule_ptr(cap, b"dltensor_versioned")
                )
                self.assertEqual(mt.version.major, 1)
                self.assertEqual(mt.version.minor, 0)
                self.assertEqual(mt.dl_tensor.data, buf_addr)
                self.assertEqual(mt.dl_tensor.device.device_type, 1)
                self.assertEqual(mt.dl_tensor.device.device_id, 0)
                self.assertEqual(mt.dl_tensor.ndim, 2)
                self.assertEqual(
                    (
                        mt.dl_tensor.dtype.code,
                        mt.dl_tensor.dtype.bits,
                        mt.dl_tensor.dtype.lanes,
                    ),
                    (2, 32, 1),
                )
                self.assertEqual(
                    (mt.dl_tensor.shape[0], mt.dl_tensor.shape[1]), (4, 8)
                )
                self.assertEqual(
                    (mt.dl_tensor.strides[0], mt.dl_tensor.strides[1]), (8, 1)
                )

                del mt, cap
                gc.collect()
                self.assertEqual(buf.export_count, 0)

                # bfloat16 + custom non-contiguous strides
                bf_tv = buf.tensor_view("bfloat16", (2, 4), (16, 2))
                self.assertEqual(bf_tv.dtype, "bfloat16")
                self.assertEqual(bf_tv.shape, (2, 4))
                self.assertEqual(bf_tv.strides, (16, 2))
                self.assertEqual(bf_tv.nbytes, 16)
                bf_cap = bf_tv.__dlpack__(max_version=(1, 0))
                bf_mt = _DLManagedTensorVersionedC.from_address(
                    _capsule_ptr(bf_cap, b"dltensor_versioned")
                )
                self.assertEqual(
                    (
                        bf_mt.dl_tensor.dtype.code,
                        bf_mt.dl_tensor.dtype.bits,
                        bf_mt.dl_tensor.dtype.lanes,
                    ),
                    (4, 16, 1),
                )
                del bf_mt, bf_cap
                gc.collect()

                # Direct SlabBuffer.__dlpack__ with keyword dtype/shape/strides
                direct_cap = buf.__dlpack__(
                    max_version=(1, 0), dtype="int64", shape=(2, 8)
                )
                dmt = _DLManagedTensorVersionedC.from_address(
                    _capsule_ptr(direct_cap, b"dltensor_versioned")
                )
                self.assertEqual(dmt.dl_tensor.data, buf_addr)
                self.assertEqual(dmt.dl_tensor.ndim, 2)
                self.assertEqual(
                    (dmt.dl_tensor.dtype.code, dmt.dl_tensor.dtype.bits), (0, 64)
                )
                del dmt, direct_cap
                gc.collect()

                # Validation error cases
                with self.assertRaises(ValueError):
                    buf.tensor_view("float128")
                with self.assertRaises(ValueError):
                    buf.tensor_view("float32", (4, 9))  # 144 > 128 OOB
                with self.assertRaises(ValueError):
                    buf.tensor_view("uint8", (2, 2), (2, -1))  # negative stride
                with self.assertRaises(ValueError):
                    buf.tensor_view("uint8", (1, 1, 1, 1, 1, 1, 1, 1, 1))  # ndim > 8
                with self.assertRaises(ValueError):
                    buf.tensor_view("uint8", (4, 4), (4,))  # strides len mismatch
                with self.assertRaises(ValueError):
                    buf.tensor_view("float32", (2, 2), (100, 1))  # stride OOB

                buf.release()
                # Exporting after release must fail cleanly.
                with self.assertRaises(ValueError):
                    tv.__dlpack__()

    def test_slab_owner_id_4_worker_isolation_and_reclaim(self) -> None:
        self._require_ipc_ext()
        self.assertEqual(sipc.ipc_abi_version(), 0x00010200)
        slab_bytes = sipc.ipc_slab_required_bytes(4096, 8)
        with sipc.ShmRegion.create_anonymous(slab_bytes, "v150_owner_iso") as reg:
            with sipc.ShmSlabPool.init(reg, 4096, 8, pool_id=22) as pool:
                with self.assertRaises(ValueError):
                    pool.try_alloc_owned(64, -1)
                with self.assertRaises(ValueError):
                    pool.try_alloc_owned(64, 256)
                with self.assertRaises(ValueError):
                    pool.reclaim_owner(-1)
                with self.assertRaises(ValueError):
                    pool.reclaim_owner(256)

                by_owner: dict[int, list[Any]] = {}
                for owner_id in (1, 2, 3, 4):
                    b_a = pool.try_alloc_owned(128, owner_id)
                    b_b = pool.try_alloc_owned(128, owner_id)
                    self.assertIsNotNone(b_a)
                    self.assertIsNotNone(b_b)
                    by_owner[owner_id] = [b_a, b_b]

                self.assertEqual(pool.stats()["active_slots"], 8)
                self.assertIsNone(pool.try_alloc_owned(128, 5))

                # Reclaim only owner 2; owners 1, 3, 4 remain intact.
                reclaimed = pool.reclaim_owner(2)
                self.assertEqual(reclaimed, 2)
                self.assertEqual(pool.stats()["active_slots"], 6)

                # Surviving owners' descriptors still resolve cleanly.
                for owner_id in (1, 3, 4):
                    for handle in by_owner[owner_id]:
                        resolved = pool.resolve_desc(
                            handle.desc_bytes(), readonly=True, take_ownership=False
                        )
                        self.assertEqual(len(resolved), 128)
                        resolved.release()

                # Dead owner 2's descriptors are stale.
                for dead_handle in by_owner[2]:
                    with self.assertRaises((ValueError, sluice.SluiceError)):
                        pool.resolve_desc(dead_handle.desc_bytes())

                # Reclaim owner 2 again -> 0.
                self.assertEqual(pool.reclaim_owner(2), 0)

                # Release surviving handles; ignore stale error on owner 2 handles.
                for owner_id, handles in by_owner.items():
                    for h in handles:
                        try:
                            h.release()
                        except (ValueError, sluice.SluiceError):
                            self.assertEqual(owner_id, 2)

                self.assertEqual(pool.stats()["active_slots"], 0)

    def test_shm_sharded_channel_round_robin_and_dead_recovery(self) -> None:
        self._require_ipc_ext()
        ring_bytes = sipc.ipc_required_bytes(4096)

        with self.assertRaises(ValueError):
            sipc.ShmShardedChannel(0)
        with self.assertRaises(ValueError):
            sipc.ShmShardedChannel(65)

        regs = [
            sipc.ShmRegion.create_anonymous(ring_bytes, f"v150_shard_{i}")
            for i in range(3)
        ]
        rings = [
            sipc.ShmRing.init(
                r, data_capacity=4096, flags=int(sipc.IpcFlag.PEER_LIVENESS)
            )
            for r in regs
        ]
        try:
            with sipc.ShmShardedChannel(3) as ch:
                self.assertEqual(ch.shard_count, 3)
                self.assertEqual(ch.active_mask, 0)
                self.assertEqual(ch.dead_mask, 0)
                self.assertFalse(ch.closed)
                self.assertIsNone(ch.shard(0))

                for i, ring in enumerate(rings):
                    ch.attach_shard(i, ring)
                    self.assertIs(ch.shard(i), ring)

                self.assertEqual(ch.active_mask, 0b111)

                # Round-robin reserve across all 3 shards
                seen_tx: list[int] = []
                for k in range(3):
                    pair = ch.try_reserve_round_robin(8, user_flags=0)
                    self.assertIsNotNone(pair)
                    assert pair is not None
                    idx, res = pair
                    seen_tx.append(idx)
                    with res:
                        mv = memoryview(res)
                        mv[:] = f"msg-{k:04d}".encode("ascii")
                        mv.release()
                self.assertEqual(seen_tx, [0, 1, 2])

                # Round-robin peek across all 3 shards
                seen_rx: list[tuple[int, bytes]] = []
                for _ in range(3):
                    rx = ch.try_peek_round_robin()
                    self.assertIsNotNone(rx)
                    assert rx is not None
                    idx, fv = rx
                    with fv:
                        seen_rx.append((idx, bytes(memoryview(fv))))
                self.assertEqual(
                    seen_rx, [(0, b"msg-0000"), (1, b"msg-0001"), (2, b"msg-0002")]
                )
                self.assertIsNone(ch.try_peek_round_robin())

                # Mark shard 1 dead -> skipped by round-robin
                ch.mark_shard_dead(1, int(sipc.IpcRole.CONSUMER))
                self.assertEqual(ch.dead_mask, 0b010)
                for _ in range(4):
                    pair = ch.try_reserve_round_robin(4)
                    self.assertIsNotNone(pair)
                    assert pair is not None
                    idx, res = pair
                    self.assertNotEqual(idx, 1)
                    res.abort()

                # Recover shard 1 -> dead bit cleared & usable again
                ch.recover_shard(1)
                self.assertEqual(ch.dead_mask, 0)
                res_indices = set()
                for _ in range(3):
                    pair = ch.try_reserve_round_robin(4)
                    self.assertIsNotNone(pair)
                    assert pair is not None
                    idx, res = pair
                    res_indices.add(idx)
                    res.abort()
                self.assertEqual(res_indices, {0, 1, 2})

            self.assertTrue(ch.closed)
        finally:
            for ring in rings:
                ring.close()
            for reg in regs:
                reg.close()


class TestV150TelemetryExt(unittest.TestCase):
    def _require_telemetry_ext(self) -> Any:
        try:
            from sluice import _telemetry_ext as tel
        except ImportError:
            tel = None
        if tel is None:
            if _EXPECT_TELEMETRY:
                self.fail(
                    "SLUICE_EXPECT_TELEMETRY_EXT=1 but sluice._telemetry_ext is not built"
                )
            self.skipTest("sluice._telemetry_ext not built")
        return tel

    def test_hdr_histogram_and_otlp_wall_clock_offset(self) -> None:
        tel = self._require_telemetry_ext()

        # 1. otlp_wall_clock_offset_ns calibration sanity check
        offset_ns = tel.otlp_wall_clock_offset_ns()
        self.assertIsInstance(offset_ns, int)
        est_wall_ns = offset_ns + sluice.monotonic_now_ns()
        sys_wall_ns = time.time_ns()
        self.assertLess(abs(est_wall_ns - sys_wall_ns), 5_000_000_000)

        # 2. HdrHistogram record / record_n / merge / diff / percentiles / OTLP exponential
        h1 = tel.HdrHistogram()
        self.assertEqual(h1.num_buckets, 272)
        self.assertEqual(h1.count, 0)
        self.assertEqual(h1.mean, 0.0)

        for v in (100, 200, 300, 400, 10_000):
            h1.record(v)
        h1.record_n(500, 5)
        self.assertEqual(h1.count, 10)
        self.assertEqual(h1.sum, 100 + 200 + 300 + 400 + 10_000 + 2500)
        self.assertEqual(h1.min_value, 100)
        self.assertEqual(h1.max_value, 10_000)
        self.assertAlmostEqual(h1.mean, 1350.0, places=3)
        self.assertGreaterEqual(h1.p99, h1.p50)
        self.assertGreaterEqual(h1.p999, h1.p90)
        self.assertEqual(h1.percentile(0.5), h1.p50)
        self.assertEqual(h1.percentile(0.95), h1.p95)

        with self.assertRaises(ValueError):
            h1.percentile(-0.1)
        with self.assertRaises(ValueError):
            h1.percentile(1.1)

        # Snapshot earlier, then merge h2 into h1, then diff
        earlier = tel.HdrHistogram()
        earlier.merge(h1)
        h2 = tel.HdrHistogram()
        h2.record_n(20_000, 4)
        h1.merge(h2)
        self.assertEqual(h1.count, 14)
        self.assertEqual(h1.max_value, 20_000)

        delta = h1.diff(earlier)
        self.assertIsInstance(delta, tel.HdrHistogram)
        self.assertEqual(delta.count, 4)
        self.assertEqual(delta.sum, 80_000)

        # Self-merge must not deadlock
        h2.merge(h2)
        self.assertEqual(h2.count, 8)

        # OTLP ExponentialHistogram protobuf bytes
        pb = h1.encode_otlp_exponential(
            "sluice.request.latency",
            description="Request latency",
            unit="ns",
            start_time_unix_ns=sys_wall_ns - 1_000_000,
            time_unix_ns=sys_wall_ns,
        )
        self.assertIsInstance(pb, bytes)
        self.assertGreater(len(pb), 20)
        self.assertIn(b"sluice.request.latency", pb)

        h1.reset()
        self.assertEqual(h1.count, 0)
        self.assertEqual(h1.sum, 0)


class TestV150AnyioAndAbi3t(unittest.TestCase):
    def test_anyio_cq_four_new_methods_asyncio(self) -> None:
        async def _run() -> None:
            with sluice.Engine(compute_threads=2) as eng:
                async with sanyio.AnyioCompletionQueue() as aq:
                    self.assertEqual(aq.backend, "asyncio")

                    # 1. sleep_ms
                    t0 = sluice.monotonic_now_ns()
                    await aq.sleep_ms(eng, 15)
                    self.assertGreaterEqual(sluice.monotonic_now_ns() - t0, 5_000_000)

                    # 2. sleep_until_ns
                    deadline = sluice.monotonic_now_ns() + 15_000_000
                    await aq.sleep_until_ns(eng, deadline)
                    self.assertGreaterEqual(sluice.monotonic_now_ns(), deadline - 2_000_000)

                    # 3. wait_group_drained
                    with sluice.TaskGroup(eng) as grp:
                        grp.seal()
                        ec = await aq.wait_group_drained(grp)
                        self.assertEqual(ec, int(sluice.ErrCode.OK))

                    # 4. watch_committer_window
                    with sluice.OrderedCommitter(eng, max_reorder_window=2) as comm:
                        # Immediate ready check
                        nco, free_slots = await aq.watch_committer_window(
                            comm, min_free_slots=1
                        )
                        self.assertEqual(nco, 0)
                        self.assertEqual(free_slots, 2)

                        # Submit ordinal 1 (out of order), then watch_next_advance while
                        # another coroutine submits ordinal 0 and drains.
                        self.assertTrue(comm.try_submit(1, "b"))

                        async def _advance() -> None:
                            await asyncio.sleep(0.01)
                            self.assertTrue(comm.try_submit(0, "a"))
                            drained = comm.drain_ready()
                            self.assertEqual(len(drained), 2)

                        adv_task = asyncio.create_task(_advance())
                        nco2, free2 = await aq.watch_committer_window(
                            comm, watch_next_advance=True
                        )
                        await adv_task
                        self.assertGreaterEqual(nco2, 2)
                        self.assertEqual(free2, 2)

        asyncio.run(_run())

    def test_anyio_shm_ring_asyncio_and_trio_mock(self) -> None:
        if not sipc.HAS_IPC_EXT:
            if _EXPECT_IPC:
                self.fail("SLUICE_EXPECT_IPC_EXT=1 but sluice._ipc_ext is not built")
            self.skipTest("sluice._ipc_ext not built")

        ring_bytes = sipc.ipc_required_bytes(4096)

        async def _run_asyncio() -> None:
            with sipc.ShmRegion.create_anonymous(ring_bytes, "v150_anyio_ring") as reg:
                with sipc.ShmRing.init(reg, data_capacity=4096) as ring:
                    async with sanyio.AnyioShmRing(ring) as ar:
                        self.assertEqual(ar.backend, "asyncio")
                        self.assertFalse(ar.closed)
                        async with ar.reserve_ctx(5, timeout=1.0) as res:
                            mv = memoryview(res)
                            mv[:] = b"hello"
                            mv.release()
                        async with ar.peek_ctx(timeout=1.0) as fv:
                            self.assertEqual(bytes(memoryview(fv)), b"hello")
                    self.assertTrue(ar.closed)

        asyncio.run(_run_asyncio())

        # Deterministic mock trio test (exercises trio backend without installing trio)
        class _MockCancelScope:
            def __init__(self) -> None:
                self.cancelled_caught = False

        @contextlib.contextmanager
        def _mock_move_on_after(_timeout: float) -> Any:
            yield _MockCancelScope()

        async def _mock_wait_readable(_fd: int) -> None:
            return None

        async def _mock_run_sync(fn: Any, *args: Any) -> Any:
            return fn(*args)

        mock_trio = types.ModuleType("trio")
        mock_lowlevel = types.SimpleNamespace(
            wait_readable=_mock_wait_readable, current_task=lambda: object()
        )
        mock_to_thread = types.SimpleNamespace(run_sync=_mock_run_sync)
        setattr(mock_trio, "lowlevel", mock_lowlevel)
        setattr(mock_trio, "to_thread", mock_to_thread)
        setattr(mock_trio, "move_on_after", _mock_move_on_after)
        setattr(mock_trio, "current_time", time.monotonic)

        prev_trio = sys.modules.get("trio")
        sys.modules["trio"] = mock_trio
        try:
            async def _run_trio_mock() -> None:
                with sipc.ShmRegion.create_anonymous(
                    ring_bytes, "v150_anyio_ring_trio"
                ) as reg:
                    with sipc.ShmRing.init(reg, data_capacity=4096) as ring:
                        async with sanyio.AnyioShmRing(ring, backend="trio") as ar:
                            self.assertEqual(ar.backend, "trio")
                            async with ar.reserve_ctx(4, timeout=1.0) as res:
                                mv = memoryview(res)
                                mv[:] = b"trio"
                                mv.release()
                            async with ar.peek_ctx(timeout=1.0) as fv:
                                self.assertEqual(bytes(memoryview(fv)), b"trio")

            asyncio.run(_run_trio_mock())
        finally:
            if prev_trio is None:
                sys.modules.pop("trio", None)
            else:
                sys.modules["trio"] = prev_trio

    def test_abi3t_mod_export_guards_present_in_cxx_extensions(self) -> None:
        repo_root = Path(__file__).resolve().parents[3]
        src_dir = repo_root / "bindings" / "python" / "src"
        internal_hdr = (src_dir / "_sluice_internal.h").read_text(encoding="utf-8")

        self.assertIn("SLUICE_PYTHON_ABI3T", internal_hdr, "_sluice_internal.h")
        self.assertIn("Py_LIMITED_API 0x030F0000", internal_hdr, "_sluice_internal.h")
        self.assertIn("PyType_GetSlot", internal_hdr, "_sluice_internal.h")
        self.assertIn("Py_GIL_DISABLED", internal_hdr, "_sluice_internal.h")
        self.assertIn("#    error", internal_hdr, "_sluice_internal.h")

        for filename, sym, has_hdr_guard in (
            ("_sluice_ext.c", "PyModExport__sluice_ext", True),
            ("_ipc_ext.c", "PyModExport__ipc_ext", False),
            ("_control_ext.cc", "PyModExport__control_ext", False),
            ("_telemetry_ext.cc", "PyModExport__telemetry_ext", False),
        ):
            src = (src_dir / filename).read_text(encoding="utf-8")
            combined = (internal_hdr + "\n" + src) if has_hdr_guard else src
            self.assertIn("SLUICE_PYTHON_ABI3T", combined, filename)
            self.assertIn("Py_LIMITED_API 0x030F0000", combined, filename)
            self.assertIn("PyType_GetSlot", combined, filename)
            self.assertIn("Py_GIL_DISABLED", combined, filename)
            self.assertIn(sym, src, filename)

        # All 4 helper C TUs linked into _sluice_ext must also be Py_LIMITED_API-clean.
        forbidden_non_limited = (
            "->tp_alloc",
            "->tp_free",
            "PyTuple_GET_SIZE",
            "PyTuple_GET_ITEM",
            "PyTuple_SET_ITEM",
            "PyList_SET_ITEM",
            "PySequence_Fast",
        )
        for filename in (
            "_sluice_gate_lane.c",
            "_sluice_committer.c",
            "_sluice_group.c",
            "_sluice_cq.c",
        ):
            src = (src_dir / filename).read_text(encoding="utf-8")
            self.assertIn('#include "_sluice_internal.h"', src, filename)
            self.assertIn("slc_py_type_alloc", src, filename)
            self.assertIn("slc_py_type_free", src, filename)
            for token in forbidden_non_limited:
                self.assertNotIn(token, src, f"{filename} must not use {token}")

        for forbidden in ("anyio", "numpy", "pyarrow", "torch"):
            self.assertNotIn(forbidden, sys.modules)


if __name__ == "__main__":
    unittest.main()
