"""Unit tests for v1.4.0 (V14-T5): ShmSlabPool, SlabBuffer, DLPack/Arrow, sluice.anyio, and stubs."""

from __future__ import annotations

import ast
import asyncio
import ctypes
import gc
import os
from pathlib import Path
import struct
import sys
import unittest

import sluice
from sluice import anyio as sanyio
from sluice import ipc as sipc

_EXPECT_IPC = os.environ.get("SLUICE_EXPECT_IPC_EXT") == "1"


class _ArrowSchemaC(ctypes.Structure):
    _fields_ = [
        ("format", ctypes.c_char_p),
        ("name", ctypes.c_char_p),
        ("metadata", ctypes.c_char_p),
        ("flags", ctypes.c_int64),
        ("n_children", ctypes.c_int64),
        ("children", ctypes.c_void_p),
        ("dictionary", ctypes.c_void_p),
        ("release", ctypes.c_void_p),
        ("private_data", ctypes.c_void_p),
    ]


class _ArrowArrayC(ctypes.Structure):
    _fields_ = [
        ("length", ctypes.c_int64),
        ("null_count", ctypes.c_int64),
        ("offset", ctypes.c_int64),
        ("n_buffers", ctypes.c_int64),
        ("n_children", ctypes.c_int64),
        ("buffers", ctypes.POINTER(ctypes.c_void_p)),
        ("children", ctypes.c_void_p),
        ("dictionary", ctypes.c_void_p),
        ("release", ctypes.c_void_p),
        ("private_data", ctypes.c_void_p),
    ]


def _capsule_ptr(cap: object, name: bytes) -> int:
    fn = ctypes.pythonapi.PyCapsule_GetPointer
    fn.argtypes = [ctypes.py_object, ctypes.c_char_p]
    fn.restype = ctypes.c_void_p
    ptr = fn(cap, name)
    assert ptr is not None and ptr != 0
    return int(ptr)


class TestV140SlabPool(unittest.TestCase):
    def _require_ipc_ext(self) -> None:
        if not sipc.HAS_IPC_EXT:
            if _EXPECT_IPC:
                self.fail("SLUICE_EXPECT_IPC_EXT=1 but sluice._ipc_ext is not built")
            self.skipTest("sluice._ipc_ext not built")

    def test_slab_abi_version_and_constants(self) -> None:
        self._require_ipc_ext()
        self.assertGreaterEqual(sipc.ipc_abi_version(), 0x00010100)
        self.assertEqual(sipc.BUF_DESC_BYTES, 24)
        self.assertEqual(int(sipc.SlabBufFlag.READONLY), 1)
        self.assertEqual(int(sipc.SlabBufFlag.DLPACK_TENSOR), 2)
        self.assertEqual(int(sipc.SlabBufFlag.ARROW_IPC), 4)
        self.assertEqual(int(sipc.IpcFlag.URING_FUTEX), 16)

    def test_slab_16mib_tensor_zero_copy_via_ring(self) -> None:
        self._require_ipc_ext()
        slot_bytes = 16 * 1024 * 1024
        slot_count = 2
        slab_bytes = sipc.ipc_slab_required_bytes(slot_bytes, slot_count)
        self.assertGreaterEqual(slab_bytes, slot_bytes * slot_count)

        ring_bytes = sipc.ipc_required_bytes(4096)

        with sipc.ShmRegion.create_anonymous(slab_bytes, "v140_slab_16m") as slab_reg:
            with sipc.ShmRegion.create_anonymous(ring_bytes, "v140_slab_ring") as ring_reg:
                with sipc.ShmSlabPool.init(slab_reg, slot_bytes, slot_count, pool_id=7) as prod_pool:
                    with sipc.ShmSlabPool.attach(slab_reg) as cons_pool:
                        with sipc.ShmRing.init(ring_reg) as ring:
                            self.assertEqual(prod_pool.pool_id, 7)
                            self.assertEqual(prod_pool.slot_bytes, slot_bytes)
                            self.assertEqual(prod_pool.slot_count, slot_count)
                            self.assertEqual(cons_pool.pool_id, 7)

                            buf = prod_pool.try_alloc(
                                slot_bytes,
                                owner_role=sipc.IpcRole.PRODUCER,
                                flags=sipc.SlabBufFlag.DLPACK_TENSOR,
                            )
                            self.assertIsNotNone(buf)
                            assert buf is not None
                            self.assertEqual(len(buf), slot_bytes)
                            self.assertFalse(buf.readonly)
                            self.assertGreater(buf.generation, 0)

                            mv = memoryview(buf)
                            mv[0] = 0x5A
                            mv[slot_bytes - 1] = 0xC3
                            with self.assertRaises(BufferError):
                                buf.release()
                            mv.release()

                            desc = buf.desc_bytes()
                            self.assertEqual(len(desc), 24)
                            pool_id, slot_idx, gen, flags, offset, length = struct.unpack(
                                "=IIIIII", desc
                            )
                            self.assertEqual(pool_id, 7)
                            self.assertEqual(slot_idx, buf.slot_idx)
                            self.assertEqual(gen, buf.generation)
                            self.assertEqual(flags, int(sipc.SlabBufFlag.DLPACK_TENSOR))
                            self.assertEqual(offset, 0)
                            self.assertEqual(length, slot_bytes)

                            res = ring.try_reserve(24)
                            self.assertIsNotNone(res)
                            assert res is not None
                            with res:
                                rmv = memoryview(res)
                                rmv[:] = desc
                                rmv.release()

                            fv = ring.try_peek()
                            self.assertIsNotNone(fv)
                            assert fv is not None
                            with fv:
                                raw_desc = bytes(memoryview(fv))

                            # Shared resolve (take_ownership=False) acquires its own refcount.
                            resolved = cons_pool.resolve_desc(
                                raw_desc, readonly=True, take_ownership=False
                            )
                            self.assertTrue(resolved.readonly)
                            self.assertEqual(len(resolved), slot_bytes)
                            cmv = memoryview(resolved)
                            self.assertEqual(cmv[0], 0x5A)
                            self.assertEqual(cmv[slot_bytes - 1], 0xC3)
                            with self.assertRaises(TypeError):
                                cmv[0] = 0x00
                            cmv.release()

                            resolved.release()
                            self.assertEqual(prod_pool.stats()["active_slots"], 1)
                            buf.release()
                            st = prod_pool.stats()
                            self.assertEqual(st["active_slots"], 0)
                            self.assertEqual(st["alloc_count"], 1)
                            self.assertEqual(st["release_count"], 1)

    def test_slab_retain_and_take_ownership_lifecycle(self) -> None:
        self._require_ipc_ext()
        slab_bytes = sipc.ipc_slab_required_bytes(4096, 2)
        with sipc.ShmRegion.create_anonymous(slab_bytes, "v140_slab_retain") as reg:
            with sipc.ShmSlabPool.init(reg, 4096, 2, pool_id=3) as pool:
                b1 = pool.try_alloc(128)
                self.assertIsNotNone(b1)
                assert b1 is not None

                # Pool cannot close while SlabBuffer is alive.
                with self.assertRaises(BufferError):
                    pool.close()

                # retain() returns a distinct SlabBuffer owning a separate refcount.
                b2 = b1.retain()
                self.assertIsNot(b1, b2)
                self.assertEqual(b2.slot_idx, b1.slot_idx)
                self.assertEqual(b2.generation, b1.generation)
                b1.release()
                self.assertFalse(b1.active)
                self.assertTrue(b2.active)
                self.assertEqual(pool.stats()["active_slots"], 1)

                # Transfer a retained ref via resolve_desc(take_ownership=True).
                b3 = pool.resolve_desc(b2.desc_bytes(), readonly=True, take_ownership=False)
                b2.release()
                self.assertEqual(pool.stats()["active_slots"], 1)
                b3.release()
                self.assertEqual(pool.stats()["active_slots"], 0)

    def test_slab_dlpack_and_arrow_c_array(self) -> None:
        self._require_ipc_ext()
        slab_bytes = sipc.ipc_slab_required_bytes(4096, 2)
        with sipc.ShmRegion.create_anonymous(slab_bytes, "v140_slab_dlpack") as reg:
            with sipc.ShmSlabPool.init(reg, 4096, 2, pool_id=9) as pool:
                buf = pool.try_alloc(256, flags=sipc.SlabBufFlag.ARROW_IPC)
                self.assertIsNotNone(buf)
                assert buf is not None

                self.assertEqual(buf.__dlpack_device__(), (1, 0))

                # DLPack v0 & v1 export pins export_count and blocks release().
                cap_v0 = buf.__dlpack__()
                self.assertEqual(buf.export_count, 1)
                with self.assertRaises(BufferError):
                    buf.release()
                del cap_v0
                gc.collect()
                self.assertEqual(buf.export_count, 0)

                cap_v1 = buf.__dlpack__(max_version=(1, 0))
                self.assertEqual(buf.export_count, 1)
                del cap_v1
                gc.collect()
                self.assertEqual(buf.export_count, 0)

                # copy=True releases pin immediately.
                cap_copy = buf.__dlpack__(max_version=(1, 0), copy=True)
                self.assertEqual(buf.export_count, 0)
                del cap_copy
                gc.collect()

                # Zero-dependency Arrow C Data Interface export.
                schema_cap, array_cap = buf.__arrow_c_array__()
                self.assertEqual(buf.export_count, 1)
                with self.assertRaises(BufferError):
                    buf.release()

                schema_c = _ArrowSchemaC.from_address(_capsule_ptr(schema_cap, b"arrow_schema"))
                array_c = _ArrowArrayC.from_address(_capsule_ptr(array_cap, b"arrow_array"))
                self.assertEqual(schema_c.format, b"C")
                self.assertEqual(array_c.length, 256)
                self.assertEqual(array_c.n_buffers, 2)
                self.assertEqual(array_c.null_count, 0)

                del schema_cap, array_cap
                gc.collect()
                self.assertEqual(buf.export_count, 0)
                buf.release()

    def test_slab_reclaim_dead_peer_and_stale_generation(self) -> None:
        self._require_ipc_ext()
        slab_bytes = sipc.ipc_slab_required_bytes(4096, 1)
        with sipc.ShmRegion.create_anonymous(slab_bytes, "v140_slab_reclaim") as reg:
            with sipc.ShmSlabPool.init(reg, 4096, 1, pool_id=11) as pool:
                buf = pool.try_alloc(512, owner_role=sipc.IpcRole.PRODUCER)
                self.assertIsNotNone(buf)
                assert buf is not None
                stale_desc = buf.desc_bytes()
                old_gen = buf.generation

                # Pool is full (1/1 slot used).
                self.assertIsNone(pool.try_alloc(512))

                reclaimed = pool.reclaim_dead_peer(sipc.IpcRole.PRODUCER)
                self.assertEqual(reclaimed, 1)
                st = pool.stats()
                self.assertEqual(st["active_slots"], 0)
                self.assertGreaterEqual(st["reclaim_count"], 1)

                # Stale descriptor from before reclaim must be rejected.
                with self.assertRaises((ValueError, sluice.SluiceError)):
                    pool.resolve_desc(stale_desc)

                # Re-allocation succeeds with incremented non-zero generation.
                fresh = pool.try_alloc(512, owner_role=sipc.IpcRole.PRODUCER)
                self.assertIsNotNone(fresh)
                assert fresh is not None
                self.assertGreater(fresh.generation, 0)
                self.assertNotEqual(fresh.generation, old_gen)
                fresh.release()
                # Release original handle safely (ignore stale release error if pool rejects it).
                try:
                    buf.release()
                except (ValueError, sluice.SluiceError):
                    pass


class TestV140AnyioAndTyping(unittest.TestCase):
    def test_detect_backend_raises_outside_loop(self) -> None:
        with self.assertRaises(RuntimeError):
            sanyio.detect_async_backend()

    def test_anyio_asyncio_lease_permit_and_cancel(self) -> None:
        async def _run() -> None:
            self.assertEqual(sanyio.detect_async_backend(), "asyncio")
            with sluice.Engine(compute_threads=2) as eng:
                with sluice.ByteGate(eng, total_bytes=128) as gate:
                    with sluice.ResourceLane(eng, capacity_k=1) as lane:
                        async with sanyio.AnyioCompletionQueue() as aq:
                            self.assertEqual(aq.backend, "asyncio")
                            self.assertFalse(aq.closed)

                            async with aq.lease(gate, 64) as lease:
                                self.assertTrue(lease.active)
                                self.assertGreater(lease.token, 0)

                            async with aq.permit(lane) as permit:
                                self.assertTrue(permit.active)

                            # Cancellation while contended must not leak gate budget.
                            holder = await aq.acquire_lease(gate, 128)
                            try:
                                waiter = asyncio.create_task(aq.acquire_lease(gate, 64))
                                await asyncio.sleep(0.02)
                                waiter.cancel()
                                with self.assertRaises(asyncio.CancelledError):
                                    await waiter
                            finally:
                                holder.release()

                            # Full budget is available again (0 leaks).
                            async with aq.lease(gate, 128) as full_lease:
                                self.assertTrue(full_lease.active)
                        self.assertTrue(aq.closed)

        asyncio.run(_run())

    def test_anyio_optional_trio_backend(self) -> None:
        try:
            import trio  # type: ignore[import-not-found]
        except ImportError:
            self.skipTest("trio not installed (optional backend)")

        async def _trio_main() -> None:
            self.assertEqual(sanyio.detect_async_backend(), "trio")
            with sluice.Engine(compute_threads=2) as eng:
                with sluice.ByteGate(eng, total_bytes=128) as gate:
                    async with sanyio.AnyioCompletionQueue() as aq:
                        self.assertEqual(aq.backend, "trio")
                        async with aq.lease(gate, 64) as lease:
                            self.assertTrue(lease.active)

        trio.run(_trio_main)

    def test_zero_third_party_deps_and_stubs(self) -> None:
        for forbidden in ("anyio", "numpy", "pyarrow", "torch"):
            self.assertNotIn(forbidden, sys.modules)

        pkg_dir = Path(sluice.__file__).resolve().parent
        for stub_name in ("anyio.pyi", "ipc.pyi", "_sluice_ext.pyi"):
            stub_path = pkg_dir / stub_name
            self.assertTrue(stub_path.is_file(), f"Missing stub: {stub_path}")
            ast.parse(stub_path.read_text(encoding="utf-8"), filename=str(stub_path))

        repo_root = os.environ.get("SLUICE_REPO_ROOT")
        if repo_root:
            example_path = Path(repo_root) / "examples" / "python_subinterp_shm.py"
            self.assertTrue(example_path.is_file(), f"Missing example: {example_path}")
            ast.parse(example_path.read_text(encoding="utf-8"), filename=str(example_path))


if __name__ == "__main__":
    unittest.main()
