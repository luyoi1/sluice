"""Unit tests for sluice.ipc, sluice._ipc_ext, Arrow PyCapsule, DLPack, and Contract 3 ShmHandshake."""

from __future__ import annotations

import asyncio
import ctypes
import gc
import os
import socket
import struct
import sys
import threading
import unittest

import sluice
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


class TestSluiceIpc(unittest.TestCase):
    def test_contract3_handshake_pack_unpack_and_fail_closed(self) -> None:
        msg = sipc.ShmHandshakeMsg(
            flags=sipc.HandshakeFlag.REQ_SHM | sipc.HandshakeFlag.REQ_WAKE_FD | sipc.HandshakeFlag.LIVENESS,
            fd_count=2,
            req_region_bytes=65792,
            resp_region_bytes=0,
            sender_pid=os.getpid(),
        )
        raw = msg.pack()
        self.assertEqual(len(raw), 48)
        self.assertEqual(sipc.ShmHandshakeMsg.unpack(raw), msg)

        # Unknown high flag bits [5..31] must be rejected fail-closed.
        bad_raw = struct.pack(
            "=QIIIIQQII",
            sipc.SHM_HANDSHAKE_MAGIC,
            1,
            48,
            int(sipc.HandshakeFlag.REQ_SHM) | (1 << 5),
            1,
            65792,
            0,
            os.getpid(),
            0,
        )
        with self.assertRaises(ValueError):
            sipc.ShmHandshakeMsg.unpack(bad_raw)

    @unittest.skipUnless(hasattr(socket, "AF_UNIX") and hasattr(socket, "SCM_RIGHTS"), "POSIX AF_UNIX only")
    def test_contract3_scm_rights_roundtrip(self) -> None:
        s1, s2 = socket.socketpair(socket.AF_UNIX, socket.SOCK_STREAM)
        rfd, wfd = os.pipe()
        try:
            sent = sipc.send_shm_handshake(
                s1, req_shm_fd=rfd, req_region_bytes=65792, req_wake_fd=wfd
            )
            res = sipc.recv_shm_handshake(s2, verify_peer_pid=True)
            try:
                self.assertEqual(res.msg, sent)
                self.assertIsNotNone(res.req_shm_fd)
                self.assertIsNotNone(res.req_wake_fd)
                self.assertIsNone(res.resp_shm_fd)
                self.assertIsNone(res.resp_wake_fd)
                if sys.platform.startswith("linux"):
                    self.assertEqual(res.peer_pid, os.getpid())
            finally:
                res.close_fds()
        finally:
            os.close(rfd)
            os.close(wfd)
            s1.close()
            s2.close()

    def _require_ipc_ext(self) -> None:
        if not sipc.HAS_IPC_EXT:
            if _EXPECT_IPC:
                self.fail("SLUICE_EXPECT_IPC_EXT=1 but sluice._ipc_ext is not built")
            self.skipTest("sluice._ipc_ext not built")

    def test_shm_ring_zero_copy_and_export_view_guard(self) -> None:
        self._require_ipc_ext()
        self.assertEqual(sipc.ipc_abi_version(), 0x00010200)
        cap = 4096
        req = sipc.ipc_required_bytes(cap)
        self.assertEqual(req, cap + 256)

        with sipc.ShmRegion.create_anonymous(req, "py_test_ring") as reg:
            with sipc.ShmRing.init(reg, data_capacity=cap) as ring:
                self.assertEqual(ring.capacity, cap)
                self.assertGreater(ring.max_payload_bytes, 0)

                # Region cannot be closed while ring is attached.
                with self.assertRaises(BufferError):
                    reg.close()

                # Bit 0 of user_flags is reserved for kFrameFlagSkipWrap -> rejected with ValueError
                with self.assertRaises(ValueError):
                    ring.try_reserve(16, user_flags=1)

                # Reserve + write zero-copy + export_view_count guard on commit()
                res = ring.try_reserve(16, user_flags=6)
                self.assertIsNotNone(res)
                assert res is not None
                mv = memoryview(res)
                self.assertEqual(res.export_count, 1)
                mv[:] = b"0123456789abcdef"
                with self.assertRaises(BufferError):
                    res.commit()
                mv.release()
                self.assertEqual(res.export_count, 0)
                res.commit()
                self.assertFalse(res.active)

                # Peek + read-only buffer + export_view_count guard on consume()
                fv = ring.try_peek()
                self.assertIsNotNone(fv)
                assert fv is not None
                self.assertEqual(fv.user_flags, 6)
                rmv = memoryview(fv)
                self.assertTrue(rmv.readonly)
                self.assertEqual(bytes(rmv), b"0123456789abcdef")
                with self.assertRaises(BufferError):
                    fv.consume()
                rmv.release()
                fv.consume()
                self.assertFalse(fv.active)

                # RAII context manager form
                with ring.try_reserve(5) as buf:
                    memoryview(buf)[:] = b"hello"
                with ring.try_peek() as view:
                    self.assertEqual(bytes(memoryview(view)), b"hello")

                # Line 3 liveness + reset_epoch
                ring.register_peer(int(sipc.IpcRole.PRODUCER))
                ring.touch_heartbeat(int(sipc.IpcRole.PRODUCER))
                st = ring.stats()
                self.assertEqual(st["producer_pid"], os.getpid())
                self.assertGreater(st["producer_heartbeat_ns"], 0)
                ring.reset_epoch()
                st2 = ring.stats()
                self.assertEqual(st2["reset_gen"], 1)
                self.assertEqual(st2["producer_pid"], 0)

    def test_arrow_pycapsule_and_dlpack_zero_dep(self) -> None:
        self._require_ipc_ext()
        req = sipc.ipc_required_bytes(4096)
        with sipc.ShmRegion.create_anonymous(req) as reg:
            with sipc.ShmRing.init(reg) as ring:
                payload = b"arrow-dlpack-zero-copy!"
                with ring.try_reserve(len(payload)) as buf:
                    memoryview(buf)[:] = payload

                fv = ring.try_peek()
                assert fv is not None
                # 1. Arrow C Data Interface PyCapsule (zero pyarrow import)
                schema_cap, array_cap = fv.__arrow_c_array__()
                self.assertEqual(fv.export_count, 1)
                with self.assertRaises(BufferError):
                    fv.consume()

                schema_p = _ArrowSchemaC.from_address(_capsule_ptr(schema_cap, b"arrow_schema"))
                array_p = _ArrowArrayC.from_address(_capsule_ptr(array_cap, b"arrow_array"))
                self.assertEqual(schema_p.format, b"C")
                self.assertEqual(array_p.length, len(payload))
                self.assertEqual(array_p.n_buffers, 2)
                self.assertIsNone(array_p.buffers[0])
                data_bytes = ctypes.string_at(array_p.buffers[1], len(payload))
                self.assertEqual(data_bytes, payload)

                del schema_cap, array_cap
                gc.collect()
                self.assertEqual(fv.export_count, 0)

                # 2. DLPack v0.8 & v1.0 (zero numpy/torch import)
                self.assertEqual(fv.__dlpack_device__(), (1, 0))
                cap_v0 = fv.__dlpack__()
                self.assertEqual(fv.export_count, 1)
                with self.assertRaises(BufferError):
                    fv.consume()
                del cap_v0
                gc.collect()
                self.assertEqual(fv.export_count, 0)

                cap_v1 = fv.__dlpack__(max_version=(1, 0))
                self.assertEqual(fv.export_count, 1)
                del cap_v1
                gc.collect()
                self.assertEqual(fv.export_count, 0)

                # copy=True releases ring pin immediately
                cap_copy = fv.__dlpack__(max_version=(1, 0), copy=True)
                self.assertEqual(fv.export_count, 0)
                fv.consume()
                del cap_copy

    def test_async_shm_ring_and_mt_export_guard(self) -> None:
        self._require_ipc_ext()
        req = sipc.ipc_required_bytes(4096)

        async def _run() -> None:
            with sipc.ShmRegion.create_anonymous(req) as reg:
                with sipc.ShmRing.init(reg) as ring:
                    if sys.platform != "win32":
                        rfd, wfd = os.pipe()
                        async_ring = sipc.AsyncShmRing(
                            ring, wake_read_fd=rfd, wake_write_fd=wfd, owns_wake_fds=True
                        )
                    else:
                        async_ring = sipc.AsyncShmRing(ring)
                    async with async_ring:
                        async def _producer() -> None:
                            await asyncio.sleep(0.01)
                            with ring.try_reserve(11) as buf:
                                memoryview(buf)[:] = b"async-hello"

                        task = asyncio.create_task(_producer())
                        async with async_ring.peek_ctx(timeout=2.0) as view:
                            self.assertEqual(bytes(memoryview(view)), b"async-hello")
                        await task

        asyncio.run(_run())

        # Concurrent memoryview vs consume race (validates 64-bit atomic view_state)
        with sipc.ShmRegion.create_anonymous(req) as reg:
            with sipc.ShmRing.init(reg) as ring:
                for _ in range(32):
                    with ring.try_reserve(8) as buf:
                        memoryview(buf)[:] = b"12345678"
                    fv = ring.try_peek()
                    assert fv is not None
                    errors: list[BaseException] = []

                    def _viewer() -> None:
                        try:
                            for _ in range(20):
                                try:
                                    mv = memoryview(fv)
                                except ValueError:
                                    break
                                _ = mv[0]
                                mv.release()
                        except BaseException as exc:
                            errors.append(exc)

                    t = threading.Thread(target=_viewer)
                    t.start()
                    while fv.active:
                        try:
                            fv.consume()
                        except BufferError:
                            pass
                    t.join()
                    self.assertEqual(errors, [])


if __name__ == "__main__":
    unittest.main()
