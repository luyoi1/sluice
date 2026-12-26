"""Zero-dependency Python IPC facade, Contract 3 ShmHandshake, and asyncio bridge.

Wraps the optional C11 ``sluice._ipc_ext`` extension (linked against ``libsluice_ipc``)
and provides:
  - Cross-language 48-byte ``ShmHandshake`` over POSIX UDS ``SCM_RIGHTS`` (C++ / Python / Rust).
  - ``AsyncShmRing`` event-driven asyncio wrapper backed by ``eventfd``/``pipe`` wake fds.
  - Zero third-party runtime dependencies (no pyarrow / numpy / torch imports).
"""

from __future__ import annotations

import array
import asyncio
from contextlib import asynccontextmanager
from dataclasses import dataclass
from enum import IntEnum, IntFlag
import errno
import os
import socket
import struct
import sys
from types import TracebackType
from typing import Any, AsyncIterator, Optional

try:
    from . import _ipc_ext as _ipc_ext
except ImportError:
    _ipc_ext = None  # type: ignore[assignment]

HAS_IPC_EXT: bool = _ipc_ext is not None

if _ipc_ext is not None:
    FrameView = _ipc_ext.FrameView
    Reservation = _ipc_ext.Reservation
    ShmRegion = _ipc_ext.ShmRegion
    ShmRing = _ipc_ext.ShmRing
    ShmShardedChannel = _ipc_ext.ShmShardedChannel
    ShmSlabPool = _ipc_ext.ShmSlabPool
    SlabBuffer = _ipc_ext.SlabBuffer
    SlabTensorView = _ipc_ext.SlabTensorView
    ipc_abi_version = _ipc_ext.abi_version
    ipc_required_bytes = _ipc_ext.required_bytes
    ipc_slab_required_bytes = _ipc_ext.slab_required_bytes
else:
    FrameView = None  # type: ignore[assignment,misc]
    Reservation = None  # type: ignore[assignment,misc]
    ShmRegion = None  # type: ignore[assignment,misc]
    ShmRing = None  # type: ignore[assignment,misc]
    ShmShardedChannel = None  # type: ignore[assignment,misc]
    ShmSlabPool = None  # type: ignore[assignment,misc]
    SlabBuffer = None  # type: ignore[assignment,misc]
    SlabTensorView = None  # type: ignore[assignment,misc]

    def ipc_abi_version() -> int:
        raise ImportError("sluice._ipc_ext is not built (enable SLUICE_BUILD_PYTHON_IPC=ON)")

    def ipc_required_bytes(data_capacity: int) -> int:
        raise ImportError("sluice._ipc_ext is not built (enable SLUICE_BUILD_PYTHON_IPC=ON)")

    def ipc_slab_required_bytes(slot_bytes: int, slot_count: int) -> int:
        raise ImportError("sluice._ipc_ext is not built (enable SLUICE_BUILD_PYTHON_IPC=ON)")


# ---------------------------------------------------------------------------
# Enums & Protocol Constants (Contract 1, 2, 3 & v1.4.0 Contract B)
# ---------------------------------------------------------------------------

BUF_DESC_BYTES: int = 24


class IpcRole(IntEnum):
    PRODUCER = 0
    CONSUMER = 1


class ShmOpenMode(IntEnum):
    CREATE_EXCL = 0
    CREATE_OR_OPEN = 1
    OPEN_EXISTING = 2


class IpcFlag(IntFlag):
    INITIALIZED = 1 << 0
    SHARED_FUTEX = 1 << 1
    PEER_LIVENESS = 1 << 2
    EVENTFD_WAKE = 1 << 3
    URING_FUTEX = 1 << 4


class SlabBufFlag(IntFlag):
    READONLY = 1 << 0
    DLPACK_TENSOR = 1 << 1
    ARROW_IPC = 1 << 2


class LivenessFlag(IntFlag):
    PRODUCER_REGISTERED = 1 << 0
    CONSUMER_REGISTERED = 1 << 1
    PRODUCER_DEAD = 1 << 2
    CONSUMER_DEAD = 1 << 3


class HandshakeFlag(IntFlag):
    REQ_SHM = 1 << 0
    RESP_SHM = 1 << 1
    REQ_WAKE_FD = 1 << 2
    RESP_WAKE_FD = 1 << 3
    LIVENESS = 1 << 4


# Contract 3: exact 48-byte cross-language wire header ("SLCHSHM1", native host endianness)
SHM_HANDSHAKE_MAGIC: int = 0x534C434853484D31
SHM_HANDSHAKE_VERSION: int = 1
SHM_HANDSHAKE_BYTES: int = 48
_SHM_HANDSHAKE_STRUCT = struct.Struct("=QIIIIQQII")
assert _SHM_HANDSHAKE_STRUCT.size == SHM_HANDSHAKE_BYTES
_HANDSHAKE_KNOWN_FLAGS_MASK: int = 0x1F  # bits [0..4]; bits [5..31] reserved (fail-closed)

_MAX_SCM_RIGHTS_FDS: int = 8
_SO_PEERCRED_LINUX: int = 17  # Linux asm-generic/socket.h SO_PEERCRED


@dataclass(frozen=True)
class ShmHandshakeMsg:
    """Decoded 48-byte Contract 3 ShmHandshake wire header."""

    flags: HandshakeFlag
    fd_count: int
    req_region_bytes: int
    resp_region_bytes: int
    sender_pid: int

    def pack(self) -> bytes:
        flags_raw = int(self.flags)
        if (flags_raw & ~_HANDSHAKE_KNOWN_FLAGS_MASK) != 0:
            raise ValueError(
                f"Unknown ShmHandshakeMsg high flag bits set: 0x{flags_raw:08x}"
            )
        low_mask = flags_raw & 0xF
        expected_fds = bin(low_mask).count("1")
        if self.fd_count != expected_fds or not (1 <= self.fd_count <= 4):
            raise ValueError(
                f"fd_count ({self.fd_count}) must equal popcount(flags & 0xF) ({expected_fds}) in [1..4]"
            )
        if bool(self.flags & HandshakeFlag.REQ_SHM) and self.req_region_bytes <= 0:
            raise ValueError("req_region_bytes must be > 0 when REQ_SHM flag is set")
        if not bool(self.flags & HandshakeFlag.REQ_SHM) and self.req_region_bytes != 0:
            raise ValueError("req_region_bytes must be 0 when REQ_SHM flag is clear")
        if bool(self.flags & HandshakeFlag.RESP_SHM) and self.resp_region_bytes <= 0:
            raise ValueError("resp_region_bytes must be > 0 when RESP_SHM flag is set")
        if not bool(self.flags & HandshakeFlag.RESP_SHM) and self.resp_region_bytes != 0:
            raise ValueError("resp_region_bytes must be 0 when RESP_SHM flag is clear")
        return _SHM_HANDSHAKE_STRUCT.pack(
            SHM_HANDSHAKE_MAGIC,
            SHM_HANDSHAKE_VERSION,
            SHM_HANDSHAKE_BYTES,
            flags_raw,
            self.fd_count,
            self.req_region_bytes,
            self.resp_region_bytes,
            self.sender_pid & 0xFFFFFFFF,
            0,
        )

    @classmethod
    def unpack(cls, data: bytes) -> ShmHandshakeMsg:
        if len(data) != SHM_HANDSHAKE_BYTES:
            raise ValueError(
                f"ShmHandshakeMsg requires exactly {SHM_HANDSHAKE_BYTES} bytes, got {len(data)}"
            )
        (
            magic,
            version,
            msg_bytes,
            flags_raw,
            fd_count,
            req_bytes,
            resp_bytes,
            sender_pid,
            reserved,
        ) = _SHM_HANDSHAKE_STRUCT.unpack(data)
        if magic != SHM_HANDSHAKE_MAGIC:
            raise ValueError(f"Invalid ShmHandshakeMsg magic: 0x{magic:016x}")
        if version != SHM_HANDSHAKE_VERSION:
            raise ValueError(f"Unsupported ShmHandshakeMsg version: {version}")
        if msg_bytes != SHM_HANDSHAKE_BYTES:
            raise ValueError(f"Invalid ShmHandshakeMsg msg_bytes: {msg_bytes}")
        if reserved != 0:
            raise ValueError(f"Non-zero ShmHandshakeMsg reserved field: {reserved}")
        if (flags_raw & ~_HANDSHAKE_KNOWN_FLAGS_MASK) != 0:
            raise ValueError(
                f"Unknown ShmHandshakeMsg high flag bits set: 0x{flags_raw:08x}"
            )
        flags = HandshakeFlag(flags_raw)
        expected_fds = bin(flags_raw & 0xF).count("1")
        if fd_count != expected_fds or not (1 <= fd_count <= 4):
            raise ValueError(
                f"Invalid ShmHandshakeMsg fd_count={fd_count} for flags=0x{flags_raw:x}"
            )
        if bool(flags & HandshakeFlag.REQ_SHM) != (req_bytes > 0):
            raise ValueError("REQ_SHM flag disagrees with req_region_bytes")
        if bool(flags & HandshakeFlag.RESP_SHM) != (resp_bytes > 0):
            raise ValueError("RESP_SHM flag disagrees with resp_region_bytes")
        return cls(
            flags=flags,
            fd_count=fd_count,
            req_region_bytes=req_bytes,
            resp_region_bytes=resp_bytes,
            sender_pid=sender_pid,
        )


@dataclass
class ShmHandshakeResult:
    """Received Contract 3 handshake payload and canonicalized OS file descriptors."""

    msg: ShmHandshakeMsg
    req_shm_fd: Optional[int] = None
    resp_shm_fd: Optional[int] = None
    req_wake_fd: Optional[int] = None
    resp_wake_fd: Optional[int] = None
    peer_pid: Optional[int] = None

    def close_fds(self) -> None:
        """Close any non-None file descriptors owned by this result."""
        for attr in ("req_shm_fd", "resp_shm_fd", "req_wake_fd", "resp_wake_fd"):
            fd = getattr(self, attr)
            if fd is not None and fd >= 0:
                setattr(self, attr, None)
                try:
                    os.close(fd)
                except OSError:
                    pass


def _close_fd_list(fds: list[int]) -> None:
    for fd in fds:
        if fd >= 0:
            try:
                os.close(fd)
            except OSError:
                pass


def _get_peer_pid_linux(sock: socket.socket) -> Optional[int]:
    if sys.platform.startswith("linux"):
        try:
            raw = sock.getsockopt(socket.SOL_SOCKET, _SO_PEERCRED_LINUX, struct.calcsize("3i"))
            pid, _uid, _gid = struct.unpack("3i", raw)
            return pid if pid > 0 else None
        except OSError:
            return None
    if sys.platform == "darwin":
        try:
            # macOS <sys/un.h>: SOL_LOCAL = 0, LOCAL_PEERPID = 0x002
            raw = sock.getsockopt(0, 0x002, struct.calcsize("i"))
            (pid,) = struct.unpack("i", raw)
            return pid if pid > 0 else None
        except OSError:
            return None
    return None


def send_shm_handshake(
    sock: socket.socket,
    *,
    req_shm_fd: Optional[int] = None,
    req_region_bytes: int = 0,
    resp_shm_fd: Optional[int] = None,
    resp_region_bytes: int = 0,
    req_wake_fd: Optional[int] = None,
    resp_wake_fd: Optional[int] = None,
    enable_liveness: bool = True,
    sender_pid: Optional[int] = None,
) -> ShmHandshakeMsg:
    """Send a 48-byte Contract 3 ShmHandshake + SCM_RIGHTS fds over a connected AF_UNIX socket.

    Fds are ordered canonically by ascending ``HandshakeFlag`` bit:
    ``[req_shm_fd?, resp_shm_fd?, req_wake_fd?, resp_wake_fd?]``.
    """
    if not hasattr(socket, "SCM_RIGHTS") or not hasattr(sock, "sendmsg"):
        raise NotImplementedError("SCM_RIGHTS fd passing requires a POSIX AF_UNIX socket")

    flags = HandshakeFlag(0)
    fds: list[int] = []

    if req_shm_fd is not None:
        if req_shm_fd < 0:
            raise ValueError("req_shm_fd must be >= 0")
        flags |= HandshakeFlag.REQ_SHM
        fds.append(req_shm_fd)
    if resp_shm_fd is not None:
        if resp_shm_fd < 0:
            raise ValueError("resp_shm_fd must be >= 0")
        flags |= HandshakeFlag.RESP_SHM
        fds.append(resp_shm_fd)
    if req_wake_fd is not None:
        if req_wake_fd < 0:
            raise ValueError("req_wake_fd must be >= 0")
        flags |= HandshakeFlag.REQ_WAKE_FD
        fds.append(req_wake_fd)
    if resp_wake_fd is not None:
        if resp_wake_fd < 0:
            raise ValueError("resp_wake_fd must be >= 0")
        flags |= HandshakeFlag.RESP_WAKE_FD
        fds.append(resp_wake_fd)

    if not fds:
        raise ValueError("At least one fd must be supplied for ShmHandshake")
    if enable_liveness:
        flags |= HandshakeFlag.LIVENESS

    pid = os.getpid() if sender_pid is None else int(sender_pid)
    msg = ShmHandshakeMsg(
        flags=flags,
        fd_count=len(fds),
        req_region_bytes=req_region_bytes,
        resp_region_bytes=resp_region_bytes,
        sender_pid=pid,
    )
    payload = msg.pack()
    ancdata = [(socket.SOL_SOCKET, socket.SCM_RIGHTS, array.array("i", fds).tobytes())]
    send_flags = getattr(socket, "MSG_NOSIGNAL", 0)

    sent = sock.sendmsg([payload], ancdata, send_flags)
    if sent <= 0:
        raise ConnectionResetError("Peer closed UDS during ShmHandshake sendmsg")
    # Never resend SCM_RIGHTS fds on partial stream write; send remaining bytes plainly.
    while sent < len(payload):
        n = sock.send(payload[sent:], send_flags)
        if n <= 0:
            raise ConnectionResetError("Peer closed UDS during ShmHandshake payload tail send")
        sent += n
    return msg


def recv_shm_handshake(
    sock: socket.socket,
    *,
    verify_peer_pid: bool = True,
) -> ShmHandshakeResult:
    """Receive a 48-byte Contract 3 ShmHandshake + SCM_RIGHTS fds (fail-closed on truncation)."""
    if not hasattr(socket, "SCM_RIGHTS") or not hasattr(sock, "recvmsg"):
        raise NotImplementedError("SCM_RIGHTS fd passing requires a POSIX AF_UNIX socket")

    recv_flags = getattr(socket, "MSG_CMSG_CLOEXEC", 0)
    cmsg_space = socket.CMSG_SPACE(_MAX_SCM_RIGHTS_FDS * array.array("i").itemsize)

    chunk, ancdata, msg_flags, _addr = sock.recvmsg(SHM_HANDSHAKE_BYTES, cmsg_space, recv_flags)
    received_fds: list[int] = []
    for cmsg_level, cmsg_type, cmsg_data in ancdata:
        if cmsg_level == socket.SOL_SOCKET and cmsg_type == socket.SCM_RIGHTS:
            fd_arr = array.array("i")
            usable = len(cmsg_data) - (len(cmsg_data) % fd_arr.itemsize)
            fd_arr.frombytes(cmsg_data[:usable])
            received_fds.extend(int(fd) for fd in fd_arr)

    # Set FD_CLOEXEC defensively on platforms without MSG_CMSG_CLOEXEC (e.g. macOS/BSD).
    if recv_flags == 0:
        try:
            for fd in received_fds:
                os.set_inheritable(fd, False)
        except OSError:
            _close_fd_list(received_fds)
            raise

    # Fail-closed on control buffer truncation.
    msg_ctrunc = getattr(socket, "MSG_CTRUNC", 0)
    if msg_ctrunc != 0 and (msg_flags & msg_ctrunc) != 0:
        _close_fd_list(received_fds)
        raise OSError(errno.EMSGSIZE, "SCM_RIGHTS control message truncated (MSG_CTRUNC)")

    if not chunk:
        _close_fd_list(received_fds)
        raise EOFError("Peer closed UDS before ShmHandshake")

    # Read any remaining bytes of the 48-byte header if stream-fragmented.
    buf = bytearray(chunk)
    try:
        while len(buf) < SHM_HANDSHAKE_BYTES:
            more = sock.recv(SHM_HANDSHAKE_BYTES - len(buf))
            if not more:
                raise EOFError("Truncated ShmHandshakeMsg before 48 bytes")
            buf.extend(more)
        msg = ShmHandshakeMsg.unpack(bytes(buf))
        if len(received_fds) != msg.fd_count:
            raise ValueError(
                f"ShmHandshake fd count mismatch: header={msg.fd_count}, scm_rights={len(received_fds)}"
            )
        peer_pid = _get_peer_pid_linux(sock)
        if verify_peer_pid and peer_pid is not None and msg.sender_pid != 0 and peer_pid != msg.sender_pid:
            raise PermissionError(
                f"ShmHandshake sender_pid ({msg.sender_pid}) != SO_PEERCRED pid ({peer_pid})"
            )
    except BaseException:
        _close_fd_list(received_fds)
        raise

    idx = 0
    req_shm_fd: Optional[int] = None
    resp_shm_fd: Optional[int] = None
    req_wake_fd: Optional[int] = None
    resp_wake_fd: Optional[int] = None

    if msg.flags & HandshakeFlag.REQ_SHM:
        req_shm_fd = received_fds[idx]
        idx += 1
    if msg.flags & HandshakeFlag.RESP_SHM:
        resp_shm_fd = received_fds[idx]
        idx += 1
    if msg.flags & HandshakeFlag.REQ_WAKE_FD:
        req_wake_fd = received_fds[idx]
        idx += 1
    if msg.flags & HandshakeFlag.RESP_WAKE_FD:
        resp_wake_fd = received_fds[idx]
        idx += 1

    return ShmHandshakeResult(
        msg=msg,
        req_shm_fd=req_shm_fd,
        resp_shm_fd=resp_shm_fd,
        req_wake_fd=req_wake_fd,
        resp_wake_fd=resp_wake_fd,
        peer_pid=peer_pid,
    )


# ---------------------------------------------------------------------------
# Event-Driven asyncio ShmRing Bridge
# ---------------------------------------------------------------------------

def _drain_wake_fd(fd: int) -> None:
    while True:
        try:
            data = os.read(fd, 64)
            if not data:
                break
        except BlockingIOError:
            break
        except OSError as exc:
            if exc.errno in (errno.EAGAIN, errno.EWOULDBLOCK, errno.EINTR):
                break
            break


class AsyncShmRing:
    """asyncio bridge over ``sluice._ipc_ext.ShmRing``.

    When constructed with a non-blocking ``wake_read_fd`` (e.g. Linux ``eventfd``
    or POSIX ``pipe`` read end registered via ``ring.set_wake_fds``), suspends
    with zero polling via ``loop.add_reader()``. Without a wake fd (or on Win32),
    falls back to ``asyncio.to_thread`` around ``wait_readable`` / ``wait_writable``.
    """

    def __init__(
        self,
        ring: Any,
        *,
        wake_read_fd: Optional[int] = None,
        wake_write_fd: Optional[int] = None,
        owns_wake_fds: bool = False,
        loop: Optional[asyncio.AbstractEventLoop] = None,
    ) -> None:
        if not HAS_IPC_EXT:
            raise ImportError("sluice._ipc_ext is not built (enable SLUICE_BUILD_PYTHON_IPC=ON)")
        self._ring = ring
        self._wake_read_fd = wake_read_fd
        self._wake_write_fd = wake_write_fd
        self._owns_wake_fds = owns_wake_fds
        self._loop = loop
        self._closed = False
        self._reader_installed = False
        self._waiter: Optional[asyncio.Future[None]] = None

        if wake_read_fd is not None and wake_read_fd >= 0:
            os.set_blocking(wake_read_fd, False)
        if wake_write_fd is not None and wake_write_fd >= 0:
            os.set_blocking(wake_write_fd, False)
        if (wake_write_fd is not None and wake_write_fd >= 0) or (
            wake_read_fd is not None and wake_read_fd >= 0
        ):
            self._ring.set_wake_fds(
                -1 if wake_write_fd is None else wake_write_fd,
                -1 if wake_read_fd is None else wake_read_fd,
            )

    @property
    def ring(self) -> Any:
        return self._ring

    @property
    def closed(self) -> bool:
        return self._closed or bool(self._ring.closed)

    def _get_loop(self) -> asyncio.AbstractEventLoop:
        if self._loop is None:
            self._loop = asyncio.get_running_loop()
        return self._loop

    def _ensure_reader(self) -> None:
        if self._reader_installed or self._wake_read_fd is None or self._wake_read_fd < 0:
            return
        if sys.platform == "win32":
            return
        loop = self._get_loop()
        loop.add_reader(self._wake_read_fd, self._on_wake_readable)
        self._reader_installed = True

    def _on_wake_readable(self) -> None:
        if self._wake_read_fd is not None and self._wake_read_fd >= 0:
            _drain_wake_fd(self._wake_read_fd)
        fut = self._waiter
        if fut is not None and not fut.done():
            fut.set_result(None)

    async def _wait_event(self, timeout: Optional[float]) -> bool:
        self._ensure_reader()
        loop = self._get_loop()
        fut: asyncio.Future[None] = loop.create_future()
        self._waiter = fut
        try:
            if timeout is None:
                await fut
            else:
                await asyncio.wait_for(fut, timeout=timeout)
            return True
        except asyncio.TimeoutError:
            return False
        finally:
            if self._waiter is fut:
                self._waiter = None

    async def peek(self, *, timeout: Optional[float] = None) -> Any:
        """Asynchronously wait for and return the next zero-copy ``FrameView``."""
        deadline = None if timeout is None else (self._get_loop().time() + timeout)
        while True:
            view = self._ring.try_peek()
            if view is not None:
                return view
            if self._wake_read_fd is not None and self._wake_read_fd >= 0 and sys.platform != "win32":
                remaining = None if deadline is None else max(0.0, deadline - self._get_loop().time())
                if remaining is not None and remaining <= 0.0:
                    raise TimeoutError("AsyncShmRing.peek timed out")
                woke = await self._wait_event(remaining)
                if not woke:
                    view = self._ring.try_peek()
                    if view is not None:
                        return view
                    raise TimeoutError("AsyncShmRing.peek timed out")
            else:
                remaining_ns = 0
                if deadline is not None:
                    rem_s = deadline - self._get_loop().time()
                    if rem_s <= 0.0:
                        raise TimeoutError("AsyncShmRing.peek timed out")
                    remaining_ns = max(1, int(rem_s * 1_000_000_000))
                ok = await asyncio.to_thread(self._ring.wait_readable, remaining_ns)
                if not ok:
                    raise TimeoutError("AsyncShmRing.peek timed out")

    async def reserve(
        self,
        length: int,
        *,
        user_flags: int = 0,
        timeout: Optional[float] = None,
    ) -> Any:
        """Asynchronously wait for and return a zero-copy writable ``Reservation``."""
        deadline = None if timeout is None else (self._get_loop().time() + timeout)
        min_free = ((length + 7) & ~7) + 8
        while True:
            res = self._ring.try_reserve(length, user_flags)
            if res is not None:
                return res
            if self._wake_read_fd is not None and self._wake_read_fd >= 0 and sys.platform != "win32":
                remaining = None if deadline is None else max(0.0, deadline - self._get_loop().time())
                if remaining is not None and remaining <= 0.0:
                    raise TimeoutError("AsyncShmRing.reserve timed out")
                woke = await self._wait_event(remaining)
                if not woke:
                    res = self._ring.try_reserve(length, user_flags)
                    if res is not None:
                        return res
                    raise TimeoutError("AsyncShmRing.reserve timed out")
            else:
                remaining_ns = 0
                if deadline is not None:
                    rem_s = deadline - self._get_loop().time()
                    if rem_s <= 0.0:
                        raise TimeoutError("AsyncShmRing.reserve timed out")
                    remaining_ns = max(1, int(rem_s * 1_000_000_000))
                ok = await asyncio.to_thread(self._ring.wait_writable, min_free, remaining_ns)
                if not ok:
                    raise TimeoutError("AsyncShmRing.reserve timed out")

    @asynccontextmanager
    async def reserve_ctx(
        self,
        length: int,
        *,
        user_flags: int = 0,
        timeout: Optional[float] = None,
    ) -> AsyncIterator[Any]:
        res = await self.reserve(length, user_flags=user_flags, timeout=timeout)
        with res as buf:
            yield buf

    @asynccontextmanager
    async def peek_ctx(self, *, timeout: Optional[float] = None) -> AsyncIterator[Any]:
        view = await self.peek(timeout=timeout)
        with view as fv:
            yield fv

    def close(self) -> None:
        if self._closed:
            return
        self._closed = True
        if self._reader_installed and self._loop is not None and self._wake_read_fd is not None:
            try:
                self._loop.remove_reader(self._wake_read_fd)
            except Exception:
                pass
            self._reader_installed = False
        fut = self._waiter
        self._waiter = None
        if fut is not None and not fut.done():
            fut.cancel()
        if self._owns_wake_fds:
            try:
                if not self._ring.closed:
                    self._ring.set_wake_fds(-1, -1)
            except Exception:
                pass
            unique_fds = {
                fd
                for fd in (self._wake_read_fd, self._wake_write_fd)
                if fd is not None and fd >= 0
            }
            self._wake_read_fd = None
            self._wake_write_fd = None
            for fd in unique_fds:
                try:
                    os.close(fd)
                except OSError:
                    pass

    async def __aenter__(self) -> AsyncShmRing:
        return self

    async def __aexit__(
        self,
        exc_type: Optional[type[BaseException]],
        exc: Optional[BaseException],
        tb: Optional[TracebackType],
    ) -> None:
        self.close()


__all__ = [
    "AsyncShmRing",
    "BUF_DESC_BYTES",
    "FrameView",
    "HAS_IPC_EXT",
    "HandshakeFlag",
    "IpcFlag",
    "IpcRole",
    "LivenessFlag",
    "Reservation",
    "SHM_HANDSHAKE_BYTES",
    "SHM_HANDSHAKE_MAGIC",
    "SHM_HANDSHAKE_VERSION",
    "ShmHandshakeMsg",
    "ShmHandshakeResult",
    "ShmOpenMode",
    "ShmRegion",
    "ShmRing",
    "ShmShardedChannel",
    "ShmSlabPool",
    "SlabBufFlag",
    "SlabBuffer",
    "SlabTensorView",
    "ipc_abi_version",
    "ipc_required_bytes",
    "ipc_slab_required_bytes",
    "recv_shm_handshake",
    "send_shm_handshake",
]
