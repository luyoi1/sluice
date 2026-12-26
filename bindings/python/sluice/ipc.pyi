from __future__ import annotations

import asyncio
from contextlib import AbstractAsyncContextManager
from dataclasses import dataclass
from enum import IntEnum, IntFlag
import socket
from types import TracebackType
from typing import Optional

from ._ipc_ext import (
    FrameView as FrameView,
    IpcSlabStatsDict as IpcSlabStatsDict,
    IpcStatsDict as IpcStatsDict,
    Reservation as Reservation,
    ShmRegion as ShmRegion,
    ShmRing as ShmRing,
    ShmShardedChannel as ShmShardedChannel,
    ShmSlabPool as ShmSlabPool,
    SlabBuffer as SlabBuffer,
    SlabTensorView as SlabTensorView,
)

HAS_IPC_EXT: bool

BUF_DESC_BYTES: int
SHM_HANDSHAKE_MAGIC: int
SHM_HANDSHAKE_VERSION: int
SHM_HANDSHAKE_BYTES: int

class IpcRole(IntEnum):
    PRODUCER = 0
    CONSUMER = 1

class ShmOpenMode(IntEnum):
    CREATE_EXCL = 0
    CREATE_OR_OPEN = 1
    OPEN_EXISTING = 2

class IpcFlag(IntFlag):
    INITIALIZED = 1
    SHARED_FUTEX = 2
    PEER_LIVENESS = 4
    EVENTFD_WAKE = 8
    URING_FUTEX = 16

class SlabBufFlag(IntFlag):
    READONLY = 1
    DLPACK_TENSOR = 2
    ARROW_IPC = 4

class LivenessFlag(IntFlag):
    PRODUCER_REGISTERED = 1
    CONSUMER_REGISTERED = 2
    PRODUCER_DEAD = 4
    CONSUMER_DEAD = 8

class HandshakeFlag(IntFlag):
    REQ_SHM = 1
    RESP_SHM = 2
    REQ_WAKE_FD = 4
    RESP_WAKE_FD = 8
    LIVENESS = 16

def ipc_abi_version() -> int: ...
def ipc_required_bytes(data_capacity: int) -> int: ...
def ipc_slab_required_bytes(slot_bytes: int, slot_count: int) -> int: ...

@dataclass(frozen=True)
class ShmHandshakeMsg:
    flags: HandshakeFlag
    fd_count: int
    req_region_bytes: int
    resp_region_bytes: int
    sender_pid: int

    def pack(self) -> bytes: ...
    @classmethod
    def unpack(cls, data: bytes) -> ShmHandshakeMsg: ...

@dataclass
class ShmHandshakeResult:
    msg: ShmHandshakeMsg
    req_shm_fd: Optional[int] = None
    resp_shm_fd: Optional[int] = None
    req_wake_fd: Optional[int] = None
    resp_wake_fd: Optional[int] = None
    peer_pid: Optional[int] = None

    def close_fds(self) -> None: ...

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
) -> ShmHandshakeMsg: ...

def recv_shm_handshake(
    sock: socket.socket,
    *,
    verify_peer_pid: bool = True,
) -> ShmHandshakeResult: ...

class AsyncShmRing:
    def __init__(
        self,
        ring: ShmRing,
        *,
        wake_read_fd: Optional[int] = None,
        wake_write_fd: Optional[int] = None,
        owns_wake_fds: bool = False,
        loop: Optional[asyncio.AbstractEventLoop] = None,
    ) -> None: ...
    @property
    def ring(self) -> ShmRing: ...
    @property
    def closed(self) -> bool: ...
    async def peek(self, *, timeout: Optional[float] = None) -> FrameView: ...
    async def reserve(
        self,
        length: int,
        *,
        user_flags: int = 0,
        timeout: Optional[float] = None,
    ) -> Reservation: ...
    def reserve_ctx(
        self,
        length: int,
        *,
        user_flags: int = 0,
        timeout: Optional[float] = None,
    ) -> AbstractAsyncContextManager[Reservation]: ...
    def peek_ctx(
        self,
        *,
        timeout: Optional[float] = None,
    ) -> AbstractAsyncContextManager[FrameView]: ...
    def close(self) -> None: ...
    async def __aenter__(self) -> AsyncShmRing: ...
    async def __aexit__(
        self,
        exc_type: Optional[type[BaseException]],
        exc: Optional[BaseException],
        tb: Optional[TracebackType],
    ) -> None: ...
