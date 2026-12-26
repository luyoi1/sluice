from __future__ import annotations

from contextlib import AbstractAsyncContextManager
from types import TracebackType
from typing import Literal, Optional

from . import (
    ByteGate,
    Engine,
    Lease,
    OrderedCommitter,
    Permit,
    ResourceLane,
    TaskGroup,
)
from ._ipc_ext import FrameView, Reservation, ShmRing

BackendName = Literal["asyncio", "trio"]

def detect_async_backend() -> BackendName: ...

class AnyioCompletionQueue:
    def __init__(self, *, backend: Optional[BackendName] = None) -> None: ...
    @property
    def backend(self) -> BackendName: ...
    @property
    def closed(self) -> bool: ...
    async def acquire_lease(
        self,
        gate: ByteGate,
        est_bytes: int,
        *,
        cls: int = ...,
        ordinal: int = 0,
        priority_key: int = ...,
        queue_deadline_ms: int = 0,
        trace_id: int = 0,
        group: Optional[TaskGroup] = None,
    ) -> Lease: ...
    async def acquire_permit(
        self,
        lane: ResourceLane,
        *,
        cls: int = ...,
        ordinal: int = 0,
        priority_key: int = ...,
        queue_deadline_ms: int = 0,
        trace_id: int = 0,
        group: Optional[TaskGroup] = None,
    ) -> Permit: ...
    def lease(
        self,
        gate: ByteGate,
        est_bytes: int,
        *,
        cls: int = ...,
        ordinal: int = 0,
        priority_key: int = ...,
        queue_deadline_ms: int = 0,
        trace_id: int = 0,
        group: Optional[TaskGroup] = None,
    ) -> AbstractAsyncContextManager[Lease]: ...
    def permit(
        self,
        lane: ResourceLane,
        *,
        cls: int = ...,
        ordinal: int = 0,
        priority_key: int = ...,
        queue_deadline_ms: int = 0,
        trace_id: int = 0,
        group: Optional[TaskGroup] = None,
    ) -> AbstractAsyncContextManager[Permit]: ...
    async def sleep_ms(self, engine: Engine, delay_ms: int) -> None: ...
    async def sleep_until_ns(self, engine: Engine, deadline_ns: int) -> None: ...
    async def wait_group_drained(self, group: TaskGroup) -> int: ...
    async def watch_committer_window(
        self,
        committer: OrderedCommitter,
        min_free_slots: int = 0,
        target_commit_ord: int = 0,
        *,
        watch_next_advance: bool = False,
    ) -> tuple[int, int]: ...
    def close(self) -> None: ...
    async def __aenter__(self) -> AnyioCompletionQueue: ...
    async def __aexit__(
        self,
        exc_type: Optional[type[BaseException]],
        exc: Optional[BaseException],
        tb: Optional[TracebackType],
    ) -> None: ...

class AnyioShmRing:
    def __init__(
        self,
        ring: ShmRing,
        *,
        wake_read_fd: Optional[int] = None,
        wake_write_fd: Optional[int] = None,
        owns_wake_fds: bool = False,
        backend: Optional[BackendName] = None,
    ) -> None: ...
    @property
    def backend(self) -> BackendName: ...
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
    async def __aenter__(self) -> AnyioShmRing: ...
    async def __aexit__(
        self,
        exc_type: Optional[type[BaseException]],
        exc: Optional[BaseException],
        tb: Optional[TracebackType],
    ) -> None: ...
