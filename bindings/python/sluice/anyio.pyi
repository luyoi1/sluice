from __future__ import annotations

from contextlib import AbstractAsyncContextManager
from types import TracebackType
from typing import Literal, Optional

from . import ByteGate, Lease, Permit, ResourceLane, TaskGroup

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
    def close(self) -> None: ...
    async def __aenter__(self) -> AnyioCompletionQueue: ...
    async def __aexit__(
        self,
        exc_type: Optional[type[BaseException]],
        exc: Optional[BaseException],
        tb: Optional[TracebackType],
    ) -> None: ...
