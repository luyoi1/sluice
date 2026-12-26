from __future__ import annotations

import asyncio
from contextlib import AbstractAsyncContextManager
from types import TracebackType
from typing import Any, Callable, Mapping, Optional

from . import (
    ByteGate,
    CompletionQueue,
    CqEventKind as CqEventKind,
    Engine,
    Lease,
    OrderedCommitter,
    Permit,
    ResourceLane,
    TaskGroup,
)

__all__ = ["AsyncCompletionQueue", "CqEventKind"]

class AsyncCompletionQueue:
    def __init__(
        self,
        loop: Optional[asyncio.AbstractEventLoop] = None,
        *,
        on_event: Optional[Callable[[Mapping[str, Any]], None]] = None,
    ) -> None: ...
    @property
    def cq(self) -> CompletionQueue: ...
    @property
    def closed(self) -> bool: ...
    def fileno(self) -> int: ...
    def stats(self) -> dict[str, int]: ...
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
    async def sleep_ms(
        self, engine: Engine, delay_ms: int, *, trace_id: int = 0
    ) -> None: ...
    async def sleep_until_ns(
        self, engine: Engine, deadline_abs_ns: int, *, trace_id: int = 0
    ) -> None: ...
    async def wait_group_drained(self, group: TaskGroup) -> int: ...
    async def watch_committer_window(
        self, committer: OrderedCommitter, target_ordinal: int
    ) -> None: ...
    async def wait_committer_window(
        self, committer: OrderedCommitter, target_ordinal: int
    ) -> None: ...
    def close(self) -> None: ...
    async def __aenter__(self) -> AsyncCompletionQueue: ...
    async def __aexit__(
        self,
        exc_type: Optional[type[BaseException]],
        exc: Optional[BaseException],
        tb: Optional[TracebackType],
    ) -> None: ...
