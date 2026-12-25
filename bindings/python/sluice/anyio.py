"""Zero-dependency AnyIO-compatible adapter for Sluice CompletionQueue & ShmRing.

Automatically detects the active async backend (``asyncio`` vs ``trio``) at runtime
without requiring ``anyio``, ``sniffio``, or ``trio`` as installation dependencies:
  - Under ``asyncio``: delegates directly to ``sluice.asyncio.AsyncCompletionQueue``
    / ``sluice.ipc.AsyncShmRing`` (zero-polling ``loop.add_reader``).
  - Under ``trio``: uses ``trio.lowlevel.wait_readable(fd)`` directly on the native
    Sluice CQ wake file descriptor via a single-reader gate (zero threads, zero polling).
"""

from __future__ import annotations

import asyncio
from contextlib import asynccontextmanager
import sys
from types import TracebackType
from typing import Any, AsyncIterator, Literal, Optional

from . import (
    ByteGate,
    CompletionQueue,
    CqFlag,
    ErrCode,
    LaneClass,
    Lease,
    Permit,
    ResourceLane,
    SLC_LANE_PRIO_DEFAULT,
    SluiceEngineClosingError,
    TaskGroup,
)
from .asyncio import AsyncCompletionQueue, _make_error

BackendName = Literal["asyncio", "trio"]


def detect_async_backend() -> BackendName:
    """Detect whether the current coroutine runs under ``asyncio`` or ``trio``."""
    try:
        asyncio.get_running_loop()
        return "asyncio"
    except RuntimeError:
        pass

    trio_mod = sys.modules.get("trio")
    if trio_mod is not None:
        lowlevel = getattr(trio_mod, "lowlevel", None)
        current_task = getattr(lowlevel, "current_task", None)
        if callable(current_task):
            try:
                current_task()
                return "trio"
            except RuntimeError:
                pass

    sniffio_mod = sys.modules.get("sniffio")
    if sniffio_mod is not None:
        fn = getattr(sniffio_mod, "current_async_library", None)
        if callable(fn):
            lib = str(fn())
            if lib == "trio":
                return "trio"
            if lib == "asyncio":
                return "asyncio"

    raise RuntimeError("No active asyncio or trio event loop detected")


class AnyioCompletionQueue:
    """Backend-agnostic async bridge over Sluice ``CompletionQueue`` (asyncio + trio).

    Zero third-party runtime dependencies: accesses ``trio`` lazily via
    ``sys.modules`` only when running inside a ``trio`` task.
    """

    def __init__(self, *, backend: Optional[BackendName] = None) -> None:
        self._backend: BackendName = backend if backend is not None else detect_async_backend()
        self._asyncio_cq: Optional[AsyncCompletionQueue] = None
        self._trio_cq: Optional[CompletionQueue] = None
        self._trio_inflight: dict[int, tuple[Any, Any, str, Any]] = {}
        self._trio_cancelled: dict[int, tuple[Any, Any, str]] = {}
        self._trio_results: dict[int, tuple[Optional[Any], Optional[BaseException]]] = {}
        self._trio_reader_done_ev: Optional[Any] = None
        self._next_tag: int = 1
        self._closed: bool = False

        if self._backend == "asyncio":
            self._asyncio_cq = AsyncCompletionQueue()
        elif self._backend == "trio":
            self._trio_cq = CompletionQueue()
        else:
            raise ValueError(f"Unsupported async backend: {self._backend!r}")

    @property
    def backend(self) -> BackendName:
        return self._backend

    @property
    def closed(self) -> bool:
        return self._closed

    def _alloc_tag(self) -> int:
        tag = 0x534C000000000000 | (self._next_tag & 0x0000FFFFFFFFFFFF)
        self._next_tag += 1
        return tag

    def _trio_drain_and_dispatch(self, *, drain_until_empty: bool = False) -> None:
        """Drain CQ and wake every matching in-flight Trio waiter (zero dropped events)."""
        assert self._trio_cq is not None
        while True:
            events, flags = self._trio_cq.drain(64)
            for ev in events:
                tag = int(ev["user_tag"])
                ec = int(ev["op_ec"])
                entry = self._trio_inflight.pop(tag, None)
                if entry is not None:
                    _box, target, kind, ev_obj = entry
                    if ec != int(ErrCode.OK):
                        self._trio_results[tag] = (None, _make_error(ec))
                    elif kind == "gate":
                        self._trio_results[tag] = (target._wrap_lease(ev["lease"]), None)
                    elif kind == "lane":
                        self._trio_results[tag] = (
                            target._wrap_permit(ev["lease"], ev["permit_id"]),
                            None,
                        )
                    else:
                        self._trio_results[tag] = (None, None)
                    ev_obj.set()
                    continue
                cancelled = self._trio_cancelled.pop(tag, None)
                if cancelled is not None and ec == int(ErrCode.OK):
                    # Cancel-vs-grant race: release immediately (0 leaks).
                    _box, target, kind = cancelled
                    if kind == "gate":
                        target._wrap_lease(ev["lease"]).release()
                    elif kind == "lane":
                        target._wrap_permit(ev["lease"], ev["permit_id"]).release()
            if drain_until_empty:
                if not events and (flags & int(CqFlag.MORE | CqFlag.TRANSIENT_EMPTY)) == 0:
                    break
            elif not events and (flags & int(CqFlag.MORE)) == 0:
                break

    async def _trio_await_op(self, box: Any, target: Any, kind: str) -> Any:
        trio = sys.modules["trio"]
        assert self._trio_cq is not None
        op_id = int(box.op_id)
        done_ev = trio.Event()
        self._trio_inflight[op_id] = (box, target, kind, done_ev)
        try:
            while not done_ev.is_set():
                self._trio_drain_and_dispatch()
                if done_ev.is_set():
                    break
                reader_ev = self._trio_reader_done_ev
                if reader_ev is None:
                    # Single-reader gate: at most one task awaits wait_readable(fd) (0 BusyResourceError).
                    my_reader_ev = trio.Event()
                    self._trio_reader_done_ev = my_reader_ev
                    try:
                        await trio.lowlevel.wait_readable(self._trio_cq.fileno())
                        self._trio_drain_and_dispatch()
                    finally:
                        self._trio_reader_done_ev = None
                        my_reader_ev.set()
                else:
                    # Wake as soon as active reader drains or exits so another task can elect as reader.
                    await reader_ev.wait()
            res, err = self._trio_results.pop(op_id, (None, None))
            if err is not None:
                raise err
            return res
        except BaseException:
            still_inflight = self._trio_inflight.pop(op_id, None) is not None
            res, err = self._trio_results.pop(op_id, (None, None))
            if res is not None:
                res.release()
            elif still_inflight and err is None:
                # Keep box pinned until CQ drain pops the cancellation/grant event.
                self._trio_cancelled[op_id] = (box, target, kind)
                try:
                    box.cancel()
                except SluiceEngineClosingError:
                    pass
            if self._trio_cq is not None and not self._trio_cq.closed:
                self._trio_drain_and_dispatch()
            raise

    async def acquire_lease(
        self,
        gate: ByteGate,
        est_bytes: int,
        *,
        cls: int = LaneClass.FAST,
        ordinal: int = 0,
        priority_key: int = SLC_LANE_PRIO_DEFAULT,
        queue_deadline_ms: int = 0,
        trace_id: int = 0,
        group: Optional[TaskGroup] = None,
    ) -> Lease:
        if self._asyncio_cq is not None:
            return await self._asyncio_cq.acquire_lease(
                gate,
                est_bytes,
                cls=cls,
                ordinal=ordinal,
                priority_key=priority_key,
                queue_deadline_ms=queue_deadline_ms,
                trace_id=trace_id,
                group=group,
            )
        assert self._trio_cq is not None
        op_id = self._alloc_tag()
        lease, box = gate._acquire_async_cq(
            est_bytes,
            self._trio_cq,
            op_id,
            int(cls),
            int(ordinal),
            int(priority_key),
            int(queue_deadline_ms),
            int(trace_id),
            group,
        )
        if lease is not None:
            return lease
        assert box is not None
        result: Lease = await self._trio_await_op(box, gate, "gate")
        return result

    async def acquire_permit(
        self,
        lane: ResourceLane,
        *,
        cls: int = LaneClass.FAST,
        ordinal: int = 0,
        priority_key: int = SLC_LANE_PRIO_DEFAULT,
        queue_deadline_ms: int = 0,
        trace_id: int = 0,
        group: Optional[TaskGroup] = None,
    ) -> Permit:
        if self._asyncio_cq is not None:
            return await self._asyncio_cq.acquire_permit(
                lane,
                cls=cls,
                ordinal=ordinal,
                priority_key=priority_key,
                queue_deadline_ms=queue_deadline_ms,
                trace_id=trace_id,
                group=group,
            )
        assert self._trio_cq is not None
        op_id = self._alloc_tag()
        permit, box = lane._acquire_permit_async_cq(
            self._trio_cq,
            op_id,
            int(cls),
            int(ordinal),
            int(priority_key),
            int(queue_deadline_ms),
            int(trace_id),
            group,
        )
        if permit is not None:
            return permit
        assert box is not None
        result: Permit = await self._trio_await_op(box, lane, "lane")
        return result

    @asynccontextmanager
    async def lease(
        self,
        gate: ByteGate,
        est_bytes: int,
        *,
        cls: int = LaneClass.FAST,
        ordinal: int = 0,
        priority_key: int = SLC_LANE_PRIO_DEFAULT,
        queue_deadline_ms: int = 0,
        trace_id: int = 0,
        group: Optional[TaskGroup] = None,
    ) -> AsyncIterator[Lease]:
        acquired = await self.acquire_lease(
            gate,
            est_bytes,
            cls=cls,
            ordinal=ordinal,
            priority_key=priority_key,
            queue_deadline_ms=queue_deadline_ms,
            trace_id=trace_id,
            group=group,
        )
        try:
            yield acquired
        finally:
            acquired.release()

    @asynccontextmanager
    async def permit(
        self,
        lane: ResourceLane,
        *,
        cls: int = LaneClass.FAST,
        ordinal: int = 0,
        priority_key: int = SLC_LANE_PRIO_DEFAULT,
        queue_deadline_ms: int = 0,
        trace_id: int = 0,
        group: Optional[TaskGroup] = None,
    ) -> AsyncIterator[Permit]:
        acquired = await self.acquire_permit(
            lane,
            cls=cls,
            ordinal=ordinal,
            priority_key=priority_key,
            queue_deadline_ms=queue_deadline_ms,
            trace_id=trace_id,
            group=group,
        )
        try:
            yield acquired
        finally:
            acquired.release()

    def close(self) -> None:
        if self._closed:
            return
        self._closed = True
        if self._asyncio_cq is not None:
            self._asyncio_cq.close()
            self._asyncio_cq = None
        if self._trio_cq is not None:
            for tag, (box, target, kind, ev_obj) in list(self._trio_inflight.items()):
                self._trio_inflight.pop(tag, None)
                self._trio_cancelled[tag] = (box, target, kind)
                if box is not None:
                    try:
                        box.cancel()
                    except SluiceEngineClosingError:
                        pass
                ev_obj.set()
            self._trio_cq.begin_close()
            self._trio_drain_and_dispatch(drain_until_empty=True)
            for res, _err in self._trio_results.values():
                if res is not None:
                    res.release()
            self._trio_results.clear()
            self._trio_inflight.clear()
            self._trio_cancelled.clear()
            self._trio_cq.close()
            self._trio_cq = None

    async def __aenter__(self) -> AnyioCompletionQueue:
        return self

    async def __aexit__(
        self,
        exc_type: Optional[type[BaseException]],
        exc: Optional[BaseException],
        tb: Optional[TracebackType],
    ) -> None:
        self.close()


__all__ = ["AnyioCompletionQueue", "BackendName", "detect_async_backend"]
