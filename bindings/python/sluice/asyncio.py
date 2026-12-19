"""asyncio CompletionQueue bridge for Sluice (zero-leak cancel-vs-grant & Lifetime C)."""

from __future__ import annotations

import asyncio
from typing import Any, Callable, Optional

from . import (
    ByteGate,
    CompletionQueue,
    CqEventKind,
    CqFlag,
    Engine,
    ErrCode,
    LaneClass,
    Lease,
    Permit,
    ResourceLane,
    SLC_LANE_PRIO_DEFAULT,
    SluiceBusyError,
    SluiceCancelledError,
    SluiceDeadlineExceededError,
    SluiceEngineClosingError,
    SluiceError,
    SluiceForkPoisonedError,
    SluiceOverBudgetError,
    SluiceOverloadedError,
    SluiceTimeoutError,
    SluiceWouldDeadlockError,
    Timer,
    TimerArmMode,
    err_str,
)

# Must match PY_CQ_INTERNAL_FENCE_TAG in src/_sluice_internal.h.
_INTERNAL_FENCE_TAG = 0xFFFFFFFFFFFFFFFE

_ERR_CODE_MAP: dict[int, type[SluiceError]] = {
    int(ErrCode.BUSY): SluiceBusyError,
    int(ErrCode.CANCELLED): SluiceCancelledError,
    int(ErrCode.TIMEOUT): SluiceTimeoutError,
    int(ErrCode.OVER_BUDGET): SluiceOverBudgetError,
    int(ErrCode.ENGINE_CLOSING): SluiceEngineClosingError,
    int(ErrCode.OVERLOADED): SluiceOverloadedError,
    int(ErrCode.DEADLINE_EXCEEDED): SluiceDeadlineExceededError,
    int(ErrCode.FORK_POISONED): SluiceForkPoisonedError,
    int(ErrCode.WOULD_DEADLOCK): SluiceWouldDeadlockError,
}


def _make_error(code: int) -> SluiceError:
    cls = _ERR_CODE_MAP.get(code, SluiceError)
    exc = cls(f"{err_str(code)} ({code})")
    exc.code = code
    return exc


class AsyncCompletionQueue:
    """Binds a Sluice CompletionQueue wake fd to an asyncio event loop."""

    def __init__(
        self,
        loop: Optional[asyncio.AbstractEventLoop] = None,
        *,
        on_event: Optional[Callable[[dict[str, Any]], None]] = None,
    ) -> None:
        self._loop = loop if loop is not None else asyncio.get_running_loop()
        self._cq = CompletionQueue()
        self._rfd = self._cq.fileno()
        self._on_event = on_event
        self._inflight: dict[int, tuple[Any, asyncio.Future[Any], Any, str]] = {}
        self._next_op_id = 1
        self._reader_installed = False
        self._closed = False
        self._loop.add_reader(self._rfd, self._on_readable)
        self._reader_installed = True

    @property
    def cq(self) -> CompletionQueue:
        return self._cq

    @property
    def closed(self) -> bool:
        return self._closed

    def fileno(self) -> int:
        return self._cq.fileno()

    def stats(self) -> dict[str, int]:
        return self._cq.stats()

    def _alloc_op_id(self) -> int:
        op_id = self._next_op_id
        if op_id == _INTERNAL_FENCE_TAG or op_id == 0:
            op_id = 1
        self._next_op_id = (op_id + 1) & 0xFFFFFFFFFFFFFFFF
        if self._next_op_id == 0 or self._next_op_id == _INTERNAL_FENCE_TAG:
            self._next_op_id = 1
        return op_id

    def _register_op(
        self, box: Any, target: Any, kind_tag: str
    ) -> asyncio.Future[Any]:
        op_id = box.op_id
        fut: asyncio.Future[Any] = self._loop.create_future()
        self._inflight[op_id] = (box, fut, target, kind_tag)

        def _on_done(done_fut: asyncio.Future[Any]) -> None:
            if done_fut.cancelled():
                entry = self._inflight.get(op_id)
                if entry is not None:
                    # Keep box pinned in _inflight until slc_cq_drain() pops its event.
                    entry[0].cancel()

        fut.add_done_callback(_on_done)
        return fut

    def _drain_and_dispatch(self) -> None:
        while True:
            events, flags = self._cq.drain(64)
            for ev in events:
                tag = ev["user_tag"]
                entry = self._inflight.pop(tag, None)
                if entry is not None:
                    _box, fut, target, kind_tag = entry
                    op_ec = ev["op_ec"]
                    if op_ec == int(ErrCode.OK):
                        resource: Any = None
                        if kind_tag == "gate":
                            resource = target._wrap_lease(ev["lease"])
                        elif kind_tag == "lane":
                            resource = target._wrap_permit(ev["lease"], ev["permit_id"])
                        if fut.done():
                            # Cancel-vs-grant race: release immediately (0 leaks).
                            if resource is not None:
                                resource.release()
                        else:
                            fut.set_result(resource)
                    else:
                        if not fut.done():
                            fut.set_exception(_make_error(op_ec))
                elif self._on_event is not None:
                    self._on_event(ev)
            if not events and (flags & int(CqFlag.MORE)) == 0:
                break

    def _on_readable(self) -> None:
        if self._closed or self._cq.closed:
            return
        self._drain_and_dispatch()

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
    ) -> Lease:
        op_id = self._alloc_op_id()
        lease, box = gate._acquire_async_cq(
            est_bytes,
            self._cq,
            op_id,
            int(cls),
            int(ordinal),
            int(priority_key),
            int(queue_deadline_ms),
            int(trace_id),
        )
        if lease is not None:
            return lease
        fut = self._register_op(box, gate, "gate")
        return await fut

    async def acquire_permit(
        self,
        lane: ResourceLane,
        *,
        cls: int = LaneClass.FAST,
        ordinal: int = 0,
        priority_key: int = SLC_LANE_PRIO_DEFAULT,
        queue_deadline_ms: int = 0,
        trace_id: int = 0,
    ) -> Permit:
        op_id = self._alloc_op_id()
        permit, box = lane._acquire_permit_async_cq(
            self._cq,
            op_id,
            int(cls),
            int(ordinal),
            int(priority_key),
            int(queue_deadline_ms),
            int(trace_id),
        )
        if permit is not None:
            return permit
        fut = self._register_op(box, lane, "lane")
        return await fut

    async def sleep_ms(
        self, engine: Engine, delay_ms: int, *, trace_id: int = 0
    ) -> None:
        op_id = self._alloc_op_id()
        box = Timer._arm_op_cq(
            engine,
            self._cq,
            int(delay_ms),
            int(TimerArmMode.RELATIVE_MS),
            op_id,
            int(trace_id),
        )
        fut = self._register_op(box, engine, "timer")
        await fut

    async def sleep_until_ns(
        self, engine: Engine, deadline_abs_ns: int, *, trace_id: int = 0
    ) -> None:
        op_id = self._alloc_op_id()
        box = Timer._arm_op_cq(
            engine,
            self._cq,
            int(deadline_abs_ns),
            int(TimerArmMode.ABSOLUTE_NS),
            op_id,
            int(trace_id),
        )
        fut = self._register_op(box, engine, "timer")
        await fut

    def close(self) -> None:
        """Lifetime C teardown: cancel -> remove_reader -> slc_cq_close -> drain -> destroy."""
        if self._closed:
            return
        # 1. Cancel all remaining in-flight ops.
        for box, fut, _target, _kind in list(self._inflight.values()):
            box.cancel()
            if not fut.done():
                fut.cancel()
        # 2. Remove reader before closing wake fds.
        if self._reader_installed:
            try:
                if not self._loop.is_closed():
                    self._loop.remove_reader(self._rfd)
            finally:
                self._reader_installed = False
        # 3. Block new bindings/posts.
        self._cq.begin_close()
        # 4. Drain all remaining events (releasing any raced grants & freeing fences).
        self._drain_and_dispatch()
        # 5. Verify slc_cq_destroy == SLC_OK before releasing wake_ctx/fds (Lifetime C).
        self._cq.close()
        self._closed = True

    async def __aenter__(self) -> AsyncCompletionQueue:
        return self

    async def __aexit__(self, exc_type: Any, exc: Any, tb: Any) -> None:
        self.close()


__all__ = ["AsyncCompletionQueue", "CqEventKind"]
