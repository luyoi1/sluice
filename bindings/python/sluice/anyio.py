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
import os
import sys
import time
from types import TracebackType
from typing import Any, AsyncIterator, Literal, Optional

from . import (
    ByteGate,
    CompletionQueue,
    CqFlag,
    Engine,
    ErrCode,
    LaneClass,
    Lease,
    OrderedCommitter,
    Permit,
    ResourceLane,
    SLC_COMMITTER_WATCH_NEXT_ADVANCE,
    SLC_LANE_PRIO_DEFAULT,
    SluiceEngineClosingError,
    TaskGroup,
    Timer,
    TimerArmMode,
)
from .asyncio import AsyncCompletionQueue, _make_error
from .ipc import AsyncShmRing, HAS_IPC_EXT, _drain_wake_fd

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


class _TrioCommitterWatchBox:
    """Generational-token cancel adapter for OrderedCommitter.watch_window_ex under trio."""

    __slots__ = ("op_id", "_committer", "_token")

    def __init__(self, op_id: int, committer: OrderedCommitter, token: int) -> None:
        self.op_id = op_id
        self._committer = committer
        self._token = token

    def cancel(self) -> bool:
        if self._committer.closed:
            return False
        cancel_fn = getattr(self._committer, "cancel_window_watch", None)
        if not callable(cancel_fn):
            cancel_fn = getattr(self._committer, "_cancel_window_watch", None)
        if not callable(cancel_fn):
            return False
        try:
            return bool(cancel_fn(self._token))
        except SluiceEngineClosingError:
            return False


class _TrioTagBox:
    """Lightweight op_id holder for one-shot notifications without a native cancel handle."""

    __slots__ = ("op_id",)

    def __init__(self, op_id: int) -> None:
        self.op_id = op_id

    def cancel(self) -> bool:
        return False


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
                    if kind == "group":
                        self._trio_results[tag] = (ec, None)
                    elif ec != int(ErrCode.OK):
                        self._trio_results[tag] = (None, _make_error(ec))
                    elif kind == "gate":
                        self._trio_results[tag] = (target._wrap_lease(ev["lease"]), None)
                    elif kind == "lane":
                        self._trio_results[tag] = (
                            target._wrap_permit(ev["lease"], ev["permit_id"]),
                            None,
                        )
                    else:
                        # "timer", "committer", etc.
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
            if res is not None and kind in ("gate", "lane"):
                res.release()
            elif still_inflight and err is None:
                if kind == "committer":
                    cancelled_before_fire = False
                    try:
                        cancelled_before_fire = bool(box.cancel())
                    except SluiceEngineClosingError:
                        cancelled_before_fire = True
                    if not cancelled_before_fire:
                        self._trio_cancelled[op_id] = (box, target, kind)
                else:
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

    async def sleep_ms(self, engine: Engine, delay_ms: int) -> None:
        if self._asyncio_cq is not None:
            await self._asyncio_cq.sleep_ms(engine, delay_ms)
            return
        assert self._trio_cq is not None
        op_id = self._alloc_tag()
        box = Timer._arm_op_cq(
            engine,
            self._trio_cq,
            int(delay_ms),
            int(TimerArmMode.RELATIVE_MS),
            op_id,
            0,
        )
        await self._trio_await_op(box, engine, "timer")

    async def sleep_until_ns(self, engine: Engine, deadline_ns: int) -> None:
        if self._asyncio_cq is not None:
            await self._asyncio_cq.sleep_until_ns(engine, deadline_ns)
            return
        assert self._trio_cq is not None
        op_id = self._alloc_tag()
        box = Timer._arm_op_cq(
            engine,
            self._trio_cq,
            int(deadline_ns),
            int(TimerArmMode.ABSOLUTE_NS),
            op_id,
            0,
        )
        await self._trio_await_op(box, engine, "timer")

    async def wait_group_drained(self, group: TaskGroup) -> int:
        if self._asyncio_cq is not None:
            return await self._asyncio_cq.wait_group_drained(group)
        assert self._trio_cq is not None
        op_id = self._alloc_tag()
        group.notify_on_drained(self._trio_cq, op_id)
        res = await self._trio_await_op(_TrioTagBox(op_id), group, "group")
        return int(res)

    async def _await_committer_target(
        self, committer: OrderedCommitter, target_ordinal: int
    ) -> None:
        if self._asyncio_cq is not None:
            await self._asyncio_cq.watch_committer_window(committer, target_ordinal)
            return
        assert self._trio_cq is not None
        op_id = self._alloc_tag()
        already_ready, token = committer.watch_window_ex(
            int(target_ordinal), self._trio_cq, op_id
        )
        if already_ready:
            return
        box = _TrioCommitterWatchBox(op_id, committer, int(token))
        await self._trio_await_op(box, committer, "committer")

    @staticmethod
    def _committer_window_tuple(committer: OrderedCommitter) -> tuple[int, int]:
        st = committer.stats()
        nco = int(st.get("next_commit_ord_64", st.get("next_commit_ord", 0)))
        ws = int(st.get("window_size", 0))
        buf = int(st.get("buffered_items", 0))
        return (nco, max(0, ws - buf))

    async def watch_committer_window(
        self,
        committer: OrderedCommitter,
        min_free_slots: int = 0,
        target_commit_ord: int = 0,
        *,
        watch_next_advance: bool = False,
    ) -> tuple[int, int]:
        if watch_next_advance:
            await self._await_committer_target(
                committer, int(SLC_COMMITTER_WATCH_NEXT_ADVANCE)
            )
            return self._committer_window_tuple(committer)

        if target_commit_ord > 0:
            await self._await_committer_target(committer, int(target_commit_ord))

        if min_free_slots > 0:
            while True:
                nco, free_slots = self._committer_window_tuple(committer)
                if free_slots >= min_free_slots:
                    return (nco, free_slots)
                st = committer.stats()
                if int(st.get("done", 0)) != 0 or int(st.get("failed", 0)) != 0:
                    return (nco, free_slots)
                await self._await_committer_target(
                    committer, int(SLC_COMMITTER_WATCH_NEXT_ADVANCE)
                )

        if target_commit_ord == 0:
            await self._await_committer_target(committer, 0)
        return self._committer_window_tuple(committer)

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
                if res is not None and hasattr(res, "release"):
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


class AnyioShmRing:
    """Backend-agnostic async bridge over ``sluice.ipc.ShmRing`` (asyncio + trio).

    - Under ``asyncio``: delegates to ``sluice.ipc.AsyncShmRing``.
    - Under ``trio``: uses ``trio.lowlevel.wait_readable(wake_read_fd)`` +
      ``_drain_wake_fd`` with ``trio.move_on_after(timeout)`` when a non-blocking
      wake fd is configured on POSIX, falling back to ``trio.to_thread.run_sync``
      when no wake fd is available or on Win32.
    """

    def __init__(
        self,
        ring: Any,
        *,
        wake_read_fd: Optional[int] = None,
        wake_write_fd: Optional[int] = None,
        owns_wake_fds: bool = False,
        backend: Optional[BackendName] = None,
    ) -> None:
        if not HAS_IPC_EXT:
            raise ImportError(
                "sluice._ipc_ext is not built (enable SLUICE_BUILD_PYTHON_IPC=ON)"
            )
        self._backend: BackendName = (
            backend if backend is not None else detect_async_backend()
        )
        self._ring = ring
        self._wake_read_fd = wake_read_fd
        self._wake_write_fd = wake_write_fd
        self._owns_wake_fds = owns_wake_fds
        self._closed = False
        self._asyncio_ring: Optional[AsyncShmRing] = None

        if self._backend == "asyncio":
            self._asyncio_ring = AsyncShmRing(
                ring,
                wake_read_fd=wake_read_fd,
                wake_write_fd=wake_write_fd,
                owns_wake_fds=owns_wake_fds,
            )
        elif self._backend == "trio":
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
        else:
            raise ValueError(f"Unsupported async backend: {self._backend!r}")

    @property
    def backend(self) -> BackendName:
        return self._backend

    @property
    def ring(self) -> Any:
        return self._ring

    @property
    def closed(self) -> bool:
        if self._asyncio_ring is not None:
            return self._asyncio_ring.closed
        return self._closed or bool(self._ring.closed)

    @staticmethod
    def _trio_now(trio: Any) -> float:
        fn = getattr(trio, "current_time", None)
        if callable(fn):
            return float(fn())
        return time.monotonic()

    async def peek(self, *, timeout: Optional[float] = None) -> Any:
        """Asynchronously wait for and return the next zero-copy ``FrameView``."""
        if self._asyncio_ring is not None:
            return await self._asyncio_ring.peek(timeout=timeout)
        trio = sys.modules["trio"]
        deadline = None if timeout is None else (self._trio_now(trio) + timeout)
        while True:
            view = self._ring.try_peek()
            if view is not None:
                return view
            if (
                self._wake_read_fd is not None
                and self._wake_read_fd >= 0
                and sys.platform != "win32"
            ):
                if deadline is None:
                    await trio.lowlevel.wait_readable(self._wake_read_fd)
                    _drain_wake_fd(self._wake_read_fd)
                else:
                    rem = deadline - self._trio_now(trio)
                    if rem <= 0.0:
                        raise TimeoutError("AnyioShmRing.peek timed out")
                    with trio.move_on_after(rem) as cs:
                        await trio.lowlevel.wait_readable(self._wake_read_fd)
                    _drain_wake_fd(self._wake_read_fd)
                    if cs.cancelled_caught:
                        view = self._ring.try_peek()
                        if view is not None:
                            return view
                        raise TimeoutError("AnyioShmRing.peek timed out")
            else:
                remaining_ns = 0
                if deadline is not None:
                    rem_s = deadline - self._trio_now(trio)
                    if rem_s <= 0.0:
                        raise TimeoutError("AnyioShmRing.peek timed out")
                    remaining_ns = max(1, int(rem_s * 1_000_000_000))
                ok = await trio.to_thread.run_sync(
                    self._ring.wait_readable, remaining_ns
                )
                if not ok:
                    raise TimeoutError("AnyioShmRing.peek timed out")

    async def reserve(
        self,
        length: int,
        *,
        user_flags: int = 0,
        timeout: Optional[float] = None,
    ) -> Any:
        """Asynchronously wait for and return a zero-copy writable ``Reservation``."""
        if self._asyncio_ring is not None:
            return await self._asyncio_ring.reserve(
                length, user_flags=user_flags, timeout=timeout
            )
        trio = sys.modules["trio"]
        deadline = None if timeout is None else (self._trio_now(trio) + timeout)
        min_free = ((length + 7) & ~7) + 8
        while True:
            res = self._ring.try_reserve(length, user_flags)
            if res is not None:
                return res
            if (
                self._wake_read_fd is not None
                and self._wake_read_fd >= 0
                and sys.platform != "win32"
            ):
                if deadline is None:
                    await trio.lowlevel.wait_readable(self._wake_read_fd)
                    _drain_wake_fd(self._wake_read_fd)
                else:
                    rem = deadline - self._trio_now(trio)
                    if rem <= 0.0:
                        raise TimeoutError("AnyioShmRing.reserve timed out")
                    with trio.move_on_after(rem) as cs:
                        await trio.lowlevel.wait_readable(self._wake_read_fd)
                    _drain_wake_fd(self._wake_read_fd)
                    if cs.cancelled_caught:
                        res = self._ring.try_reserve(length, user_flags)
                        if res is not None:
                            return res
                        raise TimeoutError("AnyioShmRing.reserve timed out")
            else:
                remaining_ns = 0
                if deadline is not None:
                    rem_s = deadline - self._trio_now(trio)
                    if rem_s <= 0.0:
                        raise TimeoutError("AnyioShmRing.reserve timed out")
                    remaining_ns = max(1, int(rem_s * 1_000_000_000))
                ok = await trio.to_thread.run_sync(
                    self._ring.wait_writable, min_free, remaining_ns
                )
                if not ok:
                    raise TimeoutError("AnyioShmRing.reserve timed out")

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
        if self._asyncio_ring is not None:
            self._asyncio_ring.close()
            self._asyncio_ring = None
            return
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

    async def __aenter__(self) -> AnyioShmRing:
        return self

    async def __aexit__(
        self,
        exc_type: Optional[type[BaseException]],
        exc: Optional[BaseException],
        tb: Optional[TracebackType],
    ) -> None:
        self.close()


__all__ = [
    "AnyioCompletionQueue",
    "AnyioShmRing",
    "BackendName",
    "detect_async_backend",
]
