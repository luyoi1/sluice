"""asyncio CompletionQueue bridge for Sluice (zero-leak cancel-vs-grant & Lifetime C)."""

from __future__ import annotations

import asyncio
import sys
import threading
from typing import Any, Callable, Mapping, Optional, cast
import weakref

from . import (
    ByteGate,
    CompletionQueue,
    CqEventKind,
    CqFlag,
    Engine,
    ErrCode,
    LaneClass,
    Lease,
    OrderedCommitter,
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
    TaskGroup,
    Timer,
    TimerArmMode,
    err_str,
)

# Must match PY_CQ_INTERNAL_FENCE_TAG in src/_sluice_internal.h.
_INTERNAL_FENCE_TAG = 0xFFFFFFFFFFFFFFFE
# High-bit namespace ("SL") reserved for AsyncCompletionQueue bridge-managed ops so
# low application user_tags (e.g. ready_user_tag=1) never collide with bridge op IDs.
_BRIDGE_TAG_PREFIX = 0x534C000000000000
_BRIDGE_SEQ_MASK = 0x0000FFFFFFFFFFFF

_EXPECTED_EV_KIND: dict[str, int] = {
    "gate": int(CqEventKind.GATE),
    "lane": int(CqEventKind.LANE_PERMIT),
    "timer": int(CqEventKind.TIMER),
    "group_drained": int(CqEventKind.GROUP_DRAINED),
    "committer_window": int(CqEventKind.COMMITTER_WINDOW),
}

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


class _Win32ProactorBridge:
    """Wake bridge for Windows event loops without add_reader() (ProactorEventLoop).

    Uses WSAEventSelect(FD_READ | FD_CLOSE) + WaitForMultipleObjects with a
    dedicated stop event — zero extra sockets/ports, zero polling, and safe
    shutdown with no kernel handle leaks.
    """

    _FD_READ = 0x01
    _FD_CLOSE = 0x20
    _WAIT_OBJECT_0 = 0x00000000
    _INFINITE = 0xFFFFFFFF

    _ctypes: Any
    _wintypes: Any
    _ws2: Any
    _k32: Any
    _sock: int
    _loop: asyncio.AbstractEventLoop
    _owner_ref: weakref.ReferenceType[AsyncCompletionQueue]
    _stop_lock: threading.Lock
    _stopped: bool
    _read_ev: Any
    _stop_ev: Any
    _thread: Optional[threading.Thread]

    def __init__(
        self,
        loop: asyncio.AbstractEventLoop,
        sock_fd: int,
        owner: AsyncCompletionQueue,
    ) -> None:
        if sys.platform != "win32":
            raise RuntimeError("_Win32ProactorBridge is only supported on Windows")
        import ctypes
        from ctypes import wintypes

        ws2: Any = ctypes.WinDLL("ws2_32", use_last_error=True)
        k32: Any = ctypes.WinDLL("kernel32", use_last_error=True)

        ws2.WSACreateEvent.argtypes = []
        ws2.WSACreateEvent.restype = wintypes.HANDLE
        ws2.WSACloseEvent.argtypes = [wintypes.HANDLE]
        ws2.WSACloseEvent.restype = wintypes.BOOL
        ws2.WSAResetEvent.argtypes = [wintypes.HANDLE]
        ws2.WSAResetEvent.restype = wintypes.BOOL
        ws2.WSAEventSelect.argtypes = [ctypes.c_size_t, wintypes.HANDLE, ctypes.c_long]
        ws2.WSAEventSelect.restype = ctypes.c_int

        k32.CreateEventW.argtypes = [
            ctypes.c_void_p,
            wintypes.BOOL,
            wintypes.BOOL,
            wintypes.LPCWSTR,
        ]
        k32.CreateEventW.restype = wintypes.HANDLE
        k32.SetEvent.argtypes = [wintypes.HANDLE]
        k32.SetEvent.restype = wintypes.BOOL
        k32.CloseHandle.argtypes = [wintypes.HANDLE]
        k32.CloseHandle.restype = wintypes.BOOL
        k32.WaitForMultipleObjects.argtypes = [
            wintypes.DWORD,
            ctypes.POINTER(wintypes.HANDLE),
            wintypes.BOOL,
            wintypes.DWORD,
        ]
        k32.WaitForMultipleObjects.restype = wintypes.DWORD

        self._ctypes = ctypes
        self._wintypes = wintypes
        self._ws2 = ws2
        self._k32 = k32
        self._sock = int(sock_fd)
        self._loop = loop
        self._owner_ref: weakref.ReferenceType[AsyncCompletionQueue] = weakref.ref(owner)
        self._stop_lock = threading.Lock()
        self._stopped = False
        self._read_ev: Any = None
        self._stop_ev: Any = None
        self._thread: Optional[threading.Thread] = None

        read_ev = ws2.WSACreateEvent()
        if not read_ev:
            raise OSError(ctypes.get_last_error(), "WSACreateEvent failed")
        stop_ev = k32.CreateEventW(None, True, False, None)
        if not stop_ev:
            err = ctypes.get_last_error()
            ws2.WSACloseEvent(read_ev)
            raise OSError(err, "CreateEventW failed")

        rc = ws2.WSAEventSelect(self._sock, read_ev, self._FD_READ | self._FD_CLOSE)
        if rc != 0:
            err = ctypes.get_last_error()
            ws2.WSACloseEvent(read_ev)
            k32.CloseHandle(stop_ev)
            raise OSError(err, "WSAEventSelect failed")

        self._read_ev = read_ev
        self._stop_ev = stop_ev
        # Use a staticmethod entry with copied local values so the running daemon
        # thread holds NO strong reference to self (keeping __del__ reachable).
        thread = threading.Thread(
            target=self._wait_loop,
            args=(
                wintypes.HANDLE,
                stop_ev,
                read_ev,
                k32.WaitForMultipleObjects,
                ws2.WSAResetEvent,
                self._WAIT_OBJECT_0,
                self._WAIT_OBJECT_0 + 1,
                self._INFINITE,
                self._loop,
                self._owner_ref,
                self._dispatch_readable,
            ),
            name="sluice-cq-proactor-bridge",
            daemon=True,
        )
        try:
            thread.start()
        except BaseException:
            self._stopped = True
            if not owner._cq.closed:
                ws2.WSAEventSelect(self._sock, None, 0)
            ws2.WSACloseEvent(read_ev)
            k32.CloseHandle(stop_ev)
            self._read_ev = None
            self._stop_ev = None
            raise
        self._thread = thread

    @staticmethod
    def _dispatch_readable(
        owner_ref: weakref.ReferenceType[AsyncCompletionQueue],
    ) -> None:
        owner = owner_ref()
        if owner is not None and not owner.closed:
            owner._on_readable()

    @staticmethod
    def _wait_loop(
        handle_t: Any,
        stop_ev: Any,
        read_ev: Any,
        wait_fn: Any,
        reset_fn: Any,
        wait_stop: int,
        wait_read: int,
        infinite: int,
        loop: asyncio.AbstractEventLoop,
        owner_ref: weakref.ReferenceType[AsyncCompletionQueue],
        dispatch_fn: Callable[[weakref.ReferenceType[AsyncCompletionQueue]], None],
    ) -> None:
        handle_arr_t = handle_t * 2
        handles = handle_arr_t(stop_ev, read_ev)

        while True:
            res = wait_fn(2, handles, False, infinite)
            if res == wait_stop:
                return
            if res != wait_read:
                return
            reset_fn(read_ev)
            owner = owner_ref()
            dead = owner is None or owner.closed
            # Drop the strong ref BEFORE call_soon_threadsafe() so neither
            # _write_to_self() nor the queued Handle pins AsyncCompletionQueue.
            owner = None
            if dead or loop.is_closed():
                return
            try:
                loop.call_soon_threadsafe(dispatch_fn, owner_ref)
            except RuntimeError:
                return

    def stop(self) -> None:
        with self._stop_lock:
            if self._stopped:
                return
            self._stopped = True
            thread = self._thread
            self._thread = None
            read_ev = self._read_ev
            self._read_ev = None
            stop_ev = self._stop_ev
            self._stop_ev = None
            if stop_ev is not None:
                self._k32.SetEvent(stop_ev)
            if thread is not None and thread is not threading.current_thread():
                thread.join()
            if read_ev is not None:
                owner = self._owner_ref()
                if owner is not None and not owner._cq.closed:
                    self._ws2.WSAEventSelect(self._sock, None, 0)
                if not self._ws2.WSACloseEvent(read_ev):
                    self._k32.CloseHandle(read_ev)
            if stop_ev is not None:
                self._k32.CloseHandle(stop_ev)

    def __del__(self) -> None:
        if getattr(self, "_stopped", True):
            return
        thread = self._thread
        if self._stop_ev is not None:
            self._k32.SetEvent(self._stop_ev)
        if thread is not None and thread is not threading.current_thread():
            thread.join(timeout=1.0)
            if thread.is_alive():
                return
        self._stopped = True
        self._thread = None
        # Skip WSAEventSelect in __del__ because _sock may already be closed.
        if self._read_ev is not None:
            # Fall back to CloseHandle if WSACloseEvent fails (e.g. after final WSACleanup()).
            if not self._ws2.WSACloseEvent(self._read_ev):
                self._k32.CloseHandle(self._read_ev)
            self._read_ev = None
        if self._stop_ev is not None:
            self._k32.CloseHandle(self._stop_ev)
            self._stop_ev = None


class _WindowWatchCancelHandle:
    """Generation-guarded cancel proxy for SLUICE_1.8 OrderedCommitter.watch_window()."""

    __slots__ = ("_ac", "_committer", "_op_id", "_gen")

    def __init__(
        self,
        ac: AsyncCompletionQueue,
        committer: OrderedCommitter,
        op_id: int,
        watch_gen: int,
    ) -> None:
        self._ac = ac
        self._committer = committer
        self._op_id = op_id
        self._gen = watch_gen

    def cancel(self) -> bool:
        if self._committer.closed:
            return False
        disarmed = self._committer._disarm_window_watch_if_gen(self._gen)
        if disarmed:
            # Disarmed before firing: no CQ event will arrive for this op_id.
            self._ac._inflight.pop(self._op_id, None)
        return disarmed


class AsyncCompletionQueue:
    """Binds a Sluice CompletionQueue wake fd to an asyncio event loop.

    Note: user_tag values with top 16 bits == 0x534C (0x534C_0000_0000_0000..0x534C_FFFF_FFFF_FFFF)
    are reserved for bridge-managed awaitables when sharing `ac.cq` with raw primitives.
    """

    def __init__(
        self,
        loop: Optional[asyncio.AbstractEventLoop] = None,
        *,
        on_event: Optional[Callable[[Mapping[str, Any]], None]] = None,
    ) -> None:
        self._loop = loop if loop is not None else asyncio.get_running_loop()
        self._cq = CompletionQueue()
        self._rfd = self._cq.fileno()
        self._on_event = on_event
        self._inflight: dict[int, tuple[Any, asyncio.Future[Any], Any, str]] = {}
        self._group_drained_regs: dict[int, tuple[TaskGroup, int, asyncio.Future[int]]] = {}
        self._next_op_id = 1
        self._reader_installed = False
        self._proactor_bridge: Optional[_Win32ProactorBridge] = None
        self._close_lock = threading.Lock()
        self._closed = False
        try:
            try:
                self._loop.add_reader(self._rfd, self._on_readable)
                self._reader_installed = True
            except NotImplementedError:
                if sys.platform != "win32":
                    raise
                self._proactor_bridge = _Win32ProactorBridge(self._loop, self._rfd, self)
        except BaseException:
            self._cq.begin_close()
            self._cq.close()
            self._closed = True
            raise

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
        while True:
            seq = self._next_op_id & _BRIDGE_SEQ_MASK
            if seq == 0:
                seq = 1
            op_id = _BRIDGE_TAG_PREFIX | seq
            next_seq = (seq + 1) & _BRIDGE_SEQ_MASK
            if next_seq == 0:
                next_seq = 1
            self._next_op_id = next_seq
            if op_id not in self._inflight:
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
                if entry is not None and entry[0] is not None:
                    # Keep box pinned in _inflight until slc_cq_drain() pops its event.
                    entry[0].cancel()

        fut.add_done_callback(_on_done)
        return fut

    def _drain_and_dispatch(self, drain_until_empty: bool = False) -> None:
        while True:
            events, flags = self._cq.drain(64)
            for ev in events:
                tag = ev["user_tag"]
                entry = self._inflight.get(tag)
                if entry is not None and ev["kind"] == _EXPECTED_EV_KIND.get(entry[3]):
                    self._inflight.pop(tag, None)
                    _box, fut, target, kind_tag = entry
                    op_ec = ev["op_ec"]
                    if kind_tag == "group_drained":
                        reg = self._group_drained_regs.get(id(target))
                        if reg is not None and reg[1] == tag:
                            self._group_drained_regs.pop(id(target), None)
                        if not fut.done():
                            fut.set_result(op_ec)
                    elif op_ec == int(ErrCode.OK):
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
            if drain_until_empty:
                if not events and (flags & int(CqFlag.MORE | CqFlag.TRANSIENT_EMPTY)) == 0:
                    break
            elif (flags & int(CqFlag.MORE)) == 0:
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
        group: Optional[TaskGroup] = None,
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
            group,
        )
        if lease is not None:
            return lease
        fut = self._register_op(box, gate, "gate")
        return cast(Lease, await fut)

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
        op_id = self._alloc_op_id()
        permit, box = lane._acquire_permit_async_cq(
            self._cq,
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
        fut = self._register_op(box, lane, "lane")
        return cast(Permit, await fut)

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

    async def wait_group_drained(self, group: TaskGroup) -> int:
        """Await one-shot GROUP_DRAINED notification and return the group's terminal op_ec.

        The underlying native registration is cached per group and shielded from individual
        waiter cancellation so subsequent calls reuse the registration without SLC_ERR_BUSY.
        Groups with active wait_group_drained() registrations must be sealed/drained before
        closing the AsyncCompletionQueue.
        """
        reg = self._group_drained_regs.get(id(group))
        if reg is not None and reg[0] is group:
            base_fut = reg[2]
        else:
            op_id = self._alloc_op_id()
            base_fut = self._loop.create_future()
            self._inflight[op_id] = (None, base_fut, group, "group_drained")
            self._group_drained_regs[id(group)] = (group, op_id, base_fut)
            try:
                group.notify_on_drained(self._cq, op_id)
            except BaseException:
                self._inflight.pop(op_id, None)
                self._group_drained_regs.pop(id(group), None)
                raise
        return int(await asyncio.shield(base_fut))

    async def wait_committer_window(
        self, committer: OrderedCommitter, target_ordinal: int
    ) -> None:
        """Await SLUICE_1.8 one-shot window-entry for target_ordinal (0-polling)."""
        op_id = self._alloc_op_id()
        armed, watch_gen = committer._watch_window_gen(int(target_ordinal), self._cq, op_id)
        if not armed:
            return
        fut: asyncio.Future[Any] = self._loop.create_future()
        cancel_handle = _WindowWatchCancelHandle(self, committer, op_id, watch_gen)
        self._inflight[op_id] = (cancel_handle, fut, committer, "committer_window")

        def _on_done(done_fut: asyncio.Future[Any]) -> None:
            if done_fut.cancelled():
                entry = self._inflight.get(op_id)
                if entry is not None and entry[0] is not None:
                    entry[0].cancel()

        fut.add_done_callback(_on_done)
        await fut

    def close(self) -> None:
        """Lifetime C teardown: check group regs -> cancel -> remove_reader -> close -> drain -> destroy."""
        with self._close_lock:
            if self._closed:
                return
            # 0. Drain any already-queued group notifications before checking active group bindings.
            if self._group_drained_regs:
                self._drain_and_dispatch(drain_until_empty=True)
            if self._group_drained_regs:
                raise SluiceBusyError(
                    "cannot close AsyncCompletionQueue while TaskGroup wait_group_drained() "
                    "registrations remain pending; seal and drain those TaskGroups first"
                )
            # 1. Cancel all remaining in-flight ops.
            for box, fut, _target, _kind in list(self._inflight.values()):
                if box is not None:
                    box.cancel()
                if not fut.done():
                    fut.cancel()
            # 2. Remove reader / stop Proactor wake bridge before closing wake fds.
            if self._reader_installed:
                try:
                    if not self._loop.is_closed():
                        self._loop.remove_reader(self._rfd)
                finally:
                    self._reader_installed = False
            if self._proactor_bridge is not None:
                bridge = self._proactor_bridge
                self._proactor_bridge = None
                bridge.stop()
            # 3. Block new bindings/posts.
            self._cq.begin_close()
            # 4. Drain all remaining events (releasing any raced grants & freeing fences).
            self._drain_and_dispatch(drain_until_empty=True)
            # 5. Verify slc_cq_destroy == SLC_OK before releasing wake_ctx/fds (Lifetime C).
            self._cq.close()
            self._closed = True

    async def __aenter__(self) -> AsyncCompletionQueue:
        return self

    async def __aexit__(self, exc_type: Any, exc: Any, tb: Any) -> None:
        self.close()


__all__ = ["AsyncCompletionQueue", "CqEventKind"]
