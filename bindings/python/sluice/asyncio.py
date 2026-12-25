"""asyncio CompletionQueue bridge for Sluice (zero-leak cancel-vs-grant & Lifetime C)."""

from __future__ import annotations

import asyncio
from contextlib import asynccontextmanager
import sys
import threading
from typing import Any, AsyncIterator, Callable, Mapping, Optional, cast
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


class _Win32RelayEntry:
    __slots__ = ("entry_id", "sock_fd", "read_ev", "loop", "owner_ref")

    def __init__(
        self,
        entry_id: int,
        sock_fd: int,
        read_ev: Any,
        loop: asyncio.AbstractEventLoop,
        owner_ref: weakref.ReferenceType[AsyncCompletionQueue],
    ) -> None:
        self.entry_id = entry_id
        self.sock_fd = sock_fd
        self.read_ev = read_ev
        self.loop = loop
        self.owner_ref = owner_ref


class _Win32ProactorRelayShard:
    """Single shared daemon relay thread multiplexing up to 63 CQs on Win32.

    Win32 WaitForMultipleObjects supports at most MAXIMUM_WAIT_OBJECTS (64)
    handles: slot 0 is a manual-reset ctrl_ev, slots 1..63 are per-CQ WSAEvents.
    On unregister(), the caller signals ctrl_ev and waits on an ack_event set
    by the relay thread at the top of its next loop iteration (after exiting
    WaitForMultipleObjects and any WSAResetEvent), guaranteeing zero UAF and
    zero kernel handle leaks when closing read_ev.
    """

    _MAX_ENTRIES = 63
    _FD_READ = 0x01
    _FD_CLOSE = 0x20
    _WAIT_OBJECT_0 = 0x00000000
    _WAIT_FAILED = 0xFFFFFFFF
    _INFINITE = 0xFFFFFFFF

    def __init__(self, ctypes_mod: Any, wintypes_mod: Any, ws2: Any, k32: Any) -> None:
        self._ctypes = ctypes_mod
        self._wintypes = wintypes_mod
        self._ws2 = ws2
        self._k32 = k32
        self._lock = threading.Lock()
        self._entries: dict[int, _Win32RelayEntry] = {}
        self._pending_acks: list[threading.Event] = []
        self._thread: Optional[threading.Thread] = None
        self._stopped = False

        ctrl_ev = k32.CreateEventW(None, True, False, None)
        if not ctrl_ev:
            raise OSError(ctypes_mod.get_last_error(), "CreateEventW failed")
        self._ctrl_ev: Any = ctrl_ev

    @staticmethod
    def _dispatch_readable(
        owner_ref: weakref.ReferenceType[AsyncCompletionQueue],
    ) -> None:
        owner = owner_ref()
        if owner is not None and not owner.closed:
            owner._on_readable()

    def try_register(
        self,
        entry_id: int,
        sock_fd: int,
        loop: asyncio.AbstractEventLoop,
        owner: AsyncCompletionQueue,
    ) -> bool:
        read_ev = self._ws2.WSACreateEvent()
        if not read_ev:
            raise OSError(self._ctypes.get_last_error(), "WSACreateEvent failed")
        rc = self._ws2.WSAEventSelect(sock_fd, read_ev, self._FD_READ | self._FD_CLOSE)
        if rc != 0:
            err = self._ctypes.get_last_error()
            if not self._ws2.WSACloseEvent(read_ev):
                self._k32.CloseHandle(read_ev)
            raise OSError(err, "WSAEventSelect failed")

        entry = _Win32RelayEntry(entry_id, sock_fd, read_ev, loop, weakref.ref(owner))
        with self._lock:
            if self._stopped or len(self._entries) >= self._MAX_ENTRIES:
                # Shard full or already exited: clean up read_ev and let pool pick/create another.
                if not owner._cq.closed:
                    self._ws2.WSAEventSelect(sock_fd, None, 0)
                if not self._ws2.WSACloseEvent(read_ev):
                    self._k32.CloseHandle(read_ev)
                return False
            self._entries[entry_id] = entry
            if self._thread is None:
                thread = threading.Thread(
                    target=self._relay_loop,
                    name="sluice-cq-proactor-relay",
                    daemon=True,
                )
                try:
                    thread.start()
                except BaseException:
                    self._entries.pop(entry_id, None)
                    if not owner._cq.closed:
                        self._ws2.WSAEventSelect(sock_fd, None, 0)
                    if not self._ws2.WSACloseEvent(read_ev):
                        self._k32.CloseHandle(read_ev)
                    raise
                self._thread = thread
            self._k32.SetEvent(self._ctrl_ev)
        return True

    def unregister(self, entry_id: int, cq_closed: bool = False) -> None:
        ack: Optional[threading.Event] = None
        with self._lock:
            entry = self._entries.pop(entry_id, None)
            if entry is None:
                return
            thread = self._thread
            if (
                not self._stopped
                and thread is not None
                and thread.is_alive()
                and thread is not threading.current_thread()
            ):
                ack = threading.Event()
                self._pending_acks.append(ack)
                if self._ctrl_ev is not None:
                    self._k32.SetEvent(self._ctrl_ev)

        if ack is not None:
            ack.wait()

        # Relay thread is guaranteed to have exited WaitForMultipleObjects and
        # any WSAResetEvent on entry.read_ev before setting ack.
        if not cq_closed:
            owner = entry.owner_ref()
            if owner is not None and not owner._cq.closed:
                self._ws2.WSAEventSelect(entry.sock_fd, None, 0)
        if not self._ws2.WSACloseEvent(entry.read_ev):
            self._k32.CloseHandle(entry.read_ev)

    def _relay_loop(self) -> None:
        handle_t = self._wintypes.HANDLE
        wait_fn = self._k32.WaitForMultipleObjects
        reset_wsa = self._ws2.WSAResetEvent
        wait_ctrl = self._WAIT_OBJECT_0
        wait_failed = self._WAIT_FAILED
        infinite = self._INFINITE
        ctrl_ev_to_close: Any = None

        try:
            while True:
                with self._lock:
                    if self._ctrl_ev is not None:
                        self._k32.ResetEvent(self._ctrl_ev)
                    acks = self._pending_acks
                    self._pending_acks = []
                    for ack in acks:
                        ack.set()
                    if not self._entries or self._ctrl_ev is None:
                        self._thread = None
                        self._stopped = True
                        ctrl_ev_to_close = self._ctrl_ev
                        self._ctrl_ev = None
                        break
                    snapshot = list(self._entries.values())
                    ctrl_ev = self._ctrl_ev

                n = 1 + len(snapshot)
                handles = (handle_t * n)(ctrl_ev, *(e.read_ev for e in snapshot))
                res = wait_fn(n, handles, False, infinite)
                if res == wait_ctrl:
                    continue
                idx = int(res) - (wait_ctrl + 1)
                if 0 <= idx < len(snapshot):
                    entry = snapshot[idx]
                    reset_wsa(entry.read_ev)
                    owner = entry.owner_ref()
                    dead = owner is None or owner.closed
                    # Drop strong ref BEFORE call_soon_threadsafe() so queued Handle
                    # never pins AsyncCompletionQueue.
                    owner = None
                    if dead or entry.loop.is_closed():
                        continue
                    try:
                        entry.loop.call_soon_threadsafe(
                            self._dispatch_readable, entry.owner_ref
                        )
                    except RuntimeError:
                        continue
                else:
                    if int(res) == wait_failed:
                        # Probe ctrl_ev and each entry handle individually so one
                        # invalid handle is isolated without tearing down the
                        # remaining healthy CQs in this shard (up to 62 other CQs).
                        ctrl_ok = (
                            int(wait_fn(1, (handle_t * 1)(ctrl_ev), False, 0))
                            != wait_failed
                        )
                        bad_entries: list[_Win32RelayEntry] = []
                        if ctrl_ok:
                            for entry in snapshot:
                                probe_res = wait_fn(
                                    1, (handle_t * 1)(entry.read_ev), False, 0
                                )
                                if int(probe_res) == wait_failed:
                                    bad_entries.append(entry)
                        if ctrl_ok and bad_entries:
                            with self._lock:
                                for bad in bad_entries:
                                    if self._entries.get(bad.entry_id) is bad:
                                        del self._entries[bad.entry_id]
                            continue
                    # ctrl_ev failed, no bad slot could be isolated, or unexpected
                    # return: unwind cleanly to avoid an infinite spin.
                    with self._lock:
                        acks = self._pending_acks
                        self._pending_acks = []
                        for ack in acks:
                            ack.set()
                        self._thread = None
                        self._stopped = True
                        ctrl_ev_to_close = self._ctrl_ev
                        self._ctrl_ev = None
                    break
        finally:
            with self._lock:
                acks = self._pending_acks
                self._pending_acks = []
                for ack in acks:
                    ack.set()
                if not self._stopped:
                    self._thread = None
                    self._stopped = True
                    ctrl_ev_to_close = self._ctrl_ev
                    self._ctrl_ev = None
            if ctrl_ev_to_close is not None:
                self._k32.CloseHandle(ctrl_ev_to_close)


class _Win32ProactorRelay:
    """Process-wide shared Windows ProactorEventLoop relay pool (63 CQs/thread)."""

    _pool_lock = threading.Lock()
    _shards: list[_Win32ProactorRelayShard] = []
    _next_entry_id = 1
    _win_apis: Optional[tuple[Any, Any, Any, Any]] = None

    @classmethod
    def _get_win_apis(cls) -> tuple[Any, Any, Any, Any]:
        if sys.platform != "win32":
            raise RuntimeError("_Win32ProactorRelay is only supported on Windows")
        if cls._win_apis is not None:
            return cls._win_apis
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
        k32.ResetEvent.argtypes = [wintypes.HANDLE]
        k32.ResetEvent.restype = wintypes.BOOL
        k32.CloseHandle.argtypes = [wintypes.HANDLE]
        k32.CloseHandle.restype = wintypes.BOOL
        k32.WaitForMultipleObjects.argtypes = [
            wintypes.DWORD,
            ctypes.POINTER(wintypes.HANDLE),
            wintypes.BOOL,
            wintypes.DWORD,
        ]
        k32.WaitForMultipleObjects.restype = wintypes.DWORD

        cls._win_apis = (ctypes, wintypes, ws2, k32)
        return cls._win_apis

    @classmethod
    def register(
        cls,
        sock_fd: int,
        loop: asyncio.AbstractEventLoop,
        owner: AsyncCompletionQueue,
    ) -> tuple[_Win32ProactorRelayShard, int]:
        if sys.platform != "win32":
            raise RuntimeError("_Win32ProactorRelay is only supported on Windows")
        with cls._pool_lock:
            apis = cls._get_win_apis()
            entry_id = cls._next_entry_id
            cls._next_entry_id += 1
            # Prune stopped shards and try existing active shards.
            live_shards: list[_Win32ProactorRelayShard] = []
            for shard in cls._shards:
                if not shard._stopped:
                    live_shards.append(shard)
            cls._shards = live_shards

            for shard in cls._shards:
                if shard.try_register(entry_id, sock_fd, loop, owner):
                    return shard, entry_id

            shard = _Win32ProactorRelayShard(*apis)
            try:
                registered = shard.try_register(entry_id, sock_fd, loop, owner)
            except BaseException:
                if shard._ctrl_ev is not None:
                    shard._k32.CloseHandle(shard._ctrl_ev)
                    shard._ctrl_ev = None
                    shard._stopped = True
                raise
            if not registered:
                if shard._ctrl_ev is not None:
                    shard._k32.CloseHandle(shard._ctrl_ev)
                    shard._ctrl_ev = None
                    shard._stopped = True
                raise RuntimeError("failed to register entry on fresh _Win32ProactorRelayShard")
            cls._shards.append(shard)
            return shard, entry_id


class _Win32ProactorBridge:
    """Per-AsyncCompletionQueue handle bound to the shared _Win32ProactorRelay."""

    __slots__ = ("_shard", "_entry_id", "_lock", "_stopped", "__weakref__")

    def __init__(
        self,
        loop: asyncio.AbstractEventLoop,
        sock_fd: int,
        owner: AsyncCompletionQueue,
    ) -> None:
        self._lock = threading.Lock()
        self._stopped = False
        self._shard: Optional[_Win32ProactorRelayShard] = None
        self._entry_id = 0
        shard, entry_id = _Win32ProactorRelay.register(int(sock_fd), loop, owner)
        self._shard = shard
        self._entry_id = entry_id

    def stop(self, *, cq_closed: bool = False) -> None:
        with self._lock:
            if self._stopped:
                return
            self._stopped = True
            shard = self._shard
            entry_id = self._entry_id
            self._shard = None
        if shard is not None:
            shard.unregister(entry_id, cq_closed=cq_closed)

    def __del__(self) -> None:
        if getattr(self, "_stopped", True):
            return
        try:
            self.stop(cq_closed=True)
        except Exception:
            pass


class _WindowWatchExCancelHandle:
    """SLUICE_1.9 generational-token cancel proxy for OrderedCommitter.watch_window_ex()."""

    __slots__ = ("_ac", "_committer", "_op_id", "_token")

    def __init__(
        self,
        ac: AsyncCompletionQueue,
        committer: OrderedCommitter,
        op_id: int,
        token: int,
    ) -> None:
        self._ac = ac
        self._committer = committer
        self._op_id = op_id
        self._token = token

    def cancel(self) -> bool:
        if self._committer.closed:
            return False
        try:
            cancelled = self._committer.cancel_window_watch(self._token)
        except SluiceEngineClosingError:
            return False
        if cancelled:
            # Cancelled before firing: no CQ event will arrive for this op_id.
            self._ac._inflight.pop(self._op_id, None)
        return cancelled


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
        """Async context manager acquiring a ByteGate Lease and releasing it on exit."""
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
        """Async context manager acquiring a ResourceLane Permit and releasing it on exit."""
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

    async def watch_committer_window(
        self, committer: OrderedCommitter, target_ordinal: int
    ) -> None:
        """Await SLUICE_1.9 multi-slot window-entry for target_ordinal (0-polling).

        Supports concurrent coroutines awaiting the same OrderedCommitter and
        cancels selectively by generational token when a coroutine is cancelled.
        Also accepts SLC_COMMITTER_WATCH_NEXT_ADVANCE to await the next advance.
        """
        op_id = self._alloc_op_id()
        already_ready, token = committer.watch_window_ex(
            int(target_ordinal), self._cq, op_id
        )
        if already_ready:
            return
        fut: asyncio.Future[Any] = self._loop.create_future()
        cancel_handle = _WindowWatchExCancelHandle(self, committer, op_id, token)
        self._inflight[op_id] = (cancel_handle, fut, committer, "committer_window")

        def _on_done(done_fut: asyncio.Future[Any]) -> None:
            if done_fut.cancelled():
                entry = self._inflight.get(op_id)
                if entry is not None and entry[0] is not None:
                    entry[0].cancel()

        fut.add_done_callback(_on_done)
        await fut

    wait_committer_window = watch_committer_window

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
                    try:
                        box.cancel()
                    except SluiceEngineClosingError:
                        pass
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
