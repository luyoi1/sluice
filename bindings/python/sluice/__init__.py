"""Zero-dependency pure C11 CPython binding for the Sluice concurrency runtime."""

from enum import IntEnum, IntFlag
import json
import os
from pathlib import Path
import sys
from typing import Any, Iterable, Mapping, Optional, Union

# Keep Windows DLL search-directory handles alive for the lifetime of the module
# so bundled sluice.dll/libsluice.dll loads cleanly without relying on global PATH.
_DLL_DIR_HANDLES: list[Any] = []
if sys.platform == "win32" and hasattr(os, "add_dll_directory"):
    _pkg_dir = Path(__file__).resolve().parent
    if _pkg_dir.is_dir():
        _DLL_DIR_HANDLES.append(os.add_dll_directory(str(_pkg_dir)))

from ._sluice_ext import (
    ByteGate,
    CompletionQueue,
    Engine,
    Lease,
    OrderedCommitter,
    Permit,
    ResourceLane,
    SLC_COMMITTER_WATCH_NEXT_ADVANCE,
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
    abi_version,
    err_str,
    monotonic_now_ns,
    thread_context_flags,
)

# Optional C++17 extensions (built only when SLUICE_BUILD_PYTHON_CONTROL / _TELEMETRY=ON).
try:
    from . import _control_ext as _control_ext
except ImportError:
    _control_ext = None  # type: ignore[assignment]

try:
    from . import _telemetry_ext as _telemetry_ext
except ImportError:
    _telemetry_ext = None  # type: ignore[assignment]

try:
    from . import _ipc_ext as _ipc_ext
except ImportError:
    _ipc_ext = None  # type: ignore[assignment]

__version__: str = "1.5.0"
HAS_CONTROL_EXT: bool = _control_ext is not None
HAS_TELEMETRY_EXT: bool = _telemetry_ext is not None
HAS_IPC_EXT: bool = _ipc_ext is not None

# Exact 64-byte slc_trace_event_t layout for Engine.drain_trace(raw=True).
TRACE_EVENT_STRUCT_FORMAT = "<QQQQQIIIiBBBBBBBB"
TRACE_EVENT_SIZE = 64


class ErrCode(IntEnum):
    OK = 0
    PENDING = 1
    COMMIT_OWNERSHIP_TAKEN = 2
    INVALID_ARG = -1
    NO_MEM = -2
    BUSY = -3
    CANCELLED = -4
    TIMEOUT = -5
    OVER_BUDGET = -6
    ENGINE_CLOSING = -7
    SELF_DESTROY = -8
    FORK_POISONED = -9
    WOULD_DEADLOCK = -10
    THREAD_CREATE = -11
    ABI_MISMATCH = -12
    TYPE_MISMATCH = -13
    INTERNAL = -14
    OVERLOADED = -15
    DEADLINE_EXCEEDED = -16


class LaneClass(IntEnum):
    FAST = 0
    SLOW = 1
    KEEP = 0xFF


class DeadlineMode(IntEnum):
    LAZY = 0
    ACTIVE = 1


class TimerArmMode(IntEnum):
    RELATIVE_MS = 0
    ABSOLUTE_NS = 1


class GroupState(IntEnum):
    OPEN = 0
    SEALED = 1
    DRAINED = 2


class CqEventKind(IntEnum):
    GATE = 1
    LANE = 2
    USER_NODE = 3
    GROUP_DRAINED = 4
    COMMITTER_DONE = 5
    LANE_PERMIT = 6
    COMMITTER_READY = 7
    TIMER = 8
    COMMITTER_WINDOW = 9


class CqFlag(IntFlag):
    MORE = 1 << 0
    TRANSIENT_EMPTY = 1 << 1


class TraceDrainFlag(IntFlag):
    MORE = 1 << 0
    TRANSIENT_GAP = 1 << 1
    OVERWRITTEN = 1 << 2


class TraceMask(IntFlag):
    NONE = 0
    ENGINE = 1 << 0
    GATE = 1 << 1
    LANE = 1 << 2
    COMMITTER = 1 << 3
    CANCEL = 1 << 4
    FAST_PATH = 1 << 5
    WAIT_DIAG = 0x1F
    ALL = 0x3F


class TraceEventKind(IntEnum):
    ENQUEUED = 1
    RUNNABLE = 2
    STARTED = 3
    FINISHED = 4
    WAITING = 5
    WOKEN = 6
    CANCEL_TRIGGER = 7
    CANCELLED = 8
    FAST_GRANT = 9


class TracePrimitive(IntEnum):
    ENGINE = 1
    GATE = 2
    LANE = 3
    COMMITTER = 4
    GROUP = 5
    TIMER = 6


class WaitReason(IntEnum):
    NONE = 0
    ENGINE_QUEUE = 1
    GATE_BUDGET = 2
    GATE_FIFO_OR_THROTTLE = 3
    LANE_PERMIT = 4
    LANE_FIFO_OR_THROTTLE = 5
    COMMITTER_WINDOW = 6
    COMMITTER_REORDER_GAP = 7


class WakeReason(IntEnum):
    NONE = 0
    WORKER_DEQUEUE = 1
    GATE_RELEASE = 2
    GATE_SHRINK_OR_RESIZE = 3
    GATE_SET_BUDGET = 4
    LANE_RELEASE = 5
    LANE_SET_LIMIT = 6
    COMMITTER_ADVANCE = 7
    OP_CANCEL_UNBLOCK = 8


class CancelSource(IntEnum):
    NONE = 0
    OP_CANCEL_API = 1
    GROUP_CANCEL_API = 2
    GROUP_REPORT_ERROR = 3
    GROUP_SOFT_DEADLINE = 4
    GROUP_POLL_CALLBACK = 5
    OP_DEADLINE_ACTIVE = 6
    OP_DEADLINE_LAZY = 7
    GATE_BUDGET_SHRINK = 8
    ENGINE_CLOSING = 9
    COMMITTER_SINK_ERROR = 10
    GROUP_DESTROY_CLEANUP = 11


class TraceFlag(IntFlag):
    ORD64_IN_TRACE_ID = 1 << 0
    ORDINAL_SATURATED = 1 << 1
    FAST_PATH = 1 << 2
    TOKEN_MODE = 1 << 3
    SYNC_WAITER = 1 << 4
    SKIPPED_CANCELLED = 1 << 5


class ThreadContextFlag(IntFlag):
    IN_WORKER = 1 << 0
    IN_CALLBACK = 1 << 1
    IN_TIMER = 1 << 2
    IN_WAKE_FN = 1 << 3
    IN_COMMITTER_CB = 1 << 4


def write_trace_jsonl(
    path: Union[str, Path],
    events: Iterable[Mapping[str, Any]],
    *,
    dropped_total: int = 0,
    transient_gaps: int = 0,
    ring_capacity: Optional[int] = None,
    trace_mask: Optional[int] = None,
) -> None:
    """Write Engine.drain_trace() events as JSONL for tools/sluice_trace_analyze.py."""
    meta: dict[str, Any] = {
        "dropped_total": int(dropped_total),
        "transient_gap_count": int(transient_gaps),
    }
    if ring_capacity is not None:
        meta["ring_capacity"] = int(ring_capacity)
    if trace_mask is not None:
        meta["trace_mask"] = int(trace_mask)

    target = Path(path)
    with target.open("w", encoding="utf-8") as fh:
        fh.write(json.dumps({"sluiceMeta": meta}) + "\n")
        for ev in events:
            fh.write(json.dumps(dict(ev)) + "\n")


__all__ = [
    "ByteGate",
    "CancelSource",
    "CompletionQueue",
    "CqEventKind",
    "CqFlag",
    "DeadlineMode",
    "Engine",
    "ErrCode",
    "GroupState",
    "HAS_CONTROL_EXT",
    "HAS_IPC_EXT",
    "HAS_TELEMETRY_EXT",
    "LaneClass",
    "Lease",
    "OrderedCommitter",
    "Permit",
    "ResourceLane",
    "SLC_COMMITTER_WATCH_NEXT_ADVANCE",
    "SLC_LANE_PRIO_DEFAULT",
    "SluiceBusyError",
    "SluiceCancelledError",
    "SluiceDeadlineExceededError",
    "SluiceEngineClosingError",
    "SluiceError",
    "SluiceForkPoisonedError",
    "SluiceOverBudgetError",
    "SluiceOverloadedError",
    "SluiceTimeoutError",
    "SluiceWouldDeadlockError",
    "TRACE_EVENT_SIZE",
    "TRACE_EVENT_STRUCT_FORMAT",
    "TaskGroup",
    "ThreadContextFlag",
    "Timer",
    "TimerArmMode",
    "TraceDrainFlag",
    "TraceEventKind",
    "TraceFlag",
    "TraceMask",
    "TracePrimitive",
    "WaitReason",
    "WakeReason",
    "__version__",
    "_control_ext",
    "_ipc_ext",
    "_telemetry_ext",
    "abi_version",
    "err_str",
    "monotonic_now_ns",
    "thread_context_flags",
    "write_trace_jsonl",
]
