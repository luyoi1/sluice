from __future__ import annotations

from typing import Sequence

from ._sluice_ext import (
    ByteGate,
    CompletionQueue,
    Engine,
    OrderedCommitter,
    ResourceLane,
)

def render_prometheus(
    engine: Engine,
    *,
    gates: Sequence[tuple[str, ByteGate]] = (),
    lanes: Sequence[tuple[str, ResourceLane]] = (),
    committers: Sequence[tuple[str, OrderedCommitter]] = (),
    cqs: Sequence[tuple[str, CompletionQueue]] = (),
    prefix: str = "sluice",
) -> str: ...

def encode_pftrace(
    raw_trace_bytes: bytes | bytearray | memoryview,
    *,
    process_name: str = "sluice",
) -> bytes: ...

class PftraceStreamWriter:
    def __init__(
        self, max_bytes: int = 0, process_name: str = "sluice"
    ) -> None: ...
    def write_raw(
        self, raw_trace_bytes: bytes | bytearray | memoryview, /
    ) -> int: ...
    def flush(self) -> bytes: ...
    def finish(self) -> bytes: ...
    def reset(self) -> None: ...
    def size(self) -> int: ...

def encode_otlp_metrics(
    engine: Engine,
    *,
    gates: Sequence[tuple[str, ByteGate]] = (),
    lanes: Sequence[tuple[str, ResourceLane]] = (),
    committers: Sequence[tuple[str, OrderedCommitter]] = (),
    cqs: Sequence[tuple[str, CompletionQueue]] = (),
    service_name: str = "sluice",
) -> bytes: ...

def encode_otlp_traces(
    raw_trace_bytes: bytes | bytearray | memoryview,
    *,
    service_name: str = "sluice",
    wall_clock_offset_ns: int = 0,
) -> bytes: ...
