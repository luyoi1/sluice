from __future__ import annotations

from typing import Optional, Sequence, TypedDict

from ._sluice_ext import (
    ByteGate,
    CompletionQueue,
    Engine,
    OrderedCommitter,
    ResourceLane,
)

class CommitterHolDict(TypedDict):
    stalled: bool
    obj_id: int
    ordinal: int
    ticket_id: int
    stall_ns: int
    blocked_waiters: int

class LiveAnalysisDict(TypedDict):
    events_processed: int
    table_evictions: int
    alert_triggered: bool
    alert_reason_mask: int
    wait_reason_p99_us: dict[int, int]
    committer_hol: CommitterHolDict
    cancel_storm_top: list[tuple[int, int]]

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

class LiveTraceAnalyzer:
    def __init__(
        self,
        hol_stall_threshold_ns: int = 10000000,
        cancel_storm_threshold: int = 32,
        wait_p99_threshold_ns: int = 50000000,
    ) -> None: ...
    def ingest_raw(
        self, raw_trace_bytes: bytes | bytearray | memoryview, /
    ) -> int: ...
    def snapshot(self, now_ns: Optional[int] = None) -> LiveAnalysisDict: ...
    def reset(self) -> None: ...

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

def otlp_wall_clock_offset_ns() -> int: ...

class HdrHistogram:
    def __init__(self) -> None: ...
    def record(self, value_ns: int) -> None: ...
    def record_n(self, value_ns: int, count: int) -> None: ...
    def reset(self) -> None: ...
    def merge(self, other: HdrHistogram) -> None: ...
    def diff(self, earlier: HdrHistogram) -> HdrHistogram: ...
    def percentile(self, q: float) -> int: ...
    def encode_otlp_exponential(
        self,
        name: str,
        *,
        description: str = "",
        unit: str = "ns",
        start_time_unix_ns: int = 0,
        time_unix_ns: int = 0,
    ) -> bytes: ...
    @property
    def count(self) -> int: ...
    @property
    def sum(self) -> int: ...
    @property
    def min_value(self) -> int: ...
    @property
    def max_value(self) -> int: ...
    @property
    def mean(self) -> float: ...
    @property
    def p50(self) -> int: ...
    @property
    def p90(self) -> int: ...
    @property
    def p95(self) -> int: ...
    @property
    def p99(self) -> int: ...
    @property
    def p999(self) -> int: ...
    @property
    def num_buckets(self) -> int: ...
