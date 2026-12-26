from __future__ import annotations

from typing import Any, Literal, Mapping, Optional, Sequence, TypedDict

from ._sluice_ext import (
    ByteGate,
    CompletionQueue,
    Engine,
    OrderedCommitter,
    ResourceLane,
)

ModuleSnapshotKind = Literal[
    "micro_pool",
    "sharded_byte_cache",
    "net_loop",
    "circuit_breaker",
    "retry_budget",
    "gcra_rate_limiter",
    "adaptive_controller",
    "codel_shedder",
    "hedge_controller",
    "ipc_ring",
    "weighted_fair_quota",
    "tenant_concurrency_quota",
    "priority_load_shedder",
    "committer_ingress",
    "shm_slab_pool",
    "task_group",
]

MODULE_SNAPSHOT_KINDS: tuple[ModuleSnapshotKind, ...]

class MicroPoolSnapshotDict(TypedDict, total=False):
    worker_count: int
    deque_capacity: int
    inbox_capacity: int
    parked_workers: int
    active_searchers: int
    closing: bool
    tasks_executed: int
    steals_succeeded: int
    lifo_hits: int
    parks: int
    wakeups: int
    tasks_pushed: int
    batch_posts: int
    post_overloaded: int
    external_help_executed: int

class ShardedByteCacheSnapshotDict(TypedDict, total=False):
    shard_count: int
    total_backing_bytes: int
    total_cached_idle: int
    active_direct_leases: int
    fast_hits: int
    core_refills: int
    core_shrinks: int
    core_bypasses: int
    peer_reclaims: int
    remote_returns: int
    refill_fallbacks: int

class NetLoopSnapshotDict(TypedDict, total=False):
    slot_capacity: int
    active_fds: int
    active_ops: int
    inflight_external_refs: int
    kevent_polls: int
    kevent_events_dispatched: int
    wake_triggers: int
    wake_events_received: int
    bytes_read: int
    bytes_written: int
    read_throttles: int
    read_resumes: int
    ops_cancelled: int
    stale_event_drops: int
    cq_events_drained: int
    resume_nodes_drained: int

class CircuitBreakerSnapshotDict(TypedDict, total=False):
    state: int | Literal["closed", "open", "half_open"]
    half_open_inflight: int
    open_gen: int
    transitions_to_open: int
    transitions_to_closed: int
    rejected_open: int
    rejected_half_open_full: int
    probes_succeeded: int
    probes_failed: int
    probes_aborted: int

class RetryBudgetSnapshotDict(TypedDict, total=False):
    tokens: int
    deposits: int
    retries_allowed_budget: int
    retries_allowed_floor: int
    retries_rejected: int

class GcraRateLimiterSnapshotDict(TypedDict, total=False):
    rate_units: int
    period_ns: int
    burst_units: int
    emission_interval_ns: int
    burst_tolerance_ns: int
    tat_ns: int
    debt_ns: int
    remaining_burst_units: int

class AdaptiveControllerSnapshotDict(TypedDict, total=False):
    current_limit: int
    prev_limit: int
    min_limit: int
    max_limit: int
    fast_reserve: int
    observed_latency_us: float
    delta_samples: int
    delta_overloaded: int
    delta_deadline_expired: int
    total_steps: int
    total_applied: int
    total_increases: int
    total_decreases: int
    total_throttled: int

class CodelShedderSnapshotDict(TypedDict, total=False):
    dropping: bool
    drop_count: int
    min_sojourn_ns: int
    total_dequeued: int
    total_accepted: int
    total_shed: int
    total_lifo_preferred: int
    total_prefer_lifo: int
    drop_transitions: int
    drop_state_entries: int

class HedgeControllerSnapshotDict(TypedDict, total=False):
    primary_recorded: int
    hedges_allowed: int
    hedges_allowed_budget: int
    hedges_allowed_floor: int
    hedges_rejected: int
    tokens_available: int
    current_tokens: int
    active_window_hedges: int

class IpcRingSnapshotDict(TypedDict, total=False):
    data_capacity: int
    write_pos: int
    read_pos: int
    used_bytes: int
    frames_committed: int
    bytes_committed: int
    frames_consumed: int
    bytes_consumed: int
    epoch: int
    producer_closed: bool
    consumer_closed: bool

class WeightedFairQuotaSnapshotDict(TypedDict, total=False):
    total_units_per_sec: int
    shared_burst_units: int
    registered_tenants: int
    work_conserving: bool
    total_acquired_units: int
    total_borrowed_units: int
    total_rejected_requests: int

class TenantConcurrencyQuotaSnapshotDict(TypedDict, total=False):
    registered: bool
    max_inflight: int
    max_bytes: int
    current_inflight: int
    current_bytes: int
    rejected_requests: int

class PriorityLoadShedderSnapshotDict(TypedDict, total=False):
    total_dequeued: int
    total_accepted: int
    total_shed: int
    total_prefer_lifo: int
    shed_by_level: Sequence[int]

class CommitterIngressSnapshotDict(TypedDict, total=False):
    slow_budget_scale_permille: int
    recommended_fast_reserve_bytes: int
    hol_stalled: bool
    stall_ns: int
    window_occupancy_permille: int

class ShmSlabPoolSnapshotDict(TypedDict, total=False):
    pool_id: int
    slot_bytes: int
    slot_count: int
    active_slots: int
    epoch: int
    alloc_count: int
    release_count: int
    reclaim_count: int

class TaskGroupSnapshotDict(TypedDict, total=False):
    group_id: int
    active_tasks: int
    completed_tasks: int
    cancelled_tasks: int
    cancelled: bool
    has_error: bool

ModuleSnapshotInput = Mapping[str, Any] | object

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
    micro_pools: Sequence[tuple[str, MicroPoolSnapshotDict | ModuleSnapshotInput]] = (),
    byte_caches: Sequence[tuple[str, ShardedByteCacheSnapshotDict | ModuleSnapshotInput]] = (),
    net_loops: Sequence[tuple[str, NetLoopSnapshotDict | ModuleSnapshotInput]] = (),
    circuit_breakers: Sequence[tuple[str, CircuitBreakerSnapshotDict | ModuleSnapshotInput]] = (),
    retry_budgets: Sequence[tuple[str, RetryBudgetSnapshotDict | ModuleSnapshotInput]] = (),
    gcra_limiters: Sequence[tuple[str, GcraRateLimiterSnapshotDict | ModuleSnapshotInput]] = (),
    adaptive_controllers: Sequence[tuple[str, AdaptiveControllerSnapshotDict | ModuleSnapshotInput]] = (),
    codel_shedders: Sequence[tuple[str, CodelShedderSnapshotDict | ModuleSnapshotInput]] = (),
    hedge_controllers: Sequence[tuple[str, HedgeControllerSnapshotDict | ModuleSnapshotInput]] = (),
    ipc_rings: Sequence[tuple[str, IpcRingSnapshotDict | ModuleSnapshotInput]] = (),
    fair_quotas: Sequence[tuple[str, WeightedFairQuotaSnapshotDict | ModuleSnapshotInput]] = (),
    tenant_quotas: Sequence[tuple[str, TenantConcurrencyQuotaSnapshotDict | ModuleSnapshotInput]] = (),
    priority_shedders: Sequence[tuple[str, PriorityLoadShedderSnapshotDict | ModuleSnapshotInput]] = (),
    committer_ingresses: Sequence[tuple[str, CommitterIngressSnapshotDict | ModuleSnapshotInput]] = (),
    shm_slab_pools: Sequence[tuple[str, ShmSlabPoolSnapshotDict | ModuleSnapshotInput]] = (),
    task_groups: Sequence[tuple[str, TaskGroupSnapshotDict | ModuleSnapshotInput]] = (),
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
    def record_module_snapshot(
        self,
        kind: ModuleSnapshotKind,
        ts_ns: int,
        obj_id: int,
        snapshot: ModuleSnapshotInput,
    ) -> bool: ...
    def record_micro_pool_stats(
        self, ts_ns: int, obj_id: int, snapshot: MicroPoolSnapshotDict | ModuleSnapshotInput
    ) -> bool: ...
    def record_sharded_byte_cache_stats(
        self, ts_ns: int, obj_id: int, snapshot: ShardedByteCacheSnapshotDict | ModuleSnapshotInput
    ) -> bool: ...
    def record_net_loop_stats(
        self, ts_ns: int, obj_id: int, snapshot: NetLoopSnapshotDict | ModuleSnapshotInput
    ) -> bool: ...
    def record_circuit_breaker_stats(
        self, ts_ns: int, obj_id: int, snapshot: CircuitBreakerSnapshotDict | ModuleSnapshotInput
    ) -> bool: ...
    def record_retry_budget_stats(
        self, ts_ns: int, obj_id: int, snapshot: RetryBudgetSnapshotDict | ModuleSnapshotInput
    ) -> bool: ...
    def record_gcra_rate_limiter_stats(
        self, ts_ns: int, obj_id: int, snapshot: GcraRateLimiterSnapshotDict | ModuleSnapshotInput
    ) -> bool: ...
    def record_adaptive_controller_stats(
        self, ts_ns: int, obj_id: int, snapshot: AdaptiveControllerSnapshotDict | ModuleSnapshotInput
    ) -> bool: ...
    def record_codel_shedder_stats(
        self, ts_ns: int, obj_id: int, snapshot: CodelShedderSnapshotDict | ModuleSnapshotInput
    ) -> bool: ...
    def record_hedge_controller_stats(
        self, ts_ns: int, obj_id: int, snapshot: HedgeControllerSnapshotDict | ModuleSnapshotInput
    ) -> bool: ...
    def record_ipc_ring_stats(
        self, ts_ns: int, obj_id: int, snapshot: IpcRingSnapshotDict | ModuleSnapshotInput
    ) -> bool: ...
    def record_weighted_fair_quota_stats(
        self, ts_ns: int, obj_id: int, snapshot: WeightedFairQuotaSnapshotDict | ModuleSnapshotInput
    ) -> bool: ...
    def record_tenant_concurrency_quota_stats(
        self, ts_ns: int, obj_id: int, snapshot: TenantConcurrencyQuotaSnapshotDict | ModuleSnapshotInput
    ) -> bool: ...
    def record_priority_load_shedder_stats(
        self, ts_ns: int, obj_id: int, snapshot: PriorityLoadShedderSnapshotDict | ModuleSnapshotInput
    ) -> bool: ...
    def record_committer_ingress_stats(
        self, ts_ns: int, obj_id: int, snapshot: CommitterIngressSnapshotDict | ModuleSnapshotInput
    ) -> bool: ...
    def record_shm_slab_pool_stats(
        self, ts_ns: int, obj_id: int, snapshot: ShmSlabPoolSnapshotDict | ModuleSnapshotInput
    ) -> bool: ...
    def record_task_group_stats(
        self, ts_ns: int, obj_id: int, snapshot: TaskGroupSnapshotDict | ModuleSnapshotInput
    ) -> bool: ...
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
    micro_pools: Sequence[tuple[str, MicroPoolSnapshotDict | ModuleSnapshotInput]] = (),
    byte_caches: Sequence[tuple[str, ShardedByteCacheSnapshotDict | ModuleSnapshotInput]] = (),
    net_loops: Sequence[tuple[str, NetLoopSnapshotDict | ModuleSnapshotInput]] = (),
    circuit_breakers: Sequence[tuple[str, CircuitBreakerSnapshotDict | ModuleSnapshotInput]] = (),
    retry_budgets: Sequence[tuple[str, RetryBudgetSnapshotDict | ModuleSnapshotInput]] = (),
    gcra_limiters: Sequence[tuple[str, GcraRateLimiterSnapshotDict | ModuleSnapshotInput]] = (),
    adaptive_controllers: Sequence[tuple[str, AdaptiveControllerSnapshotDict | ModuleSnapshotInput]] = (),
    codel_shedders: Sequence[tuple[str, CodelShedderSnapshotDict | ModuleSnapshotInput]] = (),
    hedge_controllers: Sequence[tuple[str, HedgeControllerSnapshotDict | ModuleSnapshotInput]] = (),
    ipc_rings: Sequence[tuple[str, IpcRingSnapshotDict | ModuleSnapshotInput]] = (),
    fair_quotas: Sequence[tuple[str, WeightedFairQuotaSnapshotDict | ModuleSnapshotInput]] = (),
    tenant_quotas: Sequence[tuple[str, TenantConcurrencyQuotaSnapshotDict | ModuleSnapshotInput]] = (),
    priority_shedders: Sequence[tuple[str, PriorityLoadShedderSnapshotDict | ModuleSnapshotInput]] = (),
    committer_ingresses: Sequence[tuple[str, CommitterIngressSnapshotDict | ModuleSnapshotInput]] = (),
    shm_slab_pools: Sequence[tuple[str, ShmSlabPoolSnapshotDict | ModuleSnapshotInput]] = (),
    task_groups: Sequence[tuple[str, TaskGroupSnapshotDict | ModuleSnapshotInput]] = (),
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
