from __future__ import annotations

from types import TracebackType
from typing import Literal, Optional, TypedDict

from ._sluice_ext import ByteGate, Engine, ResourceLane

FAIR_QUOTA_MAX_TENANTS: int

class CodelStatsDict(TypedDict):
    dropping: bool
    drop_count: int
    last_count: int
    min_sojourn_ns: int
    total_dequeued: int
    total_accepted: int
    total_shed: int
    total_prefer_lifo: int
    drop_state_entries: int
    drop_state_exits: int

class TenantQuotaStatsDict(TypedDict):
    registered: bool
    weight: int
    guaranteed_units_per_sec: int
    effective_rate_per_sec: int
    max_burst_units: int
    available_units: int
    acquired_units: int
    borrowed_units: int
    rejected_requests: int

class GcraRateLimiter:
    def __init__(self, rate_per_sec: float, burst: float = 1.0) -> None: ...
    def try_acquire(
        self, cost: float = 1.0, now_ns: Optional[int] = None
    ) -> tuple[bool, int]: ...
    def reset(self, tat_ns: int = 0) -> None: ...
    def stats(self, now_ns: Optional[int] = None) -> dict[str, int]: ...

TokenBucket = GcraRateLimiter

class BreakerPermit:
    @property
    def active(self) -> bool: ...
    @property
    def is_half_open_probe(self) -> bool: ...
    def record_success(self, now_ns: Optional[int] = None) -> None: ...
    def record_failure(self, now_ns: Optional[int] = None) -> None: ...
    def record_success_with_duration(
        self, duration_ns: int, now_ns: Optional[int] = None
    ) -> None: ...
    def record_failure_with_duration(
        self, duration_ns: int, now_ns: Optional[int] = None
    ) -> None: ...
    def release(self) -> None: ...
    def __enter__(self) -> BreakerPermit: ...
    def __exit__(
        self,
        exc_type: Optional[type[BaseException]],
        exc: Optional[BaseException],
        tb: Optional[TracebackType],
    ) -> bool: ...

class CircuitBreaker:
    def __init__(
        self,
        failure_threshold: int = 5,
        open_duration_ms: int = 10000,
        half_open_max_probes: int = 1,
        bucket_duration_ms: int = 100,
        bucket_count: int = 10,
        failure_rate_permille: int = 500,
        half_open_success_threshold: int = 1,
        slow_call_duration_ns: int = 0,
        slow_call_rate_permille: int = 0,
        half_open_warmup_probes: int = 0,
    ) -> None: ...
    def try_acquire(self, now_ns: Optional[int] = None) -> Optional[BreakerPermit]: ...
    def state(self) -> Literal["closed", "open", "half_open"]: ...
    def force_open(self, now_ns: Optional[int] = None) -> None: ...
    def reset(self) -> None: ...
    def stats(self) -> dict[str, int]: ...

class RetryBudget:
    def __init__(
        self,
        min_retries_per_sec: float = 10.0,
        retry_ratio: float = 0.2,
        window_ms: int = 10000,
        max_tokens: Optional[int] = None,
        initial_tokens: int = 0,
    ) -> None: ...
    def record_request(self, now_ns: Optional[int] = None) -> None: ...
    def try_acquire_retry(self, now_ns: Optional[int] = None) -> bool: ...
    def reset(self) -> None: ...
    def stats(self) -> dict[str, int]: ...

class AimdPolicy:
    def __init__(
        self,
        initial_limit: int = 16,
        min_limit: int = 1,
        max_limit: int = 1024,
        target_latency_us: float = 5000.0,
        step_up: int = 1,
        backoff_ratio: float = 0.9,
        min_utilization: float = 0.0,
    ) -> None: ...
    def on_sample(
        self, rtt_ns: int, inflight: int, dropped: bool = False
    ) -> int: ...
    def limit(self) -> int: ...
    def reset(self, limit: Optional[int] = None) -> None: ...

class GradientPolicy:
    def __init__(
        self,
        initial_limit: int = 16,
        min_limit: int = 1,
        max_limit: int = 1024,
        smoothing: float = 0.2,
        tolerance: float = 1.0,
        min_gradient: float = 0.5,
        queue_headroom_scale: float = 1.0,
    ) -> None: ...
    def on_sample(
        self, rtt_ns: int, inflight: int, dropped: bool = False
    ) -> int: ...
    def limit(self) -> int: ...
    def reset(self, limit: Optional[int] = None) -> None: ...

class AdaptiveConcurrency:
    def __init__(
        self,
        mode: Literal["aimd", "gradient"] = "aimd",
        initial_limit: int = 16,
        min_limit: int = 1,
        max_limit: int = 1024,
        target_latency_us: float = 5000.0,
    ) -> None: ...
    def try_acquire(self) -> bool: ...
    def release(
        self, rtt_ns: Optional[int] = None, dropped: bool = False
    ) -> int: ...
    def on_sample(
        self,
        rtt_ns: int,
        inflight: Optional[int] = None,
        dropped: bool = False,
    ) -> int: ...
    def limit(self) -> int: ...
    def inflight(self) -> int: ...
    def stats(self) -> dict[str, int]: ...

class CodelShedder:
    def __init__(
        self,
        target_ns: int = 5000000,
        interval_ns: int = 100000000,
        enable_adaptive_lifo: bool = True,
    ) -> None: ...
    def on_dequeue(
        self, sojourn_ns: int, now_ns: Optional[int] = None
    ) -> tuple[Literal["accept", "shed", "prefer_lifo"], bool, int, int]: ...
    def is_dropping(self) -> bool: ...
    def reset(self) -> None: ...
    def stats(self) -> CodelStatsDict: ...

class WeightedFairQuota:
    @property
    def max_tenants(self) -> int: ...
    def __init__(
        self,
        total_units_per_sec: int = 1000,
        shared_burst_units: int = 1000,
        work_conserving: bool = True,
    ) -> None: ...
    def configure_tenant(
        self,
        tenant_id: int,
        weight: int = 1,
        guaranteed_units_per_sec: int = 0,
        max_burst_units: int = 100,
    ) -> None: ...
    def remove_tenant(self, tenant_id: int, /) -> None: ...
    def try_acquire(
        self,
        tenant_id: int,
        cost: int = 1,
        now_ns: Optional[int] = None,
    ) -> bool: ...
    def try_acquire_ex(
        self,
        tenant_id: int,
        cost: int = 1,
        now_ns: Optional[int] = None,
    ) -> tuple[bool, int]: ...
    def tenant_stats(
        self, tenant_id: int, now_ns: Optional[int] = None
    ) -> TenantQuotaStatsDict: ...
    def reset(self) -> None: ...
    def active_tenants(self) -> int: ...
    def total_weight(self) -> int: ...
    def shared_debt(self) -> int: ...

class CommitterIngressDecisionDict(TypedDict):
    slow_budget_scale_permille: int
    recommended_fast_reserve_bytes: int
    hol_stalled: bool
    stall_ns: int
    window_occupancy_permille: int

class PriorityShedderStatsDict(TypedDict):
    total_dequeued: int
    total_accepted: int
    total_shed: int
    total_prefer_lifo: int
    shed_by_level: list[int]

class TenantConcurrencyStatsDict(TypedDict):
    registered: bool
    max_inflight: int
    max_bytes: int
    current_inflight: int
    current_bytes: int
    rejected_requests: int

class PidPolicy:
    def __init__(
        self,
        initial_limit: int = 16,
        min_limit: int = 1,
        max_limit: int = 1024,
        target_latency_us: float = 5000.0,
        kp: float = 0.5,
        ki: float = 0.05,
        kd: float = 0.1,
        integral_clamp: float = 128.0,
    ) -> None: ...
    def on_sample(
        self, rtt_ns: int, inflight: int, dropped: bool = False
    ) -> int: ...
    def limit(self) -> int: ...
    def reset(self, limit: Optional[int] = None) -> None: ...

class CommitterIngressController:
    def __init__(
        self,
        fast_reserve_min: int = 0,
        fast_reserve_max: int = 0,
        stall_threshold_ns: int = 50000000,
        window_high_water_permille: int = 750,
        min_slow_scale_permille: int = 100,
    ) -> None: ...
    def evaluate_raw(
        self,
        pending_count: int,
        max_reorder_window: int,
        next_commit_ord: int,
        now_ns: Optional[int] = None,
    ) -> CommitterIngressDecisionDict: ...
    def reset(self) -> None: ...

class PriorityLoadShedder:
    def __init__(
        self,
        num_levels: int = 4,
        target_ns: int = 5000000,
        interval_ns: int = 100000000,
        enable_adaptive_lifo: bool = True,
    ) -> None: ...
    def on_dequeue(
        self,
        priority: int,
        sojourn_ns: int,
        now_ns: Optional[int] = None,
    ) -> tuple[Literal["accept", "shed", "prefer_lifo"], bool, int, int]: ...
    def stats(self) -> PriorityShedderStatsDict: ...
    def reset(self) -> None: ...

class TenantConcurrencyQuota:
    @property
    def max_tenants(self) -> int: ...
    def __init__(
        self, total_max_inflight: int, total_max_bytes: int = 0
    ) -> None: ...
    def configure_tenant(
        self, tenant_id: int, max_inflight: int, max_bytes: int = 0
    ) -> None: ...
    def try_acquire(self, tenant_id: int, nbytes: int = 0) -> bool: ...
    def release(self, tenant_id: int, nbytes: int = 0) -> None: ...
    def tenant_stats(self, tenant_id: int) -> TenantConcurrencyStatsDict: ...
    def total_inflight(self) -> int: ...
    def total_bytes(self) -> int: ...
    def reset(self) -> None: ...

class HedgeConfigDict(TypedDict, total=False):
    hedge_delay_ns: int
    max_hedges_per_req: int
    max_hedge_ratio: float
    min_hedges_per_window: int
    window_ns: int

HedgeConfig = HedgeConfigDict

class HedgeStatsDict(TypedDict):
    primary_recorded: int
    hedges_allowed_budget: int
    hedges_allowed_floor: int
    hedges_rejected: int
    current_tokens: int
    hedge_delay_ns: int
    max_hedges_per_req: int

HedgeStats = HedgeStatsDict

class HedgeController:
    def __init__(
        self,
        hedge_delay_ns: int = 10000000,
        max_hedges_per_req: int = 1,
        max_hedge_ratio: float = 0.05,
        min_hedges_per_window: int = 1,
        window_ns: int = 10000000000,
    ) -> None: ...
    @property
    def hedge_delay_ns(self) -> int: ...
    @property
    def max_hedges_per_req(self) -> int: ...
    def record_primary(self, now_ns: Optional[int] = None) -> None: ...
    def try_allow_hedge(self, now_ns: Optional[int] = None) -> bool: ...
    def try_acquire_hedge(self, now_ns: Optional[int] = None) -> bool: ...
    def reset(self) -> None: ...
    def stats(self) -> HedgeStatsDict: ...

LatencySignalName = Literal["mean_us", "p50_us", "p90_us", "p95_us", "p99_us"]
CombineModeName = Literal["independent_sum", "pooled_mix"]
AdaptivePolicyName = Literal["aimd", "gradient", "pid"]

class AdaptiveControllerStatsDict(TypedDict):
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

class AdaptiveLaneStepDict(TypedDict):
    applied: bool
    throttled: bool
    prev_limit: int
    new_limit: int
    new_fast_reserve: int
    observed_latency_us: float
    delta_samples: int
    delta_overloaded: int
    delta_deadline_expired: int

class AdaptiveLaneController:
    def __init__(
        self,
        lane: ResourceLane,
        min_limit: int = 1,
        max_limit: Optional[int] = None,
        fast_reserve_num: int = 0,
        fast_reserve_den: int = 1,
        min_interval_ns: int = 0,
        signal: LatencySignalName = "p99_us",
        use_wait_latency: bool = False,
        combine_mode: CombineModeName = "independent_sum",
        engine: Optional[Engine] = None,
        use_engine_latency: bool = False,
        policy: AdaptivePolicyName = "aimd",
        target_latency_us: float = 5000.0,
        min_utilization: float = 0.5,
        min_samples: int = 16,
        step_up: int = 1,
        backoff_ratio: float = 0.9,
    ) -> None: ...
    def step(self, now_ns: Optional[int] = None) -> AdaptiveLaneStepDict: ...
    def stats(self) -> AdaptiveControllerStatsDict: ...
    def reset(self) -> None: ...

class AdaptiveGateStepDict(TypedDict):
    applied: bool
    throttled: bool
    prev_budget_bytes: int
    new_budget_bytes: int
    new_fast_reserve_bytes: int
    observed_latency_us: float
    delta_samples: int
    delta_overloaded: int
    delta_deadline_expired: int

class AdaptiveGateController:
    def __init__(
        self,
        gate: ByteGate,
        min_budget_bytes: int,
        max_budget_bytes: int,
        fast_reserve_num: int = 0,
        fast_reserve_den: int = 1,
        unit_quantum_bytes: int = 1,
        min_interval_ns: int = 0,
        signal: LatencySignalName = "p99_us",
        include_wait_latency: bool = True,
        combine_mode: CombineModeName = "independent_sum",
        engine: Optional[Engine] = None,
        use_engine_exec_latency: bool = True,
        policy: AdaptivePolicyName = "aimd",
        target_latency_us: float = 5000.0,
        min_utilization: float = 0.5,
        min_samples: int = 16,
        step_up: int = 1,
        backoff_ratio: float = 0.9,
    ) -> None: ...
    def step(self, now_ns: Optional[int] = None) -> AdaptiveGateStepDict: ...
    def stats(self) -> AdaptiveControllerStatsDict: ...
    def reset(self) -> None: ...

