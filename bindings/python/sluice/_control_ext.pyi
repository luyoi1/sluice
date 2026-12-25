from __future__ import annotations

from types import TracebackType
from typing import Literal, Optional, TypedDict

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
