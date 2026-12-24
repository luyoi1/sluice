# KNOWN_LIMITATIONS — `modules/control` (`Sluice::control`)

1. **Caller-Driven Control Loop (Zero Hidden Threads)**:
   - `AdaptiveLaneController::step()` and `AdaptiveGateController::step()` do not spawn background threads. Callers invoke `step(now_ns)` periodically (e.g., from a task posted by `SLUICE_1.7` `Timer` onto `Engine`, a `NetLoop` tick, or a dedicated control coroutine).
   - Calling `step()` directly from inside `CompletionQueue::wake_fn` (`SLC_THREAD_CTX_IN_WAKE_FN`) or a `TimerHeap` callback (`SLC_THREAD_CTX_IN_TIMER`) is rejected with `Error::would_deadlock`.

2. **Relaxed-Atomic Cumulative Histogram Snapshots**:
   - Core's 24-bucket `slc_latency_hist_t` uses relaxed atomics without a snapshot lock. `HistogramDelta::diff()` uses saturating per-bucket subtraction and recomputes `count = sum(buckets[0..23])` so bucket sums are always consistent.
   - Under heavy concurrent writes, `delta_sum_us` may briefly skew relative to `count`; if `count == 0`, `HistogramDelta` forces `sum_us = 0` and `max_us = 0`.
   - Bucket 23 (`[2^22, +inf)` µs) only interpolates upward when `cur.max_us > prev.max_us && cur.max_us > 2^22`; otherwise it returns the conservative lower bound `4,194,304` µs.

3. **`ByteGate::set_budget()` Safety Floor (`SLUICE_1.5`)**:
   - When `clamp_oversized == false`, shrinking `total_bytes` below a queued op's `eff_bytes` immediately evicts it with `SLC_ERR_OVER_BUDGET`. `AdaptiveGateConfig` enforces `min_budget_bytes > 0`, and callers must set `min_budget_bytes >= max_expected_request_bytes`.

4. **`CircuitBreaker` Packed Word & Sliding Window Bounds**:
   - `half_open_inflight` and `half_open_success_threshold` are bounded to `[1, 16383]` (14-bit field).
   - `open_gen` is a 48-bit monotonic counter (wraps after ~2.8 × 10^14 Open transitions).
   - Each of the up to 16 sliding buckets packs `[gen_tag:10 | time_tag:14 | total:20 | failures:20]` with saturating counters (max `1,048,575` calls per single bucket slice). Generation ownership is validated against the full 48-bit `state_` generation, buckets are cleared to `(gen_tag, 0, 0, 0)` while `HalfOpen` before publishing `Closed` (and on `reset()`), and sliding-window staleness is enforced via a 64-bit monotonic `max_abs_bucket_` high-water mark (clearing stale buckets across large idle jumps >= `16,368` slices) so long outages or idle gaps never wedge bucket recording or leak stale counts across 1024-open wraparounds. Only a single untouched slot that stays idle while other slots step continuously across an exact multiple of `16,384` buckets (~27.3 minutes at 100 ms/bucket) can alias its 14-bit `time_tag`.
   - If `record_failure()` / `record_success()` for a `Closed` permit is delayed across an `Open -> HalfOpen -> Closed` cycle, `open_gen` verification prevents it from mutating state transitions or triggering false opens. A very late write that passed the initial `Closed` check just before a full cycle is rejected by the in-loop `state_` generation check.

5. **`GcraRateLimiter` Integer Nanosecond Quantization**:
   - Exact emission costs and burst tolerance are computed via overflow-safe 128-bit ceiling division (`ceil(units * period_ns / rate_units)`). For non-dividing rates where `period_ns < rate_units`, long-term throughput is strictly conservative (`<= rate_units / period_ns`) within 1 ns per request.
   - A single request with `cost > burst_units` is always rejected with `exceeds_burst = true` and `retry_after_ns = UINT64_MAX`.

6. **Pure Control-Plane Hedging & Backoff (No Built-in Coroutine Racer)**:
   - `BackoffPolicy` (per-instance SplitMix64 jitter) and `HedgeController` (lock-free `RetryBudget` + GCRA floor) provide pure control-plane pacing and amplification capping without implicit module coupling. Actual coroutine racing remains in higher-level composition (e.g., `Sluice::coro_ext` `when_any` / `with_timeout`).

7. **`CodelShedder` Single-Writer State Machine & Fixed-Point `isqrt_u64`**:
   - `CodelShedder` is a caller-synchronized (single-writer) state machine with zero atomics or mutexes; concurrent callers must serialize `on_dequeue()` externally (e.g., on the queue consumer thread).
   - The `interval / sqrt(count)` control law uses Q16.16 pure-integer Newton-Raphson `isqrt_u64` (zero FPU/`std::sqrt` dependency, ~0.001% relative accuracy across all `uint32_t` counts).

8. **`WeightedFairQuota<MaxTenants>` Inline Bounds & Caller Synchronization**:
   - `MaxTenants` is bounded to `[1, 1024]` at compile time to guarantee bounded inline stack/object footprint with zero heap allocation.
   - `WeightedFairQuota` is a caller-synchronized state machine; concurrent callers must serialize `try_acquire()` / `configure_tenant()` externally. In work-conserving mode, a tenant's own guaranteed + weighted fair share bucket is always checked before the shared pool so idle borrowing by peers cannot starve another tenant's reserved quota.
