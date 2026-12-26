# Known Limitations — `modules/telemetry` (`Sluice::telemetry`)

1. **Host/Observer-Thread Only (Non-Blocking Callback Law)**:
   - All serializers (`PrometheusFormatter`, `format_prometheus`, `format_otlp_metrics_json`,
     `encode_otlp_metrics_protobuf`, `format_otlp_traces_json`, `encode_otlp_traces_protobuf`,
     `PftraceBuilder`, `PftraceStreamWriter`) allocate `std::string` / STL containers and are
     strictly host or observer-thread utilities.
   - Never invoke them from `CompletionQueue::wake_fn` (`SLC_THREAD_CTX_IN_WAKE_FN`),
     `TimerHeap` callbacks, or inline `ResourceLane` leaf/done callbacks.
   - Underlying `slc_*_get_stats()` and `slc_*_get_latency()` snapshots are lock-free and
     allocation-free; serialize snapshots off the hot path.

2. **Relaxed-Atomic Histogram Consistency**:
   - `LatencyHistogram::snapshot()` reads `total_samples`, `sum_us`, `max_us`, and
     `buckets[0..23]` with `memory_order_relaxed`. Under concurrent writes, `sum(buckets)` may
     temporarily differ from `total_samples`.
   - `normalize_latency_hist()` resolves this by setting `effective_count = sum(buckets[0..23])`
     so Prometheus (`le="+Inf" == _count`) and OTLP (`sum(bucketCounts) == count`) always emit
     internally valid histograms. Individual `sum_us` and `max_us` remain best-effort point-in-time
     estimates.

3. **Zero-Dep Wire Formats (No Built-In HTTP/gRPC Client)**:
   - `Sluice::telemetry` produces spec-compliant byte buffers (Prometheus text v0.0.4, OTLP JSON,
     OTLP Protobuf wire, Perfetto `.pftrace` Protobuf wire) with zero external dependencies.
     Transport (HTTP scrape endpoint, OTLP/HTTP, TLS, retry/backoff) is left to the host runtime.

4. **Perfetto `cause_id` Streaming vs. Batch Semantics**:
   - `PftraceBuilder` emits monotonic 64-bit per-edge flow IDs (chunked at 1024 edges per
     trigger packet; `tools/sluice_trace_analyze.py --pftrace` likewise chunks at 1024 edges)
     to render a clean 1-to-N causal star without bit-truncation collisions or prematurely
     closing `terminating_flow_ids`.
   - `PftraceStreamWriter` uses fixed-capacity, zero-heap-allocation 4-way set-associative
     `FixedUuidCache` deduplication caches (`256` primitive slots / `64 sets × 4 ways` and
     `512` counter slots / `128 sets × 4 ways`; ~6.3 KiB inline storage) with deterministic
     per-set FIFO eviction to guarantee strict `O(1)` tracking memory and `O(1)` lookup/insert
     regardless of stream length or unique track cardinality. If unique active tracks exceed
     cache capacity and evict an entry, the next event for that UUID idempotently re-emits its
     identical `TrackDescriptor`. Long-running streams should periodically drain encoded bytes
     via `take()` so the output wire buffer remains bounded as well. It emits linear
     `flow_ids = [cause_id]` on trigger and cancelled events without `terminating_flow_ids`
     (no event buffering required).
   - When a `CANCEL_TRIGGER` event was dropped from `TraceRing`, batch emitters synthesize a root
     marker tagged `synthetic_root=true` at the earliest victim timestamp so no dangling
     `terminating_flow_ids` are emitted.

5. **OTLP Trace Timestamp Domain**:
   - `slc_trace_event_t::ts_ns` uses `slc_monotonic_now_ns()` (monotonic clock, not wall-clock
     Unix epoch). `format_otlp_traces_json()` / `encode_otlp_traces_protobuf()` accept an
     optional `wall_clock_offset_ns` parameter to shift monotonic spans into Unix epoch
     nanoseconds; hosts correlating traces across processes can compute this offset with
     `sluice::telemetry::otlp_wall_clock_offset_ns()` (zero global state, zero heap allocation,
     midpoint-bracketed calibration against `std::chrono::system_clock`).

6. **OTLP `asInt` Signed 64-bit Representation**:
   - `NumberDataPoint.as_int` (`sfixed64`) covers `[INT64_MIN, INT64_MAX]`. Monotonic counters
     and byte totals in Sluice remain well below `2^63 - 1`.
