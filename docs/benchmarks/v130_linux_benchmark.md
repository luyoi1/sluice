# Sluice v1.3.0 (`SLUICE_1.10`) Linux Benchmark Report

> **Date**: 2026-12-25  
> **Host**: `Linux-6.18.65-x86_64-with-glibc2.39` (`x86_64`, `4` container vCPUs)  
> **Toolchain**: GCC 13.3.0 (`-O3 -DNDEBUG` runtime benchmarks; `-O2 -std=c++20` with `CCACHE_DISABLE=1` for single-TU compile benchmarks), Rust (`--release --offline`)  
> **Runner Command**:
> ```bash
> python3 benchmarks/scripts/run_v130_benchmarks.py \
>   --build-dir /tmp/sluice-inc-gcc-rel \
>   --out-dir /tmp/sluice-heavy-v130-bench
> ```
> **Raw JSON Artifacts**: `/tmp/sluice-heavy-v130-bench/{v130_summary,gate_release_batch,live_trace_analyzer,header_split_compile,rust_tower_mixed}.json` (collected in an isolated single-job run at `2026-12-25T06:19:45Z`). Every metric below cites its exact raw JSON file and field path.

---

## 1. `SLUICE_1.10` Batched Release — `slc_gate_release_batch(b=32)` vs `slc_gate_release`

**Command**: `/tmp/sluice-inc-gcc-rel/gate_release_batch_bench --json`  
**Source JSON**: `/tmp/sluice-heavy-v130-bench/gate_release_batch.json` (`gate_release_batch.results[0..1].*`)

| Threads | Batch (`B`) | Total Releases | Single `slc_gate_release` (`Mops/s` / `ns/rel`) | Batch `slc_gate_release_batch` (`Mops/s` / `ns/rel`) | Throughput Speedup | Single P50 / P99 (ns) | Batch P50 / P99 (ns) | JSON Path |
| :---: | :---: | ---: | :---: | :---: | :---: | :---: | :---: | :--- |
| **4T** | 32 | 256,000 | 18.9799 / 210.75 ns | **88.7573 / 45.07 ns** | **`4.68×`** | 81.0 / 1,932.0 | **36.0 / 138.0 (`14.0×` P99)** | `results[0]` |
| **8T** *(4 vCPU)* | 32 | 512,000 | 26.4143 / 302.87 ns | **64.5603 / 123.92 ns** | **`2.44×`** | 88.0 / 2,569.0 | **43.0 / 1,734.0** | `results[1]` |

> Note: `batch_delta_malloc` (`5` at 4T, `13` at 8T; `results[0..1].batch_delta_malloc`) reflects `std::thread` control-block allocations in the benchmark harness window around thread spawn/join; `slc_gate_release_batch()` itself performs zero heap allocations under a single mutex acquisition and single `drain_fifo_locked()`. At 4T (matching the container's 4 physical vCPUs), batched release cuts per-release latency from `210.75 ns` to `45.07 ns` (`4.68×` throughput, `14.0×` lower P99).

---

## 2. `Sluice::telemetry` — `LiveTraceAnalyzer<1024>` Throughput, Zero-Alloc & HOL Detection

**Command**: `/tmp/sluice-inc-gcc-rel/live_trace_analyzer_bench --json`  
**Source JSON**: `/tmp/sluice-heavy-v130-bench/live_trace_analyzer.json` (`live_trace_analyzer.*`)

| Metric | Measured Value | Target / Assertion | JSON Field Path |
| :--- | ---: | :--- | :--- |
| Total Events Ingested | **200,004** (64-event batches) | `>= 100,000` | `live_trace_analyzer.events` |
| Wall Time | **6.319 ms** | — | `live_trace_analyzer.elapsed_ms` |
| **Sustained Ingestion Rate** | **31,651,791.7 events/s** (`31.59 ns/event`) | `>= 100,000 ev/s` (**`316.5×`** headroom) | `live_trace_analyzer.events_per_s`, `ns_per_event` |
| **Steady-State Heap Allocations** | **`delta_malloc = 0`, `delta_free = 0`** (`interpose=true`) | Strict `0 / 0` | `live_trace_analyzer.delta_malloc`, `delta_free` |
| Open-Addressing Table Evictions | **0** | 0 evictions | `live_trace_analyzer.table_evictions` |
| **Injected Committer HOL Detection** | `stalled = true`, `obj_id = 7`, `ordinal = 4242`, `stall_ns = 20,060,000` (`20.06 ms`), `blocked_waiters = 4` | Exact `obj_id=7, ordinal=4242` | `live_trace_analyzer.hol.*` |
| Flight-Recorder `AlertHook` | `alert_triggered = true`, `alert_count = 1,571` | Triggered on HOL breach | `live_trace_analyzer.alert_triggered`, `alert_count` |
| Wait-Reason P99 Attribution | `gate_budget = 33 µs`, `lane_permit = 31 µs` | Matches 2–33.5 µs synthetic distribution | `live_trace_analyzer.wait_p99_us.*` |

---

## 3. Single-TU Split-Header Compile-Time Reduction (`-O2 -std=c++20`, `CCACHE_DISABLE=1`)

**Command**: `python3 benchmarks/scripts/header_split_compile_bench.py --repo-root . --cxx g++ --out-json /tmp/sluice-heavy-v130-bench/header_split_compile.json`  
**Source JSON**: `/tmp/sluice-heavy-v130-bench/header_split_compile.json` (`pairs[0..1].*`, 3 repeats per TU, median reported).

| Header Pair (`pairs[i].pair`) | Flags | Umbrella Median (ms) | Split Header Median (ms) | **Compile-Time Reduction** | Preprocessed Lines (Full -> Split) | JSON Path |
| :--- | :--- | ---: | ---: | ---: | :---: | :--- |
| `<sluice/cxx/coro/task.hpp>` vs `<sluice/cxx/coro.hpp>` | `-O2 -std=c++20 -fno-exceptions -fno-rtti` | 1,723.73 ms | **1,116.40 ms** | **`-35.23%`** | 82,438 -> 66,070 (`-19.85%`) | `pairs[0]` |
| `<sluice/asio/executor.hpp>` vs `<sluice/asio.hpp>` *(asio_mock)* | `-O2 -std=c++20 -DASIO_STANDALONE` | 3,491.48 ms | **2,356.24 ms** | **`-32.51%`** | 141,423 -> 124,779 (`-11.77%`) | `pairs[1]` |

---

## 4. Rust `sluice-tower` — Mixed Fast/Slow Backpressure (`ByteGateLayer` + `TokenLaneLayer` vs FIFO Limit)

**Command**: `cargo run --release --offline --quiet --` (in `benchmarks/cross_lib/rust_tower_bench`, 150 requests: 120 Fast 4 KiB / 1 ms + 30 Slow 64 KiB / 35 ms, concurrency cap `K=4`).  
**Source JSON**: `/tmp/sluice-heavy-v130-bench/rust_tower_mixed.json` (`rust_tower_mixed.*`)

| Backend (`results[i].backend`) | Fast / Slow Reqs | Wall (ms) | Throughput (req/s) | **Fast P50 / P99 (µs)** | Slow P50 / P99 (µs) | Fast P99 Speedup | JSON Path |
| :--- | :---: | ---: | ---: | :---: | :---: | :---: | :--- |
| **`sluice_tower_fast_reserve`** (`K=4, R=2`, `256K/64K`) | 120 / 30 | 558.80 | 268.43 | **70,005.33 / 137,228.38** | 303,384.07 / 558,219.70 | **`2.37×` lower Fast P99 (`-57.8%`)** | `results[0]` |
| `fifo_concurrency_limit_k4` (FIFO `Semaphore(4)`) | 120 / 30 | 353.60 | 424.21 | 165,896.75 / 325,159.09 | 192,617.10 / 353,208.77 | baseline (`1.00×`) | `results[1]` |

> Under heavy slow-request saturation, `sluice-tower`'s `TokenLaneLayer` + `ByteGateLayer` fast-lane reservation isolates short requests from slow head-of-line queueing, cutting Fast-Request P50 by **`2.37×`** (`70.0 ms` vs `165.9 ms`) and Fast-Request P99 by **`2.37×`** (`137.2 ms` vs `325.2 ms`, `rust_tower_mixed.fast_p99_speedup_x = 2.37`).
