# Sluice v1.7.0 — Apple Silicon (`macos-arm64`) Benchmark Report

> **Status**: `TEMPLATE / PENDING REAL-MACHINE RC BACKFILL`
> **Policy**: Zero fabricated numbers. All cells marked `TBD` MUST be populated from an actual Apple Silicon (`arm64`) run on the v1.7.0 RC commit before final release sign-off.

---

## 1. Test Environment (Fill from Real Machine)

| Field | Value |
| :--- | :--- |
| **Commit SHA** | `TBD` (`git rev-parse HEAD`) |
| **Host Hardware** | `TBD` (`sysctl -n machdep.cpu.brand_string`, cores, RAM) |
| **OS / Kernel** | `TBD` (`sw_vers && uname -a`) |
| **Compiler** | `TBD` (`clang++ --version`, AppleClang 17 / LLVM 20) |
| **CMake / Ninja** | `TBD` (`cmake --version && ninja --version`) |
| **Reactor Backend** | `kqueue` (macOS native) |
| **Power / Thermal State** | `TBD` (AC power, low-power mode OFF) |

---

## 2. Reproducible Build & Run Commands

```bash
# 1. Configure Release build with all 6 opt-in modules + benchmarks
cmake -S . -B build-v170-macos-rel -G Ninja \
  -DCMAKE_BUILD_TYPE=Release \
  -DSLUICE_BUILD_TESTS=ON \
  -DSLUICE_BUILD_BENCHMARKS=ON \
  -DSLUICE_BUILD_MODULE_TELEMETRY=ON \
  -DSLUICE_BUILD_MODULE_MICRO=ON \
  -DSLUICE_BUILD_MODULE_NET=ON \
  -DSLUICE_BUILD_MODULE_CORO_EXT=ON \
  -DSLUICE_BUILD_MODULE_CONTROL=ON \
  -DSLUICE_BUILD_MODULE_IPC=ON

cmake --build build-v170-macos-rel -j "$(sysctl -n hw.ncpu)" \
  --target v170_timer_10k_bench core_net_bench micro_vs_core_bench \
           net_c10k_bench test_net_framed_http test_net_uds_udp

# 2. W1-EXEC-SPLIT single-TU compile-time reduction (CCACHE_DISABLE=1)
python3 benchmarks/scripts/run_v170_benchmarks.py \
  --build-dir build-v170-macos-rel \
  --cxx clang++ \
  --compile-only \
  --out-dir /tmp/v170_macos_bench

# 3. W1-CORE-TIMER 10K active short-timeout throughput & tail latency
./build-v170-macos-rel/v170_timer_10k_bench --json \
  > /tmp/v170_macos_bench/v170_timer_10k.json

# 4. Core + Micro + Net (kqueue) reference benchmarks
./build-v170-macos-rel/micro_vs_core_bench --json \
  > /tmp/v170_macos_bench/micro_vs_core.json
./build-v170-macos-rel/core_net_bench --json \
  > /tmp/v170_macos_bench/core_net.json

# 5. UDP GSO/GRO graceful fallback & bounded HTTP POST verification
./build-v170-macos-rel/test_net_uds_udp
./build-v170-macos-rel/test_net_framed_http
```

---

## 3. Results Summary (Pending Real-Machine RC Backfill)

### 3.1 `W1-EXEC-SPLIT` Single-TU Compile Time (`-O2 -std=c++20 -fno-exceptions -fno-rtti`)

| Header / Minimal TU | Median Compile Time (ms) | Preprocessed Lines (`-E`) | Delta vs `execution.hpp` |
| :--- | :---: | :---: | :---: |
| `<sluice/execution.hpp>` (umbrella) | `TBD` | `TBD` | baseline |
| `<sluice/execution/core.hpp>` | `TBD` | `TBD` | `TBD` (target ≤ -60%) |
| `<sluice/execution_coro.hpp>` | `TBD` | `TBD` | `TBD` |
| `<sluice/micro/execution_scheduler.hpp>` | `TBD` | `TBD` | `TBD` |

### 3.2 `W1-CORE-TIMER` 10K Concurrent Short-Timeout Bench (`v170_timer_10k_bench`)

| Scenario | Throughput (ops/s) | p50 (µs) | p99 (µs) | Notes |
| :--- | :---: | :---: | :---: | :--- |
| `ascending_non_min` | `TBD` | `TBD` | `TBD` | `timer_op_mu_ → timer_heap_.mu_` guard active |
| `equal_deadline_tie` | `TBD` | `TBD` | `TBD` | tie-skip guard active |
| `short_timeout_fire` | `TBD` | `TBD` | `TBD` | `cancel_waiters_` zero-waiter fast path |

### 3.3 Core / Micro / `kqueue` Net Baseline

| Benchmark | Metric | Result | Raw JSON Artifact |
| :--- | :--- | :---: | :--- |
| `micro_vs_core_bench` | Micro vs Core dispatch latency / throughput | `TBD` | `micro_vs_core.json` |
| `core_net_bench` | `kqueue` TCP/UDS loopback throughput | `TBD` | `core_net.json` |
| `test_net_uds_udp` | macOS `has_gso=false, has_gro=false` fallback | `TBD` | stdout log |
| `test_net_framed_http` | Bounded POST / anti-smuggling / Slowloris | `TBD` | stdout log |

---

## 4. Artifact Provenance

- Raw JSON logs & command transcripts will be linked here after the Apple Silicon RC run.
