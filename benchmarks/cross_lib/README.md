# Sluice Cross-Library Benchmark Suite (`benchmarks/cross_lib/`)

This directory contains **completely isolated** cross-library benchmarks comparing Sluice v1.1 against external C++, Rust, and Python runtimes.

## Dependency Isolation Guarantee

- `benchmarks/cross_lib/CMakeLists.txt` is a **standalone** CMake project and is **never** added to Sluice's root `CMakeLists.txt`.
- Sluice's core C99/C++17 build and all opt-in modules remain 100% zero external runtime dependencies.
- External headers/libraries (Standalone Asio, `libuv`, `NVIDIA/stdexec`, Rust Tokio) are passed explicitly at benchmark configure time from an external staging directory (e.g. `/tmp/sluice-ext/`).

## Suites

1. **Suite 1 — Mixed Fast/Slow + Hard 4 MiB Byte Budget + Strict Ordered Commit**
   - `suite1_mixed_backpressure_bench.cc` (Sluice vs Standalone Asio) + `rust_tokio_suite1/` (Rust Tokio).
   - Workload: 4 worker threads, 90% short requests (`4 KiB`, `20 µs`) + 10% large requests (`1 MiB`, `2 ms`), hard `4 MiB` budget, strict ordinal `0..N-1` ordered commit with commit-hash parity verification.
   - Metrics: Short-Task E2E P50/P99 (`µs`), Large-Task E2E P50/P99 (`µs`), Peak RSS (`VmHWM`), steady-state `delta_malloc`/`delta_free`, throughput (`req/s`).
2. **Suite 2 — TCP Loopback Echo (4 KiB & 64 KiB)**
   - `suite2_net_echo_bench.cc`: Sluice `modules/net` (`io_uring` modern: `SINGLE_ISSUER | DEFER_TASKRUN`, `MSG_RING`, `FIXED_FILES`) vs `libuv` (`uv_tcp_t` + `uv_run`).
   - Metrics: `msg/s`, `MiB/s`, RTT P50/P99 (`µs`), and active `io_uring` capabilities.
3. **Suite 3 — C++26 Sender Scheduling & Single-TU Compile Cost**
   - `suite3_sender_bench.cc`: Sluice `<sluice/execution.hpp>` (`SLUICE_EXEC_STD_INTEROP=0` `-fno-exceptions -fno-rtti` and `SLUICE_EXEC_STD_INTEROP=1` `NVIDIA/stdexec` interop) vs native `NVIDIA/stdexec` (`exec::static_thread_pool`).
   - Metrics: Empty (`0 ns`) and light (`200 ns`) sender scheduling throughput, single-TU `-O2` compile wall-clock time, and binary size.
4. **Suite 4 — Python Concurrency & Rate Limiting**
   - `py_cross_lib_bench.py`: `sluice` (`ByteGate` + `OrderedCommitter.complete_batch` + `_control_ext.GcraRateLimiter`) vs Python stdlib (`asyncio.Semaphore` + `ThreadPoolExecutor` + `dict` reorder + Python token bucket), including `sys._is_gil_enabled()` reporting.

## Quick Run

```bash
python3 benchmarks/cross_lib/run_cross_lib_benchmarks.py \
  --sluice-build /tmp/sluice-w2-gcc-full \
  --sluice-net-build /tmp/sluice-w1-gcc-rel \
  --asio-dir /tmp/sluice-ext/asio/asio/include \
  --libuv-dir /tmp/sluice-ext/libuv/include \
  --libuv-lib /tmp/sluice-ext/libuv-build/libuv.a \
  --stdexec-dir /tmp/sluice-ext/stdexec/include \
  --out-json /tmp/cross_lib_results.json \
  --out-md /tmp/cross_lib_results.md
```

Pass `--smoke` for a fast smoke run.
