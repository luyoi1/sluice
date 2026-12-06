# Sluice

**Sluice** is a zero-dependency C99 black-box thread-pool and deterministic concurrency library (`libsluice`), paired with a header-only C++17/20 RAII wrapper (`sluice/sluice.hpp`) and an optional header-only Standalone Asio executor/coroutine adapter (`sluice/asio.hpp`).

## Key Capabilities

- **Cgroup-aware fixed-stack worker pool & cross-platform runtime**: Auto-detects concurrency on Linux via `min(sched_getaffinity, cgroup cpu.max ancestor chain)`, on macOS via `sysconf`, and on Windows via `GetProcessGroupAffinity` / `GetProcessAffinityMask` / `GetActiveProcessorCount` + Job Object CPU rate control (`QueryInformationJobObject`), running workers with configurable large stacks (default 8 MiB, page-aligned) and POSIX fork generation protection. Supports Linux (`x86_64` / `aarch64`), macOS Apple Silicon (`arm64` Darwin via `CLOCK_UPTIME_RAW` + chunked `pthread_cond_timedwait_relative_np` waits and `@rpath/libsluice.0.dylib`), and native Windows (`x64` MSVC & MinGW-w64 via `SRWLOCK` + `CONDITION_VARIABLE`, `QueryPerformanceCounter`, `_beginthreadex`, `thread_local`, and MSVC `sluice.dll` / MinGW `libsluice.dll` with exact 64-symbol `cmake/sluice.def`).
- **Intrusive priority & fast/slow scheduling**: `P0_Egress > P1_Compute > P2_Ingress` with Fast/Slow weighted deficit scheduling and epoch aging.
- **ByteGate admission control & two-stage lease shrinking**: Unified Fast/Slow memory-budget gating with dedicated `fast_reserve_bytes`, slow-saturation fast-reserve isolation, symmetric anti-starvation skip limits, generational one-shot lease tokens, and **`SLUICE_1.2` two-stage in-place lease shrinking (`slc_gate_shrink_lease` / `LeaseGuard::shrink`)** to release excess reserved memory early without dropping concurrency ownership.
- **ResourceLane(0..K-1) bounded concurrency & zero-alloc priority queue**: Enforces bounded leaf-only critical sections with reserved fast permits (`fast_reserve_k`), zero-hijack `slc_lane_run_sync` permit handoff, lock-step cancellation, and **`SLUICE_1.2` zero-allocation intrusive Red-Black Tree + FIFO dual-view numeric priority queue** (`slc_lane_run_sync_prio` / `slc_lane_run_async_prio`, full `uint64_t priority_key`, deterministic FIFO tie-breaking, and `kMaxIntraClassSkips=8` bounded intra-class anti-starvation).
- **OrderedCommitter & TaskGroup**: Bounded-window `P0_Egress` sequential commit buffer (`SLC_ERR_WOULD_DEADLOCK` self-reentry guard) plus `Open -> Sealed -> Drained` structured task groups with suffix pruning cancellation and `MinOrdinalError` tracking.
- **Lock-free `SLUICE_1.1`/`1.3` snapshots, histograms & MPSC `CompletionQueue`**: Allocation-free, lock-free `slc_*_get_stats` / `.stats()` inspection across Engine, ByteGate, ResourceLane, OrderedCommitter, and TaskGroup with forward/backward `struct_size` ABI negotiation; plus **`SLUICE_1.3`** lock-free Vyukov MPSC `CompletionQueue` (`slc_cq_*` with coalesced `wake_fn`), overload fast-reject (`SLC_ERR_OVERLOADED`), `LAZY`/`ACTIVE` queue deadlines (`SLC_ERR_DEADLINE_EXCEEDED`), 24-bucket logarithmic latency histograms (`slc_gate_get_latency` / `slc_lane_get_latency`), and non-blocking `TaskGroup`/`OrderedCommitter` notifications (`slc_group_notify_on_drained` / `slc_committer_notify_on_done`).
- **Zero-allocation & binary hygiene discipline**: Strict 64-symbol export whitelist (`SLUICE_1.0` + `SLUICE_1.1` + `SLUICE_1.2` + `SLUICE_1.3`), Debian Bullseye release profile verification (`--release-profile bullseye`: `GLIBC <= 2.31`, `GLIBCXX <= 3.4.28`, `CXXABI <= 1.3.12`, `GCC <= 7.0.0`, optional `--expect-static-cpp`), macOS `arm64` Mach-O export/`@rpath` audit, and cross-DSO zero-allocation verification (`dlsym` `malloc`/`free` interposition on Linux; `malloc_logger` interposition on macOS).
- **Three-layer public headers**:
  - `sluice/sluice_c.h`: Pure C99 ABI (`-std=c99 -Werror` clean, zero STL/Asio, versioned `SLUICE_1.0`, `SLUICE_1.1`, `SLUICE_1.2`, & `SLUICE_1.3` exports — 64 symbols total).
  - `sluice/sluice.hpp`: Zero-dependency C++17/20 RAII wrappers (`Engine`, `ByteGate`, `LeaseGuard`, `ResourceLane`, `OrderedCommitter`, `TaskGroup`, `CompletionQueue`, `CqNode`, `OpAttrs`, `GateOptions`, `LaneOptions`, `with_current_slot`).
  - `sluice/asio.hpp`: Optional header-only Standalone Asio executor and C++20 `co_await` adapter (`async_acquire`, `async_with_permit`, `asio::cancel_after` + `asio::strand`).

## Compatibility & Zero-Regression Guarantee

- **Drop-in forward ABI compatibility without relinking**: Existing binaries compiled and linked against `SLUICE_1.0` (`38` symbols), `SLUICE_1.1` (`+5` stats symbols), or `SLUICE_1.2` (`+3` shrink/prio symbols) run unmodified (`LD_BIND_NOW=1`) against `SLUICE_1.3` (`+18` symbols, `64` total exports; `libsluice.so.0` / `MACHO_COMPATIBILITY_VERSION 1.0.0`, `MACHO_CURRENT_VERSION 1.3.0`) with zero relinking required.
- **Zero symbol-version creep for legacy C++ callers**: C++17/20 `ResourceLane::run_sync` / `run_async` remain distinct non-overloaded methods from `run_sync_prio` / `run_async_prio` and `run_async_ex`, ensuring legacy C++ consumers bind exclusively to `@SLUICE_1.0` symbols with zero unintended `SLUICE_1.1` / `SLUICE_1.2` / `SLUICE_1.3` dependencies.
- **Extensible observation structs**: `slc_*_stats_t` preserves caller-supplied `struct_size` and negotiates layout `abi_version` across major version 1 (`SLC_ABI_VERSION_1_1` for Engine/Committer/Group and legacy Gate/Lane prefixes; `SLC_ABI_VERSION_1_3` for `v0.3.0` Gate/Lane tail extensions).

## Build, Examples & Install

```bash
cmake -S . -B build -G Ninja -DCMAKE_BUILD_TYPE=Release -DSLUICE_BUILD_EXAMPLES=ON
cmake --build build -j 8
ctest --test-dir build --output-on-failure
```

To enable Standalone Asio integration & chaos tests (C++17/20):

```bash
cmake -S . -B build -G Ninja \
  -DCMAKE_BUILD_TYPE=Release \
  -DSLUICE_BUILD_ASIO_TESTS=ON \
  -DSLUICE_BUILD_EXAMPLES=ON \
  -DCMAKE_PREFIX_PATH=/path/to/asio_prefix
cmake --build build -j 8
ctest --test-dir build --output-on-failure
```

To build and verify on Windows (x64 MSVC):

```powershell
cmake -S . -B build -G "Visual Studio 17 2022" -A x64 `
  -DSLUICE_BUILD_SHARED=ON -DSLUICE_BUILD_TESTS=ON -DSLUICE_BUILD_EXAMPLES=ON -DSLUICE_BUILD_BENCHMARKS=ON
cmake --build build --config Release --parallel
ctest --test-dir build -C Release --no-tests=error --output-on-failure
```

Under MSVC, the Windows shared build produces `sluice.dll` and import library `sluice.lib` (under MinGW-w64, CMake's defaults are `libsluice.dll` and `libsluice.dll.a`), exporting strictly the 64 C99 `slc_*` symbols defined in `cmake/sluice.def` (zero C++ or test-hook exports), suitable for both link-time import and runtime `LoadLibraryW` + `GetProcAddress` loading. For static linking on Windows (`-DSLUICE_BUILD_SHARED=OFF`), CMake propagates `SLC_STATIC=1` / `SLUICE_STATIC=1` automatically via `Sluice::sluice`.

To install and consume via CMake `find_package(Sluice CONFIG REQUIRED)` (verified for both Shared and Static builds by `tests/scripts/test_install_package.sh`):

```cmake
find_package(Sluice CONFIG REQUIRED)
target_link_libraries(my_target PRIVATE Sluice::sluice)
```

Runnable examples under `examples/`:
- `examples/c99_gate_lane_committer.c` — Pure C99 `ByteGate -> ResourceLane -> OrderedCommitter` pipeline with `SLUICE_1.1` stats.
- `examples/cpp_raii_pipeline.cc` — C++17 RAII wrappers, `LeaseGuard`, and `with_current_slot` scoped worker scratch.
- `examples/asio_coro_pipeline.cc` — C++20 `co_spawn`, `asio::strand`, `async_acquire`, `async_with_permit`, and `OrderedCommitter`.

---

## Real-World End-to-End Benchmark (48 Tasks / 610 Pages)

To evaluate Sluice under realistic mixed-latency CPU contention—rather than synthetic sleep loops—we integrated Sluice purely as an external C99 black-box scheduler (`include/sluice/sluice_c.h`) driving a **48-task / 610-page mixed document conversion workload (short 1–4p & long 5–50p)** comprising page rasterization, ONNX Runtime CPU layout/table/OCR inference, OpenCV preprocessing, and DOCX/PPTX export. Zero model parameters, weights, precision, or underlying engine algorithms were altered.

> **Scope note:** Sluice itself has zero third-party dependencies. External conversion SDKs are not bundled in this repository; see [Reproducing Scheduling Behavior](#reproducing-scheduling-behavior) below for self-contained open-source tests.

### 1. Test Environment & Topology

- **Hardware:** AMD EPYC 9B45 (8 physical cores / 16 logical threads, single NUMA node), 62 GiB RAM, 0 swap, Linux x86_64.
- **CPU Isolation & Same-Window Anchor:** Each run executed sequentially in an isolated process under exclusive CPU allocation, anchored against an un-gated baseline (`Anchor`) run back-to-back in the same session.
- **Sluice Topology:**
  1. **Admission (`ByteGate`):** `slc_gate_acquire_async` enforces a hard byte budget (`budget_mb`) with dedicated `fast_reserve_mb`.
  2. **Execution (`Engine` + `TaskGroup`):** `PriorityPool` schedules `SLC_LANE_FAST` (`pages <= 4`) and `SLC_LANE_SLOW` (`pages > 4`) with `3:1` weighted deficit + epoch aging (`64`).
  3. **Bounded AI Slots (`ResourceLane`):** `ResourceLane(K)` caps concurrent heavy engine slots at `K`, reserving `R` permits (`fast_reserve_k`) for short documents (`ByteGate -> ResourceLane` acyclic order).
  4. **Ordered Egress (`OrderedCommitter`):** Out-of-order worker outputs commit in strict `0..47` sequence via `slc_committer_submit` on `P0_Egress`.

### 2. Mixed Workload & Configuration Matrix

- **Workload:** 24 stratified documents (305 unique pages) exported to both DOCX and PPTX (**48 tasks / 610 pages total**: 16 `SLC_LANE_FAST` short tasks 1–4p, 32 `SLC_LANE_SLOW` long tasks up to 50p, `est = min(512 + 128 * pages, 4096)` MiB).

| Profile | Workers (`W`) / Lanes (`K`) / Fast Reserve (`R`) | `ByteGate` (`budget / fast_reserve` MiB) | `reorder_win` | Inference Tuning | Goal |
| :--- | :---: | :---: | :---: | :--- | :--- |
| `B0` (Serial Baseline) | `T=1 / M=1` | — | — | Default (`I=8`) | Single-thread reference |
| `B1` (Naïve Pool, Pre-Tuning) | `T=4,M=4` / `T=8,M=1` | — | — | Default (`I=8`) | Un-gated contention & RSS baseline |
| `Step 2A (T8/M8)` | `T=8 / M=8` | — | — | `I=1, spin=0` | Peak un-gated throughput / high RSS reference |
| `Anchor` (Same-Window Un-Gated) | `T=4 / M=4` | — | — | `I=2, spin=0` | Same-window un-gated baseline |
| **`S1`** / **`S1_v2`** (Strict RSS Cap) | `4 / 4 / 1` | `12,288 / 3,072` | `16` | `I=2, spin=0` | Before (`S1`) & after (`S1_v2`) `fast_skip` & `run_sync` fixes |
| **`S5`** (Matched Slow + Fast Preempt) | `5 / 5 / 1` | `18,432 / 2,048` | `16` | `I=2, spin=0` | Match Anchor's 4 slow slots + 1 dedicated fast slot |
| **`S6`** (High-Tput Bounded RSS) | `7 / 6 / 1` | `22,528 / 2,048` | `32` | `I=2, spin=0` | Surpass Anchor throughput while cutting RSS vs `2A-T8` |

### 3. Four-Dimensional Results

| Configuration | Convert Wall (s) | Throughput (`conversion tasks/min`) | Speedup vs `B0` | Short Convert `P50 / P95 / P99` (s) | Short E2E `P50 / P95 / P99` (s) | Long Convert `P50 / P99` (s) | Peak RSS `VmHWM` (GiB) | Mean RSS (GiB) |
| :--- | ---: | ---: | ---: | :---: | :---: | :---: | ---: | ---: |
| `B0 (T=1, M=1)` *(ref)* | 826.86 | 3.48 | 1.00× | 0.88 / 2.19 / 2.30 | 0.88 / 2.19 / 2.30 | 9.80 / 114.29 | 7.15 | — |
| `B1 (T=4, M=4)` *(ref)* | 495.35 | 5.81 | 1.67× | 2.28 / 4.72 / 5.02 | 2.28 / 4.72 / 5.02 | 22.18 / 249.64 | 18.70 | — |
| `Step 2A (T8/M8)` *(ref)* | 419.35 | 6.87 | 1.97× | 2.44 / 4.43 / 4.60 | 2.44 / 4.43 / 4.60 | 29.94 / 352.48 | 31.52 | — |
| `Anchor (T4/M4, I=2)` | 492.91 | 5.84 | 1.68× | 1.64 / 3.33 / 3.62 | 1.64 / 3.33 / 3.62 | 18.01 / 231.32 | 19.17 | — |
| `S1` *(pre-fix)* | 651.13 | 4.42 | 1.27× | 1.47 / 3.17 / 3.54 | 8.41 / 73.11 / 170.51 | 15.31 / 192.09 | 16.28 | 9.29 |
| **`S1_v2`** *(post-fix)* | **634.47** | **4.54** | **1.30×** | 1.70 / 3.61 / 4.03 | **5.65 / 10.31 / 10.89** | 15.48 / 203.11 | **15.94** | 9.68 |
| **`S5`** *(W5/K5/R1)* | **491.29** | **5.86** | **1.68×** | **1.50 / 3.46 / 3.72** | **5.40 / 12.71 / 13.59** | 19.04 / 236.02 | **19.66** | 13.31 |
| **`S6`** *(W7/K6/R1)* | **456.54** | **6.31** | **1.81×** | 1.81 / 4.02 / 4.24 | **4.11 / 10.46 / 11.21** | 21.26 / 268.12 | **22.35** | 15.65 |

*(Listed Sluice profiles `S1`, `S1_v2`, `S5`, and `S6` recorded `48/48` succeeded (`0` failures), `610/610` pages, `ordered_commit_verified=True (48/48)`, `artifact_destroy_count=48/48`, and `sluice_teardown_ok=True`. `1 GiB = 1,048,576 KiB`.)*

### 4. Key Takeaways

- **Combined Tail-Latency Impact Under Tight Memory Cap (`S1` → `S1_v2`, `W4/K4/R1`):** Applying the slow-saturation fast-reserve fix (`fast_skip_count_` bypass bounded within `fast_reserve_bytes_`) together with zero-hijack `ResourceLane::run_sync` permit handoff under the identical `48-task / 610-page` `S1` profile cut **Short E2E `P99` by 93.6%** (`170.51s` → **`10.89s`**) and **`pool+dispatch` `P99` by 97.1%** (`132.78s` → **`3.81s`**), while holding Peak RSS at **`15.94 GiB`** (`-16.9%` vs Anchor, `-49.4%` vs `Step 2A T8/M8`); pure `Short Convert P99` shifted from `3.54s` to `4.03s` (combined fix observation; individual fix attribution was not isolated in separate runs).
- **Throughput + Memory Co-Optimization (`S5` & `S6`):** Matching Anchor's 4 slow lanes plus 1 reserved fast lane (`S5`) matches/edges Anchor wall time (`491.29s` vs `492.91s`) while cutting Peak RSS by `37.6%` vs `Step 2A T8/M8`. Scaling to `S6` (`W7/K6/R1, 22,528 MiB`) improves conversion throughput by **+8.0%** over `Anchor` (`6.31` vs `5.84` conversion tasks/min, corresponding to **-7.38%** wall-clock time: `456.54s` vs `492.91s`, `1.81×` vs serial `B0`) while saving **9.17 GiB (`-29.1%`)** Peak RSS compared to `Step 2A T8/M8` (`22.35 GiB` vs `31.52 GiB`).
- **Deterministic Commit & Clean Teardown:** Across the listed 48-task Sluice runs (`S1`, `S1_v2`, `S5`, `S6`), `OrderedCommitter` committed every stream in strict `0..47` order with 100% artifact reclamation and zero leaked leases or permits.

### 5. Reproducing Scheduling Behavior

#### Self-Contained Synthetic Microbenchmark (`synthetic_doc_bench`)

Compare `serial` vs un-gated `fifo` vs `sluice` on a deterministic synthetic workload (not directly comparable to §3 real-document numbers) in three commands with no third-party libraries:

```bash
cmake -S . -B build -G Ninja -DCMAKE_BUILD_TYPE=Release -DSLUICE_BUILD_BENCHMARKS=ON
cmake --build build -j 8
./build/synthetic_doc_bench
```

Quick smoke run / custom sizing (`Short Ready` and `Short Commit` P50/P95/P99 latencies plus JSON output via `--out-json`):

```bash
./build/synthetic_doc_bench --tasks 48 --workers 5 --lanes 5 --fast-reserve-lanes 1 \
  --budget-mb 256 --fast-reserve-mb 64 --seed 42 --scale-ms 1 --out-json bench_results.json
```

#### Verification Suites & Model Checker

```bash
cmake -S . -B build -G Ninja -DCMAKE_BUILD_TYPE=Release -DSLUICE_BUILD_SHARED=ON -DSLUICE_BUILD_ASIO_TESTS=ON -DSLUICE_BUILD_EXAMPLES=ON -DSLUICE_BUILD_BENCHMARKS=ON
cmake --build build -j 8
ctest --test-dir build --output-on-failure
bash tests/scripts/audit_symbols.sh --release-profile bullseye build/libsluice.so.0 cmake/exports_whitelist.txt   # On Debian Bullseye / <= GLIBC_2.31 sysroots
bash tests/scripts/test_install_package.sh --asio-prefix /path/to/asio_prefix
bash tests/scripts/test_abi_1_0_compat.sh build/libsluice.so.0   # Linux shared build only (uses frozen tests/abi/v1_0, v1_1, v1_2 headers)
python3 formal/check_op_lifecycle.py
python3 formal/check_op_lifecycle.py --self-test
```

Key suites:
- `test_week2_primitives`: `ByteGate` fast reserve & slow-saturation bypass, `ResourceLane(0..K-1)` zero-hijack `run_sync` handoff, `OrderedCommitter`, `TaskGroup` suffix cancellation, task/leaf/sink callback-reentrant `get_stats`, and two-phase quiesce.
- `test_v02_features`: `SLUICE_1.2` `slc_gate_shrink_lease` / `LeaseGuard::shrink` two-stage lease shrinking, differential Red-Black Tree + `PriorityOpQueue` invariants & `kMaxIntraClassSkips=8` aging, 4-scenario `TaskGroup` cancellation, `CondVar` chunked relative waits (Darwin/Linux), partial-occupancy `ResourceLane` progress, and cross-DSO zero-allocation verification (`dlsym` `malloc`/`free` interposition on Linux; `malloc_logger` on macOS `arm64`).
- `test_v03_c99_cq` & `test_v03_l0_features`: Pure C99 (`-std=c99 -Werror`) `CompletionQueue` + `_ex` API contract tests, overload fast-reject, `LAZY`/`ACTIVE` queue deadlines, 24-bucket latency histograms, Universal Non-Blocking Callback Law (`SLC_ERR_WOULD_DEADLOCK`), fork-poison unwind propagation, and zero-malloc `malloc_logger` / `dlsym` interposition gates for `SLUICE_1.3` paths.
- `test_week3_chaos` & `test_asio_chaos`: Multi-round chaos stress, concurrent close races, lock-free `SLUICE_1.1` `get_stats` invariant polling, and C++20 `co_spawn` + `asio::cancel_after` + `asio::strand`.
- `audit_symbols` & `test_abi_1_0_compat.sh`: Verifies `SLUICE_1.0` (38) + `SLUICE_1.1` (5) + `SLUICE_1.2` (3) + `SLUICE_1.3` (18) = **64** ELF symbol exports, zero third-party `DT_NEEDED`, `-Wl,-z,nodelete`, zero unintended global writable state, negative-control self-tests, optional Debian Bullseye `--release-profile bullseye` (`GLIBC <= 2.31`, `GLIBCXX <= 3.4.28`, `CXXABI <= 1.3.12`, `GCC <= 7.0.0`), and verified drop-in `SLUICE_1.0` / `SLUICE_1.1` / `SLUICE_1.2` consumer binary compatibility without relinking (with `SLUICE_1.3` added as the current version).
- `formal/check_op_lifecycle.py`: Exhaustive BFS model checker verifying 22 scenarios (12 ByteGate + 10 ResourceLane: **3,866,969** reachable states, **51,504** terminal states, 0 invariant violations) plus `--self-test` (**9/9** mutation self-tests).

## License

MIT License. See [LICENSE](LICENSE).
