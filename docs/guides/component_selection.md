# Sluice Component Selection Decision Tree

A one-page guide to picking the right Sluice primitive, async surface, network backend, or opt-in module in under 3 minutes. All crossover thresholds and numbers below are verified against [`docs/benchmarks/v100_linux_benchmark.md`](../benchmarks/v100_linux_benchmark.md) and [`docs/benchmarks/v110_linux_benchmark.md`](../benchmarks/v110_linux_benchmark.md).

---

## 1. Quick Decision Tree

```text
Start: What problem are you solving?
│
├─ Compute scheduling & task execution
│  ├─ Need P0/P1/P2 priorities, Fast/Slow deficit aging, ByteGate/ResourceLane,
│  │  TaskGroup cancellation, OrderedCommitter, or task work >= ~20 µs?
│  │  └─► Core `Engine` (`Sluice::cxx` / `Sluice::c`)
│  │      └─ High-rate zero-alloc submit? Use `post_node` (`SLUICE_1.4`) or `post_batch` (`SLUICE_1.9`).
│  └─ Homogeneous, non-prioritized micro-tasks (<= ~2 µs) or large bursts (64–4,096 items)?
│     └─► `Sluice::micro` (`MicroPool::try_post_batch` / `post_batch_nodes` / `post_local`)
│
├─ Memory-budget admission control
│  ├─ Single-threaded (`T=1`), `LaneClass::slow`, large leases, or strict exact accounting?
│  │  └─► Core `ByteGate` (`try_acquire` / `acquire_async` / `shrink_lease`)
│  └─ Multi-threaded (`T >= 2`) high-frequency small `LaneClass::fast` leases?
│     └─► `Sluice::micro` (`ShardedByteCache` backed by Core `ByteGate`)
│
├─ Async programming surface (C++)
│  ├─ Pure C++20 coroutines, zero external deps, `-fno-exceptions -fno-rtti`?
│  │  └─► `Sluice::cxx_coro` (+ `Sluice::coro_ext` for `AsyncChannel`, `select`, `Watch<T>`, streams)
│  ├─ Existing Standalone Asio (`asio::io_context` / `asio::strand`) codebase?
│  │  └─► `Sluice::asio` (`basic_cq_asio_bridge` + Token-Mode `ResourceLane`)
│  └─ P2300 sender/receiver pipelines or NVIDIA `stdexec` / C++26 `<execution>`?
│     └─► `Sluice::execution` (Mode 0 standalone, or `SLUICE_EXEC_STD_INTEROP=1`)
│
├─ Linux async networking (`Sluice::net`)
│  ├─ Restricted container (seccomp blocks `io_uring_setup`) or older kernel?
│  │  └─► `epoll` (default `-DSLUICE_NET_LINUX_BACKEND=EPOLL`)
│  ├─ Linux 6.1+ general TCP/UDS/UDP or high-FD backpressure (`suspend`/`resume`)?
│  │  └─► `io_uring` (`-DSLUICE_NET_LINUX_BACKEND=IO_URING` or `AUTO`)
│  │      ├─ High-throughput stream reads (`>= 64 KiB` / many connections) ► enable `PBUF_RING` + Multishot `RECV`
│  │      └─ Outbound `SEND_ZC` ► ONLY for large (`>= 64 KiB`) real-NIC DMA / high-concurrency streams
│  └─ macOS / Windows? ► `kqueue` (macOS) / `IOCP` (Windows default; `WSAPoll` fallback)
│
└─ Cross-process communication on the same host
   ├─ Need lock-free zero-copy SPSC framing (sub-µs RTT, multi-GiB/s) + optional `ByteGate` / `OrderedCommitter` bridge?
   │  └─► `Sluice::ipc` (`ShmRing` + `IpcGateBridge` / `IpcCommitterPump`)
   └─ Need MPSC/MPMC over a single channel, remote hosts, or automatic OS peer-crash EOF?
      └─► Use one `ShmRing` pair per worker + OS supervision (`pidfd`/`waitpid`/pipe), or `Sluice::net` (UDS/TCP)
```

---

## 2. Core `Engine` vs. `Sluice::micro` (`MicroPool`)

**Crossover rule:** Use `Sluice::micro` for homogeneous sub-`2 µs` or batched micro-tasks; use Core `Engine` (`post_node` / `post_batch`) at `>= 20 µs` or whenever you need priority/admission governance.

| Task Work (ns) | `core_post_node` (Mops/s) | `micro_post` (Mops/s) | `micro_post_batch` (Mops/s) | `micro_post_batch` vs. `core_post_node` | Recommended Choice |
| ---: | ---: | ---: | ---: | ---: | :--- |
| **0** | 0.042 *(v1.1)* / 0.070 *(v1.0)* | 0.276 *(v1.1)* | **4.330** *(v1.1)* / 3.901 *(v1.0)* | **103.8×** *(v1.1)* / 55.9× *(v1.0)* | `MicroPool::try_post_batch` / `post_batch_nodes` |
| **200** | 0.039 *(v1.1)* / 0.068 *(v1.0)* | 0.518 *(v1.1)* | **2.254** *(v1.1)* / 3.941 *(v1.0)* | **57.3×** *(v1.1)* / 58.4× *(v1.0)* | `MicroPool::try_post_batch` / `post_batch_nodes` |
| **2,000 (2 µs)** | 0.041 *(v1.1)* / 0.066 *(v1.0)* | 0.808 *(v1.1)* | **0.978** *(v1.1)* / 1.120 *(v1.0)* | **24.0×** *(v1.1)* / 16.9× *(v1.0)* | `MicroPool` (if homogeneous) |
| **20,000 (20 µs)** | **0.124** *(v1.1)* / **0.190** *(v1.0)* | 0.123 *(v1.1)* | 0.126 *(v1.1)* / 0.126 *(v1.0)* | **1.02×** *(v1.1)* / 0.66× *(v1.0)* | **Core `Engine`** (parity + governance) |
| **200,000 (200 µs)** | **0.014** *(v1.1)* / **0.015** *(v1.0)* | 0.014 *(v1.1)* | 0.014 *(v1.0)* | **~1.00×** | **Core `Engine`** |

*Source: `micro_vs_core_bench --suite granularity` (`T=4, batch=512`, `dMalloc/dFree = 0/0`), [`v100_linux_benchmark.md`](../benchmarks/v100_linux_benchmark.md) §2.1 and [`v110_linux_benchmark.md`](../benchmarks/v110_linux_benchmark.md) §1.2.*

**Key boundaries:**
- **`MicroPool` ceiling**: Up to **8.72 Mops/s** (`T=1`, `2 ns` submit P50) and **6.23 Mops/s** on 4,096-item bursts (`92.9×` vs. `core_post_node`, [`v100`](../benchmarks/v100_linux_benchmark.md) §2.2–2.3), with **13.4× lower submit P99** at `20 µs` (`236 ns` vs. `3,171 ns`, [`v110`](../benchmarks/v110_linux_benchmark.md) §1.2). However, `MicroPool` has **no** `P0/P1/P2` priority lanes, **no** Fast/Slow admission classes, and **no** `TaskGroup` cancellation watermarks.
- **Core `Engine` batching (`SLUICE_1.9`)**: When you need Core `Engine` semantics under high submit rates, prefer intrusive `slc_engine_post_node` (`0/0` allocs, `63 ns` P50 in [`v100`](../benchmarks/v100_linux_benchmark.md) §3 Suite 1D) or `slc_engine_post_batch` (single-lock amortized wakeup — **30.80×** speedup over 1-by-1 `post` at `batch=64` in Rust FFI, [`v110`](../benchmarks/v110_linux_benchmark.md) §2.1).
- **Coroutine frame alignment**: `MicroLatch` is `alignas(kMicroCacheLineBytes)` (`128 B` on Apple Silicon `arm64`), which exceeds `cxx::coro::kMaxFrameAlignment` (`64 B`). Do not store `MicroLatch` by value inside a `Task<T>` coroutine frame ([`modules/micro/KNOWN_LIMITATIONS.md`](../../modules/micro/KNOWN_LIMITATIONS.md)).

---

## 3. `ByteGate` vs. `ShardedByteCache`

**Crossover rule:** Use direct `ByteGate` for single-threaded callers (`T=1`), `LaneClass::slow` workloads, or large variable leases; add `ShardedByteCache` when `T >= 2` threads contend on small `LaneClass::fast` leases.

| Contention (`2,000 ops`) | Direct `ByteGate::try_acquire` | `ShardedByteCache` | Speedup / Tail Improvement |
| :--- | :--- | :--- | :--- |
| **`T=1`** | **8.044 Mops/s** (P50 `69 ns`, P99 `157 ns`) | 7.554 Mops/s (P50 `73 ns`, P99 `153 ns`) | Use direct `ByteGate` |
| **`T=2`** | 3.182 Mops/s (P50 `86 ns`, P99 `14.89 µs`) | **6.668 Mops/s** (P50 `165 ns`, P99 **`418 ns`**) | **2.10×** tput, **35.6×** lower P99 |
| **`T=4`** | 4.037 Mops/s (P50 `107 ns`, P99 `19.30 µs`) | **5.762 Mops/s** (P50 `563 ns`, P99 **`1.46 µs`**) | **1.43×** tput, **13.3×** lower P99 |
| **`T=8`** | 4.312 Mops/s (P50 `72 ns`, P99 `35.63 µs`) | **6.683 Mops/s** (P50 `416 ns`, P99 **`1.16 µs`**) | **1.55×** tput, **30.6×** lower P99 |

*Source: `micro_vs_core_bench --suite contention` (`0` steady-state mallocs), [`v100_linux_benchmark.md`](../benchmarks/v100_linux_benchmark.md) §2.3.*

**Scope boundaries (`modules/micro/KNOWN_LIMITATIONS.md`):**
- `ShardedByteCache` caches **only** `LaneClass::fast` requests `<= max_fast_alloc_bytes`; `LaneClass::slow` and oversized requests bypass directly to the backing `ByteGate`.
- The backing `ByteGate` must outlive `ShardedByteCache::close()` and every live `MicroLease` (`close()` returns `Error::busy` if any lease is still outstanding).
- For mixed Fast/Slow backpressure protection, configure `fast_reserve_bytes` on `ByteGate` and `fast_reserve_k` on `ResourceLane`: in Suite 1 (`4 MiB` hard cap, 90% short / 10% large), `fast_reserve=25%` + `fast_reserve_k=1` cuts Short-Task E2E P99 by **6.32× vs. Standalone Asio** (`7.13 ms` vs. `45.05 ms`) and **4.36× vs. Rust Tokio** (`7.13 ms` vs. `31.11 ms`) while cutting steady-state heap allocations by **99.7%** (`3` vs. `1,200` / `864`, [`v110`](../benchmarks/v110_linux_benchmark.md) §3.1).

---

## 4. C++ Async Surface: `Sluice::cxx_coro` vs. `Sluice::asio` vs. `Sluice::execution`

| Dimension | `Sluice::cxx_coro` (`<sluice/cxx/coro.hpp>`) | `Sluice::asio` (`<sluice/asio.hpp>`) | `Sluice::execution` (`<sluice/execution.hpp>`) |
| :--- | :--- | :--- | :--- |
| **C++ Standard** | C++20+ | C++17 / C++20 | C++20 / C++23 / C++26 |
| **External Deps** | Zero | Standalone Asio headers | Zero (Mode 0) or optional `NVIDIA/stdexec` / C++26 `<execution>` (`SLUICE_EXEC_STD_INTEROP=1`) |
| **`-fno-exceptions -fno-rtti`** | Clean (opt-in `<sluice/cxx/coro_exceptions.hpp>`) | Works with exceptions or `as_tuple`/`redirect_error` | Clean in Mode 0 (`-DSLUICE_CXX_FORBID_HEAP_ALLOC=1` clean) |
| **Build & Binary Cost** | Minimal header-only | Asio template cost | Mode 0: **1.81× faster `-O2` compile** (`2.65 s` vs. `4.79 s`) & **4.40× smaller binary** (`21.9 KiB` vs. `96.4 KiB`) than native `stdexec` ([`v110`](../benchmarks/v110_linux_benchmark.md) §3.3) |
| **Best Fit** | Greenfield C++20 services, `Sluice::net` + `Sluice::coro_ext` (`AsyncChannel`, `select`, `Watch<T>`, `AsyncGenerator`) | Integrating Sluice admission control / `OrderedCommitter` into an existing Asio `io_context` application | Structured sender/receiver DAGs (`then`, `let_value`, `when_all`, `starts_on`, `continues_on`, P3149 `counting_scope`) |
| **Production Pattern** | Inline `slc_op_storage_t` awaiters + `CoroFramePool` + `CoroCqDispatcher` | `basic_cq_asio_bridge` (`op_dispatch` / `batch_wait`) + Token-Mode `ResourceLane` (zero hidden threads, zero inline `leaf_fn`) | Mode 0 for zero-dep builds; set `SLUICE_EXEC_STD_INTEROP=1` + `as_error_code()` when composing with `stdexec` |

> **Pure C99, Split Headers, C++20 Modules & Language Bindings:** Need a stable C ABI across DSO boundaries or FFI? Link `Sluice::c` (`<sluice/sluice_c.h>`, 102 versioned `SLUICE_1.0..1.10` symbols, `SOVERSION 1`). For faster C++ builds, include focused sub-headers (`<sluice/cxx/coro/task.hpp>` cuts `-O2` compile time by **-35.2%**, `<sluice/asio/executor.hpp>` by **-32.5%**; [`v130`](../benchmarks/v130_linux_benchmark.md) §3), bridge P2300 with coroutines via `<sluice/execution_coro.hpp>`, or opt into C++20 Named Modules (`-DSLUICE_BUILD_CXX_MODULES=ON`, default `OFF`). For Python 3.10+ (incl. 3.13t/3.14t) use `bindings/python/` (`sluice-runtime`); for Rust 1.77+ use `bindings/rust/` (`sluice`, pure-Rust `sluice-ipc`, and `sluice-tower` `ByteGateLayer`/`TokenLaneLayer` — **2.37×** lower Fast P99 vs FIFO limit, [`v130`](../benchmarks/v130_linux_benchmark.md) §4).

---

## 5. Linux Async Network Backend (`Sluice::net`): `epoll` vs. `io_uring`

Compile-time selection on Linux: `-DSLUICE_NET_LINUX_BACKEND=EPOLL` (default) vs. `IO_URING` / `AUTO` (zero `liburing` dependency). Modern `io_uring` features (`SINGLE_ISSUER | DEFER_TASKRUN | R_DISABLED`, `SEND_MSG_RING`, `REGISTER_FILES`, multishot `ACCEPT`/`RECV` + `PBUF_RING`, `SEND_ZC`) are auto-probed at runtime and fall back cleanly on older kernels.

| Workload | `epoll` | `io_uring` (modern) | `io_uring` + `PBUF_RING` + Multishot | `io_uring` + `SEND_ZC` | Guidance |
| :--- | :--- | :--- | :--- | :--- | :--- |
| **4 KiB Echo** (`5k msgs`, [`v110`](../benchmarks/v110_linux_benchmark.md) §1.1) | 43,490 msg/s (P99 `86.68 µs`) | **53,036 msg/s** (P99 **`54.23 µs`**, **+22.0%** tput / **-37.4%** P99) | — | 38,964 msg/s *(slower: `CQE_F_NOTIF` overhead)* | **Use `io_uring` (no `SEND_ZC`)** |
| **64 KiB Echo** (`5k msgs`, [`v110`](../benchmarks/v110_linux_benchmark.md) §1.1, §5) | 19,494 msg/s (P99 `203.76 µs`) | 20,693 msg/s (P99 `227.88 µs`; **+11.5%** vs. `libuv` in §3.2) | **22,846 msg/s** (P99 **`115.08 µs`**, **+16.3%** tput / **-25.5%** P99 vs. single-shot `pbuf`) | 18,454 msg/s *(1-conn loopback)* | **Use `io_uring` + `PBUF_RING` + Multishot** *(note: `legacy` hit `24,365 msg/s` on 1-conn 64 KiB loopback; see env overrides in `troubleshooting.md`)* |
| **256 KiB Echo** (`5k msgs`, [`v110`](../benchmarks/v110_linux_benchmark.md) §1.1) | 9,139 msg/s (`4,569 MB/s`) | **9,176 msg/s** (`4,588 MB/s`) | — | 4,967 msg/s *(1-inflight loopback)* | Memory-bandwidth bound (~4.59 GB/s); either `epoll` or `io_uring` |
| **High-FD `suspend`/`resume` Burst** (`65,536 FDs`, [`v100`](../benchmarks/v100_linux_benchmark.md) §4.2) | `0.42 µs` / `0.69 µs` per op | **`0.03 µs` / `0.06 µs` per op** (**11×–14× faster**) | — | — | **Use `io_uring`** for aggressive backpressure throttling |

**`IORING_SETUP_DEFER_TASKRUN` tuning (`v1.1.1` / `v1.2.0` measured in [`v111_perf_diagnosis.md`](../benchmarks/v111_perf_diagnosis.md) & [`v120_linux_benchmark.md`](../benchmarks/v120_linux_benchmark.md) §1):**
- **Small-message RPC (`<= 16 KiB`)**: Keep `UringTuningConfig::enable_single_issuer_defer = true` (default) — delivers **`+44.4%`** at `C=8` (`60,195` vs `41,688 msg/s`) and **`+27.5%`** at `C=1,000` (`35,290` vs `27,688 msg/s`) with `IORING_REGISTER_RING_FDS` and multishot scaling up to `65,535` concurrent slots.
- **Large-payload bulk streaming (`>= 64 KiB`, multi-connection)**: Set `cfg.uring_tuning.enable_single_issuer_defer = false` (or `SLUICE_NET_URING_DISABLE_DEFER=1`) — delivers **`+27.1%`** at `C=32` and **`+41.6%`** at `C=256` (`7,039` vs `4,971 msg/s`, `-29.1%` P99) while keeping `FIXED_FILES`, `MSG_RING`, `MULTISHOT`, and `REGISTER_RING_FDS` active.

**When to choose `SEND_ZC` (`IORING_OP_SEND_ZC`):**
- **Do NOT use** for small frames (`4 KiB`) or single-connection ping-pong loopback: the mandatory second `IORING_CQE_F_NOTIF` page-unpin completion dominates round-trip cost.
- **DO use** for large outbound transfers (`>= 64 KiB`) on real NICs with DMA and high-concurrency streaming where avoiding kernel-copy CPU outweighs the extra CQE notification.

**When to stay on `epoll`:**
- Container sandboxes whose `seccomp` policy blocks `io_uring_setup(2)` (e.g. default Docker profiles without an `io_uring` allowlist) or kernels `< 5.10`. Both `epoll` (persistent `EPOLLONESHOT`) and `io_uring` (`IoOpNode::req_idx`) are `O(1)` across `1,024 -> 65,536` FDs ([`v100`](../benchmarks/v100_linux_benchmark.md) §4.2).

---

## 6. Cross-Process Zero-Copy IPC (`Sluice::ipc` / Python `sluice.ipc` / Rust `sluice-ipc`)

`Sluice::ipc` (`-DSLUICE_BUILD_MODULE_IPC=ON`) provides a zero-dependency, lock-free SPSC shared-memory ring (`ShmRing`, 256 B cache-line-isolated header with Line 3 peer liveness metadata) plus an isolated 29-symbol C99 facade (`libsluice_ipc` / `<sluice/ipc/ipc_c.h>`), 48-byte `SCM_RIGHTS` UDS handshake (`ShmHandshakeMsg`), zero-thread OS crash detection (`PeerLivenessProbe`), `IpcWakeChannel`, `IpcGateBridge`, and `AntiHolCommitterPump` / `IpcCommitterPump`. The wire protocol interoperates zero-copy across **C++ (`Sluice::ipc`)**, **Python (`sluice.ipc` with Arrow PyCapsule `__arrow_c_array__` & DLPack `__dlpack__`)**, and **pure Rust (`sluice-ipc` crate, zero C++ deps)**.

**Measured cross-process Linux performance ([`v120_linux_benchmark.md`](../benchmarks/v120_linux_benchmark.md) §3, two OS processes):**
- **64 KiB Streaming**: C++ **`190.40 GiB/s`** (`3.12 Mops/s`), pure Rust **`82.95 GiB/s`** (`1.36 Mops/s`), Python **`26.64 GiB/s`** (`0.44 Mops/s`) — vs POSIX `pipe` (`0.66 GiB/s`) and `AF_UNIX` UDS (`0.25 GiB/s`).
- **64 B Ping-Pong RTT (P50)**: C++ **`492 ns`**, Rust **`664 ns`**, Python **`1,462 ns`**.

**Use `Sluice::ipc` when:**
- Two co-located processes (C++/C++, C++/Python, C++/Rust, or Python/Rust) need sub-microsecond latency or multi-GiB/s zero-copy framing (e.g. sidecar/worker isolation, AI/ML Arrow/DLPack tensor pipelines, sandboxed parsers).
- You want `ByteGate` memory-budget enforcement (`IpcGateBridge`) or anti-HOL ordinal reordering (`AntiHolCommitterPump` / `IpcCommitterPump`) across process boundaries.

**Do NOT use `Sluice::ipc` directly when (see [`modules/ipc/KNOWN_LIMITATIONS.md`](../../modules/ipc/KNOWN_LIMITATIONS.md)):**
- **Multiple concurrent producers or consumers share one ring**: `ShmRing` is strictly **SPSC**; allocate one ring pair per worker or serialize externally.
- **Frames exceed `data_capacity / 2 - 8` bytes**: Contiguous wraparound (`kFrameFlagSkipWrap`) caps single-frame payload at half the ring data capacity minus the 8 B header.
- **Untrusted peers must not cause payload TOCTOU**: Header tampering is validated fail-closed (`Error::internal`, zero OOB/UB), but a peer can still mutate payload bytes after publishing; copy and validate untrusted payloads before use.
- **Orphaned peer recovery without supervision**: `Sluice::ipc` spawns zero watchdog threads; pair `PeerLivenessProbe` (`pidfd_open`/`EVFILT_PROC`/`OpenProcess`, attachable to `NetLoop` via `native_fd()`) or bounded `wait_readable`/`wait_writable` with `reset_epoch()` after confirming quiescence.
- **Non-Linux blocking wakeups**: macOS and Windows fall back from `SYS_futex` to bounded yield + short sleep polling (or use `IpcWakeChannel` / `AsyncShmRing` with `eventfd`/`pipe` for event-loop integration).

---

## 7. Quick Reference: Supporting Opt-in Modules

| Module | CMake Flag (default `OFF`) | When to Enable |
| :--- | :--- | :--- |
| **`Sluice::control`** | `-DSLUICE_BUILD_MODULE_CONTROL=ON` | Need zero-alloc `GcraRateLimiter`, `CodelShedder`, `CircuitBreaker`, `RetryBudget`, `WeightedFairQuota`, or AIMD/Gradient adaptive concurrency driving `ByteGate::set_budget` / `ResourceLane::set_limit`. |
| **`Sluice::telemetry`** | `-DSLUICE_BUILD_MODULE_TELEMETRY=ON` | Need zero-dep Prometheus text exposition, OTLP JSON/Protobuf (`ExponentialHistogram`, traces), `HdrHistogram`, or native C++ Perfetto `.pftrace` export (`PftraceBuilder` / `PftraceStreamWriter`). |
| **`Sluice::coro_ext`** | `-DSLUICE_BUILD_MODULE_CORO_EXT=ON` | Need zero-alloc C++20 `AsyncChannel`, `AsyncScope`, `AsyncGenerator`, `select`, `Watch<T>`, `with_timeout`, `when_any`, or `stream_ops` (`take`/`transform`/`filter`/`batch`). |
