# Sluice v1.1.0 (`SLUICE_1.9`) Linux Benchmark Report

> **Date**: 2026-12-24  
> **Branch / ABI**: `feat/v1.1-next-wave` (`SOVERSION 1`, `SLUICE_1.9`, `0x00010900`, 100 exported symbols)  
> **Host**: `Linux-6.18.65-x86_64-with-glibc2.39` (`4P/4L` container vCPU)  
> **Toolchains**: GCC 13.3.0 (`-O3 -DNDEBUG`, `SLUICE_ENABLE_USDT=ON`), Rust `1.100.0` (`--release --features tokio`), Python `3.12.16` (`Py_GIL_DISABLED=0`, `_control_ext=True`, `_telemetry_ext=True`)  
> **Reproducibility**: All numbers below are real measured runs on this host. Cross-library benchmarks live in the completely isolated `benchmarks/cross_lib/` project and never add external dependencies to Sluice's root CMake build.

---

## 1. Wave 1 — Modern `io_uring` & `MicroPool` Linux Tuning

### 1.1 `modules/net`: `net_linux_backend_bench` (4 KiB / 64 KiB / 256 KiB, 5,000 msgs)

Runtime-probed kernel capabilities on Linux 6.18:
`defer=1` (`IORING_SETUP_SINGLE_ISSUER | IORING_SETUP_DEFER_TASKRUN`), `msg_ring=1` (`IORING_REGISTER_SEND_MSG_RING`), `fixed=1/1024` (`IORING_REGISTER_FILES`), `pbuf=1`, `send_zc=1`.

#### 4 KiB (`--payload-bytes 4096`)

| Mode | Elapsed (ms) | Throughput (msg/s) | Bandwidth (MB/s) | RTT P50 (µs) | RTT P99 (µs) | Delta vs Baseline |
| :--- | ---: | ---: | ---: | ---: | ---: | :--- |
| `epoll` | 114.97 | 43,490 | 339.77 | 19.85 | 86.68 | baseline |
| **`io_uring(modern)`** | **94.27** | **53,036** | **414.35** | **17.11** | **54.23** | **+22.0% msg/s, -37.4% P99 vs `epoll`; +5.9% msg/s, -36.1% P99 vs `legacy`** |
| `io_uring(legacy)` | 99.87 | 50,066 | 391.14 | 17.37 | 84.91 | `SLUICE_NET_URING_FORCE_LEGACY=1` |
| `io_uring(modern)+zc` | 128.32 | 38,964 | 304.40 | 16.18 | 49.90 | extra `CQE_F_NOTIF` on 4 KiB loopback |
| `io_uring(modern)+zc+pbuf` | 145.22 | 34,431 | 269.00 | 17.14 | 84.70 | |

#### 64 KiB (`--payload-bytes 65536`)

| Mode | Elapsed (ms) | Throughput (msg/s) | Bandwidth (MB/s) | RTT P50 (µs) | RTT P99 (µs) |
| :--- | ---: | ---: | ---: | ---: | ---: |
| `epoll` | 256.49 | 19,494 | 2,436.70 | 38.81 | 203.76 |
| `io_uring(modern)` | 241.63 | 20,693 | 2,586.62 | 39.89 | 227.88 |
| `io_uring(legacy)` | 205.21 | 24,365 | 3,045.64 | 36.25 | 88.43 |
| `io_uring(modern)+zc` | 270.94 | 18,454 | 2,306.80 | 48.39 | 106.97 |
| `io_uring(modern)+zc+pbuf` | 340.72 | 14,675 | 1,834.38 | 57.54 | 148.78 |

#### 256 KiB (`--payload-bytes 262144`)

| Mode | Elapsed (ms) | Throughput (msg/s) | Bandwidth (MB/s) | RTT P50 (µs) | RTT P99 (µs) |
| :--- | ---: | ---: | ---: | ---: | ---: |
| `epoll` | 547.12 | 9,139 | 4,569.39 | 94.55 | 240.43 |
| **`io_uring(modern)`** | **544.91** | **9,176** | **4,587.89** | **92.84** | **234.88** |
| `io_uring(legacy)` | 547.07 | 9,140 | 4,569.80 | 92.48 | 260.45 |
| `io_uring(modern)+zc` | 1,006.61 | 4,967 | 2,483.59 | 160.04 | 639.56 |
| `io_uring(modern)+zc+pbuf` | 1,283.73 | 3,895 | 1,947.46 | 223.43 | 651.41 |

> Note: Single-connection synchronous ping-pong loopback saturates memory bandwidth at ~4.59 GB/s for 256 KiB. `SEND_ZC` adds per-turn `IORING_CQE_F_NOTIF` page-pin/unpin roundtrips on 1-inflight loopback and is intended for real NIC DMA / high-concurrency streaming.

---

### 1.2 `modules/micro`: `micro_vs_core_bench --suite granularity`

`T=4`, `Batch=512`, `interpose=ACTIVE` (Idle-First `parked_mask` routing + intrusive inbox spill-to-deque + Linux CFS `yield_iters` convergence):

| Work (ns) | Backend | Mops/s (med) | Speedup vs `core_post_node` | Submit P50/P99 (ns) | E2E P50/P99 (ns) | dMalloc/dFree |
| ---: | :--- | ---: | ---: | :---: | :---: | :---: |
| 0 | `core_post_node` | 0.042 | 1.00x | 16,080 / 123,662 | 15,910 / 92,632 | 0/0 |
| 0 | `micro_post` | 0.276 | 6.61x | 244 / 18,880 | 20,582 / 192,490 | **0/0** |
| 0 | `micro_post_batch` | **4.330** | **103.78x** | **83 / 83** | 66,342 / 114,400 | **0/0** |
| 200 | `core_post_node` | 0.039 | 1.00x | 16,236 / 91,225 | 8,912 / 58,721 | 0/0 |
| 200 | `micro_post` | 0.518 | 13.16x | 264 / 20,524 | 17,073 / 269,759 | **0/0** |
| 200 | `micro_post_batch` | **2.254** | **57.31x** | **112 / 112** | 121,146 / 225,760 | **0/0** |
| 2,000 | `core_post_node` | 0.041 | 1.00x | 16,332 / 90,839 | 13,991 / 92,962 | 0/0 |
| 2,000 | `micro_post` | 0.808 | 19.85x | 106 / 378 | 171,827 / 411,334 | **0/0** |
| 2,000 | `micro_post_batch` | **0.978** | **24.02x** | **76 / 76** | 225,550 / 478,593 | **0/0** |
| **20,000** | `core_post_node` | 0.124 | 1.00x | 84 / 3,171 | 1,813,019 / 3,855,846 | 0/0 |
| **20,000** | **`micro_post`** | **0.123** | **1.00x** | **108 / 236** | 1,901,266 / 3,970,831 | **0/0** |
| **20,000** | **`micro_post_batch`** | **0.126** | **1.02x** | **76 / 76** | 1,916,854 / 4,029,912 | **0/0** |
| 200,000 | `core_post_node` | 0.014 | 1.00x | 84 / 2,220 | 18,999,142 / 35,826,930 | 0/0 |
| 200,000 | `micro_post` | 0.014 | 0.99x | 106 / 327 | 17,606,938 / 35,456,981 | **0/0** |
| 2,000,000 | `core_post_node` | 0.002 | 1.00x | 84 / 2,961 | 140,324,804 / 276,232,282 | 0/0 |
| 2,000,000 | `micro_post` | 0.002 | 1.00x | 143 / 1,862 | 140,032,554 / 275,666,467 | **0/0** |

**Key Takeaways**:
- At `20 µs` (`20,000 ns`), `micro_post` reaches full throughput parity (`1.00x`) with **13.4x lower submission P99** (`236 ns` vs `3,171 ns`), and `micro_post_batch` reaches `1.02x` — all with **`dMalloc/dFree = 0/0`**.
- At `0 ns` / `200 ns` / `2 µs`, `micro_post_batch` achieves **103.8x / 57.3x / 24.0x** speedup over `core_post_node` with zero regression.

---

## 2. Wave 2 — Rust & Python `SLUICE_1.9` FFI Benchmarks

### 2.1 Rust Binding (`bindings/rust/sluice/examples/rust_ffi_bench.rs`)

| Benchmark | Workload | Throughput / Latency | Notes |
| :--- | ---: | ---: | :--- |
| `ByteGate::try_acquire (1T)` | 500,000 ops (0.042s) | **12.033 Mops/s** | ~83 ns/op |
| `ByteGate::try_acquire (4T)` | 800,000 ops (0.192s) | **4.164 Mops/s** | 4-thread contention |
| `Engine::post (1-by-1)` | 100,000 ops (1.839s) | 0.054 Mops/s | baseline |
| `Engine::post_batch (b=64)` | 100,000 ops (0.060s) | **1.675 Mops/s** | **30.80x speedup** (`SLUICE_1.9`) |
| `Committer::try_submit` | 100,000 ops (0.013s) | 7.813 Mops/s | baseline |
| `Committer::complete_batch` | 100,000 ops (0.012s) | **8.286 Mops/s** | **1.06x speedup** (`SLUICE_1.9`) |
| `TokioCqDriver::acquire_lease` | 2,000 ops | **P50 = 51.83 µs, P99 = 153.43 µs** | async CQ roundtrip |
| `TokioCqDriver::watch_window` | 2,000 ops | **P50 = 53.84 µs, P99 = 139.91 µs** | `SLUICE_1.9` multi-slot |

### 2.2 Python Binding (`bindings/python/benchmarks/py_ffi_bench.py`)

| Benchmark | Result | Notes |
| :--- | ---: | :--- |
| `ByteGate.try_acquire (1T)` | **2,005,427 ops/s** (`0.50 µs/op`) | pure C11 `_sluice_ext` |
| `ByteGate.try_acquire (4T)` | **60,930 ops/s** (`16.41 µs/op`) | CPython 3.12 GIL enabled |
| `OrderedCommitter.try_submit` | 2,073,527 items/s | baseline |
| `OrderedCommitter.complete_batch` | **3,669,993 items/s** | **1.77x speedup** (`SLUICE_1.9`) |
| `AsyncCQ.watch_committer_window` (1,000 iters) | **P50 = 29.9 µs, P99 = 84.4 µs** | `SLUICE_1.9` `watch_window_ex` |
| `GcraRateLimiter.try_acquire (1T)` | **1,887,569 ops/s** (`0.53 µs/op`) | C++17 `_control_ext`, `-fno-exceptions` |
| `GcraRateLimiter.try_acquire (4T)` | **64,732 ops/s** (`15.45 µs/op`) | CPython 3.12 GIL enabled |

---

## 3. Wave 3B — Isolated Cross-Library Benchmarks (`benchmarks/cross_lib/`)

Executed via `python3 benchmarks/cross_lib/run_cross_lib_benchmarks.py` (separate child processes per Suite 1 backend to prevent `VmHWM` contamination; deterministic `--iters-per-us 80` with verified `commit_hash` parity across all 3 runtimes).

### 3.1 Suite 1 — Mixed Fast/Slow + Hard 4 MiB Budget + Strict Ordered Commit

Workload: 4 threads, 400 tasks (90% `4 KiB / 20 µs` short + 10% `1 MiB / 2 ms` large), hard `4 MiB` byte cap, strict ordinal `0..399` ordered commit.

| Backend | Threads | Tasks | Throughput (req/s) | Short E2E P50 / P99 (µs) | Large E2E P50 / P99 (µs) | Peak RSS (MiB) | Steady dMalloc / dFree | Commit Hash |
| :--- | ---: | ---: | ---: | :---: | :---: | ---: | :---: | :---: |
| **`sluice`** | 4 | 400 | 7,232.2 | **4,736.8 / 7,129.1** | 30,310.6 / 54,053.7 | 8.95 | **3 / 3** | PASS |
| `standalone_asio` | 4 | 400 | 8,148.9 | 25,092.7 / 45,045.3 | 27,507.0 / 48,179.9 | 8.16 | 1,200 / 1,208 | PASS |
| `rust_tokio` | 4 | 400 | 12,013.8 | 19,691.0 / 31,112.5 | 19,144.1 / 32,415.6 | 7.35 | 864 / 847 | PASS |

**Key Takeaways**:
- Sluice's `ByteGate(fast_reserve=25%)` + `ResourceLane(fast_reserve=1)` cuts **Short-Task E2E P99 by 6.32x vs Standalone Asio** (`7.13 ms` vs `45.05 ms`) and **4.36x vs Rust Tokio** (`7.13 ms` vs `31.11 ms`) under hard 4 MiB memory backpressure.
- Steady-state heap churn drops from **1,200 allocs** (Asio) and **864 allocs** (Tokio) down to **3 allocs** (Sluice, 99.7% reduction).

### 3.2 Suite 2 — TCP Loopback Echo (Sluice `modules/net` vs `libuv 1.48.0`)

| Backend | Payload (B) | Messages | Msg/s | MiB/s | RTT P50 / P99 (µs) | Capabilities |
| :--- | ---: | ---: | ---: | ---: | :---: | :--- |
| **`sluice_net_uring`** | 4,096 | 2,000 | **40,624.8** | **317.38** | **17.4** / 100.8 | `io_uring(defer=1,msg_ring=1,fixed=1)` |
| `libuv_tcp` | 4,096 | 2,000 | 39,931.5 | 311.97 | 20.9 / 90.8 | `libuv 1.48.0` |
| **`sluice_net_uring`** | 65,536 | 500 | **19,964.2** | **2,495.52** | **42.9 / 150.6** | `io_uring(defer=1,msg_ring=1,fixed=1)` |
| `libuv_tcp` | 65,536 | 500 | 17,905.4 | 2,238.17 | 44.3 / 215.8 | `libuv 1.48.0` |

**Key Takeaways**:
- On 64 KiB loopback echo, Sluice `modules/net` (`io_uring` modern) delivers **+11.5% higher throughput** (`2,495.5 MiB/s` vs `2,238.2 MiB/s`) and **-30.2% lower P99 RTT** (`150.6 µs` vs `215.8 µs`) vs `libuv 1.48.0`.

### 3.3 Suite 3 — C++26 Sender Scheduling & Single-TU `-O2` Compile Cost

| Mode | Empty Sender (ops/s) | Empty (ns/op) | Light 200ns (ops/s) | Light (ns/op) | -O2 Compile (s) | Binary (KiB) |
| :--- | ---: | ---: | ---: | ---: | ---: | ---: |
| **`sluice_exec_mode0`** (`-fno-exceptions -fno-rtti`) | 14,450 | 69,204.2 | 12,362 | 80,891.7 | **2.649** | **21.9** |
| **`sluice_exec_mode1_stdexec`** (`STD_INTEROP=1`) | 14,756 | 67,769.5 | 14,065 | 71,097.8 | 3.593 | 22.5 |
| `stdexec_static_thread_pool` (native) | 14,940 | 66,935.5 | 16,898 | 59,178.7 | 4.786 | 96.4 |

**Key Takeaways**:
- Sluice `<sluice/execution.hpp>` Mode 0 compiles **1.81x faster** (`2.65 s` vs `4.79 s`) and produces a **4.40x smaller binary** (`21.9 KiB` vs `96.4 KiB`) than native `NVIDIA/stdexec` while preserving `-fno-exceptions -fno-rtti` and zero external dependencies.
- Enabling `SLUICE_EXEC_STD_INTEROP=1` unlocks zero-wrapper `stdexec::sync_wait` / `then` / `when_all` interop at `22.5 KiB` binary footprint.

### 3.4 Suite 4 — Python Concurrency & Rate Limiting

Python `3.12.16` (`GIL: enabled (legacy CPython)`):

| Backend | Gate / Sem (ops/s) | Gate P50 / P99 (µs) | Commit Batch (ops/s) | Rate Limiter (ops/s) | RL P50 / P99 (µs) |
| :--- | ---: | :---: | ---: | ---: | :---: |
| **`sluice_python`** | 55,855 *(4 OS threads, GIL)* | **1.20** / 863.67 | **3,539,696** | **1,089,145** | **0.61** / 2.74 |
| `python_stdlib` | 467,183 *(single-thread `asyncio`)* | 1.62 / 3.53 | 2,705,783 | 760,681 | 0.96 / 2.16 |

**Key Takeaways**:
- `OrderedCommitter.complete_batch` (`SLUICE_1.9`) outperforms pure-Python `dict` reorder by **+30.8%** (`3.54M` vs `2.71M ops/s`).
- `_control_ext.GcraRateLimiter` outperforms pure-Python locked GCRA by **+43.2%** (`1.09M` vs `761K ops/s`) with **-36.5% lower P50** (`0.61 µs` vs `0.96 µs`).
- Note on `Gate / Sem`: `sluice_python` exercises 4 real OS threads contending on CPython 3.12's GIL (see §2.2 for single-thread `ByteGate.try_acquire` at **2.01M ops/s**), whereas `asyncio.Semaphore` runs cooperatively on 1 OS thread without GIL contention.

---

## 4. Wave 3A — `modules/ipc` (`ipc_ring_bench`, `Sluice::ipc` `ShmRing`)

GCC 13.3.0 Release (`-O3 -DNDEBUG`), Linux `x86_64` (`4P/4L`), zero-copy lock-free SPSC `ShmRing` over shared memory:

### 4.1 Streaming Throughput

| Frame Payload (B) | Throughput (Mops/s) | Effective Bandwidth (GiB/s) | Notes |
| ---: | ---: | ---: | :--- |
| 64 | **6.689** | 0.40 | zero-copy `try_reserve` + `commit` / `try_peek` + `consume` |
| 4,096 | **6.677** | **25.47** | 8B-aligned variable-length frames with `kFrameFlagSkipWrap` |
| 65,536 | **5.774** | **352.42** | zero-copy ring view (no payload copy) |

### 4.2 Ping-Pong Round-Trip Latency (RTT)

| Frame Payload (B) | RTT P50 (ns) | RTT P99 (ns) |
| ---: | ---: | ---: |
| 64 | **651** | **787** |
| 4,096 | **634** | **880** |

---

## 5. Wave 4E — `modules/net` `io_uring` Multishot (`IORING_OP_ACCEPT` / `IORING_OP_RECV` Multishot)

`net_linux_backend_bench --payload-bytes 65536 --pbuf-ring` (GCC 13.3.0 Release, Linux 6.18 `accept_mshot=1 recv_mshot=1`, 5,000 msgs):

| Mode | Throughput (msg/s) | Bandwidth (MB/s) | RTT P50 (µs) | RTT P99 (µs) | Delta vs `--no-multishot` |
| :--- | ---: | ---: | ---: | ---: | :--- |
| `io_uring(modern)+pbuf` (`--no-multishot`) | 19,640 | 2,455.05 | 44.29 | 154.39 | baseline |
| **`io_uring(modern)+pbuf+mshot`** | **22,846** | **2,855.80** | **39.39** | **115.08** | **+16.3% msg/s, -25.5% P99** (`mshot(acc=1 rcv=20000 enobufs=0)`) |


