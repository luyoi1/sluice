# Sluice v1.2.0 Linux Benchmark Report

> **Date**: 2026-12-25  
> **Host**: `Linux-6.18.65-x86_64-with-glibc2.39` (`x86_64`, `4` container vCPUs, `RLIMIT_NOFILE` soft=`1024` / hard=`4096`)  
> **Toolchain**: GCC 13.3.0 (`-O3 -DNDEBUG`), Rust `sluice-ipc` (`--release --offline`, 0 third-party crates), Python `3.12.16` (`Py_GIL_DISABLED=0`, `gil_enabled_runtime=True`)  
> **Runner Command**:
> ```bash
> python3 benchmarks/scripts/run_v120_benchmarks.py \
>   --build-dir /tmp/sluice-inc-gcc-rel \
>   --python-dir /tmp/sluice-inc-gcc-rel/bindings/python/python \
>   --out-dir /tmp/sluice-heavy-v120-bench
> ```
> **Raw JSON Artifacts**: `/tmp/sluice-heavy-v120-bench/{v120_summary,net_c10k_defer,micro_v12_scaling,ipc_cross_proc_cpp,ipc_cross_proc_rust,py_mt_and_ipc}.json` (collected in an isolated single-job run at `2026-12-25T04:33:07Z`). Every metric below cites its exact raw JSON file and field path.

---

## 1. `modules/net` — C1K / Adaptive C10K Scaling & `DEFER_TASKRUN` Tuning

**Source JSON**: `/tmp/sluice-heavy-v120-bench/net_c10k_defer.json` (`net_c10k.cases[0..16].summary.*`, 3 repeats per cell, median reported).  
All 17 cells ran with `IORING_REGISTER_RING_FDS` active (`caps.registered_ring_fd = 1`) and `IORING_ACCEPT_MULTISHOT` handling 100% of connections (`mshot.acc == effective_conns`). `net_c10k_bench` automatically raises `RLIMIT_NOFILE` from soft=`1024` to hard=`4096` (`rlimit_nofile_soft = 4096`, `rlimit_nofile_hard = 4096`) and caps requested connections at `(rlim_soft - 256) / 2 = 1920` when `10,000` is requested in a `4096`-FD container.

### 1.1 4 KiB Small-Message Scaling (`C=1 .. C=1,920` & `DEFER` On vs Off)

| Case (`cases[i].case_id`) | Conns (`eff/req`) | `DEFER` | Throughput (`msg_per_s_median`) | Bandwidth (`mb_per_s_median`) | RTT P50 / P99 / P99.9 (µs) | `mshot.acc` | JSON Path |
| :--- | :---: | :---: | ---: | ---: | :---: | ---: | :--- |
| `4k_c1_defer_on` | 1 / 1 | ON | 50,166.5 | 391.93 MB/s | 17.61 / 70.07 / 227.94 | 1 | `cases[0].summary` |
| **`4k_c8_defer_on`** | 8 / 8 | **ON** | **60,195.1** | **470.27 MB/s** | **111.92 / 372.57 / 584.06** | 8 | `cases[1].summary` |
| `4k_c8_defer_off` | 8 / 8 | OFF | 41,688.2 | 325.69 MB/s | 147.35 / 687.94 / 858.43 | 8 | `cases[6].summary` |
| **`4k_c32_defer_on`** | 32 / 32 | **ON** | **47,863.9** | **373.94 MB/s** | **570.17 / 1,603.79 / 1,950.46** | 32 | `cases[2].summary` |
| `4k_c32_defer_off` | 32 / 32 | OFF | 46,098.6 | 360.15 MB/s | 607.47 / 1,542.98 / 1,626.45 | 32 | `cases[7].summary` |
| `4k_c256_defer_on` | 256 / 256 | ON | 37,229.1 | 290.85 MB/s | 6,478.25 / 10,381.69 / 10,535.80 | 256 | `cases[3].summary` |
| **`4k_c1000_defer_on`** | **1,000 / 1,000** | **ON** | **35,290.1** | **275.70 MB/s** | **26,227.97 / 41,233.19 / 41,683.61** | **1,000** | `cases[4].summary` |
| `4k_c1000_defer_off` | 1,000 / 1,000 | OFF | 27,688.4 | 216.32 MB/s | 35,093.17 / 42,911.38 / 43,054.04 | 1,000 | `cases[8].summary` |
| **`4k_c10000_adaptive_defer_on`** | **1,920 / 10,000** *(RLIMIT cap)* | **ON** | **33,205.0** | **259.41 MB/s** | **55,206.64 / 67,464.90 / 67,885.98** | **1,920** | `cases[5].summary` |

### 1.2 64 KiB Bulk Streaming (`DEFER` On vs Off)

| Conns | `DEFER=ON` (`msg/s`, `MB/s`, P99) | `DEFER=OFF` (`msg/s`, `MB/s`, P99) | Gain from `DEFER=OFF` | JSON Paths |
| :---: | :--- | :--- | :--- | :--- |
| **C=1** | 18,046.6 / 2,255.82 MB/s / 208.68 µs | 16,533.0 / 2,066.63 MB/s / 263.20 µs | -8.4% (single-conn loopback jitter) | `cases[9..10].summary` |
| **C=8** | 11,745.7 / 1,468.21 MB/s / 1,726.28 µs | **12,310.4 / 1,538.80 MB/s / 1,488.76 µs** | **`+4.8%` msg/s, `-13.8%` P99** | `cases[11..12].summary` |
| **C=32** | 6,500.6 / 812.57 MB/s / 11,652.80 µs | **8,265.1 / 1,033.14 MB/s / 8,683.34 µs** | **`+27.1%` msg/s, `-25.5%` P99** | `cases[13..14].summary` |
| **C=256** | 4,970.9 / 621.37 MB/s / 73,057.15 µs | **7,038.8 / 879.86 MB/s / 51,801.46 µs** | **`+41.6%` msg/s, `-29.1%` P99** | `cases[15..16].summary` |

**Tuning Guidance (Confirmed at Scale)**:
- **Small-message RPC (`<= 16 KiB`)**: Keep `UringTuningConfig::enable_single_issuer_defer = true` (default) — delivers **`+44.4%`** at `C=8` and **`+27.5%`** at `C=1,000` (`35,290.1` vs `27,688.4 msg/s`).
- **Large-payload bulk streaming (`>= 64 KiB`, multi-connection)**: Set `enable_single_issuer_defer = false` (or `SLUICE_NET_URING_DISABLE_DEFER=1`) — delivers **`+27.1%`** at `C=32` and **`+41.6%`** at `C=256` with `-25.5%` to `-29.1%` lower P99.

---

## 2. `modules/micro` — `T=4 / 8 / 16` `MicroPool` & `ShardedByteCache` Scaling

**Source JSON**: `/tmp/sluice-heavy-v120-bench/micro_v12_scaling.json` (`results[0..23]`, 5 runs + 1 warmup, `alloc_interpose_active = true`).

### 2.1 `MicroPool` vs Core `Engine::post_node` (`T=4 / 8 / 16`, `Batch=512`)

| Work (ns) | Threads | `core_post_node` (Mops/s) | `micro_post` (Mops/s / speedup) | `micro_post_batch` (Mops/s / speedup) | `micro_post_batch` Submit P50/P99 (ns) | `dMalloc` (`micro`) | JSON Paths |
| ---: | :---: | ---: | :--- | :--- | :---: | :---: | :--- |
| 0 | **4** | 0.2410 | 0.4787 (`1.99×`) | **2.4926 (`10.34×`)** | 124 / 124 | **0 / 0** | `results[0..2]` |
| 0 | **8** | 0.0476 | 0.3533 (`7.42×`) | **1.2236 (`25.71×`)** | 235 / 235 | **0 / 0** | `results[3..5]` |
| 0 | **16** | 0.0376 | 0.4104 (`10.90×`) | **0.6615 (`17.57×`)** | 538 / 538 | **0 / 0** | `results[6..8]` |
| 2,000 | **4** | 0.1937 | **0.7756 (`4.00×`)** | 0.6973 (`3.60×`) | 143 / 143 | **0 / 0** | `results[9..11]` |
| 2,000 | **8** | 0.0248 | 0.4061 (`16.40×`) | **0.6210 (`25.07×`)** | 193 / 193 | **0 / 0** | `results[12..14]` |
| 2,000 | **16** | 0.0283 | 0.3577 (`12.62×`) | **0.4047 (`14.28×`)** | 535 / 535 | **0 / 0** | `results[15..17]` |

### 2.2 `ShardedByteCache` vs Core `ByteGate::try_acquire` (`T=4 / 8 / 16`)

| Threads | `core_bytegate_try_acquire` (Mops/s, P50/P99 ns, dMalloc) | **`sharded_byte_cache`** (Mops/s, P50/P99 ns, dMalloc) | Speedup vs Core | JSON Paths |
| :---: | :--- | :--- | :--- | :--- |
| **4** | 2.4768 Mops/s (`174 / 12,023 ns`, dM=9) | **5.9103 Mops/s (`142 / 379 ns`, dM=0)** | **`2.39×` tput, `31.7×` lower P99** | `results[18..19]` |
| **8** | 2.7202 Mops/s (`130 / 8,547 ns`, dM=17) | **6.0031 Mops/s (`139 / 3,552 ns`, dM=0)** | **`2.21×` tput, `2.41×` lower P99** | `results[20..21]` |
| **16** | 2.3018 Mops/s (`136 / 12,228 ns`, dM=33) | **5.2516 Mops/s (`99 / 943 ns`, dM=0)** | **`2.28×` tput, `13.0×` lower P99** | `results[22..23]` |

---

## 3. Cross-Process Zero-Copy IPC (`ShmRing` C++ / Rust / Python vs `pipe` & `AF_UNIX` UDS)

All benchmarks run across **two separate OS processes** (`fork()` for C++/Python, `Command::spawn` for pure-Rust `sluice-ipc`).

**Source JSONs**:
- C++ vs POSIX `pipe` / `AF_UNIX` UDS: `/tmp/sluice-heavy-v120-bench/ipc_cross_proc_cpp.json` (`ipc_cpp.stream[0..8]`, `ipc_cpp.rtt[0..5]`)
- Pure-Rust `sluice-ipc`: `/tmp/sluice-heavy-v120-bench/ipc_cross_proc_rust.json` (`ipc_rust.stream[0..2]`, `ipc_rust.rtt[0..1]`)
- Python `sluice.ipc` vs `os.pipe` / `socket.socketpair(AF_UNIX)`: `/tmp/sluice-heavy-v120-bench/py_mt_and_ipc.json` (`ipc_python.stream[0..8]`, `ipc_python.rtt[0..1]`)

### 3.1 Cross-Process Streaming Throughput (`64 B` / `4 KiB` / `64 KiB`)

| Transport | 64 B (`Mops/s` / `GiB/s`) | 4 KiB (`Mops/s` / `GiB/s`) | 64 KiB (`Mops/s` / `GiB/s`) | JSON Source |
| :--- | :---: | :---: | :---: | :--- |
| **`sluice_shm_ring_cpp`** | **4.0726 / 0.243** | **3.3018 / 12.595** | **3.1194 / 190.396** | `ipc_cross_proc_cpp.json:stream[0,3,6]` |
| **`sluice_shm_ring_rust`** *(pure Rust)* | **2.8695 / 0.171** | **3.0406 / 11.599** | **1.3591 / 82.951** | `ipc_cross_proc_rust.json:stream[0..2]` |
| **`sluice_shm_ring_python`** | **1.8509 / 0.110** | **1.1029 / 4.207** | **0.4365 / 26.640** | `py_mt_and_ipc.json:ipc_python.stream[0,3,6]` |
| `posix_pipe` (C++) | 0.4353 / 0.026 | 0.2038 / 0.777 | 0.0108 / 0.661 | `ipc_cross_proc_cpp.json:stream[1,4,7]` |
| `unix_uds` (C++) | 0.2708 / 0.016 | 0.1415 / 0.540 | 0.0041 / 0.251 | `ipc_cross_proc_cpp.json:stream[2,5,8]` |
| `python_os_pipe` | 0.4443 / 0.026 | 0.2496 / 0.952 | 0.0199 / 1.214 | `py_mt_and_ipc.json:ipc_python.stream[1,4,7]` |
| `python_unix_uds` | 0.2517 / 0.015 | 0.1128 / 0.430 | 0.0190 / 1.162 | `py_mt_and_ipc.json:ipc_python.stream[2,5,8]` |

### 3.2 Cross-Process Ping-Pong RTT (`64 B` & `4 KiB`)

| Transport | 64 B P50 / P99 / P99.9 (ns) | 4 KiB P50 / P99 / P99.9 (ns) | Speedup vs `unix_uds` (P50) | JSON Source |
| :--- | :---: | :---: | :--- | :--- |
| **`sluice_shm_ring_cpp`** | **492.0 / 5,724.0 / 82,364.0** | **618.0 / 13,011.0 / 310,820.0** | **`172.7×` (64B) / `176.6×` (4K)** | `ipc_cross_proc_cpp.json:rtt[0,3]` |
| **`sluice_shm_ring_rust`** | **664.0 / 8,925.0 / 122,558.0** | **754.0 / 6,887.0 / 84,857.0** | **`128.0×` (64B) / `144.8×` (4K)** | `ipc_cross_proc_rust.json:rtt[0,1]` |
| **`sluice_shm_ring_python`** | **1,462.0 / 15,814.0 / 1,682,168.0** | **1,451.0 / 20,345.0 / 1,270,393.0** | **`58.1×` (64B) / `75.2×` (4K)** | `py_mt_and_ipc.json:ipc_python.rtt[0,1]` |
| `posix_pipe` (C++) | 70,581.0 / 409,050.0 / 2,019,172.0 | 71,571.0 / 632,157.0 / 2,256,521.0 | 1.20× / 1.53× | `ipc_cross_proc_cpp.json:rtt[1,4]` |
| `unix_uds` (C++) | 84,964.0 / 568,947.0 / 2,512,215.0 | 109,159.0 / 631,143.0 / 3,085,830.0 | 1.00× (baseline) | `ipc_cross_proc_cpp.json:rtt[2,5]` |

---

## 4. Python Multi-Thread Scaling (`1T / 2T / 4T / 8T`)

> **Environment Note (Local 3.12 GIL Baseline vs CI Free-Threaded `3.13t/3.14t` Gate)**:  
> This cloud container ships **CPython `3.12.16`** (`py_gil_disabled_build = false`, `gil_enabled_runtime = true`, `free_threaded_active = false`). All four Sluice Python extensions (`_sluice_ext`, `_control_ext`, `_telemetry_ext`, `_ipc_ext`) declare `Py_MOD_GIL_NOT_USED` and are verified under `3.13t/3.14t` free-threaded builds in GitHub Actions CI; the table below records the **CPython 3.12 GIL-enabled baseline** on this host using the same `benchmarks/scripts/py_mt_scaling_bench.py` harness (which auto-detects `sys._is_gil_enabled()` when run on `3.13t/3.14t`).

**Source JSON**: `/tmp/sluice-heavy-v120-bench/py_mt_and_ipc.json` (`meta.*`, `mt_scaling[0..7]`).

| Component | Threads | Throughput (`ops_per_s`) | Latency (`us_per_op`) | Scaling vs 1T (`speedup_vs_1t`) | JSON Path |
| :--- | :---: | ---: | ---: | ---: | :--- |
| `ByteGate.try_acquire` | 1 | 1,227,495.6 | 0.815 µs | 1.000× | `mt_scaling[0]` |
| `ByteGate.try_acquire` | 2 | 542,854.5 | 1.842 µs | 0.442× *(GIL)* | `mt_scaling[1]` |
| `ByteGate.try_acquire` | 4 | 61,979.7 | 16.134 µs | 0.050× *(GIL)* | `mt_scaling[2]` |
| `ByteGate.try_acquire` | 8 | 47,980.8 | 20.842 µs | 0.039× *(GIL)* | `mt_scaling[3]` |
| `GcraRateLimiter.try_acquire` | 1 | 1,420,579.0 | 0.704 µs | 1.000× | `mt_scaling[4]` |
| `GcraRateLimiter.try_acquire` | 2 | 417,122.0 | 2.397 µs | 0.294× *(GIL)* | `mt_scaling[5]` |
| `GcraRateLimiter.try_acquire` | 4 | 78,617.3 | 12.720 µs | 0.055× *(GIL)* | `mt_scaling[6]` |
| `GcraRateLimiter.try_acquire` | 8 | 47,119.6 | 21.223 µs | 0.033× *(GIL)* | `mt_scaling[7]` |
