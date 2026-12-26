# Sluice v1.7.0 — Linux (`x86_64`, Kernel `6.18.65`) Benchmark Report

> **Commit**: `4b427e2` (`dev/v1.7-wave`, clean working tree with all Wave 1 + Wave 2 deliverables merged)
> **Runner**: [`benchmarks/scripts/run_v170_benchmarks.py`](../../benchmarks/scripts/run_v170_benchmarks.py)

---

## 1. Test Environment

| Field | Value |
| :--- | :--- |
| **OS / Kernel** | Ubuntu 24.04.5 LTS / `Linux 6.18.65 #1-DevBox SMP PREEMPT_DYNAMIC x86_64` |
| **CPU / RAM** | 4 vCPU (`Intel(R) Xeon(R) CPU @ 2.30GHz`, 4 cores) / 15 GiB RAM |
| **GCC** | `g++ (Ubuntu 13.3.0-6ubuntu2~24.04.1) 13.3.0` |
| **Clang** | `Ubuntu clang version 18.1.3 (1ubuntu1)` |
| **CMake / Ninja** | CMake 3.28.3 + Ninja 1.11.1 |
| **Build Config** | `-DCMAKE_BUILD_TYPE=RelWithDebInfo -DSLUICE_NET_LINUX_BACKEND=IO_URING -DSLUICE_BUILD_BENCHMARKS=ON` |

---

## 2. Reproducible Run Command

```bash
python3 benchmarks/scripts/run_v170_benchmarks.py \
  --build-dir /tmp/sluice-inc-gcc-uring \
  --cxx g++ \
  --extra-cxx clang++-18 \
  --out-dir /tmp/v170_bench_out
```

---

## 3. `W1-EXEC-SPLIT` Single-TU Compile-Time Reduction

Measured with `CCACHE_DISABLE=1`, `-std=c++20 -O2 -fno-exceptions -fno-rtti -Iinclude -Imodules/micro/include -fsyntax-only`, median of 5 runs:

### 3.1 GCC 13.3.0

| Minimal TU | Median (ms) | Min (ms) | Max (ms) | Reduction vs `execution.hpp` | Raw 5 Runs (ms) |
| :--- | :---: | :---: | :---: | :---: | :--- |
| `<sluice/execution.hpp>` (umbrella) | `1337.28` | `1312.30` | `1478.42` | baseline (`0.0%`) | `[1388.09, 1323.31, 1478.42, 1312.30, 1337.28]` |
| `<sluice/execution/core.hpp>` | **`763.68`** | `738.05` | `795.09` | **`-42.9%`** | `[761.76, 738.05, 795.09, 763.68, 780.53]` |
| `<sluice/execution_coro.hpp>` | **`871.07`** | `858.40` | `911.13` | **`-34.9%`** | `[911.13, 897.46, 871.07, 858.40, 866.57]` |
| `<sluice/micro/execution_scheduler.hpp>` | **`866.67`** | `840.61` | `876.61` | **`-35.2%`** | `[876.61, 866.67, 840.61, 875.67, 845.50]` |

### 3.2 Clang 18.1.3

| Minimal TU | Median (ms) | Min (ms) | Max (ms) | Reduction vs `execution.hpp` | Raw 5 Runs (ms) |
| :--- | :---: | :---: | :---: | :---: | :--- |
| `<sluice/execution.hpp>` (umbrella) | `1597.49` | `1550.38` | `1625.26` | baseline (`0.0%`) | `[1597.49, 1550.38, 1579.49, 1625.26, 1609.96]` |
| `<sluice/execution/core.hpp>` | **`881.90`** | `861.20` | `919.98` | **`-44.8%`** | `[888.30, 881.90, 861.20, 872.07, 919.98]` |
| `<sluice/execution_coro.hpp>` | **`1042.22`** | `1040.25` | `1069.04` | **`-34.8%`** | `[1069.04, 1040.25, 1041.64, 1042.22, 1068.51]` |
| `<sluice/micro/execution_scheduler.hpp>` | **`1033.93`** | `1027.97` | `1073.43` | **`-35.3%`** | `[1033.93, 1073.43, 1053.54, 1031.60, 1027.97]` |

> **Observation**: Splitting `<sluice/execution.hpp>` into 6 layered subheaders cuts minimal-TU syntax/parse time by **42.9% (GCC 13)** / **44.8% (Clang 18)** for `<sluice/execution/core.hpp>` and **~35%** for `<sluice/execution_coro.hpp>` and `<sluice/micro/execution_scheduler.hpp>` (remaining baseline cost is dominated by C++20 standard library headers `<atomic>`, `<type_traits>`, `<tuple>`).

---

## 4. `W1-CORE-TIMER` 10K Concurrent Short-Timeout Optimization

Command: `/tmp/sluice-inc-gcc-uring/v170_timer_10k_bench --json` (`ops_per_round = 10000`, `threads = 4`, `rounds = 5`):

| Scenario | Arm Throughput | Cancel Throughput | Combined Throughput | Arm P50 (ns) | Arm P99 (ns) | Cancel P50 (ns) | Cancel P99 (ns) | Avg Drain (ms) |
| :--- | :---: | :---: | :---: | :---: | :---: | :---: | :---: | :---: |
| `ascending_non_min` | `1.124 Mops/s` | `1.771 Mops/s` | **`1.376 Mops/s`** | `357.0` | `45253.0` | `380.0` | `31449.0` | `0.0` |
| `equal_deadline_tie` | `1.288 Mops/s` | `2.048 Mops/s` | **`1.581 Mops/s`** | `328.0` | `35413.0` | `334.0` | `28612.0` | `0.0` |
| `short_timeout_fire` | `0.824 Mops/s` | `0.000 Mops/s` | **`0.824 Mops/s`** | `304.0` | `83821.0` | `0.0` | `0.0` | `15.5` |

---

## 5. `W1-URING-DEEP` & `W2-WIN-UDP-GSO` Linux `io_uring` Measurements

### 5.1 3-Tier Kernel Probe Cascade (`test_net_v170_uring_deep`) & UDP GSO/GRO (`test_net_uds_udp`)

| Tier / Target | Env Override | Active Mode | Wall Time (ms) | Result |
| :--- | :--- | :--- | :---: | :---: |
| Tier 1 (Linux 6.1+) | *(default)* | `SINGLE_ISSUER \| DEFER_TASKRUN \| R_DISABLED` | `38.33` | **PASS** (`three_tier_cascade`, `read_fixed`, `udp_recvmsg_multishot_pbuf`) |
| Tier 2 (Linux 5.19–6.0) | `SLUICE_NET_URING_DISABLE_DEFER=1` | `COOP_TASKRUN \| TASKRUN_FLAG` | `39.13` | **PASS** (`three_tier_cascade`, `read_fixed`, `udp_recvmsg_multishot_pbuf`) |
| Tier 3 (Linux 5.15–5.18) | `SLUICE_NET_URING_FORCE_LEGACY=1` | `IORING_SETUP_CLAMP` legacy | `38.05` | **PASS** (`three_tier_cascade`, `read_fixed`, `udp_recvmsg_multishot_pbuf`) |
| `test_net_uds_udp` | *(default)* | Linux `UDP_SEGMENT` / `UDP_GRO` + fallback | — | **PASS** |

### 5.2 Fixed-Buffer Zero-Copy (`v140_fixed_zc_bench --json`, 16 conns × 256 × 256 KiB = 1 GiB)

| Path | Throughput (GiB/s) | Wall (ms) | CPU ms / GiB | `send_zc_ops` / `notifs` / `fallbacks` |
| :--- | :---: | :---: | :---: | :---: |
| `plain_send` | `1.984` | `503.920` | `489.244` | `0 / 0 / 0` |
| `send_zc_unregistered` | `1.803` | `554.671` | `481.661` | `4096 / 4096 / 0` |
| `fixed_buf_send_zc` | **`1.995`** | **`501.253`** | **`438.923`** | `4096 / 4096 / 0` |

- `fixed_buf_send_zc` vs `plain_send`: **`1.005×`** throughput, **`-10.29%`** CPU ms/GiB (`pass_positive_gain_vs_plain: true`).
- `fixed_buf_send_zc` vs `send_zc_unregistered`: **`1.107×`** throughput, **`-8.87%`** CPU ms/GiB (`pass_positive_gain_vs_unreg_zc: true`).

### 5.3 64-Ring Unified Wakeup (`v140_futex_64ring_bench --json`, 64 rings, 1000 samples)

| Path | Blocking Threads | `eventfd`s | Kernel Wakes | P50 (µs) | P99 (µs) | P999 (µs) | Max (µs) |
| :--- | :---: | :---: | :---: | :---: | :---: | :---: | :---: |
| `uring_futex` (`IORING_OP_FUTEX_WAIT`) | `0` | **`0`** | `1128` | `33.712` | `97.302` | **`262.079`** | **`298.515`** |
| `eventfd_baseline` | `0` | `64` | `1128` | `25.182` | `92.266` | `711.682` | `757.121` |

- Zero `eventfd` file descriptors (64 → 0) with **2.72× lower P999** (`262.1 µs` vs `711.7 µs`) and **2.54× lower Max** tail latency (`298.5 µs` vs `757.1 µs`) on this 4-vCPU DevBox VM.
