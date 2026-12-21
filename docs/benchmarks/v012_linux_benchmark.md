# Sluice v0.12.0 — Linux x86_64 Benchmark, cgroup v2 Stress & USDT Verification Report

## 1. Environment & Methodology

| Field | Value |
| :--- | :--- |
| **OS / Kernel** | Debian GNU/Linux 12 (bookworm), `Linux 6.12.105+ #1 SMP Sat Sep 19 19:37:41 UTC 2026 x86_64` |
| **CPU** | Intel(R) Xeon(R) Platinum 8481C (2 vCPUs online, `cpuset.cpus.effective = 0-1`) |
| **Memory** | 7.8 GiB RAM, 0 B Swap |
| **Compilers** | GCC `12.2.0-14+deb12u1` (`Release`, `-O3 -DNDEBUG`), Clang `19.1.7` (USDT cross-verification) |
| **USDT Header** | `systemtap-sdt-dev 4.8-2` (`/usr/include/x86_64-linux-gnu/sys/sdt.h`) |
| **Branch / Baseline** | `feat/linux-benchmarks-usdt` (stacked on `feat/linux-net-epoll` @ `5c6ceca`) |
| **Contention Guard** | Verified idle host (`top %CPU <= 0.2%`, no `cc1plus`/`clang++`/`ctest`/`ninja`) prior to timed runs |

**Exact Commands Executed**
```bash
./build_mods/micro_vs_core_bench --suite all --runs 9 --warmup 2 --out-json docs/benchmarks/linux_micro_bench.json
./build/core_net_bench --runs 9 --out-json ./core_net_bench.json
./build/example_flagship_streaming_pipeline
./build_mods/example_fullstack_edge_gateway
./build/test_v081_fuzz_cgroup_topology
```

> **Note:** The 64/128 MiB RSS stress table in §5 was collected by a standalone verification harness run under `taskset -c 0,1`.

---

## 2. `micro_vs_core_bench` (`--suite all --runs 9 --warmup 2`)

Raw JSON artifact committed at [`docs/benchmarks/linux_micro_bench.json`](linux_micro_bench.json).

### 2.1 Granularity Sweep (`T=4, batch=512`)

| Work (ns) | `core_post` (Mops/s) | `core_post_node` (Mops/s) | `naive_mutex_pool` (Mops/s) | `micro_post` (Mops/s) | `micro_post_batch` (Mops/s) | `micro_post_batch` vs `core_post_node` | Alloc (`node` / `micro`) |
| ---: | ---: | ---: | ---: | ---: | ---: | ---: | :---: |
| **0** | 0.980 | 0.954 | 0.662 | 1.992 | **6.714** | **7.04x** | 0/0 / 0/0 |
| **200** | 0.937 | 0.708 | 0.967 | 1.747 | **4.164** | **5.89x** | 0/0 / 0/0 |
| **2,000** | 0.807 | 0.806 | 0.827 | 0.752 | **0.909** | **1.13x** | 0/0 / 0/0 |
| **20,000** | **0.099** | **0.099** | 0.098 | 0.069 | 0.093 | 0.94x | 0/0 / 0/0 |
| **200,000** | **0.010** | **0.010** | **0.010** | 0.006 | **0.010** | 1.02x | 0/0 / 0/0 |
| **2,000,000** | 0.002 | 0.002 | 0.002 | 0.002 | 0.002 | 1.01x | 0/0 / 0/0 |

### 2.2 Scaling Highlights (`batch=512`)

| Work (ns) | Threads | `core_post_node` (Mops/s) | `micro_post` (Mops/s) | `micro_post_batch` (Mops/s) | `micro_post_batch` Speedup vs node |
| ---: | ---: | ---: | ---: | ---: | ---: |
| **0** | 1 | 5.987 | 3.498 | **20.240** | **3.38x** |
| **0** | 2 | 5.179 | 3.246 | **14.969** | **2.89x** |
| **0** | 4 | 3.223 | 2.286 | **9.043** | **2.81x** |
| **0** | 8 | 0.392 | 2.145 | **5.668** | **14.47x** |
| **200** | 1 | 2.950 | 2.009 | **4.053** | **1.37x** |
| **200** | 2 | 2.608 | 2.078 | **3.889** | **1.49x** |
| **200** | 4 | 2.341 | 1.736 | **3.547** | **1.52x** |
| **200** | 8 | 0.402 | 1.770 | **2.886** | **7.18x** |
| **2,000** | 1..8 | 0.463–0.551 | 0.410–0.466 | 0.450–0.500 | 0.91x–1.07x |

### 2.3 Burst & Contention Suites

| Suite | Case | `core_post_node` / `ByteGate` (Mops/s) | `micro_post` (Mops/s) | `micro_post_batch` / `ShardedByteCache` (Mops/s) | Notes |
| :--- | :--- | ---: | ---: | ---: | :--- |
| `burst` | T=4, B=64 | 1.019 | 1.808 | **2.876** | 2.82x vs node, 0/0 alloc |
| `burst` | T=4, B=512 | 2.131 | 2.957 | **11.483** | 5.39x vs node, 0/0 alloc |
| `burst` | T=4, B=4096 | 3.735 | 2.420 | **18.067** | 4.84x vs node, 0/0 alloc |
| `contention` | T=1, 2000 ops | **8.363** (P50 72 ns) | — | 1.205 (P50 303 ns) | `core_bytegate_try_acquire` vs `sharded_byte_cache` |
| `contention` | T=2, 2000 ops | **6.729** (P50 70 ns) | — | 2.983 (P50 300 ns) | `sharded_byte_cache` eff=123.8% |
| `contention` | T=4, 2000 ops | **8.223** (P50 71 ns) | — | 3.346 (P50 280 ns) | `sharded_byte_cache` eff=69.4% |
| `contention` | T=8, 2000 ops | **7.356** (P50 70 ns) | — | 3.424 (P50 284 ns) | `sharded_byte_cache` eff=35.5% vs 11.0% |

### 2.4 Core (`Sluice::Engine`) vs `Sluice::micro` Crossover Analysis

- **Choose `Sluice::micro` (`post_batch`)** when task duration is **< 2 µs** (e.g., 0–500 ns packet/codec/cache micro-tasks) and producers can submit in batches of 64–4,096 items with no need for strict priority aging or admission control. On 2 vCPUs, `micro_post_batch` achieves **3.4x–7.0x** higher throughput (up to **20.24 Mops/s** at T=1, **18.07 Mops/s** on 4,096-item bursts) with **0 heap allocations**.
- **Choose Core (`Sluice::Engine` via `post_node`)** when task duration is **≥ 2 µs** or whenever you need deterministic **P0/P1/P2 priority**, **Fast/Slow deficit aging**, **cgroup v2 topology awareness**, **`ByteGate` memory capping**, **`ResourceLane` concurrency caps**, **`OrderedCommitter`**, or **`TraceRing` causality**. At ≥ 2 µs, task execution dominates dispatch overhead (`core_post_node` 0.806 vs `micro_post_batch` 0.909 Mops/s; at 20 µs, `core_post_node` 0.099 vs `micro_post` 0.069 Mops/s) with **0 heap allocations** and strict tail-latency control.
- **Note on 2-vCPU VM oversubscription**: At `T=8` on a 2-vCPU VM, single-queue mutex contention and scheduler preemption elevate `RelIQR%` across several runs (flagged `HIGH` by the harness when `RelIQR > 10%`). Core `post_node` still delivers 61–74 ns median submit latency under uncontended conditions.

---

## 3. `core_net_bench` (`--runs 9`, ABI=`0x00010700`)

| Suite | Case | Result |
| :--- | :--- | :--- |
| **1A** | `A1_g0_same_T1_256B` | **13.257 Mops/s** (IQR=1.12%), P50=104 ns, P99=125 ns |
| **1A** | `A1_g0_same_T2_256B` | 7.302 Mops/s (IQR=1.94%), eff=27.5%, P50=107 ns, P99=2,257 ns |
| **1A** | `A1_g0_same_T4_256B` | 9.039 Mops/s (IQR=13.10%), eff=17.0%, P50=105 ns, P99=1,866 ns |
| **1A** | `A1_g0_same_T8_256B` | 5.382 Mops/s (IQR=10.16%), eff=5.1%, P50=106 ns, P99=4,206 ns |
| **1A** | `A1_g0_same_T1_4096B` | **13.278 Mops/s** (IQR=0.64%), P50=104 ns, P99=125 ns |
| **1A** | `A2_g0_cross_T8_256B` | 0.966 Mops/s (IQR=4.65%), acqP50=254 ns, acqP99=7,608 ns |
| **1A** | `A3_g0_mixed_elephant_mouse` | **fast=3.765 Mops/s**, fastP99=**11.86 µs**, slowP99=3.71 ms, **peak=24.00 MiB** |
| **1B** | `B_W0_poll_P4_M64` | **7.984 Mev/s** (IQR=4.22%), batch=63.0, coal=1,013,340× |
| **1B** | `B_W1_sat_P8_M16` | 0.604 Mev/s (IQR=10.86%), batch=15.1, coal=329.8× |
| **1C** | `C1_gate_fast_baseline_Q0` | fastP50=0.11 µs, fastP99=0.12 µs, fastMax=12.37 µs |
| **1C** | `C1_active_gate_Q1000` | jitP99=0.41 ms, fastP50=0.14 µs, fastP99=0.17 µs, fastP99.9=0.35 µs |
| **1C** | `C1_active_gate_Q10000` | jitP99=0.00 ms, fastP50=0.14 µs, fastP99=0.17 µs, fastP99.9=0.36 µs |
| **1C** | `C2_timer_heap_cancel_M10000` | cancelP50=1.42 µs, P99=5.89 µs, topHalfP99=6.16 µs (IQR=1.92%) |
| **1D** | `D_cold64_B8192` (`post`) | dMalloc=8,132, dFreeDrain=7,171, postP50=102 ns, postP99=128 ns |
| **1D** | `D_post_node_B512` (`post_node`) | **dMalloc=0, dFreeDrain=0**, postP50=**61 ns**, postP99=**68 ns** |
| **1D** | `D_post_node_B2048` (`post_node`) | **dMalloc=0, dFreeDrain=0**, postP50=**61 ns**, postP99=**68 ns** |
| **1D** | `D_post_node_B8192` (`post_node`) | **dMalloc=0, dFreeDrain=0**, postP50=**61 ns**, postP99=**64 ns** |

---

## 4. End-to-End Demo Verification

### 4.1 `example_flagship_streaming_pipeline`

| Mode | Wall (ms) | Peak WS (MiB) | Mouse Ready P50/P99 (ms) | Mouse Commit P50/P99 (ms) | Elephant Ready P99 (ms) | Timeouts Handled | OrderedCommit | Hash Parity |
| :--- | ---: | ---: | :---: | :---: | ---: | ---: | :---: | :---: |
| `naive_unbounded` | 38.87 | 160.0 | 14.13 / 24.43 | 38.85 / 38.85 | 38.62 | 0 | 24/24 | baseline |
| `sluice_flagship` | 103.22 | **32.0** | **11.98 / 19.16** | 57.95 / 89.88 | 102.28 | 1 | 24/24 | **OK** |

Diagnostics: `Engine::latency()` queue_wait P50/P99 = `8 / 2048 us` (`n=178`), exec P50/P99 = `0 / 11828 us` (`n=177`), `TraceRing` events = `853`, dropped = `0`.

### 4.2 `example_fullstack_edge_gateway` (5 modules + Core)

- Frames (E2E): **24 / 24 verified** (strict ordinal + CRC)
- Control GCRA: 24 admitted, 0 rejected (burst rem=63)
- Control CircuitBreaker: state=closed, trips=0
- Control AdaptiveGate: `98304 -> 102400 B` (applied=yes)
- `coro_ext` `select+Watch`: 2/2 workers woke via `Watch<bool>`
- `MicroPool` (4-way): exec=96, steals=0, batch_posts=24
- `ShardedByteCache`: fast_hits=92, refills=4, leases=96
- `NetLoop` I/O (`epoll`/`eventfd`): rx=`26085 B`, tx=`26085 B`, throttles=0
- `OrderedFrameWriter`: fast=24, handoff=0, busy_ret=0
- HTTP Observability: `/healthz=200`, `/metrics=200` (`19334 B`)
- Wall Time: **4.76 ms**

---

## 5. cgroup v2 Topology & `256 MiB`-Envelope `ByteGate` Stress Verification

- **CTest**: `test_v081_fuzz_cgroup_topology` — **Passed (0.09 s)**
- **Live Host `/sys/fs/cgroup`**: `/proc/self/cgroup` = `0::/workload.slice/runc-workload.scope`, `cpuset.cpus.effective` = `0-1`, `detect_concurrency()` -> `affinity=2 quota=0 effective=2 limited=0`.
- **Synthetic `cpu.max` Quota Cases**:
  - `cpu.max = "200000 100000"` -> `quota=2`, `effective=2`, `limited=1`
  - `cpu.max = "150000 100000"` -> `quota=2`, `effective=2`, `limited=1`
  - `cpu.max = "50000 100000"` -> `quota=1`, `effective=1`, `limited=1`
- **`taskset -c 0,1` Concurrent `ByteGate` Stress (8 threads × 128 frames, real page-touched 1–4 MiB buffers + `shrink_lease` to 25%)**:

| `ByteGate` Budget | `total_grants` | `max_used` (MiB) | Violations | Peak RSS `VmHWM` | Total Processed | Elapsed | Throughput |
| ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: |
| **64 MiB** | 1,024 | 29.00 | **0** | **43,564 KiB (42.54 MiB)** | 1.75 GiB | 0.065 s | 15,732.5 ops/s |
| **128 MiB** | 1,024 | 29.00 | **0** | **43,564 KiB (42.54 MiB)** | 1.75 GiB | 0.068 s | 15,098.5 ops/s |

Peak RSS stayed strictly **< 256 MiB** (`42.54 MiB`) across both envelopes with zero budget violations.

---

## 6. Opt-In Linux USDT Control-Plane Probes (`-DSLUICE_ENABLE_USDT=ON`)

- **Default (`SLUICE_ENABLE_USDT=OFF`)**: all `SLUICE_USDT_PROBE*` macros expand to `((void)0)` (0 bytes, 0 instructions).
- **Opt-In (`-DSLUICE_ENABLE_USDT=ON` on Linux)**: fail-fast `CheckIncludeFileCXX("sys/sdt.h")` check, zero writable `_semaphore` globals (`Semaphore: 0x0000000000000000`), compiled cleanly with `-Wall -Wextra -Wpedantic -Werror -fno-exceptions -fno-rtti` on both **GCC 12.2.0** and **Clang 19.1.7** (local `_Pragma("clang diagnostic ignored \"-Wc++20-extensions\"")` scoped strictly around `<sys/sdt.h>` macro expansion).
- **7 `.note.stapsdt` Probes (provider `sluice`)**:
  - `cancel_trigger` (GCC: 1 site, Clang: 4 sites)
  - `committer_sink_error` (GCC: 2 sites, Clang: 2 sites)
  - `deadline_exceeded` (GCC: 4 sites, Clang: 4 sites)
  - `gate_budget_changed` (GCC: 1 site, Clang: 1 site)
  - `gate_overloaded` (GCC: 1 site, Clang: 1 site)
  - `lane_limit_changed` (GCC: 1 site, Clang: 1 site)
  - `trace_ring_drop` (GCC: 48 inlined sites, Clang: 36 inlined sites)
- **Verification**:
  - `test_usdt_probes` CTest: **1/1 Passed (0.01 s)** on both GCC 12 and Clang 19 (ELF `.note.stapsdt` inspection + runtime exercise of all 7 probe paths).
  - `tests/scripts/audit_symbols.sh`: **PASS 100%** on both GCC 12 and Clang 19 (exact 93 exported symbols + version nodes, 0 new `DT_NEEDED`, 0 writable globals in `.data`/`.bss`, all 20 negative controls caught).
