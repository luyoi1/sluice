# Sluice v1.1.1 Performance Diagnosis & Native `SLUICE_1.9` Benchmark Report

> **Date**: 2026-12-25  
> **Host**: `Linux-6.18.65-x86_64-with-glibc2.39` (`x86_64`, `4` container vCPUs)  
> **Raw Artifacts**: `/tmp/sluice-heavy-diag/{core_1e.json,cross_lib_smoke.json,suspense_a_net.json,suspense_b_suite1.json,diag_v111_summary.json}`  
> **Reproducibility**: All numbers below were collected under `@verify-heavy` exclusive lock in a single contiguous host window (`2026-12-25T02:58:29Z`). Every metric cites its exact command and raw JSON field path.

---

## Executive Summary

| Investigation | Empirical Root Cause | `v1.2.0` Actionable Verdict |
| :--- | :--- | :--- |
| **Suspense A**: `io_uring(modern)` 64 KiB / 256 KiB regression vs `io_uring(legacy)` | **`IORING_SETUP_DEFER_TASKRUN` (`DEFER`)** is the single dominant factor. Under multi-connection (`C=8/32`) 64 KiB and 256 KiB loopback streaming, disabling **only** `DEFER` (`SLUICE_NET_URING_DISABLE_DEFER=1`) recovers **`+16.5%` to `+31.9%`** throughput and cuts P99 by up to **`-33.6%`**, whereas disabling `MSG_RING`, `FIXED_FILES`, or `MULTISHOT` does not. Conversely, at **4 KiB** (`C=8/32`), `DEFER` is the main driver of `io_uring(modern)`'s **`+10.0%`–`+12.7%`** win over `legacy` and **`+24.5%`–`+27.7%`** win over `epoll`. | **No breaking rewrite needed.** Keep `DEFER_TASKRUN` on by default for small-message RPC (`<= 16 KiB`); document `enable_single_issuer_defer = false` / `SLUICE_NET_URING_DISABLE_DEFER=1` for `>= 64 KiB` bulk streaming; optionally evaluate `IORING_SETUP_COOP_TASKRUN` (without `DEFER_TASKRUN`) as a middle-ground tuning preset in `v1.2.0`. |
| **Suspense B**: Suite 1 total throughput Sluice vs Rust Tokio (`7,232` vs `12,014 req/s` in v1.1.0) | **100% caused by intentional `1/4` fast-lane capacity reservation (`ByteGate 25%` + `ResourceLane R=1`)**, NOT runtime scheduling overhead. With `(25%, R=1)`, slow Large tasks are capped at `3/4` workers (`70.76%` CPU utilization) so Short E2E P99 drops **`7.32×`** vs Rust Tokio (`4,530.28 µs` vs `33,182.28 µs`). Setting **`(0%, R=0)`** (matching Rust Tokio's pure FIFO semaphore) raises worker utilization to **`96.65%`** and boosts Sluice to **`11,343.56 req/s` — beating Rust Tokio (`11,093.45 req/s`) by `+2.25%`** with `3/3` vs `869/853` steady-state heap allocations. | **No core scheduling or `OrderedCommitter` hot-path rewrite needed in `v1.2.0`.** `slc_committer_submit` costs only `0.38–0.52 µs` avg and uncontended `ResourceLane` costs `1.09–1.26 µs` avg. Keep `(25%, R=1)` as the QoS isolation showcase; expose reserve tuning guidance for throughput-first vs tail-latency-first workloads. |
| **Native `SLUICE_1.9` Core Bench (`Suite 1E`)** | `slc_engine_post_batch` achieves **`14.66×`** higher throughput than `slc_engine_post_node` (`1.0421` vs `0.0711 Mops/s`, `0/0` malloc/free); `slc_committer_complete_batch` achieves **`1.62×`** higher throughput (`19.1089` vs `11.7824 Mops/s`, `4.36×` lower submit P50); `watch_window_ex` maintains exact **`O(1)`** advance latency (`144.0 ns` P50 at both `16` and `4096` slots). | Confirmed `T1` active-list watch pruning and `SLUICE_1.9` batch APIs deliver zero-allocation speedups in native C/C++. |

---

## 1. Native `SLUICE_1.9` Core Benchmarks (`core_net_bench --suite 1e`)

**Command**:
```bash
/tmp/sluice-heavy-t7-uring/core_net_bench --suite 1e --out-json /tmp/sluice-heavy-diag/core_1e.json
```
*(Full smoke gate `/tmp/sluice-heavy-t7-uring/core_net_bench --suite all --smoke` also passed with `rc=0` across all 50 grid points.)*

**Source JSON**: `/tmp/sluice-heavy-diag/core_1e.json` (`results[0..5].metrics.<metric>.median`)

| Case (`results[i].case_id`) | Throughput (`throughput_mops`) | Submit / Advance P50 (ns) | Submit / Advance P99 (ns) | `delta_malloc` / `delta_free` | Speedup / Scaling | JSON Field Path |
| :--- | ---: | ---: | ---: | :---: | :--- | :--- |
| `E1_engine_post_node_b64` | 0.0711 Mops/s | 15,111.02 ns | 38,821.20 ns | 0 / 0 | baseline (`B=64, T=4`) | `results[0].metrics.*.median` |
| **`E1_engine_post_batch_b64`** | **1.0421 Mops/s** | **1,001.87 ns** | **3,158.59 ns** | **0 / 0** | **`14.66×` tput, `15.08×` lower P50** | `results[1].metrics.*.median` |
| `E2_committer_try_submit_b64` | 11.7824 Mops/s | 33.88 ns | 40.84 ns | — | baseline (`MANUAL_PULL, B=64`) | `results[2].metrics.*.median` |
| **`E2_committer_complete_batch_b64`** | **19.1089 Mops/s** | **7.77 ns** | **9.27 ns** | — | **`1.62×` tput, `4.36×` lower P50** | `results[3].metrics.*.median` |
| `E3_watch_window_ex_cap16` | 5.1148 Mops/s | 144.00 ns | 162.00 ns | — | 16 inline slots, active at slot 15 | `results[4].metrics.*.median` |
| **`E3_watch_window_ex_cap4096`** | **4.9613 Mops/s** | **144.00 ns** | **216.00 ns** | — | **256× slots, `1.00×` P50 (`O(1)` verified)** | `results[5].metrics.*.median` |

---

## 2. Suspense A — Linux `io_uring(modern)` 64 KiB / 256 KiB Ablation Matrix

**Command**:
```bash
python3 benchmarks/scripts/diag_v111_perf.py \
  --uring-bin /tmp/sluice-heavy-t7-uring/net_ablation_bench \
  --epoll-bin /tmp/sluice-heavy-t7-epoll/net_ablation_bench \
  --suite1-bin /tmp/sluice-cross-lib-build/suite1_mixed_backpressure_bench \
  --out-dir /tmp/sluice-heavy-diag
```

**Source JSON**: `/tmp/sluice-heavy-diag/suspense_a_net.json` (`suspense_a.matrix[0..62].summary.*` and `suspense_a.v110_5k_replication[0..13].summary.*`; 3 repeats per cell, median reported).

### 2.1 Controlled Feature Ablation at 64 KiB (`payload_bytes = 65536`)

| Conns | Config (`config_id`) | Throughput (`msg_per_s_median`) | Bandwidth (`mb_per_s_median`) | RTT P50 (`p50_us_median`) | RTT P99 (`p99_us_median`) | Delta vs `io_uring_modern` | JSON Path |
| :---: | :--- | ---: | ---: | ---: | ---: | :--- | :--- |
| **C=1** | `epoll` | 22,260.7 | 2,782.59 MB/s | 39.18 µs | 125.37 µs | -7.3% msg/s | `matrix[21].summary` |
| **C=1** | `io_uring_legacy` | 24,845.4 | 3,105.67 MB/s | 36.56 µs | 126.68 µs | +3.4% msg/s, -14.8% P99 | `matrix[22].summary` |
| **C=1** | `io_uring_modern` | 24,023.6 | 3,002.95 MB/s | 36.21 µs | 148.69 µs | baseline | `matrix[23].summary` |
| **C=1** | **`io_uring_disable_defer`** | **24,969.9** | **3,121.23 MB/s** | **36.20 µs** | **109.08 µs** | **`+3.9%` msg/s, `-26.6%` P99** | `matrix[24].summary` |
| **C=1** | `io_uring_disable_msg_ring` | 24,822.4 | 3,102.80 MB/s | 35.98 µs | 148.85 µs | +3.3% msg/s, +0.1% P99 | `matrix[25].summary` |
| **C=1** | `io_uring_disable_fixed_files` | 24,985.0 | 3,123.12 MB/s | 35.96 µs | 131.77 µs | +4.0% msg/s, -11.4% P99 | `matrix[26].summary` |
| **C=1** | `io_uring_disable_multishot` | 24,753.5 | 3,094.18 MB/s | 36.13 µs | 144.46 µs | +3.0% msg/s, -2.8% P99 | `matrix[27].summary` |
| **C=8** | `epoll` | 21,380.5 | 2,672.56 MB/s | 350.47 µs | 608.12 µs | -5.1% msg/s | `matrix[28].summary` |
| **C=8** | `io_uring_legacy` | 25,643.2 | 3,205.40 MB/s | 286.56 µs | 501.03 µs | +13.9% msg/s, -27.1% P99 | `matrix[29].summary` |
| **C=8** | `io_uring_modern` | 22,523.1 | 2,815.38 MB/s | 335.14 µs | 687.26 µs | baseline | `matrix[30].summary` |
| **C=8** | **`io_uring_disable_defer`** | **26,230.9** | **3,278.86 MB/s** | **284.06 µs** | **456.07 µs** | **`+16.5%` msg/s, `-33.6%` P99** | `matrix[31].summary` |
| **C=8** | `io_uring_disable_msg_ring` | 22,794.4 | 2,849.30 MB/s | 319.15 µs | 608.46 µs | +1.2% msg/s, -11.5% P99 | `matrix[32].summary` |
| **C=8** | `io_uring_disable_fixed_files` | 23,556.8 | 2,944.60 MB/s | 313.63 µs | 542.27 µs | +4.6% msg/s, -21.1% P99 | `matrix[33].summary` |
| **C=8** | `io_uring_disable_multishot` | 23,154.6 | 2,894.33 MB/s | 323.03 µs | 623.62 µs | +2.8% msg/s, -9.3% P99 | `matrix[34].summary` |
| **C=32** | `epoll` | 17,974.8 | 2,246.85 MB/s | 1,728.60 µs | 2,747.36 µs | -1.3% msg/s | `matrix[35].summary` |
| **C=32** | `io_uring_legacy` | 18,356.1 | 2,294.51 MB/s | 1,442.99 µs | 3,383.62 µs | +0.8% msg/s | `matrix[36].summary` |
| **C=32** | `io_uring_modern` | 18,218.5 | 2,277.31 MB/s | 1,666.90 µs | 2,591.96 µs | baseline | `matrix[37].summary` |
| **C=32** | **`io_uring_disable_defer`** | **22,447.2** | **2,805.90 MB/s** | **1,371.70 µs** | **2,614.55 µs** | **`+23.2%` msg/s, `-17.7%` P50** | `matrix[38].summary` |
| **C=32** | `io_uring_disable_msg_ring` | 16,737.6 | 2,092.20 MB/s | 1,700.17 µs | 2,851.59 µs | -8.1% msg/s | `matrix[39].summary` |
| **C=32** | `io_uring_disable_fixed_files` | 19,306.6 | 2,413.33 MB/s | 1,606.07 µs | 2,529.81 µs | +6.0% msg/s | `matrix[40].summary` |
| **C=32** | `io_uring_disable_multishot` | 17,958.3 | 2,244.79 MB/s | 1,643.11 µs | 2,415.45 µs | -1.4% msg/s | `matrix[41].summary` |

### 2.2 Contrast Across Payload Sizes: 4 KiB vs 256 KiB (`C=1 / 8 / 32`)

| Payload | Conns | `epoll` (msg/s) | `io_uring_legacy` (msg/s) | `io_uring_modern` (msg/s) | `io_uring_disable_defer` (msg/s) | Effect of Disabling `DEFER` | JSON Paths |
| ---: | :---: | ---: | ---: | ---: | ---: | :--- | :--- |
| **4 KiB** | C=1 | 45,875.0 | 47,756.6 | 48,507.0 | 50,760.6 | +4.6% (1-inflight jitter) | `matrix[0..3].summary` |
| **4 KiB** | **C=8** | 52,536.6 | 58,042.7 | **65,419.8** | 58,909.7 | **`-10.0%` (`DEFER` helps!)** | `matrix[7..10].summary` |
| **4 KiB** | **C=32** | 50,350.3 | 58,464.2 | **64,304.7** | 60,089.4 | **`-6.6%` (`DEFER` helps!)** | `matrix[14..17].summary` |
| **256 KiB** | C=1 | 9,192.7 | 8,822.0 | 9,195.5 | 9,123.7 | -0.8% (mem-BW cap ~4.6 GB/s) | `matrix[42..45].summary` |
| **256 KiB** | **C=8** | 6,066.9 | 7,692.2 | 5,779.3 | **7,314.9** | **`+26.6%` (`DEFER` hurts!)** | `matrix[49..52].summary` |
| **256 KiB** | **C=32** | 3,948.5 | 5,205.2 | 3,765.3 | **4,967.6** | **`+31.9%` (`DEFER` hurts!)** | `matrix[56..59].summary` |

*(Exact 5,000-msg `C=1` replication in `suspense_a.v110_5k_replication[0..13]`: at 4 KiB `C=1`, single-connection ping-pong spans `40,220.9–52,158.5 msg/s` across configs due to 4-vCPU container scheduling jitter, explaining the v1.0 vs v1.1 4 KiB absolute variance; at 64 KiB `C=1` 5,000 msgs, `io_uring_legacy` `24,194.4 msg/s` (`v110_5k[8]`) vs `io_uring_modern` `23,888.8 msg/s` (`v110_5k[9]`) shows only `-1.3%` in median, confirming the v1.1.0 `-15.1%` single-run spike was amplified by container tail jitter on top of the real `DEFER_TASKRUN` multi-segment effect.)*

### 2.3 Root Cause & `v1.2.0` Recommendation (Suspense A)
1. **Mechanism**: `IORING_SETUP_DEFER_TASKRUN` defers kernel socket completion `task_work` until the reactor thread re-enters `io_uring_enter(IORING_ENTER_GETEVENTS)`.
   - For **4 KiB** messages (single TCP segment per turn), deferring `task_work` cleanly coalesces completions across `C=8/32` connections (`+10.0%–+12.7%` vs `legacy`, `+24.5%–+27.7%` vs `epoll`).
   - For **64 KiB / 256 KiB** messages (which exceed a single socket buffer / `sk_buff` write and require multiple partial `async_read_exact` / `async_write_all` turns on loopback), deferring `task_work` delays TCP window/buffer-drain wakeups until the next `io_uring_enter`, stalling multi-segment pipelining (`-12.2%` to `-27.7%` vs `legacy` at `C=8/32`). Turning off ONLY `DEFER` (`SLUICE_NET_URING_DISABLE_DEFER=1`) immediately recovers `+16.5%` to `+31.9%` while keeping `FIXED_FILES` and `MSG_RING` active.
2. **`v1.2.0` Recommendation**:
   - **Keep `enable_single_issuer_defer = true` by default** (wins substantially on small-message RPC / high-concurrency 4 KiB workloads).
   - **Document & recommend** `cfg.uring_tuning.enable_single_issuer_defer = false` (or `SLUICE_NET_URING_DISABLE_DEFER=1`) for bulk `>= 64 KiB` streaming workloads.
   - **Optional `v1.2.0` enhancement**: Evaluate `IORING_SETUP_COOP_TASKRUN` (without `DEFER_TASKRUN`) as an opt-in middle-ground mode in `UringTuningConfig` (additive, zero ABI break).

---

## 3. Suspense B — Suite 1 Mixed Fast/Slow Throughput & Stage Breakdown

**Command**:
```bash
# Executed via diag_v111_perf.py (tasks=400, workers=4, iters-per-us=80, repeats=5 per config):
/tmp/sluice-cross-lib-build/suite1_mixed_backpressure_bench \
  --mode sluice --tasks 400 --workers 4 --iters-per-us 80 \
  --fast-reserve-pct <25|0> --fast-reserve-lanes <1|0> --print-breakdown
```

**Source JSON**: `/tmp/sluice-heavy-diag/suspense_b_suite1.json` (`suspense_b.configs[0..4].summary.*`, `commit_hash_parity_ok = true`, all 5 configs produced identical `commit_hash = 14846466255639184751`).

### 3.1 Controlled Reserve Ablation vs Rust Tokio (Same Host Window)

| Config (`configs[i].config_id`) | Wall (ms) | Throughput (req/s) | Worker Util (%) | Short P50 / P99 (µs) | Large P50 / P99 (µs) | Peak RSS (MiB) | Steady dMalloc / dFree | JSON Path |
| :--- | ---: | ---: | ---: | :---: | :---: | ---: | :---: | :--- |
| `sluice_reserve_25pct_R1` *(default)* | 41.95 | 9,535.57 | 70.76% | **3,161.74 / 4,530.28** | 23,164.12 / 41,353.07 | 9.14 | **3 / 3** | `configs[0].summary` |
| `sluice_reserve_0pct_R1` | 44.46 | 8,997.80 | 73.39% | 37,497.92 / 42,106.95 | 21,896.53 / 42,401.98 | 9.15 | **3 / 3** | `configs[1].summary` |
| `sluice_reserve_25pct_R0` | 51.30 | 7,797.91 | 73.61% | 3,583.04 / 5,416.28 | 29,550.61 / 49,283.05 | 9.13 | **3 / 3** | `configs[2].summary` |
| **`sluice_reserve_0pct_R0`** *(FIFO)* | **35.26** | **11,343.56** | **96.65%** | 30,282.90 / 34,673.04 | **19,230.03 / 33,714.38** | 9.23 | **3 / 3** | `configs[3].summary` |
| `rust_tokio` *(FIFO baseline)* | 36.06 | 11,093.45 | — | 17,451.94 / 33,182.28 | 20,553.36 / 34,825.05 | 7.33 | 869 / 853 | `configs[4].summary` |

### 3.2 Per-Stage Latency Breakdown (`ByteGate` / `PriorityPool` / `ResourceLane` / `Compute` / `OrderedCommitter`)

**Source JSON**: `/tmp/sluice-heavy-diag/suspense_b_suite1.json` (`suspense_b.configs[i].summary.breakdown.{all,short,large}.*`)

| Config & Bucket | E2E Avg (µs) | `ByteGate` Wait (µs / %E2E) | `PriorityPool` Queue (µs / %E2E) | `ResourceLane` Wait (µs / %E2E) | Compute (µs / %E2E) | `Committer` Submit Avg / P99 (µs) | Tail Wait (ms) |
| :--- | ---: | ---: | ---: | ---: | ---: | :---: | ---: |
| **`25% / R=1` — All** | 4,849.28 | 2,517.57 (59.39%) | 1,401.86 (33.07%) | 1.09 (0.02%) | 299.24 (6.38%) | 0.52 / 2.73 | 2.07 |
| **`25% / R=1` — Short** | 2,789.17 | 597.25 (27.58%) | 1,541.84 (71.20%) | 0.64 (0.02%) | 21.95 (0.93%) | 0.28 / 1.17 | — |
| **`25% / R=1` — Large** | 22,896.82 | **19,800.46 (86.88%)** | 143.74 (0.70%) | 3.76 (0.02%) | 2,798.93 (12.02%) | 2.99 / 36.47 | — |
| **`0% / R=1` — Large** | 21,943.04 | 17,900.88 (82.80%) | 51.43 (0.22%) | **1,003.05 (4.32%)** | 2,985.78 (13.05%) | 1.55 / 23.59 | 1.69 |
| **`0% / R=0` — All** | 22,586.09 | 21,681.95 (95.94%) | 723.44 (2.59%) | 1.26 (0.01%) | 346.54 (1.51%) | 0.38 / 3.97 | **0.16** |
| **`0% / R=0` — Short** | 23,061.39 | 22,414.56 (97.11%) | 788.02 (2.77%) | 1.20 (0.00%) | 28.98 (0.13%) | 0.35 / 3.82 | — |
| **`0% / R=0` — Large** | 18,308.40 | 15,088.37 (82.41%) | 72.68 (0.40%) | 1.96 (0.01%) | 3,204.57 (17.25%) | 0.62 / 5.34 | — |

### 3.3 Root Cause & `v1.2.0` Recommendation (Suspense B)
1. **Quantified Split (Reservation Cost vs Scheduling Overhead)**:
   - Under the 4 MiB hard cap with 1 MiB Large tasks and 4 workers, **either** `fast_reserve_pct = 25%` (leaving `3 MiB` for slow tasks) **or** `fast_reserve_lanes = 1` (leaving `3` slow lanes) independently caps concurrent Large tasks at **3 out of 4 workers (`~71%–74%` CPU utilization)**.
   - Removing both reservations (`0% / R=0`) immediately unlocks the 4th worker for Large tasks: worker utilization rises from **`70.76%` -> `96.65%`**, throughput increases by **`+18.96%`** (`9,535.57` -> `11,343.56 req/s`), and **Sluice beats Rust Tokio (`11,093.45 req/s`) by `+2.25%`** while reducing steady-state allocations from `869/853` to `3/3` (`99.7%` reduction).
   - Pure Sluice runtime overhead (`ResourceLane` acquire/release `1.09–1.26 µs` avg, `OrderedCommitter` submit `0.38–0.52 µs` avg, tail wait `0.16 ms`) accounts for **`< 0.5%`** of wall time.
2. **`v1.2.0` Recommendation**:
   - **No core `Engine` / `ByteGate` / `ResourceLane` / `OrderedCommitter` source tuning is required in `v1.2.0`.**
   - Keep `(25%, R=1)` as Suite 1's default because it demonstrates Sluice's core architectural value proposition: trading `~16%` peak batch throughput for **`7.32×` lower Short-Task P99** (`4.53 ms` vs `33.18 ms`) under hard memory backpressure.

---

## 4. Verification Summary (T7 Gates)

- **NB-8 3-way `commit_hash` fail-closed self-test**: `python3 benchmarks/cross_lib/run_cross_lib_benchmarks.py --self-test` -> `PASS (5/5 NB-8 checks)` (includes CLI `--verify-suite1-json` mismatch returning `exit=1`).
- **Cross-lib smoke**: `python3 benchmarks/cross_lib/run_cross_lib_benchmarks.py --smoke --sluice-build /tmp/sluice-heavy-t7-uring --out-json /tmp/sluice-heavy-diag/cross_lib_smoke.json` -> `PASS` (`meta.suite1_hash_check`: `"Suite 1 commit_hash parity PASS (2 backends: ['rust_tokio', 'sluice'], hash=5006540395532005785)"`).
- **Core & Synthetic Bench smoke**: `core_net_bench --suite all --smoke` -> `PASS (rc=0)`; `synthetic_doc_bench --scale-ms 1` -> `PASS` (`commit_hash_parity=PASS`, `overall_ok=PASS`).
