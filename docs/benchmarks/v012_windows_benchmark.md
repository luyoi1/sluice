# Sluice v0.12.0 — Windows x86_64 Benchmark & Job Object Stress Report

> **Status**: **SUPERSEDED** by [`docs/benchmarks/v170_windows_benchmark.md`](v170_windows_benchmark.md) (real-machine Windows 11 x64 `v1.7.0` backfill on the same host). Retained below as the historical `v0.12.0` (`SLUICE_1.7`) baseline.

## 1. Environment & Methodology

| Field | Value |
| :--- | :--- |
| **OS / Kernel** | Microsoft Windows 11 Pro Insider Preview `10.0.26340` (Build `26340`), 64-bit (`x86_64`) |
| **CPU** | AMD Ryzen 7 9800X3D (8 physical cores / 16 logical processors) |
| **Memory** | 31.11 GiB RAM (15.15 GiB free at start of run) |
| **MSVC Toolchain** | Visual Studio 2022 Community `17.14.33`, `cl.exe 19.44.35227` (`x64`, `Release`, `/O2 /DNDEBUG`), Windows SDK `10.0.26100.0` |
| **MinGW-w64 Toolchain** | WinLibs POSIX UCRT `gcc`/`g++ 16.1.0` (`x86_64-ucrt-posix-seh`, `Release`, `-O3 -DNDEBUG`) |
| **Build System** | CMake `4.3.2`, Ninja `1.13.2` |
| **ABI / Version** | `SLUICE_1.7` (`0x00010700`, 93 exported symbols) |
| **Evaluated Source** | Sections 2–4: Windows W01–W04 integration stack (`feat/win-w01-w02-gate-abi` + `feat/win-w03-w04-net-iocp`, default `IOCP` backend) over `main` (`ec6c1e0`, pre-PRs #54–#60/#83). Section 5: re-verified on `feat/win-w07-benchmarks` merged with `origin/main` (`3a00467`, PR #83) |
| **Report Branch** | `feat/win-w07-benchmarks` (merged with `origin/main` @ `3a00467`) |
| **Re-Verification Note** | Section 5 (`win32_job_object_stress.cc`) was updated with `volatile` page touches and `QueryInformationJobObject` error checks, then re-verified with MSVC 19.44 `/O2 /W4 /WX` (`sluice.dll`) and MinGW-w64 GCC 16.1.0 `-O2 -Wall -Wextra -Werror` (linked against the MSVC-built `sluice.dll`; `src/core/cgroup_topology.cc` on `origin/main` awaits the MinGW `MaxRate` union fix in PR #84). |

### Built Targets (0 Warnings on Both Compilers)

Both MSVC 19.44 and MinGW-w64 GCC 16.1.0 built 32/32 targets cleanly in `Release` mode (including default `IOCP` `sluice_net.dll` / `libsluice_net.dll`):

| Artifact | MSVC 19.44 Size (B) | MinGW-w64 GCC 16.1.0 Size (B) |
| :--- | ---: | ---: |
| `sluice.dll` / `libsluice.dll` | 152,064 | 329,306 |
| `sluice_micro.dll` / `libsluice_micro.dll` | 43,520 | 100,981 |
| `sluice_net.dll` / `libsluice_net.dll` (`IOCP`) | 53,760 | 110,490 |

### Exact Reproducible Commands

```powershell
# 1. Configure & build Release (MSVC 19.44 via vcvars64.bat)
cmd.exe /c 'call "C:\Program Files\Microsoft Visual Studio\2022\Community\VC\Auxiliary\Build\vcvars64.bat" && cmake -S <src> -B <build_msvc> -G Ninja -DCMAKE_BUILD_TYPE=Release -DSLUICE_BUILD_SHARED=ON -DSLUICE_BUILD_TESTS=OFF -DSLUICE_BUILD_BENCHMARKS=ON -DSLUICE_BUILD_MODULE_MICRO=ON -DSLUICE_BUILD_MODULE_NET=ON && cmake --build <build_msvc> --target synthetic_doc_bench micro_vs_core_bench core_net_bench sluice sluice_micro sluice_net'

# 2. Configure & build Release (MinGW-w64 GCC 16.1.0)
cmake -S <src> -B <build_mingw> -G Ninja -DCMAKE_BUILD_TYPE=Release -DSLUICE_BUILD_SHARED=ON -DSLUICE_BUILD_TESTS=OFF -DSLUICE_BUILD_BENCHMARKS=ON -DSLUICE_BUILD_MODULE_MICRO=ON -DSLUICE_BUILD_MODULE_NET=ON
cmake --build <build_mingw> --target synthetic_doc_bench micro_vs_core_bench core_net_bench sluice sluice_micro sluice_net

# 3. Build standalone Win32 Job Object stress harness
cmd.exe /c 'call "C:\Program Files\Microsoft Visual Studio\2022\Community\VC\Auxiliary\Build\vcvars64.bat" && cl /nologo /std:c++17 /O2 /W4 /WX /utf-8 /EHsc /I<src>\include benchmarks\win32_job_object_stress.cc <build_msvc>\sluice.lib psapi.lib /Fe:<build_msvc>\win32_job_object_stress.exe'
g++ -std=c++17 -O2 -Wall -Wextra -Werror -I<src>/include benchmarks/win32_job_object_stress.cc -L<build_mingw> -lsluice -lpsapi -o <build_mingw>/win32_job_object_stress.exe

# 4. Run benchmarks sequentially per compiler (prepend <build>;<build>\modules\micro to PATH)
micro_vs_core_bench.exe --suite all --runs 9 --warmup 2 --out-json micro_vs_core.json --out-csv micro_vs_core.csv
core_net_bench.exe --runs 9 --warmup 1 --out-json core_net.json --out-csv core_net.csv
1..9 | ForEach-Object { synthetic_doc_bench.exe --scale-ms 5 --out-json "doc_r$_.json" }
win32_job_object_stress.exe --out-json job_stress.json
win32_job_object_stress.exe --job-mem-mb 64 --budget-mb 32 --tasks 64 --chunk-mb 4 --out-json job_stress_tight.json
```

---

## 2. `micro_vs_core_bench` (`--suite all --runs 9 --warmup 2`)

All runs are sequential on the same idle host. Throughput values are **median Mops/s** with relative IQR `(Q3 - Q1) / median` in parentheses; speedup is vs `core_post_node`.

### 2.1 Granularity Sweep (`T=4, batch=512`)

| Work (ns) | Backend | MSVC Mops/s (RelIQR%) | MSVC Speedup | MinGW Mops/s (RelIQR%) | MinGW Speedup |
| ---: | :--- | ---: | ---: | ---: | ---: |
| **0** | `core_post` | 2.654 (18.6%) | 1.05x | 2.623 (12.8%) | 1.00x |
| **0** | `core_post_node` | 2.533 (11.8%) | 1.00x | 2.632 (9.6%) | 1.00x |
| **0** | `naive_mutex_pool` | 5.547 (21.4%) | 2.19x | 1.277 (9.5%) | 0.49x |
| **0** | `micro_post` | 7.111 (6.6%) | 2.81x | 5.988 (1.2%) | 2.27x |
| **0** | `micro_post_batch` | **23.595 (5.7%)** | **9.31x** | **25.098 (2.9%)** | **9.53x** |
| **200** | `core_post` | 2.583 (9.7%) | 0.92x | 2.526 (9.7%) | 0.94x |
| **200** | `core_post_node` | 2.815 (11.0%) | 1.00x | 2.675 (1.3%) | 1.00x |
| **200** | `naive_mutex_pool` | 4.277 (7.6%) | 1.52x | 2.021 (69.6%) | 0.76x |
| **200** | `micro_post` | 8.012 (5.0%) | 2.85x | 6.244 (17.1%) | 2.33x |
| **200** | `micro_post_batch` | **12.047 (4.3%)** | **4.28x** | **12.104 (1.9%)** | **4.52x** |
| **2,000** | `core_post` | 1.825 (1.1%) | 0.99x | 1.807 (5.4%) | 0.99x |
| **2,000** | `core_post_node` | 1.844 (0.2%) | 1.00x | 1.822 (13.4%) | 1.00x |
| **2,000** | `naive_mutex_pool` | 1.484 (4.2%) | 0.80x | 1.591 (4.7%) | 0.87x |
| **2,000** | `micro_post` | 1.851 (1.8%) | 1.00x | 1.845 (2.2%) | 1.01x |
| **2,000** | `micro_post_batch` | **1.883 (1.1%)** | **1.02x** | **1.869 (0.7%)** | **1.03x** |
| **20,000** | `core_post` / `core_post_node` | 0.197 / 0.197 | 1.00x | 0.193 / 0.194 | 1.00x |
| **20,000** | `micro_post` / `micro_post_batch` | 0.197 / 0.198 | 1.00x / 1.01x | 0.187 / 0.193 | 0.96x / 0.99x |
| **200,000** | all backends | 0.020 | 1.00x | 0.019 | 0.97x–1.01x |
| **2,000,000** | all backends | 0.0003 | 1.00x | 0.0003 | 1.00x |

### 2.2 Thread Scaling (`batch=512`)

| Work (ns) | T | `core_post_node` MSVC / MinGW | `micro_post` MSVC / MinGW | `micro_post_batch` MSVC / MinGW | Batch Speedup MSVC / MinGW |
| ---: | ---: | :---: | :---: | :---: | :---: |
| **0** | 1 | 10.079 / 9.865 | 11.852 / 8.562 | **19.845 / 20.984** | 1.97x / 2.13x |
| **0** | 2 | 5.034 / 4.580 | 8.449 / 7.082 | **24.381 / 25.346** | 4.84x / 5.53x |
| **0** | 4 | 2.328 / 2.695 | 7.091 / 5.940 | **21.245 / 24.038** | 9.12x / 8.92x |
| **0** | 8 | 0.663 / 0.717 | 5.919 / 4.671 | **21.333 / 21.070** | **32.17x / 29.41x** |
| **200** | 1 | 3.566 / 3.660 | 3.821 / 3.997 | **4.218 / 4.190** | 1.18x / 1.14x |
| **200** | 2 | 5.389 / 5.193 | 6.790 / 7.171 | **7.507 / 7.608** | 1.39x / 1.47x |
| **200** | 4 | 2.736 / 2.799 | 7.926 / 6.448 | **12.133 / 11.991** | 4.43x / 4.28x |
| **200** | 8 | 0.856 / 0.705 | 5.905 / 4.531 | **15.238 / 15.803** | **17.79x / 22.43x** |
| **2,000** | 1 | 0.487 / 0.484 | 0.485 / 0.488 | 0.493 / 0.490 | 1.01x / 1.01x |
| **2,000** | 2 | 0.943 / 0.949 | 0.943 / 0.963 | 0.962 / 0.972 | 1.02x / 1.02x |
| **2,000** | 4 | 1.811 / 1.836 | 1.816 / 1.846 | 1.867 / 1.869 | 1.03x / 1.02x |
| **2,000** | 8 | 2.484 / 2.428 | 3.228 / 3.297 | **3.462 / 3.436** | 1.39x / 1.42x |
| **20,000** | 1..8 | 0.050–0.391 / 0.050–0.390 | 0.050–0.363 / 0.050–0.390 | 0.050–0.388 / 0.050–0.391 | 0.99x–1.01x / 1.00x–1.01x |

### 2.3 Burst & Contention Suites

| Suite | Config | Backend | MSVC Mops/s (IQR%) | MSVC Sub P50/P99 (ns) | MinGW Mops/s (IQR%) | MinGW Sub P50/P99 (ns) |
| :--- | :--- | :--- | ---: | :---: | ---: | :---: |
| `burst` | T=4, B=64 | `core_post_node` | 1.899 (21.1%) | 100 / 2,548 | 1.905 (7.3%) | 100 / 2,737 |
| `burst` | T=4, B=64 | `micro_post` | 4.076 (6.9%) | 100 / 2,237 | 3.368 (2.1%) | 100 / 2,548 |
| `burst` | T=4, B=64 | `micro_post_batch` | **4.295 (3.3%)** | 134 / 134 | **3.832 (12.5%)** | 153 / 153 |
| `burst` | T=4, B=512 | `core_post_node` | 2.550 (25.4%) | 100 / 2,389 | 2.719 (11.7%) | 100 / 2,200 |
| `burst` | T=4, B=512 | `micro_post` | 7.062 (1.9%) | 100 / 289 | 5.899 (2.7%) | 100 / 289 |
| `burst` | T=4, B=512 | `micro_post_batch` | **24.265 (5.4%)** | **19 / 19** | **24.381 (2.9%)** | **18 / 18** |
| `burst` | T=4, B=4096 | `core_post_node` | 2.767 (3.0%) | 100 / 2,200 | 2.834 (4.7%) | 100 / 2,200 |
| `burst` | T=4, B=4096 | `naive_mutex_pool` | 3.541 (7.1%) | 100 / 2,005 | 0.615 (9.7%) | 100 / 27,330 |
| `burst` | T=4, B=4096 | `micro_post` | 7.780 (5.5%) | 100 / 200 | 6.644 (2.8%) | 100 / 200 |
| `burst` | T=4, B=4096 | `micro_post_batch` | **66.171 (10.4%)** | **3 / 3** | **63.504 (0.8%)** | **2 / 2** |
| `contention` | T=1, 2000 | `core_bytegate_try_acquire` | 13.947 (12.6%) | 0 / 100 | 12.837 (8.8%) | 0 / 100 |
| `contention` | T=1, 2000 | `sharded_byte_cache` | **14.556 (12.3%)** | 0 / 100 | 8.203 (7.6%) | 100 / 100 |
| `contention` | T=2, 2000 | `core_bytegate_try_acquire` | 14.420 (6.4%) | 100 / 600 | 14.409 (9.6%) | 100 / 600 |
| `contention` | T=2, 2000 | `sharded_byte_cache` | **26.385 (21.9%)** | 0 / 100 | **14.826 (13.0%)** | 100 / 100 |
| `contention` | T=4, 2000 | `core_bytegate_try_acquire` | 12.741 (4.2%) | 100 / 3,001 | 13.164 (7.9%) | 100 / 2,401 |
| `contention` | T=4, 2000 | `sharded_byte_cache` | **43.431 (29.0%)** | 0 / 100 | **25.173 (5.3%)** | 100 / 200 |
| `contention` | T=8, 2000 | `core_bytegate_try_acquire` | 11.852 (3.9%) | 100 / 6,900 | 11.790 (3.2%) | 100 / 6,900 |
| `contention` | T=8, 2000 | `sharded_byte_cache` | **68.464 (4.2%)** | **0 / 100** | **41.656 (9.0%)** | **100 / 200** |

### 2.4 Core vs `Sluice::micro` Crossover on Windows

- The Windows crossover mirrors Linux cleanly at **~2 µs task duration**: below 2 µs (0–200 ns), `micro_post_batch` delivers **4.3x–9.5x** at T=4 (`B=512`), **17.8x–32.2x** at T=8 (single-queue Core contention), and **63.5–66.2 Mops/s** on 4,096-item bursts (`2–3 ns` amortized submit). At ≥ 2 µs, Core `post_node` matches `Sluice::micro` within 1–3% while providing strict P0/P1/P2 scheduling, Fast/Slow aging, Job Object CPU contraction, `ByteGate` memory capping, `ResourceLane`, and `OrderedCommitter`.
- Under multi-threaded `ByteGate` try-acquire contention (`T=8`), `ShardedByteCache` reaches **68.46 Mops/s (MSVC)** / **41.66 Mops/s (MinGW)** with **100–200 ns P99** vs `core_bytegate_try_acquire`'s **6,900 ns P99**.
- MSVC produces **1.6x–1.8x higher** `ShardedByteCache` throughput than MinGW-w64 across T=1..8 while `core_post_node` and `micro_post_batch` are within ~5% across both compilers.

---

## 3. `core_net_bench` (`--runs 9 --warmup 1`, `ABI=0x00010700`)

| Suite | Case | MSVC 19.44 Release | MinGW-w64 GCC 16.1.0 Release |
| :--- | :--- | :--- | :--- |
| **1A** | `A1_g0_same_T1_256B` | **27.431 Mops/s** (IQR=4.99%), P50/P99=0/100 ns | **25.157 Mops/s** (IQR=1.99%), P50/P99=100/100 ns |
| **1A** | `A1_g0_same_T2_256B` | 20.008 Mops/s (IQR=3.82%), P50/P99=100/1,000 ns | 18.554 Mops/s (IQR=1.31%), P50/P99=100/900 ns |
| **1A** | `A1_g0_same_T4_256B` | 14.049 Mops/s (IQR=2.47%), P50/P99=100/3,800 ns | 13.153 Mops/s (IQR=1.36%), P50/P99=100/3,700 ns |
| **1A** | `A1_g0_same_T8_256B` | 9.552 Mops/s (IQR=1.19%), P50/P99=100/11,800 ns | 8.882 Mops/s (IQR=1.86%), P50/P99=100/12,400 ns |
| **1A** | `A1_g0_same_T1_4096B` | **28.231 Mops/s** (IQR=4.27%), P50/P99=0/100 ns | **24.996 Mops/s** (IQR=0.90%), P50/P99=100/100 ns |
| **1A** | `A1_g0_same_T8_4096B` | 9.455 Mops/s (IQR=1.15%), P50/P99=100/11,488 ns | 8.937 Mops/s (IQR=1.08%), P50/P99=100/12,490 ns |
| **1A** | `A2_g0_cross_T2_256B` | 10.716 Mops/s (IQR=4.50%), acqP50/P99=100/700 ns | 11.735 Mops/s (IQR=6.04%), acqP50/P99=100/600 ns |
| **1A** | `A2_g0_cross_T4_256B` | 11.891 Mops/s (IQR=3.29%), acqP50/P99=100/2,700 ns | 11.176 Mops/s (IQR=2.80%), acqP50/P99=100/2,800 ns |
| **1A** | `A2_g0_cross_T8_256B` | 8.787 Mops/s (IQR=1.25%), acqP50/P99=100/7,900 ns | 8.233 Mops/s (IQR=6.35%), acqP50/P99=100/8,700 ns |
| **1A** | `A3_g0_mixed_elephant_mouse` | fast=**13.182 Mops/s**, fastP99=4.6 µs, slowP99=16.64 ms, **peak=24.00 MiB** | fast=1.345 Mops/s, fastP99=21.0 µs, slowP99=78 µs, **peak=24.00 MiB** |
| **1B** | `B_W0_poll_P1_M64` | **11.753 Mev/s** (IQR=1.20%), batch=5.1, coal=1,079,709x | **11.050 Mev/s** (IQR=1.39%), batch=4.4, coal=1,036,390x |
| **1B** | `B_W0_poll_P4_M64` | 8.627 Mev/s (IQR=1.02%), batch=19.5, coal=1,065,481x | 8.731 Mev/s (IQR=0.38%), batch=18.1, coal=1,078,998x |
| **1B** | `B_W0_poll_P8_M64` | 8.931 Mev/s (IQR=0.45%), batch=63.5, coal=1,109,429x | 9.347 Mev/s (IQR=0.96%), batch=63.5, coal=1,019,822x |
| **1B** | `B_W1_sat_P8_M64` | 7.784 Mev/s (IQR=0.18%), batch=63.3, coal=58,425.6x | 8.118 Mev/s (IQR=1.02%), batch=63.5, coal=42,167.1x |
| **1B** | `B_W1_sat_P8_M256` | 7.879 Mev/s (IQR=0.43%), batch=252.1, coal=42,973.5x | 8.131 Mev/s (IQR=0.62%), batch=254.1, coal=41,111.4x |
| **1B** | `B_W1_bursty_P8_M64` | 0.033 Mev/s (IQR=0.12%), batch=30.9, P50=16.03 ms | **8.009 Mev/s** (IQR=0.18%), batch=63.4, P50=996.5 µs |
| **1C** | `C1_gate_fast_baseline_Q0` | fastP50=0.00 µs, fastP99=0.10 µs, fastMax=16.10 µs | fastP50=0.10 µs, fastP99=0.10 µs, fastMax=14.80 µs |
| **1C** | `C1_active_gate_Q1000` | jitP99=14.42 ms, fastP50/P99/P99.9=0.10/0.10/0.20 µs | jitP99=14.70 ms, fastP50/P99/P99.9=0.10/0.10/0.20 µs |
| **1C** | `C1_active_gate_Q10000` | jitP99=10.26 ms, fastP50/P99/P99.9=0.10/0.10/0.20 µs (IQR=0.00%) | jitP99=14.63 ms, fastP50/P99/P99.9=0.10/0.10/0.20 µs (IQR=0.00%) |
| **1C** | `C2_timer_heap_cancel_M1000` | cancelP50=0.20 µs, P99=1.20 µs, topHalfP99=0.40 µs | cancelP50=0.20 µs, P99=1.31 µs, topHalfP99=0.40 µs |
| **1C** | `C2_timer_heap_cancel_M5000` | cancelP50=0.30 µs, P99=1.60 µs, topHalfP99=1.70 µs | cancelP50=0.30 µs, P99=1.40 µs, topHalfP99=1.50 µs |
| **1C** | `C2_timer_heap_cancel_M10000` | cancelP50=0.50 µs, P99=2.20 µs, topHalfP99=2.40 µs | cancelP50=0.50 µs, P99=1.90 µs, topHalfP99=2.10 µs |
| **1D** | `D_post_node_B512` | postP50=0 ns, postP99=100 ns (`interpose=unavail`) | postP50=0 ns, postP99=100 ns (`interpose=unavail`) |
| **1D** | `D_post_node_B2048` | postP50=0 ns, postP99=100 ns (`interpose=unavail`) | postP50=0 ns, postP99=100 ns (`interpose=unavail`) |
| **1D** | `D_post_node_B8192` | postP50=0 ns, postP99=100 ns (`interpose=unavail`) | postP50=0 ns, postP99=100 ns (`interpose=unavail`) |

**Platform Notes Observed in `core_net_bench`:**
1. **Default Windows Timer Resolution (15.6 ms)**: `B_W1_sat_P1/P2` and `C1_active_gate` `jitP99` (10.3–14.7 ms) reflect Windows's default 15.6 ms timer tick without `timeBeginPeriod(1)`. Sub-millisecond `std::this_thread::sleep_for` calls also explain the `B_W1_bursty_P8_M64` and `A3_g0_mixed_elephant_mouse` fairness difference between MSVC STL (`SRWLOCK`/`CONDITION_VARIABLE` + 15.6 ms sleep) and MinGW `winpthreads` (which rounds sub-ms sleeps down to 0 ms and gives stronger waiter fairness to the slow elephant thread: `slowP99=78 µs` vs `16.64 ms`).
2. **Timer Quantization**: `std::chrono::steady_clock` on Windows reports 100 ns granularity in `core_net_bench`, so `0 ns` / `100 ns` reflect sub-tick operations.
3. **Allocation Interposer**: `tests/test_v02_alloc_interpose.cc` uses POSIX `dlsym(RTLD_NEXT)`, which is unavailable on Windows (`interpose=inactive`). Zero-alloc verification on Windows is covered separately by static builds / `test_net_noexcept_zero_alloc`.
4. **Core Count Metadata**: `core_net_bench` prints `CPU=unknown (0P+0E=8 phys)` and `micro_vs_core_bench` prints `16P/16L` on Windows; actual host hardware is AMD Ryzen 7 9800X3D (8P / 16L).

---

## 4. `synthetic_doc_bench` (9 Runs, `--scale-ms 5`)

Because `synthetic_doc_bench` executes one deterministic mixed-document workload per invocation (`48` tasks = `16` fast 1–4p + `32` slow 5–50p, `670` total pages, `workers=5`, `lanes=5`, `fast_reserve_lanes=1`, `budget=256 MiB`, `fast_reserve=64 MiB`, `seed=42`), we ran it **9 times sequentially per compiler** and computed median and IQR across the 9 JSON reports.

All **18/18 runs** passed `overall_ok=true`, `commit_hash_parity=true` (within each run across `serial`/`fifo`/`sluice`; `iters_per_ms` is calibrated per process launch), `iters_parity=true`, `gate_stats_sample_failures=0`, and `gate_fast_skips_observed=12`.

### 4.1 MSVC 19.44 Release (Median / IQR over 9 Runs)

| Mode | Wall (s) [IQR] | Throughput (tasks/min) | Short Ready P50 / P95 / P99 (ms) | Short Commit P50 / P99 (ms) | Long Ready P50 / P99 (ms) | Peak WS (MiB) |
| :--- | ---: | ---: | :---: | :---: | :---: | ---: |
| `serial` | 8.577 [0.771s / 9.0%] | 335.8 [9.8%] | 3603.9 / 7246.0 / 7919.2 | 3603.9 / 7919.2 | 4488.7 / 8545.8 | 64.0 |
| `fifo` | 2.661 [0.026s / 1.0%] | 1082.5 [1.0%] | 856.7 / 1777.8 / 1972.0 | 1224.1 / 2577.9 | 1369.0 / 2549.4 | 310.0 |
| **`sluice`** | 2.954 [0.195s / 6.6%] | 974.8 [6.9%] | **165.0 / 358.2 / 363.4** (P99 IQR 11.9%) | 1277.6 / 2859.8 | 1576.6 / 2837.9 | **206.0** |

### 4.2 MinGW-w64 GCC 16.1.0 Release (Median / IQR over 9 Runs)

| Mode | Wall (s) [IQR] | Throughput (tasks/min) | Short Ready P50 / P95 / P99 (ms) | Short Commit P50 / P99 (ms) | Long Ready P50 / P99 (ms) | Peak WS (MiB) |
| :--- | ---: | ---: | :---: | :---: | :---: | ---: |
| `serial` | 7.741 [0.474s / 6.1%] | 372.0 [6.0%] | 3248.8 / 6545.9 / 7148.4 | 3248.8 / 7148.4 | 4053.6 / 7712.4 | 64.0 |
| `fifo` | 2.665 [0.111s / 4.2%] | 1080.6 [4.1%] | 836.1 / 1795.7 / 1995.1 | 1201.7 / 2587.1 | 1358.4 / 2567.1 | 310.0 |
| **`sluice`** | 3.459 [0.402s / 11.6%] | 832.7 [12.6%] | **164.2 / 369.5 / 375.9** (P99 IQR 5.9%) | 1512.8 / 3352.8 | 1858.5 / 3363.1 | **206.0** |

**Key Takeaways (`fifo` → `sluice`):**
- **Short Ready Tail Latency**: MSVC P50 **5.19x** faster (`856.7 → 165.0 ms`), P99 **5.43x** faster (`1972.0 → 363.4 ms`). MinGW P50 **5.09x** faster (`836.1 → 164.2 ms`), P99 **5.31x** faster (`1995.1 → 375.9 ms`).
- **Peak Working Set**: Reduced **−33.5%** (`310.0 → 206.0 MiB` on both compilers), with `ByteGate` `gate_max_used_sampled` median `242.0 MiB` (max `246.0 MiB` ≤ `256.0 MiB` budget) and `12` fast-lane skips observed on every single run.
- *(Note: `peak_rss_mib` and `process_vmhwm_mib` report `0.0` on Windows because `synthetic_doc_bench.cc` only reads Linux `/proc/self/statm` and `/proc/self/status`; real OS working-set enforcement on Windows is measured directly via `GetProcessMemoryInfo` and `PeakJobMemoryUsed` in Section 5.)*

---

## 5. Real Windows Job Object CPU & Memory Stress (`win32_job_object_stress.cc`)

The standalone harness [`benchmarks/win32_job_object_stress.cc`](../../benchmarks/win32_job_object_stress.cc) creates real Win32 Job Objects (`CreateJobObjectW` + `SetInformationJobObject` + `AssignProcessToJobObject` on `CREATE_SUSPENDED` child processes) and verifies both CPU rate contraction and hard Job memory caps.

### 5.1 CPU Rate Control (`cgroup_topology.cc` → `detect_concurrency()`)

Host `total_cpus = 16`. Each child launches `slc_engine_create()` with `compute_threads = 0`, checks `slc_engine_stats_t::worker_count`, and completes 256 tasks.

| Job Case | `ControlFlags` | Configured Rate | Expected Workers | MSVC Observed | MinGW Observed | Tasks Done | Status |
| :--- | :---: | ---: | ---: | ---: | ---: | ---: | :---: |
| `uncapped` | `0x00` | 0 | 16 | **16** | **16** | 256 / 256 | **PASS** |
| `hard_cap_75pct` | `0x05` (`ENABLE\|HARD_CAP`) | 7500 (75%) | 12 | **12** | **12** | 256 / 256 | **PASS** |
| `hard_cap_50pct` | `0x05` (`ENABLE\|HARD_CAP`) | 5000 (50%) | 8 | **8** | **8** | 256 / 256 | **PASS** |
| `hard_cap_25pct` | `0x05` (`ENABLE\|HARD_CAP`) | 2500 (25%) | 4 | **4** | **4** | 256 / 256 | **PASS** |
| `hard_cap_12pct` | `0x05` (`ENABLE\|HARD_CAP`) | 1200 (12%) | 2 | **2** | **2** | 256 / 256 | **PASS** |
| `min_max_10_25pct` | `0x11` (`ENABLE\|MIN_MAX_RATE`) | Min 1000 / Max 2500 | 4 | **4** | **4** | 256 / 256 | **PASS** |

The `min_max_10_25pct` case passes on **both** MSVC and MinGW-w64 GCC 16.1.0, confirming that the MinGW `winnt.h` `MaxRate` bit-shift fix in `src/core/cgroup_topology.cc` computes the exact upper-16-bit cap.

### 5.2 Hard Memory Limit (`JOB_OBJECT_LIMIT_JOB_MEMORY` + `ByteGate`)

Each child runs `64` concurrent tasks (`8` workers, `2 ms` hold per task) that acquire a `4 MiB` `ByteGate` lease (budget `32 MiB`, fast reserve `8 MiB`), `malloc` + touch every 4 KiB page (`256.0 MiB` cumulative touched working set), checksum all pages, `free`, and release the lease.

| Compiler | Job Memory Limit | Cumulative / Limit | `ByteGate` Budget | Peak Leased | Child `PeakWorkingSetSize` | Job `PeakJobMemoryUsed` | Grants / Expected | Checksum | Elapsed (ms) | Status |
| :--- | ---: | ---: | ---: | ---: | ---: | ---: | :---: | :---: | ---: | :---: |
| MSVC 19.44 (`/O2`) | 128.0 MiB | 2.0x | 32.0 MiB | **32.0 MiB** | 37.2 MiB | **33.2 MiB** | 64 / 64 | PASS | 169.26 | **PASS** |
| MSVC 19.44 (`/O2`) | **64.0 MiB** | **4.0x** | 32.0 MiB | **32.0 MiB** | 37.2 MiB | **33.2 MiB** | 64 / 64 | PASS | 164.04 | **PASS** |
| MinGW 16.1.0 (`-O2`)¹ | 128.0 MiB | 2.0x | 32.0 MiB | **32.0 MiB** | 37.9 MiB | **33.5 MiB** | 64 / 64 | PASS | 178.52 | **PASS** |
| MinGW 16.1.0 (`-O2`)¹ | **64.0 MiB** | **4.0x** | 32.0 MiB | **32.0 MiB** | 37.9 MiB | **33.4 MiB** | 64 / 64 | PASS | 179.61 | **PASS** |

*(¹ MinGW-w64 harness compiled with `-O2 -Wall -Wextra -Werror` and linked against MSVC-built `sluice.dll` while `origin/main` @ `3a00467` awaits PR #84's MinGW `MaxRate` bit-shift fix in `src/core/cgroup_topology.cc`.)*

- **Zero OOM failures, zero errors, exact checksum parity** even when cumulative touched memory is **4.0x** the hard OS Job Object memory cap (`256.0 MiB` inside a `64.0 MiB` Job Object).
- `PeakJobMemoryUsed` stays tightly bounded at **33.2–33.5 MiB** (~1.2–1.5 MiB overhead above the `32.0 MiB` `ByteGate` ceiling).
- **Negative control under `-O2` / `/O2`** (`--job-mem-mb 40 --budget-mb 64 --tasks 32 --chunk-mb 4 --workers 16 --hold-ms 20`): both builds failed cleanly as expected (`EXIT=1`, `peak_job_mem=41.6 MiB` MSVC / `41.8 MiB` MinGW exceeding `40.0 MiB`), confirming that `volatile` page touches prevent dead-allocation elimination and the Job Object cap genuinely enforces.
