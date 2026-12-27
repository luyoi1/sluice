# Sluice v1.7.0 — Windows 11 (`x64`) Benchmark & Verification Report

> **Status**: **COMPLETE (Real-Machine Backfilled)**
> **Commit**: `767a344` (`dev/v1.7-wave`, clean Release build with MSVC + MinGW-w64 + Python + Rust + C++20 Named Modules verified)
> **Supersedes**: [`docs/benchmarks/v012_windows_benchmark.md`](v012_windows_benchmark.md) (measured on the same physical Windows 11 x64 host)

---

## 1. Test Environment

| Field | Value |
| :--- | :--- |
| **Commit SHA** | `767a344144628405f1980c348b9bdffdc4370a1b` (`dev/v1.7-wave`) |
| **Host Hardware** | AMD Ryzen 7 9800X3D (8 physical cores / 16 logical processors), 31.1 GiB RAM |
| **OS Build** | Microsoft Windows 11 Pro Insider Preview `10.0.26340` (Build `26340`), `x64` |
| **MSVC Toolchain** | Visual Studio 18 BuildTools (`18.6.11822.322`), `cl.exe 19.51.36246` (`x64`, `Release`, `/O2 /DNDEBUG`), Windows SDK `10.0.26100.0` |
| **MinGW Toolchain** | WinLibs POSIX UCRT `gcc`/`g++ 16.1.0` (`x86_64-ucrt-posix-seh`, `Release`) |
| **Build System** | CMake `4.3.2`, Ninja `1.13.2` |
| **Reactor Backend** | Win32 IOCP + Winsock2 (`UDP_SEND_MSG_SIZE` / `UDP_RECV_MAX_COALESCED_SIZE`) |
| **Power Plan** | Balanced (`381b4222-f694-41f0-9685-ff5bb260df2e`), AC power |

---

## 2. Reproducible Build & Run Commands (PowerShell / x64 Native Tools)

```powershell
# 1. Configure & build Release (MSVC + Ninja, all 6 opt-in modules + tests + benchmarks)
$vs = 'C:\Program Files (x86)\Microsoft Visual Studio\18\BuildTools\VC\Auxiliary\Build\vcvars64.bat'
cmd /c "`"$vs`" >nul 2>&1 && cmake -S . -B build-v170-win-rel -G Ninja -DCMAKE_C_COMPILER=cl -DCMAKE_CXX_COMPILER=cl -DCMAKE_BUILD_TYPE=Release -DSLUICE_BUILD_SHARED=ON -DSLUICE_BUILD_TESTS=ON -DSLUICE_BUILD_BENCHMARKS=ON -DSLUICE_BUILD_MODULE_TELEMETRY=ON -DSLUICE_BUILD_MODULE_MICRO=ON -DSLUICE_BUILD_MODULE_NET=ON -DSLUICE_BUILD_MODULE_CORO_EXT=ON -DSLUICE_BUILD_MODULE_CONTROL=ON -DSLUICE_BUILD_MODULE_IPC=ON && cmake --build build-v170-win-rel --parallel 16"

# Full CTest sweep inside vcvars64 (required for negative compile-fail tests)
cmd /c "`"$vs`" >nul 2>&1 && ctest --test-dir build-v170-win-rel --parallel 8 --timeout 180 --output-on-failure"

# Build standalone Win32 Job Object stress harness
cmd /c "`"$vs`" >nul 2>&1 && cl /nologo /std:c++17 /O2 /W4 /WX /utf-8 /EHsc /Iinclude benchmarks\win32_job_object_stress.cc build-v170-win-rel\sluice.lib psapi.lib /Fe:build-v170-win-rel\win32_job_object_stress.exe"

New-Item -ItemType Directory -Force -Path "$env:TEMP\v170_win_bench" | Out-Null
$env:PATH = "$(Resolve-Path build-v170-win-rel);$(Resolve-Path build-v170-win-rel\modules\micro);$(Resolve-Path build-v170-win-rel\modules\net);$(Resolve-Path build-v170-win-rel\modules\ipc);$env:PATH"

# 2. W1-CORE-TIMER 10K active short-timeout bench
.\build-v170-win-rel\v170_timer_10k_bench.exe --json > "$env:TEMP\v170_win_bench\v170_timer_10k.json"

# 3. Core / Micro / IOCP Net & Win32 Job Object stress
.\build-v170-win-rel\core_net_bench.exe --out-json "$env:TEMP\v170_win_bench\core_net.json"
.\build-v170-win-rel\micro_vs_core_bench.exe --suite all --runs 5 --warmup 1 --out-json "$env:TEMP\v170_win_bench\micro_vs_core.json"
.\build-v170-win-rel\win32_job_object_stress.exe --out-json "$env:TEMP\v170_win_bench\job_stress.json"

# 4. W2-WIN-UDP-GSO (B3-b) & W1-HTTP-POST live verification on Win11
.\build-v170-win-rel\test_net_uds_udp.exe
.\build-v170-win-rel\test_net_framed_http.exe

# 5. W1-EXEC-SPLIT single-TU compile-time comparison (MinGW-w64 GCC 16.1.0, repeats=5)
python benchmarks/scripts/run_v170_benchmarks.py --build-dir build-v170-mingw-rel --out-dir "$env:TEMP\v170_win_bench" --cxx g++ --compile-only
```

---

## 3. Results Summary (Measured on Windows 11 Build `26340`, Ryzen 7 9800X3D)

### 3.1 `W1-CORE-TIMER` 10K Concurrent Short-Timeout Bench (`v170_timer_10k_bench --json`)

`ops_per_round = 10000`, `threads = 4`, `rounds = 5`, MSVC `19.51` Release:

| Scenario | Arm Throughput | Cancel Throughput | Combined Throughput | Arm P50 (µs) | Arm P99 (µs) | Cancel P50 (µs) | Cancel P99 (µs) | Avg Drain (ms) |
| :--- | :---: | :---: | :---: | :---: | :---: | :---: | :---: | :---: |
| `ascending_non_min` | `7.053 Mops/s` | `9.941 Mops/s` | **`8.251 Mops/s`** | `0.10` | `5.20` | `0.10` | `3.00` | `0.00` |
| `equal_deadline_tie` | `7.246 Mops/s` | `9.868 Mops/s` | **`8.356 Mops/s`** | `0.10` | `5.30` | `0.10` | `3.00` | `0.00` |
| `short_timeout_fire` | `4.716 Mops/s` | `0.000 Mops/s` | **`4.716 Mops/s`** | `0.10` | `8.60` | `0.00` | `0.00` | `28.98` |

### 3.2 `W2-WIN-UDP-GSO` (`B3-b`) & `W1-HTTP-POST` Live Verification

| Capability / Test | Observed Result | Notes |
| :--- | :---: | :--- |
| `SocketApi::udp_gso_gro_capabilities().has_gso` | **`true` (`1`)** | `UDP_SEND_MSG_SIZE` via `InitOnceExecuteOnce` + `WSASendMsg` (`max_gso_segments = 512`) |
| `SocketApi::udp_gso_gro_capabilities().has_gro` | **`true` (`1`)** | `UDP_RECV_MAX_COALESCED_SIZE` + `UDP_COALESCED_INFO` via `WSARecvMsg` |
| `test_net_uds_udp.exe` (GSO/GRO + fallback) | **PASS** | Verified on both MSVC `19.51` and MinGW-w64 GCC `16.1.0` (`#ifndef` guards clean) |
| `test_net_framed_http.exe` (Bounded `POST` / anti-smuggling / Slowloris / graceful drain) | **PASS** | All 8 suites passed on both MSVC `19.51` and MinGW-w64 GCC `16.1.0` |

### 3.3 `W1-EXEC-SPLIT` Single-TU Compile-Time Reduction (MinGW-w64 GCC `16.1.0`)

Measured via `benchmarks/scripts/run_v170_benchmarks.py --cxx g++ --compile-only` (`CCACHE_DISABLE=1`, `-O2 -std=c++20 -fno-exceptions -fno-rtti -Wall -Wextra -Werror`, median of 5 runs):

| Minimal TU | Median (ms) | Preprocessed Lines | Reduction vs `execution.hpp` | Raw 5 Runs (ms) |
| :--- | :---: | :---: | :---: | :--- |
| `<sluice/execution.hpp>` (umbrella) | `615.54` | `78,710` | baseline (`0.0%`) | `[634.69, 607.01, 598.37, 628.53, 615.54]` |
| `<sluice/execution/core.hpp>` | **`397.19`** | `61,881` | **`-35.47%`** | `[402.31, 393.65, 397.19, 394.74, 439.11]` |
| `<sluice/execution_coro.hpp>` | **`454.16`** | `66,930` | **`-26.22%`** | `[453.39, 459.27, 452.40, 473.26, 454.16]` |
| `<sluice/micro/execution_scheduler.hpp>` | **`443.41`** | `65,484` | **`-27.96%`** | `[497.41, 439.93, 449.78, 443.41, 439.55]` |

### 3.4 Core / Micro / IOCP Net & Win32 Job Object Baseline

| Benchmark | Key Metric | Measured Result (MSVC `19.51` Release) | Raw Artifact |
| :--- | :--- | :--- | :--- |
| `core_net_bench` (`runs=1+9`) | `ByteGate` T1 (4096B) / T1 (256B) | **`27.222 Mops/s`** / **`26.805 Mops/s`** (`P50 = 0 ns`, `P99 = 100 ns`) | `core_net.json` |
| `core_net_bench` (`Bench-1C`) | `TimerHeap` 10K cancel (`M=10000`) | P50 **`0.50 µs`**, P99 **`1.90 µs`** (`topHalfP99 = 1.90 µs`, IQR `5.26%`) | `core_net.json` |
| `core_net_bench` (`Bench-1E`) | `SLUICE_1.9` `post_batch_b64` / `complete_batch_b64` | **`16.224 Mops/s`** (`2.88×` vs `post_node`) / **`64.740 Mops/s`** (`subP99 = 3.1 ns`) | `core_net.json` |
| `micro_vs_core_bench` (`runs=1+5`) | `sharded_byte_cache` (T=1 / T=4 / T=8) | **`15.015`** / **`47.253`** / **`83.420 Mops/s`** (`Sub P50/P99 = 0 / 100 ns`) | `micro_vs_core.json` |
| `micro_vs_core_bench` (`burst`) | `micro_post_batch` (T=4, B=4096) | **`35.250 Mops/s`** (**`14.36×`** vs `core_post_node`, `Sub P50/P99 = 2 / 2 ns`) | `micro_vs_core.json` |
| `win32_job_object_stress` | CPU caps (75%/50%/25%/12%/min-max) + Memory cap (128 MiB Job / 32 MiB Gate, 256 MiB touched) | **7/7 PASS** (`peak_leased = 32.0 MiB`, `peak_job_mem = 33.25 MiB`, `child_peak_ws = 36.68 MiB`, `fast_skips = 0`) | `job_stress.json` |

---

## 4. Full Windows Validation Matrix (`v1.7.0`)

| Suite | Configuration | Result |
| :--- | :--- | :--- |
| **MSVC Core + 6 Modules** | MSVC `19.51` Release Shared (`IOCP`), 442 targets | **442/442 built, 218/218 CTest PASS** (`6.43 s`) |
| **MSVC C++20 Named Modules** | MSVC `19.51`, `SLUICE_BUILD_CXX_MODULES=ON` (all 8 modules) | **3/3 PASS** (`test_exp_cxx20_module`, `test_exp_cxx20_module_mixed`, `test_v150_cxx20_all_modules`) |
| **MinGW-w64 Core + 6 Modules** | GCC `16.1.0` UCRT Release Shared (`IOCP`), 426 targets | **426/426 built, 213/213 PASS** (`test_week3_chaos` had 1 parallel-load timing flake, passed 5/5 standalone) |
| **Python 3.14 & 3.13.18t** | MSVC `19.51`, all 4 `.pyd` exts (`_sluice_ext`, `_ipc_ext`, `_control_ext`, `_telemetry_ext`) | **95/95 unittest PASS** (`-W error`, 3 POSIX/optional-`trio` skips) on both `3.14.5` and free-threaded `3.13.18t` (`gil_enabled=False`) |
| **Rust Workspace** | `stable-x86_64-pc-windows-msvc` (`sluice`, `sluice-ipc`, `sluice-tower`, `sluice-sys`) | **All tests PASS** (default, `--all-features`, `--no-default-features` 0-`tokio`), `cargo clippy --workspace --all-targets --all-features --locked -- -D warnings` **0 warnings** |

---

## 5. Artifact Provenance & Retirement Note

- Raw JSON/text logs (`v170_timer_10k.json`, `core_net.json`, `micro_vs_core.json`, `job_stress.json`, `compile_bench.json`) were captured on the real Windows 11 x64 host listed in §1 on commit `767a344`.
- [`docs/benchmarks/v012_windows_benchmark.md`](v012_windows_benchmark.md) is now superseded by this report and retained as a historical `v0.12.0` baseline.
