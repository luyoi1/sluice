# Sluice v1.7.0 — Windows 11 (`x64`) Benchmark Report

> **Status**: `TEMPLATE / PENDING REAL-MACHINE RC BACKFILL`
> **Policy**: Zero fabricated numbers. All cells marked `TBD` MUST be populated from an actual Windows 11 x64 run on the v1.7.0 RC commit. Only after real-machine backfill is complete should `docs/benchmarks/v012_windows_benchmark.md` be marked superseded/retired.

---

## 1. Test Environment (Fill from Real Machine)

| Field | Value |
| :--- | :--- |
| **Commit SHA** | `TBD` (`git rev-parse HEAD`) |
| **Host Hardware** | `TBD` (CPU model, cores/threads, RAM) |
| **OS Build** | `TBD` (`winver` / `systeminfo` OS Build, e.g. Windows 11 24H2) |
| **MSVC Toolchain** | `TBD` (`cl` version, Visual Studio 2022/2026) |
| **MinGW Toolchain** *(optional cross-check)* | `TBD` (`g++ --version`, MinGW-w64) |
| **Reactor Backend** | Win32 IOCP + Winsock2 (`UDP_SEND_MSG_SIZE` / `UDP_RECV_MAX_COALESCED_SIZE`) |
| **Power Plan** | `TBD` (High Performance / Best Performance, AC power) |

---

## 2. Reproducible Build & Run Commands (PowerShell / x64 Native Tools)

```powershell
# 1. Configure Release build (MSVC + Ninja, all 6 opt-in modules + benchmarks)
cmake -S . -B build-v170-win-rel -G Ninja `
  -DCMAKE_BUILD_TYPE=Release `
  -DSLUICE_BUILD_TESTS=ON `
  -DSLUICE_BUILD_BENCHMARKS=ON `
  -DSLUICE_BUILD_MODULE_TELEMETRY=ON `
  -DSLUICE_BUILD_MODULE_MICRO=ON `
  -DSLUICE_BUILD_MODULE_NET=ON `
  -DSLUICE_BUILD_MODULE_CORO_EXT=ON `
  -DSLUICE_BUILD_MODULE_CONTROL=ON `
  -DSLUICE_BUILD_MODULE_IPC=ON

cmake --build build-v170-win-rel --parallel `
  --target v170_timer_10k_bench core_net_bench micro_vs_core_bench `
           win32_job_object_stress test_net_uds_udp test_net_framed_http

New-Item -ItemType Directory -Force -Path "$env:TEMP\v170_win_bench" | Out-Null

# 2. W1-CORE-TIMER 10K active short-timeout bench
.\build-v170-win-rel\v170_timer_10k_bench.exe --json `
  > "$env:TEMP\v170_win_bench\v170_timer_10k.json"

# 3. Core / Micro / IOCP Net & Win32 Job Object stress
.\build-v170-win-rel\micro_vs_core_bench.exe --json `
  > "$env:TEMP\v170_win_bench\micro_vs_core.json"
.\build-v170-win-rel\core_net_bench.exe --json `
  > "$env:TEMP\v170_win_bench\core_net.json"
.\build-v170-win-rel\win32_job_object_stress.exe `
  > "$env:TEMP\v170_win_bench\win32_job_object_stress.txt"

# 4. W2-WIN-UDP-GSO (B3-b) & W1-HTTP-POST live verification on Win11
.\build-v170-win-rel\test_net_uds_udp.exe
.\build-v170-win-rel\test_net_framed_http.exe
```

---

## 3. Results Summary (Pending Real-Machine RC Backfill)

### 3.1 `W1-CORE-TIMER` 10K Concurrent Short-Timeout Bench (`v170_timer_10k_bench`)

| Scenario | Throughput (ops/s) | p50 (µs) | p99 (µs) | Notes |
| :--- | :---: | :---: | :---: | :--- |
| `ascending_non_min` | `TBD` | `TBD` | `TBD` | `timer_op_mu_ → timer_heap_.mu_` guard active |
| `equal_deadline_tie` | `TBD` | `TBD` | `TBD` | tie-skip guard active |
| `short_timeout_fire` | `TBD` | `TBD` | `TBD` | `cancel_waiters_` zero-waiter fast path |

### 3.2 `W2-WIN-UDP-GSO` (`B3-b`) Win32 UDP GSO/GRO Verification

| Capability / Test | Observed Result | Notes |
| :--- | :---: | :--- |
| `SocketApi::udp_gso_gro_capabilities().has_gso` | `TBD` | `UDP_SEND_MSG_SIZE` via `InitOnceExecuteOnce` + `WSASendMsg` |
| `SocketApi::udp_gso_gro_capabilities().has_gro` | `TBD` | `UDP_RECV_MAX_COALESCED_SIZE` + `UDP_COALESCED_INFO` via `WSARecvMsg` |
| `test_net_uds_udp.exe` (GSO/GRO + fallback) | `TBD` | MSVC `/W4 /WX` clean; MinGW `#ifndef` guard verified |

### 3.3 Core / Micro / IOCP Net & Win32 Job Object Baseline

| Benchmark | Metric | Result | Raw Artifact |
| :--- | :--- | :---: | :--- |
| `micro_vs_core_bench` | Micro vs Core dispatch latency / throughput | `TBD` | `micro_vs_core.json` |
| `core_net_bench` | IOCP TCP loopback throughput | `TBD` | `core_net.json` |
| `win32_job_object_stress` | Job Object memory ceiling & backpressure | `TBD` | `win32_job_object_stress.txt` |
| `test_net_framed_http` | Bounded POST / anti-smuggling / Slowloris | `TBD` | stdout log |

---

## 4. Artifact Provenance & Retirement Note

- Raw JSON/text logs will be attached after the Windows 11 RC run.
- Once backfilled, `docs/benchmarks/v012_windows_benchmark.md` will be marked superseded by this document.
