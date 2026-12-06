# Changelog

All notable changes to this project will be documented in this file.

The format is based on [Keep a Changelog](https://keepachangelog.com/en/1.1.0/),
and this project adheres to [Semantic Versioning](https://semver.org/spec/v2.0.0.html).

## [0.3.0] - 2026-12-06

### Added
- **`SLUICE_1.3` C99 ABI (+18 symbols, 64 total exports)**:
  - **Lock-free MPSC `CompletionQueue`**: `slc_cq_options_init`, `slc_cq_node_init`, `slc_cq_create`, `slc_cq_post`, `slc_cq_drain`, `slc_cq_close`, and `slc_cq_destroy` with coalesced `wake_fn` wakeup bridging, plus C++17/20 RAII wrappers (`CompletionQueue`, `CqOptions`, `CqNode`, `OpAttrs`).
  - **Overload fast-reject (`SLC_ERR_OVERLOADED`)**: Bounded admission limits (`max_waiters_total`, `max_waiters_slow`, `max_queued_bytes`) via `slc_gate_options_init`, `slc_gate_create_ex`, `slc_lane_options_init`, and `slc_lane_create_ex` (plus C++ `GateOptions` / `LaneOptions`).
  - **Per-operation queue deadlines (`SLC_ERR_DEADLINE_EXCEEDED`)**: `SLC_DEADLINE_MODE_LAZY` and `SLC_DEADLINE_MODE_ACTIVE` (backed by `TimerHeap`) via `slc_op_attrs_init`, `slc_gate_acquire_async_ex`, and `slc_lane_run_async_ex`.
  - **24-bucket logarithmic latency histograms & extended stats**: `slc_gate_get_latency`, `slc_lane_get_latency` (`SLC_FLAG_LATENCY_HIST`, `SLC_LATENCY_BUCKETS = 24`), and `SLUICE_1.3` tail extensions on `slc_gate_stats_t` and `slc_lane_stats_t` (`used_slow_bytes`, `queued_bytes`, `total_overloaded`, `total_deadline_expired`) with forward/backward `struct_size` ABI negotiation.
  - **Non-blocking completion notifications**: `slc_group_notify_on_drained` and `slc_committer_notify_on_done` delivering `SLC_CQ_EVENT_GROUP_DRAINED` / `SLC_CQ_EVENT_COMMITTER_DONE` onto a bound `CompletionQueue`.
- **Unified safety contracts & test coverage**:
  - Universal Non-Blocking Callback & Worker-Wait Law (`TlsCallbackScope`), uniform exclusive-ownership destroy guards across Gate/Lane/Committer/Group/CQ, and fork-poison unwind propagation across `CompletionQueue`, `OrderedCommitter`, `TaskGroup`, `TimerHeap`, `ByteGate`, and `ResourceLane`.
  - New `test_v03_c99_cq` (strict `-std=c99 -Werror`) and `test_v03_l0_features` verification suites.
  - Expanded exhaustive BFS model checker (`formal/check_op_lifecycle.py`) to **22 scenarios** (12 `ByteGate` + 10 `ResourceLane`, **3,866,969** reachable states, **51,504** terminal states, 0 violations) and **9/9** mutation self-tests.
- **Native Windows (`x64` MSVC & MinGW-w64) integration** (merged from `v0.2.2` in `68d105e`):
  - Full `cmake/sluice.def` 64-symbol parity with `cmake/exports_whitelist.txt` and `cmake/sluice.lds`, cross-platform `test_hooks.h`, MSVC C99 alignment (`_Alignas` / `__declspec(align(8))`), `tests/win32_loadlibrary_smoke.c`, and GNU `objdump` EAT bounds/header support in `tests/scripts/audit_win32_exports.py`.

### Changed
- Updated `.github/workflows/ci.yml`: switched `macos-arm64` runner from `macos-14` to `macos-15`, updated `linux-abi-compat` job title to `SLUICE_1.0 / 1.1 / 1.2 / 1.3`, and added `v*` tag push triggers.
- Updated `README.md` and `KNOWN_LIMITATIONS.md` to `v0.3.0` / `SLUICE_1.3`.

### Fixed
- **PR #5** (`bb37703`): Bound `asio::cancel_after` coroutines to serialized `asio::strand` instances in `tests/test_asio_real_l0.cc`.
- **PR #6** (`d2931c0`): Gated `test_asio_l2_contract` targets on `SLUICE_BUILD_SHARED` in `CMakeLists.txt`.
- **PR #7** (`e6a1ce6`): Replaced standalone `std::atomic_thread_fence(std::memory_order_seq_cst)` barriers on the `wake_fn_ != nullptr` Dekker path in `src/core/completion_queue.cc` with `std::memory_order_seq_cst` atomic operations for ThreadSanitizer compatibility, and tracked `slow_submitted` in `tests/test_week3_chaos.cc`.
- **PR #8** (`42625af`): Skipped `-Wl,--no-undefined` on Linux shared builds when `-fsanitize=` instrumentation is active in `CMakeLists.txt`.

## [0.2.2] - 2026-12-02

### Added
- Native Windows `x64` support for both MSVC (`sluice.dll` / `sluice.lib`) and MinGW-w64 (`libsluice.dll` / `libsluice.dll.a`) using `SRWLOCK`, `CONDITION_VARIABLE`, `QueryPerformanceCounter`, `_beginthreadex`, `thread_local`, and `GetProcessGroupAffinity` / `QueryInformationJobObject` CPU topology detection.
- Export definition `cmake/sluice.def` enforcing strict symbol export parity, `tests/scripts/audit_win32_exports.py` (`--self-test` + `dumpbin`/`objdump` auditing), and `tests/win32_loadlibrary_smoke.c`.
- Added `windows-msvc` CI job in `.github/workflows/ci.yml`.

## [0.2.1] - 2026-12-02

### Added
- Frozen `SLUICE_1.2` C99 ABI headers (`tests/abi/v1_2/sluice/sluice_c.h`) and expanded `tests/scripts/test_abi_1_0_compat.sh` to verify drop-in binary compatibility across `SLUICE_1.0`, `SLUICE_1.1`, and `SLUICE_1.2`.
- Added `macos-arm64` and `linux-asio` CI jobs to `.github/workflows/ci.yml`.

### Changed
- Updated `README.md` for `v0.2` capabilities, Darwin/Asio build instructions, and formal verification metrics.

## [0.2.0] - 2026-12-02

### Added
- **`SLUICE_1.2` C99 ABI (+3 symbols, 46 total exports)**:
  - Two-stage in-place lease shrinking (`slc_gate_shrink_lease` / `LeaseGuard::shrink`) to release excess reserved bytes without dropping concurrency ownership.
  - Zero-allocation intrusive Red-Black Tree + FIFO dual-view numeric priority queue in `ResourceLane` (`slc_lane_run_sync_prio` / `slc_lane_run_async_prio`, full `uint64_t` key range, deterministic FIFO tie-breaking, and `kMaxIntraClassSkips = 8` bounded intra-class anti-starvation).
- macOS Apple Silicon (`arm64` Darwin) runtime support (`CLOCK_UPTIME_RAW`, chunked `pthread_cond_timedwait_relative_np`, `-exported_symbols_list`), `malloc_logger` allocation interposition gate (`tests/test_v02_alloc_interpose.cc`), and Debian Bullseye ELF release-profile symbol auditing (`tests/scripts/audit_symbols.sh --release-profile bullseye`).
- Zero-dependency synthetic scheduling microbenchmark (`benchmarks/synthetic_doc_bench.cc`), frozen `SLUICE_1.0`/`SLUICE_1.1` binary compatibility harness (`tests/scripts/test_abi_1_0_compat.sh`), repository sensitive-term scanner (`tests/scripts/hygiene_scan.py`), and expanded formal checker (**15 scenarios**, **3,230,963** reachable states, **5/5** mutation self-tests).

## [0.1.0] - 2026-11-30

### Added
- Initial `v0.1.0` C99 black-box thread pool (`libsluice`), C++17/20 RAII wrappers (`include/sluice/sluice.hpp`), and Standalone Asio executor/coroutine adapter (`include/sluice/asio.hpp`).
- Core primitives (`SLUICE_1.0`, 38 exported symbols): cgroup-aware fixed-stack `PriorityPool`, `WorkerSlot` scoped borrow with ASan region poisoning, `ByteGate` fast-reserve admission control, `ResourceLane(0..K-1)` bounded critical sections with zero-hijack `slc_lane_run_sync` permit handoff, `OrderedCommitter` sequential egress buffer, `TaskGroup` (`Open -> Sealed -> Drained`) with suffix pruning and `MinOrdinalError`, `TimerHeap`, and POSIX `fork()` generation poisoning.
- `SLUICE_1.1` lock-free, allocation-free observation snapshots (+5 symbols, 43 total exports): `slc_{engine,gate,lane,committer,group}_get_stats`.
- Multi-round chaos tests (`test_week3_chaos`, `test_asio_chaos`), CMake `find_package(Sluice CONFIG REQUIRED)` consumer verification, runnable C99/C++17/C++20 examples, and initial TLA+ / Python BFS formal model checker (6 scenarios, 1,008,221 reachable states, 0 violations).
