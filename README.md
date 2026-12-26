# Sluice

> **`v1.4.0`** (`SOVERSION 1`, strict 0-Core-ABI `SLUICE_1.0..1.10` 102-symbol C99 ABI + isolated `libsluice_ipc 1.1` 39-symbol C99 facade) · Zero third-party runtime dependencies · Linux (`x86_64`/`aarch64`), macOS (`arm64`), Windows (`x64`/`x86` MSVC & MinGW-w64)

**Sluice** is a zero-dependency, deterministic concurrency and admission-control runtime providing **dual first-class entries**: a pure C99 ABI (`Sluice::c` / `<sluice/sluice_c.h>`, 102 versioned `SLUICE_1.0`..`1.10` exports) and a modular header-only C++17/20/23 API (`Sluice::cxx` / `<sluice/cxx.hpp>`, `Sluice::cxx_coro` / `<sluice/cxx/coro.hpp>` + 8 split `cxx/coro/*.hpp` headers, and `Sluice::execution` / `<sluice/execution.hpp>` + `<sluice/execution_coro.hpp>`, 26 exception-free/RTTI-free core headers + 2 independent opt-in exception headers `<sluice/cxx/exceptions.hpp>` and `<sluice/cxx/coro_exceptions.hpp>`, plus optional `-DSLUICE_BUILD_CXX_MODULES=ON` C++20 Named Modules), alongside an optional Standalone Asio adapter (`Sluice::asio` / `<sluice/asio.hpp>` + 5 split `asio/*.hpp` headers, `SLUICE_1.0`–`1.10` with zero `1.0` symbol creep), six opt-in system modules (`telemetry`, `micro`, `net`, `coro_ext`, `control`, `ipc`), opt-in Python & Rust bindings (`bindings/python/`, `bindings/rust/` incl. `sluice-tower`), and the 100%-compatible legacy wrapper (`Sluice::sluice` / `<sluice/sluice.hpp>`).

> **3-Minute Orientation Guides:** [Component Selection Decision Tree](docs/guides/component_selection.md) · [Troubleshooting & Tuning Handbook](docs/guides/troubleshooting.md) · [Architecture & ABI Stability Guide](docs/architecture_and_abi_stability.md)

## Key Capabilities

- **Cgroup-aware fixed-stack worker pool & cross-platform runtime**: Auto-detects concurrency on Linux via `min(sched_getaffinity, cgroup cpu.max ancestor chain)` (supporting `>1024` CPUs via dynamic `CPU_ALLOC`), on macOS via `sysconf` + QoS hints, and on Windows via `GetProcessGroupAffinity` / `GetProcessAffinityMask` / `GetActiveProcessorCount` + Job Object CPU rate control (`QueryInformationJobObject`), running workers with configurable large stacks (default 8 MiB, page-aligned) and POSIX fork generation protection. Supports Linux (`x86_64` / `aarch64`), macOS Apple Silicon (`arm64` Darwin via `CLOCK_UPTIME_RAW` + chunked `pthread_cond_timedwait_relative_np` waits and `@rpath/libsluice.1.dylib`), and native Windows (`x64` MSVC & MinGW-w64 via `SRWLOCK` + `CONDITION_VARIABLE`, `CREATE_WAITABLE_TIMER_HIGH_RESOLUTION`, `QueryPerformanceCounter`, `_beginthreadex`, `thread_local`, and MSVC `sluice.dll` / MinGW `libsluice.dll` with exact 102-symbol `cmake/sluice.def`), plus **`SLUICE_1.5` `slc_thread_context_flags`** (`SLC_THREAD_CTX_IN_WORKER` / `IN_CALLBACK` / `IN_TIMER`).
- **Intrusive priority, fast/slow scheduling & zero-alloc/batched task submission**: `P0_Egress > P1_Compute > P2_Ingress` with Fast/Slow weighted deficit scheduling and epoch aging, **`SLUICE_1.4` intrusive `slc_task_node_t`** (`slc_task_node_init`, `slc_engine_post_node`, `slc_group_submit_node` / C++ `TaskNode`), and **`SLUICE_1.9` `slc_engine_post_batch`** (`slc_engine_batch_item_t`, single-lock amortized wakeup & zero-alloc all-intrusive batches).
- **ByteGate admission control, two-stage lease shrinking, non-blocking probe, online resizing & batched release**: Unified Fast/Slow memory-budget gating with dedicated `fast_reserve_bytes`, slow-saturation fast-reserve isolation, symmetric anti-starvation skip limits, generational one-shot lease tokens, **`SLUICE_1.2` two-stage in-place lease shrinking (`slc_gate_shrink_lease` / `LeaseGuard::shrink`)**, **`SLUICE_1.4` non-blocking `slc_gate_try_acquire`** (`SLC_ERR_BUSY` on contention/insufficient budget, zero allocation) + configurable `prealloc_lease_slots`, **`SLUICE_1.5` online `slc_gate_set_budget` / `slc_gate_try_resize_lease` / `ByteGate::set_budget`**, **`SLUICE_1.9` `max_cancel_groups`** preallocation, and **`SLUICE_1.10` single-lock `slc_gate_release_batch`** (**4.68×** throughput & **14.0×** lower P99 at 4T).
- **ResourceLane(0..K-1) bounded concurrency, priority queue, Token Mode, online resizing & batched permit release**: Enforces bounded leaf-only critical sections with reserved fast permits (`fast_reserve_k`), zero-hijack `slc_lane_run_sync` permit handoff, lock-step cancellation, **`SLUICE_1.2` zero-allocation intrusive Red-Black Tree + FIFO dual-view numeric priority queue** (`slc_lane_run_sync_prio` / `slc_lane_run_async_prio`, full `uint64_t priority_key`, deterministic FIFO tie-breaking, and `kMaxIntraClassSkips=8` bounded intra-class anti-starvation), **`SLUICE_1.4` dedicated Token Mode** (`SLC_LANE_FLAG_PERMIT_TOKEN`, `slc_lane_try_acquire_permit` / `slc_lane_acquire_permit_async` / `slc_lane_release_permit`, `SLC_CQ_EVENT_LANE_PERMIT` + `slc_cq_event_extract_permit`), **`SLUICE_1.5` online `slc_lane_set_limit` / `ResourceLane::set_limit`**, **`SLUICE_1.9` `max_cancel_groups`** preallocation, and **`SLUICE_1.10` single-lock `slc_lane_release_permit_batch`**.
- **OrderedCommitter (bounded + `SLUICE_1.5` streaming/`MANUAL_PULL` + `SLUICE_1.8`/`1.9` window watch & batch) & TaskGroup**: Bounded-window `P0_Egress` sequential commit buffer (`SLC_ERR_WOULD_DEADLOCK` self-reentry guard), **`SLUICE_1.5` 64-bit streaming & `MANUAL_PULL` `OrderedCommitter`**, **`SLUICE_1.8` single-slot window watch** (`slc_committer_watch_window` / `slc_committer_disarm_window_watch`), **`SLUICE_1.9` multi-slot generational-token window watch** (`slc_committer_watch_window_ex` / `slc_committer_cancel_window_watch` + `SLC_COMMITTER_WATCH_NEXT_ADVANCE` + `max_window_watches`) and **`slc_committer_complete_batch`**, plus `Open -> Sealed -> Drained` structured task groups with lock-free entry & Open-state `finish_task`, suffix pruning cancellation, `MinOrdinalError` tracking, and zero-alloc `GroupCancelSnapshotTable` intrusive overflow chaining.
- **Lock-free `SLUICE_1.1`/`1.3`/`1.6`/`1.7`/`1.9`/`1.10` snapshots, histograms, `O(log Q)` deadlines, nanosecond `Timer`, MPSC `CompletionQueue` & Seqlock `TraceRing`**: Allocation-free, lock-free `slc_*_get_stats` / `.stats()` inspection across Engine, ByteGate, ResourceLane, OrderedCommitter, TaskGroup, and **`SLUICE_1.7` `CompletionQueue` (`slc_cq_get_stats`)**; **`SLUICE_1.3`** lock-free Vyukov MPSC `CompletionQueue` (`slc_cq_*` with coalesced `wake_fn`) + **`SLUICE_1.9` exact non-terminal quiesce (`slc_cq_close_and_quiesce`)**, overload fast-reject (`SLC_ERR_OVERLOADED`), `LAZY`/`ACTIVE` queue deadlines (`SLC_ERR_DEADLINE_EXCEEDED`), 24-bucket logarithmic latency histograms (`slc_gate_get_latency` / `slc_lane_get_latency` / opt-in **`SLUICE_1.7` `slc_engine_get_latency`**); **`SLUICE_1.6`/`1.10`** fixed-capacity lock-free Vyukov MPSC `TraceRing` (default drop-newest + opt-in **`SLC_FLAG_TRACE_OVERWRITE_OLDEST`** Seqlock flight-recorder); plus **`SLUICE_1.7` public `Timer` (`slc_timer_*`, `slc_monotonic_now_ns`, `SLC_CQ_EVENT_TIMER`)**.
- **Zero-allocation, formal verification & binary hygiene discipline**: Strict 102-symbol export whitelist (`SLUICE_1.0`..`SLUICE_1.10`, `MACHO_CURRENT_VERSION 1.10.0`, `SOVERSION 1`), frozen `v1.0.0` GA `libabigail` (`abidiff`) structural ABI gate in CI, **20** exhaustive BFS model checkers (**9** core + **11** module, each with `--self-test`), **11** dual-mode libFuzzer / ClusterFuzzLite targets (`tests/fuzz/`, `modules/{telemetry,net,ipc}/fuzz/`), deterministic `malloc` OOM fault injection across all **28/28** `src/` `std::nothrow` sites (`test_v013_oom_fault_injection`), `test_abi_layout_golden.c` (24 C99 struct layouts), packed `240 B` `OpState` (`<= 256 B`), cache-line-partitioned hot core structures (`64 B` / Apple Silicon `128 B`), power-of-two `OrderedCommitter` ring masking, sharded `ResourceLane`/`Engine` histograms, `EngineCore` wakeup gating / single-lock fast paths / Phase 2 Quiesce barrier, tuned `.clang-tidy` & portable out-of-tree `tools/run_coverage.sh`, Debian Bullseye release profile verification (`--release-profile bullseye`), macOS `arm64` Mach-O export/`@rpath` audit, and cross-DSO zero-allocation verification.
- **Four-layer public headers**:
  - `sluice/sluice_c.h`: Pure C99 ABI (`-std=c99 -Werror` clean, zero STL/Asio, versioned `SLUICE_1.0`..`1.10` exports — 102 symbols total).
  - `sluice/cxx.hpp` + `sluice/cxx/*.hpp` + `sluice/cxx/coro/*.hpp` + `sluice/execution.hpp` + `sluice/execution_coro.hpp`: First-class header-only C++17/20/23 API comprising **26 core `-fno-exceptions -fno-rtti` headers** (including 8 focused `cxx/coro/*.hpp` subheaders cutting single-TU compile time by `-35.2%`, C++23 `<sluice/cxx/std_compat.hpp>` interop, `SLUICE_EXEC_STD_INTEROP` for NVIDIA `stdexec` + `<sluice/execution_coro.hpp>`, and opt-in C++20 Named Modules `-DSLUICE_BUILD_CXX_MODULES=ON`) plus **2 independent opt-in exception headers** (`<sluice/cxx/exceptions.hpp>` and `<sluice/cxx/coro_exceptions.hpp>`).
  - `tools/sluice_trace_analyze.py`: Zero-dependency `TraceRing` analyzer and interactive HTML reporter (paired with `examples/pipeline_backpressure_trace_demo.cc`).
  - `docs/guides/component_selection.md`, `docs/guides/troubleshooting.md`, `docs/architecture_and_abi_stability.md` & `docs/research/v1_0_and_beyond_roadmap.md`: 3-minute component selection & troubleshooting guides, 4-layer architecture/ABI stability guide, and non-normative post-v1.0 roadmap pre-research.
  - `sluice/asio.hpp` (+ 5 split `asio/*.hpp` subheaders): Optional standalone header-only Asio adapter (`find_package(Sluice CONFIG REQUIRED COMPONENTS Asio)`) supporting `SLUICE_1.0`–`1.10` (`asio/executor.hpp` cuts single-TU compile time by `-32.5%`, exact `slc_cq_close_and_quiesce` on `native_cq()`-exposed bridges, Token Mode, `basic_cq_asio_bridge`, `SLUICE_1.5` parity wrappers, `basic_manual_pull_committer`, and `SLUICE_1.6/1.7` `cq_stats`/`engine_latency`/trace wrappers with zero hidden background threads, end-to-end zero-allocation hot paths, and strict zero `SLUICE_1.0` symbol creep).
  - `sluice/sluice.hpp`: Legacy v0.1–v0.8 C++17/20 compatibility wrapper (100% preserved, zero breaking changes).

## Quick Start: Dual First-Class Entries (C99 & C++17/20/23)

| Entry | Header | CMake Target | `pkg-config` | Mode / Notes |
| :--- | :--- | :--- | :--- | :--- |
| **Pure C99** | `<sluice/sluice_c.h>` | `Sluice::c` | `pkg-config --cflags --libs sluice` | `-std=c99 -Werror` clean, 102 versioned C symbols (`SLUICE_1.0`..`1.10`) |
| **First-Class C++17/20/23** | `<sluice/cxx.hpp>` (+ optional `<sluice/cxx/exceptions.hpp>`) | `Sluice::cxx` | `pkg-config --cflags --libs sluice` | 26 core no-exception/no-RTTI headers (incl. split `cxx/coro/*.hpp`, `timer.hpp`, `std_compat.hpp`, `Sluice::execution`); opt-in exceptions & C++20 Named Modules |
| **Native C++20 Coroutines** | `<sluice/cxx/coro.hpp>` (+ focused `<sluice/cxx/coro/*.hpp>` & optional `coro_exceptions.hpp`) | `Sluice::cxx_coro` | `pkg-config --cflags --libs sluice` | Zero-alloc inline `slc_op_storage_t` awaiters, `CoroFrameArena`, `CoroScope`, `when_all`, `CancelScope`, `sleep_for`/`with_timeout`, `CommitterReadyWaitState` |
| **P2300 Sender/Receiver** | `<sluice/execution.hpp>` + `<sluice/execution_coro.hpp>` | `Sluice::execution` | `pkg-config --cflags --libs sluice` | Zero-alloc P2300 Phase B (`just*`, `bulk`, `with_timeout`, `when_any`) + `SLUICE_EXEC_STD_INTEROP` (`stdexec`), coroutine bridge, P3149 `counting_scope` |
| **Opt-in Telemetry (`v0.10.0+`)** | `<sluice/telemetry.hpp>` | `Sluice::telemetry` | `pkg-config --cflags --libs sluice-telemetry` | `-DSLUICE_BUILD_MODULE_TELEMETRY=ON` (default `OFF`): zero-alloc `LiveTraceAnalyzer<1024>` (`31.65M ev/s`, `AlertHook`), `FixedSpanWireWriter`, Prometheus, OTLP `ExponentialHistogram`, `HdrHistogram`, Perfetto `.pftrace`, opt-in zero-writable-global module USDT (`module_usdt.hpp`) + `tools/ebpf/*.bt` |
| **Opt-in Micro Pool (`v0.11.0+`)** | `<sluice/micro.hpp>` | `Sluice::micro` | `pkg-config --cflags --libs sluice-micro` | `-DSLUICE_BUILD_MODULE_MICRO=ON` (default `OFF`): 128 B Chase-Lev `MicroPool` (NUMA-local-first work stealing, `pin_cpu_ids`, P2300 `MicroScheduler`, `MicroLatencyHist` telemetry snapshot, 0-global-RMW `post_local`, `try_post_batch`/`post_batch_nodes`), `ShardedByteCache` (`slc_gate_release_batch` + `MicroLease::shrink()`), `BoundedSpscQueue<T>` |
| **Opt-in Async Net (`v0.11.0+`)** | `<sluice/net.hpp>` | `Sluice::net` | `pkg-config --cflags --libs sluice-net` | `-DSLUICE_BUILD_MODULE_NET=ON` (default `OFF`): Linux persistent `EPOLLET \| EPOLLRDHUP` (`-100%` steady `epoll_ctl`) & modern `io_uring` (`IORING_OP_FUTEX_WAIT` 64-Ring wakeup, `FIXED_BUF + SEND_ZC`, `SINGLE_ISSUER`/`DEFER_TASKRUN`/`REGISTER_RING_FDS`/`MSG_RING`/`FIXED_FILES`/65,535 multishot/`writev`/`UdsStream` `SCM_RIGHTS`), zero-crypto `AsyncByteStream`/`BioTransportAdapter` (TLS Memory-BIO seam), UDP `recvmmsg`/`sendmmsg` & `connect()`, macOS `kqueue`, Windows `IOCP` (pre-posted `AcceptEx`) / `WSAPoll` |
| **Opt-in Coro Ext (`v0.11.0+`)** | `<sluice/coro_ext.hpp>` | `Sluice::coro_ext` | `pkg-config --cflags --libs sluice-coro-ext` | `-DSLUICE_BUILD_MODULE_CORO_EXT=ON` (default `OFF`): zero-alloc `AsyncChannel`, `AsyncScope` / `AsyncErrScope` / `BoundedAsyncScope<MaxInflight>`, lossless 1-to-N `BroadcastChannel<T, Cap>`, `Oneshot<T>`, `AsyncGenerator`, `select` + `SelectBranchTraits`, `buffered_ordered`, `hedged`, `with_timeout`/`when_any`, `stream_ops`, `Watch<T>` |
| **Opt-in Control (`v0.12.0+`)** | `<sluice/control.hpp>` | `Sluice::control` | `pkg-config --cflags --libs sluice-control` | `-DSLUICE_BUILD_MODULE_CONTROL=ON` (default `OFF`): zero-alloc `PidPolicy`, `CommitterIngressController` (HOL self-healing), `PriorityLoadShedder`, `TenantConcurrencyQuota`, `GcraRateLimiter`, `CodelShedder`, `WeightedFairQuota`, `CircuitBreaker` (slow-call threshold + HalfOpen warmup ramp), `RetryBudget` |
| **Opt-in Shared-Mem IPC (`v1.1.0+`)** | `<sluice/ipc.hpp>` / `<sluice/ipc/ipc_c.h>` | `Sluice::ipc` | `pkg-config --cflags --libs sluice-ipc` | `-DSLUICE_BUILD_MODULE_IPC=ON` (default `OFF`): zero-dep cross-process `ShmRing`, **`ShmSlabPool` (24 B `ShmBufDesc`) + `ShmCreditLedger` + `SIGKILL` orphan reclaim**, **`ShmShardedChannel<N>`**, **`ShmRingNetBridge` (`IORING_OP_FUTEX_WAIT`)**, **`NativeWakeEvent`**, isolated **39-symbol `libsluice_ipc 1.1`** C99 facade (`SLC_IPC_ABI_VERSION_1_1`), 48 B `ShmHandshake`, `PeerLivenessProbe`, `AntiHolCommitterPump` |
| **Opt-in Python Binding (`v0.12.0+`)** | `bindings/python/sluice` | `_sluice_ext` (+ `_control_ext`, `_telemetry_ext`, `_ipc_ext`) | — | `-DSLUICE_BUILD_PYTHON=ON` (default `OFF`, also standalone): pure C11 CPython C-API + `ShmSlabPool` / Arrow / DLPack zero-copy `sluice.ipc` + PEP 734 subinterpreter `ShmRing` + `anyio` adapter + Python 3.15 `abi3t` conditional guard + Win32 63-CQ shared relay + PEP 561 stubs (3.10–3.14 & 3.13t/3.14t-safe) |
| **Opt-in Rust Binding (`v0.13.0+`)** | `bindings/rust/` (`sluice-sys`, `sluice`, `sluice-ipc`, `sluice-tower`) | Cargo workspace | `pkg-config` / `vendored` | Zero-dep C99 FFI (`sluice-sys` 102 symbols) + safe RAII `Pin<OpFuture>` / `OwnedLease` / `OrderedCommitterRaw`, runtime-agnostic **`CqReactor`** trait (`tokio` default + `async-io`/`compio` bridge), `--features vendored`, pure-Rust `sluice-ipc` (`ShmRing` + `ShmSlabPool` + `ShmShardedChannel`), & `sluice-tower` middleware |
| **Standalone Asio** | `<sluice/asio.hpp>` | `Sluice::asio` | — | Enabled via `find_package(Sluice CONFIG REQUIRED COMPONENTS Asio)`; `SLUICE_1.0`–`1.10` free-function wrappers, zero `1.0` creep, zero hidden threads |
| **Legacy C++ Wrapper** | `<sluice/sluice.hpp>` | `Sluice::sluice` | `pkg-config --cflags --libs sluice` | v0.1–v0.8 backward compatibility |

**Entry A — Pure C99 (`<sluice/sluice_c.h>` + `Sluice::c`)**:
```c
#include <sluice/sluice_c.h>
int main(void) {
    slc_engine_options_t opts;
    slc_engine_options_init(&opts, sizeof(opts));
    opts.compute_threads = 2;
    slc_engine_t eng = NULL;
    if (slc_engine_create(&opts, &eng) != SLC_OK) return 1;
    slc_gate_t gate = NULL;
    if (slc_gate_create(eng, 4096, 1024, true, &gate) == SLC_OK) slc_gate_destroy(gate);
    return slc_engine_destroy(eng, 5000) == SLC_OK ? 0 : 1;
}
```

**Entry B — First-Class C++17/20 (`<sluice/cxx.hpp>` + `Sluice::cxx`)**:
```cpp
#include <sluice/cxx.hpp>
struct Ws { uint64_t tag = 1u; };
struct Permit { uint32_t id = 0u; explicit Permit(uint32_t p) noexcept : id(p) {} };
int main() {
    using namespace sluice::cxx;
    auto ws_ops = SlotWorkspaceOps::for_type<Ws>(0x1001u);
    auto lane_ops = LaneOps::for_permit_with_id<Permit>();
    EngineConfig ecfg{}; ecfg.compute_threads = 2u;
    auto eng = Engine::create(ecfg, ws_ops);
    if (!eng) return 1;
    GateConfig gcfg{}; gcfg.total_bytes = 4096; gcfg.fast_reserve_bytes = 1024;
    auto gate = ByteGate::create_ex(*eng, gcfg);
    LaneConfig lcfg{}; lcfg.capacity_k = 2u; lcfg.fast_reserve_k = 1u;
    auto lane = TypedResourceLane<Permit>::create_ex(*eng, lcfg, lane_ops);
    if (!gate || !lane) return 1;
    (void)lane->run_sync(LaneClass::fast, [](uint32_t, Permit&) noexcept { return Status::ok(); });
    return (lane->close() && gate->close() && eng->close()) ? 0 : 1;
}
```
- **Zero-allocation & boxed-API policy**:
  - **C++ wrapper layer (`Sluice::cxx`)**: Pinned inline primitives (`InPlaceTask`, `InPlaceTaskStorage`, `TaskNode` / `slc_task_node_t`, `ValueSlot` + `ValueOrderedCommitter::submit_in_place`, `OpStorage`/`CheckedOpStorage`, `CqNode`/`CheckedCqNode`, and `TypedOrderedCommitter<T, NoopDeleter<T>>` with caller-owned objects) perform **0 heap allocations** in the C++ wrapper layer itself.
  - **Forbid-boxed-API macro**: Compile with `-fno-exceptions -fno-rtti -DSLUICE_CXX_FORBID_HEAP_ALLOC=1` to delete all heap-boxing wrapper overloads (`Engine::post_boxed`, `TaskGroup::submit_boxed`, `ValueOrderedCommitter::submit_boxed`).
  - **L0 prewarm & snapshot capacity boundary**: Cross-DSO zero `malloc`/`free` guarantees on the verified hot paths (`test_cxx_phase2_runtime`, `test_v04_wave1_cxx_runtime`, `test_v07_opt2_cancel_table`, `test_v110_cxx_sluice_1_9`) hold with zero internal `TaskNode` heap allocations when using intrusive `slc_task_node_t` (`slc_engine_post_node` / `slc_engine_post_batch` / `slc_group_submit_node` / C++ `TaskNode`), and for `slc_engine_post` while L0 prewarmed capacities have headroom (`16 * worker_count` prewarmed `TaskNode`s capped at `1024`, and `prealloc_lease_slots` initially preallocated `ByteGate` lease slots — default `64`, configurable up to `1u << 20` via `slc_gate_options_t` / `GateConfig` — reserved across **active + queued** requests). `ByteGate` grows lease slots via `new (std::nothrow)` inside the DSO only when `active_leases + queued_ops + 1` exceeds its **current** slot capacity (doubling as needed; requests within the expanded capacity do not reallocate), and `OrderedCommitter` schedules P0 drain tasks via its embedded `drain_task_node_` (zero heap allocation on drain scheduling). Additionally (`v0.7.0` Opt-2 + `SLUICE_1.9` `max_cancel_groups`), `ByteGateCore::create_ex` and `ResourceLaneCore::create_ex` pre-allocate `GroupCancelSnapshotTable` at creation time for `max_cancel_groups` (or default `min(max_waiters_total, 4096)`, min `32`); `ByteGate` and Token-Mode `ResourceLane` never reallocate the snapshot table on the hot path and fall back to a zero-allocation intrusive single-linked overflow chain on `OpState` (`OpState::GateFields` / `OpState::LaneFields::mode.token`) when concurrent distinct groups exceed the pre-allocated table capacity (while legacy callback-mode `ResourceLane` retains `> cap / 2` safe fallback growth).
- **Optional exception style**: `#include <sluice/cxx/exceptions.hpp>` at the application boundary to unwrap `Expected<T, Error>` / `Status` with `or_throw(...)` (`SluiceError` / `std::error_code`).

> **Legacy `<sluice/sluice.hpp>` compatibility:** Existing `<sluice/sluice.hpp>` wrappers (`Sluice::sluice`) remain 100% intact with zero breaking changes; new code is encouraged to adopt `<sluice/cxx.hpp>` (`sluice::cxx`).

## Compatibility & Zero-Regression Guarantee

- **Drop-in forward ABI compatibility without relinking (on `SOVERSION 1`)**: Following the one-time `v1.0.0` GA `SOVERSION 0 -> 1` cut (pre-GA `0.x` binaries linked against `libsluice.so.0` / `@rpath/libsluice.0.dylib` require a one-time relink onto `SOVERSION 1`), binaries compiled and linked on `SOVERSION 1` against `SLUICE_1.0` (`38` symbols), `SLUICE_1.1` (`+5` stats symbols), `SLUICE_1.2` (`+3` shrink/prio symbols), `SLUICE_1.3` (`+18` CQ/stats/deadline symbols), `SLUICE_1.4` (`+7` probe/node/token symbols), `SLUICE_1.5` (`+9` streaming/resize/context symbols), `SLUICE_1.6` (`+3` `TraceRing` symbols), `SLUICE_1.7` (`+10` `Timer`/CQ-stats/Engine-latency symbols), `SLUICE_1.8` (`+2` single-slot window-watch symbols), or `SLUICE_1.9` (`+5` multi-slot window-watch / exact CQ quiesce / batch-submit symbols) run unmodified (`LD_BIND_NOW=1`) against `SLUICE_1.10` (`+2` single-lock batch-release symbols, `102` total exports; `libsluice.so.1` / `MACHO_COMPATIBILITY_VERSION 1.0.0`, `MACHO_CURRENT_VERSION 1.10.0`) and future additive `1.x` (`SLUICE_1.11+`) releases with zero relinking required.
- **Zero symbol-version creep for legacy & `<sluice/cxx.hpp>` callers**: Both `<sluice/sluice.hpp>` and `<sluice/cxx.hpp>` bind `SLUICE_1.0` paths (`run_sync`/`run_async`/`TypedResourceLane::create`/`TypedOrderedCommitter`/`ValueOrderedCommitter`/`GateRef`/`LaneRef`) exclusively to `@SLUICE_1.0` symbols with zero unintended `SLUICE_1.1`..`1.10` dependencies (verified in `test_abi_1_0_compat.sh` Part 3b across C++17/20 and `-O0/-O2`, including the `<sluice/cxx/exceptions.hpp>` `1.0` subset probe).
- **Extensible observation & option structs**: `slc_*_stats_t`, `slc_engine_options_t`, `slc_op_attrs_t`, `slc_gate_options_t`, `slc_lane_options_t`, `slc_committer_options_t`, and `slc_timer_options_t` preserve caller-supplied `struct_size` and negotiate layout `abi_version` across major version 1 (`SLC_ABI_VERSION_1_1`..`SLC_ABI_VERSION_1_10`, including `SLUICE_1.5` stats tail extensions, `SLUICE_1.6` `TraceRing` option/attr tail extensions, `SLUICE_1.7` `slc_engine_options_t` 8-byte `flags` tail, `SLUICE_1.9` `max_cancel_groups`/`max_window_watches` tail extensions, and `SLUICE_1.10` `SLC_FLAG_TRACE_OVERWRITE_OLDEST` with alignment-safe `memcpy` writeback).

## Build, Examples & Install

```bash
cmake -S . -B build -G Ninja -DCMAKE_BUILD_TYPE=Release -DSLUICE_BUILD_EXAMPLES=ON
cmake --build build -j 8
ctest --test-dir build --output-on-failure
```

To enable Standalone Asio integration & chaos tests (C++17/20):

```bash
cmake -S . -B build -G Ninja \
  -DCMAKE_BUILD_TYPE=Release \
  -DSLUICE_BUILD_ASIO_TESTS=ON \
  -DSLUICE_BUILD_EXAMPLES=ON \
  -DCMAKE_PREFIX_PATH=/path/to/asio_prefix
cmake --build build -j 8
ctest --test-dir build --output-on-failure
```

To build and verify on Windows (x64 MSVC):

```powershell
cmake -S . -B build -G "Visual Studio 17 2022" -A x64 `
  -DSLUICE_BUILD_SHARED=ON -DSLUICE_BUILD_TESTS=ON -DSLUICE_BUILD_EXAMPLES=ON -DSLUICE_BUILD_BENCHMARKS=ON
cmake --build build --config Release --parallel
ctest --test-dir build -C Release --no-tests=error --output-on-failure
```

Under MSVC, the Windows shared build produces `sluice.dll` and import library `sluice.lib` (under MinGW-w64, CMake's defaults are `libsluice.dll` and `libsluice.dll.a`), exporting strictly the 102 C99 `slc_*` symbols defined in `cmake/sluice.def` (zero C++ or test-hook exports), suitable for both link-time import and runtime `LoadLibraryW` + `GetProcAddress` loading. For static linking on Windows (`-DSLUICE_BUILD_SHARED=OFF`), CMake propagates `SLC_STATIC=1` / `SLUICE_STATIC=1` automatically via `Sluice::sluice`.

To enable opt-in Linux USDT control-plane probes (`-DSLUICE_ENABLE_USDT=ON`, default `OFF`; requires `<sys/sdt.h>` from `systemtap-sdt-dev` on Linux, emits a CMake warning and compiles to `((void)0)` on non-Linux platforms):

```bash
cmake -S . -B build -G Ninja -DCMAKE_BUILD_TYPE=Release -DSLUICE_ENABLE_USDT=ON
cmake --build build -j 8
ctest --test-dir build -R test_usdt_probes --output-on-failure
```

When enabled, Sluice emits zero-overhead `.note.stapsdt` ELF notes with zero writable `_semaphore` globals (preserving the exact 102-symbol Core export whitelist and clean `.data`/`.bss`), placed strictly on **11** Core control-plane / anomaly paths under provider `sluice` (see `src/core/usdt_probes.h`: `sluice:cancel_trigger`, `sluice:committer_sink_error`, `sluice:deadline_exceeded`, `sluice:gate_budget_changed`, `sluice:gate_overloaded`, `sluice:lane_limit_changed`, `sluice:lane_overloaded`, `sluice:timer_armed`, `sluice:timer_cancelled`, `sluice:timer_fired`, `sluice:trace_ring_drop`) and **7** opt-in module anomaly paths via `modules/telemetry/include/sluice/telemetry/module_usdt.hpp` (`sluice_net`, `sluice_ipc`, `sluice_control`), paired with offline `tools/ebpf/{bytegate_heatmap,committer_hol,uring_enobufs}.bt` `bpftrace` scripts.

To install and consume via CMake `find_package(Sluice CONFIG REQUIRED)` (verified for Shared, Static, Relocated, `pkg-config`, all 6 modules, and `FetchContent` by `tests/scripts/test_install_package.sh`):

```cmake
find_package(Sluice 1.4 CONFIG REQUIRED)
target_link_libraries(my_target PRIVATE Sluice::cxx) # or Sluice::c / Sluice::cxx_coro / Sluice::execution
```

Or pull directly via CMake `FetchContent` (or `CPMAddPackage`) with zero external dependencies:

```cmake
include(FetchContent)
FetchContent_Declare(sluice GIT_REPOSITORY https://github.com/luyoi1/sluice.git GIT_TAG v1.4.0)
set(SLUICE_BUILD_TESTS OFF CACHE BOOL "" FORCE)
FetchContent_MakeAvailable(sluice)
target_link_libraries(my_target PRIVATE Sluice::cxx) # add Sluice::micro / Sluice::net / Sluice::ipc as needed
```

Additional packaging & language-ecosystem entry points (source/local recipes; external package registries not yet published):
- **Bazel (in-repo / Git override; not yet on BCR)**: [`MODULE.bazel`](MODULE.bazel) & [`BUILD.bazel`](BUILD.bazel) — zero third-party deps, Core + 6 opt-in modules.
- **Nix Flake**: root [`flake.nix`](flake.nix) (`nix build github:luyoi1/sluice` / `.#sluice-full`; synced mirror at [`packaging/nix/flake.nix`](packaging/nix/flake.nix)).
- **Python (local source wheel; not yet on PyPI)**: `pip install ./bindings/python` (CPython 3.10–3.14 & 3.13t/3.14t free-threaded, bundling all 4 extensions `_sluice_ext` / `_ipc_ext` / `_control_ext` / `_telemetry_ext`, `ShmSlabPool` / Arrow / DLPack zero-copy `sluice.ipc`, `anyio`, PEP 734 subinterpreters, and 3.15 `abi3t` guard; see [`bindings/python/README.md`](bindings/python/README.md)).
- **Rust (git/path workspace crates; not yet on crates.io)**: `bindings/rust/` (`sluice`, `sluice-ipc`, `sluice-tower`, `sluice-sys` — supports `SLUICE_LIB_DIR`, `pkg-config`, or `--features vendored` + runtime-agnostic `CqReactor` / `--features tokio`; see [`bindings/rust/sluice/README.md`](bindings/rust/sluice/README.md)).
- **vcpkg / Conan 2 / Homebrew (in-repo local recipes)**: [`packaging/vcpkg/`](packaging/vcpkg/), [`packaging/conan/`](packaging/conan/), and [`packaging/homebrew/sluice.rb`](packaging/homebrew/sluice.rb) for local overlay/formula builds.

Runnable examples under `examples/`:
- `examples/c99_gate_lane_committer.c` — Pure C99 `ByteGate -> ResourceLane -> OrderedCommitter` pipeline with `SLUICE_1.1` stats.
- `examples/c99_host_backpressure_cq.c` — Zero-socket C99 host event-loop integration using `SLUICE_1.4` `slc_gate_try_acquire`, intrusive `slc_task_node_t`, and single-consumer `CompletionQueue` backpressure.
- `examples/cxx_sync_pipeline.cc` — First-class C++17 pipeline using `Sluice::cxx`, opt-in `<sluice/cxx/exceptions.hpp>` (`or_throw`), `TypedSlotWorkspaceOps`, `TypedResourceLane`, `GateRef`/`LaneRef`, and `TypedOrderedCommitter`.
- `examples/cxx_zero_alloc_cq.cc` — First-class C++20 zero-exception, zero-RTTI, wrapper-zero-alloc (`SLUICE_CXX_FORBID_HEAP_ALLOC=1`) `CompletionQueue` pipeline with `CheckedOpStorage`, `ValueSlot` + `ValueOrderedCommitter`, `TaskGroup`, deterministic pending gate/lane CQ handling, and 5-step CQ teardown.
- `examples/cxx_host_token_lane_pool.cc` — Zero-socket C++20 `-fno-exceptions -fno-rtti -DSLUICE_CXX_FORBID_HEAP_ALLOC=1` external host pool using `SLUICE_1.4` `TypedTokenResourceLane`, `TypedPermitGuard`, mixed `CompletionQueue`, and 8-step shutdown.
- `examples/cxx20_coro_pipeline.cc` — Zero-overhead native C++20 coroutine pipeline using `<sluice/cxx/coro.hpp>`, `CoroFrameArena`, `CoroCqDispatcher`, and structured `CoroScope` concurrency.
- `examples/cxx_streaming_committer_resize.cc` — `SLUICE_1.5` streaming `MANUAL_PULL` `TypedStreamingCommitter`, `CommitterReadyWaitState`, cooperative `coro::yield_on`, and online `ByteGate::set_budget` / `ResourceLane::set_limit` resizing.
- `examples/cxx17_raii_manual_pull_scope.cc` — Wave 1 C++17 RAII guard scope combining `ScopedTaskGroup`, pinned `ManualPullSession<T, Deleter>`, `ArtifactHandoff<T, Deleter>`, `CompletionQueue::drain_and_destroy`, and `ScopedCqCloser`.
- `examples/trace_chrome_json_export.cc` — `SLUICE_1.6` `TraceRing` consumer exporting drained `slc_trace_event_t` records as Chrome Trace Event Format JSON.
- `examples/fullstack_edge_gateway_demo.cc` — 5-module (`net`, `control`, `coro_ext`, `micro`, `telemetry`) + Core edge gateway showcase with live `/healthz`, `/readyz`, `/metrics`, and optional `--pftrace` export.
- `examples/ai_streaming_gateway_demo.cc` — End-to-end AI/LLM streaming backpressure gateway uniting `ByteGate`, Token-Mode `ResourceLane`, `Sluice::control`, `Sluice::ipc` (`ShmRing` + `ShmSlabPool` + `AntiHolCommitterPump`), `SLUICE_1.9` `OrderedCommitter` (`watch_window_ex` + `complete_batch`), and `Sluice::telemetry`.
- `examples/python_fastapi_backpressure.py` — Zero-dependency ASGI/FastAPI backpressure middleware using `AsyncCompletionQueue` (`ac.lease()` / `ac.permit()`).
- `examples/python_subinterp_shm.py` — PEP 734 Python subinterpreter zero-copy `ShmRegion` / `ShmRing` handoff showcase.
- `examples/cpp_raii_pipeline.cc` — Legacy `<sluice/sluice.hpp>` C++17 RAII compatibility example (`LeaseGuard` and `with_current_slot`).
- `examples/asio_coro_pipeline.cc` — C++20 `co_spawn`, `asio::strand`, `async_acquire`, `async_with_permit`, and `OrderedCommitter`.

---

## Benchmarks & Performance Reports

| Report | Version & Platform | Hardware & Compiler | Scope |
| :--- | :--- | :--- | :--- |
| [**`docs/benchmarks/v140_linux_soak_and_perf.md`**](docs/benchmarks/v140_linux_soak_and_perf.md) *(latest)* | **`v1.4.0`** (`SLUICE_1.10`, `libsluice_ipc 1.1`, `SOVERSION 1`) · Linux `6.18.65 x86_64` | 4-vCPU KVM container VM, GCC 13.3 (`Release`) | **600 s** mixed-subsystem soak (`5,860 KiB` flat, **`0.0000%`** RSS drift, `0` leaks, `246.4M+` ops); persistent `EPOLLET` **`-100.000%`** steady / **`-99.794%`** total `epoll_ctl` (`66` vs `32,066`); 16 MiB `ShmSlabPool` cross-process one-way P50 **`0.532 µs`** / mean **`0.654 µs`** (**`14,867.55 GiB/s`**, **`12,502.97×`** vs `memcpy` P50; VM tail P99 `6.031 µs`); 64-Ring `IORING_OP_FUTEX_WAIT` (**`0`** threads / **`0`** `eventfd`s, beats 64-`eventfd` on every percentile: P50 **`24.214 µs`** vs `25.528 µs`, P99 **`82.728 µs`** vs `87.365 µs`); 256 KiB `FIXED_BUF + SEND_ZC` **`2.041 GiB/s`** (**`1.133×`** vs plain `SEND`, **`-21.26%`** CPU/GiB) |
| [`docs/benchmarks/v130_linux_benchmark.md`](docs/benchmarks/v130_linux_benchmark.md) | **`v1.3.0`** (`SLUICE_1.10`, `SOVERSION 1`) · Linux `6.18.65 x86_64` | 4 vCPU container, GCC 13.3 (`Release`), Rust `sluice-tower` | `slc_gate_release_batch(32)` **`4.68×`** tput & **`14.0×`** lower P99 at 4T (`88.76 Mops/s`), `LiveTraceAnalyzer<1024>` **`31.65M ev/s`** (`0/0` allocs + HOL/`AlertHook`), split-header single-TU compile **`-35.23%`** (`coro/task.hpp`) / **`-32.51%`** (`asio/executor.hpp`), `sluice-tower` **`2.37×`** lower Fast P99 (`137.2` vs `325.2 ms`) |
| [`docs/benchmarks/v120_linux_benchmark.md`](docs/benchmarks/v120_linux_benchmark.md) | **`v1.2.0`** (`SLUICE_1.9`, `SOVERSION 1`) · Linux `6.18.65 x86_64` | 4 vCPU container, GCC 13.3 (`Release`), Rust `sluice-ipc`, Python 3.12 | `modules/net` C1K/adaptive C10K + `DEFER` tuning (`+27.5%` 4K C1K ON; `+41.6%` 64K C256 OFF), `ShardedByteCache` T=4/8/16 (`2.21×–2.39×`, 0 mallocs), 2-process 64K `ShmRing` C++ **`190.40 GiB/s`** (`492 ns` RTT) / Rust **`82.95 GiB/s`** (`664 ns`) / Python **`26.64 GiB/s`** (`1,462 ns`) |
| [`docs/benchmarks/v111_perf_diagnosis.md`](docs/benchmarks/v111_perf_diagnosis.md) | **`v1.1.1`** (`SLUICE_1.9`, `SOVERSION 1`) · Linux `6.18.65 x86_64` | 4 vCPU container, GCC 13.3 (`Release`) | Native `SLUICE_1.9` Suite 1E (`post_batch` **14.66×**, `complete_batch` **1.62×**, `O(1)` `watch_window_ex`), `io_uring` `DEFER_TASKRUN` ablation (`+16.5%–31.9%` at 64K/256K when disabled), Suite 1 fast-reserve sweep (beating Tokio **`+2.25%`** at `0%` reserve; **`7.32×`** lower Short P99 at `25%` reserve) |
| [`docs/benchmarks/v110_linux_benchmark.md`](docs/benchmarks/v110_linux_benchmark.md) | **`v1.1.0`** (`SLUICE_1.9`, `SOVERSION 1`) · Linux `6.18.65 x86_64` | 4 vCPU container, GCC 13.3 (`Release`) | `io_uring` `PBUF_RING`/multishot/`SEND_ZC`, `Sluice::ipc` `ShmRing` (**6.69 Mops/s**, `634 ns` RTT), Rust FFI `post_batch` (**30.80×**), cross-lib vs Asio/Tokio/`libuv`/`stdexec` |
| [`docs/benchmarks/v100_linux_benchmark.md`](docs/benchmarks/v100_linux_benchmark.md) | **`v1.0.0` GA** (`SLUICE_1.8`, `SOVERSION 1`) · Ubuntu 24.04.5 (`Linux 6.18.65 x86_64`) | 4 vCPU Intel Xeon Platinum 8581C @ 2.10 GHz, 15 GiB RAM, GCC 13.3 (`Release`) | `micro_vs_core_bench` (`--runs 9`), `core_net_bench` (`--runs 9`), `modules/net` `epoll` vs `io_uring`, `synthetic_doc_bench`, E2E demos (+ raw JSONs) |
| [`docs/benchmarks/v012_windows_benchmark.md`](docs/benchmarks/v012_windows_benchmark.md) | `v0.12.0` (`SLUICE_1.7`) · Windows 11 `x64` | AMD Ryzen 7 9800X3D (8C/16T), MSVC 19.44 & MinGW-w64 GCC 16.1 | `micro_vs_core_bench`, `core_net_bench`, `IOCP`, Win32 Job Object stress |
| [`docs/benchmarks/v012_linux_benchmark.md`](docs/benchmarks/v012_linux_benchmark.md) | `v0.12.0` (`SLUICE_1.7`) · Debian 12 `x86_64` | 2 vCPU Intel Xeon Platinum 8481C, GCC 12.2 & Clang 19.1 | `micro_vs_core_bench`, `core_net_bench`, cgroup v2 RSS stress, USDT |

### `v1.0.0` GA Linux `x86_64` Highlights (4 vCPU Xeon 8581C, GCC 13.3, `--runs 9`)

| Benchmark / Subsystem | Case | Measured Result | Key Invariant |
| :--- | :--- | :--- | :--- |
| **`ByteGate` Fast Path** (`core_net_bench` 1A) | `A1_g0_same_T1_256B` | **13.12 Mops/s**, `P50 = 102 ns`, `P99 = 144 ns` (`IQR = 1.22%`) | 0 heap allocs |
| **`ShardedByteCache` Contended** (`micro_vs_core_bench`) | `T=8`, 2,000 ops | **6.68 Mops/s**, `P99 = 1.16 µs` (**1.55×** tput & **30.6×** lower P99 vs direct `ByteGate`) | `0` steady-state mallocs |
| **Intrusive Task Submit** (`core_net_bench` 1D) | `D_post_node_B8192` | **`postP50 = 63 ns`**, `postP99 = 99 ns` | **`dMalloc = 0`, `dFree = 0`** |
| **`Sluice::micro` Batching** (`micro_vs_core_bench`) | `T=1`, `0 ns` / `T=4`, `B=4096` | **8.72 Mops/s** (`sub P50 = 2 ns`) / **6.23 Mops/s** (`sub P50 = 6 ns`) | `0/0` heap allocs |
| **`ACTIVE` Deadlines & `TimerHeap`** (`core_net_bench` 1C) | `Q=10,000` / `M=10,000` cancel | **`jitP99 = 0.00 ms`**, `fastP50 = 0.14 µs`; `cancelP50 = 1.01 µs`, `P99 = 3.52 µs` | `O(log Q)` / `O(log M)` |
| **Async Net `epoll` vs `io_uring`** (`modules/net`) | `5k × 4 KiB` RTT / `65,536` FDs burst | `200.4k` vs **`208.4k msg/s`** (`1,628 MB/s`, `P50 = 4.42 µs`); `io_uring` `suspend`/`resume` **`0.03 / 0.06 µs/op`** (**11–14×** vs `epoll`) | `O(1)` `max_fds` scaling (`PR #96`) |
| **Synthetic Mixed Scheduler** (`synthetic_doc_bench`) | `48` tasks / `670` pages (`256 MiB` cap) | Short Ready `P99` **`183.67 ms`** (**-73.8%** vs ungated `fifo` `702.29 ms`), Peak WS **`206.0 MiB`** (vs `288.0 MiB` over-cap `fifo`) | `48/48` ordered + hash parity |

See [`docs/benchmarks/v100_linux_benchmark.md`](docs/benchmarks/v100_linux_benchmark.md) (and raw artifacts [`v100_linux_micro_bench.json`](docs/benchmarks/v100_linux_micro_bench.json) / [`v100_linux_core_bench.json`](docs/benchmarks/v100_linux_core_bench.json)) for the full methodology, container caveat notes, and per-case tables.

---

## Real-World End-to-End Benchmark (48 Tasks / 610 Pages)

To evaluate Sluice under realistic mixed-latency CPU contention—rather than synthetic sleep loops—we integrated Sluice purely as an external C99 black-box scheduler (`include/sluice/sluice_c.h`) driving a **48-task / 610-page mixed document conversion workload (short 1–4p & long 5–50p)** comprising page rasterization, ONNX Runtime CPU layout/table/OCR inference, OpenCV preprocessing, and DOCX/PPTX export. Zero model parameters, weights, precision, or underlying engine algorithms were altered.

> **Scope note:** Sluice itself has zero third-party dependencies. External conversion SDKs are not bundled in this repository; see [Reproducing Scheduling Behavior](#reproducing-scheduling-behavior) below for self-contained open-source tests.

### 1. Test Environment & Topology

- **Hardware:** AMD EPYC 9B45 (8 physical cores / 16 logical threads, single NUMA node), 62 GiB RAM, 0 swap, Linux x86_64.
- **CPU Isolation & Same-Window Anchor:** Each run executed sequentially in an isolated process under exclusive CPU allocation, anchored against an un-gated baseline (`Anchor`) run back-to-back in the same session.
- **Sluice Topology:**
  1. **Admission (`ByteGate`):** `slc_gate_acquire_async` enforces a hard byte budget (`budget_mb`) with dedicated `fast_reserve_mb`.
  2. **Execution (`Engine` + `TaskGroup`):** `PriorityPool` schedules `SLC_LANE_FAST` (`pages <= 4`) and `SLC_LANE_SLOW` (`pages > 4`) with `3:1` weighted deficit + epoch aging (`64`).
  3. **Bounded AI Slots (`ResourceLane`):** `ResourceLane(K)` caps concurrent heavy engine slots at `K`, reserving `R` permits (`fast_reserve_k`) for short documents (`ByteGate -> ResourceLane` acyclic order).
  4. **Ordered Egress (`OrderedCommitter`):** Out-of-order worker outputs commit in strict `0..47` sequence via `slc_committer_submit` on `P0_Egress`.

### 2. Mixed Workload & Configuration Matrix

- **Workload:** 24 stratified documents (305 unique pages) exported to both DOCX and PPTX (**48 tasks / 610 pages total**: 16 `SLC_LANE_FAST` short tasks 1–4p, 32 `SLC_LANE_SLOW` long tasks up to 50p, `est = min(512 + 128 * pages, 4096)` MiB).

| Profile | Workers (`W`) / Lanes (`K`) / Fast Reserve (`R`) | `ByteGate` (`budget / fast_reserve` MiB) | `reorder_win` | Inference Tuning | Goal |
| :--- | :---: | :---: | :---: | :--- | :--- |
| `B0` (Serial Baseline) | `T=1 / M=1` | — | — | Default (`I=8`) | Single-thread reference |
| `B1` (Naïve Pool, Pre-Tuning) | `T=4,M=4` / `T=8,M=1` | — | — | Default (`I=8`) | Un-gated contention & RSS baseline |
| `Step 2A (T8/M8)` | `T=8 / M=8` | — | — | `I=1, spin=0` | Peak un-gated throughput / high RSS reference |
| `Anchor` (Same-Window Un-Gated) | `T=4 / M=4` | — | — | `I=2, spin=0` | Same-window un-gated baseline |
| **`S1`** / **`S1_v2`** (Strict RSS Cap) | `4 / 4 / 1` | `12,288 / 3,072` | `16` | `I=2, spin=0` | Before (`S1`) & after (`S1_v2`) `fast_skip` & `run_sync` fixes |
| **`S5`** (Matched Slow + Fast Preempt) | `5 / 5 / 1` | `18,432 / 2,048` | `16` | `I=2, spin=0` | Match Anchor's 4 slow slots + 1 dedicated fast slot |
| **`S6`** (High-Tput Bounded RSS) | `7 / 6 / 1` | `22,528 / 2,048` | `32` | `I=2, spin=0` | Surpass Anchor throughput while cutting RSS vs `2A-T8` |

### 3. Four-Dimensional Results

| Configuration | Convert Wall (s) | Throughput (`conversion tasks/min`) | Speedup vs `B0` | Short Convert `P50 / P95 / P99` (s) | Short E2E `P50 / P95 / P99` (s) | Long Convert `P50 / P99` (s) | Peak RSS `VmHWM` (GiB) | Mean RSS (GiB) |
| :--- | ---: | ---: | ---: | :---: | :---: | :---: | ---: | ---: |
| `B0 (T=1, M=1)` *(ref)* | 826.86 | 3.48 | 1.00× | 0.88 / 2.19 / 2.30 | 0.88 / 2.19 / 2.30 | 9.80 / 114.29 | 7.15 | — |
| `B1 (T=4, M=4)` *(ref)* | 495.35 | 5.81 | 1.67× | 2.28 / 4.72 / 5.02 | 2.28 / 4.72 / 5.02 | 22.18 / 249.64 | 18.70 | — |
| `Step 2A (T8/M8)` *(ref)* | 419.35 | 6.87 | 1.97× | 2.44 / 4.43 / 4.60 | 2.44 / 4.43 / 4.60 | 29.94 / 352.48 | 31.52 | — |
| `Anchor (T4/M4, I=2)` | 492.91 | 5.84 | 1.68× | 1.64 / 3.33 / 3.62 | 1.64 / 3.33 / 3.62 | 18.01 / 231.32 | 19.17 | — |
| `S1` *(pre-fix)* | 651.13 | 4.42 | 1.27× | 1.47 / 3.17 / 3.54 | 8.41 / 73.11 / 170.51 | 15.31 / 192.09 | 16.28 | 9.29 |
| **`S1_v2`** *(post-fix)* | **634.47** | **4.54** | **1.30×** | 1.70 / 3.61 / 4.03 | **5.65 / 10.31 / 10.89** | 15.48 / 203.11 | **15.94** | 9.68 |
| **`S5`** *(W5/K5/R1)* | **491.29** | **5.86** | **1.68×** | **1.50 / 3.46 / 3.72** | **5.40 / 12.71 / 13.59** | 19.04 / 236.02 | **19.66** | 13.31 |
| **`S6`** *(W7/K6/R1)* | **456.54** | **6.31** | **1.81×** | 1.81 / 4.02 / 4.24 | **4.11 / 10.46 / 11.21** | 21.26 / 268.12 | **22.35** | 15.65 |

*(Listed Sluice profiles `S1`, `S1_v2`, `S5`, and `S6` recorded `48/48` succeeded (`0` failures), `610/610` pages, `ordered_commit_verified=True (48/48)`, `artifact_destroy_count=48/48`, and `sluice_teardown_ok=True`. `1 GiB = 1,048,576 KiB`.)*

### 4. Key Takeaways

- **Combined Tail-Latency Impact Under Tight Memory Cap (`S1` → `S1_v2`, `W4/K4/R1`):** Applying the slow-saturation fast-reserve fix (`fast_skip_count_` bypass bounded within `fast_reserve_bytes_`) together with zero-hijack `ResourceLane::run_sync` permit handoff under the identical `48-task / 610-page` `S1` profile cut **Short E2E `P99` by 93.6%** (`170.51s` → **`10.89s`**) and **`pool+dispatch` `P99` by 97.1%** (`132.78s` → **`3.81s`**), while holding Peak RSS at **`15.94 GiB`** (`-16.9%` vs Anchor, `-49.4%` vs `Step 2A T8/M8`); pure `Short Convert P99` shifted from `3.54s` to `4.03s` (combined fix observation; individual fix attribution was not isolated in separate runs).
- **Throughput + Memory Co-Optimization (`S5` & `S6`):** Matching Anchor's 4 slow lanes plus 1 reserved fast lane (`S5`) matches/edges Anchor wall time (`491.29s` vs `492.91s`) while cutting Peak RSS by `37.6%` vs `Step 2A T8/M8`. Scaling to `S6` (`W7/K6/R1, 22,528 MiB`) improves conversion throughput by **+8.0%** over `Anchor` (`6.31` vs `5.84` conversion tasks/min, corresponding to **-7.38%** wall-clock time: `456.54s` vs `492.91s`, `1.81×` vs serial `B0`) while saving **9.17 GiB (`-29.1%`)** Peak RSS compared to `Step 2A T8/M8` (`22.35 GiB` vs `31.52 GiB`).
- **Deterministic Commit & Clean Teardown:** Across the listed 48-task Sluice runs (`S1`, `S1_v2`, `S5`, `S6`), `OrderedCommitter` committed every stream in strict `0..47` order with 100% artifact reclamation and zero leaked leases or permits.

### 5. Reproducing Scheduling Behavior

#### Core & Module Microbenchmarks (`synthetic_doc_bench`, `core_net_bench`, `micro_vs_core_bench` & `modules/net`)

Compare `serial` vs un-gated `fifo` vs `sluice` on a deterministic synthetic workload (not directly comparable to §3 real-document numbers) in three commands with no third-party libraries:

```bash
cmake -S . -B build -G Ninja -DCMAKE_BUILD_TYPE=Release -DSLUICE_BUILD_BENCHMARKS=ON
cmake --build build -j 8
./build/synthetic_doc_bench
```

Quick smoke run / custom sizing (`Short Ready` and `Short Commit` P50/P95/P99 latencies plus JSON output via `--out-json`):

```bash
./build/synthetic_doc_bench --tasks 48 --workers 5 --lanes 5 --fast-reserve-lanes 1 \
  --budget-mb 256 --fast-reserve-mb 64 --seed 42 --scale-ms 1 --out-json bench_results.json
```

Run the zero-socket pure-core benchmark suite **`Core-Bench-1`** (`benchmarks/core_net_bench.cc`, covering Bench-1A `ByteGate` contention, Bench-1B `CompletionQueue` wake coalescing, Bench-1C `ACTIVE` deadline / `TimerHeap` cancel scaling, and Bench-1D `slc_engine_post` vs `slc_engine_post_node` allocation interposition with 9-run statistical telemetry), plus Core vs `Sluice::micro` (`benchmarks/micro_vs_core_bench.cc`) and Linux `epoll` vs `io_uring` (`modules/net/benchmarks/`):

```bash
./build/core_net_bench --suite all --runs 9 --out-json core_bench.json --out-csv core_bench.csv
# Quick development smoke mode (runs=1, marked acceptance_eligible=false):
./build/core_net_bench --suite all --smoke

# Core vs Sluice::micro & ShardedByteCache (requires -DSLUICE_BUILD_MODULE_MICRO=ON):
./build/micro_vs_core_bench --suite all --runs 9 --warmup 2 --out-json micro_bench.json

# Linux epoll vs io_uring network benchmarks (requires -DSLUICE_BUILD_MODULE_NET=ON; set -DSLUICE_NET_LINUX_BACKEND=IO_URING for io_uring):
./build/modules/net/net_linux_backend_bench --messages 5000 --bytes 4096
./build/modules/net/net_uring_burst_bench --burst 256 --rounds 10
```

#### Verification Suites & Model Checker

```bash
cmake -S . -B build -G Ninja -DCMAKE_BUILD_TYPE=Release -DSLUICE_BUILD_SHARED=ON -DSLUICE_BUILD_ASIO_TESTS=ON -DSLUICE_BUILD_EXAMPLES=ON -DSLUICE_BUILD_BENCHMARKS=ON
cmake --build build -j 8
ctest --test-dir build --output-on-failure
bash tests/scripts/audit_symbols.sh --release-profile bullseye build/libsluice.so.1 cmake/exports_whitelist.txt   # On Debian Bullseye / <= GLIBC_2.31 sysroots
bash tests/scripts/test_install_package.sh --asio-prefix /path/to/asio_prefix
bash tests/scripts/test_abi_1_0_compat.sh build/libsluice.so.1   # Linux shared build only (uses frozen tests/abi/v1_0..v1_7 headers)
bash tests/scripts/check_abidiff.sh build/libsluice.so.1         # Structural libabigail ABI check
bash tools/run_coverage.sh --clean                               # Out-of-tree core src/ line coverage (gcovr/gcov/llvm-cov)
python3 tests/scripts/check_cxx_includes.py
python3 tests/scripts/check_doc_metrics.py --self-test && python3 tests/scripts/check_doc_metrics.py
python3 formal/check_op_lifecycle.py
python3 formal/check_op_lifecycle.py --self-test
python3 formal/check_byte_gate.py --self-test
python3 formal/check_task_group.py --self-test
python3 formal/check_committer_lifecycle.py --self-test
python3 formal/check_resize_lifecycle.py --self-test
python3 formal/check_engine_wakeup_quiesce.py --self-test
python3 formal/check_trace_ring.py --self-test
python3 formal/check_completion_queue.py --self-test
python3 formal/check_timer_heap.py --self-test
```

Key suites:
- `test_week2_primitives`: `ByteGate` fast reserve & slow-saturation bypass, `ResourceLane(0..K-1)` zero-hijack `run_sync` handoff, `OrderedCommitter`, `TaskGroup` suffix cancellation, task/leaf/sink callback-reentrant `get_stats`, and two-phase quiesce.
- `test_v02_features`: `SLUICE_1.2` `slc_gate_shrink_lease` / `LeaseGuard::shrink` two-stage lease shrinking, differential Red-Black Tree + `PriorityOpQueue` invariants & `kMaxIntraClassSkips=8` aging, 4-scenario `TaskGroup` cancellation, `CondVar` chunked relative waits (Darwin/Linux), partial-occupancy `ResourceLane` progress, and cross-DSO zero-allocation verification (`dlsym` `malloc`/`free` interposition on Linux; `malloc_logger` on macOS `arm64`).
- `test_v03_c99_cq` & `test_v03_l0_features`: Pure C99 (`-std=c99 -Werror`) `CompletionQueue` + `_ex` API contract tests, overload fast-reject, `LAZY`/`ACTIVE` queue deadlines, 24-bucket latency histograms, Universal Non-Blocking Callback Law (`SLC_ERR_WOULD_DEADLOCK`), fork-poison unwind propagation, and zero-malloc `malloc_logger` / `dlsym` interposition gates for `SLUICE_1.3` paths.
- `test_p1_deadline_rbtree`: `OpState` (`240 B <= 256 B`) / `KindPayload` layout isolation, generic `IntrusiveRbTree<Traits>` + `DeadlineRbTree` differential testing, `TimerHeap` reverse-index cancel/firing race coverage, and steady-state zero-alloc `ACTIVE` deadline verification.
- `test_v04_wave1_core`, `test_v04_wave1_host_patterns`, `test_v04_abi_v13_compat` & `test_v04_wave1_cxx_*`: `SLUICE_1.4` Wave 1 verification covering `slc_gate_try_acquire`, `prealloc_lease_slots`, `slc_task_node_t` intrusive submission, `ResourceLane` Token Mode + mode mutual exclusion, `GroupCancelSnapshotTable` overflow chain, frozen `SLUICE_1.3` drop-in ABI compatibility (`tests/abi/v1_3`), and Wave 1 C++17/20 zero-alloc host patterns.
- `test_week3_chaos` & `test_asio_chaos`: Multi-round chaos stress, concurrent close races, lock-free `SLUICE_1.1` `get_stats` invariant polling, and C++20 `co_spawn` + `asio::cancel_after` + `asio::strand`.
- `audit_symbols` & `test_abi_1_0_compat.sh`: Verifies `SLUICE_1.0` (38) + `SLUICE_1.1` (5) + `SLUICE_1.2` (3) + `SLUICE_1.3` (18) + `SLUICE_1.4` (7) + `SLUICE_1.5` (9) + `SLUICE_1.6` (3) + `SLUICE_1.7` (10) + `SLUICE_1.8` (2) + `SLUICE_1.9` (5) + `SLUICE_1.10` (2) = **102** ELF symbol exports, zero third-party `DT_NEEDED`, `-Wl,-z,nodelete`, zero unintended global writable state, negative-control self-tests, optional Debian Bullseye `--release-profile bullseye` (`GLIBC <= 2.31`, `GLIBCXX <= 3.4.28`, `CXXABI <= 1.3.12`, `GCC <= 7.0.0`), and verified drop-in `SLUICE_1.0`..`1.9` consumer binary compatibility without relinking (with `SLUICE_1.10` added as the current version).
- `test_cxx_*` & `check_cxx_includes.py`: First-class C++17/20/23 API verification suite covering standalone subheader compilation, `-fno-exceptions -fno-rtti -DSLUICE_CXX_FORBID_HEAP_ALLOC=1`, `SLUICE_1.0`..`1.10` symbol coverage and cross-DSO zero-allocation interposition, Phase 2 `TypedOrderedCommitter`/`ValueOrderedCommitter`, `SLUICE_1.5` `StreamingOrderedCommitter`/`TypedStreamingCommitter`, `SLUICE_1.8`/`1.9` `OrderedCommitter::{watch_window,disarm_window_watch,watch_window_ex,cancel_window_watch,complete_batch}`, `SLUICE_1.9` `CompletionQueue::close_and_quiesce` & `Engine::post_batch`, `SLUICE_1.10` `ByteGate::release_batch` & `TokenResourceLane::release_permit_batch`, Wave 1 `ScopedTaskGroup`/`ManualPullSession`/`ArtifactHandoff`/`ScopedCqCloser`, type-bound workspace/permit factories, callback-safe `GateRef`/`LaneRef`/`TypedLaneRef`/`TokenLaneRef`/`TypedTokenLaneRef`, C++23 `cxx/std_compat.hpp`, `<sluice/execution_coro.hpp>`, opt-in `<sluice/cxx/exceptions.hpp>` and `<sluice/cxx/coro_exceptions.hpp>` with `-fno-exceptions` negative-compile guards, and two-tier `check_cxx_includes.py` DAG hygiene (**28/28** headers: 26 core + 2 opt-in exception).
- `test_v05_coro_*`, `test_v05_asio_*`, `test_v06_*`, `test_v07_*`, `test_v08_*`, `test_v010_*`, `test_v013_*`, `test_v110_*`, `test_v130_*`, `test_fuzz_*` & `check_asio_1_0_symbols.py`: Native C++20 coroutine runtime/noexcept/exceptions/chaos suites + 12 compile-fail negative controls, `SLUICE_1.3/1.4` Standalone Asio upgrade/nortti/`basic_cq_asio_bridge` chaos suites, `SLUICE_1.5` streaming committer & online resize core/ABI/C++17-20 suites (`test_v06_sluice15_core`, `test_v06_abi_v14_compat`, `test_v06_cxx_noexcept_{cxx17,cxx20}`, `test_v06_cxx_runtime` with `--require-measured`), `v0.7.0` 0-ABI microarchitecture probes (`test_v07_opt2_cancel_table` with `--require-measured`, `test_v07_opt1_opt4`, `test_v07_opt3_engine_wakeup`), `v0.8.0` Wave 1 C++17/20 RAII runtime & 6 negative-compile guards (`test_v08_wave1_raii_*`), Wave 2 `SLUICE_1.6` `TraceRing` suites (`test_v08_sluice16_trace_core`, `test_v08_c99_trace`, `test_v08_abi_v15_compat`, `test_v08_cxx_trace_cxx{17,20}` with `--require-measured`), core hardening (`test_v08_core_vuln_fixes`), M1/M2/M3 modernization suites (`test_v08_m1_cxx_modern_cxx{17,20}`, `test_v08_m2_coro_modern{,_exc}`, `test_v08_m3_asio_v15_mock_{cxx17,cxx20,nortti}`), `SLUICE_1.7` / `Sluice::execution` Phase B & Asio mock suites (`test_v010_execution_phaseb*`, `test_v010_asio_v17_mock*`), `SLUICE_1.8` window-watch, frozen `v1.7` ABI & OOM fault-injection suites (`test_v013_c99_window_watch`, `test_v013_abi_v17_compat`, `test_v013_committer_window_watch`, `test_v013_oom_fault_injection` covering 28/28 `src/` `std::nothrow` sites), `SLUICE_1.9`/`1.10` C99/C++17/C++23/`stdexec` suites (`test_v110_c99_sluice_1_9`, `test_v110_cxx_sluice_1_9`, `test_v110_stdexec_interop`, `test_v130_sluice_1_10`, `test_v130_abi_v19_compat`), **11** dual-mode libFuzzer / ClusterFuzzLite targets (incl. `test_fuzz_{timer_core,group_core,priority_pool}` and `test_ipc_fuzz_shm_ring`), Mach-O & MinGW-w64 COFF Part 3c zero-symbol-creep verification (5 positive TUs × 4 configs + 10 negative controls), and offline 102-symbol ELF bucket verifier (`test_abi_1_0_compat.sh --self-test-elf-verifier`).
- **20** exhaustive BFS model checkers (**9** core + **11** module across `formal/check_*.py` and `modules/{control,coro_ext,ipc,micro,net}/formal/check_*.py`, each with `--self-test`): core checkers cover `check_op_lifecycle.py` (24 op-lifecycle scenarios, **3,932,215** reachable states, **54,810** terminal states, 0 violations; `--self-test` **12/12**), `check_byte_gate.py`, `check_task_group.py` (5 scenarios, **1,133** states; `--self-test` **13/13**), `check_committer_lifecycle.py` (`SLUICE_1.5`/`1.8`/`1.9` streaming, `MANUAL_PULL`, single/multi-slot generational window-watch & active-list pruning / `complete_batch` lifecycle, **319,685** states; `--self-test` **20/20**), `check_resize_lifecycle.py` (online `ByteGate`/`ResourceLane` resize lifecycle, **6,266** states; `--self-test` **10/10**), `check_engine_wakeup_quiesce.py` (`EngineCore` wakeup gating / batched wakeup / Quiesce barrier / lock-free tracked-timer quiesce / single-lock fusion, **6,203** states; `--self-test` **18/18**), `check_trace_ring.py` (`SLUICE_1.6`/`1.10` MPSC `TraceRing` drop-newest & Seqlock overwrite-oldest / `TRANSIENT_GAP` / `fork()` / destroy safety, 5 scenarios, **28,070** states; `--self-test` **15/15**), `check_completion_queue.py` (`CompletionQueue` Vyukov MPSC / Dekker ARM64 wakeup / `destroy` `ww` fence / `close_and_quiesce` / fork poison, **69,304** states; `--self-test` **9/9**), and `check_timer_heap.py` (`TimerHeap` & `SLUICE_1.7` `UserTimer`/`UserTimerOp` reverse-index bijection / destroy-rearm / early-release / CQ teardown & quiesce, 7 scenarios, **4,791** states; `--self-test` **18/18**); module checkers cover `modules/control/formal/check_control_fsm.py`, `modules/coro_ext/formal/check_coro_broadcast.py`, `modules/coro_ext/formal/check_coro_combinators.py`, `modules/coro_ext/formal/check_coro_scope_lifecycle.py`, `modules/coro_ext/formal/check_coro_select_lifecycle.py`, `modules/coro_ext/formal/check_coro_watch_batch_lifecycle.py`, `modules/ipc/formal/check_ipc_ring.py`, `modules/micro/formal/check_micro_deque.py`, `modules/micro/formal/check_micro_pool_park.py`, `modules/micro/formal/check_sharded_byte_cache.py`, and `modules/net/formal/check_net_op_lifecycle.py`.

## Community & Governance

- [Contributing Guidelines](CONTRIBUTING.md)
- [Security Policy](SECURITY.md)
- [Code of Conduct](CODE_OF_CONDUCT.md)
- [Architecture & ABI Stability Guide](docs/architecture_and_abi_stability.md)
- [Component Selection Decision Tree](docs/guides/component_selection.md)
- [Troubleshooting & Tuning Handbook](docs/guides/troubleshooting.md)

## License

MIT License. See [LICENSE](LICENSE).
