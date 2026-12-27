# Sluice

> **`v1.7.0`** (`SOVERSION 1`, strict 0-Core-ABI `SLUICE_1.0..1.10` 102-symbol C99 ABI + isolated `libsluice_ipc 1.2` `SOVERSION 1` 41-symbol C99 facade) · Zero third-party runtime dependencies · Linux (`x86_64`/`aarch64`), macOS (`arm64`), Windows (`x64`/`x86` MSVC & MinGW-w64)

**Sluice** is a zero-dependency, deterministic concurrency and admission-control runtime providing **dual first-class entries**: a pure C99 ABI (`Sluice::c` / `<sluice/sluice_c.h>`) and a modular header-only C++17/20/23 API (`Sluice::cxx`, `Sluice::cxx_coro`, `Sluice::execution`, optional C++20 Named Modules), plus an optional Standalone Asio adapter (`Sluice::asio`), six opt-in system modules (`telemetry`, `micro`, `net`, `coro_ext`, `control`, `ipc`), opt-in Python & Rust bindings (`bindings/python/`, `bindings/rust/`), and the 100%-compatible legacy wrapper (`Sluice::sluice`).

---

## 5-Minute Quickstart & Before/After Demos

Pick your language to build from source, run an offline `< 3 s` Before/After backpressure comparison (no external network, no port conflicts), and integrate Sluice:

| Language | 5-Minute Quickstart | Offline Before/After Demo (`<= 120` lines) | Local / Source Entry |
| :--- | :--- | :--- | :--- |
| **C / C++17/20/23** | [C++ Quickstart](docs/guides/quickstart_cpp.md) | [`examples/demo_before_after_cpp.cc`](examples/demo_before_after_cpp.cc) | CMake `FetchContent` (`GIT_TAG v1.7.0`) / `find_package(Sluice 1.7 CONFIG REQUIRED)` |
| **Python (3.10–3.14 / 3.13t–3.14t)** | [Python Quickstart](docs/guides/quickstart_python.md) | [`examples/demo_before_after_python.py`](examples/demo_before_after_python.py) | `pip install ./bindings/python` (4 bundled extensions, 0 runtime deps) |
| **Rust (`sluice` / `sluice-tower`)** | [Rust Quickstart](docs/guides/quickstart_rust.md) | [`bindings/rust/sluice-tower/examples/demo_before_after_axum.rs`](bindings/rust/sluice-tower/examples/demo_before_after_axum.rs) | Cargo `path` / `git` (`--features vendored` or `SLUICE_LIB_DIR`; `--no-default-features` for 0-`tokio` `CqDriver`) |

> **Orientation & Deep-Dive Guides:** [Component Selection Decision Tree](docs/guides/component_selection.md) · [Troubleshooting & Tuning Handbook](docs/guides/troubleshooting.md) · [Architecture & ABI Stability Guide](docs/architecture_and_abi_stability.md)

---

## Why Sluice?

- **Deterministic memory & concurrency admission**: `ByteGate` (unified Fast/Slow byte budget, dedicated `fast_reserve_bytes`, slow-saturation bypass, two-stage `shrink_lease`, non-blocking `try_acquire`, online `set_budget` / `try_resize_lease`, single-lock `release_batch`) and `ResourceLane(0..K-1)` (bounded leaf-only concurrency, `fast_reserve_k`, zero-hijack `run_sync` handoff, intrusive RB-Tree numeric priority queue, Token Mode permits, online `set_limit`, `release_permit_batch`).
- **Priority execution & ordered egress**: Cgroup/Job-Object-aware fixed-stack worker pool (`P0_Egress > P1_Compute > P2_Ingress`, Fast/Slow weighted deficit + epoch aging, zero-alloc intrusive `slc_task_node_t` & `post_batch`), `OrderedCommitter` (bounded + 64-bit streaming/`MANUAL_PULL` + multi-slot generational window watch + `complete_batch`), `TaskGroup` (`Open -> Sealed -> Drained` with suffix pruning), `CompletionQueue` (lock-free Vyukov MPSC with coalesced `wake_fn` & exact `close_and_quiesce`), nanosecond `Timer`, and `TraceRing` (drop-newest or Seqlock overwrite-oldest).
- **Zero-allocation, `-fno-exceptions -fno-rtti`, & formal verification**: Strict `SLUICE_1.0..1.10` forward ABI compatibility (`SOVERSION 1`, `MACHO_CURRENT_VERSION 1.10.0`), cross-DSO zero-malloc verified hot paths (`-DSLUICE_CXX_FORBID_HEAP_ALLOC=1`), **34/34** headers: 32 core + 2 opt-in exception (`<sluice/cxx/exceptions.hpp>` & `<sluice/cxx/coro_exceptions.hpp>`), **24** exhaustive BFS model checkers (**9** core + **15** module), **11** dual-mode libFuzzer targets, and deterministic OOM fault injection across all 28 `std::nothrow` sites.

---

## Surface Matrix (Core, Modules & Bindings)

| Entry / Module | Header / Path | CMake Target / Crate | Default | Summary |
| :--- | :--- | :--- | :---: | :--- |
| **Pure C99 ABI** | `<sluice/sluice_c.h>` | `Sluice::c` | ON | `-std=c99 -Werror` clean; `SLUICE_1.0..1.10` (102 symbols) |
| **C++17/20/23 Core** | `<sluice/cxx.hpp>` | `Sluice::cxx` | ON | 32 no-exception/no-RTTI headers + 2 opt-in exception headers; optional C++20 Named Modules |
| **C++20 Coroutines** | `<sluice/cxx/coro.hpp>` | `Sluice::cxx_coro` | ON | Zero-alloc inline awaiters, `CoroFrameArena`, `CoroScope`, `when_all`, `CancelScope`, 8 split subheaders |
| **P2300 Execution** | `<sluice/execution.hpp>` | `Sluice::execution` | ON | 6-subheader DAG (`execution/core.hpp` .. `algorithms.hpp`), `read_env`, `bulk`, `with_timeout`, `when_any`, `stdexec` interop |
| **Telemetry** | `<sluice/telemetry.hpp>` | `Sluice::telemetry` | OFF | `LiveTraceAnalyzer<1024>`, Prometheus, OTLP (`ExponentialHistogram`), `HdrHistogram`, 16/16 `.pftrace`, 13 zero-semaphore USDT + `tools/ebpf/*.bt` |
| **Micro Pool** | `<sluice/micro.hpp>` | `Sluice::micro` | OFF | 128 B Chase-Lev `MicroPool` (NUMA-local stealing, P2300 `MicroScheduler` pipe `micro_bulk` & zero-thread timers), `ShardedByteCache`, `BoundedSpscQueue<T>` |
| **Async Net** | `<sluice/net.hpp>` | `Sluice::net` | OFF | Persistent `EPOLLET`, Linux `io_uring` (3-tier cascade, `READ_FIXED`, UDP `RECVMSG_MULTISHOT`, `IORING_OP_FUTEX_WAIT`), UDP GSO/GRO, bounded HTTP `POST`, `kqueue`, `IOCP` |
| **Coro Ext** | `<sluice/coro_ext.hpp>` | `Sluice::coro_ext` | OFF | `AsyncChannel`, `AsyncScope`/`AsyncErrScope`/`BoundedAsyncScope`, `BroadcastChannel`, `Oneshot`, `select`, `Watch`, `buffered_ordered`, `hedged` |
| **Control** | `<sluice/control.hpp>` | `Sluice::control` | OFF | `PidPolicy`, `CommitterIngressController`, `PriorityLoadShedder`, `TenantConcurrencyQuota`, `GcraRateLimiter`, `CodelShedder`, `WeightedFairQuota`, `CircuitBreaker`, `RetryBudget` |
| **Shared-Mem IPC** | `<sluice/ipc.hpp>` / `ipc_c.h` | `Sluice::ipc` | OFF | `ShmRing`, `ShmSlabPool` (`owner_id` isolation + `SIGKILL` reclaim), `ShmBroadcastHub<N>`, `ShmShardedChannel<N>`, `ShmShardedNetBridge<N>`, isolated 41-symbol `libsluice_ipc 1.2` |
| **Python Binding** | `bindings/python/sluice` | `_sluice_ext` + 3 module exts | OFF | Pure C11 CPython C-API (3.10–3.14 & 3.13t/3.14t), multi-D DLPack, `ShmBroadcastHub`, `Hedge`/`Adaptive`, 16/16 telemetry, `sluice.anyio`, `asyncio.pyi` |
| **Rust Binding** | `bindings/rust/` | `sluice`, `sluice-ipc`, `sluice-tower`, `sluice-sys` | — | Runtime-agnostic `CqDriver` & `!Send` `LocalCqReactor` (0 `tokio` under `--no-default-features`), pure-Rust `ShmBroadcastHub`, non-`Clone` `sluice-tower` + `TrackedBody::shrink()` |
| **Standalone Asio** | `<sluice/asio.hpp>` | `Sluice::asio` | Opt-in | Header-only (`COMPONENTS Asio`), 0 hidden threads, 0 `SLUICE_1.0` symbol creep |

---

## Build, Install & Packaging (Source / Local Recipes)

```bash
cmake -S . -B build -G Ninja -DCMAKE_BUILD_TYPE=Release -DSLUICE_BUILD_EXAMPLES=ON
cmake --build build -j 8
ctest --test-dir build --output-on-failure
```

Consume via CMake `FetchContent` (zero external dependencies):

```cmake
include(FetchContent)
FetchContent_Declare(sluice GIT_REPOSITORY https://github.com/luyoi1/sluice.git GIT_TAG v1.7.0)
set(SLUICE_BUILD_TESTS OFF CACHE BOOL "" FORCE)
FetchContent_MakeAvailable(sluice)
target_link_libraries(my_target PRIVATE Sluice::cxx) # or Sluice::c / Sluice::cxx_coro / Sluice::execution
```

Or consume an installed prefix with `find_package(Sluice 1.7 CONFIG REQUIRED)` / `pkg-config --cflags --libs sluice`. Additional local/source packaging recipes (external registries are not yet published):
- **Python**: `pip install ./bindings/python` (see [`bindings/python/README.md`](bindings/python/README.md) & [Python Quickstart](docs/guides/quickstart_python.md)).
- **Rust**: Cargo `path` / `git` workspace crates in [`bindings/rust/`](bindings/rust/) (see [Rust Quickstart](docs/guides/quickstart_rust.md)).
- **Bazel / Nix / vcpkg / Conan 2 / Homebrew**: [`MODULE.bazel`](MODULE.bazel), root [`flake.nix`](flake.nix) (`nix build github:luyoi1/sluice`), [`packaging/vcpkg/`](packaging/vcpkg/), [`packaging/conan/`](packaging/conan/), and [`packaging/homebrew/sluice.rb`](packaging/homebrew/sluice.rb).

For Windows MSVC/MinGW-w64, Standalone Asio, and Linux `-DSLUICE_ENABLE_USDT=ON` build commands, see [Architecture & ABI Stability Guide §5](docs/architecture_and_abi_stability.md#5-platform-build-matrix--opt-in-linux-usdt-probes).

---

## Benchmarks & Performance Reports

| Report | Version & Platform | Key Measured Results |
| :--- | :--- | :--- |
| [**`v170_linux_benchmark.md`**](docs/benchmarks/v170_linux_benchmark.md) *(latest)* | **`v1.7.0`** · Linux `6.18.65 x86_64`, GCC 13.3 & Clang 18.1 | `execution/core.hpp` **`-42.9%`** (GCC) / **`-44.8%`** (Clang) single-TU compile time; 10K `TimerHeap` up to **`1.581 Mops/s`** (`P50 = 304–357 ns`); `FIXED_BUF + SEND_ZC` **`-10.29%`** CPU/GiB (`1.995 GiB/s`); 64-Ring `IORING_OP_FUTEX_WAIT` **2.72×** lower P999 (`0 eventfd`) |
| [**`v170_windows_benchmark.md`**](docs/benchmarks/v170_windows_benchmark.md) *(latest)* | **`v1.7.0`** · Windows 11 `x64`, MSVC 19.51 & MinGW GCC 16.1 | 10K `TimerHeap` up to **`8.356 Mops/s`** (`P50 = 0.10 µs`); Win32 UDP GSO/GRO live (`has_gso=true`, `has_gro=true`, `512` segs); `execution/core.hpp` **`-35.5%`** compile time; `ShardedByteCache` T8 **`83.42 Mops/s`**; `ByteGate` T1 **`27.22 Mops/s`**; Win32 Job Object **7/7 PASS** |
| [`v140_linux_soak_and_perf.md`](docs/benchmarks/v140_linux_soak_and_perf.md) | **`v1.4.0`** · Linux `6.18.65 x86_64`, GCC 13.3 | **600 s** soak (`0.0000%` RSS drift, `246.4M+` ops); persistent `EPOLLET` **`-100%`** steady `epoll_ctl`; 16 MiB `ShmSlabPool` P50 **`0.532 µs`** (**`14,867 GiB/s`**); 64-Ring `IORING_OP_FUTEX_WAIT` P50 **`24.2 µs`**; `FIXED_BUF + SEND_ZC` **`2.04 GiB/s`** |
| [`v130_linux_benchmark.md`](docs/benchmarks/v130_linux_benchmark.md) | **`v1.3.0`** · Linux `x86_64`, GCC 13.3 & Rust | `slc_gate_release_batch(32)` **`4.68×`** tput / **`14.0×`** lower P99 (`88.76 Mops/s`); `LiveTraceAnalyzer<1024>` **`31.65M ev/s`**; split headers **`-35.2%`** compile time; `sluice-tower` **`2.37×`** lower Fast P99 |
| [`v120_linux_benchmark.md`](docs/benchmarks/v120_linux_benchmark.md) | **`v1.2.0`** · Linux `x86_64`, C++/Rust/Python | `ShardedByteCache` **`2.21×–2.39×`**; 2-process 64K `ShmRing` C++ **`190.4 GiB/s`** / Rust **`82.95 GiB/s`** / Python **`26.64 GiB/s`** |
| [`v111_perf_diagnosis.md`](docs/benchmarks/v111_perf_diagnosis.md) | **`v1.1.1`** · Linux `x86_64` | `post_batch` **`14.66×`**, `complete_batch` **`1.62×`**, `7.32×` lower Short P99 at `25%` fast reserve |
| [`v100_linux_benchmark.md`](docs/benchmarks/v100_linux_benchmark.md) | **`v1.0.0` GA** · Linux `x86_64` | `ByteGate` fast path **`13.12 Mops/s`** (`P50 = 102 ns`), `post_node` **`63 ns`** (`0/0` malloc), `synthetic_doc_bench` Short Ready P99 **`-73.8%`** |
| [`v170_macos_arm64_benchmark.md`](docs/benchmarks/v170_macos_arm64_benchmark.md) | `v1.7.0` · macOS `arm64` *(RC template)* | Reproducible command sheet & pending real-machine macOS RC backfill (historical Windows `v0.12.0` baseline retained in [`v012_windows_benchmark.md`](docs/benchmarks/v012_windows_benchmark.md)) |

Real-world 48-task / 610-page document-conversion results (`-93.6%` Short E2E P99, `+8.0%` throughput, `-29.1%` Peak RSS) and self-contained benchmark reproduction commands live in [Architecture & ABI Stability Guide §6](docs/architecture_and_abi_stability.md#6-benchmarks--real-world-end-to-end-evaluation).

---

## ABI Stability, Binary Hygiene & Verification

- **Drop-in `SOVERSION 1` forward compatibility**: Binaries linked against `SLUICE_1.0..1.9` run unmodified (`LD_BIND_NOW=1`) against `SLUICE_1.10` (`libsluice.so.1` / `MACHO_CURRENT_VERSION 1.10.0`). On Windows, MSVC `sluice.dll` / MinGW `libsluice.dll` use the exact 102-symbol `cmake/sluice.def`, exporting strictly the 102 C99 `slc_*` symbols defined in `cmake/sluice.def` (zero C++ or test-hook exports).
- **ELF & ABI verification**: `tests/scripts/audit_symbols.sh` verifies `SLUICE_1.0` (38) + `SLUICE_1.1` (5) + `SLUICE_1.2` (3) + `SLUICE_1.3` (18) + `SLUICE_1.4` (7) + `SLUICE_1.5` (9) + `SLUICE_1.6` (3) + `SLUICE_1.7` (10) + `SLUICE_1.8` (2) + `SLUICE_1.9` (5) + `SLUICE_1.10` (2) = **102** ELF symbol exports, zero third-party `DT_NEEDED`, `-Wl,-z,nodelete`, and Debian Bullseye symbol ceilings (`--release-profile bullseye`), paired with `tests/scripts/check_abidiff.sh`, `tests/scripts/test_abi_1_0_compat.sh` (including the offline 102-symbol ELF bucket verifier), and `tests/scripts/check_cxx_includes.py` (**34/34** headers: 32 core + 2 opt-in exception).
- **Formal verification**: **24** exhaustive BFS model checkers (**9** core + **15** module across `formal/` and `modules/*/formal/`, each with `--self-test` / `--run-self-test`) plus **11** dual-mode libFuzzer targets. Full verification commands and suite catalog are documented in [Architecture & ABI Stability Guide §4](docs/architecture_and_abi_stability.md#4-formal-verification--deterministic-fuzz-stack).

---

## Community & License

- [Contributing Guidelines](CONTRIBUTING.md) · [Security Policy](SECURITY.md) · [Code of Conduct](CODE_OF_CONDUCT.md)
- MIT License — see [LICENSE](LICENSE).
