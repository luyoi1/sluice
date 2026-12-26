# Changelog

All notable changes to this project will be documented in this file.

The format is based on [Keep a Changelog](https://keepachangelog.com/en/1.1.0/),
and this project adheres to [Semantic Versioning](https://semver.org/spec/v2.0.0.html).

## [Unreleased]

## [1.7.0] - 2026-12-26

Zero-ABI P2300 execution header split, Core `TimerHeap` lock contention elimination, Linux `io_uring` deepening + cross-platform UDP GSO/GRO, fail-closed bounded HTTP `POST`, 16/16 Perfetto + 13-probe zero-semaphore USDT, and Python/Rust parity release on **`SOVERSION 1`** (**strict 0-Core-ABI**: `SLUICE_1.10`, **102** Core C99 exports unchanged, `MACHO_CURRENT_VERSION 1.10.0`; **strict 0-IPC-ABI**: isolated `libsluice_ipc 1.2`, **41** C99 exports unchanged, `MACHO_CURRENT_VERSION 1.2.0`).

### Added & Hardened
- **P2300 Execution 6-Subheader DAG Split & `MicroScheduler` Extensions (`include/sluice/execution/`, `modules/micro`, `cxx_modules/`, `.github/workflows/ci.yml`)**:
  - Split monolithic `<sluice/execution.hpp>` into 6 strictly acyclic, zero-`<optional>`, zero-`<coroutine>`, `-fno-exceptions -fno-rtti` subheaders (`core.hpp`, `cq_dispatcher.hpp`, `senders.hpp`, `combinators.hpp`, `scope.hpp`, `algorithms.hpp`; total checked headers **28 → 34**: 32 core + 2 opt-in exception) with a 25-line backward-compatible umbrella `<sluice/execution.hpp>` and narrowed `<sluice/execution_coro.hpp>` / `<sluice/micro/execution_scheduler.hpp>` to depend only on `<sluice/execution/core.hpp>`.
  - Added `read_env(query)` and lightweight `sender_adaptor_closure` (`operator|`) in `execution/core.hpp`, pipelined `operator| micro_bulk<MaxShards>(shape, fn)` with per-iteration cooperative `stop_requested()` cancellation, and zero-extra-thread `MicroScheduler::schedule_after` / `schedule_at` reusing Core `slc_timer_arm_op`.
  - Wired 40-hex SHA-pinned `linux-stdexec-interop` CI job testing `NVIDIA/stdexec` interop under both `-fno-exceptions -fno-rtti` and exceptions-enabled builds.
- **Core `TimerHeap` / `timer_op_mu_` 0-ABI Lock Optimization (`src/core/timer_heap.{h,cc}`, `src/core/priority_pool.cc`, `formal/check_timer_heap.py`)**:
  - Guarded `timer_arm_op()` and `cancel_timer_op_from_api()` to invoke `TimerHeap::upsert_target_ns_nonblocking` only on strict min-deadline transitions (skipping `timer_heap_.mu_` on non-min inserts and equal-deadline ties while keeping `on_timer_op_deadline()` unconditionally re-armed).
  - Added `TimerHeap::cancel_waiters_` under `TimerHeap::mu_` to skip idle `cancel_cv_.notify_all()` broadcasts when no thread is waiting on `firing_id_`/`firing_target_`.
  - Expanded `formal/check_timer_heap.py` with `S8_timer_op_min_guard_and_equal_dl` and **23/23** caught mutations plus `benchmarks/v170_timer_10k_bench.cc`.
- **Linux `io_uring` Deepening, Zero-Coupling `ShmShardedNetBridge<N>`, & Cross-Platform UDP GSO/GRO (`modules/net`, `modules/ipc`, `cxx_modules/`)**:
  - Implemented strict 3-tier Linux `io_uring` probe fallback (`DEFER_TASKRUN` → mutually-exclusive `COOP_TASKRUN | TASKRUN_FLAG` → legacy `CLAMP`) with `SLUICE_NET_URING_DISABLE_DEFER` / `SLUICE_NET_URING_FORCE_LEGACY` overrides.
  - Added read-side zero-copy `IORING_OP_READ_FIXED` (`ReadFixedAwaiter` / `async_read_fixed()` with overflow-safe registered-buffer bounds validation and transparent fallback) and UDP `IORING_OP_RECVMSG | IORING_RECV_MULTISHOT` + `PBUF_RING` (`UdpPbufRecvAwaiter` / `async_recv_udp_pbuf()` with `MSG_TRUNC` detection, `-ENOBUFS` lazy rearm, `-EOPNOTSUPP` fallback, and 0 pbuf leak verified by `check_net_op_lifecycle.py` **56/56** mutations).
  - Added header-only, zero-link-coupling `ShmShardedNetBridge<NumShards>` in `<sluice/ipc/ring_net_bridge.hpp>` (0 `#include <sluice/net/...>`, 0 `Sluice::ipc → Sluice::net` link edge) supporting dead-shard skipping and batch `IORING_OP_FUTEX_WAIT` / `IpcWakeChannel` fallback.
  - Added cross-platform runtime-probed UDP GSO/GRO (`UdpGsoGroCapabilities`, `send_udp_gso_nonblock`, `recv_udp_gro_nonblock`) with Win32 `InitOnceExecuteOnce` + `WSASendMsg`/`WSARecvMsg` + MinGW `#ifndef` macro guards, Linux `UDP_SEGMENT`/`UDP_GRO`, and macOS/BSD graceful single-datagram fallback.
- **Fail-Closed Bounded HTTP `POST` & Anti-Smuggling Hardening (`modules/net/include/sluice/net/http.hpp`, `modules/net/fuzz/fuzz_http_framed_parser.cc`)**:
  - Extended `HttpMethod::post`, `HttpParseStatus::payload_too_large` (`413`), `HttpRequestView::{has_content_length,content_length,body}`, and `HttpServerConfig::{max_body_bytes = 0u, body_timeout_ms = 5000u}` (fail-closed by default; `MetricsHealthRouter` preserves `405` on non-`GET`/`HEAD`).
  - Hard-rejected `Transfer-Encoding`, duplicate `Content-Length` (including `0+0`), any `Expect` (`100-continue`), non-decimal/overflow `Content-Length`, and `GET`/`HEAD` bodies (with 400 smuggling precedence over 413); added zero-heap caller-provided `body_slot`, monotonic total-budget `body_timeout_ms` Slowloris defense, and keep-alive pipeline `header_bytes + content_length` split.
- **Telemetry 16/16 Perfetto Alignment & 13 Zero-Semaphore Module USDT Probes (`modules/telemetry`, `modules/coro_ext`, `modules/ipc`, `modules/net`, `tools/ebpf/`)**:
  - Aligned both `PftraceStreamWriter` (zero-heap bounded) and `PftraceBuilder` to cover all **16/16** `module_snapshots.hpp` primitives (`logical_tid()` compact `1..22`).
  - Added 4 self-contained, include-order-independent, `Semaphore: 0x0` module USDT probes (`sluice_coro_ext:{channel_full_reject,scope_cancel_cascade}`, `sluice_ipc:ring_peer_dead`, `sluice_net:tcp_pool_exhausted`; total module probes **9 → 13**) and synchronized `tools/ebpf/{module_diag.bt,uring_enobufs.bt,check_ebpf_probes.py}` and `check_module_usdt_binary.py`.
- **Python & Rust Parity + Release/Nix Operations (`bindings/python/`, `bindings/rust/`, `.github/workflows/release.yml`, `flake.nix`)**:
  - Python: added `CircuitBreaker` slow-call tracking, `HedgeController`, `AdaptiveLaneController`, `AdaptiveGateController` (`_control_ext`), pure-C `ShmBroadcastHub` (`_ipc_ext`, 0-IPC-ABI), full 16/16 snapshot export in `_telemetry_ext` (Prometheus/OTLP/Perfetto), and `bindings/python/sluice/asyncio.pyi` (`mypy --strict` Linux & Win32 clean).
  - Rust: removed all 8 `S: Service + Clone` bounds in `sluice-tower`, added `TrackedBody::shrink()` / `shrink_pinned()`, added pure-Rust 0-dep `ShmBroadcastHub<N>` in `sluice-ipc`, and refreshed `bindings/rust/Cargo.lock` (upgrading dev-dep `axum` to `0.8` while preserving 0 runtime deps and 0 `tokio` under `--no-default-features`).
  - Release & Benchmarks: expanded `.github/workflows/release.yml` to 4 platforms (`linux-aarch64` + full 6 opt-in modules, 100% 40-hex SHA-pinned), refreshed `flake.nix` / `packaging/nix/flake.nix` to `nixos-25.05`, and added `benchmarks/scripts/run_v170_benchmarks.py` plus `docs/benchmarks/v170_{linux,macos_arm64,windows}_benchmark.md`.

## [1.6.0] - 2026-12-26

Cross-platform parity, `libsluice_ipc` `SOVERSION 1` closure, zero-allocation TCP connection pooling, and formal verification expansion release on **`SOVERSION 1`** (**strict 0-Core-ABI**: `SLUICE_1.10`, **102** Core C99 exports unchanged, `MACHO_CURRENT_VERSION 1.10.0`; **strict 0-IPC-ABI**: isolated `libsluice_ipc 1.2`, **41** C99 exports unchanged, now with `SOVERSION 1`).

### Added & Hardened
- **IPC `SOVERSION 1` & Cross-Platform Cross-Process Wake (`modules/ipc`, `bindings/rust/sluice-ipc`)**:
  - Added `VERSION ${PROJECT_VERSION}`, `SOVERSION 1`, `MACHO_COMPATIBILITY_VERSION 1.0.0`, and `MACHO_CURRENT_VERSION 1.2.0` to `libsluice_ipc` (`libsluice_ipc.so.1` / `@rpath/libsluice_ipc.1.dylib`), closing the pre-GA SONAME gap with 0 symbol changes.
  - Implemented byte-for-byte cross-platform `ShmRing` wakeup parity across C++ and pure-Rust `sluice-ipc` (0 wire-format changes, 0 hidden threads, 0 new crates): macOS 14.4+ shared futex via `dlsym` (`os_sync_wait_on_address_with_timeout` / `os_sync_wake_by_address_any` with `OS_SYNC_WAIT_ON_ADDRESS_SHARED`, transparent `< 14.4` fallback) and Windows named auto-reset `CreateEventW` (`Local\<trimmed>.{prod,cons}`) + Dekker waiter-bit.
  - Added bidirectional `ShmRing::is_writable_or_closed()` + `ShmRingNetBridge::arm_writable_wait()`, lifted `#[cfg(unix)]` across `sluice-ipc` (adding pure-FFI Win32 `ShmRegion`, `Win32WakeEvent`, `PeerLivenessProbe`, `IPC_FLAG_URING_FUTEX`, and Win32 C++ <-> Rust named-SHM interop in `run_trilang_interop.py`), and expanded `check_ipc_ring.py` to **29/29** mutations.
- **Async Net Parity & Zero-Alloc `TcpConnectionPool` (`modules/net`, `cxx_modules/sluice_net.cppm`)**:
  - Replaced Win32 IOCP `O(max_fds)` `wait_writable` scan with a preallocated `O(active)` dense swap-remove table (`iocp_reactor.cc`), and upgraded macOS `kqueue` to persistent `EV_CLEAR` with edge caching, `EV_EOF` drain-before-EOF, and `NetLoopStats::kevent_changelist_ops` (`check_net_op_lifecycle.py` Model E, **50/50** mutations).
  - Added cross-platform `SO_KEEPALIVE` (`TcpKeepaliveConfig`, Linux/macOS `setsockopt`, Windows 10 1709+ `setsockopt` with `SIO_KEEPALIVE_VALS` fallback), `probe_peer_closed()` (`MSG_PEEK`), and zero-allocation `TcpConnectionPool<MaxConns>` integrating `DrainCoordinator`, `ByteGate`, generational ABA handles, and stale-peer eviction, verified by new BFS checker `check_net_tcp_pool.py` (**8/8** mutations).
- **MicroPool NUMA-Local Wakeup & Win32 >64-Core Processor Groups (`modules/micro`)**:
  - Added Win32 `GetLogicalProcessorInformationEx` (`RelationGroup` + `RelationNumaNodeEx`/`RelationNumaNode`) topology parsing and `SetThreadGroupAffinity` pinning for >64-core systems, NUMA-local-first worker wakeup & overflow preference behind `SLUICE_MICRO_UNLIKELY(node_count > 1)`, and `check_micro_pool_park.py` Scenario 5 (**14/14** mutations).
- **Control Formal BFS Closure & `coro_ext` Ergonomics (`modules/control`, `modules/coro_ext`, `cxx_modules/sluice_coro_ext.cppm`)**:
  - Added 3 new exhaustive BFS model checkers in `modules/control/formal/` (`check_control_tenant_quota.py`, `check_control_codel.py`, `check_control_fair_quota.py`), expanding the repository formal suite to **24** exhaustive BFS checkers (**9** core + **15** module).
  - Added zero-heap fail-fast `BoundedAsyncErrScope<MaxInflight>` (deadlock-free permit cancellation on first error) and rvalue-safe chained stream `operator|` (`detail::UpstreamHolder<Upstream>`).
- **Rust 0-`tokio` `sluice-tower`, `sleep_until_ns()`, Telemetry & C++20 External Modules (`bindings/rust/`, `modules/telemetry/`, `cxx_modules/`, `tests/scripts/`)**:
  - Decoupled `sluice-tower` `[dependencies]` from `tokio` (0 `tokio` under `--no-default-features`, 0 `Cargo.lock` external crate changes) and added `sleep_until_ns()` (`SLC_TIMER_ARM_ABSOLUTE_NS`) to `CqDriver` and `LocalCqDriver`.
  - Wired `TaskGroupSnapshot` end-to-end into `TelemetrySnapshot`, Prometheus, OTLP JSON/Protobuf, and `sluice_telemetry.cppm` (`to_task_group_snapshot`), and aligned `tools/ebpf/check_ebpf_probes.py` docstrings (9 module probes, 4 `.bt` scripts).
  - Fixed external `find_package` C++20 Named Modules installation with per-export-set `CXX_MODULES_DIRECTORY` subdirectories (`CMake >= 3.28`), added default-safe MinGW-w64 `.gcm` module skip guard (`SLUICE_CXX_MODULES_ALLOW_MINGW`), and made `tests/scripts/check_abidiff.sh` architecture-aware (`x86_64` / `aarch64`).
  - Removed deprecated in-tree Zig/Go binding plans from `docs/research/v1_0_and_beyond_roadmap.md` (explicit permanent non-goals) and synced all canonical release versions and documentation metrics to `v1.6.0`.

## [1.5.0] - 2026-12-26

Data-plane completion and offline ecosystem readiness release on **`SOVERSION 1`** (**strict 0-Core-ABI**: `SLUICE_1.10`, **102** Core C99 exports unchanged, `MACHO_CURRENT_VERSION 1.10.0`; isolated **`libsluice_ipc 1.2`**, **41** C99 exports, +2 strictly additive symbols with zero shared-memory wire-format changes).

### Added & Hardened
- **Isolated `libsluice_ipc 1.2` (+2 symbols, 41 total) & Multi-Consumer Broadcast (`modules/ipc`)**:
  - Added `slc_ipc_slab_try_alloc_owned` and `slc_ipc_slab_reclaim_owner` (`SLC_IPC_ABI_VERSION_1_2 = 0x00010200u`) with fine-grained 8-bit `owner_id` (`0..255`) slot tagging and targeted dead-worker reclamation (0 shared-memory header/slot wire changes; backward compatible with `PeerRole` helpers).
  - Added header-only 1-to-N zero-copy `ShmBroadcastHub<N>` (`<sluice/ipc/broadcast_hub.hpp>`, reserve-before-retain reference conservation with `BroadcastPolicy::skip_busy` / `BroadcastPolicy::all_or_nothing` policies) and expanded `modules/ipc/formal/check_ipc_ring.py` Model F to **25/25** mutations (adding `slab_reclaim_wrong_owner` and `slab_broadcast_ref_leak`).
- **Telemetry, `sluice_micro` USDT & eBPF (`modules/telemetry`, `modules/micro`, `tools/ebpf/`)**:
  - Completed Prometheus & OTLP snapshot/export coverage for 5 additional primitives (`TenantConcurrencyQuota`, `PriorityLoadShedder`, `CommitterIngressController`, `ShmSlabPool`, `WeightedFairQuota`), added monotonic-to-wall-clock helper `otlp_wall_clock_offset_ns()`, added 2 zero-global `sluice_micro` USDT probes (module probes **7 → 9**, self-contained even when `SLUICE_BUILD_MODULE_TELEMETRY=OFF`), and added `tools/ebpf/module_diag.bt` (9/9 module probes aligned in `check_ebpf_probes.py`).
- **Rust Runtime-Agnostic `CqDriver` & `!Send` `LocalCqReactor` (`bindings/rust/`)**:
  - Decoupled `CqDriver` from `tokio` via zero-dependency `cq_driver.rs` (`AsyncSignal` + `poll_fn`), keeping 100% source-compatible `TokioCqDriver` / `TokioOwned*` aliases while enabling `--no-default-features` builds with **0 `tokio` dependency** (`cargo tree` verified).
  - Added zero-`Box::pin` `ReactorWakeFd::poll_readable` fast path, thread-per-core `!Send` `LocalCqReactor` / `LocalCqDriver`, pure-`std` `examples/custom_reactor_poll.rs`, and `owner_id` multi-worker slab reclamation in `sluice-ipc`.
- **Python Data-Plane Expansion (`bindings/python/`)**:
  - Added pure-C11 multi-dimensional zero-copy DLPack (`SlabBuffer.tensor_view(dtype, shape, strides)` and keyword-extended `__dlpack__`, 13 dtypes including `bfloat16`/`bool`, up to 8D with alignment/overflow/bounds validation), `ShmSlabPool.try_alloc_owned` / `reclaim_owner` (`ipc_abi_version() == 0x00010200`), pure-C11 `ShmShardedChannel`, `_telemetry_ext.HdrHistogram` + `otlp_wall_clock_offset_ns()`, full `AnyioCompletionQueue` parity (`sleep_ms`, `sleep_until_ns`, `wait_group_drained`, `watch_committer_window`) + `AnyioShmRing`, and unified PEP 803/793 `PyModExport_` `abi3t` guards across all 4 extensions.
- **C++20 Named Modules Full Sync (`cxx_modules/`, `.github/workflows/ci.yml`)**:
  - Synchronized all 6 opt-in module `.cppm` interfaces (`sluice.control`, `sluice.coro_ext`, `sluice.ipc`, `sluice.micro`, `sluice.net`, `sluice.telemetry`) with all `v1.4`–`v1.5` public types and functions, added zero-`#include` pure-`import` `tests/test_v150_cxx20_all_modules.cc` (verified under both exceptions ON and `-fno-exceptions -fno-rtti`), and wired the `cxx20-modules` Clang 18 CI job.
- **Dual-Library ABI Baselines & Offline Full-Ecosystem Packaging (`tests/abi/`, `tools/`, `.github/workflows/`)**:
  - Added machine-independent x86_64 `abidw` baselines `libsluice_1_10_x86_64.xml` (102 symbols) and `libsluice_ipc_1_2_x86_64.xml` (41 symbols) + `abidiff_ipc.supp`, extended `tests/scripts/check_abidiff.sh` with `--dual-gate` (`v1.0.0 GA --no-added-syms` + `SLUICE_1.10` exact lock) and `--ipc`, wired both gates into `ci.yml` and `mod-ipc.yml`, and added pure-stdlib `tools/verify_offline_packaging.py` (7/7 offline checks across Rust/Python/Nix/Conan/vcpkg/Homebrew/ABI).
- **5-Minute DX, Slim `README.md` & Offline Before/After Demos (`README.md`, `docs/guides/`, `examples/`)**:
  - Streamlined `README.md` to ~12 KB (`<= 18 KB`, zero unpublished 404 install commands) with lossless deep-dive migration to `docs/architecture_and_abi_stability.md`, added 3 five-minute quickstart guides (`quickstart_{cpp,python,rust}.md`), and added 3 offline `<= 120`-line Before/After backpressure demos (`demo_before_after_cpp.cc`, `demo_before_after_python.py`, `demo_before_after_axum.rs`).

## [1.4.1] - 2026-12-26

Zero-ABI hardening release on **`SOVERSION 1`** (`SLUICE_1.10`, **102** Core C99 exports unchanged, `MACHO_CURRENT_VERSION 1.10.0`; `libsluice_ipc` **1.1**, **39** C99 exports unchanged).

### Fixed & Hardened
- **`coro_ext × control` Interop & Include-Order-Independent USDT (`modules/coro_ext`, `modules/control`, `modules/ipc`, `modules/telemetry`)**:
  - Adapted both `with_circuit_breaker` overloads in `<sluice/coro_ext/resilience.hpp>` via zero-coupling C++20 `requires` detection to support native `sluice::control::CircuitBreaker` (`try_enter` + `record_success_with_duration` / `record_failure_with_duration`, activating `v1.4.0` slow-call tripping and RAII `BreakerPermit` abort on coroutine cancellation) while preserving backward compatibility with duck-typed breakers; added optional `record_latency` feedback to `hedged()` and cross-module `test_v141_coro_control_interop` (noexcept + `_exc`).
  - Eliminated the USDT header include-order trap across `circuit_breaker.hpp`, `priority_shedder.hpp`, and `shm_slab.hpp` with `#ifndef`-guarded self-contained `<sys/sdt.h>` macros in `control/detail.hpp` and `shm_slab.hpp` plus `#ifndef` guards in `telemetry/module_usdt.hpp`, `INTERFACE`/`PUBLIC` `SLUICE_ENABLE_USDT=1` propagation, and reverse-order / `TELEMETRY=OFF + USDT=ON` regression verification (`test_telemetry_usdt_order`).
- **Async Net `BioTransportAdapter` (`modules/net`)**:
  - Moved the 4 KiB `rx_stage` buffer from coroutine frames to member `rx_stage_[StageBytes]` (verified with `StageBytes = 4096` running inside a `1024 B`-slot `CoroFramePool` with zero heap fallback).
  - Implemented zero-extra-memory TLS record coalescing in `async_writev` / `async_writev_all` (zero-copy pass-through for single or `>= StageBytes` segments; coalescing small segments into `tx_stage_` with safe `want_write` refill).
  - Added optional OpenSSL `BIO_pair` HTTPS reference example (`modules/net/examples/net_openssl_bio_example.cc`, `PRIVATE` link only; zero `libssl`/`libcrypto` dependency in `libsluice` or `libsluice_net`).
- **Rust `sluice-tower` & Docs (`bindings/rust/`)**:
  - Added `.on_reject(f)` to `ByteGateLayer` and `TokenLaneLayer` (enabling `Service::Error = S::Error` / `Infallible` with `axum::Router::layer()`), opt-in `--features http-body` streaming `TrackedBody<B, G>` (`LeaseTrackedBody` / `PermitTrackedBody`) with `.track_response_body()` to hold leases/permits until stream end, error, or mid-stream drop, Rust 1.92+ `doc_cfg` compatibility across workspace crates, and synced `sluice`/`sluice-sys`/`sluice-tower` READMEs to `SLUICE_1.0..1.10` (102 symbols).
- **CI, Packaging, SBOM, Coverage & Docs (`.github/workflows/`, `bindings/python/`, `tools/`, `tests/scripts/`, `flake.nix`, `README.md`)**:
  - Pinned all 56 external GitHub Actions `uses:` across all workflows to verified commit SHAs, added `sluice-tower` to `publish-rust.yml` and `generate_sbom.py` (alongside `sluice-ipc`), upgraded `cibuildwheel` to `v4.4.0` and Python CI matrices to `3.12`–`3.14t` with all 4 extensions (`_sluice_ext`, `_ipc_ext`, `_control_ext`, `_telemetry_ext`) enabled and bundled (`libsluice` + `libsluice_ipc`).
  - Added `ipc` (with `Sluice::ipc` and `pkg-config sluice-ipc` compile/link/run consumer probes) to `test_install_package.sh` and enabled `run_install_check: true` in `mod-ipc.yml`; added 6 v1.2+ Core tests to `tools/run_coverage.sh`; promoted `flake.nix` to the repository root with `check_doc_metrics.py` version verification; replaced unpublished registry install commands in `README.md` with verified source/local recipes and updated `bindings/python/README.md`.

## [1.4.0] - 2026-12-25

Strictly additive `v1.4.0` release on **`SOVERSION 1`** (`SLUICE_1.10`, **102** Core C99 exports unchanged, `MACHO_CURRENT_VERSION 1.10.0`; `libsluice_ipc` **1.1** with **39** C99 exports, +10 additive symbols).

### Added
- **Networking (`modules/net`)**: Added `IORING_OP_FUTEX_WAIT` wakeup bridge, zero-dep Memory-BIO `BioTransportAdapter` (`<sluice/net/bio_transport.hpp>`), `BasicHttpEndpointServer<Stream>` (`HttpEndpointServer` alias for `StreamSocket`), `IORING_REGISTER_BUFFERS` (`FIXED_BUF`) + `SEND_ZC`, persistent `EPOLLET` fast path, and UDP batching (`recvmmsg`/`sendmmsg`).
- **IPC (`modules/ipc`, `libsluice_ipc 1.1`, 39 C99 symbols)**: Added zero-copy `ShmSlabPool`, `ShmCreditLedger`, `ShmShardedChannel`, `NativeWakeEvent`, and `ShmRingNetBridge` (`IORING_OP_FUTEX_WAIT`), plus 10 additive C99 symbols (`SLC_IPC_ABI_VERSION_1_1`).
- **Micro & Coro Extensions (`modules/micro`, `modules/coro_ext`, `modules/control`)**: Added NUMA-local work-stealing, P2300 `MicroScheduler`, telemetry histogram adapter, `BroadcastChannel`, `Oneshot`, `AsyncErrScope`, `BoundedAsyncScope` (with BFS checker; **20** formal BFS checkers total), and `CircuitBreaker` slow-call threshold + HalfOpen warmup ramp.
- **Telemetry & eBPF (`modules/telemetry`, `tools/ebpf/`)**: Added 7 opt-in zero-global module USDT probes (`11` Core + `7` module probes) and eBPF diagnostic scripts (`check_ebpf_probes.py`).
- **Python & Rust Bindings (`bindings/python/`, `bindings/rust/`)**: Added Python `ShmSlabPool` DLPack/Arrow bindings, `anyio` adapter, PEP 734 subinterpreter example, and Python 3.15 `abi3t` conditional guard; added Rust runtime-agnostic `CqReactor` trait and `ShmSlabPool`/`ShmShardedChannel` in `sluice-ipc`.
- **Cross-Platform Stabilization**: Fixed macOS `arm64` `shm_open` variadic FFI ABI in `sluice-ipc`, `SluiceModuleTargets-*.cmake` export isolation for C++20 named modules, Win32 x86 `slc_op_storage_t` 8-byte stack alignment, and Bazel/Homebrew `v1.4.0` manifests.

## [1.3.0] - 2026-12-25

Strictly additive `v1.3.0` release on **`SOVERSION 1`** introducing **`SLUICE_1.10`** (+2 symbols, **102** total Core exports, `MACHO_CURRENT_VERSION 1.10.0`; `libsluice_ipc 1.0`, **29** symbols).

### Added
- **Core `SLUICE_1.10` ABI (+2 symbols, 102 total)**: Added `slc_gate_release_batch` and `slc_lane_release_permit_batch` for amortized batch resource release, lock-free Seqlock overwrite-oldest flight-recorder `TraceRing`, and `SLUICE_1.9 -> 1.10` compatibility gate.
- **C++ Header Split & Opt-In C++20 Named Modules (`cxx_modules/`)**: Split `coro` and `asio` headers into modular sub-headers (**28** checked C++ headers), added `execution_coro.hpp` bridge, `SLUICE_1.10` C++ wrappers, and opt-in C++20 Named Modules (`-DSLUICE_BUILD_CXX_MODULES=ON`).
- **Module & Binding Expansions**:
  - `modules/micro`: Batch-release `ShardedByteCache` leases via `slc_gate_release_batch`.
  - `modules/control`: Added `PidPolicy`, `CommitterIngressController`, `PriorityLoadShedder`, `TenantConcurrencyQuota`, and `try_acquire_ex`.
  - `modules/coro_ext`: Added resilience combinators, concurrent stream buffers, `select` bridges, and BFS checker (**19** BFS checkers).
  - `modules/telemetry`: Added zero-alloc `LiveTraceAnalyzer` and flight-recorder OTLP/Perfetto exponential histograms.
  - `bindings/rust/` & `bindings/python/`: Bound `SLUICE_1.10` batch release & flight recorder; added `sluice-tower` middleware crate and Python `LiveTraceAnalyzer`/v1.3 control bindings.

## [1.2.0] - 2026-12-25

Zero-Core-ABI-change (`SLUICE_1.9`, 100 Core exports) release introducing `libsluice_ipc 1.0` (29 C99 symbols), pure-Rust `sluice-ipc`, pure-C11 Python `_ipc_ext`, and package-manager manifests.

### Added
- **`libsluice_ipc 1.0` & 3-Language Interop (`modules/ipc`, `bindings/{python,rust}/`)**: Added 29-symbol C99 facade (`ipc_c.h`), `pad3` OS peer liveness (`PeerLivenessProbe`), 48B `ShmHandshake`, `IpcWakeChannel`, Anti-HOL pump, pure-Rust `sluice-ipc` crate, pure-C11 Python `_ipc_ext` with zero-dep Arrow/DLPack support, Net×IPC Seam 2 integration test, and C++/Python/Rust 3-language zero-copy interop suite.
- **Core, Micro & Net Performance**: Split CQ Zone 1 cache lines, lock-free open `GroupCore` finish, `>1024` CPU affinity, slot `TaskNode` cache; `MicroPool` Park/Wake BFS, sharded `api_state`, cgroup quota, `BoundedSpscQueue`; `UdsStream` `SCM_RIGHTS` fd passing, 65535 multishot slots, `REGISTER_RING_FDS`, and native `io_uring` `writev`.
- **Rust & Packaging**: Added `'static` `OwnedLease`/`OwnedPermit`/`OpAttrs` in `sluice`; added Bazel (`BUILD.bazel`/`MODULE.bazel`), Nix flake, Homebrew formula, and PyPI/crates.io OIDC workflows.

## [1.1.1] - 2026-12-25

Zero-ABI hardening release (`SLUICE_1.9`, 100 exports) focused on performance, formal verification, fuzzing, and operational readiness.

### Fixed & Hardened
- **Core, IPC & Net**: O(1) committer active watch lists, lock-free track/timer quiesce, Win32 `ResetEvent`, `SLUICE_1.9` fuzz/OOM tests; dropped redundant SPSC RMWs in `ShmRing`, added `reserve_leased`, Dekker BFS, and `fuzz_shm_ring_untrusted`; completed `WriteZcAwaiter` timeout/env contract and Multishot/`SEND_ZC` BFS.
- **C++, Python, Rust & Ops**: Hardened P2300R10 execution interop, Win32 relay `WAIT_FAILED`/drain handling, Rust `GateAcquireFuture` re-poll and vendored cross-compile forwarding; added CycloneDX SBOM generator (`tools/generate_sbom.py`), `mod-ipc`/release/scorecard workflows, and component selection/troubleshooting guides.

## [1.1.0] - 2026-12-25

Strictly additive `v1.1.0` release on **`SOVERSION 1`** (`SLUICE_1.9`, **100** exported C99 symbols, `MACHO_CURRENT_VERSION 1.9.0`, `MACHO_COMPATIBILITY_VERSION 1.0.0`; zero breaking changes against the frozen `v1.0.0` GA `libabigail` baseline).

### Added
- **Wave 1 — Core `SLUICE_1.9` ABI (+5 symbols, 100 total), Modern `io_uring`, MicroPool Idle-First & Win32 High-Res Timer**:
  - **Multi-Slot Generational Window Watch (`SLUICE_1.9`)**: Added `slc_committer_watch_window_ex` and `slc_committer_cancel_window_watch` (`slc_window_watch_token_t`, `SLC_COMMITTER_WATCH_NEXT_ADVANCE`, `slc_committer_options_t::max_window_watches` with 16 zero-alloc inline slots up to 4096 preallocated), ABA-safe token cancellation, and C++17/20 `OrderedCommitter::{watch_window_ex,cancel_window_watch}` wrappers.
  - **Exact Non-Terminal CQ Quiesce (`SLUICE_1.9`)**: Added `slc_cq_close_and_quiesce` and C++ `CompletionQueue::close_and_quiesce()`, integrated into `basic_cq_asio_bridge::async_close_and_quiesce()` via `if constexpr (!DoFinalize)` (zero `SLUICE_1.9` symbol creep on `async_shutdown()` / `SLUICE_1.0..1.3` paths).
  - **Preallocated Cancel Groups & Batched Submission (`SLUICE_1.9`)**: Added `max_cancel_groups` tail extensions on `slc_gate_options_t` (72B) and `slc_lane_options_t` (48B/44B), `slc_engine_post_batch` (`slc_engine_batch_item_t`) with amortized lock & wakeup, and `slc_committer_complete_batch` (`slc_committer_batch_item_t`).
  - **Win32 High-Resolution `TimerHeap`**: Added `CREATE_WAITABLE_TIMER_HIGH_RESOLUTION` + `WaitForMultipleObjects` wait path on Windows 10 1803+ with automatic fallback.
  - **Modern Linux `io_uring` (`modules/net`)**: Enabled `IORING_SETUP_SINGLE_ISSUER | DEFER_TASKRUN | R_DISABLED` deferred ring enable, zero-`eventfd` `IORING_REGISTER_SEND_MSG_RING` cross-thread wakeup with Dekker handshake, and `IORING_REGISTER_FILES` 1:1 fixed-file slot sync.
  - **`modules/micro` Idle-First Posting & Win32 Benchmarks**: Added Idle-First direct wakeup posting in `MicroPool` and fixed Win32 RSS/topology reporting in benchmarks.
- **Wave 2 — C++26 `stdexec` Interop & Rust/Python `SLUICE_1.9` Bindings**:
  - **`Sluice::execution` (`SLUICE_EXEC_STD_INTEROP`)**: Added dual-mode NVIDIA `stdexec` / C++26 `std::execution` interoperability in `include/sluice/execution.hpp`.
  - **Rust Binding (`bindings/rust/`)**: Upgraded `sluice-sys` and `sluice` to all 100 `SLUICE_1.9` symbols, added `TokioCqDriver` watch/drained support and FFI microbenchmarks.
  - **Python Binding (`bindings/python/`)**: Added `SLUICE_1.9` C11 support, Win32 shared CQ relay, and opt-in `sluice._control_ext` & `sluice._telemetry_ext` extensions.
- **Wave 3 — New Opt-In `modules/ipc` (6th Module), AI Streaming Gateway Demo & Cross-Library Benchmarks**:
  - **`modules/ipc` (`Sluice::ipc`, `-DSLUICE_BUILD_MODULE_IPC=ON`, default `OFF`)**: Zero-dependency cross-process shared-memory `ShmRegion`, 256B cache-line-isolated `ShmRing` (`kFrameFlagSkipWrap`, untrusted header validation, optional Linux futex wake), `IpcGateBridge`, `modules/ipc/formal/check_ipc_ring.py`, real `fork()` multi-process chaos tests, and `ipc_ring_bench`.
  - **AI Streaming Gateway Showcase (`examples/ai_streaming_gateway_demo.cc`)**: End-to-end demo uniting `ByteGate`, Token-Mode `ResourceLane`, `Sluice::control`, `Sluice::ipc`, `SLUICE_1.9` `OrderedCommitter`, and `Sluice::telemetry`.
  - **Isolated Cross-Library Benchmark Suite (`benchmarks/cross_lib/` & `docs/benchmarks/v110_linux_benchmark.md`)**: Benchmarks comparing Sluice against Standalone Asio, Tokio, `libuv`, `NVIDIA/stdexec`, and Python `asyncio`.
- **Wave 4 — Opt-In Module Expansions, C++23 `std_compat`, & `io_uring` Multishot**:
  - **`modules/control`**: Added `CodelShedder`, `BackoffPolicy` / `HedgeController`, and `WeightedFairQuota`.
  - **`modules/coro_ext`**: Added zero-alloc `AsyncScope` (with `modules/coro_ext/formal/check_coro_scope_lifecycle.py`), `with_timeout` / `when_any`, and lazy `stream_ops`.
  - **`modules/telemetry`**: Added zero-alloc `HdrHistogram`, OTLP `ExponentialHistogram`, and expanded module snapshots.
  - **C++23 Compatibility (`include/sluice/cxx/std_compat.hpp`)**: Added C++23 `std::expected` / `std::span` interop, sender pipe operators (`|`), and C++23 test gates (**19** checked C++ headers: 17 core + 2 opt-in exception).
  - **`modules/net` `io_uring` Multishot**: Added `IORING_ACCEPT_MULTISHOT` and `IORING_RECV_MULTISHOT` with `PBUF_RING` (+16.3% 64 KiB throughput / -25.5% P99 latency).
  - **Formal BFS Suite**: Expanded to **17** exhaustive BFS model checkers (**9** core + **8** module, all with `--self-test`).

## [1.0.0] - 2026-12-24

General Availability (`v1.0.0`) release executing the planned one-time **`SOVERSION 0 -> 1`** cut while preserving the entire **`SLUICE_1.0..1.8`** C99 symbol version chain (95 exports unchanged) and `MACHO_COMPATIBILITY_VERSION 1.0.0` (`MACHO_CURRENT_VERSION 1.8.0`). All future `1.x` releases remain permanently on `SOVERSION 1` with strictly additive symbol versions (`SLUICE_1.9+`).

### Changed
- **GA ABI Freeze & `SOVERSION 0 -> 1` Cut**:
  - Bumped CMake project version, `SLC_VERSION_*` (`include/sluice/sluice_c.h`), `SLUICE_TELEMETRY_SCOPE_VERSION`, Rust workspace (`sluice-sys` & `sluice`), Python (`sluice-runtime`, classifier `Development Status :: 5 - Production/Stable`), Conan recipe, and vcpkg manifest to **`1.0.0`**.
  - Cut shared library `SOVERSION` from `0` to `1` (`libsluice.so.1` / `@rpath/libsluice.1.dylib`), keeping `SluiceConfigVersion.cmake` at `COMPATIBILITY SameMajorVersion` and zero structural ABI changes from `SLUICE_1.8`.
  - Froze permanent `v1.0.0` GA `libabigail` baseline `tests/abi/baseline/libsluice_1_0_ga_x86_64.xml` and pointed `tests/scripts/check_abidiff.sh` default comparison, `audit_symbols.sh`, `test_abi_1_0_compat.sh`, `test_install_package.sh`, and `.github/workflows/ci.yml` to `SOVERSION 1`.

### Added
- **Pre-`v1.0.0` Hardening Foundation (PR `#105`, 0-ABI)**:
  - **Core Refactoring & Timer Observability**: Added `TimerCore` / `TimerHeap` `TraceRing` events and 3 new Linux USDT probes (`sluice:timer_armed`, `sluice:timer_fired`, `sluice:timer_cancelled`; **10** `.note.stapsdt` probes total, zero writable `_semaphore` globals), factored shared core helpers (`src/core/internal_helpers.h`), split test hooks, and packed `OpState` to `240 B` (`<= 256 B`).
  - **Formal, OOM & Behavioral Fuzz Coverage**: Extended `formal/check_timer_heap.py` for `SLUICE_1.7` `UserTimer` / `UserTimerOp` (7 scenarios, **18/18** `--self-test` mutations), added deterministic `malloc` OOM fault-injection sweep `test_v013_oom_fault_injection` exercising all **26/26** `src/` `std::nothrow` sites (GCC & Clang `-O2`, 0 crashes / 0 leaks), and added behavioral fuzz targets (`test_fuzz_timer_core`, `test_fuzz_group_core`, `test_fuzz_priority_pool`).
  - **Rust, Modules, Packaging & Tooling Hardening**: Replaced Rust `OpFuture` `Drop` spin with `thread::park` + added `Engine::close()` and hardened Tokio CQ wake coalescing; hardened bounded `PftraceStreamWriter` (`FixedUuidCache`) and standalone `sluice-telemetry.pc`; added static `-DSLUICE_{MICRO,NET}_STATIC=1` macros and Windows `Libs.private` in `pkg-config`; hardened `modules/control` numeric/clock/wraparound edge cases + `test_control_properties{,_exc}`; added tuned `.clang-tidy` config and portable out-of-tree `tools/run_coverage.sh`.

### Fixed
- **`tools/run_coverage.sh` & `modules/control`**: Canonicalized `BUILD_DIR` and `REPO_ROOT` via `os.path.realpath` before the out-of-tree guard and documented the quiescent administrative reset contract on `CircuitBreaker::reset()`.

## [0.13.0] - 2026-12-23

Transitional stabilization release consolidating cross-platform Linux/Windows/macOS parity, Rust & Python bindings, performance improvements, and the additive `SLUICE_1.8` ABI ahead of the `v1.0.0` GA `SOVERSION 0 -> 1` cut (`SOVERSION 0` and `MACHO_COMPATIBILITY_VERSION 1.0.0` preserved; zero `SLUICE_1.0..1.7` ABI breakage).

### Added
- **`SLUICE_1.8` C99 ABI (+2 symbols, 95 total exports; `MACHO_CURRENT_VERSION 1.8.0`, `SOVERSION 0`, `SLC_VERSION_*` = `0.13.0`, Issue `#39`)**:
  - Added `slc_committer_watch_window` and `slc_committer_disarm_window_watch` (`SLC_CQ_EVENT_COMMITTER_WINDOW = 9u`) providing zero-polling, single-slot one-shot producer window-entry notification for `OrderedCommitter` (returns `SLC_OK` immediately with 0 CQ events when `target_ordinal` is already in window, `SLC_PENDING` when armed, `SLC_ERR_BUSY` on concurrent watch, and cleanly retires armed watches on `finish()`, fatal sink error, `request_close()`, or `destroy()`).
  - Added C++17/20 `WindowWatchStatus`, `OrderedCommitter::watch_window` / `disarm_window_watch`, `StreamingOrderedCommitter` / `TypedStreamingCommitter` wrappers (`include/sluice/cxx/{types,committer}.hpp`), expanded `formal/check_committer_lifecycle.py` (6 scenarios, 317,758 states, 15/15 `--self-test` mutations), froze `tests/abi/v1_7/sluice/sluice_c.h` + `tests/abi/baseline/libsluice_1_8_x86_64.xml`, expanded `test_abi_1_0_compat.sh` (Part 9 `SLUICE_1.7 -> 1.8`) and `fuzz_abi_negotiation.cc`, and added `test_v013_{c99_window_watch,abi_v17_compat,committer_window_watch}`.
- **Cross-Platform `modules/net` (`epoll`, `io_uring`, `kqueue`, `IOCP`, `WSAPoll`) & Graceful Drain**:
  - Landed Linux `epoll` (with `EPOLLONESHOT` persistent registration) and `io_uring` (with `O(1)` `IoOpNode::req_idx`, intrusive cancel-retry list, zero-copy `SEND_ZC`, `PBUF_RING` support, and `arm_op()` `!valid()` guard) plus Windows `IOCP` and `WSAPoll` reactor backends.
  - Added zero-allocation OS-header-free `DrainCoordinator` (`modules/net/include/sluice/net/drain.hpp`), drain-aware `/readyz` & `/healthz` in `MetricsHealthRouter`, `HttpEndpointServer::begin_drain()` (rejects new connections, forces `Connection: close` on in-flight responses, immediately cancels idle keep-alive waits via merged `CancelToken`), and `NetLoop::drain_until_idle()`.
- **`modules/control` × `modules/telemetry` Zero-Coupling Observability (`0.13.0`)**:
  - Added `GcraStats` / `GcraRateLimiter::stats()` and `AdaptiveControllerStats` / `Adaptive{Lane,Gate}Controller::stats()` in `modules/control`.
  - Wired `CircuitBreakerSnapshot`, `RetryBudgetSnapshot`, `GcraRateLimiterSnapshot`, and `AdaptiveControllerSnapshot` into `modules/telemetry` Prometheus Text v0.0.4, OTLP JSON/Protobuf (`SLUICE_TELEMETRY_SCOPE_VERSION = "0.13.0"`), and Perfetto `.pftrace` (`kVirtualPrimCircuitBreaker=131..kVirtualPrimAdaptiveCtrl=134`).
- **First-Class Rust Binding (`bindings/rust/`, `0.13.0`)**:
  - Shipped zero-dependency `sluice-sys` (all 95 C99 exports + compile-time golden layout assertions) and safe RAII `sluice` (`Pin<OpFuture>`, `OrderedCommitter` zero-copy `MANUAL_PULL`, `SLUICE_1.8` Lifetime-A/B/C safe `watch_window`/`disarm_window_watch`, cross-platform Tokio CQ driver with batch drain & fast-path try-acquire).
  - Added `crates.io` / `docs.rs` metadata, `DOCS_RS` handling in `sluice-sys/build.rs`, and opt-in `--features vendored` static CMake source build (zero extra Rust crate dependencies).
- **Python Binding Upgrades (`bindings/python/`, `0.13.0`)**:
  - Added C11 `TaskGroup` binding (`seal`, `request_cancel`, `report_error`, `min_error`, `wait_sync`, `notify_on_drained`, `stats`, `close`; 3.13t-safe, zero Python C-API on Sluice threads), optional `group=` on `ByteGate` & `ResourceLane`, `SLUICE_1.8` `OrderedCommitter.{watch_window,disarm_window_watch}`, `AsyncCompletionQueue.{wait_group_drained,wait_committer_window}`, PEP 561 `py.typed` + `_sluice_ext.pyi` typing stubs, MIT license metadata in `pyproject.toml`, and Windows ProactorEventLoop / wheel CI support.
- **Linux Opt-In USDT Probes, CI Governance (`#43`, `#44`, `#50`) & OSS Standards**:
  - Added opt-in Linux USDT control-plane probes (`-DSLUICE_ENABLE_USDT=ON`, default `OFF`) and cross-platform Windows benchmarks.
  - Wired `abigail-tools` + `tests/scripts/check_abidiff.sh` into `.github/workflows/ci.yml` (`#43`), updated `formal-and-hygiene` to run all **15** BFS checkers + `check_doc_metrics.py`, added soft-gated `.github/workflows/cflite.yml` (`if: vars.ENABLE_CFLITE == 'true'`, `#44`), and added Linux/macOS paths-triggered modular workflows (`_reusable-module-ci.yml`, `mod-{telemetry,micro,net,coro-ext,control}.yml`, `binding-{python,rust}.yml`, `#50`).
  - Added open-source governance files: `SECURITY.md`, `CONTRIBUTING.md`, `CODE_OF_CONDUCT.md`, `.github/ISSUE_TEMPLATE/{bug_report,feature_request}.md`, and `.github/PULL_REQUEST_TEMPLATE.md`.

### Performance
- **Lock-Free & Sharded Hot-Path Upgrades (PRs `#91`–`#98`)**:
  - Atomic fork-generation guard on `modules/micro` and `modules/net` hot paths (eliminating per-op `getpid()` syscalls).
  - Lock-free `TaskGroup` entry and atomic worker completion (`src/core/group_core.cc`).
  - Split waiter condition variables and coalesced drain broadcasts in `OrderedCommitter`.
  - 8-shard / 128-bucket `CoroCqDispatcher` with splitmix64 pointer hashing.
  - Interned CQ dict keys, GIL-released drain, and single-pass partial-batch drain in `bindings/python`; batched drain locks and uncontended try-acquire fast paths in `bindings/rust` Tokio driver.

### Fixed
- **Core, Net, Python & Packaging Fixes**:
  - `src/core/ordered_committer.cc`: Eliminated unspecified C++17 argument evaluation order in `finish_claimed_closing_cleanup()` when collecting terminal CQ batches.
  - `modules/net/src/io_uring_reactor.cc`: Guarded `Reactor::arm_op()` against `!valid()` reactor instances.
  - `tests/test_v09_cxx_timer_coro.cc`: Moved two 512 KiB stack `TestPool` instances to `static` storage.
  - `bindings/python/src/_sluice_cq.c`: Guarded drain buffer allocations against integer overflow (PR `#90`).
  - `packaging/conan/conanfile.py` & `packaging/vcpkg/vcpkg.json`: Bumped to `0.13.0` and fixed `Sluice::micro` / `Sluice::net` compiled `libs`, static `SLUICE_{MICRO,NET}_STATIC=1` defines, `requires`, and platform `system_libs`.

## [0.12.0] - 2026-12-19

### Added
- **Opt-In `modules/control` (`Sluice::control`, `-DSLUICE_BUILD_MODULE_CONTROL=ON`, default `OFF`)**:
  - Added header-only C++17 zero-alloc adaptive control & rate-limiting primitives (`-fno-exceptions -fno-rtti -DSLUICE_CXX_FORBID_HEAP_ALLOC=1`, 0 OS/STL-heap deps): `GcraRateLimiter` (single 8B atomic TAT, u128 overflow-safe), `HistogramDelta` (saturating relaxed-atomic 24-bucket `slc_latency_hist_t` differencing + intra-bucket linear quantiles), `AimdPolicy` / `GradientPolicy` / `AdaptiveLaneController` (supporting both `LaneRef` & `TokenLaneRef`) / `AdaptiveGateController` (anti-eviction floors + `SLC_THREAD_CTX_IN_WAKE_FN`/`IN_TIMER` guards), `CircuitBreaker` (single packed 64-bit atomic 3-state FSM + RAII `BreakerPermit`), and `RetryBudget`.
  - Added `modules/control/formal/check_control_fsm.py` (477 states, 2,590 transitions, 4/4 `--self-test` mutations), `check_control_includes.py`, and 8 `mod_control` CTest suites (dual no-exc + `_exc`).
- **Zero-Dep CPython C11 Binding (`bindings/python`, `-DSLUICE_BUILD_PYTHON=ON`, default `OFF`, also standalone)**:
  - Added pure C11 CPython C-API extension `_sluice_ext` (no `Py_LIMITED_API`, `Development.Module` + `WITH_SOABI`, embedded `BUILD_RPATH`/`INSTALL_RPATH`, 64-bit atomic handle guard paired with `Py_BEGIN_CRITICAL_SECTION` for GIL-released/3.13t safety, zero Python C-API calls on Sluice threads).
  - Added `MANUAL_PULL` `OrderedCommitter` (Lifetime A FIFO fence), `CompletionQueue` + `asyncio` bridge (`os.pipe` `FD_CLOEXEC`/`O_NONBLOCK`, edge-coalesced wake, `PyOpBox` cancel-vs-grant release, Lifetime C teardown, `fork()` guard), and 5 `binding_python` unittest CTest suites (including `TraceRing` -> `sluice_trace_analyze.py --pftrace` E2E).
- **`modules/coro_ext` Phase 2**:
  - Added zero-alloc `select()` / `select_fair()` (biased & round-robin, custom zero-`<variant>` `SelectResult`, open `SelectBranchTraits`, Claim-Before-Pop, lock depth <= 1, `seq_cst` Dekker, C-1 timer re-entrancy guard), `Watch<T>` / `WatchReceiver<T>` / `WatchReadGuard<T>` (strict 2-lock DAG `rw_lock_ -> waiter_lock_`, final-update-before-close drain), and `batch_channel_recv` (`InlineBatch<T, MaxK>`, persistent `batch_accept_fn`, <= 1 `SLUICE_1.7` timer arm).
  - Added `check_coro_select_lifecycle.py` (775 states, 5/5 mutations) and `check_coro_watch_batch_lifecycle.py` (744/45 states, 5/5 mutations), plus dual no-exc/`_exc` `test_v012_coro_select` & `test_v012_coro_watch_batch` suites (13 `mod_coro_ext` CTests total).
- **`modules/net` Phase 2**:
  - Unified non-virtual `StreamSocket` base for `TcpStream`/`UdsStream`; added `UdsListener`/`UdsStream` (`UnixAddress`, `unlink_stale` `lstat`+`S_ISSOCK`+probe, peer creds, fork-guarded close), `UdpSocket` (IPv4/IPv6, `::recvmsg` `MSG_TRUNC`/0-byte fidelity, `async_recv_from_leased` + `shrink_lease`), zero-alloc `FramedStream` (`CarryBuffer`, `writev_nonblock`), embedded RFC 9112 zero-alloc HTTP/1.1 `/healthz` & `/metrics` server (`HttpEndpointServer`/`MetricsHealthRouter`, anti-smuggling `400`, `431`/`405`/`505`, Slowloris timeout, idle keep-alive), and `NetLoopStats` / `NetLoop::stats()`.
  - Expanded `modules/net/formal/check_net_op_lifecycle.py` with `NoCqLostWakeup` & `ChangelistFinalEnablePreserved` (3,192 states, 9/9 mutations), plus `test_net_uds_udp` and `test_net_framed_http` (10 `mod_net` CTests total).
- **Full-Stack Observability, `modules/micro` Enhancements & Hygiene/ABI Infra**:
  - Added `modules/micro/include/sluice/micro/coro_offload.hpp` (`MicroBatchOffloadAwaiter` / `offload_batch_to_micro`), `modules/micro/formal/check_sharded_byte_cache.py` (428 states, 5/5 mutations), fixed `MicroPoolStats` false sharing (`stat_wakeups` relocated, `tasks_pushed`/`batch_posts`/`post_overloaded`/`external_help_executed`), and made `ByteCacheShard::backing_bytes` atomic (`test_micro_coro_offload`, 9 `mod_micro` CTests).
  - Added zero-coupling `modules/telemetry/include/sluice/telemetry/module_snapshots.hpp` (`MicroPoolSnapshot`, `ShardedByteCacheSnapshot`, `NetLoopSnapshot` across Prometheus, OTLP JSON/Protobuf, and Perfetto `.pftrace`), generic `test_pftrace_cli.py --check-pftrace` mode, and `examples/fullstack_edge_gateway_demo.cc` (gated on all 5 modules, `mod_fullstack`, optional `--pftrace`).
  - Added `tests/test_abi_layout_golden.c` (22 public `SLUICE_1.0..1.7` C99 structs), `hygiene_scan.py` tracked binary guard, `.clusterfuzzlite/`, `tests/abi/abidiff.supp`, and `tests/scripts/check_abidiff.sh`. Total formal BFS checkers: **15/15**; Core `SLUICE_1.0`..`1.7` strictly frozen at **93** exported symbols (`libsluice.0.12.0.dylib`, `SOVERSION 0`).

### Fixed
- **Review Fixes (`rev-v012-a` / `rev-v012-b`)**:
  - `bindings/python/src/_sluice_cq.c`: Guarded `cq_fileno()` with `slc_py_guard_enter`/`leave` against concurrent `close()` freeing `wake_ctx` on 3.13t+.
  - `modules/control/include/sluice/control/circuit_breaker.hpp`: Converted `publish_open_until()` to monotonic max-CAS loops (preventing `OPEN` wedge on concurrent `force_open()`/trip) and changed `on_half_open_success()` threshold check from `>=` to `==` (preventing reset of live `CLOSED` failure buckets).
  - `modules/net/include/sluice/net/http.hpp`: Propagated `stop_tok` as 5th `parent_cancel` arg in `with_timeout(async_wait_readable())` and passed `{}` to inner reads/writes inside `net::with_timeout(..., stop_tok)` so timeouts are never shadowed.
  - `modules/micro/src/micro_pool.cc` & `tests/test_micro_coro_offload.cc`: Quiesced via `mpool.drain()` before asserting relaxed post-callback `tasks_executed`.

## [0.11.0] - 2026-12-19

### Added
- **Opt-In `modules/micro` (`Sluice::micro`, `-DSLUICE_BUILD_MODULE_MICRO=ON`, default `OFF`)**:
  - Added Apple Silicon 128 B cache-line-isolated work-stealing `MicroPool` (`BoundedChaseLevDeque` with C++20 release-sequence `bottom_.store(b, release)`, bounded linearizable `steal_batch` looping single-element single-CAS `steal()` up to `min(max_steal, avail / 2)`, owner-private LIFO slot, Vyukov/Intrusive MPSC inboxes, `post_batch()`, Dekker `EventCount`/`parked_mask_` wakeup via Darwin `<os/os_sync_wait_on_address.h>`, and zero-alloc `drain()`/`close()` quiesce).
  - Added `ShardedByteCache` over public `Sluice::cxx::ByteGate` (0 core ABI changes, exact byte conservation, `pthread_atfork`/`getpid()` guard returning `SLC_ERR_FORK_POISONED`).
  - Wired `Sluice::micro` curves (`micro_post`, `micro_post_batch`, `sharded_byte_cache`) into `benchmarks/micro_vs_core_bench.cc` (`benchmarks/CMakeLists.txt`).
  - Added `modules/micro/formal/check_micro_deque.py` (4 scenarios, 25,055 states + 6 `--self-test` mutations), `check_micro_includes.py`, and 7 `mod_micro` CTest suites (totaling **11/11** formal BFS checkers across the repository).
- **Opt-In `modules/net` (`Sluice::net`, macOS `kqueue`, `-DSLUICE_BUILD_MODULE_NET=ON`, default `OFF`)**:
  - Added caller-driven zero-hidden-thread `NetLoop` + `KqueueReactor` bridging `CompletionQueue::wake_fn` via `EVFILT_USER` (`EV_ADD | EV_CLEAR` + `NOTE_TRIGGER`, `SLC_THREAD_CTX_IN_WAKE_FN` legal, Lifetime C teardown strictly enforcing `slc_cq_close` + `slc_cq_destroy == SLC_OK` before `close(kq_fd)`).
  - Added 5-state `IoOpNode` proactor-compatible state machine, `TcpListener` / `TcpStream` (`FD_CLOEXEC`/`O_NONBLOCK`/`SO_NOSIGPIPE`, fork guard), `SLUICE_1.7` `net::with_timeout` (`NetOpTimeoutAwaiter`/`NetTaskTimeoutAwaiter`), `ByteGate` `async_read_leased` backpressure/shrink, `OrderedFrameWriter` (`CoroManualPullBridge` `MANUAL_PULL` framed egress), and `net_leased_echo_server` example.
  - Public headers strictly free of OS headers (`check_net_includes.py` 9/9 clean); added `modules/net/formal/check_net_op_lifecycle.py` (160 states + 6 `--self-test` mutations) and 8 `mod_net` CTest suites.
- **Opt-In `modules/coro_ext` (`Sluice::coro_ext`, `-DSLUICE_BUILD_MODULE_CORO_EXT=ON`, default `OFF`)**:
  - Added header-only C++20 zero-alloc bounded `AsyncChannel<T, Capacity>` (MPSC/MPMC, 4-state `WaiterState`, unlock-before-resume, `TimedChannelAwaiter` `send_for`/`recv_for`, `GateAsyncChannel` / `LeasedItem<T>`) and `AsyncGenerator<T>` pull stream (`PullResult<T>`, symmetric transfer $O(1)$ stack depth across 100k yields, `CoroFrameArena` OOM `Error::no_mem`, `from_channel`/`to_channel` adapters).
  - Added 6 `mod_coro_ext` CTest suites (dual no-exc `-DSLUICE_CXX_FORBID_HEAP_ALLOC=1` + `_exc` + 2 negative-compile guards).
- **Zero Core ABI Impact**: Core `SLUICE_1.0`..`1.7` remains strictly frozen at **93** exported symbols (`libsluice.0.11.0.dylib`, `SOVERSION 0`, `MACHO_COMPATIBILITY_VERSION 1.0.0`); default `OFF` builds emit 112 CTests with zero module leakage.

### Fixed
- **`ShardedByteCache::close()` (`modules/micro/src/sharded_byte_cache.cc`)**: Atomically claim `s.backing_bytes -> 0` on `s.local_avail` via `compare_exchange_strong` before calling `slc_gate_release` (preventing race with concurrent fast-path `try_acquire()`).
- **`modules/net` Review Fixes (`net_loop.hpp`, `kqueue_reactor.cc`, `tcp.hpp`)**: Moved `reactor_.clear_wake_pending_seq_cst()` before Step 1 to close the C `slc_cq_t` lost-wakeup window; switched `changelist_` coalescing to scan backwards; guarded `AcceptAwaiter::await_resume()` against same-tick `listener.close()` (preventing null-deref and accepted FD leak). Also switched `NetLoop::shutdown()` to non-blocking `cq_disp_.try_shutdown()`.

## [0.10.0] - 2026-12-19

### Added
- **Modular CMake, `BUILD_SHARED_LIBS` Interop & Packaging (`CMakeLists.txt`, `cmake/`, `modules/`, `packaging/`)**:
  - Modularized root `CMakeLists.txt` (2873L → 284L) into `cmake/Sluice{Sanitizers,TestHooks,AsioResolve,PkgConfig}.cmake`, `cmake/sluice-module.pc.in`, `tests/CMakeLists.txt` + `tests/cmake/*.cmake`, `examples/CMakeLists.txt`, `benchmarks/CMakeLists.txt`, and `modules/CMakeLists.txt` (`SLUICE_BUILD_MODULE_{TELEMETRY,MICRO,NET,CORO_EXT}`, default `OFF`, zero impact on `SLUICE_1.0`..`1.7` 93-symbol exports).
  - Added `BUILD_SHARED_LIBS` interop, `SLUICE_INSTALL`, `sluice_install_module(...)`, `SluiceConfig.cmake` module discovery (`Sluice_<mod>_FOUND` / `SLUICE_ENABLED_MODULES`), `packaging/vcpkg/`, `packaging/conan/`, offline `FetchContent` smoke test (`tests/packaging/fetchcontent_smoke/`), and `tests/scripts/test_install_package.sh --with-modules/--with-fetchcontent`.
- **Opt-In Telemetry Module & Perfetto `.pftrace` Emitter (`modules/telemetry/`, `tools/sluice_trace_analyze.py`)**:
  - Added header-only `Sluice::telemetry` (`-fno-exceptions -fno-rtti` clean, `LABELS "mod_telemetry"`): zero-dep Protobuf wire encoder (`wire.hpp`), Prometheus text exposition (`prometheus.hpp`, relaxed-atomic `effective_count` consistency), OTLP metrics/traces (`otlp.hpp`), and Perfetto `.pftrace` batch/stream writer (`pftrace.hpp`).
  - Added `--pftrace <out.pftrace>` zero-dep Protobuf wire emitter to `tools/sluice_trace_analyze.py` and verified C++ ↔ Python wire parity via `modules/telemetry/tests/test_pftrace_cli.py`.
- **`Sluice::execution` Phase B (`include/sluice/execution.hpp`, `tests/test_v010_execution_phaseb.cc`)**:
  - Added queryable environments (`empty_env`, `prop`, `env`, `forwarding_query`, `get_stop_token`, `get_scheduler`, `get_completion_scheduler`, `get_forward_progress_guarantee`), zero-alloc `inplace_stop_source` / `inplace_stop_token` / `inplace_stop_callback` (re-entrant & cross-thread dtor sync), 3-clause-safe `ExecOpLifecycle` cancellation bridge across `ScheduleAfterOp`/`GateAcquireOp`/`PermitAcquireOp`, zero-alloc combinators (`upon_stopped`, `let_value`, `when_all`, `starts_on`, `continues_on`), and P3149 `counting_scope` (`ScopeSlab`, `SpawnSlot`, aligned `HeapSpawnOp` allocation).
  - Added `test_v010_execution_phaseb` (`SLUICE_CXX_FORBID_HEAP_ALLOC=1`) and `test_v010_execution_phaseb_exc` (including over-aligned `alignas(64)` `HeapSpawnOp` coverage).
- **Zero-ABI Asio `SLUICE_1.6/1.7` Wrappers, Flagship Pipeline & Benchmark Harness (`include/sluice/asio.hpp`, `examples/`, `benchmarks/`)**:
  - Added `asio::cq_stats()` (reads `state_->cq_` directly without setting `kExposedBit` so non-finalizing `async_close_and_quiesce()` stays safe), `asio::engine_latency()`, `asio::set_trace_mask()`, `asio::get_trace_mask()`, and `asio::drain_trace()`. Expanded `tests/scripts/check_asio_1_0_symbols.py` with `TU-5` and 3 new negative controls (5 TUs × 4 configs + 10 negative controls); added `tests/test_v010_asio_v17_mock.cc`.
  - Added `examples/flagship_streaming_pipeline.cc` (5-stage `N=24` showcase with `SLUICE_1.7` timeout outlier, `ManualPullSession`, side-by-side Markdown comparison vs `naive_unbounded`, JSON/summary export, optional `Sluice::telemetry` hook) and `benchmarks/micro_vs_core_bench.cc` comparative benchmark harness skeleton (`--smoke` in CTest).

### Fixed
- **Over-Aligned `HeapSpawnOp` Allocation (`include/sluice/execution.hpp`)**: Branch on `if constexpr (alignof(OpT) > __STDCPP_DEFAULT_NEW_ALIGNMENT__)` to use aligned `::operator new`/`::operator delete` with `std::align_val_t` when spawning senders capturing over-aligned types (e.g. `alignas(64)`).

## [0.9.0] - 2026-12-19

### Added
- **`SLUICE_1.7` C99 ABI (+10 symbols, 93 total exports; `MACHO_CURRENT_VERSION 1.7.0`, `SOVERSION 0`, `MACHO_COMPATIBILITY_VERSION 1.0.0`)**:
  - **Public `TimerCore` & Nanosecond `TimerHeap` (`src/core/timer_core.{h,cc}`, `src/core/timer_heap.{h,cc}`, `src/core/platform_thread.{h,cc}`)**: Added `slc_monotonic_now_ns`, `slc_timer_options_init`, `slc_timer_create`, `slc_timer_arm_after_ms`, `slc_timer_arm_at_ns`, `slc_timer_cancel`, `slc_timer_destroy`, `slc_timer_arm_op` (`OpOwnerKind::UserTimer` keeping `sizeof(OpState) == 248 B` and honoring `slc_op_cancel`), and `SLC_CQ_EVENT_TIMER = 8u`. Upgraded `TimerHeap` entry keys to `uint64_t deadline_ns` with `CondVar::wait_until_ns()` (native `timespec` ns on POSIX/Darwin, ceil-ms on Win32) and preserved `sluice_test_monotonic_now_ms` hook compatibility.
  - **Lock-Free `CompletionQueue` Stats (`src/core/completion_queue.{h,cc}`)**: Added `slc_cq_stats_t` and `slc_cq_get_stats` with ARM64 acquire/release `posted >= popped` ordering alongside batched `bs_.fetch_sub`, reporting `posted_events`, `popped_events`, `wake_count`, `transient_empty_count`, `active_bindings`, and `closed`.
  - **Opt-in `Engine` Latency Histograms (`src/core/priority_pool.{h,cc}`)**: Added 8-byte `SLUICE_1.7` tail (`flags`, `reserved0`) on `slc_engine_options_t` (preserving `reserved_flags`), `SLC_FLAG_LATENCY_HIST`, and `slc_engine_get_latency` backed by per-worker `ExecHistShard` shards (zero allocation and zero overhead when disabled; `TaskNode::enqueue_ts_ns` inside existing 120 B storage).
  - **Frozen `v1.6` ABI & Tests**: Froze `tests/abi/v1_6/sluice/sluice_c.h`, expanded `cmake/{exports_whitelist.txt,sluice.lds,sluice.def}`, `tests/win32_loadlibrary_smoke.c`, `tests/scripts/test_abi_1_0_compat.sh` (Part 8 `SLUICE_1.6 -> 1.7` + 93-symbol ELF verifier), `tests/scripts/check_asio_1_0_symbols.py`, and `.github/workflows/ci.yml` to 93 exports. Added `tests/test_v09_sluice17_core.cc`, `tests/test_v09_c99_timer_stats.c`, and `tests/test_v09_abi_v16_compat.c`.
- **First-Class C++17/20 & C++20 Coroutine/Execution Wrappers (`include/sluice/cxx/timer.hpp`, `include/sluice/cxx/{cq,config,engine,types,coro}.hpp`, `include/sluice/execution.hpp`)**:
  - Added `sluice::cxx::monotonic_now_ns()`, move-only RAII `Timer`, `TimerRef`, `TimerConfig`, `CqEventKind::timer`, `CqStats` / `CompletionQueue::stats()` / `CqRef::stats()`, `EngineConfig::enable_latency_hist`, `EngineLatencyStats` / `Engine::latency()` / `EngineRef::latency()`.
  - Added `TimerBackendTraits<Engine>`, `TimerBackendTraits<EngineRef>`, `TimerBackendTraits<Timer>`, ergonomic `sleep_for` and `with_timeout` overloads (resuming strictly via `slc_engine_post_node` or `CoroCqDispatcher`, never inline on `slc-timer`), and zero-alloc `execution::schedule_after` / `execution::schedule_at` P2300 Timer Senders.
  - Expanded `tests/scripts/check_cxx_includes.py` to **18** headers (16 core + 2 opt-in exception) and added `tests/test_v09_cxx_timer_coro.cc` (`test_v09_cxx_timer_coro` zero-alloc + `test_v09_cxx_timer_coro_exc`).
- **Roadmap & Architecture Docs (`docs/`)**:
  - Added non-normative pre-research roadmap `docs/research/v1_0_and_beyond_roadmap.md` and `docs/architecture_and_abi_stability.md`.

### Fixed
- **Test Arena Sizing (`tests/test_v082_coro_modern.cc`)**: Bumped `TestPool` from `8 KiB` to `32 KiB` so unoptimized `-O0` Debug+UBSan builds pass `coro_when_all_suite` cleanly.

## [0.8.2] - 2026-12-19

### Added
- **C++20 Coroutine Extensions (`include/sluice/cxx/coro.hpp`, `tests/test_v082_coro_modern.cc`)**:
  - Extended `when_all`, added `CancelScope`, and added the `TimerBackend` preview hook (`sleep_for` strictly enforces `EngineScheduler` or `CoroCqDispatcher*` resumption to prevent synchronous cancellation UAF).
- **Zero-Allocation P2300 Sender/Receiver Adapter (`include/sluice/execution.hpp`, `cmake/SluiceConfig.cmake.in`, `tests/test_v082_execution.cc`)**:
  - Added header-only `Sluice::execution` adapter implementing zero-allocation Senders/Receivers over Sluice primitives (with `Sluice_execution_FOUND` / `Sluice_EXECUTION_FOUND` CMake export flags, MSVC/non-GCC `cpu_relax` fallback, and safe `slc_gate_release` on `post_rc != SLC_OK`).
  - Expanded `tests/scripts/check_cxx_includes.py` from 16 to **17** headers (15 core + 2 opt-in exception).
- **`TraceRing` Diagnostics Toolkit & Demo (`tools/sluice_trace_analyze.py`, `examples/pipeline_backpressure_trace_demo.cc`, `tests/scripts/test_trace_pipeline_e2e.py`)**:
  - Added zero-dependency `tools/sluice_trace_analyze.py` analyzer and interactive HTML reporter (with DOM XSS escaping fixes).
  - Added `examples/pipeline_backpressure_trace_demo.cc` and `tests/scripts/test_trace_pipeline_e2e.py` e2e test (with tail barrier and `try_submit` busy retry handling).

### Performance
- **0-ABI Hot-Path Micro-Optimizations (`src/core/{byte_gate,completion_queue,priority_pool,resource_lane}.{h,cc}`)**:
  - Batched `CompletionQueue` `bs_` decrements and trimmed fast-path fork-check and `memset` overhead across `ByteGate` and `ResourceLane`.

### Fixed
- **Packaging Polish (`CMakeLists.txt`, `cmake/SluiceConfig.cmake.in`)**:
  - Exposed `Sluice_sluice_FOUND` / `Sluice_SLUICE_FOUND` in `SluiceConfig.cmake.in` and deduplicated static `sluice.pc` `-lc++`.

## [0.8.1] - 2026-12-19

### Added
- **9/9 Formal BFS Model Checker Coverage (`formal/check_byte_gate.py`, `formal/check_task_group.py`, `.github/workflows/ci.yml`)**:
  - Added 8th BFS model checker `formal/check_byte_gate.py` covering `ByteGate` fast-reserve/FIFO bypass fairness, `try_resize_lease` and slot accounting, `GroupCancelSnapshotTable` hash/overflow/drain-gen wrap reuse, and 2-pass group cancel + wakeup (**12,101** reachable states, 0 violations; `--self-test` **10/10** mutations caught).
  - Added 9th BFS model checker `formal/check_task_group.py` covering `TaskGroup` lifecycle/drain/submit-rollback/notify, `cancel_seq` seqlock snapshot and diagnostic metadata consistency, min-ordinal error/stats ordering, and fork poison / destroy callback guards (**1,114** reachable states, 0 violations; `--self-test` **10/10** mutations caught).
  - Registered both checkers and their `--self-test` gates in `.github/workflows/ci.yml` immediately after `check_timer_heap.py`.
- **Deterministic Model-Driven Fuzz/Soak Suite (`tests/fuzz/`, `CMakeLists.txt`)**:
  - Added deterministic PRNG harness (`tests/fuzz/fuzz_harness.h`) and 4 fuzz/soak suites covering `ByteGate`/`ResourceLane` (`fuzz_gate_lane.cc`), `OrderedCommitter` (`fuzz_ordered_committer.cc`), `TraceRing` (`fuzz_trace_ring.cc`), and cgroup topology parsing (`fuzz_cgroup_topology.cc`).

### Fixed
- **Darwin Worker & Timer Startup TLS Determinism (`src/core/priority_pool.{h,cc}`, `src/core/timer_heap.cc`, `tests/test_v02_alloc_interpose.cc`)**:
  - Synchronized worker and timer thread startup completion before returning from initialization (starting the timer thread before capacity checks in `TimerHeap`) so Darwin TLV initialization completes deterministically off the hot/measured path.
  - Warmed main-thread TLS and switched `test_v02_alloc_interpose.cc` counter loads to `seq_cst` across `test_p1_deadline_rbtree`, `test_v04_wave1_cxx_runtime`, and `test_v07_opt2_cancel_table`.

## [0.8.0] - 2026-12-19

### Added
- **Wave 1 — 0-ABI C++17 RAII Guard Layer (`include/sluice/cxx/{group,cq,committer}.hpp`)**:
  - `ScopedTaskGroup` and `ScopedGroupExitPolicy` (`group.hpp`): move-only RAII scope with side-effect-free `slc_thread_context_flags()` preflight guards, `finish()` / `finish(PollFn)` / `cancel_and_finish()`, `release()`, and `fatal_dtor_error` protection.
  - `CompletionQueue::drain_and_destroy` / `CqDrainDestroyResult` and pinned `ScopedCqCloser<Handler>` (`cq.hpp`): 1-arg (`busy` fast-return) and 2-arg retry overloads with `unconsumed_resource_events` counting and `noexcept` handler constraints.
  - Pinned `ManualPullSession<T, Deleter>` / `RawManualPullSession` and `ArtifactHandoff<T, Deleter>` / `RawArtifactHandoff` (`committer.hpp`): 4-state sink trampoline (`take` / `put_back`), shared-CQ routing, race-free `begin_retire()` publication order, `mark_dedicated_cq_destroyed()`, and `reset_if_retired()`.
  - Added `tests/test_v08_wave1_raii_runtime.cc` (C++17/20, `--require-measured`), 6 negative-compile guards (`tests/test_v08_wave1_raii_neg_*.cc`), and `examples/cxx17_raii_manual_pull_scope.cc`.
- **Wave 2 — `SLUICE_1.6` Lightweight Single-Ticket Observability `TraceRing` (+3 symbols, 83 total exports; `MACHO_CURRENT_VERSION 1.6.0`)**:
  - **C99 ABI (`include/sluice/sluice_c.h`, `src/capi/sluice_c_api.cc`)**: Added `SLC_ABI_VERSION_1_6`, tail extensions on `slc_engine_options_t` (`trace_ring_capacity`, `trace_init_mask`) and `slc_op_attrs_t` (`trace_id`), fixed 64-byte `slc_trace_event_t` (align 8, zero implicit padding), full `SLC_TRACE_*` / `SLC_WAIT_REASON_*` / `SLC_WAKE_REASON_*` / `SLC_CANCEL_SRC_*` constants, and 3 lock-free/alloc-free exports: `slc_engine_set_trace_mask`, `slc_engine_get_trace_mask`, and `slc_engine_drain_trace` (with validation, fork poisoning check, `wake_fn` guard, and alignment-safe `memcpy` copy).
  - **Core Runtime & Four-Primitive Attribution (`src/core/trace_ring.h` & `src/core/{op_state,priority_pool,group_core,byte_gate,resource_lane,ordered_committer}.{h,cc}`)**: Lock-free Vyukov sequence-slot MPSC `TraceRing` (4 cache-line-isolated zones, 128 B `TraceSlot`, drop-newest with `dropped_events_`, bounded 16-iter `TRANSIENT_GAP` spin, single-consumer `drain_active_` mutex returning `SLC_ERR_BUSY`, zero writes in forked child). Default-off fast path incurs only a single relaxed `trace_mask_` load + cold `SLUICE_UNLIKELY` branch (zero RMW, zero clock reads, zero heap allocation). Added `OpState` (`232 -> 248 B / 256 B`), `TaskNode` (`80 -> 88 B / 120 B`), Zone 0 `obj_id_`, `GroupCore::cancel_diag_meta_` (written prior to `cancel_snapshot_` release-store), and 1-to-N `cause_id` attribution across all 11 `cancel_source` values (including `OP_CANCEL_UNBLOCK` propagation).
  - **C++17 `Sluice::cxx` Wrappers (`include/sluice/cxx/{types,config,engine}.hpp`)**: Added `TraceMask`, `TraceEventKind`, `TracePrimitive`, `WaitReason`, `WakeReason`, `TraceCancelSource` (named to avoid ambiguity with existing `sluice::cxx::coro::CancelSource`), `TraceDrainFlags`, `TraceDrainResult`, `EngineConfig` / `OpAttrs` tail fields, and `Engine::{set_trace_mask,trace_mask,drain_trace}` with zero `SLUICE_1.0` symbol creep.
  - **Formal Verification, Tests, Example & CI**: Added 5th BFS model checker `formal/check_trace_ring.py` (4 scenarios, 2,947 reachable states, 9/9 mutation checks), `tests/test_v08_sluice16_trace_core.cc` (`--require-measured`), `tests/test_v08_c99_trace.c`, `tests/test_v08_abi_v15_compat.c`, `tests/test_v08_cxx_trace.cc` (C++17/20, `--require-measured`), `examples/trace_chrome_json_export.cc`, froze `tests/abi/v1_5/sluice/sluice_c.h`, expanded `tests/scripts/test_abi_1_0_compat.sh` (83 symbols + Part 3b `@SLUICE_1.6` negative control + Part 7 `SLUICE_1.5 -> 1.6` compatibility), and updated `.github/workflows/ci.yml` and `tests/win32_loadlibrary_smoke.c` to 83 exports.
- **M1 — Modern C++17/20 `Sluice::cxx` Upgrades (`include/sluice/cxx/{expected,span,types,engine}.hpp`)**:
  - Added C++23-style monadic helpers on `Expected`, safe slicing helpers on `Span`, and `TraceEventView` attribution helpers.
  - Added `tests/test_v08_m1_cxx_modern.cc` (`test_v08_m1_cxx_modern_cxx17`, `test_v08_m1_cxx_modern_cxx20`, `-fno-exceptions -fno-rtti -DSLUICE_CXX_FORBID_HEAP_ALLOC=1`).
- **M2 — C++20 Coroutine Modernization (`include/sluice/cxx/{committer,coro,coro_exceptions}.hpp`)**:
  - Added C++20 concepts constraints, zero-allocation `when_any`, and `CoroManualPullBridge` for `MANUAL_PULL` streaming committers.
  - Added `tests/test_v08_m2_coro_modern.cc` (`test_v08_m2_coro_modern` no-exceptions/no-RTTI/forbid-heap + `test_v08_m2_coro_modern_exc` with `coro_exceptions.hpp`).
- **M3 — Standalone Asio `SLUICE_1.5` Parity (`include/sluice/asio.hpp`)**:
  - Added `SLUICE_1.5` parity wrappers (`thread_context_flags()`, `set_budget()`, `try_resize_lease()`, `set_limit()`) and `basic_manual_pull_committer<T, Deleter>`.
  - Added offline mock regression suite `tests/test_v08_m3_asio_v15_mock.cc` (`test_v08_m3_asio_v15_mock_{cxx17,cxx20,nortti}`).
- **M4 — Two New Formal BFS Model Checkers (`formal/check_completion_queue.py`, `formal/check_timer_heap.py`)**:
  - Added 6th BFS model checker `formal/check_completion_queue.py` (4 scenarios covering Vyukov MPSC stub reinsert, Dekker/ARM64 wakeup, `destroy` `ww` fence, and fork poison; **55,373** reachable states, 0 violations; `--self-test` **8/8**) and 7th BFS model checker `formal/check_timer_heap.py` (4 scenarios covering reverse-index bijection, active fire vs destroy/rearm race, early release vs dispatch batch, and group schedule/cancel/shutdown; **1,480** reachable states, 0 violations; `--self-test` **8/8**), integrated into `.github/workflows/ci.yml` `formal-and-hygiene`.

### Fixed
- **Core Runtime, C ABI & Platform Hardening (`src/core/`, `src/capi/`, `tests/scripts/`)**:
  - Fixed `OrderedCommitterCore::get_stats` memory ordering and `GroupCore` cancel reason / diagnostic metadata synchronization (`src/core/{byte_gate,group_core,ordered_committer,resource_lane}.{h,cc}`).
  - Hardened alignment, zero-initialization of struct padding in `slc_engine_options_init` / `slc_op_attrs_init`, Win64 `>64`-core CPU affinity handling, and cgroup topology parsing (`src/capi/sluice_c_api.cc`, `src/core/{cgroup_topology,completion_queue,platform_thread}.cc`).
  - Capped Darwin TLV `TlsSlotState` alignment to `alignas(16)` under `#if defined(__APPLE__)` (`src/core/worker_slot.h`) for clean UBSan alignment verification on macOS `arm64`.
  - Updated `tests/scripts/check_asio_1_0_symbols.py`, `tests/scripts/test_abi_1_0_compat.sh`, and `tests/test_v05_asio_upgrade.cc` for 83 `SLUICE_1.6` exports, and added `tests/test_v08_core_vuln_fixes.cc`.
- **C++17/20, Coroutine & Asio Correctness**:
  - Enforced conditional copy/move traits on `Expected<void, E>` and rvalue callable handling (`include/sluice/cxx/expected.hpp`).
  - Avoided invalid `const void` return types in `UnwrapAwaiter` and `ThrowOnErrorAwaiter` (`include/sluice/cxx/{coro,coro_exceptions}.hpp`).
  - Prevented `BatchCancelRef` UAF and `destroy_via_handler_alloc` UB on the overflow path (`include/sluice/asio.hpp`).

## [0.7.0] - 2026-12-08

### Performance
- **Strict 0-ABI internal microarchitecture release (`SLUICE_1.5` 80 exports & `MACHO_CURRENT_VERSION 1.5.0` unchanged; zero modifications to `include/` and `cmake/exports_whitelist.txt`/`sluice.lds`/`sluice.def`)**:
  - **PR-1 (`#34` / Opt-2): Creation-time `GroupCancelSnapshotTable` preallocation & zero-alloc `OpState` overflow chaining**:
    - Extended `OpState::GateFields` from `24 B` to `48 B` (`snap_watermark`, `snap_next`, `snap_cancel_reason`), preserving `sizeof(GateFields) <= sizeof(LaneFields)` (`80 B`) and `sizeof(OpState) == 232 B` on 64-bit targets.
    - Introduced strong-typed `OverflowSlotKind` (`None`, `Gate`, `TokenLane`) and top-level non-nested `DrainScope` (with `!NDEBUG` `drain_active` nesting guards and per-node cleanup prior to unlocking `mu_`).
    - Pre-allocated `GroupCancelSnapshotTable` in `ByteGateCore::create_ex` and `ResourceLaneCore::create_ex` for `min(max_waiters_total, 4096)` distinct groups (default `32` -> `64` slots), removing hot-path table growth from `ByteGateCore::acquire_async_impl` and handling excess concurrent groups on `ByteGate` and Token-Mode `ResourceLane` via zero-allocation intrusive `OpState` overflow chaining (while keeping `> cap / 2` fallback growth on legacy `ResourceLane`).
    - Added `tests/test_v07_opt2_cancel_table.cc` (`test_v07_opt2_cancel_table`, including `--require-measured` / `SLUICE_TEST_REQUIRE_MEASURED=1` fail-closed cross-DSO zero-allocation verification).
  - **PR-2 (`#35` / Opt-1 + Opt-4 + `OrderedCommitter`/`GroupCore` partitioning)**:
    - Added `src/core/cacheline.h` (`kCacheLineBytes = 128` on Apple `arm64`/`powerpc64`/`s390x`, `64` elsewhere; `inc_stat_locked()` mutex-serialized counter updates eliminating redundant RMW atomics) and cache-line partitioned `ByteGateCore` (5 zones), `ResourceLaneCore` (6 zones), `EngineCore` (5 zones), `CompletionQueueCore` (5 zones with `stub_` moved out of consumer-exclusive Zone 3 `tail_`), `OrderedCommitterCore` (4 zones), and `GroupCore` (4 zones), verified via `std::is_standard_layout` and `offsetof` compile-time `static_assert`s.
    - Added `queued_ops_ == 0u` empty-queue short-circuiting in `ByteGateCore` and `ResourceLaneCore`.
    - Replaced `OrderedCommitterCore` 64-bit `% window_size_` indexing with power-of-two `slot_cap_`/`slot_mask_` masking while preserving exact logical `window_size_` capacity bounds and logical-window destruction order.
    - Upgraded `LatencyHistogram` (`record_zero_locked`, `record_us_locked`, underflow-guarded `record_ns_diff_locked`, `accumulate_into`) and added per-permit-sharded `ExecHistShard` (`min(capacity_k_, 16)` cache-line-aligned shards allocated once in `ResourceLaneCore::create_ex`, never reallocated on `set_limit`, and aggregated in `get_latency` without clearing struct headers).
    - Added `tests/test_v07_opt1_opt4.cc` (`test_v07_opt1_opt4`).
  - **PR-3 (`#36` / Opt-3): `EngineCore` targeted wakeup gating, Phase 2 Quiesce barrier & single-lock fast paths**:
    - Added Zone 1 `idle_workers_` / `pending_wakeups_` wakeup gating and Zone 2 `active_notifiers_` / `kNotifierWait` off-lock `work_cv_.notify_one()` barrier in `EngineCore` (`EngineCore::destroy()` waits for `active_notifiers_ == 0` in Phase 2 before joining workers / `delete this`), preserving pure blocking `work_cv_.wait` with zero spinning.
    - Fused `worker_loop()` task completion and next-task dequeue under a single `mu_` lock when `grp == nullptr`, moved `overflow_to_delete` / rejected-node `delete` off-lock (with `defer_sleep_for_delete`), updated only the single popped queue's `stat_queued_*` counter (retaining `seq_cst` on `stat_queued_p0_`), and converted `EngineCore::post()` `free_nodes_` hits into a single-lock fast path with off-lock `TaskNode` allocation on miss.
    - Added `tests/test_v07_opt3_engine_wakeup.cc` (`test_v07_opt3_engine_wakeup`).

### Added
- **Fourth Formal BFS Model Checker**: Added `formal/check_engine_wakeup_quiesce.py` (4 scenarios, `2,097` reachable states, `0` violations; `--self-test` `8/8` mutation checks) and integrated it into `.github/workflows/ci.yml` alongside the existing 3 formal BFS suites (`check_op_lifecycle.py`, `check_committer_lifecycle.py`, `check_resize_lifecycle.py`).

### Documentation
- Updated `README.md` and `KNOWN_LIMITATIONS.md` for `v0.7.0`, including the `OBS-1` `GroupCancelSnapshotTable` overflow-chain linear scan boundary (`ByteGate` / Token-Mode `ResourceLane` above pre-allocated table limits).

## [0.6.0] - 2026-12-07

### Added
- **`SLUICE_1.5` C99 ABI (+9 symbols, 80 total exports; `MACHO_CURRENT_VERSION 1.5.0`; Wave C #29 & Wave D #30)**:
  - **Streaming & `MANUAL_PULL` `OrderedCommitter`**: `slc_committer_options_init`, `slc_committer_create_ex`, `slc_committer_try_submit`, `slc_committer_finish`, and `slc_committer_drain_ready` supporting unbounded 64-bit ordinal streams (`total_items == 0`), `SLC_COMMIT_OWNERSHIP_TAKEN` sink ownership handoff, `SLC_COMMITTER_DRAIN_MANUAL_PULL` host-driven draining, and persistent `SLC_CQ_EVENT_COMMITTER_READY` wakeups on a bound `CompletionQueue`.
  - **Online `ByteGate` & `ResourceLane` capacity resizing**: `slc_gate_set_budget` (F-3 atomic lease-pool migration + F-4 shrink/debt drain with zero leaked leases), `slc_gate_try_resize_lease` (in-place lease grow/shrink), and `slc_lane_set_limit` (dynamic `capacity_k` / `fast_reserve_k` adjustment for both callback and Token Mode lanes).
  - **Thread context introspection**: `slc_thread_context_flags` (`SLC_THREAD_CTX_IN_WORKER`, `SLC_THREAD_CTX_IN_CALLBACK`, `SLC_THREAD_CTX_IN_TIMER`) for lock-free caller-context checks.
  - **Versioned `SLUICE_1.5` stats tail extensions**: Extended `slc_gate_stats_t`, `slc_lane_stats_t`, and `slc_committer_stats_t` with alignment-safe `memcpy` writeback and `struct_size` negotiation, preserving 100% binary compatibility for `SLUICE_1.0`..`1.4` callers.
- **First-class C++17/20 & C++20 coroutine bindings for `SLUICE_1.5` (`<sluice/cxx/*.hpp>`, `<sluice/cxx/coro.hpp>`)**:
  - Added `CommitPullResult`, `ThreadContextFlags` + `thread_context_flags()`, `CommitterConfig`, `StreamingOrderedCommitter`, `TypedStreamingCommitter` (with exact 64-bit ordinal anti-narrowing traits and dispatchers), `ByteGate`/`ByteGateRef::set_budget`, and `ResourceLane`/`TokenResourceLane`/`LaneRef`/`TokenLaneRef::set_limit`.
  - Added `CommitterReadyWaitState`, `coro::wait_committer_ready`, zero-allocation cooperative `coro::yield_on`, and zero-`SLUICE_1.5`-symbol-creep `coro::sync_wait` / `coro::sync_wait_checked` in `<sluice/cxx/coro.hpp>`.
  - Added `examples/cxx_streaming_committer_resize.cc` (`example_cxx_streaming_committer_resize`) and full C++17/20 runtime/noexcept/ABI test suites (`test_v06_sluice15_core`, `test_v06_abi_v14_compat`, `test_v06_cxx_noexcept_{cxx17,cxx20}`, `test_v06_cxx_runtime` with `--require-measured` cross-DSO zero-allocation verification).
- **Formal verification & `SLUICE_1.4 -> 1.5` ABI compatibility**:
  - Added two exhaustive BFS model checkers: `formal/check_committer_lifecycle.py` (`--self-test` 8/8) and `formal/check_resize_lifecycle.py` (`--self-test` 10/10), alongside unchanged `formal/check_op_lifecycle.py`.
  - Froze `tests/abi/v1_4/sluice/sluice_c.h` (`test_v06_abi_v14_compat`) and expanded `tests/scripts/test_abi_1_0_compat.sh` with Part 6 (`SLUICE_1.4 -> 1.5`) drop-in ABI compatibility and 80-symbol ELF bucket verification.

## [0.5.1] - 2026-12-07

### Fixed
- **Linux GCC 12 / Clang 14 & real Standalone Asio 1.39.0 compatibility (Issue #31; 0 C ABI / symbol changes, `SLUICE_1.4` 71 exports & `MACHO_CURRENT_VERSION 1.4.0` unchanged)**:
  - **C++20 coroutines (`<sluice/cxx/coro.hpp>`, `<sluice/cxx/coro_exceptions.hpp>`)**: Added zero-allocation `ImmovableAwaiterProxy` in `TaskPromise::await_transform` and `ThrowingTaskPromise::await_transform` to fix GCC 12 compilation failures when `co_await`-ing immovable awaiters while preserving `-fno-exceptions -fno-rtti` and exact `noexcept`/destruction semantics.
  - **Standalone Asio adapter (`<sluice/asio.hpp>`)**:
    - Automatically define `ASIO_NO_TYPEID 1` before `<asio/version.hpp>` when RTTI is disabled (`-fno-rtti`).
    - Added `is_effectively_nothrow_move_constructible` unwrapping real Asio `executor_binder` / `allocator_binder` / `cancellation_slot_binder` so `PayloadOwner::kUseAssocAlloc` remains active against real Standalone Asio 1.39.0.
    - Bound `CqAsioBridge::BridgeState::fallback_timer_` to `asio::basic_waitable_timer<..., strand_type>` (non-mock builds), eliminating the 96-byte `any_io_executor` heap allocation on timer emplacement.
    - Fixed `is_tracked_sluice_executor` so erased executors still inspect `target<...>()` when real Asio's `outstanding_work_t::static_query` returns `untracked`.
    - Added `asio_post_alloc_t` / `to_asio_post_alloc` for fancy-pointer allocators (`FancyPointerAlloc`), minimal P0443 executor SFINAE fallbacks (`post_or_execute`, `prefer_tracked_or_identity`), empty-allocator `copy_alloc_safe()`, and `[[maybe_unused]]` local typedef annotations for GCC 12 / Clang 14 `-O3 -Werror`.
  - **Tests & packaging**: Fixed missing `<asio/detached.hpp>` includes in real-Asio tests/packaging checks (`consumer_asio_inc.cc`, `check_asio_1_0_symbols.py`, `test_v05_asio_*`), fixed Linux `test_v02_alloc_interpose.cc` syntax and `-Werror=nonnull-compare`, fixed `test_v04_wave1_cxx_noexcept.cc` `-Werror=address`, fixed `test_v05_asio_upgrade.cc` `run_backlog` `unpinned` worker barrier and libstdc++ `MinimalErasedExecutor` `noexcept` move, guarded GCC ASan symmetric-transfer stack depth (`GCC Bug 100897`) and `-O3` `aligned_alloc` elision, and gated mock-only silent-drop tests under `SLUICE_INTERNAL_ASIO_MOCK`.

### Added
- **CI Linux GCC 12 / Clang 14 + real Standalone Asio 1.39.0 gate (`.github/workflows/ci.yml`)**: Added `linux-asio-139-compat` matrix job (`gcc-12`, `clang-14`) pinned to official `asio-1-39-0` (`190a8d8daf1cc62909b4e0c72ff491ba264ca98e`), running full Release CTest, TSan chaos 5-round repeats (`test_asio_chaos`, `test_v05_asio_cq_bridge_chaos`), and `test_install_package.sh --asio-prefix`.

## [0.5.0] - 2026-12-07

### Added
- **Zero-overhead native C++20 coroutines (`<sluice/cxx/coro.hpp>` & `<sluice/cxx/coro_exceptions.hpp>`; PR #25 / Issue #23)**:
  - **Two-tier header split (0 new C99 ABI symbols; `SLUICE_1.4` 71 exports unchanged)**:
    - Core exception-free/RTTI-free `<sluice/cxx/coro.hpp>` (`Sluice::cxx_coro`): `Task<T>` / `ExpectedTask<T>`, inline `slc_op_storage_t` zero-allocation awaiters, `CoroFrameArena`, `CoroCqDispatcher`, structured `CoroScope` concurrency (with lock-free `<atomic>` `spawn`/`join` coordination and zero `<mutex>`), `SLUICE_CXX_HAS_LOCKFREE_WAKE_NOTIFY` platform split macro, and GCC 12.2 coroutine temporary-lifetime guardrails (0 `co_return co_await`, 0 nested `co_await`).
    - Independent opt-in `<sluice/cxx/coro_exceptions.hpp>`: `ThrowingTask<T>` and throwing convenience layer strictly isolated from `-fno-exceptions` core builds.
  - **Verification, packaging & example**: 12 compile-fail negative controls, `test_v05_coro_{runtime,noexcept,exceptions,chaos}`, cross-DSO zero-allocation interposition (`delta_malloc=0 / delta_free=0` + dual negative controls), `examples/cxx20_coro_pipeline.cc`, Clang UBSan `-fno-sanitize=function` coroutine target workaround, and `check_cxx_includes.py` expanded to **16/16** headers (14 core + 2 opt-in exception).
- **Standalone Asio adapter upgrade to `SLUICE_1.3`/`1.4` (`<sluice/asio.hpp>`; PR #26 / Issue #24)**:
  - **Zero `SLUICE_1.0` symbol creep**: Legacy `SLUICE_1.0` Asio paths remain strictly bound to `@SLUICE_1.0` symbols with zero unintended `1.1`–`1.4` symbol pulls, verified by `tests/scripts/check_asio_1_0_symbols.py` across Mach-O and MinGW-w64 COFF (4 positive TUs × 4 configs + 7 negative controls) and `tests/scripts/test_abi_1_0_compat.sh --self-test-elf-verifier` (71-symbol ELF bucket verifier).
  - **Token Mode & `basic_cq_asio_bridge` (`SLUICE_1.4`)**: External `io_context`/`strand` single-consumer CQ bridge using pure atomic wake flags, unified atomic `phase_word_` linearization (`kDestroying` / `kExposedBit`), zero hidden background threads, zero `asio::system_executor`, end-to-end zero-allocation hot path (`dm_full==0 && df_full==0`), and documented operational boundaries in `KNOWN_LIMITATIONS.md` (§7–§9).
  - **CMake & packaging hardening**: 4-step Asio discovery/validation in `CMakeLists.txt` and `cmake/SluiceConfig.cmake.in` with transitive ordinary-vs-`SYSTEM` include ordering, bracket-depth-aware multi-config generator-expression sanitizer evaluation (`CONFIG`/`NOT`/`OR`), per-config C99 UBSan linker support, and dual-mode `tests/scripts/test_install_package.sh` with real `mv` install-tree relocation verification.

### Fixed
- **PR #26** (`81098e5`): Fixed GCC 12.2 coroutine temporary-lifetime `heap-use-after-free` in `include/sluice/asio.hpp` (`awaitable_*_coro` adapters via non-coroutine IIFE), fixed `trylock` lost-wakeup and inner-loop deadline checks in `examples/c99_host_backpressure_cq.c` and `examples/cxx_host_token_lane_pool.cc`, and expanded `.github/workflows/ci.yml` with Asio ASan/UBSan/TSan and chaos repeat checks.

## [0.4.0] - 2026-12-06

### Added
- **`SLUICE_1.4` Wave 1 C99 ABI (+7 symbols, 71 total exports; PR #20 / Issue #17)**:
  - **Non-blocking `ByteGate` probe & configurable slot preallocation**: `slc_gate_try_acquire` (`SLC_ERR_BUSY` on contended lock or insufficient budget with zero allocation and zero side effects), plus `slc_gate_options_t` extended from `56 B` to `64 B` with `prealloc_lease_slots` (`[0, 1u << 20]`, default `64`) and backward-compatible `slc_gate_options_init` layout negotiation (`SLC_ABI_VERSION_1_3` / `SLC_ABI_VERSION_1_4`).
  - **Intrusive zero-allocation task submission**: 128-byte `slc_task_node_t` (`slc_task_node_init`, `slc_engine_post_node`, `slc_group_submit_node`) with worker dequeue retirement prior to callback invocation, enabling caller-owned node reuse without internal `TaskNode` heap allocations.
  - **`ResourceLane` dedicated Token Mode**: `SLC_LANE_FLAG_PERMIT_TOKEN`, `SLC_CQ_EVENT_LANE_PERMIT`, `slc_permit_token_t`, `slc_lane_permit_t`, `slc_lane_try_acquire_permit`, `slc_lane_acquire_permit_async`, `slc_lane_release_permit`, and inline `slc_cq_event_extract_permit` for external event-loop permit ownership without `leaf_fn`/`done_cb` execution (mutually exclusive with `slc_lane_run_*`, returning `SLC_ERR_INVALID_ARG` on cross-mode calls).
  - **Zero-alloc `GroupCancelSnapshotTable` overflow chain**: Intrusive single-linked overflow chaining on `OpState`, eliminating heap growth beyond the inline table when more than 64 `TaskGroup`-bound operations are queued concurrently.
  - **Frozen `SLUICE_1.3` compatibility & Wave 1 C++ wrappers**: Frozen `tests/abi/v1_3/sluice/sluice_c.h` (`test_v04_abi_v13_compat`), C++17/20 Wave 1 wrappers (`TaskNode`, `EngineRef::post_node*`, `TaskGroupRef::submit_node*`, `ByteGateRef::try_acquire`, `PermitGuard`/`TypedPermitGuard`, `TokenResourceLane`/`TypedTokenResourceLane`/`TokenLaneRef`/`TypedTokenLaneRef`, `CqEvent::has_permit`/`take_permit*`), and two zero-socket host reference examples (`examples/c99_host_backpressure_cq.c`, `examples/cxx_host_token_lane_pool.cc`).
- **First-class zero-overhead C++17/20 modular API (PR #12 / Issue #11, PR #19 / Issue #14)**:
  - **13 core `-fno-exceptions -fno-rtti` headers + opt-in exceptions**: `<sluice/cxx.hpp>` and `include/sluice/cxx/*.hpp` (`error`, `span`, `expected`, `types`, `config`, `op`, `engine`, `gate`, `lane`, `cq`, `committer`, `group`) plus independent opt-in `<sluice/cxx/exceptions.hpp>` (`ErrorCategory`, `SluiceError`, `or_throw` with compile-time `-fno-exceptions` guard), introducing 0 new DSO symbols and preserving `@SLUICE_1.0` symbol bindings on legacy paths.
  - **Typed & zero-alloc ergonomics**: `Expected<T, Error>`/`Status`, `Span<T>`/`ByteSpan`, `InPlaceTask`/`InPlaceTaskStorage`, `OpStorage`/`CheckedOpStorage`, `CqNode`/`CheckedCqNode`, `ValueSlot` + `ValueOrderedCommitter`, `TypedOrderedCommitter`, `SlotWorkspaceOps::for_type*`/`TypedSlotWorkspaceOps`, `LaneOps::for_permit*`/`TypedResourceLane`, callback-safe 8-byte `GateRef`/`LaneRef`/`TypedLaneRef`/`GroupRef`/`CqRef` views, and `-DSLUICE_CXX_FORBID_HEAP_ALLOC=1` boxed-overload deletion.
  - **Packaging, include hygiene & examples**: CMake targets `Sluice::c` and `Sluice::cxx`, relocatable `pkg-config` (`cmake/sluice.pc.in`), two-tier include/DAG checker (`tests/scripts/check_cxx_includes.py`, 14/14 headers), cross-DSO zero-allocation verification (`test_cxx_api_64_coverage`, `test_cxx_phase2_runtime`, `test_v04_wave1_cxx_runtime`), and runnable examples (`examples/cxx_sync_pipeline.cc`, `examples/cxx_zero_alloc_cq.cc`).
- **Zero-socket `Core-Bench-1` microbenchmark suite (PR #15 / Issue #13, updated in PR #20)**:
  - Added `benchmarks/core_net_bench.cc` (`core_net_bench` under `SLUICE_BUILD_BENCHMARKS=ON`) covering Bench-1A (`ByteGate` multi-thread contention & elephant/mouse isolation), Bench-1B (`CompletionQueue` multi-producer wake coalescing), Bench-1C (`ACTIVE` deadline scan & `TimerHeap` cancel scaling), and Bench-1D (`slc_engine_post` vs `slc_engine_post_node` barrier-burst `malloc`/`free` interposition across `B ∈ {512, 2048, 8192}`, verifying `delta_malloc=0, delta_free=0` for `slc_engine_post_node` vs `7,172`–`8,132` allocations for `slc_engine_post` at `B=8192`), with a 9-run statistical protocol (`--runs >= 7` non-smoke gate, machine/clock/noise telemetry).
- **Expanded formal verification (PR #20)**:
  - Expanded `formal/check_op_lifecycle.py` to **24 scenarios** (12 `ByteGate` + 10 `ResourceLane` + 2 `TokenLane`, **3,932,215** reachable states, **54,810** terminal states, 0 violations) and **12/12** `--self-test` mutation checks.

### Performance
- **0-ABI `DeadlineRbTree` & `TimerHeap` reverse index (PR #18 / Issue #16)**:
  - Merged mutually exclusive `ByteGate`/`ResourceLane` `OpState` fields into `OpState::KindPayload` (preserving `232 B` `sizeof(OpState)`), added generic `IntrusiveRbTree<Traits>` + `DeadlineRbTree` for `O(log Q)` `ACTIVE` deadline expiration, and added `O(log M)` `TimerHeap` reverse indexing (`timer_heap_idx_`) with heap-head-only `wake_cv_` notifications.
  - On Apple M4 (`macOS 15.7.9`, `Core-Bench-1` Bench-1C 7-run median), reduced `C1_active_gate_Q10000` `fast_probe_max_us` from **418.46 us to 189.75 us** (`-54.7%`, `2.21×` speedup) and `C2_timer_heap_cancel_M1000` `cancel_p99_us` from **8.71 us to 0.50 us** (`-94.3%`, `17.42×` speedup; `M=5000` P99 `8.79 -> 1.33 us`, `M=10000` P99 `10.67 -> 3.00 us`).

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
