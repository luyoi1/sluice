# Post-v0.9 / v1.0+ Strategic Roadmap (Pre-Research)

> **Status: Non-Normative Pre-Research & Planning**
>
> All post-`v1.0.0` directions described in this document are **pre-research and non-normative planning** curated from internal architecture analysis (grounded in Sluice `v1.7.0` / `SLUICE_1.10` 102-symbol baseline on `SOVERSION 1` and 2025–2026 external specifications). Nothing in this document alters existing `SLUICE_1.0`..`1.10` binary contracts, header invariants, or committed deliverables. Proposed future additions remain strictly additive (or live in external packages/opt-in modules) so that `libsluice` stays zero-dependency, zero-hidden-thread, and forward-ABI-stable.

---

## Executive Summary

Sluice's core differentiator is its **zero-dependency, deterministic concurrency and admission-control runtime** exposed through a strict pure C99 ABI (`SLUICE_1.0`..`1.10`, 102 exported symbols) and zero-allocation C++17/20/23 headers (34 checked headers: 32 core + 2 opt-in exception). The five tracks below capture how Sluice expands ecosystem reach, observability, and long-term governance **without bloating `src/core/` or destabilizing `Sluice::c`**:

1. **Track 1 — C++26 `std::execution` (P2300 / P2079 / P3149 / P3552)**: Zero-ABI Layer 3 interop from the `v0.8.2` MVP through the landed `v0.10.0+` Phase B (`include/sluice/execution.hpp` + `execution_coro.hpp`) to full standard-library/`stdexec` dual-mode bridging (`SLUICE_EXEC_STD_INTEROP` + C++23 `cxx/std_compat.hpp` + opt-in C++20 Named Modules + `MicroScheduler` P2300 adapter).
2. **Track 2 — Cross-Language Safe Bindings via Pure C99 ABI**: In-tree zero-dependency pure C11 Python binding (`bindings/python/`, `_sluice_ext` + opt-in `_control_ext`/`_telemetry_ext`/`_ipc_ext`, 3.10–3.14 & 3.13t/3.14t-safe + `ShmSlabPool`/Arrow/DLPack zero-copy IPC + PEP 734 subinterpreters + `anyio` + 3.15 `abi3t` guard + PEP 561 stubs) and in-tree zero-dependency Rust crates (`bindings/rust/`, `sluice-sys` / `sluice` / cross-platform pure-Rust `sluice-ipc` / 0-`tokio` `sluice-tower` + runtime-agnostic `CqReactor` trait + `ShmSlabPool`/`ShmShardedChannel` + opt-in `vendored` build). In-tree Zig and Go bindings are explicit **permanent non-goals** (see §2.3).
3. **Track 3 — Hybrid I/O + Deterministic Compute (`io_uring` / `kqueue` / IOCP)**: Optional Layer 4 reactor adapters built on `CompletionQueue`'s Dekker-fenced `wake_fn`, `ByteGate` ingress backpressure, and `MANUAL_PULL` zero-copy egress (`modules/net` ships Linux persistent `EPOLLET`, modern `io_uring` with `IORING_OP_FUTEX_WAIT` 64-Ring wakeup, `FIXED_BUF + SEND_ZC`, `SINGLE_ISSUER`/`DEFER_TASKRUN`/`REGISTER_RING_FDS`/`MSG_RING`/`FIXED_FILES`/65,535-slot multishot/`writev`/`UdsStream` `SCM_RIGHTS`, zero-crypto `AsyncByteStream`/`BioTransportAdapter`, `SO_KEEPALIVE` + zero-alloc `TcpConnectionPool<MaxConns>`, UDP `recvmmsg`/`sendmmsg`, macOS persistent `EV_CLEAR` `kqueue`, and Windows `IOCP` pre-posted `AcceptEx` / dense `wait_writable` & `WSAPoll`).
4. **Track 4 — Production Observability (`TraceRing` → Perfetto / OTLP / USDT / eBPF)**: Out-of-band, zero-hot-path exporters mapping `SLUICE_1.6`/`1.10` `TraceRing` (`cause_id` + Seqlock `SLC_FLAG_TRACE_OVERWRITE_OLDEST` flight-recorder) and `SLUICE_1.3`/`1.7` `slc_latency_hist_t` onto native `.pftrace`, zero-alloc `LiveTraceAnalyzer<TableCap>` + `AlertHook`, OTLP metrics/traces (`HdrHistogram`, `TaskGroupSnapshot`, & OTLP `ExponentialHistogram`), and zero-writable-global Linux USDT probes (`-DSLUICE_ENABLE_USDT=ON`: 11 Core + 9 Module probes + `tools/ebpf/*.bt`).
5. **Track 5 — `v1.0` Packaging, Fuzzing & Long-Term ABI Governance**: One-time `SOVERSION 0 → 1` cut while preserving the `SLUICE_1.0..1.x` version chain, `abidiff` CI gate (wired in `v0.13.0`), Bazel BCR / vcpkg / Conan 2 / Nix / Homebrew recipes, and ClusterFuzzLite (`cflite.yml`) → OSS-Fuzz onboarding (building on 11 dual-mode libFuzzer harnesses and `tests/test_abi_layout_golden.c`).

---

## Baseline Alignment Note (`v0.8.0` → `v1.7.0` / `SLUICE_1.10`)

Original pre-research was anchored at `v0.8.0`. At the `v1.7.0` (`SLUICE_1.10`) baseline on `SOVERSION 1`, all pre-GA and `v1.1`–`v1.7` foundations are landed in-tree with strict 0-Core-ABI stability (all opt-in modules and bindings default `OFF` with zero unintended core ABI drift):

- **Core C99 ABI (`SLUICE_1.10` 102-symbol baseline)**: **102** exported symbols (`SLUICE_1.0`..`1.10`, `SOVERSION 1`, `MACHO_COMPATIBILITY_VERSION 1.0.0`, `MACHO_CURRENT_VERSION 1.10.0`), zero Core ABI changes across `v1.4.0`–`v1.7.0`.
- **Track 1 Phase B + `stdexec` Interop + Split Headers & C++20 Modules**: `include/sluice/execution.hpp` (`Sluice::execution`) + `<sluice/execution_coro.hpp>` + `MicroScheduler` P2300 adapter, 8+5 physical split headers (`cxx/coro/*.hpp`, `asio/*.hpp`), C++23 `cxx/std_compat.hpp`, and opt-in `-DSLUICE_BUILD_CXX_MODULES=ON` with per-export-set `CXX_MODULES_DIRECTORY` external `find_package` support.
- **Track 2 Python & Rust Bindings**: `bindings/python/` (`_sluice_ext` + `_control_ext`/`_telemetry_ext`/`_ipc_ext`, 3.10–3.14 & 3.13t/3.14t-safe + multi-D DLPack `ShmSlabPool`/Arrow + PEP 734 subinterpreters + `anyio` + `abi3t` guard) and `bindings/rust/` (`sluice-sys` / `sluice` with runtime-agnostic `CqDriver` & `sleep_until_ns` / cross-platform pure-Rust `sluice-ipc` on Linux+macOS+Windows / 0-`tokio` `sluice-tower`).
- **Track 3 & 4 Opt-In Modules (6 modules)**: `modules/telemetry` (`LiveTraceAnalyzer<1024>`, `FixedSpanWireWriter`, `TaskGroupSnapshot`, `module_usdt.hpp` 9 module probes + 4 `tools/ebpf/*.bt` scripts), `modules/micro` (NUMA-local-first stealing & wakeup, Win32 >64-core processor groups, `pin_cpu_ids`, `MicroScheduler`, `MicroLatencyHist`), `modules/net` (`IORING_OP_FUTEX_WAIT`, `AsyncByteStream`/`BioTransportAdapter`, `SO_KEEPALIVE` + `TcpConnectionPool<MaxConns>`, `FIXED_BUF + SEND_ZC`, persistent `EPOLLET`, persistent `kqueue EV_CLEAR`, IOCP dense `wait_writable` + pre-posted `AcceptEx`, UDP batching), `modules/coro_ext` (`BroadcastChannel`, `Oneshot`, `AsyncErrScope`/`BoundedAsyncScope`/`BoundedAsyncErrScope`, rvalue-safe `operator|`), `modules/control` (`CircuitBreaker` slow-call + HalfOpen warmup + 4 formal BFS checkers), `modules/ipc` (`libsluice_ipc 1.2` `SOVERSION 1` **41** symbols, `ShmSlabPool` `owner_id` + `ShmBroadcastHub<N>` + `ShmCreditLedger`, `ShmShardedChannel<N>`, bidirectional `ShmRingNetBridge`, macOS 14.4+ shared futex & Win32 named `CreateEventW` wake).
- **Track 5 Packaging, ABI & Fuzzing Infra**: Modular CMake + `MODULE.bazel`/`BUILD.bazel` + `packaging/{vcpkg,conan,nix,homebrew}/`, OIDC `publish-{python,rust}.yml`, `tools/verify_offline_packaging.py` (7/7 offline checks), 11 dual-mode libFuzzer harnesses, `tests/test_abi_layout_golden.c` (24 C99 struct layouts), `.clusterfuzzlite/` + soft-gated `cflite.yml`, arch-aware dual-gate `abidiff` CI (`tests/abi/baseline/libsluice_{1_0_ga,1_10}_x86_64.xml` & `libsluice_ipc_1_2_x86_64.xml`), and `docs/benchmarks/v140_linux_soak_and_perf.md` (600 s soak `0.0000%` RSS drift).
- **Formal Model Checkers**: **24** exhaustive BFS model checkers (**9** core + **15** module) across `formal/check_*.py` and `modules/{control,coro_ext,ipc,micro,net}/formal/check_*.py`.

---

## Track 1: C++26 `std::execution` (P2300 / P2079 / P3149 / P3164 / P3552)

### 1.1 WG21 Ratification Status (C++26 DIS — Sofia 2025 / Kona 2025 / Croydon Mar 2026)

| Proposal | Topic | C++26 Status | Relevance to Sluice |
| :--- | :--- | :--- | :--- |
| **P2300R10** | `std::execution` (Senders/Receivers) | **Adopted** | Core lazy `sender` / `receiver` / `operation_state` / `scheduler`, three channels (`set_value`, `set_error`, `set_stopped`), `completion_signatures<...>`, queryable env, `inplace_stop_source` / `inplace_stop_token`. |
| **P2079** | Parallel scheduler (*System execution context*) | **Adopted** | Default `get_parallel_scheduler()` complements domain schedulers like Sluice `Engine` (`P0/P1/P2`, Fast/Slow deficit aging, cgroup topology, `ByteGate`/`ResourceLane` admission). |
| **P3149** | `async_scope` | **Adopted** | Structured concurrency scopes (`counting_scope`, `simple_counting_scope`, `spawn`, `spawn_future`); maps onto `ScopedTaskGroup`. |
| **P3164** | Diagnostics for sender expressions | **Adopted** | Early non-dependent sender validation to shrink template backtraces. |
| **P3552** | `std::execution::task` | **Adopted** | Lazy coroutine-to-sender bridge with symmetric transfer and scheduler affinity. |
| **P3300** | Asynchronous Parallel Algorithms | **Deferred to C++29** | Alongside standardized async networking and time-based schedulers. |

### 1.2 Standard Contract Mapping onto Sluice (0-ABI, Layer 3 Header-Only)

1. **Immovable `operation_state` ↔ Sluice Inline Storage**:
   - `schedule(Engine&)` embeds `slc_task_node_t` (`SLUICE_1.4`, 128 B, align 8) and submits via `slc_engine_post_node()` — **strictly 0 heap allocations**.
   - `async_acquire(ByteGate&, ...)` and `async_acquire_permit(TokenResourceLane&, ...)` embed `slc_op_storage_t` (256 B, align 8) and submit via `slc_gate_acquire_async_ex()` / `slc_lane_acquire_permit_async()` — constructed in-place via guaranteed copy elision in `connect(sndr, rcvr)`.
   - `when_drained(TaskGroup&)` / `when_done(OrderedCommitter&)` embed `slc_cq_node_t` (48 B, align 8).
2. **`stop_token` / `inplace_stop_token` ↔ `slc_op_cancel()` (3-Clause L0 Storage Lifetime Contract)**:
   - On `start()`, query `auto st = get_stop_token(get_env(rcvr))`. If `st.stop_requested()` pre-start, immediately call `set_stopped(std::move(rcvr))` without touching L0.
   - If L0 returns `SLC_PENDING`, emplace `stop_callback_for_t<decltype(st), CancelCb>` inline inside `operation_state` (zero heap allocation for `inplace_stop_token` and `never_stop_token`).
   - **Critical Lifetime Invariant (`include/sluice/sluice_c.h`)**: L0 may read/write `slc_op_storage_t` while `slc_op_cancel(op)` is executing. Therefore, `operation_state` must maintain a 2-bit atomic state (`kActive -> {kCompleting, kCancelling}`) so that:
     - Entering `complete_fn` unregisters/destroys the `stop_callback` (synchronizing with any concurrent `CancelCb` per P2300's `inplace_stop_callback` destructor guarantee) *before* invoking `set_value` / `set_error` / `set_stopped` (after which the caller may destroy `operation_state` immediately).
     - `CancelCb` never destroys `operation_state`; it only calls `slc_op_cancel(op)` and exits.
3. **Completion Signatures under `-fno-exceptions -fno-rtti`**:
   - Advertise `completion_signatures<set_value_t(Lease), set_error_t(sluice::cxx::Error), set_stopped_t()>` — never force `set_error_t(std::exception_ptr)` when `!__cpp_exceptions`.
   - Channel mapping: `SLC_OK -> set_value(...)`, `SLC_ERR_CANCELLED -> set_stopped()`, all other negative `slc_err_t` (`SLC_ERR_DEADLINE_EXCEEDED`, `SLC_ERR_OVERLOADED`, `SLC_ERR_ENGINE_CLOSING`, ...) `-> set_error(Error)`.
4. **Environment & Scheduler Queries**:
   - `EngineScheduler::query(get_forward_progress_guarantee_t)` conservatively reports `parallel` (not `concurrent`).
   - Sender environments expose `get_completion_scheduler<set_value_t>` returning the bound `EngineScheduler` to enable `continues_on` / `starts_on` fusion.
   - `sync_wait(sender)` must check `slc_thread_context_flags()` (`SLUICE_1.5`) before blocking: if `(flags & (SLC_THREAD_CTX_IN_CALLBACK | SLC_THREAD_CTX_IN_TIMER | SLC_THREAD_CTX_IN_WAKE_FN)) != 0`, fail fast with `Error(SLC_ERR_WOULD_DEADLOCK)`.

### 1.3 Phased Migration (`v0.8.2` → `v1.1+`)

- **Phase A (`v0.8.2` MVP — landed)**: Self-contained C++20 mini-P2300 CPOs/concepts (`sluice::exec::*`), `schedule`, `async_acquire`, `async_acquire_permit`, `then`, `upon_error`, `sync_wait` in `include/sluice/execution.hpp` (`Sluice::execution`), zero external deps, `-fno-exceptions -fno-rtti -DSLUICE_CXX_FORBID_HEAP_ALLOC=1`.
- **Phase B (`v0.10.0` — landed)**:
  - Added `get_env`, `get_stop_token`, `inplace_stop_source` / `inplace_stop_token` / `inplace_stop_callback`, 3-clause-safe cancellation bridge, `completion_signatures`, `get_completion_signatures(sndr, env)`, `upon_stopped` / `let_value` / `when_all` / `starts_on` / `continues_on`, and P3149 `counting_scope`.
  - Timer sender `schedule_after` / `schedule_at` landed alongside `SLUICE_1.7` (`v0.9.0`).
- **Phase C (`v1.1+` — `std::execution` Bridge & P3164 Diagnostics)**:
  - Add opt-in bridge macro `SLUICE_EXEC_STD_INTEROP` aliasing core tag types directly to `std::execution` (or `stdexec`) for zero-wrapper interoperability with `std::execution::sync_wait`, `when_all`, and P3552 `task`.
  - Extend P3149 compatibility and P3164 early sender diagnostics; **Core ABI Cost**: **0 new C symbols**.

---

## Track 2: Cross-Language Safe Bindings via Pure C99 ABI

**Core Principle**: Bindings live in **optional `bindings/` subprojects** (default `OFF`) or separate repositories/packages linking solely against `Sluice::c` (`libsluice`, `SLUICE_1.0..1.8` C99 ABI). Zero foreign-language runtime dependencies ever enter `libsluice`.

### 2.1 Rust (`sluice-sys` + Safe `sluice` + Tokio CQ Bridge)

- **`sluice-sys`**: `bindgen` over `<sluice/sluice_c.h>` (reimplementing the single `static inline` helper `slc_cq_event_extract_permit` directly in safe Rust bit-masking). Build resolution order: `pkg-config` → `cmake` → vendored source fallback.
- **Safe RAII Core (`sluice`)**:
  - `Engine`, `ByteGate`, `ResourceLane`, `TokenResourceLane`, `OrderedCommitter`, `TaskGroup`, `CompletionQueue` marked `Send + Sync`, with the `CompletionQueue` consumer/drain half marked `!Sync` to enforce single-consumer draining at compile time.
  - `#[must_use] pub struct LeaseGuard<'g>` (`Drop` calls `slc_gate_release`, exposes `.shrink(n)` / `.try_resize(...)`) and `PermitGuard<'l>` (`Drop` calls `slc_lane_release_permit`).
- **Two Zero-Hidden-Thread Async `Future` Patterns**:
  1. **Pattern A — Per-Op Callback `Future` (`Arc<OpCell>` + `AtomicWaker`)**:
     - `#[repr(C, align(8))] struct OpCell` holds `UnsafeCell<slc_op_storage_t>`, `AtomicPtr<slc_op_s>`, `AtomicWaker`, `AtomicU8` state, and `UnsafeCell<MaybeUninit<Result<...>>>`.
     - First `poll` calls `slc_gate_acquire_async_ex` with `Arc::into_raw(cell.clone())` as `cb_ctx`. `SLC_OK` resolves immediately; `SLC_PENDING` registers `cx.waker()` and re-checks state to prevent lost wakeups.
     - `extern "C" fn complete_cb` reclaims `Arc::from_raw(ctx)`, writes the result, release-stores `kDone`, and calls `waker.wake()` — strictly panic-free and obeying the Non-Blocking Callback Law (never calling `Handle::block_on` or blocking `slc_*` inside `complete_cb`).
     - **Cancellation safety (`tokio::select!` / timeout `Drop`)**: `Drop` calls `slc_op_cancel(op)`. Because `Arc<OpCell>` keeps `slc_op_storage_t` alive until *both* `Drop` (after `slc_op_cancel` returns) and `complete_cb` drop their clones, Sluice's 3-clause storage lifetime contract holds unconditionally.
  2. **Pattern B — Zero-Per-Op-Alloc CQ Driver for Tokio (`TokenResourceLane` + `CompletionQueue`)**:
     - Fixed slab of `OpSlot`s (`slc_op_storage_t` + `AtomicWaker` + result).
     - `wake_fn` writes 1 byte to a non-blocking `eventfd`/`pipe` wrapped in `tokio::io::unix::AsyncFd` (or wakes a single Tokio driver task via `AtomicWaker`). **Zero hidden OS threads**; the driver drains `slc_cq_drain()` in batches of 64 and wakes slab `AtomicWaker`s. Ideal for high-QPS proxies combining `TokenResourceLane` and `MANUAL_PULL` `OrderedCommitter`.

### 2.2 Python 3.10+ & 3.13t / 3.14t Free-Threaded (In-Tree Pure C11 `bindings/python/`)

- **Landed in `v0.12.0` (`-DSLUICE_BUILD_PYTHON=ON`, default `OFF`, also standalone)**: Instead of an external `nanobind` package, Sluice ships an in-tree **zero-dependency pure C11 CPython C-API extension** (`bindings/python/`, target `_sluice_ext`) wrapping `SLUICE_1.0..1.8` with zero external Python dependencies (stdlib only).
- **Free-Threaded (`PEP 703` / `PEP 779`) & Subinterpreter Safety**:
  - Uses PEP 489 multi-phase initialization and declares `Py_MOD_GIL_NOT_USED` so CPython 3.13t/3.14t does not silently re-enable the GIL on import.
  - Does **not** define `Py_LIMITED_API`; pairs short, non-detaching leaf-level `Py_BEGIN_CRITICAL_SECTION` regions with a 64-bit lock-free atomic handle guard (`CLOSING | CLOSED | active_calls`) around GIL-released C calls.
- **Execution Model Rule**: **Zero Python C-API calls on Sluice threads.** No `PyGILState_Ensure`, no `Py_INCREF`/`Py_DECREF`, and no Python callbacks ever execute on Sluice worker, timer, or `wake_fn` threads:
  - `OrderedCommitter` (`MANUAL_PULL`): uses `destroy_artifact = NULL` and a 1-based slot array (`1..window`); all `Py_DECREF` calls occur strictly on calling Python threads, with persistent `ready_node` retired via Lifetime A FIFO fence or Lifetime C teardown.
  - `asyncio` CQ bridge: non-blocking `FD_CLOEXEC`/`O_NONBLOCK` wake transport (`eventfd` on Linux, `pipe` on macOS/BSD, loopback `socketpair` on Windows) with 3-step `seq_cst` edge coalescing, `PyOpBox` pinned until `slc_cq_drain()`, immediate release on cancel-vs-grant races, Lifetime C teardown, and `owner_pid` `fork()` protection.

### 2.3 Permanent Non-Goals: In-Tree Zig & Go Bindings

To keep Sluice's maintenance surface focused and avoid diluting test/CI depth across secondary ecosystems, **in-tree Zig and Go bindings are permanently out of scope** (removed from the roadmap at `v1.6.0`):

- Sluice's first-class in-tree binding matrix is **C99 (`Sluice::c`)**, **C++17/20/23 (`Sluice::cxx*`)**, **Python (`bindings/python/`)**, and **Rust (`bindings/rust/`)**.
- External third-party consumers in Zig (`@cImport` over `<sluice/sluice_c.h>`), Go, or any other language remain free to consume the frozen `SLUICE_1.0..1.10` pure C99 ABI (`SOVERSION 1`) and `libsluice_ipc 1.2` C99 facade directly with zero upstream support obligations.

---

## Track 3: Hybrid I/O + Deterministic Compute (`io_uring` / `kqueue` / IOCP)

### 3.1 Core Architectural Invariant

Sluice remains **zero-socket, zero-hidden-thread deterministic compute + admission control**. `CompletionQueueCore::enqueue_link()` (`src/core/completion_queue.h`) already implements formally verified Dekker-fenced wakeup coalescing (`wp_` + `ww_`, verified in `formal/check_completion_queue.py`), firing `wake_fn` **at most once per empty→non-empty transition**.

### 3.2 Cross-Platform `CompletionQueue::wake_fn` → Native Reactor Matrix

| Platform | Reactor Primitive | Exact `wake_fn(wake_ctx)` Action | Kernel Minimum / Properties |
| :--- | :--- | :--- | :--- |
| **Linux (Modern)** | `io_uring` (`SINGLE_ISSUER \| DEFER_TASKRUN`) | Populate stack `io_uring_sqe` (`io_uring_prep_msg_ring(sqe, target_ring_fd, 0, kSluiceTag, 0)`) and call `io_uring_register_sync_msg(sqe)` (`IORING_REGISTER_SEND_MSG_RING` on fd `-1`) | **Linux ≥ 6.12**. Injects a CQE directly into the I/O ring with no source ring fd and no `eventfd` read overhead. |
| **Linux (Universal)** | `io_uring` or `epoll` | Write `uint64_t one = 1` to `EFD_NONBLOCK` `eventfd` armed with multishot `IORING_OP_POLL_ADD` (`IORING_POLL_ADD_MULTI`, Linux ≥ 5.13) | **Linux ≥ 5.1**. Lock-free, async-signal-safe, zero heap allocation; works across older container kernels (e.g., Debian Bullseye 5.10). |
| **macOS / BSD** | `kqueue` | `EV_SET(&ev, ident, EVFILT_USER, 0, NOTE_TRIGGER, 0, NULL); kevent(kq, &ev, 1, NULL, 0, NULL);` (registered with `EV_ADD \| EV_CLEAR`) | Thread-safe, non-blocking, double-coalesced (Sluice `wp_` + `EV_CLEAR`). |
| **Windows** | IOCP | `PostQueuedCompletionStatus(hIocp, 0, kSluiceCqKey, NULL);` | Thread-safe, non-blocking; wakes `GetQueuedCompletionStatusEx` directly. |

**Safety & Teardown Invariants**:
1. Inside `wake_fn`, `SLC_THREAD_CTX_IN_WAKE_FN` is active: perform only the single non-blocking OS notification call — zero `slc_*` re-entry, zero locks, zero heap allocations.
2. **Lifetime C (`include/sluice/sluice_c.h`)**: Keep `target_ring_fd` / `efd` / `kq` / `hIocp` alive until `slc_cq_close(cq)` + `slc_cq_destroy(cq) == SLC_OK` (proving `ww_ == 0`, so no in-flight `wake_fn` can touch `wake_ctx`).

### 3.3 `ByteGate` + `io_uring` Provided Buffer Rings & `MANUAL_PULL` Zero-Copy Egress

1. **Ingress Backpressure (`IORING_REGISTER_PBUF_RING` + `ByteGate`)**:
   - Register a fixed buffer slab (`N × B` bytes) via `io_uring_register_buf_ring` (Linux ≥ 5.19) for multishot `IORING_OP_RECV` (`IOSQE_BUFFER_SELECT`), sizing `ByteGate.total_bytes` to the memory cap.
   - Probe `slc_gate_try_acquire()` (`SLUICE_1.4`, zero-wait) or enqueue `slc_gate_acquire_async_ex()` targeting the reactor's `CompletionQueue` before replenishing buffers.
   - On `SLC_ERR_BUSY` / `SLC_ERR_OVERLOADED`, withhold `io_uring_buf_ring_advance()` / pause multishot recv to engage kernel TCP receive-window backpressure without OOM.
   - Shrink leases in-place post-parse/compression via `slc_gate_shrink_lease()` (`SLUICE_1.2`) or `slc_gate_try_resize_lease()` (`SLUICE_1.5`).
2. **Zero-Copy Ordered Egress (`SLUICE_1.5` `MANUAL_PULL` `OrderedCommitter` + `IORING_OP_SEND_ZC`)**:
   - Bind `ready_cq_or_null` to the reactor's CQ in `SLC_COMMITTER_DRAIN_MANUAL_PULL` mode.
   - On `SLC_CQ_EVENT_COMMITTER_READY`, drain via `slc_committer_drain_ready()`:
     - When SQ/socket budget permits: `sink_fn` submits `io_uring_prep_send_zc` (or registered-buffer `send_fixed`) and returns **`SLC_COMMIT_OWNERSHIP_TAKEN (2)`** (1-to-1 handoff, zero copy). Upon `IORING_CQE_F_NOTIF`, destroy the artifact and call `slc_gate_release()`.
     - When saturated: `sink_fn` returns **`SLC_ERR_BUSY`**, leaving the head artifact intact until send completions re-drive `slc_committer_drain_ready()`.
3. **Packaging**: Optional Layer 4 header-only adapter `include/sluice/io_uring.hpp` (`Sluice::io_uring`, CMake `COMPONENTS IoUring`) alongside `Sluice::asio` — **0 ABI changes**, **0 core dependencies**.

---

## Track 4: Production Observability (`SLUICE_1.6` `TraceRing` → Perfetto / OTLP / USDT)

### 4.1 Out-of-Band Collector Pattern

`SLUICE_1.6` `TraceRing` (`src/core/trace_ring.h`) keeps hot paths overhead-free: default-off is 1 relaxed atomic load + cold branch (`trace_ring_capacity == 0` allocates 0 B); active mode is a lock-free Vyukov sequence-slot MPSC ring (`TraceSlot` = 128 B cache-line isolated; `slc_trace_event_t` = 64 B zero-padding; drop-newest `dropped_events_`).

**Rule**: Never run protobuf encoding, string formatting, or network I/O on Sluice worker threads. Run an opt-in host collector draining `slc_engine_drain_trace(eng, buf, 4096, &n, &dropped, &flags)` every 10–50 ms (e.g., 100k ev/s × 50 ms = 5,000 events, fitting comfortably in a 16,384-slot ≈ 2 MiB ring) alongside lock-free `slc_*_get_stats()` and `slc_*_get_latency()`.

### 4.2 Target A — Zero-Dependency Perfetto `.pftrace` Wire Emitter

Chrome Trace JSON (`examples/trace_chrome_json_export.cc`) expands ~10–20× on disk and degrades in Perfetto UI beyond ~1M events. A ~250-LOC zero-dependency Protobuf wire writer (no `libprotobuf`, no Perfetto SDK) emitting raw `Trace` → `TracePacket` delivers native speed:

- **Track Topology (`TracePacket.track_descriptor`, field 60)**: Deterministic `TrackDescriptor` (`uuid` field 1, `name` field 2) per `(primitive, obj_id)` plus Counter Tracks (`TrackDescriptor.counter`) for periodic `slc_gate_get_stats()->used_bytes` / `slc_lane_get_stats()->active_permits`.
- **Event Slices (`TracePacket.track_event`, field 11; `timestamp`, field 8 = `ev.ts_ns`)**:
  - `SLC_TRACE_EV_WAITING` / `STARTED` → `TYPE_SLICE_BEGIN (1)`
  - `SLC_TRACE_EV_WOKEN` / `FINISHED` / `CANCELLED` → `TYPE_SLICE_END (2)`
  - `SLC_TRACE_EV_CANCEL_TRIGGER` / `FAST_GRANT` → `TYPE_INSTANT (3)`
  - Intern fixed enum labels (`SLC_WAIT_REASON_*`, `SLC_WAKE_REASON_*`, `SLC_CANCEL_SRC_*`) via `InternedData` + `trusted_packet_sequence_id` (~15× smaller than JSON).
- **1-to-N `cause_id` Causality Arrows (`flow_ids` field 47 / `terminating_flow_ids` field 48, `fixed64`)**:
  - Emit `flow_ids = [ev.cause_id]` on `CANCEL_TRIGGER` / wake-source events, and `terminating_flow_ids = [ev.cause_id]` on every affected victim's `CANCELLED` / `WOKEN` slice so Perfetto UI renders causal arrows directly.

### 4.3 Target B — OpenTelemetry (OTLP Metrics + Traces)

- **Always-On Metrics (Zero `TraceRing` cost)**:
  - Map `SLUICE_1.3` 24-bucket logarithmic `slc_latency_hist_t` (`slc_gate_get_latency`, `slc_lane_get_latency`) 1:1 to OTLP `HistogramDataPoint` (`explicit_bounds` field 7 [23 bounds in µs], `bucket_counts` field 6 [24 `fixed64` counts satisfying `N + 1` cardinality], `sum` field 5 = `sum_us`, `max` field 10 = `max_us`).
  - Export lock-free gauges/counters from `slc_*_get_stats()` (`used_bytes`, `queued_bytes`, `active_permits`, `reorder_window_occupancy`, `total_cancellations`, `dropped_events`).
- **Sampled / Diagnostic Traces (From `TraceRing`)**:
  - Reconstruct per-`ticket_id` 5-stage spans (`GateWait`, `LaneWait`, `QueueWait`, `Exec`, `CommitReorder`), correlating `ev.trace_id` to W3C 128-bit `trace_id`.
  - Map 1-to-N `cause_id` directly to OTLP **`Span.links` (field 13, `repeated Link`)** carrying `sluice.cancel_source` / `sluice.wake_reason` attributes.

### 4.4 Target C — Linux USDT Probes (`<sys/sdt.h>`) + eBPF

- **Opt-In Flag**: `-DSLUICE_ENABLE_USDT=ON` (default OFF, Linux-only, header-only `<sys/sdt.h>`, zero new `DT_NEEDED`, zero dynamic symbol exports — `.note.stapsdt` passes `audit_symbols.sh` cleanly).
- **Semaphore-Guarded Overhead**: `STAP_PROBE_ENABLED` keeps disabled probes to a single `nop` (0 cycles, 0 argument marshaling).
- **Placement Discipline**: Attached `uprobe` (`int3` trap) costs ~1–2 µs per hit (**50–100× slower** than `TraceRing::emit()` at ~15–25 ns). Place USDT probes exclusively on low-frequency control-plane/anomaly events, never on per-task hot paths:
  - `sluice:gate_overloaded`, `sluice:gate_budget_changed`, `sluice:lane_limit_changed`, `sluice:cancel_trigger`, `sluice:deadline_exceeded`, `sluice:committer_sink_error`, `sluice:trace_ring_drop`.
  - Enables live `bpftrace -e 'usdt:/usr/lib/libsluice.so.1:sluice:cancel_trigger { ... }'` triage with zero rebuilds.

---

## Track 5: `v1.0` Ecosystem Distribution & Long-Term ABI Governance

### 5.1 CMake `find_package` & `pkg-config` Polish

1. **`BUILD_SHARED_LIBS` Interop**: Default `SLUICE_BUILD_SHARED` from `BUILD_SHARED_LIBS` when defined (retaining explicit `-DSLUICE_BUILD_SHARED=...` override).
2. **Relocatable `cmake/sluice.pc.in`**: Emit `libdir=${prefix}/@CMAKE_INSTALL_LIBDIR@` and `includedir=${prefix}/@CMAKE_INSTALL_INCLUDEDIR@`, and verify `Libs.private` includes `-lpthread` and C++ stdlib (`-lstdc++`/`-lc++`) for static builds (`pkg-config --static --libs sluice` — required by `vcpkg_fixup_pkgconfig()` and Rust `sluice-sys`).
3. **`SluiceConfigVersion.cmake`**: Switch to `COMPATIBILITY SameMajorVersion` at `v1.0.0`.
4. **Component Parity**: Expose `Sluice_execution_FOUND` (`Sluice::execution`) alongside `c`, `cxx`, `cxx_coro`, and `Asio`.

### 5.2 vcpkg Port & Conan 2 Recipe Blueprint

- **vcpkg (`ports/sluice/`)**:
  - `vcpkg.json`: `"name": "sluice"`, `"version-semver": "1.0.0"`, `"license": "MIT"`, host deps (`vcpkg-cmake`, `vcpkg-cmake-config`), optional `"features": { "asio": { "dependencies": ["asio"] } }`.
  - `portfile.cmake`: `vcpkg_from_github` → `vcpkg_cmake_configure` (disable tests/examples/benchmarks, map `FEATURE_ASIO` to `-DSLUICE_ENABLE_ASIO`) → `vcpkg_cmake_install` → `vcpkg_cmake_config_fixup(CONFIG_PATH lib/cmake/Sluice)` → `vcpkg_fixup_pkgconfig()` → `vcpkg_install_copyright(FILE_LIST "${SOURCE_PATH}/LICENSE")`.
- **Conan 2 (`conanfile.py` for ConanCenterIndex)**:
  - `CMakeToolchain` + `CMakeDeps`; options `shared`, `fPIC`, `with_asio`.
  - `package_info()` sets `cmake_file_name = "Sluice"`, `pkg_config_name = "sluice"`, and mirrors the target DAG via `cpp_info.components`: `c` (libs `["sluice"]`, static defines `SLC_STATIC=1`/`SLUICE_STATIC=1`), `cxx` → `c`, `cxx_coro` → `cxx`, `execution` → `cxx`, `sluice` → `c`, optional `asio` → `c`, `asio::asio`.

### 5.3 `SOVERSION` Transition Policy (`0 → 1`, Preserving `SLUICE_1.x`)

Current state (`CMakeLists.txt`, `v1.7.0`): **`SOVERSION 1`** (`libsluice.so.1` / `@rpath/libsluice.1.dylib`), `MACHO_COMPATIBILITY_VERSION 1.0.0`, `MACHO_CURRENT_VERSION 1.10.0`, ELF version chain `SLUICE_1.0`..`1.10` (**102** exported symbols; strictly 0-Core-ABI in `v1.4.0`–`v1.7.0`; cut from `SOVERSION 0 → 1` at `v1.0.0` GA with `SLUICE_1.8` / 95 symbols). `libsluice_ipc` also ships with **`SOVERSION 1`** (`libsluice_ipc.so.1` / `@rpath/libsluice_ipc.1.dylib`, `MACHO_COMPATIBILITY_VERSION 1.0.0`, `MACHO_CURRENT_VERSION 1.2.0`, 41 `slc_ipc_*` symbols).

- **GA Policy (executed at `v1.0.0`)**: Performed the **one-time `SOVERSION 0 → 1` cut at `v1.0.0`** while **preserving the `SLUICE_1.0..1.x` symbol version chain intact**:
  - **Linux (ELF)**: `libsluice.so.1` (`SOVERSION 1`), continuing `cmake/sluice.lds` chain `SLUICE_1.0 -> SLUICE_1.1 -> ... -> SLUICE_1.9 -> SLUICE_1.10 -> SLUICE_1.11+` (never collapse/rename to `SLUICE_2.0`). All `1.x` releases stay permanently on `SOVERSION 1` with strictly additive version nodes.
  - **macOS (Mach-O)**: `@rpath/libsluice.1.dylib`, `MACHO_COMPATIBILITY_VERSION 1.0.0`, `MACHO_CURRENT_VERSION 1.x.0` (`1.10.0` at `v1.7.0`).
  - **Windows (PE/DLL)**: `sluice.dll` with exact `cmake/sluice.def` export whitelist (**102** symbols at `SLUICE_1.10`).
  - **Automated ABI Diffing**: Structural `libabigail` (`abidiff`) CI gate frozen against `tests/abi/baseline/libsluice_1_0_ga_x86_64.xml` via `tests/scripts/check_abidiff.sh` (retaining historical `libsluice_1_{7,8}_x86_64.xml` pre-GA snapshots).

### 5.4 Continuous Fuzzing (Existing `tests/fuzz/` → ClusterFuzzLite → OSS-Fuzz)

Building on the 11 dual-mode harnesses already in-tree (`tests/fuzz/{ordered_committer,gate_lane,trace_ring,cgroup_topology,abi_negotiation,timer_core,group_core,priority_pool}`, `modules/telemetry/fuzz/fuzz_pftrace_otlp`, `modules/net/fuzz/fuzz_http_framed_parser`, `modules/ipc/fuzz/fuzz_shm_ring_untrusted`) and `.clusterfuzzlite/` + soft-gated `.github/workflows/cflite.yml`:

1. Enable `ENABLE_CFLITE = true` in repository Actions variables for continuous PR & scheduled ASan/UBSan fuzzing.
2. Submit to **Google OSS-Fuzz** post-`v1.0.0` GA for continuous fuzzing and OpenSSF Scorecard coverage.

---

## Priority Matrix (Impact vs Effort vs Risk to Core Cleanliness)

| Initiative | Track | Impact | Effort | Core Cleanliness Risk | ABI Impact | Status / Target |
| :--- | :---: | :---: | :---: | :---: | :---: | :---: |
| **1. `SOVERSION 0→1` + `BUILD_SHARED_LIBS` + `abidiff` CI + Bazel/vcpkg/Conan 2/Nix/Homebrew** | T5 | **Very High** | Low–Med | **Zero** (build/CI only) | `SOVERSION 1`, preserve `SLUICE_1.x` | **Landed (`v1.0.0`–`v1.4.0`)** |
| **2. ClusterFuzzLite (11 harnesses incl. `fuzz_abi_negotiation` & `fuzz_shm_ring_untrusted` under ASan/UBSan)** | T5 | **High** | Low–Med | **Zero** (opt-in target) | 0-ABI | **Landed (`v0.13.0`–`v1.4.0`, soft-gated `cflite.yml`)** |
| **3. Zero-Dep Perfetto `.pftrace` Wire Emitter (`cause_id` → `flow_ids`) & `LiveTraceAnalyzer`** | T4 | **High** | Low | **Zero** (tool/module) | 0-ABI (`SLUICE_1.6`/`1.10`) | **Landed (`v0.10.0`–`v1.4.0`)** |
| **4. `execution.hpp` Phase B + `execution_coro.hpp` + C++20 Named Modules + `MicroScheduler`** | T1 | **High** | Medium | **Low** (Layer 3 header) | 0-ABI (`SLUICE_1.7`) | **Landed (`v0.10.0`–`v1.4.0`, `SLUICE_EXEC_STD_INTEROP`)** |
| **5. Python 3.13t/3.14t Free-Threaded (`bindings/python/` + `ShmSlabPool`/Arrow/DLPack + PEP 734 + `anyio` + `abi3t`)** | T2 | **Very High** (AI/ML wedge) | Medium | **Zero** (opt-in binding) | 0-ABI (`SLUICE_1.0..1.10`) | **Landed (`v0.12.0`–`v1.4.0`)** |
| **6. Rust `sluice-sys` + Safe `sluice` (`CqReactor`) + `sluice-ipc` (`ShmSlabPool`) + `sluice-tower`** | T2 | **High** | Medium | **Zero** (in-tree crate) | 0-ABI (`SLUICE_1.0..1.10`) | **Landed (`v0.13.0`–`v1.4.0`)**; crates.io publish |
| **7. OTLP Metrics/Trace Collector (`slc_latency_hist_t` + `control` snapshots)** | T4 | **Medium–High** | Low–Med | **Zero** (opt-in module) | 0-ABI (`SLUICE_1.3/1.6/1.7`) | **Landed (`v0.10.0`–`v1.4.0`)** |
| **8. Persistent `EPOLLET` / `io_uring` (`IORING_OP_FUTEX_WAIT`, `FIXED_BUF+SEND_ZC`, 65,535 multishot) / `AsyncByteStream` / `kqueue` / `IOCP`** | T3 | **High** (net/proxy) | Med–High | **Low** (opt-in module) | 0-ABI (`SLUICE_1.3..1.10`) | **Landed (`v0.11.0`–`v1.4.0`)** |
| **9. Linux USDT Opt-In Control-Plane & Module Probes (`<sys/sdt.h>`) + `tools/ebpf/*.bt`** | T4 | **Medium** | Low | **Low** (compile-time `#ifdef`) | 0-ABI (`.note.stapsdt`) | **Landed (`v0.13.0`–`v1.7.0`, 11 Core + 13 Module probes)** |
| **10. OSS-Fuzz Onboarding & P3149 `async_scope` / P3552 `task` Full Interop** | T1/T5 | **Medium–High** | Medium | **Zero–Low** | 0-ABI | **`v1.7.0+`** |
| **— In-Tree Zig / Go Bindings** | T2 | — | — | — | — | **Permanent Non-Goal** (removed at `v1.6.0`; external C99 ABI consumption only) |

---

## Recommended `v0.13 → v1.7+` Sequencing

1. **Transitional Stabilization (`v0.13.0` — shipped)**:
   - Shipped `SLUICE_1.8` (95 symbols, adding `OrderedCommitter` one-shot window-entry CQ watch `#39`), cross-platform `modules/net` (`epoll`/`io_uring`/`kqueue`/`IOCP`/`WSAPoll` + zero-alloc Graceful Drain), `modules/control` × `modules/telemetry` snapshots, Python `TaskGroup` + PEP 561 stubs, Rust `sluice-sys`/`sluice` (`vendored` + `docs.rs`), Linux USDT opt-in probes, `abidiff` CI gate (`#43`), soft-gated ClusterFuzzLite (`#44`), modular Linux/macOS CI (`#50`), and OSS governance (`SECURITY.md`, `CONTRIBUTING.md`, `CODE_OF_CONDUCT.md`).
   - Kept `SOVERSION 0` and `MACHO_COMPATIBILITY_VERSION 1.0.0` (`MACHO_CURRENT_VERSION 1.8.0`) through 3-platform stabilization and `hardening/v1.0-foundation` (PR `#105`).
2. **`v1.0.0` (GA & Long-Term ABI Freeze — shipped)**:
   - Executed the one-time **`SOVERSION 0 → 1`** cut while preserving the `SLUICE_1.0..1.8` ELF version chain and `MACHO_COMPATIBILITY_VERSION 1.0.0`.
   - Froze the permanent `v1.0.0` `abidw` baseline (`tests/abi/baseline/libsluice_1_0_ga_x86_64.xml`) and aligned CMake, C99, Rust, Python, Conan, and vcpkg versions to `1.0.0` for registry publishing (**vcpkg**, **ConanCenterIndex**, **PyPI**, **crates.io**).
3. **`v1.1.0`–`v1.2.0` (Additive `SLUICE_1.9`, Many-Core Scalability & 3-Language Zero-Copy IPC — shipped)**:
   - Landed `SLUICE_1.9` (`100` symbols), 0-ABI many-core Core & `MicroPool` scalability, `modules/net` 65,535-slot multishot + `REGISTER_RING_FDS` + `UdsStream` `SCM_RIGHTS` + `writev`, three-language zero-copy IPC (`libsluice_ipc` 29 symbols, Python `_ipc_ext` Arrow/DLPack, pure-Rust `sluice-ipc`), and Bazel/Nix/Homebrew/OIDC packaging.
4. **`v1.3.0` (Additive `SLUICE_1.10`, Self-Healing Control Loop, Split Headers & `sluice-tower` — shipped)**:
   - Landed `SLUICE_1.10` (**102** symbols, `MACHO_CURRENT_VERSION 1.10.0`: `slc_gate_release_batch`, `slc_lane_release_permit_batch`, Seqlock `SLC_FLAG_TRACE_OVERWRITE_OLDEST` + `check_trace_ring.py` 15/15), `LiveTraceAnalyzer<1024>` (`31.65M ev/s`, `0/0` allocs) + `control` self-healing loop (`PidPolicy`/`CommitterIngressController`/`PriorityLoadShedder`/`TenantConcurrencyQuota`), `coro_ext` `SelectBranchTraits` + `buffered_ordered`/`hedged` + `check_coro_combinators.py` (19 BFS), 8+5 split headers (`-35.2%`/`-32.5%` compile time) + `<sluice/execution_coro.hpp>` + opt-in C++20 Named Modules, lock-free `TokioCqDriver`, `OrderedCommitterRaw`, `sluice-tower` (`2.37×` lower Fast P99), and `docs/benchmarks/v130_linux_benchmark.md`.
5. **`v1.4.0`–`v1.5.0` (0-Core-ABI Unified Net+IPC `IORING_OP_FUTEX_WAIT`, `libsluice_ipc 1.2`, 0-`tokio` Rust `CqDriver`, Python 8D DLPack & Offline Packaging — shipped)**:
   - Strict 0-Core-ABI (`SLUICE_1.10` 102 symbols / `SOVERSION 1`), isolated `libsluice_ipc 1.2` (41 symbols, `owner_id` reclamation + `ShmBroadcastHub<N>`), Linux 6.7+ `IORING_OP_FUTEX_WAIT` 64-Ring unified wakeup, `ShmSlabPool` + `ShmCreditLedger` + `ShmShardedChannel<N>`, zero-crypto `AsyncByteStream`/`BioTransportAdapter`, `FIXED_BUF + SEND_ZC`, persistent `EPOLLET`, 9 module USDT probes + `tools/ebpf/module_diag.bt`, Python 8D DLPack/`anyio`/`abi3t`, 0-`tokio` Rust `CqDriver` & `!Send` `LocalCqReactor`, dual-gate `abidiff` baselines, and `tools/verify_offline_packaging.py` (7/7 checks).
6. **`v1.6.0` (Cross-Platform Parity, `libsluice_ipc` `SOVERSION 1`, Zero-Alloc `TcpConnectionPool`, & 24/24 BFS Closure — shipped)**:
   - Strict 0-Core-ABI (`SLUICE_1.10` 102 symbols) and 0-IPC-ABI (`libsluice_ipc 1.2` 41 symbols) with `libsluice_ipc` **`SOVERSION 1`**, macOS 14.4+ shared futex + Win32 named `CreateEventW` (`Local\<name>.{prod,cons}`) Dekker IPC wake across C++ and pure-Rust `sluice-ipc`, persistent `kqueue EV_CLEAR`, IOCP dense `wait_writable`, Win32 >64-core processor groups & NUMA-local `MicroPool` wakeup, `SO_KEEPALIVE` + zero-alloc `TcpConnectionPool<MaxConns>`, `BoundedAsyncErrScope` + rvalue-safe `operator|`, 0-`tokio` `sluice-tower` + `CqDriver::sleep_until_ns()`, external `CXX_MODULES_DIRECTORY` 8-module `find_package`, `TaskGroupSnapshot` Prometheus/OTLP wiring, and **24** exhaustive BFS model checkers (**9** core + **15** module).
7. **`v1.7.0` (P2300 6-Subheader Split, `TimerHeap` 0-ABI Lock Optimization, `io_uring` Deepening + UDP GSO/GRO, Bounded HTTP `POST`, 16/16 Perfetto + 13 USDT, & Python/Rust Parity — current)**:
   - Strict 0-Core-ABI (`SLUICE_1.10` 102 symbols) and 0-IPC-ABI (`libsluice_ipc 1.2` 41 symbols); 6-subheader P2300 split (**34/34** headers: 32 core + 2 opt-in) + `read_env` + `MicroScheduler` pipe `micro_bulk` / zero-thread timers + `linux-stdexec-interop` CI; `TimerHeap` min-guard & `cancel_waiters_` (**23/23** BFS); Linux `io_uring` 3-tier fallback (`DEFER_TASKRUN`→`COOP_TASKRUN`→`CLAMP`), `READ_FIXED`, UDP `RECVMSG_MULTISHOT` (**56/56** BFS), zero-coupling `ShmShardedNetBridge<N>`, cross-platform Win32/Linux UDP GSO/GRO; fail-closed bounded HTTP `POST` + anti-smuggling; 16/16 Perfetto + 13 zero-semaphore module USDT probes; Python 4-ext parity + `asyncio.pyi`; Rust non-`Clone` `sluice-tower` + `TrackedBody::shrink()` + `sluice-ipc` `ShmBroadcastHub` + `axum 0.8` dev-dep refresh; 4-platform `release.yml` + `nixos-25.05`.
8. **`v1.7.0+` (Next)**:
   - **Google OSS-Fuzz** onboarding and full C++26 P3149 `async_scope` / P3552 `task` interop. *(In-tree Zig and Go bindings are permanently out of scope.)*
