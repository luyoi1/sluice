# Architecture & ABI Stability Guide

This guide summarizes Sluice's four-layer architecture, C99 binary compatibility contract (`SLUICE_1.0`..`1.10`, 102 exported symbols on `SOVERSION 1`, plus the additive extension rules governing future `SLUICE_1.11+`), zero-allocation and deadlock-prevention invariants, and formal/fuzz verification stack.

---

## 1. Four-Layer Architecture

Sluice enforces strict unidirectional layering with zero third-party runtime dependencies:

```mermaid
flowchart TD
    L4A["Layer 4: Sluice::asio (include/sluice/asio.hpp + asio/*.hpp)"]
    L4B["Layer 4: Sluice::sluice (include/sluice/sluice.hpp)"]
    L3C["Layer 3: Sluice::execution (include/sluice/execution.hpp + execution_coro.hpp)"]
    L3B["Layer 3: Sluice::cxx_coro (include/sluice/cxx/coro.hpp + cxx/coro/*.hpp)"]
    L3A["Layer 3: Sluice::cxx (include/sluice/cxx.hpp + cxx/*.hpp)"]
    CABI["Layer 1 (Public ABI): Sluice::c (include/sluice/sluice_c.h)"]
    CORE["Layer 2 (Runtime Core): src/core/* + src/capi/sluice_c_api.cc"]

    L4A --> L3A
    L4B --> CABI
    L3C --> L3A
    L3B --> L3A
    L3A --> CABI
    CABI --> CORE
```

| Layer | CMake Target | Public Header(s) | Key Contracts |
| :--- | :--- | :--- | :--- |
| **Pure C99 ABI** | `Sluice::c` (`c_std_99`) | `include/sluice/sluice_c.h` | `-std=c99 -Werror` clean; zero STL/Asio; sole exported dynamic-symbol surface (`cmake/exports_whitelist.txt`, `cmake/sluice.lds`, `cmake/sluice.def`). |
| **Core Runtime** | `sluice` (shared/static) | Internal `src/core/*.{h,cc}` | `PriorityPool`, `ByteGate`, `ResourceLane`, `OrderedCommitter`, `TaskGroup`, `CompletionQueue`, `TimerHeap`, `TraceRing`, `OpState`, `platform_thread`, `fork_guard`, `cgroup_topology`. Owns lock order, state machines, memory ordering, and cache-line layout. |
| **First-Class C++17/20/23** | `Sluice::cxx` (`cxx_std_17`), `Sluice::cxx_coro` (`cxx_std_20`), `Sluice::execution` (`cxx_std_20`), optional `-DSLUICE_BUILD_CXX_MODULES=ON` | `include/sluice/cxx.hpp`, `include/sluice/cxx/*.hpp`, `include/sluice/cxx/coro/*.hpp`, `include/sluice/execution.hpp`, `include/sluice/execution/*.hpp`, `include/sluice/execution_coro.hpp` | **34 checked C++ public headers**: **32 core** `-fno-exceptions -fno-rtti` headers (incl. 8 split `cxx/coro/*.hpp` subheaders, C++23 `cxx/std_compat.hpp`, `execution_coro.hpp`, strictly acyclic DAG verified by `tests/scripts/check_cxx_includes.py`) + **2 independent opt-in exception headers** (`cxx/exceptions.hpp`, `cxx/coro_exceptions.hpp`). |
| **Optional Adapters & Legacy** | `Sluice::asio` (`COMPONENTS Asio`), `Sluice::sluice` | `include/sluice/asio.hpp` (+ 5 `asio/*.hpp` subheaders), `include/sluice/sluice.hpp` | `Sluice::asio` is Standalone Asio header-only with **zero hidden background threads** and **zero `::asio::detail::` coupling**. `Sluice::sluice` preserves 100% backward compatibility with v0.1–v0.8 C++ callers. |

**Platform boundary**: OS differences are confined to `platform_thread.{h,cc}`, `cgroup_topology.{h,cc}`, and `fork_guard.{h,cc}` across Linux (`x86_64` / `aarch64`), macOS (`arm64` Darwin), and Windows (`x64` MSVC / MinGW-w64).

---

## 2. Forward ABI Compatibility (`SLUICE_1.0`..`1.10` & Additive `1.11+`)

### 2.1 Versioned Symbol Chain

Binaries linked against any `SLUICE_1.x` baseline on `SOVERSION 1` run unmodified (`LD_BIND_NOW=1`) against newer `libsluice.so.1` builds without relinking:

| Symbol Version | Added | Cumulative | Scope |
| :--- | ---: | ---: | :--- |
| `SLUICE_1.0` | 38 | 38 | Engine, `ByteGate`, `ResourceLane`, `OrderedCommitter`, `TaskGroup`, `slc_op_cancel`, slot borrow |
| `SLUICE_1.1` | +5 | 43 | Lock-free `slc_*_get_stats` snapshots across all 5 primitives |
| `SLUICE_1.2` | +3 | 46 | `slc_gate_shrink_lease`, `slc_lane_run_{sync,async}_prio` |
| `SLUICE_1.3` | +18 | 64 | Vyukov MPSC `CompletionQueue` (`slc_cq_*`), `*_create_ex`, `*_acquire_async_ex`, `*_run_async_ex`, latency histograms, `notify_on_{drained,done}` |
| `SLUICE_1.4` | +7 | 71 | `slc_task_node_init`, `slc_{engine_post,group_submit}_node`, `slc_gate_try_acquire`, Token-Mode `ResourceLane` permit APIs |
| `SLUICE_1.5` | +9 | 80 | Streaming/`MANUAL_PULL` `OrderedCommitter`, online `slc_gate_{set_budget,try_resize_lease}` & `slc_lane_set_limit`, `slc_thread_context_flags` |
| `SLUICE_1.6` | +3 | 83 | `TraceRing` (`slc_engine_{set_trace_mask,get_trace_mask,drain_trace}`) |
| `SLUICE_1.7` | +10 | 93 | Nanosecond `Timer` (`slc_monotonic_now_ns`, `slc_timer_{options_init,create,arm_after_ms,arm_at_ns,arm_op,cancel,destroy}`), `slc_cq_get_stats`, `slc_engine_get_latency` |
| `SLUICE_1.8` | +2 | 95 | `OrderedCommitter` one-shot window-entry CQ watch (`slc_committer_watch_window`, `slc_committer_disarm_window_watch`, `SLC_CQ_EVENT_COMMITTER_WINDOW`) |
| `SLUICE_1.9` | +5 | 100 | Multi-slot generational-token window watch (`slc_committer_watch_window_ex`, `slc_committer_cancel_window_watch`), exact CQ quiesce (`slc_cq_close_and_quiesce`), batched submission (`slc_engine_post_batch`, `slc_committer_complete_batch`) |
| `SLUICE_1.10` | +2 | **102** | Single-lock batched release (`slc_gate_release_batch`, `slc_lane_release_permit_batch`) + Seqlock `SLC_FLAG_TRACE_OVERWRITE_OLDEST` / `SLC_TRACE_DRAIN_FLAG_OVERWRITTEN` |
| *`SLUICE_1.11+` (future)* | *additive* | *102 + N* | *Reserved next version node chained after `SLUICE_1.10`; must leave `SLUICE_1.0..1.10` untouched.* |

*(At `v1.7.0`, Core `libsluice` `SLUICE_1.0..1.10` strictly remains 0-Core-ABI with **102** exported symbols across `cmake/exports_whitelist.txt`, `cmake/sluice.lds`, and `cmake/sluice.def`; `SOVERSION 1`, `MACHO_COMPATIBILITY_VERSION 1.0.0`, `MACHO_CURRENT_VERSION 1.10.0`. The opt-in IPC C99 facade `libsluice_ipc` (`SLC_IPC_ABI_VERSION_1_2`, **41** `slc_ipc_*` symbols in `modules/ipc/include/sluice/ipc/ipc_c.h`: 29 `1.0` ring symbols + 10 `1.1` `slc_ipc_slab_*` symbols + 2 `1.2` per-worker `owner_id` symbols `slc_ipc_slab_try_alloc_owned` / `slc_ipc_slab_reclaim_owner`) is physically isolated from `libsluice` with zero Core ABI pollution and ships with **`SOVERSION 1`** (`libsluice_ipc.so.1` / `@rpath/libsluice_ipc.1.dylib`, `MACHO_COMPATIBILITY_VERSION 1.0.0`, `MACHO_CURRENT_VERSION 1.2.0`). All future `SLUICE_1.11+` Core additions remain on `SOVERSION 1` and chain directly after `SLUICE_1.10` in `cmake/sluice.lds`.)*

### 2.2 Mandatory Rules for Adding `SLUICE_1.11+` or Any New Version Node

1. **Never mutate published nodes**: Existing signatures, layouts, and runtime semantics in `SLUICE_1.0`..`1.10` are immutable.
2. **Keep all export tables in lockstep**: Add new symbols strictly under the new version node in `cmake/sluice.lds`, and update `cmake/exports_whitelist.txt`, `cmake/sluice.def`, `MACHO_CURRENT_VERSION`, `tests/abi/baseline/` (`abidw`/`abidiff`), and frozen ABI compatibility tests (`tests/abi/v1_0`..`v1_9`+, `tests/scripts/test_abi_1_0_compat.sh`).
3. **Zero symbol-version creep**: Legacy `<sluice/sluice.hpp>`, `Sluice::asio`, and `SLUICE_1.0` paths inside `<sluice/cxx.hpp>` must bind exclusively to `@SLUICE_1.0` symbols (verified by `test_abi_1_0_compat.sh` Part 3b/3c and `check_asio_1_0_symbols.py`).
4. **Release binary hygiene**: Verify with `tests/scripts/audit_symbols.sh` (including `--release-profile bullseye`: `GLIBC <= 2.31`, `GLIBCXX <= 3.4.28`, `CXXABI <= 1.3.12`, `GCC <= 7.0.0`, zero unexpected `DT_NEEDED`, `-Wl,-z,nodelete`, zero unintended writable global state) and `tests/scripts/check_abidiff.sh`.

### 2.3 `struct_size` / `abi_version` Negotiation

All extensible options, attributes, and stats structs begin with `{ uint32_t struct_size; uint32_t abi_version; }`. `src/core/abi_utils.h` enforces strict forward/backward safety:

- **Major-version check**: `validate_struct_header()` verifies `struct_size >= 8` (`kMinStructHeaderBytes`) and `(abi_version >> 16) == (SLC_ABI_VERSION_1 >> 16)`. Mismatched major versions fail cleanly with `SLC_ERR_ABI_MISMATCH` / `SLC_ERR_INVALID_ARG`.
- **Boundary-floored copies**: `floor_struct_size()` clamps `min(caller_size, local_size)` down to the largest known field-boundary entry in `k*Boundaries[]` (`src/capi/sluice_c_api.cc`), preventing partial-field reads/writes if a caller supplies an intermediate size. All copies use alignment-safe `memcpy`.
- **Frozen layout sizes (verified via `static_assert` in `src/capi/sluice_c_api.cc` and `tests/test_abi_layout_golden.c`)**:

| Struct | Frozen Historical Prefix | Current Size (`v1.7.0` / `SLUICE_1.10`) |
| :--- | :--- | :--- |
| `slc_op_storage_t` | — | `256 B` |
| `slc_task_node_t` | — | `128 B` |
| `slc_cq_node_t` / `slc_cq_event_t` / `slc_cq_options_t` | — | `48 B` / `40 B` / `32 B` |
| `slc_cq_stats_t` | — | `72 B` (`SLUICE_1.7`) |
| `slc_trace_event_t` | — | `64 B` (`alignof == 8`) |
| `slc_engine_options_t` | `SLUICE_1.0`: `64 B` / `SLUICE_1.6`: `72 B` (64-bit) | `80 B` (64-bit) / `56 B` (32-bit, `SLUICE_1.7`) |
| `slc_timer_options_t` | — | `32 B` (64-bit) / `24 B` (32-bit, `SLUICE_1.7`) |
| `slc_op_attrs_t` | `SLUICE_1.3`: `40 B` | `48 B` (`SLUICE_1.6`) |
| `slc_gate_options_t` | `SLUICE_1.3`: `56 B`, `SLUICE_1.4`: `64 B` | `72 B` (`SLUICE_1.9`) |
| `slc_lane_options_t` | `SLUICE_1.3`: `40 B` (64-bit) / `36 B` (32-bit) | `48 B` (64-bit) / `44 B` (32-bit, `SLUICE_1.9`) |
| `slc_lane_permit_t` | — | `24 B` (64-bit, `SLUICE_1.4`) |
| `slc_committer_options_t` | `SLUICE_1.5`: `88 B` (64-bit) / `64 B` (32-bit) | `96 B` (64-bit) / `72 B` (32-bit, `SLUICE_1.9`) |
| `slc_engine_batch_item_t` / `slc_committer_batch_item_t` | — | `40 B` / `16 B` (64-bit, `SLUICE_1.9`) |
| `slc_latency_hist_t` | — | `224 B` |
| `slc_gate_stats_t` | `SLUICE_1.1`: `80 B` | `112 B` (`SLUICE_1.3`) |
| `slc_lane_stats_t` | `SLUICE_1.1`: `56 B`, `SLUICE_1.3`: `72 B` | `80 B` (`SLUICE_1.5`) |
| `slc_committer_stats_t` | `SLUICE_1.1`: `32 B` | `56 B` (`SLUICE_1.5`) |
| `slc_group_stats_t` | `SLUICE_1.1`: `56 B` | `96 B` (`SLUICE_1.5`) |

---

## 3. Zero-Allocation, Cache-Line & Concurrency Invariants

### 3.1 Zero-Allocation & Forbid-Boxed-API Policy

- **C++ wrapper layer**: Pinned inline primitives (`InPlaceTask`, `TaskNode`, `OpStorage`, `CqNode`, `ValueSlot`, `ValueOrderedCommitter::submit_in_place`, `TypedOrderedCommitter<T, NoopDeleter<T>>`) perform **0 heap allocations**.
- **Compile-time enforcement**: Building with `-fno-exceptions -fno-rtti -DSLUICE_CXX_FORBID_HEAP_ALLOC=1` deletes heap-boxing overloads (`post_boxed`, `submit_boxed`).
- **L0 prewarm & interposition**: Cross-DSO zero-`malloc`/`free` guarantees are verified via `dlsym` interposition (Linux) and `malloc_logger` (macOS `arm64`) on intrusive submission (`slc_engine_post_node` / `slc_engine_post_batch` / `slc_group_submit_node`), prewarmed `TaskNode` / `ByteGate` lease-slot pools (default `64`, configurable via `prealloc_lease_slots`), `max_cancel_groups` preallocation (`SLUICE_1.9`), and zero-alloc `GroupCancelSnapshotTable` intrusive overflow chaining (`ByteGate` and Token-Mode `ResourceLane`).
- **Cache-line isolation (`src/core/cacheline.h`)**: `kCacheLineBytes` is `128 B` on Apple Silicon (`arm64` Darwin), `powerpc64`, and `s390x`, and `64 B` on Linux `x86_64`/`aarch64` and Win64. Single-writer-under-mutex counters use `inc_stat_locked()` (relaxed load/store) to avoid unnecessary atomic RMW traffic while remaining race-free against concurrent `get_stats()` readers.

### 3.2 Universal Non-Blocking Callback & Worker-Wait Law

Sluice tracks execution context in `slc_thread_context_flags()` (`SLUICE_1.5`):
- `SLC_THREAD_CTX_IN_WORKER` (`1 << 0`): Engine worker thread (normal `slc_work_fn_t` has `IN_WORKER` set and `IN_CALLBACK` clear).
- `SLC_THREAD_CTX_IN_CALLBACK` (`1 << 1`): Any Sluice-dispatched user callback (`WorkerSlot` hooks, `destroy_ctx`, `complete_fn`, `leaf_fn`, `done_cb`, `init_permit`/`destroy_permit`, `sink_fn`/`destroy_artifact`, `wake_fn`, `poll_fn`, closing broadcast).
- `SLC_THREAD_CTX_IN_TIMER` (`1 << 2`): Engine `TimerHeap` thread.
- `SLC_THREAD_CTX_IN_WAKE_FN` (`1 << 3`): `CompletionQueue` `wake_fn` (implies `IN_CALLBACK`; no `slc_*` re-entry except `slc_thread_context_flags`).
- `SLC_THREAD_CTX_IN_COMMITTER_CB` (`1 << 4`): `OrderedCommitter` `sink_fn` / `destroy_artifact` (implies `IN_CALLBACK`).

| API Class | Representative Calls | Forbidden Contexts | Failure Mode |
| :--- | :--- | :--- | :--- |
| **Class A** (Destroy / Drain-Wait) | `slc_{engine,gate,lane,committer,group,cq}_destroy`, `slc_group_wait_sync`, `slc_committer_wait_all` | Any `IN_WORKER`, `IN_CALLBACK`, or `IN_TIMER` | `SLC_ERR_WOULD_DEADLOCK` (except same-engine `slc_engine_destroy` → `SLC_ERR_SELF_DESTROY`) |
| **Class B** (Blocking Acquire / Submit) & `MANUAL_PULL` Drain | `slc_gate_acquire_sync`, `slc_lane_run_sync[_prio]`, `slc_committer_submit`, `slc_committer_drain_ready` | Any `IN_CALLBACK` or `IN_TIMER`; workers subject to pool-starvation guards (foreign-engine full committer window, last unblocked worker needing in-pool drain/P0 progress) | `SLC_ERR_WOULD_DEADLOCK` |
| **Exclusive-Ownership Destroy** | `slc_{gate,lane,committer,group,cq}_destroy` | Concurrent bare-handle accesses (except already-registered `wait_all` waiters and same-thread re-entry) | Caller-enforced happens-before |

### 3.3 Core Lifetime Contracts

- **3-Clause `slc_op_storage_t` Lifetime (`slc_op_cancel`)**:
  1. *Completion*: L0 finishes all accesses to `slc_op_storage_t` and detaches internal references **before** entering `complete_fn` / `done_cb`.
  2. *Cancellation*: `slc_op_cancel(op)` is safe anytime `slc_op_storage_t` is alive (returns `false` if already completed or fork-poisoned). L0 may access `slc_op_storage_t` while `slc_op_cancel(op)` runs.
  3. *Retirement*: Caller may reclaim `slc_op_storage_t` only after `complete_fn` / `done_cb` has been entered **and** every concurrent `slc_op_cancel(op)` call has returned.
- **POSIX `fork()` Safety**: After `fork()`, inherited Engine handles are fork-poisoned in the child; APIs unwind cleanly with `SLC_ERR_FORK_POISONED` (no mutex acquisition in `slc_op_cancel`, zero writes in `TraceRing::emit()`), and the child must call `exec*()` or `_exit()`.
- **`MANUAL_PULL` & `CompletionQueue` Three-Lifetime Retirement**: Releasing `user_ctx` or `wake_ctx` follows distinct fences — Lifetime A (node retirement via DONE pop / post-destroy FIFO fence), Lifetime B (host dispatch completion), and Lifetime C (`slc_cq_close()` + `slc_cq_destroy() == SLC_OK` or non-terminal `SLUICE_1.9` `slc_cq_close_and_quiesce() == SLC_OK` proving `active_bindings == 0 && ww_ == 0`). See `include/sluice/sluice_c.h` and `KNOWN_LIMITATIONS.md` §15 for full details.

---

## 4. Formal Verification & Deterministic Fuzz Stack

Across the repository, Sluice maintains **24 exhaustive BFS model checkers** (**9 core** + **15 opt-in module** checkers under `formal/` and `modules/{control,coro_ext,ipc,micro,net}/formal/`), each supporting `--self-test` / `--run-self-test` mutation probes.

### 4.1 Nine Core Exhaustive BFS Model Checkers (`formal/`)

Every state-machine change in `src/core/` must stay consistent with the corresponding BFS checker (each supports `--self-test` mutation probes confirming that injected bugs trigger the exact expected invariant violation):

| Script | Verified Subsystem / Protocol | Scenarios | Invariants | Self-Test Mutations |
| :--- | :--- | :---: | :---: | :---: |
| `formal/check_op_lifecycle.py` | End-to-end `ByteGate` / `ResourceLane` / Token Mode / `ACTIVE` deadline / CQ lifecycle (mirrors `op_lifecycle.tla`) | 24 | — | 12 |
| `formal/check_byte_gate.py` | `ByteGateCore`: fast-reserve isolation, `try_resize_lease`, `GroupCancelSnapshotTable` + overflow chain, 2-pass group cancel | 4 | 7 | 10 |
| `formal/check_task_group.py` | `GroupCore`: `Open → Sealed → Drained`, lock-free Open-state `finish_task` & seal quiesce, `cancel_seq_` seqlock microsteps, `MinOrdinalError`, fork/re-entry guards | 5 | 7 | 13 |
| `formal/check_committer_lifecycle.py` | `SLUICE_1.5`/`1.8`/`1.9` `OrderedCommitterCore`: streaming, `MANUAL_PULL` 4-state sink, embedded `TaskNode`, dual DONE slots, single/multi-slot generational window watch & ABA cancel, active-list watch pruning, `complete_batch`, 3-lifetime retire | 8 | 20 | 20 |
| `formal/check_resize_lifecycle.py` | `SLUICE_1.5` online `try_resize_lease`, `set_budget`, and Token-Mode `set_limit` | 6 | 9 | 10 |
| `formal/check_engine_wakeup_quiesce.py` | `EngineCore`: `idle_workers_` / `pending_wakeups_` gating, batched wakeup (`post_batch`), off-lock notify fence, Phase 1 Quiesce, lock-free tracked/timer quiesce, single-lock pop fusion | 7 | 5 | 18 |
| `formal/check_completion_queue.py` | `CompletionQueueCore`: Vyukov MPSC `stub_` reinsertion, ARM64 store-buffer Dekker wakeup, `ww_` destroy fence, `close_and_quiesce`, fork poison | 5 | 7 | 9 |
| `formal/check_timer_heap.py` | `TimerHeap` & `SLUICE_1.7` `UserTimer`/`UserTimerOp`: `O(log M)` reverse-index bijection, destroy vs re-arm race, early-release before dispatch, callback/CQ teardown & quiesce | 7 | 10 | 18 |
| `formal/check_trace_ring.py` | `SLUICE_1.6`/`1.10` `TraceRing`: drop-newest wrap, Seqlock `SLC_FLAG_TRACE_OVERWRITE_OLDEST` & `OVERWRITTEN` flag, `TRANSIENT_GAP`, single-consumer exclusion, fork/destroy safety | 5 | 6 | 15 |

### 4.2 Fifteen Opt-In Module BFS Model Checkers (`modules/*/formal/`)

| Script | Verified Module / Protocol |
| :--- | :--- |
| `modules/control/formal/check_control_fsm.py` | `CircuitBreaker` packed 64-bit atomic 3-state FSM (`CLOSED` / `OPEN` / `HALF_OPEN`), `open_until_gen_` publication, slow-call duration threshold & HalfOpen warmup ramp |
| `modules/control/formal/check_control_tenant_quota.py` | `TenantConcurrencyQuota` 4-step CAS acquisition, multi-step rollback, and release conservation (`current_inflight`, `current_bytes`, `total_inflight`, `total_bytes`, `6/6` mutations) |
| `modules/control/formal/check_control_codel.py` | `CodelShedder` RFC 8289 state machine (`first_above_time`, `dropping`, `drop_next`, `count`, `last_count`, Newton-step `control_law` monotonicity & reset) |
| `modules/control/formal/check_control_fair_quota.py` | `WeightedFairQuota` weighted share, work-conserving borrow/debt conservation, starvation freedom under mixed heavy/light tenants, and tick refill debt paydown (`6/6` mutations) |
| `modules/coro_ext/formal/check_coro_broadcast.py` | `BroadcastChannel<T, Cap>` lossless 1-to-N multi-subscriber broadcast, bounded lag detection, and zero-leak close/retire |
| `modules/coro_ext/formal/check_coro_combinators.py` | `buffered_ordered`, `batch_with_timeout`, `retry` / `hedged` cancellation & zero-leak retirement (`8/8` mutations) |
| `modules/coro_ext/formal/check_coro_scope_lifecycle.py` | `AsyncScope` / `AsyncErrScope` / `BoundedAsyncScope` structured concurrency join/cancel/early-error & zero-leak retirement |
| `modules/coro_ext/formal/check_coro_select_lifecycle.py` | `SelectAwaiter` Two-Phase Claim-Before-Pop, `seq_cst` Dekker arm-vs-cancel, timer/ambient cancel guards |
| `modules/coro_ext/formal/check_coro_watch_batch_lifecycle.py` | `BatchRecvAwaiter` partial-batch preservation & `Watch<T>` final-update-before-close drain |
| `modules/ipc/formal/check_ipc_ring.py` | `ShmRing` SPSC wrap-around (`kFrameFlagSkipWrap`), Linux/macOS futex & Win32 named `CreateEventW` Dekker wake, bidirectional `arm_writable_wait`, Line 3 liveness / `reset_epoch()`, fail-closed untrusted header validation, `IORING_OP_FUTEX_WAIT` (Model E) & `ShmSlabPool` + `ShmCreditLedger` multi-ref/orphan-reclaim conservation (Model F, `29/29` mutations) |
| `modules/micro/formal/check_micro_deque.py` | `BoundedChaseLevDeque` + owner LIFO slot + 64-bit index wraparound |
| `modules/micro/formal/check_micro_pool_park.py` | `MicroPool` Dekker park/wake, distributed `in_flight` two-pass quiesce, 16-shard `api_state` close guard, rotating `find_parked_worker`, NUMA-local-preferred wake & fallback (`14/14` mutations) |
| `modules/micro/formal/check_sharded_byte_cache.py` | `ShardedByteCache` `close()` vs `try_acquire()` CAS race & byte conservation |
| `modules/net/formal/check_net_op_lifecycle.py` | `IoOpNode` 5-state lifecycle, `EVFILT_USER` / `io_uring` `DEFER_TASKRUN` + `msg_ring` Dekker wakeup, Multishot `RECV` (`PBUF_RING`), `SEND_ZC` (`IORING_CQE_F_NOTIF` dual-CQE rendezvous), fixed-file slot recycle, persistent `EPOLLET` (Model C), `IORING_OP_FUTEX_WAIT` (Model D), persistent `kqueue EV_CLEAR` & IOCP dense `wait_writable` table (Model E, `50/50` mutations), Lifetime C teardown |
| `modules/net/formal/check_net_tcp_pool.py` | `TcpConnectionPool<MaxConns>` slot conservation, generational ABA rejection, `DrainCoordinator` guard balance, and `ByteGate` lease conservation (`8/8` mutations) |

### 4.3 Deterministic Model-Driven Fuzz / Soak Suite (11 Harnesses)

`tests/fuzz/fuzz_harness.h` provides a dual-mode `FuzzCursor` that runs deterministically via `Xoshiro256ss` in standard CTest builds and consumes raw `(data, size)` bytes under `libFuzzer` / `.clusterfuzzlite/`:

- `tests/fuzz/` (8 core targets): `fuzz_ordered_committer.cc`, `fuzz_gate_lane.cc`, `fuzz_trace_ring.cc`, `fuzz_cgroup_topology.cc`, `fuzz_abi_negotiation.cc`, `fuzz_timer_core.cc`, `fuzz_group_core.cc`, `fuzz_priority_pool.cc`.
- `modules/*/fuzz/` (3 module parser / untrusted-input targets): `modules/telemetry/fuzz/fuzz_pftrace_otlp.cc` (Perfetto/OTLP wire framing), `modules/net/fuzz/fuzz_http_framed_parser.cc` (framed/HTTP parser), and `modules/ipc/fuzz/fuzz_shm_ring_untrusted.cc` (untrusted peer `ShmRing` header/frame validation).

### 4.4 Standard Verification Gates

```bash
# Header, documentation & repository hygiene
python3 tests/scripts/check_cxx_includes.py
python3 tests/scripts/check_doc_metrics.py
python3 tests/scripts/hygiene_scan.py

# Binary export & ABI compatibility (Linux shared build)
bash tests/scripts/audit_symbols.sh build/libsluice.so.1 cmake/exports_whitelist.txt
bash tests/scripts/test_abi_1_0_compat.sh build/libsluice.so.1
bash tests/scripts/check_abidiff.sh build/libsluice.so.1
bash tests/scripts/test_install_package.sh

# Formal checkers — 9 core + 15 module (run changed subsystem(s) + --self-test / --run-self-test)
python3 formal/check_op_lifecycle.py --self-test
python3 formal/check_byte_gate.py --self-test
python3 formal/check_task_group.py --self-test
python3 formal/check_committer_lifecycle.py --self-test
python3 formal/check_resize_lifecycle.py --self-test
python3 formal/check_engine_wakeup_quiesce.py --self-test
python3 formal/check_completion_queue.py --self-test
python3 formal/check_timer_heap.py --self-test
python3 formal/check_trace_ring.py --self-test
python3 modules/control/formal/check_control_fsm.py --self-test
python3 modules/control/formal/check_control_tenant_quota.py --self-test
python3 modules/control/formal/check_control_codel.py --self-test
python3 modules/control/formal/check_control_fair_quota.py --self-test
python3 modules/coro_ext/formal/check_coro_broadcast.py --self-test
python3 modules/coro_ext/formal/check_coro_combinators.py --self-test
python3 modules/coro_ext/formal/check_coro_scope_lifecycle.py --self-test
python3 modules/coro_ext/formal/check_coro_select_lifecycle.py --self-test
python3 modules/coro_ext/formal/check_coro_watch_batch_lifecycle.py --self-test
python3 modules/ipc/formal/check_ipc_ring.py --run-self-test
python3 modules/micro/formal/check_micro_deque.py --self-test
python3 modules/micro/formal/check_micro_pool_park.py --run-self-test
python3 modules/micro/formal/check_sharded_byte_cache.py --self-test
python3 modules/net/formal/check_net_op_lifecycle.py --self-test
python3 modules/net/formal/check_net_tcp_pool.py --self-test
```

### 4.5 Detailed Test Suite Catalog

- **`test_week2_primitives`**: `ByteGate` fast reserve & slow-saturation bypass, `ResourceLane(0..K-1)` zero-hijack `run_sync` handoff, `OrderedCommitter`, `TaskGroup` suffix cancellation, callback-reentrant `get_stats`, and two-phase quiesce.
- **`test_v02_features`**: `SLUICE_1.2` `slc_gate_shrink_lease` / `LeaseGuard::shrink`, differential Red-Black Tree + `PriorityOpQueue` invariants & `kMaxIntraClassSkips=8` aging, 4-scenario `TaskGroup` cancellation, `CondVar` chunked relative waits (Darwin/Linux), partial-occupancy `ResourceLane` progress, and cross-DSO zero-allocation interposition (`dlsym` on Linux; `malloc_logger` on macOS `arm64`).
- **`test_v03_c99_cq` & `test_v03_l0_features`**: Pure C99 (`-std=c99 -Werror`) `CompletionQueue` + `_ex` API contract tests, overload fast-reject, `LAZY`/`ACTIVE` queue deadlines, 24-bucket latency histograms, Universal Non-Blocking Callback Law (`SLC_ERR_WOULD_DEADLOCK`), fork-poison unwind propagation, and zero-malloc interposition gates.
- **`test_p1_deadline_rbtree`**: `OpState` (`240 B <= 256 B`) / `KindPayload` layout isolation, `IntrusiveRbTree<Traits>` + `DeadlineRbTree` differential tests, `TimerHeap` reverse-index cancel/firing races, and steady-state zero-alloc `ACTIVE` deadlines.
- **`test_v04_wave1_*` & `test_v06_*`–`test_v130_*`**: `SLUICE_1.4` `slc_gate_try_acquire` / `prealloc_lease_slots` / `slc_task_node_t` / Token-Mode `ResourceLane` / `GroupCancelSnapshotTable` overflow chain; `SLUICE_1.5` streaming `MANUAL_PULL` committer & online resize; `SLUICE_1.6` `TraceRing`; `SLUICE_1.7` `Timer` & `Sluice::execution` Phase B; `SLUICE_1.8`/`1.9` single/multi-slot window watch, `close_and_quiesce`, `post_batch`/`complete_batch`; `SLUICE_1.10` `release_batch` & Seqlock `SLC_FLAG_TRACE_OVERWRITE_OLDEST`; deterministic OOM fault injection across all **28/28** `src/` `std::nothrow` sites (`test_v013_oom_fault_injection`); Mach-O & MinGW-w64 COFF Part 3c zero-symbol-creep verification; and offline 102-symbol ELF bucket verifier (`test_abi_1_0_compat.sh --self-test-elf-verifier`).
- **`test_week3_chaos` & `test_asio_chaos`**: Multi-round chaos stress, concurrent close races, lock-free `get_stats` invariant polling, and C++20 `co_spawn` + `asio::cancel_after` + `asio::strand`.
- **`test_cxx_*` & `check_cxx_includes.py`**: Standalone subheader compilation, `-fno-exceptions -fno-rtti -DSLUICE_CXX_FORBID_HEAP_ALLOC=1`, opt-in `<sluice/cxx/exceptions.hpp>` & `<sluice/cxx/coro_exceptions.hpp>` negative-compile guards, C++23 `cxx/std_compat.hpp`, `<sluice/execution_coro.hpp>`, `stdexec` interop (`test_v110_stdexec_interop`), and two-tier DAG hygiene.

---

## 5. Platform Build Matrix & Opt-in Linux USDT Probes

### 5.1 Standalone Asio Integration & Chaos Tests (C++17/20)

```bash
cmake -S . -B build -G Ninja \
  -DCMAKE_BUILD_TYPE=Release \
  -DSLUICE_BUILD_ASIO_TESTS=ON \
  -DSLUICE_BUILD_EXAMPLES=ON \
  -DCMAKE_PREFIX_PATH=/path/to/asio_prefix
cmake --build build -j 8
ctest --test-dir build --output-on-failure
```

### 5.2 Windows (x64 MSVC & MinGW-w64)

```powershell
cmake -S . -B build -G "Visual Studio 17 2022" -A x64 `
  -DSLUICE_BUILD_SHARED=ON -DSLUICE_BUILD_TESTS=ON -DSLUICE_BUILD_EXAMPLES=ON -DSLUICE_BUILD_BENCHMARKS=ON
cmake --build build --config Release --parallel
ctest --test-dir build -C Release --no-tests=error --output-on-failure
```

Under MSVC, the Windows shared build produces `sluice.dll` and `sluice.lib` (under MinGW-w64: `libsluice.dll` and `libsluice.dll.a`), exporting strictly the 102 C99 `slc_*` symbols defined in `cmake/sluice.def` (zero C++ or test-hook exports), suitable for both link-time import and runtime `LoadLibraryW` + `GetProcAddress`. For static linking (`-DSLUICE_BUILD_SHARED=OFF`), CMake propagates `SLC_STATIC=1` / `SLUICE_STATIC=1` automatically via `Sluice::sluice`.

### 5.3 Opt-in Linux USDT Control-Plane Probes (`-DSLUICE_ENABLE_USDT=ON`)

Requires `<sys/sdt.h>` (`systemtap-sdt-dev`) on Linux; defaults to `OFF` and compiles to `((void)0)` on non-Linux platforms:

```bash
cmake -S . -B build -G Ninja -DCMAKE_BUILD_TYPE=Release -DSLUICE_ENABLE_USDT=ON
cmake --build build -j 8
ctest --test-dir build -R test_usdt_probes --output-on-failure
```

When enabled, Sluice emits zero-overhead `.note.stapsdt` ELF notes with zero writable `_semaphore` globals (preserving the exact 102-symbol Core whitelist and clean `.data`/`.bss`):
- **11 Core control-plane probes** (`src/core/usdt_probes.h`, provider `sluice`): `cancel_trigger`, `committer_sink_error`, `deadline_exceeded`, `gate_budget_changed`, `gate_overloaded`, `lane_limit_changed`, `lane_overloaded`, `timer_armed`, `timer_cancelled`, `timer_fired`, `trace_ring_drop`.
- **9 Opt-in module anomaly probes** (`modules/telemetry/include/sluice/telemetry/module_usdt.hpp`): `sluice_net` (3), `sluice_ipc` (2), `sluice_control` (2), `sluice_micro` (2), paired with offline `tools/ebpf/{bytegate_heatmap,committer_hol,uring_enobufs,module_diag}.bt` `bpftrace` scripts.

### 5.4 L0 Prewarm & `GroupCancelSnapshotTable` Capacity Boundaries

- Cross-DSO zero `malloc`/`free` guarantees hold unconditionally for intrusive `slc_task_node_t` submission (`slc_engine_post_node` / `slc_engine_post_batch` / `slc_group_submit_node`), and for `slc_engine_post` while L0 prewarmed `TaskNode` headroom holds (`16 * worker_count`, capped at `1024`).
- `ByteGate` initially preallocates `prealloc_lease_slots` (default `64`, configurable up to `1u << 20` via `slc_gate_options_t` / `GateConfig`) across active + queued requests, doubling via `new (std::nothrow)` inside the DSO only when `active_leases + queued_ops + 1` exceeds current capacity.
- `ByteGateCore::create_ex` and `ResourceLaneCore::create_ex` preallocate `GroupCancelSnapshotTable` for `max_cancel_groups` (default `min(max_waiters_total, 4096)`, min `32`); `ByteGate` and Token-Mode `ResourceLane` never reallocate the snapshot table on the hot path, falling back to a zero-allocation intrusive overflow chain on `OpState` (`OpState::GateFields` / `OpState::LaneFields::mode.token`).

---

## 6. Benchmarks & Real-World End-to-End Evaluation

### 6.1 `v1.0.0` GA Linux `x86_64` Highlights (4 vCPU Xeon 8581C, GCC 13.3, `--runs 9`)

| Benchmark / Subsystem | Case | Measured Result | Key Invariant |
| :--- | :--- | :--- | :--- |
| **`ByteGate` Fast Path** (`core_net_bench` 1A) | `A1_g0_same_T1_256B` | **13.12 Mops/s**, `P50 = 102 ns`, `P99 = 144 ns` (`IQR = 1.22%`) | 0 heap allocs |
| **`ShardedByteCache` Contended** (`micro_vs_core_bench`) | `T=8`, 2,000 ops | **6.68 Mops/s**, `P99 = 1.16 µs` (**1.55×** tput & **30.6×** lower P99 vs direct `ByteGate`) | `0` steady-state mallocs |
| **Intrusive Task Submit** (`core_net_bench` 1D) | `D_post_node_B8192` | **`postP50 = 63 ns`**, `postP99 = 99 ns` | **`dMalloc = 0`, `dFree = 0`** |
| **`Sluice::micro` Batching** (`micro_vs_core_bench`) | `T=1`, `0 ns` / `T=4`, `B=4096` | **8.72 Mops/s** (`sub P50 = 2 ns`) / **6.23 Mops/s** (`sub P50 = 6 ns`) | `0/0` heap allocs |
| **`ACTIVE` Deadlines & `TimerHeap`** (`core_net_bench` 1C) | `Q=10,000` / `M=10,000` cancel | **`jitP99 = 0.00 ms`**, `fastP50 = 0.14 µs`; `cancelP50 = 1.01 µs`, `P99 = 3.52 µs` | `O(log Q)` / `O(log M)` |
| **Async Net `epoll` vs `io_uring`** (`modules/net`) | `5k × 4 KiB` RTT / `65,536` FDs burst | `200.4k` vs **`208.4k msg/s`** (`1,628 MB/s`, `P50 = 4.42 µs`); `io_uring` `suspend`/`resume` **`0.03 / 0.06 µs/op`** (**11–14×** vs `epoll`) | `O(1)` `max_fds` scaling |
| **Synthetic Mixed Scheduler** (`synthetic_doc_bench`) | `48` tasks / `670` pages (`256 MiB` cap) | Short Ready `P99` **`183.67 ms`** (**-73.8%** vs ungated `fifo` `702.29 ms`), Peak WS **`206.0 MiB`** (vs `288.0 MiB` over-cap `fifo`) | `48/48` ordered + hash parity |

### 6.2 Real-World End-to-End Benchmark (48 Tasks / 610 Pages)

Evaluated on AMD EPYC 9B45 (8C/16T, 62 GiB RAM, 0 swap, Linux `x86_64`) using Sluice purely as an external C99 black-box scheduler (`include/sluice/sluice_c.h`) driving a 48-task / 610-page mixed document conversion workload (16 `SLC_LANE_FAST` short tasks 1–4p, 32 `SLC_LANE_SLOW` long tasks up to 50p; `ByteGate -> Engine + TaskGroup -> ResourceLane(K, fast_reserve_k) -> OrderedCommitter` on `P0_Egress`).

| Configuration | Workers / Lanes / Fast Reserve | `ByteGate` (`budget / fast_reserve` MiB) | Convert Wall (s) | Throughput (tasks/min) | Short E2E `P50 / P95 / P99` (s) | Long Convert `P50 / P99` (s) | Peak RSS `VmHWM` (GiB) |
| :--- | :---: | :---: | ---: | ---: | :---: | :---: | ---: |
| `B0 (T=1, M=1)` *(ref)* | `1 / 1 / —` | — | 826.86 | 3.48 | 0.88 / 2.19 / 2.30 | 9.80 / 114.29 | 7.15 |
| `B1 (T=4, M=4)` *(ref)* | `4 / 4 / —` | — | 495.35 | 5.81 | 2.28 / 4.72 / 5.02 | 22.18 / 249.64 | 18.70 |
| `Step 2A (T8/M8)` *(ref)* | `8 / 8 / —` | — | 419.35 | 6.87 | 2.44 / 4.43 / 4.60 | 29.94 / 352.48 | 31.52 |
| `Anchor (T4/M4, I=2)` | `4 / 4 / —` | — | 492.91 | 5.84 | 1.64 / 3.33 / 3.62 | 18.01 / 231.32 | 19.17 |
| `S1` *(pre-fix)* | `4 / 4 / 1` | `12,288 / 3,072` | 651.13 | 4.42 | 8.41 / 73.11 / 170.51 | 15.31 / 192.09 | 16.28 |
| **`S1_v2`** *(post-fix)* | `4 / 4 / 1` | `12,288 / 3,072` | **634.47** | **4.54** | **5.65 / 10.31 / 10.89** | 15.48 / 203.11 | **15.94** |
| **`S5`** *(matched slow + fast)* | `5 / 5 / 1` | `18,432 / 2,048` | **491.29** | **5.86** | **5.40 / 12.71 / 13.59** | 19.04 / 236.02 | **19.66** |
| **`S6`** *(high-tput bounded RSS)* | `7 / 6 / 1` | `22,528 / 2,048` | **456.54** | **6.31** | **4.11 / 10.46 / 11.21** | 21.26 / 268.12 | **22.35** |

- **Tail-latency impact (`S1` → `S1_v2`)**: Slow-saturation fast-reserve bypass + zero-hijack `ResourceLane::run_sync` permit handoff cut Short E2E `P99` by **93.6%** (`170.51s` → `10.89s`) while holding Peak RSS at `15.94 GiB` (`-16.9%` vs Anchor, `-49.4%` vs `Step 2A T8/M8`).
- **Throughput + memory co-optimization (`S6`)**: **+8.0%** higher throughput than `Anchor` (`6.31` vs `5.84` tasks/min) while saving **9.17 GiB (-29.1%)** Peak RSS vs `Step 2A T8/M8`, with `48/48` ordered commits and zero leaked leases or permits.

### 6.3 Reproducing Self-Contained Microbenchmarks

```bash
cmake -S . -B build -G Ninja -DCMAKE_BUILD_TYPE=Release -DSLUICE_BUILD_BENCHMARKS=ON
cmake --build build -j 8
./build/synthetic_doc_bench --tasks 48 --workers 5 --lanes 5 --fast-reserve-lanes 1 \
  --budget-mb 256 --fast-reserve-mb 64 --seed 42 --scale-ms 1 --out-json bench_results.json
./build/core_net_bench --suite all --runs 9 --out-json core_bench.json --out-csv core_bench.csv
# With -DSLUICE_BUILD_MODULE_MICRO=ON:
./build/micro_vs_core_bench --suite all --runs 9 --warmup 2 --out-json micro_bench.json
# With -DSLUICE_BUILD_MODULE_NET=ON (add -DSLUICE_NET_LINUX_BACKEND=IO_URING for io_uring):
./build/modules/net/net_linux_backend_bench --messages 5000 --bytes 4096
./build/modules/net/net_uring_burst_bench --burst 256 --rounds 10
```

