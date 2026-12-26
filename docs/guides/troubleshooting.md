# Sluice Troubleshooting & Tuning Handbook

A practical runbook for diagnosing Sluice error codes, shutdown hangs, overload/backpressure, `GroupCancelSnapshotTable` tail latency, environment tuning knobs, and `TraceRing` + Perfetto root-cause analysis.

---

## 1. Complete Error Code Quick-Reference

All C99 status/error codes in `<sluice/sluice_c.h>` (negative error codes map 1:1 to `sluice::cxx::Error` in `<sluice/cxx/error.hpp>`, human-readable strings via `slc_err_str()` / `sluice::cxx::error_string()`):

| C99 Constant | Raw | C++ `sluice::cxx::Error` | Typical Trigger | First Action |
| :--- | ---: | :--- | :--- | :--- |
| `SLC_OK` | `0` | *(success)* | Completed synchronously or succeeded | Proceed |
| `SLC_PENDING` | `1` | *(async accepted)* | Queued; completion fires once via callback or bound `CompletionQueue` | Keep `slc_op_storage_t` / `slc_task_node_t` pinned until completion or confirmed cancel |
| `SLC_COMMIT_OWNERSHIP_TAKEN` | `2` | *(`CommitPullResult::ownership_taken()`)* | `MANUAL_PULL` `OrderedCommitter` `sink_fn` only: 1-to-1 artifact handoff to host | Host now owns artifact; Sluice skips `destroy_artifact` |
| `SLC_ERR_INVALID_ARG` | `-1` | `Error::invalid_arg` | Null pointer, zero/out-of-range config, stale/foreign lease or permit token, zero-init `slc_task_node_t`, unknown erased Asio executor | Validate options (`struct_size`, power-of-2 capacities), init nodes with `slc_task_node_init()`, check Asio executor domain |
| `SLC_ERR_NO_MEM` | `-2` | `Error::no_mem` | `std::nothrow` allocation failed during create, dynamic slot growth, or `post_batch` | Preallocate via `prealloc_lease_slots`, `max_cancel_groups`, `max_window_watches`, or use intrusive `post_node` |
| `SLC_ERR_BUSY` | `-3` | `Error::busy` | Destroy called while children/leases/permits/ops/events remain; non-blocking `try_acquire` contended; double-submit of armed `slc_task_node_t`; concurrent `drain_trace()`; same-direction socket op | See [§2.2 (`SLC_ERR_BUSY`)](#22-slc_err_busy-destroy-drain--runtime-contention) |
| `SLC_ERR_CANCELLED` | `-4` | `Error::cancelled` | Op or `TaskGroup` cancelled via `slc_op_cancel()`, `slc_group_request_cancel()`, or `slc_group_report_error()` | Inspect `slc_group_get_stats()` (`term_reason`, `min_task_err`) or `TraceRing` `cause_id` |
| `SLC_ERR_TIMEOUT` | `-5` | `Error::timeout` | `TaskGroup` `soft_deadline_ms` expired (`slc_group_create()`), or bounded timeout in `with_timeout()`, `ShmRing::wait_readable()` / `wait_writable()`, or `NetLoop::drain_until_idle()` | Inspect `slc_group_get_stats()` (`term_reason`) or check for stalled ordinal / HoL blocker with `TraceRing` ([§5](#5-diagnosing-tail-latency-spikes-with-tracering--perfetto)) |
| `SLC_ERR_OVER_BUDGET` | `-6` | `Error::over_budget` | Requested bytes exceed `ByteGate` `total_bytes` (or slow budget cap / `set_budget` shrink eviction) | Increase `total_bytes`, split payload, or shrink existing leases via `slc_gate_shrink_lease()` |
| `SLC_ERR_ENGINE_CLOSING` | `-7` | `Error::engine_closing` | Submission/acquire/timer-arm after `slc_engine_request_close()` or `slc_engine_destroy()` began | Stop new admissions once shutdown begins; drain in-flight ops |
| `SLC_ERR_SELF_DESTROY` | `-8` | `Error::self_destroy` | `slc_engine_destroy()` called from a worker or `TimerHeap` thread of the **same** `Engine` | Call `slc_engine_request_close()` if needed, and run `slc_engine_destroy()` from an external host thread |
| `SLC_ERR_FORK_POISONED` | `-9` | `Error::fork_poisoned` | Inherited Sluice handle touched in a POSIX `fork()` child process | See [§2.4 (`SLC_ERR_FORK_POISONED`)](#24-slc_err_fork_poisoned) |
| `SLC_ERR_WOULD_DEADLOCK` | `-10` | `Error::would_deadlock` | Blocking/destroy/re-entrant call from forbidden callback/worker/timer/`wake_fn` context | See [§2.1 (`SLC_ERR_WOULD_DEADLOCK`)](#21-slc_err_would_deadlock--universal-non-blocking-callback-law) |
| `SLC_ERR_THREAD_CREATE` | `-11` | `Error::thread_create` | OS refused worker or `TimerHeap` thread creation (`ulimit -u`, stack size too large) | Reduce `compute_threads` or `worker_stack_bytes` (default 8 MiB) |
| `SLC_ERR_ABI_MISMATCH` | `-12` | `Error::abi_mismatch` | Incompatible `abi_version` or invalid `struct_size` passed to `*_init` / `*_create_ex` | Always initialize option/stats structs with `slc_*_options_init(&opts, sizeof(opts))` |
| `SLC_ERR_TYPE_MISMATCH` | `-13` | `Error::type_mismatch` | `SlotWorkspaceOps` type tag mismatch on worker slot workspace | Match the `uint64_t type_tag` registered in `Engine::create()` |
| `SLC_ERR_INTERNAL` | `-14` | `Error::internal` | Corrupted `ShmRing` header from untrusted peer, invalid positive sink return (`SLC_PENDING` from `sink_fn`), or internal invariant failure | Validate `sink_fn` returns `0`, `< 0`, or (`MANUAL_PULL` only) `SLC_COMMIT_OWNERSHIP_TAKEN`; treat `ShmRing` peer as corrupted and tear down |
| `SLC_ERR_OVERLOADED` | `-15` | `Error::overloaded` | `ByteGate` or `ResourceLane` waiter queue hit `max_waiters_total` fast-reject limit | See [§2.3 (`SLC_ERR_OVERLOADED` & Deadlines)](#23-slc_err_overloaded--slc_err_deadline_exceeded) |
| `SLC_ERR_DEADLINE_EXCEEDED` | `-16` | `Error::deadline_exceeded` | Queued op exceeded `slc_op_attrs_t::queue_deadline_ms` (`LAZY` or `ACTIVE` mode) | See [§2.3 (`SLC_ERR_OVERLOADED` & Deadlines)](#23-slc_err_overloaded--slc_err_deadline_exceeded) |

---

## 2. Deep-Dive Runbooks

### 2.1 `SLC_ERR_WOULD_DEADLOCK` & Universal Non-Blocking Callback Law

Sluice tracks execution context per thread via `slc_thread_context_flags()` (`SLUICE_1.5`), returning a bitmask of:
- `SLC_THREAD_CTX_IN_WORKER` (`1 << 0`): Engine worker thread running a normal task (`IN_CALLBACK` is `0`).
- `SLC_THREAD_CTX_IN_CALLBACK` (`1 << 1`): Inside any Sluice-dispatched callback (`done_cb`, `leaf_fn`, `sink_fn`, `destroy_artifact`, `wake_fn`, timer callback, etc.).
- `SLC_THREAD_CTX_IN_TIMER` (`1 << 2`): Inside the Engine `TimerHeap` thread.
- `SLC_THREAD_CTX_IN_WAKE_FN` (`1 << 3`): Inside a `CompletionQueue` `wake_fn` (implies `IN_CALLBACK`; **zero** `slc_*` re-entry allowed except `slc_thread_context_flags()`).
- `SLC_THREAD_CTX_IN_COMMITTER_CB` (`1 << 4`): Inside `OrderedCommitter` `sink_fn` or `destroy_artifact` (implies `IN_CALLBACK`).

**Common causes & fixes:**

1. **Blocking or destroy inside a callback / timer / `wake_fn`:**
   - Calling `slc_*_destroy()`, `slc_committer_wait_all()`, `slc_group_wait_sync()`, `slc_lane_run_sync*()`, or `TraceRing` APIs (`slc_engine_drain_trace`, `slc_engine_set_trace_mask`, `slc_engine_get_trace_mask`) when `(flags & (IN_CALLBACK | IN_TIMER)) != 0` (or any `slc_*` call inside `IN_WAKE_FN`) returns `SLC_ERR_WOULD_DEADLOCK` without mutating state.
   - **Fix:** Never block or destroy inside callbacks. In `wake_fn`, only write a non-blocking OS wakeup (`eventfd` / `pipe` / `PostQueuedCompletionStatus` / atomic flag) and drain on your host event loop.
2. **`OrderedCommitter` self-reentry or window-full on a worker:**
   - Calling `slc_committer_submit()` from `IN_COMMITTER_CB`, or calling blocking `slc_committer_submit()` when the reorder window is full from the last unblocked worker of the committer's `Engine` (or any foreign-engine worker), returns `SLC_ERR_WOULD_DEADLOCK`.
   - **Fix:** Use non-blocking `slc_committer_try_submit()` + `SLUICE_1.9` `slc_committer_watch_window_ex()` (zero-polling window-entry notification via `CompletionQueue`), or `SLC_COMMITTER_DRAIN_MANUAL_PULL`.
3. **Asio `basic_cq_asio_bridge::shutdown()` on the driving `io_context` thread:**
   - Same-strand re-entry returns `SLC_ERR_WOULD_DEADLOCK`; calling synchronous `shutdown()` from another callback on the same single-threaded `io_context` will hang.
   - **Fix:** Inside `io_context` callbacks/coroutines, always call `async_shutdown()`.

---

### 2.2 `SLC_ERR_BUSY` (Destroy Drain & Runtime Contention)

#### A. Teardown & `slc_engine_destroy()` Returning `SLC_ERR_BUSY`

`slc_engine_destroy(eng, timeout_ms)` enforces strict two-phase teardown:
- **Immediate `SLC_ERR_BUSY`**: One or more child handles (`ByteGate`, `ResourceLane`, `OrderedCommitter`, `TaskGroup`, `Timer`, `CompletionQueue`) are still alive.
- **Timeout `SLC_ERR_BUSY`**: Phase 1 quiesce timed out before `active_tasks`, `tracked_ops`, and `pending_timer_ops` all reached zero. The engine remains in the closing state (new submissions return `SLC_ERR_ENGINE_CLOSING`), and you may retry `slc_engine_destroy()` after draining.

**Canonical teardown order (strictly reverse of dependency):**
1. Stop admitting new external work; optionally call `slc_engine_request_close(eng)` to fail-fast pending admissions.
2. Drain and destroy `OrderedCommitter` (`slc_committer_wait_all` / manual-pull drain -> `slc_committer_destroy`), `TaskGroup` (`slc_group_seal` -> `slc_group_wait_sync` or async `slc_group_notify_on_drained` -> `slc_group_destroy`), and `Timer` (`slc_timer_cancel` -> drain CQ -> `slc_timer_destroy`).
3. Release all live `ByteGate` leases (`slc_gate_release`) and Token-Mode `ResourceLane` permits (`slc_lane_release_permit`), then destroy `ResourceLane` and `ByteGate`.
4. Close and drain every `CompletionQueue`:
   - Call `slc_cq_close(cq)` (or `SLUICE_1.9` `slc_cq_close_and_quiesce(cq)` to verify `active_bindings == 0` and no in-flight `wake_fn`).
   - Drain all remaining events via `slc_cq_drain()` until empty (releasing any granted leases/permits extracted from drained events!).
   - Call `slc_cq_destroy(cq)` (returns `SLC_ERR_BUSY` if any bound op, `ready_cq_or_null` committer binding, or queued event remains).
5. Call `slc_engine_destroy(eng, timeout_ms)` from an external host thread (not a worker or timer thread).

> **C++ RAII destructors:** Destroying a `sluice::cxx` handle while still busy triggers `fatal_dtor_error` (`std::abort()`). Always call explicit `.close()` and check its return status in production code, or override `#define SLUICE_CXX_ON_DTOR_ERROR(handle_name, err)` for diagnostics before abort.

#### B. Non-Blocking Runtime `SLC_ERR_BUSY`

- `slc_gate_try_acquire()` / `slc_lane_try_acquire_permit()`: Contended or insufficient budget/permits right now — fall back to async `*_ex` or shed load.
- `slc_engine_post_node()` / `slc_group_submit_node()`: The `slc_task_node_t` is still armed from an earlier submission. **Critical:** receiving `SLC_ERR_BUSY` never proves the earlier submission has retired; wait for the previous task's completion signal before reusing the node.
- `slc_engine_drain_trace()`: Strictly single-consumer; another thread is actively draining.
- `Sluice::net` `StreamSocket` / `UdpSocket`: At most one armed read-side op and one armed write-side op per socket concurrently; a second concurrent op in the same direction returns `Error::busy`.

---

### 2.3 `SLC_ERR_OVERLOADED` & `SLC_ERR_DEADLINE_EXCEEDED`

- **`SLC_ERR_OVERLOADED` (`-15`)**: Returned immediately when `ByteGate` or `ResourceLane` queued waiters reach `max_waiters_total` (fast-reject overload protection, zero allocation).
  - **Check**: Read `slc_gate_get_stats()` (`queued_fast`, `queued_slow`, `used_bytes`, `used_slow_bytes`) and `slc_lane_get_stats()` (`active_permits`, `active_limit_k`, `queued_fast`, `queued_slow`).
  - **Tune**:
    1. Ensure `fast_reserve_bytes` / `fast_reserve_k` is sized so `LaneClass::slow` bursts cannot starve `LaneClass::fast` traffic.
    2. Use `slc_gate_shrink_lease()` (`SLUICE_1.2`) as soon as a large buffer is parsed/compressed down to its smaller output size.
    3. Adjust capacity dynamically at runtime via `slc_gate_set_budget()` / `slc_lane_set_limit()` (`SLUICE_1.5`), optionally driven by `Sluice::control` (`CodelShedder`, `GcraRateLimiter`, `AdaptiveGateController`, `AdaptiveLaneController`).
- **`SLC_ERR_DEADLINE_EXCEEDED` (`-16`)**: Queued op exceeded `slc_op_attrs_t::queue_deadline_ms`.
  - **`LAZY` deadline**: Zero timer overhead; expired ops are evicted when reached at dequeue/drain time.
  - **`ACTIVE` deadline**: Armed on the `O(log Q)` `TimerHeap` so expired ops are evicted promptly even when no leases/permits are being released (measured `0.00 ms` fast-path jitter up to `Q=10,000` waiters in [`v100_linux_benchmark.md`](../benchmarks/v100_linux_benchmark.md) §3 Suite 1C).

---

### 2.4 `SLC_ERR_FORK_POISONED`

Sluice installs a `pthread_atfork` generation counter across Core, `Sluice::micro`, `Sluice::net`, and Python/Rust bindings. After POSIX `fork()`:
- Every inherited handle returns `SLC_ERR_FORK_POISONED` (`Error::fork_poisoned`) without touching inherited mutexes, futexes, or worker threads.
- **Rule:** A forked child process **must not** reuse inherited Sluice handles or free artifacts already published into an `OrderedCommitter` — call `exec*()` or `_exit()` immediately.
- **Caveats:**
  - Raw `SYS_fork` / `clone(2)` syscalls bypassing libc `pthread_atfork` are detected only at cold lifecycle boundaries (`create`/`close`/`destroy`) via `::getpid()`.
  - If a `wake_fn` or callback calls `fork()` *after* a `MANUAL_PULL` artifact publication or `set_budget`/`set_limit` ledger commit, the child unwinds with `SLC_ERR_FORK_POISONED` without rolling back the parent's committed state.

---

### 2.5 `GroupCancelSnapshotTable` Overflow & Capacity Preallocation

When many distinct `TaskGroup`s queue concurrently on the same `ByteGate` or Token-Mode `ResourceLane`:
- **Default preallocation**: `prealloc_groups = (max_waiters_total > 0) ? min(max_waiters_total, 4096) : 32` (open-addressing table capacity `>= 2 * prealloc_groups`).
- **Symptom of overflow**: Excess distinct groups spill to a zero-allocation intrusive `overflow_head` linked list on `OpState`. Because `is_op_cancelled_locked()` scans `overflow_head` linearly under `mu_`, draining `G` excess distinct groups can degrade to **`O(G^2)`** under lock.
- **Fix (`SLUICE_1.9+`)**: Pre-size `max_cancel_groups` to at least your expected peak concurrent distinct `TaskGroup`s (up to `1u << 20`):

```cpp
sluice::cxx::GateConfig gcfg{};
gcfg.total_bytes          = 64 * 1024 * 1024;
gcfg.fast_reserve_bytes   = 16 * 1024 * 1024;
gcfg.prealloc_lease_slots = 4096;  // default 64, range [0, 1u << 20]; avoids runtime slot doubling
gcfg.max_cancel_groups    = 1024;  // default min(max_waiters_total, 4096) min 32; prevents O(G^2) overflow scan

sluice::cxx::LaneConfig lcfg{};
lcfg.capacity_k        = 16;
lcfg.fast_reserve_k    = 4;
lcfg.max_cancel_groups = 1024;

sluice::cxx::CommitterConfig ccfg{};
ccfg.max_reorder_window = 256;
ccfg.max_window_watches = 256;     // default 16 inline slots (0 extra alloc); range [1, 4096]
```

---

## 3. Environment Variables & Build-Time Tuning Knobs

### 3.1 Runtime Environment Variables

| Variable | Component | Effect |
| :--- | :--- | :--- |
| `SLUICE_NET_URING_FORCE_LEGACY=1` | `Sluice::net` (`io_uring`) | Forces legacy `IORING_SETUP_CLAMP` ring setup and disables all modern features (`DEFER_TASKRUN`, `MSG_RING`, `FIXED_FILES`, multishot). Sampled once in `Reactor::init()`. |
| `SLUICE_NET_URING_DISABLE_DEFER=1` | `Sluice::net` (`io_uring`) | Disables `IORING_SETUP_SINGLE_ISSUER \| IORING_SETUP_DEFER_TASKRUN` while keeping `FIXED_FILES`, `MSG_RING`, `MULTISHOT`, and `REGISTER_RING_FDS` active (programmatic equivalent: `UringTuningConfig::enable_single_issuer_defer = false`). Recommended for `>= 64 KiB` multi-connection bulk streaming (`+27.1%–+41.6%` tput); keep default `true` for `<= 16 KiB` RPC (`+27.5%–+44.4%` tput). |
| `SLUICE_NET_URING_DISABLE_MSG_RING=1` | `Sluice::net` (`io_uring`) | Forces `eventfd` `POLL_ADD` cross-thread wake instead of `IORING_REGISTER_SEND_MSG_RING`. |
| `SLUICE_NET_URING_DISABLE_FIXED_FILES=1` | `Sluice::net` (`io_uring`) | Disables `IORING_REGISTER_FILES` fixed descriptor table (uses raw OS fds). |
| `SLUICE_NET_URING_DISABLE_MULTISHOT=1` | `Sluice::net` (`io_uring`) | Disables `IORING_ACCEPT_MULTISHOT` and `IORING_RECV_MULTISHOT` (falls back to single-shot). |
| `SLUICE_LIB_DIR` / `SLUICE_STATIC` | Rust `sluice-sys` (`build.rs`) | Points Cargo to a prebuilt `libsluice` directory (overrides `pkg-config` and `--features vendored`); set `SLUICE_STATIC=1` to link statically. |

> **Cross-process IPC peer crash recovery (`Sluice::ipc` / `sluice.ipc` / `sluice-ipc`):** `ShmRing` spawns zero watchdog threads. Use `PeerLivenessProbe` (`pidfd_open`/`EVFILT_PROC`/`OpenProcess`) and `ShmRing::register_peer()` / `touch_heartbeat()` to detect dead peers; once quiescence is confirmed, call `ShmRing::reset_epoch()` to clear data pointers, close bits, and Line 3 peer metadata atomically before re-attaching a replacement worker. For Python `sluice.ipc`, ensure all exported `memoryview` / Arrow / DLPack views are released (`export_view_count == 0`) before `commit()` / `consume()` / `close()`.

### 3.2 Key Compile-Time Macros & CMake Flags

| Flag / Macro | Scope | Purpose |
| :--- | :--- | :--- |
| `-DSLUICE_CXX_FORBID_HEAP_ALLOC=1` | C++ headers | Compile-time deletes all heap-boxing overloads (`post_boxed`, `submit_boxed`, etc.) to enforce strict wrapper zero-allocation. |
| `-DSLUICE_EXEC_STD_INTEROP=1` | `<sluice/execution.hpp>` | Enables zero-wrapper interop with `NVIDIA/stdexec` or C++26 `<execution>`. |
| `-DSLUICE_ASIO_DISABLE_LEGACY_DEFERRED_ADAPTER=1` | `<sluice/asio.hpp>` | Opts out of the legacy `SLUICE_1.0` `DeferredSluiceOp` adapter. |
| `-DSLUICE_ENABLE_USDT=ON` | Core CMake (Linux) | Emits zero-overhead `.note.stapsdt` ELF probes under provider `sluice` (requires `<sys/sdt.h>` from `systemtap-sdt-dev`; zero writable globals, 0 ABI change). |
| `-DSLUICE_NET_LINUX_BACKEND=EPOLL\|IO_URING\|AUTO` | `modules/net` CMake | Selects Linux reactor backend (`EPOLL` default). |
| `-DSLUICE_NET_WIN32_BACKEND=IOCP\|WSAPOLL` | `modules/net` CMake | Selects Windows reactor backend (`IOCP` default). |

---

## 4. Built-in Zero-Alloc Telemetry & Histograms

Before turning on full event tracing, check lock-free counters and 24-bucket logarithmic latency histograms:
- **Always-on stats**: `slc_engine_get_stats()`, `slc_gate_get_stats()`, `slc_lane_get_stats()`, `slc_committer_get_stats()`, `slc_group_get_stats()`, `slc_cq_get_stats()`.
- **Gate & Lane latency histograms**: `slc_gate_get_latency()` and `slc_lane_get_latency()`.
- **Engine queue-wait & exec latency histograms (`SLUICE_1.7`, opt-in)**: Set `opts.flags |= SLC_FLAG_LATENCY_HIST` (`EngineConfig::enable_latency_hist = true`) at creation time, then query `slc_engine_get_latency()`. When disabled (default), zero shard memory is allocated and zero timestamps are captured on the task hot path.

---

## 5. Diagnosing Tail-Latency Spikes with `TraceRing` + Perfetto

### Step 1: Enable `TraceRing` on `Engine`

Allocate the fixed-capacity lock-free MPSC ring once at engine creation (`trace_ring_capacity` = power of 2 in `[64, 1u << 20]`; `0` = disabled with zero allocation):

```cpp
sluice::cxx::EngineConfig cfg{};
cfg.compute_threads        = 4;
cfg.trace_ring_capacity    = 16384;                             // power of 2 in [64, 1u << 20]
cfg.trace_init_mask        = sluice::cxx::TraceMask::wait_diag; // 0x1F (SLC_TRACE_MASK_WAIT_DIAG): waits, wakes, cancels, HoL (excludes fast_path)
cfg.trace_overwrite_oldest = true;                              // optional SLUICE_1.10 Seqlock flight-recorder (SLC_FLAG_TRACE_OVERWRITE_OLDEST)
cfg.enable_latency_hist    = true;                              // optional SLUICE_1.7 Engine queue/exec histograms
```

You can also start with `cfg.trace_init_mask = sluice::cxx::TraceMask::none` (C99 `slc_engine_options_t`: `opts.trace_init_mask = SLC_TRACE_MASK_NONE`) and toggle tracing dynamically at runtime with `eng.set_trace_mask(sluice::cxx::TraceMask::wait_diag)` (C99: `slc_engine_set_trace_mask(eng, SLC_TRACE_MASK_WAIT_DIAG)`, or `TraceMask::all` / `SLC_TRACE_MASK_ALL` = `0x3F` to include `TraceMask::fast_path` / `SLC_TRACE_MASK_FAST_PATH`). For always-on zero-alloc production diagnosis, feed drained events into `sluice::telemetry::LiveTraceAnalyzer<1024>` (`31.65M ev/s`, `0/0` heap allocs in [`v130_linux_benchmark.md`](../benchmarks/v130_linux_benchmark.md) §2) with an `AlertHook` that flips `TraceMask::none -> wait_diag` on HOL or tail-latency breaches (`SLC_TRACE_DRAIN_FLAG_OVERWRITTEN` indicates overwrite-oldest wrap).

### Step 2: Drain Events on a Host/Observer Thread

Call `slc_engine_drain_trace(eng, buf, cap, &out_count, &out_dropped_total, &out_flags)` periodically from a non-`wake_fn` thread:
- Loop while `(out_flags & SLC_TRACE_DRAIN_FLAG_MORE) != 0`.
- If `(out_flags & SLC_TRACE_DRAIN_FLAG_TRANSIENT_GAP) != 0`, a producer was mid-commit during the consumer's bounded 16-iteration spin — simply re-drain on the next tick.
- If `out_dropped_total` increases, increase `trace_ring_capacity`, drain more frequently, or clear `SLC_TRACE_MASK_FAST_PATH` (`1 << 5`).

### Step 3: Analyze with `tools/sluice_trace_analyze.py`

`tools/sluice_trace_analyze.py` (pure Python 3 stdlib, zero external dependencies) ingests Chrome Trace JSON, streaming JSONL, or plain JSON arrays produced from `slc_engine_drain_trace()`.

Try it end-to-end with the bundled demo (`-DSLUICE_BUILD_EXAMPLES=ON`):

```bash
# 1. Capture a deterministic backpressure + cancellation-storm trace
./build/example_pipeline_backpressure_trace_demo --json /tmp/sluice_trace.json

# 2. Generate terminal ASCII summary + JSON report + self-contained HTML5 Gantt + Perfetto .pftrace
python3 tools/sluice_trace_analyze.py /tmp/sluice_trace.json \
  --top-hol 10 \
  --json-out /tmp/sluice_report.json \
  --html /tmp/sluice_report.html \
  --pftrace /tmp/sluice_trace.pftrace

# 3. CI/regression mode: fail non-zero on any dropped events or sequence gaps (reads stdin via '-')
./build/example_pipeline_backpressure_trace_demo --json - \
  | python3 tools/sluice_trace_analyze.py - --fail-on-dropped --quiet --json-out /tmp/sluice_ci.json
```

**What to look for in the analyzer output:**
- **Top HoL (Head-of-Line) culprits (`--top-hol`)**: Pinpoints the exact `ordinal` stalling downstream items in `COMMITTER_REORDER_GAP` or blocking new submissions in `COMMITTER_WINDOW`.
- **Wait reason breakdown**: Separates `ENGINE_QUEUE` (worker saturation), `GATE_BUDGET` / `GATE_FIFO_OR_THROTTLE` (memory backpressure), `LANE_PERMIT` / `LANE_FIFO_OR_THROTTLE` (concurrency cap), and `COMMITTER_WINDOW` / `COMMITTER_REORDER_GAP` (ordered egress stall).
- **Cancellation causality (`cause_id` + `cancel_source`)**: Links each `CANCEL_TRIGGER` (`GROUP_REPORT_ERROR`, `OP_DEADLINE_ACTIVE`, `GATE_BUDGET_SHRINK`, `ENGINE_CLOSING`, etc.) to all downstream `CANCELLED` victims.

### Step 4: Inspect in Perfetto UI (or Emit `.pftrace` Directly from C++)

1. Open the `.pftrace` file generated by `--pftrace` in [ui.perfetto.dev](https://ui.perfetto.dev) to inspect per-primitive swimlanes, `cause_id` cancellation flow arrows, and counter tracks.
2. To emit `.pftrace` directly in C++ without Python (requires `-DSLUICE_BUILD_MODULE_TELEMETRY=ON`, `<sluice/telemetry/pftrace.hpp>`):
   - **Batch / offline**: Feed `slc_trace_event_t` arrays into `sluice::telemetry::PftraceBuilder` (`add_events()`, `record_gate_stats()`, `record_lane_stats()`) and write `builder.build()` to disk.
   - **Continuous `O(1)`-memory streaming**: Use `sluice::telemetry::PftraceStreamWriter` (`record_trace_event()`, `record_gate_stats()`, `record_net_loop_stats()`, etc.) on your observer thread (never inside `IN_WAKE_FN` / callbacks).

### Step 5: Optional Linux USDT Probes & Offline `bpftrace` Runbook (`tools/ebpf/`)

When built with `-DSLUICE_ENABLE_USDT=ON` (default `OFF`, zero writable globals, zero semaphores), Sluice emits `.note.stapsdt` ELF notes on low-frequency anomaly paths:
- **Core (`libsluice.so.1`, provider `sluice`, 11 probes)**: `gate_overloaded`, `deadline_exceeded`, `cancel_trigger`, `committer_sink_error`, `trace_ring_drop`, `gate_budget_changed`, `lane_limit_changed`, `lane_overloaded`, `timer_armed`, `timer_cancelled`, `timer_fired`.
- **Opt-In Modules (`modules/telemetry/include/sluice/telemetry/module_usdt.hpp`, 9 probes)**: `sluice_net:{pbuf_enobufs,multishot_fallback,send_zc_notif}`, `sluice_ipc:{slab_alloc_exhausted,slab_orphan_reclaimed}`, `sluice_control:{breaker_tripped,codel_shed}`, and `sluice_micro:{pool_park_contention,cache_spill}` (plus `tools/ebpf/module_diag.bt`). *(Note: for header-only `Sluice::control`, compile all TUs sharing `CircuitBreaker`/`PriorityLoadShedder` with consistent `-DSLUICE_ENABLE_USDT` flags.)*

Run the bundled offline `bpftrace` scripts under `tools/ebpf/` against a running process or shared library:

```bash
# 1. ByteGate overload & budget-change heatmap
sudo bpftrace tools/ebpf/bytegate_heatmap.bt /path/to/libsluice.so.1

# 2. OrderedCommitter sink-error / cancellation HOL triage
sudo bpftrace tools/ebpf/committer_hol.bt /path/to/libsluice.so.1

# 3. io_uring PBUF_RING ENOBUFS & multishot fallback monitor
sudo bpftrace tools/ebpf/uring_enobufs.bt <target_pid>  # or 0 for all processes
```

### Step 6: `v1.4.0` Module Diagnostics (`ShmSlabPool`, `BioTransportAdapter`, `BroadcastChannel`)

- **`ShmSlabPool` orphan slots after peer `SIGKILL`**: If `try_alloc()` returns `Error::busy` (`slab_alloc_exhausted`) after a worker crashes, detect death via `PeerLivenessProbe` and invoke `ShmSlabPool::reclaim_dead_peer_slots(dead_role)` (or `ShmCreditLedger::reclaim_dead_peer(dead_role)`), which bumps slot generations and returns leaked `ByteGate` credit atomically.
- **`BioTransportAdapter` stalled TLS handshake / missing `close_notify`**: Always drain `try_flush_pending()` / `async_flush_pending()` before closing the underlying `StreamSocket`; partial ciphertext writes are staged in `tx_stage_` and flushed prior to pulling new ciphertext from the external Memory-BIO.
- **`BroadcastChannel<T, Cap>` subscriber lag**: Slow subscribers that fall more than `Cap` messages behind receive a bounded lag error instead of stalling the publisher or allocating unbounded memory; increase `Cap` or shed/re-sync lagged subscribers.

### Step 7: `v1.5.0` / `v1.6.0` Diagnostics (`libsluice_ipc` `SOVERSION 1`, Cross-Platform IPC Wake, `TcpConnectionPool`, C++20 Modules)

- **`libsluice_ipc` `SOVERSION 1` packaging & dynamic loading**: Shared builds now emit `libsluice_ipc.so.1` (Linux, symlinked from `libsluice_ipc.so`) and `@rpath/libsluice_ipc.1.dylib` (macOS, `MACHO_COMPATIBILITY_VERSION 1.0.0`, `MACHO_CURRENT_VERSION 1.2.0`). If an older installer or `LD_LIBRARY_PATH` only copied `libsluice_ipc.so` without the `.1` SONAME symlink, re-run `cmake --install` or verify with `readelf -d` / `otool -D`.
- **Win32 cross-process `ShmRing` wakeups (`Local\<name>.{prod,cons}`)**: Sluice intentionally forbids Win32 `WaitOnAddress` for cross-process shared memory (Win32 `WaitOnAddress` is strictly intra-process and silently drops cross-process wakes). Instead, both C++ (`NativeWakeEvent::open_ring_pair_win32` + `ShmRing::set_native_wake_events`) and Rust (`sluice-ipc` auto-attach / `attach_win32_wake_events_for_shm`) pair named auto-reset `CreateEventW` handles (`Local\<trimmed>.prod` and `Local\<trimmed>.cons`) with the Dekker waiter-bit on `producer_wake_seq`/`consumer_wake_seq`. If `wait_readable()` / `wait_writable()` falls back to `Sleep(1)` polling, confirm that `shared_futex` is enabled and both peers opened the same normalized base SHM name (no `".."`, no control chars `< 0x20`, `<= 230` bytes).
- **macOS 14.4+ shared-memory futex**: Both C++ and Rust `sluice-ipc` resolve `os_sync_wait_on_address_with_timeout` and `os_sync_wake_by_address_any` dynamically via `dlsym(RTLD_DEFAULT, ...)` using `OS_SYNC_WAIT_ON_ADDRESS_SHARED` (`0x1`) and `OS_CLOCK_MACH_ABSOLUTE_TIME` (`32`). On macOS `< 14.4`, `dlsym` returns `nullptr` and `ShmRing` transparently falls back to 50 µs `nanosleep` with zero build or link errors.
- **`TcpConnectionPool<MaxConns>` stale peers & drain rejection**: Before returning a cached idle connection, `TcpConnectionPool` runs `probe_peer_closed()` (`MSG_PEEK` non-blocking probe) and automatically evicts half-closed peers while releasing their `ByteGate` lease. Once an attached `DrainCoordinator` enters draining state, new checkouts fail fast with `Error::engine_closing`, and returned handles are closed rather than re-pooled until all active guards drain.
- **C++20 Named Modules external `find_package` & MinGW-w64 guard**: Installed C++20 module metadata is placed in non-overlapping per-export-set `CXX_MODULES_DIRECTORY` subdirectories (`cxx-modules/core` and `cxx-modules/<export_name>`, requiring CMake `>= 3.28` + Ninja). On Windows MinGW-w64 GCC, `-DSLUICE_BUILD_CXX_MODULES=ON` emits a warning and skips module targets by default due to an upstream MSYS2 MinGW `.gcm` bug; pass `-DSLUICE_CXX_MODULES_ALLOW_MINGW=ON` to override for compiler testing.

### Step 8: `v1.7.0` Diagnostics (`io_uring` 3-Tier Fallback, Bounded HTTP `POST`, UDP GSO/GRO, P2300 Split)

- **`io_uring` kernel-tier fallback overrides**: On Linux 6.1+, `io_uring_reactor` selects `SINGLE_ISSUER | DEFER_TASKRUN | R_DISABLED` (Tier 1); on Linux 5.19–6.0 or when `SLUICE_NET_URING_DISABLE_DEFER=1`, it probes mutually-exclusive `COOP_TASKRUN | TASKRUN_FLAG` (Tier 2); on Linux 5.15–5.18 or when `SLUICE_NET_URING_FORCE_LEGACY=1`, it falls back to `IORING_SETUP_CLAMP` (Tier 3). Never OR `DEFER_TASKRUN` with `COOP_TASKRUN` (Linux returns `-EINVAL`).
- **Bounded HTTP `POST` (`400` / `413` / Slowloris)**: `HttpServerConfig::max_body_bytes` defaults to `0` (fail-closed, returning `400 Bad Request` for any non-zero `Content-Length`). To accept bounded `POST` bodies, set `max_body_bytes > 0` and pass a caller-owned `body_slot` (`body_slot.size() >= max_body_bytes`) to `serve_connection()` (missing/undersized slots fail immediately with `Error::invalid_arg`). Oversized payloads return `413 Payload Too Large` with `Connection: close`; `Transfer-Encoding`, duplicate `Content-Length`, `Expect: 100-continue`, and `GET`/`HEAD` bodies are always rejected with `400`.
- **UDP GSO/GRO capability probing**: Call `UdpSocket::gso_gro_capabilities()` to inspect runtime kernel support (`UDP_SEND_MSG_SIZE`/`UDP_RECV_MAX_COALESCED_SIZE` on Windows, `UDP_SEGMENT`/`UDP_GRO` on Linux; macOS/BSD cleanly report `false`). Unsupported hosts transparently fall back to single-datagram `sendto`/`recvfrom` without errors.
- **P2300 compile-time reduction**: Prefer `#include <sluice/execution/core.hpp>` in headers that only need stop tokens, CPOs, `read_env`, or `sender_adaptor_closure`; keep `<sluice/execution.hpp>` for full combinators/scope/algorithms.
