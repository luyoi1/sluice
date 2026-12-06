# Known Limitations (v0.4)

1. **Custom third-party forwarding executors erased inside `asio::any_io_executor` (`R6-01`)**
   - `sluice::asio::async_acquire` and `sluice::asio::async_with_permit` detect Sluice target engines across:
     - `sluice::asio::basic_executor<Allocator>`
     - `asio::strand<sluice::asio::basic_executor<Allocator>>`
     - Non-erased forwarding adapters that forward `asio::query(ex, sluice::asio::engine_handle)`
     - `asio::any_io_executor` wrapping `sluice::asio::executor`, `asio::strand<sluice::asio::executor>`, or `asio::strand<asio::any_io_executor>`
   - If a caller wraps a Sluice executor inside an arbitrary custom third-party adapter type **and then type-erases that custom adapter into `asio::any_io_executor`**, standard C++ RTTI cannot inspect the hidden adapter type through `asio::any_io_executor` without modifying Asio itself. Callers needing shutdown-rejection guarantees should bind Sluice executors (or `strand` / `any_io_executor` directly over them) rather than erasing unknown wrapper types inside `any_io_executor`.

2. **Lease Token Finite Uniqueness (`ByteGate`)**
   - `ByteGate` 64-bit lease tokens have a per-slot non-zero generation cycle of `2^24 - 1`, and cross-gate `gate_salt` uniqueness covers the process-wide low 23 bits (`2^23` consecutive gate creations via odd step `0x9E3779B9u`), providing finite uniqueness without permanent wraparound immunity.

3. **L2 Asio `asio::deferred` & `asio::cancel_after` Executor Serialization Semantics (`DeferredSluiceOp`)**
   - Direct `co_await` on a deferred `async_acquire` / `async_with_permit` operation catches synchronous initiation rejections (e.g. `SLC_ERR_ENGINE_CLOSING`) inside `DeferredSluiceOp` and delivers them via `exception_ptr` to Asio's `awaitable_async_op_handler`, so `try { co_await d; } catch (const asio::system_error&)` works cleanly.
   - For non-coroutine handlers (including `asio::bind_executor(strand, handler)` and `parallel_group`), synchronous initiation rejection by a closing/poisoned target Sluice engine propagates `asio::system_error` synchronously to the caller and never invokes the user handler off-strand on the calling thread. If the handler is bound to a non-Sluice external executor (such as an alive `asio::io_context` strand), initiation proceeds and `SLC_ERR_ENGINE_CLOSING` from the closed `ByteGate` / `ResourceLane` is posted onto that external executor.
   - When composing `asio::cancel_after` with a multi-threaded `sluice::asio::executor`, callers MUST bind the timed operation/coroutine to a serialized `asio::strand` (e.g. per-task `asio::make_strand(ex)`), because Asio's internal `detail::timed_cancel_op` coordinates timer and operation completions via non-atomic flags.

4. **Mixed Sync/Async `ResourceLane` Dispatch (`slc_lane_run_sync*` vs `slc_lane_run_async*`)**
   - Queued `slc_lane_run_sync()` / `slc_lane_run_sync_prio()` callers execute `leaf_fn` strictly on their own initiating thread via permit handoff (`OpState::sync_permit_handoff`), so releasing a permit never runs another synchronous waiter's `leaf_fn` on the releaser's stack.
   - However, `slc_lane_run_async()` / `slc_lane_run_async_prio()` / `slc_lane_run_async_ex()` callbacks have no dedicated caller thread and continue executing `leaf_fn` inline on the draining thread that triggered the grant (permit release, cancellation, or ACTIVE deadline timer). If sync and async operations are mixed on the same `ResourceLane`, releasing a permit may execute a queued async item's `leaf_fn` before `slc_lane_run_sync*()` returns.
   - To completely eliminate inline `leaf_fn` execution on releasing/cancelling/timer threads (e.g., for external event-loop or async-I/O hosts), use a dedicated Token-Mode `ResourceLane` (`SLC_LANE_FLAG_PERMIT_TOKEN` with `slc_lane_try_acquire_permit` / `slc_lane_acquire_permit_async` / `slc_lane_release_permit`), which delivers grants strictly via `SLC_CQ_EVENT_LANE_PERMIT` with zero `leaf_fn` or `done_cb` execution.

5. **`ResourceLane` Priority Queue Enqueue Sequence Non-Wraparound (`lane_enq_seq`)**
   - `ResourceLaneCore` assigns a strictly monotonic 64-bit `next_enq_seq_` (starting at `1`) under `ResourceLaneCore::mu_` to break ties among equal `priority_key` waiters in strict FIFO order via lexicographic `(lane_prio_key, lane_enq_seq)` comparison.
   - Strict total-order and FIFO tie-breaking proofs assume `uint64_t next_enq_seq_` does not wrap around within a single `ResourceLane` instance lifetime (at 1 op/ns this spans ~584 years).

6. **Token-Mode `ResourceLane` Permit Token Finite Uniqueness (`lane_tag` & `gen`)**
   - `slc_permit_token_t` packs a 20-bit non-zero `lane_tag`, a 24-bit non-zero per-slot `gen`, and a 20-bit `permit_id`. These are two **separate, non-multiplicative** finite uniqueness bounds:
     1. **Cross-instance `lane_tag` cycle**: `EngineCore::next_lane_tag()` skips zero on the low 20 bits with odd step `0x9E3779B9u`, guaranteeing `2^20 - 1` (`1,048,575`) consecutive distinct Token-Mode `ResourceLane` creations before `lane_tag` wraps.
     2. **Per-slot `gen` cycle**: each permit slot advances a 24-bit non-zero `gen` on every `slc_lane_release_permit()`, giving `2^24 - 1` (`16,777,215`) releases per slot before `gen` wraps within the same instance.
   - Because `initial_permit_gen(lane_tag, permit_id)` is computed deterministically from `(lane_tag, permit_id)`, recreating a Token-Mode lane after `2^20 - 1` creations reuses both the same `lane_tag` and the same initial `gen` for each slot; callers MUST NOT multiply the two periods as a single combined uniqueness window.
