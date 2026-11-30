# Known Limitations (v0.1 Week 1 Baseline)

1. **Custom third-party forwarding executors erased inside `asio::any_io_executor` (`R6-01`)**
   - `sluice::asio::async_acquire` and `sluice::asio::async_with_permit` detect Sluice target engines across:
     - `sluice::asio::basic_executor<Allocator>`
     - `asio::strand<sluice::asio::basic_executor<Allocator>>`
     - Non-erased forwarding adapters that forward `asio::query(ex, sluice::asio::engine_handle)`
     - `asio::any_io_executor` wrapping `sluice::asio::executor`, `asio::strand<sluice::asio::executor>`, or `asio::strand<asio::any_io_executor>`
   - If a caller wraps a Sluice executor inside an arbitrary custom third-party adapter type **and then type-erases that custom adapter into `asio::any_io_executor`**, standard C++ RTTI cannot inspect the hidden adapter type through `asio::any_io_executor` without modifying Asio itself. Callers needing shutdown-rejection guarantees should bind Sluice executors (or `strand` / `any_io_executor` directly over them) rather than erasing unknown wrapper types inside `any_io_executor`.

2. **Week 2 Primitives Pending (`ByteGate` / `ResourceLane` / `OrderedCommitter` / `slc_op_cancel`)**
   - Week 1 freezes the L0 C99 ABI (`38` versioned `slc_*@@SLUICE_1.0` exports), L1 RAII layer, L2 Asio executor/contract layer, and Week 1 core (`PlatformThread`, `CgroupTopology`, `ForkGuard`, `WorkerSlot`, `PriorityPool`, `GroupCore`).
   - `ByteGate`, `ResourceLane`, `OrderedCommitter`, `TimerHeap`, and `slc_op_cancel` currently return `SLC_ERR_INTERNAL` after strict argument validation and will be implemented in Week 2.

3. **Lease Token Finite Uniqueness (`ByteGate`)**
   - `ByteGate` 64-bit lease tokens have a per-slot non-zero generation cycle of `2^24 - 1`, and cross-gate `gate_salt` uniqueness covers the process-wide low 23 bits (`2^23` consecutive gate creations via odd step `0x9E3779B9u`), providing finite uniqueness without permanent wraparound immunity.

4. **L2 Asio `asio::deferred` Initiation Rejection Semantics (`DeferredSluiceOp`)**
   - Direct `co_await` on a deferred `async_acquire` / `async_with_permit` operation catches synchronous initiation rejections (e.g. `SLC_ERR_ENGINE_CLOSING`) inside `DeferredSluiceOp` and delivers them via `exception_ptr` to Asio's `awaitable_async_op_handler`, so `try { co_await d; } catch (const asio::system_error&)` works cleanly.
   - For non-coroutine handlers (including `asio::bind_executor(strand, handler)` and `parallel_group`), synchronous initiation rejection by a closing/poisoned target Sluice engine propagates `asio::system_error` synchronously to the caller and never invokes the user handler off-strand on the calling thread. If the handler is bound to a non-Sluice external executor (such as an alive `asio::io_context` strand), initiation proceeds and `SLC_ERR_ENGINE_CLOSING` from the closed `ByteGate` / `ResourceLane` is posted onto that external executor.
