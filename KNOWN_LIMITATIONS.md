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
