# Sluice::ipc (`modules/ipc`) Known Limitations & Engineering Boundaries

This document records the intentional engineering boundaries of the opt-in `Sluice::ipc` module.

1. **Strict SPSC Concurrency Model**:
   - `ShmRing` is a single-producer, single-consumer (SPSC) lock-free ring buffer.
   - Concurrent calls to `try_reserve()`/`commit()` from multiple producers, or concurrent calls to `try_peek()`/`consume()` from multiple consumers on the same `ShmRing`, are undefined unless externally serialized.
   - For multi-worker topologies, allocate one dedicated `ShmRing` pair per worker or serialize access externally.

2. **No Hidden Background Threads / Process Crash Semantics**:
   - `Sluice::ipc` strictly creates zero hidden background threads or watchdog processes.
   - If a peer process crashes (`SIGKILL` / abort) while holding an uncommitted `Reservation` or unconsumed `FrameView`, `ShmRing` cannot automatically detect peer death from shared memory alone.
   - Callers MUST combine bounded `wait_readable(timeout_ns)` / `wait_writable(min_free, timeout_ns)` timeouts with OS-level process supervision (`waitpid`, `pidfd`, or pipe EOF) and call `close_producer()` / `close_consumer()` on peer failure.

3. **Untrusted Peer Boundary & Maximum Wrappable Frame Size**:
   - `ShmRing` caches `data_capacity` and `data_mask` locally at `init()`/`attach()` time and validates `write_pos`, `read_pos`, 8-byte alignment, skip-marker length, and payload length on every operation, returning `Error::internal` without out-of-bounds memory access if a peer corrupts shared memory.
   - However, shared memory is writable by both processes: a malicious peer can still overwrite payload bytes of a frame it already published (TOCTOU) or stall progress by refusing to advance `read_pos`/`write_pos`. Callers crossing a trust boundary should copy/validate payload fields before use.
   - Because end-of-ring contiguous wraparound inserts a `kFrameFlagSkipWrap` marker at `[offset, data_capacity)` while placing the frame at `[0, total)`, `try_reserve()` enforces `aligned_frame_total(len) <= data_capacity / 2` (`max_payload_bytes() == data_capacity / 2 - 8`). This guarantees the skip marker and frame are always disjoint and a valid frame can never deadlock on an empty ring from any offset.

4. **Platform Wakeup Semantics**:
   - **Linux**: `wait_readable()` and `wait_writable()` use cross-process non-private `SYS_futex(FUTEX_WAIT / FUTEX_WAKE)` when `IpcConfig::enable_shared_futex` is enabled. On Linux 6.7+, `ShmRingNetBridge::arm_readable_wait()` and `arm_writable_wait()` submit non-private `IORING_OP_FUTEX_WAIT` (`FUTEX2_SIZE_U32`, never `FUTEX2_PRIVATE`) directly on `producer_wake_seq` / `consumer_wake_seq` with 0 eventfds and 0 helper threads.
   - **macOS 14.4+**: `wait_readable()` and `wait_writable()` dynamically resolve XNU's `os_sync_wait_on_address_with_timeout` and `os_sync_wake_by_address_any` via `dlsym(RTLD_DEFAULT, ...)` (`pthread_once`) with `OS_SYNC_WAIT_ON_ADDRESS_SHARED` / `OS_SYNC_WAKE_BY_ADDRESS_SHARED` (`0x1`) and `OS_CLOCK_MACH_ABSOLUTE_TIME` (`32`). On macOS `< 14.4`, they transparently fall back to bounded 50 µs `nanosleep` polling.
   - **Windows**: `wait_readable()` and `wait_writable()` support zero-hidden-thread cross-process wakeup via named auto-reset `CreateEventW` handles (`Local\<trimmed>.prod` and `Local\<trimmed>.cons` via `NativeWakeEvent::open_ring_pair_win32()` + `ShmRing::set_native_wake_events()`) paired with the Dekker waiter-bit protocol (`SeqCst` fence + mandatory post-arm recheck + `WaitForSingleObject`). Anonymous/unattached rings fall back to bounded yield + `Sleep(1)`.
   - **Explicit Windows Prohibitions**: Win32 `WaitOnAddress` / `WakeByAddressSingle` is strictly intra-process and MUST NOT be used for cross-process shared-memory IPC (it silently misses wakes across `MapViewOfFile` mappings). Likewise, `ShmRingNetBridge` intentionally does NOT bridge Win32 `HANDLE` events into IOCP via `RegisterWaitForSingleObject`, because doing so spawns hidden Windows thread-pool threads and violates Sluice's 0-hidden-thread invariant.
   - `ShmRegion::from_fd()` is a POSIX-only API and returns `Error::invalid_arg` on Windows.

5. **`IpcCommitterPump` Reorder-Skew Precondition**:
   - `IpcCommitterPump::pump()` flushes buffered `pending_` items before peeking new frames from `resp_ring`. Callers must bound in-flight ordinal reorder distance strictly below `OrderedCommitter`'s `max_reorder_window` (e.g. via `ResourceLane` concurrency limits) so an earlier missing ordinal cannot sit behind a future ordinal stalled at `pending_[head_]`.

6. **`ShmBroadcastHub<MaxSubscribers>` & `ShmSlabPool` 8-bit `owner_id` Semantics**:
   - `ShmBroadcastHub` is a single-publisher, multi-subscriber fan-out hub (1-to-N, `1 <= MaxSubscribers <= 64`) built over independent SPSC `ShmRing` instances; concurrent calls to `broadcast()` from multiple threads on the same hub instance must be externally serialized.
   - `ShmSlabPool` encodes `owner_id` as an 8-bit tag (`[0..255]`) in the 64-bit slot state word (`[gen:32 | owner:8 | refcount:16 | state:8]`). Up to 256 distinct logical owners are supported per slab pool without wire-format changes; callers running >256 worker processes should partition workers across multiple `ShmSlabPool` instances or map workers to fault domains.


