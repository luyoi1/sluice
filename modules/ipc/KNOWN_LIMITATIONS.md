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
   - On Linux, `wait_readable()` and `wait_writable()` use cross-process non-private `SYS_futex(FUTEX_WAIT / FUTEX_WAKE)` when `IpcConfig::enable_shared_futex` is enabled.
   - On macOS and Windows, `wait_readable()` and `wait_writable()` fall back to bounded yield + short sleep polling (`nanosleep` / `Sleep`) to maintain zero hidden threads and zero external dependencies.
   - `ShmRegion::from_fd()` is a POSIX-only API and returns `Error::invalid_arg` on Windows.

5. **`IpcCommitterPump` Reorder-Skew Precondition**:
   - `IpcCommitterPump::pump()` flushes buffered `pending_` items before peeking new frames from `resp_ring`. Callers must bound in-flight ordinal reorder distance strictly below `OrderedCommitter`'s `max_reorder_window` (e.g. via `ResourceLane` concurrency limits) so an earlier missing ordinal cannot sit behind a future ordinal stalled at `pending_[head_]`.

6. **`ShmBroadcastHub<MaxSubscribers>` & `ShmSlabPool` 8-bit `owner_id` Semantics**:
   - `ShmBroadcastHub` is a single-publisher, multi-subscriber fan-out hub (1-to-N, `1 <= MaxSubscribers <= 64`) built over independent SPSC `ShmRing` instances; concurrent calls to `broadcast()` from multiple threads on the same hub instance must be externally serialized.
   - `ShmSlabPool` encodes `owner_id` as an 8-bit tag (`[0..255]`) in the 64-bit slot state word (`[gen:32 | owner:8 | refcount:16 | state:8]`). Up to 256 distinct logical owners are supported per slab pool without wire-format changes; callers running >256 worker processes should partition workers across multiple `ShmSlabPool` instances or map workers to fault domains.


