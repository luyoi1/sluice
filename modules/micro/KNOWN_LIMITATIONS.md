# `modules/micro` (`Sluice::micro`) Known Limitations & Scope Boundaries

1. **Scheduling Model vs Core `PriorityPool`**:
   - `MicroPool` is a homogeneous, non-prioritized, work-stealing micro-task executor (LIFO slot + bounded Chase-Lev deque + dual MPSC inboxes).
   - It does **not** provide Core `PriorityPool` priority lanes (`P0`/`P1`/`P2`), `FAST`/`SLOW` admission classes, or Core `TaskGroup` cancellation watermarks. Use Core `Engine` / `PriorityPool` whenever admission control or priority isolation is required.
2. **Thread-Private LIFO Slot & Stealing**:
   - `post_local()` places work in the caller worker's private LIFO slot (0 atomics); it is stolen only once displaced by a subsequent `post_local()`.
   - `BoundedChaseLevDeque` has a fixed power-of-two capacity (`[64, 1<<20]`). When full, `try_push()` / `try_push_batch()` return `false` / partial count.
3. **Over-Aligned `MicroLatch` in C++20 Coroutines**:
   - `MicroLatch` is `alignas(kMicroCacheLineBytes)` (`128 B` on Apple Silicon `arm64`), which exceeds `cxx::coro::kMaxFrameAlignment` (`64 B`). Do **not** store `MicroLatch` by value as a local variable inside a `Task<T>` coroutine frame; allocate it on a non-coroutine caller stack/heap and pass by pointer or reference.
4. **POSIX `fork()` Guard**:
   - In a forked child process, `MicroPool` and `ShardedByteCache` detect the fork on hot paths via a single atomic load of the `pthread_atfork` generation counter (with `kForkRegFailedBit` fail-closed latching and zero `::getpid()` syscalls) and return `Error::fork_poisoned` without touching inherited futexes, mutexes, or joining parent threads. Destructors silently drop poisoned handles (matching `Sluice::cxx`).
   - Known POSIX limitation (matching `src/core/fork_guard.cc`): raw `SYS_fork` / `clone(2)` syscalls that bypass libc `pthread_atfork` are detected only at cold lifecycle boundaries (`create`/`close`) via `::getpid()`.
5. **`ShardedByteCache` Ownership & Lifetime**:
   - The backing Core `ByteGate` (passed via `cxx::GateRef`) **must** outlive `ShardedByteCache::close()` and every derived `MicroLease`.
   - `ShardedByteCache` caches only `LaneClass::fast` requests `<= max_fast_alloc_bytes`; `LaneClass::slow` and oversized requests bypass directly to Core `ByteGate`.
   - `close()` fails with `Error::busy` if any cached or direct `MicroLease` is still live.
6. **`drain()` Caller Precondition**:
   - `MicroPool::drain()` waits until all workers are parked and all deques/inboxes are empty; callers must stop submitting new external tasks while waiting for a quiescent point. Worker-spawned subtasks finish cleanly before `drain()` returns.
7. **Apple Silicon Asymmetric Cores (UMA)**:
   - When `MicroPoolConfig::macos_user_initiated_qos` is `true` (default), worker threads request `QOS_CLASS_USER_INITIATED`. Lowest-index-first wakeup keeps light/medium workloads on the first few workers (typically P-cores on M-series SoCs), though macOS does not guarantee hard core pinning.
8. **Shared Library Symbol Visibility**:
   - `sluice_micro` exports its C++ ABI via `CXX_VISIBILITY_PRESET hidden`, `VISIBILITY_INLINES_HIDDEN ON`, and `SLUICE_MICRO_API` annotations rather than an unmangled C symbol list.
