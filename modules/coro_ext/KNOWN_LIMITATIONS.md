# `modules/coro_ext` Known Limitations

1. **Header-only C++20 opt-in module (`Sluice::coro_ext`)**: Requires C++20 coroutines and links strictly against `Sluice::cxx_coro`. Disabled by default (`SLUICE_BUILD_MODULE_CORO_EXT=OFF`); zero impact on `libsluice` ABI or core headers.
2. **Type constraints**: Both `AsyncChannel<T, Capacity>` and `AsyncGenerator<T>` require non-void, non-reference, unqualified (`!const`, `!volatile`), nothrow move-constructible, nothrow destructible `T` with `alignof(T) <= kMaxFrameAlignment` (64 B).
3. **Destruction while active**:
   - Destroying an `AsyncChannel` while senders/receivers are suspended or `active_waiters_ != 0` invokes `fatal_dtor_error("AsyncChannel", Error::busy)`.
   - Destroying a `ChannelAwaiter` / `TimedChannelAwaiter` while still suspended/in-flight invokes `fatal_dtor_error(..., Error::busy)`.
   - Destroying an `AsyncGenerator` while actively executing (`kGenRunning`) invokes `fatal_dtor_error("AsyncGenerator", Error::busy)`.
4. **No synchronous inline resume**: `EnvResumeTarget` requires either `CoroEnv::cq_disp` or `CoroEnv::engine_sched`; if neither is present, `send`/`recv` return `Error::invalid_arg` rather than resuming inline on a peer or cancel-callback stack.
5. **Arena alignment & `-O0` sanitizer sizing**: Custom `CoroFrameArena` instances must provide 64-byte aligned blocks (`kMaxFrameAlignment = 64`). Under unoptimized (`-O0`) ASan/UBSan builds, coroutine frames embedding `TimedChannelAwaiter` or `GateAcquireAwaiter` require >= 64 KiB pool slots (`CoroFramePool<65536u, N>`).
6. **Single-consumer `AsyncGenerator<T>`**: `AsyncGenerator<T>` is single-consumer, non-thread-safe across concurrent `next()` calls on the same generator instance. Cross-thread fan-out/fan-in should use `AsyncChannel<T, Capacity>` with `from_channel` / `to_channel`.

## Phase 2 Additions (`v0.12.0`: `select`, `Watch<T>`, `batch_channel_recv`)

7. **Header stdlib allowlist & zero-heap guarantee**: `select.hpp`, `watch.hpp`, and `batch.hpp` stay strictly within `coro.hpp`'s stdlib include allowlist (no `<variant>`, `<optional>`, `<vector>`, `<mutex>`, `<algorithm>`, `<concepts>`). All Phase 2 awaiters, `SelectResult`, `Watch`, `InlineBatch`, and `SelectBranchTraits::state_type` enforce `alignof <= kMaxFrameAlignment` (64 B).
8. **`select` constraints & active destruction**:
   - `select` requires at least 1 branch (`static_assert`), allows at most 1 `select_default()` branch (always probed strictly last, even under `SelectPolicy::round_robin`).
   - Destroying `SelectAwaiter` while `remaining_ != 0` invokes `fatal_dtor_error("SelectAwaiter", Error::busy)`.
   - Custom external branches plugging in via `SelectBranchTraits<Branch>` (e.g., `modules/net` non-destructive readiness awaiters) must uphold Claim-Before-Pop (`ctx.try_claim_win()` before destructive consumption) and guarantee exactly one of `{ctx.notify_won/lost(), try_cancel() returning true}` fires per `SelectArmStatus::armed`.
9. **`Watch<T>` & `WatchReadGuard<T>`**:
   - `WatchReadGuard<T>` is non-movable and holds `Watch<T>::rw_lock_` in shared mode; **never hold it across a `co_await` suspension point**.
   - `Watch::modify(fn)` holds `rw_lock_` (exclusive) then `waiter_lock_`; `fn` must be `noexcept` and must not re-enter the same `Watch`.
   - Destroying `Watch<T>` or `WatchChangedAwaiter` while waiters remain active invokes `fatal_dtor_error(..., Error::busy)`.
   - Final-update-before-close drain: `changed()` / `has_changed()` / `watch_changed()` always deliver any unseen version (`version != seen_version`) before reporting `Error::engine_closing`.
10. **`batch_channel_recv` & `InlineBatch<T, MaxK>`**:
    - `batch_channel_recv(Span<T>)` requires `nothrow_move_assignable_v<T>`; use `InlineBatch<T, MaxK>` for move-only or non-assignable types (such as `LeasedItem<Payload>`).
    - Large `InlineBatch<T, MaxK>` buffers should be owned outside the coroutine frame (passed by reference) to avoid coroutine frame bloat.
    - Timer windowing starts on the consumer's `await_suspend` (`from_start`), never inside a producer's `try_send()`. Use `batch_channel_recv_from_first` (or `co_await ch.recv()` + `co_await batch_channel_recv()`) for wait-for-first + coalesce semantics.
    - Under unoptimized (`-O0`) ASan/UBSan builds, `BatchRecvAwaiter` / `WatchChangedAwaiter` tests require >= 64 KiB pool slots (`CoroFramePool<65536u, N>`), and multi-branch `select` drivers require >= 128 KiB pool slots (`CoroFramePool<131072u, N>`).

## Wave 4B Additions (`v1.1.0`: `AsyncScope`, `with_timeout` / `when_any`, `stream_ops`)

11. **`AsyncScope` (P3149 Nursery)**:
    - Single-joiner structured concurrency: concurrent second `co_await scope.join()` returns `Error::busy`; `spawn()` after `close()` or `join()` destroys the child frame and returns `Error::engine_closing`.
    - Destroying `AsyncScope` while `active_count() != 0` or destroying `JoinAwaiter` while suspended invokes `fatal_dtor_error(..., Error::busy)`.
    - Child frames are destroyed via `GroupChildDestroyTrampoline` strictly before decrementing `active_count`, ensuring all arena slots are returned before `join()` resumes the caller.
12. **`with_timeout` & `when_any` (`combinators.hpp`)**:
    - Both combinators enforce a strict dual-branch quiesce barrier (`remaining_ == 0`) before resuming the caller, guaranteeing zero UAF of coroutine frames or stack-owned state.
    - `with_timeout(..., timeout_ms == 0)` expires immediately with `Error::timeout` without launching the child task.
    - Destroying `TimeoutAwaiter` or `WhenAny2Awaiter` while `remaining_ != 0` invokes `fatal_dtor_error(..., Error::busy)`.
13. **`stream_ops.hpp` (`take`, `filter`, `transform`, `batch`)**:
    - `take` and `transform` allocate zero coroutine frames; `filter` and `batch` use an inline `8 KiB` 64-byte-aligned driver buffer (`alignas(64)`) with zero heap allocation (fully compatible with `-DSLUICE_CXX_FORBID_HEAP_ALLOC=1`).
    - All stream adapters are single-consumer and non-thread-safe across concurrent `next()` calls, matching `AsyncGenerator<T>`.

## `v1.6.0` Additions (`BoundedAsyncErrScope`, Rvalue-Safe Stream `operator|`)

14. **`BoundedAsyncErrScope<MaxInflight>` (`scoped_ext.hpp`)**:
    - `MaxInflight` must be in `[1, 1024]`; uses an inline `AsyncChannel<uint8_t, MaxInflight>` permit pool with zero heap allocations.
    - When the first child fails with a non-OK `Status` (or `request_stop()` is called), `BoundedAsyncErrScope` atomically captures `first_error()`, requests stop on `scope_.token()`, and closes `permits_` so any `spawn_bounded()` / `spawn_bounded_on()` currently awaiting a permit wakes immediately with the error instead of deadlocking.
    - Callers must still `co_await scope.join()` after all `spawn_bounded()` calls have returned and before destroying `BoundedAsyncErrScope`.
15. **Rvalue-Safe Stream `operator|` (`stream_ops.hpp`)**:
    - Chained rvalue pipelines (e.g., `gen | pipe::filter(...) | pipe::transform(...) | pipe::take(...)`) store rvalue upstream adapters by value inside `detail::UpstreamHolder<detail::OwnedUpstream<Stream>>` (0 heap allocations, 0 dangling references), while lvalue roots continue to be borrowed by pointer.
    - **Idle-state move constraint**: `FilterStream`, `BatchStream`, and `BufferedPoolStream` support move construction **strictly while idle** (no active `InlinePullDriver` handle and no in-flight buffered slots). Moving an adapter while a pull is suspended or slots are in-flight invokes `fatal_dtor_error(..., Error::busy)`. Move assignment remains deleted on inline-driver adapters.
    - **Coroutine frame sizing**: Because rvalue pipelines own intermediate `FilterStream` / `BatchStream` stages inline by value, each inline-driver stage contributes `DriverFrameBytes` (default `8 KiB`) to the composed stream object size. Size `CoroFramePool` slots accordingly (or tune `DriverFrameBytes`) when chaining multiple `filter`/`batch` stages inside a single coroutine frame.


