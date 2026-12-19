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
