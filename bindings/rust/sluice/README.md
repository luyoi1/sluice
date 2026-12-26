# `sluice`

Safe RAII, `!Unpin` `Future`, and optional cross-platform Tokio `CompletionQueue`
bindings for the [Sluice](https://github.com/luyoi1/sluice) deterministic
concurrency and admission-control runtime (`SLUICE_1.0`..`1.10`, 102 C ABI symbols).

## Features

- **Default (zero external runtime crates)**: Safe RAII wrappers for `Engine`,
  `ByteGate` + `Lease` / `'static` `OwnedLease`, `TokenLane` + `Permit` /
  `'static` `OwnedPermit`, `ResourceLane`, `OpAttrs` (priority, active deadlines,
  `TaskGroup` binding, trace IDs), `OrderedCommitter<T>` (`MANUAL_PULL` zero-copy
  + `SLUICE_1.8` window watch), `TaskGroup`, `Timer`, split `(CqHandle, CqConsumer)`
  `CompletionQueue` + `CqReactor`, `TraceRing`, lock-free stats/latency histograms,
  and callback-mode `!Unpin` futures (`GateAcquireFuture`, `LaneRunFuture`,
  `TimerSleepFuture`).
- **`tokio`**: Adds `sluice::tokio_cq::TokioCqDriver` with a fixed heap-stable
  `OpSlot` slab, `'static` `OwnedLease` / `OwnedPermit` async acquisition, and
  zero-wait `Drop` cancellation (`AsyncFd` over `eventfd` on Linux or `pipe` on
  macOS/BSD; `tokio::sync::Notify` on non-Unix targets).
- **`vendored`**: Compiles and statically links `libsluice` from source via
  `sluice-sys/vendored` (requires `cmake` and a C++17 toolchain on `PATH`).

## Companion Workspace Crates

- **`sluice-ipc`** (`bindings/rust/sluice-ipc`): Safe Rust wrappers over the
  isolated `libsluice_ipc` shared-memory control plane (`ShmByteGate`,
  `ShmTokenLane`, `ShmSlab` ring/slab transports).
- **`sluice-tower`** (`bindings/rust/sluice-tower`): Tower `Layer` / `Service`
  middleware (`ByteGateLayer`, `TokenLaneLayer`, `.on_reject(...)`, and opt-in
  `--features http-body` streaming `TrackedBody`) for Axum, Tonic, and Hyper.

## Linking `libsluice`

`sluice-sys` resolves `libsluice` in this order:

1. `SLUICE_LIB_DIR=/path/to/dir` (set `SLUICE_STATIC=1` for static linking).
2. `--features vendored` (builds static `libsluice` into `OUT_DIR`).
3. `pkg-config --libs sluice` (via `PKG_CONFIG_PATH`).
4. In-repo fallback (`../../../build`).

## Quick Start

```rust,no_run
use sluice::{ByteGate, Engine, EngineOptions, GateOptions, LaneClass};

fn main() -> sluice::Result<()> {
    let eng = Engine::new(EngineOptions {
        compute_threads: 2,
        ..Default::default()
    })?;
    let gate = ByteGate::new(&eng, GateOptions::new(4096))?;

    if let Some(mut lease) = gate.try_acquire(1024, LaneClass::Fast, 0)? {
        lease.shrink(512)?;
    }

    drop(gate);
    // Explicit deterministic teardown (returns Engine on retryable failure):
    eng.close(Engine::DEFAULT_CLOSE_TIMEOUT_MS)?;
    Ok(())
}
```

## Shutdown & Drop Notes

- Child handles (`ByteGate`, `TokenLane`, `ResourceLane`, `OrderedCommitter`,
  `TaskGroup`, `Timer`) hold an `Arc` to the parent engine so native teardown
  order is enforced automatically.
- For deterministic error handling on shutdown, drop all child handles/clones
  and call `Engine::close(timeout_ms)`. On implicit `Drop`, `Engine` waits up
  to `engine.close_timeout_ms()` (default `5_000` ms, configurable via
  `Engine::set_close_timeout_ms`) and logs to `stderr` rather than panicking if
  teardown fails.
- Callback-mode `!Unpin` futures (`GateAcquireFuture`, `LaneRunFuture`,
  `TimerSleepFuture`) cancel on `Drop` and park until completion retirement;
  prefer `TokioCqDriver` (`--features tokio`) when dropping pending futures
  from async tasks under contention.

## Requirements & License

- MSRV: Rust `1.77` (`edition = "2021"`).
- License: MIT (see [LICENSE](LICENSE)).
