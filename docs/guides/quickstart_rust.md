# Rust 5-Minute Quickstart

Use Sluice's deterministic C99 core, runtime-agnostic `CqDriver` / `!Send` `LocalCqReactor` (zero `tokio` required), pure-Rust shared-memory IPC, and `sluice-tower` streaming HTTP middleware (`TrackedBody` + `.on_reject()`).

---

## 1. 30-Second Crate Selection

The Rust workspace lives under [`bindings/rust/`](../../bindings/rust/) and ships 4 crates:

| Crate | Purpose | Runtime Requirement |
| :--- | :--- | :--- |
| **`sluice`** | Safe RAII wrapper over `Engine`, `ByteGate`, `TokenLane`, `OrderedCommitter`, `Timer`, `CqDriver`, and `!Send` `LocalCqDriver` | `tokio` enabled by default; `--no-default-features` compiles with **0 `tokio`** |
| **`sluice-tower`** | Tower `Layer` / `Service` middleware (`ByteGateLayer`, `TokenLaneLayer`) with `.on_reject()` and `http-body` `TrackedBody` full-stream leasing | `tokio` + `tower-service` (optional `http-body` feature) |
| **`sluice-ipc`** | Pure-Rust lock-free cross-process `ShmRing`, `ShmSlabPool` (`try_alloc_owned` / `reclaim_owner_slots`), and `ShmShardedChannel` wire-compatible with C++ & Python | Zero C library required |
| **`sluice-sys`** | Raw `SLUICE_1.0..1.10` 102-symbol C99 FFI bindings (`pkg-config`, `SLUICE_LIB_DIR`, or `--features vendored`) | Links `libsluice` |

---

## 2. 2-Minute Cargo Integration (Local Path / Git, Offline-Safe)

Sluice crates are currently consumed via Cargo `path` or `git` dependencies (not yet published on crates.io):

```toml
[dependencies]
# Option A: From a local checkout (builds libsluice automatically via `vendored`)
sluice = { path = "../sluice/bindings/rust/sluice", features = ["vendored"] }
sluice-tower = { path = "../sluice/bindings/rust/sluice-tower", features = ["http-body"] }

# Option B: Runtime-agnostic (0 `tokio`) using your own CqReactor / LocalCqReactor
# sluice = { path = "../sluice/bindings/rust/sluice", default-features = false, features = ["vendored"] }

# Option C: Git dependency pinned to a release tag
# sluice = { git = "https://github.com/luyoi1/sluice.git", tag = "v1.5.0", features = ["vendored"] }
```

If you already built `libsluice` with CMake, omit `vendored` and point Cargo at your build/install directory:

```bash
export SLUICE_LIB_DIR=/path/to/sluice/build
```

---

## 3. 2-Minute Before/After Demo (`<= 120` Lines)

[`bindings/rust/sluice-tower/examples/demo_before_after_axum.rs`](../../bindings/rust/sluice-tower/examples/demo_before_after_axum.rs) drives an in-memory `Service::call` streaming HTTP workload (0 sockets, 0 port conflicts, `< 2 s`):

```bash
cargo run --manifest-path bindings/rust/Cargo.toml --offline --locked \
  -p sluice-tower --features http-body,sluice/vendored \
  --example demo_before_after_axum
```

### What It Compares

1. **Before (unprotected streaming responses)**: 12 slow `64 KiB` streaming responses open concurrently before chunks drain, pushing peak in-flight bytes to `768 KiB` (`3×` the `256 KiB` budget) with `0` rejections.
2. **After (`ByteGateLayer::on_reject(... 429 ...).track_response_body()`)**:
   - `TrackedBody` keeps each slow stream's `ByteGate` lease held across every response chunk until the stream finishes or drops (preventing premature lease release when response headers return).
   - Excess slow streams arriving under saturation immediately receive `HTTP 429 Too Many Requests` via `.on_reject()`, bounding peak in-flight bytes to `<= 256 KiB`.
   - Fast `64 B` requests pass immediately through `fast_reserve_bytes` with `HTTP 200 OK` and low Fast P99 latency.

---

## 4. Minimal Snippets: `sluice-tower` & Zero-`tokio` `LocalCqReactor`

### Streaming HTTP Middleware (`TrackedBody` + `.on_reject()`)

```rust
use std::sync::Arc;
use http::{Response, StatusCode};
use sluice::{ByteGate, DeadlineMode, Engine, EngineOptions, GateOptions, LaneClass};
use sluice::tokio_cq::TokioCqDriver;
use sluice_tower::{ByteGateLayer, ClassifierDecision, FnClassifier};

let eng = Engine::new(EngineOptions { compute_threads: 2, ..Default::default() })?;
let driver = Arc::new(TokioCqDriver::new(128)?);
let gate = ByteGate::new(&eng, GateOptions {
    total_bytes: 256 * 1024,
    fast_reserve_bytes: 64 * 1024,
    max_waiters_total: 4,
    deadline_mode: DeadlineMode::Active,
    ..Default::default()
})?;

let layer = ByteGateLayer::new(Arc::clone(&driver), gate, FnClassifier(|is_fast: &bool| {
    ClassifierDecision {
        lane_class: if *is_fast { LaneClass::Fast } else { LaneClass::Slow },
        est_bytes: if *is_fast { 64 } else { 64 * 1024 },
        deadline_ms: 25,
        ..Default::default()
    }
}))
.on_reject(|_| Response::builder().status(StatusCode::TOO_MANY_REQUESTS).body(Default::default()).unwrap())
.track_response_body();
```

### Zero-`tokio` Custom Reactor (`CqDriver` / `!Send` `LocalCqDriver`)

`CqDriver::with_reactor` (multi-threaded `Send`) and `LocalCqDriver::with_reactor` (single-threaded `!Send`, zero `Box::pin` per wake on `poll_readable`) compile with `--no-default-features` and **0 `tokio`** dependencies. Run the standalone pure-`std` POSIX `poll(2)` example:

```bash
cargo run --manifest-path bindings/rust/Cargo.toml --offline --locked \
  -p sluice --no-default-features --features vendored \
  --example custom_reactor_poll
```

---

## 5. Next Steps

- **More Rust examples**: [`bindings/rust/sluice-tower/examples/axum_mixed_workload.rs`](../../bindings/rust/sluice-tower/examples/axum_mixed_workload.rs), [`bindings/rust/sluice/examples/custom_reactor_poll.rs`](../../bindings/rust/sluice/examples/custom_reactor_poll.rs).
- **Crate READMEs**: [`bindings/rust/sluice/README.md`](../../bindings/rust/sluice/README.md) · [`bindings/rust/sluice-tower/README.md`](../../bindings/rust/sluice-tower/README.md) · [`bindings/rust/sluice-ipc/README.md`](../../bindings/rust/sluice-ipc/README.md).
- **Tuning & ABI**: [Component Selection Decision Tree](component_selection.md) · [Architecture & ABI Stability Guide](../architecture_and_abi_stability.md).
