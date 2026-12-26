# sluice-tower

Tower `Layer` and `Service` middleware backed by Sluice's [`ByteGate`](https://docs.rs/sluice) and [`TokenLane`](https://docs.rs/sluice), enabling classified Fast/Slow lane isolation, bounded byte budgets, priority queueing, active queue deadlines, and `TaskGroup` cancellation for Axum, Tonic, and Hyper services.

## Components

- **`ByteGateLayer` / `ByteGateService`**: Classifies each incoming request via `RequestClassifier`, acquires a `'static` `OwnedLease` asynchronously via `TokioCqDriver`, and holds the byte-budget lease until the inner service future completes or is cancelled.
- **`TokenLaneLayer` / `TokenLaneService`**: Bounds active concurrency with Fast/Slow reserved permit slots (`fast_reserve_k`), priority keys, and active deadlines — a drop-in isolation upgrade over `tower::limit::ConcurrencyLimit`.
- **`.on_reject(F)` (default feature)**: Maps `sluice::SluiceError` admission rejections directly into a custom service response (e.g. HTTP `429 Too Many Requests` / `503 Service Unavailable` or gRPC `RESOURCE_EXHAUSTED`) while keeping `Service::Error = S::Error` (`Infallible` for `axum::Router::layer`).
- **`TrackedBody<B, G>` & `ByteGateBodyLayer` / `TokenLaneBodyLayer` (opt-in `--features http-body`)**: Transfers the `OwnedLease` (`LeaseTrackedBody<B>`) or `OwnedPermit` (`PermitTrackedBody<B>`) into `http::Response<TrackedBody<B, G>>` via `.track_response_body()`, holding the budget/permit until the streaming response body finishes, errors, or is dropped on client disconnect.

## Usage (Source / Path / Git)

`sluice-tower` is currently consumed directly from this repository (local `path` or `git` dependency):

```toml
[dependencies]
sluice = { git = "https://github.com/luyoi1/sluice", features = ["tokio", "vendored"] }
sluice-tower = { git = "https://github.com/luyoi1/sluice", features = ["http-body"] }
```

### Example: Axum `Infallible` Rejection Mapping + Streaming Body Tracking

```rust,no_run
use std::sync::Arc;
use axum::{body::Body, http::{Response, StatusCode}, routing::get, Router};
use sluice::{ByteGate, Engine, EngineOptions, GateOptions};
use sluice::tokio_cq::TokioCqDriver;
use sluice_tower::ByteGateLayer;

# fn example(driver: Arc<TokioCqDriver>, gate: ByteGate) {
let gate_layer = ByteGateLayer::uniform_fast(driver, gate, 4 * 1024)
    .on_reject(|err| {
        let status = if err.is_deadline_exceeded() {
            StatusCode::TOO_MANY_REQUESTS
        } else {
            StatusCode::SERVICE_UNAVAILABLE
        };
        Response::builder()
            .status(status)
            .body(Body::from(err.to_string()))
            .unwrap()
    })
    .track_response_body();

let _app: Router = Router::new()
    .route("/stream", get(|| async { "ok" }))
    .layer(gate_layer);
# }
```

## License

MIT
