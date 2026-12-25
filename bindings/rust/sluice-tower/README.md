# sluice-tower

Tower `Layer` and `Service` middleware backed by Sluice's [`ByteGate`](https://docs.rs/sluice) and [`TokenLane`](https://docs.rs/sluice), enabling classified Fast/Slow lane isolation, bounded byte budgets, priority queueing, active queue deadlines, and `TaskGroup` cancellation for Axum, Tonic, and Hyper services.

## Components

- **`ByteGateLayer` / `ByteGateService`**: Classifies each incoming request via `RequestClassifier`, acquires a `'static` `OwnedLease` asynchronously via `TokioCqDriver`, and holds the byte-budget lease until the inner service future completes or is cancelled.
- **`TokenLaneLayer` / `TokenLaneService`**: Bounds active concurrency with Fast/Slow reserved permit slots (`fast_reserve_k`), priority keys, and active deadlines — a drop-in isolation upgrade over `tower::limit::ConcurrencyLimit`.

## License

MIT
