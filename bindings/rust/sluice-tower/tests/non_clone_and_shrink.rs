//! Integration tests for v1.7.0 `W2-RUST-PARITY`:
//! - Non-`Clone` inner `Service` support across all 8 `Service` impls in `sluice-tower`
//!   (`ByteGateService`, `TokenLaneService`, `ByteGateBodyService`, `TokenLaneBodyService`
//!   x `{PropagateError, MapReject}`).
//! - Synchronous `try_acquire` fast path, synchronous immediate rejection (without calling
//!   `inner.call`), and cold `S::Future` semantics (never polled before admission).
//! - `TrackedBody::shrink()` and `TrackedBody::shrink_pinned()` immediate byte credit release.

use core::future::Future;
use core::pin::Pin;
use core::task::{Context, Poll};
use core::time::Duration;
use std::sync::atomic::{AtomicUsize, Ordering};
use std::sync::Arc;

use sluice::{
    ByteGate, CqDriver, DeadlineMode, Engine, EngineOptions, GateOptions, LaneClass, LaneOptions,
    TokenLane,
};
use sluice_tower::{
    ByteGateError, ByteGateLayer, ClassifierDecision, FnClassifier, TokenLaneError, TokenLaneLayer,
};
use tower_layer::Layer;
use tower_service::Service;

/// Intentionally does NOT implement `Clone`.
struct NonCloneMarker;

/// Non-`Clone` Tower `Service` tracking `call()` invocations and `Future::poll()`
/// invocations separately so tests can verify cold-future and sync-reject invariants.
struct NonCloneService {
    _marker: NonCloneMarker,
    call_count: Arc<AtomicUsize>,
    poll_count: Arc<AtomicUsize>,
}

impl NonCloneService {
    fn new(call_count: Arc<AtomicUsize>, poll_count: Arc<AtomicUsize>) -> Self {
        Self {
            _marker: NonCloneMarker,
            call_count,
            poll_count,
        }
    }
}

#[derive(Clone, Copy)]
struct TestReq {
    is_fast: bool,
    est_bytes: i64,
    hold_ms: u64,
    deadline_ms: u64,
}

impl Service<TestReq> for NonCloneService {
    type Response = &'static str;
    type Error = core::convert::Infallible;
    type Future = Pin<Box<dyn Future<Output = Result<Self::Response, Self::Error>> + Send>>;

    fn poll_ready(&mut self, _cx: &mut Context<'_>) -> Poll<Result<(), Self::Error>> {
        Poll::Ready(Ok(()))
    }

    fn call(&mut self, req: TestReq) -> Self::Future {
        self.call_count.fetch_add(1, Ordering::Relaxed);
        let poll_count = Arc::clone(&self.poll_count);
        Box::pin(async move {
            poll_count.fetch_add(1, Ordering::Relaxed);
            if req.hold_ms > 0 {
                tokio::time::sleep(Duration::from_millis(req.hold_ms)).await;
            }
            Ok(if req.is_fast { "fast-ok" } else { "slow-ok" })
        })
    }
}

#[tokio::test]
async fn test_non_clone_byte_gate_service_cold_future_and_sync_reject() {
    let eng = Engine::new(EngineOptions {
        compute_threads: 2,
        ..Default::default()
    })
    .expect("engine");
    let driver = Arc::new(CqDriver::new(64).expect("driver"));
    let gate = ByteGate::new(
        &eng,
        GateOptions {
            total_bytes: 512,
            fast_reserve_bytes: 256,
            deadline_mode: DeadlineMode::Active,
            ..Default::default()
        },
    )
    .expect("gate");

    let calls = Arc::new(AtomicUsize::new(0));
    let polls = Arc::new(AtomicUsize::new(0));
    let layer = ByteGateLayer::new(
        Arc::clone(&driver),
        gate.clone(),
        FnClassifier(|r: &TestReq| ClassifierDecision {
            lane_class: if r.is_fast {
                LaneClass::Fast
            } else {
                LaneClass::Slow
            },
            est_bytes: r.est_bytes,
            deadline_ms: r.deadline_ms,
            ..Default::default()
        }),
    );
    let mut svc = layer.layer(NonCloneService::new(Arc::clone(&calls), Arc::clone(&polls)));

    // 1. Synchronous immediate rejection (est_bytes > total_bytes -> OverBudget):
    //    inner.call() MUST NOT be invoked.
    let over = svc
        .call(TestReq {
            is_fast: true,
            est_bytes: 1024,
            hold_ms: 0,
            deadline_ms: 50,
        })
        .await;
    assert!(matches!(
        over,
        Err(ByteGateError::Sluice(e)) if e.is_over_budget()
    ));
    assert_eq!(calls.load(Ordering::Relaxed), 0);
    assert_eq!(polls.load(Ordering::Relaxed), 0);

    // 2. Fast path try_acquire succeeds immediately; occupy the 256B slow budget.
    let slow_hold = tokio::spawn(svc.call(TestReq {
        is_fast: false,
        est_bytes: 256,
        hold_ms: 80,
        deadline_ms: 0,
    }));
    tokio::time::sleep(Duration::from_millis(10)).await;
    assert_eq!(calls.load(Ordering::Relaxed), 1);
    assert_eq!(polls.load(Ordering::Relaxed), 1);

    // 3. Queued slow request rejected on active deadline: cold inner future
    //    is constructed in call() but NEVER polled!
    let shed = svc
        .call(TestReq {
            is_fast: false,
            est_bytes: 128,
            hold_ms: 0,
            deadline_ms: 15,
        })
        .await;
    assert!(matches!(
        shed,
        Err(ByteGateError::Sluice(e)) if e.is_deadline_exceeded()
    ));
    assert_eq!(calls.load(Ordering::Relaxed), 2);
    assert_eq!(polls.load(Ordering::Relaxed), 1);

    // 4. Fast request uses fast_reserve_bytes and succeeds immediately.
    let fast = svc
        .call(TestReq {
            is_fast: true,
            est_bytes: 256,
            hold_ms: 0,
            deadline_ms: 50,
        })
        .await;
    assert_eq!(fast.expect("fast ok"), "fast-ok");
    assert_eq!(polls.load(Ordering::Relaxed), 2);

    assert_eq!(slow_hold.await.expect("join").expect("slow ok"), "slow-ok");
    assert_eq!(gate.stats().expect("stats").used_bytes, 0);

    // 5. Non-Clone MapReject variant also compiles and maps sync rejection.
    let reject_layer = layer.on_reject(|err| {
        if err.is_over_budget() {
            "over-budget-413"
        } else {
            "shed-429"
        }
    });
    let calls2 = Arc::new(AtomicUsize::new(0));
    let polls2 = Arc::new(AtomicUsize::new(0));
    let mut reject_svc = reject_layer.layer(NonCloneService::new(
        Arc::clone(&calls2),
        Arc::clone(&polls2),
    ));
    let mapped = reject_svc
        .call(TestReq {
            is_fast: true,
            est_bytes: 2048,
            hold_ms: 0,
            deadline_ms: 0,
        })
        .await
        .expect("infallible");
    assert_eq!(mapped, "over-budget-413");
    assert_eq!(calls2.load(Ordering::Relaxed), 0);
    assert_eq!(polls2.load(Ordering::Relaxed), 0);

    drop(reject_svc);
    drop(reject_layer);
    drop(svc);
    drop(gate);
    Arc::try_unwrap(driver)
        .ok()
        .expect("unique driver")
        .close()
        .await
        .expect("driver close");
    eng.close(2_000).expect("engine close");
}

#[tokio::test]
async fn test_non_clone_token_lane_service_cold_future_and_map_reject() {
    let eng = Engine::new(EngineOptions {
        compute_threads: 2,
        ..Default::default()
    })
    .expect("engine");
    let driver = Arc::new(CqDriver::new(64).expect("driver"));
    let lane = TokenLane::with_options(
        &eng,
        LaneOptions {
            capacity_k: 2,
            fast_reserve_k: 1,
            deadline_mode: DeadlineMode::Active,
            ..Default::default()
        },
    )
    .expect("lane");

    let calls = Arc::new(AtomicUsize::new(0));
    let polls = Arc::new(AtomicUsize::new(0));
    let layer = TokenLaneLayer::new(
        Arc::clone(&driver),
        lane.clone(),
        FnClassifier(|r: &TestReq| ClassifierDecision {
            lane_class: if r.is_fast {
                LaneClass::Fast
            } else {
                LaneClass::Slow
            },
            deadline_ms: r.deadline_ms,
            ..Default::default()
        }),
    );
    let mut svc = layer.layer(NonCloneService::new(Arc::clone(&calls), Arc::clone(&polls)));

    let slow_hold = tokio::spawn(svc.call(TestReq {
        is_fast: false,
        est_bytes: 0,
        hold_ms: 80,
        deadline_ms: 0,
    }));
    tokio::time::sleep(Duration::from_millis(10)).await;
    assert_eq!(polls.load(Ordering::Relaxed), 1);

    // Queued slow request times out -> cold inner future is never polled.
    let shed = svc
        .call(TestReq {
            is_fast: false,
            est_bytes: 0,
            hold_ms: 0,
            deadline_ms: 15,
        })
        .await;
    assert!(matches!(
        shed,
        Err(TokenLaneError::Sluice(e)) if e.is_deadline_exceeded()
    ));
    assert_eq!(calls.load(Ordering::Relaxed), 2);
    assert_eq!(polls.load(Ordering::Relaxed), 1);

    // MapReject on NonCloneService while slow lane is still held.
    let calls2 = Arc::new(AtomicUsize::new(0));
    let polls2 = Arc::new(AtomicUsize::new(0));
    let reject_layer = layer.on_reject(|_| "lane-shed-429");
    let mut reject_svc = reject_layer.layer(NonCloneService::new(
        Arc::clone(&calls2),
        Arc::clone(&polls2),
    ));
    let mapped = reject_svc
        .call(TestReq {
            is_fast: false,
            est_bytes: 0,
            hold_ms: 0,
            deadline_ms: 15,
        })
        .await
        .expect("infallible");
    assert_eq!(mapped, "lane-shed-429");
    assert_eq!(polls2.load(Ordering::Relaxed), 0);

    assert_eq!(slow_hold.await.expect("join").expect("slow ok"), "slow-ok");
    assert_eq!(lane.stats().expect("stats").active_permits, 0);

    drop(reject_svc);
    drop(reject_layer);
    drop(svc);
    drop(lane);
    Arc::try_unwrap(driver)
        .ok()
        .expect("unique driver")
        .close()
        .await
        .expect("driver close");
    eng.close(2_000).expect("engine close");
}

#[cfg(feature = "http-body")]
mod http_body_non_clone_and_shrink_tests {
    use super::*;

    use http::{Response, StatusCode};
    use http_body::{Body, Frame};

    struct SimpleBody {
        chunks: u8,
    }

    impl Body for SimpleBody {
        type Data = &'static [u8];
        type Error = &'static str;

        fn poll_frame(
            mut self: Pin<&mut Self>,
            _cx: &mut Context<'_>,
        ) -> Poll<Option<Result<Frame<Self::Data>, Self::Error>>> {
            if self.chunks > 0 {
                self.chunks -= 1;
                Poll::Ready(Some(Ok(Frame::data(b"ok"))))
            } else {
                Poll::Ready(None)
            }
        }
    }

    struct NonCloneHttpService {
        _marker: NonCloneMarker,
        poll_count: Arc<AtomicUsize>,
    }

    impl Service<TestReq> for NonCloneHttpService {
        type Response = Response<SimpleBody>;
        type Error = core::convert::Infallible;
        type Future = Pin<Box<dyn Future<Output = Result<Self::Response, Self::Error>> + Send>>;

        fn poll_ready(&mut self, _cx: &mut Context<'_>) -> Poll<Result<(), Self::Error>> {
            Poll::Ready(Ok(()))
        }

        fn call(&mut self, _req: TestReq) -> Self::Future {
            let poll_count = Arc::clone(&self.poll_count);
            Box::pin(async move {
                poll_count.fetch_add(1, Ordering::Relaxed);
                Ok(Response::new(SimpleBody { chunks: 1 }))
            })
        }
    }

    #[tokio::test]
    async fn test_non_clone_body_services_and_tracked_body_shrink() {
        let eng = Engine::new(EngineOptions {
            compute_threads: 2,
            ..Default::default()
        })
        .expect("engine");
        let driver = Arc::new(CqDriver::new(64).expect("driver"));
        let gate = ByteGate::new(
            &eng,
            GateOptions {
                total_bytes: 512,
                fast_reserve_bytes: 0,
                deadline_mode: DeadlineMode::Active,
                ..Default::default()
            },
        )
        .expect("gate");

        let polls = Arc::new(AtomicUsize::new(0));
        let gate_body_layer = ByteGateLayer::new(
            Arc::clone(&driver),
            gate.clone(),
            FnClassifier(|r: &TestReq| ClassifierDecision {
                lane_class: if r.is_fast {
                    LaneClass::Fast
                } else {
                    LaneClass::Slow
                },
                est_bytes: r.est_bytes,
                deadline_ms: r.deadline_ms,
                ..Default::default()
            }),
        )
        .on_reject(|_| {
            Response::builder()
                .status(StatusCode::TOO_MANY_REQUESTS)
                .body(SimpleBody { chunks: 0 })
                .expect("reject")
        })
        .track_response_body();

        let mut svc = gate_body_layer.layer(NonCloneHttpService {
            _marker: NonCloneMarker,
            poll_count: Arc::clone(&polls),
        });

        // 1. Reserve full 512B budget.
        let mut resp1 = svc
            .call(TestReq {
                is_fast: true,
                est_bytes: 512,
                hold_ms: 0,
                deadline_ms: 50,
            })
            .await
            .expect("infallible");
        assert_eq!(resp1.status(), StatusCode::OK);
        assert!(resp1.body().is_guard_held());
        assert_eq!(gate.stats().expect("stats").used_bytes, 512);

        // 2. Shrink reservation from 512B -> 128B via TrackedBody::shrink():
        //    384B is immediately returned to ByteGate.
        resp1.body_mut().shrink(128).expect("shrink to 128");
        assert_eq!(gate.stats().expect("stats").used_bytes, 128);

        // Growing via shrink must be rejected by Sluice.
        assert!(resp1.body_mut().shrink(256).is_err());

        // 3. Second request needing 384B can now be admitted immediately while resp1 is open!
        let mut resp2 = svc
            .call(TestReq {
                is_fast: true,
                est_bytes: 384,
                hold_ms: 0,
                deadline_ms: 20,
            })
            .await
            .expect("infallible");
        assert_eq!(resp2.status(), StatusCode::OK);
        assert_eq!(gate.stats().expect("stats").used_bytes, 512);

        // 4. Shrink via shrink_pinned() from 384B -> 64B.
        Pin::new(resp2.body_mut())
            .shrink_pinned(64)
            .expect("shrink_pinned to 64");
        assert_eq!(gate.stats().expect("stats").used_bytes, 192);

        // 5. Rejected untracked body: shrink() is a safe Ok(()) no-op.
        let mut rej = svc
            .call(TestReq {
                is_fast: true,
                est_bytes: 1024,
                hold_ms: 0,
                deadline_ms: 10,
            })
            .await
            .expect("infallible");
        assert_eq!(rej.status(), StatusCode::TOO_MANY_REQUESTS);
        assert!(!rej.body().is_guard_held());
        rej.body_mut().shrink(0).expect("untracked shrink noop");

        drop(rej);
        drop(resp2);
        drop(resp1);
        assert_eq!(gate.stats().expect("stats").used_bytes, 0);

        // 6. Verify PropagateError ByteGateBodyService & both TokenLaneBodyService
        //    variants also accept NonCloneHttpService.
        let gate_prop_layer = ByteGateLayer::uniform_fast(Arc::clone(&driver), gate.clone(), 64)
            .track_response_body();
        let mut gate_prop_svc = gate_prop_layer.layer(NonCloneHttpService {
            _marker: NonCloneMarker,
            poll_count: Arc::clone(&polls),
        });
        let r = gate_prop_svc
            .call(TestReq {
                is_fast: true,
                est_bytes: 64,
                hold_ms: 0,
                deadline_ms: 0,
            })
            .await
            .expect("gate prop ok");
        assert!(r.body().is_guard_held());
        drop(r);

        let lane = TokenLane::with_options(
            &eng,
            LaneOptions {
                capacity_k: 2,
                fast_reserve_k: 1,
                deadline_mode: DeadlineMode::Active,
                ..Default::default()
            },
        )
        .expect("lane");

        let lane_prop_layer =
            TokenLaneLayer::uniform(Arc::clone(&driver), lane.clone(), LaneClass::Fast)
                .track_response_body();
        let mut lane_prop_svc = lane_prop_layer.layer(NonCloneHttpService {
            _marker: NonCloneMarker,
            poll_count: Arc::clone(&polls),
        });
        let r1 = lane_prop_svc
            .call(TestReq {
                is_fast: true,
                est_bytes: 0,
                hold_ms: 0,
                deadline_ms: 0,
            })
            .await
            .expect("lane prop ok");
        assert!(r1.body().is_guard_held());
        drop(r1);

        let lane_rej_layer =
            TokenLaneLayer::uniform(Arc::clone(&driver), lane.clone(), LaneClass::Fast)
                .track_response_body()
                .on_reject(|_| {
                    Response::builder()
                        .status(StatusCode::TOO_MANY_REQUESTS)
                        .body(SimpleBody { chunks: 0 })
                        .expect("reject")
                });
        let mut lane_rej_svc = lane_rej_layer.layer(NonCloneHttpService {
            _marker: NonCloneMarker,
            poll_count: Arc::clone(&polls),
        });
        let r2 = lane_rej_svc
            .call(TestReq {
                is_fast: true,
                est_bytes: 0,
                hold_ms: 0,
                deadline_ms: 0,
            })
            .await
            .expect("lane rej ok");
        assert!(r2.body().is_guard_held());
        drop(r2);

        assert_eq!(gate.stats().expect("stats").used_bytes, 0);
        assert_eq!(lane.stats().expect("stats").active_permits, 0);

        drop(lane_rej_svc);
        drop(lane_rej_layer);
        drop(lane_prop_svc);
        drop(lane_prop_layer);
        drop(lane);
        drop(gate_prop_svc);
        drop(gate_prop_layer);
        drop(svc);
        drop(gate_body_layer);
        drop(gate);
        Arc::try_unwrap(driver)
            .ok()
            .expect("unique driver")
            .close()
            .await
            .expect("driver close");
        eng.close(2_000).expect("engine close");
    }
}
