//! Integration tests for `ByteGateLayer` and `TokenLaneLayer`:
//! Fast/Slow headroom isolation, active deadline load-shedding, and zero-leak drop cancellation.

use core::future::Future;
use core::pin::Pin;
use core::task::{Context, Poll};
use core::time::Duration;
use std::sync::Arc;

use sluice::tokio_cq::TokioCqDriver;
use sluice::{
    ByteGate, DeadlineMode, Engine, EngineOptions, GateOptions, LaneClass, LaneOptions, TokenLane,
};
use sluice_tower::{
    ByteGateError, ByteGateLayer, ClassifierDecision, FnClassifier, TokenLaneError, TokenLaneLayer,
};
use tower_layer::Layer;
use tower_service::Service;

#[derive(Clone, Debug)]
struct MockReq {
    is_fast: bool,
    est_bytes: i64,
    hold_ms: u64,
    deadline_ms: u64,
}

#[derive(Clone)]
struct DelayService;

impl Service<MockReq> for DelayService {
    type Response = &'static str;
    type Error = &'static str;
    type Future = Pin<Box<dyn Future<Output = Result<Self::Response, Self::Error>> + Send>>;

    fn poll_ready(&mut self, _cx: &mut Context<'_>) -> Poll<Result<(), Self::Error>> {
        Poll::Ready(Ok(()))
    }

    fn call(&mut self, req: MockReq) -> Self::Future {
        Box::pin(async move {
            if req.hold_ms > 0 {
                tokio::time::sleep(Duration::from_millis(req.hold_ms)).await;
            }
            Ok(if req.is_fast { "fast-ok" } else { "slow-ok" })
        })
    }
}

#[tokio::test]
async fn test_byte_gate_layer_fast_slow_isolation_and_deadline() {
    let eng = Engine::new(EngineOptions {
        compute_threads: 2,
        ..Default::default()
    })
    .expect("engine");
    let driver = Arc::new(TokioCqDriver::new(64).expect("driver"));

    // Total 1024B with 512B strictly reserved for Fast lane.
    let gate = ByteGate::new(
        &eng,
        GateOptions {
            total_bytes: 1024,
            fast_reserve_bytes: 512,
            deadline_mode: DeadlineMode::Active,
            ..Default::default()
        },
    )
    .expect("gate");

    let layer = ByteGateLayer::new(
        Arc::clone(&driver),
        gate.clone(),
        FnClassifier(|req: &MockReq| ClassifierDecision {
            lane_class: if req.is_fast {
                LaneClass::Fast
            } else {
                LaneClass::Slow
            },
            est_bytes: req.est_bytes,
            deadline_ms: req.deadline_ms,
            ..Default::default()
        }),
    );

    let mut svc = layer.layer(DelayService);

    // Saturate the 512B Slow budget with a long-running Slow request.
    let slow_hold = tokio::spawn(svc.call(MockReq {
        is_fast: false,
        est_bytes: 512,
        hold_ms: 80,
        deadline_ms: 0,
    }));
    tokio::time::sleep(Duration::from_millis(10)).await;

    // A second Slow request with a short active deadline must be shed.
    let shed_res = svc
        .call(MockReq {
            is_fast: false,
            est_bytes: 256,
            hold_ms: 0,
            deadline_ms: 15,
        })
        .await;
    assert!(matches!(
        shed_res,
        Err(ByteGateError::Sluice(e)) if e.is_deadline_exceeded()
    ));

    // Meanwhile, a Fast request MUST complete immediately using fast_reserve_bytes!
    let fast_res = svc
        .call(MockReq {
            is_fast: true,
            est_bytes: 512,
            hold_ms: 0,
            deadline_ms: 50,
        })
        .await;
    assert_eq!(fast_res.expect("fast must succeed"), "fast-ok");

    assert_eq!(slow_hold.await.expect("join").expect("slow"), "slow-ok");
    assert_eq!(gate.stats().expect("stats").used_bytes, 0);

    drop(svc);
    drop(layer);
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
async fn test_token_lane_layer_isolation_and_drop_cancel() {
    let eng = Engine::new(EngineOptions {
        compute_threads: 2,
        ..Default::default()
    })
    .expect("engine");
    let driver = Arc::new(TokioCqDriver::new(64).expect("driver"));

    // Capacity 2 with 1 permit strictly reserved for Fast lane.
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

    let layer = TokenLaneLayer::new(
        Arc::clone(&driver),
        lane.clone(),
        FnClassifier(|req: &MockReq| ClassifierDecision {
            lane_class: if req.is_fast {
                LaneClass::Fast
            } else {
                LaneClass::Slow
            },
            deadline_ms: req.deadline_ms,
            ..Default::default()
        }),
    );

    let mut svc = layer.layer(DelayService);

    let slow_hold = tokio::spawn(svc.call(MockReq {
        is_fast: false,
        est_bytes: 0,
        hold_ms: 80,
        deadline_ms: 0,
    }));
    tokio::time::sleep(Duration::from_millis(10)).await;

    // Fast request succeeds immediately using fast_reserve_k.
    let fast_res = svc
        .call(MockReq {
            is_fast: true,
            est_bytes: 0,
            hold_ms: 0,
            deadline_ms: 50,
        })
        .await;
    assert_eq!(fast_res.expect("fast permit"), "fast-ok");

    // Second slow request hits active deadline.
    let shed_res = svc
        .call(MockReq {
            is_fast: false,
            est_bytes: 0,
            hold_ms: 0,
            deadline_ms: 15,
        })
        .await;
    assert!(matches!(
        shed_res,
        Err(TokenLaneError::Sluice(e)) if e.is_deadline_exceeded()
    ));

    // Drop a queued slow future early and confirm zero permit leak.
    let dropped_fut = svc.call(MockReq {
        is_fast: false,
        est_bytes: 0,
        hold_ms: 0,
        deadline_ms: 500,
    });
    drop(dropped_fut);

    assert_eq!(slow_hold.await.expect("join").expect("slow"), "slow-ok");
    assert_eq!(lane.stats().expect("stats").active_permits, 0);

    drop(svc);
    drop(layer);
    drop(lane);
    Arc::try_unwrap(driver)
        .ok()
        .expect("unique driver")
        .close()
        .await
        .expect("driver close");
    eng.close(2_000).expect("engine close");
}
