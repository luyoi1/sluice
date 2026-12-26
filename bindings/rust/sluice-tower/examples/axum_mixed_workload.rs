//! Axum mixed Fast/Slow workload example using `sluice-tower` (`ByteGateLayer`
//! and `TokenLaneLayer`) to protect short `/fast` P99 latency under heavy
//! `/slow` saturation.

use core::time::Duration;
use std::sync::Arc;

use axum::body::Body;
use axum::http::{Request, StatusCode};
use axum::routing::get;
use axum::Router;
use sluice::tokio_cq::TokioCqDriver;
use sluice::{
    ByteGate, DeadlineMode, Engine, EngineOptions, GateOptions, LaneClass, LaneOptions, TokenLane,
};
use sluice_tower::{ByteGateLayer, ClassifierDecision, FnClassifier, TokenLaneLayer};
use tower_service::Service;

fn classify_http(req: &Request<Body>) -> ClassifierDecision {
    if req.uri().path().starts_with("/fast") {
        ClassifierDecision {
            lane_class: LaneClass::Fast,
            est_bytes: 4 * 1024,
            priority_key: 1,
            deadline_ms: 100,
            ordinal: 0,
            trace_id: 1,
        }
    } else {
        ClassifierDecision {
            lane_class: LaneClass::Slow,
            est_bytes: 64 * 1024,
            priority_key: 100,
            deadline_ms: 50,
            ordinal: 0,
            trace_id: 2,
        }
    }
}

#[tokio::main]
async fn main() {
    let eng = Engine::new(EngineOptions {
        compute_threads: 2,
        ..Default::default()
    })
    .expect("engine");
    let driver = Arc::new(TokioCqDriver::new(256).expect("driver"));

    let gate = ByteGate::new(
        &eng,
        GateOptions {
            total_bytes: 256 * 1024,
            fast_reserve_bytes: 64 * 1024,
            deadline_mode: DeadlineMode::Active,
            ..Default::default()
        },
    )
    .expect("gate");

    let lane = TokenLane::with_options(
        &eng,
        LaneOptions {
            capacity_k: 8,
            fast_reserve_k: 4,
            deadline_mode: DeadlineMode::Active,
            ..Default::default()
        },
    )
    .expect("lane");

    let app = Router::new()
        .route("/fast", get(|| async { (StatusCode::OK, "fast") }))
        .route(
            "/slow",
            get(|| async {
                tokio::time::sleep(Duration::from_millis(40)).await;
                (StatusCode::OK, "slow")
            }),
        );

    let reject_response = |err: sluice::SluiceError| {
        let status = if err.is_deadline_exceeded() {
            StatusCode::TOO_MANY_REQUESTS
        } else {
            StatusCode::SERVICE_UNAVAILABLE
        };
        axum::http::Response::builder()
            .status(status)
            .body(Body::from(err.to_string()))
            .expect("reject response")
    };

    let gate_layer = ByteGateLayer::new(Arc::clone(&driver), gate, FnClassifier(classify_http))
        .on_reject(reject_response);
    let lane_layer = TokenLaneLayer::new(Arc::clone(&driver), lane, FnClassifier(classify_http))
        .on_reject(reject_response);

    #[cfg(feature = "http-body")]
    let mut svc = app
        .layer(gate_layer.track_response_body())
        .layer(lane_layer.track_response_body());
    #[cfg(not(feature = "http-body"))]
    let mut svc = app.layer(gate_layer).layer(lane_layer);

    let req = Request::builder()
        .uri("/fast")
        .body(Body::empty())
        .expect("request");
    let resp = svc.call(req).await.expect("infallible response");
    assert_eq!(resp.status(), StatusCode::OK);
    println!("Axum mixed workload smoke check passed: {}", resp.status());

    drop(resp);
    drop(svc);
    Arc::try_unwrap(driver)
        .ok()
        .expect("unique driver")
        .close()
        .await
        .expect("driver close");
    eng.close(2_000).expect("engine close");
}
