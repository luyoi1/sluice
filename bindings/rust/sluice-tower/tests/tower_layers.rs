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

#[derive(Clone)]
struct InfallibleDelayService;

impl Service<MockReq> for InfallibleDelayService {
    type Response = &'static str;
    type Error = core::convert::Infallible;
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
async fn test_on_reject_returns_infallible_response() {
    let eng = Engine::new(EngineOptions {
        compute_threads: 2,
        ..Default::default()
    })
    .expect("engine");
    let driver = Arc::new(TokioCqDriver::new(64).expect("driver"));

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

    let gate_layer = ByteGateLayer::new(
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
    )
    .on_reject(|err| {
        if err.is_deadline_exceeded() {
            "shed-429"
        } else {
            "shed-503"
        }
    });

    let mut gate_svc = gate_layer.layer(InfallibleDelayService);

    let slow_hold = tokio::spawn(gate_svc.call(MockReq {
        is_fast: false,
        est_bytes: 512,
        hold_ms: 80,
        deadline_ms: 0,
    }));
    tokio::time::sleep(Duration::from_millis(10)).await;

    // Rejected request resolves as Result<&str, Infallible> with Ok("shed-429").
    let rejected: Result<&'static str, core::convert::Infallible> = gate_svc
        .call(MockReq {
            is_fast: false,
            est_bytes: 256,
            hold_ms: 0,
            deadline_ms: 15,
        })
        .await;
    assert_eq!(rejected.expect("infallible"), "shed-429");
    assert_eq!(
        slow_hold.await.expect("join").expect("infallible"),
        "slow-ok"
    );
    assert_eq!(gate.stats().expect("stats").used_bytes, 0);

    // Symmetric check for TokenLaneLayer::on_reject.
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

    let lane_layer = TokenLaneLayer::new(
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
    )
    .on_reject(|err| {
        if err.is_deadline_exceeded() {
            "lane-429"
        } else {
            "lane-503"
        }
    });

    let mut lane_svc = lane_layer.layer(InfallibleDelayService);
    let lane_hold = tokio::spawn(lane_svc.call(MockReq {
        is_fast: false,
        est_bytes: 0,
        hold_ms: 80,
        deadline_ms: 0,
    }));
    tokio::time::sleep(Duration::from_millis(10)).await;

    let lane_rejected: Result<&'static str, core::convert::Infallible> = lane_svc
        .call(MockReq {
            is_fast: false,
            est_bytes: 0,
            hold_ms: 0,
            deadline_ms: 15,
        })
        .await;
    assert_eq!(lane_rejected.expect("infallible"), "lane-429");
    assert_eq!(
        lane_hold.await.expect("join").expect("infallible"),
        "slow-ok"
    );
    assert_eq!(lane.stats().expect("stats").active_permits, 0);

    drop(lane_svc);
    drop(lane_layer);
    drop(lane);
    drop(gate_svc);
    drop(gate_layer);
    drop(gate);
    Arc::try_unwrap(driver)
        .ok()
        .expect("unique driver")
        .close()
        .await
        .expect("driver close");
    eng.close(2_000).expect("engine close");
}

#[cfg(feature = "http-body")]
mod http_body_tests {
    use super::*;

    use std::collections::VecDeque;

    use http::{Response, StatusCode};
    use http_body::{Body, Frame};
    use sluice_tower::TrackedBody;

    #[derive(Debug)]
    enum StreamStep {
        Data(&'static [u8]),
        DataEnd(&'static [u8]),
        Err(&'static str),
    }

    struct ControllableBody {
        steps: VecDeque<StreamStep>,
        ended: bool,
    }

    impl ControllableBody {
        fn new(steps: impl IntoIterator<Item = StreamStep>) -> Self {
            let steps: VecDeque<_> = steps.into_iter().collect();
            let ended = steps.is_empty();
            Self { steps, ended }
        }
    }

    impl Body for ControllableBody {
        type Data = &'static [u8];
        type Error = &'static str;

        fn poll_frame(
            mut self: Pin<&mut Self>,
            _cx: &mut Context<'_>,
        ) -> Poll<Option<Result<Frame<Self::Data>, Self::Error>>> {
            match self.steps.pop_front() {
                Some(StreamStep::Data(chunk)) => Poll::Ready(Some(Ok(Frame::data(chunk)))),
                Some(StreamStep::DataEnd(chunk)) => {
                    self.ended = true;
                    Poll::Ready(Some(Ok(Frame::data(chunk))))
                }
                Some(StreamStep::Err(msg)) => {
                    self.ended = true;
                    Poll::Ready(Some(Err(msg)))
                }
                None => {
                    self.ended = true;
                    Poll::Ready(None)
                }
            }
        }

        fn is_end_stream(&self) -> bool {
            self.ended
        }
    }

    async fn next_frame<B: Body + Unpin>(body: &mut B) -> Option<Result<Frame<B::Data>, B::Error>> {
        core::future::poll_fn(|cx| Pin::new(&mut *body).poll_frame(cx)).await
    }

    #[derive(Clone)]
    struct StreamReq {
        is_fast: bool,
        est_bytes: i64,
        deadline_ms: u64,
        mode: StreamMode,
    }

    #[derive(Clone, Copy)]
    enum StreamMode {
        MultiFrameTrailingNone,
        MultiFrameEndStreamFlag,
        ErrorOnSecondFrame,
    }

    #[derive(Clone)]
    struct StreamingHttpService;

    impl Service<StreamReq> for StreamingHttpService {
        type Response = Response<ControllableBody>;
        type Error = core::convert::Infallible;
        type Future = Pin<Box<dyn Future<Output = Result<Self::Response, Self::Error>> + Send>>;

        fn poll_ready(&mut self, _cx: &mut Context<'_>) -> Poll<Result<(), Self::Error>> {
            Poll::Ready(Ok(()))
        }

        fn call(&mut self, req: StreamReq) -> Self::Future {
            let body = match req.mode {
                StreamMode::MultiFrameTrailingNone => ControllableBody::new([
                    StreamStep::Data(b"chunk-1"),
                    StreamStep::Data(b"chunk-2"),
                ]),
                StreamMode::MultiFrameEndStreamFlag => ControllableBody::new([
                    StreamStep::Data(b"chunk-1"),
                    StreamStep::DataEnd(b"chunk-final"),
                ]),
                StreamMode::ErrorOnSecondFrame => ControllableBody::new([
                    StreamStep::Data(b"chunk-1"),
                    StreamStep::Err("upstream-reset"),
                ]),
            };
            Box::pin(async move { Ok(Response::new(body)) })
        }
    }

    #[tokio::test]
    async fn test_byte_gate_tracked_body_streaming_lifecycle_and_on_reject() {
        let eng = Engine::new(EngineOptions {
            compute_threads: 2,
            ..Default::default()
        })
        .expect("engine");
        let driver = Arc::new(TokioCqDriver::new(64).expect("driver"));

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
            FnClassifier(|req: &StreamReq| ClassifierDecision {
                lane_class: if req.is_fast {
                    LaneClass::Fast
                } else {
                    LaneClass::Slow
                },
                est_bytes: req.est_bytes,
                deadline_ms: req.deadline_ms,
                ..Default::default()
            }),
        )
        .on_reject(|_| {
            Response::builder()
                .status(StatusCode::TOO_MANY_REQUESTS)
                .body(ControllableBody::new([]))
                .expect("reject response")
        })
        .track_response_body();

        let mut svc = layer.layer(StreamingHttpService);

        // 1. Multi-frame stream with explicit None termination + concurrent rejection.
        let mut resp = svc
            .call(StreamReq {
                is_fast: false,
                est_bytes: 512,
                deadline_ms: 0,
                mode: StreamMode::MultiFrameTrailingNone,
            })
            .await
            .expect("infallible");

        // Headers returned -> lease MUST still be held.
        assert!(resp.body().is_guard_held());
        assert_eq!(gate.stats().expect("stats").used_bytes, 512);

        // First frame consumed -> lease MUST still be held.
        let frame1 = next_frame(resp.body_mut())
            .await
            .expect("frame1")
            .expect("ok");
        assert_eq!(frame1.into_data().ok(), Some(&b"chunk-1"[..]));
        assert!(resp.body().is_guard_held());
        assert_eq!(gate.stats().expect("stats").used_bytes, 512);

        // While the slow streaming body is still open, a second slow request
        // with a short deadline must be rejected via .on_reject() with an untracked body.
        let rej_resp = svc
            .call(StreamReq {
                is_fast: false,
                est_bytes: 256,
                deadline_ms: 15,
                mode: StreamMode::MultiFrameTrailingNone,
            })
            .await
            .expect("infallible");
        assert_eq!(rej_resp.status(), StatusCode::TOO_MANY_REQUESTS);
        assert!(!rej_resp.body().is_guard_held());
        assert_eq!(gate.stats().expect("stats").used_bytes, 512);
        drop(rej_resp);

        // Second frame + trailing None -> lease MUST release immediately.
        let frame2 = next_frame(resp.body_mut())
            .await
            .expect("frame2")
            .expect("ok");
        assert_eq!(frame2.into_data().ok(), Some(&b"chunk-2"[..]));
        assert!(resp.body().is_guard_held());
        assert!(next_frame(resp.body_mut()).await.is_none());
        assert!(!resp.body().is_guard_held());
        assert_eq!(gate.stats().expect("stats").used_bytes, 0);
        drop(resp);

        // 2. Final frame where inner.is_end_stream() flips true -> immediate release.
        let mut resp = svc
            .call(StreamReq {
                is_fast: true,
                est_bytes: 256,
                deadline_ms: 0,
                mode: StreamMode::MultiFrameEndStreamFlag,
            })
            .await
            .expect("infallible");
        assert_eq!(gate.stats().expect("stats").used_bytes, 256);
        let _ = next_frame(resp.body_mut())
            .await
            .expect("frame1")
            .expect("ok");
        assert_eq!(gate.stats().expect("stats").used_bytes, 256);
        let last = next_frame(resp.body_mut())
            .await
            .expect("last")
            .expect("ok");
        assert_eq!(last.into_data().ok(), Some(&b"chunk-final"[..]));
        assert!(resp.body().is_end_stream());
        assert!(!resp.body().is_guard_held());
        assert_eq!(gate.stats().expect("stats").used_bytes, 0);
        drop(resp);

        // 3. Stream error Some(Err(_)) -> immediate release.
        let mut resp = svc
            .call(StreamReq {
                is_fast: true,
                est_bytes: 256,
                deadline_ms: 0,
                mode: StreamMode::ErrorOnSecondFrame,
            })
            .await
            .expect("infallible");
        let _ = next_frame(resp.body_mut())
            .await
            .expect("frame1")
            .expect("ok");
        assert_eq!(gate.stats().expect("stats").used_bytes, 256);
        let err = next_frame(resp.body_mut())
            .await
            .expect("err frame")
            .expect_err("must err");
        assert_eq!(err, "upstream-reset");
        assert!(!resp.body().is_guard_held());
        assert_eq!(gate.stats().expect("stats").used_bytes, 0);
        drop(resp);

        // 4. Mid-stream client cancel (drop(resp)) -> immediate release.
        let mut resp = svc
            .call(StreamReq {
                is_fast: false,
                est_bytes: 512,
                deadline_ms: 0,
                mode: StreamMode::MultiFrameTrailingNone,
            })
            .await
            .expect("infallible");
        let _ = next_frame(resp.body_mut())
            .await
            .expect("frame1")
            .expect("ok");
        assert_eq!(gate.stats().expect("stats").used_bytes, 512);
        drop(resp);
        assert_eq!(gate.stats().expect("stats").used_bytes, 0);

        // 5. TrackedBody::into_inner drops guard immediately.
        let resp = svc
            .call(StreamReq {
                is_fast: true,
                est_bytes: 128,
                deadline_ms: 0,
                mode: StreamMode::MultiFrameTrailingNone,
            })
            .await
            .expect("infallible");
        assert_eq!(gate.stats().expect("stats").used_bytes, 128);
        let inner_body = resp.into_body().into_inner();
        assert_eq!(gate.stats().expect("stats").used_bytes, 0);
        drop(inner_body);

        // Sanity check untracked helper directly.
        let untracked: TrackedBody<ControllableBody, ()> =
            TrackedBody::untracked(ControllableBody::new([]));
        assert!(!untracked.is_guard_held());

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
    async fn test_token_lane_tracked_body_streaming_lifecycle_and_on_reject() {
        let eng = Engine::new(EngineOptions {
            compute_threads: 2,
            ..Default::default()
        })
        .expect("engine");
        let driver = Arc::new(TokioCqDriver::new(64).expect("driver"));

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
            FnClassifier(|req: &StreamReq| ClassifierDecision {
                lane_class: if req.is_fast {
                    LaneClass::Fast
                } else {
                    LaneClass::Slow
                },
                deadline_ms: req.deadline_ms,
                ..Default::default()
            }),
        )
        .track_response_body()
        .on_reject(|_| {
            Response::builder()
                .status(StatusCode::TOO_MANY_REQUESTS)
                .body(ControllableBody::new([]))
                .expect("reject response")
        });

        let mut svc = layer.layer(StreamingHttpService);

        // 1. Open slow stream holds 1 permit until trailing None.
        let mut resp = svc
            .call(StreamReq {
                is_fast: false,
                est_bytes: 0,
                deadline_ms: 0,
                mode: StreamMode::MultiFrameTrailingNone,
            })
            .await
            .expect("infallible");
        assert!(resp.body().is_guard_held());
        assert_eq!(lane.stats().expect("stats").active_permits, 1);

        let _ = next_frame(resp.body_mut())
            .await
            .expect("frame1")
            .expect("ok");
        assert_eq!(lane.stats().expect("stats").active_permits, 1);

        // Second slow request is shed via .on_reject with untracked body.
        let rej = svc
            .call(StreamReq {
                is_fast: false,
                est_bytes: 0,
                deadline_ms: 15,
                mode: StreamMode::MultiFrameTrailingNone,
            })
            .await
            .expect("infallible");
        assert_eq!(rej.status(), StatusCode::TOO_MANY_REQUESTS);
        assert!(!rej.body().is_guard_held());
        assert_eq!(lane.stats().expect("stats").active_permits, 1);
        drop(rej);

        let _ = next_frame(resp.body_mut())
            .await
            .expect("frame2")
            .expect("ok");
        assert!(next_frame(resp.body_mut()).await.is_none());
        assert!(!resp.body().is_guard_held());
        assert_eq!(lane.stats().expect("stats").active_permits, 0);
        drop(resp);

        // 2. Stream error releases permit immediately.
        let mut resp = svc
            .call(StreamReq {
                is_fast: true,
                est_bytes: 0,
                deadline_ms: 0,
                mode: StreamMode::ErrorOnSecondFrame,
            })
            .await
            .expect("infallible");
        let _ = next_frame(resp.body_mut())
            .await
            .expect("frame1")
            .expect("ok");
        assert_eq!(lane.stats().expect("stats").active_permits, 1);
        assert!(next_frame(resp.body_mut())
            .await
            .expect("err")
            .is_err());
        assert!(!resp.body().is_guard_held());
        assert_eq!(lane.stats().expect("stats").active_permits, 0);
        drop(resp);

        // 3. Mid-stream drop releases permit immediately.
        let mut resp = svc
            .call(StreamReq {
                is_fast: false,
                est_bytes: 0,
                deadline_ms: 0,
                mode: StreamMode::MultiFrameTrailingNone,
            })
            .await
            .expect("infallible");
        let _ = next_frame(resp.body_mut())
            .await
            .expect("frame1")
            .expect("ok");
        assert_eq!(lane.stats().expect("stats").active_permits, 1);
        drop(resp);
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
}
