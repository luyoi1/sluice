//! Tests for `'static` `OwnedLease`, `OwnedPermit`, `OpAttrs` builder
//! (`priority`, `cancel_group`, `deadline`, `trace_id`), and `tokio::spawn`
//! cross-task ownership transfer.

#[cfg(feature = "tokio")]
use core::time::Duration;

use sluice::{ByteGate, Engine, EngineOptions, GateOptions, LaneClass, LaneOptions, TokenLane};
#[cfg(feature = "tokio")]
use sluice::{DeadlineMode, OpAttrs, SluiceError, TaskGroup};

#[test]
fn test_owned_lease_and_permit_sync_and_cross_thread() {
    let eng = Engine::new(EngineOptions {
        compute_threads: 1,
        ..Default::default()
    })
    .expect("engine");

    let gate = ByteGate::new(&eng, GateOptions::new(1024)).expect("gate");
    let mut lease = gate
        .try_acquire_owned(512, LaneClass::Fast, 1)
        .expect("try_acquire_owned")
        .expect("granted");
    lease.shrink(256).expect("shrink");

    // Move 'static OwnedLease across an OS thread boundary while dropping local gate handle.
    let gate_stats = gate.clone();
    drop(gate);
    let t = std::thread::spawn(move || {
        assert_ne!(lease.token(), 0);
        drop(lease);
    });
    t.join().expect("thread join");
    assert_eq!(gate_stats.stats().expect("stats").used_bytes, 0);
    drop(gate_stats);

    let lane = TokenLane::with_options(&eng, LaneOptions::new(2)).expect("lane");
    let permit = lane
        .try_acquire_permit_owned(LaneClass::Fast, 1)
        .expect("try_acquire_permit_owned")
        .expect("granted");
    let lane_stats = lane.clone();
    drop(lane);
    let t2 = std::thread::spawn(move || {
        assert!(permit.permit_id() < 2);
        drop(permit);
    });
    t2.join().expect("thread join");
    assert_eq!(lane_stats.stats().expect("stats").active_permits, 0);
    drop(lane_stats);

    eng.close(2_000).expect("close engine");
}

#[cfg(feature = "tokio")]
#[tokio::test]
async fn test_tokio_spawn_owned_lease_permit_and_op_attrs() {
    let eng = Engine::new(EngineOptions {
        compute_threads: 2,
        ..Default::default()
    })
    .expect("engine");
    let driver = sluice::tokio_cq::TokioCqDriver::new(64).expect("driver");

    let gate = ByteGate::new(
        &eng,
        GateOptions {
            total_bytes: 1024,
            deadline_mode: DeadlineMode::Active,
            ..Default::default()
        },
    )
    .expect("gate");

    // Hold full budget so subsequent acquires queue.
    let hold = gate
        .try_acquire_owned(1024, LaneClass::Fast, 0)
        .expect("hold")
        .expect("granted");

    // 1. Deadline expiry via OpAttrs::deadline
    let expired_fut = driver.acquire_lease_owned_with(
        &gate,
        512,
        LaneClass::Fast,
        1,
        OpAttrs::new()
            .priority(10)
            .deadline(Duration::from_millis(25))
            .trace_id(0xDEAD_BEEF),
    );
    let res = tokio::spawn(expired_fut).await.expect("join");
    assert!(
        res.as_ref().is_err_and(|e| e.is_deadline_exceeded()),
        "expected deadline exceeded, got {:?}",
        res.err()
    );

    // 2. Cancel group cancellation via OpAttrs::cancel_group
    let group = TaskGroup::new(&eng, LaneClass::Fast, 0).expect("group");
    let cancel_fut = driver.acquire_lease_owned_with(
        &gate,
        512,
        LaneClass::Fast,
        5,
        OpAttrs::new().priority(5).cancel_group(&group),
    );
    let cancel_task = tokio::spawn(cancel_fut);
    tokio::time::sleep(Duration::from_millis(15)).await;
    group
        .request_cancel(0, SluiceError::new(sluice_sys::SLC_ERR_CANCELLED))
        .expect("request_cancel");
    let cancel_res = cancel_task.await.expect("join cancel");
    assert!(
        cancel_res.as_ref().is_err_and(|e| e.is_cancelled()),
        "expected cancelled, got {:?}",
        cancel_res.err()
    );

    // 3. Cross-task OwnedLease handoff on release
    let waiter_fut = driver.acquire_lease_owned(&gate, 512, LaneClass::Fast, 2);
    let waiter_task = tokio::spawn(waiter_fut);
    tokio::time::sleep(Duration::from_millis(10)).await;
    drop(hold);
    let lease = waiter_task
        .await
        .expect("join waiter")
        .expect("lease granted");
    assert_ne!(lease.token(), 0);
    drop(lease);

    // 4. Cross-task OwnedPermit handoff
    let lane = TokenLane::with_options(&eng, LaneOptions::new(1)).expect("lane");
    let hold_p = lane
        .try_acquire_permit_owned(LaneClass::Fast, 0)
        .expect("hold_p")
        .expect("granted");
    let p_fut = driver.acquire_permit_owned_with(
        &lane,
        LaneClass::Fast,
        1,
        OpAttrs::new().priority(1).trace_id(42),
    );
    let p_task = tokio::spawn(p_fut);
    tokio::time::sleep(Duration::from_millis(10)).await;
    drop(hold_p);
    let permit = p_task.await.expect("join permit").expect("permit granted");
    assert_eq!(permit.permit_id(), 0);
    drop(permit);

    driver.close().await.expect("driver close");
    drop(group);
    drop(lane);
    drop(gate);
    eng.close(2_000).expect("engine close");
}
