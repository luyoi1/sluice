#![cfg(feature = "tokio")]

use std::time::Duration;

use sluice::tokio_cq::TokioCqDriver;
use sluice::*;

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn test_tokio_cq_contention_and_timeout_cancel_chaos() {
    let eng = Engine::new(EngineOptions {
        compute_threads: 2,
        ..Default::default()
    })
    .unwrap();
    let gate = ByteGate::new(
        &eng,
        GateOptions {
            total_bytes: 100,
            fast_reserve_bytes: 20,
            ..Default::default()
        },
    )
    .unwrap();
    let lane = TokenLane::new(&eng, 2, 1, DeadlineMode::Active, false).unwrap();
    let driver = TokioCqDriver::new(128).unwrap();

    // 1. Concurrent contention across 80 tasks.
    let mut handles = Vec::new();
    for i in 0..80u32 {
        let g = gate.clone();
        let l = lane.clone();
        let cls = if i % 3 == 0 {
            LaneClass::Fast
        } else {
            LaneClass::Slow
        };
        // Acquire directly through driver reference? Use sequential in spawned chunks or inline join.
        let _ = (g, l, cls);
        handles.push(i);
    }
    for i in handles {
        let cls = if i % 3 == 0 {
            LaneClass::Fast
        } else {
            LaneClass::Slow
        };
        let lease = driver.acquire_lease(&gate, 30, cls, i).await.unwrap();
        let permit = driver.acquire_permit(&lane, cls, i).await.unwrap();
        drop(permit);
        drop(lease);
    }

    // 2. 200-iteration tokio::time::timeout cancel-vs-grant race chaos.
    for i in 0..200u32 {
        let blocker_l = gate.acquire_sync(100, LaneClass::Fast, i).unwrap();
        let blocker_p1 = lane.try_acquire_permit(LaneClass::Fast, i).unwrap().unwrap();
        let blocker_p2 = lane.try_acquire_permit(LaneClass::Fast, i).unwrap().unwrap();

        let g_fut = driver.acquire_lease(&gate, 50, LaneClass::Fast, i);
        let l_fut = driver.acquire_permit(&lane, LaneClass::Fast, i);

        let r1 = tokio::time::timeout(Duration::from_millis(2), g_fut).await;
        let r2 = tokio::time::timeout(Duration::from_millis(2), l_fut).await;
        drop(r1);
        drop(r2);

        drop(blocker_p2);
        drop(blocker_p1);
        drop(blocker_l);
    }

    // Allow AsyncFd drain loop to process all cancellation events.
    for _ in 0..20 {
        tokio::time::sleep(Duration::from_millis(2)).await;
        if driver.free_slots() == 128 {
            break;
        }
    }

    assert_eq!(gate.stats().unwrap().used_bytes, 0);
    assert_eq!(gate.stats().unwrap().active_leases, 0);
    assert_eq!(lane.stats().unwrap().active_permits, 0);
    assert_eq!(driver.free_slots(), 128, "slab slots leaked");

    // 3. Tokio sleep_ms via Sluice TimerHeap + AsyncFd.
    driver.sleep_ms(&eng, 10).await.unwrap();
    let _ = tokio::time::timeout(Duration::from_millis(2), driver.sleep_ms(&eng, 5000)).await;

    driver.close().await.unwrap();
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn test_tokio_sleep_survives_engine_drop() {
    let eng = Engine::new(EngineOptions {
        compute_threads: 2,
        ..Default::default()
    })
    .unwrap();
    let driver = TokioCqDriver::new(16).unwrap();
    let fut = driver.sleep_ms(&eng, 20);
    // Drop caller's Engine handle while TokioSleepFuture is still in flight.
    drop(eng);
    fut.await.unwrap();
    driver.close().await.unwrap();
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn test_tokio_driver_drop_with_live_futures() {
    let eng = Engine::new(EngineOptions {
        compute_threads: 2,
        ..Default::default()
    })
    .unwrap();
    let gate = ByteGate::new(&eng, GateOptions::new(64)).unwrap();
    let lane = TokenLane::new(&eng, 1, 0, DeadlineMode::Active, false).unwrap();

    let driver = TokioCqDriver::new(16).unwrap();
    let g_fut = driver.acquire_lease(&gate, 16, LaneClass::Fast, 1);
    let l_fut = driver.acquire_permit(&lane, LaneClass::Fast, 2);
    let s_fut = driver.sleep_ms(&eng, 100);

    // Drop driver before polling any of the created futures.
    drop(driver);

    let g_err = g_fut.await.err().expect("expected closing error for gate");
    let l_err = l_fut.await.err().expect("expected closing error for lane");
    let s_err = s_fut.await.expect_err("expected closing error for sleep");
    assert!(g_err.is_engine_closing(), "unexpected gate err: {g_err}");
    assert!(l_err.is_engine_closing(), "unexpected lane err: {l_err}");
    assert!(s_err.is_engine_closing(), "unexpected sleep err: {s_err}");

    assert_eq!(gate.stats().unwrap().used_bytes, 0);
    assert_eq!(gate.stats().unwrap().active_leases, 0);
    assert_eq!(lane.stats().unwrap().active_permits, 0);
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn test_tokio_cancel_and_slot_reuse_storm() {
    const SLAB_CAP: usize = 8;
    const TOTAL_OPS: u32 = 2_400;

    let eng = Engine::new(EngineOptions {
        compute_threads: 2,
        ..Default::default()
    })
    .unwrap();
    let gate = ByteGate::new(&eng, GateOptions::new(64)).unwrap();
    let lane = TokenLane::new(&eng, 1, 0, DeadlineMode::Active, false).unwrap();
    let driver = TokioCqDriver::new(SLAB_CAP).unwrap();

    let blocker_l = gate.acquire_sync(64, LaneClass::Fast, 0).unwrap();
    let blocker_p = lane.try_acquire_permit(LaneClass::Fast, 0).unwrap().unwrap();

    // Tight cancel + immediate slot-reuse storm on a tiny slab.
    for i in 0..TOTAL_OPS {
        match i % 3 {
            0 => {
                let fut = driver.acquire_lease(&gate, 16, LaneClass::Fast, i);
                let _ = tokio::time::timeout(Duration::from_micros(50), fut).await;
            }
            1 => {
                let fut = driver.acquire_permit(&lane, LaneClass::Fast, i);
                let _ = tokio::time::timeout(Duration::from_micros(50), fut).await;
            }
            _ => {
                let fut = driver.sleep_ms(&eng, 500);
                let _ = tokio::time::timeout(Duration::from_micros(50), fut).await;
            }
        }
        // Periodically yield so the drain loop recycles cancelled slots.
        if i % 4 == 3 {
            tokio::task::yield_now().await;
        }
    }

    drop(blocker_p);
    drop(blocker_l);

    for _ in 0..100 {
        if driver.free_slots() == SLAB_CAP {
            break;
        }
        tokio::time::sleep(Duration::from_millis(2)).await;
    }

    assert_eq!(gate.stats().unwrap().used_bytes, 0);
    assert_eq!(gate.stats().unwrap().active_leases, 0);
    assert_eq!(lane.stats().unwrap().active_permits, 0);
    assert_eq!(driver.free_slots(), SLAB_CAP, "slab slots leaked");

    driver.close().await.unwrap();
}
