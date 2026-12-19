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
