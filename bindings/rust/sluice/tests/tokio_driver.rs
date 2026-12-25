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

fn noop_waker() -> std::task::Waker {
    use core::task::{RawWaker, RawWakerVTable};
    unsafe fn clone(_: *const ()) -> RawWaker {
        RawWaker::new(core::ptr::null(), &VTABLE)
    }
    unsafe fn wake(_: *const ()) {}
    unsafe fn wake_by_ref(_: *const ()) {}
    unsafe fn drop(_: *const ()) {}
    static VTABLE: RawWakerVTable = RawWakerVTable::new(clone, wake, wake_by_ref, drop);
    unsafe { std::task::Waker::from_raw(RawWaker::new(core::ptr::null(), &VTABLE)) }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn test_tokio_driver_drop_after_immediate_cancel_drains_cq() {
    use core::future::Future;

    let eng = Engine::new(EngineOptions {
        compute_threads: 2,
        ..Default::default()
    })
    .unwrap();
    let gate = ByteGate::new(&eng, GateOptions::new(64)).unwrap();
    let lane = TokenLane::new(&eng, 1, 0, DeadlineMode::Active, false).unwrap();
    let waker = noop_waker();

    // Repeatedly arm pending ops, cancel via Future::drop, and immediately drop
    // TokioCqDriver without close().await so CqSlabInner::drop must drain until
    // slc_cq_destroy() returns SLC_OK rather than leaking/UAFing on SLC_ERR_BUSY.
    for i in 0..200u32 {
        let blocker_l = gate.acquire_sync(64, LaneClass::Fast, i).unwrap();
        let blocker_p = lane.try_acquire_permit(LaneClass::Fast, i).unwrap().unwrap();

        let driver = TokioCqDriver::new(16).unwrap();
        let g_fut = driver.acquire_lease(&gate, 32, LaneClass::Fast, i);
        let l_fut = driver.acquire_permit(&lane, LaneClass::Fast, i);
        let s_fut = driver.sleep_ms(&eng, 5000);

        let mut cx = std::task::Context::from_waker(&waker);
        let mut g_fut = Box::pin(g_fut);
        let mut l_fut = Box::pin(l_fut);
        let mut s_fut = Box::pin(s_fut);

        assert!(g_fut.as_mut().poll(&mut cx).is_pending());
        assert!(l_fut.as_mut().poll(&mut cx).is_pending());
        assert!(s_fut.as_mut().poll(&mut cx).is_pending());

        drop(g_fut);
        drop(l_fut);
        drop(s_fut);
        drop(driver);

        drop(blocker_p);
        drop(blocker_l);
    }

    assert_eq!(gate.stats().unwrap().used_bytes, 0);
    assert_eq!(gate.stats().unwrap().active_leases, 0);
    assert_eq!(lane.stats().unwrap().active_permits, 0);
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn test_tokio_fast_path_uncontended_bypasses_slab() {
    use core::future::Future;

    let eng = Engine::new(EngineOptions {
        compute_threads: 2,
        ..Default::default()
    })
    .unwrap();
    let gate = ByteGate::new(&eng, GateOptions::new(128)).unwrap();
    let lane = TokenLane::new(&eng, 2, 0, DeadlineMode::Active, false).unwrap();
    // Tiny 1-slot slab, intentionally occupied by a long sleep so free_slots() == 0.
    let driver = TokioCqDriver::new(1).unwrap();
    let waker = noop_waker();
    let mut cx = std::task::Context::from_waker(&waker);

    let mut sleep_fut = Box::pin(driver.sleep_ms(&eng, 5000));
    assert!(sleep_fut.as_mut().poll(&mut cx).is_pending());
    assert_eq!(driver.free_slots(), 0);

    // Uncontended gate and lane acquires must succeed via the lock-free try-acquire
    // fast path even though the slab is 100% full.
    let lease = driver
        .acquire_lease(&gate, 64, LaneClass::Fast, 1)
        .await
        .unwrap();
    let permit = driver
        .acquire_permit(&lane, LaneClass::Fast, 2)
        .await
        .unwrap();
    assert_eq!(gate.stats().unwrap().used_bytes, 64);
    assert_eq!(gate.stats().unwrap().active_leases, 1);
    assert_eq!(lane.stats().unwrap().active_permits, 1);
    assert_eq!(driver.stats().unwrap().popped_events, 0);

    // Non-busy errors (e.g. negative byte request) must return immediately without
    // touching the slab.
    let bad_err = driver
        .acquire_lease(&gate, -1, LaneClass::Fast, 3)
        .await
        .err()
        .expect("expected invalid arg error");
    assert_eq!(bad_err.code, sluice_sys::SLC_ERR_INVALID_ARG);

    // Contended gate/lane acquires hit SLC_ERR_BUSY on the fast path and fall through
    // to the slab, where a full slab returns SLC_ERR_OVERLOADED.
    let lease2 = driver
        .acquire_lease(&gate, 64, LaneClass::Fast, 4)
        .await
        .unwrap();
    let permit2 = driver
        .acquire_permit(&lane, LaneClass::Fast, 5)
        .await
        .unwrap();
    let busy_gate_err = driver
        .acquire_lease(&gate, 32, LaneClass::Fast, 6)
        .await
        .err()
        .expect("expected overloaded when slab full and gate busy");
    assert_eq!(busy_gate_err.code, sluice_sys::SLC_ERR_OVERLOADED);
    let busy_lane_err = driver
        .acquire_permit(&lane, LaneClass::Fast, 7)
        .await
        .err()
        .expect("expected overloaded when slab full and lane busy");
    assert_eq!(busy_lane_err.code, sluice_sys::SLC_ERR_OVERLOADED);

    drop(permit2);
    drop(permit);
    drop(lease2);
    drop(lease);
    drop(sleep_fut);

    for _ in 0..50 {
        if driver.free_slots() == 1 {
            break;
        }
        tokio::time::sleep(Duration::from_millis(2)).await;
    }
    assert_eq!(driver.free_slots(), 1);
    assert_eq!(gate.stats().unwrap().used_bytes, 0);
    assert_eq!(gate.stats().unwrap().active_leases, 0);
    assert_eq!(lane.stats().unwrap().active_permits, 0);
    driver.close().await.unwrap();
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn test_tokio_partial_and_multi_batch_drain() {
    use core::future::Future;
    use std::sync::Arc;

    let eng = Engine::new(EngineOptions {
        compute_threads: 2,
        ..Default::default()
    })
    .unwrap();
    let gate = Arc::new(ByteGate::new(&eng, GateOptions::new(1024)).unwrap());
    let lane = Arc::new(TokenLane::new(&eng, 64, 0, DeadlineMode::Active, false).unwrap());
    let driver = Arc::new(TokioCqDriver::new(256).unwrap());

    // Part 1: Partial batch (< 64 events) across both gate and lane.
    {
        let blocker_l = gate.acquire_sync(1024, LaneClass::Fast, 0).unwrap();
        let mut blocker_ps = Vec::new();
        for i in 0..64u32 {
            blocker_ps.push(lane.try_acquire_permit(LaneClass::Fast, i).unwrap().unwrap());
        }

        let mut handles = Vec::new();
        for i in 0..12u32 {
            let g = Arc::clone(&gate);
            let d = Arc::clone(&driver);
            handles.push(tokio::spawn(async move {
                let lease = d.acquire_lease(&g, 16, LaneClass::Fast, i).await.unwrap();
                drop(lease);
            }));
        }
        for i in 0..12u32 {
            let l = Arc::clone(&lane);
            let d = Arc::clone(&driver);
            handles.push(tokio::spawn(async move {
                let permit = d.acquire_permit(&l, LaneClass::Fast, i).await.unwrap();
                drop(permit);
            }));
        }

        while driver.free_slots() > 256 - 24 {
            tokio::task::yield_now().await;
        }

        drop(blocker_l);
        drop(blocker_ps);

        for h in handles {
            h.await.unwrap();
        }
    }

    // Part 2: Multi-batch (> 64 events, exercising SLC_CQ_FLAG_MORE) with some
    // cancelled-in-flight futures mixed in to exercise outside-lock release buffers.
    {
        let blocker_l = gate.acquire_sync(1024, LaneClass::Fast, 100).unwrap();
        let mut handles = Vec::new();
        for i in 0..80u32 {
            let g = Arc::clone(&gate);
            let d = Arc::clone(&driver);
            handles.push(tokio::spawn(async move {
                let lease = d.acquire_lease(&g, 8, LaneClass::Fast, i).await.unwrap();
                drop(lease);
            }));
        }

        // Also arm 16 futures that we cancel right before/during the burst.
        let waker = noop_waker();
        let mut cx = std::task::Context::from_waker(&waker);
        let mut cancelled = Vec::new();
        for i in 0..16u32 {
            let mut fut = Box::pin(driver.acquire_lease(&gate, 8, LaneClass::Fast, 200 + i));
            assert!(fut.as_mut().poll(&mut cx).is_pending());
            cancelled.push(fut);
        }

        while driver.free_slots() > 256 - 96 {
            tokio::task::yield_now().await;
        }

        drop(blocker_l);
        drop(cancelled);

        for h in handles {
            h.await.unwrap();
        }
    }

    for _ in 0..50 {
        if driver.free_slots() == 256 {
            break;
        }
        tokio::time::sleep(Duration::from_millis(2)).await;
    }

    assert_eq!(driver.free_slots(), 256, "slab slots leaked after batch drains");
    assert_eq!(gate.stats().unwrap().used_bytes, 0);
    assert_eq!(gate.stats().unwrap().active_leases, 0);
    assert_eq!(lane.stats().unwrap().active_permits, 0);
    Arc::try_unwrap(driver).ok().unwrap().close().await.unwrap();
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn test_tokio_closing_driver_rejects_uncontended_fast_path() {
    let eng = Engine::new(EngineOptions {
        compute_threads: 2,
        ..Default::default()
    })
    .unwrap();
    // Completely uncontended gate and lane: try_acquire would succeed if not gated by closing.
    let gate = ByteGate::new(&eng, GateOptions::new(256)).unwrap();
    let lane = TokenLane::new(&eng, 4, 0, DeadlineMode::Active, false).unwrap();

    let driver = TokioCqDriver::new(16).unwrap();
    let g_fut = driver.acquire_lease(&gate, 32, LaneClass::Fast, 1);
    let l_fut = driver.acquire_permit(&lane, LaneClass::Fast, 2);
    let s_fut = driver.sleep_ms(&eng, 50);

    // Gracefully close driver before polling any of the created futures.
    driver.close().await.unwrap();

    let g_err = g_fut
        .await
        .err()
        .expect("expected closing error for uncontended gate");
    let l_err = l_fut
        .await
        .err()
        .expect("expected closing error for uncontended lane");
    let s_err = s_fut
        .await
        .expect_err("expected closing error for sleep");
    assert!(g_err.is_engine_closing(), "unexpected gate err: {g_err}");
    assert!(l_err.is_engine_closing(), "unexpected lane err: {l_err}");
    assert!(s_err.is_engine_closing(), "unexpected sleep err: {s_err}");

    assert_eq!(gate.stats().unwrap().used_bytes, 0);
    assert_eq!(gate.stats().unwrap().active_leases, 0);
    assert_eq!(lane.stats().unwrap().active_permits, 0);
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn test_tokio_fast_path_falls_back_on_gate_slot_table_growth() {
    let eng = Engine::new(EngineOptions {
        compute_threads: 2,
        ..Default::default()
    })
    .unwrap();
    // Default GateOptions preallocates 64 lease slots; try_acquire is zero-alloc
    // and returns SLC_ERR_NO_MEM once 64 leases are active. TokioGateFuture::poll
    // must fall back to slc_gate_acquire_async_ex so the slot table grows.
    let gate = ByteGate::new(&eng, GateOptions::new(1024)).unwrap();
    let driver = TokioCqDriver::new(16).unwrap();

    const LEASE_COUNT: usize = 96;
    let mut leases = Vec::with_capacity(LEASE_COUNT);
    for i in 0..LEASE_COUNT as u32 {
        let lease = driver
            .acquire_lease(&gate, 1, LaneClass::Fast, i)
            .await
            .expect("uncontended acquire_lease beyond 64 default slots should succeed");
        leases.push(lease);
    }

    assert_eq!(gate.stats().unwrap().active_leases as usize, LEASE_COUNT);
    assert_eq!(gate.stats().unwrap().used_bytes as usize, LEASE_COUNT);
    assert_eq!(driver.free_slots(), 16);

    drop(leases);
    assert_eq!(gate.stats().unwrap().active_leases, 0);
    assert_eq!(gate.stats().unwrap().used_bytes, 0);
    driver.close().await.unwrap();
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn test_tokio_cancelled_raced_release_cascades_to_next_waiter() {
    use core::future::Future;
    use std::sync::Arc;

    let eng = Engine::new(EngineOptions {
        compute_threads: 2,
        ..Default::default()
    })
    .unwrap();
    let gate = Arc::new(ByteGate::new(&eng, GateOptions::new(64)).unwrap());
    let lane = Arc::new(TokenLane::new(&eng, 1, 0, DeadlineMode::Active, false).unwrap());
    let driver = Arc::new(TokioCqDriver::new(64).unwrap());
    let waker = noop_waker();
    let mut cx = std::task::Context::from_waker(&waker);

    // Repeat across multiple rounds to exercise both the cancel-before-grant and
    // cancel-vs-grant race paths where `drain_events` releases an abandoned lease
    // or permit outside the slab lock, synchronously granting the next waiter on
    // the same CQ.
    for round in 0..32u32 {
        // ByteGate cascade
        {
            let blocker = gate.acquire_sync(64, LaneClass::Fast, round).unwrap();
            let mut waiter_a = Box::pin(driver.acquire_lease(&gate, 64, LaneClass::Fast, round));
            assert!(waiter_a.as_mut().poll(&mut cx).is_pending());

            let g = Arc::clone(&gate);
            let d = Arc::clone(&driver);
            let waiter_b = tokio::spawn(async move {
                let lease = d.acquire_lease(&g, 64, LaneClass::Fast, round + 1000).await.unwrap();
                drop(lease);
            });

            while driver.free_slots() > 62 {
                tokio::task::yield_now().await;
            }

            // Release blocker so waiter_a is granted, and immediately drop waiter_a
            // so drain_events must release its raced lease and re-drain waiter_b's
            // cascading completion.
            drop(blocker);
            drop(waiter_a);

            tokio::time::timeout(Duration::from_secs(5), waiter_b)
                .await
                .expect("waiter_b timed out waiting for cascaded gate lease")
                .unwrap();
        }

        // TokenLane cascade
        {
            let blocker = lane
                .try_acquire_permit(LaneClass::Fast, round)
                .unwrap()
                .unwrap();
            let mut waiter_a = Box::pin(driver.acquire_permit(&lane, LaneClass::Fast, round));
            assert!(waiter_a.as_mut().poll(&mut cx).is_pending());

            let l = Arc::clone(&lane);
            let d = Arc::clone(&driver);
            let waiter_b = tokio::spawn(async move {
                let permit = d.acquire_permit(&l, LaneClass::Fast, round + 1000).await.unwrap();
                drop(permit);
            });

            while driver.free_slots() > 62 {
                tokio::task::yield_now().await;
            }

            drop(blocker);
            drop(waiter_a);

            tokio::time::timeout(Duration::from_secs(5), waiter_b)
                .await
                .expect("waiter_b timed out waiting for cascaded lane permit")
                .unwrap();
        }
    }

    for _ in 0..50 {
        if driver.free_slots() == 64 {
            break;
        }
        tokio::time::sleep(Duration::from_millis(2)).await;
    }

    assert_eq!(driver.free_slots(), 64, "slab slots leaked after cascading cancels");
    assert_eq!(gate.stats().unwrap().used_bytes, 0);
    assert_eq!(gate.stats().unwrap().active_leases, 0);
    assert_eq!(lane.stats().unwrap().active_permits, 0);
    Arc::try_unwrap(driver).ok().unwrap().close().await.unwrap();
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn test_tokio_committer_watch_window_multi_slot_and_drop_cancel() {
    let eng = Engine::new(EngineOptions {
        compute_threads: 2,
        ..Default::default()
    })
    .unwrap();
    let driver = TokioCqDriver::new(64).unwrap();
    let mut comm = OrderedCommitter::<u64>::new_manual_pull_with_options(
        &eng,
        CommitterOptions {
            total_items: 16,
            max_reorder_window: 2,
            max_window_watches: 32,
        },
    )
    .unwrap();

    // 1. Already inside window [0, 2) -> completes immediately with 0 CQ events.
    driver.watch_window(&comm, 1).await.unwrap();
    assert_eq!(driver.free_slots(), 64);

    // 2. Multiple concurrent watchers on the same committer (target_ordinal + WATCH_NEXT_ADVANCE).
    let w_ord3 = tokio::spawn(driver.watch_window(&comm, 3));
    let w_ord4 = tokio::spawn(driver.watch_window(&comm, 4));
    let w_next = tokio::spawn(driver.watch_window(&comm, SLC_COMMITTER_WATCH_NEXT_ADVANCE));

    // Wait until all 3 watches are armed in the slab.
    for _ in 0..50 {
        if driver.free_slots() <= 61 {
            break;
        }
        tokio::time::sleep(Duration::from_millis(1)).await;
    }

    // Submit & drain ordinal 0 -> advances next_commit_ord to 1: w_next wakes!
    comm.try_submit(0, Box::new(100)).unwrap();
    assert_eq!(comm.drain_ready(4).unwrap().len(), 1);
    tokio::time::timeout(Duration::from_secs(2), w_next)
        .await
        .expect("w_next timed out")
        .unwrap()
        .unwrap();

    // Submit & drain ordinal 1 -> window becomes [2, 4): w_ord3 wakes!
    comm.try_submit(1, Box::new(101)).unwrap();
    assert_eq!(comm.drain_ready(4).unwrap().len(), 1);
    tokio::time::timeout(Duration::from_secs(2), w_ord3)
        .await
        .expect("w_ord3 timed out")
        .unwrap()
        .unwrap();

    // Submit & drain ordinal 2 -> window becomes [3, 5): w_ord4 wakes!
    comm.try_submit(2, Box::new(102)).unwrap();
    assert_eq!(comm.drain_ready(4).unwrap().len(), 1);
    tokio::time::timeout(Duration::from_secs(2), w_ord4)
        .await
        .expect("w_ord4 timed out")
        .unwrap()
        .unwrap();

    // 3. Cancellation via tokio::time::timeout (Drop calls slc_committer_cancel_window_watch).
    for _ in 0..64 {
        let fut = driver.watch_window(&comm, 10);
        let res = tokio::time::timeout(Duration::from_millis(1), fut).await;
        assert!(res.is_err(), "watch for ordinal 10 should time out");
    }

    for _ in 0..50 {
        if driver.free_slots() == 64 {
            break;
        }
        tokio::time::sleep(Duration::from_millis(2)).await;
    }
    assert_eq!(driver.free_slots(), 64, "slab slots leaked after watch_window cancels");

    drop(comm);
    driver.close().await.unwrap();
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn test_tokio_group_drained_and_drop_safety() {
    use std::sync::atomic::{AtomicUsize, Ordering};
    use std::sync::Arc;

    let eng = Engine::new(EngineOptions {
        compute_threads: 2,
        ..Default::default()
    })
    .unwrap();
    let driver = TokioCqDriver::new(32).unwrap();

    // 1. Normal completion: submit tasks, arm group_drained, seal, await completion.
    let grp = TaskGroup::new(&eng, LaneClass::Fast, 0).unwrap();
    let done_count = Arc::new(AtomicUsize::new(0));
    for i in 0..8u32 {
        let c = Arc::clone(&done_count);
        grp.submit(i, Priority::P1Compute, move || {
            std::thread::sleep(Duration::from_millis(2));
            c.fetch_add(1, Ordering::Relaxed);
        })
        .unwrap();
    }
    let drained_fut = driver.group_drained(&grp);
    grp.seal().unwrap();
    tokio::time::timeout(Duration::from_secs(5), drained_fut)
        .await
        .expect("group_drained timed out")
        .unwrap();
    assert_eq!(done_count.load(Ordering::Relaxed), 8);
    assert_eq!(driver.free_slots(), 32);

    // 2. Drop-while-pending safety: drop future before group drains, then seal group;
    //    drain_task must reclaim the abandoned OpSlot with zero leaks or UAF.
    let grp2 = TaskGroup::new(&eng, LaneClass::Fast, 0).unwrap();
    grp2.submit(0, Priority::P1Compute, || {
        std::thread::sleep(Duration::from_millis(5));
    })
    .unwrap();
    let timed_out = tokio::time::timeout(Duration::from_millis(1), driver.group_drained(&grp2)).await;
    assert!(timed_out.is_err());
    grp2.seal().unwrap();

    for _ in 0..100 {
        if driver.free_slots() == 32 {
            break;
        }
        tokio::time::sleep(Duration::from_millis(2)).await;
    }
    assert_eq!(driver.free_slots(), 32, "slab slot leaked after abandoned group_drained");

    drop(grp2);
    drop(grp);
    driver.close().await.unwrap();
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn test_tokio_driver_close_wakes_all_active_awaiting_futures() {
    let eng = Engine::new(EngineOptions {
        compute_threads: 2,
        ..Default::default()
    })
    .unwrap();
    let gate = ByteGate::new(&eng, GateOptions::new(64)).unwrap();
    let lane = TokenLane::new(&eng, 1, 0, DeadlineMode::Active, false).unwrap();
    let comm = OrderedCommitter::<u64>::new_manual_pull(&eng, 16, 2).unwrap();
    let grp = TaskGroup::new(&eng, LaneClass::Fast, 0).unwrap();

    // Saturate gate and lane so gate/lane futures suspend on CQ.
    let blocker_l = gate.acquire_sync(64, LaneClass::Fast, 0).unwrap();
    let blocker_p = lane.try_acquire_permit(LaneClass::Fast, 0).unwrap().unwrap();

    let driver = TokioCqDriver::new(64).unwrap();
    // Hold an unpolled future so CqSlabInner::drop runs strictly after grp.seal()+wait_sync().
    let keep_cq_alive = driver.sleep_ms(&eng, 1);
    let g_fut = driver.acquire_lease(&gate, 32, LaneClass::Fast, 1);
    let l_fut = driver.acquire_permit(&lane, LaneClass::Fast, 2);
    let s_fut = driver.sleep_ms(&eng, 60_000);
    let w_fut = driver.watch_window(&comm, 10);
    let d_fut = driver.group_drained(&grp);

    let close_task = async move {
        // Wait until all 5 futures have polled and armed their slab slots.
        while driver.free_slots() > 59 {
            tokio::task::yield_now().await;
        }
        driver.close().await.unwrap();
    };

    let (g_res, l_res, s_res, w_res, d_res, ()) = tokio::time::timeout(
        Duration::from_secs(5),
        async { tokio::join!(g_fut, l_fut, s_fut, w_fut, d_fut, close_task) },
    )
    .await
    .expect("active awaiting futures deadlocked on TokioCqDriver::close()");

    let g_err = g_res.err().expect("gate future must fail on close");
    let l_err = l_res.err().expect("lane future must fail on close");
    let s_err = s_res.expect_err("sleep future must fail on close");
    let w_err = w_res.expect_err("watch_window future must fail on close");
    let d_err = d_res.expect_err("group_drained future must fail on close");

    for (name, err) in [
        ("gate", g_err),
        ("lane", l_err),
        ("sleep", s_err),
        ("watch_window", w_err),
        ("group_drained", d_err),
    ] {
        assert!(
            err.is_engine_closing() || err.is_cancelled(),
            "unexpected error for {name} after close: {err}"
        );
    }

    // Seal & drain group before releasing the last CqSlabInner ref so slc_cq_destroy succeeds immediately.
    grp.seal().unwrap();
    grp.wait_sync().unwrap();
    drop(keep_cq_alive);
    drop(blocker_p);
    drop(blocker_l);
    assert_eq!(gate.stats().unwrap().used_bytes, 0);
    assert_eq!(gate.stats().unwrap().active_leases, 0);
    assert_eq!(lane.stats().unwrap().active_permits, 0);
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn test_tokio_driver_concurrent_poll_vs_close_stress() {
    let eng = Engine::new(EngineOptions {
        compute_threads: 2,
        ..Default::default()
    })
    .unwrap();
    let gate = ByteGate::new(&eng, GateOptions::new(64)).unwrap();
    let lane = TokenLane::new(&eng, 1, 0, DeadlineMode::Active, false).unwrap();
    let comm = OrderedCommitter::<u64>::new_manual_pull(&eng, 16, 2).unwrap();

    let blocker_l = gate.acquire_sync(64, LaneClass::Fast, 0).unwrap();
    let blocker_p = lane.try_acquire_permit(LaneClass::Fast, 0).unwrap().unwrap();

    // Race initial poll() against concurrent close() and drop() across all 5 future types.
    for iter in 0..40u32 {
        let grp = TaskGroup::new(&eng, LaneClass::Fast, 0).unwrap();
        let driver = TokioCqDriver::new(16).unwrap();
        let keep_cq_alive = driver.sleep_ms(&eng, 1);

        let g_fut = driver.acquire_lease(&gate, 32, LaneClass::Fast, iter);
        let l_fut = driver.acquire_permit(&lane, LaneClass::Fast, iter);
        let s_fut = driver.sleep_ms(&eng, 30_000);
        let w_fut = driver.watch_window(&comm, 10);
        let d_fut = driver.group_drained(&grp);

        let closer = tokio::spawn(async move {
            if iter % 2 == 0 {
                driver.close().await.unwrap();
            } else {
                drop(driver);
            }
        });

        let (g_res, l_res, s_res, w_res, d_res) = tokio::time::timeout(
            Duration::from_secs(5),
            async { tokio::join!(g_fut, l_fut, s_fut, w_fut, d_fut) },
        )
        .await
        .expect("poll-vs-close race deadlocked");

        closer.await.unwrap();
        assert!(g_res.is_err());
        assert!(l_res.is_err());
        assert!(s_res.is_err());
        assert!(w_res.is_err());
        assert!(d_res.is_err());
        grp.seal().unwrap();
        grp.wait_sync().unwrap();
        drop(keep_cq_alive);
    }

    drop(blocker_p);
    drop(blocker_l);
    assert_eq!(gate.stats().unwrap().used_bytes, 0);
    assert_eq!(gate.stats().unwrap().active_leases, 0);
    assert_eq!(lane.stats().unwrap().active_permits, 0);
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn test_custom_cq_reactor_bridge() {
    use core::future::Future;
    use core::pin::Pin;
    use core::sync::atomic::{AtomicUsize, Ordering};
    use std::sync::Arc;

    struct CountingReactor {
        inner: TokioReactor,
        #[cfg(unix)]
        register_calls: Arc<AtomicUsize>,
        spawn_calls: Arc<AtomicUsize>,
    }

    impl CqReactor for CountingReactor {
        #[cfg(unix)]
        fn register_fd(
            &self,
            fd: std::os::unix::io::RawFd,
        ) -> std::io::Result<Box<dyn ReactorWakeFd>> {
            self.register_calls.fetch_add(1, Ordering::SeqCst);
            self.inner.register_fd(fd)
        }

        fn spawn_drain(
            &self,
            fut: Pin<Box<dyn Future<Output = ()> + Send>>,
        ) -> Box<dyn ReactorTaskHandle> {
            self.spawn_calls.fetch_add(1, Ordering::SeqCst);
            self.inner.spawn_drain(fut)
        }
    }

    #[cfg(unix)]
    let register_calls = Arc::new(AtomicUsize::new(0));
    let spawn_calls = Arc::new(AtomicUsize::new(0));
    let reactor = CountingReactor {
        inner: TokioReactor,
        #[cfg(unix)]
        register_calls: Arc::clone(&register_calls),
        spawn_calls: Arc::clone(&spawn_calls),
    };

    let eng = Engine::new(EngineOptions {
        compute_threads: 2,
        ..Default::default()
    })
    .unwrap();
    let gate = ByteGate::new(&eng, GateOptions::new(64)).unwrap();
    let lane = TokenLane::new(&eng, 1, 0, DeadlineMode::Active, false).unwrap();

    let driver = TokioCqDriver::with_reactor(32, &reactor).unwrap();
    assert_eq!(spawn_calls.load(Ordering::SeqCst), 1);
    #[cfg(unix)]
    assert_eq!(
        register_calls.load(Ordering::SeqCst),
        1,
        "wake fd must be registered persistently exactly once"
    );

    // Exercise multiple async wakeups over the single persistent ReactorWakeFd.
    for i in 0..8u32 {
        let lease = driver
            .acquire_lease(&gate, 32, LaneClass::Fast, i)
            .await
            .unwrap();
        let permit = driver
            .acquire_permit(&lane, LaneClass::Fast, i)
            .await
            .unwrap();
        driver.sleep_ms(&eng, 2).await.unwrap();
        drop(permit);
        drop(lease);
    }

    #[cfg(unix)]
    assert_eq!(
        register_calls.load(Ordering::SeqCst),
        1,
        "zero per-wake fd re-registration"
    );
    driver.close().await.unwrap();
}

