use std::future::Future;
use std::pin::pin;
use std::sync::Arc;
use std::task::{Context, Poll, Wake, Waker};
use std::thread;
use std::time::{Duration, Instant};

use sluice::*;

struct NoopWaker;
impl Wake for NoopWaker {
    fn wake(self: Arc<Self>) {}
}

struct FlagWaker(std::sync::atomic::AtomicBool);
impl Wake for FlagWaker {
    fn wake(self: Arc<Self>) {
        self.0.store(true, std::sync::atomic::Ordering::Release);
    }
}

#[test]
fn test_engine_gate_lane_raii_and_child_drop_order() {
    let eng = Engine::new(EngineOptions {
        compute_threads: 2,
        enable_latency_hist: true,
        ..Default::default()
    })
    .expect("engine");
    assert_eq!(eng.worker_count(), 2);
    assert!(!eng.in_worker_thread());
    assert_eq!(thread_context_flags(), 0);
    assert!(monotonic_now_ns() > 0);
    assert_eq!(abi_version(), SLC_ABI_VERSION_1_7);

    let gate = ByteGate::new(
        &eng,
        GateOptions {
            total_bytes: 100,
            fast_reserve_bytes: 40,
            enable_latency_hist: true,
            ..Default::default()
        },
    )
    .expect("gate");
    let lane = TokenLane::new(&eng, 2, 1, DeadlineMode::Active, true).expect("lane");

    // Slow can only use 60 bytes due to fast_reserve_bytes == 40.
    let mut slow = gate
        .try_acquire(60, LaneClass::Slow, 1)
        .expect("try_acquire")
        .expect("slow lease");
    assert!(gate
        .try_acquire(10, LaneClass::Slow, 2)
        .expect("try_acquire")
        .is_none());
    let fast = gate
        .try_acquire(40, LaneClass::Fast, 3)
        .expect("try_acquire")
        .expect("fast lease");
    assert_eq!(gate.stats().unwrap().used_bytes, 100);
    assert_eq!(gate.stats().unwrap().active_leases, 2);

    slow.shrink(0).unwrap();
    assert_eq!(gate.stats().unwrap().used_bytes, 40);
    assert_eq!(gate.stats().unwrap().active_leases, 2);
    assert!(slow.try_resize(20, LaneClass::Fast).unwrap());
    assert_eq!(gate.stats().unwrap().used_bytes, 60);
    drop(slow);
    drop(fast);
    assert_eq!(gate.stats().unwrap().used_bytes, 0);
    assert_eq!(gate.stats().unwrap().active_leases, 0);

    // TokenLane permits
    let p1 = lane
        .try_acquire_permit(LaneClass::Slow, 1)
        .unwrap()
        .expect("p1");
    assert!(lane.try_acquire_permit(LaneClass::Slow, 2).unwrap().is_none());
    let p2 = lane
        .try_acquire_permit(LaneClass::Fast, 3)
        .unwrap()
        .expect("p2");
    assert_ne!(p1.permit_id(), p2.permit_id());
    assert_eq!(lane.stats().unwrap().active_permits, 2);
    drop(p2);
    drop(p1);
    assert_eq!(lane.stats().unwrap().active_permits, 0);

    // Drop Engine handle before children: Arc<EngineInner> keeps Engine alive!
    drop(eng);
    assert_eq!(gate.stats().unwrap().active_leases, 0);
    assert_eq!(lane.stats().unwrap().active_permits, 0);
}

#[test]
fn test_ordered_committer_manual_pull_zero_copy_and_backpressure() {
    let eng = Engine::new(EngineOptions {
        compute_threads: 2,
        ..Default::default()
    })
    .unwrap();

    // Unbounded stream with window backpressure & finish().
    let mut comm = OrderedCommitter::<String>::new_manual_pull(&eng, 0, 2).unwrap();
    comm.try_submit(0, Box::new("zero".into())).unwrap();
    comm.try_submit(1, Box::new("one".into())).unwrap();
    let err = comm.try_submit(2, Box::new("two".into())).unwrap_err();
    assert!(err.error.is_busy());
    // Ownership of Box<String> was returned on BUSY!
    assert_eq!(*err.value, "two");

    let pulled = comm.drain_ready(1).unwrap();
    assert_eq!(pulled.len(), 1);
    assert_eq!(pulled[0].0, 0);
    assert_eq!(*pulled[0].1, "zero");

    comm.try_submit(2, err.value).unwrap();
    comm.finish(3).unwrap();
    let pulled2 = comm.drain_ready(u32::MAX).unwrap();
    assert_eq!(pulled2.len(), 2);
    assert_eq!(pulled2[0].0, 1);
    assert_eq!(*pulled2[0].1, "one");
    assert_eq!(pulled2[1].0, 2);
    assert_eq!(*pulled2[1].1, "two");
    assert_eq!(comm.stats().unwrap().done, 1);
}

#[test]
fn test_trace_ring_and_split_cq_timer() {
    let eng = Engine::new(EngineOptions {
        compute_threads: 2,
        trace_ring_capacity: 256,
        trace_init_mask: SLC_TRACE_MASK_ALL,
        ..Default::default()
    })
    .unwrap();
    assert_eq!(eng.trace_mask().unwrap(), SLC_TRACE_MASK_ALL);

    let gate = ByteGate::new(&eng, GateOptions::new(64)).unwrap();
    {
        let _l = gate.try_acquire(16, LaneClass::Fast, 1).unwrap().unwrap();
    }
    let drain = eng.drain_trace(256).unwrap();
    assert_eq!(drain.dropped_total, 0);
    assert!(!drain.events.is_empty());

    let (cq_h, mut cq_c) = CompletionQueue::new_split().unwrap();
    let tm = Timer::new_cq(&eng, &cq_h).unwrap();
    tm.arm_after_ms(5, 777).unwrap();
    let mut evs = [CqEvent {
        kind: 0,
        op_ec: 0,
        leaf_rc: 0,
        reserved: 0,
        lease: 0,
        user_ctx: core::ptr::null_mut(),
        user_tag: 0,
    }; 8];
    let deadline = Instant::now() + Duration::from_secs(2);
    let mut seen = false;
    while !seen && Instant::now() < deadline {
        let (n, _) = cq_c.drain(&mut evs);
        for ev in &evs[..n] {
            if ev.user_tag == 777 {
                seen = true;
            }
        }
        if !seen {
            thread::sleep(Duration::from_millis(2));
        }
    }
    assert!(seen, "expected timer event 777 on split CQ");
    drop(tm);
}

#[test]
fn test_op_future_cancel_drop_race_stress() {
    let eng = Engine::new(EngineOptions {
        compute_threads: 2,
        ..Default::default()
    })
    .unwrap();
    let gate = ByteGate::new(&eng, GateOptions::new(100)).unwrap();

    // 400 iterations of polling a pending GateAcquireFuture, then racing
    // drop/cancel against releasing the blocker lease on another thread.
    for iter in 0..400u32 {
        let blocker = gate
            .acquire_sync(100, LaneClass::Fast, iter)
            .expect("blocker");
        let waker = Waker::from(Arc::new(NoopWaker));
        let mut cx = Context::from_waker(&waker);
        {
            let mut fut = Box::pin(gate.acquire_async(50, LaneClass::Fast, iter));
            let p = fut.as_mut().poll(&mut cx);
            assert!(matches!(p, Poll::Pending));
            if iter % 2 == 0 {
                // Drop future before blocker is released.
                drop(fut);
                drop(blocker);
            } else {
                // Release blocker concurrently while dropping future.
                let g = gate.clone();
                let tok = blocker.into_raw();
                let h = thread::spawn(move || unsafe {
                    let _ = sluice_sys::slc_gate_release(g.raw(), tok);
                });
                drop(fut);
                h.join().unwrap();
            }
        }
        let st = gate.stats().unwrap();
        assert_eq!(st.active_leases, 0, "leaked lease on iter {iter}");
        assert_eq!(st.used_bytes, 0, "leaked bytes on iter {iter}");
    }

    // Verify TimerSleepFuture completes via waker.
    let flag = Arc::new(FlagWaker(std::sync::atomic::AtomicBool::new(false)));
    let waker = Waker::from(Arc::clone(&flag));
    let mut cx = Context::from_waker(&waker);
    let mut sleep_fut = pin!(eng.sleep_ms(10));
    assert!(matches!(sleep_fut.as_mut().poll(&mut cx), Poll::Pending));
    let deadline = Instant::now() + Duration::from_secs(2);
    while !flag.0.load(std::sync::atomic::Ordering::Acquire) && Instant::now() < deadline {
        thread::sleep(Duration::from_millis(2));
    }
    assert!(flag.0.load(std::sync::atomic::Ordering::Acquire));
    assert!(matches!(sleep_fut.as_mut().poll(&mut cx), Poll::Ready(Ok(()))));
}
