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
    assert_eq!(abi_version(), SLC_ABI_VERSION_1_10);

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

#[test]
fn test_resource_lane_run_async_and_cancel() {
    use std::sync::atomic::{AtomicUsize, Ordering};

    let eng = Engine::new(EngineOptions {
        compute_threads: 4,
        ..Default::default()
    })
    .unwrap();
    let lane = ResourceLane::new(&eng, 2, 1, DeadlineMode::Active, false).unwrap();
    let completed = Arc::new(AtomicUsize::new(0));

    // Concurrent ResourceLane::run_async tasks succeeding end-to-end.
    let mut workers = Vec::new();
    for i in 0..16u32 {
        let l = lane.clone();
        let c = Arc::clone(&completed);
        workers.push(thread::spawn(move || {
            let flag = Arc::new(FlagWaker(std::sync::atomic::AtomicBool::new(false)));
            let waker = Waker::from(Arc::clone(&flag));
            let mut cx = Context::from_waker(&waker);
            let cls = if i % 3 == 0 {
                LaneClass::Fast
            } else {
                LaneClass::Slow
            };
            let c2 = Arc::clone(&c);
            let mut fut = Box::pin(l.run_async(cls, i, move |_permit_id| {
                thread::sleep(Duration::from_millis(2));
                c2.fetch_add(1, Ordering::Relaxed);
                Ok(())
            }));
            loop {
                match fut.as_mut().poll(&mut cx) {
                    Poll::Ready(res) => {
                        res.expect("ResourceLane::run_async must succeed");
                        break;
                    }
                    Poll::Pending => {
                        let deadline = Instant::now() + Duration::from_secs(5);
                        while !flag.0.load(Ordering::Acquire) && Instant::now() < deadline {
                            thread::sleep(Duration::from_millis(1));
                        }
                        assert!(flag.0.load(Ordering::Acquire), "lost wakeup on task {i}");
                        flag.0.store(false, Ordering::Release);
                    }
                }
            }
        }));
    }
    for w in workers {
        w.join().unwrap();
    }
    assert_eq!(completed.load(Ordering::Relaxed), 16);
    assert_eq!(lane.stats().unwrap().active_permits, 0);

    // Cancellation path: saturate the lane with two long-running leaves, queue
    // a third future, then drop it while Pending.
    let hold_a = Arc::new(std::sync::atomic::AtomicBool::new(false));
    let mut blockers = Vec::new();
    for i in 0..2u32 {
        let l = lane.clone();
        let h = Arc::clone(&hold_a);
        blockers.push(thread::spawn(move || {
            let flag = Arc::new(FlagWaker(std::sync::atomic::AtomicBool::new(false)));
            let waker = Waker::from(Arc::clone(&flag));
            let mut cx = Context::from_waker(&waker);
            let mut fut = Box::pin(l.run_async(LaneClass::Fast, i, move |_| {
                while !h.load(Ordering::Acquire) {
                    thread::sleep(Duration::from_millis(1));
                }
                Ok(())
            }));
            while matches!(fut.as_mut().poll(&mut cx), Poll::Pending) {
                thread::sleep(Duration::from_millis(1));
            }
        }));
    }
    // Wait until both permits are occupied.
    let wait_deadline = Instant::now() + Duration::from_secs(2);
    while lane.stats().unwrap().active_permits < 2 && Instant::now() < wait_deadline {
        thread::sleep(Duration::from_millis(1));
    }
    {
        let waker = Waker::from(Arc::new(NoopWaker));
        let mut cx = Context::from_waker(&waker);
        let mut cancelled_fut = Box::pin(lane.run_async(LaneClass::Fast, 99, |_| Ok(())));
        let _ = cancelled_fut.as_mut().poll(&mut cx);
        drop(cancelled_fut);
    }
    hold_a.store(true, Ordering::Release);
    for b in blockers {
        b.join().unwrap();
    }
    assert_eq!(lane.stats().unwrap().active_permits, 0);
}

#[test]
fn test_timer_owns_cq_handle_after_caller_drop() {
    let eng = Engine::new(EngineOptions {
        compute_threads: 2,
        ..Default::default()
    })
    .unwrap();
    let (cq_h, cq_c) = CompletionQueue::new_split().unwrap();
    let tm = Timer::new_cq(&eng, &cq_h).unwrap();
    // Drop both caller CQ halves before arming/cancelling/dropping Timer.
    drop(cq_h);
    drop(cq_c);
    tm.arm_after_ms(500, 123).unwrap();
    let was_armed = tm.cancel().unwrap();
    assert!(was_armed);
    drop(tm);
}

#[test]
fn test_committer_window_watch_and_drop_safety() {
    let eng = Engine::new(EngineOptions {
        compute_threads: 2,
        ..Default::default()
    })
    .unwrap();
    let (cq_h, mut cq_c) = CompletionQueue::new_split().unwrap();
    let mut comm = OrderedCommitter::<u32>::new_manual_pull(&eng, 6, 2).unwrap();

    // Already in window [0, 2) -> Ok(false) (0 CQ events).
    assert!(!comm.watch_window(1, &cq_h, 11).unwrap());
    let mut evs = [CqEvent {
        kind: 0,
        op_ec: 0,
        leaf_rc: 0,
        reserved: 0,
        lease: 0,
        user_ctx: core::ptr::null_mut(),
        user_tag: 0,
    }; 8];
    assert_eq!(cq_c.drain(&mut evs).0, 0);

    // Out of window -> armed Ok(true); second watch returns BUSY; disarm returns Ok(true).
    assert!(comm.watch_window(3, &cq_h, 22).unwrap());
    assert!(comm.watch_window(4, &cq_h, 23).unwrap_err().is_busy());
    assert!(comm.disarm_window_watch().unwrap());
    assert!(!comm.disarm_window_watch().unwrap());

    // Re-arm and advance window via drain_ready -> SLC_CQ_EVENT_COMMITTER_WINDOW fires.
    assert!(comm.watch_window(3, &cq_h, 33).unwrap());
    comm.try_submit(0, Box::new(10)).unwrap();
    comm.try_submit(1, Box::new(20)).unwrap();
    let drained = comm.drain_ready(4).unwrap();
    assert_eq!(drained.len(), 2);
    let (n, _) = cq_c.drain(&mut evs);
    assert_eq!(n, 1);
    assert_eq!(evs[0].kind, SLC_CQ_EVENT_COMMITTER_WINDOW);
    assert_eq!(evs[0].op_ec, 0);
    assert_eq!(evs[0].user_tag, 33);
    assert!(!comm.disarm_window_watch().unwrap());

    // Arm a final watch, drop CQ halves FIRST, then drop Committer -> zero UB / leak!
    assert!(comm.watch_window(5, &cq_h, 44).unwrap());
    drop(cq_h);
    drop(cq_c);
    drop(comm);

    // Regression (BLOCK-3): dropping armed OrderedCommitter + CqConsumer inside a Sluice
    // worker callback (`SLC_ERR_WOULD_DEADLOCK`) in 100% safe Rust must neither panic
    // nor Heap-UAF when Engine subsequently closes.
    let lane = ResourceLane::new(&eng, 1, 0, DeadlineMode::Lazy, false).unwrap();
    let (cq_h2, cq_c2) = CompletionQueue::new_split().unwrap();
    let comm2 = OrderedCommitter::<u32>::new_manual_pull(&eng, 10, 2).unwrap();
    assert!(comm2.watch_window(5, &cq_h2, 99).unwrap());
    drop(cq_h2);
    let flag = Arc::new(FlagWaker(std::sync::atomic::AtomicBool::new(false)));
    let waker = Waker::from(Arc::clone(&flag));
    let mut cx = Context::from_waker(&waker);
    let mut fut = Box::pin(lane.run_async(LaneClass::Fast, 0, move |_| {
        drop(cq_c2);
        drop(comm2);
        Ok(())
    }));
    while matches!(fut.as_mut().poll(&mut cx), Poll::Pending) {
        thread::sleep(Duration::from_millis(1));
    }
    eng.request_close().unwrap();
}

#[test]
fn test_future_drop_parks_while_lane_leaf_in_flight() {
    use std::sync::atomic::{AtomicBool, Ordering};

    let eng = Engine::new(EngineOptions {
        compute_threads: 2,
        ..Default::default()
    })
    .unwrap();
    let lane = ResourceLane::new(&eng, 1, 0, DeadlineMode::Lazy, false).unwrap();

    // Hold the sole permit via an async leaf on a helper thread so a second
    // LaneRunFuture enters Pending, then transitions into executing its leaf
    // while another thread drops the future. This deterministically exercises
    // `wait_for_drop_done`'s `register_drop_waiter` + `thread::park`/`unpark`
    // slow path because `slc_op_cancel` cannot cancel an in-flight leaf.
    let leaf_entered = Arc::new(AtomicBool::new(false));
    let release_leaf = Arc::new(AtomicBool::new(false));
    let leaf_finished = Arc::new(AtomicBool::new(false));

    let blocker_entered = Arc::new(AtomicBool::new(false));
    let release_blocker = Arc::new(AtomicBool::new(false));

    let l_block = lane.clone();
    let be = Arc::clone(&blocker_entered);
    let rb = Arc::clone(&release_blocker);
    let blocker_thread = thread::spawn(move || {
        let waker = Waker::from(Arc::new(NoopWaker));
        let mut cx = Context::from_waker(&waker);
        let mut fut = Box::pin(l_block.run_async(LaneClass::Fast, 1, move |_| {
            be.store(true, Ordering::Release);
            while !rb.load(Ordering::Acquire) {
                thread::sleep(Duration::from_millis(1));
            }
            Ok(())
        }));
        while matches!(fut.as_mut().poll(&mut cx), Poll::Pending) {
            thread::sleep(Duration::from_millis(1));
        }
    });

    let deadline = Instant::now() + Duration::from_secs(2);
    while !blocker_entered.load(Ordering::Acquire) && Instant::now() < deadline {
        thread::sleep(Duration::from_millis(1));
    }
    assert!(blocker_entered.load(Ordering::Acquire));

    let waker = Waker::from(Arc::new(NoopWaker));
    let mut cx = Context::from_waker(&waker);
    let le = Arc::clone(&leaf_entered);
    let rl = Arc::clone(&release_leaf);
    let lf = Arc::clone(&leaf_finished);
    let mut victim = Box::pin(lane.run_async(LaneClass::Fast, 2, move |_| {
        le.store(true, Ordering::Release);
        while !rl.load(Ordering::Acquire) {
            thread::sleep(Duration::from_millis(1));
        }
        lf.store(true, Ordering::Release);
        Ok(())
    }));
    assert!(matches!(victim.as_mut().poll(&mut cx), Poll::Pending));

    // Release blocker so `victim`'s leaf starts executing inline on blocker's thread.
    release_blocker.store(true, Ordering::Release);
    let deadline2 = Instant::now() + Duration::from_secs(2);
    while !leaf_entered.load(Ordering::Acquire) && Instant::now() < deadline2 {
        thread::sleep(Duration::from_millis(1));
    }
    assert!(leaf_entered.load(Ordering::Acquire));

    // Schedule leaf release after 30 ms so `drop(victim)` exceeds the 64-spin
    // fast path, registers `DropWaiter`, parks via `thread::park()`, and wakes
    // cleanly on `done_trampoline`'s `Thread::unpark()`.
    let rl2 = Arc::clone(&release_leaf);
    let unblocker = thread::spawn(move || {
        thread::sleep(Duration::from_millis(30));
        rl2.store(true, Ordering::Release);
    });

    drop(victim);
    assert!(
        leaf_finished.load(Ordering::Acquire),
        "Drop must not return before in-flight leaf and done_trampoline complete"
    );

    unblocker.join().unwrap();
    blocker_thread.join().unwrap();
    assert_eq!(lane.stats().unwrap().active_permits, 0);
    drop(lane);
    eng.close(Engine::DEFAULT_CLOSE_TIMEOUT_MS).unwrap();
}

#[test]
fn test_gate_and_timer_future_drop_while_pending_and_unpolled() {
    let eng = Engine::new(EngineOptions {
        compute_threads: 2,
        ..Default::default()
    })
    .unwrap();
    let gate = ByteGate::new(&eng, GateOptions::new(64)).unwrap();

    // Dropping unpolled (STATE_UNINIT) futures must be a clean no-op.
    {
        let _unpolled_gate = gate.acquire_async(32, LaneClass::Fast, 0);
        let _unpolled_timer = eng.sleep_ms(1_000);
    }

    // Dropping pending GateAcquireFuture & TimerSleepFuture cancels cleanly.
    let blocker = gate.acquire_sync(64, LaneClass::Fast, 1).unwrap();
    let waker = Waker::from(Arc::new(NoopWaker));
    let mut cx = Context::from_waker(&waker);
    {
        let mut g_fut = Box::pin(gate.acquire_async(64, LaneClass::Fast, 2));
        assert!(matches!(g_fut.as_mut().poll(&mut cx), Poll::Pending));
        let mut t_fut = Box::pin(eng.sleep_ms(5_000));
        assert!(matches!(t_fut.as_mut().poll(&mut cx), Poll::Pending));
        drop(t_fut);
        drop(g_fut);
    }
    drop(blocker);

    // Timer firing vs drop race stress.
    for _ in 0..64 {
        let mut t_fut = Box::pin(eng.sleep_ms(1));
        if matches!(t_fut.as_mut().poll(&mut cx), Poll::Pending) {
            thread::sleep(Duration::from_micros(500));
        }
        drop(t_fut);
    }

    let st = gate.stats().unwrap();
    assert_eq!(st.active_leases, 0);
    assert_eq!(st.used_bytes, 0);
    drop(gate);
    eng.close(Engine::DEFAULT_CLOSE_TIMEOUT_MS).unwrap();
}

#[test]
fn test_engine_explicit_close_and_timeout_config() {
    use std::sync::atomic::{AtomicBool, Ordering};

    let eng = Engine::new(EngineOptions {
        compute_threads: 2,
        ..Default::default()
    })
    .unwrap();
    assert_eq!(eng.close_timeout_ms(), Engine::DEFAULT_CLOSE_TIMEOUT_MS);
    eng.set_close_timeout_ms(2_500);
    assert_eq!(eng.close_timeout_ms(), 2_500);

    // 1. Live clone prevents close -> returns SLC_ERR_BUSY and gives Engine back.
    let eng_clone = eng.clone();
    assert_eq!(eng_clone.close_timeout_ms(), 2_500);
    let err = eng.close(100).unwrap_err();
    assert!(err.error.is_busy());
    let eng = err.engine;
    drop(eng_clone);

    // 2. Live child handle prevents close -> returns SLC_ERR_BUSY and gives Engine back.
    let gate = ByteGate::new(&eng, GateOptions::new(64)).unwrap();
    let err = eng.close(100).unwrap_err();
    assert!(err.error.is_busy());
    let eng = err.engine;
    drop(gate);

    // 3. Quiesce timeout while an active timer op is in flight -> BUSY, then retry succeeds.
    //    Use a short raw tracked op via sluice_sys to hold Phase 1 Quiesce deterministically.
    assert_eq!(
        unsafe { sluice_sys::slc_engine_track_op_begin(eng.raw()) },
        sluice_sys::SLC_OK
    );
    let raw_ptr = eng.raw() as usize;
    let err = eng.close(15).unwrap_err();
    assert!(err.error.is_busy());
    let eng = err.engine;
    assert_eq!(
        unsafe { sluice_sys::slc_engine_track_op_end(raw_ptr as sluice_sys::slc_engine_t) },
        sluice_sys::SLC_OK
    );
    eng.close(2_000).expect("explicit close after tracked op ends");

    // 4. Attempting to close a foreign Engine from inside a Sluice callback returns WOULD_DEADLOCK
    //    and hands the Engine back so the host thread can close it cleanly.
    let host_eng = Engine::new(EngineOptions {
        compute_threads: 1,
        ..Default::default()
    })
    .unwrap();
    let foreign_eng = Engine::new(EngineOptions {
        compute_threads: 1,
        ..Default::default()
    })
    .unwrap();
    let lane = ResourceLane::new(&host_eng, 1, 0, DeadlineMode::Lazy, false).unwrap();
    let returned = Arc::new(std::sync::Mutex::new(None));
    let saw_would_deadlock = Arc::new(AtomicBool::new(false));
    let ret_clone = Arc::clone(&returned);
    let swd = Arc::clone(&saw_would_deadlock);

    let flag = Arc::new(FlagWaker(AtomicBool::new(false)));
    let waker = Waker::from(Arc::clone(&flag));
    let mut cx = Context::from_waker(&waker);
    let mut fut = Box::pin(lane.run_async(LaneClass::Fast, 0, move |_| {
        let err = foreign_eng.close(100).unwrap_err();
        swd.store(err.error.is_would_deadlock(), Ordering::Release);
        *ret_clone.lock().unwrap() = Some(err.engine);
        Ok(())
    }));
    while matches!(fut.as_mut().poll(&mut cx), Poll::Pending) {
        thread::sleep(Duration::from_millis(1));
    }
    drop(fut);
    assert!(saw_would_deadlock.load(Ordering::Acquire));
    let foreign_eng = returned.lock().unwrap().take().expect("returned foreign engine");
    foreign_eng.close(2_000).expect("foreign engine closes cleanly on host thread");
    drop(lane);
    host_eng.close(2_000).expect("host engine closes cleanly");
}

#[test]
fn test_sluice_1_9_options_watch_ex_batch_and_cq_quiesce() {
    use std::sync::atomic::{AtomicUsize, Ordering};

    let eng = Engine::new(EngineOptions {
        compute_threads: 2,
        ..Default::default()
    })
    .unwrap();

    // 1. SLUICE_1.9 options tail fields (max_cancel_groups / max_window_watches).
    let gate = ByteGate::new(
        &eng,
        GateOptions {
            total_bytes: 256,
            max_cancel_groups: 128,
            ..Default::default()
        },
    )
    .unwrap();
    let t_lane = TokenLane::with_options(
        &eng,
        LaneOptions {
            capacity_k: 4,
            fast_reserve_k: 1,
            max_cancel_groups: 64,
            ..Default::default()
        },
    )
    .unwrap();
    let r_lane = ResourceLane::with_options(
        &eng,
        LaneOptions {
            capacity_k: 2,
            max_cancel_groups: 64,
            ..Default::default()
        },
    )
    .unwrap();
    assert_eq!(gate.stats().unwrap().total_bytes, 256);
    assert_eq!(t_lane.stats().unwrap().capacity_k, 4);
    assert_eq!(r_lane.stats().unwrap().capacity_k, 2);

    // 2. Multi-slot watch_window_ex + cancel_window_watch + complete_batch.
    let (cq_h, mut cq_c) = CompletionQueue::new_split().unwrap();
    let mut comm = OrderedCommitter::<String>::new_manual_pull_with_options(
        &eng,
        CommitterOptions {
            total_items: 10,
            max_reorder_window: 2,
            max_window_watches: 32,
        },
    )
    .unwrap();

    // Already in window [0, 2) -> Ok(None).
    assert!(comm.watch_window_ex(1, &cq_h, 100).unwrap().is_none());

    // Arm 3 concurrent watches: ordinal 3, ordinal 4, and WATCH_NEXT_ADVANCE.
    let tok3 = comm.watch_window_ex(3, &cq_h, 303).unwrap().expect("tok3");
    let tok4 = comm.watch_window_ex(4, &cq_h, 404).unwrap().expect("tok4");
    let tok_next = comm
        .watch_window_ex(SLC_COMMITTER_WATCH_NEXT_ADVANCE, &cq_h, 999)
        .unwrap()
        .expect("tok_next");
    assert!(tok3.is_valid());
    assert!(tok4.is_valid());
    assert!(tok_next.is_valid());
    assert_ne!(tok3, tok4);

    // Cancel tok4 specifically: returns true, idempotent second cancel returns false.
    assert!(comm.cancel_window_watch(tok4).unwrap());
    assert!(!comm.cancel_window_watch(tok4).unwrap());

    // Batch submit 3 items with window=2 -> prefix 2 accepted, suffix 1 returned in Vec!
    let mut batch = vec![
        (0u64, Box::new("zero".to_string())),
        (1u64, Box::new("one".to_string())),
        (2u64, Box::new("two".to_string())),
    ];
    let (submitted, res) = comm.complete_batch(&mut batch);
    assert_eq!(submitted, 2);
    assert!(res.unwrap_err().is_busy());
    assert_eq!(batch.len(), 1);
    assert_eq!(batch[0].0, 2);
    assert_eq!(*batch[0].1, "two");

    // Drain 2 items -> advances next_commit_ord to 2 -> both tok_next and tok3 fire!
    let pulled = comm.drain_ready(4).unwrap();
    assert_eq!(pulled.len(), 2);
    assert_eq!(*pulled[0].1, "zero");
    assert_eq!(*pulled[1].1, "one");

    let mut evs = [CqEvent {
        kind: 0,
        op_ec: 0,
        leaf_rc: 0,
        reserved: 0,
        lease: 0,
        user_ctx: core::ptr::null_mut(),
        user_tag: 0,
    }; 8];
    let (n, _) = cq_c.drain(&mut evs);
    assert_eq!(n, 2);
    let mut tags: Vec<u64> = evs[..n].iter().map(|e| e.user_tag).collect();
    tags.sort_unstable();
    assert_eq!(tags, vec![303, 999]);

    // Resubmit remaining item in batch -> succeeds completely.
    let (submitted2, res2) = comm.complete_batch(&mut batch);
    assert_eq!(submitted2, 1);
    res2.unwrap();
    assert!(batch.is_empty());

    // 3. CompletionQueue close_and_quiesce_with_count.
    let tok5 = comm.watch_window_ex(6, &cq_h, 606).unwrap().expect("tok5");
    let (q_res, active) = cq_h.close_and_quiesce_with_count();
    assert!(q_res.unwrap_err().is_busy());
    assert_eq!(active, 1);

    assert!(comm.cancel_window_watch(tok5).unwrap());
    let (q_res2, active2) = cq_c.close_and_quiesce_with_count();
    q_res2.unwrap();
    assert_eq!(active2, 0);
    cq_h.close_and_quiesce().unwrap();

    // 4. Engine::post & Engine::post_batch (including invalid-item rollback with 0 leaks).
    let ran = Arc::new(AtomicUsize::new(0));
    let mut tasks = Vec::new();
    for _ in 0..32 {
        let c = Arc::clone(&ran);
        tasks.push((Priority::P1Compute, LaneClass::Fast, move || {
            c.fetch_add(1, Ordering::Relaxed);
        }));
    }
    let (post_sub, post_res) = eng.post_batch(tasks);
    post_res.unwrap();
    assert_eq!(post_sub, 32);

    let c = Arc::clone(&ran);
    eng.post(Priority::P0Egress, LaneClass::Fast, move || {
        c.fetch_add(1, Ordering::Relaxed);
    })
    .unwrap();

    // Invalid LaneClass::Keep in batch -> 0 submitted, SLC_ERR_INVALID_ARG, all closures dropped.
    let drop_count = Arc::new(AtomicUsize::new(0));
    struct DropCounter(Arc<AtomicUsize>);
    impl Drop for DropCounter {
        fn drop(&mut self) {
            self.0.fetch_add(1, Ordering::Relaxed);
        }
    }
    let mut bad_batch = Vec::new();
    for i in 0..4 {
        let dc = DropCounter(Arc::clone(&drop_count));
        let cls = if i == 2 {
            LaneClass::Keep
        } else {
            LaneClass::Fast
        };
        bad_batch.push((Priority::P1Compute, cls, move || {
            let _ = dc;
        }));
    }
    let (bad_sub, bad_res) = eng.post_batch(bad_batch);
    assert_eq!(bad_sub, 0);
    assert_eq!(bad_res.unwrap_err().code, sluice_sys::SLC_ERR_INVALID_ARG);
    assert_eq!(drop_count.load(Ordering::Relaxed), 4);

    let deadline = Instant::now() + Duration::from_secs(5);
    while ran.load(Ordering::Relaxed) < 33 && Instant::now() < deadline {
        thread::sleep(Duration::from_millis(1));
    }
    assert_eq!(ran.load(Ordering::Relaxed), 33);

    drop(comm);
    drop(cq_c);
    drop(cq_h);
    drop(r_lane);
    drop(t_lane);
    drop(gate);
    eng.close(2_000).unwrap();
}

#[test]
fn test_gate_acquire_future_duplicate_poll_returns_invalid_arg() {
    let eng = Engine::new(EngineOptions {
        compute_threads: 1,
        ..Default::default()
    })
    .unwrap();
    let gate = ByteGate::new(
        &eng,
        GateOptions {
            total_bytes: 100,
            ..Default::default()
        },
    )
    .unwrap();

    let waker = Waker::from(Arc::new(NoopWaker));
    let mut cx = Context::from_waker(&waker);

    // 1. Immediate grant fast-path (SLC_OK): second poll must return SLC_ERR_INVALID_ARG
    //    and never fabricate a duplicate Lease.
    {
        let mut fut = pin!(gate.acquire_async(40, LaneClass::Fast, 1));
        let first = fut.as_mut().poll(&mut cx);
        let lease = match first {
            Poll::Ready(Ok(l)) => l,
            other => panic!("expected immediate Ready(Ok(Lease)), got {:?}", other.is_ready()),
        };
        assert_eq!(gate.stats().unwrap().active_leases, 1);

        let second = fut.as_mut().poll(&mut cx);
        match second {
            Poll::Ready(Err(e)) => assert_eq!(e.code, sluice_sys::SLC_ERR_INVALID_ARG),
            Poll::Ready(Ok(_)) => panic!("duplicate poll must not return a second Lease"),
            Poll::Pending => panic!("duplicate poll must not return Pending"),
        }
        assert_eq!(gate.stats().unwrap().active_leases, 1);
        drop(lease);
        assert_eq!(gate.stats().unwrap().active_leases, 0);
    }

    // 2. Async pending path (SLC_PENDING -> STATE_DONE): second poll must return
    //    SLC_ERR_INVALID_ARG and never duplicate the granted raw lease token.
    {
        let blocker = gate.try_acquire(100, LaneClass::Fast, 2).unwrap().unwrap();
        let flag = Arc::new(FlagWaker(std::sync::atomic::AtomicBool::new(false)));
        let async_waker = Waker::from(Arc::clone(&flag));
        let mut async_cx = Context::from_waker(&async_waker);

        let mut fut = pin!(gate.acquire_async(60, LaneClass::Fast, 3));
        assert!(fut.as_mut().poll(&mut async_cx).is_pending());

        drop(blocker);
        let deadline = Instant::now() + Duration::from_secs(2);
        while !flag.0.load(std::sync::atomic::Ordering::Acquire) && Instant::now() < deadline {
            thread::sleep(Duration::from_millis(1));
        }
        assert!(flag.0.load(std::sync::atomic::Ordering::Acquire));

        let lease = match fut.as_mut().poll(&mut async_cx) {
            Poll::Ready(Ok(l)) => l,
            other => panic!("expected async Ready(Ok(Lease)), got ready={}", other.is_ready()),
        };
        assert_eq!(gate.stats().unwrap().active_leases, 1);

        match fut.as_mut().poll(&mut async_cx) {
            Poll::Ready(Err(e)) => assert_eq!(e.code, sluice_sys::SLC_ERR_INVALID_ARG),
            Poll::Ready(Ok(_)) => panic!("duplicate poll after STATE_DONE must not return a second Lease"),
            Poll::Pending => panic!("duplicate poll after STATE_DONE must not return Pending"),
        }
        assert_eq!(gate.stats().unwrap().active_leases, 1);
        drop(lease);
        assert_eq!(gate.stats().unwrap().active_leases, 0);
    }

    drop(gate);
    eng.close(2_000).unwrap();
}

