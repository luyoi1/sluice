//! Zero-Tokio integration tests verifying both `CqDriver::with_reactor`
//! (`Send + Sync`) and `LocalCqDriver::with_reactor` (`!Send`) under
//! `--no-default-features` (zero `tokio` crate dependency).

use core::cell::RefCell;
use core::future::Future;
use core::pin::Pin;
use core::sync::atomic::{AtomicBool, Ordering};
use core::task::{Context, Poll, Waker};
use std::task::Wake;
#[cfg(unix)]
use std::io;
#[cfg(unix)]
use std::os::unix::io::RawFd;
use std::rc::Rc;
use std::sync::{Arc, Mutex};
use std::thread::{self, JoinHandle, Thread};
use std::time::Duration;

use sluice::{
    monotonic_now_ns, ByteGate, CqDriver, CqReactor, DeadlineMode, Engine, EngineOptions,
    GateOptions, LaneClass, LocalCqDriver, LocalCqReactor, LocalTaskHandle, OpAttrs,
    ReactorTaskHandle, TokenLane,
};
#[cfg(unix)]
use sluice::{LocalWakeFd, ReactorWakeFd};

#[cfg(unix)]
#[repr(C)]
struct PollFd {
    fd: i32,
    events: i16,
    revents: i16,
}

#[cfg(unix)]
const POLLIN: i16 = 0x0001;

#[cfg(any(
    target_os = "macos",
    target_os = "ios",
    target_os = "freebsd",
    target_os = "openbsd",
    target_os = "netbsd",
    target_os = "dragonfly"
))]
type NfdsT = u32;
#[cfg(all(
    unix,
    not(any(
        target_os = "macos",
        target_os = "ios",
        target_os = "freebsd",
        target_os = "openbsd",
        target_os = "netbsd",
        target_os = "dragonfly"
    ))
))]
type NfdsT = usize;

#[cfg(unix)]
extern "C" {
    fn poll(fds: *mut PollFd, nfds: NfdsT, timeout: i32) -> i32;
}

struct ThreadWaker {
    woken: AtomicBool,
    thread: Thread,
}

impl Wake for ThreadWaker {
    fn wake(self: Arc<Self>) {
        self.woken.store(true, Ordering::Release);
        self.thread.unpark();
    }

    fn wake_by_ref(self: &Arc<Self>) {
        self.woken.store(true, Ordering::Release);
        self.thread.unpark();
    }
}

fn block_on_simple<F: Future>(fut: F) -> F::Output {
    let mut fut = Box::pin(fut);
    let tw = Arc::new(ThreadWaker {
        woken: AtomicBool::new(false),
        thread: thread::current(),
    });
    let waker = Waker::from(Arc::clone(&tw));
    let mut cx = Context::from_waker(&waker);
    loop {
        tw.woken.store(false, Ordering::SeqCst);
        if let Poll::Ready(out) = fut.as_mut().poll(&mut cx) {
            return out;
        }
        if !tw.woken.swap(false, Ordering::AcqRel) {
            thread::park_timeout(Duration::from_millis(5));
        }
    }
}

/* --------------------------------------------------------------------------
 * Minimal Send + Sync CqReactor (dedicated background thread, pure std)
 * -------------------------------------------------------------------------- */

#[cfg(unix)]
struct StdSendWakeFd(RawFd);

#[cfg(unix)]
impl ReactorWakeFd for StdSendWakeFd {
    fn wait_readable<'a>(&'a self) -> Pin<Box<dyn Future<Output = io::Result<()>> + Send + 'a>> {
        Box::pin(core::future::poll_fn(move |cx| {
            self.poll_readable(cx).unwrap()
        }))
    }

    fn poll_readable(&self, _cx: &mut Context<'_>) -> Option<Poll<io::Result<()>>> {
        let mut pfd = PollFd {
            fd: self.0,
            events: POLLIN,
            revents: 0,
        };
        let rc = unsafe { poll(&mut pfd, 1, 0) };
        if rc > 0 && (pfd.revents & POLLIN) != 0 {
            Some(Poll::Ready(Ok(())))
        } else if rc < 0 {
            let err = io::Error::last_os_error();
            if err.kind() == io::ErrorKind::Interrupted {
                Some(Poll::Pending)
            } else {
                Some(Poll::Ready(Err(err)))
            }
        } else {
            Some(Poll::Pending)
        }
    }
}

struct StdThreadTaskHandle {
    abort: Arc<AtomicBool>,
    join: Mutex<Option<JoinHandle<()>>>,
}

impl ReactorTaskHandle for StdThreadTaskHandle {
    fn join(self: Box<Self>) -> Pin<Box<dyn Future<Output = ()> + Send>> {
        let handle = self.join.lock().unwrap().take();
        Box::pin(async move {
            if let Some(h) = handle {
                let _ = h.join();
            }
        })
    }

    fn abort_now(&mut self) {
        self.abort.store(true, Ordering::Release);
        if let Some(h) = self.join.lock().unwrap().take() {
            let _ = h.join();
        }
    }
}

struct StdThreadReactor {
    #[cfg(unix)]
    last_fd: Mutex<Option<RawFd>>,
}

impl StdThreadReactor {
    fn new() -> Self {
        Self {
            #[cfg(unix)]
            last_fd: Mutex::new(None),
        }
    }
}

impl CqReactor for StdThreadReactor {
    #[cfg(unix)]
    fn register_fd(&self, fd: RawFd) -> io::Result<Box<dyn ReactorWakeFd>> {
        *self.last_fd.lock().unwrap() = Some(fd);
        Ok(Box::new(StdSendWakeFd(fd)))
    }

    fn spawn_drain(
        &self,
        mut fut: Pin<Box<dyn Future<Output = ()> + Send>>,
    ) -> Box<dyn ReactorTaskHandle> {
        let abort = Arc::new(AtomicBool::new(false));
        let abort_bg = Arc::clone(&abort);
        #[cfg(unix)]
        let fd_opt = *self.last_fd.lock().unwrap();
        let join = thread::spawn(move || {
            let tw = Arc::new(ThreadWaker {
                woken: AtomicBool::new(false),
                thread: thread::current(),
            });
            let waker = Waker::from(Arc::clone(&tw));
            let mut cx = Context::from_waker(&waker);
            while !abort_bg.load(Ordering::Acquire) {
                tw.woken.store(false, Ordering::SeqCst);
                if fut.as_mut().poll(&mut cx).is_ready() {
                    break;
                }
                if tw.woken.swap(false, Ordering::AcqRel) {
                    continue;
                }
                #[cfg(unix)]
                if let Some(fd) = fd_opt {
                    let mut pfd = PollFd {
                        fd,
                        events: POLLIN,
                        revents: 0,
                    };
                    unsafe {
                        let _ = poll(&mut pfd, 1, 2);
                    }
                    continue;
                }
                thread::park_timeout(Duration::from_millis(2));
            }
        });
        Box::new(StdThreadTaskHandle {
            abort,
            join: Mutex::new(Some(join)),
        })
    }
}

/* --------------------------------------------------------------------------
 * Minimal !Send LocalCqReactor (single-threaded, pure std)
 * -------------------------------------------------------------------------- */

#[derive(Default)]
struct LocalExecState {
    #[cfg(unix)]
    wake_fd: Option<RawFd>,
    drain_task: Option<Pin<Box<dyn Future<Output = ()>>>>,
}

#[derive(Clone)]
struct StdLocalReactor {
    state: Rc<RefCell<LocalExecState>>,
    waker: Arc<ThreadWaker>,
}

impl StdLocalReactor {
    fn new() -> Self {
        Self {
            state: Rc::new(RefCell::new(LocalExecState::default())),
            waker: Arc::new(ThreadWaker {
                woken: AtomicBool::new(false),
                thread: thread::current(),
            }),
        }
    }

    fn poll_drain(&self, cx: &mut Context<'_>) {
        let mut task = self.state.borrow_mut().drain_task.take();
        if let Some(ref mut fut) = task {
            if fut.as_mut().poll(cx).is_ready() {
                return;
            }
        }
        self.state.borrow_mut().drain_task = task;
    }

    fn block_on<F: Future>(&self, fut: F) -> F::Output {
        let mut main_fut = Box::pin(fut);
        let waker = Waker::from(Arc::clone(&self.waker));
        let mut cx = Context::from_waker(&waker);
        loop {
            self.waker.woken.store(false, Ordering::SeqCst);
            self.poll_drain(&mut cx);
            if let Poll::Ready(out) = main_fut.as_mut().poll(&mut cx) {
                return out;
            }
            self.poll_drain(&mut cx);
            if self.waker.woken.swap(false, Ordering::AcqRel) {
                continue;
            }
            #[cfg(unix)]
            if let Some(fd) = self.state.borrow().wake_fd {
                let mut pfd = PollFd {
                    fd,
                    events: POLLIN,
                    revents: 0,
                };
                unsafe {
                    let _ = poll(&mut pfd, 1, 2);
                }
                continue;
            }
            thread::park_timeout(Duration::from_millis(2));
        }
    }
}

#[cfg(unix)]
struct StdLocalWakeFd(RawFd);

#[cfg(unix)]
impl LocalWakeFd for StdLocalWakeFd {
    fn poll_readable(&mut self, _cx: &mut Context<'_>) -> Poll<io::Result<()>> {
        let mut pfd = PollFd {
            fd: self.0,
            events: POLLIN,
            revents: 0,
        };
        let rc = unsafe { poll(&mut pfd, 1, 0) };
        if rc > 0 && (pfd.revents & POLLIN) != 0 {
            Poll::Ready(Ok(()))
        } else {
            Poll::Pending
        }
    }
}

struct StdLocalTaskHandle {
    state: Rc<RefCell<LocalExecState>>,
}

impl LocalTaskHandle for StdLocalTaskHandle {
    fn join(self: Box<Self>) -> Pin<Box<dyn Future<Output = ()>>> {
        let state = Rc::clone(&self.state);
        Box::pin(core::future::poll_fn(move |cx| {
            let mut task = state.borrow_mut().drain_task.take();
            if let Some(ref mut fut) = task {
                if fut.as_mut().poll(cx).is_ready() {
                    return Poll::Ready(());
                }
                state.borrow_mut().drain_task = task;
                Poll::Pending
            } else {
                Poll::Ready(())
            }
        }))
    }

    fn abort_now(&mut self) {
        self.state.borrow_mut().drain_task = None;
    }
}

impl LocalCqReactor for StdLocalReactor {
    #[cfg(unix)]
    fn register_fd(&self, fd: RawFd) -> io::Result<Box<dyn LocalWakeFd>> {
        self.state.borrow_mut().wake_fd = Some(fd);
        Ok(Box::new(StdLocalWakeFd(fd)))
    }

    fn spawn_drain(&self, fut: Pin<Box<dyn Future<Output = ()>>>) -> Box<dyn LocalTaskHandle> {
        self.state.borrow_mut().drain_task = Some(fut);
        Box::new(StdLocalTaskHandle {
            state: Rc::clone(&self.state),
        })
    }
}

#[test]
fn test_cq_driver_send_reactor_without_tokio() {
    let eng = Engine::new(EngineOptions {
        compute_threads: 2,
        ..Default::default()
    })
    .expect("engine");
    let gate = ByteGate::new(&eng, GateOptions::new(512)).expect("gate");
    let lane = TokenLane::new(&eng, 1, 0, DeadlineMode::Active, false).expect("lane");
    let reactor = StdThreadReactor::new();
    let driver = CqDriver::with_reactor(32, &reactor).expect("cq driver");

    block_on_simple(async {
        // 1. Contended acquire + wakeup from another thread.
        let blocker = gate.acquire_sync_owned(512, LaneClass::Fast, 1).expect("blocker");
        let t = thread::spawn(move || {
            thread::sleep(Duration::from_millis(15));
            drop(blocker);
        });
        let lease = driver
            .acquire_lease_owned_with(&gate, 256, LaneClass::Fast, 2, OpAttrs::new())
            .await
            .expect("owned lease");
        assert_eq!(gate.stats().expect("stats").used_bytes, 256);
        drop(lease);
        t.join().expect("join");

        // 2. Cancel-on-drop while queued on TokenLane.
        let p_hold = lane
            .try_acquire_permit_owned(LaneClass::Fast, 1)
            .expect("try")
            .expect("permit");
        {
            let mut pending = Box::pin(driver.acquire_permit_owned(&lane, LaneClass::Fast, 2));
            let tw = Arc::new(ThreadWaker {
                woken: AtomicBool::new(false),
                thread: thread::current(),
            });
            let waker = Waker::from(tw);
            let mut cx = Context::from_waker(&waker);
            assert!(pending.as_mut().poll(&mut cx).is_pending());
            // Drop `pending` while armed in CQ slab -> zero leak.
        }
        drop(p_hold);

        // 3. Timer sleep.
        driver.sleep_ms(&eng, 10).await.expect("sleep");

        // 4. Close cleanly and confirm zero leaks.
        driver.close().await.expect("close");
    });

    assert_eq!(gate.stats().expect("stats").used_bytes, 0);
    assert_eq!(lane.stats().expect("stats").active_permits, 0);
    drop(lane);
    drop(gate);
    eng.close(2_000).expect("engine close");
}

#[test]
fn test_local_cq_driver_not_send_without_tokio() {
    let eng = Engine::new(EngineOptions {
        compute_threads: 2,
        ..Default::default()
    })
    .expect("engine");
    let gate = ByteGate::new(&eng, GateOptions::new(256)).expect("gate");
    let lane = TokenLane::new(&eng, 1, 0, DeadlineMode::Active, false).expect("lane");
    let reactor = StdLocalReactor::new();
    let driver = LocalCqDriver::with_reactor(16, &reactor).expect("local cq driver");

    reactor.block_on(async {
        // 1. Contended acquire woken via LocalWakeFd::poll_readable.
        let blocker = gate.acquire_sync_owned(256, LaneClass::Fast, 1).expect("blocker");
        let t = thread::spawn(move || {
            thread::sleep(Duration::from_millis(15));
            drop(blocker);
        });
        let lease = driver
            .acquire_lease(&gate, 128, LaneClass::Fast, 2)
            .await
            .expect("local lease");
        assert_eq!(gate.stats().expect("stats").used_bytes, 128);
        drop(lease);
        t.join().expect("join");

        // 2. Owned permit acquire + release.
        let permit = driver
            .acquire_permit_owned(&lane, LaneClass::Fast, 3)
            .await
            .expect("local permit");
        assert_eq!(lane.stats().expect("stats").active_permits, 1);
        drop(permit);

        // 3. Drop-cancel a pending timer future.
        {
            let mut timer = Box::pin(driver.sleep_ms(&eng, 5_000));
            let tw = Arc::new(ThreadWaker {
                woken: AtomicBool::new(false),
                thread: thread::current(),
            });
            let waker = Waker::from(tw);
            let mut cx = Context::from_waker(&waker);
            assert!(timer.as_mut().poll(&mut cx).is_pending());
        }

        // 4. Real short timer sleep + clean close.
        driver.sleep_ms(&eng, 10).await.expect("local sleep");
        driver.close().await.expect("local close");
    });

    assert_eq!(gate.stats().expect("stats").used_bytes, 0);
    assert_eq!(lane.stats().expect("stats").active_permits, 0);
    drop(lane);
    drop(gate);
    eng.close(2_000).expect("engine close");
}

#[test]
fn test_cq_driver_sleep_until_ns_without_tokio() {
    let eng = Engine::new(EngineOptions {
        compute_threads: 2,
        ..Default::default()
    })
    .expect("engine");
    let reactor = StdThreadReactor::new();
    let driver = CqDriver::with_reactor(16, &reactor).expect("cq driver");

    block_on_simple(async {
        // 1. Future absolute deadline (~15 ms ahead on monotonic_now_ns clock).
        let now = monotonic_now_ns();
        let deadline = now.saturating_add(15_000_000);
        driver
            .sleep_until_ns(&eng, deadline)
            .await
            .expect("future deadline sleep_until_ns");
        assert!(
            monotonic_now_ns() >= deadline,
            "sleep_until_ns woke before deadline"
        );

        // 2. Already-past deadline resolves promptly without waiting.
        let past_start = monotonic_now_ns();
        let past_deadline = past_start.saturating_sub(5_000_000);
        driver
            .sleep_until_ns(&eng, past_deadline)
            .await
            .expect("past deadline sleep_until_ns");
        driver
            .sleep_until_ns(&eng, 0)
            .await
            .expect("zero deadline sleep_until_ns");
        assert!(
            monotonic_now_ns().saturating_sub(past_start) < 500_000_000,
            "past deadlines took unexpectedly long"
        );

        // 3. Cancel on Drop before a far-future deadline -> zero slot leak.
        {
            let far_deadline = monotonic_now_ns().saturating_add(5_000_000_000);
            let mut timer = Box::pin(driver.sleep_until_ns(&eng, far_deadline));
            let tw = Arc::new(ThreadWaker {
                woken: AtomicBool::new(false),
                thread: thread::current(),
            });
            let waker = Waker::from(tw);
            let mut cx = Context::from_waker(&waker);
            assert!(timer.as_mut().poll(&mut cx).is_pending());
        }

        // Follow-up short sleep + clean close confirms no leaked slots.
        let quick = monotonic_now_ns().saturating_add(5_000_000);
        driver
            .sleep_until_ns(&eng, quick)
            .await
            .expect("post-cancel sleep_until_ns");
        driver.close().await.expect("close");
    });

    eng.close(2_000).expect("engine close");
}

#[test]
fn test_local_cq_driver_sleep_until_ns_without_tokio() {
    let eng = Engine::new(EngineOptions {
        compute_threads: 2,
        ..Default::default()
    })
    .expect("engine");
    let reactor = StdLocalReactor::new();
    let driver = LocalCqDriver::with_reactor(16, &reactor).expect("local cq driver");

    reactor.block_on(async {
        // 1. Future absolute deadline on LocalCqDriver.
        let now = monotonic_now_ns();
        let deadline = now.saturating_add(15_000_000);
        driver
            .sleep_until_ns(&eng, deadline)
            .await
            .expect("local future deadline sleep_until_ns");
        assert!(
            monotonic_now_ns() >= deadline,
            "local sleep_until_ns woke before deadline"
        );

        // 2. Already-past deadline resolves promptly.
        let past_deadline = monotonic_now_ns().saturating_sub(5_000_000);
        driver
            .sleep_until_ns(&eng, past_deadline)
            .await
            .expect("local past deadline sleep_until_ns");

        // 3. Drop-cancel a far-future LocalCqDriver::sleep_until_ns().
        {
            let far_deadline = monotonic_now_ns().saturating_add(5_000_000_000);
            let mut timer = Box::pin(driver.sleep_until_ns(&eng, far_deadline));
            let tw = Arc::new(ThreadWaker {
                woken: AtomicBool::new(false),
                thread: thread::current(),
            });
            let waker = Waker::from(tw);
            let mut cx = Context::from_waker(&waker);
            assert!(timer.as_mut().poll(&mut cx).is_pending());
        }

        driver.close().await.expect("local close");
    });

    eng.close(2_000).expect("engine close");
}
