//! Pure-`std`, zero-Tokio example demonstrating a single-threaded `!Send`
//! [`LocalCqReactor`] driving [`LocalCqDriver`] with minimal POSIX `poll(2)`
//! (no `libc`, no third-party async runtime crates).
//!
//! Run without default features:
//! `cargo run --manifest-path bindings/rust/Cargo.toml -p sluice --no-default-features --example custom_reactor_poll`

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
use std::sync::Arc;
use std::thread::{self, Thread};
use std::time::Duration;

use sluice::{
    ByteGate, Engine, EngineOptions, GateOptions, LaneClass, LocalCqDriver, LocalCqReactor,
    LocalTaskHandle,
};
#[cfg(unix)]
use sluice::LocalWakeFd;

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

#[derive(Default)]
struct ExecutorState {
    #[cfg(unix)]
    wake_fd: Option<RawFd>,
    drain_task: Option<Pin<Box<dyn Future<Output = ()>>>>,
}

#[derive(Clone)]
struct LocalPollReactor {
    state: Rc<RefCell<ExecutorState>>,
    waker: Arc<ThreadWaker>,
}

impl LocalPollReactor {
    fn new() -> Self {
        Self {
            state: Rc::new(RefCell::new(ExecutorState::default())),
            waker: Arc::new(ThreadWaker {
                woken: AtomicBool::new(false),
                thread: thread::current(),
            }),
        }
    }

    fn poll_drain_once(&self, cx: &mut Context<'_>) {
        let mut task = self.state.borrow_mut().drain_task.take();
        if let Some(ref mut fut) = task {
            match fut.as_mut().poll(cx) {
                Poll::Ready(()) => {
                    return;
                }
                Poll::Pending => {}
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
            self.poll_drain_once(&mut cx);
            if let Poll::Ready(out) = main_fut.as_mut().poll(&mut cx) {
                return out;
            }
            self.poll_drain_once(&mut cx);
            if self.waker.woken.swap(false, Ordering::SeqCst) {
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
                    let _ = poll(&mut pfd, 1, 5);
                }
                continue;
            }
            thread::park_timeout(Duration::from_millis(5));
        }
    }
}

#[cfg(unix)]
struct PollWakeFd(RawFd);

#[cfg(unix)]
impl LocalWakeFd for PollWakeFd {
    fn poll_readable(&mut self, _cx: &mut Context<'_>) -> Poll<io::Result<()>> {
        let mut pfd = PollFd {
            fd: self.0,
            events: POLLIN,
            revents: 0,
        };
        let rc = unsafe { poll(&mut pfd, 1, 0) };
        if rc > 0 && (pfd.revents & POLLIN) != 0 {
            Poll::Ready(Ok(()))
        } else if rc < 0 {
            let err = io::Error::last_os_error();
            if err.kind() == io::ErrorKind::Interrupted {
                Poll::Pending
            } else {
                Poll::Ready(Err(err))
            }
        } else {
            Poll::Pending
        }
    }
}

struct LocalPollHandle {
    state: Rc<RefCell<ExecutorState>>,
}

impl LocalTaskHandle for LocalPollHandle {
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
        let mut st = self.state.borrow_mut();
        st.drain_task = None;
    }
}

impl LocalCqReactor for LocalPollReactor {
    #[cfg(unix)]
    fn register_fd(&self, fd: RawFd) -> io::Result<Box<dyn LocalWakeFd>> {
        self.state.borrow_mut().wake_fd = Some(fd);
        Ok(Box::new(PollWakeFd(fd)))
    }

    fn spawn_drain(&self, fut: Pin<Box<dyn Future<Output = ()>>>) -> Box<dyn LocalTaskHandle> {
        let mut st = self.state.borrow_mut();
        st.drain_task = Some(fut);
        Box::new(LocalPollHandle {
            state: Rc::clone(&self.state),
        })
    }
}

fn main() {
    let eng = Engine::new(EngineOptions {
        compute_threads: 2,
        ..Default::default()
    })
    .expect("engine");
    let gate = ByteGate::new(&eng, GateOptions::new(1024)).expect("gate");
    let reactor = LocalPollReactor::new();
    let driver = LocalCqDriver::with_reactor(32, &reactor).expect("local cq driver");

    reactor.block_on(async {
        // Hold full budget synchronously on a background helper thread, then release it
        // so the async acquire exercises the real CQ wait + poll(2) wakeup path.
        let gate_bg = gate.clone();
        let blocker = gate.acquire_sync_owned(1024, LaneClass::Fast, 1).expect("blocker");
        let releaser = thread::spawn(move || {
            thread::sleep(Duration::from_millis(15));
            drop(blocker);
            drop(gate_bg);
        });

        let lease = driver
            .acquire_lease(&gate, 512, LaneClass::Fast, 2)
            .await
            .expect("async lease via LocalCqDriver");
        assert_eq!(gate.stats().expect("stats").used_bytes, 512);
        drop(lease);
        assert_eq!(gate.stats().expect("stats").used_bytes, 0);

        driver.sleep_ms(&eng, 10).await.expect("timer sleep");
        releaser.join().expect("releaser join");
        driver.close().await.expect("driver close");
    });

    drop(gate);
    eng.close(2_000).expect("engine close");
    println!("custom_reactor_poll: LocalCqDriver pure-std smoke check passed.");
}
