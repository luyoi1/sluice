//! Runtime-agnostic cross-platform CompletionQueue drivers ([`CqDriver`] and
//! `!Send` [`LocalCqDriver`]) with heap-stable `OpSlot` slab, zero-spin `Drop`
//! cancellation, and zero mandatory third-party runtime dependencies.
//!
//! - **Unix (`#[cfg(unix)]`)**: uses `eventfd` (Linux) or self-pipe (macOS/BSD)
//!   registered once on the supplied [`CqReactor`] or [`LocalCqReactor`]. When
//!   the wake fd implements direct `poll_readable` (such as `TokioReactor` with
//!   `feature = "tokio"` and all [`crate::LocalWakeFd`] implementations), the
//!   drain loop performs zero `Box::pin` allocations per wakeup in steady state.
//! - **Non-Unix (`#[cfg(not(unix))]`)**: on Windows with `feature = "tokio"`
//!   inside a Tokio runtime, preserves the loopback `UdpSocket` IOCP wake path;
//!   otherwise uses the built-in pure-`std` `AsyncSignal` (Dekker `SeqCst`
//!   ordering, zero lost wakeups).

use core::ffi::c_void;
use core::future::Future;
use core::marker::PhantomData;
use core::pin::Pin;
use core::ptr;
use core::sync::atomic::{AtomicBool, AtomicU32, AtomicU64, AtomicU8, AtomicUsize, Ordering};
use core::task::{Context, Poll, Waker};
use std::io;
#[cfg(unix)]
use std::os::unix::io::{AsRawFd, RawFd};
use std::sync::{Arc, Mutex, Weak};

use sluice_sys::*;

use crate::error::{Result, SluiceError};
#[cfg(feature = "tokio")]
use crate::reactor::TokioReactor;
use crate::reactor::{CqReactor, LocalCqReactor, LocalTaskHandle, ReactorTaskHandle};
use crate::{
    ByteGate, CommitterInner, Engine, EngineInner, GateInner, GroupInner, LaneClass, LaneInner,
    Lease, OrderedCommitter, Permit, TaskGroup, TokenLane,
};

/* --------------------------------------------------------------------------
 * Pure-std AsyncSignal (Dekker SeqCst ordering, zero external crates)
 * -------------------------------------------------------------------------- */

/// Lightweight single-consumer async wakeup signal implemented purely with
/// `core::sync::atomic::AtomicBool` + `std::sync::Mutex<Option<Waker>>`.
///
/// Uses Dekker `SeqCst` ordering between `notify_one()` and `poll_notified()`
/// to guarantee zero lost wakeups across weak-memory architectures.
pub(crate) struct AsyncSignal {
    signaled: AtomicBool,
    waker: Mutex<Option<Waker>>,
}

impl AsyncSignal {
    pub(crate) fn new() -> Self {
        Self {
            signaled: AtomicBool::new(false),
            waker: Mutex::new(None),
        }
    }

    /// Signals a waiting task, invoking `Waker::wake` strictly outside the lock.
    pub(crate) fn notify_one(&self) {
        self.signaled.store(true, Ordering::SeqCst);
        let waker = {
            let mut guard = self.waker.lock().unwrap_or_else(|e| e.into_inner());
            guard.take()
        };
        if let Some(w) = waker {
            w.wake();
        }
    }

    /// Polls for a pending signal, registering `cx.waker()` under Dekker
    /// `SeqCst` ordering so concurrent `notify_one()` calls cannot be missed.
    pub(crate) fn poll_notified(&self, cx: &mut Context<'_>) -> Poll<()> {
        if self.signaled.swap(false, Ordering::SeqCst) {
            return Poll::Ready(());
        }
        {
            let mut guard = self.waker.lock().unwrap_or_else(|e| e.into_inner());
            *guard = Some(cx.waker().clone());
        }
        if self.signaled.swap(false, Ordering::SeqCst) {
            let mut guard = self.waker.lock().unwrap_or_else(|e| e.into_inner());
            *guard = None;
            return Poll::Ready(());
        }
        Poll::Pending
    }
}

/* --------------------------------------------------------------------------
 * Platform WakeTransport
 * -------------------------------------------------------------------------- */

#[cfg(unix)]
mod wake_impl {
    use super::*;

    // Minimal POSIX extern declarations (avoids adding `libc` dependency).
    extern "C" {
        fn read(fd: i32, buf: *mut c_void, count: usize) -> isize;
        fn write(fd: i32, buf: *const c_void, count: usize) -> isize;
        fn close(fd: i32) -> i32;
        #[cfg(target_os = "linux")]
        fn eventfd(initval: u32, flags: i32) -> i32;
        #[cfg(not(target_os = "linux"))]
        fn pipe(fds: *mut i32) -> i32;
        #[cfg(not(target_os = "linux"))]
        fn fcntl(fd: i32, cmd: i32, ...) -> i32;
    }

    #[cfg(target_os = "linux")]
    const EFD_NONBLOCK: i32 = 0o4000;
    #[cfg(target_os = "linux")]
    const EFD_CLOEXEC: i32 = 0o2000000;

    #[cfg(all(
        not(target_os = "linux"),
        any(
            target_os = "macos",
            target_os = "ios",
            target_os = "freebsd",
            target_os = "openbsd",
            target_os = "netbsd",
            target_os = "dragonfly"
        )
    ))]
    const O_NONBLOCK: i32 = 0x0004;

    #[cfg(not(any(
        target_os = "linux",
        target_os = "macos",
        target_os = "ios",
        target_os = "freebsd",
        target_os = "openbsd",
        target_os = "netbsd",
        target_os = "dragonfly"
    )))]
    compile_error!("Unsupported Unix target for O_NONBLOCK in cq_driver");

    pub(super) struct WakeTransport {
        rfd: RawFd,
        wfd: RawFd,
        notified: AtomicU8,
    }

    impl WakeTransport {
        pub(super) fn new() -> io::Result<Self> {
            #[cfg(target_os = "linux")]
            {
                let efd = unsafe { eventfd(0, EFD_NONBLOCK | EFD_CLOEXEC) };
                if efd < 0 {
                    return Err(io::Error::last_os_error());
                }
                Ok(Self {
                    rfd: efd,
                    wfd: efd,
                    notified: AtomicU8::new(0),
                })
            }
            #[cfg(not(target_os = "linux"))]
            {
                let mut fds = [0i32; 2];
                if unsafe { pipe(fds.as_mut_ptr()) } != 0 {
                    return Err(io::Error::last_os_error());
                }
                const F_GETFD: i32 = 1;
                const F_SETFD: i32 = 2;
                const F_GETFL: i32 = 3;
                const F_SETFL: i32 = 4;
                const FD_CLOEXEC: i32 = 1;
                for fd in fds {
                    unsafe {
                        let fd_fl = fcntl(fd, F_GETFD);
                        if fd_fl >= 0 {
                            let _ = fcntl(fd, F_SETFD, fd_fl | FD_CLOEXEC);
                        }
                        let fl = fcntl(fd, F_GETFL);
                        if fl < 0 || fcntl(fd, F_SETFL, fl | O_NONBLOCK) < 0 {
                            let err = io::Error::last_os_error();
                            let _ = close(fds[0]);
                            let _ = close(fds[1]);
                            return Err(err);
                        }
                    }
                }
                Ok(Self {
                    rfd: fds[0],
                    wfd: fds[1],
                    notified: AtomicU8::new(0),
                })
            }
        }

        /// Lock-free, alloc-free `IN_WAKE_FN`-safe wakeup callback.
        pub(super) unsafe extern "C" fn wake_fn(ctx: *mut c_void) {
            let this = &*(ctx as *const WakeTransport);
            if this.notified.swap(1, Ordering::SeqCst) == 0 {
                #[cfg(target_os = "linux")]
                {
                    let val: u64 = 1;
                    let _ = write(this.wfd, (&val as *const u64).cast::<c_void>(), 8);
                }
                #[cfg(not(target_os = "linux"))]
                {
                    let b: u8 = 1;
                    let _ = write(this.wfd, (&b as *const u8).cast::<c_void>(), 1);
                }
            }
        }

        pub(super) fn drain_fd(&self) {
            let mut buf = [0u8; 128];
            loop {
                let n = unsafe { read(self.rfd, buf.as_mut_ptr().cast::<c_void>(), buf.len()) };
                if n <= 0 {
                    break;
                }
                if (n as usize) < buf.len() {
                    break;
                }
            }
            let _ = self.notified.swap(0, Ordering::SeqCst);
        }
    }

    impl AsRawFd for WakeTransport {
        fn as_raw_fd(&self) -> RawFd {
            self.rfd
        }
    }

    impl Drop for WakeTransport {
        fn drop(&mut self) {
            unsafe {
                if self.wfd >= 0 && self.wfd != self.rfd {
                    let _ = close(self.wfd);
                }
                if self.rfd >= 0 {
                    let _ = close(self.rfd);
                }
            }
        }
    }
}

#[cfg(not(unix))]
mod wake_impl {
    use super::*;

    /// Non-Unix wake transport:
    /// - On Windows with `feature = "tokio"` inside an active Tokio runtime,
    ///   prefers a non-blocking loopback `UdpSocket` (bound to `127.0.0.1:0`
    ///   and self-connected) so `wake_fn` triggers IOCP via a 1-byte
    ///   non-blocking `send()` (`IN_WAKE_FN`-safe).
    /// - Otherwise (without `tokio` feature, outside a Tokio runtime, or if
    ///   loopback UDP is blocked), uses the pure-`std` `AsyncSignal` without
    ///   re-entering any Sluice C API or blocking stdio.
    pub(super) struct WakeTransport {
        #[cfg(all(windows, feature = "tokio"))]
        udp_tx: Option<std::net::UdpSocket>,
        pub(super) notify: AsyncSignal,
        pub(super) notified: AtomicU8,
    }

    #[cfg(all(windows, feature = "tokio"))]
    fn try_create_loopback_udp() -> io::Result<(std::net::UdpSocket, tokio::net::UdpSocket)> {
        if tokio::runtime::Handle::try_current().is_err() {
            return Err(io::Error::other("no active Tokio runtime"));
        }
        let tx = std::net::UdpSocket::bind("127.0.0.1:0")?;
        tx.set_nonblocking(true)?;
        let addr = tx.local_addr()?;
        tx.connect(addr)?;
        let rx_std = tx.try_clone()?;
        rx_std.set_nonblocking(true)?;
        let rx_tokio = tokio::net::UdpSocket::from_std(rx_std)?;
        Ok((tx, rx_tokio))
    }

    impl WakeTransport {
        #[cfg(all(windows, feature = "tokio"))]
        pub(super) fn new(try_udp: bool) -> io::Result<(Self, Option<tokio::net::UdpSocket>)> {
            if try_udp {
                if let Ok((tx, rx)) = try_create_loopback_udp() {
                    return Ok((
                        Self {
                            udp_tx: Some(tx),
                            notify: AsyncSignal::new(),
                            notified: AtomicU8::new(0),
                        },
                        Some(rx),
                    ));
                }
            }
            Ok((
                Self {
                    udp_tx: None,
                    notify: AsyncSignal::new(),
                    notified: AtomicU8::new(0),
                },
                None,
            ))
        }

        #[cfg(not(all(windows, feature = "tokio")))]
        pub(super) fn new(_try_udp: bool) -> io::Result<(Self, Option<()>)> {
            Ok((
                Self {
                    notify: AsyncSignal::new(),
                    notified: AtomicU8::new(0),
                },
                None,
            ))
        }

        /// Unwind-guarded `CompletionQueue` wake callback for non-Unix targets.
        /// Uses `Ordering::SeqCst` paired with `clear_notified()` to uphold the
        /// Dekker coalescing fence on weak-memory targets (e.g. Windows ARM64).
        pub(super) unsafe extern "C" fn wake_fn(ctx: *mut c_void) {
            let res = std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| {
                let this = &*(ctx as *const WakeTransport);
                if this.notified.swap(1, Ordering::SeqCst) == 0 {
                    #[cfg(all(windows, feature = "tokio"))]
                    if let Some(ref sock) = this.udp_tx {
                        let _ = sock.send(&[1u8]);
                        return;
                    }
                    this.notify.notify_one();
                }
            }));
            if res.is_err() {
                std::process::abort();
            }
        }

        #[inline]
        pub(super) fn clear_notified(&self) {
            let _ = self.notified.swap(0, Ordering::SeqCst);
        }
    }
}

use wake_impl::WakeTransport;

/* --------------------------------------------------------------------------
 * Pre-allocated heap-stable OpSlot slab
 * -------------------------------------------------------------------------- */
#[derive(Clone, Copy)]
pub(crate) enum SlotResult {
    Gate {
        ec: slc_err_t,
        lease: slc_lease_token_t,
    },
    Lane {
        ec: slc_err_t,
        permit_token: slc_permit_token_t,
        permit_id: u32,
    },
    Timer {
        ec: slc_err_t,
    },
    WindowWatch {
        ec: slc_err_t,
    },
    GroupDrained {
        ec: slc_err_t,
    },
}

pub(crate) enum SlotCleanup {
    None,
    #[allow(dead_code)]
    Gate(Arc<GateInner>, Option<Arc<GroupInner>>),
    #[allow(dead_code)]
    Lane(Arc<LaneInner>, Option<Arc<GroupInner>>),
    #[allow(dead_code)]
    Timer(Arc<EngineInner>),
    CommitterWatch {
        committer: Arc<CommitterInner>,
        token: slc_window_watch_token_t,
    },
    #[allow(dead_code)]
    GroupDrained(Arc<GroupInner>),
}

pub(crate) struct OpSlot {
    // Raw heap allocations to avoid `Box` `noalias` UB while C holds pointers
    // into `slc_op_storage_t` / `slc_cq_node_t`. Freed strictly in `OpSlot::drop`.
    storage: *mut slc_op_storage_t,
    cq_node: *mut slc_cq_node_t,
    pub(crate) op: slc_op_t,
    pub(crate) generation: u32,
    pub(crate) in_use: bool,
    pub(crate) abandoned: bool,
    cq_done: bool,
    cancelling: bool,
    pub(crate) waker: Option<Waker>,
    pub(crate) result: Option<SlotResult>,
    cleanup: SlotCleanup,
}

unsafe impl Send for OpSlot {}

impl Drop for OpSlot {
    fn drop(&mut self) {
        if !self.storage.is_null() {
            unsafe {
                drop(Box::from_raw(self.storage));
            }
            self.storage = ptr::null_mut();
        }
        if !self.cq_node.is_null() {
            unsafe {
                drop(Box::from_raw(self.cq_node));
            }
            self.cq_node = ptr::null_mut();
        }
    }
}

impl OpSlot {
    fn new() -> Self {
        let cq_node = Box::into_raw(Box::new(unsafe { core::mem::zeroed::<slc_cq_node_t>() }));
        unsafe {
            let rc = slc_cq_node_init(cq_node, core::mem::size_of::<slc_cq_node_t>());
            assert_eq!(rc, SLC_OK, "slc_cq_node_init failed");
        }
        Self {
            storage: Box::into_raw(Box::new(slc_op_storage_t { opaque: [0; 32] })),
            cq_node,
            op: ptr::null_mut(),
            generation: 1,
            in_use: false,
            abandoned: false,
            cq_done: false,
            cancelling: false,
            waker: None,
            result: None,
            cleanup: SlotCleanup::None,
        }
    }

    #[inline]
    pub(crate) fn encode_tag(idx: usize, generation: u32) -> u64 {
        ((generation as u64) << 32) | (idx as u64 & 0xFFFF_FFFF)
    }

    #[inline]
    fn decode_tag(tag: u64) -> (usize, u32) {
        ((tag & 0xFFFF_FFFF) as usize, (tag >> 32) as u32)
    }

    #[inline]
    fn reset_and_bump_gen(&mut self) {
        self.in_use = false;
        self.abandoned = false;
        self.cq_done = false;
        self.cancelling = false;
        self.op = ptr::null_mut();
        self.waker = None;
        self.result = None;
        self.cleanup = SlotCleanup::None;
        let next = self.generation.wrapping_add(1);
        self.generation = if next == 0 { 1 } else { next };
    }
}

const FREE_EMPTY: u32 = u32::MAX;
const SLOT_STATE_FREE: u8 = 0;
const SLOT_STATE_ARMED: u8 = 1;
const SLOT_STATE_READY: u8 = 2;

/// Cache-line isolated per-slot container eliminating global slab mutex
/// contention across worker threads.
#[repr(align(64))]
struct PaddedSlot {
    next_free: AtomicU32,
    state: AtomicU8,
    inner: Mutex<OpSlot>,
}

impl PaddedSlot {
    fn new(next_free: u32) -> Self {
        Self {
            next_free: AtomicU32::new(next_free),
            state: AtomicU8::new(SLOT_STATE_FREE),
            inner: Mutex::new(OpSlot::new()),
        }
    }
}

pub(crate) struct CqSlabInner {
    pub(crate) cq: slc_cq_t,
    // Kept alive until after slc_cq_destroy() returns (Lifetime C).
    // Shared with drain_task so the fd stays valid with no reference cycle.
    wake: Arc<WakeTransport>,
    shutdown: Arc<AsyncSignal>,
    // Serializes all calls to slc_cq_drain (single-consumer C contract) and
    // retains reusable scratch buffers across drains to avoid per-drain
    // heap allocations.
    drain_mu: Mutex<DrainScratch>,
    // Lock-free ABA-safe tagged Treiber stack `(tag: u32 << 32) | idx: u32`.
    free_head: AtomicU64,
    free_count: AtomicUsize,
    slots: Box<[PaddedSlot]>,
    pub(crate) closing: AtomicBool,
}

unsafe impl Send for CqSlabInner {}
unsafe impl Sync for CqSlabInner {}

impl CqSlabInner {
    #[inline]
    fn pack_free_head(tag: u32, idx: u32) -> u64 {
        ((tag as u64) << 32) | (idx as u64)
    }

    #[inline]
    fn unpack_free_head(head: u64) -> (u32, u32) {
        ((head >> 32) as u32, (head & 0xFFFF_FFFF) as u32)
    }

    fn new_slots(capacity: usize) -> (Box<[PaddedSlot]>, u64) {
        let cap = capacity.clamp(1, (u32::MAX - 1) as usize);
        let mut slots = Vec::with_capacity(cap);
        for i in 0..cap {
            let next = if i + 1 < cap { (i + 1) as u32 } else { FREE_EMPTY };
            slots.push(PaddedSlot::new(next));
        }
        (slots.into_boxed_slice(), Self::pack_free_head(1, 0))
    }

    /// Lock-free ABA-safe pop from the Treiber freelist.
    fn pop_free(&self) -> Option<usize> {
        let mut head = self.free_head.load(Ordering::Acquire);
        loop {
            let (tag, idx) = Self::unpack_free_head(head);
            if idx == FREE_EMPTY {
                return None;
            }
            let next = self.slots[idx as usize].next_free.load(Ordering::Relaxed);
            let next_head = Self::pack_free_head(tag.wrapping_add(1), next);
            match self.free_head.compare_exchange_weak(
                head,
                next_head,
                Ordering::AcqRel,
                Ordering::Acquire,
            ) {
                Ok(_) => {
                    self.free_count.fetch_sub(1, Ordering::Relaxed);
                    return Some(idx as usize);
                }
                Err(actual) => head = actual,
            }
        }
    }

    /// Lock-free ABA-safe push onto the Treiber freelist.
    /// Caller MUST have already reset the slot and dropped its per-slot mutex.
    fn push_free(&self, idx: usize) {
        let idx32 = idx as u32;
        let mut head = self.free_head.load(Ordering::Relaxed);
        loop {
            let (tag, cur) = Self::unpack_free_head(head);
            self.slots[idx].next_free.store(cur, Ordering::Relaxed);
            let next_head = Self::pack_free_head(tag.wrapping_add(1), idx32);
            match self.free_head.compare_exchange_weak(
                head,
                next_head,
                Ordering::Release,
                Ordering::Relaxed,
            ) {
                Ok(_) => {
                    self.free_count.fetch_add(1, Ordering::Relaxed);
                    return;
                }
                Err(actual) => head = actual,
            }
        }
    }

    /// Allocates a slot lock-free, initializes it under its per-slot mutex, and
    /// registers `waker` while checking `closing` to prevent close races.
    pub(crate) fn alloc_slot(
        &self,
        cleanup: SlotCleanup,
        waker: &Waker,
    ) -> core::result::Result<(usize, u32, *mut slc_op_storage_t, *mut slc_cq_node_t), slc_err_t>
    {
        if self.closing.load(Ordering::Acquire) {
            return Err(SLC_ERR_ENGINE_CLOSING);
        }
        let Some(idx) = self.pop_free() else {
            return Err(SLC_ERR_OVERLOADED);
        };
        let res = {
            let mut slot = self.slots[idx]
                .inner
                .lock()
                .unwrap_or_else(|e| e.into_inner());
            if self.closing.load(Ordering::Acquire) {
                Err(SLC_ERR_ENGINE_CLOSING)
            } else {
                slot.in_use = true;
                slot.abandoned = false;
                slot.cq_done = false;
                slot.cancelling = false;
                slot.op = ptr::null_mut();
                slot.waker = Some(waker.clone());
                slot.result = None;
                slot.cleanup = cleanup;
                self.slots[idx]
                    .state
                    .store(SLOT_STATE_ARMED, Ordering::Release);
                Ok((idx, slot.generation, slot.storage, slot.cq_node))
            }
        };
        if res.is_err() {
            self.push_free(idx);
        }
        res
    }

    /// Resets `slots[idx]`, bumps its generation, and returns it to the lock-free freelist.
    pub(crate) fn release_slot(&self, idx: usize) {
        {
            let mut slot = self.slots[idx]
                .inner
                .lock()
                .unwrap_or_else(|e| e.into_inner());
            slot.reset_and_bump_gen();
            self.slots[idx]
                .state
                .store(SLOT_STATE_FREE, Ordering::Release);
        }
        self.push_free(idx);
    }

    /// Polls an already-armed slot using only its cache-line-isolated per-slot lock.
    pub(crate) fn poll_slot(
        &self,
        idx: usize,
        gen: u32,
        cx: &Context<'_>,
    ) -> Poll<core::result::Result<SlotResult, slc_err_t>> {
        let mut need_cancel_for_close = false;
        let mut push_back = false;
        let outcome = {
            let mut slot = self.slots[idx]
                .inner
                .lock()
                .unwrap_or_else(|e| e.into_inner());
            if slot.in_use && slot.generation == gen {
                if let Some(res) = slot.result.take() {
                    slot.reset_and_bump_gen();
                    self.slots[idx]
                        .state
                        .store(SLOT_STATE_FREE, Ordering::Release);
                    push_back = true;
                    Some(Ok(res))
                } else if slot.abandoned {
                    Some(Err(SLC_ERR_ENGINE_CLOSING))
                } else if self.closing.load(Ordering::Acquire) {
                    need_cancel_for_close = true;
                    Some(Err(SLC_ERR_ENGINE_CLOSING))
                } else {
                    slot.waker = Some(cx.waker().clone());
                    return Poll::Pending;
                }
            } else {
                Some(Err(SLC_ERR_ENGINE_CLOSING))
            }
        };
        if push_back {
            self.push_free(idx);
        }
        if need_cancel_for_close {
            self.abandon_and_cancel(idx, gen);
        }
        Poll::Ready(outcome.unwrap())
    }

    /// Records `op_or_null` / `watch_token_or_zero` after `SLC_PENDING` and checks
    /// whether the CQ drain already completed or driver closed concurrently.
    pub(crate) fn finish_pending_submit(
        &self,
        idx: usize,
        gen: u32,
        op_or_null: slc_op_t,
        watch_token_or_zero: slc_window_watch_token_t,
    ) -> Option<core::result::Result<SlotResult, slc_err_t>> {
        let mut need_cancel_for_close = false;
        let mut push_back = false;
        let outcome = {
            let mut slot = self.slots[idx]
                .inner
                .lock()
                .unwrap_or_else(|e| e.into_inner());
            if slot.in_use && slot.generation == gen {
                if !op_or_null.is_null() {
                    slot.op = op_or_null;
                }
                if watch_token_or_zero != 0 {
                    if let SlotCleanup::CommitterWatch {
                        token: ref mut slot_tok,
                        ..
                    } = slot.cleanup
                    {
                        *slot_tok = watch_token_or_zero;
                    }
                }
                if let Some(res) = slot.result.take() {
                    slot.reset_and_bump_gen();
                    self.slots[idx]
                        .state
                        .store(SLOT_STATE_FREE, Ordering::Release);
                    push_back = true;
                    Some(Ok(res))
                } else if slot.abandoned || self.closing.load(Ordering::Acquire) {
                    need_cancel_for_close = true;
                    Some(Err(SLC_ERR_ENGINE_CLOSING))
                } else {
                    None
                }
            } else {
                Some(Err(SLC_ERR_ENGINE_CLOSING))
            }
        };
        if push_back {
            self.push_free(idx);
        }
        if need_cancel_for_close {
            self.abandon_and_cancel(idx, gen);
        }
        outcome
    }

    fn stats(&self) -> Result<slc_cq_stats_t> {
        let mut s = slc_cq_stats_t {
            struct_size: core::mem::size_of::<slc_cq_stats_t>() as u32,
            abi_version: SLC_CQ_STATS_ABI_VERSION,
            ..Default::default()
        };
        let rc = unsafe { slc_cq_get_stats(self.cq, &mut s) };
        if rc == SLC_OK {
            Ok(s)
        } else {
            Err(SluiceError::new(rc))
        }
    }

    /// Cancels all active slots, wakes waiters, closes the CQ, and notifies the
    /// drain task to exit cleanly.
    fn begin_close(&self) {
        let mut to_cancel_ops: Vec<(usize, u32, slc_op_t)> = Vec::new();
        let mut to_cancel_watches: Vec<(usize, u32, Arc<CommitterInner>, slc_window_watch_token_t)> =
            Vec::new();
        let mut wakers_to_wake: Vec<Waker> = Vec::new();
        self.closing.store(true, Ordering::Release);
        for (idx, pslot) in self.slots.iter().enumerate() {
            let mut slot = pslot.inner.lock().unwrap_or_else(|e| e.into_inner());
            if !slot.in_use {
                continue;
            }
            if let Some(w) = slot.waker.take() {
                wakers_to_wake.push(w);
            }
            if !slot.cq_done {
                slot.abandoned = true;
                if !slot.cancelling {
                    if !slot.op.is_null() {
                        slot.cancelling = true;
                        to_cancel_ops.push((idx, slot.generation, slot.op));
                    } else {
                        let watch_info = match slot.cleanup {
                            SlotCleanup::CommitterWatch {
                                ref committer,
                                token,
                            } if token != 0 => Some((Arc::clone(committer), token)),
                            _ => None,
                        };
                        if let Some((committer, token)) = watch_info {
                            slot.cancelling = true;
                            to_cancel_watches.push((idx, slot.generation, committer, token));
                        }
                    }
                }
            }
        }
        for w in wakers_to_wake {
            w.wake();
        }
        for (_, _, op) in &to_cancel_ops {
            unsafe {
                let _ = slc_op_cancel(*op);
            }
        }
        let mut watch_results: Vec<(usize, u32, bool)> = Vec::with_capacity(to_cancel_watches.len());
        for (idx, gen, committer, token) in to_cancel_watches {
            let mut cancelled = false;
            let rc = unsafe {
                slc_committer_cancel_window_watch(committer.raw, token, &mut cancelled)
            };
            watch_results.push((idx, gen, rc == SLC_OK && cancelled));
        }
        for (idx, gen, _) in to_cancel_ops {
            if idx < self.slots.len() {
                let mut push_back = false;
                {
                    let mut slot = self.slots[idx]
                        .inner
                        .lock()
                        .unwrap_or_else(|e| e.into_inner());
                    if slot.in_use && slot.generation == gen {
                        slot.cancelling = false;
                        if slot.cq_done {
                            slot.reset_and_bump_gen();
                            self.slots[idx]
                                .state
                                .store(SLOT_STATE_FREE, Ordering::Release);
                            push_back = true;
                        }
                    }
                }
                if push_back {
                    self.push_free(idx);
                }
            }
        }
        for (idx, gen, cancelled) in watch_results {
            if idx < self.slots.len() {
                let mut push_back = false;
                {
                    let mut slot = self.slots[idx]
                        .inner
                        .lock()
                        .unwrap_or_else(|e| e.into_inner());
                    if slot.in_use && slot.generation == gen {
                        slot.cancelling = false;
                        if cancelled || slot.cq_done {
                            slot.reset_and_bump_gen();
                            self.slots[idx]
                                .state
                                .store(SLOT_STATE_FREE, Ordering::Release);
                            push_back = true;
                        }
                    }
                }
                if push_back {
                    self.push_free(idx);
                }
            }
        }
        unsafe {
            let _ = slc_cq_close(self.cq);
        }
        self.shutdown.notify_one();
    }

    fn notify_drop(&self) {
        self.closing.store(true, Ordering::Release);
        let mut wakers_to_wake: Vec<Waker> = Vec::new();
        for pslot in self.slots.iter() {
            let mut slot = pslot.inner.lock().unwrap_or_else(|e| e.into_inner());
            if slot.in_use {
                if let Some(w) = slot.waker.take() {
                    wakers_to_wake.push(w);
                }
            }
        }
        for w in wakers_to_wake {
            w.wake();
        }
        self.shutdown.notify_one();
    }
}

impl Drop for CqSlabInner {
    fn drop(&mut self) {
        if self.cq.is_null() {
            return;
        }
        unsafe {
            let _ = slc_cq_close(self.cq);
        }
        let mut cancelled_op_indices: Vec<usize> = Vec::new();
        let mut to_cancel_ops: Vec<slc_op_t> = Vec::new();
        let mut to_cancel_watches: Vec<(usize, Arc<CommitterInner>, slc_window_watch_token_t)> =
            Vec::new();
        for (idx, pslot) in self.slots.iter_mut().enumerate() {
            let slot = pslot.inner.get_mut().unwrap_or_else(|e| e.into_inner());
            if slot.in_use && !slot.cq_done {
                slot.abandoned = true;
                slot.waker = None;
                if !slot.op.is_null() && !slot.cancelling {
                    slot.cancelling = true;
                    cancelled_op_indices.push(idx);
                    to_cancel_ops.push(slot.op);
                } else if let SlotCleanup::CommitterWatch {
                    ref committer,
                    token,
                } = slot.cleanup
                {
                    if token != 0 && !slot.cancelling {
                        slot.cancelling = true;
                        to_cancel_watches.push((idx, Arc::clone(committer), token));
                    }
                }
            }
        }
        for op in to_cancel_ops {
            unsafe {
                let _ = slc_op_cancel(op);
            }
        }
        let mut watch_results: Vec<(usize, bool)> = Vec::with_capacity(to_cancel_watches.len());
        for (idx, committer, token) in to_cancel_watches {
            let mut cancelled = false;
            let rc = unsafe {
                slc_committer_cancel_window_watch(committer.raw, token, &mut cancelled)
            };
            watch_results.push((idx, rc == SLC_OK && cancelled));
        }
        for idx in cancelled_op_indices {
            if idx < self.slots.len() {
                let mut push_back = false;
                {
                    let slot = self.slots[idx]
                        .inner
                        .get_mut()
                        .unwrap_or_else(|e| e.into_inner());
                    if slot.in_use {
                        slot.cancelling = false;
                        if slot.cq_done {
                            slot.reset_and_bump_gen();
                            self.slots[idx]
                                .state
                                .store(SLOT_STATE_FREE, Ordering::Release);
                            push_back = true;
                        }
                    }
                }
                if push_back {
                    self.push_free(idx);
                }
            }
        }
        for (idx, cancelled) in watch_results {
            if idx < self.slots.len() {
                let mut push_back = false;
                {
                    let slot = self.slots[idx]
                        .inner
                        .get_mut()
                        .unwrap_or_else(|e| e.into_inner());
                    if slot.in_use {
                        slot.cancelling = false;
                        if cancelled || slot.cq_done {
                            slot.reset_and_bump_gen();
                            self.slots[idx]
                                .state
                                .store(SLOT_STATE_FREE, Ordering::Release);
                            push_back = true;
                        }
                    }
                }
                if push_back {
                    self.push_free(idx);
                }
            }
        }
        const MAX_DESTROY_RETRIES: u32 = 5_128; // 64 spins + 64 yields + ~5s sleep
        let mut spins = 0u32;
        let rc = loop {
            let _ = self.drain_events();
            let rc = unsafe { slc_cq_destroy(self.cq) };
            match rc {
                SLC_OK | SLC_ERR_FORK_POISONED => {
                    self.cq = ptr::null_mut();
                    break rc;
                }
                SLC_ERR_BUSY if spins < MAX_DESTROY_RETRIES => {
                    if spins < 64 {
                        core::hint::spin_loop();
                    } else if spins < 128 {
                        std::thread::yield_now();
                    } else {
                        std::thread::sleep(std::time::Duration::from_millis(1));
                    }
                    spins += 1;
                }
                other => break other,
            }
        };
        if rc != SLC_OK && rc != SLC_ERR_FORK_POISONED {
            core::mem::forget(Arc::clone(&self.wake));
            for pslot in self.slots.iter_mut() {
                let slot = pslot.inner.get_mut().unwrap_or_else(|e| e.into_inner());
                if slot.in_use {
                    slot.storage = ptr::null_mut();
                    slot.cq_node = ptr::null_mut();
                }
            }
        }
    }
}

#[derive(Default)]
struct DrainScratch {
    wakers: Vec<Waker>,
    gate_releases: Vec<(Arc<GateInner>, slc_lease_token_t)>,
    lane_releases: Vec<(Arc<LaneInner>, slc_permit_token_t)>,
}

impl CqSlabInner {
    fn drain_events(&self) -> usize {
        self.drain_events_inner(false)
    }

    fn drain_events_inner(&self, retry_transient_empty: bool) -> usize {
        const MAX_TRANSIENT_EMPTY_RETRIES: u32 = 64;
        let mut drain_guard = self.drain_mu.lock().unwrap_or_else(|e| e.into_inner());
        let scratch = &mut *drain_guard;
        scratch.wakers.clear();
        scratch.gate_releases.clear();
        scratch.lane_releases.clear();

        let mut evs = [slc_cq_event_t {
            kind: 0,
            op_ec: 0,
            leaf_rc: 0,
            reserved: 0,
            lease: 0,
            user_ctx: ptr::null_mut(),
            user_tag: 0,
        }; 64];
        let mut total = 0usize;
        let mut transient_retries = 0u32;
        loop {
            let mut flags: u32 = 0;
            let n = unsafe { slc_cq_drain(self.cq, evs.as_mut_ptr(), evs.len(), &mut flags) };
            let mut released_any = false;
            if n > 0 {
                total += n;
                for ev in &evs[..n] {
                    let (idx, gen) = OpSlot::decode_tag(ev.user_tag);
                    if idx < self.slots.len() {
                        let mut push_back = false;
                        {
                            let mut slot = self.slots[idx]
                                .inner
                                .lock()
                                .unwrap_or_else(|e| e.into_inner());
                            if slot.in_use && slot.generation == gen {
                                slot.cq_done = true;
                                if slot.abandoned {
                                    match core::mem::replace(&mut slot.cleanup, SlotCleanup::None) {
                                        SlotCleanup::Gate(g, _)
                                            if ev.kind == SLC_CQ_EVENT_GATE
                                                && ev.op_ec == SLC_OK
                                                && ev.lease != 0 =>
                                        {
                                            scratch.gate_releases.push((g, ev.lease));
                                        }
                                        SlotCleanup::Lane(l, _)
                                            if ev.kind == SLC_CQ_EVENT_LANE_PERMIT
                                                && ev.op_ec == SLC_OK =>
                                        {
                                            let mut permit = slc_lane_permit_t {
                                                token: 0,
                                                permit_id: 0,
                                                reserved0: 0,
                                                permit_ctx: ptr::null_mut(),
                                            };
                                            if unsafe {
                                                slc_cq_event_extract_permit(ev, &mut permit)
                                            } == SLC_OK
                                                && permit.token != 0
                                            {
                                                scratch.lane_releases.push((l, permit.token));
                                            }
                                        }
                                        _ => {}
                                    }
                                    if !slot.cancelling {
                                        slot.reset_and_bump_gen();
                                        self.slots[idx]
                                            .state
                                            .store(SLOT_STATE_FREE, Ordering::Release);
                                        push_back = true;
                                    }
                                } else {
                                    let res = match ev.kind {
                                        SLC_CQ_EVENT_GATE => SlotResult::Gate {
                                            ec: ev.op_ec,
                                            lease: ev.lease,
                                        },
                                        SLC_CQ_EVENT_LANE_PERMIT => {
                                            let mut permit = slc_lane_permit_t {
                                                token: 0,
                                                permit_id: 0,
                                                reserved0: 0,
                                                permit_ctx: ptr::null_mut(),
                                            };
                                            if ev.op_ec == SLC_OK
                                                && unsafe {
                                                    slc_cq_event_extract_permit(ev, &mut permit)
                                                } == SLC_OK
                                            {
                                                SlotResult::Lane {
                                                    ec: SLC_OK,
                                                    permit_token: permit.token,
                                                    permit_id: permit.permit_id,
                                                }
                                            } else {
                                                SlotResult::Lane {
                                                    ec: ev.op_ec,
                                                    permit_token: 0,
                                                    permit_id: 0,
                                                }
                                            }
                                        }
                                        SLC_CQ_EVENT_COMMITTER_WINDOW => {
                                            SlotResult::WindowWatch { ec: ev.op_ec }
                                        }
                                        SLC_CQ_EVENT_GROUP_DRAINED => {
                                            SlotResult::GroupDrained { ec: ev.op_ec }
                                        }
                                        _ => SlotResult::Timer { ec: ev.op_ec },
                                    };
                                    slot.result = Some(res);
                                    self.slots[idx]
                                        .state
                                        .store(SLOT_STATE_READY, Ordering::Release);
                                    if let Some(w) = slot.waker.take() {
                                        scratch.wakers.push(w);
                                    }
                                }
                            }
                        }
                        if push_back {
                            self.push_free(idx);
                        }
                    }
                }

                released_any =
                    !scratch.gate_releases.is_empty() || !scratch.lane_releases.is_empty();
                for (g, tok) in scratch.gate_releases.drain(..) {
                    unsafe {
                        let _ = slc_gate_release(g.raw, tok);
                    }
                }
                for (l, tok) in scratch.lane_releases.drain(..) {
                    unsafe {
                        let _ = slc_lane_release_permit(l.raw, tok);
                    }
                }
                for w in scratch.wakers.drain(..) {
                    w.wake();
                }
            }
            if (flags & SLC_CQ_FLAG_MORE) != 0 || released_any {
                transient_retries = 0;
                continue;
            }
            if retry_transient_empty
                && (flags & SLC_CQ_FLAG_TRANSIENT_EMPTY) != 0
                && transient_retries < MAX_TRANSIENT_EMPTY_RETRIES
            {
                if transient_retries < 32 {
                    core::hint::spin_loop();
                } else {
                    std::thread::yield_now();
                }
                transient_retries += 1;
                continue;
            }
            break;
        }
        total
    }

    /// Cancels an abandoned slot safely using only its per-slot lock.
    pub(crate) fn abandon_and_cancel(&self, idx: usize, gen: u32) {
        if idx >= self.slots.len() {
            return;
        }
        let mut gate_release: Option<(Arc<GateInner>, slc_lease_token_t)> = None;
        let mut lane_release: Option<(Arc<LaneInner>, slc_permit_token_t)> = None;
        let mut watch_to_cancel: Option<(Arc<CommitterInner>, slc_window_watch_token_t)> = None;
        let op_to_cancel: slc_op_t;
        let mut push_back = false;

        {
            let mut slot = self.slots[idx]
                .inner
                .lock()
                .unwrap_or_else(|e| e.into_inner());
            if !slot.in_use || slot.generation != gen {
                return;
            }
            slot.abandoned = true;
            slot.waker = None;

            if let Some(res) = slot.result.take() {
                slot.cq_done = true;
                let cleanup = core::mem::replace(&mut slot.cleanup, SlotCleanup::None);
                match (res, cleanup) {
                    (SlotResult::Gate { ec: SLC_OK, lease }, SlotCleanup::Gate(g, _))
                        if lease != 0 =>
                    {
                        gate_release = Some((g, lease));
                    }
                    (
                        SlotResult::Lane {
                            ec: SLC_OK,
                            permit_token,
                            ..
                        },
                        SlotCleanup::Lane(l, _),
                    ) if permit_token != 0 => {
                        lane_release = Some((l, permit_token));
                    }
                    _ => {}
                }
                if !slot.cancelling {
                    slot.reset_and_bump_gen();
                    self.slots[idx]
                        .state
                        .store(SLOT_STATE_FREE, Ordering::Release);
                    push_back = true;
                }
                op_to_cancel = ptr::null_mut();
            } else if slot.cq_done {
                if !slot.cancelling {
                    slot.reset_and_bump_gen();
                    self.slots[idx]
                        .state
                        .store(SLOT_STATE_FREE, Ordering::Release);
                    push_back = true;
                }
                op_to_cancel = ptr::null_mut();
            } else if !slot.op.is_null() && !slot.cancelling {
                slot.cancelling = true;
                op_to_cancel = slot.op;
            } else {
                let watch_info = match slot.cleanup {
                    SlotCleanup::CommitterWatch {
                        ref committer,
                        token,
                    } if token != 0 && !slot.cancelling => Some((Arc::clone(committer), token)),
                    _ => None,
                };
                if let Some((committer, token)) = watch_info {
                    slot.cancelling = true;
                    watch_to_cancel = Some((committer, token));
                }
                op_to_cancel = ptr::null_mut();
            }
        }
        if push_back {
            self.push_free(idx);
        }

        if let Some((g, tok)) = gate_release {
            unsafe {
                let _ = slc_gate_release(g.raw, tok);
            }
        }
        if let Some((l, tok)) = lane_release {
            unsafe {
                let _ = slc_lane_release_permit(l.raw, tok);
            }
        }
        if !op_to_cancel.is_null() {
            unsafe {
                let _ = slc_op_cancel(op_to_cancel);
            }
            let mut push_after_cancel = false;
            {
                let mut slot = self.slots[idx]
                    .inner
                    .lock()
                    .unwrap_or_else(|e| e.into_inner());
                if slot.in_use && slot.generation == gen {
                    slot.cancelling = false;
                    if slot.cq_done {
                        slot.reset_and_bump_gen();
                        self.slots[idx]
                            .state
                            .store(SLOT_STATE_FREE, Ordering::Release);
                        push_after_cancel = true;
                    }
                }
            }
            if push_after_cancel {
                self.push_free(idx);
            }
        }
        if let Some((committer, token)) = watch_to_cancel {
            let mut cancelled = false;
            let rc = unsafe {
                slc_committer_cancel_window_watch(committer.raw, token, &mut cancelled)
            };
            let disarmed = rc == SLC_OK && cancelled;
            let mut push_after_watch = false;
            {
                let mut slot = self.slots[idx]
                    .inner
                    .lock()
                    .unwrap_or_else(|e| e.into_inner());
                if slot.in_use && slot.generation == gen {
                    slot.cancelling = false;
                    if disarmed || slot.cq_done {
                        slot.reset_and_bump_gen();
                        self.slots[idx]
                            .state
                            .store(SLOT_STATE_FREE, Ordering::Release);
                        push_after_watch = true;
                    }
                }
            }
            if push_after_watch {
                self.push_free(idx);
            }
        }
    }
}

/* --------------------------------------------------------------------------
 * Shared slab creation helper
 * -------------------------------------------------------------------------- */

enum DrainWake {
    Shutdown,
    Ready(io::Result<()>),
}

#[cfg(unix)]
fn create_slab_inner(
    slot_capacity: usize,
) -> Result<(Arc<CqSlabInner>, Arc<WakeTransport>, Arc<AsyncSignal>)> {
    let cap = slot_capacity.max(1);
    let wake =
        Arc::new(WakeTransport::new().map_err(|_| SluiceError::new(SLC_ERR_INTERNAL))?);
    let wake_ptr = Arc::as_ptr(&wake) as *mut WakeTransport as *mut c_void;

    let mut opts = unsafe { core::mem::zeroed::<slc_cq_options_t>() };
    let rc = unsafe { slc_cq_options_init(&mut opts, core::mem::size_of_val(&opts)) };
    if rc != SLC_OK {
        return Err(SluiceError::new(rc));
    }
    opts.wake_fn = Some(WakeTransport::wake_fn);
    opts.wake_ctx = wake_ptr;

    let mut cq: slc_cq_t = ptr::null_mut();
    let rc = unsafe { slc_cq_create(&opts, &mut cq) };
    if rc != SLC_OK {
        return Err(SluiceError::new(rc));
    }

    let shutdown = Arc::new(AsyncSignal::new());
    let (slots, initial_free_head) = CqSlabInner::new_slots(cap);
    let slot_len = slots.len();
    let inner = Arc::new(CqSlabInner {
        cq,
        wake: Arc::clone(&wake),
        shutdown: Arc::clone(&shutdown),
        drain_mu: Mutex::new(DrainScratch::default()),
        free_head: AtomicU64::new(initial_free_head),
        free_count: AtomicUsize::new(slot_len),
        slots,
        closing: AtomicBool::new(false),
    });
    Ok((inner, wake, shutdown))
}

#[cfg(not(unix))]
#[cfg(all(windows, feature = "tokio"))]
type NonUnixRx = Option<tokio::net::UdpSocket>;
#[cfg(not(unix))]
#[cfg(not(all(windows, feature = "tokio")))]
type NonUnixRx = Option<()>;

#[cfg(not(unix))]
type NonUnixSlabInit = (
    Arc<CqSlabInner>,
    Arc<WakeTransport>,
    Arc<AsyncSignal>,
    NonUnixRx,
);

#[cfg(not(unix))]
fn create_slab_inner(slot_capacity: usize, try_udp: bool) -> Result<NonUnixSlabInit> {
    let cap = slot_capacity.max(1);
    let (wt, rx) = WakeTransport::new(try_udp).map_err(|_| SluiceError::new(SLC_ERR_INTERNAL))?;
    let wake = Arc::new(wt);
    let wake_ptr = Arc::as_ptr(&wake) as *mut WakeTransport as *mut c_void;

    let mut opts = unsafe { core::mem::zeroed::<slc_cq_options_t>() };
    let rc = unsafe { slc_cq_options_init(&mut opts, core::mem::size_of_val(&opts)) };
    if rc != SLC_OK {
        return Err(SluiceError::new(rc));
    }
    opts.wake_fn = Some(WakeTransport::wake_fn);
    opts.wake_ctx = wake_ptr;

    let mut cq: slc_cq_t = ptr::null_mut();
    let rc = unsafe { slc_cq_create(&opts, &mut cq) };
    if rc != SLC_OK {
        return Err(SluiceError::new(rc));
    }

    let shutdown = Arc::new(AsyncSignal::new());
    let (slots, initial_free_head) = CqSlabInner::new_slots(cap);
    let slot_len = slots.len();
    let inner = Arc::new(CqSlabInner {
        cq,
        wake: Arc::clone(&wake),
        shutdown: Arc::clone(&shutdown),
        drain_mu: Mutex::new(DrainScratch::default()),
        free_head: AtomicU64::new(initial_free_head),
        free_count: AtomicUsize::new(slot_len),
        slots,
        closing: AtomicBool::new(false),
    });
    Ok((inner, wake, shutdown, rx))
}

/* --------------------------------------------------------------------------
 * CqDriver (`Send + Sync`, runtime-agnostic)
 * -------------------------------------------------------------------------- */

/// Runtime-agnostic cross-platform CQ driver wrapping a Sluice
/// `CompletionQueue` and a fixed pre-allocated `OpSlot` slab, driven by any
/// [`CqReactor`].
pub struct CqDriver {
    inner: Arc<CqSlabInner>,
    drain_task: Mutex<Option<Box<dyn ReactorTaskHandle>>>,
}

impl CqDriver {
    /// Creates a new driver with a fixed `slot_capacity` slab using the
    /// built-in [`TokioReactor`]. Must be called from inside a Tokio runtime.
    #[cfg(feature = "tokio")]
    pub fn new(slot_capacity: usize) -> Result<Self> {
        Self::with_reactor_inner(slot_capacity, &TokioReactor, true)
    }

    /// Creates a new driver with a fixed `slot_capacity` slab backed by any
    /// runtime-agnostic [`CqReactor`].
    pub fn with_reactor(slot_capacity: usize, reactor: &dyn CqReactor) -> Result<Self> {
        Self::with_reactor_inner(slot_capacity, reactor, false)
    }

    fn with_reactor_inner(
        slot_capacity: usize,
        reactor: &dyn CqReactor,
        #[cfg_attr(unix, allow(unused_variables))] try_udp: bool,
    ) -> Result<Self> {
        #[cfg(unix)]
        let (inner, wake, shutdown) = create_slab_inner(slot_capacity)?;
        #[cfg(not(unix))]
        let (inner, wake, shutdown, non_unix_rx) = create_slab_inner(slot_capacity, try_udp)?;

        #[cfg(unix)]
        let drain_task = {
            struct WakeFdGuard {
                wake_fd: Box<dyn crate::reactor::ReactorWakeFd>,
                _wake: Arc<WakeTransport>,
            }
            let wake_fd = reactor
                .register_fd(wake.as_raw_fd())
                .map_err(|_| SluiceError::new(SLC_ERR_INTERNAL))?;
            // Struct fields drop in declaration order (`wake_fd` before `_wake`),
            // guaranteeing epoll/kqueue deregistration precedes `close(fd)` even if
            // the spawned future is aborted/dropped before its first poll.
            let guard = WakeFdGuard {
                wake_fd,
                _wake: wake,
            };
            let weak_inner: Weak<CqSlabInner> = Arc::downgrade(&inner);
            reactor.spawn_drain(Box::pin(async move {
                let mut fallback: Option<
                    Pin<Box<dyn Future<Output = io::Result<()>> + Send + '_>>,
                > = None;
                loop {
                    let ev = core::future::poll_fn(|cx| {
                        // Biased: always check shutdown first.
                        if shutdown.poll_notified(cx).is_ready() {
                            return Poll::Ready(DrainWake::Shutdown);
                        }
                        if let Some(ref mut fut) = fallback {
                            return match fut.as_mut().poll(cx) {
                                Poll::Pending => Poll::Pending,
                                Poll::Ready(res) => {
                                    fallback = None;
                                    Poll::Ready(DrainWake::Ready(res))
                                }
                            };
                        }
                        if let Some(poll_res) = guard.wake_fd.poll_readable(cx) {
                            return match poll_res {
                                Poll::Pending => Poll::Pending,
                                Poll::Ready(res) => Poll::Ready(DrainWake::Ready(res)),
                            };
                        }
                        let mut fut = guard.wake_fd.wait_readable();
                        match fut.as_mut().poll(cx) {
                            Poll::Pending => {
                                fallback = Some(fut);
                                Poll::Pending
                            }
                            Poll::Ready(res) => Poll::Ready(DrainWake::Ready(res)),
                        }
                    })
                    .await;

                    match ev {
                        DrainWake::Shutdown => {
                            if let Some(inner) = weak_inner.upgrade() {
                                inner.wake.drain_fd();
                                inner.drain_events();
                            }
                            break;
                        }
                        DrainWake::Ready(Ok(())) => {
                            let Some(inner) = weak_inner.upgrade() else {
                                break;
                            };
                            inner.wake.drain_fd();
                            inner.drain_events();
                        }
                        DrainWake::Ready(Err(_)) => break,
                    }
                }
            }))
        };

        #[cfg(not(unix))]
        let drain_task = {
            let weak_inner: Weak<CqSlabInner> = Arc::downgrade(&inner);
            #[cfg(all(windows, feature = "tokio"))]
            if let Some(udp_rx) = non_unix_rx {
                reactor.spawn_drain(Box::pin(async move {
                    let mut buf = [0u8; 64];
                    loop {
                        let ev = core::future::poll_fn(|cx| {
                            if shutdown.poll_notified(cx).is_ready() {
                                return Poll::Ready(DrainWake::Shutdown);
                            }
                            match udp_rx.poll_recv_ready(cx) {
                                Poll::Pending => Poll::Pending,
                                Poll::Ready(res) => Poll::Ready(DrainWake::Ready(res)),
                            }
                        })
                        .await;

                        match ev {
                            DrainWake::Shutdown => {
                                while udp_rx.try_recv(&mut buf).is_ok() {}
                                if let Some(inner) = weak_inner.upgrade() {
                                    inner.wake.clear_notified();
                                    inner.drain_events();
                                }
                                break;
                            }
                            DrainWake::Ready(Ok(())) => {
                                while udp_rx.try_recv(&mut buf).is_ok() {}
                                let Some(inner) = weak_inner.upgrade() else {
                                    break;
                                };
                                inner.wake.clear_notified();
                                inner.drain_events();
                            }
                            DrainWake::Ready(Err(_)) => break,
                        }
                    }
                }))
            } else {
                reactor.spawn_drain(Box::pin(async move {
                    loop {
                        let ev = core::future::poll_fn(|cx| {
                            if shutdown.poll_notified(cx).is_ready() {
                                return Poll::Ready(DrainWake::Shutdown);
                            }
                            if wake.notify.poll_notified(cx).is_ready() {
                                return Poll::Ready(DrainWake::Ready(Ok(())));
                            }
                            Poll::Pending
                        })
                        .await;

                        match ev {
                            DrainWake::Shutdown => {
                                if let Some(inner) = weak_inner.upgrade() {
                                    inner.wake.clear_notified();
                                    inner.drain_events();
                                }
                                break;
                            }
                            DrainWake::Ready(Ok(())) => {
                                let Some(inner) = weak_inner.upgrade() else {
                                    break;
                                };
                                inner.wake.clear_notified();
                                inner.drain_events();
                            }
                            DrainWake::Ready(Err(_)) => break,
                        }
                    }
                }))
            }
            #[cfg(not(all(windows, feature = "tokio")))]
            {
                let _ = non_unix_rx;
                reactor.spawn_drain(Box::pin(async move {
                    loop {
                        let ev = core::future::poll_fn(|cx| {
                            if shutdown.poll_notified(cx).is_ready() {
                                return Poll::Ready(DrainWake::Shutdown);
                            }
                            if wake.notify.poll_notified(cx).is_ready() {
                                return Poll::Ready(DrainWake::Ready(Ok(())));
                            }
                            Poll::Pending
                        })
                        .await;

                        match ev {
                            DrainWake::Shutdown => {
                                if let Some(inner) = weak_inner.upgrade() {
                                    inner.wake.clear_notified();
                                    inner.drain_events();
                                }
                                break;
                            }
                            DrainWake::Ready(Ok(())) => {
                                let Some(inner) = weak_inner.upgrade() else {
                                    break;
                                };
                                inner.wake.clear_notified();
                                inner.drain_events();
                            }
                            DrainWake::Ready(Err(_)) => break,
                        }
                    }
                }))
            }
        };

        Ok(Self {
            inner,
            drain_task: Mutex::new(Some(drain_task)),
        })
    }

    #[inline]
    pub(crate) fn inner(&self) -> &Arc<CqSlabInner> {
        &self.inner
    }

    pub fn acquire_lease<'g>(
        &self,
        gate: &'g ByteGate,
        est_bytes: i64,
        cls: LaneClass,
        ordinal: u32,
    ) -> CqGateAcquireFuture<'g> {
        CqGateAcquireFuture::new(Arc::clone(&self.inner), gate, est_bytes, cls, ordinal)
    }

    pub fn acquire_permit<'l>(
        &self,
        lane: &'l TokenLane,
        cls: LaneClass,
        ordinal: u32,
    ) -> CqLaneRunFuture<'l> {
        CqLaneRunFuture::new(Arc::clone(&self.inner), lane, cls, ordinal)
    }

    pub fn sleep_ms(&self, engine: &Engine, delay_ms: u64) -> CqTimerFuture {
        CqTimerFuture::new(Arc::clone(&self.inner), Arc::clone(engine.inner()), delay_ms)
    }

    /// Asynchronously sleeps until the absolute monotonic timestamp
    /// `deadline_ns` (nanoseconds on [`crate::monotonic_now_ns()`]'s clock,
    /// `SLC_TIMER_ARM_ABSOLUTE_NS`, `SLUICE_1.7`).
    ///
    /// Deadlines already in the past resolve promptly; dropping the returned
    /// future cancels the armed timer with zero slot leak.
    pub fn sleep_until_ns(&self, engine: &Engine, deadline_ns: u64) -> CqTimerFuture {
        CqTimerFuture::new_until_ns(
            Arc::clone(&self.inner),
            Arc::clone(engine.inner()),
            deadline_ns,
        )
    }

    /// Asynchronously waits until `target_ordinal` enters `committer`'s logical
    /// reorder window (`slc_committer_watch_window_ex`, `SLUICE_1.9`).
    pub fn watch_window<T: Send>(
        &self,
        committer: &OrderedCommitter<T>,
        target_ordinal: u64,
    ) -> CqWindowWatchFuture {
        CqWindowWatchFuture::new(
            Arc::clone(&self.inner),
            Arc::clone(committer.inner()),
            target_ordinal,
        )
    }

    /// Asynchronously waits until `group` reaches the `Drained` state
    /// (`slc_group_notify_on_drained`).
    pub fn group_drained(&self, group: &TaskGroup) -> CqGroupDrainFuture {
        CqGroupDrainFuture::new(Arc::clone(&self.inner), Arc::clone(group.inner()))
    }

    /// Returns the number of currently free slots in the fixed slab (lock-free).
    pub fn free_slots(&self) -> usize {
        self.inner.free_count.load(Ordering::Relaxed)
    }

    /// Returns lock-free CQ stats.
    pub fn stats(&self) -> Result<slc_cq_stats_t> {
        self.inner.stats()
    }

    /// Gracefully shuts down the background drain task, cancels active slots,
    /// wakes all suspended futures with `SLC_ERR_ENGINE_CLOSING`, closes the CQ,
    /// and drains remaining events.
    pub async fn close(mut self) -> Result<()> {
        self.inner.begin_close();
        if let Some(handle) = self
            .drain_task
            .get_mut()
            .unwrap_or_else(|e| e.into_inner())
            .take()
        {
            handle.join().await;
        }
        self.inner.drain_events_inner(true);
        Ok(())
    }
}

impl Drop for CqDriver {
    fn drop(&mut self) {
        self.inner.notify_drop();
        if let Some(mut handle) = self
            .drain_task
            .get_mut()
            .unwrap_or_else(|e| e.into_inner())
            .take()
        {
            handle.abort_now();
        }
    }
}

/* --------------------------------------------------------------------------
 * LocalCqDriver (`!Send`, thread-per-core)
 * -------------------------------------------------------------------------- */

/// Thread-per-core (`!Send`) CQ driver backed by a [`LocalCqReactor`].
///
/// Reuses the exact same lock-free `OpSlot` slab and future types as
/// [`CqDriver`], while driving the single-threaded drain loop via direct
/// `poll_readable` with zero `Box::pin` allocations per wakeup in steady state.
pub struct LocalCqDriver {
    inner: Arc<CqSlabInner>,
    drain_task: Mutex<Option<Box<dyn LocalTaskHandle>>>,
    _not_send: PhantomData<*const ()>,
}

impl LocalCqDriver {
    /// Creates a new thread-local (`!Send`) CQ driver backed by `reactor`.
    pub fn with_reactor(slot_capacity: usize, reactor: &dyn LocalCqReactor) -> Result<Self> {
        #[cfg(unix)]
        let (inner, wake, shutdown) = create_slab_inner(slot_capacity)?;
        #[cfg(not(unix))]
        let (inner, wake, shutdown, _non_unix_rx) = create_slab_inner(slot_capacity, false)?;

        #[cfg(unix)]
        let drain_task = {
            struct LocalWakeFdGuard {
                wake_fd: Box<dyn crate::reactor::LocalWakeFd>,
                _wake: Arc<WakeTransport>,
            }
            let wake_fd = reactor
                .register_fd(wake.as_raw_fd())
                .map_err(|_| SluiceError::new(SLC_ERR_INTERNAL))?;
            let mut guard = LocalWakeFdGuard {
                wake_fd,
                _wake: wake,
            };
            let weak_inner: Weak<CqSlabInner> = Arc::downgrade(&inner);
            reactor.spawn_drain(Box::pin(async move {
                loop {
                    let ev = core::future::poll_fn(|cx| {
                        if shutdown.poll_notified(cx).is_ready() {
                            return Poll::Ready(DrainWake::Shutdown);
                        }
                        match guard.wake_fd.poll_readable(cx) {
                            Poll::Pending => Poll::Pending,
                            Poll::Ready(res) => Poll::Ready(DrainWake::Ready(res)),
                        }
                    })
                    .await;

                    match ev {
                        DrainWake::Shutdown => {
                            if let Some(inner) = weak_inner.upgrade() {
                                inner.wake.drain_fd();
                                inner.drain_events();
                            }
                            break;
                        }
                        DrainWake::Ready(Ok(())) => {
                            let Some(inner) = weak_inner.upgrade() else {
                                break;
                            };
                            inner.wake.drain_fd();
                            inner.drain_events();
                        }
                        DrainWake::Ready(Err(_)) => break,
                    }
                }
            }))
        };

        #[cfg(not(unix))]
        let drain_task = {
            let weak_inner: Weak<CqSlabInner> = Arc::downgrade(&inner);
            reactor.spawn_drain(Box::pin(async move {
                loop {
                    let ev = core::future::poll_fn(|cx| {
                        if shutdown.poll_notified(cx).is_ready() {
                            return Poll::Ready(DrainWake::Shutdown);
                        }
                        if wake.notify.poll_notified(cx).is_ready() {
                            return Poll::Ready(DrainWake::Ready(Ok(())));
                        }
                        Poll::Pending
                    })
                    .await;

                    match ev {
                        DrainWake::Shutdown => {
                            if let Some(inner) = weak_inner.upgrade() {
                                inner.wake.clear_notified();
                                inner.drain_events();
                            }
                            break;
                        }
                        DrainWake::Ready(Ok(())) => {
                            let Some(inner) = weak_inner.upgrade() else {
                                break;
                            };
                            inner.wake.clear_notified();
                            inner.drain_events();
                        }
                        DrainWake::Ready(Err(_)) => break,
                    }
                }
            }))
        };

        Ok(Self {
            inner,
            drain_task: Mutex::new(Some(drain_task)),
            _not_send: PhantomData,
        })
    }

    #[inline]
    pub(crate) fn inner(&self) -> &Arc<CqSlabInner> {
        &self.inner
    }

    pub fn acquire_lease<'g>(
        &self,
        gate: &'g ByteGate,
        est_bytes: i64,
        cls: LaneClass,
        ordinal: u32,
    ) -> CqGateAcquireFuture<'g> {
        CqGateAcquireFuture::new(Arc::clone(&self.inner), gate, est_bytes, cls, ordinal)
    }

    pub fn acquire_permit<'l>(
        &self,
        lane: &'l TokenLane,
        cls: LaneClass,
        ordinal: u32,
    ) -> CqLaneRunFuture<'l> {
        CqLaneRunFuture::new(Arc::clone(&self.inner), lane, cls, ordinal)
    }

    pub fn sleep_ms(&self, engine: &Engine, delay_ms: u64) -> CqTimerFuture {
        CqTimerFuture::new(Arc::clone(&self.inner), Arc::clone(engine.inner()), delay_ms)
    }

    /// Asynchronously sleeps until the absolute monotonic timestamp
    /// `deadline_ns` (nanoseconds on [`crate::monotonic_now_ns()`]'s clock,
    /// `SLC_TIMER_ARM_ABSOLUTE_NS`, `SLUICE_1.7`).
    ///
    /// Deadlines already in the past resolve promptly; dropping the returned
    /// future cancels the armed timer with zero slot leak.
    pub fn sleep_until_ns(&self, engine: &Engine, deadline_ns: u64) -> CqTimerFuture {
        CqTimerFuture::new_until_ns(
            Arc::clone(&self.inner),
            Arc::clone(engine.inner()),
            deadline_ns,
        )
    }

    pub fn watch_window<T: Send>(
        &self,
        committer: &OrderedCommitter<T>,
        target_ordinal: u64,
    ) -> CqWindowWatchFuture {
        CqWindowWatchFuture::new(
            Arc::clone(&self.inner),
            Arc::clone(committer.inner()),
            target_ordinal,
        )
    }

    pub fn group_drained(&self, group: &TaskGroup) -> CqGroupDrainFuture {
        CqGroupDrainFuture::new(Arc::clone(&self.inner), Arc::clone(group.inner()))
    }

    pub fn free_slots(&self) -> usize {
        self.inner.free_count.load(Ordering::Relaxed)
    }

    pub fn stats(&self) -> Result<slc_cq_stats_t> {
        self.inner.stats()
    }

    pub async fn close(mut self) -> Result<()> {
        self.inner.begin_close();
        if let Some(handle) = self
            .drain_task
            .get_mut()
            .unwrap_or_else(|e| e.into_inner())
            .take()
        {
            handle.join().await;
        }
        self.inner.drain_events_inner(true);
        Ok(())
    }
}

impl Drop for LocalCqDriver {
    fn drop(&mut self) {
        self.inner.notify_drop();
        if let Some(mut handle) = self
            .drain_task
            .get_mut()
            .unwrap_or_else(|e| e.into_inner())
            .take()
        {
            handle.abort_now();
        }
    }
}

/* --------------------------------------------------------------------------
 * CqGateAcquireFuture<'g>
 * -------------------------------------------------------------------------- */
pub struct CqGateAcquireFuture<'g> {
    cq_inner: Arc<CqSlabInner>,
    gate: &'g ByteGate,
    est_bytes: i64,
    cls: LaneClass,
    ordinal: u32,
    slot: Option<(usize, u32)>,
    done: bool,
}

impl<'g> CqGateAcquireFuture<'g> {
    fn new(
        cq_inner: Arc<CqSlabInner>,
        gate: &'g ByteGate,
        est_bytes: i64,
        cls: LaneClass,
        ordinal: u32,
    ) -> Self {
        Self {
            cq_inner,
            gate,
            est_bytes,
            cls,
            ordinal,
            slot: None,
            done: false,
        }
    }
}

impl<'g> Future for CqGateAcquireFuture<'g> {
    type Output = Result<Lease<'g>>;

    fn poll(mut self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<Self::Output> {
        if self.done {
            return Poll::Ready(Err(SluiceError::new(SLC_ERR_INVALID_ARG)));
        }
        if let Some((idx, gen)) = self.slot {
            match self.cq_inner.poll_slot(idx, gen, cx) {
                Poll::Pending => return Poll::Pending,
                Poll::Ready(res) => {
                    self.slot = None;
                    self.done = true;
                    return match res {
                        Ok(SlotResult::Gate { ec: SLC_OK, lease }) => {
                            Poll::Ready(Ok(Lease::from_raw(self.gate, lease)))
                        }
                        Ok(SlotResult::Gate { ec, .. }) => Poll::Ready(Err(SluiceError::new(ec))),
                        Ok(_) => Poll::Ready(Err(SluiceError::new(SLC_ERR_INTERNAL))),
                        Err(ec) => Poll::Ready(Err(SluiceError::new(ec))),
                    };
                }
            }
        }

        if self.cq_inner.closing.load(Ordering::Acquire) {
            self.done = true;
            return Poll::Ready(Err(SluiceError::new(SLC_ERR_ENGINE_CLOSING)));
        }

        match self
            .gate
            .try_acquire(self.est_bytes, self.cls, self.ordinal)
        {
            Ok(Some(lease)) => {
                self.done = true;
                return Poll::Ready(Ok(lease));
            }
            Ok(None) => {}
            Err(err) if err.code == SLC_ERR_NO_MEM => {}
            Err(err) => {
                self.done = true;
                return Poll::Ready(Err(err));
            }
        }

        let mut attrs = unsafe { core::mem::zeroed::<slc_op_attrs_t>() };
        let init_rc = unsafe { slc_op_attrs_init(&mut attrs, core::mem::size_of_val(&attrs)) };
        if init_rc != SLC_OK {
            self.done = true;
            return Poll::Ready(Err(SluiceError::new(init_rc)));
        }

        let (idx, gen, storage_ptr, _cq_node_ptr) = match self
            .cq_inner
            .alloc_slot(SlotCleanup::Gate(Arc::clone(self.gate.inner()), None), cx.waker())
        {
            Ok(t) => t,
            Err(code) => {
                self.done = true;
                return Poll::Ready(Err(SluiceError::new(code)));
            }
        };
        attrs.cq_or_null = self.cq_inner.cq;
        attrs.user_tag = OpSlot::encode_tag(idx, gen);

        let mut out_lease: slc_lease_token_t = 0;
        let mut out_op: slc_op_t = ptr::null_mut();
        let rc = unsafe {
            slc_gate_acquire_async_ex(
                self.gate.raw(),
                ptr::null_mut(),
                self.ordinal,
                self.cls as slc_lane_class_t,
                self.est_bytes,
                &attrs,
                storage_ptr,
                None,
                ptr::null_mut(),
                &mut out_lease,
                &mut out_op,
            )
        };
        match rc {
            SLC_OK => {
                self.cq_inner.release_slot(idx);
                self.done = true;
                Poll::Ready(Ok(Lease::from_raw(self.gate, out_lease)))
            }
            SLC_PENDING => match self.cq_inner.finish_pending_submit(idx, gen, out_op, 0) {
                Some(Ok(SlotResult::Gate { ec: SLC_OK, lease })) => {
                    self.done = true;
                    Poll::Ready(Ok(Lease::from_raw(self.gate, lease)))
                }
                Some(Ok(SlotResult::Gate { ec, .. })) => {
                    self.done = true;
                    Poll::Ready(Err(SluiceError::new(ec)))
                }
                Some(Ok(_)) => {
                    self.done = true;
                    Poll::Ready(Err(SluiceError::new(SLC_ERR_INTERNAL)))
                }
                Some(Err(ec)) => {
                    self.done = true;
                    Poll::Ready(Err(SluiceError::new(ec)))
                }
                None => {
                    self.slot = Some((idx, gen));
                    Poll::Pending
                }
            },
            err => {
                self.cq_inner.release_slot(idx);
                self.done = true;
                Poll::Ready(Err(SluiceError::new(err)))
            }
        }
    }
}

impl Drop for CqGateAcquireFuture<'_> {
    fn drop(&mut self) {
        if let Some((idx, gen)) = self.slot.take() {
            self.cq_inner.abandon_and_cancel(idx, gen);
        }
    }
}

/* --------------------------------------------------------------------------
 * CqLaneRunFuture<'l>
 * -------------------------------------------------------------------------- */
pub struct CqLaneRunFuture<'l> {
    cq_inner: Arc<CqSlabInner>,
    lane: &'l TokenLane,
    cls: LaneClass,
    ordinal: u32,
    slot: Option<(usize, u32)>,
    done: bool,
}

impl<'l> CqLaneRunFuture<'l> {
    fn new(
        cq_inner: Arc<CqSlabInner>,
        lane: &'l TokenLane,
        cls: LaneClass,
        ordinal: u32,
    ) -> Self {
        Self {
            cq_inner,
            lane,
            cls,
            ordinal,
            slot: None,
            done: false,
        }
    }
}

impl<'l> Future for CqLaneRunFuture<'l> {
    type Output = Result<Permit<'l>>;

    fn poll(mut self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<Self::Output> {
        if self.done {
            return Poll::Ready(Err(SluiceError::new(SLC_ERR_INVALID_ARG)));
        }
        if let Some((idx, gen)) = self.slot {
            match self.cq_inner.poll_slot(idx, gen, cx) {
                Poll::Pending => return Poll::Pending,
                Poll::Ready(res) => {
                    self.slot = None;
                    self.done = true;
                    return match res {
                        Ok(SlotResult::Lane {
                            ec: SLC_OK,
                            permit_token,
                            permit_id,
                        }) => Poll::Ready(Ok(Permit::from_raw(self.lane, permit_token, permit_id))),
                        Ok(SlotResult::Lane { ec, .. }) => Poll::Ready(Err(SluiceError::new(ec))),
                        Ok(_) => Poll::Ready(Err(SluiceError::new(SLC_ERR_INTERNAL))),
                        Err(ec) => Poll::Ready(Err(SluiceError::new(ec))),
                    };
                }
            }
        }

        if self.cq_inner.closing.load(Ordering::Acquire) {
            self.done = true;
            return Poll::Ready(Err(SluiceError::new(SLC_ERR_ENGINE_CLOSING)));
        }

        match self.lane.try_acquire_permit(self.cls, self.ordinal) {
            Ok(Some(permit)) => {
                self.done = true;
                return Poll::Ready(Ok(permit));
            }
            Ok(None) => {}
            Err(err) => {
                self.done = true;
                return Poll::Ready(Err(err));
            }
        }

        let mut attrs = unsafe { core::mem::zeroed::<slc_op_attrs_t>() };
        let init_rc = unsafe { slc_op_attrs_init(&mut attrs, core::mem::size_of_val(&attrs)) };
        if init_rc != SLC_OK {
            self.done = true;
            return Poll::Ready(Err(SluiceError::new(init_rc)));
        }

        let (idx, gen, storage_ptr, _cq_node_ptr) = match self
            .cq_inner
            .alloc_slot(SlotCleanup::Lane(Arc::clone(self.lane.inner()), None), cx.waker())
        {
            Ok(t) => t,
            Err(code) => {
                self.done = true;
                return Poll::Ready(Err(SluiceError::new(code)));
            }
        };
        attrs.cq_or_null = self.cq_inner.cq;
        attrs.user_tag = OpSlot::encode_tag(idx, gen);

        let mut out_permit = slc_lane_permit_t {
            token: 0,
            permit_id: 0,
            reserved0: 0,
            permit_ctx: ptr::null_mut(),
        };
        let mut out_op: slc_op_t = ptr::null_mut();
        let rc = unsafe {
            slc_lane_acquire_permit_async(
                self.lane.raw(),
                ptr::null_mut(),
                self.ordinal,
                self.cls as slc_lane_class_t,
                &attrs,
                storage_ptr,
                ptr::null_mut(),
                &mut out_permit,
                &mut out_op,
            )
        };
        match rc {
            SLC_OK => {
                self.cq_inner.release_slot(idx);
                self.done = true;
                Poll::Ready(Ok(Permit::from_raw(
                    self.lane,
                    out_permit.token,
                    out_permit.permit_id,
                )))
            }
            SLC_PENDING => match self.cq_inner.finish_pending_submit(idx, gen, out_op, 0) {
                Some(Ok(SlotResult::Lane {
                    ec: SLC_OK,
                    permit_token,
                    permit_id,
                })) => {
                    self.done = true;
                    Poll::Ready(Ok(Permit::from_raw(self.lane, permit_token, permit_id)))
                }
                Some(Ok(SlotResult::Lane { ec, .. })) => {
                    self.done = true;
                    Poll::Ready(Err(SluiceError::new(ec)))
                }
                Some(Ok(_)) => {
                    self.done = true;
                    Poll::Ready(Err(SluiceError::new(SLC_ERR_INTERNAL)))
                }
                Some(Err(ec)) => {
                    self.done = true;
                    Poll::Ready(Err(SluiceError::new(ec)))
                }
                None => {
                    self.slot = Some((idx, gen));
                    Poll::Pending
                }
            },
            err => {
                self.cq_inner.release_slot(idx);
                self.done = true;
                Poll::Ready(Err(SluiceError::new(err)))
            }
        }
    }
}

impl Drop for CqLaneRunFuture<'_> {
    fn drop(&mut self) {
        if let Some((idx, gen)) = self.slot.take() {
            self.cq_inner.abandon_and_cancel(idx, gen);
        }
    }
}

/* --------------------------------------------------------------------------
 * CqTimerFuture
 * -------------------------------------------------------------------------- */
#[derive(Clone, Copy)]
enum TimerArmMode {
    RelativeMs(u64),
    AbsoluteNs(u64),
}

pub struct CqTimerFuture {
    cq_inner: Arc<CqSlabInner>,
    engine: Arc<EngineInner>,
    arm: TimerArmMode,
    slot: Option<(usize, u32)>,
    done: bool,
}

unsafe impl Send for CqTimerFuture {}

impl CqTimerFuture {
    fn new(cq_inner: Arc<CqSlabInner>, engine: Arc<EngineInner>, delay_ms: u64) -> Self {
        Self {
            cq_inner,
            engine,
            arm: TimerArmMode::RelativeMs(delay_ms),
            slot: None,
            done: false,
        }
    }

    fn new_until_ns(
        cq_inner: Arc<CqSlabInner>,
        engine: Arc<EngineInner>,
        deadline_ns: u64,
    ) -> Self {
        Self {
            cq_inner,
            engine,
            arm: TimerArmMode::AbsoluteNs(deadline_ns),
            slot: None,
            done: false,
        }
    }
}

impl Future for CqTimerFuture {
    type Output = Result<()>;

    fn poll(mut self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<Self::Output> {
        if self.done {
            return Poll::Ready(Err(SluiceError::new(SLC_ERR_INVALID_ARG)));
        }
        if let Some((idx, gen)) = self.slot {
            match self.cq_inner.poll_slot(idx, gen, cx) {
                Poll::Pending => return Poll::Pending,
                Poll::Ready(res) => {
                    self.slot = None;
                    self.done = true;
                    return match res {
                        Ok(SlotResult::Timer { ec: SLC_OK }) => Poll::Ready(Ok(())),
                        Ok(SlotResult::Timer { ec }) => Poll::Ready(Err(SluiceError::new(ec))),
                        Ok(_) => Poll::Ready(Err(SluiceError::new(SLC_ERR_INTERNAL))),
                        Err(ec) => Poll::Ready(Err(SluiceError::new(ec))),
                    };
                }
            }
        }

        let mut attrs = unsafe { core::mem::zeroed::<slc_op_attrs_t>() };
        let init_rc = unsafe { slc_op_attrs_init(&mut attrs, core::mem::size_of_val(&attrs)) };
        if init_rc != SLC_OK {
            self.done = true;
            return Poll::Ready(Err(SluiceError::new(init_rc)));
        }

        let (idx, gen, storage_ptr, _cq_node_ptr) = match self
            .cq_inner
            .alloc_slot(SlotCleanup::Timer(Arc::clone(&self.engine)), cx.waker())
        {
            Ok(t) => t,
            Err(code) => {
                self.done = true;
                return Poll::Ready(Err(SluiceError::new(code)));
            }
        };
        attrs.cq_or_null = self.cq_inner.cq;
        attrs.user_tag = OpSlot::encode_tag(idx, gen);

        let (time_val, arm_mode) = match self.arm {
            TimerArmMode::RelativeMs(ms) => (ms, SLC_TIMER_ARM_RELATIVE_MS),
            TimerArmMode::AbsoluteNs(ns) => (ns, SLC_TIMER_ARM_ABSOLUTE_NS),
        };
        let mut out_op: slc_op_t = ptr::null_mut();
        let rc = unsafe {
            slc_timer_arm_op(
                self.engine.raw,
                time_val,
                arm_mode,
                &attrs,
                storage_ptr,
                None,
                ptr::null_mut(),
                &mut out_op,
            )
        };
        match rc {
            SLC_PENDING => match self.cq_inner.finish_pending_submit(idx, gen, out_op, 0) {
                Some(Ok(SlotResult::Timer { ec: SLC_OK })) => {
                    self.done = true;
                    Poll::Ready(Ok(()))
                }
                Some(Ok(SlotResult::Timer { ec })) => {
                    self.done = true;
                    Poll::Ready(Err(SluiceError::new(ec)))
                }
                Some(Ok(_)) => {
                    self.done = true;
                    Poll::Ready(Err(SluiceError::new(SLC_ERR_INTERNAL)))
                }
                Some(Err(ec)) => {
                    self.done = true;
                    Poll::Ready(Err(SluiceError::new(ec)))
                }
                None => {
                    self.slot = Some((idx, gen));
                    Poll::Pending
                }
            },
            SLC_OK => {
                self.cq_inner.release_slot(idx);
                self.done = true;
                Poll::Ready(Ok(()))
            }
            err => {
                self.cq_inner.release_slot(idx);
                self.done = true;
                Poll::Ready(Err(SluiceError::new(err)))
            }
        }
    }
}

impl Drop for CqTimerFuture {
    fn drop(&mut self) {
        if let Some((idx, gen)) = self.slot.take() {
            self.cq_inner.abandon_and_cancel(idx, gen);
        }
    }
}

/* --------------------------------------------------------------------------
 * CqWindowWatchFuture (SLUICE_1.9 multi-slot watch_window_ex)
 * -------------------------------------------------------------------------- */
pub struct CqWindowWatchFuture {
    cq_inner: Arc<CqSlabInner>,
    committer: Arc<CommitterInner>,
    target_ordinal: u64,
    slot: Option<(usize, u32)>,
    done: bool,
}

unsafe impl Send for CqWindowWatchFuture {}

impl CqWindowWatchFuture {
    fn new(
        cq_inner: Arc<CqSlabInner>,
        committer: Arc<CommitterInner>,
        target_ordinal: u64,
    ) -> Self {
        Self {
            cq_inner,
            committer,
            target_ordinal,
            slot: None,
            done: false,
        }
    }
}

impl Future for CqWindowWatchFuture {
    type Output = Result<()>;

    fn poll(mut self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<Self::Output> {
        if self.done {
            return Poll::Ready(Err(SluiceError::new(SLC_ERR_INVALID_ARG)));
        }
        if let Some((idx, gen)) = self.slot {
            match self.cq_inner.poll_slot(idx, gen, cx) {
                Poll::Pending => return Poll::Pending,
                Poll::Ready(res) => {
                    self.slot = None;
                    self.done = true;
                    return match res {
                        Ok(SlotResult::WindowWatch { ec: SLC_OK }) => Poll::Ready(Ok(())),
                        Ok(SlotResult::WindowWatch { ec }) => {
                            Poll::Ready(Err(SluiceError::new(ec)))
                        }
                        Ok(_) => Poll::Ready(Err(SluiceError::new(SLC_ERR_INTERNAL))),
                        Err(ec) => Poll::Ready(Err(SluiceError::new(ec))),
                    };
                }
            }
        }

        let (idx, gen, _storage_ptr, cq_node_ptr) = match self.cq_inner.alloc_slot(
            SlotCleanup::CommitterWatch {
                committer: Arc::clone(&self.committer),
                token: 0,
            },
            cx.waker(),
        ) {
            Ok(t) => t,
            Err(code) => {
                self.done = true;
                return Poll::Ready(Err(SluiceError::new(code)));
            }
        };

        let mut token: slc_window_watch_token_t = 0;
        let rc = unsafe {
            slc_committer_watch_window_ex(
                self.committer.raw,
                self.target_ordinal,
                self.cq_inner.cq,
                cq_node_ptr,
                ptr::null_mut(),
                OpSlot::encode_tag(idx, gen),
                &mut token,
            )
        };
        match rc {
            SLC_OK => {
                self.cq_inner.release_slot(idx);
                self.done = true;
                Poll::Ready(Ok(()))
            }
            SLC_PENDING => match self
                .cq_inner
                .finish_pending_submit(idx, gen, ptr::null_mut(), token)
            {
                Some(Ok(SlotResult::WindowWatch { ec: SLC_OK })) => {
                    self.done = true;
                    Poll::Ready(Ok(()))
                }
                Some(Ok(SlotResult::WindowWatch { ec })) => {
                    self.done = true;
                    Poll::Ready(Err(SluiceError::new(ec)))
                }
                Some(Ok(_)) => {
                    self.done = true;
                    Poll::Ready(Err(SluiceError::new(SLC_ERR_INTERNAL)))
                }
                Some(Err(ec)) => {
                    self.done = true;
                    Poll::Ready(Err(SluiceError::new(ec)))
                }
                None => {
                    self.slot = Some((idx, gen));
                    Poll::Pending
                }
            },
            err => {
                self.cq_inner.release_slot(idx);
                self.done = true;
                Poll::Ready(Err(SluiceError::new(err)))
            }
        }
    }
}

impl Drop for CqWindowWatchFuture {
    fn drop(&mut self) {
        if let Some((idx, gen)) = self.slot.take() {
            self.cq_inner.abandon_and_cancel(idx, gen);
        }
    }
}

/* --------------------------------------------------------------------------
 * CqGroupDrainFuture (slc_group_notify_on_drained)
 * -------------------------------------------------------------------------- */
pub struct CqGroupDrainFuture {
    cq_inner: Arc<CqSlabInner>,
    group: Arc<GroupInner>,
    slot: Option<(usize, u32)>,
    done: bool,
}

unsafe impl Send for CqGroupDrainFuture {}

impl CqGroupDrainFuture {
    fn new(cq_inner: Arc<CqSlabInner>, group: Arc<GroupInner>) -> Self {
        Self {
            cq_inner,
            group,
            slot: None,
            done: false,
        }
    }
}

impl Future for CqGroupDrainFuture {
    type Output = Result<()>;

    fn poll(mut self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<Self::Output> {
        if self.done {
            return Poll::Ready(Err(SluiceError::new(SLC_ERR_INVALID_ARG)));
        }
        if let Some((idx, gen)) = self.slot {
            match self.cq_inner.poll_slot(idx, gen, cx) {
                Poll::Pending => return Poll::Pending,
                Poll::Ready(res) => {
                    self.slot = None;
                    self.done = true;
                    return match res {
                        Ok(SlotResult::GroupDrained { ec: SLC_OK }) => Poll::Ready(Ok(())),
                        Ok(SlotResult::GroupDrained { ec }) => {
                            Poll::Ready(Err(SluiceError::new(ec)))
                        }
                        Ok(_) => Poll::Ready(Err(SluiceError::new(SLC_ERR_INTERNAL))),
                        Err(ec) => Poll::Ready(Err(SluiceError::new(ec))),
                    };
                }
            }
        }

        let (idx, gen, _storage_ptr, cq_node_ptr) = match self
            .cq_inner
            .alloc_slot(SlotCleanup::GroupDrained(Arc::clone(&self.group)), cx.waker())
        {
            Ok(t) => t,
            Err(code) => {
                self.done = true;
                return Poll::Ready(Err(SluiceError::new(code)));
            }
        };

        let rc = unsafe {
            slc_group_notify_on_drained(
                self.group.raw,
                self.cq_inner.cq,
                cq_node_ptr,
                ptr::null_mut(),
                OpSlot::encode_tag(idx, gen),
            )
        };
        if rc == SLC_OK {
            match self
                .cq_inner
                .finish_pending_submit(idx, gen, ptr::null_mut(), 0)
            {
                Some(Ok(SlotResult::GroupDrained { ec: SLC_OK })) => {
                    self.done = true;
                    Poll::Ready(Ok(()))
                }
                Some(Ok(SlotResult::GroupDrained { ec })) => {
                    self.done = true;
                    Poll::Ready(Err(SluiceError::new(ec)))
                }
                Some(Ok(_)) => {
                    self.done = true;
                    Poll::Ready(Err(SluiceError::new(SLC_ERR_INTERNAL)))
                }
                Some(Err(ec)) => {
                    self.done = true;
                    Poll::Ready(Err(SluiceError::new(ec)))
                }
                None => {
                    self.slot = Some((idx, gen));
                    Poll::Pending
                }
            }
        } else {
            self.cq_inner.release_slot(idx);
            self.done = true;
            Poll::Ready(Err(SluiceError::new(rc)))
        }
    }
}

impl Drop for CqGroupDrainFuture {
    fn drop(&mut self) {
        if let Some((idx, gen)) = self.slot.take() {
            self.cq_inner.abandon_and_cancel(idx, gen);
        }
    }
}
