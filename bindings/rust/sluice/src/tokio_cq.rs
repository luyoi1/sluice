//! Cross-platform Tokio CompletionQueue driver (`AsyncFd` on Unix, `Notify` on
//! non-Unix targets such as Windows) with heap-stable `OpSlot` slab and
//! zero-spin `Drop` cancellation.

use core::ffi::c_void;
use core::future::Future;
use core::pin::Pin;
use core::ptr;
use core::sync::atomic::{AtomicBool, AtomicU8, Ordering};
use core::task::{Context, Poll, Waker};
use std::collections::VecDeque;
use std::io;
#[cfg(unix)]
use std::os::unix::io::{AsRawFd, RawFd};
use std::sync::{Arc, Mutex, Weak};

use sluice_sys::*;
#[cfg(unix)]
use tokio::io::unix::AsyncFd;
use tokio::sync::Notify;
use tokio::task::JoinHandle;

use crate::error::{Result, SluiceError};
use crate::{
    ByteGate, CommitterInner, Engine, EngineInner, GateInner, GroupInner, LaneClass, LaneInner,
    Lease, OrderedCommitter, Permit, TaskGroup, TokenLane,
};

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
    compile_error!("Unsupported Unix target for O_NONBLOCK in tokio_cq");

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
    /// - On Windows, prefers a non-blocking loopback `UdpSocket` (bound to
    ///   `127.0.0.1:0` and self-connected) so `wake_fn` triggers IOCP via a
    ///   1-byte non-blocking `send()` without acquiring Tokio's internal
    ///   `Notify` `SRWLOCK` or scheduler locks (`IN_WAKE_FN`-safe).
    /// - Automatically falls back to `tokio::sync::Notify` if loopback UDP
    ///   creation is blocked by a sandbox/firewall or on non-Windows targets.
    pub(super) struct WakeTransport {
        #[cfg(windows)]
        udp_tx: Option<std::net::UdpSocket>,
        pub(super) notify: Notify,
        pub(super) notified: AtomicU8,
    }

    #[cfg(windows)]
    fn try_create_loopback_udp() -> io::Result<(std::net::UdpSocket, tokio::net::UdpSocket)> {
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
        #[cfg(windows)]
        pub(super) fn new() -> io::Result<(Self, Option<tokio::net::UdpSocket>)> {
            match try_create_loopback_udp() {
                Ok((tx, rx)) => Ok((
                    Self {
                        udp_tx: Some(tx),
                        notify: Notify::new(),
                        notified: AtomicU8::new(0),
                    },
                    Some(rx),
                )),
                Err(_) => Ok((
                    Self {
                        udp_tx: None,
                        notify: Notify::new(),
                        notified: AtomicU8::new(0),
                    },
                    None,
                )),
            }
        }

        #[cfg(not(windows))]
        pub(super) fn new() -> io::Result<(Self, Option<()>)> {
            Ok((
                Self {
                    notify: Notify::new(),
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
                    #[cfg(windows)]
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
}

pub(crate) struct SlabInner {
    pub(crate) slots: Vec<OpSlot>,
    free: VecDeque<usize>,
}

impl SlabInner {
    fn new(capacity: usize) -> Self {
        let mut slots = Vec::with_capacity(capacity);
        let mut free = VecDeque::with_capacity(capacity);
        for i in 0..capacity {
            slots.push(OpSlot::new());
            free.push_back(i);
        }
        Self { slots, free }
    }

    pub(crate) fn alloc(
        &mut self,
        cleanup: SlotCleanup,
    ) -> Option<(usize, u32, *mut slc_op_storage_t, *mut slc_cq_node_t)> {
        let idx = self.free.pop_front()?;
        let slot = &mut self.slots[idx];
        slot.in_use = true;
        slot.abandoned = false;
        slot.cq_done = false;
        slot.cancelling = false;
        slot.op = ptr::null_mut();
        slot.waker = None;
        slot.result = None;
        slot.cleanup = cleanup;
        let gen = slot.generation;
        let storage_ptr = slot.storage;
        let cq_node_ptr = slot.cq_node;
        Some((idx, gen, storage_ptr, cq_node_ptr))
    }

    pub(crate) fn release_slot(&mut self, idx: usize) {
        let slot = &mut self.slots[idx];
        slot.in_use = false;
        slot.abandoned = false;
        slot.cq_done = false;
        slot.cancelling = false;
        slot.op = ptr::null_mut();
        slot.waker = None;
        slot.result = None;
        slot.cleanup = SlotCleanup::None;
        let next = slot.generation.wrapping_add(1);
        slot.generation = if next == 0 { 1 } else { next };
        self.free.push_back(idx);
    }
}

pub(crate) struct CqSlabInner {
    pub(crate) cq: slc_cq_t,
    // Kept alive until after slc_cq_destroy() returns (Lifetime C).
    // Shared with drain_task so the fd stays valid with no reference cycle.
    wake: Arc<WakeTransport>,
    shutdown: Arc<Notify>,
    // Serializes all calls to slc_cq_drain (single-consumer C contract) and
    // retains reusable scratch buffers across drains to avoid per-drain
    // heap allocations.
    drain_mu: Mutex<DrainScratch>,
    pub(crate) slab: Mutex<SlabInner>,
    pub(crate) closing: AtomicBool,
}

unsafe impl Send for CqSlabInner {}
unsafe impl Sync for CqSlabInner {}

impl Drop for CqSlabInner {
    fn drop(&mut self) {
        if self.cq.is_null() {
            return;
        }
        unsafe {
            let _ = slc_cq_close(self.cq);
        }
        // Defensively cancel any still-active, un-cancelled slot before draining
        // so the Lifetime C retry loop below cannot spin forever on SLC_ERR_BUSY.
        let mut cancelled_op_indices: Vec<usize> = Vec::new();
        let mut to_cancel_ops: Vec<slc_op_t> = Vec::new();
        let mut to_cancel_watches: Vec<(usize, Arc<CommitterInner>, slc_window_watch_token_t)> =
            Vec::new();
        {
            let slab = self.slab.get_mut().unwrap_or_else(|e| e.into_inner());
            for (idx, slot) in slab.slots.iter_mut().enumerate() {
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
        if !cancelled_op_indices.is_empty() || !watch_results.is_empty() {
            let slab = self.slab.get_mut().unwrap_or_else(|e| e.into_inner());
            for idx in cancelled_op_indices {
                if idx < slab.slots.len() && slab.slots[idx].in_use {
                    slab.slots[idx].cancelling = false;
                    if slab.slots[idx].cq_done {
                        slab.release_slot(idx);
                    }
                }
            }
            for (idx, cancelled) in watch_results {
                if idx < slab.slots.len() && slab.slots[idx].in_use {
                    slab.slots[idx].cancelling = false;
                    if cancelled || slab.slots[idx].cq_done {
                        slab.release_slot(idx);
                    }
                }
            }
        }
        // Per Lifetime C (sluice_c.h), slc_cq_destroy() returns SLC_ERR_BUSY
        // immediately while any binding or queued event remains. Drain and retry
        // up to a bounded limit until SLC_OK (or SLC_ERR_FORK_POISONED) before
        // dropping `self.slab` (`slc_op_storage_t` / `slc_cq_node_t`) and `self.wake`.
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
            // The C completion queue could not be destroyed safely (e.g.
            // SLC_ERR_WOULD_DEADLOCK from dropping inside a Sluice worker
            // callback, or bounded SLC_ERR_BUSY exhaustion). Intentionally leak
            // `wake` (`wake_ctx`) and any still-in-use `OpSlot::storage` / `cq_node`
            // buffers rather than risking a heap UAF or panicking inside Drop.
            core::mem::forget(Arc::clone(&self.wake));
            let slab = self.slab.get_mut().unwrap_or_else(|e| e.into_inner());
            for slot in &mut slab.slots {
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
                {
                    let mut slab = self.slab.lock().unwrap_or_else(|e| e.into_inner());
                    for ev in &evs[..n] {
                        let (idx, gen) = OpSlot::decode_tag(ev.user_tag);
                        if idx < slab.slots.len() {
                            let slot = &mut slab.slots[idx];
                            if slot.in_use && slot.generation == gen {
                                slot.cq_done = true;
                                if slot.abandoned {
                                    // Cancel-vs-grant race: extract resource to release outside lock.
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
                                        slab.release_slot(idx);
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
                                    if let Some(w) = slot.waker.take() {
                                        scratch.wakers.push(w);
                                    }
                                }
                            }
                        }
                    }
                }

                // Release any raced resources and wake tasks strictly outside the slab mutex.
                // Releasing a gate lease or lane permit can synchronously grant another waiter
                // on this CQ, so re-drain if any release occurred.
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

    /// Cancels an abandoned slot safely: marks `cancelling = true` under the
    /// slab lock so `drain_events` cannot reuse `slc_op_storage_t` / `slc_cq_node_t`
    /// while `slc_op_cancel(op)` or `slc_committer_cancel_window_watch()` runs,
    /// then releases any already-drained resource strictly outside the slab lock.
    pub(crate) fn abandon_and_cancel(&self, idx: usize, gen: u32) {
        let mut gate_release: Option<(Arc<GateInner>, slc_lease_token_t)> = None;
        let mut lane_release: Option<(Arc<LaneInner>, slc_permit_token_t)> = None;
        let mut watch_to_cancel: Option<(Arc<CommitterInner>, slc_window_watch_token_t)> = None;
        let op_to_cancel: slc_op_t;

        {
            let mut slab = self.slab.lock().expect("slab mutex poisoned");
            if idx >= slab.slots.len()
                || !slab.slots[idx].in_use
                || slab.slots[idx].generation != gen
            {
                return;
            }
            let slot = &mut slab.slots[idx];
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
                    slab.release_slot(idx);
                }
                op_to_cancel = ptr::null_mut();
            } else if slot.cq_done {
                if !slot.cancelling {
                    slab.release_slot(idx);
                }
                op_to_cancel = ptr::null_mut();
            } else if !slot.op.is_null() && !slot.cancelling {
                slot.cancelling = true;
                op_to_cancel = slot.op;
            } else {
                if let SlotCleanup::CommitterWatch {
                    ref committer,
                    token,
                } = slot.cleanup
                {
                    if token != 0 && !slot.cancelling {
                        slot.cancelling = true;
                        watch_to_cancel = Some((Arc::clone(committer), token));
                    }
                }
                op_to_cancel = ptr::null_mut();
            }
        }

        // Perform resource releases and cancellations strictly outside the slab lock.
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
            let mut slab = self.slab.lock().expect("slab mutex poisoned");
            if idx < slab.slots.len()
                && slab.slots[idx].in_use
                && slab.slots[idx].generation == gen
            {
                let slot = &mut slab.slots[idx];
                slot.cancelling = false;
                if slot.cq_done {
                    slab.release_slot(idx);
                }
            }
        }
        if let Some((committer, token)) = watch_to_cancel {
            let mut cancelled = false;
            let rc = unsafe {
                slc_committer_cancel_window_watch(committer.raw, token, &mut cancelled)
            };
            let disarmed = rc == SLC_OK && cancelled;
            let mut slab = self.slab.lock().expect("slab mutex poisoned");
            if idx < slab.slots.len()
                && slab.slots[idx].in_use
                && slab.slots[idx].generation == gen
            {
                let slot = &mut slab.slots[idx];
                slot.cancelling = false;
                if disarmed || slot.cq_done {
                    slab.release_slot(idx);
                }
            }
        }
    }
}

/// Cross-platform Tokio driver wrapping a Sluice `CompletionQueue` and a fixed
/// pre-allocated `OpSlot` slab (`AsyncFd` on Unix, loopback `UdpSocket` / `Notify`
/// on Windows).
pub struct TokioCqDriver {
    inner: Arc<CqSlabInner>,
    drain_task: Option<JoinHandle<()>>,
}

impl TokioCqDriver {
    /// Creates a new driver with a fixed `slot_capacity` slab (default e.g. 256).
    /// Must be called from inside a Tokio runtime.
    pub fn new(slot_capacity: usize) -> Result<Self> {
        let cap = slot_capacity.max(1);
        #[cfg(unix)]
        let wake = Arc::new(
            WakeTransport::new().map_err(|_| SluiceError::new(SLC_ERR_INTERNAL))?,
        );
        #[cfg(not(unix))]
        let (wake, non_unix_rx) = {
            let (wt, rx) =
                WakeTransport::new().map_err(|_| SluiceError::new(SLC_ERR_INTERNAL))?;
            (Arc::new(wt), rx)
        };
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

        let shutdown = Arc::new(Notify::new());
        let inner = Arc::new(CqSlabInner {
            cq,
            wake: Arc::clone(&wake),
            shutdown: Arc::clone(&shutdown),
            drain_mu: Mutex::new(DrainScratch::default()),
            slab: Mutex::new(SlabInner::new(cap)),
            closing: AtomicBool::new(false),
        });

        #[cfg(unix)]
        let drain_task = {
            #[allow(deprecated)]
            let fd = AsyncFd::new(wake).map_err(|_| SluiceError::new(SLC_ERR_INTERNAL))?;
            let weak_inner: Weak<CqSlabInner> = Arc::downgrade(&inner);
            tokio::spawn(async move {
                loop {
                    tokio::select! {
                        biased;
                        _ = shutdown.notified() => {
                            if let Some(inner) = weak_inner.upgrade() {
                                inner.wake.drain_fd();
                                inner.drain_events();
                            }
                            break;
                        }
                        ready = fd.readable() => {
                            match ready {
                                Ok(mut guard) => {
                                    // Clear readiness FIRST so any edge arriving during
                                    // drain_fd()/drain_events() triggers a fresh wakeup.
                                    guard.clear_ready();
                                    let Some(inner) = weak_inner.upgrade() else {
                                        break;
                                    };
                                    inner.wake.drain_fd();
                                    inner.drain_events();
                                }
                                Err(_) => break,
                            }
                        }
                    }
                }
            })
        };

        #[cfg(not(unix))]
        let drain_task = {
            let weak_inner: Weak<CqSlabInner> = Arc::downgrade(&inner);
            #[cfg(windows)]
            if let Some(udp_rx) = non_unix_rx {
                tokio::spawn(async move {
                    let mut buf = [0u8; 64];
                    loop {
                        tokio::select! {
                            biased;
                            _ = shutdown.notified() => {
                                while udp_rx.try_recv(&mut buf).is_ok() {}
                                if let Some(inner) = weak_inner.upgrade() {
                                    inner.wake.clear_notified();
                                    inner.drain_events();
                                }
                                break;
                            }
                            ready = udp_rx.readable() => {
                                match ready {
                                    Ok(()) => {
                                        while udp_rx.try_recv(&mut buf).is_ok() {}
                                        let Some(inner) = weak_inner.upgrade() else {
                                            break;
                                        };
                                        // Clear coalescing flag strictly BEFORE drain_events()
                                        // to uphold the Dekker fence with wake_fn.
                                        inner.wake.clear_notified();
                                        inner.drain_events();
                                    }
                                    Err(_) => break,
                                }
                            }
                        }
                    }
                })
            } else {
                tokio::spawn(async move {
                    loop {
                        tokio::select! {
                            biased;
                            _ = shutdown.notified() => {
                                if let Some(inner) = weak_inner.upgrade() {
                                    inner.wake.clear_notified();
                                    inner.drain_events();
                                }
                                break;
                            }
                            _ = wake.notify.notified() => {
                                let Some(inner) = weak_inner.upgrade() else {
                                    break;
                                };
                                inner.wake.clear_notified();
                                inner.drain_events();
                            }
                        }
                    }
                })
            }
            #[cfg(not(windows))]
            {
                let _ = non_unix_rx;
                tokio::spawn(async move {
                    loop {
                        tokio::select! {
                            biased;
                            _ = shutdown.notified() => {
                                if let Some(inner) = weak_inner.upgrade() {
                                    inner.wake.clear_notified();
                                    inner.drain_events();
                                }
                                break;
                            }
                            _ = wake.notify.notified() => {
                                let Some(inner) = weak_inner.upgrade() else {
                                    break;
                                };
                                // Clear coalescing flag strictly BEFORE drain_events() so
                                // any wake_fn edge arriving during drain stores a fresh permit.
                                inner.wake.clear_notified();
                                inner.drain_events();
                            }
                        }
                    }
                })
            }
        };

        Ok(Self {
            inner,
            drain_task: Some(drain_task),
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
    ) -> TokioGateFuture<'g> {
        TokioGateFuture::new(Arc::clone(&self.inner), gate, est_bytes, cls, ordinal)
    }

    pub fn acquire_permit<'l>(
        &self,
        lane: &'l TokenLane,
        cls: LaneClass,
        ordinal: u32,
    ) -> TokioLaneFuture<'l> {
        TokioLaneFuture::new(Arc::clone(&self.inner), lane, cls, ordinal)
    }

    pub fn sleep_ms(&self, engine: &Engine, delay_ms: u64) -> TokioSleepFuture {
        TokioSleepFuture::new(Arc::clone(&self.inner), Arc::clone(engine.inner()), delay_ms)
    }

    /// Asynchronously waits until `target_ordinal` enters `committer`'s logical
    /// reorder window (`slc_committer_watch_window_ex`, `SLUICE_1.9`).
    ///
    /// Also accepts [`SLC_COMMITTER_WATCH_NEXT_ADVANCE`] to wake on the next
    /// commit advance (or stream termination). Dropping the returned future
    /// cancels the watch by its generational token with zero slot/binding leaks.
    pub fn watch_window<T: Send>(
        &self,
        committer: &OrderedCommitter<T>,
        target_ordinal: u64,
    ) -> TokioWindowWatchFuture {
        TokioWindowWatchFuture::new(
            Arc::clone(&self.inner),
            Arc::clone(committer.inner()),
            target_ordinal,
        )
    }

    /// Asynchronously waits until `group` reaches the `Drained` state
    /// (`slc_group_notify_on_drained`). Dropping the returned future marks its
    /// heap-stable `OpSlot` abandoned so `drain_task` reclaims it safely on completion.
    pub fn group_drained(&self, group: &TaskGroup) -> TokioGroupDrainedFuture {
        TokioGroupDrainedFuture::new(Arc::clone(&self.inner), Arc::clone(group.inner()))
    }

    /// Returns the number of currently free slots in the fixed slab.
    pub fn free_slots(&self) -> usize {
        self.inner.slab.lock().expect("slab mutex poisoned").free.len()
    }

    /// Returns lock-free CQ stats.
    pub fn stats(&self) -> Result<slc_cq_stats_t> {
        let mut s = slc_cq_stats_t {
            struct_size: core::mem::size_of::<slc_cq_stats_t>() as u32,
            abi_version: SLC_CQ_STATS_ABI_VERSION,
            ..Default::default()
        };
        let rc = unsafe { slc_cq_get_stats(self.inner.cq, &mut s) };
        if rc == SLC_OK {
            Ok(s)
        } else {
            Err(SluiceError::new(rc))
        }
    }

    /// Gracefully shuts down the background drain task, cancels active slots,
    /// wakes all suspended futures with `SLC_ERR_ENGINE_CLOSING`, closes the CQ,
    /// and drains remaining events. Actual `slc_cq_destroy` is deferred until
    /// the last `Tokio*Future` and `TokioCqDriver` drop.
    pub async fn close(mut self) -> Result<()> {
        {
            let mut to_cancel_ops: Vec<(usize, u32, slc_op_t)> = Vec::new();
            let mut to_cancel_watches: Vec<(
                usize,
                u32,
                Arc<CommitterInner>,
                slc_window_watch_token_t,
            )> = Vec::new();
            let mut wakers_to_wake: Vec<Waker> = Vec::new();
            {
                let mut slab = self.inner.slab.lock().expect("slab mutex poisoned");
                self.inner.closing.store(true, Ordering::Release);
                for (idx, slot) in slab.slots.iter_mut().enumerate() {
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
                            } else if let SlotCleanup::CommitterWatch {
                                ref committer,
                                token,
                            } = slot.cleanup
                            {
                                if token != 0 {
                                    slot.cancelling = true;
                                    to_cancel_watches.push((
                                        idx,
                                        slot.generation,
                                        Arc::clone(committer),
                                        token,
                                    ));
                                }
                            }
                            // Note: `SlotCleanup::GroupDrained` has no C cancel API;
                            // marking `slot.abandoned = true` and waking its waker lets
                            // the awaiting future immediately return `SLC_ERR_ENGINE_CLOSING`,
                            // while `drain_events` / `CqSlabInner::drop` reclaims the slot.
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
            let mut watch_results: Vec<(usize, u32, bool)> =
                Vec::with_capacity(to_cancel_watches.len());
            for (idx, gen, committer, token) in to_cancel_watches {
                let mut cancelled = false;
                let rc = unsafe {
                    slc_committer_cancel_window_watch(committer.raw, token, &mut cancelled)
                };
                watch_results.push((idx, gen, rc == SLC_OK && cancelled));
            }
            if !to_cancel_ops.is_empty() || !watch_results.is_empty() {
                let mut slab = self.inner.slab.lock().expect("slab mutex poisoned");
                for (idx, gen, _) in to_cancel_ops {
                    if idx < slab.slots.len()
                        && slab.slots[idx].in_use
                        && slab.slots[idx].generation == gen
                    {
                        let slot = &mut slab.slots[idx];
                        slot.cancelling = false;
                        if slot.cq_done {
                            slab.release_slot(idx);
                        }
                    }
                }
                for (idx, gen, cancelled) in watch_results {
                    if idx < slab.slots.len()
                        && slab.slots[idx].in_use
                        && slab.slots[idx].generation == gen
                    {
                        let slot = &mut slab.slots[idx];
                        slot.cancelling = false;
                        if cancelled || slot.cq_done {
                            slab.release_slot(idx);
                        }
                    }
                }
            }
            unsafe {
                let _ = slc_cq_close(self.inner.cq);
            }
            self.inner.shutdown.notify_one();
        }
        if let Some(handle) = self.drain_task.take() {
            let _ = handle.await;
        }
        self.inner.drain_events_inner(true);
        Ok(())
    }
}

impl Drop for TokioCqDriver {
    fn drop(&mut self) {
        let wakers_to_wake: Vec<Waker> = {
            let mut slab = self.inner.slab.lock().expect("slab mutex poisoned");
            self.inner.closing.store(true, Ordering::Release);
            slab.slots
                .iter_mut()
                .filter_map(|slot| if slot.in_use { slot.waker.take() } else { None })
                .collect()
        };
        for w in wakers_to_wake {
            w.wake();
        }
        self.inner.shutdown.notify_one();
        if let Some(handle) = self.drain_task.take() {
            handle.abort();
        }
        // `slc_cq_close`, final `drain_events`, and `slc_cq_destroy` run in
        // `CqSlabInner::drop` once all futures and upgraded drain refs exit.
    }
}

/* --------------------------------------------------------------------------
 * TokioGateFuture<'g>
 * -------------------------------------------------------------------------- */
pub struct TokioGateFuture<'g> {
    cq_inner: Arc<CqSlabInner>,
    gate: &'g ByteGate,
    est_bytes: i64,
    cls: LaneClass,
    ordinal: u32,
    slot: Option<(usize, u32)>,
    done: bool,
}

impl<'g> TokioGateFuture<'g> {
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

impl<'g> Future for TokioGateFuture<'g> {
    type Output = Result<Lease<'g>>;

    fn poll(mut self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<Self::Output> {
        if self.done {
            return Poll::Ready(Err(SluiceError::new(SLC_ERR_INVALID_ARG)));
        }
        if let Some((idx, gen)) = self.slot {
            let mut need_cancel_for_close = false;
            let outcome = {
                let mut slab = self.cq_inner.slab.lock().expect("slab mutex poisoned");
                let slot = &mut slab.slots[idx];
                if slot.in_use && slot.generation == gen {
                    if let Some(SlotResult::Gate { ec, lease }) = slot.result.take() {
                        slab.release_slot(idx);
                        Some(if ec == SLC_OK {
                            Ok(lease)
                        } else {
                            Err(SluiceError::new(ec))
                        })
                    } else if slot.abandoned {
                        Some(Err(SluiceError::new(SLC_ERR_ENGINE_CLOSING)))
                    } else if self.cq_inner.closing.load(Ordering::Acquire) {
                        need_cancel_for_close = true;
                        Some(Err(SluiceError::new(SLC_ERR_ENGINE_CLOSING)))
                    } else {
                        slot.waker = Some(cx.waker().clone());
                        return Poll::Pending;
                    }
                } else {
                    Some(Err(SluiceError::new(SLC_ERR_ENGINE_CLOSING)))
                }
            };
            if need_cancel_for_close {
                self.cq_inner.abandon_and_cancel(idx, gen);
            }
            if let Some(res) = outcome {
                self.slot = None;
                self.done = true;
                return Poll::Ready(res.map(|lease| Lease::from_raw(self.gate, lease)));
            }
        }

        // Check closing flag before attempting the non-blocking fast path so
        // acquires on a closing driver always return SLC_ERR_ENGINE_CLOSING.
        if self.cq_inner.closing.load(Ordering::Acquire) {
            self.done = true;
            return Poll::Ready(Err(SluiceError::new(SLC_ERR_ENGINE_CLOSING)));
        }

        // Lock-free try-acquire fast path avoids slab mutex contention when uncontended.
        // `ByteGateCore::try_acquire` enforces a zero-alloc contract and returns
        // `SLC_ERR_NO_MEM` when the initial lease slot table (default 64) is full;
        // fall through to `slc_gate_acquire_async_ex` so the table can grow.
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

        // Check closing flag, allocate slab slot, and register waker in one lock acquisition.
        let alloc = {
            let mut slab = self.cq_inner.slab.lock().expect("slab mutex poisoned");
            if self.cq_inner.closing.load(Ordering::Acquire) {
                Err(SLC_ERR_ENGINE_CLOSING)
            } else if let Some((idx, gen, storage_ptr, _cq_node_ptr)) =
                slab.alloc(SlotCleanup::Gate(Arc::clone(self.gate.inner()), None))
            {
                slab.slots[idx].waker = Some(cx.waker().clone());
                Ok((idx, gen, storage_ptr))
            } else {
                Err(SLC_ERR_OVERLOADED)
            }
        };
        let (idx, gen, storage_ptr) = match alloc {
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
                self.cq_inner
                    .slab
                    .lock()
                    .expect("slab mutex poisoned")
                    .release_slot(idx);
                self.done = true;
                Poll::Ready(Ok(Lease::from_raw(self.gate, out_lease)))
            }
            SLC_PENDING => {
                let mut need_cancel_for_close = false;
                let outcome = {
                    let mut slab = self.cq_inner.slab.lock().expect("slab mutex poisoned");
                    if slab.slots[idx].in_use && slab.slots[idx].generation == gen {
                        slab.slots[idx].op = out_op;
                        if let Some(SlotResult::Gate { ec, lease }) = slab.slots[idx].result.take()
                        {
                            slab.release_slot(idx);
                            Some(if ec == SLC_OK {
                                Ok(lease)
                            } else {
                                Err(SluiceError::new(ec))
                            })
                        } else if slab.slots[idx].abandoned
                            || self.cq_inner.closing.load(Ordering::Acquire)
                        {
                            need_cancel_for_close = true;
                            Some(Err(SluiceError::new(SLC_ERR_ENGINE_CLOSING)))
                        } else {
                            None
                        }
                    } else {
                        Some(Err(SluiceError::new(SLC_ERR_ENGINE_CLOSING)))
                    }
                };
                if need_cancel_for_close {
                    self.cq_inner.abandon_and_cancel(idx, gen);
                }
                match outcome {
                    Some(res) => {
                        self.done = true;
                        Poll::Ready(res.map(|lease| Lease::from_raw(self.gate, lease)))
                    }
                    None => {
                        self.slot = Some((idx, gen));
                        Poll::Pending
                    }
                }
            }
            err => {
                self.cq_inner
                    .slab
                    .lock()
                    .expect("slab mutex poisoned")
                    .release_slot(idx);
                self.done = true;
                Poll::Ready(Err(SluiceError::new(err)))
            }
        }
    }
}

impl Drop for TokioGateFuture<'_> {
    fn drop(&mut self) {
        if let Some((idx, gen)) = self.slot.take() {
            self.cq_inner.abandon_and_cancel(idx, gen);
        }
    }
}

/* --------------------------------------------------------------------------
 * TokioLaneFuture<'l>
 * -------------------------------------------------------------------------- */
pub struct TokioLaneFuture<'l> {
    cq_inner: Arc<CqSlabInner>,
    lane: &'l TokenLane,
    cls: LaneClass,
    ordinal: u32,
    slot: Option<(usize, u32)>,
    done: bool,
}

impl<'l> TokioLaneFuture<'l> {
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

impl<'l> Future for TokioLaneFuture<'l> {
    type Output = Result<Permit<'l>>;

    fn poll(mut self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<Self::Output> {
        if self.done {
            return Poll::Ready(Err(SluiceError::new(SLC_ERR_INVALID_ARG)));
        }
        if let Some((idx, gen)) = self.slot {
            let mut need_cancel_for_close = false;
            let outcome = {
                let mut slab = self.cq_inner.slab.lock().expect("slab mutex poisoned");
                let slot = &mut slab.slots[idx];
                if slot.in_use && slot.generation == gen {
                    if let Some(SlotResult::Lane {
                        ec,
                        permit_token,
                        permit_id,
                    }) = slot.result.take()
                    {
                        slab.release_slot(idx);
                        Some(if ec == SLC_OK {
                            Ok((permit_token, permit_id))
                        } else {
                            Err(SluiceError::new(ec))
                        })
                    } else if slot.abandoned {
                        Some(Err(SluiceError::new(SLC_ERR_ENGINE_CLOSING)))
                    } else if self.cq_inner.closing.load(Ordering::Acquire) {
                        need_cancel_for_close = true;
                        Some(Err(SluiceError::new(SLC_ERR_ENGINE_CLOSING)))
                    } else {
                        slot.waker = Some(cx.waker().clone());
                        return Poll::Pending;
                    }
                } else {
                    Some(Err(SluiceError::new(SLC_ERR_ENGINE_CLOSING)))
                }
            };
            if need_cancel_for_close {
                self.cq_inner.abandon_and_cancel(idx, gen);
            }
            if let Some(res) = outcome {
                self.slot = None;
                self.done = true;
                return Poll::Ready(res.map(|(tok, pid)| Permit::from_raw(self.lane, tok, pid)));
            }
        }

        // Check closing flag before attempting the non-blocking fast path so
        // acquires on a closing driver always return SLC_ERR_ENGINE_CLOSING.
        if self.cq_inner.closing.load(Ordering::Acquire) {
            self.done = true;
            return Poll::Ready(Err(SluiceError::new(SLC_ERR_ENGINE_CLOSING)));
        }

        // Lock-free try-acquire fast path avoids slab mutex contention when uncontended.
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

        // Check closing flag, allocate slab slot, and register waker in one lock acquisition.
        let alloc = {
            let mut slab = self.cq_inner.slab.lock().expect("slab mutex poisoned");
            if self.cq_inner.closing.load(Ordering::Acquire) {
                Err(SLC_ERR_ENGINE_CLOSING)
            } else if let Some((idx, gen, storage_ptr, _cq_node_ptr)) =
                slab.alloc(SlotCleanup::Lane(Arc::clone(self.lane.inner()), None))
            {
                slab.slots[idx].waker = Some(cx.waker().clone());
                Ok((idx, gen, storage_ptr))
            } else {
                Err(SLC_ERR_OVERLOADED)
            }
        };
        let (idx, gen, storage_ptr) = match alloc {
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
                self.cq_inner
                    .slab
                    .lock()
                    .expect("slab mutex poisoned")
                    .release_slot(idx);
                self.done = true;
                Poll::Ready(Ok(Permit::from_raw(
                    self.lane,
                    out_permit.token,
                    out_permit.permit_id,
                )))
            }
            SLC_PENDING => {
                let mut need_cancel_for_close = false;
                let outcome = {
                    let mut slab = self.cq_inner.slab.lock().expect("slab mutex poisoned");
                    if slab.slots[idx].in_use && slab.slots[idx].generation == gen {
                        slab.slots[idx].op = out_op;
                        if let Some(SlotResult::Lane {
                            ec,
                            permit_token,
                            permit_id,
                        }) = slab.slots[idx].result.take()
                        {
                            slab.release_slot(idx);
                            Some(if ec == SLC_OK {
                                Ok((permit_token, permit_id))
                            } else {
                                Err(SluiceError::new(ec))
                            })
                        } else if slab.slots[idx].abandoned
                            || self.cq_inner.closing.load(Ordering::Acquire)
                        {
                            need_cancel_for_close = true;
                            Some(Err(SluiceError::new(SLC_ERR_ENGINE_CLOSING)))
                        } else {
                            None
                        }
                    } else {
                        Some(Err(SluiceError::new(SLC_ERR_ENGINE_CLOSING)))
                    }
                };
                if need_cancel_for_close {
                    self.cq_inner.abandon_and_cancel(idx, gen);
                }
                match outcome {
                    Some(res) => {
                        self.done = true;
                        Poll::Ready(res.map(|(tok, pid)| Permit::from_raw(self.lane, tok, pid)))
                    }
                    None => {
                        self.slot = Some((idx, gen));
                        Poll::Pending
                    }
                }
            }
            err => {
                self.cq_inner
                    .slab
                    .lock()
                    .expect("slab mutex poisoned")
                    .release_slot(idx);
                self.done = true;
                Poll::Ready(Err(SluiceError::new(err)))
            }
        }
    }
}

impl Drop for TokioLaneFuture<'_> {
    fn drop(&mut self) {
        if let Some((idx, gen)) = self.slot.take() {
            self.cq_inner.abandon_and_cancel(idx, gen);
        }
    }
}

/* --------------------------------------------------------------------------
 * TokioSleepFuture
 * -------------------------------------------------------------------------- */
pub struct TokioSleepFuture {
    cq_inner: Arc<CqSlabInner>,
    engine: Arc<EngineInner>,
    delay_ms: u64,
    slot: Option<(usize, u32)>,
    done: bool,
}

unsafe impl Send for TokioSleepFuture {}

impl TokioSleepFuture {
    fn new(cq_inner: Arc<CqSlabInner>, engine: Arc<EngineInner>, delay_ms: u64) -> Self {
        Self {
            cq_inner,
            engine,
            delay_ms,
            slot: None,
            done: false,
        }
    }
}

impl Future for TokioSleepFuture {
    type Output = Result<()>;

    fn poll(mut self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<Self::Output> {
        if self.done {
            return Poll::Ready(Err(SluiceError::new(SLC_ERR_INVALID_ARG)));
        }
        if let Some((idx, gen)) = self.slot {
            let mut need_cancel_for_close = false;
            let outcome = {
                let mut slab = self.cq_inner.slab.lock().expect("slab mutex poisoned");
                let slot = &mut slab.slots[idx];
                if slot.in_use && slot.generation == gen {
                    if let Some(SlotResult::Timer { ec }) = slot.result.take() {
                        slab.release_slot(idx);
                        Some(if ec == SLC_OK {
                            Ok(())
                        } else {
                            Err(SluiceError::new(ec))
                        })
                    } else if slot.abandoned {
                        Some(Err(SluiceError::new(SLC_ERR_ENGINE_CLOSING)))
                    } else if self.cq_inner.closing.load(Ordering::Acquire) {
                        need_cancel_for_close = true;
                        Some(Err(SluiceError::new(SLC_ERR_ENGINE_CLOSING)))
                    } else {
                        slot.waker = Some(cx.waker().clone());
                        return Poll::Pending;
                    }
                } else {
                    Some(Err(SluiceError::new(SLC_ERR_ENGINE_CLOSING)))
                }
            };
            if need_cancel_for_close {
                self.cq_inner.abandon_and_cancel(idx, gen);
            }
            if let Some(res) = outcome {
                self.slot = None;
                self.done = true;
                return Poll::Ready(res);
            }
        }

        let mut attrs = unsafe { core::mem::zeroed::<slc_op_attrs_t>() };
        let init_rc = unsafe { slc_op_attrs_init(&mut attrs, core::mem::size_of_val(&attrs)) };
        if init_rc != SLC_OK {
            self.done = true;
            return Poll::Ready(Err(SluiceError::new(init_rc)));
        }

        // Check closing flag, allocate slab slot, and register waker in one lock acquisition.
        let alloc = {
            let mut slab = self.cq_inner.slab.lock().expect("slab mutex poisoned");
            if self.cq_inner.closing.load(Ordering::Acquire) {
                Err(SLC_ERR_ENGINE_CLOSING)
            } else if let Some((idx, gen, storage_ptr, _cq_node_ptr)) =
                slab.alloc(SlotCleanup::Timer(Arc::clone(&self.engine)))
            {
                slab.slots[idx].waker = Some(cx.waker().clone());
                Ok((idx, gen, storage_ptr))
            } else {
                Err(SLC_ERR_OVERLOADED)
            }
        };
        let (idx, gen, storage_ptr) = match alloc {
            Ok(t) => t,
            Err(code) => {
                self.done = true;
                return Poll::Ready(Err(SluiceError::new(code)));
            }
        };
        attrs.cq_or_null = self.cq_inner.cq;
        attrs.user_tag = OpSlot::encode_tag(idx, gen);

        let mut out_op: slc_op_t = ptr::null_mut();
        let rc = unsafe {
            slc_timer_arm_op(
                self.engine.raw,
                self.delay_ms,
                SLC_TIMER_ARM_RELATIVE_MS,
                &attrs,
                storage_ptr,
                None,
                ptr::null_mut(),
                &mut out_op,
            )
        };
        match rc {
            SLC_PENDING => {
                let mut need_cancel_for_close = false;
                let outcome = {
                    let mut slab = self.cq_inner.slab.lock().expect("slab mutex poisoned");
                    if slab.slots[idx].in_use && slab.slots[idx].generation == gen {
                        slab.slots[idx].op = out_op;
                        if let Some(SlotResult::Timer { ec }) = slab.slots[idx].result.take() {
                            slab.release_slot(idx);
                            Some(if ec == SLC_OK {
                                Ok(())
                            } else {
                                Err(SluiceError::new(ec))
                            })
                        } else if slab.slots[idx].abandoned
                            || self.cq_inner.closing.load(Ordering::Acquire)
                        {
                            need_cancel_for_close = true;
                            Some(Err(SluiceError::new(SLC_ERR_ENGINE_CLOSING)))
                        } else {
                            None
                        }
                    } else {
                        Some(Err(SluiceError::new(SLC_ERR_ENGINE_CLOSING)))
                    }
                };
                if need_cancel_for_close {
                    self.cq_inner.abandon_and_cancel(idx, gen);
                }
                match outcome {
                    Some(res) => {
                        self.done = true;
                        Poll::Ready(res)
                    }
                    None => {
                        self.slot = Some((idx, gen));
                        Poll::Pending
                    }
                }
            }
            SLC_OK => {
                self.cq_inner
                    .slab
                    .lock()
                    .expect("slab mutex poisoned")
                    .release_slot(idx);
                self.done = true;
                Poll::Ready(Ok(()))
            }
            err => {
                self.cq_inner
                    .slab
                    .lock()
                    .expect("slab mutex poisoned")
                    .release_slot(idx);
                self.done = true;
                Poll::Ready(Err(SluiceError::new(err)))
            }
        }
    }
}

impl Drop for TokioSleepFuture {
    fn drop(&mut self) {
        if let Some((idx, gen)) = self.slot.take() {
            self.cq_inner.abandon_and_cancel(idx, gen);
        }
    }
}

/* --------------------------------------------------------------------------
 * TokioWindowWatchFuture (SLUICE_1.9 multi-slot watch_window_ex)
 * -------------------------------------------------------------------------- */
pub struct TokioWindowWatchFuture {
    cq_inner: Arc<CqSlabInner>,
    committer: Arc<CommitterInner>,
    target_ordinal: u64,
    slot: Option<(usize, u32)>,
    done: bool,
}

unsafe impl Send for TokioWindowWatchFuture {}

impl TokioWindowWatchFuture {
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

impl Future for TokioWindowWatchFuture {
    type Output = Result<()>;

    fn poll(mut self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<Self::Output> {
        if self.done {
            return Poll::Ready(Err(SluiceError::new(SLC_ERR_INVALID_ARG)));
        }
        if let Some((idx, gen)) = self.slot {
            let mut need_cancel_for_close = false;
            let outcome = {
                let mut slab = self.cq_inner.slab.lock().expect("slab mutex poisoned");
                let slot = &mut slab.slots[idx];
                if slot.in_use && slot.generation == gen {
                    if let Some(SlotResult::WindowWatch { ec }) = slot.result.take() {
                        slab.release_slot(idx);
                        Some(if ec == SLC_OK {
                            Ok(())
                        } else {
                            Err(SluiceError::new(ec))
                        })
                    } else if slot.abandoned {
                        Some(Err(SluiceError::new(SLC_ERR_ENGINE_CLOSING)))
                    } else if self.cq_inner.closing.load(Ordering::Acquire) {
                        need_cancel_for_close = true;
                        Some(Err(SluiceError::new(SLC_ERR_ENGINE_CLOSING)))
                    } else {
                        slot.waker = Some(cx.waker().clone());
                        return Poll::Pending;
                    }
                } else {
                    Some(Err(SluiceError::new(SLC_ERR_ENGINE_CLOSING)))
                }
            };
            if need_cancel_for_close {
                self.cq_inner.abandon_and_cancel(idx, gen);
            }
            if let Some(res) = outcome {
                self.slot = None;
                self.done = true;
                return Poll::Ready(res);
            }
        }

        // Check closing flag, allocate slab slot, and register waker in one lock acquisition.
        let alloc = {
            let mut slab = self.cq_inner.slab.lock().expect("slab mutex poisoned");
            if self.cq_inner.closing.load(Ordering::Acquire) {
                Err(SLC_ERR_ENGINE_CLOSING)
            } else if let Some((idx, gen, _storage_ptr, cq_node_ptr)) = slab.alloc(
                SlotCleanup::CommitterWatch {
                    committer: Arc::clone(&self.committer),
                    token: 0,
                },
            ) {
                slab.slots[idx].waker = Some(cx.waker().clone());
                Ok((idx, gen, cq_node_ptr))
            } else {
                Err(SLC_ERR_OVERLOADED)
            }
        };
        let (idx, gen, cq_node_ptr) = match alloc {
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
                self.cq_inner
                    .slab
                    .lock()
                    .expect("slab mutex poisoned")
                    .release_slot(idx);
                self.done = true;
                Poll::Ready(Ok(()))
            }
            SLC_PENDING => {
                let mut need_cancel_for_close = false;
                let outcome = {
                    let mut slab = self.cq_inner.slab.lock().expect("slab mutex poisoned");
                    if slab.slots[idx].in_use && slab.slots[idx].generation == gen {
                        if let SlotCleanup::CommitterWatch {
                            token: ref mut slot_tok,
                            ..
                        } = slab.slots[idx].cleanup
                        {
                            *slot_tok = token;
                        }
                        if let Some(SlotResult::WindowWatch { ec }) = slab.slots[idx].result.take()
                        {
                            slab.release_slot(idx);
                            Some(if ec == SLC_OK {
                                Ok(())
                            } else {
                                Err(SluiceError::new(ec))
                            })
                        } else if slab.slots[idx].abandoned
                            || self.cq_inner.closing.load(Ordering::Acquire)
                        {
                            need_cancel_for_close = true;
                            Some(Err(SluiceError::new(SLC_ERR_ENGINE_CLOSING)))
                        } else {
                            None
                        }
                    } else {
                        Some(Err(SluiceError::new(SLC_ERR_ENGINE_CLOSING)))
                    }
                };
                if need_cancel_for_close {
                    self.cq_inner.abandon_and_cancel(idx, gen);
                }
                match outcome {
                    Some(res) => {
                        self.done = true;
                        Poll::Ready(res)
                    }
                    None => {
                        self.slot = Some((idx, gen));
                        Poll::Pending
                    }
                }
            }
            err => {
                self.cq_inner
                    .slab
                    .lock()
                    .expect("slab mutex poisoned")
                    .release_slot(idx);
                self.done = true;
                Poll::Ready(Err(SluiceError::new(err)))
            }
        }
    }
}

impl Drop for TokioWindowWatchFuture {
    fn drop(&mut self) {
        if let Some((idx, gen)) = self.slot.take() {
            self.cq_inner.abandon_and_cancel(idx, gen);
        }
    }
}

/* --------------------------------------------------------------------------
 * TokioGroupDrainedFuture (slc_group_notify_on_drained)
 * -------------------------------------------------------------------------- */
pub struct TokioGroupDrainedFuture {
    cq_inner: Arc<CqSlabInner>,
    group: Arc<GroupInner>,
    slot: Option<(usize, u32)>,
    done: bool,
}

unsafe impl Send for TokioGroupDrainedFuture {}

impl TokioGroupDrainedFuture {
    fn new(cq_inner: Arc<CqSlabInner>, group: Arc<GroupInner>) -> Self {
        Self {
            cq_inner,
            group,
            slot: None,
            done: false,
        }
    }
}

impl Future for TokioGroupDrainedFuture {
    type Output = Result<()>;

    fn poll(mut self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<Self::Output> {
        if self.done {
            return Poll::Ready(Err(SluiceError::new(SLC_ERR_INVALID_ARG)));
        }
        if let Some((idx, gen)) = self.slot {
            let mut need_cancel_for_close = false;
            let outcome = {
                let mut slab = self.cq_inner.slab.lock().expect("slab mutex poisoned");
                let slot = &mut slab.slots[idx];
                if slot.in_use && slot.generation == gen {
                    if let Some(SlotResult::GroupDrained { ec }) = slot.result.take() {
                        slab.release_slot(idx);
                        Some(if ec == SLC_OK {
                            Ok(())
                        } else {
                            Err(SluiceError::new(ec))
                        })
                    } else if slot.abandoned {
                        Some(Err(SluiceError::new(SLC_ERR_ENGINE_CLOSING)))
                    } else if self.cq_inner.closing.load(Ordering::Acquire) {
                        need_cancel_for_close = true;
                        Some(Err(SluiceError::new(SLC_ERR_ENGINE_CLOSING)))
                    } else {
                        slot.waker = Some(cx.waker().clone());
                        return Poll::Pending;
                    }
                } else {
                    Some(Err(SluiceError::new(SLC_ERR_ENGINE_CLOSING)))
                }
            };
            if need_cancel_for_close {
                self.cq_inner.abandon_and_cancel(idx, gen);
            }
            if let Some(res) = outcome {
                self.slot = None;
                self.done = true;
                return Poll::Ready(res);
            }
        }

        let alloc = {
            let mut slab = self.cq_inner.slab.lock().expect("slab mutex poisoned");
            if self.cq_inner.closing.load(Ordering::Acquire) {
                Err(SLC_ERR_ENGINE_CLOSING)
            } else if let Some((idx, gen, _storage_ptr, cq_node_ptr)) =
                slab.alloc(SlotCleanup::GroupDrained(Arc::clone(&self.group)))
            {
                slab.slots[idx].waker = Some(cx.waker().clone());
                Ok((idx, gen, cq_node_ptr))
            } else {
                Err(SLC_ERR_OVERLOADED)
            }
        };
        let (idx, gen, cq_node_ptr) = match alloc {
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
            let mut need_cancel_for_close = false;
            let outcome = {
                let mut slab = self.cq_inner.slab.lock().expect("slab mutex poisoned");
                if slab.slots[idx].in_use && slab.slots[idx].generation == gen {
                    if let Some(SlotResult::GroupDrained { ec }) = slab.slots[idx].result.take() {
                        slab.release_slot(idx);
                        Some(if ec == SLC_OK {
                            Ok(())
                        } else {
                            Err(SluiceError::new(ec))
                        })
                    } else if slab.slots[idx].abandoned
                        || self.cq_inner.closing.load(Ordering::Acquire)
                    {
                        need_cancel_for_close = true;
                        Some(Err(SluiceError::new(SLC_ERR_ENGINE_CLOSING)))
                    } else {
                        None
                    }
                } else {
                    Some(Err(SluiceError::new(SLC_ERR_ENGINE_CLOSING)))
                }
            };
            if need_cancel_for_close {
                self.cq_inner.abandon_and_cancel(idx, gen);
            }
            match outcome {
                Some(res) => {
                    self.done = true;
                    Poll::Ready(res)
                }
                None => {
                    self.slot = Some((idx, gen));
                    Poll::Pending
                }
            }
        } else {
            self.cq_inner
                .slab
                .lock()
                .expect("slab mutex poisoned")
                .release_slot(idx);
            self.done = true;
            Poll::Ready(Err(SluiceError::new(rc)))
        }
    }
}

impl Drop for TokioGroupDrainedFuture {
    fn drop(&mut self) {
        if let Some((idx, gen)) = self.slot.take() {
            self.cq_inner.abandon_and_cancel(idx, gen);
        }
    }
}
