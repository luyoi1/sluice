//! Tokio `AsyncFd` CompletionQueue driver with heap-stable `OpSlot` slab and
//! zero-spin `Drop` cancellation.

use core::ffi::c_void;
use core::future::Future;
use core::pin::Pin;
use core::ptr;
use core::sync::atomic::{AtomicBool, AtomicU8, Ordering};
use core::task::{Context, Poll, Waker};
use std::collections::VecDeque;
use std::io;
use std::os::unix::io::{AsRawFd, RawFd};
use std::sync::{Arc, Mutex};

use sluice_sys::*;
use tokio::io::unix::AsyncFd;
use tokio::task::JoinHandle;

use crate::error::{Result, SluiceError};
use crate::{ByteGate, Engine, GateInner, LaneClass, LaneInner, Lease, Permit, TokenLane};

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

struct WakeTransport {
    rfd: RawFd,
    wfd: RawFd,
    notified: AtomicU8,
}

impl WakeTransport {
    fn new() -> io::Result<Self> {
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
            const O_NONBLOCK: i32 = 0o4000;
            for fd in fds {
                unsafe {
                    let fd_fl = fcntl(fd, F_GETFD);
                    let fl = fcntl(fd, F_GETFL);
                    if fd_fl >= 0 {
                        let _ = fcntl(fd, F_SETFD, fd_fl | FD_CLOEXEC);
                    }
                    if fl >= 0 {
                        let _ = fcntl(fd, F_SETFL, fl | O_NONBLOCK);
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
    unsafe extern "C" fn wake_fn(ctx: *mut c_void) {
        let this = &*(ctx as *const WakeTransport);
        if this.notified.swap(1, Ordering::AcqRel) == 0 {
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

    fn drain_fd(&self) {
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

/* --------------------------------------------------------------------------
 * Pre-allocated heap-stable OpSlot slab
 * -------------------------------------------------------------------------- */
#[derive(Clone, Copy)]
enum SlotResult {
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
}

enum SlotCleanup {
    None,
    Gate(Arc<GateInner>),
    Lane(Arc<LaneInner>),
    Timer,
}

struct OpSlot {
    storage: Box<slc_op_storage_t>,
    op: slc_op_t,
    generation: u64,
    in_use: bool,
    abandoned: bool,
    waker: Option<Waker>,
    result: Option<SlotResult>,
    cleanup: SlotCleanup,
}

impl OpSlot {
    fn new() -> Self {
        Self {
            storage: Box::new(slc_op_storage_t { opaque: [0; 32] }),
            op: ptr::null_mut(),
            generation: 1,
            in_use: false,
            abandoned: false,
            waker: None,
            result: None,
            cleanup: SlotCleanup::None,
        }
    }

    #[inline]
    fn encode_tag(idx: usize, generation: u64) -> u64 {
        ((generation & 0xFFFF_FFFF) << 32) | (idx as u64 & 0xFFFF_FFFF)
    }

    #[inline]
    fn decode_tag(tag: u64) -> (usize, u64) {
        ((tag & 0xFFFF_FFFF) as usize, (tag >> 32) & 0xFFFF_FFFF)
    }
}

struct SlabInner {
    slots: Vec<OpSlot>,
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

    fn alloc(&mut self, cleanup: SlotCleanup) -> Option<(usize, u64, *mut slc_op_storage_t)> {
        let idx = self.free.pop_front()?;
        let slot = &mut self.slots[idx];
        slot.in_use = true;
        slot.abandoned = false;
        slot.op = ptr::null_mut();
        slot.waker = None;
        slot.result = None;
        slot.cleanup = cleanup;
        let gen = slot.generation;
        let storage_ptr: *mut slc_op_storage_t = &mut *slot.storage;
        Some((idx, gen, storage_ptr))
    }

    fn release_slot(&mut self, idx: usize) {
        let slot = &mut self.slots[idx];
        slot.in_use = false;
        slot.abandoned = false;
        slot.op = ptr::null_mut();
        slot.waker = None;
        slot.result = None;
        slot.cleanup = SlotCleanup::None;
        slot.generation = slot.generation.wrapping_add(1).max(1);
        self.free.push_back(idx);
    }
}

struct CqSlabInner {
    cq: slc_cq_t,
    // Kept alive until after slc_cq_destroy() returns SLC_OK (Lifetime C).
    _wake: Box<WakeTransport>,
    slab: Mutex<SlabInner>,
    closing: AtomicBool,
    destroyed: AtomicBool,
}

unsafe impl Send for CqSlabInner {}
unsafe impl Sync for CqSlabInner {}

impl CqSlabInner {
    fn drain_events(&self) -> usize {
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
        loop {
            let mut flags: u32 = 0;
            let n = unsafe { slc_cq_drain(self.cq, evs.as_mut_ptr(), evs.len(), &mut flags) };
            for ev in &evs[..n] {
                total += 1;
                let (idx, gen) = OpSlot::decode_tag(ev.user_tag);
                let mut wake_to_run: Option<Waker> = None;
                let mut gate_release: Option<(Arc<GateInner>, slc_lease_token_t)> = None;
                let mut lane_release: Option<(Arc<LaneInner>, slc_permit_token_t)> = None;

                {
                    let mut slab = self.slab.lock().expect("slab mutex poisoned");
                    if idx < slab.slots.len() {
                        let slot = &mut slab.slots[idx];
                        if slot.in_use && slot.generation == gen {
                            if slot.abandoned {
                                // Cancel-vs-grant race: release immediately (0 leaks!).
                                match core::mem::replace(&mut slot.cleanup, SlotCleanup::None) {
                                    SlotCleanup::Gate(g)
                                        if ev.kind == SLC_CQ_EVENT_GATE
                                            && ev.op_ec == SLC_OK
                                            && ev.lease != 0 =>
                                    {
                                        gate_release = Some((g, ev.lease));
                                    }
                                    SlotCleanup::Lane(l)
                                        if ev.kind == SLC_CQ_EVENT_LANE_PERMIT
                                            && ev.op_ec == SLC_OK =>
                                    {
                                        let mut permit = slc_lane_permit_t {
                                            token: 0,
                                            permit_id: 0,
                                            reserved0: 0,
                                            permit_ctx: ptr::null_mut(),
                                        };
                                        if unsafe { slc_cq_event_extract_permit(ev, &mut permit) }
                                            == SLC_OK
                                            && permit.token != 0
                                        {
                                            lane_release = Some((l, permit.token));
                                        }
                                    }
                                    _ => {}
                                }
                                slab.release_slot(idx);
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
                                    _ => SlotResult::Timer { ec: ev.op_ec },
                                };
                                slot.result = Some(res);
                                wake_to_run = slot.waker.take();
                            }
                        }
                    }
                }

                // Release any raced resource outside slab mutex.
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
                if let Some(w) = wake_to_run {
                    w.wake();
                }
            }
            if n == 0 && (flags & SLC_CQ_FLAG_MORE) == 0 {
                break;
            }
        }
        total
    }
}

/// Tokio `AsyncFd` driver wrapping a Sluice `CompletionQueue` and a fixed
/// pre-allocated `OpSlot` slab.
pub struct TokioCqDriver {
    inner: Arc<CqSlabInner>,
    stop_tx: Option<tokio::sync::oneshot::Sender<()>>,
    drain_task: Option<JoinHandle<()>>,
}

impl TokioCqDriver {
    /// Creates a new driver with a fixed `slot_capacity` slab (default e.g. 256).
    /// Must be called from inside a Tokio runtime.
    pub fn new(slot_capacity: usize) -> Result<Self> {
        let cap = slot_capacity.max(1);
        let wake = Box::new(
            WakeTransport::new().map_err(|_| SluiceError::new(SLC_ERR_INTERNAL))?,
        );
        let wake_ptr = (&*wake as *const WakeTransport) as *mut WakeTransport as *mut c_void;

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

        let inner = Arc::new(CqSlabInner {
            cq,
            _wake: wake,
            slab: Mutex::new(SlabInner::new(cap)),
            closing: AtomicBool::new(false),
            destroyed: AtomicBool::new(false),
        });

        #[allow(deprecated)]
        let fd = AsyncFd::new(inner._wake.as_raw_fd())
            .map_err(|_| {
                unsafe {
                    let _ = slc_cq_close(inner.cq);
                    let _ = slc_cq_destroy(inner.cq);
                }
                SluiceError::new(SLC_ERR_INTERNAL)
            })?;

        let (stop_tx, mut stop_rx) = tokio::sync::oneshot::channel::<()>();
        let task_inner = Arc::clone(&inner);
        let drain_task = tokio::spawn(async move {
            loop {
                tokio::select! {
                    biased;
                    _ = &mut stop_rx => {
                        task_inner._wake.drain_fd();
                        task_inner.drain_events();
                        break;
                    }
                    ready = fd.readable() => {
                        match ready {
                            Ok(mut guard) => {
                                task_inner._wake.drain_fd();
                                task_inner.drain_events();
                                guard.clear_ready();
                            }
                            Err(_) => break,
                        }
                    }
                }
            }
        });

        Ok(Self {
            inner,
            stop_tx: Some(stop_tx),
            drain_task: Some(drain_task),
        })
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
        TokioSleepFuture::new(Arc::clone(&self.inner), engine.raw(), delay_ms)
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

    /// Gracefully shuts down the background drain task, closes the CQ, drains
    /// remaining events (releasing any raced resources), and destroys the CQ.
    pub async fn close(mut self) -> Result<()> {
        self.inner.closing.store(true, Ordering::Release);
        // Mark & cancel all still-active slots.
        {
            let slab = self.inner.slab.lock().expect("slab mutex poisoned");
            for slot in &slab.slots {
                if slot.in_use && !slot.op.is_null() {
                    unsafe {
                        let _ = slc_op_cancel(slot.op);
                    }
                }
            }
        }
        unsafe {
            let _ = slc_cq_close(self.inner.cq);
        }
        if let Some(tx) = self.stop_tx.take() {
            let _ = tx.send(());
        }
        if let Some(handle) = self.drain_task.take() {
            let _ = handle.await;
        }
        self.inner.drain_events();
        let rc = if !self.inner.destroyed.swap(true, Ordering::AcqRel) {
            unsafe { slc_cq_destroy(self.inner.cq) }
        } else {
            SLC_OK
        };
        if rc == SLC_OK || rc == SLC_ERR_FORK_POISONED {
            Ok(())
        } else {
            Err(SluiceError::new(rc))
        }
    }
}

impl Drop for TokioCqDriver {
    fn drop(&mut self) {
        self.inner.closing.store(true, Ordering::Release);
        if let Some(tx) = self.stop_tx.take() {
            let _ = tx.send(());
        }
        if let Some(handle) = self.drain_task.take() {
            handle.abort();
        }
        if !self.inner.destroyed.swap(true, Ordering::AcqRel) {
            unsafe {
                let _ = slc_cq_close(self.inner.cq);
            }
            self.inner.drain_events();
            unsafe {
                let _ = slc_cq_destroy(self.inner.cq);
            }
        }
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
    slot: Option<(usize, u64)>,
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
                    } else {
                        slot.waker = Some(cx.waker().clone());
                        return Poll::Pending;
                    }
                } else {
                    Some(Err(SluiceError::new(SLC_ERR_INTERNAL)))
                }
            };
            if let Some(res) = outcome {
                self.slot = None;
                self.done = true;
                return Poll::Ready(res.map(|lease| Lease::from_raw(self.gate, lease)));
            }
        }

        // Allocate slab slot and submit async CQ acquire.
        let alloc = {
            let mut slab = self.cq_inner.slab.lock().expect("slab mutex poisoned");
            slab.alloc(SlotCleanup::Gate(Arc::clone(self.gate.inner())))
        };
        let (idx, gen, storage_ptr) = match alloc {
            Some(t) => t,
            None => {
                self.done = true;
                return Poll::Ready(Err(SluiceError::new(SLC_ERR_OVERLOADED)));
            }
        };

        let mut attrs = unsafe { core::mem::zeroed::<slc_op_attrs_t>() };
        let init_rc = unsafe { slc_op_attrs_init(&mut attrs, core::mem::size_of_val(&attrs)) };
        if init_rc != SLC_OK {
            self.cq_inner
                .slab
                .lock()
                .expect("slab mutex poisoned")
                .release_slot(idx);
            self.done = true;
            return Poll::Ready(Err(SluiceError::new(init_rc)));
        }
        attrs.cq_or_null = self.cq_inner.cq;
        attrs.user_tag = OpSlot::encode_tag(idx, gen);

        {
            let mut slab = self.cq_inner.slab.lock().expect("slab mutex poisoned");
            slab.slots[idx].waker = Some(cx.waker().clone());
        }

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
                        } else {
                            None
                        }
                    } else {
                        Some(Err(SluiceError::new(SLC_ERR_INTERNAL)))
                    }
                };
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
            let op_to_cancel = {
                let mut slab = self.cq_inner.slab.lock().expect("slab mutex poisoned");
                if idx < slab.slots.len()
                    && slab.slots[idx].in_use
                    && slab.slots[idx].generation == gen
                {
                    let slot = &mut slab.slots[idx];
                    // Non-blocking: mark abandoned and issue slc_op_cancel without spinning!
                    slot.abandoned = true;
                    slot.waker = None;
                    let op = slot.op;
                    if let Some(SlotResult::Gate { ec, lease }) = slot.result.take() {
                        let cleanup = core::mem::replace(&mut slot.cleanup, SlotCleanup::None);
                        slab.release_slot(idx);
                        if ec == SLC_OK && lease != 0 {
                            if let SlotCleanup::Gate(g) = cleanup {
                                unsafe {
                                    let _ = slc_gate_release(g.raw, lease);
                                }
                            }
                        }
                        return;
                    }
                    op
                } else {
                    ptr::null_mut()
                }
            };
            if !op_to_cancel.is_null() {
                unsafe {
                    let _ = slc_op_cancel(op_to_cancel);
                }
            }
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
    slot: Option<(usize, u64)>,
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
                    } else {
                        slot.waker = Some(cx.waker().clone());
                        return Poll::Pending;
                    }
                } else {
                    Some(Err(SluiceError::new(SLC_ERR_INTERNAL)))
                }
            };
            if let Some(res) = outcome {
                self.slot = None;
                self.done = true;
                return Poll::Ready(res.map(|(tok, pid)| Permit::from_raw(self.lane, tok, pid)));
            }
        }

        let alloc = {
            let mut slab = self.cq_inner.slab.lock().expect("slab mutex poisoned");
            slab.alloc(SlotCleanup::Lane(Arc::clone(self.lane.inner())))
        };
        let (idx, gen, storage_ptr) = match alloc {
            Some(t) => t,
            None => {
                self.done = true;
                return Poll::Ready(Err(SluiceError::new(SLC_ERR_OVERLOADED)));
            }
        };

        let mut attrs = unsafe { core::mem::zeroed::<slc_op_attrs_t>() };
        let init_rc = unsafe { slc_op_attrs_init(&mut attrs, core::mem::size_of_val(&attrs)) };
        if init_rc != SLC_OK {
            self.cq_inner
                .slab
                .lock()
                .expect("slab mutex poisoned")
                .release_slot(idx);
            self.done = true;
            return Poll::Ready(Err(SluiceError::new(init_rc)));
        }
        attrs.cq_or_null = self.cq_inner.cq;
        attrs.user_tag = OpSlot::encode_tag(idx, gen);

        {
            let mut slab = self.cq_inner.slab.lock().expect("slab mutex poisoned");
            slab.slots[idx].waker = Some(cx.waker().clone());
        }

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
                        } else {
                            None
                        }
                    } else {
                        Some(Err(SluiceError::new(SLC_ERR_INTERNAL)))
                    }
                };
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
            let op_to_cancel = {
                let mut slab = self.cq_inner.slab.lock().expect("slab mutex poisoned");
                if idx < slab.slots.len()
                    && slab.slots[idx].in_use
                    && slab.slots[idx].generation == gen
                {
                    let slot = &mut slab.slots[idx];
                    slot.abandoned = true;
                    slot.waker = None;
                    let op = slot.op;
                    if let Some(SlotResult::Lane {
                        ec, permit_token, ..
                    }) = slot.result.take()
                    {
                        let cleanup = core::mem::replace(&mut slot.cleanup, SlotCleanup::None);
                        slab.release_slot(idx);
                        if ec == SLC_OK && permit_token != 0 {
                            if let SlotCleanup::Lane(l) = cleanup {
                                unsafe {
                                    let _ = slc_lane_release_permit(l.raw, permit_token);
                                }
                            }
                        }
                        return;
                    }
                    op
                } else {
                    ptr::null_mut()
                }
            };
            if !op_to_cancel.is_null() {
                unsafe {
                    let _ = slc_op_cancel(op_to_cancel);
                }
            }
        }
    }
}

/* --------------------------------------------------------------------------
 * TokioSleepFuture
 * -------------------------------------------------------------------------- */
pub struct TokioSleepFuture {
    cq_inner: Arc<CqSlabInner>,
    engine: slc_engine_t,
    delay_ms: u64,
    slot: Option<(usize, u64)>,
    done: bool,
}

unsafe impl Send for TokioSleepFuture {}

impl TokioSleepFuture {
    fn new(cq_inner: Arc<CqSlabInner>, engine: slc_engine_t, delay_ms: u64) -> Self {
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
                    } else {
                        slot.waker = Some(cx.waker().clone());
                        return Poll::Pending;
                    }
                } else {
                    Some(Err(SluiceError::new(SLC_ERR_INTERNAL)))
                }
            };
            if let Some(res) = outcome {
                self.slot = None;
                self.done = true;
                return Poll::Ready(res);
            }
        }

        let alloc = {
            let mut slab = self.cq_inner.slab.lock().expect("slab mutex poisoned");
            slab.alloc(SlotCleanup::Timer)
        };
        let (idx, gen, storage_ptr) = match alloc {
            Some(t) => t,
            None => {
                self.done = true;
                return Poll::Ready(Err(SluiceError::new(SLC_ERR_OVERLOADED)));
            }
        };

        let mut attrs = unsafe { core::mem::zeroed::<slc_op_attrs_t>() };
        let init_rc = unsafe { slc_op_attrs_init(&mut attrs, core::mem::size_of_val(&attrs)) };
        if init_rc != SLC_OK {
            self.cq_inner
                .slab
                .lock()
                .expect("slab mutex poisoned")
                .release_slot(idx);
            self.done = true;
            return Poll::Ready(Err(SluiceError::new(init_rc)));
        }
        attrs.cq_or_null = self.cq_inner.cq;
        attrs.user_tag = OpSlot::encode_tag(idx, gen);

        {
            let mut slab = self.cq_inner.slab.lock().expect("slab mutex poisoned");
            slab.slots[idx].waker = Some(cx.waker().clone());
        }

        let mut out_op: slc_op_t = ptr::null_mut();
        let rc = unsafe {
            slc_timer_arm_op(
                self.engine,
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
                        } else {
                            None
                        }
                    } else {
                        Some(Err(SluiceError::new(SLC_ERR_INTERNAL)))
                    }
                };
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
            let op_to_cancel = {
                let mut slab = self.cq_inner.slab.lock().expect("slab mutex poisoned");
                if idx < slab.slots.len()
                    && slab.slots[idx].in_use
                    && slab.slots[idx].generation == gen
                {
                    let slot = &mut slab.slots[idx];
                    slot.abandoned = true;
                    slot.waker = None;
                    let op = slot.op;
                    if slot.result.take().is_some() {
                        slab.release_slot(idx);
                        return;
                    }
                    op
                } else {
                    ptr::null_mut()
                }
            };
            if !op_to_cancel.is_null() {
                unsafe {
                    let _ = slc_op_cancel(op_to_cancel);
                }
            }
        }
    }
}
