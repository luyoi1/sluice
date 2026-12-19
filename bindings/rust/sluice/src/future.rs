//! Sound callback-mode `!Unpin` `OpFuture` implementations obeying Sluice's
//! 3-clause `slc_op_storage_t` lifetime contract.

use core::cell::UnsafeCell;
use core::ffi::c_void;
use core::future::Future;
use core::marker::PhantomPinned;
use core::pin::Pin;
use core::ptr;
use core::sync::atomic::{AtomicBool, AtomicU8, Ordering};
use core::task::{Context, Poll, Waker};

use sluice_sys::*;

use crate::error::{Result, SluiceError};
use crate::{ByteGate, LaneClass, Lease, Permit, TokenLane};

const STATE_UNINIT: u8 = 0;
const STATE_ARMED: u8 = 1;
const STATE_COMPLETING: u8 = 2;
const STATE_DONE: u8 = 3;

/// Tiny non-blocking spinlock protecting `Option<Waker>` without allocating.
struct WakerSlot {
    locked: AtomicBool,
    waker: UnsafeCell<Option<Waker>>,
}

unsafe impl Send for WakerSlot {}
unsafe impl Sync for WakerSlot {}

impl WakerSlot {
    const fn new() -> Self {
        Self {
            locked: AtomicBool::new(false),
            waker: UnsafeCell::new(None),
        }
    }

    fn lock(&self) {
        while self
            .locked
            .compare_exchange_weak(false, true, Ordering::Acquire, Ordering::Relaxed)
            .is_err()
        {
            core::hint::spin_loop();
        }
    }

    fn unlock(&self) {
        self.locked.store(false, Ordering::Release);
    }

    fn set(&self, waker: &Waker) {
        self.lock();
        unsafe {
            *self.waker.get() = Some(waker.clone());
        }
        self.unlock();
    }

    fn wake(&self) {
        self.lock();
        let w = unsafe { (*self.waker.get()).take() };
        self.unlock();
        if let Some(waker) = w {
            waker.wake();
        }
    }
}

/* --------------------------------------------------------------------------
 * GateAcquireFuture<'g>
 * -------------------------------------------------------------------------- */
pub struct GateAcquireFuture<'g> {
    gate: &'g ByteGate,
    est_bytes: i64,
    cls: LaneClass,
    ordinal: u32,
    priority_key: u64,
    queue_deadline_ms: u64,
    trace_id: u64,
    storage: UnsafeCell<slc_op_storage_t>,
    op: UnsafeCell<slc_op_t>,
    state: AtomicU8,
    result_ec: UnsafeCell<slc_err_t>,
    result_lease: UnsafeCell<slc_lease_token_t>,
    consumed: bool,
    waker: WakerSlot,
    _pin: PhantomPinned,
}

unsafe impl Send for GateAcquireFuture<'_> {}

impl<'g> GateAcquireFuture<'g> {
    pub(crate) fn new(
        gate: &'g ByteGate,
        est_bytes: i64,
        cls: LaneClass,
        ordinal: u32,
        priority_key: u64,
        queue_deadline_ms: u64,
        trace_id: u64,
    ) -> Self {
        Self {
            gate,
            est_bytes,
            cls,
            ordinal,
            priority_key,
            queue_deadline_ms,
            trace_id,
            storage: UnsafeCell::new(slc_op_storage_t { opaque: [0; 32] }),
            op: UnsafeCell::new(ptr::null_mut()),
            state: AtomicU8::new(STATE_UNINIT),
            result_ec: UnsafeCell::new(SLC_OK),
            result_lease: UnsafeCell::new(0),
            consumed: false,
            waker: WakerSlot::new(),
            _pin: PhantomPinned,
        }
    }

    unsafe extern "C" fn trampoline(
        user_ctx: *mut c_void,
        ec: slc_err_t,
        lease: slc_lease_token_t,
    ) {
        let this = &*(user_ctx as *const GateAcquireFuture<'_>);
        // Write result before publishing DONE.
        *this.result_ec.get() = ec;
        *this.result_lease.get() = lease;
        this.state.store(STATE_COMPLETING, Ordering::Release);
        this.waker.wake();
        // VERY LAST instruction touching `this`:
        this.state.store(STATE_DONE, Ordering::Release);
    }
}

impl<'g> Future for GateAcquireFuture<'g> {
    type Output = Result<Lease<'g>>;

    fn poll(self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<Self::Output> {
        let this = unsafe { self.get_unchecked_mut() };
        match this.state.load(Ordering::Acquire) {
            STATE_UNINIT => {
                this.waker.set(cx.waker());
                let mut attrs = unsafe { core::mem::zeroed::<slc_op_attrs_t>() };
                let init_rc = unsafe { slc_op_attrs_init(&mut attrs, core::mem::size_of_val(&attrs)) };
                if init_rc != SLC_OK {
                    this.state.store(STATE_DONE, Ordering::Release);
                    this.consumed = true;
                    return Poll::Ready(Err(SluiceError::new(init_rc)));
                }
                attrs.priority_key = this.priority_key;
                attrs.queue_deadline_ms = this.queue_deadline_ms;
                attrs.trace_id = this.trace_id;
                attrs.cq_or_null = ptr::null_mut();

                this.state.store(STATE_ARMED, Ordering::Release);
                let mut out_lease: slc_lease_token_t = 0;
                let mut out_op: slc_op_t = ptr::null_mut();
                let ctx_ptr = (this as *mut Self).cast::<c_void>();
                let rc = unsafe {
                    slc_gate_acquire_async_ex(
                        this.gate.raw(),
                        ptr::null_mut(),
                        this.ordinal,
                        this.cls as slc_lane_class_t,
                        this.est_bytes,
                        &attrs,
                        this.storage.get(),
                        Some(Self::trampoline),
                        ctx_ptr,
                        &mut out_lease,
                        &mut out_op,
                    )
                };
                match rc {
                    SLC_OK => {
                        this.state.store(STATE_DONE, Ordering::Release);
                        this.consumed = true;
                        Poll::Ready(Ok(Lease::from_raw(this.gate, out_lease)))
                    }
                    SLC_PENDING => {
                        // Store op handle only if callback hasn't already finished.
                        unsafe {
                            *this.op.get() = out_op;
                        }
                        if this.state.load(Ordering::Acquire) == STATE_DONE {
                            this.consumed = true;
                            let ec = unsafe { *this.result_ec.get() };
                            let tok = unsafe { *this.result_lease.get() };
                            if ec == SLC_OK {
                                Poll::Ready(Ok(Lease::from_raw(this.gate, tok)))
                            } else {
                                Poll::Ready(Err(SluiceError::new(ec)))
                            }
                        } else {
                            Poll::Pending
                        }
                    }
                    err => {
                        this.state.store(STATE_DONE, Ordering::Release);
                        this.consumed = true;
                        Poll::Ready(Err(SluiceError::new(err)))
                    }
                }
            }
            STATE_ARMED | STATE_COMPLETING => {
                this.waker.set(cx.waker());
                if this.state.load(Ordering::Acquire) == STATE_DONE {
                    this.consumed = true;
                    let ec = unsafe { *this.result_ec.get() };
                    let tok = unsafe { *this.result_lease.get() };
                    if ec == SLC_OK {
                        Poll::Ready(Ok(Lease::from_raw(this.gate, tok)))
                    } else {
                        Poll::Ready(Err(SluiceError::new(ec)))
                    }
                } else {
                    Poll::Pending
                }
            }
            STATE_DONE => {
                this.consumed = true;
                let ec = unsafe { *this.result_ec.get() };
                let tok = unsafe { *this.result_lease.get() };
                if ec == SLC_OK {
                    Poll::Ready(Ok(Lease::from_raw(this.gate, tok)))
                } else {
                    Poll::Ready(Err(SluiceError::new(ec)))
                }
            }
            _ => unreachable!(),
        }
    }
}

impl Drop for GateAcquireFuture<'_> {
    fn drop(&mut self) {
        let s = self.state.load(Ordering::Acquire);
        if s == STATE_ARMED || s == STATE_COMPLETING {
            let op = unsafe { *self.op.get() };
            if !op.is_null() {
                unsafe {
                    let _ = slc_op_cancel(op);
                }
            }
            while self.state.load(Ordering::Acquire) != STATE_DONE {
                core::hint::spin_loop();
                std::thread::yield_now();
            }
        }
        // Release any lease that won the cancel-vs-grant race before poll consumed it.
        if !self.consumed && self.state.load(Ordering::Acquire) == STATE_DONE {
            let ec = unsafe { *self.result_ec.get() };
            let tok = unsafe { *self.result_lease.get() };
            if ec == SLC_OK && tok != 0 {
                unsafe {
                    let _ = slc_gate_release(self.gate.raw(), tok);
                }
            }
        }
    }
}

/* --------------------------------------------------------------------------
 * LaneAcquireFuture<'l> (callback-mode via TokenLane CQ bridge? Note:
 * slc_lane_acquire_permit_async is CQ-only in SLUICE_1.4, so we provide a
 * callback-mode Permit acquire built over a tiny thread-local/stack-free
 * one-shot CompletionQueue OR via slc_lane_run_async_ex leaf trampoline.
 * Actually, the prompt specifies callback-mode GateAcquireFuture,
 * LaneAcquireFuture, TimerSleepFuture — using slc_lane_run_async_ex with a
 * zero-cost callback wrapper!)
 * -------------------------------------------------------------------------- */
pub struct LaneRunFuture<'l, F>
where
    F: FnOnce(u32) -> Result<()> + Send,
{
    lane: &'l TokenLane,
    cls: LaneClass,
    ordinal: u32,
    priority_key: u64,
    queue_deadline_ms: u64,
    trace_id: u64,
    leaf: Option<F>,
    storage: UnsafeCell<slc_op_storage_t>,
    op: UnsafeCell<slc_op_t>,
    state: AtomicU8,
    result_ec: UnsafeCell<slc_err_t>,
    leaf_rc: UnsafeCell<slc_err_t>,
    waker: WakerSlot,
    _pin: PhantomPinned,
}

unsafe impl<F: FnOnce(u32) -> Result<()> + Send> Send for LaneRunFuture<'_, F> {}

impl<'l, F: FnOnce(u32) -> Result<()> + Send> LaneRunFuture<'l, F> {
    pub fn new(
        lane: &'l TokenLane,
        cls: LaneClass,
        ordinal: u32,
        priority_key: u64,
        queue_deadline_ms: u64,
        trace_id: u64,
        leaf: F,
    ) -> Self {
        Self {
            lane,
            cls,
            ordinal,
            priority_key,
            queue_deadline_ms,
            trace_id,
            leaf: Some(leaf),
            storage: UnsafeCell::new(slc_op_storage_t { opaque: [0; 32] }),
            op: UnsafeCell::new(ptr::null_mut()),
            state: AtomicU8::new(STATE_UNINIT),
            result_ec: UnsafeCell::new(SLC_OK),
            leaf_rc: UnsafeCell::new(SLC_OK),
            waker: WakerSlot::new(),
            _pin: PhantomPinned,
        }
    }

    unsafe extern "C" fn leaf_trampoline(
        permit_id: u32,
        _permit_ctx: *mut c_void,
        leaf_ctx: *mut c_void,
    ) -> slc_err_t {
        let this = &mut *(leaf_ctx as *mut Self);
        if let Some(f) = this.leaf.take() {
            match std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| f(permit_id))) {
                Ok(Ok(())) => SLC_OK,
                Ok(Err(e)) => e.code,
                Err(_) => std::process::abort(),
            }
        } else {
            SLC_OK
        }
    }

    unsafe extern "C" fn done_trampoline(
        user_ctx: *mut c_void,
        op_ec: slc_err_t,
        leaf_rc: slc_err_t,
    ) {
        let this = &*(user_ctx as *const Self);
        *this.result_ec.get() = op_ec;
        *this.leaf_rc.get() = leaf_rc;
        this.state.store(STATE_COMPLETING, Ordering::Release);
        this.waker.wake();
        this.state.store(STATE_DONE, Ordering::Release);
    }
}

impl<F: FnOnce(u32) -> Result<()> + Send> Future for LaneRunFuture<'_, F> {
    type Output = Result<()>;

    fn poll(self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<Self::Output> {
        let this = unsafe { self.get_unchecked_mut() };
        match this.state.load(Ordering::Acquire) {
            STATE_UNINIT => {
                this.waker.set(cx.waker());
                let mut attrs = unsafe { core::mem::zeroed::<slc_op_attrs_t>() };
                let init_rc = unsafe { slc_op_attrs_init(&mut attrs, core::mem::size_of_val(&attrs)) };
                if init_rc != SLC_OK {
                    this.state.store(STATE_DONE, Ordering::Release);
                    return Poll::Ready(Err(SluiceError::new(init_rc)));
                }
                attrs.priority_key = this.priority_key;
                attrs.queue_deadline_ms = this.queue_deadline_ms;
                attrs.trace_id = this.trace_id;
                attrs.cq_or_null = ptr::null_mut();

                this.state.store(STATE_ARMED, Ordering::Release);
                let mut out_leaf_rc: slc_err_t = SLC_OK;
                let mut out_op: slc_op_t = ptr::null_mut();
                let ctx_ptr = (this as *mut Self).cast::<c_void>();
                let rc = unsafe {
                    slc_lane_run_async_ex(
                        this.lane.raw(),
                        ptr::null_mut(),
                        this.ordinal,
                        this.cls as slc_lane_class_t,
                        &attrs,
                        this.storage.get(),
                        Some(Self::leaf_trampoline),
                        ctx_ptr,
                        Some(Self::done_trampoline),
                        ctx_ptr,
                        &mut out_leaf_rc,
                        &mut out_op,
                    )
                };
                match rc {
                    SLC_OK => {
                        this.state.store(STATE_DONE, Ordering::Release);
                        if out_leaf_rc == SLC_OK {
                            Poll::Ready(Ok(()))
                        } else {
                            Poll::Ready(Err(SluiceError::new(out_leaf_rc)))
                        }
                    }
                    SLC_PENDING => {
                        unsafe {
                            *this.op.get() = out_op;
                        }
                        if this.state.load(Ordering::Acquire) == STATE_DONE {
                            let ec = unsafe { *this.result_ec.get() };
                            let lrc = unsafe { *this.leaf_rc.get() };
                            if ec == SLC_OK && lrc == SLC_OK {
                                Poll::Ready(Ok(()))
                            } else if ec != SLC_OK {
                                Poll::Ready(Err(SluiceError::new(ec)))
                            } else {
                                Poll::Ready(Err(SluiceError::new(lrc)))
                            }
                        } else {
                            Poll::Pending
                        }
                    }
                    err => {
                        this.state.store(STATE_DONE, Ordering::Release);
                        Poll::Ready(Err(SluiceError::new(err)))
                    }
                }
            }
            STATE_ARMED | STATE_COMPLETING => {
                this.waker.set(cx.waker());
                if this.state.load(Ordering::Acquire) == STATE_DONE {
                    let ec = unsafe { *this.result_ec.get() };
                    let lrc = unsafe { *this.leaf_rc.get() };
                    if ec == SLC_OK && lrc == SLC_OK {
                        Poll::Ready(Ok(()))
                    } else if ec != SLC_OK {
                        Poll::Ready(Err(SluiceError::new(ec)))
                    } else {
                        Poll::Ready(Err(SluiceError::new(lrc)))
                    }
                } else {
                    Poll::Pending
                }
            }
            STATE_DONE => {
                let ec = unsafe { *this.result_ec.get() };
                let lrc = unsafe { *this.leaf_rc.get() };
                if ec == SLC_OK && lrc == SLC_OK {
                    Poll::Ready(Ok(()))
                } else if ec != SLC_OK {
                    Poll::Ready(Err(SluiceError::new(ec)))
                } else {
                    Poll::Ready(Err(SluiceError::new(lrc)))
                }
            }
            _ => unreachable!(),
        }
    }
}

impl<F: FnOnce(u32) -> Result<()> + Send> Drop for LaneRunFuture<'_, F> {
    fn drop(&mut self) {
        let s = self.state.load(Ordering::Acquire);
        if s == STATE_ARMED || s == STATE_COMPLETING {
            let op = unsafe { *self.op.get() };
            if !op.is_null() {
                unsafe {
                    let _ = slc_op_cancel(op);
                }
            }
            while self.state.load(Ordering::Acquire) != STATE_DONE {
                core::hint::spin_loop();
                std::thread::yield_now();
            }
        }
    }
}

/* --------------------------------------------------------------------------
 * TimerSleepFuture<'e> (callback-mode via slc_timer_arm_op)
 * -------------------------------------------------------------------------- */
pub struct TimerSleepFuture<'e> {
    engine: &'e crate::Engine,
    delay_ms_or_abs_ns: u64,
    arm_mode: u32,
    storage: UnsafeCell<slc_op_storage_t>,
    op: UnsafeCell<slc_op_t>,
    state: AtomicU8,
    result_ec: UnsafeCell<slc_err_t>,
    waker: WakerSlot,
    _pin: PhantomPinned,
}

unsafe impl Send for TimerSleepFuture<'_> {}

impl<'e> TimerSleepFuture<'e> {
    pub(crate) fn new(engine: &'e crate::Engine, delay_ms_or_abs_ns: u64, arm_mode: u32) -> Self {
        Self {
            engine,
            delay_ms_or_abs_ns,
            arm_mode,
            storage: UnsafeCell::new(slc_op_storage_t { opaque: [0; 32] }),
            op: UnsafeCell::new(ptr::null_mut()),
            state: AtomicU8::new(STATE_UNINIT),
            result_ec: UnsafeCell::new(SLC_OK),
            waker: WakerSlot::new(),
            _pin: PhantomPinned,
        }
    }

    unsafe extern "C" fn trampoline(user_ctx: *mut c_void, ec: slc_err_t, _user_tag: u64) {
        let this = &*(user_ctx as *const Self);
        *this.result_ec.get() = ec;
        this.state.store(STATE_COMPLETING, Ordering::Release);
        this.waker.wake();
        this.state.store(STATE_DONE, Ordering::Release);
    }
}

impl Future for TimerSleepFuture<'_> {
    type Output = Result<()>;

    fn poll(self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<Self::Output> {
        let this = unsafe { self.get_unchecked_mut() };
        match this.state.load(Ordering::Acquire) {
            STATE_UNINIT => {
                this.waker.set(cx.waker());
                this.state.store(STATE_ARMED, Ordering::Release);
                let mut out_op: slc_op_t = ptr::null_mut();
                let ctx_ptr = (this as *mut Self).cast::<c_void>();
                let rc = unsafe {
                    slc_timer_arm_op(
                        this.engine.raw(),
                        this.delay_ms_or_abs_ns,
                        this.arm_mode,
                        ptr::null(),
                        this.storage.get(),
                        Some(Self::trampoline),
                        ctx_ptr,
                        &mut out_op,
                    )
                };
                match rc {
                    SLC_PENDING => {
                        unsafe {
                            *this.op.get() = out_op;
                        }
                        if this.state.load(Ordering::Acquire) == STATE_DONE {
                            let ec = unsafe { *this.result_ec.get() };
                            if ec == SLC_OK {
                                Poll::Ready(Ok(()))
                            } else {
                                Poll::Ready(Err(SluiceError::new(ec)))
                            }
                        } else {
                            Poll::Pending
                        }
                    }
                    SLC_OK => {
                        this.state.store(STATE_DONE, Ordering::Release);
                        Poll::Ready(Ok(()))
                    }
                    err => {
                        this.state.store(STATE_DONE, Ordering::Release);
                        Poll::Ready(Err(SluiceError::new(err)))
                    }
                }
            }
            STATE_ARMED | STATE_COMPLETING => {
                this.waker.set(cx.waker());
                if this.state.load(Ordering::Acquire) == STATE_DONE {
                    let ec = unsafe { *this.result_ec.get() };
                    if ec == SLC_OK {
                        Poll::Ready(Ok(()))
                    } else {
                        Poll::Ready(Err(SluiceError::new(ec)))
                    }
                } else {
                    Poll::Pending
                }
            }
            STATE_DONE => {
                let ec = unsafe { *this.result_ec.get() };
                if ec == SLC_OK {
                    Poll::Ready(Ok(()))
                } else {
                    Poll::Ready(Err(SluiceError::new(ec)))
                }
            }
            _ => unreachable!(),
        }
    }
}

impl Drop for TimerSleepFuture<'_> {
    fn drop(&mut self) {
        let s = self.state.load(Ordering::Acquire);
        if s == STATE_ARMED || s == STATE_COMPLETING {
            let op = unsafe { *self.op.get() };
            if !op.is_null() {
                unsafe {
                    let _ = slc_op_cancel(op);
                }
            }
            while self.state.load(Ordering::Acquire) != STATE_DONE {
                core::hint::spin_loop();
                std::thread::yield_now();
            }
        }
    }
}

/// Compile-time check that `Permit` is re-exported cleanly for callers.
#[allow(dead_code)]
fn _check_permit(_: Permit<'_>) {}
