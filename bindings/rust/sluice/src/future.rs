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
use crate::{ByteGate, LaneClass, Lease, Permit, ResourceLane};

const STATE_UNINIT: u8 = 0;
const STATE_ARMED: u8 = 1;
const STATE_DONE: u8 = 2;

/// Tiny non-blocking spinlock protecting `(completed, Option<Waker>)` without
/// allocating. Prevents lost wakeups when `poll()` races with completion.
struct WakerSlot {
    locked: AtomicBool,
    completed: UnsafeCell<bool>,
    waker: UnsafeCell<Option<Waker>>,
}

unsafe impl Send for WakerSlot {}
unsafe impl Sync for WakerSlot {}

impl WakerSlot {
    const fn new() -> Self {
        Self {
            locked: AtomicBool::new(false),
            completed: UnsafeCell::new(false),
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

    /// Registers `waker` unless completion has already been published inside
    /// `WakerSlot`. Returns `false` if already completed (caller must spin
    /// briefly until `state == STATE_DONE` and return `Poll::Ready`).
    fn try_set(&self, waker: &Waker) -> bool {
        self.lock();
        let done = unsafe { *self.completed.get() };
        if !done {
            unsafe {
                *self.waker.get() = Some(waker.clone());
            }
        }
        self.unlock();
        !done
    }

    /// Marks the slot completed and takes any registered waker while holding
    /// the lock. Caller must store `STATE_DONE` (Release) before invoking
    /// `wake_abort_on_panic` on the returned waker so the future is never
    /// touched after `STATE_DONE` is visible.
    fn complete_and_take_waker(&self) -> Option<Waker> {
        self.lock();
        unsafe {
            *self.completed.get() = true;
        }
        let w = unsafe { (*self.waker.get()).take() };
        self.unlock();
        w
    }
}

#[inline]
fn wait_for_done(state: &AtomicU8) {
    while state.load(Ordering::Acquire) != STATE_DONE {
        core::hint::spin_loop();
    }
}

#[inline]
fn wake_abort_on_panic(waker: Option<Waker>) {
    if let Some(w) = waker {
        if std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| w.wake())).is_err() {
            std::process::abort();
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
    consumed: UnsafeCell<bool>,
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
            consumed: UnsafeCell::new(false),
            waker: WakerSlot::new(),
            _pin: PhantomPinned,
        }
    }

    unsafe extern "C" fn trampoline(
        user_ctx: *mut c_void,
        ec: slc_err_t,
        lease: slc_lease_token_t,
    ) {
        let this = user_ctx as *const GateAcquireFuture<'_>;
        // Write result before publishing completion.
        *(*ptr::addr_of!((*this).result_ec)).get() = ec;
        *(*ptr::addr_of!((*this).result_lease)).get() = lease;
        let waker = (*ptr::addr_of!((*this).waker)).complete_and_take_waker();
        // VERY LAST instruction touching `this`:
        (*ptr::addr_of!((*this).state)).store(STATE_DONE, Ordering::Release);
        wake_abort_on_panic(waker);
    }

    #[inline]
    unsafe fn finish_ready(this: *mut Self) -> Poll<Result<Lease<'g>>> {
        *(*ptr::addr_of!((*this).consumed)).get() = true;
        let ec = *(*ptr::addr_of!((*this).result_ec)).get();
        let tok = *(*ptr::addr_of!((*this).result_lease)).get();
        let gate = *ptr::addr_of!((*this).gate);
        if ec == SLC_OK {
            Poll::Ready(Ok(Lease::from_raw(gate, tok)))
        } else {
            Poll::Ready(Err(SluiceError::new(ec)))
        }
    }
}

impl<'g> Future for GateAcquireFuture<'g> {
    type Output = Result<Lease<'g>>;

    fn poll(self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<Self::Output> {
        let this: *mut Self = unsafe { Pin::into_inner_unchecked(self) as *mut Self };
        unsafe {
            let state = &*ptr::addr_of!((*this).state);
            match state.load(Ordering::Acquire) {
                STATE_UNINIT => {
                    let _ = (*ptr::addr_of!((*this).waker)).try_set(cx.waker());
                    let mut attrs = core::mem::zeroed::<slc_op_attrs_t>();
                    let init_rc = slc_op_attrs_init(&mut attrs, core::mem::size_of_val(&attrs));
                    if init_rc != SLC_OK {
                        state.store(STATE_DONE, Ordering::Release);
                        *(*ptr::addr_of!((*this).consumed)).get() = true;
                        return Poll::Ready(Err(SluiceError::new(init_rc)));
                    }
                    attrs.priority_key = *ptr::addr_of!((*this).priority_key);
                    attrs.queue_deadline_ms = *ptr::addr_of!((*this).queue_deadline_ms);
                    attrs.trace_id = *ptr::addr_of!((*this).trace_id);
                    attrs.cq_or_null = ptr::null_mut();

                    let gate = *ptr::addr_of!((*this).gate);
                    let ordinal = *ptr::addr_of!((*this).ordinal);
                    let cls = *ptr::addr_of!((*this).cls);
                    let est_bytes = *ptr::addr_of!((*this).est_bytes);
                    let storage_ptr = (*ptr::addr_of!((*this).storage)).get();
                    let ctx_ptr = this.cast::<c_void>();

                    state.store(STATE_ARMED, Ordering::Release);
                    let mut out_lease: slc_lease_token_t = 0;
                    let mut out_op: slc_op_t = ptr::null_mut();
                    let rc = slc_gate_acquire_async_ex(
                        gate.raw(),
                        ptr::null_mut(),
                        ordinal,
                        cls as slc_lane_class_t,
                        est_bytes,
                        &attrs,
                        storage_ptr,
                        Some(Self::trampoline),
                        ctx_ptr,
                        &mut out_lease,
                        &mut out_op,
                    );
                    match rc {
                        SLC_OK => {
                            state.store(STATE_DONE, Ordering::Release);
                            *(*ptr::addr_of!((*this).consumed)).get() = true;
                            Poll::Ready(Ok(Lease::from_raw(gate, out_lease)))
                        }
                        SLC_PENDING => {
                            *(*ptr::addr_of!((*this).op)).get() = out_op;
                            if state.load(Ordering::Acquire) == STATE_DONE {
                                Self::finish_ready(this)
                            } else {
                                Poll::Pending
                            }
                        }
                        err => {
                            state.store(STATE_DONE, Ordering::Release);
                            *(*ptr::addr_of!((*this).consumed)).get() = true;
                            Poll::Ready(Err(SluiceError::new(err)))
                        }
                    }
                }
                STATE_ARMED => {
                    if !(*ptr::addr_of!((*this).waker)).try_set(cx.waker()) {
                        wait_for_done(state);
                        Self::finish_ready(this)
                    } else if state.load(Ordering::Acquire) == STATE_DONE {
                        Self::finish_ready(this)
                    } else {
                        Poll::Pending
                    }
                }
                STATE_DONE => Self::finish_ready(this),
                _ => unreachable!(),
            }
        }
    }
}

impl Drop for GateAcquireFuture<'_> {
    fn drop(&mut self) {
        let this: *mut Self = self as *mut Self;
        unsafe {
            let state = &*ptr::addr_of!((*this).state);
            if state.load(Ordering::Acquire) == STATE_ARMED {
                let op = *(*ptr::addr_of!((*this).op)).get();
                if !op.is_null() {
                    let _ = slc_op_cancel(op);
                }
                while state.load(Ordering::Acquire) != STATE_DONE {
                    core::hint::spin_loop();
                    std::thread::yield_now();
                }
            }
            // Release any lease that won the cancel-vs-grant race before poll consumed it.
            let consumed = *(*ptr::addr_of!((*this).consumed)).get();
            if !consumed && state.load(Ordering::Acquire) == STATE_DONE {
                let ec = *(*ptr::addr_of!((*this).result_ec)).get();
                let tok = *(*ptr::addr_of!((*this).result_lease)).get();
                if ec == SLC_OK && tok != 0 {
                    let gate = *ptr::addr_of!((*this).gate);
                    let _ = slc_gate_release(gate.raw(), tok);
                }
            }
        }
    }
}

/* --------------------------------------------------------------------------
 * LaneRunFuture<'l, F> (callback-mode via ResourceLane + slc_lane_run_async_ex)
 * -------------------------------------------------------------------------- */
pub struct LaneRunFuture<'l, F>
where
    F: FnOnce(u32) -> Result<()> + Send + 'static,
{
    lane: &'l ResourceLane,
    cls: LaneClass,
    ordinal: u32,
    priority_key: u64,
    queue_deadline_ms: u64,
    trace_id: u64,
    leaf: UnsafeCell<Option<F>>,
    storage: UnsafeCell<slc_op_storage_t>,
    op: UnsafeCell<slc_op_t>,
    state: AtomicU8,
    result_ec: UnsafeCell<slc_err_t>,
    leaf_rc: UnsafeCell<slc_err_t>,
    waker: WakerSlot,
    _pin: PhantomPinned,
}

unsafe impl<F: FnOnce(u32) -> Result<()> + Send + 'static> Send for LaneRunFuture<'_, F> {}

impl<'l, F: FnOnce(u32) -> Result<()> + Send + 'static> LaneRunFuture<'l, F> {
    pub fn new(
        lane: &'l ResourceLane,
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
            leaf: UnsafeCell::new(Some(leaf)),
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
        let this = leaf_ctx as *const Self;
        let f_opt = (*(*ptr::addr_of!((*this).leaf)).get()).take();
        if let Some(f) = f_opt {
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
        let this = user_ctx as *const Self;
        *(*ptr::addr_of!((*this).result_ec)).get() = op_ec;
        *(*ptr::addr_of!((*this).leaf_rc)).get() = leaf_rc;
        let waker = (*ptr::addr_of!((*this).waker)).complete_and_take_waker();
        (*ptr::addr_of!((*this).state)).store(STATE_DONE, Ordering::Release);
        wake_abort_on_panic(waker);
    }

    #[inline]
    unsafe fn finish_ready(this: *mut Self) -> Poll<Result<()>> {
        let ec = *(*ptr::addr_of!((*this).result_ec)).get();
        let lrc = *(*ptr::addr_of!((*this).leaf_rc)).get();
        if ec == SLC_OK && lrc == SLC_OK {
            Poll::Ready(Ok(()))
        } else if ec != SLC_OK {
            Poll::Ready(Err(SluiceError::new(ec)))
        } else {
            Poll::Ready(Err(SluiceError::new(lrc)))
        }
    }
}

impl<F: FnOnce(u32) -> Result<()> + Send + 'static> Future for LaneRunFuture<'_, F> {
    type Output = Result<()>;

    fn poll(self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<Self::Output> {
        let this: *mut Self = unsafe { Pin::into_inner_unchecked(self) as *mut Self };
        unsafe {
            let state = &*ptr::addr_of!((*this).state);
            match state.load(Ordering::Acquire) {
                STATE_UNINIT => {
                    let _ = (*ptr::addr_of!((*this).waker)).try_set(cx.waker());
                    let mut attrs = core::mem::zeroed::<slc_op_attrs_t>();
                    let init_rc = slc_op_attrs_init(&mut attrs, core::mem::size_of_val(&attrs));
                    if init_rc != SLC_OK {
                        state.store(STATE_DONE, Ordering::Release);
                        return Poll::Ready(Err(SluiceError::new(init_rc)));
                    }
                    attrs.priority_key = *ptr::addr_of!((*this).priority_key);
                    attrs.queue_deadline_ms = *ptr::addr_of!((*this).queue_deadline_ms);
                    attrs.trace_id = *ptr::addr_of!((*this).trace_id);
                    attrs.cq_or_null = ptr::null_mut();

                    let lane = *ptr::addr_of!((*this).lane);
                    let ordinal = *ptr::addr_of!((*this).ordinal);
                    let cls = *ptr::addr_of!((*this).cls);
                    let storage_ptr = (*ptr::addr_of!((*this).storage)).get();
                    let ctx_ptr = this.cast::<c_void>();

                    state.store(STATE_ARMED, Ordering::Release);
                    let mut out_leaf_rc: slc_err_t = SLC_OK;
                    let mut out_op: slc_op_t = ptr::null_mut();
                    let rc = slc_lane_run_async_ex(
                        lane.raw(),
                        ptr::null_mut(),
                        ordinal,
                        cls as slc_lane_class_t,
                        &attrs,
                        storage_ptr,
                        Some(Self::leaf_trampoline),
                        ctx_ptr,
                        Some(Self::done_trampoline),
                        ctx_ptr,
                        &mut out_leaf_rc,
                        &mut out_op,
                    );
                    match rc {
                        SLC_OK => {
                            state.store(STATE_DONE, Ordering::Release);
                            if out_leaf_rc == SLC_OK {
                                Poll::Ready(Ok(()))
                            } else {
                                Poll::Ready(Err(SluiceError::new(out_leaf_rc)))
                            }
                        }
                        SLC_PENDING => {
                            *(*ptr::addr_of!((*this).op)).get() = out_op;
                            if state.load(Ordering::Acquire) == STATE_DONE {
                                Self::finish_ready(this)
                            } else {
                                Poll::Pending
                            }
                        }
                        err => {
                            state.store(STATE_DONE, Ordering::Release);
                            Poll::Ready(Err(SluiceError::new(err)))
                        }
                    }
                }
                STATE_ARMED => {
                    if !(*ptr::addr_of!((*this).waker)).try_set(cx.waker()) {
                        wait_for_done(state);
                        Self::finish_ready(this)
                    } else if state.load(Ordering::Acquire) == STATE_DONE {
                        Self::finish_ready(this)
                    } else {
                        Poll::Pending
                    }
                }
                STATE_DONE => Self::finish_ready(this),
                _ => unreachable!(),
            }
        }
    }
}

impl<F: FnOnce(u32) -> Result<()> + Send + 'static> Drop for LaneRunFuture<'_, F> {
    fn drop(&mut self) {
        let this: *mut Self = self as *mut Self;
        unsafe {
            let state = &*ptr::addr_of!((*this).state);
            if state.load(Ordering::Acquire) == STATE_ARMED {
                let op = *(*ptr::addr_of!((*this).op)).get();
                if !op.is_null() {
                    let _ = slc_op_cancel(op);
                }
                while state.load(Ordering::Acquire) != STATE_DONE {
                    core::hint::spin_loop();
                    std::thread::yield_now();
                }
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
        let this = user_ctx as *const Self;
        *(*ptr::addr_of!((*this).result_ec)).get() = ec;
        let waker = (*ptr::addr_of!((*this).waker)).complete_and_take_waker();
        (*ptr::addr_of!((*this).state)).store(STATE_DONE, Ordering::Release);
        wake_abort_on_panic(waker);
    }

    #[inline]
    unsafe fn finish_ready(this: *mut Self) -> Poll<Result<()>> {
        let ec = *(*ptr::addr_of!((*this).result_ec)).get();
        if ec == SLC_OK {
            Poll::Ready(Ok(()))
        } else {
            Poll::Ready(Err(SluiceError::new(ec)))
        }
    }
}

impl Future for TimerSleepFuture<'_> {
    type Output = Result<()>;

    fn poll(self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<Self::Output> {
        let this: *mut Self = unsafe { Pin::into_inner_unchecked(self) as *mut Self };
        unsafe {
            let state = &*ptr::addr_of!((*this).state);
            match state.load(Ordering::Acquire) {
                STATE_UNINIT => {
                    let _ = (*ptr::addr_of!((*this).waker)).try_set(cx.waker());
                    let engine = *ptr::addr_of!((*this).engine);
                    let delay = *ptr::addr_of!((*this).delay_ms_or_abs_ns);
                    let arm_mode = *ptr::addr_of!((*this).arm_mode);
                    let storage_ptr = (*ptr::addr_of!((*this).storage)).get();
                    let ctx_ptr = this.cast::<c_void>();

                    state.store(STATE_ARMED, Ordering::Release);
                    let mut out_op: slc_op_t = ptr::null_mut();
                    let rc = slc_timer_arm_op(
                        engine.raw(),
                        delay,
                        arm_mode,
                        ptr::null(),
                        storage_ptr,
                        Some(Self::trampoline),
                        ctx_ptr,
                        &mut out_op,
                    );
                    match rc {
                        SLC_PENDING => {
                            *(*ptr::addr_of!((*this).op)).get() = out_op;
                            if state.load(Ordering::Acquire) == STATE_DONE {
                                Self::finish_ready(this)
                            } else {
                                Poll::Pending
                            }
                        }
                        SLC_OK => {
                            state.store(STATE_DONE, Ordering::Release);
                            Poll::Ready(Ok(()))
                        }
                        err => {
                            state.store(STATE_DONE, Ordering::Release);
                            Poll::Ready(Err(SluiceError::new(err)))
                        }
                    }
                }
                STATE_ARMED => {
                    if !(*ptr::addr_of!((*this).waker)).try_set(cx.waker()) {
                        wait_for_done(state);
                        Self::finish_ready(this)
                    } else if state.load(Ordering::Acquire) == STATE_DONE {
                        Self::finish_ready(this)
                    } else {
                        Poll::Pending
                    }
                }
                STATE_DONE => Self::finish_ready(this),
                _ => unreachable!(),
            }
        }
    }
}

impl Drop for TimerSleepFuture<'_> {
    fn drop(&mut self) {
        let this: *mut Self = self as *mut Self;
        unsafe {
            let state = &*ptr::addr_of!((*this).state);
            if state.load(Ordering::Acquire) == STATE_ARMED {
                let op = *(*ptr::addr_of!((*this).op)).get();
                if !op.is_null() {
                    let _ = slc_op_cancel(op);
                }
                while state.load(Ordering::Acquire) != STATE_DONE {
                    core::hint::spin_loop();
                    std::thread::yield_now();
                }
            }
        }
    }
}

/// Compile-time check that `Permit` is re-exported cleanly for callers.
#[allow(dead_code)]
fn _check_permit(_: Permit<'_>) {}
