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

pub(crate) enum SlotState {
    Empty,
    Waker(Waker),
    DropWaiter(std::thread::Thread),
    Completed,
}

/// Tiny non-blocking spinlock protecting completion handoff (`Waker` vs
/// `DropWaiter`) without allocating on the hot path. Prevents lost wakeups
/// when `poll()` or `Drop::drop()` races with completion, and keeps all
/// `Waker` cloning/dropping strictly outside the spinlock.
pub(crate) struct WakerSlot {
    locked: AtomicBool,
    state: UnsafeCell<SlotState>,
}

unsafe impl Send for WakerSlot {}
unsafe impl Sync for WakerSlot {}

impl WakerSlot {
    pub(crate) const fn new() -> Self {
        Self {
            locked: AtomicBool::new(false),
            state: UnsafeCell::new(SlotState::Empty),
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
    pub(crate) fn try_set(&self, waker: &Waker) -> bool {
        let mut pending = Some(waker.clone());
        let mut displaced = SlotState::Empty;
        let registered;
        self.lock();
        unsafe {
            let slot = &mut *self.state.get();
            if matches!(*slot, SlotState::Completed) {
                registered = false;
            } else {
                displaced =
                    core::mem::replace(slot, SlotState::Waker(pending.take().unwrap()));
                registered = true;
            }
        }
        self.unlock();
        drop(pending);
        drop(displaced);
        registered
    }

    /// Registers the dropping thread to be unparked on completion and clears
    /// any stale `Waker`, unless completion was already published. Returns
    /// `true` if registered, `false` if `complete_and_take()` already ran.
    fn register_drop_waiter(&self, thread: std::thread::Thread) -> bool {
        let mut pending = Some(thread);
        let mut displaced = SlotState::Empty;
        let registered;
        self.lock();
        unsafe {
            let slot = &mut *self.state.get();
            if matches!(*slot, SlotState::Completed) {
                registered = false;
            } else {
                displaced =
                    core::mem::replace(slot, SlotState::DropWaiter(pending.take().unwrap()));
                registered = true;
            }
        }
        self.unlock();
        drop(pending);
        drop(displaced);
        registered
    }

    /// Marks the slot completed and takes any registered waiter (`Waker` or
    /// `DropWaiter`) while holding the lock. Caller MUST store `STATE_DONE`
    /// (`Ordering::Release`) as the very last access to `self` before calling
    /// `notify_after_done` on the returned state.
    pub(crate) fn complete_and_take(&self) -> SlotState {
        self.lock();
        let prev = unsafe { core::mem::replace(&mut *self.state.get(), SlotState::Completed) };
        self.unlock();
        prev
    }
}

/// Spins briefly until `STATE_DONE` is published. Only invoked after
/// `WakerSlot` already observed `SlotState::Completed`, when the completion
/// trampoline is immediately executing `state.store(STATE_DONE, Release)`.
#[inline]
pub(crate) fn wait_for_done(state: &AtomicU8) {
    while state.load(Ordering::Acquire) != STATE_DONE {
        core::hint::spin_loop();
    }
}

/// Waits for an in-flight callback-mode op to publish `STATE_DONE` during
/// `Drop::drop()` without unbounded busy-spinning or hidden background threads.
/// Uses a short bounded `spin_loop()` fast path for immediate races, then
/// registers `std::thread::current()` in `WakerSlot` and parks until the
/// completion trampoline stores `STATE_DONE` and calls `Thread::unpark()`.
pub(crate) fn wait_for_drop_done(state: &AtomicU8, slot: &WakerSlot) {
    if state.load(Ordering::Acquire) == STATE_DONE {
        return;
    }
    for _ in 0..64 {
        core::hint::spin_loop();
        if state.load(Ordering::Acquire) == STATE_DONE {
            return;
        }
    }
    let cur = std::thread::current();
    if slot.register_drop_waiter(cur) {
        while state.load(Ordering::Acquire) != STATE_DONE {
            std::thread::park();
        }
    } else {
        wait_for_done(state);
    }
}

/// Wakes a registered `Waker` or unparks a dropping thread strictly AFTER
/// `state.store(STATE_DONE, Ordering::Release)` so the future is never touched
/// again once `STATE_DONE` is visible.
#[inline]
pub(crate) fn notify_after_done(waiter: SlotState) {
    match waiter {
        SlotState::Waker(w) => {
            if std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| w.wake())).is_err() {
                std::process::abort();
            }
        }
        SlotState::DropWaiter(t) => {
            t.unpark();
        }
        SlotState::Empty | SlotState::Completed => {}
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
        let waiter = (*ptr::addr_of!((*this).waker)).complete_and_take();
        // VERY LAST instruction touching `this`:
        (*ptr::addr_of!((*this).state)).store(STATE_DONE, Ordering::Release);
        notify_after_done(waiter);
    }

    #[inline]
    unsafe fn finish_ready(this: *mut Self) -> Poll<Result<Lease<'g>>> {
        let consumed = (*ptr::addr_of!((*this).consumed)).get();
        if *consumed {
            return Poll::Ready(Err(SluiceError::new(SLC_ERR_INVALID_ARG)));
        }
        *consumed = true;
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
                wait_for_drop_done(state, &*ptr::addr_of!((*this).waker));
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
        let waiter = (*ptr::addr_of!((*this).waker)).complete_and_take();
        // VERY LAST instruction touching `this`:
        (*ptr::addr_of!((*this).state)).store(STATE_DONE, Ordering::Release);
        notify_after_done(waiter);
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
                wait_for_drop_done(state, &*ptr::addr_of!((*this).waker));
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
        let waiter = (*ptr::addr_of!((*this).waker)).complete_and_take();
        // VERY LAST instruction touching `this`:
        (*ptr::addr_of!((*this).state)).store(STATE_DONE, Ordering::Release);
        notify_after_done(waiter);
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
                wait_for_drop_done(state, &*ptr::addr_of!((*this).waker));
            }
        }
    }
}

/// Compile-time check that `Permit` is re-exported cleanly for callers.
#[allow(dead_code)]
fn _check_permit(_: Permit<'_>) {}
