//! `'static` owned guards ([`OwnedLease`], [`OwnedPermit`]), the [`OpAttrs`]
//! operation-attributes builder (`priority`, `cancel_group`, `deadline`, `trace_id`),
//! and `'static` async acquisition futures safe for `tokio::spawn`.

use core::cell::UnsafeCell;
use core::ffi::c_void;
use core::future::Future;
use core::marker::PhantomPinned;
use core::pin::Pin;
use core::ptr;
use core::sync::atomic::{AtomicU8, Ordering};
use core::task::{Context, Poll};
use core::time::Duration;
use std::sync::Arc;

use sluice_sys::*;

use crate::error::{self, Result, SluiceError};
use crate::future::{notify_after_done, wait_for_done, wait_for_drop_done, WakerSlot};
use crate::{ByteGate, GateInner, GroupInner, LaneClass, LaneInner, TaskGroup, TokenLane};

const STATE_UNINIT: u8 = 0;
const STATE_ARMED: u8 = 1;
const STATE_DONE: u8 = 2;

/* --------------------------------------------------------------------------
 * OpAttrs Builder (`'static + Clone + Send + Sync`)
 * -------------------------------------------------------------------------- */

/// Fluent builder for per-operation Sluice attributes (`slc_op_attrs_t` + optional
/// `TaskGroup` cancellation binding).
///
/// Cloning an [`OpAttrs`] is cheap (`Arc` clone when a `cancel_group` is set) and
/// keeps the bound [`TaskGroup`] alive for the lifetime of any in-flight operation.
#[derive(Clone)]
pub struct OpAttrs {
    priority_key: u64,
    queue_deadline_ms: u64,
    trace_id: u64,
    user_tag: u64,
    cancel_group: Option<Arc<GroupInner>>,
}

impl Default for OpAttrs {
    #[inline]
    fn default() -> Self {
        Self::new()
    }
}

impl core::fmt::Debug for OpAttrs {
    fn fmt(&self, f: &mut core::fmt::Formatter<'_>) -> core::fmt::Result {
        f.debug_struct("OpAttrs")
            .field("priority_key", &self.priority_key)
            .field("queue_deadline_ms", &self.queue_deadline_ms)
            .field("trace_id", &self.trace_id)
            .field("user_tag", &self.user_tag)
            .field("has_cancel_group", &self.cancel_group.is_some())
            .finish()
    }
}

impl OpAttrs {
    /// Creates default attributes (`priority_key = SLC_LANE_PRIO_DEFAULT`, no deadline,
    /// no cancel group, `trace_id = 0`, `user_tag = 0`).
    #[inline]
    pub fn new() -> Self {
        Self {
            priority_key: SLC_LANE_PRIO_DEFAULT,
            queue_deadline_ms: 0,
            trace_id: 0,
            user_tag: 0,
            cancel_group: None,
        }
    }

    /// Sets the lower-is-higher-priority key for priority queueing.
    #[inline]
    pub fn priority(mut self, priority_key: u64) -> Self {
        self.priority_key = priority_key;
        self
    }

    /// Binds this operation to a [`TaskGroup`] so `group.request_cancel(...)` cancels
    /// queued acquires with `SLC_ERR_CANCELLED`.
    #[inline]
    pub fn cancel_group(mut self, group: &TaskGroup) -> Self {
        self.cancel_group = Some(Arc::clone(group.inner()));
        self
    }

    /// Sets the relative queue wait deadline in milliseconds (`0` = no deadline).
    #[inline]
    pub fn deadline_ms(mut self, queue_deadline_ms: u64) -> Self {
        self.queue_deadline_ms = queue_deadline_ms;
        self
    }

    /// Sets the relative queue wait deadline from a [`Duration`].
    /// Non-zero sub-millisecond durations round up to `1 ms` so callers never
    /// accidentally disable the deadline.
    #[inline]
    pub fn deadline(mut self, dur: Duration) -> Self {
        if dur.is_zero() {
            self.queue_deadline_ms = 0;
        } else {
            let ms = dur.as_millis().min(u64::MAX as u128) as u64;
            self.queue_deadline_ms = ms.max(1);
        }
        self
    }

    /// Sets the correlation `trace_id` recorded in Sluice's lock-free TraceRing.
    #[inline]
    pub fn trace_id(mut self, trace_id: u64) -> Self {
        self.trace_id = trace_id;
        self
    }

    /// Sets a caller-defined `user_tag` (used in raw CQ modes; overridden by internal
    /// slab tags when submitted through `TokioCqDriver`).
    #[inline]
    pub fn user_tag(mut self, user_tag: u64) -> Self {
        self.user_tag = user_tag;
        self
    }

    #[inline]
    pub fn priority_key(&self) -> u64 {
        self.priority_key
    }

    #[inline]
    pub fn queue_deadline_ms(&self) -> u64 {
        self.queue_deadline_ms
    }

    #[inline]
    pub fn get_trace_id(&self) -> u64 {
        self.trace_id
    }

    #[inline]
    pub fn get_user_tag(&self) -> u64 {
        self.user_tag
    }

    #[inline]
    pub(crate) fn group_raw(&self) -> slc_group_t {
        match self.cancel_group {
            Some(ref g) => g.raw,
            None => ptr::null_mut(),
        }
    }

    #[cfg(feature = "tokio")]
    #[inline]
    pub(crate) fn clone_group_inner(&self) -> Option<Arc<GroupInner>> {
        self.cancel_group.as_ref().map(Arc::clone)
    }

    /// Initializes a C `slc_op_attrs_t` populated from this builder.
    pub(crate) fn to_raw_attrs(
        &self,
        cq_or_null: slc_cq_t,
        user_tag_override: Option<u64>,
    ) -> Result<slc_op_attrs_t> {
        let mut raw = unsafe { core::mem::zeroed::<slc_op_attrs_t>() };
        error::check(unsafe { slc_op_attrs_init(&mut raw, core::mem::size_of_val(&raw)) })?;
        raw.priority_key = self.priority_key;
        raw.queue_deadline_ms = self.queue_deadline_ms;
        raw.cq_or_null = cq_or_null;
        raw.user_tag = user_tag_override.unwrap_or(self.user_tag);
        raw.trace_id = self.trace_id;
        Ok(raw)
    }
}

/* --------------------------------------------------------------------------
 * OwnedLease (`'static + Send`, safe for `tokio::spawn`)
 * -------------------------------------------------------------------------- */

/// `'static` `!Copy` RAII `ByteGate` lease holding an `Arc` to its parent gate
/// so it can be moved freely across `tokio::spawn` task boundaries.
#[must_use = "OwnedLease releases immediately if dropped"]
pub struct OwnedLease {
    gate: Arc<GateInner>,
    token: slc_lease_token_t,
}

unsafe impl Send for OwnedLease {}

impl OwnedLease {
    #[inline]
    pub(crate) fn from_raw(gate: Arc<GateInner>, token: slc_lease_token_t) -> Self {
        Self { gate, token }
    }

    #[inline]
    pub fn token(&self) -> slc_lease_token_t {
        self.token
    }

    #[inline]
    pub fn shrink(&mut self, new_bytes: i64) -> Result<()> {
        error::check(unsafe { slc_gate_shrink_lease(self.gate.raw, self.token, new_bytes) })
    }

    #[inline]
    pub fn try_resize(&mut self, new_bytes: i64, new_cls: LaneClass) -> Result<bool> {
        let rc = unsafe {
            slc_gate_try_resize_lease(
                self.gate.raw,
                self.token,
                new_cls as slc_lane_class_t,
                new_bytes,
            )
        };
        match rc {
            SLC_OK => Ok(true),
            SLC_ERR_BUSY => Ok(false),
            err => Err(SluiceError::new(err)),
        }
    }

    /// Consumes the guard without releasing, returning the raw generational token.
    #[inline]
    pub fn into_raw(mut self) -> slc_lease_token_t {
        let tok = self.token;
        self.token = 0;
        tok
    }
}

impl Drop for OwnedLease {
    fn drop(&mut self) {
        if self.token != 0 {
            let tok = self.token;
            self.token = 0;
            unsafe {
                let _ = slc_gate_release(self.gate.raw, tok);
            }
        }
    }
}

/* --------------------------------------------------------------------------
 * OwnedPermit (`'static + Send`, safe for `tokio::spawn`)
 * -------------------------------------------------------------------------- */

/// `'static` `!Copy` RAII `TokenLane` permit holding an `Arc` to its parent lane
/// so it can be moved freely across `tokio::spawn` task boundaries.
#[must_use = "OwnedPermit releases immediately if dropped"]
pub struct OwnedPermit {
    lane: Arc<LaneInner>,
    token: slc_permit_token_t,
    permit_id: u32,
}

unsafe impl Send for OwnedPermit {}

impl OwnedPermit {
    #[inline]
    pub(crate) fn from_raw(
        lane: Arc<LaneInner>,
        token: slc_permit_token_t,
        permit_id: u32,
    ) -> Self {
        Self {
            lane,
            token,
            permit_id,
        }
    }

    #[inline]
    pub fn token(&self) -> slc_permit_token_t {
        self.token
    }

    #[inline]
    pub fn permit_id(&self) -> u32 {
        self.permit_id
    }

    /// Consumes the guard without releasing, returning the raw generational token.
    #[inline]
    pub fn into_raw(mut self) -> slc_permit_token_t {
        let tok = self.token;
        self.token = 0;
        tok
    }
}

impl Drop for OwnedPermit {
    fn drop(&mut self) {
        if self.token != 0 {
            let tok = self.token;
            self.token = 0;
            unsafe {
                let _ = slc_lane_release_permit(self.lane.raw, tok);
            }
        }
    }
}

/* --------------------------------------------------------------------------
 * OwnedGateAcquireFuture (`'static + Send + !Unpin`, callback mode)
 * -------------------------------------------------------------------------- */

/// `'static` callback-mode `!Unpin` future acquiring an [`OwnedLease`] with
/// full [`OpAttrs`] support (`priority`, `cancel_group`, `deadline`, `trace_id`).
pub struct OwnedGateAcquireFuture {
    gate: Arc<GateInner>,
    est_bytes: i64,
    cls: LaneClass,
    ordinal: u32,
    attrs: OpAttrs,
    storage: UnsafeCell<slc_op_storage_t>,
    op: UnsafeCell<slc_op_t>,
    state: AtomicU8,
    result_ec: UnsafeCell<slc_err_t>,
    result_lease: UnsafeCell<slc_lease_token_t>,
    consumed: UnsafeCell<bool>,
    waker: WakerSlot,
    _pin: PhantomPinned,
}

unsafe impl Send for OwnedGateAcquireFuture {}

impl OwnedGateAcquireFuture {
    pub(crate) fn new(
        gate: Arc<GateInner>,
        est_bytes: i64,
        cls: LaneClass,
        ordinal: u32,
        attrs: OpAttrs,
    ) -> Self {
        Self {
            gate,
            est_bytes,
            cls,
            ordinal,
            attrs,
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
        let this = user_ctx as *const Self;
        *(*ptr::addr_of!((*this).result_ec)).get() = ec;
        *(*ptr::addr_of!((*this).result_lease)).get() = lease;
        let waiter = (*ptr::addr_of!((*this).waker)).complete_and_take();
        // VERY LAST instruction touching `this`:
        (*ptr::addr_of!((*this).state)).store(STATE_DONE, Ordering::Release);
        notify_after_done(waiter);
    }

    #[inline]
    unsafe fn finish_ready(this: *mut Self) -> Poll<Result<OwnedLease>> {
        let consumed = (*ptr::addr_of!((*this).consumed)).get();
        if *consumed {
            return Poll::Ready(Err(SluiceError::new(SLC_ERR_INVALID_ARG)));
        }
        *consumed = true;
        let ec = *(*ptr::addr_of!((*this).result_ec)).get();
        let tok = *(*ptr::addr_of!((*this).result_lease)).get();
        if ec == SLC_OK {
            let gate = Arc::clone(&*ptr::addr_of!((*this).gate));
            Poll::Ready(Ok(OwnedLease::from_raw(gate, tok)))
        } else {
            Poll::Ready(Err(SluiceError::new(ec)))
        }
    }
}

impl Future for OwnedGateAcquireFuture {
    type Output = Result<OwnedLease>;

    fn poll(self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<Self::Output> {
        let this: *mut Self = unsafe { Pin::into_inner_unchecked(self) as *mut Self };
        unsafe {
            let state = &*ptr::addr_of!((*this).state);
            match state.load(Ordering::Acquire) {
                STATE_UNINIT => {
                    let _ = (*ptr::addr_of!((*this).waker)).try_set(cx.waker());
                    let attrs_ref = &*ptr::addr_of!((*this).attrs);
                    let raw_attrs = match attrs_ref.to_raw_attrs(ptr::null_mut(), None) {
                        Ok(a) => a,
                        Err(e) => {
                            state.store(STATE_DONE, Ordering::Release);
                            *(*ptr::addr_of!((*this).consumed)).get() = true;
                            return Poll::Ready(Err(e));
                        }
                    };
                    let grp_raw = attrs_ref.group_raw();
                    let gate_ref = &*ptr::addr_of!((*this).gate);
                    let ordinal = *ptr::addr_of!((*this).ordinal);
                    let cls = *ptr::addr_of!((*this).cls);
                    let est_bytes = *ptr::addr_of!((*this).est_bytes);
                    let storage_ptr = (*ptr::addr_of!((*this).storage)).get();
                    let ctx_ptr = this.cast::<c_void>();

                    state.store(STATE_ARMED, Ordering::Release);
                    let mut out_lease: slc_lease_token_t = 0;
                    let mut out_op: slc_op_t = ptr::null_mut();
                    let rc = slc_gate_acquire_async_ex(
                        gate_ref.raw,
                        grp_raw,
                        ordinal,
                        cls as slc_lane_class_t,
                        est_bytes,
                        &raw_attrs,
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
                            Poll::Ready(Ok(OwnedLease::from_raw(
                                Arc::clone(gate_ref),
                                out_lease,
                            )))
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

impl Drop for OwnedGateAcquireFuture {
    fn drop(&mut self) {
        let this: *mut Self = self as *mut Self;
        unsafe {
            let state = &*ptr::addr_of!((*this).state);
            if state.load(Ordering::Acquire) == STATE_ARMED {
                let op = *(*ptr::addr_of!((*this).op)).get();
                if !op.is_null() {
                    let _ = slc_op_cancel(op);
                }
                // Wait strictly before `self.gate` and `self.attrs` (`cancel_group`) drop.
                wait_for_drop_done(state, &*ptr::addr_of!((*this).waker));
            }
            let consumed = *(*ptr::addr_of!((*this).consumed)).get();
            if !consumed && state.load(Ordering::Acquire) == STATE_DONE {
                let ec = *(*ptr::addr_of!((*this).result_ec)).get();
                let tok = *(*ptr::addr_of!((*this).result_lease)).get();
                if ec == SLC_OK && tok != 0 {
                    let gate_ref = &*ptr::addr_of!((*this).gate);
                    let _ = slc_gate_release(gate_ref.raw, tok);
                }
            }
        }
    }
}

/* --------------------------------------------------------------------------
 * ByteGate & TokenLane Owned Methods
 * -------------------------------------------------------------------------- */

impl ByteGate {
    /// Non-blocking acquire returning a `'static` [`OwnedLease`].
    pub fn try_acquire_owned(
        &self,
        est_bytes: i64,
        cls: LaneClass,
        ordinal: u32,
    ) -> Result<Option<OwnedLease>> {
        self.try_acquire_owned_with(est_bytes, cls, ordinal, &OpAttrs::new())
    }

    /// Non-blocking acquire with [`OpAttrs`] (e.g. `cancel_group`), returning [`OwnedLease`].
    pub fn try_acquire_owned_with(
        &self,
        est_bytes: i64,
        cls: LaneClass,
        ordinal: u32,
        attrs: &OpAttrs,
    ) -> Result<Option<OwnedLease>> {
        let mut tok: slc_lease_token_t = 0;
        let rc = unsafe {
            slc_gate_try_acquire(
                self.raw(),
                attrs.group_raw(),
                ordinal,
                cls as slc_lane_class_t,
                est_bytes,
                &mut tok,
            )
        };
        match rc {
            SLC_OK => Ok(Some(OwnedLease::from_raw(Arc::clone(self.inner()), tok))),
            SLC_ERR_BUSY => Ok(None),
            err => Err(SluiceError::new(err)),
        }
    }

    /// Blocking acquire returning a `'static` [`OwnedLease`].
    pub fn acquire_sync_owned(
        &self,
        est_bytes: i64,
        cls: LaneClass,
        ordinal: u32,
    ) -> Result<OwnedLease> {
        self.acquire_sync_owned_with(est_bytes, cls, ordinal, &OpAttrs::new())
    }

    /// Blocking acquire with [`OpAttrs`] (e.g. `cancel_group`), returning [`OwnedLease`].
    pub fn acquire_sync_owned_with(
        &self,
        est_bytes: i64,
        cls: LaneClass,
        ordinal: u32,
        attrs: &OpAttrs,
    ) -> Result<OwnedLease> {
        let mut tok: slc_lease_token_t = 0;
        error::check(unsafe {
            slc_gate_acquire_sync(
                self.raw(),
                attrs.group_raw(),
                ordinal,
                cls as slc_lane_class_t,
                est_bytes,
                &mut tok,
            )
        })?;
        Ok(OwnedLease::from_raw(Arc::clone(self.inner()), tok))
    }

    /// Callback-mode `'static` async acquire returning [`OwnedGateAcquireFuture`].
    pub fn acquire_async_owned(
        &self,
        est_bytes: i64,
        cls: LaneClass,
        ordinal: u32,
    ) -> OwnedGateAcquireFuture {
        self.acquire_async_owned_with(est_bytes, cls, ordinal, OpAttrs::new())
    }

    /// Callback-mode `'static` async acquire with full [`OpAttrs`] (`priority`,
    /// `cancel_group`, `deadline`, `trace_id`).
    pub fn acquire_async_owned_with(
        &self,
        est_bytes: i64,
        cls: LaneClass,
        ordinal: u32,
        attrs: OpAttrs,
    ) -> OwnedGateAcquireFuture {
        OwnedGateAcquireFuture::new(Arc::clone(self.inner()), est_bytes, cls, ordinal, attrs)
    }
}

impl TokenLane {
    /// Non-blocking permit acquire returning a `'static` [`OwnedPermit`].
    pub fn try_acquire_permit_owned(
        &self,
        cls: LaneClass,
        ordinal: u32,
    ) -> Result<Option<OwnedPermit>> {
        self.try_acquire_permit_owned_with(cls, ordinal, &OpAttrs::new())
    }

    /// Non-blocking permit acquire with [`OpAttrs`] (e.g. `cancel_group`),
    /// returning a `'static` [`OwnedPermit`].
    pub fn try_acquire_permit_owned_with(
        &self,
        cls: LaneClass,
        ordinal: u32,
        attrs: &OpAttrs,
    ) -> Result<Option<OwnedPermit>> {
        let mut p = slc_lane_permit_t {
            token: 0,
            permit_id: 0,
            reserved0: 0,
            permit_ctx: ptr::null_mut(),
        };
        let rc = unsafe {
            slc_lane_try_acquire_permit(
                self.raw(),
                attrs.group_raw(),
                ordinal,
                cls as slc_lane_class_t,
                &mut p,
            )
        };
        match rc {
            SLC_OK => Ok(Some(OwnedPermit::from_raw(
                Arc::clone(self.inner()),
                p.token,
                p.permit_id,
            ))),
            SLC_ERR_BUSY => Ok(None),
            err => Err(SluiceError::new(err)),
        }
    }
}

/* --------------------------------------------------------------------------
 * Tokio CQ `'static` Owned Futures (`feature = "tokio"`)
 * -------------------------------------------------------------------------- */
#[cfg(feature = "tokio")]
mod tokio_owned {
    use super::*;
    use crate::tokio_cq::{CqSlabInner, OpSlot, SlotCleanup, SlotResult, TokioCqDriver};

    /// `'static + Send + Unpin` Tokio CQ future resolving to [`OwnedLease`].
    /// Can be moved directly into `tokio::spawn`.
    pub struct TokioOwnedGateFuture {
        cq_inner: Arc<CqSlabInner>,
        gate: Arc<GateInner>,
        est_bytes: i64,
        cls: LaneClass,
        ordinal: u32,
        attrs: OpAttrs,
        slot: Option<(usize, u32)>,
        done: bool,
    }

    impl TokioOwnedGateFuture {
        pub(crate) fn new(
            cq_inner: Arc<CqSlabInner>,
            gate: Arc<GateInner>,
            est_bytes: i64,
            cls: LaneClass,
            ordinal: u32,
            attrs: OpAttrs,
        ) -> Self {
            Self {
                cq_inner,
                gate,
                est_bytes,
                cls,
                ordinal,
                attrs,
                slot: None,
                done: false,
            }
        }
    }

    impl Future for TokioOwnedGateFuture {
        type Output = Result<OwnedLease>;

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
                    return Poll::Ready(
                        res.map(|lease| OwnedLease::from_raw(Arc::clone(&self.gate), lease)),
                    );
                }
            }

            if self.cq_inner.closing.load(Ordering::Acquire) {
                self.done = true;
                return Poll::Ready(Err(SluiceError::new(SLC_ERR_ENGINE_CLOSING)));
            }

            // Lock-free try-acquire fast path when uncontended (respecting cancel_group).
            let mut fast_tok: slc_lease_token_t = 0;
            let fast_rc = unsafe {
                slc_gate_try_acquire(
                    self.gate.raw,
                    self.attrs.group_raw(),
                    self.ordinal,
                    self.cls as slc_lane_class_t,
                    self.est_bytes,
                    &mut fast_tok,
                )
            };
            match fast_rc {
                SLC_OK => {
                    self.done = true;
                    return Poll::Ready(Ok(OwnedLease::from_raw(
                        Arc::clone(&self.gate),
                        fast_tok,
                    )));
                }
                SLC_ERR_BUSY | SLC_ERR_NO_MEM => {}
                err => {
                    self.done = true;
                    return Poll::Ready(Err(SluiceError::new(err)));
                }
            }

            let alloc = {
                let mut slab = self.cq_inner.slab.lock().expect("slab mutex poisoned");
                if self.cq_inner.closing.load(Ordering::Acquire) {
                    Err(SLC_ERR_ENGINE_CLOSING)
                } else if let Some((idx, gen, storage_ptr, _cq_node_ptr)) = slab.alloc(
                    SlotCleanup::Gate(Arc::clone(&self.gate), self.attrs.clone_group_inner()),
                ) {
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

            let raw_attrs = match self
                .attrs
                .to_raw_attrs(self.cq_inner.cq, Some(OpSlot::encode_tag(idx, gen)))
            {
                Ok(a) => a,
                Err(e) => {
                    self.cq_inner
                        .slab
                        .lock()
                        .expect("slab mutex poisoned")
                        .release_slot(idx);
                    self.done = true;
                    return Poll::Ready(Err(e));
                }
            };

            let mut out_lease: slc_lease_token_t = 0;
            let mut out_op: slc_op_t = ptr::null_mut();
            let rc = unsafe {
                slc_gate_acquire_async_ex(
                    self.gate.raw,
                    self.attrs.group_raw(),
                    self.ordinal,
                    self.cls as slc_lane_class_t,
                    self.est_bytes,
                    &raw_attrs,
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
                    Poll::Ready(Ok(OwnedLease::from_raw(
                        Arc::clone(&self.gate),
                        out_lease,
                    )))
                }
                SLC_PENDING => {
                    let mut need_cancel_for_close = false;
                    let outcome = {
                        let mut slab = self.cq_inner.slab.lock().expect("slab mutex poisoned");
                        if slab.slots[idx].in_use && slab.slots[idx].generation == gen {
                            slab.slots[idx].op = out_op;
                            if let Some(SlotResult::Gate { ec, lease }) =
                                slab.slots[idx].result.take()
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
                            Poll::Ready(res.map(|lease| {
                                OwnedLease::from_raw(Arc::clone(&self.gate), lease)
                            }))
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

    impl Drop for TokioOwnedGateFuture {
        fn drop(&mut self) {
            if let Some((idx, gen)) = self.slot.take() {
                self.cq_inner.abandon_and_cancel(idx, gen);
            }
        }
    }

    /// `'static + Send + Unpin` Tokio CQ future resolving to [`OwnedPermit`].
    /// Can be moved directly into `tokio::spawn`.
    pub struct TokioOwnedLaneFuture {
        cq_inner: Arc<CqSlabInner>,
        lane: Arc<LaneInner>,
        cls: LaneClass,
        ordinal: u32,
        attrs: OpAttrs,
        slot: Option<(usize, u32)>,
        done: bool,
    }

    impl TokioOwnedLaneFuture {
        pub(crate) fn new(
            cq_inner: Arc<CqSlabInner>,
            lane: Arc<LaneInner>,
            cls: LaneClass,
            ordinal: u32,
            attrs: OpAttrs,
        ) -> Self {
            Self {
                cq_inner,
                lane,
                cls,
                ordinal,
                attrs,
                slot: None,
                done: false,
            }
        }
    }

    impl Future for TokioOwnedLaneFuture {
        type Output = Result<OwnedPermit>;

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
                    return Poll::Ready(res.map(|(tok, pid)| {
                        OwnedPermit::from_raw(Arc::clone(&self.lane), tok, pid)
                    }));
                }
            }

            if self.cq_inner.closing.load(Ordering::Acquire) {
                self.done = true;
                return Poll::Ready(Err(SluiceError::new(SLC_ERR_ENGINE_CLOSING)));
            }

            // Lock-free try-acquire fast path when uncontended (respecting cancel_group).
            let mut fast_p = slc_lane_permit_t {
                token: 0,
                permit_id: 0,
                reserved0: 0,
                permit_ctx: ptr::null_mut(),
            };
            let fast_rc = unsafe {
                slc_lane_try_acquire_permit(
                    self.lane.raw,
                    self.attrs.group_raw(),
                    self.ordinal,
                    self.cls as slc_lane_class_t,
                    &mut fast_p,
                )
            };
            match fast_rc {
                SLC_OK => {
                    self.done = true;
                    return Poll::Ready(Ok(OwnedPermit::from_raw(
                        Arc::clone(&self.lane),
                        fast_p.token,
                        fast_p.permit_id,
                    )));
                }
                SLC_ERR_BUSY => {}
                err => {
                    self.done = true;
                    return Poll::Ready(Err(SluiceError::new(err)));
                }
            }

            let alloc = {
                let mut slab = self.cq_inner.slab.lock().expect("slab mutex poisoned");
                if self.cq_inner.closing.load(Ordering::Acquire) {
                    Err(SLC_ERR_ENGINE_CLOSING)
                } else if let Some((idx, gen, storage_ptr, _cq_node_ptr)) = slab.alloc(
                    SlotCleanup::Lane(Arc::clone(&self.lane), self.attrs.clone_group_inner()),
                ) {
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

            let raw_attrs = match self
                .attrs
                .to_raw_attrs(self.cq_inner.cq, Some(OpSlot::encode_tag(idx, gen)))
            {
                Ok(a) => a,
                Err(e) => {
                    self.cq_inner
                        .slab
                        .lock()
                        .expect("slab mutex poisoned")
                        .release_slot(idx);
                    self.done = true;
                    return Poll::Ready(Err(e));
                }
            };

            let mut out_permit = slc_lane_permit_t {
                token: 0,
                permit_id: 0,
                reserved0: 0,
                permit_ctx: ptr::null_mut(),
            };
            let mut out_op: slc_op_t = ptr::null_mut();
            let rc = unsafe {
                slc_lane_acquire_permit_async(
                    self.lane.raw,
                    self.attrs.group_raw(),
                    self.ordinal,
                    self.cls as slc_lane_class_t,
                    &raw_attrs,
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
                    Poll::Ready(Ok(OwnedPermit::from_raw(
                        Arc::clone(&self.lane),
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
                            Poll::Ready(res.map(|(tok, pid)| {
                                OwnedPermit::from_raw(Arc::clone(&self.lane), tok, pid)
                            }))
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

    impl Drop for TokioOwnedLaneFuture {
        fn drop(&mut self) {
            if let Some((idx, gen)) = self.slot.take() {
                self.cq_inner.abandon_and_cancel(idx, gen);
            }
        }
    }

    impl TokioCqDriver {
        /// Acquires a `'static` [`OwnedLease`] suitable for moving into `tokio::spawn`.
        pub fn acquire_lease_owned(
            &self,
            gate: &ByteGate,
            est_bytes: i64,
            cls: LaneClass,
            ordinal: u32,
        ) -> TokioOwnedGateFuture {
            self.acquire_lease_owned_with(gate, est_bytes, cls, ordinal, OpAttrs::new())
        }

        /// Acquires a `'static` [`OwnedLease`] with full [`OpAttrs`] (`priority`,
        /// `cancel_group`, `deadline`, `trace_id`).
        pub fn acquire_lease_owned_with(
            &self,
            gate: &ByteGate,
            est_bytes: i64,
            cls: LaneClass,
            ordinal: u32,
            attrs: OpAttrs,
        ) -> TokioOwnedGateFuture {
            TokioOwnedGateFuture::new(
                Arc::clone(self.inner()),
                Arc::clone(gate.inner()),
                est_bytes,
                cls,
                ordinal,
                attrs,
            )
        }

        /// Acquires a `'static` [`OwnedPermit`] suitable for moving into `tokio::spawn`.
        pub fn acquire_permit_owned(
            &self,
            lane: &TokenLane,
            cls: LaneClass,
            ordinal: u32,
        ) -> TokioOwnedLaneFuture {
            self.acquire_permit_owned_with(lane, cls, ordinal, OpAttrs::new())
        }

        /// Acquires a `'static` [`OwnedPermit`] with full [`OpAttrs`] (`priority`,
        /// `cancel_group`, `deadline`, `trace_id`).
        pub fn acquire_permit_owned_with(
            &self,
            lane: &TokenLane,
            cls: LaneClass,
            ordinal: u32,
            attrs: OpAttrs,
        ) -> TokioOwnedLaneFuture {
            TokioOwnedLaneFuture::new(
                Arc::clone(self.inner()),
                Arc::clone(lane.inner()),
                cls,
                ordinal,
                attrs,
            )
        }
    }
}

#[cfg(feature = "tokio")]
pub use tokio_owned::{TokioOwnedGateFuture, TokioOwnedLaneFuture};
