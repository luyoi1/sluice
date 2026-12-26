//! Safe RAII, `Pin<OpFuture>`, and optional cross-platform Tokio CQ bindings for Sluice.

#![cfg_attr(docsrs, feature(doc_cfg))]

pub mod committer_raw;
pub mod cq_driver;
pub mod error;
pub mod future;
pub mod owned;
pub mod reactor;
#[cfg(feature = "tokio")]
pub mod tokio_cq;

use core::ffi::c_void;
use core::marker::PhantomData;
use core::ptr::{self, NonNull};
use core::sync::atomic::{AtomicU64, Ordering};
use std::sync::{Arc, Mutex};

pub use committer_raw::{BatchScratch, OrderedCommitterRaw};
pub use cq_driver::{
    CqDriver, CqGateAcquireFuture, CqGroupDrainFuture, CqLaneRunFuture, CqTimerFuture,
    CqWindowWatchFuture, LocalCqDriver,
};
pub use error::{EngineCloseError, Result, SluiceError, SubmitError};
pub use future::{GateAcquireFuture, LaneRunFuture, TimerSleepFuture};
pub use owned::{
    CqOwnedGateFuture, CqOwnedLaneFuture, OpAttrs, OwnedGateAcquireFuture, OwnedLease, OwnedPermit,
};
#[cfg(feature = "tokio")]
pub use owned::{TokioOwnedGateFuture, TokioOwnedLaneFuture};
#[cfg(unix)]
pub use reactor::{LocalWakeFd, ReactorWakeFd};
#[cfg(feature = "tokio")]
pub use reactor::TokioReactor;
pub use reactor::{CqReactor, LocalCqReactor, LocalTaskHandle, ReactorTaskHandle, SharedReactor};
pub use sluice_sys::{
    slc_committer_stats_t as CommitterStats, slc_cq_event_t as CqEvent,
    slc_cq_stats_t as CqStats, slc_engine_stats_t as EngineStats, slc_gate_stats_t as GateStats,
    slc_group_stats_t as GroupStats, slc_lane_stats_t as LaneStats,
    slc_latency_hist_t as LatencyHist, slc_trace_event_t as TraceEvent, slc_window_watch_token_t,
    SLC_ABI_VERSION_1_10, SLC_ABI_VERSION_1_7, SLC_ABI_VERSION_1_8, SLC_ABI_VERSION_1_9,
    SLC_COMMITTER_WATCH_NEXT_ADVANCE, SLC_CQ_EVENT_COMMITTER_WINDOW, SLC_CQ_EVENT_GROUP_DRAINED,
    SLC_FLAG_TRACE_OVERWRITE_OLDEST, SLC_LANE_PRIO_DEFAULT, SLC_TRACE_DRAIN_FLAG_MORE,
    SLC_TRACE_DRAIN_FLAG_OVERWRITTEN, SLC_TRACE_DRAIN_FLAG_TRANSIENT_GAP, SLC_TRACE_MASK_ALL,
    SLC_TRACE_MASK_CANCEL, SLC_TRACE_MASK_COMMITTER, SLC_TRACE_MASK_ENGINE,
    SLC_TRACE_MASK_FAST_PATH, SLC_TRACE_MASK_GATE, SLC_TRACE_MASK_LANE, SLC_TRACE_MASK_NONE,
    SLC_TRACE_MASK_WAIT_DIAG,
};
use sluice_sys::*;

/// Returns the loaded C library ABI version (`SLC_ABI_VERSION_1_10`).
#[inline]
pub fn abi_version() -> u32 {
    unsafe { slc_abi_version() }
}

/// Lock-free monotonic timestamp in nanoseconds matching trace events and timers.
#[inline]
pub fn monotonic_now_ns() -> u64 {
    unsafe { slc_monotonic_now_ns() }
}

/// Read-only bitmask of current thread's Sluice execution context (`SLC_THREAD_CTX_*`).
#[inline]
pub fn thread_context_flags() -> u32 {
    unsafe { slc_thread_context_flags() }
}

/// Lane isolation class for `ByteGate`, `TokenLane`, and `TaskGroup`.
#[repr(u8)]
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum LaneClass {
    Fast = SLC_LANE_FAST,
    Slow = SLC_LANE_SLOW,
    Keep = SLC_LANE_KEEP,
}

/// Queue deadline enforcement mode.
#[repr(u32)]
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum DeadlineMode {
    Lazy = SLC_DEADLINE_MODE_LAZY,
    Active = SLC_DEADLINE_MODE_ACTIVE,
}

/// Engine priority levels.
#[repr(u8)]
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Priority {
    P0Egress = SLC_PRIO_P0_EGRESS,
    P1Compute = SLC_PRIO_P1_COMPUTE,
    P2Ingress = SLC_PRIO_P2_INGRESS,
}

/* --------------------------------------------------------------------------
 * Engine
 * -------------------------------------------------------------------------- */
pub(crate) struct EngineInner {
    raw: slc_engine_t,
    close_timeout_ms: AtomicU64,
}

unsafe impl Send for EngineInner {}
unsafe impl Sync for EngineInner {}

impl Drop for EngineInner {
    fn drop(&mut self) {
        if !self.raw.is_null() {
            unsafe {
                // Inside CompletionQueue::wake_fn (`IN_WAKE_FN`), no Sluice C API
                // re-entry (except `slc_thread_context_flags`) and no blocking stdio
                // locks are permitted; leak the native handle safely instead of
                // risking deadlock or panicking in Drop.
                if (slc_thread_context_flags() & SLC_THREAD_CTX_IN_WAKE_FN) != 0 {
                    return;
                }
                let timeout_ms = self.close_timeout_ms.load(Ordering::Acquire);
                let rc = slc_engine_destroy(self.raw, timeout_ms);
                if rc == SLC_OK {
                    self.raw = ptr::null_mut();
                } else if rc != SLC_ERR_FORK_POISONED {
                    // Best-effort non-blocking close signal so any still-running pool
                    // enters the closing state (e.g. SLC_ERR_SELF_DESTROY from a worker).
                    let _ = slc_engine_request_close(self.raw);
                    // Report diagnostic without panicking even if stderr is closed.
                    use std::io::Write;
                    let err = SluiceError::new(rc);
                    let _ = writeln!(
                        std::io::stderr(),
                        "sluice: Engine::drop failed ({err}, timeout_ms={timeout_ms}); \
                         native engine handle leaked to avoid panicking in Drop. \
                         Call Engine::close(timeout_ms) explicitly for deterministic shutdown."
                    );
                }
            }
        }
    }
}

/// Builder options for [`Engine`].
#[derive(Clone, Debug, Default)]
pub struct EngineOptions {
    pub compute_threads: u32,
    pub worker_stack_bytes: usize,
    pub fast_slow_weight_ratio: u32,
    pub aging_threshold_seq: u32,
    pub trace_ring_capacity: u32,
    pub trace_init_mask: u32,
    pub enable_latency_hist: bool,
    /// `SLUICE_1.10`: flight-recorder overwrite-oldest mode for TraceRing
    /// (requires `trace_ring_capacity > 0`).
    pub trace_overwrite_oldest: bool,
}

/// Result of [`Engine::drain_trace`].
#[derive(Clone, Debug)]
pub struct TraceDrain {
    pub events: Vec<TraceEvent>,
    pub dropped_total: u64,
    pub flags: u32,
}

/// Reference-counted Sluice Engine handle. Children hold a cloned
/// `Arc<EngineInner>` so they always destroy before the engine.
#[derive(Clone)]
pub struct Engine {
    inner: Arc<EngineInner>,
}

impl Engine {
    /// Default quiesce timeout in milliseconds used by `Engine`'s fallback `Drop`.
    pub const DEFAULT_CLOSE_TIMEOUT_MS: u64 = 5_000;

    pub fn new(opts: EngineOptions) -> Result<Self> {
        let mut raw_opts = unsafe { core::mem::zeroed::<slc_engine_options_t>() };
        error::check(unsafe {
            slc_engine_options_init(&mut raw_opts, core::mem::size_of_val(&raw_opts))
        })?;
        raw_opts.compute_threads = opts.compute_threads;
        raw_opts.worker_stack_bytes = opts.worker_stack_bytes;
        if opts.fast_slow_weight_ratio > 0 {
            raw_opts.fast_slow_weight_ratio = opts.fast_slow_weight_ratio;
        }
        if opts.aging_threshold_seq > 0 {
            raw_opts.aging_threshold_seq = opts.aging_threshold_seq;
        }
        raw_opts.trace_ring_capacity = opts.trace_ring_capacity;
        raw_opts.trace_init_mask = opts.trace_init_mask;
        if opts.enable_latency_hist {
            raw_opts.flags |= SLC_FLAG_LATENCY_HIST;
        }
        if opts.trace_overwrite_oldest {
            raw_opts.flags |= SLC_FLAG_TRACE_OVERWRITE_OLDEST;
        }
        let mut raw: slc_engine_t = ptr::null_mut();
        error::check(unsafe { slc_engine_create(&raw_opts, &mut raw) })?;
        Ok(Self {
            inner: Arc::new(EngineInner {
                raw,
                close_timeout_ms: AtomicU64::new(Self::DEFAULT_CLOSE_TIMEOUT_MS),
            }),
        })
    }

    #[inline]
    pub fn raw(&self) -> slc_engine_t {
        self.inner.raw
    }

    #[inline]
    pub(crate) fn inner(&self) -> &Arc<EngineInner> {
        &self.inner
    }

    #[inline]
    pub fn worker_count(&self) -> u32 {
        unsafe { slc_engine_worker_count(self.inner.raw) }
    }

    #[inline]
    pub fn in_worker_thread(&self) -> bool {
        unsafe { slc_engine_in_worker_thread(self.inner.raw) }
    }

    /// Returns the quiesce timeout (in milliseconds) used when the last `Engine`
    /// reference is dropped without calling [`Engine::close`].
    #[inline]
    pub fn close_timeout_ms(&self) -> u64 {
        self.inner.close_timeout_ms.load(Ordering::Acquire)
    }

    /// Configures the quiesce timeout (in milliseconds) used by `Drop` if the
    /// engine is dropped implicitly instead of shut down via [`Engine::close`].
    #[inline]
    pub fn set_close_timeout_ms(&self, timeout_ms: u64) {
        self.inner
            .close_timeout_ms
            .store(timeout_ms, Ordering::Release);
    }

    #[inline]
    pub fn request_close(&self) -> Result<()> {
        error::check(unsafe { slc_engine_request_close(self.inner.raw) })
    }

    /// Explicitly quiesces and destroys the native Sluice engine, waiting up to
    /// `quiesce_timeout_ms` milliseconds for active tasks and timers to drain.
    ///
    /// Requires exclusive ownership: all child handles (`ByteGate`, `TokenLane`,
    /// `ResourceLane`, `OrderedCommitter`, `TaskGroup`, `Timer`, in-flight
    /// `TokioSleepFuture`) and other `Engine` clones must be dropped first,
    /// otherwise `SLC_ERR_BUSY` is returned along with `self` inside
    /// [`EngineCloseError`] so callers can drop remaining references and retry.
    ///
    /// On quiesce timeout (`SLC_ERR_BUSY`), `SLC_ERR_SELF_DESTROY`, or
    /// `SLC_ERR_WOULD_DEADLOCK`, the still-valid `Engine` is returned inside
    /// [`EngineCloseError`] without leaking the native handle or triggering an
    /// immediate fallback `Drop` wait.
    pub fn close(self, quiesce_timeout_ms: u64) -> core::result::Result<(), EngineCloseError> {
        let mut inner = match Arc::try_unwrap(self.inner) {
            Ok(inner) => inner,
            Err(arc) => {
                return Err(EngineCloseError {
                    error: SluiceError::new(SLC_ERR_BUSY),
                    engine: Self { inner: arc },
                });
            }
        };
        let rc = unsafe { slc_engine_destroy(inner.raw, quiesce_timeout_ms) };
        if rc == SLC_OK {
            inner.raw = ptr::null_mut();
            Ok(())
        } else {
            Err(EngineCloseError {
                error: SluiceError::new(rc),
                engine: Self {
                    inner: Arc::new(inner),
                },
            })
        }
    }

    pub fn stats(&self) -> Result<EngineStats> {
        let mut s = EngineStats {
            struct_size: core::mem::size_of::<EngineStats>() as u32,
            abi_version: SLC_ENGINE_STATS_ABI_VERSION,
            ..Default::default()
        };
        error::check(unsafe { slc_engine_get_stats(self.inner.raw, &mut s) })?;
        Ok(s)
    }

    pub fn latency(&self) -> Result<(LatencyHist, LatencyHist)> {
        let mut q = LatencyHist {
            struct_size: core::mem::size_of::<LatencyHist>() as u32,
            abi_version: SLC_LATENCY_HIST_ABI_VERSION,
            ..Default::default()
        };
        let mut e = q;
        error::check(unsafe { slc_engine_get_latency(self.inner.raw, &mut q, &mut e) })?;
        Ok((q, e))
    }

    pub fn set_trace_mask(&self, mask: u32) -> Result<()> {
        error::check(unsafe { slc_engine_set_trace_mask(self.inner.raw, mask) })
    }

    pub fn trace_mask(&self) -> Result<u32> {
        let mut mask = 0u32;
        error::check(unsafe { slc_engine_get_trace_mask(self.inner.raw, &mut mask) })?;
        Ok(mask)
    }

    /// Drains up to `max_events` records from the Engine's lock-free TraceRing.
    /// Passing `max_events == 0` peeks `dropped_total` and `flags` without consuming.
    pub fn drain_trace(&self, max_events: usize) -> Result<TraceDrain> {
        let mut count = 0usize;
        let mut dropped = 0u64;
        let mut flags = 0u32;
        if max_events == 0 {
            error::check(unsafe {
                slc_engine_drain_trace(
                    self.inner.raw,
                    ptr::null_mut(),
                    0,
                    &mut count,
                    &mut dropped,
                    &mut flags,
                )
            })?;
            return Ok(TraceDrain {
                events: Vec::new(),
                dropped_total: dropped,
                flags,
            });
        }
        let mut buf = vec![TraceEvent::default(); max_events];
        error::check(unsafe {
            slc_engine_drain_trace(
                self.inner.raw,
                buf.as_mut_ptr(),
                max_events,
                &mut count,
                &mut dropped,
                &mut flags,
            )
        })?;
        buf.truncate(count);
        Ok(TraceDrain {
            events: buf,
            dropped_total: dropped,
            flags,
        })
    }

    /// Returns a `!Unpin` callback-mode sleep future backed by Engine's DeadlineRbTree.
    pub fn sleep_ms(&self, delay_ms: u64) -> TimerSleepFuture<'_> {
        TimerSleepFuture::new(self, delay_ms, SLC_TIMER_ARM_RELATIVE_MS)
    }

    unsafe extern "C" fn work_trampoline<F: FnOnce() + Send + 'static>(
        _slot_id: u32,
        _slot_ws: *mut c_void,
        task_ctx: *mut c_void,
    ) {
        if task_ctx.is_null() {
            return;
        }
        // Sluice C ABI always invokes `destroy_ctx` once after `fn` returns (and
        // also on cancellation/teardown). Take the closure out of `Option<F>` here
        // and let `destroy_task_trampoline` perform the single `Box::from_raw` free.
        let res = std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| {
            let slot = &mut *task_ctx.cast::<Option<F>>();
            if let Some(f) = slot.take() {
                f();
            }
        }));
        if res.is_err() {
            std::process::abort();
        }
    }

    unsafe extern "C" fn destroy_task_trampoline<F: FnOnce() + Send + 'static>(ctx: *mut c_void) {
        if ctx.is_null() {
            return;
        }
        let res = std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| {
            drop(Box::from_raw(ctx.cast::<Option<F>>()));
        }));
        if res.is_err() {
            std::process::abort();
        }
    }

    /// Posts a single task closure onto the engine's priority queues.
    pub fn post<F>(&self, prio: Priority, lane_cls: LaneClass, f: F) -> Result<()>
    where
        F: FnOnce() + Send + 'static,
    {
        let raw_ctx = Box::into_raw(Box::new(Some(f))).cast::<c_void>();
        let rc = unsafe {
            slc_engine_post(
                self.inner.raw,
                prio as slc_priority_t,
                lane_cls as slc_lane_class_t,
                Some(Self::work_trampoline::<F>),
                raw_ctx,
                Some(Self::destroy_task_trampoline::<F>),
            )
        };
        if rc == SLC_OK {
            Ok(())
        } else {
            unsafe {
                drop(Box::from_raw(raw_ctx.cast::<Option<F>>()));
            }
            Err(SluiceError::new(rc))
        }
    }

    /// Submits a batch of task closures onto the engine under amortized locking
    /// and worker wakeup (`slc_engine_post_batch`, `SLUICE_1.9`).
    ///
    /// Returns `(submitted_count, result)`. Any unsubmitted suffix items
    /// (`[submitted_count..]`) are safely reclaimed without leaking.
    pub fn post_batch<F>(&self, items: Vec<(Priority, LaneClass, F)>) -> (usize, Result<()>)
    where
        F: FnOnce() + Send + 'static,
    {
        if items.is_empty() {
            return (0, Ok(()));
        }
        let mut raw_items: Vec<slc_engine_batch_item_t> = Vec::with_capacity(items.len());
        for (prio, lane_cls, f) in items {
            let raw_ctx = Box::into_raw(Box::new(Some(f))).cast::<c_void>();
            raw_items.push(slc_engine_batch_item_t {
                node_or_null: ptr::null_mut(),
                fn_: Some(Self::work_trampoline::<F>),
                task_ctx: raw_ctx,
                destroy_ctx: Some(Self::destroy_task_trampoline::<F>),
                prio: prio as slc_priority_t,
                lane_cls: lane_cls as slc_lane_class_t,
                reserved: [0u8; 6],
            });
        }
        let mut submitted: usize = 0;
        let rc = unsafe {
            slc_engine_post_batch(
                self.inner.raw,
                raw_items.as_ptr(),
                raw_items.len(),
                &mut submitted,
            )
        };
        // Reclaim any items not accepted by the engine.
        for item in &raw_items[submitted..] {
            if !item.task_ctx.is_null() {
                unsafe {
                    drop(Box::from_raw(item.task_ctx.cast::<Option<F>>()));
                }
            }
        }
        (submitted, error::check(rc))
    }
}

/* --------------------------------------------------------------------------
 * ByteGate & Lease<'g>
 * -------------------------------------------------------------------------- */
pub(crate) struct GateInner {
    pub(crate) raw: slc_gate_t,
    _engine: Arc<EngineInner>,
}

unsafe impl Send for GateInner {}
unsafe impl Sync for GateInner {}

impl Drop for GateInner {
    fn drop(&mut self) {
        if !self.raw.is_null() {
            unsafe {
                let rc = slc_gate_destroy(self.raw);
                if rc != SLC_OK && rc != SLC_ERR_FORK_POISONED {
                    core::mem::forget(Arc::clone(&self._engine));
                }
            }
        }
    }
}

/// Builder options for [`ByteGate`].
#[derive(Clone, Debug)]
pub struct GateOptions {
    pub total_bytes: i64,
    pub fast_reserve_bytes: i64,
    pub clamp_oversized: bool,
    pub max_waiters_total: u32,
    pub max_waiters_slow: u32,
    pub deadline_mode: DeadlineMode,
    pub max_queued_bytes: i64,
    pub enable_latency_hist: bool,
    /// `SLUICE_1.9`: exact preallocation count for concurrent cancel groups
    /// (`0` = default, `[1, 1 << 20]` exact preallocation).
    pub max_cancel_groups: u32,
}

impl GateOptions {
    pub fn new(total_bytes: i64) -> Self {
        Self {
            total_bytes,
            fast_reserve_bytes: 0,
            clamp_oversized: false,
            max_waiters_total: 0,
            max_waiters_slow: 0,
            deadline_mode: DeadlineMode::Lazy,
            max_queued_bytes: 0,
            enable_latency_hist: false,
            max_cancel_groups: 0,
        }
    }
}

impl Default for GateOptions {
    fn default() -> Self {
        Self::new(0)
    }
}

/// Unified classified ByteGate keeping its parent `Engine` alive.
#[derive(Clone)]
pub struct ByteGate {
    inner: Arc<GateInner>,
}

impl ByteGate {
    pub fn new(engine: &Engine, opts: GateOptions) -> Result<Self> {
        let mut raw_opts = unsafe { core::mem::zeroed::<slc_gate_options_t>() };
        error::check(unsafe {
            slc_gate_options_init(&mut raw_opts, core::mem::size_of_val(&raw_opts))
        })?;
        raw_opts.total_bytes = opts.total_bytes;
        raw_opts.fast_reserve_bytes = opts.fast_reserve_bytes;
        raw_opts.clamp_oversized = u32::from(opts.clamp_oversized);
        raw_opts.max_waiters_total = opts.max_waiters_total;
        raw_opts.max_waiters_slow = opts.max_waiters_slow;
        raw_opts.deadline_mode = opts.deadline_mode as u32;
        raw_opts.max_queued_bytes = opts.max_queued_bytes;
        if opts.enable_latency_hist {
            raw_opts.flags |= SLC_FLAG_LATENCY_HIST;
        }
        raw_opts.max_cancel_groups = opts.max_cancel_groups;
        let mut raw: slc_gate_t = ptr::null_mut();
        error::check(unsafe { slc_gate_create_ex(engine.raw(), &raw_opts, &mut raw) })?;
        Ok(Self {
            inner: Arc::new(GateInner {
                raw,
                _engine: Arc::clone(&engine.inner),
            }),
        })
    }

    #[inline]
    pub fn raw(&self) -> slc_gate_t {
        self.inner.raw
    }

    #[inline]
    pub(crate) fn inner(&self) -> &Arc<GateInner> {
        &self.inner
    }

    pub fn try_acquire(
        &self,
        est_bytes: i64,
        cls: LaneClass,
        ordinal: u32,
    ) -> Result<Option<Lease<'_>>> {
        let mut tok: slc_lease_token_t = 0;
        let rc = unsafe {
            slc_gate_try_acquire(
                self.inner.raw,
                ptr::null_mut(),
                ordinal,
                cls as slc_lane_class_t,
                est_bytes,
                &mut tok,
            )
        };
        match rc {
            SLC_OK => Ok(Some(Lease::from_raw(self, tok))),
            SLC_ERR_BUSY => Ok(None),
            err => Err(SluiceError::new(err)),
        }
    }

    pub fn acquire_sync(
        &self,
        est_bytes: i64,
        cls: LaneClass,
        ordinal: u32,
    ) -> Result<Lease<'_>> {
        let mut tok: slc_lease_token_t = 0;
        error::check(unsafe {
            slc_gate_acquire_sync(
                self.inner.raw,
                ptr::null_mut(),
                ordinal,
                cls as slc_lane_class_t,
                est_bytes,
                &mut tok,
            )
        })?;
        Ok(Lease::from_raw(self, tok))
    }

    pub fn acquire_async(
        &self,
        est_bytes: i64,
        cls: LaneClass,
        ordinal: u32,
    ) -> GateAcquireFuture<'_> {
        GateAcquireFuture::new(self, est_bytes, cls, ordinal, SLC_LANE_PRIO_DEFAULT, 0, 0)
    }

    pub fn set_budget(&self, new_total_bytes: i64, new_fast_reserve_bytes: i64) -> Result<()> {
        error::check(unsafe {
            slc_gate_set_budget(self.inner.raw, new_total_bytes, new_fast_reserve_bytes)
        })
    }

    pub fn stats(&self) -> Result<GateStats> {
        let mut s = GateStats {
            struct_size: core::mem::size_of::<GateStats>() as u32,
            abi_version: SLC_GATE_STATS_ABI_VERSION,
            ..Default::default()
        };
        error::check(unsafe { slc_gate_get_stats(self.inner.raw, &mut s) })?;
        Ok(s)
    }

    pub fn latency(&self) -> Result<LatencyHist> {
        let mut h = LatencyHist {
            struct_size: core::mem::size_of::<LatencyHist>() as u32,
            abi_version: SLC_LATENCY_HIST_ABI_VERSION,
            ..Default::default()
        };
        error::check(unsafe { slc_gate_get_latency(self.inner.raw, &mut h) })?;
        Ok(h)
    }
}

/// `!Copy` RAII ByteGate lease that automatically calls `slc_gate_release` on drop.
#[must_use = "ByteGate Lease releases immediately if dropped"]
pub struct Lease<'g> {
    gate: &'g ByteGate,
    token: slc_lease_token_t,
}

unsafe impl Send for Lease<'_> {}

impl<'g> Lease<'g> {
    #[inline]
    pub(crate) fn from_raw(gate: &'g ByteGate, token: slc_lease_token_t) -> Self {
        Self { gate, token }
    }

    #[inline]
    pub fn token(&self) -> slc_lease_token_t {
        self.token
    }

    #[inline]
    pub fn shrink(&mut self, new_bytes: i64) -> Result<()> {
        error::check(unsafe { slc_gate_shrink_lease(self.gate.raw(), self.token, new_bytes) })
    }

    #[inline]
    pub fn try_resize(&mut self, new_bytes: i64, new_cls: LaneClass) -> Result<bool> {
        let rc = unsafe {
            slc_gate_try_resize_lease(
                self.gate.raw(),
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

impl Drop for Lease<'_> {
    fn drop(&mut self) {
        if self.token != 0 {
            let tok = self.token;
            self.token = 0;
            unsafe {
                let _ = slc_gate_release(self.gate.raw(), tok);
            }
        }
    }
}

/* --------------------------------------------------------------------------
 * TokenLane & Permit<'l>
 * -------------------------------------------------------------------------- */
pub(crate) struct LaneInner {
    pub(crate) raw: slc_lane_t,
    _engine: Arc<EngineInner>,
}

unsafe impl Send for LaneInner {}
unsafe impl Sync for LaneInner {}

impl Drop for LaneInner {
    fn drop(&mut self) {
        if !self.raw.is_null() {
            unsafe {
                let rc = slc_lane_destroy(self.raw);
                if rc != SLC_OK && rc != SLC_ERR_FORK_POISONED {
                    core::mem::forget(Arc::clone(&self._engine));
                }
            }
        }
    }
}

/// Builder options for [`TokenLane`] and [`ResourceLane`].
#[derive(Clone, Debug)]
pub struct LaneOptions {
    pub capacity_k: u32,
    pub fast_reserve_k: u32,
    pub max_waiters_total: u32,
    pub max_waiters_slow: u32,
    pub deadline_mode: DeadlineMode,
    pub enable_latency_hist: bool,
    /// `SLUICE_1.9`: exact preallocation count for concurrent cancel groups
    /// (`0` = default, `[1, 1 << 20]` exact preallocation).
    pub max_cancel_groups: u32,
}

impl LaneOptions {
    pub fn new(capacity_k: u32) -> Self {
        Self {
            capacity_k,
            fast_reserve_k: 0,
            max_waiters_total: 0,
            max_waiters_slow: 0,
            deadline_mode: DeadlineMode::Lazy,
            enable_latency_hist: false,
            max_cancel_groups: 0,
        }
    }
}

impl Default for LaneOptions {
    fn default() -> Self {
        Self::new(1)
    }
}

/// Dedicated Token-Mode `ResourceLane(0..K-1)` keeping its parent `Engine` alive.
#[derive(Clone)]
pub struct TokenLane {
    inner: Arc<LaneInner>,
}

impl TokenLane {
    pub fn new(
        engine: &Engine,
        capacity_k: u32,
        fast_reserve_k: u32,
        deadline_mode: DeadlineMode,
        enable_latency_hist: bool,
    ) -> Result<Self> {
        Self::with_options(
            engine,
            LaneOptions {
                capacity_k,
                fast_reserve_k,
                deadline_mode,
                enable_latency_hist,
                ..Default::default()
            },
        )
    }

    pub fn with_options(engine: &Engine, opts: LaneOptions) -> Result<Self> {
        let mut raw_opts = unsafe { core::mem::zeroed::<slc_lane_options_t>() };
        error::check(unsafe {
            slc_lane_options_init(&mut raw_opts, core::mem::size_of_val(&raw_opts))
        })?;
        raw_opts.capacity_k = opts.capacity_k;
        raw_opts.fast_reserve_k = opts.fast_reserve_k;
        raw_opts.max_waiters_total = opts.max_waiters_total;
        raw_opts.max_waiters_slow = opts.max_waiters_slow;
        raw_opts.deadline_mode = opts.deadline_mode as u32;
        raw_opts.flags = SLC_LANE_FLAG_PERMIT_TOKEN;
        if opts.enable_latency_hist {
            raw_opts.flags |= SLC_FLAG_LATENCY_HIST;
        }
        raw_opts.max_cancel_groups = opts.max_cancel_groups;
        let mut raw: slc_lane_t = ptr::null_mut();
        error::check(unsafe { slc_lane_create_ex(engine.raw(), &raw_opts, &mut raw) })?;
        Ok(Self {
            inner: Arc::new(LaneInner {
                raw,
                _engine: Arc::clone(&engine.inner),
            }),
        })
    }

    #[inline]
    pub fn raw(&self) -> slc_lane_t {
        self.inner.raw
    }

    #[inline]
    pub(crate) fn inner(&self) -> &Arc<LaneInner> {
        &self.inner
    }

    pub fn try_acquire_permit(
        &self,
        cls: LaneClass,
        ordinal: u32,
    ) -> Result<Option<Permit<'_>>> {
        let mut p = slc_lane_permit_t {
            token: 0,
            permit_id: 0,
            reserved0: 0,
            permit_ctx: ptr::null_mut(),
        };
        let rc = unsafe {
            slc_lane_try_acquire_permit(
                self.inner.raw,
                ptr::null_mut(),
                ordinal,
                cls as slc_lane_class_t,
                &mut p,
            )
        };
        match rc {
            SLC_OK => Ok(Some(Permit::from_raw(self, p.token, p.permit_id))),
            SLC_ERR_BUSY => Ok(None),
            err => Err(SluiceError::new(err)),
        }
    }

    pub fn set_limit(&self, new_active_limit: u32, new_fast_reserve_k: u32) -> Result<()> {
        error::check(unsafe {
            slc_lane_set_limit(self.inner.raw, new_active_limit, new_fast_reserve_k)
        })
    }

    pub fn stats(&self) -> Result<LaneStats> {
        let mut s = LaneStats {
            struct_size: core::mem::size_of::<LaneStats>() as u32,
            abi_version: SLC_LANE_STATS_ABI_VERSION,
            ..Default::default()
        };
        error::check(unsafe { slc_lane_get_stats(self.inner.raw, &mut s) })?;
        Ok(s)
    }

    pub fn latency(&self) -> Result<(LatencyHist, LatencyHist)> {
        let mut w = LatencyHist {
            struct_size: core::mem::size_of::<LatencyHist>() as u32,
            abi_version: SLC_LATENCY_HIST_ABI_VERSION,
            ..Default::default()
        };
        let mut e = w;
        error::check(unsafe { slc_lane_get_latency(self.inner.raw, &mut w, &mut e) })?;
        Ok((w, e))
    }
}

/// `!Copy` RAII Token-Mode `ResourceLane` permit that auto-releases on drop.
#[must_use = "TokenLane Permit releases immediately if dropped"]
pub struct Permit<'l> {
    lane: &'l TokenLane,
    token: slc_permit_token_t,
    permit_id: u32,
}

unsafe impl Send for Permit<'_> {}

impl<'l> Permit<'l> {
    #[inline]
    pub(crate) fn from_raw(lane: &'l TokenLane, token: slc_permit_token_t, permit_id: u32) -> Self {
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

    #[inline]
    pub fn into_raw(mut self) -> slc_permit_token_t {
        let tok = self.token;
        self.token = 0;
        tok
    }
}

impl Drop for Permit<'_> {
    fn drop(&mut self) {
        if self.token != 0 {
            let tok = self.token;
            self.token = 0;
            unsafe {
                let _ = slc_lane_release_permit(self.lane.raw(), tok);
            }
        }
    }
}

/* --------------------------------------------------------------------------
 * ResourceLane (callback/run mode, without SLC_LANE_FLAG_PERMIT_TOKEN)
 * -------------------------------------------------------------------------- */
/// Callback/run-mode `ResourceLane(0..K-1)` (created without
/// `SLC_LANE_FLAG_PERMIT_TOKEN`) supporting [`LaneRunFuture`] via
/// `slc_lane_run_async_ex`. Keeps its parent `Engine` alive.
#[derive(Clone)]
pub struct ResourceLane {
    inner: Arc<LaneInner>,
}

impl ResourceLane {
    pub fn new(
        engine: &Engine,
        capacity_k: u32,
        fast_reserve_k: u32,
        deadline_mode: DeadlineMode,
        enable_latency_hist: bool,
    ) -> Result<Self> {
        Self::with_options(
            engine,
            LaneOptions {
                capacity_k,
                fast_reserve_k,
                deadline_mode,
                enable_latency_hist,
                ..Default::default()
            },
        )
    }

    pub fn with_options(engine: &Engine, opts: LaneOptions) -> Result<Self> {
        let mut raw_opts = unsafe { core::mem::zeroed::<slc_lane_options_t>() };
        error::check(unsafe {
            slc_lane_options_init(&mut raw_opts, core::mem::size_of_val(&raw_opts))
        })?;
        raw_opts.capacity_k = opts.capacity_k;
        raw_opts.fast_reserve_k = opts.fast_reserve_k;
        raw_opts.max_waiters_total = opts.max_waiters_total;
        raw_opts.max_waiters_slow = opts.max_waiters_slow;
        raw_opts.deadline_mode = opts.deadline_mode as u32;
        raw_opts.flags = 0;
        if opts.enable_latency_hist {
            raw_opts.flags |= SLC_FLAG_LATENCY_HIST;
        }
        raw_opts.max_cancel_groups = opts.max_cancel_groups;
        let mut raw: slc_lane_t = ptr::null_mut();
        error::check(unsafe { slc_lane_create_ex(engine.raw(), &raw_opts, &mut raw) })?;
        Ok(Self {
            inner: Arc::new(LaneInner {
                raw,
                _engine: Arc::clone(&engine.inner),
            }),
        })
    }

    #[inline]
    pub fn raw(&self) -> slc_lane_t {
        self.inner.raw
    }

    /// Returns a `!Unpin` callback-mode future running `leaf` with a lane permit.
    pub fn run_async<F>(
        &self,
        cls: LaneClass,
        ordinal: u32,
        leaf: F,
    ) -> LaneRunFuture<'_, F>
    where
        F: FnOnce(u32) -> Result<()> + Send + 'static,
    {
        LaneRunFuture::new(self, cls, ordinal, SLC_LANE_PRIO_DEFAULT, 0, 0, leaf)
    }

    pub fn set_limit(&self, new_active_limit: u32, new_fast_reserve_k: u32) -> Result<()> {
        error::check(unsafe {
            slc_lane_set_limit(self.inner.raw, new_active_limit, new_fast_reserve_k)
        })
    }

    pub fn stats(&self) -> Result<LaneStats> {
        let mut s = LaneStats {
            struct_size: core::mem::size_of::<LaneStats>() as u32,
            abi_version: SLC_LANE_STATS_ABI_VERSION,
            ..Default::default()
        };
        error::check(unsafe { slc_lane_get_stats(self.inner.raw, &mut s) })?;
        Ok(s)
    }

    pub fn latency(&self) -> Result<(LatencyHist, LatencyHist)> {
        let mut w = LatencyHist {
            struct_size: core::mem::size_of::<LatencyHist>() as u32,
            abi_version: SLC_LATENCY_HIST_ABI_VERSION,
            ..Default::default()
        };
        let mut e = w;
        error::check(unsafe { slc_lane_get_latency(self.inner.raw, &mut w, &mut e) })?;
        Ok((w, e))
    }
}

/* --------------------------------------------------------------------------
 * OrderedCommitter<T> (MANUAL_PULL zero-copy ownership transfer)
 * -------------------------------------------------------------------------- */
/// Generational token identifying an armed `SLUICE_1.9` multi-slot window watch.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Hash)]
pub struct WindowWatchToken(pub slc_window_watch_token_t);

impl WindowWatchToken {
    #[inline]
    pub const fn raw(self) -> slc_window_watch_token_t {
        self.0
    }

    #[inline]
    pub const fn is_valid(self) -> bool {
        self.0 != 0
    }
}

/// Builder options for [`OrderedCommitter`].
#[derive(Clone, Debug, Default)]
pub struct CommitterOptions {
    /// Total expected items (`0` = unbounded stream until [`OrderedCommitter::finish`]).
    pub total_items: u64,
    /// Maximum logical reorder window (must be >= 1).
    pub max_reorder_window: u32,
    /// `SLUICE_1.9`: concurrent multi-slot window watch capacity
    /// (`0` = default 16 inline slots, `[1, 4096]` preallocated at creation).
    pub max_window_watches: u32,
}

impl CommitterOptions {
    pub fn new(total_items: u64, max_reorder_window: u32) -> Self {
        Self {
            total_items,
            max_reorder_window,
            max_window_watches: 0,
        }
    }
}

pub(crate) struct CommitterInner {
    pub(crate) raw: slc_committer_t,
    _engine: Arc<EngineInner>,
    // Raw pointer allocated via Box::into_raw to avoid Box `noalias` UB while
    // C holds `sink_ctx`, freed in Drop strictly after slc_committer_destroy.
    drain_out: *mut c_void,
    drop_drain_out: unsafe fn(*mut c_void),
    // Active SLUICE_1.8 single-slot window-watch binding; Arc<CqInner> ensures CQ outlives
    // slc_committer_destroy() so any terminal cancel event is safely delivered
    // and its heap-pinned slc_cq_node_t is reclaimed in CqConsumer::drain() or CqInner::drop().
    watch_state: Mutex<Option<(Arc<CqInner>, usize)>>,
    // Active SLUICE_1.9 multi-slot window-watch bindings keyed by generational token.
    ex_watches: Mutex<Vec<(slc_window_watch_token_t, Arc<CqInner>, usize)>>,
}

unsafe impl Send for CommitterInner {}
unsafe impl Sync for CommitterInner {}

impl Drop for CommitterInner {
    fn drop(&mut self) {
        let destroyed = if !self.raw.is_null() {
            let rc = unsafe { slc_committer_destroy(self.raw) };
            if rc == SLC_OK || rc == SLC_ERR_FORK_POISONED {
                self.raw = ptr::null_mut();
                true
            } else {
                false
            }
        } else {
            true
        };
        if destroyed {
            if let Ok(mut ws) = self.watch_state.lock() {
                ws.take();
            }
            if let Ok(mut ew) = self.ex_watches.lock() {
                ew.clear();
            }
            if !self.drain_out.is_null() {
                let p = self.drain_out;
                self.drain_out = ptr::null_mut();
                unsafe {
                    (self.drop_drain_out)(p);
                }
            }
        } else {
            // C committer could not be destroyed (e.g. SLC_ERR_WOULD_DEADLOCK when dropped
            // inside a Sluice worker callback). Intentionally leak Arc<CqInner>s,
            // parent Arc<EngineInner>, and drain_out (`sink_ctx`) rather than risking Heap UAF.
            core::mem::forget(Arc::clone(&self._engine));
            if let Ok(mut ws) = self.watch_state.lock() {
                if let Some((cq_inner, _)) = ws.take() {
                    core::mem::forget(cq_inner);
                }
            }
            if let Ok(mut ew) = self.ex_watches.lock() {
                for (_, cq_inner, _) in ew.drain(..) {
                    core::mem::forget(cq_inner);
                }
            }
        }
    }
}

pub struct OrderedCommitter<T> {
    inner: Arc<CommitterInner>,
    _marker: PhantomData<T>,
}

unsafe impl<T: Send> Send for OrderedCommitter<T> {}

impl<T: Send> OrderedCommitter<T> {
    unsafe fn drop_drain_out_typed(ptr: *mut c_void) {
        drop(Box::from_raw(ptr as *mut Vec<(u64, Box<T>)>));
    }

    unsafe extern "C" fn destroy_artifact_trampoline(ptr: *mut c_void) {
        if ptr.is_null() {
            return;
        }
        let res = std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| {
            drop(Box::from_raw(ptr.cast::<T>()));
        }));
        if res.is_err() {
            std::process::abort();
        }
    }

    unsafe extern "C" fn sink_trampoline(
        ordinal: u64,
        artifact: *mut c_void,
        sink_ctx: *mut c_void,
    ) -> slc_err_t {
        let out = &mut *(sink_ctx as *mut Vec<(u64, Box<T>)>);
        let res = std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| {
            let boxed = Box::from_raw(artifact.cast::<T>());
            out.push((ordinal, boxed));
        }));
        if res.is_err() {
            std::process::abort();
        }
        SLC_COMMIT_OWNERSHIP_TAKEN
    }

    pub fn new_manual_pull(
        engine: &Engine,
        total_items: u64,
        max_reorder_window: u32,
    ) -> Result<Self> {
        Self::new_manual_pull_with_options(
            engine,
            CommitterOptions::new(total_items, max_reorder_window),
        )
    }

    pub fn new_manual_pull_with_options(engine: &Engine, opts: CommitterOptions) -> Result<Self> {
        let drain_out = Box::into_raw(Box::new(Vec::<(u64, Box<T>)>::new()));
        let mut raw_opts = unsafe { core::mem::zeroed::<slc_committer_options_t>() };
        if let Err(e) = error::check(unsafe {
            slc_committer_options_init(&mut raw_opts, core::mem::size_of_val(&raw_opts))
        }) {
            unsafe {
                drop(Box::from_raw(drain_out));
            }
            return Err(e);
        }
        raw_opts.total_items = opts.total_items;
        raw_opts.max_reorder_window = opts.max_reorder_window;
        raw_opts.drain_mode = SLC_COMMITTER_DRAIN_MANUAL_PULL;
        raw_opts.sink_fn = Some(Self::sink_trampoline);
        raw_opts.destroy_artifact = Some(Self::destroy_artifact_trampoline);
        raw_opts.sink_ctx = drain_out.cast::<c_void>();
        raw_opts.max_window_watches = opts.max_window_watches;

        let mut raw: slc_committer_t = ptr::null_mut();
        if let Err(e) =
            error::check(unsafe { slc_committer_create_ex(engine.raw(), &raw_opts, &mut raw) })
        {
            unsafe {
                drop(Box::from_raw(drain_out));
            }
            return Err(e);
        }
        Ok(Self {
            inner: Arc::new(CommitterInner {
                raw,
                _engine: Arc::clone(&engine.inner),
                drain_out: drain_out.cast::<c_void>(),
                drop_drain_out: Self::drop_drain_out_typed,
                watch_state: Mutex::new(None),
                ex_watches: Mutex::new(Vec::new()),
            }),
            _marker: PhantomData,
        })
    }

    #[inline]
    pub fn raw(&self) -> slc_committer_t {
        self.inner.raw
    }

    #[inline]
    pub(crate) fn inner(&self) -> &Arc<CommitterInner> {
        &self.inner
    }

    /// Submits `value` at `ordinal`. On `< 0` (`SLC_ERR_BUSY`, etc.), ownership
    /// of `Box<T>` is returned to the caller inside [`SubmitError<T>`].
    pub fn try_submit(
        &self,
        ordinal: u64,
        value: Box<T>,
    ) -> core::result::Result<(), SubmitError<T>> {
        let ptr = Box::into_raw(value).cast::<c_void>();
        let rc = unsafe { slc_committer_try_submit(self.inner.raw, ordinal, ptr) };
        if rc == SLC_OK {
            Ok(())
        } else {
            let value = unsafe { Box::from_raw(ptr.cast::<T>()) };
            Err(SubmitError {
                error: SluiceError::new(rc),
                value,
            })
        }
    }

    /// Batched non-blocking 64-bit submission under a single mutex acquisition
    /// (`slc_committer_complete_batch`, `SLUICE_1.9`).
    ///
    /// Submitted prefix items `[0..submitted]` transfer ownership to the committer
    /// and are removed from `items`. Any unsubmitted suffix items `[submitted..]`
    /// remain in `items` with caller ownership intact for retry or inspection.
    pub fn complete_batch(&self, items: &mut Vec<(u64, Box<T>)>) -> (usize, Result<()>) {
        if items.is_empty() {
            return (0, Ok(()));
        }
        let mut raw_items: Vec<slc_committer_batch_item_t> = Vec::with_capacity(items.len());
        for (ordinal, value) in items.drain(..) {
            raw_items.push(slc_committer_batch_item_t {
                ordinal,
                artifact: Box::into_raw(value).cast::<c_void>(),
            });
        }
        let mut submitted: usize = 0;
        let rc = unsafe {
            slc_committer_complete_batch(
                self.inner.raw,
                raw_items.as_ptr(),
                raw_items.len(),
                &mut submitted,
            )
        };
        // Restore unsubmitted suffix back into `items`.
        for item in &raw_items[submitted..] {
            let boxed = unsafe { Box::from_raw(item.artifact.cast::<T>()) };
            items.push((item.ordinal, boxed));
        }
        (submitted, error::check(rc))
    }

    pub fn finish(&self, final_total_items: u64) -> Result<()> {
        error::check(unsafe { slc_committer_finish(self.inner.raw, final_total_items) })
    }

    /// Pulls up to `max_items` contiguous ready `(ordinal, Box<T>)` items with zero copies.
    pub fn drain_ready(&mut self, max_items: u32) -> Result<Vec<(u64, Box<T>)>> {
        let out_ptr = self.inner.drain_out as *mut Vec<(u64, Box<T>)>;
        unsafe {
            (*out_ptr).clear();
        }
        let mut drained = 0u32;
        let rc = unsafe { slc_committer_drain_ready(self.inner.raw, max_items, &mut drained) };
        let items = unsafe { core::mem::take(&mut *out_ptr) };
        if rc == SLC_OK {
            Ok(items)
        } else {
            Err(SluiceError::new(rc))
        }
    }

    /// Arms a one-shot `SLUICE_1.8` window-entry watch for `target_ordinal` on `cq`.
    ///
    /// Returns `Ok(true)` if armed (`SLC_CQ_EVENT_COMMITTER_WINDOW` will be posted to `cq`),
    /// or `Ok(false)` if `target_ordinal` is already inside the active window (0 CQ events).
    pub fn watch_window(
        &self,
        target_ordinal: u64,
        cq: &CqHandle,
        user_tag: u64,
    ) -> Result<bool> {
        let mut ws = self
            .inner
            .watch_state
            .lock()
            .unwrap_or_else(|e| e.into_inner());
        let node_ptr = Box::into_raw(Box::new(unsafe { core::mem::zeroed::<slc_cq_node_t>() }));
        let init_rc = unsafe { slc_cq_node_init(node_ptr, core::mem::size_of::<slc_cq_node_t>()) };
        if init_rc != SLC_OK {
            unsafe {
                drop(Box::from_raw(node_ptr));
            }
            return Err(SluiceError::new(init_rc));
        }
        let addr = node_ptr as usize;
        cq.inner.register_owned_node(addr);
        let rc = unsafe {
            slc_committer_watch_window(
                self.inner.raw,
                target_ordinal,
                cq.raw(),
                node_ptr,
                node_ptr.cast::<c_void>(),
                user_tag,
            )
        };
        if rc == SLC_PENDING {
            if cq.inner.has_owned_node(addr) {
                *ws = Some((Arc::clone(&cq.inner), addr));
            } else {
                *ws = None;
            }
            return Ok(true);
        }
        if cq.inner.take_owned_node(addr) {
            unsafe {
                drop(Box::from_raw(node_ptr));
            }
        }
        if rc == SLC_OK {
            Ok(false)
        } else {
            Err(SluiceError::new(rc))
        }
    }

    /// Disarms a previously armed `SLUICE_1.8` window-entry watch.
    ///
    /// Returns `Ok(true)` if disarmed before firing (no CQ event will arrive),
    /// or `Ok(false)` if no watch was armed or the event was already posted.
    pub fn disarm_window_watch(&self) -> Result<bool> {
        let mut ws = self
            .inner
            .watch_state
            .lock()
            .unwrap_or_else(|e| e.into_inner());
        let mut disarmed = false;
        let rc = unsafe { slc_committer_disarm_window_watch(self.inner.raw, &mut disarmed) };
        if rc != SLC_OK {
            return Err(SluiceError::new(rc));
        }
        let prev = ws.take();
        if disarmed {
            if let Some((cq_inner, addr)) = prev {
                if cq_inner.take_owned_node(addr) {
                    unsafe {
                        drop(Box::from_raw(addr as *mut slc_cq_node_t));
                    }
                }
            }
        }
        Ok(disarmed)
    }

    /// Arms a `SLUICE_1.9` multi-slot generational-token window watch on `cq`.
    ///
    /// `target_ordinal` may be a specific ordinal or [`SLC_COMMITTER_WATCH_NEXT_ADVANCE`].
    /// Returns `Ok(Some(token))` if armed (`SLC_CQ_EVENT_COMMITTER_WINDOW` will be posted to `cq`),
    /// or `Ok(None)` if `target_ordinal` is already inside the active window (or stream is done
    /// when watching `SLC_COMMITTER_WATCH_NEXT_ADVANCE`).
    pub fn watch_window_ex(
        &self,
        target_ordinal: u64,
        cq: &CqHandle,
        user_tag: u64,
    ) -> Result<Option<WindowWatchToken>> {
        let node_ptr = Box::into_raw(Box::new(unsafe { core::mem::zeroed::<slc_cq_node_t>() }));
        let init_rc = unsafe { slc_cq_node_init(node_ptr, core::mem::size_of::<slc_cq_node_t>()) };
        if init_rc != SLC_OK {
            unsafe {
                drop(Box::from_raw(node_ptr));
            }
            return Err(SluiceError::new(init_rc));
        }
        let addr = node_ptr as usize;
        cq.inner.register_owned_node(addr);
        let mut token: slc_window_watch_token_t = 0;
        let rc = unsafe {
            slc_committer_watch_window_ex(
                self.inner.raw,
                target_ordinal,
                cq.raw(),
                node_ptr,
                node_ptr.cast::<c_void>(),
                user_tag,
                &mut token,
            )
        };
        if rc == SLC_PENDING {
            let mut ew = self
                .inner
                .ex_watches
                .lock()
                .unwrap_or_else(|e| e.into_inner());
            ew.retain(|(_, cq_i, a)| cq_i.has_owned_node(*a));
            if cq.inner.has_owned_node(addr) {
                ew.push((token, Arc::clone(&cq.inner), addr));
            }
            return Ok(Some(WindowWatchToken(token)));
        }
        if cq.inner.take_owned_node(addr) {
            unsafe {
                drop(Box::from_raw(node_ptr));
            }
        }
        if rc == SLC_OK {
            Ok(None)
        } else {
            Err(SluiceError::new(rc))
        }
    }

    /// Cancels a specific `SLUICE_1.9` multi-slot window watch by its generational token.
    ///
    /// Returns `Ok(true)` if disarmed before firing, or `Ok(false)` if already fired/cancelled.
    pub fn cancel_window_watch(&self, token: WindowWatchToken) -> Result<bool> {
        let mut cancelled = false;
        let rc =
            unsafe { slc_committer_cancel_window_watch(self.inner.raw, token.0, &mut cancelled) };
        if rc != SLC_OK {
            return Err(SluiceError::new(rc));
        }
        let removed = {
            let mut ew = self
                .inner
                .ex_watches
                .lock()
                .unwrap_or_else(|e| e.into_inner());
            ew.iter()
                .position(|(t, _, _)| *t == token.0)
                .map(|pos| ew.swap_remove(pos))
        };
        if cancelled {
            if let Some((_, cq_inner, addr)) = removed {
                if cq_inner.take_owned_node(addr) {
                    unsafe {
                        drop(Box::from_raw(addr as *mut slc_cq_node_t));
                    }
                }
            }
        }
        Ok(cancelled)
    }

    pub fn stats(&self) -> Result<CommitterStats> {
        let mut s = CommitterStats {
            struct_size: core::mem::size_of::<CommitterStats>() as u32,
            abi_version: SLC_COMMITTER_STATS_ABI_VERSION,
            ..Default::default()
        };
        error::check(unsafe { slc_committer_get_stats(self.inner.raw, &mut s) })?;
        Ok(s)
    }
}

/* --------------------------------------------------------------------------
 * TaskGroup
 * -------------------------------------------------------------------------- */
pub(crate) struct GroupInner {
    pub(crate) raw: slc_group_t,
    _engine: Arc<EngineInner>,
}

unsafe impl Send for GroupInner {}
unsafe impl Sync for GroupInner {}

impl Drop for GroupInner {
    fn drop(&mut self) {
        if !self.raw.is_null() {
            unsafe {
                let rc = slc_group_destroy(self.raw);
                if rc != SLC_OK && rc != SLC_ERR_FORK_POISONED {
                    core::mem::forget(Arc::clone(&self._engine));
                }
            }
        }
    }
}

#[derive(Clone)]
pub struct TaskGroup {
    inner: Arc<GroupInner>,
}

impl TaskGroup {
    pub fn new(engine: &Engine, cls: LaneClass, soft_deadline_ms: u64) -> Result<Self> {
        let mut raw: slc_group_t = ptr::null_mut();
        error::check(unsafe {
            slc_group_create(
                engine.raw(),
                cls as slc_lane_class_t,
                soft_deadline_ms,
                &mut raw,
            )
        })?;
        Ok(Self {
            inner: Arc::new(GroupInner {
                raw,
                _engine: Arc::clone(&engine.inner),
            }),
        })
    }

    #[inline]
    pub fn raw(&self) -> slc_group_t {
        self.inner.raw
    }

    #[inline]
    pub(crate) fn inner(&self) -> &Arc<GroupInner> {
        &self.inner
    }

    /// Submits a closure task into this group at `ordinal` and `prio`.
    pub fn submit<F>(&self, ordinal: u32, prio: Priority, f: F) -> Result<()>
    where
        F: FnOnce() + Send + 'static,
    {
        let raw_ctx = Box::into_raw(Box::new(Some(f))).cast::<c_void>();
        let rc = unsafe {
            slc_group_submit(
                self.inner.raw,
                ordinal,
                prio as slc_priority_t,
                ptr::null_mut(),
                0,
                Some(Engine::work_trampoline::<F>),
                raw_ctx,
                Some(Engine::destroy_task_trampoline::<F>),
            )
        };
        if rc == SLC_OK {
            Ok(())
        } else {
            unsafe {
                drop(Box::from_raw(raw_ctx.cast::<Option<F>>()));
            }
            Err(SluiceError::new(rc))
        }
    }

    pub fn seal(&self) -> Result<()> {
        error::check(unsafe { slc_group_seal(self.inner.raw) })
    }

    pub fn wait_sync(&self) -> Result<()> {
        error::check(unsafe { slc_group_wait_sync(self.inner.raw, None, ptr::null_mut()) })
    }

    pub fn request_cancel(&self, from_ordinal: u32, reason: SluiceError) -> Result<()> {
        error::check(unsafe { slc_group_request_cancel(self.inner.raw, from_ordinal, reason.code) })
    }

    pub fn stats(&self) -> Result<GroupStats> {
        let mut s = GroupStats {
            struct_size: core::mem::size_of::<GroupStats>() as u32,
            abi_version: SLC_GROUP_STATS_ABI_VERSION,
            ..Default::default()
        };
        error::check(unsafe { slc_group_get_stats(self.inner.raw, &mut s) })?;
        Ok(s)
    }
}

/* --------------------------------------------------------------------------
 * Timer
 * -------------------------------------------------------------------------- */
pub struct Timer {
    raw: slc_timer_t,
    _cq: CqHandle,
    _engine: Arc<EngineInner>,
}

unsafe impl Send for Timer {}

impl Timer {
    pub fn new_cq(engine: &Engine, cq: &CqHandle) -> Result<Self> {
        let mut opts = unsafe { core::mem::zeroed::<slc_timer_options_t>() };
        error::check(unsafe {
            slc_timer_options_init(&mut opts, core::mem::size_of_val(&opts))
        })?;
        opts.cq_or_null = cq.raw();
        let mut raw: slc_timer_t = ptr::null_mut();
        error::check(unsafe { slc_timer_create(engine.raw(), &opts, &mut raw) })?;
        Ok(Self {
            raw,
            _cq: cq.clone(),
            _engine: Arc::clone(&engine.inner),
        })
    }

    pub fn arm_after_ms(&self, delay_ms: u64, user_tag: u64) -> Result<()> {
        error::check(unsafe { slc_timer_arm_after_ms(self.raw, delay_ms, ptr::null_mut(), user_tag) })
    }

    pub fn arm_at_ns(&self, deadline_abs_ns: u64, user_tag: u64) -> Result<()> {
        error::check(unsafe {
            slc_timer_arm_at_ns(self.raw, deadline_abs_ns, ptr::null_mut(), user_tag)
        })
    }

    pub fn cancel(&self) -> Result<bool> {
        let mut was_armed = false;
        error::check(unsafe { slc_timer_cancel(self.raw, &mut was_armed) })?;
        Ok(was_armed)
    }
}

impl Drop for Timer {
    fn drop(&mut self) {
        if !self.raw.is_null() {
            unsafe {
                let rc = slc_timer_destroy(self.raw);
                if rc != SLC_OK && rc != SLC_ERR_FORK_POISONED {
                    core::mem::forget(self._cq.clone());
                    core::mem::forget(Arc::clone(&self._engine));
                }
            }
        }
    }
}

/* --------------------------------------------------------------------------
 * Split CompletionQueue: CqHandle (Clone + Send + Sync) & CqConsumer (Send + !Sync)
 * -------------------------------------------------------------------------- */
struct CqInner {
    raw: NonNull<slc_cq_s>,
    owned_nodes: Mutex<Vec<usize>>,
}

unsafe impl Send for CqInner {}
unsafe impl Sync for CqInner {}

impl CqInner {
    fn register_owned_node(&self, addr: usize) {
        self.owned_nodes
            .lock()
            .unwrap_or_else(|e| e.into_inner())
            .push(addr);
    }

    fn has_owned_node(&self, addr: usize) -> bool {
        self.owned_nodes
            .lock()
            .unwrap_or_else(|e| e.into_inner())
            .contains(&addr)
    }

    fn take_owned_node(&self, addr: usize) -> bool {
        let mut guard = self
            .owned_nodes
            .lock()
            .unwrap_or_else(|e| e.into_inner());
        if let Some(pos) = guard.iter().position(|&x| x == addr) {
            guard.swap_remove(pos);
            true
        } else {
            false
        }
    }
}

impl Drop for CqInner {
    fn drop(&mut self) {
        unsafe {
            let cq = self.raw.as_ptr();
            let _ = slc_cq_close(cq);
            let mut evs = [slc_cq_event_t {
                kind: 0,
                op_ec: 0,
                leaf_rc: 0,
                reserved: 0,
                lease: 0,
                user_ctx: ptr::null_mut(),
                user_tag: 0,
            }; 32];
            const MAX_DESTROY_RETRIES: u32 = 5_128; // 64 spins + 64 yields + ~5s sleep
            let mut spins = 0u32;
            let rc = loop {
                loop {
                    let mut flags = 0u32;
                    let n = slc_cq_drain(cq, evs.as_mut_ptr(), evs.len(), &mut flags);
                    if n == 0 && (flags & (SLC_CQ_FLAG_MORE | SLC_CQ_FLAG_TRANSIENT_EMPTY)) == 0 {
                        break;
                    }
                    if n == 0 && (flags & SLC_CQ_FLAG_TRANSIENT_EMPTY) != 0 {
                        core::hint::spin_loop();
                        break;
                    }
                }
                let rc = slc_cq_destroy(cq);
                match rc {
                    SLC_OK | SLC_ERR_FORK_POISONED => break rc,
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
            // Strictly after slc_cq_destroy() == SLC_OK (or FORK_POISONED), reclaim owned CQ nodes.
            // If destroy could not complete (e.g. WOULD_DEADLOCK inside worker callback), leak
            // owned_nodes intentionally rather than risking Heap UAF.
            if rc == SLC_OK || rc == SLC_ERR_FORK_POISONED {
                if let Ok(mut nodes) = self.owned_nodes.lock() {
                    for addr in nodes.drain(..) {
                        drop(Box::from_raw(addr as *mut slc_cq_node_t));
                    }
                }
            }
        }
    }
}

/// Thread-safe handle for binding operations to a [`CompletionQueue`].
#[derive(Clone)]
pub struct CqHandle {
    inner: Arc<CqInner>,
}

impl CqHandle {
    #[inline]
    pub fn raw(&self) -> slc_cq_t {
        self.inner.raw.as_ptr()
    }

    pub fn close(&self) -> Result<()> {
        error::check(unsafe { slc_cq_close(self.inner.raw.as_ptr()) })
    }

    /// Atomically closes the CQ and performs a non-blocking exact quiesce check
    /// (`slc_cq_close_and_quiesce`, `SLUICE_1.9`).
    pub fn close_and_quiesce(&self) -> Result<()> {
        error::check(unsafe {
            slc_cq_close_and_quiesce(self.inner.raw.as_ptr(), ptr::null_mut())
        })
    }

    /// Atomically closes the CQ and returns `(result, active_bindings_observed)`
    /// (`slc_cq_close_and_quiesce`, `SLUICE_1.9`).
    pub fn close_and_quiesce_with_count(&self) -> (Result<()>, u64) {
        let mut active: u64 = 0;
        let rc = unsafe { slc_cq_close_and_quiesce(self.inner.raw.as_ptr(), &mut active) };
        (error::check(rc), active)
    }

    pub fn stats(&self) -> Result<CqStats> {
        let mut s = CqStats {
            struct_size: core::mem::size_of::<CqStats>() as u32,
            abi_version: SLC_CQ_STATS_ABI_VERSION,
            ..Default::default()
        };
        error::check(unsafe { slc_cq_get_stats(self.inner.raw.as_ptr(), &mut s) })?;
        Ok(s)
    }
}

/// Single-consumer drain half of a [`CompletionQueue`] (`Send + !Sync`).
pub struct CqConsumer {
    inner: Arc<CqInner>,
    _not_sync: PhantomData<*mut ()>,
}

unsafe impl Send for CqConsumer {}

impl CqConsumer {
    pub fn drain(&mut self, out: &mut [CqEvent]) -> (usize, u32) {
        let mut flags = 0u32;
        let n = unsafe {
            slc_cq_drain(
                self.inner.raw.as_ptr(),
                out.as_mut_ptr(),
                out.len(),
                &mut flags,
            )
        };
        for ev in &mut out[..n] {
            if ev.kind == SLC_CQ_EVENT_COMMITTER_WINDOW && !ev.user_ctx.is_null() {
                let addr = ev.user_ctx as usize;
                if self.inner.take_owned_node(addr) {
                    unsafe {
                        drop(Box::from_raw(addr as *mut slc_cq_node_t));
                    }
                    ev.user_ctx = ptr::null_mut();
                }
            }
        }
        (n, flags)
    }

    /// Atomically closes the CQ and performs a non-blocking exact quiesce check
    /// (`slc_cq_close_and_quiesce`, `SLUICE_1.9`).
    pub fn close_and_quiesce(&self) -> Result<()> {
        error::check(unsafe {
            slc_cq_close_and_quiesce(self.inner.raw.as_ptr(), ptr::null_mut())
        })
    }

    /// Atomically closes the CQ and returns `(result, active_bindings_observed)`
    /// (`slc_cq_close_and_quiesce`, `SLUICE_1.9`).
    pub fn close_and_quiesce_with_count(&self) -> (Result<()>, u64) {
        let mut active: u64 = 0;
        let rc = unsafe { slc_cq_close_and_quiesce(self.inner.raw.as_ptr(), &mut active) };
        (error::check(rc), active)
    }

    pub fn stats(&self) -> Result<CqStats> {
        let mut s = CqStats {
            struct_size: core::mem::size_of::<CqStats>() as u32,
            abi_version: SLC_CQ_STATS_ABI_VERSION,
            ..Default::default()
        };
        error::check(unsafe { slc_cq_get_stats(self.inner.raw.as_ptr(), &mut s) })?;
        Ok(s)
    }
}

/// Lock-free MPSC CompletionQueue constructor returning split `(CqHandle, CqConsumer)`.
pub struct CompletionQueue;

impl CompletionQueue {
    pub fn new_split() -> Result<(CqHandle, CqConsumer)> {
        let mut opts = unsafe { core::mem::zeroed::<slc_cq_options_t>() };
        error::check(unsafe { slc_cq_options_init(&mut opts, core::mem::size_of_val(&opts)) })?;
        let mut raw: slc_cq_t = ptr::null_mut();
        error::check(unsafe { slc_cq_create(&opts, &mut raw) })?;
        let nn = NonNull::new(raw).ok_or_else(|| SluiceError::new(SLC_ERR_INTERNAL))?;
        let inner = Arc::new(CqInner {
            raw: nn,
            owned_nodes: Mutex::new(Vec::new()),
        });
        Ok((
            CqHandle {
                inner: Arc::clone(&inner),
            },
            CqConsumer {
                inner,
                _not_sync: PhantomData,
            },
        ))
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn test_watch_window_ex_no_zombie_cq_arc_after_drain() {
        let eng = Engine::new(EngineOptions {
            compute_threads: 1,
            ..Default::default()
        })
        .expect("engine");
        let mut comm = OrderedCommitter::<u64>::new_manual_pull_with_options(
            &eng,
            CommitterOptions {
                total_items: 8,
                max_reorder_window: 2,
                max_window_watches: 16,
            },
        )
        .expect("committer");

        let (cq1_h, mut cq1_c) = CompletionQueue::new_split().expect("cq1");
        let cq1_weak = Arc::downgrade(&cq1_h.inner);
        assert_eq!(Arc::strong_count(&cq1_h.inner), 2);

        let tok = comm
            .watch_window_ex(2, &cq1_h, 42)
            .expect("watch_window_ex")
            .expect("should arm");
        assert!(tok.is_valid());
        assert_eq!(Arc::strong_count(&cq1_h.inner), 3);

        // Advance window [0, 2) -> [1, 3) so ordinal 2 enters window and fires the watch.
        comm.try_submit(0, Box::new(100)).expect("submit 0");
        let drained = comm.drain_ready(1).expect("drain_ready");
        assert_eq!(drained.len(), 1);

        let mut evs = [CqEvent {
            kind: 0,
            op_ec: 0,
            leaf_rc: 0,
            reserved: 0,
            lease: 0,
            user_ctx: ptr::null_mut(),
            user_tag: 0,
        }; 4];
        let (n, _) = cq1_c.drain(&mut evs);
        assert_eq!(n, 1);
        assert_eq!(evs[0].user_tag, 42);

        // Drop cq1 handles while committer stays alive; arming a new watch on cq2
        // must prune the drained cq1 entry from ex_watches so CqInner drops immediately.
        drop(cq1_c);
        drop(cq1_h);

        let (cq2_h, cq2_c) = CompletionQueue::new_split().expect("cq2");
        let tok2 = comm
            .watch_window_ex(4, &cq2_h, 99)
            .expect("watch_window_ex cq2")
            .expect("should arm cq2");
        assert!(
            cq1_weak.upgrade().is_none(),
            "drained cq1 Arc<CqInner> must not be retained as a zombie in ex_watches"
        );

        // Concurrent fast-trigger race: drain thread races with watch_window_ex so
        // take_owned_node() can complete before watch_window_ex acquires ex_watches.
        assert!(comm.cancel_window_watch(tok2).expect("cancel tok2"));
        drop(cq2_c);
        drop(cq2_h);

        let (cq3_h, mut cq3_c) = CompletionQueue::new_split().expect("cq3");
        let cq3_weak = Arc::downgrade(&cq3_h.inner);
        let addr_before = cq3_h.inner.owned_nodes.lock().unwrap().len();
        assert_eq!(addr_before, 0);
        // Simulate fast-trigger: arm watch on ordinal 3, advance, drain, then check retain.
        let _tok3 = comm
            .watch_window_ex(3, &cq3_h, 303)
            .expect("watch 3")
            .expect("armed 3");
        comm.try_submit(1, Box::new(101)).expect("submit 1");
        let _ = comm.drain_ready(1).expect("drain 1");
        let (n3, _) = cq3_c.drain(&mut evs);
        assert_eq!(n3, 1);
        assert_eq!(evs[0].user_tag, 303);
        drop(cq3_c);
        drop(cq3_h);

        // Trigger retain via a fresh CQ watch and verify cq3 is also reclaimed.
        let (cq4_h, cq4_c) = CompletionQueue::new_split().expect("cq4");
        let tok4 = comm
            .watch_window_ex(5, &cq4_h, 505)
            .expect("watch 5")
            .expect("armed 5");
        assert!(cq3_weak.upgrade().is_none());
        assert!(comm.cancel_window_watch(tok4).expect("cancel 5"));
        drop(cq4_c);
        drop(cq4_h);
        drop(comm);
        eng.close(2_000).expect("close engine");
    }
}
