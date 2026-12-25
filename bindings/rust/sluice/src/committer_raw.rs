//! Zero-heap `OrderedCommitterRaw` (`MANUAL_PULL` with `usize` artifact tokens)
//! and reusable [`BatchScratch`] eliminating per-item `Box<T>` allocations.

use core::ffi::c_void;
use core::ptr;
use std::sync::Arc;

use sluice_sys::*;

use crate::error::{self, Result};
use crate::{CommitterOptions, CommitterStats, Engine, EngineInner};

/// Reusable scratch buffer eliminating per-call heap allocations for
/// [`OrderedCommitterRaw::complete_batch`].
#[derive(Default)]
pub struct BatchScratch {
    raw_items: Vec<slc_committer_batch_item_t>,
}

impl BatchScratch {
    #[inline]
    pub fn new() -> Self {
        Self::default()
    }

    #[inline]
    pub fn with_capacity(cap: usize) -> Self {
        Self {
            raw_items: Vec::with_capacity(cap),
        }
    }
}

/// Zero-allocation `MANUAL_PULL` ordered committer carrying pointer-sized `usize`
/// artifact tokens (`destroy_artifact = None`, zero `Box<T>` allocations).
pub struct OrderedCommitterRaw {
    raw: slc_committer_t,
    _engine: Arc<EngineInner>,
    // Heap-pinned Vec<(u64, usize)> reused across `drain_ready_into()` calls.
    drain_out: *mut Vec<(u64, usize)>,
}

unsafe impl Send for OrderedCommitterRaw {}

impl OrderedCommitterRaw {
    unsafe extern "C" fn sink_trampoline(
        ordinal: u64,
        artifact: *mut c_void,
        sink_ctx: *mut c_void,
    ) -> slc_err_t {
        let out = &mut *(sink_ctx as *mut Vec<(u64, usize)>);
        let res = std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| {
            out.push((ordinal, artifact as usize));
        }));
        if res.is_err() {
            std::process::abort();
        }
        SLC_COMMIT_OWNERSHIP_TAKEN
    }

    pub fn new_manual_pull(engine: &Engine, opts: CommitterOptions) -> Result<Self> {
        let drain_out = Box::into_raw(Box::new(Vec::<(u64, usize)>::with_capacity(
            opts.max_reorder_window.max(16) as usize,
        )));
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
        raw_opts.destroy_artifact = None;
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
            raw,
            _engine: Arc::clone(engine.inner()),
            drain_out,
        })
    }

    #[inline]
    pub fn raw(&self) -> slc_committer_t {
        self.raw
    }

    /// Submits a pointer-sized `token` at `ordinal` with zero heap allocations.
    #[inline]
    pub fn try_submit(&self, ordinal: u64, token: usize) -> Result<()> {
        error::check(unsafe { slc_committer_try_submit(self.raw, ordinal, token as *mut c_void) })
    }

    /// Zero-allocation batched 64-bit submission reusing `scratch`.
    pub fn complete_batch(
        &self,
        items: &[(u64, usize)],
        scratch: &mut BatchScratch,
    ) -> (usize, Result<()>) {
        if items.is_empty() {
            return (0, Ok(()));
        }
        scratch.raw_items.clear();
        scratch.raw_items.extend(items.iter().map(|&(ordinal, tok)| {
            slc_committer_batch_item_t {
                ordinal,
                artifact: tok as *mut c_void,
            }
        }));
        let mut submitted = 0usize;
        let rc = unsafe {
            slc_committer_complete_batch(
                self.raw,
                scratch.raw_items.as_ptr(),
                scratch.raw_items.len(),
                &mut submitted,
            )
        };
        (submitted, error::check(rc))
    }

    #[inline]
    pub fn finish(&self, final_total_items: u64) -> Result<()> {
        error::check(unsafe { slc_committer_finish(self.raw, final_total_items) })
    }

    /// Pulls up to `max_items` contiguous ready `(ordinal, token)` pairs into `out`
    /// with zero per-call heap allocations once `out` has capacity.
    pub fn drain_ready_into(
        &mut self,
        max_items: u32,
        out: &mut Vec<(u64, usize)>,
    ) -> Result<usize> {
        let buf = unsafe { &mut *self.drain_out };
        buf.clear();
        let mut drained = 0u32;
        let rc = unsafe { slc_committer_drain_ready(self.raw, max_items, &mut drained) };
        let n = buf.len();
        out.append(buf);
        error::check(rc)?;
        Ok(n)
    }

    pub fn stats(&self) -> Result<CommitterStats> {
        let mut s = CommitterStats {
            struct_size: core::mem::size_of::<CommitterStats>() as u32,
            abi_version: SLC_COMMITTER_STATS_ABI_VERSION,
            ..Default::default()
        };
        error::check(unsafe { slc_committer_get_stats(self.raw, &mut s) })?;
        Ok(s)
    }
}

impl Drop for OrderedCommitterRaw {
    fn drop(&mut self) {
        if !self.raw.is_null() {
            unsafe {
                // Inside `CompletionQueue::wake_fn` (`IN_WAKE_FN`), no Sluice C API
                // re-entry (other than `slc_thread_context_flags`) is permitted;
                // intentionally leak handle + `drain_out` + `_engine` to avoid deadlock/UAF.
                if (slc_thread_context_flags() & SLC_THREAD_CTX_IN_WAKE_FN) != 0 {
                    core::mem::forget(Arc::clone(&self._engine));
                    return;
                }
                let rc = slc_committer_destroy(self.raw);
                if rc == SLC_OK || rc == SLC_ERR_FORK_POISONED {
                    self.raw = ptr::null_mut();
                    if !self.drain_out.is_null() {
                        let p = self.drain_out;
                        self.drain_out = ptr::null_mut();
                        drop(Box::from_raw(p));
                    }
                } else {
                    // e.g. SLC_ERR_WOULD_DEADLOCK: leak parent engine & sink_ctx safely.
                    core::mem::forget(Arc::clone(&self._engine));
                }
            }
        }
    }
}
