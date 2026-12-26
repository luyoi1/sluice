//! Zero-copy, zero-heap-allocation 1-to-`N` shared-memory broadcast fan-out hub
//! (`ShmBroadcastHub<N>`) over `N` (`1..=64`) independent SPSC [`ShmRing`]
//! subscribers, aligned with C++ `sluice::ipc::ShmBroadcastHub<MaxSubscribers>`.
//!
//! Publishes a 24-byte [`ShmBufDesc`] referencing a [`ShmSlabPool`] slot with
//! strict refcount conservation:
//! - [`BroadcastPolicy::SkipBusy`]: reserves on each live subscriber ring first,
//!   retains **only** after [`ShmRing::try_reserve`] succeeds, then copies and
//!   commits. Slow/busy subscribers are skipped without blocking peers or
//!   leaking slab references.
//! - [`BroadcastPolicy::AllOrNothing`]: stages reservations across all live
//!   subscribers on the stack first (0 heap allocation); if any fails, all
//!   uncommitted reservations are dropped with 0 side effects. Then retains for
//!   all staged subscribers (rolling back all prior retains on failure) before
//!   committing every staged frame.
//!
//! Ownership contract: the publisher holds the initial `refcount == 1` from
//! [`ShmSlabPool::try_alloc`] / [`ShmSlabPool::try_alloc_owned`];
//! [`ShmBroadcastHub::broadcast`] adds `+1` per delivered subscriber. After
//! `broadcast` returns, the publisher releases its initial reference and each
//! subscriber independently calls [`ShmSlabPool::release`].

use core::sync::atomic::{AtomicU64, Ordering};

use crate::shm_ring::{IpcError, PeerRole, Reservation, Result, ShmRing};
use crate::shm_slab::{ShmBufDesc, ShmSlabPool, SHM_BUF_DESC_BYTES};

/// Fan-out delivery policy when one or more subscriber rings are full.
#[repr(u8)]
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub enum BroadcastPolicy {
    /// Deliver to every live subscriber with ring space; skip busy subscribers
    /// without blocking peers or leaking slab references.
    #[default]
    SkipBusy = 0,
    /// Stage reservations across all live subscribers first; if any subscriber
    /// cannot accept the descriptor, abort with zero bytes published and zero
    /// refcount changes.
    AllOrNothing = 1,
}

/// Outcome summary returned by [`ShmBroadcastHub::broadcast`].
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub struct BroadcastResult {
    /// Number of live subscribers that received the descriptor.
    pub delivered_count: u32,
    /// Number of live subscribers skipped due to [`IpcError::Busy`]
    /// ([`BroadcastPolicy::SkipBusy`]).
    pub dropped_busy_count: u32,
    /// Number of live subscribers observed closing/dead
    /// ([`IpcError::EngineClosing`]).
    pub closed_count: u32,
    /// Bitmask of subscriber indices that received the descriptor.
    pub delivered_mask: u64,
    /// Bitmask of subscriber indices skipped due to [`IpcError::Busy`].
    pub dropped_busy_mask: u64,
}

/// Zero-copy, zero-heap-allocation 1-to-`N` shared-memory broadcast hub over
/// `N` (`1..=64`) independent SPSC [`ShmRing`] subscribers with atomic
/// liveness bitmasks and strict [`ShmSlabPool`] refcount conservation.
pub struct ShmBroadcastHub<const N: usize> {
    subscribers: [Option<ShmRing>; N],
    active_mask: AtomicU64,
    dead_mask: AtomicU64,
}

impl<const N: usize> ShmBroadcastHub<N> {
    const ASSERT_VALID_N: () = assert!(
        N >= 1 && N <= 64,
        "ShmBroadcastHub subscriber count N must be in 1..=64"
    );

    /// Creates an empty broadcast hub with `N` unattached subscriber slots.
    pub fn new() -> Self {
        let () = Self::ASSERT_VALID_N;
        Self {
            subscribers: core::array::from_fn(|_| None),
            active_mask: AtomicU64::new(0),
            dead_mask: AtomicU64::new(0),
        }
    }

    /// Returns the compile-time subscriber capacity `N`.
    #[inline]
    pub const fn subscriber_count() -> usize {
        N
    }

    /// Attaches an initialized or attached [`ShmRing`] at subscriber index `idx`.
    pub fn attach_subscriber(&mut self, idx: usize, ring: ShmRing) -> Result<()> {
        if idx >= N {
            return Err(IpcError::InvalidArg);
        }
        self.subscribers[idx] = Some(ring);
        let bit = 1u64 << idx;
        self.dead_mask.fetch_and(!bit, Ordering::AcqRel);
        self.active_mask.fetch_or(bit, Ordering::Release);
        Ok(())
    }

    /// Detaches and drops the subscriber [`ShmRing`] at index `idx`.
    pub fn detach_subscriber(&mut self, idx: usize) -> Result<()> {
        if idx >= N {
            return Err(IpcError::InvalidArg);
        }
        let bit = 1u64 << idx;
        self.active_mask.fetch_and(!bit, Ordering::AcqRel);
        self.dead_mask.fetch_and(!bit, Ordering::Release);
        self.subscribers[idx] = None;
        Ok(())
    }

    /// Returns a reference to the attached [`ShmRing`] at subscriber index `idx`, if any.
    #[inline]
    pub fn subscriber(&self, idx: usize) -> Option<&ShmRing> {
        self.subscribers.get(idx).and_then(Option::as_ref)
    }

    /// Returns the bitmask of attached subscribers.
    #[inline]
    pub fn active_mask(&self) -> u64 {
        self.active_mask.load(Ordering::Acquire)
    }

    /// Returns the bitmask of subscribers marked dead/isolated.
    #[inline]
    pub fn dead_mask(&self) -> u64 {
        self.dead_mask.load(Ordering::Acquire)
    }

    /// Isolates a crashed subscriber's ring without disrupting the remaining
    /// `N - 1` subscribers.
    pub fn mark_subscriber_dead(&self, idx: usize, dead_role: PeerRole) -> Result<()> {
        let Some(ring) = self.subscriber(idx) else {
            return Err(IpcError::InvalidArg);
        };
        let bit = 1u64 << idx;
        self.dead_mask.fetch_or(bit, Ordering::AcqRel);
        ring.mark_peer_dead(dead_role);
        Ok(())
    }

    /// Recovers a quiesced dead subscriber ring via [`ShmRing::reset_epoch`]
    /// and re-enables it in the live subscriber set.
    pub fn recover_subscriber(&self, idx: usize) -> Result<()> {
        let Some(ring) = self.subscriber(idx) else {
            return Err(IpcError::InvalidArg);
        };
        ring.reset_epoch();
        let bit = 1u64 << idx;
        self.dead_mask.fetch_and(!bit, Ordering::Release);
        Ok(())
    }

    /// Broadcasts a 24-byte [`ShmBufDesc`] referencing a live [`ShmSlabPool`]
    /// slot to all live subscribers with strict refcount conservation.
    pub fn broadcast(
        &self,
        pool: &ShmSlabPool,
        desc: ShmBufDesc,
        user_flags: u32,
        policy: BroadcastPolicy,
    ) -> Result<BroadcastResult> {
        if desc.pool_id != pool.pool_id() || desc.generation == 0 {
            return Err(IpcError::InvalidArg);
        }

        let live =
            self.active_mask.load(Ordering::Acquire) & !self.dead_mask.load(Ordering::Acquire);
        if live == 0 {
            return Err(IpcError::EngineClosing);
        }

        let desc_bytes = desc.to_ne_bytes();

        if policy == BroadcastPolicy::SkipBusy {
            let mut out = BroadcastResult::default();
            for (idx, slot) in self.subscribers.iter().enumerate() {
                let bit = 1u64 << idx;
                if (live & bit) == 0 {
                    continue;
                }
                let Some(ring) = slot.as_ref() else {
                    continue;
                };
                let mut res = match ring.try_reserve(SHM_BUF_DESC_BYTES as u32, user_flags) {
                    Ok(res) => res,
                    Err(IpcError::Busy) => {
                        out.dropped_busy_count += 1;
                        out.dropped_busy_mask |= bit;
                        continue;
                    }
                    Err(IpcError::EngineClosing) => {
                        out.closed_count += 1;
                        continue;
                    }
                    Err(err) => return Err(err),
                };
                // Retain only after reservation succeeds; if retain fails,
                // dropping `res` aborts the reservation with 0 bytes published.
                pool.retain(desc)?;
                res.payload_mut().copy_from_slice(&desc_bytes);
                res.commit();
                out.delivered_count += 1;
                out.delivered_mask |= bit;
            }
            return Ok(out);
        }

        // BroadcastPolicy::AllOrNothing:
        // Phase 1: stack-stage reservations across all live subscribers (0 heap alloc).
        let mut staged: [Option<(usize, Reservation<'_>)>; N] = core::array::from_fn(|_| None);
        let mut staged_count = 0usize;

        for (idx, slot) in self.subscribers.iter().enumerate() {
            let bit = 1u64 << idx;
            if (live & bit) == 0 {
                continue;
            }
            let Some(ring) = slot.as_ref() else {
                continue;
            };
            // On any error, returning early drops all previously staged
            // reservations uncommitted with 0 bytes published and 0 refcount changes.
            let res = ring.try_reserve(SHM_BUF_DESC_BYTES as u32, user_flags)?;
            staged[staged_count] = Some((idx, res));
            staged_count += 1;
        }

        // Phase 2: retain for every staged subscriber; roll back all prior retains on failure.
        for j in 0..staged_count {
            if let Err(err) = pool.retain(desc) {
                for _ in 0..j {
                    let _ = pool.release(desc);
                }
                return Err(err);
            }
        }

        // Phase 3: copy descriptor and commit every staged reservation.
        let mut out = BroadcastResult::default();
        for slot in staged.iter_mut().take(staged_count) {
            if let Some((idx, mut res)) = slot.take() {
                res.payload_mut().copy_from_slice(&desc_bytes);
                res.commit();
                out.delivered_count += 1;
                out.delivered_mask |= 1u64 << idx;
            }
        }
        Ok(out)
    }
}

impl<const N: usize> Default for ShmBroadcastHub<N> {
    fn default() -> Self {
        Self::new()
    }
}
