//! Fault-isolated multi-worker sharded IPC channel (`ShmShardedChannel<N>`)
//! over `N` independent SPSC [`ShmRing`] shards (Contract B).
//!
//! Anti-Goal compliance: strictly avoids cross-process lock-free MPSC single
//! rings. Each shard `0..N` is an independent SPSC [`ShmRing`]; if worker `k`
//! crashes (`SIGKILL`), [`ShmShardedChannel::mark_shard_dead`] isolates only
//! shard `k` while the remaining `N - 1` shards continue uninterrupted.

#![cfg(unix)]

use core::sync::atomic::{AtomicU64, AtomicUsize, Ordering};

use crate::shm_ring::{FrameView, IpcError, PeerRole, Reservation, Result, ShmRing};

/// Fault-isolated multi-worker sharded IPC channel over `N` (`1..=64`)
/// independent SPSC [`ShmRing`] shards with atomic liveness bitmasks.
pub struct ShmShardedChannel<const N: usize> {
    shards: [Option<ShmRing>; N],
    active_mask: AtomicU64,
    dead_mask: AtomicU64,
    tx_cursor: AtomicUsize,
    rx_cursor: AtomicUsize,
}

impl<const N: usize> ShmShardedChannel<N> {
    const ASSERT_VALID_N: () = assert!(
        N >= 1 && N <= 64,
        "ShmShardedChannel shard count N must be in 1..=64"
    );

    /// Creates an empty sharded channel with `N` unattached shard slots.
    pub fn new() -> Self {
        let () = Self::ASSERT_VALID_N;
        Self {
            shards: core::array::from_fn(|_| None),
            active_mask: AtomicU64::new(0),
            dead_mask: AtomicU64::new(0),
            tx_cursor: AtomicUsize::new(0),
            rx_cursor: AtomicUsize::new(0),
        }
    }

    /// Returns the compile-time shard capacity `N`.
    #[inline]
    pub const fn shard_count() -> usize {
        N
    }

    /// Attaches an initialized or attached [`ShmRing`] at shard index `idx`.
    pub fn attach_shard(&mut self, idx: usize, ring: ShmRing) -> Result<()> {
        if idx >= N {
            return Err(IpcError::InvalidArg);
        }
        self.shards[idx] = Some(ring);
        let bit = 1u64 << idx;
        self.dead_mask.fetch_and(!bit, Ordering::AcqRel);
        self.active_mask.fetch_or(bit, Ordering::Release);
        Ok(())
    }

    /// Returns a reference to the attached [`ShmRing`] at shard index `idx`, if any.
    #[inline]
    pub fn shard(&self, idx: usize) -> Option<&ShmRing> {
        self.shards.get(idx).and_then(Option::as_ref)
    }

    /// Returns the bitmask of attached shards.
    #[inline]
    pub fn active_mask(&self) -> u64 {
        self.active_mask.load(Ordering::Acquire)
    }

    /// Returns the bitmask of shards marked dead/isolated.
    #[inline]
    pub fn dead_mask(&self) -> u64 {
        self.dead_mask.load(Ordering::Acquire)
    }

    /// Isolates a crashed worker's shard without disrupting the remaining `N - 1` shards.
    pub fn mark_shard_dead(&self, idx: usize, dead_role: PeerRole) -> Result<()> {
        let Some(ring) = self.shard(idx) else {
            return Err(IpcError::InvalidArg);
        };
        let bit = 1u64 << idx;
        self.dead_mask.fetch_or(bit, Ordering::AcqRel);
        ring.mark_peer_dead(dead_role);
        Ok(())
    }

    /// Recovers a quiesced dead shard via [`ShmRing::reset_epoch`] and re-enables
    /// it in the live shard set.
    pub fn recover_shard(&self, idx: usize) -> Result<()> {
        let Some(ring) = self.shard(idx) else {
            return Err(IpcError::InvalidArg);
        };
        ring.reset_epoch();
        let bit = 1u64 << idx;
        self.dead_mask.fetch_and(!bit, Ordering::Release);
        Ok(())
    }

    /// Fan-out producer: round-robin reserves a frame on the first live non-full shard,
    /// returning `(shard_idx, Reservation)`.
    pub fn try_reserve_round_robin(
        &self,
        len: u32,
        user_flags: u32,
    ) -> Result<(usize, Reservation<'_>)> {
        let live =
            self.active_mask.load(Ordering::Acquire) & !self.dead_mask.load(Ordering::Acquire);
        if live == 0 {
            return Err(IpcError::EngineClosing);
        }
        let start = self.tx_cursor.load(Ordering::Relaxed) % N;
        let mut saw_open = false;
        for step in 0..N {
            let idx = (start + step) % N;
            if (live & (1u64 << idx)) == 0 {
                continue;
            }
            let Some(ring) = self.shards[idx].as_ref() else {
                continue;
            };
            match ring.try_reserve(len, user_flags) {
                Ok(res) => {
                    self.tx_cursor.store((idx + 1) % N, Ordering::Relaxed);
                    return Ok((idx, res));
                }
                Err(IpcError::Busy) => {
                    saw_open = true;
                }
                Err(IpcError::EngineClosing) => continue,
                Err(e) => return Err(e),
            }
        }
        if saw_open {
            Err(IpcError::Busy)
        } else {
            Err(IpcError::EngineClosing)
        }
    }

    /// Fan-in consumer: fair round-robin peeks across all live shards, returning
    /// `(shard_idx, FrameView)`.
    pub fn try_peek_round_robin(&self) -> Result<(usize, FrameView<'_>)> {
        let live =
            self.active_mask.load(Ordering::Acquire) & !self.dead_mask.load(Ordering::Acquire);
        if live == 0 {
            return Err(IpcError::EngineClosing);
        }
        let start = self.rx_cursor.load(Ordering::Relaxed) % N;
        let mut saw_open = false;
        for step in 0..N {
            let idx = (start + step) % N;
            if (live & (1u64 << idx)) == 0 {
                continue;
            }
            let Some(ring) = self.shards[idx].as_ref() else {
                continue;
            };
            match ring.try_peek() {
                Ok(fv) => {
                    self.rx_cursor.store((idx + 1) % N, Ordering::Relaxed);
                    return Ok((idx, fv));
                }
                Err(IpcError::Busy) => {
                    saw_open = true;
                }
                Err(IpcError::EngineClosing) => continue,
                Err(e) => return Err(e),
            }
        }
        if saw_open {
            Err(IpcError::Busy)
        } else {
            Err(IpcError::EngineClosing)
        }
    }
}

impl<const N: usize> Default for ShmShardedChannel<N> {
    fn default() -> Self {
        Self::new()
    }
}
