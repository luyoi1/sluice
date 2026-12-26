//! Lock-free cross-process shared-memory slab pool (`ShmSlabPool`) and 24-byte
//! zero-copy buffer descriptor (`ShmBufDesc`, Contract B).
//!
//! Byte-for-byte compatible with C++ `modules/ipc/include/sluice/ipc/shm_slab.hpp`
//! and `libsluice_ipc` `SLC_IPC_ABI_VERSION_1_2` (`slc_ipc_slab_*`).

use core::mem::{align_of, offset_of, size_of};
#[cfg(unix)]
use core::ptr;
#[cfg(unix)]
use core::slice;
#[cfg(unix)]
use core::sync::atomic::Ordering;
use core::sync::atomic::{AtomicU32, AtomicU64};
#[cfg(unix)]
use std::sync::Arc;

#[cfg(unix)]
use crate::shm_ring::{IpcError, PeerRole, Result, ShmRegion};

/// Magic value `"SLCSLAB1"` stored in [`ShmSlabHeader::magic`].
pub const SHM_SLAB_MAGIC: u64 = 0x534C_4353_4C41_4231;
/// Wire-protocol version (`v1`).
pub const SHM_SLAB_VERSION: u32 = 1;
/// Exact byte size of [`ShmSlabHeader`] (4 x 64-byte cache lines).
pub const SHM_SLAB_HEADER_BYTES: u32 = 256;
/// Minimum slot payload size in bytes (must be a multiple of 64).
pub const SHM_SLAB_MIN_SLOT_BYTES: u32 = 64;
/// Maximum number of slots in a single [`ShmSlabPool`].
pub const SHM_SLAB_MAX_SLOTS: u32 = 65_536;

/// `ShmBufDesc::flags` bit 0: payload is read-only to consumer.
pub const BUF_DESC_FLAG_READ_ONLY: u32 = 1 << 0;
/// `ShmBufDesc::flags` bit 1: payload is a DLPack tensor buffer.
pub const BUF_DESC_FLAG_DLPACK_TENSOR: u32 = 1 << 1;
/// `ShmBufDesc::flags` bit 2: payload is an Apache Arrow IPC buffer.
pub const BUF_DESC_FLAG_ARROW_IPC: u32 = 1 << 2;
/// Bitmask of all known v1 [`ShmBufDesc::flags`] bits.
pub const BUF_DESC_KNOWN_FLAGS: u32 =
    BUF_DESC_FLAG_READ_ONLY | BUF_DESC_FLAG_DLPACK_TENSOR | BUF_DESC_FLAG_ARROW_IPC;

/// Exact byte size of [`ShmBufDesc`].
pub const SHM_BUF_DESC_BYTES: usize = 24;

/// 24-byte cross-language zero-copy buffer descriptor (Contract B).
///
/// Passed inline through `ShmRing` while 1–64 MiB AI Tensor / KV-Cache / Arrow
/// payloads remain zero-copy inside `ShmSlabPool`.
#[repr(C)]
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub struct ShmBufDesc {
    pub pool_id: u32,
    pub slot_idx: u32,
    pub generation: u32,
    pub flags: u32,
    pub offset: u32,
    pub length: u32,
}

impl ShmBufDesc {
    /// Serializes this descriptor into a 24-byte native-endian byte array.
    #[inline]
    pub fn to_ne_bytes(&self) -> [u8; SHM_BUF_DESC_BYTES] {
        let mut out = [0u8; SHM_BUF_DESC_BYTES];
        out[0..4].copy_from_slice(&self.pool_id.to_ne_bytes());
        out[4..8].copy_from_slice(&self.slot_idx.to_ne_bytes());
        out[8..12].copy_from_slice(&self.generation.to_ne_bytes());
        out[12..16].copy_from_slice(&self.flags.to_ne_bytes());
        out[16..20].copy_from_slice(&self.offset.to_ne_bytes());
        out[20..24].copy_from_slice(&self.length.to_ne_bytes());
        out
    }

    /// Deserializes a 24-byte native-endian byte array into a [`ShmBufDesc`].
    #[inline]
    pub fn from_ne_bytes(buf: &[u8; SHM_BUF_DESC_BYTES]) -> Self {
        Self {
            pool_id: u32::from_ne_bytes(buf[0..4].try_into().unwrap()),
            slot_idx: u32::from_ne_bytes(buf[4..8].try_into().unwrap()),
            generation: u32::from_ne_bytes(buf[8..12].try_into().unwrap()),
            flags: u32::from_ne_bytes(buf[12..16].try_into().unwrap()),
            offset: u32::from_ne_bytes(buf[16..20].try_into().unwrap()),
            length: u32::from_ne_bytes(buf[20..24].try_into().unwrap()),
        }
    }

    /// Returns `true` if `flags` contains no unknown high bits and `offset` is 64B-aligned.
    #[inline]
    pub const fn has_valid_flags_and_alignment(&self) -> bool {
        (self.flags & !BUF_DESC_KNOWN_FLAGS) == 0 && (self.offset & 63) == 0
    }
}

/// 256-byte 64B-aligned shared-memory slab pool header (`"SLCSLAB1"`).
#[repr(C, align(64))]
pub struct ShmSlabHeader {
    // Line 0 [0..64): immutable geometry
    pub magic: u64,
    pub version: u32,
    pub header_bytes: u32,
    pub pool_id: u32,
    pub slot_bytes: u32,
    pub slot_count: u32,
    pub flags: u32,
    pub data_offset: u64,
    pub total_bytes: u64,
    pub pad0: [u8; 16],

    // Line 1 [64..128): pool-wide cold/diagnostic counters
    pub epoch: AtomicU64,
    pub alloc_count: AtomicU64,
    pub release_count: AtomicU64,
    pub reclaim_count: AtomicU64,
    pub active_slots: AtomicU32,
    pub alloc_hint: AtomicU32,
    pub pad1: [u8; 24],

    // Lines 2-3 [128..256): reserved zero-filled extension space
    pub reserved: [u8; 128],
}

/// Lifecycle state stored in bits `[7..0]` of each 64-bit atomic slot state word.
#[repr(u8)]
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum SlabSlotState {
    FreeSlot = 0,
    Allocated = 1,
    InFlight = 2,
}

impl SlabSlotState {
    #[inline]
    pub const fn from_u8(v: u8) -> Self {
        match v {
            1 => Self::Allocated,
            2 => Self::InFlight,
            _ => Self::FreeSlot,
        }
    }
}

/// Configuration for initializing a fresh `ShmSlabPool`.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct ShmSlabConfig {
    pub pool_id: u32,
    /// Single slot size in bytes (must be `>= 64` and a multiple of 64).
    pub slot_bytes: u32,
    /// Number of slots in `[1, SHM_SLAB_MAX_SLOTS]`.
    pub slot_count: u32,
    pub flags: u32,
}

impl Default for ShmSlabConfig {
    fn default() -> Self {
        Self {
            pool_id: 1,
            slot_bytes: 65_536,
            slot_count: 64,
            flags: 0,
        }
    }
}

/// Point-in-time snapshot of `ShmSlabPool` counters.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub struct ShmSlabStats {
    pub pool_id: u32,
    pub slot_bytes: u32,
    pub slot_count: u32,
    pub active_slots: u32,
    pub epoch: u64,
    pub alloc_count: u64,
    pub release_count: u64,
    pub reclaim_count: u64,
}

/// Packs a 64-bit atomic slot state word:
/// `[generation:32 (63..32) | owner_role:8 (31..24) | refcount:16 (23..8) | state:8 (7..0)]`.
#[inline]
pub const fn pack_slab_slot_word(
    generation: u32,
    owner_role: u8,
    refcount: u16,
    state: SlabSlotState,
) -> u64 {
    ((generation as u64) << 32)
        | ((owner_role as u64) << 24)
        | ((refcount as u64) << 8)
        | (state as u64)
}

#[inline]
pub const fn slab_word_gen(w: u64) -> u32 {
    (w >> 32) as u32
}

#[inline]
pub const fn slab_word_owner(w: u64) -> u8 {
    ((w >> 24) & 0xFF) as u8
}

#[inline]
pub const fn slab_word_refcount(w: u64) -> u16 {
    ((w >> 8) & 0xFFFF) as u16
}

#[inline]
pub const fn slab_word_state(w: u64) -> SlabSlotState {
    SlabSlotState::from_u8((w & 0xFF) as u8)
}

/// Increments a 32-bit slot generation counter, skipping `0` so wrap-around
/// never collides with the invalid `generation == 0` sentinel.
#[inline]
pub const fn next_nonzero_gen(generation: u32) -> u32 {
    let next = generation.wrapping_add(1);
    if next == 0 {
        1
    } else {
        next
    }
}

/// Computes total shared-memory bytes required for `(slot_bytes, slot_count)`,
/// or `None` if parameters are invalid or overflow `u64`.
#[inline]
pub const fn slab_required_bytes(slot_bytes: u32, slot_count: u32) -> Option<u64> {
    if slot_bytes < SHM_SLAB_MIN_SLOT_BYTES
        || (slot_bytes & 63) != 0
        || slot_count == 0
        || slot_count > SHM_SLAB_MAX_SLOTS
    {
        return None;
    }
    let table_bytes = (slot_count as u64) * 8u64;
    let data_off = ((SHM_SLAB_HEADER_BYTES as u64) + table_bytes + 63u64) & !63u64;
    let arena_bytes = (slot_bytes as u64) * (slot_count as u64);
    data_off.checked_add(arena_bytes)
}

// Compile-time binary compatibility assertions (C++17 / C99 / Rust Contract B parity).
const _: () = {
    assert!(size_of::<ShmBufDesc>() == SHM_BUF_DESC_BYTES);
    assert!(align_of::<ShmBufDesc>() == 4);
    assert!(offset_of!(ShmBufDesc, pool_id) == 0);
    assert!(offset_of!(ShmBufDesc, slot_idx) == 4);
    assert!(offset_of!(ShmBufDesc, generation) == 8);
    assert!(offset_of!(ShmBufDesc, flags) == 12);
    assert!(offset_of!(ShmBufDesc, offset) == 16);
    assert!(offset_of!(ShmBufDesc, length) == 20);

    assert!(size_of::<ShmSlabHeader>() == SHM_SLAB_HEADER_BYTES as usize);
    assert!(align_of::<ShmSlabHeader>() == 64);
    assert!(offset_of!(ShmSlabHeader, magic) == 0);
    assert!(offset_of!(ShmSlabHeader, version) == 8);
    assert!(offset_of!(ShmSlabHeader, header_bytes) == 12);
    assert!(offset_of!(ShmSlabHeader, pool_id) == 16);
    assert!(offset_of!(ShmSlabHeader, slot_bytes) == 20);
    assert!(offset_of!(ShmSlabHeader, slot_count) == 24);
    assert!(offset_of!(ShmSlabHeader, flags) == 28);
    assert!(offset_of!(ShmSlabHeader, data_offset) == 32);
    assert!(offset_of!(ShmSlabHeader, total_bytes) == 40);
    assert!(offset_of!(ShmSlabHeader, pad0) == 48);

    assert!(offset_of!(ShmSlabHeader, epoch) == 64);
    assert!(offset_of!(ShmSlabHeader, alloc_count) == 72);
    assert!(offset_of!(ShmSlabHeader, release_count) == 80);
    assert!(offset_of!(ShmSlabHeader, reclaim_count) == 88);
    assert!(offset_of!(ShmSlabHeader, active_slots) == 96);
    assert!(offset_of!(ShmSlabHeader, alloc_hint) == 100);
    assert!(offset_of!(ShmSlabHeader, pad1) == 104);
    assert!(offset_of!(ShmSlabHeader, reserved) == 128);
};

/// RAII handle to a live allocated slot in a [`ShmSlabPool`].
///
/// Automatically releases its refcount on [`Drop`] unless ownership is explicitly
/// transferred to a peer via [`SlabLease::into_desc`].
#[cfg(unix)]
#[must_use = "SlabLease releases its slot immediately if dropped"]
pub struct SlabLease<'a> {
    pool: &'a ShmSlabPool,
    desc: ShmBufDesc,
    payload_ptr: *mut u8,
    active: bool,
}

#[cfg(unix)]
unsafe impl Send for SlabLease<'_> {}

#[cfg(unix)]
impl<'a> SlabLease<'a> {
    #[inline]
    pub fn desc(&self) -> ShmBufDesc {
        self.desc
    }

    #[inline]
    pub fn payload(&self) -> &[u8] {
        unsafe { slice::from_raw_parts(self.payload_ptr, self.desc.length as usize) }
    }

    #[inline]
    pub fn payload_mut(&mut self) -> &mut [u8] {
        unsafe { slice::from_raw_parts_mut(self.payload_ptr, self.desc.length as usize) }
    }

    /// Transfers ownership of the slot refcount out of this RAII guard (e.g. after
    /// sending `desc.to_ne_bytes()` over a [`crate::ShmRing`]) without releasing.
    #[inline]
    pub fn into_desc(mut self) -> ShmBufDesc {
        self.active = false;
        self.desc
    }

    /// Explicitly releases this slot refcount, returning `true` if refcount reached 0.
    #[inline]
    pub fn release(mut self) -> Result<bool> {
        self.active = false;
        self.pool.release(self.desc)
    }
}

#[cfg(unix)]
impl Drop for SlabLease<'_> {
    fn drop(&mut self) {
        if self.active {
            self.active = false;
            let _ = self.pool.release(self.desc);
        }
    }
}

/// Lock-free cross-process shared-memory slab pool for large AI tensors,
/// KV-Cache blocks, and Apache Arrow batches (Contract B).
#[cfg(unix)]
pub struct ShmSlabPool {
    region: Arc<ShmRegion>,
    hdr: *const ShmSlabHeader,
    states: *const AtomicU64,
    arena: *mut u8,
    pool_id: u32,
    slot_bytes: u32,
    slot_count: u32,
}

#[cfg(unix)]
unsafe impl Send for ShmSlabPool {}
#[cfg(unix)]
unsafe impl Sync for ShmSlabPool {}

#[cfg(unix)]
impl ShmSlabPool {
    #[inline]
    pub const fn required_bytes(slot_bytes: u32, slot_count: u32) -> Option<u64> {
        slab_required_bytes(slot_bytes, slot_count)
    }

    /// Creates a new anonymous [`ShmRegion`] and initializes a fresh [`ShmSlabPool`].
    pub fn create_anonymous(cfg: ShmSlabConfig) -> Result<Self> {
        let req = slab_required_bytes(cfg.slot_bytes, cfg.slot_count).ok_or(IpcError::InvalidArg)?;
        let req_usize = usize::try_from(req).map_err(|_| IpcError::InvalidArg)?;
        let region = Arc::new(ShmRegion::create_anonymous(req_usize, "sluice_slab")?);
        Self::init(region, cfg)
    }

    /// Initializes a fresh [`ShmSlabPool`] inside an already-mapped [`ShmRegion`].
    pub fn init(region: Arc<ShmRegion>, cfg: ShmSlabConfig) -> Result<Self> {
        let base = region.as_mut_ptr();
        if base.is_null() || ((base as usize) & 63) != 0 || cfg.pool_id == 0 {
            return Err(IpcError::InvalidArg);
        }
        let req = slab_required_bytes(cfg.slot_bytes, cfg.slot_count).ok_or(IpcError::InvalidArg)?;
        if (region.len() as u64) < req {
            return Err(IpcError::InvalidArg);
        }

        let table_bytes = (cfg.slot_count as u64) * 8u64;
        let data_off = ((SHM_SLAB_HEADER_BYTES as u64) + table_bytes + 63u64) & !63u64;

        unsafe {
            ptr::write_bytes(base, 0, data_off as usize);
            let hdr = base.cast::<ShmSlabHeader>();
            (*hdr).magic = SHM_SLAB_MAGIC;
            (*hdr).version = SHM_SLAB_VERSION;
            (*hdr).header_bytes = SHM_SLAB_HEADER_BYTES;
            (*hdr).pool_id = cfg.pool_id;
            (*hdr).slot_bytes = cfg.slot_bytes;
            (*hdr).slot_count = cfg.slot_count;
            (*hdr).flags = cfg.flags;
            (*hdr).data_offset = data_off;
            (*hdr).total_bytes = req;

            let states = base.add(SHM_SLAB_HEADER_BYTES as usize).cast::<AtomicU64>();
            let init_word = pack_slab_slot_word(1, 0, 0, SlabSlotState::FreeSlot);
            for i in 0..(cfg.slot_count as usize) {
                (*states.add(i)).store(init_word, Ordering::Relaxed);
            }

            (*hdr).alloc_count.store(0, Ordering::Relaxed);
            (*hdr).release_count.store(0, Ordering::Relaxed);
            (*hdr).reclaim_count.store(0, Ordering::Relaxed);
            (*hdr).active_slots.store(0, Ordering::Relaxed);
            (*hdr).alloc_hint.store(0, Ordering::Relaxed);
            (*hdr).epoch.store(1, Ordering::Release);
        }

        let states = unsafe { base.add(SHM_SLAB_HEADER_BYTES as usize).cast::<AtomicU64>() };
        let arena = unsafe { base.add(data_off as usize) };
        Ok(Self {
            region,
            hdr: base.cast::<ShmSlabHeader>(),
            states,
            arena,
            pool_id: cfg.pool_id,
            slot_bytes: cfg.slot_bytes,
            slot_count: cfg.slot_count,
        })
    }

    /// Attaches to an already-initialized [`ShmSlabPool`] in shared memory.
    pub fn attach(region: Arc<ShmRegion>) -> Result<Self> {
        let base = region.as_mut_ptr();
        if base.is_null()
            || ((base as usize) & 63) != 0
            || region.len() < SHM_SLAB_HEADER_BYTES as usize
        {
            return Err(IpcError::InvalidArg);
        }
        let hdr = base.cast::<ShmSlabHeader>();
        if unsafe { (*hdr).epoch.load(Ordering::Acquire) } == 0 {
            return Err(IpcError::InvalidArg);
        }

        let (magic, version, header_bytes, pool_id, slot_bytes, slot_count, data_off) = unsafe {
            (
                ptr::read(&(*hdr).magic),
                ptr::read(&(*hdr).version),
                ptr::read(&(*hdr).header_bytes),
                ptr::read(&(*hdr).pool_id),
                ptr::read(&(*hdr).slot_bytes),
                ptr::read(&(*hdr).slot_count),
                ptr::read(&(*hdr).data_offset),
            )
        };

        let expected_req = slab_required_bytes(slot_bytes, slot_count).ok_or(IpcError::Internal)?;
        let expected_off =
            ((SHM_SLAB_HEADER_BYTES as u64) + (slot_count as u64) * 8u64 + 63u64) & !63u64;
        if magic != SHM_SLAB_MAGIC
            || version != SHM_SLAB_VERSION
            || header_bytes != SHM_SLAB_HEADER_BYTES
            || pool_id == 0
            || data_off != expected_off
        {
            return Err(IpcError::Internal);
        }
        if (region.len() as u64) < expected_req {
            return Err(IpcError::InvalidArg);
        }

        let states = unsafe { base.add(SHM_SLAB_HEADER_BYTES as usize).cast::<AtomicU64>() };
        let arena = unsafe { base.add(data_off as usize) };
        Ok(Self {
            region,
            hdr,
            states,
            arena,
            pool_id,
            slot_bytes,
            slot_count,
        })
    }

    #[inline]
    pub fn region(&self) -> &Arc<ShmRegion> {
        &self.region
    }

    #[inline]
    pub fn pool_id(&self) -> u32 {
        self.pool_id
    }

    #[inline]
    pub fn slot_bytes(&self) -> u32 {
        self.slot_bytes
    }

    #[inline]
    pub fn slot_count(&self) -> u32 {
        self.slot_count
    }

    #[inline]
    fn header(&self) -> &ShmSlabHeader {
        unsafe { &*self.hdr }
    }

    #[inline]
    fn state_word(&self, idx: u32) -> &AtomicU64 {
        unsafe { &*self.states.add(idx as usize) }
    }

    /// Lock-free allocates a slot tagged with an arbitrary 8-bit `owner_id`
    /// (`0..=255`, e.g. worker/process slot ID in multi-worker topologies),
    /// returning an RAII [`SlabLease`].
    /// Returns [`IpcError::Busy`] if all slots are currently occupied.
    pub fn try_alloc_owned(
        &self,
        owner_id: u8,
        length: u32,
        flags: u32,
        offset: u32,
    ) -> Result<SlabLease<'_>> {
        if (offset & 63) != 0
            || (flags & !BUF_DESC_KNOWN_FLAGS) != 0
            || offset > self.slot_bytes
            || length > (self.slot_bytes - offset)
        {
            return Err(IpcError::InvalidArg);
        }

        let hdr = self.header();
        let start = hdr.alloc_hint.fetch_add(1, Ordering::Relaxed) % self.slot_count;

        for step in 0..self.slot_count {
            let idx = (start + step) % self.slot_count;
            let sw = self.state_word(idx);
            let cur = sw.load(Ordering::Acquire);
            if slab_word_state(cur) != SlabSlotState::FreeSlot {
                continue;
            }
            let next_gen = next_nonzero_gen(slab_word_gen(cur));
            let desired = pack_slab_slot_word(next_gen, owner_id, 1, SlabSlotState::Allocated);
            if sw
                .compare_exchange(cur, desired, Ordering::AcqRel, Ordering::Relaxed)
                .is_ok()
            {
                hdr.alloc_count.fetch_add(1, Ordering::Relaxed);
                hdr.active_slots.fetch_add(1, Ordering::Relaxed);
                let desc = ShmBufDesc {
                    pool_id: self.pool_id,
                    slot_idx: idx,
                    generation: next_gen,
                    flags,
                    offset,
                    length,
                };
                let payload_ptr = unsafe {
                    self.arena
                        .add((idx as usize) * (self.slot_bytes as usize) + (offset as usize))
                };
                return Ok(SlabLease {
                    pool: self,
                    desc,
                    payload_ptr,
                    active: true,
                });
            }
        }
        Err(IpcError::Busy)
    }

    /// Lock-free allocates a slot for `owner`, returning an RAII [`SlabLease`].
    /// Returns [`IpcError::Busy`] if all slots are currently occupied.
    #[inline]
    pub fn try_alloc(
        &self,
        owner: PeerRole,
        length: u32,
        flags: u32,
        offset: u32,
    ) -> Result<SlabLease<'_>> {
        self.try_alloc_owned(owner as u8, length, flags, offset)
    }

    /// Validates `desc` (pool_id, bounds, non-zero generation, 64B alignment,
    /// flags, and live generation) and returns an immutable zero-copy slice into
    /// the shared-memory slot.
    pub fn resolve(&self, desc: ShmBufDesc) -> Result<&[u8]> {
        if desc.pool_id != self.pool_id
            || desc.slot_idx >= self.slot_count
            || desc.generation == 0
            || !desc.has_valid_flags_and_alignment()
            || desc.offset > self.slot_bytes
            || desc.length > (self.slot_bytes - desc.offset)
        {
            return Err(IpcError::InvalidArg);
        }
        let cur = self.state_word(desc.slot_idx).load(Ordering::Acquire);
        if slab_word_state(cur) == SlabSlotState::FreeSlot
            || slab_word_gen(cur) != desc.generation
            || slab_word_refcount(cur) == 0
        {
            return Err(IpcError::InvalidArg);
        }
        let ptr = unsafe {
            self.arena
                .add((desc.slot_idx as usize) * (self.slot_bytes as usize) + (desc.offset as usize))
        };
        Ok(unsafe { slice::from_raw_parts(ptr, desc.length as usize) })
    }

    /// Increments refcount on a live slot. Fails with [`IpcError::InvalidArg`] on
    /// stale/zero generation or [`IpcError::OverBudget`] if refcount reaches `u16::MAX`.
    pub fn retain(&self, desc: ShmBufDesc) -> Result<()> {
        if desc.pool_id != self.pool_id || desc.slot_idx >= self.slot_count || desc.generation == 0
        {
            return Err(IpcError::InvalidArg);
        }
        let sw = self.state_word(desc.slot_idx);
        let mut cur = sw.load(Ordering::Acquire);
        loop {
            let st = slab_word_state(cur);
            let rc = slab_word_refcount(cur);
            if st == SlabSlotState::FreeSlot || slab_word_gen(cur) != desc.generation || rc == 0 {
                return Err(IpcError::InvalidArg);
            }
            if rc == u16::MAX {
                return Err(IpcError::OverBudget);
            }
            let desired = pack_slab_slot_word(desc.generation, slab_word_owner(cur), rc + 1, st);
            match sw.compare_exchange_weak(cur, desired, Ordering::AcqRel, Ordering::Acquire) {
                Ok(_) => return Ok(()),
                Err(actual) => cur = actual,
            }
        }
    }

    /// Decrements refcount on a live slot; transitions to `FreeSlot` and bumps
    /// generation (skipping `0`) when refcount reaches 0. Returns `Ok(true)` iff
    /// this call freed the slot.
    pub fn release(&self, desc: ShmBufDesc) -> Result<bool> {
        if desc.pool_id != self.pool_id || desc.slot_idx >= self.slot_count || desc.generation == 0
        {
            return Err(IpcError::InvalidArg);
        }
        let sw = self.state_word(desc.slot_idx);
        let mut cur = sw.load(Ordering::Acquire);
        loop {
            let st = slab_word_state(cur);
            let rc = slab_word_refcount(cur);
            if st == SlabSlotState::FreeSlot || slab_word_gen(cur) != desc.generation || rc == 0 {
                return Err(IpcError::InvalidArg);
            }
            let freeing = rc == 1;
            let desired = if freeing {
                pack_slab_slot_word(
                    next_nonzero_gen(desc.generation),
                    0,
                    0,
                    SlabSlotState::FreeSlot,
                )
            } else {
                pack_slab_slot_word(desc.generation, slab_word_owner(cur), rc - 1, st)
            };
            match sw.compare_exchange_weak(cur, desired, Ordering::AcqRel, Ordering::Acquire) {
                Ok(_) => {
                    if freeing {
                        let hdr = self.header();
                        hdr.release_count.fetch_add(1, Ordering::Relaxed);
                        hdr.active_slots.fetch_sub(1, Ordering::Relaxed);
                    }
                    return Ok(freeing);
                }
                Err(actual) => cur = actual,
            }
        }
    }

    /// Crash recovery: reclaims every non-free slot owned by `dead_owner_id`,
    /// bumping generation (skipping `0`) to invalidate stale descriptors and
    /// invoking `on_reclaimed(slot_idx)` for each reclaimed slot (e.g. to
    /// release bound Core `ByteGate` leases).
    pub fn reclaim_owner_slots_with<F: FnMut(u32)>(
        &self,
        dead_owner_id: u8,
        mut on_reclaimed: F,
    ) -> u32 {
        let hdr = self.header();
        let mut reclaimed = 0u32;
        for i in 0..self.slot_count {
            let sw = self.state_word(i);
            let mut cur = sw.load(Ordering::Acquire);
            loop {
                if slab_word_state(cur) == SlabSlotState::FreeSlot
                    || slab_word_owner(cur) != dead_owner_id
                {
                    break;
                }
                let next_gen = next_nonzero_gen(slab_word_gen(cur));
                let desired = pack_slab_slot_word(next_gen, 0, 0, SlabSlotState::FreeSlot);
                match sw.compare_exchange_weak(cur, desired, Ordering::AcqRel, Ordering::Acquire) {
                    Ok(_) => {
                        hdr.reclaim_count.fetch_add(1, Ordering::Relaxed);
                        hdr.active_slots.fetch_sub(1, Ordering::Relaxed);
                        on_reclaimed(i);
                        reclaimed += 1;
                        break;
                    }
                    Err(actual) => cur = actual,
                }
            }
        }
        reclaimed
    }

    /// Convenience wrapper around [`Self::reclaim_owner_slots_with`] with no callback.
    #[inline]
    pub fn reclaim_owner_slots(&self, dead_owner_id: u8) -> u32 {
        self.reclaim_owner_slots_with(dead_owner_id, |_| {})
    }

    /// Crash recovery: reclaims every non-free slot owned by `dead_role`, bumping
    /// generation (skipping `0`) to invalidate stale descriptors and invoking
    /// `on_reclaimed(slot_idx)` for each reclaimed slot (e.g. to release bound Core `ByteGate` leases).
    #[inline]
    pub fn reclaim_dead_peer_slots_with<F: FnMut(u32)>(
        &self,
        dead_role: PeerRole,
        on_reclaimed: F,
    ) -> u32 {
        self.reclaim_owner_slots_with(dead_role as u8, on_reclaimed)
    }

    /// Convenience wrapper around [`Self::reclaim_dead_peer_slots_with`] with no callback.
    #[inline]
    pub fn reclaim_dead_peer_slots(&self, dead_role: PeerRole) -> u32 {
        self.reclaim_owner_slots(dead_role as u8)
    }

    /// Captures a point-in-time snapshot of pool counters.
    pub fn stats(&self) -> ShmSlabStats {
        let hdr = self.header();
        ShmSlabStats {
            pool_id: self.pool_id,
            slot_bytes: self.slot_bytes,
            slot_count: self.slot_count,
            active_slots: hdr.active_slots.load(Ordering::Acquire),
            epoch: hdr.epoch.load(Ordering::Acquire),
            alloc_count: hdr.alloc_count.load(Ordering::Relaxed),
            release_count: hdr.release_count.load(Ordering::Relaxed),
            reclaim_count: hdr.reclaim_count.load(Ordering::Relaxed),
        }
    }
}
