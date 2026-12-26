//! Wire-protocol header definitions and compile-time layout invariants for
//! Sluice cross-process shared-memory IPC (`v1` wire protocol, v1.2 Line 3
//! liveness extension, and 48-byte `ShmHandshakeMsg`).
//!
//! All layouts are byte-for-byte identical to:
//! - `modules/ipc/include/sluice/ipc/config.hpp`
//! - `modules/ipc/include/sluice/ipc/shm_ring.hpp`
//! - `modules/ipc/include/sluice/ipc/handshake.hpp`

use core::mem::{align_of, offset_of, size_of};
use core::sync::atomic::{AtomicU32, AtomicU64};

/// Magic value `"SLUICEIP"` stored in [`ShmRingHeader::magic`].
pub const IPC_MAGIC: u64 = 0x534C_5549_4345_4950;
/// Wire-protocol version (`v1`, forward/backward compatible with v1.1 and v1.2 peers).
pub const IPC_VERSION: u32 = 1;
/// Exact byte size of [`ShmRingHeader`] (4 x 64-byte cache lines).
pub const IPC_HEADER_BYTES: u32 = 256;
/// Minimum allowed ring data capacity in bytes (power of two).
pub const IPC_MIN_CAPACITY: u64 = 64;
/// Maximum allowed ring data capacity in bytes (1 GiB, power of two).
pub const IPC_MAX_CAPACITY: u64 = 1u64 << 30;

/// Header flag: ring header has been initialized (v1.1+).
pub const IPC_FLAG_INITIALIZED: u32 = 1 << 0;
/// Header flag: cross-process non-private futex wakeup enabled (v1.1+).
pub const IPC_FLAG_SHARED_FUTEX: u32 = 1 << 1;
/// Header flag: Line 3 peer liveness fields are active (v1.2+).
pub const IPC_FLAG_PEER_LIVENESS: u32 = 1 << 2;
/// Header flag: peer supports external `eventfd`/pipe wakeups (v1.2+).
pub const IPC_FLAG_EVENTFD_WAKE: u32 = 1 << 3;
/// Header flag: Linux `io_uring` futex wakeup support (v1.4+).
pub const IPC_FLAG_URING_FUTEX: u32 = 1 << 4;

/// Line 3 `liveness_flags` bit 0: producer OS PID registered.
pub const LIVENESS_PRODUCER_REGISTERED: u32 = 1 << 0;
/// Line 3 `liveness_flags` bit 1: consumer OS PID registered.
pub const LIVENESS_CONSUMER_REGISTERED: u32 = 1 << 1;
/// Line 3 `liveness_flags` bit 2: producer observed dead / orphaned.
pub const LIVENESS_PRODUCER_DEAD: u32 = 1 << 2;
/// Line 3 `liveness_flags` bit 3: consumer observed dead / orphaned.
pub const LIVENESS_CONSUMER_DEAD: u32 = 1 << 3;

/// Frame flag bit 0: internal wraparound skip marker (reserved, forbidden in `user_flags`).
pub const FRAME_FLAG_SKIP_WRAP: u32 = 1 << 0;
/// Exact byte size of [`FrameHeader`].
pub const FRAME_HEADER_BYTES: u32 = 8;

/// Magic value `"SLCHSHM1"` stored in [`ShmHandshakeMsg::magic`].
pub const HANDSHAKE_MAGIC: u64 = 0x534C_4348_5348_4D31;
/// Wire-protocol version for [`ShmHandshakeMsg`].
pub const HANDSHAKE_VERSION: u32 = 1;
/// Exact byte size of [`ShmHandshakeMsg`].
pub const HANDSHAKE_MSG_BYTES: u32 = 48;

/// Handshake flag bit 0: request shared-memory fd is present.
pub const HANDSHAKE_FLAG_REQ_SHM: u32 = 1 << 0;
/// Handshake flag bit 1: response shared-memory fd is present.
pub const HANDSHAKE_FLAG_RESP_SHM: u32 = 1 << 1;
/// Handshake flag bit 2: request wake fd (`eventfd`/pipe) is present.
pub const HANDSHAKE_FLAG_REQ_WAKE_FD: u32 = 1 << 2;
/// Handshake flag bit 3: response wake fd (`eventfd`/pipe) is present.
pub const HANDSHAKE_FLAG_RESP_WAKE_FD: u32 = 1 << 3;
/// Handshake flag bit 4: peer liveness protocol enabled.
pub const HANDSHAKE_FLAG_LIVENESS: u32 = 1 << 4;

/// Maximum number of file descriptors carried in one [`ShmHandshakeMsg`].
pub const MAX_HANDSHAKE_FDS: usize = 4;

/// 256-byte pointer-free shared-memory ring control header (4 x 64B cache lines).
///
/// Cold/hot isolation invariant: Line 3 `[192..256)` is ONLY touched by
/// `init` / `attach` / `register_peer` / `touch_heartbeat` / `mark_peer_dead` /
/// `reset_epoch` / `stats`, never on `try_reserve` / `commit` / `try_peek` / `consume`.
#[repr(C, align(64))]
pub struct ShmRingHeader {
    // Line 0 [0..64): immutable metadata
    pub magic: u64,
    pub version: u32,
    pub header_bytes: u32,
    pub data_capacity: u64,
    pub data_mask: u64,
    pub flags: u32,
    pub reserved0: u32,
    pub pad0: [u8; 24],

    // Line 1 [64..128): producer-owned write hot line
    pub write_pos: AtomicU64,
    pub producer_closed: AtomicU32,
    pub producer_wake_seq: AtomicU32,
    pub frames_committed: AtomicU64,
    pub bytes_committed: AtomicU64,
    pub pad1: [u8; 32],

    // Line 2 [128..192): consumer-owned write hot line
    pub read_pos: AtomicU64,
    pub consumer_closed: AtomicU32,
    pub consumer_wake_seq: AtomicU32,
    pub frames_consumed: AtomicU64,
    pub bytes_consumed: AtomicU64,
    pub pad2: [u8; 32],

    // Line 3 [192..256): cold extension / epoch / peer-liveness line
    pub epoch: AtomicU64,
    pub producer_pid: AtomicU32,
    pub consumer_pid: AtomicU32,
    pub producer_heartbeat_ns: AtomicU64,
    pub consumer_heartbeat_ns: AtomicU64,
    pub reset_gen: AtomicU32,
    pub liveness_flags: AtomicU32,
    pub pad3_reserved: [u8; 24],
}

/// 8-byte per-frame header placed in the ring data buffer before each payload.
#[repr(C)]
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub struct FrameHeader {
    pub payload_len: u32,
    pub frame_flags: u32,
}

/// 48-byte cross-language Unix domain socket `SCM_RIGHTS` handshake message.
///
/// Ancillary fds MUST be passed in ascending order of the low 4 flag bits:
/// `[req_shm_fd?, resp_shm_fd?, req_wake_fd?, resp_wake_fd?]`.
#[repr(C)]
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub struct ShmHandshakeMsg {
    pub magic: u64,
    pub version: u32,
    pub msg_bytes: u32,
    pub flags: u32,
    pub fd_count: u32,
    pub req_region_bytes: u64,
    pub resp_region_bytes: u64,
    pub sender_pid: u32,
    pub reserved: u32,
}

impl ShmHandshakeMsg {
    /// Serializes this message into a 48-byte native-endian byte array.
    #[inline]
    pub fn to_ne_bytes(&self) -> [u8; HANDSHAKE_MSG_BYTES as usize] {
        let mut out = [0u8; HANDSHAKE_MSG_BYTES as usize];
        out[0..8].copy_from_slice(&self.magic.to_ne_bytes());
        out[8..12].copy_from_slice(&self.version.to_ne_bytes());
        out[12..16].copy_from_slice(&self.msg_bytes.to_ne_bytes());
        out[16..20].copy_from_slice(&self.flags.to_ne_bytes());
        out[20..24].copy_from_slice(&self.fd_count.to_ne_bytes());
        out[24..32].copy_from_slice(&self.req_region_bytes.to_ne_bytes());
        out[32..40].copy_from_slice(&self.resp_region_bytes.to_ne_bytes());
        out[40..44].copy_from_slice(&self.sender_pid.to_ne_bytes());
        out[44..48].copy_from_slice(&self.reserved.to_ne_bytes());
        out
    }

    /// Deserializes a 48-byte native-endian byte array into a [`ShmHandshakeMsg`].
    #[inline]
    pub fn from_ne_bytes(buf: &[u8; HANDSHAKE_MSG_BYTES as usize]) -> Self {
        Self {
            magic: u64::from_ne_bytes(buf[0..8].try_into().unwrap()),
            version: u32::from_ne_bytes(buf[8..12].try_into().unwrap()),
            msg_bytes: u32::from_ne_bytes(buf[12..16].try_into().unwrap()),
            flags: u32::from_ne_bytes(buf[16..20].try_into().unwrap()),
            fd_count: u32::from_ne_bytes(buf[20..24].try_into().unwrap()),
            req_region_bytes: u64::from_ne_bytes(buf[24..32].try_into().unwrap()),
            resp_region_bytes: u64::from_ne_bytes(buf[32..40].try_into().unwrap()),
            sender_pid: u32::from_ne_bytes(buf[40..44].try_into().unwrap()),
            reserved: u32::from_ne_bytes(buf[44..48].try_into().unwrap()),
        }
    }

    /// Validates wire-protocol invariants against untrusted peer input.
    #[inline]
    pub fn is_valid(&self) -> bool {
        if self.magic != HANDSHAKE_MAGIC
            || self.version != HANDSHAKE_VERSION
            || self.msg_bytes != HANDSHAKE_MSG_BYTES
            || self.reserved != 0
            || (self.flags & !0x1Fu32) != 0
        {
            return false;
        }
        let expected_fds = (self.flags & 0x0Fu32).count_ones();
        if self.fd_count != expected_fds || self.fd_count == 0 || self.fd_count > MAX_HANDSHAKE_FDS as u32 {
            return false;
        }
        let has_req = (self.flags & HANDSHAKE_FLAG_REQ_SHM) != 0;
        let has_resp = (self.flags & HANDSHAKE_FLAG_RESP_SHM) != 0;
        if has_req && self.req_region_bytes == 0 {
            return false;
        }
        if !has_req && self.req_region_bytes != 0 {
            return false;
        }
        if has_resp && self.resp_region_bytes == 0 {
            return false;
        }
        if !has_resp && self.resp_region_bytes != 0 {
            return false;
        }
        true
    }
}

/// Returns `true` if `v` is a non-zero power of two.
#[inline]
pub const fn is_power_of_two_u64(v: u64) -> bool {
    v != 0 && (v & (v - 1)) == 0
}

/// Returns the 8-byte-aligned total ring bytes required for a frame with `payload_len` bytes.
#[inline]
pub const fn aligned_frame_total(payload_len: u32) -> u64 {
    (FRAME_HEADER_BYTES as u64) + (((payload_len as u64) + 7u64) & !7u64)
}

/// Returns total shared-memory bytes needed for a given power-of-two `data_capacity`,
/// or `None` if `data_capacity` is invalid.
#[inline]
pub const fn required_bytes(data_capacity: u64) -> Option<u64> {
    if !is_power_of_two_u64(data_capacity)
        || data_capacity < IPC_MIN_CAPACITY
        || data_capacity > IPC_MAX_CAPACITY
    {
        return None;
    }
    Some((IPC_HEADER_BYTES as u64) + data_capacity)
}

// Compile-time binary compatibility assertions (C++17 / C99 / Rust parity).
const _: () = {
    assert!(size_of::<ShmRingHeader>() == IPC_HEADER_BYTES as usize);
    assert!(align_of::<ShmRingHeader>() == 64);

    // Line 0 [0..64)
    assert!(offset_of!(ShmRingHeader, magic) == 0);
    assert!(offset_of!(ShmRingHeader, version) == 8);
    assert!(offset_of!(ShmRingHeader, header_bytes) == 12);
    assert!(offset_of!(ShmRingHeader, data_capacity) == 16);
    assert!(offset_of!(ShmRingHeader, data_mask) == 24);
    assert!(offset_of!(ShmRingHeader, flags) == 32);
    assert!(offset_of!(ShmRingHeader, reserved0) == 36);
    assert!(offset_of!(ShmRingHeader, pad0) == 40);

    // Line 1 [64..128)
    assert!(offset_of!(ShmRingHeader, write_pos) == 64);
    assert!(offset_of!(ShmRingHeader, producer_closed) == 72);
    assert!(offset_of!(ShmRingHeader, producer_wake_seq) == 76);
    assert!(offset_of!(ShmRingHeader, frames_committed) == 80);
    assert!(offset_of!(ShmRingHeader, bytes_committed) == 88);
    assert!(offset_of!(ShmRingHeader, pad1) == 96);

    // Line 2 [128..192)
    assert!(offset_of!(ShmRingHeader, read_pos) == 128);
    assert!(offset_of!(ShmRingHeader, consumer_closed) == 136);
    assert!(offset_of!(ShmRingHeader, consumer_wake_seq) == 140);
    assert!(offset_of!(ShmRingHeader, frames_consumed) == 144);
    assert!(offset_of!(ShmRingHeader, bytes_consumed) == 152);
    assert!(offset_of!(ShmRingHeader, pad2) == 160);

    // Line 3 [192..256)
    assert!(offset_of!(ShmRingHeader, epoch) == 192);
    assert!(offset_of!(ShmRingHeader, producer_pid) == 200);
    assert!(offset_of!(ShmRingHeader, consumer_pid) == 204);
    assert!(offset_of!(ShmRingHeader, producer_heartbeat_ns) == 208);
    assert!(offset_of!(ShmRingHeader, consumer_heartbeat_ns) == 216);
    assert!(offset_of!(ShmRingHeader, reset_gen) == 224);
    assert!(offset_of!(ShmRingHeader, liveness_flags) == 228);
    assert!(offset_of!(ShmRingHeader, pad3_reserved) == 232);

    // FrameHeader
    assert!(size_of::<FrameHeader>() == FRAME_HEADER_BYTES as usize);
    assert!(offset_of!(FrameHeader, payload_len) == 0);
    assert!(offset_of!(FrameHeader, frame_flags) == 4);

    // ShmHandshakeMsg
    assert!(size_of::<ShmHandshakeMsg>() == HANDSHAKE_MSG_BYTES as usize);
    assert!(offset_of!(ShmHandshakeMsg, magic) == 0);
    assert!(offset_of!(ShmHandshakeMsg, version) == 8);
    assert!(offset_of!(ShmHandshakeMsg, msg_bytes) == 12);
    assert!(offset_of!(ShmHandshakeMsg, flags) == 16);
    assert!(offset_of!(ShmHandshakeMsg, fd_count) == 20);
    assert!(offset_of!(ShmHandshakeMsg, req_region_bytes) == 24);
    assert!(offset_of!(ShmHandshakeMsg, resp_region_bytes) == 32);
    assert!(offset_of!(ShmHandshakeMsg, sender_pid) == 40);
    assert!(offset_of!(ShmHandshakeMsg, reserved) == 44);
};
