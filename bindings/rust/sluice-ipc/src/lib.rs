//! Pure-Rust, zero-C++-dependency cross-process SPSC shared-memory ring buffer
//! and `SCM_RIGHTS` handshake crate (`sluice-ipc`), byte-for-byte compatible
//! with Sluice's C++ `sluice::ipc::ShmRing` and Python `sluice.ipc` (`v1`).

#![cfg_attr(docsrs, feature(doc_cfg))]

pub mod broadcast_hub;
pub mod futex;
pub mod handshake;
pub mod header;
pub mod sharded_channel;
pub mod shm_ring;
pub mod shm_slab;

pub use broadcast_hub::{BroadcastPolicy, BroadcastResult, ShmBroadcastHub};
pub use futex::{monotonic_now_ns, PeerLivenessProbe};
#[cfg(unix)]
pub use handshake::{recv_handshake, send_handshake, HandshakePayload, HandshakeSendRequest};
pub use header::{
    aligned_frame_total, is_power_of_two_u64, required_bytes, FrameHeader, ShmHandshakeMsg,
    ShmRingHeader, FRAME_FLAG_SKIP_WRAP, FRAME_HEADER_BYTES, HANDSHAKE_FLAG_LIVENESS,
    HANDSHAKE_FLAG_REQ_SHM, HANDSHAKE_FLAG_REQ_WAKE_FD, HANDSHAKE_FLAG_RESP_SHM,
    HANDSHAKE_FLAG_RESP_WAKE_FD, HANDSHAKE_MAGIC, HANDSHAKE_MSG_BYTES, HANDSHAKE_VERSION,
    IPC_FLAG_EVENTFD_WAKE, IPC_FLAG_INITIALIZED, IPC_FLAG_PEER_LIVENESS, IPC_FLAG_SHARED_FUTEX,
    IPC_FLAG_URING_FUTEX, IPC_HEADER_BYTES, IPC_MAGIC, IPC_MAX_CAPACITY, IPC_MIN_CAPACITY,
    IPC_VERSION, LIVENESS_CONSUMER_DEAD, LIVENESS_CONSUMER_REGISTERED, LIVENESS_PRODUCER_DEAD,
    LIVENESS_PRODUCER_REGISTERED, MAX_HANDSHAKE_FDS,
};
pub use sharded_channel::ShmShardedChannel;
#[cfg(target_os = "linux")]
pub use shm_ring::create_wake_eventfd;
#[cfg(all(unix, feature = "tokio"))]
pub use shm_ring::AsyncShmRing;
pub use shm_ring::{
    FrameView, IpcConfig, IpcError, IpcStats, PeerRole, Reservation, Result, ShmMode, ShmRegion,
    ShmRing,
};
pub use shm_slab::{
    next_nonzero_gen, pack_slab_slot_word, slab_required_bytes, slab_word_gen, slab_word_owner,
    slab_word_refcount, slab_word_state, ShmBufDesc, ShmSlabConfig, ShmSlabHeader, ShmSlabPool,
    ShmSlabStats, SlabLease, SlabSlotState, BUF_DESC_FLAG_ARROW_IPC, BUF_DESC_FLAG_DLPACK_TENSOR,
    BUF_DESC_FLAG_READ_ONLY, BUF_DESC_KNOWN_FLAGS, SHM_BUF_DESC_BYTES, SHM_SLAB_HEADER_BYTES,
    SHM_SLAB_MAGIC, SHM_SLAB_MAX_SLOTS, SHM_SLAB_MIN_SLOT_BYTES, SHM_SLAB_VERSION,
};
