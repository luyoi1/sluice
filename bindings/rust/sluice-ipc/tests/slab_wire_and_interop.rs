//! Contract B wire-protocol parity, ABA generation protection, orphan slot
//! reclamation, `ShmRing` + `ShmSlabPool` 24B descriptor transfer,
//! `ShmShardedChannel<N>` fault isolation, and cross-language C++/Python/Rust
//! large-tensor interop tests for `sluice-ipc`.

#[cfg(unix)]
use std::os::unix::io::{AsRawFd, IntoRawFd};
#[cfg(unix)]
use std::os::unix::net::UnixStream;
use std::sync::Arc;

use sluice_ipc::shm_slab::{
    next_nonzero_gen, pack_slab_slot_word, slab_required_bytes, slab_word_gen, slab_word_owner,
    slab_word_refcount, slab_word_state, ShmBufDesc, ShmSlabConfig, ShmSlabHeader, ShmSlabPool,
    SlabSlotState, BUF_DESC_FLAG_ARROW_IPC, BUF_DESC_FLAG_DLPACK_TENSOR, BUF_DESC_FLAG_READ_ONLY,
    SHM_BUF_DESC_BYTES, SHM_SLAB_HEADER_BYTES,
};
#[cfg(unix)]
use sluice_ipc::{recv_handshake, ShmRegion};
use sluice_ipc::{IpcConfig, IpcError, PeerRole, ShmRing, ShmShardedChannel};

#[test]
fn test_slab_wire_layout_and_desc_roundtrip() {
    assert_eq!(core::mem::size_of::<ShmBufDesc>(), SHM_BUF_DESC_BYTES);
    assert_eq!(core::mem::align_of::<ShmBufDesc>(), 4);
    assert_eq!(
        core::mem::size_of::<ShmSlabHeader>(),
        SHM_SLAB_HEADER_BYTES as usize
    );
    assert_eq!(core::mem::align_of::<ShmSlabHeader>(), 64);

    assert_eq!(slab_required_bytes(32, 4), None);
    assert_eq!(slab_required_bytes(65, 4), None);
    assert_eq!(slab_required_bytes(64, 0), None);
    assert!(slab_required_bytes(65_536, 16).is_some());

    // next_nonzero_gen must skip 0 on u32::MAX wrap-around
    assert_eq!(next_nonzero_gen(0), 1);
    assert_eq!(next_nonzero_gen(1), 2);
    assert_eq!(next_nonzero_gen(u32::MAX - 1), u32::MAX);
    assert_eq!(next_nonzero_gen(u32::MAX), 1);

    let w = pack_slab_slot_word(42, 1, 3, SlabSlotState::Allocated);
    assert_eq!(slab_word_gen(w), 42);
    assert_eq!(slab_word_owner(w), 1);
    assert_eq!(slab_word_refcount(w), 3);
    assert_eq!(slab_word_state(w), SlabSlotState::Allocated);

    let desc = ShmBufDesc {
        pool_id: 7,
        slot_idx: 3,
        generation: 19,
        flags: BUF_DESC_FLAG_READ_ONLY | BUF_DESC_FLAG_DLPACK_TENSOR,
        offset: 64,
        length: 4096,
    };
    assert!(desc.has_valid_flags_and_alignment());
    let bytes = desc.to_ne_bytes();
    assert_eq!(bytes.len(), 24);
    assert_eq!(ShmBufDesc::from_ne_bytes(&bytes), desc);
}

#[test]
fn test_slab_alloc_resolve_retain_release_and_aba_guard() {
    let cfg = ShmSlabConfig {
        pool_id: 42,
        slot_bytes: 4096,
        slot_count: 4,
        flags: 0,
    };
    let prod_pool = ShmSlabPool::create_anonymous(cfg).expect("create_anonymous");
    let cons_pool = ShmSlabPool::attach(Arc::clone(prod_pool.region())).expect("attach");

    // Reject unknown flags & unaligned offset
    assert_eq!(
        prod_pool.try_alloc(PeerRole::Producer, 64, 1 << 5, 0).err(),
        Some(IpcError::InvalidArg)
    );
    assert_eq!(
        prod_pool.try_alloc(PeerRole::Producer, 64, 0, 32).err(),
        Some(IpcError::InvalidArg)
    );

    let mut lease = prod_pool
        .try_alloc(PeerRole::Producer, 128, BUF_DESC_FLAG_ARROW_IPC, 64)
        .expect("alloc");
    for (i, b) in lease.payload_mut().iter_mut().enumerate() {
        *b = (i as u8).wrapping_mul(3);
    }
    let desc = lease.into_desc();

    // Reject generation == 0 sentinel across resolve/retain/release
    let zero_gen_desc = ShmBufDesc {
        generation: 0,
        ..desc
    };
    assert_eq!(
        cons_pool.resolve(zero_gen_desc).err(),
        Some(IpcError::InvalidArg)
    );
    assert_eq!(
        cons_pool.retain(zero_gen_desc).err(),
        Some(IpcError::InvalidArg)
    );
    assert_eq!(
        cons_pool.release(zero_gen_desc).err(),
        Some(IpcError::InvalidArg)
    );

    // Consumer resolves zero-copy payload and retains extra refcount
    let view = cons_pool.resolve(desc).expect("resolve");
    assert_eq!(view.len(), 128);
    assert_eq!(view[10], 30);

    cons_pool.retain(desc).expect("retain");
    assert!(!cons_pool.release(desc).expect("release 1"));
    assert!(cons_pool.release(desc).expect("release 2 frees slot"));

    // Stale descriptor must be rejected by generation guard (ABA protection)
    assert_eq!(cons_pool.resolve(desc).err(), Some(IpcError::InvalidArg));
    assert_eq!(cons_pool.release(desc).err(), Some(IpcError::InvalidArg));

    let st = prod_pool.stats();
    assert_eq!(st.active_slots, 0);
    assert_eq!(st.alloc_count, 1);
    assert_eq!(st.release_count, 1);
}

#[test]
fn test_slab_reclaim_dead_peer_slots_and_ring_descriptor_handoff() {
    let pool = ShmSlabPool::create_anonymous(ShmSlabConfig {
        pool_id: 9,
        slot_bytes: 4096,
        slot_count: 4,
        flags: 0,
    })
    .expect("pool");
    let ring = ShmRing::create_anonymous(IpcConfig {
        data_capacity: 1024,
        ..Default::default()
    })
    .expect("ring");

    // Allocate 2 producer slots and 1 consumer slot
    let mut s0 = pool.try_alloc(PeerRole::Producer, 16, 0, 0).expect("s0");
    s0.payload_mut().copy_from_slice(b"0123456789abcdef");
    let d0 = s0.into_desc();

    let s1 = pool.try_alloc(PeerRole::Producer, 16, 0, 0).expect("s1");
    let _d1 = s1.into_desc();

    let s_cons = pool.try_alloc(PeerRole::Consumer, 16, 0, 0).expect("s_cons");
    let d_cons = s_cons.into_desc();

    // Pass 24B descriptor inline over ShmRing
    let mut r = ring
        .try_reserve(SHM_BUF_DESC_BYTES as u32, 0)
        .expect("reserve");
    r.payload_mut().copy_from_slice(&d0.to_ne_bytes());
    r.commit();

    let fv = ring.try_peek().expect("peek");
    let recv_desc = ShmBufDesc::from_ne_bytes(fv.payload().try_into().unwrap());
    assert_eq!(pool.resolve(recv_desc).expect("resolve"), b"0123456789abcdef");
    fv.consume();

    // Simulate producer SIGKILL: reclaim only Producer slots, leaving Consumer slot intact
    let mut reclaimed_indices = Vec::new();
    let n = pool.reclaim_dead_peer_slots_with(PeerRole::Producer, |idx| {
        reclaimed_indices.push(idx);
    });
    assert_eq!(n, 2);
    assert_eq!(reclaimed_indices.len(), 2);
    assert_eq!(pool.resolve(d0).err(), Some(IpcError::InvalidArg));
    assert!(pool.resolve(d_cons).is_ok());
    assert!(pool.release(d_cons).expect("release consumer slot"));
    assert_eq!(pool.stats().active_slots, 0);
    assert_eq!(pool.stats().reclaim_count, 2);
}

#[test]
fn test_slab_four_worker_owner_id_isolated_reclaim() {
    let pool = ShmSlabPool::create_anonymous(ShmSlabConfig {
        pool_id: 17,
        slot_bytes: 4096,
        slot_count: 16,
        flags: 0,
    })
    .expect("pool");

    // 4 workers (`owner_id = 1..=4`), each allocating 2 slots.
    let mut worker_descs: [Vec<ShmBufDesc>; 4] = Default::default();
    for worker_id in 1u8..=4u8 {
        for seq in 0u8..2u8 {
            let mut lease = pool
                .try_alloc_owned(worker_id, 64, 0, 0)
                .expect("try_alloc_owned");
            lease.payload_mut().fill(worker_id * 16 + seq);
            worker_descs[(worker_id - 1) as usize].push(lease.into_desc());
        }
    }
    assert_eq!(pool.stats().active_slots, 8);

    // Worker 2 crashes: reclaim only owner_id == 2 (must leave workers 1, 3, 4 untouched).
    let mut reclaimed_slots = Vec::new();
    let n = pool.reclaim_owner_slots_with(2, |slot_idx| reclaimed_slots.push(slot_idx));
    assert_eq!(n, 2);
    assert_eq!(reclaimed_slots.len(), 2);
    assert_eq!(pool.stats().active_slots, 6);
    assert_eq!(pool.stats().reclaim_count, 2);

    // Worker 2 descriptors are now invalid (ABA generation bumped).
    for &d in &worker_descs[1] {
        assert_eq!(pool.resolve(d).err(), Some(IpcError::InvalidArg));
    }

    // Workers 1, 3, 4 descriptors remain completely intact with exact payload bytes.
    for worker_id in [1u8, 3u8, 4u8] {
        for (seq, &d) in worker_descs[(worker_id - 1) as usize].iter().enumerate() {
            let payload = pool.resolve(d).expect("surviving worker slot intact");
            assert_eq!(payload.len(), 64);
            assert!(payload.iter().all(|&b| b == worker_id * 16 + (seq as u8)));
        }
    }

    // Reclaim worker 3 via convenience wrapper, then normally release workers 1 & 4.
    assert_eq!(pool.reclaim_owner_slots(3), 2);
    assert_eq!(pool.stats().active_slots, 4);
    for worker_id in [1u8, 4u8] {
        for &d in &worker_descs[(worker_id - 1) as usize] {
            assert!(pool.release(d).expect("release surviving slot"));
        }
    }
    assert_eq!(pool.stats().active_slots, 0);
    assert_eq!(pool.stats().reclaim_count, 4);
}

#[test]
fn test_sharded_channel_round_robin_and_fault_isolation() {
    let mut chan = ShmShardedChannel::<4>::new();
    assert_eq!(ShmShardedChannel::<4>::shard_count(), 4);
    assert_eq!(chan.active_mask(), 0);
    assert_eq!(
        chan.try_peek_round_robin().err(),
        Some(IpcError::EngineClosing)
    );

    for i in 0..4 {
        let ring = ShmRing::create_anonymous(IpcConfig {
            data_capacity: 1024,
            ..Default::default()
        })
        .expect("create shard ring");
        chan.attach_shard(i, ring).expect("attach_shard");
    }
    assert_eq!(chan.active_mask(), 0b1111);
    assert_eq!(chan.dead_mask(), 0);
    assert_eq!(chan.try_peek_round_robin().err(), Some(IpcError::Busy));

    // Fan-out across all 4 shards
    for i in 0..4u8 {
        let (idx, mut res) = chan.try_reserve_round_robin(4, 0).expect("reserve");
        assert_eq!(idx, i as usize);
        res.payload_mut().copy_from_slice(&[i, i + 1, i + 2, i + 3]);
        res.commit();
    }

    // Isolate crashed shard 1 without affecting shards 0, 2, 3
    chan.mark_shard_dead(1, PeerRole::Producer)
        .expect("mark_shard_dead");
    assert_eq!(chan.dead_mask(), 0b0010);

    let mut seen_shards = Vec::new();
    while let Ok((idx, fv)) = chan.try_peek_round_robin() {
        seen_shards.push(idx);
        assert_eq!(fv.payload()[0], idx as u8);
        fv.consume();
    }
    assert_eq!(seen_shards, vec![0, 2, 3]);

    // Recover shard 1 and verify it re-enters round-robin
    chan.recover_shard(1).expect("recover_shard");
    assert_eq!(chan.dead_mask(), 0);
    let mut hit_shard_1 = false;
    for _ in 0..4 {
        let (idx, mut res) = chan.try_reserve_round_robin(4, 0).expect("reserve");
        res.payload_mut().copy_from_slice(b"live");
        res.commit();
        if idx == 1 {
            hit_shard_1 = true;
        }
    }
    assert!(hit_shard_1, "recovered shard 1 must rejoin round-robin");

    // Closing one shard's consumer without mark_shard_dead must not stall healthy shards.
    chan.shard(0).expect("shard 0").close_consumer();
    let (next_idx, mut res) = chan
        .try_reserve_round_robin(4, 0)
        .expect("reserve skips closed shard 0");
    assert_ne!(next_idx, 0);
    res.payload_mut().copy_from_slice(b"skip");
    res.commit();
}

/// Cross-language C++/Python/Rust `ShmSlabPool` large-tensor interop echo harness.
///
/// Activated when `SLUICE_IPC_SLAB_INTEROP_UDS` is provided by the integration runner.
#[cfg(unix)]
#[test]
#[ignore = "invoked by cross-language C++/Python/Rust ShmSlabPool harness"]
fn test_cross_language_slab_interop_peer() {
    let uds_path = std::env::var("SLUICE_IPC_SLAB_INTEROP_UDS")
        .expect("SLUICE_IPC_SLAB_INTEROP_UDS must be set");
    let stream = UnixStream::connect(&uds_path).expect("connect interop UDS");
    let hs = recv_handshake(stream.as_raw_fd()).expect("recv_handshake");

    let ring_region = Arc::new(
        ShmRegion::from_fd(
            hs.req_shm_fd.expect("req_shm_fd").into_raw_fd(),
            hs.msg.req_region_bytes as usize,
            true,
        )
        .expect("map ring_region"),
    );
    let slab_region = Arc::new(
        ShmRegion::from_fd(
            hs.resp_shm_fd.expect("slab_shm_fd").into_raw_fd(),
            hs.msg.resp_region_bytes as usize,
            true,
        )
        .expect("map slab_region"),
    );
    let ring = ShmRing::attach(ring_region).expect("attach ring");
    let pool = ShmSlabPool::attach(slab_region).expect("attach slab");

    if let Ok(fv) = ring.try_peek() {
        let desc = ShmBufDesc::from_ne_bytes(fv.payload().try_into().unwrap());
        let data = pool.resolve(desc).expect("resolve tensor");
        assert!(!data.is_empty());
        let _ = pool.release(desc).expect("release tensor");
        fv.consume();
    };
}
