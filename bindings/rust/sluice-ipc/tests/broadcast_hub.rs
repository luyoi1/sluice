//! Integration tests for `ShmBroadcastHub<N>`:
//! 1-to-N zero-copy fan-out, `SkipBusy` slow-subscriber isolation with exact
//! refcount conservation, `AllOrNothing` atomic rollback, dead-subscriber
//! isolation/recovery, and validation guards.

use std::sync::Arc;

use sluice_ipc::{
    BroadcastPolicy, IpcConfig, IpcError, PeerRole, ShmBroadcastHub, ShmBufDesc, ShmRing,
    ShmSlabConfig, ShmSlabPool, BUF_DESC_FLAG_READ_ONLY, SHM_BUF_DESC_BYTES,
};

fn make_ring_pair(data_capacity: u64) -> (ShmRing, ShmRing) {
    let cfg = IpcConfig {
        data_capacity,
        ..Default::default()
    };
    let prod = ShmRing::create_anonymous(cfg).expect("create_anonymous ring");
    let cons = ShmRing::attach(Arc::clone(prod.region())).expect("attach ring");
    (prod, cons)
}

fn recv_desc(cons: &ShmRing) -> ShmBufDesc {
    let fv = cons.try_peek().expect("try_peek desc");
    assert_eq!(fv.payload().len(), SHM_BUF_DESC_BYTES);
    let raw: [u8; SHM_BUF_DESC_BYTES] = fv.payload().try_into().expect("24B");
    let desc = ShmBufDesc::from_ne_bytes(&raw);
    fv.consume();
    desc
}

#[test]
fn test_broadcast_hub_skip_busy_fanout_and_refcount_conservation() {
    let pool = ShmSlabPool::create_anonymous(ShmSlabConfig {
        pool_id: 101,
        slot_bytes: 4096,
        slot_count: 4,
        flags: 0,
    })
    .expect("slab pool");

    let mut hub: ShmBroadcastHub<4> = ShmBroadcastHub::new();
    assert_eq!(ShmBroadcastHub::<4>::subscriber_count(), 4);
    assert_eq!(hub.active_mask(), 0);
    assert_eq!(hub.dead_mask(), 0);

    let (p0, c0) = make_ring_pair(4096);
    let (p1, c1) = make_ring_pair(4096);
    let (p2, c2) = make_ring_pair(4096);

    hub.attach_subscriber(0, p0).expect("attach 0");
    hub.attach_subscriber(1, p1).expect("attach 1");
    hub.attach_subscriber(2, p2).expect("attach 2");
    assert_eq!(hub.active_mask(), 0b0111);
    assert!(hub.subscriber(0).is_some());
    assert!(hub.subscriber(3).is_none());

    // Allocate a tensor payload in the slab pool (refcount == 1).
    let mut lease = pool
        .try_alloc(PeerRole::Producer, 64, BUF_DESC_FLAG_READ_ONLY, 0)
        .expect("alloc");
    for (i, b) in lease.payload_mut().iter_mut().enumerate() {
        *b = (i as u8).wrapping_add(7);
    }
    let desc = lease.desc();

    // Broadcast to all 3 live subscribers -> adds +3 refcount (total 4).
    let res = hub
        .broadcast(&pool, desc, 0xAA, BroadcastPolicy::SkipBusy)
        .expect("broadcast");
    assert_eq!(res.delivered_count, 3);
    assert_eq!(res.dropped_busy_count, 0);
    assert_eq!(res.closed_count, 0);
    assert_eq!(res.delivered_mask, 0b0111);
    assert_eq!(res.dropped_busy_mask, 0);

    // Publisher drops its initial lease (refcount 4 -> 3; slot remains active).
    drop(lease);
    assert_eq!(pool.stats().active_slots, 1);

    // Each subscriber receives the 24B descriptor, resolves zero-copy payload, and releases.
    for (i, cons) in [&c0, &c1, &c2].iter().enumerate() {
        let rx_desc = recv_desc(cons);
        assert_eq!(rx_desc, desc);
        let view = pool.resolve(rx_desc).expect("resolve");
        assert_eq!(view.len(), 64);
        assert_eq!(view[0], 7);
        assert_eq!(view[63], 70);
        let freed = pool.release(rx_desc).expect("release");
        assert_eq!(freed, i == 2);
    }
    assert_eq!(pool.stats().active_slots, 0);
}

#[test]
fn test_broadcast_hub_skip_busy_vs_all_or_nothing_on_full_subscriber() {
    let pool = ShmSlabPool::create_anonymous(ShmSlabConfig {
        pool_id: 202,
        slot_bytes: 256,
        slot_count: 4,
        flags: 0,
    })
    .expect("slab pool");

    let mut hub: ShmBroadcastHub<3> = ShmBroadcastHub::new();
    let (p0, c0) = make_ring_pair(4096);
    let (p1, c1) = make_ring_pair(4096);
    let (p2, c2) = make_ring_pair(4096);
    hub.attach_subscriber(0, p0).expect("attach 0");
    hub.attach_subscriber(1, p1).expect("attach 1");
    hub.attach_subscriber(2, p2).expect("attach 2");

    // Fill subscriber 1's ring so it returns Busy.
    while let Ok(r) = hub.subscriber(1).unwrap().try_reserve(128, 0) {
        r.commit();
    }
    assert_eq!(
        hub.subscriber(1)
            .unwrap()
            .try_reserve(SHM_BUF_DESC_BYTES as u32, 0)
            .err(),
        Some(IpcError::Busy)
    );

    // 1. AllOrNothing: must fail with Busy, publish 0 frames, and leak 0 refcounts.
    let lease = pool
        .try_alloc(PeerRole::Producer, 32, 0, 0)
        .expect("alloc 1");
    let desc1 = lease.desc();
    assert_eq!(
        hub.broadcast(&pool, desc1, 0, BroadcastPolicy::AllOrNothing)
            .err(),
        Some(IpcError::Busy)
    );
    assert_eq!(c0.try_peek().err(), Some(IpcError::Busy));
    assert_eq!(c2.try_peek().err(), Some(IpcError::Busy));
    assert!(lease.release().expect("publisher release frees slot"));
    assert_eq!(pool.stats().active_slots, 0);

    // 2. SkipBusy: delivers to subscribers 0 and 2, skips busy subscriber 1,
    //    and conserves refcount exactly.
    let lease2 = pool
        .try_alloc(PeerRole::Producer, 32, 0, 0)
        .expect("alloc 2");
    let desc2 = lease2.desc();
    let res = hub
        .broadcast(&pool, desc2, 0, BroadcastPolicy::SkipBusy)
        .expect("skip busy");
    assert_eq!(res.delivered_count, 2);
    assert_eq!(res.dropped_busy_count, 1);
    assert_eq!(res.delivered_mask, 0b101);
    assert_eq!(res.dropped_busy_mask, 0b010);

    drop(lease2);
    assert_eq!(pool.stats().active_slots, 1);

    let d0 = recv_desc(&c0);
    let d2 = recv_desc(&c2);
    assert_eq!(d0, desc2);
    assert_eq!(d2, desc2);
    assert!(!pool.release(d0).expect("release 0"));
    assert!(pool.release(d2).expect("release 2 frees slot"));
    assert_eq!(pool.stats().active_slots, 0);

    // Drain c1 just to keep compiler happy about c1 usage.
    while let Ok(fv) = c1.try_peek() {
        fv.consume();
    }
}

#[test]
fn test_broadcast_hub_dead_isolation_recovery_detach_and_validation() {
    let pool = ShmSlabPool::create_anonymous(ShmSlabConfig {
        pool_id: 303,
        slot_bytes: 256,
        slot_count: 4,
        flags: 0,
    })
    .expect("slab pool");

    let mut hub: ShmBroadcastHub<2> = ShmBroadcastHub::new();

    // Out-of-range attach/detach/mark/recover -> InvalidArg.
    let (extra_p, _extra_c) = make_ring_pair(4096);
    assert_eq!(
        hub.attach_subscriber(2, extra_p).err(),
        Some(IpcError::InvalidArg)
    );
    assert_eq!(hub.detach_subscriber(2).err(), Some(IpcError::InvalidArg));
    assert_eq!(
        hub.mark_subscriber_dead(0, PeerRole::Consumer).err(),
        Some(IpcError::InvalidArg)
    );
    assert_eq!(hub.recover_subscriber(0).err(), Some(IpcError::InvalidArg));

    // Empty hub -> EngineClosing.
    let lease = pool.try_alloc(PeerRole::Producer, 16, 0, 0).expect("alloc");
    let desc = lease.desc();
    assert_eq!(
        hub.broadcast(&pool, desc, 0, BroadcastPolicy::SkipBusy)
            .err(),
        Some(IpcError::EngineClosing)
    );

    // Wrong pool_id or generation == 0 -> InvalidArg.
    let (p0, c0) = make_ring_pair(4096);
    let (p1, c1) = make_ring_pair(4096);
    hub.attach_subscriber(0, p0).expect("attach 0");
    hub.attach_subscriber(1, p1).expect("attach 1");

    let bad_pool_desc = ShmBufDesc {
        pool_id: 999,
        ..desc
    };
    assert_eq!(
        hub.broadcast(&pool, bad_pool_desc, 0, BroadcastPolicy::SkipBusy)
            .err(),
        Some(IpcError::InvalidArg)
    );
    let zero_gen_desc = ShmBufDesc {
        generation: 0,
        ..desc
    };
    assert_eq!(
        hub.broadcast(&pool, zero_gen_desc, 0, BroadcastPolicy::SkipBusy)
            .err(),
        Some(IpcError::InvalidArg)
    );

    // Isolate subscriber 1 as dead; broadcast delivers only to subscriber 0.
    hub.mark_subscriber_dead(1, PeerRole::Consumer)
        .expect("mark dead 1");
    assert_eq!(hub.dead_mask(), 0b10);
    let res = hub
        .broadcast(&pool, desc, 0, BroadcastPolicy::AllOrNothing)
        .expect("broadcast to live 0");
    assert_eq!(res.delivered_count, 1);
    assert_eq!(res.delivered_mask, 0b01);
    let d0 = recv_desc(&c0);
    assert!(!pool.release(d0).expect("release 0"));

    // Recover subscriber 1 via reset_epoch(); both subscribers now receive.
    hub.recover_subscriber(1).expect("recover 1");
    assert_eq!(hub.dead_mask(), 0);
    let res2 = hub
        .broadcast(&pool, desc, 0, BroadcastPolicy::AllOrNothing)
        .expect("broadcast to both");
    assert_eq!(res2.delivered_count, 2);
    assert_eq!(res2.delivered_mask, 0b11);
    let d0_2 = recv_desc(&c0);
    let d1_2 = recv_desc(&c1);
    assert!(!pool.release(d0_2).expect("release 0_2"));
    assert!(!pool.release(d1_2).expect("release 1_2"));

    // Detach subscriber 0; only subscriber 1 remains active.
    hub.detach_subscriber(0).expect("detach 0");
    assert_eq!(hub.active_mask(), 0b10);
    assert!(hub.subscriber(0).is_none());

    assert!(lease.release().expect("publisher final release"));
    assert_eq!(pool.stats().active_slots, 0);
}
