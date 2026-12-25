//! `SLUICE_1.10` Rust integration tests:
//! - `SLC_ABI_VERSION_1_10`
//! - `EngineOptions::trace_overwrite_oldest` & `SLC_TRACE_DRAIN_FLAG_OVERWRITTEN`
//! - `ByteGate::release_batch` & `TokenLane::release_permit_batch` (including cross-handle rejection)
//! - Zero-heap `OrderedCommitterRaw` & `BatchScratch`

use sluice::{
    abi_version, BatchScratch, ByteGate, CommitterOptions, Engine, EngineOptions, GateOptions,
    LaneClass, LaneOptions, OrderedCommitterRaw, OwnedLease, OwnedPermit, TokenLane,
    SLC_ABI_VERSION_1_10, SLC_TRACE_DRAIN_FLAG_OVERWRITTEN, SLC_TRACE_MASK_ALL,
};

#[test]
fn test_v130_abi_and_trace_overwrite_oldest() {
    assert_eq!(abi_version(), SLC_ABI_VERSION_1_10);

    // Overwrite-oldest with trace_ring_capacity == 0 must be rejected with SLC_ERR_INVALID_ARG.
    let bad = Engine::new(EngineOptions {
        compute_threads: 1,
        trace_ring_capacity: 0,
        trace_overwrite_oldest: true,
        ..Default::default()
    });
    assert!(bad.is_err());

    let eng = Engine::new(EngineOptions {
        compute_threads: 1,
        trace_ring_capacity: 64,
        trace_init_mask: SLC_TRACE_MASK_ALL,
        trace_overwrite_oldest: true,
        ..Default::default()
    })
    .expect("engine with overwrite_oldest");

    let gate = ByteGate::new(&eng, GateOptions::new(4096)).expect("gate");
    // Generate > 64 trace events to force overwrite-oldest wraparound.
    for i in 0u32..100 {
        let l = gate
            .try_acquire(16, LaneClass::Fast, i)
            .expect("try_acquire")
            .expect("granted");
        drop(l);
    }

    let drain = eng.drain_trace(64).expect("drain_trace");
    assert!(!drain.events.is_empty());
    assert_ne!(
        drain.flags & SLC_TRACE_DRAIN_FLAG_OVERWRITTEN,
        0,
        "expected SLC_TRACE_DRAIN_FLAG_OVERWRITTEN when ring wrapped"
    );

    drop(gate);
    eng.close(2_000).expect("close engine");
}

#[test]
fn test_v130_gate_and_lane_release_batch() {
    let eng = Engine::new(EngineOptions {
        compute_threads: 1,
        ..Default::default()
    })
    .expect("engine");

    let gate1 = ByteGate::new(&eng, GateOptions::new(4096)).expect("gate1");
    let gate2 = ByteGate::new(&eng, GateOptions::new(4096)).expect("gate2");

    let mut leases: Vec<OwnedLease> = (0..16)
        .map(|i| {
            gate1
                .try_acquire_owned(64, LaneClass::Fast, i)
                .expect("acquire")
                .expect("granted")
        })
        .collect();
    assert_eq!(gate1.stats().expect("stats").used_bytes, 1024);

    // Cross-gate batch must be rejected without releasing any lease.
    let (n_bad, res_bad) = gate2.release_batch(&mut leases);
    assert_eq!(n_bad, 0);
    assert!(res_bad.is_err());
    assert_eq!(leases.len(), 16);
    assert_eq!(gate1.stats().expect("stats").used_bytes, 1024);

    // Valid batch release consumes all 16 leases in one lock acquisition.
    let (n_ok, res_ok) = gate1.release_batch(&mut leases);
    assert_eq!(n_ok, 16);
    res_ok.expect("release_batch ok");
    assert!(leases.is_empty());
    assert_eq!(gate1.stats().expect("stats").used_bytes, 0);

    let lane1 = TokenLane::with_options(&eng, LaneOptions::new(8)).expect("lane1");
    let lane2 = TokenLane::with_options(&eng, LaneOptions::new(8)).expect("lane2");
    let mut permits: Vec<OwnedPermit> = (0..8)
        .map(|i| {
            lane1
                .try_acquire_permit_owned(LaneClass::Fast, i)
                .expect("acquire permit")
                .expect("granted")
        })
        .collect();
    assert_eq!(lane1.stats().expect("stats").active_permits, 8);

    let (pn_bad, pres_bad) = lane2.release_permit_batch(&mut permits);
    assert_eq!(pn_bad, 0);
    assert!(pres_bad.is_err());
    assert_eq!(permits.len(), 8);

    let (pn_ok, pres_ok) = lane1.release_permit_batch(&mut permits);
    assert_eq!(pn_ok, 8);
    pres_ok.expect("release_permit_batch ok");
    assert!(permits.is_empty());
    assert_eq!(lane1.stats().expect("stats").active_permits, 0);

    drop(lane2);
    drop(lane1);
    drop(gate2);
    drop(gate1);
    eng.close(2_000).expect("close engine");
}

#[test]
fn test_v130_ordered_committer_raw_zero_heap() {
    let eng = Engine::new(EngineOptions {
        compute_threads: 1,
        ..Default::default()
    })
    .expect("engine");

    let mut comm = OrderedCommitterRaw::new_manual_pull(&eng, CommitterOptions::new(6, 8))
        .expect("committer_raw");
    let mut scratch = BatchScratch::with_capacity(8);
    let mut out = Vec::with_capacity(8);

    // Out-of-order batch submission + single try_submit
    let (n, res) = comm.complete_batch(&[(2, 200), (1, 100), (4, 400)], &mut scratch);
    assert_eq!(n, 3);
    res.expect("complete_batch");
    comm.try_submit(0, 0).expect("submit 0");
    comm.try_submit(3, 300).expect("submit 3");
    comm.try_submit(5, 500).expect("submit 5");

    let drained = comm.drain_ready_into(16, &mut out).expect("drain");
    assert_eq!(drained, 6);
    assert_eq!(
        out,
        vec![(0, 0), (1, 100), (2, 200), (3, 300), (4, 400), (5, 500)]
    );

    drop(comm);
    eng.close(2_000).expect("close engine");
}
