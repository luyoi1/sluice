//! Wire-protocol parity, SPSC ring wraparound, Linux futex Dekker wakeup,
//! Unix `SCM_RIGHTS` 48-byte handshake, Line 3 liveness/reset_epoch, and
//! cross-language interop harness tests for `sluice-ipc`.

#![cfg(unix)]

use std::os::unix::io::{AsRawFd, IntoRawFd};
use std::os::unix::net::UnixStream;
use std::sync::Arc;
use std::thread;
use std::time::Duration;

use sluice_ipc::{
    aligned_frame_total, monotonic_now_ns, recv_handshake, required_bytes, send_handshake,
    FrameHeader, HandshakeSendRequest, IpcConfig, IpcError, PeerLivenessProbe, PeerRole,
    ShmHandshakeMsg, ShmMode, ShmRegion, ShmRing, ShmRingHeader, FRAME_FLAG_SKIP_WRAP,
    HANDSHAKE_FLAG_LIVENESS, HANDSHAKE_FLAG_REQ_SHM, HANDSHAKE_FLAG_REQ_WAKE_FD,
    HANDSHAKE_FLAG_RESP_SHM, HANDSHAKE_MAGIC, HANDSHAKE_MSG_BYTES, HANDSHAKE_VERSION,
    IPC_HEADER_BYTES, LIVENESS_CONSUMER_DEAD, LIVENESS_CONSUMER_REGISTERED, LIVENESS_PRODUCER_DEAD,
    LIVENESS_PRODUCER_REGISTERED,
};

#[test]
fn test_wire_header_and_handshake_exact_sizes() {
    assert_eq!(core::mem::size_of::<ShmRingHeader>(), 256);
    assert_eq!(core::mem::align_of::<ShmRingHeader>(), 64);
    assert_eq!(core::mem::size_of::<FrameHeader>(), 8);
    assert_eq!(core::mem::size_of::<ShmHandshakeMsg>(), 48);

    assert_eq!(required_bytes(0), None);
    assert_eq!(required_bytes(32), None);
    assert_eq!(required_bytes(100), None);
    assert_eq!(required_bytes(64), Some(256 + 64));
    assert_eq!(required_bytes(65_536), Some(256 + 65_536));

    assert_eq!(aligned_frame_total(0), 8);
    assert_eq!(aligned_frame_total(1), 16);
    assert_eq!(aligned_frame_total(8), 16);
    assert_eq!(aligned_frame_total(9), 24);
}

#[test]
fn test_handshake_msg_roundtrip_and_validation() {
    let msg = ShmHandshakeMsg {
        magic: HANDSHAKE_MAGIC,
        version: HANDSHAKE_VERSION,
        msg_bytes: HANDSHAKE_MSG_BYTES,
        flags: HANDSHAKE_FLAG_REQ_SHM | HANDSHAKE_FLAG_RESP_SHM | HANDSHAKE_FLAG_LIVENESS,
        fd_count: 2,
        req_region_bytes: 65_792,
        resp_region_bytes: 65_792,
        sender_pid: 12345,
        reserved: 0,
    };
    assert!(msg.is_valid());
    let bytes = msg.to_ne_bytes();
    assert_eq!(bytes.len(), 48);
    let decoded = ShmHandshakeMsg::from_ne_bytes(&bytes);
    assert_eq!(decoded, msg);

    // Invalid magic
    let mut bad = msg;
    bad.magic = 0;
    assert!(!bad.is_valid());

    // Non-zero reserved
    let mut bad = msg;
    bad.reserved = 1;
    assert!(!bad.is_valid());

    // Mismatched fd_count vs popcount(flags & 0xF)
    let mut bad = msg;
    bad.fd_count = 1;
    assert!(!bad.is_valid());

    // Missing req_region_bytes when bit 0 is set
    let mut bad = msg;
    bad.req_region_bytes = 0;
    assert!(!bad.is_valid());

    // Unknown high flag bits [5..31] must be rejected fail-closed
    let mut bad = msg;
    bad.flags |= 1 << 5;
    assert!(!bad.is_valid());
}

#[test]
fn test_shm_ring_spsc_wraparound_and_flags() {
    let cfg = IpcConfig {
        data_capacity: 256,
        enable_shared_futex: true,
        enable_peer_liveness: true,
        enable_eventfd_wake: false,
    };
    let producer = ShmRing::create_anonymous(cfg).expect("create_anonymous");
    let consumer = ShmRing::attach(Arc::clone(producer.region())).expect("attach");

    assert_eq!(producer.capacity(), 256);
    assert_eq!(producer.max_payload_bytes(), 120);

    // Reject reserved skip flag in user_flags
    assert_eq!(
        producer.try_reserve(8, FRAME_FLAG_SKIP_WRAP).err(),
        Some(IpcError::InvalidArg)
    );
    // Reject payload exceeding capacity / 2 - 8
    assert_eq!(producer.try_reserve(121, 0).err(), Some(IpcError::InvalidArg));

    // Empty ring returns Busy
    assert_eq!(consumer.try_peek().err(), Some(IpcError::Busy));

    // Push & pop 500 variable-length frames to exercise multiple wraparounds
    for i in 0u32..500 {
        let len = (i % 97) as usize;
        let payload: Vec<u8> = (0..len).map(|b| ((i as usize + b) & 0xFF) as u8).collect();
        let user_flags = (i << 1) & !FRAME_FLAG_SKIP_WRAP;

        let mut res = producer
            .try_reserve(len as u32, user_flags)
            .expect("try_reserve");
        res.payload_mut().copy_from_slice(&payload);
        res.commit();

        let fv = consumer.try_peek().expect("try_peek");
        assert_eq!(fv.payload(), payload.as_slice());
        assert_eq!(fv.user_flags(), user_flags);
        fv.consume();
    }

    let st = consumer.stats();
    assert_eq!(st.frames_committed, 500);
    assert_eq!(st.frames_consumed, 500);
    assert_eq!(st.used_bytes, 0);
    assert_eq!(st.epoch, 1);

    // EOF semantics
    producer.close_producer();
    assert_eq!(consumer.try_peek().err(), Some(IpcError::EngineClosing));
}

#[test]
fn test_shm_ring_multithread_futex_wakeup() {
    let cfg = IpcConfig {
        data_capacity: 4096,
        enable_shared_futex: true,
        enable_peer_liveness: true,
        enable_eventfd_wake: false,
    };
    let producer = Arc::new(ShmRing::create_anonymous(cfg).expect("create"));
    let consumer = Arc::new(ShmRing::attach(Arc::clone(producer.region())).expect("attach"));

    let total_frames = 2_000u32;
    let p = Arc::clone(&producer);
    let prod_handle = thread::spawn(move || {
        for i in 0..total_frames {
            let msg = i.to_le_bytes();
            loop {
                match p.try_reserve(msg.len() as u32, 0) {
                    Ok(mut res) => {
                        res.payload_mut().copy_from_slice(&msg);
                        res.commit();
                        break;
                    }
                    Err(IpcError::Busy) => {
                        p.wait_writable(aligned_frame_total(msg.len() as u32), Duration::from_secs(2))
                            .expect("wait_writable");
                    }
                    Err(e) => panic!("unexpected reserve error: {e:?}"),
                }
            }
        }
        p.close_producer();
    });

    let mut received = 0u32;
    loop {
        match consumer.try_peek() {
            Ok(fv) => {
                let got = u32::from_le_bytes(fv.payload().try_into().unwrap());
                assert_eq!(got, received);
                fv.consume();
                received += 1;
            }
            Err(IpcError::Busy) => {
                consumer
                    .wait_readable(Duration::from_secs(2))
                    .expect("wait_readable");
            }
            Err(IpcError::EngineClosing) => break,
            Err(e) => panic!("unexpected peek error: {e:?}"),
        }
    }

    prod_handle.join().expect("producer join");
    assert_eq!(received, total_frames);
}

#[test]
fn test_line3_liveness_and_reset_epoch() {
    let ring = ShmRing::create_anonymous(IpcConfig::default()).expect("create");
    let pid = std::process::id();
    let now = monotonic_now_ns();

    ring.register_peer(PeerRole::Producer, pid);
    ring.register_peer(PeerRole::Consumer, pid);
    ring.touch_heartbeat(PeerRole::Producer, now);
    ring.touch_heartbeat(PeerRole::Consumer, now + 100);

    let st = ring.stats();
    assert_eq!(st.producer_pid, pid);
    assert_eq!(st.consumer_pid, pid);
    assert_eq!(st.producer_heartbeat_ns, now);
    assert_eq!(st.consumer_heartbeat_ns, now + 100);
    assert_eq!(
        st.liveness_flags & (LIVENESS_PRODUCER_REGISTERED | LIVENESS_CONSUMER_REGISTERED),
        LIVENESS_PRODUCER_REGISTERED | LIVENESS_CONSUMER_REGISTERED
    );
    assert_eq!(st.reset_gen, 0);
    assert_eq!(st.epoch, 1);

    // Self PID must probe alive
    let probe = PeerLivenessProbe::open(pid).expect("probe");
    assert!(probe.poll_alive());

    // Mark producer dead -> closes producer side and sets dead bit
    ring.mark_peer_dead(PeerRole::Producer);
    let st2 = ring.stats();
    assert!(st2.producer_closed);
    assert_ne!(st2.liveness_flags & LIVENESS_PRODUCER_DEAD, 0);
    assert_eq!(st2.liveness_flags & LIVENESS_CONSUMER_DEAD, 0);

    // Reset epoch clears closed flags and all Line 3 peer liveness state, and bumps epoch & reset_gen
    ring.reset_epoch();
    let st3 = ring.stats();
    assert!(!st3.producer_closed);
    assert!(!st3.consumer_closed);
    assert_eq!(st3.producer_pid, 0);
    assert_eq!(st3.consumer_pid, 0);
    assert_eq!(st3.producer_heartbeat_ns, 0);
    assert_eq!(st3.consumer_heartbeat_ns, 0);
    assert_eq!(st3.liveness_flags, 0);
    assert_eq!(st3.reset_gen, 1);
    assert_eq!(st3.epoch, 2);

    // Ring is immediately usable again after reset_epoch
    let mut res = ring.try_reserve(4, 0).expect("reserve after reset");
    res.payload_mut().copy_from_slice(b"ok!!");
    res.commit();
    let fv = ring.try_peek().expect("peek after reset");
    assert_eq!(fv.payload(), b"ok!!");
    fv.consume();
}

#[test]
fn test_scm_rights_handshake_end_to_end() {
    let (sock_a, sock_b) = UnixStream::pair().expect("UnixStream::pair");

    let cfg = IpcConfig {
        data_capacity: 4096,
        enable_shared_futex: true,
        enable_peer_liveness: true,
        enable_eventfd_wake: cfg!(target_os = "linux"),
    };
    let req_ring = ShmRing::create_anonymous(cfg).expect("req_ring");
    let resp_ring = ShmRing::create_anonymous(cfg).expect("resp_ring");

    #[cfg(target_os = "linux")]
    let wake_fd = Some(sluice_ipc::create_wake_eventfd().expect("eventfd"));
    #[cfg(not(target_os = "linux"))]
    let wake_fd: Option<std::os::unix::io::RawFd> = None;

    let send_req = HandshakeSendRequest {
        req_shm_fd: Some(req_ring.region().as_raw_fd()),
        req_region_bytes: req_ring.region().len() as u64,
        resp_shm_fd: Some(resp_ring.region().as_raw_fd()),
        resp_region_bytes: resp_ring.region().len() as u64,
        req_wake_fd: wake_fd,
        resp_wake_fd: None,
        enable_liveness: true,
        sender_pid: std::process::id(),
    };

    send_handshake(sock_a.as_raw_fd(), &send_req).expect("send_handshake");
    let payload = recv_handshake(sock_b.as_raw_fd()).expect("recv_handshake");

    assert_eq!(payload.msg.magic, HANDSHAKE_MAGIC);
    assert_eq!(payload.msg.req_region_bytes, req_ring.region().len() as u64);
    assert_eq!(payload.msg.resp_region_bytes, resp_ring.region().len() as u64);
    assert!(payload.req_shm_fd.is_some());
    assert!(payload.resp_shm_fd.is_some());
    #[cfg(target_os = "linux")]
    assert!(payload.req_wake_fd.is_some());

    // Attach to the received req_shm_fd and verify zero-copy frame exchange
    let peer_req_fd = payload.req_shm_fd.unwrap().into_raw_fd();
    let peer_region = Arc::new(
        ShmRegion::from_fd(peer_req_fd, payload.msg.req_region_bytes as usize, true)
            .expect("from_fd"),
    );
    let peer_ring = ShmRing::attach(peer_region).expect("peer attach");

    let mut res = req_ring.try_reserve(11, 0x20).expect("reserve");
    res.payload_mut().copy_from_slice(b"hello-world");
    res.commit();

    let fv = peer_ring.try_peek().expect("peer peek");
    assert_eq!(fv.payload(), b"hello-world");
    assert_eq!(fv.user_flags(), 0x20);
    fv.consume();

    #[cfg(target_os = "linux")]
    if let Some(fd) = wake_fd {
        unsafe {
            // Close our original eventfd; peer's OwnedFd closes its dup automatically.
            let _: std::os::unix::io::OwnedFd = std::os::unix::io::FromRawFd::from_raw_fd(fd);
        }
    }

    // Forged sender_pid must be rejected by SO_PEERCRED / LOCAL_PEERPID without leaking fds.
    #[cfg(any(target_os = "linux", target_os = "macos"))]
    {
        let forged_pid = std::process::id().wrapping_add(1).max(1);
        let forged_req = HandshakeSendRequest {
            req_shm_fd: Some(req_ring.region().as_raw_fd()),
            req_region_bytes: req_ring.region().len() as u64,
            resp_shm_fd: None,
            resp_region_bytes: 0,
            req_wake_fd: None,
            resp_wake_fd: None,
            enable_liveness: true,
            sender_pid: forged_pid,
        };
        send_handshake(sock_a.as_raw_fd(), &forged_req).expect("send forged handshake");
        assert_eq!(
            recv_handshake(sock_b.as_raw_fd()).err(),
            Some(IpcError::Internal)
        );
    }
}

#[test]
fn test_active_reservation_and_view_guard_and_negative_pid() {
    assert!(PeerLivenessProbe::open(0).is_none());
    assert!(PeerLivenessProbe::open(u32::MAX).is_none());
    assert!(PeerLivenessProbe::open((i32::MAX as u32) + 1).is_none());

    let ring = ShmRing::create_anonymous(IpcConfig::default()).expect("create");
    let mut r1 = ring.try_reserve(8, 0).expect("first reserve");
    // Second concurrent/nested try_reserve while r1 is alive must return Busy (prevents &mut aliasing).
    assert_eq!(ring.try_reserve(8, 0).err(), Some(IpcError::Busy));
    r1.payload_mut().copy_from_slice(b"12345678");
    drop(r1); // Aborting reservation releases the guard.

    let mut r2 = ring.try_reserve(8, 0).expect("reserve after drop");
    r2.payload_mut().copy_from_slice(b"abcdefgh");
    r2.commit();

    let fv1 = ring.try_peek().expect("first peek");
    // Second concurrent/nested try_peek while fv1 is alive must return Busy.
    assert_eq!(ring.try_peek().err(), Some(IpcError::Busy));
    assert_eq!(fv1.payload(), b"abcdefgh");
    drop(fv1); // Dropping without consume releases the guard without advancing read_pos.

    let fv2 = ring.try_peek().expect("peek after drop");
    assert_eq!(fv2.payload(), b"abcdefgh");
    fv2.consume();
}

#[test]
fn test_named_shm_open_and_unlink() {
    let name = format!("/slc_rs_test_{}", std::process::id());
    let _ = ShmRegion::unlink_named(&name);
    let bytes = (IPC_HEADER_BYTES as usize) + 4096;
    let r1 = Arc::new(ShmRegion::open_named(&name, bytes, ShmMode::CreateExclusive).expect("create"));
    // Second CreateExclusive must fail with Busy
    assert_eq!(
        ShmRegion::open_named(&name, bytes, ShmMode::CreateExclusive).err(),
        Some(IpcError::Busy)
    );
    let ring1 = ShmRing::init(r1, IpcConfig {
        data_capacity: 4096,
        ..Default::default()
    })
    .expect("init");
    let r2 = Arc::new(ShmRegion::open_named(&name, bytes, ShmMode::OpenExisting).expect("open"));
    let ring2 = ShmRing::attach(r2).expect("attach");

    let mut res = ring1.try_reserve(5, 0).expect("reserve");
    res.payload_mut().copy_from_slice(b"named");
    res.commit();
    let fv = ring2.try_peek().expect("peek");
    assert_eq!(fv.payload(), b"named");
    fv.consume();

    ShmRegion::unlink_named(&name).expect("unlink");
}

#[cfg(feature = "tokio")]
#[tokio::test]
async fn test_tokio_async_shm_ring_with_eventfd() {
    let cfg = IpcConfig {
        data_capacity: 4096,
        enable_shared_futex: true,
        enable_peer_liveness: true,
        enable_eventfd_wake: cfg!(target_os = "linux"),
    };
    let prod_ring = ShmRing::create_anonymous(cfg).expect("create");
    let cons_ring = ShmRing::attach(Arc::clone(prod_ring.region())).expect("attach");

    #[cfg(target_os = "linux")]
    let (async_prod, async_cons) = {
        let efd = sluice_ipc::create_wake_eventfd().expect("eventfd");
        prod_ring.set_wake_fds(Some(efd), None);
        let ap = sluice_ipc::AsyncShmRing::new(prod_ring);
        let ac = sluice_ipc::AsyncShmRing::with_wake_fds(cons_ring, efd, None, true)
            .expect("with_wake_fds");
        (ap, ac)
    };
    #[cfg(not(target_os = "linux"))]
    let (async_prod, async_cons) = (
        sluice_ipc::AsyncShmRing::new(prod_ring),
        sluice_ipc::AsyncShmRing::new(cons_ring),
    );

    let sender = tokio::spawn(async move {
        for i in 0u32..64 {
            async_prod
                .send_frame(&i.to_le_bytes(), i << 1)
                .await
                .expect("send_frame");
        }
        async_prod.inner().close_producer();
    });

    let mut count = 0u32;
    loop {
        match async_cons.recv_frame().await {
            Ok((data, flags)) => {
                assert_eq!(u32::from_le_bytes(data.try_into().unwrap()), count);
                assert_eq!(flags, count << 1);
                count += 1;
            }
            Err(IpcError::EngineClosing) => break,
            Err(e) => panic!("unexpected recv_frame error: {e:?}"),
        }
    }
    sender.await.expect("sender task");
    assert_eq!(count, 64);
}

#[cfg(all(target_os = "linux", feature = "tokio"))]
#[tokio::test]
async fn test_tokio_async_shm_ring_into_inner_detaches_owned_wake_fd() {
    let cfg = IpcConfig {
        data_capacity: 4096,
        enable_shared_futex: true,
        enable_peer_liveness: true,
        enable_eventfd_wake: true,
    };
    let ring = ShmRing::create_anonymous(cfg).expect("create");
    let efd = sluice_ipc::create_wake_eventfd().expect("eventfd");
    let async_ring = sluice_ipc::AsyncShmRing::with_wake_fds(ring, efd, Some(efd), true)
        .expect("with_wake_fds");
    assert_eq!(async_ring.inner().wake_fds(), (Some(efd), Some(efd)));

    // Dropping AsyncShmRing via into_inner() closes owned `efd` and MUST detach
    // both matching wake_write_fd and wake_read_fd on the returned ShmRing.
    let detached = async_ring.into_inner();
    assert_eq!(detached.wake_fds(), (None, None));
    detached.close_producer();
}

/// Cross-language C++/Python/Rust IPC interop echo harness.
///
/// Activated by the integration runner when `SLUICE_IPC_INTEROP_UDS` is set:
/// connects to the peer's Unix domain socket, receives the 48-byte `ShmHandshakeMsg`
/// (`req_shm_fd` + `resp_shm_fd`), echoes every frame from `req_ring` to `resp_ring`,
/// and closes `resp_ring` upon `req_ring` EOF.
#[test]
#[ignore = "invoked by cross-language C++/Python/Rust IPC harness with SLUICE_IPC_INTEROP_UDS"]
fn test_cross_language_interop_echo_peer() {
    let uds_path = std::env::var("SLUICE_IPC_INTEROP_UDS")
        .expect("SLUICE_IPC_INTEROP_UDS must be set for interop test");
    let stream = UnixStream::connect(&uds_path).expect("connect interop UDS");
    let hs = recv_handshake(stream.as_raw_fd()).expect("recv_handshake from peer");

    assert_ne!(hs.msg.flags & HANDSHAKE_FLAG_REQ_SHM, 0);
    assert_ne!(hs.msg.flags & HANDSHAKE_FLAG_RESP_SHM, 0);
    let _has_wake = (hs.msg.flags & HANDSHAKE_FLAG_REQ_WAKE_FD) != 0;

    let req_region = Arc::new(
        ShmRegion::from_fd(
            hs.req_shm_fd.expect("req_shm_fd").into_raw_fd(),
            hs.msg.req_region_bytes as usize,
            true,
        )
        .expect("map req_region"),
    );
    let resp_region = Arc::new(
        ShmRegion::from_fd(
            hs.resp_shm_fd.expect("resp_shm_fd").into_raw_fd(),
            hs.msg.resp_region_bytes as usize,
            true,
        )
        .expect("map resp_region"),
    );

    let req_ring = ShmRing::attach(req_region).expect("attach req_ring");
    let resp_ring = ShmRing::attach(resp_region).expect("attach resp_ring");

    loop {
        match req_ring.try_peek() {
            Ok(fv) => {
                let len = fv.len() as u32;
                let flags = fv.user_flags();
                loop {
                    match resp_ring.try_reserve(len, flags) {
                        Ok(mut res) => {
                            res.payload_mut().copy_from_slice(fv.payload());
                            res.commit();
                            break;
                        }
                        Err(IpcError::Busy) => {
                            resp_ring
                                .wait_writable(aligned_frame_total(len), Duration::from_secs(5))
                                .expect("wait_writable");
                        }
                        Err(e) => panic!("resp try_reserve failed: {e:?}"),
                    }
                }
                fv.consume();
            }
            Err(IpcError::Busy) => {
                req_ring
                    .wait_readable(Duration::from_secs(5))
                    .expect("wait_readable");
            }
            Err(IpcError::EngineClosing) => break,
            Err(e) => panic!("req try_peek failed: {e:?}"),
        }
    }
    resp_ring.close_producer();
}
