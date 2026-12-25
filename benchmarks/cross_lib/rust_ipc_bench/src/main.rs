//! Pure-Rust cross-process `sluice-ipc` ShmRing throughput & ping-pong RTT benchmark.
//! Zero third-party dependencies; spawns child worker process via `std::process::Command`.

use sluice_ipc::{
    monotonic_now_ns, required_bytes, IpcConfig, ShmMode, ShmRegion, ShmRing,
};
use std::env;
use std::process::{Command, Stdio};
use std::sync::Arc;

fn child_stream_consumer(shm_name: &str, cap: u64, frames: u32) {
    let reg_bytes = required_bytes(cap).expect("required_bytes") as usize;
    let reg = Arc::new(
        ShmRegion::open_named(shm_name, reg_bytes, ShmMode::OpenExisting).expect("open_named"),
    );
    let cons = ShmRing::attach(reg).expect("attach");
    let mut got = 0u32;
    while got < frames {
        if let Ok(fv) = cons.try_peek() {
            fv.consume();
            got += 1;
        }
    }
}

fn child_rtt_pong(ab_name: &str, ba_name: &str, cap: u64, payload_bytes: u32, iters: u32) {
    let reg_bytes = required_bytes(cap).expect("required_bytes") as usize;
    let reg_ab = Arc::new(
        ShmRegion::open_named(ab_name, reg_bytes, ShmMode::OpenExisting).expect("open_named ab"),
    );
    let reg_ba = Arc::new(
        ShmRegion::open_named(ba_name, reg_bytes, ShmMode::OpenExisting).expect("open_named ba"),
    );
    let ab_cons = ShmRing::attach(reg_ab).expect("attach ab");
    let ba_prod = ShmRing::attach(reg_ba).expect("attach ba");
    for _ in 0..iters {
        loop {
            if let Ok(fv) = ab_cons.try_peek() {
                fv.consume();
                break;
            }
        }
        loop {
            if let Ok(res) = ba_prod.try_reserve(payload_bytes, 0) {
                res.commit();
                break;
            }
        }
    }
}

struct StreamOut {
    payload_bytes: u32,
    frames: u32,
    elapsed_ms: f64,
    mops: f64,
    gib_s: f64,
}

fn bench_stream(exe: &std::path::Path, pid: u32, tag: u32, payload_bytes: u32, frames: u32) -> StreamOut {
    let cap: u64 = 1u64 << 20;
    let reg_bytes = required_bytes(cap).expect("required_bytes") as usize;
    let name = format!("/sluice_rib_s_{pid}_{tag}");
    let _ = ShmRegion::unlink_named(&name);
    let reg = Arc::new(
        ShmRegion::open_named(&name, reg_bytes, ShmMode::CreateExclusive).expect("create_excl"),
    );
    let mut cfg = IpcConfig::default();
    cfg.data_capacity = cap;
    let prod = ShmRing::init(reg, cfg).expect("init");

    let mut child = Command::new(exe)
        .args([
            "--child-stream",
            &name,
            &cap.to_string(),
            &frames.to_string(),
        ])
        .stdout(Stdio::null())
        .spawn()
        .expect("spawn child_stream");

    let t0 = monotonic_now_ns();
    for i in 0..frames {
        loop {
            if let Ok(mut res) = prod.try_reserve(payload_bytes, 0) {
                let buf = res.payload_mut();
                if buf.len() >= 8 {
                    buf[..8].copy_from_slice(&(i as u64).to_le_bytes());
                }
                res.commit();
                break;
            }
        }
    }
    let st = child.wait().expect("wait child_stream");
    assert!(st.success(), "child_stream exited with {st}");
    let t1 = monotonic_now_ns();
    let _ = ShmRegion::unlink_named(&name);

    let secs = ((t1.saturating_sub(t0)) as f64 / 1e9).max(1e-9);
    let mops = (frames as f64) / secs / 1e6;
    let gib_s = ((frames as f64) * (payload_bytes as f64)) / secs / (1024.0 * 1024.0 * 1024.0);
    StreamOut {
        payload_bytes,
        frames,
        elapsed_ms: secs * 1000.0,
        mops,
        gib_s,
    }
}

struct RttOut {
    payload_bytes: u32,
    iters: u32,
    p50_ns: f64,
    p99_ns: f64,
    p999_ns: f64,
}

fn bench_rtt(exe: &std::path::Path, pid: u32, tag: u32, payload_bytes: u32, iters: u32) -> RttOut {
    let cap: u64 = 262_144;
    let reg_bytes = required_bytes(cap).expect("required_bytes") as usize;
    let ab_name = format!("/sluice_rib_ab_{pid}_{tag}");
    let ba_name = format!("/sluice_rib_ba_{pid}_{tag}");
    let _ = ShmRegion::unlink_named(&ab_name);
    let _ = ShmRegion::unlink_named(&ba_name);

    let reg_ab = Arc::new(
        ShmRegion::open_named(&ab_name, reg_bytes, ShmMode::CreateExclusive).expect("create ab"),
    );
    let reg_ba = Arc::new(
        ShmRegion::open_named(&ba_name, reg_bytes, ShmMode::CreateExclusive).expect("create ba"),
    );
    let mut cfg = IpcConfig::default();
    cfg.data_capacity = cap;
    let ab_prod = ShmRing::init(reg_ab, cfg).expect("init ab");
    let _ba_init = ShmRing::init(Arc::clone(&reg_ba), cfg).expect("init ba");
    let ba_cons = ShmRing::attach(reg_ba).expect("attach ba");

    let mut child = Command::new(exe)
        .args([
            "--child-rtt",
            &ab_name,
            &ba_name,
            &cap.to_string(),
            &payload_bytes.to_string(),
            &iters.to_string(),
        ])
        .stdout(Stdio::null())
        .spawn()
        .expect("spawn child_rtt");

    let mut rtts = Vec::with_capacity(iters as usize);
    for _ in 0..iters {
        let t0 = monotonic_now_ns();
        loop {
            if let Ok(res) = ab_prod.try_reserve(payload_bytes, 0) {
                res.commit();
                break;
            }
        }
        loop {
            if let Ok(fv) = ba_cons.try_peek() {
                fv.consume();
                break;
            }
        }
        let t1 = monotonic_now_ns();
        rtts.push(t1.saturating_sub(t0));
    }

    let st = child.wait().expect("wait child_rtt");
    assert!(st.success(), "child_rtt exited with {st}");
    let _ = ShmRegion::unlink_named(&ab_name);
    let _ = ShmRegion::unlink_named(&ba_name);

    rtts.sort_unstable();
    let n = rtts.len();
    RttOut {
        payload_bytes,
        iters,
        p50_ns: rtts[n / 2] as f64,
        p99_ns: rtts[(n * 99) / 100] as f64,
        p999_ns: rtts[(n * 999) / 1000] as f64,
    }
}

fn main() {
    let args: Vec<String> = env::args().collect();
    if args.get(1).map(String::as_str) == Some("--child-stream") {
        let name = &args[2];
        let cap: u64 = args[3].parse().expect("cap");
        let frames: u32 = args[4].parse().expect("frames");
        child_stream_consumer(name, cap, frames);
        return;
    }
    if args.get(1).map(String::as_str) == Some("--child-rtt") {
        let ab = &args[2];
        let ba = &args[3];
        let cap: u64 = args[4].parse().expect("cap");
        let payload: u32 = args[5].parse().expect("payload");
        let iters: u32 = args[6].parse().expect("iters");
        child_rtt_pong(ab, ba, cap, payload, iters);
        return;
    }

    let smoke = args.iter().any(|a| a == "--smoke");
    let exe = env::current_exe().expect("current_exe");
    let pid = std::process::id();

    let n64 = if smoke { 10_000 } else { 200_000 };
    let n4k = if smoke { 2_000 } else { 50_000 };
    let n64k = if smoke { 500 } else { 10_000 };
    let rtt64 = if smoke { 1_000 } else { 20_000 };
    let rtt4k = if smoke { 500 } else { 10_000 };

    let streams = [
        bench_stream(&exe, pid, 1, 64, n64),
        bench_stream(&exe, pid, 2, 4096, n4k),
        bench_stream(&exe, pid, 3, 65536, n64k),
    ];
    let rtts = [
        bench_rtt(&exe, pid, 1, 64, rtt64),
        bench_rtt(&exe, pid, 2, 4096, rtt4k),
    ];

    print!("{{\"transport\":\"sluice_shm_ring_rust\",\"smoke\":{smoke},\"all_ok\":true,\"stream\":[");
    for (i, s) in streams.iter().enumerate() {
        if i > 0 {
            print!(",");
        }
        print!(
            "{{\"transport\":\"sluice_shm_ring_rust\",\"payload_bytes\":{},\"frames\":{},\"elapsed_ms\":{:.3},\"mops\":{:.4},\"gib_s\":{:.3},\"ok\":true}}",
            s.payload_bytes, s.frames, s.elapsed_ms, s.mops, s.gib_s
        );
    }
    print!("],\"rtt\":[");
    for (i, r) in rtts.iter().enumerate() {
        if i > 0 {
            print!(",");
        }
        print!(
            "{{\"transport\":\"sluice_shm_ring_rust\",\"payload_bytes\":{},\"iters\":{},\"p50_ns\":{:.1},\"p99_ns\":{:.1},\"p999_ns\":{:.1},\"ok\":true}}",
            r.payload_bytes, r.iters, r.p50_ns, r.p99_ns, r.p999_ns
        );
    }
    println!("]}}");
}
