//! Zero-dependency Rust FFI throughput & latency benchmark for Sluice (`SLUICE_1.9`).
//!
//! Run with:
//! `cargo run --release --features tokio --example rust_ffi_bench`

use std::sync::atomic::{AtomicUsize, Ordering};
use std::sync::Arc;
use std::thread;
use std::time::{Duration, Instant};

use sluice::tokio_cq::TokioCqDriver;
use sluice::*;

fn percentile_us(samples_ns: &mut [u64], pct: f64) -> f64 {
    if samples_ns.is_empty() {
        return 0.0;
    }
    samples_ns.sort_unstable();
    let idx = (((samples_ns.len() - 1) as f64) * pct).round() as usize;
    (samples_ns[idx.min(samples_ns.len() - 1)] as f64) / 1_000.0
}

fn bench_byte_gate_try_acquire(eng: &Engine) {
    let gate = ByteGate::new(eng, GateOptions::new(64 * 1024 * 1024)).unwrap();

    // 1a. Single-threaded ByteGate::try_acquire + drop
    const ST_ITERS: usize = 500_000;
    let t0 = Instant::now();
    for i in 0..ST_ITERS {
        let lease = gate
            .try_acquire(64, LaneClass::Fast, i as u32)
            .unwrap()
            .unwrap();
        drop(lease);
    }
    let dt = t0.elapsed().as_secs_f64();
    let mops = (ST_ITERS as f64) / dt / 1e6;
    println!(
        "[bench] ByteGate::try_acquire (1T):   {:>8} ops in {:>6.3}s  => {:>6.3} Mops/s",
        ST_ITERS, dt, mops
    );

    // 1b. Multi-threaded (4T) ByteGate::try_acquire + drop
    const THREADS: usize = 4;
    const PER_THREAD: usize = 200_000;
    let t0 = Instant::now();
    let mut handles = Vec::with_capacity(THREADS);
    for tid in 0..THREADS {
        let g = gate.clone();
        handles.push(thread::spawn(move || {
            for i in 0..PER_THREAD {
                let ord = ((tid * PER_THREAD) + i) as u32;
                let lease = loop {
                    if let Some(l) = g.try_acquire(64, LaneClass::Fast, ord).unwrap() {
                        break l;
                    }
                    core::hint::spin_loop();
                };
                drop(lease);
            }
        }));
    }
    for h in handles {
        h.join().unwrap();
    }
    let dt = t0.elapsed().as_secs_f64();
    let total = THREADS * PER_THREAD;
    let mops = (total as f64) / dt / 1e6;
    println!(
        "[bench] ByteGate::try_acquire (4T):   {:>8} ops in {:>6.3}s  => {:>6.3} Mops/s",
        total, dt, mops
    );
}

fn bench_engine_post_vs_post_batch(eng: &Engine) {
    const TOTAL_TASKS: usize = 100_000;
    const BATCH_SIZE: usize = 64;

    // 2a. Individual Engine::post
    let done = Arc::new(AtomicUsize::new(0));
    let t0 = Instant::now();
    for _ in 0..TOTAL_TASKS {
        let c = Arc::clone(&done);
        eng.post(Priority::P1Compute, LaneClass::Fast, move || {
            c.fetch_add(1, Ordering::Relaxed);
        })
        .unwrap();
    }
    while done.load(Ordering::Relaxed) < TOTAL_TASKS {
        thread::yield_now();
    }
    let dt_single = t0.elapsed().as_secs_f64();
    let mops_single = (TOTAL_TASKS as f64) / dt_single / 1e6;
    println!(
        "[bench] Engine::post (1-by-1):        {:>8} ops in {:>6.3}s  => {:>6.3} Mops/s",
        TOTAL_TASKS, dt_single, mops_single
    );

    // 2b. Batched Engine::post_batch (batch = 64)
    let done_b = Arc::new(AtomicUsize::new(0));
    let t0 = Instant::now();
    let mut remaining = TOTAL_TASKS;
    while remaining > 0 {
        let n = remaining.min(BATCH_SIZE);
        let mut batch = Vec::with_capacity(n);
        for _ in 0..n {
            let c = Arc::clone(&done_b);
            batch.push((Priority::P1Compute, LaneClass::Fast, move || {
                c.fetch_add(1, Ordering::Relaxed);
            }));
        }
        let (submitted, res) = eng.post_batch(batch);
        res.unwrap();
        assert_eq!(submitted, n);
        remaining -= n;
    }
    while done_b.load(Ordering::Relaxed) < TOTAL_TASKS {
        thread::yield_now();
    }
    let dt_batch = t0.elapsed().as_secs_f64();
    let mops_batch = (TOTAL_TASKS as f64) / dt_batch / 1e6;
    println!(
        "[bench] Engine::post_batch (b=64):    {:>8} ops in {:>6.3}s  => {:>6.3} Mops/s ({:.2}x)",
        TOTAL_TASKS,
        dt_batch,
        mops_batch,
        mops_batch / mops_single
    );
}

fn bench_committer_submit_vs_complete_batch(eng: &Engine) {
    const TOTAL_ITEMS: u64 = 100_000;
    const WINDOW: u32 = 256;
    const BATCH: u64 = 64;

    // 3a. Individual OrderedCommitter::try_submit + drain_ready
    let mut comm1 = OrderedCommitter::<u64>::new_manual_pull(eng, TOTAL_ITEMS, WINDOW).unwrap();
    let t0 = Instant::now();
    let mut next = 0u64;
    while next < TOTAL_ITEMS {
        let end = (next + BATCH).min(TOTAL_ITEMS);
        for ord in next..end {
            comm1.try_submit(ord, Box::new(ord)).unwrap();
        }
        let pulled = comm1.drain_ready(BATCH as u32).unwrap();
        assert_eq!(pulled.len() as u64, end - next);
        next = end;
    }
    let dt1 = t0.elapsed().as_secs_f64();
    let mops1 = (TOTAL_ITEMS as f64) / dt1 / 1e6;
    println!(
        "[bench] Committer::try_submit:        {:>8} ops in {:>6.3}s  => {:>6.3} Mops/s",
        TOTAL_ITEMS, dt1, mops1
    );

    // 3b. Batched OrderedCommitter::complete_batch (batch = 64) + drain_ready
    let mut comm2 = OrderedCommitter::<u64>::new_manual_pull(eng, TOTAL_ITEMS, WINDOW).unwrap();
    let mut batch_buf: Vec<(u64, Box<u64>)> = Vec::with_capacity(BATCH as usize);
    let t0 = Instant::now();
    let mut next = 0u64;
    while next < TOTAL_ITEMS {
        let end = (next + BATCH).min(TOTAL_ITEMS);
        batch_buf.clear();
        for ord in next..end {
            batch_buf.push((ord, Box::new(ord)));
        }
        let (submitted, res) = comm2.complete_batch(&mut batch_buf);
        res.unwrap();
        assert_eq!(submitted as u64, end - next);
        let pulled = comm2.drain_ready(BATCH as u32).unwrap();
        assert_eq!(pulled.len() as u64, end - next);
        next = end;
    }
    let dt2 = t0.elapsed().as_secs_f64();
    let mops2 = (TOTAL_ITEMS as f64) / dt2 / 1e6;
    println!(
        "[bench] Committer::complete_batch:    {:>8} ops in {:>6.3}s  => {:>6.3} Mops/s ({:.2}x)",
        TOTAL_ITEMS,
        dt2,
        mops2,
        mops2 / mops1
    );
}

async fn bench_tokio_driver_e2e_latency(eng: &Engine) {
    let driver = TokioCqDriver::new(128).unwrap();
    let gate = ByteGate::new(eng, GateOptions::new(1024)).unwrap();

    // 4a. TokioCqDriver::acquire_lease contended wakeup latency
    const GATE_SAMPLES: usize = 2_000;
    let mut gate_lat_ns = Vec::with_capacity(GATE_SAMPLES);
    for i in 0..GATE_SAMPLES {
        let blocker = gate.acquire_sync(1024, LaneClass::Fast, i as u32).unwrap();
        let fut = driver.acquire_lease(&gate, 512, LaneClass::Fast, i as u32);
        let mut fut = Box::pin(fut);
        // Poll once to arm on CQ.
        let t_release = {
            let g = gate.clone();
            let tok = blocker.into_raw();
            let t0 = Instant::now();
            tokio::select! {
                biased;
                res = &mut fut => {
                    let _ = res.unwrap();
                    t0
                }
                _ = async {
                    tokio::task::yield_now().await;
                    unsafe {
                        let _ = sluice_sys::slc_gate_release(g.raw(), tok);
                    }
                    std::future::pending::<()>().await;
                } => unreachable!(),
            }
        };
        gate_lat_ns.push(t_release.elapsed().as_nanos() as u64);
    }
    let g_p50 = percentile_us(&mut gate_lat_ns, 0.50);
    let g_p99 = percentile_us(&mut gate_lat_ns, 0.99);
    println!(
        "[bench] TokioCqDriver::acquire_lease: {:>8} ops  P50={:>6.2} us  P99={:>6.2} us",
        GATE_SAMPLES, g_p50, g_p99
    );

    // 4b. TokioCqDriver::watch_window end-to-end wakeup latency
    const WATCH_SAMPLES: usize = 2_000;
    let mut comm = OrderedCommitter::<u64>::new_manual_pull_with_options(
        eng,
        CommitterOptions {
            total_items: (WATCH_SAMPLES + 16) as u64,
            max_reorder_window: 2,
            max_window_watches: 16,
        },
    )
    .unwrap();
    let mut watch_lat_ns = Vec::with_capacity(WATCH_SAMPLES);
    for i in 0..WATCH_SAMPLES as u64 {
        let watch_fut = driver.watch_window(&comm, i + 2);
        let handle = tokio::spawn(watch_fut);
        // Wait until watch is armed in slab.
        while driver.free_slots() == 128 {
            tokio::task::yield_now().await;
        }
        comm.try_submit(i, Box::new(i)).unwrap();
        let t0 = Instant::now();
        let drained = comm.drain_ready(1).unwrap();
        assert_eq!(drained.len(), 1);
        tokio::time::timeout(Duration::from_secs(2), handle)
            .await
            .expect("watch_window timed out")
            .unwrap()
            .unwrap();
        watch_lat_ns.push(t0.elapsed().as_nanos() as u64);
    }
    let w_p50 = percentile_us(&mut watch_lat_ns, 0.50);
    let w_p99 = percentile_us(&mut watch_lat_ns, 0.99);
    println!(
        "[bench] TokioCqDriver::watch_window:  {:>8} ops  P50={:>6.2} us  P99={:>6.2} us",
        WATCH_SAMPLES, w_p50, w_p99
    );

    drop(comm);
    driver.close().await.unwrap();
}

#[tokio::main(flavor = "multi_thread", worker_threads = 2)]
async fn main() {
    println!(
        "=== Sluice Rust FFI Benchmark (ABI=0x{:08x}) ===",
        abi_version()
    );
    let eng = Engine::new(EngineOptions {
        compute_threads: 4,
        ..Default::default()
    })
    .unwrap();

    bench_byte_gate_try_acquire(&eng);
    bench_engine_post_vs_post_batch(&eng);
    bench_committer_submit_vs_complete_batch(&eng);
    bench_tokio_driver_e2e_latency(&eng).await;

    eng.close(5_000).unwrap();
}
