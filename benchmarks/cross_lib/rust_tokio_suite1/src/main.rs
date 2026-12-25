// Suite 1 Cross-Library Benchmark (Rust Tokio Baseline):
//   Mixed Fast/Slow Workload + Hard 4 MiB Byte Budget + Strict Ordered Commit
//   Uses tokio::sync::Semaphore (4 KiB units) + mpsc + BTreeMap reorder
//   with a counting GlobalAlloc wrapper to measure steady-state heap allocations.

use std::alloc::{GlobalAlloc, Layout, System};
use std::collections::BTreeMap;
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::Arc;
use std::time::Instant;
use tokio::sync::{mpsc, Semaphore};

struct CountingAlloc;

static ALLOC_CALLS: AtomicU64 = AtomicU64::new(0);
static DEALLOC_CALLS: AtomicU64 = AtomicU64::new(0);

unsafe impl GlobalAlloc for CountingAlloc {
    unsafe fn alloc(&self, layout: Layout) -> *mut u8 {
        ALLOC_CALLS.fetch_add(1, Ordering::Relaxed);
        System.alloc(layout)
    }

    unsafe fn dealloc(&self, ptr: *mut u8, layout: Layout) {
        DEALLOC_CALLS.fetch_add(1, Ordering::Relaxed);
        System.dealloc(ptr, layout)
    }

    unsafe fn alloc_zeroed(&self, layout: Layout) -> *mut u8 {
        ALLOC_CALLS.fetch_add(1, Ordering::Relaxed);
        System.alloc_zeroed(layout)
    }

    unsafe fn realloc(&self, ptr: *mut u8, layout: Layout, new_size: usize) -> *mut u8 {
        ALLOC_CALLS.fetch_add(1, Ordering::Relaxed);
        System.realloc(ptr, layout, new_size)
    }
}

#[global_allocator]
static GLOBAL: CountingAlloc = CountingAlloc;

fn read_proc_vmhwm_bytes() -> u64 {
    #[cfg(target_os = "linux")]
    {
        if let Ok(text) = std::fs::read_to_string("/proc/self/status") {
            for line in text.lines() {
                if let Some(rest) = line.strip_prefix("VmHWM:") {
                    if let Some(tok) = rest.split_whitespace().next() {
                        if let Ok(kb) = tok.parse::<u64>() {
                            return kb.saturating_mul(1024);
                        }
                    }
                }
            }
        }
    }
    0
}

fn next_splitmix64(state: &mut u64) -> u64 {
    *state = state.wrapping_add(0x9E37_79B9_7F4A_7C15);
    let mut z = *state;
    z = (z ^ (z >> 30)).wrapping_mul(0xBF58_476D_1CE4_E5B9);
    z = (z ^ (z >> 27)).wrapping_mul(0x94D0_49BB_1331_11EB);
    z ^ (z >> 31)
}

fn fold_commit_hash(acc: u64, ord: u32, checksum: u64) -> u64 {
    acc.wrapping_mul(1_315_423_911) ^ checksum.wrapping_add(u64::from(ord))
}

fn run_compute_kernel(buf: &mut [u8], ord: u32, iters: u64) -> u64 {
    const PAGE_STRIDE: usize = 4096;
    let nbytes = buf.len();
    let mut state: u64 = 14_695_981_039_346_656_037u64 ^ u64::from(ord);
    let mut off = 0usize;
    while off < nbytes {
        let v = (ord.wrapping_mul(131).wrapping_add((off >> 12) as u32) & 0xFF) as u8;
        buf[off] = v;
        state ^= u64::from(v);
        state = state.wrapping_mul(1_099_511_628_211);
        off += PAGE_STRIDE;
    }
    let mut idx = 0usize;
    for _ in 0..iters {
        state ^= state << 13;
        state ^= state >> 7;
        state ^= state << 17;
        if nbytes >= PAGE_STRIDE {
            idx = (idx + PAGE_STRIDE) % nbytes;
            state = state.wrapping_add(u64::from(buf[idx]));
        }
    }
    state
}

fn calibrate_iters_per_us() -> u64 {
    let mut buf = vec![0u8; 4096];
    let batch: u64 = 200_000;
    let t0 = Instant::now();
    let sink = run_compute_kernel(&mut buf, 1, batch);
    std::hint::black_box(sink);
    let dt_ns = t0.elapsed().as_nanos() as u64;
    if dt_ns == 0 {
        return 50;
    }
    ((batch * 1000) / dt_ns).max(8)
}

#[derive(Clone, Copy)]
struct WorkloadItem {
    ordinal: u32,
    is_short: bool,
    bytes: usize,
    compute_iters: u64,
}

fn build_workload(total_tasks: u32, iters_per_us: u64, seed: u64) -> Vec<WorkloadItem> {
    let large_n = (total_tasks / 10).max(1);
    let short_n = total_tasks - large_n;
    let mut flags = Vec::with_capacity(total_tasks as usize);
    for _ in 0..short_n {
        flags.push(true);
    }
    for _ in 0..large_n {
        flags.push(false);
    }
    let mut rng = seed ^ 0xA5A5_A5A5_5A5A_5A5A;
    for i in (2..=flags.len()).rev() {
        let j = (next_splitmix64(&mut rng) % (i as u64)) as usize;
        flags.swap(i - 1, j);
    }
    flags
        .into_iter()
        .enumerate()
        .map(|(idx, is_short)| WorkloadItem {
            ordinal: idx as u32,
            is_short,
            bytes: if is_short { 4 * 1024 } else { 1024 * 1024 },
            compute_iters: (if is_short { 20 } else { 2000 }) * iters_per_us,
        })
        .collect()
}

fn percentile_us(vals: &mut [u64], q: f64) -> f64 {
    if vals.is_empty() {
        return 0.0;
    }
    vals.sort_unstable();
    let pos = q * ((vals.len() - 1) as f64);
    let lo = pos.floor() as usize;
    let hi = (lo + 1).min(vals.len() - 1);
    let frac = pos - (lo as f64);
    let ns = (vals[lo] as f64) * (1.0 - frac) + (vals[hi] as f64) * frac;
    ns / 1000.0
}

fn main() {
    let args: Vec<String> = std::env::args().collect();
    let mut tasks: u32 = 400;
    let mut workers: usize = 4;
    let mut seed: u64 = 42;
    let mut forced_iters_per_us: u64 = 0;
    let mut i = 1usize;
    while i < args.len() {
        match args[i].as_str() {
            "--smoke" => {
                tasks = 100;
            }
            "--tasks" if i + 1 < args.len() => {
                i += 1;
                tasks = args[i].parse::<u32>().unwrap_or(400).max(10);
            }
            "--workers" if i + 1 < args.len() => {
                i += 1;
                workers = args[i].parse::<usize>().unwrap_or(4).max(1);
            }
            "--seed" if i + 1 < args.len() => {
                i += 1;
                seed = args[i].parse::<u64>().unwrap_or(42);
            }
            "--iters-per-us" if i + 1 < args.len() => {
                i += 1;
                forced_iters_per_us = args[i].parse::<u64>().unwrap_or(0);
            }
            _ => {}
        }
        i += 1;
    }

    let iters_per_us = if forced_iters_per_us > 0 {
        forced_iters_per_us
    } else {
        calibrate_iters_per_us()
    };
    let workload = build_workload(tasks, iters_per_us, seed);

    let rt = tokio::runtime::Builder::new_multi_thread()
        .worker_threads(workers)
        .enable_all()
        .build()
        .expect("tokio runtime");

    let (short_tasks, large_tasks, wall_ms, short_p50, short_p99, large_p50, large_p99, dm, df, hash, ok) =
        rt.block_on(async move {
            // 4 MiB hard budget measured in 4 KiB units (1024 permits total; short=1, large=256)
            let sem = Arc::new(Semaphore::new(1024));
            let (tx, mut rx) = mpsc::channel::<(u32, bool, u64, u64)>(tasks as usize + 16);

            let m0 = ALLOC_CALLS.load(Ordering::Relaxed);
            let f0 = DEALLOC_CALLS.load(Ordering::Relaxed);
            let t_start = Instant::now();

            for item in workload {
                let sem_c = Arc::clone(&sem);
                let tx_c = tx.clone();
                let submit_ts = Instant::now();
                let units = (item.bytes / 4096) as u32;
                tokio::spawn(async move {
                    let _permit = sem_c.acquire_many_owned(units).await.expect("sem");
                    let mut buf = vec![0u8; item.bytes];
                    let csum = run_compute_kernel(&mut buf, item.ordinal, item.compute_iters);
                    drop(buf);
                    drop(_permit);
                    let e2e_ns = submit_ts.elapsed().as_nanos() as u64;
                    let _ = tx_c.send((item.ordinal, item.is_short, csum, e2e_ns)).await;
                });
            }
            drop(tx);

            let mut reorder: BTreeMap<u32, u64> = BTreeMap::new();
            let mut next_commit: u32 = 0;
            let mut commit_hash: u64 = 0;
            let mut short_lats = Vec::new();
            let mut large_lats = Vec::new();

            while let Some((ord, is_short, csum, e2e_ns)) = rx.recv().await {
                if is_short {
                    short_lats.push(e2e_ns);
                } else {
                    large_lats.push(e2e_ns);
                }
                reorder.insert(ord, csum);
                while let Some(c) = reorder.remove(&next_commit) {
                    commit_hash = fold_commit_hash(commit_hash, next_commit, c);
                    next_commit += 1;
                }
            }

            let wall_ms = t_start.elapsed().as_secs_f64() * 1000.0;
            let m1 = ALLOC_CALLS.load(Ordering::Relaxed);
            let f1 = DEALLOC_CALLS.load(Ordering::Relaxed);

            let ok = next_commit == tasks && reorder.is_empty();
            let short_cnt = short_lats.len() as u32;
            let large_cnt = large_lats.len() as u32;
            let sp50 = percentile_us(&mut short_lats, 0.50);
            let sp99 = percentile_us(&mut short_lats, 0.99);
            let lp50 = percentile_us(&mut large_lats, 0.50);
            let lp99 = percentile_us(&mut large_lats, 0.99);
            (
                short_cnt,
                large_cnt,
                wall_ms,
                sp50,
                sp99,
                lp50,
                lp99,
                m1.saturating_sub(m0),
                f1.saturating_sub(f0),
                commit_hash,
                ok,
            )
        });

    let tput = if wall_ms > 0.0 {
        (f64::from(tasks)) / (wall_ms / 1000.0)
    } else {
        0.0
    };
    let peak_rss_mib = (read_proc_vmhwm_bytes() as f64) / (1024.0 * 1024.0);

    println!(
        "{{\"backend\":\"rust_tokio\",\"threads\":{},\"total_tasks\":{},\"short_tasks\":{},\"large_tasks\":{},\
         \"wall_ms\":{:.2},\"throughput_rps\":{:.2},\"short_e2e_p50_us\":{:.2},\"short_e2e_p99_us\":{:.2},\
         \"large_e2e_p50_us\":{:.2},\"large_e2e_p99_us\":{:.2},\"peak_rss_mib\":{:.2},\
         \"delta_malloc\":{},\"delta_free\":{},\"alloc_interpose_active\":true,\"commit_hash\":{},\"ok\":{}}}",
        workers,
        tasks,
        short_tasks,
        large_tasks,
        wall_ms,
        tput,
        short_p50,
        short_p99,
        large_p50,
        large_p99,
        peak_rss_mib,
        dm,
        df,
        hash,
        ok
    );

    if !ok {
        std::process::exit(1);
    }
}
