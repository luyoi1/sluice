//! Mixed Fast/Slow Tower middleware benchmark:
//!   `sluice-tower` (`TokenLaneLayer` + `ByteGateLayer` with fast-lane reserve)
//!   vs equivalent FIFO `tokio::sync::Semaphore` concurrency limit (`tower::limit` model).

use core::future::Future;
use core::pin::Pin;
use core::task::{Context, Poll};
use core::time::Duration;
use std::env;
use std::sync::Arc;
use std::time::Instant;

use sluice::tokio_cq::TokioCqDriver;
use sluice::{
    ByteGate, DeadlineMode, Engine, EngineOptions, GateOptions, LaneClass, LaneOptions, TokenLane,
};
use sluice_tower::{ByteGateLayer, ClassifierDecision, FnClassifier, TokenLaneLayer};
use tokio::sync::Semaphore;
use tower_layer::Layer;
use tower_service::Service;

#[derive(Clone, Copy, Debug)]
struct BenchReq {
    ordinal: u32,
    is_fast: bool,
    est_bytes: i64,
    work_ms: u64,
}

#[derive(Clone, Copy, Debug)]
struct MockService;

impl Service<BenchReq> for MockService {
    type Response = u32;
    type Error = &'static str;
    type Future = Pin<Box<dyn Future<Output = Result<u32, &'static str>> + Send>>;

    fn poll_ready(&mut self, _cx: &mut Context<'_>) -> Poll<Result<(), Self::Error>> {
        Poll::Ready(Ok(()))
    }

    fn call(&mut self, req: BenchReq) -> Self::Future {
        Box::pin(async move {
            tokio::time::sleep(Duration::from_millis(req.work_ms)).await;
            Ok(req.ordinal)
        })
    }
}

fn build_workload(total: u32) -> Vec<BenchReq> {
    let mut out = Vec::with_capacity(total as usize);
    for i in 0..total {
        // 80% fast (4 KiB, 1 ms), 20% slow (64 KiB, 35 ms), interleaved deterministically.
        let is_fast = (i % 5) != 0;
        out.push(BenchReq {
            ordinal: i,
            is_fast,
            est_bytes: if is_fast { 4 * 1024 } else { 64 * 1024 },
            work_ms: if is_fast { 1 } else { 35 },
        });
    }
    out
}

fn percentile_us(vals: &mut [u64], q: f64) -> f64 {
    if vals.is_empty() {
        return 0.0;
    }
    vals.sort_unstable();
    let idx = ((vals.len() - 1) as f64 * q).round() as usize;
    vals[idx.min(vals.len() - 1)] as f64 / 1000.0
}

struct BenchOut {
    backend: &'static str,
    total_reqs: u32,
    fast_reqs: u32,
    slow_reqs: u32,
    wall_ms: f64,
    throughput_rps: f64,
    fast_p50_us: f64,
    fast_p99_us: f64,
    slow_p50_us: f64,
    slow_p99_us: f64,
}

async fn run_sluice_tower(reqs: &[BenchReq]) -> BenchOut {
    let eng = Engine::new(EngineOptions {
        compute_threads: 2,
        ..Default::default()
    })
    .expect("engine");
    let driver = Arc::new(TokioCqDriver::new(512).expect("driver"));

    // Capacity K=4 with 2 fast-reserved lanes; ByteGate 256 KiB with 64 KiB fast reserve.
    let gate = ByteGate::new(
        &eng,
        GateOptions {
            total_bytes: 256 * 1024,
            fast_reserve_bytes: 64 * 1024,
            deadline_mode: DeadlineMode::Active,
            ..Default::default()
        },
    )
    .expect("gate");
    let lane = TokenLane::with_options(
        &eng,
        LaneOptions {
            capacity_k: 4,
            fast_reserve_k: 2,
            deadline_mode: DeadlineMode::Active,
            ..Default::default()
        },
    )
    .expect("lane");

    let classifier = |req: &BenchReq| ClassifierDecision {
        lane_class: if req.is_fast {
            LaneClass::Fast
        } else {
            LaneClass::Slow
        },
        est_bytes: req.est_bytes,
        priority_key: if req.is_fast { 1 } else { 100 },
        deadline_ms: 0,
        ordinal: req.ordinal,
        trace_id: u64::from(req.ordinal),
    };

    let gate_layer = ByteGateLayer::new(Arc::clone(&driver), gate, FnClassifier(classifier));
    let lane_layer = TokenLaneLayer::new(Arc::clone(&driver), lane, FnClassifier(classifier));
    let base_svc = lane_layer.layer(gate_layer.layer(MockService));

    let t0 = Instant::now();
    let mut handles = Vec::with_capacity(reqs.len());
    for &req in reqs {
        let mut svc = base_svc.clone();
        handles.push(tokio::spawn(async move {
            let rt0 = Instant::now();
            let res = svc.call(req).await;
            assert!(res.is_ok(), "sluice_tower req failed");
            (req.is_fast, rt0.elapsed().as_nanos() as u64)
        }));
    }

    let mut fast_ns = Vec::new();
    let mut slow_ns = Vec::new();
    for h in handles {
        let (is_fast, ns) = h.await.expect("join");
        if is_fast {
            fast_ns.push(ns);
        } else {
            slow_ns.push(ns);
        }
    }
    let wall_s = t0.elapsed().as_secs_f64().max(1e-9);

    drop(base_svc);
    drop(lane_layer);
    drop(gate_layer);
    Arc::try_unwrap(driver)
        .ok()
        .expect("unique driver")
        .close()
        .await
        .expect("close driver");
    drop(eng);

    BenchOut {
        backend: "sluice_tower_fast_reserve",
        total_reqs: reqs.len() as u32,
        fast_reqs: fast_ns.len() as u32,
        slow_reqs: slow_ns.len() as u32,
        wall_ms: wall_s * 1000.0,
        throughput_rps: (reqs.len() as f64) / wall_s,
        fast_p50_us: percentile_us(&mut fast_ns, 0.50),
        fast_p99_us: percentile_us(&mut fast_ns, 0.99),
        slow_p50_us: percentile_us(&mut slow_ns, 0.50),
        slow_p99_us: percentile_us(&mut slow_ns, 0.99),
    }
}

async fn run_fifo_limit(reqs: &[BenchReq]) -> BenchOut {
    let sem = Arc::new(Semaphore::new(4));
    let t0 = Instant::now();
    let mut handles = Vec::with_capacity(reqs.len());
    for &req in reqs {
        let sem_c = Arc::clone(&sem);
        let mut svc = MockService;
        handles.push(tokio::spawn(async move {
            let rt0 = Instant::now();
            let _permit = sem_c.acquire_owned().await.expect("sem");
            let res = svc.call(req).await;
            assert!(res.is_ok(), "fifo req failed");
            (req.is_fast, rt0.elapsed().as_nanos() as u64)
        }));
    }

    let mut fast_ns = Vec::new();
    let mut slow_ns = Vec::new();
    for h in handles {
        let (is_fast, ns) = h.await.expect("join");
        if is_fast {
            fast_ns.push(ns);
        } else {
            slow_ns.push(ns);
        }
    }
    let wall_s = t0.elapsed().as_secs_f64().max(1e-9);

    BenchOut {
        backend: "fifo_concurrency_limit_k4",
        total_reqs: reqs.len() as u32,
        fast_reqs: fast_ns.len() as u32,
        slow_reqs: slow_ns.len() as u32,
        wall_ms: wall_s * 1000.0,
        throughput_rps: (reqs.len() as f64) / wall_s,
        fast_p50_us: percentile_us(&mut fast_ns, 0.50),
        fast_p99_us: percentile_us(&mut fast_ns, 0.99),
        slow_p50_us: percentile_us(&mut slow_ns, 0.50),
        slow_p99_us: percentile_us(&mut slow_ns, 0.99),
    }
}

#[tokio::main(flavor = "multi_thread", worker_threads = 4)]
async fn main() {
    let args: Vec<String> = env::args().collect();
    let smoke = args.iter().any(|a| a == "--smoke");
    let total = if smoke { 50u32 } else { 150u32 };
    let reqs = build_workload(total);

    let r_sluice = run_sluice_tower(&reqs).await;
    let r_fifo = run_fifo_limit(&reqs).await;
    let speedup = if r_sluice.fast_p99_us > 0.0 {
        r_fifo.fast_p99_us / r_sluice.fast_p99_us
    } else {
        0.0
    };

    println!(
        "{{\"benchmark\":\"rust_tower_mixed\",\"smoke\":{smoke},\"fast_p99_speedup_x\":{speedup:.2},\"results\":[\
         {{\"backend\":\"{}\",\"total_reqs\":{},\"fast_reqs\":{},\"slow_reqs\":{},\"wall_ms\":{:.2},\"throughput_rps\":{:.2},\"fast_p50_us\":{:.2},\"fast_p99_us\":{:.2},\"slow_p50_us\":{:.2},\"slow_p99_us\":{:.2}}},\
         {{\"backend\":\"{}\",\"total_reqs\":{},\"fast_reqs\":{},\"slow_reqs\":{},\"wall_ms\":{:.2},\"throughput_rps\":{:.2},\"fast_p50_us\":{:.2},\"fast_p99_us\":{:.2},\"slow_p50_us\":{:.2},\"slow_p99_us\":{:.2}}}\
         ]}}",
        r_sluice.backend, r_sluice.total_reqs, r_sluice.fast_reqs, r_sluice.slow_reqs,
        r_sluice.wall_ms, r_sluice.throughput_rps, r_sluice.fast_p50_us, r_sluice.fast_p99_us,
        r_sluice.slow_p50_us, r_sluice.slow_p99_us,
        r_fifo.backend, r_fifo.total_reqs, r_fifo.fast_reqs, r_fifo.slow_reqs,
        r_fifo.wall_ms, r_fifo.throughput_rps, r_fifo.fast_p50_us, r_fifo.fast_p99_us,
        r_fifo.slow_p50_us, r_fifo.slow_p99_us,
    );
}
