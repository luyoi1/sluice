//! Offline Before/After Rust `sluice-tower` streaming demo (`<= 120` lines, 0 sockets).
//! Compares unbounded streaming backlog vs. `ByteGateLayer::on_reject().track_response_body()`.
use core::{future::Future, pin::Pin, task::{Context, Poll}};
use std::sync::{atomic::{AtomicI64, Ordering}, Arc};
use http::{Response, StatusCode};
use http_body::{Body, Frame};
use sluice::{ByteGate, CqDriver, DeadlineMode, Engine, EngineOptions, GateOptions, LaneClass};
use sluice_tower::{ByteGateLayer, ClassifierDecision, FnClassifier};
use tokio::time::{sleep, Duration, Instant};
use tower_layer::Layer;
use tower_service::Service;
const BUDGET: i64 = 256 * 1024;
const FAST_RESERVE: i64 = 64 * 1024;
const SLOW_BYTES: i64 = 64 * 1024;
const FAST_BYTES: i64 = 64;
const SLOW_N: usize = 12;
const FAST_N: usize = 12;

fn track_peak(cur: &AtomicI64, peak: &AtomicI64, d: i64) {
    let now = cur.fetch_add(d, Ordering::Relaxed) + d;
    peak.fetch_max(now, Ordering::Relaxed);
}

struct StreamBody { chunks: u8, bytes: i64, cur: Option<Arc<AtomicI64>> }
impl StreamBody {
    fn new(chunks: u8, bytes: i64, cur: Arc<AtomicI64>, peak: &AtomicI64) -> Self {
        track_peak(&cur, peak, bytes);
        Self { chunks, bytes, cur: Some(cur) }
    }
    fn empty() -> Self { Self { chunks: 0, bytes: 0, cur: None } }
}
impl Drop for StreamBody {
    fn drop(&mut self) { if let Some(c) = self.cur.take() { c.fetch_sub(self.bytes, Ordering::Relaxed); } }
}
impl Body for StreamBody {
    type Data = &'static [u8];
    type Error = &'static str;
    fn poll_frame(mut self: Pin<&mut Self>, _: &mut Context<'_>) -> Poll<Option<Result<Frame<Self::Data>, Self::Error>>> {
        if self.chunks > 0 { self.chunks -= 1; Poll::Ready(Some(Ok(Frame::data(b"chunk")))) } else { Poll::Ready(None) }
    }
}

#[derive(Clone, Copy)]
struct Req { fast: bool, bytes: i64, deadline_ms: u64 }
#[derive(Clone)]
struct StreamSvc { cur: Arc<AtomicI64>, peak: Arc<AtomicI64> }
impl Service<Req> for StreamSvc {
    type Response = Response<StreamBody>;
    type Error = core::convert::Infallible;
    type Future = Pin<Box<dyn Future<Output = Result<Self::Response, Self::Error>> + Send>>;
    fn poll_ready(&mut self, _: &mut Context<'_>) -> Poll<Result<(), Self::Error>> { Poll::Ready(Ok(())) }
    fn call(&mut self, r: Req) -> Self::Future {
        let (cur, peak) = (Arc::clone(&self.cur), Arc::clone(&self.peak));
        Box::pin(async move { Ok(Response::new(StreamBody::new(if r.fast { 1 } else { 2 }, r.bytes, cur, &peak))) })
    }
}

async fn drain_body<B: Body + Unpin>(mut body: B, delay_ms: u64) {
    while core::future::poll_fn(|cx| Pin::new(&mut body).poll_frame(cx)).await.is_some() {
        if delay_ms > 0 { sleep(Duration::from_millis(delay_ms)).await; }
    }
}

async fn run_case<S, B>(svc: S, cur: Arc<AtomicI64>, peak: Arc<AtomicI64>) -> (i64, u128, usize, usize)
where
    S: Service<Req, Response = Response<B>, Error = core::convert::Infallible> + Clone + Send + 'static,
    S::Future: Send,
    B: Body + Unpin + Send + 'static,
{
    let mut slow = Vec::with_capacity(SLOW_N);
    for _ in 0..SLOW_N {
        let mut s = svc.clone();
        slow.push(tokio::spawn(async move {
            let resp = s.call(Req { fast: false, bytes: SLOW_BYTES, deadline_ms: 10 }).await.unwrap();
            let status = resp.status();
            drain_body(resp.into_body(), 20).await;
            status
        }));
    }
    sleep(Duration::from_millis(5)).await;
    let (mut fast_lat, mut fast_ok) = (Vec::with_capacity(FAST_N), 0usize);
    for _ in 0..FAST_N {
        let (mut s, t0) = (svc.clone(), Instant::now());
        let resp = s.call(Req { fast: true, bytes: FAST_BYTES, deadline_ms: 100 }).await.unwrap();
        if resp.status() == StatusCode::OK { fast_ok += 1; }
        drain_body(resp.into_body(), 0).await;
        fast_lat.push(t0.elapsed().as_micros());
    }
    let mut rej = 0usize;
    for h in slow { if h.await.unwrap() == StatusCode::TOO_MANY_REQUESTS { rej += 1; } }
    fast_lat.sort_unstable();
    assert_eq!(cur.load(Ordering::Relaxed), 0);
    (peak.load(Ordering::Relaxed), fast_lat[FAST_N - 1], rej, fast_ok)
}

#[tokio::main]
async fn main() {
    let (b_cur, b_peak) = (Arc::new(AtomicI64::new(0)), Arc::new(AtomicI64::new(0)));
    let before = run_case(StreamSvc { cur: Arc::clone(&b_cur), peak: Arc::clone(&b_peak) }, b_cur, b_peak).await;
    let eng = Engine::new(EngineOptions { compute_threads: 2, ..Default::default() }).expect("engine");
    let driver = Arc::new(CqDriver::new(128).expect("driver"));
    let gate = ByteGate::new(&eng, GateOptions {
        total_bytes: BUDGET, fast_reserve_bytes: FAST_RESERVE, max_waiters_total: 2,
        deadline_mode: DeadlineMode::Active, ..Default::default()
    }).expect("gate");
    let (a_cur, a_peak) = (Arc::new(AtomicI64::new(0)), Arc::new(AtomicI64::new(0)));
    let layer = ByteGateLayer::new(Arc::clone(&driver), gate, FnClassifier(|r: &Req| ClassifierDecision {
        lane_class: if r.fast { LaneClass::Fast } else { LaneClass::Slow },
        est_bytes: r.bytes, deadline_ms: r.deadline_ms, ..Default::default()
    })).on_reject(|_| Response::builder().status(StatusCode::TOO_MANY_REQUESTS).body(StreamBody::empty()).unwrap())
      .track_response_body();
    let after = run_case(layer.layer(StreamSvc { cur: Arc::clone(&a_cur), peak: Arc::clone(&a_peak) }), a_cur, a_peak).await;
    println!("{:<8} | {:>10} | {:>13} | {:>4} | {:>7}", "Mode", "Peak Bytes", "Fast P99 (us)", "429s", "Fast OK");
    println!("{:<8} | {:>10} | {:>13} | {:>4} | {:>7}", "Before", before.0, before.1, before.2, before.3);
    println!("{:<8} | {:>10} | {:>13} | {:>4} | {:>7}", "After", after.0, after.1, after.2, after.3);
    assert!(after.0 <= BUDGET && after.0 < before.0 && after.2 > 0 && after.3 == FAST_N);
    drop(layer);
    Arc::try_unwrap(driver).ok().expect("unique").close().await.expect("driver close");
    eng.close(2_000).expect("engine close");
}
