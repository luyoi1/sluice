//! Streaming HTTP response-body guard ([`TrackedBody`]) and body-tracking
//! Tower middleware ([`ByteGateBodyLayer`] / [`TokenLaneBodyLayer`]) for
//! holding a Sluice [`OwnedLease`] or [`OwnedPermit`] across the entire
//! response-body stream lifetime.

use core::fmt;
use core::future::Future;
use core::pin::Pin;
use core::task::{Context, Poll};
use std::sync::Arc;

use http::Response;
use http_body::{Body, Frame, SizeHint};
use sluice::tokio_cq::TokioCqDriver;
use sluice::{
    ByteGate, LaneClass, OwnedLease, OwnedPermit, SluiceError, TaskGroup, TokenLane,
    TokioOwnedGateFuture, TokioOwnedLaneFuture,
};
use tower_layer::Layer;
use tower_service::Service;

use crate::{
    ByteGateError, ByteGateLayer, ClassifierDecision, FixedClassifier, MapReject, PropagateError,
    RequestClassifier, TokenLaneError, TokenLaneLayer,
};

/// Wraps an [`http_body::Body`] together with an optional Sluice guard
/// ([`OwnedLease`] or [`OwnedPermit`]) so the budget or concurrency permit
/// remains held until the streaming body finishes, errors, or is dropped.
pub struct TrackedBody<B, G> {
    // Field order is load-bearing: Rust drops fields in declaration order,
    // so `inner` MUST drop before `guard` releases the Sluice lease/permit.
    inner: B,
    guard: Option<G>,
}

/// [`TrackedBody`] holding a Sluice [`ByteGate`] [`OwnedLease`].
pub type LeaseTrackedBody<B> = TrackedBody<B, OwnedLease>;

/// [`TrackedBody`] holding a Sluice [`TokenLane`] [`OwnedPermit`].
pub type PermitTrackedBody<B> = TrackedBody<B, OwnedPermit>;

impl<B: fmt::Debug, G> fmt::Debug for TrackedBody<B, G> {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("TrackedBody")
            .field("inner", &self.inner)
            .field("guard_held", &self.guard.is_some())
            .finish()
    }
}

impl<B, G> TrackedBody<B, G> {
    /// Wraps `inner` with an active Sluice `guard`.
    #[inline]
    pub fn new(inner: B, guard: G) -> Self {
        Self {
            inner,
            guard: Some(guard),
        }
    }

    /// Wraps `inner` without holding any Sluice guard (used for rejected
    /// responses returned by `.on_reject(...)`).
    #[inline]
    pub fn untracked(inner: B) -> Self {
        Self { inner, guard: None }
    }

    /// Returns `true` if the Sluice lease/permit guard is still held.
    #[inline]
    pub fn is_guard_held(&self) -> bool {
        self.guard.is_some()
    }

    /// Unwraps and returns the inner body, immediately dropping any held guard.
    #[inline]
    pub fn into_inner(self) -> B {
        self.inner
    }
}

impl<B, G> Body for TrackedBody<B, G>
where
    B: Body,
    G: Unpin,
{
    type Data = B::Data;
    type Error = B::Error;

    fn poll_frame(
        self: Pin<&mut Self>,
        cx: &mut Context<'_>,
    ) -> Poll<Option<Result<Frame<Self::Data>, Self::Error>>> {
        // SAFETY:
        // - `inner` is structurally pinned: it is only accessed via
        //   `Pin::new_unchecked` and never moved out while `self` is pinned.
        // - `guard` is `Option<G>` with `G: Unpin`, so it is not structurally
        //   pinned and `Option::take` is sound.
        // - `TrackedBody` has no custom `Drop` that moves `inner`, and Rust's
        //   declaration-order drop ensures `inner` drops before `guard`.
        let this = unsafe { self.get_unchecked_mut() };
        let inner = unsafe { Pin::new_unchecked(&mut this.inner) };
        match inner.poll_frame(cx) {
            Poll::Pending => Poll::Pending,
            Poll::Ready(Some(Ok(frame))) => {
                if this.inner.is_end_stream() {
                    let _ = this.guard.take();
                }
                Poll::Ready(Some(Ok(frame)))
            }
            Poll::Ready(None) => {
                let _ = this.guard.take();
                Poll::Ready(None)
            }
            Poll::Ready(Some(Err(err))) => {
                let _ = this.guard.take();
                Poll::Ready(Some(Err(err)))
            }
        }
    }

    #[inline]
    fn is_end_stream(&self) -> bool {
        self.inner.is_end_stream()
    }

    #[inline]
    fn size_hint(&self) -> SizeHint {
        self.inner.size_hint()
    }
}

/* ==========================================================================
 * ByteGateBodyLayer / ByteGateBodyService / ByteGateBodyFuture
 * ========================================================================== */

/// Tower [`Layer`] enforcing Sluice [`ByteGate`] admission and transferring the
/// acquired [`OwnedLease`] into `http::Response<LeaseTrackedBody<B>>`.
#[derive(Clone)]
pub struct ByteGateBodyLayer<C = FixedClassifier, R = PropagateError> {
    driver: Arc<TokioCqDriver>,
    gate: ByteGate,
    classifier: C,
    cancel_group: Option<TaskGroup>,
    reject: R,
}

impl<C> ByteGateBodyLayer<C, PropagateError> {
    /// Creates a new [`ByteGateBodyLayer`] with a custom [`RequestClassifier`].
    #[inline]
    pub fn new(driver: Arc<TokioCqDriver>, gate: ByteGate, classifier: C) -> Self {
        Self {
            driver,
            gate,
            classifier,
            cancel_group: None,
            reject: PropagateError,
        }
    }
}

impl<C, R> ByteGateBodyLayer<C, R> {
    #[inline]
    pub(crate) fn from_layer(layer: ByteGateLayer<C, R>) -> Self {
        Self {
            driver: layer.driver,
            gate: layer.gate,
            classifier: layer.classifier,
            cancel_group: layer.cancel_group,
            reject: layer.reject,
        }
    }

    /// Binds all queued admissions from this layer to a [`TaskGroup`].
    #[inline]
    pub fn with_cancel_group(mut self, group: TaskGroup) -> Self {
        self.cancel_group = Some(group);
        self
    }

    /// Maps Sluice admission rejections into an untracked `http::Response<B>`
    /// (automatically wrapped via [`TrackedBody::untracked`]), keeping
    /// `Service::Error = S::Error`.
    #[inline]
    pub fn on_reject<F, B>(self, f: F) -> ByteGateBodyLayer<C, MapReject<F>>
    where
        F: Fn(SluiceError) -> Response<B>,
    {
        ByteGateBodyLayer {
            driver: self.driver,
            gate: self.gate,
            classifier: self.classifier,
            cancel_group: self.cancel_group,
            reject: MapReject(f),
        }
    }
}

impl ByteGateBodyLayer<FixedClassifier, PropagateError> {
    /// Creates a uniform Fast-lane [`ByteGateBodyLayer`] charging `est_bytes` per request.
    #[inline]
    pub fn uniform_fast(driver: Arc<TokioCqDriver>, gate: ByteGate, est_bytes: i64) -> Self {
        Self::new(driver, gate, FixedClassifier::fast(est_bytes))
    }
}

impl<S, C: Clone, R: Clone> Layer<S> for ByteGateBodyLayer<C, R> {
    type Service = ByteGateBodyService<S, C, R>;

    fn layer(&self, inner: S) -> Self::Service {
        ByteGateBodyService {
            inner,
            driver: Arc::clone(&self.driver),
            gate: self.gate.clone(),
            classifier: self.classifier.clone(),
            cancel_group: self.cancel_group.clone(),
            reject: self.reject.clone(),
        }
    }
}

/// Tower [`Service`] wrapping `S` with Sluice [`ByteGate`] admission control
/// and response-body lease tracking via [`LeaseTrackedBody`].
#[derive(Clone)]
pub struct ByteGateBodyService<S, C = FixedClassifier, R = PropagateError> {
    inner: S,
    driver: Arc<TokioCqDriver>,
    gate: ByteGate,
    classifier: C,
    cancel_group: Option<TaskGroup>,
    reject: R,
}

impl<S, C, R> ByteGateBodyService<S, C, R> {
    #[inline]
    pub fn get_ref(&self) -> &S {
        &self.inner
    }

    #[inline]
    pub fn get_mut(&mut self) -> &mut S {
        &mut self.inner
    }

    #[inline]
    pub fn into_inner(self) -> S {
        self.inner
    }

    #[inline]
    pub fn gate(&self) -> &ByteGate {
        &self.gate
    }
}

enum GateBodyFutureState<S: Service<Req>, Req, R> {
    Acquiring {
        acquire: TokioOwnedGateFuture,
        service: S,
        req: Option<Req>,
        reject: R,
    },
    Running {
        // Field order is load-bearing: Rust drops fields in declaration order,
        // so `inner` MUST drop before `lease` releases the ByteGate budget.
        inner: S::Future,
        lease: Option<OwnedLease>,
    },
    Done,
}

/// Response future returned by [`ByteGateBodyService`].
///
/// Holds the [`OwnedLease`] while awaiting response headers and transfers it
/// into [`LeaseTrackedBody`] when `Ok(resp)` is produced, or releases it
/// immediately on error or early drop.
pub struct ByteGateBodyFuture<S: Service<Req>, Req, R = PropagateError> {
    state: GateBodyFutureState<S, Req, R>,
}

impl<S, Req, B> Future for ByteGateBodyFuture<S, Req, PropagateError>
where
    S: Service<Req, Response = Response<B>>,
    B: Body,
{
    type Output = Result<Response<LeaseTrackedBody<B>>, ByteGateError<S::Error>>;

    fn poll(self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<Self::Output> {
        // SAFETY:
        // - In `Acquiring`, `TokioOwnedGateFuture` is `Unpin` and `service`/`req`/`reject`
        //   are never structurally pinned.
        // - In `Running`, `inner` is only polled via `Pin::new_unchecked` and never moved;
        //   `lease` is `Option<OwnedLease>` (`Unpin`) and may be taken on `Ok(resp)` before
        //   `this.state = Done` drops `inner` in place.
        let this = unsafe { self.get_unchecked_mut() };
        loop {
            match &mut this.state {
                GateBodyFutureState::Acquiring { acquire, .. } => {
                    match Pin::new(acquire).poll(cx) {
                        Poll::Pending => return Poll::Pending,
                        Poll::Ready(Err(err)) => {
                            this.state = GateBodyFutureState::Done;
                            return Poll::Ready(Err(ByteGateError::Sluice(err)));
                        }
                        Poll::Ready(Ok(lease)) => {
                            let prev =
                                core::mem::replace(&mut this.state, GateBodyFutureState::Done);
                            if let GateBodyFutureState::Acquiring {
                                mut service,
                                mut req,
                                ..
                            } = prev
                            {
                                let req = req.take().expect("request already taken");
                                let inner_fut = service.call(req);
                                this.state = GateBodyFutureState::Running {
                                    inner: inner_fut,
                                    lease: Some(lease),
                                };
                            }
                        }
                    }
                }
                GateBodyFutureState::Running { inner, lease } => {
                    let pinned_inner = unsafe { Pin::new_unchecked(inner) };
                    match pinned_inner.poll(cx) {
                        Poll::Pending => return Poll::Pending,
                        Poll::Ready(Ok(resp)) => {
                            let lease = lease.take().expect("lease already taken");
                            this.state = GateBodyFutureState::Done;
                            return Poll::Ready(Ok(
                                resp.map(|body| TrackedBody::new(body, lease))
                            ));
                        }
                        Poll::Ready(Err(err)) => {
                            this.state = GateBodyFutureState::Done;
                            return Poll::Ready(Err(ByteGateError::Inner(err)));
                        }
                    }
                }
                GateBodyFutureState::Done => {
                    panic!("ByteGateBodyFuture polled after completion");
                }
            }
        }
    }
}

impl<S, Req, B, F> Future for ByteGateBodyFuture<S, Req, MapReject<F>>
where
    S: Service<Req, Response = Response<B>>,
    B: Body,
    F: Fn(SluiceError) -> Response<B>,
{
    type Output = Result<Response<LeaseTrackedBody<B>>, S::Error>;

    fn poll(self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<Self::Output> {
        // SAFETY: Same structural-pinning discipline as the `PropagateError` impl.
        let this = unsafe { self.get_unchecked_mut() };
        loop {
            match &mut this.state {
                GateBodyFutureState::Acquiring { acquire, .. } => {
                    match Pin::new(acquire).poll(cx) {
                        Poll::Pending => return Poll::Pending,
                        Poll::Ready(Err(err)) => {
                            let prev =
                                core::mem::replace(&mut this.state, GateBodyFutureState::Done);
                            if let GateBodyFutureState::Acquiring { reject, .. } = prev {
                                let resp = (reject.0)(err);
                                return Poll::Ready(Ok(resp.map(TrackedBody::untracked)));
                            }
                            unreachable!("checked Acquiring state");
                        }
                        Poll::Ready(Ok(lease)) => {
                            let prev =
                                core::mem::replace(&mut this.state, GateBodyFutureState::Done);
                            if let GateBodyFutureState::Acquiring {
                                mut service,
                                mut req,
                                ..
                            } = prev
                            {
                                let req = req.take().expect("request already taken");
                                let inner_fut = service.call(req);
                                this.state = GateBodyFutureState::Running {
                                    inner: inner_fut,
                                    lease: Some(lease),
                                };
                            }
                        }
                    }
                }
                GateBodyFutureState::Running { inner, lease } => {
                    let pinned_inner = unsafe { Pin::new_unchecked(inner) };
                    match pinned_inner.poll(cx) {
                        Poll::Pending => return Poll::Pending,
                        Poll::Ready(Ok(resp)) => {
                            let lease = lease.take().expect("lease already taken");
                            this.state = GateBodyFutureState::Done;
                            return Poll::Ready(Ok(
                                resp.map(|body| TrackedBody::new(body, lease))
                            ));
                        }
                        Poll::Ready(Err(err)) => {
                            this.state = GateBodyFutureState::Done;
                            return Poll::Ready(Err(err));
                        }
                    }
                }
                GateBodyFutureState::Done => {
                    panic!("ByteGateBodyFuture polled after completion");
                }
            }
        }
    }
}

impl<S, C, Req, B> Service<Req> for ByteGateBodyService<S, C, PropagateError>
where
    S: Service<Req, Response = Response<B>> + Clone,
    B: Body,
    C: RequestClassifier<Req>,
{
    type Response = Response<LeaseTrackedBody<B>>;
    type Error = ByteGateError<S::Error>;
    type Future = ByteGateBodyFuture<S, Req, PropagateError>;

    fn poll_ready(&mut self, cx: &mut Context<'_>) -> Poll<Result<(), Self::Error>> {
        self.inner.poll_ready(cx).map_err(ByteGateError::Inner)
    }

    fn call(&mut self, req: Req) -> Self::Future {
        let decision = self.classifier.classify(&req);
        let mut attrs = decision.to_op_attrs();
        if let Some(ref group) = self.cancel_group {
            attrs = attrs.cancel_group(group);
        }
        let acquire = self.driver.acquire_lease_owned_with(
            &self.gate,
            decision.est_bytes,
            decision.lane_class,
            decision.ordinal,
            attrs,
        );
        let clone = self.inner.clone();
        let ready_service = core::mem::replace(&mut self.inner, clone);
        ByteGateBodyFuture {
            state: GateBodyFutureState::Acquiring {
                acquire,
                service: ready_service,
                req: Some(req),
                reject: PropagateError,
            },
        }
    }
}

impl<S, C, Req, B, F> Service<Req> for ByteGateBodyService<S, C, MapReject<F>>
where
    S: Service<Req, Response = Response<B>> + Clone,
    B: Body,
    C: RequestClassifier<Req>,
    F: Fn(SluiceError) -> Response<B> + Clone,
{
    type Response = Response<LeaseTrackedBody<B>>;
    type Error = S::Error;
    type Future = ByteGateBodyFuture<S, Req, MapReject<F>>;

    fn poll_ready(&mut self, cx: &mut Context<'_>) -> Poll<Result<(), Self::Error>> {
        self.inner.poll_ready(cx)
    }

    fn call(&mut self, req: Req) -> Self::Future {
        let decision = self.classifier.classify(&req);
        let mut attrs = decision.to_op_attrs();
        if let Some(ref group) = self.cancel_group {
            attrs = attrs.cancel_group(group);
        }
        let acquire = self.driver.acquire_lease_owned_with(
            &self.gate,
            decision.est_bytes,
            decision.lane_class,
            decision.ordinal,
            attrs,
        );
        let clone = self.inner.clone();
        let ready_service = core::mem::replace(&mut self.inner, clone);
        ByteGateBodyFuture {
            state: GateBodyFutureState::Acquiring {
                acquire,
                service: ready_service,
                req: Some(req),
                reject: self.reject.clone(),
            },
        }
    }
}

/* ==========================================================================
 * TokenLaneBodyLayer / TokenLaneBodyService / TokenLaneBodyFuture
 * ========================================================================== */

/// Tower [`Layer`] enforcing Sluice [`TokenLane`] admission and transferring the
/// acquired [`OwnedPermit`] into `http::Response<PermitTrackedBody<B>>`.
#[derive(Clone)]
pub struct TokenLaneBodyLayer<C = FixedClassifier, R = PropagateError> {
    driver: Arc<TokioCqDriver>,
    lane: TokenLane,
    classifier: C,
    cancel_group: Option<TaskGroup>,
    reject: R,
}

impl<C> TokenLaneBodyLayer<C, PropagateError> {
    /// Creates a new [`TokenLaneBodyLayer`] with a custom [`RequestClassifier`].
    #[inline]
    pub fn new(driver: Arc<TokioCqDriver>, lane: TokenLane, classifier: C) -> Self {
        Self {
            driver,
            lane,
            classifier,
            cancel_group: None,
            reject: PropagateError,
        }
    }
}

impl<C, R> TokenLaneBodyLayer<C, R> {
    #[inline]
    pub(crate) fn from_layer(layer: TokenLaneLayer<C, R>) -> Self {
        Self {
            driver: layer.driver,
            lane: layer.lane,
            classifier: layer.classifier,
            cancel_group: layer.cancel_group,
            reject: layer.reject,
        }
    }

    /// Binds all queued permit acquires from this layer to a [`TaskGroup`].
    #[inline]
    pub fn with_cancel_group(mut self, group: TaskGroup) -> Self {
        self.cancel_group = Some(group);
        self
    }

    /// Maps Sluice admission rejections into an untracked `http::Response<B>`
    /// (automatically wrapped via [`TrackedBody::untracked`]), keeping
    /// `Service::Error = S::Error`.
    #[inline]
    pub fn on_reject<F, B>(self, f: F) -> TokenLaneBodyLayer<C, MapReject<F>>
    where
        F: Fn(SluiceError) -> Response<B>,
    {
        TokenLaneBodyLayer {
            driver: self.driver,
            lane: self.lane,
            classifier: self.classifier,
            cancel_group: self.cancel_group,
            reject: MapReject(f),
        }
    }
}

impl TokenLaneBodyLayer<FixedClassifier, PropagateError> {
    /// Creates a uniform [`TokenLaneBodyLayer`] assigning every request to `lane_class`.
    #[inline]
    pub fn uniform(driver: Arc<TokioCqDriver>, lane: TokenLane, lane_class: LaneClass) -> Self {
        Self::new(
            driver,
            lane,
            FixedClassifier::new(ClassifierDecision {
                lane_class,
                ..Default::default()
            }),
        )
    }
}

impl<S, C: Clone, R: Clone> Layer<S> for TokenLaneBodyLayer<C, R> {
    type Service = TokenLaneBodyService<S, C, R>;

    fn layer(&self, inner: S) -> Self::Service {
        TokenLaneBodyService {
            inner,
            driver: Arc::clone(&self.driver),
            lane: self.lane.clone(),
            classifier: self.classifier.clone(),
            cancel_group: self.cancel_group.clone(),
            reject: self.reject.clone(),
        }
    }
}

/// Tower [`Service`] wrapping `S` with Sluice [`TokenLane`] concurrency control
/// and response-body permit tracking via [`PermitTrackedBody`].
#[derive(Clone)]
pub struct TokenLaneBodyService<S, C = FixedClassifier, R = PropagateError> {
    inner: S,
    driver: Arc<TokioCqDriver>,
    lane: TokenLane,
    classifier: C,
    cancel_group: Option<TaskGroup>,
    reject: R,
}

impl<S, C, R> TokenLaneBodyService<S, C, R> {
    #[inline]
    pub fn get_ref(&self) -> &S {
        &self.inner
    }

    #[inline]
    pub fn get_mut(&mut self) -> &mut S {
        &mut self.inner
    }

    #[inline]
    pub fn into_inner(self) -> S {
        self.inner
    }

    #[inline]
    pub fn lane(&self) -> &TokenLane {
        &self.lane
    }
}

enum LaneBodyFutureState<S: Service<Req>, Req, R> {
    Acquiring {
        acquire: TokioOwnedLaneFuture,
        service: S,
        req: Option<Req>,
        reject: R,
    },
    Running {
        // Field order is load-bearing: Rust drops fields in declaration order,
        // so `inner` MUST drop before `permit` releases the TokenLane permit.
        inner: S::Future,
        permit: Option<OwnedPermit>,
    },
    Done,
}

/// Response future returned by [`TokenLaneBodyService`].
///
/// Holds the [`OwnedPermit`] while awaiting response headers and transfers it
/// into [`PermitTrackedBody`] when `Ok(resp)` is produced, or releases it
/// immediately on error or early drop.
pub struct TokenLaneBodyFuture<S: Service<Req>, Req, R = PropagateError> {
    state: LaneBodyFutureState<S, Req, R>,
}

impl<S, Req, B> Future for TokenLaneBodyFuture<S, Req, PropagateError>
where
    S: Service<Req, Response = Response<B>>,
    B: Body,
{
    type Output = Result<Response<PermitTrackedBody<B>>, TokenLaneError<S::Error>>;

    fn poll(self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<Self::Output> {
        // SAFETY: Same structural-pinning discipline as `ByteGateBodyFuture`.
        let this = unsafe { self.get_unchecked_mut() };
        loop {
            match &mut this.state {
                LaneBodyFutureState::Acquiring { acquire, .. } => {
                    match Pin::new(acquire).poll(cx) {
                        Poll::Pending => return Poll::Pending,
                        Poll::Ready(Err(err)) => {
                            this.state = LaneBodyFutureState::Done;
                            return Poll::Ready(Err(TokenLaneError::Sluice(err)));
                        }
                        Poll::Ready(Ok(permit)) => {
                            let prev =
                                core::mem::replace(&mut this.state, LaneBodyFutureState::Done);
                            if let LaneBodyFutureState::Acquiring {
                                mut service,
                                mut req,
                                ..
                            } = prev
                            {
                                let req = req.take().expect("request already taken");
                                let inner_fut = service.call(req);
                                this.state = LaneBodyFutureState::Running {
                                    inner: inner_fut,
                                    permit: Some(permit),
                                };
                            }
                        }
                    }
                }
                LaneBodyFutureState::Running { inner, permit } => {
                    let pinned_inner = unsafe { Pin::new_unchecked(inner) };
                    match pinned_inner.poll(cx) {
                        Poll::Pending => return Poll::Pending,
                        Poll::Ready(Ok(resp)) => {
                            let permit = permit.take().expect("permit already taken");
                            this.state = LaneBodyFutureState::Done;
                            return Poll::Ready(Ok(
                                resp.map(|body| TrackedBody::new(body, permit))
                            ));
                        }
                        Poll::Ready(Err(err)) => {
                            this.state = LaneBodyFutureState::Done;
                            return Poll::Ready(Err(TokenLaneError::Inner(err)));
                        }
                    }
                }
                LaneBodyFutureState::Done => {
                    panic!("TokenLaneBodyFuture polled after completion");
                }
            }
        }
    }
}

impl<S, Req, B, F> Future for TokenLaneBodyFuture<S, Req, MapReject<F>>
where
    S: Service<Req, Response = Response<B>>,
    B: Body,
    F: Fn(SluiceError) -> Response<B>,
{
    type Output = Result<Response<PermitTrackedBody<B>>, S::Error>;

    fn poll(self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<Self::Output> {
        // SAFETY: Same structural-pinning discipline as `ByteGateBodyFuture`.
        let this = unsafe { self.get_unchecked_mut() };
        loop {
            match &mut this.state {
                LaneBodyFutureState::Acquiring { acquire, .. } => {
                    match Pin::new(acquire).poll(cx) {
                        Poll::Pending => return Poll::Pending,
                        Poll::Ready(Err(err)) => {
                            let prev =
                                core::mem::replace(&mut this.state, LaneBodyFutureState::Done);
                            if let LaneBodyFutureState::Acquiring { reject, .. } = prev {
                                let resp = (reject.0)(err);
                                return Poll::Ready(Ok(resp.map(TrackedBody::untracked)));
                            }
                            unreachable!("checked Acquiring state");
                        }
                        Poll::Ready(Ok(permit)) => {
                            let prev =
                                core::mem::replace(&mut this.state, LaneBodyFutureState::Done);
                            if let LaneBodyFutureState::Acquiring {
                                mut service,
                                mut req,
                                ..
                            } = prev
                            {
                                let req = req.take().expect("request already taken");
                                let inner_fut = service.call(req);
                                this.state = LaneBodyFutureState::Running {
                                    inner: inner_fut,
                                    permit: Some(permit),
                                };
                            }
                        }
                    }
                }
                LaneBodyFutureState::Running { inner, permit } => {
                    let pinned_inner = unsafe { Pin::new_unchecked(inner) };
                    match pinned_inner.poll(cx) {
                        Poll::Pending => return Poll::Pending,
                        Poll::Ready(Ok(resp)) => {
                            let permit = permit.take().expect("permit already taken");
                            this.state = LaneBodyFutureState::Done;
                            return Poll::Ready(Ok(
                                resp.map(|body| TrackedBody::new(body, permit))
                            ));
                        }
                        Poll::Ready(Err(err)) => {
                            this.state = LaneBodyFutureState::Done;
                            return Poll::Ready(Err(err));
                        }
                    }
                }
                LaneBodyFutureState::Done => {
                    panic!("TokenLaneBodyFuture polled after completion");
                }
            }
        }
    }
}

impl<S, C, Req, B> Service<Req> for TokenLaneBodyService<S, C, PropagateError>
where
    S: Service<Req, Response = Response<B>> + Clone,
    B: Body,
    C: RequestClassifier<Req>,
{
    type Response = Response<PermitTrackedBody<B>>;
    type Error = TokenLaneError<S::Error>;
    type Future = TokenLaneBodyFuture<S, Req, PropagateError>;

    fn poll_ready(&mut self, cx: &mut Context<'_>) -> Poll<Result<(), Self::Error>> {
        self.inner.poll_ready(cx).map_err(TokenLaneError::Inner)
    }

    fn call(&mut self, req: Req) -> Self::Future {
        let decision = self.classifier.classify(&req);
        let mut attrs = decision.to_op_attrs();
        if let Some(ref group) = self.cancel_group {
            attrs = attrs.cancel_group(group);
        }
        let acquire = self.driver.acquire_permit_owned_with(
            &self.lane,
            decision.lane_class,
            decision.ordinal,
            attrs,
        );
        let clone = self.inner.clone();
        let ready_service = core::mem::replace(&mut self.inner, clone);
        TokenLaneBodyFuture {
            state: LaneBodyFutureState::Acquiring {
                acquire,
                service: ready_service,
                req: Some(req),
                reject: PropagateError,
            },
        }
    }
}

impl<S, C, Req, B, F> Service<Req> for TokenLaneBodyService<S, C, MapReject<F>>
where
    S: Service<Req, Response = Response<B>> + Clone,
    B: Body,
    C: RequestClassifier<Req>,
    F: Fn(SluiceError) -> Response<B> + Clone,
{
    type Response = Response<PermitTrackedBody<B>>;
    type Error = S::Error;
    type Future = TokenLaneBodyFuture<S, Req, MapReject<F>>;

    fn poll_ready(&mut self, cx: &mut Context<'_>) -> Poll<Result<(), Self::Error>> {
        self.inner.poll_ready(cx)
    }

    fn call(&mut self, req: Req) -> Self::Future {
        let decision = self.classifier.classify(&req);
        let mut attrs = decision.to_op_attrs();
        if let Some(ref group) = self.cancel_group {
            attrs = attrs.cancel_group(group);
        }
        let acquire = self.driver.acquire_permit_owned_with(
            &self.lane,
            decision.lane_class,
            decision.ordinal,
            attrs,
        );
        let clone = self.inner.clone();
        let ready_service = core::mem::replace(&mut self.inner, clone);
        TokenLaneBodyFuture {
            state: LaneBodyFutureState::Acquiring {
                acquire,
                service: ready_service,
                req: Some(req),
                reject: self.reject.clone(),
            },
        }
    }
}
