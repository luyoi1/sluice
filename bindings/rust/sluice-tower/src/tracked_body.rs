//! Streaming HTTP response-body guard ([`TrackedBody`]) and body-tracking
//! Tower middleware ([`ByteGateBodyLayer`] / [`TokenLaneBodyLayer`]) for
//! holding a Sluice [`OwnedLease`] or [`OwnedPermit`] across the entire
//! response-body stream lifetime.

use core::fmt;
use core::future::Future;
use core::marker::PhantomData;
use core::pin::Pin;
use core::task::{Context, Poll};
use std::sync::Arc;

use http::Response;
use http_body::{Body, Frame, SizeHint};
use sluice::{
    ByteGate, CqDriver, CqOwnedGateFuture, CqOwnedLaneFuture, LaneClass, OwnedLease, OwnedPermit,
    SluiceError, TaskGroup, TokenLane,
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

impl<B> TrackedBody<B, OwnedLease> {
    /// Shrinks the held [`OwnedLease`] byte reservation to `actual_bytes`,
    /// immediately returning excess over-estimated byte credit to the backing
    /// [`ByteGate`].
    ///
    /// If the guard has already been released (e.g. stream finished/errored) or
    /// the body is untracked ([`TrackedBody::untracked`]), this is a no-op
    /// returning `Ok(())`.
    #[inline]
    pub fn shrink(&mut self, actual_bytes: i64) -> Result<(), SluiceError> {
        match self.guard.as_mut() {
            Some(lease) => lease.shrink(actual_bytes),
            None => Ok(()),
        }
    }

    /// Pinned variant of [`TrackedBody::shrink`] for callers holding
    /// `Pin<&mut Self>` (such as custom [`http_body::Body`] wrappers).
    ///
    /// If the guard has already been released or the body is untracked, this is
    /// a no-op returning `Ok(())`.
    #[inline]
    pub fn shrink_pinned(self: Pin<&mut Self>, actual_bytes: i64) -> Result<(), SluiceError> {
        // SAFETY: `guard` is `Option<OwnedLease>` (`Unpin`) and is never
        // structurally pinned; `self.inner` is not moved.
        let this = unsafe { self.get_unchecked_mut() };
        this.shrink(actual_bytes)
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
    driver: Arc<CqDriver>,
    gate: ByteGate,
    classifier: C,
    cancel_group: Option<TaskGroup>,
    reject: R,
}

impl<C> ByteGateBodyLayer<C, PropagateError> {
    /// Creates a new [`ByteGateBodyLayer`] with a custom [`RequestClassifier`].
    #[inline]
    pub fn new(driver: Arc<CqDriver>, gate: ByteGate, classifier: C) -> Self {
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
    pub fn uniform_fast(driver: Arc<CqDriver>, gate: ByteGate, est_bytes: i64) -> Self {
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
///
/// Does **not** require `S: Clone`: in [`Service::call`], a synchronous
/// [`ByteGate::try_acquire_owned_with`] fast path is attempted first. When
/// queued asynchronously, a cold `S::Future` is constructed immediately
/// (consuming `poll_ready` readiness) and is **never polled** until Sluice
/// grants the [`OwnedLease`].
#[derive(Clone)]
pub struct ByteGateBodyService<S, C = FixedClassifier, R = PropagateError> {
    inner: S,
    driver: Arc<CqDriver>,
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

enum GateBodyFutureState<Fut, R> {
    Rejected {
        err: SluiceError,
        reject: R,
    },
    Acquiring {
        acquire: CqOwnedGateFuture,
        // Cold `S::Future` constructed in `Service::call`, never pinned or
        // polled until `acquire` returns `Ok(lease)`. Dropped unpolled on
        // rejection or cancellation.
        inner_fut: Option<Fut>,
        reject: R,
    },
    Running {
        // Field order is load-bearing: Rust drops fields in declaration order,
        // so `inner` MUST drop before `lease` releases the ByteGate budget.
        inner: Fut,
        lease: Option<OwnedLease>,
    },
    Done,
}

/// Response future returned by [`ByteGateBodyService`].
///
/// Holds the [`OwnedLease`] while awaiting response headers and transfers it
/// into [`LeaseTrackedBody`] when `Ok(resp)` is produced, or releases it
/// immediately on error or early drop. When queued asynchronously, the inner
/// `S::Future` is held cold and is never polled until Sluice grants the lease.
pub struct ByteGateBodyFuture<S: Service<Req>, Req, R = PropagateError> {
    state: GateBodyFutureState<S::Future, R>,
    _marker: PhantomData<fn(S, Req)>,
}

impl<S: Service<Req>, Req, R> ByteGateBodyFuture<S, Req, R> {
    #[inline]
    fn new(state: GateBodyFutureState<S::Future, R>) -> Self {
        Self {
            state,
            _marker: PhantomData,
        }
    }
}

impl<S, Req, B> Future for ByteGateBodyFuture<S, Req, PropagateError>
where
    S: Service<Req, Response = Response<B>>,
    B: Body,
{
    type Output = Result<Response<LeaseTrackedBody<B>>, ByteGateError<S::Error>>;

    fn poll(self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<Self::Output> {
        // SAFETY:
        // - In `Rejected`, `err`/`reject` are not structurally pinned.
        // - In `Acquiring`, `CqOwnedGateFuture` is `Unpin` and `inner_fut` has
        //   never been pinned or polled, so moving it into `Running` is sound.
        // - In `Running`, `inner` is only polled via `Pin::new_unchecked` and
        //   never moved; `lease` is `Option<OwnedLease>` (`Unpin`) and may be
        //   taken on `Ok(resp)` before `this.state = Done` drops `inner` in place.
        let this = unsafe { self.get_unchecked_mut() };
        loop {
            match &mut this.state {
                GateBodyFutureState::Rejected { err, .. } => {
                    let err = *err;
                    this.state = GateBodyFutureState::Done;
                    return Poll::Ready(Err(ByteGateError::Sluice(err)));
                }
                GateBodyFutureState::Acquiring { acquire, .. } => {
                    match Pin::new(acquire).poll(cx) {
                        Poll::Pending => return Poll::Pending,
                        Poll::Ready(Err(err)) => {
                            // Drops the cold `inner_fut` without ever polling it.
                            this.state = GateBodyFutureState::Done;
                            return Poll::Ready(Err(ByteGateError::Sluice(err)));
                        }
                        Poll::Ready(Ok(lease)) => {
                            let prev =
                                core::mem::replace(&mut this.state, GateBodyFutureState::Done);
                            if let GateBodyFutureState::Acquiring { mut inner_fut, .. } = prev {
                                let inner = inner_fut.take().expect("inner future already taken");
                                this.state = GateBodyFutureState::Running {
                                    inner,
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
                GateBodyFutureState::Rejected { .. } => {
                    let prev = core::mem::replace(&mut this.state, GateBodyFutureState::Done);
                    if let GateBodyFutureState::Rejected { err, reject } = prev {
                        let resp = (reject.0)(err);
                        return Poll::Ready(Ok(resp.map(TrackedBody::untracked)));
                    }
                    unreachable!("checked Rejected state");
                }
                GateBodyFutureState::Acquiring { acquire, .. } => {
                    match Pin::new(acquire).poll(cx) {
                        Poll::Pending => return Poll::Pending,
                        Poll::Ready(Err(err)) => {
                            let prev =
                                core::mem::replace(&mut this.state, GateBodyFutureState::Done);
                            if let GateBodyFutureState::Acquiring { reject, .. } = prev {
                                // Drops the cold `inner_fut` without ever polling it.
                                let resp = (reject.0)(err);
                                return Poll::Ready(Ok(resp.map(TrackedBody::untracked)));
                            }
                            unreachable!("checked Acquiring state");
                        }
                        Poll::Ready(Ok(lease)) => {
                            let prev =
                                core::mem::replace(&mut this.state, GateBodyFutureState::Done);
                            if let GateBodyFutureState::Acquiring { mut inner_fut, .. } = prev {
                                let inner = inner_fut.take().expect("inner future already taken");
                                this.state = GateBodyFutureState::Running {
                                    inner,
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
    S: Service<Req, Response = Response<B>>,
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
        match self.gate.try_acquire_owned_with(
            decision.est_bytes,
            decision.lane_class,
            decision.ordinal,
            &attrs,
        ) {
            Ok(Some(lease)) => {
                let inner = self.inner.call(req);
                ByteGateBodyFuture::new(GateBodyFutureState::Running {
                    inner,
                    lease: Some(lease),
                })
            }
            Ok(None) => {
                let acquire = self.driver.acquire_lease_owned_with(
                    &self.gate,
                    decision.est_bytes,
                    decision.lane_class,
                    decision.ordinal,
                    attrs,
                );
                let inner_fut = self.inner.call(req);
                ByteGateBodyFuture::new(GateBodyFutureState::Acquiring {
                    acquire,
                    inner_fut: Some(inner_fut),
                    reject: PropagateError,
                })
            }
            Err(err) => ByteGateBodyFuture::new(GateBodyFutureState::Rejected {
                err,
                reject: PropagateError,
            }),
        }
    }
}

impl<S, C, Req, B, F> Service<Req> for ByteGateBodyService<S, C, MapReject<F>>
where
    S: Service<Req, Response = Response<B>>,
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
        match self.gate.try_acquire_owned_with(
            decision.est_bytes,
            decision.lane_class,
            decision.ordinal,
            &attrs,
        ) {
            Ok(Some(lease)) => {
                let inner = self.inner.call(req);
                ByteGateBodyFuture::new(GateBodyFutureState::Running {
                    inner,
                    lease: Some(lease),
                })
            }
            Ok(None) => {
                let acquire = self.driver.acquire_lease_owned_with(
                    &self.gate,
                    decision.est_bytes,
                    decision.lane_class,
                    decision.ordinal,
                    attrs,
                );
                let inner_fut = self.inner.call(req);
                ByteGateBodyFuture::new(GateBodyFutureState::Acquiring {
                    acquire,
                    inner_fut: Some(inner_fut),
                    reject: self.reject.clone(),
                })
            }
            Err(err) => ByteGateBodyFuture::new(GateBodyFutureState::Rejected {
                err,
                reject: self.reject.clone(),
            }),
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
    driver: Arc<CqDriver>,
    lane: TokenLane,
    classifier: C,
    cancel_group: Option<TaskGroup>,
    reject: R,
}

impl<C> TokenLaneBodyLayer<C, PropagateError> {
    /// Creates a new [`TokenLaneBodyLayer`] with a custom [`RequestClassifier`].
    #[inline]
    pub fn new(driver: Arc<CqDriver>, lane: TokenLane, classifier: C) -> Self {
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
    pub fn uniform(driver: Arc<CqDriver>, lane: TokenLane, lane_class: LaneClass) -> Self {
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
///
/// Does **not** require `S: Clone`: in [`Service::call`], a synchronous
/// [`TokenLane::try_acquire_permit_owned_with`] fast path is attempted first.
/// When queued asynchronously, a cold `S::Future` is constructed immediately
/// (consuming `poll_ready` readiness) and is **never polled** until Sluice
/// grants the [`OwnedPermit`].
#[derive(Clone)]
pub struct TokenLaneBodyService<S, C = FixedClassifier, R = PropagateError> {
    inner: S,
    driver: Arc<CqDriver>,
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

enum LaneBodyFutureState<Fut, R> {
    Rejected {
        err: SluiceError,
        reject: R,
    },
    Acquiring {
        acquire: CqOwnedLaneFuture,
        // Cold `S::Future` constructed in `Service::call`, never pinned or
        // polled until `acquire` returns `Ok(permit)`. Dropped unpolled on
        // rejection or cancellation.
        inner_fut: Option<Fut>,
        reject: R,
    },
    Running {
        // Field order is load-bearing: Rust drops fields in declaration order,
        // so `inner` MUST drop before `permit` releases the TokenLane permit.
        inner: Fut,
        permit: Option<OwnedPermit>,
    },
    Done,
}

/// Response future returned by [`TokenLaneBodyService`].
///
/// Holds the [`OwnedPermit`] while awaiting response headers and transfers it
/// into [`PermitTrackedBody`] when `Ok(resp)` is produced, or releases it
/// immediately on error or early drop. When queued asynchronously, the inner
/// `S::Future` is held cold and is never polled until Sluice grants the permit.
pub struct TokenLaneBodyFuture<S: Service<Req>, Req, R = PropagateError> {
    state: LaneBodyFutureState<S::Future, R>,
    _marker: PhantomData<fn(S, Req)>,
}

impl<S: Service<Req>, Req, R> TokenLaneBodyFuture<S, Req, R> {
    #[inline]
    fn new(state: LaneBodyFutureState<S::Future, R>) -> Self {
        Self {
            state,
            _marker: PhantomData,
        }
    }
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
                LaneBodyFutureState::Rejected { err, .. } => {
                    let err = *err;
                    this.state = LaneBodyFutureState::Done;
                    return Poll::Ready(Err(TokenLaneError::Sluice(err)));
                }
                LaneBodyFutureState::Acquiring { acquire, .. } => {
                    match Pin::new(acquire).poll(cx) {
                        Poll::Pending => return Poll::Pending,
                        Poll::Ready(Err(err)) => {
                            // Drops the cold `inner_fut` without ever polling it.
                            this.state = LaneBodyFutureState::Done;
                            return Poll::Ready(Err(TokenLaneError::Sluice(err)));
                        }
                        Poll::Ready(Ok(permit)) => {
                            let prev =
                                core::mem::replace(&mut this.state, LaneBodyFutureState::Done);
                            if let LaneBodyFutureState::Acquiring { mut inner_fut, .. } = prev {
                                let inner = inner_fut.take().expect("inner future already taken");
                                this.state = LaneBodyFutureState::Running {
                                    inner,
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
                LaneBodyFutureState::Rejected { .. } => {
                    let prev = core::mem::replace(&mut this.state, LaneBodyFutureState::Done);
                    if let LaneBodyFutureState::Rejected { err, reject } = prev {
                        let resp = (reject.0)(err);
                        return Poll::Ready(Ok(resp.map(TrackedBody::untracked)));
                    }
                    unreachable!("checked Rejected state");
                }
                LaneBodyFutureState::Acquiring { acquire, .. } => {
                    match Pin::new(acquire).poll(cx) {
                        Poll::Pending => return Poll::Pending,
                        Poll::Ready(Err(err)) => {
                            let prev =
                                core::mem::replace(&mut this.state, LaneBodyFutureState::Done);
                            if let LaneBodyFutureState::Acquiring { reject, .. } = prev {
                                // Drops the cold `inner_fut` without ever polling it.
                                let resp = (reject.0)(err);
                                return Poll::Ready(Ok(resp.map(TrackedBody::untracked)));
                            }
                            unreachable!("checked Acquiring state");
                        }
                        Poll::Ready(Ok(permit)) => {
                            let prev =
                                core::mem::replace(&mut this.state, LaneBodyFutureState::Done);
                            if let LaneBodyFutureState::Acquiring { mut inner_fut, .. } = prev {
                                let inner = inner_fut.take().expect("inner future already taken");
                                this.state = LaneBodyFutureState::Running {
                                    inner,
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
    S: Service<Req, Response = Response<B>>,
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
        match self.lane.try_acquire_permit_owned_with(
            decision.lane_class,
            decision.ordinal,
            &attrs,
        ) {
            Ok(Some(permit)) => {
                let inner = self.inner.call(req);
                TokenLaneBodyFuture::new(LaneBodyFutureState::Running {
                    inner,
                    permit: Some(permit),
                })
            }
            Ok(None) => {
                let acquire = self.driver.acquire_permit_owned_with(
                    &self.lane,
                    decision.lane_class,
                    decision.ordinal,
                    attrs,
                );
                let inner_fut = self.inner.call(req);
                TokenLaneBodyFuture::new(LaneBodyFutureState::Acquiring {
                    acquire,
                    inner_fut: Some(inner_fut),
                    reject: PropagateError,
                })
            }
            Err(err) => TokenLaneBodyFuture::new(LaneBodyFutureState::Rejected {
                err,
                reject: PropagateError,
            }),
        }
    }
}

impl<S, C, Req, B, F> Service<Req> for TokenLaneBodyService<S, C, MapReject<F>>
where
    S: Service<Req, Response = Response<B>>,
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
        match self.lane.try_acquire_permit_owned_with(
            decision.lane_class,
            decision.ordinal,
            &attrs,
        ) {
            Ok(Some(permit)) => {
                let inner = self.inner.call(req);
                TokenLaneBodyFuture::new(LaneBodyFutureState::Running {
                    inner,
                    permit: Some(permit),
                })
            }
            Ok(None) => {
                let acquire = self.driver.acquire_permit_owned_with(
                    &self.lane,
                    decision.lane_class,
                    decision.ordinal,
                    attrs,
                );
                let inner_fut = self.inner.call(req);
                TokenLaneBodyFuture::new(LaneBodyFutureState::Acquiring {
                    acquire,
                    inner_fut: Some(inner_fut),
                    reject: self.reject.clone(),
                })
            }
            Err(err) => TokenLaneBodyFuture::new(LaneBodyFutureState::Rejected {
                err,
                reject: self.reject.clone(),
            }),
        }
    }
}
