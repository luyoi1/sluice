//! [`ByteGateLayer`] and [`ByteGateService`] Tower middleware backed by Sluice
//! [`ByteGate`] and [`CqDriver`].

use core::fmt;
use core::future::Future;
use core::marker::PhantomData;
use core::pin::Pin;
use core::task::{Context, Poll};
use std::sync::Arc;

use sluice::{ByteGate, CqDriver, CqOwnedGateFuture, OwnedLease, SluiceError, TaskGroup};
use tower_layer::Layer;
use tower_service::Service;

use crate::{FixedClassifier, MapReject, PropagateError, RequestClassifier};

/// Error returned by [`ByteGateService`].
#[derive(Debug)]
pub enum ByteGateError<E> {
    /// Admission rejected by Sluice (e.g. `SLC_ERR_DEADLINE_EXCEEDED`,
    /// `SLC_ERR_OVERLOADED`, `SLC_ERR_CANCELLED`, `SLC_ERR_ENGINE_CLOSING`).
    Sluice(SluiceError),
    /// Error returned by the wrapped inner Tower service.
    Inner(E),
}

impl<E: fmt::Display> fmt::Display for ByteGateError<E> {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::Sluice(e) => write!(f, "sluice byte gate error: {e}"),
            Self::Inner(e) => fmt::Display::fmt(e, f),
        }
    }
}

impl<E: std::error::Error + 'static> std::error::Error for ByteGateError<E> {
    fn source(&self) -> Option<&(dyn std::error::Error + 'static)> {
        match self {
            Self::Sluice(e) => Some(e),
            Self::Inner(e) => Some(e),
        }
    }
}

impl<E> From<SluiceError> for ByteGateError<E> {
    #[inline]
    fn from(err: SluiceError) -> Self {
        Self::Sluice(err)
    }
}

/// Tower [`Layer`] enforcing Sluice [`ByteGate`] bounded-memory admission with
/// per-request Fast/Slow classification, priority queueing, and active deadlines.
#[derive(Clone)]
pub struct ByteGateLayer<C = FixedClassifier, R = PropagateError> {
    pub(crate) driver: Arc<CqDriver>,
    pub(crate) gate: ByteGate,
    pub(crate) classifier: C,
    pub(crate) cancel_group: Option<TaskGroup>,
    pub(crate) reject: R,
}

impl<C> ByteGateLayer<C, PropagateError> {
    /// Creates a new [`ByteGateLayer`] with a custom [`RequestClassifier`].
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

impl<C, R> ByteGateLayer<C, R> {
    /// Binds all queued admissions from this layer to a [`TaskGroup`] so callers
    /// can bulk-cancel waiting requests on shutdown or overload.
    #[inline]
    pub fn with_cancel_group(mut self, group: TaskGroup) -> Self {
        self.cancel_group = Some(group);
        self
    }

    /// Maps Sluice admission rejections into a normal response via `f` instead
    /// of wrapping errors in [`ByteGateError`], keeping `Service::Error = S::Error`
    /// (for example `Infallible` with `axum::Router::layer`).
    #[inline]
    pub fn on_reject<F, Res>(self, f: F) -> ByteGateLayer<C, MapReject<F>>
    where
        F: Fn(SluiceError) -> Res,
    {
        ByteGateLayer {
            driver: self.driver,
            gate: self.gate,
            classifier: self.classifier,
            cancel_group: self.cancel_group,
            reject: MapReject(f),
        }
    }

    /// Upgrades this layer to a [`crate::ByteGateBodyLayer`] that transfers the
    /// acquired [`OwnedLease`] into the returned `http::Response` body
    /// ([`crate::LeaseTrackedBody`]) so the byte budget stays held until the
    /// streaming body finishes, errors, or is dropped.
    #[cfg(feature = "http-body")]
    #[inline]
    pub fn track_response_body(self) -> crate::tracked_body::ByteGateBodyLayer<C, R> {
        crate::tracked_body::ByteGateBodyLayer::from_layer(self)
    }
}

impl ByteGateLayer<FixedClassifier, PropagateError> {
    /// Creates a uniform Fast-lane [`ByteGateLayer`] charging `est_bytes` per request.
    #[inline]
    pub fn uniform_fast(driver: Arc<CqDriver>, gate: ByteGate, est_bytes: i64) -> Self {
        Self::new(driver, gate, FixedClassifier::fast(est_bytes))
    }
}

impl<S, C: Clone, R: Clone> Layer<S> for ByteGateLayer<C, R> {
    type Service = ByteGateService<S, C, R>;

    fn layer(&self, inner: S) -> Self::Service {
        ByteGateService {
            inner,
            driver: Arc::clone(&self.driver),
            gate: self.gate.clone(),
            classifier: self.classifier.clone(),
            cancel_group: self.cancel_group.clone(),
            reject: self.reject.clone(),
        }
    }
}

/// Tower [`Service`] wrapping `S` with Sluice [`ByteGate`] admission control.
///
/// Does **not** require `S: Clone`: in [`Service::call`], a synchronous
/// [`ByteGate::try_acquire_owned_with`] fast path is attempted first. If
/// admission is immediately granted, the inner future is constructed and runs
/// directly; if immediately rejected (e.g. engine closing or over budget), the
/// inner service is not called; if the request must wait asynchronously, a cold
/// `S::Future` is constructed immediately (consuming `poll_ready` readiness)
/// and is **never polled** until Sluice grants the [`OwnedLease`] (and is
/// dropped unpolled if rejected or cancelled).
#[derive(Clone)]
pub struct ByteGateService<S, C = FixedClassifier, R = PropagateError> {
    inner: S,
    driver: Arc<CqDriver>,
    gate: ByteGate,
    classifier: C,
    cancel_group: Option<TaskGroup>,
    reject: R,
}

impl<S, C, R> ByteGateService<S, C, R> {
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

enum GateFutureState<Fut, R> {
    Rejected {
        err: SluiceError,
        reject: R,
    },
    Acquiring {
        acquire: CqOwnedGateFuture,
        // Cold `S::Future` constructed in `Service::call`, never pinned or
        // polled until `acquire` returns `Ok(lease)`. Dropped without ever
        // being polled on rejection or cancellation.
        inner_fut: Option<Fut>,
        reject: R,
    },
    Running {
        // Field order is load-bearing: Rust drops fields in declaration order,
        // so `inner` MUST drop before `_lease` releases the ByteGate budget.
        inner: Fut,
        _lease: OwnedLease,
    },
    Done,
}

/// Response future returned by [`ByteGateService`].
///
/// Holds the [`OwnedLease`] for the exact lifetime of the inner service future
/// and automatically releases it on completion or drop (cancellation). When
/// queued asynchronously, the inner `S::Future` is held cold and is never
/// polled until Sluice grants the lease.
pub struct ByteGateFuture<S: Service<Req>, Req, R = PropagateError> {
    state: GateFutureState<S::Future, R>,
    _marker: PhantomData<fn(S, Req)>,
}

impl<S: Service<Req>, Req, R> ByteGateFuture<S, Req, R> {
    #[inline]
    fn new(state: GateFutureState<S::Future, R>) -> Self {
        Self {
            state,
            _marker: PhantomData,
        }
    }
}

impl<S: Service<Req>, Req> Future for ByteGateFuture<S, Req, PropagateError> {
    type Output = Result<S::Response, ByteGateError<S::Error>>;

    fn poll(self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<Self::Output> {
        // SAFETY:
        // - In `Rejected`, `err`/`reject` are not structurally pinned.
        // - In `Acquiring`, `CqOwnedGateFuture` is `Unpin`, and `inner_fut` has
        //   never been pinned or polled, so moving it into `Running` is sound.
        // - In `Running`, `inner` is only polled via `Pin::new_unchecked` and
        //   never moved; setting `this.state = Done` drops `inner` in place first.
        let this = unsafe { self.get_unchecked_mut() };
        loop {
            match &mut this.state {
                GateFutureState::Rejected { err, .. } => {
                    let err = *err;
                    this.state = GateFutureState::Done;
                    return Poll::Ready(Err(ByteGateError::Sluice(err)));
                }
                GateFutureState::Acquiring { acquire, .. } => {
                    match Pin::new(acquire).poll(cx) {
                        Poll::Pending => return Poll::Pending,
                        Poll::Ready(Err(err)) => {
                            // Drops the cold `inner_fut` without ever polling it.
                            this.state = GateFutureState::Done;
                            return Poll::Ready(Err(ByteGateError::Sluice(err)));
                        }
                        Poll::Ready(Ok(lease)) => {
                            let prev = core::mem::replace(&mut this.state, GateFutureState::Done);
                            if let GateFutureState::Acquiring { mut inner_fut, .. } = prev {
                                let inner = inner_fut.take().expect("inner future already taken");
                                this.state = GateFutureState::Running {
                                    inner,
                                    _lease: lease,
                                };
                            }
                        }
                    }
                }
                GateFutureState::Running { inner, .. } => {
                    let pinned_inner = unsafe { Pin::new_unchecked(inner) };
                    match pinned_inner.poll(cx) {
                        Poll::Pending => return Poll::Pending,
                        Poll::Ready(res) => {
                            // Drops `inner` and releases `_lease` immediately.
                            this.state = GateFutureState::Done;
                            return Poll::Ready(res.map_err(ByteGateError::Inner));
                        }
                    }
                }
                GateFutureState::Done => {
                    panic!("ByteGateFuture polled after completion");
                }
            }
        }
    }
}

impl<S, Req, F> Future for ByteGateFuture<S, Req, MapReject<F>>
where
    S: Service<Req>,
    F: Fn(SluiceError) -> S::Response,
{
    type Output = Result<S::Response, S::Error>;

    fn poll(self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<Self::Output> {
        // SAFETY:
        // - In `Rejected`, `err`/`reject` are not structurally pinned.
        // - In `Acquiring`, `CqOwnedGateFuture` is `Unpin`, and `inner_fut` has
        //   never been pinned or polled, so moving it into `Running` is sound.
        // - In `Running`, `inner` is only polled via `Pin::new_unchecked` and
        //   never moved; setting `this.state = Done` drops `inner` in place first.
        let this = unsafe { self.get_unchecked_mut() };
        loop {
            match &mut this.state {
                GateFutureState::Rejected { .. } => {
                    let prev = core::mem::replace(&mut this.state, GateFutureState::Done);
                    if let GateFutureState::Rejected { err, reject } = prev {
                        return Poll::Ready(Ok((reject.0)(err)));
                    }
                    unreachable!("checked Rejected state");
                }
                GateFutureState::Acquiring { acquire, .. } => {
                    match Pin::new(acquire).poll(cx) {
                        Poll::Pending => return Poll::Pending,
                        Poll::Ready(Err(err)) => {
                            let prev = core::mem::replace(&mut this.state, GateFutureState::Done);
                            if let GateFutureState::Acquiring { reject, .. } = prev {
                                // Drops the cold `inner_fut` without ever polling it.
                                return Poll::Ready(Ok((reject.0)(err)));
                            }
                            unreachable!("checked Acquiring state");
                        }
                        Poll::Ready(Ok(lease)) => {
                            let prev = core::mem::replace(&mut this.state, GateFutureState::Done);
                            if let GateFutureState::Acquiring { mut inner_fut, .. } = prev {
                                let inner = inner_fut.take().expect("inner future already taken");
                                this.state = GateFutureState::Running {
                                    inner,
                                    _lease: lease,
                                };
                            }
                        }
                    }
                }
                GateFutureState::Running { inner, .. } => {
                    let pinned_inner = unsafe { Pin::new_unchecked(inner) };
                    match pinned_inner.poll(cx) {
                        Poll::Pending => return Poll::Pending,
                        Poll::Ready(res) => {
                            // Drops `inner` and releases `_lease` immediately.
                            this.state = GateFutureState::Done;
                            return Poll::Ready(res);
                        }
                    }
                }
                GateFutureState::Done => {
                    panic!("ByteGateFuture polled after completion");
                }
            }
        }
    }
}

impl<S, C, Req> Service<Req> for ByteGateService<S, C, PropagateError>
where
    S: Service<Req>,
    C: RequestClassifier<Req>,
{
    type Response = S::Response;
    type Error = ByteGateError<S::Error>;
    type Future = ByteGateFuture<S, Req, PropagateError>;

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
                ByteGateFuture::new(GateFutureState::Running {
                    inner,
                    _lease: lease,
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
                ByteGateFuture::new(GateFutureState::Acquiring {
                    acquire,
                    inner_fut: Some(inner_fut),
                    reject: PropagateError,
                })
            }
            Err(err) => ByteGateFuture::new(GateFutureState::Rejected {
                err,
                reject: PropagateError,
            }),
        }
    }
}

impl<S, C, Req, F> Service<Req> for ByteGateService<S, C, MapReject<F>>
where
    S: Service<Req>,
    C: RequestClassifier<Req>,
    F: Fn(SluiceError) -> S::Response + Clone,
{
    type Response = S::Response;
    type Error = S::Error;
    type Future = ByteGateFuture<S, Req, MapReject<F>>;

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
                ByteGateFuture::new(GateFutureState::Running {
                    inner,
                    _lease: lease,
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
                ByteGateFuture::new(GateFutureState::Acquiring {
                    acquire,
                    inner_fut: Some(inner_fut),
                    reject: self.reject.clone(),
                })
            }
            Err(err) => ByteGateFuture::new(GateFutureState::Rejected {
                err,
                reject: self.reject.clone(),
            }),
        }
    }
}
