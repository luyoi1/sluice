//! [`TokenLaneLayer`] and [`TokenLaneService`] Tower middleware backed by Sluice
//! [`TokenLane`] and [`TokioCqDriver`].

use core::fmt;
use core::future::Future;
use core::pin::Pin;
use core::task::{Context, Poll};
use std::sync::Arc;

use sluice::tokio_cq::TokioCqDriver;
use sluice::{LaneClass, OwnedPermit, SluiceError, TaskGroup, TokenLane, TokioOwnedLaneFuture};
use tower_layer::Layer;
use tower_service::Service;

use crate::{ClassifierDecision, FixedClassifier, MapReject, PropagateError, RequestClassifier};

/// Error returned by [`TokenLaneService`].
#[derive(Debug)]
pub enum TokenLaneError<E> {
    /// Concurrency permit admission rejected by Sluice (e.g. `SLC_ERR_DEADLINE_EXCEEDED`,
    /// `SLC_ERR_OVERLOADED`, `SLC_ERR_CANCELLED`, `SLC_ERR_ENGINE_CLOSING`).
    Sluice(SluiceError),
    /// Error returned by the wrapped inner Tower service.
    Inner(E),
}

impl<E: fmt::Display> fmt::Display for TokenLaneError<E> {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::Sluice(e) => write!(f, "sluice token lane error: {e}"),
            Self::Inner(e) => fmt::Display::fmt(e, f),
        }
    }
}

impl<E: std::error::Error + 'static> std::error::Error for TokenLaneError<E> {
    fn source(&self) -> Option<&(dyn std::error::Error + 'static)> {
        match self {
            Self::Sluice(e) => Some(e),
            Self::Inner(e) => Some(e),
        }
    }
}

impl<E> From<SluiceError> for TokenLaneError<E> {
    #[inline]
    fn from(err: SluiceError) -> Self {
        Self::Sluice(err)
    }
}

/// Tower [`Layer`] enforcing Sluice [`TokenLane`] bounded concurrency with
/// Fast/Slow permit reservation (`fast_reserve_k`), priority queueing, and
/// active queue deadlines.
#[derive(Clone)]
pub struct TokenLaneLayer<C = FixedClassifier, R = PropagateError> {
    pub(crate) driver: Arc<TokioCqDriver>,
    pub(crate) lane: TokenLane,
    pub(crate) classifier: C,
    pub(crate) cancel_group: Option<TaskGroup>,
    pub(crate) reject: R,
}

impl<C> TokenLaneLayer<C, PropagateError> {
    /// Creates a new [`TokenLaneLayer`] with a custom [`RequestClassifier`].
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

impl<C, R> TokenLaneLayer<C, R> {
    /// Binds all queued permit acquires from this layer to a [`TaskGroup`].
    #[inline]
    pub fn with_cancel_group(mut self, group: TaskGroup) -> Self {
        self.cancel_group = Some(group);
        self
    }

    /// Maps Sluice admission rejections into a normal response via `f` instead
    /// of wrapping errors in [`TokenLaneError`], keeping `Service::Error = S::Error`
    /// (for example `Infallible` with `axum::Router::layer`).
    #[inline]
    pub fn on_reject<F, Res>(self, f: F) -> TokenLaneLayer<C, MapReject<F>>
    where
        F: Fn(SluiceError) -> Res,
    {
        TokenLaneLayer {
            driver: self.driver,
            lane: self.lane,
            classifier: self.classifier,
            cancel_group: self.cancel_group,
            reject: MapReject(f),
        }
    }

    /// Upgrades this layer to a [`crate::TokenLaneBodyLayer`] that transfers the
    /// acquired [`OwnedPermit`] into the returned `http::Response` body
    /// ([`crate::PermitTrackedBody`]) so the concurrency permit stays held until
    /// the streaming body finishes, errors, or is dropped.
    #[cfg(feature = "http-body")]
    #[inline]
    pub fn track_response_body(self) -> crate::tracked_body::TokenLaneBodyLayer<C, R> {
        crate::tracked_body::TokenLaneBodyLayer::from_layer(self)
    }
}

impl TokenLaneLayer<FixedClassifier, PropagateError> {
    /// Creates a uniform [`TokenLaneLayer`] assigning every request to `lane_class`.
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

impl<S, C: Clone, R: Clone> Layer<S> for TokenLaneLayer<C, R> {
    type Service = TokenLaneService<S, C, R>;

    fn layer(&self, inner: S) -> Self::Service {
        TokenLaneService {
            inner,
            driver: Arc::clone(&self.driver),
            lane: self.lane.clone(),
            classifier: self.classifier.clone(),
            cancel_group: self.cancel_group.clone(),
            reject: self.reject.clone(),
        }
    }
}

/// Tower [`Service`] wrapping `S` with Sluice [`TokenLane`] concurrency control.
#[derive(Clone)]
pub struct TokenLaneService<S, C = FixedClassifier, R = PropagateError> {
    inner: S,
    driver: Arc<TokioCqDriver>,
    lane: TokenLane,
    classifier: C,
    cancel_group: Option<TaskGroup>,
    reject: R,
}

impl<S, C, R> TokenLaneService<S, C, R> {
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

enum LaneFutureState<S: Service<Req>, Req, R> {
    Acquiring {
        acquire: TokioOwnedLaneFuture,
        service: S,
        req: Option<Req>,
        reject: R,
    },
    Running {
        // Field order is load-bearing: Rust drops fields in declaration order,
        // so `inner` MUST drop before `_permit` releases the TokenLane permit.
        inner: S::Future,
        _permit: OwnedPermit,
    },
    Done,
}

/// Response future returned by [`TokenLaneService`].
///
/// Holds the [`OwnedPermit`] for the exact lifetime of the inner service future
/// and automatically releases it on completion or drop (cancellation).
pub struct TokenLaneFuture<S: Service<Req>, Req, R = PropagateError> {
    state: LaneFutureState<S, Req, R>,
}

impl<S: Service<Req>, Req> Future for TokenLaneFuture<S, Req, PropagateError> {
    type Output = Result<S::Response, TokenLaneError<S::Error>>;

    fn poll(self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<Self::Output> {
        // SAFETY: Same structural-pinning discipline as `ByteGateFuture`:
        // `TokioOwnedLaneFuture` is `Unpin` and `service`/`req`/`reject` are never
        // structurally pinned; `inner` is only accessed via `Pin::new_unchecked`
        // and dropped in place on completion or drop.
        let this = unsafe { self.get_unchecked_mut() };
        loop {
            match &mut this.state {
                LaneFutureState::Acquiring { acquire, .. } => {
                    match Pin::new(acquire).poll(cx) {
                        Poll::Pending => return Poll::Pending,
                        Poll::Ready(Err(err)) => {
                            this.state = LaneFutureState::Done;
                            return Poll::Ready(Err(TokenLaneError::Sluice(err)));
                        }
                        Poll::Ready(Ok(permit)) => {
                            let prev = core::mem::replace(&mut this.state, LaneFutureState::Done);
                            if let LaneFutureState::Acquiring {
                                mut service,
                                mut req,
                                ..
                            } = prev
                            {
                                let req = req.take().expect("request already taken");
                                let inner_fut = service.call(req);
                                this.state = LaneFutureState::Running {
                                    _permit: permit,
                                    inner: inner_fut,
                                };
                            }
                        }
                    }
                }
                LaneFutureState::Running { inner, .. } => {
                    let pinned_inner = unsafe { Pin::new_unchecked(inner) };
                    match pinned_inner.poll(cx) {
                        Poll::Pending => return Poll::Pending,
                        Poll::Ready(res) => {
                            this.state = LaneFutureState::Done;
                            return Poll::Ready(res.map_err(TokenLaneError::Inner));
                        }
                    }
                }
                LaneFutureState::Done => {
                    panic!("TokenLaneFuture polled after completion");
                }
            }
        }
    }
}

impl<S, Req, F> Future for TokenLaneFuture<S, Req, MapReject<F>>
where
    S: Service<Req>,
    F: Fn(SluiceError) -> S::Response,
{
    type Output = Result<S::Response, S::Error>;

    fn poll(self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<Self::Output> {
        // SAFETY: Same structural-pinning discipline as `ByteGateFuture`:
        // `TokioOwnedLaneFuture` is `Unpin` and `service`/`req`/`reject` are never
        // structurally pinned; `inner` is only accessed via `Pin::new_unchecked`
        // and dropped in place on completion or drop.
        let this = unsafe { self.get_unchecked_mut() };
        loop {
            match &mut this.state {
                LaneFutureState::Acquiring { acquire, .. } => {
                    match Pin::new(acquire).poll(cx) {
                        Poll::Pending => return Poll::Pending,
                        Poll::Ready(Err(err)) => {
                            let prev = core::mem::replace(&mut this.state, LaneFutureState::Done);
                            if let LaneFutureState::Acquiring { reject, .. } = prev {
                                return Poll::Ready(Ok((reject.0)(err)));
                            }
                            unreachable!("checked Acquiring state");
                        }
                        Poll::Ready(Ok(permit)) => {
                            let prev = core::mem::replace(&mut this.state, LaneFutureState::Done);
                            if let LaneFutureState::Acquiring {
                                mut service,
                                mut req,
                                ..
                            } = prev
                            {
                                let req = req.take().expect("request already taken");
                                let inner_fut = service.call(req);
                                this.state = LaneFutureState::Running {
                                    _permit: permit,
                                    inner: inner_fut,
                                };
                            }
                        }
                    }
                }
                LaneFutureState::Running { inner, .. } => {
                    let pinned_inner = unsafe { Pin::new_unchecked(inner) };
                    match pinned_inner.poll(cx) {
                        Poll::Pending => return Poll::Pending,
                        Poll::Ready(res) => {
                            this.state = LaneFutureState::Done;
                            return Poll::Ready(res);
                        }
                    }
                }
                LaneFutureState::Done => {
                    panic!("TokenLaneFuture polled after completion");
                }
            }
        }
    }
}

impl<S, C, Req> Service<Req> for TokenLaneService<S, C, PropagateError>
where
    S: Service<Req> + Clone,
    C: RequestClassifier<Req>,
{
    type Response = S::Response;
    type Error = TokenLaneError<S::Error>;
    type Future = TokenLaneFuture<S, Req, PropagateError>;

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
        TokenLaneFuture {
            state: LaneFutureState::Acquiring {
                acquire,
                service: ready_service,
                req: Some(req),
                reject: PropagateError,
            },
        }
    }
}

impl<S, C, Req, F> Service<Req> for TokenLaneService<S, C, MapReject<F>>
where
    S: Service<Req> + Clone,
    C: RequestClassifier<Req>,
    F: Fn(SluiceError) -> S::Response + Clone,
{
    type Response = S::Response;
    type Error = S::Error;
    type Future = TokenLaneFuture<S, Req, MapReject<F>>;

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
        TokenLaneFuture {
            state: LaneFutureState::Acquiring {
                acquire,
                service: ready_service,
                req: Some(req),
                reject: self.reject.clone(),
            },
        }
    }
}
