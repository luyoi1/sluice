//! [`ByteGateLayer`] and [`ByteGateService`] Tower middleware backed by Sluice
//! [`ByteGate`] and [`TokioCqDriver`].

use core::fmt;
use core::future::Future;
use core::pin::Pin;
use core::task::{Context, Poll};
use std::sync::Arc;

use sluice::tokio_cq::TokioCqDriver;
use sluice::{ByteGate, OwnedLease, SluiceError, TaskGroup, TokioOwnedGateFuture};
use tower_layer::Layer;
use tower_service::Service;

use crate::{FixedClassifier, RequestClassifier};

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
pub struct ByteGateLayer<C = FixedClassifier> {
    driver: Arc<TokioCqDriver>,
    gate: ByteGate,
    classifier: C,
    cancel_group: Option<TaskGroup>,
}

impl<C> ByteGateLayer<C> {
    /// Creates a new [`ByteGateLayer`] with a custom [`RequestClassifier`].
    #[inline]
    pub fn new(driver: Arc<TokioCqDriver>, gate: ByteGate, classifier: C) -> Self {
        Self {
            driver,
            gate,
            classifier,
            cancel_group: None,
        }
    }

    /// Binds all queued admissions from this layer to a [`TaskGroup`] so callers
    /// can bulk-cancel waiting requests on shutdown or overload.
    #[inline]
    pub fn with_cancel_group(mut self, group: TaskGroup) -> Self {
        self.cancel_group = Some(group);
        self
    }
}

impl ByteGateLayer<FixedClassifier> {
    /// Creates a uniform Fast-lane [`ByteGateLayer`] charging `est_bytes` per request.
    #[inline]
    pub fn uniform_fast(driver: Arc<TokioCqDriver>, gate: ByteGate, est_bytes: i64) -> Self {
        Self::new(driver, gate, FixedClassifier::fast(est_bytes))
    }
}

impl<S, C: Clone> Layer<S> for ByteGateLayer<C> {
    type Service = ByteGateService<S, C>;

    fn layer(&self, inner: S) -> Self::Service {
        ByteGateService {
            inner,
            driver: Arc::clone(&self.driver),
            gate: self.gate.clone(),
            classifier: self.classifier.clone(),
            cancel_group: self.cancel_group.clone(),
        }
    }
}

/// Tower [`Service`] wrapping `S` with Sluice [`ByteGate`] admission control.
#[derive(Clone)]
pub struct ByteGateService<S, C = FixedClassifier> {
    inner: S,
    driver: Arc<TokioCqDriver>,
    gate: ByteGate,
    classifier: C,
    cancel_group: Option<TaskGroup>,
}

impl<S, C> ByteGateService<S, C> {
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

enum GateFutureState<S: Service<Req>, Req> {
    Acquiring {
        acquire: TokioOwnedGateFuture,
        service: S,
        req: Option<Req>,
    },
    Running {
        // Field order is load-bearing: Rust drops fields in declaration order,
        // so `inner` MUST drop before `_lease` releases the ByteGate budget.
        inner: S::Future,
        _lease: OwnedLease,
    },
    Done,
}

/// Response future returned by [`ByteGateService`].
///
/// Holds the [`OwnedLease`] for the exact lifetime of the inner service future
/// and automatically releases it on completion or drop (cancellation).
pub struct ByteGateFuture<S: Service<Req>, Req> {
    state: GateFutureState<S, Req>,
}

impl<S: Service<Req>, Req> Future for ByteGateFuture<S, Req> {
    type Output = Result<S::Response, ByteGateError<S::Error>>;

    fn poll(self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<Self::Output> {
        // SAFETY:
        // - In `Acquiring`, `TokioOwnedGateFuture` is `Unpin` and `service`/`req` are
        //   never structurally pinned, so transitioning to `Running` is sound.
        // - In `Running`, `inner` is only polled via `Pin::new_unchecked` and never
        //   moved; setting `*state = Done` drops `inner` in place first.
        let this = unsafe { self.get_unchecked_mut() };
        loop {
            match &mut this.state {
                GateFutureState::Acquiring { acquire, .. } => {
                    match Pin::new(acquire).poll(cx) {
                        Poll::Pending => return Poll::Pending,
                        Poll::Ready(Err(err)) => {
                            this.state = GateFutureState::Done;
                            return Poll::Ready(Err(ByteGateError::Sluice(err)));
                        }
                        Poll::Ready(Ok(lease)) => {
                            let prev = core::mem::replace(&mut this.state, GateFutureState::Done);
                            if let GateFutureState::Acquiring {
                                mut service,
                                mut req,
                                ..
                            } = prev
                            {
                                let req = req.take().expect("request already taken");
                                let inner_fut = service.call(req);
                                this.state = GateFutureState::Running {
                                    _lease: lease,
                                    inner: inner_fut,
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

impl<S, C, Req> Service<Req> for ByteGateService<S, C>
where
    S: Service<Req> + Clone,
    C: RequestClassifier<Req>,
{
    type Response = S::Response;
    type Error = ByteGateError<S::Error>;
    type Future = ByteGateFuture<S, Req>;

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
        // Preserve Tower's ready-service invariant via clone-and-replace.
        let clone = self.inner.clone();
        let ready_service = core::mem::replace(&mut self.inner, clone);
        ByteGateFuture {
            state: GateFutureState::Acquiring {
                acquire,
                service: ready_service,
                req: Some(req),
            },
        }
    }
}
