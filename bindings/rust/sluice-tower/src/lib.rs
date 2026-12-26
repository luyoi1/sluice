//! Tower `Layer` and `Service` middleware backed by Sluice `ByteGate` and
//! `TokenLane` for Fast/Slow lane isolation, bounded byte budgets, priority
//! queueing, and active queue deadlines.

#![cfg_attr(docsrs, feature(doc_cfg))]

pub mod byte_gate_layer;
pub mod token_lane_layer;
#[cfg(feature = "http-body")]
pub mod tracked_body;

pub use byte_gate_layer::{ByteGateError, ByteGateFuture, ByteGateLayer, ByteGateService};
pub use token_lane_layer::{TokenLaneError, TokenLaneFuture, TokenLaneLayer, TokenLaneService};
#[cfg(feature = "http-body")]
pub use tracked_body::{
    ByteGateBodyFuture, ByteGateBodyLayer, ByteGateBodyService, LeaseTrackedBody,
    PermitTrackedBody, TokenLaneBodyFuture, TokenLaneBodyLayer, TokenLaneBodyService, TrackedBody,
};

use sluice::{LaneClass, OpAttrs, SLC_LANE_PRIO_DEFAULT};

/// Default rejection policy that surfaces Sluice admission failures as
/// [`ByteGateError::Sluice`] / [`TokenLaneError::Sluice`].
#[derive(Clone, Copy, Debug, Default)]
pub struct PropagateError;

/// Rejection policy that maps a [`sluice::SluiceError`] into a normal service
/// response (for example an HTTP `429 Too Many Requests` / `503 Service
/// Unavailable` response or gRPC `RESOURCE_EXHAUSTED`), keeping
/// `Service::Error = S::Error` (such as `Infallible` for `axum::Router`).
#[derive(Clone, Copy, Debug)]
pub struct MapReject<F>(pub F);

/// Per-request admission decision produced by a [`RequestClassifier`].
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct ClassifierDecision {
    /// Lane isolation class (`Fast` uses reserved headroom; `Slow` yields under pressure).
    pub lane_class: LaneClass,
    /// Estimated byte footprint for [`ByteGateLayer`] (ignored by [`TokenLaneLayer`]).
    pub est_bytes: i64,
    /// Lower-is-higher priority key in Sluice's priority queue.
    pub priority_key: u64,
    /// Queue wait deadline in milliseconds (`0` = no deadline).
    pub deadline_ms: u64,
    /// Logical ordinal for cancel-group ordering and trace correlation.
    pub ordinal: u32,
    /// Optional correlation trace ID for Sluice's lock-free TraceRing.
    pub trace_id: u64,
}

impl Default for ClassifierDecision {
    #[inline]
    fn default() -> Self {
        Self {
            lane_class: LaneClass::Fast,
            est_bytes: 1,
            priority_key: SLC_LANE_PRIO_DEFAULT,
            deadline_ms: 0,
            ordinal: 0,
            trace_id: 0,
        }
    }
}

impl ClassifierDecision {
    /// Converts this decision into an [`OpAttrs`] builder.
    #[inline]
    pub fn to_op_attrs(&self) -> OpAttrs {
        OpAttrs::new()
            .priority(self.priority_key)
            .deadline_ms(self.deadline_ms)
            .trace_id(self.trace_id)
    }
}

/// Classifies an incoming Tower request into a Sluice lane class, byte estimate,
/// priority key, and optional active queue deadline.
pub trait RequestClassifier<Req> {
    fn classify(&self, req: &Req) -> ClassifierDecision;
}

/// Static classifier applying a fixed [`ClassifierDecision`] to every request.
#[derive(Clone, Copy, Debug)]
pub struct FixedClassifier {
    decision: ClassifierDecision,
}

impl FixedClassifier {
    #[inline]
    pub const fn new(decision: ClassifierDecision) -> Self {
        Self { decision }
    }

    #[inline]
    pub const fn fast(est_bytes: i64) -> Self {
        Self {
            decision: ClassifierDecision {
                lane_class: LaneClass::Fast,
                est_bytes,
                priority_key: SLC_LANE_PRIO_DEFAULT,
                deadline_ms: 0,
                ordinal: 0,
                trace_id: 0,
            },
        }
    }

    #[inline]
    pub const fn slow(est_bytes: i64, deadline_ms: u64) -> Self {
        Self {
            decision: ClassifierDecision {
                lane_class: LaneClass::Slow,
                est_bytes,
                priority_key: SLC_LANE_PRIO_DEFAULT,
                deadline_ms,
                ordinal: 0,
                trace_id: 0,
            },
        }
    }
}

impl<Req> RequestClassifier<Req> for FixedClassifier {
    #[inline]
    fn classify(&self, _req: &Req) -> ClassifierDecision {
        self.decision
    }
}

/// Closure-backed [`RequestClassifier`].
#[derive(Clone, Copy, Debug)]
pub struct FnClassifier<F>(pub F);

impl<Req, F> RequestClassifier<Req> for FnClassifier<F>
where
    F: Fn(&Req) -> ClassifierDecision,
{
    #[inline]
    fn classify(&self, req: &Req) -> ClassifierDecision {
        (self.0)(req)
    }
}
