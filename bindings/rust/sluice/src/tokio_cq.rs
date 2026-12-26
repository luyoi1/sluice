//! Backwards-compatible Tokio CompletionQueue re-exports (`feature = "tokio"`).
//!
//! The runtime-agnostic driver and futures now live unconditionally in
//! [`crate::cq_driver`].

pub type TokioCqDriver = crate::cq_driver::CqDriver;
pub type TokioGateFuture<'g> = crate::cq_driver::CqGateAcquireFuture<'g>;
pub type TokioLaneFuture<'l> = crate::cq_driver::CqLaneRunFuture<'l>;
pub type TokioSleepFuture = crate::cq_driver::CqTimerFuture;
pub type TokioWindowWatchFuture = crate::cq_driver::CqWindowWatchFuture;
pub type TokioGroupDrainedFuture = crate::cq_driver::CqGroupDrainFuture;
