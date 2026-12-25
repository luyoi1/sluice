// Sluice C++20 Named Module interface for modules/control (`export module sluice.control;`, v1.3.0).

module;

#include <sluice/control/adaptive.hpp>
#include <sluice/control/circuit_breaker.hpp>
#include <sluice/control/codel.hpp>
#include <sluice/control/committer_ingress.hpp>
#include <sluice/control/fair_quota.hpp>
#include <sluice/control/gcra.hpp>
#include <sluice/control/hedge.hpp>
#include <sluice/control/histogram_delta.hpp>
#include <sluice/control/priority_shedder.hpp>
#include <sluice/control/tenant_quota.hpp>

export module sluice.control;

export import sluice;

export namespace sluice {
namespace control {

using ::sluice::control::AimdPolicy;
using ::sluice::control::GradientPolicy;
using ::sluice::control::PidPolicy;
using ::sluice::control::AdaptiveGateController;
using ::sluice::control::AdaptiveLaneController;
using ::sluice::control::CommitterIngressController;
using ::sluice::control::CircuitBreaker;
using ::sluice::control::CodelShedder;
using ::sluice::control::PriorityLoadShedder;
using ::sluice::control::WeightedFairQuota;
using ::sluice::control::TenantConcurrencyQuota;
using ::sluice::control::GcraRateLimiter;
using ::sluice::control::HedgeController;
using ::sluice::control::AdaptiveHedgeController;
using ::sluice::control::HistogramDelta;

} // namespace control
} // namespace sluice
