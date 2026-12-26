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
#include <sluice/control/retry_budget.hpp>
#include <sluice/control/tenant_quota.hpp>

export module sluice.control;

export import sluice;

export namespace sluice {
namespace control {

// Adaptive concurrency policies & controllers
using ::sluice::control::LatencySignal;
using ::sluice::control::CombineMode;
using ::sluice::control::PolicySample;
using ::sluice::control::AimdConfig;
using ::sluice::control::AimdPolicy;
using ::sluice::control::GradientConfig;
using ::sluice::control::GradientPolicy;
using ::sluice::control::PidConfig;
using ::sluice::control::PidPolicy;
using ::sluice::control::AdaptiveControllerStats;
using ::sluice::control::AdaptiveLaneConfig;
using ::sluice::control::AdaptiveLaneStep;
using ::sluice::control::AdaptiveLaneController;
using ::sluice::control::AdaptiveGateConfig;
using ::sluice::control::AdaptiveGateStep;
using ::sluice::control::AdaptiveGateController;

// Committer ingress backpressure
using ::sluice::control::CommitterIngressConfig;
using ::sluice::control::CommitterIngressDecision;
using ::sluice::control::CommitterIngressController;

// Circuit breaker
using ::sluice::control::BreakerState;
using ::sluice::control::CircuitBreakerConfig;
using ::sluice::control::CircuitBreakerStats;
using ::sluice::control::BreakerPermit;
using ::sluice::control::CircuitBreaker;

// CoDel & priority load shedding
using ::sluice::control::CodelConfig;
using ::sluice::control::ShedAction;
using ::sluice::control::CodelDecision;
using ::sluice::control::CodelStats;
using ::sluice::control::CodelShedder;
using ::sluice::control::PriorityLoadShedderConfig;
using ::sluice::control::PriorityShedderStats;
using ::sluice::control::PriorityLoadShedder;

// Multi-tenant fair & concurrency quotas
using ::sluice::control::TenantQuotaConfig;
using ::sluice::control::FairQuotaConfig;
using ::sluice::control::TenantQuotaStats;
using ::sluice::control::WeightedFairQuota;
using ::sluice::control::TenantConcurrencyStats;
using ::sluice::control::TenantConcurrencyQuota;

// GCRA rate limiter
using ::sluice::control::GcraConfig;
using ::sluice::control::GcraDecision;
using ::sluice::control::GcraStats;
using ::sluice::control::GcraRateLimiter;

// Backoff, hedging & retry budget
using ::sluice::control::JitterMode;
using ::sluice::control::BackoffConfig;
using ::sluice::control::BackoffPolicy;
using ::sluice::control::HedgeConfig;
using ::sluice::control::HedgeStats;
using ::sluice::control::HedgeController;
using ::sluice::control::AdaptiveHedgeConfig;
using ::sluice::control::AdaptiveHedgeController;
using ::sluice::control::RetryBudgetConfig;
using ::sluice::control::RetryBudgetStats;
using ::sluice::control::RetryBudget;

// Histogram delta utility
using ::sluice::control::HistogramDelta;

} // namespace control
} // namespace sluice
