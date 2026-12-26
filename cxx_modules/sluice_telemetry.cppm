// Sluice C++20 Named Module interface for modules/telemetry (`export module sluice.telemetry;`, v1.3.0).

module;

#include <sluice/telemetry/hdr_histogram.hpp>
#include <sluice/telemetry/live_analyzer.hpp>
#include <sluice/telemetry/module_snapshots.hpp>
#include <sluice/telemetry/otlp.hpp>
#include <sluice/telemetry/pftrace.hpp>
#include <sluice/telemetry/prometheus.hpp>
#include <sluice/telemetry/wire.hpp>

export module sluice.telemetry;

export import sluice;

export namespace sluice {
namespace telemetry {

// Histograms & latency snapshots
using ::sluice::telemetry::HdrHistogram;
using ::sluice::telemetry::AtomicHdrHistogram;
using ::sluice::telemetry::ConsistentHistogram;
using ::sluice::telemetry::EngineLatencySnapshot;
using ::sluice::telemetry::LaneLatencySnapshot;

// Module snapshots (16 POD snapshot structs)
using ::sluice::telemetry::MicroPoolSnapshot;
using ::sluice::telemetry::ShardedByteCacheSnapshot;
using ::sluice::telemetry::NetLoopSnapshot;
using ::sluice::telemetry::CircuitBreakerSnapshot;
using ::sluice::telemetry::RetryBudgetSnapshot;
using ::sluice::telemetry::GcraRateLimiterSnapshot;
using ::sluice::telemetry::AdaptiveControllerSnapshot;
using ::sluice::telemetry::WeightedFairQuotaSnapshot;
using ::sluice::telemetry::TenantConcurrencyQuotaSnapshot;
using ::sluice::telemetry::PriorityLoadShedderSnapshot;
using ::sluice::telemetry::CommitterIngressSnapshot;
using ::sluice::telemetry::ShmSlabPoolSnapshot;
using ::sluice::telemetry::TaskGroupSnapshot;
using ::sluice::telemetry::CodelShedderSnapshot;
using ::sluice::telemetry::HedgeControllerSnapshot;
using ::sluice::telemetry::IpcRingSnapshot;

// Duck-typed snapshot conversion helpers (16 converters)
using ::sluice::telemetry::to_micro_pool_snapshot;
using ::sluice::telemetry::to_sharded_byte_cache_snapshot;
using ::sluice::telemetry::to_net_loop_snapshot;
using ::sluice::telemetry::to_circuit_breaker_snapshot;
using ::sluice::telemetry::to_retry_budget_snapshot;
using ::sluice::telemetry::to_gcra_rate_limiter_snapshot;
using ::sluice::telemetry::to_adaptive_controller_snapshot;
using ::sluice::telemetry::to_weighted_fair_quota_snapshot;
using ::sluice::telemetry::to_tenant_concurrency_quota_snapshot;
using ::sluice::telemetry::to_priority_load_shedder_snapshot;
using ::sluice::telemetry::to_committer_ingress_snapshot;
using ::sluice::telemetry::to_shm_slab_pool_snapshot;
using ::sluice::telemetry::to_task_group_snapshot;
using ::sluice::telemetry::to_codel_shedder_snapshot;
using ::sluice::telemetry::to_hedge_controller_snapshot;
using ::sluice::telemetry::to_ipc_ring_snapshot;

// Prometheus formatting
using ::sluice::telemetry::TelemetrySnapshot;
using ::sluice::telemetry::PromLabel;
using ::sluice::telemetry::PrometheusFormatter;
using ::sluice::telemetry::SpanPrometheusWriter;
using ::sluice::telemetry::format_prometheus;

// OTLP metrics & traces
using ::sluice::telemetry::format_otlp_metrics_json;
using ::sluice::telemetry::encode_otlp_metrics_protobuf;
using ::sluice::telemetry::format_otlp_traces_json;
using ::sluice::telemetry::encode_otlp_traces_protobuf;
using ::sluice::telemetry::encode_exponential_histogram;
using ::sluice::telemetry::otlp_wall_clock_offset_ns;

// Perfetto / protobuf wire writers
using ::sluice::telemetry::PftraceBuilder;
using ::sluice::telemetry::PftraceStreamWriter;
using ::sluice::telemetry::WireWriter;
using ::sluice::telemetry::FixedSpanWireWriter;

// Live trace analyzer
using ::sluice::telemetry::LiveAnalyzerConfig;
using ::sluice::telemetry::LiveAlertKind;
using ::sluice::telemetry::CommitterHolReport;
using ::sluice::telemetry::CancelStormEntry;
using ::sluice::telemetry::LiveAlertEvent;
using ::sluice::telemetry::AlertHook;
using ::sluice::telemetry::LiveAnalysisSnapshot;
using ::sluice::telemetry::LiveTraceAnalyzer;

} // namespace telemetry
} // namespace sluice
