// Sluice C++20 Named Module interface for modules/telemetry (`export module sluice.telemetry;`, v1.3.0).

module;

#include <sluice/telemetry/hdr_histogram.hpp>
#include <sluice/telemetry/otlp.hpp>
#include <sluice/telemetry/pftrace.hpp>
#include <sluice/telemetry/prometheus.hpp>

export module sluice.telemetry;

export import sluice;

export namespace sluice {
namespace telemetry {

using ::sluice::telemetry::HdrHistogram;
using ::sluice::telemetry::AtomicHdrHistogram;
using ::sluice::telemetry::TelemetrySnapshot;
using ::sluice::telemetry::PftraceBuilder;
using ::sluice::telemetry::PftraceStreamWriter;
using ::sluice::telemetry::format_prometheus;
using ::sluice::telemetry::format_otlp_metrics_json;
using ::sluice::telemetry::encode_otlp_metrics_protobuf;
using ::sluice::telemetry::format_otlp_traces_json;
using ::sluice::telemetry::encode_otlp_traces_protobuf;
using ::sluice::telemetry::encode_exponential_histogram;

} // namespace telemetry
} // namespace sluice
