#ifndef SLUICE_TELEMETRY_PROMETHEUS_HPP
#define SLUICE_TELEMETRY_PROMETHEUS_HPP

#include <sluice/sluice_c.h>
#include <sluice/telemetry/hdr_histogram.hpp>
#include <sluice/telemetry/module_snapshots.hpp>

#include <array>
#include <cmath>
#include <cstddef>
#include <cstdint>
#include <cstdio>
#include <initializer_list>
#include <string>
#include <string_view>
#include <utility>
#include <vector>

namespace sluice {
namespace telemetry {

// Exact 23 inclusive finite upper bounds (microseconds) for Sluice's 24-bucket
// integer logarithmic histogram (src/core/latency_hist.h):
//   bucket 0     : [0, 1) us         => integer values {0},            le = 0 us
//   bucket k     : [2^(k-1), 2^k) us => integer values [2^(k-1), 2^k-1], le = 2^k - 1 us (1 <= k <= 22)
//   bucket 23    : [2^22, +inf) us   => integer values >= 4,194,304,   le = +Inf
// Both Prometheus `le` and OTLP `explicit_bounds` are inclusive upper bounds (<= bound).
inline constexpr std::array<uint64_t, SLC_LATENCY_BUCKETS - 1u> kLatencyBucketUpperBoundsUs = {
    0ULL, 1ULL, 3ULL, 7ULL, 15ULL, 31ULL, 63ULL, 127ULL,
    255ULL, 511ULL, 1023ULL, 2047ULL, 4095ULL, 8191ULL, 16383ULL, 32767ULL,
    65535ULL, 131071ULL, 262143ULL, 524287ULL, 1048575ULL, 2097151ULL, 4194303ULL
};

// Convenience snapshot containers pairing wait/exec histograms returned by C ABI.
struct EngineLatencySnapshot {
    slc_latency_hist_t queue_wait{};
    slc_latency_hist_t exec{};
};

struct LaneLatencySnapshot {
    slc_latency_hist_t wait{};
    slc_latency_hist_t exec{};
};

// Live-snapshot-consistent cumulative view of a 24-bucket slc_latency_hist_t.
// Because LatencyHistogram::snapshot() reads relaxed atomics, sum(buckets) may briefly
// differ from total_samples under concurrent writes. Both Prometheus and OTLP require
// effective_count == cumulative[23] == sum(buckets).
struct ConsistentHistogram {
    std::array<uint64_t, SLC_LATENCY_BUCKETS> counts{};
    std::array<uint64_t, SLC_LATENCY_BUCKETS> cumulative{};
    uint64_t effective_count = 0u;
    double sum_seconds = 0.0;
    double max_seconds = 0.0;
    double sum_us = 0.0;
    double max_us = 0.0;
};

inline ConsistentHistogram normalize_latency_hist(const slc_latency_hist_t& h) noexcept {
    ConsistentHistogram out;
    uint64_t running = 0u;
    for (std::size_t i = 0u; i < SLC_LATENCY_BUCKETS; ++i) {
        out.counts[i] = h.buckets[i];
        running += h.buckets[i];
        out.cumulative[i] = running;
    }
    out.effective_count = running;
    out.sum_us = static_cast<double>(h.sum_us);
    out.max_us = static_cast<double>(h.max_us);
    out.sum_seconds = out.sum_us * 1e-6;
    out.max_seconds = out.max_us * 1e-6;
    return out;
}

inline void append_prom_escaped_label_value(std::string& out, std::string_view val) {
    for (char c : val) {
        switch (c) {
            case '\\': out.append("\\\\"); break;
            case '"':  out.append("\\\""); break;
            case '\n': out.append("\\n");  break;
            default:   out.push_back(c);   break;
        }
    }
}

inline void append_prom_double(std::string& out, double val) {
    if (std::isnan(val)) {
        out.append("NaN");
        return;
    }
    if (std::isinf(val)) {
        out.append(val < 0.0 ? "-Inf" : "+Inf");
        return;
    }
    char buf[64];
    const int n = std::snprintf(buf, sizeof(buf), "%.9g", val);
    if (n <= 0) {
        out.push_back('0');
        return;
    }
    const std::size_t len = static_cast<std::size_t>(n) < sizeof(buf)
        ? static_cast<std::size_t>(n)
        : (sizeof(buf) - 1u);
    for (std::size_t i = 0u; i < len; ++i) {
        out.push_back(buf[i] == ',' ? '.' : buf[i]);
    }
}

inline void append_prom_fixed_seconds(std::string& out, double val) {
    if (std::isnan(val)) {
        out.append("NaN");
        return;
    }
    if (std::isinf(val)) {
        out.append(val < 0.0 ? "-Inf" : "+Inf");
        return;
    }
    char buf[64];
    const int n = std::snprintf(buf, sizeof(buf), "%.6f", val);
    if (n <= 0) {
        out.push_back('0');
        return;
    }
    std::size_t len = static_cast<std::size_t>(n) < sizeof(buf)
        ? static_cast<std::size_t>(n)
        : (sizeof(buf) - 1u);
    // Trim trailing zeros after decimal point for clean Prometheus bounds.
    bool has_dot = false;
    for (std::size_t i = 0u; i < len; ++i) {
        if (buf[i] == ',' || buf[i] == '.') {
            buf[i] = '.';
            has_dot = true;
        }
    }
    if (has_dot) {
        while (len > 1u && buf[len - 1u] == '0') {
            --len;
        }
        if (len > 1u && buf[len - 1u] == '.') {
            --len;
        }
    }
    out.append(buf, len);
}

inline void append_prom_u64(std::string& out, uint64_t val) {
    char buf[32];
    const int n = std::snprintf(buf, sizeof(buf), "%llu",
                                static_cast<unsigned long long>(val));
    if (n > 0) {
        out.append(buf, static_cast<std::size_t>(n));
    }
}

inline void append_prom_i64(std::string& out, int64_t val) {
    char buf[32];
    const int n = std::snprintf(buf, sizeof(buf), "%lld",
                                static_cast<long long>(val));
    if (n > 0) {
        out.append(buf, static_cast<std::size_t>(n));
    }
}

struct PromLabel {
    std::string_view key;
    std::string_view value;
};

// Prometheus Text Exposition Format v0.0.4 builder (RFC / OpenMetrics-compatible).
// Strictly host/observer-thread utility: never invoke from Sluice wake_fn/timer callbacks.
class PrometheusFormatter {
public:
    explicit PrometheusFormatter(std::size_t reserve_bytes = 4096u) {
        out_.reserve(reserve_bytes);
    }

    void clear() noexcept { out_.clear(); }
    const std::string& str() const noexcept { return out_; }
    std::string take() noexcept {
        std::string res;
        res.swap(out_);
        return res;
    }

    void write_family_header(std::string_view name, std::string_view help, std::string_view type) {
        out_.append("# HELP ");
        out_.append(name);
        out_.push_back(' ');
        for (char c : help) {
            if (c == '\\') {
                out_.append("\\\\");
            } else if (c == '\n') {
                out_.append("\\n");
            } else {
                out_.push_back(c);
            }
        }
        out_.push_back('\n');
        out_.append("# TYPE ");
        out_.append(name);
        out_.push_back(' ');
        out_.append(type);
        out_.push_back('\n');
    }

    void write_sample_u64(std::string_view name,
                          const std::initializer_list<PromLabel>& labels,
                          uint64_t value) {
        out_.append(name);
        append_labels(labels);
        out_.push_back(' ');
        append_prom_u64(out_, value);
        out_.push_back('\n');
    }

    void write_sample_i64(std::string_view name,
                          const std::initializer_list<PromLabel>& labels,
                          int64_t value) {
        out_.append(name);
        append_labels(labels);
        out_.push_back(' ');
        append_prom_i64(out_, value);
        out_.push_back('\n');
    }

    void write_sample_double(std::string_view name,
                             const std::initializer_list<PromLabel>& labels,
                             double value) {
        out_.append(name);
        append_labels(labels);
        out_.push_back(' ');
        append_prom_double(out_, value);
        out_.push_back('\n');
    }

    // Emits a single Prometheus histogram family (24 cumulative buckets ending in le="+Inf",
    // _sum in seconds, _count == effective_count) plus an accompanying <name>_max_seconds gauge.
    void write_latency_histogram(std::string_view base_name,
                                 std::string_view help,
                                 std::string_view instance_label_key,
                                 std::string_view instance_name,
                                 const slc_latency_hist_t& hist,
                                 bool emit_header = true,
                                 bool emit_max_gauge = true) {
        const ConsistentHistogram ch = normalize_latency_hist(hist);
        if (emit_header) {
            write_family_header(base_name, help, "histogram");
        }

        for (std::size_t i = 0u; i < SLC_LATENCY_BUCKETS; ++i) {
            out_.append(base_name);
            out_.append("_bucket{");
            if (!instance_label_key.empty()) {
                out_.append(instance_label_key);
                out_.append("=\"");
                append_prom_escaped_label_value(out_, instance_name);
                out_.append("\",");
            }
            out_.append("le=\"");
            if (i < kLatencyBucketUpperBoundsUs.size()) {
                append_prom_fixed_seconds(
                    out_, static_cast<double>(kLatencyBucketUpperBoundsUs[i]) * 1e-6);
            } else {
                out_.append("+Inf");
            }
            out_.append("\"} ");
            append_prom_u64(out_, ch.cumulative[i]);
            out_.push_back('\n');
        }

        out_.append(base_name);
        out_.append("_sum");
        if (!instance_label_key.empty()) {
            append_labels({{instance_label_key, instance_name}});
        }
        out_.push_back(' ');
        append_prom_double(out_, ch.sum_seconds);
        out_.push_back('\n');

        out_.append(base_name);
        out_.append("_count");
        if (!instance_label_key.empty()) {
            append_labels({{instance_label_key, instance_name}});
        }
        out_.push_back(' ');
        append_prom_u64(out_, ch.effective_count);
        out_.push_back('\n');

        if (emit_max_gauge) {
            std::string max_name;
            max_name.reserve(base_name.size() + 12u);
            max_name.append(base_name);
            max_name.append("_max_seconds");
            if (emit_header) {
                write_family_header(max_name, "Maximum observed latency in seconds.", "gauge");
            }
            if (!instance_label_key.empty()) {
                write_sample_double(max_name, {{instance_label_key, instance_name}}, ch.max_seconds);
            } else {
                write_sample_double(max_name, {}, ch.max_seconds);
            }
        }
    }

    // Emits a Prometheus histogram family from an HdrHistogram (cumulative buckets
    // ending in le="+Inf", _sum scaled by unit_scale [default 1e-9: ns -> seconds],
    // and _count == hist.count()).
    template <uint8_t SubBucketBits, uint8_t MaxMagnitudeBits>
    void write_hdr_histogram(std::string_view name,
                             std::string_view help,
                             const std::initializer_list<PromLabel>& labels,
                             const HdrHistogram<SubBucketBits, MaxMagnitudeBits>& hist,
                             bool emit_header = true,
                             bool emit_max_gauge = false,
                             double unit_scale = 1e-9) {
        using HistT = HdrHistogram<SubBucketBits, MaxMagnitudeBits>;
        if (emit_header) {
            write_family_header(name, help, "histogram");
        }

        uint64_t cumulative = 0u;
        for (std::size_t i = 0u; i < HistT::kBucketCount; ++i) {
            cumulative += hist.bucket_count(i);
            out_.append(name);
            out_.append("_bucket{");
            bool has_prefix = false;
            for (const auto& kv : labels) {
                if (has_prefix) {
                    out_.push_back(',');
                }
                has_prefix = true;
                out_.append(kv.key);
                out_.append("=\"");
                append_prom_escaped_label_value(out_, kv.value);
                out_.push_back('"');
            }
            if (has_prefix) {
                out_.push_back(',');
            }
            out_.append("le=\"");
            if (i + 1u < HistT::kBucketCount) {
                append_prom_double(
                    out_, static_cast<double>(HistT::bucket_upper_bound(i)) * unit_scale);
            } else {
                out_.append("+Inf");
            }
            out_.append("\"} ");
            append_prom_u64(out_, cumulative);
            out_.push_back('\n');
        }

        out_.append(name);
        out_.append("_sum");
        append_labels(labels);
        out_.push_back(' ');
        append_prom_double(out_, static_cast<double>(hist.sum()) * unit_scale);
        out_.push_back('\n');

        out_.append(name);
        out_.append("_count");
        append_labels(labels);
        out_.push_back(' ');
        append_prom_u64(out_, cumulative);
        out_.push_back('\n');

        if (emit_max_gauge) {
            std::string max_name;
            max_name.reserve(name.size() + 12u);
            max_name.append(name);
            max_name.append("_max_seconds");
            if (emit_header) {
                write_family_header(max_name, "Maximum observed HDR histogram value.", "gauge");
            }
            write_sample_double(max_name, labels,
                                static_cast<double>(hist.max_value()) * unit_scale);
        }
    }

    template <uint8_t SubBucketBits, uint8_t MaxMagnitudeBits>
    void write_hdr_histogram(std::string_view name,
                             std::string_view help,
                             const std::initializer_list<PromLabel>& labels,
                             const AtomicHdrHistogram<SubBucketBits, MaxMagnitudeBits>& hist,
                             bool emit_header = true,
                             bool emit_max_gauge = false,
                             double unit_scale = 1e-9) {
        write_hdr_histogram(name, help, labels, hist.snapshot(),
                            emit_header, emit_max_gauge, unit_scale);
    }

    void write_engine_stats(std::string_view name,
                            const slc_engine_stats_t& s,
                            uint64_t trace_dropped_events = 0u,
                            bool has_trace_dropped = false) {
        write_family_header("sluice_engine_worker_count", "Configured Engine worker thread count.", "gauge");
        write_sample_u64("sluice_engine_worker_count", {{"engine", name}}, s.worker_count);

        write_family_header("sluice_engine_closing", "1 if Engine is closing, else 0.", "gauge");
        write_sample_u64("sluice_engine_closing", {{"engine", name}}, s.closing);

        write_family_header("sluice_engine_active_tasks", "Currently executing Engine tasks.", "gauge");
        write_sample_u64("sluice_engine_active_tasks", {{"engine", name}}, s.active_tasks);

        write_family_header("sluice_engine_tracked_ops", "Tracked in-flight async operations.", "gauge");
        write_sample_u64("sluice_engine_tracked_ops", {{"engine", name}}, s.tracked_ops);

        write_family_header("sluice_engine_queued_tasks", "Queued tasks by priority/lane queue.", "gauge");
        write_sample_u64("sluice_engine_queued_tasks", {{"engine", name}, {"queue", "p0"}}, s.queued_p0);
        write_sample_u64("sluice_engine_queued_tasks", {{"engine", name}, {"queue", "p1_fast"}}, s.queued_p1_fast);
        write_sample_u64("sluice_engine_queued_tasks", {{"engine", name}, {"queue", "p1_slow"}}, s.queued_p1_slow);
        write_sample_u64("sluice_engine_queued_tasks", {{"engine", name}, {"queue", "p2_fast"}}, s.queued_p2_fast);
        write_sample_u64("sluice_engine_queued_tasks", {{"engine", name}, {"queue", "p2_slow"}}, s.queued_p2_slow);

        write_family_header("sluice_engine_completed_tasks_total", "Total completed Engine tasks.", "counter");
        write_sample_u64("sluice_engine_completed_tasks_total", {{"engine", name}}, s.completed_tasks);

        if (has_trace_dropped) {
            write_family_header("sluice_engine_trace_dropped_events_total",
                                "Total TraceRing events dropped due to ring overflow.", "counter");
            write_sample_u64("sluice_engine_trace_dropped_events_total",
                             {{"engine", name}}, trace_dropped_events);
        }
    }

    void write_engine_latency(std::string_view name, const EngineLatencySnapshot& lat) {
        write_latency_histogram("sluice_engine_queue_wait_duration_seconds",
                                "Engine task queue wait latency in seconds.",
                                "engine", name, lat.queue_wait);
        write_latency_histogram("sluice_engine_exec_duration_seconds",
                                "Engine task execution latency in seconds.",
                                "engine", name, lat.exec);
    }

    void write_gate_stats(std::string_view name, const slc_gate_stats_t& s) {
        write_family_header("sluice_gate_total_bytes", "Total ByteGate capacity in bytes.", "gauge");
        write_sample_i64("sluice_gate_total_bytes", {{"gate", name}}, s.total_bytes);

        write_family_header("sluice_gate_fast_reserve_bytes", "Reserved fast-lane bytes.", "gauge");
        write_sample_i64("sluice_gate_fast_reserve_bytes", {{"gate", name}}, s.fast_reserve_bytes);

        write_family_header("sluice_gate_used_bytes", "Currently leased bytes.", "gauge");
        write_sample_i64("sluice_gate_used_bytes", {{"gate", name}}, s.used_bytes);

        write_family_header("sluice_gate_used_slow_bytes", "Currently leased slow-lane bytes.", "gauge");
        write_sample_i64("sluice_gate_used_slow_bytes", {{"gate", name}}, s.used_slow_bytes);

        write_family_header("sluice_gate_queued_bytes", "Total bytes requested by queued waiters.", "gauge");
        write_sample_i64("sluice_gate_queued_bytes", {{"gate", name}}, s.queued_bytes);

        write_family_header("sluice_gate_active_leases", "Active ByteGate lease count.", "gauge");
        write_sample_u64("sluice_gate_active_leases", {{"gate", name}}, s.active_leases);

        write_family_header("sluice_gate_queued_waiters", "Queued ByteGate waiters by lane.", "gauge");
        write_sample_u64("sluice_gate_queued_waiters", {{"gate", name}, {"lane", "fast"}}, s.queued_fast);
        write_sample_u64("sluice_gate_queued_waiters", {{"gate", name}, {"lane", "slow"}}, s.queued_slow);

        write_family_header("sluice_gate_grants_total", "Total ByteGate grants.", "counter");
        write_sample_u64("sluice_gate_grants_total", {{"gate", name}}, s.total_grants);

        write_family_header("sluice_gate_cancellations_total", "Total ByteGate waiter cancellations.", "counter");
        write_sample_u64("sluice_gate_cancellations_total", {{"gate", name}}, s.total_cancellations);

        write_family_header("sluice_gate_fast_skips_total", "Total anti-starvation fast skips observed.", "counter");
        write_sample_u64("sluice_gate_fast_skips_total", {{"gate", name}}, s.fast_skips_observed);

        write_family_header("sluice_gate_overloaded_total", "Total ByteGate overload rejections.", "counter");
        write_sample_u64("sluice_gate_overloaded_total", {{"gate", name}}, s.total_overloaded);

        write_family_header("sluice_gate_deadline_expired_total", "Total ByteGate deadline expirations.", "counter");
        write_sample_u64("sluice_gate_deadline_expired_total", {{"gate", name}}, s.total_deadline_expired);
    }

    void write_gate_latency(std::string_view name, const slc_latency_hist_t& wait_hist) {
        write_latency_histogram("sluice_gate_wait_duration_seconds",
                                "ByteGate acquisition wait latency in seconds.",
                                "gate", name, wait_hist);
    }

    void write_lane_stats(std::string_view name, const slc_lane_stats_t& s) {
        write_family_header("sluice_lane_capacity_permits", "Physical ResourceLane permit capacity.", "gauge");
        write_sample_u64("sluice_lane_capacity_permits", {{"lane_name", name}}, s.capacity_k);

        write_family_header("sluice_lane_active_limit_permits", "Soft active ResourceLane permit limit.", "gauge");
        write_sample_u64("sluice_lane_active_limit_permits", {{"lane_name", name}}, s.active_limit_k);

        write_family_header("sluice_lane_fast_reserve_permits", "Reserved fast-lane permits.", "gauge");
        write_sample_u64("sluice_lane_fast_reserve_permits", {{"lane_name", name}}, s.fast_reserve_k);

        write_family_header("sluice_lane_active_permits", "Currently held permits.", "gauge");
        write_sample_u64("sluice_lane_active_permits", {{"lane_name", name}}, s.active_permits);

        write_family_header("sluice_lane_queued_waiters", "Queued ResourceLane waiters by class.", "gauge");
        write_sample_u64("sluice_lane_queued_waiters", {{"lane_name", name}, {"lane", "fast"}}, s.queued_fast);
        write_sample_u64("sluice_lane_queued_waiters", {{"lane_name", name}, {"lane", "slow"}}, s.queued_slow);

        write_family_header("sluice_lane_runs_total", "Total ResourceLane executions.", "counter");
        write_sample_u64("sluice_lane_runs_total", {{"lane_name", name}}, s.total_runs);

        write_family_header("sluice_lane_cancellations_total", "Total ResourceLane cancellations.", "counter");
        write_sample_u64("sluice_lane_cancellations_total", {{"lane_name", name}}, s.total_cancellations);

        write_family_header("sluice_lane_overloaded_total", "Total ResourceLane overload rejections.", "counter");
        write_sample_u64("sluice_lane_overloaded_total", {{"lane_name", name}}, s.total_overloaded);

        write_family_header("sluice_lane_deadline_expired_total", "Total ResourceLane deadline expirations.", "counter");
        write_sample_u64("sluice_lane_deadline_expired_total", {{"lane_name", name}}, s.total_deadline_expired);
    }

    void write_lane_latency(std::string_view name, const LaneLatencySnapshot& lat) {
        write_latency_histogram("sluice_lane_wait_duration_seconds",
                                "ResourceLane permit wait latency in seconds.",
                                "lane_name", name, lat.wait);
        write_latency_histogram("sluice_lane_exec_duration_seconds",
                                "ResourceLane execution latency in seconds.",
                                "lane_name", name, lat.exec);
    }

    void write_cq_stats(std::string_view name, const slc_cq_stats_t& s) {
        write_family_header("sluice_cq_closed", "1 if CompletionQueue is closed, else 0.", "gauge");
        write_sample_u64("sluice_cq_closed", {{"cq", name}}, s.closed);

        write_family_header("sluice_cq_active_bindings", "Live CQ bindings plus undrained events.", "gauge");
        write_sample_u64("sluice_cq_active_bindings", {{"cq", name}}, s.active_bindings);

        write_family_header("sluice_cq_pending_events", "Pending undrained CQ events.", "gauge");
        write_sample_u64("sluice_cq_pending_events", {{"cq", name}}, s.pending_events);

        write_family_header("sluice_cq_posted_events_total", "Total events posted to CQ.", "counter");
        write_sample_u64("sluice_cq_posted_events_total", {{"cq", name}}, s.posted_events);

        write_family_header("sluice_cq_popped_events_total", "Total events drained from CQ.", "counter");
        write_sample_u64("sluice_cq_popped_events_total", {{"cq", name}}, s.popped_events);

        write_family_header("sluice_cq_dropped_events_total", "Total events dropped by CQ (always 0).", "counter");
        write_sample_u64("sluice_cq_dropped_events_total", {{"cq", name}}, s.dropped_events);

        write_family_header("sluice_cq_wakes_total", "Total CQ wake_fn edge triggers.", "counter");
        write_sample_u64("sluice_cq_wakes_total", {{"cq", name}}, s.wake_count);

        write_family_header("sluice_cq_transient_empty_total", "Total CQ drains returning TRANSIENT_EMPTY.", "counter");
        write_sample_u64("sluice_cq_transient_empty_total", {{"cq", name}}, s.transient_empty_count);
    }

    void write_committer_stats(std::string_view name, const slc_committer_stats_t& s) {
        write_family_header("sluice_committer_window_size", "Configured reorder window size.", "gauge");
        write_sample_u64("sluice_committer_window_size", {{"committer", name}}, s.window_size);

        write_family_header("sluice_committer_buffered_items", "Out-of-order buffered items.", "gauge");
        write_sample_u64("sluice_committer_buffered_items", {{"committer", name}}, s.buffered_items);

        write_family_header("sluice_committer_failed", "1 if committer entered fatal error state.", "gauge");
        write_sample_u64("sluice_committer_failed", {{"committer", name}}, s.failed);

        write_family_header("sluice_committer_done", "1 if committer finished draining.", "gauge");
        write_sample_u64("sluice_committer_done", {{"committer", name}}, s.done);

        write_family_header("sluice_committer_next_commit_ordinal", "Next expected commit ordinal (64-bit).", "gauge");
        write_sample_u64("sluice_committer_next_commit_ordinal", {{"committer", name}}, s.next_commit_ord_64);
    }

private:
    void append_labels(const std::initializer_list<PromLabel>& labels) {
        if (labels.size() == 0u) {
            return;
        }
        out_.push_back('{');
        bool first = true;
        for (const auto& kv : labels) {
            if (!first) {
                out_.push_back(',');
            }
            first = false;
            out_.append(kv.key);
            out_.append("=\"");
            append_prom_escaped_label_value(out_, kv.value);
            out_.push_back('"');
        }
        out_.push_back('}');
    }

    std::string out_;
};

// Convenience snapshot bundle for rendering multiple Sluice primitives into one
// consistent Prometheus text v0.0.4 exposition (with single # HELP / # TYPE per family).
struct TelemetrySnapshot {
    struct EngineEntry {
        std::string name;
        slc_engine_stats_t stats{};
        bool has_latency = false;
        EngineLatencySnapshot latency{};
        bool has_trace_dropped = false;
        uint64_t trace_dropped_events = 0u;
    };
    struct GateEntry {
        std::string name;
        slc_gate_stats_t stats{};
        bool has_latency = false;
        slc_latency_hist_t wait_hist{};
    };
    struct LaneEntry {
        std::string name;
        slc_lane_stats_t stats{};
        bool has_latency = false;
        LaneLatencySnapshot latency{};
    };
    struct CqEntry {
        std::string name;
        slc_cq_stats_t stats{};
    };
    struct CommitterEntry {
        std::string name;
        slc_committer_stats_t stats{};
    };
    struct MicroPoolEntry {
        std::string name;
        MicroPoolSnapshot stats{};
    };
    struct ShardedByteCacheEntry {
        std::string name;
        ShardedByteCacheSnapshot stats{};
    };
    struct NetLoopEntry {
        std::string name;
        NetLoopSnapshot stats{};
    };
    struct CircuitBreakerEntry {
        std::string name;
        CircuitBreakerSnapshot stats{};
    };
    struct RetryBudgetEntry {
        std::string name;
        RetryBudgetSnapshot stats{};
    };
    struct GcraRateLimiterEntry {
        std::string name;
        GcraRateLimiterSnapshot stats{};
    };
    struct AdaptiveControllerEntry {
        std::string name;
        AdaptiveControllerSnapshot stats{};
    };
    struct CodelShedderEntry {
        std::string name;
        CodelShedderSnapshot stats{};
    };
    struct HedgeControllerEntry {
        std::string name;
        HedgeControllerSnapshot stats{};
    };
    struct IpcRingEntry {
        std::string name;
        IpcRingSnapshot stats{};
    };
    struct WeightedFairQuotaEntry {
        std::string name;
        WeightedFairQuotaSnapshot stats{};
    };
    struct TenantConcurrencyQuotaEntry {
        std::string name;
        TenantConcurrencyQuotaSnapshot stats{};
    };
    struct PriorityLoadShedderEntry {
        std::string name;
        PriorityLoadShedderSnapshot stats{};
    };
    struct CommitterIngressEntry {
        std::string name;
        CommitterIngressSnapshot stats{};
    };
    struct ShmSlabPoolEntry {
        std::string name;
        ShmSlabPoolSnapshot stats{};
    };
    struct TaskGroupEntry {
        std::string name;
        TaskGroupSnapshot stats{};
    };

    uint64_t start_time_unix_ns = 0u;
    uint64_t time_unix_ns = 0u;
    std::string service_name = "sluice";
    std::vector<EngineEntry> engines;
    std::vector<GateEntry> gates;
    std::vector<LaneEntry> lanes;
    std::vector<CqEntry> cqs;
    std::vector<CommitterEntry> committers;
    std::vector<MicroPoolEntry> micro_pools;
    std::vector<ShardedByteCacheEntry> byte_caches;
    std::vector<NetLoopEntry> net_loops;
    std::vector<CircuitBreakerEntry> circuit_breakers;
    std::vector<RetryBudgetEntry> retry_budgets;
    std::vector<GcraRateLimiterEntry> gcra_limiters;
    std::vector<AdaptiveControllerEntry> adaptive_controllers;
    std::vector<CodelShedderEntry> codel_shedders;
    std::vector<HedgeControllerEntry> hedge_controllers;
    std::vector<IpcRingEntry> ipc_rings;
    std::vector<WeightedFairQuotaEntry> fair_quotas;
    std::vector<TenantConcurrencyQuotaEntry> tenant_quotas;
    std::vector<PriorityLoadShedderEntry> priority_shedders;
    std::vector<CommitterIngressEntry> committer_ingresses;
    std::vector<ShmSlabPoolEntry> shm_slab_pools;
    std::vector<TaskGroupEntry> task_groups;

    void add_engine(std::string name, slc_engine_t eng, bool with_latency = true, bool with_trace_dropped = true) {
        EngineEntry e;
        e.name = std::move(name);
        e.stats.struct_size = sizeof(slc_engine_stats_t);
        e.stats.abi_version = SLC_ENGINE_STATS_ABI_VERSION;
        if (slc_engine_get_stats(eng, &e.stats) != SLC_OK) {
            return;
        }
        if (with_latency) {
            e.latency.queue_wait.struct_size = sizeof(slc_latency_hist_t);
            e.latency.queue_wait.abi_version = SLC_LATENCY_HIST_ABI_VERSION;
            e.latency.exec.struct_size = sizeof(slc_latency_hist_t);
            e.latency.exec.abi_version = SLC_LATENCY_HIST_ABI_VERSION;
            if (slc_engine_get_latency(eng, &e.latency.queue_wait, &e.latency.exec) == SLC_OK) {
                e.has_latency = true;
            }
        }
        if (with_trace_dropped) {
            size_t cnt = 0u;
            uint64_t dropped = 0u;
            uint32_t flags = 0u;
            if (slc_engine_drain_trace(eng, nullptr, 0u, &cnt, &dropped, &flags) == SLC_OK) {
                e.has_trace_dropped = true;
                e.trace_dropped_events = dropped;
            }
        }
        engines.push_back(std::move(e));
    }

    void add_gate(std::string name, slc_gate_t gate, bool with_latency = true) {
        GateEntry g;
        g.name = std::move(name);
        g.stats.struct_size = sizeof(slc_gate_stats_t);
        g.stats.abi_version = SLC_GATE_STATS_ABI_VERSION;
        if (slc_gate_get_stats(gate, &g.stats) != SLC_OK) {
            return;
        }
        if (with_latency) {
            g.wait_hist.struct_size = sizeof(slc_latency_hist_t);
            g.wait_hist.abi_version = SLC_LATENCY_HIST_ABI_VERSION;
            if (slc_gate_get_latency(gate, &g.wait_hist) == SLC_OK) {
                g.has_latency = true;
            }
        }
        gates.push_back(std::move(g));
    }

    void add_lane(std::string name, slc_lane_t lane, bool with_latency = true) {
        LaneEntry l;
        l.name = std::move(name);
        l.stats.struct_size = sizeof(slc_lane_stats_t);
        l.stats.abi_version = SLC_LANE_STATS_ABI_VERSION;
        if (slc_lane_get_stats(lane, &l.stats) != SLC_OK) {
            return;
        }
        if (with_latency) {
            l.latency.wait.struct_size = sizeof(slc_latency_hist_t);
            l.latency.wait.abi_version = SLC_LATENCY_HIST_ABI_VERSION;
            l.latency.exec.struct_size = sizeof(slc_latency_hist_t);
            l.latency.exec.abi_version = SLC_LATENCY_HIST_ABI_VERSION;
            if (slc_lane_get_latency(lane, &l.latency.wait, &l.latency.exec) == SLC_OK) {
                l.has_latency = true;
            }
        }
        lanes.push_back(std::move(l));
    }

    void add_cq(std::string name, slc_cq_t cq) {
        CqEntry c;
        c.name = std::move(name);
        c.stats.struct_size = sizeof(slc_cq_stats_t);
        c.stats.abi_version = SLC_CQ_STATS_ABI_VERSION;
        if (slc_cq_get_stats(cq, &c.stats) == SLC_OK) {
            cqs.push_back(std::move(c));
        }
    }

    void add_committer(std::string name, slc_committer_t comm) {
        CommitterEntry c;
        c.name = std::move(name);
        c.stats.struct_size = sizeof(slc_committer_stats_t);
        c.stats.abi_version = SLC_COMMITTER_STATS_ABI_VERSION;
        if (slc_committer_get_stats(comm, &c.stats) == SLC_OK) {
            committers.push_back(std::move(c));
        }
    }

    template <typename StatsT>
    void add_micro_pool(std::string name, const StatsT& stats) {
        micro_pools.push_back({std::move(name), to_micro_pool_snapshot(stats)});
    }

    template <typename StatsT>
    void add_sharded_byte_cache(std::string name, const StatsT& stats) {
        byte_caches.push_back({std::move(name), to_sharded_byte_cache_snapshot(stats)});
    }

    template <typename StatsT>
    void add_net_loop(std::string name, const StatsT& stats) {
        net_loops.push_back({std::move(name), to_net_loop_snapshot(stats)});
    }

    template <typename StatsT>
    void add_circuit_breaker(std::string name, const StatsT& stats) {
        circuit_breakers.push_back({std::move(name), to_circuit_breaker_snapshot(stats)});
    }

    template <typename StatsT>
    void add_retry_budget(std::string name, const StatsT& stats) {
        retry_budgets.push_back({std::move(name), to_retry_budget_snapshot(stats)});
    }

    template <typename StatsT>
    void add_gcra_rate_limiter(std::string name, const StatsT& stats) {
        gcra_limiters.push_back({std::move(name), to_gcra_rate_limiter_snapshot(stats)});
    }

    template <typename StatsT>
    void add_adaptive_controller(std::string name, const StatsT& stats) {
        adaptive_controllers.push_back({std::move(name), to_adaptive_controller_snapshot(stats)});
    }

    template <typename StatsT>
    void add_codel_shedder(std::string name, const StatsT& stats) {
        codel_shedders.push_back({std::move(name), CodelShedderSnapshot::from_stats(stats)});
    }

    template <typename StatsT>
    void add_hedge_controller(std::string name, const StatsT& stats) {
        hedge_controllers.push_back({std::move(name), HedgeControllerSnapshot::from_stats(stats)});
    }

    template <typename StatsT>
    void add_ipc_ring(std::string name, const StatsT& stats) {
        ipc_rings.push_back({std::move(name), IpcRingSnapshot::from_stats(stats)});
    }

    template <typename StatsT>
    void add_weighted_fair_quota(std::string name, const StatsT& stats) {
        fair_quotas.push_back({std::move(name), WeightedFairQuotaSnapshot::from_stats(stats)});
    }

    template <typename StatsT>
    void add_tenant_concurrency_quota(std::string name, const StatsT& stats) {
        tenant_quotas.push_back({std::move(name), TenantConcurrencyQuotaSnapshot::from_stats(stats)});
    }

    template <typename StatsT>
    void add_priority_load_shedder(std::string name, const StatsT& stats) {
        priority_shedders.push_back({std::move(name), PriorityLoadShedderSnapshot::from_stats(stats)});
    }

    template <typename StatsT>
    void add_committer_ingress(std::string name, const StatsT& stats) {
        committer_ingresses.push_back({std::move(name), CommitterIngressSnapshot::from_stats(stats)});
    }

    template <typename StatsT>
    void add_shm_slab_pool(std::string name, const StatsT& stats) {
        shm_slab_pools.push_back({std::move(name), ShmSlabPoolSnapshot::from_stats(stats)});
    }

    template <typename StatsT>
    void add_task_group(std::string name, const StatsT& stats) {
        task_groups.push_back({std::move(name), TaskGroupSnapshot::from_stats(stats)});
    }
};

// Render full TelemetrySnapshot into Prometheus Text v0.0.4 with strictly one
// # HELP / # TYPE header block per metric family.
inline std::string format_prometheus(const TelemetrySnapshot& snap) {
    PrometheusFormatter f(8192u);

    if (!snap.engines.empty()) {
        f.write_family_header("sluice_engine_worker_count", "Configured Engine worker thread count.", "gauge");
        for (const auto& e : snap.engines) {
            f.write_sample_u64("sluice_engine_worker_count", {{"engine", e.name}}, e.stats.worker_count);
        }
        f.write_family_header("sluice_engine_closing", "1 if Engine is closing, else 0.", "gauge");
        for (const auto& e : snap.engines) {
            f.write_sample_u64("sluice_engine_closing", {{"engine", e.name}}, e.stats.closing);
        }
        f.write_family_header("sluice_engine_active_tasks", "Currently executing Engine tasks.", "gauge");
        for (const auto& e : snap.engines) {
            f.write_sample_u64("sluice_engine_active_tasks", {{"engine", e.name}}, e.stats.active_tasks);
        }
        f.write_family_header("sluice_engine_tracked_ops", "Tracked in-flight async operations.", "gauge");
        for (const auto& e : snap.engines) {
            f.write_sample_u64("sluice_engine_tracked_ops", {{"engine", e.name}}, e.stats.tracked_ops);
        }
        f.write_family_header("sluice_engine_queued_tasks", "Queued tasks by priority/lane queue.", "gauge");
        for (const auto& e : snap.engines) {
            f.write_sample_u64("sluice_engine_queued_tasks", {{"engine", e.name}, {"queue", "p0"}}, e.stats.queued_p0);
            f.write_sample_u64("sluice_engine_queued_tasks", {{"engine", e.name}, {"queue", "p1_fast"}}, e.stats.queued_p1_fast);
            f.write_sample_u64("sluice_engine_queued_tasks", {{"engine", e.name}, {"queue", "p1_slow"}}, e.stats.queued_p1_slow);
            f.write_sample_u64("sluice_engine_queued_tasks", {{"engine", e.name}, {"queue", "p2_fast"}}, e.stats.queued_p2_fast);
            f.write_sample_u64("sluice_engine_queued_tasks", {{"engine", e.name}, {"queue", "p2_slow"}}, e.stats.queued_p2_slow);
        }
        f.write_family_header("sluice_engine_completed_tasks_total", "Total completed Engine tasks.", "counter");
        for (const auto& e : snap.engines) {
            f.write_sample_u64("sluice_engine_completed_tasks_total", {{"engine", e.name}}, e.stats.completed_tasks);
        }
        bool any_dropped = false;
        for (const auto& e : snap.engines) {
            if (e.has_trace_dropped) { any_dropped = true; break; }
        }
        if (any_dropped) {
            f.write_family_header("sluice_engine_trace_dropped_events_total",
                                  "Total TraceRing events dropped due to ring overflow.", "counter");
            for (const auto& e : snap.engines) {
                if (e.has_trace_dropped) {
                    f.write_sample_u64("sluice_engine_trace_dropped_events_total",
                                       {{"engine", e.name}}, e.trace_dropped_events);
                }
            }
        }
        bool any_lat = false;
        for (const auto& e : snap.engines) {
            if (e.has_latency) { any_lat = true; break; }
        }
        if (any_lat) {
            f.write_family_header("sluice_engine_queue_wait_duration_seconds",
                                  "Engine task queue wait latency in seconds.", "histogram");
            for (const auto& e : snap.engines) {
                if (e.has_latency) {
                    f.write_latency_histogram("sluice_engine_queue_wait_duration_seconds",
                                              "", "engine", e.name, e.latency.queue_wait, false, false);
                }
            }
            f.write_family_header("sluice_engine_queue_wait_duration_seconds_max_seconds",
                                  "Maximum observed Engine queue wait latency in seconds.", "gauge");
            for (const auto& e : snap.engines) {
                if (e.has_latency) {
                    f.write_sample_double("sluice_engine_queue_wait_duration_seconds_max_seconds",
                                          {{"engine", e.name}},
                                          normalize_latency_hist(e.latency.queue_wait).max_seconds);
                }
            }
            f.write_family_header("sluice_engine_exec_duration_seconds",
                                  "Engine task execution latency in seconds.", "histogram");
            for (const auto& e : snap.engines) {
                if (e.has_latency) {
                    f.write_latency_histogram("sluice_engine_exec_duration_seconds",
                                              "", "engine", e.name, e.latency.exec, false, false);
                }
            }
            f.write_family_header("sluice_engine_exec_duration_seconds_max_seconds",
                                  "Maximum observed Engine task execution latency in seconds.", "gauge");
            for (const auto& e : snap.engines) {
                if (e.has_latency) {
                    f.write_sample_double("sluice_engine_exec_duration_seconds_max_seconds",
                                          {{"engine", e.name}},
                                          normalize_latency_hist(e.latency.exec).max_seconds);
                }
            }
        }
    }

    if (!snap.gates.empty()) {
        f.write_family_header("sluice_gate_total_bytes", "Total ByteGate capacity in bytes.", "gauge");
        for (const auto& g : snap.gates) f.write_sample_i64("sluice_gate_total_bytes", {{"gate", g.name}}, g.stats.total_bytes);
        f.write_family_header("sluice_gate_fast_reserve_bytes", "Reserved fast-lane bytes.", "gauge");
        for (const auto& g : snap.gates) f.write_sample_i64("sluice_gate_fast_reserve_bytes", {{"gate", g.name}}, g.stats.fast_reserve_bytes);
        f.write_family_header("sluice_gate_used_bytes", "Currently leased bytes.", "gauge");
        for (const auto& g : snap.gates) f.write_sample_i64("sluice_gate_used_bytes", {{"gate", g.name}}, g.stats.used_bytes);
        f.write_family_header("sluice_gate_used_slow_bytes", "Currently leased slow-lane bytes.", "gauge");
        for (const auto& g : snap.gates) f.write_sample_i64("sluice_gate_used_slow_bytes", {{"gate", g.name}}, g.stats.used_slow_bytes);
        f.write_family_header("sluice_gate_queued_bytes", "Total bytes requested by queued waiters.", "gauge");
        for (const auto& g : snap.gates) f.write_sample_i64("sluice_gate_queued_bytes", {{"gate", g.name}}, g.stats.queued_bytes);
        f.write_family_header("sluice_gate_active_leases", "Active ByteGate lease count.", "gauge");
        for (const auto& g : snap.gates) f.write_sample_u64("sluice_gate_active_leases", {{"gate", g.name}}, g.stats.active_leases);
        f.write_family_header("sluice_gate_queued_waiters", "Queued ByteGate waiters by lane.", "gauge");
        for (const auto& g : snap.gates) {
            f.write_sample_u64("sluice_gate_queued_waiters", {{"gate", g.name}, {"lane", "fast"}}, g.stats.queued_fast);
            f.write_sample_u64("sluice_gate_queued_waiters", {{"gate", g.name}, {"lane", "slow"}}, g.stats.queued_slow);
        }
        f.write_family_header("sluice_gate_grants_total", "Total ByteGate grants.", "counter");
        for (const auto& g : snap.gates) f.write_sample_u64("sluice_gate_grants_total", {{"gate", g.name}}, g.stats.total_grants);
        f.write_family_header("sluice_gate_cancellations_total", "Total ByteGate waiter cancellations.", "counter");
        for (const auto& g : snap.gates) f.write_sample_u64("sluice_gate_cancellations_total", {{"gate", g.name}}, g.stats.total_cancellations);
        f.write_family_header("sluice_gate_fast_skips_total", "Total anti-starvation fast skips observed.", "counter");
        for (const auto& g : snap.gates) f.write_sample_u64("sluice_gate_fast_skips_total", {{"gate", g.name}}, g.stats.fast_skips_observed);
        f.write_family_header("sluice_gate_overloaded_total", "Total ByteGate overload rejections.", "counter");
        for (const auto& g : snap.gates) f.write_sample_u64("sluice_gate_overloaded_total", {{"gate", g.name}}, g.stats.total_overloaded);
        f.write_family_header("sluice_gate_deadline_expired_total", "Total ByteGate deadline expirations.", "counter");
        for (const auto& g : snap.gates) f.write_sample_u64("sluice_gate_deadline_expired_total", {{"gate", g.name}}, g.stats.total_deadline_expired);
        bool any_lat = false;
        for (const auto& g : snap.gates) { if (g.has_latency) { any_lat = true; break; } }
        if (any_lat) {
            f.write_family_header("sluice_gate_wait_duration_seconds",
                                  "ByteGate acquisition wait latency in seconds.", "histogram");
            for (const auto& g : snap.gates) {
                if (g.has_latency) {
                    f.write_latency_histogram("sluice_gate_wait_duration_seconds",
                                              "", "gate", g.name, g.wait_hist, false, false);
                }
            }
            f.write_family_header("sluice_gate_wait_duration_seconds_max_seconds",
                                  "Maximum observed ByteGate wait latency in seconds.", "gauge");
            for (const auto& g : snap.gates) {
                if (g.has_latency) {
                    f.write_sample_double("sluice_gate_wait_duration_seconds_max_seconds",
                                          {{"gate", g.name}},
                                          normalize_latency_hist(g.wait_hist).max_seconds);
                }
            }
        }
    }

    if (!snap.lanes.empty()) {
        f.write_family_header("sluice_lane_capacity_permits", "Physical ResourceLane permit capacity.", "gauge");
        for (const auto& l : snap.lanes) f.write_sample_u64("sluice_lane_capacity_permits", {{"lane_name", l.name}}, l.stats.capacity_k);
        f.write_family_header("sluice_lane_active_limit_permits", "Soft active ResourceLane permit limit.", "gauge");
        for (const auto& l : snap.lanes) f.write_sample_u64("sluice_lane_active_limit_permits", {{"lane_name", l.name}}, l.stats.active_limit_k);
        f.write_family_header("sluice_lane_fast_reserve_permits", "Reserved fast-lane permits.", "gauge");
        for (const auto& l : snap.lanes) f.write_sample_u64("sluice_lane_fast_reserve_permits", {{"lane_name", l.name}}, l.stats.fast_reserve_k);
        f.write_family_header("sluice_lane_active_permits", "Currently held permits.", "gauge");
        for (const auto& l : snap.lanes) f.write_sample_u64("sluice_lane_active_permits", {{"lane_name", l.name}}, l.stats.active_permits);
        f.write_family_header("sluice_lane_queued_waiters", "Queued ResourceLane waiters by class.", "gauge");
        for (const auto& l : snap.lanes) {
            f.write_sample_u64("sluice_lane_queued_waiters", {{"lane_name", l.name}, {"lane", "fast"}}, l.stats.queued_fast);
            f.write_sample_u64("sluice_lane_queued_waiters", {{"lane_name", l.name}, {"lane", "slow"}}, l.stats.queued_slow);
        }
        f.write_family_header("sluice_lane_runs_total", "Total ResourceLane executions.", "counter");
        for (const auto& l : snap.lanes) f.write_sample_u64("sluice_lane_runs_total", {{"lane_name", l.name}}, l.stats.total_runs);
        f.write_family_header("sluice_lane_cancellations_total", "Total ResourceLane cancellations.", "counter");
        for (const auto& l : snap.lanes) f.write_sample_u64("sluice_lane_cancellations_total", {{"lane_name", l.name}}, l.stats.total_cancellations);
        f.write_family_header("sluice_lane_overloaded_total", "Total ResourceLane overload rejections.", "counter");
        for (const auto& l : snap.lanes) f.write_sample_u64("sluice_lane_overloaded_total", {{"lane_name", l.name}}, l.stats.total_overloaded);
        f.write_family_header("sluice_lane_deadline_expired_total", "Total ResourceLane deadline expirations.", "counter");
        for (const auto& l : snap.lanes) f.write_sample_u64("sluice_lane_deadline_expired_total", {{"lane_name", l.name}}, l.stats.total_deadline_expired);
        bool any_lat = false;
        for (const auto& l : snap.lanes) { if (l.has_latency) { any_lat = true; break; } }
        if (any_lat) {
            f.write_family_header("sluice_lane_wait_duration_seconds",
                                  "ResourceLane permit wait latency in seconds.", "histogram");
            for (const auto& l : snap.lanes) {
                if (l.has_latency) {
                    f.write_latency_histogram("sluice_lane_wait_duration_seconds",
                                              "", "lane_name", l.name, l.latency.wait, false, false);
                }
            }
            f.write_family_header("sluice_lane_wait_duration_seconds_max_seconds",
                                  "Maximum observed ResourceLane wait latency in seconds.", "gauge");
            for (const auto& l : snap.lanes) {
                if (l.has_latency) {
                    f.write_sample_double("sluice_lane_wait_duration_seconds_max_seconds",
                                          {{"lane_name", l.name}},
                                          normalize_latency_hist(l.latency.wait).max_seconds);
                }
            }
            f.write_family_header("sluice_lane_exec_duration_seconds",
                                  "ResourceLane execution latency in seconds.", "histogram");
            for (const auto& l : snap.lanes) {
                if (l.has_latency) {
                    f.write_latency_histogram("sluice_lane_exec_duration_seconds",
                                              "", "lane_name", l.name, l.latency.exec, false, false);
                }
            }
            f.write_family_header("sluice_lane_exec_duration_seconds_max_seconds",
                                  "Maximum observed ResourceLane execution latency in seconds.", "gauge");
            for (const auto& l : snap.lanes) {
                if (l.has_latency) {
                    f.write_sample_double("sluice_lane_exec_duration_seconds_max_seconds",
                                          {{"lane_name", l.name}},
                                          normalize_latency_hist(l.latency.exec).max_seconds);
                }
            }
        }
    }

    if (!snap.cqs.empty()) {
        f.write_family_header("sluice_cq_closed", "1 if CompletionQueue is closed, else 0.", "gauge");
        for (const auto& c : snap.cqs) f.write_sample_u64("sluice_cq_closed", {{"cq", c.name}}, c.stats.closed);
        f.write_family_header("sluice_cq_active_bindings", "Live CQ bindings plus undrained events.", "gauge");
        for (const auto& c : snap.cqs) f.write_sample_u64("sluice_cq_active_bindings", {{"cq", c.name}}, c.stats.active_bindings);
        f.write_family_header("sluice_cq_pending_events", "Pending undrained CQ events.", "gauge");
        for (const auto& c : snap.cqs) f.write_sample_u64("sluice_cq_pending_events", {{"cq", c.name}}, c.stats.pending_events);
        f.write_family_header("sluice_cq_posted_events_total", "Total events posted to CQ.", "counter");
        for (const auto& c : snap.cqs) f.write_sample_u64("sluice_cq_posted_events_total", {{"cq", c.name}}, c.stats.posted_events);
        f.write_family_header("sluice_cq_popped_events_total", "Total events drained from CQ.", "counter");
        for (const auto& c : snap.cqs) f.write_sample_u64("sluice_cq_popped_events_total", {{"cq", c.name}}, c.stats.popped_events);
        f.write_family_header("sluice_cq_dropped_events_total", "Total events dropped by CQ (always 0).", "counter");
        for (const auto& c : snap.cqs) f.write_sample_u64("sluice_cq_dropped_events_total", {{"cq", c.name}}, c.stats.dropped_events);
        f.write_family_header("sluice_cq_wakes_total", "Total CQ wake_fn edge triggers.", "counter");
        for (const auto& c : snap.cqs) f.write_sample_u64("sluice_cq_wakes_total", {{"cq", c.name}}, c.stats.wake_count);
        f.write_family_header("sluice_cq_transient_empty_total", "Total CQ drains returning TRANSIENT_EMPTY.", "counter");
        for (const auto& c : snap.cqs) f.write_sample_u64("sluice_cq_transient_empty_total", {{"cq", c.name}}, c.stats.transient_empty_count);
    }

    if (!snap.committers.empty()) {
        f.write_family_header("sluice_committer_window_size", "Configured reorder window size.", "gauge");
        for (const auto& c : snap.committers) f.write_sample_u64("sluice_committer_window_size", {{"committer", c.name}}, c.stats.window_size);
        f.write_family_header("sluice_committer_buffered_items", "Out-of-order buffered items.", "gauge");
        for (const auto& c : snap.committers) f.write_sample_u64("sluice_committer_buffered_items", {{"committer", c.name}}, c.stats.buffered_items);
        f.write_family_header("sluice_committer_failed", "1 if committer entered fatal error state.", "gauge");
        for (const auto& c : snap.committers) f.write_sample_u64("sluice_committer_failed", {{"committer", c.name}}, c.stats.failed);
        f.write_family_header("sluice_committer_done", "1 if committer finished draining.", "gauge");
        for (const auto& c : snap.committers) f.write_sample_u64("sluice_committer_done", {{"committer", c.name}}, c.stats.done);
        f.write_family_header("sluice_committer_next_commit_ordinal", "Next expected commit ordinal (64-bit).", "gauge");
        for (const auto& c : snap.committers) f.write_sample_u64("sluice_committer_next_commit_ordinal", {{"committer", c.name}}, c.stats.next_commit_ord_64);
    }

    if (!snap.micro_pools.empty()) {
        f.write_family_header("sluice_micro_pool_worker_count", "Configured MicroPool worker count.", "gauge");
        for (const auto& m : snap.micro_pools) f.write_sample_u64("sluice_micro_pool_worker_count", {{"pool", m.name}}, m.stats.worker_count);
        f.write_family_header("sluice_micro_pool_parked_workers", "Currently parked MicroPool workers.", "gauge");
        for (const auto& m : snap.micro_pools) f.write_sample_u64("sluice_micro_pool_parked_workers", {{"pool", m.name}}, m.stats.parked_workers);
        f.write_family_header("sluice_micro_pool_active_searchers", "Active work-stealing searchers.", "gauge");
        for (const auto& m : snap.micro_pools) f.write_sample_u64("sluice_micro_pool_active_searchers", {{"pool", m.name}}, m.stats.active_searchers);
        f.write_family_header("sluice_micro_pool_closing", "1 if MicroPool is closing, else 0.", "gauge");
        for (const auto& m : snap.micro_pools) f.write_sample_u64("sluice_micro_pool_closing", {{"pool", m.name}}, m.stats.closing ? 1u : 0u);
        f.write_family_header("sluice_micro_pool_tasks_pushed_total", "Total tasks pushed to MicroPool.", "counter");
        for (const auto& m : snap.micro_pools) f.write_sample_u64("sluice_micro_pool_tasks_pushed_total", {{"pool", m.name}}, m.stats.tasks_pushed);
        f.write_family_header("sluice_micro_pool_tasks_executed_total", "Total tasks executed by MicroPool workers.", "counter");
        for (const auto& m : snap.micro_pools) f.write_sample_u64("sluice_micro_pool_tasks_executed_total", {{"pool", m.name}}, m.stats.tasks_executed);
        f.write_family_header("sluice_micro_pool_external_help_executed_total", "Total tasks executed by external wait_helping callers.", "counter");
        for (const auto& m : snap.micro_pools) f.write_sample_u64("sluice_micro_pool_external_help_executed_total", {{"pool", m.name}}, m.stats.external_help_executed);
        f.write_family_header("sluice_micro_pool_steals_succeeded_total", "Total successful work-stealing task transfers.", "counter");
        for (const auto& m : snap.micro_pools) f.write_sample_u64("sluice_micro_pool_steals_succeeded_total", {{"pool", m.name}}, m.stats.steals_succeeded);
        f.write_family_header("sluice_micro_pool_lifo_hits_total", "Total private LIFO slot hits.", "counter");
        for (const auto& m : snap.micro_pools) f.write_sample_u64("sluice_micro_pool_lifo_hits_total", {{"pool", m.name}}, m.stats.lifo_hits);
        f.write_family_header("sluice_micro_pool_batch_posts_total", "Total accepted batch post calls.", "counter");
        for (const auto& m : snap.micro_pools) f.write_sample_u64("sluice_micro_pool_batch_posts_total", {{"pool", m.name}}, m.stats.batch_posts);
        f.write_family_header("sluice_micro_pool_post_overloaded_total", "Total post calls rejected as overloaded.", "counter");
        for (const auto& m : snap.micro_pools) f.write_sample_u64("sluice_micro_pool_post_overloaded_total", {{"pool", m.name}}, m.stats.post_overloaded);
        f.write_family_header("sluice_micro_pool_parks_total", "Total worker futex parks.", "counter");
        for (const auto& m : snap.micro_pools) f.write_sample_u64("sluice_micro_pool_parks_total", {{"pool", m.name}}, m.stats.parks);
        f.write_family_header("sluice_micro_pool_wakeups_total", "Total worker futex wakeups.", "counter");
        for (const auto& m : snap.micro_pools) f.write_sample_u64("sluice_micro_pool_wakeups_total", {{"pool", m.name}}, m.stats.wakeups);
    }

    if (!snap.byte_caches.empty()) {
        f.write_family_header("sluice_byte_cache_shard_count", "Number of ShardedByteCache shards.", "gauge");
        for (const auto& c : snap.byte_caches) f.write_sample_u64("sluice_byte_cache_shard_count", {{"cache", c.name}}, c.stats.shard_count);
        f.write_family_header("sluice_byte_cache_backing_bytes", "Total backing bytes leased from Core ByteGate.", "gauge");
        for (const auto& c : snap.byte_caches) f.write_sample_i64("sluice_byte_cache_backing_bytes", {{"cache", c.name}}, c.stats.total_backing_bytes);
        f.write_family_header("sluice_byte_cache_cached_idle_bytes", "Total idle bytes cached across shards.", "gauge");
        for (const auto& c : snap.byte_caches) f.write_sample_i64("sluice_byte_cache_cached_idle_bytes", {{"cache", c.name}}, c.stats.total_cached_idle);
        f.write_family_header("sluice_byte_cache_active_direct_leases", "Active direct Core ByteGate bypass leases.", "gauge");
        for (const auto& c : snap.byte_caches) f.write_sample_u64("sluice_byte_cache_active_direct_leases", {{"cache", c.name}}, c.stats.active_direct_leases);
        f.write_family_header("sluice_byte_cache_fast_hits_total", "Total fast-path shard cache hits.", "counter");
        for (const auto& c : snap.byte_caches) f.write_sample_u64("sluice_byte_cache_fast_hits_total", {{"cache", c.name}}, c.stats.fast_hits);
        f.write_family_header("sluice_byte_cache_core_refills_total", "Total refills from Core ByteGate.", "counter");
        for (const auto& c : snap.byte_caches) f.write_sample_u64("sluice_byte_cache_core_refills_total", {{"cache", c.name}}, c.stats.core_refills);
        f.write_family_header("sluice_byte_cache_core_shrinks_total", "Total shrinks returned to Core ByteGate.", "counter");
        for (const auto& c : snap.byte_caches) f.write_sample_u64("sluice_byte_cache_core_shrinks_total", {{"cache", c.name}}, c.stats.core_shrinks);
        f.write_family_header("sluice_byte_cache_core_bypasses_total", "Total direct Core ByteGate bypasses.", "counter");
        for (const auto& c : snap.byte_caches) f.write_sample_u64("sluice_byte_cache_core_bypasses_total", {{"cache", c.name}}, c.stats.core_bypasses);
        f.write_family_header("sluice_byte_cache_peer_reclaims_total", "Total peer shard idle reclaims.", "counter");
        for (const auto& c : snap.byte_caches) f.write_sample_u64("sluice_byte_cache_peer_reclaims_total", {{"cache", c.name}}, c.stats.peer_reclaims);
        f.write_family_header("sluice_byte_cache_remote_returns_total", "Total cross-thread remote lease returns.", "counter");
        for (const auto& c : snap.byte_caches) f.write_sample_u64("sluice_byte_cache_remote_returns_total", {{"cache", c.name}}, c.stats.remote_returns);
        f.write_family_header("sluice_byte_cache_refill_fallbacks_total", "Total refill contention fallbacks to direct acquire.", "counter");
        for (const auto& c : snap.byte_caches) f.write_sample_u64("sluice_byte_cache_refill_fallbacks_total", {{"cache", c.name}}, c.stats.refill_fallbacks);
    }

    if (!snap.net_loops.empty()) {
        f.write_family_header("sluice_net_loop_slot_capacity", "Configured NetLoop fd slot capacity.", "gauge");
        for (const auto& n : snap.net_loops) f.write_sample_u64("sluice_net_loop_slot_capacity", {{"loop", n.name}}, n.stats.slot_capacity);
        f.write_family_header("sluice_net_loop_active_fds", "Active registered file descriptors.", "gauge");
        for (const auto& n : snap.net_loops) f.write_sample_u64("sluice_net_loop_active_fds", {{"loop", n.name}}, n.stats.active_fds);
        f.write_family_header("sluice_net_loop_active_ops", "Active in-flight async I/O operations.", "gauge");
        for (const auto& n : snap.net_loops) f.write_sample_u64("sluice_net_loop_active_ops", {{"loop", n.name}}, n.stats.active_ops);
        f.write_family_header("sluice_net_loop_inflight_external_refs", "Active external wakeup refs pinning NetLoop.", "gauge");
        for (const auto& n : snap.net_loops) f.write_sample_u64("sluice_net_loop_inflight_external_refs", {{"loop", n.name}}, n.stats.inflight_external_refs);
        f.write_family_header("sluice_net_loop_kevent_polls_total", "Total reactor kevent poll calls.", "counter");
        for (const auto& n : snap.net_loops) f.write_sample_u64("sluice_net_loop_kevent_polls_total", {{"loop", n.name}}, n.stats.kevent_polls);
        f.write_family_header("sluice_net_loop_kevent_events_dispatched_total", "Total reactor kevent events dispatched.", "counter");
        for (const auto& n : snap.net_loops) f.write_sample_u64("sluice_net_loop_kevent_events_dispatched_total", {{"loop", n.name}}, n.stats.kevent_events_dispatched);
        f.write_family_header("sluice_net_loop_wake_triggers_total", "Total cross-thread EVFILT_USER wake triggers.", "counter");
        for (const auto& n : snap.net_loops) f.write_sample_u64("sluice_net_loop_wake_triggers_total", {{"loop", n.name}}, n.stats.wake_triggers);
        f.write_family_header("sluice_net_loop_wake_events_received_total", "Total EVFILT_USER wake events received.", "counter");
        for (const auto& n : snap.net_loops) f.write_sample_u64("sluice_net_loop_wake_events_received_total", {{"loop", n.name}}, n.stats.wake_events_received);
        f.write_family_header("sluice_net_loop_bytes_read_total", "Total socket bytes read (fast + reactor).", "counter");
        for (const auto& n : snap.net_loops) f.write_sample_u64("sluice_net_loop_bytes_read_total", {{"loop", n.name}}, n.stats.bytes_read);
        f.write_family_header("sluice_net_loop_bytes_written_total", "Total socket bytes written (fast + reactor).", "counter");
        for (const auto& n : snap.net_loops) f.write_sample_u64("sluice_net_loop_bytes_written_total", {{"loop", n.name}}, n.stats.bytes_written);
        f.write_family_header("sluice_net_loop_read_throttles_total", "Total EVFILT_READ ByteGate throttle transitions.", "counter");
        for (const auto& n : snap.net_loops) f.write_sample_u64("sluice_net_loop_read_throttles_total", {{"loop", n.name}}, n.stats.read_throttles);
        f.write_family_header("sluice_net_loop_read_resumes_total", "Total EVFILT_READ resume transitions.", "counter");
        for (const auto& n : snap.net_loops) f.write_sample_u64("sluice_net_loop_read_resumes_total", {{"loop", n.name}}, n.stats.read_resumes);
        f.write_family_header("sluice_net_loop_ops_cancelled_total", "Total cancelled I/O operations.", "counter");
        for (const auto& n : snap.net_loops) f.write_sample_u64("sluice_net_loop_ops_cancelled_total", {{"loop", n.name}}, n.stats.ops_cancelled);
        f.write_family_header("sluice_net_loop_stale_event_drops_total", "Total generation-mismatched stale events dropped.", "counter");
        for (const auto& n : snap.net_loops) f.write_sample_u64("sluice_net_loop_stale_event_drops_total", {{"loop", n.name}}, n.stats.stale_event_drops);
        f.write_family_header("sluice_net_loop_cq_events_drained_total", "Total CQ events drained in NetLoop::poll_once.", "counter");
        for (const auto& n : snap.net_loops) f.write_sample_u64("sluice_net_loop_cq_events_drained_total", {{"loop", n.name}}, n.stats.cq_events_drained);
        f.write_family_header("sluice_net_loop_resume_nodes_drained_total", "Total cross-thread NetResumeNodes drained.", "counter");
        for (const auto& n : snap.net_loops) f.write_sample_u64("sluice_net_loop_resume_nodes_drained_total", {{"loop", n.name}}, n.stats.resume_nodes_drained);
    }

    if (!snap.circuit_breakers.empty()) {
        f.write_family_header("sluice_control_circuit_breaker_state", "CircuitBreaker state (0=closed, 1=open, 2=half_open).", "gauge");
        for (const auto& b : snap.circuit_breakers) f.write_sample_u64("sluice_control_circuit_breaker_state", {{"breaker", b.name}}, b.stats.state);
        f.write_family_header("sluice_control_circuit_breaker_half_open_inflight", "Currently active HalfOpen probe count.", "gauge");
        for (const auto& b : snap.circuit_breakers) f.write_sample_u64("sluice_control_circuit_breaker_half_open_inflight", {{"breaker", b.name}}, b.stats.half_open_inflight);
        f.write_family_header("sluice_control_circuit_breaker_open_generation", "Monotonic Open-state generation counter.", "gauge");
        for (const auto& b : snap.circuit_breakers) f.write_sample_u64("sluice_control_circuit_breaker_open_generation", {{"breaker", b.name}}, b.stats.open_gen);
        f.write_family_header("sluice_control_circuit_breaker_transitions_to_open_total", "Total transitions into Open state.", "counter");
        for (const auto& b : snap.circuit_breakers) f.write_sample_u64("sluice_control_circuit_breaker_transitions_to_open_total", {{"breaker", b.name}}, b.stats.transitions_to_open);
        f.write_family_header("sluice_control_circuit_breaker_transitions_to_closed_total", "Total recoveries back to Closed state.", "counter");
        for (const auto& b : snap.circuit_breakers) f.write_sample_u64("sluice_control_circuit_breaker_transitions_to_closed_total", {{"breaker", b.name}}, b.stats.transitions_to_closed);
        f.write_family_header("sluice_control_circuit_breaker_rejected_open_total", "Total requests rejected while Open.", "counter");
        for (const auto& b : snap.circuit_breakers) f.write_sample_u64("sluice_control_circuit_breaker_rejected_open_total", {{"breaker", b.name}}, b.stats.rejected_open);
        f.write_family_header("sluice_control_circuit_breaker_rejected_half_open_full_total", "Total requests rejected because HalfOpen probe cap was full.", "counter");
        for (const auto& b : snap.circuit_breakers) f.write_sample_u64("sluice_control_circuit_breaker_rejected_half_open_full_total", {{"breaker", b.name}}, b.stats.rejected_half_open_full);
        f.write_family_header("sluice_control_circuit_breaker_probes_succeeded_total", "Total HalfOpen probes recorded as success.", "counter");
        for (const auto& b : snap.circuit_breakers) f.write_sample_u64("sluice_control_circuit_breaker_probes_succeeded_total", {{"breaker", b.name}}, b.stats.probes_succeeded);
        f.write_family_header("sluice_control_circuit_breaker_probes_failed_total", "Total HalfOpen probes recorded as failure.", "counter");
        for (const auto& b : snap.circuit_breakers) f.write_sample_u64("sluice_control_circuit_breaker_probes_failed_total", {{"breaker", b.name}}, b.stats.probes_failed);
        f.write_family_header("sluice_control_circuit_breaker_probes_aborted_total", "Total HalfOpen probes released neutrally.", "counter");
        for (const auto& b : snap.circuit_breakers) f.write_sample_u64("sluice_control_circuit_breaker_probes_aborted_total", {{"breaker", b.name}}, b.stats.probes_aborted);
    }

    if (!snap.retry_budgets.empty()) {
        f.write_family_header("sluice_control_retry_budget_tokens", "Current tokens available in RetryBudget bank.", "gauge");
        for (const auto& r : snap.retry_budgets) f.write_sample_u64("sluice_control_retry_budget_tokens", {{"budget", r.name}}, r.stats.tokens);
        f.write_family_header("sluice_control_retry_budget_deposits_total", "Total normal-request token deposits.", "counter");
        for (const auto& r : snap.retry_budgets) f.write_sample_u64("sluice_control_retry_budget_deposits_total", {{"budget", r.name}}, r.stats.deposits);
        f.write_family_header("sluice_control_retry_budget_retries_allowed_budget_total", "Total retries admitted from token bank.", "counter");
        for (const auto& r : snap.retry_budgets) f.write_sample_u64("sluice_control_retry_budget_retries_allowed_budget_total", {{"budget", r.name}}, r.stats.retries_allowed_budget);
        f.write_family_header("sluice_control_retry_budget_retries_allowed_floor_total", "Total retries admitted by low-QPS GCRA floor.", "counter");
        for (const auto& r : snap.retry_budgets) f.write_sample_u64("sluice_control_retry_budget_retries_allowed_floor_total", {{"budget", r.name}}, r.stats.retries_allowed_floor);
        f.write_family_header("sluice_control_retry_budget_retries_rejected_total", "Total retries rejected by RetryBudget.", "counter");
        for (const auto& r : snap.retry_budgets) f.write_sample_u64("sluice_control_retry_budget_retries_rejected_total", {{"budget", r.name}}, r.stats.retries_rejected);
    }

    if (!snap.gcra_limiters.empty()) {
        f.write_family_header("sluice_control_gcra_rate_units", "Configured GCRA rate units per period.", "gauge");
        for (const auto& g : snap.gcra_limiters) f.write_sample_u64("sluice_control_gcra_rate_units", {{"limiter", g.name}}, g.stats.rate_units);
        f.write_family_header("sluice_control_gcra_burst_units", "Configured GCRA maximum burst units.", "gauge");
        for (const auto& g : snap.gcra_limiters) f.write_sample_u64("sluice_control_gcra_burst_units", {{"limiter", g.name}}, g.stats.burst_units);
        f.write_family_header("sluice_control_gcra_remaining_burst_units", "Remaining instantaneous burst units.", "gauge");
        for (const auto& g : snap.gcra_limiters) f.write_sample_u64("sluice_control_gcra_remaining_burst_units", {{"limiter", g.name}}, g.stats.remaining_burst_units);
        f.write_family_header("sluice_control_gcra_debt_nanoseconds", "Current GCRA TAT debt ahead of now in nanoseconds.", "gauge");
        for (const auto& g : snap.gcra_limiters) f.write_sample_u64("sluice_control_gcra_debt_nanoseconds", {{"limiter", g.name}}, g.stats.debt_ns);
    }

    if (!snap.adaptive_controllers.empty()) {
        f.write_family_header("sluice_control_adaptive_current_limit", "Current active limit or budget managed by AdaptiveController.", "gauge");
        for (const auto& a : snap.adaptive_controllers) f.write_sample_u64("sluice_control_adaptive_current_limit", {{"controller", a.name}}, a.stats.current_limit);
        f.write_family_header("sluice_control_adaptive_min_limit", "Configured hard lower limit.", "gauge");
        for (const auto& a : snap.adaptive_controllers) f.write_sample_u64("sluice_control_adaptive_min_limit", {{"controller", a.name}}, a.stats.min_limit);
        f.write_family_header("sluice_control_adaptive_max_limit", "Configured hard upper limit.", "gauge");
        for (const auto& a : snap.adaptive_controllers) f.write_sample_u64("sluice_control_adaptive_max_limit", {{"controller", a.name}}, a.stats.max_limit);
        f.write_family_header("sluice_control_adaptive_fast_reserve", "Current fast-lane reserve.", "gauge");
        for (const auto& a : snap.adaptive_controllers) f.write_sample_u64("sluice_control_adaptive_fast_reserve", {{"controller", a.name}}, a.stats.fast_reserve);
        f.write_family_header("sluice_control_adaptive_observed_latency_seconds", "Latest observed control signal latency in seconds.", "gauge");
        for (const auto& a : snap.adaptive_controllers) f.write_sample_double("sluice_control_adaptive_observed_latency_seconds", {{"controller", a.name}}, a.stats.observed_latency_us * 1e-6);
        f.write_family_header("sluice_control_adaptive_steps_total", "Total non-throttled adaptive control steps executed.", "counter");
        for (const auto& a : snap.adaptive_controllers) f.write_sample_u64("sluice_control_adaptive_steps_total", {{"controller", a.name}}, a.stats.total_steps);
        f.write_family_header("sluice_control_adaptive_applied_total", "Total steps that mutated the target limit or reserve.", "counter");
        for (const auto& a : snap.adaptive_controllers) f.write_sample_u64("sluice_control_adaptive_applied_total", {{"controller", a.name}}, a.stats.total_applied);
        f.write_family_header("sluice_control_adaptive_increases_total", "Total adaptive limit increases applied.", "counter");
        for (const auto& a : snap.adaptive_controllers) f.write_sample_u64("sluice_control_adaptive_increases_total", {{"controller", a.name}}, a.stats.total_increases);
        f.write_family_header("sluice_control_adaptive_decreases_total", "Total adaptive limit decreases applied.", "counter");
        for (const auto& a : snap.adaptive_controllers) f.write_sample_u64("sluice_control_adaptive_decreases_total", {{"controller", a.name}}, a.stats.total_decreases);
        f.write_family_header("sluice_control_adaptive_throttled_total", "Total steps skipped by min_interval_ns throttling.", "counter");
        for (const auto& a : snap.adaptive_controllers) f.write_sample_u64("sluice_control_adaptive_throttled_total", {{"controller", a.name}}, a.stats.total_throttled);
    }

    if (!snap.codel_shedders.empty()) {
        f.write_family_header("sluice_control_codel_dropping", "1 if CodelShedder is currently in dropping state, else 0.", "gauge");
        for (const auto& c : snap.codel_shedders) f.write_sample_u64("sluice_control_codel_dropping", {{"shedder", c.name}}, c.stats.dropping ? 1u : 0u);
        f.write_family_header("sluice_control_codel_drop_count", "Current CoDel drop_count control variable.", "gauge");
        for (const auto& c : snap.codel_shedders) f.write_sample_u64("sluice_control_codel_drop_count", {{"shedder", c.name}}, c.stats.drop_count);
        f.write_family_header("sluice_control_codel_min_sojourn_seconds", "Minimum observed sojourn time in current CoDel window (seconds).", "gauge");
        for (const auto& c : snap.codel_shedders) f.write_sample_double("sluice_control_codel_min_sojourn_seconds", {{"shedder", c.name}}, static_cast<double>(c.stats.min_sojourn_ns) * 1e-9);
        f.write_family_header("sluice_control_codel_dequeued_total", "Total items evaluated by CodelShedder.", "counter");
        for (const auto& c : snap.codel_shedders) f.write_sample_u64("sluice_control_codel_dequeued_total", {{"shedder", c.name}}, c.stats.total_dequeued);
        f.write_family_header("sluice_control_codel_accepted_total", "Total items accepted by CodelShedder.", "counter");
        for (const auto& c : snap.codel_shedders) f.write_sample_u64("sluice_control_codel_accepted_total", {{"shedder", c.name}}, c.stats.total_accepted);
        f.write_family_header("sluice_control_codel_shed_total", "Total items shed by CodelShedder.", "counter");
        for (const auto& c : snap.codel_shedders) f.write_sample_u64("sluice_control_codel_shed_total", {{"shedder", c.name}}, c.stats.total_shed);
        f.write_family_header("sluice_control_codel_lifo_preferred_total", "Total adaptive LIFO recommendations emitted by CodelShedder.", "counter");
        for (const auto& c : snap.codel_shedders) f.write_sample_u64("sluice_control_codel_lifo_preferred_total", {{"shedder", c.name}}, c.stats.total_lifo_preferred);
        f.write_family_header("sluice_control_codel_drop_transitions_total", "Total transitions into CoDel dropping state.", "counter");
        for (const auto& c : snap.codel_shedders) f.write_sample_u64("sluice_control_codel_drop_transitions_total", {{"shedder", c.name}}, c.stats.drop_transitions);
    }

    if (!snap.hedge_controllers.empty()) {
        f.write_family_header("sluice_control_hedge_tokens_available", "Available hedge budget tokens.", "gauge");
        for (const auto& h : snap.hedge_controllers) f.write_sample_u64("sluice_control_hedge_tokens_available", {{"hedge", h.name}}, h.stats.tokens_available);
        f.write_family_header("sluice_control_hedge_active_window_hedges", "Hedges admitted in the current budget window.", "gauge");
        for (const auto& h : snap.hedge_controllers) f.write_sample_u64("sluice_control_hedge_active_window_hedges", {{"hedge", h.name}}, h.stats.active_window_hedges);
        f.write_family_header("sluice_control_hedge_primary_recorded_total", "Total primary requests recorded by HedgeController.", "counter");
        for (const auto& h : snap.hedge_controllers) f.write_sample_u64("sluice_control_hedge_primary_recorded_total", {{"hedge", h.name}}, h.stats.primary_recorded);
        f.write_family_header("sluice_control_hedge_allowed_total", "Total hedged requests allowed by HedgeController.", "counter");
        for (const auto& h : snap.hedge_controllers) f.write_sample_u64("sluice_control_hedge_allowed_total", {{"hedge", h.name}}, h.stats.hedges_allowed);
        f.write_family_header("sluice_control_hedge_rejected_total", "Total hedged requests rejected by HedgeController.", "counter");
        for (const auto& h : snap.hedge_controllers) f.write_sample_u64("sluice_control_hedge_rejected_total", {{"hedge", h.name}}, h.stats.hedges_rejected);
    }

    if (!snap.ipc_rings.empty()) {
        f.write_family_header("sluice_ipc_ring_data_capacity_bytes", "Configured ShmRing data capacity in bytes.", "gauge");
        for (const auto& r : snap.ipc_rings) f.write_sample_u64("sluice_ipc_ring_data_capacity_bytes", {{"ring", r.name}}, r.stats.data_capacity);
        f.write_family_header("sluice_ipc_ring_used_bytes", "Currently unread bytes in ShmRing.", "gauge");
        for (const auto& r : snap.ipc_rings) f.write_sample_u64("sluice_ipc_ring_used_bytes", {{"ring", r.name}}, r.stats.used_bytes);
        f.write_family_header("sluice_ipc_ring_producer_closed", "1 if ShmRing producer is closed, else 0.", "gauge");
        for (const auto& r : snap.ipc_rings) f.write_sample_u64("sluice_ipc_ring_producer_closed", {{"ring", r.name}}, r.stats.producer_closed ? 1u : 0u);
        f.write_family_header("sluice_ipc_ring_consumer_closed", "1 if ShmRing consumer is closed, else 0.", "gauge");
        for (const auto& r : snap.ipc_rings) f.write_sample_u64("sluice_ipc_ring_consumer_closed", {{"ring", r.name}}, r.stats.consumer_closed ? 1u : 0u);
        f.write_family_header("sluice_ipc_ring_epoch", "ShmRing header epoch.", "gauge");
        for (const auto& r : snap.ipc_rings) f.write_sample_u64("sluice_ipc_ring_epoch", {{"ring", r.name}}, r.stats.epoch);
        f.write_family_header("sluice_ipc_ring_frames_committed_total", "Total frames committed to ShmRing.", "counter");
        for (const auto& r : snap.ipc_rings) f.write_sample_u64("sluice_ipc_ring_frames_committed_total", {{"ring", r.name}}, r.stats.frames_committed);
        f.write_family_header("sluice_ipc_ring_bytes_committed_total", "Total payload bytes committed to ShmRing.", "counter");
        for (const auto& r : snap.ipc_rings) f.write_sample_u64("sluice_ipc_ring_bytes_committed_total", {{"ring", r.name}}, r.stats.bytes_committed);
        f.write_family_header("sluice_ipc_ring_frames_consumed_total", "Total frames consumed from ShmRing.", "counter");
        for (const auto& r : snap.ipc_rings) f.write_sample_u64("sluice_ipc_ring_frames_consumed_total", {{"ring", r.name}}, r.stats.frames_consumed);
        f.write_family_header("sluice_ipc_ring_bytes_consumed_total", "Total payload bytes consumed from ShmRing.", "counter");
        for (const auto& r : snap.ipc_rings) f.write_sample_u64("sluice_ipc_ring_bytes_consumed_total", {{"ring", r.name}}, r.stats.bytes_consumed);
    }

    if (!snap.fair_quotas.empty()) {
        f.write_family_header("sluice_fair_quota_total_units_per_sec", "Configured WeightedFairQuota total units per second.", "gauge");
        for (const auto& q : snap.fair_quotas) f.write_sample_u64("sluice_fair_quota_total_units_per_sec", {{"quota", q.name}}, q.stats.total_units_per_sec);
        f.write_family_header("sluice_fair_quota_shared_burst_units", "Configured WeightedFairQuota shared burst units.", "gauge");
        for (const auto& q : snap.fair_quotas) f.write_sample_u64("sluice_fair_quota_shared_burst_units", {{"quota", q.name}}, q.stats.shared_burst_units);
        f.write_family_header("sluice_fair_quota_registered_tenants", "Registered tenants in WeightedFairQuota.", "gauge");
        for (const auto& q : snap.fair_quotas) f.write_sample_u64("sluice_fair_quota_registered_tenants", {{"quota", q.name}}, q.stats.registered_tenants);
        f.write_family_header("sluice_fair_quota_work_conserving", "1 if WeightedFairQuota is work-conserving, else 0.", "gauge");
        for (const auto& q : snap.fair_quotas) f.write_sample_u64("sluice_fair_quota_work_conserving", {{"quota", q.name}}, q.stats.work_conserving ? 1u : 0u);
        f.write_family_header("sluice_fair_quota_acquired_units_total", "Total units acquired from WeightedFairQuota.", "counter");
        for (const auto& q : snap.fair_quotas) f.write_sample_u64("sluice_fair_quota_acquired_units_total", {{"quota", q.name}}, q.stats.total_acquired_units);
        f.write_family_header("sluice_fair_quota_borrowed_units_total", "Total idle units borrowed in WeightedFairQuota.", "counter");
        for (const auto& q : snap.fair_quotas) f.write_sample_u64("sluice_fair_quota_borrowed_units_total", {{"quota", q.name}}, q.stats.total_borrowed_units);
        f.write_family_header("sluice_fair_quota_rejected_requests_total", "Total requests rejected by WeightedFairQuota.", "counter");
        for (const auto& q : snap.fair_quotas) f.write_sample_u64("sluice_fair_quota_rejected_requests_total", {{"quota", q.name}}, q.stats.total_rejected_requests);
    }

    if (!snap.tenant_quotas.empty()) {
        f.write_family_header("sluice_tenant_quota_registered", "1 if tenant is registered in TenantConcurrencyQuota, else 0.", "gauge");
        for (const auto& t : snap.tenant_quotas) f.write_sample_u64("sluice_tenant_quota_registered", {{"tenant", t.name}}, t.stats.registered ? 1u : 0u);
        f.write_family_header("sluice_tenant_quota_max_inflight", "Configured max in-flight concurrency for tenant.", "gauge");
        for (const auto& t : snap.tenant_quotas) f.write_sample_u64("sluice_tenant_quota_max_inflight", {{"tenant", t.name}}, t.stats.max_inflight);
        f.write_family_header("sluice_tenant_quota_max_bytes", "Configured max in-flight bytes for tenant.", "gauge");
        for (const auto& t : snap.tenant_quotas) f.write_sample_u64("sluice_tenant_quota_max_bytes", {{"tenant", t.name}}, t.stats.max_bytes);
        f.write_family_header("sluice_tenant_quota_current_inflight", "Current in-flight requests for tenant.", "gauge");
        for (const auto& t : snap.tenant_quotas) f.write_sample_u64("sluice_tenant_quota_current_inflight", {{"tenant", t.name}}, t.stats.current_inflight);
        f.write_family_header("sluice_tenant_quota_current_bytes", "Current in-flight bytes for tenant.", "gauge");
        for (const auto& t : snap.tenant_quotas) f.write_sample_u64("sluice_tenant_quota_current_bytes", {{"tenant", t.name}}, t.stats.current_bytes);
        f.write_family_header("sluice_tenant_quota_rejected_requests_total", "Total requests rejected for tenant.", "counter");
        for (const auto& t : snap.tenant_quotas) f.write_sample_u64("sluice_tenant_quota_rejected_requests_total", {{"tenant", t.name}}, t.stats.rejected_requests);
    }

    if (!snap.priority_shedders.empty()) {
        static constexpr const char* kLevelNames[8] = {"0", "1", "2", "3", "4", "5", "6", "7"};
        f.write_family_header("sluice_priority_shedder_dequeued_total", "Total requests dequeued by PriorityLoadShedder.", "counter");
        for (const auto& p : snap.priority_shedders) f.write_sample_u64("sluice_priority_shedder_dequeued_total", {{"shedder", p.name}}, p.stats.total_dequeued);
        f.write_family_header("sluice_priority_shedder_accepted_total", "Total requests accepted by PriorityLoadShedder.", "counter");
        for (const auto& p : snap.priority_shedders) f.write_sample_u64("sluice_priority_shedder_accepted_total", {{"shedder", p.name}}, p.stats.total_accepted);
        f.write_family_header("sluice_priority_shedder_shed_total", "Total requests shed by PriorityLoadShedder.", "counter");
        for (const auto& p : snap.priority_shedders) f.write_sample_u64("sluice_priority_shedder_shed_total", {{"shedder", p.name}}, p.stats.total_shed);
        f.write_family_header("sluice_priority_shedder_prefer_lifo_total", "Total adaptive LIFO recommendations by PriorityLoadShedder.", "counter");
        for (const auto& p : snap.priority_shedders) f.write_sample_u64("sluice_priority_shedder_prefer_lifo_total", {{"shedder", p.name}}, p.stats.total_prefer_lifo);
        f.write_family_header("sluice_priority_shedder_shed_by_level_total", "Total requests shed per priority level.", "counter");
        for (const auto& p : snap.priority_shedders) {
            for (std::size_t lvl = 0u; lvl < 8u; ++lvl) {
                f.write_sample_u64("sluice_priority_shedder_shed_by_level_total",
                                   {{"shedder", p.name}, {"level", kLevelNames[lvl]}},
                                   p.stats.shed_by_level[lvl]);
            }
        }
    }

    if (!snap.committer_ingresses.empty()) {
        f.write_family_header("sluice_committer_ingress_slow_budget_scale_permille", "Recommended slow-path budget scale in permille.", "gauge");
        for (const auto& c : snap.committer_ingresses) f.write_sample_u64("sluice_committer_ingress_slow_budget_scale_permille", {{"committer", c.name}}, c.stats.slow_budget_scale_permille);
        f.write_family_header("sluice_committer_ingress_recommended_fast_reserve_bytes", "Recommended dynamic fast_reserve_bytes.", "gauge");
        for (const auto& c : snap.committer_ingresses) f.write_sample_u64("sluice_committer_ingress_recommended_fast_reserve_bytes", {{"committer", c.name}}, c.stats.recommended_fast_reserve_bytes);
        f.write_family_header("sluice_committer_ingress_hol_stalled", "1 if OrderedCommitter next_commit_ord is HOL-stalled, else 0.", "gauge");
        for (const auto& c : snap.committer_ingresses) f.write_sample_u64("sluice_committer_ingress_hol_stalled", {{"committer", c.name}}, c.stats.hol_stalled ? 1u : 0u);
        f.write_family_header("sluice_committer_ingress_stall_ns", "Elapsed HOL stall duration in nanoseconds.", "gauge");
        for (const auto& c : snap.committer_ingresses) f.write_sample_u64("sluice_committer_ingress_stall_ns", {{"committer", c.name}}, c.stats.stall_ns);
        f.write_family_header("sluice_committer_ingress_window_occupancy_permille", "Current reorder window occupancy in permille.", "gauge");
        for (const auto& c : snap.committer_ingresses) f.write_sample_u64("sluice_committer_ingress_window_occupancy_permille", {{"committer", c.name}}, c.stats.window_occupancy_permille);
    }

    if (!snap.shm_slab_pools.empty()) {
        f.write_family_header("sluice_shm_slab_pool_id", "Configured ShmSlabPool identifier.", "gauge");
        for (const auto& s : snap.shm_slab_pools) f.write_sample_u64("sluice_shm_slab_pool_id", {{"slab", s.name}}, s.stats.pool_id);
        f.write_family_header("sluice_shm_slab_slot_bytes", "Configured bytes per slab slot.", "gauge");
        for (const auto& s : snap.shm_slab_pools) f.write_sample_u64("sluice_shm_slab_slot_bytes", {{"slab", s.name}}, s.stats.slot_bytes);
        f.write_family_header("sluice_shm_slab_slot_count", "Configured total slab slots.", "gauge");
        for (const auto& s : snap.shm_slab_pools) f.write_sample_u64("sluice_shm_slab_slot_count", {{"slab", s.name}}, s.stats.slot_count);
        f.write_family_header("sluice_shm_slab_active_slots", "Currently allocated/in-flight slab slots.", "gauge");
        for (const auto& s : snap.shm_slab_pools) f.write_sample_u64("sluice_shm_slab_active_slots", {{"slab", s.name}}, s.stats.active_slots);
        f.write_family_header("sluice_shm_slab_epoch", "ShmSlabPool header epoch.", "gauge");
        for (const auto& s : snap.shm_slab_pools) f.write_sample_u64("sluice_shm_slab_epoch", {{"slab", s.name}}, s.stats.epoch);
        f.write_family_header("sluice_shm_slab_alloc_total", "Total slab slot allocations.", "counter");
        for (const auto& s : snap.shm_slab_pools) f.write_sample_u64("sluice_shm_slab_alloc_total", {{"slab", s.name}}, s.stats.alloc_count);
        f.write_family_header("sluice_shm_slab_release_total", "Total slab slot releases.", "counter");
        for (const auto& s : snap.shm_slab_pools) f.write_sample_u64("sluice_shm_slab_release_total", {{"slab", s.name}}, s.stats.release_count);
        f.write_family_header("sluice_shm_slab_reclaim_total", "Total orphaned slab slots reclaimed.", "counter");
        for (const auto& s : snap.shm_slab_pools) f.write_sample_u64("sluice_shm_slab_reclaim_total", {{"slab", s.name}}, s.stats.reclaim_count);
    }

    if (!snap.task_groups.empty()) {
        f.write_family_header("sluice_task_group_active_tasks", "Currently active tasks in TaskGroup.", "gauge");
        for (const auto& g : snap.task_groups) f.write_sample_u64("sluice_task_group_active_tasks", {{"group", g.name}}, g.stats.active_tasks);
        f.write_family_header("sluice_task_group_completed_tasks_total", "Total completed tasks in TaskGroup.", "counter");
        for (const auto& g : snap.task_groups) f.write_sample_u64("sluice_task_group_completed_tasks_total", {{"group", g.name}}, g.stats.completed_tasks);
        f.write_family_header("sluice_task_group_cancelled_tasks_total", "Total cancelled or skipped tasks in TaskGroup.", "counter");
        for (const auto& g : snap.task_groups) f.write_sample_u64("sluice_task_group_cancelled_tasks_total", {{"group", g.name}}, g.stats.cancelled_tasks);
        f.write_family_header("sluice_task_group_cancelled", "1 if TaskGroup has active cancellation, else 0.", "gauge");
        for (const auto& g : snap.task_groups) f.write_sample_u64("sluice_task_group_cancelled", {{"group", g.name}}, g.stats.cancelled ? 1u : 0u);
        f.write_family_header("sluice_task_group_has_error", "1 if TaskGroup recorded a task error, else 0.", "gauge");
        for (const auto& g : snap.task_groups) f.write_sample_u64("sluice_task_group_has_error", {{"group", g.name}}, g.stats.has_error ? 1u : 0u);
    }

    return f.take();
}

// Zero-heap Prometheus text exposition formatter writing into a caller-owned char span.
class SpanPrometheusWriter {
public:
    SpanPrometheusWriter() noexcept = default;
    SpanPrometheusWriter(char* dst, std::size_t cap) noexcept
        : dst_(dst), cap_(dst != nullptr ? cap : 0u) {}

    void reset() noexcept {
        pos_ = 0u;
        overflowed_ = false;
    }

    [[nodiscard]] const char* data() const noexcept { return dst_; }
    [[nodiscard]] std::size_t size() const noexcept { return pos_; }
    [[nodiscard]] std::size_t capacity() const noexcept { return cap_; }
    [[nodiscard]] std::size_t remaining() const noexcept { return (pos_ <= cap_) ? (cap_ - pos_) : 0u; }
    [[nodiscard]] bool overflowed() const noexcept { return overflowed_; }
    [[nodiscard]] bool ok() const noexcept { return !overflowed_; }
    [[nodiscard]] std::string_view view() const noexcept {
        return (dst_ != nullptr) ? std::string_view(dst_, pos_) : std::string_view{};
    }

    void append(std::string_view s) noexcept {
        if (s.empty()) {
            return;
        }
        if (overflowed_ || dst_ == nullptr || s.size() > remaining()) {
            overflowed_ = true;
            return;
        }
        for (std::size_t i = 0u; i < s.size(); ++i) {
            dst_[pos_ + i] = s[i];
        }
        pos_ += s.size();
    }

    void append_char(char c) noexcept {
        if (overflowed_ || dst_ == nullptr || remaining() < 1u) {
            overflowed_ = true;
            return;
        }
        dst_[pos_++] = c;
    }

    void append_u64(uint64_t val) noexcept {
        char buf[32];
        const int n = std::snprintf(buf, sizeof(buf), "%llu", static_cast<unsigned long long>(val));
        if (n > 0) {
            append(std::string_view(buf, static_cast<std::size_t>(n)));
        }
    }

    void append_double(double val) noexcept {
        if (std::isnan(val)) {
            append("NaN");
            return;
        }
        if (std::isinf(val)) {
            append(val < 0.0 ? "-Inf" : "+Inf");
            return;
        }
        char buf[64];
        const int n = std::snprintf(buf, sizeof(buf), "%.9g", val);
        if (n <= 0) {
            append_char('0');
            return;
        }
        const std::size_t len = (static_cast<std::size_t>(n) < sizeof(buf))
                                    ? static_cast<std::size_t>(n)
                                    : (sizeof(buf) - 1u);
        for (std::size_t i = 0u; i < len; ++i) {
            append_char(buf[i] == ',' ? '.' : buf[i]);
        }
    }

    void append_escaped_label(std::string_view val) noexcept {
        for (char c : val) {
            switch (c) {
                case '\\': append("\\\\"); break;
                case '"':  append("\\\""); break;
                case '\n': append("\\n");  break;
                default:   append_char(c); break;
            }
        }
    }

    void write_help_type(std::string_view name, std::string_view help, std::string_view type) noexcept {
        append("# HELP ");
        append(name);
        append_char(' ');
        append(help);
        append_char('\n');
        append("# TYPE ");
        append(name);
        append_char(' ');
        append(type);
        append_char('\n');
    }

    void write_sample_u64(std::string_view name,
                          std::string_view label_key,
                          std::string_view label_val,
                          uint64_t val) noexcept {
        append(name);
        if (!label_key.empty()) {
            append_char('{');
            append(label_key);
            append("=\"");
            append_escaped_label(label_val);
            append("\"}");
        }
        append_char(' ');
        append_u64(val);
        append_char('\n');
    }

    void write_sample_double(std::string_view name,
                             std::string_view label_key,
                             std::string_view label_val,
                             double val) noexcept {
        append(name);
        if (!label_key.empty()) {
            append_char('{');
            append(label_key);
            append("=\"");
            append_escaped_label(label_val);
            append("\"}");
        }
        append_char(' ');
        append_double(val);
        append_char('\n');
    }

private:
    char*       dst_ = nullptr;
    std::size_t cap_ = 0u;
    std::size_t pos_ = 0u;
    bool        overflowed_ = false;
};

} // namespace telemetry
} // namespace sluice

#endif // SLUICE_TELEMETRY_PROMETHEUS_HPP
