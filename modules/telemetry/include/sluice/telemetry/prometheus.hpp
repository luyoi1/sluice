#ifndef SLUICE_TELEMETRY_PROMETHEUS_HPP
#define SLUICE_TELEMETRY_PROMETHEUS_HPP

#include <sluice/sluice_c.h>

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

// Exact 23 finite upper bounds (microseconds) for Sluice's 24-bucket logarithmic histogram
// (src/core/latency_hist.h):
//   bucket 0     : [0, 1) us
//   bucket k     : [2^(k-1), 2^k) us  (1 <= k <= 22)
//   bucket 23    : [2^22, +inf) us    (4,194,304 us = 4.194304 s)
inline constexpr std::array<uint64_t, SLC_LATENCY_BUCKETS - 1u> kLatencyBucketUpperBoundsUs = {
    1ULL, 2ULL, 4ULL, 8ULL, 16ULL, 32ULL, 64ULL, 128ULL,
    256ULL, 512ULL, 1024ULL, 2048ULL, 4096ULL, 8192ULL, 16384ULL, 32768ULL,
    65536ULL, 131072ULL, 262144ULL, 524288ULL, 1048576ULL, 2097152ULL, 4194304ULL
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

    uint64_t start_time_unix_ns = 0u;
    uint64_t time_unix_ns = 0u;
    std::string service_name = "sluice";
    std::vector<EngineEntry> engines;
    std::vector<GateEntry> gates;
    std::vector<LaneEntry> lanes;
    std::vector<CqEntry> cqs;
    std::vector<CommitterEntry> committers;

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

    return f.take();
}

} // namespace telemetry
} // namespace sluice

#endif // SLUICE_TELEMETRY_PROMETHEUS_HPP
