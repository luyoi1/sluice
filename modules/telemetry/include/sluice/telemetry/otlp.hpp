#ifndef SLUICE_TELEMETRY_OTLP_HPP
#define SLUICE_TELEMETRY_OTLP_HPP

#include <sluice/sluice_c.h>
#include <sluice/telemetry/pftrace.hpp>
#include <sluice/telemetry/prometheus.hpp>
#include <sluice/telemetry/wire.hpp>

#include <algorithm>
#include <array>
#include <chrono>
#include <cmath>
#include <cstddef>
#include <cstdint>
#include <cstdio>
#include <map>
#include <string>
#include <string_view>
#include <tuple>
#include <utility>
#include <vector>

#ifndef SLUICE_TELEMETRY_SCOPE_VERSION
#define SLUICE_TELEMETRY_SCOPE_VERSION "1.7.0"
#endif

namespace sluice {
namespace telemetry {

/// Calibrate (unix_epoch_ns - slc_monotonic_now_ns()) via midpoint bracketing.
/// Zero global state, zero heap allocation, noexcept.
[[nodiscard]] inline int64_t otlp_wall_clock_offset_ns() noexcept {
    const uint64_t mono_before = slc_monotonic_now_ns();
    const auto sys_dur = std::chrono::system_clock::now().time_since_epoch();
    const uint64_t mono_after = slc_monotonic_now_ns();
    const int64_t sys_ns =
        std::chrono::duration_cast<std::chrono::nanoseconds>(sys_dur).count();
    const uint64_t mono_mid =
        mono_before + ((mono_after >= mono_before) ? ((mono_after - mono_before) >> 1u) : 0u);
    return sys_ns - static_cast<int64_t>(mono_mid);
}

namespace otlp_detail {

inline uint64_t mix64(uint64_t v) noexcept {
    v = (v ^ (v >> 30u)) * 0xBF58476D1CE4E5B9ULL;
    v = (v ^ (v >> 27u)) * 0x94D049BB133111EBULL;
    return v ^ (v >> 31u);
}

inline uint64_t hash_string_view(std::string_view s) noexcept {
    uint64_t h = 0xCBF29CE484222325ULL;
    for (unsigned char c : s) {
        h ^= static_cast<uint64_t>(c);
        h *= 0x100000001B3ULL;
    }
    return mix64(h);
}

inline void append_json_escaped(std::string& out, std::string_view s) {
    out.push_back('"');
    for (unsigned char c : s) {
        switch (c) {
            case '"':  out.append("\\\""); break;
            case '\\': out.append("\\\\"); break;
            case '\b': out.append("\\b");  break;
            case '\f': out.append("\\f");  break;
            case '\n': out.append("\\n");  break;
            case '\r': out.append("\\r");  break;
            case '\t': out.append("\\t");  break;
            default:
                if (c < 0x20u) {
                    char esc[8];
                    std::snprintf(esc, sizeof(esc), "\\u%04x", static_cast<unsigned>(c));
                    out.append(esc);
                } else {
                    out.push_back(static_cast<char>(c));
                }
                break;
        }
    }
    out.push_back('"');
}

inline void append_json_u64_str(std::string& out, uint64_t v) {
    char buf[32];
    const int n = std::snprintf(buf, sizeof(buf), "\"%llu\"",
                                static_cast<unsigned long long>(v));
    if (n > 0) out.append(buf, static_cast<std::size_t>(n));
}

inline void append_json_i64_str(std::string& out, int64_t v) {
    char buf[32];
    const int n = std::snprintf(buf, sizeof(buf), "\"%lld\"",
                                static_cast<long long>(v));
    if (n > 0) out.append(buf, static_cast<std::size_t>(n));
}

inline void append_json_double(std::string& out, double v) {
    if (!std::isfinite(v)) {
        out.append("0");
        return;
    }
    char buf[64];
    const int n = std::snprintf(buf, sizeof(buf), "%.12g", v);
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

inline void append_hex(std::string& out, const uint8_t* bytes, std::size_t len) {
    static constexpr char kHex[] = "0123456789abcdef";
    for (std::size_t i = 0u; i < len; ++i) {
        out.push_back(kHex[(bytes[i] >> 4u) & 0xFu]);
        out.push_back(kHex[bytes[i] & 0xFu]);
    }
}

inline void put_be64(uint8_t* dst, uint64_t val) noexcept {
    for (int i = 0; i < 8; ++i) {
        dst[i] = static_cast<uint8_t>((val >> ((7 - i) * 8)) & 0xFFu);
    }
}

// Deterministic non-zero 16-byte OTLP trace_id and 8-byte span_id derivations.
inline std::array<uint8_t, 16> make_trace_id(uint64_t hi, uint64_t lo) noexcept {
    std::array<uint8_t, 16> id{};
    if (hi == 0u && lo == 0u) {
        lo = 1u;
    }
    put_be64(id.data(), hi);
    put_be64(id.data() + 8u, lo);
    return id;
}

inline std::array<uint8_t, 8> make_span_id(uint64_t seed) noexcept {
    std::array<uint8_t, 8> id{};
    uint64_t v = (seed != 0u) ? seed : 1u;
    // SplitMix64 finalizer for uniform non-colliding IDs
    v = (v ^ (v >> 30u)) * 0xBF58476D1CE4E5B9ULL;
    v = (v ^ (v >> 27u)) * 0x94D049BB133111EBULL;
    v = v ^ (v >> 31u);
    if (v == 0u) v = 1u;
    put_be64(id.data(), v);
    return id;
}

// Wire helpers for OTLP KeyValue / AnyValue
inline void write_pb_kv_str(WireWriter& parent, uint32_t field,
                            std::string_view k, std::string_view v) {
    WireWriter av;
    av.write_string(1u, v); // AnyValue.string_value = 1
    WireWriter kv;
    kv.write_string(1u, k);
    kv.write_message(2u, av);
    parent.write_message(field, kv);
}

inline void write_pb_kv_int(WireWriter& parent, uint32_t field,
                            std::string_view k, int64_t v) {
    WireWriter av;
    av.write_int64(3u, v); // AnyValue.int_value = 3
    WireWriter kv;
    kv.write_string(1u, k);
    kv.write_message(2u, av);
    parent.write_message(field, kv);
}

inline void append_json_kv_str(std::string& out, std::string_view k, std::string_view v) {
    out.append("{\"key\":");
    append_json_escaped(out, k);
    out.append(",\"value\":{\"stringValue\":");
    append_json_escaped(out, v);
    out.append("}}");
}

inline void append_json_kv_int(std::string& out, std::string_view k, int64_t v) {
    out.append("{\"key\":");
    append_json_escaped(out, k);
    out.append(",\"value\":{\"intValue\":");
    append_json_i64_str(out, v);
    out.append("}}");
}

struct OtlpAttr {
    std::string key;
    std::string str_val;
    int64_t int_val = 0;
    bool is_int = false;
};

struct OtlpDataPoint {
    std::vector<OtlpAttr> attrs;
    int64_t value = 0;
};

struct OtlpHistPoint {
    std::vector<OtlpAttr> attrs;
    ConsistentHistogram hist{};
};

struct OtlpMetric {
    std::string name;
    std::string description;
    std::string unit;
    enum class Kind { Gauge, Sum, Histogram } kind = Kind::Gauge;
    bool is_monotonic = false;
    std::vector<OtlpDataPoint> points;
    std::vector<OtlpHistPoint> hist_points;
};

inline std::vector<OtlpMetric> build_metrics(const TelemetrySnapshot& snap) {
    std::vector<OtlpMetric> metrics;
    auto push_gauge = [&](std::string name, std::string desc, std::string unit,
                          std::vector<OtlpDataPoint> pts) {
        if (!pts.empty()) {
            OtlpMetric m;
            m.name = std::move(name);
            m.description = std::move(desc);
            m.unit = std::move(unit);
            m.kind = OtlpMetric::Kind::Gauge;
            m.points = std::move(pts);
            metrics.push_back(std::move(m));
        }
    };
    auto push_sum = [&](std::string name, std::string desc, std::string unit,
                        std::vector<OtlpDataPoint> pts) {
        if (!pts.empty()) {
            OtlpMetric m;
            m.name = std::move(name);
            m.description = std::move(desc);
            m.unit = std::move(unit);
            m.kind = OtlpMetric::Kind::Sum;
            m.is_monotonic = true;
            m.points = std::move(pts);
            metrics.push_back(std::move(m));
        }
    };
    auto push_hist = [&](std::string name, std::string desc,
                         std::vector<OtlpHistPoint> pts) {
        if (!pts.empty()) {
            OtlpMetric m;
            m.name = std::move(name);
            m.description = std::move(desc);
            m.unit = "us";
            m.kind = OtlpMetric::Kind::Histogram;
            m.hist_points = std::move(pts);
            metrics.push_back(std::move(m));
        }
    };

    auto sa = [](std::string k, std::string v) {
        return OtlpAttr{std::move(k), std::move(v), 0, false};
    };

    // --- Engine ---
    if (!snap.engines.empty()) {
        std::vector<OtlpDataPoint> workers, closing, active, tracked, queued, completed, dropped;
        std::vector<OtlpHistPoint> qw_hist, ex_hist;
        for (const auto& e : snap.engines) {
            workers.push_back({{sa("engine", e.name)}, static_cast<int64_t>(e.stats.worker_count)});
            closing.push_back({{sa("engine", e.name)}, static_cast<int64_t>(e.stats.closing)});
            active.push_back({{sa("engine", e.name)}, static_cast<int64_t>(e.stats.active_tasks)});
            tracked.push_back({{sa("engine", e.name)}, static_cast<int64_t>(e.stats.tracked_ops)});
            queued.push_back({{sa("engine", e.name), sa("queue", "p0")}, static_cast<int64_t>(e.stats.queued_p0)});
            queued.push_back({{sa("engine", e.name), sa("queue", "p1_fast")}, static_cast<int64_t>(e.stats.queued_p1_fast)});
            queued.push_back({{sa("engine", e.name), sa("queue", "p1_slow")}, static_cast<int64_t>(e.stats.queued_p1_slow)});
            queued.push_back({{sa("engine", e.name), sa("queue", "p2_fast")}, static_cast<int64_t>(e.stats.queued_p2_fast)});
            queued.push_back({{sa("engine", e.name), sa("queue", "p2_slow")}, static_cast<int64_t>(e.stats.queued_p2_slow)});
            completed.push_back({{sa("engine", e.name)}, static_cast<int64_t>(e.stats.completed_tasks)});
            if (e.has_trace_dropped) {
                dropped.push_back({{sa("engine", e.name)}, static_cast<int64_t>(e.trace_dropped_events)});
            }
            if (e.has_latency) {
                qw_hist.push_back({{sa("engine", e.name)}, normalize_latency_hist(e.latency.queue_wait)});
                ex_hist.push_back({{sa("engine", e.name)}, normalize_latency_hist(e.latency.exec)});
            }
        }
        push_gauge("sluice.engine.worker_count", "Configured Engine worker thread count.", "1", std::move(workers));
        push_gauge("sluice.engine.closing", "1 if Engine is closing, else 0.", "1", std::move(closing));
        push_gauge("sluice.engine.active_tasks", "Currently executing Engine tasks.", "1", std::move(active));
        push_gauge("sluice.engine.tracked_ops", "Tracked in-flight async operations.", "1", std::move(tracked));
        push_gauge("sluice.engine.queued_tasks", "Queued tasks by priority/lane queue.", "1", std::move(queued));
        push_sum("sluice.engine.completed_tasks", "Total completed Engine tasks.", "1", std::move(completed));
        push_sum("sluice.engine.trace_dropped_events", "Total TraceRing events dropped.", "1", std::move(dropped));
        push_hist("sluice.engine.queue_wait_duration", "Engine queue wait latency (microseconds).", std::move(qw_hist));
        push_hist("sluice.engine.exec_duration", "Engine execution latency (microseconds).", std::move(ex_hist));
    }

    // --- ByteGate ---
    if (!snap.gates.empty()) {
        std::vector<OtlpDataPoint> total_b, fast_b, used_b, used_s_b, q_b, leases, waiters;
        std::vector<OtlpDataPoint> grants, cancels, skips, overloaded, expired;
        std::vector<OtlpHistPoint> w_hist;
        for (const auto& g : snap.gates) {
            total_b.push_back({{sa("gate", g.name)}, g.stats.total_bytes});
            fast_b.push_back({{sa("gate", g.name)}, g.stats.fast_reserve_bytes});
            used_b.push_back({{sa("gate", g.name)}, g.stats.used_bytes});
            used_s_b.push_back({{sa("gate", g.name)}, g.stats.used_slow_bytes});
            q_b.push_back({{sa("gate", g.name)}, g.stats.queued_bytes});
            leases.push_back({{sa("gate", g.name)}, static_cast<int64_t>(g.stats.active_leases)});
            waiters.push_back({{sa("gate", g.name), sa("lane", "fast")}, static_cast<int64_t>(g.stats.queued_fast)});
            waiters.push_back({{sa("gate", g.name), sa("lane", "slow")}, static_cast<int64_t>(g.stats.queued_slow)});
            grants.push_back({{sa("gate", g.name)}, static_cast<int64_t>(g.stats.total_grants)});
            cancels.push_back({{sa("gate", g.name)}, static_cast<int64_t>(g.stats.total_cancellations)});
            skips.push_back({{sa("gate", g.name)}, static_cast<int64_t>(g.stats.fast_skips_observed)});
            overloaded.push_back({{sa("gate", g.name)}, static_cast<int64_t>(g.stats.total_overloaded)});
            expired.push_back({{sa("gate", g.name)}, static_cast<int64_t>(g.stats.total_deadline_expired)});
            if (g.has_latency) {
                w_hist.push_back({{sa("gate", g.name)}, normalize_latency_hist(g.wait_hist)});
            }
        }
        push_gauge("sluice.gate.total_bytes", "Total ByteGate capacity.", "By", std::move(total_b));
        push_gauge("sluice.gate.fast_reserve_bytes", "Reserved fast-lane bytes.", "By", std::move(fast_b));
        push_gauge("sluice.gate.used_bytes", "Currently leased bytes.", "By", std::move(used_b));
        push_gauge("sluice.gate.used_slow_bytes", "Currently leased slow-lane bytes.", "By", std::move(used_s_b));
        push_gauge("sluice.gate.queued_bytes", "Total queued waiter bytes.", "By", std::move(q_b));
        push_gauge("sluice.gate.active_leases", "Active ByteGate lease count.", "1", std::move(leases));
        push_gauge("sluice.gate.queued_waiters", "Queued ByteGate waiters by lane.", "1", std::move(waiters));
        push_sum("sluice.gate.grants", "Total ByteGate grants.", "1", std::move(grants));
        push_sum("sluice.gate.cancellations", "Total ByteGate cancellations.", "1", std::move(cancels));
        push_sum("sluice.gate.fast_skips", "Total anti-starvation fast skips.", "1", std::move(skips));
        push_sum("sluice.gate.overloaded", "Total ByteGate overload rejections.", "1", std::move(overloaded));
        push_sum("sluice.gate.deadline_expired", "Total ByteGate deadline expirations.", "1", std::move(expired));
        push_hist("sluice.gate.wait_duration", "ByteGate wait latency (microseconds).", std::move(w_hist));
    }

    // --- ResourceLane ---
    if (!snap.lanes.empty()) {
        std::vector<OtlpDataPoint> cap, lim, fast_r, act, waiters, runs, cancels, overloaded, expired;
        std::vector<OtlpHistPoint> w_hist, e_hist;
        for (const auto& l : snap.lanes) {
            cap.push_back({{sa("lane_name", l.name)}, static_cast<int64_t>(l.stats.capacity_k)});
            lim.push_back({{sa("lane_name", l.name)}, static_cast<int64_t>(l.stats.active_limit_k)});
            fast_r.push_back({{sa("lane_name", l.name)}, static_cast<int64_t>(l.stats.fast_reserve_k)});
            act.push_back({{sa("lane_name", l.name)}, static_cast<int64_t>(l.stats.active_permits)});
            waiters.push_back({{sa("lane_name", l.name), sa("lane", "fast")}, static_cast<int64_t>(l.stats.queued_fast)});
            waiters.push_back({{sa("lane_name", l.name), sa("lane", "slow")}, static_cast<int64_t>(l.stats.queued_slow)});
            runs.push_back({{sa("lane_name", l.name)}, static_cast<int64_t>(l.stats.total_runs)});
            cancels.push_back({{sa("lane_name", l.name)}, static_cast<int64_t>(l.stats.total_cancellations)});
            overloaded.push_back({{sa("lane_name", l.name)}, static_cast<int64_t>(l.stats.total_overloaded)});
            expired.push_back({{sa("lane_name", l.name)}, static_cast<int64_t>(l.stats.total_deadline_expired)});
            if (l.has_latency) {
                w_hist.push_back({{sa("lane_name", l.name)}, normalize_latency_hist(l.latency.wait)});
                e_hist.push_back({{sa("lane_name", l.name)}, normalize_latency_hist(l.latency.exec)});
            }
        }
        push_gauge("sluice.lane.capacity_permits", "Physical permit capacity.", "1", std::move(cap));
        push_gauge("sluice.lane.active_limit_permits", "Soft active permit limit.", "1", std::move(lim));
        push_gauge("sluice.lane.fast_reserve_permits", "Reserved fast-lane permits.", "1", std::move(fast_r));
        push_gauge("sluice.lane.active_permits", "Currently held permits.", "1", std::move(act));
        push_gauge("sluice.lane.queued_waiters", "Queued ResourceLane waiters.", "1", std::move(waiters));
        push_sum("sluice.lane.runs", "Total ResourceLane executions.", "1", std::move(runs));
        push_sum("sluice.lane.cancellations", "Total ResourceLane cancellations.", "1", std::move(cancels));
        push_sum("sluice.lane.overloaded", "Total ResourceLane overload rejections.", "1", std::move(overloaded));
        push_sum("sluice.lane.deadline_expired", "Total ResourceLane deadline expirations.", "1", std::move(expired));
        push_hist("sluice.lane.wait_duration", "ResourceLane wait latency (microseconds).", std::move(w_hist));
        push_hist("sluice.lane.exec_duration", "ResourceLane execution latency (microseconds).", std::move(e_hist));
    }

    // --- CompletionQueue ---
    if (!snap.cqs.empty()) {
        std::vector<OtlpDataPoint> closed, bindings, pending, posted, popped, dropped, wakes, empty;
        for (const auto& c : snap.cqs) {
            closed.push_back({{sa("cq", c.name)}, static_cast<int64_t>(c.stats.closed)});
            bindings.push_back({{sa("cq", c.name)}, static_cast<int64_t>(c.stats.active_bindings)});
            pending.push_back({{sa("cq", c.name)}, static_cast<int64_t>(c.stats.pending_events)});
            posted.push_back({{sa("cq", c.name)}, static_cast<int64_t>(c.stats.posted_events)});
            popped.push_back({{sa("cq", c.name)}, static_cast<int64_t>(c.stats.popped_events)});
            dropped.push_back({{sa("cq", c.name)}, static_cast<int64_t>(c.stats.dropped_events)});
            wakes.push_back({{sa("cq", c.name)}, static_cast<int64_t>(c.stats.wake_count)});
            empty.push_back({{sa("cq", c.name)}, static_cast<int64_t>(c.stats.transient_empty_count)});
        }
        push_gauge("sluice.cq.closed", "1 if CQ is closed.", "1", std::move(closed));
        push_gauge("sluice.cq.active_bindings", "Live CQ bindings plus undrained events.", "1", std::move(bindings));
        push_gauge("sluice.cq.pending_events", "Pending undrained CQ events.", "1", std::move(pending));
        push_sum("sluice.cq.posted_events", "Total CQ posted events.", "1", std::move(posted));
        push_sum("sluice.cq.popped_events", "Total CQ popped events.", "1", std::move(popped));
        push_sum("sluice.cq.dropped_events", "Total CQ dropped events.", "1", std::move(dropped));
        push_sum("sluice.cq.wakes", "Total CQ wake_fn edge triggers.", "1", std::move(wakes));
        push_sum("sluice.cq.transient_empty", "Total TRANSIENT_EMPTY drains.", "1", std::move(empty));
    }

    // --- OrderedCommitter ---
    if (!snap.committers.empty()) {
        std::vector<OtlpDataPoint> win, buf, failed, done, next_ord;
        for (const auto& c : snap.committers) {
            win.push_back({{sa("committer", c.name)}, static_cast<int64_t>(c.stats.window_size)});
            buf.push_back({{sa("committer", c.name)}, static_cast<int64_t>(c.stats.buffered_items)});
            failed.push_back({{sa("committer", c.name)}, static_cast<int64_t>(c.stats.failed)});
            done.push_back({{sa("committer", c.name)}, static_cast<int64_t>(c.stats.done)});
            next_ord.push_back({{sa("committer", c.name)}, static_cast<int64_t>(c.stats.next_commit_ord_64)});
        }
        push_gauge("sluice.committer.window_size", "Configured reorder window size.", "1", std::move(win));
        push_gauge("sluice.committer.buffered_items", "Buffered out-of-order items.", "1", std::move(buf));
        push_gauge("sluice.committer.failed", "1 if fatal sink error occurred.", "1", std::move(failed));
        push_gauge("sluice.committer.done", "1 if committer finished.", "1", std::move(done));
        push_gauge("sluice.committer.next_commit_ordinal", "Next commit ordinal (64-bit).", "1", std::move(next_ord));
    }

    // --- MicroPool (zero-coupling POD snapshot) ---
    if (!snap.micro_pools.empty()) {
        std::vector<OtlpDataPoint> wc, parked, searchers, closing;
        std::vector<OtlpDataPoint> pushed, executed, ext_help, steals, lifo, batches, overloads, parks, wakes;
        for (const auto& m : snap.micro_pools) {
            wc.push_back({{sa("pool", m.name)}, static_cast<int64_t>(m.stats.worker_count)});
            parked.push_back({{sa("pool", m.name)}, static_cast<int64_t>(m.stats.parked_workers)});
            searchers.push_back({{sa("pool", m.name)}, static_cast<int64_t>(m.stats.active_searchers)});
            closing.push_back({{sa("pool", m.name)}, m.stats.closing ? 1 : 0});
            pushed.push_back({{sa("pool", m.name)}, static_cast<int64_t>(m.stats.tasks_pushed)});
            executed.push_back({{sa("pool", m.name)}, static_cast<int64_t>(m.stats.tasks_executed)});
            ext_help.push_back({{sa("pool", m.name)}, static_cast<int64_t>(m.stats.external_help_executed)});
            steals.push_back({{sa("pool", m.name)}, static_cast<int64_t>(m.stats.steals_succeeded)});
            lifo.push_back({{sa("pool", m.name)}, static_cast<int64_t>(m.stats.lifo_hits)});
            batches.push_back({{sa("pool", m.name)}, static_cast<int64_t>(m.stats.batch_posts)});
            overloads.push_back({{sa("pool", m.name)}, static_cast<int64_t>(m.stats.post_overloaded)});
            parks.push_back({{sa("pool", m.name)}, static_cast<int64_t>(m.stats.parks)});
            wakes.push_back({{sa("pool", m.name)}, static_cast<int64_t>(m.stats.wakeups)});
        }
        push_gauge("sluice.micro_pool.worker_count", "Configured MicroPool worker count.", "1", std::move(wc));
        push_gauge("sluice.micro_pool.parked_workers", "Currently parked MicroPool workers.", "1", std::move(parked));
        push_gauge("sluice.micro_pool.active_searchers", "Active work-stealing searchers.", "1", std::move(searchers));
        push_gauge("sluice.micro_pool.closing", "1 if MicroPool is closing.", "1", std::move(closing));
        push_sum("sluice.micro_pool.tasks_pushed", "Total tasks pushed to MicroPool.", "1", std::move(pushed));
        push_sum("sluice.micro_pool.tasks_executed", "Total tasks executed by MicroPool workers.", "1", std::move(executed));
        push_sum("sluice.micro_pool.external_help_executed", "Total tasks executed by external wait_helping callers.", "1", std::move(ext_help));
        push_sum("sluice.micro_pool.steals_succeeded", "Total successful work steals.", "1", std::move(steals));
        push_sum("sluice.micro_pool.lifo_hits", "Total private LIFO slot hits.", "1", std::move(lifo));
        push_sum("sluice.micro_pool.batch_posts", "Total accepted batch post calls.", "1", std::move(batches));
        push_sum("sluice.micro_pool.post_overloaded", "Total post calls rejected as overloaded.", "1", std::move(overloads));
        push_sum("sluice.micro_pool.parks", "Total worker futex parks.", "1", std::move(parks));
        push_sum("sluice.micro_pool.wakeups", "Total worker futex wakeups.", "1", std::move(wakes));
    }

    // --- ShardedByteCache (zero-coupling POD snapshot) ---
    if (!snap.byte_caches.empty()) {
        std::vector<OtlpDataPoint> shards, backing, idle, direct;
        std::vector<OtlpDataPoint> fast, refills, shrinks, bypasses, reclaims, remote, fallbacks;
        for (const auto& c : snap.byte_caches) {
            shards.push_back({{sa("cache", c.name)}, static_cast<int64_t>(c.stats.shard_count)});
            backing.push_back({{sa("cache", c.name)}, c.stats.total_backing_bytes});
            idle.push_back({{sa("cache", c.name)}, c.stats.total_cached_idle});
            direct.push_back({{sa("cache", c.name)}, static_cast<int64_t>(c.stats.active_direct_leases)});
            fast.push_back({{sa("cache", c.name)}, static_cast<int64_t>(c.stats.fast_hits)});
            refills.push_back({{sa("cache", c.name)}, static_cast<int64_t>(c.stats.core_refills)});
            shrinks.push_back({{sa("cache", c.name)}, static_cast<int64_t>(c.stats.core_shrinks)});
            bypasses.push_back({{sa("cache", c.name)}, static_cast<int64_t>(c.stats.core_bypasses)});
            reclaims.push_back({{sa("cache", c.name)}, static_cast<int64_t>(c.stats.peer_reclaims)});
            remote.push_back({{sa("cache", c.name)}, static_cast<int64_t>(c.stats.remote_returns)});
            fallbacks.push_back({{sa("cache", c.name)}, static_cast<int64_t>(c.stats.refill_fallbacks)});
        }
        push_gauge("sluice.byte_cache.shard_count", "Number of ShardedByteCache shards.", "1", std::move(shards));
        push_gauge("sluice.byte_cache.backing_bytes", "Total backing bytes leased from Core ByteGate.", "By", std::move(backing));
        push_gauge("sluice.byte_cache.cached_idle_bytes", "Total idle bytes cached across shards.", "By", std::move(idle));
        push_gauge("sluice.byte_cache.active_direct_leases", "Active direct Core ByteGate bypass leases.", "1", std::move(direct));
        push_sum("sluice.byte_cache.fast_hits", "Total fast-path shard cache hits.", "1", std::move(fast));
        push_sum("sluice.byte_cache.core_refills", "Total refills from Core ByteGate.", "1", std::move(refills));
        push_sum("sluice.byte_cache.core_shrinks", "Total shrinks returned to Core ByteGate.", "1", std::move(shrinks));
        push_sum("sluice.byte_cache.core_bypasses", "Total direct Core ByteGate bypasses.", "1", std::move(bypasses));
        push_sum("sluice.byte_cache.peer_reclaims", "Total peer shard idle reclaims.", "1", std::move(reclaims));
        push_sum("sluice.byte_cache.remote_returns", "Total cross-thread remote lease returns.", "1", std::move(remote));
        push_sum("sluice.byte_cache.refill_fallbacks", "Total refill contention fallbacks to direct acquire.", "1", std::move(fallbacks));
    }

    // --- NetLoop (zero-coupling POD snapshot) ---
    if (!snap.net_loops.empty()) {
        std::vector<OtlpDataPoint> cap, fds, ops, ext_refs;
        std::vector<OtlpDataPoint> polls, evs, w_trig, w_recv, br, bw, thr, res, can, stale, cqd, rnd;
        for (const auto& n : snap.net_loops) {
            cap.push_back({{sa("loop", n.name)}, static_cast<int64_t>(n.stats.slot_capacity)});
            fds.push_back({{sa("loop", n.name)}, static_cast<int64_t>(n.stats.active_fds)});
            ops.push_back({{sa("loop", n.name)}, static_cast<int64_t>(n.stats.active_ops)});
            ext_refs.push_back({{sa("loop", n.name)}, static_cast<int64_t>(n.stats.inflight_external_refs)});
            polls.push_back({{sa("loop", n.name)}, static_cast<int64_t>(n.stats.kevent_polls)});
            evs.push_back({{sa("loop", n.name)}, static_cast<int64_t>(n.stats.kevent_events_dispatched)});
            w_trig.push_back({{sa("loop", n.name)}, static_cast<int64_t>(n.stats.wake_triggers)});
            w_recv.push_back({{sa("loop", n.name)}, static_cast<int64_t>(n.stats.wake_events_received)});
            br.push_back({{sa("loop", n.name)}, static_cast<int64_t>(n.stats.bytes_read)});
            bw.push_back({{sa("loop", n.name)}, static_cast<int64_t>(n.stats.bytes_written)});
            thr.push_back({{sa("loop", n.name)}, static_cast<int64_t>(n.stats.read_throttles)});
            res.push_back({{sa("loop", n.name)}, static_cast<int64_t>(n.stats.read_resumes)});
            can.push_back({{sa("loop", n.name)}, static_cast<int64_t>(n.stats.ops_cancelled)});
            stale.push_back({{sa("loop", n.name)}, static_cast<int64_t>(n.stats.stale_event_drops)});
            cqd.push_back({{sa("loop", n.name)}, static_cast<int64_t>(n.stats.cq_events_drained)});
            rnd.push_back({{sa("loop", n.name)}, static_cast<int64_t>(n.stats.resume_nodes_drained)});
        }
        push_gauge("sluice.net_loop.slot_capacity", "Configured NetLoop fd slot capacity.", "1", std::move(cap));
        push_gauge("sluice.net_loop.active_fds", "Active registered file descriptors.", "1", std::move(fds));
        push_gauge("sluice.net_loop.active_ops", "Active in-flight async I/O operations.", "1", std::move(ops));
        push_gauge("sluice.net_loop.inflight_external_refs", "Active external wakeup refs pinning NetLoop.", "1", std::move(ext_refs));
        push_sum("sluice.net_loop.kevent_polls", "Total reactor kevent poll calls.", "1", std::move(polls));
        push_sum("sluice.net_loop.kevent_events_dispatched", "Total reactor kevent events dispatched.", "1", std::move(evs));
        push_sum("sluice.net_loop.wake_triggers", "Total cross-thread EVFILT_USER wake triggers.", "1", std::move(w_trig));
        push_sum("sluice.net_loop.wake_events_received", "Total EVFILT_USER wake events received.", "1", std::move(w_recv));
        push_sum("sluice.net_loop.bytes_read", "Total socket bytes read.", "By", std::move(br));
        push_sum("sluice.net_loop.bytes_written", "Total socket bytes written.", "By", std::move(bw));
        push_sum("sluice.net_loop.read_throttles", "Total EVFILT_READ ByteGate throttle transitions.", "1", std::move(thr));
        push_sum("sluice.net_loop.read_resumes", "Total EVFILT_READ resume transitions.", "1", std::move(res));
        push_sum("sluice.net_loop.ops_cancelled", "Total cancelled I/O operations.", "1", std::move(can));
        push_sum("sluice.net_loop.stale_event_drops", "Total stale events dropped.", "1", std::move(stale));
        push_sum("sluice.net_loop.cq_events_drained", "Total CQ events drained.", "1", std::move(cqd));
        push_sum("sluice.net_loop.resume_nodes_drained", "Total cross-thread NetResumeNodes drained.", "1", std::move(rnd));
    }

    // --- CircuitBreaker (zero-coupling POD snapshot) ---
    if (!snap.circuit_breakers.empty()) {
        std::vector<OtlpDataPoint> st, inflight, gen;
        std::vector<OtlpDataPoint> to_open, to_closed, rej_open, rej_ho, p_ok, p_fail, p_abort;
        for (const auto& b : snap.circuit_breakers) {
            st.push_back({{sa("breaker", b.name)}, static_cast<int64_t>(b.stats.state)});
            inflight.push_back({{sa("breaker", b.name)}, static_cast<int64_t>(b.stats.half_open_inflight)});
            gen.push_back({{sa("breaker", b.name)}, detail::clamp_u64_to_i64(b.stats.open_gen)});
            to_open.push_back({{sa("breaker", b.name)}, detail::clamp_u64_to_i64(b.stats.transitions_to_open)});
            to_closed.push_back({{sa("breaker", b.name)}, detail::clamp_u64_to_i64(b.stats.transitions_to_closed)});
            rej_open.push_back({{sa("breaker", b.name)}, detail::clamp_u64_to_i64(b.stats.rejected_open)});
            rej_ho.push_back({{sa("breaker", b.name)}, detail::clamp_u64_to_i64(b.stats.rejected_half_open_full)});
            p_ok.push_back({{sa("breaker", b.name)}, detail::clamp_u64_to_i64(b.stats.probes_succeeded)});
            p_fail.push_back({{sa("breaker", b.name)}, detail::clamp_u64_to_i64(b.stats.probes_failed)});
            p_abort.push_back({{sa("breaker", b.name)}, detail::clamp_u64_to_i64(b.stats.probes_aborted)});
        }
        push_gauge("sluice.control.circuit_breaker.state", "CircuitBreaker state (0=closed, 1=open, 2=half_open).", "1", std::move(st));
        push_gauge("sluice.control.circuit_breaker.half_open_inflight", "Active HalfOpen probes.", "1", std::move(inflight));
        push_gauge("sluice.control.circuit_breaker.open_generation", "Monotonic Open generation.", "1", std::move(gen));
        push_sum("sluice.control.circuit_breaker.transitions_to_open", "Total transitions into Open state.", "1", std::move(to_open));
        push_sum("sluice.control.circuit_breaker.transitions_to_closed", "Total recoveries to Closed state.", "1", std::move(to_closed));
        push_sum("sluice.control.circuit_breaker.rejected_open", "Total requests rejected while Open.", "1", std::move(rej_open));
        push_sum("sluice.control.circuit_breaker.rejected_half_open_full", "Total requests rejected when HalfOpen probes full.", "1", std::move(rej_ho));
        push_sum("sluice.control.circuit_breaker.probes_succeeded", "Total HalfOpen probes succeeded.", "1", std::move(p_ok));
        push_sum("sluice.control.circuit_breaker.probes_failed", "Total HalfOpen probes failed.", "1", std::move(p_fail));
        push_sum("sluice.control.circuit_breaker.probes_aborted", "Total HalfOpen probes released neutrally.", "1", std::move(p_abort));
    }

    // --- RetryBudget (zero-coupling POD snapshot) ---
    if (!snap.retry_budgets.empty()) {
        std::vector<OtlpDataPoint> tok, dep, ab, af, rej;
        for (const auto& r : snap.retry_budgets) {
            tok.push_back({{sa("budget", r.name)}, detail::clamp_u64_to_i64(r.stats.tokens)});
            dep.push_back({{sa("budget", r.name)}, detail::clamp_u64_to_i64(r.stats.deposits)});
            ab.push_back({{sa("budget", r.name)}, detail::clamp_u64_to_i64(r.stats.retries_allowed_budget)});
            af.push_back({{sa("budget", r.name)}, detail::clamp_u64_to_i64(r.stats.retries_allowed_floor)});
            rej.push_back({{sa("budget", r.name)}, detail::clamp_u64_to_i64(r.stats.retries_rejected)});
        }
        push_gauge("sluice.control.retry_budget.tokens", "Current available retry budget tokens.", "1", std::move(tok));
        push_sum("sluice.control.retry_budget.deposits", "Total normal-request token deposits.", "1", std::move(dep));
        push_sum("sluice.control.retry_budget.retries_allowed_budget", "Total retries admitted from token bank.", "1", std::move(ab));
        push_sum("sluice.control.retry_budget.retries_allowed_floor", "Total retries admitted by low-QPS floor.", "1", std::move(af));
        push_sum("sluice.control.retry_budget.retries_rejected", "Total retries rejected.", "1", std::move(rej));
    }

    // --- GcraRateLimiter (zero-coupling POD snapshot) ---
    if (!snap.gcra_limiters.empty()) {
        std::vector<OtlpDataPoint> rate, burst, rem, debt;
        for (const auto& g : snap.gcra_limiters) {
            rate.push_back({{sa("limiter", g.name)}, detail::clamp_u64_to_i64(g.stats.rate_units)});
            burst.push_back({{sa("limiter", g.name)}, detail::clamp_u64_to_i64(g.stats.burst_units)});
            rem.push_back({{sa("limiter", g.name)}, detail::clamp_u64_to_i64(g.stats.remaining_burst_units)});
            debt.push_back({{sa("limiter", g.name)}, detail::clamp_u64_to_i64(g.stats.debt_ns)});
        }
        push_gauge("sluice.control.gcra.rate_units", "Configured GCRA rate units per period.", "1", std::move(rate));
        push_gauge("sluice.control.gcra.burst_units", "Configured GCRA maximum burst units.", "1", std::move(burst));
        push_gauge("sluice.control.gcra.remaining_burst_units", "Remaining instantaneous burst units.", "1", std::move(rem));
        push_gauge("sluice.control.gcra.debt_ns", "Current GCRA TAT debt in nanoseconds.", "ns", std::move(debt));
    }

    // --- AdaptiveController (zero-coupling POD snapshot) ---
    if (!snap.adaptive_controllers.empty()) {
        std::vector<OtlpDataPoint> cur, mn, mx, resv, lat;
        std::vector<OtlpDataPoint> steps, applied, inc, dec, thr;
        for (const auto& a : snap.adaptive_controllers) {
            cur.push_back({{sa("controller", a.name)}, detail::clamp_u64_to_i64(a.stats.current_limit)});
            mn.push_back({{sa("controller", a.name)}, detail::clamp_u64_to_i64(a.stats.min_limit)});
            mx.push_back({{sa("controller", a.name)}, detail::clamp_u64_to_i64(a.stats.max_limit)});
            resv.push_back({{sa("controller", a.name)}, detail::clamp_u64_to_i64(a.stats.fast_reserve)});
            lat.push_back({{sa("controller", a.name)}, detail::rounded_nonnegative_i64(a.stats.observed_latency_us)});
            steps.push_back({{sa("controller", a.name)}, detail::clamp_u64_to_i64(a.stats.total_steps)});
            applied.push_back({{sa("controller", a.name)}, detail::clamp_u64_to_i64(a.stats.total_applied)});
            inc.push_back({{sa("controller", a.name)}, detail::clamp_u64_to_i64(a.stats.total_increases)});
            dec.push_back({{sa("controller", a.name)}, detail::clamp_u64_to_i64(a.stats.total_decreases)});
            thr.push_back({{sa("controller", a.name)}, detail::clamp_u64_to_i64(a.stats.total_throttled)});
        }
        push_gauge("sluice.control.adaptive.current_limit", "Current active limit or budget.", "1", std::move(cur));
        push_gauge("sluice.control.adaptive.min_limit", "Configured lower limit bound.", "1", std::move(mn));
        push_gauge("sluice.control.adaptive.max_limit", "Configured upper limit bound.", "1", std::move(mx));
        push_gauge("sluice.control.adaptive.fast_reserve", "Current fast-lane reserve.", "1", std::move(resv));
        push_gauge("sluice.control.adaptive.observed_latency", "Latest observed control signal latency.", "us", std::move(lat));
        push_sum("sluice.control.adaptive.steps", "Total non-throttled control steps.", "1", std::move(steps));
        push_sum("sluice.control.adaptive.applied", "Total limit/reserve mutations applied.", "1", std::move(applied));
        push_sum("sluice.control.adaptive.increases", "Total limit increases applied.", "1", std::move(inc));
        push_sum("sluice.control.adaptive.decreases", "Total limit decreases applied.", "1", std::move(dec));
        push_sum("sluice.control.adaptive.throttled", "Total steps skipped by min_interval_ns.", "1", std::move(thr));
    }

    // --- CodelShedder (zero-coupling POD snapshot) ---
    if (!snap.codel_shedders.empty()) {
        std::vector<OtlpDataPoint> drop_st, drop_cnt, min_soj;
        std::vector<OtlpDataPoint> deq, acc, shed, lifo, trans;
        for (const auto& c : snap.codel_shedders) {
            drop_st.push_back({{sa("shedder", c.name)}, c.stats.dropping ? 1 : 0});
            drop_cnt.push_back({{sa("shedder", c.name)}, static_cast<int64_t>(c.stats.drop_count)});
            min_soj.push_back({{sa("shedder", c.name)}, detail::clamp_u64_to_i64(c.stats.min_sojourn_ns)});
            deq.push_back({{sa("shedder", c.name)}, detail::clamp_u64_to_i64(c.stats.total_dequeued)});
            acc.push_back({{sa("shedder", c.name)}, detail::clamp_u64_to_i64(c.stats.total_accepted)});
            shed.push_back({{sa("shedder", c.name)}, detail::clamp_u64_to_i64(c.stats.total_shed)});
            lifo.push_back({{sa("shedder", c.name)}, detail::clamp_u64_to_i64(c.stats.total_lifo_preferred)});
            trans.push_back({{sa("shedder", c.name)}, detail::clamp_u64_to_i64(c.stats.drop_transitions)});
        }
        push_gauge("sluice.control.codel.dropping", "1 if CodelShedder is dropping.", "1", std::move(drop_st));
        push_gauge("sluice.control.codel.drop_count", "Current CoDel drop_count.", "1", std::move(drop_cnt));
        push_gauge("sluice.control.codel.min_sojourn_ns", "Minimum sojourn time in current CoDel window.", "ns", std::move(min_soj));
        push_sum("sluice.control.codel.dequeued", "Total items evaluated by CodelShedder.", "1", std::move(deq));
        push_sum("sluice.control.codel.accepted", "Total items accepted by CodelShedder.", "1", std::move(acc));
        push_sum("sluice.control.codel.shed", "Total items shed by CodelShedder.", "1", std::move(shed));
        push_sum("sluice.control.codel.lifo_preferred", "Total LIFO recommendations emitted.", "1", std::move(lifo));
        push_sum("sluice.control.codel.drop_transitions", "Total transitions into CoDel dropping state.", "1", std::move(trans));
    }

    // --- HedgeController (zero-coupling POD snapshot) ---
    if (!snap.hedge_controllers.empty()) {
        std::vector<OtlpDataPoint> tok, win, prim, allow, rej;
        for (const auto& h : snap.hedge_controllers) {
            tok.push_back({{sa("hedge", h.name)}, detail::clamp_u64_to_i64(h.stats.tokens_available)});
            win.push_back({{sa("hedge", h.name)}, detail::clamp_u64_to_i64(h.stats.active_window_hedges)});
            prim.push_back({{sa("hedge", h.name)}, detail::clamp_u64_to_i64(h.stats.primary_recorded)});
            allow.push_back({{sa("hedge", h.name)}, detail::clamp_u64_to_i64(h.stats.hedges_allowed)});
            rej.push_back({{sa("hedge", h.name)}, detail::clamp_u64_to_i64(h.stats.hedges_rejected)});
        }
        push_gauge("sluice.control.hedge.tokens_available", "Available hedge budget tokens.", "1", std::move(tok));
        push_gauge("sluice.control.hedge.active_window_hedges", "Hedges admitted in current window.", "1", std::move(win));
        push_sum("sluice.control.hedge.primary_recorded", "Total primary requests recorded.", "1", std::move(prim));
        push_sum("sluice.control.hedge.allowed", "Total hedged requests allowed.", "1", std::move(allow));
        push_sum("sluice.control.hedge.rejected", "Total hedged requests rejected.", "1", std::move(rej));
    }

    // --- IpcRing (zero-coupling POD snapshot) ---
    if (!snap.ipc_rings.empty()) {
        std::vector<OtlpDataPoint> cap, used, pclosed, cclosed, ep;
        std::vector<OtlpDataPoint> fcom, bcom, fcon, bcon;
        for (const auto& r : snap.ipc_rings) {
            cap.push_back({{sa("ring", r.name)}, detail::clamp_u64_to_i64(r.stats.data_capacity)});
            used.push_back({{sa("ring", r.name)}, detail::clamp_u64_to_i64(r.stats.used_bytes)});
            pclosed.push_back({{sa("ring", r.name)}, r.stats.producer_closed ? 1 : 0});
            cclosed.push_back({{sa("ring", r.name)}, r.stats.consumer_closed ? 1 : 0});
            ep.push_back({{sa("ring", r.name)}, detail::clamp_u64_to_i64(r.stats.epoch)});
            fcom.push_back({{sa("ring", r.name)}, detail::clamp_u64_to_i64(r.stats.frames_committed)});
            bcom.push_back({{sa("ring", r.name)}, detail::clamp_u64_to_i64(r.stats.bytes_committed)});
            fcon.push_back({{sa("ring", r.name)}, detail::clamp_u64_to_i64(r.stats.frames_consumed)});
            bcon.push_back({{sa("ring", r.name)}, detail::clamp_u64_to_i64(r.stats.bytes_consumed)});
        }
        push_gauge("sluice.ipc.ring.data_capacity", "Configured ShmRing data capacity.", "By", std::move(cap));
        push_gauge("sluice.ipc.ring.used_bytes", "Currently unread bytes in ShmRing.", "By", std::move(used));
        push_gauge("sluice.ipc.ring.producer_closed", "1 if ShmRing producer is closed.", "1", std::move(pclosed));
        push_gauge("sluice.ipc.ring.consumer_closed", "1 if ShmRing consumer is closed.", "1", std::move(cclosed));
        push_gauge("sluice.ipc.ring.epoch", "ShmRing header epoch.", "1", std::move(ep));
        push_sum("sluice.ipc.ring.frames_committed", "Total frames committed to ShmRing.", "1", std::move(fcom));
        push_sum("sluice.ipc.ring.bytes_committed", "Total payload bytes committed to ShmRing.", "By", std::move(bcom));
        push_sum("sluice.ipc.ring.frames_consumed", "Total frames consumed from ShmRing.", "1", std::move(fcon));
        push_sum("sluice.ipc.ring.bytes_consumed", "Total payload bytes consumed from ShmRing.", "By", std::move(bcon));
    }

    // --- WeightedFairQuota (zero-coupling POD snapshot) ---
    if (!snap.fair_quotas.empty()) {
        std::vector<OtlpDataPoint> rate, burst, tenants, wc, acq, borrow, rej;
        for (const auto& q : snap.fair_quotas) {
            rate.push_back({{sa("quota", q.name)}, detail::clamp_u64_to_i64(q.stats.total_units_per_sec)});
            burst.push_back({{sa("quota", q.name)}, detail::clamp_u64_to_i64(q.stats.shared_burst_units)});
            tenants.push_back({{sa("quota", q.name)}, static_cast<int64_t>(q.stats.registered_tenants)});
            wc.push_back({{sa("quota", q.name)}, q.stats.work_conserving ? 1 : 0});
            acq.push_back({{sa("quota", q.name)}, detail::clamp_u64_to_i64(q.stats.total_acquired_units)});
            borrow.push_back({{sa("quota", q.name)}, detail::clamp_u64_to_i64(q.stats.total_borrowed_units)});
            rej.push_back({{sa("quota", q.name)}, detail::clamp_u64_to_i64(q.stats.total_rejected_requests)});
        }
        push_gauge("sluice.fair_quota.total_units_per_sec", "Configured WeightedFairQuota total units per second.", "1", std::move(rate));
        push_gauge("sluice.fair_quota.shared_burst_units", "Configured WeightedFairQuota shared burst units.", "1", std::move(burst));
        push_gauge("sluice.fair_quota.registered_tenants", "Registered tenants in WeightedFairQuota.", "1", std::move(tenants));
        push_gauge("sluice.fair_quota.work_conserving", "1 if WeightedFairQuota is work-conserving.", "1", std::move(wc));
        push_sum("sluice.fair_quota.acquired_units", "Total units acquired from WeightedFairQuota.", "1", std::move(acq));
        push_sum("sluice.fair_quota.borrowed_units", "Total idle units borrowed in WeightedFairQuota.", "1", std::move(borrow));
        push_sum("sluice.fair_quota.rejected_requests", "Total requests rejected by WeightedFairQuota.", "1", std::move(rej));
    }

    // --- TenantConcurrencyQuota (zero-coupling POD snapshot) ---
    if (!snap.tenant_quotas.empty()) {
        std::vector<OtlpDataPoint> reg, max_inf, max_by, cur_inf, cur_by, rej;
        for (const auto& t : snap.tenant_quotas) {
            reg.push_back({{sa("tenant", t.name)}, t.stats.registered ? 1 : 0});
            max_inf.push_back({{sa("tenant", t.name)}, detail::clamp_u64_to_i64(t.stats.max_inflight)});
            max_by.push_back({{sa("tenant", t.name)}, detail::clamp_u64_to_i64(t.stats.max_bytes)});
            cur_inf.push_back({{sa("tenant", t.name)}, detail::clamp_u64_to_i64(t.stats.current_inflight)});
            cur_by.push_back({{sa("tenant", t.name)}, detail::clamp_u64_to_i64(t.stats.current_bytes)});
            rej.push_back({{sa("tenant", t.name)}, detail::clamp_u64_to_i64(t.stats.rejected_requests)});
        }
        push_gauge("sluice.tenant_quota.registered", "1 if tenant is registered in TenantConcurrencyQuota.", "1", std::move(reg));
        push_gauge("sluice.tenant_quota.max_inflight", "Configured max in-flight concurrency for tenant.", "1", std::move(max_inf));
        push_gauge("sluice.tenant_quota.max_bytes", "Configured max in-flight bytes for tenant.", "By", std::move(max_by));
        push_gauge("sluice.tenant_quota.current_inflight", "Current in-flight requests for tenant.", "1", std::move(cur_inf));
        push_gauge("sluice.tenant_quota.current_bytes", "Current in-flight bytes for tenant.", "By", std::move(cur_by));
        push_sum("sluice.tenant_quota.rejected_requests", "Total requests rejected for tenant.", "1", std::move(rej));
    }

    // --- PriorityLoadShedder (zero-coupling POD snapshot) ---
    if (!snap.priority_shedders.empty()) {
        std::vector<OtlpDataPoint> deq, acc, shed, lifo, by_lvl;
        static constexpr const char* kLevelNames[8] = {"0", "1", "2", "3", "4", "5", "6", "7"};
        for (const auto& p : snap.priority_shedders) {
            deq.push_back({{sa("shedder", p.name)}, detail::clamp_u64_to_i64(p.stats.total_dequeued)});
            acc.push_back({{sa("shedder", p.name)}, detail::clamp_u64_to_i64(p.stats.total_accepted)});
            shed.push_back({{sa("shedder", p.name)}, detail::clamp_u64_to_i64(p.stats.total_shed)});
            lifo.push_back({{sa("shedder", p.name)}, detail::clamp_u64_to_i64(p.stats.total_prefer_lifo)});
            for (std::size_t lvl = 0u; lvl < 8u; ++lvl) {
                by_lvl.push_back({{sa("shedder", p.name), sa("level", kLevelNames[lvl])},
                                  detail::clamp_u64_to_i64(p.stats.shed_by_level[lvl])});
            }
        }
        push_sum("sluice.priority_shedder.dequeued", "Total requests dequeued by PriorityLoadShedder.", "1", std::move(deq));
        push_sum("sluice.priority_shedder.accepted", "Total requests accepted by PriorityLoadShedder.", "1", std::move(acc));
        push_sum("sluice.priority_shedder.shed", "Total requests shed by PriorityLoadShedder.", "1", std::move(shed));
        push_sum("sluice.priority_shedder.prefer_lifo", "Total adaptive LIFO recommendations by PriorityLoadShedder.", "1", std::move(lifo));
        push_sum("sluice.priority_shedder.shed_by_level", "Total requests shed per priority level.", "1", std::move(by_lvl));
    }

    // --- CommitterIngressController (zero-coupling POD snapshot) ---
    if (!snap.committer_ingresses.empty()) {
        std::vector<OtlpDataPoint> scale, reserve, stalled, stall_ns, occ;
        for (const auto& c : snap.committer_ingresses) {
            scale.push_back({{sa("committer", c.name)}, static_cast<int64_t>(c.stats.slow_budget_scale_permille)});
            reserve.push_back({{sa("committer", c.name)}, detail::clamp_u64_to_i64(c.stats.recommended_fast_reserve_bytes)});
            stalled.push_back({{sa("committer", c.name)}, c.stats.hol_stalled ? 1 : 0});
            stall_ns.push_back({{sa("committer", c.name)}, detail::clamp_u64_to_i64(c.stats.stall_ns)});
            occ.push_back({{sa("committer", c.name)}, static_cast<int64_t>(c.stats.window_occupancy_permille)});
        }
        push_gauge("sluice.committer_ingress.slow_budget_scale_permille", "Recommended slow-path budget scale in permille.", "1", std::move(scale));
        push_gauge("sluice.committer_ingress.recommended_fast_reserve_bytes", "Recommended dynamic fast_reserve_bytes.", "By", std::move(reserve));
        push_gauge("sluice.committer_ingress.hol_stalled", "1 if OrderedCommitter next_commit_ord is HOL-stalled.", "1", std::move(stalled));
        push_gauge("sluice.committer_ingress.stall_ns", "Elapsed HOL stall duration in nanoseconds.", "ns", std::move(stall_ns));
        push_gauge("sluice.committer_ingress.window_occupancy_permille", "Current reorder window occupancy in permille.", "1", std::move(occ));
    }

    // --- ShmSlabPool (zero-coupling POD snapshot) ---
    if (!snap.shm_slab_pools.empty()) {
        std::vector<OtlpDataPoint> pid, sbytes, scount, active, ep, allocs, rels, reclaims;
        for (const auto& s : snap.shm_slab_pools) {
            pid.push_back({{sa("slab", s.name)}, static_cast<int64_t>(s.stats.pool_id)});
            sbytes.push_back({{sa("slab", s.name)}, static_cast<int64_t>(s.stats.slot_bytes)});
            scount.push_back({{sa("slab", s.name)}, static_cast<int64_t>(s.stats.slot_count)});
            active.push_back({{sa("slab", s.name)}, static_cast<int64_t>(s.stats.active_slots)});
            ep.push_back({{sa("slab", s.name)}, detail::clamp_u64_to_i64(s.stats.epoch)});
            allocs.push_back({{sa("slab", s.name)}, detail::clamp_u64_to_i64(s.stats.alloc_count)});
            rels.push_back({{sa("slab", s.name)}, detail::clamp_u64_to_i64(s.stats.release_count)});
            reclaims.push_back({{sa("slab", s.name)}, detail::clamp_u64_to_i64(s.stats.reclaim_count)});
        }
        push_gauge("sluice.shm_slab.pool_id", "Configured ShmSlabPool identifier.", "1", std::move(pid));
        push_gauge("sluice.shm_slab.slot_bytes", "Configured bytes per slab slot.", "By", std::move(sbytes));
        push_gauge("sluice.shm_slab.slot_count", "Configured total slab slots.", "1", std::move(scount));
        push_gauge("sluice.shm_slab.active_slots", "Currently allocated/in-flight slab slots.", "1", std::move(active));
        push_gauge("sluice.shm_slab.epoch", "ShmSlabPool header epoch.", "1", std::move(ep));
        push_sum("sluice.shm_slab.allocs", "Total slab slot allocations.", "1", std::move(allocs));
        push_sum("sluice.shm_slab.releases", "Total slab slot releases.", "1", std::move(rels));
        push_sum("sluice.shm_slab.reclaims", "Total orphaned slab slots reclaimed.", "1", std::move(reclaims));
    }

    // --- TaskGroup (zero-coupling POD snapshot) ---
    if (!snap.task_groups.empty()) {
        std::vector<OtlpDataPoint> active, completed, cancelled_tasks, cancelled, has_err;
        for (const auto& g : snap.task_groups) {
            active.push_back({{sa("group", g.name)}, static_cast<int64_t>(g.stats.active_tasks)});
            completed.push_back({{sa("group", g.name)}, detail::clamp_u64_to_i64(g.stats.completed_tasks)});
            cancelled_tasks.push_back({{sa("group", g.name)}, detail::clamp_u64_to_i64(g.stats.cancelled_tasks)});
            cancelled.push_back({{sa("group", g.name)}, g.stats.cancelled ? 1 : 0});
            has_err.push_back({{sa("group", g.name)}, g.stats.has_error ? 1 : 0});
        }
        push_gauge("sluice.task_group.active_tasks", "Currently active tasks in TaskGroup.", "1", std::move(active));
        push_sum("sluice.task_group.completed_tasks", "Total completed tasks in TaskGroup.", "1", std::move(completed));
        push_sum("sluice.task_group.cancelled_tasks", "Total cancelled or skipped tasks in TaskGroup.", "1", std::move(cancelled_tasks));
        push_gauge("sluice.task_group.cancelled", "1 if TaskGroup has active cancellation.", "1", std::move(cancelled));
        push_gauge("sluice.task_group.has_error", "1 if TaskGroup recorded a task error.", "1", std::move(has_err));
    }

    return metrics;
}

struct OtlpSpanLink {
    std::array<uint8_t, 16> trace_id{};
    std::array<uint8_t, 8> span_id{};
    std::vector<OtlpAttr> attrs;
};

struct OtlpSpan {
    std::array<uint8_t, 16> trace_id{};
    std::array<uint8_t, 8> span_id{};
    std::string name;
    uint64_t start_time_unix_nano = 0u;
    uint64_t end_time_unix_nano = 0u;
    uint32_t status_code = 0u; // 0=UNSET, 1=OK, 2=ERROR
    std::vector<OtlpAttr> attrs;
    std::vector<OtlpSpanLink> links;
};

inline uint64_t apply_wall_clock_offset_ns(uint64_t ts_ns,
                                           int64_t wall_clock_offset_ns) noexcept {
    if (wall_clock_offset_ns >= 0) {
        const uint64_t delta = static_cast<uint64_t>(wall_clock_offset_ns);
        return (ts_ns > (UINT64_MAX - delta)) ? UINT64_MAX : (ts_ns + delta);
    }
    const uint64_t mag = static_cast<uint64_t>(-(wall_clock_offset_ns + 1)) + 1u;
    return (ts_ns <= mag) ? 0u : (ts_ns - mag);
}

inline std::vector<OtlpSpan> build_trace_spans(const slc_trace_event_t* events,
                                               std::size_t count,
                                               std::string_view service_name = "sluice",
                                               uint64_t instance_salt = 0u,
                                               int64_t wall_clock_offset_ns = 0) {
    std::vector<OtlpSpan> spans;
    if (events == nullptr || count == 0u) {
        return spans;
    }

    auto ia = [](std::string k, int64_t v) {
        return OtlpAttr{std::move(k), {}, v, true};
    };
    auto sa = [](std::string k, std::string v) {
        return OtlpAttr{std::move(k), std::move(v), 0, false};
    };

    // Sort events deterministically by event_seq then ts_ns
    std::vector<std::size_t> order(count);
    bool has_seq = false;
    for (std::size_t i = 0u; i < count; ++i) {
        order[i] = i;
        if (events[i].event_seq > 0u) has_seq = true;
    }
    std::sort(order.begin(), order.end(), [&](std::size_t a, std::size_t b) {
        if (has_seq) {
            const int ga = (events[a].event_seq > 0u) ? 0 : 1;
            const int gb = (events[b].event_seq > 0u) ? 0 : 1;
            if (ga != gb) return ga < gb;
            if (events[a].event_seq != events[b].event_seq) return events[a].event_seq < events[b].event_seq;
        }
        if (events[a].ts_ns != events[b].ts_ns) return events[a].ts_ns < events[b].ts_ns;
        return a < b;
    });

    // Deterministic content-derived batch fingerprint + optional instance_salt
    // prevents cross-batch span_id/trace_id collisions without global mutable state.
    uint64_t batch_fp = mix64(hash_string_view(service_name) ^
                              mix64(instance_salt) ^
                              (static_cast<uint64_t>(count) * 0x9E3779B97F4A7C15ULL));
    for (std::size_t idx : order) {
        const auto& ev = events[idx];
        const uint64_t ev_sig =
            mix64(ev.event_seq ^ ev.ts_ns) ^
            mix64((static_cast<uint64_t>(ev.obj_id) << 32u) |
                  (static_cast<uint64_t>(ev.primitive) << 16u) |
                  static_cast<uint64_t>(ev.kind)) ^
            mix64(ev.ticket_id ^ ev.cause_id ^ pftrace_detail::exact_ordinal64(ev));
        batch_fp = mix64(batch_fp ^ ev_sig);
    }

    // First pass: map every cause_id -> trigger SpanLink target
    std::map<uint64_t, std::pair<std::array<uint8_t, 16>, std::array<uint8_t, 8>>> cause_targets;
    for (std::size_t idx : order) {
        const auto& ev = events[idx];
        if (ev.kind == SLC_TRACE_EV_CANCEL_TRIGGER && ev.cause_id != 0u) {
            const uint64_t trig_mix =
                mix64(batch_fp ^ ev.ts_ns ^ ev.event_seq ^
                      (static_cast<uint64_t>(ev.obj_id) << 32u));
            const auto tid = make_trace_id(
                0x534C554943450001ULL ^ mix64(instance_salt ^ batch_fp),
                mix64(ev.cause_id ^ trig_mix));
            const auto sid = make_span_id(
                mix64(ev.cause_id) ^ trig_mix ^ (uint64_t{0xC0CA1100} << 32u));
            cause_targets[ev.cause_id] = {tid, sid};

            OtlpSpan sp;
            sp.trace_id = tid;
            sp.span_id = sid;
            sp.name = std::string(pftrace_detail::prim_name(ev.primitive)) + ":CANCEL_TRIGGER";
            const uint64_t trig_ts = apply_wall_clock_offset_ns(ev.ts_ns, wall_clock_offset_ns);
            sp.start_time_unix_nano = trig_ts;
            sp.end_time_unix_nano = trig_ts;
            sp.status_code = 2u; // ERROR
            sp.attrs.push_back(ia("sluice.cause_id", static_cast<int64_t>(ev.cause_id)));
            sp.attrs.push_back(ia("sluice.obj_id", static_cast<int64_t>(ev.obj_id)));
            if (ev.cancel_source != SLC_CANCEL_SRC_NONE) {
                sp.attrs.push_back(sa("sluice.cancel_source",
                                      std::string(pftrace_detail::cancel_source_name(ev.cancel_source))));
            }
            spans.push_back(std::move(sp));
        }
    }

    auto maybe_attach_link = [&](OtlpSpan& sp, uint64_t cause_id) {
        if (cause_id == 0u) return;
        auto it = cause_targets.find(cause_id);
        if (it == cause_targets.end()) return;
        OtlpSpanLink lnk;
        lnk.trace_id = it->second.first;
        lnk.span_id = it->second.second;
        lnk.attrs.push_back(sa("sluice.link_type", "cancel_cause"));
        lnk.attrs.push_back(ia("sluice.cause_id", static_cast<int64_t>(cause_id)));
        sp.links.push_back(std::move(lnk));
    };

    // Second pass: pair stage spans + emit cancelled victim spans with Span.links -> cause trigger.
    // OrderedCommitter uses separate maps for CommitWindow (keyed by ticket_id) and
    // CommitReorder (keyed by obj_id + exact_ordinal64), matching pftrace.hpp.
    std::map<std::tuple<uint8_t, uint32_t, uint64_t>, slc_trace_event_t> open_wait;
    std::map<std::tuple<uint8_t, uint32_t, uint64_t>, slc_trace_event_t> commit_window_open;
    std::map<std::pair<uint32_t, uint64_t>, slc_trace_event_t> commit_reorder_open;
    std::map<std::tuple<uint8_t, uint32_t, uint64_t>, slc_trace_event_t> open_exec;
    uint64_t span_seq = 1u;

    auto emit_pair_span = [&](std::string_view name, const slc_trace_event_t& st,
                              const slc_trace_event_t& en) {
        OtlpSpan sp;
        const uint64_t seq_val = span_seq++;
        const uint64_t ord64 = pftrace_detail::exact_ordinal64(st);
        const bool st_has_biz_tid =
            (st.trace_id != 0u) && ((st.flags & SLC_TRACE_FLAG_ORD64_IN_TRACE_ID) == 0u);
        const bool en_has_biz_tid =
            (en.trace_id != 0u) && ((en.flags & SLC_TRACE_FLAG_ORD64_IN_TRACE_ID) == 0u);
        if (st_has_biz_tid || en_has_biz_tid) {
            const uint64_t biz_tid = st_has_biz_tid ? st.trace_id : en.trace_id;
            const uint64_t thi =
                static_cast<uint64_t>(st.group_id) ^
                (instance_salt != 0u ? mix64(instance_salt) : 0u);
            sp.trace_id = make_trace_id(thi, biz_tid);
        } else {
            const uint64_t thi =
                batch_fp ^
                mix64((static_cast<uint64_t>(st.group_id) << 32u) |
                      static_cast<uint64_t>(st.obj_id));
            const uint64_t tlo =
                mix64((st.ticket_id != 0u ? st.ticket_id : seq_val) ^
                      st.event_seq ^ st.ts_ns ^
                      (static_cast<uint64_t>(st.primitive) << 48u));
            sp.trace_id = make_trace_id(thi, tlo);
        }
        const uint64_t span_seed =
            mix64(batch_fp ^ seq_val) ^
            mix64(st.ts_ns ^ (en.ts_ns << 1u)) ^
            mix64(st.event_seq ^
                  (static_cast<uint64_t>(st.obj_id) << 32u) ^
                  (static_cast<uint64_t>(st.primitive) << 48u)) ^
            mix64(st.ticket_id ^ ord64 ^ hash_string_view(name));
        sp.span_id = make_span_id(span_seed);
        sp.name = std::string(name);
        const uint64_t st_ts = apply_wall_clock_offset_ns(st.ts_ns, wall_clock_offset_ns);
        const uint64_t en_ts = apply_wall_clock_offset_ns(en.ts_ns, wall_clock_offset_ns);
        sp.start_time_unix_nano = st_ts;
        sp.end_time_unix_nano = (en_ts >= st_ts) ? en_ts : st_ts;
        const bool is_err = (en.kind == SLC_TRACE_EV_CANCELLED) || (en.status_code < 0);
        sp.status_code = is_err ? 2u : 1u;
        sp.attrs.push_back(ia("sluice.ticket_id", static_cast<int64_t>(st.ticket_id)));
        sp.attrs.push_back(ia("sluice.obj_id", static_cast<int64_t>(st.obj_id)));
        sp.attrs.push_back(ia("sluice.ordinal", static_cast<int64_t>(ord64)));
        sp.attrs.push_back(ia("sluice.status_code", static_cast<int64_t>(en.status_code)));
        const uint64_t cause = (en.cause_id != 0u) ? en.cause_id : st.cause_id;
        if (cause != 0u) {
            sp.attrs.push_back(ia("sluice.cause_id", static_cast<int64_t>(cause)));
            maybe_attach_link(sp, cause);
        }
        spans.push_back(std::move(sp));
    };

    for (std::size_t idx : order) {
        const auto& ev = events[idx];
        const auto key = std::make_tuple(ev.primitive, ev.obj_id, ev.ticket_id);
        if (ev.primitive == SLC_TRACE_PRIM_COMMITTER) {
            const uint64_t ord64 = pftrace_detail::exact_ordinal64(ev);
            const auto rkey = std::make_pair(ev.obj_id, ord64);
            if (ev.kind == SLC_TRACE_EV_WAITING &&
                ev.wait_reason == SLC_WAIT_REASON_COMMITTER_REORDER_GAP) {
                commit_reorder_open[rkey] = ev;
            } else if (ev.kind == SLC_TRACE_EV_WAITING && ev.ticket_id != 0u &&
                       ev.wait_reason == SLC_WAIT_REASON_COMMITTER_WINDOW) {
                commit_window_open[key] = ev;
            } else if (ev.kind == SLC_TRACE_EV_WOKEN && ev.ticket_id != 0u) {
                auto it = commit_window_open.find(key);
                if (it != commit_window_open.end()) {
                    emit_pair_span("CommitWindow", it->second, ev);
                    commit_window_open.erase(it);
                }
            } else if (ev.kind == SLC_TRACE_EV_STARTED) {
                auto it = commit_reorder_open.find(rkey);
                if (it != commit_reorder_open.end()) {
                    emit_pair_span("CommitReorder", it->second, ev);
                    commit_reorder_open.erase(it);
                }
                if (ev.ticket_id != 0u) {
                    open_exec[key] = ev;
                }
            } else if (ev.kind == SLC_TRACE_EV_FINISHED && ev.ticket_id != 0u &&
                       (ev.flags & SLC_TRACE_FLAG_SKIPPED_CANCELLED) == 0u) {
                auto it = open_exec.find(key);
                if (it != open_exec.end()) {
                    emit_pair_span("Exec", it->second, ev);
                    open_exec.erase(it);
                }
            } else if (ev.kind == SLC_TRACE_EV_CANCELLED) {
                bool matched = false;
                if (ev.ticket_id != 0u) {
                    auto it = commit_window_open.find(key);
                    if (it != commit_window_open.end()) {
                        emit_pair_span("CommitWindow", it->second, ev);
                        commit_window_open.erase(it);
                        matched = true;
                    }
                }
                if (!matched) {
                    auto it = commit_reorder_open.find(rkey);
                    if (it != commit_reorder_open.end()) {
                        emit_pair_span("CommitReorder", it->second, ev);
                        commit_reorder_open.erase(it);
                        matched = true;
                    }
                }
                if (!matched && ev.cause_id != 0u) {
                    emit_pair_span(std::string(pftrace_detail::prim_name(ev.primitive)) + ":CANCELLED",
                                   ev, ev);
                }
            }
            continue;
        }

        if (ev.kind == SLC_TRACE_EV_WAITING || ev.kind == SLC_TRACE_EV_ENQUEUED) {
            if (ev.ticket_id != 0u) {
                open_wait[key] = ev;
            }
        } else if (ev.kind == SLC_TRACE_EV_WOKEN || ev.kind == SLC_TRACE_EV_RUNNABLE ||
                   ev.kind == SLC_TRACE_EV_CANCELLED) {
            auto it = open_wait.find(key);
            if (it != open_wait.end()) {
                std::string_view sname = "Wait";
                if (ev.primitive == SLC_TRACE_PRIM_GATE) sname = "GateWait";
                else if (ev.primitive == SLC_TRACE_PRIM_LANE) sname = "LaneWait";
                else if (ev.primitive == SLC_TRACE_PRIM_ENGINE) sname = "QueueWait";
                emit_pair_span(sname, it->second, ev);
                open_wait.erase(it);
            } else if (ev.kind == SLC_TRACE_EV_CANCELLED && ev.cause_id != 0u) {
                // Standalone cancelled event still emits a span linked to its cause trigger
                emit_pair_span(std::string(pftrace_detail::prim_name(ev.primitive)) + ":CANCELLED",
                               ev, ev);
            }
        } else if (ev.kind == SLC_TRACE_EV_STARTED && ev.ticket_id != 0u) {
            open_exec[key] = ev;
        } else if (ev.kind == SLC_TRACE_EV_FINISHED && ev.ticket_id != 0u &&
                   (ev.flags & SLC_TRACE_FLAG_SKIPPED_CANCELLED) == 0u) {
            auto it = open_exec.find(key);
            if (it != open_exec.end()) {
                emit_pair_span("Exec", it->second, ev);
                open_exec.erase(it);
            }
        }
    }

    return spans;
}

} // namespace otlp_detail

// Serialize TelemetrySnapshot as OTLP/JSON ExportMetricsServiceRequest.
// Per proto3-JSON spec, all 64-bit integer fields (startTimeUnixNano, timeUnixNano,
// count, bucketCounts[], asInt) are serialized as decimal strings.
inline std::string format_otlp_metrics_json(const TelemetrySnapshot& snap) {
    const auto metrics = otlp_detail::build_metrics(snap);
    std::string out;
    out.reserve(8192u);

    out.append("{\"resourceMetrics\":[{\"resource\":{\"attributes\":[");
    otlp_detail::append_json_kv_str(out, "service.name", snap.service_name);
    out.append("]},\"scopeMetrics\":[{\"scope\":{\"name\":\"sluice.telemetry\",\"version\":\"" SLUICE_TELEMETRY_SCOPE_VERSION "\"},\"metrics\":[");

    for (std::size_t mi = 0u; mi < metrics.size(); ++mi) {
        if (mi > 0u) out.push_back(',');
        const auto& m = metrics[mi];
        out.append("{\"name\":");
        otlp_detail::append_json_escaped(out, m.name);
        out.append(",\"description\":");
        otlp_detail::append_json_escaped(out, m.description);
        out.append(",\"unit\":");
        otlp_detail::append_json_escaped(out, m.unit);

        if (m.kind == otlp_detail::OtlpMetric::Kind::Gauge) {
            out.append(",\"gauge\":{\"dataPoints\":[");
            for (std::size_t pi = 0u; pi < m.points.size(); ++pi) {
                if (pi > 0u) out.push_back(',');
                const auto& pt = m.points[pi];
                out.append("{\"startTimeUnixNano\":");
                otlp_detail::append_json_u64_str(out, snap.start_time_unix_ns);
                out.append(",\"timeUnixNano\":");
                otlp_detail::append_json_u64_str(out, snap.time_unix_ns);
                out.append(",\"asInt\":");
                otlp_detail::append_json_i64_str(out, pt.value);
                out.append(",\"attributes\":[");
                for (std::size_t ai = 0u; ai < pt.attrs.size(); ++ai) {
                    if (ai > 0u) out.push_back(',');
                    otlp_detail::append_json_kv_str(out, pt.attrs[ai].key, pt.attrs[ai].str_val);
                }
                out.append("]}");
            }
            out.append("]}");
        } else if (m.kind == otlp_detail::OtlpMetric::Kind::Sum) {
            out.append(",\"sum\":{\"aggregationTemporality\":2,\"isMonotonic\":true,\"dataPoints\":[");
            for (std::size_t pi = 0u; pi < m.points.size(); ++pi) {
                if (pi > 0u) out.push_back(',');
                const auto& pt = m.points[pi];
                out.append("{\"startTimeUnixNano\":");
                otlp_detail::append_json_u64_str(out, snap.start_time_unix_ns);
                out.append(",\"timeUnixNano\":");
                otlp_detail::append_json_u64_str(out, snap.time_unix_ns);
                out.append(",\"asInt\":");
                otlp_detail::append_json_i64_str(out, pt.value);
                out.append(",\"attributes\":[");
                for (std::size_t ai = 0u; ai < pt.attrs.size(); ++ai) {
                    if (ai > 0u) out.push_back(',');
                    otlp_detail::append_json_kv_str(out, pt.attrs[ai].key, pt.attrs[ai].str_val);
                }
                out.append("]}");
            }
            out.append("]}");
        } else {
            out.append(",\"histogram\":{\"aggregationTemporality\":2,\"dataPoints\":[");
            for (std::size_t pi = 0u; pi < m.hist_points.size(); ++pi) {
                if (pi > 0u) out.push_back(',');
                const auto& hp = m.hist_points[pi];
                out.append("{\"startTimeUnixNano\":");
                otlp_detail::append_json_u64_str(out, snap.start_time_unix_ns);
                out.append(",\"timeUnixNano\":");
                otlp_detail::append_json_u64_str(out, snap.time_unix_ns);
                out.append(",\"count\":");
                otlp_detail::append_json_u64_str(out, hp.hist.effective_count);
                out.append(",\"sum\":");
                otlp_detail::append_json_double(out, hp.hist.sum_us);
                out.append(",\"max\":");
                otlp_detail::append_json_double(out, hp.hist.max_us);
                out.append(",\"bucketCounts\":[");
                for (std::size_t bi = 0u; bi < SLC_LATENCY_BUCKETS; ++bi) {
                    if (bi > 0u) out.push_back(',');
                    otlp_detail::append_json_u64_str(out, hp.hist.counts[bi]);
                }
                out.append("],\"explicitBounds\":[");
                for (std::size_t bi = 0u; bi < kLatencyBucketUpperBoundsUs.size(); ++bi) {
                    if (bi > 0u) out.push_back(',');
                    otlp_detail::append_json_double(out, static_cast<double>(kLatencyBucketUpperBoundsUs[bi]));
                }
                out.append("],\"attributes\":[");
                for (std::size_t ai = 0u; ai < hp.attrs.size(); ++ai) {
                    if (ai > 0u) out.push_back(',');
                    otlp_detail::append_json_kv_str(out, hp.attrs[ai].key, hp.attrs[ai].str_val);
                }
                out.append("]}");
            }
            out.append("]}");
        }
        out.push_back('}');
    }

    out.append("]}]}]}");
    return out;
}

// Serialize TelemetrySnapshot as verified OTLP/Protobuf-wire ExportMetricsServiceRequest.
// Field numbers verified against opentelemetry/proto/metrics/v1/metrics.proto:
//   HistogramDataPoint: start_time=2(f64), time=3(f64), count=4(f64), sum=5(double),
//     bucket_counts=6(packed f64), explicit_bounds=7(packed double), attributes=9(LEN),
//     flags=10(u32), min=11(double), max=12(double)
inline std::string encode_otlp_metrics_protobuf(const TelemetrySnapshot& snap) {
    const auto metrics = otlp_detail::build_metrics(snap);

    std::array<double, SLC_LATENCY_BUCKETS - 1u> bounds{};
    for (std::size_t i = 0u; i < bounds.size(); ++i) {
        bounds[i] = static_cast<double>(kLatencyBucketUpperBoundsUs[i]);
    }

    WireWriter sm;
    {
        WireWriter scope;
        scope.write_string(1u, "sluice.telemetry");
        scope.write_string(2u, SLUICE_TELEMETRY_SCOPE_VERSION);
        sm.write_message(1u, scope);
    }

    for (const auto& m : metrics) {
        WireWriter mw;
        mw.write_string(1u, m.name);
        mw.write_string(2u, m.description);
        mw.write_string(3u, m.unit);

        if (m.kind == otlp_detail::OtlpMetric::Kind::Gauge) {
            WireWriter gw;
            for (const auto& pt : m.points) {
                WireWriter dp;
                dp.write_fixed64(2u, snap.start_time_unix_ns);
                dp.write_fixed64(3u, snap.time_unix_ns);
                dp.write_sfixed64(6u, pt.value);
                for (const auto& a : pt.attrs) {
                    otlp_detail::write_pb_kv_str(dp, 7u, a.key, a.str_val);
                }
                gw.write_message(1u, dp);
            }
            mw.write_message(5u, gw);
        } else if (m.kind == otlp_detail::OtlpMetric::Kind::Sum) {
            WireWriter sw;
            for (const auto& pt : m.points) {
                WireWriter dp;
                dp.write_fixed64(2u, snap.start_time_unix_ns);
                dp.write_fixed64(3u, snap.time_unix_ns);
                dp.write_sfixed64(6u, pt.value);
                for (const auto& a : pt.attrs) {
                    otlp_detail::write_pb_kv_str(dp, 7u, a.key, a.str_val);
                }
                sw.write_message(1u, dp);
            }
            sw.write_uint32(2u, 2u); // AGGREGATION_TEMPORALITY_CUMULATIVE
            sw.write_bool(3u, true); // is_monotonic = true
            mw.write_message(7u, sw);
        } else {
            WireWriter hw;
            for (const auto& hp : m.hist_points) {
                WireWriter dp;
                dp.write_fixed64(2u, snap.start_time_unix_ns);
                dp.write_fixed64(3u, snap.time_unix_ns);
                dp.write_fixed64(4u, hp.hist.effective_count);
                dp.write_double(5u, hp.hist.sum_us);
                dp.write_packed_fixed64(6u, hp.hist.counts.data(), hp.hist.counts.size());
                dp.write_packed_double(7u, bounds.data(), bounds.size());
                for (const auto& a : hp.attrs) {
                    otlp_detail::write_pb_kv_str(dp, 9u, a.key, a.str_val);
                }
                dp.write_double(12u, hp.hist.max_us); // max = field 12 (verified!)
                hw.write_message(1u, dp);
            }
            hw.write_uint32(2u, 2u); // AGGREGATION_TEMPORALITY_CUMULATIVE
            mw.write_message(9u, hw);
        }
        sm.write_message(2u, mw);
    }

    WireWriter res;
    otlp_detail::write_pb_kv_str(res, 1u, "service.name", snap.service_name);

    WireWriter rm;
    rm.write_message(1u, res);
    rm.write_message(2u, sm);

    WireWriter req;
    req.write_message(1u, rm);
    return req.take();
}

// Serialize TraceRing events as OTLP/JSON ExportTraceServiceRequest with cause_id -> Span.links.
inline std::string format_otlp_traces_json(const slc_trace_event_t* events,
                                           std::size_t count,
                                           std::string_view service_name = "sluice",
                                           uint64_t instance_salt = 0u,
                                           int64_t wall_clock_offset_ns = 0) {
    const auto spans = otlp_detail::build_trace_spans(
        events, count, service_name, instance_salt, wall_clock_offset_ns);
    std::string out;
    out.reserve(4096u);

    out.append("{\"resourceSpans\":[{\"resource\":{\"attributes\":[");
    otlp_detail::append_json_kv_str(out, "service.name", service_name);
    out.append("]},\"scopeSpans\":[{\"scope\":{\"name\":\"sluice.telemetry\",\"version\":\"" SLUICE_TELEMETRY_SCOPE_VERSION "\"},\"spans\":[");

    for (std::size_t si = 0u; si < spans.size(); ++si) {
        if (si > 0u) out.push_back(',');
        const auto& sp = spans[si];
        out.append("{\"traceId\":\"");
        otlp_detail::append_hex(out, sp.trace_id.data(), sp.trace_id.size());
        out.append("\",\"spanId\":\"");
        otlp_detail::append_hex(out, sp.span_id.data(), sp.span_id.size());
        out.append("\",\"name\":");
        otlp_detail::append_json_escaped(out, sp.name);
        out.append(",\"kind\":1,\"startTimeUnixNano\":");
        otlp_detail::append_json_u64_str(out, sp.start_time_unix_nano);
        out.append(",\"endTimeUnixNano\":");
        otlp_detail::append_json_u64_str(out, sp.end_time_unix_nano);
        out.append(",\"attributes\":[");
        for (std::size_t ai = 0u; ai < sp.attrs.size(); ++ai) {
            if (ai > 0u) out.push_back(',');
            if (sp.attrs[ai].is_int) {
                otlp_detail::append_json_kv_int(out, sp.attrs[ai].key, sp.attrs[ai].int_val);
            } else {
                otlp_detail::append_json_kv_str(out, sp.attrs[ai].key, sp.attrs[ai].str_val);
            }
        }
        out.append("],\"links\":[");
        for (std::size_t li = 0u; li < sp.links.size(); ++li) {
            if (li > 0u) out.push_back(',');
            const auto& lnk = sp.links[li];
            out.append("{\"traceId\":\"");
            otlp_detail::append_hex(out, lnk.trace_id.data(), lnk.trace_id.size());
            out.append("\",\"spanId\":\"");
            otlp_detail::append_hex(out, lnk.span_id.data(), lnk.span_id.size());
            out.append("\",\"attributes\":[");
            for (std::size_t ai = 0u; ai < lnk.attrs.size(); ++ai) {
                if (ai > 0u) out.push_back(',');
                if (lnk.attrs[ai].is_int) {
                    otlp_detail::append_json_kv_int(out, lnk.attrs[ai].key, lnk.attrs[ai].int_val);
                } else {
                    otlp_detail::append_json_kv_str(out, lnk.attrs[ai].key, lnk.attrs[ai].str_val);
                }
            }
            out.append("]}");
        }
        out.append("],\"status\":{\"code\":");
        out.append(std::to_string(sp.status_code));
        out.append("}}");
    }

    out.append("]}]}]}");
    return out;
}

// Serialize TraceRing events as verified OTLP/Protobuf-wire ExportTraceServiceRequest.
// Field numbers verified against opentelemetry/proto/trace/v1/trace.proto:
//   Span: trace_id=1, span_id=2, name=5, kind=6, start=7(f64), end=8(f64),
//         attributes=9(LEN), links=13(LEN), status=15(LEN)
//   Span.Link: trace_id=1, span_id=2, attributes=4(LEN)
//   Status: code=3(varint)
inline std::string encode_otlp_traces_protobuf(const slc_trace_event_t* events,
                                               std::size_t count,
                                               std::string_view service_name = "sluice",
                                               uint64_t instance_salt = 0u,
                                               int64_t wall_clock_offset_ns = 0) {
    const auto spans = otlp_detail::build_trace_spans(
        events, count, service_name, instance_salt, wall_clock_offset_ns);

    WireWriter ss;
    {
        WireWriter scope;
        scope.write_string(1u, "sluice.telemetry");
        scope.write_string(2u, SLUICE_TELEMETRY_SCOPE_VERSION);
        ss.write_message(1u, scope);
    }

    for (const auto& sp : spans) {
        WireWriter sw;
        sw.write_bytes(1u, sp.trace_id.data(), sp.trace_id.size());
        sw.write_bytes(2u, sp.span_id.data(), sp.span_id.size());
        sw.write_string(5u, sp.name);
        sw.write_uint32(6u, 1u); // SPAN_KIND_INTERNAL
        sw.write_fixed64(7u, sp.start_time_unix_nano);
        sw.write_fixed64(8u, sp.end_time_unix_nano);
        for (const auto& a : sp.attrs) {
            if (a.is_int) {
                otlp_detail::write_pb_kv_int(sw, 9u, a.key, a.int_val);
            } else {
                otlp_detail::write_pb_kv_str(sw, 9u, a.key, a.str_val);
            }
        }
        for (const auto& lnk : sp.links) {
            WireWriter lw;
            lw.write_bytes(1u, lnk.trace_id.data(), lnk.trace_id.size());
            lw.write_bytes(2u, lnk.span_id.data(), lnk.span_id.size());
            for (const auto& a : lnk.attrs) {
                if (a.is_int) {
                    otlp_detail::write_pb_kv_int(lw, 4u, a.key, a.int_val);
                } else {
                    otlp_detail::write_pb_kv_str(lw, 4u, a.key, a.str_val);
                }
            }
            sw.write_message(13u, lw);
        }
        WireWriter status;
        status.write_uint32(3u, sp.status_code);
        sw.write_message(15u, status);
        ss.write_message(2u, sw);
    }

    WireWriter res;
    otlp_detail::write_pb_kv_str(res, 1u, "service.name", service_name);

    WireWriter rs;
    rs.write_message(1u, res);
    rs.write_message(2u, ss);

    WireWriter req;
    req.write_message(1u, rs);
    return req.take();
}

// Serialize an HdrHistogram as an OTLP/Protobuf-wire ExportMetricsServiceRequest
// containing a native OpenTelemetry ExponentialHistogram metric (zero third-party deps).
// Field numbers verified against opentelemetry/proto/metrics/v1/metrics.proto:
//   Metric.exponential_histogram = 10 (LEN)
//   ExponentialHistogram: data_points = 1 (LEN), aggregation_temporality = 2 (varint)
//   ExponentialHistogramDataPoint: attributes = 1 (LEN), start_time_unix_nano = 2 (f64),
//     time_unix_nano = 3 (f64), count = 4 (f64), sum = 5 (double), scale = 6 (sint32),
//     zero_count = 7 (f64), positive = 8 (Buckets LEN), min = 12 (double), max = 13 (double)
//   Buckets: offset = 1 (sint32), bucket_counts = 2 (packed uint64 varints)
template <uint8_t SubBucketBits, uint8_t MaxMagnitudeBits>
inline std::string encode_exponential_histogram(
    std::string_view name,
    std::string_view description,
    const HdrHistogram<SubBucketBits, MaxMagnitudeBits>& hist,
    const std::initializer_list<PromLabel>& attributes = {},
    std::string_view unit = "ns",
    std::string_view service_name = "sluice",
    uint64_t start_time_unix_ns = 0u,
    uint64_t time_unix_ns = 0u) {
    using HistT = HdrHistogram<SubBucketBits, MaxMagnitudeBits>;
    const int32_t scale = static_cast<int32_t>(SubBucketBits > 0u ? (SubBucketBits - 1u) : 0u);
    const double scale_factor = static_cast<double>(uint64_t{1u} << static_cast<unsigned>(scale));
    const uint64_t zero_count = hist.bucket_count(0u);

    bool has_pos = false;
    int32_t min_k = 0;
    int32_t max_k = 0;
    uint64_t total_count = zero_count;

    auto map_bucket_k = [&](std::size_t idx) noexcept -> int32_t {
        const double v = static_cast<double>(HistT::bucket_midpoint(idx));
        const double x = std::log2(v) * scale_factor;
        return static_cast<int32_t>(std::ceil(x)) - 1;
    };

    for (std::size_t i = 1u; i < HistT::kBucketCount; ++i) {
        const uint64_t c = hist.bucket_count(i);
        if (c == 0u) {
            continue;
        }
        total_count += c;
        const int32_t k = map_bucket_k(i);
        if (!has_pos) {
            min_k = k;
            max_k = k;
            has_pos = true;
        } else {
            if (k < min_k) min_k = k;
            if (k > max_k) max_k = k;
        }
    }

    std::vector<uint64_t> pos_counts;
    if (has_pos) {
        pos_counts.assign(static_cast<std::size_t>(max_k - min_k) + 1u, 0u);
        for (std::size_t i = 1u; i < HistT::kBucketCount; ++i) {
            const uint64_t c = hist.bucket_count(i);
            if (c == 0u) {
                continue;
            }
            const int32_t k = map_bucket_k(i);
            pos_counts[static_cast<std::size_t>(k - min_k)] += c;
        }
    }

    WireWriter dp;
    for (const auto& kv : attributes) {
        otlp_detail::write_pb_kv_str(dp, 1u, kv.key, kv.value);
    }
    dp.write_fixed64(2u, start_time_unix_ns);
    dp.write_fixed64(3u, time_unix_ns);
    dp.write_fixed64(4u, total_count);
    dp.write_double(5u, static_cast<double>(hist.sum()));
    dp.write_sint32(6u, scale);
    dp.write_fixed64(7u, zero_count);
    if (has_pos) {
        WireWriter buckets;
        buckets.write_sint32(1u, min_k);
        buckets.write_packed_uint64(2u, pos_counts.data(), pos_counts.size());
        dp.write_message(8u, buckets);
    }
    if (total_count > 0u) {
        dp.write_double(12u, static_cast<double>(hist.min_value()));
        dp.write_double(13u, static_cast<double>(hist.max_value()));
    }

    WireWriter eh;
    eh.write_message(1u, dp);
    eh.write_uint32(2u, 2u); // AGGREGATION_TEMPORALITY_CUMULATIVE

    WireWriter mw;
    mw.write_string(1u, name);
    mw.write_string(2u, description);
    mw.write_string(3u, unit);
    mw.write_message(10u, eh); // Metric.exponential_histogram = 10

    WireWriter sm;
    {
        WireWriter scope;
        scope.write_string(1u, "sluice.telemetry");
        scope.write_string(2u, SLUICE_TELEMETRY_SCOPE_VERSION);
        sm.write_message(1u, scope);
    }
    sm.write_message(2u, mw);

    WireWriter res;
    otlp_detail::write_pb_kv_str(res, 1u, "service.name", service_name);

    WireWriter rm;
    rm.write_message(1u, res);
    rm.write_message(2u, sm);

    WireWriter req;
    req.write_message(1u, rm);
    return req.take();
}

template <uint8_t SubBucketBits, uint8_t MaxMagnitudeBits>
inline std::string encode_exponential_histogram(
    std::string_view name,
    std::string_view description,
    const AtomicHdrHistogram<SubBucketBits, MaxMagnitudeBits>& hist,
    const std::initializer_list<PromLabel>& attributes = {},
    std::string_view unit = "ns",
    std::string_view service_name = "sluice",
    uint64_t start_time_unix_ns = 0u,
    uint64_t time_unix_ns = 0u) {
    return encode_exponential_histogram(name, description, hist.snapshot(),
                                        attributes, unit, service_name,
                                        start_time_unix_ns, time_unix_ns);
}

// Zero-heap OTLP ExponentialHistogramDataPoint encoder targeting FixedSpanWireWriter.
template <uint8_t S, uint8_t M>
inline void encode_otlp_exponential_histogram_dp(
    FixedSpanWireWriter& out,
    const HdrHistogram<S, M>& hist,
    uint64_t start_time_unix_nano,
    uint64_t time_unix_nano) noexcept {
    using HistT = HdrHistogram<S, M>;
    constexpr unsigned kScale = (S > 0u) ? static_cast<unsigned>(S - 1u) : 0u;
    constexpr std::size_t kMaxExpBuckets =
        static_cast<std::size_t>(M) * (std::size_t{1u} << kScale) + 8u;
    const double scale_factor = static_cast<double>(uint64_t{1u} << kScale);
    const uint64_t zero_count = hist.bucket_count(0u);

    auto map_bucket_k = [&](std::size_t idx) noexcept -> int32_t {
        const double v = static_cast<double>(HistT::bucket_midpoint(idx));
        const double x = std::log2(v) * scale_factor;
        return static_cast<int32_t>(std::ceil(x)) - 1;
    };

    bool has_pos = false;
    int32_t min_k = 0;
    int32_t max_k = 0;
    uint64_t total_count = zero_count;
    for (std::size_t i = 1u; i < HistT::kBucketCount; ++i) {
        const uint64_t c = hist.bucket_count(i);
        if (c == 0u) {
            continue;
        }
        total_count += c;
        const int32_t k = map_bucket_k(i);
        if (!has_pos) {
            min_k = k;
            max_k = k;
            has_pos = true;
        } else {
            if (k < min_k) min_k = k;
            if (k > max_k) max_k = k;
        }
    }

    out.write_fixed64(2u, start_time_unix_nano);
    out.write_fixed64(3u, time_unix_nano);
    out.write_fixed64(4u, total_count);
    out.write_double(5u, static_cast<double>(hist.sum()));
    out.write_sint64(6u, static_cast<int64_t>(kScale));
    out.write_fixed64(7u, zero_count);

    if (has_pos) {
        const std::size_t span = static_cast<std::size_t>(max_k - min_k) + 1u;
        const std::size_t eff_span = (span <= kMaxExpBuckets) ? span : kMaxExpBuckets;
        uint64_t pos_counts[kMaxExpBuckets]{};
        for (std::size_t i = 1u; i < HistT::kBucketCount; ++i) {
            const uint64_t c = hist.bucket_count(i);
            if (c == 0u) {
                continue;
            }
            const int32_t k = map_bucket_k(i);
            const std::size_t rel = static_cast<std::size_t>(k - min_k);
            if (rel < eff_span) {
                pos_counts[rel] += c;
            }
        }

        uint8_t packed_buf[kMaxExpBuckets * 10u]{};
        FixedSpanWireWriter packed_w(packed_buf, sizeof(packed_buf));
        for (std::size_t i = 0u; i < eff_span; ++i) {
            packed_w.write_varint(pos_counts[i]);
        }

        uint8_t buckets_buf[kMaxExpBuckets * 10u + 32u]{};
        FixedSpanWireWriter buckets_w(buckets_buf, sizeof(buckets_buf));
        buckets_w.write_sint64(1u, static_cast<int64_t>(min_k));
        buckets_w.write_bytes(2u, packed_w.data(), packed_w.size());
        out.write_message(8u, buckets_w);
    }

    if (total_count > 0u) {
        out.write_double(12u, static_cast<double>(hist.min_value()));
        out.write_double(13u, static_cast<double>(hist.max_value()));
    }
}

} // namespace telemetry
} // namespace sluice

#endif // SLUICE_TELEMETRY_OTLP_HPP
