#include <sluice/telemetry.hpp>
#if defined(SLUICE_TELEMETRY_TEST_HAS_CONTROL)
#include <sluice/control/adaptive.hpp>
#include <sluice/control/circuit_breaker.hpp>
#include <sluice/control/gcra.hpp>
#include <sluice/control/retry_budget.hpp>
#endif
#if defined(SLUICE_TELEMETRY_TEST_HAS_IPC)
#include <sluice/ipc/config.hpp>
#endif

#include <cstdint>
#include <cstdio>
#include <cstdlib>
#include <string>

namespace {

using namespace sluice::telemetry;

void check(bool cond, const char* msg) noexcept {
    if (!cond) {
        std::fprintf(stderr, "FAIL: %s\n", msg);
        std::abort();
    }
}

std::size_t count_occurrences(const std::string& hay, const std::string& needle) {
    std::size_t count = 0u;
    std::size_t pos = 0u;
    while ((pos = hay.find(needle, pos)) != std::string::npos) {
        ++count;
        pos += needle.size();
    }
    return count;
}

// Simulate legacy v0.11.0 stats structs (missing v0.12.0 optional fields) to verify SFINAE fallback.
struct LegacyMicroStats {
    uint32_t worker_count = 4u;
    uint32_t deque_capacity = 64u;
    uint32_t inbox_capacity = 64u;
    uint32_t parked_workers = 1u;
    uint32_t active_searchers = 1u;
    bool closing = false;
    uint64_t tasks_executed = 100u;
    uint64_t steals_succeeded = 12u;
    uint64_t lifo_hits = 40u;
    uint64_t parks = 5u;
    uint64_t wakeups = 5u;
};

struct LegacyCacheStats {
    uint32_t shard_count = 8u;
    int64_t total_backing_bytes = 65536;
    int64_t total_cached_idle = 16384;
    uint64_t active_direct_leases = 2u;
    uint64_t fast_hits = 900u;
    uint64_t core_refills = 10u;
    uint64_t core_shrinks = 3u;
    uint64_t core_bypasses = 4u;
    uint64_t peer_reclaims = 1u;
    uint64_t remote_returns = 22u;
};

struct MinimalNetStats {
    uint32_t active_fds = 7u;
    uint32_t active_ops = 11u;
    uint64_t kevent_polls = 42u;
};

enum class DuckBreakerState : uint8_t { closed = 0u, open = 1u, half_open = 2u };

struct DuckCircuitBreakerStats {
    DuckBreakerState state = DuckBreakerState::half_open;
    uint32_t half_open_inflight = 2u;
    uint64_t open_gen = 3u;
    uint64_t transitions_to_open = 3u;
    uint64_t transitions_to_closed = 2u;
    uint64_t rejected_open = 55u;
    uint64_t rejected_half_open_full = 4u;
    uint64_t probes_succeeded = 6u;
    uint64_t probes_failed = 1u;
    uint64_t probes_aborted = 1u;
};

struct DuckRetryBudgetStats {
    uint64_t tokens = 120u;
    uint64_t deposits = 500u;
    uint64_t retries_allowed_budget = 14u;
    uint64_t retries_allowed_floor = 2u;
    uint64_t retries_rejected = 7u;
};

struct DuckGcraStats {
    uint64_t rate_units = 1000u;
    uint64_t period_ns = 1000000000u;
    uint64_t burst_units = 50u;
    uint64_t emission_interval_ns = 1000000u;
    uint64_t burst_tolerance_ns = 50000000u;
    uint64_t tat_ns = 9000000u;
    uint64_t debt_ns = 3000000u;
    uint64_t remaining_burst_units = 47u;
};

struct DuckAdaptiveGateStep {
    bool applied = true;
    bool throttled = false;
    int64_t prev_budget_bytes = 65536;
    int64_t new_budget_bytes = 131072;
    int64_t new_fast_reserve_bytes = 16384;
    double observed_latency_us = 1250.0;
    uint64_t delta_samples = 64u;
    uint64_t delta_overloaded = 0u;
    uint64_t delta_deadline_expired = 0u;
};

struct DuckCodelStats {
    bool dropping = true;
    uint32_t drop_count = 4u;
    uint64_t min_sojourn_ns = 7500000u;
    uint64_t total_dequeued = 100u;
    uint64_t total_accepted = 92u;
    uint64_t total_shed = 8u;
    uint64_t total_lifo_preferred = 5u;
    uint64_t drop_transitions = 2u;
};

struct DuckHedgeStats {
    uint64_t primary_recorded = 400u;
    uint64_t hedges_allowed = 18u;
    uint64_t hedges_rejected = 3u;
    uint64_t tokens_available = 12u;
    uint64_t active_window_hedges = 5u;
};

struct DuckIpcRingStats {
    uint64_t data_capacity = 65536u;
    uint64_t write_pos = 4096u;
    uint64_t read_pos = 2048u;
    uint64_t used_bytes = 2048u;
    uint64_t frames_committed = 32u;
    uint64_t bytes_committed = 3840u;
    uint64_t frames_consumed = 16u;
    uint64_t bytes_consumed = 1920u;
    uint64_t epoch = 1u;
    bool producer_closed = false;
    bool consumer_closed = false;
};

} // namespace

int main() {
    // 1. Duck-typed legacy conversion checks
    const MicroPoolSnapshot ms_leg = to_micro_pool_snapshot(LegacyMicroStats{});
    check(ms_leg.worker_count == 4u && ms_leg.tasks_executed == 100u, "legacy micro required fields");
    check(ms_leg.tasks_pushed == 0u && ms_leg.batch_posts == 0u &&
              ms_leg.post_overloaded == 0u && ms_leg.external_help_executed == 0u,
          "legacy micro optional fields default to 0");

    const ShardedByteCacheSnapshot cs_leg = to_sharded_byte_cache_snapshot(LegacyCacheStats{});
    check(cs_leg.shard_count == 8u && cs_leg.total_backing_bytes == 65536 &&
              cs_leg.refill_fallbacks == 0u,
          "legacy cache conversion");

    const NetLoopSnapshot ns_min = to_net_loop_snapshot(MinimalNetStats{});
    check(ns_min.active_fds == 7u && ns_min.active_ops == 11u && ns_min.kevent_polls == 42u &&
              ns_min.bytes_read == 0u && ns_min.bytes_written == 0u,
          "minimal net conversion");

    const CircuitBreakerSnapshot cb_duck = to_circuit_breaker_snapshot(DuckCircuitBreakerStats{});
    check(cb_duck.state == 2u && cb_duck.half_open_inflight == 2u && cb_duck.rejected_open == 55u,
          "duck circuit breaker conversion");
    const RetryBudgetSnapshot rb_duck = to_retry_budget_snapshot(DuckRetryBudgetStats{});
    check(rb_duck.tokens == 120u && rb_duck.retries_allowed_floor == 2u && rb_duck.retries_rejected == 7u,
          "duck retry budget conversion");
    const GcraRateLimiterSnapshot gcra_duck = to_gcra_rate_limiter_snapshot(DuckGcraStats{});
    check(gcra_duck.rate_units == 1000u && gcra_duck.debt_ns == 3000000u &&
              gcra_duck.remaining_burst_units == 47u,
          "duck gcra conversion");
    const AdaptiveControllerSnapshot adapt_duck = to_adaptive_controller_snapshot(DuckAdaptiveGateStep{});
    check(adapt_duck.current_limit == 131072u && adapt_duck.prev_limit == 65536u &&
              adapt_duck.fast_reserve == 16384u && adapt_duck.observed_latency_us == 1250.0,
          "duck adaptive gate step conversion");

    // 2. Full v0.12/v0.13 POD snapshots + multi-instance Prometheus single-header invariant
    MicroPoolSnapshot ms_full{};
    ms_full.worker_count = 8u;
    ms_full.parked_workers = 2u;
    ms_full.tasks_pushed = 500u;
    ms_full.tasks_executed = 495u;
    ms_full.external_help_executed = 5u;
    ms_full.batch_posts = 20u;
    ms_full.post_overloaded = 1u;

    ShardedByteCacheSnapshot cs_full{};
    cs_full.shard_count = 16u;
    cs_full.total_backing_bytes = 131072;
    cs_full.total_cached_idle = 32768;
    cs_full.fast_hits = 1234u;
    cs_full.refill_fallbacks = 3u;

    NetLoopSnapshot ns_full{};
    ns_full.slot_capacity = 1024u;
    ns_full.active_fds = 12u;
    ns_full.active_ops = 19u;
    ns_full.bytes_read = 4096u;
    ns_full.bytes_written = 8192u;
    ns_full.read_throttles = 4u;
    ns_full.read_resumes = 4u;

    AdaptiveControllerSnapshot adapt_full{};
    adapt_full.current_limit = 64u;
    adapt_full.prev_limit = 32u;
    adapt_full.min_limit = 8u;
    adapt_full.max_limit = 128u;
    adapt_full.fast_reserve = 16u;
    adapt_full.observed_latency_us = 2400.0;
    adapt_full.total_steps = 10u;
    adapt_full.total_applied = 4u;
    adapt_full.total_increases = 3u;
    adapt_full.total_decreases = 1u;
    adapt_full.total_throttled = 2u;

    TelemetrySnapshot snap;
    snap.add_micro_pool("compute_a", LegacyMicroStats{});
    snap.add_micro_pool("compute_b", ms_full);
    snap.add_sharded_byte_cache("scratch_a", LegacyCacheStats{});
    snap.add_sharded_byte_cache("scratch_b", cs_full);
    snap.add_net_loop("edge_a", MinimalNetStats{});
    snap.add_net_loop("edge_b", ns_full);
    snap.add_circuit_breaker("upstream_a", DuckCircuitBreakerStats{});
    snap.add_circuit_breaker("upstream_b", cb_duck);
    snap.add_retry_budget("rpc_a", DuckRetryBudgetStats{});
    snap.add_retry_budget("rpc_b", rb_duck);
    snap.add_gcra_rate_limiter("api_a", DuckGcraStats{});
    snap.add_gcra_rate_limiter("api_b", gcra_duck);
    snap.add_adaptive_controller("gate_step", DuckAdaptiveGateStep{});
    snap.add_adaptive_controller("lane_ctrl", adapt_full);

    const std::string prom = format_prometheus(snap);
    check(count_occurrences(prom, "# HELP sluice_micro_pool_tasks_executed_total ") == 1u,
          "single # HELP for micro pool tasks_executed");
    check(count_occurrences(prom, "# TYPE sluice_micro_pool_tasks_executed_total counter") == 1u,
          "single # TYPE for micro pool tasks_executed");
    check(count_occurrences(prom, "# HELP sluice_byte_cache_backing_bytes ") == 1u,
          "single # HELP for byte cache backing_bytes");
    check(count_occurrences(prom, "# HELP sluice_net_loop_bytes_read_total ") == 1u,
          "single # HELP for net loop bytes_read");
    check(count_occurrences(prom, "# HELP sluice_control_circuit_breaker_state ") == 1u,
          "single # HELP for circuit breaker state");
    check(count_occurrences(prom, "# HELP sluice_control_retry_budget_tokens ") == 1u,
          "single # HELP for retry budget tokens");
    check(count_occurrences(prom, "# HELP sluice_control_gcra_debt_nanoseconds ") == 1u,
          "single # HELP for gcra debt");
    check(count_occurrences(prom, "# HELP sluice_control_adaptive_current_limit ") == 1u,
          "single # HELP for adaptive current_limit");
    check(prom.find("pool=\"compute_b\"") != std::string::npos, "compute_b label present");
    check(prom.find("cache=\"scratch_b\"") != std::string::npos, "scratch_b label present");
    check(prom.find("loop=\"edge_b\"") != std::string::npos, "edge_b label present");
    check(prom.find("sluice_net_loop_bytes_written_total{loop=\"edge_b\"} 8192") != std::string::npos,
          "bytes_written sample present");
    check(prom.find("sluice_control_circuit_breaker_rejected_open_total{breaker=\"upstream_b\"} 55") != std::string::npos,
          "circuit breaker rejected_open sample present");
    check(prom.find("sluice_control_retry_budget_tokens{budget=\"rpc_b\"} 120") != std::string::npos,
          "retry budget tokens sample present");
    check(prom.find("sluice_control_gcra_remaining_burst_units{limiter=\"api_b\"} 47") != std::string::npos,
          "gcra remaining burst sample present");
    check(prom.find("sluice_control_adaptive_current_limit{controller=\"lane_ctrl\"} 64") != std::string::npos,
          "adaptive current_limit sample present");

    // 3. OTLP JSON & Protobuf export
    const std::string otlp_json = format_otlp_metrics_json(snap);
    check(otlp_json.find("sluice.micro_pool.tasks_pushed") != std::string::npos,
          "OTLP JSON micro_pool.tasks_pushed");
    check(otlp_json.find("sluice.byte_cache.backing_bytes") != std::string::npos,
          "OTLP JSON byte_cache.backing_bytes");
    check(otlp_json.find("sluice.net_loop.bytes_read") != std::string::npos,
          "OTLP JSON net_loop.bytes_read");
    check(otlp_json.find("sluice.control.circuit_breaker.rejected_open") != std::string::npos,
          "OTLP JSON circuit_breaker.rejected_open");
    check(otlp_json.find("sluice.control.retry_budget.tokens") != std::string::npos,
          "OTLP JSON retry_budget.tokens");
    check(otlp_json.find("sluice.control.gcra.debt_ns") != std::string::npos,
          "OTLP JSON gcra.debt_ns");
    check(otlp_json.find("sluice.control.adaptive.current_limit") != std::string::npos,
          "OTLP JSON adaptive.current_limit");
    const std::string otlp_pb = encode_otlp_metrics_protobuf(snap);
    check(!otlp_pb.empty(), "OTLP protobuf non-empty");
    check(otlp_pb.find("sluice.micro_pool.tasks_executed") != std::string::npos,
          "OTLP protobuf contains micro_pool metric name");
    check(otlp_pb.find("sluice.control.circuit_breaker.state") != std::string::npos,
          "OTLP protobuf contains circuit_breaker metric name");
    check(otlp_pb.find("sluice.control.adaptive.applied") != std::string::npos,
          "OTLP protobuf contains adaptive metric name");

    // 4. Perfetto batch & stream counter tracks via virtual primitive IDs 128..134
    PftraceBuilder pb;
    pb.record_micro_pool_stats(1000u, 1u, ms_full);
    pb.record_sharded_byte_cache_stats(2000u, 1u, cs_full);
    pb.record_net_loop_stats(3000u, 1u, ns_full);
    pb.record_circuit_breaker_stats(4000u, 1u, cb_duck);
    pb.record_retry_budget_stats(5000u, 1u, rb_duck);
    pb.record_gcra_rate_limiter_stats(6000u, 1u, gcra_duck);
    pb.record_adaptive_controller_stats(7000u, 1u, adapt_full);
    const std::string batch_pf = pb.build();
    check(!batch_pf.empty(), "PftraceBuilder module stats non-empty");
    check(batch_pf.find("MicroPool") != std::string::npos, "PftraceBuilder contains MicroPool");
    check(batch_pf.find("ShardedByteCache") != std::string::npos, "PftraceBuilder contains ShardedByteCache");
    check(batch_pf.find("NetLoop") != std::string::npos, "PftraceBuilder contains NetLoop");
    check(batch_pf.find("CircuitBreaker") != std::string::npos, "PftraceBuilder contains CircuitBreaker");
    check(batch_pf.find("RetryBudget") != std::string::npos, "PftraceBuilder contains RetryBudget");
    check(batch_pf.find("GcraRateLimiter") != std::string::npos, "PftraceBuilder contains GcraRateLimiter");
    check(batch_pf.find("AdaptiveController") != std::string::npos, "PftraceBuilder contains AdaptiveController");
    check(batch_pf.find("observed_latency_ns") != std::string::npos, "PftraceBuilder emits observed_latency_ns track");

    PftraceStreamWriter sw;
    sw.record_micro_pool_stats(1000u, 1u, ms_full);
    sw.record_sharded_byte_cache_stats(2000u, 1u, cs_full);
    sw.record_net_loop_stats(3000u, 1u, ns_full);
    sw.record_circuit_breaker_stats(4000u, 1u, cb_duck);
    sw.record_retry_budget_stats(5000u, 1u, rb_duck);
    sw.record_gcra_rate_limiter_stats(6000u, 1u, gcra_duck);
    sw.record_adaptive_controller_stats(7000u, 1u, adapt_full);
    const std::string stream_pf = sw.take();
    check(!stream_pf.empty(), "PftraceStreamWriter module stats non-empty");
    check(stream_pf.find("MicroPool") != std::string::npos, "PftraceStreamWriter contains MicroPool");
    check(stream_pf.find("ShardedByteCache") != std::string::npos, "PftraceStreamWriter contains ShardedByteCache");
    check(stream_pf.find("NetLoop") != std::string::npos, "PftraceStreamWriter contains NetLoop");
    check(stream_pf.find("CircuitBreaker") != std::string::npos, "PftraceStreamWriter contains CircuitBreaker");
    check(stream_pf.find("RetryBudget") != std::string::npos, "PftraceStreamWriter contains RetryBudget");
    check(stream_pf.find("GcraRateLimiter") != std::string::npos, "PftraceStreamWriter contains GcraRateLimiter");
    check(stream_pf.find("AdaptiveController") != std::string::npos, "PftraceStreamWriter contains AdaptiveController");
    check(stream_pf.find("observed_latency_ns") != std::string::npos, "PftraceStreamWriter emits observed_latency_ns track");

    // 5. Extreme numeric boundary & unit scaling regression (zero float-cast UB, no negative u64 wrap)
    check(detail::us_to_nonnegative_ns_i64(1250.0) == 1250000, "1250.0 us scales to 1250000 ns");
    check(detail::rounded_nonnegative_i64(9223372036854775808.0) == (std::numeric_limits<int64_t>::max)(),
          "0x1p63 clamps to INT64_MAX");
    check(detail::us_to_nonnegative_ns_i64(9223372036854775808.0) == (std::numeric_limits<int64_t>::max)(),
          "0x1p63 us clamps to INT64_MAX ns");
    check(detail::rounded_nonnegative_i64(std::numeric_limits<double>::infinity()) == 0, "+Inf normalizes to 0");
    check(detail::us_to_nonnegative_ns_i64(std::numeric_limits<double>::infinity()) == 0, "+Inf ns normalizes to 0");
    check(detail::rounded_nonnegative_i64(std::numeric_limits<double>::quiet_NaN()) == 0, "NaN normalizes to 0");
    check(detail::clamp_u64_to_i64((std::numeric_limits<uint64_t>::max)()) == (std::numeric_limits<int64_t>::max)(),
          "UINT64_MAX clamps to INT64_MAX");

    TelemetrySnapshot edge_snap;
    CircuitBreakerSnapshot edge_cb{};
    edge_cb.state = 1u;
    edge_cb.open_gen = (std::numeric_limits<uint64_t>::max)();
    edge_cb.transitions_to_open = (std::numeric_limits<uint64_t>::max)();
    edge_cb.rejected_open = (std::numeric_limits<uint64_t>::max)();
    edge_snap.add_circuit_breaker("edge_cb", edge_cb);
    GcraRateLimiterSnapshot edge_gcra{};
    edge_gcra.rate_units = 1u;
    edge_gcra.burst_units = (std::numeric_limits<uint64_t>::max)();
    edge_gcra.remaining_burst_units = (std::numeric_limits<uint64_t>::max)();
    edge_snap.add_gcra_rate_limiter("edge", edge_gcra);
    AdaptiveControllerSnapshot edge_adapt{};
    edge_adapt.observed_latency_us = 9223372036854775808.0;
    edge_snap.add_adaptive_controller("edge", edge_adapt);
    const std::string edge_otlp = format_otlp_metrics_json(edge_snap);
    check(edge_otlp.find("\"-1\"") == std::string::npos, "OTLP JSON saturates UINT64_MAX without negative wrap");
    PftraceStreamWriter edge_sw;
    edge_sw.record_circuit_breaker_stats(7999u, 2u, edge_cb);
    edge_sw.record_gcra_rate_limiter_stats(8000u, 2u, edge_gcra);
    edge_sw.record_adaptive_controller_stats(8001u, 2u, edge_adapt);
    check(!edge_sw.take().empty(), "Perfetto stream writer handles extreme control snapshots cleanly");

#if defined(SLUICE_TELEMETRY_TEST_HAS_CONTROL)
    {
        sluice::control::CircuitBreakerStats real_cb{};
        real_cb.state = sluice::control::BreakerState::open;
        real_cb.open_gen = 9u;
        real_cb.rejected_open = 42u;
        const CircuitBreakerSnapshot cb_s = to_circuit_breaker_snapshot(real_cb);
        check(cb_s.state == 1u && cb_s.open_gen == 9u && cb_s.rejected_open == 42u,
              "real CircuitBreakerStats SFINAE parity");

        sluice::control::RetryBudgetStats real_rb{};
        real_rb.tokens = 77u;
        real_rb.retries_rejected = 3u;
        const RetryBudgetSnapshot rb_s = to_retry_budget_snapshot(real_rb);
        check(rb_s.tokens == 77u && rb_s.retries_rejected == 3u, "real RetryBudgetStats SFINAE parity");

        sluice::control::GcraStats real_gcra{};
        real_gcra.rate_units = 500u;
        real_gcra.debt_ns = 1234u;
        real_gcra.remaining_burst_units = 19u;
        const GcraRateLimiterSnapshot gc_s = to_gcra_rate_limiter_snapshot(real_gcra);
        check(gc_s.rate_units == 500u && gc_s.debt_ns == 1234u && gc_s.remaining_burst_units == 19u,
              "real GcraStats SFINAE parity");

        sluice::control::AdaptiveControllerStats real_ac{};
        real_ac.current_limit = 64u;
        real_ac.prev_limit = 32u;
        real_ac.fast_reserve = 16u;
        real_ac.total_steps = 10u;
        real_ac.total_applied = 4u;
        real_ac.total_throttled = 6u;
        const AdaptiveControllerSnapshot ac_s = to_adaptive_controller_snapshot(real_ac);
        check(ac_s.current_limit == 64u && ac_s.prev_limit == 32u && ac_s.fast_reserve == 16u &&
                  ac_s.total_steps == 10u && ac_s.total_applied == 4u && ac_s.total_throttled == 6u,
              "real AdaptiveControllerStats SFINAE parity");
    }
#endif

    // 6. Wave 4C zero-coupling control/ipc snapshots (from_stats + Prometheus + OTLP)
    {
        const auto codel_s = CodelShedderSnapshot::from_stats(DuckCodelStats{});
        check(codel_s.dropping && codel_s.drop_count == 4u && codel_s.total_shed == 8u &&
                  codel_s.min_sojourn_ns == 7500000u && codel_s.total_lifo_preferred == 5u,
              "CodelShedderSnapshot::from_stats parity");

        const auto hedge_s = HedgeControllerSnapshot::from_stats(DuckHedgeStats{});
        check(hedge_s.primary_recorded == 400u && hedge_s.hedges_allowed == 18u &&
                  hedge_s.hedges_rejected == 3u && hedge_s.tokens_available == 12u,
              "HedgeControllerSnapshot::from_stats parity");

        // Exact Wave 4A sluice::control::{CodelStats,HedgeStats} field-name parity (zero header coupling)
        struct ControlV11CodelStats {
            bool dropping = true;
            uint32_t drop_count = 7u;
            uint32_t last_count = 3u;
            uint64_t min_sojourn_ns = 6100000u;
            uint64_t total_dequeued = 200u;
            uint64_t total_accepted = 180u;
            uint64_t total_shed = 20u;
            uint64_t total_prefer_lifo = 11u;
            uint64_t drop_state_entries = 4u;
            uint64_t drop_state_exits = 3u;
        };
        const auto codel_v11 = CodelShedderSnapshot::from_stats(ControlV11CodelStats{});
        check(codel_v11.dropping && codel_v11.drop_count == 7u && codel_v11.min_sojourn_ns == 6100000u &&
                  codel_v11.total_dequeued == 200u && codel_v11.total_accepted == 180u &&
                  codel_v11.total_shed == 20u && codel_v11.total_lifo_preferred == 11u &&
                  codel_v11.drop_transitions == 4u,
              "ControlV11CodelStats exact field parity");

        struct ControlV11HedgeStats {
            uint64_t primary_recorded = 1000u;
            uint64_t hedges_allowed_budget = 35u;
            uint64_t hedges_allowed_floor = 6u;
            uint64_t hedges_rejected = 9u;
            uint64_t current_tokens = 24u;
            uint64_t hedge_delay_ns = 10000000u;
            uint32_t max_hedges_per_req = 1u;
        };
        const auto hedge_v11 = HedgeControllerSnapshot::from_stats(ControlV11HedgeStats{});
        check(hedge_v11.primary_recorded == 1000u && hedge_v11.hedges_allowed == 41u &&
                  hedge_v11.hedges_rejected == 9u && hedge_v11.tokens_available == 24u,
              "ControlV11HedgeStats exact field parity");

        const auto ipc_s = IpcRingSnapshot::from_stats(DuckIpcRingStats{});
        check(ipc_s.data_capacity == 65536u && ipc_s.used_bytes == 2048u &&
                  ipc_s.frames_committed == 32u && ipc_s.bytes_consumed == 1920u &&
                  !ipc_s.producer_closed && !ipc_s.consumer_closed,
              "IpcRingSnapshot::from_stats parity");

        TelemetrySnapshot w4_snap;
        w4_snap.add_codel_shedder("ingress_a", DuckCodelStats{});
        w4_snap.add_codel_shedder("ingress_b", codel_s);
        w4_snap.add_hedge_controller("rpc_a", DuckHedgeStats{});
        w4_snap.add_hedge_controller("rpc_b", hedge_s);
        w4_snap.add_ipc_ring("shm_req", DuckIpcRingStats{});
        w4_snap.add_ipc_ring("shm_resp", ipc_s);

        const std::string w4_prom = format_prometheus(w4_snap);
        check(count_occurrences(w4_prom, "# HELP sluice_control_codel_shed_total ") == 1u,
              "single # HELP for codel shed_total");
        check(count_occurrences(w4_prom, "# HELP sluice_control_hedge_allowed_total ") == 1u,
              "single # HELP for hedge allowed_total");
        check(count_occurrences(w4_prom, "# HELP sluice_ipc_ring_frames_committed_total ") == 1u,
              "single # HELP for ipc ring frames_committed_total");
        check(w4_prom.find("sluice_control_codel_shed_total{shedder=\"ingress_b\"} 8") != std::string::npos,
              "codel shed sample present");
        check(w4_prom.find("sluice_control_hedge_allowed_total{hedge=\"rpc_b\"} 18") != std::string::npos,
              "hedge allowed sample present");
        check(w4_prom.find("sluice_ipc_ring_used_bytes{ring=\"shm_resp\"} 2048") != std::string::npos,
              "ipc ring used_bytes sample present");

        const std::string w4_json = format_otlp_metrics_json(w4_snap);
        check(w4_json.find("sluice.control.codel.shed") != std::string::npos,
              "OTLP JSON codel.shed");
        check(w4_json.find("sluice.control.hedge.allowed") != std::string::npos,
              "OTLP JSON hedge.allowed");
        check(w4_json.find("sluice.ipc.ring.frames_committed") != std::string::npos,
              "OTLP JSON ipc.ring.frames_committed");

        const std::string w4_pb = encode_otlp_metrics_protobuf(w4_snap);
        check(w4_pb.find("sluice.control.codel.dropping") != std::string::npos,
              "OTLP protobuf codel.dropping");
        check(w4_pb.find("sluice.control.hedge.primary_recorded") != std::string::npos,
              "OTLP protobuf hedge.primary_recorded");
        check(w4_pb.find("sluice.ipc.ring.bytes_consumed") != std::string::npos,
              "OTLP protobuf ipc.ring.bytes_consumed");
    }

#if defined(SLUICE_TELEMETRY_TEST_HAS_IPC)
    {
        sluice::ipc::IpcStats real_ipc{};
        real_ipc.data_capacity = 32768u;
        real_ipc.used_bytes = 512u;
        real_ipc.frames_committed = 10u;
        real_ipc.bytes_committed = 1024u;
        real_ipc.frames_consumed = 8u;
        real_ipc.bytes_consumed = 512u;
        real_ipc.epoch = 2u;
        real_ipc.producer_closed = true;
        const IpcRingSnapshot is = IpcRingSnapshot::from_stats(real_ipc);
        check(is.data_capacity == 32768u && is.used_bytes == 512u &&
                  is.frames_committed == 10u && is.frames_consumed == 8u &&
                  is.epoch == 2u && is.producer_closed && !is.consumer_closed,
              "real sluice::ipc::IpcStats SFINAE parity");
    }
#endif

    // v1.5.0: 5 additional v1.3/v1.4 primitives (WeightedFairQuota, TenantConcurrencyQuota,
    // PriorityLoadShedder, CommitterIngress, ShmSlabPool) Prometheus + OTLP export parity.
    {
        struct DuckFairQuotaStats {
            uint64_t total_units_per_sec = 10000u;
            uint64_t shared_burst_units = 2000u;
            uint32_t registered_tenants = 4u;
            bool work_conserving = true;
            uint64_t total_acquired_units = 50000u;
            uint64_t total_borrowed_units = 1200u;
            uint64_t total_rejected_requests = 9u;
        };
        struct DuckTenantQuotaStats {
            bool registered = true;
            uint64_t max_inflight = 64u;
            uint64_t max_bytes = 1048576u;
            uint64_t current_inflight = 12u;
            uint64_t current_bytes = 65536u;
            uint64_t rejected_requests = 3u;
        };
        struct DuckPriorityShedderStats {
            uint64_t total_dequeued = 500u;
            uint64_t total_accepted = 470u;
            uint64_t total_shed = 30u;
            uint64_t total_prefer_lifo = 15u;
            std::array<uint64_t, 8> shed_by_level{0u, 1u, 2u, 3u, 4u, 5u, 6u, 9u};
        };
        struct DuckCommitterIngressDecision {
            uint32_t slow_budget_scale_permille = 400u;
            uint64_t recommended_fast_reserve_bytes = 262144u;
            bool hol_stalled = true;
            uint64_t stall_ns = 75000000u;
            uint32_t window_occupancy_permille = 850u;
        };
        struct DuckShmSlabStats {
            uint32_t pool_id = 7u;
            uint32_t slot_bytes = 65536u;
            uint32_t slot_count = 32u;
            uint32_t active_slots = 5u;
            uint64_t epoch = 3u;
            uint64_t alloc_count = 100u;
            uint64_t release_count = 93u;
            uint64_t reclaim_count = 2u;
        };

        TelemetrySnapshot v15_snap;
        v15_snap.add_weighted_fair_quota("wfq_a", DuckFairQuotaStats{});
        v15_snap.add_weighted_fair_quota("wfq_b", WeightedFairQuotaSnapshot::from_stats(DuckFairQuotaStats{}));
        v15_snap.add_tenant_concurrency_quota("tenant_a", DuckTenantQuotaStats{});
        v15_snap.add_tenant_concurrency_quota("tenant_b", TenantConcurrencyQuotaSnapshot::from_stats(DuckTenantQuotaStats{}));
        v15_snap.add_priority_load_shedder("pshed_a", DuckPriorityShedderStats{});
        v15_snap.add_priority_load_shedder("pshed_b", PriorityLoadShedderSnapshot::from_stats(DuckPriorityShedderStats{}));
        v15_snap.add_committer_ingress("comm_a", DuckCommitterIngressDecision{});
        v15_snap.add_committer_ingress("comm_b", CommitterIngressSnapshot::from_stats(DuckCommitterIngressDecision{}));
        v15_snap.add_shm_slab_pool("slab_a", DuckShmSlabStats{});
        v15_snap.add_shm_slab_pool("slab_b", ShmSlabPoolSnapshot::from_stats(DuckShmSlabStats{}));

        const std::string v15_prom = format_prometheus(v15_snap);
        check(count_occurrences(v15_prom, "# HELP sluice_fair_quota_acquired_units_total ") == 1u,
              "single # HELP for fair_quota acquired_units_total");
        check(count_occurrences(v15_prom, "# HELP sluice_tenant_quota_current_inflight ") == 1u,
              "single # HELP for tenant_quota current_inflight");
        check(count_occurrences(v15_prom, "# HELP sluice_priority_shedder_shed_by_level_total ") == 1u,
              "single # HELP for priority_shedder shed_by_level_total");
        check(count_occurrences(v15_prom, "# HELP sluice_committer_ingress_hol_stalled ") == 1u,
              "single # HELP for committer_ingress hol_stalled");
        check(count_occurrences(v15_prom, "# HELP sluice_shm_slab_reclaim_total ") == 1u,
              "single # HELP for shm_slab reclaim_total");
        check(v15_prom.find("sluice_fair_quota_borrowed_units_total{quota=\"wfq_a\"} 1200") != std::string::npos,
              "fair_quota borrowed sample present");
        check(v15_prom.find("sluice_tenant_quota_current_bytes{tenant=\"tenant_a\"} 65536") != std::string::npos,
              "tenant_quota current_bytes sample present");
        check(v15_prom.find("sluice_priority_shedder_shed_by_level_total{shedder=\"pshed_a\",level=\"7\"} 9") != std::string::npos,
              "priority_shedder shed_by_level level=7 sample present");
        check(v15_prom.find("sluice_committer_ingress_slow_budget_scale_permille{committer=\"comm_a\"} 400") != std::string::npos,
              "committer_ingress slow_budget_scale_permille sample present");
        check(v15_prom.find("sluice_shm_slab_active_slots{slab=\"slab_a\"} 5") != std::string::npos,
              "shm_slab active_slots sample present");

        const std::string v15_json = format_otlp_metrics_json(v15_snap);
        check(v15_json.find("sluice.fair_quota.acquired_units") != std::string::npos,
              "OTLP JSON fair_quota.acquired_units");
        check(v15_json.find("sluice.tenant_quota.current_inflight") != std::string::npos,
              "OTLP JSON tenant_quota.current_inflight");
        check(v15_json.find("sluice.priority_shedder.shed_by_level") != std::string::npos,
              "OTLP JSON priority_shedder.shed_by_level");
        check(v15_json.find("sluice.committer_ingress.hol_stalled") != std::string::npos,
              "OTLP JSON committer_ingress.hol_stalled");
        check(v15_json.find("sluice.shm_slab.reclaims") != std::string::npos,
              "OTLP JSON shm_slab.reclaims");

        const std::string v15_pb = encode_otlp_metrics_protobuf(v15_snap);
        check(v15_pb.find("sluice.fair_quota.total_units_per_sec") != std::string::npos,
              "OTLP protobuf fair_quota.total_units_per_sec");
        check(v15_pb.find("sluice.tenant_quota.rejected_requests") != std::string::npos,
              "OTLP protobuf tenant_quota.rejected_requests");
        check(v15_pb.find("sluice.priority_shedder.prefer_lifo") != std::string::npos,
              "OTLP protobuf priority_shedder.prefer_lifo");
        check(v15_pb.find("sluice.committer_ingress.stall_ns") != std::string::npos,
              "OTLP protobuf committer_ingress.stall_ns");
        check(v15_pb.find("sluice.shm_slab.allocs") != std::string::npos,
              "OTLP protobuf shm_slab.allocs");
    }

    // v1.6.0: TaskGroupSnapshot end-to-end wiring (to_task_group_snapshot, from_stats,
    // slc_group_stats_t duck typing, TelemetrySnapshot::add_task_group, Prometheus + OTLP).
    {
        struct DuckTaskGroupStats {
            uint32_t group_id = 42u;
            uint32_t active_tasks = 6u;
            uint64_t completed_tasks = 128u;
            uint64_t cancelled_tasks = 4u;
            bool cancelled = true;
            bool has_error = false;
        };

        const TaskGroupSnapshot tg_duck = to_task_group_snapshot(DuckTaskGroupStats{});
        check(tg_duck.group_id == 42u && tg_duck.active_tasks == 6u &&
                  tg_duck.completed_tasks == 128u && tg_duck.cancelled_tasks == 4u &&
                  tg_duck.cancelled && !tg_duck.has_error,
              "to_task_group_snapshot duck struct parity");

        const TaskGroupSnapshot tg_pass = TaskGroupSnapshot::from_stats(tg_duck);
        check(tg_pass.group_id == 42u && tg_pass.active_tasks == 6u &&
                  tg_pass.completed_tasks == 128u && tg_pass.cancelled_tasks == 4u &&
                  tg_pass.cancelled && !tg_pass.has_error,
              "TaskGroupSnapshot::from_stats direct pass-through");

        slc_group_stats_t core_gs{};
        core_gs.struct_size = sizeof(slc_group_stats_t);
        core_gs.abi_version = SLC_GROUP_STATS_ABI_VERSION;
        core_gs.cancel_active = 1u;
        core_gs.has_task_err = 1u;
        core_gs.active_tickets = 9u;
        core_gs.completed_tasks = 250u;
        core_gs.skipped_cancelled_tasks = 11u;
        const TaskGroupSnapshot tg_core = TaskGroupSnapshot::from_stats(core_gs);
        check(tg_core.group_id == 0u && tg_core.active_tasks == 9u &&
                  tg_core.completed_tasks == 250u && tg_core.cancelled_tasks == 11u &&
                  tg_core.cancelled && tg_core.has_error,
              "TaskGroupSnapshot::from_stats slc_group_stats_t parity");

        slc_group_stats_t sat_gs{};
        sat_gs.active_tickets = static_cast<uint64_t>((std::numeric_limits<uint32_t>::max)()) + 100u;
        const TaskGroupSnapshot tg_sat = to_task_group_snapshot(sat_gs);
        check(tg_sat.active_tasks == (std::numeric_limits<uint32_t>::max)(),
              "to_task_group_snapshot saturates active_tickets > UINT32_MAX");

        TelemetrySnapshot tg_snap;
        tg_snap.add_task_group("batch_a", core_gs);
        tg_snap.add_task_group("batch_b", tg_duck);

        const std::string tg_prom = format_prometheus(tg_snap);
        check(count_occurrences(tg_prom, "# HELP sluice_task_group_active_tasks ") == 1u,
              "single # HELP for task_group active_tasks");
        check(count_occurrences(tg_prom, "# TYPE sluice_task_group_active_tasks gauge") == 1u,
              "single # TYPE for task_group active_tasks");
        check(count_occurrences(tg_prom, "# HELP sluice_task_group_completed_tasks_total ") == 1u,
              "single # HELP for task_group completed_tasks_total");
        check(count_occurrences(tg_prom, "# TYPE sluice_task_group_completed_tasks_total counter") == 1u,
              "single # TYPE for task_group completed_tasks_total");
        check(count_occurrences(tg_prom, "# HELP sluice_task_group_cancelled_tasks_total ") == 1u,
              "single # HELP for task_group cancelled_tasks_total");
        check(count_occurrences(tg_prom, "# HELP sluice_task_group_cancelled ") == 1u,
              "single # HELP for task_group cancelled");
        check(count_occurrences(tg_prom, "# HELP sluice_task_group_has_error ") == 1u,
              "single # HELP for task_group has_error");
        check(tg_prom.find("sluice_task_group_active_tasks{group=\"batch_a\"} 9") != std::string::npos,
              "task_group active_tasks batch_a sample present");
        check(tg_prom.find("sluice_task_group_completed_tasks_total{group=\"batch_a\"} 250") != std::string::npos,
              "task_group completed_tasks_total batch_a sample present");
        check(tg_prom.find("sluice_task_group_cancelled_tasks_total{group=\"batch_a\"} 11") != std::string::npos,
              "task_group cancelled_tasks_total batch_a sample present");
        check(tg_prom.find("sluice_task_group_cancelled{group=\"batch_a\"} 1") != std::string::npos,
              "task_group cancelled batch_a sample present");
        check(tg_prom.find("sluice_task_group_has_error{group=\"batch_a\"} 1") != std::string::npos,
              "task_group has_error batch_a sample present");
        check(tg_prom.find("sluice_task_group_has_error{group=\"batch_b\"} 0") != std::string::npos,
              "task_group has_error batch_b sample present");

        const std::string tg_json = format_otlp_metrics_json(tg_snap);
        check(tg_json.find("sluice.task_group.active_tasks") != std::string::npos,
              "OTLP JSON task_group.active_tasks");
        check(tg_json.find("sluice.task_group.completed_tasks") != std::string::npos,
              "OTLP JSON task_group.completed_tasks");
        check(tg_json.find("sluice.task_group.cancelled_tasks") != std::string::npos,
              "OTLP JSON task_group.cancelled_tasks");
        check(tg_json.find("sluice.task_group.cancelled") != std::string::npos,
              "OTLP JSON task_group.cancelled");
        check(tg_json.find("sluice.task_group.has_error") != std::string::npos,
              "OTLP JSON task_group.has_error");

        const std::string tg_pb = encode_otlp_metrics_protobuf(tg_snap);
        check(tg_pb.find("sluice.task_group.active_tasks") != std::string::npos,
              "OTLP protobuf task_group.active_tasks");
        check(tg_pb.find("sluice.task_group.completed_tasks") != std::string::npos,
              "OTLP protobuf task_group.completed_tasks");
        check(tg_pb.find("sluice.task_group.cancelled_tasks") != std::string::npos,
              "OTLP protobuf task_group.cancelled_tasks");
        check(tg_pb.find("sluice.task_group.cancelled") != std::string::npos,
              "OTLP protobuf task_group.cancelled");
        check(tg_pb.find("sluice.task_group.has_error") != std::string::npos,
              "OTLP protobuf task_group.has_error");
    }

    std::printf("PASS: test_telemetry_module_snapshots (prom=%zuB, otlp_json=%zuB, otlp_pb=%zuB, pf=%zuB)\n",
                prom.size(), otlp_json.size(), otlp_pb.size(), batch_pf.size());
    return 0;
}
