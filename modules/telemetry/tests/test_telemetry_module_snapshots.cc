#include <sluice/telemetry.hpp>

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

    // 2. Full v0.12 POD snapshots + multi-instance Prometheus single-header invariant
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

    TelemetrySnapshot snap;
    snap.add_micro_pool("compute_a", LegacyMicroStats{});
    snap.add_micro_pool("compute_b", ms_full);
    snap.add_sharded_byte_cache("scratch_a", LegacyCacheStats{});
    snap.add_sharded_byte_cache("scratch_b", cs_full);
    snap.add_net_loop("edge_a", MinimalNetStats{});
    snap.add_net_loop("edge_b", ns_full);

    const std::string prom = format_prometheus(snap);
    check(count_occurrences(prom, "# HELP sluice_micro_pool_tasks_executed_total ") == 1u,
          "single # HELP for micro pool tasks_executed");
    check(count_occurrences(prom, "# TYPE sluice_micro_pool_tasks_executed_total counter") == 1u,
          "single # TYPE for micro pool tasks_executed");
    check(count_occurrences(prom, "# HELP sluice_byte_cache_backing_bytes ") == 1u,
          "single # HELP for byte cache backing_bytes");
    check(count_occurrences(prom, "# HELP sluice_net_loop_bytes_read_total ") == 1u,
          "single # HELP for net loop bytes_read");
    check(prom.find("pool=\"compute_b\"") != std::string::npos, "compute_b label present");
    check(prom.find("cache=\"scratch_b\"") != std::string::npos, "scratch_b label present");
    check(prom.find("loop=\"edge_b\"") != std::string::npos, "edge_b label present");
    check(prom.find("sluice_net_loop_bytes_written_total{loop=\"edge_b\"} 8192") != std::string::npos,
          "bytes_written sample present");

    // 3. OTLP JSON & Protobuf export
    const std::string otlp_json = format_otlp_metrics_json(snap);
    check(otlp_json.find("sluice.micro_pool.tasks_pushed") != std::string::npos,
          "OTLP JSON micro_pool.tasks_pushed");
    check(otlp_json.find("sluice.byte_cache.backing_bytes") != std::string::npos,
          "OTLP JSON byte_cache.backing_bytes");
    check(otlp_json.find("sluice.net_loop.bytes_read") != std::string::npos,
          "OTLP JSON net_loop.bytes_read");
    const std::string otlp_pb = encode_otlp_metrics_protobuf(snap);
    check(!otlp_pb.empty(), "OTLP protobuf non-empty");
    check(otlp_pb.find("sluice.micro_pool.tasks_executed") != std::string::npos,
          "OTLP protobuf contains micro_pool metric name");

    // 4. Perfetto batch & stream counter tracks via virtual primitive IDs 128..130
    PftraceBuilder pb;
    pb.record_micro_pool_stats(1000u, 1u, ms_full);
    pb.record_sharded_byte_cache_stats(2000u, 1u, cs_full);
    pb.record_net_loop_stats(3000u, 1u, ns_full);
    const std::string batch_pf = pb.build();
    check(!batch_pf.empty(), "PftraceBuilder module stats non-empty");
    check(batch_pf.find("MicroPool") != std::string::npos, "PftraceBuilder contains MicroPool");
    check(batch_pf.find("ShardedByteCache") != std::string::npos, "PftraceBuilder contains ShardedByteCache");
    check(batch_pf.find("NetLoop") != std::string::npos, "PftraceBuilder contains NetLoop");

    PftraceStreamWriter sw;
    sw.record_micro_pool_stats(1000u, 1u, ms_full);
    sw.record_sharded_byte_cache_stats(2000u, 1u, cs_full);
    sw.record_net_loop_stats(3000u, 1u, ns_full);
    const std::string stream_pf = sw.take();
    check(!stream_pf.empty(), "PftraceStreamWriter module stats non-empty");
    check(stream_pf.find("MicroPool") != std::string::npos, "PftraceStreamWriter contains MicroPool");
    check(stream_pf.find("ShardedByteCache") != std::string::npos, "PftraceStreamWriter contains ShardedByteCache");
    check(stream_pf.find("NetLoop") != std::string::npos, "PftraceStreamWriter contains NetLoop");

    std::printf("PASS: test_telemetry_module_snapshots (prom=%zuB, otlp_json=%zuB, otlp_pb=%zuB, pf=%zuB)\n",
                prom.size(), otlp_json.size(), otlp_pb.size(), batch_pf.size());
    return 0;
}
