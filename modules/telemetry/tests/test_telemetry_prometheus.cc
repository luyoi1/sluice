#include <sluice/telemetry/prometheus.hpp>

#include <sluice/sluice_c.h>

#include <cstdint>
#include <cstdio>
#include <cstdlib>
#include <cstring>
#include <string>
#include <vector>

#define SLC_TEL_CHECK(cond)                                                          \
    do {                                                                             \
        if (!(cond)) {                                                               \
            std::fprintf(stderr, "CHECK FAILED (%s:%d): %s\n", __FILE__, __LINE__,   \
                         #cond);                                                     \
            std::abort();                                                            \
        }                                                                            \
    } while (0)

namespace {

std::size_t count_occurrences(const std::string& hay, const std::string& needle) {
    std::size_t count = 0u;
    std::size_t pos = 0u;
    while ((pos = hay.find(needle, pos)) != std::string::npos) {
        ++count;
        pos += needle.size();
    }
    return count;
}

void test_relaxed_snapshot_consistency_fix() {
    slc_latency_hist_t h{};
    h.struct_size = sizeof(h);
    h.abi_version = SLC_LATENCY_HIST_ABI_VERSION;
    // Deliberately make total_samples != sum(buckets) to simulate a relaxed-atomic race.
    h.total_samples = 999u;
    h.sum_us = 12345u;
    h.max_us = 4096u;
    h.buckets[0] = 2u;  // [0, 1)
    h.buckets[5] = 3u;  // [16, 32)
    h.buckets[12] = 5u; // [2048, 4096)
    h.buckets[23] = 1u; // [4194304, +inf)

    const auto ch = sluice::telemetry::normalize_latency_hist(h);
    SLC_TEL_CHECK(ch.effective_count == 11u);
    SLC_TEL_CHECK(ch.cumulative[0] == 2u);
    SLC_TEL_CHECK(ch.cumulative[4] == 2u);
    SLC_TEL_CHECK(ch.cumulative[5] == 5u);
    SLC_TEL_CHECK(ch.cumulative[12] == 10u);
    SLC_TEL_CHECK(ch.cumulative[22] == 10u);
    SLC_TEL_CHECK(ch.cumulative[23] == 11u);
    SLC_TEL_CHECK(ch.cumulative[23] == ch.effective_count);

    sluice::telemetry::PrometheusFormatter f;
    f.write_latency_histogram("sluice_gate_wait_duration_seconds",
                              "Gate wait latency.",
                              "gate", "in\"bound\\line\n1", h);
    const std::string& text = f.str();

    SLC_TEL_CHECK(text.find("# TYPE sluice_gate_wait_duration_seconds histogram\n") != std::string::npos);
    SLC_TEL_CHECK(count_occurrences(text, "sluice_gate_wait_duration_seconds_bucket{") == 24u);
    SLC_TEL_CHECK(text.find("gate=\"in\\\"bound\\\\line\\n1\"") != std::string::npos);
    SLC_TEL_CHECK(text.find(",le=\"0\"} 2\n") != std::string::npos);
    SLC_TEL_CHECK(text.find(",le=\"0.000001\"} 2\n") != std::string::npos);
    SLC_TEL_CHECK(text.find(",le=\"0.000003\"} 2\n") != std::string::npos);
    SLC_TEL_CHECK(text.find(",le=\"4.194303\"} 10\n") != std::string::npos);
    SLC_TEL_CHECK(text.find(",le=\"+Inf\"} 11\n") != std::string::npos);
    SLC_TEL_CHECK(text.find("_count{gate=\"in\\\"bound\\\\line\\n1\"} 11\n") != std::string::npos);
    SLC_TEL_CHECK(text.find("sluice_gate_wait_duration_seconds_max_seconds{") != std::string::npos);
}

void noop_work(uint32_t, void*, void*) noexcept {}

slc_err_t noop_leaf(uint32_t, void*, void*) noexcept { return SLC_OK; }

slc_err_t noop_sink(uint32_t, void*, void*) noexcept { return SLC_OK; }

void test_live_runtime_prometheus() {
    slc_engine_options_t eopts{};
    SLC_TEL_CHECK(slc_engine_options_init(&eopts, sizeof(eopts)) == SLC_OK);
    eopts.compute_threads = 2u;
    eopts.flags = SLC_FLAG_LATENCY_HIST;
    eopts.trace_ring_capacity = 64u;
    eopts.trace_init_mask = SLC_TRACE_MASK_ALL;

    slc_engine_t eng = nullptr;
    SLC_TEL_CHECK(slc_engine_create(&eopts, &eng) == SLC_OK);

    slc_gate_t gate = nullptr;
    SLC_TEL_CHECK(slc_gate_create(eng, 1024, 256, false, &gate) == SLC_OK);

    slc_lane_t lane = nullptr;
    SLC_TEL_CHECK(slc_lane_create(eng, 2u, 1u, nullptr, &lane) == SLC_OK);

    slc_cq_options_t cq_opts{};
    SLC_TEL_CHECK(slc_cq_options_init(&cq_opts, sizeof(cq_opts)) == SLC_OK);
    slc_cq_t cq = nullptr;
    SLC_TEL_CHECK(slc_cq_create(&cq_opts, &cq) == SLC_OK);

    slc_committer_t comm = nullptr;
    SLC_TEL_CHECK(slc_committer_create(eng, 2u, 4u, &noop_sink, nullptr, nullptr, &comm) == SLC_OK);

    // Generate real activity on all primitives
    slc_lease_token_t lease = 0u;
    SLC_TEL_CHECK(slc_gate_acquire_sync(gate, nullptr, 0u, SLC_LANE_FAST, 128, &lease) == SLC_OK);
    SLC_TEL_CHECK(slc_gate_release(gate, lease) == SLC_OK);

    slc_err_t leaf_rc = SLC_OK;
    SLC_TEL_CHECK(slc_lane_run_sync(lane, nullptr, 0u, SLC_LANE_FAST, &noop_leaf, nullptr, &leaf_rc) == SLC_OK);

    slc_cq_node_t node{};
    SLC_TEL_CHECK(slc_cq_node_init(&node, sizeof(node)) == SLC_OK);
    SLC_TEL_CHECK(slc_cq_post(cq, &node, nullptr, 7u, SLC_OK) == SLC_OK);
    slc_cq_event_t ev{};
    uint32_t flags = 0u;
    SLC_TEL_CHECK(slc_cq_drain(cq, &ev, 1u, &flags) == 1u);

    SLC_TEL_CHECK(slc_committer_submit(comm, 0u, nullptr) == SLC_OK);
    SLC_TEL_CHECK(slc_committer_submit(comm, 1u, nullptr) == SLC_OK);
    uint32_t err_ord = 0u;
    slc_err_t err_code = SLC_OK;
    SLC_TEL_CHECK(slc_committer_wait_all(comm, &err_ord, &err_code) == SLC_OK);

    slc_group_t grp = nullptr;
    SLC_TEL_CHECK(slc_group_create(eng, SLC_LANE_FAST, 0u, &grp) == SLC_OK);
    SLC_TEL_CHECK(slc_group_submit(grp, 0u, SLC_PRIO_P1_COMPUTE, nullptr, 0u, &noop_work, nullptr, nullptr) == SLC_OK);
    SLC_TEL_CHECK(slc_group_seal(grp) == SLC_OK);
    SLC_TEL_CHECK(slc_group_wait_sync(grp, nullptr, nullptr) == SLC_OK);
    SLC_TEL_CHECK(slc_group_destroy(grp) == SLC_OK);

    sluice::telemetry::TelemetrySnapshot snap;
    snap.add_engine("main", eng, true, true);
    snap.add_gate("mem", gate, true);
    snap.add_lane("io", lane, true);
    snap.add_cq("main_cq", cq);
    snap.add_committer("egress", comm);

    const std::string text = sluice::telemetry::format_prometheus(snap);

    // Exactly one # TYPE header per metric family
    SLC_TEL_CHECK(count_occurrences(text, "# TYPE sluice_engine_completed_tasks_total counter\n") == 1u);
    SLC_TEL_CHECK(count_occurrences(text, "# TYPE sluice_engine_queue_wait_duration_seconds histogram\n") == 1u);
    SLC_TEL_CHECK(count_occurrences(text, "# TYPE sluice_engine_exec_duration_seconds histogram\n") == 1u);
    SLC_TEL_CHECK(count_occurrences(text, "# TYPE sluice_engine_trace_dropped_events_total counter\n") == 1u);
    SLC_TEL_CHECK(count_occurrences(text, "# TYPE sluice_gate_wait_duration_seconds histogram\n") == 1u);
    SLC_TEL_CHECK(count_occurrences(text, "# TYPE sluice_lane_wait_duration_seconds histogram\n") == 1u);
    SLC_TEL_CHECK(count_occurrences(text, "# TYPE sluice_lane_exec_duration_seconds histogram\n") == 1u);
    SLC_TEL_CHECK(count_occurrences(text, "# TYPE sluice_cq_posted_events_total counter\n") == 1u);
    SLC_TEL_CHECK(count_occurrences(text, "# TYPE sluice_cq_popped_events_total counter\n") == 1u);
    SLC_TEL_CHECK(count_occurrences(text, "# TYPE sluice_committer_done gauge\n") == 1u);

    // Verify 24 buckets per histogram (5 histograms * 24 = 120 bucket lines)
    SLC_TEL_CHECK(count_occurrences(text, "_bucket{") == 120u);
    SLC_TEL_CHECK(text.find("sluice_cq_posted_events_total{cq=\"main_cq\"} 1\n") != std::string::npos);
    SLC_TEL_CHECK(text.find("sluice_cq_popped_events_total{cq=\"main_cq\"} 1\n") != std::string::npos);
    SLC_TEL_CHECK(text.find("sluice_gate_grants_total{gate=\"mem\"} 1\n") != std::string::npos);
    SLC_TEL_CHECK(text.find("sluice_lane_runs_total{lane_name=\"io\"} 1\n") != std::string::npos);

    // Cleanup in strict reverse dependency order
    SLC_TEL_CHECK(slc_committer_destroy(comm) == SLC_OK);
    SLC_TEL_CHECK(slc_cq_close(cq) == SLC_OK);
    SLC_TEL_CHECK(slc_cq_destroy(cq) == SLC_OK);
    SLC_TEL_CHECK(slc_lane_destroy(lane) == SLC_OK);
    SLC_TEL_CHECK(slc_gate_destroy(gate) == SLC_OK);
    SLC_TEL_CHECK(slc_engine_destroy(eng, 5000u) == SLC_OK);
}

} // namespace

int main() {
    test_relaxed_snapshot_consistency_fix();
    test_live_runtime_prometheus();
    std::printf("test_telemetry_prometheus: PASS\n");
    return 0;
}
