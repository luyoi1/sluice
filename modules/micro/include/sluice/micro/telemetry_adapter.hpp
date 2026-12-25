#ifndef SLUICE_MICRO_TELEMETRY_ADAPTER_HPP
#define SLUICE_MICRO_TELEMETRY_ADAPTER_HPP

// Zero-coupling Telemetry snapshot adapter for Sluice::micro (MicroLatencyHist & MicroPoolStats).
// Preserves zero CMake link dependency between Sluice::micro and Sluice::telemetry:
//   - Exports MicroLatencyHist to Core `slc_latency_hist_t` (exact 24 log2 buckets)
//   - Exports POD `MicroLatencySnapshot` (p50/p95/p99/p999 + raw buckets)
//   - Duck-typed `fill_telemetry_micro_pool_snapshot()` / `export_micro_latency_to_hdr()` for
//     Sluice::telemetry::MicroPoolSnapshot and Sluice::telemetry::HdrHistogram without
//     including any <sluice/telemetry/...> header.

#include <sluice/micro/bridge.hpp>
#include <sluice/micro/micro_pool.hpp>
#include <sluice/sluice_c.h>

#include <cstddef>
#include <cstdint>

namespace sluice {
namespace micro {

struct MicroLatencySnapshot {
    uint64_t total_count = 0u;
    uint64_t p50_ns = 0u;
    uint64_t p95_ns = 0u;
    uint64_t p99_ns = 0u;
    uint64_t p999_ns = 0u;
    uint64_t buckets[SLC_LATENCY_BUCKETS]{};
};

namespace detail {

[[nodiscard]] inline std::size_t core_us_bucket_index(uint64_t us) noexcept {
    if (us == 0u) {
        return 0u;
    }
    std::size_t bit = 0u;
    uint64_t v = us;
    while (v > 1u) {
        v >>= 1u;
        ++bit;
    }
    const std::size_t idx = bit + 1u;
    return (idx < SLC_LATENCY_BUCKETS) ? idx : (SLC_LATENCY_BUCKETS - 1u);
}

[[nodiscard]] inline uint64_t sat_add_u64(uint64_t a, uint64_t b) noexcept {
    constexpr uint64_t kMax = ~uint64_t{0u};
    return (b > kMax - a) ? kMax : (a + b);
}

[[nodiscard]] inline uint64_t sat_mul_u64(uint64_t a, uint64_t b) noexcept {
    constexpr uint64_t kMax = ~uint64_t{0u};
    if (a == 0u || b == 0u) {
        return 0u;
    }
    return (a > kMax / b) ? kMax : (a * b);
}

} // namespace detail

// Zero-alloc conversion from MicroLatencyHist (nanosecond log2 buckets) to Core C99
// `slc_latency_hist_t` (microsecond log2 buckets: bucket 0 = [0,1) us, bucket k = [2^(k-1), 2^k) us),
// consumable directly by Sluice::telemetry OTLP / Prometheus / pftrace writers.
[[nodiscard]] inline slc_latency_hist_t to_slc_latency_hist(const MicroLatencyHist& hist) noexcept {
    slc_latency_hist_t out{};
    out.struct_size = static_cast<uint32_t>(sizeof(out));
    out.abi_version = SLC_LATENCY_HIST_ABI_VERSION;
    out.total_samples = hist.total_count();
    for (std::size_t i = 0u; i < MicroLatencyHist::kBuckets; ++i) {
        const uint64_t cnt = hist.bucket_count(i);
        if (cnt == 0u) {
            continue;
        }
        const uint64_t hi = MicroLatencyHist::bucket_upper_ns(i);
        const uint64_t mid_ns = (i == 0u) ? (hi >> 1) : ((hi >> 1) + (hi >> 2));
        const uint64_t mid_us = mid_ns / 1000u;
        const std::size_t core_idx = detail::core_us_bucket_index(mid_us);
        out.buckets[core_idx] = detail::sat_add_u64(out.buckets[core_idx], cnt);
        out.sum_us = detail::sat_add_u64(out.sum_us, detail::sat_mul_u64(cnt, mid_us));
        if (mid_us > out.max_us) {
            out.max_us = mid_us;
        }
    }
    return out;
}

[[nodiscard]] inline MicroLatencySnapshot snapshot_micro_latency(
    const MicroLatencyHist& hist) noexcept {
    MicroLatencySnapshot snap{};
    snap.total_count = hist.total_count();
    snap.p50_ns = hist.percentile_upper_ns(0.50);
    snap.p95_ns = hist.percentile_upper_ns(0.95);
    snap.p99_ns = hist.percentile_upper_ns(0.99);
    snap.p999_ns = hist.percentile_upper_ns(0.999);
    for (std::size_t i = 0u; i < MicroLatencyHist::kBuckets; ++i) {
        snap.buckets[i] = hist.bucket_count(i);
    }
    return snap;
}

// Duck-typed adapter populating `sluice::telemetry::MicroPoolSnapshot` (or any matching POD)
// with zero header/link dependency on Sluice::telemetry.
template <typename TelemetryMicroPoolSnapshotLike>
inline void fill_telemetry_micro_pool_snapshot(
    const MicroPoolStats& st, TelemetryMicroPoolSnapshotLike& dst) noexcept {
    dst.worker_count = st.worker_count;
    dst.deque_capacity = st.deque_capacity;
    dst.inbox_capacity = st.inbox_capacity;
    dst.parked_workers = st.parked_workers;
    dst.active_searchers = st.active_searchers;
    dst.closing = st.closing;
    dst.tasks_executed = st.tasks_executed;
    dst.steals_succeeded = st.steals_succeeded;
    dst.lifo_hits = st.lifo_hits;
    dst.parks = st.parks;
    dst.wakeups = st.wakeups;
    dst.tasks_pushed = st.tasks_pushed;
    dst.batch_posts = st.batch_posts;
    dst.post_overloaded = st.post_overloaded;
    dst.external_help_executed = st.external_help_executed;
}

// Duck-typed export of MicroLatencyHist buckets into `sluice::telemetry::HdrHistogram`
// (approximates each bucket's samples at bucket midpoint ns).
template <typename HdrHistogramLike>
inline void export_micro_latency_to_hdr(
    const MicroLatencyHist& hist, HdrHistogramLike& hdr) noexcept {
    for (std::size_t i = 0u; i < MicroLatencyHist::kBuckets; ++i) {
        const uint64_t cnt = hist.bucket_count(i);
        if (cnt == 0u) {
            continue;
        }
        const uint64_t hi = MicroLatencyHist::bucket_upper_ns(i);
        const uint64_t mid = (i == 0u) ? (hi >> 1) : ((hi >> 1) + (hi >> 2));
        hdr.record_n(mid, cnt);
    }
}

} // namespace micro
} // namespace sluice

#endif // SLUICE_MICRO_TELEMETRY_ADAPTER_HPP
