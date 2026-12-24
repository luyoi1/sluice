#include <sluice/telemetry/hdr_histogram.hpp>
#include <sluice/telemetry/otlp.hpp>
#include <sluice/telemetry/prometheus.hpp>

#include <algorithm>
#include <cmath>
#include <cstdint>
#include <cstdio>
#include <cstdlib>
#include <cstring>
#include <string>
#include <thread>
#include <type_traits>
#include <vector>

#define SLC_HDR_CHECK(cond)                                                          \
    do {                                                                             \
        if (!(cond)) {                                                               \
            std::fprintf(stderr, "CHECK FAILED (%s:%d): %s\n", __FILE__, __LINE__,   \
                         #cond);                                                     \
            std::abort();                                                            \
        }                                                                            \
    } while (0)

namespace {

using sluice::telemetry::AtomicHdrHistogram;
using sluice::telemetry::HdrHistogram;
using sluice::telemetry::PrometheusFormatter;
using sluice::telemetry::encode_exponential_histogram;

// Static guarantees: inline storage, trivially destructible (zero heap ownership).
static_assert(HdrHistogram<3u, 36u>::kBucketCount == 272u, "default <3,36> has 34*8=272 buckets");
static_assert(sizeof(HdrHistogram<3u, 36u>) <= 2560u, "default <3,36> fits within ~2.2 KiB");
static_assert(HdrHistogram<4u, 36u>::kBucketCount == 528u, "<4,36> has 33*16=528 buckets");
static_assert(sizeof(HdrHistogram<4u, 36u>) <= 4608u, "<4,36> fits within ~4.3 KiB");
static_assert(std::is_trivially_destructible_v<HdrHistogram<3u, 36u>>,
              "HdrHistogram must own zero heap memory");

struct WireField {
    uint32_t field = 0u;
    uint32_t wt = 0u;
    uint64_t varint = 0u;
    uint64_t i64 = 0u;
    std::string bytes;
};

bool read_varint(const uint8_t*& p, const uint8_t* end, uint64_t& out) {
    out = 0u;
    unsigned shift = 0u;
    while (p < end) {
        const uint8_t b = *p++;
        out |= static_cast<uint64_t>(b & 0x7Fu) << shift;
        if ((b & 0x80u) == 0u) return true;
        shift += 7u;
        if (shift >= 70u) return false;
    }
    return false;
}

int32_t zigzag_decode_i32(uint64_t v) noexcept {
    const uint32_t u = static_cast<uint32_t>(v);
    return static_cast<int32_t>((u >> 1u) ^ static_cast<uint32_t>(-static_cast<int32_t>(u & 1u)));
}

std::vector<WireField> decode_all(const std::string& data) {
    std::vector<WireField> fields;
    const uint8_t* p = reinterpret_cast<const uint8_t*>(data.data());
    const uint8_t* end = p + data.size();
    while (p < end) {
        uint64_t tag = 0u;
        SLC_HDR_CHECK(read_varint(p, end, tag));
        WireField wf;
        wf.field = static_cast<uint32_t>(tag >> 3u);
        wf.wt = static_cast<uint32_t>(tag & 0x7u);
        if (wf.wt == 0u) {
            SLC_HDR_CHECK(read_varint(p, end, wf.varint));
        } else if (wf.wt == 1u) {
            SLC_HDR_CHECK(static_cast<std::size_t>(end - p) >= 8u);
            uint64_t v = 0u;
            for (int i = 0; i < 8; ++i) {
                v |= static_cast<uint64_t>(p[i]) << (i * 8);
            }
            wf.i64 = v;
            p += 8u;
        } else if (wf.wt == 2u) {
            uint64_t len = 0u;
            SLC_HDR_CHECK(read_varint(p, end, len));
            SLC_HDR_CHECK(static_cast<std::size_t>(end - p) >= len);
            wf.bytes.assign(reinterpret_cast<const char*>(p), static_cast<std::size_t>(len));
            p += len;
        } else {
            std::abort();
        }
        fields.push_back(std::move(wf));
    }
    SLC_HDR_CHECK(p == end);
    return fields;
}

double bits_to_double(uint64_t bits) noexcept {
    double d = 0.0;
    std::memcpy(&d, &bits, sizeof(d));
    return d;
}

void test_bucket_geometry_and_boundaries() {
    using H3 = HdrHistogram<3u, 36u>;

    // Empty histogram invariants
    H3 empty;
    SLC_HDR_CHECK(empty.count() == 0u);
    SLC_HDR_CHECK(empty.sum() == 0u);
    SLC_HDR_CHECK(empty.min_value() == 0u);
    SLC_HDR_CHECK(empty.max_value() == 0u);
    SLC_HDR_CHECK(empty.p50() == 0u && empty.p99() == 0u);

    // Exact buckets [0..15] for SubBucketBits=3
    for (uint64_t v = 0u; v < 16u; ++v) {
        const std::size_t idx = H3::bucket_index(v);
        SLC_HDR_CHECK(idx == static_cast<std::size_t>(v));
        SLC_HDR_CHECK(H3::bucket_lower_bound(idx) == v);
        SLC_HDR_CHECK(H3::bucket_upper_bound(idx) == v);
        SLC_HDR_CHECK(H3::bucket_midpoint(idx) == v);
    }

    // Contiguous, strictly monotonic bucket bounds across all 272 buckets
    for (std::size_t i = 0u; i < H3::kBucketCount; ++i) {
        const uint64_t lo = H3::bucket_lower_bound(i);
        const uint64_t hi = H3::bucket_upper_bound(i);
        const uint64_t mid = H3::bucket_midpoint(i);
        SLC_HDR_CHECK(lo <= mid && mid <= hi);
        SLC_HDR_CHECK(H3::bucket_index(lo) == i);
        SLC_HDR_CHECK(H3::bucket_index(hi) == i);
        if (i + 1u < H3::kBucketCount) {
            SLC_HDR_CHECK(hi + 1u == H3::bucket_lower_bound(i + 1u));
        }
    }
    SLC_HDR_CHECK(H3::bucket_upper_bound(H3::kBucketCount - 1u) == H3::kMaxTrackableValue);

    // Overflow clamping without UB
    H3 h;
    const uint64_t over = (uint64_t{1u} << 36u) + 123456u;
    h.record(over);
    SLC_HDR_CHECK(h.count() == 1u);
    SLC_HDR_CHECK(h.bucket_count(H3::kBucketCount - 1u) == 1u);
    SLC_HDR_CHECK(h.min_value() == over);
    SLC_HDR_CHECK(h.max_value() == over);
    SLC_HDR_CHECK(h.sum() == over);
}

void test_percentile_error_bounds() {
    // Deterministic multi-scale workload (100 ns .. 500 ms)
    std::vector<uint64_t> samples;
    samples.reserve(10000u);
    uint64_t rng = 0x9E3779B97F4A7C15ULL;
    auto next_u64 = [&]() -> uint64_t {
        rng += 0x9E3779B97F4A7C15ULL;
        uint64_t z = rng;
        z = (z ^ (z >> 30u)) * 0xBF58476D1CE4E5B9ULL;
        z = (z ^ (z >> 27u)) * 0x94D049BB133111EBULL;
        return z ^ (z >> 31u);
    };

    HdrHistogram<3u, 36u> h3;
    HdrHistogram<4u, 36u> h4;
    for (std::size_t i = 0u; i < 10000u; ++i) {
        uint64_t v = 0u;
        if (i < 8000u) {
            v = 1000u + (next_u64() % 99000u); // 1 us .. 100 us
        } else if (i < 9800u) {
            v = 100000u + (next_u64() % 9900000u); // 100 us .. 10 ms
        } else {
            v = 10000000u + (next_u64() % 490000000u); // 10 ms .. 500 ms
        }
        samples.push_back(v);
        h3.record(v);
        h4.record(v);
    }

    std::sort(samples.begin(), samples.end());
    auto exact_q = [&](double q) -> uint64_t {
        std::size_t idx = static_cast<std::size_t>(std::ceil(q * static_cast<double>(samples.size())));
        if (idx == 0u) idx = 1u;
        if (idx > samples.size()) idx = samples.size();
        return samples[idx - 1u];
    };

    const double qs[] = {0.50, 0.90, 0.95, 0.99, 0.999};
    for (double q : qs) {
        const double ex = static_cast<double>(exact_q(q));
        const double e3 = static_cast<double>(h3.percentile(q));
        const double e4 = static_cast<double>(h4.percentile(q));
        const double rel3 = std::fabs(e3 - ex) / ex;
        const double rel4 = std::fabs(e4 - ex) / ex;
        SLC_HDR_CHECK(rel3 <= 0.0625 + 1e-9);
        SLC_HDR_CHECK(rel4 <= 0.03125 + 1e-9);
    }

    SLC_HDR_CHECK(h3.p50() == h3.percentile(0.50));
    SLC_HDR_CHECK(h3.p90() == h3.percentile(0.90));
    SLC_HDR_CHECK(h3.p95() == h3.percentile(0.95));
    SLC_HDR_CHECK(h3.p99() == h3.percentile(0.99));
    SLC_HDR_CHECK(h3.p999() == h3.percentile(0.999));
    SLC_HDR_CHECK(h3.min_value() == samples.front());
    SLC_HDR_CHECK(h3.max_value() == samples.back());
}

void test_merge_diff_reset() {
    HdrHistogram<3u, 36u> a;
    HdrHistogram<3u, 36u> b;
    a.record(100u);
    a.record(500u);
    a.record_n(2000u, 3u);

    b.record(50u);
    b.record(10000u);

    HdrHistogram<3u, 36u> merged = a;
    merged.merge(b);
    SLC_HDR_CHECK(merged.count() == 7u);
    SLC_HDR_CHECK(merged.min_value() == 50u);
    SLC_HDR_CHECK(merged.max_value() == 10000u);
    SLC_HDR_CHECK(merged.sum() == (100u + 500u + 6000u + 50u + 10000u));

    const auto delta = merged.diff(a);
    SLC_HDR_CHECK(delta.count() == 2u);
    SLC_HDR_CHECK(delta.sum() == 10050u);
    SLC_HDR_CHECK(delta.bucket_count(HdrHistogram<3u, 36u>::bucket_index(50u)) == 1u);
    SLC_HDR_CHECK(delta.bucket_count(HdrHistogram<3u, 36u>::bucket_index(10000u)) == 1u);

    merged.reset();
    SLC_HDR_CHECK(merged.count() == 0u && merged.sum() == 0u && merged.min_value() == 0u);
}

void test_atomic_concurrent_writes() {
    AtomicHdrHistogram<3u, 36u> ah;
    constexpr int kThreads = 4;
    constexpr uint64_t kPerThread = 25000u;

    std::vector<std::thread> threads;
    threads.reserve(static_cast<std::size_t>(kThreads));
    for (int t = 0; t < kThreads; ++t) {
        threads.emplace_back([&, t]() {
            const uint64_t base = static_cast<uint64_t>(t + 1) * 1000u;
            for (uint64_t i = 0u; i < kPerThread; ++i) {
                ah.record(base + (i % 4096u));
            }
        });
    }
    for (auto& th : threads) {
        th.join();
    }

    const auto snap = ah.snapshot();
    SLC_HDR_CHECK(ah.count() == static_cast<uint64_t>(kThreads) * kPerThread);
    SLC_HDR_CHECK(snap.count() == static_cast<uint64_t>(kThreads) * kPerThread);
    SLC_HDR_CHECK(snap.min_value() == 1000u);
    SLC_HDR_CHECK(snap.max_value() == 4000u + 4095u);
    SLC_HDR_CHECK(snap.sum() == ah.sum());
    SLC_HDR_CHECK(snap.p50() >= 1000u && snap.p99() <= 8095u);
}

void test_prometheus_and_otlp_exponential_export() {
    HdrHistogram<3u, 36u> h;
    h.record(0u);
    h.record(0u);
    h.record(1u);
    h.record(1500u);
    h.record(250000u);
    h.record(5000000u);

    // 1. Prometheus export
    PrometheusFormatter pf;
    pf.write_hdr_histogram("sluice_rpc_latency_seconds",
                           "RPC latency via HdrHistogram.",
                           {{"service", "gateway"}},
                           h,
                           true,
                           true);
    const std::string& ptxt = pf.str();
    SLC_HDR_CHECK(ptxt.find("# TYPE sluice_rpc_latency_seconds histogram\n") != std::string::npos);
    SLC_HDR_CHECK(ptxt.find("sluice_rpc_latency_seconds_bucket{service=\"gateway\",le=\"+Inf\"} 6\n") !=
                  std::string::npos);
    SLC_HDR_CHECK(ptxt.find("sluice_rpc_latency_seconds_count{service=\"gateway\"} 6\n") !=
                  std::string::npos);
    SLC_HDR_CHECK(ptxt.find("sluice_rpc_latency_seconds_sum{service=\"gateway\"} ") !=
                  std::string::npos);
    SLC_HDR_CHECK(ptxt.find("sluice_rpc_latency_seconds_max_seconds{service=\"gateway\"} ") !=
                  std::string::npos);

    // 2. OTLP ExponentialHistogram protobuf wire export
    const std::string pb = encode_exponential_histogram(
        "sluice.rpc.latency",
        "RPC latency via HdrHistogram.",
        h,
        {{"service", "gateway"}},
        "ns",
        "sluice-test",
        1000ULL,
        2000ULL);
    SLC_HDR_CHECK(!pb.empty());

    const auto req = decode_all(pb);
    SLC_HDR_CHECK(req.size() == 1u && req[0].field == 1u);
    const auto rm = decode_all(req[0].bytes);
    std::string sm_bytes;
    for (const auto& f : rm) {
        if (f.field == 2u) sm_bytes = f.bytes;
    }
    SLC_HDR_CHECK(!sm_bytes.empty());

    const auto sm = decode_all(sm_bytes);
    std::string metric_bytes;
    for (const auto& f : sm) {
        if (f.field == 2u) metric_bytes = f.bytes;
    }
    SLC_HDR_CHECK(!metric_bytes.empty());

    const auto m = decode_all(metric_bytes);
    std::string mname;
    std::string eh_bytes;
    for (const auto& f : m) {
        if (f.field == 1u) mname = f.bytes;
        if (f.field == 10u) eh_bytes = f.bytes; // Metric.exponential_histogram = 10
    }
    SLC_HDR_CHECK(mname == "sluice.rpc.latency");
    SLC_HDR_CHECK(!eh_bytes.empty());

    const auto eh = decode_all(eh_bytes);
    std::string dp_bytes;
    uint64_t temporality = 0u;
    for (const auto& f : eh) {
        if (f.field == 1u) dp_bytes = f.bytes;
        if (f.field == 2u) temporality = f.varint;
    }
    SLC_HDR_CHECK(temporality == 2u); // CUMULATIVE
    SLC_HDR_CHECK(!dp_bytes.empty());

    const auto dp = decode_all(dp_bytes);
    uint64_t count = 0u;
    uint64_t zero_count = 0u;
    int32_t scale = -999;
    double sum_val = -1.0;
    double min_val = -1.0;
    double max_val = -1.0;
    std::string pos_bytes;
    for (const auto& f : dp) {
        if (f.field == 4u) count = f.i64;
        if (f.field == 5u) sum_val = bits_to_double(f.i64);
        if (f.field == 6u) scale = zigzag_decode_i32(f.varint);
        if (f.field == 7u) zero_count = f.i64;
        if (f.field == 8u) pos_bytes = f.bytes;
        if (f.field == 12u) min_val = bits_to_double(f.i64);
        if (f.field == 13u) max_val = bits_to_double(f.i64);
    }
    SLC_HDR_CHECK(count == 6u);
    SLC_HDR_CHECK(zero_count == 2u);
    SLC_HDR_CHECK(scale == 2); // SubBucketBits - 1 == 3 - 1 == 2
    SLC_HDR_CHECK(std::fabs(sum_val - static_cast<double>(h.sum())) < 1e-6);
    SLC_HDR_CHECK(min_val == 0.0);
    SLC_HDR_CHECK(max_val == 5000000.0);
    SLC_HDR_CHECK(!pos_bytes.empty());

    // Decode positive Buckets { offset = 1 (sint32), bucket_counts = 2 (packed uint64) }
    const auto pbuck = decode_all(pos_bytes);
    int32_t offset = 999;
    uint64_t pos_sum = 0u;
    for (const auto& f : pbuck) {
        if (f.field == 1u) offset = zigzag_decode_i32(f.varint);
        if (f.field == 2u) {
            const uint8_t* p = reinterpret_cast<const uint8_t*>(f.bytes.data());
            const uint8_t* end = p + f.bytes.size();
            while (p < end) {
                uint64_t c = 0u;
                SLC_HDR_CHECK(read_varint(p, end, c));
                pos_sum += c;
            }
        }
    }
    // Value 1 maps to bucket k = -1 (since (b^-1, b^0 = 1.0])
    SLC_HDR_CHECK(offset == -1);
    SLC_HDR_CHECK(zero_count + pos_sum == count);
}

} // namespace

int main() {
    test_bucket_geometry_and_boundaries();
    test_percentile_error_bounds();
    test_merge_diff_reset();
    test_atomic_concurrent_writes();
    test_prometheus_and_otlp_exponential_export();
    std::printf("PASS: test_telemetry_hdr_histogram\n");
    return 0;
}
