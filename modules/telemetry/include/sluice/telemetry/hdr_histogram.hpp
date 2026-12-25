#ifndef SLUICE_TELEMETRY_HDR_HISTOGRAM_HPP
#define SLUICE_TELEMETRY_HDR_HISTOGRAM_HPP

#include <array>
#include <atomic>
#include <cmath>
#include <cstddef>
#include <cstdint>
#include <limits>

#if defined(_MSC_VER) && (defined(_M_X64) || defined(_M_ARM64))
#include <intrin.h>
#endif

namespace sluice {
namespace telemetry {

namespace hdr_detail {

// Portable O(1) count-leading-zeros for non-zero 64-bit unsigned integers (zero FPU).
inline unsigned clz64(uint64_t v) noexcept {
#if defined(__GNUC__) || defined(__clang__)
    return static_cast<unsigned>(__builtin_clzll(v));
#elif defined(_MSC_VER) && (defined(_M_X64) || defined(_M_ARM64))
    unsigned long idx = 0ul;
    _BitScanReverse64(&idx, v);
    return 63u - static_cast<unsigned>(idx);
#else
    unsigned n = 0u;
    if ((v & 0xFFFFFFFF00000000ULL) == 0u) { n += 32u; v <<= 32u; }
    if ((v & 0xFFFF000000000000ULL) == 0u) { n += 16u; v <<= 16u; }
    if ((v & 0xFF00000000000000ULL) == 0u) { n += 8u;  v <<= 8u;  }
    if ((v & 0xF000000000000000ULL) == 0u) { n += 4u;  v <<= 4u;  }
    if ((v & 0xC000000000000000ULL) == 0u) { n += 2u;  v <<= 2u;  }
    if ((v & 0x8000000000000000ULL) == 0u) { n += 1u; }
    return n;
#endif
}

inline uint64_t sat_add_u64(uint64_t a, uint64_t b) noexcept {
    constexpr uint64_t kMax = (std::numeric_limits<uint64_t>::max)();
    return (b > kMax - a) ? kMax : (a + b);
}

inline uint64_t sat_sub_u64(uint64_t a, uint64_t b) noexcept {
    return (a > b) ? (a - b) : 0u;
}

} // namespace hdr_detail

// Zero-allocation, O(1) bit-operation Log-Linear / HDR Latency Histogram.
//
// Geometry:
//   - SubBucketBits (S): 2^S linear sub-buckets per power-of-two octave.
//   - MaxMagnitudeBits (M): covers [0, 2^M) before clamping to the top bucket.
//   - Group 0: [0, 2^S)              -> 2^S buckets of width 1 (exact).
//   - Group 1: [2^S, 2^(S+1))        -> 2^S buckets of width 1 (exact).
//   - Group g (g >= 2): [2^(S+g-1), 2^(S+g)) -> 2^S buckets of width 2^(g-1).
//   - Total buckets = (M - S + 1) * 2^S.
//   - Default <3, 36>: 34 * 8 = 272 uint64_t buckets (~2.2 KiB inline), max relative
//     error <= 1 / 2^(S+1) = 6.25%, range 0 .. 2^36 ns (~68.7 s).
//   - <4, 36>: 33 * 16 = 528 uint64_t buckets (~4.3 KiB inline), max relative
//     error <= 3.125%.
//
// Hot path (`record()`): strictly O(1), zero FPU instructions, zero heap allocations,
// compatible with C++17, -fno-exceptions, -fno-rtti, and SLUICE_CXX_FORBID_HEAP_ALLOC=1.
template <uint8_t SubBucketBits = 3u, uint8_t MaxMagnitudeBits = 36u>
class HdrHistogram {
public:
    static_assert(SubBucketBits >= 1u && SubBucketBits <= 8u,
                  "SubBucketBits must be in [1, 8]");
    static_assert(MaxMagnitudeBits > SubBucketBits && MaxMagnitudeBits <= 62u,
                  "MaxMagnitudeBits must be in (SubBucketBits, 62]");

    static constexpr uint8_t kSubBucketBits = SubBucketBits;
    static constexpr uint8_t kMaxMagnitudeBits = MaxMagnitudeBits;
    static constexpr std::size_t kSubBucketCount = std::size_t{1u} << SubBucketBits;
    static constexpr uint64_t kSubBucketMask = static_cast<uint64_t>(kSubBucketCount - 1u);
    static constexpr std::size_t kGroupCount =
        static_cast<std::size_t>(MaxMagnitudeBits - SubBucketBits) + 1u;
    static constexpr std::size_t kBucketCount = kGroupCount * kSubBucketCount;
    static constexpr uint64_t kMaxTrackableValue = (uint64_t{1u} << MaxMagnitudeBits) - 1u;

    HdrHistogram() noexcept { reset(); }

    static constexpr std::size_t num_buckets() noexcept { return kBucketCount; }

    // O(1) pure integer bit-op bucket index mapping (zero FPU).
    static std::size_t bucket_index(uint64_t value_ns) noexcept {
        if (value_ns < static_cast<uint64_t>(kSubBucketCount)) {
            return static_cast<std::size_t>(value_ns);
        }
        const unsigned msb = 63u - hdr_detail::clz64(value_ns);
        if (msb >= static_cast<unsigned>(MaxMagnitudeBits)) {
            return kBucketCount - 1u;
        }
        const std::size_t group = static_cast<std::size_t>(msb - SubBucketBits) + 1u;
        const unsigned shift = msb - SubBucketBits;
        const std::size_t sub =
            static_cast<std::size_t>((value_ns >> shift) & kSubBucketMask);
        return (group << SubBucketBits) | sub;
    }

    static constexpr uint64_t bucket_lower_bound(std::size_t idx) noexcept {
        if (idx >= kBucketCount) {
            return kMaxTrackableValue;
        }
        if (idx < kSubBucketCount) {
            return static_cast<uint64_t>(idx);
        }
        const std::size_t group = idx >> SubBucketBits;
        const uint64_t sub = static_cast<uint64_t>(idx) & kSubBucketMask;
        const unsigned shift = static_cast<unsigned>(group - 1u);
        return (static_cast<uint64_t>(kSubBucketCount) + sub) << shift;
    }

    static constexpr uint64_t bucket_upper_bound(std::size_t idx) noexcept {
        if (idx >= kBucketCount) {
            return kMaxTrackableValue;
        }
        if (idx < kSubBucketCount) {
            return static_cast<uint64_t>(idx);
        }
        const std::size_t group = idx >> SubBucketBits;
        const unsigned shift = static_cast<unsigned>(group - 1u);
        const uint64_t lo = bucket_lower_bound(idx);
        return lo + ((uint64_t{1u} << shift) - 1u);
    }

    static constexpr uint64_t bucket_midpoint(std::size_t idx) noexcept {
        const uint64_t lo = bucket_lower_bound(idx);
        const uint64_t hi = bucket_upper_bound(idx);
        return lo + ((hi - lo) >> 1u);
    }

    // Record a single sample in nanoseconds (O(1), zero FPU, zero allocation).
    void record(uint64_t value_ns) noexcept {
        const std::size_t idx = bucket_index(value_ns);
        ++buckets_[idx];
        ++count_;
        sum_ = hdr_detail::sat_add_u64(sum_, value_ns);
        if (value_ns < min_) {
            min_ = value_ns;
        }
        if (value_ns > max_) {
            max_ = value_ns;
        }
    }

    // Record `n` identical samples in O(1).
    void record_n(uint64_t value_ns, uint64_t n) noexcept {
        if (n == 0u) {
            return;
        }
        const std::size_t idx = bucket_index(value_ns);
        buckets_[idx] = hdr_detail::sat_add_u64(buckets_[idx], n);
        count_ = hdr_detail::sat_add_u64(count_, n);
        if (value_ns > 0u) {
            constexpr uint64_t kMaxU64 = (std::numeric_limits<uint64_t>::max)();
            const uint64_t add_sum = (n > kMaxU64 / value_ns) ? kMaxU64 : (value_ns * n);
            sum_ = hdr_detail::sat_add_u64(sum_, add_sum);
        }
        if (value_ns < min_) {
            min_ = value_ns;
        }
        if (value_ns > max_) {
            max_ = value_ns;
        }
    }

    void reset() noexcept {
        buckets_.fill(0u);
        count_ = 0u;
        sum_ = 0u;
        min_ = (std::numeric_limits<uint64_t>::max)();
        max_ = 0u;
    }

    void merge(const HdrHistogram& other) noexcept {
        if (other.count_ == 0u) {
            return;
        }
        for (std::size_t i = 0u; i < kBucketCount; ++i) {
            buckets_[i] = hdr_detail::sat_add_u64(buckets_[i], other.buckets_[i]);
        }
        count_ = hdr_detail::sat_add_u64(count_, other.count_);
        sum_ = hdr_detail::sat_add_u64(sum_, other.sum_);
        if (other.min_ < min_) {
            min_ = other.min_;
        }
        if (other.max_ > max_) {
            max_ = other.max_;
        }
    }

    // Compute saturating delta histogram `this - earlier` (useful for windowed snapshots).
    HdrHistogram diff(const HdrHistogram& earlier) const noexcept {
        HdrHistogram out;
        uint64_t total = 0u;
        bool has_any = false;
        uint64_t dmin = (std::numeric_limits<uint64_t>::max)();
        uint64_t dmax = 0u;
        for (std::size_t i = 0u; i < kBucketCount; ++i) {
            const uint64_t d = hdr_detail::sat_sub_u64(buckets_[i], earlier.buckets_[i]);
            out.buckets_[i] = d;
            if (d > 0u) {
                total = hdr_detail::sat_add_u64(total, d);
                const uint64_t lo = bucket_lower_bound(i);
                const uint64_t hi = bucket_upper_bound(i);
                if (!has_any) {
                    dmin = lo;
                    has_any = true;
                }
                dmax = hi;
            }
        }
        out.count_ = total;
        out.sum_ = hdr_detail::sat_sub_u64(sum_, earlier.sum_);
        if (has_any) {
            out.min_ = dmin;
            out.max_ = dmax;
        }
        return out;
    }

    uint64_t count() const noexcept { return count_; }
    uint64_t sum() const noexcept { return sum_; }
    uint64_t min_value() const noexcept { return (count_ == 0u) ? 0u : min_; }
    uint64_t max_value() const noexcept { return (count_ == 0u) ? 0u : max_; }
    double mean() const noexcept {
        return (count_ == 0u) ? 0.0 : (static_cast<double>(sum_) / static_cast<double>(count_));
    }

    uint64_t bucket_count(std::size_t idx) const noexcept {
        return (idx < kBucketCount) ? buckets_[idx] : 0u;
    }

    const std::array<uint64_t, kBucketCount>& buckets() const noexcept { return buckets_; }

    // Nearest-rank quantile query for q in [0.0, 1.0].
    // Returns bucket midpoint clamped to [min_value(), max_value()], guaranteeing
    // relative error <= 1 / 2^(SubBucketBits + 1) within trackable range.
    uint64_t percentile(double q) const noexcept {
        if (count_ == 0u) {
            return 0u;
        }
        if (!(q > 0.0)) {
            return min_;
        }
        if (q >= 1.0) {
            return max_;
        }
        const double raw_rank = std::ceil(q * static_cast<double>(count_));
        uint64_t target = (raw_rank <= 1.0)
                              ? 1u
                              : (raw_rank >= static_cast<double>(count_)
                                     ? count_
                                     : static_cast<uint64_t>(raw_rank));
        if (target == 0u) {
            target = 1u;
        }
        uint64_t cumulative = 0u;
        for (std::size_t i = 0u; i < kBucketCount; ++i) {
            cumulative += buckets_[i];
            if (cumulative >= target) {
                uint64_t est = bucket_midpoint(i);
                if (est < min_) {
                    est = min_;
                }
                if (est > max_) {
                    est = max_;
                }
                return est;
            }
        }
        return max_;
    }

    uint64_t p50() const noexcept { return percentile(0.50); }
    uint64_t p90() const noexcept { return percentile(0.90); }
    uint64_t p95() const noexcept { return percentile(0.95); }
    uint64_t p99() const noexcept { return percentile(0.99); }
    uint64_t p999() const noexcept { return percentile(0.999); }

private:
    template <uint8_t, uint8_t>
    friend class AtomicHdrHistogram;

    std::array<uint64_t, kBucketCount> buckets_{};
    uint64_t count_ = 0u;
    uint64_t sum_ = 0u;
    uint64_t min_ = (std::numeric_limits<uint64_t>::max)();
    uint64_t max_ = 0u;
};

// Lock-free, zero-allocation concurrent HDR Histogram for multi-threaded producers.
// All hot-path writes use relaxed atomics; `snapshot()` produces a self-consistent
// `HdrHistogram` where `count() == sum(buckets)`.
template <uint8_t SubBucketBits = 3u, uint8_t MaxMagnitudeBits = 36u>
class AtomicHdrHistogram {
public:
    using Snapshot = HdrHistogram<SubBucketBits, MaxMagnitudeBits>;
    static constexpr std::size_t kBucketCount = Snapshot::kBucketCount;

    AtomicHdrHistogram() noexcept { reset(); }
    AtomicHdrHistogram(const AtomicHdrHistogram&) = delete;
    AtomicHdrHistogram& operator=(const AtomicHdrHistogram&) = delete;

    void record(uint64_t value_ns) noexcept {
        const std::size_t idx = Snapshot::bucket_index(value_ns);
        buckets_[idx].fetch_add(1u, std::memory_order_relaxed);
        count_.fetch_add(1u, std::memory_order_relaxed);
        sum_.fetch_add(value_ns, std::memory_order_relaxed);

        uint64_t cur_min = min_.load(std::memory_order_relaxed);
        while (value_ns < cur_min &&
               !min_.compare_exchange_weak(cur_min, value_ns,
                                           std::memory_order_relaxed,
                                           std::memory_order_relaxed)) {
        }
        uint64_t cur_max = max_.load(std::memory_order_relaxed);
        while (value_ns > cur_max &&
               !max_.compare_exchange_weak(cur_max, value_ns,
                                           std::memory_order_relaxed,
                                           std::memory_order_relaxed)) {
        }
    }

    void reset() noexcept {
        for (std::size_t i = 0u; i < kBucketCount; ++i) {
            buckets_[i].store(0u, std::memory_order_relaxed);
        }
        count_.store(0u, std::memory_order_relaxed);
        sum_.store(0u, std::memory_order_relaxed);
        min_.store((std::numeric_limits<uint64_t>::max)(), std::memory_order_relaxed);
        max_.store(0u, std::memory_order_relaxed);
    }

    Snapshot snapshot() const noexcept {
        Snapshot out;
        uint64_t total = 0u;
        uint64_t first_lo = (std::numeric_limits<uint64_t>::max)();
        uint64_t last_hi = 0u;
        for (std::size_t i = 0u; i < kBucketCount; ++i) {
            const uint64_t c = buckets_[i].load(std::memory_order_relaxed);
            out.buckets_[i] = c;
            if (c > 0u) {
                total = hdr_detail::sat_add_u64(total, c);
                if (first_lo == (std::numeric_limits<uint64_t>::max)()) {
                    first_lo = Snapshot::bucket_lower_bound(i);
                }
                last_hi = Snapshot::bucket_upper_bound(i);
            }
        }
        out.count_ = total;
        out.sum_ = sum_.load(std::memory_order_relaxed);
        if (total > 0u) {
            const uint64_t obs_min = min_.load(std::memory_order_relaxed);
            const uint64_t obs_max = max_.load(std::memory_order_relaxed);
            out.min_ = (obs_min != (std::numeric_limits<uint64_t>::max)()) ? obs_min : first_lo;
            out.max_ = (obs_max >= out.min_) ? obs_max : last_hi;
            if (out.min_ > out.max_) {
                out.min_ = first_lo;
                out.max_ = last_hi;
            }
        }
        return out;
    }

    uint64_t count() const noexcept { return count_.load(std::memory_order_relaxed); }
    uint64_t sum() const noexcept { return sum_.load(std::memory_order_relaxed); }
    uint64_t min_value() const noexcept {
        const uint64_t v = min_.load(std::memory_order_relaxed);
        return (v == (std::numeric_limits<uint64_t>::max)()) ? 0u : v;
    }
    uint64_t max_value() const noexcept { return max_.load(std::memory_order_relaxed); }

    uint64_t percentile(double q) const noexcept { return snapshot().percentile(q); }
    uint64_t p50() const noexcept { return snapshot().p50(); }
    uint64_t p90() const noexcept { return snapshot().p90(); }
    uint64_t p95() const noexcept { return snapshot().p95(); }
    uint64_t p99() const noexcept { return snapshot().p99(); }
    uint64_t p999() const noexcept { return snapshot().p999(); }

private:
    std::array<std::atomic<uint64_t>, kBucketCount> buckets_{};
    std::atomic<uint64_t> count_{0u};
    std::atomic<uint64_t> sum_{0u};
    std::atomic<uint64_t> min_{(std::numeric_limits<uint64_t>::max)()};
    std::atomic<uint64_t> max_{0u};
};

} // namespace telemetry
} // namespace sluice

#endif // SLUICE_TELEMETRY_HDR_HISTOGRAM_HPP
