#ifndef SLUICE_CONTROL_HISTOGRAM_DELTA_HPP
#define SLUICE_CONTROL_HISTOGRAM_DELTA_HPP

#include <sluice/control/detail.hpp>
#include <sluice/cxx/config.hpp>
#include <sluice/sluice_c.h>

#include <array>
#include <cstddef>
#include <cstdint>
#include <limits>

namespace sluice {
namespace control {

/**
 * Per-window delta over Sluice's cumulative relaxed-atomic 24-bucket latency histogram
 * (src/core/latency_hist.h):
 *   bucket 0     : [0, 1) us
 *   bucket k     : [2^(k-1), 2^k) us  for 1 <= k <= 22
 *   bucket 23    : [2^22, +inf) us    (4,194,304 us)
 *
 * Uses saturating per-bucket subtraction and recomputes count = sum(buckets[0..23])
 * to guarantee internal consistency under relaxed concurrent Core writes.
 * Exposes both continuous mean_us() and intra-bucket linear quantile_us(p).
 */
struct HistogramDelta {
    static constexpr std::size_t kBuckets = SLC_LATENCY_BUCKETS;
    static constexpr uint64_t kOverflowBucketLowerUs = uint64_t{1u} << 22u; // 4,194,304 us

    std::array<uint64_t, kBuckets> buckets{};
    uint64_t count = 0u;
    uint64_t sum_us = 0u;
    uint64_t max_us = 0u; ///< Set to cur.max_us if a new cumulative peak was observed; else 0.

    [[nodiscard]] static constexpr uint64_t bucket_lower_bound_us(std::size_t idx) noexcept {
        if (idx == 0u) {
            return 0u;
        }
        if (idx >= kBuckets) {
            return kOverflowBucketLowerUs;
        }
        return uint64_t{1u} << (idx - 1u);
    }

    [[nodiscard]] static constexpr uint64_t bucket_upper_bound_us(std::size_t idx) noexcept {
        if (idx >= (kBuckets - 1u)) {
            return (std::numeric_limits<uint64_t>::max)();
        }
        return uint64_t{1u} << idx;
    }

    [[nodiscard]] static HistogramDelta diff(
        const slc_latency_hist_t& prev, const slc_latency_hist_t& cur) noexcept {
        HistogramDelta out{};
        uint64_t total = 0u;
        for (std::size_t i = 0u; i < kBuckets; ++i) {
            const uint64_t d = detail::sat_sub_u64(cur.buckets[i], prev.buckets[i]);
            out.buckets[i] = d;
            total = detail::sat_add_u64(total, d);
        }
        out.count = total;
        if (total == 0u) {
            out.sum_us = 0u;
            out.max_us = 0u;
        } else {
            out.sum_us = detail::sat_sub_u64(cur.sum_us, prev.sum_us);
            out.max_us = (cur.max_us > prev.max_us) ? cur.max_us : 0u;
        }
        return out;
    }

    [[nodiscard]] static HistogramDelta diff(
        const sluice::cxx::LatencyHist& prev,
        const sluice::cxx::LatencyHist& cur) noexcept {
        return diff(*prev.raw(), *cur.raw());
    }

    [[nodiscard]] static HistogramDelta combine(
        const HistogramDelta& a, const HistogramDelta& b) noexcept {
        HistogramDelta out{};
        uint64_t total = 0u;
        for (std::size_t i = 0u; i < kBuckets; ++i) {
            const uint64_t d = detail::sat_add_u64(a.buckets[i], b.buckets[i]);
            out.buckets[i] = d;
            total = detail::sat_add_u64(total, d);
        }
        out.count = total;
        out.sum_us = detail::sat_add_u64(a.sum_us, b.sum_us);
        out.max_us = (a.max_us > b.max_us) ? a.max_us : b.max_us;
        return out;
    }

    [[nodiscard]] constexpr bool empty() const noexcept { return count == 0u; }

    [[nodiscard]] constexpr uint64_t bucket(std::size_t idx) const noexcept {
        return (idx < kBuckets) ? buckets[idx] : 0u;
    }

    /// Continuous window mean in microseconds (bypasses power-of-2 bucket quantization).
    [[nodiscard]] constexpr double mean_us() const noexcept {
        return (count == 0u) ? 0.0
                             : (static_cast<double>(sum_us) / static_cast<double>(count));
    }

    /**
     * Quantile estimate in microseconds using intra-bucket linear interpolation.
     * `p` is clamped to [0.0, 1.0]. For the unbounded overflow bucket [2^22, +inf),
     * interpolates up to `max_us` when a new peak above 2^22 was observed in this window;
     * otherwise returns the conservative lower bound 2^22.
     */
    [[nodiscard]] constexpr double quantile_us(double p) const noexcept {
        if (count == 0u) {
            return 0.0;
        }
        const double q = detail::clamp_double(p, 0.0, 1.0);
        if (q == 0.0) {
            for (std::size_t i = 0u; i < kBuckets; ++i) {
                if (buckets[i] > 0u) {
                    return static_cast<double>(bucket_lower_bound_us(i));
                }
            }
            return 0.0;
        }

        const double rank = q * static_cast<double>(count);
        uint64_t cum_prev = 0u;
        std::size_t last_non_empty = 0u;
        bool found_any = false;
        for (std::size_t i = 0u; i < kBuckets; ++i) {
            const uint64_t c = buckets[i];
            if (c == 0u) {
                continue;
            }
            last_non_empty = i;
            found_any = true;
            const uint64_t cum_cur = detail::sat_add_u64(cum_prev, c);
            if (static_cast<double>(cum_cur) >= rank) {
                const double lo = static_cast<double>(bucket_lower_bound_us(i));
                double hi = lo;
                if (i < (kBuckets - 1u)) {
                    hi = static_cast<double>(bucket_upper_bound_us(i));
                } else if (max_us > kOverflowBucketLowerUs) {
                    hi = static_cast<double>(max_us);
                } else {
                    return lo;
                }
                const double frac = detail::clamp_double(
                    (rank - static_cast<double>(cum_prev)) / static_cast<double>(c),
                    0.0,
                    1.0);
                return lo + frac * (hi - lo);
            }
            cum_prev = cum_cur;
        }

        if (!found_any) {
            return 0.0;
        }
        if (last_non_empty == (kBuckets - 1u)) {
            return static_cast<double>(
                (max_us > kOverflowBucketLowerUs) ? max_us : kOverflowBucketLowerUs);
        }
        return static_cast<double>(bucket_upper_bound_us(last_non_empty));
    }

    [[nodiscard]] constexpr double p50_us() const noexcept { return quantile_us(0.50); }
    [[nodiscard]] constexpr double p90_us() const noexcept { return quantile_us(0.90); }
    [[nodiscard]] constexpr double p95_us() const noexcept { return quantile_us(0.95); }
    [[nodiscard]] constexpr double p99_us() const noexcept { return quantile_us(0.99); }
};

} // namespace control
} // namespace sluice

#endif // SLUICE_CONTROL_HISTOGRAM_DELTA_HPP
