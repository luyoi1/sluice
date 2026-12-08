#ifndef SLUICE_CORE_LATENCY_HIST_H
#define SLUICE_CORE_LATENCY_HIST_H

#include "core/cacheline.h"

#include <sluice/sluice_c.h>

#include <atomic>
#include <cstdint>

namespace sluice {
namespace core {

/*
 * Lock-free 24-bucket logarithmic latency histogram (microseconds):
 *   bucket 0     : [0, 1)
 *   bucket k     : [2^(k-1), 2^k)  for 1 <= k <= 22
 *   bucket 23    : [2^22, +inf)
 * All counters use relaxed memory ordering.
 */
class LatencyHistogram {
public:
    LatencyHistogram() noexcept = default;
    LatencyHistogram(const LatencyHistogram&) = delete;
    LatencyHistogram& operator=(const LatencyHistogram&) = delete;

    static inline uint32_t bucket_index(uint64_t us) noexcept {
        if (us == 0u) {
            return 0u;
        }
#if defined(__GNUC__) || defined(__clang__)
        const uint32_t bit = 63u - static_cast<uint32_t>(
            __builtin_clzll(static_cast<unsigned long long>(us)));
#else
        uint32_t bit = 0u;
        uint64_t v = us;
        while (v > 1u) {
            v >>= 1u;
            ++bit;
        }
#endif
        const uint32_t idx = bit + 1u;
        return (idx > (SLC_LATENCY_BUCKETS - 1u)) ? (SLC_LATENCY_BUCKETS - 1u) : idx;
    }

    inline void record_us(uint64_t us) noexcept {
        total_samples_.fetch_add(1u, std::memory_order_relaxed);
        if (us != 0u) {
            sum_us_.fetch_add(us, std::memory_order_relaxed);
            uint64_t cur_max = max_us_.load(std::memory_order_relaxed);
            while (us > cur_max &&
                   !max_us_.compare_exchange_weak(cur_max, us,
                                                  std::memory_order_relaxed,
                                                  std::memory_order_relaxed)) {
            }
            buckets_[bucket_index(us)].fetch_add(1u, std::memory_order_relaxed);
        } else {
            buckets_[0].fetch_add(1u, std::memory_order_relaxed);
        }
    }

    inline void record_ns_diff(uint64_t start_ns, uint64_t end_ns) noexcept {
        const uint64_t diff_ns = (end_ns >= start_ns) ? (end_ns - start_ns) : 0u;
        record_us(diff_ns / 1000u);
    }

    /* Single-writer variants (under mutex or exclusive permit shard): 0 hardware RMW */
    inline void record_zero_locked() noexcept {
        inc_stat_locked(total_samples_);
        inc_stat_locked(buckets_[0]);
    }

    inline void record_us_locked(uint64_t us) noexcept {
        inc_stat_locked(total_samples_);
        if (us != 0u) {
            sum_us_.store(sum_us_.load(std::memory_order_relaxed) + us, std::memory_order_relaxed);
            if (us > max_us_.load(std::memory_order_relaxed)) {
                max_us_.store(us, std::memory_order_relaxed);
            }
            inc_stat_locked(buckets_[bucket_index(us)]);
        } else {
            inc_stat_locked(buckets_[0]);
        }
    }

    inline void record_ns_diff_locked(uint64_t start_ns, uint64_t end_ns) noexcept {
        const uint64_t diff_ns = (end_ns >= start_ns) ? (end_ns - start_ns) : 0u;
        record_us_locked(diff_ns / 1000u);
    }

    inline void snapshot(slc_latency_hist_t& out) const noexcept {
        out.total_samples = total_samples_.load(std::memory_order_relaxed);
        out.sum_us = sum_us_.load(std::memory_order_relaxed);
        out.max_us = max_us_.load(std::memory_order_relaxed);
        for (uint32_t i = 0u; i < SLC_LATENCY_BUCKETS; ++i) {
            out.buckets[i] = buckets_[i].load(std::memory_order_relaxed);
        }
    }

    inline void accumulate_into(slc_latency_hist_t& out) const noexcept {
        out.total_samples += total_samples_.load(std::memory_order_relaxed);
        out.sum_us += sum_us_.load(std::memory_order_relaxed);
        const uint64_t m = max_us_.load(std::memory_order_relaxed);
        if (m > out.max_us) {
            out.max_us = m;
        }
        for (uint32_t i = 0u; i < SLC_LATENCY_BUCKETS; ++i) {
            out.buckets[i] += buckets_[i].load(std::memory_order_relaxed);
        }
    }

private:
    std::atomic<uint64_t> total_samples_{0};
    std::atomic<uint64_t> sum_us_{0};
    std::atomic<uint64_t> max_us_{0};
    std::atomic<uint64_t> buckets_[SLC_LATENCY_BUCKETS]{};

    static_assert(std::atomic<uint64_t>::is_always_lock_free,
                  "LatencyHistogram atomics must be lock-free");
};

struct alignas(kCacheLineBytes) ExecHistShard {
    LatencyHistogram hist;
};

static_assert(sizeof(ExecHistShard) % kCacheLineBytes == 0u,
              "ExecHistShard size must be a multiple of kCacheLineBytes");

} // namespace core
} // namespace sluice

#endif // SLUICE_CORE_LATENCY_HIST_H
