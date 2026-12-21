#ifndef SLUICE_MICRO_BRIDGE_HPP
#define SLUICE_MICRO_BRIDGE_HPP

#include <sluice/cxx/cq.hpp>
#include <sluice/cxx/error.hpp>
#include <sluice/cxx/group.hpp>
#include <sluice/cxx/types.hpp>
#include <sluice/micro/config.hpp>
#include <sluice/micro/micro_pool.hpp>
#include <sluice/micro/task.hpp>

#include <cstddef>
#include <cstdint>
#include <cstring>

namespace sluice {
namespace micro {

// Zero-alloc bridge from MicroPool workers back to a Core CompletionQueue.
// Rejects calls from inside CompletionQueue wake_fn (SLC_THREAD_CTX_IN_WAKE_FN)
// with Error::would_deadlock to uphold the Core re-entrancy contract.
class MicroCqBridge {
public:
    constexpr MicroCqBridge() noexcept = default;
    constexpr explicit MicroCqBridge(cxx::CqRef cq) noexcept : cq_(cq) {}

    [[nodiscard]] constexpr bool valid() const noexcept { return cq_.valid(); }
    [[nodiscard]] constexpr explicit operator bool() const noexcept { return cq_.valid(); }
    [[nodiscard]] constexpr cxx::CqRef cq() const noexcept { return cq_; }

    [[nodiscard]] cxx::Status post(cxx::CqNode& node,
                                   void* user_ctx = nullptr,
                                   uint64_t user_tag = 0u,
                                   cxx::Status op_status = cxx::Status::ok()) const noexcept {
        if (!cq_.valid()) {
            return cxx::Error::invalid_arg;
        }
        if ((slc_thread_context_flags() & SLC_THREAD_CTX_IN_WAKE_FN) != 0u) {
            return cxx::Error::would_deadlock;
        }
        return cxx::status_from_raw(
            slc_cq_post(cq_.native_handle(), node.raw(), user_ctx, user_tag, op_status.raw_code()));
    }

    [[nodiscard]] cxx::Status post_raw(slc_cq_node_t* node,
                                       void* user_ctx = nullptr,
                                       uint64_t user_tag = 0u,
                                       slc_err_t op_ec = SLC_OK) const noexcept {
        if (!cq_.valid() || node == nullptr) {
            return cxx::Error::invalid_arg;
        }
        if ((slc_thread_context_flags() & SLC_THREAD_CTX_IN_WAKE_FN) != 0u) {
            return cxx::Error::would_deadlock;
        }
        return cxx::status_from_raw(
            slc_cq_post(cq_.native_handle(), node, user_ctx, user_tag, op_ec));
    }

private:
    cxx::CqRef cq_{};
};

// Lightweight zero-alloc fan-out helper coordinating MicroPool tasks with a Core GroupRef
// and/or a MicroLatch. Caller owns the GroupRef lifetime and all MicroTaskNode storage.
class MicroGroupFanout {
public:
    constexpr MicroGroupFanout() noexcept = default;
    constexpr explicit MicroGroupFanout(MicroPoolRef pool, cxx::GroupRef group = {}) noexcept
        : pool_(pool), group_(group) {}

    [[nodiscard]] cxx::Status submit_node(MicroTaskNode& node) const noexcept {
        if (!pool_.valid()) {
            return cxx::Error::invalid_arg;
        }
        return pool_.post_node(node);
    }

    [[nodiscard]] cxx::Status submit_batch_nodes(
        MicroTaskNode* first, MicroTaskNode* last, std::size_t count) const noexcept {
        if (!pool_.valid()) {
            return cxx::Error::invalid_arg;
        }
        return pool_.post_batch_nodes(first, last, count);
    }

    [[nodiscard]] cxx::Status report_error(uint32_t ordinal, cxx::Error err) const noexcept {
        if (!group_.valid()) {
            return cxx::Error::invalid_arg;
        }
        if ((slc_thread_context_flags() & SLC_THREAD_CTX_IN_WAKE_FN) != 0u) {
            return cxx::Error::would_deadlock;
        }
        return group_.report_error(ordinal, err);
    }

    [[nodiscard]] cxx::Status request_cancel(
        uint32_t from_ordinal, cxx::Error reason = cxx::Error::cancelled) const noexcept {
        if (!group_.valid()) {
            return cxx::Error::invalid_arg;
        }
        if ((slc_thread_context_flags() & SLC_THREAD_CTX_IN_WAKE_FN) != 0u) {
            return cxx::Error::would_deadlock;
        }
        return group_.request_cancel(from_ordinal, reason);
    }

    [[nodiscard]] cxx::Status wait_helping(MicroLatch& latch) const noexcept {
        if (!pool_.valid()) {
            return cxx::Error::invalid_arg;
        }
        return pool_.wait_helping(latch);
    }

private:
    MicroPoolRef pool_{};
    cxx::GroupRef group_{};
};

// 24-bucket log2 latency histogram mirroring SLC_LATENCY_BUCKETS (zero heap alloc).
class MicroLatencyHist {
public:
    static constexpr std::size_t kBuckets = SLC_LATENCY_BUCKETS;

    constexpr MicroLatencyHist() noexcept = default;

    void reset() noexcept {
        std::memset(buckets_, 0, sizeof(buckets_));
        total_ = 0u;
    }

    void record_ns(uint64_t ns) noexcept {
        const std::size_t idx = bucket_for_ns(ns);
        ++buckets_[idx];
        ++total_;
    }

    void merge(const MicroLatencyHist& other) noexcept {
        for (std::size_t i = 0u; i < kBuckets; ++i) {
            buckets_[i] += other.buckets_[i];
        }
        total_ += other.total_;
    }

    [[nodiscard]] uint64_t total_count() const noexcept { return total_; }

    [[nodiscard]] uint64_t bucket_count(std::size_t idx) const noexcept {
        return (idx < kBuckets) ? buckets_[idx] : 0u;
    }

    // Returns approximate upper bound (in nanoseconds) of bucket holding quantile p in [0, 1].
    [[nodiscard]] uint64_t percentile_upper_ns(double p) const noexcept {
        if (total_ == 0u || !(p == p)) {
            return 0u;
        }
        if (p <= 0.0) {
            for (std::size_t i = 0u; i < kBuckets; ++i) {
                if (buckets_[i] != 0u) {
                    return bucket_upper_ns(i);
                }
            }
            return 0u;
        }
        const uint64_t target = (p >= 1.0)
                                    ? total_
                                    : static_cast<uint64_t>(p * static_cast<double>(total_) + 0.999999);
        uint64_t cum = 0u;
        for (std::size_t i = 0u; i < kBuckets; ++i) {
            cum += buckets_[i];
            if (cum >= target) {
                return bucket_upper_ns(i);
            }
        }
        return bucket_upper_ns(kBuckets - 1u);
    }

    [[nodiscard]] static constexpr std::size_t bucket_for_ns(uint64_t ns) noexcept {
        if (ns == 0u) {
            return 0u;
        }
        std::size_t b = 0u;
        uint64_t v = ns >> 4; // bucket 0: [0, 16) ns, bucket k: [2^(k+3), 2^(k+4)) ns
        while (v != 0u && b + 1u < kBuckets) {
            v >>= 1;
            ++b;
        }
        return b;
    }

    [[nodiscard]] static constexpr uint64_t bucket_upper_ns(std::size_t idx) noexcept {
        if (idx >= kBuckets) {
            return ~uint64_t{0u};
        }
        return uint64_t{1u} << (idx + 4u);
    }

private:
    uint64_t buckets_[kBuckets]{};
    uint64_t total_ = 0u;
};

} // namespace micro
} // namespace sluice

#endif // SLUICE_MICRO_BRIDGE_HPP
