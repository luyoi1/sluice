#ifndef SLUICE_CONTROL_RETRY_BUDGET_HPP
#define SLUICE_CONTROL_RETRY_BUDGET_HPP

#include <sluice/control/detail.hpp>
#include <sluice/control/gcra.hpp>
#include <sluice/cxx/expected.hpp>

#include <atomic>
#include <cstdint>

namespace sluice {
namespace control {

struct RetryBudgetConfig {
    uint64_t deposit_per_request = 1u;      ///< Tokens credited per normal attempt (> 0).
    uint64_t cost_per_retry = 5u;           ///< Tokens debited per retry (> 0; 1:5 = 20% cap).
    uint64_t max_tokens = 1000u;            ///< Token bank cap (>= cost_per_retry).
    uint64_t initial_tokens = 0u;           ///< Starting tokens (clamped to max_tokens).
    uint64_t min_retries_per_period = 10u;  ///< Low-QPS GCRA floor retries per period (0 = disabled).
    uint64_t min_retries_period_ns = 1'000'000'000u; ///< Floor period (default 1 s).
    uint64_t min_retries_burst = 2u;        ///< Floor burst capacity (used when floor > 0).
};

struct RetryBudgetStats {
    uint64_t tokens = 0u;
    uint64_t deposits = 0u;
    uint64_t retries_allowed_budget = 0u;
    uint64_t retries_allowed_floor = 0u;
    uint64_t retries_rejected = 0u;
};

/**
 * Zero-allocation, lock-free atomic retry budget (Google SRE / Envoy token-bank pattern)
 * with an embedded GCRA minimum-retry floor so low-QPS services can still retry.
 */
class RetryBudget {
public:
    static_assert(std::atomic<uint64_t>::is_always_lock_free,
                  "RetryBudget requires lock-free 64-bit atomics");

    constexpr RetryBudget() noexcept = default;
    RetryBudget(const RetryBudget&) = delete;
    RetryBudget& operator=(const RetryBudget&) = delete;

    RetryBudget(RetryBudget&& other) noexcept
        : tokens_(other.tokens_.load(std::memory_order_relaxed)),
          deposits_(other.deposits_.load(std::memory_order_relaxed)),
          allowed_budget_(other.allowed_budget_.load(std::memory_order_relaxed)),
          allowed_floor_(other.allowed_floor_.load(std::memory_order_relaxed)),
          rejected_(other.rejected_.load(std::memory_order_relaxed)),
          floor_limiter_(std::move(other.floor_limiter_)),
          cfg_(other.cfg_),
          has_floor_(other.has_floor_),
          valid_(other.valid_) {
        other.valid_ = false;
    }

    RetryBudget& operator=(RetryBudget&& other) noexcept {
        if (this != &other) {
            tokens_.store(other.tokens_.load(std::memory_order_relaxed), std::memory_order_relaxed);
            deposits_.store(other.deposits_.load(std::memory_order_relaxed), std::memory_order_relaxed);
            allowed_budget_.store(other.allowed_budget_.load(std::memory_order_relaxed), std::memory_order_relaxed);
            allowed_floor_.store(other.allowed_floor_.load(std::memory_order_relaxed), std::memory_order_relaxed);
            rejected_.store(other.rejected_.load(std::memory_order_relaxed), std::memory_order_relaxed);
            floor_limiter_ = std::move(other.floor_limiter_);
            cfg_ = other.cfg_;
            has_floor_ = other.has_floor_;
            valid_ = other.valid_;
            other.valid_ = false;
        }
        return *this;
    }

    ~RetryBudget() noexcept = default;

    [[nodiscard]] static sluice::cxx::Expected<RetryBudget, sluice::cxx::Error>
    create(const RetryBudgetConfig& cfg = {}) noexcept {
        RetryBudget b;
        const auto st = b.init(cfg);
        if (!st) {
            return st.error();
        }
        return b;
    }

    [[nodiscard]] sluice::cxx::Status init(const RetryBudgetConfig& cfg = {}) noexcept {
        if (cfg.deposit_per_request == 0u ||
            cfg.cost_per_retry == 0u ||
            cfg.max_tokens < cfg.cost_per_retry) {
            return sluice::cxx::Error::invalid_arg;
        }
        if (cfg.min_retries_per_period > 0u) {
            const GcraConfig gcfg{
                cfg.min_retries_per_period,
                cfg.min_retries_period_ns,
                cfg.min_retries_burst
            };
            const auto st = floor_limiter_.init(gcfg);
            if (!st) {
                return st;
            }
            has_floor_ = true;
        } else {
            has_floor_ = false;
        }
        cfg_ = cfg;
        const uint64_t init_tok =
            (cfg.initial_tokens > cfg.max_tokens) ? cfg.max_tokens : cfg.initial_tokens;
        tokens_.store(init_tok, std::memory_order_relaxed);
        deposits_.store(0u, std::memory_order_relaxed);
        allowed_budget_.store(0u, std::memory_order_relaxed);
        allowed_floor_.store(0u, std::memory_order_relaxed);
        rejected_.store(0u, std::memory_order_relaxed);
        valid_ = true;
        return sluice::cxx::Status::ok();
    }

    void reset() noexcept {
        const uint64_t init_tok =
            (cfg_.initial_tokens > cfg_.max_tokens) ? cfg_.max_tokens : cfg_.initial_tokens;
        tokens_.store(init_tok, std::memory_order_release);
        deposits_.store(0u, std::memory_order_relaxed);
        allowed_budget_.store(0u, std::memory_order_relaxed);
        allowed_floor_.store(0u, std::memory_order_relaxed);
        rejected_.store(0u, std::memory_order_relaxed);
        if (has_floor_) {
            floor_limiter_.reset(0u);
        }
    }

    [[nodiscard]] bool valid() const noexcept { return valid_; }
    [[nodiscard]] explicit operator bool() const noexcept { return valid_; }

    /// Deposits `deposit_per_request` tokens for a normal (non-retry) attempt.
    void deposit_request() noexcept {
        if (!valid_) {
            return;
        }
        uint64_t cur = tokens_.load(std::memory_order_relaxed);
        for (;;) {
            const uint64_t next = detail::sat_add_u64(cur, cfg_.deposit_per_request);
            const uint64_t capped = (next > cfg_.max_tokens) ? cfg_.max_tokens : next;
            if (tokens_.compare_exchange_weak(
                    cur, capped, std::memory_order_relaxed, std::memory_order_relaxed)) {
                deposits_.fetch_add(1u, std::memory_order_relaxed);
                return;
            }
        }
    }

    /// Attempts to consume `cost_per_retry` tokens, falling back to the GCRA floor.
    [[nodiscard]] bool try_consume_retry(uint64_t now_ns) noexcept {
        if (!valid_) {
            return false;
        }
        uint64_t cur = tokens_.load(std::memory_order_relaxed);
        while (cur >= cfg_.cost_per_retry) {
            const uint64_t next = cur - cfg_.cost_per_retry;
            if (tokens_.compare_exchange_weak(
                    cur, next, std::memory_order_acq_rel, std::memory_order_relaxed)) {
                allowed_budget_.fetch_add(1u, std::memory_order_relaxed);
                return true;
            }
        }
        if (has_floor_ && floor_limiter_.try_acquire(now_ns, 1u).allowed) {
            allowed_floor_.fetch_add(1u, std::memory_order_relaxed);
            return true;
        }
        rejected_.fetch_add(1u, std::memory_order_relaxed);
        return false;
    }

    /// Convenience overload reading slc_monotonic_now_ns().
    [[nodiscard]] bool try_consume_retry_now() noexcept {
        return try_consume_retry(detail::monotonic_now_ns());
    }

    [[nodiscard]] uint64_t tokens() const noexcept {
        return tokens_.load(std::memory_order_relaxed);
    }

    [[nodiscard]] RetryBudgetStats stats() const noexcept {
        RetryBudgetStats out{};
        out.tokens = tokens_.load(std::memory_order_relaxed);
        out.deposits = deposits_.load(std::memory_order_relaxed);
        out.retries_allowed_budget = allowed_budget_.load(std::memory_order_relaxed);
        out.retries_allowed_floor = allowed_floor_.load(std::memory_order_relaxed);
        out.retries_rejected = rejected_.load(std::memory_order_relaxed);
        return out;
    }

private:
    alignas(detail::kCacheLineBytes) std::atomic<uint64_t> tokens_{0u};
    std::atomic<uint64_t> deposits_{0u};
    std::atomic<uint64_t> allowed_budget_{0u};
    std::atomic<uint64_t> allowed_floor_{0u};
    std::atomic<uint64_t> rejected_{0u};
    GcraRateLimiter floor_limiter_{};
    RetryBudgetConfig cfg_{};
    bool has_floor_ = false;
    bool valid_ = false;
};

} // namespace control
} // namespace sluice

#endif // SLUICE_CONTROL_RETRY_BUDGET_HPP
