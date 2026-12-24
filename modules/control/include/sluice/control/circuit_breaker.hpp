#ifndef SLUICE_CONTROL_CIRCUIT_BREAKER_HPP
#define SLUICE_CONTROL_CIRCUIT_BREAKER_HPP

#include <sluice/control/detail.hpp>
#include <sluice/cxx/expected.hpp>

#include <array>
#include <atomic>
#include <cstddef>
#include <cstdint>

namespace sluice {
namespace control {

enum class BreakerState : uint8_t {
    closed    = 0u,
    open      = 1u,
    half_open = 2u,
};

struct CircuitBreakerConfig {
    uint64_t bucket_duration_ns = 100'000'000u; ///< Sliding bucket width in ns (must be > 0).
    uint32_t bucket_count = 10u;                ///< Number of active buckets in [1, 16].
    uint32_t min_requests = 10u;                ///< Min requests in window before tripping (> 0).
    uint32_t failure_rate_permille = 500u;      ///< Trip threshold in [1, 1000] (500 = 50%).
    uint64_t open_duration_ns = 5'000'000'000u; ///< Cooldown duration in Open state (> 0).
    uint32_t max_half_open_probes = 3u;         ///< Max concurrent HalfOpen probes in [1, 16383].
    uint32_t half_open_success_threshold = 2u;  ///< Consecutive probe successes to close ([1, 16383]).
};

struct CircuitBreakerStats {
    BreakerState state = BreakerState::closed;
    uint32_t half_open_inflight = 0u;
    uint64_t open_gen = 0u;
    uint64_t transitions_to_open = 0u;
    uint64_t transitions_to_closed = 0u;
    uint64_t rejected_open = 0u;
    uint64_t rejected_half_open_full = 0u;
    uint64_t probes_succeeded = 0u;
    uint64_t probes_failed = 0u;
    uint64_t probes_aborted = 0u;
};

class CircuitBreaker;

/**
 * Move-only RAII permit returned by CircuitBreaker::try_enter().
 *
 * If destroyed while still armed (e.g., cancelled coroutine or early return),
 * automatically releases any occupied HalfOpen probe slot without counting as
 * success or failure — preventing permanently wedged HalfOpen states.
 */
class BreakerPermit {
public:
    constexpr BreakerPermit() noexcept = default;
    BreakerPermit(const BreakerPermit&) = delete;
    BreakerPermit& operator=(const BreakerPermit&) = delete;

    BreakerPermit(BreakerPermit&& other) noexcept
        : owner_(other.owner_),
          gen_(other.gen_),
          half_open_(other.half_open_),
          armed_(other.armed_) {
        other.owner_ = nullptr;
        other.gen_ = 0u;
        other.half_open_ = false;
        other.armed_ = false;
    }

    BreakerPermit& operator=(BreakerPermit&& other) noexcept {
        if (this != &other) {
            release_neutral();
            owner_ = other.owner_;
            gen_ = other.gen_;
            half_open_ = other.half_open_;
            armed_ = other.armed_;
            other.owner_ = nullptr;
            other.gen_ = 0u;
            other.half_open_ = false;
            other.armed_ = false;
        }
        return *this;
    }

    ~BreakerPermit() noexcept {
        release_neutral();
    }

    [[nodiscard]] bool allowed() const noexcept { return armed_; }
    [[nodiscard]] explicit operator bool() const noexcept { return armed_; }
    [[nodiscard]] bool is_half_open_probe() const noexcept { return half_open_; }
    [[nodiscard]] uint64_t generation() const noexcept { return gen_; }

    void record_success(uint64_t now_ns) noexcept;
    void record_success() noexcept;
    void record_failure(uint64_t now_ns) noexcept;
    void record_failure() noexcept;
    void release_neutral() noexcept;

private:
    friend class CircuitBreaker;

    constexpr BreakerPermit(CircuitBreaker* owner, uint64_t gen, bool half_open) noexcept
        : owner_(owner), gen_(gen), half_open_(half_open), armed_(true) {}

    CircuitBreaker* owner_ = nullptr;
    uint64_t gen_ = 0u;
    bool half_open_ = false;
    bool armed_ = false;
};

/**
 * Lock-free, zero-allocation 3-state circuit breaker (Closed / Open / HalfOpen).
 *
 * Packed 64-bit atomic state word:
 *   bits [1:0]  : state (Closed=0, Open=1, HalfOpen=2)
 *   bits [15:2] : half_open_inflight (14 bits, max 16383)
 *   bits [63:16]: open_gen (48 bits, monotonic per Open transition)
 *
 * Zero hidden timer threads: Open -> HalfOpen occurs lazily in try_enter(now_ns).
 */
class CircuitBreaker {
public:
    static constexpr std::size_t kMaxBuckets = 16u;
    static constexpr uint32_t kMaxHalfOpenProbes = 16383u;

    static_assert(std::atomic<uint64_t>::is_always_lock_free,
                  "CircuitBreaker requires lock-free 64-bit atomics");

    constexpr CircuitBreaker() noexcept = default;
    CircuitBreaker(const CircuitBreaker&) = delete;
    CircuitBreaker& operator=(const CircuitBreaker&) = delete;
    CircuitBreaker(CircuitBreaker&&) = delete;
    CircuitBreaker& operator=(CircuitBreaker&&) = delete;
    ~CircuitBreaker() noexcept = default;

    [[nodiscard]] static bool validate(const CircuitBreakerConfig& cfg) noexcept {
        const uint64_t max_window_requests =
            static_cast<uint64_t>(cfg.bucket_count) * static_cast<uint64_t>(kBucketCountMask);
        return cfg.bucket_duration_ns > 0u &&
               cfg.bucket_count >= 1u && cfg.bucket_count <= kMaxBuckets &&
               cfg.min_requests >= 1u &&
               static_cast<uint64_t>(cfg.min_requests) <= max_window_requests &&
               cfg.failure_rate_permille >= 1u && cfg.failure_rate_permille <= 1000u &&
               cfg.open_duration_ns > 0u &&
               cfg.max_half_open_probes >= 1u && cfg.max_half_open_probes <= kMaxHalfOpenProbes &&
               cfg.half_open_success_threshold >= 1u &&
               cfg.half_open_success_threshold <= kMaxHalfOpenProbes;
    }

    [[nodiscard]] sluice::cxx::Status init(const CircuitBreakerConfig& cfg = {}) noexcept {
        if (!validate(cfg)) {
            return sluice::cxx::Error::invalid_arg;
        }
        cfg_ = cfg;
        if (valid_) {
            reset();
        } else {
            state_.store(pack_state(BreakerState::closed, 0u, 0u), std::memory_order_release);
            open_until_ns_.store(0u, std::memory_order_relaxed);
            open_until_gen_.store(0u, std::memory_order_release);
            half_open_success_word_.store(0u, std::memory_order_release);
            max_abs_bucket_.store(0u, std::memory_order_release);
            for (std::size_t i = 0u; i < kMaxBuckets; ++i) {
                buckets_[i].store(0u, std::memory_order_release);
            }
            reset_counters();
            valid_ = true;
        }
        return sluice::cxx::Status::ok();
    }

    /// Administrative reset returning the breaker to `Closed` on a fresh
    /// generation. Intended for quiescent resets; concurrent `record_outcome()`
    /// calls racing directly with `reset()` may have their immediate bucket
    /// write cleared before `reset()` finishes zeroing the rolling window.
    void reset() noexcept {
        uint64_t cur = state_.load(std::memory_order_acquire);
        uint64_t next_gen = 0u;
        for (;;) {
            next_gen = (unpack_gen(cur) + 1u) & kGenMask;
            const uint64_t desired = pack_state(BreakerState::closed, 0u, next_gen);
            if (state_.compare_exchange_weak(
                    cur, desired, std::memory_order_acq_rel, std::memory_order_acquire)) {
                break;
            }
        }
        // Do not overwrite open_until_ns_ here: try_enter() strictly gates
        // reads on open_until_gen_ == gen, so skipping the store avoids a
        // lagging reset() clobbering a newer force_open()/trip deadline to 0.
        advance_half_open_success_gen(next_gen);
        max_abs_bucket_.store(0u, std::memory_order_release);
        clear_buckets_for_state(BreakerState::closed, next_gen);
        reset_counters();
    }

    [[nodiscard]] bool valid() const noexcept { return valid_; }
    [[nodiscard]] explicit operator bool() const noexcept { return valid_; }
    [[nodiscard]] const CircuitBreakerConfig& config() const noexcept { return cfg_; }

    [[nodiscard]] BreakerState state() const noexcept {
        return unpack_state(state_.load(std::memory_order_acquire));
    }

    /// Attempts to enter the breaker at monotonic timestamp `now_ns`.
    [[nodiscard]] BreakerPermit try_enter(uint64_t now_ns) noexcept {
        if (!valid_) {
            return BreakerPermit{};
        }
        uint64_t cur = state_.load(std::memory_order_acquire);
        for (;;) {
            const BreakerState st = unpack_state(cur);
            const uint32_t inflight = unpack_inflight(cur);
            const uint64_t gen = unpack_gen(cur);

            if (st == BreakerState::closed) {
                return BreakerPermit(this, gen, false);
            }

            if (st == BreakerState::open) {
                // Two-load generation guard ensures open_until_ns_ belongs to `gen`
                // and prevents premature Open -> HalfOpen while the tripper is publishing.
                const uint64_t pub1 = open_until_gen_.load(std::memory_order_acquire);
                if (pub1 != gen) {
                    rejected_open_.fetch_add(1u, std::memory_order_relaxed);
                    return BreakerPermit{};
                }
                const uint64_t until_ns = open_until_ns_.load(std::memory_order_acquire);
                if (open_until_gen_.load(std::memory_order_relaxed) != gen) {
                    rejected_open_.fetch_add(1u, std::memory_order_relaxed);
                    return BreakerPermit{};
                }
                if (now_ns < until_ns) {
                    rejected_open_.fetch_add(1u, std::memory_order_relaxed);
                    return BreakerPermit{};
                }
                const uint64_t desired = pack_state(BreakerState::half_open, 1u, gen);
                if (state_.compare_exchange_weak(
                        cur, desired, std::memory_order_acq_rel, std::memory_order_acquire)) {
                    return BreakerPermit(this, gen, true);
                }
                continue;
            }

            // HalfOpen: enforce max_half_open_probes concurrency cap.
            if (inflight >= cfg_.max_half_open_probes) {
                rejected_half_open_full_.fetch_add(1u, std::memory_order_relaxed);
                return BreakerPermit{};
            }
            const uint64_t desired = pack_state(BreakerState::half_open, inflight + 1u, gen);
            if (state_.compare_exchange_weak(
                    cur, desired, std::memory_order_acq_rel, std::memory_order_acquire)) {
                return BreakerPermit(this, gen, true);
            }
        }
    }

    [[nodiscard]] BreakerPermit try_enter_now() noexcept {
        return try_enter(detail::monotonic_now_ns());
    }

    /// Manually trips the breaker Open until `now_ns + open_duration_ns`.
    void force_open(uint64_t now_ns) noexcept {
        if (!valid_) {
            return;
        }
        uint64_t cur = state_.load(std::memory_order_acquire);
        for (;;) {
            const uint64_t gen = unpack_gen(cur);
            const uint64_t next_gen = (gen + 1u) & kGenMask;
            const uint64_t desired = pack_state(BreakerState::open, 0u, next_gen);
            if (state_.compare_exchange_weak(
                    cur, desired, std::memory_order_acq_rel, std::memory_order_acquire)) {
                publish_open_until(now_ns, next_gen);
                transitions_to_open_.fetch_add(1u, std::memory_order_relaxed);
                return;
            }
        }
    }

    [[nodiscard]] CircuitBreakerStats stats() const noexcept {
        const uint64_t cur = state_.load(std::memory_order_acquire);
        CircuitBreakerStats out{};
        out.state = unpack_state(cur);
        out.half_open_inflight = unpack_inflight(cur);
        out.open_gen = unpack_gen(cur);
        out.transitions_to_open = transitions_to_open_.load(std::memory_order_relaxed);
        out.transitions_to_closed = transitions_to_closed_.load(std::memory_order_relaxed);
        out.rejected_open = rejected_open_.load(std::memory_order_relaxed);
        out.rejected_half_open_full = rejected_half_open_full_.load(std::memory_order_relaxed);
        out.probes_succeeded = probes_succeeded_.load(std::memory_order_relaxed);
        out.probes_failed = probes_failed_.load(std::memory_order_relaxed);
        out.probes_aborted = probes_aborted_.load(std::memory_order_relaxed);
        return out;
    }

private:
    friend class BreakerPermit;

    static constexpr uint64_t kStateMask = 0x3ULL;
    static constexpr uint64_t kInflightShift = 2u;
    static constexpr uint64_t kInflightMask = 0x3FFFULL;
    static constexpr uint64_t kGenShift = 16u;
    static constexpr uint64_t kGenMask = (uint64_t{1u} << 48u) - 1u;

    static constexpr uint32_t kBucketCountMask = 0xFFFFFu;
    static constexpr uint64_t kBucketTotalShift = 20u;
    static constexpr uint64_t kBucketTimeShift = 40u;
    static constexpr uint32_t kBucketTimeMask = 0x3FFFu;  // 14-bit monotonic time-slice tag.
    static constexpr uint64_t kBucketGenShift = 54u;
    static constexpr uint32_t kBucketGenMask = 0x3FFu;    // 10-bit generation tag.

    static constexpr uint32_t kSuccessCountMask = 0xFFFFu;
    static constexpr uint64_t kSuccessGenShift = 16u;

    [[nodiscard]] static constexpr uint64_t pack_state(
        BreakerState st, uint32_t inflight, uint64_t gen) noexcept {
        return (static_cast<uint64_t>(st) & kStateMask) |
               ((static_cast<uint64_t>(inflight) & kInflightMask) << kInflightShift) |
               ((gen & kGenMask) << kGenShift);
    }

    [[nodiscard]] static constexpr BreakerState unpack_state(uint64_t word) noexcept {
        return static_cast<BreakerState>(word & kStateMask);
    }

    [[nodiscard]] static constexpr uint32_t unpack_inflight(uint64_t word) noexcept {
        return static_cast<uint32_t>((word >> kInflightShift) & kInflightMask);
    }

    [[nodiscard]] static constexpr uint64_t unpack_gen(uint64_t word) noexcept {
        return (word >> kGenShift) & kGenMask;
    }

    [[nodiscard]] static constexpr uint32_t bucket_gen_tag(uint64_t gen) noexcept {
        return static_cast<uint32_t>(gen & kBucketGenMask);
    }

    [[nodiscard]] static constexpr uint32_t bucket_time_tag(uint64_t abs_bucket) noexcept {
        return static_cast<uint32_t>(abs_bucket & kBucketTimeMask);
    }

    [[nodiscard]] static constexpr uint32_t unpack_bucket_gen(uint64_t word) noexcept {
        return static_cast<uint32_t>((word >> kBucketGenShift) & kBucketGenMask);
    }

    [[nodiscard]] static constexpr uint32_t unpack_bucket_time(uint64_t word) noexcept {
        return static_cast<uint32_t>((word >> kBucketTimeShift) & kBucketTimeMask);
    }

    [[nodiscard]] static constexpr uint32_t unpack_bucket_total(uint64_t word) noexcept {
        return static_cast<uint32_t>((word >> kBucketTotalShift) & kBucketCountMask);
    }

    [[nodiscard]] static constexpr uint64_t pack_bucket(
        uint32_t gen_tag, uint32_t time_tag, uint32_t total, uint32_t failures) noexcept {
        return (static_cast<uint64_t>(gen_tag & kBucketGenMask) << kBucketGenShift) |
               (static_cast<uint64_t>(time_tag & kBucketTimeMask) << kBucketTimeShift) |
               ((static_cast<uint64_t>(total) & kBucketCountMask) << kBucketTotalShift) |
               (static_cast<uint64_t>(failures) & kBucketCountMask);
    }

    void reset_counters() noexcept {
        transitions_to_open_.store(0u, std::memory_order_relaxed);
        transitions_to_closed_.store(0u, std::memory_order_relaxed);
        rejected_open_.store(0u, std::memory_order_relaxed);
        rejected_half_open_full_.store(0u, std::memory_order_relaxed);
        probes_succeeded_.store(0u, std::memory_order_relaxed);
        probes_failed_.store(0u, std::memory_order_relaxed);
        probes_aborted_.store(0u, std::memory_order_relaxed);
    }

    void clear_buckets_for_state(BreakerState expected_state, uint64_t gen) noexcept {
        const uint32_t g_tag = bucket_gen_tag(gen);
        const uint64_t empty_for_gen = pack_bucket(g_tag, 0u, 0u, 0u);
        for (std::size_t i = 0u; i < kMaxBuckets; ++i) {
            uint64_t b = buckets_[i].load(std::memory_order_acquire);
            for (;;) {
                const uint64_t cur_st = state_.load(std::memory_order_acquire);
                if (unpack_state(cur_st) != expected_state || unpack_gen(cur_st) != gen) {
                    return;
                }
                if (b == empty_for_gen) {
                    break;
                }
                if (buckets_[i].compare_exchange_weak(
                        b, empty_for_gen, std::memory_order_acq_rel, std::memory_order_acquire)) {
                    break;
                }
            }
        }
    }

    void advance_half_open_success_gen(uint64_t gen) noexcept {
        uint64_t w = half_open_success_word_.load(std::memory_order_acquire);
        for (;;) {
            const uint64_t w_gen = w >> kSuccessGenShift;
            if (w_gen == gen || is_gen_newer(w_gen, gen)) {
                return;
            }
            const uint64_t desired = (gen << kSuccessGenShift);
            if (half_open_success_word_.compare_exchange_weak(
                    w, desired, std::memory_order_acq_rel, std::memory_order_acquire)) {
                return;
            }
        }
    }

    void publish_open_until(uint64_t now_ns, uint64_t gen) noexcept {
        const uint64_t target_until = detail::sat_add_u64(now_ns, cfg_.open_duration_ns);
        uint64_t cur_until = open_until_ns_.load(std::memory_order_relaxed);
        while (target_until > cur_until &&
               !open_until_ns_.compare_exchange_weak(
                   cur_until, target_until, std::memory_order_release, std::memory_order_relaxed)) {
        }
        uint64_t cur_gen = open_until_gen_.load(std::memory_order_acquire);
        while (is_gen_newer(gen, cur_gen) &&
               !open_until_gen_.compare_exchange_weak(
                   cur_gen, gen, std::memory_order_release, std::memory_order_acquire)) {
        }
    }

    [[nodiscard]] static constexpr bool is_gen_newer(uint64_t a, uint64_t b) noexcept {
        const uint64_t diff = (a - b) & kGenMask;
        return diff != 0u && (diff & (uint64_t{1u} << 47u)) == 0u;
    }

    void on_permit_success(uint64_t gen, bool half_open, uint64_t now_ns) noexcept {
        if (half_open) {
            on_half_open_success(gen);
        } else {
            record_closed_outcome(gen, false, now_ns);
        }
    }

    void on_permit_failure(uint64_t gen, bool half_open, uint64_t now_ns) noexcept {
        if (half_open) {
            on_half_open_failure(gen, now_ns);
        } else {
            record_closed_outcome(gen, true, now_ns);
        }
    }

    void on_permit_abort(uint64_t gen, bool half_open) noexcept {
        if (!half_open) {
            return;
        }
        uint64_t cur = state_.load(std::memory_order_acquire);
        for (;;) {
            if (unpack_state(cur) != BreakerState::half_open || unpack_gen(cur) != gen) {
                return; // Stale permit from an earlier generation.
            }
            const uint32_t inflight = unpack_inflight(cur);
            const uint32_t next_inflight = (inflight > 0u) ? (inflight - 1u) : 0u;
            const uint64_t desired = pack_state(BreakerState::half_open, next_inflight, gen);
            if (state_.compare_exchange_weak(
                    cur, desired, std::memory_order_acq_rel, std::memory_order_acquire)) {
                probes_aborted_.fetch_add(1u, std::memory_order_relaxed);
                return;
            }
        }
    }

    void on_half_open_success(uint64_t gen) noexcept {
        uint64_t cur = state_.load(std::memory_order_acquire);
        if (unpack_state(cur) != BreakerState::half_open || unpack_gen(cur) != gen) {
            return;
        }
        const uint32_t succ_count = bump_half_open_successes(gen);
        if (succ_count == 0u) {
            return; // Superseded by a newer generation.
        }
        if (succ_count == cfg_.half_open_success_threshold) {
            // Clear all buckets to empty_for_gen while still HalfOpen(gen) so no Closed(gen)
            // permit can observe stale counts even across exact multiples of 1024 opens.
            clear_buckets_for_state(BreakerState::half_open, gen);
            cur = state_.load(std::memory_order_acquire);
            for (;;) {
                if (unpack_state(cur) != BreakerState::half_open || unpack_gen(cur) != gen) {
                    return;
                }
                const uint64_t desired = pack_state(BreakerState::closed, 0u, gen);
                if (state_.compare_exchange_weak(
                        cur, desired, std::memory_order_acq_rel, std::memory_order_acquire)) {
                    probes_succeeded_.fetch_add(1u, std::memory_order_relaxed);
                    transitions_to_closed_.fetch_add(1u, std::memory_order_relaxed);
                    return;
                }
            }
        }
        for (;;) {
            if (unpack_state(cur) != BreakerState::half_open || unpack_gen(cur) != gen) {
                return;
            }
            const uint32_t inflight = unpack_inflight(cur);
            const uint32_t next_inflight = (inflight > 0u) ? (inflight - 1u) : 0u;
            const uint64_t desired = pack_state(BreakerState::half_open, next_inflight, gen);
            if (state_.compare_exchange_weak(
                    cur, desired, std::memory_order_acq_rel, std::memory_order_acquire)) {
                probes_succeeded_.fetch_add(1u, std::memory_order_relaxed);
                return;
            }
        }
    }

    /// Returns updated consecutive success count for `gen`, or 0 if superseded by newer gen.
    [[nodiscard]] uint32_t bump_half_open_successes(uint64_t gen) noexcept {
        uint64_t w = half_open_success_word_.load(std::memory_order_acquire);
        for (;;) {
            const uint64_t w_gen = w >> kSuccessGenShift;
            const uint32_t w_cnt = static_cast<uint32_t>(w & kSuccessCountMask);
            if (w_gen != gen) {
                // Only advance if this is the first success for a newer generation.
                if (is_gen_newer(w_gen, gen)) {
                    return 0u;
                }
                const uint64_t desired = (gen << kSuccessGenShift) | 1ULL;
                if (half_open_success_word_.compare_exchange_weak(
                        w, desired, std::memory_order_acq_rel, std::memory_order_acquire)) {
                    return 1u;
                }
                continue;
            }
            const uint32_t next_cnt = (w_cnt < kSuccessCountMask) ? (w_cnt + 1u) : w_cnt;
            const uint64_t desired = (gen << kSuccessGenShift) | static_cast<uint64_t>(next_cnt);
            if (half_open_success_word_.compare_exchange_weak(
                    w, desired, std::memory_order_acq_rel, std::memory_order_acquire)) {
                return next_cnt;
            }
        }
    }

    void on_half_open_failure(uint64_t gen, uint64_t now_ns) noexcept {
        uint64_t cur = state_.load(std::memory_order_acquire);
        for (;;) {
            if (unpack_state(cur) != BreakerState::half_open || unpack_gen(cur) != gen) {
                return; // Stale probe; never reopen a newer epoch.
            }
            const uint64_t next_gen = (gen + 1u) & kGenMask;
            const uint64_t desired = pack_state(BreakerState::open, 0u, next_gen);
            if (state_.compare_exchange_weak(
                    cur, desired, std::memory_order_acq_rel, std::memory_order_acquire)) {
                publish_open_until(now_ns, next_gen);
                probes_failed_.fetch_add(1u, std::memory_order_relaxed);
                transitions_to_open_.fetch_add(1u, std::memory_order_relaxed);
                return;
            }
        }
    }

    void record_closed_outcome(uint64_t gen, bool is_failure, uint64_t now_ns) noexcept {
        const uint64_t st_word = state_.load(std::memory_order_acquire);
        if (unpack_state(st_word) != BreakerState::closed || unpack_gen(st_word) != gen) {
            return;
        }

        const uint64_t abs_bucket = now_ns / cfg_.bucket_duration_ns;
        const std::size_t idx = static_cast<std::size_t>(abs_bucket % cfg_.bucket_count);
        const uint32_t g_tag = bucket_gen_tag(gen);
        const uint32_t t_tag = bucket_time_tag(abs_bucket);
        const uint64_t win_len = static_cast<uint64_t>(cfg_.bucket_count);
        constexpr uint64_t kLargeJumpThreshold =
            static_cast<uint64_t>(kBucketTimeMask) + 1u - static_cast<uint64_t>(kMaxBuckets);

        // Advance the 64-bit monotonic high-water mark before writing buckets_[idx].
        // If an idle gap could wrap the 14-bit time_tag onto a previously active bucket,
        // clear stale buckets belonging to this generation before publishing the new mark.
        uint64_t latest = max_abs_bucket_.load(std::memory_order_acquire);
        if (abs_bucket > latest && (abs_bucket - latest) >= kLargeJumpThreshold) {
            const uint64_t empty_for_gen = pack_bucket(g_tag, 0u, 0u, 0u);
            for (std::size_t i = 0u; i < kMaxBuckets; ++i) {
                uint64_t b = buckets_[i].load(std::memory_order_acquire);
                for (;;) {
                    const uint64_t cur_st = state_.load(std::memory_order_acquire);
                    if (unpack_state(cur_st) != BreakerState::closed || unpack_gen(cur_st) != gen) {
                        return;
                    }
                    if (max_abs_bucket_.load(std::memory_order_acquire) != latest) {
                        break;
                    }
                    if (unpack_bucket_gen(b) != g_tag || unpack_bucket_total(b) == 0u) {
                        break;
                    }
                    if (buckets_[i].compare_exchange_weak(
                            b, empty_for_gen, std::memory_order_acq_rel, std::memory_order_acquire)) {
                        break;
                    }
                }
            }
            latest = max_abs_bucket_.load(std::memory_order_acquire);
        }
        while (abs_bucket > latest) {
            const uint64_t cur_st = state_.load(std::memory_order_acquire);
            if (unpack_state(cur_st) != BreakerState::closed || unpack_gen(cur_st) != gen) {
                return;
            }
            if (max_abs_bucket_.compare_exchange_weak(
                    latest, abs_bucket, std::memory_order_acq_rel, std::memory_order_acquire)) {
                latest = abs_bucket;
                break;
            }
        }
        if (latest >= win_len && abs_bucket <= (latest - win_len)) {
            return; // Strictly older than every active bucket in the sliding window.
        }

        uint64_t b = buckets_[idx].load(std::memory_order_acquire);
        for (;;) {
            // Re-verify full 48-bit generation & 64-bit time window AFTER loading `b`:
            // any newer generation/window writer published state_/max_abs_bucket_ with release
            // before writing buckets_[idx], so stale writers always observe the newer epoch.
            const uint64_t cur_st = state_.load(std::memory_order_acquire);
            if (unpack_state(cur_st) != BreakerState::closed || unpack_gen(cur_st) != gen) {
                return;
            }
            const uint64_t cur_latest = max_abs_bucket_.load(std::memory_order_acquire);
            if (cur_latest >= win_len && abs_bucket <= (cur_latest - win_len)) {
                return;
            }

            const uint32_t cur_g = unpack_bucket_gen(b);
            const uint32_t cur_t = unpack_bucket_time(b);
            const uint32_t cur_total = unpack_bucket_total(b);

            uint32_t total = 0u;
            uint32_t failures = 0u;
            if (cur_g == g_tag && cur_total > 0u && cur_t == t_tag) {
                total = cur_total;
                failures = static_cast<uint32_t>(b & kBucketCountMask);
            }
            if (total < kBucketCountMask) {
                ++total;
            }
            if (is_failure && failures < kBucketCountMask) {
                ++failures;
            }
            const uint64_t desired = pack_bucket(g_tag, t_tag, total, failures);
            if (buckets_[idx].compare_exchange_weak(
                    b, desired, std::memory_order_acq_rel, std::memory_order_acquire)) {
                break;
            }
        }

        if (!is_failure) {
            return;
        }

        uint64_t win_total = 0u;
        uint64_t win_failures = 0u;
        for (uint32_t i = 0u; i < cfg_.bucket_count; ++i) {
            if (static_cast<uint64_t>(i) > abs_bucket) {
                break;
            }
            const uint64_t b_abs = abs_bucket - static_cast<uint64_t>(i);
            const std::size_t b_idx = static_cast<std::size_t>(b_abs % cfg_.bucket_count);
            const uint32_t expected_t = bucket_time_tag(b_abs);
            const uint64_t val = buckets_[b_idx].load(std::memory_order_acquire);
            const uint32_t v_total = unpack_bucket_total(val);
            if (v_total > 0u &&
                unpack_bucket_gen(val) == g_tag &&
                unpack_bucket_time(val) == expected_t) {
                win_total += v_total;
                win_failures += val & kBucketCountMask;
            }
        }

        if (win_total >= cfg_.min_requests &&
            win_failures * 1000u >= win_total * static_cast<uint64_t>(cfg_.failure_rate_permille)) {
            uint64_t cur = state_.load(std::memory_order_acquire);
            if (unpack_state(cur) == BreakerState::closed && unpack_gen(cur) == gen) {
                const uint64_t next_gen = (gen + 1u) & kGenMask;
                const uint64_t desired = pack_state(BreakerState::open, 0u, next_gen);
                if (state_.compare_exchange_strong(
                        cur, desired, std::memory_order_acq_rel, std::memory_order_acquire)) {
                    publish_open_until(now_ns, next_gen);
                    transitions_to_open_.fetch_add(1u, std::memory_order_relaxed);
                }
            }
        }
    }

    alignas(detail::kCacheLineBytes) std::atomic<uint64_t> state_{0u};
    std::atomic<uint64_t> open_until_ns_{0u};
    std::atomic<uint64_t> open_until_gen_{0u};
    std::atomic<uint64_t> half_open_success_word_{0u};
    std::atomic<uint64_t> max_abs_bucket_{0u};

    alignas(detail::kCacheLineBytes) std::array<std::atomic<uint64_t>, kMaxBuckets> buckets_{};

    std::atomic<uint64_t> transitions_to_open_{0u};
    std::atomic<uint64_t> transitions_to_closed_{0u};
    std::atomic<uint64_t> rejected_open_{0u};
    std::atomic<uint64_t> rejected_half_open_full_{0u};
    std::atomic<uint64_t> probes_succeeded_{0u};
    std::atomic<uint64_t> probes_failed_{0u};
    std::atomic<uint64_t> probes_aborted_{0u};

    CircuitBreakerConfig cfg_{};
    bool valid_ = false;
};

inline void BreakerPermit::record_success(uint64_t now_ns) noexcept {
    if (!armed_) {
        return;
    }
    CircuitBreaker* const owner = owner_;
    const uint64_t gen = gen_;
    const bool half_open = half_open_;
    owner_ = nullptr;
    armed_ = false;
    owner->on_permit_success(gen, half_open, now_ns);
}

inline void BreakerPermit::record_success() noexcept {
    record_success(detail::monotonic_now_ns());
}

inline void BreakerPermit::record_failure(uint64_t now_ns) noexcept {
    if (!armed_) {
        return;
    }
    CircuitBreaker* const owner = owner_;
    const uint64_t gen = gen_;
    const bool half_open = half_open_;
    owner_ = nullptr;
    armed_ = false;
    owner->on_permit_failure(gen, half_open, now_ns);
}

inline void BreakerPermit::record_failure() noexcept {
    record_failure(detail::monotonic_now_ns());
}

inline void BreakerPermit::release_neutral() noexcept {
    if (!armed_) {
        return;
    }
    CircuitBreaker* const owner = owner_;
    const uint64_t gen = gen_;
    const bool half_open = half_open_;
    owner_ = nullptr;
    armed_ = false;
    owner->on_permit_abort(gen, half_open);
}

} // namespace control
} // namespace sluice

#endif // SLUICE_CONTROL_CIRCUIT_BREAKER_HPP
