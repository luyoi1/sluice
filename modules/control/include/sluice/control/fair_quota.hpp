#ifndef SLUICE_CONTROL_FAIR_QUOTA_HPP
#define SLUICE_CONTROL_FAIR_QUOTA_HPP

#include <sluice/control/detail.hpp>
#include <sluice/cxx/expected.hpp>

#include <array>
#include <cstddef>
#include <cstdint>
#include <limits>

namespace sluice {
namespace control {

struct TenantQuotaConfig {
    uint32_t weight = 1u;                    ///< Relative share weight for unreserved capacity (> 0).
    uint64_t guaranteed_units_per_sec = 0u;  ///< Minimum guaranteed rate (units/sec).
    uint64_t max_burst_units = 0u;           ///< Per-tenant token bucket burst cap (> 0).
};

struct FairQuotaConfig {
    uint64_t total_units_per_sec = 1000u;  ///< Aggregate shared capacity (units/sec, > 0).
    uint64_t shared_burst_units = 1000u;   ///< Shared pool burst cap (> 0).
    bool work_conserving = true;           ///< true = borrow idle shared capacity; false = strict isolation.
};

struct TenantQuotaStats {
    bool registered = false;
    uint32_t weight = 0u;
    uint64_t guaranteed_units_per_sec = 0u;
    uint64_t effective_rate_per_sec = 0u;
    uint64_t max_burst_units = 0u;
    uint64_t available_units = 0u;
    uint64_t acquired_units = 0u;
    uint64_t borrowed_units = 0u;
    uint64_t rejected_requests = 0u;
};

namespace detail {

inline constexpr uint64_t kNsPerSec = 1'000'000'000ULL;

/// Computes q = (a * b + carry) / d and r = (a * b + carry) % d without 64-bit overflow.
/// Returns false if d == 0 or quotient exceeds UINT64_MAX.
[[nodiscard]] constexpr bool mul_add_divmod_u64(
    uint64_t a, uint64_t b, uint64_t carry, uint64_t d,
    uint64_t& out_q, uint64_t& out_r) noexcept {
    if (d == 0u) {
        out_q = 0u;
        out_r = 0u;
        return false;
    }
#if defined(__SIZEOF_INT128__)
    const sluice_u128_t num =
        static_cast<sluice_u128_t>(a) * static_cast<sluice_u128_t>(b) +
        static_cast<sluice_u128_t>(carry);
    const sluice_u128_t q = num / static_cast<sluice_u128_t>(d);
    const sluice_u128_t r = num % static_cast<sluice_u128_t>(d);
    const uint64_t max_v = (std::numeric_limits<uint64_t>::max)();
    if (q > static_cast<sluice_u128_t>(max_v)) {
        out_q = max_v;
        out_r = 0u;
        return false;
    }
    out_q = static_cast<uint64_t>(q);
    out_r = static_cast<uint64_t>(r);
    return true;
#else
    U128 prod = mul_u64_u64(a, b);
    const uint64_t max_v = (std::numeric_limits<uint64_t>::max)();
    if (carry > (max_v - prod.lo)) {
        if (prod.hi == max_v) {
            out_q = max_v;
            out_r = 0u;
            return false;
        }
        ++prod.hi;
    }
    prod.lo += carry;
    if (prod.hi >= d) {
        out_q = max_v;
        out_r = 0u;
        return false;
    }
    uint64_t rem = prod.hi;
    uint64_t q = 0u;
    for (int i = 63; i >= 0; --i) {
        const uint64_t bit = (prod.lo >> static_cast<unsigned>(i)) & 1ULL;
        const bool hi_carry = (rem >> 63u) != 0u;
        rem = (rem << 1u) | bit;
        if (hi_carry || rem >= d) {
            rem -= d;
            q |= (uint64_t{1u} << static_cast<unsigned>(i));
        }
    }
    out_q = q;
    out_r = rem;
    return true;
#endif
}

struct LazyTokenBucket {
    uint64_t tokens = 0u;
    uint64_t frac_num = 0u;  ///< Sub-unit remainder in [0, kNsPerSec - 1].
    uint64_t last_ns = 0u;
    bool initialized = false;

    void refill(uint64_t now_ns, uint64_t rate_per_sec, uint64_t max_burst) noexcept {
        if (!initialized) {
            last_ns = now_ns;
            initialized = true;
            return;
        }
        if (now_ns <= last_ns) {
            return;
        }
        const uint64_t elapsed = now_ns - last_ns;
        last_ns = now_ns;
        if (tokens >= max_burst) {
            tokens = max_burst;
            frac_num = 0u;
            return;
        }
        if (rate_per_sec == 0u) {
            return;
        }
        uint64_t added = 0u;
        uint64_t rem = 0u;
        const bool ok = mul_add_divmod_u64(elapsed, rate_per_sec, frac_num, kNsPerSec, added, rem);
        const uint64_t headroom = max_burst - tokens;
        if (!ok || added >= headroom) {
            tokens = max_burst;
            frac_num = 0u;
        } else {
            tokens += added;
            frac_num = rem;
        }
    }

    void refill_with_debt(
        uint64_t now_ns, uint64_t rate_per_sec, uint64_t max_burst, uint64_t& debt) noexcept {
        if (!initialized) {
            last_ns = now_ns;
            initialized = true;
            return;
        }
        if (now_ns <= last_ns) {
            return;
        }
        const uint64_t elapsed = now_ns - last_ns;
        last_ns = now_ns;
        if (debt == 0u && tokens >= max_burst) {
            tokens = max_burst;
            frac_num = 0u;
            return;
        }
        if (rate_per_sec == 0u) {
            return;
        }
        uint64_t added = 0u;
        uint64_t rem = 0u;
        const bool ok = mul_add_divmod_u64(elapsed, rate_per_sec, frac_num, kNsPerSec, added, rem);
        if (!ok) {
            debt = 0u;
            tokens = max_burst;
            frac_num = 0u;
            return;
        }
        if (debt > 0u) {
            if (added <= debt) {
                debt -= added;
                frac_num = rem;
                return;
            }
            added -= debt;
            debt = 0u;
        }
        const uint64_t headroom = (tokens < max_burst) ? (max_burst - tokens) : 0u;
        if (added >= headroom) {
            tokens = max_burst;
            frac_num = 0u;
        } else {
            tokens += added;
            frac_num = rem;
        }
    }

    [[nodiscard]] uint64_t projected_tokens(
        uint64_t now_ns, uint64_t rate_per_sec, uint64_t max_burst) const noexcept {
        LazyTokenBucket copy = *this;
        copy.refill(now_ns, rate_per_sec, max_burst);
        return copy.tokens;
    }
};

} // namespace detail

/**
 * Fixed-inline-capacity weighted multi-tenant fair quota allocator (`MaxTenants` in [1, 1024]).
 *
 * Stores all tenant state in an inline `std::array` (zero heap allocations, zero hidden threads).
 * Supports O(1) per-tenant `try_acquire()` with exact sub-unit nanosecond lazy refill in both:
 *   - Work-Conserving mode: active tenants may borrow idle aggregate capacity from the shared pool
 *     while every tenant's own guaranteed + weighted fair share remains protected from starvation.
 *   - Non-Work-Conserving mode: strict per-tenant isolation capped at each tenant's own bucket.
 */
template <std::size_t MaxTenants>
class WeightedFairQuota {
public:
    static_assert(MaxTenants >= 1u && MaxTenants <= 1024u,
                  "WeightedFairQuota MaxTenants must be in [1, 1024]");

    static constexpr std::size_t kMaxTenants = MaxTenants;

    constexpr WeightedFairQuota() noexcept = default;

    [[nodiscard]] static constexpr bool validate(const FairQuotaConfig& cfg) noexcept {
        return cfg.total_units_per_sec > 0u && cfg.shared_burst_units > 0u;
    }

    [[nodiscard]] static sluice::cxx::Expected<WeightedFairQuota, sluice::cxx::Error>
    create(const FairQuotaConfig& cfg = {}) noexcept {
        WeightedFairQuota q;
        const auto st = q.init(cfg);
        if (!st) {
            return st.error();
        }
        return q;
    }

    [[nodiscard]] sluice::cxx::Status init(const FairQuotaConfig& cfg = {}) noexcept {
        if (!validate(cfg)) {
            return sluice::cxx::Error::invalid_arg;
        }
        cfg_ = cfg;
        valid_ = true;
        reset_all();
        return sluice::cxx::Status::ok();
    }

    /// Resets all buckets and statistics while preserving registered tenant configurations.
    void reset() noexcept {
        if (!valid_) {
            return;
        }
        shared_bucket_ = detail::LazyTokenBucket{cfg_.shared_burst_units, 0u, 0u, false};
        shared_debt_ = 0u;
        for (std::size_t i = 0u; i < MaxTenants; ++i) {
            if (slots_[i].registered) {
                slots_[i].bucket = detail::LazyTokenBucket{slots_[i].max_burst_units, 0u, 0u, false};
                slots_[i].acquired_units = 0u;
                slots_[i].borrowed_units = 0u;
                slots_[i].rejected_requests = 0u;
            }
        }
    }

    [[nodiscard]] bool valid() const noexcept { return valid_; }
    [[nodiscard]] explicit operator bool() const noexcept { return valid_; }
    [[nodiscard]] const FairQuotaConfig& config() const noexcept { return cfg_; }
    [[nodiscard]] std::size_t active_tenants() const noexcept { return active_tenants_; }
    [[nodiscard]] uint64_t total_weight() const noexcept { return total_weight_; }
    [[nodiscard]] uint64_t total_guaranteed_units_per_sec() const noexcept { return total_guaranteed_; }
    [[nodiscard]] uint64_t shared_debt() const noexcept { return shared_debt_; }

    /// Registers or reconfigures `tenant_id` in `[0, MaxTenants)`.
    [[nodiscard]] sluice::cxx::Status configure_tenant(
        uint32_t tenant_id, const TenantQuotaConfig& tcfg) noexcept {
        if (!valid_ || tenant_id >= MaxTenants ||
            tcfg.weight == 0u || tcfg.max_burst_units == 0u) {
            return sluice::cxx::Error::invalid_arg;
        }
        TenantSlot& slot = slots_[tenant_id];
        const uint64_t base_guaranteed =
            slot.registered ? (total_guaranteed_ - slot.guaranteed_units_per_sec) : total_guaranteed_;
        if (tcfg.guaranteed_units_per_sec > (cfg_.total_units_per_sec - base_guaranteed)) {
            return sluice::cxx::Error::invalid_arg;
        }
        const uint64_t base_weight =
            slot.registered ? (total_weight_ - static_cast<uint64_t>(slot.weight)) : total_weight_;

        total_guaranteed_ = base_guaranteed + tcfg.guaranteed_units_per_sec;
        total_weight_ = base_weight + static_cast<uint64_t>(tcfg.weight);

        if (!slot.registered) {
            slot.registered = true;
            slot.weight = tcfg.weight;
            slot.guaranteed_units_per_sec = tcfg.guaranteed_units_per_sec;
            slot.max_burst_units = tcfg.max_burst_units;
            slot.bucket = detail::LazyTokenBucket{tcfg.max_burst_units, 0u, 0u, false};
            slot.acquired_units = 0u;
            slot.borrowed_units = 0u;
            slot.rejected_requests = 0u;
            ++active_tenants_;
        } else {
            slot.weight = tcfg.weight;
            slot.guaranteed_units_per_sec = tcfg.guaranteed_units_per_sec;
            slot.max_burst_units = tcfg.max_burst_units;
            if (slot.bucket.tokens > tcfg.max_burst_units) {
                slot.bucket.tokens = tcfg.max_burst_units;
            }
            slot.bucket.frac_num = 0u;
        }
        return sluice::cxx::Status::ok();
    }

    /// Removes a previously registered tenant.
    [[nodiscard]] sluice::cxx::Status remove_tenant(uint32_t tenant_id) noexcept {
        if (!valid_ || tenant_id >= MaxTenants || !slots_[tenant_id].registered) {
            return sluice::cxx::Error::invalid_arg;
        }
        TenantSlot& slot = slots_[tenant_id];
        total_weight_ -= static_cast<uint64_t>(slot.weight);
        total_guaranteed_ -= slot.guaranteed_units_per_sec;
        slot = TenantSlot{};
        --active_tenants_;
        return sluice::cxx::Status::ok();
    }

    /// O(1) lazy-refill admission check for `tenant_id` requesting `cost` units at `now_ns`.
    [[nodiscard]] bool try_acquire(uint32_t tenant_id, uint64_t cost, uint64_t now_ns) noexcept {
        if (!valid_ || tenant_id >= MaxTenants || !slots_[tenant_id].registered) {
            return false;
        }
        if (cost == 0u) {
            return true;
        }

        TenantSlot& slot = slots_[tenant_id];
        const uint64_t eff_rate = effective_rate_for(slot);
        slot.bucket.refill(now_ns, eff_rate, slot.max_burst_units);
        shared_bucket_.refill_with_debt(
            now_ns, cfg_.total_units_per_sec, cfg_.shared_burst_units, shared_debt_);

        // 1. Spend from the tenant's own guaranteed + weighted fair share bucket first.
        //    If peers previously borrowed from the shared pool, track the exact deficit
        //    in shared_debt_ so future refills pay it off before permitting new borrowing.
        if (slot.bucket.tokens >= cost) {
            slot.bucket.tokens -= cost;
            if (shared_bucket_.tokens >= cost) {
                shared_bucket_.tokens -= cost;
            } else {
                const uint64_t deficit = cost - shared_bucket_.tokens;
                shared_bucket_.tokens = 0u;
                shared_debt_ = detail::sat_add_u64(shared_debt_, deficit);
            }
            slot.acquired_units = detail::sat_add_u64(slot.acquired_units, cost);
            return true;
        }

        // 2. Work-conserving mode: borrow deficit from idle shared pool only when
        //    no prior overdraft debt remains and aggregate pool covers cost.
        if (cfg_.work_conserving && shared_debt_ == 0u && shared_bucket_.tokens >= cost) {
            const uint64_t borrowed = cost - slot.bucket.tokens;
            slot.bucket.tokens = 0u;
            shared_bucket_.tokens -= cost;
            slot.borrowed_units = detail::sat_add_u64(slot.borrowed_units, borrowed);
            slot.acquired_units = detail::sat_add_u64(slot.acquired_units, cost);
            return true;
        }

        ++slot.rejected_requests;
        return false;
    }

    /// Extended admission check returning `(allowed, retry_after_ns)` without 64-bit overflow.
    struct AcquireResult {
        bool     allowed = false;
        uint64_t retry_after_ns = 0u;
    };

    [[nodiscard]] AcquireResult try_acquire_ex(
        uint32_t tenant_id, uint64_t cost, uint64_t now_ns) noexcept {
        if (!valid_ || tenant_id >= MaxTenants || !slots_[tenant_id].registered) {
            return AcquireResult{false, (std::numeric_limits<uint64_t>::max)()};
        }
        if (cost == 0u) {
            return AcquireResult{true, 0u};
        }
        if (try_acquire(tenant_id, cost, now_ns)) {
            return AcquireResult{true, 0u};
        }
        const TenantSlot& slot = slots_[tenant_id];
        if (cost > slot.max_burst_units &&
            (!cfg_.work_conserving || cost > cfg_.shared_burst_units)) {
            return AcquireResult{false, (std::numeric_limits<uint64_t>::max)()};
        }
        const uint64_t eff_rate = effective_rate_for(slot);
        const uint64_t deficit = detail::sat_sub_u64(cost, slot.bucket.tokens);
        uint64_t wait_ns = (cost <= slot.max_burst_units)
                               ? compute_wait_ns(deficit, eff_rate, slot.bucket.frac_num)
                               : (std::numeric_limits<uint64_t>::max)();
        if (cfg_.work_conserving && cost <= cfg_.shared_burst_units) {
            const uint64_t shared_need = detail::sat_add_u64(
                shared_debt_, detail::sat_sub_u64(cost, shared_bucket_.tokens));
            const uint64_t shared_wait = compute_wait_ns(
                shared_need, cfg_.total_units_per_sec, shared_bucket_.frac_num);
            if (shared_wait < wait_ns) {
                wait_ns = shared_wait;
            }
        }
        return AcquireResult{false, wait_ns};
    }

    [[nodiscard]] AcquireResult try_acquire_ex_now(uint32_t tenant_id, uint64_t cost) noexcept {
        return try_acquire_ex(tenant_id, cost, detail::monotonic_now_ns());
    }

    /// Convenience overload reading slc_monotonic_now_ns().
    [[nodiscard]] bool try_acquire_now(uint32_t tenant_id, uint64_t cost) noexcept {
        return try_acquire(tenant_id, cost, detail::monotonic_now_ns());
    }

    [[nodiscard]] TenantQuotaStats stats(uint32_t tenant_id) const noexcept {
        TenantQuotaStats out{};
        if (!valid_ || tenant_id >= MaxTenants || !slots_[tenant_id].registered) {
            return out;
        }
        const TenantSlot& slot = slots_[tenant_id];
        out.registered = true;
        out.weight = slot.weight;
        out.guaranteed_units_per_sec = slot.guaranteed_units_per_sec;
        out.effective_rate_per_sec = effective_rate_for(slot);
        out.max_burst_units = slot.max_burst_units;
        out.available_units = slot.bucket.tokens;
        out.acquired_units = slot.acquired_units;
        out.borrowed_units = slot.borrowed_units;
        out.rejected_requests = slot.rejected_requests;
        return out;
    }

    [[nodiscard]] TenantQuotaStats stats(uint32_t tenant_id, uint64_t now_ns) const noexcept {
        TenantQuotaStats out = stats(tenant_id);
        if (!out.registered) {
            return out;
        }
        const TenantSlot& slot = slots_[tenant_id];
        out.available_units =
            slot.bucket.projected_tokens(now_ns, out.effective_rate_per_sec, slot.max_burst_units);
        return out;
    }

private:
    struct TenantSlot {
        bool registered = false;
        uint32_t weight = 0u;
        uint64_t guaranteed_units_per_sec = 0u;
        uint64_t max_burst_units = 0u;
        detail::LazyTokenBucket bucket{};
        uint64_t acquired_units = 0u;
        uint64_t borrowed_units = 0u;
        uint64_t rejected_requests = 0u;
    };

    void reset_all() noexcept {
        shared_bucket_ = detail::LazyTokenBucket{cfg_.shared_burst_units, 0u, 0u, false};
        shared_debt_ = 0u;
        total_weight_ = 0u;
        total_guaranteed_ = 0u;
        active_tenants_ = 0u;
        for (std::size_t i = 0u; i < MaxTenants; ++i) {
            slots_[i] = TenantSlot{};
        }
    }

    [[nodiscard]] uint64_t effective_rate_for(const TenantSlot& slot) const noexcept {
        const uint64_t unreserved = detail::sat_sub_u64(cfg_.total_units_per_sec, total_guaranteed_);
        const uint64_t weighted_share =
            (total_weight_ > 0u)
                ? detail::mul_ratio_floor_sat(unreserved, static_cast<uint64_t>(slot.weight), total_weight_)
                : 0u;
        return detail::sat_add_u64(slot.guaranteed_units_per_sec, weighted_share);
    }

    [[nodiscard]] static uint64_t compute_wait_ns(
        uint64_t deficit_units, uint64_t rate_per_sec, uint64_t frac_num) noexcept {
        if (deficit_units == 0u) {
            return 0u;
        }
        if (rate_per_sec == 0u) {
            return (std::numeric_limits<uint64_t>::max)();
        }
        const uint64_t adj_frac = (frac_num < detail::kNsPerSec) ? frac_num : (detail::kNsPerSec - 1u);
        uint64_t q = 0u;
        uint64_t r = 0u;
        if (!detail::mul_add_divmod_u64(deficit_units, detail::kNsPerSec, 0u, 1u, q, r)) {
            const uint64_t sec_ceil = (deficit_units / rate_per_sec) +
                                      ((deficit_units % rate_per_sec) != 0u ? 1u : 0u);
            constexpr uint64_t kMaxSec = (std::numeric_limits<uint64_t>::max)() / detail::kNsPerSec;
            return (sec_ceil >= kMaxSec)
                       ? (std::numeric_limits<uint64_t>::max)()
                       : (sec_ceil * detail::kNsPerSec);
        }
        const uint64_t needed_num = (q > adj_frac) ? (q - adj_frac) : 1u;
        return (needed_num / rate_per_sec) + ((needed_num % rate_per_sec) != 0u ? 1u : 0u);
    }

    FairQuotaConfig cfg_{};
    detail::LazyTokenBucket shared_bucket_{};
    uint64_t shared_debt_ = 0u;
    std::array<TenantSlot, MaxTenants> slots_{};
    uint64_t total_weight_ = 0u;
    uint64_t total_guaranteed_ = 0u;
    std::size_t active_tenants_ = 0u;
    bool valid_ = false;
};

} // namespace control
} // namespace sluice

#endif // SLUICE_CONTROL_FAIR_QUOTA_HPP
