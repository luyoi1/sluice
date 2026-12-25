#ifndef SLUICE_CONTROL_TENANT_QUOTA_HPP
#define SLUICE_CONTROL_TENANT_QUOTA_HPP

#include <sluice/control/detail.hpp>
#include <sluice/cxx/expected.hpp>

#include <array>
#include <atomic>
#include <cstddef>
#include <cstdint>

namespace sluice {
namespace control {

struct TenantConcurrencyStats {
    bool     registered = false;
    uint64_t max_inflight = 0u;
    uint64_t max_bytes = 0u;
    uint64_t current_inflight = 0u;
    uint64_t current_bytes = 0u;
    uint64_t rejected_requests = 0u;
};

/**
 * Lock-free, zero-allocation per-tenant in-flight concurrency & bytes quota.
 *
 * Enforces both per-tenant limits (`max_inflight`, optional `max_bytes`) and global
 * aggregate caps (`total_max_inflight`, optional `total_max_bytes`) using atomic CAS loops
 * over an inline fixed-capacity array (`MaxTenants` in [1, 1024]).
 * Zero heap allocations, zero hidden threads, safe for concurrent multi-thread acquire/release.
 */
template <std::size_t MaxTenants = 64u>
class TenantConcurrencyQuota {
public:
    static_assert(MaxTenants >= 1u && MaxTenants <= 1024u,
                  "TenantConcurrencyQuota MaxTenants must be in [1, 1024]");

    static constexpr std::size_t kMaxTenants = MaxTenants;

    TenantConcurrencyQuota() noexcept = default;
    TenantConcurrencyQuota(const TenantConcurrencyQuota&) = delete;
    TenantConcurrencyQuota& operator=(const TenantConcurrencyQuota&) = delete;

    [[nodiscard]] sluice::cxx::Status init(
        uint64_t total_max_inflight, uint64_t total_max_bytes = 0u) noexcept {
        if (total_max_inflight == 0u) {
            return sluice::cxx::Error::invalid_arg;
        }
        total_max_inflight_ = total_max_inflight;
        total_max_bytes_ = total_max_bytes;
        total_inflight_.store(0u, std::memory_order_relaxed);
        total_bytes_.store(0u, std::memory_order_relaxed);
        for (auto& slot : slots_) {
            slot.registered.store(false, std::memory_order_relaxed);
            slot.max_inflight.store(0u, std::memory_order_relaxed);
            slot.max_bytes.store(0u, std::memory_order_relaxed);
            slot.current_inflight.store(0u, std::memory_order_relaxed);
            slot.current_bytes.store(0u, std::memory_order_relaxed);
            slot.rejected_requests.store(0u, std::memory_order_relaxed);
        }
        valid_ = true;
        return sluice::cxx::Status::ok();
    }

    [[nodiscard]] sluice::cxx::Status configure_tenant(
        std::size_t tenant_id, uint64_t max_inflight, uint64_t max_bytes = 0u) noexcept {
        if (!valid_ || tenant_id >= MaxTenants || max_inflight == 0u) {
            return sluice::cxx::Error::invalid_arg;
        }
        Slot& s = slots_[tenant_id];
        s.max_inflight.store(max_inflight, std::memory_order_relaxed);
        s.max_bytes.store(max_bytes, std::memory_order_relaxed);
        s.registered.store(true, std::memory_order_release);
        return sluice::cxx::Status::ok();
    }

    /// Lock-free atomic reservation of 1 in-flight request + `nbytes` bytes for `tenant_id`.
    [[nodiscard]] bool try_acquire(std::size_t tenant_id, uint64_t nbytes = 0u) noexcept {
        if (!valid_ || tenant_id >= MaxTenants) {
            return false;
        }
        Slot& s = slots_[tenant_id];
        if (!s.registered.load(std::memory_order_acquire)) {
            return false;
        }

        // Step 1: Reserve tenant inflight slot.
        const uint64_t t_max_inf = s.max_inflight.load(std::memory_order_relaxed);
        if (!try_add_bounded(s.current_inflight, 1u, t_max_inf)) {
            s.rejected_requests.fetch_add(1u, std::memory_order_relaxed);
            return false;
        }

        // Step 2: Reserve tenant bytes (if max_bytes > 0).
        const uint64_t t_max_b = s.max_bytes.load(std::memory_order_relaxed);
        if (nbytes > 0u) {
            if (t_max_b > 0u) {
                if (!try_add_bounded(s.current_bytes, nbytes, t_max_b)) {
                    s.current_inflight.fetch_sub(1u, std::memory_order_acq_rel);
                    s.rejected_requests.fetch_add(1u, std::memory_order_relaxed);
                    return false;
                }
            } else {
                s.current_bytes.fetch_add(nbytes, std::memory_order_acq_rel);
            }
        }

        // Step 3: Reserve global inflight slot.
        if (!try_add_bounded(total_inflight_, 1u, total_max_inflight_)) {
            if (nbytes > 0u) {
                s.current_bytes.fetch_sub(nbytes, std::memory_order_acq_rel);
            }
            s.current_inflight.fetch_sub(1u, std::memory_order_acq_rel);
            s.rejected_requests.fetch_add(1u, std::memory_order_relaxed);
            return false;
        }

        // Step 4: Reserve global bytes (if total_max_bytes_ > 0).
        if (nbytes > 0u) {
            if (total_max_bytes_ > 0u) {
                if (!try_add_bounded(total_bytes_, nbytes, total_max_bytes_)) {
                    total_inflight_.fetch_sub(1u, std::memory_order_acq_rel);
                    s.current_bytes.fetch_sub(nbytes, std::memory_order_acq_rel);
                    s.current_inflight.fetch_sub(1u, std::memory_order_acq_rel);
                    s.rejected_requests.fetch_add(1u, std::memory_order_relaxed);
                    return false;
                }
            } else {
                total_bytes_.fetch_add(nbytes, std::memory_order_acq_rel);
            }
        }
        return true;
    }

    /// Lock-free release matching a prior successful `try_acquire(tenant_id, nbytes)`.
    void release(std::size_t tenant_id, uint64_t nbytes = 0u) noexcept {
        if (!valid_ || tenant_id >= MaxTenants) {
            return;
        }
        Slot& s = slots_[tenant_id];
        if (!s.registered.load(std::memory_order_acquire)) {
            return;
        }
        if (nbytes > 0u) {
            sat_sub_atomic(total_bytes_, nbytes);
            sat_sub_atomic(s.current_bytes, nbytes);
        }
        sat_sub_atomic(total_inflight_, 1u);
        sat_sub_atomic(s.current_inflight, 1u);
    }

    void reset() noexcept {
        total_inflight_.store(0u, std::memory_order_relaxed);
        total_bytes_.store(0u, std::memory_order_relaxed);
        for (auto& s : slots_) {
            s.current_inflight.store(0u, std::memory_order_relaxed);
            s.current_bytes.store(0u, std::memory_order_relaxed);
            s.rejected_requests.store(0u, std::memory_order_relaxed);
        }
    }

    [[nodiscard]] bool valid() const noexcept { return valid_; }
    [[nodiscard]] uint64_t total_inflight() const noexcept {
        return total_inflight_.load(std::memory_order_acquire);
    }
    [[nodiscard]] uint64_t total_bytes() const noexcept {
        return total_bytes_.load(std::memory_order_acquire);
    }

    [[nodiscard]] TenantConcurrencyStats tenant_stats(std::size_t tenant_id) const noexcept {
        TenantConcurrencyStats out{};
        if (!valid_ || tenant_id >= MaxTenants) {
            return out;
        }
        const Slot& s = slots_[tenant_id];
        out.registered = s.registered.load(std::memory_order_acquire);
        out.max_inflight = s.max_inflight.load(std::memory_order_relaxed);
        out.max_bytes = s.max_bytes.load(std::memory_order_relaxed);
        out.current_inflight = s.current_inflight.load(std::memory_order_acquire);
        out.current_bytes = s.current_bytes.load(std::memory_order_acquire);
        out.rejected_requests = s.rejected_requests.load(std::memory_order_relaxed);
        return out;
    }

private:
    struct alignas(64) Slot {
        std::atomic<bool>     registered{false};
        std::atomic<uint64_t> max_inflight{0u};
        std::atomic<uint64_t> max_bytes{0u};
        std::atomic<uint64_t> current_inflight{0u};
        std::atomic<uint64_t> current_bytes{0u};
        std::atomic<uint64_t> rejected_requests{0u};
    };

    static bool try_add_bounded(
        std::atomic<uint64_t>& counter, uint64_t delta, uint64_t cap) noexcept {
        uint64_t cur = counter.load(std::memory_order_acquire);
        for (;;) {
            if (delta > cap || cur > (cap - delta)) {
                return false;
            }
            if (counter.compare_exchange_weak(
                    cur, cur + delta, std::memory_order_acq_rel, std::memory_order_acquire)) {
                return true;
            }
        }
    }

    static void sat_sub_atomic(std::atomic<uint64_t>& counter, uint64_t delta) noexcept {
        uint64_t cur = counter.load(std::memory_order_acquire);
        for (;;) {
            const uint64_t next = (cur > delta) ? (cur - delta) : 0u;
            if (counter.compare_exchange_weak(
                    cur, next, std::memory_order_acq_rel, std::memory_order_acquire)) {
                return;
            }
        }
    }

    uint64_t                     total_max_inflight_ = 0u;
    uint64_t                     total_max_bytes_ = 0u;
    std::atomic<uint64_t>        total_inflight_{0u};
    std::atomic<uint64_t>        total_bytes_{0u};
    std::array<Slot, MaxTenants> slots_{};
    bool                         valid_ = false;
};

} // namespace control
} // namespace sluice

#endif // SLUICE_CONTROL_TENANT_QUOTA_HPP
