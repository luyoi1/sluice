#ifndef SLUICE_IPC_BROADCAST_HUB_HPP
#define SLUICE_IPC_BROADCAST_HUB_HPP

#include <sluice/ipc/config.hpp>
#include <sluice/ipc/shm_ring.hpp>
#include <sluice/ipc/shm_slab.hpp>

#include <sluice/cxx/error.hpp>
#include <sluice/cxx/expected.hpp>

#include <atomic>
#include <cstddef>
#include <cstdint>
#include <cstring>
#include <utility>

namespace sluice {
namespace ipc {

enum class BroadcastPolicy : uint8_t {
    skip_busy      = 0u,
    all_or_nothing = 1u,
};

struct BroadcastResult {
    uint32_t delivered_count    = 0u;
    uint32_t dropped_busy_count = 0u;
    uint32_t closed_count       = 0u;
    uint64_t delivered_mask     = 0u;
    uint64_t dropped_busy_mask  = 0u;
};

/**
 * Zero-copy, zero-heap-allocation 1-to-N shared-memory broadcast fan-out hub.
 *
 * Publishes a 24-byte ShmBufDesc referencing a ShmSlabPool slot to up to MaxSubscribers
 * independent SPSC ShmRings with strict refcount conservation:
 * - Zero heap allocation, zero hidden threads, -fno-exceptions -fno-rtti clean.
 * - `skip_busy`: reserves on each live subscriber ring first, retains ONLY after
 *   try_reserve succeeds, then memcpy + commit. Slow/busy subscribers are skipped
 *   without blocking peers or leaking slab references.
 * - `all_or_nothing`: stages reservations across all live subscribers on the stack
 *   first; if any fails, abandons all uncommitted reservations with 0 side effects.
 *   Then retains for all staged subscribers (rolling back all prior retains on failure)
 *   before committing every staged frame.
 *
 * Ownership contract: the publisher holds the initial refcount=1 from try_alloc[_owned]();
 * broadcast() adds +1 per delivered subscriber. After broadcast() returns, the publisher
 * releases its own initial reference and each subscriber independently calls pool.release(desc).
 */
template <std::size_t MaxSubscribers>
class ShmBroadcastHub {
    static_assert(MaxSubscribers >= 1u && MaxSubscribers <= 64u,
                  "ShmBroadcastHub MaxSubscribers must be in [1, 64]");

public:
    ShmBroadcastHub() noexcept = default;
    ShmBroadcastHub(const ShmBroadcastHub&) = delete;
    ShmBroadcastHub& operator=(const ShmBroadcastHub&) = delete;
    ShmBroadcastHub(ShmBroadcastHub&&) = delete;
    ShmBroadcastHub& operator=(ShmBroadcastHub&&) = delete;

    [[nodiscard]] static constexpr std::size_t subscriber_count() noexcept {
        return MaxSubscribers;
    }

    [[nodiscard]] cxx::Status attach_subscriber(std::size_t idx, ShmRing&& ring) noexcept {
        if (idx >= MaxSubscribers || !ring.valid()) {
            return cxx::Error::invalid_arg;
        }
        subscribers_[idx] = std::move(ring);
        const uint64_t bit = uint64_t{1u} << idx;
        dead_mask_.fetch_and(~bit, std::memory_order_acq_rel);
        active_mask_.fetch_or(bit, std::memory_order_release);
        return cxx::Status::ok();
    }

    [[nodiscard]] cxx::Status detach_subscriber(std::size_t idx) noexcept {
        if (idx >= MaxSubscribers) {
            return cxx::Error::invalid_arg;
        }
        const uint64_t bit = uint64_t{1u} << idx;
        active_mask_.fetch_and(~bit, std::memory_order_acq_rel);
        dead_mask_.fetch_and(~bit, std::memory_order_release);
        subscribers_[idx] = ShmRing{};
        return cxx::Status::ok();
    }

    [[nodiscard]] ShmRing* subscriber(std::size_t idx) noexcept {
        return (idx < MaxSubscribers && subscribers_[idx].valid()) ? &subscribers_[idx] : nullptr;
    }

    [[nodiscard]] const ShmRing* subscriber(std::size_t idx) const noexcept {
        return (idx < MaxSubscribers && subscribers_[idx].valid()) ? &subscribers_[idx] : nullptr;
    }

    [[nodiscard]] uint64_t active_mask() const noexcept {
        return active_mask_.load(std::memory_order_acquire);
    }

    [[nodiscard]] uint64_t dead_mask() const noexcept {
        return dead_mask_.load(std::memory_order_acquire);
    }

    /// Isolate a crashed subscriber's ring without disrupting the remaining N-1 subscribers.
    [[nodiscard]] cxx::Status mark_subscriber_dead(
        std::size_t idx, PeerRole dead_role = PeerRole::consumer) noexcept {
        if (idx >= MaxSubscribers || !subscribers_[idx].valid()) {
            return cxx::Error::invalid_arg;
        }
        const uint64_t bit = uint64_t{1u} << idx;
        dead_mask_.fetch_or(bit, std::memory_order_acq_rel);
        return subscribers_[idx].mark_peer_dead(dead_role);
    }

    /// Recover a quiesced dead subscriber ring via reset_epoch() and re-enable it.
    [[nodiscard]] cxx::Status recover_subscriber(std::size_t idx) noexcept {
        if (idx >= MaxSubscribers || !subscribers_[idx].valid()) {
            return cxx::Error::invalid_arg;
        }
        const cxx::Status st = subscribers_[idx].reset_epoch();
        if (!st) {
            return st;
        }
        const uint64_t bit = uint64_t{1u} << idx;
        dead_mask_.fetch_and(~bit, std::memory_order_release);
        return cxx::Status::ok();
    }

    /// Broadcast a 24-byte ShmBufDesc to all live subscribers with strict refcount conservation.
    [[nodiscard]] cxx::Expected<BroadcastResult, cxx::Error>
    broadcast(ShmSlabPool& pool,
              const ShmBufDesc& desc,
              uint32_t user_flags = 0u,
              BroadcastPolicy policy = BroadcastPolicy::skip_busy) noexcept {
        if (!pool.valid() || desc.pool_id != pool.pool_id() || desc.generation == 0u) {
            return cxx::Error::invalid_arg;
        }
        if (policy != BroadcastPolicy::skip_busy &&
            policy != BroadcastPolicy::all_or_nothing) {
            return cxx::Error::invalid_arg;
        }

        const uint64_t live = active_mask_.load(std::memory_order_acquire) &
                              ~dead_mask_.load(std::memory_order_acquire);
        if (live == 0u) {
            return cxx::Error::engine_closing;
        }

        if (policy == BroadcastPolicy::skip_busy) {
            BroadcastResult out{};
            for (std::size_t idx = 0u; idx < MaxSubscribers; ++idx) {
                const uint64_t bit = uint64_t{1u} << idx;
                if ((live & bit) == 0u) {
                    continue;
                }
                auto res = subscribers_[idx].try_reserve(
                    static_cast<uint32_t>(sizeof(ShmBufDesc)), user_flags);
                if (!res.has_value()) {
                    if (res.error() == cxx::Error::busy) {
                        ++out.dropped_busy_count;
                        out.dropped_busy_mask |= bit;
                        continue;
                    }
                    if (res.error() == cxx::Error::engine_closing) {
                        ++out.closed_count;
                        continue;
                    }
                    return res.error();
                }
                const cxx::Status ret_st = pool.retain(desc);
                if (!ret_st) {
                    // Uncommitted reservation is discarded with 0 bytes published and 0 refcount leak.
                    return ret_st.error();
                }
                std::memcpy(res->payload.data(), &desc, sizeof(ShmBufDesc));
                subscribers_[idx].commit(*res);
                ++out.delivered_count;
                out.delivered_mask |= bit;
            }
            return out;
        }

        // BroadcastPolicy::all_or_nothing:
        // Phase 1: stack-stage reservations for every live subscriber (0 heap alloc).
        ShmRing::Reservation staged[MaxSubscribers]{};
        std::size_t staged_indices[MaxSubscribers]{};
        std::size_t staged_count = 0u;

        for (std::size_t idx = 0u; idx < MaxSubscribers; ++idx) {
            const uint64_t bit = uint64_t{1u} << idx;
            if ((live & bit) == 0u) {
                continue;
            }
            auto res = subscribers_[idx].try_reserve(
                static_cast<uint32_t>(sizeof(ShmBufDesc)), user_flags);
            if (!res.has_value()) {
                // Abandon all uncommitted reservations: 0 bytes published, 0 refcount changes.
                return res.error();
            }
            staged[staged_count] = *res;
            staged_indices[staged_count] = idx;
            ++staged_count;
        }

        // Phase 2: retain for every staged subscriber; roll back all prior retains on any error.
        for (std::size_t j = 0u; j < staged_count; ++j) {
            const cxx::Status ret_st = pool.retain(desc);
            if (!ret_st) {
                for (std::size_t k = 0u; k < j; ++k) {
                    (void)pool.release(desc);
                }
                return ret_st.error();
            }
        }

        // Phase 3: copy descriptor and commit every staged reservation.
        BroadcastResult out{};
        for (std::size_t j = 0u; j < staged_count; ++j) {
            const std::size_t idx = staged_indices[j];
            std::memcpy(staged[j].payload.data(), &desc, sizeof(ShmBufDesc));
            subscribers_[idx].commit(staged[j]);
            ++out.delivered_count;
            out.delivered_mask |= (uint64_t{1u} << idx);
        }
        return out;
    }

private:
    std::atomic<uint64_t> active_mask_{0u};
    std::atomic<uint64_t> dead_mask_{0u};
    ShmRing subscribers_[MaxSubscribers]{};
};

} // namespace ipc
} // namespace sluice

#endif // SLUICE_IPC_BROADCAST_HUB_HPP
