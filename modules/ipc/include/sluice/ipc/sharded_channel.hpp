#ifndef SLUICE_IPC_SHARDED_CHANNEL_HPP
#define SLUICE_IPC_SHARDED_CHANNEL_HPP

#include <sluice/ipc/config.hpp>
#include <sluice/ipc/shm_ring.hpp>

#include <sluice/cxx/error.hpp>
#include <sluice/cxx/expected.hpp>

#include <atomic>
#include <cstddef>
#include <cstdint>
#include <utility>

namespace sluice {
namespace ipc {

/**
 * Fault-isolated multi-worker sharded IPC channel over N independent SPSC ShmRings.
 *
 * Anti-Goal compliance: strictly avoids cross-process lock-free MPSC single rings.
 * Each shard [0..N-1] is an independent SPSC ShmRing; if worker `k` crashes (SIGKILL),
 * `mark_shard_dead(k)` isolates only shard `k` while the remaining N-1 shards continue
 * uninterrupted with zero contention.
 */
template <std::size_t NumShards>
class ShmShardedChannel {
    static_assert(NumShards >= 1u && NumShards <= 64u,
                  "ShmShardedChannel NumShards must be in [1, 64]");

public:
    ShmShardedChannel() noexcept = default;
    ShmShardedChannel(const ShmShardedChannel&) = delete;
    ShmShardedChannel& operator=(const ShmShardedChannel&) = delete;

    [[nodiscard]] static constexpr std::size_t shard_count() noexcept { return NumShards; }

    [[nodiscard]] cxx::Status attach_shard(std::size_t idx, ShmRing&& ring) noexcept {
        if (idx >= NumShards || !ring.valid()) {
            return cxx::Error::invalid_arg;
        }
        shards_[idx] = std::move(ring);
        const uint64_t bit = uint64_t{1u} << idx;
        dead_mask_.fetch_and(~bit, std::memory_order_acq_rel);
        active_mask_.fetch_or(bit, std::memory_order_release);
        return cxx::Status::ok();
    }

    [[nodiscard]] ShmRing* shard(std::size_t idx) noexcept {
        return (idx < NumShards && shards_[idx].valid()) ? &shards_[idx] : nullptr;
    }

    [[nodiscard]] const ShmRing* shard(std::size_t idx) const noexcept {
        return (idx < NumShards && shards_[idx].valid()) ? &shards_[idx] : nullptr;
    }

    [[nodiscard]] uint64_t active_mask() const noexcept {
        return active_mask_.load(std::memory_order_acquire);
    }

    [[nodiscard]] uint64_t dead_mask() const noexcept {
        return dead_mask_.load(std::memory_order_acquire);
    }

    /// Isolate a crashed worker's shard without disrupting the remaining N-1 shards.
    [[nodiscard]] cxx::Status mark_shard_dead(std::size_t idx, PeerRole dead_role) noexcept {
        if (idx >= NumShards || !shards_[idx].valid()) {
            return cxx::Error::invalid_arg;
        }
        const uint64_t bit = uint64_t{1u} << idx;
        dead_mask_.fetch_or(bit, std::memory_order_acq_rel);
        return shards_[idx].mark_peer_dead(dead_role);
    }

    /// Recover a quiesced dead shard via reset_epoch() and re-enable it in the live set.
    [[nodiscard]] cxx::Status recover_shard(std::size_t idx) noexcept {
        if (idx >= NumShards || !shards_[idx].valid()) {
            return cxx::Error::invalid_arg;
        }
        const cxx::Status st = shards_[idx].reset_epoch();
        if (!st) {
            return st;
        }
        const uint64_t bit = uint64_t{1u} << idx;
        dead_mask_.fetch_and(~bit, std::memory_order_release);
        return cxx::Status::ok();
    }

    /// Fan-out producer: round-robin reserve on the first live non-full shard.
    [[nodiscard]] cxx::Expected<ShmRing::Reservation, cxx::Error>
    try_reserve_round_robin(uint32_t len, uint32_t user_flags, std::size_t& out_shard) noexcept {
        const uint64_t live = active_mask_.load(std::memory_order_acquire) &
                              ~dead_mask_.load(std::memory_order_acquire);
        if (live == 0u) {
            return cxx::Error::engine_closing;
        }
        const std::size_t start = tx_cursor_ % NumShards;
        bool saw_open = false;
        for (std::size_t step = 0u; step < NumShards; ++step) {
            const std::size_t idx = (start + step) % NumShards;
            if ((live & (uint64_t{1u} << idx)) == 0u) {
                continue;
            }
            auto res = shards_[idx].try_reserve(len, user_flags);
            if (res.has_value()) {
                tx_cursor_ = (idx + 1u) % NumShards;
                out_shard = idx;
                return res;
            }
            if (res.error() == cxx::Error::busy) {
                saw_open = true;
            } else if (res.error() != cxx::Error::engine_closing) {
                return res.error();
            }
        }
        return saw_open ? cxx::Error::busy : cxx::Error::engine_closing;
    }

    /// Fan-in consumer: fair round-robin peek across all live shards.
    [[nodiscard]] cxx::Expected<ShmRing::FrameView, cxx::Error>
    try_peek_round_robin(std::size_t& out_shard) noexcept {
        const uint64_t live = active_mask_.load(std::memory_order_acquire) &
                              ~dead_mask_.load(std::memory_order_acquire);
        if (live == 0u) {
            return cxx::Error::engine_closing;
        }
        const std::size_t start = rx_cursor_ % NumShards;
        bool saw_open = false;
        for (std::size_t step = 0u; step < NumShards; ++step) {
            const std::size_t idx = (start + step) % NumShards;
            if ((live & (uint64_t{1u} << idx)) == 0u) {
                continue;
            }
            auto fv = shards_[idx].try_peek();
            if (fv.has_value()) {
                rx_cursor_ = (idx + 1u) % NumShards;
                out_shard = idx;
                return fv;
            }
            if (fv.error() == cxx::Error::busy) {
                saw_open = true;
            } else if (fv.error() != cxx::Error::engine_closing) {
                return fv.error();
            }
        }
        return saw_open ? cxx::Error::busy : cxx::Error::engine_closing;
    }

private:
    ShmRing shards_[NumShards]{};
    std::atomic<uint64_t> active_mask_{0u};
    std::atomic<uint64_t> dead_mask_{0u};
    std::size_t tx_cursor_ = 0u;
    std::size_t rx_cursor_ = 0u;
};

} // namespace ipc
} // namespace sluice

#endif // SLUICE_IPC_SHARDED_CHANNEL_HPP
