#ifndef SLUICE_MICRO_SHARDED_BYTE_CACHE_HPP
#define SLUICE_MICRO_SHARDED_BYTE_CACHE_HPP

#include <sluice/cxx/error.hpp>
#include <sluice/cxx/expected.hpp>
#include <sluice/cxx/gate.hpp>
#include <sluice/cxx/types.hpp>
#include <sluice/micro/config.hpp>

#include <cstddef>
#include <cstdint>

namespace sluice {
namespace micro {

struct ShardedByteCacheStats {
    uint32_t shard_count = 0u;
    int64_t total_backing_bytes = 0;
    int64_t total_cached_idle = 0;
    uint64_t active_direct_leases = 0u;
    uint64_t fast_hits = 0u;
    uint64_t core_refills = 0u;
    uint64_t core_shrinks = 0u;
    uint64_t core_bypasses = 0u;
    uint64_t peer_reclaims = 0u;
    uint64_t remote_returns = 0u;
};

namespace detail {
struct ShardedByteCacheImpl;
} // namespace detail

// 24-byte move-only RAII lease preserving full 64-bit opaque slc_lease_token_t.
class SLUICE_MICRO_API MicroLease {
public:
    constexpr MicroLease() noexcept = default;
    MicroLease(const MicroLease&) = delete;
    MicroLease& operator=(const MicroLease&) = delete;
    MicroLease(MicroLease&& other) noexcept;
    MicroLease& operator=(MicroLease&& other) noexcept;
    ~MicroLease() noexcept;

    [[nodiscard]] bool valid() const noexcept { return owner_ != nullptr; }
    [[nodiscard]] explicit operator bool() const noexcept { return valid(); }
    [[nodiscard]] bool is_direct_core() const noexcept { return flags_ != 0u; }
    [[nodiscard]] int64_t cached_bytes() const noexcept {
        return (owner_ != nullptr && flags_ == 0u) ? static_cast<int64_t>(payload_) : 0;
    }
    [[nodiscard]] cxx::Status shrink(int64_t new_bytes) noexcept;
    [[nodiscard]] cxx::Status reset() noexcept;

private:
    friend class ShardedByteCache;
    friend struct detail::ShardedByteCacheImpl;
    detail::ShardedByteCacheImpl* owner_ = nullptr;
    uint64_t payload_ = 0u; // cached: bytes; direct: slc_lease_token_t
    uint32_t shard_idx_ = 0u;
    uint32_t flags_ = 0u; // 0 = cached, 1 = direct Core ByteGate lease
};

static_assert(sizeof(MicroLease) == 24u && alignof(MicroLease) == 8u,
              "MicroLease must be 24 bytes and 8-byte aligned");

class SLUICE_MICRO_API ShardedByteCache {
public:
    ShardedByteCache() noexcept = default;
    ShardedByteCache(const ShardedByteCache&) = delete;
    ShardedByteCache& operator=(const ShardedByteCache&) = delete;
    ShardedByteCache(ShardedByteCache&& other) noexcept;
    ShardedByteCache& operator=(ShardedByteCache&& other) noexcept;
    ~ShardedByteCache() noexcept;

    // Caller MUST keep `gate` alive strictly past ShardedByteCache::close() / destruction.
    [[nodiscard]] static cxx::Expected<ShardedByteCache, cxx::Error> create(
        cxx::GateRef gate, const ShardedByteCacheConfig& cfg = {}) noexcept;

    [[nodiscard]] cxx::Expected<MicroLease, cxx::Error> try_acquire(
        cxx::LaneClass cls, int64_t bytes) noexcept;

    // Cooperative idle return across all shards (safe to call concurrently; returns bytes freed to Core).
    [[nodiscard]] cxx::Expected<int64_t, cxx::Error> reclaim_idle() noexcept;

    [[nodiscard]] cxx::Expected<ShardedByteCacheStats, cxx::Error> stats() const noexcept;

    // Returns ALL cached chunks back to Core ByteGate; fails with Error::busy if any MicroLease is live.
    [[nodiscard]] cxx::Status close() noexcept;

    [[nodiscard]] bool valid() const noexcept { return impl_ != nullptr; }
    [[nodiscard]] explicit operator bool() const noexcept { return valid(); }

private:
    explicit ShardedByteCache(detail::ShardedByteCacheImpl* p) noexcept : impl_(p) {}
    detail::ShardedByteCacheImpl* impl_ = nullptr;
};

static_assert(sizeof(ShardedByteCache) == sizeof(void*),
              "ShardedByteCache must be pointer-sized");

} // namespace micro
} // namespace sluice

#endif // SLUICE_MICRO_SHARDED_BYTE_CACHE_HPP
