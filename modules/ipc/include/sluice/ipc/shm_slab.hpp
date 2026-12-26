#ifndef SLUICE_IPC_SHM_SLAB_HPP
#define SLUICE_IPC_SHM_SLAB_HPP

#include <sluice/ipc/config.hpp>
#include <sluice/ipc/shm_region.hpp>

#include <sluice/cxx/error.hpp>
#include <sluice/cxx/expected.hpp>
#include <sluice/cxx/gate.hpp>
#include <sluice/cxx/span.hpp>

#include <atomic>
#include <cstddef>
#include <cstdint>
#include <utility>

// Self-contained opt-in USDT probe for ShmSlabPool template methods
// (0 cross-module deps, 0 writable globals, 0 semaphores, include-order independent).
#if defined(SLUICE_ENABLE_USDT) && (SLUICE_ENABLE_USDT) && defined(__linux__) && defined(__has_include)
#  if __has_include(<sys/sdt.h>)
#    include <sys/sdt.h>
#    define SLUICE_IPC_USDT_ACTIVE 1
#  else
#    define SLUICE_IPC_USDT_ACTIVE 0
#  endif
#else
#  define SLUICE_IPC_USDT_ACTIVE 0
#endif

#if SLUICE_IPC_USDT_ACTIVE
#  if defined(__clang__)
#    define SLUICE_IPC_USDT_DIAG_PUSH                                      \
        _Pragma("clang diagnostic push")                                   \
        _Pragma("clang diagnostic ignored \"-Wc++20-extensions\"")         \
        _Pragma("clang diagnostic ignored \"-Wgnu-zero-variadic-macro-arguments\"")
#    define SLUICE_IPC_USDT_DIAG_POP _Pragma("clang diagnostic pop")
#  else
#    define SLUICE_IPC_USDT_DIAG_PUSH
#    define SLUICE_IPC_USDT_DIAG_POP
#  endif

#  ifndef SLUICE_IPC_USDT_SLAB_ORPHAN_RECLAIMED
#    define SLUICE_IPC_USDT_SLAB_ORPHAN_RECLAIMED(pool_id, dead_role, reclaimed_count) \
        do {                                                                           \
            SLUICE_IPC_USDT_DIAG_PUSH                                                  \
            STAP_PROBE3(sluice_ipc, slab_orphan_reclaimed,                             \
                (static_cast<std::uint32_t>(pool_id)),                                 \
                (static_cast<std::uint32_t>(dead_role)),                               \
                (static_cast<std::uint32_t>(reclaimed_count)));                        \
            SLUICE_IPC_USDT_DIAG_POP                                                   \
        } while (0)
#  endif
#else
#  ifndef SLUICE_IPC_USDT_SLAB_ORPHAN_RECLAIMED
#    define SLUICE_IPC_USDT_SLAB_ORPHAN_RECLAIMED(pool_id, dead_role, reclaimed_count) \
        do {                                                                           \
            (void)(static_cast<std::uint32_t>(pool_id));                               \
            (void)(static_cast<std::uint32_t>(dead_role));                             \
            (void)(static_cast<std::uint32_t>(reclaimed_count));                       \
        } while (0)
#  endif
#endif // SLUICE_IPC_USDT_ACTIVE

namespace sluice {
namespace ipc {

inline constexpr uint64_t kShmSlabMagic        = 0x534C43534C414231ULL; // "SLCSLAB1"
inline constexpr uint32_t kShmSlabVersion      = 1u;
inline constexpr uint32_t kShmSlabHeaderBytes  = 256u;
inline constexpr uint32_t kShmSlabMinSlotBytes = 64u;
inline constexpr uint32_t kShmSlabMaxSlots     = 65536u;

inline constexpr uint32_t kBufDescFlagReadOnly     = 1u << 0;
inline constexpr uint32_t kBufDescFlagDlpackTensor = 1u << 1;
inline constexpr uint32_t kBufDescFlagArrowIpc     = 1u << 2;
inline constexpr uint32_t kBufDescKnownFlags =
    kBufDescFlagReadOnly | kBufDescFlagDlpackTensor | kBufDescFlagArrowIpc;

/**
 * 24-byte cross-language zero-copy buffer descriptor (Contract B).
 * Passed inline through ShmRing while 1-64 MiB Tensor / KV-Cache / Arrow payloads
 * remain zero-copy inside ShmSlabPool.
 */
struct ShmBufDesc {
    uint32_t pool_id    = 0u; // [0..4)   Target ShmSlabPool identifier
    uint32_t slot_idx   = 0u; // [4..8)   Slot index in [0..slot_count-1]
    uint32_t generation = 0u; // [8..12)  Monotonic generation against ABA / UAF
    uint32_t flags      = 0u; // [12..16) bit0=readonly, bit1=dlpack_tensor, bit2=arrow_ipc
    uint32_t offset     = 0u; // [16..20) 64B-aligned byte offset within slot
    uint32_t length     = 0u; // [20..24) Valid payload bytes (offset + length <= slot_bytes)
};

static_assert(sizeof(ShmBufDesc) == 24u && alignof(ShmBufDesc) == 4u,
              "ShmBufDesc must be exactly 24 bytes with 4-byte alignment");
static_assert(offsetof(ShmBufDesc, pool_id) == 0u, "pool_id offset");
static_assert(offsetof(ShmBufDesc, slot_idx) == 4u, "slot_idx offset");
static_assert(offsetof(ShmBufDesc, generation) == 8u, "generation offset");
static_assert(offsetof(ShmBufDesc, flags) == 12u, "flags offset");
static_assert(offsetof(ShmBufDesc, offset) == 16u, "offset offset");
static_assert(offsetof(ShmBufDesc, length) == 20u, "length offset");

/**
 * 256-byte 64B-aligned shared-memory slab pool header ("SLCSLAB1").
 * Followed immediately by:
 *   - Slot state table: `slot_count` x `std::atomic<uint64_t>` starting at offset 256
 *     bit layout: [generation:32 | owner_role:8 | refcount:16 | state:8]
 *   - Payload arena: `slot_count * slot_bytes` starting at `data_offset` (64B-aligned).
 */
struct alignas(64) ShmSlabHeader {
    // Line 0 [0..64): immutable geometry
    uint64_t magic;
    uint32_t version;
    uint32_t header_bytes;
    uint32_t pool_id;
    uint32_t slot_bytes;
    uint32_t slot_count;
    uint32_t flags;
    uint64_t data_offset;
    uint64_t total_bytes;
    uint8_t  pad0[16];

    // Line 1 [64..128): pool-wide cold/diagnostic counters
    std::atomic<uint64_t> epoch;
    std::atomic<uint64_t> alloc_count;
    std::atomic<uint64_t> release_count;
    std::atomic<uint64_t> reclaim_count;
    std::atomic<uint32_t> active_slots;
    std::atomic<uint32_t> alloc_hint;
    uint8_t  pad1[24];

    // Lines 2-3 [128..256): reserved zero-filled extension space
    uint8_t  reserved[128];
};

static_assert(sizeof(ShmSlabHeader) == kShmSlabHeaderBytes && alignof(ShmSlabHeader) == 64u,
              "ShmSlabHeader must be 256 bytes and 64-byte aligned");
static_assert(offsetof(ShmSlabHeader, epoch) == 64u, "ShmSlabHeader::epoch at cache line 1");
static_assert(std::atomic<uint64_t>::is_always_lock_free, "64-bit atomics must be lock-free");

enum class SlabSlotState : uint8_t {
    free_slot = 0u,
    allocated = 1u,
    in_flight = 2u,
};

struct ShmSlabConfig {
    uint32_t pool_id    = 1u;
    uint32_t slot_bytes = 65536u; // Must be >= 64 and a multiple of 64
    uint32_t slot_count = 64u;    // In [1, kShmSlabMaxSlots]
    uint32_t flags      = 0u;
};

struct ShmSlabStats {
    uint32_t pool_id       = 0u;
    uint32_t slot_bytes    = 0u;
    uint32_t slot_count    = 0u;
    uint32_t active_slots  = 0u;
    uint64_t epoch         = 0u;
    uint64_t alloc_count   = 0u;
    uint64_t release_count = 0u;
    uint64_t reclaim_count = 0u;
};

/// Pack/unpack helpers for the 64-bit atomic slot state word:
///   [generation:32 (63..32) | owner_role:8 (31..24) | refcount:16 (23..8) | state:8 (7..0)]
[[nodiscard]] constexpr uint64_t pack_slab_slot_word(
    uint32_t gen, uint8_t owner_role, uint16_t refcount, SlabSlotState state) noexcept {
    return (static_cast<uint64_t>(gen) << 32u) |
           (static_cast<uint64_t>(owner_role) << 24u) |
           (static_cast<uint64_t>(refcount) << 8u) |
           static_cast<uint64_t>(state);
}

[[nodiscard]] constexpr uint32_t slab_word_gen(uint64_t w) noexcept {
    return static_cast<uint32_t>(w >> 32u);
}
[[nodiscard]] constexpr uint8_t slab_word_owner(uint64_t w) noexcept {
    return static_cast<uint8_t>((w >> 24u) & 0xFFu);
}
[[nodiscard]] constexpr uint16_t slab_word_refcount(uint64_t w) noexcept {
    return static_cast<uint16_t>((w >> 8u) & 0xFFFFu);
}
[[nodiscard]] constexpr SlabSlotState slab_word_state(uint64_t w) noexcept {
    return static_cast<SlabSlotState>(w & 0xFFu);
}

[[nodiscard]] constexpr uint32_t next_nonzero_gen(uint32_t g) noexcept {
    const uint32_t next = g + 1u;
    return (next == 0u) ? 1u : next;
}

/**
 * Lock-free cross-process shared-memory slab pool for large AI tensors / KV-Cache / Arrow batches.
 * Zero heap allocation, zero hidden threads, generation-protected against ABA and peer crash leaks.
 */
class ShmSlabPool {
public:
    ShmSlabPool() noexcept = default;

    /// Compute total shared-memory bytes needed for (slot_bytes, slot_count). Returns 0 if invalid.
    [[nodiscard]] static constexpr uint64_t required_bytes(
        uint32_t slot_bytes, uint32_t slot_count) noexcept {
        if (slot_bytes < kShmSlabMinSlotBytes || (slot_bytes & 63u) != 0u ||
            slot_count == 0u || slot_count > kShmSlabMaxSlots) {
            return 0u;
        }
        const uint64_t table_bytes = static_cast<uint64_t>(slot_count) * sizeof(uint64_t);
        const uint64_t data_off =
            (static_cast<uint64_t>(kShmSlabHeaderBytes) + table_bytes + 63ULL) & ~63ULL;
        const uint64_t arena_bytes =
            static_cast<uint64_t>(slot_bytes) * static_cast<uint64_t>(slot_count);
        if (data_off > UINT64_MAX - arena_bytes) {
            return 0u;
        }
        return data_off + arena_bytes;
    }

    [[nodiscard]] SLUICE_IPC_API static cxx::Expected<ShmSlabPool, cxx::Error>
    init(std::byte* region_base, std::size_t region_bytes, const ShmSlabConfig& cfg) noexcept;

    [[nodiscard]] static cxx::Expected<ShmSlabPool, cxx::Error>
    init(ShmRegion& region, const ShmSlabConfig& cfg) noexcept {
        return init(region.data(), region.size(), cfg);
    }

    [[nodiscard]] SLUICE_IPC_API static cxx::Expected<ShmSlabPool, cxx::Error>
    attach(std::byte* region_base, std::size_t region_bytes) noexcept;

    [[nodiscard]] static cxx::Expected<ShmSlabPool, cxx::Error>
    attach(ShmRegion& region) noexcept {
        return attach(region.data(), region.size());
    }

    [[nodiscard]] bool valid() const noexcept {
        return hdr_ != nullptr && states_ != nullptr && arena_ != nullptr && slot_count_ > 0u;
    }
    [[nodiscard]] explicit operator bool() const noexcept { return valid(); }
    [[nodiscard]] uint32_t pool_id() const noexcept { return pool_id_; }
    [[nodiscard]] uint32_t slot_bytes() const noexcept { return slot_bytes_; }
    [[nodiscard]] uint32_t slot_count() const noexcept { return slot_count_; }

    /// Lock-free allocate a slot for an arbitrary 8-bit `owner_id` [0..255], returning a 24B
    /// ShmBufDesc and writable slice. Returns Error::busy if all slots are currently occupied.
    [[nodiscard]] SLUICE_IPC_API cxx::Expected<ShmBufDesc, cxx::Error>
    try_alloc_owned(uint8_t owner_id,
                    uint32_t length,
                    uint32_t flags,
                    cxx::Span<std::byte>& out_slice,
                    uint32_t offset = 0u) noexcept;

    /// Lock-free allocate a slot for `owner`, returning a 24B ShmBufDesc and writable slice.
    /// Returns Error::busy if all slots are currently occupied.
    [[nodiscard]] SLUICE_IPC_API cxx::Expected<ShmBufDesc, cxx::Error>
    try_alloc(PeerRole owner,
              uint32_t length,
              uint32_t flags,
              cxx::Span<std::byte>& out_slice,
              uint32_t offset = 0u) noexcept;

    /// Validate pool_id, bounds, 64B alignment, and live generation; return payload slice.
    [[nodiscard]] SLUICE_IPC_API cxx::Expected<cxx::Span<std::byte>, cxx::Error>
    resolve(const ShmBufDesc& desc) const noexcept;

    /// Increment refcount on a live slot (fails with Error::invalid_arg on stale generation).
    [[nodiscard]] SLUICE_IPC_API cxx::Status retain(const ShmBufDesc& desc) noexcept;

    /// Decrement refcount; frees slot and bumps generation when refcount reaches 0.
    /// Sets `out_freed = true` iff this call transitioned refcount 1 -> 0.
    [[nodiscard]] SLUICE_IPC_API cxx::Status release(
        const ShmBufDesc& desc, bool& out_freed) noexcept;

    [[nodiscard]] cxx::Status release(const ShmBufDesc& desc) noexcept {
        bool freed = false;
        return release(desc, freed);
    }

    /// Crash recovery: reclaim every non-free slot owned by `dead_owner_id` [0..255] by bumping
    /// generation (skipping 0) and transitioning to free_slot. Optionally invokes
    /// `on_reclaimed(slot_idx)` so ShmCreditLedger can immediately release ByteGate leases.
    template <typename OnReclaimedFn>
    [[nodiscard]] cxx::Expected<uint32_t, cxx::Error>
    reclaim_owner_slots(uint8_t dead_owner_id, OnReclaimedFn&& on_reclaimed) noexcept {
        if (!valid()) {
            return cxx::Error::invalid_arg;
        }
        uint32_t reclaimed = 0u;
        for (uint32_t i = 0u; i < slot_count_; ++i) {
            uint64_t cur = states_[i].load(std::memory_order_acquire);
            for (;;) {
                if (slab_word_state(cur) == SlabSlotState::free_slot ||
                    slab_word_owner(cur) != dead_owner_id) {
                    break;
                }
                const uint32_t next_gen = next_nonzero_gen(slab_word_gen(cur));
                const uint64_t desired = pack_slab_slot_word(
                    next_gen, 0u, 0u, SlabSlotState::free_slot);
                if (states_[i].compare_exchange_weak(
                        cur, desired, std::memory_order_acq_rel, std::memory_order_acquire)) {
                    hdr_->reclaim_count.fetch_add(1u, std::memory_order_relaxed);
                    hdr_->active_slots.fetch_sub(1u, std::memory_order_relaxed);
                    on_reclaimed(i);
                    ++reclaimed;
                    break;
                }
            }
        }
        if (reclaimed > 0u) {
            SLUICE_IPC_USDT_SLAB_ORPHAN_RECLAIMED(pool_id_, dead_owner_id, reclaimed);
        }
        return reclaimed;
    }

    [[nodiscard]] SLUICE_IPC_API cxx::Expected<uint32_t, cxx::Error>
    reclaim_owner_slots(uint8_t dead_owner_id) noexcept;

    /// Crash recovery: reclaim every non-free slot owned by `dead_role` by bumping
    /// generation (skipping 0) and transitioning to free_slot. Optionally invokes
    /// `on_reclaimed(slot_idx)` so ShmCreditLedger can immediately release ByteGate leases.
    template <typename OnReclaimedFn>
    [[nodiscard]] cxx::Expected<uint32_t, cxx::Error>
    reclaim_dead_peer_slots(PeerRole dead_role, OnReclaimedFn&& on_reclaimed) noexcept {
        return reclaim_owner_slots(
            static_cast<uint8_t>(dead_role), std::forward<OnReclaimedFn>(on_reclaimed));
    }

    [[nodiscard]] SLUICE_IPC_API cxx::Expected<uint32_t, cxx::Error>
    reclaim_dead_peer_slots(PeerRole dead_role) noexcept;

    [[nodiscard]] SLUICE_IPC_API cxx::Expected<ShmSlabStats, cxx::Error>
    stats() const noexcept;

private:
    ShmSlabPool(ShmSlabHeader* hdr,
                std::atomic<uint64_t>* states,
                std::byte* arena,
                uint32_t pool_id,
                uint32_t slot_bytes,
                uint32_t slot_count) noexcept
        : hdr_(hdr),
          states_(states),
          arena_(arena),
          pool_id_(pool_id),
          slot_bytes_(slot_bytes),
          slot_count_(slot_count) {}

    ShmSlabHeader* hdr_ = nullptr;
    std::atomic<uint64_t>* states_ = nullptr;
    std::byte* arena_ = nullptr;
    uint32_t pool_id_ = 0u;
    uint32_t slot_bytes_ = 0u;
    uint32_t slot_count_ = 0u;
};

/**
 * Zero-allocation gateway-side credit ledger binding each ShmSlabPool slot to a Core
 * ByteGate Lease. When a peer crashes (SIGKILL), reclaim_dead_peer() / reclaim_dead_owner()
 * atomically reclaims orphaned slab slots and immediately returns their ByteGate leases
 * (0 quota leak).
 */
template <std::size_t MaxSlots>
class ShmCreditLedger {
    static_assert(MaxSlots >= 1u && MaxSlots <= kShmSlabMaxSlots,
                  "ShmCreditLedger MaxSlots out of range");

public:
    ShmCreditLedger() noexcept = default;
    ShmCreditLedger(const ShmCreditLedger&) = delete;
    ShmCreditLedger& operator=(const ShmCreditLedger&) = delete;

    /// Allocate a ByteGate lease and slab slot for `owner_id` atomically (rolls back lease on slab busy).
    [[nodiscard]] cxx::Expected<ShmBufDesc, cxx::Error> alloc_leased_owned(
        ShmSlabPool& pool,
        cxx::GateRef gate,
        cxx::LaneClass cls,
        uint8_t owner_id,
        uint32_t length,
        uint32_t flags,
        cxx::Span<std::byte>& out_slice) noexcept {
        if (!pool.valid() || !gate.valid() || pool.slot_count() > MaxSlots) {
            return cxx::Error::invalid_arg;
        }
        auto lease_exp = gate.try_acquire(cls, static_cast<int64_t>(pool.slot_bytes()));
        if (!lease_exp.has_value()) {
            return lease_exp.error();
        }
        auto desc_exp = pool.try_alloc_owned(owner_id, length, flags, out_slice);
        if (!desc_exp.has_value()) {
            (void)lease_exp->reset();
            return desc_exp.error();
        }
        leases_[desc_exp->slot_idx] = std::move(*lease_exp);
        return *desc_exp;
    }

    /// Allocate a ByteGate lease and slab slot atomically (rolls back lease on slab busy).
    [[nodiscard]] cxx::Expected<ShmBufDesc, cxx::Error> alloc_leased(
        ShmSlabPool& pool,
        cxx::GateRef gate,
        cxx::LaneClass cls,
        PeerRole owner,
        uint32_t length,
        uint32_t flags,
        cxx::Span<std::byte>& out_slice) noexcept {
        return alloc_leased_owned(
            pool, gate, cls, static_cast<uint8_t>(owner), length, flags, out_slice);
    }

    /// Release a slab slot and return its bound ByteGate lease ONLY when refcount reaches 0.
    [[nodiscard]] cxx::Status release_leased(
        ShmSlabPool& pool, const ShmBufDesc& desc) noexcept {
        if (!pool.valid() || desc.slot_idx >= MaxSlots) {
            return cxx::Error::invalid_arg;
        }
        bool freed = false;
        const cxx::Status st = pool.release(desc, freed);
        if (st && freed && leases_[desc.slot_idx].valid()) {
            (void)leases_[desc.slot_idx].reset();
        }
        return st;
    }

    /// Reclaim all orphaned slots of a SIGKILL'd owner_id and return every bound ByteGate lease.
    [[nodiscard]] cxx::Expected<uint32_t, cxx::Error> reclaim_dead_owner(
        ShmSlabPool& pool, uint8_t dead_owner_id) noexcept {
        if (!pool.valid() || pool.slot_count() > MaxSlots) {
            return cxx::Error::invalid_arg;
        }
        return pool.reclaim_owner_slots(dead_owner_id, [this](uint32_t idx) noexcept {
            if (idx < MaxSlots && leases_[idx].valid()) {
                (void)leases_[idx].reset();
            }
        });
    }

    /// Reclaim all orphaned slots of a SIGKILL'd peer and return every bound ByteGate lease.
    [[nodiscard]] cxx::Expected<uint32_t, cxx::Error> reclaim_dead_peer(
        ShmSlabPool& pool, PeerRole dead_role) noexcept {
        return reclaim_dead_owner(pool, static_cast<uint8_t>(dead_role));
    }

private:
    cxx::Lease leases_[MaxSlots]{};
};

} // namespace ipc
} // namespace sluice

#endif // SLUICE_IPC_SHM_SLAB_HPP
