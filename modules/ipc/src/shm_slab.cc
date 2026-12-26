#if defined(SLUICE_ENABLE_USDT) && (SLUICE_ENABLE_USDT) && defined(__linux__) && defined(__has_include)
#  if __has_include(<sluice/telemetry/module_usdt.hpp>)
#    include <sluice/telemetry/module_usdt.hpp>
#  endif
#endif
#ifndef SLUICE_IPC_USDT_SLAB_ALLOC_EXHAUSTED
#  define SLUICE_IPC_USDT_SLAB_ALLOC_EXHAUSTED(pool_id, slot_count, active_slots) \
       do {                                                                       \
           (void)(pool_id);                                                       \
           (void)(slot_count);                                                    \
           (void)(active_slots);                                                  \
       } while (0)
#endif

#include <sluice/ipc/shm_slab.hpp>

#include <cstdint>
#include <cstring>
#include <new>

namespace sluice {
namespace ipc {

cxx::Expected<ShmSlabPool, cxx::Error>
ShmSlabPool::init(std::byte* region_base, std::size_t region_bytes, const ShmSlabConfig& cfg) noexcept {
    if (region_base == nullptr || (reinterpret_cast<std::uintptr_t>(region_base) & 63u) != 0u) {
        return cxx::Error::invalid_arg;
    }
    if (cfg.pool_id == 0u) {
        return cxx::Error::invalid_arg;
    }
    const uint64_t req = required_bytes(cfg.slot_bytes, cfg.slot_count);
    if (req == 0u || static_cast<uint64_t>(region_bytes) < req) {
        return cxx::Error::invalid_arg;
    }

    const uint64_t table_bytes = static_cast<uint64_t>(cfg.slot_count) * sizeof(uint64_t);
    const uint64_t data_off =
        (static_cast<uint64_t>(kShmSlabHeaderBytes) + table_bytes + 63ULL) & ~63ULL;

    std::memset(region_base, 0, static_cast<std::size_t>(data_off));
    auto* hdr = new (region_base) ShmSlabHeader();
    hdr->magic = kShmSlabMagic;
    hdr->version = kShmSlabVersion;
    hdr->header_bytes = kShmSlabHeaderBytes;
    hdr->pool_id = cfg.pool_id;
    hdr->slot_bytes = cfg.slot_bytes;
    hdr->slot_count = cfg.slot_count;
    hdr->flags = cfg.flags;
    hdr->data_offset = data_off;
    hdr->total_bytes = req;

    auto* states = reinterpret_cast<std::atomic<uint64_t>*>(region_base + kShmSlabHeaderBytes);
    for (uint32_t i = 0u; i < cfg.slot_count; ++i) {
        new (&states[i]) std::atomic<uint64_t>(
            pack_slab_slot_word(1u, 0u, 0u, SlabSlotState::free_slot));
    }

    hdr->alloc_count.store(0u, std::memory_order_relaxed);
    hdr->release_count.store(0u, std::memory_order_relaxed);
    hdr->reclaim_count.store(0u, std::memory_order_relaxed);
    hdr->active_slots.store(0u, std::memory_order_relaxed);
    hdr->alloc_hint.store(0u, std::memory_order_relaxed);
    hdr->epoch.store(1u, std::memory_order_release);

    return ShmSlabPool(
        hdr, states, region_base + data_off, cfg.pool_id, cfg.slot_bytes, cfg.slot_count);
}

cxx::Expected<ShmSlabPool, cxx::Error>
ShmSlabPool::attach(std::byte* region_base, std::size_t region_bytes) noexcept {
    if (region_base == nullptr || (reinterpret_cast<std::uintptr_t>(region_base) & 63u) != 0u ||
        region_bytes < kShmSlabHeaderBytes) {
        return cxx::Error::invalid_arg;
    }
    auto* hdr = reinterpret_cast<ShmSlabHeader*>(region_base);
    if (hdr->epoch.load(std::memory_order_acquire) == 0u) {
        return cxx::Error::invalid_arg;
    }

    uint64_t magic = 0u;
    uint32_t version = 0u;
    uint32_t header_bytes = 0u;
    uint32_t pool_id = 0u;
    uint32_t slot_bytes = 0u;
    uint32_t slot_count = 0u;
    uint64_t data_off = 0u;
    std::memcpy(&magic, region_base + offsetof(ShmSlabHeader, magic), sizeof(magic));
    std::memcpy(&version, region_base + offsetof(ShmSlabHeader, version), sizeof(version));
    std::memcpy(&header_bytes, region_base + offsetof(ShmSlabHeader, header_bytes), sizeof(header_bytes));
    std::memcpy(&pool_id, region_base + offsetof(ShmSlabHeader, pool_id), sizeof(pool_id));
    std::memcpy(&slot_bytes, region_base + offsetof(ShmSlabHeader, slot_bytes), sizeof(slot_bytes));
    std::memcpy(&slot_count, region_base + offsetof(ShmSlabHeader, slot_count), sizeof(slot_count));
    std::memcpy(&data_off, region_base + offsetof(ShmSlabHeader, data_offset), sizeof(data_off));

    const uint64_t expected_req = required_bytes(slot_bytes, slot_count);
    const uint64_t expected_off =
        (static_cast<uint64_t>(kShmSlabHeaderBytes) +
         static_cast<uint64_t>(slot_count) * sizeof(uint64_t) + 63ULL) & ~63ULL;
    if (magic != kShmSlabMagic || version != kShmSlabVersion ||
        header_bytes != kShmSlabHeaderBytes || pool_id == 0u ||
        expected_req == 0u || data_off != expected_off) {
        return cxx::Error::internal;
    }
    if (static_cast<uint64_t>(region_bytes) < expected_req) {
        return cxx::Error::invalid_arg;
    }

    auto* states = reinterpret_cast<std::atomic<uint64_t>*>(region_base + kShmSlabHeaderBytes);
    return ShmSlabPool(hdr, states, region_base + data_off, pool_id, slot_bytes, slot_count);
}

cxx::Expected<ShmBufDesc, cxx::Error>
ShmSlabPool::try_alloc_owned(uint8_t owner_id,
                             uint32_t length,
                             uint32_t flags,
                             cxx::Span<std::byte>& out_slice,
                             uint32_t offset) noexcept {
    if (!valid() || (offset & 63u) != 0u || (flags & ~kBufDescKnownFlags) != 0u) {
        return cxx::Error::invalid_arg;
    }
    if (offset > slot_bytes_ || length > (slot_bytes_ - offset)) {
        return cxx::Error::invalid_arg;
    }

    const uint32_t start = hdr_->alloc_hint.fetch_add(1u, std::memory_order_relaxed) % slot_count_;

    for (uint32_t step = 0u; step < slot_count_; ++step) {
        const uint32_t idx = (start + step) % slot_count_;
        uint64_t cur = states_[idx].load(std::memory_order_acquire);
        if (slab_word_state(cur) != SlabSlotState::free_slot) {
            continue;
        }
        const uint32_t next_gen = next_nonzero_gen(slab_word_gen(cur));
        const uint64_t desired = pack_slab_slot_word(
            next_gen, owner_id, 1u, SlabSlotState::allocated);
        if (states_[idx].compare_exchange_strong(
                cur, desired, std::memory_order_acq_rel, std::memory_order_relaxed)) {
            hdr_->alloc_count.fetch_add(1u, std::memory_order_relaxed);
            hdr_->active_slots.fetch_add(1u, std::memory_order_relaxed);

            ShmBufDesc desc{};
            desc.pool_id = pool_id_;
            desc.slot_idx = idx;
            desc.generation = next_gen;
            desc.flags = flags;
            desc.offset = offset;
            desc.length = length;

            std::byte* slot_base =
                arena_ + static_cast<std::size_t>(idx) * static_cast<std::size_t>(slot_bytes_);
            out_slice = cxx::Span<std::byte>(slot_base + offset, length);
            return desc;
        }
    }
    SLUICE_IPC_USDT_SLAB_ALLOC_EXHAUSTED(
        pool_id_, slot_count_, hdr_->active_slots.load(std::memory_order_relaxed));
    return cxx::Error::busy;
}

cxx::Expected<ShmBufDesc, cxx::Error>
ShmSlabPool::try_alloc(PeerRole owner,
                       uint32_t length,
                       uint32_t flags,
                       cxx::Span<std::byte>& out_slice,
                       uint32_t offset) noexcept {
    return try_alloc_owned(static_cast<uint8_t>(owner), length, flags, out_slice, offset);
}

cxx::Expected<cxx::Span<std::byte>, cxx::Error>
ShmSlabPool::resolve(const ShmBufDesc& desc) const noexcept {
    if (!valid() || desc.pool_id != pool_id_ || desc.slot_idx >= slot_count_ ||
        desc.generation == 0u ||
        (desc.offset & 63u) != 0u || (desc.flags & ~kBufDescKnownFlags) != 0u ||
        desc.offset > slot_bytes_ || desc.length > (slot_bytes_ - desc.offset)) {
        return cxx::Error::invalid_arg;
    }
    const uint64_t cur = states_[desc.slot_idx].load(std::memory_order_acquire);
    if (slab_word_state(cur) == SlabSlotState::free_slot ||
        slab_word_gen(cur) != desc.generation ||
        slab_word_refcount(cur) == 0u) {
        return cxx::Error::invalid_arg;
    }
    std::byte* slot_base =
        arena_ + static_cast<std::size_t>(desc.slot_idx) * static_cast<std::size_t>(slot_bytes_);
    return cxx::Span<std::byte>(slot_base + desc.offset, desc.length);
}

cxx::Status ShmSlabPool::retain(const ShmBufDesc& desc) noexcept {
    if (!valid() || desc.pool_id != pool_id_ || desc.slot_idx >= slot_count_ ||
        desc.generation == 0u) {
        return cxx::Error::invalid_arg;
    }
    uint64_t cur = states_[desc.slot_idx].load(std::memory_order_acquire);
    for (;;) {
        const SlabSlotState st = slab_word_state(cur);
        const uint16_t rc = slab_word_refcount(cur);
        if (st == SlabSlotState::free_slot || slab_word_gen(cur) != desc.generation || rc == 0u) {
            return cxx::Error::invalid_arg;
        }
        if (rc == UINT16_MAX) {
            return cxx::Error::over_budget;
        }
        const uint64_t desired = pack_slab_slot_word(
            desc.generation, slab_word_owner(cur), static_cast<uint16_t>(rc + 1u), st);
        if (states_[desc.slot_idx].compare_exchange_weak(
                cur, desired, std::memory_order_acq_rel, std::memory_order_acquire)) {
            return cxx::Status::ok();
        }
    }
}

cxx::Status ShmSlabPool::release(const ShmBufDesc& desc, bool& out_freed) noexcept {
    out_freed = false;
    if (!valid() || desc.pool_id != pool_id_ || desc.slot_idx >= slot_count_ ||
        desc.generation == 0u) {
        return cxx::Error::invalid_arg;
    }
    uint64_t cur = states_[desc.slot_idx].load(std::memory_order_acquire);
    for (;;) {
        const SlabSlotState st = slab_word_state(cur);
        const uint16_t rc = slab_word_refcount(cur);
        if (st == SlabSlotState::free_slot || slab_word_gen(cur) != desc.generation || rc == 0u) {
            return cxx::Error::invalid_arg;
        }
        const uint64_t desired = (rc == 1u)
            ? pack_slab_slot_word(next_nonzero_gen(desc.generation), 0u, 0u, SlabSlotState::free_slot)
            : pack_slab_slot_word(desc.generation, slab_word_owner(cur),
                                  static_cast<uint16_t>(rc - 1u), st);
        if (states_[desc.slot_idx].compare_exchange_weak(
                cur, desired, std::memory_order_acq_rel, std::memory_order_acquire)) {
            if (rc == 1u) {
                hdr_->release_count.fetch_add(1u, std::memory_order_relaxed);
                hdr_->active_slots.fetch_sub(1u, std::memory_order_relaxed);
                out_freed = true;
            }
            return cxx::Status::ok();
        }
    }
}

cxx::Expected<uint32_t, cxx::Error>
ShmSlabPool::reclaim_owner_slots(uint8_t dead_owner_id) noexcept {
    return reclaim_owner_slots(dead_owner_id, [](uint32_t) noexcept {});
}

cxx::Expected<uint32_t, cxx::Error>
ShmSlabPool::reclaim_dead_peer_slots(PeerRole dead_role) noexcept {
    return reclaim_owner_slots(static_cast<uint8_t>(dead_role));
}

cxx::Expected<ShmSlabStats, cxx::Error> ShmSlabPool::stats() const noexcept {
    if (!valid()) {
        return cxx::Error::invalid_arg;
    }
    ShmSlabStats s{};
    s.pool_id = pool_id_;
    s.slot_bytes = slot_bytes_;
    s.slot_count = slot_count_;
    s.active_slots = hdr_->active_slots.load(std::memory_order_acquire);
    s.epoch = hdr_->epoch.load(std::memory_order_acquire);
    s.alloc_count = hdr_->alloc_count.load(std::memory_order_relaxed);
    s.release_count = hdr_->release_count.load(std::memory_order_relaxed);
    s.reclaim_count = hdr_->reclaim_count.load(std::memory_order_relaxed);
    return s;
}

} // namespace ipc
} // namespace sluice
