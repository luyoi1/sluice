#ifndef SLUICE_CORE_TRACE_RING_H
#define SLUICE_CORE_TRACE_RING_H

#include "core/cacheline.h"
#include "core/fork_guard.h"
#include "core/platform_thread.h"
#include "core/usdt_probes.h"

#include <sluice/sluice_c.h>

#include <atomic>
#include <cstddef>
#include <cstdint>
#include <cstring>
#include <new>
#include <type_traits>

#if defined(_MSC_VER) && (defined(_M_X64) || defined(_M_IX86))
#include <intrin.h>
#endif

#if defined(__GNUC__) || defined(__clang__)
#define SLUICE_UNLIKELY(x) __builtin_expect(!!(x), 0)
#else
#define SLUICE_UNLIKELY(x) (!!(x))
#endif

namespace sluice {
namespace core {

inline void trace_cpu_relax_or_yield(int iter) noexcept {
    if (iter < 8) {
#if defined(_MSC_VER) && (defined(_M_X64) || defined(_M_IX86))
        _mm_pause();
#elif defined(__x86_64__) || defined(__i386__)
        __builtin_ia32_pause();
#elif defined(__aarch64__) || defined(__arm__)
        asm volatile("yield" ::: "memory");
#endif
    } else {
        platform_yield();
    }
}

inline uint64_t pack_cancel_diag_meta(uint64_t cause_id, uint8_t cancel_src) noexcept {
    return (cause_id << 8) | static_cast<uint64_t>(cancel_src);
}

inline void unpack_cancel_diag_meta(uint64_t meta,
                                    uint64_t& out_cause_id,
                                    uint8_t& out_cancel_src) noexcept {
    out_cause_id = meta >> 8;
    out_cancel_src = static_cast<uint8_t>(meta & 0xFFu);
}

inline bool is_valid_trace_ring_capacity(uint32_t cap) noexcept {
    if (cap == 0u) {
        return true;
    }
    if (cap < SLC_TRACE_RING_MIN_CAPACITY || cap > SLC_TRACE_RING_MAX_CAPACITY) {
        return false;
    }
    return (cap & (cap - 1u)) == 0u;
}

inline uint32_t trace_saturate_ord32(uint64_t ord64, uint8_t& flags) noexcept {
    if (ord64 > UINT32_MAX) {
        flags |= SLC_TRACE_FLAG_ORDINAL_SATURATED;
        return UINT32_MAX;
    }
    return static_cast<uint32_t>(ord64);
}

struct alignas(kCacheLineBytes) TraceSlot {
    std::atomic<uint64_t> seq{0u};
    slc_trace_event_t     ev{};
};

static_assert(sizeof(slc_trace_event_t) == 64u && alignof(slc_trace_event_t) == 8u,
              "slc_trace_event_t must be fixed 64 bytes with 8-byte alignment");
static_assert(sizeof(TraceSlot) == 128u,
              "TraceSlot must be 128 bytes to eliminate adjacent-slot false sharing");
static_assert(std::atomic<uint64_t>::is_always_lock_free,
              "TraceSlot::seq must be lock-free");

/*
 * Lock-free Vyukov sequence-slot MPSC TraceRing (drop-newest, never blocks producers).
 *
 * 4-zone cache-line layout:
 *   Zone 0  : Read-only geometry & fork generation
 *   Zone 1a : Producer slot contention line (enqueue_pos_, dropped_events_)
 *   Zone 1b : Monotonic ID issuing line (next_ticket_id_, next_cause_id_)
 *   Zone 2  : Single-consumer drain line (drain_active_, dequeue_pos_)
 *
 * Lifetime: allocated in EngineCore::create() when trace_ring_capacity > 0, and destroyed
 * in EngineCore::~EngineCore() strictly after Phase 2 worker/timer join and child teardown.
 */
class TraceRing {
public:
    TraceRing() noexcept = default;
    TraceRing(const TraceRing&) = delete;
    TraceRing& operator=(const TraceRing&) = delete;

    ~TraceRing() noexcept {
        delete[] slots_;
        slots_ = nullptr;
        cap_ = 0u;
        mask_ = 0u;
    }

    static TraceRing* create(uint32_t capacity, uint64_t create_fork_gen) noexcept {
        static_assert(std::is_standard_layout<TraceRing>::value,
                      "TraceRing must be standard-layout for offsetof assertions");
        static_assert(offsetof(TraceRing, enqueue_pos_) >= kCacheLineBytes &&
                      (offsetof(TraceRing, enqueue_pos_) % kCacheLineBytes) == 0u,
                      "TraceRing Zone 1a must start on a fresh cache line after Zone 0");
        static_assert(offsetof(TraceRing, next_ticket_id_) >=
                      offsetof(TraceRing, enqueue_pos_) + kCacheLineBytes &&
                      (offsetof(TraceRing, next_ticket_id_) % kCacheLineBytes) == 0u,
                      "TraceRing Zone 1b must be isolated from Zone 1a");
        static_assert(offsetof(TraceRing, drain_active_) >=
                      offsetof(TraceRing, next_ticket_id_) + kCacheLineBytes &&
                      (offsetof(TraceRing, drain_active_) % kCacheLineBytes) == 0u,
                      "TraceRing Zone 2 must be isolated from Zone 1b");
        static_assert(std::atomic<bool>::is_always_lock_free,
                      "TraceRing::drain_active_ must be lock-free");

        if (capacity < SLC_TRACE_RING_MIN_CAPACITY || capacity > SLC_TRACE_RING_MAX_CAPACITY ||
            (capacity & (capacity - 1u)) != 0u) {
            return nullptr;
        }
        auto* ring = new (std::nothrow) TraceRing();
        if (ring == nullptr) {
            return nullptr;
        }
        auto* slots = new (std::nothrow) TraceSlot[capacity];
        if (slots == nullptr) {
            delete ring;
            return nullptr;
        }
        for (uint32_t i = 0u; i < capacity; ++i) {
            slots[i].seq.store(static_cast<uint64_t>(i), std::memory_order_relaxed);
        }
        ring->slots_ = slots;
        ring->mask_ = static_cast<uint64_t>(capacity - 1u);
        ring->cap_ = capacity;
        ring->create_fork_gen_ = create_fork_gen;
        return ring;
    }

    uint64_t next_ticket_id() noexcept {
        uint64_t id = next_ticket_id_.fetch_add(1u, std::memory_order_relaxed);
        if (SLUICE_UNLIKELY(id == 0u)) {
            id = next_ticket_id_.fetch_add(1u, std::memory_order_relaxed);
        }
        return id;
    }

    uint64_t next_cause_id() noexcept {
        uint64_t id = next_cause_id_.fetch_add(1u, std::memory_order_relaxed);
        if (SLUICE_UNLIKELY(id == 0u)) {
            id = next_cause_id_.fetch_add(1u, std::memory_order_relaxed);
        }
        return id;
    }

    void emit(slc_trace_event_t& ev) noexcept {
        if (SLUICE_UNLIKELY(fork_guard_generation() != create_fork_gen_)) {
            return;
        }
        uint64_t pos = enqueue_pos_.load(std::memory_order_relaxed);
        for (;;) {
            TraceSlot& slot = slots_[pos & mask_];
            const uint64_t seq = slot.seq.load(std::memory_order_acquire);
            const uint64_t diff = seq - pos;
            if (diff == 0u) {
                if (enqueue_pos_.compare_exchange_weak(
                        pos, pos + 1u,
                        std::memory_order_relaxed, std::memory_order_relaxed)) {
                    ev.event_seq = pos + 1u;
                    slot.ev = ev;
                    slot.seq.store(pos + 1u, std::memory_order_release);
                    return;
                }
            } else if ((diff >> 63) != 0u) {
                const uint64_t total_dropped =
                    dropped_events_.fetch_add(1u, std::memory_order_relaxed) + 1u;
                SLUICE_USDT_PROBE2(trace_ring_drop, total_dropped, cap_);
                (void)total_dropped;
                return;
            } else {
                pos = enqueue_pos_.load(std::memory_order_relaxed);
            }
        }
    }

    slc_err_t drain(slc_trace_event_t* out_events,
                    size_t max_events,
                    size_t* out_count,
                    uint64_t* out_dropped_total,
                    uint32_t* out_flags) noexcept {
        if (SLUICE_UNLIKELY(fork_guard_generation() != create_fork_gen_)) {
            return SLC_ERR_FORK_POISONED;
        }
        if (drain_active_.exchange(true, std::memory_order_acq_rel)) {
            return SLC_ERR_BUSY;
        }
        struct DrainGuard {
            std::atomic<bool>& flag;
            ~DrainGuard() noexcept { flag.store(false, std::memory_order_release); }
        } guard{drain_active_};

        uint32_t flags = 0u;
        size_t count = 0u;

        if (max_events == 0u) {
            const uint64_t enq = enqueue_pos_.load(std::memory_order_acquire);
            const uint64_t pending = enq - dequeue_pos_;
            if (pending != 0u && (pending >> 63) == 0u) {
                flags |= SLC_TRACE_DRAIN_FLAG_MORE;
            }
            *out_count = 0u;
            if (out_dropped_total != nullptr) {
                *out_dropped_total = dropped_events_.load(std::memory_order_relaxed);
            }
            if (out_flags != nullptr) {
                *out_flags = flags;
            }
            return SLC_OK;
        }

        uint64_t pos = dequeue_pos_;
        while (count < max_events) {
            TraceSlot& slot = slots_[pos & mask_];
            const uint64_t seq = slot.seq.load(std::memory_order_acquire);
            const uint64_t expected_seq = pos + 1u;
            const uint64_t diff = seq - expected_seq;
            if (diff == 0u) {
                /* Align-safe copy into caller buffer (even if caller cast an unaligned buffer) */
                std::memcpy(static_cast<void*>(out_events + count),
                            &slot.ev, sizeof(slc_trace_event_t));
                ++count;
                slot.seq.store(pos + static_cast<uint64_t>(cap_), std::memory_order_release);
                ++pos;
                continue;
            }
            if ((diff >> 63) != 0u) {
                const uint64_t enq = enqueue_pos_.load(std::memory_order_acquire);
                const uint64_t ahead = enq - pos;
                if (ahead == 0u || (ahead >> 63) != 0u) {
                    break;
                }
                bool ready = false;
                for (int iter = 0; iter < 16; ++iter) {
                    trace_cpu_relax_or_yield(iter);
                    if (slot.seq.load(std::memory_order_acquire) == expected_seq) {
                        ready = true;
                        break;
                    }
                }
                if (ready) {
                    continue;
                }
                flags |= SLC_TRACE_DRAIN_FLAG_TRANSIENT_GAP;
                break;
            }
            break;
        }

        dequeue_pos_ = pos;
        if (count == max_events) {
            const uint64_t enq = enqueue_pos_.load(std::memory_order_acquire);
            const uint64_t pending = enq - pos;
            if (pending != 0u && (pending >> 63) == 0u) {
                flags |= SLC_TRACE_DRAIN_FLAG_MORE;
            }
        }

        *out_count = count;
        if (out_dropped_total != nullptr) {
            *out_dropped_total = dropped_events_.load(std::memory_order_relaxed);
        }
        if (out_flags != nullptr) {
            *out_flags = flags;
        }
        return SLC_OK;
    }

    uint32_t capacity() const noexcept { return cap_; }

private:
    /* Zone 0: Read-only geometry & fork generation */
    TraceSlot* slots_ = nullptr;
    uint64_t   mask_ = 0u;
    uint32_t   cap_ = 0u;
    uint64_t   create_fork_gen_ = 0u;

    /* Zone 1a: Producer slot contention line */
    alignas(kCacheLineBytes) std::atomic<uint64_t> enqueue_pos_{0u};
    std::atomic<uint64_t>                          dropped_events_{0u};

    /* Zone 1b: Monotonic ID issuing line (isolated from enqueue_pos_) */
    alignas(kCacheLineBytes) std::atomic<uint64_t> next_ticket_id_{1u};
    std::atomic<uint64_t>                          next_cause_id_{1u};

    /* Zone 2: Single-consumer exclusive line */
    alignas(kCacheLineBytes) std::atomic<bool> drain_active_{false};
    uint64_t                                   dequeue_pos_ = 0u;
};

} // namespace core
} // namespace sluice

#endif // SLUICE_CORE_TRACE_RING_H
