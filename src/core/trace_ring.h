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
    /* 64B == sizeof(slc_trace_event_t), stored as 8 lock-free 64-bit words so
     * overwrite-oldest seqlock readers never trigger C++11 data races / TSan alerts. */
    std::atomic<uint64_t> words[8]{};
};

static_assert(sizeof(slc_trace_event_t) == 64u && alignof(slc_trace_event_t) == 8u,
              "slc_trace_event_t must be fixed 64 bytes with 8-byte alignment");
static_assert(sizeof(TraceSlot) == 128u,
              "TraceSlot must be 128 bytes to eliminate adjacent-slot false sharing");
static_assert(sizeof(TraceSlot::words) == sizeof(slc_trace_event_t),
              "TraceSlot::words must match 64-byte slc_trace_event_t");
static_assert(std::atomic<uint64_t>::is_always_lock_free,
              "TraceSlot::seq and words must be lock-free");

/*
 * Lock-free Vyukov sequence-slot MPSC TraceRing (drop-newest by default, or
 * SLUICE_1.10 overwrite-oldest seqlock flight-recorder mode; never blocks producers).
 *
 * 4-zone cache-line layout:
 *   Zone 0  : Read-only geometry, mode & fork generation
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

    static TraceRing* create(uint32_t capacity, uint64_t create_fork_gen,
                             bool overwrite_oldest = false) noexcept {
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
            slots[i].seq.store(overwrite_oldest ? 0u : static_cast<uint64_t>(i),
                               std::memory_order_relaxed);
        }
        ring->slots_ = slots;
        ring->mask_ = static_cast<uint64_t>(capacity - 1u);
        ring->cap_ = capacity;
        ring->overwrite_oldest_ = overwrite_oldest;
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
        if (overwrite_oldest_) {
            emit_overwrite(ev);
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
                    write_slot_words(slot, ev);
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

        if (overwrite_oldest_) {
            return drain_overwrite_locked(out_events, max_events, out_count,
                                          out_dropped_total, out_flags);
        }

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
                uint64_t raw[8];
                read_slot_words(slot, raw);
                std::memcpy(static_cast<void*>(out_events + count),
                            raw, sizeof(slc_trace_event_t));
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
    static void write_slot_words(TraceSlot& slot, const slc_trace_event_t& ev) noexcept {
        uint64_t raw[8];
        std::memcpy(raw, &ev, sizeof(raw));
        for (size_t k = 0u; k < 8u; ++k) {
            slot.words[k].store(raw[k], std::memory_order_relaxed);
        }
    }

    static void read_slot_words(const TraceSlot& slot, uint64_t (&raw)[8]) noexcept {
        for (size_t k = 0u; k < 8u; ++k) {
            raw[k] = slot.words[k].load(std::memory_order_relaxed);
        }
    }

    void emit_overwrite(slc_trace_event_t& ev) noexcept {
        const uint64_t pos = enqueue_pos_.fetch_add(1u, std::memory_order_relaxed);
        TraceSlot& slot = slots_[pos & mask_];

        /* Even -> odd CAS acquires exclusive per-slot write ownership; bounded 8 spins
         * prevent starvation/deadlock if a preempted writer still holds the wrapped slot. */
        uint64_t seq = slot.seq.load(std::memory_order_relaxed);
        bool locked = false;
        for (int spin = 0; spin < 8; ++spin) {
            if ((seq & 1u) == 0u) {
                if (slot.seq.compare_exchange_weak(
                        seq, seq + 1u,
                        std::memory_order_acq_rel, std::memory_order_relaxed)) {
                    locked = true;
                    break;
                }
            } else {
                trace_cpu_relax_or_yield(spin);
                seq = slot.seq.load(std::memory_order_relaxed);
            }
        }
        if (!locked) {
            const uint64_t total_dropped =
                dropped_events_.fetch_add(1u, std::memory_order_relaxed) + 1u;
            SLUICE_USDT_PROBE2(trace_ring_drop, total_dropped, cap_);
            (void)total_dropped;
            return;
        }

        /* Boehm C++17 seqlock release fence: orders seq=odd before relaxed words[8] stores
         * on weakly ordered architectures (ARM64), pairing with drain_overwrite_locked()'s
         * acquire fence before loading s2. */
        std::atomic_thread_fence(std::memory_order_release);
        ev.event_seq = pos + 1u;
        write_slot_words(slot, ev);
        slot.seq.store(seq + 2u, std::memory_order_release);
    }

    slc_err_t drain_overwrite_locked(slc_trace_event_t* out_events,
                                     size_t max_events,
                                     size_t* out_count,
                                     uint64_t* out_dropped_total,
                                     uint32_t* out_flags) noexcept {
        uint32_t flags = 0u;
        size_t count = 0u;
        const uint64_t enq = enqueue_pos_.load(std::memory_order_acquire);
        const uint64_t oldest =
            (enq > static_cast<uint64_t>(cap_)) ? (enq - static_cast<uint64_t>(cap_)) : 0u;

        if (max_events == 0u) {
            if (oldest > dequeue_pos_) {
                flags |= SLC_TRACE_DRAIN_FLAG_OVERWRITTEN;
            }
            if (enq > dequeue_pos_) {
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

        uint64_t start = dequeue_pos_;
        if (oldest > start) {
            dropped_events_.fetch_add(oldest - start, std::memory_order_relaxed);
            flags |= SLC_TRACE_DRAIN_FLAG_OVERWRITTEN;
            start = oldest;
        }

        uint64_t pos = start;
        while (count < max_events && pos < enq) {
            TraceSlot& slot = slots_[pos & mask_];
            bool got = false;
            uint64_t raw[8]{};
            for (int attempt = 0; attempt < 4; ++attempt) {
                const uint64_t s1 = slot.seq.load(std::memory_order_acquire);
                if ((s1 & 1u) != 0u) {
                    trace_cpu_relax_or_yield(attempt);
                    continue;
                }
                read_slot_words(slot, raw);
                std::atomic_thread_fence(std::memory_order_acquire);
                const uint64_t s2 = slot.seq.load(std::memory_order_relaxed);
                if (s1 == s2) {
                    slc_trace_event_t ev{};
                    std::memcpy(&ev, raw, sizeof(ev));
                    if (ev.event_seq >= start + 1u) {
                        std::memcpy(static_cast<void*>(out_events + count),
                                    raw, sizeof(slc_trace_event_t));
                        ++count;
                        got = true;
                    }
                    break;
                }
            }
            (void)got;
            ++pos;
        }

        dequeue_pos_ = pos;
        if (pos < enq) {
            flags |= SLC_TRACE_DRAIN_FLAG_MORE;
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

    /* Zone 0: Read-only geometry, mode & fork generation */
    TraceSlot* slots_ = nullptr;
    uint64_t   mask_ = 0u;
    uint32_t   cap_ = 0u;
    bool       overwrite_oldest_ = false;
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
