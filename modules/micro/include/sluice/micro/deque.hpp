#ifndef SLUICE_MICRO_DEQUE_HPP
#define SLUICE_MICRO_DEQUE_HPP

#include <sluice/micro/config.hpp>
#include <sluice/micro/task.hpp>

#include <atomic>
#include <cassert>
#include <cstddef>
#include <cstdint>
#include <type_traits>

namespace sluice {
namespace micro {

enum class StealStatus : uint8_t {
    success = 0,
    empty = 1,
    abort = 2,
};

struct AtomicMicroSlot {
    std::atomic<MicroTaskFn> fn{nullptr};
    std::atomic<void*> ctx{nullptr};
};

static_assert((sizeof(void*) == 8u && sizeof(AtomicMicroSlot) == 16u && alignof(AtomicMicroSlot) == 8u) ||
              (sizeof(void*) == 4u && sizeof(AtomicMicroSlot) == 8u && alignof(AtomicMicroSlot) == 4u),
              "AtomicMicroSlot must be 16B/8B-aligned on 64-bit or 8B/4B-aligned on 32-bit");
static_assert(std::atomic<MicroTaskFn>::is_always_lock_free,
              "atomic<MicroTaskFn> must be lock-free");
static_assert(std::atomic<void*>::is_always_lock_free,
              "atomic<void*> must be lock-free");

// Bounded Chase-Lev work-stealing deque (C++17/20 DRF, ARM64-safe, wraparound-safe).
// Zone 0 (RO): slots_, mask_, cap_
// Zone 1 (Owner-hot, cache-line isolated): bottom_, cached_top_
// Zone 2 (Thief-hot, cache-line isolated): top_
class BoundedChaseLevDeque {
public:
    void init(AtomicMicroSlot* slots, uint32_t capacity) noexcept {
        assert(slots != nullptr);
        assert(is_power_of_two_u32(capacity));
        slots_ = slots;
        cap_ = static_cast<uint64_t>(capacity);
        mask_ = cap_ - 1u;
        bottom_.store(0u, std::memory_order_relaxed);
        cached_top_ = 0u;
        top_.store(0u, std::memory_order_relaxed);
    }

    // Owner-only: fast path performs 0 remote cache-line reads, 0 CAS, 1 STLR.
    [[nodiscard]] bool try_push(MicroTask task) noexcept {
        assert(task.fn != nullptr);
        const uint64_t b = bottom_.load(std::memory_order_relaxed);
        uint64_t used = b - cached_top_;
        if (used >= cap_) {
            cached_top_ = top_.load(std::memory_order_acquire);
            used = b - cached_top_;
            if (used >= cap_) {
                return false;
            }
        }
        AtomicMicroSlot& s = slots_[b & mask_];
        s.fn.store(task.fn, std::memory_order_relaxed);
        s.ctx.store(task.ctx, std::memory_order_relaxed);
        bottom_.store(b + 1u, std::memory_order_release);
        return true;
    }

    // Owner-only: publishes up to count tasks with a single release store on bottom_.
    [[nodiscard]] std::size_t try_push_batch(const MicroTask* tasks, std::size_t count) noexcept {
        if (count == 0u || tasks == nullptr) {
            return 0u;
        }
        const uint64_t b = bottom_.load(std::memory_order_relaxed);
        uint64_t used = b - cached_top_;
        if (used >= cap_ || (cap_ - used) < static_cast<uint64_t>(count)) {
            cached_top_ = top_.load(std::memory_order_acquire);
            used = b - cached_top_;
        }
        const std::size_t free_slots = (used < cap_) ? static_cast<std::size_t>(cap_ - used) : 0u;
        const std::size_t n = (count < free_slots) ? count : free_slots;
        if (n == 0u) {
            return 0u;
        }
        for (std::size_t i = 0u; i < n; ++i) {
            assert(tasks[i].fn != nullptr);
            AtomicMicroSlot& s = slots_[(b + static_cast<uint64_t>(i)) & mask_];
            s.fn.store(tasks[i].fn, std::memory_order_relaxed);
            s.ctx.store(tasks[i].ctx, std::memory_order_relaxed);
        }
        bottom_.store(b + static_cast<uint64_t>(n), std::memory_order_release);
        return n;
    }

    // Owner-only: release store on bottom_ preserves C++20 release-sequence happens-before.
    [[nodiscard]] bool try_pop(MicroTask& out) noexcept {
        const uint64_t old_b = bottom_.load(std::memory_order_relaxed);
        const uint64_t b = old_b - 1u;
        bottom_.store(b, std::memory_order_release);
        std::atomic_thread_fence(std::memory_order_seq_cst);

        uint64_t t = top_.load(std::memory_order_relaxed);
        const uint64_t avail = old_b - t;
        if (avail == 0u || avail > cap_) {
            bottom_.store(old_b, std::memory_order_relaxed);
            return false;
        }

        AtomicMicroSlot& s = slots_[b & mask_];
        MicroTask task{s.fn.load(std::memory_order_relaxed),
                       s.ctx.load(std::memory_order_relaxed)};

        if (avail > 1u) {
            out = task;
            return true;
        }

        const bool won = top_.compare_exchange_strong(
            t, t + 1u, std::memory_order_seq_cst, std::memory_order_relaxed);
        bottom_.store(old_b, std::memory_order_relaxed);
        if (!won) {
            return false;
        }
        cached_top_ = old_b;
        out = task;
        return true;
    }

    // Any thief thread: single-element linearizable steal.
    [[nodiscard]] StealStatus steal(MicroTask& out) noexcept {
        uint64_t t = top_.load(std::memory_order_acquire);
        std::atomic_thread_fence(std::memory_order_seq_cst);
        const uint64_t b = bottom_.load(std::memory_order_acquire);

        const uint64_t diff = b - t;
        if (diff == 0u || (diff >> 63) != 0u) {
            return StealStatus::empty;
        }
        if (diff > cap_) {
            return StealStatus::abort;
        }

        AtomicMicroSlot& s = slots_[t & mask_];
        MicroTask task{s.fn.load(std::memory_order_relaxed),
                       s.ctx.load(std::memory_order_relaxed)};

        if (!top_.compare_exchange_strong(
                t, t + 1u, std::memory_order_seq_cst, std::memory_order_relaxed)) {
            return StealStatus::abort;
        }
        out = task;
        return StealStatus::success;
    }

    // Best-effort batch steal: sequentially invokes linearizable single-element steal()
    // up to min(max_steal, max(1, approx_avail / 2)) times, stopping on first empty or abort.
    [[nodiscard]] std::size_t steal_batch(MicroTask* out, std::size_t max_steal) noexcept {
        if (max_steal == 0u || out == nullptr) {
            return 0u;
        }
        const uint64_t t0 = top_.load(std::memory_order_relaxed);
        const uint64_t b0 = bottom_.load(std::memory_order_relaxed);
        const uint64_t diff = b0 - t0;
        if (diff == 0u || (diff >> 63) != 0u) {
            return 0u;
        }
        const uint64_t avail = (diff > cap_) ? cap_ : diff;
        uint64_t target = avail / 2u;
        if (target == 0u) {
            target = 1u;
        }
        if (target > static_cast<uint64_t>(max_steal)) {
            target = static_cast<uint64_t>(max_steal);
        }
        std::size_t stolen = 0u;
        for (uint64_t i = 0u; i < target; ++i) {
            const StealStatus st = steal(out[stolen]);
            if (st == StealStatus::success) {
                ++stolen;
            } else {
                break;
            }
        }
        return stolen;
    }

    [[nodiscard]] uint64_t approx_size() const noexcept {
        const uint64_t t = top_.load(std::memory_order_relaxed);
        const uint64_t b = bottom_.load(std::memory_order_relaxed);
        const uint64_t diff = b - t;
        if (diff == 0u || (diff >> 63) != 0u) {
            return 0u;
        }
        return (diff > cap_) ? cap_ : diff;
    }

    [[nodiscard]] bool empty_acquire() const noexcept {
        const uint64_t t = top_.load(std::memory_order_acquire);
        const uint64_t b = bottom_.load(std::memory_order_acquire);
        const uint64_t diff = b - t;
        return diff == 0u || (diff >> 63) != 0u;
    }

    [[nodiscard]] uint64_t capacity() const noexcept { return cap_; }

    // Compile-time cache-line isolation verification helper
    static constexpr bool verify_layout() noexcept {
        return offsetof(BoundedChaseLevDeque, bottom_) >= kMicroCacheLineBytes &&
               (offsetof(BoundedChaseLevDeque, bottom_) % kMicroCacheLineBytes) == 0u &&
               offsetof(BoundedChaseLevDeque, top_) >=
                   offsetof(BoundedChaseLevDeque, bottom_) + kMicroCacheLineBytes &&
               (offsetof(BoundedChaseLevDeque, top_) % kMicroCacheLineBytes) == 0u;
    }

private:
    // Zone 0: Read-only geometry
    AtomicMicroSlot* slots_ = nullptr;
    uint64_t mask_ = 0u;
    uint64_t cap_ = 0u;

    // Zone 1: Owner-exclusive hot line
    alignas(kMicroCacheLineBytes) std::atomic<uint64_t> bottom_{0u};
    uint64_t cached_top_{0u};

    // Zone 2: Thief-contended hot line
    alignas(kMicroCacheLineBytes) std::atomic<uint64_t> top_{0u};
};

static_assert(std::is_standard_layout_v<BoundedChaseLevDeque>,
              "BoundedChaseLevDeque must be standard layout");
static_assert(BoundedChaseLevDeque::verify_layout(),
              "BoundedChaseLevDeque zones must be cache-line isolated");

} // namespace micro
} // namespace sluice

#endif // SLUICE_MICRO_DEQUE_HPP
