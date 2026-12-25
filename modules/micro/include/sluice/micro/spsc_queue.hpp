#ifndef SLUICE_MICRO_SPSC_QUEUE_HPP
#define SLUICE_MICRO_SPSC_QUEUE_HPP

#include <sluice/micro/config.hpp>

#include <atomic>
#include <cassert>
#include <cstddef>
#include <cstdint>
#include <type_traits>

namespace sluice {
namespace micro {

// Zero-allocation bounded single-producer single-consumer (SPSC) ring queue.
// Caller owns backing storage (power-of-two capacity). Wraparound-safe 64-bit
// monotonic indices; producer and consumer hot state are cache-line isolated.
//
// Zone 0 (RO): slots_, cap_, mask_
// Zone 1 (Producer-hot, cache-line isolated): tail_, cached_head_
// Zone 2 (Consumer-hot, cache-line isolated): head_, cached_tail_
template <typename T>
class BoundedSpscQueue {
    static_assert(std::is_trivially_copyable_v<T>,
                  "BoundedSpscQueue<T> requires T to be trivially copyable");
    static_assert(std::is_default_constructible_v<T>,
                  "BoundedSpscQueue<T> requires T to be default constructible");

public:
    BoundedSpscQueue() noexcept = default;
    BoundedSpscQueue(const BoundedSpscQueue&) = delete;
    BoundedSpscQueue& operator=(const BoundedSpscQueue&) = delete;

    void init(T* slots, uint32_t capacity) noexcept {
        assert(slots != nullptr);
        assert(is_power_of_two_u32(capacity));
        slots_ = slots;
        cap_ = static_cast<uint64_t>(capacity);
        mask_ = cap_ - 1u;
        tail_.store(0u, std::memory_order_relaxed);
        cached_head_ = 0u;
        head_.store(0u, std::memory_order_relaxed);
        cached_tail_ = 0u;
    }

    [[nodiscard]] uint32_t capacity() const noexcept {
        return static_cast<uint32_t>(cap_);
    }

    // Producer-only: 0 CAS, 0 remote reads in steady state, 1 release store.
    [[nodiscard]] bool try_push(const T& item) noexcept {
        const uint64_t t = tail_.load(std::memory_order_relaxed);
        if ((t - cached_head_) >= cap_) {
            cached_head_ = head_.load(std::memory_order_acquire);
            if ((t - cached_head_) >= cap_) {
                return false;
            }
        }
        slots_[t & mask_] = item;
        tail_.store(t + 1u, std::memory_order_release);
        return true;
    }

    // Producer-only: publishes up to count items with a single release store.
    [[nodiscard]] std::size_t try_push_batch(const T* items, std::size_t count) noexcept {
        if (count == 0u || items == nullptr) {
            return 0u;
        }
        const uint64_t t = tail_.load(std::memory_order_relaxed);
        uint64_t used = t - cached_head_;
        if (used >= cap_ || (cap_ - used) < static_cast<uint64_t>(count)) {
            cached_head_ = head_.load(std::memory_order_acquire);
            used = t - cached_head_;
        }
        const std::size_t free_slots =
            (used < cap_) ? static_cast<std::size_t>(cap_ - used) : 0u;
        const std::size_t n = (count < free_slots) ? count : free_slots;
        if (n == 0u) {
            return 0u;
        }
        for (std::size_t i = 0u; i < n; ++i) {
            slots_[(t + static_cast<uint64_t>(i)) & mask_] = items[i];
        }
        tail_.store(t + static_cast<uint64_t>(n), std::memory_order_release);
        return n;
    }

    // Consumer-only: 0 CAS, 0 remote reads in steady state, 1 release store.
    [[nodiscard]] bool try_pop(T& out) noexcept {
        const uint64_t h = head_.load(std::memory_order_relaxed);
        if (h == cached_tail_) {
            cached_tail_ = tail_.load(std::memory_order_acquire);
            if (h == cached_tail_) {
                return false;
            }
        }
        out = slots_[h & mask_];
        head_.store(h + 1u, std::memory_order_release);
        return true;
    }

    // Consumer-only: drains up to max_count items with a single release store.
    [[nodiscard]] std::size_t try_pop_batch(T* out, std::size_t max_count) noexcept {
        if (max_count == 0u || out == nullptr) {
            return 0u;
        }
        const uint64_t h = head_.load(std::memory_order_relaxed);
        uint64_t avail = cached_tail_ - h;
        if (avail < static_cast<uint64_t>(max_count)) {
            cached_tail_ = tail_.load(std::memory_order_acquire);
            avail = cached_tail_ - h;
        }
        const std::size_t n =
            (static_cast<uint64_t>(max_count) < avail)
                ? max_count
                : static_cast<std::size_t>(avail);
        if (n == 0u) {
            return 0u;
        }
        for (std::size_t i = 0u; i < n; ++i) {
            out[i] = slots_[(h + static_cast<uint64_t>(i)) & mask_];
        }
        head_.store(h + static_cast<uint64_t>(n), std::memory_order_release);
        return n;
    }

    [[nodiscard]] bool empty_acquire() const noexcept {
        const uint64_t h = head_.load(std::memory_order_acquire);
        const uint64_t t = tail_.load(std::memory_order_acquire);
        return h == t;
    }

    [[nodiscard]] std::size_t size_approx() const noexcept {
        const uint64_t h = head_.load(std::memory_order_acquire);
        const uint64_t t = tail_.load(std::memory_order_acquire);
        return (t >= h) ? static_cast<std::size_t>(t - h) : 0u;
    }

private:
    // Zone 0: Read-only
    T* slots_ = nullptr;
    uint64_t cap_ = 0u;
    uint64_t mask_ = 0u;

    // Zone 1: Producer-hot
    alignas(kMicroCacheLineBytes) std::atomic<uint64_t> tail_{0u};
    uint64_t cached_head_ = 0u;

    // Zone 2: Consumer-hot
    alignas(kMicroCacheLineBytes) std::atomic<uint64_t> head_{0u};
    uint64_t cached_tail_ = 0u;
};

} // namespace micro
} // namespace sluice

#endif // SLUICE_MICRO_SPSC_QUEUE_HPP
