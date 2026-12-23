#ifndef SLUICE_NET_DRAIN_HPP
#define SLUICE_NET_DRAIN_HPP

#include <sluice/cxx/coro.hpp>
#include <sluice/cxx/types.hpp>

#include <atomic>
#include <cstdint>

namespace sluice {
namespace net {

enum class DrainState : uint8_t {
    running  = 0u,
    draining = 1u,
    drained  = 2u,
};

/**
 * Zero-allocation, lock-free graceful-drain state machine for Sluice::net servers.
 *
 * Packed 64-bit atomic word eliminates lost running -> draining -> drained transitions:
 *   bit 63     : draining flag (1 once begin_drain() is called)
 *   bit 62     : drained flag  (1 once draining && inflight == 0)
 *   bits 31..0 : active in-flight unit/connection count
 *
 * One-shot per server lifecycle (matches cxx::coro::CancelSource and Engine::request_close).
 * Zero OS headers, zero heap allocations, zero hidden threads.
 */
class DrainCoordinator {
public:
    static_assert(std::atomic<uint64_t>::is_always_lock_free,
                  "DrainCoordinator requires lock-free 64-bit atomics");

    class Guard {
    public:
        constexpr Guard() noexcept = default;
        Guard(const Guard&) = delete;
        Guard& operator=(const Guard&) = delete;

        Guard(Guard&& other) noexcept : owner_(other.owner_) {
            other.owner_ = nullptr;
        }

        Guard& operator=(Guard&& other) noexcept {
            if (this != &other) {
                release();
                owner_ = other.owner_;
                other.owner_ = nullptr;
            }
            return *this;
        }

        ~Guard() noexcept { release(); }

        [[nodiscard]] bool engaged() const noexcept { return owner_ != nullptr; }
        [[nodiscard]] explicit operator bool() const noexcept { return owner_ != nullptr; }

        void release() noexcept {
            if (owner_ != nullptr) {
                DrainCoordinator* const d = owner_;
                owner_ = nullptr;
                d->leave();
            }
        }

    private:
        friend class DrainCoordinator;
        explicit Guard(DrainCoordinator* owner) noexcept : owner_(owner) {}
        DrainCoordinator* owner_ = nullptr;
    };

    DrainCoordinator() noexcept = default;
    DrainCoordinator(const DrainCoordinator&) = delete;
    DrainCoordinator& operator=(const DrainCoordinator&) = delete;
    DrainCoordinator(DrainCoordinator&&) = delete;
    DrainCoordinator& operator=(DrainCoordinator&&) = delete;
    ~DrainCoordinator() noexcept = default;

    /// Attempts to admit a new in-flight operation/connection.
    /// Returns false immediately once begin_drain() has been invoked.
    [[nodiscard]] bool try_enter() noexcept {
        uint64_t cur = state_word_.load(std::memory_order_acquire);
        for (;;) {
            if ((cur & kDrainingBit) != 0u) {
                return false;
            }
            const uint32_t cnt = static_cast<uint32_t>(cur & kCountMask);
            if (cnt == UINT32_MAX) {
                return false;
            }
            const uint64_t desired = (cur & ~kCountMask) | static_cast<uint64_t>(cnt + 1u);
            if (state_word_.compare_exchange_weak(
                    cur, desired, std::memory_order_acq_rel, std::memory_order_acquire)) {
                return true;
            }
        }
    }

    /// RAII helper calling try_enter(); check bool(guard) before proceeding.
    [[nodiscard]] Guard enter_guard() noexcept {
        return try_enter() ? Guard(this) : Guard{};
    }

    /// Retires one admitted in-flight operation/connection.
    /// Atomically transitions to DrainState::drained when draining and count reaches 0.
    void leave() noexcept {
        uint64_t cur = state_word_.load(std::memory_order_acquire);
        for (;;) {
            const uint32_t cnt = static_cast<uint32_t>(cur & kCountMask);
            if (cnt == 0u) {
                return;
            }
            const uint32_t next_cnt = cnt - 1u;
            uint64_t desired = (cur & ~kCountMask) | static_cast<uint64_t>(next_cnt);
            if ((cur & kDrainingBit) != 0u && next_cnt == 0u) {
                desired |= kDrainedBit;
            }
            if (state_word_.compare_exchange_weak(
                    cur, desired, std::memory_order_acq_rel, std::memory_order_acquire)) {
                return;
            }
        }
    }

    /// Transitions from running -> draining (or immediately drained if inflight == 0).
    /// Cancels idle_cancel_token() to wake idle keep-alive connections without aborting
    /// active in-flight requests. Idempotent; returns true on the first call.
    bool begin_drain(uint64_t grace_timeout_ms = 0u) noexcept {
        uint64_t cur = state_word_.load(std::memory_order_acquire);
        bool first = false;
        for (;;) {
            if ((cur & kDrainingBit) != 0u) {
                break;
            }
            uint64_t desired = cur | kDrainingBit;
            if ((cur & kCountMask) == 0u) {
                desired |= kDrainedBit;
            }
            if (state_word_.compare_exchange_weak(
                    cur, desired, std::memory_order_acq_rel, std::memory_order_acquire)) {
                first = true;
                break;
            }
        }
        if (first) {
            uint64_t dl = 0u;
            if (grace_timeout_ms > 0u) {
                constexpr uint64_t kNsPerMs = 1000000ULL;
                constexpr uint64_t kMaxU64 = ~static_cast<uint64_t>(0u);
                const uint64_t now_ns = cxx::monotonic_now_ns();
                if (grace_timeout_ms >= kMaxU64 / kNsPerMs) {
                    dl = kMaxU64;
                } else {
                    const uint64_t delta = grace_timeout_ms * kNsPerMs;
                    dl = (now_ns > kMaxU64 - delta) ? kMaxU64 : (now_ns + delta);
                }
            }
            deadline_ns_.store(dl, std::memory_order_release);
            (void)idle_cancel_.request_cancel(cxx::Error::engine_closing);
        }
        return first;
    }

    [[nodiscard]] DrainState state() const noexcept {
        const uint64_t w = state_word_.load(std::memory_order_acquire);
        if ((w & kDrainedBit) != 0u) {
            return DrainState::drained;
        }
        if ((w & kDrainingBit) != 0u) {
            return DrainState::draining;
        }
        return DrainState::running;
    }

    [[nodiscard]] bool is_draining() const noexcept {
        return (state_word_.load(std::memory_order_acquire) & kDrainingBit) != 0u;
    }

    [[nodiscard]] bool is_drained() const noexcept {
        return (state_word_.load(std::memory_order_acquire) & kDrainedBit) != 0u;
    }

    [[nodiscard]] uint32_t inflight() const noexcept {
        return static_cast<uint32_t>(state_word_.load(std::memory_order_acquire) & kCountMask);
    }

    /// Deadline timestamp in monotonic nanoseconds (0 if no timeout or not yet published).
    /// Note: deadline publication is guaranteed visible once the winning begin_drain() call returns.
    [[nodiscard]] uint64_t deadline_ns() const noexcept {
        return deadline_ns_.load(std::memory_order_acquire);
    }

    [[nodiscard]] bool deadline_expired() const noexcept {
        const uint64_t dl = deadline_ns_.load(std::memory_order_acquire);
        return dl != 0u && cxx::monotonic_now_ns() >= dl;
    }

    [[nodiscard]] uint64_t remaining_grace_ms() const noexcept {
        const uint64_t dl = deadline_ns_.load(std::memory_order_acquire);
        if (dl == 0u) {
            return 0u;
        }
        const uint64_t now_ns = cxx::monotonic_now_ns();
        if (now_ns >= dl) {
            return 0u;
        }
        const uint64_t rem_ns = dl - now_ns;
        return 1u + (rem_ns - 1u) / 1000000ULL;
    }

    /// Cancellation token fired when begin_drain() is called; bind to idle keep-alive waits.
    [[nodiscard]] cxx::coro::CancelToken idle_cancel_token() noexcept {
        return idle_cancel_.token();
    }

private:
    static constexpr uint64_t kDrainingBit = uint64_t{1} << 63u;
    static constexpr uint64_t kDrainedBit  = uint64_t{1} << 62u;
    static constexpr uint64_t kCountMask   = uint64_t{0xFFFFFFFFu};

    std::atomic<uint64_t>  state_word_{0u};
    std::atomic<uint64_t>  deadline_ns_{0u};
    cxx::coro::CancelSource idle_cancel_{};
};

} // namespace net
} // namespace sluice

#endif // SLUICE_NET_DRAIN_HPP
