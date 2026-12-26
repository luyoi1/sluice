#ifndef SLUICE_NET_TCP_POOL_HPP
#define SLUICE_NET_TCP_POOL_HPP

#include <sluice/cxx/coro.hpp>
#include <sluice/cxx/expected.hpp>
#include <sluice/cxx/gate.hpp>
#include <sluice/cxx/timer.hpp>
#include <sluice/cxx/types.hpp>
#include <sluice/net/config.hpp>
#include <sluice/net/drain.hpp>
#include <sluice/net/net_loop.hpp>
#include <sluice/net/tcp.hpp>

#include <cstddef>
#include <cstdint>
#include <memory>
#include <utility>

// Self-contained opt-in USDT probe for TcpConnectionPool exhaustion
// (0 cross-module deps, 0 writable globals, 0 semaphores, include-order independent).
#if defined(SLUICE_ENABLE_USDT) && (SLUICE_ENABLE_USDT) && defined(__linux__) && defined(__has_include)
#  if __has_include(<sys/sdt.h>)
#    include <sys/sdt.h>
#    ifndef SLUICE_NET_USDT_ACTIVE
#      define SLUICE_NET_USDT_ACTIVE 1
#    endif
#  else
#    ifndef SLUICE_NET_USDT_ACTIVE
#      define SLUICE_NET_USDT_ACTIVE 0
#    endif
#  endif
#else
#  ifndef SLUICE_NET_USDT_ACTIVE
#    define SLUICE_NET_USDT_ACTIVE 0
#  endif
#endif

#if SLUICE_NET_USDT_ACTIVE
#  ifndef SLUICE_NET_USDT_DIAG_PUSH
#    if defined(__clang__)
#      define SLUICE_NET_USDT_DIAG_PUSH                                      \
          _Pragma("clang diagnostic push")                                   \
          _Pragma("clang diagnostic ignored \"-Wc++20-extensions\"")         \
          _Pragma("clang diagnostic ignored \"-Wgnu-zero-variadic-macro-arguments\"")
#      define SLUICE_NET_USDT_DIAG_POP _Pragma("clang diagnostic pop")
#    else
#      define SLUICE_NET_USDT_DIAG_PUSH
#      define SLUICE_NET_USDT_DIAG_POP
#    endif
#  endif

#  ifndef SLUICE_NET_USDT_TCP_POOL_EXHAUSTED
#    define SLUICE_NET_USDT_TCP_POOL_EXHAUSTED(max_conns, active_conns, idle_conns) \
        do {                                                                        \
            SLUICE_NET_USDT_DIAG_PUSH                                               \
            STAP_PROBE3(sluice_net, tcp_pool_exhausted,                             \
                (static_cast<std::uint32_t>(max_conns)),                            \
                (static_cast<std::uint32_t>(active_conns)),                         \
                (static_cast<std::uint32_t>(idle_conns)));                          \
            SLUICE_NET_USDT_DIAG_POP                                                \
        } while (0)
#  endif
#else
#  ifndef SLUICE_NET_USDT_TCP_POOL_EXHAUSTED
#    define SLUICE_NET_USDT_TCP_POOL_EXHAUSTED(max_conns, active_conns, idle_conns) \
        do {                                                                        \
            (void)(static_cast<std::uint32_t>(max_conns));                          \
            (void)(static_cast<std::uint32_t>(active_conns));                       \
            (void)(static_cast<std::uint32_t>(idle_conns));                         \
        } while (0)
#  endif
#endif // SLUICE_NET_USDT_ACTIVE

namespace sluice {
namespace net {

struct TcpPoolConfig {
    Endpoint           target{};
    uint32_t           max_idle = 0u;                  // 0 => MaxConns
    uint64_t           idle_timeout_ns = 60000000000ULL; // 0 => no idle expiry
    bool               probe_on_acquire = true;        // MSG_PEEK half-close health check
    bool               apply_keepalive = true;
    TcpKeepaliveConfig keepalive{};
    DrainCoordinator*  drain = nullptr;                // Optional graceful drain coordinator
    cxx::GateRef       gate{};                         // Optional ByteGate admission budget
    int64_t            bytes_per_conn = 0;             // > 0 reserves per-connection lease
    cxx::LaneClass     lane_class = cxx::LaneClass::fast;
};

struct TcpPoolStats {
    uint32_t capacity = 0u;
    uint32_t idle_count = 0u;
    uint32_t checked_out_count = 0u;
    uint32_t free_count = 0u;
    uint64_t acquires_total = 0u;
    uint64_t cache_hits = 0u;
    uint64_t cache_misses = 0u;
    uint64_t stale_evictions = 0u;
    uint64_t idle_timeout_evictions = 0u;
    uint64_t discards_total = 0u;
    uint64_t drain_rejections = 0u;
    uint64_t gate_rejections = 0u;
};

struct PooledTcpHandle {
    uint32_t slot_idx = kInvalidSlot;
    uint32_t generation = 0u;

    [[nodiscard]] constexpr bool valid() const noexcept {
        return slot_idx != kInvalidSlot && generation != 0u;
    }

    [[nodiscard]] constexpr bool operator==(const PooledTcpHandle& other) const noexcept {
        return slot_idx == other.slot_idx && generation == other.generation;
    }

    [[nodiscard]] constexpr bool operator!=(const PooledTcpHandle& other) const noexcept {
        return !(*this == other);
    }
};

/**
 * Zero-allocation, single-reactor-thread TCP connection pool with generational ABA handles,
 * optional DrainCoordinator integration, optional ByteGate lease accounting, idle expiry,
 * and MSG_PEEK half-close health probing.
 */
template <std::size_t MaxConns>
class TcpConnectionPool {
public:
    static_assert(MaxConns >= 1u && MaxConns <= 1024u,
                  "TcpConnectionPool MaxConns must be in [1, 1024]");

    TcpConnectionPool() noexcept = default;
    TcpConnectionPool(const TcpConnectionPool&) = delete;
    TcpConnectionPool& operator=(const TcpConnectionPool&) = delete;
    TcpConnectionPool(TcpConnectionPool&&) = delete;
    TcpConnectionPool& operator=(TcpConnectionPool&&) = delete;

    ~TcpConnectionPool() noexcept {
        close_all();
    }

    [[nodiscard]] cxx::Status init(NetLoop& loop, const TcpPoolConfig& cfg) noexcept {
        if (initialized_) {
            return cxx::Error::busy;
        }
        if (!loop.valid() || !cfg.target.valid()) {
            return cxx::Error::invalid_arg;
        }
        if (cfg.bytes_per_conn < 0) {
            return cxx::Error::invalid_arg;
        }
        loop_ = &loop;
        cfg_ = cfg;
        effective_max_idle_ = (cfg.max_idle == 0u || cfg.max_idle > static_cast<uint32_t>(MaxConns))
                                  ? static_cast<uint32_t>(MaxConns)
                                  : cfg.max_idle;
        idle_count_ = 0u;
        checked_out_count_ = 0u;
        free_count_ = static_cast<uint32_t>(MaxConns);
        acquires_total_ = 0u;
        cache_hits_ = 0u;
        cache_misses_ = 0u;
        stale_evictions_ = 0u;
        idle_timeout_evictions_ = 0u;
        discards_total_ = 0u;
        drain_rejections_ = 0u;
        gate_rejections_ = 0u;
        for (std::size_t i = 0u; i < MaxConns; ++i) {
            slots_[i].state = SlotState::free_slot;
            slots_[i].generation = next_gen(slots_[i].generation);
            slots_[i].idle_since_ns = 0u;
        }
        initialized_ = true;
        return cxx::Status::ok();
    }

    [[nodiscard]] bool initialized() const noexcept { return initialized_; }

    /// Acquires a healthy pooled TcpStream or connects a fresh one using a caller-supplied
    /// coroutine frame arena (zero heap allocation; compiles under SLUICE_CXX_FORBID_HEAP_ALLOC=1).
    /// Rejects with Error::engine_closing when DrainCoordinator is draining.
    template <typename Arena>
    [[nodiscard]] cxx::coro::ExpectedTask<PooledTcpHandle> async_acquire(
        std::allocator_arg_t, Arena& /*arena*/,
        cxx::coro::CancelToken cancel = {}) noexcept {
        if (!initialized_ || loop_ == nullptr || !loop_->valid()) {
            co_return cxx::Error::invalid_arg;
        }
        if (loop_->is_fork_poisoned()) {
            co_return cxx::Error::fork_poisoned;
        }

        DrainCoordinator::Guard guard{};
        if (cfg_.drain != nullptr) {
            guard = cfg_.drain->enter_guard();
            if (!guard) {
                ++drain_rejections_;
                co_return cxx::Error::engine_closing;
            }
        }

        // 1. Try reusing an existing healthy idle connection (evicting expired or peer-closed slots).
        const uint64_t now_ns = cxx::monotonic_now_ns();
        for (std::size_t i = 0u; i < MaxConns; ++i) {
            Slot& s = slots_[i];
            if (s.state != SlotState::idle) {
                continue;
            }
            if (cfg_.idle_timeout_ns > 0u &&
                now_ns >= s.idle_since_ns &&
                (now_ns - s.idle_since_ns) >= cfg_.idle_timeout_ns) {
                evict_idle_slot(s);
                ++idle_timeout_evictions_;
                continue;
            }
            if (!s.stream.valid()) {
                evict_idle_slot(s);
                ++stale_evictions_;
                continue;
            }
            if (cfg_.probe_on_acquire) {
                auto pr = s.stream.probe_peer_closed();
                if (!pr.has_value() || *pr) {
                    evict_idle_slot(s);
                    ++stale_evictions_;
                    continue;
                }
            }
            s.state = SlotState::checked_out;
            s.drain_guard = std::move(guard);
            --idle_count_;
            ++checked_out_count_;
            ++acquires_total_;
            ++cache_hits_;
            co_return PooledTcpHandle{static_cast<uint32_t>(i), s.generation};
        }

        // 2. Cache miss: claim a free slot before suspending on async_connect so MaxConns is never exceeded.
        uint32_t free_idx = kInvalidSlot;
        for (std::size_t i = 0u; i < MaxConns; ++i) {
            if (slots_[i].state == SlotState::free_slot) {
                free_idx = static_cast<uint32_t>(i);
                break;
            }
        }
        if (free_idx == kInvalidSlot) {
            SLUICE_NET_USDT_TCP_POOL_EXHAUSTED(
                static_cast<uint32_t>(MaxConns), checked_out_count_, idle_count_);
            co_return cxx::Error::busy;
        }

        cxx::Lease lease{};
        if (cfg_.gate.valid() && cfg_.bytes_per_conn > 0) {
            auto lexp = cfg_.gate.try_acquire(cfg_.lane_class, cfg_.bytes_per_conn);
            if (!lexp) {
                ++gate_rejections_;
                co_return lexp.error();
            }
            lease = std::move(*lexp);
        }

        Slot& slot = slots_[free_idx];
        slot.state = SlotState::checked_out;
        slot.lease = std::move(lease);
        slot.drain_guard = std::move(guard);
        --free_count_;
        ++checked_out_count_;
        const uint32_t reserved_gen = slot.generation;

        auto conn = co_await TcpStream::async_connect(*loop_, cfg_.target, cancel);
        if (!conn) {
            if (slot.state == SlotState::checked_out && slot.generation == reserved_gen) {
                release_slot_to_free(slot);
            }
            co_return conn.error();
        }

        if (!initialized_ || slot.state != SlotState::checked_out || slot.generation != reserved_gen) {
            (void)conn->close();
            co_return cxx::Error::cancelled;
        }

        slot.stream = std::move(*conn);
        if (cfg_.apply_keepalive) {
            (void)slot.stream.set_keepalive(cfg_.keepalive);
        }
        ++acquires_total_;
        ++cache_misses_;
        co_return PooledTcpHandle{free_idx, reserved_gen};
    }

#if SLUICE_CXX_CORO_DEFAULT_HEAP_ENABLED
    /// Acquires a healthy pooled TcpStream or connects a fresh one (single-reactor-thread).
    /// Rejects with Error::engine_closing when DrainCoordinator is draining.
    [[nodiscard]] cxx::coro::ExpectedTask<PooledTcpHandle> async_acquire(
        cxx::coro::CancelToken cancel = {}) noexcept {
        if (!initialized_ || loop_ == nullptr || !loop_->valid()) {
            co_return cxx::Error::invalid_arg;
        }
        if (loop_->is_fork_poisoned()) {
            co_return cxx::Error::fork_poisoned;
        }

        DrainCoordinator::Guard guard{};
        if (cfg_.drain != nullptr) {
            guard = cfg_.drain->enter_guard();
            if (!guard) {
                ++drain_rejections_;
                co_return cxx::Error::engine_closing;
            }
        }

        const uint64_t now_ns = cxx::monotonic_now_ns();
        for (std::size_t i = 0u; i < MaxConns; ++i) {
            Slot& s = slots_[i];
            if (s.state != SlotState::idle) {
                continue;
            }
            if (cfg_.idle_timeout_ns > 0u &&
                now_ns >= s.idle_since_ns &&
                (now_ns - s.idle_since_ns) >= cfg_.idle_timeout_ns) {
                evict_idle_slot(s);
                ++idle_timeout_evictions_;
                continue;
            }
            if (!s.stream.valid()) {
                evict_idle_slot(s);
                ++stale_evictions_;
                continue;
            }
            if (cfg_.probe_on_acquire) {
                auto pr = s.stream.probe_peer_closed();
                if (!pr.has_value() || *pr) {
                    evict_idle_slot(s);
                    ++stale_evictions_;
                    continue;
                }
            }
            s.state = SlotState::checked_out;
            s.drain_guard = std::move(guard);
            --idle_count_;
            ++checked_out_count_;
            ++acquires_total_;
            ++cache_hits_;
            co_return PooledTcpHandle{static_cast<uint32_t>(i), s.generation};
        }

        uint32_t free_idx = kInvalidSlot;
        for (std::size_t i = 0u; i < MaxConns; ++i) {
            if (slots_[i].state == SlotState::free_slot) {
                free_idx = static_cast<uint32_t>(i);
                break;
            }
        }
        if (free_idx == kInvalidSlot) {
            SLUICE_NET_USDT_TCP_POOL_EXHAUSTED(
                static_cast<uint32_t>(MaxConns), checked_out_count_, idle_count_);
            co_return cxx::Error::busy;
        }

        cxx::Lease lease{};
        if (cfg_.gate.valid() && cfg_.bytes_per_conn > 0) {
            auto lexp = cfg_.gate.try_acquire(cfg_.lane_class, cfg_.bytes_per_conn);
            if (!lexp) {
                ++gate_rejections_;
                co_return lexp.error();
            }
            lease = std::move(*lexp);
        }

        Slot& slot = slots_[free_idx];
        slot.state = SlotState::checked_out;
        slot.lease = std::move(lease);
        slot.drain_guard = std::move(guard);
        --free_count_;
        ++checked_out_count_;
        const uint32_t reserved_gen = slot.generation;

        auto conn = co_await TcpStream::async_connect(*loop_, cfg_.target, cancel);
        if (!conn) {
            if (slot.state == SlotState::checked_out && slot.generation == reserved_gen) {
                release_slot_to_free(slot);
            }
            co_return conn.error();
        }

        if (!initialized_ || slot.state != SlotState::checked_out || slot.generation != reserved_gen) {
            (void)conn->close();
            co_return cxx::Error::cancelled;
        }

        slot.stream = std::move(*conn);
        if (cfg_.apply_keepalive) {
            (void)slot.stream.set_keepalive(cfg_.keepalive);
        }
        ++acquires_total_;
        ++cache_misses_;
        co_return PooledTcpHandle{free_idx, reserved_gen};
    }
#endif

    [[nodiscard]] TcpStream* get(PooledTcpHandle h) noexcept {
        Slot* const s = resolve_checked_out(h);
        return (s != nullptr) ? &s->stream : nullptr;
    }

    [[nodiscard]] const TcpStream* get(PooledTcpHandle h) const noexcept {
        const Slot* const s = resolve_checked_out(h);
        return (s != nullptr) ? &s->stream : nullptr;
    }

    /// Returns a healthy checked-out connection to the idle pool (or closes it if draining or at max_idle).
    [[nodiscard]] cxx::Status release_healthy(PooledTcpHandle h) noexcept {
        Slot* const s = resolve_checked_out(h);
        if (s == nullptr) {
            return cxx::Error::invalid_arg;
        }
        const bool draining = (cfg_.drain != nullptr && cfg_.drain->is_draining());
        if (!s->stream.valid() || draining || idle_count_ >= effective_max_idle_) {
            release_slot_to_free(*s);
            return cxx::Status::ok();
        }
        s->idle_since_ns = cxx::monotonic_now_ns();
        s->generation = next_gen(s->generation);
        s->state = SlotState::idle;
        --checked_out_count_;
        ++idle_count_;
        s->drain_guard.release();
        return cxx::Status::ok();
    }

    /// Unconditionally closes a checked-out connection and releases its ByteGate lease + DrainCoordinator guard.
    [[nodiscard]] cxx::Status discard(PooledTcpHandle h) noexcept {
        Slot* const s = resolve_checked_out(h);
        if (s == nullptr) {
            return cxx::Error::invalid_arg;
        }
        ++discards_total_;
        release_slot_to_free(*s);
        return cxx::Status::ok();
    }

    /// Evicts all idle connections that have exceeded idle_timeout_ns.
    std::size_t evict_expired_idle() noexcept {
        if (!initialized_ || cfg_.idle_timeout_ns == 0u) {
            return 0u;
        }
        const uint64_t now_ns = cxx::monotonic_now_ns();
        std::size_t evicted = 0u;
        for (std::size_t i = 0u; i < MaxConns; ++i) {
            Slot& s = slots_[i];
            if (s.state == SlotState::idle &&
                now_ns >= s.idle_since_ns &&
                (now_ns - s.idle_since_ns) >= cfg_.idle_timeout_ns) {
                evict_idle_slot(s);
                ++idle_timeout_evictions_;
                ++evicted;
            }
        }
        return evicted;
    }

    /// Closes all idle connections and releases their ByteGate leases immediately.
    void close_all_idle() noexcept {
        if (!initialized_) {
            return;
        }
        for (std::size_t i = 0u; i < MaxConns; ++i) {
            if (slots_[i].state == SlotState::idle) {
                evict_idle_slot(slots_[i]);
            }
        }
    }

    /// Closes all connections (idle and checked-out) and releases all leases and drain guards.
    void close_all() noexcept {
        if (!initialized_) {
            return;
        }
        for (std::size_t i = 0u; i < MaxConns; ++i) {
            Slot& s = slots_[i];
            if (s.state == SlotState::idle) {
                evict_idle_slot(s);
            } else if (s.state == SlotState::checked_out) {
                release_slot_to_free(s);
            }
        }
        initialized_ = false;
        loop_ = nullptr;
    }

    [[nodiscard]] TcpPoolStats stats() const noexcept {
        TcpPoolStats st{};
        st.capacity = static_cast<uint32_t>(MaxConns);
        st.idle_count = idle_count_;
        st.checked_out_count = checked_out_count_;
        st.free_count = free_count_;
        st.acquires_total = acquires_total_;
        st.cache_hits = cache_hits_;
        st.cache_misses = cache_misses_;
        st.stale_evictions = stale_evictions_;
        st.idle_timeout_evictions = idle_timeout_evictions_;
        st.discards_total = discards_total_;
        st.drain_rejections = drain_rejections_;
        st.gate_rejections = gate_rejections_;
        return st;
    }

private:
    enum class SlotState : uint8_t {
        free_slot   = 0u,
        idle        = 1u,
        checked_out = 2u,
    };

    struct Slot {
        SlotState               state = SlotState::free_slot;
        uint32_t                generation = 1u;
        uint64_t                idle_since_ns = 0u;
        TcpStream               stream{};
        cxx::Lease              lease{};
        DrainCoordinator::Guard drain_guard{};
    };

    static constexpr uint32_t next_gen(uint32_t g) noexcept {
        return (g == 0xFFFFFFFFu) ? 1u : (g + 1u);
    }

    Slot* resolve_checked_out(PooledTcpHandle h) noexcept {
        if (!initialized_ || h.slot_idx >= static_cast<uint32_t>(MaxConns) || h.generation == 0u) {
            return nullptr;
        }
        Slot& s = slots_[h.slot_idx];
        if (s.state != SlotState::checked_out || s.generation != h.generation) {
            return nullptr;
        }
        return &s;
    }

    const Slot* resolve_checked_out(PooledTcpHandle h) const noexcept {
        if (!initialized_ || h.slot_idx >= static_cast<uint32_t>(MaxConns) || h.generation == 0u) {
            return nullptr;
        }
        const Slot& s = slots_[h.slot_idx];
        if (s.state != SlotState::checked_out || s.generation != h.generation) {
            return nullptr;
        }
        return &s;
    }

    void evict_idle_slot(Slot& s) noexcept {
        (void)s.stream.close();
        (void)s.lease.reset();
        s.drain_guard.release();
        s.idle_since_ns = 0u;
        s.generation = next_gen(s.generation);
        s.state = SlotState::free_slot;
        --idle_count_;
        ++free_count_;
    }

    void release_slot_to_free(Slot& s) noexcept {
        (void)s.stream.close();
        (void)s.lease.reset();
        s.idle_since_ns = 0u;
        s.generation = next_gen(s.generation);
        s.state = SlotState::free_slot;
        --checked_out_count_;
        ++free_count_;
        s.drain_guard.release();
    }

    NetLoop*      loop_ = nullptr;
    TcpPoolConfig cfg_{};
    uint32_t      effective_max_idle_ = static_cast<uint32_t>(MaxConns);
    bool          initialized_ = false;
    uint32_t      idle_count_ = 0u;
    uint32_t      checked_out_count_ = 0u;
    uint32_t      free_count_ = static_cast<uint32_t>(MaxConns);
    uint64_t      acquires_total_ = 0u;
    uint64_t      cache_hits_ = 0u;
    uint64_t      cache_misses_ = 0u;
    uint64_t      stale_evictions_ = 0u;
    uint64_t      idle_timeout_evictions_ = 0u;
    uint64_t      discards_total_ = 0u;
    uint64_t      drain_rejections_ = 0u;
    uint64_t      gate_rejections_ = 0u;
    Slot          slots_[MaxConns]{};
};

} // namespace net
} // namespace sluice

#endif // SLUICE_NET_TCP_POOL_HPP
