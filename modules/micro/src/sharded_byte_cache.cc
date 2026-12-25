#include <sluice/micro/sharded_byte_cache.hpp>

#include "micro_cgroup.h"
#include "micro_fork_guard.h"
#include "micro_parker.h"

#include <atomic>
#include <cassert>
#include <cstddef>
#include <cstdint>
#include <limits>
#include <mutex>
#include <new>
#include <thread>

namespace sluice {
namespace micro {

namespace {

inline int64_t sat_add_i64(int64_t a, int64_t b) noexcept {
    if (b > 0 && a > std::numeric_limits<int64_t>::max() - b) {
        return std::numeric_limits<int64_t>::max();
    }
    if (b < 0 && a < std::numeric_limits<int64_t>::min() - b) {
        return std::numeric_limits<int64_t>::min();
    }
    return a + b;
}

inline uint32_t next_pow2_u32(uint32_t v) noexcept {
    if (v <= 1u) {
        return 1u;
    }
    --v;
    v |= v >> 1;
    v |= v >> 2;
    v |= v >> 4;
    v |= v >> 8;
    v |= v >> 16;
    return v + 1u;
}

inline uint32_t auto_shard_count() noexcept {
    const uint32_t eff = detail::micro_detect_cgroup_cpus().effective_cpus;
    uint32_t want = (eff == 0u ? 4u : eff) * 2u;
    if (want < 8u) {
        want = 8u;
    }
    if (want > 256u) {
        want = 256u;
    }
    return next_pow2_u32(want);
}

inline bool is_in_forbidden_close_ctx() noexcept {
    constexpr uint32_t kForbidden =
        SLC_THREAD_CTX_IN_WORKER | SLC_THREAD_CTX_IN_CALLBACK | SLC_THREAD_CTX_IN_TIMER;
    return (slc_thread_context_flags() & kForbidden) != 0u;
}

inline bool is_in_wake_fn_ctx() noexcept {
    return (slc_thread_context_flags() & SLC_THREAD_CTX_IN_WAKE_FN) != 0u;
}

std::atomic<uint32_t> g_shard_rr{0u};
thread_local uint32_t g_tls_shard_slot = 0u;
thread_local bool g_tls_shard_init = false;
thread_local uint32_t g_tls_rel_count = 0u;

inline uint32_t current_thread_shard(uint32_t shard_mask) noexcept {
    if (SLUICE_MICRO_UNLIKELY(!g_tls_shard_init)) {
        g_tls_shard_slot = g_shard_rr.fetch_add(1u, std::memory_order_relaxed);
        g_tls_shard_init = true;
    }
    return g_tls_shard_slot & shard_mask;
}

} // namespace

namespace detail {

struct alignas(kMicroCacheLineBytes) ByteCacheShard {
    // Line 0: Owner fast path (release guard shares owner's already-dirty cache line)
    alignas(kMicroCacheLineBytes) std::atomic<int64_t> local_avail{0};
    std::atomic<uint64_t> active_releases{0u};
    std::atomic<uint64_t> stat_fast_hits{0u};

    // Line 1: Cross-thread return target (isolated from Line 0)
    alignas(kMicroCacheLineBytes) std::atomic<int64_t> remote_returned{0};
    std::atomic<uint64_t> stat_remote_returns{0u};

    // Line 2: Cold refill / shrink control
    alignas(kMicroCacheLineBytes) std::mutex refill_mu{};
    slc_lease_token_t backing_token = 0u;
    std::atomic<int64_t> backing_bytes{0};
    std::atomic<uint64_t> stat_refills{0u};
    std::atomic<uint64_t> stat_shrinks{0u};
    std::atomic<uint64_t> stat_reclaims{0u};
};

struct alignas(kMicroCacheLineBytes) ShardedByteCacheImpl {
    slc_gate_t gate = nullptr;
    ShardedByteCacheConfig cfg{};
    uint32_t shard_count = 0u;
    uint32_t shard_mask = 0u;
    uint64_t create_fork_gen = 0u;
    uint64_t create_pid = 0u;
    ByteCacheShard* shards = nullptr;

    alignas(kMicroCacheLineBytes) std::atomic<bool> closing{false};
    std::atomic<uint64_t> active_direct_leases{0u};
    std::atomic<uint64_t> stat_bypasses{0u};

    bool core_has_waiters() const noexcept {
        slc_gate_stats_t raw{};
        raw.struct_size = static_cast<uint32_t>(sizeof(raw));
        raw.abi_version = SLC_GATE_STATS_ABI_VERSION;
        if (slc_gate_get_stats(gate, &raw) != SLC_OK) {
            return false;
        }
        return (raw.queued_fast + raw.queued_slow) > 0u;
    }

    int64_t core_total_bytes() const noexcept {
        slc_gate_stats_t raw{};
        raw.struct_size = static_cast<uint32_t>(sizeof(raw));
        raw.abi_version = SLC_GATE_STATS_ABI_VERSION;
        if (slc_gate_get_stats(gate, &raw) != SLC_OK) {
            return 0;
        }
        return raw.total_bytes;
    }

    static bool try_consume_local(ByteCacheShard& shard, int64_t bytes) noexcept {
        int64_t cur = shard.local_avail.load(std::memory_order_acquire);
        while (cur >= bytes) {
            if (shard.local_avail.compare_exchange_weak(
                    cur, cur - bytes, std::memory_order_acq_rel, std::memory_order_acquire)) {
                return true;
            }
        }
        return false;
    }

    MicroLease make_cached_lease(uint32_t shard_idx, int64_t bytes) noexcept {
        MicroLease lease;
        lease.owner_ = this;
        lease.payload_ = static_cast<uint64_t>(bytes);
        lease.shard_idx_ = shard_idx;
        lease.flags_ = 0u;
        return lease;
    }

    MicroLease make_direct_lease(slc_lease_token_t tok) noexcept {
        MicroLease lease;
        lease.owner_ = this;
        lease.payload_ = static_cast<uint64_t>(tok);
        lease.shard_idx_ = 0u;
        lease.flags_ = 1u;
        return lease;
    }

    cxx::Expected<MicroLease, cxx::Error> acquire_direct(
        cxx::LaneClass cls, int64_t bytes) noexcept {
        // Dekker order with close(): increment active_direct_leases BEFORE checking closing
        active_direct_leases.fetch_add(1u, std::memory_order_seq_cst);
        if (closing.load(std::memory_order_seq_cst)) {
            active_direct_leases.fetch_sub(1u, std::memory_order_release);
            return cxx::Error::engine_closing;
        }
        slc_lease_token_t tok = 0u;
        const slc_err_t rc = slc_gate_try_acquire(
            gate, nullptr, 0u, static_cast<slc_lane_class_t>(cls), bytes, &tok);
        if (rc != SLC_OK) {
            active_direct_leases.fetch_sub(1u, std::memory_order_release);
            return cxx::from_raw_error(rc);
        }
        stat_bypasses.fetch_add(1u, std::memory_order_relaxed);
        return make_direct_lease(tok);
    }

    // Caller MUST hold shard.refill_mu_. Returns bytes freed back to Core.
    int64_t shrink_shard_locked(ByteCacheShard& shard,
                                int64_t keep_target,
                                bool count_as_reclaim) noexcept {
        if (shard.backing_token == 0u) {
            return 0;
        }
        const int64_t harvested = shard.remote_returned.exchange(0, std::memory_order_acq_rel);
        if (harvested > 0) {
            shard.local_avail.fetch_add(harvested, std::memory_order_acq_rel);
        }
        int64_t cur = shard.local_avail.load(std::memory_order_acquire);
        int64_t shrink = 0;
        while (cur > keep_target) {
            const int64_t candidate = cur - keep_target;
            if (shard.local_avail.compare_exchange_weak(
                    cur, keep_target, std::memory_order_acq_rel, std::memory_order_acquire)) {
                shrink = candidate;
                break;
            }
        }
        if (shrink <= 0) {
            return 0;
        }
        const int64_t cur_backing = shard.backing_bytes.load(std::memory_order_relaxed);
        const int64_t new_backing = cur_backing - shrink;
        if (new_backing <= 0) {
            const slc_err_t rc = slc_gate_release(gate, shard.backing_token);
            if (rc != SLC_OK) {
                shard.local_avail.fetch_add(shrink, std::memory_order_release);
                return 0;
            }
            shard.backing_token = 0u;
            shard.backing_bytes.store(0, std::memory_order_release);
        } else {
            const slc_err_t rc = slc_gate_shrink_lease(gate, shard.backing_token, new_backing);
            if (rc != SLC_OK) {
                shard.local_avail.fetch_add(shrink, std::memory_order_release);
                return 0;
            }
            shard.backing_bytes.store(new_backing, std::memory_order_release);
        }
        shard.stat_shrinks.fetch_add(1u, std::memory_order_relaxed);
        if (count_as_reclaim) {
            shard.stat_reclaims.fetch_add(1u, std::memory_order_relaxed);
        }
        return shrink;
    }

    int64_t try_shrink_shard(uint32_t shard_idx, int64_t keep_target, bool count_as_reclaim) noexcept {
        ByteCacheShard& shard = shards[shard_idx];
        if (!shard.refill_mu.try_lock()) {
            return 0;
        }
        const int64_t freed = shrink_shard_locked(shard, keep_target, count_as_reclaim);
        shard.refill_mu.unlock();
        return freed;
    }

    static constexpr uint32_t kMaxShards = 256u;

    struct DetachedBatch {
        slc_lease_token_t tokens[kMaxShards]{};
        uint32_t shard_ids[kMaxShards]{};
        int64_t saved_bytes[kMaxShards]{};
        uint32_t count = 0u;
    };

    slc_err_t release_tokens_batch(const slc_lease_token_t* tokens,
                                   std::size_t count,
                                   std::size_t& out_released) noexcept {
        out_released = 0u;
        if (count == 0u) {
            return SLC_OK;
        }
#if defined(SLC_ABI_VERSION_1_10)
        return slc_gate_release_batch(gate, tokens, count, &out_released);
#else
        for (std::size_t i = 0u; i < count; ++i) {
            const slc_err_t rc = slc_gate_release(gate, tokens[i]);
            if (rc != SLC_OK) {
                return rc;
            }
            ++out_released;
        }
        return SLC_OK;
#endif
    }

    // Caller MUST hold shard.refill_mu_.
    // Full idle release (new_backing <= 0) detaches the token into `batch` for a single
    // lock-free slc_gate_release_batch() call; partial shrink calls slc_gate_shrink_lease inline.
    int64_t try_shrink_or_detach_locked(uint32_t shard_idx,
                                        int64_t keep_target,
                                        bool count_as_reclaim,
                                        DetachedBatch& batch) noexcept {
        ByteCacheShard& shard = shards[shard_idx];
        if (shard.backing_token == 0u) {
            return 0;
        }
        const int64_t harvested = shard.remote_returned.exchange(0, std::memory_order_acq_rel);
        if (harvested > 0) {
            shard.local_avail.fetch_add(harvested, std::memory_order_acq_rel);
        }
        int64_t cur = shard.local_avail.load(std::memory_order_acquire);
        int64_t shrink = 0;
        while (cur > keep_target) {
            const int64_t candidate = cur - keep_target;
            if (shard.local_avail.compare_exchange_weak(
                    cur, keep_target, std::memory_order_acq_rel, std::memory_order_acquire)) {
                shrink = candidate;
                break;
            }
        }
        if (shrink <= 0) {
            return 0;
        }
        const int64_t cur_backing = shard.backing_bytes.load(std::memory_order_relaxed);
        const int64_t new_backing = cur_backing - shrink;
        if (new_backing <= 0) {
            assert(batch.count < kMaxShards);
            batch.tokens[batch.count] = shard.backing_token;
            batch.shard_ids[batch.count] = shard_idx;
            batch.saved_bytes[batch.count] = shrink;
            ++batch.count;
            shard.backing_token = 0u;
            shard.backing_bytes.store(0, std::memory_order_release);
            return 0;
        }
        const slc_err_t rc = slc_gate_shrink_lease(gate, shard.backing_token, new_backing);
        if (rc != SLC_OK) {
            shard.local_avail.fetch_add(shrink, std::memory_order_release);
            return 0;
        }
        shard.backing_bytes.store(new_backing, std::memory_order_release);
        shard.stat_shrinks.fetch_add(1u, std::memory_order_relaxed);
        if (count_as_reclaim) {
            shard.stat_reclaims.fetch_add(1u, std::memory_order_relaxed);
        }
        return shrink;
    }

    int64_t reclaim_idle_range(uint32_t exclude_idx,
                               int64_t goal_bytes,
                               slc_err_t* out_fork_err = nullptr) noexcept {
        if (out_fork_err != nullptr) {
            *out_fork_err = SLC_OK;
        }
        // Pin `this` on caller's shard so concurrent close() observes active_releases > 0
        // while detached tokens are in flight to slc_gate_release_batch().
        const uint32_t my_shard = current_thread_shard(shard_mask);
        struct ReleaseGuard {
            std::atomic<uint64_t>& cnt;
            explicit ReleaseGuard(std::atomic<uint64_t>& c) noexcept : cnt(c) {
                cnt.fetch_add(1u, std::memory_order_acq_rel);
            }
            ~ReleaseGuard() noexcept {
                cnt.fetch_sub(1u, std::memory_order_release);
            }
        } guard(shards[my_shard].active_releases);

        DetachedBatch batch{};
        int64_t partial_freed = 0;
        int64_t pending_detached = 0;

        for (uint32_t i = 0u; i < shard_count; ++i) {
            if (i == exclude_idx) {
                continue;
            }
            ByteCacheShard& shard = shards[i];
            if (!shard.refill_mu.try_lock()) {
                continue;
            }
            const uint32_t prev_cnt = batch.count;
            const int64_t shrunk = try_shrink_or_detach_locked(i, 0, true, batch);
            shard.refill_mu.unlock();

            partial_freed = sat_add_i64(partial_freed, shrunk);
            if (batch.count > prev_cnt) {
                pending_detached = sat_add_i64(pending_detached, batch.saved_bytes[prev_cnt]);
            }
            if (goal_bytes > 0 && sat_add_i64(partial_freed, pending_detached) >= goal_bytes) {
                break;
            }
        }

        int64_t total_freed = partial_freed;
        if (batch.count == 0u) {
            return total_freed;
        }

        std::size_t released = 0u;
        const slc_err_t rc = release_tokens_batch(batch.tokens, batch.count, released);
        for (std::size_t k = 0u; k < released; ++k) {
            ByteCacheShard& s = shards[batch.shard_ids[k]];
            s.stat_shrinks.fetch_add(1u, std::memory_order_relaxed);
            s.stat_reclaims.fetch_add(1u, std::memory_order_relaxed);
            total_freed = sat_add_i64(total_freed, batch.saved_bytes[k]);
        }
        if (rc == SLC_ERR_FORK_POISONED) {
            if (out_fork_err != nullptr) {
                *out_fork_err = SLC_ERR_FORK_POISONED;
            }
            return total_freed;
        }
        if (rc != SLC_OK) {
            // Roll back unreleased suffix; on SLC_ERR_INVALID_ARG skip bad tokens[released]
            // so an invalid/expired token is never written back to shard.backing_token.
            const std::size_t rb_start =
                (rc == SLC_ERR_INVALID_ARG) ? (released + 1u) : released;
            for (std::size_t k = rb_start; k < static_cast<std::size_t>(batch.count); ++k) {
                ByteCacheShard& s = shards[batch.shard_ids[k]];
                std::lock_guard<std::mutex> lk(s.refill_mu);
                if (s.backing_token == 0u) {
                    s.backing_token = batch.tokens[k];
                    s.backing_bytes.store(batch.saved_bytes[k], std::memory_order_release);
                    s.local_avail.fetch_add(batch.saved_bytes[k], std::memory_order_release);
                } else {
                    (void)slc_gate_release(gate, batch.tokens[k]);
                }
            }
        }
        return total_freed;
    }

    int64_t reclaim_idle_excluding(uint32_t exclude_idx, int64_t goal_bytes) noexcept {
        return reclaim_idle_range(exclude_idx, goal_bytes, nullptr);
    }

    cxx::Expected<MicroLease, cxx::Error> refill_and_acquire(
        uint32_t my_shard, int64_t bytes) noexcept {
        if (micro_fork_is_poisoned(create_fork_gen, create_pid)) {
            return cxx::Error::fork_poisoned;
        }
        ByteCacheShard& shard = shards[my_shard];
        // try_lock prevents re-entrant deadlock inside woken Core ByteGate callbacks.
        if (!shard.refill_mu.try_lock()) {
            return acquire_direct(cxx::LaneClass::fast, bytes);
        }

        // M-3 FIX: re-check closing_ AFTER acquiring shard.refill_mu_!
        if (closing.load(std::memory_order_acquire)) {
            shard.refill_mu.unlock();
            return cxx::Error::engine_closing;
        }

        // 1. Harvest remote returns first before hitting Core ByteGate.
        const int64_t harvested = shard.remote_returned.exchange(0, std::memory_order_acq_rel);
        if (harvested > 0) {
            shard.local_avail.fetch_add(harvested, std::memory_order_acq_rel);
            if (try_consume_local(shard, bytes)) {
                shard.stat_fast_hits.fetch_add(1u, std::memory_order_relaxed);
                shard.refill_mu.unlock();
                return make_cached_lease(my_shard, bytes);
            }
        }

        const int64_t grow = cfg.chunk_bytes;
        auto try_borrow = [&]() noexcept -> slc_err_t {
            if (shard.backing_token == 0u) {
                const int64_t core_total = core_total_bytes();
                if (core_total > 0 && grow > core_total) {
                    return SLC_ERR_OVER_BUDGET;
                }
                slc_lease_token_t tok = 0u;
                const slc_err_t rc = slc_gate_try_acquire(
                    gate, nullptr, 0u, SLC_LANE_FAST, grow, &tok);
                if (rc == SLC_OK) {
                    // Verify Core did not clamp `tok` below `grow` (clamp_oversized=true + set_budget race).
                    // shrink_lease(tok, grow) returns SLC_OK iff slot.bytes >= grow (hence == grow).
                    const slc_err_t vrc = slc_gate_shrink_lease(gate, tok, grow);
                    if (vrc != SLC_OK) {
                        (void)slc_gate_release(gate, tok);
                        return (vrc == SLC_ERR_FORK_POISONED) ? SLC_ERR_FORK_POISONED
                                                              : SLC_ERR_OVER_BUDGET;
                    }
                    shard.backing_token = tok;
                    shard.backing_bytes.store(grow, std::memory_order_release);
                }
                return rc;
            }
            const int64_t cur_backing = shard.backing_bytes.load(std::memory_order_relaxed);
            if (cur_backing > std::numeric_limits<int64_t>::max() - grow) {
                return SLC_ERR_OVER_BUDGET;
            }
            const int64_t next_backing = cur_backing + grow;
            const slc_err_t rc = slc_gate_try_resize_lease(
                gate, shard.backing_token, SLC_LANE_KEEP, next_backing);
            if (rc == SLC_OK) {
                shard.backing_bytes.store(next_backing, std::memory_order_release);
            }
            return rc;
        };

        slc_err_t rc = try_borrow();
        if (rc == SLC_OK) {
            // M-3 FIX: pre-deduct `bytes` so concurrent same-shard threads cannot steal them.
            shard.local_avail.fetch_add(grow - bytes, std::memory_order_release);
            shard.stat_refills.fetch_add(1u, std::memory_order_relaxed);
            shard.refill_mu.unlock();
            return make_cached_lease(my_shard, bytes);
        }

        // Unlock BEFORE peer reclaim to prevent AB-BA lock inversion!
        shard.refill_mu.unlock();

        if (rc == SLC_ERR_BUSY || rc == SLC_ERR_OVER_BUDGET) {
            const int64_t core_total = core_total_bytes();
            if (core_total == 0 || grow <= core_total) {
                const int64_t freed = reclaim_idle_excluding(my_shard, grow);
                if (freed > 0 && shard.refill_mu.try_lock()) {
                    if (closing.load(std::memory_order_acquire)) {
                        shard.refill_mu.unlock();
                        return cxx::Error::engine_closing;
                    }
                    rc = try_borrow();
                    if (rc == SLC_OK) {
                        shard.local_avail.fetch_add(grow - bytes, std::memory_order_release);
                        shard.stat_refills.fetch_add(1u, std::memory_order_relaxed);
                        shard.refill_mu.unlock();
                        return make_cached_lease(my_shard, bytes);
                    }
                    shard.refill_mu.unlock();
                }
            }
        }

        if (rc == SLC_ERR_FORK_POISONED) {
            return cxx::Error::fork_poisoned;
        }

        // Final fallback: exact-size direct acquire on Core ByteGate.
        return acquire_direct(cxx::LaneClass::fast, bytes);
    }

    cxx::Status return_cached_bytes(uint32_t shard_idx, int64_t bytes) noexcept {
        if (micro_fork_is_poisoned(create_fork_gen, create_pid)) {
            return cxx::Error::fork_poisoned;
        }
        const uint32_t my_shard = current_thread_shard(shard_mask);
        struct ReleaseGuard {
            std::atomic<uint64_t>& cnt;
            explicit ReleaseGuard(std::atomic<uint64_t>& c) noexcept : cnt(c) {
                cnt.fetch_add(1u, std::memory_order_acq_rel);
            }
            ~ReleaseGuard() noexcept {
                cnt.fetch_sub(1u, std::memory_order_release);
            }
        } guard(shards[my_shard].active_releases);

        ByteCacheShard& origin = shards[shard_idx];
        if (shard_idx == my_shard) {
            const int64_t prev = origin.local_avail.fetch_add(bytes, std::memory_order_release);
            const int64_t after = sat_add_i64(prev, bytes);
            if (!closing.load(std::memory_order_acquire)) {
                const bool poll_pressure =
                    (cfg.pressure_poll_stride != 0u) &&
                    ((++g_tls_rel_count % cfg.pressure_poll_stride) == 0u) &&
                    core_has_waiters();
                if (after >= cfg.high_watermark_bytes || poll_pressure) {
                    const int64_t keep = poll_pressure ? 0 : cfg.chunk_bytes;
                    (void)try_shrink_shard(shard_idx, keep, false);
                }
            }
        } else {
            origin.remote_returned.fetch_add(bytes, std::memory_order_release);
            origin.stat_remote_returns.fetch_add(1u, std::memory_order_relaxed);
        }
        return cxx::Status::ok();
    }

    cxx::Status shrink_direct_lease(slc_lease_token_t tok, int64_t new_bytes) noexcept {
        if (micro_fork_is_poisoned(create_fork_gen, create_pid)) {
            return cxx::Error::fork_poisoned;
        }
        if (is_in_wake_fn_ctx()) {
            return cxx::Error::would_deadlock;
        }
        const slc_err_t rc = slc_gate_shrink_lease(gate, tok, new_bytes);
        return cxx::status_from_raw(rc);
    }

    cxx::Status release_lease(uint32_t shard_idx, uint64_t payload, uint32_t flags) noexcept {
        if (micro_fork_is_poisoned(create_fork_gen, create_pid)) {
            return cxx::Error::fork_poisoned;
        }
        if (flags == 0u) {
            return return_cached_bytes(shard_idx, static_cast<int64_t>(payload));
        }

        // Pin `this` on releasing thread's own shard until post-publish accesses complete.
        const uint32_t my_shard = current_thread_shard(shard_mask);
        struct ReleaseGuard {
            std::atomic<uint64_t>& cnt;
            explicit ReleaseGuard(std::atomic<uint64_t>& c) noexcept : cnt(c) {
                cnt.fetch_add(1u, std::memory_order_acq_rel);
            }
            ~ReleaseGuard() noexcept {
                cnt.fetch_sub(1u, std::memory_order_release);
            }
        } guard(shards[my_shard].active_releases);

        const slc_err_t rc = slc_gate_release(gate, static_cast<slc_lease_token_t>(payload));
        active_direct_leases.fetch_sub(1u, std::memory_order_release);
        return cxx::status_from_raw(rc);
    }
};

} // namespace detail

// MicroLease
MicroLease::MicroLease(MicroLease&& other) noexcept
    : owner_(other.owner_),
      payload_(other.payload_),
      shard_idx_(other.shard_idx_),
      flags_(other.flags_) {
    other.owner_ = nullptr;
    other.payload_ = 0u;
    other.shard_idx_ = 0u;
    other.flags_ = 0u;
}

MicroLease& MicroLease::operator=(MicroLease&& other) noexcept {
    if (this != &other) {
        if (owner_ != nullptr) {
            const cxx::Status st = reset();
            if (!st && st.error() != cxx::Error::fork_poisoned) {
                cxx::detail::fatal_dtor_error("MicroLease::operator=", st.error());
            }
        }
        owner_ = other.owner_;
        payload_ = other.payload_;
        shard_idx_ = other.shard_idx_;
        flags_ = other.flags_;
        other.owner_ = nullptr;
        other.payload_ = 0u;
        other.shard_idx_ = 0u;
        other.flags_ = 0u;
    }
    return *this;
}

MicroLease::~MicroLease() noexcept {
    if (owner_ != nullptr) {
        const cxx::Status st = reset();
        if (!st && st.error() != cxx::Error::fork_poisoned) {
            cxx::detail::fatal_dtor_error("MicroLease", st.error());
        }
    }
}

cxx::Status MicroLease::shrink(int64_t new_bytes) noexcept {
    if (owner_ == nullptr || new_bytes <= 0) {
        return cxx::Error::invalid_arg;
    }
    if (flags_ != 0u) {
        return owner_->shrink_direct_lease(static_cast<slc_lease_token_t>(payload_), new_bytes);
    }
    const int64_t cur = static_cast<int64_t>(payload_);
    if (new_bytes > cur) {
        return cxx::Error::invalid_arg;
    }
    if (new_bytes == cur) {
        return cxx::Status::ok();
    }
    const int64_t delta = cur - new_bytes;
    payload_ = static_cast<uint64_t>(new_bytes);
    return owner_->return_cached_bytes(shard_idx_, delta);
}

cxx::Status MicroLease::reset() noexcept {
    if (owner_ == nullptr) {
        return cxx::Status::ok();
    }
    detail::ShardedByteCacheImpl* const owner = owner_;
    const uint64_t payload = payload_;
    const uint32_t shard_idx = shard_idx_;
    const uint32_t flags = flags_;
    owner_ = nullptr;
    payload_ = 0u;
    shard_idx_ = 0u;
    flags_ = 0u;
    return owner->release_lease(shard_idx, payload, flags);
}

// ShardedByteCache
ShardedByteCache::ShardedByteCache(ShardedByteCache&& other) noexcept : impl_(other.impl_) {
    other.impl_ = nullptr;
}

ShardedByteCache& ShardedByteCache::operator=(ShardedByteCache&& other) noexcept {
    if (this != &other) {
        if (impl_ != nullptr) {
            const cxx::Status st = close();
            if (!st && st.error() != cxx::Error::fork_poisoned) {
                cxx::detail::fatal_dtor_error("ShardedByteCache::operator=", st.error());
            }
        }
        impl_ = other.impl_;
        other.impl_ = nullptr;
    }
    return *this;
}

ShardedByteCache::~ShardedByteCache() noexcept {
    if (impl_ != nullptr) {
        const cxx::Status st = close();
        if (!st && st.error() != cxx::Error::fork_poisoned) {
            cxx::detail::fatal_dtor_error("ShardedByteCache", st.error());
        }
    }
}

cxx::Expected<ShardedByteCache, cxx::Error> ShardedByteCache::create(
    cxx::GateRef gate, const ShardedByteCacheConfig& cfg) noexcept {
    if (!gate.valid()) {
        return cxx::Error::invalid_arg;
    }
    if (cfg.chunk_bytes <= 0 || cfg.high_watermark_bytes < cfg.chunk_bytes ||
        cfg.max_fast_alloc_bytes <= 0 || cfg.max_fast_alloc_bytes > cfg.chunk_bytes) {
        return cxx::Error::invalid_arg;
    }
    uint32_t sc = cfg.shard_count;
    if (sc == 0u) {
        sc = auto_shard_count();
    } else if (!is_power_of_two_u32(sc) || sc > 256u) {
        return cxx::Error::invalid_arg;
    }

    if (!detail::micro_fork_ensure_registered()) {
        return cxx::Error::internal;
    }
    const uint64_t fork_gen = detail::micro_fork_generation();
    const uint64_t pid = detail::micro_current_pid();

    void* impl_mem =
        detail::micro_aligned_alloc(kMicroCacheLineBytes, sizeof(detail::ShardedByteCacheImpl));
    if (impl_mem == nullptr) {
        return cxx::Error::no_mem;
    }
    void* shards_mem = detail::micro_aligned_alloc(
        kMicroCacheLineBytes, static_cast<std::size_t>(sc) * sizeof(detail::ByteCacheShard));
    if (shards_mem == nullptr) {
        detail::micro_aligned_free(impl_mem);
        return cxx::Error::no_mem;
    }

    auto* impl = ::new (impl_mem) detail::ShardedByteCacheImpl();
    impl->gate = gate.native_handle();
    impl->cfg = cfg;
    impl->cfg.shard_count = sc;
    impl->shard_count = sc;
    impl->shard_mask = sc - 1u;
    impl->create_fork_gen = fork_gen;
    impl->create_pid = pid;
    impl->shards = static_cast<detail::ByteCacheShard*>(shards_mem);
    for (uint32_t i = 0u; i < sc; ++i) {
        ::new (&impl->shards[i]) detail::ByteCacheShard();
    }
    return ShardedByteCache(impl);
}

cxx::Expected<MicroLease, cxx::Error> ShardedByteCache::try_acquire(
    cxx::LaneClass cls, int64_t bytes) noexcept {
    if (impl_ == nullptr) {
        return cxx::Error::invalid_arg;
    }
    if (SLUICE_MICRO_UNLIKELY(
            detail::micro_fork_is_poisoned(impl_->create_fork_gen, impl_->create_pid))) {
        return cxx::Error::fork_poisoned;
    }
    if (SLUICE_MICRO_UNLIKELY(is_in_wake_fn_ctx())) {
        return cxx::Error::would_deadlock;
    }
    if (SLUICE_MICRO_UNLIKELY(bytes <= 0)) {
        return cxx::Error::invalid_arg;
    }
    if (cls != cxx::LaneClass::fast || bytes > impl_->cfg.max_fast_alloc_bytes ||
        impl_->closing.load(std::memory_order_acquire)) {
        return impl_->acquire_direct(cls, bytes);
    }

    const uint32_t my_shard = current_thread_shard(impl_->shard_mask);
    detail::ByteCacheShard& shard = impl_->shards[my_shard];
    if (SLUICE_MICRO_LIKELY(detail::ShardedByteCacheImpl::try_consume_local(shard, bytes))) {
        shard.stat_fast_hits.fetch_add(1u, std::memory_order_relaxed);
        return impl_->make_cached_lease(my_shard, bytes);
    }
    return impl_->refill_and_acquire(my_shard, bytes);
}

cxx::Expected<int64_t, cxx::Error> ShardedByteCache::reclaim_idle() noexcept {
    if (impl_ == nullptr) {
        return cxx::Error::invalid_arg;
    }
    if (detail::micro_fork_is_poisoned(impl_->create_fork_gen, impl_->create_pid)) {
        return cxx::Error::fork_poisoned;
    }
    if (is_in_wake_fn_ctx()) {
        return cxx::Error::would_deadlock;
    }
    slc_err_t fork_err = SLC_OK;
    const int64_t total_freed =
        impl_->reclaim_idle_range(impl_->shard_count /* exclude none */, 0, &fork_err);
    if (fork_err == SLC_ERR_FORK_POISONED) {
        return cxx::Error::fork_poisoned;
    }
    return total_freed;
}

cxx::Expected<ShardedByteCacheStats, cxx::Error> ShardedByteCache::stats() const noexcept {
    if (impl_ == nullptr) {
        return cxx::Error::invalid_arg;
    }
    if (detail::micro_fork_is_poisoned(impl_->create_fork_gen, impl_->create_pid)) {
        return cxx::Error::fork_poisoned;
    }
    ShardedByteCacheStats out{};
    out.shard_count = impl_->shard_count;
    out.active_direct_leases = impl_->active_direct_leases.load(std::memory_order_acquire);
    out.core_bypasses = impl_->stat_bypasses.load(std::memory_order_relaxed);
    for (uint32_t i = 0u; i < impl_->shard_count; ++i) {
        detail::ByteCacheShard& s = impl_->shards[i];
        out.fast_hits += s.stat_fast_hits.load(std::memory_order_relaxed);
        out.core_refills += s.stat_refills.load(std::memory_order_relaxed);
        out.core_shrinks += s.stat_shrinks.load(std::memory_order_relaxed);
        out.peer_reclaims += s.stat_reclaims.load(std::memory_order_relaxed);
        out.remote_returns += s.stat_remote_returns.load(std::memory_order_relaxed);
        const int64_t la = s.local_avail.load(std::memory_order_acquire);
        const int64_t rr = s.remote_returned.load(std::memory_order_acquire);
        if (la > 0) {
            out.total_cached_idle = sat_add_i64(out.total_cached_idle, la);
        }
        if (rr > 0) {
            out.total_cached_idle = sat_add_i64(out.total_cached_idle, rr);
        }
        out.total_backing_bytes =
            sat_add_i64(out.total_backing_bytes, s.backing_bytes.load(std::memory_order_acquire));
    }
    return out;
}

cxx::Status ShardedByteCache::close() noexcept {
    if (impl_ == nullptr) {
        return cxx::Status::ok();
    }
    if (detail::micro_fork_is_poisoned(impl_->create_fork_gen, impl_->create_pid) ||
        detail::micro_current_pid() != impl_->create_pid) {
        impl_ = nullptr;
        return cxx::Error::fork_poisoned;
    }
    if (is_in_forbidden_close_ctx()) {
        return cxx::Error::would_deadlock;
    }

    impl_->closing.store(true, std::memory_order_seq_cst);
    bool any_in_use = (impl_->active_direct_leases.load(std::memory_order_seq_cst) != 0u);

    detail::ShardedByteCacheImpl::DetachedBatch batch{};
    for (uint32_t i = 0u; i < impl_->shard_count; ++i) {
        detail::ByteCacheShard& s = impl_->shards[i];
        std::lock_guard<std::mutex> lk(s.refill_mu);
        const int64_t r = s.remote_returned.exchange(0, std::memory_order_acq_rel);
        if (r > 0) {
            s.local_avail.fetch_add(r, std::memory_order_acq_rel);
        }
        int64_t expected = s.backing_bytes.load(std::memory_order_relaxed);
        if (!s.local_avail.compare_exchange_strong(
                expected, 0, std::memory_order_acq_rel, std::memory_order_acquire)) {
            any_in_use = true;
            continue;
        }
        if (s.backing_token != 0u) {
            assert(batch.count < detail::ShardedByteCacheImpl::kMaxShards);
            batch.tokens[batch.count] = s.backing_token;
            batch.shard_ids[batch.count] = i;
            batch.saved_bytes[batch.count] = expected;
            ++batch.count;
            s.backing_token = 0u;
            s.backing_bytes.store(0, std::memory_order_release);
        }
    }

    // Single lock acquisition + single drain_fifo_locked() on Core ByteGate for all idle shards.
    if (batch.count > 0u) {
        std::size_t released = 0u;
        const slc_err_t rc = impl_->release_tokens_batch(batch.tokens, batch.count, released);
        if (rc == SLC_ERR_FORK_POISONED) {
            impl_ = nullptr;
            return cxx::Error::fork_poisoned;
        }
        if (rc != SLC_OK) {
            // Restore unreleased suffix; on SLC_ERR_INVALID_ARG skip bad tokens[released]
            // so an invalid/expired token is never written back to shard.backing_token.
            const std::size_t rb_start =
                (rc == SLC_ERR_INVALID_ARG) ? (released + 1u) : released;
            for (std::size_t k = rb_start; k < static_cast<std::size_t>(batch.count); ++k) {
                detail::ByteCacheShard& s = impl_->shards[batch.shard_ids[k]];
                std::lock_guard<std::mutex> lk(s.refill_mu);
                s.backing_token = batch.tokens[k];
                s.backing_bytes.store(batch.saved_bytes[k], std::memory_order_release);
                s.local_avail.fetch_add(batch.saved_bytes[k], std::memory_order_release);
            }
            return cxx::from_raw_error(rc);
        }
    }

    // Must observe active_releases == 0 across all shards AFTER draining all shards so no
    // in-flight release_lease() / shrink() / reclaim_idle() can access `impl_` after free.
    for (uint32_t i = 0u; i < impl_->shard_count; ++i) {
        if (impl_->shards[i].active_releases.load(std::memory_order_acquire) != 0u) {
            any_in_use = true;
            break;
        }
    }

    if (any_in_use) {
        return cxx::Error::busy;
    }

    for (uint32_t i = 0u; i < impl_->shard_count; ++i) {
        impl_->shards[i].~ByteCacheShard();
    }
    detail::micro_aligned_free(impl_->shards);
    impl_->shards = nullptr;
    impl_->~ShardedByteCacheImpl();
    detail::micro_aligned_free(impl_);
    impl_ = nullptr;
    return cxx::Status::ok();
}

} // namespace micro
} // namespace sluice
