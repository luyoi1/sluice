#if defined(SLUICE_ENABLE_USDT) && (SLUICE_ENABLE_USDT) && defined(__linux__) && defined(__has_include)
#  if __has_include(<sluice/telemetry/module_usdt.hpp>)
#    include <sluice/telemetry/module_usdt.hpp>
#  endif
#endif
#ifndef SLUICE_MICRO_USDT_POST_OVERLOADED
#  define SLUICE_MICRO_USDT_POST_OVERLOADED(worker_count, inbox_cap, batch_size) \
       do {                                                                      \
           (void)(worker_count);                                                 \
           (void)(inbox_cap);                                                    \
           (void)(batch_size);                                                   \
       } while (0)
#endif
#ifndef SLUICE_MICRO_USDT_EXTERNAL_HELP
#  define SLUICE_MICRO_USDT_EXTERNAL_HELP(worker_count, active_searchers, parked_workers) \
       do {                                                                               \
           (void)(worker_count);                                                          \
           (void)(active_searchers);                                                      \
           (void)(parked_workers);                                                        \
       } while (0)
#endif

#include <sluice/micro/deque.hpp>
#include <sluice/micro/micro_pool.hpp>
#include <sluice/micro/mpsc_inbox.hpp>

#include "micro_cgroup.h"
#include "micro_fork_guard.h"
#include "micro_numa.h"
#include "micro_parker.h"

#include <atomic>
#include <cassert>
#include <cstddef>
#include <cstdint>
#include <new>
#include <thread>

#if defined(_WIN32)
#  include <process.h>
#else
#  include <pthread.h>
#endif

namespace sluice {
namespace micro {

namespace {

constexpr uint64_t kStopBit = uint64_t{1u} << 0;
constexpr uint64_t kClosingBit = uint64_t{1u} << 1;
constexpr uint64_t kWaiterUnit = uint64_t{1u} << 2;
constexpr uint64_t kWaiterMask = uint64_t{0x3FFFu} << 2;
constexpr uint64_t kSearcherUnit = uint64_t{1u} << 16;
constexpr uint64_t kSearcherMask = uint64_t{0xFFFFu} << 16;

constexpr uint32_t kParkRunning = 0u;
constexpr uint32_t kParkParked = 1u;
constexpr uint32_t kParkNotified = 2u;

inline uint32_t extract_waiters(uint64_t s) noexcept {
    return static_cast<uint32_t>((s & kWaiterMask) >> 2);
}

inline uint32_t extract_searchers(uint64_t s) noexcept {
    return static_cast<uint32_t>((s & kSearcherMask) >> 16);
}

inline uint32_t ctz64_nz(uint64_t v) noexcept {
#if defined(__GNUC__) || defined(__clang__)
    return static_cast<uint32_t>(__builtin_ctzll(v));
#elif defined(_MSC_VER) && defined(_M_X64)
    unsigned long idx = 0u;
    _BitScanForward64(&idx, v);
    return static_cast<uint32_t>(idx);
#else
    uint32_t n = 0u;
    while ((v & 1u) == 0u) {
        v >>= 1;
        ++n;
    }
    return n;
#endif
}

inline uint32_t popcount64(uint64_t v) noexcept {
#if defined(__GNUC__) || defined(__clang__)
    return static_cast<uint32_t>(__builtin_popcountll(v));
#else
    uint32_t n = 0u;
    while (v != 0u) {
        v &= (v - 1u);
        ++n;
    }
    return n;
#endif
}

inline uint64_t xorshift64star(uint64_t& state) noexcept {
    uint64_t x = state;
    if (x == 0u) {
        x = 0x9E3779B97F4A7C15ULL;
    }
    x ^= x >> 12;
    x ^= x << 25;
    x ^= x >> 27;
    state = x;
    return x * 0x2545F4914F6CDD1DULL;
}

inline bool is_in_forbidden_callback_ctx() noexcept {
    constexpr uint32_t kForbidden = SLC_THREAD_CTX_IN_CALLBACK | SLC_THREAD_CTX_IN_TIMER;
    return (slc_thread_context_flags() & kForbidden) != 0u;
}

inline bool is_in_wake_fn_ctx() noexcept {
    return (slc_thread_context_flags() & SLC_THREAD_CTX_IN_WAKE_FN) != 0u;
}

thread_local detail::MicroPoolImpl* g_tls_worker_pool = nullptr;
thread_local uint32_t g_tls_worker_idx = 0u;
thread_local uint32_t g_tls_rr_cursor = 0u;
thread_local uint64_t g_tls_ext_rng = 0u;
std::atomic<uint32_t> g_micro_api_shard_rr{0u};
thread_local uint32_t g_tls_api_shard = 0u;
thread_local bool g_tls_api_shard_init = false;

struct WorkerThreadStartArg {
    detail::MicroPoolImpl* impl = nullptr;
    uint32_t worker_idx = 0u;
};

#if defined(_WIN32)
using OsThreadHandle = HANDLE;
#else
using OsThreadHandle = pthread_t;
#endif

} // namespace

// MicroLatch out-of-line implementation (single-word packed state: count | kWakingBit | kWaiterBit).
// Guarantees the final count_down() never accesses `this` after publishing state_ == 0.
void MicroLatch::count_down(uint32_t n) noexcept {
    if (n == 0u) {
        return;
    }
    uint32_t s = state_.load(std::memory_order_acquire);
    for (;;) {
        const uint32_t cur_cnt = s & kCountMask;
        assert(cur_cnt >= n && "MicroLatch::count_down underflow");
        if (cur_cnt > n) {
            const uint32_t next = s - n;
            if (state_.compare_exchange_weak(
                    s, next, std::memory_order_acq_rel, std::memory_order_acquire)) {
                return;
            }
            continue;
        }
        if ((s & kWaiterBit) == 0u) {
            if (state_.compare_exchange_weak(
                    s, 0u, std::memory_order_acq_rel, std::memory_order_acquire)) {
                return;
            }
            continue;
        }
        if (state_.compare_exchange_weak(
                s, kWakingBit, std::memory_order_acq_rel, std::memory_order_acquire)) {
            detail::micro_futex_wake_all(&state_);
            state_.store(0u, std::memory_order_release);
            return;
        }
    }
}

void MicroLatch::wait() noexcept {
    uint32_t s = state_.load(std::memory_order_acquire);
    while (s != 0u) {
        if ((s & kCountMask) == 0u) {
            // Final count_down() holds kWakingBit while calling micro_futex_wake_all.
            detail::micro_cpu_relax();
            s = state_.load(std::memory_order_acquire);
            continue;
        }
        if ((s & kWaiterBit) == 0u) {
            if (!state_.compare_exchange_weak(
                    s, s | kWaiterBit, std::memory_order_acq_rel, std::memory_order_acquire)) {
                continue;
            }
            s |= kWaiterBit;
        }
        detail::micro_futex_wait(&state_, s);
        s = state_.load(std::memory_order_acquire);
    }
}

namespace detail {

inline void owner_inc(std::atomic<uint64_t>& c, uint64_t delta = 1u) noexcept {
    c.store(c.load(std::memory_order_relaxed) + delta, std::memory_order_relaxed);
}

inline void owner_inc_release(std::atomic<uint64_t>& c, uint64_t delta = 1u) noexcept {
    c.store(c.load(std::memory_order_relaxed) + delta, std::memory_order_release);
}

struct alignas(kMicroCacheLineBytes) MicroWorker {
    BoundedChaseLevDeque deque{};
    BoundedMpscInbox bounded_inbox{};
    IntrusiveMpscInbox intrusive_inbox{};

    // Line A: Strictly owner-exclusive hot state (0 remote writes, 0 global RMW)
    alignas(kMicroCacheLineBytes) MicroTask lifo_slot{};
    uint32_t lifo_streak = 0u;
    uint32_t poll_tick = 0u;
    uint64_t rng_state = 0u;
    std::atomic<uint64_t> local_submitted{0u};
    std::atomic<uint64_t> local_completed{0u};
    std::atomic<uint64_t> stat_tasks_executed{0u};
    std::atomic<uint64_t> stat_steals_succeeded{0u};
    std::atomic<uint64_t> stat_lifo_hits{0u};
    std::atomic<uint64_t> stat_local_pushes{0u};
    std::atomic<uint64_t> stat_parks{0u};

    // Line B: Remote producer-written counters (isolated from owner Line A)
    alignas(kMicroCacheLineBytes) std::atomic<uint64_t> remote_submitted{0u};
    std::atomic<uint64_t> stat_inbox_pushes{0u};
    std::atomic<uint64_t> stat_batch_posts{0u};

    // Line C: Futex park word & cross-thread wakeup counter (isolated from owner Line A)
    alignas(kMicroCacheLineBytes) std::atomic<uint32_t> park_word{kParkRunning};
    std::atomic<uint64_t> stat_wakeups{0u};

    // Thread handle metadata
    OsThreadHandle thread_handle{};
    bool thread_started = false;
    int32_t pinned_cpu = -1;
    WorkerThreadStartArg start_arg{};
};

struct alignas(kMicroCacheLineBytes) MicroPoolImpl {
    // Zone 0: Read-only config & backing arrays
    uint32_t worker_count = 0u;
    uint32_t deque_cap = 0u;
    uint32_t inbox_cap = 0u;
    uint32_t spin_iters = 0u;
    uint32_t yield_iters = 0u;
    uint32_t lifo_streak_limit = 0u;
    uint32_t max_searchers = 1u;
    bool macos_qos = true;
    bool numa_local_steal = true;
    uint64_t create_fork_gen = 0u;
    uint64_t create_pid = 0u;
    MicroNumaWorkerGroups numa_groups{};
    uint64_t node_worker_mask[kMaxMicroWorkers][4]{};

    MicroWorker* workers = nullptr;
    AtomicMicroSlot* deque_slots_buf = nullptr;
    MpscSlot* inbox_slots_buf = nullptr;

    // Zone 1: Global EventCount state
    alignas(kMicroCacheLineBytes) std::atomic<uint64_t> ec_state{0u};

    // Zone 2: Parked worker bitmask (up to 256 workers)
    alignas(kMicroCacheLineBytes) std::atomic<uint64_t> parked_mask[4]{};

    // Zone 3: Cold drain/close quiesce futex & external-help completion counter
    alignas(kMicroCacheLineBytes) std::atomic<uint64_t> external_completed{0u};
    alignas(kMicroCacheLineBytes) std::atomic<uint32_t> drain_waiters{0u};
    std::atomic<uint32_t> quiesce_word{0u};
    std::atomic<uint64_t> stat_post_overloaded{0u};
    std::atomic<uint64_t> stat_external_help_executed{0u};

    // Zone 4: Sharded API admission & close synchronization (16 cache-line shards)
    static constexpr uint32_t kApiShardCount = 16u;
    static constexpr uint32_t kApiShardMask = kApiShardCount - 1u;
    static constexpr uint64_t kApiClosingBit = uint64_t{1u} << 63;
    static constexpr uint64_t kApiDrainingCloseBit = uint64_t{1u} << 62;
    static constexpr uint64_t kApiWakingBit = uint64_t{1u} << 61;
    static constexpr uint64_t kApiCountMask =
        ~(kApiClosingBit | kApiDrainingCloseBit | kApiWakingBit);

    struct alignas(kMicroCacheLineBytes) ApiShard {
        std::atomic<uint64_t> state{0u};
    };
    mutable ApiShard api_shards[kApiShardCount]{};
    alignas(kMicroCacheLineBytes) mutable std::atomic<uint32_t> api_zero_word{0u};

    static uint32_t current_api_shard() noexcept {
        if (SLUICE_MICRO_UNLIKELY(!g_tls_api_shard_init)) {
            g_tls_api_shard =
                g_micro_api_shard_rr.fetch_add(1u, std::memory_order_relaxed) & kApiShardMask;
            g_tls_api_shard_init = true;
        }
        return g_tls_api_shard;
    }

    bool try_enter_api(bool reject_on_closing, uint32_t& out_shard) const noexcept {
        out_shard = current_api_shard();
        std::atomic<uint64_t>& st = api_shards[out_shard].state;
        const uint64_t reject_mask = reject_on_closing
                                         ? (kApiClosingBit | kApiDrainingCloseBit)
                                         : kApiDrainingCloseBit;
        uint64_t s = st.load(std::memory_order_acquire);
        for (;;) {
            if ((s & reject_mask) != 0u) {
                return false;
            }
            if (st.compare_exchange_weak(
                    s, s + 1u, std::memory_order_acq_rel, std::memory_order_acquire)) {
                return true;
            }
        }
    }

    void leave_api(uint32_t shard) const noexcept {
        std::atomic<uint64_t>& st = api_shards[shard].state;
        uint64_t s = st.load(std::memory_order_acquire);
        for (;;) {
            const uint64_t cnt = s & kApiCountMask;
            assert(cnt >= 1u && "MicroPool api_shards underflow");
            const bool need_wake = (cnt == 1u) && ((s & kApiDrainingCloseBit) != 0u);
            const uint64_t next = need_wake ? ((s - 1u) | kApiWakingBit) : (s - 1u);
            if (st.compare_exchange_weak(
                    s, next, std::memory_order_seq_cst, std::memory_order_acquire)) {
                if (need_wake) {
                    api_zero_word.fetch_add(1u, std::memory_order_release);
                    micro_futex_wake_all(&api_zero_word);
                    // Clear kApiWakingBit as the final access to `this`.
                    st.fetch_and(~kApiWakingBit, std::memory_order_release);
                }
                return;
            }
        }
    }

    void wait_api_zero_once() const noexcept {
        const uint32_t word = api_zero_word.load(std::memory_order_acquire);
        std::atomic_thread_fence(std::memory_order_seq_cst);
        uint64_t active = 0u;
        for (uint32_t i = 0u; i < kApiShardCount; ++i) {
            active += (api_shards[i].state.load(std::memory_order_seq_cst) & kApiCountMask);
        }
        if (active == 0u) {
            return;
        }
        micro_futex_wait(&api_zero_word, word);
    }

    struct ApiScope {
        const MicroPoolImpl* self = nullptr;
        uint32_t shard = 0u;
        bool active = false;
        ApiScope(const MicroPoolImpl* p, bool reject_on_closing) noexcept : self(p) {
            active = self->try_enter_api(reject_on_closing, shard);
        }
        ~ApiScope() noexcept {
            if (active) {
                self->leave_api(shard);
            }
        }
    };

    // Two-pass monotonic quiescence check (Pass 1: completed -> seq_cst -> Pass 2: submitted).
    // Mathematically guarantees C <= Comp(t1) <= Sub(t1) <= Sub(t2) <= S, so C == S implies
    // strictly 0 in-flight tasks with zero false quiescence.
    bool is_quiescent_seq_cst() const noexcept {
        uint64_t completed = external_completed.load(std::memory_order_acquire);
        for (uint32_t i = 0u; i < worker_count; ++i) {
            completed += workers[i].local_completed.load(std::memory_order_acquire);
        }
        std::atomic_thread_fence(std::memory_order_seq_cst);
        uint64_t submitted = 0u;
        for (uint32_t i = 0u; i < worker_count; ++i) {
            submitted += workers[i].local_submitted.load(std::memory_order_acquire);
            submitted += workers[i].remote_submitted.load(std::memory_order_acquire);
        }
        assert(static_cast<int64_t>(submitted - completed) >= 0 &&
               "MicroPool distributed in-flight counter underflow");
        return submitted == completed;
    }

    void wake_drain_if_quiescent() noexcept {
        if (drain_waiters.load(std::memory_order_seq_cst) > 0u && is_quiescent_seq_cst()) {
            quiesce_word.fetch_add(1u, std::memory_order_release);
            micro_futex_wake_all(&quiesce_word);
        }
    }

    void on_external_task_finished(uint64_t n) noexcept {
        if (n == 0u) {
            return;
        }
        external_completed.fetch_add(n, std::memory_order_seq_cst);
        wake_drain_if_quiescent();
    }

    // Wakeup helpers
    void signal_worker_futex(uint32_t w) noexcept {
        uint32_t expected = kParkParked;
        if (workers[w].park_word.compare_exchange_strong(
                expected, kParkNotified, std::memory_order_acq_rel, std::memory_order_relaxed)) {
            workers[w].stat_wakeups.fetch_add(1u, std::memory_order_relaxed);
            micro_futex_wake_one(&workers[w].park_word);
        }
    }

    bool wake_specific_parked(uint32_t w) noexcept {
        if (w >= worker_count) {
            return false;
        }
        const uint32_t wi = w >> 6;
        const uint64_t bit = uint64_t{1u} << (w & 63u);
        if ((parked_mask[wi].load(std::memory_order_acquire) & bit) != 0u) {
            if ((parked_mask[wi].fetch_and(~bit, std::memory_order_acq_rel) & bit) != 0u) {
                signal_worker_futex(w);
                return true;
            }
        }
        return false;
    }

    void wake_one_parked(uint32_t preferred_w) noexcept {
        if (wake_specific_parked(preferred_w)) {
            return;
        }
        const uint32_t nwords = (worker_count + 63u) >> 6;
        const uint32_t start_wi = (preferred_w < worker_count) ? (preferred_w >> 6) : 0u;

        // Pass 1 (multi-node only): prefer waking a parked worker on preferred_w's NUMA node.
        if (SLUICE_MICRO_UNLIKELY(numa_groups.node_count > 1u) && preferred_w < worker_count) {
            const uint32_t pref_node = numa_groups.worker_node[preferred_w];
            if (pref_node < numa_groups.node_count) {
                const uint64_t* nmask = node_worker_mask[pref_node];
                for (uint32_t step = 0u; step < nwords; ++step) {
                    const uint32_t wi = (start_wi + step) % nwords;
                    uint64_t m = parked_mask[wi].load(std::memory_order_acquire) & nmask[wi];
                    while (m != 0u) {
                        const uint32_t b = ctz64_nz(m);
                        const uint64_t bit = uint64_t{1u} << b;
                        if ((parked_mask[wi].fetch_and(~bit, std::memory_order_acq_rel) & bit) !=
                            0u) {
                            signal_worker_futex((wi << 6) + b);
                            return;
                        }
                        m = parked_mask[wi].load(std::memory_order_acquire) & nmask[wi];
                    }
                }
            }
        }

        // Pass 2: mandatory global fallback across all parked workers (zero lost wakeups).
        for (uint32_t step = 0u; step < nwords; ++step) {
            const uint32_t wi = (start_wi + step) % nwords;
            uint64_t m = parked_mask[wi].load(std::memory_order_acquire);
            while (m != 0u) {
                const uint32_t b = ctz64_nz(m);
                const uint64_t bit = uint64_t{1u} << b;
                if ((parked_mask[wi].fetch_and(~bit, std::memory_order_acq_rel) & bit) != 0u) {
                    signal_worker_futex((wi << 6) + b);
                    return;
                }
                m = parked_mask[wi].load(std::memory_order_acquire);
            }
        }
    }

    // For stealable deque work: suppresses wakeup if another worker is actively searching.
    void notify_worker(uint32_t preferred_w) noexcept {
        std::atomic_thread_fence(std::memory_order_seq_cst);
        const uint64_t s = ec_state.load(std::memory_order_relaxed);
        if (extract_waiters(s) == 0u || extract_searchers(s) > 0u) {
            return;
        }
        wake_one_parked(preferred_w);
    }

    // M-1 FIX: Single-consumer inbox work can ONLY be drained by target_w.
    // Always wake target_w if parked, regardless of searchers > 0!
    void notify_worker_inbox(uint32_t target_w) noexcept {
        std::atomic_thread_fence(std::memory_order_seq_cst);
        (void)wake_specific_parked(target_w);
    }

    uint32_t next_rr_worker() noexcept {
        const uint32_t c = g_tls_rr_cursor++;
        return c % worker_count;
    }

    // O(nwords) rotating Idle-First hint with optional 256-bit NUMA node filter mask.
    uint32_t find_parked_worker_in_mask(uint32_t start_hint,
                                        const uint64_t* filter_mask) const noexcept {
        if (worker_count == 0u) {
            return 0u;
        }
        const uint32_t start = start_hint % worker_count;
        const uint32_t nwords = (worker_count + 63u) >> 6;
        const uint32_t start_wi = start >> 6;
        const uint32_t start_bit = start & 63u;

        auto load_masked = [this, filter_mask](uint32_t wi) noexcept -> uint64_t {
            const uint64_t m = parked_mask[wi].load(std::memory_order_acquire);
            return (filter_mask != nullptr) ? (m & filter_mask[wi]) : m;
        };

        // 1. Upper bits of start_wi: [start_bit .. 63]
        {
            const uint64_t m = load_masked(start_wi) & (~uint64_t{0u} << start_bit);
            if (m != 0u) {
                const uint32_t w = (start_wi << 6) + ctz64_nz(m);
                if (w < worker_count) {
                    return w;
                }
            }
        }
        // 2. Remaining words wrapping around
        for (uint32_t step = 1u; step < nwords; ++step) {
            const uint32_t wi = (start_wi + step) % nwords;
            const uint64_t m = load_masked(wi);
            if (m != 0u) {
                const uint32_t w = (wi << 6) + ctz64_nz(m);
                if (w < worker_count) {
                    return w;
                }
            }
        }
        // 3. Lower bits of start_wi: [0 .. start_bit - 1]
        if (start_bit > 0u) {
            const uint64_t low_mask = (uint64_t{1u} << start_bit) - 1u;
            const uint64_t m = load_masked(start_wi) & low_mask;
            if (m != 0u) {
                const uint32_t w = (start_wi << 6) + ctz64_nz(m);
                if (w < worker_count) {
                    return w;
                }
            }
        }
        return worker_count;
    }

    // O(nwords) rotating Idle-First hint: prefers preferred_node on multi-NUMA hosts
    // before falling back to global parked_mask (0 overhead on 1-node machines).
    uint32_t find_parked_worker(uint32_t start_hint,
                                uint32_t preferred_node = kInvalidNumaNode) const noexcept {
        if (SLUICE_MICRO_UNLIKELY(numa_groups.node_count > 1u) &&
            preferred_node < numa_groups.node_count) {
            const uint32_t local_w =
                find_parked_worker_in_mask(start_hint, node_worker_mask[preferred_node]);
            if (local_w < worker_count) {
                return local_w;
            }
        }
        return find_parked_worker_in_mask(start_hint, nullptr);
    }

    bool all_queues_empty_acquire() const noexcept {
        for (uint32_t i = 0u; i < worker_count; ++i) {
            if (workers[i].bounded_inbox.has_pending_acquire() ||
                workers[i].intrusive_inbox.has_pending_acquire() ||
                !workers[i].deque.empty_acquire()) {
                return false;
            }
        }
        return true;
    }

    bool drain_own_inboxes_to_task_or_deque(uint32_t w,
                                            MicroTask& out_first,
                                            bool& out_has_first,
                                            bool& out_transient_gap,
                                            std::size_t max_bounded) noexcept {
        MicroWorker& me = workers[w];
        out_has_first = false;
        out_transient_gap = false;

        bool gap_b = false;
        MicroTask buf[16]{};
        const std::size_t want = (max_bounded < 16u) ? max_bounded : 16u;
        const std::size_t n = me.bounded_inbox.drain_batch(buf, want, gap_b);
        std::size_t idx = 0u;
        if (n > 0u) {
            out_first = buf[0];
            out_has_first = true;
            idx = 1u;
            if (n > 1u) {
                const std::size_t pushed = me.deque.try_push_batch(&buf[idx], n - idx);
                if (pushed > 0u) {
                    notify_worker(w);
                }
                if (pushed < (n - idx)) {
                    // Deque full: execute extras inline so drained items are never dropped.
                    for (std::size_t k = idx + pushed; k < n; ++k) {
                        execute_task(w, buf[k]);
                    }
                }
            }
        }

        bool gap_i = false;
        if (!out_has_first) {
            if (me.intrusive_inbox.pop(out_first, gap_i)) {
                out_has_first = true;
                // Spill a bounded batch of queued intrusive tasks into the stealable deque
                // so idle sibling workers can steal them while we execute out_first.
                MicroTask spill[15]{};
                std::size_t n_spill = 0u;
                while (n_spill < 15u) {
                    bool gap_next = false;
                    if (!me.intrusive_inbox.pop(spill[n_spill], gap_next)) {
                        gap_i = gap_i || gap_next;
                        break;
                    }
                    ++n_spill;
                }
                if (n_spill > 0u) {
                    const std::size_t pushed = me.deque.try_push_batch(spill, n_spill);
                    if (pushed > 0u) {
                        notify_worker(w);
                    }
                    if (pushed < n_spill) {
                        for (std::size_t k = pushed; k < n_spill; ++k) {
                            execute_task(w, spill[k]);
                        }
                    }
                }
            }
        } else {
            // Pull one intrusive task into deque if space permits (fairness against bounded starvation)
            MicroTask it{};
            if (me.intrusive_inbox.pop(it, gap_i)) {
                if (!me.deque.try_push(it)) {
                    execute_task(w, it);
                }
            }
        }

        out_transient_gap = gap_b || gap_i;
        return out_has_first;
    }

    bool try_poll_own(uint32_t w, MicroTask& out, bool& out_transient_gap) noexcept {
        MicroWorker& me = workers[w];
        out_transient_gap = false;

        // (1) Private LIFO slot (capped by lifo_streak_limit)
        if (me.lifo_slot.fn != nullptr && me.lifo_streak < lifo_streak_limit) {
            ++me.lifo_streak;
            out = me.lifo_slot;
            me.lifo_slot = MicroTask{};
            owner_inc(me.stat_lifo_hits);
            return true;
        }

        if (me.lifo_streak >= lifo_streak_limit) {
            me.lifo_streak = 0u;
        }

        // (2) Periodic inbox fairness poll (Go/Tokio rule: every 32 ticks)
        const bool inbox_turn = ((++me.poll_tick) & kDefaultInboxPollInterval) == 0u;
        if (inbox_turn) {
            bool has_first = false;
            if (drain_own_inboxes_to_task_or_deque(w, out, has_first, out_transient_gap, 16u)) {
                return true;
            }
        }

        // (3) Local Chase-Lev deque
        if (me.deque.try_pop(out)) {
            return true;
        }

        // (4) Own MPSC inboxes
        if (!inbox_turn) {
            bool has_first = false;
            bool gap = false;
            const bool got = drain_own_inboxes_to_task_or_deque(w, out, has_first, gap, 16u);
            out_transient_gap = out_transient_gap || gap;
            if (got) {
                return true;
            }
        }

        // (5) Fallback to remaining LIFO slot so work is never delayed
        if (me.lifo_slot.fn != nullptr) {
            me.lifo_streak = 0u;
            out = me.lifo_slot;
            me.lifo_slot = MicroTask{};
            owner_inc(me.stat_lifo_hits);
            return true;
        }

        return false;
    }

    bool try_steal_from_victim(uint32_t self_w,
                               uint32_t victim,
                               MicroTask& out,
                               bool push_extras_to_self) noexcept {
        if (push_extras_to_self) {
            MicroTask buf[16]{};
            const std::size_t n = workers[victim].deque.steal_batch(buf, 16u);
            if (n > 0u) {
                out = buf[0];
                if (n > 1u) {
                    const std::size_t pushed = workers[self_w].deque.try_push_batch(&buf[1], n - 1u);
                    if (pushed < (n - 1u)) {
                        for (std::size_t k = 1u + pushed; k < n; ++k) {
                            execute_task(self_w, buf[k]);
                        }
                    }
                }
                owner_inc(workers[self_w].stat_steals_succeeded, n);
                return true;
            }
            return false;
        }
        return workers[victim].deque.steal(out) == StealStatus::success;
    }

    bool try_steal_from_any(uint32_t self_w, uint64_t& rng, MicroTask& out, bool push_extras_to_self) noexcept {
        if (worker_count <= 1u) {
            return false;
        }
        // Pass 1: NUMA-local-first stealing (0 extra overhead on single-NUMA hosts).
        const bool use_numa_pass =
            (self_w < worker_count && numa_local_steal && numa_groups.node_count > 1u);
        uint32_t my_node = 0u;
        if (SLUICE_MICRO_UNLIKELY(use_numa_pass)) {
            my_node = numa_groups.worker_node[self_w];
            const uint32_t base = numa_groups.node_offset[my_node];
            const uint32_t len = numa_groups.node_offset[my_node + 1u] - base;
            if (len > 1u) {
                const uint32_t local_start = static_cast<uint32_t>(xorshift64star(rng) % len);
                for (uint32_t off = 0u; off < len; ++off) {
                    const uint32_t victim =
                        numa_groups.node_workers[base + ((local_start + off) % len)];
                    if (victim == self_w) {
                        continue;
                    }
                    if (try_steal_from_victim(self_w, victim, out, push_extras_to_self)) {
                        return true;
                    }
                }
            }
        }
        // Pass 2: Remote fallback (or full table when single-NUMA / external helper).
        const uint32_t start = static_cast<uint32_t>(xorshift64star(rng) % worker_count);
        for (uint32_t off = 0u; off < worker_count; ++off) {
            const uint32_t victim = (start + off) % worker_count;
            if (victim == self_w) {
                continue;
            }
            if (SLUICE_MICRO_UNLIKELY(use_numa_pass) &&
                numa_groups.worker_node[victim] == my_node) {
                continue;
            }
            if (try_steal_from_victim(self_w, victim, out, push_extras_to_self)) {
                return true;
            }
        }
        return false;
    }

    bool try_acquire_searcher() noexcept {
        uint64_t s = ec_state.load(std::memory_order_relaxed);
        for (;;) {
            if ((s & kStopBit) != 0u || extract_searchers(s) >= max_searchers) {
                return false;
            }
            if (ec_state.compare_exchange_weak(
                    s, s + kSearcherUnit, std::memory_order_acq_rel, std::memory_order_relaxed)) {
                return true;
            }
        }
    }

    void release_searcher_with_cascade(uint32_t w, bool has_more_work) noexcept {
        const uint64_t old = ec_state.fetch_sub(kSearcherUnit, std::memory_order_acq_rel);
        if (has_more_work && extract_searchers(old) == 1u && extract_waiters(old) > 0u) {
            wake_one_parked(w);
        }
    }

    void execute_task(uint32_t w, MicroTask task) noexcept {
        assert(task.fn != nullptr);
        task.fn(task.ctx);
        owner_inc(workers[w].stat_tasks_executed);
        owner_inc_release(workers[w].local_completed, 1u);
    }

    void execute_external_task(MicroTask task) noexcept {
        assert(task.fn != nullptr);
        task.fn(task.ctx);
        stat_external_help_executed.fetch_add(1u, std::memory_order_relaxed);
        const uint64_t s = ec_state.load(std::memory_order_relaxed);
        SLUICE_MICRO_USDT_EXTERNAL_HELP(
            worker_count, extract_searchers(s), extract_waiters(s));
        on_external_task_finished(1u);
    }

    void drain_remaining_on_exit(uint32_t w) noexcept {
        MicroWorker& me = workers[w];
        for (;;) {
            MicroTask t{};
            bool gap = false;
            if (try_poll_own(w, t, gap)) {
                execute_task(w, t);
                continue;
            }
            if (gap) {
                micro_cpu_relax();
                continue;
            }
            if (me.lifo_slot.fn == nullptr) {
                break;
            }
        }
    }

    void worker_loop(uint32_t w) noexcept {
        g_tls_worker_pool = this;
        g_tls_worker_idx = w;
        micro_set_thread_name(w);
        if (macos_qos) {
            micro_set_thread_qos_user_initiated();
        }
        MicroWorker& me = workers[w];
        if (me.pinned_cpu >= 0) {
            (void)micro_pin_current_thread_cpu(static_cast<uint32_t>(me.pinned_cpu));
        }
        const uint32_t wi = w >> 6;
        const uint64_t bit = uint64_t{1u} << (w & 63u);

        for (;;) {
            if ((ec_state.load(std::memory_order_acquire) & kStopBit) != 0u) {
                drain_remaining_on_exit(w);
                break;
            }

            MicroTask task{};
            bool transient_gap = false;
            if (try_poll_own(w, task, transient_gap)) {
                execute_task(w, task);
                continue;
            }
            if (transient_gap) {
                micro_cpu_relax();
                continue;
            }

            // Phase 1 & 2: adaptive spin & yield throttled by max_searchers
            bool is_searcher = try_acquire_searcher();
            bool found_work = false;
            if (is_searcher) {
                const bool drain_active = (drain_waiters.load(std::memory_order_relaxed) > 0u);
                const uint32_t eff_spins = drain_active ? 1u : spin_iters;
                for (uint32_t i = 0u; i < eff_spins; ++i) {
                    if ((ec_state.load(std::memory_order_acquire) & kStopBit) != 0u) {
                        break;
                    }
                    bool gap = false;
                    if (try_poll_own(w, task, gap) ||
                        try_steal_from_any(w, me.rng_state, task, true)) {
                        found_work = true;
                        break;
                    }
                    if (gap) {
                        transient_gap = true;
                        break;
                    }
                    micro_cpu_relax();
                }
                if (!found_work && !transient_gap && !drain_active &&
                    (ec_state.load(std::memory_order_acquire) & kStopBit) == 0u) {
#if defined(__linux__)
                    // On Linux CFS (especially oversubscribed containers), repeated sched_yield()
                    // keeps idle searchers TASK_RUNNING and preempts busy workers/producers.
                    // When other workers are active (not parked), skip yield and enter Dekker
                    // futex park immediately so parked_mask exposes this idle worker to Idle-First.
                    const uint32_t cur_waiters =
                        extract_waiters(ec_state.load(std::memory_order_relaxed));
                    const uint32_t eff_yields =
                        (cur_waiters + 1u < worker_count)
                            ? 0u
                            : ((yield_iters > 1u) ? 1u : yield_iters);
#else
                    const uint32_t eff_yields = yield_iters;
#endif
                    for (uint32_t i = 0u; i < eff_yields; ++i) {
                        micro_thread_yield();
                        bool gap = false;
                        if (try_poll_own(w, task, gap) ||
                            try_steal_from_any(w, me.rng_state, task, true)) {
                            found_work = true;
                            break;
                        }
                        if (gap) {
                            transient_gap = true;
                            break;
                        }
                    }
                }
            }

            if (found_work) {
                const bool has_more = (me.lifo_slot.fn != nullptr) ||
                                      !me.deque.empty_acquire() ||
                                      me.bounded_inbox.has_pending_acquire() ||
                                      me.intrusive_inbox.has_pending_acquire();
                release_searcher_with_cascade(w, has_more);
                is_searcher = false;
                execute_task(w, task);
                continue;
            }

            if (transient_gap) {
                if (is_searcher) {
                    release_searcher_with_cascade(w, false);
                }
                micro_cpu_relax();
                continue;
            }

            // Phase 3: Dekker OS Futex Park
            // Step P1: park_word = kParked before seq_cst publication
            me.park_word.store(kParkParked, std::memory_order_relaxed);

            // Step P2: atomically enter waiter state (and release searcher token if held)
            const bool was_searcher = is_searcher;
            const uint64_t prev = was_searcher
                                      ? ec_state.fetch_add(kWaiterUnit - kSearcherUnit, std::memory_order_seq_cst)
                                      : ec_state.fetch_add(kWaiterUnit, std::memory_order_seq_cst);
            is_searcher = false;
            const uint32_t new_waiters = extract_waiters(prev) + 1u;
            const uint32_t new_searchers = extract_searchers(prev) - (was_searcher ? 1u : 0u);

            // Step P3: publish bit w in parked_mask
            parked_mask[wi].fetch_or(bit, std::memory_order_seq_cst);

            // Step P4: Mandatory post-publication Dekker rescan
            const bool stop_now = (ec_state.load(std::memory_order_acquire) & kStopBit) != 0u;
            bool cancel_park = stop_now ||
                               (me.lifo_slot.fn != nullptr) ||
                               me.bounded_inbox.has_pending_acquire() ||
                               me.intrusive_inbox.has_pending_acquire() ||
                               !me.deque.empty_acquire();
            bool any_remote_inbox_work = false;

            if (!cancel_park && new_searchers == 0u) {
                for (uint32_t u = 0u; u < worker_count; ++u) {
                    if (u == w) {
                        continue;
                    }
                    // M-1 FIX: Wake u directly for u's single-consumer inbox; do NOT cancel w's park!
                    if (workers[u].bounded_inbox.has_pending_acquire() ||
                        workers[u].intrusive_inbox.has_pending_acquire()) {
                        any_remote_inbox_work = true;
                        (void)wake_specific_parked(u);
                    }
                    if (!workers[u].deque.empty_acquire()) {
                        cancel_park = true;
                    }
                }
            }

            if (cancel_park) {
                parked_mask[wi].fetch_and(~bit, std::memory_order_acq_rel);
                me.park_word.store(kParkRunning, std::memory_order_release);
                ec_state.fetch_sub(kWaiterUnit, std::memory_order_acq_rel);
                continue;
            }

            // Step P5: Quiesce wakeup for drain() / close() (M-4: seq_cst on drain_waiters)
            if (new_waiters == worker_count && new_searchers == 0u && !any_remote_inbox_work) {
                if (drain_waiters.load(std::memory_order_seq_cst) > 0u) {
                    const uint64_t s_now = ec_state.load(std::memory_order_acquire);
                    if (extract_waiters(s_now) == worker_count && extract_searchers(s_now) == 0u &&
                        is_quiescent_seq_cst()) {
                        quiesce_word.fetch_add(1u, std::memory_order_release);
                        micro_futex_wake_all(&quiesce_word);
                    }
                }
            }

            // Step P6: Futex sleep
            if (me.park_word.load(std::memory_order_acquire) == kParkParked) {
                owner_inc(me.stat_parks);
                micro_futex_wait(&me.park_word, kParkParked);
            }

            parked_mask[wi].fetch_and(~bit, std::memory_order_acq_rel);
            me.park_word.store(kParkRunning, std::memory_order_release);
            ec_state.fetch_sub(kWaiterUnit, std::memory_order_acq_rel);
        }

        g_tls_worker_pool = nullptr;
        g_tls_worker_idx = 0u;
    }

    cxx::Status drain_internal() noexcept {
        drain_waiters.fetch_add(1u, std::memory_order_seq_cst);
        for (;;) {
            const uint32_t word = quiesce_word.load(std::memory_order_acquire);
            std::atomic_thread_fence(std::memory_order_seq_cst);
            if (is_quiescent_seq_cst()) {
                break;
            }
            // Defensive: if a worker is parked with pending inbox/deque work, nudge it.
            for (uint32_t u = 0u; u < worker_count; ++u) {
                if (workers[u].bounded_inbox.has_pending_acquire() ||
                    workers[u].intrusive_inbox.has_pending_acquire()) {
                    (void)wake_specific_parked(u);
                } else if (!workers[u].deque.empty_acquire()) {
                    wake_one_parked(u);
                }
            }
            micro_futex_wait(&quiesce_word, word);
        }
        drain_waiters.fetch_sub(1u, std::memory_order_seq_cst);
        return cxx::Status::ok();
    }

    void join_all_workers() noexcept {
        for (uint32_t i = 0u; i < worker_count; ++i) {
            if (!workers[i].thread_started) {
                continue;
            }
#if defined(_WIN32)
            (void)::WaitForSingleObject(workers[i].thread_handle, INFINITE);
            (void)::CloseHandle(workers[i].thread_handle);
#else
            (void)::pthread_join(workers[i].thread_handle, nullptr);
#endif
            workers[i].thread_started = false;
        }
    }

    void destroy_storage() noexcept {
        if (workers != nullptr) {
            for (uint32_t i = 0u; i < worker_count; ++i) {
                workers[i].~MicroWorker();
            }
            micro_aligned_free(workers);
            workers = nullptr;
        }
        if (deque_slots_buf != nullptr) {
            const std::size_t total_deque_slots =
                static_cast<std::size_t>(worker_count) * static_cast<std::size_t>(deque_cap);
            for (std::size_t i = 0u; i < total_deque_slots; ++i) {
                deque_slots_buf[i].~AtomicMicroSlot();
            }
            micro_aligned_free(deque_slots_buf);
            deque_slots_buf = nullptr;
        }
        if (inbox_slots_buf != nullptr) {
            const std::size_t total_inbox_slots =
                static_cast<std::size_t>(worker_count) * static_cast<std::size_t>(inbox_cap);
            for (std::size_t i = 0u; i < total_inbox_slots; ++i) {
                inbox_slots_buf[i].~MpscSlot();
            }
            micro_aligned_free(inbox_slots_buf);
            inbox_slots_buf = nullptr;
        }
    }

    cxx::Status try_post_impl(MicroTask task) noexcept {
        if (micro_fork_is_poisoned(create_fork_gen, create_pid)) {
            return cxx::Error::fork_poisoned;
        }
        if (is_in_wake_fn_ctx()) {
            return cxx::Error::would_deadlock;
        }
        if (task.fn == nullptr) {
            return cxx::Error::invalid_arg;
        }
        ApiScope api(this, /*reject_on_closing=*/true);
        if (!api.active) {
            return cxx::Error::engine_closing;
        }
        const uint32_t hint = next_rr_worker();
        uint32_t pref_node = kInvalidNumaNode;
        if (SLUICE_MICRO_UNLIKELY(numa_groups.node_count > 1u) && g_tls_worker_pool == this) {
            pref_node = numa_groups.worker_node[g_tls_worker_idx];
        }
        const uint32_t idle_w = find_parked_worker(hint, pref_node);
        uint64_t over_counted = 0u;
        if (idle_w < worker_count) {
            workers[idle_w].remote_submitted.fetch_add(1u, std::memory_order_release);
            if (workers[idle_w].bounded_inbox.try_push(task)) {
                workers[idle_w].stat_inbox_pushes.fetch_add(1u, std::memory_order_relaxed);
                notify_worker_inbox(idle_w);
                return cxx::Status::ok();
            }
            ++over_counted;
        }
        for (uint32_t off = 0u; off < worker_count; ++off) {
            const uint32_t w = (hint + off) % worker_count;
            if (w == idle_w) {
                continue;
            }
            workers[w].remote_submitted.fetch_add(1u, std::memory_order_release);
            if (workers[w].bounded_inbox.try_push(task)) {
                if (over_counted > 0u) {
                    on_external_task_finished(over_counted);
                }
                workers[w].stat_inbox_pushes.fetch_add(1u, std::memory_order_relaxed);
                notify_worker_inbox(w);
                return cxx::Status::ok();
            }
            ++over_counted;
        }
        on_external_task_finished(over_counted);
        stat_post_overloaded.fetch_add(1u, std::memory_order_relaxed);
        SLUICE_MICRO_USDT_POST_OVERLOADED(worker_count, inbox_cap, 1u);
        return cxx::Error::overloaded;
    }

    cxx::Expected<std::size_t, cxx::Error> try_post_batch_impl(
        cxx::Span<const MicroTask> tasks) noexcept {
        if (micro_fork_is_poisoned(create_fork_gen, create_pid)) {
            return cxx::Error::fork_poisoned;
        }
        if (is_in_wake_fn_ctx()) {
            return cxx::Error::would_deadlock;
        }
        ApiScope api(this, /*reject_on_closing=*/true);
        if (!api.active) {
            return cxx::Error::engine_closing;
        }
        if (tasks.empty()) {
            return std::size_t{0u};
        }
        if (tasks.data() == nullptr) {
            return cxx::Error::invalid_arg;
        }
        for (std::size_t i = 0u; i < tasks.size(); ++i) {
            if (tasks[i].fn == nullptr) {
                return cxx::Error::invalid_arg;
            }
        }

        const MicroTask* ptr = tasks.data();
        std::size_t remaining = tasks.size();
        std::size_t accepted = 0u;
        const bool is_local_worker = (g_tls_worker_pool == this);

        // Inside a MicroPool worker: account full batch with 0 RMW on own Line A.
        if (is_local_worker) {
            const uint32_t my_id = g_tls_worker_idx;
            owner_inc(workers[my_id].local_submitted, static_cast<uint64_t>(remaining));
            const std::size_t pushed = workers[my_id].deque.try_push_batch(ptr, remaining);
            if (pushed > 0u) {
                owner_inc(workers[my_id].stat_local_pushes, pushed);
                accepted += pushed;
                ptr += pushed;
                remaining -= pushed;
                if (pushed > 1u || workers[my_id].lifo_slot.fn != nullptr) {
                    notify_worker(my_id);
                }
            }
            if (remaining == 0u) {
                workers[my_id].stat_batch_posts.fetch_add(1u, std::memory_order_relaxed);
                return accepted;
            }
        }

        // Partition remainder across workers (chunk >= 16 when possible, 1 CAS + 1 wake per worker).
        // Prefer starting at a rotating parked idle worker to avoid bit-0 stampede.
        const uint32_t hint = next_rr_worker();
        uint32_t pref_node = kInvalidNumaNode;
        if (SLUICE_MICRO_UNLIKELY(numa_groups.node_count > 1u) && is_local_worker) {
            pref_node = numa_groups.worker_node[g_tls_worker_idx];
        }
        const uint32_t idle_w = find_parked_worker(hint, pref_node);
        const uint32_t start = (idle_w < worker_count) ? idle_w : hint;
        std::size_t chunk_target = (remaining + worker_count - 1u) / worker_count;
        if (chunk_target < 16u) {
            chunk_target = 16u;
        }
        uint64_t over_counted = 0u;
        for (uint32_t off = 0u; off < worker_count && remaining > 0u; ++off) {
            const uint32_t w = (start + off) % worker_count;
            const std::size_t want = (remaining < chunk_target) ? remaining : chunk_target;
            if (!is_local_worker) {
                workers[w].remote_submitted.fetch_add(
                    static_cast<uint64_t>(want), std::memory_order_release);
            }
            const std::size_t pushed = workers[w].bounded_inbox.try_push_batch(ptr, want);
            if (!is_local_worker && pushed < want) {
                over_counted += static_cast<uint64_t>(want - pushed);
            }
            if (pushed > 0u) {
                workers[w].stat_inbox_pushes.fetch_add(pushed, std::memory_order_relaxed);
                notify_worker_inbox(w);
                accepted += pushed;
                ptr += pushed;
                remaining -= pushed;
            }
        }

        // If any worker had space left beyond chunk_target, sweep remaining once.
        for (uint32_t off = 0u; off < worker_count && remaining > 0u; ++off) {
            const uint32_t w = (start + off) % worker_count;
            const std::size_t want = remaining;
            if (!is_local_worker) {
                workers[w].remote_submitted.fetch_add(
                    static_cast<uint64_t>(want), std::memory_order_release);
            }
            const std::size_t pushed = workers[w].bounded_inbox.try_push_batch(ptr, want);
            if (!is_local_worker && pushed < want) {
                over_counted += static_cast<uint64_t>(want - pushed);
            }
            if (pushed > 0u) {
                workers[w].stat_inbox_pushes.fetch_add(pushed, std::memory_order_relaxed);
                notify_worker_inbox(w);
                accepted += pushed;
                ptr += pushed;
                remaining -= pushed;
            }
        }

        if (is_local_worker) {
            if (remaining > 0u) {
                owner_inc_release(workers[g_tls_worker_idx].local_completed,
                                  static_cast<uint64_t>(remaining));
            }
        } else if (over_counted > 0u) {
            on_external_task_finished(over_counted);
        }

        if (accepted == 0u) {
            stat_post_overloaded.fetch_add(1u, std::memory_order_relaxed);
            SLUICE_MICRO_USDT_POST_OVERLOADED(
                worker_count, inbox_cap, static_cast<uint32_t>(tasks.size()));
            return cxx::Error::overloaded;
        }
        workers[start].stat_batch_posts.fetch_add(1u, std::memory_order_relaxed);
        return accepted;
    }

    cxx::Status post_node_impl(MicroTaskNode& node) noexcept {
        if (micro_fork_is_poisoned(create_fork_gen, create_pid)) {
            return cxx::Error::fork_poisoned;
        }
        if (is_in_wake_fn_ctx()) {
            return cxx::Error::would_deadlock;
        }
        if (node.fn == nullptr) {
            return cxx::Error::invalid_arg;
        }
        ApiScope api(this, /*reject_on_closing=*/true);
        if (!api.active) {
            return cxx::Error::engine_closing;
        }
        const uint32_t hint = next_rr_worker();
        const bool is_local_worker = (g_tls_worker_pool == this);
        uint32_t pref_node = kInvalidNumaNode;
        if (SLUICE_MICRO_UNLIKELY(numa_groups.node_count > 1u) && is_local_worker) {
            pref_node = numa_groups.worker_node[g_tls_worker_idx];
        }
        const uint32_t idle_w = find_parked_worker(hint, pref_node);
        const uint32_t w = (idle_w < worker_count) ? idle_w : hint;
        if (is_local_worker) {
            owner_inc(workers[g_tls_worker_idx].local_submitted, 1u);
        } else {
            workers[w].remote_submitted.fetch_add(1u, std::memory_order_release);
        }
        if (!workers[w].intrusive_inbox.push_node(&node)) {
            if (is_local_worker) {
                owner_inc_release(workers[g_tls_worker_idx].local_completed, 1u);
            } else {
                on_external_task_finished(1u);
            }
            return cxx::Error::busy;
        }
        workers[w].stat_inbox_pushes.fetch_add(1u, std::memory_order_relaxed);
        notify_worker_inbox(w);
        return cxx::Status::ok();
    }

    cxx::Status post_batch_nodes_impl(
        MicroTaskNode* first, MicroTaskNode* last, std::size_t count) noexcept {
        if (micro_fork_is_poisoned(create_fork_gen, create_pid)) {
            return cxx::Error::fork_poisoned;
        }
        if (is_in_wake_fn_ctx()) {
            return cxx::Error::would_deadlock;
        }
        if (count == 0u) {
            return (first == nullptr && last == nullptr)
                       ? cxx::Status::ok()
                       : cxx::Error::invalid_arg;
        }
        if (first == nullptr || last == nullptr) {
            return cxx::Error::invalid_arg;
        }
        ApiScope api(this, /*reject_on_closing=*/true);
        if (!api.active) {
            return cxx::Error::engine_closing;
        }

        // Validate and arm every node in the chain; roll back on error.
        MicroTaskNode* cur = first;
        for (std::size_t i = 0u; i < count; ++i) {
            if (cur == nullptr || cur->fn == nullptr ||
                (i + 1u == count && cur != last)) {
                MicroTaskNode* rb = first;
                for (std::size_t j = 0u; j < i; ++j) {
                    MicroTaskNode* nxt = rb->next.load(std::memory_order_relaxed);
                    rb->state.store(MicroTaskNode::kIdle, std::memory_order_release);
                    rb = nxt;
                }
                return cxx::Error::invalid_arg;
            }
            uint32_t expected = MicroTaskNode::kIdle;
            if (!cur->state.compare_exchange_strong(
                    expected,
                    MicroTaskNode::kArmed,
                    std::memory_order_acq_rel,
                    std::memory_order_relaxed)) {
                MicroTaskNode* rb = first;
                for (std::size_t j = 0u; j < i; ++j) {
                    MicroTaskNode* nxt = rb->next.load(std::memory_order_relaxed);
                    rb->state.store(MicroTaskNode::kIdle, std::memory_order_release);
                    rb = nxt;
                }
                return cxx::Error::busy;
            }
            cur = cur->next.load(std::memory_order_relaxed);
        }

        // M-03: Partition armed chain across min(count, worker_count) workers so sibling
        // workers execute in parallel instead of trapping the whole chain in 1 inbox.
        const uint32_t hint = next_rr_worker();
        const bool is_local_worker = (g_tls_worker_pool == this);
        uint32_t pref_node = kInvalidNumaNode;
        if (SLUICE_MICRO_UNLIKELY(numa_groups.node_count > 1u) && is_local_worker) {
            pref_node = numa_groups.worker_node[g_tls_worker_idx];
        }
        const uint32_t idle_w = find_parked_worker(hint, pref_node);
        const uint32_t start = (idle_w < worker_count) ? idle_w : hint;

        const std::size_t num_shards =
            (count < static_cast<std::size_t>(worker_count))
                ? count
                : static_cast<std::size_t>(worker_count);
        const std::size_t base_chunk = count / num_shards;
        const std::size_t rem = count % num_shards;

        MicroTaskNode* seg_first = first;
        for (std::size_t s = 0u; s < num_shards; ++s) {
            const std::size_t seg_cnt = base_chunk + (s < rem ? 1u : 0u);
            MicroTaskNode* seg_last = seg_first;
            for (std::size_t k = 1u; k < seg_cnt; ++k) {
                seg_last = seg_last->next.load(std::memory_order_relaxed);
            }
            MicroTaskNode* next_head = seg_last->next.load(std::memory_order_relaxed);
            seg_last->next.store(nullptr, std::memory_order_relaxed);

            const uint32_t w = (start + static_cast<uint32_t>(s)) % worker_count;
            if (is_local_worker) {
                owner_inc(workers[g_tls_worker_idx].local_submitted,
                          static_cast<uint64_t>(seg_cnt));
            } else {
                workers[w].remote_submitted.fetch_add(
                    static_cast<uint64_t>(seg_cnt), std::memory_order_release);
            }
            workers[w].intrusive_inbox.push_armed_chain(seg_first, seg_last, seg_cnt);
            workers[w].stat_inbox_pushes.fetch_add(seg_cnt, std::memory_order_relaxed);
            notify_worker_inbox(w);
            seg_first = next_head;
        }
        workers[start].stat_batch_posts.fetch_add(1u, std::memory_order_relaxed);
        return cxx::Status::ok();
    }

    cxx::Status post_local_impl(MicroTask task) noexcept {
        if (task.fn == nullptr) {
            return cxx::Error::invalid_arg;
        }
        if (g_tls_worker_pool != this) {
            return try_post_impl(task);
        }
        if (micro_fork_is_poisoned(create_fork_gen, create_pid)) {
            return cxx::Error::fork_poisoned;
        }
        const uint32_t my_id = g_tls_worker_idx;
        MicroWorker& me = workers[my_id];
        // M-01: 0 global RMW! Increment owner-exclusive local_submitted BEFORE publishing task.
        owner_inc(me.local_submitted, 1u);
        if (me.lifo_slot.fn == nullptr) {
            me.lifo_slot = task;
            owner_inc(me.stat_local_pushes);
            return cxx::Status::ok();
        }
        // Displace older LIFO task into stealable storage first so failure never drops work.
        const MicroTask older = me.lifo_slot;
        if (me.deque.try_push(older)) {
            me.lifo_slot = task;
            owner_inc(me.stat_local_pushes);
            notify_worker(my_id);
            return cxx::Status::ok();
        }
        if (SLUICE_MICRO_UNLIKELY(numa_groups.node_count > 1u)) {
            const uint32_t my_node = numa_groups.worker_node[my_id];
            const uint32_t base = numa_groups.node_offset[my_node];
            const uint32_t len = numa_groups.node_offset[my_node + 1u] - base;
            for (uint32_t off = 0u; off < len; ++off) {
                const uint32_t w = numa_groups.node_workers[base + off];
                if (workers[w].bounded_inbox.try_push(older)) {
                    me.lifo_slot = task;
                    owner_inc(me.stat_local_pushes);
                    notify_worker_inbox(w);
                    return cxx::Status::ok();
                }
            }
            for (uint32_t off = 0u; off < worker_count; ++off) {
                const uint32_t w = (my_id + off) % worker_count;
                if (numa_groups.worker_node[w] == my_node) {
                    continue;
                }
                if (workers[w].bounded_inbox.try_push(older)) {
                    me.lifo_slot = task;
                    owner_inc(me.stat_local_pushes);
                    notify_worker_inbox(w);
                    return cxx::Status::ok();
                }
            }
        } else {
            for (uint32_t off = 0u; off < worker_count; ++off) {
                const uint32_t w = (my_id + off) % worker_count;
                if (workers[w].bounded_inbox.try_push(older)) {
                    me.lifo_slot = task;
                    owner_inc(me.stat_local_pushes);
                    notify_worker_inbox(w);
                    return cxx::Status::ok();
                }
            }
        }
        owner_inc_release(me.local_completed, 1u);
        stat_post_overloaded.fetch_add(1u, std::memory_order_relaxed);
        SLUICE_MICRO_USDT_POST_OVERLOADED(worker_count, inbox_cap, 1u);
        return cxx::Error::overloaded;
    }

    cxx::Status wait_helping_impl(MicroLatch& latch) noexcept {
        if (micro_fork_is_poisoned(create_fork_gen, create_pid)) {
            return cxx::Error::fork_poisoned;
        }
        if (is_in_forbidden_callback_ctx()) {
            return cxx::Error::would_deadlock;
        }
        const bool is_worker = (g_tls_worker_pool == this);
        bool entered_api = false;
        uint32_t api_shard = 0u;
        if (!is_worker) {
            if (!try_enter_api(/*reject_on_closing=*/false, api_shard)) {
                return cxx::Error::engine_closing;
            }
            entered_api = true;
        }
        struct ConditionalLeave {
            const MicroPoolImpl* self;
            uint32_t shard;
            bool active;
            ~ConditionalLeave() noexcept {
                if (active) {
                    self->leave_api(shard);
                }
            }
        } guard{this, api_shard, entered_api};

        if (latch.done()) {
            return cxx::Status::ok();
        }
        uint64_t& rng = is_worker ? workers[g_tls_worker_idx].rng_state : g_tls_ext_rng;
        if (rng == 0u) {
            rng = reinterpret_cast<std::uintptr_t>(&latch) ^ 0xA5A5A5A55A5A5A5AULL;
        }

        while (!latch.done()) {
            MicroTask task{};
            bool got = false;
            if (is_worker) {
                bool gap = false;
                got = try_poll_own(g_tls_worker_idx, task, gap) ||
                      try_steal_from_any(g_tls_worker_idx, rng, task, true);
                if (got) {
                    execute_task(g_tls_worker_idx, task);
                    continue;
                }
                if (gap) {
                    micro_cpu_relax();
                    continue;
                }
            } else {
                got = try_steal_from_any(worker_count, rng, task, false);
                if (got) {
                    execute_external_task(task);
                    continue;
                }
            }

            // Brief spin before OS wait
            bool spun_done = false;
            for (int i = 0; i < 16; ++i) {
                if (latch.done()) {
                    spun_done = true;
                    break;
                }
                micro_cpu_relax();
            }
            if (spun_done) {
                break;
            }

            if (is_worker) {
                // Register as parked on own park_word so single-consumer inbox pushes
                // wake this worker immediately (prevents deadlock on 1-worker pools).
                const uint32_t w = g_tls_worker_idx;
                MicroWorker& me = workers[w];
                const uint32_t wi = w >> 6;
                const uint64_t bit = uint64_t{1u} << (w & 63u);

                me.park_word.store(kParkParked, std::memory_order_relaxed);
                parked_mask[wi].fetch_or(bit, std::memory_order_seq_cst);

                bool cancel_wait = latch.done();
                bool got_work = false;
                if (!cancel_wait) {
                    bool gap = false;
                    got_work = try_poll_own(w, task, gap) ||
                               try_steal_from_any(w, rng, task, true);
                    if (got_work || gap) {
                        cancel_wait = true;
                    }
                }

                if (!cancel_wait) {
                    micro_futex_wait_timeout(&me.park_word, kParkParked, 100000ULL);
                }

                parked_mask[wi].fetch_and(~bit, std::memory_order_acq_rel);
                me.park_word.store(kParkRunning, std::memory_order_release);

                if (got_work) {
                    execute_task(w, task);
                }
            } else {
                uint32_t s = latch.state_.load(std::memory_order_acquire);
                if (s == 0u) {
                    break;
                }
                if ((s & MicroLatch::kCountMask) == 0u) {
                    micro_cpu_relax();
                    continue;
                }
                if ((s & MicroLatch::kWaiterBit) == 0u) {
                    if (!latch.state_.compare_exchange_weak(
                            s,
                            s | MicroLatch::kWaiterBit,
                            std::memory_order_acq_rel,
                            std::memory_order_acquire)) {
                        continue;
                    }
                    s |= MicroLatch::kWaiterBit;
                }
                if (try_steal_from_any(worker_count, rng, task, false)) {
                    execute_external_task(task);
                    continue;
                }
                micro_futex_wait(&latch.state_, s);
            }
        }
        return cxx::Status::ok();
    }

    cxx::Expected<MicroPoolStats, cxx::Error> stats_impl() const noexcept {
        if (micro_fork_is_poisoned(create_fork_gen, create_pid)) {
            return cxx::Error::fork_poisoned;
        }
        const bool is_worker = (g_tls_worker_pool == this);
        bool entered_api = false;
        uint32_t api_shard = 0u;
        if (!is_worker) {
            if (!try_enter_api(/*reject_on_closing=*/false, api_shard)) {
                return cxx::Error::engine_closing;
            }
            entered_api = true;
        }
        struct ConditionalLeave {
            const MicroPoolImpl* self;
            uint32_t shard;
            bool active;
            ~ConditionalLeave() noexcept {
                if (active) {
                    self->leave_api(shard);
                }
            }
        } guard{this, api_shard, entered_api};

        MicroPoolStats out{};
        out.worker_count = worker_count;
        out.deque_capacity = deque_cap;
        out.inbox_capacity = inbox_cap;
        const uint64_t s = ec_state.load(std::memory_order_acquire);
        out.active_searchers = extract_searchers(s);
        out.closing = (s & kClosingBit) != 0u;
        uint32_t parked = 0u;
        const uint32_t nwords = (worker_count + 63u) >> 6;
        for (uint32_t wi = 0u; wi < nwords; ++wi) {
            parked += popcount64(parked_mask[wi].load(std::memory_order_acquire));
        }
        out.parked_workers = parked;
        for (uint32_t i = 0u; i < worker_count; ++i) {
            out.tasks_executed += workers[i].stat_tasks_executed.load(std::memory_order_relaxed);
            out.steals_succeeded += workers[i].stat_steals_succeeded.load(std::memory_order_relaxed);
            out.lifo_hits += workers[i].stat_lifo_hits.load(std::memory_order_relaxed);
            out.parks += workers[i].stat_parks.load(std::memory_order_relaxed);
            out.wakeups += workers[i].stat_wakeups.load(std::memory_order_relaxed);
            out.tasks_pushed += workers[i].stat_local_pushes.load(std::memory_order_relaxed);
            out.tasks_pushed += workers[i].stat_inbox_pushes.load(std::memory_order_relaxed);
            out.batch_posts += workers[i].stat_batch_posts.load(std::memory_order_relaxed);
        }
        out.post_overloaded = stat_post_overloaded.load(std::memory_order_relaxed);
        out.external_help_executed = stat_external_help_executed.load(std::memory_order_relaxed);
        return out;
    }
};

} // namespace detail

namespace {

#if defined(_WIN32)
unsigned __stdcall micro_worker_entry(void* raw) noexcept {
    auto* arg = static_cast<WorkerThreadStartArg*>(raw);
    arg->impl->worker_loop(arg->worker_idx);
    return 0u;
}
#else
extern "C" void* micro_worker_entry(void* raw) {
    auto* arg = static_cast<WorkerThreadStartArg*>(raw);
    arg->impl->worker_loop(arg->worker_idx);
    return nullptr;
}
#endif

} // namespace

// MicroPoolRef
cxx::Status MicroPoolRef::try_post(MicroTask task) const noexcept {
    return (impl_ != nullptr) ? impl_->try_post_impl(task) : cxx::Error::invalid_arg;
}

cxx::Expected<std::size_t, cxx::Error> MicroPoolRef::try_post_batch(
    cxx::Span<const MicroTask> tasks) const noexcept {
    return (impl_ != nullptr) ? impl_->try_post_batch_impl(tasks) : cxx::Error::invalid_arg;
}

cxx::Status MicroPoolRef::post_node(MicroTaskNode& node) const noexcept {
    return (impl_ != nullptr) ? impl_->post_node_impl(node) : cxx::Error::invalid_arg;
}

cxx::Status MicroPoolRef::post_batch_nodes(
    MicroTaskNode* first, MicroTaskNode* last, std::size_t count) const noexcept {
    return (impl_ != nullptr) ? impl_->post_batch_nodes_impl(first, last, count)
                              : cxx::Error::invalid_arg;
}

cxx::Status MicroPoolRef::post_local(MicroTask task) const noexcept {
    return (impl_ != nullptr) ? impl_->post_local_impl(task) : cxx::Error::invalid_arg;
}

cxx::Status MicroPoolRef::wait_helping(MicroLatch& latch) const noexcept {
    return (impl_ != nullptr) ? impl_->wait_helping_impl(latch) : cxx::Error::invalid_arg;
}

cxx::Expected<MicroPoolStats, cxx::Error> MicroPoolRef::stats() const noexcept {
    return (impl_ != nullptr) ? impl_->stats_impl() : cxx::Error::invalid_arg;
}

bool MicroPoolRef::is_current_worker() const noexcept {
    return impl_ != nullptr && g_tls_worker_pool == impl_;
}

uint32_t MicroPoolRef::current_worker_index() const noexcept {
    return (impl_ != nullptr && g_tls_worker_pool == impl_) ? g_tls_worker_idx : ~uint32_t{0u};
}

// MicroPool
MicroPool::MicroPool(MicroPool&& other) noexcept : impl_(other.impl_) {
    other.impl_ = nullptr;
}

MicroPool& MicroPool::operator=(MicroPool&& other) noexcept {
    if (this != &other) {
        if (impl_ != nullptr) {
            const cxx::Status st = close();
            if (!st && st.error() != cxx::Error::fork_poisoned) {
                cxx::detail::fatal_dtor_error("MicroPool::operator=", st.error());
            }
        }
        impl_ = other.impl_;
        other.impl_ = nullptr;
    }
    return *this;
}

MicroPool::~MicroPool() noexcept {
    if (impl_ != nullptr) {
        const cxx::Status st = close();
        if (!st && st.error() != cxx::Error::fork_poisoned) {
            cxx::detail::fatal_dtor_error("MicroPool", st.error());
        }
    }
}

cxx::Expected<MicroPool, cxx::Error> MicroPool::create(const MicroPoolConfig& cfg) noexcept {
    if (is_in_forbidden_callback_ctx()) {
        return cxx::Error::would_deadlock;
    }
    uint32_t wc = cfg.worker_count;
    if (wc == 0u) {
        const detail::MicroCgroupResult cg = detail::micro_detect_cgroup_cpus();
        wc = (cg.effective_cpus == 0u) ? 4u : cg.effective_cpus;
        if (wc > kMaxMicroWorkers) {
            wc = kMaxMicroWorkers;
        }
    }
    if (wc == 0u || wc > kMaxMicroWorkers) {
        return cxx::Error::invalid_arg;
    }
    if (!is_power_of_two_u32(cfg.deque_capacity) ||
        cfg.deque_capacity < kMinQueueCapacity ||
        cfg.deque_capacity > kMaxQueueCapacity) {
        return cxx::Error::invalid_arg;
    }
    if (!is_power_of_two_u32(cfg.inbox_capacity) ||
        cfg.inbox_capacity < kMinQueueCapacity ||
        cfg.inbox_capacity > kMaxQueueCapacity) {
        return cxx::Error::invalid_arg;
    }
    if (cfg.pin_cpu_count > 0u &&
        (cfg.pin_cpu_ids == nullptr || cfg.pin_cpu_count > detail::kMaxNumaCpuMap)) {
        return cxx::Error::invalid_arg;
    }

    if (!detail::micro_fork_ensure_registered()) {
        return cxx::Error::internal;
    }
    const uint64_t fork_gen = detail::micro_fork_generation();
    const uint64_t pid = detail::micro_current_pid();

    void* impl_mem = detail::micro_aligned_alloc(kMicroCacheLineBytes, sizeof(detail::MicroPoolImpl));
    if (impl_mem == nullptr) {
        return cxx::Error::no_mem;
    }
    auto* impl = ::new (impl_mem) detail::MicroPoolImpl();
    impl->worker_count = wc;
    impl->deque_cap = cfg.deque_capacity;
    impl->inbox_cap = cfg.inbox_capacity;
    impl->spin_iters = cfg.spin_iters;
    impl->yield_iters = cfg.yield_iters;
    impl->lifo_streak_limit = cfg.lifo_streak_limit;
    uint32_t ms = cfg.max_searchers;
    if (ms == 0u) {
        ms = wc / 2u;
        if (ms == 0u) {
            ms = 1u;
        }
    }
    if (ms > wc) {
        ms = wc;
    }
    impl->max_searchers = ms;
    impl->macos_qos = cfg.macos_user_initiated_qos;
    impl->numa_local_steal = cfg.numa_local_steal;
    impl->create_fork_gen = fork_gen;
    impl->create_pid = pid;

    const std::size_t total_deque_slots =
        static_cast<std::size_t>(wc) * static_cast<std::size_t>(cfg.deque_capacity);
    const std::size_t total_inbox_slots =
        static_cast<std::size_t>(wc) * static_cast<std::size_t>(cfg.inbox_capacity);
    const std::size_t deque_slots_bytes = total_deque_slots * sizeof(AtomicMicroSlot);
    const std::size_t inbox_slots_bytes = total_inbox_slots * sizeof(MpscSlot);
    const std::size_t workers_bytes =
        static_cast<std::size_t>(wc) * sizeof(detail::MicroWorker);

    void* deque_slots_mem = detail::micro_aligned_alloc(kMicroCacheLineBytes, deque_slots_bytes);
    void* inbox_slots_mem = detail::micro_aligned_alloc(kMicroCacheLineBytes, inbox_slots_bytes);
    void* workers_mem = detail::micro_aligned_alloc(kMicroCacheLineBytes, workers_bytes);

    if (deque_slots_mem == nullptr || inbox_slots_mem == nullptr || workers_mem == nullptr) {
        detail::micro_aligned_free(workers_mem);
        detail::micro_aligned_free(deque_slots_mem);
        detail::micro_aligned_free(inbox_slots_mem);
        impl->~MicroPoolImpl();
        detail::micro_aligned_free(impl);
        return cxx::Error::no_mem;
    }

    impl->deque_slots_buf = static_cast<AtomicMicroSlot*>(deque_slots_mem);
    impl->inbox_slots_buf = static_cast<MpscSlot*>(inbox_slots_mem);
    for (std::size_t i = 0u; i < total_deque_slots; ++i) {
        ::new (&impl->deque_slots_buf[i]) AtomicMicroSlot();
    }
    for (std::size_t i = 0u; i < total_inbox_slots; ++i) {
        ::new (&impl->inbox_slots_buf[i]) MpscSlot();
    }

    uint32_t worker_cpus[kMaxMicroWorkers]{};
    impl->workers = static_cast<detail::MicroWorker*>(workers_mem);
    for (uint32_t i = 0u; i < wc; ++i) {
        ::new (&impl->workers[i]) detail::MicroWorker();
        impl->workers[i].deque.init(
            impl->deque_slots_buf + (static_cast<std::size_t>(i) * cfg.deque_capacity),
            cfg.deque_capacity);
        impl->workers[i].bounded_inbox.init(
            impl->inbox_slots_buf + (static_cast<std::size_t>(i) * cfg.inbox_capacity),
            cfg.inbox_capacity);
        impl->workers[i].intrusive_inbox.init();
        impl->workers[i].rng_state =
            (static_cast<uint64_t>(i) + 1u) * 0x9E3779B97F4A7C15ULL ^
            reinterpret_cast<std::uintptr_t>(impl);
        if (cfg.pin_cpu_ids != nullptr && cfg.pin_cpu_count > 0u) {
            const uint32_t cpu = cfg.pin_cpu_ids[i % cfg.pin_cpu_count];
            impl->workers[i].pinned_cpu =
                (cpu <= static_cast<uint32_t>(INT32_MAX)) ? static_cast<int32_t>(cpu) : -1;
            worker_cpus[i] = cpu;
        } else {
            impl->workers[i].pinned_cpu = -1;
            worker_cpus[i] = i;
        }
        impl->workers[i].start_arg = WorkerThreadStartArg{impl, i};
    }

    if (cfg.numa_local_steal && wc > 1u) {
        uint32_t cpu_to_node[detail::kMaxNumaCpuMap]{};
        const uint32_t discovered_nodes =
            detail::micro_detect_cpu_numa_map(cpu_to_node, detail::kMaxNumaCpuMap);
        if (discovered_nodes > 1u) {
            impl->numa_groups = detail::micro_build_numa_groups(
                wc, worker_cpus, cpu_to_node, detail::kMaxNumaCpuMap);
            if (impl->numa_groups.node_count > 1u) {
                detail::micro_build_node_worker_masks(
                    impl->numa_groups, wc, impl->node_worker_mask);
            }
        } else {
            impl->numa_groups.node_count = 1u;
        }
    } else {
        impl->numa_groups.node_count = 1u;
    }

    bool spawn_ok = true;
    for (uint32_t i = 0u; i < wc; ++i) {
#if defined(_WIN32)
        const uintptr_t h = ::_beginthreadex(
            nullptr, 0u, &micro_worker_entry, &impl->workers[i].start_arg, 0u, nullptr);
        if (h == 0u) {
            spawn_ok = false;
            break;
        }
        impl->workers[i].thread_handle = reinterpret_cast<HANDLE>(h);
#else
        if (::pthread_create(&impl->workers[i].thread_handle,
                             nullptr,
                             &micro_worker_entry,
                             &impl->workers[i].start_arg) != 0) {
            spawn_ok = false;
            break;
        }
#endif
        impl->workers[i].thread_started = true;
    }

    if (!spawn_ok) {
        impl->ec_state.fetch_or(kClosingBit | kStopBit, std::memory_order_seq_cst);
        for (uint32_t i = 0u; i < wc; ++i) {
            impl->workers[i].park_word.store(kParkNotified, std::memory_order_release);
            detail::micro_futex_wake_one(&impl->workers[i].park_word);
        }
        impl->join_all_workers();
        impl->destroy_storage();
        impl->~MicroPoolImpl();
        detail::micro_aligned_free(impl);
        return cxx::Error::thread_create;
    }

    return MicroPool(impl);
}

cxx::Status MicroPool::try_post(MicroTask task) noexcept {
    return (impl_ != nullptr) ? impl_->try_post_impl(task) : cxx::Error::invalid_arg;
}

cxx::Expected<std::size_t, cxx::Error> MicroPool::try_post_batch(
    cxx::Span<const MicroTask> tasks) noexcept {
    return (impl_ != nullptr) ? impl_->try_post_batch_impl(tasks) : cxx::Error::invalid_arg;
}

cxx::Status MicroPool::post_node(MicroTaskNode& node) noexcept {
    return (impl_ != nullptr) ? impl_->post_node_impl(node) : cxx::Error::invalid_arg;
}

cxx::Status MicroPool::post_batch_nodes(
    MicroTaskNode* first, MicroTaskNode* last, std::size_t count) noexcept {
    return (impl_ != nullptr) ? impl_->post_batch_nodes_impl(first, last, count)
                              : cxx::Error::invalid_arg;
}

cxx::Status MicroPool::post_local(MicroTask task) noexcept {
    return (impl_ != nullptr) ? impl_->post_local_impl(task) : cxx::Error::invalid_arg;
}

cxx::Status MicroPool::wait_helping(MicroLatch& latch) noexcept {
    return (impl_ != nullptr) ? impl_->wait_helping_impl(latch) : cxx::Error::invalid_arg;
}

cxx::Status MicroPool::drain() noexcept {
    if (impl_ == nullptr) {
        return cxx::Error::invalid_arg;
    }
    if (detail::micro_fork_is_poisoned(impl_->create_fork_gen, impl_->create_pid)) {
        return cxx::Error::fork_poisoned;
    }
    if (g_tls_worker_pool == impl_ || is_in_forbidden_callback_ctx()) {
        return cxx::Error::would_deadlock;
    }
    detail::MicroPoolImpl::ApiScope api(impl_, /*reject_on_closing=*/false);
    if (!api.active) {
        return cxx::Error::engine_closing;
    }
    return impl_->drain_internal();
}

cxx::Status MicroPool::request_close() noexcept {
    if (impl_ == nullptr) {
        return cxx::Error::invalid_arg;
    }
    if (detail::micro_fork_is_poisoned(impl_->create_fork_gen, impl_->create_pid)) {
        return cxx::Error::fork_poisoned;
    }
    if (is_in_wake_fn_ctx()) {
        return cxx::Error::would_deadlock;
    }
    detail::MicroPoolImpl::ApiScope api(impl_, /*reject_on_closing=*/false);
    if (!api.active) {
        return cxx::Status::ok();
    }
    for (uint32_t s = 0u; s < detail::MicroPoolImpl::kApiShardCount; ++s) {
        impl_->api_shards[s].state.fetch_or(
            detail::MicroPoolImpl::kApiClosingBit, std::memory_order_seq_cst);
    }
    impl_->ec_state.fetch_or(kClosingBit, std::memory_order_seq_cst);
    return cxx::Status::ok();
}

cxx::Status MicroPool::close() noexcept {
    if (impl_ == nullptr) {
        return cxx::Status::ok();
    }
    if (detail::micro_fork_is_poisoned(impl_->create_fork_gen, impl_->create_pid) ||
        detail::micro_current_pid() != impl_->create_pid) {
        impl_ = nullptr;
        return cxx::Error::fork_poisoned;
    }
    if (g_tls_worker_pool == impl_) {
        return cxx::Error::self_destroy;
    }
    if (is_in_forbidden_callback_ctx()) {
        return cxx::Error::would_deadlock;
    }

    // 1. Reject all new external API calls across all shards and mark pool closing.
    constexpr uint64_t kCloseBits =
        detail::MicroPoolImpl::kApiClosingBit | detail::MicroPoolImpl::kApiDrainingCloseBit;
    for (uint32_t s = 0u; s < detail::MicroPoolImpl::kApiShardCount; ++s) {
        impl_->api_shards[s].state.fetch_or(kCloseBits, std::memory_order_seq_cst);
    }
    impl_->ec_state.fetch_or(kClosingBit, std::memory_order_seq_cst);

    // 2. Wait until BOTH all in-flight tasks (including external-helping tasks) AND
    //    all already-admitted external API calls across all shards have completely exited
    //    before stopping workers and freeing storage.
    for (;;) {
        (void)impl_->drain_internal();
        uint64_t total_active = 0u;
        bool any_waking = false;
        for (uint32_t s = 0u; s < detail::MicroPoolImpl::kApiShardCount; ++s) {
            const uint64_t as = impl_->api_shards[s].state.load(std::memory_order_seq_cst);
            total_active += (as & detail::MicroPoolImpl::kApiCountMask);
            if ((as & detail::MicroPoolImpl::kApiWakingBit) != 0u) {
                any_waking = true;
            }
        }
        if (total_active == 0u) {
            if (any_waking) {
                detail::micro_cpu_relax();
                continue;
            }
            if (impl_->is_quiescent_seq_cst()) {
                break;
            }
            continue;
        }
        impl_->wait_api_zero_once();
    }

    impl_->ec_state.fetch_or(kStopBit, std::memory_order_seq_cst);
    for (uint32_t i = 0u; i < impl_->worker_count; ++i) {
        impl_->workers[i].park_word.store(kParkNotified, std::memory_order_release);
        detail::micro_futex_wake_one(&impl_->workers[i].park_word);
    }
    impl_->join_all_workers();
    impl_->destroy_storage();
    impl_->~MicroPoolImpl();
    detail::micro_aligned_free(impl_);
    impl_ = nullptr;
    return cxx::Status::ok();
}

cxx::Expected<MicroPoolStats, cxx::Error> MicroPool::stats() const noexcept {
    return (impl_ != nullptr) ? impl_->stats_impl() : cxx::Error::invalid_arg;
}

bool MicroPool::is_current_worker() const noexcept {
    return impl_ != nullptr && g_tls_worker_pool == impl_;
}

uint32_t MicroPool::current_worker_index() const noexcept {
    return (impl_ != nullptr && g_tls_worker_pool == impl_) ? g_tls_worker_idx : ~uint32_t{0u};
}

} // namespace micro
} // namespace sluice
