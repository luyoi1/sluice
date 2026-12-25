#ifndef SLUICE_CXX_CORO_SCHEDULERS_HPP
#define SLUICE_CXX_CORO_SCHEDULERS_HPP

#include <sluice/cxx/coro/task.hpp>
#include <sluice/cxx/cq.hpp>
#include <sluice/cxx/engine.hpp>

#include <atomic>
#include <cassert>
#include <coroutine>
#include <cstddef>
#include <cstdint>
#include <type_traits>
#include <utility>

namespace sluice {
namespace cxx {
namespace coro {

// ============================================================================
// 5. Orthogonal Resume Schedulers: EngineScheduler & CoroCqDispatcher
// ============================================================================

struct EngineScheduler {
    slc_engine_t  engine     = nullptr;
    Priority      priority   = Priority::p1_compute;
    LaneClass     lane_class = LaneClass::fast;
    PriorityFlags flags      = PriorityFlags::none;

    static constexpr slc_priority_t kAllowedFlags =
        static_cast<slc_priority_t>(PriorityFlags::scoped_slot) |
        static_cast<slc_priority_t>(PriorityFlags::completion_drain);

    constexpr EngineScheduler() noexcept = default;
    constexpr EngineScheduler(slc_engine_t eng,
                              Priority prio = Priority::p1_compute,
                              LaneClass cls = LaneClass::fast,
                              PriorityFlags extra_flags = PriorityFlags::none) noexcept
        : engine(eng), priority(prio), lane_class(cls), flags(extra_flags) {}
    EngineScheduler(Engine& eng,
                    Priority prio = Priority::p1_compute,
                    LaneClass cls = LaneClass::fast,
                    PriorityFlags extra_flags = PriorityFlags::none) noexcept
        : engine(eng.native_handle()), priority(prio), lane_class(cls), flags(extra_flags) {}

    [[nodiscard]] constexpr bool valid() const noexcept {
        const slc_priority_t raw_flags = static_cast<slc_priority_t>(flags);
        return engine != nullptr &&
               static_cast<slc_priority_t>(priority) <= SLC_PRIO_P2_INGRESS &&
               static_cast<slc_lane_class_t>(lane_class) <= SLC_LANE_SLOW &&
               (raw_flags & ~kAllowedFlags) == 0u;
    }
};

static_assert(sizeof(EngineScheduler) <= 16u, "EngineScheduler must be <= 16B");
static_assert(std::is_trivially_copyable_v<EngineScheduler>,
              "EngineScheduler must be trivially copyable");

namespace detail {

// B01: Never pass Awaiter `this` as task_ctx; pass opaque coro_.address() with destroy_ctx == nullptr.
inline void resume_coro_trampoline(uint32_t, void*, void* coro_addr) noexcept {
    std::coroutine_handle<>::from_address(coro_addr).resume();
}

struct SyncWaitHelper;

} // namespace detail

struct CoroCqRecord {
    using DispatchFn = void (*)(CoroCqRecord* self, const slc_cq_event_t* ev_or_null) noexcept;
    static constexpr std::uintptr_t kUnregisteredTag = 1u;
    static constexpr std::uintptr_t kPersistentBit   = 2u;
    static constexpr std::uintptr_t kTagMask         = 3u;

    DispatchFn    dispatch_fn   = nullptr;
    CoroCqRecord* next_deferred = nullptr;
    CoroCqRecord* next_active   = reinterpret_cast<CoroCqRecord*>(kUnregisteredTag);
    CoroCqRecord* prev_active   = nullptr;

    [[nodiscard]] bool is_active_registered() const noexcept {
        return reinterpret_cast<std::uintptr_t>(next_active) != kUnregisteredTag;
    }
    [[nodiscard]] bool is_persistent_registered() const noexcept {
        const std::uintptr_t v = reinterpret_cast<std::uintptr_t>(next_active);
        return (v != kUnregisteredTag) && ((v & kPersistentBit) != 0u);
    }
    [[nodiscard]] CoroCqRecord* next_active_ptr() const noexcept {
        return reinterpret_cast<CoroCqRecord*>(
            reinterpret_cast<std::uintptr_t>(next_active) & ~kTagMask);
    }
    void set_next_active(CoroCqRecord* next, bool persistent) noexcept {
        const std::uintptr_t raw = reinterpret_cast<std::uintptr_t>(next);
        assert((raw & kTagMask) == 0u);
        next_active = reinterpret_cast<CoroCqRecord*>(raw | (persistent ? kPersistentBit : 0u));
    }
    void mark_unregistered() noexcept {
        next_active = reinterpret_cast<CoroCqRecord*>(kUnregisteredTag);
        prev_active = nullptr;
    }
};

static_assert(sizeof(CoroCqRecord) == 32u || sizeof(void*) != 8u,
              "CoroCqRecord must be 32B on 64-bit platforms");
static_assert(alignof(CoroCqRecord) >= 4u,
              "CoroCqRecord alignment must leave low 2 bits free for active/persistent tags");
static_assert(alignof(CoroCqRecord) <= kMaxFrameAlignment,
              "CoroCqRecord alignment must not exceed kMaxFrameAlignment");

namespace detail {

[[nodiscard]] inline std::size_t cq_active_bucket_index(
    const void* ptr, std::size_t bucket_count) noexcept {
    uint64_t x = static_cast<uint64_t>(reinterpret_cast<std::uintptr_t>(ptr));
    x ^= x >> 30;
    x *= 0xbf58476d1ce4e5b9ULL;
    x ^= x >> 27;
    x *= 0x94d049bb133111ebULL;
    x ^= x >> 31;
    return static_cast<std::size_t>(x & static_cast<uint64_t>(bucket_count - 1u));
}

template <typename Owner>
struct OwnedCqRecord : CoroCqRecord {
    Owner* owner = nullptr;
};

// R2-B1: Persistent READY record carries expected_tag WITHOUT growing CoroCqRecord (stays 32B).
struct PersistentCqRecord : CoroCqRecord {
    uint64_t expected_tag = 0u;
};

template <typename Owner>
struct OwnedPersistentCqRecord : PersistentCqRecord {
    Owner* owner = nullptr;
};

// P1-B5: Thread-local depth of active CoroCqDispatcher::drain_once() frames on this thread.
// Ensures ALL sync_wait overloads (including those without an explicit disp argument) detect
// reentrant sync_wait from inside any CQ consumer stack and fail with Error::would_deadlock.
inline uint32_t& tls_cq_drain_depth() noexcept {
    thread_local uint32_t depth = 0u;
    return depth;
}

[[nodiscard]] inline bool in_any_cq_drain_on_this_thread() noexcept {
    return tls_cq_drain_depth() != 0u;
}

} // namespace detail

// Footprint note: CoroCqDispatcher uses alignas(64) for its sharded active-record lock/bucket
// table (8 lock shards x 16 buckets = 128 buckets; sizeof ~1664B, alignof == 64 on 64-bit) to
// eliminate false sharing and keep high-concurrency drain latency low without dynamic heap
// allocation. Callers embedding a dispatcher in a fixed-size CoroFramePool or custom arena should
// account for sizeof/alignof(64) (or keep the dispatcher outside coroutine frames).
#if defined(_MSC_VER)
#  pragma warning(push)
#  pragma warning(disable : 4324)
#endif
class CoroCqDispatcher {
public:
    using UserWakeFn = void (*)(void* ctx) noexcept;
    using ExternalEventFn = void (*)(void* ctx, const slc_cq_event_t* ev) noexcept;

    CoroCqDispatcher() noexcept = default;
    CoroCqDispatcher(const CoroCqDispatcher&) = delete;
    CoroCqDispatcher& operator=(const CoroCqDispatcher&) = delete;
    CoroCqDispatcher(CoroCqDispatcher&&) = delete;
    CoroCqDispatcher& operator=(CoroCqDispatcher&&) = delete;

    ~CoroCqDispatcher() noexcept {
        if (in_drain_) {
            ::sluice::cxx::detail::fatal_dtor_error("CoroCqDispatcher", Error::busy);
        }
        if (!shutdown_done_ && (owned_cq_.valid() || external_cq_.valid())) {
            if (owned_cq_.valid()) {
                const Status st = shutdown();
                if (!st && st.error() != Error::fork_poisoned) {
                    ::sluice::cxx::detail::fatal_dtor_error("CoroCqDispatcher", st.error());
                }
            } else {
                // External mode: begin_shutdown + one non-blocking drain; must already be quiesced.
                begin_shutdown();
                (void)drain_once();
                if (!is_quiesced()) {
                    ::sluice::cxx::detail::fatal_dtor_error("CoroCqDispatcher", Error::busy);
                }
                external_cq_ = CqRef{};
                shutdown_done_ = true;
            }
        }
    }

    [[nodiscard]] static constexpr bool has_lockfree_wake_notify() noexcept {
        return SLUICE_CXX_HAS_LOCKFREE_WAKE_NOTIFY != 0;
    }

    [[nodiscard]] Status init(UserWakeFn optional_user_wake = nullptr,
                              void* optional_user_wake_ctx = nullptr) noexcept {
        if (owned_cq_.valid() || external_cq_.valid()) {
            return Error::busy;
        }
        user_wake_fn_ = optional_user_wake;
        user_wake_ctx_ = optional_user_wake_ctx;
        CqConfig cfg{};
        cfg.wake_fn = &CoroCqDispatcher::wake_trampoline;
        cfg.wake_ctx = this;
        auto cq_res = CompletionQueue::create(cfg);
        if (!cq_res) {
            user_wake_fn_ = nullptr;
            user_wake_ctx_ = nullptr;
            return cq_res.error();
        }
        owned_cq_ = std::move(*cq_res);
        external_event_fn_ = nullptr;
        external_event_ctx_ = nullptr;
        has_internal_wake_ = true;
        last_had_more_ = false;
        in_drain_ = false;
        shutdown_done_ = false;
        clear_active_records();
        poke_armed_.store(false, std::memory_order_relaxed);
        wake_epoch_.store(0u, std::memory_order_relaxed);
        deferred_head_.store(nullptr, std::memory_order_relaxed);
        // P1-B4: Open user acquisition LAST with release semantics after all state is initialized.
        state_.store(0u, std::memory_order_release);
        return Status::ok();
    }

    // External CQ contract (B04 + B04-R2-06 + P1-B1):
    // 1. Host must finish disp.shutdown() before closing/destroying external_cq.
    // 2. If host parks waiting for normal CQ events, external_cq must be created with a wake_fn;
    //    optional_host_wake here only supplements the enqueue_deferred() channel.
    // 3. Dedicated-or-demuxed event contract (P1-B1): drain_once() NEVER dereferences an unknown
    //    ev.user_ctx. Only CoroCqRecord pointers actively registered by this dispatcher's awaiters
    //    are dispatched as coroutine completions. Non-adapter events (including user_ctx == nullptr
    //    or host slc_cq_post / OrderedCommitter::notify_on_done events) are forwarded to
    //    optional_external_event_fn if provided, or safely ignored if nullptr.
    //    When optional_external_event_fn is nullptr, external_cq should be dedicated to this
    //    dispatcher (no pre-existing unconsumed host events, no concurrent host drain).
    [[nodiscard]] Status bind_external(CqRef external_cq,
                                       UserWakeFn optional_host_wake = nullptr,
                                       void* optional_host_wake_ctx = nullptr,
                                       ExternalEventFn optional_external_event_fn = nullptr,
                                       void* optional_external_event_ctx = nullptr) noexcept {
        if (!external_cq.valid()) {
            return Error::invalid_arg;
        }
        if (owned_cq_.valid() || external_cq_.valid()) {
            return Error::busy;
        }
        external_cq_ = external_cq;
        user_wake_fn_ = optional_host_wake;
        user_wake_ctx_ = optional_host_wake_ctx;
        external_event_fn_ = optional_external_event_fn;
        external_event_ctx_ = optional_external_event_ctx;
        has_internal_wake_ = false;
        last_had_more_ = false;
        in_drain_ = false;
        shutdown_done_ = false;
        clear_active_records();
        poke_armed_.store(false, std::memory_order_relaxed);
        wake_epoch_.store(0u, std::memory_order_relaxed);
        deferred_head_.store(nullptr, std::memory_order_relaxed);
        // P1-B4: Open user acquisition LAST with release semantics after all state is initialized.
        state_.store(0u, std::memory_order_release);
        return Status::ok();
    }

    std::size_t drain_once(std::size_t max_events = 64u) noexcept {
        assert(!in_drain_ && "CoroCqDispatcher::drain_once is non-reentrant");
        if (in_drain_) {
            return 0u;
        }
        struct InDrainGuard {
            bool& flag;
            explicit InDrainGuard(bool& f) noexcept : flag(f) {
                flag = true;
                ++detail::tls_cq_drain_depth();
            }
            ~InDrainGuard() noexcept {
                --detail::tls_cq_drain_depth();
                flag = false;
            }
        } drain_guard(in_drain_);

        std::size_t dispatched = 0u;
        const slc_cq_t raw_cq = cq_ref().native_handle();
        if (raw_cq != nullptr) {
            constexpr std::size_t kChunk = 64u;
            slc_cq_event_t buf[kChunk];
            std::size_t remaining = (max_events == 0u) ? kChunk : max_events;
            last_had_more_ = false;
            while (remaining > 0u) {
                const std::size_t batch = (remaining < kChunk) ? remaining : kChunk;
                uint32_t flags = 0u;
                const std::size_t n = slc_cq_drain(raw_cq, buf, batch, &flags);
                last_had_more_ = (flags & SLC_CQ_FLAG_MORE) != 0u;
                for (std::size_t i = 0u; i < n; ++i) {
                    const slc_cq_event_t& ev = buf[i];
                    if (ev.kind == SLC_CQ_EVENT_USER_NODE && ev.user_ctx == &poke_sentinel_) {
                        poke_armed_.store(false, std::memory_order_seq_cst);
                        continue;
                    }
                    // P1-B1 + B3 + R2-B1: Match ev.user_ctx by pointer identity (plus event kind and
                    // bound expected_tag for persistent READY records) against active registered
                    // CoroCqRecord entries WITHOUT dereferencing unknown host pointers.
                    CoroCqRecord* const rec = take_active_cq_record(ev.user_ctx, ev.kind, ev.user_tag);
                    if (rec != nullptr) {
                        if (rec->dispatch_fn != nullptr) {
                            rec->dispatch_fn(rec, &ev);
                            ++dispatched;
                        }
                    } else if (external_event_fn_ != nullptr) {
                        external_event_fn_(external_event_ctx_, &ev);
                    }
                }
                remaining -= n;
                if (n < batch || !last_had_more_) {
                    break;
                }
            }
        }

        // Step 2: Drain deferred_head_ (reverse LIFO to FIFO).
        CoroCqRecord* list = deferred_head_.exchange(nullptr, std::memory_order_seq_cst);
        CoroCqRecord* reversed = nullptr;
        while (list != nullptr) {
            CoroCqRecord* const next = list->next_deferred;
            list->next_deferred = reversed;
            reversed = list;
            list = next;
        }
        while (reversed != nullptr) {
            CoroCqRecord* const rec = reversed;
            reversed = rec->next_deferred;
            rec->next_deferred = nullptr;
            const CoroCqRecord::DispatchFn fn = rec->dispatch_fn;
            if (fn != nullptr) {
                fn(rec, nullptr);
                ++dispatched;
            }
        }
        return dispatched;
    }

    void begin_shutdown() noexcept {
        state_.fetch_or(kClosingBit, std::memory_order_acq_rel);
    }

    // A4 + B04-R2-03/04: 6-way conjunction certifying adapter-layer quiescence (all coroutine
    // adapter users, registration guards, deferred records, poke_node_, and MORE batches drained;
    // final C-level physical close/destroy happens in slc_cq_destroy()).
    // A5: External loops doing stepwise shutdown must NOT park indefinitely while !is_quiesced()
    // without an independent wakeup source (fast-path release_user() emits no CQ/epoch wake).
    [[nodiscard]] bool is_quiesced() const noexcept {
        if (in_drain_) {
            return false;
        }
        const uint64_t s = state_.load(std::memory_order_acquire);
        if ((s & kClosingBit) == 0u || (s & ~kClosingBit) != 0u) {
            return false;
        }
        if (deferred_head_.load(std::memory_order_seq_cst) != nullptr) {
            return false;
        }
        if (poke_armed_.load(std::memory_order_acquire)) {
            return false;
        }
        if (last_had_more_) {
            return false;
        }
        return true;
    }

    [[nodiscard]] Status shutdown() noexcept {
        if (in_drain_) {
            return Error::busy;
        }
        if (shutdown_done_) {
            return Status::ok();
        }
        begin_shutdown();
        for (;;) {
            const std::size_t n = drain_once();
            if (is_quiesced()) {
                break;
            }
            if (n > 0u || has_more_or_deferred()) {
                continue;
            }
            detail::cpu_relax();
        }
        return finalize_shutdown_quiesced();
    }

    [[nodiscard]] Status try_shutdown() noexcept {
        if (in_drain_) {
            return Error::busy;
        }
        if (shutdown_done_) {
            return Status::ok();
        }
        begin_shutdown();
        (void)drain_once();
        if (!is_quiesced()) {
            return Error::busy;
        }
        return finalize_shutdown_quiesced();
    }

    [[nodiscard]] CqRef cq_ref() const noexcept {
        if (owned_cq_.valid()) {
            return owned_cq_.ref();
        }
        return external_cq_;
    }

    [[nodiscard]] bool valid() const noexcept { return cq_ref().valid(); }
    [[nodiscard]] bool has_internal_wake() const noexcept { return has_internal_wake_; }
    [[nodiscard]] bool in_drain() const noexcept { return in_drain_; }

    [[nodiscard]] bool is_closing() const noexcept {
        return (state_.load(std::memory_order_acquire) & kClosingBit) != 0u;
    }

    [[nodiscard]] bool has_more_or_deferred() const noexcept {
        return last_had_more_ || (deferred_head_.load(std::memory_order_seq_cst) != nullptr);
    }

    // Adapter-layer idle check (mirrors is_quiesced() without requiring kClosingBit;
    // calls zero C ABI functions to preserve zero symbol-version creep in <sluice/cxx/coro.hpp>).
    [[nodiscard]] bool is_adapter_idle() const noexcept {
        if (in_drain_) {
            return false;
        }
        const uint64_t s = state_.load(std::memory_order_acquire);
        if ((s & ~kClosingBit) != 0u) {
            return false;
        }
        if (deferred_head_.load(std::memory_order_seq_cst) != nullptr) {
            return false;
        }
        if (poke_armed_.load(std::memory_order_acquire)) {
            return false;
        }
        if (last_had_more_) {
            return false;
        }
        return true;
    }

    [[nodiscard]] bool try_acquire_user() noexcept {
        uint64_t cur = state_.load(std::memory_order_acquire);
        for (;;) {
            if ((cur & kClosingBit) != 0u) {
                return false;
            }
            if (state_.compare_exchange_weak(
                    cur, cur + 1u, std::memory_order_acq_rel, std::memory_order_acquire)) {
                return true;
            }
        }
    }

    // A4: Increment user refcount when caller ALREADY holds an active user ref (even if kClosingBit
    // was set concurrently). Used to keep the CQ alive until C notify_on_* registration returns.
    void add_user_ref_unchecked() noexcept {
        const uint64_t prev = state_.fetch_add(1u, std::memory_order_acq_rel);
        assert((prev & ~kClosingBit) >= 1u && "add_user_ref_unchecked requires existing user ref");
        (void)prev;
    }

    void release_user() noexcept {
        // B04-R2-01 hard redline: state_.fetch_sub(1) MUST be the last memory access to `this`.
        const uint64_t prev = state_.fetch_sub(1u, std::memory_order_acq_rel);
        assert((prev & ~kClosingBit) >= 1u && "CoroCqDispatcher::release_user underflow");
        (void)prev;
    }

    // B04 + B04-R2-01/05 + B07-NR-01 + A9
    void enqueue_deferred(CoroCqRecord* rec) noexcept {
        // Caller already holds an active user ref; add producer-in-flight ref to pin dispatcher.
        state_.fetch_add(1u, std::memory_order_acq_rel);

        CoroCqRecord* head = deferred_head_.load(std::memory_order_relaxed);
        do {
            rec->next_deferred = head;
        } while (!deferred_head_.compare_exchange_weak(
            head, rec, std::memory_order_seq_cst, std::memory_order_relaxed));
        // Hard rule: never touch `rec` after CAS succeeds!

        wake_epoch_.fetch_add(1u, std::memory_order_seq_cst);
        detail::cq_wake_notify_all_u32(wake_epoch_);

        bool fork_poisoned = false;
        if (!poke_armed_.exchange(true, std::memory_order_seq_cst)) {
            const slc_cq_t raw_cq = cq_ref().native_handle();
            if (raw_cq != nullptr) {
                const slc_err_t rc = slc_cq_post(
                    raw_cq, poke_node_.raw(), &poke_sentinel_, 0u, SLC_OK);
                if (rc == SLC_ERR_FORK_POISONED) {
                    // A9: Fork-poisoned child follows immediate-exit contract; do not roll back
                    // poke_armed_ or invoke host wake.
                    fork_poisoned = true;
                } else if (rc != SLC_OK) {
                    // Normal failure: L0 rolled back poke_node_ to kIdle.
                    poke_armed_.store(false, std::memory_order_release);
                }
            } else {
                poke_armed_.store(false, std::memory_order_release);
            }
        }

        if (!fork_poisoned && !has_internal_wake_ && user_wake_fn_ != nullptr) {
            user_wake_fn_(user_wake_ctx_);
        }

        release_user();
    }

private:
    friend struct detail::SyncWaitHelper;
    friend class GateAcquireAwaiter<CoroCqDispatcher*>;
    template <typename>
    friend class TokenPermitAwaiter;
    template <typename, typename, typename>
    friend class LaneRunAwaiter;
    friend class GroupDrainAwaiter;
    template <typename, bool>
    friend class WithGroupAwaiter;
    template <typename, typename>
    friend class SleepAwaiter;
    template <typename, typename, typename>
    friend class WithTimeoutAwaiter;
    friend class CommitterDoneAwaiter;
    friend class CommitterReadyWaitState;
    friend class CommitterReadyAwaiter;
    friend class YieldOnCqAwaiter;

    static constexpr uint64_t    kClosingBit       = uint64_t{1} << 63;
    static constexpr std::size_t kActiveBuckets    = 128u;
    static constexpr std::size_t kActiveLockShards = 8u;
    static constexpr std::size_t kBucketsPerShard  = kActiveBuckets / kActiveLockShards;
    static_assert((kActiveBuckets & (kActiveBuckets - 1u)) == 0u,
                  "kActiveBuckets must be a power of two");
    static_assert((kActiveLockShards & (kActiveLockShards - 1u)) == 0u,
                  "kActiveLockShards must be a power of two");
    static_assert((kActiveBuckets % kActiveLockShards) == 0u,
                  "kActiveBuckets must be divisible by kActiveLockShards");

    struct alignas(64) ActiveLockShard {
        std::atomic_flag lock = ATOMIC_FLAG_INIT;
    };

    static std::size_t active_bucket_index(const void* ptr) noexcept {
        return detail::cq_active_bucket_index(ptr, kActiveBuckets);
    }

    // P1-B1 + P3-M1 + R3-B1 + R2-B1: Intrusive O(1) active-record registry (never called inside L0 callbacks).
    // One-shot records are unlinked on dispatch; persistent records (MANUAL_PULL READY edge) MUST
    // register via register_persistent_cq_record(detail::PersistentCqRecord*) so expected_tag is guaranteed.
    void register_cq_record(CoroCqRecord* rec) noexcept {
        register_cq_record_impl(rec, false);
    }

    void register_persistent_cq_record(detail::PersistentCqRecord* rec) noexcept {
        register_cq_record_impl(rec, true);
    }

    void register_cq_record_impl(CoroCqRecord* rec, bool persistent) noexcept {
        if (rec == nullptr) {
            return;
        }
        const std::size_t b = active_bucket_index(rec);
        detail::SpinLockGuard lk(active_locks_[b / kBucketsPerShard].lock);
        assert(!rec->is_active_registered() && "CoroCqRecord registered twice");
        CoroCqRecord* const old_head = active_buckets_[b];
        rec->prev_active = nullptr;
        rec->set_next_active(old_head, persistent);
        if (old_head != nullptr) {
            old_head->prev_active = rec;
        }
        active_buckets_[b] = rec;
    }

    void unregister_cq_record(CoroCqRecord* rec) noexcept {
        if (rec == nullptr) {
            return;
        }
        const std::size_t b = active_bucket_index(rec);
        detail::SpinLockGuard lk(active_locks_[b / kBucketsPerShard].lock);
        if (!rec->is_active_registered()) {
            return;
        }
        CoroCqRecord* const prev = rec->prev_active;
        CoroCqRecord* const next = rec->next_active_ptr();
        if (prev != nullptr) {
            prev->set_next_active(next, prev->is_persistent_registered());
        } else {
            assert(active_buckets_[b] == rec && "CoroCqRecord bucket head mismatch");
            active_buckets_[b] = next;
        }
        if (next != nullptr) {
            next->prev_active = prev;
        }
        rec->mark_unregistered();
    }

    void clear_active_records() noexcept {
        for (std::size_t s = 0u; s < kActiveLockShards; ++s) {
            detail::SpinLockGuard lk(active_locks_[s].lock);
            const std::size_t base = s * kBucketsPerShard;
            for (std::size_t j = 0u; j < kBucketsPerShard; ++j) {
                assert(active_buckets_[base + j] == nullptr &&
                       "CoroCqDispatcher active_buckets_ must be empty before clear_active_records");
                active_buckets_[base + j] = nullptr;
            }
        }
    }

    CoroCqRecord* take_active_cq_record(void* raw_ctx, uint32_t event_kind, uint64_t event_tag) noexcept {
        if (raw_ctx == nullptr) {
            return nullptr;
        }
        const std::size_t b = active_bucket_index(raw_ctx);
        detail::SpinLockGuard lk(active_locks_[b / kBucketsPerShard].lock);
        CoroCqRecord* cur = active_buckets_[b];
        while (cur != nullptr) {
            CoroCqRecord* const next = cur->next_active_ptr();
            if (static_cast<void*>(cur) == raw_ctx) {
                if (cur->is_persistent_registered()) {
                    // B3 + R2-B1: Persistent records belong exclusively to SLC_CQ_EVENT_COMMITTER_READY
                    // AND must match the bound expected_tag. If a host shares the CQ and posts a
                    // USER_NODE or a second committer's READY event carrying the same user_ctx address
                    // with a different user_tag, keep the persistent record registered and fall through
                    // to external_event_fn_.
                    if (event_kind != SLC_CQ_EVENT_COMMITTER_READY ||
                        static_cast<const detail::PersistentCqRecord*>(cur)->expected_tag != event_tag) {
                        return nullptr;
                    }
                    return cur;
                }
                CoroCqRecord* const prev = cur->prev_active;
                if (prev != nullptr) {
                    prev->set_next_active(next, prev->is_persistent_registered());
                } else {
                    active_buckets_[b] = next;
                }
                if (next != nullptr) {
                    next->prev_active = prev;
                }
                cur->mark_unregistered();
                return cur;
            }
            cur = next;
        }
        return nullptr;
    }

    Status finalize_shutdown_quiesced() noexcept {
        if (owned_cq_.valid()) {
            const Status close_st = owned_cq_.close();
            if (!close_st && close_st.error() != Error::fork_poisoned) {
                return close_st;
            }
            (void)drain_once();
            const Status destroy_st = owned_cq_.destroy();
            if (!destroy_st) {
                return destroy_st;
            }
        } else {
            external_cq_ = CqRef{};
        }
        external_event_fn_ = nullptr;
        external_event_ctx_ = nullptr;
        clear_active_records();
        shutdown_done_ = true;
        return Status::ok();
    }

    static void wake_trampoline(void* ctx) noexcept {
        auto* self = static_cast<CoroCqDispatcher*>(ctx);
        self->wake_epoch_.fetch_add(1u, std::memory_order_seq_cst);
        detail::cq_wake_notify_all_u32(self->wake_epoch_);
        if (self->user_wake_fn_ != nullptr) {
            self->user_wake_fn_(self->user_wake_ctx_);
        }
    }

    CompletionQueue            owned_cq_{};
    CqRef                      external_cq_{};
    UserWakeFn                 user_wake_fn_ = nullptr;
    void*                      user_wake_ctx_ = nullptr;
    ExternalEventFn            external_event_fn_ = nullptr;
    void*                      external_event_ctx_ = nullptr;
    CqNode                     poke_node_{};
    unsigned char              poke_sentinel_ = 0u;
    bool                       has_internal_wake_ = false;
    bool                       last_had_more_ = false;
    bool                       in_drain_ = false;
    bool                       shutdown_done_ = false;
    std::atomic<bool>          poke_armed_{false};
    std::atomic<uint32_t>      wake_epoch_{0u};
    // P1-B4: Default-constructed dispatcher starts closed/uninitialized so try_acquire_user()
    // cannot succeed before init() or bind_external() completes.
    std::atomic<uint64_t>      state_{kClosingBit};
    std::atomic<CoroCqRecord*> deferred_head_{nullptr};
    ActiveLockShard            active_locks_[kActiveLockShards]{};
    alignas(64) CoroCqRecord*  active_buckets_[kActiveBuckets]{};
};
#if defined(_MSC_VER)
#  pragma warning(pop)
#endif

namespace detail {

class CoroCqUsageGuard {
public:
    CoroCqUsageGuard() noexcept = default;
    CoroCqUsageGuard(const CoroCqUsageGuard&) = delete;
    CoroCqUsageGuard& operator=(const CoroCqUsageGuard&) = delete;

    CoroCqUsageGuard(CoroCqUsageGuard&& other) noexcept
        : disp_(std::exchange(other.disp_, nullptr)) {}

    CoroCqUsageGuard& operator=(CoroCqUsageGuard&& other) noexcept {
        if (this != &other) {
            release();
            disp_ = std::exchange(other.disp_, nullptr);
        }
        return *this;
    }

    ~CoroCqUsageGuard() noexcept { release(); }

    [[nodiscard]] bool try_acquire(CoroCqDispatcher* disp) noexcept {
        release();
        if (disp != nullptr && disp->try_acquire_user()) {
            disp_ = disp;
            return true;
        }
        return false;
    }

    // A4: Take an additional guard when caller already holds an active user ref.
    // Increment new target BEFORE releasing previous target so refcount never drops to 0.
    void acquire_additional_unchecked(CoroCqDispatcher* disp) noexcept {
        if (disp != nullptr) {
            disp->add_user_ref_unchecked();
        }
        CoroCqDispatcher* const old = std::exchange(disp_, disp);
        if (old != nullptr) {
            old->release_user();
        }
    }

    void release() noexcept {
        if (disp_ != nullptr) {
            CoroCqDispatcher* const d = std::exchange(disp_, nullptr);
            d->release_user();
        }
    }

    [[nodiscard]] bool active() const noexcept { return disp_ != nullptr; }

private:
    CoroCqDispatcher* disp_ = nullptr;
};

static_assert(sizeof(CoroCqUsageGuard) == sizeof(void*),
              "CoroCqUsageGuard must be pointer-sized");

// ============================================================================
// 6. Zero-Heavy-Header sync_wait (B02 + B05 + M06 + M06-R2-01 + A6 + SLUICE_1.5)
// ============================================================================

// Program-wide opt-in macro for default coro::sync_wait() overloads (default 0 preserves
// zero @SLUICE_1.5 symbol-version creep even under -O0 -fno-inline!).
// ODR CONTRACT (D-M13): SLUICE_CXX_SYNC_WAIT_USE_V15_CONTEXT MUST have the exact same value
// (0 or 1) across ALL translation units linked into a program. For per-callsite / per-TU
// opt-in without changing this macro, call coro::sync_wait_checked(...) directly.
#ifndef SLUICE_CXX_SYNC_WAIT_USE_V15_CONTEXT
#  define SLUICE_CXX_SYNC_WAIT_USE_V15_CONTEXT 0
#endif

// Legacy SLUICE_1.0-only context check (imported by default sync_wait when macro == 0).
// P1-B5: Rejects reentrant sync_wait from ANY active CoroCqDispatcher::drain_once() stack on
// this thread (covering all sync_wait overloads, with or without an explicit dispatcher arg),
// and checks slc_engine_in_worker_thread(eng_or_null) when an Engine handle is supplied.
[[nodiscard]] inline Status check_sync_wait_context(slc_engine_t eng_or_null) noexcept {
    if (in_any_cq_drain_on_this_thread()) {
        return Error::would_deadlock;
    }
    if (eng_or_null != nullptr && slc_engine_in_worker_thread(eng_or_null)) {
        return Error::would_deadlock;
    }
    return Status::ok();
}

// Explicit SLUICE_1.5 universal context check (instantiated ONLY when UseV15Check == true).
[[nodiscard]] inline Status check_sync_wait_context_v15() noexcept {
    if (in_any_cq_drain_on_this_thread()) {
        return Error::would_deadlock;
    }
    const uint32_t f = slc_thread_context_flags(); // @SLUICE_1.5
    if ((f & (SLC_THREAD_CTX_IN_WORKER | SLC_THREAD_CTX_IN_CALLBACK | SLC_THREAD_CTX_IN_TIMER)) != 0u) {
        return Error::would_deadlock;
    }
    return Status::ok();
}

// R3-M8: Compile-time dispatch via `if constexpr` guarantees that UseV15Check == false NEVER
// ODR-uses `check_sync_wait_context_v15()` / `slc_thread_context_flags@SLUICE_1.5` even at -O0 -fno-inline!
template <bool UseV15Check>
[[nodiscard]] inline Status check_sync_wait_context_dispatch(slc_engine_t eng_or_null) noexcept {
    if constexpr (UseV15Check) {
        (void)eng_or_null;
        return check_sync_wait_context_v15();
    } else {
        return check_sync_wait_context(eng_or_null);
    }
}

struct SyncWaitHelper {
    template <typename T, bool UseV15Check = (SLUICE_CXX_SYNC_WAIT_USE_V15_CONTEXT != 0)>
    static T run_impl(slc_engine_t eng_or_null, Task<T>&& task, CoroCqDispatcher* disp_or_null) noexcept(
        std::is_void_v<T> || std::is_nothrow_move_constructible_v<T>) {
        if (!check_sync_wait_context_dispatch<UseV15Check>(eng_or_null)) {
            return return_coro_lib_error<T>("sync_wait", Error::would_deadlock);
        }
        if (disp_or_null != nullptr) {
            // A6: Reject reentrant sync_wait from inside drain_once() consumer stack.
            if (disp_or_null->in_drain()) {
                return return_coro_lib_error<T>("sync_wait::reentrant_cq_drain",
                                                Error::would_deadlock);
            }
            if (!disp_or_null->valid() || !disp_or_null->has_internal_wake()) {
                return return_coro_lib_error<T>("sync_wait", Error::invalid_arg);
            }
        }
        // P3-03: Clear both oom_ and handle_ consistently with operator co_await() &&.
        const bool was_oom = TaskAccess::take_alloc_failed(task);
        auto h = TaskAccess::release_handle(task);
        if (was_oom) {
            return return_coro_lib_error<T>("sync_wait::oom", Error::no_mem);
        }
        if (h == nullptr) {
            return return_coro_lib_error<T>("sync_wait", Error::invalid_arg);
        }
        ScopedCoroDestroy guard(h);

        SyncWaitSignal sig{};
        sig.wake_epoch = (disp_or_null != nullptr) ? &disp_or_null->wake_epoch_ : nullptr;
        h.promise().bind_sync_wait(&sig);
        h.resume();

        if (disp_or_null == nullptr) {
            while (sig.done.load(std::memory_order_acquire) == 0u) {
#if SLUICE_CXX_HAS_ATOMIC_WAIT
                sig.done.wait(0u, std::memory_order_acquire);
#else
                cpu_relax();
#endif
            }
        } else {
            while (sig.done.load(std::memory_order_acquire) == 0u) {
                const uint32_t epoch = disp_or_null->wake_epoch_.load(std::memory_order_seq_cst);
                const std::size_t n = disp_or_null->drain_once();
                if (sig.done.load(std::memory_order_seq_cst) != 0u) {
                    break;
                }
                if (n == 0u && !disp_or_null->has_more_or_deferred()) {
#if SLUICE_CXX_HAS_LOCKFREE_WAKE_NOTIFY
                    disp_or_null->wake_epoch_.wait(epoch, std::memory_order_seq_cst);
#else
                    if (disp_or_null->wake_epoch_.load(std::memory_order_seq_cst) == epoch) {
                        cpu_relax();
                    }
#endif
                }
            }
        }

        // B02: Wait for notifier to retire before popping `sig` and destroying root frame.
        while (sig.notifier_retired.load(std::memory_order_acquire) == 0u) {
            cpu_relax();
        }

        if constexpr (std::is_void_v<T>) {
            return;
        } else {
            return h.promise().take_result();
        }
    }

    template <typename T>
    static T run(slc_engine_t eng_or_null, Task<T>&& task, CoroCqDispatcher* disp_or_null) noexcept(
        std::is_void_v<T> || std::is_nothrow_move_constructible_v<T>) {
        return run_impl<T, (SLUICE_CXX_SYNC_WAIT_USE_V15_CONTEXT != 0)>(
            eng_or_null, std::move(task), disp_or_null);
    }

    static std::atomic<uint32_t>* wake_epoch_ptr(CoroCqDispatcher* disp) noexcept {
        return (disp != nullptr) ? &disp->wake_epoch_ : nullptr;
    }
};

} // namespace detail

// Default 4 sync_wait(Task<T>&&, ...) overloads: 0 @SLUICE_1.5 creep when macro == 0 (even -O0 -fno-inline).
template <typename T>
[[nodiscard]] inline T sync_wait(Task<T>&& task) noexcept(
    std::is_void_v<T> || std::is_nothrow_move_constructible_v<T>) {
    return detail::SyncWaitHelper::run_impl<T, (SLUICE_CXX_SYNC_WAIT_USE_V15_CONTEXT != 0)>(
        nullptr, std::move(task), nullptr);
}

template <typename T>
[[nodiscard]] inline T sync_wait(Engine& eng, Task<T>&& task) noexcept(
    std::is_void_v<T> || std::is_nothrow_move_constructible_v<T>) {
    return detail::SyncWaitHelper::run_impl<T, (SLUICE_CXX_SYNC_WAIT_USE_V15_CONTEXT != 0)>(
        eng.native_handle(), std::move(task), nullptr);
}

template <typename T>
[[nodiscard]] inline T sync_wait(Task<T>&& task, CoroCqDispatcher& disp) noexcept(
    std::is_void_v<T> || std::is_nothrow_move_constructible_v<T>) {
    return detail::SyncWaitHelper::run_impl<T, (SLUICE_CXX_SYNC_WAIT_USE_V15_CONTEXT != 0)>(
        nullptr, std::move(task), &disp);
}

template <typename T>
[[nodiscard]] inline T sync_wait(Engine& eng, Task<T>&& task, CoroCqDispatcher& disp) noexcept(
    std::is_void_v<T> || std::is_nothrow_move_constructible_v<T>) {
    return detail::SyncWaitHelper::run_impl<T, (SLUICE_CXX_SYNC_WAIT_USE_V15_CONTEXT != 0)>(
        eng.native_handle(), std::move(task), &disp);
}

// Explicit SLUICE_1.5 4 sync_wait_checked(Task<T>&&, ...) overloads: always checks slc_thread_context_flags().
template <typename T>
[[nodiscard]] inline T sync_wait_checked(Task<T>&& task) noexcept(
    std::is_void_v<T> || std::is_nothrow_move_constructible_v<T>) {
    return detail::SyncWaitHelper::run_impl<T, true>(nullptr, std::move(task), nullptr);
}

template <typename T>
[[nodiscard]] inline T sync_wait_checked(Engine& eng, Task<T>&& task) noexcept(
    std::is_void_v<T> || std::is_nothrow_move_constructible_v<T>) {
    return detail::SyncWaitHelper::run_impl<T, true>(eng.native_handle(), std::move(task), nullptr);
}

template <typename T>
[[nodiscard]] inline T sync_wait_checked(Task<T>&& task, CoroCqDispatcher& disp) noexcept(
    std::is_void_v<T> || std::is_nothrow_move_constructible_v<T>) {
    return detail::SyncWaitHelper::run_impl<T, true>(nullptr, std::move(task), &disp);
}

template <typename T>
[[nodiscard]] inline T sync_wait_checked(Engine& eng, Task<T>&& task, CoroCqDispatcher& disp) noexcept(
    std::is_void_v<T> || std::is_nothrow_move_constructible_v<T>) {
    return detail::SyncWaitHelper::run_impl<T, true>(eng.native_handle(), std::move(task), &disp);
}


} // namespace coro
} // namespace cxx
} // namespace sluice

#endif // SLUICE_CXX_CORO_SCHEDULERS_HPP
