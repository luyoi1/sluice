#ifndef SLUICE_EXECUTION_CQ_DISPATCHER_HPP
#define SLUICE_EXECUTION_CQ_DISPATCHER_HPP

// Sluice P2300 Standalone Zero-Alloc ExecutionCqDispatcher (Zero <coroutine>).

#include <atomic>
#include <cassert>
#include <cstddef>
#include <cstdint>
#include <utility>

#include <sluice/cxx/cq.hpp>
#include <sluice/execution/core.hpp>

namespace sluice {
namespace execution {

using ::sluice::cxx::CompletionQueue;
using ::sluice::cxx::CqConfig;
using ::sluice::cxx::CqNode;

// ============================================================================
// 4. Standalone Zero-Alloc ExecutionCqDispatcher (Zero <coroutine>)
// ============================================================================

struct ExecCqRecord {
    using DispatchFn = void (*)(ExecCqRecord* self, const slc_cq_event_t* ev_or_null) noexcept;
    static constexpr std::uintptr_t kUnregisteredTag = 1u;

    DispatchFn    dispatch_fn   = nullptr;
    ExecCqRecord* next_deferred = nullptr;
    ExecCqRecord* next_active   = reinterpret_cast<ExecCqRecord*>(kUnregisteredTag);
    ExecCqRecord* prev_active   = nullptr;

    [[nodiscard]] bool is_active_registered() const noexcept {
        return reinterpret_cast<std::uintptr_t>(next_active) != kUnregisteredTag;
    }
    void set_next_active(ExecCqRecord* next) noexcept {
        next_active = next;
    }
    void mark_unregistered() noexcept {
        next_active = reinterpret_cast<ExecCqRecord*>(kUnregisteredTag);
        prev_active = nullptr;
    }
};

static_assert(sizeof(ExecCqRecord) == 32u || sizeof(void*) != 8u,
              "ExecCqRecord must be 32B on 64-bit platforms");
static_assert(alignof(ExecCqRecord) >= 4u,
              "ExecCqRecord alignment must be at least 4B");

namespace detail {

[[nodiscard]] inline std::size_t exec_active_bucket_index(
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
struct OwnedExecCqRecord : ExecCqRecord {
    Owner* owner = nullptr;
};

inline uint32_t& tls_exec_cq_drain_depth() noexcept {
    thread_local uint32_t depth = 0u;
    return depth;
}

} // namespace detail

// Footprint note: ExecutionCqDispatcher uses alignas(64) for its sharded active-record lock/bucket
// table (16 lock shards x 16 buckets = 256 buckets; sizeof ~3200B, alignof == 64 on 64-bit) to
// eliminate false sharing without dynamic heap allocation. Callers embedding a dispatcher in a
// custom arena should account for sizeof/alignof(64).
#if defined(_MSC_VER)
#  pragma warning(push)
#  pragma warning(disable : 4324)
#endif
class ExecutionCqDispatcher {
public:
    using UserWakeFn      = void (*)(void* ctx) noexcept;
    using ExternalEventFn = void (*)(const slc_cq_event_t& ev, void* ctx) noexcept;

    ExecutionCqDispatcher() noexcept = default;
    ExecutionCqDispatcher(const ExecutionCqDispatcher&) = delete;
    ExecutionCqDispatcher& operator=(const ExecutionCqDispatcher&) = delete;
    ExecutionCqDispatcher(ExecutionCqDispatcher&&) = delete;
    ExecutionCqDispatcher& operator=(ExecutionCqDispatcher&&) = delete;

    ~ExecutionCqDispatcher() noexcept {
        if (!shutdown_done_ && (owned_cq_.valid() || external_cq_.valid())) {
            (void)shutdown();
        }
    }

    [[nodiscard]] static constexpr bool has_lockfree_wake_notify() noexcept {
        return SLUICE_EXEC_HAS_LOCKFREE_WAKE_NOTIFY != 0;
    }

    [[nodiscard]] Status init(UserWakeFn optional_user_wake = nullptr,
                              void* wake_ctx = nullptr) noexcept {
        if (owned_cq_.valid() || external_cq_.valid()) {
            return Status(Error::busy);
        }
        user_wake_fn_ = optional_user_wake;
        user_wake_ctx_ = wake_ctx;
        CqConfig cfg{};
        cfg.wake_fn = &ExecutionCqDispatcher::wake_trampoline;
        cfg.wake_ctx = this;
        auto cq_exp = CompletionQueue::create(cfg);
        if (!cq_exp.has_value()) {
            return Status(cq_exp.error());
        }
        owned_cq_ = std::move(*cq_exp);
        has_internal_wake_ = true;
        shutdown_done_ = false;
        state_.store(0u, std::memory_order_release);
        return Status::ok();
    }

    [[nodiscard]] Status bind_external(CqRef ext_cq,
                                       UserWakeFn optional_user_wake = nullptr,
                                       void* wake_ctx = nullptr,
                                       ExternalEventFn ext_event_fn = nullptr,
                                       void* ext_event_ctx = nullptr) noexcept {
        if (owned_cq_.valid() || external_cq_.valid()) {
            return Status(Error::busy);
        }
        if (!ext_cq.valid()) {
            return Status(Error::invalid_arg);
        }
        external_cq_ = ext_cq;
        user_wake_fn_ = optional_user_wake;
        user_wake_ctx_ = wake_ctx;
        external_event_fn_ = ext_event_fn;
        external_event_ctx_ = ext_event_ctx;
        has_internal_wake_ = false;
        shutdown_done_ = false;
        state_.store(0u, std::memory_order_release);
        return Status::ok();
    }

    [[nodiscard]] Expected<std::size_t, Error> drain_once(std::size_t max_events = 64u) noexcept {
        if (in_drain_) {
            return Error::would_deadlock;
        }
        if (!valid()) {
            return Error::invalid_arg;
        }

        struct DrainDepthGuard {
            bool& flag;
            uint32_t& tls_depth;
            DrainDepthGuard(bool& f, uint32_t& d) noexcept : flag(f), tls_depth(d) {
                flag = true;
                ++tls_depth;
            }
            ~DrainDepthGuard() noexcept {
                --tls_depth;
                flag = false;
            }
        } guard(in_drain_, detail::tls_exec_cq_drain_depth());

        std::size_t dispatched = 0u;

        // 1. Drain deferred records pushed from Worker/Callback/Cancel threads.
        ExecCqRecord* list = deferred_head_.exchange(nullptr, std::memory_order_acq_rel);
        ExecCqRecord* rev = nullptr;
        while (list != nullptr) {
            ExecCqRecord* next = list->next_deferred;
            list->next_deferred = rev;
            rev = list;
            list = next;
        }
        while (rev != nullptr) {
            ExecCqRecord* cur = rev;
            rev = cur->next_deferred;
            cur->next_deferred = nullptr;
            if (cur->dispatch_fn != nullptr) {
                cur->dispatch_fn(cur, nullptr);
                ++dispatched;
            }
        }

        // 2. Drain underlying Sluice CompletionQueue events.
        constexpr std::size_t kBatch = 32u;
        slc_cq_event_t evs[kBatch]{};
        const std::size_t budget = (max_events == 0u) ? 1u : max_events;
        bool has_more = false;
        std::size_t pulled = 0u;

        while (pulled < budget) {
            const std::size_t want = (budget - pulled < kBatch) ? (budget - pulled) : kBatch;
            uint32_t out_flags = 0u;
            const std::size_t got = slc_cq_drain(
                cq_ref().native_handle(), evs, want, &out_flags);
            has_more = (out_flags & SLC_CQ_FLAG_MORE) != 0u;
            for (std::size_t i = 0u; i < got; ++i) {
                const slc_cq_event_t& ev = evs[i];
                if (ev.user_ctx == &poke_sentinel_) {
                    poke_armed_.store(false, std::memory_order_release);
                    continue;
                }
                ExecCqRecord* rec = take_active_cq_record(ev.user_ctx);
                if (rec != nullptr && rec->dispatch_fn != nullptr) {
                    rec->dispatch_fn(rec, &ev);
                    ++dispatched;
                } else if (external_event_fn_ != nullptr) {
                    external_event_fn_(ev, external_event_ctx_);
                    ++dispatched;
                }
            }
            pulled += got;
            if (got == 0u || !has_more) {
                break;
            }
        }

        last_had_more_ = has_more;
        return dispatched;
    }

    [[nodiscard]] Status shutdown() noexcept {
        if (shutdown_done_) {
            return Status::ok();
        }
        const uint32_t ctx_flags = slc_thread_context_flags();
        constexpr uint32_t kForbidden =
            SLC_THREAD_CTX_IN_WORKER | SLC_THREAD_CTX_IN_CALLBACK | SLC_THREAD_CTX_IN_TIMER;
        if ((ctx_flags & kForbidden) != 0u || in_drain_) {
            return Status(Error::would_deadlock);
        }

        state_.fetch_or(kClosingBit, std::memory_order_acq_rel);
        while ((state_.load(std::memory_order_acquire) & ~kClosingBit) != 0u) {
            (void)drain_once();
            detail::cpu_relax();
        }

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

    [[nodiscard]] CqRef cq_ref() const noexcept {
        return owned_cq_.valid() ? owned_cq_.ref() : external_cq_;
    }

    [[nodiscard]] bool valid() const noexcept { return cq_ref().valid(); }
    [[nodiscard]] bool in_drain() const noexcept { return in_drain_; }
    [[nodiscard]] bool is_closing() const noexcept {
        return (state_.load(std::memory_order_acquire) & kClosingBit) != 0u;
    }
    [[nodiscard]] std::atomic<uint32_t>& wake_epoch() noexcept { return wake_epoch_; }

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

    void add_user_ref_unchecked() noexcept {
        const uint64_t prev = state_.fetch_add(1u, std::memory_order_acq_rel);
        assert((prev & ~kClosingBit) >= 1u);
        (void)prev;
    }

    void release_user() noexcept {
        const uint64_t prev = state_.fetch_sub(1u, std::memory_order_acq_rel);
        assert((prev & ~kClosingBit) >= 1u);
        (void)prev;
    }

    void register_cq_record(ExecCqRecord* rec) noexcept {
        if (rec == nullptr) {
            return;
        }
        const std::size_t b = active_bucket_index(rec);
        detail::SpinLockGuard lk(active_locks_[b / kBucketsPerShard].lock);
        assert(!rec->is_active_registered() && "ExecCqRecord registered twice");
        ExecCqRecord* const old_head = active_buckets_[b];
        rec->prev_active = nullptr;
        rec->set_next_active(old_head);
        if (old_head != nullptr) {
            old_head->prev_active = rec;
        }
        active_buckets_[b] = rec;
    }

    void unregister_cq_record(ExecCqRecord* rec) noexcept {
        if (rec == nullptr) {
            return;
        }
        const std::size_t b = active_bucket_index(rec);
        detail::SpinLockGuard lk(active_locks_[b / kBucketsPerShard].lock);
        if (!rec->is_active_registered()) {
            return;
        }
        ExecCqRecord* const prev = rec->prev_active;
        ExecCqRecord* const next = rec->next_active;
        if (prev != nullptr) {
            prev->set_next_active(next);
        } else {
            assert(active_buckets_[b] == rec && "ExecCqRecord bucket head mismatch");
            active_buckets_[b] = next;
        }
        if (next != nullptr) {
            next->prev_active = prev;
        }
        rec->mark_unregistered();
    }

    void enqueue_deferred(ExecCqRecord* rec) noexcept {
        state_.fetch_add(1u, std::memory_order_acq_rel);
        ExecCqRecord* head = deferred_head_.load(std::memory_order_relaxed);
        do {
            rec->next_deferred = head;
        } while (!deferred_head_.compare_exchange_weak(
            head, rec, std::memory_order_seq_cst, std::memory_order_relaxed));

        wake_epoch_.fetch_add(1u, std::memory_order_seq_cst);
        detail::wake_notify_all_u32(wake_epoch_);

        bool fork_poisoned = false;
        if (!poke_armed_.exchange(true, std::memory_order_seq_cst)) {
            const slc_cq_t raw_cq = cq_ref().native_handle();
            if (raw_cq != nullptr) {
                const slc_err_t rc = slc_cq_post(
                    raw_cq, poke_node_.raw(), &poke_sentinel_, 0u, SLC_OK);
                if (rc == SLC_ERR_FORK_POISONED) {
                    fork_poisoned = true;
                } else if (rc != SLC_OK) {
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
    static constexpr uint64_t    kClosingBit       = uint64_t{1} << 63;
    static constexpr std::size_t kActiveBuckets    = 256u;
    static constexpr std::size_t kActiveLockShards = 16u;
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
        return detail::exec_active_bucket_index(ptr, kActiveBuckets);
    }

    ExecCqRecord* take_active_cq_record(void* raw_ctx) noexcept {
        if (raw_ctx == nullptr) {
            return nullptr;
        }
        const std::size_t b = active_bucket_index(raw_ctx);
        detail::SpinLockGuard lk(active_locks_[b / kBucketsPerShard].lock);
        ExecCqRecord* cur = active_buckets_[b];
        while (cur != nullptr) {
            ExecCqRecord* const next = cur->next_active;
            if (static_cast<void*>(cur) == raw_ctx) {
                ExecCqRecord* const prev = cur->prev_active;
                if (prev != nullptr) {
                    prev->set_next_active(next);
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

    void clear_active_records() noexcept {
        for (std::size_t s = 0u; s < kActiveLockShards; ++s) {
            detail::SpinLockGuard lk(active_locks_[s].lock);
            const std::size_t base = s * kBucketsPerShard;
            for (std::size_t j = 0u; j < kBucketsPerShard; ++j) {
                assert(active_buckets_[base + j] == nullptr);
                active_buckets_[base + j] = nullptr;
            }
        }
    }

    static void wake_trampoline(void* ctx) noexcept {
        auto* self = static_cast<ExecutionCqDispatcher*>(ctx);
        self->wake_epoch_.fetch_add(1u, std::memory_order_seq_cst);
        detail::wake_notify_all_u32(self->wake_epoch_);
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
    std::atomic<uint64_t>      state_{kClosingBit};
    std::atomic<ExecCqRecord*> deferred_head_{nullptr};
    ActiveLockShard            active_locks_[kActiveLockShards]{};
    alignas(64) ExecCqRecord*  active_buckets_[kActiveBuckets]{};
};
#if defined(_MSC_VER)
#  pragma warning(pop)
#endif

namespace detail {

class ExecCqUsageGuard {
public:
    ExecCqUsageGuard() noexcept = default;
    ExecCqUsageGuard(const ExecCqUsageGuard&) = delete;
    ExecCqUsageGuard& operator=(const ExecCqUsageGuard&) = delete;
    ExecCqUsageGuard(ExecCqUsageGuard&& other) noexcept
        : disp_(std::exchange(other.disp_, nullptr)) {}
    ExecCqUsageGuard& operator=(ExecCqUsageGuard&& other) noexcept {
        if (this != &other) {
            release();
            disp_ = std::exchange(other.disp_, nullptr);
        }
        return *this;
    }
    ~ExecCqUsageGuard() noexcept { release(); }

    [[nodiscard]] bool try_acquire(ExecutionCqDispatcher* disp) noexcept {
        release();
        if (disp != nullptr && disp->try_acquire_user()) {
            disp_ = disp;
            return true;
        }
        return false;
    }

    void acquire_additional_unchecked(ExecutionCqDispatcher* disp) noexcept {
        if (disp != nullptr) {
            disp->add_user_ref_unchecked();
        }
        ExecutionCqDispatcher* const old = std::exchange(disp_, disp);
        if (old != nullptr) {
            old->release_user();
        }
    }

    void release() noexcept {
        if (disp_ != nullptr) {
            ExecutionCqDispatcher* const d = std::exchange(disp_, nullptr);
            d->release_user();
        }
    }

private:
    ExecutionCqDispatcher* disp_ = nullptr;
};

} // namespace detail


} // namespace execution
} // namespace sluice

#endif // SLUICE_EXECUTION_CQ_DISPATCHER_HPP
