#ifndef SLUICE_CORO_EXT_DETAIL_HPP
#define SLUICE_CORO_EXT_DETAIL_HPP

#include <atomic>
#include <cassert>
#include <coroutine>
#include <cstddef>
#include <cstdint>
#include <memory>
#include <new>
#include <type_traits>
#include <utility>

#include <sluice/cxx/coro.hpp>

namespace sluice {
namespace coro_ext {

// Tag indicating resume target should be inherited from CoroEnv
// (prefers CoroEnv::cq_disp when non-null, else CoroEnv::engine_sched).
struct EnvResumeTarget {};

// Return status for SelectBranchTraits<Branch>::arm().
enum class SelectArmStatus : uint8_t {
    armed         = 0u, // Live in backend; MUST eventually invoke ctx.notify_won/lost OR be cancelled
    completed_won = 1u, // Won synchronously inside arm(); backend NOT armed (no unit kept)
    aborted_lost  = 2u, // Another branch already won winner_; backend NOT armed (no unit kept)
};

namespace detail {

inline void cpu_relax() noexcept {
#if (defined(__GNUC__) || defined(__clang__)) && (defined(__x86_64__) || defined(__i386__))
    __builtin_ia32_pause();
#elif (defined(__GNUC__) || defined(__clang__)) && (defined(__aarch64__) || defined(__arm__))
    asm volatile("yield" ::: "memory");
#else
    std::atomic_signal_fence(std::memory_order_seq_cst);
#endif
}

class SpinLockGuard {
public:
    explicit SpinLockGuard(std::atomic_flag& flag) noexcept : flag_(flag) {
        while (flag_.test_and_set(std::memory_order_acquire)) {
            cpu_relax();
        }
    }
    SpinLockGuard(const SpinLockGuard&) = delete;
    SpinLockGuard& operator=(const SpinLockGuard&) = delete;
    ~SpinLockGuard() noexcept {
        flag_.clear(std::memory_order_release);
    }

private:
    std::atomic_flag& flag_;
};

// Per-thread shared-read nesting depth for RwSpinLock.
// WatchReadGuard and RwReadLockGuard are non-movable and never held across
// co_await suspension points, so lock_shared/unlock_shared always pair on the
// same thread. Allowing already-active readers to bypass pending_writers_
// prevents same-thread nested borrow()/get() from deadlocking against a waiting writer.
// Keep non-inlined so per-TU C++20 coroutine optimizations (notably MSVC) do not
// hoist or cache the thread_local address in a coroutine frame across co_await
// thread migrations (note: whole-program LTO/IPO builds may still require care).
#if defined(_MSC_VER)
__declspec(noinline)
#elif defined(__GNUC__) || defined(__clang__)
__attribute__((noinline))
#endif
inline uint32_t& rw_spinlock_tls_read_depth() noexcept {
    thread_local uint32_t depth = 0u;
    return depth;
}

// Writer-preferring RW spinlock (TSan-clean release/acquire on state_).
class RwSpinLock {
    static constexpr uint32_t kWriterActive = 0x80000000u;
    static constexpr uint32_t kReaderMask   = 0x7FFFFFFFu;

public:
    constexpr RwSpinLock() noexcept = default;
    RwSpinLock(const RwSpinLock&) = delete;
    RwSpinLock& operator=(const RwSpinLock&) = delete;

    void lock_shared() noexcept {
        uint32_t& tls_depth = rw_spinlock_tls_read_depth();
        const bool is_nested = (tls_depth > 0u);
        for (;;) {
            if (is_nested || pending_writers_.load(std::memory_order_acquire) == 0u) {
                uint32_t s = state_.load(std::memory_order_relaxed);
                if ((s & kWriterActive) == 0u && s < kReaderMask) {
                    if (state_.compare_exchange_weak(
                            s, s + 1u, std::memory_order_acquire, std::memory_order_relaxed)) {
                        ++tls_depth;
                        return;
                    }
                    continue;
                }
            }
            cpu_relax();
        }
    }

    void unlock_shared() noexcept {
        uint32_t& tls_depth = rw_spinlock_tls_read_depth();
        assert(tls_depth > 0u && "RwSpinLock::unlock_shared without matching lock_shared on thread");
        --tls_depth;
        state_.fetch_sub(1u, std::memory_order_release);
    }

    void lock_exclusive() noexcept {
        pending_writers_.fetch_add(1u, std::memory_order_acq_rel);
        uint32_t expected = 0u;
        while (!state_.compare_exchange_weak(
            expected, kWriterActive, std::memory_order_acquire, std::memory_order_relaxed)) {
            expected = 0u;
            cpu_relax();
        }
        pending_writers_.fetch_sub(1u, std::memory_order_release);
    }

    void unlock_exclusive() noexcept {
        state_.fetch_and(~kWriterActive, std::memory_order_release);
    }

private:
    std::atomic<uint32_t> state_{0u};
    std::atomic<uint32_t> pending_writers_{0u};
};

class RwReadLockGuard {
public:
    explicit RwReadLockGuard(RwSpinLock& lk) noexcept : lk_(lk) {
        lk_.lock_shared();
    }
    RwReadLockGuard(const RwReadLockGuard&) = delete;
    RwReadLockGuard& operator=(const RwReadLockGuard&) = delete;
    ~RwReadLockGuard() noexcept {
        lk_.unlock_shared();
    }

private:
    RwSpinLock& lk_;
};

class RwWriteLockGuard {
public:
    explicit RwWriteLockGuard(RwSpinLock& lk) noexcept : lk_(lk) {
        lk_.lock_exclusive();
    }
    RwWriteLockGuard(const RwWriteLockGuard&) = delete;
    RwWriteLockGuard& operator=(const RwWriteLockGuard&) = delete;
    ~RwWriteLockGuard() noexcept {
        lk_.unlock_exclusive();
    }

private:
    RwSpinLock& lk_;
};

// Shared waiter & Claim-Before-Pop select coordination substrate.
inline constexpr uint32_t kSelectUnclaimed       = UINT32_MAX;
inline constexpr uint32_t kSelectWinnerCancelled = UINT32_MAX - 1u;

enum class WaiterState : uint8_t {
    idle           = 0u,
    queued         = 1u,
    claimed_peer   = 2u,
    claimed_cancel = 3u,
};

struct IntrusiveWaiterBase {
    using DispatchFn    = void (*)(IntrusiveWaiterBase* self) noexcept;
    // Returns true iff the batch waiter has filled its target K and must now be unlinked & woken.
    using BatchAcceptFn = bool (*)(IntrusiveWaiterBase* self, void* item_ptr, bool is_copy) noexcept;

    IntrusiveWaiterBase*   prev            = nullptr; // +0  (8B)
    IntrusiveWaiterBase*   next            = nullptr; // +8  (8B)
    DispatchFn             dispatch_fn     = nullptr; // +16 (8B)
    BatchAcceptFn          batch_accept_fn = nullptr; // +24 (8B) nullptr for 1-item & select waiters
    void*                  item_slot       = nullptr; // +32 (8B) Channel: SlotStorage<T>* or T*; Watch: uint64_t*
    void*                  owner           = nullptr; // +40 (8B)
    std::atomic<uint32_t>* select_winner   = nullptr; // +48 (8B) nullptr for standalone & batch waiters
    uint32_t               select_branch   = 0u;      // +56 (4B) branch index in [0, N)
    slc_err_t              result_ec       = SLC_OK;  // +60 (4B)
    std::atomic<uint8_t>   state{static_cast<uint8_t>(WaiterState::idle)}; // +64 (1B)
    bool                   in_queue        = false;   // +65 (1B)
    bool                   item_is_raw     = false;   // +66 (1B) true iff item_slot points directly to T (send_ref)
    // 5B tail padding -> sizeof == 72 B, alignof == 8 B on 64-bit
};

using ChannelWaiterBase = IntrusiveWaiterBase;

// Atomically claims a waiter under its owning queue lock.
// Standalone waiters (select_winner == nullptr) always succeed immediately.
// Select waiters MUST win winner_->CAS(kSelectUnclaimed, select_branch) BEFORE
// any item is popped, moved, or consumed.
[[nodiscard]] inline bool try_claim_waiter_locked(IntrusiveWaiterBase* w) noexcept {
    if (w->select_winner == nullptr) {
        return true;
    }
    uint32_t expected = kSelectUnclaimed;
    return w->select_winner->compare_exchange_strong(
        expected,
        w->select_branch,
        std::memory_order_acq_rel,
        std::memory_order_acquire);
}

inline void append_wake_list(IntrusiveWaiterBase*& head,
                             IntrusiveWaiterBase*& tail,
                             IntrusiveWaiterBase* w) noexcept {
    w->prev = nullptr;
    w->next = nullptr;
    if (tail != nullptr) {
        tail->next = w;
    } else {
        head = w;
    }
    tail = w;
}

inline void dispatch_detached_list(IntrusiveWaiterBase* list) noexcept {
    while (list != nullptr) {
        // Must read `next` strictly before dispatch_fn (waiter's frame may be destroyed after).
        IntrusiveWaiterBase* const next = list->next;
        list->next = nullptr;
        list->dispatch_fn(list);
        list = next;
    }
}

template <typename T>
class SlotStorage {
public:
    constexpr SlotStorage() noexcept = default;
    SlotStorage(const SlotStorage&) = delete;
    SlotStorage& operator=(const SlotStorage&) = delete;
    SlotStorage(SlotStorage&&) = delete;
    SlotStorage& operator=(SlotStorage&&) = delete;

    ~SlotStorage() noexcept {
        reset();
    }

    template <typename... Args>
    void emplace(Args&&... args) noexcept(std::is_nothrow_constructible_v<T, Args&&...>) {
        assert(!constructed_ && "SlotStorage::emplace on already-constructed slot");
        ::new (static_cast<void*>(buf_)) T(std::forward<Args>(args)...);
        constructed_ = true;
    }

    void reset() noexcept(std::is_nothrow_destructible_v<T>) {
        if (constructed_) {
            constructed_ = false;
            std::launder(reinterpret_cast<T*>(buf_))->~T();
        }
    }

    [[nodiscard]] bool has_value() const noexcept { return constructed_; }

    [[nodiscard]] T& get() & noexcept {
        assert(constructed_ && "SlotStorage::get on empty slot");
        return *std::launder(reinterpret_cast<T*>(buf_));
    }

    [[nodiscard]] const T& get() const& noexcept {
        assert(constructed_ && "SlotStorage::get on empty slot");
        return *std::launder(reinterpret_cast<const T*>(buf_));
    }

    [[nodiscard]] T take() noexcept(
        std::is_nothrow_move_constructible_v<T> && std::is_nothrow_destructible_v<T>) {
        assert(constructed_ && "SlotStorage::take on empty slot");
        T tmp(std::move(*std::launder(reinterpret_cast<T*>(buf_))));
        reset();
        return tmp;
    }

private:
    alignas(T) unsigned char buf_[sizeof(T)]{};
    bool constructed_ = false;
};

template <typename HandleT>
class ScopedCoroDestroy {
public:
    explicit ScopedCoroDestroy(HandleT h) noexcept : h_(h) {}
    ScopedCoroDestroy(const ScopedCoroDestroy&) = delete;
    ScopedCoroDestroy& operator=(const ScopedCoroDestroy&) = delete;
    ~ScopedCoroDestroy() noexcept {
        if (h_) {
            h_.destroy();
        }
    }
    HandleT release() noexcept {
        return std::exchange(h_, HandleT{});
    }

private:
    HandleT h_{};
};

inline void resume_coro_trampoline(uint32_t, void*, void* coro_addr) noexcept {
    std::coroutine_handle<>::from_address(coro_addr).resume();
}

template <typename Owner>
struct OwnedCqRecord : ::sluice::cxx::coro::CoroCqRecord {
    Owner* owner = nullptr;
};

class CqUsageGuard {
public:
    constexpr CqUsageGuard() noexcept = default;
    CqUsageGuard(const CqUsageGuard&) = delete;
    CqUsageGuard& operator=(const CqUsageGuard&) = delete;
    CqUsageGuard(CqUsageGuard&& other) noexcept : disp_(std::exchange(other.disp_, nullptr)) {}
    CqUsageGuard& operator=(CqUsageGuard&& other) noexcept {
        if (this != &other) {
            release();
            disp_ = std::exchange(other.disp_, nullptr);
        }
        return *this;
    }
    ~CqUsageGuard() noexcept { release(); }

    [[nodiscard]] bool acquire(::sluice::cxx::coro::CoroCqDispatcher* disp) noexcept {
        release();
        if (disp != nullptr && disp->try_acquire_user()) {
            disp_ = disp;
            return true;
        }
        return false;
    }

    void release() noexcept {
        if (disp_ != nullptr) {
            ::sluice::cxx::coro::CoroCqDispatcher* const d = std::exchange(disp_, nullptr);
            d->release_user();
        }
    }

    [[nodiscard]] bool active() const noexcept { return disp_ != nullptr; }

private:
    ::sluice::cxx::coro::CoroCqDispatcher* disp_ = nullptr;
};

template <typename Backend>
struct ExtTimerBackendHolder {
    Backend* ptr = nullptr;
    constexpr explicit ExtTimerBackendHolder(Backend& b) noexcept : ptr(&b) {}
    constexpr Backend* get() const noexcept { return ptr; }
    [[nodiscard]] constexpr bool valid() const noexcept { return ptr != nullptr; }
};

template <>
struct ExtTimerBackendHolder<::sluice::cxx::EngineRef> {
    ::sluice::cxx::EngineRef val{};
    constexpr explicit ExtTimerBackendHolder(::sluice::cxx::EngineRef b) noexcept : val(b) {}
    constexpr ::sluice::cxx::EngineRef* get() noexcept { return &val; }
    [[nodiscard]] constexpr bool valid() const noexcept { return val.valid(); }
};

template <typename Arena>
inline void arena_dealloc_trampoline(void* ctx, void* ptr, std::size_t total_sz) noexcept {
    static_cast<Arena*>(ctx)->deallocate(ptr, total_sz);
}

#if SLUICE_CXX_CORO_DEFAULT_HEAP_ENABLED
inline void heap_dealloc_trampoline(void*, void* ptr, std::size_t /*total_sz*/) noexcept {
    ::operator delete(ptr, std::align_val_t{::sluice::cxx::coro::kMaxFrameAlignment});
}
#endif

template <typename Arena>
[[nodiscard]] inline void* alloc_frame_from_arena(std::size_t sz, Arena& arena) noexcept {
    using Hdr = ::sluice::cxx::coro::detail::FrameDeallocHeader;
    constexpr std::size_t kMaxAlign = ::sluice::cxx::coro::kMaxFrameAlignment;
    constexpr std::size_t kOverhead = alignof(Hdr) + sizeof(Hdr);
    if (sz > (static_cast<std::size_t>(-1) - kOverhead)) {
        return nullptr;
    }
    const std::size_t footer_off = ::sluice::cxx::coro::detail::frame_footer_offset(sz);
    const std::size_t total = footer_off + sizeof(Hdr);
    void* const raw = arena.allocate(total);
    if (raw == nullptr) {
        return nullptr;
    }
    if ((reinterpret_cast<std::uintptr_t>(raw) & (kMaxAlign - 1u)) != 0u) {
        arena.deallocate(raw, total);
        return nullptr;
    }
    auto* const hdr = reinterpret_cast<Hdr*>(static_cast<unsigned char*>(raw) + footer_off);
    ::new (static_cast<void*>(hdr)) Hdr{&arena_dealloc_trampoline<Arena>, &arena};
    return raw;
}

#if SLUICE_CXX_CORO_DEFAULT_HEAP_ENABLED
[[nodiscard]] inline void* alloc_frame_from_heap(std::size_t sz) noexcept {
    using Hdr = ::sluice::cxx::coro::detail::FrameDeallocHeader;
    constexpr std::size_t kMaxAlign = ::sluice::cxx::coro::kMaxFrameAlignment;
    constexpr std::size_t kOverhead = alignof(Hdr) + sizeof(Hdr);
    if (sz > (static_cast<std::size_t>(-1) - kOverhead)) {
        return nullptr;
    }
    const std::size_t footer_off = ::sluice::cxx::coro::detail::frame_footer_offset(sz);
    const std::size_t total = footer_off + sizeof(Hdr);
    void* const raw = ::operator new(total, std::align_val_t{kMaxAlign}, std::nothrow);
    if (raw == nullptr) {
        return nullptr;
    }
    auto* const hdr = reinterpret_cast<Hdr*>(static_cast<unsigned char*>(raw) + footer_off);
    ::new (static_cast<void*>(hdr)) Hdr{&heap_dealloc_trampoline, nullptr};
    return raw;
}
#endif

inline void free_frame(void* ptr, std::size_t sz) noexcept {
    if (ptr == nullptr) {
        return;
    }
    using Hdr = ::sluice::cxx::coro::detail::FrameDeallocHeader;
    const std::size_t footer_off = ::sluice::cxx::coro::detail::frame_footer_offset(sz);
    const std::size_t total = footer_off + sizeof(Hdr);
    auto* const hdr = std::launder(
        reinterpret_cast<Hdr*>(static_cast<unsigned char*>(ptr) + footer_off));
    const Hdr::FreeFn fn = hdr->free_fn;
    void* const ctx = hdr->ctx;
    hdr->~Hdr();
    fn(ctx, ptr, total);
}

inline void post_engine_resume(slc_engine_t eng,
                               ::sluice::cxx::TaskNode& node,
                               const ::sluice::cxx::coro::EngineScheduler& sched,
                               std::coroutine_handle<> coro) noexcept {
    const slc_priority_t raw_prio = ::sluice::cxx::to_raw_priority(
        sched.priority,
        sched.flags | ::sluice::cxx::PriorityFlags::completion_drain |
            ::sluice::cxx::PriorityFlags::scoped_slot);
    const slc_lane_class_t raw_cls = static_cast<slc_lane_class_t>(sched.lane_class);
    void* const coro_addr = coro.address();
    slc_task_node_t* const node_raw = node.raw();
    const slc_err_t post_rc = slc_engine_post_node(
        eng, node_raw, raw_prio, raw_cls, &resume_coro_trampoline, coro_addr, nullptr);
    (void)slc_engine_track_op_end(eng);
    if (post_rc != SLC_OK && post_rc != SLC_ERR_FORK_POISONED) {
        ::sluice::cxx::detail::fatal_dtor_error(
            "coro_ext::dispatch_resume", ::sluice::cxx::from_raw_error(post_rc));
    }
}

template <typename Owner, typename ResumeTarget>
struct ChannelTargetState;

template <typename Owner>
struct ChannelTargetState<Owner, ::sluice::cxx::coro::EngineScheduler> {
    ::sluice::cxx::coro::EngineScheduler sched{};
    ::sluice::cxx::TrackedOpGuard        tracked{};
    ::sluice::cxx::TaskNode              resume_node{};

    explicit ChannelTargetState(::sluice::cxx::coro::EngineScheduler s) noexcept : sched(s) {}

    void bind_env(const ::sluice::cxx::coro::CoroEnv*) noexcept {}

    [[nodiscard]] bool acquire_ready_guard(slc_err_t&) noexcept { return true; }

    [[nodiscard]] bool target_valid() const noexcept { return sched.valid(); }

    [[nodiscard]] slc_err_t begin_suspend_guard() noexcept {
        auto g = ::sluice::cxx::TrackedOpGuard::begin(sched.engine);
        if (!g) {
            return ::sluice::cxx::to_raw(g.error());
        }
        tracked = std::move(*g);
        return SLC_OK;
    }

    void release_guard() noexcept {
        (void)tracked.end();
    }

    void dispatch_resume(Owner*, std::coroutine_handle<> coro) noexcept {
        const slc_engine_t eng = tracked.release();
        post_engine_resume(eng, resume_node, sched, coro);
    }
};

template <typename Owner>
struct ChannelTargetState<Owner, ::sluice::cxx::coro::CoroCqDispatcher*> {
    ::sluice::cxx::coro::CoroCqDispatcher* cq_disp = nullptr;
    CqUsageGuard                           cq_usage{};
    OwnedCqRecord<Owner>                   cq_rec{};

    explicit ChannelTargetState(::sluice::cxx::coro::CoroCqDispatcher* d) noexcept : cq_disp(d) {}

    void bind_env(const ::sluice::cxx::coro::CoroEnv*) noexcept {}

    [[nodiscard]] bool acquire_ready_guard(slc_err_t& out_ec) noexcept {
        // B04-R2-02: Acquire CQ user guard BEFORE valid() probe.
        if (!cq_usage.acquire(cq_disp)) {
            out_ec = (cq_disp == nullptr) ? SLC_ERR_INVALID_ARG : SLC_ERR_ENGINE_CLOSING;
            return false;
        }
        return true;
    }

    [[nodiscard]] bool target_valid() const noexcept {
        return cq_disp != nullptr && cq_disp->valid();
    }

    [[nodiscard]] slc_err_t begin_suspend_guard() noexcept {
        return cq_usage.active() ? SLC_OK : SLC_ERR_ENGINE_CLOSING;
    }

    void release_guard() noexcept {
        cq_usage.release();
    }

    static void deferred_resume_dispatch(::sluice::cxx::coro::CoroCqRecord* rec,
                                         const slc_cq_event_t*) noexcept {
        auto* self = static_cast<OwnedCqRecord<Owner>*>(rec)->owner;
        const std::coroutine_handle<> h = self->coro_;
        // B04-R2-05: Release CQ guard before resuming coroutine.
        self->target_.cq_usage.release();
        h.resume();
    }

    void dispatch_resume(Owner* owner, std::coroutine_handle<>) noexcept {
        cq_rec.owner = owner;
        cq_rec.dispatch_fn = &ChannelTargetState::deferred_resume_dispatch;
        cq_disp->enqueue_deferred(&cq_rec);
    }
};

template <typename Owner>
struct ChannelTargetState<Owner, EnvResumeTarget> {
    ::sluice::cxx::coro::EngineScheduler   sched{};
    ::sluice::cxx::coro::CoroCqDispatcher* cq_disp    = nullptr;
    ::sluice::cxx::TrackedOpGuard          tracked{};
    CqUsageGuard                           cq_usage{};
    ::sluice::cxx::TaskNode                resume_node{};
    OwnedCqRecord<Owner>                   cq_rec{};
    bool                                   use_cq     = false;
    bool                                   has_target = false;

    explicit ChannelTargetState(EnvResumeTarget) noexcept {}

    void bind_env(const ::sluice::cxx::coro::CoroEnv* env) noexcept {
        if (env == nullptr) {
            return;
        }
        if (env->cq_disp != nullptr) {
            cq_disp = env->cq_disp;
            use_cq = true;
            has_target = true;
        } else if (env->engine_sched != nullptr) {
            sched = *env->engine_sched;
            use_cq = false;
            has_target = true;
        }
    }

    [[nodiscard]] bool acquire_ready_guard(slc_err_t& out_ec) noexcept {
        if (!has_target) {
            out_ec = SLC_ERR_INVALID_ARG;
            return false;
        }
        if (use_cq) {
            if (!cq_usage.acquire(cq_disp)) {
                out_ec = (cq_disp == nullptr) ? SLC_ERR_INVALID_ARG : SLC_ERR_ENGINE_CLOSING;
                return false;
            }
        }
        return true;
    }

    [[nodiscard]] bool target_valid() const noexcept {
        if (!has_target) {
            return false;
        }
        return use_cq ? (cq_disp != nullptr && cq_disp->valid()) : sched.valid();
    }

    [[nodiscard]] slc_err_t begin_suspend_guard() noexcept {
        if (use_cq) {
            return cq_usage.active() ? SLC_OK : SLC_ERR_ENGINE_CLOSING;
        }
        auto g = ::sluice::cxx::TrackedOpGuard::begin(sched.engine);
        if (!g) {
            return ::sluice::cxx::to_raw(g.error());
        }
        tracked = std::move(*g);
        return SLC_OK;
    }

    void release_guard() noexcept {
        if (use_cq) {
            cq_usage.release();
        } else {
            (void)tracked.end();
        }
    }

    static void deferred_resume_dispatch(::sluice::cxx::coro::CoroCqRecord* rec,
                                         const slc_cq_event_t*) noexcept {
        auto* self = static_cast<OwnedCqRecord<Owner>*>(rec)->owner;
        const std::coroutine_handle<> h = self->coro_;
        // B04-R2-05: Release CQ guard before resuming coroutine.
        self->target_.cq_usage.release();
        h.resume();
    }

    void dispatch_resume(Owner* owner, std::coroutine_handle<> coro) noexcept {
        if (use_cq) {
            cq_rec.owner = owner;
            cq_rec.dispatch_fn = &ChannelTargetState::deferred_resume_dispatch;
            cq_disp->enqueue_deferred(&cq_rec);
        } else {
            const slc_engine_t eng = tracked.release();
            post_engine_resume(eng, resume_node, sched, coro);
        }
    }
};

template <typename U>
inline constexpr bool kIsChannelTargetType =
    std::is_same_v<std::decay_t<U>, ::sluice::cxx::coro::EngineScheduler> ||
    std::is_same_v<std::decay_t<U>, ::sluice::cxx::coro::CoroCqDispatcher> ||
    std::is_same_v<std::decay_t<U>, ::sluice::cxx::coro::CoroCqDispatcher*> ||
    std::is_same_v<std::decay_t<U>, EnvResumeTarget>;

template <typename T>
[[nodiscard]] constexpr auto normalize_resume_target(T&& t) noexcept {
    using D = std::decay_t<T>;
    if constexpr (std::is_same_v<D, ::sluice::cxx::coro::CoroCqDispatcher>) {
        return &t;
    } else if constexpr (std::is_same_v<D, ::sluice::cxx::coro::CoroCqDispatcher*>) {
        return t;
    } else if constexpr (std::is_same_v<D, ::sluice::cxx::coro::EngineScheduler>) {
        return t;
    } else {
        return EnvResumeTarget{};
    }
}

} // namespace detail
} // namespace coro_ext
} // namespace sluice

#endif // SLUICE_CORO_EXT_DETAIL_HPP
