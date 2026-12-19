#ifndef SLUICE_EXECUTION_HPP
#define SLUICE_EXECUTION_HPP

// Track 3B (v0.8.2): Zero-allocation P2300-aligned Sender/Receiver adapter header.
// Strictly header-only, 0-ABI, zero <coroutine>, zero <concepts>, zero <mutex>,
// zero throwing STL containers. Compiles cleanly under:
//   -std=c++20 -fno-exceptions -fno-rtti -DSLUICE_CXX_FORBID_HEAP_ALLOC=1

#include <atomic>
#include <cassert>
#include <cstddef>
#include <cstdint>
#include <memory>
#include <new>
#include <tuple>
#include <type_traits>
#include <utility>

#include <sluice/cxx.hpp>

#if !((defined(_MSVC_LANG) && _MSVC_LANG >= 202002L) || __cplusplus >= 202002L)
#  error "<sluice/execution.hpp> requires C++20 or later"
#endif

#if defined(__cpp_lib_atomic_wait) && __cpp_lib_atomic_wait >= 201907L
#  define SLUICE_EXEC_HAS_ATOMIC_WAIT 1
#else
#  define SLUICE_EXEC_HAS_ATOMIC_WAIT 0
#endif

#if SLUICE_EXEC_HAS_ATOMIC_WAIT && ( \
    (defined(__cpp_lib_atomic_lock_free_type_aliases) && \
     __cpp_lib_atomic_lock_free_type_aliases >= 201907L) || \
    (defined(__linux__) || defined(__APPLE__) || defined(_WIN32)))
#  define SLUICE_EXEC_HAS_LOCKFREE_WAKE_NOTIFY 1
#else
#  define SLUICE_EXEC_HAS_LOCKFREE_WAKE_NOTIFY 0
#endif

namespace sluice {
namespace execution {

using ::sluice::cxx::ByteGate;
using ::sluice::cxx::CompletionQueue;
using ::sluice::cxx::CqConfig;
using ::sluice::cxx::CqNode;
using ::sluice::cxx::CqRef;
using ::sluice::cxx::Engine;
using ::sluice::cxx::Error;
using ::sluice::cxx::Expected;
using ::sluice::cxx::GateRef;
using ::sluice::cxx::GroupRef;
using ::sluice::cxx::LaneClass;
using ::sluice::cxx::Lease;
using ::sluice::cxx::OpAttrs;
using ::sluice::cxx::OpStorage;
using ::sluice::cxx::PermitGuard;
using ::sluice::cxx::Priority;
using ::sluice::cxx::PriorityFlags;
using ::sluice::cxx::ResourceLane;
using ::sluice::cxx::Status;
using ::sluice::cxx::TaskNode;
using ::sluice::cxx::TokenLaneRef;
using ::sluice::cxx::TokenResourceLane;
using ::sluice::cxx::TrackedOpGuard;
using ::sluice::cxx::TypedPermitGuard;
using ::sluice::cxx::TypedTokenResourceLane;
using ::sluice::cxx::from_raw_error;
using ::sluice::cxx::in_place;
using ::sluice::cxx::status_from_raw;
using ::sluice::cxx::to_raw;
using ::sluice::cxx::to_raw_priority;
using ::sluice::cxx::unexpect;

// ============================================================================
// 1. Internal Helpers (SpinLock, cpu_relax, SlotStorage, Wait/Notify)
// ============================================================================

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

struct SpinLockGuard {
    std::atomic_flag& flag;
    explicit SpinLockGuard(std::atomic_flag& f) noexcept : flag(f) {
        while (flag.test_and_set(std::memory_order_acquire)) {
            cpu_relax();
        }
    }
    SpinLockGuard(const SpinLockGuard&) = delete;
    SpinLockGuard& operator=(const SpinLockGuard&) = delete;
    ~SpinLockGuard() noexcept {
        flag.clear(std::memory_order_release);
    }
};

inline void wake_notify_one_u32(std::atomic<uint32_t>& a) noexcept {
#if SLUICE_EXEC_HAS_ATOMIC_WAIT
    a.notify_one();
#else
    (void)a;
#endif
}

inline void wake_notify_all_u32(std::atomic<uint32_t>& a) noexcept {
#if SLUICE_EXEC_HAS_LOCKFREE_WAKE_NOTIFY
    a.notify_all();
#else
    (void)a;
#endif
}

inline void wait_u32_eq(const std::atomic<uint32_t>& a, uint32_t old_val) noexcept {
#if SLUICE_EXEC_HAS_ATOMIC_WAIT
    a.wait(old_val, std::memory_order_acquire);
#else
    while (a.load(std::memory_order_acquire) == old_val) {
        cpu_relax();
    }
#endif
}

template <typename R>
class SlotStorage {
public:
    SlotStorage() noexcept = default;
    SlotStorage(const SlotStorage&) = delete;
    SlotStorage& operator=(const SlotStorage&) = delete;
    SlotStorage(SlotStorage&&) = delete;
    SlotStorage& operator=(SlotStorage&&) = delete;
    ~SlotStorage() noexcept { reset(); }

    void reset() noexcept {
        if (constructed_) {
            std::launder(reinterpret_cast<R*>(raw_))->~R();
            constructed_ = false;
        }
    }

    template <typename... Args>
    void emplace(Args&&... args) noexcept(std::is_nothrow_constructible_v<R, Args&&...>) {
        assert(!constructed_ && "SlotStorage::emplace called twice");
        ::new (static_cast<void*>(raw_)) R(std::forward<Args>(args)...);
        constructed_ = true;
    }

    [[nodiscard]] bool constructed() const noexcept { return constructed_; }

    [[nodiscard]] R& get() noexcept {
        assert(constructed_ && "SlotStorage::get called when unconstructed");
        return *std::launder(reinterpret_cast<R*>(raw_));
    }

    [[nodiscard]] R take() noexcept(std::is_nothrow_move_constructible_v<R>) {
        assert(constructed_ && "SlotStorage::take called when unconstructed");
        return std::move(*std::launder(reinterpret_cast<R*>(raw_)));
    }

private:
    alignas(R) unsigned char raw_[sizeof(R)]{};
    bool                     constructed_ = false;
};

} // namespace detail

// ============================================================================
// 2. P2300-Aligned Tags, Completion Signatures, Env & CPOs
// ============================================================================

struct sender_t {};
struct receiver_t {};
struct operation_state_t {};
struct scheduler_t {};

struct empty_env {};

struct set_value_t {
    template <typename R, typename... Args>
    constexpr auto operator()(R&& r, Args&&... args) const noexcept
        -> decltype(std::forward<R>(r).set_value(std::forward<Args>(args)...)) {
        return std::forward<R>(r).set_value(std::forward<Args>(args)...);
    }
};

struct set_error_t {
    template <typename R>
    constexpr auto operator()(R&& r, Error err) const noexcept
        -> decltype(std::forward<R>(r).set_error(err)) {
        return std::forward<R>(r).set_error(err);
    }
};

struct set_stopped_t {
    template <typename R>
    constexpr auto operator()(R&& r) const noexcept
        -> decltype(std::forward<R>(r).set_stopped()) {
        return std::forward<R>(r).set_stopped();
    }
};

struct start_t {
    template <typename Op>
    constexpr auto operator()(Op& op) const noexcept
        -> decltype(op.start()) {
        return op.start();
    }
};

struct connect_t {
    template <typename S, typename R>
    constexpr auto operator()(S&& s, R&& r) const noexcept
        -> decltype(std::forward<S>(s).connect(std::forward<R>(r))) {
        return std::forward<S>(s).connect(std::forward<R>(r));
    }
};

struct schedule_t {
    template <typename Sch>
    constexpr auto operator()(Sch&& sch) const noexcept
        -> decltype(std::forward<Sch>(sch).schedule()) {
        return std::forward<Sch>(sch).schedule();
    }
};

struct get_env_t {
    template <typename Obj>
    constexpr auto operator()(const Obj& obj) const noexcept {
        if constexpr (requires { obj.get_env(); }) {
            return obj.get_env();
        } else {
            return empty_env{};
        }
    }
};

inline constexpr set_value_t   set_value{};
inline constexpr set_error_t   set_error{};
inline constexpr set_stopped_t set_stopped{};
inline constexpr start_t       start{};
inline constexpr connect_t     connect{};
inline constexpr schedule_t    schedule_cpo{};
inline constexpr get_env_t     get_env{};

template <typename... Sigs>
struct completion_signatures {};

namespace detail {

template <typename... Sigs>
struct ValueSigExtract;

template <>
struct ValueSigExtract<> {
    using tuple_type = std::tuple<>;
    using sync_wait_type = Status;
    static constexpr bool is_void = true;
    static constexpr bool is_single = false;
};

template <typename... Args, typename... Rest>
struct ValueSigExtract<set_value_t(Args...), Rest...> {
    using tuple_type = std::tuple<std::decay_t<Args>...>;
    static constexpr bool is_void = (sizeof...(Args) == 0u);
    static constexpr bool is_single = (sizeof...(Args) == 1u);
    using sync_wait_type = std::conditional_t<
        is_void,
        Status,
        std::conditional_t<
            is_single,
            Expected<std::tuple_element_t<0, std::tuple<std::decay_t<Args>..., int>>, Error>,
            Expected<std::tuple<std::decay_t<Args>...>, Error>>>;
};

template <typename Sig, typename... Rest>
struct ValueSigExtract<Sig, Rest...> : ValueSigExtract<Rest...> {};

template <typename S>
struct SenderSigTraits;

template <typename... Sigs>
struct SenderSigTraits<completion_signatures<Sigs...>> : ValueSigExtract<Sigs...> {};

template <typename T>
struct TypeOf;

template <typename S, typename Env = empty_env>
using CompletionSigsOf = decltype(std::declval<const S&>().get_completion_signatures(std::declval<Env>()));

template <typename S, typename Env = empty_env>
using ValueTupleOf = typename SenderSigTraits<CompletionSigsOf<S, Env>>::tuple_type;

template <typename S, typename Env = empty_env>
using SyncWaitResultOf = typename SenderSigTraits<CompletionSigsOf<S, Env>>::sync_wait_type;

} // namespace detail

// Language-level C++20 concepts (zero <concepts> header!)
template <typename R>
concept receiver =
    std::is_move_constructible_v<std::remove_cvref_t<R>> &&
    requires(std::remove_cvref_t<R>&& r, Error e) {
        { set_error(std::move(r), e) } noexcept;
        { set_stopped(std::move(r)) } noexcept;
    };

template <typename O>
concept operation_state =
    std::is_object_v<O> &&
    !std::is_copy_constructible_v<O> &&
    !std::is_move_constructible_v<O> &&
    requires(O& o) {
        { start(o) } noexcept;
    };

template <typename S>
concept sender =
    std::is_same_v<typename std::remove_cvref_t<S>::sender_concept, sender_t> &&
    requires(const std::remove_cvref_t<S>& s) {
        s.get_completion_signatures(empty_env{});
    };

template <typename S, typename R>
concept sender_to =
    sender<S> &&
    receiver<R> &&
    requires(S&& s, R&& r) {
        { connect(std::forward<S>(s), std::forward<R>(r)) } noexcept -> operation_state;
    };

template <typename Sch>
concept scheduler =
    std::is_copy_constructible_v<std::remove_cvref_t<Sch>> &&
    requires(Sch&& sch) {
        { schedule_cpo(std::forward<Sch>(sch)) } noexcept -> sender;
    };

// ============================================================================
// 3. Standalone Zero-Alloc ExecutionCqDispatcher (Zero <coroutine>)
// ============================================================================

struct ExecCqRecord {
    using DispatchFn = void (*)(ExecCqRecord* self, const slc_cq_event_t* ev_or_null) noexcept;
    static constexpr std::uintptr_t kUnregisteredTag = 1u;

    DispatchFn    dispatch_fn   = nullptr;
    ExecCqRecord* next_deferred = nullptr;
    ExecCqRecord* next_active   = reinterpret_cast<ExecCqRecord*>(kUnregisteredTag);

    [[nodiscard]] bool is_active_registered() const noexcept {
        return reinterpret_cast<std::uintptr_t>(next_active) != kUnregisteredTag;
    }
    void set_next_active(ExecCqRecord* next) noexcept {
        next_active = next;
    }
    void mark_unregistered() noexcept {
        next_active = reinterpret_cast<ExecCqRecord*>(kUnregisteredTag);
    }
};

static_assert(sizeof(ExecCqRecord) == 24u || sizeof(void*) != 8u,
              "ExecCqRecord must be 24B on 64-bit platforms");

namespace detail {

template <typename Owner>
struct OwnedExecCqRecord : ExecCqRecord {
    Owner* owner = nullptr;
};

inline uint32_t& tls_exec_cq_drain_depth() noexcept {
    thread_local uint32_t depth = 0u;
    return depth;
}

} // namespace detail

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

        // 1. Drain deferred records pushed from Worker/Callback threads.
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
        detail::SpinLockGuard lk(active_lock_);
        assert(!rec->is_active_registered() && "ExecCqRecord registered twice");
        rec->set_next_active(active_buckets_[b]);
        active_buckets_[b] = rec;
    }

    void unregister_cq_record(ExecCqRecord* rec) noexcept {
        if (rec == nullptr) {
            return;
        }
        const std::size_t b = active_bucket_index(rec);
        detail::SpinLockGuard lk(active_lock_);
        if (!rec->is_active_registered()) {
            return;
        }
        ExecCqRecord* prev = nullptr;
        ExecCqRecord* cur = active_buckets_[b];
        while (cur != nullptr) {
            ExecCqRecord* const next = cur->next_active;
            if (cur == rec) {
                if (prev != nullptr) {
                    prev->set_next_active(next);
                } else {
                    active_buckets_[b] = next;
                }
                rec->mark_unregistered();
                return;
            }
            prev = cur;
            cur = next;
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
    static constexpr uint64_t    kClosingBit = uint64_t{1} << 63;
    static constexpr std::size_t kActiveBuckets = 16u;

    static std::size_t active_bucket_index(const void* ptr) noexcept {
        const std::uintptr_t addr = reinterpret_cast<std::uintptr_t>(ptr);
        return static_cast<std::size_t>((addr >> 4) ^ (addr >> 12)) & (kActiveBuckets - 1u);
    }

    ExecCqRecord* take_active_cq_record(void* raw_ctx) noexcept {
        if (raw_ctx == nullptr) {
            return nullptr;
        }
        const std::size_t b = active_bucket_index(raw_ctx);
        detail::SpinLockGuard lk(active_lock_);
        ExecCqRecord* prev = nullptr;
        ExecCqRecord* cur = active_buckets_[b];
        while (cur != nullptr) {
            ExecCqRecord* const next = cur->next_active;
            if (static_cast<void*>(cur) == raw_ctx) {
                if (prev != nullptr) {
                    prev->set_next_active(next);
                } else {
                    active_buckets_[b] = next;
                }
                cur->mark_unregistered();
                return cur;
            }
            prev = cur;
            cur = next;
        }
        return nullptr;
    }

    void clear_active_records() noexcept {
        detail::SpinLockGuard lk(active_lock_);
        for (std::size_t i = 0u; i < kActiveBuckets; ++i) {
            assert(active_buckets_[i] == nullptr);
            active_buckets_[i] = nullptr;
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
    std::atomic_flag           active_lock_ = ATOMIC_FLAG_INIT;
    ExecCqRecord*              active_buckets_[kActiveBuckets]{};
};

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

// ============================================================================
// 4. Sluice Senders: schedule, async_acquire, async_acquire_permit
// ============================================================================

struct ScheduleOpts {
    Priority      priority   = Priority::p1_compute;
    LaneClass     lane_class = LaneClass::fast;
    PriorityFlags flags      = PriorityFlags::none;
};

template <typename Rcvr>
class ScheduleOp {
public:
    using operation_state_concept = operation_state_t;

    ScheduleOp(slc_engine_t eng, ScheduleOpts opts, Rcvr&& rcvr) noexcept
        : eng_(eng), opts_(opts), rcvr_(std::move(rcvr)) {}

    ScheduleOp(const ScheduleOp&) = delete;
    ScheduleOp& operator=(const ScheduleOp&) = delete;
    ScheduleOp(ScheduleOp&&) = delete;
    ScheduleOp& operator=(ScheduleOp&&) = delete;

    void start() noexcept {
        if (eng_ == nullptr) {
            set_error(std::move(rcvr_), Error::invalid_arg);
            return;
        }
        const slc_priority_t raw_prio = to_raw_priority(
            opts_.priority, opts_.flags | PriorityFlags::scoped_slot);
        const slc_lane_class_t raw_cls = static_cast<slc_lane_class_t>(opts_.lane_class);
        const slc_err_t rc = slc_engine_post_node(
            eng_, node_.raw(), raw_prio, raw_cls, &ScheduleOp::work_trampoline, this, nullptr);
        if (rc != SLC_OK) {
            if (rc == SLC_ERR_CANCELLED) {
                set_stopped(std::move(rcvr_));
            } else {
                set_error(std::move(rcvr_), from_raw_error(rc));
            }
        }
    }

private:
    static void work_trampoline(uint32_t, void*, void* ctx) noexcept {
        auto* self = static_cast<ScheduleOp*>(ctx);
        set_value(std::move(self->rcvr_));
    }

    TaskNode     node_{};
    slc_engine_t eng_ = nullptr;
    ScheduleOpts opts_{};
    Rcvr         rcvr_;
};

class ScheduleSender {
public:
    using sender_concept = sender_t;

    constexpr ScheduleSender(slc_engine_t eng, ScheduleOpts opts) noexcept
        : eng_(eng), opts_(opts) {}

    template <typename Env>
    [[nodiscard]] static constexpr auto get_completion_signatures(Env&&) noexcept
        -> completion_signatures<set_value_t(), set_error_t(Error), set_stopped_t()> {
        return {};
    }

    template <receiver R>
    [[nodiscard]] ScheduleOp<std::remove_cvref_t<R>> connect(R&& r) const noexcept {
        return ScheduleOp<std::remove_cvref_t<R>>(eng_, opts_, std::forward<R>(r));
    }

private:
    slc_engine_t eng_ = nullptr;
    ScheduleOpts opts_{};
};

class EngineScheduler {
public:
    using scheduler_concept = scheduler_t;

    constexpr EngineScheduler() noexcept = default;
    constexpr explicit EngineScheduler(slc_engine_t eng, ScheduleOpts opts = {}) noexcept
        : eng_(eng), opts_(opts) {}
    explicit EngineScheduler(Engine& eng, ScheduleOpts opts = {}) noexcept
        : eng_(eng.native_handle()), opts_(opts) {}

    [[nodiscard]] constexpr ScheduleSender schedule() const noexcept {
        return ScheduleSender(eng_, opts_);
    }

    [[nodiscard]] constexpr bool operator==(const EngineScheduler& other) const noexcept {
        return eng_ == other.eng_ &&
               opts_.priority == other.opts_.priority &&
               opts_.lane_class == other.opts_.lane_class &&
               opts_.flags == other.opts_.flags;
    }

private:
    slc_engine_t eng_ = nullptr;
    ScheduleOpts opts_{};
};

[[nodiscard]] inline ScheduleSender schedule(Engine& eng, ScheduleOpts opts = {}) noexcept {
    return ScheduleSender(eng.native_handle(), opts);
}

[[nodiscard]] inline ScheduleSender schedule(EngineScheduler sched) noexcept {
    return sched.schedule();
}

#if defined(SLC_ABI_VERSION_1_7)

// --- schedule_after / schedule_at (SLUICE_1.7 zero-alloc P2300 timer senders) ---

struct TimerScheduleOpts {
    Priority      priority         = Priority::p1_compute;
    LaneClass     lane_class       = LaneClass::fast;
    PriorityFlags flags            = PriorityFlags::none;
    OpAttrs       attrs{};
    bool          resume_on_engine = true;
};

template <typename Rcvr>
class ScheduleAfterOp {
public:
    using operation_state_concept = operation_state_t;

    ScheduleAfterOp(slc_engine_t eng,
                    uint64_t target_value,
                    uint32_t arm_mode,
                    TimerScheduleOpts opts,
                    Rcvr&& rcvr) noexcept
        : eng_(eng),
          target_value_(target_value),
          arm_mode_(arm_mode),
          opts_(opts),
          rcvr_(std::move(rcvr)) {}

    ScheduleAfterOp(const ScheduleAfterOp&) = delete;
    ScheduleAfterOp& operator=(const ScheduleAfterOp&) = delete;
    ScheduleAfterOp(ScheduleAfterOp&&) = delete;
    ScheduleAfterOp& operator=(ScheduleAfterOp&&) = delete;

    void start() noexcept {
        if (eng_ == nullptr) {
            set_error(std::move(rcvr_), Error::invalid_arg);
            return;
        }
        slc_op_attrs_t raw_attrs{};
        const Status attr_st = opts_.attrs.to_raw(raw_attrs);
        if (!attr_st) {
            set_error(std::move(rcvr_), attr_st.error());
            return;
        }
        if (raw_attrs.cq_or_null != nullptr) {
            set_error(std::move(rcvr_), Error::invalid_arg);
            return;
        }
        if (opts_.resume_on_engine) {
            auto g = TrackedOpGuard::begin(eng_);
            if (!g) {
                set_error(std::move(rcvr_), g.error());
                return;
            }
            resume_guard_ = std::move(*g);
        }
        slc_op_t raw_op = nullptr;
        const slc_err_t rc = slc_timer_arm_op(
            eng_,
            target_value_,
            arm_mode_,
            &raw_attrs,
            op_storage_.raw(),
            &ScheduleAfterOp::on_timer_fire,
            this,
            &raw_op);
        if (rc == SLC_PENDING) {
            return;
        }
        if (resume_guard_.valid()) {
            (void)resume_guard_.end();
        }
        deliver(rc);
    }

private:
    void deliver(slc_err_t rc) noexcept {
        if (rc == SLC_OK) {
            set_value(std::move(rcvr_));
        } else if (rc == SLC_ERR_CANCELLED) {
            set_stopped(std::move(rcvr_));
        } else {
            set_error(std::move(rcvr_), from_raw_error(rc));
        }
    }

    static void resume_work(uint32_t, void*, void* ctx) noexcept {
        auto* self = static_cast<ScheduleAfterOp*>(ctx);
        self->deliver(self->pending_ec_);
    }

    static void on_timer_fire(void* ctx, slc_err_t ec, uint64_t /*user_tag*/) noexcept {
        auto* self = static_cast<ScheduleAfterOp*>(ctx);
        if (self->resume_guard_.valid()) {
            self->pending_ec_ = ec;
            const slc_engine_t eng = self->resume_guard_.release();
            const slc_priority_t raw_prio = to_raw_priority(
                self->opts_.priority,
                self->opts_.flags | PriorityFlags::completion_drain | PriorityFlags::scoped_slot);
            const slc_lane_class_t raw_cls = static_cast<slc_lane_class_t>(self->opts_.lane_class);
            const slc_err_t post_rc = slc_engine_post_node(
                eng,
                self->resume_node_.raw(),
                raw_prio,
                raw_cls,
                &ScheduleAfterOp::resume_work,
                self,
                nullptr);
            (void)slc_engine_track_op_end(eng);
            if (post_rc != SLC_OK) {
                self->deliver(post_rc);
            }
            return;
        }
        self->deliver(ec);
    }

    OpStorage         op_storage_{};
    TaskNode          resume_node_{};
    TrackedOpGuard    resume_guard_{};
    slc_engine_t      eng_ = nullptr;
    uint64_t          target_value_ = 0u;
    uint32_t          arm_mode_ = SLC_TIMER_ARM_RELATIVE_MS;
    TimerScheduleOpts opts_{};
    slc_err_t         pending_ec_ = SLC_OK;
    Rcvr              rcvr_;
};

class ScheduleAfterSender {
public:
    using sender_concept = sender_t;

    constexpr ScheduleAfterSender(slc_engine_t eng,
                                  uint64_t target_value,
                                  uint32_t arm_mode,
                                  TimerScheduleOpts opts) noexcept
        : eng_(eng), target_value_(target_value), arm_mode_(arm_mode), opts_(opts) {}

    template <typename Env>
    [[nodiscard]] static constexpr auto get_completion_signatures(Env&&) noexcept
        -> completion_signatures<set_value_t(), set_error_t(Error), set_stopped_t()> {
        return {};
    }

    template <receiver R>
    [[nodiscard]] ScheduleAfterOp<std::remove_cvref_t<R>> connect(R&& r) const noexcept {
        return ScheduleAfterOp<std::remove_cvref_t<R>>(
            eng_, target_value_, arm_mode_, opts_, std::forward<R>(r));
    }

private:
    slc_engine_t      eng_ = nullptr;
    uint64_t          target_value_ = 0u;
    uint32_t          arm_mode_ = SLC_TIMER_ARM_RELATIVE_MS;
    TimerScheduleOpts opts_{};
};

[[nodiscard]] inline ScheduleAfterSender schedule_after(
    Engine& eng, uint64_t delay_ms, TimerScheduleOpts opts = {}) noexcept {
    return ScheduleAfterSender(eng.native_handle(), delay_ms, SLC_TIMER_ARM_RELATIVE_MS, opts);
}

[[nodiscard]] inline ScheduleAfterSender schedule_after(
    cxx::EngineRef eng, uint64_t delay_ms, TimerScheduleOpts opts = {}) noexcept {
    return ScheduleAfterSender(eng.native_handle(), delay_ms, SLC_TIMER_ARM_RELATIVE_MS, opts);
}

[[nodiscard]] inline ScheduleAfterSender schedule_at(
    Engine& eng, uint64_t deadline_abs_ns, TimerScheduleOpts opts = {}) noexcept {
    return ScheduleAfterSender(eng.native_handle(), deadline_abs_ns, SLC_TIMER_ARM_ABSOLUTE_NS, opts);
}

[[nodiscard]] inline ScheduleAfterSender schedule_at(
    cxx::EngineRef eng, uint64_t deadline_abs_ns, TimerScheduleOpts opts = {}) noexcept {
    return ScheduleAfterSender(eng.native_handle(), deadline_abs_ns, SLC_TIMER_ARM_ABSOLUTE_NS, opts);
}

#endif // defined(SLC_ABI_VERSION_1_7)

// --- async_acquire(ByteGate& / GateRef) ---

struct GateAcquireOpts {
    LaneClass lane_class    = LaneClass::fast;
    OpAttrs   attrs{};
    uint32_t  ordinal       = 0u;
    GroupRef  group{};
    bool      try_fast_path = true;
    Engine*   resume_engine = nullptr;
    Priority  resume_prio   = Priority::p1_compute;
};

template <typename Rcvr>
class GateAcquireOp {
public:
    using operation_state_concept = operation_state_t;

    GateAcquireOp(slc_gate_t gate,
                  int64_t est_bytes,
                  GateAcquireOpts opts,
                  ExecutionCqDispatcher* cq_disp,
                  Rcvr&& rcvr) noexcept
        : gate_(gate),
          est_bytes_(est_bytes),
          opts_(opts),
          cq_disp_(cq_disp),
          rcvr_(std::move(rcvr)) {}

    GateAcquireOp(const GateAcquireOp&) = delete;
    GateAcquireOp& operator=(const GateAcquireOp&) = delete;
    GateAcquireOp(GateAcquireOp&&) = delete;
    GateAcquireOp& operator=(GateAcquireOp&&) = delete;

    void start() noexcept {
        if (gate_ == nullptr) {
            set_error(std::move(rcvr_), Error::invalid_arg);
            return;
        }

        if (opts_.try_fast_path) {
            slc_lease_token_t tok = 0u;
            const slc_err_t try_rc = slc_gate_try_acquire(
                gate_,
                opts_.group.native_handle(),
                opts_.ordinal,
                static_cast<slc_lane_class_t>(opts_.lane_class),
                est_bytes_,
                &tok);
            if (try_rc == SLC_OK) {
                set_value(std::move(rcvr_), Lease::from_native(gate_, tok));
                return;
            }
            if (try_rc == SLC_ERR_CANCELLED) {
                set_stopped(std::move(rcvr_));
                return;
            }
            if (try_rc != SLC_ERR_BUSY) {
                set_error(std::move(rcvr_), from_raw_error(try_rc));
                return;
            }
        }

        slc_op_attrs_t raw_attrs{};
        const Status attr_st = opts_.attrs.to_raw(raw_attrs);
        if (!attr_st) {
            set_error(std::move(rcvr_), attr_st.error());
            return;
        }
        if (cq_disp_ != nullptr) {
            if (!cq_usage_.try_acquire(cq_disp_)) {
                set_error(std::move(rcvr_), Error::engine_closing);
                return;
            }
            if (!cq_disp_->valid()) {
                cq_usage_.release();
                set_error(std::move(rcvr_), Error::invalid_arg);
                return;
            }
            raw_attrs.cq_or_null = cq_disp_->cq_ref().native_handle();
            cq_rec_.owner = this;
            cq_rec_.dispatch_fn = &GateAcquireOp::cq_dispatch;

            detail::ExecCqUsageGuard reg_guard;
            reg_guard.acquire_additional_unchecked(cq_disp_);
            cq_disp_->register_cq_record(&cq_rec_);

            slc_lease_token_t tok = 0u;
            slc_op_t op = nullptr;
            const slc_err_t rc = slc_gate_acquire_async_ex(
                gate_,
                opts_.group.native_handle(),
                opts_.ordinal,
                static_cast<slc_lane_class_t>(opts_.lane_class),
                est_bytes_,
                &raw_attrs,
                storage_.raw(),
                nullptr,
                &cq_rec_,
                &tok,
                &op);
            if (rc == SLC_PENDING) {
                return;
            }
            cq_disp_->unregister_cq_record(&cq_rec_);
            reg_guard.release();
            cq_usage_.release();
            deliver_result(rc, tok);
            return;
        }

        // Callback mode (optional resume_engine hop out of IN_CALLBACK)
        if (opts_.resume_engine != nullptr) {
            auto g = TrackedOpGuard::begin(opts_.resume_engine->native_handle());
            if (!g) {
                set_error(std::move(rcvr_), g.error());
                return;
            }
            resume_guard_ = std::move(*g);
        }

        slc_lease_token_t tok = 0u;
        slc_op_t op = nullptr;
        const slc_err_t rc = slc_gate_acquire_async_ex(
            gate_,
            opts_.group.native_handle(),
            opts_.ordinal,
            static_cast<slc_lane_class_t>(opts_.lane_class),
            est_bytes_,
            &raw_attrs,
            storage_.raw(),
            &GateAcquireOp::on_gate_complete,
            this,
            &tok,
            &op);
        if (rc == SLC_PENDING) {
            return;
        }
        if (resume_guard_.valid()) {
            (void)resume_guard_.end();
        }
        deliver_result(rc, tok);
    }

private:
    void deliver_result(slc_err_t rc, slc_lease_token_t tok) noexcept {
        if (rc == SLC_OK) {
            set_value(std::move(rcvr_), Lease::from_native(gate_, tok));
        } else if (rc == SLC_ERR_CANCELLED) {
            set_stopped(std::move(rcvr_));
        } else {
            set_error(std::move(rcvr_), from_raw_error(rc));
        }
    }

    static void resume_work(uint32_t, void*, void* ctx) noexcept {
        auto* self = static_cast<GateAcquireOp*>(ctx);
        self->deliver_result(self->pending_ec_, self->pending_tok_);
    }

    static void on_gate_complete(void* ctx, slc_err_t ec, slc_lease_token_t tok) noexcept {
        auto* self = static_cast<GateAcquireOp*>(ctx);
        if (self->resume_guard_.valid()) {
            self->pending_ec_ = ec;
            self->pending_tok_ = tok;
            const slc_engine_t eng = self->resume_guard_.release();
            const slc_priority_t raw_prio = to_raw_priority(
                self->opts_.resume_prio,
                PriorityFlags::completion_drain | PriorityFlags::scoped_slot);
            const slc_err_t post_rc = slc_engine_post_node(
                eng,
                self->resume_node_.raw(),
                raw_prio,
                static_cast<slc_lane_class_t>(self->opts_.lane_class),
                &GateAcquireOp::resume_work,
                self,
                nullptr);
            (void)slc_engine_track_op_end(eng);
            if (post_rc != SLC_OK) {
                if (ec == SLC_OK && tok != 0u) {
                    (void)slc_gate_release(self->gate_, tok);
                }
                self->deliver_result(post_rc, 0u);
            }
            return;
        }
        self->deliver_result(ec, tok);
    }

    static void cq_dispatch(ExecCqRecord* rec, const slc_cq_event_t* ev) noexcept {
        auto* self = static_cast<detail::OwnedExecCqRecord<GateAcquireOp>*>(rec)->owner;
        assert(ev != nullptr);
        const slc_err_t ec = ev->op_ec;
        const slc_lease_token_t tok = (ec == SLC_OK) ? ev->lease : 0u;
        self->cq_usage_.release();
        self->deliver_result(ec, tok);
    }

    OpStorage                                  storage_{};
    TaskNode                                   resume_node_{};
    TrackedOpGuard                             resume_guard_{};
    detail::OwnedExecCqRecord<GateAcquireOp>   cq_rec_{};
    detail::ExecCqUsageGuard                   cq_usage_{};
    slc_gate_t                                 gate_ = nullptr;
    int64_t                                    est_bytes_ = 0;
    GateAcquireOpts                            opts_{};
    ExecutionCqDispatcher*                     cq_disp_ = nullptr;
    slc_err_t                                  pending_ec_ = SLC_OK;
    slc_lease_token_t                          pending_tok_ = 0u;
    Rcvr                                       rcvr_;
};

class GateAcquireSender {
public:
    using sender_concept = sender_t;

    GateAcquireSender(slc_gate_t gate,
                      int64_t est_bytes,
                      GateAcquireOpts opts,
                      ExecutionCqDispatcher* cq_disp = nullptr) noexcept
        : gate_(gate), est_bytes_(est_bytes), opts_(opts), cq_disp_(cq_disp) {}

    template <typename Env>
    [[nodiscard]] static constexpr auto get_completion_signatures(Env&&) noexcept
        -> completion_signatures<set_value_t(Lease), set_error_t(Error), set_stopped_t()> {
        return {};
    }

    template <receiver R>
    [[nodiscard]] GateAcquireOp<std::remove_cvref_t<R>> connect(R&& r) const noexcept {
        return GateAcquireOp<std::remove_cvref_t<R>>(
            gate_, est_bytes_, opts_, cq_disp_, std::forward<R>(r));
    }

private:
    slc_gate_t             gate_ = nullptr;
    int64_t                est_bytes_ = 0;
    GateAcquireOpts        opts_{};
    ExecutionCqDispatcher* cq_disp_ = nullptr;
};

[[nodiscard]] inline GateAcquireSender async_acquire(
    GateRef gate, int64_t est_bytes, GateAcquireOpts opts = {}) noexcept {
    return GateAcquireSender(gate.native_handle(), est_bytes, opts, nullptr);
}

[[nodiscard]] inline GateAcquireSender async_acquire(
    ByteGate& gate, int64_t est_bytes, GateAcquireOpts opts = {}) noexcept {
    return GateAcquireSender(gate.native_handle(), est_bytes, opts, nullptr);
}

[[nodiscard]] inline GateAcquireSender async_acquire(
    GateRef gate,
    int64_t est_bytes,
    ExecutionCqDispatcher& cq_disp,
    GateAcquireOpts opts = {}) noexcept {
    return GateAcquireSender(gate.native_handle(), est_bytes, opts, &cq_disp);
}

[[nodiscard]] inline GateAcquireSender async_acquire(
    ByteGate& gate,
    int64_t est_bytes,
    ExecutionCqDispatcher& cq_disp,
    GateAcquireOpts opts = {}) noexcept {
    return GateAcquireSender(gate.native_handle(), est_bytes, opts, &cq_disp);
}

// --- async_acquire_permit(TokenResourceLane& / TokenLaneRef / TypedTokenResourceLane&) ---

struct PermitAcquireOpts {
    LaneClass lane_class    = LaneClass::fast;
    OpAttrs   attrs{};
    uint32_t  ordinal       = 0u;
    GroupRef  group{};
    bool      try_fast_path = true;
};

template <typename GuardT, typename Rcvr>
class PermitAcquireOp {
public:
    using operation_state_concept = operation_state_t;

    PermitAcquireOp(slc_lane_t lane,
                    ExecutionCqDispatcher* cq_disp,
                    PermitAcquireOpts opts,
                    Rcvr&& rcvr) noexcept
        : lane_(lane), cq_disp_(cq_disp), opts_(opts), rcvr_(std::move(rcvr)) {}

    PermitAcquireOp(const PermitAcquireOp&) = delete;
    PermitAcquireOp& operator=(const PermitAcquireOp&) = delete;
    PermitAcquireOp(PermitAcquireOp&&) = delete;
    PermitAcquireOp& operator=(PermitAcquireOp&&) = delete;

    void start() noexcept {
        if (lane_ == nullptr || cq_disp_ == nullptr) {
            set_error(std::move(rcvr_), Error::invalid_arg);
            return;
        }

        if (opts_.try_fast_path) {
            slc_lane_permit_t p{};
            const slc_err_t try_rc = slc_lane_try_acquire_permit(
                lane_,
                opts_.group.native_handle(),
                opts_.ordinal,
                static_cast<slc_lane_class_t>(opts_.lane_class),
                &p);
            if (try_rc == SLC_OK) {
                set_value(std::move(rcvr_), make_guard(p));
                return;
            }
            if (try_rc == SLC_ERR_CANCELLED) {
                set_stopped(std::move(rcvr_));
                return;
            }
            if (try_rc != SLC_ERR_BUSY) {
                set_error(std::move(rcvr_), from_raw_error(try_rc));
                return;
            }
        }

        if (!cq_usage_.try_acquire(cq_disp_)) {
            set_error(std::move(rcvr_), Error::engine_closing);
            return;
        }
        if (!cq_disp_->valid()) {
            cq_usage_.release();
            set_error(std::move(rcvr_), Error::invalid_arg);
            return;
        }

        slc_op_attrs_t raw_attrs{};
        const Status attr_st = opts_.attrs.to_raw(raw_attrs);
        if (!attr_st) {
            cq_usage_.release();
            set_error(std::move(rcvr_), attr_st.error());
            return;
        }
        raw_attrs.cq_or_null = cq_disp_->cq_ref().native_handle();
        cq_rec_.owner = this;
        cq_rec_.dispatch_fn = &PermitAcquireOp::cq_dispatch;

        detail::ExecCqUsageGuard reg_guard;
        reg_guard.acquire_additional_unchecked(cq_disp_);
        cq_disp_->register_cq_record(&cq_rec_);

        slc_lane_permit_t p{};
        slc_op_t op = nullptr;
        const slc_err_t rc = slc_lane_acquire_permit_async(
            lane_,
            opts_.group.native_handle(),
            opts_.ordinal,
            static_cast<slc_lane_class_t>(opts_.lane_class),
            &raw_attrs,
            storage_.raw(),
            &cq_rec_,
            &p,
            &op);
        if (rc == SLC_PENDING) {
            return;
        }
        cq_disp_->unregister_cq_record(&cq_rec_);
        reg_guard.release();
        cq_usage_.release();
        if (rc == SLC_OK) {
            set_value(std::move(rcvr_), make_guard(p));
        } else if (rc == SLC_ERR_CANCELLED) {
            set_stopped(std::move(rcvr_));
        } else {
            set_error(std::move(rcvr_), from_raw_error(rc));
        }
    }

private:
    [[nodiscard]] GuardT make_guard(const slc_lane_permit_t& p) const noexcept {
        if constexpr (std::is_same_v<GuardT, PermitGuard>) {
            return PermitGuard::from_native(lane_, p);
        } else {
            return GuardT::adopt_native_unchecked(lane_, p);
        }
    }

    static void cq_dispatch(ExecCqRecord* rec, const slc_cq_event_t* ev) noexcept {
        auto* self = static_cast<detail::OwnedExecCqRecord<PermitAcquireOp>*>(rec)->owner;
        assert(ev != nullptr);
        const slc_err_t ec = ev->op_ec;
        slc_lane_permit_t p{};
        slc_err_t decode_rc = SLC_OK;
        if (ec == SLC_OK) {
            decode_rc = slc_cq_event_extract_permit(ev, &p);
        }
        self->cq_usage_.release();
        if (ec == SLC_OK && decode_rc == SLC_OK) {
            set_value(std::move(self->rcvr_), self->make_guard(p));
        } else if (ec == SLC_ERR_CANCELLED) {
            set_stopped(std::move(self->rcvr_));
        } else {
            set_error(std::move(self->rcvr_), from_raw_error(ec == SLC_OK ? decode_rc : ec));
        }
    }

    OpStorage                                   storage_{};
    detail::OwnedExecCqRecord<PermitAcquireOp>  cq_rec_{};
    detail::ExecCqUsageGuard                    cq_usage_{};
    slc_lane_t                                  lane_ = nullptr;
    ExecutionCqDispatcher*                      cq_disp_ = nullptr;
    PermitAcquireOpts                           opts_{};
    Rcvr                                        rcvr_;
};

template <typename GuardT>
class PermitAcquireSender {
public:
    using sender_concept = sender_t;

    PermitAcquireSender(slc_lane_t lane,
                        ExecutionCqDispatcher* cq_disp,
                        PermitAcquireOpts opts) noexcept
        : lane_(lane), cq_disp_(cq_disp), opts_(opts) {}

    template <typename Env>
    [[nodiscard]] static constexpr auto get_completion_signatures(Env&&) noexcept
        -> completion_signatures<set_value_t(GuardT), set_error_t(Error), set_stopped_t()> {
        return {};
    }

    template <receiver R>
    [[nodiscard]] PermitAcquireOp<GuardT, std::remove_cvref_t<R>> connect(R&& r) const noexcept {
        return PermitAcquireOp<GuardT, std::remove_cvref_t<R>>(
            lane_, cq_disp_, opts_, std::forward<R>(r));
    }

private:
    slc_lane_t             lane_ = nullptr;
    ExecutionCqDispatcher* cq_disp_ = nullptr;
    PermitAcquireOpts      opts_{};
};

[[nodiscard]] inline PermitAcquireSender<PermitGuard> async_acquire_permit(
    TokenLaneRef lane,
    ExecutionCqDispatcher& cq_disp,
    PermitAcquireOpts opts = {}) noexcept {
    return PermitAcquireSender<PermitGuard>(lane.native_handle(), &cq_disp, opts);
}

[[nodiscard]] inline PermitAcquireSender<PermitGuard> async_acquire_permit(
    TokenResourceLane& lane,
    ExecutionCqDispatcher& cq_disp,
    PermitAcquireOpts opts = {}) noexcept {
    return PermitAcquireSender<PermitGuard>(lane.native_handle(), &cq_disp, opts);
}

template <typename PermitT>
[[nodiscard]] inline PermitAcquireSender<TypedPermitGuard<PermitT>> async_acquire_permit(
    TypedTokenResourceLane<PermitT>& lane,
    ExecutionCqDispatcher& cq_disp,
    PermitAcquireOpts opts = {}) noexcept {
    return PermitAcquireSender<TypedPermitGuard<PermitT>>(lane.native_handle(), &cq_disp, opts);
}

// Compile-time guidance: slc_lane_acquire_permit_async is strictly Token-Mode (CQ-only).
// Use TokenResourceLane / TokenLaneRef / TypedTokenResourceLane<T> instead of ResourceLane.
inline void async_acquire_permit(
    ResourceLane&, ExecutionCqDispatcher&, PermitAcquireOpts = {}) = delete;

// ============================================================================
// 5. Zero-Alloc Combinators: then, upon_error (with pipe operator |)
// ============================================================================

namespace detail {

template <typename Fn, typename Tuple>
struct InvokeResultFromTuple;

template <typename Fn, typename... Args>
struct InvokeResultFromTuple<Fn, std::tuple<Args...>> {
    static constexpr bool is_nothrow = std::is_nothrow_invocable_v<Fn, Args...>;
    using type = std::invoke_result_t<Fn, Args...>;
};

template <typename Fn, typename Tuple, bool IsVoid>
struct ThenSig;

template <typename Fn, typename Tuple>
struct ThenSig<Fn, Tuple, true> {
    using type = completion_signatures<set_value_t(), set_error_t(Error), set_stopped_t()>;
};

template <typename Fn, typename Tuple>
struct ThenSig<Fn, Tuple, false> {
    using type = completion_signatures<
        set_value_t(typename InvokeResultFromTuple<Fn, Tuple>::type),
        set_error_t(Error),
        set_stopped_t()>;
};

template <typename Rcvr, typename Fn>
struct ThenReceiver {
    using receiver_concept = receiver_t;

    Rcvr rcvr;
    Fn   fn;

    template <typename... Args>
    void set_value(Args&&... args) && noexcept {
        static_assert(std::is_nothrow_invocable_v<Fn, Args&&...>,
                      "sluice::execution::then callable must be noexcept");
        using Ret = std::invoke_result_t<Fn, Args&&...>;
        if constexpr (std::is_void_v<Ret>) {
            std::move(fn)(std::forward<Args>(args)...);
            ::sluice::execution::set_value(std::move(rcvr));
        } else {
            ::sluice::execution::set_value(
                std::move(rcvr), std::move(fn)(std::forward<Args>(args)...));
        }
    }

    void set_error(Error e) && noexcept {
        ::sluice::execution::set_error(std::move(rcvr), e);
    }

    void set_stopped() && noexcept {
        ::sluice::execution::set_stopped(std::move(rcvr));
    }
};

template <typename PrevSndr, typename Fn, typename Rcvr>
class ThenOp {
public:
    using operation_state_concept = operation_state_t;
    using InnerRcvr = ThenReceiver<Rcvr, Fn>;
    using InnerOp   = decltype(connect(std::declval<PrevSndr>(), std::declval<InnerRcvr>()));

    ThenOp(PrevSndr&& prev, Fn&& fn, Rcvr&& rcvr) noexcept
        : inner_(connect(std::move(prev), InnerRcvr{std::move(rcvr), std::move(fn)})) {}

    ThenOp(const ThenOp&) = delete;
    ThenOp& operator=(const ThenOp&) = delete;
    ThenOp(ThenOp&&) = delete;
    ThenOp& operator=(ThenOp&&) = delete;

    void start() noexcept {
        ::sluice::execution::start(inner_);
    }

private:
    InnerOp inner_;
};

template <typename PrevSndr, typename Fn>
class ThenSender {
public:
    using sender_concept = sender_t;

    ThenSender(PrevSndr&& prev, Fn&& fn) noexcept
        : prev_(std::move(prev)), fn_(std::move(fn)) {}

    template <typename Env>
    [[nodiscard]] static constexpr auto get_completion_signatures(Env&&) noexcept {
        using ValTuple = ValueTupleOf<PrevSndr, Env>;
        using Ret = typename InvokeResultFromTuple<Fn, ValTuple>::type;
        return typename ThenSig<Fn, ValTuple, std::is_void_v<Ret>>::type{};
    }

    template <receiver R>
    [[nodiscard]] ThenOp<PrevSndr, Fn, std::remove_cvref_t<R>> connect(R&& r) && noexcept {
        return ThenOp<PrevSndr, Fn, std::remove_cvref_t<R>>(
            std::move(prev_), std::move(fn_), std::forward<R>(r));
    }

private:
    PrevSndr prev_;
    Fn       fn_;
};

template <typename Fn>
struct ThenAdaptor {
    Fn fn;

    template <sender S>
    [[nodiscard]] friend auto operator|(S&& sndr, ThenAdaptor&& ad) noexcept {
        static_assert(
            InvokeResultFromTuple<Fn, ValueTupleOf<std::remove_cvref_t<S>>>::is_nothrow,
            "sluice::execution::then callable must be noexcept for sender's value types");
        return ThenSender<std::remove_cvref_t<S>, Fn>(
            std::forward<S>(sndr), std::move(ad.fn));
    }
};

template <typename Rcvr, typename Fn>
struct UponErrorReceiver {
    using receiver_concept = receiver_t;

    Rcvr rcvr;
    Fn   fn;

    template <typename... Args>
    void set_value(Args&&... args) && noexcept {
        ::sluice::execution::set_value(std::move(rcvr), std::forward<Args>(args)...);
    }

    void set_error(Error e) && noexcept {
        static_assert(std::is_nothrow_invocable_v<Fn, Error>,
                      "sluice::execution::upon_error callable must be noexcept");
        using Ret = std::invoke_result_t<Fn, Error>;
        if constexpr (std::is_void_v<Ret>) {
            std::move(fn)(e);
            ::sluice::execution::set_value(std::move(rcvr));
        } else {
            ::sluice::execution::set_value(std::move(rcvr), std::move(fn)(e));
        }
    }

    void set_stopped() && noexcept {
        ::sluice::execution::set_stopped(std::move(rcvr));
    }
};

template <typename PrevSndr, typename Fn, typename Rcvr>
class UponErrorOp {
public:
    using operation_state_concept = operation_state_t;
    using InnerRcvr = UponErrorReceiver<Rcvr, Fn>;
    using InnerOp   = decltype(connect(std::declval<PrevSndr>(), std::declval<InnerRcvr>()));

    UponErrorOp(PrevSndr&& prev, Fn&& fn, Rcvr&& rcvr) noexcept
        : inner_(connect(std::move(prev), InnerRcvr{std::move(rcvr), std::move(fn)})) {}

    UponErrorOp(const UponErrorOp&) = delete;
    UponErrorOp& operator=(const UponErrorOp&) = delete;
    UponErrorOp(UponErrorOp&&) = delete;
    UponErrorOp& operator=(UponErrorOp&&) = delete;

    void start() noexcept {
        ::sluice::execution::start(inner_);
    }

private:
    InnerOp inner_;
};

template <typename PrevSndr, typename Fn>
class UponErrorSender {
public:
    using sender_concept = sender_t;

    UponErrorSender(PrevSndr&& prev, Fn&& fn) noexcept
        : prev_(std::move(prev)), fn_(std::move(fn)) {}

    template <typename Env>
    [[nodiscard]] static constexpr auto get_completion_signatures(Env&&) noexcept {
        return CompletionSigsOf<PrevSndr, Env>{};
    }

    template <receiver R>
    [[nodiscard]] UponErrorOp<PrevSndr, Fn, std::remove_cvref_t<R>> connect(R&& r) && noexcept {
        return UponErrorOp<PrevSndr, Fn, std::remove_cvref_t<R>>(
            std::move(prev_), std::move(fn_), std::forward<R>(r));
    }

private:
    PrevSndr prev_;
    Fn       fn_;
};

template <typename Fn>
struct UponErrorAdaptor {
    Fn fn;

    template <sender S>
    [[nodiscard]] friend auto operator|(S&& sndr, UponErrorAdaptor&& ad) noexcept {
        static_assert(std::is_nothrow_invocable_v<Fn, Error>,
                      "sluice::execution::upon_error callable must be noexcept(Error)");
        return UponErrorSender<std::remove_cvref_t<S>, Fn>(
            std::forward<S>(sndr), std::move(ad.fn));
    }
};

} // namespace detail

template <sender S, typename Fn>
[[nodiscard]] inline detail::ThenSender<std::remove_cvref_t<S>, std::decay_t<Fn>> then(
    S&& sndr, Fn&& fn) noexcept {
    static_assert(
        detail::InvokeResultFromTuple<std::decay_t<Fn>, detail::ValueTupleOf<std::remove_cvref_t<S>>>::is_nothrow,
        "sluice::execution::then callable must be noexcept for sender's value types");
    return detail::ThenSender<std::remove_cvref_t<S>, std::decay_t<Fn>>(
        std::forward<S>(sndr), std::forward<Fn>(fn));
}

template <typename Fn>
[[nodiscard]] inline detail::ThenAdaptor<std::decay_t<Fn>> then(Fn&& fn) noexcept {
    return detail::ThenAdaptor<std::decay_t<Fn>>{std::forward<Fn>(fn)};
}

template <sender S, typename Fn>
[[nodiscard]] inline detail::UponErrorSender<std::remove_cvref_t<S>, std::decay_t<Fn>> upon_error(
    S&& sndr, Fn&& fn) noexcept {
    static_assert(std::is_nothrow_invocable_v<std::decay_t<Fn>, Error>,
                  "sluice::execution::upon_error callable must be noexcept(Error)");
    return detail::UponErrorSender<std::remove_cvref_t<S>, std::decay_t<Fn>>(
        std::forward<S>(sndr), std::forward<Fn>(fn));
}

template <typename Fn>
[[nodiscard]] inline detail::UponErrorAdaptor<std::decay_t<Fn>> upon_error(Fn&& fn) noexcept {
    return detail::UponErrorAdaptor<std::decay_t<Fn>>{std::forward<Fn>(fn)};
}

// ============================================================================
// 6. sync_wait with Non-Blocking Callback Law Guard & B02 Retirement Barrier
// ============================================================================

namespace detail {

template <typename ResultT>
struct SyncWaitState {
    SlotStorage<ResultT>   result{};
    std::atomic<uint32_t>  done{0u};
    std::atomic<uint32_t>  notifier_retired{0u};
    std::atomic<uint32_t>* wake_epoch = nullptr;

    void finish() noexcept {
        std::atomic<uint32_t>* const epoch = wake_epoch;
        done.store(1u, std::memory_order_release);
        if (epoch != nullptr) {
            epoch->fetch_add(1u, std::memory_order_seq_cst);
            wake_notify_all_u32(*epoch);
        } else {
            wake_notify_one_u32(done);
        }
        notifier_retired.store(1u, std::memory_order_release);
    }

    void wait_retired() const noexcept {
        while (notifier_retired.load(std::memory_order_acquire) == 0u) {
            cpu_relax();
        }
    }
};

template <typename ResultT>
struct SyncWaitReceiver {
    using receiver_concept = receiver_t;

    SyncWaitState<ResultT>* state = nullptr;

    void set_value() && noexcept {
        if constexpr (std::is_same_v<ResultT, Status>) {
            state->result.emplace(Status::ok());
        } else {
            state->result.emplace(ResultT{});
        }
        state->finish();
    }

    template <typename T>
    void set_value(T&& v) && noexcept {
        state->result.emplace(in_place, std::forward<T>(v));
        state->finish();
    }

    template <typename T0, typename T1, typename... Rest>
    void set_value(T0&& v0, T1&& v1, Rest&&... rest) && noexcept {
        state->result.emplace(
            in_place, std::make_tuple(std::forward<T0>(v0), std::forward<T1>(v1), std::forward<Rest>(rest)...));
        state->finish();
    }

    void set_error(Error e) && noexcept {
        if constexpr (std::is_same_v<ResultT, Status>) {
            state->result.emplace(Status(e));
        } else {
            state->result.emplace(unexpect, e);
        }
        state->finish();
    }

    void set_stopped() && noexcept {
        if constexpr (std::is_same_v<ResultT, Status>) {
            state->result.emplace(Status(Error::cancelled));
        } else {
            state->result.emplace(unexpect, Error::cancelled);
        }
        state->finish();
    }
};

[[nodiscard]] inline bool sync_wait_would_deadlock() noexcept {
    const uint32_t flags = slc_thread_context_flags();
    constexpr uint32_t kForbidden =
        SLC_THREAD_CTX_IN_WORKER | SLC_THREAD_CTX_IN_CALLBACK | SLC_THREAD_CTX_IN_TIMER;
    return (flags & kForbidden) != 0u || tls_exec_cq_drain_depth() > 0u;
}

template <typename ResultT>
[[nodiscard]] inline ResultT make_sync_wait_error(Error e) noexcept {
    if constexpr (std::is_same_v<ResultT, Status>) {
        return Status(e);
    } else {
        return ResultT(unexpect, e);
    }
}

} // namespace detail

template <sender S>
[[nodiscard]] inline auto sync_wait(S&& sndr) noexcept
    -> detail::SyncWaitResultOf<std::remove_cvref_t<S>> {
    using ResultT = detail::SyncWaitResultOf<std::remove_cvref_t<S>>;
    if (detail::sync_wait_would_deadlock()) {
        return detail::make_sync_wait_error<ResultT>(Error::would_deadlock);
    }

    detail::SyncWaitState<ResultT> state{};
    auto op = connect(std::forward<S>(sndr), detail::SyncWaitReceiver<ResultT>{&state});
    start(op);

    while (state.done.load(std::memory_order_acquire) == 0u) {
        detail::wait_u32_eq(state.done, 0u);
    }
    state.wait_retired();
    return state.result.take();
}

template <sender S>
[[nodiscard]] inline auto sync_wait(S&& sndr, ExecutionCqDispatcher& cq_disp) noexcept
    -> detail::SyncWaitResultOf<std::remove_cvref_t<S>> {
    using ResultT = detail::SyncWaitResultOf<std::remove_cvref_t<S>>;
    if (detail::sync_wait_would_deadlock()) {
        return detail::make_sync_wait_error<ResultT>(Error::would_deadlock);
    }
    if (!cq_disp.valid()) {
        return detail::make_sync_wait_error<ResultT>(Error::invalid_arg);
    }

    detail::SyncWaitState<ResultT> state{};
    state.wake_epoch = &cq_disp.wake_epoch();
    auto op = connect(std::forward<S>(sndr), detail::SyncWaitReceiver<ResultT>{&state});
    start(op);

    while (state.done.load(std::memory_order_acquire) == 0u) {
        const auto d_exp = cq_disp.drain_once();
        if (!d_exp.has_value()) {
            // Drain failed while op is still active; fall back to spinning until retired?
            // Wait for completion if already signalled; otherwise report error after retirement.
            if (state.done.load(std::memory_order_acquire) != 0u) {
                break;
            }
            detail::cpu_relax();
        }
        if (state.done.load(std::memory_order_acquire) == 0u) {
            detail::cpu_relax();
        }
    }
    state.wait_retired();
    return state.result.take();
}

} // namespace execution
} // namespace sluice

#endif // SLUICE_EXECUTION_HPP
