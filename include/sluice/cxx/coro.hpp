#ifndef SLUICE_CXX_CORO_HPP
#define SLUICE_CXX_CORO_HPP

#if !defined(__cpp_impl_coroutine) || (__cpp_impl_coroutine < 201902L)
#  error "<sluice/cxx/coro.hpp> requires C++20 coroutines (-std=c++20 / /std:c++20)."
#endif

#include <sluice/cxx.hpp>

#include <atomic>
#include <cassert>
#include <coroutine>
#include <cstddef>
#include <cstdint>
#include <memory>
#include <new>
#include <tuple>
#include <type_traits>
#include <utility>

#if !defined(__cpp_lib_coroutine) || (__cpp_lib_coroutine < 201902L)
#  error "<sluice/cxx/coro.hpp> requires standard library <coroutine> support (__cpp_lib_coroutine >= 201902L)."
#endif

// B05-R2-01 hard guard: callers must never predefine capability macros to force-enable unverified
// atomic::notify_all backends (e.g. Darwin GCC 14 libstdc++ non-futex _M_mtx path).
// To force-disable consistently across all TUs, define:
//   -DSLUICE_CXX_DISABLE_ATOMIC_WAIT=1 or -DSLUICE_CXX_DISABLE_LOCKFREE_WAKE_NOTIFY=1
#if defined(SLUICE_CXX_HAS_ATOMIC_WAIT)
#  error "Do not predefine SLUICE_CXX_HAS_ATOMIC_WAIT directly; " \
         "define -DSLUICE_CXX_DISABLE_ATOMIC_WAIT=1 consistently across all TUs to force-disable."
#endif
#if defined(SLUICE_CXX_HAS_LOCKFREE_WAKE_NOTIFY)
#  error "Do not predefine SLUICE_CXX_HAS_LOCKFREE_WAKE_NOTIFY directly; " \
         "define -DSLUICE_CXX_DISABLE_LOCKFREE_WAKE_NOTIFY=1 consistently across all TUs to force-disable."
#endif

// Gate 1: Application-thread blocking atomic::wait (used only by non-CQ sync_wait(task)).
#if (!defined(SLUICE_CXX_DISABLE_ATOMIC_WAIT) || !SLUICE_CXX_DISABLE_ATOMIC_WAIT) && \
    defined(__cpp_lib_atomic_wait) && (__cpp_lib_atomic_wait >= 201907L)
#  define SLUICE_CXX_HAS_ATOMIC_WAIT 1
#else
#  define SLUICE_CXX_HAS_ATOMIC_WAIT 0
#endif

// Gate 2: Verified lock-free atomic::notify_all / atomic::wait pair safe inside
// L0 CompletionQueue::wake_fn and CancelSource::request_cancel (zero user-space mutexes):
//   (1) Linux + libstdc++ with _GLIBCXX_HAVE_PLATFORM_WAIT (kernel futex)
//   (2) Linux / macOS + libc++ >= 14000 (kernel futex / Darwin __ulock_wait & __ulock_wake)
// Explicitly 0 on Darwin GCC libstdc++, MinGW libstdc++, and MSVC STL (until verified).
#if (!defined(SLUICE_CXX_DISABLE_LOCKFREE_WAKE_NOTIFY) || !SLUICE_CXX_DISABLE_LOCKFREE_WAKE_NOTIFY) && \
    SLUICE_CXX_HAS_ATOMIC_WAIT && ( \
        (defined(__GLIBCXX__) && defined(__linux__) && defined(_GLIBCXX_HAVE_PLATFORM_WAIT)) || \
        (defined(_LIBCPP_VERSION) && (_LIBCPP_VERSION >= 14000) && (defined(__linux__) || defined(__APPLE__))) )
#  define SLUICE_CXX_HAS_LOCKFREE_WAKE_NOTIFY 1
#else
#  define SLUICE_CXX_HAS_LOCKFREE_WAKE_NOTIFY 0
#endif

// M04-R2-01 + F5: Default heap path for coroutine frames requires BOTH heap allocation allowed
// (checking both SLUICE_CXX_FORBID_HEAP_ALLOC and SLUICE_CXX_HEAP_ALLOC_FORBIDDEN from error.hpp:16-20)
// AND C++17 aligned-new support (__cpp_aligned_new >= 201606L) so 64B alignment is never degraded.
#if (defined(SLUICE_CXX_FORBID_HEAP_ALLOC) && SLUICE_CXX_FORBID_HEAP_ALLOC) || \
    SLUICE_CXX_HEAP_ALLOC_FORBIDDEN || \
    !defined(__cpp_aligned_new) || (__cpp_aligned_new < 201606L)
#  define SLUICE_CXX_CORO_DEFAULT_HEAP_ENABLED 0
#else
#  define SLUICE_CXX_CORO_DEFAULT_HEAP_ENABLED 1
#endif

// Optional test-only synchronization barrier hooks (no-op in normal builds).
#ifndef SLUICE_CORO_TEST_AFTER_SYNC_WAIT_DONE
#  define SLUICE_CORO_TEST_AFTER_SYNC_WAIT_DONE() ((void)0)
#endif
#ifndef SLUICE_CORO_TEST_AFTER_LAUNCH_RESUME
#  define SLUICE_CORO_TEST_AFTER_LAUNCH_RESUME() ((void)0)
#endif
#ifndef SLUICE_CORO_TEST_BEFORE_PRUNED_B_RELEASE
#  define SLUICE_CORO_TEST_BEFORE_PRUNED_B_RELEASE() ((void)0)
#endif
#ifndef SLUICE_CORO_TEST_ON_PRUNED_A_RELEASE
#  define SLUICE_CORO_TEST_ON_PRUNED_A_RELEASE() ((void)0)
#endif
#ifndef SLUICE_CORO_TEST_AFTER_PRUNED_B_RELEASE
#  define SLUICE_CORO_TEST_AFTER_PRUNED_B_RELEASE(prev_val) ((void)(prev_val))
#endif
#ifndef SLUICE_CORO_TEST_AFTER_OP_ARMED
#  define SLUICE_CORO_TEST_AFTER_OP_ARMED() ((void)0)
#endif
#ifndef SLUICE_CORO_TEST_ON_AWAIT_READY_CANCEL
#  define SLUICE_CORO_TEST_ON_AWAIT_READY_CANCEL() ((void)0)
#endif
#ifndef SLUICE_CORO_TEST_ON_SUSPEND_T1B_CANCEL
#  define SLUICE_CORO_TEST_ON_SUSPEND_T1B_CANCEL() ((void)0)
#endif

namespace sluice {
namespace cxx {
namespace coro {

// ============================================================================
// 0. Forward Declarations & Low-Level Synchronization Helpers
// ============================================================================

class CancelSource;
class CancelToken;
class CancelCallbackNode;
struct EngineScheduler;
class CoroCqDispatcher;
template <typename ResumeTarget>
class GateAcquireAwaiter;
template <typename PermitT>
class TokenPermitAwaiter;
template <typename LeafFn, typename ResumeTarget, typename PermitT>
class LaneRunAwaiter;
class GroupDrainAwaiter;
class CommitterDoneAwaiter;
struct CoroEnv;

template <typename T = void>
class [[nodiscard]] Task;

template <typename T, typename E = Error>
using ExpectedTask = Task<Expected<T, E>>;

using StatusTask = ExpectedTask<void, Error>;

// B10: Maximum supported coroutine frame alignment (64B = cache line / AVX-512).
inline constexpr std::size_t kMaxFrameAlignment = 64u;

static_assert((kMaxFrameAlignment & (kMaxFrameAlignment - 1u)) == 0u,
              "kMaxFrameAlignment must be a power of two");
static_assert(kMaxFrameAlignment >= alignof(std::max_align_t),
              "kMaxFrameAlignment must be >= alignof(std::max_align_t)");
static_assert(kMaxFrameAlignment >= ::sluice::cxx::detail::kDefaultNewAlignment,
              "kMaxFrameAlignment must be >= __STDCPP_DEFAULT_NEW_ALIGNMENT__");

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

inline void sync_wait_notify_one_u32(std::atomic<uint32_t>& a) noexcept {
#if SLUICE_CXX_HAS_ATOMIC_WAIT
    a.notify_one();
#else
    (void)a;
#endif
}

inline void cq_wake_notify_all_u32(std::atomic<uint32_t>& a) noexcept {
#if SLUICE_CXX_HAS_LOCKFREE_WAKE_NOTIFY
    a.notify_all();
#else
    (void)a;
#endif
}

struct ScopedCoroDestroy {
    std::coroutine_handle<> h{};

    ScopedCoroDestroy() noexcept = default;
    explicit ScopedCoroDestroy(std::coroutine_handle<> handle) noexcept : h(handle) {}
    ScopedCoroDestroy(const ScopedCoroDestroy&) = delete;
    ScopedCoroDestroy& operator=(const ScopedCoroDestroy&) = delete;

    ~ScopedCoroDestroy() noexcept {
        if (h != nullptr) {
            h.destroy();
            h = nullptr;
        }
    }
};

// M06-R2-01: Library-level Error return channel applies ONLY to Expected<U, Error> (including Status).
// Non-Error Expected<U, AppErr> and plain Task<T>/Task<void> route to fatal_dtor_error.
template <typename T>
struct IsSluiceErrorExpected : std::false_type {};

template <typename U>
struct IsSluiceErrorExpected<Expected<U, Error>> : std::true_type {};

template <typename T>
inline constexpr bool is_sluice_error_expected_v = IsSluiceErrorExpected<T>::value;

template <typename T>
inline T return_coro_lib_error(const char* where, Error err) noexcept {
    if constexpr (is_sluice_error_expected_v<T>) {
        return T(unexpect, err);
    } else {
        ::sluice::cxx::detail::fatal_dtor_error(where, err);
    }
}

// B10-R2-01: Compute frame alignment requirement of a coroutine parameter.
// References (including implicit object ref and incomplete Fwd&) only store a pointer in the frame.
template <typename ParamT>
struct CoroParamFrameAlign {
    static constexpr std::size_t value = alignof(std::remove_cv_t<ParamT>);
};

template <typename ParamT>
struct CoroParamFrameAlign<ParamT&> {
    static constexpr std::size_t value = alignof(void*);
};

template <typename ParamT>
struct CoroParamFrameAlign<ParamT&&> {
    static constexpr std::size_t value = alignof(void*);
};

template <typename ParamT>
inline constexpr std::size_t coro_param_frame_align_v = CoroParamFrameAlign<ParamT>::value;

// F5 + P1-B2: Check whether coroutine parameter list supplies (std::allocator_arg_t, Arena&, ...)
// or (Obj&&, std::allocator_arg_t, Arena&, ...) for member coroutines.
// Enforces that whenever std::allocator_arg_t is present, the following Arena parameter MUST be
// a non-const lvalue reference (Arena&) so the footer never stores a dangling pointer to a
// by-value or temporary Arena wrapper. The referenced Arena must outlive the coroutine frame.
template <typename T>
struct IsNonConstLvalueRef : std::false_type {};

template <typename T>
struct IsNonConstLvalueRef<T&> : std::bool_constant<!std::is_const_v<T>> {};

template <typename T>
inline constexpr bool is_non_const_lvalue_ref_v = IsNonConstLvalueRef<T>::value;

template <typename... Args>
struct CoroAllocatorArgInfo {
    static constexpr bool has_tag = false;
    static constexpr bool arena_valid = true;
};

template <typename First>
struct CoroAllocatorArgInfo<First> {
    static constexpr bool has_tag = std::is_same_v<std::decay_t<First>, std::allocator_arg_t>;
    static constexpr bool arena_valid = !has_tag;
};

template <typename First, typename Second>
struct CoroAllocatorArgInfo<First, Second> {
    static constexpr bool first_is_tag =
        std::is_same_v<std::decay_t<First>, std::allocator_arg_t>;
    static constexpr bool second_is_tag =
        !first_is_tag && std::is_same_v<std::decay_t<Second>, std::allocator_arg_t>;
    static constexpr bool has_tag = first_is_tag || second_is_tag;
    static constexpr bool arena_valid =
        first_is_tag ? is_non_const_lvalue_ref_v<Second> : !second_is_tag;
};

template <typename First, typename Second, typename Third, typename... Rest>
struct CoroAllocatorArgInfo<First, Second, Third, Rest...> {
    static constexpr bool first_is_tag =
        std::is_same_v<std::decay_t<First>, std::allocator_arg_t>;
    static constexpr bool second_is_tag =
        !first_is_tag && std::is_same_v<std::decay_t<Second>, std::allocator_arg_t>;
    static constexpr bool has_tag = first_is_tag || second_is_tag;
    static constexpr bool arena_valid =
        first_is_tag  ? is_non_const_lvalue_ref_v<Second> :
        second_is_tag ? is_non_const_lvalue_ref_v<Third>  : true;
};

template <typename... Args>
inline constexpr bool coro_allocator_arena_valid_v = CoroAllocatorArgInfo<Args...>::arena_valid;

template <typename... Args>
inline constexpr bool coro_has_allocator_arg_v =
    CoroAllocatorArgInfo<Args...>::has_tag && CoroAllocatorArgInfo<Args...>::arena_valid;

struct FrameDeallocHeader {
    using FreeFn = void (*)(void* ctx, void* ptr, std::size_t total_sz) noexcept;
    FreeFn free_fn = nullptr;
    void*  ctx     = nullptr;
};

static_assert(kMaxFrameAlignment >= alignof(FrameDeallocHeader),
              "kMaxFrameAlignment must cover FrameDeallocHeader");

[[nodiscard]] constexpr std::size_t frame_footer_offset(std::size_t sz) noexcept {
    constexpr std::size_t a = alignof(FrameDeallocHeader);
    return (sz + (a - 1u)) & ~(a - 1u);
}

[[nodiscard]] constexpr std::size_t frame_total_bytes(std::size_t sz) noexcept {
    return frame_footer_offset(sz) + sizeof(FrameDeallocHeader);
}

template <typename Arena>
inline void arena_dealloc_trampoline(void* ctx, void* ptr, std::size_t total_sz) noexcept {
    static_cast<Arena*>(ctx)->deallocate(ptr, total_sz);
}

#if SLUICE_CXX_CORO_DEFAULT_HEAP_ENABLED
// M04-R2-01: Unsized aligned global delete is compatible with both sized and -fno-sized-deallocation.
inline void heap_dealloc_trampoline(void*, void* ptr, std::size_t /*total_sz*/) noexcept {
    ::operator delete(ptr, std::align_val_t{kMaxFrameAlignment});
}
#endif

template <typename Arena, typename = void>
struct CheckArenaAlignment {
    static constexpr bool ok = true;
};

template <typename Arena>
struct CheckArenaAlignment<Arena, std::void_t<decltype(Arena::kAlignment)>> {
    static constexpr bool ok = (Arena::kAlignment >= kMaxFrameAlignment);
};

template <typename A, typename = void>
struct HasMemberCoAwait : std::false_type {};

template <typename A>
struct HasMemberCoAwait<A, std::void_t<decltype(std::declval<A>().operator co_await())>>
    : std::true_type {};

template <typename A, typename = void>
struct HasAdlCoAwait : std::false_type {};

template <typename A>
struct HasAdlCoAwait<A, std::void_t<decltype(operator co_await(std::declval<A>()))>>
    : std::true_type {};

template <typename T>
struct IsCoroutineHandle : std::false_type {};

template <typename P>
struct IsCoroutineHandle<std::coroutine_handle<P>> : std::true_type {};

template <typename R>
inline constexpr bool is_valid_await_suspend_result_v =
    std::is_void_v<R> ||
    std::is_same_v<std::remove_cv_t<R>, bool> ||
    IsCoroutineHandle<std::remove_cv_t<R>>::value;

template <typename T, typename PromiseT, typename = void>
struct HasAwaitSuspendValidResult : std::false_type {};

template <typename T, typename PromiseT>
struct HasAwaitSuspendValidResult<
    T,
    PromiseT,
    std::void_t<decltype(std::declval<std::remove_reference_t<T>&>().await_suspend(
        std::declval<std::coroutine_handle<PromiseT>>()))>>
    : std::bool_constant<is_valid_await_suspend_result_v<
          decltype(std::declval<std::remove_reference_t<T>&>().await_suspend(
              std::declval<std::coroutine_handle<PromiseT>>()))>> {};

template <typename T>
struct IsRaceableTaskValue : std::bool_constant<
    !std::is_reference_v<T> &&
    !std::is_array_v<T> &&
    !std::is_const_v<T> &&
    !std::is_volatile_v<T> &&
    (alignof(T) <= kMaxFrameAlignment) &&
    std::is_nothrow_move_constructible_v<T>> {};

template <>
struct IsRaceableTaskValue<void> : std::true_type {};

template <typename U>
struct IsRaceableTaskValue<Expected<U, Error>>
    : std::bool_constant<std::is_nothrow_move_constructible_v<Expected<U, Error>>> {};

template <typename U, typename CustomE>
struct IsRaceableTaskValue<Expected<U, CustomE>> : std::false_type {};

} // namespace detail

#if SLUICE_CXX_HAS_CONCEPTS
// ============================================================================
// 0b. C++20 Language-Level Concepts (zero <concepts> header dependency)
// ============================================================================

template <typename T, typename PromiseT = void>
concept Awaiter =
    !std::is_void_v<T> &&
    requires(std::remove_reference_t<T>& aw, std::coroutine_handle<PromiseT> h) {
        { aw.await_ready() ? 1 : 0 };
        aw.await_suspend(std::move(h));
        aw.await_resume();
    } &&
    detail::HasAwaitSuspendValidResult<T, PromiseT>::value;

template <typename T, typename PromiseT = void>
concept Awaitable =
    !std::is_void_v<T> &&
    ((detail::HasMemberCoAwait<T>::value &&
      requires(T&& t) {
          { std::forward<T>(t).operator co_await() } -> Awaiter<PromiseT>;
      }) ||
     (!detail::HasMemberCoAwait<T>::value && detail::HasAdlCoAwait<T>::value &&
      requires(T&& t) {
          { operator co_await(std::forward<T>(t)) } -> Awaiter<PromiseT>;
      }) ||
     (!detail::HasMemberCoAwait<T>::value && !detail::HasAdlCoAwait<T>::value &&
      Awaiter<T, PromiseT>));

template <typename Arena>
concept CoroFrameArena =
    !std::is_void_v<Arena> &&
    !std::is_const_v<std::remove_reference_t<Arena>> &&
    requires(std::remove_reference_t<Arena>& arena, std::size_t bytes, void* ptr) {
        { arena.allocate(bytes) } noexcept;
        { arena.deallocate(ptr, bytes) } noexcept;
    } &&
    std::is_same_v<
        decltype(std::declval<std::remove_reference_t<Arena>&>().allocate(std::size_t{})),
        void*>;

template <typename Fn, typename... Args>
concept NothrowCallable = std::is_nothrow_invocable_v<Fn, Args...>;

template <typename T>
concept RaceableTaskValue = detail::IsRaceableTaskValue<T>::value;
#endif

// ============================================================================
// 1. Zero-Polling Cancellation Protocol (CancelSource / CancelToken / StopTokenBridge)
// ============================================================================

class CancelToken {
public:
    constexpr CancelToken() noexcept = default;
    constexpr CancelToken(std::nullptr_t) noexcept {}

    [[nodiscard]] constexpr bool valid() const noexcept { return source_ != nullptr; }
    [[nodiscard]] constexpr explicit operator bool() const noexcept { return valid(); }
    [[nodiscard]] inline bool is_cancelled() const noexcept;
    [[nodiscard]] inline Error reason() const noexcept;
    [[nodiscard]] inline Status status() const noexcept;

private:
    friend class CancelSource;
    friend class CancelCallbackNode;
    constexpr explicit CancelToken(CancelSource* s) noexcept : source_(s) {}
    CancelSource* source_ = nullptr;
};

static_assert(sizeof(CancelToken) == sizeof(void*), "CancelToken must be pointer-sized");
static_assert(std::is_trivially_copyable_v<CancelToken>, "CancelToken must be trivially copyable");

class CancelCallbackNode {
public:
    using CallbackFn = void (*)(void* ctx) noexcept;

    CancelCallbackNode() noexcept = default;
    CancelCallbackNode(const CancelCallbackNode&) = delete;
    CancelCallbackNode& operator=(const CancelCallbackNode&) = delete;
    CancelCallbackNode(CancelCallbackNode&&) = delete;
    CancelCallbackNode& operator=(CancelCallbackNode&&) = delete;
    ~CancelCallbackNode() noexcept { unregister_impl(true); }

    [[nodiscard]] inline bool try_register(CancelToken token, CallbackFn fn, void* ctx) noexcept;
    inline void unregister() noexcept { unregister_impl(false); }

private:
    friend class CancelSource;
    inline void unregister_impl(bool is_dtor) noexcept;
    CancelSource*       source_ = nullptr;
    CancelCallbackNode* prev_   = nullptr;
    CancelCallbackNode* next_   = nullptr;
    CallbackFn          fn_     = nullptr;
    void*               ctx_    = nullptr;
    // 0 = idle, 1 = linked in CancelSource::head_/tail_, 2 = linked in CancelSource::unretired_head_.
    uint8_t             linked_ = 0u;
};

static_assert(sizeof(CancelCallbackNode) == 48u || sizeof(void*) != 8u,
              "CancelCallbackNode must be 48B on 64-bit platforms");

namespace detail {

struct ActiveCancelScope {
    ActiveCancelScope*        prev   = nullptr;
    const CancelSource*       source = nullptr;
    const CancelCallbackNode* node   = nullptr;

    static ActiveCancelScope*& tls_head() noexcept {
        thread_local ActiveCancelScope* head = nullptr;
        return head;
    }

    ActiveCancelScope(const CancelSource* s, const CancelCallbackNode* n) noexcept
        : prev(tls_head()), source(s), node(n) {
        tls_head() = this;
    }

    ActiveCancelScope(const ActiveCancelScope&) = delete;
    ActiveCancelScope& operator=(const ActiveCancelScope&) = delete;

    ~ActiveCancelScope() noexcept {
        tls_head() = prev;
    }

    static bool is_running_on_this_thread(const CancelSource* s,
                                          const CancelCallbackNode* target) noexcept {
        for (ActiveCancelScope* cur = tls_head(); cur != nullptr; cur = cur->prev) {
            if (cur->source == s && cur->node == target) {
                return true;
            }
        }
        return false;
    }
};

} // namespace detail

class CancelSource {
public:
    CancelSource() noexcept = default;
    CancelSource(const CancelSource&) = delete;
    CancelSource& operator=(const CancelSource&) = delete;
    CancelSource(CancelSource&&) = delete;
    CancelSource& operator=(CancelSource&&) = delete;

    ~CancelSource() noexcept {
        detail::SpinLockGuard lk(lock_);
        if (head_ != nullptr || active_cancels_ != 0u) {
            ::sluice::cxx::detail::fatal_dtor_error("CancelSource", Error::busy);
        }
        // P1-B3: Detach any already-fired, unretired nodes whose callbacks have completed so
        // outer-scope CancelCallbackNode destructors never dereference a destroyed CancelSource.
        while (unretired_head_ != nullptr) {
            CancelCallbackNode* const n = unretired_head_;
            unretired_head_ = n->next_;
            n->prev_ = nullptr;
            n->next_ = nullptr;
            n->linked_ = 0u;
            n->source_ = nullptr;
            n->fn_ = nullptr;
            n->ctx_ = nullptr;
        }
    }

    [[nodiscard]] CancelToken token() noexcept { return CancelToken(this); }
    [[nodiscard]] bool is_cancelled() const noexcept {
        return state_.load(std::memory_order_acquire) < 0;
    }

    [[nodiscard]] Error reason() const noexcept {
        const int32_t s = state_.load(std::memory_order_acquire);
        return (s < 0) ? from_raw_error(s) : Error::cancelled;
    }

    bool request_cancel(Error reason = Error::cancelled) noexcept {
        int32_t expected = 0;
        const int32_t raw_r = to_raw(reason);
        const int32_t code = (raw_r < 0) ? raw_r : SLC_ERR_CANCELLED;
        if (!state_.compare_exchange_strong(
                expected, code, std::memory_order_acq_rel, std::memory_order_acquire)) {
            return false;
        }

        while (lock_.test_and_set(std::memory_order_acquire)) {
            detail::cpu_relax();
        }
        ++active_cancels_;

        for (;;) {
            CancelCallbackNode* const node = head_;
            if (node == nullptr) {
                --active_cancels_;
                lock_.clear(std::memory_order_release);
                return true;
            }
            head_ = node->next_;
            if (head_ != nullptr) {
                head_->prev_ = nullptr;
            } else {
                tail_ = nullptr;
            }
            // P1-B3: Move dequeued node to unretired_head_ under lock_ before running callback.
            node->prev_ = nullptr;
            node->next_ = unretired_head_;
            if (unretired_head_ != nullptr) {
                unretired_head_->prev_ = node;
            }
            unretired_head_ = node;
            node->linked_ = 2u;

            const CancelCallbackNode::CallbackFn fn = node->fn_;
            void* const ctx = node->ctx_;
            running_node_ = node;
            lock_.clear(std::memory_order_release);

            // Hard rule: never dereference `node` after releasing lock_!
            {
                detail::ActiveCancelScope scope(this, node);
                if (fn != nullptr) {
                    fn(ctx);
                }
            }

            while (lock_.test_and_set(std::memory_order_acquire)) {
                detail::cpu_relax();
            }
            running_node_ = nullptr;
            cb_done_epoch_.fetch_add(1u, std::memory_order_release);
            lock_.clear(std::memory_order_release);

            detail::cq_wake_notify_all_u32(cb_done_epoch_);

            while (lock_.test_and_set(std::memory_order_acquire)) {
                detail::cpu_relax();
            }
        }
    }

private:
    friend class CancelCallbackNode;

    std::atomic<int32_t>  state_{0};
    std::atomic_flag      lock_ = ATOMIC_FLAG_INIT;
    CancelCallbackNode*   head_ = nullptr;
    CancelCallbackNode*   tail_ = nullptr;
    CancelCallbackNode*   unretired_head_ = nullptr;
    CancelCallbackNode*   running_node_ = nullptr;
    uint32_t              active_cancels_ = 0u;
    std::atomic<uint32_t> cb_done_epoch_{0u};
};

static_assert(sizeof(CancelSource) == 48u || sizeof(void*) != 8u,
              "CancelSource must be 48B on 64-bit platforms");

inline bool CancelToken::is_cancelled() const noexcept {
    return source_ != nullptr && source_->is_cancelled();
}

inline Error CancelToken::reason() const noexcept {
    return (source_ != nullptr) ? source_->reason() : Error::cancelled;
}

inline Status CancelToken::status() const noexcept {
    return is_cancelled() ? Status(reason()) : Status::ok();
}

inline bool CancelCallbackNode::try_register(CancelToken token, CallbackFn fn, void* ctx) noexcept {
    if (!token.valid() || fn == nullptr) {
        return true;
    }
    assert(source_ == nullptr && "CancelCallbackNode::try_register called before retirement");
    CancelSource* const src = token.source_;
    detail::SpinLockGuard lk(src->lock_);
    if (src->state_.load(std::memory_order_acquire) < 0) {
        return false;
    }
    source_ = src;
    fn_ = fn;
    ctx_ = ctx;
    linked_ = 1u;
    prev_ = src->tail_;
    next_ = nullptr;
    if (src->tail_ != nullptr) {
        src->tail_->next_ = this;
    } else {
        src->head_ = this;
    }
    src->tail_ = this;
    return true;
}

inline void CancelCallbackNode::unregister_impl(bool is_dtor) noexcept {
    CancelSource* const src = source_;
    if (src == nullptr) {
        return;
    }
    for (;;) {
        while (src->lock_.test_and_set(std::memory_order_acquire)) {
            detail::cpu_relax();
        }
        if (linked_ == 1u) {
            // Branch A: still linked in pending list (not yet dequeued by request_cancel).
            if (prev_ != nullptr) {
                prev_->next_ = next_;
            } else {
                src->head_ = next_;
            }
            if (next_ != nullptr) {
                next_->prev_ = prev_;
            } else {
                src->tail_ = prev_;
            }
            prev_ = nullptr;
            next_ = nullptr;
            linked_ = 0u;
            source_ = nullptr;
            fn_ = nullptr;
            ctx_ = nullptr;
            src->lock_.clear(std::memory_order_release);
            return;
        }
        if (src->running_node_ != this) {
            // Branch B: callback has already completed and retired.
            if (linked_ == 2u) {
                if (prev_ != nullptr) {
                    prev_->next_ = next_;
                } else {
                    src->unretired_head_ = next_;
                }
                if (next_ != nullptr) {
                    next_->prev_ = prev_;
                }
            }
            prev_ = nullptr;
            next_ = nullptr;
            linked_ = 0u;
            source_ = nullptr;
            fn_ = nullptr;
            ctx_ = nullptr;
            src->lock_.clear(std::memory_order_release);
            return;
        }
        // Branch C: callback is currently running for this node.
        if (detail::ActiveCancelScope::is_running_on_this_thread(src, this)) {
            if (is_dtor) {
                // P1-B3: Node is being destroyed inside its own callback on this thread;
                // unlink from unretired_head_ so ~CancelSource() never touches freed memory.
                if (linked_ == 2u) {
                    if (prev_ != nullptr) {
                        prev_->next_ = next_;
                    } else {
                        src->unretired_head_ = next_;
                    }
                    if (next_ != nullptr) {
                        next_->prev_ = prev_;
                    }
                }
                prev_ = nullptr;
                next_ = nullptr;
                linked_ = 0u;
                source_ = nullptr;
                fn_ = nullptr;
                ctx_ = nullptr;
            }
            // B03-R2-01: For explicit unregister() (is_dtor == false), do NOT clear source_
            // on same-thread reentrant self-unregister! If ownership is handed off to another
            // thread before fn(ctx) returns, the other thread must still wait until
            // running_node_ != this.
            src->lock_.clear(std::memory_order_release);
            return;
        }
        const uint32_t epoch = src->cb_done_epoch_.load(std::memory_order_acquire);
        src->lock_.clear(std::memory_order_release);
#if SLUICE_CXX_HAS_LOCKFREE_WAKE_NOTIFY
        src->cb_done_epoch_.wait(epoch, std::memory_order_acquire);
#else
        while (src->cb_done_epoch_.load(std::memory_order_acquire) == epoch) {
            detail::cpu_relax();
        }
#endif
    }
}

// Optional user customization point; coro.hpp never includes <stop_token> or modifies namespace std.
template <typename StopTokenT, typename CallbackFn>
struct StopCallbackTraits;

template <typename StopTokenT, template <typename> class StopCallbackTmpl>
class StopTokenBridge {
    struct Forwarder {
        CancelSource* src;
        Error         reason;
        void operator()() const noexcept {
            (void)src->request_cancel(reason);
        }
    };
    using CallbackT = StopCallbackTmpl<Forwarder>;

public:
    explicit StopTokenBridge(StopTokenT stop_tok, Error reason = Error::cancelled) noexcept
        : cb_(std::move(stop_tok), Forwarder{&source_, reason}) {}

    StopTokenBridge(const StopTokenBridge&) = delete;
    StopTokenBridge& operator=(const StopTokenBridge&) = delete;
    StopTokenBridge(StopTokenBridge&&) = delete;
    StopTokenBridge& operator=(StopTokenBridge&&) = delete;
    ~StopTokenBridge() noexcept = default; // Destroys cb_ before source_.

    [[nodiscard]] CancelToken token() noexcept { return source_.token(); }
    [[nodiscard]] CancelSource& source() noexcept { return source_; }

private:
    CancelSource source_{};
    CallbackT    cb_;
};

template <template <typename> class StopCallbackTmpl, typename StopTokenT>
[[nodiscard]] StopTokenBridge<std::decay_t<StopTokenT>, StopCallbackTmpl>
make_stop_token_bridge(StopTokenT&& tok, Error reason = Error::cancelled) noexcept {
    return StopTokenBridge<std::decay_t<StopTokenT>, StopCallbackTmpl>(
        std::forward<StopTokenT>(tok), reason);
}

// ============================================================================
// 2. Zero-TLS CoroEnv & CurrentEnvTag
// ============================================================================

struct CoroEnv {
    GroupRef          group{};
    uint32_t          ordinal = 0u;
    CancelToken       cancel{};
    EngineScheduler*  engine_sched = nullptr;
    CoroCqDispatcher* cq_disp = nullptr;
};

namespace detail {

struct CurrentEnvTag {};

// Track 3A (v0.8.2): Opt-in empty tag allowing awaiters to auto-inherit parent CoroEnv
// (e.g. CancelToken) without TLS or heap allocation.
struct EnvAwareTag {};

struct CurrentEnvAwaiter {
    const CoroEnv* env_ptr = nullptr;

    [[nodiscard]] constexpr bool await_ready() const noexcept { return true; }
    constexpr void await_suspend(std::coroutine_handle<>) const noexcept {}
    [[nodiscard]] const CoroEnv& await_resume() const noexcept {
        static constexpr CoroEnv kDefaultEnv{};
        return env_ptr != nullptr ? *env_ptr : kDefaultEnv;
    }
};

} // namespace detail

[[nodiscard]] constexpr detail::CurrentEnvTag current_env() noexcept {
    return {};
}

// ============================================================================
// 3. Built-In Zero-Heap CoroFramePool
// ============================================================================
// P1-M1: Thread-safe, zero-heap-allocation fixed-slot pool protected by a lightweight
// atomic_flag SpinLockGuard (not wait-free/lock-free CAS). Frame allocation/deallocation
// only happens on coroutine entry/destruction outside L0 callbacks, so L0 callbacks never
// contend on this spinlock.

template <std::size_t SlotBytes = 1024u,
          std::size_t SlotCount = 64u,
          std::size_t FrameAlign = kMaxFrameAlignment>
class CoroFramePool {
    static_assert(FrameAlign >= kMaxFrameAlignment && (FrameAlign & (FrameAlign - 1u)) == 0u,
                  "FrameAlign must be a power of two >= kMaxFrameAlignment (64B)");
    static_assert(SlotBytes >= sizeof(void*) && (SlotBytes % FrameAlign) == 0u,
                  "SlotBytes must be a multiple of FrameAlign");
    static_assert(SlotCount >= 1u, "SlotCount must be >= 1");

public:
    static constexpr std::size_t kAlignment = FrameAlign;

    CoroFramePool() noexcept {
        for (std::size_t i = SlotCount; i > 0u; --i) {
            unsigned char* const slot = storage_ + (i - 1u) * SlotBytes;
            ::new (static_cast<void*>(slot)) void*(free_head_);
            free_head_ = slot;
        }
    }

    CoroFramePool(const CoroFramePool&) = delete;
    CoroFramePool& operator=(const CoroFramePool&) = delete;
    CoroFramePool(CoroFramePool&&) = delete;
    CoroFramePool& operator=(CoroFramePool&&) = delete;

    ~CoroFramePool() noexcept {
        detail::SpinLockGuard lk(lock_);
        if (in_use_ != 0u) {
            ::sluice::cxx::detail::fatal_dtor_error("CoroFramePool", Error::busy);
        }
    }

    [[nodiscard]] void* allocate(std::size_t bytes) noexcept {
        if (bytes > SlotBytes) {
            return nullptr;
        }
        detail::SpinLockGuard lk(lock_);
        if (free_head_ == nullptr) {
            return nullptr;
        }
        void* const p = free_head_;
        free_head_ = *static_cast<void**>(p);
        ++in_use_;
        return p;
    }

    void deallocate(void* ptr, std::size_t /*bytes*/) noexcept {
        if (ptr == nullptr) {
            return;
        }
        detail::SpinLockGuard lk(lock_);
        assert(in_use_ > 0u && "CoroFramePool::deallocate underflow");
        ::new (ptr) void*(free_head_);
        free_head_ = ptr;
        --in_use_;
    }

    [[nodiscard]] std::size_t in_use() const noexcept {
        detail::SpinLockGuard lk(lock_);
        return in_use_;
    }

    [[nodiscard]] static constexpr std::size_t slot_bytes() noexcept { return SlotBytes; }
    [[nodiscard]] static constexpr std::size_t capacity() noexcept { return SlotCount; }

private:
    alignas(FrameAlign) unsigned char storage_[SlotCount * SlotBytes]{};
    mutable std::atomic_flag          lock_ = ATOMIC_FLAG_INIT;
    void*                             free_head_ = nullptr;
    std::size_t                       in_use_ = 0u;
};

// ============================================================================
// 4. Task<T>, TaskPromise<T>, UnwrapAwaiter, Symmetric Transfer & SyncWaitSignal
// ============================================================================

namespace detail {

inline constexpr uint8_t kCoroCreated = 0u;
inline constexpr uint8_t kCoroRunning = 1u;
inline constexpr uint8_t kCoroDone    = 2u;

enum class CompletionMode : uint8_t {
    none         = 0u,
    continuation = 1u,
    sync_wait    = 2u,
    group_child  = 3u,
};

// B02: Separate result visibility (done) from notifier retirement (notifier_retired).
struct SyncWaitSignal {
    std::atomic<uint32_t>  done{0u};
    std::atomic<uint32_t>  notifier_retired{0u};
    std::atomic<uint32_t>* wake_epoch = nullptr;
};

struct GroupChildHook {
    using FinishFn = std::coroutine_handle<> (*)(void* slot_ctx, std::coroutine_handle<> self) noexcept;
    FinishFn fn = nullptr;
    void*    slot_ctx = nullptr;
};

// Defers group-child destruction & completion callback until AFTER
// FinalAwaiter::await_suspend / UnwrapAwaiter::await_suspend has returned.
// Destroying `self` before returning std::coroutine_handle<> from await_suspend
// is UB in C++20 and triggers a real heap-UAF on MSVC x64 Debug (sret in frame).
struct GroupChildDestroyTrampoline {
    struct Node {
        Node*                    next = nullptr;
        void*                    self_addr = nullptr;
        GroupChildHook::FinishFn fn = nullptr;
        void*                    slot_ctx = nullptr;
    };

    struct State;

    struct Coro {
        struct Promise {
            static void* operator new(std::size_t sz, State* st) noexcept;
            static void operator delete(void*, std::size_t) noexcept {}

            static Coro get_return_object_on_allocation_failure() noexcept {
                return Coro{};
            }
            Coro get_return_object() noexcept {
                return Coro{std::coroutine_handle<Promise>::from_promise(*this)};
            }
            [[nodiscard]] constexpr std::suspend_always initial_suspend() const noexcept {
                return {};
            }
            [[nodiscard]] constexpr std::suspend_always final_suspend() const noexcept {
                return {};
            }
            void unhandled_exception() noexcept {
                ::sluice::cxx::detail::fatal_dtor_error(
                    "GroupChildDestroyTrampoline", Error::internal);
            }
            void return_void() noexcept {}
        };

        using promise_type = Promise;
        std::coroutine_handle<Promise> h{};
    };

    struct TransferAwaiter {
        std::coroutine_handle<> target{};
        [[nodiscard]] constexpr bool await_ready() const noexcept { return false; }
        [[nodiscard]] std::coroutine_handle<> await_suspend(
            std::coroutine_handle<>) const noexcept {
            return target != nullptr ? target : std::noop_coroutine();
        }
        constexpr void await_resume() const noexcept {}
    };

#if defined(_MSC_VER)
#  pragma warning(push)
#  pragma warning(disable : 4324)
#endif
    struct State {
        alignas(64) unsigned char            storage[4096]{};
        Node*                                head = nullptr;
        Node*                                tail = nullptr;
        std::coroutine_handle<Coro::Promise> h{};
        bool                                 running = false;

        // Intentionally omit ~State() so thread_local State is trivially
        // destructible (no TLS atexit destructor registration / teardown-order
        // UAF). The coroutine frame lives inline inside storage[] and holds
        // only trivially destructible scalars/pointers with no OS resources.

        void push(Node* node) noexcept {
            node->next = nullptr;
            if (tail != nullptr) {
                tail->next = node;
                tail = node;
            } else {
                head = node;
                tail = node;
            }
        }

        Node* pop() noexcept {
            Node* n = head;
            if (n != nullptr) {
                head = n->next;
                n->next = nullptr;
                if (head == nullptr) {
                    tail = nullptr;
                }
            }
            return n;
        }
    };
#if defined(_MSC_VER)
#  pragma warning(pop)
#endif
    static_assert(std::is_trivially_destructible_v<State>);

    static Coro make_coro(State* st) noexcept {
        for (;;) {
            st->running = true;
            std::coroutine_handle<> transfer = std::noop_coroutine();
            while (st->head != nullptr) {
                Node* n = st->pop();
                const auto fn = n->fn;
                void* const ctx = n->slot_ctx;
                const auto self = std::coroutine_handle<>::from_address(n->self_addr);
                std::coroutine_handle<> next = fn(ctx, self);
                if (next != nullptr && next != std::noop_coroutine()) {
                    if (st->head == nullptr) {
                        transfer = next;
                        break;
                    }
                    next.resume();
                }
            }
            st->running = false;
            co_await TransferAwaiter{transfer};
        }
    }

    [[nodiscard]] static std::coroutine_handle<> enqueue(Node* node) noexcept {
        thread_local State st{};
        st.push(node);
        if (st.running) {
            return std::noop_coroutine();
        }
        if (st.h == nullptr) {
            Coro c = make_coro(&st);
            if (c.h == nullptr) {
                ::sluice::cxx::detail::fatal_dtor_error(
                    "GroupChildDestroyTrampoline::alloc", Error::no_mem);
            }
            st.h = c.h;
        }
        return st.h;
    }
};

inline void* GroupChildDestroyTrampoline::Coro::Promise::operator new(
    std::size_t sz, State* st) noexcept {
    if (st == nullptr || sz > sizeof(st->storage)) {
        return nullptr;
    }
    return st->storage;
}

struct FinalAwaiter {
    [[nodiscard]] constexpr bool await_ready() const noexcept { return false; }

    template <typename Promise>
    [[nodiscard]] std::coroutine_handle<> await_suspend(
        std::coroutine_handle<Promise> self) noexcept {
        return self.promise().finish_and_transfer(self);
    }

    constexpr void await_resume() const noexcept {}
};

template <typename ExpT>
struct UnwrapTag {
    ExpT exp;
};

template <typename ExpT, typename PromiseT>
class UnwrapAwaiter {
    using DecayExp = std::decay_t<ExpT>;
    using ValueT   = typename DecayExp::value_type;
    using ErrorT   = typename DecayExp::error_type;
    static constexpr bool kIsLvalueBorrow = std::is_lvalue_reference_v<ExpT>;

    using LvalueRefT = std::conditional_t<
        std::is_const_v<std::remove_reference_t<ExpT>>,
        std::add_lvalue_reference_t<std::add_const_t<ValueT>>,
        std::add_lvalue_reference_t<ValueT>>;
    using ResumeRetT = std::conditional_t<
        std::is_void_v<ValueT>,
        void,
        std::conditional_t<kIsLvalueBorrow, LvalueRefT, ValueT>>;

    static constexpr bool kEmplaceErrorNothrow = []() constexpr noexcept {
        if constexpr (kIsLvalueBorrow) {
            return noexcept(std::declval<PromiseT&>().emplace_error(
                std::declval<ExpT&>().error()));
        } else {
            return noexcept(std::declval<PromiseT&>().emplace_error(
                std::declval<DecayExp&&>().error()));
        }
    }();

public:
    explicit UnwrapAwaiter(ExpT&& e) noexcept(std::is_nothrow_constructible_v<ExpT, ExpT&&>)
        : exp_(std::forward<ExpT>(e)) {}

    [[nodiscard]] bool await_ready() const noexcept { return exp_.has_value(); }

    // F4: Exact conditional noexcept matching the actual emplace_error expression.
    [[nodiscard]] std::coroutine_handle<> await_suspend(
        std::coroutine_handle<PromiseT> self) noexcept(kEmplaceErrorNothrow) {
        if constexpr (kIsLvalueBorrow) {
            self.promise().emplace_error(exp_.error());
        } else {
            self.promise().emplace_error(std::move(exp_).error());
        }
        return self.promise().finish_and_transfer(self);
    }

    [[nodiscard]] ResumeRetT await_resume() noexcept(
        std::is_void_v<ValueT> || kIsLvalueBorrow || std::is_nothrow_move_constructible_v<ValueT>) {
        if constexpr (std::is_void_v<ValueT>) {
            return;
        } else if constexpr (kIsLvalueBorrow) {
            return *exp_;
        } else {
            return std::move(*exp_);
        }
    }

private:
    ExpT exp_;
};

template <typename T>
struct TaskAwaiter;

template <typename T>
struct TaskPromise;

struct TaskAccess {
    template <typename T>
    [[nodiscard]] static typename Task<T>::handle_type release_handle(Task<T>& task) noexcept;

    template <typename T>
    [[nodiscard]] static bool alloc_failed(const Task<T>& task) noexcept;

    template <typename T>
    [[nodiscard]] static bool take_alloc_failed(Task<T>& task) noexcept;

    template <typename T>
    static void set_env_if_valid(Task<T>& task, const CoroEnv* env) noexcept;
};

class TaskPromiseBase {
public:
    [[nodiscard]] constexpr std::suspend_always initial_suspend() const noexcept { return {}; }
    [[nodiscard]] constexpr FinalAwaiter final_suspend() const noexcept { return {}; }

    [[nodiscard]] uint8_t lifecycle() const noexcept {
        return lifecycle_.load(std::memory_order_acquire);
    }

    void set_env(const CoroEnv* env) noexcept { env_ = env; }
    [[nodiscard]] const CoroEnv* env() const noexcept { return env_; }

    void bind_continuation(std::coroutine_handle<> caller) noexcept {
        continuation_ = caller;
        mode_ = CompletionMode::continuation;
        lifecycle_.store(kCoroRunning, std::memory_order_release);
    }

    void bind_sync_wait(SyncWaitSignal* sig) noexcept {
        sync_signal_ = sig;
        mode_ = CompletionMode::sync_wait;
        lifecycle_.store(kCoroRunning, std::memory_order_release);
    }

    void bind_group_child(GroupChildHook hook) noexcept {
        group_node_.next = nullptr;
        group_node_.self_addr = nullptr;
        group_node_.fn = hook.fn;
        group_node_.slot_ctx = hook.slot_ctx;
        mode_ = CompletionMode::group_child;
        lifecycle_.store(kCoroRunning, std::memory_order_release);
    }

    [[nodiscard]] std::coroutine_handle<> finish_and_transfer(
        std::coroutine_handle<> self) noexcept {
        lifecycle_.store(kCoroDone, std::memory_order_release);
        switch (mode_) {
            case CompletionMode::continuation:
                return continuation_ != nullptr ? continuation_ : std::noop_coroutine();
            case CompletionMode::sync_wait: {
                SyncWaitSignal* const sig = sync_signal_;
                std::atomic<uint32_t>* const epoch = sig->wake_epoch;
                sig->done.store(1u, std::memory_order_release);
                SLUICE_CORO_TEST_AFTER_SYNC_WAIT_DONE();
                if (epoch != nullptr) {
                    epoch->fetch_add(1u, std::memory_order_seq_cst);
                    cq_wake_notify_all_u32(*epoch);
                } else {
                    sync_wait_notify_one_u32(sig->done);
                }
                // B02: Last memory access to sig/epoch/this/self.
                sig->notifier_retired.store(1u, std::memory_order_release);
                return std::noop_coroutine();
            }
            case CompletionMode::group_child: {
                group_node_.self_addr = self.address();
                return GroupChildDestroyTrampoline::enqueue(&group_node_);
            }
            case CompletionMode::none:
            default:
                return std::noop_coroutine();
        }
    }

    // M05-R2-02: Injected by TaskPromiseBase; derived promises MUST bring this in via `using`.
    [[nodiscard]] CurrentEnvAwaiter await_transform(CurrentEnvTag) const noexcept {
        return CurrentEnvAwaiter{env_};
    }

    // 1. Free-function custom arena allocator overload
    template <typename Arena, typename... Args>
#if SLUICE_CXX_HAS_CONCEPTS
        requires CoroFrameArena<Arena>
#endif
    static void* operator new(std::size_t sz,
                              std::allocator_arg_t,
                              Arena& arena,
                              Args&&...) noexcept {
        static_assert(CheckArenaAlignment<Arena>::ok,
                      "Coroutine Arena::kAlignment must be >= kMaxFrameAlignment (64B)");
        return alloc_from_arena(sz, arena);
    }

    // 2. Member-function custom arena allocator overload (first arg is implicit object ref)
    template <typename Obj,
              typename Arena,
              typename... Args,
              std::enable_if_t<!std::is_same_v<std::decay_t<Obj>, std::allocator_arg_t>, int> = 0>
#if SLUICE_CXX_HAS_CONCEPTS
        requires CoroFrameArena<Arena>
#endif
    static void* operator new(std::size_t sz,
                              Obj&&,
                              std::allocator_arg_t,
                              Arena& arena,
                              Args&&...) noexcept {
        static_assert(CheckArenaAlignment<Arena>::ok,
                      "Coroutine Arena::kAlignment must be >= kMaxFrameAlignment (64B)");
        return alloc_from_arena(sz, arena);
    }

    // 3. Default global heap overload (gated by F5 + M04-R2-01)
#if SLUICE_CXX_CORO_DEFAULT_HEAP_ENABLED
    static void* operator new(std::size_t sz) noexcept {
        constexpr std::size_t kOverhead = alignof(FrameDeallocHeader) + sizeof(FrameDeallocHeader);
        if (sz > (static_cast<std::size_t>(-1) - kOverhead)) {
            return nullptr;
        }
        const std::size_t footer_off = frame_footer_offset(sz);
        const std::size_t total = footer_off + sizeof(FrameDeallocHeader);
        void* const raw = ::operator new(total, std::align_val_t{kMaxFrameAlignment}, std::nothrow);
        if (raw == nullptr) {
            return nullptr;
        }
        auto* const hdr = reinterpret_cast<FrameDeallocHeader*>(
            static_cast<unsigned char*>(raw) + footer_off);
        ::new (static_cast<void*>(hdr)) FrameDeallocHeader{&heap_dealloc_trampoline, nullptr};
        return raw;
    }
#else
    static void* operator new(std::size_t) = delete;
#endif

    // 4. Sized class operator delete (GCC always_inline prevents -Werror=mismatched-new-delete at -O0)
#if defined(__GNUC__) && !defined(__clang__)
    __attribute__((__always_inline__))
#endif
    static void operator delete(void* ptr, std::size_t sz) noexcept {
        free_frame_impl(ptr, sz);
    }

private:
    template <typename Arena>
    static void* alloc_from_arena(std::size_t sz, Arena& arena) noexcept {
        constexpr std::size_t kOverhead = alignof(FrameDeallocHeader) + sizeof(FrameDeallocHeader);
        if (sz > (static_cast<std::size_t>(-1) - kOverhead)) {
            return nullptr;
        }
        const std::size_t footer_off = frame_footer_offset(sz);
        const std::size_t total = footer_off + sizeof(FrameDeallocHeader);
        void* const raw = arena.allocate(total);
        if (raw == nullptr) {
            return nullptr;
        }
        // P1-M2: Runtime alignment check active in BOTH Debug and Release builds.
        // If a custom Arena returns an under-aligned pointer, return it to the same Arena
        // before writing the footer and fail deterministically via allocation-failure path.
        if ((reinterpret_cast<std::uintptr_t>(raw) & (kMaxFrameAlignment - 1u)) != 0u) {
            arena.deallocate(raw, total);
            return nullptr;
        }
        auto* const hdr = reinterpret_cast<FrameDeallocHeader*>(
            static_cast<unsigned char*>(raw) + footer_off);
        ::new (static_cast<void*>(hdr)) FrameDeallocHeader{&arena_dealloc_trampoline<Arena>, &arena};
        return raw;
    }

    static void free_frame_impl(void* ptr, std::size_t sz) noexcept {
        if (ptr == nullptr) {
            return;
        }
        const std::size_t footer_off = frame_footer_offset(sz);
        const std::size_t total = footer_off + sizeof(FrameDeallocHeader);
        auto* const hdr = std::launder(reinterpret_cast<FrameDeallocHeader*>(
            static_cast<unsigned char*>(ptr) + footer_off));
        const FrameDeallocHeader::FreeFn fn = hdr->free_fn;
        void* const ctx = hdr->ctx;
        hdr->~FrameDeallocHeader();
        fn(ctx, ptr, total);
    }

    std::coroutine_handle<>           continuation_{};
    SyncWaitSignal*                   sync_signal_ = nullptr;
    GroupChildDestroyTrampoline::Node group_node_{};
    const CoroEnv*          env_ = nullptr;
    std::atomic<uint8_t>    lifecycle_{kCoroCreated};
    CompletionMode          mode_ = CompletionMode::none;
};

template <typename A>
inline constexpr bool kNeedsImmovableAwaiterProxy =
    !std::is_move_constructible_v<std::remove_reference_t<A>> &&
    !std::is_copy_constructible_v<std::remove_reference_t<A>> &&
    !HasMemberCoAwait<A&&>::value &&
    !HasAdlCoAwait<A&&>::value;

template <typename Aw>
struct ImmovableAwaiterProxy {
    Aw* ptr;
    [[nodiscard]] bool await_ready() noexcept(noexcept(static_cast<bool>(ptr->await_ready()))) {
        return static_cast<bool>(ptr->await_ready());
    }
    template <typename H>
    decltype(auto) await_suspend(H&& h) noexcept(noexcept(ptr->await_suspend(std::forward<H>(h)))) {
        return ptr->await_suspend(std::forward<H>(h));
    }
    decltype(auto) await_resume() noexcept(noexcept(ptr->await_resume())) {
        return ptr->await_resume();
    }
};

template <typename R, typename ExpT, typename = void>
struct IsUnwrapCompatible : std::false_type {};

template <typename OutT, typename E, typename ExpT>
struct IsUnwrapCompatible<
    Expected<OutT, E>,
    ExpT,
    std::enable_if_t<std::is_same_v<typename std::decay_t<ExpT>::error_type, E>>> : std::true_type {};

template <typename T>
struct TaskPromise : TaskPromiseBase {
    static_assert(alignof(T) <= kMaxFrameAlignment,
                  "Task<T> return type alignment exceeds kMaxFrameAlignment (64B)");

    TaskPromise() noexcept = default;
    TaskPromise(const TaskPromise&) = delete;
    TaskPromise& operator=(const TaskPromise&) = delete;

    ~TaskPromise() noexcept {
        if (constructed_) {
            std::launder(reinterpret_cast<T*>(storage_))->~T();
            constructed_ = false;
        }
    }

    [[nodiscard]] Task<T> get_return_object() noexcept;
    [[nodiscard]] static Task<T> get_return_object_on_allocation_failure() noexcept;

    void unhandled_exception() noexcept {
        ::sluice::cxx::detail::fatal_dtor_error("Task::unhandled_exception", Error::internal);
    }

    template <typename V = T,
              std::enable_if_t<std::is_constructible_v<T, V&&>, int> = 0>
    void return_value(V&& v) noexcept(std::is_nothrow_constructible_v<T, V&&>) {
        assert(!constructed_ && "TaskPromise::return_value called twice");
        ::new (static_cast<void*>(storage_)) T(std::forward<V>(v));
        constructed_ = true;
    }

    template <typename ErrArg>
    void emplace_error(ErrArg&& err) noexcept(
        std::is_nothrow_constructible_v<T, unexpect_t, ErrArg&&>) {
        assert(!constructed_ && "TaskPromise::emplace_error called twice");
        ::new (static_cast<void*>(storage_)) T(unexpect, std::forward<ErrArg>(err));
        constructed_ = true;
    }

    [[nodiscard]] T take_result() noexcept(std::is_nothrow_move_constructible_v<T>) {
        assert(constructed_ && "TaskPromise::take_result called without result");
        return std::move(*std::launder(reinterpret_cast<T*>(storage_)));
    }

    // F6: Explicitly keep TaskPromiseBase::await_transform(CurrentEnvTag) visible!
    using TaskPromiseBase::await_transform;

    template <typename ExpT,
              std::enable_if_t<IsUnwrapCompatible<T, ExpT>::value, int> = 0>
    [[nodiscard]] UnwrapAwaiter<ExpT, TaskPromise<T>> await_transform(
        UnwrapTag<ExpT>&& tag) noexcept(std::is_nothrow_constructible_v<ExpT, ExpT&&>) {
        return UnwrapAwaiter<ExpT, TaskPromise<T>>(std::forward<ExpT>(tag.exp));
    }

    template <typename U>
    [[nodiscard]] TaskAwaiter<U> await_transform(Task<U>&& child) noexcept;

    template <typename A,
              std::enable_if_t<
                  !std::is_same_v<std::decay_t<A>, CurrentEnvTag>,
                  int> = 0>
#if SLUICE_CXX_HAS_CONCEPTS
        requires Awaitable<A&&, TaskPromise<T>>
#endif
    [[nodiscard]] decltype(auto) await_transform(A&& a) noexcept {
        using D = std::remove_reference_t<A>;
        if constexpr (std::is_base_of_v<EnvAwareTag, D> && !std::is_const_v<D>) {
            a.bind_parent_env(this->env());
        }
        if constexpr (kNeedsImmovableAwaiterProxy<A&&>) {
            return ImmovableAwaiterProxy<D>{std::addressof(a)};
        } else {
            return std::forward<A>(a);
        }
    }

private:
    alignas(T) unsigned char storage_[sizeof(T)]{};
    bool                     constructed_ = false;
};

template <>
struct TaskPromise<void> : TaskPromiseBase {
    TaskPromise() noexcept = default;
    TaskPromise(const TaskPromise&) = delete;
    TaskPromise& operator=(const TaskPromise&) = delete;

    [[nodiscard]] Task<void> get_return_object() noexcept;
    [[nodiscard]] static Task<void> get_return_object_on_allocation_failure() noexcept;

    void unhandled_exception() noexcept {
        ::sluice::cxx::detail::fatal_dtor_error("Task::unhandled_exception", Error::internal);
    }

    void return_void() noexcept {}

    // F6: Explicitly keep TaskPromiseBase::await_transform(CurrentEnvTag) visible!
    using TaskPromiseBase::await_transform;

    template <typename U>
    [[nodiscard]] TaskAwaiter<U> await_transform(Task<U>&& child) noexcept;

    template <typename A,
              std::enable_if_t<
                  !std::is_same_v<std::decay_t<A>, CurrentEnvTag>,
                  int> = 0>
#if SLUICE_CXX_HAS_CONCEPTS
        requires Awaitable<A&&, TaskPromise<void>>
#endif
    [[nodiscard]] decltype(auto) await_transform(A&& a) noexcept {
        using D = std::remove_reference_t<A>;
        if constexpr (std::is_base_of_v<EnvAwareTag, D> && !std::is_const_v<D>) {
            a.bind_parent_env(this->env());
        }
        if constexpr (kNeedsImmovableAwaiterProxy<A&&>) {
            return ImmovableAwaiterProxy<D>{std::addressof(a)};
        } else {
            return std::forward<A>(a);
        }
    }
};

} // namespace detail

// Unwrap factories (B08 + B08-R2-02)
template <typename T, typename E>
[[nodiscard]] constexpr detail::UnwrapTag<Expected<T, E>> unwrap(Expected<T, E>&& exp) noexcept(
    std::is_nothrow_move_constructible_v<Expected<T, E>>) {
    return detail::UnwrapTag<Expected<T, E>>{std::move(exp)};
}

template <typename T, typename E>
[[nodiscard]] constexpr detail::UnwrapTag<Expected<T, E>&> unwrap(Expected<T, E>& exp) noexcept {
    return detail::UnwrapTag<Expected<T, E>&>{exp};
}

template <typename T, typename E>
[[nodiscard]] constexpr detail::UnwrapTag<const Expected<T, E>&> unwrap(
    const Expected<T, E>& exp) noexcept {
    return detail::UnwrapTag<const Expected<T, E>&>{exp};
}

template <typename T, typename E>
void unwrap(const Expected<T, E>&&) = delete;

template <typename T>
class [[nodiscard]] Task {
public:
    using value_type   = T;
    using promise_type = detail::TaskPromise<T>;
    using handle_type  = std::coroutine_handle<promise_type>;

    constexpr Task() noexcept = default;
    Task(const Task&) = delete;
    Task& operator=(const Task&) = delete;

    Task(Task&& other) noexcept
        : handle_(std::exchange(other.handle_, {})),
          oom_(std::exchange(other.oom_, false)) {}

    Task& operator=(Task&& other) noexcept {
        if (this != &other) {
            destroy_if_owned("Task::operator=");
            handle_ = std::exchange(other.handle_, {});
            oom_ = std::exchange(other.oom_, false);
        }
        return *this;
    }

    ~Task() noexcept {
        destroy_if_owned("Task");
    }

    [[nodiscard]] bool valid() const noexcept { return handle_ != nullptr; }
    [[nodiscard]] explicit operator bool() const noexcept { return valid(); }
    [[nodiscard]] bool alloc_failed() const noexcept { return oom_; }

    [[nodiscard]] detail::TaskAwaiter<T> operator co_await() && noexcept;
    auto operator co_await() & = delete;
    auto operator co_await() const& = delete;

private:
    friend struct detail::TaskPromise<T>;
    friend struct detail::TaskAccess;

    struct OomTag {};
    explicit Task(handle_type h) noexcept : handle_(h), oom_(false) {}
    explicit Task(OomTag) noexcept : handle_(nullptr), oom_(true) {}

    void destroy_if_owned(const char* where) noexcept {
        if (handle_ != nullptr) {
            const uint8_t lc = handle_.promise().lifecycle();
            if (lc == detail::kCoroRunning) {
                ::sluice::cxx::detail::fatal_dtor_error(where, Error::busy);
            }
            handle_.destroy();
            handle_ = nullptr;
        }
    }

    handle_type handle_{};
    bool        oom_ = false;
};

namespace detail {

template <typename T>
struct TaskAwaiter {
    using handle_type = typename Task<T>::handle_type;

    handle_type handle_{};
    bool        oom_ = false;

    TaskAwaiter(handle_type h, bool oom) noexcept : handle_(h), oom_(oom) {}
    TaskAwaiter(const TaskAwaiter&) = delete;
    TaskAwaiter& operator=(const TaskAwaiter&) = delete;

    ~TaskAwaiter() noexcept {
        if (handle_ != nullptr) {
            if (handle_.promise().lifecycle() == kCoroRunning) {
                ::sluice::cxx::detail::fatal_dtor_error("TaskAwaiter", Error::busy);
            }
            handle_.destroy();
            handle_ = nullptr;
        }
    }

    // F7: Treat both OOM and null/moved-from handle as ready so Release never dereferences null!
    [[nodiscard]] bool await_ready() const noexcept {
        return oom_ || handle_ == nullptr;
    }

    [[nodiscard]] std::coroutine_handle<> await_suspend(
        std::coroutine_handle<> caller) noexcept {
        handle_.promise().bind_continuation(caller);
        return handle_;
    }

    // F4 + F7 + M06-R2-01: Conditional noexcept + safe null/OOM handling.
    [[nodiscard]] T await_resume() noexcept(
        std::is_void_v<T> || std::is_nothrow_move_constructible_v<T>) {
        if (oom_) {
            return return_coro_lib_error<T>("Task::oom", Error::no_mem);
        }
        if (handle_ == nullptr) {
            return return_coro_lib_error<T>("Task::empty", Error::invalid_arg);
        }
        handle_type h = std::exchange(handle_, {});
        ScopedCoroDestroy guard(h);
        if constexpr (std::is_void_v<T>) {
            return;
        } else {
            return h.promise().take_result();
        }
    }
};

template <typename T>
inline typename Task<T>::handle_type TaskAccess::release_handle(Task<T>& task) noexcept {
    return std::exchange(task.handle_, {});
}

template <typename T>
inline bool TaskAccess::alloc_failed(const Task<T>& task) noexcept {
    return task.oom_;
}

template <typename T>
inline bool TaskAccess::take_alloc_failed(Task<T>& task) noexcept {
    return std::exchange(task.oom_, false);
}

template <typename T>
inline void TaskAccess::set_env_if_valid(Task<T>& task, const CoroEnv* env) noexcept {
    if (task.handle_ != nullptr) {
        task.handle_.promise().set_env(env);
    }
}

template <typename T>
inline Task<T> TaskPromise<T>::get_return_object() noexcept {
    static_assert(alignof(TaskPromise<T>) <= kMaxFrameAlignment,
                  "TaskPromise<T> alignment exceeds kMaxFrameAlignment (64B)");
    return Task<T>(std::coroutine_handle<TaskPromise<T>>::from_promise(*this));
}

template <typename T>
inline Task<T> TaskPromise<T>::get_return_object_on_allocation_failure() noexcept {
    return Task<T>(typename Task<T>::OomTag{});
}

template <typename T>
template <typename U>
inline TaskAwaiter<U> TaskPromise<T>::await_transform(Task<U>&& child) noexcept {
    TaskAccess::set_env_if_valid(child, this->env());
    return std::move(child).operator co_await();
}

inline Task<void> TaskPromise<void>::get_return_object() noexcept {
    static_assert(alignof(TaskPromise<void>) <= kMaxFrameAlignment,
                  "TaskPromise<void> alignment exceeds kMaxFrameAlignment (64B)");
    return Task<void>(std::coroutine_handle<TaskPromise<void>>::from_promise(*this));
}

inline Task<void> TaskPromise<void>::get_return_object_on_allocation_failure() noexcept {
    return Task<void>(Task<void>::OomTag{});
}

template <typename U>
inline TaskAwaiter<U> TaskPromise<void>::await_transform(Task<U>&& child) noexcept {
    TaskAccess::set_env_if_valid(child, this->env());
    return std::move(child).operator co_await();
}

} // namespace detail

template <typename T>
inline detail::TaskAwaiter<T> Task<T>::operator co_await() && noexcept {
    const bool was_oom = std::exchange(oom_, false);
    handle_type h = std::exchange(handle_, {});
    return detail::TaskAwaiter<T>(h, was_oom);
}

} // namespace coro
} // namespace cxx
} // namespace sluice

// B10-R2-01 + P1-B2 + P1-M2: Uniform compile-time 64B alignment & Arena lvalue-ref guard for
// ALL Task<T> coroutines (heap & pool, free & member functions) via std::coroutine_traits.
// Note (P1-M2): coroutine_traits validates parameter & promise_type alignment; user coroutines
// must also avoid local variables or awaiters with alignof > kMaxFrameAlignment (64B) across
// suspension points.
namespace std {

template <typename T, typename... Args>
struct coroutine_traits<::sluice::cxx::coro::Task<T>, Args...> {
    using promise_type = typename ::sluice::cxx::coro::Task<T>::promise_type;

    static_assert(
        ((::sluice::cxx::coro::detail::coro_param_frame_align_v<Args> <=
          ::sluice::cxx::coro::kMaxFrameAlignment) && ...),
        "sluice::cxx::coro::Task coroutine by-value parameter alignment exceeds kMaxFrameAlignment (64B)");
    static_assert(
        alignof(promise_type) <= ::sluice::cxx::coro::kMaxFrameAlignment,
        "sluice::cxx::coro::Task promise_type alignment exceeds kMaxFrameAlignment (64B)");
    static_assert(
        ::sluice::cxx::coro::detail::coro_allocator_arena_valid_v<Args...>,
        "sluice::cxx::coro::Task custom Arena parameter after std::allocator_arg_t must be a "
        "non-const lvalue reference (Arena&); the Arena must outlive the coroutine frame.");
#if !SLUICE_CXX_CORO_DEFAULT_HEAP_ENABLED
    static_assert(
        ::sluice::cxx::coro::detail::coro_has_allocator_arg_v<Args...>,
        "Default heap allocation for sluice::cxx::coro::Task is disabled "
        "(SLUICE_CXX_FORBID_HEAP_ALLOC=1 or aligned-new unavailable); "
        "pass std::allocator_arg, Arena& as coroutine parameters.");
#endif
};

} // namespace std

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

// ============================================================================
// 7. Five Frame-Embedded Zero-Alloc Awaiters & Single-Atomic state_refs_ Protocol
// ============================================================================

namespace detail {

template <typename ResumeTarget>
class OpAwaiterBase;

template <>
class OpAwaiterBase<EngineScheduler> {
protected:
    static constexpr uint32_t kPhaseMask     = 3u;
    static constexpr uint32_t kInit          = 0u;
    static constexpr uint32_t kArmed         = 1u;
    static constexpr uint32_t kCancelClaimed = 2u;
    static constexpr uint32_t kCompleted     = 3u;
    static constexpr uint32_t kRefOne        = 4u;

    OpAwaiterBase(EngineScheduler sched, CancelToken cancel) noexcept
        : sched_(sched), cancel_(cancel) {}

    OpAwaiterBase(const OpAwaiterBase&) = delete;
    OpAwaiterBase& operator=(const OpAwaiterBase&) = delete;
    OpAwaiterBase(OpAwaiterBase&&) = delete;
    OpAwaiterBase& operator=(OpAwaiterBase&&) = delete;

    ~OpAwaiterBase() noexcept {
        const uint32_t s = state_refs_.load(std::memory_order_acquire);
        if ((s != 0u && s != kCompleted) ||
            resume_dispatched_.load(std::memory_order_acquire) != 0u) {
            ::sluice::cxx::detail::fatal_dtor_error("OpAwaiterBase", Error::busy);
        }
    }

    [[nodiscard]] bool acquire_ready_target_guard() noexcept { return true; }
    void release_target_guard() noexcept { (void)tracked_.end(); }
    [[nodiscard]] bool target_valid() const noexcept { return sched_.valid(); }

    [[nodiscard]] Status begin_suspend_target_guard() noexcept {
        auto g = TrackedOpGuard::begin(sched_.engine);
        if (!g) {
            return g.error();
        }
        tracked_ = std::move(*g);
        return Status::ok();
    }

    // T6 / T7-zero: Dispatch resume via 7-arg slc_engine_post_node with zero Awaiter borrowing.
    void dispatch_resume_async() noexcept {
        const slc_engine_t eng = tracked_.release();
        void* const coro_addr = coro_.address();
        slc_task_node_t* const node_raw = resume_node_.raw();
        const slc_priority_t raw_prio = to_raw_priority(
            sched_.priority,
            sched_.flags | PriorityFlags::completion_drain | PriorityFlags::scoped_slot);
        const slc_lane_class_t raw_cls = static_cast<slc_lane_class_t>(sched_.lane_class);
        resume_dispatched_.store(1u, std::memory_order_release);

        const slc_err_t post_rc = slc_engine_post_node(
            eng, node_raw, raw_prio, raw_cls, &resume_coro_trampoline, coro_addr, nullptr);
        // Hard rule: never touch `this` after slc_engine_post_node!
        (void)slc_engine_track_op_end(eng);
        if (post_rc != SLC_OK && post_rc != SLC_ERR_FORK_POISONED) {
            ::sluice::cxx::detail::fatal_dtor_error(
                "coro::dispatch_resume", from_raw_error(post_rc));
        }
    }

    static void on_cancel_trampoline(void* ctx) noexcept {
        auto* self = static_cast<OpAwaiterBase*>(ctx);
        self->on_cancel();
    }

    void on_cancel() noexcept {
        uint32_t cur = state_refs_.load(std::memory_order_acquire);
        for (;;) {
            const uint32_t phase = cur & kPhaseMask;
            const uint32_t refs = cur & ~kPhaseMask;
            if (phase >= kCancelClaimed || refs == 0u) {
                return; // T9
            }
            if (phase == kInit) {
                // T4: Early cancel before T2/T2b/T3; delegate to await_suspend.
                const uint32_t next = refs | kCancelClaimed;
                if (state_refs_.compare_exchange_weak(
                        cur, next, std::memory_order_acq_rel, std::memory_order_acquire)) {
                    return;
                }
            } else {
                // T6: Armed; pin with Ref#3 and call slc_op_cancel.
                const uint32_t next = (refs + kRefOne) | kCancelClaimed;
                if (state_refs_.compare_exchange_weak(
                        cur, next, std::memory_order_acq_rel, std::memory_order_acquire)) {
                    (void)slc_op_cancel(op_handle_);
                    const uint32_t prev = state_refs_.fetch_sub(kRefOne, std::memory_order_acq_rel);
                    if ((prev & ~kPhaseMask) == kRefOne) {
                        assert((prev & kPhaseMask) == kCompleted);
                        dispatch_resume_async();
                    }
                    return;
                }
            }
        }
    }

    // P2-M3: OpAwaiterBase supports three distinct resume paths:
    //  1. Caller-inline return (`await_suspend` returns false on T0b/T1b/T2/T2b/T5/T8).
    //  2. CQ-consumer direct `h.resume()` inside `drain_once()` (`on_l0_completed_in_cq_drain`,
    //     after releasing `cq_usage_` so the frame may safely self-destroy).
    //  3. Async resume via `dispatch_resume_async()` (`slc_engine_post_node` or `enqueue_deferred`).
    // T7: Called by L0 completion callback after writing result fields.
    void on_l0_completed_callback() noexcept {
        uint32_t cur = state_refs_.load(std::memory_order_acquire);
        for (;;) {
            assert((cur & kPhaseMask) != kCompleted);
            const uint32_t next = ((cur & ~kPhaseMask) - kRefOne) | kCompleted;
            if (state_refs_.compare_exchange_weak(
                    cur, next, std::memory_order_acq_rel, std::memory_order_acquire)) {
                if ((next & ~kPhaseMask) == 0u) {
                    dispatch_resume_async();
                }
                return;
            }
        }
    }

    // Common T1 / T1b / T2 / T2b / T3 / T5 / T8 state machine for await_suspend.
    template <typename IssueFn>
    [[nodiscard]] bool suspend_with_l0(std::coroutine_handle<> caller, IssueFn&& issue_fn) noexcept {
        const Status guard_st = begin_suspend_target_guard();
        if (!guard_st) {
            // T0b: guard failed before T1; state_refs_ remains (0, kInit).
            result_ec_ = to_raw(guard_st.error());
            return false;
        }

        // T1
        coro_ = caller;
        op_handle_ = nullptr;
        state_refs_.store((2u * kRefOne) | kInit, std::memory_order_release);

        if (cancel_.valid()) {
            if (!cancel_reg_.try_register(cancel_, &OpAwaiterBase::on_cancel_trampoline, this)) {
                // T1b: Already cancelled before L0 issue.
                SLUICE_CORO_TEST_ON_SUSPEND_T1B_CANCEL();
                result_ec_ = to_raw(cancel_.reason());
                state_refs_.store(kCompleted, std::memory_order_release);
                release_target_guard();
                return false;
            }
        }

        slc_op_t out_op = nullptr;
        const slc_err_t rc = issue_fn(out_op);
        if (rc != SLC_PENDING) {
            // T2 / T2b: Synchronous completion or error; L0 emitted no callback and unused op_storage_.
            (void)state_refs_.exchange(kCompleted, std::memory_order_acq_rel);
            cancel_reg_.unregister();
            release_target_guard();
            return false;
        }

        // L0 returned SLC_PENDING. Publish op_handle_ and release Ref#1 (T3 / T5 / T8).
        op_handle_ = out_op;
        uint32_t cur = state_refs_.load(std::memory_order_acquire);
        for (;;) {
            const uint32_t phase = cur & kPhaseMask;
            if (phase == kInit) {
                // T3: Normal arming + release Ref#1.
                const uint32_t next = ((cur & ~kPhaseMask) - kRefOne) | kArmed;
                if (state_refs_.compare_exchange_weak(
                        cur, next, std::memory_order_acq_rel, std::memory_order_acquire)) {
                    SLUICE_CORO_TEST_AFTER_OP_ARMED();
                    return true; // Suspended; never touch `this` again!
                }
            } else if (phase == kCancelClaimed) {
                // T5: Early cancel claimed; hold Ref#1 while calling slc_op_cancel.
                (void)slc_op_cancel(op_handle_);
                const uint32_t prev = state_refs_.fetch_sub(kRefOne, std::memory_order_acq_rel);
                if ((prev & ~kPhaseMask) == kRefOne) {
                    assert((prev & kPhaseMask) == kCompleted);
                    cancel_reg_.unregister();
                    release_target_guard();
                    return false;
                }
                return true; // T7 will wake us; never touch `this` again!
            } else {
                // T8: phase == kCompleted; L0 completed before we released Ref#1.
                assert(phase == kCompleted);
                const uint32_t prev = state_refs_.fetch_sub(kRefOne, std::memory_order_acq_rel);
                assert((prev & ~kPhaseMask) == kRefOne);
                (void)prev;
                cancel_reg_.unregister();
                release_target_guard();
                return false;
            }
        }
    }

    void finish_resume_common() noexcept {
        const uint32_t s = state_refs_.load(std::memory_order_acquire);
        assert(s == 0u || s == kCompleted);
        (void)s;
        resume_dispatched_.store(0u, std::memory_order_release);
        cancel_reg_.unregister();
    }

    OpStorage               op_storage_{};
    TaskNode                resume_node_{};
    CancelCallbackNode      cancel_reg_{};
    EngineScheduler         sched_{};
    TrackedOpGuard          tracked_{};
    CancelToken             cancel_{};
    std::coroutine_handle<> coro_{};
    slc_op_t                op_handle_ = nullptr;
    std::atomic<uint32_t>   state_refs_{0u};
    slc_err_t               result_ec_ = SLC_OK;
    std::atomic<uint8_t>    resume_dispatched_{0u};
};

template <>
class OpAwaiterBase<CoroCqDispatcher*> {
protected:
    static constexpr uint32_t kPhaseMask     = 3u;
    static constexpr uint32_t kInit          = 0u;
    static constexpr uint32_t kArmed         = 1u;
    static constexpr uint32_t kCancelClaimed = 2u;
    static constexpr uint32_t kCompleted     = 3u;
    static constexpr uint32_t kRefOne        = 4u;

    OpAwaiterBase(CoroCqDispatcher* disp, CancelToken cancel) noexcept
        : cq_disp_(disp), cancel_(cancel) {}

    OpAwaiterBase(const OpAwaiterBase&) = delete;
    OpAwaiterBase& operator=(const OpAwaiterBase&) = delete;
    OpAwaiterBase(OpAwaiterBase&&) = delete;
    OpAwaiterBase& operator=(OpAwaiterBase&&) = delete;

    ~OpAwaiterBase() noexcept {
        const uint32_t s = state_refs_.load(std::memory_order_acquire);
        if ((s != 0u && s != kCompleted) ||
            resume_dispatched_.load(std::memory_order_acquire) != 0u) {
            ::sluice::cxx::detail::fatal_dtor_error("OpAwaiterBase", Error::busy);
        }
    }

    // B04-R2-02: Acquire CQ user guard BEFORE any valid()/cq_ref()/fast-path probe!
    [[nodiscard]] bool acquire_ready_target_guard() noexcept {
        return cq_usage_.try_acquire(cq_disp_);
    }

    void release_target_guard() noexcept { cq_usage_.release(); }
    [[nodiscard]] bool target_valid() const noexcept {
        return cq_disp_ != nullptr && cq_disp_->valid();
    }
    [[nodiscard]] Status begin_suspend_target_guard() noexcept {
        // Reuse the cq_usage_ already acquired in await_ready().
        return cq_usage_.active() ? Status::ok() : Status(Error::engine_closing);
    }

    static void deferred_resume_dispatch(CoroCqRecord* rec,
                                         const slc_cq_event_t* /*ev*/) noexcept {
        auto* self = static_cast<OwnedCqRecord<OpAwaiterBase>*>(rec)->owner;
        const std::coroutine_handle<> h = self->coro_;
        // B04-R2-05: Release exclusive cq_usage_ before resuming coroutine.
        self->cq_usage_.release();
        h.resume();
    }

    void dispatch_resume_deferred() noexcept {
        cq_rec_.owner = this;
        cq_rec_.dispatch_fn = &OpAwaiterBase::deferred_resume_dispatch;
        resume_dispatched_.store(1u, std::memory_order_release);
        cq_disp_->enqueue_deferred(&cq_rec_);
    }

    static void on_cancel_trampoline(void* ctx) noexcept {
        auto* self = static_cast<OpAwaiterBase*>(ctx);
        self->on_cancel();
    }

    void on_cancel() noexcept {
        uint32_t cur = state_refs_.load(std::memory_order_acquire);
        for (;;) {
            const uint32_t phase = cur & kPhaseMask;
            const uint32_t refs = cur & ~kPhaseMask;
            if (phase >= kCancelClaimed || refs == 0u) {
                return; // T9
            }
            if (phase == kInit) {
                const uint32_t next = refs | kCancelClaimed;
                if (state_refs_.compare_exchange_weak(
                        cur, next, std::memory_order_acq_rel, std::memory_order_acquire)) {
                    return;
                }
            } else {
                const uint32_t next = (refs + kRefOne) | kCancelClaimed;
                if (state_refs_.compare_exchange_weak(
                        cur, next, std::memory_order_acq_rel, std::memory_order_acquire)) {
                    (void)slc_op_cancel(op_handle_);
                    const uint32_t prev = state_refs_.fetch_sub(kRefOne, std::memory_order_acq_rel);
                    if ((prev & ~kPhaseMask) == kRefOne) {
                        assert((prev & kPhaseMask) == kCompleted);
                        dispatch_resume_deferred();
                    }
                    return;
                }
            }
        }
    }

    // T7 in CQ drain_once() non-callback context: if refs drops to 0, resume directly on consumer.
    void on_l0_completed_in_cq_drain() noexcept {
        uint32_t cur = state_refs_.load(std::memory_order_acquire);
        for (;;) {
            assert((cur & kPhaseMask) != kCompleted);
            const uint32_t next = ((cur & ~kPhaseMask) - kRefOne) | kCompleted;
            if (state_refs_.compare_exchange_weak(
                    cur, next, std::memory_order_acq_rel, std::memory_order_acquire)) {
                if ((next & ~kPhaseMask) == 0u) {
                    const std::coroutine_handle<> h = coro_;
                    cq_usage_.release();
                    h.resume();
                }
                return;
            }
        }
    }

    template <typename IssueFn>
    [[nodiscard]] bool suspend_with_l0(std::coroutine_handle<> caller, IssueFn&& issue_fn) noexcept {
        const Status guard_st = begin_suspend_target_guard();
        if (!guard_st) {
            result_ec_ = to_raw(guard_st.error());
            return false;
        }

        coro_ = caller;
        op_handle_ = nullptr;
        state_refs_.store((2u * kRefOne) | kInit, std::memory_order_release);

        if (cancel_.valid()) {
            if (!cancel_reg_.try_register(cancel_, &OpAwaiterBase::on_cancel_trampoline, this)) {
                result_ec_ = to_raw(cancel_.reason());
                state_refs_.store(kCompleted, std::memory_order_release);
                release_target_guard();
                return false;
            }
        }

        slc_op_t out_op = nullptr;
        const slc_err_t rc = issue_fn(out_op);
        if (rc != SLC_PENDING) {
            (void)state_refs_.exchange(kCompleted, std::memory_order_acq_rel);
            cancel_reg_.unregister();
            release_target_guard();
            return false;
        }

        op_handle_ = out_op;
        uint32_t cur = state_refs_.load(std::memory_order_acquire);
        for (;;) {
            const uint32_t phase = cur & kPhaseMask;
            if (phase == kInit) {
                const uint32_t next = ((cur & ~kPhaseMask) - kRefOne) | kArmed;
                if (state_refs_.compare_exchange_weak(
                        cur, next, std::memory_order_acq_rel, std::memory_order_acquire)) {
                    return true;
                }
            } else if (phase == kCancelClaimed) {
                (void)slc_op_cancel(op_handle_);
                const uint32_t prev = state_refs_.fetch_sub(kRefOne, std::memory_order_acq_rel);
                if ((prev & ~kPhaseMask) == kRefOne) {
                    assert((prev & kPhaseMask) == kCompleted);
                    cancel_reg_.unregister();
                    release_target_guard();
                    return false;
                }
                return true;
            } else {
                assert(phase == kCompleted);
                const uint32_t prev = state_refs_.fetch_sub(kRefOne, std::memory_order_acq_rel);
                assert((prev & ~kPhaseMask) == kRefOne);
                (void)prev;
                cancel_reg_.unregister();
                release_target_guard();
                return false;
            }
        }
    }

    void finish_resume_common() noexcept {
        const uint32_t s = state_refs_.load(std::memory_order_acquire);
        assert(s == 0u || s == kCompleted);
        (void)s;
        resume_dispatched_.store(0u, std::memory_order_release);
        cancel_reg_.unregister();
    }

    OpStorage                      op_storage_{};
    CancelCallbackNode             cancel_reg_{};
    OwnedCqRecord<OpAwaiterBase>   cq_rec_{};
    CoroCqDispatcher*              cq_disp_ = nullptr;
    CoroCqUsageGuard        cq_usage_{};
    CancelToken             cancel_{};
    std::coroutine_handle<> coro_{};
    slc_op_t                op_handle_ = nullptr;
    std::atomic<uint32_t>   state_refs_{0u};
    slc_err_t               result_ec_ = SLC_OK;
    std::atomic<uint8_t>    resume_dispatched_{0u};
};

} // namespace detail

// --- (1) GateAcquireAwaiter<ResumeTarget> ---

template <typename ResumeTarget>
class [[nodiscard]] GateAcquireAwaiter : private detail::OpAwaiterBase<ResumeTarget> {
    using Base = detail::OpAwaiterBase<ResumeTarget>;
    static constexpr bool kIsCq = std::is_same_v<ResumeTarget, CoroCqDispatcher*>;

public:
    GateAcquireAwaiter(GateRef gate,
                       LaneClass cls,
                       int64_t est_bytes,
                       ResumeTarget target,
                       OpAttrs attrs,
                       CancelToken cancel,
                       uint32_t ordinal,
                       GroupRef group,
                       bool try_fast_path) noexcept
        : Base(target, cancel),
          gate_(gate),
          attrs_(attrs),
          group_(group),
          est_bytes_(est_bytes),
          ordinal_(ordinal),
          cls_(cls),
          try_fast_path_(try_fast_path) {}

    GateAcquireAwaiter(const GateAcquireAwaiter&) = delete;
    GateAcquireAwaiter& operator=(const GateAcquireAwaiter&) = delete;
    GateAcquireAwaiter(GateAcquireAwaiter&&) = delete;
    GateAcquireAwaiter& operator=(GateAcquireAwaiter&&) = delete;

    ~GateAcquireAwaiter() noexcept {
        if (result_lease_ != 0u && gate_.valid()) {
            (void)slc_gate_release(gate_.native_handle(), result_lease_);
            result_lease_ = 0u;
        }
    }

    [[nodiscard]] bool await_ready() noexcept {
        // B04-R2-02: In CQ mode, acquire user guard BEFORE valid()/cq_ref()/fast-path!
        if constexpr (kIsCq) {
            if (!this->acquire_ready_target_guard()) {
                this->result_ec_ = SLC_ERR_ENGINE_CLOSING;
                return true;
            }
        }
        if (!gate_.valid() || !this->target_valid()) {
            this->result_ec_ = SLC_ERR_INVALID_ARG;
            this->release_target_guard();
            return true;
        }
        if constexpr (kIsCq) {
            const CqRef disp_cq = this->cq_disp_->cq_ref();
            if (attrs_.cq.valid() && attrs_.cq != disp_cq) {
                this->result_ec_ = SLC_ERR_INVALID_ARG;
                this->release_target_guard();
                return true;
            }
            attrs_.cq = disp_cq;
        } else {
            if (attrs_.cq.valid()) {
                this->result_ec_ = SLC_ERR_INVALID_ARG;
                return true;
            }
        }
        if (this->cancel_.is_cancelled()) {
            SLUICE_CORO_TEST_ON_AWAIT_READY_CANCEL();
            this->result_ec_ = to_raw(this->cancel_.reason());
            this->release_target_guard();
            return true;
        }
        if (try_fast_path_) {
            slc_lease_token_t tok = 0u;
            const slc_err_t rc = slc_gate_try_acquire(
                gate_.native_handle(),
                group_.native_handle(),
                ordinal_,
                static_cast<slc_lane_class_t>(cls_),
                est_bytes_,
                &tok);
            if (rc == SLC_OK) {
                this->result_ec_ = SLC_OK;
                result_lease_ = tok;
                this->release_target_guard();
                return true;
            }
            if (rc != SLC_ERR_BUSY) {
                this->result_ec_ = rc;
                this->release_target_guard();
                return true;
            }
        }
        return false;
    }

    [[nodiscard]] bool await_suspend(std::coroutine_handle<> caller) noexcept {
        return this->suspend_with_l0(caller, [this](slc_op_t& out_op) noexcept -> slc_err_t {
            slc_op_attrs_t raw_attrs{};
            const Status as = attrs_.to_raw(raw_attrs);
            if (!as) {
                this->result_ec_ = to_raw(as.error());
                return this->result_ec_;
            }
            slc_lease_token_t sync_lease = 0u;
            slc_err_t rc = SLC_OK;
            if constexpr (kIsCq) {
                this->cq_rec_.owner = this;
                this->cq_rec_.dispatch_fn = &GateAcquireAwaiter::cq_dispatch_trampoline;
                this->cq_disp_->register_cq_record(&this->cq_rec_);
                rc = slc_gate_acquire_async_ex(
                    gate_.native_handle(),
                    group_.native_handle(),
                    ordinal_,
                    static_cast<slc_lane_class_t>(cls_),
                    est_bytes_,
                    &raw_attrs,
                    this->op_storage_.raw(),
                    nullptr,
                    &this->cq_rec_,
                    &sync_lease,
                    &out_op);
                if (rc != SLC_PENDING) {
                    this->cq_disp_->unregister_cq_record(&this->cq_rec_);
                }
            } else {
                rc = slc_gate_acquire_async_ex(
                    gate_.native_handle(),
                    group_.native_handle(),
                    ordinal_,
                    static_cast<slc_lane_class_t>(cls_),
                    est_bytes_,
                    &raw_attrs,
                    this->op_storage_.raw(),
                    &GateAcquireAwaiter::complete_trampoline,
                    this,
                    &sync_lease,
                    &out_op);
            }
            if (rc == SLC_OK) {
                this->result_ec_ = SLC_OK;
                result_lease_ = sync_lease;
            } else if (rc != SLC_PENDING) {
                this->result_ec_ = rc;
            }
            return rc;
        });
    }

    [[nodiscard]] Expected<Lease, Error> await_resume() noexcept {
        this->finish_resume_common();
        if (this->result_ec_ != SLC_OK) {
            return from_raw_error(this->result_ec_);
        }
        const slc_lease_token_t tok = std::exchange(result_lease_, 0u);
        return Lease::from_native(gate_.native_handle(), tok);
    }

private:
    static void complete_trampoline(void* ctx, slc_err_t ec, slc_lease_token_t lease) noexcept {
        auto* self = static_cast<GateAcquireAwaiter*>(ctx);
        self->result_ec_ = ec;
        self->result_lease_ = (ec == SLC_OK) ? lease : 0u;
        self->on_l0_completed_callback();
    }

    static void cq_dispatch_trampoline(CoroCqRecord* rec, const slc_cq_event_t* ev) noexcept {
        if constexpr (kIsCq) {
            auto* base = static_cast<detail::OwnedCqRecord<Base>*>(rec)->owner;
            auto* self = static_cast<GateAcquireAwaiter*>(base);
            assert(ev != nullptr);
            self->result_ec_ = ev->op_ec;
            self->result_lease_ = (ev->op_ec == SLC_OK) ? ev->lease : 0u;
            self->on_l0_completed_in_cq_drain();
        } else {
            (void)rec;
            (void)ev;
        }
    }

    GateRef           gate_{};
    OpAttrs           attrs_{};
    GroupRef          group_{};
    int64_t           est_bytes_ = 0;
    slc_lease_token_t result_lease_ = 0u;
    uint32_t          ordinal_ = 0u;
    LaneClass         cls_ = LaneClass::fast;
    bool              try_fast_path_ = true;
};

static_assert(sizeof(GateAcquireAwaiter<EngineScheduler>) <= 640u,
              "GateAcquireAwaiter<EngineScheduler> exceeds 640B bound");
static_assert(sizeof(GateAcquireAwaiter<CoroCqDispatcher*>) <= 512u,
              "GateAcquireAwaiter<CoroCqDispatcher*> exceeds 512B bound");

[[nodiscard]] inline GateAcquireAwaiter<EngineScheduler> acquire(
    GateRef gate,
    LaneClass cls,
    int64_t est_bytes,
    EngineScheduler sched,
    OpAttrs attrs = {},
    CancelToken cancel = {},
    uint32_t ordinal = 0u,
    GroupRef group = {},
    bool try_fast_path = true) noexcept {
    return GateAcquireAwaiter<EngineScheduler>(
        gate, cls, est_bytes, sched, attrs, cancel, ordinal, group, try_fast_path);
}

[[nodiscard]] inline GateAcquireAwaiter<EngineScheduler> acquire(
    ByteGate& gate,
    LaneClass cls,
    int64_t est_bytes,
    EngineScheduler sched,
    OpAttrs attrs = {},
    CancelToken cancel = {},
    uint32_t ordinal = 0u,
    GroupRef group = {},
    bool try_fast_path = true) noexcept {
    return acquire(gate.ref(), cls, est_bytes, sched, attrs, cancel, ordinal, group, try_fast_path);
}

[[nodiscard]] inline GateAcquireAwaiter<CoroCqDispatcher*> acquire(
    GateRef gate,
    LaneClass cls,
    int64_t est_bytes,
    CoroCqDispatcher& cq_disp,
    OpAttrs attrs = {},
    CancelToken cancel = {},
    uint32_t ordinal = 0u,
    GroupRef group = {},
    bool try_fast_path = true) noexcept {
    return GateAcquireAwaiter<CoroCqDispatcher*>(
        gate, cls, est_bytes, &cq_disp, attrs, cancel, ordinal, group, try_fast_path);
}

[[nodiscard]] inline GateAcquireAwaiter<CoroCqDispatcher*> acquire(
    ByteGate& gate,
    LaneClass cls,
    int64_t est_bytes,
    CoroCqDispatcher& cq_disp,
    OpAttrs attrs = {},
    CancelToken cancel = {},
    uint32_t ordinal = 0u,
    GroupRef group = {},
    bool try_fast_path = true) noexcept {
    return acquire(gate.ref(), cls, est_bytes, cq_disp, attrs, cancel, ordinal, group, try_fast_path);
}

// --- (2) TokenPermitAwaiter<PermitT> (SLUICE_1.4 Token Mode, CQ-only) ---

template <typename PermitT = void>
class [[nodiscard]] TokenPermitAwaiter : private detail::OpAwaiterBase<CoroCqDispatcher*> {
    using Base = detail::OpAwaiterBase<CoroCqDispatcher*>;
    using GuardT = std::conditional_t<std::is_void_v<PermitT>, PermitGuard, TypedPermitGuard<PermitT>>;

public:
    TokenPermitAwaiter(slc_lane_t lane,
                       CoroCqDispatcher* cq_disp,
                       LaneClass cls,
                       OpAttrs attrs,
                       CancelToken cancel,
                       uint32_t ordinal,
                       GroupRef group,
                       bool try_fast_path) noexcept
        : Base(cq_disp, cancel),
          lane_(lane),
          attrs_(attrs),
          group_(group),
          ordinal_(ordinal),
          cls_(cls),
          try_fast_path_(try_fast_path) {}

    TokenPermitAwaiter(const TokenPermitAwaiter&) = delete;
    TokenPermitAwaiter& operator=(const TokenPermitAwaiter&) = delete;
    TokenPermitAwaiter(TokenPermitAwaiter&&) = delete;
    TokenPermitAwaiter& operator=(TokenPermitAwaiter&&) = delete;

    ~TokenPermitAwaiter() noexcept {
        if (result_permit_.token != 0u && lane_ != nullptr) {
            (void)slc_lane_release_permit(lane_, result_permit_.token);
            result_permit_.token = 0u;
        }
    }

    [[nodiscard]] bool await_ready() noexcept {
        if (!this->acquire_ready_target_guard()) {
            this->result_ec_ = SLC_ERR_ENGINE_CLOSING;
            return true;
        }
        if (lane_ == nullptr || !this->target_valid()) {
            this->result_ec_ = SLC_ERR_INVALID_ARG;
            this->release_target_guard();
            return true;
        }
        const CqRef disp_cq = this->cq_disp_->cq_ref();
        if (attrs_.cq.valid() && attrs_.cq != disp_cq) {
            this->result_ec_ = SLC_ERR_INVALID_ARG;
            this->release_target_guard();
            return true;
        }
        attrs_.cq = disp_cq;

        if (this->cancel_.is_cancelled()) {
            SLUICE_CORO_TEST_ON_AWAIT_READY_CANCEL();
            this->result_ec_ = to_raw(this->cancel_.reason());
            this->release_target_guard();
            return true;
        }
        if (try_fast_path_) {
            slc_lane_permit_t p{};
            const slc_err_t rc = slc_lane_try_acquire_permit(
                lane_, group_.native_handle(), ordinal_, static_cast<slc_lane_class_t>(cls_), &p);
            if (rc == SLC_OK) {
                this->result_ec_ = SLC_OK;
                result_permit_ = p;
                this->release_target_guard();
                return true;
            }
            if (rc != SLC_ERR_BUSY) {
                this->result_ec_ = rc;
                this->release_target_guard();
                return true;
            }
        }
        return false;
    }

    [[nodiscard]] bool await_suspend(std::coroutine_handle<> caller) noexcept {
        return this->suspend_with_l0(caller, [this](slc_op_t& out_op) noexcept -> slc_err_t {
            slc_op_attrs_t raw_attrs{};
            const Status as = attrs_.to_raw(raw_attrs);
            if (!as) {
                this->result_ec_ = to_raw(as.error());
                return this->result_ec_;
            }
            this->cq_rec_.owner = this;
            this->cq_rec_.dispatch_fn = &TokenPermitAwaiter::cq_dispatch_trampoline;
            this->cq_disp_->register_cq_record(&this->cq_rec_);
            slc_lane_permit_t sync_p{};
            const slc_err_t rc = slc_lane_acquire_permit_async(
                lane_,
                group_.native_handle(),
                ordinal_,
                static_cast<slc_lane_class_t>(cls_),
                &raw_attrs,
                this->op_storage_.raw(),
                &this->cq_rec_,
                &sync_p,
                &out_op);
            if (rc != SLC_PENDING) {
                this->cq_disp_->unregister_cq_record(&this->cq_rec_);
            }
            if (rc == SLC_OK) {
                this->result_ec_ = SLC_OK;
                result_permit_ = sync_p;
            } else if (rc != SLC_PENDING) {
                this->result_ec_ = rc;
            }
            return rc;
        });
    }

    [[nodiscard]] Expected<GuardT, Error> await_resume() noexcept {
        this->finish_resume_common();
        if (this->result_ec_ != SLC_OK) {
            return from_raw_error(this->result_ec_);
        }
        const slc_lane_permit_t p = std::exchange(result_permit_, slc_lane_permit_t{});
        if constexpr (std::is_void_v<PermitT>) {
            return PermitGuard::from_native(lane_, p);
        } else {
            auto guard = TypedPermitGuard<PermitT>::adopt_native_unchecked(lane_, p);
            if (!guard.valid()) {
                if (p.token != 0u) {
                    (void)slc_lane_release_permit(lane_, p.token);
                }
                return Error::type_mismatch;
            }
            return guard;
        }
    }

private:
    static void cq_dispatch_trampoline(CoroCqRecord* rec, const slc_cq_event_t* ev) noexcept {
        auto* base = static_cast<detail::OwnedCqRecord<Base>*>(rec)->owner;
        auto* self = static_cast<TokenPermitAwaiter*>(base);
        assert(ev != nullptr);
        slc_lane_permit_t p{};
        const slc_err_t rc = slc_cq_event_extract_permit(ev, &p);
        self->result_ec_ = rc;
        self->result_permit_ = (rc == SLC_OK) ? p : slc_lane_permit_t{};
        self->on_l0_completed_in_cq_drain();
    }

    slc_lane_t        lane_ = nullptr;
    OpAttrs           attrs_{};
    GroupRef          group_{};
    slc_lane_permit_t result_permit_{};
    uint32_t          ordinal_ = 0u;
    LaneClass         cls_ = LaneClass::fast;
    bool              try_fast_path_ = true;
};

static_assert(sizeof(TokenPermitAwaiter<void>) <= 512u,
              "TokenPermitAwaiter<void> exceeds 512B bound");

[[nodiscard]] inline TokenPermitAwaiter<void> acquire_permit(
    TokenLaneRef lane,
    CoroCqDispatcher& cq_disp,
    LaneClass cls,
    OpAttrs attrs = {},
    CancelToken cancel = {},
    uint32_t ordinal = 0u,
    GroupRef group = {},
    bool try_fast_path = true) noexcept {
    return TokenPermitAwaiter<void>(
        lane.native_handle(), &cq_disp, cls, attrs, cancel, ordinal, group, try_fast_path);
}

[[nodiscard]] inline TokenPermitAwaiter<void> acquire_permit(
    TokenResourceLane& lane,
    CoroCqDispatcher& cq_disp,
    LaneClass cls,
    OpAttrs attrs = {},
    CancelToken cancel = {},
    uint32_t ordinal = 0u,
    GroupRef group = {},
    bool try_fast_path = true) noexcept {
    return acquire_permit(lane.ref(), cq_disp, cls, attrs, cancel, ordinal, group, try_fast_path);
}

template <typename PermitT>
[[nodiscard]] inline TokenPermitAwaiter<PermitT> acquire_permit(
    TypedTokenLaneRef<PermitT> lane,
    CoroCqDispatcher& cq_disp,
    LaneClass cls,
    OpAttrs attrs = {},
    CancelToken cancel = {},
    uint32_t ordinal = 0u,
    GroupRef group = {},
    bool try_fast_path = true) noexcept {
    return TokenPermitAwaiter<PermitT>(
        lane.native_handle(), &cq_disp, cls, attrs, cancel, ordinal, group, try_fast_path);
}

template <typename PermitT>
[[nodiscard]] inline TokenPermitAwaiter<PermitT> acquire_permit(
    TypedTokenResourceLane<PermitT>& lane,
    CoroCqDispatcher& cq_disp,
    LaneClass cls,
    OpAttrs attrs = {},
    CancelToken cancel = {},
    uint32_t ordinal = 0u,
    GroupRef group = {},
    bool try_fast_path = true) noexcept {
    return acquire_permit(lane.ref(), cq_disp, cls, attrs, cancel, ordinal, group, try_fast_path);
}

// --- (3) LaneRunAwaiter<LeafFn, ResumeTarget, PermitT> ---

template <typename LeafFn, typename ResumeTarget, typename PermitT = void>
class [[nodiscard]] LaneRunAwaiter : private detail::OpAwaiterBase<ResumeTarget> {
    using Base = detail::OpAwaiterBase<ResumeTarget>;
    static constexpr bool kIsCq = std::is_same_v<ResumeTarget, CoroCqDispatcher*>;

    static_assert(std::is_void_v<PermitT>
                      ? is_nothrow_leaf_callable_v<LeafFn>
                      : is_nothrow_typed_leaf_callable_v<LeafFn, PermitT>,
                  "LaneRunAwaiter requires a noexcept leaf callable returning Status or slc_err_t");

public:
    template <typename Fn>
    LaneRunAwaiter(slc_lane_t lane,
                   LaneClass cls,
                   Fn&& leaf_fn,
                   ResumeTarget target,
                   OpAttrs attrs,
                   CancelToken cancel,
                   uint32_t ordinal,
                   GroupRef group) noexcept
        : Base(target, cancel),
          lane_(lane),
          attrs_(attrs),
          group_(group),
          leaf_fn_(std::forward<Fn>(leaf_fn)),
          ordinal_(ordinal),
          cls_(cls) {}

    LaneRunAwaiter(const LaneRunAwaiter&) = delete;
    LaneRunAwaiter& operator=(const LaneRunAwaiter&) = delete;
    LaneRunAwaiter(LaneRunAwaiter&&) = delete;
    LaneRunAwaiter& operator=(LaneRunAwaiter&&) = delete;

    [[nodiscard]] bool await_ready() noexcept {
        if constexpr (kIsCq) {
            if (!this->acquire_ready_target_guard()) {
                this->result_ec_ = SLC_ERR_ENGINE_CLOSING;
                return true;
            }
        }
        if (lane_ == nullptr || !this->target_valid()) {
            this->result_ec_ = SLC_ERR_INVALID_ARG;
            this->release_target_guard();
            return true;
        }
        if constexpr (kIsCq) {
            const CqRef disp_cq = this->cq_disp_->cq_ref();
            if (attrs_.cq.valid() && attrs_.cq != disp_cq) {
                this->result_ec_ = SLC_ERR_INVALID_ARG;
                this->release_target_guard();
                return true;
            }
            attrs_.cq = disp_cq;
        } else {
            if (attrs_.cq.valid()) {
                this->result_ec_ = SLC_ERR_INVALID_ARG;
                return true;
            }
        }
        if (this->cancel_.is_cancelled()) {
            SLUICE_CORO_TEST_ON_AWAIT_READY_CANCEL();
            this->result_ec_ = to_raw(this->cancel_.reason());
            this->release_target_guard();
            return true;
        }
        return false;
    }

    [[nodiscard]] bool await_suspend(std::coroutine_handle<> caller) noexcept {
        return this->suspend_with_l0(caller, [this](slc_op_t& out_op) noexcept -> slc_err_t {
            slc_op_attrs_t raw_attrs{};
            const Status as = attrs_.to_raw(raw_attrs);
            if (!as) {
                this->result_ec_ = to_raw(as.error());
                return this->result_ec_;
            }
            slc_err_t sync_leaf_rc = SLC_OK;
            slc_err_t rc = SLC_OK;
            if constexpr (kIsCq) {
                this->cq_rec_.owner = this;
                this->cq_rec_.dispatch_fn = &LaneRunAwaiter::cq_dispatch_trampoline;
                this->cq_disp_->register_cq_record(&this->cq_rec_);
                rc = slc_lane_run_async_ex(
                    lane_,
                    group_.native_handle(),
                    ordinal_,
                    static_cast<slc_lane_class_t>(cls_),
                    &raw_attrs,
                    this->op_storage_.raw(),
                    &LaneRunAwaiter::leaf_trampoline,
                    this,
                    nullptr,
                    &this->cq_rec_,
                    &sync_leaf_rc,
                    &out_op);
                if (rc != SLC_PENDING) {
                    this->cq_disp_->unregister_cq_record(&this->cq_rec_);
                }
            } else {
                rc = slc_lane_run_async_ex(
                    lane_,
                    group_.native_handle(),
                    ordinal_,
                    static_cast<slc_lane_class_t>(cls_),
                    &raw_attrs,
                    this->op_storage_.raw(),
                    &LaneRunAwaiter::leaf_trampoline,
                    this,
                    &LaneRunAwaiter::done_trampoline,
                    this,
                    &sync_leaf_rc,
                    &out_op);
            }
            if (rc == SLC_OK) {
                this->result_ec_ = SLC_OK;
                leaf_rc_ = sync_leaf_rc;
            } else if (rc != SLC_PENDING) {
                this->result_ec_ = rc;
            }
            return rc;
        });
    }

    [[nodiscard]] Expected<LaneSyncResult, Error> await_resume() noexcept {
        this->finish_resume_common();
        if (this->result_ec_ != SLC_OK) {
            return from_raw_error(this->result_ec_);
        }
        return LaneSyncResult{leaf_rc_};
    }

private:
    static slc_err_t leaf_trampoline(uint32_t permit_id, void* permit_ctx, void* leaf_ctx) noexcept {
        auto* self = static_cast<LaneRunAwaiter*>(leaf_ctx);
        if constexpr (std::is_void_v<PermitT>) {
            if constexpr (::sluice::cxx::detail::is_nothrow_invocable_exact_v<
                              Status, LeafFn&, uint32_t, void*>) {
                return self->leaf_fn_(permit_id, permit_ctx).raw_code();
            } else {
                return self->leaf_fn_(permit_id, permit_ctx);
            }
        } else {
            PermitT* const p = permit_cast_unchecked<PermitT>(permit_ctx);
            if (p == nullptr) {
                return SLC_ERR_TYPE_MISMATCH;
            }
            if constexpr (::sluice::cxx::detail::is_nothrow_invocable_exact_v<
                              Status, LeafFn&, uint32_t, PermitT&>) {
                return self->leaf_fn_(permit_id, *p).raw_code();
            } else {
                return self->leaf_fn_(permit_id, *p);
            }
        }
    }

    static void done_trampoline(void* ctx, slc_err_t op_ec, slc_err_t leaf_rc) noexcept {
        auto* self = static_cast<LaneRunAwaiter*>(ctx);
        self->result_ec_ = op_ec;
        self->leaf_rc_ = leaf_rc;
        self->on_l0_completed_callback();
    }

    static void cq_dispatch_trampoline(CoroCqRecord* rec, const slc_cq_event_t* ev) noexcept {
        if constexpr (kIsCq) {
            auto* base = static_cast<detail::OwnedCqRecord<Base>*>(rec)->owner;
            auto* self = static_cast<LaneRunAwaiter*>(base);
            assert(ev != nullptr);
            self->result_ec_ = ev->op_ec;
            self->leaf_rc_ = ev->leaf_rc;
            self->on_l0_completed_in_cq_drain();
        } else {
            (void)rec;
            (void)ev;
        }
    }

    slc_lane_t lane_ = nullptr;
    OpAttrs    attrs_{};
    GroupRef   group_{};
    LeafFn     leaf_fn_;
    slc_err_t  leaf_rc_ = SLC_OK;
    uint32_t   ordinal_ = 0u;
    LaneClass  cls_ = LaneClass::fast;
};

template <typename LeafFn>
#if SLUICE_CXX_HAS_CONCEPTS
    requires NothrowLeafCallable<std::decay_t<LeafFn>>
#endif
[[nodiscard]] inline LaneRunAwaiter<std::decay_t<LeafFn>, EngineScheduler, void> run_on_lane(
    LaneRef lane,
    LaneClass cls,
    LeafFn&& leaf_fn,
    EngineScheduler sched,
    OpAttrs attrs = {},
    CancelToken cancel = {},
    uint32_t ordinal = 0u,
    GroupRef group = {}) noexcept {
    return LaneRunAwaiter<std::decay_t<LeafFn>, EngineScheduler, void>(
        lane.native_handle(), cls, std::forward<LeafFn>(leaf_fn), sched, attrs, cancel, ordinal, group);
}

template <typename LeafFn>
#if SLUICE_CXX_HAS_CONCEPTS
    requires NothrowLeafCallable<std::decay_t<LeafFn>>
#endif
[[nodiscard]] inline LaneRunAwaiter<std::decay_t<LeafFn>, EngineScheduler, void> run_on_lane(
    ResourceLane& lane,
    LaneClass cls,
    LeafFn&& leaf_fn,
    EngineScheduler sched,
    OpAttrs attrs = {},
    CancelToken cancel = {},
    uint32_t ordinal = 0u,
    GroupRef group = {}) noexcept {
    return run_on_lane(lane.ref(), cls, std::forward<LeafFn>(leaf_fn), sched, attrs, cancel, ordinal, group);
}

template <typename LeafFn>
#if SLUICE_CXX_HAS_CONCEPTS
    requires NothrowLeafCallable<std::decay_t<LeafFn>>
#endif
[[nodiscard]] inline LaneRunAwaiter<std::decay_t<LeafFn>, CoroCqDispatcher*, void> run_on_lane(
    LaneRef lane,
    LaneClass cls,
    LeafFn&& leaf_fn,
    CoroCqDispatcher& cq_disp,
    OpAttrs attrs = {},
    CancelToken cancel = {},
    uint32_t ordinal = 0u,
    GroupRef group = {}) noexcept {
    return LaneRunAwaiter<std::decay_t<LeafFn>, CoroCqDispatcher*, void>(
        lane.native_handle(), cls, std::forward<LeafFn>(leaf_fn), &cq_disp, attrs, cancel, ordinal, group);
}

template <typename LeafFn>
#if SLUICE_CXX_HAS_CONCEPTS
    requires NothrowLeafCallable<std::decay_t<LeafFn>>
#endif
[[nodiscard]] inline LaneRunAwaiter<std::decay_t<LeafFn>, CoroCqDispatcher*, void> run_on_lane(
    ResourceLane& lane,
    LaneClass cls,
    LeafFn&& leaf_fn,
    CoroCqDispatcher& cq_disp,
    OpAttrs attrs = {},
    CancelToken cancel = {},
    uint32_t ordinal = 0u,
    GroupRef group = {}) noexcept {
    return run_on_lane(lane.ref(), cls, std::forward<LeafFn>(leaf_fn), cq_disp, attrs, cancel, ordinal, group);
}

template <typename PermitT, typename LeafFn>
#if SLUICE_CXX_HAS_CONCEPTS
    requires NothrowTypedLeafCallable<std::decay_t<LeafFn>, PermitT>
#endif
[[nodiscard]] inline LaneRunAwaiter<std::decay_t<LeafFn>, EngineScheduler, PermitT> run_on_lane(
    TypedLaneRef<PermitT> lane,
    LaneClass cls,
    LeafFn&& leaf_fn,
    EngineScheduler sched,
    OpAttrs attrs = {},
    CancelToken cancel = {},
    uint32_t ordinal = 0u,
    GroupRef group = {}) noexcept {
    return LaneRunAwaiter<std::decay_t<LeafFn>, EngineScheduler, PermitT>(
        lane.native_handle(), cls, std::forward<LeafFn>(leaf_fn), sched, attrs, cancel, ordinal, group);
}

template <typename PermitT, typename LeafFn>
#if SLUICE_CXX_HAS_CONCEPTS
    requires NothrowTypedLeafCallable<std::decay_t<LeafFn>, PermitT>
#endif
[[nodiscard]] inline LaneRunAwaiter<std::decay_t<LeafFn>, EngineScheduler, PermitT> run_on_lane(
    TypedResourceLane<PermitT>& lane,
    LaneClass cls,
    LeafFn&& leaf_fn,
    EngineScheduler sched,
    OpAttrs attrs = {},
    CancelToken cancel = {},
    uint32_t ordinal = 0u,
    GroupRef group = {}) noexcept {
    return run_on_lane(lane.ref(), cls, std::forward<LeafFn>(leaf_fn), sched, attrs, cancel, ordinal, group);
}

template <typename PermitT, typename LeafFn>
#if SLUICE_CXX_HAS_CONCEPTS
    requires NothrowTypedLeafCallable<std::decay_t<LeafFn>, PermitT>
#endif
[[nodiscard]] inline LaneRunAwaiter<std::decay_t<LeafFn>, CoroCqDispatcher*, PermitT> run_on_lane(
    TypedLaneRef<PermitT> lane,
    LaneClass cls,
    LeafFn&& leaf_fn,
    CoroCqDispatcher& cq_disp,
    OpAttrs attrs = {},
    CancelToken cancel = {},
    uint32_t ordinal = 0u,
    GroupRef group = {}) noexcept {
    return LaneRunAwaiter<std::decay_t<LeafFn>, CoroCqDispatcher*, PermitT>(
        lane.native_handle(), cls, std::forward<LeafFn>(leaf_fn), &cq_disp, attrs, cancel, ordinal, group);
}

template <typename PermitT, typename LeafFn>
#if SLUICE_CXX_HAS_CONCEPTS
    requires NothrowTypedLeafCallable<std::decay_t<LeafFn>, PermitT>
#endif
[[nodiscard]] inline LaneRunAwaiter<std::decay_t<LeafFn>, CoroCqDispatcher*, PermitT> run_on_lane(
    TypedResourceLane<PermitT>& lane,
    LaneClass cls,
    LeafFn&& leaf_fn,
    CoroCqDispatcher& cq_disp,
    OpAttrs attrs = {},
    CancelToken cancel = {},
    uint32_t ordinal = 0u,
    GroupRef group = {}) noexcept {
    return run_on_lane(lane.ref(), cls, std::forward<LeafFn>(leaf_fn), cq_disp, attrs, cancel, ordinal, group);
}

// --- (4) EngineScheduleAwaiter (schedule_on / yield_on) ---

class [[nodiscard]] EngineScheduleAwaiter {
public:
    EngineScheduleAwaiter(EngineScheduler sched, CancelToken cancel) noexcept
        : sched_(sched), cancel_(cancel) {}

    EngineScheduleAwaiter(const EngineScheduleAwaiter&) = delete;
    EngineScheduleAwaiter& operator=(const EngineScheduleAwaiter&) = delete;
    EngineScheduleAwaiter(EngineScheduleAwaiter&&) = delete;
    EngineScheduleAwaiter& operator=(EngineScheduleAwaiter&&) = delete;

    ~EngineScheduleAwaiter() noexcept {
        if (in_flight_.load(std::memory_order_acquire) != 0u) {
            ::sluice::cxx::detail::fatal_dtor_error("EngineScheduleAwaiter", Error::busy);
        }
    }

    [[nodiscard]] bool await_ready() noexcept {
        if (!sched_.valid()) {
            result_ec_ = SLC_ERR_INVALID_ARG;
            return true;
        }
        if (cancel_.is_cancelled()) {
            result_ec_ = to_raw(cancel_.reason());
            return true;
        }
        return false;
    }

    [[nodiscard]] bool await_suspend(std::coroutine_handle<> caller) noexcept {
        in_flight_.store(1u, std::memory_order_release);
        const slc_priority_t raw_prio =
            to_raw_priority(sched_.priority, sched_.flags | PriorityFlags::scoped_slot);
        const slc_lane_class_t raw_cls = static_cast<slc_lane_class_t>(sched_.lane_class);
        const slc_err_t rc = slc_engine_post_node(
            sched_.engine,
            node_.raw(),
            raw_prio,
            raw_cls,
            &detail::resume_coro_trampoline,
            caller.address(),
            nullptr);
        if (rc != SLC_OK) {
            in_flight_.store(0u, std::memory_order_release);
            result_ec_ = rc;
            return false;
        }
        return true; // Never touch `this` again!
    }

    [[nodiscard]] Status await_resume() noexcept {
        in_flight_.store(0u, std::memory_order_release);
        return status_from_raw(result_ec_);
    }

private:
    TaskNode             node_{};
    EngineScheduler      sched_{};
    CancelToken          cancel_{};
    slc_err_t            result_ec_ = SLC_OK;
    std::atomic<uint8_t> in_flight_{0u};
};

static_assert(sizeof(EngineScheduleAwaiter) <= 192u,
              "EngineScheduleAwaiter exceeds 192B bound");

[[nodiscard]] inline EngineScheduleAwaiter schedule_on(
    slc_engine_t eng,
    Priority prio = Priority::p1_compute,
    LaneClass cls = LaneClass::fast,
    CancelToken cancel = {},
    PriorityFlags flags = PriorityFlags::none) noexcept {
    return EngineScheduleAwaiter(EngineScheduler(eng, prio, cls, flags), cancel);
}

[[nodiscard]] inline EngineScheduleAwaiter schedule_on(
    Engine& eng,
    Priority prio = Priority::p1_compute,
    LaneClass cls = LaneClass::fast,
    CancelToken cancel = {},
    PriorityFlags flags = PriorityFlags::none) noexcept {
    return EngineScheduleAwaiter(EngineScheduler(eng, prio, cls, flags), cancel);
}

[[nodiscard]] inline EngineScheduleAwaiter schedule_on(
    EngineScheduler sched,
    CancelToken cancel = {}) noexcept {
    return EngineScheduleAwaiter(sched, cancel);
}

[[nodiscard]] inline EngineScheduleAwaiter yield_on(
    Engine& eng,
    Priority prio = Priority::p1_compute,
    LaneClass cls = LaneClass::fast,
    CancelToken cancel = {}) noexcept {
    return schedule_on(eng, prio, cls, cancel);
}

// --- (5a) GroupDrainAwaiter (coro::wait_drained) ---

class [[nodiscard]] GroupDrainAwaiter {
public:
    GroupDrainAwaiter(GroupRef group,
                      CoroCqDispatcher* cq_disp,
                      CancelToken cancel,
                      uint64_t user_tag) noexcept
        : group_(group), cq_disp_(cq_disp), cancel_(cancel), user_tag_(user_tag) {}

    GroupDrainAwaiter(const GroupDrainAwaiter&) = delete;
    GroupDrainAwaiter& operator=(const GroupDrainAwaiter&) = delete;
    GroupDrainAwaiter(GroupDrainAwaiter&&) = delete;
    GroupDrainAwaiter& operator=(GroupDrainAwaiter&&) = delete;

    ~GroupDrainAwaiter() noexcept {
        if (in_flight_.load(std::memory_order_acquire) != 0u) {
            ::sluice::cxx::detail::fatal_dtor_error("GroupDrainAwaiter", Error::busy);
        }
    }

    [[nodiscard]] bool await_ready() noexcept {
        if (!group_.valid() || cq_disp_ == nullptr) {
            result_ec_ = SLC_ERR_INVALID_ARG;
            return true;
        }
        if (!cq_usage_.try_acquire(cq_disp_)) {
            result_ec_ = SLC_ERR_ENGINE_CLOSING;
            return true;
        }
        if (!cq_disp_->valid()) {
            result_ec_ = SLC_ERR_INVALID_ARG;
            cq_usage_.release();
            return true;
        }
        return false;
    }

    [[nodiscard]] bool await_suspend(std::coroutine_handle<> caller) noexcept {
        coro_ = caller;
        cq_rec_.owner = this;
        cq_rec_.dispatch_fn = &GroupDrainAwaiter::cq_dispatch_trampoline;
        in_flight_.store(1u, std::memory_order_release);

        if (cancel_.valid()) {
            if (!cancel_reg_.try_register(cancel_, &GroupDrainAwaiter::on_cancel_trampoline, this)) {
                (void)slc_group_request_cancel(group_.native_handle(), 0u, to_raw(cancel_.reason()));
            }
        }

        // A4: Keep an extra local registration ref alive until slc_group_notify_on_drained returns,
        // preventing CQ shutdown/destroy while C wake_fn is still unwinding on an already-drained group.
        detail::CoroCqUsageGuard reg_guard;
        reg_guard.acquire_additional_unchecked(cq_disp_);
        cq_disp_->register_cq_record(&cq_rec_);

        const slc_err_t rc = slc_group_notify_on_drained(
            group_.native_handle(),
            cq_disp_->cq_ref().native_handle(),
            cq_node_.raw(),
            &cq_rec_,
            user_tag_);
        if (rc != SLC_OK) {
            cq_disp_->unregister_cq_record(&cq_rec_);
            in_flight_.store(0u, std::memory_order_release);
            cancel_reg_.unregister();
            result_ec_ = rc;
            reg_guard.release();
            cq_usage_.release();
            return false;
        }
        // Success: reg_guard destructor releases the extra registration ref now that C returned.
        return true;
    }

    [[nodiscard]] Status await_resume() noexcept {
        cancel_reg_.unregister();
        return status_from_raw(result_ec_);
    }

private:
    static void on_cancel_trampoline(void* ctx) noexcept {
        auto* self = static_cast<GroupDrainAwaiter*>(ctx);
        (void)slc_group_request_cancel(
            self->group_.native_handle(), 0u, to_raw(self->cancel_.reason()));
    }

    static void cq_dispatch_trampoline(CoroCqRecord* rec, const slc_cq_event_t* ev) noexcept {
        auto* self = static_cast<detail::OwnedCqRecord<GroupDrainAwaiter>*>(rec)->owner;
        assert(ev != nullptr);
        self->result_ec_ = ev->op_ec;
        self->in_flight_.store(0u, std::memory_order_release);
        const std::coroutine_handle<> h = self->coro_;
        self->cq_usage_.release();
        h.resume();
    }

    CqNode                                      cq_node_{};
    CancelCallbackNode                          cancel_reg_{};
    detail::OwnedCqRecord<GroupDrainAwaiter>    cq_rec_{};
    GroupRef                                    group_{};
    CoroCqDispatcher*        cq_disp_ = nullptr;
    detail::CoroCqUsageGuard cq_usage_{};
    CancelToken              cancel_{};
    std::coroutine_handle<>  coro_{};
    uint64_t                 user_tag_ = 0u;
    slc_err_t                result_ec_ = SLC_OK;
    std::atomic<uint8_t>     in_flight_{0u};
};

static_assert(sizeof(GroupDrainAwaiter) <= 192u, "GroupDrainAwaiter exceeds 192B bound");

[[nodiscard]] inline GroupDrainAwaiter wait_drained(
    GroupRef group,
    CoroCqDispatcher& cq_disp,
    CancelToken cancel = {},
    uint64_t user_tag = 0u) noexcept {
    return GroupDrainAwaiter(group, &cq_disp, cancel, user_tag);
}

[[nodiscard]] inline GroupDrainAwaiter wait_drained(
    TaskGroup& group,
    CoroCqDispatcher& cq_disp,
    CancelToken cancel = {},
    uint64_t user_tag = 0u) noexcept {
    return wait_drained(group.ref(), cq_disp, cancel, user_tag);
}

// --- (5b) CommitterDoneAwaiter (coro::wait_done) ---

class [[nodiscard]] CommitterDoneAwaiter {
public:
    CommitterDoneAwaiter(slc_committer_t committer,
                         CoroCqDispatcher* cq_disp,
                         uint64_t user_tag) noexcept
        : committer_(committer), cq_disp_(cq_disp), user_tag_(user_tag) {}

    CommitterDoneAwaiter(const CommitterDoneAwaiter&) = delete;
    CommitterDoneAwaiter& operator=(const CommitterDoneAwaiter&) = delete;
    CommitterDoneAwaiter(CommitterDoneAwaiter&&) = delete;
    CommitterDoneAwaiter& operator=(CommitterDoneAwaiter&&) = delete;

    ~CommitterDoneAwaiter() noexcept {
        if (in_flight_.load(std::memory_order_acquire) != 0u) {
            ::sluice::cxx::detail::fatal_dtor_error("CommitterDoneAwaiter", Error::busy);
        }
    }

    [[nodiscard]] bool await_ready() noexcept {
        if (committer_ == nullptr || cq_disp_ == nullptr) {
            result_ec_ = SLC_ERR_INVALID_ARG;
            return true;
        }
        if (!cq_usage_.try_acquire(cq_disp_)) {
            result_ec_ = SLC_ERR_ENGINE_CLOSING;
            return true;
        }
        if (!cq_disp_->valid()) {
            result_ec_ = SLC_ERR_INVALID_ARG;
            cq_usage_.release();
            return true;
        }
        return false;
    }

    [[nodiscard]] bool await_suspend(std::coroutine_handle<> caller) noexcept {
        coro_ = caller;
        cq_rec_.owner = this;
        cq_rec_.dispatch_fn = &CommitterDoneAwaiter::cq_dispatch_trampoline;
        in_flight_.store(1u, std::memory_order_release);

        // A4: Keep registration ref alive until slc_committer_notify_on_done returns.
        detail::CoroCqUsageGuard reg_guard;
        reg_guard.acquire_additional_unchecked(cq_disp_);
        cq_disp_->register_cq_record(&cq_rec_);

        const slc_err_t rc = slc_committer_notify_on_done(
            committer_,
            cq_disp_->cq_ref().native_handle(),
            cq_node_.raw(),
            &cq_rec_,
            user_tag_);
        if (rc != SLC_OK) {
            cq_disp_->unregister_cq_record(&cq_rec_);
            in_flight_.store(0u, std::memory_order_release);
            result_ec_ = rc;
            reg_guard.release();
            cq_usage_.release();
            return false;
        }
        return true;
    }

    [[nodiscard]] Status await_resume() noexcept {
        return status_from_raw(result_ec_);
    }

private:
    static void cq_dispatch_trampoline(CoroCqRecord* rec, const slc_cq_event_t* ev) noexcept {
        auto* self = static_cast<detail::OwnedCqRecord<CommitterDoneAwaiter>*>(rec)->owner;
        assert(ev != nullptr);
        self->result_ec_ = ev->op_ec;
        self->in_flight_.store(0u, std::memory_order_release);
        const std::coroutine_handle<> h = self->coro_;
        self->cq_usage_.release();
        h.resume();
    }

    CqNode                                      cq_node_{};
    detail::OwnedCqRecord<CommitterDoneAwaiter> cq_rec_{};
    slc_committer_t                             committer_ = nullptr;
    CoroCqDispatcher*        cq_disp_ = nullptr;
    detail::CoroCqUsageGuard cq_usage_{};
    std::coroutine_handle<>  coro_{};
    uint64_t                 user_tag_ = 0u;
    slc_err_t                result_ec_ = SLC_OK;
    std::atomic<uint8_t>     in_flight_{0u};
};

static_assert(sizeof(CommitterDoneAwaiter) <= 136u, "CommitterDoneAwaiter exceeds 136B bound");

[[nodiscard]] inline CommitterDoneAwaiter wait_done(
    slc_committer_t committer,
    CoroCqDispatcher& cq_disp,
    uint64_t user_tag = 0u) noexcept {
    return CommitterDoneAwaiter(committer, &cq_disp, user_tag);
}

[[nodiscard]] inline CommitterDoneAwaiter wait_done(
    OrderedCommitter& committer,
    CoroCqDispatcher& cq_disp,
    uint64_t user_tag = 0u) noexcept {
    return wait_done(committer.native_handle(), cq_disp, user_tag);
}

template <typename T, typename Deleter>
[[nodiscard]] inline CommitterDoneAwaiter wait_done(
    TypedOrderedCommitter<T, Deleter>& committer,
    CoroCqDispatcher& cq_disp,
    uint64_t user_tag = 0u) noexcept {
    return wait_done(committer.native_handle(), cq_disp, user_tag);
}

template <typename T>
[[nodiscard]] inline CommitterDoneAwaiter wait_done(
    ValueOrderedCommitter<T>& committer,
    CoroCqDispatcher& cq_disp,
    uint64_t user_tag = 0u) noexcept {
    return wait_done(committer.native_handle(), cq_disp, user_tag);
}

// ============================================================================
// 8. Structured Concurrency: when_all & CoroScope
// ============================================================================

enum class GroupPolicy : uint8_t {
    fail_fast   = 0u,
    collect_all = 1u,
};

namespace detail {

template <typename T>
struct WhenAllSlotResultImpl {
    using type = Expected<T, Error>;
};

template <>
struct WhenAllSlotResultImpl<void> {
    using type = Status;
};

template <typename U>
struct WhenAllSlotResultImpl<Expected<U, Error>> {
    using type = Expected<U, Error>;
};

template <typename U, typename CustomE>
struct WhenAllSlotResultImpl<Expected<U, CustomE>> {
    static_assert(std::is_same_v<CustomE, Error>,
                  "when_all / CoroScope only supports Expected<U, sluice::cxx::Error> (not custom error types)");
};

enum class ErrorReportPolicy : uint8_t {
    primary_reportable = 0u,
    derived_local_only = 1u,
};

template <typename R>
class SlotStorage {
public:
    SlotStorage() noexcept = default;
    SlotStorage(const SlotStorage&) = delete;
    SlotStorage& operator=(const SlotStorage&) = delete;
    SlotStorage(SlotStorage&&) = delete;
    SlotStorage& operator=(SlotStorage&&) = delete;

    ~SlotStorage() noexcept {
        reset();
    }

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

    [[nodiscard]] const R& get() const noexcept {
        assert(constructed_ && "SlotStorage::get called when unconstructed");
        return *std::launder(reinterpret_cast<const R*>(raw_));
    }

    [[nodiscard]] R take() noexcept(std::is_nothrow_move_constructible_v<R>) {
        assert(constructed_ && "SlotStorage::take called when unconstructed");
        return std::move(*std::launder(reinterpret_cast<R*>(raw_)));
    }

private:
    alignas(R) unsigned char raw_[sizeof(R)]{};
    bool                     constructed_ = false;
};

struct TwoTierErrorTracker {
    // P2-m1: mutable so first_error() const never needs const_cast.
    mutable std::atomic_flag lock = ATOMIC_FLAG_INIT;
    bool                     has_primary = false;
    uint32_t                 primary_ord = 0u;
    std::size_t              primary_slot = 0u;
    Error                    primary_err = Error::internal;
    bool                     has_derived = false;
    uint32_t                 derived_ord = 0u;
    std::size_t              derived_slot = 0u;
    Error                    derived_err = Error::cancelled;

    // F1 + P2-M1: Update only under lock; caller invokes group_.report_error / local_cancel_ AFTER unlock!
    // Tie-breaks duplicate ordinals deterministically by (ordinal, slot_idx).
    void record(uint32_t ord, std::size_t slot_idx, Error err, ErrorReportPolicy rp) noexcept {
        SpinLockGuard lk(lock);
        if (rp == ErrorReportPolicy::primary_reportable) {
            if (!has_primary || ord < primary_ord ||
                (ord == primary_ord && slot_idx < primary_slot)) {
                has_primary = true;
                primary_ord = ord;
                primary_slot = slot_idx;
                primary_err = err;
            }
        } else {
            if (!has_derived || ord < derived_ord ||
                (ord == derived_ord && slot_idx < derived_slot)) {
                has_derived = true;
                derived_ord = ord;
                derived_slot = slot_idx;
                derived_err = err;
            }
        }
    }

    [[nodiscard]] MinError first_error() const noexcept {
        SpinLockGuard lk(lock);
        if (has_primary) {
            return MinError{primary_ord, Status(primary_err)};
        }
        if (has_derived) {
            return MinError{derived_ord, Status(derived_err)};
        }
        return MinError{0u, Status::ok()};
    }
};

[[nodiscard]] inline ErrorReportPolicy classify_child_error(Error err) noexcept {
    if (err == Error::cancelled || err == Error::engine_closing) {
        return ErrorReportPolicy::derived_local_only;
    }
    return ErrorReportPolicy::primary_reportable;
}

// F2: Handle [[nodiscard]] Status from group.report_error(ord, err) explicitly.
inline void report_primary_to_group(GroupRef group, uint32_t ord, Error err) noexcept {
    if (!group.valid()) {
        return;
    }
    const Status report_st = group.report_error(ord, err);
    if (!report_st) {
        // Group may already be sealed/cancelled, or fork-poisoned in a child process.
        // Slot and TwoTierErrorTracker already recorded the primary error; nothing further to abort.
        (void)report_st.error();
    }
}

} // namespace detail

template <typename T>
using WhenAllSlotResult = typename detail::WhenAllSlotResultImpl<T>::type;

template <typename... Ts>
struct WhenAllResult {
    std::tuple<WhenAllSlotResult<Ts>...> results{};
    MinError                             first_err{};

    [[nodiscard]] constexpr bool all_ok() const noexcept { return !first_err.has_error(); }
    [[nodiscard]] constexpr MinError first_error() const noexcept { return first_err; }

    template <std::size_t I>
    [[nodiscard]] constexpr auto& get() & noexcept {
        static_assert(I < sizeof...(Ts), "WhenAllResult::get index out of range");
        return std::get<I>(results);
    }

    template <std::size_t I>
    [[nodiscard]] constexpr const auto& get() const& noexcept {
        static_assert(I < sizeof...(Ts), "WhenAllResult::get index out of range");
        return std::get<I>(results);
    }

    template <std::size_t I>
    [[nodiscard]] constexpr auto&& get() && noexcept {
        static_assert(I < sizeof...(Ts), "WhenAllResult::get index out of range");
        return std::get<I>(std::move(results));
    }
};

// --- 8.1 WhenAllAwaiter ---

template <typename ResumeTarget, bool HasGroup, typename... Ts>
class [[nodiscard]] WhenAllAwaiter : public detail::EnvAwareTag {
    static constexpr std::size_t kCount = sizeof...(Ts);
    static constexpr bool kIsCq = std::is_same_v<ResumeTarget, CoroCqDispatcher*>;

    struct SlotMeta {
        TaskNode                            launch_node{};
        detail::OwnedCqRecord<SlotMeta>     cleanup_rec{};
        CoroEnv                             env{};
        WhenAllAwaiter*         parent = nullptr;
        std::coroutine_handle<> child_handle{};
        uint32_t                index = 0u;
        uint32_t                ordinal = 0u;
        bool                    started = false;
        std::atomic<uint8_t>    settled{0u};
    };

public:
    WhenAllAwaiter(ResumeTarget resume_target,
                   GroupRef group,
                   Priority group_prio,
                   GroupPolicy policy,
                   CancelToken parent_cancel,
                   Task<Ts>&&... tasks) noexcept
        : resume_target_(resume_target),
          launch_sched_(default_launch_sched(resume_target)),
          group_(group),
          group_prio_(group_prio),
          policy_(policy),
          parent_cancel_(parent_cancel),
          tasks_(std::move(tasks)...) {}

    WhenAllAwaiter(ResumeTarget resume_target,
                   EngineScheduler launch_sched,
                   GroupRef group,
                   Priority group_prio,
                   GroupPolicy policy,
                   CancelToken parent_cancel,
                   Task<Ts>&&... tasks) noexcept
        : resume_target_(resume_target),
          launch_sched_(launch_sched),
          group_(group),
          group_prio_(group_prio),
          policy_(policy),
          parent_cancel_(parent_cancel),
          tasks_(std::move(tasks)...) {}

    WhenAllAwaiter(const WhenAllAwaiter&) = delete;
    WhenAllAwaiter& operator=(const WhenAllAwaiter&) = delete;
    WhenAllAwaiter(WhenAllAwaiter&&) = delete;
    WhenAllAwaiter& operator=(WhenAllAwaiter&&) = delete;

    ~WhenAllAwaiter() noexcept {
        if (remaining_.load(std::memory_order_acquire) != 0u) {
            ::sluice::cxx::detail::fatal_dtor_error("WhenAllAwaiter", Error::busy);
        }
    }

    void bind_parent_env(const CoroEnv* parent_env) noexcept {
        if (parent_env != nullptr && !parent_cancel_.valid()) {
            parent_cancel_ = parent_env->cancel;
        }
    }

    [[nodiscard]] constexpr bool await_ready() const noexcept { return kCount == 0u; }

    [[nodiscard]] bool await_suspend(std::coroutine_handle<> caller) noexcept {
        if constexpr (kCount == 0u) {
            return false;
        } else {
            parent_coro_ = caller;
            if constexpr (kIsCq) {
                if (!parent_cq_usage_.try_acquire(resume_target_)) {
                    abort_unstarted_children(Error::engine_closing);
                    return false;
                }
                if (resume_target_ == nullptr || !resume_target_->valid() ||
                    (!HasGroup && !launch_sched_.valid())) {
                    parent_cq_usage_.release();
                    abort_unstarted_children(Error::invalid_arg);
                    return false;
                }
            } else {
                if (!resume_target_.valid()) {
                    abort_unstarted_children(Error::invalid_arg);
                    return false;
                }
                auto g = TrackedOpGuard::begin(resume_target_.engine);
                if (!g) {
                    abort_unstarted_children(g.error());
                    return false;
                }
                parent_tracked_ = std::move(*g);
            }
            if constexpr (HasGroup) {
                if (!group_.valid()) {
                    release_parent_guard();
                    abort_unstarted_children(Error::invalid_arg);
                    return false;
                }
            }

            if (parent_cancel_.valid()) {
                if (!parent_cancel_reg_.try_register(
                        parent_cancel_, &WhenAllAwaiter::on_parent_cancel_trampoline, this)) {
                    (void)local_cancel_.request_cancel(Error::cancelled);
                    if constexpr (HasGroup) {
                        (void)group_.request_cancel(0u, Error::cancelled);
                    }
                }
            }

            remaining_.store(1u, std::memory_order_relaxed);
            launch_all(std::make_index_sequence<kCount>{});

            // Release the initiator guard.
            const uint32_t prev = remaining_.fetch_sub(1u, std::memory_order_acq_rel);
            if (prev == 1u) {
                parent_cancel_reg_.unregister();
                release_parent_guard();
                return false;
            }
            return true;
        }
    }

    [[nodiscard]] std::tuple<WhenAllSlotResult<Ts>...> await_resume() noexcept {
        if constexpr (kCount == 0u) {
            return std::tuple<>{};
        } else {
            parent_cancel_reg_.unregister();
            return take_all_results(std::make_index_sequence<kCount>{});
        }
    }

    [[nodiscard]] WhenAllResult<Ts...> await_resume_summary() noexcept {
        if constexpr (kCount == 0u) {
            return WhenAllResult<Ts...>{};
        } else {
            parent_cancel_reg_.unregister();
            return WhenAllResult<Ts...>{
                take_all_results(std::make_index_sequence<kCount>{}),
                err_tracker_.first_error()};
        }
    }

private:
    static constexpr EngineScheduler default_launch_sched(ResumeTarget rt) noexcept {
        if constexpr (kIsCq) {
            (void)rt;
            return EngineScheduler{};
        } else {
            return rt;
        }
    }

    void release_parent_guard() noexcept {
        if constexpr (kIsCq) {
            parent_cq_usage_.release();
        } else {
            (void)parent_tracked_.end();
        }
    }

    static void on_parent_cancel_trampoline(void* ctx) noexcept {
        auto* self = static_cast<WhenAllAwaiter*>(ctx);
        (void)self->local_cancel_.request_cancel(Error::cancelled);
        if constexpr (HasGroup) {
            if (self->group_.valid()) {
                (void)self->group_.request_cancel(0u, Error::cancelled);
            }
        }
    }

    // A2 + F1 + F2 + A8: Unconditional settled.exchange outside assert; unlock before external calls.
    template <std::size_t I, typename Val>
    void finalize_child_success(Val&& val) noexcept {
        const uint8_t old = slots_[I].settled.exchange(1u, std::memory_order_acq_rel);
        assert(old == 0u && "WhenAllAwaiter child settled twice");
        if (old != 0u) {
            ::sluice::cxx::detail::fatal_dtor_error("WhenAllAwaiter::double_settle", Error::internal);
        }
        std::get<I>(results_).emplace(std::forward<Val>(val));
    }

    template <std::size_t I>
    void finalize_child_error(Error err,
                              detail::ErrorReportPolicy report_policy,
                              bool allow_cancel_broadcast = true) noexcept {
        const uint8_t old = slots_[I].settled.exchange(1u, std::memory_order_acq_rel);
        assert(old == 0u && "WhenAllAwaiter child settled twice");
        if (old != 0u) {
            ::sluice::cxx::detail::fatal_dtor_error("WhenAllAwaiter::double_settle", Error::internal);
        }
        std::get<I>(results_).emplace(unexpect, err);
        const uint32_t ord = static_cast<uint32_t>(I);
        // F1 + P2-M1: err_tracker_.record acquires & releases lock before any external call.
        err_tracker_.record(ord, I, err, report_policy);
        if (report_policy == detail::ErrorReportPolicy::primary_reportable) {
            if constexpr (HasGroup) {
                detail::report_primary_to_group(group_, ord, err);
            }
        }
        if (allow_cancel_broadcast && policy_ == GroupPolicy::fail_fast) {
            (void)local_cancel_.request_cancel(Error::cancelled);
        }
    }

    template <std::size_t I>
    void abort_one_unstarted(Error err) noexcept {
        if (auto h = detail::TaskAccess::release_handle(std::get<I>(tasks_))) {
            h.destroy();
        }
        // A8: Skip local_cancel_ broadcast when 0 children were started.
        finalize_child_error<I>(err, detail::ErrorReportPolicy::derived_local_only, false);
    }

    template <std::size_t... Is>
    void abort_unstarted_impl(Error err, std::index_sequence<Is...>) noexcept {
        (abort_one_unstarted<Is>(err), ...);
    }

    void abort_unstarted_children(Error err) noexcept {
        abort_unstarted_impl(err, std::make_index_sequence<kCount>{});
    }

    static void parent_resume_cq_dispatch(CoroCqRecord* rec,
                                          const slc_cq_event_t* /*ev*/) noexcept {
        if constexpr (kIsCq) {
            auto* self = static_cast<detail::OwnedCqRecord<WhenAllAwaiter>*>(rec)->owner;
            const std::coroutine_handle<> h = self->parent_coro_;
            self->parent_cq_usage_.release();
            h.resume();
        } else {
            (void)rec;
        }
    }

    // Unified unit release (used by Unit A, normal Unit B, and pruned Unit B per A3).
    uint32_t release_unit_and_maybe_resume_parent(bool in_cq_drain_context = false) noexcept {
        const uint32_t prev = remaining_.fetch_sub(1u, std::memory_order_acq_rel);
        if (prev != 1u) {
            return prev;
        }
        if constexpr (kIsCq) {
            if (in_cq_drain_context) {
                const std::coroutine_handle<> h = parent_coro_;
                parent_cq_usage_.release();
                h.resume();
            } else {
                parent_resume_rec_.owner = this;
                parent_resume_rec_.dispatch_fn = &WhenAllAwaiter::parent_resume_cq_dispatch;
                resume_target_->enqueue_deferred(&parent_resume_rec_);
            }
        } else {
            const slc_engine_t eng = parent_tracked_.release();
            void* const coro_addr = parent_coro_.address();
            slc_task_node_t* const node_raw = parent_resume_node_.raw();
            const slc_priority_t raw_prio = to_raw_priority(
                resume_target_.priority,
                resume_target_.flags | PriorityFlags::completion_drain | PriorityFlags::scoped_slot);
            const slc_lane_class_t raw_cls =
                static_cast<slc_lane_class_t>(resume_target_.lane_class);

            const slc_err_t post_rc = slc_engine_post_node(
                eng, node_raw, raw_prio, raw_cls, &detail::resume_coro_trampoline, coro_addr, nullptr);
            (void)slc_engine_track_op_end(eng);
            if (post_rc != SLC_OK && post_rc != SLC_ERR_FORK_POISONED) {
                ::sluice::cxx::detail::fatal_dtor_error(
                    "coro::when_all_resume", from_raw_error(post_rc));
            }
        }
        return prev;
    }

    template <std::size_t I>
    static std::coroutine_handle<> child_finish_fn(void* slot_ctx,
                                                   std::coroutine_handle<> self_erased) noexcept {
        using Ti = std::tuple_element_t<I, std::tuple<Ts...>>;
        using HandleT = typename Task<Ti>::handle_type;
        auto* slot = static_cast<SlotMeta*>(slot_ctx);
        WhenAllAwaiter* const parent = slot->parent;
        HandleT h = HandleT::from_address(self_erased.address());

        // B07-R2-01: Move result to stack local, destroy child frame immediately, then single-construct slot.
        if constexpr (std::is_void_v<Ti>) {
            h.destroy();
            parent->template finalize_child_success<I>(Status::ok());
        } else if constexpr (detail::is_sluice_error_expected_v<Ti>) {
            Ti local_res = h.promise().take_result();
            h.destroy();
            if (local_res.has_value()) {
                parent->template finalize_child_success<I>(std::move(local_res));
            } else {
                const Error err = local_res.error();
                parent->template finalize_child_error<I>(err, detail::classify_child_error(err));
            }
        } else {
            Ti local_val = h.promise().take_result();
            h.destroy();
            parent->template finalize_child_success<I>(
                WhenAllSlotResult<Ti>(in_place, std::move(local_val)));
        }

        parent->release_unit_and_maybe_resume_parent(false);
        return std::noop_coroutine();
    }

    static void launch_trampoline(uint32_t, void*, void* ctx) noexcept {
        auto* slot = static_cast<SlotMeta*>(ctx);
        slot->started = true;
        auto h = std::exchange(slot->child_handle, {});
        if (h != nullptr) {
            h.resume();
        }
        SLUICE_CORO_TEST_AFTER_LAUNCH_RESUME();
    }

    template <std::size_t I>
    static void pruned_cleanup_work(uint32_t, void*, void* ctx) noexcept {
        auto* slot = static_cast<SlotMeta*>(ctx);
        WhenAllAwaiter* const parent = slot->parent;
        if (auto h = std::exchange(slot->child_handle, {})) {
            h.destroy();
        }
        parent->template finalize_child_error<I>(
            Error::cancelled, detail::ErrorReportPolicy::derived_local_only);
        SLUICE_CORO_TEST_ON_PRUNED_A_RELEASE();
        (void)parent->release_unit_and_maybe_resume_parent(false);
    }

    template <std::size_t I>
    static void pruned_cleanup_cq_dispatch(CoroCqRecord* rec,
                                           const slc_cq_event_t* /*ev*/) noexcept {
        auto* slot = static_cast<detail::OwnedCqRecord<SlotMeta>*>(rec)->owner;
        WhenAllAwaiter* const parent = slot->parent;
        if (auto h = std::exchange(slot->child_handle, {})) {
            h.destroy();
        }
        parent->template finalize_child_error<I>(
            Error::cancelled, detail::ErrorReportPolicy::derived_local_only);
        // B04-R2-05: Never release parent_cq_usage_ per-child; only final 1->0 releases it.
        SLUICE_CORO_TEST_ON_PRUNED_A_RELEASE();
        (void)parent->release_unit_and_maybe_resume_parent(true);
    }

    // I-01: priority_pool.cc invokes destroy_ctx on BOTH normal (after launch_trampoline returns)
    // and pruned paths. Unit B (the 2nd remaining_ unit per grouped child) keeps `slot` and `parent`
    // alive until this callback finishes releasing Unit B.
    template <std::size_t I>
    static void launch_destroy_ctx(void* ctx) noexcept {
        auto* slot = static_cast<SlotMeta*>(ctx);
        WhenAllAwaiter* const parent = slot->parent;
        if (slot->started) {
            // Normal path: release Unit B.
            (void)parent->release_unit_and_maybe_resume_parent(false);
            return;
        }
        // Pruned path: defer child_handle destruction out of TlsCallbackScope.
        if constexpr (kIsCq) {
            slot->cleanup_rec.owner = slot;
            slot->cleanup_rec.dispatch_fn = &WhenAllAwaiter::pruned_cleanup_cq_dispatch<I>;
            parent->resume_target_->enqueue_deferred(&slot->cleanup_rec);
        } else {
            const slc_priority_t raw_prio = to_raw_priority(
                parent->resume_target_.priority,
                parent->resume_target_.flags | PriorityFlags::completion_drain |
                    PriorityFlags::scoped_slot);
            const slc_lane_class_t raw_cls =
                static_cast<slc_lane_class_t>(parent->resume_target_.lane_class);
            const slc_err_t rc = slc_engine_post_node(
                parent->resume_target_.engine,
                slot->launch_node.raw(),
                raw_prio,
                raw_cls,
                &WhenAllAwaiter::pruned_cleanup_work<I>,
                slot,
                nullptr);
            if (rc == SLC_ERR_FORK_POISONED) {
                return;
            }
            if (rc != SLC_OK) {
                ::sluice::cxx::detail::fatal_dtor_error(
                    "coro::pruned_cleanup_post", from_raw_error(rc));
            }
        }
        SLUICE_CORO_TEST_BEFORE_PRUNED_B_RELEASE();
        // A3: Unit B MUST use release_unit_and_maybe_resume_parent() in case cleanup already ran!
        const uint32_t prev = parent->release_unit_and_maybe_resume_parent(false);
        SLUICE_CORO_TEST_AFTER_PRUNED_B_RELEASE(prev);
    }

    template <std::size_t I>
    void launch_one() noexcept {
        auto& task = std::get<I>(tasks_);
        const bool oom = detail::TaskAccess::alloc_failed(task);
        auto child_h = detail::TaskAccess::release_handle(task);
        SlotMeta& slot = slots_[I];
        slot.parent = this;
        slot.index = static_cast<uint32_t>(I);
        slot.ordinal = static_cast<uint32_t>(I);

        if (oom || child_h == nullptr) {
            finalize_child_error<I>(
                oom ? Error::no_mem : Error::invalid_arg,
                detail::ErrorReportPolicy::primary_reportable);
            return;
        }

        slot.env.group = HasGroup ? group_ : GroupRef{};
        slot.env.ordinal = static_cast<uint32_t>(I);
        slot.env.cancel = local_cancel_.token();
        if constexpr (kIsCq) {
            slot.env.cq_disp = resume_target_;
            if constexpr (!HasGroup) {
                slot.env.engine_sched = &launch_sched_;
            }
        } else {
            slot.env.engine_sched = &resume_target_;
        }
        child_h.promise().set_env(&slot.env);
        child_h.promise().bind_group_child(
            detail::GroupChildHook{&WhenAllAwaiter::child_finish_fn<I>, &slot});

        if constexpr (!HasGroup) {
            remaining_.fetch_add(1u, std::memory_order_acq_rel);
            const slc_priority_t raw_prio = to_raw_priority(
                launch_sched_.priority,
                launch_sched_.flags | PriorityFlags::scoped_slot);
            const slc_lane_class_t raw_cls =
                static_cast<slc_lane_class_t>(launch_sched_.lane_class);
            const slc_err_t rc = slc_engine_post_node(
                launch_sched_.engine,
                slot.launch_node.raw(),
                raw_prio,
                raw_cls,
                &detail::resume_coro_trampoline,
                child_h.address(),
                nullptr);
            if (rc < 0) {
                child_h.destroy();
                const Error err = from_raw_error(rc);
                finalize_child_error<I>(err, detail::classify_child_error(err));
                remaining_.fetch_sub(1u, std::memory_order_acq_rel);
            }
        } else {
            remaining_.fetch_add(2u, std::memory_order_acq_rel);
            slot.child_handle = std::exchange(child_h, {});
            slot.started = false;
            const slc_priority_t raw_prio =
                to_raw_priority(group_prio_, PriorityFlags::scoped_slot);
            const slc_err_t rc = slc_group_submit_node(
                group_.native_handle(),
                slot.launch_node.raw(),
                static_cast<uint32_t>(I),
                raw_prio,
                nullptr,
                0u,
                &WhenAllAwaiter::launch_trampoline,
                &slot,
                &WhenAllAwaiter::launch_destroy_ctx<I>);
            if (rc < 0) {
                if (auto h = std::exchange(slot.child_handle, {})) {
                    h.destroy();
                }
                const Error err = from_raw_error(rc);
                finalize_child_error<I>(err, detail::classify_child_error(err));
                remaining_.fetch_sub(2u, std::memory_order_acq_rel);
            }
        }
    }

    template <std::size_t... Is>
    void launch_all(std::index_sequence<Is...>) noexcept {
        (launch_one<Is>(), ...);
    }

    template <std::size_t... Is>
    std::tuple<WhenAllSlotResult<Ts>...> take_all_results(std::index_sequence<Is...>) noexcept {
        return std::tuple<WhenAllSlotResult<Ts>...>(std::get<Is>(results_).take()...);
    }

    ResumeTarget                                   resume_target_{};
    EngineScheduler                                launch_sched_{};
    GroupRef                                       group_{};
    Priority                                       group_prio_ = Priority::p1_compute;
    GroupPolicy                                    policy_ = GroupPolicy::fail_fast;
    CancelToken                                    parent_cancel_{};
    std::tuple<Task<Ts>...>                        tasks_;
    std::tuple<detail::SlotStorage<WhenAllSlotResult<Ts>>...> results_{};
    SlotMeta                                       slots_[kCount > 0u ? kCount : 1u]{};
    CancelSource                                   local_cancel_{};
    CancelCallbackNode                             parent_cancel_reg_{};
    TaskNode                                       parent_resume_node_{};
    detail::OwnedCqRecord<WhenAllAwaiter>          parent_resume_rec_{};
    TrackedOpGuard                                 parent_tracked_{};
    detail::CoroCqUsageGuard                       parent_cq_usage_{};
    std::coroutine_handle<>                        parent_coro_{};
    std::atomic<uint32_t>                          remaining_{0u};
    detail::TwoTierErrorTracker                    err_tracker_{};
};

// Independent Engine fan-out overloads
template <typename... Ts>
#if SLUICE_CXX_HAS_CONCEPTS
    requires (RaceableTaskValue<Ts> && ...)
#endif
[[nodiscard]] inline WhenAllAwaiter<EngineScheduler, false, Ts...> when_all(
    EngineScheduler sched,
    GroupPolicy policy,
    CancelToken parent_cancel,
    Task<Ts>&&... tasks) noexcept {
    return WhenAllAwaiter<EngineScheduler, false, Ts...>(
        sched, GroupRef{}, sched.priority, policy, parent_cancel, std::move(tasks)...);
}

template <typename... Ts>
#if SLUICE_CXX_HAS_CONCEPTS
    requires (RaceableTaskValue<Ts> && ...)
#endif
[[nodiscard]] inline WhenAllAwaiter<EngineScheduler, false, Ts...> when_all(
    EngineScheduler sched,
    Task<Ts>&&... tasks) noexcept {
    return when_all(sched, GroupPolicy::fail_fast, CancelToken{}, std::move(tasks)...);
}

// TaskGroup-coordinated fan-out overloads (Engine resume)
template <typename... Ts>
#if SLUICE_CXX_HAS_CONCEPTS
    requires (RaceableTaskValue<Ts> && ...)
#endif
[[nodiscard]] inline WhenAllAwaiter<EngineScheduler, true, Ts...> when_all(
    TaskGroup& group,
    Priority prio,
    EngineScheduler resume_sched,
    GroupPolicy policy,
    CancelToken parent_cancel,
    Task<Ts>&&... tasks) noexcept {
    return WhenAllAwaiter<EngineScheduler, true, Ts...>(
        resume_sched, group.ref(), prio, policy, parent_cancel, std::move(tasks)...);
}

template <typename... Ts>
#if SLUICE_CXX_HAS_CONCEPTS
    requires (RaceableTaskValue<Ts> && ...)
#endif
[[nodiscard]] inline WhenAllAwaiter<EngineScheduler, true, Ts...> when_all(
    TaskGroup& group,
    Priority prio,
    EngineScheduler resume_sched,
    Task<Ts>&&... tasks) noexcept {
    return when_all(group, prio, resume_sched, GroupPolicy::fail_fast, CancelToken{}, std::move(tasks)...);
}

// TaskGroup-coordinated fan-out overloads (CQ resume)
template <typename... Ts>
#if SLUICE_CXX_HAS_CONCEPTS
    requires (RaceableTaskValue<Ts> && ...)
#endif
[[nodiscard]] inline WhenAllAwaiter<CoroCqDispatcher*, true, Ts...> when_all(
    TaskGroup& group,
    Priority prio,
    CoroCqDispatcher& resume_cq_disp,
    GroupPolicy policy,
    CancelToken parent_cancel,
    Task<Ts>&&... tasks) noexcept {
    return WhenAllAwaiter<CoroCqDispatcher*, true, Ts...>(
        &resume_cq_disp, group.ref(), prio, policy, parent_cancel, std::move(tasks)...);
}

template <typename... Ts>
#if SLUICE_CXX_HAS_CONCEPTS
    requires (RaceableTaskValue<Ts> && ...)
#endif
[[nodiscard]] inline WhenAllAwaiter<CoroCqDispatcher*, true, Ts...> when_all(
    TaskGroup& group,
    Priority prio,
    CoroCqDispatcher& resume_cq_disp,
    Task<Ts>&&... tasks) noexcept {
    return when_all(group, prio, resume_cq_disp, GroupPolicy::fail_fast, CancelToken{}, std::move(tasks)...);
}

// Track 3A (v0.8.2): Independent Engine fan-out with CQ resume (ungrouped CQ parity)
template <typename... Ts>
#if SLUICE_CXX_HAS_CONCEPTS
    requires (RaceableTaskValue<Ts> && ...)
#endif
[[nodiscard]] inline WhenAllAwaiter<CoroCqDispatcher*, false, Ts...> when_all(
    CoroCqDispatcher& resume_cq_disp,
    EngineScheduler launch_sched,
    GroupPolicy policy,
    CancelToken parent_cancel,
    Task<Ts>&&... tasks) noexcept {
    return WhenAllAwaiter<CoroCqDispatcher*, false, Ts...>(
        &resume_cq_disp, launch_sched, GroupRef{}, launch_sched.priority,
        policy, parent_cancel, std::move(tasks)...);
}

template <typename... Ts>
#if SLUICE_CXX_HAS_CONCEPTS
    requires (RaceableTaskValue<Ts> && ...)
#endif
[[nodiscard]] inline WhenAllAwaiter<CoroCqDispatcher*, false, Ts...> when_all(
    CoroCqDispatcher& resume_cq_disp,
    EngineScheduler launch_sched,
    Task<Ts>&&... tasks) noexcept {
    return when_all(
        resume_cq_disp, launch_sched, GroupPolicy::fail_fast, CancelToken{}, std::move(tasks)...);
}

namespace detail {

template <typename ResumeTarget, bool HasGroup, typename... Ts, std::size_t... Is>
[[nodiscard]] inline WhenAllAwaiter<ResumeTarget, HasGroup, Ts...> make_when_all_from_tuple(
    ResumeTarget resume_target,
    EngineScheduler launch_sched,
    GroupRef group,
    Priority prio,
    GroupPolicy policy,
    CancelToken parent_cancel,
    std::tuple<Task<Ts>...>&& tasks,
    std::index_sequence<Is...>) noexcept {
    return WhenAllAwaiter<ResumeTarget, HasGroup, Ts...>(
        resume_target, launch_sched, group, prio, policy, parent_cancel,
        std::move(std::get<Is>(tasks))...);
}

} // namespace detail

// Track 3A (v0.8.2): Tuple-unpacking when_all overloads for all 4 dispatch modes
template <typename... Ts>
#if SLUICE_CXX_HAS_CONCEPTS
    requires (RaceableTaskValue<Ts> && ...)
#endif
[[nodiscard]] inline WhenAllAwaiter<EngineScheduler, false, Ts...> when_all(
    EngineScheduler sched,
    GroupPolicy policy,
    CancelToken parent_cancel,
    std::tuple<Task<Ts>...>&& tasks) noexcept {
    return detail::make_when_all_from_tuple<EngineScheduler, false>(
        sched, sched, GroupRef{}, sched.priority, policy, parent_cancel,
        std::move(tasks), std::make_index_sequence<sizeof...(Ts)>{});
}

template <typename... Ts>
#if SLUICE_CXX_HAS_CONCEPTS
    requires (RaceableTaskValue<Ts> && ...)
#endif
[[nodiscard]] inline WhenAllAwaiter<EngineScheduler, false, Ts...> when_all(
    EngineScheduler sched,
    std::tuple<Task<Ts>...>&& tasks) noexcept {
    return when_all(sched, GroupPolicy::fail_fast, CancelToken{}, std::move(tasks));
}

template <typename... Ts>
#if SLUICE_CXX_HAS_CONCEPTS
    requires (RaceableTaskValue<Ts> && ...)
#endif
[[nodiscard]] inline WhenAllAwaiter<EngineScheduler, true, Ts...> when_all(
    TaskGroup& group,
    Priority prio,
    EngineScheduler resume_sched,
    GroupPolicy policy,
    CancelToken parent_cancel,
    std::tuple<Task<Ts>...>&& tasks) noexcept {
    return detail::make_when_all_from_tuple<EngineScheduler, true>(
        resume_sched, resume_sched, group.ref(), prio, policy, parent_cancel,
        std::move(tasks), std::make_index_sequence<sizeof...(Ts)>{});
}

template <typename... Ts>
#if SLUICE_CXX_HAS_CONCEPTS
    requires (RaceableTaskValue<Ts> && ...)
#endif
[[nodiscard]] inline WhenAllAwaiter<EngineScheduler, true, Ts...> when_all(
    TaskGroup& group,
    Priority prio,
    EngineScheduler resume_sched,
    std::tuple<Task<Ts>...>&& tasks) noexcept {
    return when_all(group, prio, resume_sched, GroupPolicy::fail_fast, CancelToken{}, std::move(tasks));
}

template <typename... Ts>
#if SLUICE_CXX_HAS_CONCEPTS
    requires (RaceableTaskValue<Ts> && ...)
#endif
[[nodiscard]] inline WhenAllAwaiter<CoroCqDispatcher*, false, Ts...> when_all(
    CoroCqDispatcher& resume_cq_disp,
    EngineScheduler launch_sched,
    GroupPolicy policy,
    CancelToken parent_cancel,
    std::tuple<Task<Ts>...>&& tasks) noexcept {
    return detail::make_when_all_from_tuple<CoroCqDispatcher*, false>(
        &resume_cq_disp, launch_sched, GroupRef{}, launch_sched.priority, policy, parent_cancel,
        std::move(tasks), std::make_index_sequence<sizeof...(Ts)>{});
}

template <typename... Ts>
#if SLUICE_CXX_HAS_CONCEPTS
    requires (RaceableTaskValue<Ts> && ...)
#endif
[[nodiscard]] inline WhenAllAwaiter<CoroCqDispatcher*, false, Ts...> when_all(
    CoroCqDispatcher& resume_cq_disp,
    EngineScheduler launch_sched,
    std::tuple<Task<Ts>...>&& tasks) noexcept {
    return when_all(
        resume_cq_disp, launch_sched, GroupPolicy::fail_fast, CancelToken{}, std::move(tasks));
}

template <typename... Ts>
#if SLUICE_CXX_HAS_CONCEPTS
    requires (RaceableTaskValue<Ts> && ...)
#endif
[[nodiscard]] inline WhenAllAwaiter<CoroCqDispatcher*, true, Ts...> when_all(
    TaskGroup& group,
    Priority prio,
    CoroCqDispatcher& resume_cq_disp,
    GroupPolicy policy,
    CancelToken parent_cancel,
    std::tuple<Task<Ts>...>&& tasks) noexcept {
    return detail::make_when_all_from_tuple<CoroCqDispatcher*, true>(
        &resume_cq_disp, EngineScheduler{}, group.ref(), prio, policy, parent_cancel,
        std::move(tasks), std::make_index_sequence<sizeof...(Ts)>{});
}

template <typename... Ts>
#if SLUICE_CXX_HAS_CONCEPTS
    requires (RaceableTaskValue<Ts> && ...)
#endif
[[nodiscard]] inline WhenAllAwaiter<CoroCqDispatcher*, true, Ts...> when_all(
    TaskGroup& group,
    Priority prio,
    CoroCqDispatcher& resume_cq_disp,
    std::tuple<Task<Ts>...>&& tasks) noexcept {
    return when_all(group, prio, resume_cq_disp, GroupPolicy::fail_fast, CancelToken{}, std::move(tasks));
}

// Track 3A (v0.8.2): WhenAllSettledAwaiter & when_all_settled returning WhenAllResult<Ts...>
template <typename ResumeTarget, bool HasGroup, typename... Ts>
class [[nodiscard]] WhenAllSettledAwaiter : public detail::EnvAwareTag {
public:
    WhenAllSettledAwaiter(ResumeTarget resume_target,
                          EngineScheduler launch_sched,
                          GroupRef group,
                          Priority group_prio,
                          GroupPolicy policy,
                          CancelToken parent_cancel,
                          Task<Ts>&&... tasks) noexcept
        : inner_(resume_target, launch_sched, group, group_prio, policy, parent_cancel,
                 std::move(tasks)...) {}

    WhenAllSettledAwaiter(const WhenAllSettledAwaiter&) = delete;
    WhenAllSettledAwaiter& operator=(const WhenAllSettledAwaiter&) = delete;
    WhenAllSettledAwaiter(WhenAllSettledAwaiter&&) = delete;
    WhenAllSettledAwaiter& operator=(WhenAllSettledAwaiter&&) = delete;

    void bind_parent_env(const CoroEnv* parent_env) noexcept {
        inner_.bind_parent_env(parent_env);
    }

    [[nodiscard]] constexpr bool await_ready() const noexcept { return inner_.await_ready(); }
    [[nodiscard]] bool await_suspend(std::coroutine_handle<> caller) noexcept {
        return inner_.await_suspend(caller);
    }
    [[nodiscard]] WhenAllResult<Ts...> await_resume() noexcept {
        return inner_.await_resume_summary();
    }

private:
    WhenAllAwaiter<ResumeTarget, HasGroup, Ts...> inner_;
};

namespace detail {

template <typename ResumeTarget, bool HasGroup, typename... Ts, std::size_t... Is>
[[nodiscard]] inline WhenAllSettledAwaiter<ResumeTarget, HasGroup, Ts...>
make_when_all_settled_from_tuple(
    ResumeTarget resume_target,
    EngineScheduler launch_sched,
    GroupRef group,
    Priority prio,
    GroupPolicy policy,
    CancelToken parent_cancel,
    std::tuple<Task<Ts>...>&& tasks,
    std::index_sequence<Is...>) noexcept {
    return WhenAllSettledAwaiter<ResumeTarget, HasGroup, Ts...>(
        resume_target, launch_sched, group, prio, policy, parent_cancel,
        std::move(std::get<Is>(tasks))...);
}

} // namespace detail

template <typename... Ts>
#if SLUICE_CXX_HAS_CONCEPTS
    requires (RaceableTaskValue<Ts> && ...)
#endif
[[nodiscard]] inline WhenAllSettledAwaiter<EngineScheduler, false, Ts...> when_all_settled(
    EngineScheduler sched,
    GroupPolicy policy,
    CancelToken parent_cancel,
    Task<Ts>&&... tasks) noexcept {
    return WhenAllSettledAwaiter<EngineScheduler, false, Ts...>(
        sched, sched, GroupRef{}, sched.priority, policy, parent_cancel, std::move(tasks)...);
}

template <typename... Ts>
#if SLUICE_CXX_HAS_CONCEPTS
    requires (RaceableTaskValue<Ts> && ...)
#endif
[[nodiscard]] inline WhenAllSettledAwaiter<EngineScheduler, false, Ts...> when_all_settled(
    EngineScheduler sched,
    Task<Ts>&&... tasks) noexcept {
    return when_all_settled(sched, GroupPolicy::collect_all, CancelToken{}, std::move(tasks)...);
}

template <typename... Ts>
#if SLUICE_CXX_HAS_CONCEPTS
    requires (RaceableTaskValue<Ts> && ...)
#endif
[[nodiscard]] inline WhenAllSettledAwaiter<EngineScheduler, true, Ts...> when_all_settled(
    TaskGroup& group,
    Priority prio,
    EngineScheduler resume_sched,
    GroupPolicy policy,
    CancelToken parent_cancel,
    Task<Ts>&&... tasks) noexcept {
    return WhenAllSettledAwaiter<EngineScheduler, true, Ts...>(
        resume_sched, resume_sched, group.ref(), prio, policy, parent_cancel, std::move(tasks)...);
}

template <typename... Ts>
#if SLUICE_CXX_HAS_CONCEPTS
    requires (RaceableTaskValue<Ts> && ...)
#endif
[[nodiscard]] inline WhenAllSettledAwaiter<EngineScheduler, true, Ts...> when_all_settled(
    TaskGroup& group,
    Priority prio,
    EngineScheduler resume_sched,
    Task<Ts>&&... tasks) noexcept {
    return when_all_settled(
        group, prio, resume_sched, GroupPolicy::collect_all, CancelToken{}, std::move(tasks)...);
}

template <typename... Ts>
#if SLUICE_CXX_HAS_CONCEPTS
    requires (RaceableTaskValue<Ts> && ...)
#endif
[[nodiscard]] inline WhenAllSettledAwaiter<CoroCqDispatcher*, false, Ts...> when_all_settled(
    CoroCqDispatcher& resume_cq_disp,
    EngineScheduler launch_sched,
    GroupPolicy policy,
    CancelToken parent_cancel,
    Task<Ts>&&... tasks) noexcept {
    return WhenAllSettledAwaiter<CoroCqDispatcher*, false, Ts...>(
        &resume_cq_disp, launch_sched, GroupRef{}, launch_sched.priority,
        policy, parent_cancel, std::move(tasks)...);
}

template <typename... Ts>
#if SLUICE_CXX_HAS_CONCEPTS
    requires (RaceableTaskValue<Ts> && ...)
#endif
[[nodiscard]] inline WhenAllSettledAwaiter<CoroCqDispatcher*, false, Ts...> when_all_settled(
    CoroCqDispatcher& resume_cq_disp,
    EngineScheduler launch_sched,
    Task<Ts>&&... tasks) noexcept {
    return when_all_settled(
        resume_cq_disp, launch_sched, GroupPolicy::collect_all, CancelToken{}, std::move(tasks)...);
}

template <typename... Ts>
#if SLUICE_CXX_HAS_CONCEPTS
    requires (RaceableTaskValue<Ts> && ...)
#endif
[[nodiscard]] inline WhenAllSettledAwaiter<CoroCqDispatcher*, true, Ts...> when_all_settled(
    TaskGroup& group,
    Priority prio,
    CoroCqDispatcher& resume_cq_disp,
    GroupPolicy policy,
    CancelToken parent_cancel,
    Task<Ts>&&... tasks) noexcept {
    return WhenAllSettledAwaiter<CoroCqDispatcher*, true, Ts...>(
        &resume_cq_disp, EngineScheduler{}, group.ref(), prio, policy, parent_cancel, std::move(tasks)...);
}

template <typename... Ts>
#if SLUICE_CXX_HAS_CONCEPTS
    requires (RaceableTaskValue<Ts> && ...)
#endif
[[nodiscard]] inline WhenAllSettledAwaiter<CoroCqDispatcher*, true, Ts...> when_all_settled(
    TaskGroup& group,
    Priority prio,
    CoroCqDispatcher& resume_cq_disp,
    Task<Ts>&&... tasks) noexcept {
    return when_all_settled(
        group, prio, resume_cq_disp, GroupPolicy::collect_all, CancelToken{}, std::move(tasks)...);
}

// Tuple overloads for when_all_settled
template <typename... Ts>
#if SLUICE_CXX_HAS_CONCEPTS
    requires (RaceableTaskValue<Ts> && ...)
#endif
[[nodiscard]] inline WhenAllSettledAwaiter<EngineScheduler, false, Ts...> when_all_settled(
    EngineScheduler sched,
    GroupPolicy policy,
    CancelToken parent_cancel,
    std::tuple<Task<Ts>...>&& tasks) noexcept {
    return detail::make_when_all_settled_from_tuple<EngineScheduler, false>(
        sched, sched, GroupRef{}, sched.priority, policy, parent_cancel,
        std::move(tasks), std::make_index_sequence<sizeof...(Ts)>{});
}

template <typename... Ts>
#if SLUICE_CXX_HAS_CONCEPTS
    requires (RaceableTaskValue<Ts> && ...)
#endif
[[nodiscard]] inline WhenAllSettledAwaiter<EngineScheduler, false, Ts...> when_all_settled(
    EngineScheduler sched,
    std::tuple<Task<Ts>...>&& tasks) noexcept {
    return when_all_settled(sched, GroupPolicy::collect_all, CancelToken{}, std::move(tasks));
}

template <typename... Ts>
#if SLUICE_CXX_HAS_CONCEPTS
    requires (RaceableTaskValue<Ts> && ...)
#endif
[[nodiscard]] inline WhenAllSettledAwaiter<CoroCqDispatcher*, false, Ts...> when_all_settled(
    CoroCqDispatcher& resume_cq_disp,
    EngineScheduler launch_sched,
    GroupPolicy policy,
    CancelToken parent_cancel,
    std::tuple<Task<Ts>...>&& tasks) noexcept {
    return detail::make_when_all_settled_from_tuple<CoroCqDispatcher*, false>(
        &resume_cq_disp, launch_sched, GroupRef{}, launch_sched.priority, policy, parent_cancel,
        std::move(tasks), std::make_index_sequence<sizeof...(Ts)>{});
}

template <typename... Ts>
#if SLUICE_CXX_HAS_CONCEPTS
    requires (RaceableTaskValue<Ts> && ...)
#endif
[[nodiscard]] inline WhenAllSettledAwaiter<CoroCqDispatcher*, false, Ts...> when_all_settled(
    CoroCqDispatcher& resume_cq_disp,
    EngineScheduler launch_sched,
    std::tuple<Task<Ts>...>&& tasks) noexcept {
    return when_all_settled(
        resume_cq_disp, launch_sched, GroupPolicy::collect_all, CancelToken{}, std::move(tasks));
}

// Track 3A (v0.8.2): Zero-alloc awaitable lifting (to_task)
namespace detail {

template <typename A>
[[nodiscard]] auto resolve_lift_awaiter(A&& a) noexcept {
    if constexpr (requires { std::forward<A>(a).operator co_await(); }) {
        return std::forward<A>(a).operator co_await();
    } else if constexpr (requires { operator co_await(std::forward<A>(a)); }) {
        return operator co_await(std::forward<A>(a));
    } else {
        return std::forward<A>(a);
    }
}

template <typename A>
using LiftAwaiterResumeT =
    std::decay_t<decltype(resolve_lift_awaiter(std::declval<A&&>()).await_resume())>;

} // namespace detail

template <typename Arena, typename Aw>
#if SLUICE_CXX_HAS_CONCEPTS
    requires CoroFrameArena<Arena>
#endif
[[nodiscard]] inline Task<detail::LiftAwaiterResumeT<std::decay_t<Aw>>> to_task(
    std::allocator_arg_t, Arena& /*arena*/, Aw aw) noexcept {
    co_return co_await std::move(aw);
}

#if SLUICE_CXX_CORO_DEFAULT_HEAP_ENABLED
template <typename Aw>
[[nodiscard]] inline Task<detail::LiftAwaiterResumeT<std::decay_t<Aw>>> to_task(Aw aw) noexcept {
    co_return co_await std::move(aw);
}
#endif

// --- 8.1b Zero-Allocation Structured Concurrency: when_any ---

enum class RacePolicy : uint8_t {
    first_settled = 0u,
    first_success = 1u,
};

template <typename... Ts>
struct WhenAnyResult {
    static constexpr std::size_t kNoWinner = static_cast<std::size_t>(-1);

    std::size_t winner_index = kNoWinner;
    std::tuple<WhenAllSlotResult<Ts>...> results{};

    [[nodiscard]] constexpr bool has_winner() const noexcept {
        return winner_index != kNoWinner;
    }

    template <std::size_t I>
    [[nodiscard]] constexpr bool winner_is() const noexcept {
        static_assert(I < sizeof...(Ts), "WhenAnyResult::winner_is index out of range");
        return winner_index == I;
    }

    template <std::size_t I>
    [[nodiscard]] constexpr auto& get() & noexcept {
        static_assert(I < sizeof...(Ts), "WhenAnyResult::get index out of range");
        return std::get<I>(results);
    }

    template <std::size_t I>
    [[nodiscard]] constexpr const auto& get() const& noexcept {
        static_assert(I < sizeof...(Ts), "WhenAnyResult::get index out of range");
        return std::get<I>(results);
    }

    template <std::size_t I>
    [[nodiscard]] constexpr auto&& get() && noexcept {
        static_assert(I < sizeof...(Ts), "WhenAnyResult::get index out of range");
        return std::get<I>(std::move(results));
    }

    [[nodiscard]] MinError first_error() const noexcept {
        bool has_primary = false;
        uint32_t primary_ord = 0u;
        Error primary_err = Error::internal;
        bool has_derived = false;
        uint32_t derived_ord = 0u;
        Error derived_err = Error::cancelled;
        scan_errors(std::make_index_sequence<sizeof...(Ts)>{},
                    has_primary, primary_ord, primary_err,
                    has_derived, derived_ord, derived_err);
        if (has_primary) {
            return MinError{primary_ord, Status(primary_err)};
        }
        if (has_derived) {
            return MinError{derived_ord, Status(derived_err)};
        }
        return MinError{0u, Status::ok()};
    }

private:
    template <std::size_t I>
    void inspect_one_error(bool& has_primary, uint32_t& primary_ord, Error& primary_err,
                           bool& has_derived, uint32_t& derived_ord, Error& derived_err) const noexcept {
        const auto& slot = std::get<I>(results);
        if (!slot.has_value()) {
            const Error err = slot.error();
            if (detail::classify_child_error(err) == detail::ErrorReportPolicy::primary_reportable) {
                if (!has_primary) {
                    has_primary = true;
                    primary_ord = static_cast<uint32_t>(I);
                    primary_err = err;
                }
            } else if (!has_derived) {
                has_derived = true;
                derived_ord = static_cast<uint32_t>(I);
                derived_err = err;
            }
        }
    }

    template <std::size_t... Is>
    void scan_errors(std::index_sequence<Is...>,
                     bool& has_primary, uint32_t& primary_ord, Error& primary_err,
                     bool& has_derived, uint32_t& derived_ord, Error& derived_err) const noexcept {
        (inspect_one_error<Is>(has_primary, primary_ord, primary_err,
                               has_derived, derived_ord, derived_err), ...);
    }
};

template <typename ResumeTarget, typename... Ts>
class [[nodiscard]] WhenAnyAwaiter {
    static_assert(sizeof...(Ts) >= 1u, "when_any requires at least one Task");
    static constexpr std::size_t kCount = sizeof...(Ts);
    static constexpr std::size_t kNoWinner = WhenAnyResult<Ts...>::kNoWinner;
    static constexpr bool kIsCq = std::is_same_v<ResumeTarget, CoroCqDispatcher*>;

    struct SlotMeta {
        TaskNode                launch_node{};
        CoroEnv                 env{};
        WhenAnyAwaiter*         parent = nullptr;
        uint32_t                index = 0u;
        std::atomic<uint8_t>    settled{0u};
    };

public:
    WhenAnyAwaiter(ResumeTarget resume_target,
                   EngineScheduler launch_sched,
                   RacePolicy policy,
                   CancelToken parent_cancel,
                   Task<Ts>&&... tasks) noexcept
        : resume_target_(resume_target),
          launch_sched_(launch_sched),
          policy_(policy),
          parent_cancel_(parent_cancel),
          tasks_(std::move(tasks)...) {}

    WhenAnyAwaiter(const WhenAnyAwaiter&) = delete;
    WhenAnyAwaiter& operator=(const WhenAnyAwaiter&) = delete;
    WhenAnyAwaiter(WhenAnyAwaiter&&) = delete;
    WhenAnyAwaiter& operator=(WhenAnyAwaiter&&) = delete;

    ~WhenAnyAwaiter() noexcept {
        if (remaining_.load(std::memory_order_acquire) != 0u) {
            ::sluice::cxx::detail::fatal_dtor_error("WhenAnyAwaiter", Error::busy);
        }
    }

    [[nodiscard]] constexpr bool await_ready() const noexcept { return false; }

    [[nodiscard]] bool await_suspend(std::coroutine_handle<> caller) noexcept {
        parent_coro_ = caller;
        if constexpr (kIsCq) {
            if (!parent_cq_usage_.try_acquire(resume_target_)) {
                abort_unstarted_children(Error::engine_closing);
                return false;
            }
            if (resume_target_ == nullptr || !resume_target_->valid() || !launch_sched_.valid()) {
                parent_cq_usage_.release();
                abort_unstarted_children(Error::invalid_arg);
                return false;
            }
        } else {
            if (!launch_sched_.valid()) {
                abort_unstarted_children(Error::invalid_arg);
                return false;
            }
            auto g = TrackedOpGuard::begin(launch_sched_.engine);
            if (!g) {
                abort_unstarted_children(g.error());
                return false;
            }
            parent_tracked_ = std::move(*g);
        }

        if (parent_cancel_.valid()) {
            if (!parent_cancel_reg_.try_register(
                    parent_cancel_, &WhenAnyAwaiter::on_parent_cancel_trampoline, this)) {
                (void)local_cancel_.request_cancel(Error::cancelled);
            }
        }

        remaining_.store(1u, std::memory_order_relaxed);
        launch_all(std::make_index_sequence<kCount>{});

        const uint32_t prev = remaining_.fetch_sub(1u, std::memory_order_acq_rel);
        if (prev == 1u) {
            parent_cancel_reg_.unregister();
            release_parent_guard();
            return false;
        }
        return true;
    }

    [[nodiscard]] WhenAnyResult<Ts...> await_resume() noexcept {
        parent_cancel_reg_.unregister();
        return WhenAnyResult<Ts...>{
            winner_index_.load(std::memory_order_acquire),
            take_all_results(std::make_index_sequence<kCount>{})};
    }

private:
    void release_parent_guard() noexcept {
        if constexpr (kIsCq) {
            parent_cq_usage_.release();
        } else {
            (void)parent_tracked_.end();
        }
    }

    static void on_parent_cancel_trampoline(void* ctx) noexcept {
        auto* self = static_cast<WhenAnyAwaiter*>(ctx);
        (void)self->local_cancel_.request_cancel(Error::cancelled);
    }

    template <std::size_t I>
    void try_claim_winner() noexcept {
        std::size_t expected = kNoWinner;
        if (winner_index_.compare_exchange_strong(
                expected, I, std::memory_order_acq_rel, std::memory_order_acquire)) {
            (void)local_cancel_.request_cancel(Error::cancelled);
        }
    }

    template <std::size_t I, typename Val>
    void finalize_child_success(Val&& val) noexcept {
        const uint8_t old = slots_[I].settled.exchange(1u, std::memory_order_acq_rel);
        assert(old == 0u && "WhenAnyAwaiter child settled twice");
        if (old != 0u) {
            ::sluice::cxx::detail::fatal_dtor_error("WhenAnyAwaiter::double_settle", Error::internal);
        }
        std::get<I>(results_).emplace(std::forward<Val>(val));
    }

    template <std::size_t I>
    void finalize_child_error(Error err, detail::ErrorReportPolicy report_policy) noexcept {
        const uint8_t old = slots_[I].settled.exchange(1u, std::memory_order_acq_rel);
        assert(old == 0u && "WhenAnyAwaiter child settled twice");
        if (old != 0u) {
            ::sluice::cxx::detail::fatal_dtor_error("WhenAnyAwaiter::double_settle", Error::internal);
        }
        std::get<I>(results_).emplace(unexpect, err);
        err_tracker_.record(static_cast<uint32_t>(I), I, err, report_policy);
    }

    template <std::size_t I>
    void abort_one_unstarted(Error err) noexcept {
        if (auto h = detail::TaskAccess::release_handle(std::get<I>(tasks_))) {
            h.destroy();
        }
        finalize_child_error<I>(err, detail::ErrorReportPolicy::derived_local_only);
    }

    template <std::size_t... Is>
    void abort_unstarted_impl(Error err, std::index_sequence<Is...>) noexcept {
        (abort_one_unstarted<Is>(err), ...);
    }

    void abort_unstarted_children(Error err) noexcept {
        abort_unstarted_impl(err, std::make_index_sequence<kCount>{});
    }

    static void parent_resume_cq_dispatch(CoroCqRecord* rec,
                                          const slc_cq_event_t* /*ev*/) noexcept {
        if constexpr (kIsCq) {
            auto* self = static_cast<detail::OwnedCqRecord<WhenAnyAwaiter>*>(rec)->owner;
            const std::coroutine_handle<> h = self->parent_coro_;
            self->parent_cq_usage_.release();
            h.resume();
        } else {
            (void)rec;
        }
    }

    uint32_t release_unit_and_maybe_resume_parent() noexcept {
        const uint32_t prev = remaining_.fetch_sub(1u, std::memory_order_acq_rel);
        if (prev != 1u) {
            return prev;
        }
        if constexpr (kIsCq) {
            parent_resume_rec_.owner = this;
            parent_resume_rec_.dispatch_fn = &WhenAnyAwaiter::parent_resume_cq_dispatch;
            resume_target_->enqueue_deferred(&parent_resume_rec_);
        } else {
            const slc_engine_t eng = parent_tracked_.release();
            void* const coro_addr = parent_coro_.address();
            slc_task_node_t* const node_raw = parent_resume_node_.raw();
            const slc_priority_t raw_prio = to_raw_priority(
                launch_sched_.priority,
                launch_sched_.flags | PriorityFlags::completion_drain | PriorityFlags::scoped_slot);
            const slc_lane_class_t raw_cls =
                static_cast<slc_lane_class_t>(launch_sched_.lane_class);

            const slc_err_t post_rc = slc_engine_post_node(
                eng, node_raw, raw_prio, raw_cls, &detail::resume_coro_trampoline, coro_addr, nullptr);
            (void)slc_engine_track_op_end(eng);
            if (post_rc != SLC_OK && post_rc != SLC_ERR_FORK_POISONED) {
                ::sluice::cxx::detail::fatal_dtor_error(
                    "coro::when_any_resume", from_raw_error(post_rc));
            }
        }
        return prev;
    }

    template <std::size_t I>
    static std::coroutine_handle<> child_finish_fn(void* slot_ctx,
                                                   std::coroutine_handle<> self_erased) noexcept {
        using Ti = std::tuple_element_t<I, std::tuple<Ts...>>;
        using HandleT = typename Task<Ti>::handle_type;
        auto* slot = static_cast<SlotMeta*>(slot_ctx);
        WhenAnyAwaiter* const parent = slot->parent;
        HandleT h = HandleT::from_address(self_erased.address());
        bool is_success = false;

        // Move result to stack local and destroy child frame immediately before publishing/resuming.
        if constexpr (std::is_void_v<Ti>) {
            h.destroy();
            parent->template finalize_child_success<I>(Status::ok());
            is_success = true;
        } else if constexpr (detail::is_sluice_error_expected_v<Ti>) {
            Ti local_res = h.promise().take_result();
            h.destroy();
            if (local_res.has_value()) {
                parent->template finalize_child_success<I>(std::move(local_res));
                is_success = true;
            } else {
                const Error err = local_res.error();
                parent->template finalize_child_error<I>(err, detail::classify_child_error(err));
            }
        } else {
            Ti local_val = h.promise().take_result();
            h.destroy();
            parent->template finalize_child_success<I>(
                WhenAllSlotResult<Ti>(in_place, std::move(local_val)));
            is_success = true;
        }

        if (parent->policy_ == RacePolicy::first_settled || is_success) {
            parent->template try_claim_winner<I>();
        }

        (void)parent->release_unit_and_maybe_resume_parent();
        return std::noop_coroutine();
    }

    template <std::size_t I>
    void launch_one() noexcept {
        auto& task = std::get<I>(tasks_);
        const bool oom = detail::TaskAccess::alloc_failed(task);
        auto child_h = detail::TaskAccess::release_handle(task);
        SlotMeta& slot = slots_[I];
        slot.parent = this;
        slot.index = static_cast<uint32_t>(I);

        if (oom || child_h == nullptr) {
            finalize_child_error<I>(
                oom ? Error::no_mem : Error::invalid_arg,
                detail::ErrorReportPolicy::primary_reportable);
            if (policy_ == RacePolicy::first_settled) {
                try_claim_winner<I>();
            }
            return;
        }

        slot.env.group = GroupRef{};
        slot.env.ordinal = static_cast<uint32_t>(I);
        slot.env.cancel = local_cancel_.token();
        if constexpr (kIsCq) {
            slot.env.cq_disp = resume_target_;
        } else {
            slot.env.engine_sched = &launch_sched_;
        }
        child_h.promise().set_env(&slot.env);
        child_h.promise().bind_group_child(
            detail::GroupChildHook{&WhenAnyAwaiter::child_finish_fn<I>, &slot});

        remaining_.fetch_add(1u, std::memory_order_acq_rel);
        const slc_priority_t raw_prio = to_raw_priority(
            launch_sched_.priority,
            launch_sched_.flags | PriorityFlags::scoped_slot);
        const slc_lane_class_t raw_cls =
            static_cast<slc_lane_class_t>(launch_sched_.lane_class);
        const slc_err_t rc = slc_engine_post_node(
            launch_sched_.engine,
            slot.launch_node.raw(),
            raw_prio,
            raw_cls,
            &detail::resume_coro_trampoline,
            child_h.address(),
            nullptr);
        if (rc < 0) {
            child_h.destroy();
            const Error err = from_raw_error(rc);
            finalize_child_error<I>(err, detail::classify_child_error(err));
            if (policy_ == RacePolicy::first_settled) {
                try_claim_winner<I>();
            }
            remaining_.fetch_sub(1u, std::memory_order_acq_rel);
        }
    }

    template <std::size_t... Is>
    void launch_all(std::index_sequence<Is...>) noexcept {
        (launch_one<Is>(), ...);
    }

    template <std::size_t... Is>
    std::tuple<WhenAllSlotResult<Ts>...> take_all_results(std::index_sequence<Is...>) noexcept {
        return std::tuple<WhenAllSlotResult<Ts>...>(std::get<Is>(results_).take()...);
    }

    ResumeTarget                                              resume_target_{};
    EngineScheduler                                           launch_sched_{};
    RacePolicy                                                policy_ = RacePolicy::first_settled;
    CancelToken                                               parent_cancel_{};
    std::tuple<Task<Ts>...>                                   tasks_;
    std::tuple<detail::SlotStorage<WhenAllSlotResult<Ts>>...> results_{};
    SlotMeta                                                  slots_[kCount]{};
    CancelSource                                              local_cancel_{};
    CancelCallbackNode                                        parent_cancel_reg_{};
    TaskNode                                                  parent_resume_node_{};
    detail::OwnedCqRecord<WhenAnyAwaiter>                     parent_resume_rec_{};
    TrackedOpGuard                                            parent_tracked_{};
    detail::CoroCqUsageGuard                                  parent_cq_usage_{};
    std::coroutine_handle<>                                   parent_coro_{};
    std::atomic<uint32_t>                                     remaining_{0u};
    std::atomic<std::size_t>                                  winner_index_{kNoWinner};
    detail::TwoTierErrorTracker                               err_tracker_{};
};

// Engine-resume when_any overloads
template <typename... Ts>
#if SLUICE_CXX_HAS_CONCEPTS
    requires (sizeof...(Ts) >= 1u && (RaceableTaskValue<Ts> && ...))
#endif
[[nodiscard]] inline WhenAnyAwaiter<EngineScheduler, Ts...> when_any(
    EngineScheduler sched,
    RacePolicy policy,
    CancelToken parent_cancel,
    Task<Ts>&&... tasks) noexcept {
    return WhenAnyAwaiter<EngineScheduler, Ts...>(
        sched, sched, policy, parent_cancel, std::move(tasks)...);
}

template <typename... Ts>
#if SLUICE_CXX_HAS_CONCEPTS
    requires (sizeof...(Ts) >= 1u && (RaceableTaskValue<Ts> && ...))
#endif
[[nodiscard]] inline WhenAnyAwaiter<EngineScheduler, Ts...> when_any(
    EngineScheduler sched,
    RacePolicy policy,
    Task<Ts>&&... tasks) noexcept {
    return when_any(sched, policy, CancelToken{}, std::move(tasks)...);
}

template <typename... Ts>
#if SLUICE_CXX_HAS_CONCEPTS
    requires (sizeof...(Ts) >= 1u && (RaceableTaskValue<Ts> && ...))
#endif
[[nodiscard]] inline WhenAnyAwaiter<EngineScheduler, Ts...> when_any(
    EngineScheduler sched,
    Task<Ts>&&... tasks) noexcept {
    return when_any(sched, RacePolicy::first_settled, CancelToken{}, std::move(tasks)...);
}

// CQ-resume when_any overloads (children launch on launch_sched, parent resumes on resume_cq_disp)
template <typename... Ts>
#if SLUICE_CXX_HAS_CONCEPTS
    requires (sizeof...(Ts) >= 1u && (RaceableTaskValue<Ts> && ...))
#endif
[[nodiscard]] inline WhenAnyAwaiter<CoroCqDispatcher*, Ts...> when_any(
    CoroCqDispatcher& resume_cq_disp,
    EngineScheduler launch_sched,
    RacePolicy policy,
    CancelToken parent_cancel,
    Task<Ts>&&... tasks) noexcept {
    return WhenAnyAwaiter<CoroCqDispatcher*, Ts...>(
        &resume_cq_disp, launch_sched, policy, parent_cancel, std::move(tasks)...);
}

template <typename... Ts>
#if SLUICE_CXX_HAS_CONCEPTS
    requires (sizeof...(Ts) >= 1u && (RaceableTaskValue<Ts> && ...))
#endif
[[nodiscard]] inline WhenAnyAwaiter<CoroCqDispatcher*, Ts...> when_any(
    CoroCqDispatcher& resume_cq_disp,
    EngineScheduler launch_sched,
    RacePolicy policy,
    Task<Ts>&&... tasks) noexcept {
    return when_any(resume_cq_disp, launch_sched, policy, CancelToken{}, std::move(tasks)...);
}

template <typename... Ts>
#if SLUICE_CXX_HAS_CONCEPTS
    requires (sizeof...(Ts) >= 1u && (RaceableTaskValue<Ts> && ...))
#endif
[[nodiscard]] inline WhenAnyAwaiter<CoroCqDispatcher*, Ts...> when_any(
    CoroCqDispatcher& resume_cq_disp,
    EngineScheduler launch_sched,
    Task<Ts>&&... tasks) noexcept {
    return when_any(resume_cq_disp, launch_sched, RacePolicy::first_settled, CancelToken{}, std::move(tasks)...);
}

// --- 8.2 ScopeSlot<T> & CoroScope<T> ---

template <typename T>
class CoroScope;

template <typename T>
struct ScopeSlot {
    using ResultT = WhenAllSlotResult<T>;

    ScopeSlot() noexcept = default;
    ScopeSlot(const ScopeSlot&) = delete;
    ScopeSlot& operator=(const ScopeSlot&) = delete;
    ScopeSlot(ScopeSlot&&) = delete;
    ScopeSlot& operator=(ScopeSlot&&) = delete;
    ~ScopeSlot() noexcept = default;

    [[nodiscard]] bool occupied() const noexcept { return occupied_; }
    [[nodiscard]] uint32_t ordinal() const noexcept { return ordinal_; }
    [[nodiscard]] ResultT& result() noexcept { return result_storage_.get(); }
    [[nodiscard]] const ResultT& result() const noexcept { return result_storage_.get(); }

    // P2-B2: Explicit reset required before reusing a ScopeSlot across sequential CoroScope
    // instances. Destroys any previously stored result (e.g., Lease) and clears slot state.
    // Caller must only invoke reset() after the owning CoroScope has completed join().
    void reset() noexcept {
        result_storage_.reset();
        scope_ = nullptr;
        child_handle_ = {};
        ordinal_ = 0u;
        slot_idx_ = 0u;
        occupied_ = false;
        started_ = false;
        settled_.store(0u, std::memory_order_relaxed);
    }

private:
    friend class CoroScope<T>;

    TaskNode                             launch_node{};
    detail::OwnedCqRecord<ScopeSlot<T>>  cleanup_rec{};
    CoroEnv                              env{};
    detail::SlotStorage<ResultT> result_storage_{};
    CoroScope<T>*                scope_ = nullptr;
    std::coroutine_handle<>      child_handle_{};
    std::size_t                  slot_idx_ = 0u;
    uint32_t                     ordinal_ = 0u;
    bool                         occupied_ = false;
    bool                         started_ = false;
    std::atomic<uint8_t>         settled_{0u};
};

// A7 Contract: A CQ-bound CoroScope holds parent_cq_usage_ from construction until join() or
// destruction (even when spawned_count() == 0). The consumer thread MUST join() or destroy any
// self-held CoroScope BEFORE calling blocking disp.shutdown() on the same thread.
template <typename T>
class CoroScope {
public:
    CoroScope(Span<ScopeSlot<T>> slots,
              EngineScheduler sched,
              GroupPolicy policy = GroupPolicy::fail_fast,
              CancelToken parent_cancel = {},
              TaskGroup* optional_group = nullptr) noexcept
        : slots_(slots),
          engine_sched_(sched),
          cq_disp_(nullptr),
          group_(optional_group != nullptr ? optional_group->ref() : GroupRef{}),
          group_provided_(optional_group != nullptr),
          policy_(policy),
          parent_cancel_(parent_cancel),
          use_cq_resume_(false) {
        init_common();
    }

    CoroScope(Span<ScopeSlot<T>> slots,
              CoroCqDispatcher& cq_disp,
              EngineScheduler child_launch_sched,
              GroupPolicy policy = GroupPolicy::fail_fast,
              CancelToken parent_cancel = {},
              TaskGroup* optional_group = nullptr) noexcept
        : slots_(slots),
          engine_sched_(child_launch_sched),
          cq_disp_(&cq_disp),
          group_(optional_group != nullptr ? optional_group->ref() : GroupRef{}),
          group_provided_(optional_group != nullptr),
          policy_(policy),
          parent_cancel_(parent_cancel),
          use_cq_resume_(true) {
        init_common();
    }

    CoroScope(const CoroScope&) = delete;
    CoroScope& operator=(const CoroScope&) = delete;
    CoroScope(CoroScope&&) = delete;
    CoroScope& operator=(CoroScope&&) = delete;

    ~CoroScope() noexcept {
        bool unjoined = false;
        {
            detail::SpinLockGuard lk(scope_lock_);
            unjoined = (spawned_ > 0u &&
                        join_state_.load(std::memory_order_acquire) != kScopeJoined);
        }
        if (unjoined) {
            ::sluice::cxx::detail::fatal_dtor_error("CoroScope", Error::busy);
        }
        parent_cancel_reg_.unregister();
        release_parent_guard();
    }

    [[nodiscard]] CancelToken token() noexcept { return local_cancel_.token(); }
    [[nodiscard]] std::size_t spawned_count() const noexcept {
        detail::SpinLockGuard lk(scope_lock_);
        return spawned_;
    }
    [[nodiscard]] MinError first_error() const noexcept { return err_tracker_.first_error(); }

    [[nodiscard]] Status spawn(uint32_t ordinal, Task<T>&& task) noexcept {
        // B01-R2-01: Atomically release handle on entry so source Task::handle_ is always cleared.
        const bool oom = detail::TaskAccess::alloc_failed(task);
        auto child_h = detail::TaskAccess::release_handle(task);
        const bool bad_task = (oom || child_h == nullptr);
        const uint32_t reserved_units = bad_task ? 1u : (group_.valid() ? 2u : 1u);

        // P1-B-01: Serialize join_state_ == kScopeOpen check, slot reservation, spawned_++ and
        // remaining_ pre-claim under scope_lock_ (lightweight <atomic> spinlock, never held across
        // L0 submission or callbacks) so concurrent spawn() vs join() / spawn() has zero TOCTOU.
        Status reject_status = Status::ok();
        std::size_t idx = 0u;
        {
            detail::SpinLockGuard lk(scope_lock_);
            if (join_state_.load(std::memory_order_relaxed) != kScopeOpen ||
                spawned_ >= slots_.size()) {
                reject_status = Error::overloaded;
            } else if (!init_err_) {
                reject_status = init_err_;
            } else if (use_cq_resume_ && cq_disp_ != nullptr && cq_disp_->is_closing()) {
                // A7: Also reject spawns if CQ dispatcher entered shutdown after scope construction.
                reject_status = Error::engine_closing;
            } else {
                // P2-B2: Reject already-occupied / un-reset slots BEFORE incrementing spawned_ or
                // mutating slot state, preventing placement-new over an undestroyed prior result.
                ScopeSlot<T>& slot = slots_[spawned_];
                if (slot.occupied_ || slot.result_storage_.constructed()) {
                    reject_status = Error::busy;
                } else {
                    idx = spawned_++;
                    slot.scope_ = this;
                    slot.slot_idx_ = idx;
                    slot.ordinal_ = ordinal;
                    slot.occupied_ = true;
                    slot.started_ = false;
                    slot.settled_.store(0u, std::memory_order_relaxed);
                    remaining_.fetch_add(reserved_units, std::memory_order_acq_rel);
                }
            }
        }

        if (!reject_status) {
            if (child_h != nullptr) {
                child_h.destroy();
            }
            return reject_status;
        }

        ScopeSlot<T>& slot = slots_[idx];

        if (bad_task) {
            const Error err = oom ? Error::no_mem : Error::invalid_arg;
            finalize_child_error(slot, err, detail::ErrorReportPolicy::primary_reportable);
            (void)release_unit_and_maybe_resume_parent(false);
            return err;
        }

        slot.env.group = group_;
        slot.env.ordinal = ordinal;
        slot.env.cancel = local_cancel_.token();
        slot.env.engine_sched = &engine_sched_;
        slot.env.cq_disp = cq_disp_;

        child_h.promise().set_env(&slot.env);
        child_h.promise().bind_group_child(
            detail::GroupChildHook{&CoroScope::child_finish_fn, &slot});

        if (!group_.valid()) {
            const slc_priority_t raw_prio = to_raw_priority(
                engine_sched_.priority,
                engine_sched_.flags | PriorityFlags::scoped_slot);
            const slc_lane_class_t raw_cls =
                static_cast<slc_lane_class_t>(engine_sched_.lane_class);
            const slc_err_t rc = slc_engine_post_node(
                engine_sched_.engine,
                slot.launch_node.raw(),
                raw_prio,
                raw_cls,
                &detail::resume_coro_trampoline,
                child_h.address(),
                nullptr);
            if (rc < 0) {
                // A1: Destroy actual owner (ungrouped branch owns local child_h).
                child_h.destroy();
                const Error err = from_raw_error(rc);
                finalize_child_error(slot, err, detail::classify_child_error(err));
                // P1-B-01: Release pre-claimed unit via release_unit_and_maybe_resume_parent()
                // so a concurrently suspended join() is woken cleanly on submit rollback.
                (void)release_unit_and_maybe_resume_parent(false);
                return err;
            }
            return Status::ok();
        } else {
            slot.child_handle_ = std::exchange(child_h, {});
            const slc_priority_t raw_prio =
                to_raw_priority(engine_sched_.priority, PriorityFlags::scoped_slot);
            const slc_err_t rc = slc_group_submit_node(
                group_.native_handle(),
                slot.launch_node.raw(),
                ordinal,
                raw_prio,
                nullptr,
                0u,
                &CoroScope::launch_trampoline,
                &slot,
                &CoroScope::launch_destroy_ctx);
            if (rc < 0) {
                // A1: Destroy actual owner (grouped branch moved handle into slot.child_handle_!).
                if (auto h = std::exchange(slot.child_handle_, {})) {
                    h.destroy();
                }
                const Error err = from_raw_error(rc);
                finalize_child_error(slot, err, detail::classify_child_error(err));
                // P1-B-01: Drop Unit A first (remaining_ >= 1 since we still hold Unit B), then
                // release Unit B via release_unit_and_maybe_resume_parent() to wake any joiner.
                remaining_.fetch_sub(1u, std::memory_order_acq_rel);
                (void)release_unit_and_maybe_resume_parent(false);
                return err;
            }
            return Status::ok();
        }
    }

    class [[nodiscard]] JoinAwaiter {
    public:
        explicit JoinAwaiter(CoroScope& scope) noexcept : scope_(scope) {}
        JoinAwaiter(const JoinAwaiter&) = delete;
        JoinAwaiter& operator=(const JoinAwaiter&) = delete;
        JoinAwaiter(JoinAwaiter&&) = delete;
        JoinAwaiter& operator=(JoinAwaiter&&) = delete;

        [[nodiscard]] bool await_ready() noexcept {
            // P2-B1 + P1-B-01: Serialize open -> joining/joined transition and spawned_ == 0
            // check under scope_lock_ so spawn() cannot race with zero-child join() completion.
            bool zero_spawned = false;
            {
                detail::SpinLockGuard lk(scope_.scope_lock_);
                const uint8_t cur = scope_.join_state_.load(std::memory_order_relaxed);
                if (cur != kScopeOpen) {
                    if (cur == kScopeJoining) {
                        rejected_ = true;
                    }
                    return true;
                }
                if (scope_.spawned_ == 0u) {
                    scope_.join_state_.store(kScopeJoined, std::memory_order_release);
                    zero_spawned = true;
                } else {
                    scope_.join_state_.store(kScopeJoining, std::memory_order_release);
                }
            }
            if (zero_spawned) {
                scope_.parent_cancel_reg_.unregister();
                scope_.release_parent_guard();
                return true;
            }
            return false;
        }

        [[nodiscard]] bool await_suspend(std::coroutine_handle<> caller) noexcept {
            scope_.parent_coro_ = caller;
            const uint32_t prev = scope_.remaining_.fetch_sub(1u, std::memory_order_acq_rel);
            if (prev == 1u) {
                scope_.join_state_.store(kScopeJoined, std::memory_order_release);
                scope_.parent_cancel_reg_.unregister();
                scope_.release_parent_guard();
                return false;
            }
            return true;
        }

        [[nodiscard]] Status await_resume() noexcept {
            if (rejected_) {
                return Error::busy;
            }
            scope_.join_state_.store(kScopeJoined, std::memory_order_release);
            scope_.parent_cancel_reg_.unregister();
            if (scope_.spawned_ == 0u) {
                return scope_.init_err_;
            }
            return scope_.first_error().status;
        }

    private:
        CoroScope& scope_;
        bool       rejected_ = false;
    };

    [[nodiscard]] JoinAwaiter join() noexcept {
        return JoinAwaiter(*this);
    }

private:
    static constexpr uint8_t kScopeOpen    = 0u;
    static constexpr uint8_t kScopeJoining = 1u;
    static constexpr uint8_t kScopeJoined  = 2u;

    void init_common() noexcept {
        remaining_.store(1u, std::memory_order_relaxed);
        // P2-M2: Explicit non-null TaskGroup* that yields an invalid GroupRef must NOT silently
        // degrade to ungrouped execution.
        if (group_provided_ && !group_.valid()) {
            init_err_ = Error::invalid_arg;
            return;
        }
        if (use_cq_resume_) {
            if (!parent_cq_usage_.try_acquire(cq_disp_)) {
                init_err_ = Error::engine_closing;
                return;
            }
            if (cq_disp_ == nullptr || !cq_disp_->valid() || !engine_sched_.valid()) {
                parent_cq_usage_.release();
                init_err_ = Error::invalid_arg;
                return;
            }
        } else {
            if (!engine_sched_.valid()) {
                init_err_ = Error::invalid_arg;
                return;
            }
            auto g = TrackedOpGuard::begin(engine_sched_.engine);
            if (!g) {
                init_err_ = g.error();
                return;
            }
            parent_tracked_ = std::move(*g);
        }

        if (parent_cancel_.valid()) {
            if (!parent_cancel_reg_.try_register(
                    parent_cancel_, &CoroScope::on_parent_cancel_trampoline, this)) {
                (void)local_cancel_.request_cancel(Error::cancelled);
                if (group_.valid()) {
                    (void)group_.request_cancel(0u, Error::cancelled);
                }
            }
        }
    }

    void release_parent_guard() noexcept {
        if (use_cq_resume_) {
            parent_cq_usage_.release();
        } else {
            (void)parent_tracked_.end();
        }
    }

    static void on_parent_cancel_trampoline(void* ctx) noexcept {
        auto* self = static_cast<CoroScope*>(ctx);
        (void)self->local_cancel_.request_cancel(Error::cancelled);
        if (self->group_.valid()) {
            (void)self->group_.request_cancel(0u, Error::cancelled);
        }
    }

    template <typename Val>
    void finalize_child_success(ScopeSlot<T>& slot, Val&& val) noexcept {
        const uint8_t old = slot.settled_.exchange(1u, std::memory_order_acq_rel);
        assert(old == 0u && "CoroScope child settled twice");
        if (old != 0u) {
            ::sluice::cxx::detail::fatal_dtor_error("CoroScope::double_settle", Error::internal);
        }
        slot.result_storage_.emplace(std::forward<Val>(val));
    }

    void finalize_child_error(ScopeSlot<T>& slot,
                              Error err,
                              detail::ErrorReportPolicy report_policy) noexcept {
        const uint8_t old = slot.settled_.exchange(1u, std::memory_order_acq_rel);
        assert(old == 0u && "CoroScope child settled twice");
        if (old != 0u) {
            ::sluice::cxx::detail::fatal_dtor_error("CoroScope::double_settle", Error::internal);
        }
        slot.result_storage_.emplace(unexpect, err);
        const uint32_t ord = slot.ordinal_;
        // F1 + P2-M1: Unlock err_tracker_ before external group_/cancel calls; tie-break by slot_idx_.
        err_tracker_.record(ord, slot.slot_idx_, err, report_policy);
        if (report_policy == detail::ErrorReportPolicy::primary_reportable && group_.valid()) {
            detail::report_primary_to_group(group_, ord, err);
        }
        if (policy_ == GroupPolicy::fail_fast) {
            (void)local_cancel_.request_cancel(Error::cancelled);
        }
    }

    static void parent_resume_cq_dispatch(CoroCqRecord* rec,
                                          const slc_cq_event_t* /*ev*/) noexcept {
        auto* self = static_cast<detail::OwnedCqRecord<CoroScope>*>(rec)->owner;
        const std::coroutine_handle<> h = self->parent_coro_;
        self->parent_cq_usage_.release();
        h.resume();
    }

    uint32_t release_unit_and_maybe_resume_parent(bool in_cq_drain_context = false) noexcept {
        const uint32_t prev = remaining_.fetch_sub(1u, std::memory_order_acq_rel);
        if (prev != 1u) {
            return prev;
        }
        if (use_cq_resume_) {
            if (in_cq_drain_context) {
                const std::coroutine_handle<> h = parent_coro_;
                parent_cq_usage_.release();
                h.resume();
            } else {
                parent_resume_rec_.owner = this;
                parent_resume_rec_.dispatch_fn = &CoroScope::parent_resume_cq_dispatch;
                cq_disp_->enqueue_deferred(&parent_resume_rec_);
            }
        } else {
            const slc_engine_t eng = parent_tracked_.release();
            void* const coro_addr = parent_coro_.address();
            slc_task_node_t* const node_raw = parent_resume_node_.raw();
            const slc_priority_t raw_prio = to_raw_priority(
                engine_sched_.priority,
                engine_sched_.flags | PriorityFlags::completion_drain | PriorityFlags::scoped_slot);
            const slc_lane_class_t raw_cls =
                static_cast<slc_lane_class_t>(engine_sched_.lane_class);

            const slc_err_t post_rc = slc_engine_post_node(
                eng, node_raw, raw_prio, raw_cls, &detail::resume_coro_trampoline, coro_addr, nullptr);
            (void)slc_engine_track_op_end(eng);
            if (post_rc != SLC_OK && post_rc != SLC_ERR_FORK_POISONED) {
                ::sluice::cxx::detail::fatal_dtor_error(
                    "coro::scope_resume", from_raw_error(post_rc));
            }
        }
        return prev;
    }

    static std::coroutine_handle<> child_finish_fn(void* slot_ctx,
                                                   std::coroutine_handle<> self_erased) noexcept {
        using HandleT = typename Task<T>::handle_type;
        auto* slot = static_cast<ScopeSlot<T>*>(slot_ctx);
        CoroScope* const scope = slot->scope_;
        HandleT h = HandleT::from_address(self_erased.address());

        if constexpr (std::is_void_v<T>) {
            h.destroy();
            scope->finalize_child_success(*slot, Status::ok());
        } else if constexpr (detail::is_sluice_error_expected_v<T>) {
            T local_res = h.promise().take_result();
            h.destroy();
            if (local_res.has_value()) {
                scope->finalize_child_success(*slot, std::move(local_res));
            } else {
                const Error err = local_res.error();
                scope->finalize_child_error(*slot, err, detail::classify_child_error(err));
            }
        } else {
            T local_val = h.promise().take_result();
            h.destroy();
            scope->finalize_child_success(
                *slot, WhenAllSlotResult<T>(in_place, std::move(local_val)));
        }

        scope->release_unit_and_maybe_resume_parent(false);
        return std::noop_coroutine();
    }

    static void launch_trampoline(uint32_t, void*, void* ctx) noexcept {
        auto* slot = static_cast<ScopeSlot<T>*>(ctx);
        slot->started_ = true;
        auto h = std::exchange(slot->child_handle_, {});
        if (h != nullptr) {
            h.resume();
        }
        SLUICE_CORO_TEST_AFTER_LAUNCH_RESUME();
    }

    static void pruned_cleanup_work(uint32_t, void*, void* ctx) noexcept {
        auto* slot = static_cast<ScopeSlot<T>*>(ctx);
        CoroScope* const scope = slot->scope_;
        if (auto h = std::exchange(slot->child_handle_, {})) {
            h.destroy();
        }
        scope->finalize_child_error(
            *slot, Error::cancelled, detail::ErrorReportPolicy::derived_local_only);
        SLUICE_CORO_TEST_ON_PRUNED_A_RELEASE();
        (void)scope->release_unit_and_maybe_resume_parent(false);
    }

    static void pruned_cleanup_cq_dispatch(CoroCqRecord* rec,
                                           const slc_cq_event_t* /*ev*/) noexcept {
        auto* slot = static_cast<detail::OwnedCqRecord<ScopeSlot<T>>*>(rec)->owner;
        CoroScope* const scope = slot->scope_;
        if (auto h = std::exchange(slot->child_handle_, {})) {
            h.destroy();
        }
        scope->finalize_child_error(
            *slot, Error::cancelled, detail::ErrorReportPolicy::derived_local_only);
        SLUICE_CORO_TEST_ON_PRUNED_A_RELEASE();
        (void)scope->release_unit_and_maybe_resume_parent(true);
    }

    // I-01: priority_pool.cc invokes destroy_ctx on BOTH normal (after launch_trampoline returns)
    // and pruned paths. Unit B (the 2nd remaining_ unit per grouped child) keeps `slot` and `scope`
    // alive until this callback finishes releasing Unit B.
    static void launch_destroy_ctx(void* ctx) noexcept {
        auto* slot = static_cast<ScopeSlot<T>*>(ctx);
        CoroScope* const scope = slot->scope_;
        if (slot->started_) {
            (void)scope->release_unit_and_maybe_resume_parent(false);
            return;
        }
        if (scope->use_cq_resume_) {
            slot->cleanup_rec.owner = slot;
            slot->cleanup_rec.dispatch_fn = &CoroScope::pruned_cleanup_cq_dispatch;
            scope->cq_disp_->enqueue_deferred(&slot->cleanup_rec);
        } else {
            const slc_priority_t raw_prio = to_raw_priority(
                scope->engine_sched_.priority,
                scope->engine_sched_.flags | PriorityFlags::completion_drain |
                    PriorityFlags::scoped_slot);
            const slc_lane_class_t raw_cls =
                static_cast<slc_lane_class_t>(scope->engine_sched_.lane_class);
            const slc_err_t rc = slc_engine_post_node(
                scope->engine_sched_.engine,
                slot->launch_node.raw(),
                raw_prio,
                raw_cls,
                &CoroScope::pruned_cleanup_work,
                slot,
                nullptr);
            if (rc == SLC_ERR_FORK_POISONED) {
                return;
            }
            if (rc != SLC_OK) {
                ::sluice::cxx::detail::fatal_dtor_error(
                    "coro::scope_pruned_cleanup_post", from_raw_error(rc));
            }
        }
        SLUICE_CORO_TEST_BEFORE_PRUNED_B_RELEASE();
        // A3: Unit B MUST go through release_unit_and_maybe_resume_parent().
        const uint32_t prev = scope->release_unit_and_maybe_resume_parent(false);
        SLUICE_CORO_TEST_AFTER_PRUNED_B_RELEASE(prev);
    }

    Span<ScopeSlot<T>>          slots_{};
    EngineScheduler             engine_sched_{};
    CoroCqDispatcher*           cq_disp_ = nullptr;
    GroupRef                    group_{};
    bool                        group_provided_ = false;
    GroupPolicy                 policy_ = GroupPolicy::fail_fast;
    CancelToken                 parent_cancel_{};
    bool                        use_cq_resume_ = false;
    Status                      init_err_ = Status::ok();
    mutable std::atomic_flag    scope_lock_ = ATOMIC_FLAG_INIT;
    std::size_t                 spawned_ = 0u;
    std::atomic<uint8_t>        join_state_{kScopeOpen};
    CancelSource                local_cancel_{};
    CancelCallbackNode          parent_cancel_reg_{};
    TaskNode                         parent_resume_node_{};
    detail::OwnedCqRecord<CoroScope> parent_resume_rec_{};
    TrackedOpGuard                   parent_tracked_{};
    detail::CoroCqUsageGuard    parent_cq_usage_{};
    std::coroutine_handle<>     parent_coro_{};
    std::atomic<uint32_t>       remaining_{0u};
    detail::TwoTierErrorTracker err_tracker_{};
};

// ============================================================================
// 11. SLUICE_1.5 MANUAL_PULL CommitterReadyWaitState, CommitterReadyAwaiter &
//     Zero-Alloc Cooperative YieldOnCqAwaiter (R3-B1 / R3-M9 / R3-M10 / R3-m1 / MC-D8)
// ============================================================================

struct CommitterWakeResult {
    bool   is_done = false;
    Status done_status = Status::ok();
};

class CommitterReadyAwaiter;

/**
 * Non-movable long-lived wait/retirement state block for SLUICE_1.5 MANUAL_PULL OrderedCommitter.
 * Supports same OR distinct ready_disp / done_disp (arbitrary thread concurrency via SpinLockGuard).
 *
 * Lifecycle ownership contract (M8):
 *   Setup/teardown methods (bind_config, abort_bind_before_create, register_done, begin_retire)
 *   are intended to be called serially by a single lifecycle owner (and handed off before retire);
 *   their state checks and in-progress reservations are additionally guarded by lock_.
 *
 * Safe destruction condition (enforced in ~CommitterReadyWaitState):
 *   1. All concurrent committer calls, pump coroutines, every CommitterReadyAwaiter, AND every
 *      host awaiter borrowing done_token() (e.g. wait_host_writable) MUST have completed their
 *      CancelCallbackNode::unregister() and exited/joined BEFORE calling begin_retire()
 *      (active_awaiters_ == 0 && !reg_in_progress_ && 0 remaining callbacks in done_cancel_src_);
 *   2. comm.close() returned Status::ok() (releases persistent ready_cq binding; Lifetime A/B boundary);
 *   3. begin_retire() was called BEFORE slc_cq_close(ready_cq) and returned Status::ok() (posts FIFO
 *      retire_fence_node_ registered as one-shot in ready_disp; on error, failure is latched in
 *      retire_post_rc_ with kRetireFailed so repeated calls never mask it);
 *   4. ready_disp and done_disp have been drained (each by its own single consumer) until
 *      is_retired() == true:
 *      (a) retire_state_ == kRetireStarted && active_awaiters_ == 0;
 *      (b) on_retire_fence_dispatch ran -> unregistered persistent ready_rec_, released
 *          ready_disp_guard_, and stored ready_fenced_ = true;
 *      (c) on_done_dispatch ran (if done_registered_) -> ran done_cancel_src_.request_cancel(),
 *          released done_disp_guard_, and stored done_dispatched_ = true.
 */
class CommitterReadyWaitState {
public:
    CommitterReadyWaitState() noexcept = default;
    CommitterReadyWaitState(const CommitterReadyWaitState&) = delete;
    CommitterReadyWaitState& operator=(const CommitterReadyWaitState&) = delete;
    CommitterReadyWaitState(CommitterReadyWaitState&&) = delete;
    CommitterReadyWaitState& operator=(CommitterReadyWaitState&&) = delete;

    ~CommitterReadyWaitState() noexcept {
        if ((ready_bound_ || done_registered_) && !is_retired()) {
            ::sluice::cxx::detail::fatal_dtor_error("CommitterReadyWaitState", Error::busy);
        }
        if (active_awaiters_.load(std::memory_order_acquire) != 0u) {
            ::sluice::cxx::detail::fatal_dtor_error("CommitterReadyWaitState", Error::busy);
        }
        // done_cancel_src_ destructor also enforces zero remaining CancelCallbackNode/active callbacks.
    }

    // R2-B1 / F4: The persistent READY record is routed by the exact tuple
    // `(ready_user_ctx, SLC_CQ_EVENT_COMMITTER_READY, ready_user_tag)`.
    // `bind_config` binds this CommitterReadyWaitState's routing key `(ready_user_ctx, ready_user_tag)`
    // exclusively to this instance. If a caller copies `cfg` to create another committer on the
    // same shared CQ, the caller MUST either bind the copy with its own CommitterReadyWaitState or
    // replace `ready_node` and `(ready_user_ctx, ready_user_tag)` so no two committers share the
    // same `(ready_user_ctx, ready_user_tag)` pair.
    [[nodiscard]] Status bind_config(CommitterConfig& cfg, CoroCqDispatcher& ready_disp,
                                     uint64_t ready_tag = 0u) noexcept {
        {
            detail::SpinLockGuard lk(lock_);
            if (ready_bound_ || bind_in_progress_ ||
                retire_state_.load(std::memory_order_relaxed) != kRetireIdle) {
                return Error::busy;
            }
            bind_in_progress_ = true;
        }
        // MC-D8 (MC7): Acquire dispatcher user guard BEFORE inspecting ready_disp.valid() / cq_ref().
        if (!ready_disp_guard_.try_acquire(&ready_disp)) {
            detail::SpinLockGuard lk(lock_);
            bind_in_progress_ = false;
            return Error::engine_closing;
        }
        if (!ready_disp.valid()) {
            ready_disp_guard_.release();
            detail::SpinLockGuard lk(lock_);
            bind_in_progress_ = false;
            return Error::invalid_arg;
        }
        saved_ready_cq_ = cfg.ready_cq;
        saved_ready_node_ = cfg.ready_node;
        saved_ready_user_ctx_ = cfg.ready_user_ctx;
        saved_ready_user_tag_ = cfg.ready_user_tag;

        ready_disp_ = &ready_disp;
        ready_rec_.owner = this;
        ready_rec_.dispatch_fn = &CommitterReadyWaitState::on_ready_dispatch;
        ready_rec_.expected_tag = ready_tag;
        // R3-B1 + R2-B1: Register persistent READY record BEFORE exposing cfg.ready_user_ctx!
        ready_disp.register_persistent_cq_record(&ready_rec_);
        cfg.ready_cq = ready_disp.cq_ref();
        cfg.ready_node = ready_node_.raw();
        cfg.ready_user_ctx = static_cast<CoroCqRecord*>(&ready_rec_);
        cfg.ready_user_tag = ready_tag;
        {
            detail::SpinLockGuard lk(lock_);
            ready_bound_ = true;
            bind_in_progress_ = false;
        }
        return Status::ok();
    }

    // D-M10 + M3 + F4: Call if create_ex() failed before publishing committer handle.
    // Restores the 4 READY fields of `cfg` ONLY when `cfg` matches this binding (ready_cq,
    // ready_node, ready_user_ctx, and ready_user_tag); returns Error::invalid_arg on mismatch
    // WITHOUT mutating `cfg`, unregistering ready_rec_, or releasing ready_disp_guard_.
    [[nodiscard]] Status abort_bind_before_create(CommitterConfig& cfg) noexcept {
        CoroCqDispatcher* disp = nullptr;
        {
            detail::SpinLockGuard lk(lock_);
            if (bind_in_progress_ || done_registered_ || done_reg_in_progress_ ||
                retire_state_.load(std::memory_order_relaxed) != kRetireIdle) {
                return Error::busy;
            }
            if (!ready_bound_) {
                return Error::invalid_arg;
            }
            if (cfg.ready_user_ctx != static_cast<CoroCqRecord*>(&ready_rec_) ||
                cfg.ready_node != ready_node_.raw() ||
                cfg.ready_cq != ready_disp_->cq_ref() ||
                cfg.ready_user_tag != ready_rec_.expected_tag) {
                return Error::invalid_arg;
            }
            cfg.ready_cq = saved_ready_cq_;
            cfg.ready_node = saved_ready_node_;
            cfg.ready_user_ctx = saved_ready_user_ctx_;
            cfg.ready_user_tag = saved_ready_user_tag_;
            saved_ready_cq_ = CqRef{};
            saved_ready_node_ = nullptr;
            saved_ready_user_ctx_ = nullptr;
            saved_ready_user_tag_ = 0u;
            disp = ready_disp_;
            ready_bound_ = false;
            ready_disp_ = nullptr;
            bind_in_progress_ = true;
        }
        disp->unregister_cq_record(&ready_rec_); // R3-B1 rollback
        ready_disp_guard_.release();
        {
            detail::SpinLockGuard lk(lock_);
            bind_in_progress_ = false;
        }
        return Status::ok();
    }

    [[nodiscard]] Status register_done(slc_committer_t comm, CoroCqDispatcher& done_disp,
                                       uint64_t done_tag = 0u) noexcept {
        if (comm == nullptr) {
            return Error::invalid_arg;
        }
        {
            detail::SpinLockGuard lk(lock_);
            if (done_registered_ || done_reg_in_progress_ ||
                retire_state_.load(std::memory_order_relaxed) != kRetireIdle) {
                return Error::busy;
            }
            done_reg_in_progress_ = true;
        }
        // MC-D8 (MC7): Acquire dispatcher user guard BEFORE inspecting done_disp.valid() / cq_ref().
        if (!done_disp_guard_.try_acquire(&done_disp)) {
            detail::SpinLockGuard lk(lock_);
            done_reg_in_progress_ = false;
            return Error::engine_closing;
        }
        if (!done_disp.valid()) {
            done_disp_guard_.release();
            detail::SpinLockGuard lk(lock_);
            done_reg_in_progress_ = false;
            return Error::invalid_arg;
        }
        done_disp_ = &done_disp;
        done_rec_.owner = this;
        done_rec_.dispatch_fn = &CommitterReadyWaitState::on_done_dispatch;
        // R3-B1: Register one-shot DONE record BEFORE slc_committer_notify_on_done so a concurrent
        // consumer draining an immediate DONE event always matches &done_rec_ in active_buckets_!
        done_disp.register_cq_record(&done_rec_);

        // A4: Extra registration ref keeps done_disp alive until slc_committer_notify_on_done returns.
        detail::CoroCqUsageGuard reg_guard;
        reg_guard.acquire_additional_unchecked(&done_disp);
        const slc_err_t rc = slc_committer_notify_on_done(
            comm, done_disp.cq_ref().native_handle(), done_node_.raw(), &done_rec_, done_tag);
        if (rc != SLC_OK) {
            if (rc != SLC_ERR_FORK_POISONED) {
                done_disp.unregister_cq_record(&done_rec_); // R3-B1 rollback on non-fork error
            }
            done_disp_ = nullptr;
            reg_guard.release();
            done_disp_guard_.release();
            detail::SpinLockGuard lk(lock_);
            done_reg_in_progress_ = false;
            return from_raw_error(rc);
        }
        {
            detail::SpinLockGuard lk(lock_);
            done_registered_ = true;
            done_reg_in_progress_ = false;
        }
        return Status::ok();
    }

    // Step 3 initiator: call ONLY AFTER all committer calls, pump coroutines, and host awaiters
    // borrowing done_token() have exited AND comm.close()==ok, and BEFORE slc_cq_close(ready_cq).
    // Rejects Error::busy if any awaiter is still active/unregistering (R3-M9).
    // Latches any slc_cq_post failure so repeated begin_retire() calls re-report it (R3-m1).
    [[nodiscard]] Status begin_retire() noexcept {
        bool post_fence = false;
        {
            detail::SpinLockGuard lk(lock_);
            if (waiter_ != nullptr || reg_in_progress_ ||
                bind_in_progress_ || done_reg_in_progress_ ||
                active_awaiters_.load(std::memory_order_acquire) != 0u) {
                return Error::busy;
            }
            const uint8_t st = retire_state_.load(std::memory_order_relaxed);
            if (st == kRetireStarted) {
                return Status::ok();
            }
            if (st == kRetireFailed) {
                return from_raw_error(retire_post_rc_);
            }
            if (st == kRetirePosting) {
                return Error::busy;
            }
            post_fence = ready_bound_;
            retire_state_.store(kRetirePosting, std::memory_order_release);
        }
        if (!post_fence) {
            // M5: Publish kRetireStarted AFTER releasing lock_ so it is the strict last access to `this`.
            retire_state_.store(kRetireStarted, std::memory_order_release);
            return Status::ok();
        }
        retire_fence_rec_.owner = this;
        retire_fence_rec_.dispatch_fn = &CommitterReadyWaitState::on_retire_fence_dispatch;
        // R3-B1: Register one-shot fence record BEFORE slc_cq_post!
        ready_disp_->register_cq_record(&retire_fence_rec_);
        // B2: Hold a local dispatcher usage guard across slc_cq_post() (and any rollback) so a
        // concurrent consumer handling the fence and releasing ready_disp_guard_ cannot allow
        // ready_disp_->shutdown() to quiesce and destroy the CQ before slc_cq_post() returns.
        detail::CoroCqUsageGuard post_guard;
        post_guard.acquire_additional_unchecked(ready_disp_);
        const slc_err_t rc = slc_cq_post(
            ready_disp_->cq_ref().native_handle(), retire_fence_node_.raw(),
            &retire_fence_rec_, 0u, SLC_OK);
        if (rc != SLC_OK) {
            if (rc != SLC_ERR_FORK_POISONED) {
                ready_disp_->unregister_cq_record(&retire_fence_rec_);
            }
            post_guard.release();
            detail::SpinLockGuard lk(lock_);
            retire_post_rc_ = rc;
            retire_state_.store(kRetireFailed, std::memory_order_release);
            return from_raw_error(rc);
        }
        post_guard.release();
        // Hard rule: retire_state_.store(kRetireStarted, release) MUST be the last access to `this`
        // so a concurrent consumer finishing on_retire_fence_dispatch cannot observe is_retired()==true
        // and destroy `this` before begin_retire() finishes!
        retire_state_.store(kRetireStarted, std::memory_order_release);
        return Status::ok();
    }

    [[nodiscard]] bool is_retired() const noexcept {
        if (retire_state_.load(std::memory_order_acquire) != kRetireStarted) {
            return false;
        }
        if (active_awaiters_.load(std::memory_order_acquire) != 0u) {
            return false;
        }
        if (ready_bound_ && !ready_fenced_.load(std::memory_order_acquire)) {
            return false;
        }
        if (done_registered_ && !done_dispatched_.load(std::memory_order_acquire)) {
            return false;
        }
        return true;
    }

    [[nodiscard]] bool is_done() const noexcept {
        detail::SpinLockGuard lk(lock_);
        return done_received_;
    }

    [[nodiscard]] Status done_status() const noexcept {
        detail::SpinLockGuard lk(lock_);
        return status_from_raw(done_ec_);
    }

    [[nodiscard]] CancelToken done_token() noexcept { return done_cancel_src_.token(); }

private:
    friend class CommitterReadyAwaiter;

    static constexpr uint8_t kRetireIdle    = 0u;
    static constexpr uint8_t kRetirePosting = 1u;
    static constexpr uint8_t kRetireStarted = 2u;
    static constexpr uint8_t kRetireFailed  = 3u;

    static void on_ready_dispatch(CoroCqRecord* rec, const slc_cq_event_t* ev) noexcept;
    static void on_done_dispatch(CoroCqRecord* rec, const slc_cq_event_t* ev) noexcept;
    static void on_retire_fence_dispatch(CoroCqRecord* rec, const slc_cq_event_t* /*ev*/) noexcept {
        auto* self = static_cast<detail::OwnedCqRecord<CommitterReadyWaitState>*>(rec)->owner;
        // R3-B1: retire_fence_rec_ was one-shot (already unlinked by take_active_cq_record);
        // unregister persistent ready_rec_ safely while ready_disp_guard_ is held!
        self->ready_disp_->unregister_cq_record(&self->ready_rec_);
        self->ready_disp_guard_.release();
        // Hard rule: ready_fenced_.store(true, release) MUST be the last access to `self`!
        self->ready_fenced_.store(true, std::memory_order_release);
    }

    mutable std::atomic_flag                           lock_ = ATOMIC_FLAG_INIT;
    CqNode                                             ready_node_{};
    CqNode                                             done_node_{};
    CqNode                                             retire_fence_node_{};
    detail::OwnedPersistentCqRecord<CommitterReadyWaitState> ready_rec_{};
    detail::OwnedCqRecord<CommitterReadyWaitState>     done_rec_{};
    detail::OwnedCqRecord<CommitterReadyWaitState>     retire_fence_rec_{};
    CoroCqDispatcher*                                  ready_disp_ = nullptr;
    CoroCqDispatcher*                                  done_disp_ = nullptr;
    detail::CoroCqUsageGuard                           ready_disp_guard_{};
    detail::CoroCqUsageGuard                           done_disp_guard_{};
    CancelSource                                       done_cancel_src_{};
    CqRef                                              saved_ready_cq_{};
    slc_cq_node_t*                                     saved_ready_node_ = nullptr;
    void*                                              saved_ready_user_ctx_ = nullptr;
    uint64_t                                           saved_ready_user_tag_ = 0u;
    CommitterReadyAwaiter*                             waiter_ = nullptr;
    bool                                               reg_in_progress_ = false;
    bool                                               bind_in_progress_ = false;
    bool                                               done_reg_in_progress_ = false;
    bool                                               ready_bound_ = false;
    bool                                               done_registered_ = false;
    bool                                               ready_pending_ = false;
    bool                                               done_received_ = false;
    slc_err_t                                          done_ec_ = SLC_OK;
    slc_err_t                                          retire_post_rc_ = SLC_OK;
    std::atomic<uint32_t>                              active_awaiters_{0u};
    std::atomic<uint8_t>                               retire_state_{kRetireIdle};
    std::atomic<bool>                                  ready_fenced_{false};
    std::atomic<bool>                                  done_dispatched_{false};
};

class [[nodiscard]] CommitterReadyAwaiter {
public:
    CommitterReadyAwaiter(CoroCqDispatcher* resume_disp,
                          CommitterReadyWaitState* state,
                          CancelToken cancel) noexcept
        : resume_disp_(resume_disp), state_(state), cancel_(cancel) {}

    CommitterReadyAwaiter(const CommitterReadyAwaiter&) = delete;
    CommitterReadyAwaiter& operator=(const CommitterReadyAwaiter&) = delete;
    CommitterReadyAwaiter(CommitterReadyAwaiter&&) = delete;
    CommitterReadyAwaiter& operator=(CommitterReadyAwaiter&&) = delete;

    ~CommitterReadyAwaiter() noexcept {
        if (in_flight_.load(std::memory_order_acquire) != 0u || awaiter_pinned_) {
            ::sluice::cxx::detail::fatal_dtor_error("CommitterReadyAwaiter", Error::busy);
        }
    }

    [[nodiscard]] bool await_ready() noexcept {
        if (resume_disp_ == nullptr || state_ == nullptr) {
            result_ = Unexpected<Error>(Error::invalid_arg);
            return true;
        }
        // MC-D8 (MC7): Acquire dispatcher user guard BEFORE reading resume_disp_->valid() / CQ!
        if (!cq_usage_.try_acquire(resume_disp_)) {
            result_ = Unexpected<Error>(Error::engine_closing);
            return true;
        }
        if (!resume_disp_->valid()) {
            cq_usage_.release();
            result_ = Unexpected<Error>(Error::invalid_arg);
            return true;
        }
        return false;
    }

    [[nodiscard]] bool await_suspend(std::coroutine_handle<> caller) noexcept {
        coro_ = caller;
        resume_rec_.owner = this;
        resume_rec_.dispatch_fn = &CommitterReadyAwaiter::resume_dispatch_trampoline;

        // R3-M9 Step 0: Pin `state_` under state_->lock_ BEFORE touching cancel_reg_!
        // Rejects retiring/busy states immediately and prevents begin_retire()/destruction until
        // this awaiter finishes cancel_reg_.unregister() and calls release_state_pin()!
        {
            detail::SpinLockGuard lk(state_->lock_);
            if (state_->done_received_) {
                result_ = CommitterWakeResult{true, status_from_raw(state_->done_ec_)};
                cq_usage_.release();
                return false;
            }
            if (state_->retire_state_.load(std::memory_order_relaxed) !=
                    CommitterReadyWaitState::kRetireIdle ||
                state_->waiter_ != nullptr || state_->reg_in_progress_) {
                result_ = Unexpected<Error>(Error::busy);
                cq_usage_.release();
                return false;
            }
            state_->reg_in_progress_ = true;
            state_->active_awaiters_.fetch_add(1u, std::memory_order_acq_rel);
        }
        awaiter_pinned_ = true;
        in_flight_.store(1u, std::memory_order_release);

        // Step 1: Register cancel callback while `state_` is pinned (0 UAF against begin_retire!).
        if (cancel_.valid()) {
            if (!cancel_reg_.try_register(cancel_, &CommitterReadyAwaiter::on_cancel_trampoline, this)) {
                {
                    detail::SpinLockGuard lk(state_->lock_);
                    state_->reg_in_progress_ = false;
                    if (state_->done_received_) {
                        result_ = CommitterWakeResult{true, status_from_raw(state_->done_ec_)};
                    } else {
                        result_ = Unexpected<Error>(cancel_.reason());
                    }
                }
                in_flight_.store(0u, std::memory_order_release);
                release_state_pin(); // LAST access to state_!
                cq_usage_.release();
                return false;
            }
        }

        // Step 2: Re-acquire state_->lock_, clear reg_in_progress_, and check DONE / early_cancelled_ / READY!
        bool suspend = false;
        {
            detail::SpinLockGuard lk(state_->lock_);
            state_->reg_in_progress_ = false;
            if (state_->done_received_) {
                result_ = CommitterWakeResult{true, status_from_raw(state_->done_ec_)};
            } else if (early_cancelled_) {
                result_ = Unexpected<Error>(early_cancel_err_);
            } else if (state_->ready_pending_) {
                state_->ready_pending_ = false;
                result_ = CommitterWakeResult{false, Status::ok()};
            } else if (state_->retire_state_.load(std::memory_order_relaxed) !=
                           CommitterReadyWaitState::kRetireIdle ||
                       state_->waiter_ != nullptr) {
                result_ = Unexpected<Error>(Error::busy);
            } else {
                armed_in_state_ = true;
                state_->waiter_ = this;
                suspend = true;
            }
        }
        if (suspend) {
            return true; // Suspended; NEVER access `this` after unlocking state_->lock_!
        }
        // Synchronous return path: wait for any concurrent on_cancel_trampoline FIRST!
        cancel_reg_.unregister();
        in_flight_.store(0u, std::memory_order_release);
        release_state_pin(); // LAST access to state_!
        cq_usage_.release();
        return false;
    }

    [[nodiscard]] Expected<CommitterWakeResult, Error> await_resume() noexcept {
        // R3-M9: Synchronizes with any in-flight on_cancel_trampoline BEFORE releasing state_ pin,
        // clearing in_flight_, and returning to pop the coroutine frame!
        cancel_reg_.unregister();
        in_flight_.store(0u, std::memory_order_release);
        release_state_pin(); // No-op if already released on sync return path
        return std::move(result_);
    }

private:
    friend class CommitterReadyWaitState;

    void release_state_pin() noexcept {
        if (awaiter_pinned_) {
            awaiter_pinned_ = false;
            state_->active_awaiters_.fetch_sub(1u, std::memory_order_acq_rel);
        }
    }

    static void on_cancel_trampoline(void* ctx) noexcept {
        auto* self = static_cast<CommitterReadyAwaiter*>(ctx);
        bool won = false;
        {
            // Safe because active_awaiters_ >= 1 until cancel_reg_.unregister() completes!
            detail::SpinLockGuard lk(self->state_->lock_);
            if (!self->armed_in_state_) {
                self->early_cancelled_ = true;
                self->early_cancel_err_ = self->cancel_.reason();
                return; // await_suspend Step 2 will observe early_cancelled_ and return false
            }
            if (self->state_->waiter_ == self) {
                self->state_->waiter_ = nullptr;
                self->result_ = Unexpected<Error>(self->cancel_.reason());
                won = true;
            }
        }
        if (won) {
            self->resume_disp_->enqueue_deferred(&self->resume_rec_);
        }
    }

    static void resume_dispatch_trampoline(CoroCqRecord* rec, const slc_cq_event_t* /*ev*/) noexcept {
        auto* self = static_cast<detail::OwnedCqRecord<CommitterReadyAwaiter>*>(rec)->owner;
        const std::coroutine_handle<> h = self->coro_;
        // Mirrors Wave A: release cq_usage_ before h.resume(); in_flight_ &
        // state_ pin remain active until await_resume() completes cancel_reg_.unregister()!
        self->cq_usage_.release();
        h.resume();
    }

    CoroCqDispatcher*                              resume_disp_ = nullptr;
    CommitterReadyWaitState*                       state_ = nullptr;
    CancelToken                                    cancel_{};
    CancelCallbackNode                             cancel_reg_{};
    detail::OwnedCqRecord<CommitterReadyAwaiter>   resume_rec_{};
    detail::CoroCqUsageGuard                       cq_usage_{};
    std::coroutine_handle<>                        coro_{};
    Expected<CommitterWakeResult, Error>           result_{CommitterWakeResult{}};
    bool                                           armed_in_state_ = false;
    bool                                           early_cancelled_ = false;
    bool                                           awaiter_pinned_ = false;
    Error                                          early_cancel_err_ = Error::cancelled;
    std::atomic<uint8_t>                           in_flight_{0u};
};

[[nodiscard]] inline CommitterReadyAwaiter wait_committer_ready(
    CoroCqDispatcher& resume_disp,
    CommitterReadyWaitState& state,
    CancelToken cancel = {}) noexcept {
    return CommitterReadyAwaiter(&resume_disp, &state, cancel);
}

// R3-M10 + m4: Zero-allocation cooperative yield onto CoroCqDispatcher's deferred queue (does NOT
// wait on a new READY edge). Each drain_once() takes a single deferred_head_ snapshot in Step 2
// after Step 1 C-level CQ events (COMMITTER_DONE / cancel / host I/O); an enqueue before that
// exchange may resume in the same drain_once() turn, and never spins endlessly within one snapshot.
class [[nodiscard]] YieldOnCqAwaiter {
public:
    explicit YieldOnCqAwaiter(CoroCqDispatcher* disp) noexcept : disp_(disp) {}
    YieldOnCqAwaiter(const YieldOnCqAwaiter&) = delete;
    YieldOnCqAwaiter& operator=(const YieldOnCqAwaiter&) = delete;
    YieldOnCqAwaiter(YieldOnCqAwaiter&&) = delete;
    YieldOnCqAwaiter& operator=(YieldOnCqAwaiter&&) = delete;

    ~YieldOnCqAwaiter() noexcept {
        if (in_flight_.load(std::memory_order_acquire) != 0u) {
            ::sluice::cxx::detail::fatal_dtor_error("YieldOnCqAwaiter", Error::busy);
        }
    }

    [[nodiscard]] bool await_ready() noexcept {
        if (disp_ == nullptr) {
            result_ = Error::invalid_arg;
            return true;
        }
        // MC-D8 (MC7): Acquire dispatcher user guard BEFORE reading disp_->valid() / CQ!
        if (!cq_usage_.try_acquire(disp_)) {
            result_ = Error::engine_closing;
            return true;
        }
        if (!disp_->valid()) {
            cq_usage_.release();
            result_ = Error::invalid_arg;
            return true;
        }
        return false;
    }

    [[nodiscard]] bool await_suspend(std::coroutine_handle<> caller) noexcept {
        coro_ = caller;
        rec_.owner = this;
        rec_.dispatch_fn = &YieldOnCqAwaiter::resume_dispatch;
        in_flight_.store(1u, std::memory_order_release);
        disp_->enqueue_deferred(&rec_);
        return true; // Never touch `this` after enqueue_deferred!
    }

    [[nodiscard]] Status await_resume() noexcept {
        in_flight_.store(0u, std::memory_order_release);
        return result_;
    }

private:
    static void resume_dispatch(CoroCqRecord* rec, const slc_cq_event_t* /*ev*/) noexcept {
        auto* self = static_cast<detail::OwnedCqRecord<YieldOnCqAwaiter>*>(rec)->owner;
        const std::coroutine_handle<> h = self->coro_;
        self->cq_usage_.release();
        h.resume();
    }

    CoroCqDispatcher*                        disp_ = nullptr;
    detail::OwnedCqRecord<YieldOnCqAwaiter>  rec_{};
    detail::CoroCqUsageGuard                 cq_usage_{};
    std::coroutine_handle<>                  coro_{};
    Status                                   result_ = Status::ok();
    std::atomic<uint8_t>                     in_flight_{0u};
};

[[nodiscard]] inline YieldOnCqAwaiter yield_on(CoroCqDispatcher& disp) noexcept {
    return YieldOnCqAwaiter(&disp);
}

inline void CommitterReadyWaitState::on_ready_dispatch(
    CoroCqRecord* rec, const slc_cq_event_t* ev) noexcept {
    auto* prec = static_cast<detail::OwnedPersistentCqRecord<CommitterReadyWaitState>*>(rec);
    auto* self = prec->owner;
    assert(ev != nullptr && ev->kind == SLC_CQ_EVENT_COMMITTER_READY &&
           ev->user_tag == prec->expected_tag);
    (void)ev;
    CommitterReadyAwaiter* w = nullptr;
    {
        detail::SpinLockGuard lk(self->lock_);
        if (self->done_received_) {
            return; // Authoritative DONE already won
        }
        if (self->waiter_ != nullptr) {
            w = self->waiter_;
            self->waiter_ = nullptr;
            w->result_ = CommitterWakeResult{false, Status::ok()};
        } else {
            self->ready_pending_ = true;
        }
    }
    if (w != nullptr) {
        w->resume_disp_->enqueue_deferred(&w->resume_rec_);
    }
}

inline void CommitterReadyWaitState::on_done_dispatch(
    CoroCqRecord* rec, const slc_cq_event_t* ev) noexcept {
    auto* self = static_cast<detail::OwnedCqRecord<CommitterReadyWaitState>*>(rec)->owner;
    assert(ev != nullptr && ev->kind == SLC_CQ_EVENT_COMMITTER_DONE);
    const slc_err_t ec = ev->op_ec;
    CommitterReadyAwaiter* w = nullptr;
    {
        detail::SpinLockGuard lk(self->lock_);
        self->done_received_ = true;
        self->done_ec_ = ec;
        if (self->waiter_ != nullptr) {
            w = self->waiter_;
            self->waiter_ = nullptr;
            w->result_ = CommitterWakeResult{true, status_from_raw(ec)};
        }
    }
    if (w != nullptr) {
        w->resume_disp_->enqueue_deferred(&w->resume_rec_);
    }
    const Error cancel_reason = (ec < 0) ? from_raw_error(ec) : Error::cancelled;
    (void)self->done_cancel_src_.request_cancel(cancel_reason);
    self->done_disp_guard_.release();
    // Hard rule: done_dispatched_.store(true, release) MUST be the last access to `self`!
    self->done_dispatched_.store(true, std::memory_order_release);
}

// ============================================================================
// 10. Lightweight Pinned CoroManualPullBridge<T, Deleter>
// ============================================================================

/**
 * Zero-allocation pinned bridge combining OrderedCommitter + CommitterReadyWaitState +
 * Wave 1 ArtifactHandoff<T, Deleter> for single-consumer coroutine MANUAL_PULL streaming.
 *
 * Destruction & retirement contract:
 *   All pump coroutines, wait_ready() awaiters, and host awaiters borrowing done_token()
 *   MUST exit/unregister before calling close_and_begin_retire(), and both ready_disp and
 *   done_disp must be drained until is_retired() == true before destroying this bridge.
 */
template <typename T, typename Deleter = std::default_delete<T>>
class CoroManualPullBridge {
    static_assert(::sluice::cxx::detail::is_valid_typed_object_v<T>,
                  "CoroManualPullBridge requires an unqualified non-void, non-reference, non-array object type T");
    static_assert(!std::is_reference_v<Deleter> &&
                      std::is_empty_v<Deleter> &&
                      std::is_nothrow_default_constructible_v<Deleter> &&
                      std::is_nothrow_destructible_v<Deleter>,
                  "CoroManualPullBridge requires an empty, nothrow default-constructible/destructible Deleter");
    static_assert(std::is_same_v<typename std::unique_ptr<T, Deleter>::pointer, T*>,
                  "CoroManualPullBridge requires std::unique_ptr<T, Deleter>::pointer == T*");
    static_assert(::sluice::cxx::detail::is_valid_committer_deleter_v<T, Deleter>,
                  "CoroManualPullBridge requires nothrow T destruction (default_delete) or nothrow Deleter&(T*)");

public:
    using element_type = T;
    using deleter_type = Deleter;
    using pointer_type = std::unique_ptr<T, Deleter>;
    using handoff_type = ArtifactHandoff<T, Deleter>;

    CoroManualPullBridge() noexcept = default;
    CoroManualPullBridge(const CoroManualPullBridge&) = delete;
    CoroManualPullBridge& operator=(const CoroManualPullBridge&) = delete;
    CoroManualPullBridge(CoroManualPullBridge&&) = delete;
    CoroManualPullBridge& operator=(CoroManualPullBridge&&) = delete;
    ~CoroManualPullBridge() noexcept = default;

    // 1. Non-null function-pointer NTTP start (2-arg or 3-arg with void* nullptr)
    template <auto SinkFn,
              std::enable_if_t<
                  ::sluice::cxx::detail::is_nonnull_fn_nttp_v<SinkFn> &&
                  (::sluice::cxx::detail::is_nothrow_manual_pull_sink_v<decltype(SinkFn), T, Deleter> ||
                   ::sluice::cxx::detail::is_nothrow_manual_pull_sink_ctx_v<decltype(SinkFn), T, Deleter, void>),
                  int> = 0>
    [[nodiscard]] Status start(Engine& eng,
                               CoroCqDispatcher& ready_disp,
                               CoroCqDispatcher& done_disp,
                               const ManualPullConfig& cfg,
                               uint64_t ready_tag = 0u,
                               uint64_t done_tag = 0u) noexcept {
        return start_impl(
            eng,
            ready_disp,
            done_disp,
            cfg,
            &CoroManualPullBridge::template nttp_sink_trampoline<SinkFn>,
            nullptr,
            ready_tag,
            done_tag);
    }

    // 2. Non-null function-pointer NTTP start with typed Ctx*
    template <auto SinkFn,
              typename Ctx,
              std::enable_if_t<
                  (std::is_object_v<Ctx> || std::is_void_v<Ctx>) &&
                  !std::is_volatile_v<Ctx> &&
                  ::sluice::cxx::detail::is_nonnull_fn_nttp_v<SinkFn> &&
                  ::sluice::cxx::detail::is_nothrow_manual_pull_sink_ctx_v<decltype(SinkFn), T, Deleter, Ctx>,
                  int> = 0>
    [[nodiscard]] Status start(Engine& eng,
                               CoroCqDispatcher& ready_disp,
                               CoroCqDispatcher& done_disp,
                               const ManualPullConfig& cfg,
                               Ctx* sink_ctx,
                               uint64_t ready_tag = 0u,
                               uint64_t done_tag = 0u) noexcept {
        return start_impl(
            eng,
            ready_disp,
            done_disp,
            cfg,
            &CoroManualPullBridge::template nttp_ctx_sink_trampoline<SinkFn, Ctx>,
            const_cast<void*>(static_cast<const void*>(sink_ctx)),
            ready_tag,
            done_tag);
    }

    // 3. Caller-owned class-type lvalue callable start (forbids rvalues, volatile, & local fn-ptr vars)
    template <typename SinkFn,
              std::enable_if_t<
                  !std::is_volatile_v<SinkFn> &&
                  std::is_class_v<std::remove_cv_t<SinkFn>> &&
                  ::sluice::cxx::detail::is_nothrow_manual_pull_sink_v<SinkFn, T, Deleter>,
                  int> = 0>
    [[nodiscard]] Status start(Engine& eng,
                               CoroCqDispatcher& ready_disp,
                               CoroCqDispatcher& done_disp,
                               const ManualPullConfig& cfg,
                               SinkFn& sink,
                               uint64_t ready_tag = 0u,
                               uint64_t done_tag = 0u) noexcept {
        return start_impl(
            eng,
            ready_disp,
            done_disp,
            cfg,
            &CoroManualPullBridge::template lvalue_sink_trampoline<SinkFn>,
            const_cast<void*>(static_cast<const void*>(std::addressof(sink))),
            ready_tag,
            done_tag);
    }

    template <typename SinkFn,
              std::enable_if_t<!std::is_lvalue_reference_v<SinkFn>, int> = 0>
    Status start(Engine&,
                 CoroCqDispatcher&,
                 CoroCqDispatcher&,
                 const ManualPullConfig&,
                 SinkFn&&,
                 uint64_t = 0u,
                 uint64_t = 0u) = delete;

    [[nodiscard]] Status try_submit(uint64_t ordinal, pointer_type& artifact) noexcept {
        T* const ptr = artifact.get();
        if (ptr == nullptr) {
            return Error::invalid_arg;
        }
        (void)artifact.release();
        const Status st = comm_.try_submit(ordinal, static_cast<void*>(ptr));
        if (!st && st.error() != Error::fork_poisoned) {
            artifact.reset(ptr);
        }
        return st;
    }

    [[nodiscard]] Status try_submit(uint64_t ordinal, pointer_type&& artifact) noexcept {
        return try_submit(ordinal, artifact);
    }

    template <typename U, typename D2,
              std::enable_if_t<!std::is_same_v<std::unique_ptr<U, D2>, pointer_type>, int> = 0>
    Status try_submit(uint64_t, std::unique_ptr<U, D2>&&) = delete;

    template <typename U, typename D2,
              std::enable_if_t<!std::is_same_v<std::unique_ptr<U, D2>, pointer_type>, int> = 0>
    Status try_submit(uint64_t, std::unique_ptr<U, D2>&) = delete;

    template <typename U, typename D2,
              std::enable_if_t<!std::is_same_v<std::unique_ptr<U, D2>, pointer_type>, int> = 0>
    Status try_submit(uint64_t, const std::unique_ptr<U, D2>&) = delete;

    Status try_submit(uint64_t, std::nullptr_t) = delete;

    [[nodiscard]] Status try_submit_raw(uint64_t ordinal, T* artifact) noexcept {
        if (artifact == nullptr) {
            return Error::invalid_arg;
        }
        return comm_.try_submit(ordinal, static_cast<void*>(artifact));
    }

    [[nodiscard]] Status finish(uint64_t final_total_items) noexcept {
        return comm_.finish(final_total_items);
    }

    [[nodiscard]] CommitterDrainResult drain_ready(uint32_t max_items) noexcept {
        return comm_.drain_ready(max_items);
    }

    [[nodiscard]] CommitterReadyAwaiter wait_ready(
        CoroCqDispatcher& resume_disp, CancelToken cancel = {}) noexcept {
        return wait_committer_ready(resume_disp, wait_state_, cancel);
    }

    [[nodiscard]] CancelToken done_token() noexcept {
        return wait_state_.done_token();
    }

    [[nodiscard]] Status close_and_begin_retire() noexcept {
        if (comm_.valid()) {
            const Status cst = comm_.close();
            if (!cst) {
                if (cst.error() == Error::fork_poisoned) {
                    (void)comm_.release();
                }
                return cst;
            }
        }
        return wait_state_.begin_retire();
    }

    [[nodiscard]] bool is_retired() const noexcept {
        return !comm_.valid() && wait_state_.is_retired();
    }

    [[nodiscard]] bool is_done() const noexcept { return wait_state_.is_done(); }
    [[nodiscard]] Status done_status() const noexcept { return wait_state_.done_status(); }
    [[nodiscard]] Expected<CommitterStats, Error> stats() const noexcept { return comm_.stats(); }
    [[nodiscard]] OrderedCommitter& committer() noexcept { return comm_; }
    [[nodiscard]] const OrderedCommitter& committer() const noexcept { return comm_; }
    [[nodiscard]] CommitterReadyWaitState& wait_state() noexcept { return wait_state_; }
    [[nodiscard]] const CommitterReadyWaitState& wait_state() const noexcept { return wait_state_; }
    [[nodiscard]] slc_committer_t native_handle() const noexcept { return comm_.native_handle(); }

private:
    [[nodiscard]] Status start_impl(Engine& eng,
                                    CoroCqDispatcher& ready_disp,
                                    CoroCqDispatcher& done_disp,
                                    const ManualPullConfig& cfg,
                                    OrderedCommitter::nothrow_sink64_fn_t trampoline,
                                    void* trampoline_ctx,
                                    uint64_t ready_tag,
                                    uint64_t done_tag) noexcept {
        if (comm_.valid()) {
            return Error::busy;
        }
        // MC-D8 preflight: validate done_disp before binding ready_disp so invalid done_disp
        // leaves zero half-initialized state.
        detail::CoroCqUsageGuard done_preflight;
        if (!done_preflight.try_acquire(&done_disp)) {
            return Error::engine_closing;
        }
        if (!done_disp.valid()) {
            return Error::invalid_arg;
        }
        done_preflight.release();

        CommitterConfig ccfg{};
        ccfg.total_items = cfg.total_items;
        ccfg.max_reorder_window = cfg.max_reorder_window;
        ccfg.drain_mode = CommitterDrainMode::manual_pull;
        ccfg.flags = cfg.flags;

        const Status bst = wait_state_.bind_config(ccfg, ready_disp, ready_tag);
        if (!bst) {
            return bst;
        }
        auto r = OrderedCommitter::create_ex(
            eng, ccfg, trampoline, &CoroManualPullBridge::destroy_trampoline, trampoline_ctx);
        if (!r) {
            (void)wait_state_.abort_bind_before_create(ccfg);
            return r.error();
        }
        const Status dst = wait_state_.register_done(r->native_handle(), done_disp, done_tag);
        if (!dst) {
            if (dst.error() == Error::fork_poisoned) {
                (void)r->release();
                return dst;
            }
            comm_ = std::move(*r);
            return dst;
        }
        comm_ = std::move(*r);
        return Status::ok();
    }

    template <typename HandoffFn>
    static slc_err_t invoke_handoff(uint64_t ordinal, void* artifact, HandoffFn&& fn) noexcept {
        if (artifact == nullptr) {
            return SLC_ERR_INVALID_ARG;
        }
        handoff_type handoff(static_cast<T*>(artifact));
        const Status st = fn(uint64_t{ordinal}, handoff);
        if (handoff.was_taken()) {
            if (st.has_value()) {
                return SLC_COMMIT_OWNERSHIP_TAKEN;
            }
            ::sluice::cxx::detail::fatal_dtor_error(
                "CoroManualPullBridge::sink_taken_with_error", st.error());
        }
        return st.raw_code();
    }

    template <auto SinkFn>
    static slc_err_t nttp_sink_trampoline(
        uint64_t ordinal, void* artifact, void* sink_ctx) noexcept {
        (void)sink_ctx;
        using Fn = decltype(SinkFn);
        if constexpr (::sluice::cxx::detail::is_nothrow_manual_pull_sink_v<Fn, T, Deleter>) {
            return invoke_handoff(
                ordinal,
                artifact,
                [](uint64_t ord, handoff_type& h) noexcept -> Status {
                    return SinkFn(ord, h);
                });
        } else {
            return invoke_handoff(
                ordinal,
                artifact,
                [](uint64_t ord, handoff_type& h) noexcept -> Status {
                    return SinkFn(ord, h, static_cast<void*>(nullptr));
                });
        }
    }

    template <auto SinkFn, typename Ctx>
    static slc_err_t nttp_ctx_sink_trampoline(
        uint64_t ordinal, void* artifact, void* sink_ctx) noexcept {
        return invoke_handoff(
            ordinal,
            artifact,
            [sink_ctx](uint64_t ord, handoff_type& h) noexcept -> Status {
                return SinkFn(ord, h, static_cast<Ctx*>(sink_ctx));
            });
    }

    template <typename SinkFn>
    static slc_err_t lvalue_sink_trampoline(
        uint64_t ordinal, void* artifact, void* sink_ctx) noexcept {
        auto* fn = static_cast<SinkFn*>(sink_ctx);
        return invoke_handoff(
            ordinal,
            artifact,
            [fn](uint64_t ord, handoff_type& h) noexcept -> Status {
                return (*fn)(ord, h);
            });
    }

    static void destroy_trampoline(void* art) noexcept {
        if (art == nullptr) {
            return;
        }
        if constexpr (std::is_same_v<Deleter, std::default_delete<T>>) {
            delete static_cast<T*>(art);
        } else {
            Deleter d{};
            d(static_cast<T*>(art));
        }
    }

    // Declaration order ensures comm_ is destroyed before wait_state_.
    CommitterReadyWaitState wait_state_{};
    OrderedCommitter        comm_{};
};

// ============================================================================
// 11. Track 3A (v0.8.2): Structured CancelScope, with_cancel, with_group &
//     TimerBackendTraits / sleep_for / with_timeout Preview Hooks (0-ABI)
// ============================================================================

// 11.1 ScopedCancelLink: Immovable RAII guard propagating parent CancelToken -> child CancelSource.
class ScopedCancelLink {
public:
    ScopedCancelLink() noexcept = default;

    ScopedCancelLink(CancelToken parent, CancelSource& child) noexcept
        : parent_(parent), child_(&child) {
        if (parent_.valid()) {
            if (!node_.try_register(parent_, &ScopedCancelLink::on_parent_cancel, this)) {
                (void)child_->request_cancel(parent_.reason());
            }
        }
    }

    ScopedCancelLink(const ScopedCancelLink&) = delete;
    ScopedCancelLink& operator=(const ScopedCancelLink&) = delete;
    ScopedCancelLink(ScopedCancelLink&&) = delete;
    ScopedCancelLink& operator=(ScopedCancelLink&&) = delete;

    ~ScopedCancelLink() noexcept {
        node_.unregister();
    }

    void unlink() noexcept {
        node_.unregister();
    }

private:
    static void on_parent_cancel(void* ctx) noexcept {
        auto* self = static_cast<ScopedCancelLink*>(ctx);
        if (self->child_ != nullptr) {
            (void)self->child_->request_cancel(self->parent_.reason());
        }
    }

    CancelToken        parent_{};
    CancelSource*      child_ = nullptr;
    CancelCallbackNode node_{};
};

static_assert(sizeof(ScopedCancelLink) <= 64u || sizeof(void*) != 8u,
              "ScopedCancelLink must fit within 64B on 64-bit platforms");

// 11.2 CancelScope: Frame-embedded isolated child cancellation scope (zero heap alloc).
// Critical member order: local_src_ is declared BEFORE parent_link_ so ~CancelScope()
// unregisters parent_link_ (synchronizing any concurrent callback) BEFORE ~CancelSource().
class CancelScope {
public:
    explicit CancelScope(CancelToken parent = {}) noexcept
        : parent_(parent) {
        if (parent_.valid()) {
            if (!parent_link_.try_register(parent_, &CancelScope::on_parent_cancel, this)) {
                (void)local_src_.request_cancel(parent_.reason());
            }
        }
    }

    CancelScope(const CancelScope&) = delete;
    CancelScope& operator=(const CancelScope&) = delete;
    CancelScope(CancelScope&&) = delete;
    CancelScope& operator=(CancelScope&&) = delete;

    ~CancelScope() noexcept = default;

    [[nodiscard]] CancelToken token() noexcept { return local_src_.token(); }
    bool request_cancel(Error reason = Error::cancelled) noexcept {
        return local_src_.request_cancel(reason);
    }
    [[nodiscard]] bool is_cancelled() const noexcept { return local_src_.is_cancelled(); }
    [[nodiscard]] Error reason() const noexcept { return local_src_.reason(); }

private:
    static void on_parent_cancel(void* ctx) noexcept {
        auto* self = static_cast<CancelScope*>(ctx);
        (void)self->local_src_.request_cancel(self->parent_.reason());
    }

    CancelSource       local_src_{};
    CancelToken        parent_{};
    CancelCallbackNode parent_link_{};
};

// 11.3 with_cancel: Zero-extra-frame symmetric-transfer cancellation scope awaiter.
template <typename T>
class [[nodiscard]] WithCancelAwaiter : public detail::EnvAwareTag {
    using handle_type = typename Task<T>::handle_type;

public:
    WithCancelAwaiter(CancelToken explicit_cancel, Task<T>&& body) noexcept
        : explicit_cancel_(explicit_cancel),
          body_(std::move(body)) {}

    WithCancelAwaiter(CancelSource& external_src, Task<T>&& body) noexcept
        : external_src_(&external_src),
          body_(std::move(body)) {}

    WithCancelAwaiter(const WithCancelAwaiter&) = delete;
    WithCancelAwaiter& operator=(const WithCancelAwaiter&) = delete;
    WithCancelAwaiter(WithCancelAwaiter&&) = delete;
    WithCancelAwaiter& operator=(WithCancelAwaiter&&) = delete;

    ~WithCancelAwaiter() noexcept {
        if (body_h_ != nullptr) {
            if (body_h_.promise().lifecycle() == detail::kCoroRunning) {
                ::sluice::cxx::detail::fatal_dtor_error("WithCancelAwaiter", Error::busy);
            }
            body_h_.destroy();
            body_h_ = nullptr;
        }
        explicit_link_.unregister();
        parent_env_link_.unregister();
    }

    void bind_parent_env(const CoroEnv* env) noexcept {
        if (env != nullptr) {
            child_env_ = *env;
            parent_env_cancel_ = env->cancel;
        }
    }

    [[nodiscard]] bool await_ready() noexcept {
        if (detail::TaskAccess::alloc_failed(body_)) {
            alloc_failed_ = true;
            return true;
        }
        if (!body_.valid()) {
            invalid_ = true;
            return true;
        }
        return false;
    }

    [[nodiscard]] std::coroutine_handle<> await_suspend(std::coroutine_handle<> caller) noexcept {
        CancelSource* const target_src = (external_src_ != nullptr) ? external_src_ : &local_src_;
        child_env_.cancel = target_src->token();

        if (parent_env_cancel_.valid()) {
            if (!parent_env_link_.try_register(
                    parent_env_cancel_, &WithCancelAwaiter::on_env_cancel, this)) {
                (void)target_src->request_cancel(parent_env_cancel_.reason());
            }
        }
        if (explicit_cancel_.valid()) {
            if (!explicit_link_.try_register(
                    explicit_cancel_, &WithCancelAwaiter::on_explicit_cancel, this)) {
                (void)target_src->request_cancel(explicit_cancel_.reason());
            }
        }

        body_h_ = detail::TaskAccess::release_handle(body_);
        body_h_.promise().set_env(&child_env_);
        body_h_.promise().bind_continuation(caller);
        return body_h_;
    }

    [[nodiscard]] T await_resume() noexcept(
        std::is_void_v<T> || std::is_nothrow_move_constructible_v<T>) {
        if (alloc_failed_) {
            explicit_link_.unregister();
            parent_env_link_.unregister();
            return detail::return_coro_lib_error<T>("with_cancel::oom", Error::no_mem);
        }
        if (invalid_) {
            explicit_link_.unregister();
            parent_env_link_.unregister();
            return detail::return_coro_lib_error<T>("with_cancel::empty", Error::invalid_arg);
        }
        handle_type h = std::exchange(body_h_, {});
        if constexpr (std::is_void_v<T>) {
            h.destroy();
            explicit_link_.unregister();
            parent_env_link_.unregister();
            return;
        } else {
            T val = h.promise().take_result();
            h.destroy();
            explicit_link_.unregister();
            parent_env_link_.unregister();
            return val;
        }
    }

private:
    static void on_env_cancel(void* ctx) noexcept {
        auto* self = static_cast<WithCancelAwaiter*>(ctx);
        CancelSource* const target =
            (self->external_src_ != nullptr) ? self->external_src_ : &self->local_src_;
        (void)target->request_cancel(self->parent_env_cancel_.reason());
    }

    static void on_explicit_cancel(void* ctx) noexcept {
        auto* self = static_cast<WithCancelAwaiter*>(ctx);
        CancelSource* const target =
            (self->external_src_ != nullptr) ? self->external_src_ : &self->local_src_;
        (void)target->request_cancel(self->explicit_cancel_.reason());
    }

    // Declaration order ensures destruction order: body_h_ / body_ -> links -> local_src_.
    CancelSource       local_src_{};
    CancelSource*      external_src_ = nullptr;
    CancelToken        parent_env_cancel_{};
    CancelToken        explicit_cancel_{};
    CancelCallbackNode parent_env_link_{};
    CancelCallbackNode explicit_link_{};
    CoroEnv            child_env_{};
    Task<T>            body_{};
    handle_type        body_h_{};
    bool               alloc_failed_ = false;
    bool               invalid_ = false;
};

template <typename T>
[[nodiscard]] inline WithCancelAwaiter<T> with_cancel(
    CancelToken parent_or_extra,
    Task<T>&& body) noexcept {
    return WithCancelAwaiter<T>(parent_or_extra, std::move(body));
}

template <typename T>
[[nodiscard]] inline WithCancelAwaiter<T> with_cancel(
    CancelSource& external_src,
    Task<T>&& body) noexcept {
    return WithCancelAwaiter<T>(external_src, std::move(body));
}

// 11.4 with_group: Coroutine-safe counterpart to Wave 1 ScopedTaskGroup (zero extra frame).
enum class CoroGroupExitPolicy : uint8_t {
    seal_and_drain   = 0u,
    cancel_on_error  = 1u,
    cancel_and_drain = 2u,
};

template <typename T>
struct WithGroupResult {
    T        value;
    MinError min_error{};
    Status   drain_status = Status::ok();
};

template <>
struct WithGroupResult<void> {
    MinError min_error{};
    Status   drain_status = Status::ok();
};

template <typename T, bool OwnGroup>
class [[nodiscard]] WithGroupAwaiter : public detail::EnvAwareTag {
    using BodyHandle = typename Task<T>::handle_type;
    using StoredResult = std::conditional_t<std::is_void_v<T>, Status, T>;

public:
    WithGroupAwaiter(TaskGroup& grp,
                     CoroCqDispatcher& cq_disp,
                     CoroGroupExitPolicy policy,
                     Task<T>&& body,
                     CancelToken parent_cancel) noexcept
        : group_ref_(grp.ref()),
          parent_cancel_(parent_cancel),
          cq_disp_(&cq_disp),
          policy_(policy),
          body_(std::move(body)) {}

    WithGroupAwaiter(TaskGroup&& grp,
                     CoroCqDispatcher& cq_disp,
                     CoroGroupExitPolicy policy,
                     Task<T>&& body,
                     CancelToken parent_cancel) noexcept
        : owned_group_(std::move(grp)),
          group_ref_(owned_group_.ref()),
          parent_cancel_(parent_cancel),
          cq_disp_(&cq_disp),
          policy_(policy),
          body_(std::move(body)) {}

    WithGroupAwaiter(const WithGroupAwaiter&) = delete;
    WithGroupAwaiter& operator=(const WithGroupAwaiter&) = delete;
    WithGroupAwaiter(WithGroupAwaiter&&) = delete;
    WithGroupAwaiter& operator=(WithGroupAwaiter&&) = delete;

    ~WithGroupAwaiter() noexcept {
        if (in_flight_.load(std::memory_order_acquire) != 0u) {
            ::sluice::cxx::detail::fatal_dtor_error("WithGroupAwaiter", Error::busy);
        }
        env_link_.unregister();
        parent_link_.unregister();
    }

    void bind_parent_env(const CoroEnv* env) noexcept {
        if (env != nullptr) {
            child_env_ = *env;
            parent_env_cancel_ = env->cancel;
        }
    }

    [[nodiscard]] bool await_ready() noexcept {
        if (!group_ref_.valid() || cq_disp_ == nullptr) {
            drain_status_ = Status(Error::invalid_arg);
            has_early_error_ = true;
            return true;
        }
        if (detail::TaskAccess::alloc_failed(body_)) {
            drain_status_ = Status(Error::no_mem);
            has_early_error_ = true;
            return true;
        }
        if (!body_.valid()) {
            drain_status_ = Status(Error::invalid_arg);
            has_early_error_ = true;
            return true;
        }
        if (!cq_usage_.try_acquire(cq_disp_)) {
            drain_status_ = Status(Error::engine_closing);
            has_early_error_ = true;
            return true;
        }
        if (!cq_disp_->valid()) {
            cq_usage_.release();
            drain_status_ = Status(Error::invalid_arg);
            has_early_error_ = true;
            return true;
        }
        return false;
    }

    [[nodiscard]] std::coroutine_handle<> await_suspend(std::coroutine_handle<> caller) noexcept {
        caller_ = caller;
        child_env_.group = group_ref_;
        child_env_.cancel = local_cancel_.token();
        child_env_.cq_disp = cq_disp_;

        if (parent_env_cancel_.valid()) {
            if (!env_link_.try_register(
                    parent_env_cancel_, &WithGroupAwaiter::on_env_cancel, this)) {
                const Error r = parent_env_cancel_.reason();
                (void)local_cancel_.request_cancel(r);
                (void)slc_group_request_cancel(group_ref_.native_handle(), 0u, to_raw(r));
            }
        }
        if (parent_cancel_.valid()) {
            if (!parent_link_.try_register(
                    parent_cancel_, &WithGroupAwaiter::on_parent_cancel, this)) {
                const Error r = parent_cancel_.reason();
                (void)local_cancel_.request_cancel(r);
                (void)slc_group_request_cancel(group_ref_.native_handle(), 0u, to_raw(r));
            }
        }

        BodyHandle child_h = detail::TaskAccess::release_handle(body_);
        child_h.promise().set_env(&child_env_);
        child_h.promise().bind_group_child(
            detail::GroupChildHook{&WithGroupAwaiter::on_body_done, this});
        return child_h;
    }

    [[nodiscard]] WithGroupResult<T> await_resume() noexcept {
        env_link_.unregister();
        parent_link_.unregister();

        if constexpr (OwnGroup) {
            if (owned_group_.valid()) {
                const uint32_t ctx_flags = slc_thread_context_flags();
                constexpr uint32_t kForbidden =
                    SLC_THREAD_CTX_IN_WORKER | SLC_THREAD_CTX_IN_CALLBACK | SLC_THREAD_CTX_IN_TIMER;
                if ((ctx_flags & kForbidden) != 0u) {
                    drain_status_ = Status(Error::would_deadlock);
                } else {
                    const Status close_st = owned_group_.close();
                    if (!close_st && drain_status_.has_value()) {
                        drain_status_ = close_st;
                    }
                }
            }
        }

        if constexpr (std::is_void_v<T>) {
            return WithGroupResult<void>{min_error_, drain_status_};
        } else if (body_result_.constructed()) {
            return WithGroupResult<T>{body_result_.take(), min_error_, drain_status_};
        } else if constexpr (detail::is_sluice_error_expected_v<T>) {
            const Error e = drain_status_.has_value() ? Error::internal : drain_status_.error();
            return WithGroupResult<T>{T(unexpect, e), min_error_, drain_status_};
        } else if constexpr (std::is_default_constructible_v<T>) {
            return WithGroupResult<T>{T{}, min_error_, drain_status_};
        } else {
            ::sluice::cxx::detail::fatal_dtor_error("WithGroupAwaiter::early_error",
                                                    drain_status_.error());
        }
    }

private:
    static void on_env_cancel(void* ctx) noexcept {
        auto* self = static_cast<WithGroupAwaiter*>(ctx);
        const Error r = self->parent_env_cancel_.reason();
        (void)self->local_cancel_.request_cancel(r);
        if (self->group_ref_.valid()) {
            (void)slc_group_request_cancel(self->group_ref_.native_handle(), 0u, to_raw(r));
        }
    }

    static void on_parent_cancel(void* ctx) noexcept {
        auto* self = static_cast<WithGroupAwaiter*>(ctx);
        const Error r = self->parent_cancel_.reason();
        (void)self->local_cancel_.request_cancel(r);
        if (self->group_ref_.valid()) {
            (void)slc_group_request_cancel(self->group_ref_.native_handle(), 0u, to_raw(r));
        }
    }

    static std::coroutine_handle<> on_body_done(void* ctx,
                                                std::coroutine_handle<> self_erased) noexcept {
        auto* self = static_cast<WithGroupAwaiter*>(ctx);
        BodyHandle h = BodyHandle::from_address(self_erased.address());
        bool body_failed = false;
        Error body_err = Error::internal;

        if constexpr (std::is_void_v<T>) {
            h.destroy();
            self->body_result_.emplace(Status::ok());
        } else {
            T local_val = h.promise().take_result();
            h.destroy();
            if constexpr (detail::is_sluice_error_expected_v<T>) {
                if (!local_val.has_value()) {
                    body_failed = true;
                    body_err = local_val.error();
                }
            }
            self->body_result_.emplace(std::move(local_val));
        }

        if (self->policy_ == CoroGroupExitPolicy::cancel_and_drain) {
            (void)slc_group_request_cancel(
                self->group_ref_.native_handle(), 0u, SLC_ERR_CANCELLED);
        } else if (self->policy_ == CoroGroupExitPolicy::cancel_on_error && body_failed) {
            (void)slc_group_report_error(
                self->group_ref_.native_handle(), 0u, to_raw(body_err));
        }

        const slc_err_t seal_rc = slc_group_seal(self->group_ref_.native_handle());
        if (seal_rc != SLC_OK) {
            self->drain_status_ = status_from_raw(seal_rc);
            self->cq_usage_.release();
            return self->caller_;
        }

        self->cq_rec_.owner = self;
        self->cq_rec_.dispatch_fn = &WithGroupAwaiter::on_drained_cq;
        self->in_flight_.store(1u, std::memory_order_release);

        detail::CoroCqUsageGuard reg_guard;
        reg_guard.acquire_additional_unchecked(self->cq_disp_);
        self->cq_disp_->register_cq_record(&self->cq_rec_);

        const slc_err_t notify_rc = slc_group_notify_on_drained(
            self->group_ref_.native_handle(),
            self->cq_disp_->cq_ref().native_handle(),
            self->cq_node_.raw(),
            &self->cq_rec_,
            0u);
        if (notify_rc != SLC_OK) {
            self->cq_disp_->unregister_cq_record(&self->cq_rec_);
            self->in_flight_.store(0u, std::memory_order_release);
            self->drain_status_ = status_from_raw(notify_rc);
            reg_guard.release();
            self->cq_usage_.release();
            return self->caller_;
        }
        return std::noop_coroutine();
    }

    static void on_drained_cq(CoroCqRecord* rec, const slc_cq_event_t* ev) noexcept {
        auto* self = static_cast<detail::OwnedCqRecord<WithGroupAwaiter>*>(rec)->owner;
        assert(ev != nullptr);
        self->drain_status_ = status_from_raw(ev->op_ec);
        const Expected<MinError, Error> me = self->group_ref_.min_error();
        if (me.has_value()) {
            self->min_error_ = *me;
        }
        self->in_flight_.store(0u, std::memory_order_release);
        const std::coroutine_handle<> h = self->caller_;
        self->cq_usage_.release();
        h.resume();
    }

    TaskGroup                                     owned_group_{};
    GroupRef                                      group_ref_{};
    CancelSource                                  local_cancel_{};
    CancelToken                                   parent_cancel_{};
    CancelToken                                   parent_env_cancel_{};
    CancelCallbackNode                            parent_link_{};
    CancelCallbackNode                            env_link_{};
    CoroCqDispatcher*                             cq_disp_ = nullptr;
    detail::CoroCqUsageGuard                      cq_usage_{};
    CqNode                                        cq_node_{};
    detail::OwnedCqRecord<WithGroupAwaiter>       cq_rec_{};
    CoroEnv                                       child_env_{};
    CoroGroupExitPolicy                           policy_ = CoroGroupExitPolicy::seal_and_drain;
    Task<T>                                       body_{};
    std::coroutine_handle<>                       caller_{};
    detail::SlotStorage<StoredResult>             body_result_{};
    MinError                                      min_error_{};
    Status                                        drain_status_ = Status::ok();
    bool                                          has_early_error_ = false;
    std::atomic<uint8_t>                          in_flight_{0u};
};

template <typename T>
[[nodiscard]] inline WithGroupAwaiter<T, false> with_group(
    TaskGroup& grp,
    CoroCqDispatcher& cq_disp,
    CoroGroupExitPolicy policy,
    Task<T>&& body,
    CancelToken parent_cancel = {}) noexcept {
    return WithGroupAwaiter<T, false>(grp, cq_disp, policy, std::move(body), parent_cancel);
}

template <typename T>
[[nodiscard]] inline WithGroupAwaiter<T, true> with_group(
    TaskGroup&& grp,
    CoroCqDispatcher& cq_disp,
    CoroGroupExitPolicy policy,
    Task<T>&& body,
    CancelToken parent_cancel = {}) noexcept {
    return WithGroupAwaiter<T, true>(std::move(grp), cq_disp, policy, std::move(body), parent_cancel);
}

// ============================================================================
// 11.5 TimerBackendTraits / sleep_for / with_timeout Preview Hook (SLUICE_1.7)
// ============================================================================

#if defined(SLC_ABI_VERSION_1_7)
#  define SLUICE_CXX_HAS_V17_TIMER 1
#else
#  define SLUICE_CXX_HAS_V17_TIMER 0
#endif

struct DurationMs {
    uint64_t ms = 0u;

    [[nodiscard]] static constexpr DurationMs from_ms(uint64_t value) noexcept {
        return DurationMs{value};
    }
    [[nodiscard]] static constexpr DurationMs zero() noexcept {
        return DurationMs{0u};
    }
    [[nodiscard]] constexpr bool operator==(const DurationMs& other) const noexcept {
        return ms == other.ms;
    }
    [[nodiscard]] constexpr bool operator!=(const DurationMs& other) const noexcept {
        return ms != other.ms;
    }
};

// Primary customization point for custom/mock/host-loop timers in v0.8.2 and
// native Engine TimerHeap attachment in v0.9.0 (SLUICE_1.7).
template <typename Backend>
struct TimerBackendTraits;

#if SLUICE_CXX_HAS_CONCEPTS
template <typename Backend>
concept TimerBackend = requires(
    Backend& backend,
    uint64_t delay_ms,
    typename TimerBackendTraits<Backend>::storage_type& storage,
    void (*cb)(void*, slc_err_t) noexcept,
    void* ctx,
    typename TimerBackendTraits<Backend>::handle_type& out_h) {
    { TimerBackendTraits<Backend>::arm(backend, delay_ms, storage, cb, ctx, out_h) } noexcept
        -> std::same_as<slc_err_t>;
    { TimerBackendTraits<Backend>::cancel(backend, out_h) } noexcept -> std::same_as<bool>;
};
#endif

namespace detail {

template <typename Backend>
struct TimerBackendHolder {
    Backend* ptr = nullptr;
    constexpr explicit TimerBackendHolder(Backend& b) noexcept : ptr(&b) {}
    constexpr Backend* get() const noexcept { return ptr; }
    [[nodiscard]] constexpr bool valid() const noexcept { return ptr != nullptr; }
};

template <>
struct TimerBackendHolder<EngineRef> {
    EngineRef val{};
    constexpr explicit TimerBackendHolder(EngineRef b) noexcept : val(b) {}
    constexpr EngineRef* get() noexcept { return &val; }
    [[nodiscard]] constexpr bool valid() const noexcept { return val.valid(); }
};

} // namespace detail

template <typename Backend, typename ResumeTarget>
class [[nodiscard]] SleepAwaiter : public detail::EnvAwareTag {
    static constexpr bool kIsCq = std::is_same_v<ResumeTarget, CoroCqDispatcher*>;
    static constexpr bool kIsEngine = std::is_same_v<ResumeTarget, EngineScheduler>;
    static_assert(kIsCq || kIsEngine,
                  "SleepAwaiter requires EngineScheduler or CoroCqDispatcher* resume target "
                  "(synchronous inline resume inside CancelSource::request_cancel is unsafe)");
    static constexpr int32_t kResultUnset = 1;

    using StorageT = typename TimerBackendTraits<Backend>::storage_type;
    using HandleT  = typename TimerBackendTraits<Backend>::handle_type;
    using BackendParamT = std::conditional_t<std::is_same_v<Backend, EngineRef>, EngineRef, Backend&>;
    static_assert(alignof(StorageT) <= kMaxFrameAlignment,
                  "TimerBackendTraits::storage_type alignment exceeds kMaxFrameAlignment (64B)");

public:
    SleepAwaiter(BackendParamT backend,
                 uint64_t delay_ms,
                 ResumeTarget resume_target,
                 CancelToken cancel) noexcept
        : backend_(backend),
          delay_ms_(delay_ms),
          resume_target_(resume_target),
          cancel_(cancel) {}

    SleepAwaiter(const SleepAwaiter&) = delete;
    SleepAwaiter& operator=(const SleepAwaiter&) = delete;
    SleepAwaiter(SleepAwaiter&&) = delete;
    SleepAwaiter& operator=(SleepAwaiter&&) = delete;

    ~SleepAwaiter() noexcept {
        if (state_refs_.load(std::memory_order_acquire) != 0u) {
            ::sluice::cxx::detail::fatal_dtor_error("SleepAwaiter", Error::busy);
        }
        cancel_reg_.unregister();
    }

    void bind_parent_env(const CoroEnv* env) noexcept {
        if (env != nullptr && !cancel_.valid()) {
            cancel_ = env->cancel;
        }
    }

    [[nodiscard]] bool await_ready() noexcept {
        if (!backend_.valid()) {
            result_ec_.store(SLC_ERR_INVALID_ARG, std::memory_order_release);
            return true;
        }
        if (cancel_.valid() && cancel_.is_cancelled()) {
            result_ec_.store(to_raw(cancel_.reason()), std::memory_order_release);
            return true;
        }
        if (delay_ms_ == 0u) {
            result_ec_.store(SLC_OK, std::memory_order_release);
            return true;
        }
        return false;
    }

    [[nodiscard]] bool await_suspend(std::coroutine_handle<> caller) noexcept {
        caller_ = caller;

        if constexpr (kIsCq) {
            if (!parent_cq_usage_.try_acquire(resume_target_)) {
                result_ec_.store(SLC_ERR_ENGINE_CLOSING, std::memory_order_release);
                return false;
            }
            if (resume_target_ == nullptr || !resume_target_->valid()) {
                parent_cq_usage_.release();
                result_ec_.store(SLC_ERR_INVALID_ARG, std::memory_order_release);
                return false;
            }
        } else if constexpr (kIsEngine) {
            if (!resume_target_.valid()) {
                result_ec_.store(SLC_ERR_INVALID_ARG, std::memory_order_release);
                return false;
            }
            auto g = TrackedOpGuard::begin(resume_target_.engine);
            if (!g) {
                result_ec_.store(to_raw(g.error()), std::memory_order_release);
                return false;
            }
            parent_tracked_ = std::move(*g);
        }

        if (cancel_.valid()) {
            if (!cancel_reg_.try_register(cancel_, &SleepAwaiter::on_cancel_trampoline, this)) {
                result_ec_.store(to_raw(cancel_.reason()), std::memory_order_release);
                release_parent_guard();
                return false;
            }
        }

        if (cancel_requested_.load(std::memory_order_seq_cst) != 0u) {
            cancel_reg_.unregister();
            try_set_result(to_raw(cancel_.reason()));
            release_parent_guard();
            return false;
        }

        state_refs_.store(2u, std::memory_order_release);
        const slc_err_t arm_rc = TimerBackendTraits<Backend>::arm(
            *backend_.get(), delay_ms_, storage_, &SleepAwaiter::on_timer_cb, this, handle_);
        if (arm_rc != SLC_OK) {
            state_refs_.store(0u, std::memory_order_release);
            cancel_reg_.unregister();
            try_set_result(arm_rc);
            release_parent_guard();
            return false;
        }

        arm_done_.store(1u, std::memory_order_seq_cst);
        if (cancel_requested_.load(std::memory_order_seq_cst) != 0u) {
            cancel_timer_once();
        }

        const uint32_t prev = state_refs_.fetch_sub(1u, std::memory_order_acq_rel);
        if (prev == 1u) {
            cancel_reg_.unregister();
            release_parent_guard();
            return false;
        }
        return true;
    }

    [[nodiscard]] Status await_resume() noexcept {
        cancel_reg_.unregister();
        const int32_t ec = result_ec_.load(std::memory_order_acquire);
        return status_from_raw(ec == kResultUnset ? SLC_OK : static_cast<slc_err_t>(ec));
    }

private:
    void try_set_result(int32_t ec) noexcept {
        int32_t expected = kResultUnset;
        (void)result_ec_.compare_exchange_strong(
            expected, ec, std::memory_order_acq_rel, std::memory_order_acquire);
    }

    void release_parent_guard() noexcept {
        if constexpr (kIsCq) {
            parent_cq_usage_.release();
        } else if constexpr (kIsEngine) {
            (void)parent_tracked_.end();
        }
    }

    static void parent_resume_cq_dispatch(CoroCqRecord* rec,
                                          const slc_cq_event_t* /*ev*/) noexcept {
        if constexpr (kIsCq) {
            auto* self = static_cast<detail::OwnedCqRecord<SleepAwaiter>*>(rec)->owner;
            const std::coroutine_handle<> h = self->caller_;
            self->parent_cq_usage_.release();
            h.resume();
        } else {
            (void)rec;
        }
    }

    void release_timer_ref() noexcept {
        const uint32_t prev = state_refs_.fetch_sub(1u, std::memory_order_acq_rel);
        if (prev != 1u) {
            return;
        }
        if constexpr (kIsCq) {
            parent_resume_rec_.owner = this;
            parent_resume_rec_.dispatch_fn = &SleepAwaiter::parent_resume_cq_dispatch;
            resume_target_->enqueue_deferred(&parent_resume_rec_);
        } else if constexpr (kIsEngine) {
            const slc_engine_t eng = parent_tracked_.release();
            const slc_priority_t raw_prio = to_raw_priority(
                resume_target_.priority,
                resume_target_.flags | PriorityFlags::completion_drain | PriorityFlags::scoped_slot);
            const slc_lane_class_t raw_cls =
                static_cast<slc_lane_class_t>(resume_target_.lane_class);
            const slc_err_t post_rc = slc_engine_post_node(
                eng, parent_resume_node_.raw(), raw_prio, raw_cls,
                &detail::resume_coro_trampoline, caller_.address(), nullptr);
            (void)slc_engine_track_op_end(eng);
            if (post_rc != SLC_OK && post_rc != SLC_ERR_FORK_POISONED) {
                ::sluice::cxx::detail::fatal_dtor_error(
                    "coro::sleep_for_resume", from_raw_error(post_rc));
            }
        }
    }

    void cancel_timer_once() noexcept {
        if (cancel_claimed_.exchange(1u, std::memory_order_acq_rel) == 0u) {
            if (TimerBackendTraits<Backend>::cancel(*backend_.get(), handle_)) {
                try_set_result(to_raw(cancel_.valid() ? cancel_.reason() : Error::cancelled));
                release_timer_ref();
            }
        }
    }

    static void on_cancel_trampoline(void* ctx) noexcept {
        auto* self = static_cast<SleepAwaiter*>(ctx);
        self->cancel_requested_.store(1u, std::memory_order_seq_cst);
        if (self->arm_done_.load(std::memory_order_seq_cst) != 0u) {
            self->cancel_timer_once();
        }
    }

    static void on_timer_cb(void* ctx, slc_err_t ec) noexcept {
        auto* self = static_cast<SleepAwaiter*>(ctx);
        self->try_set_result(static_cast<int32_t>(ec));
        self->release_timer_ref();
    }

    detail::TimerBackendHolder<Backend>   backend_;
    uint64_t                              delay_ms_ = 0u;
    ResumeTarget                          resume_target_{};
    CancelToken                           cancel_{};
    StorageT                              storage_{};
    HandleT                               handle_{};
    CancelCallbackNode                    cancel_reg_{};
    TaskNode                              parent_resume_node_{};
    detail::OwnedCqRecord<SleepAwaiter>   parent_resume_rec_{};
    TrackedOpGuard                        parent_tracked_{};
    detail::CoroCqUsageGuard              parent_cq_usage_{};
    std::coroutine_handle<>               caller_{};
    std::atomic<int32_t>                  result_ec_{kResultUnset};
    std::atomic<uint8_t>                  cancel_requested_{0u};
    std::atomic<uint8_t>                  arm_done_{0u};
    std::atomic<uint8_t>                  cancel_claimed_{0u};
    std::atomic<uint32_t>                 state_refs_{0u};
};

template <typename Backend>
#if SLUICE_CXX_HAS_CONCEPTS
    requires TimerBackend<Backend>
#endif
[[nodiscard]] inline SleepAwaiter<Backend, EngineScheduler> sleep_for(
    Backend& backend,
    uint64_t delay_ms,
    EngineScheduler resume_sched,
    CancelToken cancel = {}) noexcept {
    return SleepAwaiter<Backend, EngineScheduler>(backend, delay_ms, resume_sched, cancel);
}

template <typename Backend>
#if SLUICE_CXX_HAS_CONCEPTS
    requires TimerBackend<Backend>
#endif
[[nodiscard]] inline SleepAwaiter<Backend, EngineScheduler> sleep_for(
    Backend& backend,
    DurationMs delay,
    EngineScheduler resume_sched,
    CancelToken cancel = {}) noexcept {
    return sleep_for(backend, delay.ms, resume_sched, cancel);
}

template <typename Backend>
#if SLUICE_CXX_HAS_CONCEPTS
    requires TimerBackend<Backend>
#endif
[[nodiscard]] inline SleepAwaiter<Backend, CoroCqDispatcher*> sleep_for(
    Backend& backend,
    uint64_t delay_ms,
    CoroCqDispatcher& resume_cq_disp,
    CancelToken cancel = {}) noexcept {
    return SleepAwaiter<Backend, CoroCqDispatcher*>(backend, delay_ms, &resume_cq_disp, cancel);
}

template <typename Backend>
#if SLUICE_CXX_HAS_CONCEPTS
    requires TimerBackend<Backend>
#endif
[[nodiscard]] inline SleepAwaiter<Backend, CoroCqDispatcher*> sleep_for(
    Backend& backend,
    DurationMs delay,
    CoroCqDispatcher& resume_cq_disp,
    CancelToken cancel = {}) noexcept {
    return sleep_for(backend, delay.ms, resume_cq_disp, cancel);
}

// 11.6 WithTimeoutAwaiter & with_timeout: Structured race between Task<T> and Backend timer.
template <typename Backend, typename ResumeTarget, typename T>
class [[nodiscard]] WithTimeoutAwaiter : public detail::EnvAwareTag {
    static constexpr bool kIsCq = std::is_same_v<ResumeTarget, CoroCqDispatcher*>;
    using StorageT = typename TimerBackendTraits<Backend>::storage_type;
    using HandleT  = typename TimerBackendTraits<Backend>::handle_type;
    using BackendParamT = std::conditional_t<std::is_same_v<Backend, EngineRef>, EngineRef, Backend&>;
    static_assert(alignof(StorageT) <= kMaxFrameAlignment,
                  "TimerBackendTraits::storage_type alignment exceeds kMaxFrameAlignment (64B)");

public:
    WithTimeoutAwaiter(BackendParamT backend,
                       uint64_t delay_ms,
                       ResumeTarget resume_target,
                       EngineScheduler launch_sched,
                       Task<T>&& task,
                       CancelToken parent_cancel) noexcept
        : backend_(backend),
          delay_ms_(delay_ms),
          resume_target_(resume_target),
          launch_sched_(launch_sched),
          parent_cancel_(parent_cancel),
          task_(std::move(task)) {}

    WithTimeoutAwaiter(const WithTimeoutAwaiter&) = delete;
    WithTimeoutAwaiter& operator=(const WithTimeoutAwaiter&) = delete;
    WithTimeoutAwaiter(WithTimeoutAwaiter&&) = delete;
    WithTimeoutAwaiter& operator=(WithTimeoutAwaiter&&) = delete;

    ~WithTimeoutAwaiter() noexcept {
        if (remaining_.load(std::memory_order_acquire) != 0u) {
            ::sluice::cxx::detail::fatal_dtor_error("WithTimeoutAwaiter", Error::busy);
        }
        env_cancel_reg_.unregister();
        parent_cancel_reg_.unregister();
    }

    void bind_parent_env(const CoroEnv* env) noexcept {
        if (env != nullptr) {
            child_env_ = *env;
            parent_env_cancel_ = env->cancel;
        }
    }

    [[nodiscard]] bool await_ready() noexcept {
        if (!backend_.valid()) {
            abort_task(Error::invalid_arg);
            return true;
        }
        if (detail::TaskAccess::alloc_failed(task_)) {
            abort_task(Error::no_mem);
            return true;
        }
        if (!task_.valid()) {
            abort_task(Error::invalid_arg);
            return true;
        }
        if (parent_cancel_.valid() && parent_cancel_.is_cancelled()) {
            abort_task(parent_cancel_.reason());
            return true;
        }
        if (parent_env_cancel_.valid() && parent_env_cancel_.is_cancelled()) {
            abort_task(parent_env_cancel_.reason());
            return true;
        }
        if (delay_ms_ == 0u) {
            abort_task(Error::timeout);
            return true;
        }
        return false;
    }

    [[nodiscard]] bool await_suspend(std::coroutine_handle<> caller) noexcept {
        caller_ = caller;

        if constexpr (kIsCq) {
            if (!parent_cq_usage_.try_acquire(resume_target_)) {
                abort_task(Error::engine_closing);
                return false;
            }
            if (resume_target_ == nullptr || !resume_target_->valid() || !launch_sched_.valid()) {
                parent_cq_usage_.release();
                abort_task(Error::invalid_arg);
                return false;
            }
        } else {
            if (!launch_sched_.valid()) {
                abort_task(Error::invalid_arg);
                return false;
            }
            auto g = TrackedOpGuard::begin(launch_sched_.engine);
            if (!g) {
                abort_task(g.error());
                return false;
            }
            parent_tracked_ = std::move(*g);
        }

        if (parent_env_cancel_.valid()) {
            if (!env_cancel_reg_.try_register(
                    parent_env_cancel_, &WithTimeoutAwaiter::on_env_cancel, this)) {
                (void)local_cancel_.request_cancel(parent_env_cancel_.reason());
            }
        }
        if (parent_cancel_.valid()) {
            if (!parent_cancel_reg_.try_register(
                    parent_cancel_, &WithTimeoutAwaiter::on_parent_cancel, this)) {
                (void)local_cancel_.request_cancel(parent_cancel_.reason());
            }
        }

        // Initiator ref (1) + timer ref (1) before arming so callback can never hit 0 early.
        remaining_.store(2u, std::memory_order_release);
        const slc_err_t arm_rc = TimerBackendTraits<Backend>::arm(
            *backend_.get(), delay_ms_, timer_storage_, &WithTimeoutAwaiter::on_timer_cb,
            this, timer_handle_);
        if (arm_rc != SLC_OK) {
            remaining_.store(0u, std::memory_order_release);
            env_cancel_reg_.unregister();
            parent_cancel_reg_.unregister();
            release_parent_guard();
            abort_task(from_raw_error(arm_rc));
            return false;
        }

        auto child_h = detail::TaskAccess::release_handle(task_);
        child_env_.group = GroupRef{};
        child_env_.ordinal = 0u;
        child_env_.cancel = local_cancel_.token();
        if constexpr (kIsCq) {
            child_env_.cq_disp = resume_target_;
        }
        child_env_.engine_sched = &launch_sched_;
        child_h.promise().set_env(&child_env_);
        child_h.promise().bind_group_child(
            detail::GroupChildHook{&WithTimeoutAwaiter::child_finish_fn, this});

        remaining_.fetch_add(1u, std::memory_order_acq_rel);
        const slc_priority_t raw_prio = to_raw_priority(
            launch_sched_.priority,
            launch_sched_.flags | PriorityFlags::scoped_slot);
        const slc_lane_class_t raw_cls =
            static_cast<slc_lane_class_t>(launch_sched_.lane_class);
        const slc_err_t post_rc = slc_engine_post_node(
            launch_sched_.engine,
            child_launch_node_.raw(),
            raw_prio,
            raw_cls,
            &detail::resume_coro_trampoline,
            child_h.address(),
            nullptr);
        if (post_rc < 0) {
            child_h.destroy();
            const Error err = from_raw_error(post_rc);
            result_.emplace(unexpect, err);
            child_done_.store(1u, std::memory_order_release);
            cancel_timer_once();
            (void)release_unit_and_maybe_resume_parent();
        }

        const uint32_t prev = remaining_.fetch_sub(1u, std::memory_order_acq_rel);
        if (prev == 1u) {
            env_cancel_reg_.unregister();
            parent_cancel_reg_.unregister();
            release_parent_guard();
            return false;
        }
        return true;
    }

    [[nodiscard]] WhenAllSlotResult<T> await_resume() noexcept {
        env_cancel_reg_.unregister();
        parent_cancel_reg_.unregister();
        if (result_.constructed()) {
            return result_.take();
        }
        return WhenAllSlotResult<T>(unexpect, Error::internal);
    }

private:
    void abort_task(Error err) noexcept {
        if (auto h = detail::TaskAccess::release_handle(task_)) {
            h.destroy();
        }
        result_.emplace(unexpect, err);
    }

    void release_parent_guard() noexcept {
        if constexpr (kIsCq) {
            parent_cq_usage_.release();
        } else {
            (void)parent_tracked_.end();
        }
    }

    static void on_env_cancel(void* ctx) noexcept {
        auto* self = static_cast<WithTimeoutAwaiter*>(ctx);
        (void)self->local_cancel_.request_cancel(self->parent_env_cancel_.reason());
    }

    static void on_parent_cancel(void* ctx) noexcept {
        auto* self = static_cast<WithTimeoutAwaiter*>(ctx);
        (void)self->local_cancel_.request_cancel(self->parent_cancel_.reason());
    }

    static void parent_resume_cq_dispatch(CoroCqRecord* rec,
                                          const slc_cq_event_t* /*ev*/) noexcept {
        if constexpr (kIsCq) {
            auto* self = static_cast<detail::OwnedCqRecord<WithTimeoutAwaiter>*>(rec)->owner;
            const std::coroutine_handle<> h = self->caller_;
            self->parent_cq_usage_.release();
            h.resume();
        } else {
            (void)rec;
        }
    }

    uint32_t release_unit_and_maybe_resume_parent() noexcept {
        const uint32_t prev = remaining_.fetch_sub(1u, std::memory_order_acq_rel);
        if (prev != 1u) {
            return prev;
        }
        if constexpr (kIsCq) {
            parent_resume_rec_.owner = this;
            parent_resume_rec_.dispatch_fn = &WithTimeoutAwaiter::parent_resume_cq_dispatch;
            resume_target_->enqueue_deferred(&parent_resume_rec_);
        } else {
            const slc_engine_t eng = parent_tracked_.release();
            const slc_priority_t raw_prio = to_raw_priority(
                launch_sched_.priority,
                launch_sched_.flags | PriorityFlags::completion_drain | PriorityFlags::scoped_slot);
            const slc_lane_class_t raw_cls =
                static_cast<slc_lane_class_t>(launch_sched_.lane_class);
            const slc_err_t post_rc = slc_engine_post_node(
                eng, parent_resume_node_.raw(), raw_prio, raw_cls,
                &detail::resume_coro_trampoline, caller_.address(), nullptr);
            (void)slc_engine_track_op_end(eng);
            if (post_rc != SLC_OK && post_rc != SLC_ERR_FORK_POISONED) {
                ::sluice::cxx::detail::fatal_dtor_error(
                    "coro::with_timeout_resume", from_raw_error(post_rc));
            }
        }
        return prev;
    }

    void cancel_timer_once() noexcept {
        if (timer_cancel_claimed_.exchange(1u, std::memory_order_acq_rel) == 0u) {
            if (TimerBackendTraits<Backend>::cancel(*backend_.get(), timer_handle_)) {
                (void)release_unit_and_maybe_resume_parent();
            }
        }
    }

    static void on_timer_cb(void* ctx, slc_err_t /*ec*/) noexcept {
        auto* self = static_cast<WithTimeoutAwaiter*>(ctx);
        if (self->child_done_.load(std::memory_order_acquire) == 0u) {
            self->timed_out_.store(1u, std::memory_order_release);
            (void)self->local_cancel_.request_cancel(Error::timeout);
        }
        (void)self->release_unit_and_maybe_resume_parent();
    }

    static std::coroutine_handle<> child_finish_fn(void* ctx,
                                                   std::coroutine_handle<> self_erased) noexcept {
        using HandleType = typename Task<T>::handle_type;
        auto* self = static_cast<WithTimeoutAwaiter*>(ctx);
        HandleType h = HandleType::from_address(self_erased.address());

        if constexpr (std::is_void_v<T>) {
            h.destroy();
            self->result_.emplace(Status::ok());
        } else if constexpr (detail::is_sluice_error_expected_v<T>) {
            T local_res = h.promise().take_result();
            h.destroy();
            if (local_res.has_value()) {
                self->result_.emplace(std::move(local_res));
            } else {
                const Error err = local_res.error();
                const Error mapped =
                    (err == Error::cancelled && self->timed_out_.load(std::memory_order_acquire) != 0u)
                        ? Error::timeout
                        : err;
                self->result_.emplace(unexpect, mapped);
            }
        } else {
            T local_val = h.promise().take_result();
            h.destroy();
            self->result_.emplace(WhenAllSlotResult<T>(in_place, std::move(local_val)));
        }

        self->child_done_.store(1u, std::memory_order_release);
        self->cancel_timer_once();
        (void)self->release_unit_and_maybe_resume_parent();
        return std::noop_coroutine();
    }

    detail::TimerBackendHolder<Backend>         backend_;
    uint64_t                                    delay_ms_ = 0u;
    ResumeTarget                                resume_target_{};
    EngineScheduler                             launch_sched_{};
    CancelToken                                 parent_cancel_{};
    CancelToken                                 parent_env_cancel_{};
    Task<T>                                     task_{};
    detail::SlotStorage<WhenAllSlotResult<T>>   result_{};
    StorageT                                    timer_storage_{};
    HandleT                                     timer_handle_{};
    CoroEnv                                     child_env_{};
    CancelSource                                local_cancel_{};
    CancelCallbackNode                          env_cancel_reg_{};
    CancelCallbackNode                          parent_cancel_reg_{};
    TaskNode                                    child_launch_node_{};
    TaskNode                                    parent_resume_node_{};
    detail::OwnedCqRecord<WithTimeoutAwaiter>   parent_resume_rec_{};
    TrackedOpGuard                              parent_tracked_{};
    detail::CoroCqUsageGuard                    parent_cq_usage_{};
    std::coroutine_handle<>                     caller_{};
    std::atomic<uint8_t>                        child_done_{0u};
    std::atomic<uint8_t>                        timed_out_{0u};
    std::atomic<uint8_t>                        timer_cancel_claimed_{0u};
    std::atomic<uint32_t>                       remaining_{0u};
};

template <typename Backend, typename T>
#if SLUICE_CXX_HAS_CONCEPTS
    requires (TimerBackend<Backend> && RaceableTaskValue<T>)
#endif
[[nodiscard]] inline WithTimeoutAwaiter<Backend, EngineScheduler, T> with_timeout(
    Backend& backend,
    uint64_t delay_ms,
    EngineScheduler sched,
    Task<T>&& task,
    CancelToken parent_cancel = {}) noexcept {
    return WithTimeoutAwaiter<Backend, EngineScheduler, T>(
        backend, delay_ms, sched, sched, std::move(task), parent_cancel);
}

template <typename Backend, typename T>
#if SLUICE_CXX_HAS_CONCEPTS
    requires (TimerBackend<Backend> && RaceableTaskValue<T>)
#endif
[[nodiscard]] inline WithTimeoutAwaiter<Backend, EngineScheduler, T> with_timeout(
    Backend& backend,
    DurationMs delay,
    EngineScheduler sched,
    Task<T>&& task,
    CancelToken parent_cancel = {}) noexcept {
    return with_timeout(backend, delay.ms, sched, std::move(task), parent_cancel);
}

template <typename Backend, typename T>
#if SLUICE_CXX_HAS_CONCEPTS
    requires (TimerBackend<Backend> && RaceableTaskValue<T>)
#endif
[[nodiscard]] inline WithTimeoutAwaiter<Backend, CoroCqDispatcher*, T> with_timeout(
    Backend& backend,
    uint64_t delay_ms,
    CoroCqDispatcher& resume_cq_disp,
    EngineScheduler launch_sched,
    Task<T>&& task,
    CancelToken parent_cancel = {}) noexcept {
    return WithTimeoutAwaiter<Backend, CoroCqDispatcher*, T>(
        backend, delay_ms, &resume_cq_disp, launch_sched, std::move(task), parent_cancel);
}

template <typename Backend, typename T>
#if SLUICE_CXX_HAS_CONCEPTS
    requires (TimerBackend<Backend> && RaceableTaskValue<T>)
#endif
[[nodiscard]] inline WithTimeoutAwaiter<Backend, CoroCqDispatcher*, T> with_timeout(
    Backend& backend,
    DurationMs delay,
    CoroCqDispatcher& resume_cq_disp,
    EngineScheduler launch_sched,
    Task<T>&& task,
    CancelToken parent_cancel = {}) noexcept {
    return with_timeout(
        backend, delay.ms, resume_cq_disp, launch_sched, std::move(task), parent_cancel);
}

#if SLUICE_CXX_HAS_V17_TIMER

// ============================================================================
// 11.7 Native SLUICE_1.7 TimerBackendTraits Specializations & Ergonomic Overloads
// ============================================================================

namespace detail {

struct EngineTimerOpStorage {
    OpStorage op_storage{};
    void (*cb)(void*, slc_err_t) noexcept = nullptr;
    void* ctx = nullptr;

    static void fire_trampoline(void* user_ctx, slc_err_t ec, uint64_t /*user_tag*/) noexcept {
        auto* self = static_cast<EngineTimerOpStorage*>(user_ctx);
        if (self == nullptr) {
            return;
        }
        const auto fn = self->cb;
        void* const c = self->ctx;
        if (fn != nullptr) {
            fn(c, ec);
        }
    }
};

static_assert(alignof(EngineTimerOpStorage) <= kMaxFrameAlignment,
              "EngineTimerOpStorage alignment exceeds kMaxFrameAlignment (64B)");

inline slc_err_t engine_timer_arm_impl(slc_engine_t eng,
                                       uint64_t delay_ms,
                                       EngineTimerOpStorage& storage,
                                       void (*cb)(void*, slc_err_t) noexcept,
                                       void* ctx,
                                       OpHandle& out_h) noexcept {
    out_h = OpHandle{};
    if (eng == nullptr || cb == nullptr) {
        return SLC_ERR_INVALID_ARG;
    }
    storage.cb = cb;
    storage.ctx = ctx;
    slc_op_t raw_op = nullptr;
    const slc_err_t rc = slc_timer_arm_op(
        eng,
        delay_ms,
        SLC_TIMER_ARM_RELATIVE_MS,
        nullptr,
        storage.op_storage.raw(),
        &EngineTimerOpStorage::fire_trampoline,
        &storage,
        &raw_op);
    if (rc == SLC_PENDING) {
        out_h = OpHandle::from_native(raw_op);
        return SLC_OK;
    }
    storage.cb = nullptr;
    storage.ctx = nullptr;
    return rc;
}

inline bool engine_timer_cancel_impl(OpHandle h) noexcept {
    if (h.valid()) {
        (void)h.cancel();
    }
    // slc_op_cancel always delivers the callback (SLC_ERR_CANCELLED or race-winning SLC_OK).
    // Returning false instructs SleepAwaiter/WithTimeoutAwaiter to drop the timer ref in on_timer_cb.
    return false;
}

} // namespace detail

template <>
struct TimerBackendTraits<Engine> {
    using storage_type = detail::EngineTimerOpStorage;
    using handle_type  = OpHandle;

    static slc_err_t arm(Engine& eng,
                         uint64_t delay_ms,
                         storage_type& storage,
                         void (*cb)(void*, slc_err_t) noexcept,
                         void* ctx,
                         handle_type& out_h) noexcept {
        return detail::engine_timer_arm_impl(
            eng.native_handle(), delay_ms, storage, cb, ctx, out_h);
    }

    static bool cancel(Engine& /*eng*/, handle_type h) noexcept {
        return detail::engine_timer_cancel_impl(h);
    }
};

template <>
struct TimerBackendTraits<EngineRef> {
    using storage_type = detail::EngineTimerOpStorage;
    using handle_type  = OpHandle;

    static slc_err_t arm(EngineRef eng,
                         uint64_t delay_ms,
                         storage_type& storage,
                         void (*cb)(void*, slc_err_t) noexcept,
                         void* ctx,
                         handle_type& out_h) noexcept {
        return detail::engine_timer_arm_impl(
            eng.native_handle(), delay_ms, storage, cb, ctx, out_h);
    }

    static bool cancel(EngineRef /*eng*/, handle_type h) noexcept {
        return detail::engine_timer_cancel_impl(h);
    }
};

template <>
struct TimerBackendTraits<Timer> {
    using storage_type = ::sluice::cxx::detail::TimerCoroDispatchSlot;
    using handle_type  = uint8_t;

    static slc_err_t arm(Timer& timer,
                         uint64_t delay_ms,
                         storage_type& storage,
                         void (*cb)(void*, slc_err_t) noexcept,
                         void* ctx,
                         handle_type& out_h) noexcept {
        out_h = 0u;
        if (!timer.valid() || timer.mode() != TimerMode::coro || cb == nullptr) {
            return SLC_ERR_INVALID_ARG;
        }
        storage.cb = cb;
        storage.ctx = ctx;
        const slc_err_t rc = slc_timer_arm_after_ms(
            timer.native_handle(), delay_ms, &storage, 0u);
        if (rc == SLC_OK) {
            out_h = 1u;
            return SLC_OK;
        }
        storage.cb = nullptr;
        storage.ctx = nullptr;
        return rc;
    }

    static bool cancel(Timer& timer, handle_type h) noexcept {
        if (h == 0u || !timer.valid()) {
            return false;
        }
        bool was_armed = false;
        const slc_err_t rc = slc_timer_cancel(timer.native_handle(), &was_armed);
        // TimerCore::cancel suppresses callback iff rc == SLC_OK && was_armed == true.
        return (rc == SLC_OK) && was_armed;
    }
};

// Ergonomic native SLUICE_1.7 sleep_for overloads (zero heap allocation, never resume on slc-timer)
[[nodiscard]] inline SleepAwaiter<EngineRef, EngineScheduler> sleep_for(
    EngineScheduler resume_sched,
    uint64_t delay_ms,
    CancelToken cancel = {}) noexcept {
    return SleepAwaiter<EngineRef, EngineScheduler>(
        EngineRef::from_native(resume_sched.engine), delay_ms, resume_sched, cancel);
}

[[nodiscard]] inline SleepAwaiter<EngineRef, EngineScheduler> sleep_for(
    EngineScheduler resume_sched,
    DurationMs delay,
    CancelToken cancel = {}) noexcept {
    return sleep_for(resume_sched, delay.ms, cancel);
}

[[nodiscard]] inline SleepAwaiter<Engine, CoroCqDispatcher*> sleep_for(
    CoroCqDispatcher& resume_cq_disp,
    Engine& engine,
    uint64_t delay_ms,
    CancelToken cancel = {}) noexcept {
    return SleepAwaiter<Engine, CoroCqDispatcher*>(
        engine, delay_ms, &resume_cq_disp, cancel);
}

[[nodiscard]] inline SleepAwaiter<Engine, CoroCqDispatcher*> sleep_for(
    CoroCqDispatcher& resume_cq_disp,
    Engine& engine,
    DurationMs delay,
    CancelToken cancel = {}) noexcept {
    return sleep_for(resume_cq_disp, engine, delay.ms, cancel);
}

[[nodiscard]] inline SleepAwaiter<EngineRef, CoroCqDispatcher*> sleep_for(
    CoroCqDispatcher& resume_cq_disp,
    EngineRef engine,
    uint64_t delay_ms,
    CancelToken cancel = {}) noexcept {
    return SleepAwaiter<EngineRef, CoroCqDispatcher*>(
        engine, delay_ms, &resume_cq_disp, cancel);
}

[[nodiscard]] inline SleepAwaiter<EngineRef, CoroCqDispatcher*> sleep_for(
    CoroCqDispatcher& resume_cq_disp,
    EngineRef engine,
    DurationMs delay,
    CancelToken cancel = {}) noexcept {
    return sleep_for(resume_cq_disp, engine, delay.ms, cancel);
}

// Ergonomic native SLUICE_1.7 with_timeout overloads (using Engine's slc_timer_arm_op directly)
template <typename T>
#if SLUICE_CXX_HAS_CONCEPTS
    requires RaceableTaskValue<T>
#endif
[[nodiscard]] inline WithTimeoutAwaiter<EngineRef, EngineScheduler, T> with_timeout(
    EngineScheduler sched,
    uint64_t delay_ms,
    Task<T>&& task,
    CancelToken parent_cancel = {}) noexcept {
    return WithTimeoutAwaiter<EngineRef, EngineScheduler, T>(
        EngineRef::from_native(sched.engine), delay_ms, sched, sched, std::move(task), parent_cancel);
}

template <typename T>
#if SLUICE_CXX_HAS_CONCEPTS
    requires RaceableTaskValue<T>
#endif
[[nodiscard]] inline WithTimeoutAwaiter<EngineRef, EngineScheduler, T> with_timeout(
    EngineScheduler sched,
    DurationMs delay,
    Task<T>&& task,
    CancelToken parent_cancel = {}) noexcept {
    return with_timeout(sched, delay.ms, std::move(task), parent_cancel);
}

template <typename T>
#if SLUICE_CXX_HAS_CONCEPTS
    requires RaceableTaskValue<T>
#endif
[[nodiscard]] inline WithTimeoutAwaiter<EngineRef, CoroCqDispatcher*, T> with_timeout(
    CoroCqDispatcher& resume_cq_disp,
    EngineScheduler launch_sched,
    uint64_t delay_ms,
    Task<T>&& task,
    CancelToken parent_cancel = {}) noexcept {
    return WithTimeoutAwaiter<EngineRef, CoroCqDispatcher*, T>(
        EngineRef::from_native(launch_sched.engine),
        delay_ms,
        &resume_cq_disp,
        launch_sched,
        std::move(task),
        parent_cancel);
}

template <typename T>
#if SLUICE_CXX_HAS_CONCEPTS
    requires RaceableTaskValue<T>
#endif
[[nodiscard]] inline WithTimeoutAwaiter<EngineRef, CoroCqDispatcher*, T> with_timeout(
    CoroCqDispatcher& resume_cq_disp,
    EngineScheduler launch_sched,
    DurationMs delay,
    Task<T>&& task,
    CancelToken parent_cancel = {}) noexcept {
    return with_timeout(resume_cq_disp, launch_sched, delay.ms, std::move(task), parent_cancel);
}

#endif // SLUICE_CXX_HAS_V17_TIMER

} // namespace coro
} // namespace cxx
} // namespace sluice

#endif // SLUICE_CXX_CORO_HPP
