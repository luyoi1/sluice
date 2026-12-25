#ifndef SLUICE_CXX_CORO_CORE_HPP
#define SLUICE_CXX_CORO_CORE_HPP

#if !defined(__cpp_impl_coroutine) || (__cpp_impl_coroutine < 201902L)
#  error "<sluice/cxx/coro.hpp> requires C++20 coroutines (-std=c++20 / /std:c++20)."
#endif

#include <sluice/cxx/error.hpp>
#include <sluice/cxx/types.hpp>

#include <atomic>
#include <cassert>
#include <coroutine>
#include <cstddef>
#include <cstdint>
#include <memory>
#include <new>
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


} // namespace coro
} // namespace cxx
} // namespace sluice

#endif // SLUICE_CXX_CORO_CORE_HPP
