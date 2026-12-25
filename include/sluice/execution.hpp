#ifndef SLUICE_EXECUTION_HPP
#define SLUICE_EXECUTION_HPP

// Track 3B (v0.8.2) + Phase B (v0.10.0): Zero-allocation P2300-aligned Sender/Receiver
// adapter header with queryable environments, inplace_stop_source/token/callback,
// 3-clause-safe cancellation bridge, zero-alloc combinators (then, upon_error,
// upon_stopped, let_value, when_all, starts_on, continues_on), and P3149 counting_scope.
//
// Strictly header-only, 0-ABI, zero <coroutine>, zero <concepts>, zero <mutex>,
// zero <stop_token>, zero <optional>, zero <variant>, zero <execution>,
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
#include <version>

#include <sluice/cxx.hpp>

#if !((defined(_MSVC_LANG) && _MSVC_LANG >= 202002L) || __cplusplus >= 202002L)
#  error "<sluice/execution.hpp> requires C++20 or later"
#endif

#if defined(__cpp_lib_atomic_wait) && __cpp_lib_atomic_wait >= 201907L
#  define SLUICE_EXEC_HAS_ATOMIC_WAIT 1
#else
#  define SLUICE_EXEC_HAS_ATOMIC_WAIT 0
#endif

// Gate 2 (aligned with coro.hpp): Verified lock-free atomic::notify_all / atomic::wait
// pair safe inside L0 callbacks and inplace_stop_source::request_stop (zero user mutexes):
//   (1) Linux + libstdc++ with _GLIBCXX_HAVE_PLATFORM_WAIT (kernel futex)
//   (2) Linux / macOS + libc++ >= 14000 (kernel futex / Darwin __ulock_wait & __ulock_wake)
// Explicitly 0 on Darwin GCC libstdc++, MinGW libstdc++, and MSVC STL (until verified).
#if (!defined(SLUICE_CXX_DISABLE_LOCKFREE_WAKE_NOTIFY) || !SLUICE_CXX_DISABLE_LOCKFREE_WAKE_NOTIFY) && \
    SLUICE_EXEC_HAS_ATOMIC_WAIT && ( \
        (defined(__GLIBCXX__) && defined(__linux__) && defined(_GLIBCXX_HAVE_PLATFORM_WAIT)) || \
        (defined(_LIBCPP_VERSION) && (_LIBCPP_VERSION >= 14000) && (defined(__linux__) || defined(__APPLE__))) )
#  define SLUICE_EXEC_HAS_LOCKFREE_WAKE_NOTIFY 1
#else
#  define SLUICE_EXEC_HAS_LOCKFREE_WAKE_NOTIFY 0
#endif

// Opt-in C++26 <execution> / stdexec interop detection macros.
// Default SLUICE_EXEC_STD_INTEROP=0 keeps zero external headers and clean
// check_cxx_includes.py hygiene on toolchains without P2300 <execution>.
#if defined(__cpp_lib_senders) && __cpp_lib_senders >= 202406L
#  define SLUICE_EXEC_HAS_STD_EXECUTION 1
#else
#  define SLUICE_EXEC_HAS_STD_EXECUTION 0
#endif

#ifndef SLUICE_EXEC_STD_INTEROP
#  define SLUICE_EXEC_STD_INTEROP 0
#endif

#if SLUICE_EXEC_STD_INTEROP
#  if defined(SLUICE_EXEC_INTEROP_BACKEND_STD) && SLUICE_EXEC_INTEROP_BACKEND_STD
#    include <execution>
#    define SLUICE_EXEC_INTEROP_NS ::std::execution
#    define SLUICE_EXEC_INTEROP_IS_STDEXEC 0
#  elif defined(SLUICE_EXEC_INTEROP_BACKEND_STDEXEC) && SLUICE_EXEC_INTEROP_BACKEND_STDEXEC
#    include <stdexec/execution.hpp>
#    define SLUICE_EXEC_INTEROP_NS ::stdexec
#    define SLUICE_EXEC_INTEROP_IS_STDEXEC 1
#  elif defined(__has_include) && __has_include(<stdexec/execution.hpp>)
#    include <stdexec/execution.hpp>
#    define SLUICE_EXEC_INTEROP_NS ::stdexec
#    define SLUICE_EXEC_INTEROP_IS_STDEXEC 1
#  elif SLUICE_EXEC_HAS_STD_EXECUTION
#    include <execution>
#    define SLUICE_EXEC_INTEROP_NS ::std::execution
#    define SLUICE_EXEC_INTEROP_IS_STDEXEC 0
#  else
#    error "SLUICE_EXEC_STD_INTEROP=1 requires <stdexec/execution.hpp> (NVIDIA/stdexec) or C++26 <execution>"
#  endif
#  include <system_error>
#else
#  define SLUICE_EXEC_INTEROP_IS_STDEXEC 0
#endif

#if defined(_MSC_VER)
#  define SLUICE_EXEC_NO_UNIQUE_ADDRESS [[msvc::no_unique_address]]
#else
#  define SLUICE_EXEC_NO_UNIQUE_ADDRESS [[no_unique_address]]
#endif

namespace sluice {
namespace execution {

inline constexpr bool has_std_execution = (SLUICE_EXEC_HAS_STD_EXECUTION != 0);
inline constexpr bool std_interop_enabled = (SLUICE_EXEC_STD_INTEROP != 0);
inline constexpr bool std_interop_is_stdexec = (SLUICE_EXEC_INTEROP_IS_STDEXEC != 0);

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
// 1. Internal Helpers (SpinLock, cpu_relax, SlotStorage, ImmovableOpPack, Wait/Notify)
// ============================================================================

namespace detail {

template <typename A, typename B>
concept same_as_impl = std::is_same_v<A, B>;

template <typename A, typename B>
concept same_as = same_as_impl<A, B> && same_as_impl<B, A>;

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

inline void wait_u32_eq_lockfree(const std::atomic<uint32_t>& a, uint32_t old_val) noexcept {
#if SLUICE_EXEC_HAS_LOCKFREE_WAKE_NOTIFY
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

    template <typename Factory>
    void emplace_with(Factory&& f) noexcept(noexcept(R(std::forward<Factory>(f)()))) {
        assert(!constructed_ && "SlotStorage::emplace_with called twice");
        ::new (static_cast<void*>(raw_)) R(std::forward<Factory>(f)());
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

template <std::size_t I, typename Op>
struct ImmovableOpLeaf {
    Op op;

    template <typename Factory>
    explicit ImmovableOpLeaf(Factory&& f) noexcept(noexcept(Op(std::forward<Factory>(f)())))
        : op(std::forward<Factory>(f)()) {}

    ImmovableOpLeaf(const ImmovableOpLeaf&) = delete;
    ImmovableOpLeaf& operator=(const ImmovableOpLeaf&) = delete;
    ImmovableOpLeaf(ImmovableOpLeaf&&) = delete;
    ImmovableOpLeaf& operator=(ImmovableOpLeaf&&) = delete;
};

template <typename IndexSeq, typename... Ops>
struct ImmovableOpPack;

template <std::size_t... Is, typename... Ops>
struct ImmovableOpPack<std::index_sequence<Is...>, Ops...> : ImmovableOpLeaf<Is, Ops>... {
    template <typename... Factories>
    explicit ImmovableOpPack(Factories&&... fs) noexcept(
        (noexcept(ImmovableOpLeaf<Is, Ops>(std::forward<Factories>(fs))) && ...))
        : ImmovableOpLeaf<Is, Ops>(std::forward<Factories>(fs))... {}

    ImmovableOpPack(const ImmovableOpPack&) = delete;
    ImmovableOpPack& operator=(const ImmovableOpPack&) = delete;
    ImmovableOpPack(ImmovableOpPack&&) = delete;
    ImmovableOpPack& operator=(ImmovableOpPack&&) = delete;

    template <std::size_t I>
    [[nodiscard]] auto& get() noexcept {
        using OpT = std::tuple_element_t<I, std::tuple<Ops...>>;
        return static_cast<ImmovableOpLeaf<I, OpT>&>(*this).op;
    }
};

} // namespace detail

// ============================================================================
// 2. Zero-Alloc Stop Tokens: never_stop_token & inplace_stop_source/token/callback
// ============================================================================

struct never_stop_token {
private:
    struct callback_impl {
        template <typename Fn>
        explicit callback_impl(never_stop_token, Fn&&) noexcept {}
    };

public:
    template <typename>
    using callback_type = callback_impl;

    [[nodiscard]] static constexpr bool stop_requested() noexcept { return false; }
    [[nodiscard]] static constexpr bool stop_possible() noexcept { return false; }
    [[nodiscard]] constexpr bool operator==(const never_stop_token&) const noexcept = default;
};

template <typename T>
concept stoppable_token =
    std::is_copy_constructible_v<T> &&
    std::is_move_constructible_v<T> &&
    std::is_nothrow_copy_constructible_v<T> &&
    std::is_nothrow_move_constructible_v<T> &&
    requires(const T& t) {
        { t.stop_requested() } noexcept -> detail::same_as<bool>;
        { t.stop_possible() } noexcept -> detail::same_as<bool>;
        { t == t } noexcept;
    };

template <typename T>
concept unstoppable_token =
    stoppable_token<T> &&
    requires {
        { std::bool_constant<T::stop_possible()>{} } -> detail::same_as<std::false_type>;
    };

#if SLUICE_EXEC_STD_INTEROP && SLUICE_EXEC_INTEROP_IS_STDEXEC
template <typename ST, typename Fn>
using stop_callback_for_t =
    SLUICE_EXEC_INTEROP_NS::stop_callback_for_t<std::remove_cvref_t<ST>, std::decay_t<Fn>>;
#else
template <typename ST, typename Fn>
using stop_callback_for_t =
    typename std::remove_cvref_t<ST>::template callback_type<std::decay_t<Fn>>;
#endif

static_assert(stoppable_token<never_stop_token>);
static_assert(unstoppable_token<never_stop_token>);

class inplace_stop_source;
class inplace_stop_token;
template <typename Fn>
class inplace_stop_callback;

namespace detail {

struct InplaceStopCallbackBase {
    using ExecuteFn = void (*)(InplaceStopCallbackBase* self) noexcept;

    inplace_stop_source*     source_ = nullptr;
    InplaceStopCallbackBase* prev_   = nullptr;
    InplaceStopCallbackBase* next_   = nullptr;
    ExecuteFn                exec_   = nullptr;
    // 0 = idle, 1 = pending (in head_/tail_), 2 = fired/unretired (in unretired_head_).
    uint8_t                  linked_ = 0u;

    InplaceStopCallbackBase() noexcept = default;
    InplaceStopCallbackBase(const InplaceStopCallbackBase&) = delete;
    InplaceStopCallbackBase& operator=(const InplaceStopCallbackBase&) = delete;
    InplaceStopCallbackBase(InplaceStopCallbackBase&&) = delete;
    InplaceStopCallbackBase& operator=(InplaceStopCallbackBase&&) = delete;
    inline ~InplaceStopCallbackBase() noexcept;

    inline void unregister() noexcept;
};

struct ActiveInplaceStopScope {
    ActiveInplaceStopScope*        prev   = nullptr;
    const inplace_stop_source*     source = nullptr;
    const InplaceStopCallbackBase* node   = nullptr;

    static ActiveInplaceStopScope*& tls_head() noexcept {
        thread_local ActiveInplaceStopScope* head = nullptr;
        return head;
    }

    ActiveInplaceStopScope(const inplace_stop_source* s,
                           const InplaceStopCallbackBase* n) noexcept
        : prev(tls_head()), source(s), node(n) {
        tls_head() = this;
    }

    ActiveInplaceStopScope(const ActiveInplaceStopScope&) = delete;
    ActiveInplaceStopScope& operator=(const ActiveInplaceStopScope&) = delete;

    ~ActiveInplaceStopScope() noexcept {
        tls_head() = prev;
    }

    static bool is_running_on_this_thread(const inplace_stop_source* s,
                                          const InplaceStopCallbackBase* target) noexcept {
        for (ActiveInplaceStopScope* cur = tls_head(); cur != nullptr; cur = cur->prev) {
            if (cur->source == s && cur->node == target) {
                return true;
            }
        }
        return false;
    }
};

} // namespace detail

class inplace_stop_token {
public:
    template <typename Fn>
    using callback_type = inplace_stop_callback<Fn>;

    constexpr inplace_stop_token() noexcept = default;
    constexpr inplace_stop_token(std::nullptr_t) noexcept {}

    [[nodiscard]] inline bool stop_requested() const noexcept;
    [[nodiscard]] constexpr bool stop_possible() const noexcept { return source_ != nullptr; }
    [[nodiscard]] constexpr bool operator==(const inplace_stop_token&) const noexcept = default;

private:
    friend class inplace_stop_source;
    template <typename Fn>
    friend class inplace_stop_callback;

    constexpr explicit inplace_stop_token(inplace_stop_source* s) noexcept : source_(s) {}
    inplace_stop_source* source_ = nullptr;
};

static_assert(sizeof(inplace_stop_token) == sizeof(void*),
              "inplace_stop_token must be pointer-sized");
static_assert(std::is_trivially_copyable_v<inplace_stop_token>,
              "inplace_stop_token must be trivially copyable");
static_assert(stoppable_token<inplace_stop_token>);
static_assert(!unstoppable_token<inplace_stop_token>);

class inplace_stop_source {
public:
    inplace_stop_source() noexcept = default;
    inplace_stop_source(const inplace_stop_source&) = delete;
    inplace_stop_source& operator=(const inplace_stop_source&) = delete;
    inplace_stop_source(inplace_stop_source&&) = delete;
    inplace_stop_source& operator=(inplace_stop_source&&) = delete;

    ~inplace_stop_source() noexcept {
        detail::SpinLockGuard lk(lock_);
        if (head_ != nullptr || active_stops_ != 0u) {
            ::sluice::cxx::detail::fatal_dtor_error("inplace_stop_source", Error::busy);
        }
        // Detach any already-fired, unretired nodes whose callbacks have completed so
        // outer-scope inplace_stop_callback destructors never touch a destroyed source.
        while (unretired_head_ != nullptr) {
            detail::InplaceStopCallbackBase* const n = unretired_head_;
            unretired_head_ = n->next_;
            n->prev_ = nullptr;
            n->next_ = nullptr;
            n->linked_ = 0u;
            n->source_ = nullptr;
            n->exec_ = nullptr;
        }
    }

    [[nodiscard]] inplace_stop_token get_token() noexcept {
        return inplace_stop_token(this);
    }

    [[nodiscard]] static constexpr bool stop_possible() noexcept { return true; }

    [[nodiscard]] bool stop_requested() const noexcept {
        return stopped_.load(std::memory_order_acquire) != 0u;
    }

    bool request_stop() noexcept {
        if (stopped_.exchange(1u, std::memory_order_acq_rel) != 0u) {
            return false;
        }

        while (lock_.test_and_set(std::memory_order_acquire)) {
            detail::cpu_relax();
        }
        ++active_stops_;

        for (;;) {
            detail::InplaceStopCallbackBase* const node = head_;
            if (node == nullptr) {
                --active_stops_;
                lock_.clear(std::memory_order_release);
                return true;
            }
            head_ = node->next_;
            if (head_ != nullptr) {
                head_->prev_ = nullptr;
            } else {
                tail_ = nullptr;
            }
            // Move dequeued node to unretired_head_ under lock_ before executing callback.
            node->prev_ = nullptr;
            node->next_ = unretired_head_;
            if (unretired_head_ != nullptr) {
                unretired_head_->prev_ = node;
            }
            unretired_head_ = node;
            node->linked_ = 2u;

            const detail::InplaceStopCallbackBase::ExecuteFn exec = node->exec_;
            running_node_ = node;
            lock_.clear(std::memory_order_release);

            // Hard rule: never dereference `node` after releasing lock_!
            {
                detail::ActiveInplaceStopScope scope(this, node);
                if (exec != nullptr) {
                    exec(node);
                }
            }

            while (lock_.test_and_set(std::memory_order_acquire)) {
                detail::cpu_relax();
            }
            running_node_ = nullptr;
            cb_done_epoch_.fetch_add(1u, std::memory_order_release);
            lock_.clear(std::memory_order_release);

            detail::wake_notify_all_u32(cb_done_epoch_);

            while (lock_.test_and_set(std::memory_order_acquire)) {
                detail::cpu_relax();
            }
        }
    }

private:
    friend struct detail::InplaceStopCallbackBase;
    template <typename Fn>
    friend class inplace_stop_callback;

    void register_callback(detail::InplaceStopCallbackBase* node,
                           detail::InplaceStopCallbackBase::ExecuteFn exec) noexcept {
        {
            detail::SpinLockGuard lk(lock_);
            if (stopped_.load(std::memory_order_acquire) == 0u) {
                node->source_ = this;
                node->exec_ = exec;
                node->linked_ = 1u;
                node->prev_ = tail_;
                node->next_ = nullptr;
                if (tail_ != nullptr) {
                    tail_->next_ = node;
                } else {
                    head_ = node;
                }
                tail_ = node;
                return;
            }
        }
        // P2300 [stopsource.inplace]: already stopped -> execute inline without linking.
        if (exec != nullptr) {
            exec(node);
        }
    }

    std::atomic<uint8_t>             stopped_{0u};
    std::atomic_flag                 lock_ = ATOMIC_FLAG_INIT;
    uint32_t                         active_stops_ = 0u;
    detail::InplaceStopCallbackBase* head_ = nullptr;
    detail::InplaceStopCallbackBase* tail_ = nullptr;
    detail::InplaceStopCallbackBase* unretired_head_ = nullptr;
    detail::InplaceStopCallbackBase* running_node_ = nullptr;
    std::atomic<uint32_t>            cb_done_epoch_{0u};
};

static_assert(sizeof(inplace_stop_source) <= 64u,
              "inplace_stop_source must fit within 64B");

inline bool inplace_stop_token::stop_requested() const noexcept {
    return source_ != nullptr && source_->stop_requested();
}

namespace detail {

inline void InplaceStopCallbackBase::unregister() noexcept {
    inplace_stop_source* const src = source_;
    if (src == nullptr) {
        return;
    }
    for (;;) {
        while (src->lock_.test_and_set(std::memory_order_acquire)) {
            cpu_relax();
        }
        if (linked_ == 1u) {
            // Branch A: still linked in pending head_/tail_.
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
            exec_ = nullptr;
            src->lock_.clear(std::memory_order_release);
            return;
        }
        if (src->running_node_ != this) {
            // Branch B: callback already completed and retired.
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
            exec_ = nullptr;
            src->lock_.clear(std::memory_order_release);
            return;
        }
        // Branch C: callback is currently executing for this node.
        if (ActiveInplaceStopScope::is_running_on_this_thread(src, this)) {
            // Same-thread re-entrant self-destroy: unlink from unretired_head_ so
            // ~inplace_stop_source() never touches freed memory, and return without deadlock.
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
            exec_ = nullptr;
            src->lock_.clear(std::memory_order_release);
            return;
        }
        const uint32_t epoch = src->cb_done_epoch_.load(std::memory_order_acquire);
        src->lock_.clear(std::memory_order_release);
        wait_u32_eq_lockfree(src->cb_done_epoch_, epoch);
    }
}

inline InplaceStopCallbackBase::~InplaceStopCallbackBase() noexcept {
    unregister();
}

} // namespace detail

template <typename Fn>
class inplace_stop_callback : private detail::InplaceStopCallbackBase {
public:
    using callback_type = Fn;

    template <typename C>
        requires std::is_constructible_v<Fn, C&&>
    explicit inplace_stop_callback(inplace_stop_token tok, C&& fn) noexcept(
        std::is_nothrow_constructible_v<Fn, C&&>)
        : fn_(std::forward<C>(fn)) {
        if (tok.source_ != nullptr) {
            tok.source_->register_callback(this, &inplace_stop_callback::execute);
        }
    }

    inplace_stop_callback(const inplace_stop_callback&) = delete;
    inplace_stop_callback& operator=(const inplace_stop_callback&) = delete;
    inplace_stop_callback(inplace_stop_callback&&) = delete;
    inplace_stop_callback& operator=(inplace_stop_callback&&) = delete;

    ~inplace_stop_callback() noexcept {
        // Must unregister (and wait for any cross-thread invocation) BEFORE destroying fn_.
        this->unregister();
    }

private:
    static void execute(detail::InplaceStopCallbackBase* base) noexcept {
        auto* self = static_cast<inplace_stop_callback*>(base);
        self->fn_();
    }

    SLUICE_EXEC_NO_UNIQUE_ADDRESS Fn fn_;
};

template <typename C>
inplace_stop_callback(inplace_stop_token, C) -> inplace_stop_callback<std::decay_t<C>>;

// ============================================================================
// 3. P2300-Aligned Tags, Queryable Environments, Completion Signatures & CPOs
// ============================================================================

#if SLUICE_EXEC_STD_INTEROP

using SLUICE_EXEC_INTEROP_NS::sender_t;
using SLUICE_EXEC_INTEROP_NS::receiver_t;
using SLUICE_EXEC_INTEROP_NS::operation_state_t;
using SLUICE_EXEC_INTEROP_NS::scheduler_t;

#if SLUICE_EXEC_INTEROP_IS_STDEXEC
using empty_env = SLUICE_EXEC_INTEROP_NS::env<>;
using SLUICE_EXEC_INTEROP_NS::forwarding_query_t;
using SLUICE_EXEC_INTEROP_NS::forwarding_query;
using SLUICE_EXEC_INTEROP_NS::get_stop_token_t;
using SLUICE_EXEC_INTEROP_NS::get_stop_token;
#else
using SLUICE_EXEC_INTEROP_NS::empty_env;
using ::std::forwarding_query_t;
using ::std::forwarding_query;
using ::std::get_stop_token_t;
using ::std::get_stop_token;
#endif

using SLUICE_EXEC_INTEROP_NS::forward_progress_guarantee;
using SLUICE_EXEC_INTEROP_NS::completion_signatures;
using SLUICE_EXEC_INTEROP_NS::prop;
using SLUICE_EXEC_INTEROP_NS::env;

using SLUICE_EXEC_INTEROP_NS::get_scheduler_t;
using SLUICE_EXEC_INTEROP_NS::get_scheduler;
using SLUICE_EXEC_INTEROP_NS::get_completion_scheduler_t;
using SLUICE_EXEC_INTEROP_NS::get_completion_scheduler;
using SLUICE_EXEC_INTEROP_NS::get_forward_progress_guarantee_t;
using SLUICE_EXEC_INTEROP_NS::get_forward_progress_guarantee;
using SLUICE_EXEC_INTEROP_NS::get_env_t;
using SLUICE_EXEC_INTEROP_NS::get_env;
using SLUICE_EXEC_INTEROP_NS::get_completion_signatures_t;
using SLUICE_EXEC_INTEROP_NS::get_completion_signatures;

using SLUICE_EXEC_INTEROP_NS::set_value_t;
using SLUICE_EXEC_INTEROP_NS::set_value;
using SLUICE_EXEC_INTEROP_NS::set_error_t;
using SLUICE_EXEC_INTEROP_NS::set_error;
using SLUICE_EXEC_INTEROP_NS::set_stopped_t;
using SLUICE_EXEC_INTEROP_NS::set_stopped;
using SLUICE_EXEC_INTEROP_NS::start_t;
using SLUICE_EXEC_INTEROP_NS::start;
using SLUICE_EXEC_INTEROP_NS::connect_t;
using SLUICE_EXEC_INTEROP_NS::connect;
using SLUICE_EXEC_INTEROP_NS::schedule_t;
inline constexpr const schedule_t& schedule_cpo = SLUICE_EXEC_INTEROP_NS::schedule;

#else // !SLUICE_EXEC_STD_INTEROP

struct sender_t {};
struct receiver_t {};
struct operation_state_t {};
struct scheduler_t {};

struct empty_env {};

enum class forward_progress_guarantee {
    concurrent,
    parallel,
    weakly_parallel,
};

struct forwarding_query_t {
    template <typename Q>
    [[nodiscard]] constexpr bool operator()(const Q& q) const noexcept {
        if constexpr (requires { q.query(*this); }) {
            return static_cast<bool>(q.query(*this));
        } else {
            return false;
        }
    }
};

struct get_stop_token_t {
    [[nodiscard]] constexpr bool query(forwarding_query_t) const noexcept { return true; }

    template <typename Env>
    [[nodiscard]] constexpr auto operator()(const Env& e) const noexcept {
        if constexpr (requires { e.query(*this); }) {
            return e.query(*this);
        } else {
            return never_stop_token{};
        }
    }
};

struct get_scheduler_t {
    [[nodiscard]] constexpr bool query(forwarding_query_t) const noexcept { return true; }

    template <typename Env>
        requires requires(const Env& e, const get_scheduler_t& q) { { e.query(q) } noexcept; }
    [[nodiscard]] constexpr auto operator()(const Env& e) const noexcept {
        return e.query(*this);
    }
};

template <typename CPO>
struct get_completion_scheduler_t {
    [[nodiscard]] constexpr bool query(forwarding_query_t) const noexcept { return true; }

    template <typename Env>
        requires requires(const Env& e, const get_completion_scheduler_t& q) {
            { e.query(q) } noexcept;
        }
    [[nodiscard]] constexpr auto operator()(const Env& e) const noexcept {
        return e.query(*this);
    }
};

struct get_forward_progress_guarantee_t {
    template <typename Sch>
    [[nodiscard]] constexpr forward_progress_guarantee operator()(const Sch& s) const noexcept {
        if constexpr (requires { s.query(*this); }) {
            return s.query(*this);
        } else {
            return forward_progress_guarantee::weakly_parallel;
        }
    }
};

struct set_value_t {
    template <typename R, typename... Args>
    constexpr auto operator()(R&& r, Args&&... args) const noexcept
        -> decltype(std::forward<R>(r).set_value(std::forward<Args>(args)...)) {
        return std::forward<R>(r).set_value(std::forward<Args>(args)...);
    }
};

struct set_error_t {
    template <typename R, typename E>
    constexpr auto operator()(R&& r, E&& err) const noexcept
        -> decltype(std::forward<R>(r).set_error(std::forward<E>(err))) {
        return std::forward<R>(r).set_error(std::forward<E>(err));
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
        requires requires(const Obj& obj) { obj.get_env(); }
    constexpr auto operator()(const Obj& obj) const noexcept
        -> decltype(obj.get_env()) {
        return obj.get_env();
    }

    template <typename Obj>
        requires (!requires(const Obj& obj) { obj.get_env(); })
    constexpr empty_env operator()(const Obj&) const noexcept {
        return empty_env{};
    }
};

inline constexpr forwarding_query_t             forwarding_query{};
inline constexpr get_stop_token_t               get_stop_token{};
inline constexpr get_scheduler_t                get_scheduler{};
template <typename CPO>
inline constexpr get_completion_scheduler_t<CPO> get_completion_scheduler{};
inline constexpr get_forward_progress_guarantee_t get_forward_progress_guarantee{};

inline constexpr set_value_t   set_value{};
inline constexpr set_error_t   set_error{};
inline constexpr set_stopped_t set_stopped{};
inline constexpr start_t       start{};
inline constexpr connect_t     connect{};
inline constexpr schedule_t    schedule_cpo{};
inline constexpr get_env_t     get_env{};

static_assert(forwarding_query(get_stop_token));
static_assert(forwarding_query(get_scheduler));
static_assert(forwarding_query(get_completion_scheduler<set_value_t>));
static_assert(!forwarding_query(get_forward_progress_guarantee));

// Composable zero-alloc queryable environments: prop<Q, V> & env<Envs...>
template <typename Q, typename V>
struct prop {
    SLUICE_EXEC_NO_UNIQUE_ADDRESS Q query_tag{};
    SLUICE_EXEC_NO_UNIQUE_ADDRESS V value;

    constexpr prop(Q q, V v) noexcept(
        std::is_nothrow_move_constructible_v<Q> &&
        std::is_nothrow_move_constructible_v<V>)
        : query_tag(std::move(q)), value(std::move(v)) {}

    [[nodiscard]] constexpr const V& query(const Q&) const noexcept {
        return value;
    }
};

template <typename Q, typename V>
prop(Q, V) -> prop<std::decay_t<Q>, std::decay_t<V>>;

template <typename... Envs>
struct env;

template <>
struct env<> {};

template <typename E0>
struct env<E0> {
    SLUICE_EXEC_NO_UNIQUE_ADDRESS E0 head;

    constexpr env() = default;
    constexpr explicit env(E0 e0) noexcept(std::is_nothrow_move_constructible_v<E0>)
        : head(std::move(e0)) {}

    template <typename Q>
        requires requires(const E0& e, const Q& q) { e.query(q); }
    [[nodiscard]] constexpr decltype(auto) query(const Q& q) const noexcept {
        return head.query(q);
    }
};

template <typename E0, typename... Rest>
struct env<E0, Rest...> {
    SLUICE_EXEC_NO_UNIQUE_ADDRESS E0          head;
    SLUICE_EXEC_NO_UNIQUE_ADDRESS env<Rest...> tail;

    constexpr env() = default;
    constexpr env(E0 e0, Rest... rest) noexcept(
        std::is_nothrow_move_constructible_v<E0> &&
        (std::is_nothrow_move_constructible_v<Rest> && ...))
        : head(std::move(e0)), tail(std::move(rest)...) {}

    template <typename Q>
        requires (requires(const E0& e, const Q& q) { e.query(q); } ||
                  requires(const env<Rest...>& t, const Q& q) { t.query(q); })
    [[nodiscard]] constexpr decltype(auto) query(const Q& q) const noexcept {
        if constexpr (requires { head.query(q); }) {
            return head.query(q);
        } else {
            return tail.query(q);
        }
    }
};

template <typename... Envs>
env(Envs...) -> env<std::decay_t<Envs>...>;

template <typename... Sigs>
struct completion_signatures {};

struct get_completion_signatures_t {
    template <typename S, typename Env = empty_env>
        requires requires(const std::remove_cvref_t<S>& s, const Env& e) {
            s.get_completion_signatures(e);
        }
    [[nodiscard]] constexpr auto operator()(S&&, const Env& e = {}) const noexcept
        -> decltype(std::declval<const std::remove_cvref_t<S>&>().get_completion_signatures(e)) {
        return {};
    }

    template <typename S, typename Env = empty_env>
        requires (!requires(const std::remove_cvref_t<S>& s, const Env& e) {
                      s.get_completion_signatures(e);
                  } &&
                  requires(const std::remove_cvref_t<S>& s) {
                      s.get_completion_signatures();
                  })
    [[nodiscard]] constexpr auto operator()(S&&, const Env& = {}) const noexcept
        -> decltype(std::declval<const std::remove_cvref_t<S>&>().get_completion_signatures()) {
        return {};
    }
};

inline constexpr get_completion_signatures_t get_completion_signatures{};

#endif // SLUICE_EXEC_STD_INTEROP

template <typename T>
using env_of_t = decltype(get_env(std::declval<const std::remove_cvref_t<T>&>()));

template <typename Env>
using stop_token_of_t =
    std::remove_cvref_t<decltype(get_stop_token(std::declval<const std::remove_cvref_t<Env>&>()))>;

namespace detail {

template <typename ParentEnv>
struct OverrideStopTokenEnv {
    inplace_stop_token              stop_tok{};
    SLUICE_EXEC_NO_UNIQUE_ADDRESS ParentEnv parent{};

    [[nodiscard]] constexpr inplace_stop_token query(get_stop_token_t) const noexcept {
        return stop_tok;
    }

    template <typename Q, typename... Args>
        requires (!std::is_same_v<std::remove_cvref_t<Q>, get_stop_token_t> &&
                  forwarding_query(Q{}) &&
                  requires(const ParentEnv& e, const Q& q, Args&&... args) {
                      e.query(q, std::forward<Args>(args)...);
                  })
    [[nodiscard]] constexpr decltype(auto) query(const Q& q, Args&&... args) const noexcept {
        return parent.query(q, std::forward<Args>(args)...);
    }
};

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

template <typename Tuple>
struct TupleToValueSig;

template <typename... Ts>
struct TupleToValueSig<std::tuple<Ts...>> {
    using type = completion_signatures<set_value_t(Ts...), set_error_t(Error), set_stopped_t()>;
};

#if SLUICE_EXEC_STD_INTEROP
template <typename S, typename Env, bool HasEnv = SLUICE_EXEC_INTEROP_NS::sender_in<S, Env>>
struct CompletionSigsHelper {
    using type = std::remove_cvref_t<decltype(SLUICE_EXEC_INTEROP_NS::get_completion_signatures(
        std::declval<S>(), std::declval<const Env&>()))>;
};

template <typename S, typename Env>
struct CompletionSigsHelper<S, Env, false> {
    using type = std::remove_cvref_t<decltype(SLUICE_EXEC_INTEROP_NS::get_completion_signatures(
        std::declval<S>()))>;
};

template <typename S, typename Env = empty_env>
using CompletionSigsOf = typename CompletionSigsHelper<S, Env>::type;
#else
template <typename S, typename Env = empty_env>
using CompletionSigsOf =
    std::remove_cvref_t<decltype(get_completion_signatures(
        std::declval<const S&>(), std::declval<const Env&>()))>;
#endif

template <typename S, typename Env = empty_env>
using ValueTupleOf = typename SenderSigTraits<CompletionSigsOf<S, Env>>::tuple_type;

template <typename S, typename Env = empty_env>
using SyncWaitResultOf = typename SenderSigTraits<CompletionSigsOf<S, Env>>::sync_wait_type;

// Zero-overhead stop callback slot (0B when StopToken is unstoppable_token).
template <typename StopToken, typename CallbackFn, bool IsUnstoppable = unstoppable_token<StopToken>>
class StopCallbackSlot;

template <typename StopToken, typename CallbackFn>
class StopCallbackSlot<StopToken, CallbackFn, true> {
public:
    static constexpr bool is_stoppable = false;

    void emplace(StopToken, CallbackFn&&) noexcept {}
    void reset() noexcept {}

    [[nodiscard]] static constexpr bool is_stop_requested(const StopToken&) noexcept {
        return false;
    }
};

template <typename StopToken, typename CallbackFn>
class StopCallbackSlot<StopToken, CallbackFn, false> {
    using CbT = stop_callback_for_t<StopToken, CallbackFn>;

public:
    static constexpr bool is_stoppable = true;

    void emplace(const StopToken& st, CallbackFn&& fn) noexcept {
        if (st.stop_possible()) {
            slot_.emplace_with([&]() noexcept { return CbT(st, std::move(fn)); });
        }
    }

    void reset() noexcept {
        slot_.reset();
    }

    [[nodiscard]] static bool is_stop_requested(const StopToken& st) noexcept {
        return st.stop_requested();
    }

private:
    SlotStorage<CbT> slot_{};
};

// Shared 3-clause-safe cancellation state machine mirroring coro.hpp::OpAwaiterBase
// (T0/T0b/T1/T1b/T2/T3/T4/T5/T6/T7/T8/T9).
// state_refs_ = (refs << 2) | phase, phase in {kInit=0, kArmed=1, kCancelClaimed=2, kCompleted=3}.
//   Ref#1 = start() initiator
//   Ref#2 = L0 async operation
//   Ref#3 = transient pin held by on_stop_requested() across slc_op_cancel(op_handle_)
template <typename StopToken, typename Derived>
class ExecOpLifecycle {
protected:
    static constexpr uint32_t kPhaseMask     = 3u;
    static constexpr uint32_t kInit          = 0u;
    static constexpr uint32_t kArmed         = 1u;
    static constexpr uint32_t kCancelClaimed = 2u;
    static constexpr uint32_t kCompleted     = 3u;
    static constexpr uint32_t kRefOne        = 4u;

    struct CancelCb {
        ExecOpLifecycle* self;
        void operator()() const noexcept {
            self->on_stop_requested();
        }
    };

    ~ExecOpLifecycle() noexcept {
        const uint32_t s = state_refs_.load(std::memory_order_acquire);
        if (s != 0u && s != kCompleted) {
            ::sluice::cxx::detail::fatal_dtor_error("ExecOpLifecycle", Error::busy);
        }
    }

    [[nodiscard]] static bool precheck_stop(const StopToken& st) noexcept {
        return StopCallbackSlot<StopToken, CancelCb>::is_stop_requested(st);
    }

    // T1: Initialize refcount=2, phase=kInit and register stop callback.
    // Returns false if T1b early inline stop claimed -> caller must abort before L0 issue.
    [[nodiscard]] bool arm_and_register_stop(const StopToken& st) noexcept {
        op_handle_ = nullptr;
        state_refs_.store((2u * kRefOne) | kInit, std::memory_order_release);
        stop_cb_.emplace(st, CancelCb{this});
        if ((state_refs_.load(std::memory_order_acquire) & kPhaseMask) == kCancelClaimed) {
            state_refs_.store(kCompleted, std::memory_order_release);
            stop_cb_.reset();
            return false; // T1b
        }
        return true;
    }

    // T2: L0 returned non-SLC_PENDING synchronously.
    void finish_sync_l0() noexcept {
        (void)state_refs_.exchange(kCompleted, std::memory_order_acq_rel);
        stop_cb_.reset();
    }

    // T3 / T5 / T8: L0 returned SLC_PENDING.
    // Returns true if start() became the sole owner and must finalize (T5a or T8).
    [[nodiscard]] bool commit_pending_and_release_initiator(slc_op_t raw_op) noexcept {
        op_handle_ = raw_op;
        uint32_t cur = state_refs_.load(std::memory_order_acquire);
        for (;;) {
            const uint32_t phase = cur & kPhaseMask;
            if (phase == kInit) {
                // T3: Armed + drop Ref#1. Never touch `this` again!
                const uint32_t next = ((cur & ~kPhaseMask) - kRefOne) | kArmed;
                if (state_refs_.compare_exchange_weak(
                        cur, next, std::memory_order_acq_rel, std::memory_order_acquire)) {
                    return false;
                }
            } else if (phase == kCancelClaimed) {
                // T5: Early cancel claimed while kInit; hold Ref#1 across slc_op_cancel.
                (void)slc_op_cancel(op_handle_);
                const uint32_t prev = state_refs_.fetch_sub(kRefOne, std::memory_order_acq_rel);
                if ((prev & ~kPhaseMask) == kRefOne) {
                    assert((prev & kPhaseMask) == kCompleted);
                    stop_cb_.reset();
                    return true; // T5a
                }
                return false; // T5b: T7 will finalize
            } else {
                // T8: L0 completed before we dropped Ref#1.
                assert(phase == kCompleted);
                const uint32_t prev = state_refs_.fetch_sub(kRefOne, std::memory_order_acq_rel);
                assert((prev & ~kPhaseMask) == kRefOne);
                (void)prev;
                stop_cb_.reset();
                return true; // T8
            }
        }
    }

    // T7: L0 completion callback / CQ drain AFTER storing pending result fields.
    // Returns true if caller owns finalization (refs dropped to 0).
    [[nodiscard]] bool complete_from_l0() noexcept {
        uint32_t cur = state_refs_.load(std::memory_order_acquire);
        for (;;) {
            assert((cur & kPhaseMask) != kCompleted);
            const uint32_t next = ((cur & ~kPhaseMask) - kRefOne) | kCompleted;
            if (state_refs_.compare_exchange_weak(
                    cur, next, std::memory_order_acq_rel, std::memory_order_acquire)) {
                return (next & ~kPhaseMask) == 0u;
            }
        }
    }

    void reset_stop_cb() noexcept {
        stop_cb_.reset();
    }

private:
    void on_stop_requested() noexcept {
        uint32_t cur = state_refs_.load(std::memory_order_acquire);
        for (;;) {
            const uint32_t phase = cur & kPhaseMask;
            const uint32_t refs = cur & ~kPhaseMask;
            if (phase >= kCancelClaimed || refs == 0u) {
                return; // T9
            }
            if (phase == kInit) {
                // T4: Early cancel before T2/T3; delegate to start().
                const uint32_t next = refs | kCancelClaimed;
                if (state_refs_.compare_exchange_weak(
                        cur, next, std::memory_order_acq_rel, std::memory_order_acquire)) {
                    return;
                }
            } else {
                // T6: Armed; pin Ref#3 across slc_op_cancel.
                const uint32_t next = (refs + kRefOne) | kCancelClaimed;
                if (state_refs_.compare_exchange_weak(
                        cur, next, std::memory_order_acq_rel, std::memory_order_acquire)) {
                    (void)slc_op_cancel(op_handle_);
                    const uint32_t prev = state_refs_.fetch_sub(kRefOne, std::memory_order_acq_rel);
                    if ((prev & ~kPhaseMask) == kRefOne) {
                        assert((prev & kPhaseMask) == kCompleted);
                        static_cast<Derived*>(this)->dispatch_finalize_from_cancel();
                    }
                    return;
                }
            }
        }
    }

    std::atomic<uint32_t>                                       state_refs_{0u};
    slc_op_t                                                    op_handle_ = nullptr;
    SLUICE_EXEC_NO_UNIQUE_ADDRESS StopCallbackSlot<StopToken, CancelCb> stop_cb_{};
};

} // namespace detail

// Language-level C++20 concepts (zero <concepts> header in default mode)
#if SLUICE_EXEC_STD_INTEROP

using SLUICE_EXEC_INTEROP_NS::receiver;
using SLUICE_EXEC_INTEROP_NS::operation_state;
using SLUICE_EXEC_INTEROP_NS::sender;
using SLUICE_EXEC_INTEROP_NS::sender_in;
using SLUICE_EXEC_INTEROP_NS::sender_to;
using SLUICE_EXEC_INTEROP_NS::scheduler;

#else // !SLUICE_EXEC_STD_INTEROP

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
    (requires(const std::remove_cvref_t<S>& s) {
         s.get_completion_signatures(empty_env{});
     } ||
     requires(const std::remove_cvref_t<S>& s) {
         s.get_completion_signatures();
     });

template <typename S, typename Env = empty_env>
concept sender_in =
    sender<S> &&
    (requires(const std::remove_cvref_t<S>& s, const Env& e) {
         s.get_completion_signatures(e);
     } ||
     requires(const std::remove_cvref_t<S>& s) {
         s.get_completion_signatures();
     });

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

#endif // SLUICE_EXEC_STD_INTEROP

// P3164 early diagnostic compile-time sender contract validator.
namespace detail {

template <typename Sig>
struct IsValidCompletionSig : std::false_type {};

template <typename... Args>
struct IsValidCompletionSig<set_value_t(Args...)> : std::true_type {};

template <typename E>
struct IsValidCompletionSig<set_error_t(E)> : std::true_type {};

template <>
struct IsValidCompletionSig<set_stopped_t()> : std::true_type {};

template <typename T>
struct AreValidCompletionSigs : std::false_type {};

template <typename... Sigs>
struct AreValidCompletionSigs<completion_signatures<Sigs...>>
    : std::bool_constant<(IsValidCompletionSig<Sigs>::value && ...)> {};

} // namespace detail

template <typename S, typename Env = empty_env>
[[nodiscard]] consteval bool check_sender_contract() noexcept {
    if constexpr (!sender<S>) {
        return false;
    } else {
#if SLUICE_EXEC_STD_INTEROP
        if constexpr (sender_in<S, Env>) {
            using Sigs = std::remove_cvref_t<
                decltype(SLUICE_EXEC_INTEROP_NS::get_completion_signatures(
                    std::declval<S>(), std::declval<const Env&>()))>;
            return detail::AreValidCompletionSigs<Sigs>::value;
        } else if constexpr (sender_in<S>) {
            using Sigs = std::remove_cvref_t<
                decltype(SLUICE_EXEC_INTEROP_NS::get_completion_signatures(std::declval<S>()))>;
            return detail::AreValidCompletionSigs<Sigs>::value;
        } else {
            return false;
        }
#else
        if constexpr (requires(const std::remove_cvref_t<S>& s, const Env& e) {
                          s.get_completion_signatures(e);
                      }) {
            using Sigs = std::remove_cvref_t<
                decltype(std::declval<const std::remove_cvref_t<S>&>().get_completion_signatures(
                    std::declval<const Env&>()))>;
            return detail::AreValidCompletionSigs<Sigs>::value;
        } else if constexpr (requires(const std::remove_cvref_t<S>& s) {
                                 s.get_completion_signatures();
                             }) {
            using Sigs = std::remove_cvref_t<
                decltype(std::declval<const std::remove_cvref_t<S>&>().get_completion_signatures())>;
            return detail::AreValidCompletionSigs<Sigs>::value;
        } else {
            return false;
        }
#endif
    }
}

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

// ============================================================================
// 5. Sluice Senders: schedule, schedule_after/at, async_acquire, async_acquire_permit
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
        if (get_stop_token(get_env(rcvr_)).stop_requested()) {
            set_stopped(std::move(rcvr_));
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
        if (get_stop_token(get_env(self->rcvr_)).stop_requested()) {
            set_stopped(std::move(self->rcvr_));
        } else {
            set_value(std::move(self->rcvr_));
        }
    }

    TaskNode     node_{};
    slc_engine_t eng_ = nullptr;
    ScheduleOpts opts_{};
    Rcvr         rcvr_;
};

class ScheduleSender;

class EngineScheduler {
public:
    using scheduler_concept = scheduler_t;

    constexpr EngineScheduler() noexcept = default;
    constexpr explicit EngineScheduler(slc_engine_t eng, ScheduleOpts opts = {}) noexcept
        : eng_(eng), opts_(opts) {}
    explicit EngineScheduler(Engine& eng, ScheduleOpts opts = {}) noexcept
        : eng_(eng.native_handle()), opts_(opts) {}

    [[nodiscard]] inline constexpr ScheduleSender schedule() const noexcept;

    [[nodiscard]] constexpr forward_progress_guarantee query(
        get_forward_progress_guarantee_t) const noexcept {
        return forward_progress_guarantee::parallel;
    }

    [[nodiscard]] constexpr bool valid() const noexcept { return eng_ != nullptr; }
    [[nodiscard]] constexpr slc_engine_t native_handle() const noexcept { return eng_; }
    [[nodiscard]] constexpr ScheduleOpts opts() const noexcept { return opts_; }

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

class ScheduleSender {
public:
    using sender_concept = sender_t;

    constexpr ScheduleSender(slc_engine_t eng, ScheduleOpts opts) noexcept
        : eng_(eng), opts_(opts) {}

    [[nodiscard]] constexpr auto get_env() const noexcept {
        return prop{get_completion_scheduler<set_value_t>, EngineScheduler{eng_, opts_}};
    }

    [[nodiscard]] static constexpr auto get_completion_signatures() noexcept
        -> completion_signatures<set_value_t(), set_error_t(Error), set_stopped_t()> {
        return {};
    }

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

inline constexpr ScheduleSender EngineScheduler::schedule() const noexcept {
    return ScheduleSender(eng_, opts_);
}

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
    // Contract: applies only to completions that enter SLC_PENDING (including
    // T5a/T8 races), hopping out of timer callback context onto an Engine worker.
    // Synchronous returns, immediate errors, and pre-cancel (T0/T1b/T2) deliver
    // inline on the initiator thread without an additional Engine post or thread
    // hop (preserving the caller's thread context). If slc_engine_post_node()
    // fails, the error is delivered inline in the current thread context.
    bool          resume_on_engine = true;
};

template <typename Rcvr>
class ScheduleAfterOp
    : private detail::ExecOpLifecycle<stop_token_of_t<env_of_t<Rcvr>>, ScheduleAfterOp<Rcvr>> {
    using Lifecycle =
        detail::ExecOpLifecycle<stop_token_of_t<env_of_t<Rcvr>>, ScheduleAfterOp<Rcvr>>;
    friend Lifecycle;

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
        // T0: Pre-start stop check (zero L0 / guard touch).
        const auto st = get_stop_token(get_env(rcvr_));
        if (this->precheck_stop(st)) {
            set_stopped(std::move(rcvr_));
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
        // T1 / T1b: Arm lifecycle & register stop callback.
        if (!this->arm_and_register_stop(st)) {
            if (resume_guard_.valid()) {
                (void)resume_guard_.end();
            }
            set_stopped(std::move(rcvr_));
            return;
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
        if (rc != SLC_PENDING) {
            // T2: Synchronous return.
            this->finish_sync_l0();
            if (resume_guard_.valid()) {
                (void)resume_guard_.end();
            }
            deliver(rc);
            return;
        }
        // T3 / T5 / T8.
        if (this->commit_pending_and_release_initiator(raw_op)) {
            this->dispatch_finalize();
        }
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
        // Safe: runs on Engine worker outside IN_TIMER/IN_CALLBACK.
        self->reset_stop_cb();
        self->deliver(self->pending_ec_);
    }

    void dispatch_finalize() noexcept {
        if (resume_guard_.valid()) {
            const slc_engine_t eng = resume_guard_.release();
            const slc_priority_t raw_prio = to_raw_priority(
                opts_.priority,
                opts_.flags | PriorityFlags::completion_drain | PriorityFlags::scoped_slot);
            const slc_lane_class_t raw_cls = static_cast<slc_lane_class_t>(opts_.lane_class);
            const slc_err_t post_rc = slc_engine_post_node(
                eng,
                resume_node_.raw(),
                raw_prio,
                raw_cls,
                &ScheduleAfterOp::resume_work,
                this,
                nullptr);
            (void)slc_engine_track_op_end(eng);
            if (post_rc != SLC_OK) {
                this->reset_stop_cb();
                deliver(post_rc);
            }
            return;
        }
        // Direct callback mode (resume_on_engine == false).
        this->reset_stop_cb();
        deliver(pending_ec_);
    }

    void dispatch_finalize_from_cancel() noexcept {
        dispatch_finalize();
    }

    static void on_timer_fire(void* ctx, slc_err_t ec, uint64_t /*user_tag*/) noexcept {
        auto* self = static_cast<ScheduleAfterOp*>(ctx);
        self->pending_ec_ = ec;
        if (self->complete_from_l0()) {
            self->dispatch_finalize();
        }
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

    [[nodiscard]] constexpr auto get_env() const noexcept {
        const ScheduleOpts sch_opts{opts_.priority, opts_.lane_class, opts_.flags};
        return prop{
            get_completion_scheduler<set_value_t>,
            EngineScheduler{opts_.resume_on_engine ? eng_ : nullptr, sch_opts}};
    }

    [[nodiscard]] static constexpr auto get_completion_signatures() noexcept
        -> completion_signatures<set_value_t(), set_error_t(Error), set_stopped_t()> {
        return {};
    }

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
    // Contract: callback mode only (ignored in CQ mode); applies only to
    // completions that enter SLC_PENDING (including T5a/T8 races), hopping out
    // of gate callback context onto an Engine worker. Synchronous fast paths,
    // immediate errors, and pre-cancel (T0/T0b/T1b/T2) deliver inline on the
    // initiator thread without an additional Engine post or thread hop
    // (preserving the caller's thread context). If slc_engine_post_node() fails,
    // any acquired lease is released and the error is delivered inline in the
    // current thread context.
    Engine*   resume_engine = nullptr;
    Priority  resume_prio   = Priority::p1_compute;
};

template <typename Rcvr>
class GateAcquireOp
    : private detail::ExecOpLifecycle<stop_token_of_t<env_of_t<Rcvr>>, GateAcquireOp<Rcvr>> {
    using Lifecycle =
        detail::ExecOpLifecycle<stop_token_of_t<env_of_t<Rcvr>>, GateAcquireOp<Rcvr>>;
    friend Lifecycle;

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

        // T0: Pre-start stop check (zero L0 / guard / fast-path touch).
        const auto st = get_stop_token(get_env(rcvr_));
        if (this->precheck_stop(st)) {
            set_stopped(std::move(rcvr_));
            return;
        }

        // T0b: Fast path (zero atomics, zero stop callback registration).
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

            // T1 / T1b: Arm lifecycle & register stop callback.
            if (!this->arm_and_register_stop(st)) {
                cq_disp_->unregister_cq_record(&cq_rec_);
                reg_guard.release();
                cq_usage_.release();
                set_stopped(std::move(rcvr_));
                return;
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
                nullptr,
                &cq_rec_,
                &tok,
                &op);
            if (rc != SLC_PENDING) {
                // T2: Synchronous completion/error.
                this->finish_sync_l0();
                cq_disp_->unregister_cq_record(&cq_rec_);
                reg_guard.release();
                cq_usage_.release();
                deliver_result(rc, tok);
                return;
            }
            // T3 / T5 / T8.
            if (this->commit_pending_and_release_initiator(op)) {
                reg_guard.release();
                cq_usage_.release();
                deliver_result(pending_ec_, pending_tok_);
            }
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

        // T1 / T1b: Arm lifecycle & register stop callback.
        if (!this->arm_and_register_stop(st)) {
            if (resume_guard_.valid()) {
                (void)resume_guard_.end();
            }
            set_stopped(std::move(rcvr_));
            return;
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
        if (rc != SLC_PENDING) {
            // T2: Synchronous completion/error.
            this->finish_sync_l0();
            if (resume_guard_.valid()) {
                (void)resume_guard_.end();
            }
            deliver_result(rc, tok);
            return;
        }
        // T3 / T5 / T8.
        if (this->commit_pending_and_release_initiator(op)) {
            this->dispatch_finalize_cb();
        }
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
        // Safe: runs on Engine worker outside IN_CALLBACK.
        self->reset_stop_cb();
        self->deliver_result(self->pending_ec_, self->pending_tok_);
    }

    void dispatch_finalize_cb() noexcept {
        if (resume_guard_.valid()) {
            const slc_engine_t eng = resume_guard_.release();
            const slc_priority_t raw_prio = to_raw_priority(
                opts_.resume_prio,
                PriorityFlags::completion_drain | PriorityFlags::scoped_slot);
            const slc_err_t post_rc = slc_engine_post_node(
                eng,
                resume_node_.raw(),
                raw_prio,
                static_cast<slc_lane_class_t>(opts_.lane_class),
                &GateAcquireOp::resume_work,
                this,
                nullptr);
            (void)slc_engine_track_op_end(eng);
            if (post_rc != SLC_OK) {
                if (pending_ec_ == SLC_OK && pending_tok_ != 0u) {
                    (void)slc_gate_release(gate_, pending_tok_);
                    pending_tok_ = 0u;
                }
                this->reset_stop_cb();
                deliver_result(post_rc, 0u);
            }
            return;
        }
        // Direct callback mode (resume_engine == nullptr).
        this->reset_stop_cb();
        deliver_result(pending_ec_, pending_tok_);
    }

    void dispatch_finalize_from_cancel() noexcept {
        if (cq_disp_ != nullptr) {
            cq_disp_->enqueue_deferred(&cq_rec_);
            return;
        }
        dispatch_finalize_cb();
    }

    static void on_gate_complete(void* ctx, slc_err_t ec, slc_lease_token_t tok) noexcept {
        auto* self = static_cast<GateAcquireOp*>(ctx);
        self->pending_ec_ = ec;
        self->pending_tok_ = tok;
        if (self->complete_from_l0()) {
            self->dispatch_finalize_cb();
        }
    }

    static void cq_dispatch(ExecCqRecord* rec, const slc_cq_event_t* ev) noexcept {
        auto* self = static_cast<detail::OwnedExecCqRecord<GateAcquireOp>*>(rec)->owner;
        if (ev == nullptr) {
            // Deferred completion from T6 on cancelling thread.
            self->reset_stop_cb();
            self->cq_usage_.release();
            self->deliver_result(self->pending_ec_, self->pending_tok_);
            return;
        }
        const slc_err_t ec = ev->op_ec;
        self->pending_ec_ = ec;
        self->pending_tok_ = (ec == SLC_OK) ? ev->lease : 0u;
        if (self->complete_from_l0()) {
            self->reset_stop_cb();
            self->cq_usage_.release();
            self->deliver_result(self->pending_ec_, self->pending_tok_);
        }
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

    [[nodiscard]] auto get_env() const noexcept {
        const ScheduleOpts sch_opts{opts_.resume_prio, opts_.lane_class, PriorityFlags::none};
        const slc_engine_t eng =
            (opts_.resume_engine != nullptr) ? opts_.resume_engine->native_handle() : nullptr;
        return prop{get_completion_scheduler<set_value_t>, EngineScheduler{eng, sch_opts}};
    }

    [[nodiscard]] static constexpr auto get_completion_signatures() noexcept
        -> completion_signatures<set_value_t(Lease), set_error_t(Error), set_stopped_t()> {
        return {};
    }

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
class PermitAcquireOp
    : private detail::ExecOpLifecycle<stop_token_of_t<env_of_t<Rcvr>>, PermitAcquireOp<GuardT, Rcvr>> {
    using Lifecycle =
        detail::ExecOpLifecycle<stop_token_of_t<env_of_t<Rcvr>>, PermitAcquireOp<GuardT, Rcvr>>;
    friend Lifecycle;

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

        // T0: Pre-start stop check (zero L0 / guard / fast-path touch).
        const auto st = get_stop_token(get_env(rcvr_));
        if (this->precheck_stop(st)) {
            set_stopped(std::move(rcvr_));
            return;
        }

        // T0b: Fast path (zero atomics, zero stop callback registration).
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

        // T1 / T1b: Arm lifecycle & register stop callback.
        if (!this->arm_and_register_stop(st)) {
            cq_disp_->unregister_cq_record(&cq_rec_);
            reg_guard.release();
            cq_usage_.release();
            set_stopped(std::move(rcvr_));
            return;
        }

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
        if (rc != SLC_PENDING) {
            // T2: Synchronous completion/error.
            this->finish_sync_l0();
            cq_disp_->unregister_cq_record(&cq_rec_);
            reg_guard.release();
            cq_usage_.release();
            deliver_result(rc, p);
            return;
        }
        // T3 / T5 / T8.
        if (this->commit_pending_and_release_initiator(op)) {
            reg_guard.release();
            cq_usage_.release();
            deliver_result(pending_ec_, pending_permit_);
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

    void deliver_result(slc_err_t rc, const slc_lane_permit_t& p) noexcept {
        if (rc == SLC_OK) {
            set_value(std::move(rcvr_), make_guard(p));
        } else if (rc == SLC_ERR_CANCELLED) {
            set_stopped(std::move(rcvr_));
        } else {
            set_error(std::move(rcvr_), from_raw_error(rc));
        }
    }

    void dispatch_finalize_from_cancel() noexcept {
        cq_disp_->enqueue_deferred(&cq_rec_);
    }

    static void cq_dispatch(ExecCqRecord* rec, const slc_cq_event_t* ev) noexcept {
        auto* self = static_cast<detail::OwnedExecCqRecord<PermitAcquireOp>*>(rec)->owner;
        if (ev == nullptr) {
            // Deferred completion from T6 on cancelling thread.
            self->reset_stop_cb();
            self->cq_usage_.release();
            self->deliver_result(self->pending_ec_, self->pending_permit_);
            return;
        }
        const slc_err_t ec = ev->op_ec;
        slc_lane_permit_t p{};
        slc_err_t decode_rc = SLC_OK;
        if (ec == SLC_OK) {
            decode_rc = slc_cq_event_extract_permit(ev, &p);
        }
        self->pending_ec_ = (ec == SLC_OK && decode_rc != SLC_OK) ? decode_rc : ec;
        self->pending_permit_ = p;
        if (self->complete_from_l0()) {
            self->reset_stop_cb();
            self->cq_usage_.release();
            self->deliver_result(self->pending_ec_, self->pending_permit_);
        }
    }

    OpStorage                                   storage_{};
    detail::OwnedExecCqRecord<PermitAcquireOp>  cq_rec_{};
    detail::ExecCqUsageGuard                    cq_usage_{};
    slc_lane_t                                  lane_ = nullptr;
    ExecutionCqDispatcher*                      cq_disp_ = nullptr;
    PermitAcquireOpts                           opts_{};
    slc_err_t                                   pending_ec_ = SLC_OK;
    slc_lane_permit_t                           pending_permit_{};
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

    [[nodiscard]] static constexpr auto get_completion_signatures() noexcept
        -> completion_signatures<set_value_t(GuardT), set_error_t(Error), set_stopped_t()> {
        return {};
    }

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
// 6. Zero-Alloc Combinators: then, upon_error, upon_stopped, let_value,
//    when_all, starts_on, continues_on
// ============================================================================

namespace detail {

template <typename Fn, typename Tuple>
struct InvokeResultFromTuple;

template <typename Fn, typename... Args>
struct InvokeResultFromTuple<Fn, std::tuple<Args...>> {
    static constexpr bool is_nothrow = std::is_nothrow_invocable_v<Fn, Args...>;
    using type = std::invoke_result_t<Fn, Args...>;
};

template <typename Sig, typename List>
struct SigListContains : std::false_type {};

template <typename Sig, typename... Sigs>
struct SigListContains<Sig, completion_signatures<Sigs...>>
    : std::bool_constant<(std::is_same_v<Sig, Sigs> || ...)> {};

template <typename List, typename Sig, bool Present = SigListContains<Sig, List>::value>
struct SigListAppendUnique;

template <typename... Sigs, typename Sig>
struct SigListAppendUnique<completion_signatures<Sigs...>, Sig, true> {
    using type = completion_signatures<Sigs...>;
};

template <typename... Sigs, typename Sig>
struct SigListAppendUnique<completion_signatures<Sigs...>, Sig, false> {
    using type = completion_signatures<Sigs..., Sig>;
};

template <typename Sig, typename List>
struct SigListPrependUnique;

template <typename Sig, typename... Sigs>
struct SigListPrependUnique<Sig, completion_signatures<Sigs...>> {
    using type = std::conditional_t<
        SigListContains<Sig, completion_signatures<Sigs...>>::value,
        completion_signatures<Sigs...>,
        completion_signatures<Sig, Sigs...>>;
};

template <typename Acc, typename List>
struct SigListMergeUnique;

template <typename Acc>
struct SigListMergeUnique<Acc, completion_signatures<>> {
    using type = Acc;
};

template <typename Acc, typename Head, typename... Tail>
struct SigListMergeUnique<Acc, completion_signatures<Head, Tail...>>
    : SigListMergeUnique<
          typename SigListAppendUnique<Acc, Head>::type,
          completion_signatures<Tail...>> {};

template <typename... Lists>
struct SigListMergeAll;

template <>
struct SigListMergeAll<> {
    using type = completion_signatures<>;
};

template <typename List>
struct SigListMergeAll<List> {
    using type = List;
};

template <typename A, typename B, typename... Rest>
struct SigListMergeAll<A, B, Rest...>
    : SigListMergeAll<typename SigListMergeUnique<A, B>::type, Rest...> {};

template <typename Sig>
struct IsValueSig : std::false_type {};

template <typename... Args>
struct IsValueSig<set_value_t(Args...)> : std::true_type {};

template <typename Sig>
struct IsErrorSig : std::false_type {};

template <typename... Args>
struct IsErrorSig<set_error_t(Args...)> : std::true_type {};

template <typename Sig>
struct IsStoppedSig : std::false_type {};

template <>
struct IsStoppedSig<set_stopped_t()> : std::true_type {};

template <template <typename> class Pred, typename List>
struct SigListHasMatch : std::false_type {};

template <template <typename> class Pred, typename... Sigs>
struct SigListHasMatch<Pred, completion_signatures<Sigs...>>
    : std::bool_constant<(Pred<Sigs>::value || ...)> {};

template <template <typename> class Pred, typename Acc, typename... Sigs>
struct SigListFilterOutImpl {
    using type = Acc;
};

template <template <typename> class Pred, typename... Kept, typename Head, typename... Tail>
struct SigListFilterOutImpl<Pred, completion_signatures<Kept...>, Head, Tail...>
    : SigListFilterOutImpl<
          Pred,
          std::conditional_t<
              Pred<Head>::value,
              completion_signatures<Kept...>,
              completion_signatures<Kept..., Head>>,
          Tail...> {};

template <template <typename> class Pred, typename List>
struct SigListFilterOut;

template <template <typename> class Pred, typename... Sigs>
struct SigListFilterOut<Pred, completion_signatures<Sigs...>>
    : SigListFilterOutImpl<Pred, completion_signatures<>, Sigs...> {};

template <template <typename> class Pred, typename Acc, typename... Sigs>
struct SigListFilterKeepImpl {
    using type = Acc;
};

template <template <typename> class Pred, typename... Kept, typename Head, typename... Tail>
struct SigListFilterKeepImpl<Pred, completion_signatures<Kept...>, Head, Tail...>
    : SigListFilterKeepImpl<
          Pred,
          std::conditional_t<
              Pred<Head>::value,
              completion_signatures<Kept..., Head>,
              completion_signatures<Kept...>>,
          Tail...> {};

template <template <typename> class Pred, typename List>
struct SigListFilterKeep;

template <template <typename> class Pred, typename... Sigs>
struct SigListFilterKeep<Pred, completion_signatures<Sigs...>>
    : SigListFilterKeepImpl<Pred, completion_signatures<>, Sigs...> {};

template <typename Tuple>
struct TupleToValueSigOnly;

template <typename... Ts>
struct TupleToValueSigOnly<std::tuple<Ts...>> {
    using type = completion_signatures<set_value_t(Ts...)>;
};

template <typename... Ts>
struct TypeList {};

template <typename T, typename List>
struct TypeListContains : std::false_type {};

template <typename T, typename... Ts>
struct TypeListContains<T, TypeList<Ts...>>
    : std::bool_constant<(std::is_same_v<T, Ts> || ...)> {};

template <typename List, typename T, bool Present = TypeListContains<T, List>::value>
struct TypeListAppendUnique;

template <typename... Ts, typename T>
struct TypeListAppendUnique<TypeList<Ts...>, T, true> {
    using type = TypeList<Ts...>;
};

template <typename... Ts, typename T>
struct TypeListAppendUnique<TypeList<Ts...>, T, false> {
    using type = TypeList<Ts..., T>;
};

template <typename Acc, typename... Sigs>
struct ExtractErrorTypesImpl {
    using type = Acc;
};

template <typename Acc, typename E, typename... Tail>
struct ExtractErrorTypesImpl<Acc, set_error_t(E), Tail...>
    : ExtractErrorTypesImpl<
          typename TypeListAppendUnique<Acc, std::remove_cvref_t<E>>::type,
          Tail...> {};

template <typename Acc, typename Head, typename... Tail>
struct ExtractErrorTypesImpl<Acc, Head, Tail...>
    : ExtractErrorTypesImpl<Acc, Tail...> {};

template <typename Sigs>
struct ErrorTypesOfSigs;

template <typename... Sigs>
struct ErrorTypesOfSigs<completion_signatures<Sigs...>>
    : ExtractErrorTypesImpl<TypeList<>, Sigs...> {};

template <typename... Ts>
struct MaxSizeOf;

template <>
struct MaxSizeOf<> {
    static constexpr std::size_t value = 1u;
};

template <typename T>
struct MaxSizeOf<T> {
    static constexpr std::size_t value = sizeof(T);
};

template <typename T, typename... Rest>
struct MaxSizeOf<T, Rest...> {
    static constexpr std::size_t rest_v = MaxSizeOf<Rest...>::value;
    static constexpr std::size_t value = (sizeof(T) > rest_v) ? sizeof(T) : rest_v;
};

template <typename... Ts>
struct MaxAlignOf;

template <>
struct MaxAlignOf<> {
    static constexpr std::size_t value = 1u;
};

template <typename T>
struct MaxAlignOf<T> {
    static constexpr std::size_t value = alignof(T);
};

template <typename T, typename... Rest>
struct MaxAlignOf<T, Rest...> {
    static constexpr std::size_t rest_v = MaxAlignOf<Rest...>::value;
    static constexpr std::size_t value = (alignof(T) > rest_v) ? alignof(T) : rest_v;
};

template <typename T, typename... Ts>
struct TypeIndexOf;

template <typename T, typename... Rest>
struct TypeIndexOf<T, T, Rest...> : std::integral_constant<std::size_t, 0u> {};

template <typename T, typename Head, typename... Rest>
struct TypeIndexOf<T, Head, Rest...>
    : std::integral_constant<std::size_t, 1u + TypeIndexOf<T, Rest...>::value> {};

// Zero-alloc, -fno-exceptions/-fno-rtti tagged storage for heterogeneous error types.
template <typename List>
class ErrorStorage;

template <>
class ErrorStorage<TypeList<>> {
public:
    ErrorStorage() noexcept = default;
    ErrorStorage(const ErrorStorage&) = delete;
    ErrorStorage& operator=(const ErrorStorage&) = delete;
    ErrorStorage(ErrorStorage&&) = delete;
    ErrorStorage& operator=(ErrorStorage&&) = delete;
    ~ErrorStorage() noexcept = default;

    void reset() noexcept {}

    template <typename Fn>
    void visit(Fn&&) noexcept {}
};

template <typename... Es>
class ErrorStorage<TypeList<Es...>> {
    static constexpr std::size_t kCount = sizeof...(Es);
    static constexpr std::size_t kMaxSize = MaxSizeOf<Es...>::value;
    static constexpr std::size_t kMaxAlign = MaxAlignOf<Es...>::value;

    template <std::size_t I, typename T, typename... Rest>
    void destroy_at(std::size_t idx) noexcept {
        if (idx == I) {
            std::launder(reinterpret_cast<T*>(raw_))->~T();
        } else if constexpr (sizeof...(Rest) > 0u) {
            destroy_at<I + 1u, Rest...>(idx);
        }
    }

    template <std::size_t I, typename Fn, typename T, typename... Rest>
    void visit_at(std::size_t idx, Fn&& fn) noexcept {
        if (idx == I) {
            fn(std::move(*std::launder(reinterpret_cast<T*>(raw_))));
        } else if constexpr (sizeof...(Rest) > 0u) {
            visit_at<I + 1u, Fn, Rest...>(idx, std::forward<Fn>(fn));
        }
    }

public:
    ErrorStorage() noexcept = default;
    ErrorStorage(const ErrorStorage&) = delete;
    ErrorStorage& operator=(const ErrorStorage&) = delete;
    ErrorStorage(ErrorStorage&&) = delete;
    ErrorStorage& operator=(ErrorStorage&&) = delete;
    ~ErrorStorage() noexcept { reset(); }

    void reset() noexcept {
        if (index_ < kCount) {
            const std::size_t cur = index_;
            index_ = kCount;
            destroy_at<0u, Es...>(cur);
        }
    }

    template <typename E>
        requires TypeListContains<std::remove_cvref_t<E>, TypeList<Es...>>::value
    std::remove_cvref_t<E>& emplace(E&& e) noexcept(
        std::is_nothrow_constructible_v<std::remove_cvref_t<E>, E&&>) {
        using DecayedE = std::remove_cvref_t<E>;
        reset();
        DecayedE* p = ::new (static_cast<void*>(raw_)) DecayedE(std::forward<E>(e));
        index_ = TypeIndexOf<DecayedE, Es...>::value;
        return *p;
    }

    template <typename Fn>
    void visit(Fn&& fn) noexcept {
        if (index_ < kCount) {
            visit_at<0u, Fn, Es...>(index_, std::forward<Fn>(fn));
        }
    }

private:
    alignas(kMaxAlign) unsigned char raw_[kMaxSize]{};
    std::size_t index_ = kCount;
};

template <typename Ret>
struct ValueSigFor {
    using type = set_value_t(Ret);
};

template <>
struct ValueSigFor<void> {
    using type = set_value_t();
};

template <typename PrevSigs, typename Fn, typename ValTuple>
struct ThenSigs {
    using Ret = typename InvokeResultFromTuple<Fn, ValTuple>::type;
    using AddedSig = typename ValueSigFor<Ret>::type;
    using WithoutValue = typename SigListFilterOut<IsValueSig, PrevSigs>::type;
    using type = typename SigListPrependUnique<AddedSig, WithoutValue>::type;
};

template <typename PrevSigs, typename Fn, bool HasError = SigListHasMatch<IsErrorSig, PrevSigs>::value>
struct UponErrorSigs {
    using type = PrevSigs;
};

template <typename PrevSigs, typename Fn>
struct UponErrorSigs<PrevSigs, Fn, true> {
    using Ret = std::invoke_result_t<Fn, Error>;
    using AddedSig = typename ValueSigFor<Ret>::type;
    using WithoutError = typename SigListFilterOut<IsErrorSig, PrevSigs>::type;
    using type = typename SigListAppendUnique<WithoutError, AddedSig>::type;
};

template <typename PrevSigs, typename Fn, bool HasStopped = SigListHasMatch<IsStoppedSig, PrevSigs>::value>
struct UponStoppedSigs {
    using type = PrevSigs;
};

template <typename PrevSigs, typename Fn>
struct UponStoppedSigs<PrevSigs, Fn, true> {
    using Ret = std::invoke_result_t<Fn>;
    using AddedSig = typename ValueSigFor<Ret>::type;
    using WithoutStopped = typename SigListFilterOut<IsStoppedSig, PrevSigs>::type;
    using type = typename SigListAppendUnique<WithoutStopped, AddedSig>::type;
};

// --- then ---

template <typename Rcvr, typename Fn>
struct ThenReceiver {
    using receiver_concept = receiver_t;

    Rcvr rcvr;
    Fn   fn;

    [[nodiscard]] constexpr env_of_t<Rcvr> get_env() const noexcept {
        return ::sluice::execution::get_env(rcvr);
    }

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

    template <typename E>
    void set_error(E&& e) && noexcept {
        ::sluice::execution::set_error(std::move(rcvr), std::forward<E>(e));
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

    ThenSender(PrevSndr prev, Fn fn) noexcept(
        std::is_nothrow_move_constructible_v<PrevSndr> &&
        std::is_nothrow_move_constructible_v<Fn>)
        : prev_(std::move(prev)), fn_(std::move(fn)) {}

    [[nodiscard]] static constexpr auto get_completion_signatures() noexcept {
        return get_completion_signatures(empty_env{});
    }

    template <typename Env>
    [[nodiscard]] static constexpr auto get_completion_signatures(Env&&) noexcept {
        using CleanEnv = std::remove_cvref_t<Env>;
        using PrevSigs = CompletionSigsOf<PrevSndr, CleanEnv>;
        using ValTuple = ValueTupleOf<PrevSndr, CleanEnv>;
        return typename ThenSigs<PrevSigs, Fn, ValTuple>::type{};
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
    [[nodiscard]] friend auto operator|(S&& sndr, ThenAdaptor&& ad) noexcept(
        std::is_nothrow_constructible_v<std::remove_cvref_t<S>, S&&> &&
        std::is_nothrow_move_constructible_v<Fn>) {
        static_assert(
            InvokeResultFromTuple<Fn, ValueTupleOf<std::remove_cvref_t<S>>>::is_nothrow,
            "sluice::execution::then callable must be noexcept for sender's value types");
        return ThenSender<std::remove_cvref_t<S>, Fn>(
            std::forward<S>(sndr), std::move(ad.fn));
    }

    template <sender S>
        requires std::is_copy_constructible_v<Fn>
    [[nodiscard]] friend auto operator|(S&& sndr, const ThenAdaptor& ad) noexcept(
        std::is_nothrow_constructible_v<std::remove_cvref_t<S>, S&&> &&
        std::is_nothrow_copy_constructible_v<Fn>) {
        static_assert(
            InvokeResultFromTuple<Fn, ValueTupleOf<std::remove_cvref_t<S>>>::is_nothrow,
            "sluice::execution::then callable must be noexcept for sender's value types");
        return ThenSender<std::remove_cvref_t<S>, Fn>(
            std::forward<S>(sndr), ad.fn);
    }
};

// --- upon_error ---

template <typename Rcvr, typename Fn>
struct UponErrorReceiver {
    using receiver_concept = receiver_t;

    Rcvr rcvr;
    Fn   fn;

    [[nodiscard]] constexpr env_of_t<Rcvr> get_env() const noexcept {
        return ::sluice::execution::get_env(rcvr);
    }

    template <typename... Args>
    void set_value(Args&&... args) && noexcept {
        ::sluice::execution::set_value(std::move(rcvr), std::forward<Args>(args)...);
    }

    void set_error(Error e) && noexcept {
        static_assert(std::is_nothrow_invocable_v<Fn, Error>,
                      "sluice::execution::upon_error callable must be noexcept");
        using Ret = std::invoke_result_t<Fn, Error>;
        if constexpr (std::is_void_v<Ret>) {
            std::move(fn)(std::move(e));
            ::sluice::execution::set_value(std::move(rcvr));
        } else {
            ::sluice::execution::set_value(std::move(rcvr), std::move(fn)(std::move(e)));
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

    UponErrorSender(PrevSndr prev, Fn fn) noexcept(
        std::is_nothrow_move_constructible_v<PrevSndr> &&
        std::is_nothrow_move_constructible_v<Fn>)
        : prev_(std::move(prev)), fn_(std::move(fn)) {}

    [[nodiscard]] static constexpr auto get_completion_signatures() noexcept {
        return get_completion_signatures(empty_env{});
    }

    template <typename Env>
    [[nodiscard]] static constexpr auto get_completion_signatures(Env&&) noexcept {
        using PrevSigs = CompletionSigsOf<PrevSndr, std::remove_cvref_t<Env>>;
        return typename UponErrorSigs<PrevSigs, Fn>::type{};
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
    [[nodiscard]] friend auto operator|(S&& sndr, UponErrorAdaptor&& ad) noexcept(
        std::is_nothrow_constructible_v<std::remove_cvref_t<S>, S&&> &&
        std::is_nothrow_move_constructible_v<Fn>) {
        static_assert(std::is_nothrow_invocable_v<Fn, Error>,
                      "sluice::execution::upon_error callable must be noexcept(Error)");
        return UponErrorSender<std::remove_cvref_t<S>, Fn>(
            std::forward<S>(sndr), std::move(ad.fn));
    }

    template <sender S>
        requires std::is_copy_constructible_v<Fn>
    [[nodiscard]] friend auto operator|(S&& sndr, const UponErrorAdaptor& ad) noexcept(
        std::is_nothrow_constructible_v<std::remove_cvref_t<S>, S&&> &&
        std::is_nothrow_copy_constructible_v<Fn>) {
        static_assert(std::is_nothrow_invocable_v<Fn, Error>,
                      "sluice::execution::upon_error callable must be noexcept(Error)");
        return UponErrorSender<std::remove_cvref_t<S>, Fn>(
            std::forward<S>(sndr), ad.fn);
    }
};

// --- upon_stopped ---

template <typename Rcvr, typename Fn>
struct UponStoppedReceiver {
    using receiver_concept = receiver_t;

    Rcvr rcvr;
    Fn   fn;

    [[nodiscard]] constexpr env_of_t<Rcvr> get_env() const noexcept {
        return ::sluice::execution::get_env(rcvr);
    }

    template <typename... Args>
    void set_value(Args&&... args) && noexcept {
        ::sluice::execution::set_value(std::move(rcvr), std::forward<Args>(args)...);
    }

    template <typename E>
    void set_error(E&& e) && noexcept {
        ::sluice::execution::set_error(std::move(rcvr), std::forward<E>(e));
    }

    void set_stopped() && noexcept {
        static_assert(std::is_nothrow_invocable_v<Fn>,
                      "sluice::execution::upon_stopped callable must be noexcept()");
        using Ret = std::invoke_result_t<Fn>;
        if constexpr (std::is_void_v<Ret>) {
            std::move(fn)();
            ::sluice::execution::set_value(std::move(rcvr));
        } else {
            ::sluice::execution::set_value(std::move(rcvr), std::move(fn)());
        }
    }
};

template <typename PrevSndr, typename Fn, typename Rcvr>
class UponStoppedOp {
public:
    using operation_state_concept = operation_state_t;
    using InnerRcvr = UponStoppedReceiver<Rcvr, Fn>;
    using InnerOp   = decltype(connect(std::declval<PrevSndr>(), std::declval<InnerRcvr>()));

    UponStoppedOp(PrevSndr&& prev, Fn&& fn, Rcvr&& rcvr) noexcept
        : inner_(connect(std::move(prev), InnerRcvr{std::move(rcvr), std::move(fn)})) {}

    UponStoppedOp(const UponStoppedOp&) = delete;
    UponStoppedOp& operator=(const UponStoppedOp&) = delete;
    UponStoppedOp(UponStoppedOp&&) = delete;
    UponStoppedOp& operator=(UponStoppedOp&&) = delete;

    void start() noexcept {
        ::sluice::execution::start(inner_);
    }

private:
    InnerOp inner_;
};

template <typename PrevSndr, typename Fn>
class UponStoppedSender {
public:
    using sender_concept = sender_t;

    UponStoppedSender(PrevSndr prev, Fn fn) noexcept(
        std::is_nothrow_move_constructible_v<PrevSndr> &&
        std::is_nothrow_move_constructible_v<Fn>)
        : prev_(std::move(prev)), fn_(std::move(fn)) {}

    [[nodiscard]] static constexpr auto get_completion_signatures() noexcept {
        return get_completion_signatures(empty_env{});
    }

    template <typename Env>
    [[nodiscard]] static constexpr auto get_completion_signatures(Env&&) noexcept {
        using PrevSigs = CompletionSigsOf<PrevSndr, std::remove_cvref_t<Env>>;
        return typename UponStoppedSigs<PrevSigs, Fn>::type{};
    }

    template <receiver R>
    [[nodiscard]] UponStoppedOp<PrevSndr, Fn, std::remove_cvref_t<R>> connect(R&& r) && noexcept {
        return UponStoppedOp<PrevSndr, Fn, std::remove_cvref_t<R>>(
            std::move(prev_), std::move(fn_), std::forward<R>(r));
    }

private:
    PrevSndr prev_;
    Fn       fn_;
};

template <typename Fn>
struct UponStoppedAdaptor {
    Fn fn;

    template <sender S>
    [[nodiscard]] friend auto operator|(S&& sndr, UponStoppedAdaptor&& ad) noexcept(
        std::is_nothrow_constructible_v<std::remove_cvref_t<S>, S&&> &&
        std::is_nothrow_move_constructible_v<Fn>) {
        static_assert(std::is_nothrow_invocable_v<Fn>,
                      "sluice::execution::upon_stopped callable must be noexcept()");
        return UponStoppedSender<std::remove_cvref_t<S>, Fn>(
            std::forward<S>(sndr), std::move(ad.fn));
    }

    template <sender S>
        requires std::is_copy_constructible_v<Fn>
    [[nodiscard]] friend auto operator|(S&& sndr, const UponStoppedAdaptor& ad) noexcept(
        std::is_nothrow_constructible_v<std::remove_cvref_t<S>, S&&> &&
        std::is_nothrow_copy_constructible_v<Fn>) {
        static_assert(std::is_nothrow_invocable_v<Fn>,
                      "sluice::execution::upon_stopped callable must be noexcept()");
        return UponStoppedSender<std::remove_cvref_t<S>, Fn>(
            std::forward<S>(sndr), ad.fn);
    }
};

// --- let_value (P2300 lvalue-ref lifetime rule + move-only Lease/PermitGuard fallback) ---

template <typename Fn, typename... Args>
struct LazyInvokeResult {
    using type = std::invoke_result_t<Fn, Args...>;
};

template <typename Fn, typename Tuple>
struct LetValueInvokeTraits;

template <typename Fn, typename... Args>
struct LetValueInvokeTraits<Fn, std::tuple<Args...>> {
    static constexpr bool by_ref_nothrow = std::is_nothrow_invocable_v<Fn, Args&...>;
    static constexpr bool by_val_nothrow = std::is_nothrow_invocable_v<Fn, Args&&...>;
    static constexpr bool is_valid = by_ref_nothrow || by_val_nothrow;
    static constexpr bool use_ref = by_ref_nothrow;

    using next_sender_t = std::remove_cvref_t<typename std::conditional_t<
        by_ref_nothrow,
        LazyInvokeResult<Fn, Args&...>,
        LazyInvokeResult<Fn, Args&&...>>::type>;
};

template <typename PrevSndr, typename Fn, typename Rcvr>
class LetValueOp {
    using ParentEnv = std::remove_cvref_t<env_of_t<Rcvr>>;
    using ValTuple  = ValueTupleOf<PrevSndr, ParentEnv>;
    using Traits    = LetValueInvokeTraits<Fn, ValTuple>;
    using NextSndr  = typename Traits::next_sender_t;
    using NextOp    = decltype(connect(std::declval<NextSndr>(), std::declval<Rcvr>()));

    struct PrevReceiver {
        using receiver_concept = receiver_t;
        LetValueOp* op;

        [[nodiscard]] constexpr env_of_t<Rcvr> get_env() const noexcept {
            return ::sluice::execution::get_env(op->rcvr_);
        }

        template <typename... Args>
        void set_value(Args&&... args) && noexcept {
            static_assert(Traits::is_valid,
                          "sluice::execution::let_value callable must be noexcept");
            LetValueOp* const self = op;
            self->args_.emplace(std::forward<Args>(args)...);
            self->next_op_.emplace_with([self]() noexcept {
                auto make_next = [&self]() noexcept {
                    if constexpr (Traits::use_ref) {
                        return std::apply(
                            [&self](auto&... xs) noexcept {
                                return std::move(self->fn_)(xs...);
                            },
                            self->args_.get());
                    } else {
                        return std::apply(
                            [&self](auto&&... xs) noexcept {
                                return std::move(self->fn_)(
                                    std::forward<decltype(xs)>(xs)...);
                            },
                            self->args_.take());
                    }
                };
                NextSndr next_sndr = make_next();
                return connect(std::move(next_sndr), std::move(self->rcvr_));
            });
            ::sluice::execution::start(self->next_op_.get());
        }

        template <typename E>
        void set_error(E&& e) && noexcept {
            ::sluice::execution::set_error(std::move(op->rcvr_), std::forward<E>(e));
        }

        void set_stopped() && noexcept {
            ::sluice::execution::set_stopped(std::move(op->rcvr_));
        }
    };

    using PrevOp = decltype(connect(std::declval<PrevSndr>(), std::declval<PrevReceiver>()));

public:
    using operation_state_concept = operation_state_t;

    LetValueOp(PrevSndr&& prev, Fn&& fn, Rcvr&& rcvr) noexcept
        : rcvr_(std::move(rcvr)),
          fn_(std::move(fn)),
          prev_op_(connect(std::move(prev), PrevReceiver{this})) {}

    LetValueOp(const LetValueOp&) = delete;
    LetValueOp& operator=(const LetValueOp&) = delete;
    LetValueOp(LetValueOp&&) = delete;
    LetValueOp& operator=(LetValueOp&&) = delete;

    void start() noexcept {
        ::sluice::execution::start(prev_op_);
    }

private:
    Rcvr                  rcvr_;
    Fn                    fn_;
    SlotStorage<ValTuple> args_{};
    SlotStorage<NextOp>   next_op_{};
    PrevOp                prev_op_;
};

template <typename PrevSndr, typename Fn>
class LetValueSender {
public:
    using sender_concept = sender_t;

    LetValueSender(PrevSndr prev, Fn fn) noexcept(
        std::is_nothrow_move_constructible_v<PrevSndr> &&
        std::is_nothrow_move_constructible_v<Fn>)
        : prev_(std::move(prev)), fn_(std::move(fn)) {}

    [[nodiscard]] static constexpr auto get_completion_signatures() noexcept {
        return get_completion_signatures(empty_env{});
    }

    template <typename Env>
    [[nodiscard]] static constexpr auto get_completion_signatures(Env&&) noexcept {
        using CleanEnv = std::remove_cvref_t<Env>;
        using PrevSigs = CompletionSigsOf<PrevSndr, CleanEnv>;
        using PrevNonValueSigs = typename SigListFilterOut<IsValueSig, PrevSigs>::type;
        using PrevValTuple = ValueTupleOf<PrevSndr, CleanEnv>;
        using NextSndr = typename LetValueInvokeTraits<Fn, PrevValTuple>::next_sender_t;
        using NextSigs = CompletionSigsOf<NextSndr, CleanEnv>;
        return typename SigListMergeUnique<NextSigs, PrevNonValueSigs>::type{};
    }

    template <receiver R>
    [[nodiscard]] LetValueOp<PrevSndr, Fn, std::remove_cvref_t<R>> connect(R&& r) && noexcept {
        return LetValueOp<PrevSndr, Fn, std::remove_cvref_t<R>>(
            std::move(prev_), std::move(fn_), std::forward<R>(r));
    }

private:
    PrevSndr prev_;
    Fn       fn_;
};

template <typename Fn>
struct LetValueAdaptor {
    Fn fn;

    template <sender S>
    [[nodiscard]] friend auto operator|(S&& sndr, LetValueAdaptor&& ad) noexcept(
        std::is_nothrow_constructible_v<std::remove_cvref_t<S>, S&&> &&
        std::is_nothrow_move_constructible_v<Fn>) {
        using ValTuple = ValueTupleOf<std::remove_cvref_t<S>>;
        static_assert(LetValueInvokeTraits<Fn, ValTuple>::is_valid,
                      "sluice::execution::let_value callable must be noexcept and return a sender");
        return LetValueSender<std::remove_cvref_t<S>, Fn>(
            std::forward<S>(sndr), std::move(ad.fn));
    }

    template <sender S>
        requires std::is_copy_constructible_v<Fn>
    [[nodiscard]] friend auto operator|(S&& sndr, const LetValueAdaptor& ad) noexcept(
        std::is_nothrow_constructible_v<std::remove_cvref_t<S>, S&&> &&
        std::is_nothrow_copy_constructible_v<Fn>) {
        using ValTuple = ValueTupleOf<std::remove_cvref_t<S>>;
        static_assert(LetValueInvokeTraits<Fn, ValTuple>::is_valid,
                      "sluice::execution::let_value callable must be noexcept and return a sender");
        return LetValueSender<std::remove_cvref_t<S>, Fn>(
            std::forward<S>(sndr), ad.fn);
    }
};

// --- when_all (variadic N >= 1, 0-alloc, sibling stop propagation) ---

template <typename Rcvr, typename IndexSeq, typename... Sndrs>
class WhenAllOp;

template <typename Rcvr, std::size_t... Is, typename... Sndrs>
class WhenAllOp<Rcvr, std::index_sequence<Is...>, Sndrs...> {
    using ParentEnv    = std::remove_cvref_t<env_of_t<Rcvr>>;
    using ParentST     = stop_token_of_t<ParentEnv>;
    using ChildEnv     = OverrideStopTokenEnv<ParentEnv>;
    using AllChildSigs = typename SigListMergeAll<CompletionSigsOf<Sndrs, ChildEnv>...>::type;
    using ErrorList    = typename ErrorTypesOfSigs<AllChildSigs>::type;

    struct ForwardStop {
        inplace_stop_source* src;
        void operator()() const noexcept {
            (void)src->request_stop();
        }
    };

    template <std::size_t I>
    struct ChildReceiver {
        using receiver_concept = receiver_t;
        WhenAllOp* op;

        [[nodiscard]] constexpr ChildEnv get_env() const noexcept {
            return ChildEnv{
                op->stop_src_.get_token(),
                ::sluice::execution::get_env(op->rcvr_)};
        }

        template <typename... Args>
        void set_value(Args&&... args) && noexcept {
            std::get<I>(op->values_).emplace(std::forward<Args>(args)...);
            op->complete_one();
        }

        template <typename E>
        void set_error(E&& e) && noexcept {
            uint8_t expected = 0u;
            if (op->error_claimed_.compare_exchange_strong(
                    expected, 1u, std::memory_order_acq_rel, std::memory_order_acquire)) {
                op->first_error_.emplace(std::forward<E>(e));
            }
            (void)op->stop_src_.request_stop();
            op->complete_one();
        }

        void set_stopped() && noexcept {
            op->stopped_seen_.store(1u, std::memory_order_release);
            (void)op->stop_src_.request_stop();
            op->complete_one();
        }
    };

    template <std::size_t I>
    using ChildOpT = decltype(
        connect(std::declval<std::tuple_element_t<I, std::tuple<Sndrs...>>>(),
                std::declval<ChildReceiver<I>>()));

    using OpsPack = ImmovableOpPack<std::index_sequence<Is...>, ChildOpT<Is>...>;

public:
    using operation_state_concept = operation_state_t;

    WhenAllOp(std::tuple<Sndrs...>&& sndrs, Rcvr&& rcvr) noexcept
        : rcvr_(std::move(rcvr)),
          ops_([this, &sndrs]() noexcept {
              return connect(std::get<Is>(std::move(sndrs)), ChildReceiver<Is>{this});
          }...) {}

    WhenAllOp(const WhenAllOp&) = delete;
    WhenAllOp& operator=(const WhenAllOp&) = delete;
    WhenAllOp(WhenAllOp&&) = delete;
    WhenAllOp& operator=(WhenAllOp&&) = delete;

    void start() noexcept {
        const auto parent_st = get_stop_token(get_env(rcvr_));
        parent_stop_cb_.emplace(parent_st, ForwardStop{&stop_src_});
        (::sluice::execution::start(ops_.template get<Is>()), ...);
        // Release initiator guard (ensures no premature finish while starting children).
        complete_one();
    }

private:
    void complete_one() noexcept {
        if (remaining_.fetch_sub(1u, std::memory_order_acq_rel) == 1u) {
            finish();
        }
    }

    void finish() noexcept {
        // Detach (and wait for any concurrent ForwardStop) BEFORE delivering or destroying stop_src_.
        parent_stop_cb_.reset();
        if (error_claimed_.load(std::memory_order_acquire) != 0u) {
            first_error_.visit([this](auto&& err) noexcept {
                ::sluice::execution::set_error(
                    std::move(rcvr_), std::forward<decltype(err)>(err));
            });
            return;
        }
        if (stopped_seen_.load(std::memory_order_acquire) != 0u) {
            ::sluice::execution::set_stopped(std::move(rcvr_));
            return;
        }
        auto flat = std::tuple_cat(std::get<Is>(values_).take()...);
        std::apply(
            [this](auto&&... vals) noexcept {
                ::sluice::execution::set_value(
                    std::move(rcvr_), std::forward<decltype(vals)>(vals)...);
            },
            std::move(flat));
    }

    Rcvr                                                     rcvr_;
    inplace_stop_source                                      stop_src_{};
    SLUICE_EXEC_NO_UNIQUE_ADDRESS StopCallbackSlot<ParentST, ForwardStop> parent_stop_cb_{};
    std::tuple<SlotStorage<ValueTupleOf<Sndrs, ChildEnv>>...> values_{};
    std::atomic<uint32_t>                                    remaining_{
        static_cast<uint32_t>(sizeof...(Sndrs) + 1u)};
    std::atomic<uint8_t>                                     error_claimed_{0u};
    std::atomic<uint8_t>                                     stopped_seen_{0u};
    ErrorStorage<ErrorList>                                  first_error_{};
    OpsPack                                                  ops_;
};

template <typename... Sndrs>
class WhenAllSender {
public:
    using sender_concept = sender_t;

    explicit WhenAllSender(Sndrs... sndrs) noexcept(
        (std::is_nothrow_move_constructible_v<Sndrs> && ...))
        : sndrs_(std::move(sndrs)...) {}

    [[nodiscard]] static constexpr auto get_completion_signatures() noexcept {
        return get_completion_signatures(empty_env{});
    }

    template <typename Env>
    [[nodiscard]] static constexpr auto get_completion_signatures(Env&&) noexcept {
        using ChildEnv = OverrideStopTokenEnv<std::remove_cvref_t<Env>>;
        using FlatTuple = decltype(std::tuple_cat(std::declval<ValueTupleOf<Sndrs, ChildEnv>>()...));
        using ValueSig = typename TupleToValueSigOnly<FlatTuple>::type;
        using AllChildSigs = typename SigListMergeAll<CompletionSigsOf<Sndrs, ChildEnv>...>::type;
        using NonValueSigs = typename SigListFilterOut<IsValueSig, AllChildSigs>::type;
        using WithStopped = typename SigListAppendUnique<NonValueSigs, set_stopped_t()>::type;
        return typename SigListMergeUnique<ValueSig, WithStopped>::type{};
    }

    template <receiver R>
    [[nodiscard]] auto connect(R&& r) && noexcept
        -> WhenAllOp<std::remove_cvref_t<R>, std::index_sequence_for<Sndrs...>, Sndrs...> {
        return WhenAllOp<std::remove_cvref_t<R>, std::index_sequence_for<Sndrs...>, Sndrs...>(
            std::move(sndrs_), std::forward<R>(r));
    }

private:
    std::tuple<Sndrs...> sndrs_;
};

// --- continues_on ---

template <typename PrevSndr, typename Sch, typename Rcvr>
class ContinuesOnOp {
    using ParentEnv = std::remove_cvref_t<env_of_t<Rcvr>>;
    using ValTuple  = ValueTupleOf<PrevSndr, ParentEnv>;
    using PrevSigs  = CompletionSigsOf<PrevSndr, ParentEnv>;
    using ErrorList = typename ErrorTypesOfSigs<PrevSigs>::type;

    enum class Kind : uint8_t { none = 0u, value = 1u, error = 2u, stopped = 3u };

    struct SchReceiver {
        using receiver_concept = receiver_t;
        ContinuesOnOp* op;

        [[nodiscard]] constexpr env_of_t<Rcvr> get_env() const noexcept {
            return ::sluice::execution::get_env(op->rcvr_);
        }

        void set_value() && noexcept {
            ContinuesOnOp* const self = op;
            switch (self->kind_) {
                case Kind::value: {
                    auto v = self->val_.take();
                    std::apply(
                        [self](auto&&... xs) noexcept {
                            ::sluice::execution::set_value(
                                std::move(self->rcvr_),
                                std::forward<decltype(xs)>(xs)...);
                        },
                        std::move(v));
                    break;
                }
                case Kind::error:
                    self->err_.visit([self](auto&& e) noexcept {
                        ::sluice::execution::set_error(
                            std::move(self->rcvr_), std::forward<decltype(e)>(e));
                    });
                    break;
                case Kind::stopped:
                case Kind::none:
                    ::sluice::execution::set_stopped(std::move(self->rcvr_));
                    break;
            }
        }

        template <typename E>
        void set_error(E&& e) && noexcept {
            ::sluice::execution::set_error(std::move(op->rcvr_), std::forward<E>(e));
        }

        void set_stopped() && noexcept {
            ::sluice::execution::set_stopped(std::move(op->rcvr_));
        }
    };

    struct PrevReceiver {
        using receiver_concept = receiver_t;
        ContinuesOnOp* op;

        [[nodiscard]] constexpr env_of_t<Rcvr> get_env() const noexcept {
            return ::sluice::execution::get_env(op->rcvr_);
        }

        template <typename... Args>
        void set_value(Args&&... args) && noexcept {
            op->val_.emplace(std::forward<Args>(args)...);
            op->kind_ = Kind::value;
            op->start_scheduler_hop();
        }

        template <typename E>
        void set_error(E&& e) && noexcept {
            op->err_.emplace(std::forward<E>(e));
            op->kind_ = Kind::error;
            op->start_scheduler_hop();
        }

        void set_stopped() && noexcept {
            op->kind_ = Kind::stopped;
            op->start_scheduler_hop();
        }
    };

    using SchSndr = decltype(schedule_cpo(std::declval<const Sch&>()));
    using SchOp   = decltype(connect(std::declval<SchSndr>(), std::declval<SchReceiver>()));
    using PrevOp  = decltype(connect(std::declval<PrevSndr>(), std::declval<PrevReceiver>()));

public:
    using operation_state_concept = operation_state_t;

    ContinuesOnOp(PrevSndr&& prev, Sch sch, Rcvr&& rcvr) noexcept
        : rcvr_(std::move(rcvr)),
          sch_(std::move(sch)),
          prev_op_(connect(std::move(prev), PrevReceiver{this})) {}

    ContinuesOnOp(const ContinuesOnOp&) = delete;
    ContinuesOnOp& operator=(const ContinuesOnOp&) = delete;
    ContinuesOnOp(ContinuesOnOp&&) = delete;
    ContinuesOnOp& operator=(ContinuesOnOp&&) = delete;

    void start() noexcept {
        ::sluice::execution::start(prev_op_);
    }

private:
    void start_scheduler_hop() noexcept {
        sch_op_.emplace_with([this]() noexcept {
            return connect(schedule_cpo(sch_), SchReceiver{this});
        });
        ::sluice::execution::start(sch_op_.get());
    }

    Rcvr                    rcvr_;
    Sch                     sch_;
    Kind                    kind_ = Kind::none;
    ErrorStorage<ErrorList> err_{};
    SlotStorage<ValTuple>   val_{};
    SlotStorage<SchOp>      sch_op_{};
    PrevOp                  prev_op_;
};

template <typename PrevSndr, typename Sch>
class ContinuesOnSender {
public:
    using sender_concept = sender_t;

    ContinuesOnSender(PrevSndr prev, Sch sch) noexcept(
        std::is_nothrow_move_constructible_v<PrevSndr> &&
        std::is_nothrow_move_constructible_v<Sch>)
        : prev_(std::move(prev)), sch_(std::move(sch)) {}

    [[nodiscard]] constexpr auto get_env() const noexcept {
        return prop{get_completion_scheduler<set_value_t>, sch_};
    }

    [[nodiscard]] static constexpr auto get_completion_signatures() noexcept {
        return get_completion_signatures(empty_env{});
    }

    template <typename Env>
    [[nodiscard]] static constexpr auto get_completion_signatures(Env&&) noexcept {
        using CleanEnv = std::remove_cvref_t<Env>;
        using PrevSigs = CompletionSigsOf<PrevSndr, CleanEnv>;
        using SchSndr  = decltype(schedule_cpo(std::declval<const Sch&>()));
        using SchSigs  = CompletionSigsOf<SchSndr, CleanEnv>;
        using SchNonValueSigs = typename SigListFilterOut<IsValueSig, SchSigs>::type;
        return typename SigListMergeUnique<PrevSigs, SchNonValueSigs>::type{};
    }

    template <receiver R>
    [[nodiscard]] ContinuesOnOp<PrevSndr, Sch, std::remove_cvref_t<R>> connect(R&& r) && noexcept {
        return ContinuesOnOp<PrevSndr, Sch, std::remove_cvref_t<R>>(
            std::move(prev_), sch_, std::forward<R>(r));
    }

private:
    PrevSndr prev_;
    Sch      sch_;
};

template <typename Sch>
struct ContinuesOnAdaptor {
    Sch sch;

    template <sender S>
    [[nodiscard]] friend auto operator|(S&& sndr, ContinuesOnAdaptor&& ad) noexcept(
        std::is_nothrow_constructible_v<std::remove_cvref_t<S>, S&&> &&
        std::is_nothrow_move_constructible_v<Sch>) {
        return ContinuesOnSender<std::remove_cvref_t<S>, Sch>(
            std::forward<S>(sndr), std::move(ad.sch));
    }

    template <sender S>
        requires std::is_copy_constructible_v<Sch>
    [[nodiscard]] friend auto operator|(S&& sndr, const ContinuesOnAdaptor& ad) noexcept(
        std::is_nothrow_constructible_v<std::remove_cvref_t<S>, S&&> &&
        std::is_nothrow_copy_constructible_v<Sch>) {
        return ContinuesOnSender<std::remove_cvref_t<S>, Sch>(
            std::forward<S>(sndr), ad.sch);
    }
};

} // namespace detail

template <sender S, typename Fn>
[[nodiscard]] inline detail::ThenSender<std::remove_cvref_t<S>, std::decay_t<Fn>> then(
    S&& sndr, Fn&& fn) noexcept(
    std::is_nothrow_constructible_v<std::remove_cvref_t<S>, S&&> &&
    std::is_nothrow_constructible_v<std::decay_t<Fn>, Fn&&>) {
    static_assert(
        detail::InvokeResultFromTuple<std::decay_t<Fn>, detail::ValueTupleOf<std::remove_cvref_t<S>>>::is_nothrow,
        "sluice::execution::then callable must be noexcept for sender's value types");
    return detail::ThenSender<std::remove_cvref_t<S>, std::decay_t<Fn>>(
        std::forward<S>(sndr), std::forward<Fn>(fn));
}

template <typename Fn>
[[nodiscard]] inline detail::ThenAdaptor<std::decay_t<Fn>> then(Fn&& fn) noexcept(
    std::is_nothrow_constructible_v<std::decay_t<Fn>, Fn&&>) {
    return detail::ThenAdaptor<std::decay_t<Fn>>{std::forward<Fn>(fn)};
}

template <sender S, typename Fn>
[[nodiscard]] inline detail::UponErrorSender<std::remove_cvref_t<S>, std::decay_t<Fn>> upon_error(
    S&& sndr, Fn&& fn) noexcept(
    std::is_nothrow_constructible_v<std::remove_cvref_t<S>, S&&> &&
    std::is_nothrow_constructible_v<std::decay_t<Fn>, Fn&&>) {
    static_assert(std::is_nothrow_invocable_v<std::decay_t<Fn>, Error>,
                  "sluice::execution::upon_error callable must be noexcept(Error)");
    return detail::UponErrorSender<std::remove_cvref_t<S>, std::decay_t<Fn>>(
        std::forward<S>(sndr), std::forward<Fn>(fn));
}

template <typename Fn>
[[nodiscard]] inline detail::UponErrorAdaptor<std::decay_t<Fn>> upon_error(Fn&& fn) noexcept(
    std::is_nothrow_constructible_v<std::decay_t<Fn>, Fn&&>) {
    return detail::UponErrorAdaptor<std::decay_t<Fn>>{std::forward<Fn>(fn)};
}

template <sender S, typename Fn>
[[nodiscard]] inline detail::UponStoppedSender<std::remove_cvref_t<S>, std::decay_t<Fn>> upon_stopped(
    S&& sndr, Fn&& fn) noexcept(
    std::is_nothrow_constructible_v<std::remove_cvref_t<S>, S&&> &&
    std::is_nothrow_constructible_v<std::decay_t<Fn>, Fn&&>) {
    static_assert(std::is_nothrow_invocable_v<std::decay_t<Fn>>,
                  "sluice::execution::upon_stopped callable must be noexcept()");
    return detail::UponStoppedSender<std::remove_cvref_t<S>, std::decay_t<Fn>>(
        std::forward<S>(sndr), std::forward<Fn>(fn));
}

template <typename Fn>
[[nodiscard]] inline detail::UponStoppedAdaptor<std::decay_t<Fn>> upon_stopped(Fn&& fn) noexcept(
    std::is_nothrow_constructible_v<std::decay_t<Fn>, Fn&&>) {
    return detail::UponStoppedAdaptor<std::decay_t<Fn>>{std::forward<Fn>(fn)};
}

template <sender S, typename Fn>
[[nodiscard]] inline detail::LetValueSender<std::remove_cvref_t<S>, std::decay_t<Fn>> let_value(
    S&& sndr, Fn&& fn) noexcept(
    std::is_nothrow_constructible_v<std::remove_cvref_t<S>, S&&> &&
    std::is_nothrow_constructible_v<std::decay_t<Fn>, Fn&&>) {
    using ValTuple = detail::ValueTupleOf<std::remove_cvref_t<S>>;
    static_assert(detail::LetValueInvokeTraits<std::decay_t<Fn>, ValTuple>::is_valid,
                  "sluice::execution::let_value callable must be noexcept and return a sender");
    return detail::LetValueSender<std::remove_cvref_t<S>, std::decay_t<Fn>>(
        std::forward<S>(sndr), std::forward<Fn>(fn));
}

template <typename Fn>
[[nodiscard]] inline detail::LetValueAdaptor<std::decay_t<Fn>> let_value(Fn&& fn) noexcept(
    std::is_nothrow_constructible_v<std::decay_t<Fn>, Fn&&>) {
    return detail::LetValueAdaptor<std::decay_t<Fn>>{std::forward<Fn>(fn)};
}

template <sender... Sndrs>
    requires (sizeof...(Sndrs) >= 1u)
[[nodiscard]] inline detail::WhenAllSender<std::remove_cvref_t<Sndrs>...> when_all(
    Sndrs&&... sndrs) noexcept(
    (std::is_nothrow_constructible_v<std::remove_cvref_t<Sndrs>, Sndrs&&> && ...)) {
    return detail::WhenAllSender<std::remove_cvref_t<Sndrs>...>(std::forward<Sndrs>(sndrs)...);
}

template <scheduler Sch, sender S>
[[nodiscard]] inline auto starts_on(Sch&& sch, S&& sndr) noexcept(
    std::is_nothrow_constructible_v<std::remove_cvref_t<S>, S&&>) {
    return let_value(
        schedule_cpo(std::forward<Sch>(sch)),
        [s = std::forward<S>(sndr)]() mutable noexcept {
            return std::move(s);
        });
}

namespace detail {

template <typename Sch>
struct StartsOnAdaptor {
    Sch sch;

    template <sender S>
    [[nodiscard]] friend auto operator|(S&& sndr, StartsOnAdaptor&& ad) noexcept(
        std::is_nothrow_constructible_v<std::remove_cvref_t<S>, S&&> &&
        std::is_nothrow_move_constructible_v<Sch>) {
        return let_value(
            schedule_cpo(std::move(ad.sch)),
            [s = std::forward<S>(sndr)]() mutable noexcept {
                return std::move(s);
            });
    }

    template <sender S>
    [[nodiscard]] friend auto operator|(S&& sndr, const StartsOnAdaptor& ad) noexcept(
        std::is_nothrow_constructible_v<std::remove_cvref_t<S>, S&&> &&
        std::is_nothrow_copy_constructible_v<Sch>) {
        return let_value(
            schedule_cpo(ad.sch),
            [s = std::forward<S>(sndr)]() mutable noexcept {
                return std::move(s);
            });
    }
};

} // namespace detail

template <scheduler Sch>
[[nodiscard]] inline detail::StartsOnAdaptor<std::decay_t<Sch>> starts_on(Sch&& sch) noexcept(
    std::is_nothrow_constructible_v<std::decay_t<Sch>, Sch&&>) {
    return detail::StartsOnAdaptor<std::decay_t<Sch>>{std::forward<Sch>(sch)};
}

template <sender S, scheduler Sch>
[[nodiscard]] inline detail::ContinuesOnSender<std::remove_cvref_t<S>, std::decay_t<Sch>>
continues_on(S&& sndr, Sch&& sch) noexcept(
    std::is_nothrow_constructible_v<std::remove_cvref_t<S>, S&&> &&
    std::is_nothrow_constructible_v<std::decay_t<Sch>, Sch&&>) {
    return detail::ContinuesOnSender<std::remove_cvref_t<S>, std::decay_t<Sch>>(
        std::forward<S>(sndr), std::forward<Sch>(sch));
}

template <scheduler Sch>
[[nodiscard]] inline detail::ContinuesOnAdaptor<std::decay_t<Sch>> continues_on(Sch&& sch) noexcept(
    std::is_nothrow_constructible_v<std::decay_t<Sch>, Sch&&>) {
    return detail::ContinuesOnAdaptor<std::decay_t<Sch>>{std::forward<Sch>(sch)};
}

// --- as_expected (zero-alloc Error -> Expected<T_or_void, Error> value folding) ---

namespace detail {

template <typename Sig>
struct IsValueOrSluiceErrorSig : std::false_type {};

template <typename... Args>
struct IsValueOrSluiceErrorSig<set_value_t(Args...)> : std::true_type {};

template <typename E>
struct IsValueOrSluiceErrorSig<set_error_t(E)>
    : std::is_same<std::remove_cvref_t<E>, Error> {};

template <typename PrevSigs>
struct AsExpectedSigs {
    using ResultT = typename SenderSigTraits<PrevSigs>::sync_wait_type;
    using Filtered = typename SigListFilterOut<IsValueOrSluiceErrorSig, PrevSigs>::type;
    using type = typename SigListPrependUnique<set_value_t(ResultT), Filtered>::type;
};

// Error-to-value folding means prev_'s set_value completion scheduler no longer
// applies uniformly to AsExpectedSender's value completions (which now also carry
// Error completions from prev_). Strip set_value_t / set_error_t completion
// scheduler queries while forwarding other forwarding_query attributes.
template <typename PrevEnv>
struct AsExpectedEnv {
    SLUICE_EXEC_NO_UNIQUE_ADDRESS PrevEnv prev_env{};

    template <typename Q, typename... Args>
        requires (!std::is_same_v<std::remove_cvref_t<Q>, get_completion_scheduler_t<set_value_t>> &&
                  !std::is_same_v<std::remove_cvref_t<Q>, get_completion_scheduler_t<set_error_t>> &&
                  forwarding_query(Q{}) &&
                  requires(const PrevEnv& e, const Q& q, Args&&... args) {
                      e.query(q, std::forward<Args>(args)...);
                  })
    [[nodiscard]] constexpr decltype(auto) query(const Q& q, Args&&... args) const noexcept {
        return prev_env.query(q, std::forward<Args>(args)...);
    }
};

template <typename Rcvr, typename ResultT>
struct AsExpectedReceiver {
    using receiver_concept = receiver_t;

    Rcvr rcvr;

    [[nodiscard]] constexpr env_of_t<Rcvr> get_env() const noexcept {
        return ::sluice::execution::get_env(rcvr);
    }

    void set_value() && noexcept {
        if constexpr (std::is_same_v<ResultT, Status>) {
            ::sluice::execution::set_value(std::move(rcvr), Status::ok());
        } else {
            ::sluice::execution::set_value(std::move(rcvr), ResultT{});
        }
    }

    template <typename T>
    void set_value(T&& v) && noexcept {
        ::sluice::execution::set_value(std::move(rcvr), ResultT(in_place, std::forward<T>(v)));
    }

    template <typename T0, typename T1, typename... Rest>
    void set_value(T0&& v0, T1&& v1, Rest&&... rest) && noexcept {
        ::sluice::execution::set_value(
            std::move(rcvr),
            ResultT(
                in_place,
                std::make_tuple(
                    std::forward<T0>(v0),
                    std::forward<T1>(v1),
                    std::forward<Rest>(rest)...)));
    }

    void set_error(Error e) && noexcept {
        if constexpr (std::is_same_v<ResultT, Status>) {
            ::sluice::execution::set_value(std::move(rcvr), Status(e));
        } else {
            ::sluice::execution::set_value(std::move(rcvr), ResultT(unexpect, e));
        }
    }

    template <typename E>
        requires (!std::is_same_v<std::remove_cvref_t<E>, Error>)
    void set_error(E&& e) && noexcept {
        ::sluice::execution::set_error(std::move(rcvr), std::forward<E>(e));
    }

    void set_stopped() && noexcept {
        ::sluice::execution::set_stopped(std::move(rcvr));
    }
};

template <typename PrevSndr, typename Rcvr>
class AsExpectedOp {
    using ParentEnv = std::remove_cvref_t<env_of_t<Rcvr>>;
    using ResultT   = SyncWaitResultOf<PrevSndr, ParentEnv>;
    using InnerRcvr = AsExpectedReceiver<Rcvr, ResultT>;
    using InnerOp   = decltype(connect(std::declval<PrevSndr>(), std::declval<InnerRcvr>()));

public:
    using operation_state_concept = operation_state_t;

    AsExpectedOp(PrevSndr&& prev, Rcvr&& rcvr) noexcept
        : inner_(connect(std::move(prev), InnerRcvr{std::move(rcvr)})) {}

    AsExpectedOp(const AsExpectedOp&) = delete;
    AsExpectedOp& operator=(const AsExpectedOp&) = delete;
    AsExpectedOp(AsExpectedOp&&) = delete;
    AsExpectedOp& operator=(AsExpectedOp&&) = delete;

    void start() noexcept {
        ::sluice::execution::start(inner_);
    }

private:
    InnerOp inner_;
};

template <typename PrevSndr>
class AsExpectedSender {
public:
    using sender_concept = sender_t;

    explicit AsExpectedSender(PrevSndr prev) noexcept(
        std::is_nothrow_move_constructible_v<PrevSndr>)
        : prev_(std::move(prev)) {}

    [[nodiscard]] constexpr AsExpectedEnv<env_of_t<PrevSndr>> get_env() const noexcept {
        return AsExpectedEnv<env_of_t<PrevSndr>>{::sluice::execution::get_env(prev_)};
    }

    [[nodiscard]] static constexpr auto get_completion_signatures() noexcept {
        return get_completion_signatures(empty_env{});
    }

    template <typename Env>
    [[nodiscard]] static constexpr auto get_completion_signatures(Env&&) noexcept {
        using PrevSigs = CompletionSigsOf<PrevSndr, std::remove_cvref_t<Env>>;
        return typename AsExpectedSigs<PrevSigs>::type{};
    }

    template <receiver R>
    [[nodiscard]] AsExpectedOp<PrevSndr, std::remove_cvref_t<R>> connect(R&& r) && noexcept {
        return AsExpectedOp<PrevSndr, std::remove_cvref_t<R>>(
            std::move(prev_), std::forward<R>(r));
    }

private:
    PrevSndr prev_;
};

struct AsExpectedAdaptor {
    template <sender S>
    [[nodiscard]] friend auto operator|(S&& sndr, AsExpectedAdaptor) noexcept(
        std::is_nothrow_constructible_v<std::remove_cvref_t<S>, S&&>) {
        return AsExpectedSender<std::remove_cvref_t<S>>(std::forward<S>(sndr));
    }
};

} // namespace detail

template <sender S>
[[nodiscard]] inline detail::AsExpectedSender<std::remove_cvref_t<S>> as_expected(
    S&& sndr) noexcept(std::is_nothrow_constructible_v<std::remove_cvref_t<S>, S&&>) {
    return detail::AsExpectedSender<std::remove_cvref_t<S>>(std::forward<S>(sndr));
}

[[nodiscard]] inline constexpr detail::AsExpectedAdaptor as_expected() noexcept {
    return detail::AsExpectedAdaptor{};
}

#if SLUICE_EXEC_STD_INTEROP

// --- as_error_code (SLUICE_EXEC_STD_INTEROP=1: Error -> std::error_code channel) ---

namespace detail {

class SluiceErrorCategory final : public std::error_category {
public:
    [[nodiscard]] const char* name() const noexcept override {
        return "sluice";
    }

    [[nodiscard]] std::string message(int ev) const override {
        return std::string(slc_err_str(static_cast<slc_err_t>(ev)));
    }
};

template <typename Sig>
struct IsSluiceErrorSig : std::false_type {};

template <typename E>
struct IsSluiceErrorSig<set_error_t(E)>
    : std::is_same<std::remove_cvref_t<E>, Error> {};

template <typename PrevSigs, bool HasSluiceErr = SigListHasMatch<IsSluiceErrorSig, PrevSigs>::value>
struct AsErrorCodeSigs {
    using type = PrevSigs;
};

template <typename PrevSigs>
struct AsErrorCodeSigs<PrevSigs, true> {
    using WithoutSluiceErr = typename SigListFilterOut<IsSluiceErrorSig, PrevSigs>::type;
    using type = typename SigListAppendUnique<WithoutSluiceErr, set_error_t(std::error_code)>::type;
};

} // namespace detail

[[nodiscard]] inline const std::error_category& sluice_error_category() noexcept {
    static const detail::SluiceErrorCategory cat{};
    return cat;
}

[[nodiscard]] inline std::error_code make_error_code(Error e) noexcept {
    return std::error_code(static_cast<int>(to_raw(e)), sluice_error_category());
}

namespace detail {

template <typename Rcvr>
struct AsErrorCodeReceiver {
    using receiver_concept = receiver_t;

    Rcvr rcvr;

    [[nodiscard]] constexpr env_of_t<Rcvr> get_env() const noexcept {
        return ::sluice::execution::get_env(rcvr);
    }

    template <typename... Args>
    void set_value(Args&&... args) && noexcept {
        ::sluice::execution::set_value(std::move(rcvr), std::forward<Args>(args)...);
    }

    void set_error(Error e) && noexcept {
        ::sluice::execution::set_error(std::move(rcvr), make_error_code(e));
    }

    template <typename E>
        requires (!std::is_same_v<std::remove_cvref_t<E>, Error>)
    void set_error(E&& e) && noexcept {
        ::sluice::execution::set_error(std::move(rcvr), std::forward<E>(e));
    }

    void set_stopped() && noexcept {
        ::sluice::execution::set_stopped(std::move(rcvr));
    }
};

template <typename PrevSndr, typename Rcvr>
class AsErrorCodeOp {
    using InnerRcvr = AsErrorCodeReceiver<Rcvr>;
    using InnerOp   = decltype(connect(std::declval<PrevSndr>(), std::declval<InnerRcvr>()));

public:
    using operation_state_concept = operation_state_t;

    AsErrorCodeOp(PrevSndr&& prev, Rcvr&& rcvr) noexcept
        : inner_(connect(std::move(prev), InnerRcvr{std::move(rcvr)})) {}

    AsErrorCodeOp(const AsErrorCodeOp&) = delete;
    AsErrorCodeOp& operator=(const AsErrorCodeOp&) = delete;
    AsErrorCodeOp(AsErrorCodeOp&&) = delete;
    AsErrorCodeOp& operator=(AsErrorCodeOp&&) = delete;

    void start() noexcept {
        ::sluice::execution::start(inner_);
    }

private:
    InnerOp inner_;
};

template <typename PrevSndr>
class AsErrorCodeSender {
public:
    using sender_concept = sender_t;

    explicit AsErrorCodeSender(PrevSndr prev) noexcept(
        std::is_nothrow_move_constructible_v<PrevSndr>)
        : prev_(std::move(prev)) {}

    [[nodiscard]] constexpr env_of_t<PrevSndr> get_env() const noexcept {
        return ::sluice::execution::get_env(prev_);
    }

    [[nodiscard]] static constexpr auto get_completion_signatures() noexcept {
        return get_completion_signatures(empty_env{});
    }

    template <typename Env>
    [[nodiscard]] static constexpr auto get_completion_signatures(Env&&) noexcept {
        using PrevSigs = CompletionSigsOf<PrevSndr, std::remove_cvref_t<Env>>;
        return typename AsErrorCodeSigs<PrevSigs>::type{};
    }

    template <receiver R>
    [[nodiscard]] AsErrorCodeOp<PrevSndr, std::remove_cvref_t<R>> connect(R&& r) && noexcept {
        return AsErrorCodeOp<PrevSndr, std::remove_cvref_t<R>>(
            std::move(prev_), std::forward<R>(r));
    }

private:
    PrevSndr prev_;
};

struct AsErrorCodeAdaptor {
    template <sender S>
    [[nodiscard]] friend auto operator|(S&& sndr, AsErrorCodeAdaptor) noexcept(
        std::is_nothrow_constructible_v<std::remove_cvref_t<S>, S&&>) {
        return AsErrorCodeSender<std::remove_cvref_t<S>>(std::forward<S>(sndr));
    }
};

} // namespace detail

template <sender S>
[[nodiscard]] inline detail::AsErrorCodeSender<std::remove_cvref_t<S>> as_error_code(
    S&& sndr) noexcept(std::is_nothrow_constructible_v<std::remove_cvref_t<S>, S&&>) {
    return detail::AsErrorCodeSender<std::remove_cvref_t<S>>(std::forward<S>(sndr));
}

[[nodiscard]] inline constexpr detail::AsErrorCodeAdaptor as_error_code() noexcept {
    return detail::AsErrorCodeAdaptor{};
}

#endif // SLUICE_EXEC_STD_INTEROP

// ============================================================================
// 6B. v1.3.0 Zero-Alloc Factories & Combinators:
//     just / just_error / just_stopped, let_error / let_stopped,
//     stopped_as_expected, bulk / bulk_chunked (-> slc_engine_post_batch),
//     with_timeout, when_any
// ============================================================================

namespace detail {

// --- just / just_error / just_stopped ---

template <typename Rcvr, typename... Ts>
class JustOp {
public:
    using operation_state_concept = operation_state_t;

    JustOp(std::tuple<Ts...>&& vals, Rcvr&& rcvr) noexcept
        : vals_(std::move(vals)), rcvr_(std::move(rcvr)) {}

    JustOp(const JustOp&) = delete;
    JustOp& operator=(const JustOp&) = delete;
    JustOp(JustOp&&) = delete;
    JustOp& operator=(JustOp&&) = delete;

    void start() noexcept {
        std::apply(
            [this](auto&&... xs) noexcept {
                ::sluice::execution::set_value(
                    std::move(rcvr_), std::forward<decltype(xs)>(xs)...);
            },
            std::move(vals_));
    }

private:
    std::tuple<Ts...> vals_;
    Rcvr              rcvr_;
};

template <typename... Ts>
class JustSender {
public:
    using sender_concept = sender_t;

    explicit JustSender(Ts... vals) noexcept((std::is_nothrow_move_constructible_v<Ts> && ...))
        : vals_(std::move(vals)...) {}

    [[nodiscard]] static constexpr auto get_completion_signatures() noexcept
        -> completion_signatures<set_value_t(Ts...)> {
        return {};
    }

    template <typename Env>
    [[nodiscard]] static constexpr auto get_completion_signatures(Env&&) noexcept
        -> completion_signatures<set_value_t(Ts...)> {
        return {};
    }

    template <receiver R>
    [[nodiscard]] JustOp<std::remove_cvref_t<R>, Ts...> connect(R&& r) && noexcept {
        return JustOp<std::remove_cvref_t<R>, Ts...>(std::move(vals_), std::forward<R>(r));
    }

    template <receiver R>
        requires (std::is_copy_constructible_v<Ts> && ...)
    [[nodiscard]] JustOp<std::remove_cvref_t<R>, Ts...> connect(R&& r) const& noexcept(
        (std::is_nothrow_copy_constructible_v<Ts> && ...)) {
        return JustOp<std::remove_cvref_t<R>, Ts...>(std::tuple<Ts...>(vals_), std::forward<R>(r));
    }

private:
    std::tuple<Ts...> vals_;
};

template <typename Rcvr, typename E>
class JustErrorOp {
public:
    using operation_state_concept = operation_state_t;

    JustErrorOp(E&& err, Rcvr&& rcvr) noexcept
        : err_(std::move(err)), rcvr_(std::move(rcvr)) {}

    JustErrorOp(const JustErrorOp&) = delete;
    JustErrorOp& operator=(const JustErrorOp&) = delete;
    JustErrorOp(JustErrorOp&&) = delete;
    JustErrorOp& operator=(JustErrorOp&&) = delete;

    void start() noexcept {
        ::sluice::execution::set_error(std::move(rcvr_), std::move(err_));
    }

private:
    E    err_;
    Rcvr rcvr_;
};

template <typename E>
class JustErrorSender {
public:
    using sender_concept = sender_t;

    explicit JustErrorSender(E err) noexcept(std::is_nothrow_move_constructible_v<E>)
        : err_(std::move(err)) {}

    [[nodiscard]] static constexpr auto get_completion_signatures() noexcept
        -> completion_signatures<set_error_t(E)> {
        return {};
    }

    template <typename Env>
    [[nodiscard]] static constexpr auto get_completion_signatures(Env&&) noexcept
        -> completion_signatures<set_error_t(E)> {
        return {};
    }

    template <receiver R>
    [[nodiscard]] JustErrorOp<std::remove_cvref_t<R>, E> connect(R&& r) && noexcept {
        return JustErrorOp<std::remove_cvref_t<R>, E>(std::move(err_), std::forward<R>(r));
    }

    template <receiver R>
        requires std::is_copy_constructible_v<E>
    [[nodiscard]] JustErrorOp<std::remove_cvref_t<R>, E> connect(R&& r) const& noexcept(
        std::is_nothrow_copy_constructible_v<E>) {
        return JustErrorOp<std::remove_cvref_t<R>, E>(E(err_), std::forward<R>(r));
    }

private:
    E err_;
};

template <typename Rcvr>
class JustStoppedOp {
public:
    using operation_state_concept = operation_state_t;

    explicit JustStoppedOp(Rcvr&& rcvr) noexcept : rcvr_(std::move(rcvr)) {}

    JustStoppedOp(const JustStoppedOp&) = delete;
    JustStoppedOp& operator=(const JustStoppedOp&) = delete;
    JustStoppedOp(JustStoppedOp&&) = delete;
    JustStoppedOp& operator=(JustStoppedOp&&) = delete;

    void start() noexcept {
        ::sluice::execution::set_stopped(std::move(rcvr_));
    }

private:
    Rcvr rcvr_;
};

class JustStoppedSender {
public:
    using sender_concept = sender_t;

    [[nodiscard]] static constexpr auto get_completion_signatures() noexcept
        -> completion_signatures<set_stopped_t()> {
        return {};
    }

    template <typename Env>
    [[nodiscard]] static constexpr auto get_completion_signatures(Env&&) noexcept
        -> completion_signatures<set_stopped_t()> {
        return {};
    }

    template <receiver R>
    [[nodiscard]] JustStoppedOp<std::remove_cvref_t<R>> connect(R&& r) const noexcept {
        return JustStoppedOp<std::remove_cvref_t<R>>(std::forward<R>(r));
    }
};

// --- let_error ---

template <typename Fn, typename ErrList>
struct LetErrorNextSigsImpl;

template <typename Fn>
struct LetErrorNextSigsImpl<Fn, TypeList<>> {
    template <typename Env>
    using sigs_t = completion_signatures<>;
};

template <typename Fn, typename... Es>
struct LetErrorNextSigsImpl<Fn, TypeList<Es...>> {
    template <typename Env>
    using sigs_t = typename SigListMergeAll<
        CompletionSigsOf<std::remove_cvref_t<std::invoke_result_t<Fn, Es&>>, Env>...>::type;
};

template <typename List>
class ImmovableVariantStorage;

template <>
class ImmovableVariantStorage<TypeList<>> {
public:
    void reset() noexcept {}
};

template <typename... Ops>
class ImmovableVariantStorage<TypeList<Ops...>> {
    static constexpr std::size_t kCount = sizeof...(Ops);
    static constexpr std::size_t kMaxSize = MaxSizeOf<Ops...>::value;
    static constexpr std::size_t kMaxAlign = MaxAlignOf<Ops...>::value;

    template <std::size_t I, typename T, typename... Rest>
    void destroy_at(std::size_t idx) noexcept {
        if (idx == I) {
            std::launder(reinterpret_cast<T*>(raw_))->~T();
        } else if constexpr (sizeof...(Rest) > 0u) {
            destroy_at<I + 1u, Rest...>(idx);
        }
    }

public:
    ImmovableVariantStorage() noexcept = default;
    ImmovableVariantStorage(const ImmovableVariantStorage&) = delete;
    ImmovableVariantStorage& operator=(const ImmovableVariantStorage&) = delete;
    ~ImmovableVariantStorage() noexcept { reset(); }

    void reset() noexcept {
        if (index_ < kCount) {
            const std::size_t cur = index_;
            index_ = kCount;
            destroy_at<0u, Ops...>(cur);
        }
    }

    template <typename OpT, typename Factory>
    OpT& emplace_with(Factory&& f) noexcept {
        reset();
        OpT* p = ::new (static_cast<void*>(raw_)) OpT(std::forward<Factory>(f)());
        index_ = TypeIndexOf<OpT, Ops...>::value;
        return *p;
    }

private:
    alignas(kMaxAlign) unsigned char raw_[kMaxSize]{};
    std::size_t index_ = kCount;
};

template <typename PrevSndr, typename Fn, typename Rcvr>
class LetErrorOp {
    using ParentEnv = std::remove_cvref_t<env_of_t<Rcvr>>;
    using PrevSigs  = CompletionSigsOf<PrevSndr, ParentEnv>;
    using ErrorList = typename ErrorTypesOfSigs<PrevSigs>::type;

    template <typename EList>
    struct NextOpList;

    template <typename... Es>
    struct NextOpList<TypeList<Es...>> {
        using type = TypeList<decltype(connect(
            std::declval<std::remove_cvref_t<std::invoke_result_t<Fn, Es&>>>(),
            std::declval<Rcvr>()))...>;
    };

    struct PrevReceiver {
        using receiver_concept = receiver_t;
        LetErrorOp* op;

        [[nodiscard]] constexpr env_of_t<Rcvr> get_env() const noexcept {
            return ::sluice::execution::get_env(op->rcvr_);
        }

        template <typename... Args>
        void set_value(Args&&... args) && noexcept {
            ::sluice::execution::set_value(std::move(op->rcvr_), std::forward<Args>(args)...);
        }

        template <typename E>
        void set_error(E&& e) && noexcept {
            using DecayedE = std::remove_cvref_t<E>;
            static_assert(std::is_nothrow_invocable_v<Fn, DecayedE&>,
                          "sluice::execution::let_error callable must be noexcept(E&)");
            LetErrorOp* const self = op;
            DecayedE& stored_err = self->err_.emplace(std::forward<E>(e));
            using NextSndr = std::remove_cvref_t<std::invoke_result_t<Fn, DecayedE&>>;
            using NextOpT  = decltype(connect(std::declval<NextSndr>(), std::declval<Rcvr>()));
            auto& next_op = self->next_op_.template emplace_with<NextOpT>([self, &stored_err]() noexcept {
                NextSndr ns = std::move(self->fn_)(stored_err);
                return connect(std::move(ns), std::move(self->rcvr_));
            });
            ::sluice::execution::start(next_op);
        }

        void set_stopped() && noexcept {
            ::sluice::execution::set_stopped(std::move(op->rcvr_));
        }
    };

    using PrevOp = decltype(connect(std::declval<PrevSndr>(), std::declval<PrevReceiver>()));

public:
    using operation_state_concept = operation_state_t;

    LetErrorOp(PrevSndr&& prev, Fn&& fn, Rcvr&& rcvr) noexcept
        : rcvr_(std::move(rcvr)),
          fn_(std::move(fn)),
          prev_op_(connect(std::move(prev), PrevReceiver{this})) {}

    LetErrorOp(const LetErrorOp&) = delete;
    LetErrorOp& operator=(const LetErrorOp&) = delete;
    LetErrorOp(LetErrorOp&&) = delete;
    LetErrorOp& operator=(LetErrorOp&&) = delete;

    void start() noexcept {
        ::sluice::execution::start(prev_op_);
    }

private:
    Rcvr                                                     rcvr_;
    Fn                                                       fn_;
    ErrorStorage<ErrorList>                                  err_{};
    ImmovableVariantStorage<typename NextOpList<ErrorList>::type> next_op_{};
    PrevOp                                                   prev_op_;
};

template <typename PrevSndr, typename Fn>
class LetErrorSender {
public:
    using sender_concept = sender_t;

    LetErrorSender(PrevSndr prev, Fn fn) noexcept(
        std::is_nothrow_move_constructible_v<PrevSndr> &&
        std::is_nothrow_move_constructible_v<Fn>)
        : prev_(std::move(prev)), fn_(std::move(fn)) {}

    [[nodiscard]] static constexpr auto get_completion_signatures() noexcept {
        return get_completion_signatures(empty_env{});
    }

    template <typename Env>
    [[nodiscard]] static constexpr auto get_completion_signatures(Env&&) noexcept {
        using CleanEnv = std::remove_cvref_t<Env>;
        using PrevSigs = CompletionSigsOf<PrevSndr, CleanEnv>;
        using NonErrSigs = typename SigListFilterOut<IsErrorSig, PrevSigs>::type;
        using ErrList = typename ErrorTypesOfSigs<PrevSigs>::type;
        using NextSigs = typename LetErrorNextSigsImpl<Fn, ErrList>::template sigs_t<CleanEnv>;
        return typename SigListMergeUnique<NonErrSigs, NextSigs>::type{};
    }

    template <receiver R>
    [[nodiscard]] LetErrorOp<PrevSndr, Fn, std::remove_cvref_t<R>> connect(R&& r) && noexcept {
        return LetErrorOp<PrevSndr, Fn, std::remove_cvref_t<R>>(
            std::move(prev_), std::move(fn_), std::forward<R>(r));
    }

private:
    PrevSndr prev_;
    Fn       fn_;
};

template <typename Fn>
struct LetErrorAdaptor {
    Fn fn;

    template <sender S>
    [[nodiscard]] friend auto operator|(S&& sndr, LetErrorAdaptor&& ad) noexcept(
        std::is_nothrow_constructible_v<std::remove_cvref_t<S>, S&&> &&
        std::is_nothrow_move_constructible_v<Fn>) {
        return LetErrorSender<std::remove_cvref_t<S>, Fn>(
            std::forward<S>(sndr), std::move(ad.fn));
    }

    template <sender S>
        requires std::is_copy_constructible_v<Fn>
    [[nodiscard]] friend auto operator|(S&& sndr, const LetErrorAdaptor& ad) noexcept(
        std::is_nothrow_constructible_v<std::remove_cvref_t<S>, S&&> &&
        std::is_nothrow_copy_constructible_v<Fn>) {
        return LetErrorSender<std::remove_cvref_t<S>, Fn>(
            std::forward<S>(sndr), ad.fn);
    }
};

// --- let_stopped ---

template <typename PrevSndr, typename Fn, typename Rcvr>
class LetStoppedOp {
    using NextSndr = std::remove_cvref_t<std::invoke_result_t<Fn>>;
    using NextOp   = decltype(connect(std::declval<NextSndr>(), std::declval<Rcvr>()));

    struct PrevReceiver {
        using receiver_concept = receiver_t;
        LetStoppedOp* op;

        [[nodiscard]] constexpr env_of_t<Rcvr> get_env() const noexcept {
            return ::sluice::execution::get_env(op->rcvr_);
        }

        template <typename... Args>
        void set_value(Args&&... args) && noexcept {
            ::sluice::execution::set_value(std::move(op->rcvr_), std::forward<Args>(args)...);
        }

        template <typename E>
        void set_error(E&& e) && noexcept {
            ::sluice::execution::set_error(std::move(op->rcvr_), std::forward<E>(e));
        }

        void set_stopped() && noexcept {
            static_assert(std::is_nothrow_invocable_v<Fn>,
                          "sluice::execution::let_stopped callable must be noexcept()");
            LetStoppedOp* const self = op;
            self->next_op_.emplace_with([self]() noexcept {
                NextSndr ns = std::move(self->fn_)();
                return connect(std::move(ns), std::move(self->rcvr_));
            });
            ::sluice::execution::start(self->next_op_.get());
        }
    };

    using PrevOp = decltype(connect(std::declval<PrevSndr>(), std::declval<PrevReceiver>()));

public:
    using operation_state_concept = operation_state_t;

    LetStoppedOp(PrevSndr&& prev, Fn&& fn, Rcvr&& rcvr) noexcept
        : rcvr_(std::move(rcvr)),
          fn_(std::move(fn)),
          prev_op_(connect(std::move(prev), PrevReceiver{this})) {}

    LetStoppedOp(const LetStoppedOp&) = delete;
    LetStoppedOp& operator=(const LetStoppedOp&) = delete;
    LetStoppedOp(LetStoppedOp&&) = delete;
    LetStoppedOp& operator=(LetStoppedOp&&) = delete;

    void start() noexcept {
        ::sluice::execution::start(prev_op_);
    }

private:
    Rcvr                rcvr_;
    Fn                  fn_;
    SlotStorage<NextOp> next_op_{};
    PrevOp              prev_op_;
};

template <typename PrevSndr, typename Fn>
class LetStoppedSender {
public:
    using sender_concept = sender_t;

    LetStoppedSender(PrevSndr prev, Fn fn) noexcept(
        std::is_nothrow_move_constructible_v<PrevSndr> &&
        std::is_nothrow_move_constructible_v<Fn>)
        : prev_(std::move(prev)), fn_(std::move(fn)) {}

    [[nodiscard]] static constexpr auto get_completion_signatures() noexcept {
        return get_completion_signatures(empty_env{});
    }

    template <typename Env>
    [[nodiscard]] static constexpr auto get_completion_signatures(Env&&) noexcept {
        using CleanEnv = std::remove_cvref_t<Env>;
        using PrevSigs = CompletionSigsOf<PrevSndr, CleanEnv>;
        using NonStopped = typename SigListFilterOut<IsStoppedSig, PrevSigs>::type;
        using NextSndr = std::remove_cvref_t<std::invoke_result_t<Fn>>;
        using NextSigs = CompletionSigsOf<NextSndr, CleanEnv>;
        return typename SigListMergeUnique<NonStopped, NextSigs>::type{};
    }

    template <receiver R>
    [[nodiscard]] LetStoppedOp<PrevSndr, Fn, std::remove_cvref_t<R>> connect(R&& r) && noexcept {
        return LetStoppedOp<PrevSndr, Fn, std::remove_cvref_t<R>>(
            std::move(prev_), std::move(fn_), std::forward<R>(r));
    }

private:
    PrevSndr prev_;
    Fn       fn_;
};

template <typename Fn>
struct LetStoppedAdaptor {
    Fn fn;

    template <sender S>
    [[nodiscard]] friend auto operator|(S&& sndr, LetStoppedAdaptor&& ad) noexcept(
        std::is_nothrow_constructible_v<std::remove_cvref_t<S>, S&&> &&
        std::is_nothrow_move_constructible_v<Fn>) {
        static_assert(std::is_nothrow_invocable_v<Fn>,
                      "sluice::execution::let_stopped callable must be noexcept()");
        return LetStoppedSender<std::remove_cvref_t<S>, Fn>(
            std::forward<S>(sndr), std::move(ad.fn));
    }

    template <sender S>
        requires std::is_copy_constructible_v<Fn>
    [[nodiscard]] friend auto operator|(S&& sndr, const LetStoppedAdaptor& ad) noexcept(
        std::is_nothrow_constructible_v<std::remove_cvref_t<S>, S&&> &&
        std::is_nothrow_copy_constructible_v<Fn>) {
        static_assert(std::is_nothrow_invocable_v<Fn>,
                      "sluice::execution::let_stopped callable must be noexcept()");
        return LetStoppedSender<std::remove_cvref_t<S>, Fn>(
            std::forward<S>(sndr), ad.fn);
    }
};

// --- stopped_as_expected (zero-alloc set_stopped -> Expected<T_or_void, Error>(cancelled)) ---

template <typename Sig>
struct IsValueOrStoppedSig : std::false_type {};

template <typename... Args>
struct IsValueOrStoppedSig<set_value_t(Args...)> : std::true_type {};

template <>
struct IsValueOrStoppedSig<set_stopped_t()> : std::true_type {};

template <typename PrevSigs>
struct StoppedAsExpectedSigs {
    using ResultT = typename SenderSigTraits<PrevSigs>::sync_wait_type;
    using Filtered = typename SigListFilterOut<IsValueOrStoppedSig, PrevSigs>::type;
    using type = typename SigListPrependUnique<set_value_t(ResultT), Filtered>::type;
};

template <typename Rcvr, typename ResultT>
struct StoppedAsExpectedReceiver {
    using receiver_concept = receiver_t;
    Rcvr rcvr;

    [[nodiscard]] constexpr env_of_t<Rcvr> get_env() const noexcept {
        return ::sluice::execution::get_env(rcvr);
    }

    void set_value() && noexcept {
        if constexpr (std::is_same_v<ResultT, Status>) {
            ::sluice::execution::set_value(std::move(rcvr), Status::ok());
        } else {
            ::sluice::execution::set_value(std::move(rcvr), ResultT{});
        }
    }

    template <typename T>
    void set_value(T&& v) && noexcept {
        ::sluice::execution::set_value(std::move(rcvr), ResultT(in_place, std::forward<T>(v)));
    }

    template <typename T0, typename T1, typename... Rest>
    void set_value(T0&& v0, T1&& v1, Rest&&... rest) && noexcept {
        ::sluice::execution::set_value(
            std::move(rcvr),
            ResultT(in_place,
                    std::make_tuple(std::forward<T0>(v0),
                                    std::forward<T1>(v1),
                                    std::forward<Rest>(rest)...)));
    }

    template <typename E>
    void set_error(E&& e) && noexcept {
        ::sluice::execution::set_error(std::move(rcvr), std::forward<E>(e));
    }

    void set_stopped() && noexcept {
        if constexpr (std::is_same_v<ResultT, Status>) {
            ::sluice::execution::set_value(std::move(rcvr), Status(Error::cancelled));
        } else {
            ::sluice::execution::set_value(std::move(rcvr), ResultT(unexpect, Error::cancelled));
        }
    }
};

template <typename PrevSndr, typename Rcvr>
class StoppedAsExpectedOp {
    using ParentEnv = std::remove_cvref_t<env_of_t<Rcvr>>;
    using ResultT   = SyncWaitResultOf<PrevSndr, ParentEnv>;
    using InnerRcvr = StoppedAsExpectedReceiver<Rcvr, ResultT>;
    using InnerOp   = decltype(connect(std::declval<PrevSndr>(), std::declval<InnerRcvr>()));

public:
    using operation_state_concept = operation_state_t;

    StoppedAsExpectedOp(PrevSndr&& prev, Rcvr&& rcvr) noexcept
        : inner_(connect(std::move(prev), InnerRcvr{std::move(rcvr)})) {}

    StoppedAsExpectedOp(const StoppedAsExpectedOp&) = delete;
    StoppedAsExpectedOp& operator=(const StoppedAsExpectedOp&) = delete;
    StoppedAsExpectedOp(StoppedAsExpectedOp&&) = delete;
    StoppedAsExpectedOp& operator=(StoppedAsExpectedOp&&) = delete;

    void start() noexcept {
        ::sluice::execution::start(inner_);
    }

private:
    InnerOp inner_;
};

template <typename PrevSndr>
class StoppedAsExpectedSender {
public:
    using sender_concept = sender_t;

    explicit StoppedAsExpectedSender(PrevSndr prev) noexcept(
        std::is_nothrow_move_constructible_v<PrevSndr>)
        : prev_(std::move(prev)) {}

    [[nodiscard]] constexpr AsExpectedEnv<env_of_t<PrevSndr>> get_env() const noexcept {
        return AsExpectedEnv<env_of_t<PrevSndr>>{::sluice::execution::get_env(prev_)};
    }

    [[nodiscard]] static constexpr auto get_completion_signatures() noexcept {
        return get_completion_signatures(empty_env{});
    }

    template <typename Env>
    [[nodiscard]] static constexpr auto get_completion_signatures(Env&&) noexcept {
        using PrevSigs = CompletionSigsOf<PrevSndr, std::remove_cvref_t<Env>>;
        return typename StoppedAsExpectedSigs<PrevSigs>::type{};
    }

    template <receiver R>
    [[nodiscard]] StoppedAsExpectedOp<PrevSndr, std::remove_cvref_t<R>> connect(R&& r) && noexcept {
        return StoppedAsExpectedOp<PrevSndr, std::remove_cvref_t<R>>(
            std::move(prev_), std::forward<R>(r));
    }

private:
    PrevSndr prev_;
};

struct StoppedAsExpectedAdaptor {
    template <sender S>
    [[nodiscard]] friend auto operator|(S&& sndr, StoppedAsExpectedAdaptor) noexcept(
        std::is_nothrow_constructible_v<std::remove_cvref_t<S>, S&&>) {
        return StoppedAsExpectedSender<std::remove_cvref_t<S>>(std::forward<S>(sndr));
    }
};

// --- bulk / bulk_chunked (zero-heap stack-embedded slc_engine_post_batch fan-out) ---

template <typename PrevSndr, typename Fn, typename Rcvr, bool IsChunked>
class BulkOp {
    static constexpr std::size_t kMaxInlineChunks = 32u;

    using ParentEnv = std::remove_cvref_t<env_of_t<Rcvr>>;
    using ValTuple  = ValueTupleOf<PrevSndr, ParentEnv>;

    struct ChunkCtx {
        BulkOp*     op = nullptr;
        std::size_t begin = 0u;
        std::size_t end = 0u;
    };

    struct PrevReceiver {
        using receiver_concept = receiver_t;
        BulkOp* op;

        [[nodiscard]] constexpr env_of_t<Rcvr> get_env() const noexcept {
            return ::sluice::execution::get_env(op->rcvr_);
        }

        template <typename... Args>
        void set_value(Args&&... args) && noexcept {
            op->vals_.emplace(std::forward<Args>(args)...);
            op->dispatch_chunks();
        }

        template <typename E>
        void set_error(E&& e) && noexcept {
            ::sluice::execution::set_error(std::move(op->rcvr_), std::forward<E>(e));
        }

        void set_stopped() && noexcept {
            ::sluice::execution::set_stopped(std::move(op->rcvr_));
        }
    };

    using PrevOp = decltype(connect(std::declval<PrevSndr>(), std::declval<PrevReceiver>()));

public:
    using operation_state_concept = operation_state_t;

    BulkOp(PrevSndr&& prev,
           slc_engine_t eng,
           std::size_t shape,
           std::size_t requested_chunks,
           Fn&& fn,
           Rcvr&& rcvr) noexcept
        : eng_(eng),
          shape_(shape),
          requested_chunks_(requested_chunks),
          fn_(std::move(fn)),
          rcvr_(std::move(rcvr)),
          prev_op_(connect(std::move(prev), PrevReceiver{this})) {}

    BulkOp(const BulkOp&) = delete;
    BulkOp& operator=(const BulkOp&) = delete;
    BulkOp(BulkOp&&) = delete;
    BulkOp& operator=(BulkOp&&) = delete;

    void start() noexcept {
        ::sluice::execution::start(prev_op_);
    }

private:
    void run_range(std::size_t begin, std::size_t end) noexcept {
        auto& tup = vals_.get();
        if constexpr (IsChunked) {
            std::apply(
                [this, begin, end](auto&... xs) noexcept {
                    fn_(begin, end, xs...);
                },
                tup);
        } else {
            for (std::size_t i = begin; i < end; ++i) {
                std::apply(
                    [this, i](auto&... xs) noexcept {
                        fn_(i, xs...);
                    },
                    tup);
            }
        }
    }

    void finish_values() noexcept {
        auto v = vals_.take();
        std::apply(
            [this](auto&&... xs) noexcept {
                ::sluice::execution::set_value(
                    std::move(rcvr_), std::forward<decltype(xs)>(xs)...);
            },
            std::move(v));
    }

    void complete_chunk() noexcept {
        if (remaining_.fetch_sub(1u, std::memory_order_acq_rel) == 1u) {
            finish_values();
        }
    }

    static void chunk_work(uint32_t /*slot*/, void* /*ws*/, void* raw) noexcept {
        auto* ctx = static_cast<ChunkCtx*>(raw);
        BulkOp* const self = ctx->op;
        self->run_range(ctx->begin, ctx->end);
        self->complete_chunk();
    }

    void dispatch_chunks() noexcept {
        if (shape_ == 0u) {
            finish_values();
            return;
        }
        std::size_t n_chunks = requested_chunks_;
        if (n_chunks == 0u && eng_ != nullptr) {
            const uint32_t wc = slc_engine_worker_count(eng_);
            n_chunks = (wc > 0u) ? static_cast<std::size_t>(wc) : 1u;
        }
        if (n_chunks == 0u) {
            n_chunks = 1u;
        }
        if (n_chunks > shape_) {
            n_chunks = shape_;
        }
        if (n_chunks > kMaxInlineChunks) {
            n_chunks = kMaxInlineChunks;
        }
        if (eng_ == nullptr || n_chunks <= 1u) {
            run_range(0u, shape_);
            finish_values();
            return;
        }

        const std::size_t base = shape_ / n_chunks;
        const std::size_t rem  = shape_ % n_chunks;
        std::size_t cur = 0u;
        for (std::size_t c = 0u; c < n_chunks; ++c) {
            const std::size_t len = base + (c < rem ? 1u : 0u);
            ctxs_[c] = ChunkCtx{this, cur, cur + len};
            cur += len;
            (void)slc_task_node_init(nodes_[c].raw(), sizeof(slc_task_node_t));
        }

#if defined(SLC_ABI_VERSION_1_9)
        slc_engine_batch_item_t items[kMaxInlineChunks]{};
        for (std::size_t c = 0u; c < n_chunks; ++c) {
            items[c].node_or_null = nodes_[c].raw();
            items[c].fn           = &BulkOp::chunk_work;
            items[c].task_ctx     = &ctxs_[c];
            items[c].destroy_ctx  = nullptr;
            items[c].prio         = SLC_PRIO_P1_COMPUTE;
            items[c].lane_cls     = SLC_LANE_FAST;
        }
        remaining_.store(static_cast<uint32_t>(n_chunks + 1u), std::memory_order_release);
        std::size_t submitted = 0u;
        (void)slc_engine_post_batch(eng_, items, n_chunks, &submitted);
        for (std::size_t c = submitted; c < n_chunks; ++c) {
            run_range(ctxs_[c].begin, ctxs_[c].end);
            complete_chunk();
        }
        complete_chunk();
#else
        remaining_.store(static_cast<uint32_t>(n_chunks + 1u), std::memory_order_release);
        for (std::size_t c = 0u; c < n_chunks; ++c) {
            const slc_err_t rc = slc_engine_post_node(
                eng_, nodes_[c].raw(), SLC_PRIO_P1_COMPUTE, SLC_LANE_FAST,
                &BulkOp::chunk_work, &ctxs_[c], nullptr);
            if (rc != SLC_OK) {
                run_range(ctxs_[c].begin, ctxs_[c].end);
                complete_chunk();
            }
        }
        complete_chunk();
#endif
    }

    slc_engine_t          eng_ = nullptr;
    std::size_t           shape_ = 0u;
    std::size_t           requested_chunks_ = 0u;
    Fn                    fn_;
    Rcvr                  rcvr_;
    SlotStorage<ValTuple> vals_{};
    TaskNode              nodes_[kMaxInlineChunks]{};
    ChunkCtx              ctxs_[kMaxInlineChunks]{};
    std::atomic<uint32_t> remaining_{0u};
    PrevOp                prev_op_;
};

template <typename PrevSndr, typename Fn, bool IsChunked>
class BulkSender {
public:
    using sender_concept = sender_t;

    BulkSender(PrevSndr prev,
               slc_engine_t eng,
               std::size_t shape,
               std::size_t requested_chunks,
               Fn fn) noexcept(
        std::is_nothrow_move_constructible_v<PrevSndr> &&
        std::is_nothrow_move_constructible_v<Fn>)
        : prev_(std::move(prev)),
          eng_(eng),
          shape_(shape),
          requested_chunks_(requested_chunks),
          fn_(std::move(fn)) {}

    [[nodiscard]] static constexpr auto get_completion_signatures() noexcept {
        return get_completion_signatures(empty_env{});
    }

    template <typename Env>
    [[nodiscard]] static constexpr auto get_completion_signatures(Env&&) noexcept {
        return CompletionSigsOf<PrevSndr, std::remove_cvref_t<Env>>{};
    }

    template <receiver R>
    [[nodiscard]] BulkOp<PrevSndr, Fn, std::remove_cvref_t<R>, IsChunked> connect(R&& r) && noexcept {
        return BulkOp<PrevSndr, Fn, std::remove_cvref_t<R>, IsChunked>(
            std::move(prev_), eng_, shape_, requested_chunks_, std::move(fn_), std::forward<R>(r));
    }

private:
    PrevSndr     prev_;
    slc_engine_t eng_ = nullptr;
    std::size_t  shape_ = 0u;
    std::size_t  requested_chunks_ = 0u;
    Fn           fn_;
};

template <typename Fn, bool IsChunked>
struct BulkAdaptor {
    slc_engine_t eng = nullptr;
    std::size_t  shape = 0u;
    std::size_t  requested_chunks = 0u;
    Fn           fn;

    template <sender S>
    [[nodiscard]] friend auto operator|(S&& sndr, BulkAdaptor&& ad) noexcept(
        std::is_nothrow_constructible_v<std::remove_cvref_t<S>, S&&> &&
        std::is_nothrow_move_constructible_v<Fn>) {
        return BulkSender<std::remove_cvref_t<S>, Fn, IsChunked>(
            std::forward<S>(sndr), ad.eng, ad.shape, ad.requested_chunks, std::move(ad.fn));
    }

    template <sender S>
        requires std::is_copy_constructible_v<Fn>
    [[nodiscard]] friend auto operator|(S&& sndr, const BulkAdaptor& ad) noexcept(
        std::is_nothrow_constructible_v<std::remove_cvref_t<S>, S&&> &&
        std::is_nothrow_copy_constructible_v<Fn>) {
        return BulkSender<std::remove_cvref_t<S>, Fn, IsChunked>(
            std::forward<S>(sndr), ad.eng, ad.shape, ad.requested_chunks, ad.fn);
    }
};

// --- with_timeout (zero-alloc single-atomic winner CAS + 2-branch quiesce barrier) ---

#if defined(SLC_ABI_VERSION_1_7)

template <typename PrevSndr, typename Rcvr>
class WithTimeoutOp {
    using ParentEnv = std::remove_cvref_t<env_of_t<Rcvr>>;
    using ParentST  = stop_token_of_t<ParentEnv>;
    using ChildEnv  = OverrideStopTokenEnv<ParentEnv>;
    using ValTuple  = ValueTupleOf<PrevSndr, ChildEnv>;
    using PrevSigs  = CompletionSigsOf<PrevSndr, ChildEnv>;
    using ErrorList = typename ErrorTypesOfSigs<PrevSigs>::type;

    enum class Outcome : uint8_t {
        none    = 0u,
        value   = 1u,
        error   = 2u,
        stopped = 3u,
        timeout = 4u,
    };

    struct ForwardStop {
        WithTimeoutOp* op;
        void operator()() const noexcept {
            if (op->try_pin()) {
                (void)op->stop_src_.request_stop();
                op->complete_one();
            }
        }
    };

    struct ChildReceiver {
        using receiver_concept = receiver_t;
        WithTimeoutOp* op;

        [[nodiscard]] constexpr ChildEnv get_env() const noexcept {
            return ChildEnv{op->stop_src_.get_token(), ::sluice::execution::get_env(op->rcvr_)};
        }

        template <typename... Args>
        void set_value(Args&&... args) && noexcept {
            uint8_t expected = 0u;
            if (op->winner_.compare_exchange_strong(
                    expected, static_cast<uint8_t>(Outcome::value),
                    std::memory_order_acq_rel, std::memory_order_acquire)) {
                op->val_.emplace(std::forward<Args>(args)...);
            }
            (void)op->stop_src_.request_stop();
            op->complete_one();
        }

        template <typename E>
        void set_error(E&& e) && noexcept {
            uint8_t expected = 0u;
            if (op->winner_.compare_exchange_strong(
                    expected, static_cast<uint8_t>(Outcome::error),
                    std::memory_order_acq_rel, std::memory_order_acquire)) {
                op->err_.emplace(std::forward<E>(e));
            }
            (void)op->stop_src_.request_stop();
            op->complete_one();
        }

        void set_stopped() && noexcept {
            uint8_t expected = 0u;
            (void)op->winner_.compare_exchange_strong(
                expected, static_cast<uint8_t>(Outcome::stopped),
                std::memory_order_acq_rel, std::memory_order_acquire);
            (void)op->stop_src_.request_stop();
            op->complete_one();
        }
    };

    struct TimerReceiver {
        using receiver_concept = receiver_t;
        WithTimeoutOp* op;

        [[nodiscard]] constexpr ChildEnv get_env() const noexcept {
            return ChildEnv{op->stop_src_.get_token(), ::sluice::execution::get_env(op->rcvr_)};
        }

        void set_value() && noexcept {
            uint8_t expected = 0u;
            if (op->winner_.compare_exchange_strong(
                    expected, static_cast<uint8_t>(Outcome::timeout),
                    std::memory_order_acq_rel, std::memory_order_acquire)) {
                (void)op->stop_src_.request_stop();
            }
            op->complete_one();
        }

        template <typename E>
        void set_error(E&&) && noexcept {
            op->complete_one();
        }

        void set_stopped() && noexcept {
            op->complete_one();
        }
    };

    using ChildOp = decltype(connect(std::declval<PrevSndr>(), std::declval<ChildReceiver>()));
    using TimerOp = decltype(connect(std::declval<ScheduleAfterSender>(), std::declval<TimerReceiver>()));

public:
    using operation_state_concept = operation_state_t;

    WithTimeoutOp(PrevSndr&& prev,
                  slc_engine_t eng,
                  uint64_t timeout_ms,
                  TimerScheduleOpts opts,
                  Rcvr&& rcvr) noexcept
        : rcvr_(std::move(rcvr)),
          child_op_(connect(std::move(prev), ChildReceiver{this})),
          timer_op_(connect(
              ScheduleAfterSender(eng, timeout_ms, SLC_TIMER_ARM_RELATIVE_MS, opts),
              TimerReceiver{this})) {}

    WithTimeoutOp(const WithTimeoutOp&) = delete;
    WithTimeoutOp& operator=(const WithTimeoutOp&) = delete;
    WithTimeoutOp(WithTimeoutOp&&) = delete;
    WithTimeoutOp& operator=(WithTimeoutOp&&) = delete;

    void start() noexcept {
        const auto parent_st = get_stop_token(get_env(rcvr_));
        parent_stop_cb_.emplace(parent_st, ForwardStop{this});
        ::sluice::execution::start(timer_op_);
        ::sluice::execution::start(child_op_);
        complete_one();
    }

private:
    bool try_pin() noexcept {
        uint32_t cur = remaining_.load(std::memory_order_acquire);
        while (cur > 0u) {
            if (remaining_.compare_exchange_weak(
                    cur, cur + 1u, std::memory_order_acq_rel, std::memory_order_acquire)) {
                return true;
            }
        }
        return false;
    }

    void complete_one() noexcept {
        if (remaining_.fetch_sub(1u, std::memory_order_acq_rel) == 1u) {
            finish();
        }
    }

    void finish() noexcept {
        parent_stop_cb_.reset();
        const auto w = static_cast<Outcome>(winner_.load(std::memory_order_acquire));
        switch (w) {
            case Outcome::value: {
                auto v = val_.take();
                std::apply(
                    [this](auto&&... xs) noexcept {
                        ::sluice::execution::set_value(
                            std::move(rcvr_), std::forward<decltype(xs)>(xs)...);
                    },
                    std::move(v));
                break;
            }
            case Outcome::error:
                err_.visit([this](auto&& e) noexcept {
                    ::sluice::execution::set_error(
                        std::move(rcvr_), std::forward<decltype(e)>(e));
                });
                break;
            case Outcome::timeout:
                ::sluice::execution::set_error(std::move(rcvr_), Error::timeout);
                break;
            case Outcome::stopped:
            case Outcome::none:
                ::sluice::execution::set_stopped(std::move(rcvr_));
                break;
        }
    }

    Rcvr                    rcvr_;
    inplace_stop_source     stop_src_{};
    SLUICE_EXEC_NO_UNIQUE_ADDRESS StopCallbackSlot<ParentST, ForwardStop> parent_stop_cb_{};
    SlotStorage<ValTuple>   val_{};
    ErrorStorage<ErrorList> err_{};
    std::atomic<uint32_t>   remaining_{3u};
    std::atomic<uint8_t>    winner_{0u};
    ChildOp                 child_op_;
    TimerOp                 timer_op_;
};

template <typename PrevSndr>
class WithTimeoutSender {
public:
    using sender_concept = sender_t;

    WithTimeoutSender(PrevSndr prev,
                      slc_engine_t eng,
                      uint64_t timeout_ms,
                      TimerScheduleOpts opts) noexcept(
        std::is_nothrow_move_constructible_v<PrevSndr>)
        : prev_(std::move(prev)), eng_(eng), timeout_ms_(timeout_ms), opts_(opts) {}

    [[nodiscard]] static constexpr auto get_completion_signatures() noexcept {
        return get_completion_signatures(empty_env{});
    }

    template <typename Env>
    [[nodiscard]] static constexpr auto get_completion_signatures(Env&&) noexcept {
        using ChildEnv = OverrideStopTokenEnv<std::remove_cvref_t<Env>>;
        using PrevSigs = CompletionSigsOf<PrevSndr, ChildEnv>;
        using WithErr  = typename SigListAppendUnique<PrevSigs, set_error_t(Error)>::type;
        return typename SigListAppendUnique<WithErr, set_stopped_t()>::type{};
    }

    template <receiver R>
    [[nodiscard]] WithTimeoutOp<PrevSndr, std::remove_cvref_t<R>> connect(R&& r) && noexcept {
        return WithTimeoutOp<PrevSndr, std::remove_cvref_t<R>>(
            std::move(prev_), eng_, timeout_ms_, opts_, std::forward<R>(r));
    }

private:
    PrevSndr          prev_;
    slc_engine_t      eng_ = nullptr;
    uint64_t          timeout_ms_ = 0u;
    TimerScheduleOpts opts_{};
};

struct WithTimeoutAdaptor {
    slc_engine_t      eng = nullptr;
    uint64_t          timeout_ms = 0u;
    TimerScheduleOpts opts{};

    template <sender S>
    [[nodiscard]] friend auto operator|(S&& sndr, const WithTimeoutAdaptor& ad) noexcept(
        std::is_nothrow_constructible_v<std::remove_cvref_t<S>, S&&>) {
        return WithTimeoutSender<std::remove_cvref_t<S>>(
            std::forward<S>(sndr), ad.eng, ad.timeout_ms, ad.opts);
    }
};

#endif // defined(SLC_ABI_VERSION_1_7)

// --- when_any (variadic N >= 2, zero-alloc, first-winner wins + cancels siblings) ---

template <typename Acc, typename... Ts>
struct UniqueTypeListImpl {
    using type = Acc;
};

template <typename Acc, typename Head, typename... Tail>
struct UniqueTypeListImpl<Acc, Head, Tail...>
    : UniqueTypeListImpl<typename TypeListAppendUnique<Acc, Head>::type, Tail...> {};

template <typename Rcvr, typename IndexSeq, typename... Sndrs>
class WhenAnyOp;

template <typename Rcvr, std::size_t... Is, typename... Sndrs>
class WhenAnyOp<Rcvr, std::index_sequence<Is...>, Sndrs...> {
    using ParentEnv     = std::remove_cvref_t<env_of_t<Rcvr>>;
    using ParentST      = stop_token_of_t<ParentEnv>;
    using ChildEnv      = OverrideStopTokenEnv<ParentEnv>;
    using AllChildSigs  = typename SigListMergeAll<CompletionSigsOf<Sndrs, ChildEnv>...>::type;
    using ValueList     = typename UniqueTypeListImpl<TypeList<>, ValueTupleOf<Sndrs, ChildEnv>...>::type;
    using ErrorList     = typename ErrorTypesOfSigs<AllChildSigs>::type;

    enum class WinnerKind : uint8_t { none = 0u, value = 1u, error = 2u };

    struct ForwardStop {
        WhenAnyOp* op;
        void operator()() const noexcept {
            if (op->try_pin()) {
                (void)op->stop_src_.request_stop();
                op->complete_one();
            }
        }
    };

    template <std::size_t I>
    struct ChildReceiver {
        using receiver_concept = receiver_t;
        WhenAnyOp* op;

        [[nodiscard]] constexpr ChildEnv get_env() const noexcept {
            return ChildEnv{op->stop_src_.get_token(), ::sluice::execution::get_env(op->rcvr_)};
        }

        template <typename... Args>
        void set_value(Args&&... args) && noexcept {
            using MyTuple = ValueTupleOf<std::tuple_element_t<I, std::tuple<Sndrs...>>, ChildEnv>;
            uint8_t expected = 0u;
            if (op->winner_kind_.compare_exchange_strong(
                    expected, static_cast<uint8_t>(WinnerKind::value),
                    std::memory_order_acq_rel, std::memory_order_acquire)) {
                op->win_val_.emplace(MyTuple(std::forward<Args>(args)...));
                (void)op->stop_src_.request_stop();
            }
            op->complete_one();
        }

        template <typename E>
        void set_error(E&& e) && noexcept {
            uint8_t expected = 0u;
            if (op->winner_kind_.compare_exchange_strong(
                    expected, static_cast<uint8_t>(WinnerKind::error),
                    std::memory_order_acq_rel, std::memory_order_acquire)) {
                op->win_err_.emplace(std::forward<E>(e));
                (void)op->stop_src_.request_stop();
            }
            op->complete_one();
        }

        void set_stopped() && noexcept {
            op->complete_one();
        }
    };

    template <std::size_t I>
    using ChildOpT = decltype(
        connect(std::declval<std::tuple_element_t<I, std::tuple<Sndrs...>>>(),
                std::declval<ChildReceiver<I>>()));

    using OpsPack = ImmovableOpPack<std::index_sequence<Is...>, ChildOpT<Is>...>;

public:
    using operation_state_concept = operation_state_t;

    WhenAnyOp(std::tuple<Sndrs...>&& sndrs, Rcvr&& rcvr) noexcept
        : rcvr_(std::move(rcvr)),
          ops_([this, &sndrs]() noexcept {
              return connect(std::get<Is>(std::move(sndrs)), ChildReceiver<Is>{this});
          }...) {}

    WhenAnyOp(const WhenAnyOp&) = delete;
    WhenAnyOp& operator=(const WhenAnyOp&) = delete;
    WhenAnyOp(WhenAnyOp&&) = delete;
    WhenAnyOp& operator=(WhenAnyOp&&) = delete;

    void start() noexcept {
        const auto parent_st = get_stop_token(get_env(rcvr_));
        parent_stop_cb_.emplace(parent_st, ForwardStop{this});
        (::sluice::execution::start(ops_.template get<Is>()), ...);
        complete_one();
    }

private:
    bool try_pin() noexcept {
        uint32_t cur = remaining_.load(std::memory_order_acquire);
        while (cur > 0u) {
            if (remaining_.compare_exchange_weak(
                    cur, cur + 1u, std::memory_order_acq_rel, std::memory_order_acquire)) {
                return true;
            }
        }
        return false;
    }

    void complete_one() noexcept {
        if (remaining_.fetch_sub(1u, std::memory_order_acq_rel) == 1u) {
            finish();
        }
    }

    void finish() noexcept {
        parent_stop_cb_.reset();
        const auto wk = static_cast<WinnerKind>(winner_kind_.load(std::memory_order_acquire));
        if (wk == WinnerKind::value) {
            win_val_.visit([this](auto&& tup) noexcept {
                std::apply(
                    [this](auto&&... xs) noexcept {
                        ::sluice::execution::set_value(
                            std::move(rcvr_), std::forward<decltype(xs)>(xs)...);
                    },
                    std::forward<decltype(tup)>(tup));
            });
            return;
        }
        if (wk == WinnerKind::error) {
            win_err_.visit([this](auto&& err) noexcept {
                ::sluice::execution::set_error(
                    std::move(rcvr_), std::forward<decltype(err)>(err));
            });
            return;
        }
        ::sluice::execution::set_stopped(std::move(rcvr_));
    }

    Rcvr                    rcvr_;
    inplace_stop_source     stop_src_{};
    SLUICE_EXEC_NO_UNIQUE_ADDRESS StopCallbackSlot<ParentST, ForwardStop> parent_stop_cb_{};
    ErrorStorage<ValueList> win_val_{};
    ErrorStorage<ErrorList> win_err_{};
    std::atomic<uint32_t>   remaining_{static_cast<uint32_t>(sizeof...(Sndrs) + 1u)};
    std::atomic<uint8_t>    winner_kind_{0u};
    OpsPack                 ops_;
};

template <typename... Sndrs>
class WhenAnySender {
public:
    using sender_concept = sender_t;

    explicit WhenAnySender(Sndrs... sndrs) noexcept(
        (std::is_nothrow_move_constructible_v<Sndrs> && ...))
        : sndrs_(std::move(sndrs)...) {}

    [[nodiscard]] static constexpr auto get_completion_signatures() noexcept {
        return get_completion_signatures(empty_env{});
    }

    template <typename Env>
    [[nodiscard]] static constexpr auto get_completion_signatures(Env&&) noexcept {
        using ChildEnv = OverrideStopTokenEnv<std::remove_cvref_t<Env>>;
        using AllChildSigs = typename SigListMergeAll<CompletionSigsOf<Sndrs, ChildEnv>...>::type;
        return typename SigListAppendUnique<AllChildSigs, set_stopped_t()>::type{};
    }

    template <receiver R>
    [[nodiscard]] auto connect(R&& r) && noexcept
        -> WhenAnyOp<std::remove_cvref_t<R>, std::index_sequence_for<Sndrs...>, Sndrs...> {
        return WhenAnyOp<std::remove_cvref_t<R>, std::index_sequence_for<Sndrs...>, Sndrs...>(
            std::move(sndrs_), std::forward<R>(r));
    }

private:
    std::tuple<Sndrs...> sndrs_;
};

} // namespace detail

template <typename... Ts>
[[nodiscard]] inline detail::JustSender<std::decay_t<Ts>...> just(Ts&&... vals) noexcept(
    (std::is_nothrow_constructible_v<std::decay_t<Ts>, Ts&&> && ...)) {
    return detail::JustSender<std::decay_t<Ts>...>(std::forward<Ts>(vals)...);
}

template <typename E>
[[nodiscard]] inline detail::JustErrorSender<std::decay_t<E>> just_error(E&& err) noexcept(
    std::is_nothrow_constructible_v<std::decay_t<E>, E&&>) {
    return detail::JustErrorSender<std::decay_t<E>>(std::forward<E>(err));
}

[[nodiscard]] inline constexpr detail::JustStoppedSender just_stopped() noexcept {
    return detail::JustStoppedSender{};
}

template <sender S, typename Fn>
[[nodiscard]] inline detail::LetErrorSender<std::remove_cvref_t<S>, std::decay_t<Fn>> let_error(
    S&& sndr, Fn&& fn) noexcept(
    std::is_nothrow_constructible_v<std::remove_cvref_t<S>, S&&> &&
    std::is_nothrow_constructible_v<std::decay_t<Fn>, Fn&&>) {
    return detail::LetErrorSender<std::remove_cvref_t<S>, std::decay_t<Fn>>(
        std::forward<S>(sndr), std::forward<Fn>(fn));
}

template <typename Fn>
[[nodiscard]] inline detail::LetErrorAdaptor<std::decay_t<Fn>> let_error(Fn&& fn) noexcept(
    std::is_nothrow_constructible_v<std::decay_t<Fn>, Fn&&>) {
    return detail::LetErrorAdaptor<std::decay_t<Fn>>{std::forward<Fn>(fn)};
}

template <sender S, typename Fn>
[[nodiscard]] inline detail::LetStoppedSender<std::remove_cvref_t<S>, std::decay_t<Fn>> let_stopped(
    S&& sndr, Fn&& fn) noexcept(
    std::is_nothrow_constructible_v<std::remove_cvref_t<S>, S&&> &&
    std::is_nothrow_constructible_v<std::decay_t<Fn>, Fn&&>) {
    static_assert(std::is_nothrow_invocable_v<std::decay_t<Fn>>,
                  "sluice::execution::let_stopped callable must be noexcept()");
    return detail::LetStoppedSender<std::remove_cvref_t<S>, std::decay_t<Fn>>(
        std::forward<S>(sndr), std::forward<Fn>(fn));
}

template <typename Fn>
[[nodiscard]] inline detail::LetStoppedAdaptor<std::decay_t<Fn>> let_stopped(Fn&& fn) noexcept(
    std::is_nothrow_constructible_v<std::decay_t<Fn>, Fn&&>) {
    return detail::LetStoppedAdaptor<std::decay_t<Fn>>{std::forward<Fn>(fn)};
}

template <sender S>
[[nodiscard]] inline detail::StoppedAsExpectedSender<std::remove_cvref_t<S>> stopped_as_expected(
    S&& sndr) noexcept(std::is_nothrow_constructible_v<std::remove_cvref_t<S>, S&&>) {
    return detail::StoppedAsExpectedSender<std::remove_cvref_t<S>>(std::forward<S>(sndr));
}

[[nodiscard]] inline constexpr detail::StoppedAsExpectedAdaptor stopped_as_expected() noexcept {
    return detail::StoppedAsExpectedAdaptor{};
}

template <sender S, typename Fn>
[[nodiscard]] inline detail::BulkSender<std::remove_cvref_t<S>, std::decay_t<Fn>, false> bulk(
    S&& sndr, Engine& eng, std::size_t shape, Fn&& fn, std::size_t chunks = 0u) noexcept(
    std::is_nothrow_constructible_v<std::remove_cvref_t<S>, S&&> &&
    std::is_nothrow_constructible_v<std::decay_t<Fn>, Fn&&>) {
    return detail::BulkSender<std::remove_cvref_t<S>, std::decay_t<Fn>, false>(
        std::forward<S>(sndr), eng.native_handle(), shape, chunks, std::forward<Fn>(fn));
}

template <typename Fn>
[[nodiscard]] inline detail::BulkAdaptor<std::decay_t<Fn>, false> bulk(
    Engine& eng, std::size_t shape, Fn&& fn, std::size_t chunks = 0u) noexcept(
    std::is_nothrow_constructible_v<std::decay_t<Fn>, Fn&&>) {
    return detail::BulkAdaptor<std::decay_t<Fn>, false>{
        eng.native_handle(), shape, chunks, std::forward<Fn>(fn)};
}

template <sender S, typename Fn>
[[nodiscard]] inline detail::BulkSender<std::remove_cvref_t<S>, std::decay_t<Fn>, true> bulk_chunked(
    S&& sndr, Engine& eng, std::size_t shape, Fn&& fn, std::size_t chunks = 0u) noexcept(
    std::is_nothrow_constructible_v<std::remove_cvref_t<S>, S&&> &&
    std::is_nothrow_constructible_v<std::decay_t<Fn>, Fn&&>) {
    return detail::BulkSender<std::remove_cvref_t<S>, std::decay_t<Fn>, true>(
        std::forward<S>(sndr), eng.native_handle(), shape, chunks, std::forward<Fn>(fn));
}

template <typename Fn>
[[nodiscard]] inline detail::BulkAdaptor<std::decay_t<Fn>, true> bulk_chunked(
    Engine& eng, std::size_t shape, Fn&& fn, std::size_t chunks = 0u) noexcept(
    std::is_nothrow_constructible_v<std::decay_t<Fn>, Fn&&>) {
    return detail::BulkAdaptor<std::decay_t<Fn>, true>{
        eng.native_handle(), shape, chunks, std::forward<Fn>(fn)};
}

#if defined(SLC_ABI_VERSION_1_7)
template <sender S>
[[nodiscard]] inline detail::WithTimeoutSender<std::remove_cvref_t<S>> with_timeout(
    S&& sndr, Engine& eng, uint64_t timeout_ms, TimerScheduleOpts opts = {}) noexcept(
    std::is_nothrow_constructible_v<std::remove_cvref_t<S>, S&&>) {
    return detail::WithTimeoutSender<std::remove_cvref_t<S>>(
        std::forward<S>(sndr), eng.native_handle(), timeout_ms, opts);
}

[[nodiscard]] inline detail::WithTimeoutAdaptor with_timeout(
    Engine& eng, uint64_t timeout_ms, TimerScheduleOpts opts = {}) noexcept {
    return detail::WithTimeoutAdaptor{eng.native_handle(), timeout_ms, opts};
}
#endif // defined(SLC_ABI_VERSION_1_7)

template <sender S0, sender S1, sender... Rest>
[[nodiscard]] inline detail::WhenAnySender<
    std::remove_cvref_t<S0>, std::remove_cvref_t<S1>, std::remove_cvref_t<Rest>...>
when_any(S0&& s0, S1&& s1, Rest&&... rest) noexcept(
    std::is_nothrow_constructible_v<std::remove_cvref_t<S0>, S0&&> &&
    std::is_nothrow_constructible_v<std::remove_cvref_t<S1>, S1&&> &&
    (std::is_nothrow_constructible_v<std::remove_cvref_t<Rest>, Rest&&> && ...)) {
    return detail::WhenAnySender<
        std::remove_cvref_t<S0>, std::remove_cvref_t<S1>, std::remove_cvref_t<Rest>...>(
        std::forward<S0>(s0), std::forward<S1>(s1), std::forward<Rest>(rest)...);
}

// ============================================================================
// 7. P3149 counting_scope (Zero-Alloc nest / associate / spawn_in / spawn(slab) / join)
// ============================================================================

template <std::size_t SlotBytes = 1024u, std::size_t SlotCount = 32u>
class ScopeSlab {
    static_assert(SlotBytes >= sizeof(void*) && (SlotBytes % 64u) == 0u,
                  "ScopeSlab SlotBytes must be a multiple of 64B");
    static_assert(SlotCount >= 1u, "ScopeSlab SlotCount must be >= 1");

public:
    static constexpr std::size_t kAlignment = 64u;

    ScopeSlab() noexcept {
        for (std::size_t i = SlotCount; i > 0u; --i) {
            unsigned char* const slot = storage_ + (i - 1u) * SlotBytes;
            ::new (static_cast<void*>(slot)) void*(free_head_);
            free_head_ = slot;
        }
    }

    ScopeSlab(const ScopeSlab&) = delete;
    ScopeSlab& operator=(const ScopeSlab&) = delete;
    ScopeSlab(ScopeSlab&&) = delete;
    ScopeSlab& operator=(ScopeSlab&&) = delete;

    ~ScopeSlab() noexcept {
        detail::SpinLockGuard lk(lock_);
        if (in_use_ != 0u) {
            ::sluice::cxx::detail::fatal_dtor_error("ScopeSlab", Error::busy);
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

    void deallocate(void* ptr) noexcept {
        if (ptr == nullptr) {
            return;
        }
        detail::SpinLockGuard lk(lock_);
        assert(in_use_ > 0u && "ScopeSlab::deallocate underflow");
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
    alignas(64) unsigned char storage_[SlotCount * SlotBytes]{};
    mutable std::atomic_flag  lock_ = ATOMIC_FLAG_INIT;
    void*                     free_head_ = nullptr;
    std::size_t               in_use_ = 0u;
};

class counting_scope {
public:
    struct JoinWaiter {
        using CompleteFn = void (*)(JoinWaiter* self) noexcept;
        CompleteFn complete = nullptr;
    };

    enum class JoinAttach : uint8_t {
        immediate = 0u,
        pending   = 1u,
        busy      = 2u,
    };

    class token {
    public:
        constexpr token() noexcept = default;

        [[nodiscard]] bool valid() const noexcept { return scope_ != nullptr; }
        [[nodiscard]] bool try_associate() const noexcept {
            return scope_ != nullptr && scope_->try_associate();
        }
        void disassociate() const noexcept {
            if (scope_ != nullptr) {
                scope_->disassociate();
            }
        }
        [[nodiscard]] inplace_stop_token stop_token() const noexcept {
            return (scope_ != nullptr) ? scope_->stop_token() : inplace_stop_token{};
        }
        [[nodiscard]] GroupRef group() const noexcept {
            return (scope_ != nullptr) ? scope_->group() : GroupRef{};
        }
        [[nodiscard]] counting_scope* scope() const noexcept { return scope_; }

        template <sender S>
        [[nodiscard]] auto associate(S&& sndr) const noexcept;

    private:
        friend class counting_scope;
        constexpr explicit token(counting_scope* s) noexcept : scope_(s) {}
        counting_scope* scope_ = nullptr;
    };

    template <typename Rcvr>
    class JoinOp {
    public:
        using operation_state_concept = operation_state_t;

        JoinOp(counting_scope* scope, Rcvr&& rcvr) noexcept
            : scope_(scope), rcvr_(std::move(rcvr)) {}

        JoinOp(const JoinOp&) = delete;
        JoinOp& operator=(const JoinOp&) = delete;
        JoinOp(JoinOp&&) = delete;
        JoinOp& operator=(JoinOp&&) = delete;

        void start() noexcept {
            if (scope_ == nullptr) {
                set_error(std::move(rcvr_), Error::invalid_arg);
                return;
            }
            waiter_.owner = this;
            waiter_.complete = &JoinOp::on_joined;
            const JoinAttach res = scope_->try_attach_joiner(&waiter_);
            if (res == JoinAttach::immediate) {
                set_value(std::move(rcvr_));
            } else if (res == JoinAttach::busy) {
                set_error(std::move(rcvr_), Error::busy);
            }
        }

    private:
        struct OwnedWaiter : JoinWaiter {
            JoinOp* owner = nullptr;
        };

        static void on_joined(JoinWaiter* w) noexcept {
            auto* self = static_cast<OwnedWaiter*>(w)->owner;
            set_value(std::move(self->rcvr_));
        }

        counting_scope* scope_ = nullptr;
        OwnedWaiter     waiter_{};
        Rcvr            rcvr_;
    };

    class JoinSender {
    public:
        using sender_concept = sender_t;

        constexpr explicit JoinSender(counting_scope* scope) noexcept : scope_(scope) {}

        [[nodiscard]] static constexpr auto get_completion_signatures() noexcept
            -> completion_signatures<set_value_t(), set_error_t(Error), set_stopped_t()> {
            return {};
        }

        template <typename Env>
        [[nodiscard]] static constexpr auto get_completion_signatures(Env&&) noexcept
            -> completion_signatures<set_value_t(), set_error_t(Error), set_stopped_t()> {
            return {};
        }

        template <receiver R>
        [[nodiscard]] JoinOp<std::remove_cvref_t<R>> connect(R&& r) const noexcept {
            return JoinOp<std::remove_cvref_t<R>>(scope_, std::forward<R>(r));
        }

    private:
        counting_scope* scope_ = nullptr;
    };

    counting_scope() noexcept = default;
    explicit counting_scope(cxx::ScopedTaskGroup& sg) noexcept : group_(sg.ref()) {}
    explicit counting_scope(GroupRef group) noexcept : group_(group) {}

    counting_scope(const counting_scope&) = delete;
    counting_scope& operator=(const counting_scope&) = delete;
    counting_scope(counting_scope&&) = delete;
    counting_scope& operator=(counting_scope&&) = delete;

    ~counting_scope() noexcept {
        detail::SpinLockGuard lk(lock_);
        if (count_ != 0u ||
            state_ == kOpen ||
            state_ == kOpenAndJoining ||
            state_ == kClosedAndJoining) {
            ::sluice::cxx::detail::fatal_dtor_error("counting_scope", Error::busy);
        }
    }

    [[nodiscard]] token get_token() noexcept { return token(this); }
    [[nodiscard]] inplace_stop_token stop_token() noexcept { return stop_src_.get_token(); }
    [[nodiscard]] GroupRef group() const noexcept { return group_; }

    void close() noexcept {
        detail::SpinLockGuard lk(lock_);
        if (state_ == kUnused || state_ == kOpen) {
            state_ = kClosed;
        } else if (state_ == kOpenAndJoining) {
            state_ = kClosedAndJoining;
        }
    }

    bool request_stop() noexcept {
        if (group_.valid()) {
            (void)slc_group_request_cancel(group_.native_handle(), 0u, SLC_ERR_CANCELLED);
        }
        return stop_src_.request_stop();
    }

    [[nodiscard]] JoinSender join() noexcept { return JoinSender(this); }

    [[nodiscard]] bool try_associate() noexcept {
        detail::SpinLockGuard lk(lock_);
        if (state_ == kUnused || state_ == kOpen || state_ == kOpenAndJoining) {
            if (state_ == kUnused) {
                state_ = kOpen;
            }
            ++count_;
            return true;
        }
        return false;
    }

    void disassociate() noexcept {
        JoinWaiter* waiter = nullptr;
        {
            detail::SpinLockGuard lk(lock_);
            assert(count_ > 0u && "counting_scope::disassociate underflow");
            --count_;
            if (count_ == 0u && (state_ == kOpenAndJoining || state_ == kClosedAndJoining)) {
                state_ = kJoined;
                waiter = join_waiter_;
                join_waiter_ = nullptr;
            }
        }
        if (waiter != nullptr && waiter->complete != nullptr) {
            waiter->complete(waiter);
        }
    }

    [[nodiscard]] std::size_t count() const noexcept {
        detail::SpinLockGuard lk(lock_);
        return count_;
    }

    [[nodiscard]] bool is_closed() const noexcept {
        detail::SpinLockGuard lk(lock_);
        return state_ == kClosed || state_ == kClosedAndJoining || state_ == kJoined;
    }

private:
    static constexpr uint8_t kUnused           = 0u;
    static constexpr uint8_t kOpen             = 1u;
    static constexpr uint8_t kOpenAndJoining   = 2u;
    static constexpr uint8_t kClosed           = 3u;
    static constexpr uint8_t kClosedAndJoining = 4u;
    static constexpr uint8_t kJoined           = 5u;

    [[nodiscard]] JoinAttach try_attach_joiner(JoinWaiter* waiter) noexcept {
        detail::SpinLockGuard lk(lock_);
        if (count_ == 0u) {
            state_ = kJoined;
            return JoinAttach::immediate;
        }
        if (join_waiter_ != nullptr) {
            return JoinAttach::busy;
        }
        if (state_ == kOpen || state_ == kUnused) {
            state_ = kOpenAndJoining;
        } else if (state_ == kClosed) {
            state_ = kClosedAndJoining;
        }
        join_waiter_ = waiter;
        return JoinAttach::pending;
    }

    mutable std::atomic_flag lock_ = ATOMIC_FLAG_INIT;
    uint8_t                  state_ = kUnused;
    std::size_t              count_ = 0u;
    JoinWaiter*              join_waiter_ = nullptr;
    GroupRef                 group_{};
    inplace_stop_source      stop_src_{};
};

namespace detail {

template <typename Sndr, typename Rcvr>
class NestOp {
    using ParentEnv = std::remove_cvref_t<env_of_t<Rcvr>>;
    using ChildEnv  = OverrideStopTokenEnv<ParentEnv>;

    struct NestReceiver {
        using receiver_concept = receiver_t;
        NestOp* op;

        [[nodiscard]] constexpr ChildEnv get_env() const noexcept {
            return ChildEnv{
                op->scope_->stop_token(),
                ::sluice::execution::get_env(op->rcvr_)};
        }

        template <typename... Args>
        void set_value(Args&&... args) && noexcept {
            counting_scope* const sc = op->scope_;
            sc->disassociate();
            ::sluice::execution::set_value(std::move(op->rcvr_), std::forward<Args>(args)...);
        }

        template <typename E>
        void set_error(E&& e) && noexcept {
            counting_scope* const sc = op->scope_;
            sc->disassociate();
            ::sluice::execution::set_error(std::move(op->rcvr_), std::forward<E>(e));
        }

        void set_stopped() && noexcept {
            counting_scope* const sc = op->scope_;
            sc->disassociate();
            ::sluice::execution::set_stopped(std::move(op->rcvr_));
        }
    };

    using InnerOp = decltype(connect(std::declval<Sndr>(), std::declval<NestReceiver>()));

public:
    using operation_state_concept = operation_state_t;

    NestOp(Sndr&& sndr, counting_scope* scope, Rcvr&& rcvr) noexcept
        : scope_(scope),
          rcvr_(std::move(rcvr)),
          inner_(connect(std::move(sndr), NestReceiver{this})) {}

    NestOp(const NestOp&) = delete;
    NestOp& operator=(const NestOp&) = delete;
    NestOp(NestOp&&) = delete;
    NestOp& operator=(NestOp&&) = delete;

    void start() noexcept {
        if (scope_ == nullptr || !scope_->try_associate()) {
            set_stopped(std::move(rcvr_));
            return;
        }
        ::sluice::execution::start(inner_);
    }

private:
    counting_scope* scope_ = nullptr;
    Rcvr            rcvr_;
    InnerOp         inner_;
};

template <typename Sndr>
class NestSender {
public:
    using sender_concept = sender_t;

    NestSender(Sndr sndr, counting_scope* scope) noexcept(
        std::is_nothrow_move_constructible_v<Sndr>)
        : sndr_(std::move(sndr)), scope_(scope) {}

    [[nodiscard]] static constexpr auto get_completion_signatures() noexcept {
        return get_completion_signatures(empty_env{});
    }

    template <typename Env>
    [[nodiscard]] static constexpr auto get_completion_signatures(Env&&) noexcept {
        using ChildEnv = OverrideStopTokenEnv<std::remove_cvref_t<Env>>;
        return CompletionSigsOf<Sndr, ChildEnv>{};
    }

    template <receiver R>
    [[nodiscard]] NestOp<Sndr, std::remove_cvref_t<R>> connect(R&& r) && noexcept {
        return NestOp<Sndr, std::remove_cvref_t<R>>(
            std::move(sndr_), scope_, std::forward<R>(r));
    }

private:
    Sndr            sndr_;
    counting_scope* scope_ = nullptr;
};

template <typename... Args>
inline void discard_values(Args&&... args) noexcept {
    if constexpr (sizeof...(Args) > 0u) {
        auto sink = std::tuple<std::decay_t<Args>...>(std::forward<Args>(args)...);
        (void)sink;
    }
}

template <typename SlabT, typename Sndr>
class SlabSpawnOp {
    struct Receiver {
        using receiver_concept = receiver_t;
        SlabSpawnOp* op;

        [[nodiscard]] prop<get_stop_token_t, inplace_stop_token> get_env() const noexcept {
            return prop<get_stop_token_t, inplace_stop_token>{get_stop_token, op->scope_->stop_token()};
        }

        template <typename... Args>
        void set_value(Args&&... args) && noexcept {
            discard_values(std::forward<Args>(args)...);
            op->destroy_and_disassociate();
        }

        template <typename E>
        void set_error(E&&) && noexcept {
            op->destroy_and_disassociate();
        }

        void set_stopped() && noexcept {
            op->destroy_and_disassociate();
        }
    };

    using InnerOp = decltype(connect(std::declval<Sndr>(), std::declval<Receiver>()));

public:
    SlabSpawnOp(counting_scope* scope, SlabT* slab, Sndr&& sndr) noexcept
        : scope_(scope),
          slab_(slab),
          inner_(connect(std::move(sndr), Receiver{this})) {}

    SlabSpawnOp(const SlabSpawnOp&) = delete;
    SlabSpawnOp& operator=(const SlabSpawnOp&) = delete;
    SlabSpawnOp(SlabSpawnOp&&) = delete;
    SlabSpawnOp& operator=(SlabSpawnOp&&) = delete;

    void start() noexcept {
        ::sluice::execution::start(inner_);
    }

private:
    void destroy_and_disassociate() noexcept {
        counting_scope* const sc = scope_;
        SlabT* const sl = slab_;
        void* const mem = this;
        this->~SlabSpawnOp();
        sl->deallocate(mem);
        sc->disassociate();
    }

    counting_scope* scope_ = nullptr;
    SlabT*          slab_ = nullptr;
    InnerOp         inner_;
};

#if !SLUICE_CXX_HEAP_ALLOC_FORBIDDEN
template <typename Sndr>
class HeapSpawnOp {
    struct Receiver {
        using receiver_concept = receiver_t;
        HeapSpawnOp* op;

        [[nodiscard]] prop<get_stop_token_t, inplace_stop_token> get_env() const noexcept {
            return prop<get_stop_token_t, inplace_stop_token>{get_stop_token, op->scope_->stop_token()};
        }

        template <typename... Args>
        void set_value(Args&&... args) && noexcept {
            discard_values(std::forward<Args>(args)...);
            op->destroy_and_disassociate();
        }

        template <typename E>
        void set_error(E&&) && noexcept {
            op->destroy_and_disassociate();
        }

        void set_stopped() && noexcept {
            op->destroy_and_disassociate();
        }
    };

    using InnerOp = decltype(connect(std::declval<Sndr>(), std::declval<Receiver>()));

public:
    HeapSpawnOp(counting_scope* scope, Sndr&& sndr) noexcept
        : scope_(scope),
          inner_(connect(std::move(sndr), Receiver{this})) {}

    HeapSpawnOp(const HeapSpawnOp&) = delete;
    HeapSpawnOp& operator=(const HeapSpawnOp&) = delete;
    HeapSpawnOp(HeapSpawnOp&&) = delete;
    HeapSpawnOp& operator=(HeapSpawnOp&&) = delete;

    void start() noexcept {
        ::sluice::execution::start(inner_);
    }

private:
    void destroy_and_disassociate() noexcept {
        counting_scope* const sc = scope_;
        void* const mem = this;
        this->~HeapSpawnOp();
        if constexpr (alignof(HeapSpawnOp) > __STDCPP_DEFAULT_NEW_ALIGNMENT__) {
            ::operator delete(mem, std::align_val_t{alignof(HeapSpawnOp)});
        } else {
            ::operator delete(mem);
        }
        sc->disassociate();
    }

    counting_scope* scope_ = nullptr;
    InnerOp         inner_;
};
#endif // !SLUICE_CXX_HEAP_ALLOC_FORBIDDEN

} // namespace detail

template <sender S>
[[nodiscard]] inline detail::NestSender<std::remove_cvref_t<S>> nest(
    S&& sndr, counting_scope::token tok) noexcept(
    std::is_nothrow_constructible_v<std::remove_cvref_t<S>, S&&>) {
    return detail::NestSender<std::remove_cvref_t<S>>(std::forward<S>(sndr), tok.scope());
}

namespace detail {

template <typename Sndr, typename Rcvr>
class AssociateOp {
    using ParentEnv = std::remove_cvref_t<env_of_t<Rcvr>>;
    using ChildEnv  = OverrideStopTokenEnv<ParentEnv>;

    struct AssocReceiver {
        using receiver_concept = receiver_t;
        AssociateOp* op;

        [[nodiscard]] constexpr ChildEnv get_env() const noexcept {
            return ChildEnv{
                (op->scope_ != nullptr) ? op->scope_->stop_token() : inplace_stop_token{},
                ::sluice::execution::get_env(op->rcvr_)};
        }

        template <typename... Args>
        void set_value(Args&&... args) && noexcept {
            counting_scope* const sc = op->release_scope();
            if (sc != nullptr) {
                sc->disassociate();
            }
            ::sluice::execution::set_value(std::move(op->rcvr_), std::forward<Args>(args)...);
        }

        template <typename E>
        void set_error(E&& e) && noexcept {
            counting_scope* const sc = op->release_scope();
            if (sc != nullptr) {
                sc->disassociate();
            }
            ::sluice::execution::set_error(std::move(op->rcvr_), std::forward<E>(e));
        }

        void set_stopped() && noexcept {
            counting_scope* const sc = op->release_scope();
            if (sc != nullptr) {
                sc->disassociate();
            }
            ::sluice::execution::set_stopped(std::move(op->rcvr_));
        }
    };

    using InnerOp = decltype(connect(std::declval<Sndr>(), std::declval<AssocReceiver>()));

public:
    using operation_state_concept = operation_state_t;

    AssociateOp(Sndr&& sndr, counting_scope* scope, bool associated, Rcvr&& rcvr) noexcept
        : scope_(associated ? scope : nullptr),
          rcvr_(std::move(rcvr)),
          inner_(connect(std::move(sndr), AssocReceiver{this})) {}

    AssociateOp(const AssociateOp&) = delete;
    AssociateOp& operator=(const AssociateOp&) = delete;
    AssociateOp(AssociateOp&&) = delete;
    AssociateOp& operator=(AssociateOp&&) = delete;

    ~AssociateOp() noexcept {
        counting_scope* const sc = release_scope();
        if (sc != nullptr) {
            sc->disassociate();
        }
    }

    void start() noexcept {
        if (scope_ == nullptr) {
            set_stopped(std::move(rcvr_));
            return;
        }
        ::sluice::execution::start(inner_);
    }

private:
    counting_scope* release_scope() noexcept {
        counting_scope* const sc = scope_;
        scope_ = nullptr;
        return sc;
    }

    counting_scope* scope_ = nullptr;
    Rcvr            rcvr_;
    InnerOp         inner_;
};

template <typename Sndr>
class AssociateSender {
public:
    using sender_concept = sender_t;

    AssociateSender(Sndr sndr, counting_scope* scope) noexcept(
        std::is_nothrow_move_constructible_v<Sndr>)
        : sndr_(std::move(sndr)),
          scope_(scope),
          associated_(scope != nullptr && scope->try_associate()) {}

    AssociateSender(const AssociateSender&) = delete;
    AssociateSender& operator=(const AssociateSender&) = delete;

    AssociateSender(AssociateSender&& other) noexcept(
        std::is_nothrow_move_constructible_v<Sndr>)
        : sndr_(std::move(other.sndr_)),
          scope_(other.scope_),
          associated_(other.associated_) {
        other.scope_ = nullptr;
        other.associated_ = false;
    }

    AssociateSender& operator=(AssociateSender&&) = delete;

    ~AssociateSender() noexcept {
        if (associated_ && scope_ != nullptr) {
            scope_->disassociate();
        }
    }

    [[nodiscard]] bool associated() const noexcept { return associated_; }

    [[nodiscard]] static constexpr auto get_completion_signatures() noexcept {
        return get_completion_signatures(empty_env{});
    }

    template <typename Env>
    [[nodiscard]] static constexpr auto get_completion_signatures(Env&&) noexcept {
        using ChildEnv = OverrideStopTokenEnv<std::remove_cvref_t<Env>>;
        using Sigs = CompletionSigsOf<Sndr, ChildEnv>;
        return typename SigListAppendUnique<Sigs, set_stopped_t()>::type{};
    }

    template <receiver R>
    [[nodiscard]] AssociateOp<Sndr, std::remove_cvref_t<R>> connect(R&& r) && noexcept {
        counting_scope* const sc = scope_;
        const bool assoc = associated_;
        scope_ = nullptr;
        associated_ = false;
        return AssociateOp<Sndr, std::remove_cvref_t<R>>(
            std::move(sndr_), sc, assoc, std::forward<R>(r));
    }

private:
    Sndr            sndr_;
    counting_scope* scope_ = nullptr;
    bool            associated_ = false;
};

} // namespace detail

template <sender S>
[[nodiscard]] inline detail::AssociateSender<std::remove_cvref_t<S>> associate(
    S&& sndr, counting_scope::token tok) noexcept(
    std::is_nothrow_constructible_v<std::remove_cvref_t<S>, S&&>) {
    return detail::AssociateSender<std::remove_cvref_t<S>>(std::forward<S>(sndr), tok.scope());
}

template <sender S>
[[nodiscard]] inline auto counting_scope::token::associate(S&& sndr) const noexcept {
    return ::sluice::execution::associate(std::forward<S>(sndr), *this);
}

template <sender S>
class SpawnSlot {
    struct Receiver {
        using receiver_concept = receiver_t;
        SpawnSlot* slot;

        [[nodiscard]] prop<get_stop_token_t, inplace_stop_token> get_env() const noexcept {
            return prop<get_stop_token_t, inplace_stop_token>{get_stop_token, slot->scope_->stop_token()};
        }

        template <typename... Args>
        void set_value(Args&&... args) && noexcept {
            detail::discard_values(std::forward<Args>(args)...);
            slot->finish();
        }

        template <typename E>
        void set_error(E&&) && noexcept {
            slot->finish();
        }

        void set_stopped() && noexcept {
            slot->finish();
        }
    };

    using InnerOp = decltype(connect(std::declval<S>(), std::declval<Receiver>()));

public:
    SpawnSlot() noexcept = default;
    SpawnSlot(const SpawnSlot&) = delete;
    SpawnSlot& operator=(const SpawnSlot&) = delete;
    SpawnSlot(SpawnSlot&&) = delete;
    SpawnSlot& operator=(SpawnSlot&&) = delete;

    ~SpawnSlot() noexcept {
        if (busy_.load(std::memory_order_acquire) != 0u) {
            ::sluice::cxx::detail::fatal_dtor_error("SpawnSlot", Error::busy);
        }
    }

    [[nodiscard]] bool is_idle() const noexcept {
        return busy_.load(std::memory_order_acquire) == 0u;
    }

    template <typename SArg>
    [[nodiscard]] Status try_start(SArg&& sndr, counting_scope::token tok) noexcept {
        if (!tok.valid()) {
            return Status(Error::invalid_arg);
        }
        uint8_t expected = 0u;
        if (!busy_.compare_exchange_strong(
                expected, 1u, std::memory_order_acq_rel, std::memory_order_acquire)) {
            return Status(Error::busy);
        }
        if (!tok.try_associate()) {
            busy_.store(0u, std::memory_order_release);
            return Status(Error::busy);
        }
        scope_ = tok.scope();
        op_.emplace_with([&]() noexcept {
            return connect(std::forward<SArg>(sndr), Receiver{this});
        });
        ::sluice::execution::start(op_.get());
        return Status::ok();
    }

private:
    void finish() noexcept {
        counting_scope* const sc = scope_;
        scope_ = nullptr;
        op_.reset();
        busy_.store(0u, std::memory_order_release);
        sc->disassociate();
    }

    counting_scope*              scope_ = nullptr;
    detail::SlotStorage<InnerOp> op_{};
    std::atomic<uint8_t>         busy_{0u};
};

template <sender S>
[[nodiscard]] inline Status spawn_in(
    SpawnSlot<std::remove_cvref_t<S>>& slot,
    S&& sndr,
    counting_scope::token tok) noexcept {
    return slot.try_start(std::forward<S>(sndr), tok);
}

template <sender S, std::size_t SlotBytes, std::size_t SlotCount>
[[nodiscard]] inline Status spawn(
    S&& sndr,
    counting_scope::token tok,
    ScopeSlab<SlotBytes, SlotCount>& slab) noexcept {
    using SlabT = ScopeSlab<SlotBytes, SlotCount>;
    using OpT   = detail::SlabSpawnOp<SlabT, std::remove_cvref_t<S>>;
    static_assert(sizeof(OpT) <= SlabT::slot_bytes(),
                  "ScopeSlab SlotBytes is too small for spawned operation state");
    static_assert(alignof(OpT) <= SlabT::kAlignment,
                  "ScopeSlab alignment is too small for spawned operation state");
    if (!tok.valid()) {
        return Status(Error::invalid_arg);
    }
    if (!tok.try_associate()) {
        return Status(Error::busy);
    }
    void* const mem = slab.allocate(sizeof(OpT));
    if (mem == nullptr) {
        tok.disassociate();
        return Status(Error::no_mem);
    }
    auto* const op = ::new (mem) OpT(tok.scope(), &slab, std::forward<S>(sndr));
    op->start();
    return Status::ok();
}

#if !SLUICE_CXX_HEAP_ALLOC_FORBIDDEN
template <sender S>
[[nodiscard]] inline Status spawn(S&& sndr, counting_scope::token tok) noexcept {
    using OpT = detail::HeapSpawnOp<std::remove_cvref_t<S>>;
    if (!tok.valid()) {
        return Status(Error::invalid_arg);
    }
    if (!tok.try_associate()) {
        return Status(Error::busy);
    }
    void* mem = nullptr;
    if constexpr (alignof(OpT) > __STDCPP_DEFAULT_NEW_ALIGNMENT__) {
        mem = ::operator new(sizeof(OpT), std::align_val_t{alignof(OpT)}, std::nothrow);
    } else {
        mem = ::operator new(sizeof(OpT), std::nothrow);
    }
    if (mem == nullptr) {
        tok.disassociate();
        return Status(Error::no_mem);
    }
    auto* const op = ::new (mem) OpT(tok.scope(), std::forward<S>(sndr));
    op->start();
    return Status::ok();
}
#endif // !SLUICE_CXX_HEAP_ALLOC_FORBIDDEN

// ============================================================================
// 8. sync_wait with Non-Blocking Callback Law Guard & B02 Retirement Barrier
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
            in_place,
            std::make_tuple(
                std::forward<T0>(v0),
                std::forward<T1>(v1),
                std::forward<Rest>(rest)...));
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
