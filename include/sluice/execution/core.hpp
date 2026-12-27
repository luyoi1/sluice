#ifndef SLUICE_EXECUTION_CORE_HPP
#define SLUICE_EXECUTION_CORE_HPP

// Sluice P2300 Execution Core: internal helpers, zero-alloc stop tokens,
// tags, queryable environments, completion signatures, CPOs, concepts,
// StopCallbackSlot, sender_adaptor_closure, and read_env(query).
//
// Strictly header-only, 0-ABI, zero <coroutine>, zero <concepts>, zero <mutex>,
// zero <stop_token>, zero <optional>, zero <variant>, zero <execution> (Mode 0),
// zero <sluice/cxx.hpp> umbrella pull-in. Compiles cleanly under:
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

#include <sluice/cxx/error.hpp>
#include <sluice/cxx/expected.hpp>
#include <sluice/cxx/types.hpp>

#if !((defined(_MSVC_LANG) && _MSVC_LANG >= 202002L) || __cplusplus >= 202002L)
#  error "<sluice/execution/core.hpp> requires C++20 or later"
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

using ::sluice::cxx::CqRef;
using ::sluice::cxx::Error;
using ::sluice::cxx::Expected;
using ::sluice::cxx::GroupRef;
using ::sluice::cxx::LaneClass;
using ::sluice::cxx::Priority;
using ::sluice::cxx::PriorityFlags;
using ::sluice::cxx::Status;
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
    std::is_same_v<typename std::remove_cvref_t<S>::sender_concept, sender_t>;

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


// Promote zero-alloc StopCallbackSlot for downstream adapters (e.g. MicroScheduler)
// without requiring placement ::new in downstream headers.
using detail::StopCallbackSlot;

// Lightweight P2300 sender_adaptor_closure CRTP base enabling `sender | adaptor`
// piping without pulling in combinators.hpp.
// `operator|` is defined at namespace scope (found via ADL on the CRTP base)
// rather than as dual hidden friends, avoiding MSVC C2676 on chained pipes
// whose LHS sender captures a closure-scoped lambda.
template <typename Derived>
struct sender_adaptor_closure {};

template <sender S, typename Closure>
    requires std::is_base_of_v<
                 sender_adaptor_closure<std::remove_cvref_t<Closure>>,
                 std::remove_cvref_t<Closure>> &&
             std::is_convertible_v<
                 const volatile std::remove_cvref_t<Closure>*,
                 const volatile sender_adaptor_closure<std::remove_cvref_t<Closure>>*> &&
             requires(S&& s, Closure&& c) { std::forward<Closure>(c)(std::forward<S>(s)); }
[[nodiscard]] constexpr auto operator|(S&& sndr, Closure&& self) noexcept(
    noexcept(std::forward<Closure>(self)(std::forward<S>(sndr)))) {
    return std::forward<Closure>(self)(std::forward<S>(sndr));
}

namespace detail {
// Also expose `operator|` in `detail` so ADL on `detail::*Sender` templates
// still finds it on MSVC when a sender's template argument contains a
// closure-member lambda (which otherwise trips an MSVC ADL lookup bug).
using ::sluice::execution::operator|;
} // namespace detail

// --- read_env(query) (P2300 / C++26 zero-alloc environment query sender) ---

template <typename Query, typename Rcvr>
class ReadEnvOp {
public:
    using operation_state_concept = operation_state_t;

    constexpr ReadEnvOp(Query q, Rcvr&& rcvr) noexcept(
        std::is_nothrow_move_constructible_v<Query> &&
        std::is_nothrow_move_constructible_v<Rcvr>)
        : query_(std::move(q)), rcvr_(std::move(rcvr)) {}

    ReadEnvOp(const ReadEnvOp&) = delete;
    ReadEnvOp& operator=(const ReadEnvOp&) = delete;
    ReadEnvOp(ReadEnvOp&&) = delete;
    ReadEnvOp& operator=(ReadEnvOp&&) = delete;

    void start() & noexcept {
        auto val = query_(get_env(rcvr_));
        set_value(std::move(rcvr_), std::move(val));
    }

private:
    SLUICE_EXEC_NO_UNIQUE_ADDRESS Query query_;
    Rcvr                                rcvr_;
};

template <typename Query>
struct ReadEnvSender {
    using sender_concept = sender_t;

    SLUICE_EXEC_NO_UNIQUE_ADDRESS Query query_;

    template <typename Env>
        requires requires(const Env& e, const Query& q) { q(e); } &&
                 (!std::is_void_v<decltype(std::declval<const Query&>()(std::declval<const Env&>()))>)
    [[nodiscard]] static constexpr auto get_completion_signatures(const Env&) noexcept
        -> completion_signatures<set_value_t(
            std::decay_t<decltype(std::declval<const Query&>()(std::declval<const Env&>()))>)> {
        return {};
    }

    template <receiver R>
        requires requires(const env_of_t<std::remove_cvref_t<R>>& e, const Query& q) { q(e); }
    [[nodiscard]] constexpr ReadEnvOp<Query, std::remove_cvref_t<R>> connect(R&& r) const& noexcept(
        std::is_nothrow_copy_constructible_v<Query> &&
        std::is_nothrow_constructible_v<std::remove_cvref_t<R>, R&&>) {
        return ReadEnvOp<Query, std::remove_cvref_t<R>>(query_, std::forward<R>(r));
    }

    template <receiver R>
        requires requires(const env_of_t<std::remove_cvref_t<R>>& e, const Query& q) { q(e); }
    [[nodiscard]] constexpr ReadEnvOp<Query, std::remove_cvref_t<R>> connect(R&& r) && noexcept(
        std::is_nothrow_move_constructible_v<Query> &&
        std::is_nothrow_constructible_v<std::remove_cvref_t<R>, R&&>) {
        return ReadEnvOp<Query, std::remove_cvref_t<R>>(std::move(query_), std::forward<R>(r));
    }
};

template <typename Query>
[[nodiscard]] constexpr ReadEnvSender<std::decay_t<Query>> read_env(Query q) noexcept(
    std::is_nothrow_move_constructible_v<std::decay_t<Query>>) {
    return ReadEnvSender<std::decay_t<Query>>{std::move(q)};
}

} // namespace execution
} // namespace sluice

#endif // SLUICE_EXECUTION_CORE_HPP
