#ifndef SLUICE_CXX_CORO_TASK_HPP
#define SLUICE_CXX_CORO_TASK_HPP

#include <sluice/cxx/coro/cancel.hpp>
#include <sluice/cxx/engine.hpp>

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

namespace sluice {
namespace cxx {
namespace coro {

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

#endif // SLUICE_CXX_CORO_TASK_HPP
