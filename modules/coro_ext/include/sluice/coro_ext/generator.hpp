#ifndef SLUICE_CORO_EXT_GENERATOR_HPP
#define SLUICE_CORO_EXT_GENERATOR_HPP

#include <atomic>
#include <cassert>
#include <coroutine>
#include <cstddef>
#include <cstdint>
#include <memory>
#include <new>
#include <type_traits>
#include <utility>

#include <sluice/coro_ext/channel.hpp>
#include <sluice/coro_ext/detail.hpp>
#include <sluice/cxx/coro.hpp>

namespace sluice {
namespace coro_ext {

enum class PullKind : uint8_t {
    item  = 0u,
    end   = 1u,
    error = 2u,
};

template <typename T>
class [[nodiscard]] PullResult {
    static_assert(!std::is_void_v<T> && !std::is_reference_v<T> &&
                      !std::is_const_v<T> && !std::is_volatile_v<T>,
                  "PullResult requires an unqualified object type T");
    static_assert(std::is_nothrow_move_constructible_v<T>,
                  "PullResult requires nothrow move-constructible T");
    static_assert(std::is_nothrow_destructible_v<T>,
                  "PullResult requires nothrow destructible T");

public:
    PullResult() noexcept = default;

    [[nodiscard]] static PullResult from_item(T&& v) noexcept {
        PullResult r;
        r.storage_.emplace(std::move(v));
        r.kind_ = PullKind::item;
        return r;
    }

    [[nodiscard]] static PullResult from_end() noexcept {
        return PullResult{};
    }

    [[nodiscard]] static PullResult from_error(::sluice::cxx::Error err) noexcept {
        PullResult r;
        r.err_ = err;
        r.kind_ = PullKind::error;
        return r;
    }

    PullResult(const PullResult&) = delete;
    PullResult& operator=(const PullResult&) = delete;

    PullResult(PullResult&& other) noexcept
        : err_(other.err_), kind_(other.kind_) {
        if (other.kind_ == PullKind::item) {
            storage_.emplace(other.storage_.take());
        }
        other.kind_ = PullKind::end;
        other.err_ = ::sluice::cxx::Error::internal;
    }

    PullResult& operator=(PullResult&& other) noexcept {
        if (this != &other) {
            storage_.reset();
            err_ = other.err_;
            kind_ = other.kind_;
            if (other.kind_ == PullKind::item) {
                storage_.emplace(other.storage_.take());
            }
            other.kind_ = PullKind::end;
            other.err_ = ::sluice::cxx::Error::internal;
        }
        return *this;
    }

    ~PullResult() noexcept = default;

    [[nodiscard]] PullKind kind() const noexcept { return kind_; }
    [[nodiscard]] bool has_item() const noexcept { return kind_ == PullKind::item; }
    [[nodiscard]] bool is_end() const noexcept { return kind_ == PullKind::end; }
    [[nodiscard]] bool is_error() const noexcept { return kind_ == PullKind::error; }
    [[nodiscard]] explicit operator bool() const noexcept { return has_item(); }

    [[nodiscard]] T& value() & noexcept {
        assert(kind_ == PullKind::item && "PullResult::value called without item");
        return storage_.get();
    }
    [[nodiscard]] const T& value() const& noexcept {
        assert(kind_ == PullKind::item && "PullResult::value called without item");
        return storage_.get();
    }
    [[nodiscard]] T&& value() && noexcept {
        assert(kind_ == PullKind::item && "PullResult::value called without item");
        return std::move(storage_.get());
    }
    [[nodiscard]] ::sluice::cxx::Error error() const noexcept {
        assert(kind_ == PullKind::error && "PullResult::error called without error");
        return err_;
    }

private:
    detail::SlotStorage<T> storage_{};
    ::sluice::cxx::Error   err_ = ::sluice::cxx::Error::internal;
    PullKind               kind_ = PullKind::end;
};

struct GenFailTag {
    ::sluice::cxx::Error err;
};

[[nodiscard]] constexpr GenFailTag fail(::sluice::cxx::Error err) noexcept {
    return GenFailTag{err};
}

template <typename T>
class AsyncGenerator;

template <typename T>
class AsyncGeneratorIterator;

struct AsyncGeneratorSentinel {};

namespace detail {

inline constexpr uint8_t kGenSuspended = 0u;
inline constexpr uint8_t kGenRunning   = 1u;
inline constexpr uint8_t kGenDone      = 2u;

template <typename T>
struct IsGenUnwrapTag : std::false_type {};

template <typename ExpT>
struct IsGenUnwrapTag<::sluice::cxx::coro::detail::UnwrapTag<ExpT>> : std::true_type {};

template <typename T>
struct IsSluiceTask : std::false_type {};

template <typename U>
struct IsSluiceTask<::sluice::cxx::coro::Task<U>> : std::true_type {};

template <typename ExpT, typename GenT>
class GenUnwrapAwaiter {
    using DecayExp = std::decay_t<ExpT>;
    using ValueT = typename DecayExp::value_type;
    static constexpr bool kIsLvalueBorrow = std::is_lvalue_reference_v<ExpT>;

    using LvalueRefT = std::conditional_t<
        std::is_const_v<std::remove_reference_t<ExpT>>,
        std::add_lvalue_reference_t<std::add_const_t<ValueT>>,
        std::add_lvalue_reference_t<ValueT>>;
    using ResumeRetT = std::conditional_t<
        std::is_void_v<ValueT>,
        void,
        std::conditional_t<kIsLvalueBorrow, LvalueRefT, ValueT>>;

public:
    explicit GenUnwrapAwaiter(ExpT&& e) noexcept(std::is_nothrow_constructible_v<ExpT, ExpT&&>)
        : exp_(std::forward<ExpT>(e)) {}

    [[nodiscard]] bool await_ready() const noexcept { return exp_.has_value(); }

    template <typename PromiseT>
    [[nodiscard]] std::coroutine_handle<> await_suspend(
        std::coroutine_handle<PromiseT> self) noexcept {
        return self.promise().fail_and_transfer(exp_.error());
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

struct GenYieldAwaiter {
    [[nodiscard]] constexpr bool await_ready() const noexcept { return false; }

    template <typename PromiseT>
    [[nodiscard]] std::coroutine_handle<> await_suspend(
        std::coroutine_handle<PromiseT> self) noexcept {
        return self.promise().yield_and_transfer();
    }

    constexpr void await_resume() const noexcept {}
};

struct GenErrorTransferAwaiter {
    ::sluice::cxx::Error err = ::sluice::cxx::Error::internal;
    bool set_err = false;

    [[nodiscard]] constexpr bool await_ready() const noexcept { return false; }

    template <typename PromiseT>
    [[nodiscard]] std::coroutine_handle<> await_suspend(
        std::coroutine_handle<PromiseT> self) noexcept {
        if (set_err) {
            return self.promise().fail_and_transfer(err);
        }
        return self.promise().transfer_done();
    }

    constexpr void await_resume() const noexcept {}
};

struct GenFinalAwaiter {
    [[nodiscard]] constexpr bool await_ready() const noexcept { return false; }

    template <typename PromiseT>
    [[nodiscard]] std::coroutine_handle<> await_suspend(
        std::coroutine_handle<PromiseT> self) noexcept {
        return self.promise().final_transfer();
    }

    constexpr void await_resume() const noexcept {}
};

template <typename T>
struct AsyncGeneratorPromise {
    static_assert(!std::is_void_v<T> && !std::is_reference_v<T> &&
                      !std::is_const_v<T> && !std::is_volatile_v<T>,
                  "AsyncGenerator requires an unqualified object type T");
    static_assert(std::is_nothrow_move_constructible_v<T>,
                  "AsyncGenerator requires nothrow move-constructible T");
    static_assert(std::is_nothrow_destructible_v<T>,
                  "AsyncGenerator requires nothrow destructible T");
    static_assert(alignof(T) <= ::sluice::cxx::coro::kMaxFrameAlignment,
                  "AsyncGenerator T alignment exceeds kMaxFrameAlignment (64B)");

    AsyncGeneratorPromise() noexcept = default;
    AsyncGeneratorPromise(const AsyncGeneratorPromise&) = delete;
    AsyncGeneratorPromise& operator=(const AsyncGeneratorPromise&) = delete;

    [[nodiscard]] AsyncGenerator<T> get_return_object() noexcept;
    [[nodiscard]] static AsyncGenerator<T> get_return_object_on_allocation_failure() noexcept;

    [[nodiscard]] constexpr std::suspend_always initial_suspend() const noexcept { return {}; }
    [[nodiscard]] constexpr GenFinalAwaiter final_suspend() const noexcept { return {}; }

    void return_void() noexcept {}

    void unhandled_exception() noexcept {
        ::sluice::cxx::detail::fatal_dtor_error(
            "AsyncGenerator::unhandled_exception", ::sluice::cxx::Error::internal);
    }

    template <typename U = T,
              std::enable_if_t<
                  !::sluice::cxx::detail::is_unexpected_impl<std::decay_t<U>>::value &&
                      std::is_constructible_v<T, U&&>,
                  int> = 0>
    [[nodiscard]] GenYieldAwaiter yield_value(U&& v) noexcept(
        std::is_nothrow_constructible_v<T, U&&>) {
        slot_.emplace(std::forward<U>(v));
        outcome_ = PullKind::item;
        return {};
    }

    [[nodiscard]] GenErrorTransferAwaiter yield_value(
        const ::sluice::cxx::Unexpected<::sluice::cxx::Error>& u) noexcept {
        err_ = u.error();
        outcome_ = PullKind::error;
        return GenErrorTransferAwaiter{err_, false};
    }

    // await_transform family
    [[nodiscard]] ::sluice::cxx::coro::detail::CurrentEnvAwaiter await_transform(
        ::sluice::cxx::coro::detail::CurrentEnvTag) const noexcept {
        return ::sluice::cxx::coro::detail::CurrentEnvAwaiter{env_};
    }

    [[nodiscard]] GenErrorTransferAwaiter await_transform(GenFailTag tag) const noexcept {
        return GenErrorTransferAwaiter{tag.err, true};
    }

    template <typename ExpT,
              std::enable_if_t<
                  std::is_same_v<typename std::decay_t<ExpT>::error_type,
                                 ::sluice::cxx::Error>,
                  int> = 0>
    [[nodiscard]] GenUnwrapAwaiter<ExpT, T> await_transform(
        ::sluice::cxx::coro::detail::UnwrapTag<ExpT>&& tag) noexcept(
        std::is_nothrow_constructible_v<ExpT, ExpT&&>) {
        return GenUnwrapAwaiter<ExpT, T>(std::forward<ExpT>(tag.exp));
    }

    template <typename U>
    [[nodiscard]] auto await_transform(::sluice::cxx::coro::Task<U>&& child) noexcept {
        ::sluice::cxx::coro::detail::TaskAccess::set_env_if_valid(child, env_);
        return std::move(child).operator co_await();
    }

    template <typename A,
              std::enable_if_t<
                  !std::is_same_v<std::decay_t<A>, ::sluice::cxx::coro::detail::CurrentEnvTag> &&
                      !std::is_same_v<std::decay_t<A>, GenFailTag> &&
                      !IsGenUnwrapTag<std::decay_t<A>>::value &&
                      !IsSluiceTask<std::decay_t<A>>::value,
                  int> = 0>
#if SLUICE_CXX_HAS_CONCEPTS
        requires ::sluice::cxx::coro::Awaitable<A&&, AsyncGeneratorPromise<T>>
#endif
    [[nodiscard]] decltype(auto) await_transform(A&& a) noexcept {
        using D = std::remove_reference_t<A>;
        if constexpr (std::is_base_of_v<::sluice::cxx::coro::detail::EnvAwareTag, D> &&
                      !std::is_const_v<D>) {
            a.bind_parent_env(env_);
        }
        if constexpr (::sluice::cxx::coro::detail::kNeedsImmovableAwaiterProxy<A&&>) {
            return ::sluice::cxx::coro::detail::ImmovableAwaiterProxy<D>{std::addressof(a)};
        } else {
            return std::forward<A>(a);
        }
    }

    // 1. Free-function custom arena allocator overload
    template <typename Arena, typename... Args>
#if SLUICE_CXX_HAS_CONCEPTS
        requires ::sluice::cxx::coro::CoroFrameArena<Arena>
#endif
    static void* operator new(std::size_t sz,
                              std::allocator_arg_t,
                              Arena& arena,
                              Args&&...) noexcept {
        static_assert(::sluice::cxx::coro::detail::CheckArenaAlignment<Arena>::ok,
                      "Coroutine Arena::kAlignment must be >= kMaxFrameAlignment (64B)");
        return alloc_frame_from_arena(sz, arena);
    }

    // 2. Member-function custom arena allocator overload
    template <typename Obj,
              typename Arena,
              typename... Args,
              std::enable_if_t<!std::is_same_v<std::decay_t<Obj>, std::allocator_arg_t>, int> = 0>
#if SLUICE_CXX_HAS_CONCEPTS
        requires ::sluice::cxx::coro::CoroFrameArena<Arena>
#endif
    static void* operator new(std::size_t sz,
                              Obj&&,
                              std::allocator_arg_t,
                              Arena& arena,
                              Args&&...) noexcept {
        static_assert(::sluice::cxx::coro::detail::CheckArenaAlignment<Arena>::ok,
                      "Coroutine Arena::kAlignment must be >= kMaxFrameAlignment (64B)");
        return alloc_frame_from_arena(sz, arena);
    }

    // 3. Default global heap overload (gated by SLUICE_CXX_CORO_DEFAULT_HEAP_ENABLED)
#if SLUICE_CXX_CORO_DEFAULT_HEAP_ENABLED
    static void* operator new(std::size_t sz) noexcept {
        return alloc_frame_from_heap(sz);
    }
#else
    static void* operator new(std::size_t) = delete;
#endif

    // 4. Sized class operator delete (GCC always_inline prevents -Werror=mismatched-new-delete at -O0)
#if defined(__GNUC__) && !defined(__clang__)
    __attribute__((__always_inline__))
#endif
    static void operator delete(void* ptr, std::size_t sz) noexcept {
        free_frame(ptr, sz);
    }

    // Transfer helpers
    [[nodiscard]] std::coroutine_handle<> yield_and_transfer() noexcept {
        env_ = nullptr;
        lifecycle_.store(kGenSuspended, std::memory_order_release);
        std::coroutine_handle<> next = std::exchange(consumer_, {});
        return next ? next : std::noop_coroutine();
    }

    [[nodiscard]] std::coroutine_handle<> fail_and_transfer(::sluice::cxx::Error err) noexcept {
        err_ = err;
        outcome_ = PullKind::error;
        return transfer_done();
    }

    [[nodiscard]] std::coroutine_handle<> transfer_done() noexcept {
        env_ = nullptr;
        lifecycle_.store(kGenDone, std::memory_order_release);
        std::coroutine_handle<> next = std::exchange(consumer_, {});
        return next ? next : std::noop_coroutine();
    }

    [[nodiscard]] std::coroutine_handle<> final_transfer() noexcept {
        env_ = nullptr;
        outcome_ = (outcome_ == PullKind::error) ? PullKind::error : PullKind::end;
        lifecycle_.store(kGenDone, std::memory_order_release);
        std::coroutine_handle<> next = std::exchange(consumer_, {});
        return next ? next : std::noop_coroutine();
    }

    [[nodiscard]] uint8_t lifecycle() const noexcept {
        return lifecycle_.load(std::memory_order_acquire);
    }

    void set_env(const ::sluice::cxx::coro::CoroEnv* env) noexcept { env_ = env; }
    void set_consumer(std::coroutine_handle<> h) noexcept { consumer_ = h; }
    void mark_running() noexcept { lifecycle_.store(kGenRunning, std::memory_order_release); }

    [[nodiscard]] PullKind outcome() const noexcept { return outcome_; }
    [[nodiscard]] ::sluice::cxx::Error error() const noexcept { return err_; }

    [[nodiscard]] T take_item() noexcept {
        T val(slot_.take());
        outcome_ = PullKind::end;
        return val;
    }

private:
    std::atomic<uint8_t>               lifecycle_{kGenSuspended};
    PullKind                           outcome_ = PullKind::end;
    ::sluice::cxx::Error               err_ = ::sluice::cxx::Error::internal;
    SlotStorage<T>                     slot_{};
    std::coroutine_handle<>            consumer_{};
    const ::sluice::cxx::coro::CoroEnv* env_ = nullptr;
};

} // namespace detail

template <typename T>
class [[nodiscard]] AsyncGenerator {
public:
    using promise_type = detail::AsyncGeneratorPromise<T>;
    using handle_type  = std::coroutine_handle<promise_type>;
    using value_type   = T;

    AsyncGenerator() noexcept = default;
    AsyncGenerator(const AsyncGenerator&) = delete;
    AsyncGenerator& operator=(const AsyncGenerator&) = delete;

    AsyncGenerator(AsyncGenerator&& other) noexcept
        : handle_(std::exchange(other.handle_, {})),
          oom_(std::exchange(other.oom_, false)) {}

    AsyncGenerator& operator=(AsyncGenerator&& other) noexcept {
        if (this != &other) {
            close();
            handle_ = std::exchange(other.handle_, {});
            oom_ = std::exchange(other.oom_, false);
        }
        return *this;
    }

    ~AsyncGenerator() noexcept {
        close();
    }

    [[nodiscard]] bool valid() const noexcept { return handle_ != nullptr || oom_; }
    [[nodiscard]] bool alloc_failed() const noexcept { return oom_; }

    void close() noexcept {
        oom_ = false;
        if (handle_ != nullptr) {
            if (handle_.promise().lifecycle() == detail::kGenRunning) {
                ::sluice::cxx::detail::fatal_dtor_error(
                    "AsyncGenerator", ::sluice::cxx::Error::busy);
            }
            std::exchange(handle_, {}).destroy();
        }
    }

    class [[nodiscard]] NextAwaiter : public ::sluice::cxx::coro::detail::EnvAwareTag {
    public:
        explicit NextAwaiter(AsyncGenerator* gen) noexcept : gen_(gen) {}

        void bind_parent_env(const ::sluice::cxx::coro::CoroEnv* env) noexcept {
            parent_env_ = env;
        }

        [[nodiscard]] bool await_ready() const noexcept {
            if (gen_ == nullptr || gen_->oom_ || gen_->handle_ == nullptr) {
                return true;
            }
            return gen_->handle_.promise().lifecycle() == detail::kGenDone;
        }

        [[nodiscard]] std::coroutine_handle<> await_suspend(
            std::coroutine_handle<> consumer) noexcept {
            auto& p = gen_->handle_.promise();
            assert(p.lifecycle() == detail::kGenSuspended &&
                   "AsyncGenerator::next called on non-suspended generator");
            p.set_env(parent_env_);
            p.set_consumer(consumer);
            p.mark_running();
            return gen_->handle_;
        }

        [[nodiscard]] PullResult<T> await_resume() noexcept {
            if (gen_ == nullptr) {
                return PullResult<T>::from_end();
            }
            if (std::exchange(gen_->oom_, false)) {
                return PullResult<T>::from_error(::sluice::cxx::Error::no_mem);
            }
            if (gen_->handle_ == nullptr) {
                return PullResult<T>::from_end();
            }
            auto& p = gen_->handle_.promise();
            const PullKind kind = p.outcome();
            if (kind == PullKind::item) {
                return PullResult<T>::from_item(p.take_item());
            }
            if (kind == PullKind::error) {
                const ::sluice::cxx::Error e = p.error();
                std::exchange(gen_->handle_, {}).destroy();
                return PullResult<T>::from_error(e);
            }
            std::exchange(gen_->handle_, {}).destroy();
            return PullResult<T>::from_end();
        }

    private:
        AsyncGenerator*                    gen_ = nullptr;
        const ::sluice::cxx::coro::CoroEnv* parent_env_ = nullptr;
    };

    class [[nodiscard]] BeginAwaiter : public ::sluice::cxx::coro::detail::EnvAwareTag {
    public:
        explicit BeginAwaiter(AsyncGenerator* gen) noexcept : next_(gen), gen_(gen) {}

        void bind_parent_env(const ::sluice::cxx::coro::CoroEnv* env) noexcept {
            next_.bind_parent_env(env);
        }

        [[nodiscard]] bool await_ready() const noexcept { return next_.await_ready(); }
        [[nodiscard]] std::coroutine_handle<> await_suspend(
            std::coroutine_handle<> consumer) noexcept {
            return next_.await_suspend(consumer);
        }
        [[nodiscard]] AsyncGeneratorIterator<T> await_resume() noexcept;

    private:
        NextAwaiter     next_;
        AsyncGenerator* gen_ = nullptr;
    };

    [[nodiscard]] NextAwaiter next() noexcept { return NextAwaiter(this); }
    [[nodiscard]] BeginAwaiter begin() noexcept { return BeginAwaiter(this); }
    [[nodiscard]] static constexpr AsyncGeneratorSentinel end() noexcept { return {}; }

private:
    friend struct detail::AsyncGeneratorPromise<T>;

    explicit AsyncGenerator(handle_type h) noexcept : handle_(h), oom_(false) {}
    static AsyncGenerator make_oom() noexcept {
        AsyncGenerator g;
        g.oom_ = true;
        return g;
    }

    handle_type handle_{};
    bool        oom_ = false;
};

namespace detail {

template <typename T>
inline AsyncGenerator<T> AsyncGeneratorPromise<T>::get_return_object() noexcept {
    return AsyncGenerator<T>(AsyncGenerator<T>::handle_type::from_promise(*this));
}

template <typename T>
inline AsyncGenerator<T> AsyncGeneratorPromise<T>::get_return_object_on_allocation_failure() noexcept {
    return AsyncGenerator<T>::make_oom();
}

} // namespace detail

template <typename T>
class AsyncGeneratorIterator {
public:
    AsyncGeneratorIterator() noexcept = default;
    AsyncGeneratorIterator(AsyncGenerator<T>* gen, PullResult<T>&& cur) noexcept
        : gen_(gen), cur_(std::move(cur)) {}

    AsyncGeneratorIterator(const AsyncGeneratorIterator&) = delete;
    AsyncGeneratorIterator& operator=(const AsyncGeneratorIterator&) = delete;
    AsyncGeneratorIterator(AsyncGeneratorIterator&&) noexcept = default;
    AsyncGeneratorIterator& operator=(AsyncGeneratorIterator&&) noexcept = default;

    class [[nodiscard]] AdvanceAwaiter : public ::sluice::cxx::coro::detail::EnvAwareTag {
    public:
        explicit AdvanceAwaiter(AsyncGeneratorIterator* it) noexcept
            : next_(it->gen_), it_(it) {}

        void bind_parent_env(const ::sluice::cxx::coro::CoroEnv* env) noexcept {
            next_.bind_parent_env(env);
        }

        [[nodiscard]] bool await_ready() const noexcept { return next_.await_ready(); }
        [[nodiscard]] std::coroutine_handle<> await_suspend(
            std::coroutine_handle<> consumer) noexcept {
            return next_.await_suspend(consumer);
        }
        AsyncGeneratorIterator& await_resume() noexcept {
            it_->cur_ = next_.await_resume();
            return *it_;
        }

    private:
        typename AsyncGenerator<T>::NextAwaiter next_;
        AsyncGeneratorIterator*                 it_ = nullptr;
    };

    [[nodiscard]] AdvanceAwaiter operator++() noexcept { return AdvanceAwaiter(this); }

    [[nodiscard]] bool operator!=(AsyncGeneratorSentinel) const noexcept {
        return cur_.has_item();
    }
    [[nodiscard]] bool operator==(AsyncGeneratorSentinel) const noexcept {
        return !cur_.has_item();
    }

    [[nodiscard]] T& operator*() noexcept { return cur_.value(); }
    [[nodiscard]] const T& operator*() const noexcept { return cur_.value(); }

    [[nodiscard]] ::sluice::cxx::Status status() const noexcept {
        return cur_.is_error() ? ::sluice::cxx::Status(cur_.error())
                               : ::sluice::cxx::Status::ok();
    }
    [[nodiscard]] const PullResult<T>& result() const noexcept { return cur_; }

private:
    AsyncGenerator<T>* gen_ = nullptr;
    PullResult<T>      cur_{};
};

template <typename T>
inline AsyncGeneratorIterator<T> AsyncGenerator<T>::BeginAwaiter::await_resume() noexcept {
    return AsyncGeneratorIterator<T>(gen_, next_.await_resume());
}

// ============================================================================
// Channel Pipeline Adapters: from_channel / to_channel
// ============================================================================

namespace detail {

template <typename Arena, typename T, std::size_t Capacity>
inline AsyncGenerator<T> from_channel_cq_coro(
    std::allocator_arg_t,
    Arena&,
    AsyncChannel<T, Capacity>& ch,
    ::sluice::cxx::coro::CoroCqDispatcher* cq_disp,
    ::sluice::cxx::coro::CancelToken cancel) noexcept {
    if (cq_disp == nullptr) {
        co_await fail(::sluice::cxx::Error::invalid_arg);
    }
    for (;;) {
        const auto& env = co_await ::sluice::cxx::coro::current_env();
        const auto eff_cancel = cancel.valid() ? cancel : env.cancel;
        auto res = co_await ch.recv(*cq_disp, eff_cancel);
        if (!res) {
            if (res.error() == ::sluice::cxx::Error::engine_closing) {
                co_return;
            }
            co_await fail(res.error());
        }
        co_yield std::move(*res);
    }
}

template <typename Arena, typename T, std::size_t Capacity>
inline ::sluice::cxx::coro::Task<::sluice::cxx::Status> to_channel_cq_coro(
    std::allocator_arg_t,
    Arena&,
    AsyncGenerator<T> gen,
    AsyncChannel<T, Capacity>& ch,
    ::sluice::cxx::coro::CoroCqDispatcher* cq_disp,
    bool close_on_finish,
    ::sluice::cxx::coro::CancelToken cancel) noexcept {
    const auto& env = co_await ::sluice::cxx::coro::current_env();
    const auto eff_cancel = cancel.valid() ? cancel : env.cancel;
    if (cq_disp == nullptr) {
        if (close_on_finish) {
            ch.close();
        }
        co_return ::sluice::cxx::Status(::sluice::cxx::Error::invalid_arg);
    }
    for (;;) {
        auto item = co_await gen.next();
        if (item.is_end()) {
            if (close_on_finish) {
                ch.close();
            }
            co_return ::sluice::cxx::Status::ok();
        }
        if (item.is_error()) {
            if (close_on_finish) {
                ch.close();
            }
            co_return ::sluice::cxx::Status(item.error());
        }
        const auto st = co_await ch.send(*cq_disp, std::move(item).value(), eff_cancel);
        if (!st) {
            if (close_on_finish) {
                ch.close();
            }
            co_return st;
        }
    }
}

#if SLUICE_CXX_CORO_DEFAULT_HEAP_ENABLED
template <typename T, std::size_t Capacity>
inline AsyncGenerator<T> from_channel_cq_heap_coro(
    AsyncChannel<T, Capacity>& ch,
    ::sluice::cxx::coro::CoroCqDispatcher* cq_disp,
    ::sluice::cxx::coro::CancelToken cancel) {
    if (cq_disp == nullptr) {
        co_await fail(::sluice::cxx::Error::invalid_arg);
    }
    for (;;) {
        const auto& env = co_await ::sluice::cxx::coro::current_env();
        const auto eff_cancel = cancel.valid() ? cancel : env.cancel;
        auto res = co_await ch.recv(*cq_disp, eff_cancel);
        if (!res) {
            if (res.error() == ::sluice::cxx::Error::engine_closing) {
                co_return;
            }
            co_await fail(res.error());
        }
        co_yield std::move(*res);
    }
}

template <typename T, std::size_t Capacity>
inline ::sluice::cxx::coro::Task<::sluice::cxx::Status> to_channel_cq_heap_coro(
    AsyncGenerator<T> gen,
    AsyncChannel<T, Capacity>& ch,
    ::sluice::cxx::coro::CoroCqDispatcher* cq_disp,
    bool close_on_finish,
    ::sluice::cxx::coro::CancelToken cancel) {
    const auto& env = co_await ::sluice::cxx::coro::current_env();
    const auto eff_cancel = cancel.valid() ? cancel : env.cancel;
    if (cq_disp == nullptr) {
        if (close_on_finish) {
            ch.close();
        }
        co_return ::sluice::cxx::Status(::sluice::cxx::Error::invalid_arg);
    }
    for (;;) {
        auto item = co_await gen.next();
        if (item.is_end()) {
            if (close_on_finish) {
                ch.close();
            }
            co_return ::sluice::cxx::Status::ok();
        }
        if (item.is_error()) {
            if (close_on_finish) {
                ch.close();
            }
            co_return ::sluice::cxx::Status(item.error());
        }
        const auto st = co_await ch.send(*cq_disp, std::move(item).value(), eff_cancel);
        if (!st) {
            if (close_on_finish) {
                ch.close();
            }
            co_return st;
        }
    }
}
#endif

} // namespace detail

// --- from_channel ---

template <typename Arena, typename T, std::size_t Capacity>
[[nodiscard]] inline AsyncGenerator<T> from_channel(
    std::allocator_arg_t,
    Arena&,
    AsyncChannel<T, Capacity>& ch,
    ::sluice::cxx::coro::EngineScheduler sched,
    ::sluice::cxx::coro::CancelToken cancel = {}) noexcept {
    for (;;) {
        const auto& env = co_await ::sluice::cxx::coro::current_env();
        const auto eff_cancel = cancel.valid() ? cancel : env.cancel;
        auto res = co_await ch.recv(sched, eff_cancel);
        if (!res) {
            if (res.error() == ::sluice::cxx::Error::engine_closing) {
                co_return;
            }
            co_await fail(res.error());
        }
        co_yield std::move(*res);
    }
}

template <typename Arena, typename T, std::size_t Capacity>
[[nodiscard]] inline AsyncGenerator<T> from_channel(
    std::allocator_arg_t,
    Arena& arena,
    AsyncChannel<T, Capacity>& ch,
    ::sluice::cxx::coro::CoroCqDispatcher& cq_disp,
    ::sluice::cxx::coro::CancelToken cancel = {}) noexcept {
    return detail::from_channel_cq_coro(std::allocator_arg, arena, ch, &cq_disp, cancel);
}

template <typename Arena, typename T, std::size_t Capacity>
[[nodiscard]] inline AsyncGenerator<T> from_channel(
    std::allocator_arg_t,
    Arena&,
    AsyncChannel<T, Capacity>& ch,
    EnvResumeTarget target = {},
    ::sluice::cxx::coro::CancelToken cancel = {}) noexcept {
    for (;;) {
        const auto& env = co_await ::sluice::cxx::coro::current_env();
        const auto eff_cancel = cancel.valid() ? cancel : env.cancel;
        auto res = co_await ch.recv(target, eff_cancel);
        if (!res) {
            if (res.error() == ::sluice::cxx::Error::engine_closing) {
                co_return;
            }
            co_await fail(res.error());
        }
        co_yield std::move(*res);
    }
}

#if SLUICE_CXX_CORO_DEFAULT_HEAP_ENABLED
template <typename T, std::size_t Capacity>
[[nodiscard]] inline AsyncGenerator<T> from_channel(
    AsyncChannel<T, Capacity>& ch,
    ::sluice::cxx::coro::EngineScheduler sched,
    ::sluice::cxx::coro::CancelToken cancel = {}) {
    for (;;) {
        const auto& env = co_await ::sluice::cxx::coro::current_env();
        const auto eff_cancel = cancel.valid() ? cancel : env.cancel;
        auto res = co_await ch.recv(sched, eff_cancel);
        if (!res) {
            if (res.error() == ::sluice::cxx::Error::engine_closing) {
                co_return;
            }
            co_await fail(res.error());
        }
        co_yield std::move(*res);
    }
}

template <typename T, std::size_t Capacity>
[[nodiscard]] inline AsyncGenerator<T> from_channel(
    AsyncChannel<T, Capacity>& ch,
    ::sluice::cxx::coro::CoroCqDispatcher& cq_disp,
    ::sluice::cxx::coro::CancelToken cancel = {}) {
    return detail::from_channel_cq_heap_coro(ch, &cq_disp, cancel);
}

template <typename T, std::size_t Capacity>
[[nodiscard]] inline AsyncGenerator<T> from_channel(
    AsyncChannel<T, Capacity>& ch,
    EnvResumeTarget target = {},
    ::sluice::cxx::coro::CancelToken cancel = {}) {
    for (;;) {
        const auto& env = co_await ::sluice::cxx::coro::current_env();
        const auto eff_cancel = cancel.valid() ? cancel : env.cancel;
        auto res = co_await ch.recv(target, eff_cancel);
        if (!res) {
            if (res.error() == ::sluice::cxx::Error::engine_closing) {
                co_return;
            }
            co_await fail(res.error());
        }
        co_yield std::move(*res);
    }
}
#endif

// --- to_channel ---

template <typename Arena, typename T, std::size_t Capacity>
[[nodiscard]] inline ::sluice::cxx::coro::Task<::sluice::cxx::Status> to_channel(
    std::allocator_arg_t,
    Arena&,
    AsyncGenerator<T> gen,
    AsyncChannel<T, Capacity>& ch,
    ::sluice::cxx::coro::EngineScheduler sched,
    bool close_on_finish = true,
    ::sluice::cxx::coro::CancelToken cancel = {}) noexcept {
    const auto& env = co_await ::sluice::cxx::coro::current_env();
    const auto eff_cancel = cancel.valid() ? cancel : env.cancel;
    for (;;) {
        auto item = co_await gen.next();
        if (item.is_end()) {
            if (close_on_finish) {
                ch.close();
            }
            co_return ::sluice::cxx::Status::ok();
        }
        if (item.is_error()) {
            if (close_on_finish) {
                ch.close();
            }
            co_return ::sluice::cxx::Status(item.error());
        }
        const auto st = co_await ch.send(sched, std::move(item).value(), eff_cancel);
        if (!st) {
            if (close_on_finish) {
                ch.close();
            }
            co_return st;
        }
    }
}

template <typename Arena, typename T, std::size_t Capacity>
[[nodiscard]] inline ::sluice::cxx::coro::Task<::sluice::cxx::Status> to_channel(
    std::allocator_arg_t,
    Arena& arena,
    AsyncGenerator<T> gen,
    AsyncChannel<T, Capacity>& ch,
    ::sluice::cxx::coro::CoroCqDispatcher& cq_disp,
    bool close_on_finish = true,
    ::sluice::cxx::coro::CancelToken cancel = {}) noexcept {
    return detail::to_channel_cq_coro(
        std::allocator_arg, arena, std::move(gen), ch, &cq_disp, close_on_finish, cancel);
}

template <typename Arena, typename T, std::size_t Capacity>
[[nodiscard]] inline ::sluice::cxx::coro::Task<::sluice::cxx::Status> to_channel(
    std::allocator_arg_t,
    Arena&,
    AsyncGenerator<T> gen,
    AsyncChannel<T, Capacity>& ch,
    EnvResumeTarget target = {},
    bool close_on_finish = true,
    ::sluice::cxx::coro::CancelToken cancel = {}) noexcept {
    const auto& env = co_await ::sluice::cxx::coro::current_env();
    const auto eff_cancel = cancel.valid() ? cancel : env.cancel;
    for (;;) {
        auto item = co_await gen.next();
        if (item.is_end()) {
            if (close_on_finish) {
                ch.close();
            }
            co_return ::sluice::cxx::Status::ok();
        }
        if (item.is_error()) {
            if (close_on_finish) {
                ch.close();
            }
            co_return ::sluice::cxx::Status(item.error());
        }
        const auto st = co_await ch.send(target, std::move(item).value(), eff_cancel);
        if (!st) {
            if (close_on_finish) {
                ch.close();
            }
            co_return st;
        }
    }
}

#if SLUICE_CXX_CORO_DEFAULT_HEAP_ENABLED
template <typename T, std::size_t Capacity>
[[nodiscard]] inline ::sluice::cxx::coro::Task<::sluice::cxx::Status> to_channel(
    AsyncGenerator<T> gen,
    AsyncChannel<T, Capacity>& ch,
    ::sluice::cxx::coro::EngineScheduler sched,
    bool close_on_finish = true,
    ::sluice::cxx::coro::CancelToken cancel = {}) {
    const auto& env = co_await ::sluice::cxx::coro::current_env();
    const auto eff_cancel = cancel.valid() ? cancel : env.cancel;
    for (;;) {
        auto item = co_await gen.next();
        if (item.is_end()) {
            if (close_on_finish) {
                ch.close();
            }
            co_return ::sluice::cxx::Status::ok();
        }
        if (item.is_error()) {
            if (close_on_finish) {
                ch.close();
            }
            co_return ::sluice::cxx::Status(item.error());
        }
        const auto st = co_await ch.send(sched, std::move(item).value(), eff_cancel);
        if (!st) {
            if (close_on_finish) {
                ch.close();
            }
            co_return st;
        }
    }
}

template <typename T, std::size_t Capacity>
[[nodiscard]] inline ::sluice::cxx::coro::Task<::sluice::cxx::Status> to_channel(
    AsyncGenerator<T> gen,
    AsyncChannel<T, Capacity>& ch,
    ::sluice::cxx::coro::CoroCqDispatcher& cq_disp,
    bool close_on_finish = true,
    ::sluice::cxx::coro::CancelToken cancel = {}) {
    return detail::to_channel_cq_heap_coro(
        std::move(gen), ch, &cq_disp, close_on_finish, cancel);
}

template <typename T, std::size_t Capacity>
[[nodiscard]] inline ::sluice::cxx::coro::Task<::sluice::cxx::Status> to_channel(
    AsyncGenerator<T> gen,
    AsyncChannel<T, Capacity>& ch,
    EnvResumeTarget target = {},
    bool close_on_finish = true,
    ::sluice::cxx::coro::CancelToken cancel = {}) {
    const auto& env = co_await ::sluice::cxx::coro::current_env();
    const auto eff_cancel = cancel.valid() ? cancel : env.cancel;
    for (;;) {
        auto item = co_await gen.next();
        if (item.is_end()) {
            if (close_on_finish) {
                ch.close();
            }
            co_return ::sluice::cxx::Status::ok();
        }
        if (item.is_error()) {
            if (close_on_finish) {
                ch.close();
            }
            co_return ::sluice::cxx::Status(item.error());
        }
        const auto st = co_await ch.send(target, std::move(item).value(), eff_cancel);
        if (!st) {
            if (close_on_finish) {
                ch.close();
            }
            co_return st;
        }
    }
}
#endif

} // namespace coro_ext
} // namespace sluice

namespace std {

template <typename T, typename... Args>
struct coroutine_traits<::sluice::coro_ext::AsyncGenerator<T>, Args...> {
    using promise_type = typename ::sluice::coro_ext::AsyncGenerator<T>::promise_type;

    static_assert(
        ((::sluice::cxx::coro::detail::coro_param_frame_align_v<Args> <=
          ::sluice::cxx::coro::kMaxFrameAlignment) && ...),
        "sluice::coro_ext::AsyncGenerator coroutine by-value parameter alignment exceeds "
        "kMaxFrameAlignment (64B)");
    static_assert(
        alignof(promise_type) <= ::sluice::cxx::coro::kMaxFrameAlignment,
        "sluice::coro_ext::AsyncGenerator promise_type alignment exceeds kMaxFrameAlignment (64B)");
    static_assert(
        ::sluice::cxx::coro::detail::coro_allocator_arena_valid_v<Args...>,
        "sluice::coro_ext::AsyncGenerator custom Arena parameter after std::allocator_arg_t "
        "must be a non-const lvalue reference (Arena&); the Arena must outlive the coroutine frame.");
#if !SLUICE_CXX_CORO_DEFAULT_HEAP_ENABLED
    static_assert(
        ::sluice::cxx::coro::detail::coro_has_allocator_arg_v<Args...>,
        "Default heap allocation for sluice::coro_ext::AsyncGenerator is disabled "
        "(SLUICE_CXX_FORBID_HEAP_ALLOC=1 or aligned-new unavailable); "
        "pass std::allocator_arg, Arena& as coroutine parameters.");
#endif
};

} // namespace std

#endif // SLUICE_CORO_EXT_GENERATOR_HPP
