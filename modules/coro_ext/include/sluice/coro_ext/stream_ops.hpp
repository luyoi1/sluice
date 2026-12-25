#ifndef SLUICE_CORO_EXT_STREAM_OPS_HPP
#define SLUICE_CORO_EXT_STREAM_OPS_HPP

#include <cassert>
#include <coroutine>
#include <cstddef>
#include <cstdint>
#include <memory>
#include <new>
#include <type_traits>
#include <utility>

#include <sluice/coro_ext/detail.hpp>
#include <sluice/coro_ext/generator.hpp>
#include <sluice/cxx/coro.hpp>
#include <sluice/cxx/span.hpp>

namespace sluice {
namespace coro_ext {

namespace detail {

inline constexpr std::size_t kStreamDriverFrameBytes = 8192u;

// Zero-heap inline coroutine used exclusively by multi-pull stream adapters
// (filter / batch) so they can suspend across arbitrary upstream async yields
// without heap allocation (works under -DSLUICE_CXX_FORBID_HEAP_ALLOC=1).
struct InlinePullDriver {
    struct FinalTransferAwaiter {
        std::coroutine_handle<> consumer{};
        [[nodiscard]] constexpr bool await_ready() const noexcept { return false; }
        [[nodiscard]] std::coroutine_handle<> await_suspend(
            std::coroutine_handle<>) const noexcept {
            return consumer != nullptr ? consumer : std::noop_coroutine();
        }
        constexpr void await_resume() const noexcept {}
    };

    struct promise_type {
        std::coroutine_handle<>             consumer{};
        const ::sluice::cxx::coro::CoroEnv* env = nullptr;

        template <typename... Args>
        static void* operator new(std::size_t sz,
                                  unsigned char* buf,
                                  std::size_t cap,
                                  Args&&...) noexcept {
            if (buf == nullptr || sz > cap) {
                return nullptr;
            }
            return static_cast<void*>(buf);
        }

        static void operator delete(void*, std::size_t) noexcept {}

        [[nodiscard]] InlinePullDriver get_return_object() noexcept {
            return InlinePullDriver{
                std::coroutine_handle<promise_type>::from_promise(*this)};
        }

        [[nodiscard]] static InlinePullDriver get_return_object_on_allocation_failure() noexcept {
            return InlinePullDriver{};
        }

        [[nodiscard]] constexpr std::suspend_always initial_suspend() const noexcept { return {}; }

        [[nodiscard]] FinalTransferAwaiter final_suspend() const noexcept {
            return FinalTransferAwaiter{consumer};
        }

        void return_void() noexcept {}

        void unhandled_exception() noexcept {
            ::sluice::cxx::detail::fatal_dtor_error(
                "coro_ext::InlinePullDriver", ::sluice::cxx::Error::internal);
        }

        template <typename A>
        [[nodiscard]] decltype(auto) await_transform(A&& a) noexcept {
            using D = std::remove_reference_t<A>;
            if constexpr (std::is_base_of_v<::sluice::cxx::coro::detail::EnvAwareTag, D> &&
                          !std::is_const_v<D>) {
                a.bind_parent_env(env);
            }
            if constexpr (::sluice::cxx::coro::detail::kNeedsImmovableAwaiterProxy<A&&>) {
                return ::sluice::cxx::coro::detail::ImmovableAwaiterProxy<D>{std::addressof(a)};
            } else {
                return std::forward<A>(a);
            }
        }
    };

    std::coroutine_handle<promise_type> h{};
};

} // namespace detail

// ============================================================================
// TakeStream: Zero-frame lazy pull adapter yielding at most N items
// ============================================================================

template <typename Upstream>
class [[nodiscard]] TakeStream {
public:
    using value_type = typename Upstream::value_type;

    TakeStream(Upstream& src, std::size_t limit) noexcept
        : src_(&src), remaining_(limit) {}

    TakeStream(const TakeStream&) = delete;
    TakeStream& operator=(const TakeStream&) = delete;
    TakeStream(TakeStream&&) noexcept = default;
    TakeStream& operator=(TakeStream&&) noexcept = default;

    class [[nodiscard]] NextAwaiter : public ::sluice::cxx::coro::detail::EnvAwareTag {
        using InnerAwaiter = decltype(std::declval<Upstream&>().next());

    public:
        explicit NextAwaiter(TakeStream* owner) noexcept
            : owner_(owner),
              exhausted_(owner == nullptr || owner->src_ == nullptr || owner->remaining_ == 0u) {
            if (!exhausted_) {
                ::new (static_cast<void*>(inner_buf_)) InnerAwaiter(owner_->src_->next());
                has_inner_ = true;
            }
        }

        NextAwaiter(const NextAwaiter&) = delete;
        NextAwaiter& operator=(const NextAwaiter&) = delete;
        NextAwaiter(NextAwaiter&&) = delete;
        NextAwaiter& operator=(NextAwaiter&&) = delete;

        ~NextAwaiter() noexcept {
            if (has_inner_) {
                has_inner_ = false;
                inner().~InnerAwaiter();
            }
        }

        void bind_parent_env(const ::sluice::cxx::coro::CoroEnv* env) noexcept {
            if (has_inner_) {
                if constexpr (std::is_base_of_v<
                                  ::sluice::cxx::coro::detail::EnvAwareTag, InnerAwaiter>) {
                    inner().bind_parent_env(env);
                }
            }
        }

        [[nodiscard]] bool await_ready() noexcept {
            if (exhausted_) {
                return true;
            }
            return inner().await_ready();
        }

        [[nodiscard]] decltype(auto) await_suspend(std::coroutine_handle<> caller) noexcept {
            return inner().await_suspend(caller);
        }

        [[nodiscard]] PullResult<value_type> await_resume() noexcept(
            noexcept(std::declval<InnerAwaiter&>().await_resume())) {
            if (exhausted_) {
                return PullResult<value_type>::from_end();
            }
            PullResult<value_type> r = inner().await_resume();
            if (r.has_item() && owner_->remaining_ > 0u) {
                --owner_->remaining_;
            }
            return r;
        }

    private:
        [[nodiscard]] InnerAwaiter& inner() noexcept {
            return *std::launder(reinterpret_cast<InnerAwaiter*>(inner_buf_));
        }

        TakeStream* owner_ = nullptr;
        bool        exhausted_ = true;
        bool        has_inner_ = false;
        alignas(InnerAwaiter) unsigned char inner_buf_[sizeof(InnerAwaiter)]{};
    };

    [[nodiscard]] NextAwaiter next() noexcept { return NextAwaiter(this); }
    [[nodiscard]] std::size_t remaining() const noexcept { return remaining_; }

private:
    Upstream*   src_ = nullptr;
    std::size_t remaining_ = 0u;
};

// ============================================================================
// TransformStream: Zero-frame lazy pull adapter mapping items via Fn
// ============================================================================

template <typename Upstream, typename Fn>
class [[nodiscard]] TransformStream {
public:
    using in_type    = typename Upstream::value_type;
    using value_type = std::decay_t<std::invoke_result_t<Fn&, in_type&&>>;

    static_assert(!std::is_void_v<value_type>,
                  "transform functor must return a non-void type");
    static_assert(std::is_nothrow_move_constructible_v<value_type> &&
                      std::is_nothrow_destructible_v<value_type>,
                  "transform result type must be nothrow move-constructible and destructible");

    TransformStream(Upstream& src, Fn fn) noexcept(std::is_nothrow_move_constructible_v<Fn>)
        : src_(&src), fn_(std::move(fn)) {}

    TransformStream(const TransformStream&) = delete;
    TransformStream& operator=(const TransformStream&) = delete;
    TransformStream(TransformStream&&) noexcept(std::is_nothrow_move_constructible_v<Fn>) = default;
    TransformStream& operator=(TransformStream&&) noexcept(
        std::is_nothrow_move_assignable_v<Fn>) = default;

    class [[nodiscard]] NextAwaiter : public ::sluice::cxx::coro::detail::EnvAwareTag {
        using InnerAwaiter = decltype(std::declval<Upstream&>().next());

    public:
        explicit NextAwaiter(TransformStream* owner) noexcept
            : owner_(owner), inner_(owner->src_->next()) {}

        NextAwaiter(const NextAwaiter&) = delete;
        NextAwaiter& operator=(const NextAwaiter&) = delete;
        NextAwaiter(NextAwaiter&&) = delete;
        NextAwaiter& operator=(NextAwaiter&&) = delete;

        void bind_parent_env(const ::sluice::cxx::coro::CoroEnv* env) noexcept {
            if constexpr (std::is_base_of_v<
                              ::sluice::cxx::coro::detail::EnvAwareTag, InnerAwaiter>) {
                inner_.bind_parent_env(env);
            }
        }

        [[nodiscard]] bool await_ready() noexcept { return inner_.await_ready(); }

        [[nodiscard]] decltype(auto) await_suspend(std::coroutine_handle<> caller) noexcept {
            return inner_.await_suspend(caller);
        }

        [[nodiscard]] PullResult<value_type> await_resume() noexcept(
            noexcept(std::declval<InnerAwaiter&>().await_resume()) &&
            std::is_nothrow_invocable_v<Fn&, in_type&&>) {
            PullResult<in_type> r = inner_.await_resume();
            if (r.has_item()) {
                return PullResult<value_type>::from_item(
                    owner_->fn_(std::move(r).value()));
            }
            if (r.is_error()) {
                return PullResult<value_type>::from_error(r.error());
            }
            return PullResult<value_type>::from_end();
        }

    private:
        TransformStream* owner_ = nullptr;
        InnerAwaiter     inner_;
    };

    [[nodiscard]] NextAwaiter next() noexcept { return NextAwaiter(this); }

private:
    Upstream* src_ = nullptr;
    Fn        fn_;
};

// ============================================================================
// FilterStream: Zero-heap lazy pull adapter filtering items via Pred
// ============================================================================

template <typename Upstream, typename Pred>
class [[nodiscard]] FilterStream {
public:
    using value_type = typename Upstream::value_type;

    static_assert(std::is_nothrow_invocable_r_v<bool, Pred&, const value_type&>,
                  "FilterStream predicate must be noexcept-invocable with (const value_type&) returning bool");
    static_assert(noexcept(std::declval<Upstream&>().next().await_resume()),
                  "FilterStream upstream await_resume() must be noexcept (InlinePullDriver is non-throwing)");

    FilterStream(Upstream& src, Pred pred) noexcept(std::is_nothrow_move_constructible_v<Pred>)
        : src_(&src), pred_(std::move(pred)) {}

    FilterStream(const FilterStream&) = delete;
    FilterStream& operator=(const FilterStream&) = delete;
    FilterStream(FilterStream&&) = delete;
    FilterStream& operator=(FilterStream&&) = delete;

    class [[nodiscard]] NextAwaiter : public ::sluice::cxx::coro::detail::EnvAwareTag {
    public:
        explicit NextAwaiter(FilterStream* owner) noexcept : owner_(owner) {}

        NextAwaiter(const NextAwaiter&) = delete;
        NextAwaiter& operator=(const NextAwaiter&) = delete;
        NextAwaiter(NextAwaiter&&) = delete;
        NextAwaiter& operator=(NextAwaiter&&) = delete;

        ~NextAwaiter() noexcept {
            if (driver_h_ != nullptr) {
                std::exchange(driver_h_, {}).destroy();
            }
        }

        void bind_parent_env(const ::sluice::cxx::coro::CoroEnv* env) noexcept {
            parent_env_ = env;
        }

        [[nodiscard]] constexpr bool await_ready() const noexcept { return false; }

        [[nodiscard]] std::coroutine_handle<> await_suspend(
            std::coroutine_handle<> consumer) noexcept {
            detail::InlinePullDriver drv = run_filter_pull(
                owner_->frame_buf_, sizeof(owner_->frame_buf_), owner_, &out_);
            if (drv.h == nullptr) {
                out_ = PullResult<value_type>::from_error(::sluice::cxx::Error::no_mem);
                return consumer;
            }
            driver_h_ = drv.h;
            driver_h_.promise().consumer = consumer;
            driver_h_.promise().env = parent_env_;
            return driver_h_;
        }

        [[nodiscard]] PullResult<value_type> await_resume() noexcept {
            if (driver_h_ != nullptr) {
                std::exchange(driver_h_, {}).destroy();
            }
            return std::move(out_);
        }

    private:
        static detail::InlinePullDriver run_filter_pull(
            unsigned char* /*buf*/,
            std::size_t /*cap*/,
            FilterStream* owner,
            PullResult<value_type>* out) noexcept {
            for (;;) {
                PullResult<value_type> r = co_await owner->src_->next();
                if (!r.has_item()) {
                    *out = std::move(r);
                    co_return;
                }
                const value_type& cref = r.value();
                if (owner->pred_(cref)) {
                    *out = std::move(r);
                    co_return;
                }
            }
        }

        FilterStream*                                            owner_ = nullptr;
        const ::sluice::cxx::coro::CoroEnv*                      parent_env_ = nullptr;
        std::coroutine_handle<detail::InlinePullDriver::promise_type> driver_h_{};
        PullResult<value_type>                                   out_{};
    };

    [[nodiscard]] NextAwaiter next() noexcept { return NextAwaiter(this); }

private:
    alignas(::sluice::cxx::coro::kMaxFrameAlignment)
        unsigned char frame_buf_[detail::kStreamDriverFrameBytes]{};
    Upstream* src_ = nullptr;
    Pred      pred_;
};

// ============================================================================
// BatchStream: Zero-heap lazy pull adapter filling caller-owned Span<T>
// ============================================================================

template <typename Upstream>
class [[nodiscard]] BatchStream : public ::sluice::cxx::coro::detail::EnvAwareTag {
public:
    using item_type  = typename Upstream::value_type;
    using value_type = ::sluice::cxx::Span<item_type>;

    static_assert(std::is_nothrow_move_assignable_v<item_type>,
                  "batch(stream, Span<T>) requires nothrow move-assignable T");
    static_assert(noexcept(std::declval<Upstream&>().next().await_resume()),
                  "BatchStream upstream await_resume() must be noexcept (InlinePullDriver is non-throwing)");

    BatchStream(Upstream& src, ::sluice::cxx::Span<item_type> out_buf) noexcept
        : src_(&src), out_buf_(out_buf) {}

    BatchStream(const BatchStream&) = delete;
    BatchStream& operator=(const BatchStream&) = delete;
    BatchStream(BatchStream&&) = delete;
    BatchStream& operator=(BatchStream&&) = delete;

    void bind_parent_env(const ::sluice::cxx::coro::CoroEnv* env) noexcept {
        parent_env_ = env;
    }

    class [[nodiscard]] NextAwaiter : public ::sluice::cxx::coro::detail::EnvAwareTag {
    public:
        explicit NextAwaiter(BatchStream* owner,
                             const ::sluice::cxx::coro::CoroEnv* initial_env = nullptr) noexcept
            : owner_(owner), parent_env_(initial_env) {}

        NextAwaiter(const NextAwaiter&) = delete;
        NextAwaiter& operator=(const NextAwaiter&) = delete;
        NextAwaiter(NextAwaiter&&) = delete;
        NextAwaiter& operator=(NextAwaiter&&) = delete;

        ~NextAwaiter() noexcept {
            if (driver_h_ != nullptr) {
                std::exchange(driver_h_, {}).destroy();
            }
        }

        void bind_parent_env(const ::sluice::cxx::coro::CoroEnv* env) noexcept {
            parent_env_ = env;
        }

        [[nodiscard]] bool await_ready() noexcept {
            if (owner_ == nullptr || owner_->src_ == nullptr || owner_->out_buf_.empty()) {
                out_ = PullResult<value_type>::from_error(::sluice::cxx::Error::invalid_arg);
                return true;
            }
            if (owner_->has_pending_err_) {
                owner_->has_pending_err_ = false;
                owner_->eof_ = true;
                out_ = PullResult<value_type>::from_error(owner_->pending_err_);
                return true;
            }
            if (owner_->eof_) {
                out_ = PullResult<value_type>::from_end();
                return true;
            }
            return false;
        }

        [[nodiscard]] std::coroutine_handle<> await_suspend(
            std::coroutine_handle<> consumer) noexcept {
            detail::InlinePullDriver drv = run_batch_pull(
                owner_->frame_buf_, sizeof(owner_->frame_buf_), owner_, &out_);
            if (drv.h == nullptr) {
                out_ = PullResult<value_type>::from_error(::sluice::cxx::Error::no_mem);
                return consumer;
            }
            driver_h_ = drv.h;
            driver_h_.promise().consumer = consumer;
            driver_h_.promise().env = parent_env_;
            return driver_h_;
        }

        [[nodiscard]] PullResult<value_type> await_resume() noexcept {
            if (driver_h_ != nullptr) {
                std::exchange(driver_h_, {}).destroy();
            }
            return std::move(out_);
        }

    private:
        static detail::InlinePullDriver run_batch_pull(
            unsigned char* /*buf*/,
            std::size_t /*cap*/,
            BatchStream* owner,
            PullResult<value_type>* out) noexcept {
            std::size_t count = 0u;
            const std::size_t cap = owner->out_buf_.size();
            while (count < cap) {
                PullResult<item_type> r = co_await owner->src_->next();
                if (r.has_item()) {
                    owner->out_buf_[count] = std::move(r).value();
                    ++count;
                    continue;
                }
                if (r.is_error()) {
                    if (count > 0u) {
                        owner->pending_err_ = r.error();
                        owner->has_pending_err_ = true;
                        *out = PullResult<value_type>::from_item(
                            owner->out_buf_.subspan(0u, count));
                    } else {
                        owner->eof_ = true;
                        *out = PullResult<value_type>::from_error(r.error());
                    }
                    co_return;
                }
                // Upstream reached end
                owner->eof_ = true;
                if (count > 0u) {
                    *out = PullResult<value_type>::from_item(
                        owner->out_buf_.subspan(0u, count));
                } else {
                    *out = PullResult<value_type>::from_end();
                }
                co_return;
            }
            *out = PullResult<value_type>::from_item(owner->out_buf_.subspan(0u, count));
            co_return;
        }

        BatchStream*                                             owner_ = nullptr;
        const ::sluice::cxx::coro::CoroEnv*                      parent_env_ = nullptr;
        std::coroutine_handle<detail::InlinePullDriver::promise_type> driver_h_{};
        PullResult<value_type>                                   out_{};
    };

    [[nodiscard]] NextAwaiter next() noexcept { return NextAwaiter(this, nullptr); }
    [[nodiscard]] NextAwaiter operator co_await() noexcept {
        return NextAwaiter(this, std::exchange(parent_env_, nullptr));
    }

private:
    alignas(::sluice::cxx::coro::kMaxFrameAlignment)
        unsigned char frame_buf_[detail::kStreamDriverFrameBytes]{};
    Upstream*                            src_ = nullptr;
    ::sluice::cxx::Span<item_type>       out_buf_{};
    const ::sluice::cxx::coro::CoroEnv*  parent_env_ = nullptr;
    ::sluice::cxx::Error                 pending_err_ = ::sluice::cxx::Error::internal;
    bool                                 has_pending_err_ = false;
    bool                                 eof_ = false;
};

// ============================================================================
// Public Stream Operator Factory Functions
// ============================================================================

template <typename Stream>
[[nodiscard]] inline TakeStream<Stream> take(Stream& gen, std::size_t n) noexcept {
    return TakeStream<Stream>(gen, n);
}

template <typename Stream, typename Pred>
[[nodiscard]] inline FilterStream<Stream, std::decay_t<Pred>> filter(
    Stream& gen, Pred&& pred) noexcept(std::is_nothrow_constructible_v<std::decay_t<Pred>, Pred&&>) {
    return FilterStream<Stream, std::decay_t<Pred>>(gen, std::forward<Pred>(pred));
}

template <typename Stream, typename Fn>
[[nodiscard]] inline TransformStream<Stream, std::decay_t<Fn>> transform(
    Stream& gen, Fn&& fn) noexcept(std::is_nothrow_constructible_v<std::decay_t<Fn>, Fn&&>) {
    return TransformStream<Stream, std::decay_t<Fn>>(gen, std::forward<Fn>(fn));
}

template <typename Stream>
[[nodiscard]] inline BatchStream<Stream> batch(
    Stream& gen, ::sluice::cxx::Span<typename Stream::value_type> out_buf) noexcept {
    return BatchStream<Stream>(gen, out_buf);
}

} // namespace coro_ext
} // namespace sluice

#endif // SLUICE_CORO_EXT_STREAM_OPS_HPP
