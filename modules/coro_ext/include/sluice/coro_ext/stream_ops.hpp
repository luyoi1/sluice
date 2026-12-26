#ifndef SLUICE_CORO_EXT_STREAM_OPS_HPP
#define SLUICE_CORO_EXT_STREAM_OPS_HPP

#include <array>
#include <atomic>
#include <cassert>
#include <coroutine>
#include <cstddef>
#include <cstdint>
#include <limits>
#include <memory>
#include <new>
#include <type_traits>
#include <utility>

#include <sluice/coro_ext/channel.hpp>
#include <sluice/coro_ext/combinators.hpp>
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

// Tag wrapper indicating by-value ownership of an rvalue upstream stream.
// Preserves 100% backwards compatibility for explicit `TakeStream<MyStream>(lval, n)`.
template <typename Stream>
struct OwnedUpstream {
    using stream_type = Stream;
};

template <typename T>
inline constexpr bool kIsOwnedUpstream = false;

template <typename Stream>
inline constexpr bool kIsOwnedUpstream<OwnedUpstream<Stream>> = true;

// Holds an upstream stream either by non-owning pointer (lvalue) or by value (rvalue).
template <typename Upstream>
class UpstreamHolder {
public:
    using stream_type = Upstream;

    explicit UpstreamHolder(Upstream& src) noexcept : ptr_(&src) {}

    UpstreamHolder(const UpstreamHolder&) = delete;
    UpstreamHolder& operator=(const UpstreamHolder&) = delete;
    UpstreamHolder(UpstreamHolder&&) noexcept = default;
    UpstreamHolder& operator=(UpstreamHolder&&) noexcept = default;

    [[nodiscard]] Upstream* get() noexcept { return ptr_; }
    [[nodiscard]] const Upstream* get() const noexcept { return ptr_; }
    [[nodiscard]] bool valid() const noexcept { return ptr_ != nullptr; }

private:
    Upstream* ptr_ = nullptr;
};

template <typename Stream>
class UpstreamHolder<OwnedUpstream<Stream>> {
public:
    using stream_type = Stream;

    explicit UpstreamHolder(Stream&& src) noexcept(
        std::is_nothrow_move_constructible_v<Stream>)
        : val_(std::move(src)) {}

    UpstreamHolder(const UpstreamHolder&) = delete;
    UpstreamHolder& operator=(const UpstreamHolder&) = delete;
    UpstreamHolder(UpstreamHolder&&) noexcept(
        std::is_nothrow_move_constructible_v<Stream>) = default;
    UpstreamHolder& operator=(UpstreamHolder&&) noexcept(
        std::is_nothrow_move_assignable_v<Stream>) = default;

    [[nodiscard]] Stream* get() noexcept { return &val_; }
    [[nodiscard]] const Stream* get() const noexcept { return &val_; }
    [[nodiscard]] bool valid() const noexcept { return true; }

private:
    Stream val_;
};

template <typename Upstream>
using upstream_stream_t = typename UpstreamHolder<Upstream>::stream_type;

} // namespace detail

// ============================================================================
// TakeStream: Zero-frame lazy pull adapter yielding at most N items
// ============================================================================

template <typename Upstream>
class [[nodiscard]] TakeStream {
public:
    using upstream_t = detail::upstream_stream_t<Upstream>;
    using value_type = typename upstream_t::value_type;

    template <typename U = Upstream,
              std::enable_if_t<!detail::kIsOwnedUpstream<U>, int> = 0>
    TakeStream(U& src, std::size_t limit) noexcept
        : src_(src), remaining_(limit) {}

    template <typename U = Upstream,
              std::enable_if_t<detail::kIsOwnedUpstream<U>, int> = 0>
    TakeStream(typename U::stream_type&& src, std::size_t limit) noexcept(
        std::is_nothrow_move_constructible_v<typename U::stream_type>)
        : src_(std::move(src)), remaining_(limit) {}

    TakeStream(const TakeStream&) = delete;
    TakeStream& operator=(const TakeStream&) = delete;
    TakeStream(TakeStream&&) noexcept(
        std::is_nothrow_move_constructible_v<detail::UpstreamHolder<Upstream>>) = default;
    TakeStream& operator=(TakeStream&&) noexcept(
        std::is_nothrow_move_assignable_v<detail::UpstreamHolder<Upstream>>) = default;

    class [[nodiscard]] NextAwaiter : public ::sluice::cxx::coro::detail::EnvAwareTag {
        using InnerAwaiter = decltype(std::declval<upstream_t&>().next());

    public:
        explicit NextAwaiter(TakeStream* owner) noexcept
            : owner_(owner),
              exhausted_(owner == nullptr || !owner->src_.valid() || owner->remaining_ == 0u) {
            if (!exhausted_) {
                ::new (static_cast<void*>(inner_buf_)) InnerAwaiter(owner_->src_.get()->next());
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
    detail::UpstreamHolder<Upstream> src_;
    std::size_t                      remaining_ = 0u;
};

// ============================================================================
// TransformStream: Zero-frame lazy pull adapter mapping items via Fn
// ============================================================================

template <typename Upstream, typename Fn>
class [[nodiscard]] TransformStream {
public:
    using upstream_t = detail::upstream_stream_t<Upstream>;
    using in_type    = typename upstream_t::value_type;
    using value_type = std::decay_t<std::invoke_result_t<Fn&, in_type&&>>;

    static_assert(!std::is_void_v<value_type>,
                  "transform functor must return a non-void type");
    static_assert(std::is_nothrow_move_constructible_v<value_type> &&
                      std::is_nothrow_destructible_v<value_type>,
                  "transform result type must be nothrow move-constructible and destructible");

    template <typename U = Upstream,
              std::enable_if_t<!detail::kIsOwnedUpstream<U>, int> = 0>
    TransformStream(U& src, Fn fn) noexcept(std::is_nothrow_move_constructible_v<Fn>)
        : src_(src), fn_(std::move(fn)) {}

    template <typename U = Upstream,
              std::enable_if_t<detail::kIsOwnedUpstream<U>, int> = 0>
    TransformStream(typename U::stream_type&& src, Fn fn) noexcept(
        std::is_nothrow_move_constructible_v<typename U::stream_type> &&
        std::is_nothrow_move_constructible_v<Fn>)
        : src_(std::move(src)), fn_(std::move(fn)) {}

    TransformStream(const TransformStream&) = delete;
    TransformStream& operator=(const TransformStream&) = delete;
    TransformStream(TransformStream&&) noexcept(
        std::is_nothrow_move_constructible_v<detail::UpstreamHolder<Upstream>> &&
        std::is_nothrow_move_constructible_v<Fn>) = default;
    TransformStream& operator=(TransformStream&&) noexcept(
        std::is_nothrow_move_assignable_v<detail::UpstreamHolder<Upstream>> &&
        std::is_nothrow_move_assignable_v<Fn>) = default;

    class [[nodiscard]] NextAwaiter : public ::sluice::cxx::coro::detail::EnvAwareTag {
        using InnerAwaiter = decltype(std::declval<upstream_t&>().next());

    public:
        explicit NextAwaiter(TransformStream* owner) noexcept
            : owner_(owner), inner_(owner->src_.get()->next()) {}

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
    detail::UpstreamHolder<Upstream> src_;
    Fn                               fn_;
};

// ============================================================================
// FilterStream: Zero-heap lazy pull adapter filtering items via Pred
// ============================================================================

template <typename Upstream, typename Pred,
          std::size_t DriverFrameBytes = detail::kStreamDriverFrameBytes>
class [[nodiscard]] FilterStream {
public:
    using upstream_t = detail::upstream_stream_t<Upstream>;
    using value_type = typename upstream_t::value_type;

    static_assert(DriverFrameBytes >= 512u, "DriverFrameBytes must be >= 512 bytes");
    static_assert(std::is_nothrow_invocable_r_v<bool, Pred&, const value_type&>,
                  "FilterStream predicate must be noexcept-invocable with (const value_type&) returning bool");
    static_assert(noexcept(std::declval<upstream_t&>().next().await_resume()),
                  "FilterStream upstream await_resume() must be noexcept (InlinePullDriver is non-throwing)");

    template <typename U = Upstream,
              std::enable_if_t<!detail::kIsOwnedUpstream<U>, int> = 0>
    FilterStream(U& src, Pred pred) noexcept(std::is_nothrow_move_constructible_v<Pred>)
        : src_(src), pred_(std::move(pred)) {}

    template <typename U = Upstream,
              std::enable_if_t<detail::kIsOwnedUpstream<U>, int> = 0>
    FilterStream(typename U::stream_type&& src, Pred pred) noexcept(
        std::is_nothrow_move_constructible_v<typename U::stream_type> &&
        std::is_nothrow_move_constructible_v<Pred>)
        : src_(std::move(src)), pred_(std::move(pred)) {}

    FilterStream(const FilterStream&) = delete;
    FilterStream& operator=(const FilterStream&) = delete;

    // Idle-state move constructor: safe only when no InlinePullDriver is active.
    FilterStream(FilterStream&& other) noexcept(
        std::is_nothrow_move_constructible_v<detail::UpstreamHolder<Upstream>> &&
        std::is_nothrow_move_constructible_v<Pred>)
        : src_(std::move(other.src_)),
          pred_(std::move(other.pred_)),
          driver_active_(false) {
        if (other.driver_active_) {
            ::sluice::cxx::detail::fatal_dtor_error(
                "coro_ext::FilterStream", ::sluice::cxx::Error::busy);
        }
    }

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
                if (owner_ != nullptr) {
                    owner_->driver_active_ = false;
                }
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
            owner_->driver_active_ = true;
            driver_h_.promise().consumer = consumer;
            driver_h_.promise().env = parent_env_;
            return driver_h_;
        }

        [[nodiscard]] PullResult<value_type> await_resume() noexcept {
            if (driver_h_ != nullptr) {
                std::exchange(driver_h_, {}).destroy();
                if (owner_ != nullptr) {
                    owner_->driver_active_ = false;
                }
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
                PullResult<value_type> r = co_await owner->src_.get()->next();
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
        unsigned char frame_buf_[DriverFrameBytes]{};
    detail::UpstreamHolder<Upstream> src_;
    Pred                             pred_;
    bool                             driver_active_ = false;
};

// ============================================================================
// BatchStream: Zero-heap lazy pull adapter filling caller-owned Span<T>
// ============================================================================

template <typename Upstream,
          std::size_t DriverFrameBytes = detail::kStreamDriverFrameBytes>
class [[nodiscard]] BatchStream : public ::sluice::cxx::coro::detail::EnvAwareTag {
public:
    using upstream_t = detail::upstream_stream_t<Upstream>;
    using item_type  = typename upstream_t::value_type;
    using value_type = ::sluice::cxx::Span<item_type>;

    static_assert(DriverFrameBytes >= 512u, "DriverFrameBytes must be >= 512 bytes");
    static_assert(std::is_nothrow_move_assignable_v<item_type>,
                  "batch(stream, Span<T>) requires nothrow move-assignable T");
    static_assert(noexcept(std::declval<upstream_t&>().next().await_resume()),
                  "BatchStream upstream await_resume() must be noexcept (InlinePullDriver is non-throwing)");

    template <typename U = Upstream,
              std::enable_if_t<!detail::kIsOwnedUpstream<U>, int> = 0>
    BatchStream(U& src, ::sluice::cxx::Span<item_type> out_buf) noexcept
        : src_(src), out_buf_(out_buf) {}

    template <typename U = Upstream,
              std::enable_if_t<detail::kIsOwnedUpstream<U>, int> = 0>
    BatchStream(typename U::stream_type&& src, ::sluice::cxx::Span<item_type> out_buf) noexcept(
        std::is_nothrow_move_constructible_v<typename U::stream_type>)
        : src_(std::move(src)), out_buf_(out_buf) {}

    BatchStream(const BatchStream&) = delete;
    BatchStream& operator=(const BatchStream&) = delete;

    // Idle-state move constructor: safe only when no InlinePullDriver is active.
    BatchStream(BatchStream&& other) noexcept(
        std::is_nothrow_move_constructible_v<detail::UpstreamHolder<Upstream>>)
        : src_(std::move(other.src_)),
          out_buf_(other.out_buf_),
          parent_env_(other.parent_env_),
          pending_err_(other.pending_err_),
          has_pending_err_(other.has_pending_err_),
          eof_(other.eof_),
          driver_active_(false) {
        if (other.driver_active_) {
            ::sluice::cxx::detail::fatal_dtor_error(
                "coro_ext::BatchStream", ::sluice::cxx::Error::busy);
        }
    }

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
                if (owner_ != nullptr) {
                    owner_->driver_active_ = false;
                }
            }
        }

        void bind_parent_env(const ::sluice::cxx::coro::CoroEnv* env) noexcept {
            parent_env_ = env;
        }

        [[nodiscard]] bool await_ready() noexcept {
            if (owner_ == nullptr || !owner_->src_.valid() || owner_->out_buf_.empty()) {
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
            owner_->driver_active_ = true;
            driver_h_.promise().consumer = consumer;
            driver_h_.promise().env = parent_env_;
            return driver_h_;
        }

        [[nodiscard]] PullResult<value_type> await_resume() noexcept {
            if (driver_h_ != nullptr) {
                std::exchange(driver_h_, {}).destroy();
                if (owner_ != nullptr) {
                    owner_->driver_active_ = false;
                }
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
                PullResult<item_type> r = co_await owner->src_.get()->next();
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
        unsigned char frame_buf_[DriverFrameBytes]{};
    detail::UpstreamHolder<Upstream>     src_;
    ::sluice::cxx::Span<item_type>       out_buf_{};
    const ::sluice::cxx::coro::CoroEnv*  parent_env_ = nullptr;
    ::sluice::cxx::Error                 pending_err_ = ::sluice::cxx::Error::internal;
    bool                                 has_pending_err_ = false;
    bool                                 eof_ = false;
    bool                                 driver_active_ = false;
};

// ============================================================================
// BatchWithTimeoutStream: Partial-batch flush on timeout_ms (zero heap alloc)
// ============================================================================

template <typename Upstream,
          typename TimerBackend = ::sluice::cxx::EngineRef,
          std::size_t DriverFrameBytes = detail::kStreamDriverFrameBytes>
class [[nodiscard]] BatchWithTimeoutStream : public ::sluice::cxx::coro::detail::EnvAwareTag {
public:
    using item_type  = typename Upstream::value_type;
    using value_type = ::sluice::cxx::Span<item_type>;

    static_assert(std::is_nothrow_move_assignable_v<item_type>,
                  "batch_with_timeout requires nothrow move-assignable item_type");
    static_assert(DriverFrameBytes >= 512u, "DriverFrameBytes must be >= 512 bytes");

    BatchWithTimeoutStream(Upstream& src,
                           ::sluice::cxx::Span<item_type> out_buf,
                           TimerBackend backend,
                           uint64_t timeout_ms) noexcept
        : src_(&src),
          out_buf_(out_buf),
          backend_(backend),
          timeout_ms_(timeout_ms) {}

    BatchWithTimeoutStream(const BatchWithTimeoutStream&) = delete;
    BatchWithTimeoutStream& operator=(const BatchWithTimeoutStream&) = delete;
    BatchWithTimeoutStream(BatchWithTimeoutStream&&) = delete;
    BatchWithTimeoutStream& operator=(BatchWithTimeoutStream&&) = delete;

    void bind_parent_env(const ::sluice::cxx::coro::CoroEnv* env) noexcept {
        parent_env_ = env;
    }

    class [[nodiscard]] NextAwaiter : public ::sluice::cxx::coro::detail::EnvAwareTag {
    public:
        explicit NextAwaiter(BatchWithTimeoutStream* owner,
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
            detail::InlinePullDriver drv = run_pull(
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
        using PullPool = ::sluice::cxx::coro::CoroFramePool<4096u, 2u>;

        static ::sluice::cxx::coro::Task<PullResult<item_type>> pull_one(
            std::allocator_arg_t, PullPool&, Upstream* src) noexcept {
            co_return co_await src->next();
        }

        static detail::InlinePullDriver run_pull(
            unsigned char* /*buf*/,
            std::size_t /*cap*/,
            BatchWithTimeoutStream* owner,
            PullResult<value_type>* out) noexcept {
            std::size_t count = 0u;
            const std::size_t cap = owner->out_buf_.size();
            uint64_t deadline_ns = 0u;
            if (owner->timeout_ms_ > 0u) {
                const uint64_t now0 = slc_monotonic_now_ns();
                constexpr uint64_t kMaxMs =
                    (std::numeric_limits<uint64_t>::max)() / 1'000'000ULL;
                const uint64_t add_ns = (owner->timeout_ms_ >= kMaxMs)
                                            ? (std::numeric_limits<uint64_t>::max)()
                                            : (owner->timeout_ms_ * 1'000'000ULL);
                deadline_ns = (now0 > (std::numeric_limits<uint64_t>::max)() - add_ns)
                                  ? (std::numeric_limits<uint64_t>::max)()
                                  : (now0 + add_ns);
            }

            while (count < cap) {
                PullResult<item_type> r{};
                if (owner->timeout_ms_ == 0u) {
                    r = co_await owner->src_->next();
                } else {
                    const uint64_t now = slc_monotonic_now_ns();
                    if (now >= deadline_ns) {
                        if (count > 0u) {
                            *out = PullResult<value_type>::from_item(
                                owner->out_buf_.subspan(0u, count));
                        } else {
                            *out = PullResult<value_type>::from_error(::sluice::cxx::Error::timeout);
                        }
                        co_return;
                    }
                    const uint64_t rem_ms = ((deadline_ns - now) + 999'999ULL) / 1'000'000ULL;
                    auto timed = co_await with_timeout(
                        pull_one(std::allocator_arg, owner->pull_pool_, owner->src_),
                        owner->backend_,
                        rem_ms > 0u ? rem_ms : 1u);
                    if (!timed) {
                        if (timed.error() == ::sluice::cxx::Error::timeout && count > 0u) {
                            *out = PullResult<value_type>::from_item(
                                owner->out_buf_.subspan(0u, count));
                        } else if (count > 0u) {
                            owner->pending_err_ = timed.error();
                            owner->has_pending_err_ = true;
                            *out = PullResult<value_type>::from_item(
                                owner->out_buf_.subspan(0u, count));
                        } else {
                            *out = PullResult<value_type>::from_error(timed.error());
                        }
                        co_return;
                    }
                    r = std::move(*timed);
                }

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
                owner->eof_ = true;
                if (count > 0u) {
                    *out = PullResult<value_type>::from_item(owner->out_buf_.subspan(0u, count));
                } else {
                    *out = PullResult<value_type>::from_end();
                }
                co_return;
            }
            *out = PullResult<value_type>::from_item(owner->out_buf_.subspan(0u, count));
            co_return;
        }

        BatchWithTimeoutStream*                                       owner_ = nullptr;
        const ::sluice::cxx::coro::CoroEnv*                           parent_env_ = nullptr;
        std::coroutine_handle<detail::InlinePullDriver::promise_type> driver_h_{};
        PullResult<value_type>                                        out_{};
    };

    [[nodiscard]] NextAwaiter next() noexcept { return NextAwaiter(this, nullptr); }
    [[nodiscard]] NextAwaiter operator co_await() noexcept {
        return NextAwaiter(this, std::exchange(parent_env_, nullptr));
    }

private:
    alignas(::sluice::cxx::coro::kMaxFrameAlignment)
        unsigned char frame_buf_[DriverFrameBytes]{};
    ::sluice::cxx::coro::CoroFramePool<4096u, 2u> pull_pool_{};
    Upstream*                                     src_ = nullptr;
    ::sluice::cxx::Span<item_type>                out_buf_{};
    TimerBackend                                  backend_{};
    uint64_t                                      timeout_ms_ = 0u;
    const ::sluice::cxx::coro::CoroEnv*           parent_env_ = nullptr;
    ::sluice::cxx::Error                          pending_err_ = ::sluice::cxx::Error::internal;
    bool                                          has_pending_err_ = false;
    bool                                          eof_ = false;
};

// ============================================================================
// TimeoutEachStream: Per-item timeout wrapper over any pull stream (zero heap)
// ============================================================================

template <typename Upstream,
          typename TimerBackend = ::sluice::cxx::EngineRef,
          std::size_t DriverFrameBytes = detail::kStreamDriverFrameBytes>
class [[nodiscard]] TimeoutEachStream {
public:
    using value_type = typename Upstream::value_type;
    static_assert(DriverFrameBytes >= 512u, "DriverFrameBytes must be >= 512 bytes");

    TimeoutEachStream(Upstream& src, TimerBackend backend, uint64_t timeout_ms) noexcept
        : src_(&src), backend_(backend), timeout_ms_(timeout_ms) {}

    TimeoutEachStream(const TimeoutEachStream&) = delete;
    TimeoutEachStream& operator=(const TimeoutEachStream&) = delete;
    TimeoutEachStream(TimeoutEachStream&&) = delete;
    TimeoutEachStream& operator=(TimeoutEachStream&&) = delete;

    class [[nodiscard]] NextAwaiter : public ::sluice::cxx::coro::detail::EnvAwareTag {
    public:
        explicit NextAwaiter(TimeoutEachStream* owner) noexcept : owner_(owner) {}
        NextAwaiter(const NextAwaiter&) = delete;
        NextAwaiter& operator=(const NextAwaiter&) = delete;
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
            detail::InlinePullDriver drv = run_pull(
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
        using PullPool = ::sluice::cxx::coro::CoroFramePool<4096u, 2u>;

        static ::sluice::cxx::coro::Task<PullResult<value_type>> pull_one(
            std::allocator_arg_t, PullPool&, Upstream* src) noexcept {
            co_return co_await src->next();
        }

        static detail::InlinePullDriver run_pull(
            unsigned char* /*buf*/,
            std::size_t /*cap*/,
            TimeoutEachStream* owner,
            PullResult<value_type>* out) noexcept {
            auto timed = co_await with_timeout(
                pull_one(std::allocator_arg, owner->pull_pool_, owner->src_),
                owner->backend_,
                owner->timeout_ms_);
            if (!timed) {
                *out = PullResult<value_type>::from_error(timed.error());
            } else {
                *out = std::move(*timed);
            }
            co_return;
        }

        TimeoutEachStream*                                            owner_ = nullptr;
        const ::sluice::cxx::coro::CoroEnv*                           parent_env_ = nullptr;
        std::coroutine_handle<detail::InlinePullDriver::promise_type> driver_h_{};
        PullResult<value_type>                                        out_{};
    };

    [[nodiscard]] NextAwaiter next() noexcept { return NextAwaiter(this); }

private:
    alignas(::sluice::cxx::coro::kMaxFrameAlignment)
        unsigned char frame_buf_[DriverFrameBytes]{};
    ::sluice::cxx::coro::CoroFramePool<4096u, 2u> pull_pool_{};
    Upstream*                                     src_ = nullptr;
    TimerBackend                                  backend_{};
    uint64_t                                      timeout_ms_ = 0u;
};

// ============================================================================
// Fixed-slot-pool BufferedOrderedStream / BufferUnorderedStream (zero heap,
// true MaxInflight concurrency via EngineScheduler + GroupChildHook + Channel)
// ============================================================================

template <typename Upstream,
          typename Fn,
          std::size_t MaxInflight,
          bool PreserveOrder,
          std::size_t DriverFrameBytes = detail::kStreamDriverFrameBytes>
class [[nodiscard]] BufferedPoolStream {
public:
    static_assert(MaxInflight >= 1u && MaxInflight <= 64u, "MaxInflight must be in [1, 64]");
    static_assert(DriverFrameBytes >= 512u, "DriverFrameBytes must be >= 512 bytes");
    using upstream_t = detail::upstream_stream_t<Upstream>;
    using in_type    = typename upstream_t::value_type;
    using task_type  = std::invoke_result_t<Fn&, in_type&&>;
    using value_type = typename task_type::value_type;
    using handle_type = typename task_type::handle_type;

    static_assert(!std::is_void_v<value_type>,
                  "buffered_ordered/buffer_unordered mapper must return Task<non-void>");
    static_assert(std::is_nothrow_move_constructible_v<value_type> &&
                      std::is_nothrow_destructible_v<value_type>,
                  "buffered stream value_type must be nothrow movable and destructible");

    template <typename U = Upstream,
              std::enable_if_t<!detail::kIsOwnedUpstream<U>, int> = 0>
    BufferedPoolStream(U& src, Fn fn,
                       ::sluice::cxx::coro::EngineScheduler sched = {}) noexcept(
        std::is_nothrow_move_constructible_v<Fn>)
        : src_(src), fn_(std::move(fn)), sched_(sched) {
        for (std::size_t i = 0u; i < MaxInflight; ++i) {
            slots_[i].owner = this;
            slots_[i].idx = i;
        }
    }

    template <typename U = Upstream,
              std::enable_if_t<detail::kIsOwnedUpstream<U>, int> = 0>
    BufferedPoolStream(typename U::stream_type&& src, Fn fn,
                       ::sluice::cxx::coro::EngineScheduler sched = {}) noexcept(
        std::is_nothrow_move_constructible_v<typename U::stream_type> &&
        std::is_nothrow_move_constructible_v<Fn>)
        : src_(std::move(src)), fn_(std::move(fn)), sched_(sched) {
        for (std::size_t i = 0u; i < MaxInflight; ++i) {
            slots_[i].owner = this;
            slots_[i].idx = i;
        }
    }

    BufferedPoolStream(const BufferedPoolStream&) = delete;
    BufferedPoolStream& operator=(const BufferedPoolStream&) = delete;

    // Idle-state move constructor: safe only when no pull driver or in-flight slot is active.
    BufferedPoolStream(BufferedPoolStream&& other) noexcept(
        std::is_nothrow_move_constructible_v<detail::UpstreamHolder<Upstream>> &&
        std::is_nothrow_move_constructible_v<Fn>)
        : src_(std::move(other.src_)),
          fn_(std::move(other.fn_)),
          sched_(other.sched_),
          next_submit_seq_(other.next_submit_seq_),
          next_deliver_seq_(other.next_deliver_seq_),
          pending_err_(other.pending_err_),
          has_pending_err_(other.has_pending_err_),
          upstream_eof_(other.upstream_eof_),
          driver_active_(false) {
        if (other.driver_active_ ||
            other.active_inflight_.load(std::memory_order_acquire) != 0u ||
            other.occupied_count() != 0u) {
            ::sluice::cxx::detail::fatal_dtor_error(
                "coro_ext::BufferedPoolStream", ::sluice::cxx::Error::busy);
        }
        for (std::size_t i = 0u; i < MaxInflight; ++i) {
            slots_[i].owner = this;
            slots_[i].idx = i;
        }
        other.upstream_eof_ = true;
    }

    BufferedPoolStream& operator=(BufferedPoolStream&&) = delete;

    ~BufferedPoolStream() noexcept {
        // Quiesce barrier respecting the Non-Blocking Worker Law:
        //  - If any slot is still kSlotInflight on a Sluice worker/callback/timer/wake_fn thread,
        //    spinning could deadlock the Engine; callers that stop early inside a worker coroutine
        //    must `co_await stream.close()` first (or let external cancellation drain in next()).
        (void)pool_cancel_.request_cancel(::sluice::cxx::Error::cancelled);
        const uint32_t ctx = slc_thread_context_flags();
        constexpr uint32_t kForbiddenWaitMask =
            SLC_THREAD_CTX_IN_WORKER |
            SLC_THREAD_CTX_IN_CALLBACK |
            SLC_THREAD_CTX_IN_TIMER |
            SLC_THREAD_CTX_IN_WAKE_FN;
        if ((ctx & kForbiddenWaitMask) != 0u && has_inflight_slot()) {
            ::sluice::cxx::detail::fatal_dtor_error(
                "coro_ext::BufferedPoolStream", ::sluice::cxx::Error::would_deadlock);
        }
        while (active_inflight_.load(std::memory_order_acquire) != 0u) {
            (void)ready_ch_.try_recv();
            detail::cpu_relax();
        }
        destroy_all_ready_slots();
    }

    class [[nodiscard]] CloseAwaiter : public ::sluice::cxx::coro::detail::EnvAwareTag {
    public:
        explicit CloseAwaiter(BufferedPoolStream* owner) noexcept : owner_(owner) {}
        CloseAwaiter(const CloseAwaiter&) = delete;
        CloseAwaiter& operator=(const CloseAwaiter&) = delete;
        ~CloseAwaiter() noexcept {
            if (driver_h_ != nullptr) {
                std::exchange(driver_h_, {}).destroy();
                if (owner_ != nullptr) {
                    owner_->driver_active_ = false;
                }
            }
        }

        void bind_parent_env(const ::sluice::cxx::coro::CoroEnv* env) noexcept {
            if (env != nullptr && !owner_->sched_.valid() &&
                env->engine_sched != nullptr && env->engine_sched->valid()) {
                owner_->sched_ = *env->engine_sched;
            }
        }

        [[nodiscard]] bool await_ready() noexcept {
            owner_->upstream_eof_ = true;
            (void)owner_->pool_cancel_.request_cancel(::sluice::cxx::Error::cancelled);
            if (!owner_->has_inflight_slot()) {
                owner_->destroy_all_ready_slots();
                return true;
            }
            return false;
        }

        [[nodiscard]] std::coroutine_handle<> await_suspend(
            std::coroutine_handle<> consumer) noexcept {
            driver_env_ = ::sluice::cxx::coro::CoroEnv{};
            if (owner_->sched_.valid()) {
                driver_env_.engine_sched = &owner_->sched_;
            }
            detail::InlinePullDriver drv = run_close(
                owner_->frame_buf_, sizeof(owner_->frame_buf_), owner_);
            if (drv.h == nullptr) {
                return consumer;
            }
            driver_h_ = drv.h;
            owner_->driver_active_ = true;
            driver_h_.promise().consumer = consumer;
            driver_h_.promise().env = &driver_env_;
            return driver_h_;
        }

        void await_resume() noexcept {
            if (driver_h_ != nullptr) {
                std::exchange(driver_h_, {}).destroy();
                if (owner_ != nullptr) {
                    owner_->driver_active_ = false;
                }
            }
            owner_->destroy_all_ready_slots();
        }

    private:
        static detail::InlinePullDriver run_close(
            unsigned char* /*buf*/,
            std::size_t /*cap*/,
            BufferedPoolStream* owner) noexcept {
            while (owner->has_inflight_slot()) {
                if (!owner->sched_.valid()) {
                    break;
                }
                auto rr = co_await owner->ready_ch_.recv(owner->sched_);
                if (!rr) {
                    break;
                }
            }
            owner->destroy_all_ready_slots();
            co_return;
        }

        BufferedPoolStream*                                           owner_ = nullptr;
        ::sluice::cxx::coro::CoroEnv                                  driver_env_{};
        std::coroutine_handle<detail::InlinePullDriver::promise_type> driver_h_{};
    };

    class [[nodiscard]] NextAwaiter : public ::sluice::cxx::coro::detail::EnvAwareTag {
    public:
        explicit NextAwaiter(BufferedPoolStream* owner) noexcept : owner_(owner) {}
        NextAwaiter(const NextAwaiter&) = delete;
        NextAwaiter& operator=(const NextAwaiter&) = delete;
        ~NextAwaiter() noexcept {
            parent_cancel_link_.unregister();
            if (driver_h_ != nullptr) {
                std::exchange(driver_h_, {}).destroy();
                if (owner_ != nullptr) {
                    owner_->driver_active_ = false;
                }
            }
        }

        void bind_parent_env(const ::sluice::cxx::coro::CoroEnv* env) noexcept {
            parent_env_ = env;
            if (env != nullptr) {
                if (env->cancel.valid()) {
                    parent_cancel_ = env->cancel;
                }
                if (!owner_->sched_.valid() &&
                    env->engine_sched != nullptr && env->engine_sched->valid()) {
                    owner_->sched_ = *env->engine_sched;
                }
            }
        }

        [[nodiscard]] constexpr bool await_ready() const noexcept { return false; }

        [[nodiscard]] std::coroutine_handle<> await_suspend(
            std::coroutine_handle<> consumer) noexcept {
            // Bridge parent CoroEnv::cancel into pool_cancel_ so external cancellation
            // (e.g. with_timeout / CancelScope) immediately cancels all in-flight slots.
            if (parent_cancel_.valid()) {
                if (!parent_cancel_link_.try_register(
                        parent_cancel_, &on_parent_cancel, owner_)) {
                    (void)owner_->pool_cancel_.request_cancel(parent_cancel_.reason());
                }
            }
            // Bind driver_env_ with empty cancel token so internal ready_ch_.recv(sched_)
            // suspends cleanly while draining cancelled in-flight slots instead of busy-spinning.
            driver_env_ = ::sluice::cxx::coro::CoroEnv{};
            if (owner_->sched_.valid()) {
                driver_env_.engine_sched = &owner_->sched_;
            } else if (parent_env_ != nullptr) {
                driver_env_.engine_sched = parent_env_->engine_sched;
                driver_env_.cq_disp = parent_env_->cq_disp;
            }
            detail::InlinePullDriver drv = run_pull(
                owner_->frame_buf_, sizeof(owner_->frame_buf_), owner_, &out_);
            if (drv.h == nullptr) {
                parent_cancel_link_.unregister();
                out_ = PullResult<value_type>::from_error(::sluice::cxx::Error::no_mem);
                return consumer;
            }
            driver_h_ = drv.h;
            owner_->driver_active_ = true;
            driver_h_.promise().consumer = consumer;
            driver_h_.promise().env = &driver_env_;
            return driver_h_;
        }

        [[nodiscard]] PullResult<value_type> await_resume() noexcept {
            parent_cancel_link_.unregister();
            if (driver_h_ != nullptr) {
                std::exchange(driver_h_, {}).destroy();
                if (owner_ != nullptr) {
                    owner_->driver_active_ = false;
                }
            }
            return std::move(out_);
        }

    private:
        static void on_parent_cancel(void* raw) noexcept {
            auto* owner = static_cast<BufferedPoolStream*>(raw);
            (void)owner->pool_cancel_.request_cancel(::sluice::cxx::Error::cancelled);
        }

        static detail::InlinePullDriver run_pull(
            unsigned char* /*buf*/,
            std::size_t /*cap*/,
            BufferedPoolStream* owner,
            PullResult<value_type>* out) noexcept {
            for (;;) {
                // If cancelled (via bridged parent_env_->cancel or close()), cancel and
                // asynchronously drain all in-flight slots before returning error (0 busy-spin).
                if (owner->pool_cancel_.token().is_cancelled()) {
                    owner->upstream_eof_ = true;
                    while (owner->has_inflight_slot()) {
                        if (!owner->sched_.valid()) {
                            break;
                        }
                        auto rr = co_await owner->ready_ch_.recv(owner->sched_);
                        if (!rr) {
                            break;
                        }
                    }
                    owner->destroy_all_ready_slots();
                    *out = PullResult<value_type>::from_error(
                        owner->pool_cancel_.token().reason());
                    co_return;
                }

                // Phase 1: Fill all free slots concurrently up to MaxInflight.
                while (!owner->upstream_eof_ &&
                       !owner->pool_cancel_.token().is_cancelled() &&
                       owner->occupied_count() < MaxInflight) {
                    const std::size_t free_idx = owner->find_empty_slot();
                    if (free_idx >= MaxInflight) {
                        break;
                    }
                    PullResult<in_type> item = co_await owner->src_.get()->next();
                    if (item.has_item()) {
                        const uint64_t seq = owner->next_submit_seq_++;
                        task_type task = owner->fn_(std::move(item).value());
                        if (owner->sched_.valid()) {
                            const bool oom = ::sluice::cxx::coro::detail::TaskAccess::alloc_failed(task);
                            handle_type h = ::sluice::cxx::coro::detail::TaskAccess::release_handle(task);
                            if (oom || h == nullptr) {
                                if (h != nullptr) {
                                    h.destroy();
                                }
                                owner->pending_err_ = oom ? ::sluice::cxx::Error::no_mem
                                                          : ::sluice::cxx::Error::invalid_arg;
                                owner->has_pending_err_ = true;
                                owner->upstream_eof_ = true;
                                break;
                            }
                            Slot& sl = owner->slots_[free_idx];
                            sl.seq = seq;
                            sl.child_env = ::sluice::cxx::coro::CoroEnv{};
                            sl.child_env.cancel = owner->pool_cancel_.token();
                            sl.child_env.engine_sched = &owner->sched_;
                            h.promise().set_env(&sl.child_env);
                            h.promise().bind_group_child(
                                ::sluice::cxx::coro::detail::GroupChildHook{&on_slot_done, &sl});
                            sl.state.store(kSlotInflight, std::memory_order_release);
                            owner->active_inflight_.fetch_add(1u, std::memory_order_acq_rel);

                            const slc_priority_t raw_prio = ::sluice::cxx::to_raw_priority(
                                owner->sched_.priority,
                                owner->sched_.flags | ::sluice::cxx::PriorityFlags::scoped_slot);
                            const slc_lane_class_t raw_cls =
                                static_cast<slc_lane_class_t>(owner->sched_.lane_class);
                            const slc_err_t rc = slc_engine_post_node(
                                owner->sched_.engine,
                                sl.launch_node.raw(),
                                raw_prio,
                                raw_cls,
                                &detail::resume_coro_trampoline,
                                h.address(),
                                nullptr);
                            if (rc < 0) {
                                h.destroy();
                                sl.state.store(kSlotEmpty, std::memory_order_release);
                                owner->active_inflight_.fetch_sub(1u, std::memory_order_acq_rel);
                                owner->pending_err_ = ::sluice::cxx::from_raw_error(rc);
                                owner->has_pending_err_ = true;
                                owner->upstream_eof_ = true;
                                break;
                            }
                            continue;
                        }
                        // Fallback when no EngineScheduler is bound: inline await.
                        value_type val = co_await std::move(task);
                        owner->emplace_slot_value(free_idx, seq, std::move(val));
                        if (!PreserveOrder) {
                            break;
                        }
                        continue;
                    }
                    if (item.is_error()) {
                        owner->pending_err_ = item.error();
                        owner->has_pending_err_ = true;
                    }
                    owner->upstream_eof_ = true;
                    break;
                }

                if (owner->pool_cancel_.token().is_cancelled()) {
                    continue;
                }

                // Phase 2: Deliver next ready slot (in-order for PreserveOrder, any ready otherwise).
                const std::size_t ready_idx = owner->find_deliverable_slot();
                if (ready_idx < MaxInflight) {
                    value_type v = owner->take_slot_value(ready_idx);
                    if constexpr (PreserveOrder) {
                        ++owner->next_deliver_seq_;
                    }
                    *out = PullResult<value_type>::from_item(std::move(v));
                    co_return;
                }

                // Phase 3: Wait for any in-flight slot to complete using explicit owner->sched_
                // so we truly suspend even when called from sync_wait without CoroEnv.
                if (owner->has_inflight_slot()) {
                    auto rr = co_await owner->ready_ch_.recv(owner->sched_);
                    if (!rr) {
                        owner->pending_err_ = rr.error();
                        owner->has_pending_err_ = true;
                        break;
                    }
                    continue;
                }

                // Drain any completion tokens left in ready_ch_ and re-check.
                if (owner->find_deliverable_slot() < MaxInflight) {
                    continue;
                }

                if (owner->has_pending_err_) {
                    owner->has_pending_err_ = false;
                    *out = PullResult<value_type>::from_error(owner->pending_err_);
                    co_return;
                }
                *out = PullResult<value_type>::from_end();
                co_return;
            }
            if (owner->has_pending_err_) {
                owner->has_pending_err_ = false;
                *out = PullResult<value_type>::from_error(owner->pending_err_);
            } else {
                *out = PullResult<value_type>::from_end();
            }
            co_return;
        }

        BufferedPoolStream*                                           owner_ = nullptr;
        const ::sluice::cxx::coro::CoroEnv*                           parent_env_ = nullptr;
        ::sluice::cxx::coro::CoroEnv                                  driver_env_{};
        ::sluice::cxx::coro::CancelToken                              parent_cancel_{};
        ::sluice::cxx::coro::CancelCallbackNode                       parent_cancel_link_{};
        std::coroutine_handle<detail::InlinePullDriver::promise_type> driver_h_{};
        PullResult<value_type>                                        out_{};
    };

    [[nodiscard]] NextAwaiter next() noexcept { return NextAwaiter(this); }
    [[nodiscard]] CloseAwaiter close() noexcept { return CloseAwaiter(this); }
    [[nodiscard]] std::size_t max_inflight() const noexcept { return MaxInflight; }

private:
    static constexpr uint8_t kSlotEmpty    = 0u;
    static constexpr uint8_t kSlotInflight = 1u;
    static constexpr uint8_t kSlotReady    = 2u;

    struct Slot {
        BufferedPoolStream*          owner = nullptr;
        std::size_t                  idx = 0u;
        std::atomic<uint8_t>         state{kSlotEmpty};
        uint64_t                     seq = 0u;
        ::sluice::cxx::coro::CoroEnv child_env{};
        ::sluice::cxx::TaskNode      launch_node{};
        alignas(value_type) unsigned char storage[sizeof(value_type)]{};
    };

    static std::coroutine_handle<> on_slot_done(
        void* raw, std::coroutine_handle<> self_erased) noexcept {
        auto* sl = static_cast<Slot*>(raw);
        auto* owner = sl->owner;
        const std::size_t idx = sl->idx;
        handle_type h = handle_type::from_address(self_erased.address());
        value_type val = h.promise().take_result();
        h.destroy();
        ::new (static_cast<void*>(sl->storage)) value_type(std::move(val));
        sl->state.store(kSlotReady, std::memory_order_release);
        (void)owner->ready_ch_.try_send(idx);
        owner->active_inflight_.fetch_sub(1u, std::memory_order_acq_rel);
        return std::noop_coroutine();
    }

    [[nodiscard]] bool has_inflight_slot() const noexcept {
        for (const auto& s : slots_) {
            if (s.state.load(std::memory_order_acquire) == kSlotInflight) {
                return true;
            }
        }
        return false;
    }

    [[nodiscard]] std::size_t occupied_count() const noexcept {
        std::size_t n = 0u;
        for (const auto& s : slots_) {
            if (s.state.load(std::memory_order_acquire) != kSlotEmpty) {
                ++n;
            }
        }
        return n;
    }

    [[nodiscard]] std::size_t find_empty_slot() const noexcept {
        for (std::size_t i = 0u; i < MaxInflight; ++i) {
            if (slots_[i].state.load(std::memory_order_acquire) == kSlotEmpty) {
                return i;
            }
        }
        return MaxInflight;
    }

    [[nodiscard]] std::size_t find_deliverable_slot() const noexcept {
        for (std::size_t i = 0u; i < MaxInflight; ++i) {
            if (slots_[i].state.load(std::memory_order_acquire) == kSlotReady) {
                if constexpr (PreserveOrder) {
                    if (slots_[i].seq == next_deliver_seq_) {
                        return i;
                    }
                } else {
                    return i;
                }
            }
        }
        return MaxInflight;
    }

    void emplace_slot_value(std::size_t idx, uint64_t seq, value_type&& val) noexcept {
        ::new (static_cast<void*>(slots_[idx].storage)) value_type(std::move(val));
        slots_[idx].seq = seq;
        slots_[idx].state.store(kSlotReady, std::memory_order_release);
    }

    [[nodiscard]] value_type take_slot_value(std::size_t idx) noexcept {
        auto* p = std::launder(reinterpret_cast<value_type*>(slots_[idx].storage));
        value_type out(std::move(*p));
        p->~value_type();
        slots_[idx].state.store(kSlotEmpty, std::memory_order_release);
        return out;
    }

    void destroy_slot_value(std::size_t idx) noexcept {
        std::launder(reinterpret_cast<value_type*>(slots_[idx].storage))->~value_type();
    }

    void destroy_all_ready_slots() noexcept {
        for (std::size_t i = 0u; i < MaxInflight; ++i) {
            if (slots_[i].state.load(std::memory_order_acquire) == kSlotReady) {
                destroy_slot_value(i);
                slots_[i].state.store(kSlotEmpty, std::memory_order_release);
            }
        }
    }

    alignas(::sluice::cxx::coro::kMaxFrameAlignment)
        unsigned char frame_buf_[DriverFrameBytes]{};
    detail::UpstreamHolder<Upstream>      src_;
    Fn                                    fn_;
    ::sluice::cxx::coro::EngineScheduler  sched_{};
    ::sluice::cxx::coro::CancelSource     pool_cancel_{};
    std::atomic<uint32_t>                 active_inflight_{0u};
    AsyncChannel<std::size_t, MaxInflight * 2> ready_ch_{};
    std::array<Slot, MaxInflight>         slots_{};
    uint64_t                              next_submit_seq_ = 0u;
    uint64_t                              next_deliver_seq_ = 0u;
    ::sluice::cxx::Error                  pending_err_ = ::sluice::cxx::Error::internal;
    bool                                  has_pending_err_ = false;
    bool                                  upstream_eof_ = false;
    bool                                  driver_active_ = false;
};

// ============================================================================
// MergeStream: Fair round-robin pull merger over two streams (zero heap)
// ============================================================================

template <typename StreamA,
          typename StreamB,
          std::size_t DriverFrameBytes = detail::kStreamDriverFrameBytes>
class [[nodiscard]] MergeStream {
public:
    using value_type = typename StreamA::value_type;
    static_assert(std::is_same_v<value_type, typename StreamB::value_type>,
                  "merge() requires both streams to share value_type");
    static_assert(DriverFrameBytes >= 512u, "DriverFrameBytes must be >= 512 bytes");

    MergeStream(StreamA& a, StreamB& b) noexcept : a_(&a), b_(&b) {}
    MergeStream(const MergeStream&) = delete;
    MergeStream& operator=(const MergeStream&) = delete;

    class [[nodiscard]] NextAwaiter : public ::sluice::cxx::coro::detail::EnvAwareTag {
    public:
        explicit NextAwaiter(MergeStream* owner) noexcept : owner_(owner) {}
        NextAwaiter(const NextAwaiter&) = delete;
        NextAwaiter& operator=(const NextAwaiter&) = delete;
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
            detail::InlinePullDriver drv = run_pull(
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
        static detail::InlinePullDriver run_pull(
            unsigned char* /*buf*/,
            std::size_t /*cap*/,
            MergeStream* owner,
            PullResult<value_type>* out) noexcept {
            for (int tries = 0; tries < 2; ++tries) {
                const bool pick_a = (owner->turn_ == 0u);
                owner->turn_ ^= 1u;
                if (pick_a && !owner->a_eof_) {
                    PullResult<value_type> r = co_await owner->a_->next();
                    if (r.has_item() || r.is_error()) {
                        if (r.is_error()) {
                            owner->a_eof_ = true;
                        }
                        *out = std::move(r);
                        co_return;
                    }
                    owner->a_eof_ = true;
                } else if (!pick_a && !owner->b_eof_) {
                    PullResult<value_type> r = co_await owner->b_->next();
                    if (r.has_item() || r.is_error()) {
                        if (r.is_error()) {
                            owner->b_eof_ = true;
                        }
                        *out = std::move(r);
                        co_return;
                    }
                    owner->b_eof_ = true;
                }
            }
            *out = PullResult<value_type>::from_end();
            co_return;
        }

        MergeStream*                                                  owner_ = nullptr;
        const ::sluice::cxx::coro::CoroEnv*                           parent_env_ = nullptr;
        std::coroutine_handle<detail::InlinePullDriver::promise_type> driver_h_{};
        PullResult<value_type>                                        out_{};
    };

    [[nodiscard]] NextAwaiter next() noexcept { return NextAwaiter(this); }

private:
    alignas(::sluice::cxx::coro::kMaxFrameAlignment)
        unsigned char frame_buf_[DriverFrameBytes]{};
    StreamA* a_ = nullptr;
    StreamB* b_ = nullptr;
    uint8_t  turn_ = 0u;
    bool     a_eof_ = false;
    bool     b_eof_ = false;
};

// ============================================================================
// Public Stream Operator Factory Functions & Pipe operator|
// ============================================================================

template <typename Stream>
[[nodiscard]] inline TakeStream<Stream> take(Stream& gen, std::size_t n) noexcept {
    return TakeStream<Stream>(gen, n);
}

template <std::size_t DriverFrameBytes = detail::kStreamDriverFrameBytes,
          typename Stream, typename Pred>
[[nodiscard]] inline FilterStream<Stream, std::decay_t<Pred>, DriverFrameBytes> filter(
    Stream& gen, Pred&& pred) noexcept(std::is_nothrow_constructible_v<std::decay_t<Pred>, Pred&&>) {
    return FilterStream<Stream, std::decay_t<Pred>, DriverFrameBytes>(
        gen, std::forward<Pred>(pred));
}

template <typename Stream, typename Fn>
[[nodiscard]] inline TransformStream<Stream, std::decay_t<Fn>> transform(
    Stream& gen, Fn&& fn) noexcept(std::is_nothrow_constructible_v<std::decay_t<Fn>, Fn&&>) {
    return TransformStream<Stream, std::decay_t<Fn>>(gen, std::forward<Fn>(fn));
}

template <std::size_t DriverFrameBytes = detail::kStreamDriverFrameBytes, typename Stream>
[[nodiscard]] inline BatchStream<Stream, DriverFrameBytes> batch(
    Stream& gen, ::sluice::cxx::Span<typename Stream::value_type> out_buf) noexcept {
    return BatchStream<Stream, DriverFrameBytes>(gen, out_buf);
}

template <typename Stream, typename TimerBackend = ::sluice::cxx::EngineRef,
          std::size_t DriverFrameBytes = detail::kStreamDriverFrameBytes>
[[nodiscard]] inline BatchWithTimeoutStream<Stream, TimerBackend, DriverFrameBytes>
batch_with_timeout(Stream& gen,
                   ::sluice::cxx::Span<typename Stream::value_type> out_buf,
                   TimerBackend backend,
                   uint64_t timeout_ms) noexcept {
    return BatchWithTimeoutStream<Stream, TimerBackend, DriverFrameBytes>(
        gen, out_buf, backend, timeout_ms);
}

template <typename Stream, typename TimerBackend = ::sluice::cxx::EngineRef,
          std::size_t DriverFrameBytes = detail::kStreamDriverFrameBytes>
[[nodiscard]] inline TimeoutEachStream<Stream, TimerBackend, DriverFrameBytes>
timeout_each(Stream& gen, TimerBackend backend, uint64_t timeout_ms) noexcept {
    return TimeoutEachStream<Stream, TimerBackend, DriverFrameBytes>(gen, backend, timeout_ms);
}

template <std::size_t MaxInflight, typename Stream, typename Fn,
          std::size_t DriverFrameBytes = detail::kStreamDriverFrameBytes>
[[nodiscard]] inline BufferedPoolStream<Stream, std::decay_t<Fn>, MaxInflight, true, DriverFrameBytes>
buffered_ordered(Stream& gen, Fn&& fn,
                 ::sluice::cxx::coro::EngineScheduler sched = {}) noexcept(
    std::is_nothrow_constructible_v<std::decay_t<Fn>, Fn&&>) {
    return BufferedPoolStream<Stream, std::decay_t<Fn>, MaxInflight, true, DriverFrameBytes>(
        gen, std::forward<Fn>(fn), sched);
}

template <std::size_t MaxInflight, typename Stream, typename Fn,
          std::size_t DriverFrameBytes = detail::kStreamDriverFrameBytes>
[[nodiscard]] inline BufferedPoolStream<Stream, std::decay_t<Fn>, MaxInflight, false, DriverFrameBytes>
buffer_unordered(Stream& gen, Fn&& fn,
                 ::sluice::cxx::coro::EngineScheduler sched = {}) noexcept(
    std::is_nothrow_constructible_v<std::decay_t<Fn>, Fn&&>) {
    return BufferedPoolStream<Stream, std::decay_t<Fn>, MaxInflight, false, DriverFrameBytes>(
        gen, std::forward<Fn>(fn), sched);
}

template <typename StreamA, typename StreamB,
          std::size_t DriverFrameBytes = detail::kStreamDriverFrameBytes>
[[nodiscard]] inline MergeStream<StreamA, StreamB, DriverFrameBytes>
merge(StreamA& a, StreamB& b) noexcept {
    return MergeStream<StreamA, StreamB, DriverFrameBytes>(a, b);
}

namespace pipe {

struct TakePipe {
    std::size_t n;
};

template <typename Pred>
struct FilterPipe {
    Pred pred;
};

template <typename Fn>
struct TransformPipe {
    Fn fn;
};

template <typename T>
struct BatchPipe {
    ::sluice::cxx::Span<T> out_buf;
};

template <std::size_t MaxInflight, typename Fn>
struct BufferedOrderedPipe {
    Fn fn;
};

template <std::size_t MaxInflight, typename Fn>
struct BufferUnorderedPipe {
    Fn fn;
};

[[nodiscard]] inline TakePipe take(std::size_t n) noexcept { return TakePipe{n}; }

template <typename Pred>
[[nodiscard]] inline FilterPipe<std::decay_t<Pred>> filter(Pred&& p) noexcept {
    return FilterPipe<std::decay_t<Pred>>{std::forward<Pred>(p)};
}

template <typename Fn>
[[nodiscard]] inline TransformPipe<std::decay_t<Fn>> transform(Fn&& f) noexcept {
    return TransformPipe<std::decay_t<Fn>>{std::forward<Fn>(f)};
}

template <typename T>
[[nodiscard]] inline BatchPipe<T> batch(::sluice::cxx::Span<T> buf) noexcept {
    return BatchPipe<T>{buf};
}

template <std::size_t MaxInflight, typename Fn>
[[nodiscard]] inline BufferedOrderedPipe<MaxInflight, std::decay_t<Fn>>
buffered_ordered(Fn&& f) noexcept {
    return BufferedOrderedPipe<MaxInflight, std::decay_t<Fn>>{std::forward<Fn>(f)};
}

template <std::size_t MaxInflight, typename Fn>
[[nodiscard]] inline BufferUnorderedPipe<MaxInflight, std::decay_t<Fn>>
buffer_unordered(Fn&& f) noexcept {
    return BufferUnorderedPipe<MaxInflight, std::decay_t<Fn>>{std::forward<Fn>(f)};
}

} // namespace pipe

template <typename Stream>
[[nodiscard]] inline TakeStream<Stream> operator|(Stream& s, pipe::TakePipe p) noexcept {
    return take(s, p.n);
}

template <typename Stream,
          std::enable_if_t<!std::is_lvalue_reference_v<Stream>, int> = 0>
[[nodiscard]] inline TakeStream<detail::OwnedUpstream<std::decay_t<Stream>>> operator|(
    Stream&& s, pipe::TakePipe p) noexcept(
        std::is_nothrow_move_constructible_v<std::decay_t<Stream>>) {
    return TakeStream<detail::OwnedUpstream<std::decay_t<Stream>>>(std::move(s), p.n);
}

template <typename Stream, typename Pred>
[[nodiscard]] inline FilterStream<Stream, Pred> operator|(
    Stream& s, pipe::FilterPipe<Pred> p) noexcept {
    return filter(s, std::move(p.pred));
}

template <typename Stream, typename Pred,
          std::enable_if_t<!std::is_lvalue_reference_v<Stream>, int> = 0>
[[nodiscard]] inline FilterStream<detail::OwnedUpstream<std::decay_t<Stream>>, Pred> operator|(
    Stream&& s, pipe::FilterPipe<Pred> p) noexcept(
        std::is_nothrow_move_constructible_v<std::decay_t<Stream>> &&
        std::is_nothrow_move_constructible_v<Pred>) {
    return FilterStream<detail::OwnedUpstream<std::decay_t<Stream>>, Pred>(
        std::move(s), std::move(p.pred));
}

template <typename Stream, typename Fn>
[[nodiscard]] inline TransformStream<Stream, Fn> operator|(
    Stream& s, pipe::TransformPipe<Fn> p) noexcept {
    return transform(s, std::move(p.fn));
}

template <typename Stream, typename Fn,
          std::enable_if_t<!std::is_lvalue_reference_v<Stream>, int> = 0>
[[nodiscard]] inline TransformStream<detail::OwnedUpstream<std::decay_t<Stream>>, Fn> operator|(
    Stream&& s, pipe::TransformPipe<Fn> p) noexcept(
        std::is_nothrow_move_constructible_v<std::decay_t<Stream>> &&
        std::is_nothrow_move_constructible_v<Fn>) {
    return TransformStream<detail::OwnedUpstream<std::decay_t<Stream>>, Fn>(
        std::move(s), std::move(p.fn));
}

template <typename Stream, typename T>
[[nodiscard]] inline BatchStream<Stream> operator|(
    Stream& s, pipe::BatchPipe<T> p) noexcept {
    return batch(s, p.out_buf);
}

template <typename Stream, typename T,
          std::enable_if_t<!std::is_lvalue_reference_v<Stream>, int> = 0>
[[nodiscard]] inline BatchStream<detail::OwnedUpstream<std::decay_t<Stream>>> operator|(
    Stream&& s, pipe::BatchPipe<T> p) noexcept(
        std::is_nothrow_move_constructible_v<std::decay_t<Stream>>) {
    return BatchStream<detail::OwnedUpstream<std::decay_t<Stream>>>(std::move(s), p.out_buf);
}

template <typename Stream, std::size_t MaxInflight, typename Fn>
[[nodiscard]] inline BufferedPoolStream<Stream, Fn, MaxInflight, true> operator|(
    Stream& s, pipe::BufferedOrderedPipe<MaxInflight, Fn> p) noexcept {
    return buffered_ordered<MaxInflight>(s, std::move(p.fn));
}

template <typename Stream, std::size_t MaxInflight, typename Fn,
          std::enable_if_t<!std::is_lvalue_reference_v<Stream>, int> = 0>
[[nodiscard]] inline BufferedPoolStream<detail::OwnedUpstream<std::decay_t<Stream>>, Fn, MaxInflight, true>
operator|(Stream&& s, pipe::BufferedOrderedPipe<MaxInflight, Fn> p) noexcept(
    std::is_nothrow_move_constructible_v<std::decay_t<Stream>> &&
    std::is_nothrow_move_constructible_v<Fn>) {
    return BufferedPoolStream<detail::OwnedUpstream<std::decay_t<Stream>>, Fn, MaxInflight, true>(
        std::move(s), std::move(p.fn));
}

template <typename Stream, std::size_t MaxInflight, typename Fn>
[[nodiscard]] inline BufferedPoolStream<Stream, Fn, MaxInflight, false> operator|(
    Stream& s, pipe::BufferUnorderedPipe<MaxInflight, Fn> p) noexcept {
    return buffer_unordered<MaxInflight>(s, std::move(p.fn));
}

template <typename Stream, std::size_t MaxInflight, typename Fn,
          std::enable_if_t<!std::is_lvalue_reference_v<Stream>, int> = 0>
[[nodiscard]] inline BufferedPoolStream<detail::OwnedUpstream<std::decay_t<Stream>>, Fn, MaxInflight, false>
operator|(Stream&& s, pipe::BufferUnorderedPipe<MaxInflight, Fn> p) noexcept(
    std::is_nothrow_move_constructible_v<std::decay_t<Stream>> &&
    std::is_nothrow_move_constructible_v<Fn>) {
    return BufferedPoolStream<detail::OwnedUpstream<std::decay_t<Stream>>, Fn, MaxInflight, false>(
        std::move(s), std::move(p.fn));
}

} // namespace coro_ext
} // namespace sluice

#endif // SLUICE_CORO_EXT_STREAM_OPS_HPP
