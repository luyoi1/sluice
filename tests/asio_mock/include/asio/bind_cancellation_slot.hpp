#ifndef ASIO_BIND_CANCELLATION_SLOT_HPP
#define ASIO_BIND_CANCELLATION_SLOT_HPP

#include <asio/associated_allocator.hpp>
#include <asio/associated_cancellation_slot.hpp>
#include <asio/associated_executor.hpp>
#include <asio/async_result.hpp>
#include <type_traits>
#include <utility>

namespace asio {

template <typename T, typename CancellationSlot>
class cancellation_slot_binder {
public:
    using target_type = T;
    using cancellation_slot_type = CancellationSlot;

    template <typename U>
    cancellation_slot_binder(const CancellationSlot& s, U&& u)
        : slot_(s), target_(std::forward<U>(u)) {}

    cancellation_slot_binder(const cancellation_slot_binder&) = default;
    cancellation_slot_binder(cancellation_slot_binder&&) = default;
    cancellation_slot_binder& operator=(const cancellation_slot_binder&) = default;
    cancellation_slot_binder& operator=(cancellation_slot_binder&&) = default;

    target_type& get() noexcept { return target_; }
    const target_type& get() const noexcept { return target_; }
    cancellation_slot_type get_cancellation_slot() const noexcept { return slot_; }

    template <typename... Args>
    auto operator()(Args&&... args) &
        -> decltype(std::declval<T&>()(std::forward<Args>(args)...)) {
        return target_(std::forward<Args>(args)...);
    }

    template <typename... Args>
    auto operator()(Args&&... args) const &
        -> decltype(std::declval<const T&>()(std::forward<Args>(args)...)) {
        return target_(std::forward<Args>(args)...);
    }

    template <typename... Args>
    auto operator()(Args&&... args) &&
        -> decltype(std::declval<T&&>()(std::forward<Args>(args)...)) {
        return std::move(target_)(std::forward<Args>(args)...);
    }

private:
    CancellationSlot slot_;
    T target_;
};

template <typename CancellationSlot, typename T>
inline cancellation_slot_binder<std::decay_t<T>, CancellationSlot>
bind_cancellation_slot(const CancellationSlot& s, T&& t) {
    return cancellation_slot_binder<std::decay_t<T>, CancellationSlot>(s, std::forward<T>(t));
}

template <typename T, typename CancellationSlot, typename FallbackSlot>
struct associated_cancellation_slot<cancellation_slot_binder<T, CancellationSlot>, FallbackSlot> {
    using type = CancellationSlot;
    static type get(const cancellation_slot_binder<T, CancellationSlot>& b,
                    const FallbackSlot& = FallbackSlot()) noexcept {
        return b.get_cancellation_slot();
    }
};

template <typename T, typename CancellationSlot, typename Executor>
struct associated_executor<cancellation_slot_binder<T, CancellationSlot>, Executor> {
    using type = associated_executor_t<T, Executor>;
    static type get(const cancellation_slot_binder<T, CancellationSlot>& b, const Executor& ex = Executor()) noexcept {
        return get_associated_executor(b.get(), ex);
    }
};

template <typename T, typename CancellationSlot, typename Allocator>
struct associated_allocator<cancellation_slot_binder<T, CancellationSlot>, Allocator> {
    using type = associated_allocator_t<T, Allocator>;
    static type get(const cancellation_slot_binder<T, CancellationSlot>& b, const Allocator& a = Allocator()) noexcept {
        return get_associated_allocator(b.get(), a);
    }
};

template <typename T, typename CancellationSlot, typename... Signatures>
class async_result<cancellation_slot_binder<T, CancellationSlot>, Signatures...> {
public:
    template <typename Initiation>
    struct init_wrapper {
        CancellationSlot slot;
        Initiation init;

        template <typename Handler, typename... Args>
        void operator()(Handler&& h, Args&&... args) && {
            std::move(init)(
                cancellation_slot_binder<std::decay_t<Handler>, CancellationSlot>(slot, std::forward<Handler>(h)),
                std::forward<Args>(args)...);
        }

        template <typename Handler, typename... Args>
        void operator()(Handler&& h, Args&&... args) const & {
            init(
                cancellation_slot_binder<std::decay_t<Handler>, CancellationSlot>(slot, std::forward<Handler>(h)),
                std::forward<Args>(args)...);
        }
    };

    template <typename Initiation, typename RawToken, typename... Args>
    static auto initiate(Initiation&& initiation, RawToken&& token, Args&&... args)
        -> decltype(async_result<std::decay_t<T>, Signatures...>::initiate(
            init_wrapper<std::decay_t<Initiation>>{token.get_cancellation_slot(), std::forward<Initiation>(initiation)},
            std::forward<RawToken>(token).get(),
            std::forward<Args>(args)...)) {
        return async_result<std::decay_t<T>, Signatures...>::initiate(
            init_wrapper<std::decay_t<Initiation>>{token.get_cancellation_slot(), std::forward<Initiation>(initiation)},
            std::forward<RawToken>(token).get(),
            std::forward<Args>(args)...);
    }
};

} // namespace asio

#endif // ASIO_BIND_CANCELLATION_SLOT_HPP
