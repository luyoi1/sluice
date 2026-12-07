#ifndef ASIO_BIND_ALLOCATOR_HPP
#define ASIO_BIND_ALLOCATOR_HPP

#include <asio/associated_allocator.hpp>
#include <asio/associated_cancellation_slot.hpp>
#include <asio/associated_executor.hpp>
#include <asio/async_result.hpp>
#include <type_traits>
#include <utility>

namespace asio {

template <typename T, typename Allocator>
class allocator_binder {
public:
    using target_type = T;
    using allocator_type = Allocator;

    template <typename U>
    allocator_binder(const Allocator& a, U&& u)
        : alloc_(a), target_(std::forward<U>(u)) {}

    allocator_binder(const allocator_binder&) = default;
    allocator_binder(allocator_binder&&) = default;
    allocator_binder& operator=(const allocator_binder&) = default;
    allocator_binder& operator=(allocator_binder&&) = default;

    target_type& get() noexcept { return target_; }
    const target_type& get() const noexcept { return target_; }
    allocator_type get_allocator() const noexcept { return alloc_; }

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
    Allocator alloc_;
    T target_;
};

template <typename Allocator, typename T>
inline allocator_binder<std::decay_t<T>, Allocator> bind_allocator(const Allocator& a, T&& t) {
    return allocator_binder<std::decay_t<T>, Allocator>(a, std::forward<T>(t));
}

template <typename T, typename Allocator, typename FallbackAllocator>
struct associated_allocator<allocator_binder<T, Allocator>, FallbackAllocator> {
    using type = Allocator;
    static type get(const allocator_binder<T, Allocator>& b, const FallbackAllocator& = FallbackAllocator()) noexcept {
        return b.get_allocator();
    }
};

template <typename T, typename Allocator, typename Executor>
struct associated_executor<allocator_binder<T, Allocator>, Executor> {
    using type = associated_executor_t<T, Executor>;
    static type get(const allocator_binder<T, Allocator>& b, const Executor& ex = Executor()) noexcept {
        return get_associated_executor(b.get(), ex);
    }
};

template <typename T, typename Allocator, typename CancellationSlot>
struct associated_cancellation_slot<allocator_binder<T, Allocator>, CancellationSlot> {
    using type = associated_cancellation_slot_t<T, CancellationSlot>;
    static type get(const allocator_binder<T, Allocator>& b, const CancellationSlot& s = CancellationSlot()) noexcept {
        return get_associated_cancellation_slot(b.get(), s);
    }
};

template <typename T, typename Allocator, typename... Signatures>
class async_result<allocator_binder<T, Allocator>, Signatures...> {
public:
    template <typename Initiation>
    struct init_wrapper {
        Allocator alloc;
        Initiation init;

        template <typename Handler, typename... Args>
        void operator()(Handler&& h, Args&&... args) && {
            std::move(init)(
                allocator_binder<std::decay_t<Handler>, Allocator>(alloc, std::forward<Handler>(h)),
                std::forward<Args>(args)...);
        }

        template <typename Handler, typename... Args>
        void operator()(Handler&& h, Args&&... args) const & {
            init(
                allocator_binder<std::decay_t<Handler>, Allocator>(alloc, std::forward<Handler>(h)),
                std::forward<Args>(args)...);
        }
    };

    template <typename Initiation, typename RawToken, typename... Args>
    static auto initiate(Initiation&& initiation, RawToken&& token, Args&&... args)
        -> decltype(async_result<std::decay_t<T>, Signatures...>::initiate(
            init_wrapper<std::decay_t<Initiation>>{token.get_allocator(), std::forward<Initiation>(initiation)},
            std::move(token.get()),
            std::forward<Args>(args)...)) {
        return async_result<std::decay_t<T>, Signatures...>::initiate(
            init_wrapper<std::decay_t<Initiation>>{token.get_allocator(), std::forward<Initiation>(initiation)},
            std::move(token.get()),
            std::forward<Args>(args)...);
    }
};

} // namespace asio

#endif // ASIO_BIND_ALLOCATOR_HPP
