#ifndef ASIO_EXECUTION_HPP
#define ASIO_EXECUTION_HPP

#include <asio/execution_context.hpp>
#include <asio/prefer.hpp>
#include <asio/query.hpp>
#include <asio/require.hpp>
#include <cstddef>
#include <memory>
#include <type_traits>
#include <utility>

namespace asio {
namespace execution {

struct context_t {
    static constexpr bool is_requirable = false;
    static constexpr bool is_preferable = false;
    using polymorphic_query_result_type = execution_context&;
};
inline constexpr context_t context{};

struct blocking_t {
    struct possibly_t {
        static constexpr bool is_requirable = true;
        static constexpr bool is_preferable = true;
        using polymorphic_query_result_type = blocking_t;
    };
    struct always_t {
        static constexpr bool is_requirable = true;
        static constexpr bool is_preferable = true;
        using polymorphic_query_result_type = blocking_t;
    };
    struct never_t {
        static constexpr bool is_requirable = true;
        static constexpr bool is_preferable = true;
        using polymorphic_query_result_type = blocking_t;
    };

    static constexpr possibly_t possibly{};
    static constexpr always_t always{};
    static constexpr never_t never{};

    constexpr blocking_t() noexcept : value_(0) {}
    constexpr blocking_t(possibly_t) noexcept : value_(0) {}
    constexpr blocking_t(always_t) noexcept : value_(1) {}
    constexpr blocking_t(never_t) noexcept : value_(2) {}

    friend constexpr bool operator==(blocking_t a, blocking_t b) noexcept { return a.value_ == b.value_; }
    friend constexpr bool operator!=(blocking_t a, blocking_t b) noexcept { return a.value_ != b.value_; }

private:
    int value_;
};
inline constexpr blocking_t blocking{};

struct relationship_t {
    struct fork_t {
        static constexpr bool is_requirable = true;
        static constexpr bool is_preferable = true;
        using polymorphic_query_result_type = relationship_t;
    };
    struct continuation_t {
        static constexpr bool is_requirable = true;
        static constexpr bool is_preferable = true;
        using polymorphic_query_result_type = relationship_t;
    };

    static constexpr fork_t fork{};
    static constexpr continuation_t continuation{};

    constexpr relationship_t() noexcept : value_(0) {}
    constexpr relationship_t(fork_t) noexcept : value_(0) {}
    constexpr relationship_t(continuation_t) noexcept : value_(1) {}

    friend constexpr bool operator==(relationship_t a, relationship_t b) noexcept { return a.value_ == b.value_; }
    friend constexpr bool operator!=(relationship_t a, relationship_t b) noexcept { return a.value_ != b.value_; }

private:
    int value_;
};
inline constexpr relationship_t relationship{};

struct outstanding_work_t {
    struct untracked_t {
        static constexpr bool is_requirable = true;
        static constexpr bool is_preferable = true;
        using polymorphic_query_result_type = outstanding_work_t;
    };
    struct tracked_t {
        static constexpr bool is_requirable = true;
        static constexpr bool is_preferable = true;
        using polymorphic_query_result_type = outstanding_work_t;
    };

    static constexpr untracked_t untracked{};
    static constexpr tracked_t tracked{};

    constexpr outstanding_work_t() noexcept : value_(0) {}
    constexpr outstanding_work_t(untracked_t) noexcept : value_(0) {}
    constexpr outstanding_work_t(tracked_t) noexcept : value_(1) {}

    friend constexpr bool operator==(outstanding_work_t a, outstanding_work_t b) noexcept { return a.value_ == b.value_; }
    friend constexpr bool operator!=(outstanding_work_t a, outstanding_work_t b) noexcept { return a.value_ != b.value_; }

private:
    int value_;
};
inline constexpr outstanding_work_t outstanding_work{};

struct mapping_t {
    struct thread_t {
        static constexpr bool is_requirable = true;
        static constexpr bool is_preferable = true;
        using polymorphic_query_result_type = mapping_t;
    };
    struct new_thread_t {
        static constexpr bool is_requirable = true;
        static constexpr bool is_preferable = true;
        using polymorphic_query_result_type = mapping_t;
    };
    struct other_t {
        static constexpr bool is_requirable = true;
        static constexpr bool is_preferable = true;
        using polymorphic_query_result_type = mapping_t;
    };

    static constexpr thread_t thread{};
    static constexpr new_thread_t new_thread{};
    static constexpr other_t other{};

    constexpr mapping_t() noexcept : value_(0) {}
    constexpr mapping_t(thread_t) noexcept : value_(0) {}
    constexpr mapping_t(new_thread_t) noexcept : value_(1) {}
    constexpr mapping_t(other_t) noexcept : value_(2) {}

    friend constexpr bool operator==(mapping_t a, mapping_t b) noexcept { return a.value_ == b.value_; }
    friend constexpr bool operator!=(mapping_t a, mapping_t b) noexcept { return a.value_ != b.value_; }

private:
    int value_;
};
inline constexpr mapping_t mapping{};

struct inline_exception_handling_t {
    struct propagate_t {
        static constexpr bool is_requirable = true;
        static constexpr bool is_preferable = true;
        using polymorphic_query_result_type = inline_exception_handling_t;
    };
    struct terminate_t {
        static constexpr bool is_requirable = true;
        static constexpr bool is_preferable = true;
        using polymorphic_query_result_type = inline_exception_handling_t;
    };

    static constexpr propagate_t propagate{};
    static constexpr terminate_t terminate{};

    constexpr inline_exception_handling_t() noexcept : value_(0) {}
    constexpr inline_exception_handling_t(propagate_t) noexcept : value_(0) {}
    constexpr inline_exception_handling_t(terminate_t) noexcept : value_(1) {}

    friend constexpr bool operator==(inline_exception_handling_t a, inline_exception_handling_t b) noexcept {
        return a.value_ == b.value_;
    }
    friend constexpr bool operator!=(inline_exception_handling_t a, inline_exception_handling_t b) noexcept {
        return a.value_ != b.value_;
    }

private:
    int value_;
};
inline constexpr inline_exception_handling_t inline_exception_handling{};

template <typename ProtoAllocator>
struct allocator_t {
    static constexpr bool is_requirable = true;
    static constexpr bool is_preferable = true;

    constexpr explicit allocator_t(const ProtoAllocator& a) noexcept : value_(a) {}
    constexpr ProtoAllocator value() const noexcept { return value_; }

private:
    ProtoAllocator value_;
};

template <>
struct allocator_t<void> {
    static constexpr bool is_requirable = true;
    static constexpr bool is_preferable = true;

    constexpr allocator_t() noexcept = default;

    template <typename ProtoAllocator>
    constexpr allocator_t<ProtoAllocator> operator()(const ProtoAllocator& a) const noexcept {
        return allocator_t<ProtoAllocator>(a);
    }
};

inline constexpr allocator_t<void> allocator{};

struct occupancy_t {
    static constexpr bool is_requirable = false;
    static constexpr bool is_preferable = false;
    using polymorphic_query_result_type = std::size_t;
};
inline constexpr occupancy_t occupancy{};

template <typename Property>
struct prefer_only {
    using inner_property_type = Property;
};

template <typename... SupportableProperties>
class any_executor;

namespace detail {
template <typename T, typename = void>
struct has_execute : std::false_type {};
template <typename T>
struct has_execute<T, std::void_t<decltype(std::declval<const T&>().execute(std::declval<void (*)()>()))>>
    : std::true_type {};
} // namespace detail

template <typename T>
struct is_executor : std::bool_constant<
    std::is_nothrow_copy_constructible_v<T> &&
    std::is_nothrow_destructible_v<T> &&
    detail::has_execute<T>::value> {};

template <typename T>
inline constexpr bool is_executor_v = is_executor<T>::value;

} // namespace execution

template <typename T>
struct is_executor : execution::is_executor<T> {};

template <typename T>
inline constexpr bool is_executor_v = is_executor<T>::value;

} // namespace asio

#endif // ASIO_EXECUTION_HPP
