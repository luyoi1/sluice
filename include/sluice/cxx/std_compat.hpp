#ifndef SLUICE_CXX_STD_COMPAT_HPP
#define SLUICE_CXX_STD_COMPAT_HPP

// Wave 4D (v1.1.0): Opt-in modern C++20/23/26 standard library interoperability
// and hardening helpers for Sluice C++ headers.
//
// Strictly header-only, 0-ABI, zero exceptions, zero RTTI, zero heap allocations.
// Safe to include under C++17, C++20, C++23, and C++26; each capability is
// strictly gated by standard feature-test macros so GCC 13.3 and Clang 18.1
// compile cleanly with -fno-exceptions -fno-rtti -DSLUICE_CXX_FORBID_HEAP_ALLOC=1.

#include <sluice/cxx/expected.hpp>
#include <sluice/cxx/span.hpp>

#include <type_traits>
#include <utility>

#if defined(__has_include)
#  if __has_include(<version>)
#    include <version>
#  endif
#  if defined(__cpp_lib_expected) && __cpp_lib_expected >= 202202L && __has_include(<expected>)
#    include <expected>
#  endif
#  if defined(__cpp_lib_span) && __cpp_lib_span >= 202002L && __has_include(<span>)
#    include <span>
#  endif
#  if defined(__cpp_lib_ranges) && __cpp_lib_ranges >= 201911L && __has_include(<ranges>)
#    include <ranges>
#  endif
#endif

#if defined(__cpp_lib_expected) && __cpp_lib_expected >= 202202L
#  define SLUICE_CXX_HAS_STD_EXPECTED 1
#else
#  define SLUICE_CXX_HAS_STD_EXPECTED 0
#endif

#if defined(__cpp_lib_ranges) && __cpp_lib_ranges >= 201911L
#  define SLUICE_CXX_HAS_STD_RANGES 1
#else
#  define SLUICE_CXX_HAS_STD_RANGES 0
#endif

#if defined(__cpp_lib_unreachable) && __cpp_lib_unreachable >= 202202L
#  define SLUICE_CXX_HAS_STD_UNREACHABLE 1
#else
#  define SLUICE_CXX_HAS_STD_UNREACHABLE 0
#endif

#if defined(__has_cpp_attribute) && \
    (__cplusplus >= 202302L || (defined(_MSVC_LANG) && _MSVC_LANG >= 202302L))
#  if __has_cpp_attribute(assume) >= 202207L
#    define SLUICE_CXX_HAS_CPP_ASSUME 1
#  else
#    define SLUICE_CXX_HAS_CPP_ASSUME 0
#  endif
#else
#  define SLUICE_CXX_HAS_CPP_ASSUME 0
#endif

// C++23 std::unreachable() / compiler unreachable macro
#if SLUICE_CXX_HAS_STD_UNREACHABLE
#  define SLUICE_UNREACHABLE() ::std::unreachable()
#elif defined(__GNUC__) || defined(__clang__)
#  define SLUICE_UNREACHABLE() __builtin_unreachable()
#elif defined(_MSC_VER)
#  define SLUICE_UNREACHABLE() __assume(0)
#else
#  define SLUICE_UNREACHABLE() static_cast<void>(0)
#endif

// C++23 [[assume(expr)]] / compiler assumption hint (Clang 18 falls back to __builtin_assume)
#if SLUICE_CXX_HAS_CPP_ASSUME
#  define SLUICE_ASSUME(expr) [[assume(expr)]]
#elif defined(__clang__)
#  define SLUICE_ASSUME(expr) __builtin_assume(expr)
#elif defined(_MSC_VER)
#  define SLUICE_ASSUME(expr) __assume(expr)
#else
#  define SLUICE_ASSUME(expr) static_cast<void>(0)
#endif

namespace sluice {
namespace cxx {

inline constexpr bool has_std_expected    = (SLUICE_CXX_HAS_STD_EXPECTED != 0);
inline constexpr bool has_std_ranges      = (SLUICE_CXX_HAS_STD_RANGES != 0);
inline constexpr bool has_std_unreachable = (SLUICE_CXX_HAS_STD_UNREACHABLE != 0);
inline constexpr bool has_cpp_assume      = (SLUICE_CXX_HAS_CPP_ASSUME != 0);

// ============================================================================
// 1. C++23 Expected<T, E> <-> std::expected<T, E> Zero-Copy Interop
// ============================================================================

#if SLUICE_CXX_HAS_STD_EXPECTED

template <typename T, typename E>
[[nodiscard]] constexpr std::expected<T, E> to_std_expected(Expected<T, E>&& exp) noexcept(
    std::is_nothrow_move_constructible_v<T> && std::is_nothrow_move_constructible_v<E>) {
    if (exp.has_value()) {
        return std::expected<T, E>(std::in_place, std::move(*exp));
    }
    return std::expected<T, E>(std::unexpect, std::move(exp.error()));
}

template <typename T,
          typename E,
          std::enable_if_t<std::is_copy_constructible_v<T> && std::is_copy_constructible_v<E>, int> = 0>
[[nodiscard]] constexpr std::expected<T, E> to_std_expected(const Expected<T, E>& exp) noexcept(
    std::is_nothrow_copy_constructible_v<T> && std::is_nothrow_copy_constructible_v<E>) {
    if (exp.has_value()) {
        return std::expected<T, E>(std::in_place, *exp);
    }
    return std::expected<T, E>(std::unexpect, exp.error());
}

template <typename E>
[[nodiscard]] constexpr std::expected<void, E> to_std_expected(Expected<void, E>&& exp) noexcept(
    std::is_nothrow_move_constructible_v<E>) {
    if (exp.has_value()) {
        return std::expected<void, E>();
    }
    return std::expected<void, E>(std::unexpect, std::move(exp.error()));
}

template <typename E, std::enable_if_t<std::is_copy_constructible_v<E>, int> = 0>
[[nodiscard]] constexpr std::expected<void, E> to_std_expected(const Expected<void, E>& exp) noexcept(
    std::is_nothrow_copy_constructible_v<E>) {
    if (exp.has_value()) {
        return std::expected<void, E>();
    }
    return std::expected<void, E>(std::unexpect, exp.error());
}

template <typename T, typename E>
[[nodiscard]] constexpr Expected<T, E> from_std_expected(std::expected<T, E>&& exp) noexcept(
    std::is_nothrow_move_constructible_v<T> && std::is_nothrow_move_constructible_v<E>) {
    if (exp.has_value()) {
        return Expected<T, E>(in_place, std::move(*exp));
    }
    return Expected<T, E>(unexpect, std::move(exp.error()));
}

template <typename T,
          typename E,
          std::enable_if_t<std::is_copy_constructible_v<T> && std::is_copy_constructible_v<E>, int> = 0>
[[nodiscard]] constexpr Expected<T, E> from_std_expected(const std::expected<T, E>& exp) noexcept(
    std::is_nothrow_copy_constructible_v<T> && std::is_nothrow_copy_constructible_v<E>) {
    if (exp.has_value()) {
        return Expected<T, E>(in_place, *exp);
    }
    return Expected<T, E>(unexpect, exp.error());
}

template <typename E>
[[nodiscard]] constexpr Expected<void, E> from_std_expected(std::expected<void, E>&& exp) noexcept(
    std::is_nothrow_move_constructible_v<E>) {
    if (exp.has_value()) {
        return Expected<void, E>();
    }
    return Expected<void, E>(unexpect, std::move(exp.error()));
}

template <typename E, std::enable_if_t<std::is_copy_constructible_v<E>, int> = 0>
[[nodiscard]] constexpr Expected<void, E> from_std_expected(const std::expected<void, E>& exp) noexcept(
    std::is_nothrow_copy_constructible_v<E>) {
    if (exp.has_value()) {
        return Expected<void, E>();
    }
    return Expected<void, E>(unexpect, exp.error());
}

#endif // SLUICE_CXX_HAS_STD_EXPECTED

// ============================================================================
// 2. C++20/23 Span<T, Extent> <-> std::span<T, Extent> Zero-Alloc Interop
// ============================================================================

#if SLUICE_CXX_HAS_STD_SPAN

template <typename T, std::size_t Extent>
[[nodiscard]] constexpr auto to_std_span(Span<T, Extent> s) noexcept {
    if constexpr (Extent == dynamic_extent) {
        return std::span<T>(s.data(), s.size());
    } else {
        return std::span<T, Extent>(s.data(), Extent);
    }
}

template <typename T, std::size_t Extent>
[[nodiscard]] constexpr auto from_std_span(std::span<T, Extent> s) noexcept {
    if constexpr (Extent == std::dynamic_extent) {
        return Span<T>(s.data(), s.size());
    } else {
        return Span<T, Extent>(s.data(), Extent);
    }
}

#endif // SLUICE_CXX_HAS_STD_SPAN

} // namespace cxx
} // namespace sluice

// ============================================================================
// 3. C++20/23 std::ranges Opt-In for sluice::cxx::Span<T, Extent>
// ============================================================================

#if SLUICE_CXX_HAS_STD_RANGES
namespace std {
namespace ranges {

template <typename T, std::size_t Extent>
inline constexpr bool enable_borrowed_range<::sluice::cxx::Span<T, Extent>> = true;

template <typename T, std::size_t Extent>
inline constexpr bool enable_view<::sluice::cxx::Span<T, Extent>> = true;

} // namespace ranges
} // namespace std
#endif // SLUICE_CXX_HAS_STD_RANGES

#endif // SLUICE_CXX_STD_COMPAT_HPP
