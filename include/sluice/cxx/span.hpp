#ifndef SLUICE_CXX_SPAN_HPP
#define SLUICE_CXX_SPAN_HPP

#include <array>
#include <cassert>
#include <cstddef>
#include <cstdint>
#include <iterator>
#include <type_traits>

#if defined(__cplusplus) && (__cplusplus >= 202002L || (defined(_MSVC_LANG) && _MSVC_LANG >= 202002L))
#  if defined(__has_include)
#    if __has_include(<span>)
#      include <span>
#    endif
#  endif
#endif

#if defined(__cpp_lib_span) && __cpp_lib_span >= 202002L
#  define SLUICE_CXX_HAS_STD_SPAN 1
#else
#  define SLUICE_CXX_HAS_STD_SPAN 0
#endif

namespace sluice {
namespace cxx {

inline constexpr std::size_t dynamic_extent = static_cast<std::size_t>(-1);

template <typename T, std::size_t Extent = dynamic_extent>
class Span;

namespace detail {

template <typename T, std::size_t Extent>
struct span_storage {
    constexpr span_storage() noexcept = default;
    constexpr span_storage(T* p, std::size_t) noexcept : data_(p) {}

    [[nodiscard]] constexpr std::size_t size() const noexcept { return Extent; }

    T* data_ = nullptr;
};

template <typename T>
struct span_storage<T, dynamic_extent> {
    constexpr span_storage() noexcept = default;
    constexpr span_storage(T* p, std::size_t n) noexcept : data_(p), size_(n) {}

    [[nodiscard]] constexpr std::size_t size() const noexcept { return size_; }

    T* data_ = nullptr;
    std::size_t size_ = 0u;
};

template <typename From, typename To>
struct is_qualification_convertible
    : std::is_convertible<From (*)[], To (*)[]> {};

template <typename T>
struct is_cxx_span : std::false_type {};

template <typename T, std::size_t E>
struct is_cxx_span<Span<T, E>> : std::true_type {};

template <typename T>
struct is_std_array : std::false_type {};

template <typename T, std::size_t N>
struct is_std_array<std::array<T, N>> : std::true_type {};

#if SLUICE_CXX_HAS_STD_SPAN
template <typename T>
struct is_std_span_type : std::false_type {};

template <typename T, std::size_t E>
struct is_std_span_type<std::span<T, E>> : std::true_type {};
#else
template <typename T>
struct is_std_span_type : std::false_type {};
#endif

template <typename Container, typename ElementType, typename = void>
struct is_contiguous_range_for : std::false_type {};

template <typename Container, typename ElementType>
struct is_contiguous_range_for<
    Container,
    ElementType,
    std::void_t<
        decltype(std::declval<Container>().data()),
        decltype(std::declval<Container>().size())>>
    : std::bool_constant<
          std::is_pointer_v<decltype(std::declval<Container>().data())> &&
          std::is_convertible_v<decltype(std::declval<Container>().size()), std::size_t> &&
          is_qualification_convertible<
              std::remove_pointer_t<decltype(std::declval<Container>().data())>,
              ElementType>::value> {};

} // namespace detail

/**
 * Lightweight non-owning view over contiguous memory (C++17 core + C++20 std::span interop).
 */
template <typename T, std::size_t Extent>
class Span {
public:
    using element_type = T;
    using value_type = std::remove_cv_t<T>;
    using size_type = std::size_t;
    using difference_type = std::ptrdiff_t;
    using pointer = T*;
    using const_pointer = const T*;
    using reference = T&;
    using const_reference = const T&;
    using iterator = pointer;
    using const_iterator = const_pointer;
    using reverse_iterator = std::reverse_iterator<iterator>;
    using const_reverse_iterator = std::reverse_iterator<const_iterator>;

    static constexpr std::size_t extent = Extent;

    template <std::size_t E = Extent,
              std::enable_if_t<E == dynamic_extent || E == 0u, int> = 0>
    constexpr Span() noexcept {}

    template <typename U,
              std::size_t E = Extent,
              std::enable_if_t<
                  E == dynamic_extent &&
                  detail::is_qualification_convertible<U, T>::value,
                  int> = 0>
    constexpr Span(U* ptr, size_type count) noexcept : storage_(ptr, count) {}

    template <std::size_t E = Extent,
              std::enable_if_t<E == dynamic_extent, int> = 0>
    constexpr Span(std::nullptr_t, size_type count) noexcept : storage_(nullptr, count) {
        assert(count == 0u && "Span(nullptr, count) requires count == 0");
    }

    template <typename U,
              std::size_t E = Extent,
              std::enable_if_t<
                  E != dynamic_extent &&
                  detail::is_qualification_convertible<U, T>::value,
                  int> = 0>
    constexpr explicit Span(U* ptr, size_type count) noexcept : storage_(ptr, count) {
        assert(count == Extent && "Span<T, Extent> size mismatch");
    }

    template <std::size_t E = Extent,
              std::enable_if_t<E != dynamic_extent, int> = 0>
    constexpr explicit Span(std::nullptr_t, size_type count) noexcept : storage_(nullptr, count) {
        assert(count == 0u && Extent == 0u && "Span<T, Extent>(nullptr, count) requires 0 size");
    }

    template <typename First,
              typename End,
              std::size_t E = Extent,
              std::enable_if_t<
                  E == dynamic_extent &&
                  detail::is_qualification_convertible<First, T>::value &&
                  std::is_pointer_v<std::decay_t<End>> &&
                  detail::is_qualification_convertible<
                      std::remove_pointer_t<std::decay_t<End>>,
                      T>::value,
                  int> = 0>
    constexpr Span(First* first, End last) noexcept
        : storage_(first, static_cast<size_type>(static_cast<pointer>(last) - static_cast<pointer>(first))) {
        assert(static_cast<pointer>(last) >= static_cast<pointer>(first) && "Span invalid pointer range");
    }

    template <typename First,
              typename End,
              std::size_t E = Extent,
              std::enable_if_t<
                  E != dynamic_extent &&
                  detail::is_qualification_convertible<First, T>::value &&
                  std::is_pointer_v<std::decay_t<End>> &&
                  detail::is_qualification_convertible<
                      std::remove_pointer_t<std::decay_t<End>>,
                      T>::value,
                  int> = 0>
    constexpr explicit Span(First* first, End last) noexcept
        : storage_(first, Extent) {
        (void)last;
        assert(static_cast<pointer>(last) >= static_cast<pointer>(first) &&
               static_cast<size_type>(static_cast<pointer>(last) - static_cast<pointer>(first)) == Extent &&
               "Span<T, Extent> range size mismatch");
    }

    template <typename U,
              std::size_t N,
              std::enable_if_t<
                  (Extent == dynamic_extent || Extent == N) &&
                  detail::is_qualification_convertible<U, T>::value,
                  int> = 0>
    constexpr Span(U (&arr)[N]) noexcept : storage_(arr, N) {}

    template <typename U,
              std::size_t N,
              std::enable_if_t<
                  (Extent == dynamic_extent || Extent == N) &&
                  detail::is_qualification_convertible<U, T>::value,
                  int> = 0>
    constexpr Span(std::array<U, N>& arr) noexcept : storage_(arr.data(), N) {}

    template <typename U,
              std::size_t N,
              std::enable_if_t<
                  (Extent == dynamic_extent || Extent == N) &&
                  detail::is_qualification_convertible<const U, T>::value,
                  int> = 0>
    constexpr Span(const std::array<U, N>& arr) noexcept : storage_(arr.data(), N) {}

    template <typename U, std::size_t N>
    Span(std::array<U, N>&&) = delete;

    template <typename U, std::size_t N>
    Span(const std::array<U, N>&&) = delete;

    template <typename Container,
              std::size_t E = Extent,
              std::enable_if_t<
                  E == dynamic_extent &&
                  !detail::is_cxx_span<std::decay_t<Container>>::value &&
                  !detail::is_std_array<std::decay_t<Container>>::value &&
                  !detail::is_std_span_type<std::decay_t<Container>>::value &&
                  !std::is_array_v<std::remove_reference_t<Container>> &&
                  detail::is_contiguous_range_for<Container&, T>::value,
                  int> = 0>
    constexpr Span(Container& cont) noexcept(noexcept(cont.data()) && noexcept(cont.size()))
        : storage_(cont.data(), static_cast<size_type>(cont.size())) {}

    template <typename Container,
              std::size_t E = Extent,
              std::enable_if_t<
                  E != dynamic_extent &&
                  !detail::is_cxx_span<std::decay_t<Container>>::value &&
                  !detail::is_std_array<std::decay_t<Container>>::value &&
                  !detail::is_std_span_type<std::decay_t<Container>>::value &&
                  !std::is_array_v<std::remove_reference_t<Container>> &&
                  detail::is_contiguous_range_for<Container&, T>::value,
                  int> = 0>
    constexpr explicit Span(Container& cont) noexcept(noexcept(cont.data()) && noexcept(cont.size()))
        : storage_(cont.data(), Extent) {
        assert(static_cast<size_type>(cont.size()) == Extent && "Span<T, Extent> container size mismatch");
    }

    template <typename U,
              std::size_t OtherExtent,
              std::enable_if_t<
                  (Extent == dynamic_extent || OtherExtent == Extent) &&
                  detail::is_qualification_convertible<U, T>::value,
                  int> = 0>
    constexpr Span(const Span<U, OtherExtent>& other) noexcept
        : storage_(other.data(), other.size()) {}

    template <typename U,
              std::size_t OtherExtent,
              std::enable_if_t<
                  Extent != dynamic_extent && OtherExtent == dynamic_extent &&
                  detail::is_qualification_convertible<U, T>::value,
                  int> = 0>
    constexpr explicit Span(const Span<U, OtherExtent>& other) noexcept
        : storage_(other.data(), Extent) {
        assert(other.size() == Extent && "Span<T, Extent> dynamic conversion size mismatch");
    }

#if SLUICE_CXX_HAS_STD_SPAN
    template <typename U,
              std::size_t OtherExtent,
              std::enable_if_t<
                  (Extent == dynamic_extent || OtherExtent == Extent) &&
                  detail::is_qualification_convertible<U, T>::value,
                  int> = 0>
    constexpr Span(std::span<U, OtherExtent> other) noexcept
        : storage_(other.data(), other.size()) {}

    template <typename U,
              std::size_t OtherExtent,
              std::enable_if_t<
                  Extent != dynamic_extent && OtherExtent == dynamic_extent &&
                  detail::is_qualification_convertible<U, T>::value,
                  int> = 0>
    constexpr explicit Span(std::span<U, OtherExtent> other) noexcept
        : storage_(other.data(), Extent) {
        assert(other.size() == Extent && "Span<T, Extent> std::span conversion size mismatch");
    }

    [[nodiscard]] constexpr operator std::span<T, Extent>() const noexcept {
        return std::span<T, Extent>(data(), size());
    }
#endif

    constexpr Span(const Span&) noexcept = default;
    constexpr Span& operator=(const Span&) noexcept = default;

    [[nodiscard]] constexpr pointer data() const noexcept { return storage_.data_; }
    [[nodiscard]] constexpr size_type size() const noexcept { return storage_.size(); }
    [[nodiscard]] constexpr size_type size_bytes() const noexcept { return size() * sizeof(T); }
    [[nodiscard]] constexpr bool empty() const noexcept { return size() == 0u; }

    [[nodiscard]] constexpr reference front() const noexcept {
        assert(!empty() && "Span::front() on empty Span");
        return data()[0];
    }

    [[nodiscard]] constexpr reference back() const noexcept {
        assert(!empty() && "Span::back() on empty Span");
        return data()[size() - 1u];
    }

    [[nodiscard]] constexpr reference operator[](size_type idx) const noexcept {
        assert(idx < size() && "Span::operator[] index out of bounds");
        return data()[idx];
    }

    [[nodiscard]] constexpr iterator begin() const noexcept { return data(); }
    [[nodiscard]] constexpr iterator end() const noexcept { return data() + size(); }
    [[nodiscard]] constexpr const_iterator cbegin() const noexcept { return data(); }
    [[nodiscard]] constexpr const_iterator cend() const noexcept { return data() + size(); }
    [[nodiscard]] constexpr reverse_iterator rbegin() const noexcept { return reverse_iterator(end()); }
    [[nodiscard]] constexpr reverse_iterator rend() const noexcept { return reverse_iterator(begin()); }
    [[nodiscard]] constexpr const_reverse_iterator crbegin() const noexcept { return const_reverse_iterator(cend()); }
    [[nodiscard]] constexpr const_reverse_iterator crend() const noexcept { return const_reverse_iterator(cbegin()); }

    [[nodiscard]] constexpr Span<const T, Extent> as_const() const noexcept {
        return Span<const T, Extent>(*this);
    }

    [[nodiscard]] constexpr pointer try_at(size_type idx) const noexcept {
        return (idx < size()) ? (data() + idx) : nullptr;
    }

    [[nodiscard]] constexpr Span<T, dynamic_extent> clamped_first(size_type count) const noexcept {
        const size_type n = (count < size()) ? count : size();
        if (n == 0u) {
            return Span<T, dynamic_extent>{};
        }
        return Span<T, dynamic_extent>(data(), n);
    }

    [[nodiscard]] constexpr Span<T, dynamic_extent> clamped_last(size_type count) const noexcept {
        const size_type n = (count < size()) ? count : size();
        if (n == 0u) {
            return Span<T, dynamic_extent>{};
        }
        return Span<T, dynamic_extent>(data() + (size() - n), n);
    }

    [[nodiscard]] constexpr Span<T, dynamic_extent> clamped_subspan(
        size_type offset, size_type count = dynamic_extent) const noexcept {
        if (offset >= size()) {
            return Span<T, dynamic_extent>{};
        }
        const size_type avail = size() - offset;
        const size_type n = (count == dynamic_extent || count > avail) ? avail : count;
        if (n == 0u) {
            return Span<T, dynamic_extent>{};
        }
        return Span<T, dynamic_extent>(data() + offset, n);
    }

    template <std::size_t Count>
    [[nodiscard]] constexpr Span<T, Count> first() const noexcept {
        static_assert(Extent == dynamic_extent || Count <= Extent, "Span::first<Count> out of bounds");
        assert(Count <= size() && "Span::first<Count> out of bounds");
        return Span<T, Count>(data(), Count);
    }

    [[nodiscard]] constexpr Span<T, dynamic_extent> first(size_type count) const noexcept {
        assert(count <= size() && "Span::first(count) out of bounds");
        return Span<T, dynamic_extent>(data(), count);
    }

    template <std::size_t Count>
    [[nodiscard]] constexpr Span<T, Count> last() const noexcept {
        static_assert(Extent == dynamic_extent || Count <= Extent, "Span::last<Count> out of bounds");
        assert(Count <= size() && "Span::last<Count> out of bounds");
        return Span<T, Count>(data() + (size() - Count), Count);
    }

    [[nodiscard]] constexpr Span<T, dynamic_extent> last(size_type count) const noexcept {
        assert(count <= size() && "Span::last(count) out of bounds");
        return Span<T, dynamic_extent>(data() + (size() - count), count);
    }

    template <std::size_t Offset, std::size_t Count = dynamic_extent>
    [[nodiscard]] constexpr auto subspan() const noexcept {
        static_assert(Extent == dynamic_extent || Offset <= Extent, "Span::subspan offset out of bounds");
        static_assert(
            Extent == dynamic_extent || Count == dynamic_extent || Count <= Extent - Offset,
            "Span::subspan count out of bounds");
        assert(Offset <= size() && "Span::subspan offset out of bounds");
        assert((Count == dynamic_extent || Count <= size() - Offset) &&
               "Span::subspan count out of bounds");
        constexpr std::size_t NewExtent =
            (Count != dynamic_extent)
                ? Count
                : (Extent != dynamic_extent ? (Extent - Offset) : dynamic_extent);
        const size_type new_count = (Count != dynamic_extent) ? Count : (size() - Offset);
        return Span<T, NewExtent>(data() + Offset, new_count);
    }

    [[nodiscard]] constexpr Span<T, dynamic_extent> subspan(
        size_type offset, size_type count = dynamic_extent) const noexcept {
        assert(offset <= size() && "Span::subspan offset out of bounds");
        const size_type avail = size() - offset;
        assert((count == dynamic_extent || count <= avail) && "Span::subspan count out of bounds");
        const size_type new_count = (count == dynamic_extent) ? avail : count;
        return Span<T, dynamic_extent>(data() + offset, new_count);
    }

private:
    detail::span_storage<T, Extent> storage_{};
};

template <typename T, std::size_t N>
Span(T (&)[N]) -> Span<T, N>;

template <typename T, std::size_t N>
Span(std::array<T, N>&) -> Span<T, N>;

template <typename T, std::size_t N>
Span(const std::array<T, N>&) -> Span<const T, N>;

template <typename T>
Span(T*, std::size_t) -> Span<T>;

template <typename T,
          typename End,
          std::enable_if_t<std::is_pointer_v<std::decay_t<End>>, int> = 0>
Span(T*, End) -> Span<T>;

template <typename Container,
          typename Ptr = decltype(std::declval<Container&>().data()),
          std::enable_if_t<
              !detail::is_cxx_span<std::decay_t<Container>>::value &&
              !detail::is_std_array<std::decay_t<Container>>::value &&
              !detail::is_std_span_type<std::decay_t<Container>>::value &&
              !std::is_array_v<std::remove_reference_t<Container>> &&
              std::is_pointer_v<Ptr>,
              int> = 0>
Span(Container&) -> Span<std::remove_pointer_t<Ptr>>;

#if SLUICE_CXX_HAS_STD_SPAN
template <typename T, std::size_t E>
Span(std::span<T, E>) -> Span<T, E>;
#endif

using ByteSpan = Span<std::byte>;
using ConstByteSpan = Span<const std::byte>;

template <typename T, std::size_t Extent>
[[nodiscard]] Span<const std::byte,
                   (Extent == dynamic_extent ? dynamic_extent : Extent * sizeof(T))>
as_bytes(Span<T, Extent> s) noexcept {
    constexpr std::size_t NewExtent =
        (Extent == dynamic_extent) ? dynamic_extent : (Extent * sizeof(T));
    return Span<const std::byte, NewExtent>(
        reinterpret_cast<const std::byte*>(s.data()), s.size_bytes());
}

template <typename T,
          std::size_t Extent,
          std::enable_if_t<!std::is_const_v<T>, int> = 0>
[[nodiscard]] Span<std::byte,
                   (Extent == dynamic_extent ? dynamic_extent : Extent * sizeof(T))>
as_writable_bytes(Span<T, Extent> s) noexcept {
    constexpr std::size_t NewExtent =
        (Extent == dynamic_extent) ? dynamic_extent : (Extent * sizeof(T));
    return Span<std::byte, NewExtent>(
        reinterpret_cast<std::byte*>(s.data()), s.size_bytes());
}

} // namespace cxx
} // namespace sluice

#endif // SLUICE_CXX_SPAN_HPP
