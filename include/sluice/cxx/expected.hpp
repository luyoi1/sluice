#ifndef SLUICE_CXX_EXPECTED_HPP
#define SLUICE_CXX_EXPECTED_HPP

#include <sluice/cxx/error.hpp>

#include <cassert>
#include <memory>
#include <new>
#include <type_traits>
#include <utility>

namespace sluice {
namespace cxx {

struct in_place_t {
    explicit in_place_t() = default;
};

inline constexpr in_place_t in_place{};

struct unexpect_t {
    explicit unexpect_t() = default;
};

inline constexpr unexpect_t unexpect{};

template <typename E>
class Unexpected {
public:
    static_assert(!std::is_same_v<E, void>, "Unexpected<void> is ill-formed");
    static_assert(!std::is_reference_v<E>, "Unexpected<E&> is ill-formed");

    constexpr Unexpected(const Unexpected&) = default;
    constexpr Unexpected(Unexpected&&) = default;
    constexpr Unexpected& operator=(const Unexpected&) = default;
    constexpr Unexpected& operator=(Unexpected&&) = default;

    template <typename Err = E,
              std::enable_if_t<
                  !std::is_same_v<std::decay_t<Err>, Unexpected> &&
                  !std::is_same_v<std::decay_t<Err>, in_place_t> &&
                  std::is_constructible_v<E, Err&&>,
                  int> = 0>
    constexpr explicit Unexpected(Err&& e) noexcept(std::is_nothrow_constructible_v<E, Err&&>)
        : err_(std::forward<Err>(e)) {}

    template <typename... Args,
              std::enable_if_t<std::is_constructible_v<E, Args&&...>, int> = 0>
    constexpr explicit Unexpected(in_place_t, Args&&... args) noexcept(
        std::is_nothrow_constructible_v<E, Args&&...>)
        : err_(std::forward<Args>(args)...) {}

    [[nodiscard]] constexpr const E& error() const& noexcept { return err_; }
    [[nodiscard]] constexpr E& error() & noexcept { return err_; }
    [[nodiscard]] constexpr E&& error() && noexcept { return std::move(err_); }
    [[nodiscard]] constexpr const E&& error() const&& noexcept { return std::move(err_); }

private:
    E err_;
};

template <typename E1, typename E2>
[[nodiscard]] constexpr bool operator==(const Unexpected<E1>& lhs, const Unexpected<E2>& rhs) noexcept(
    noexcept(static_cast<bool>(lhs.error() == rhs.error()))) {
    return static_cast<bool>(lhs.error() == rhs.error());
}

template <typename E1, typename E2>
[[nodiscard]] constexpr bool operator!=(const Unexpected<E1>& lhs, const Unexpected<E2>& rhs) noexcept(
    noexcept(lhs == rhs)) {
    return !(lhs == rhs);
}

template <typename E>
[[nodiscard]] constexpr Unexpected<std::decay_t<E>> unexpected(E&& e) noexcept(
    std::is_nothrow_constructible_v<std::decay_t<E>, E&&>) {
    return Unexpected<std::decay_t<E>>(std::forward<E>(e));
}

namespace detail {

template <typename T>
struct member_ptr_class;

template <typename M, typename C>
struct member_ptr_class<M C::*> {
    using type = C;
};

template <typename T, typename = void>
struct is_dereferenceable : std::false_type {};

template <typename T>
struct is_dereferenceable<T, std::void_t<decltype(*std::declval<T>())>> : std::true_type {};

template <typename Fn, typename... Args>
constexpr decltype(auto) invoke_monadic(Fn&& fn, Args&&... args) noexcept(
    std::is_nothrow_invocable_v<Fn, Args...>) {
    if constexpr (std::is_member_function_pointer_v<std::decay_t<Fn>>) {
        static_assert(sizeof...(Args) >= 1u, "Member function pointer requires receiver argument");
        return [](auto pmf, auto&& obj, auto&&... rest) constexpr noexcept(
                   std::is_nothrow_invocable_v<Fn, Args...>) -> decltype(auto) {
            using ClassT = typename member_ptr_class<std::decay_t<Fn>>::type;
            using ObjD = std::decay_t<decltype(obj)>;
            if constexpr (std::is_base_of_v<ClassT, ObjD>) {
                return (std::forward<decltype(obj)>(obj).*pmf)(
                    std::forward<decltype(rest)>(rest)...);
            } else if constexpr (is_dereferenceable<decltype(obj)>::value) {
                return ((*std::forward<decltype(obj)>(obj)).*pmf)(
                    std::forward<decltype(rest)>(rest)...);
            } else {
                return (std::forward<decltype(obj)>(obj).get().*pmf)(
                    std::forward<decltype(rest)>(rest)...);
            }
        }(fn, std::forward<Args>(args)...);
    } else if constexpr (std::is_member_object_pointer_v<std::decay_t<Fn>>) {
        static_assert(sizeof...(Args) == 1u, "Member object pointer requires exactly one receiver argument");
        return [](auto pmd, auto&& obj) constexpr noexcept(std::is_nothrow_invocable_v<Fn, Args...>) -> decltype(auto) {
            using ClassT = typename member_ptr_class<std::decay_t<Fn>>::type;
            using ObjD = std::decay_t<decltype(obj)>;
            if constexpr (std::is_base_of_v<ClassT, ObjD>) {
                return std::forward<decltype(obj)>(obj).*pmd;
            } else if constexpr (is_dereferenceable<decltype(obj)>::value) {
                return (*std::forward<decltype(obj)>(obj)).*pmd;
            } else {
                return std::forward<decltype(obj)>(obj).get().*pmd;
            }
        }(fn, std::forward<Args>(args)...);
    } else {
        return std::forward<Fn>(fn)(std::forward<Args>(args)...);
    }
}

template <typename T>
struct is_rvalue_arrow_disabled : std::false_type {};

template <typename T>
inline constexpr bool is_rvalue_arrow_disabled_v = is_rvalue_arrow_disabled<T>::value;

} // namespace detail

template <typename T, typename E = Error>
class Expected;

namespace detail {

template <typename T>
struct is_expected_impl : std::false_type {};

template <typename T, typename E>
struct is_expected_impl<Expected<T, E>> : std::true_type {};

template <typename T>
struct is_unexpected_impl : std::false_type {};

template <typename E>
struct is_unexpected_impl<Unexpected<E>> : std::true_type {};

template <typename Fn, typename ErrArg, typename Void, typename... ValArgs>
struct expected_and_then_noexcept_impl : std::false_type {};

template <typename Fn, typename ErrArg, typename... ValArgs>
struct expected_and_then_noexcept_impl<
    Fn, ErrArg, std::void_t<std::invoke_result_t<Fn, ValArgs...>>, ValArgs...> {
    using RawRet = std::invoke_result_t<Fn, ValArgs...>;
    using Ret = std::decay_t<RawRet>;
    static constexpr bool value =
        std::is_nothrow_invocable_v<Fn, ValArgs...> &&
        (std::is_same_v<Ret, RawRet> || std::is_nothrow_constructible_v<Ret, RawRet>) &&
        std::is_nothrow_constructible_v<Ret, unexpect_t, ErrArg>;
};

template <typename Fn, typename ErrArg, typename... ValArgs>
inline constexpr bool expected_and_then_noexcept_v =
    expected_and_then_noexcept_impl<Fn, ErrArg, void, ValArgs...>::value;

template <typename Fn, typename E, typename ErrArg, typename Void, typename... ValArgs>
struct expected_transform_noexcept_impl : std::false_type {};

template <typename Fn, typename E, typename ErrArg, typename... ValArgs>
struct expected_transform_noexcept_impl<
    Fn, E, ErrArg, std::void_t<std::invoke_result_t<Fn, ValArgs...>>, ValArgs...> {
    using RawU = std::invoke_result_t<Fn, ValArgs...>;
    using U = std::remove_cv_t<RawU>;
    static constexpr bool value =
        std::is_nothrow_invocable_v<Fn, ValArgs...> &&
        (std::is_void_v<U> || std::is_nothrow_constructible_v<U, RawU>) &&
        std::is_nothrow_constructible_v<E, ErrArg>;
};

template <typename Fn, typename E, typename ErrArg, typename... ValArgs>
inline constexpr bool expected_transform_noexcept_v =
    expected_transform_noexcept_impl<Fn, E, ErrArg, void, ValArgs...>::value;

template <typename Fn, typename ErrArg, typename ValArg, typename = void>
struct expected_or_else_noexcept_impl : std::false_type {};

template <typename Fn, typename ErrArg, typename ValArg>
struct expected_or_else_noexcept_impl<
    Fn, ErrArg, ValArg, std::void_t<std::invoke_result_t<Fn, ErrArg>>> {
    using RawRet = std::invoke_result_t<Fn, ErrArg>;
    using Ret = std::decay_t<RawRet>;
    static constexpr bool value =
        std::is_nothrow_invocable_v<Fn, ErrArg> &&
        (std::is_same_v<Ret, RawRet> || std::is_nothrow_constructible_v<Ret, RawRet>) &&
        std::is_nothrow_constructible_v<Ret, in_place_t, ValArg>;
};

template <typename Fn, typename ErrArg, typename ValArg>
inline constexpr bool expected_or_else_noexcept_v =
    expected_or_else_noexcept_impl<Fn, ErrArg, ValArg>::value;

template <typename Fn, typename ErrArg, typename = void>
struct expected_void_or_else_noexcept_impl : std::false_type {};

template <typename Fn, typename ErrArg>
struct expected_void_or_else_noexcept_impl<
    Fn, ErrArg, std::void_t<std::invoke_result_t<Fn, ErrArg>>> {
    using RawRet = std::invoke_result_t<Fn, ErrArg>;
    using Ret = std::decay_t<RawRet>;
    static constexpr bool value =
        std::is_nothrow_invocable_v<Fn, ErrArg> &&
        (std::is_same_v<Ret, RawRet> || std::is_nothrow_constructible_v<Ret, RawRet>) &&
        std::is_nothrow_default_constructible_v<Ret>;
};

template <typename Fn, typename ErrArg>
inline constexpr bool expected_void_or_else_noexcept_v =
    expected_void_or_else_noexcept_impl<Fn, ErrArg>::value;

template <typename Fn, typename ErrArg, typename ValArg, typename = void>
struct expected_transform_error_noexcept_impl : std::false_type {};

template <typename Fn, typename ErrArg, typename ValArg>
struct expected_transform_error_noexcept_impl<
    Fn, ErrArg, ValArg, std::void_t<std::invoke_result_t<Fn, ErrArg>>> {
    using RawG = std::invoke_result_t<Fn, ErrArg>;
    using G = std::remove_cv_t<RawG>;
    static constexpr bool value =
        std::is_nothrow_invocable_v<Fn, ErrArg> &&
        std::is_nothrow_constructible_v<G, RawG> &&
        std::is_nothrow_constructible_v<std::remove_cv_t<std::remove_reference_t<ValArg>>, ValArg>;
};

template <typename Fn, typename ErrArg, typename ValArg>
inline constexpr bool expected_transform_error_noexcept_v =
    expected_transform_error_noexcept_impl<Fn, ErrArg, ValArg>::value;

template <typename Fn, typename ErrArg, typename = void>
struct expected_void_transform_error_noexcept_impl : std::false_type {};

template <typename Fn, typename ErrArg>
struct expected_void_transform_error_noexcept_impl<
    Fn, ErrArg, std::void_t<std::invoke_result_t<Fn, ErrArg>>> {
    using RawG = std::invoke_result_t<Fn, ErrArg>;
    using G = std::remove_cv_t<RawG>;
    static constexpr bool value =
        std::is_nothrow_invocable_v<Fn, ErrArg> &&
        std::is_nothrow_constructible_v<G, RawG>;
};

template <typename Fn, typename ErrArg>
inline constexpr bool expected_void_transform_error_noexcept_v =
    expected_void_transform_error_noexcept_impl<Fn, ErrArg>::value;

struct expected_no_init_t {
    explicit expected_no_init_t() = default;
};

template <typename T,
          typename E,
          bool TriviallyDestructible =
              std::is_trivially_destructible_v<T> && std::is_trivially_destructible_v<E>>
struct expected_storage_base {
    union {
        unsigned char dummy_;
        T val_;
        E err_;
    };
    bool has_val_;

    constexpr expected_storage_base(expected_no_init_t) noexcept
        : dummy_(0), has_val_(false) {}

    template <typename... Args>
    constexpr explicit expected_storage_base(in_place_t, Args&&... args) noexcept(
        std::is_nothrow_constructible_v<T, Args&&...>)
        : val_(std::forward<Args>(args)...), has_val_(true) {}

    template <typename... Args>
    constexpr explicit expected_storage_base(unexpect_t, Args&&... args) noexcept(
        std::is_nothrow_constructible_v<E, Args&&...>)
        : err_(std::forward<Args>(args)...), has_val_(false) {}

    ~expected_storage_base() = default;

    constexpr void mark_value_active() noexcept { has_val_ = true; }
    constexpr void mark_error_active() noexcept { has_val_ = false; }
};

template <typename T, typename E>
struct expected_storage_base<T, E, false> {
    union {
        unsigned char dummy_;
        T val_;
        E err_;
    };
    bool has_val_;
    bool active_;

    constexpr expected_storage_base(expected_no_init_t) noexcept
        : dummy_(0), has_val_(false), active_(false) {}

    template <typename... Args>
    constexpr explicit expected_storage_base(in_place_t, Args&&... args) noexcept(
        std::is_nothrow_constructible_v<T, Args&&...>)
        : val_(std::forward<Args>(args)...), has_val_(true), active_(true) {}

    template <typename... Args>
    constexpr explicit expected_storage_base(unexpect_t, Args&&... args) noexcept(
        std::is_nothrow_constructible_v<E, Args&&...>)
        : err_(std::forward<Args>(args)...), has_val_(false), active_(true) {}

    ~expected_storage_base() noexcept {
        if (active_) {
            if (has_val_) {
                val_.~T();
            } else {
                err_.~E();
            }
        }
    }

    constexpr void mark_value_active() noexcept {
        has_val_ = true;
        active_ = true;
    }

    constexpr void mark_error_active() noexcept {
        has_val_ = false;
        active_ = true;
    }
};

template <typename T, typename E>
struct expected_operations_base : expected_storage_base<T, E> {
    using base_t = expected_storage_base<T, E>;
    using base_t::base_t;

    void copy_construct_from(const expected_operations_base& other) noexcept(
        std::is_nothrow_copy_constructible_v<T> && std::is_nothrow_copy_constructible_v<E>) {
        if (other.has_val_) {
            ::new (static_cast<void*>(std::addressof(this->val_))) T(other.val_);
            this->mark_value_active();
        } else {
            ::new (static_cast<void*>(std::addressof(this->err_))) E(other.err_);
            this->mark_error_active();
        }
    }

    void move_construct_from(expected_operations_base&& other) noexcept(
        std::is_nothrow_move_constructible_v<T> && std::is_nothrow_move_constructible_v<E>) {
        if (other.has_val_) {
            ::new (static_cast<void*>(std::addressof(this->val_))) T(std::move(other.val_));
            this->mark_value_active();
        } else {
            ::new (static_cast<void*>(std::addressof(this->err_))) E(std::move(other.err_));
            this->mark_error_active();
        }
    }

    void copy_assign_from(const expected_operations_base& other) noexcept(
        std::is_nothrow_copy_constructible_v<T> && std::is_nothrow_copy_assignable_v<T> &&
        std::is_nothrow_copy_constructible_v<E> && std::is_nothrow_copy_assignable_v<E>) {
        if (this->has_val_ && other.has_val_) {
            this->val_ = other.val_;
        } else if (!this->has_val_ && !other.has_val_) {
            this->err_ = other.err_;
        } else if (this->has_val_ && !other.has_val_) {
            if constexpr (std::is_nothrow_copy_constructible_v<E>) {
                this->val_.~T();
                ::new (static_cast<void*>(std::addressof(this->err_))) E(other.err_);
            } else {
                E tmp(other.err_);
                this->val_.~T();
                ::new (static_cast<void*>(std::addressof(this->err_))) E(std::move(tmp));
            }
            this->has_val_ = false;
        } else {
            if constexpr (std::is_nothrow_copy_constructible_v<T>) {
                this->err_.~E();
                ::new (static_cast<void*>(std::addressof(this->val_))) T(other.val_);
            } else {
                T tmp(other.val_);
                this->err_.~E();
                ::new (static_cast<void*>(std::addressof(this->val_))) T(std::move(tmp));
            }
            this->has_val_ = true;
        }
    }

    void move_assign_from(expected_operations_base&& other) noexcept(
        std::is_nothrow_move_constructible_v<T> && std::is_nothrow_move_assignable_v<T> &&
        std::is_nothrow_move_constructible_v<E> && std::is_nothrow_move_assignable_v<E>) {
        static_assert(std::is_nothrow_move_constructible_v<T> &&
                          std::is_nothrow_move_constructible_v<E>,
                      "Expected<T, E> move assignment requires T and E to be nothrow move constructible");
        if (this->has_val_ && other.has_val_) {
            this->val_ = std::move(other.val_);
        } else if (!this->has_val_ && !other.has_val_) {
            this->err_ = std::move(other.err_);
        } else if (this->has_val_ && !other.has_val_) {
            this->val_.~T();
            ::new (static_cast<void*>(std::addressof(this->err_))) E(std::move(other.err_));
            this->has_val_ = false;
        } else {
            this->err_.~E();
            ::new (static_cast<void*>(std::addressof(this->val_))) T(std::move(other.val_));
            this->has_val_ = true;
        }
    }
};

template <typename T,
          typename E,
          bool TriviallyCopyCtor =
              std::is_trivially_copy_constructible_v<T> && std::is_trivially_copy_constructible_v<E>,
          bool CopyConstructible =
              std::is_copy_constructible_v<T> && std::is_copy_constructible_v<E>>
struct expected_copy_base : expected_operations_base<T, E> {
    using base_t = expected_operations_base<T, E>;
    using base_t::base_t;

    expected_copy_base() = default;
    expected_copy_base(const expected_copy_base&) = default;
    expected_copy_base(expected_copy_base&&) = default;
    expected_copy_base& operator=(const expected_copy_base&) = default;
    expected_copy_base& operator=(expected_copy_base&&) = default;
};

template <typename T, typename E>
struct expected_copy_base<T, E, false, true> : expected_operations_base<T, E> {
    using base_t = expected_operations_base<T, E>;
    using base_t::base_t;

    expected_copy_base() = default;
    expected_copy_base(const expected_copy_base& other) noexcept(
        std::is_nothrow_copy_constructible_v<T> && std::is_nothrow_copy_constructible_v<E>)
        : base_t(expected_no_init_t{}) {
        this->copy_construct_from(other);
    }
    expected_copy_base(expected_copy_base&&) = default;
    expected_copy_base& operator=(const expected_copy_base&) = default;
    expected_copy_base& operator=(expected_copy_base&&) = default;
};

template <typename T, typename E, bool TriviallyCopyCtor>
struct expected_copy_base<T, E, TriviallyCopyCtor, false> : expected_operations_base<T, E> {
    using base_t = expected_operations_base<T, E>;
    using base_t::base_t;

    expected_copy_base() = default;
    expected_copy_base(const expected_copy_base&) = delete;
    expected_copy_base(expected_copy_base&&) = default;
    expected_copy_base& operator=(const expected_copy_base&) = default;
    expected_copy_base& operator=(expected_copy_base&&) = default;
};

template <typename T,
          typename E,
          bool TriviallyMoveCtor =
              std::is_trivially_move_constructible_v<T> && std::is_trivially_move_constructible_v<E>,
          bool MoveConstructible =
              std::is_move_constructible_v<T> && std::is_move_constructible_v<E>>
struct expected_move_base : expected_copy_base<T, E> {
    using base_t = expected_copy_base<T, E>;
    using base_t::base_t;

    expected_move_base() = default;
    expected_move_base(const expected_move_base&) = default;
    expected_move_base(expected_move_base&&) = default;
    expected_move_base& operator=(const expected_move_base&) = default;
    expected_move_base& operator=(expected_move_base&&) = default;
};

template <typename T, typename E>
struct expected_move_base<T, E, false, true> : expected_copy_base<T, E> {
    using base_t = expected_copy_base<T, E>;
    using base_t::base_t;

    expected_move_base() = default;
    expected_move_base(const expected_move_base&) = default;
    expected_move_base(expected_move_base&& other) noexcept(
        std::is_nothrow_move_constructible_v<T> && std::is_nothrow_move_constructible_v<E>)
        : base_t(expected_no_init_t{}) {
        this->move_construct_from(std::move(other));
    }
    expected_move_base& operator=(const expected_move_base&) = default;
    expected_move_base& operator=(expected_move_base&&) = default;
};

template <typename T, typename E, bool TriviallyMoveCtor>
struct expected_move_base<T, E, TriviallyMoveCtor, false> : expected_copy_base<T, E> {
    using base_t = expected_copy_base<T, E>;
    using base_t::base_t;

    expected_move_base() = default;
    expected_move_base(const expected_move_base&) = default;
    expected_move_base(expected_move_base&&) = delete;
    expected_move_base& operator=(const expected_move_base&) = default;
    expected_move_base& operator=(expected_move_base&&) = default;
};

template <typename T,
          typename E,
          bool TriviallyCopyAssign =
              std::is_trivially_destructible_v<T> && std::is_trivially_destructible_v<E> &&
              std::is_trivially_copy_constructible_v<T> && std::is_trivially_copy_constructible_v<E> &&
              std::is_trivially_copy_assignable_v<T> && std::is_trivially_copy_assignable_v<E>,
          bool CopyAssignable =
              std::is_copy_constructible_v<T> && std::is_copy_assignable_v<T> &&
              std::is_copy_constructible_v<E> && std::is_copy_assignable_v<E> &&
              (std::is_nothrow_copy_constructible_v<T> || std::is_nothrow_move_constructible_v<T>) &&
              (std::is_nothrow_copy_constructible_v<E> || std::is_nothrow_move_constructible_v<E>)>
struct expected_copy_assign_base : expected_move_base<T, E> {
    using base_t = expected_move_base<T, E>;
    using base_t::base_t;

    expected_copy_assign_base() = default;
    expected_copy_assign_base(const expected_copy_assign_base&) = default;
    expected_copy_assign_base(expected_copy_assign_base&&) = default;
    expected_copy_assign_base& operator=(const expected_copy_assign_base&) = default;
    expected_copy_assign_base& operator=(expected_copy_assign_base&&) = default;
};

template <typename T, typename E>
struct expected_copy_assign_base<T, E, false, true> : expected_move_base<T, E> {
    using base_t = expected_move_base<T, E>;
    using base_t::base_t;

    expected_copy_assign_base() = default;
    expected_copy_assign_base(const expected_copy_assign_base&) = default;
    expected_copy_assign_base(expected_copy_assign_base&&) = default;
    expected_copy_assign_base& operator=(const expected_copy_assign_base& other) noexcept(
        std::is_nothrow_copy_constructible_v<T> && std::is_nothrow_copy_assignable_v<T> &&
        std::is_nothrow_copy_constructible_v<E> && std::is_nothrow_copy_assignable_v<E>) {
        if (this != &other) {
            this->copy_assign_from(other);
        }
        return *this;
    }
    expected_copy_assign_base& operator=(expected_copy_assign_base&&) = default;
};

template <typename T, typename E, bool TriviallyCopyAssign>
struct expected_copy_assign_base<T, E, TriviallyCopyAssign, false> : expected_move_base<T, E> {
    using base_t = expected_move_base<T, E>;
    using base_t::base_t;

    expected_copy_assign_base() = default;
    expected_copy_assign_base(const expected_copy_assign_base&) = default;
    expected_copy_assign_base(expected_copy_assign_base&&) = default;
    expected_copy_assign_base& operator=(const expected_copy_assign_base&) = delete;
    expected_copy_assign_base& operator=(expected_copy_assign_base&&) = default;
};

template <typename T,
          typename E,
          bool TriviallyMoveAssign =
              std::is_trivially_destructible_v<T> && std::is_trivially_destructible_v<E> &&
              std::is_trivially_move_constructible_v<T> && std::is_trivially_move_constructible_v<E> &&
              std::is_trivially_move_assignable_v<T> && std::is_trivially_move_assignable_v<E>,
          bool MoveAssignable =
              std::is_move_constructible_v<T> && std::is_move_assignable_v<T> &&
              std::is_move_constructible_v<E> && std::is_move_assignable_v<E> &&
              std::is_nothrow_move_constructible_v<T> && std::is_nothrow_move_constructible_v<E>>
struct expected_move_assign_base : expected_copy_assign_base<T, E> {
    using base_t = expected_copy_assign_base<T, E>;
    using base_t::base_t;

    expected_move_assign_base() = default;
    expected_move_assign_base(const expected_move_assign_base&) = default;
    expected_move_assign_base(expected_move_assign_base&&) = default;
    expected_move_assign_base& operator=(const expected_move_assign_base&) = default;
    expected_move_assign_base& operator=(expected_move_assign_base&&) = default;
};

template <typename T, typename E>
struct expected_move_assign_base<T, E, false, true> : expected_copy_assign_base<T, E> {
    using base_t = expected_copy_assign_base<T, E>;
    using base_t::base_t;

    expected_move_assign_base() = default;
    expected_move_assign_base(const expected_move_assign_base&) = default;
    expected_move_assign_base(expected_move_assign_base&&) = default;
    expected_move_assign_base& operator=(const expected_move_assign_base&) = default;
    expected_move_assign_base& operator=(expected_move_assign_base&& other) noexcept(
        std::is_nothrow_move_constructible_v<T> && std::is_nothrow_move_assignable_v<T> &&
        std::is_nothrow_move_constructible_v<E> && std::is_nothrow_move_assignable_v<E>) {
        if (this != &other) {
            this->move_assign_from(std::move(other));
        }
        return *this;
    }
};

template <typename T, typename E, bool TriviallyMoveAssign>
struct expected_move_assign_base<T, E, TriviallyMoveAssign, false> : expected_copy_assign_base<T, E> {
    using base_t = expected_copy_assign_base<T, E>;
    using base_t::base_t;

    expected_move_assign_base() = default;
    expected_move_assign_base(const expected_move_assign_base&) = default;
    expected_move_assign_base(expected_move_assign_base&&) = default;
    expected_move_assign_base& operator=(const expected_move_assign_base&) = default;
    expected_move_assign_base& operator=(expected_move_assign_base&&) = delete;
};

template <typename T, typename E, bool DefaultConstructible = std::is_default_constructible_v<T>>
struct expected_default_ctor_base : expected_move_assign_base<T, E> {
    using base_t = expected_move_assign_base<T, E>;
    using base_t::base_t;

    constexpr expected_default_ctor_base() noexcept(std::is_nothrow_default_constructible_v<T>)
        : base_t(in_place) {}
    expected_default_ctor_base(const expected_default_ctor_base&) = default;
    expected_default_ctor_base(expected_default_ctor_base&&) = default;
    expected_default_ctor_base& operator=(const expected_default_ctor_base&) = default;
    expected_default_ctor_base& operator=(expected_default_ctor_base&&) = default;
};

template <typename T, typename E>
struct expected_default_ctor_base<T, E, false> : expected_move_assign_base<T, E> {
    using base_t = expected_move_assign_base<T, E>;
    using base_t::base_t;

    expected_default_ctor_base() = delete;
    expected_default_ctor_base(const expected_default_ctor_base&) = default;
    expected_default_ctor_base(expected_default_ctor_base&&) = default;
    expected_default_ctor_base& operator=(const expected_default_ctor_base&) = default;
    expected_default_ctor_base& operator=(expected_default_ctor_base&&) = default;
};

template <typename Derived, typename T, bool DisableRvalueArrow = is_rvalue_arrow_disabled_v<T>>
struct ExpectedArrowBase {
    [[nodiscard]] constexpr T* operator->() noexcept {
        auto* self = static_cast<Derived*>(this);
        assert(self->has_val_ && "Expected::operator-> called on error state");
        return std::addressof(self->val_);
    }

    [[nodiscard]] constexpr const T* operator->() const noexcept {
        const auto* self = static_cast<const Derived*>(this);
        assert(self->has_val_ && "Expected::operator-> called on error state");
        return std::addressof(self->val_);
    }
};

template <typename Derived, typename T>
struct ExpectedArrowBase<Derived, T, true> {
    [[nodiscard]] constexpr T* operator->() & noexcept {
        auto* self = static_cast<Derived*>(this);
        assert(self->has_val_ && "Expected::operator-> called on error state");
        return std::addressof(self->val_);
    }

    [[nodiscard]] constexpr const T* operator->() const& noexcept {
        const auto* self = static_cast<const Derived*>(this);
        assert(self->has_val_ && "Expected::operator-> called on error state");
        return std::addressof(self->val_);
    }

    T* operator->() && = delete;
    const T* operator->() const&& = delete;
};

} // namespace detail

/**
 * Exception-free Expected<T, E> value-or-error sum type.
 */
template <typename T, typename E>
class [[nodiscard]] Expected
    : private detail::expected_default_ctor_base<T, E>,
      public detail::ExpectedArrowBase<Expected<T, E>, T> {
    static_assert(!std::is_reference_v<T>, "Expected<T&, E> is not supported");
    static_assert(!std::is_reference_v<E>, "Expected<T, E&> is not supported");
    static_assert(!std::is_void_v<E>, "Expected<T, void> is not supported");
    static_assert(!std::is_same_v<std::remove_cv_t<T>, in_place_t>, "Expected<in_place_t, E> is ill-formed");
    static_assert(!std::is_same_v<std::remove_cv_t<T>, unexpect_t>, "Expected<unexpect_t, E> is ill-formed");

    using base_t = detail::expected_default_ctor_base<T, E>;
    using arrow_base_t = detail::ExpectedArrowBase<Expected<T, E>, T>;

    template <typename, typename, bool>
    friend struct detail::ExpectedArrowBase;

public:
    using value_type = T;
    using error_type = E;
    using unexpected_type = Unexpected<E>;

    constexpr Expected() noexcept(std::is_nothrow_default_constructible_v<T>) = default;
    constexpr Expected(const Expected&) = default;
    constexpr Expected(Expected&&) = default;
    constexpr Expected& operator=(const Expected&) = default;
    constexpr Expected& operator=(Expected&&) = default;

    template <typename... Args,
              std::enable_if_t<std::is_constructible_v<T, Args&&...>, int> = 0>
    constexpr explicit Expected(in_place_t, Args&&... args) noexcept(
        std::is_nothrow_constructible_v<T, Args&&...>)
        : base_t(in_place, std::forward<Args>(args)...) {}

    template <typename... Args,
              std::enable_if_t<std::is_constructible_v<E, Args&&...>, int> = 0>
    constexpr explicit Expected(unexpect_t, Args&&... args) noexcept(
        std::is_nothrow_constructible_v<E, Args&&...>)
        : base_t(unexpect, std::forward<Args>(args)...) {}

    template <typename U = T,
              std::enable_if_t<
                  !std::is_same_v<std::decay_t<U>, Expected> &&
                  !detail::is_expected_impl<std::decay_t<U>>::value &&
                  !detail::is_unexpected_impl<std::decay_t<U>>::value &&
                  !std::is_same_v<std::decay_t<U>, in_place_t> &&
                  !std::is_same_v<std::decay_t<U>, unexpect_t> &&
                  !std::is_same_v<std::decay_t<U>, E> &&
                  std::is_constructible_v<T, U&&> &&
                  std::is_convertible_v<U&&, T>,
                  int> = 0>
    constexpr Expected(U&& v) noexcept(std::is_nothrow_constructible_v<T, U&&>)
        : base_t(in_place, std::forward<U>(v)) {}

    template <typename U = T,
              std::enable_if_t<
                  !std::is_same_v<std::decay_t<U>, Expected> &&
                  !detail::is_expected_impl<std::decay_t<U>>::value &&
                  !detail::is_unexpected_impl<std::decay_t<U>>::value &&
                  !std::is_same_v<std::decay_t<U>, in_place_t> &&
                  !std::is_same_v<std::decay_t<U>, unexpect_t> &&
                  !std::is_same_v<std::decay_t<U>, E> &&
                  std::is_constructible_v<T, U&&> &&
                  !std::is_convertible_v<U&&, T>,
                  int> = 0>
    constexpr explicit Expected(U&& v) noexcept(std::is_nothrow_constructible_v<T, U&&>)
        : base_t(in_place, std::forward<U>(v)) {}

    template <typename G,
              std::enable_if_t<std::is_constructible_v<E, const G&> && std::is_convertible_v<const G&, E>, int> = 0>
    constexpr Expected(const Unexpected<G>& u) noexcept(std::is_nothrow_constructible_v<E, const G&>)
        : base_t(unexpect, u.error()) {}

    template <typename G,
              std::enable_if_t<std::is_constructible_v<E, const G&> && !std::is_convertible_v<const G&, E>, int> = 0>
    constexpr explicit Expected(const Unexpected<G>& u) noexcept(std::is_nothrow_constructible_v<E, const G&>)
        : base_t(unexpect, u.error()) {}

    template <typename G,
              std::enable_if_t<std::is_constructible_v<E, G&&> && std::is_convertible_v<G&&, E>, int> = 0>
    constexpr Expected(Unexpected<G>&& u) noexcept(std::is_nothrow_constructible_v<E, G&&>)
        : base_t(unexpect, std::move(u.error())) {}

    template <typename G,
              std::enable_if_t<std::is_constructible_v<E, G&&> && !std::is_convertible_v<G&&, E>, int> = 0>
    constexpr explicit Expected(Unexpected<G>&& u) noexcept(std::is_nothrow_constructible_v<E, G&&>)
        : base_t(unexpect, std::move(u.error())) {}

    template <typename Err = E,
              std::enable_if_t<
                  std::is_same_v<std::decay_t<Err>, E> &&
                  !std::is_same_v<std::remove_cv_t<T>, E> &&
                  !std::is_convertible_v<E, T> &&
                  std::is_constructible_v<E, Err&&>,
                  int> = 0>
    constexpr Expected(Err&& err) noexcept(std::is_nothrow_constructible_v<E, Err&&>)
        : base_t(unexpect, std::forward<Err>(err)) {}

    template <typename G,
              std::enable_if_t<
                  std::is_constructible_v<E, const G&> &&
                  std::is_assignable_v<E&, const G&> &&
                  (std::is_nothrow_constructible_v<E, const G&> ||
                   std::is_nothrow_move_constructible_v<E>),
                  int> = 0>
    Expected& operator=(const Unexpected<G>& u) noexcept(
        std::is_nothrow_constructible_v<E, const G&> && std::is_nothrow_assignable_v<E&, const G&>) {
        if (this->has_val_) {
            if constexpr (std::is_nothrow_constructible_v<E, const G&>) {
                this->val_.~T();
                ::new (static_cast<void*>(std::addressof(this->err_))) E(u.error());
            } else {
                E tmp(u.error());
                this->val_.~T();
                ::new (static_cast<void*>(std::addressof(this->err_))) E(std::move(tmp));
            }
            this->has_val_ = false;
        } else {
            this->err_ = u.error();
        }
        return *this;
    }

    template <typename G,
              std::enable_if_t<
                  std::is_constructible_v<E, G&&> &&
                  std::is_assignable_v<E&, G&&> &&
                  (std::is_nothrow_constructible_v<E, G&&> ||
                   std::is_nothrow_move_constructible_v<E>),
                  int> = 0>
    Expected& operator=(Unexpected<G>&& u) noexcept(
        std::is_nothrow_constructible_v<E, G&&> && std::is_nothrow_assignable_v<E&, G&&>) {
        if (this->has_val_) {
            if constexpr (std::is_nothrow_constructible_v<E, G&&>) {
                this->val_.~T();
                ::new (static_cast<void*>(std::addressof(this->err_))) E(std::move(u.error()));
            } else {
                E tmp(std::move(u.error()));
                this->val_.~T();
                ::new (static_cast<void*>(std::addressof(this->err_))) E(std::move(tmp));
            }
            this->has_val_ = false;
        } else {
            this->err_ = std::move(u.error());
        }
        return *this;
    }

    template <typename... Args,
              std::enable_if_t<
                  std::is_nothrow_constructible_v<T, Args&&...> ||
                  (std::is_constructible_v<T, Args&&...> &&
                   std::is_nothrow_move_constructible_v<T>),
                  int> = 0>
    T& emplace(Args&&... args) noexcept(std::is_nothrow_constructible_v<T, Args&&...>) {
        if constexpr (std::is_nothrow_constructible_v<T, Args&&...>) {
            if (this->has_val_) {
                this->val_.~T();
            } else {
                this->err_.~E();
                this->mark_value_active();
            }
            return *::new (static_cast<void*>(std::addressof(this->val_))) T(std::forward<Args>(args)...);
        } else {
            T tmp(std::forward<Args>(args)...);
            if (this->has_val_) {
                this->val_.~T();
            } else {
                this->err_.~E();
                this->mark_value_active();
            }
            return *::new (static_cast<void*>(std::addressof(this->val_))) T(std::move(tmp));
        }
    }

    [[nodiscard]] constexpr bool has_value() const noexcept { return this->has_val_; }
    [[nodiscard]] constexpr explicit operator bool() const noexcept { return this->has_val_; }

    [[nodiscard]] constexpr T& operator*() & noexcept {
        assert(this->has_val_ && "Expected::operator* called on error state");
        return this->val_;
    }

    [[nodiscard]] constexpr const T& operator*() const& noexcept {
        assert(this->has_val_ && "Expected::operator* called on error state");
        return this->val_;
    }

    [[nodiscard]] constexpr T&& operator*() && noexcept {
        assert(this->has_val_ && "Expected::operator* called on error state");
        return std::move(this->val_);
    }

    [[nodiscard]] constexpr const T&& operator*() const&& noexcept {
        assert(this->has_val_ && "Expected::operator* called on error state");
        return std::move(this->val_);
    }

    using arrow_base_t::operator->;

    [[nodiscard]] constexpr E& error() & noexcept {
        assert(!this->has_val_ && "Expected::error called on value state");
        return this->err_;
    }

    [[nodiscard]] constexpr const E& error() const& noexcept {
        assert(!this->has_val_ && "Expected::error called on value state");
        return this->err_;
    }

    [[nodiscard]] constexpr E&& error() && noexcept {
        assert(!this->has_val_ && "Expected::error called on value state");
        return std::move(this->err_);
    }

    [[nodiscard]] constexpr const E&& error() const&& noexcept {
        assert(!this->has_val_ && "Expected::error called on value state");
        return std::move(this->err_);
    }

    template <typename U = T,
              std::enable_if_t<std::is_copy_constructible_v<T> &&
                                   std::is_convertible_v<U&&, T>,
                               int> = 0>
    [[nodiscard]] constexpr T value_or(U&& default_value) const& noexcept(
        std::is_nothrow_copy_constructible_v<T> && std::is_nothrow_constructible_v<T, U&&>) {
        return this->has_val_ ? this->val_ : static_cast<T>(std::forward<U>(default_value));
    }

    template <typename U = T,
              std::enable_if_t<std::is_move_constructible_v<T> &&
                                   std::is_convertible_v<U&&, T>,
                               int> = 0>
    [[nodiscard]] constexpr T value_or(U&& default_value) && noexcept(
        std::is_nothrow_move_constructible_v<T> && std::is_nothrow_constructible_v<T, U&&>) {
        return this->has_val_ ? std::move(this->val_) : static_cast<T>(std::forward<U>(default_value));
    }

    template <typename G = E,
              std::enable_if_t<std::is_copy_constructible_v<E> &&
                                   std::is_convertible_v<G&&, E>,
                               int> = 0>
    [[nodiscard]] constexpr E error_or(G&& default_error) const& noexcept(
        std::is_nothrow_copy_constructible_v<E> && std::is_nothrow_constructible_v<E, G&&>) {
        return this->has_val_ ? static_cast<E>(std::forward<G>(default_error)) : this->err_;
    }

    template <typename G = E,
              std::enable_if_t<std::is_move_constructible_v<E> &&
                                   std::is_convertible_v<G&&, E>,
                               int> = 0>
    [[nodiscard]] constexpr E error_or(G&& default_error) && noexcept(
        std::is_nothrow_move_constructible_v<E> && std::is_nothrow_constructible_v<E, G&&>) {
        return this->has_val_ ? static_cast<E>(std::forward<G>(default_error)) : std::move(this->err_);
    }

    template <typename Fn>
    [[nodiscard]] constexpr auto and_then(Fn&& fn) & noexcept(
        detail::expected_and_then_noexcept_v<Fn, E&, T&>) {
        using Ret = std::decay_t<std::invoke_result_t<Fn, T&>>;
        static_assert(detail::is_expected_impl<Ret>::value,
                      "Expected::and_then callable must return Expected<U, E>");
        static_assert(std::is_same_v<typename Ret::error_type, E>,
                      "Expected::and_then callable must preserve error_type E");
        if (this->has_val_) {
            return detail::invoke_monadic(std::forward<Fn>(fn), this->val_);
        }
        return Ret(unexpect, this->err_);
    }

    template <typename Fn>
    [[nodiscard]] constexpr auto and_then(Fn&& fn) const& noexcept(
        detail::expected_and_then_noexcept_v<Fn, const E&, const T&>) {
        using Ret = std::decay_t<std::invoke_result_t<Fn, const T&>>;
        static_assert(detail::is_expected_impl<Ret>::value,
                      "Expected::and_then callable must return Expected<U, E>");
        static_assert(std::is_same_v<typename Ret::error_type, E>,
                      "Expected::and_then callable must preserve error_type E");
        if (this->has_val_) {
            return detail::invoke_monadic(std::forward<Fn>(fn), this->val_);
        }
        return Ret(unexpect, this->err_);
    }

    template <typename Fn>
    [[nodiscard]] constexpr auto and_then(Fn&& fn) && noexcept(
        detail::expected_and_then_noexcept_v<Fn, E&&, T&&>) {
        using Ret = std::decay_t<std::invoke_result_t<Fn, T&&>>;
        static_assert(detail::is_expected_impl<Ret>::value,
                      "Expected::and_then callable must return Expected<U, E>");
        static_assert(std::is_same_v<typename Ret::error_type, E>,
                      "Expected::and_then callable must preserve error_type E");
        if (this->has_val_) {
            return detail::invoke_monadic(std::forward<Fn>(fn), std::move(this->val_));
        }
        return Ret(unexpect, std::move(this->err_));
    }

    template <typename Fn>
    [[nodiscard]] constexpr auto and_then(Fn&& fn) const&& noexcept(
        detail::expected_and_then_noexcept_v<Fn, const E&&, const T&&>) {
        using Ret = std::decay_t<std::invoke_result_t<Fn, const T&&>>;
        static_assert(detail::is_expected_impl<Ret>::value,
                      "Expected::and_then callable must return Expected<U, E>");
        static_assert(std::is_same_v<typename Ret::error_type, E>,
                      "Expected::and_then callable must preserve error_type E");
        if (this->has_val_) {
            return detail::invoke_monadic(std::forward<Fn>(fn), std::move(this->val_));
        }
        return Ret(unexpect, std::move(this->err_));
    }

    template <typename Fn>
    [[nodiscard]] constexpr auto transform(Fn&& fn) & noexcept(
        detail::expected_transform_noexcept_v<Fn, E, E&, T&>) {
        using U = std::remove_cv_t<std::invoke_result_t<Fn, T&>>;
        using Ret = Expected<U, E>;
        if (!this->has_val_) {
            return Ret(unexpect, this->err_);
        }
        if constexpr (std::is_void_v<U>) {
            detail::invoke_monadic(std::forward<Fn>(fn), this->val_);
            return Ret();
        } else {
            return Ret(in_place, detail::invoke_monadic(std::forward<Fn>(fn), this->val_));
        }
    }

    template <typename Fn>
    [[nodiscard]] constexpr auto transform(Fn&& fn) const& noexcept(
        detail::expected_transform_noexcept_v<Fn, E, const E&, const T&>) {
        using U = std::remove_cv_t<std::invoke_result_t<Fn, const T&>>;
        using Ret = Expected<U, E>;
        if (!this->has_val_) {
            return Ret(unexpect, this->err_);
        }
        if constexpr (std::is_void_v<U>) {
            detail::invoke_monadic(std::forward<Fn>(fn), this->val_);
            return Ret();
        } else {
            return Ret(in_place, detail::invoke_monadic(std::forward<Fn>(fn), this->val_));
        }
    }

    template <typename Fn>
    [[nodiscard]] constexpr auto transform(Fn&& fn) && noexcept(
        detail::expected_transform_noexcept_v<Fn, E, E&&, T&&>) {
        using U = std::remove_cv_t<std::invoke_result_t<Fn, T&&>>;
        using Ret = Expected<U, E>;
        if (!this->has_val_) {
            return Ret(unexpect, std::move(this->err_));
        }
        if constexpr (std::is_void_v<U>) {
            detail::invoke_monadic(std::forward<Fn>(fn), std::move(this->val_));
            return Ret();
        } else {
            return Ret(in_place, detail::invoke_monadic(std::forward<Fn>(fn), std::move(this->val_)));
        }
    }

    template <typename Fn>
    [[nodiscard]] constexpr auto transform(Fn&& fn) const&& noexcept(
        detail::expected_transform_noexcept_v<Fn, E, const E&&, const T&&>) {
        using U = std::remove_cv_t<std::invoke_result_t<Fn, const T&&>>;
        using Ret = Expected<U, E>;
        if (!this->has_val_) {
            return Ret(unexpect, std::move(this->err_));
        }
        if constexpr (std::is_void_v<U>) {
            detail::invoke_monadic(std::forward<Fn>(fn), std::move(this->val_));
            return Ret();
        } else {
            return Ret(in_place, detail::invoke_monadic(std::forward<Fn>(fn), std::move(this->val_)));
        }
    }

    template <typename Fn>
    [[nodiscard]] constexpr auto or_else(Fn&& fn) & noexcept(
        detail::expected_or_else_noexcept_v<Fn, E&, T&>) {
        using Ret = std::decay_t<std::invoke_result_t<Fn, E&>>;
        static_assert(detail::is_expected_impl<Ret>::value,
                      "Expected::or_else callable must return Expected<T, G>");
        static_assert(std::is_same_v<typename Ret::value_type, T>,
                      "Expected::or_else callable must preserve value_type T");
        if (this->has_val_) {
            return Ret(in_place, this->val_);
        }
        return detail::invoke_monadic(std::forward<Fn>(fn), this->err_);
    }

    template <typename Fn>
    [[nodiscard]] constexpr auto or_else(Fn&& fn) const& noexcept(
        detail::expected_or_else_noexcept_v<Fn, const E&, const T&>) {
        using Ret = std::decay_t<std::invoke_result_t<Fn, const E&>>;
        static_assert(detail::is_expected_impl<Ret>::value,
                      "Expected::or_else callable must return Expected<T, G>");
        static_assert(std::is_same_v<typename Ret::value_type, T>,
                      "Expected::or_else callable must preserve value_type T");
        if (this->has_val_) {
            return Ret(in_place, this->val_);
        }
        return detail::invoke_monadic(std::forward<Fn>(fn), this->err_);
    }

    template <typename Fn>
    [[nodiscard]] constexpr auto or_else(Fn&& fn) && noexcept(
        detail::expected_or_else_noexcept_v<Fn, E&&, T&&>) {
        using Ret = std::decay_t<std::invoke_result_t<Fn, E&&>>;
        static_assert(detail::is_expected_impl<Ret>::value,
                      "Expected::or_else callable must return Expected<T, G>");
        static_assert(std::is_same_v<typename Ret::value_type, T>,
                      "Expected::or_else callable must preserve value_type T");
        if (this->has_val_) {
            return Ret(in_place, std::move(this->val_));
        }
        return detail::invoke_monadic(std::forward<Fn>(fn), std::move(this->err_));
    }

    template <typename Fn>
    [[nodiscard]] constexpr auto or_else(Fn&& fn) const&& noexcept(
        detail::expected_or_else_noexcept_v<Fn, const E&&, const T&&>) {
        using Ret = std::decay_t<std::invoke_result_t<Fn, const E&&>>;
        static_assert(detail::is_expected_impl<Ret>::value,
                      "Expected::or_else callable must return Expected<T, G>");
        static_assert(std::is_same_v<typename Ret::value_type, T>,
                      "Expected::or_else callable must preserve value_type T");
        if (this->has_val_) {
            return Ret(in_place, std::move(this->val_));
        }
        return detail::invoke_monadic(std::forward<Fn>(fn), std::move(this->err_));
    }

    template <typename Fn>
    [[nodiscard]] constexpr auto transform_error(Fn&& fn) & noexcept(
        detail::expected_transform_error_noexcept_v<Fn, E&, T&>) {
        using G = std::remove_cv_t<std::invoke_result_t<Fn, E&>>;
        using Ret = Expected<T, G>;
        if (this->has_val_) {
            return Ret(in_place, this->val_);
        }
        return Ret(unexpect, detail::invoke_monadic(std::forward<Fn>(fn), this->err_));
    }

    template <typename Fn>
    [[nodiscard]] constexpr auto transform_error(Fn&& fn) const& noexcept(
        detail::expected_transform_error_noexcept_v<Fn, const E&, const T&>) {
        using G = std::remove_cv_t<std::invoke_result_t<Fn, const E&>>;
        using Ret = Expected<T, G>;
        if (this->has_val_) {
            return Ret(in_place, this->val_);
        }
        return Ret(unexpect, detail::invoke_monadic(std::forward<Fn>(fn), this->err_));
    }

    template <typename Fn>
    [[nodiscard]] constexpr auto transform_error(Fn&& fn) && noexcept(
        detail::expected_transform_error_noexcept_v<Fn, E&&, T&&>) {
        using G = std::remove_cv_t<std::invoke_result_t<Fn, E&&>>;
        using Ret = Expected<T, G>;
        if (this->has_val_) {
            return Ret(in_place, std::move(this->val_));
        }
        return Ret(unexpect, detail::invoke_monadic(std::forward<Fn>(fn), std::move(this->err_)));
    }

    template <typename Fn>
    [[nodiscard]] constexpr auto transform_error(Fn&& fn) const&& noexcept(
        detail::expected_transform_error_noexcept_v<Fn, const E&&, const T&&>) {
        using G = std::remove_cv_t<std::invoke_result_t<Fn, const E&&>>;
        using Ret = Expected<T, G>;
        if (this->has_val_) {
            return Ret(in_place, std::move(this->val_));
        }
        return Ret(unexpect, detail::invoke_monadic(std::forward<Fn>(fn), std::move(this->err_)));
    }
};

template <typename T, typename E>
[[nodiscard]] constexpr bool operator==(const Expected<T, E>& lhs, const Expected<T, E>& rhs) noexcept(
    noexcept(static_cast<bool>(*lhs == *rhs)) &&
    noexcept(static_cast<bool>(lhs.error() == rhs.error()))) {
    if (lhs.has_value() != rhs.has_value()) {
        return false;
    }
    return lhs.has_value() ? static_cast<bool>(*lhs == *rhs)
                           : static_cast<bool>(lhs.error() == rhs.error());
}

template <typename T, typename E>
[[nodiscard]] constexpr bool operator!=(const Expected<T, E>& lhs, const Expected<T, E>& rhs) noexcept(
    noexcept(lhs == rhs)) {
    return !(lhs == rhs);
}

namespace detail {

template <typename E,
          bool TriviallyDestructible = std::is_trivially_destructible_v<E>>
struct expected_void_storage {
    union {
        unsigned char dummy_;
        E err_;
    };
    bool has_val_;

    constexpr expected_void_storage() noexcept
        : dummy_(0), has_val_(true) {}

    constexpr expected_void_storage(const expected_void_storage&) = default;
    constexpr expected_void_storage(expected_void_storage&&) = default;
    constexpr expected_void_storage& operator=(const expected_void_storage&) = default;
    constexpr expected_void_storage& operator=(expected_void_storage&&) = default;

    constexpr explicit expected_void_storage(in_place_t) noexcept
        : dummy_(0), has_val_(true) {}

    constexpr explicit expected_void_storage(expected_no_init_t) noexcept
        : dummy_(0), has_val_(false) {}

    template <typename... Args>
    constexpr explicit expected_void_storage(unexpect_t, Args&&... args) noexcept(
        std::is_nothrow_constructible_v<E, Args&&...>)
        : err_(std::forward<Args>(args)...), has_val_(false) {}

    ~expected_void_storage() = default;

    constexpr void mark_value_active() noexcept {
        dummy_ = 0;
        has_val_ = true;
    }

    constexpr void mark_error_active() noexcept {
        has_val_ = false;
    }
};

template <typename E>
struct expected_void_storage<E, false> {
    union {
        unsigned char dummy_;
        E err_;
    };
    bool has_val_;
    bool active_;

    constexpr expected_void_storage() noexcept
        : dummy_(0), has_val_(true), active_(true) {}

    expected_void_storage(const expected_void_storage&) = default;
    expected_void_storage(expected_void_storage&&) = default;
    expected_void_storage& operator=(const expected_void_storage&) = default;
    expected_void_storage& operator=(expected_void_storage&&) = default;

    constexpr explicit expected_void_storage(in_place_t) noexcept
        : dummy_(0), has_val_(true), active_(true) {}

    constexpr explicit expected_void_storage(expected_no_init_t) noexcept
        : dummy_(0), has_val_(false), active_(false) {}

    template <typename... Args>
    constexpr explicit expected_void_storage(unexpect_t, Args&&... args) noexcept(
        std::is_nothrow_constructible_v<E, Args&&...>)
        : err_(std::forward<Args>(args)...), has_val_(false), active_(true) {}

    ~expected_void_storage() noexcept {
        if (active_ && !has_val_) {
            err_.~E();
        }
    }

    constexpr void mark_value_active() noexcept {
        dummy_ = 0;
        has_val_ = true;
        active_ = true;
    }

    constexpr void mark_error_active() noexcept {
        has_val_ = false;
        active_ = true;
    }
};

template <typename E>
struct expected_void_operations_base : expected_void_storage<E> {
    using base_t = expected_void_storage<E>;
    using base_t::base_t;

    void copy_construct_from(const expected_void_operations_base& other) noexcept(
        std::is_nothrow_copy_constructible_v<E>) {
        if (!other.has_val_) {
            ::new (const_cast<void*>(static_cast<const void*>(std::addressof(this->err_)))) E(other.err_);
            this->mark_error_active();
        } else {
            this->mark_value_active();
        }
    }

    void move_construct_from(expected_void_operations_base&& other) noexcept(
        std::is_nothrow_move_constructible_v<E>) {
        if (!other.has_val_) {
            ::new (const_cast<void*>(static_cast<const void*>(std::addressof(this->err_)))) E(std::move(other.err_));
            this->mark_error_active();
        } else {
            this->mark_value_active();
        }
    }

    void copy_assign_from(const expected_void_operations_base& other) noexcept(
        std::is_nothrow_copy_constructible_v<E> && std::is_nothrow_copy_assignable_v<E>) {
        if (this->has_val_ && !other.has_val_) {
            ::new (const_cast<void*>(static_cast<const void*>(std::addressof(this->err_)))) E(other.err_);
            this->has_val_ = false;
        } else if (!this->has_val_ && other.has_val_) {
            this->err_.~E();
            this->dummy_ = 0;
            this->has_val_ = true;
        } else if (!this->has_val_ && !other.has_val_) {
            this->err_ = other.err_;
        }
    }

    void move_assign_from(expected_void_operations_base&& other) noexcept(
        std::is_nothrow_move_constructible_v<E> && std::is_nothrow_move_assignable_v<E>) {
        if (this->has_val_ && !other.has_val_) {
            ::new (const_cast<void*>(static_cast<const void*>(std::addressof(this->err_)))) E(std::move(other.err_));
            this->has_val_ = false;
        } else if (!this->has_val_ && other.has_val_) {
            this->err_.~E();
            this->dummy_ = 0;
            this->has_val_ = true;
        } else if (!this->has_val_ && !other.has_val_) {
            this->err_ = std::move(other.err_);
        }
    }
};

template <typename E,
          bool TriviallyCopyCtor = std::is_trivially_copy_constructible_v<E>,
          bool CopyConstructible = std::is_copy_constructible_v<E>>
struct expected_void_copy_base : expected_void_operations_base<E> {
    using base_t = expected_void_operations_base<E>;
    using base_t::base_t;

    expected_void_copy_base() = default;
    expected_void_copy_base(const expected_void_copy_base&) = default;
    expected_void_copy_base(expected_void_copy_base&&) = default;
    expected_void_copy_base& operator=(const expected_void_copy_base&) = default;
    expected_void_copy_base& operator=(expected_void_copy_base&&) = default;
};

template <typename E>
struct expected_void_copy_base<E, false, true> : expected_void_operations_base<E> {
    using base_t = expected_void_operations_base<E>;
    using base_t::base_t;

    expected_void_copy_base() = default;
    expected_void_copy_base(const expected_void_copy_base& other) noexcept(
        std::is_nothrow_copy_constructible_v<E>)
        : base_t(expected_no_init_t{}) {
        this->copy_construct_from(other);
    }
    expected_void_copy_base(expected_void_copy_base&&) = default;
    expected_void_copy_base& operator=(const expected_void_copy_base&) = default;
    expected_void_copy_base& operator=(expected_void_copy_base&&) = default;
};

template <typename E, bool TriviallyCopyCtor>
struct expected_void_copy_base<E, TriviallyCopyCtor, false> : expected_void_operations_base<E> {
    using base_t = expected_void_operations_base<E>;
    using base_t::base_t;

    expected_void_copy_base() = default;
    expected_void_copy_base(const expected_void_copy_base&) = delete;
    expected_void_copy_base(expected_void_copy_base&&) = default;
    expected_void_copy_base& operator=(const expected_void_copy_base&) = default;
    expected_void_copy_base& operator=(expected_void_copy_base&&) = default;
};

template <typename E,
          bool TriviallyMoveCtor = std::is_trivially_move_constructible_v<E>,
          bool MoveConstructible = std::is_move_constructible_v<E>>
struct expected_void_move_base : expected_void_copy_base<E> {
    using base_t = expected_void_copy_base<E>;
    using base_t::base_t;

    expected_void_move_base() = default;
    expected_void_move_base(const expected_void_move_base&) = default;
    expected_void_move_base(expected_void_move_base&&) = default;
    expected_void_move_base& operator=(const expected_void_move_base&) = default;
    expected_void_move_base& operator=(expected_void_move_base&&) = default;
};

template <typename E>
struct expected_void_move_base<E, false, true> : expected_void_copy_base<E> {
    using base_t = expected_void_copy_base<E>;
    using base_t::base_t;

    expected_void_move_base() = default;
    expected_void_move_base(const expected_void_move_base&) = default;
    expected_void_move_base(expected_void_move_base&& other) noexcept(
        std::is_nothrow_move_constructible_v<E>)
        : base_t(expected_no_init_t{}) {
        this->move_construct_from(std::move(other));
    }
    expected_void_move_base& operator=(const expected_void_move_base&) = default;
    expected_void_move_base& operator=(expected_void_move_base&&) = default;
};

template <typename E, bool TriviallyMoveCtor>
struct expected_void_move_base<E, TriviallyMoveCtor, false> : expected_void_copy_base<E> {
    using base_t = expected_void_copy_base<E>;
    using base_t::base_t;

    expected_void_move_base() = default;
    expected_void_move_base(const expected_void_move_base&) = default;
    expected_void_move_base(expected_void_move_base&&) = delete;
    expected_void_move_base& operator=(const expected_void_move_base&) = default;
    expected_void_move_base& operator=(expected_void_move_base&&) = default;
};

template <typename E,
          bool TriviallyCopyAssign =
              std::is_trivially_destructible_v<E> &&
              std::is_trivially_copy_constructible_v<E> &&
              std::is_trivially_copy_assignable_v<E>,
          bool CopyAssignable =
              std::is_copy_constructible_v<E> && std::is_copy_assignable_v<E>>
struct expected_void_copy_assign_base : expected_void_move_base<E> {
    using base_t = expected_void_move_base<E>;
    using base_t::base_t;

    expected_void_copy_assign_base() = default;
    expected_void_copy_assign_base(const expected_void_copy_assign_base&) = default;
    expected_void_copy_assign_base(expected_void_copy_assign_base&&) = default;
    expected_void_copy_assign_base& operator=(const expected_void_copy_assign_base&) = default;
    expected_void_copy_assign_base& operator=(expected_void_copy_assign_base&&) = default;
};

template <typename E>
struct expected_void_copy_assign_base<E, false, true> : expected_void_move_base<E> {
    using base_t = expected_void_move_base<E>;
    using base_t::base_t;

    expected_void_copy_assign_base() = default;
    expected_void_copy_assign_base(const expected_void_copy_assign_base&) = default;
    expected_void_copy_assign_base(expected_void_copy_assign_base&&) = default;
    expected_void_copy_assign_base& operator=(const expected_void_copy_assign_base& other) noexcept(
        std::is_nothrow_copy_constructible_v<E> && std::is_nothrow_copy_assignable_v<E>) {
        if (this != &other) {
            this->copy_assign_from(other);
        }
        return *this;
    }
    expected_void_copy_assign_base& operator=(expected_void_copy_assign_base&&) = default;
};

template <typename E, bool TriviallyCopyAssign>
struct expected_void_copy_assign_base<E, TriviallyCopyAssign, false> : expected_void_move_base<E> {
    using base_t = expected_void_move_base<E>;
    using base_t::base_t;

    expected_void_copy_assign_base() = default;
    expected_void_copy_assign_base(const expected_void_copy_assign_base&) = default;
    expected_void_copy_assign_base(expected_void_copy_assign_base&&) = default;
    expected_void_copy_assign_base& operator=(const expected_void_copy_assign_base&) = delete;
    expected_void_copy_assign_base& operator=(expected_void_copy_assign_base&&) = default;
};

template <typename E,
          bool TriviallyMoveAssign =
              std::is_trivially_destructible_v<E> &&
              std::is_trivially_move_constructible_v<E> &&
              std::is_trivially_move_assignable_v<E>,
          bool MoveAssignable =
              std::is_move_constructible_v<E> && std::is_move_assignable_v<E>>
struct expected_void_move_assign_base : expected_void_copy_assign_base<E> {
    using base_t = expected_void_copy_assign_base<E>;
    using base_t::base_t;

    expected_void_move_assign_base() = default;
    expected_void_move_assign_base(const expected_void_move_assign_base&) = default;
    expected_void_move_assign_base(expected_void_move_assign_base&&) = default;
    expected_void_move_assign_base& operator=(const expected_void_move_assign_base&) = default;
    expected_void_move_assign_base& operator=(expected_void_move_assign_base&&) = default;
};

template <typename E>
struct expected_void_move_assign_base<E, false, true> : expected_void_copy_assign_base<E> {
    using base_t = expected_void_copy_assign_base<E>;
    using base_t::base_t;

    expected_void_move_assign_base() = default;
    expected_void_move_assign_base(const expected_void_move_assign_base&) = default;
    expected_void_move_assign_base(expected_void_move_assign_base&&) = default;
    expected_void_move_assign_base& operator=(const expected_void_move_assign_base&) = default;
    expected_void_move_assign_base& operator=(expected_void_move_assign_base&& other) noexcept(
        std::is_nothrow_move_constructible_v<E> && std::is_nothrow_move_assignable_v<E>) {
        if (this != &other) {
            this->move_assign_from(std::move(other));
        }
        return *this;
    }
};

template <typename E, bool TriviallyMoveAssign>
struct expected_void_move_assign_base<E, TriviallyMoveAssign, false> : expected_void_copy_assign_base<E> {
    using base_t = expected_void_copy_assign_base<E>;
    using base_t::base_t;

    expected_void_move_assign_base() = default;
    expected_void_move_assign_base(const expected_void_move_assign_base&) = default;
    expected_void_move_assign_base(expected_void_move_assign_base&&) = default;
    expected_void_move_assign_base& operator=(const expected_void_move_assign_base&) = default;
    expected_void_move_assign_base& operator=(expected_void_move_assign_base&&) = delete;
};

} // namespace detail

/**
 * Partial specialization for void value with generic error E.
 */
template <typename E>
class [[nodiscard]] Expected<void, E> : private detail::expected_void_move_assign_base<E> {
    static_assert(!std::is_reference_v<E>, "Expected<void, E&> is not supported");
    static_assert(!std::is_void_v<E>, "Expected<void, void> is not supported");

    using base_t = detail::expected_void_move_assign_base<E>;

public:
    using value_type = void;
    using error_type = E;
    using unexpected_type = Unexpected<E>;

    constexpr Expected() noexcept = default;
    constexpr Expected(const Expected&) = default;
    constexpr Expected(Expected&&) = default;
    constexpr Expected& operator=(const Expected&) = default;
    constexpr Expected& operator=(Expected&&) = default;

    constexpr explicit Expected(in_place_t) noexcept : base_t(in_place) {}

    template <typename... Args,
              std::enable_if_t<std::is_constructible_v<E, Args&&...>, int> = 0>
    constexpr explicit Expected(unexpect_t, Args&&... args) noexcept(
        std::is_nothrow_constructible_v<E, Args&&...>)
        : base_t(unexpect, std::forward<Args>(args)...) {}

    template <typename G,
              std::enable_if_t<std::is_constructible_v<E, const G&>, int> = 0>
    constexpr Expected(const Unexpected<G>& u) noexcept(std::is_nothrow_constructible_v<E, const G&>)
        : base_t(unexpect, u.error()) {}

    template <typename G,
              std::enable_if_t<std::is_constructible_v<E, G&&>, int> = 0>
    constexpr Expected(Unexpected<G>&& u) noexcept(std::is_nothrow_constructible_v<E, G&&>)
        : base_t(unexpect, std::move(u.error())) {}

    template <typename Err = E,
              std::enable_if_t<std::is_same_v<std::decay_t<Err>, E> &&
                                   std::is_constructible_v<E, Err&&>,
                               int> = 0>
    constexpr Expected(Err&& err) noexcept(std::is_nothrow_constructible_v<E, Err&&>)
        : base_t(unexpect, std::forward<Err>(err)) {}

    [[nodiscard]] constexpr bool has_value() const noexcept { return this->has_val_; }
    [[nodiscard]] constexpr explicit operator bool() const noexcept { return this->has_val_; }

    [[nodiscard]] constexpr E& error() & noexcept {
        assert(!this->has_val_ && "Expected<void, E>::error called on value state");
        return this->err_;
    }

    [[nodiscard]] constexpr const E& error() const& noexcept {
        assert(!this->has_val_ && "Expected<void, E>::error called on value state");
        return this->err_;
    }

    [[nodiscard]] constexpr E&& error() && noexcept {
        assert(!this->has_val_ && "Expected<void, E>::error called on value state");
        return std::move(this->err_);
    }

    [[nodiscard]] constexpr const E&& error() const&& noexcept {
        assert(!this->has_val_ && "Expected<void, E>::error called on value state");
        return std::move(this->err_);
    }

    template <typename G = E,
              std::enable_if_t<std::is_copy_constructible_v<E> &&
                                   std::is_convertible_v<G&&, E>,
                               int> = 0>
    [[nodiscard]] constexpr E error_or(G&& default_error) const& noexcept(
        std::is_nothrow_copy_constructible_v<E> && std::is_nothrow_constructible_v<E, G&&>) {
        return this->has_val_ ? static_cast<E>(std::forward<G>(default_error)) : this->err_;
    }

    template <typename G = E,
              std::enable_if_t<std::is_move_constructible_v<E> &&
                                   std::is_convertible_v<G&&, E>,
                               int> = 0>
    [[nodiscard]] constexpr E error_or(G&& default_error) && noexcept(
        std::is_nothrow_move_constructible_v<E> && std::is_nothrow_constructible_v<E, G&&>) {
        return this->has_val_ ? static_cast<E>(std::forward<G>(default_error)) : std::move(this->err_);
    }

    template <typename Fn>
    [[nodiscard]] constexpr auto and_then(Fn&& fn) & noexcept(
        detail::expected_and_then_noexcept_v<Fn, E&>) {
        using Ret = std::decay_t<std::invoke_result_t<Fn>>;
        static_assert(detail::is_expected_impl<Ret>::value,
                      "Expected<void, E>::and_then callable must return Expected<U, E>");
        static_assert(std::is_same_v<typename Ret::error_type, E>,
                      "Expected<void, E>::and_then callable must preserve error_type E");
        if (this->has_val_) {
            return detail::invoke_monadic(std::forward<Fn>(fn));
        }
        return Ret(unexpect, this->err_);
    }

    template <typename Fn>
    [[nodiscard]] constexpr auto and_then(Fn&& fn) const& noexcept(
        detail::expected_and_then_noexcept_v<Fn, const E&>) {
        using Ret = std::decay_t<std::invoke_result_t<Fn>>;
        static_assert(detail::is_expected_impl<Ret>::value,
                      "Expected<void, E>::and_then callable must return Expected<U, E>");
        static_assert(std::is_same_v<typename Ret::error_type, E>,
                      "Expected<void, E>::and_then callable must preserve error_type E");
        if (this->has_val_) {
            return detail::invoke_monadic(std::forward<Fn>(fn));
        }
        return Ret(unexpect, this->err_);
    }

    template <typename Fn>
    [[nodiscard]] constexpr auto and_then(Fn&& fn) && noexcept(
        detail::expected_and_then_noexcept_v<Fn, E&&>) {
        using Ret = std::decay_t<std::invoke_result_t<Fn>>;
        static_assert(detail::is_expected_impl<Ret>::value,
                      "Expected<void, E>::and_then callable must return Expected<U, E>");
        static_assert(std::is_same_v<typename Ret::error_type, E>,
                      "Expected<void, E>::and_then callable must preserve error_type E");
        if (this->has_val_) {
            return detail::invoke_monadic(std::forward<Fn>(fn));
        }
        return Ret(unexpect, std::move(this->err_));
    }

    template <typename Fn>
    [[nodiscard]] constexpr auto and_then(Fn&& fn) const&& noexcept(
        detail::expected_and_then_noexcept_v<Fn, const E&&>) {
        using Ret = std::decay_t<std::invoke_result_t<Fn>>;
        static_assert(detail::is_expected_impl<Ret>::value,
                      "Expected<void, E>::and_then callable must return Expected<U, E>");
        static_assert(std::is_same_v<typename Ret::error_type, E>,
                      "Expected<void, E>::and_then callable must preserve error_type E");
        if (this->has_val_) {
            return detail::invoke_monadic(std::forward<Fn>(fn));
        }
        return Ret(unexpect, std::move(this->err_));
    }

    template <typename Fn>
    [[nodiscard]] constexpr auto transform(Fn&& fn) & noexcept(
        detail::expected_transform_noexcept_v<Fn, E, E&>) {
        using U = std::remove_cv_t<std::invoke_result_t<Fn>>;
        using Ret = Expected<U, E>;
        if (!this->has_val_) {
            return Ret(unexpect, this->err_);
        }
        if constexpr (std::is_void_v<U>) {
            detail::invoke_monadic(std::forward<Fn>(fn));
            return Ret();
        } else {
            return Ret(in_place, detail::invoke_monadic(std::forward<Fn>(fn)));
        }
    }

    template <typename Fn>
    [[nodiscard]] constexpr auto transform(Fn&& fn) const& noexcept(
        detail::expected_transform_noexcept_v<Fn, E, const E&>) {
        using U = std::remove_cv_t<std::invoke_result_t<Fn>>;
        using Ret = Expected<U, E>;
        if (!this->has_val_) {
            return Ret(unexpect, this->err_);
        }
        if constexpr (std::is_void_v<U>) {
            detail::invoke_monadic(std::forward<Fn>(fn));
            return Ret();
        } else {
            return Ret(in_place, detail::invoke_monadic(std::forward<Fn>(fn)));
        }
    }

    template <typename Fn>
    [[nodiscard]] constexpr auto transform(Fn&& fn) && noexcept(
        detail::expected_transform_noexcept_v<Fn, E, E&&>) {
        using U = std::remove_cv_t<std::invoke_result_t<Fn>>;
        using Ret = Expected<U, E>;
        if (!this->has_val_) {
            return Ret(unexpect, std::move(this->err_));
        }
        if constexpr (std::is_void_v<U>) {
            detail::invoke_monadic(std::forward<Fn>(fn));
            return Ret();
        } else {
            return Ret(in_place, detail::invoke_monadic(std::forward<Fn>(fn)));
        }
    }

    template <typename Fn>
    [[nodiscard]] constexpr auto transform(Fn&& fn) const&& noexcept(
        detail::expected_transform_noexcept_v<Fn, E, const E&&>) {
        using U = std::remove_cv_t<std::invoke_result_t<Fn>>;
        using Ret = Expected<U, E>;
        if (!this->has_val_) {
            return Ret(unexpect, std::move(this->err_));
        }
        if constexpr (std::is_void_v<U>) {
            detail::invoke_monadic(std::forward<Fn>(fn));
            return Ret();
        } else {
            return Ret(in_place, detail::invoke_monadic(std::forward<Fn>(fn)));
        }
    }

    template <typename Fn>
    [[nodiscard]] constexpr auto or_else(Fn&& fn) & noexcept(
        detail::expected_void_or_else_noexcept_v<Fn, E&>) {
        using Ret = std::decay_t<std::invoke_result_t<Fn, E&>>;
        static_assert(detail::is_expected_impl<Ret>::value,
                      "Expected<void, E>::or_else callable must return Expected<void, G>");
        static_assert(std::is_void_v<typename Ret::value_type>,
                      "Expected<void, E>::or_else callable must preserve void value_type");
        if (this->has_val_) {
            return Ret();
        }
        return detail::invoke_monadic(std::forward<Fn>(fn), this->err_);
    }

    template <typename Fn>
    [[nodiscard]] constexpr auto or_else(Fn&& fn) const& noexcept(
        detail::expected_void_or_else_noexcept_v<Fn, const E&>) {
        using Ret = std::decay_t<std::invoke_result_t<Fn, const E&>>;
        static_assert(detail::is_expected_impl<Ret>::value,
                      "Expected<void, E>::or_else callable must return Expected<void, G>");
        static_assert(std::is_void_v<typename Ret::value_type>,
                      "Expected<void, E>::or_else callable must preserve void value_type");
        if (this->has_val_) {
            return Ret();
        }
        return detail::invoke_monadic(std::forward<Fn>(fn), this->err_);
    }

    template <typename Fn>
    [[nodiscard]] constexpr auto or_else(Fn&& fn) && noexcept(
        detail::expected_void_or_else_noexcept_v<Fn, E&&>) {
        using Ret = std::decay_t<std::invoke_result_t<Fn, E&&>>;
        static_assert(detail::is_expected_impl<Ret>::value,
                      "Expected<void, E>::or_else callable must return Expected<void, G>");
        static_assert(std::is_void_v<typename Ret::value_type>,
                      "Expected<void, E>::or_else callable must preserve void value_type");
        if (this->has_val_) {
            return Ret();
        }
        return detail::invoke_monadic(std::forward<Fn>(fn), std::move(this->err_));
    }

    template <typename Fn>
    [[nodiscard]] constexpr auto or_else(Fn&& fn) const&& noexcept(
        detail::expected_void_or_else_noexcept_v<Fn, const E&&>) {
        using Ret = std::decay_t<std::invoke_result_t<Fn, const E&&>>;
        static_assert(detail::is_expected_impl<Ret>::value,
                      "Expected<void, E>::or_else callable must return Expected<void, G>");
        static_assert(std::is_void_v<typename Ret::value_type>,
                      "Expected<void, E>::or_else callable must preserve void value_type");
        if (this->has_val_) {
            return Ret();
        }
        return detail::invoke_monadic(std::forward<Fn>(fn), std::move(this->err_));
    }

    template <typename Fn>
    [[nodiscard]] constexpr auto transform_error(Fn&& fn) & noexcept(
        detail::expected_void_transform_error_noexcept_v<Fn, E&>) {
        using G = std::remove_cv_t<std::invoke_result_t<Fn, E&>>;
        using Ret = Expected<void, G>;
        if (this->has_val_) {
            return Ret();
        }
        return Ret(unexpect, detail::invoke_monadic(std::forward<Fn>(fn), this->err_));
    }

    template <typename Fn>
    [[nodiscard]] constexpr auto transform_error(Fn&& fn) const& noexcept(
        detail::expected_void_transform_error_noexcept_v<Fn, const E&>) {
        using G = std::remove_cv_t<std::invoke_result_t<Fn, const E&>>;
        using Ret = Expected<void, G>;
        if (this->has_val_) {
            return Ret();
        }
        return Ret(unexpect, detail::invoke_monadic(std::forward<Fn>(fn), this->err_));
    }

    template <typename Fn>
    [[nodiscard]] constexpr auto transform_error(Fn&& fn) && noexcept(
        detail::expected_void_transform_error_noexcept_v<Fn, E&&>) {
        using G = std::remove_cv_t<std::invoke_result_t<Fn, E&&>>;
        using Ret = Expected<void, G>;
        if (this->has_val_) {
            return Ret();
        }
        return Ret(unexpect, detail::invoke_monadic(std::forward<Fn>(fn), std::move(this->err_)));
    }

    template <typename Fn>
    [[nodiscard]] constexpr auto transform_error(Fn&& fn) const&& noexcept(
        detail::expected_void_transform_error_noexcept_v<Fn, const E&&>) {
        using G = std::remove_cv_t<std::invoke_result_t<Fn, const E&&>>;
        using Ret = Expected<void, G>;
        if (this->has_val_) {
            return Ret();
        }
        return Ret(unexpect, detail::invoke_monadic(std::forward<Fn>(fn), std::move(this->err_)));
    }
};

template <typename E>
[[nodiscard]] constexpr bool operator==(const Expected<void, E>& lhs, const Expected<void, E>& rhs) noexcept(
    noexcept(static_cast<bool>(lhs.error() == rhs.error()))) {
    if (lhs.has_value() != rhs.has_value()) {
        return false;
    }
    return lhs.has_value() || static_cast<bool>(lhs.error() == rhs.error());
}

template <typename E>
[[nodiscard]] constexpr bool operator!=(const Expected<void, E>& lhs, const Expected<void, E>& rhs) noexcept(
    noexcept(lhs == rhs)) {
    return !(lhs == rhs);
}

/**
 * Compact 4-byte trivially copyable specialization for Expected<void, Error> (Status).
 */
template <>
class [[nodiscard]] Expected<void, Error> {
public:
    using value_type = void;
    using error_type = Error;
    using unexpected_type = Unexpected<Error>;

    constexpr Expected() noexcept : code_(SLC_OK) {}
    constexpr explicit Expected(in_place_t) noexcept : code_(SLC_OK) {}
    constexpr Expected(Error e) noexcept : code_(to_raw(e)) {
        assert(code_ < 0 && "Expected<void, Error> requires negative Error code");
    }
    constexpr explicit Expected(unexpect_t, Error e) noexcept : Expected(e) {}
    constexpr Expected(const Unexpected<Error>& u) noexcept : Expected(u.error()) {}
    constexpr Expected(Unexpected<Error>&& u) noexcept : Expected(u.error()) {}

    static constexpr Expected ok() noexcept { return Expected{}; }

    [[nodiscard]] constexpr bool has_value() const noexcept { return code_ == SLC_OK; }
    [[nodiscard]] constexpr explicit operator bool() const noexcept { return code_ == SLC_OK; }

    [[nodiscard]] constexpr Error error() const noexcept {
        assert(code_ < 0 && "Status::error() called on ok Status");
        return static_cast<Error>(code_);
    }

    [[nodiscard]] constexpr slc_err_t raw_code() const noexcept { return code_; }

    template <typename G = Error,
              std::enable_if_t<std::is_convertible_v<G&&, Error>, int> = 0>
    [[nodiscard]] constexpr Error error_or(G&& default_error) const noexcept(
        std::is_nothrow_constructible_v<Error, G&&>) {
        return has_value() ? static_cast<Error>(std::forward<G>(default_error)) : error();
    }

    template <typename Fn>
    [[nodiscard]] constexpr auto and_then(Fn&& fn) const noexcept(
        detail::expected_and_then_noexcept_v<Fn, Error>) {
        using Ret = std::decay_t<std::invoke_result_t<Fn>>;
        static_assert(detail::is_expected_impl<Ret>::value,
                      "Status::and_then callable must return Expected<U, Error>");
        static_assert(std::is_same_v<typename Ret::error_type, Error>,
                      "Status::and_then callable must preserve error_type Error");
        if (has_value()) {
            return detail::invoke_monadic(std::forward<Fn>(fn));
        }
        return Ret(unexpect, error());
    }

    template <typename Fn>
    [[nodiscard]] constexpr auto transform(Fn&& fn) const noexcept(
        detail::expected_transform_noexcept_v<Fn, Error, Error>) {
        using U = std::remove_cv_t<std::invoke_result_t<Fn>>;
        using Ret = Expected<U, Error>;
        if (!has_value()) {
            return Ret(unexpect, error());
        }
        if constexpr (std::is_void_v<U>) {
            detail::invoke_monadic(std::forward<Fn>(fn));
            return Ret();
        } else {
            return Ret(in_place, detail::invoke_monadic(std::forward<Fn>(fn)));
        }
    }

    template <typename Fn>
    [[nodiscard]] constexpr auto or_else(Fn&& fn) const noexcept(
        detail::expected_void_or_else_noexcept_v<Fn, Error>) {
        using Ret = std::decay_t<std::invoke_result_t<Fn, Error>>;
        static_assert(detail::is_expected_impl<Ret>::value,
                      "Status::or_else callable must return Expected<void, G>");
        static_assert(std::is_void_v<typename Ret::value_type>,
                      "Status::or_else callable must preserve void value_type");
        if (has_value()) {
            return Ret();
        }
        return detail::invoke_monadic(std::forward<Fn>(fn), error());
    }

    template <typename Fn>
    [[nodiscard]] constexpr auto transform_error(Fn&& fn) const noexcept(
        detail::expected_void_transform_error_noexcept_v<Fn, Error>) {
        using G = std::remove_cv_t<std::invoke_result_t<Fn, Error>>;
        using Ret = Expected<void, G>;
        if (has_value()) {
            return Ret();
        }
        return Ret(unexpect, detail::invoke_monadic(std::forward<Fn>(fn), error()));
    }

private:
    slc_err_t code_;
};

[[nodiscard]] constexpr bool operator==(const Expected<void, Error>& lhs,
                                        const Expected<void, Error>& rhs) noexcept {
    return lhs.raw_code() == rhs.raw_code();
}

[[nodiscard]] constexpr bool operator!=(const Expected<void, Error>& lhs,
                                        const Expected<void, Error>& rhs) noexcept {
    return lhs.raw_code() != rhs.raw_code();
}

using Status = Expected<void, Error>;

static_assert(sizeof(Status) == sizeof(slc_err_t), "Status must be exactly sizeof(slc_err_t)");
static_assert(std::is_trivially_copyable_v<Status>, "Status must be trivially copyable");
static_assert(std::is_trivially_destructible_v<Status>, "Status must be trivially destructible");

[[nodiscard]] inline constexpr Status status_from_raw(slc_err_t rc) noexcept {
    return (rc == SLC_OK) ? Status::ok() : Status(from_raw_error(rc));
}

} // namespace cxx
} // namespace sluice

#endif // SLUICE_CXX_EXPECTED_HPP
