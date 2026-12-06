#ifndef SLUICE_CXX_EXCEPTIONS_HPP
#define SLUICE_CXX_EXCEPTIONS_HPP

#if (!defined(__cpp_exceptions) && !defined(__EXCEPTIONS) && !defined(_CPPUNWIND)) || \
    (defined(_HAS_EXCEPTIONS) && (_HAS_EXCEPTIONS == 0))
#  error "<sluice/cxx/exceptions.hpp> requires C++ exceptions to be enabled. " \
         "Remove -fno-exceptions (GCC/Clang) or /EHs-c- /D_HAS_EXCEPTIONS=0 (MSVC), " \
         "or use the exception-free Expected<T, Error> / Status API in <sluice/cxx.hpp>."
#endif

#include <sluice/cxx/error.hpp>
#include <sluice/cxx/expected.hpp>

#include <new>
#include <string>
#include <system_error>
#include <type_traits>
#include <utility>

/*
 * Opt-in C++ exceptions & std::error_code adapter (NOT included by <sluice/cxx.hpp>).
 *
 * Contracts:
 * 1. Cross-module / unloadable-plugin boundary: libsluice exports only pure C symbols.
 *    std::error_code embeds a pointer to this module's immortal ErrorCategory singleton;
 *    across dynamic plugin / dlclose / FreeLibrary boundaries, pass raw slc_err_t
 *    (to_raw(err) / ex.raw_code()) and reconstruct via make_error_code(from_raw_error(raw)).
 * 2. Program-wide visibility of std::is_error_code_enum<sluice::cxx::Error>:
 *    Any TU in the program that may instantiate std::is_error_code_enum<sluice::cxx::Error>
 *    (including generic code) MUST see <sluice/cxx/exceptions.hpp> first. In mixed builds
 *    that cannot satisfy this, define -DSLUICE_CXX_DISABLE_ERROR_CODE_ENUM=1 consistently
 *    across all TUs and call sluice::cxx::make_error_code(err) explicitly.
 * 3. Application-thread boundary only: never call or_throw() or throw across the C ABI
 *    inside Sluice worker tasks or callbacks (leaf_fn / sink_fn / poll_fn / complete_fn /
 *    done_cb / wake_fn / SlotWorkspaceOps hooks).
 */

namespace sluice {
namespace cxx {

static_assert(sizeof(int) >= sizeof(slc_err_t),
              "sluice::cxx::ErrorCategory requires int to losslessly represent slc_err_t");

class ErrorCategory final : public std::error_category {
public:
    constexpr ErrorCategory() noexcept = default;

    [[nodiscard]] const char* name() const noexcept override {
        return "sluice";
    }

    [[nodiscard]] std::string message(int ev) const override {
        const char* s = error_string(static_cast<slc_err_t>(ev));
        return std::string(s != nullptr ? s : "SLC_ERR_UNKNOWN");
    }

    [[nodiscard]] std::error_condition default_error_condition(int ev) const noexcept override {
        switch (static_cast<slc_err_t>(ev)) {
            case SLC_ERR_INVALID_ARG:
                return std::make_error_condition(std::errc::invalid_argument);
            case SLC_ERR_NO_MEM:
                return std::make_error_condition(std::errc::not_enough_memory);
            case SLC_ERR_BUSY:
                return std::make_error_condition(std::errc::device_or_resource_busy);
            case SLC_ERR_CANCELLED:
                return std::make_error_condition(std::errc::operation_canceled);
            case SLC_ERR_TIMEOUT:
            case SLC_ERR_DEADLINE_EXCEEDED:
                return std::make_error_condition(std::errc::timed_out);
            case SLC_ERR_WOULD_DEADLOCK:
                return std::make_error_condition(std::errc::resource_deadlock_would_occur);
            default:
                return std::error_condition(ev, *this);
        }
    }
};

// Process-lifetime immortal singleton: placement-constructed in static storage without
// registering an exit-time destructor (0 heap allocations, 0 LSan leak, safe during
// static destruction order within the owning module's loaded lifetime).
[[nodiscard]] inline const ErrorCategory& error_category() noexcept {
    alignas(ErrorCategory) static unsigned char storage[sizeof(ErrorCategory)];
    static const ErrorCategory* const instance =
        ::new (static_cast<void*>(storage)) ErrorCategory();
    return *instance;
}

[[nodiscard]] inline std::error_code make_error_code(Error e) noexcept {
    return std::error_code(static_cast<int>(to_raw(e)), error_category());
}

} // namespace cxx
} // namespace sluice

#if !defined(SLUICE_CXX_DISABLE_ERROR_CODE_ENUM) || !SLUICE_CXX_DISABLE_ERROR_CODE_ENUM
namespace std {
template <>
struct is_error_code_enum<::sluice::cxx::Error> : true_type {};
} // namespace std
#endif

namespace sluice {
namespace cxx {

class SluiceError : public std::system_error {
public:
    explicit SluiceError(Error err)
        : std::system_error(make_error_code(err)), err_(err) {}

    SluiceError(Error err, const char* what_arg)
        : std::system_error(make_error_code(err), what_arg != nullptr ? what_arg : ""),
          err_(err) {}

    SluiceError(Error err, const std::string& what_arg)
        : std::system_error(make_error_code(err), what_arg), err_(err) {}

    [[nodiscard]] Error error() const noexcept { return err_; }
    [[nodiscard]] slc_err_t raw_code() const noexcept { return to_raw(err_); }

private:
    Error err_;
};

// 1. Expected<T, Error> (T != void):
//    - non-const rvalue: moves T by value
//    - non-const lvalue: returns T&
//    - const lvalue: returns const T&
//    - const rvalue: explicitly deleted to prevent dangling reference
template <typename T, std::enable_if_t<!std::is_void_v<T>, int> = 0>
[[nodiscard]] inline T or_throw(Expected<T, Error>&& exp) {
    if (!exp.has_value()) {
        throw SluiceError(exp.error());
    }
    return std::move(*exp);
}

template <typename T, std::enable_if_t<!std::is_void_v<T>, int> = 0>
[[nodiscard]] inline T or_throw(Expected<T, Error>&& exp, const char* context) {
    if (!exp.has_value()) {
        if (context != nullptr && context[0] != '\0') {
            throw SluiceError(exp.error(), context);
        }
        throw SluiceError(exp.error());
    }
    return std::move(*exp);
}

template <typename T, std::enable_if_t<!std::is_void_v<T>, int> = 0>
[[nodiscard]] inline T& or_throw(Expected<T, Error>& exp) {
    if (!exp.has_value()) {
        throw SluiceError(exp.error());
    }
    return *exp;
}

template <typename T, std::enable_if_t<!std::is_void_v<T>, int> = 0>
[[nodiscard]] inline T& or_throw(Expected<T, Error>& exp, const char* context) {
    if (!exp.has_value()) {
        if (context != nullptr && context[0] != '\0') {
            throw SluiceError(exp.error(), context);
        }
        throw SluiceError(exp.error());
    }
    return *exp;
}

template <typename T, std::enable_if_t<!std::is_void_v<T>, int> = 0>
[[nodiscard]] inline const T& or_throw(const Expected<T, Error>& exp) {
    if (!exp.has_value()) {
        throw SluiceError(exp.error());
    }
    return *exp;
}

template <typename T, std::enable_if_t<!std::is_void_v<T>, int> = 0>
[[nodiscard]] inline const T& or_throw(const Expected<T, Error>& exp, const char* context) {
    if (!exp.has_value()) {
        if (context != nullptr && context[0] != '\0') {
            throw SluiceError(exp.error(), context);
        }
        throw SluiceError(exp.error());
    }
    return *exp;
}

template <typename T, std::enable_if_t<!std::is_void_v<T>, int> = 0>
void or_throw(const Expected<T, Error>&&) = delete;

template <typename T, std::enable_if_t<!std::is_void_v<T>, int> = 0>
void or_throw(const Expected<T, Error>&&, const char*) = delete;

// 2. Status (= Expected<void, Error>): accepts all 4 cv/ref categories by value.
inline void or_throw(Status st) {
    if (!st.has_value()) {
        throw SluiceError(st.error());
    }
}

inline void or_throw(Status st, const char* context) {
    if (!st.has_value()) {
        if (context != nullptr && context[0] != '\0') {
            throw SluiceError(st.error(), context);
        }
        throw SluiceError(st.error());
    }
}

} // namespace cxx
} // namespace sluice

#endif // SLUICE_CXX_EXCEPTIONS_HPP
