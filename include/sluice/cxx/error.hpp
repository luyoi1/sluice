#ifndef SLUICE_CXX_ERROR_HPP
#define SLUICE_CXX_ERROR_HPP

#include <sluice/sluice_c.h>

#include <cassert>
#include <cstdint>
#include <cstdlib>

#if defined(__cpp_concepts) && __cpp_concepts >= 201907L
#  define SLUICE_CXX_HAS_CONCEPTS 1
#else
#  define SLUICE_CXX_HAS_CONCEPTS 0
#endif

#if defined(SLUICE_CXX_FORBID_HEAP_ALLOC) && SLUICE_CXX_FORBID_HEAP_ALLOC
#  define SLUICE_CXX_HEAP_ALLOC_FORBIDDEN 1
#else
#  define SLUICE_CXX_HEAP_ALLOC_FORBIDDEN 0
#endif

namespace sluice {
namespace cxx {

/**
 * Strongly typed error codes mapping 1:1 to negative slc_err_t values.
 */
enum class Error : slc_err_t {
    invalid_arg       = SLC_ERR_INVALID_ARG,
    no_mem            = SLC_ERR_NO_MEM,
    busy              = SLC_ERR_BUSY,
    cancelled         = SLC_ERR_CANCELLED,
    timeout           = SLC_ERR_TIMEOUT,
    over_budget       = SLC_ERR_OVER_BUDGET,
    engine_closing    = SLC_ERR_ENGINE_CLOSING,
    self_destroy      = SLC_ERR_SELF_DESTROY,
    fork_poisoned     = SLC_ERR_FORK_POISONED,
    would_deadlock    = SLC_ERR_WOULD_DEADLOCK,
    thread_create     = SLC_ERR_THREAD_CREATE,
    abi_mismatch      = SLC_ERR_ABI_MISMATCH,
    type_mismatch     = SLC_ERR_TYPE_MISMATCH,
    internal          = SLC_ERR_INTERNAL,
    overloaded        = SLC_ERR_OVERLOADED,
    deadline_exceeded = SLC_ERR_DEADLINE_EXCEEDED,
};

[[nodiscard]] constexpr slc_err_t to_raw(Error e) noexcept {
    return static_cast<slc_err_t>(e);
}

[[nodiscard]] constexpr Error from_raw_error(slc_err_t rc) noexcept {
    return (rc < 0) ? static_cast<Error>(rc) : Error::internal;
}

[[nodiscard]] inline const char* error_string(Error e) noexcept {
    return slc_err_str(static_cast<slc_err_t>(e));
}

[[nodiscard]] inline const char* error_string(slc_err_t raw) noexcept {
    return slc_err_str(raw);
}

namespace detail {

inline void default_dtor_error_handler(const char* handle_name, Error err) noexcept {
    (void)handle_name;
    (void)err;
}

} // namespace detail

} // namespace cxx
} // namespace sluice

#ifndef SLUICE_CXX_ON_DTOR_ERROR
#  define SLUICE_CXX_ON_DTOR_ERROR(handle_name, err) \
       ::sluice::cxx::detail::default_dtor_error_handler((handle_name), (err))
#endif

namespace sluice {
namespace cxx {
namespace detail {

[[noreturn]] inline void fatal_dtor_error(const char* handle_name, Error err) noexcept {
    SLUICE_CXX_ON_DTOR_ERROR(handle_name, err);
    assert(false && "Failed to close Sluice RAII handle or in-flight slot in destructor/move-assign");
    std::abort();
}

} // namespace detail
} // namespace cxx
} // namespace sluice

#endif // SLUICE_CXX_ERROR_HPP
