// Exception-enabled TU verifying that <sluice/cxx.hpp> NEVER includes <sluice/cxx/exceptions.hpp>.
#include <sluice/cxx.hpp>

#if defined(SLUICE_CXX_EXCEPTIONS_HPP)
#  error "<sluice/cxx.hpp> must NOT include <sluice/cxx/exceptions.hpp> even when exceptions are enabled"
#endif

#if defined(SLUICE_CXX_CORO_HPP)
#  error "<sluice/cxx.hpp> must NOT include <sluice/cxx/coro.hpp>"
#endif

#if defined(SLUICE_CXX_CORO_EXCEPTIONS_HPP)
#  error "<sluice/cxx.hpp> must NOT include <sluice/cxx/coro_exceptions.hpp>"
#endif

int sluice_test_cxx_umbrella_no_exceptions_leak_probe() noexcept {
    using namespace sluice::cxx;
    return (abi_major(abi_version()) == 1u) ? 1 : 0;
}
