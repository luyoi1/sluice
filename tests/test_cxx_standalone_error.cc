#include <sluice/cxx/error.hpp>

int sluice_cxx_standalone_error_probe() noexcept {
    using namespace sluice::cxx;
    return (to_raw(Error::invalid_arg) == SLC_ERR_INVALID_ARG &&
            from_raw_error(SLC_ERR_DEADLINE_EXCEEDED) == Error::deadline_exceeded &&
            error_string(Error::busy) != nullptr)
               ? 1
               : 0;
}
