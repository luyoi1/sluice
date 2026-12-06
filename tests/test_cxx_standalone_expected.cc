#include <sluice/cxx/expected.hpp>

int sluice_cxx_standalone_expected_probe() noexcept {
    using namespace sluice::cxx;
    Expected<int, Error> ok_val(42);
    Expected<int, Error> err_val(Error::timeout);
    Status st = Status::ok();
    Status est = Error::busy;
    return (ok_val.has_value() && *ok_val == 42 && !err_val.has_value() &&
            err_val.error() == Error::timeout && st.has_value() && !est.has_value())
               ? 1
               : 0;
}
