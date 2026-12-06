#include <sluice/cxx/engine.hpp>

int sluice_cxx_standalone_engine_probe() noexcept {
    using namespace sluice::cxx;
    Engine eng;
    TrackedOpGuard guard;
    return (!eng.valid() && !guard.valid() && eng.default_close_timeout_ms() == 5000u) ? 1 : 0;
}
