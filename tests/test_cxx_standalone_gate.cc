#include <sluice/cxx/gate.hpp>

int sluice_cxx_standalone_gate_probe() noexcept {
    using namespace sluice::cxx;
    Lease lease;
    ByteGate gate;
    return (!lease.valid() && !gate.valid()) ? 1 : 0;
}
