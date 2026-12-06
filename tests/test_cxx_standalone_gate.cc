#include <sluice/cxx/gate.hpp>

int sluice_cxx_standalone_gate_probe() noexcept {
    using namespace sluice::cxx;
    Lease lease;
    ByteGate gate;
    GateRef gref = gate.ref();
    return (!lease.valid() && !gate.valid() && !gref.valid()) ? 1 : 0;
}
