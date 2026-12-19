#include <sluice/cxx.hpp>
#include <sluice/sluice_c.h>

#include <cstdio>

int main() {
    const uint32_t ver = slc_abi_version();
    if (SLC_ABI_MAJOR(ver) != 1u) {
        return 1;
    }

    sluice::cxx::EngineConfig cfg{};
    cfg.compute_threads = 1u;
    auto eng = sluice::cxx::Engine::create(cfg);
    if (!eng.has_value()) {
        return 2;
    }
    auto gate = sluice::cxx::ByteGate::create(*eng, 1024, 256, true);
    if (!gate.has_value()) {
        return 3;
    }
    auto lease = gate->acquire_sync(sluice::cxx::LaneClass::fast, 64);
    if (!lease.has_value()) {
        return 4;
    }
    if (!lease->reset().has_value()) {
        return 5;
    }
    if (!gate->close().has_value() || !eng->close().has_value()) {
        return 6;
    }
    std::printf("conan test_package passed (abi=0x%08x)\n", ver);
    return 0;
}
