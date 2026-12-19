#include <sluice/cxx.hpp>
#include <sluice/cxx/coro.hpp>
#include <sluice/execution.hpp>
#include <sluice/sluice_c.h>

#include <cstdio>

int main() {
    const uint32_t ver = slc_abi_version();
    if (SLC_ABI_MAJOR(ver) != 1u || ver < SLC_ABI_VERSION_1_3) {
        return 1;
    }

    sluice::cxx::EngineConfig cfg{};
    cfg.compute_threads = 1u;
    auto eng = sluice::cxx::Engine::create(cfg);
    if (!eng.has_value()) {
        return 2;
    }

    auto gate = sluice::cxx::ByteGate::create(*eng, 512, 128, true);
    if (!gate.has_value()) {
        return 3;
    }

    auto lease = gate->acquire_sync(sluice::cxx::LaneClass::fast, 64);
    if (!lease.has_value()) {
        return 4;
    }

    (void)lease->reset();
    (void)gate->close();
    (void)eng->close();

    std::printf("fetchcontent_smoke passed (abi=0x%08x)\n", ver);
    return 0;
}
