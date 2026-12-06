#include <sluice/cxx.hpp>
#include <sluice/cxx/exceptions.hpp>

#include <cstdio>
#include <cstdlib>
#include <cstring>
#include <system_error>

#define CONS_EXC_CHECK(cond)                                                     \
    do {                                                                         \
        if (!(cond)) {                                                           \
            std::fprintf(stderr, "CHECK FAILED at %s:%d: %s\n", __FILE__,        \
                         __LINE__, #cond);                                       \
            std::abort();                                                        \
        }                                                                        \
    } while (0)

int main() {
    using namespace sluice::cxx;

    CONS_EXC_CHECK(std::strcmp(error_category().name(), "sluice") == 0);
    std::error_code ec = Error::busy;
    CONS_EXC_CHECK(ec == std::errc::device_or_resource_busy);

    EngineConfig cfg{};
    cfg.compute_threads = 1u;
    Engine eng = or_throw(Engine::create(cfg), "Engine::create");
    ByteGate gate = or_throw(ByteGate::create(eng, 256, 64, false), "ByteGate::create");
    Lease lease = or_throw(gate.acquire_sync(LaneClass::fast, 64), "acquire_sync");
    or_throw(lease.reset(), "lease.reset");

    bool caught = false;
    try {
        (void)or_throw(gate.acquire_sync(LaneClass::fast, 1024), "oversized");
    } catch (const SluiceError& ex) {
        caught = true;
        CONS_EXC_CHECK(ex.error() == Error::over_budget);
    }
    CONS_EXC_CHECK(caught);

    or_throw(gate.close(), "gate.close");
    or_throw(eng.close(), "eng.close");
    std::printf("consumer_cxx_exceptions passed (C++=%ld)\n", static_cast<long>(__cplusplus));
    return 0;
}
