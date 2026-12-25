// Experimental C++20 Named Module mixed-mode ODR coexistence test:
// Simultaneously uses `#include <sluice/cxx.hpp>` AND `import sluice;` in the
// same translation unit to verify zero ODR conflicts and seamless type identity.

#include <cstdio>
#include <cstdlib>
#include <type_traits>
#include <utility>

#include <sluice/cxx.hpp>
import sluice;

#define CHECK(cond)                                                               \
    do {                                                                          \
        if (!(cond)) {                                                            \
            std::fprintf(stderr, "CHECK FAILED %s:%d: %s\n",                      \
                         __FILE__, __LINE__, #cond);                              \
            std::abort();                                                         \
        }                                                                         \
    } while (0)

int main() {
    sluice::cxx::EngineConfig cfg{};
    cfg.compute_threads = 2u;
    auto eng_exp = sluice::cxx::Engine::create(cfg);
    CHECK(eng_exp.has_value());
    sluice::cxx::Engine eng = std::move(*eng_exp);

    auto gate_exp = sluice::cxx::ByteGate::create(eng, 128, 0);
    CHECK(gate_exp.has_value());
    sluice::cxx::ByteGate gate = std::move(*gate_exp);

    // Header-originated Engine/ByteGate passed seamlessly into module-imported sluice::exec
    auto pipe = sluice::exec::async_acquire(gate, 64)
        | sluice::exec::then([](sluice::cxx::Lease l) noexcept -> int {
              const bool ok = l.valid();
              (void)l.reset();
              return ok ? 77 : -1;
          })
        | sluice::exec::as_expected();

    auto res = sluice::exec::sync_wait(std::move(pipe));
    CHECK(res.has_value() && res->has_value() && **res == 77);

    CHECK(gate.close().has_value());
    CHECK(eng.close().has_value());
    std::printf("test_exp_cxx20_module_mixed (#include + import sluice): ALL PASSED\n");
    return 0;
}
