#include <sluice/cxx.hpp>

#include <cstdio>
#include <cstdlib>

int sluice_cxx_standalone_error_probe() noexcept;
int sluice_cxx_standalone_span_probe() noexcept;
int sluice_cxx_standalone_expected_probe() noexcept;
int sluice_cxx_standalone_types_probe() noexcept;
int sluice_cxx_standalone_config_probe() noexcept;
int sluice_cxx_standalone_op_probe() noexcept;
int sluice_cxx_standalone_engine_probe() noexcept;
int sluice_cxx_standalone_gate_probe() noexcept;
int sluice_cxx_standalone_lane_probe() noexcept;
int sluice_cxx_standalone_cq_probe() noexcept;
int sluice_cxx_standalone_committer_probe() noexcept;
int sluice_cxx_standalone_group_probe() noexcept;
// P3-m1: Use _MSVC_LANG when compiling with MSVC without /Zc:__cplusplus.
#if (defined(_MSVC_LANG) ? _MSVC_LANG : __cplusplus) >= 202002L
int sluice_cxx_standalone_coro_probe() noexcept;
#endif

int main() {
    int sum = sluice_cxx_standalone_error_probe() +
              sluice_cxx_standalone_span_probe() +
              sluice_cxx_standalone_expected_probe() +
              sluice_cxx_standalone_types_probe() +
              sluice_cxx_standalone_config_probe() +
              sluice_cxx_standalone_op_probe() +
              sluice_cxx_standalone_engine_probe() +
              sluice_cxx_standalone_gate_probe() +
              sluice_cxx_standalone_lane_probe() +
              sluice_cxx_standalone_cq_probe() +
              sluice_cxx_standalone_committer_probe() +
              sluice_cxx_standalone_group_probe();
    int expected = 12;
#if (defined(_MSVC_LANG) ? _MSVC_LANG : __cplusplus) >= 202002L
    sum += sluice_cxx_standalone_coro_probe();
    expected = 13;
#endif
    if (sum != expected) {
        std::fprintf(stderr, "standalone probe failed: sum=%d expected=%d\n", sum, expected);
        std::abort();
    }
    std::printf("test_cxx_header_standalone passed (%d/%d subheaders + cxx.hpp)\n", sum, expected);
    return 0;
}
