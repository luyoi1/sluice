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

int main() {
    const int sum = sluice_cxx_standalone_error_probe() +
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
    if (sum != 12) {
        std::fprintf(stderr, "standalone probe failed: sum=%d\n", sum);
        std::abort();
    }
    std::printf("test_cxx_header_standalone passed (12/12 subheaders + cxx.hpp)\n");
    return 0;
}
